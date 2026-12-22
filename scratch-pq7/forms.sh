#!/bin/bash
# Which private key forms OpenSSL writes does aws-lc-rs read, and does
# `pkeyutl -sign` need -rawin? Recorded; only the default form is required.
cd "$(mktemp -d)" || exit 1
openssl version
S=/src/target/debug/examples/pq_sign_manifest
B=/src/crates/vtop-core/tests/fixtures/manifests/release-b-0.4-unsigned.json
rc=0; head -c 5000 /dev/urandom > m
for alg in ML-DSA-44 ML-DSA-65 ML-DSA-87; do
  openssl genpkey -algorithm $alg -out k.pem && openssl pkey -in k.pem -pubout -out k.pub
  openssl pkeyutl -sign -inkey k.pem -in m -out plain.sig && echo "$alg sign without -rawin: accepted" || echo "$alg sign without -rawin: refused"
  openssl pkeyutl -sign -inkey k.pem -rawin -in m -out raw.sig && echo "$alg sign with -rawin: accepted" || echo "$alg sign with -rawin: refused"
  for s in plain raw; do openssl pkeyutl -verify -pubin -inkey k.pub -rawin -in m -sigfile $s.sig | sed "s/^/$alg $s verified with -rawin: /"; done
  for form in default seed-priv seed-only priv-only bare-seed bare-priv; do
    if [ $form = default ]; then cp k.pem f.pem; else
      openssl pkey -in k.pem -provparam ml-dsa.output_formats=$form -out f.pem || { echo "$alg $form: openssl cannot write it"; continue; }; fi
    if "$S" $alg f.pem kid "$B" out.json 2>err; then echo "$alg $form: aws-lc-rs reads it"
    else echo "$alg $form: refused: $(cat err)"; [ $form = default ] && rc=1; fi
  done
done
exit $rc
