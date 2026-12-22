#!/usr/bin/env python3
"""An independent reading of the ML-DSA manifest signature format.

docs/SECURITY_MODEL.md section 8.6 says which bytes an ML-DSA signature in a
version 0.4 manifest covers. This script builds those bytes from that text,
in Python, and signs and verifies them with OpenSSL (3.5 or later). None of
it calls or copies the Rust code, so a fixture made here, or a signature
that passes between the two, tests the format and not one program's
agreement with itself.

    M = b"vtop-engine manifest signature v1\\0"
        || len(alg) || alg || len(key_id) || key_id || C

`C` is the stored document without `manifest.pq_signature`, with
`manifest.sha256` set to "" (and `manifest.mac` too where it is present),
keys sorted at every depth, as compact JSON. The signature is pure ML-DSA
(FIPS 204) over M with an empty context, which is what `openssl pkeyutl
-sign` makes when no context is given.

Commands:
  input    write M for a manifest
  fixture  write the committed golden files (needs OpenSSL 3.5 and the
           `blake3` package, for the manifest's MAC)
  check    recompute the committed golden files and verify them with OpenSSL
  interop  OpenSSL signs and vtopctl verifies, then the reverse, for every
           parameter set, with a changed byte refused both ways

Exit status: 0 when everything held, 1 otherwise.
"""

from __future__ import annotations

import argparse
import base64
import hashlib
import json
import pathlib
import subprocess
import sys
import tempfile

ROOT = pathlib.Path(__file__).resolve().parents[2]
FIXTURES = ROOT / "crates/vtop-core/tests/fixtures/manifests"
BASE = FIXTURES / "release-b-0.4-signed.json"
GOLDEN = "pq-0.4-ml-dsa-65"
GOLDEN_KEY_ID = "archive-2026"
# The key every MAC'd fixture in that directory uses. Not a secret.
FIXTURE_MAC_KEY = "11" * 32

DOMAIN = b"vtop-engine manifest signature v1\0"
# FIPS 204, Table 2: public key and signature bytes.
SIZES = {
    "ML-DSA-44": (1312, 2420),
    "ML-DSA-65": (1952, 3309),
    "ML-DSA-87": (2592, 4627),
}


def _no_duplicates(pairs):
    out = {}
    for key, value in pairs:
        if key in out:
            raise ValueError(f"duplicate key {key!r}")
        out[key] = value
    return out


def _no_float(text):
    raise ValueError(f"{text} is not an integer")


def parse(data: bytes) -> dict:
    """A stored 0.4 manifest: no duplicate keys, integer numbers only."""
    return json.loads(data, object_pairs_hook=_no_duplicates, parse_float=_no_float)


def canonical(doc: dict) -> bytes:
    """The bytes a 0.4 manifest's self-hash and MAC cover."""
    doc = json.loads(json.dumps(doc))
    doc["manifest"]["sha256"] = ""
    if "mac" in doc["manifest"]:
        doc["manifest"]["mac"] = ""
    text = json.dumps(doc, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return text.encode()


def signature_input(doc: dict, alg: str, key_id: str) -> bytes:
    """M: what an ML-DSA signature with this algorithm and key id covers."""
    doc = json.loads(json.dumps(doc))
    doc["manifest"].pop("pq_signature", None)
    name, key = alg.encode("ascii"), key_id.encode()
    if not 1 <= len(name) <= 16 or not 1 <= len(key) <= 64:
        raise ValueError("alg is 1 to 16 bytes and key_id 1 to 64")
    return DOMAIN + bytes([len(name)]) + name + bytes([len(key)]) + key + canonical(doc)


def with_signature(doc: dict, alg: str, key_id: str, sig: bytes) -> dict:
    doc = json.loads(json.dumps(doc))
    text = base64.urlsafe_b64encode(sig).decode().rstrip("=")
    doc["manifest"]["pq_signature"] = {"alg": alg, "key_id": key_id, "sig": text}
    return doc


def signature_of(doc: dict) -> tuple[str, str, bytes]:
    found = doc["manifest"]["pq_signature"]
    text = found["sig"]
    sig = base64.urlsafe_b64decode(text + "=" * (-len(text) % 4))
    return found["alg"], found["key_id"], sig


def seal(doc: dict, mac_key_hex: str | None) -> dict:
    """Recompute the self-hash, and the MAC where the document has one: both
    cover the document with its signature in it."""
    body = canonical(doc)
    doc["manifest"]["sha256"] = hashlib.sha256(body).hexdigest()
    if "mac" in doc["manifest"]:
        if mac_key_hex is None:
            raise ValueError("the manifest has a MAC, so sealing it needs the MAC key")
        import blake3  # only the golden fixture needs it

        key = bytes.fromhex(mac_key_hex)
        doc["manifest"]["mac"] = blake3.blake3(body, key=key).hexdigest()
    return doc


def pretty(doc: dict) -> bytes:
    return json.dumps(doc, indent=2, ensure_ascii=False).encode()


class OpenSsl:
    def __init__(self, program: str):
        self.program = program
        version = self.run("version").stdout.decode().strip()
        print(f"openssl: {version}")

    def run(self, *args: str, check: bool = True) -> subprocess.CompletedProcess:
        done = subprocess.run([self.program, *args], capture_output=True, check=False)
        if check and done.returncode != 0:
            raise RuntimeError(f"openssl {' '.join(args)}: {done.stderr.decode().strip()}")
        return done

    def keypair(self, alg: str, private: pathlib.Path, public: pathlib.Path) -> None:
        self.run("genpkey", "-algorithm", alg, "-out", str(private))
        self.run("pkey", "-in", str(private), "-pubout", "-out", str(public))

    def raw_public_key(self, alg: str, public: pathlib.Path) -> bytes:
        der = self.run("pkey", "-pubin", "-in", str(public), "-outform", "DER").stdout
        return der[-SIZES[alg][0] :]

    def sign(self, private: pathlib.Path, message: pathlib.Path) -> bytes:
        with tempfile.TemporaryDirectory() as tmp:
            out = pathlib.Path(tmp) / "sig"
            self.run(
                "pkeyutl", "-sign", "-inkey", str(private), "-rawin", "-in", str(message),
                "-out", str(out),
            )
            return out.read_bytes()

    def verifies(self, public: pathlib.Path, message: bytes, sig: bytes) -> bool:
        with tempfile.TemporaryDirectory() as tmp:
            m, s = pathlib.Path(tmp) / "m", pathlib.Path(tmp) / "s"
            m.write_bytes(message)
            s.write_bytes(sig)
            done = self.run(
                "pkeyutl", "-verify", "-pubin", "-inkey", str(public), "-rawin", "-in", str(m),
                "-sigfile", str(s), check=False,
            )
        # Its own words, so a usage error is never read as "refused".
        said = (done.stdout + done.stderr).decode()
        if done.returncode == 0 and "Verified Successfully" in said:
            return True
        if "Verification Failure" in said:
            return False
        raise RuntimeError(f"openssl pkeyutl -verify gave no verdict: {said.strip()}")


def expect(condition: bool, what: str) -> None:
    if not condition:
        raise AssertionError(what)
    print(f"ok: {what}")


def golden_document() -> dict:
    """The released 0.4 fixture, naming its MAC key, plus members no release
    writes: text outside ASCII, nested keys out of order, escapes and large
    integers, so the golden bytes pin the canonical form down."""
    doc = parse(BASE.read_bytes())
    doc["manifest"]["mac_key_id"] = "q3"
    doc["x_annotations"] = {
        "site": "Z\u00fcrich \u2713",
        "escapes": 'quote " backslash \\ tab \t newline \n control \x01 slash /',
        "nested": [{"z": None, "a": True}, -9007199254740993, 18446744073709551615, []],
    }
    return doc


def write_fixture(openssl: OpenSsl, out: pathlib.Path) -> None:
    alg, key_id = "ML-DSA-65", GOLDEN_KEY_ID
    doc = golden_document()
    message = signature_input(doc, alg, key_id)
    with tempfile.TemporaryDirectory() as tmp:
        private, m = pathlib.Path(tmp) / "key.pem", pathlib.Path(tmp) / "m"
        public = out / f"{GOLDEN}.pub"
        openssl.keypair(alg, private, public)
        m.write_bytes(message)
        sig = openssl.sign(private, m)
        # The private key goes with the temporary directory: nothing signs
        # with it again.
    signed = seal(with_signature(doc, alg, key_id, sig), FIXTURE_MAC_KEY)
    (out / f"{GOLDEN}.json").write_bytes(pretty(signed))
    lines = message.hex()
    wrapped = "\n".join(lines[i : i + 96] for i in range(0, len(lines), 96))
    (out / f"{GOLDEN}.signed-input.hex").write_text(wrapped + "\n")


def check_fixture(openssl: OpenSsl) -> None:
    signed = parse((FIXTURES / f"{GOLDEN}.json").read_bytes())
    alg, key_id, sig = signature_of(signed)
    message = signature_input(signed, alg, key_id)
    golden = bytes.fromhex("".join((FIXTURES / f"{GOLDEN}.signed-input.hex").read_text().split()))
    expect(message == golden, "the golden signature input is what this script builds")
    expect(
        hashlib.sha256(canonical(signed)).hexdigest() == signed["manifest"]["sha256"],
        "the golden manifest's self-hash covers the document with its signature",
    )
    public = FIXTURES / f"{GOLDEN}.pub"
    expect(openssl.verifies(public, message, sig), "OpenSSL verifies the golden signature")
    fingerprint = hashlib.sha256(openssl.raw_public_key(alg, public)).hexdigest()[:16]
    print(f"golden public key fingerprint: {fingerprint}")


def interop(openssl: OpenSsl, vtopctl: str, signer: str) -> None:
    base = parse(BASE.read_bytes())
    key_id = "interop-key"

    def verdict(manifest: pathlib.Path, public: pathlib.Path) -> tuple[int, str]:
        done = subprocess.run(
            [vtopctl, "verify-signature", str(manifest), "--public-key", str(public)],
            capture_output=True,
            check=False,
        )
        return done.returncode, (done.stdout + done.stderr).decode()

    def changed(doc: dict) -> dict:
        doc = json.loads(json.dumps(doc))
        digest = doc["object"]["checksum"]
        doc["object"]["checksum"] = ("0" if digest[0] != "0" else "1") + digest[1:]
        return doc

    with tempfile.TemporaryDirectory() as tmp_name:
        tmp = pathlib.Path(tmp_name)
        for alg, (pk_len, sig_len) in SIZES.items():
            private, public = tmp / f"{alg}.pem", tmp / f"{alg}.pub"
            openssl.keypair(alg, private, public)
            raw = openssl.raw_public_key(alg, public)
            expect(len(raw) == pk_len, f"{alg}: public key is {pk_len} bytes")
            (tmp / "raw.pub").write_bytes(raw)

            message = tmp / "m"
            message.write_bytes(signature_input(base, alg, key_id))
            sig = openssl.sign(private, message)
            expect(len(sig) == sig_len, f"{alg}: signature is {sig_len} bytes")
            signed = with_signature(base, alg, key_id, sig)
            path = tmp / "openssl-signed.json"
            path.write_bytes(pretty(signed))
            for form in (public, tmp / "raw.pub"):
                code, said = verdict(path, form)
                expect(
                    code == 0 and f": VERIFIED ({alg}" in said,
                    f"{alg}: vtopctl verifies OpenSSL's signature, key as {form.suffix}: {said}",
                )
            path.write_bytes(pretty(changed(signed)))
            code, said = verdict(path, public)
            expect(code == 2 and "INVALID" in said, f"{alg}: vtopctl refuses a changed manifest")

            path = tmp / "vtop-signed.json"
            subprocess.run(
                [signer, alg, str(private), key_id, str(BASE), str(path)],
                check=True,
            )
            doc = parse(path.read_bytes())
            got_alg, got_id, sig = signature_of(doc)
            expect((got_alg, got_id) == (alg, key_id), f"{alg}: the signer names alg and key id")
            covered = signature_input(doc, got_alg, got_id)
            expect(
                openssl.verifies(public, covered, sig),
                f"{alg}: OpenSSL verifies vtop-core's signature, made with OpenSSL's key file",
            )
            expect(
                not openssl.verifies(public, signature_input(changed(doc), alg, key_id), sig),
                f"{alg}: OpenSSL refuses it for a changed manifest",
            )


def main() -> int:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--openssl", default="openssl", help="an OpenSSL 3.5 or later")
    commands = parser.add_subparsers(dest="command", required=True)
    one = commands.add_parser("input", help="write M for a manifest")
    one.add_argument("manifest", type=pathlib.Path)
    one.add_argument("--alg", required=True, choices=sorted(SIZES))
    one.add_argument("--key-id", required=True)
    one.add_argument("--out", type=pathlib.Path, required=True)
    commands.add_parser("fixture", help="write the committed golden files").add_argument(
        "--out-dir", type=pathlib.Path, default=FIXTURES
    )
    commands.add_parser("check", help="recompute and verify the committed golden files")
    both = commands.add_parser("interop", help="OpenSSL and vtopctl, both ways")
    both.add_argument("--vtopctl", required=True)
    both.add_argument("--signer", required=True, help="the pq_sign_manifest example")
    args = parser.parse_args()

    if args.command == "input":
        doc = parse(args.manifest.read_bytes())
        args.out.write_bytes(signature_input(doc, args.alg, args.key_id))
        return 0
    openssl = OpenSsl(args.openssl)
    try:
        if args.command == "fixture":
            write_fixture(openssl, args.out_dir)
        elif args.command == "check":
            check_fixture(openssl)
        else:
            interop(openssl, args.vtopctl, args.signer)
    except (AssertionError, RuntimeError, subprocess.CalledProcessError) as e:
        print(f"FAILED: {e}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
