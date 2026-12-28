#!/usr/bin/env bash
# The manifest cell (#743): an archive across a release and this build. Its
# manifests, the verification receipts beside them, and the key a file
# source's object is stored under. The keys of the manifests and receipts hold
# a batch id made when the batch was, so they are not compared here;
# crates/vtop-core/tests/object_key_layout.rs holds their layout.
#
#   upgrade  the released vtopctl archives one file per run (manifest-
#            scenario.sh): every manifest version it can write, signed and
#            unsigned, with receipts where it writes 0.4. This build's
#            verify-manifest passes each, refuses a signed one under another
#            key, and scrub passes each ledger with its receipts;
#   forward  this build writes a signed 0.4 archive with receipts and the
#            released vtopctl verifies it (scripts/manifest-compat.sh), and
#            scrubs it with its receipts where it has them (v0.10.0).
#
# Both ways, from v0.9.0, where an object is named by its source, range and
# bytes: the other side archives the same file into the same store with a
# ledger of its own. It must name the object as the first one did, so that the
# store holds one. Whether it sent the bytes again to that key is not checked.
#
# Expected `pass`, or forward `hash-failure`: a release before the 0.4 reader
# reports the manifest's self-hash.
#
# Usage: manifest.sh <tag> <direction> <expect> <released-bin-dir> <head-bin-dir> <workdir> [message]
set -euo pipefail
[[ $# -ge 6 ]] || { echo "usage: manifest.sh <tag> <direction> <expect> <released-bin-dir> <head-bin-dir> <workdir> [message]" >&2; exit 2; }
TAG="$1" DIRECTION="$2" EXPECT="$3" RELEASED="$4/vtopctl" HEAD="$5/vtopctl" WORKDIR="$6"
CELL=manifest
here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=scripts/compat/cells/lib.sh
source "$here/lib.sh"

rm -rf "$WORKDIR"
mkdir -p "$WORKDIR"
WORKDIR="$(cd "$WORKDIR" && pwd)"

# require <log> <text>: the command's output has the text.
require() {
  grep -qE -- "$2" "$WORKDIR/logs/$1.log" \
    || { sed 's/^/    /' "$WORKDIR/logs/$1.log" >&2; fail "$1 exited 0 without '$2' in its output"; }
}

# same_object_key <first> <second>: <first> archives a file, and <second>,
# with its own ledger and work directory, archives it again. No compression,
# so both store the same bytes, and a template with no time in it, so an hour
# that passes between the two does not change the key.
same_object_key() {
  local dir="$WORKDIR/keys" side objects uris
  mkdir -p "$dir/store"
  printf 'object key compat\n' > "$dir/input.log"
  for side in first second; do
    cat > "$dir/$side.yaml" << YAML
engine:
  name: compat-keys
  state_store: "sqlite://$dir/$side.db"
  work_dir: $dir/$side-work
batching: {}
compression: {type: none}
checksum: {algorithm: sha256}
sources:
  file:
    enabled: true
    paths: ["$dir/input.log"]
upload:
  backend: localfs
  bucket: telemetry-data
  local_path: $dir/store
partitioning: {template: "tenant={tenant}/source={source}/format={format}/"}
YAML
  done
  must_pass keys-first "$1" process-once --source file --config "$dir/first.yaml"
  objects="$(find "$dir/store" -type f -name 'vtop-*.raw')"
  [[ "$(grep -c . <<< "$objects")" -eq 1 ]] || fail "the first archive holds other than one object: $objects"
  must_pass keys-second "$2" process-once --source file --config "$dir/second.yaml"
  [[ "$(find "$dir/store" -type f -name 'vtop-*.raw')" == "$objects" ]] \
    || fail "the same bytes of the same range got another key: $(find "$dir/store" -type f -name 'vtop-*.raw' | tr '\n' ' ')"
  # Two manifests, so the second did archive, and both name the one object.
  uris="$(python3 -I - "$dir/store" << 'PY'
import json, pathlib, sys
found = sorted(pathlib.Path(sys.argv[1]).rglob("*.manifest.json"))
print(len(found), len({json.loads(p.read_text())["object"]["uri"] for p in found}))
PY
)"
  [[ "$uris" == "2 1" ]] || fail "expected two manifests that name one object, found (manifests, objects) $uris"
  log "ok: both name the same range's object $(basename "$objects")"
}

case "$DIRECTION" in
  upgrade)
    [[ "$EXPECT" == pass ]] || fail "an upgrade cell expects pass, not $EXPECT"
    scenario="$WORKDIR/archive"
    # manifest.write_version came with v0.10.0. A release before it writes one
    # version: 0.2 up to v0.7.0, 0.3 from v0.8.0.
    only=""
    if ! at_least v0.10.0; then
      only=0.3
      at_least v0.8.0 || only=0.2
    fi
    (umask 022 && MANIFEST_SCENARIO_ONLY="$only" "$here/../manifest-scenario.sh" "$RELEASED" "$scenario") \
      > /dev/null 2> "$WORKDIR/scenario.log" \
      || { cat "$WORKDIR/scenario.log" >&2; fail "the released $TAG could not write the archive"; }
    VTOP_FIXTURE_MAC="$(printf '11%.0s' $(seq 32))"
    export VTOP_FIXTURE_MAC
    checked=0
    for manifest in "$scenario"/*.manifest.json; do
      run_name="$(basename "$manifest" .manifest.json)"
      work="$scenario/work-$run_name"
      # A ledger an older release created is 0644 and this build refuses it
      # until the operator restricts it: the ledger-sqlite cell checks that.
      for f in "$work"/state.db "$work"/state.db-wal "$work"/state.db-shm; do
        if [[ -e "$f" ]]; then chmod 0600 "$f"; fi
      done
      stored="$(find "$work/store" -name '*.manifest.json')"
      uri="s3://${stored#"$work/store/"}"
      must_pass "head-verify-$run_name" "$HEAD" verify-manifest --config "$work/config.yaml" --manifest "$uri"
      require "head-verify-$run_name" PASSED
      if [[ "$run_name" == *-signed ]]; then
        # The pass above checked the MAC: another key does not verify.
        VTOP_FIXTURE_MAC="$(printf '22%.0s' $(seq 32))" run "head-other-key-$run_name" \
          "$HEAD" verify-manifest --config "$work/config.yaml" --manifest "$uri"
        [[ "$RC" -ne 0 ]] || fail "$run_name verified under a key it was not signed with"
      fi
      receipts=()
      [[ ! -f "$scenario/$run_name.receipt.json" ]] || receipts=(--require-receipts)
      must_pass "head-scrub-$run_name" "$HEAD" scrub --config "$work/config.yaml" ${receipts[@]+"${receipts[@]}"}
      require "head-scrub-$run_name" 'scrub PASSED'
      [[ ${#receipts[@]} -eq 0 ]] || require "head-scrub-$run_name" 'receipts: .*ok=1'
      checked=$((checked + 1))
    done
    want=4
    [[ -z "$only" ]] || want=2
    [[ "$checked" -eq "$want" ]] || fail "$checked manifests were checked, expected $want"
    log "ok: this build verified and scrubbed $checked archives the released $TAG wrote"
    if at_least v0.9.0; then same_object_key "$RELEASED" "$HEAD"; fi
    ;;

  forward)
    case "$EXPECT" in
      pass | hash-failure) ;;
      *) fail "the manifest cell expects pass or hash-failure, not $EXPECT" ;;
    esac
    MANIFEST_COMPAT_KEEP=1 MANIFEST_COMPAT_WORKDIR="$WORKDIR" \
      "$here/../../manifest-compat.sh" "$HEAD" "$TAG" "$RELEASED" "$EXPECT"
    if at_least v0.10.0; then
      # The receipt, as the release reads it: a scrub over the ledger and the
      # archive manifest-compat.sh left.
      VTOP_COMPAT_MAC="$(printf '11%.0s' $(seq 32))"
      export VTOP_COMPAT_MAC
      must_pass released-scrub-receipts "$RELEASED" scrub --config "$WORKDIR/new.yaml" --require-receipts
      require released-scrub-receipts 'receipts: .*ok=1'
    fi
    if at_least v0.9.0; then same_object_key "$HEAD" "$RELEASED"; fi
    ;;
  *) fail "no direction $DIRECTION" ;;
esac
