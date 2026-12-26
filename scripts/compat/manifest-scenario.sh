#!/usr/bin/env bash
# The manifest scenario regenerate-manifest-fixtures.sh runs with a RELEASED
# vtopctl (#743): four runs of `process-once --source file` into a localfs
# archive, one input line each, no compression, SHA-256, and the release's own
# `verify-manifest` over what each run wrote.
#
#   0.3-unsigned   manifest.write_version "0.3", no MAC key
#   0.3-signed     manifest.write_version "0.3", manifest_mac_key_env
#   0.4-unsigned   manifest.write_version "0.4", verification receipts on
#   0.4-signed     manifest.write_version "0.4", verification receipts on,
#                  manifest_mac_key_env
#
# The MAC key is the non-secret fixture key every signed fixture uses: `11`
# repeated 32 times. The version is set explicitly in every run, so the
# output does not depend on which version the release writes by default.
#
# Usage: manifest-scenario.sh <vtopctl> <dir>
# <dir> must not exist. It gets, per run, <run>.manifest.json and, for the
# 0.4 runs, <run>.receipt.json, copied as the release stored them, and a
# <run>/ working directory (config, ledger, archive) beside them.
# Needs a release with manifest.write_version and
# manifest.verification_receipts (v0.10.0 and later). For an older one,
# MANIFEST_SCENARIO_ONLY names the one version it writes: two runs,
# <version>-unsigned and <version>-signed, with no `manifest` section.
set -euo pipefail

[[ $# -eq 2 ]] || { echo "usage: manifest-scenario.sh <vtopctl> <dir>" >&2; exit 2; }
B="$1"
D="$2"
[[ -x "$B" ]] || { echo "$B is not executable" >&2; exit 2; }
[[ ! -e "$D" ]] || { echo "$D exists" >&2; exit 2; }
mkdir -p "$D"
D="$(cd "$D" && pwd)"

fail() { echo "[manifest-scenario] FAIL: $*" >&2; exit 1; }

VTOP_FIXTURE_MAC="$(printf '11%.0s' $(seq 32))"
export VTOP_FIXTURE_MAC

ONLY="${MANIFEST_SCENARIO_ONLY:-}"
runs=(0.3-unsigned 0.3-signed 0.4-unsigned 0.4-signed)
[[ -z "$ONLY" ]] || runs=("$ONLY-unsigned" "$ONLY-signed")
for run in "${runs[@]}"; do
  version="${run%%-*}"
  R="$D/work-$run"
  mkdir -p "$R/store" "$R/work"
  printf 'released %s manifest fixture\n' "$run" > "$R/input.log"
  key=""
  [[ "$run" == *-signed ]] && key="manifest_mac_key_env: VTOP_FIXTURE_MAC"
  receipts=false
  [[ "$version" == 0.4 ]] && receipts=true
  section="manifest: {write_version: \"$version\", verification_receipts: $receipts}"
  [[ -z "$ONLY" ]] || section=""
  cat > "$R/config.yaml" <<YAML
engine:
  name: compat-manifest
  state_store: "sqlite://$R/state.db"
  work_dir: $R/work
batching: {}
compression: {type: none}
checksum: {algorithm: sha256}
$key
$section
sources:
  file:
    enabled: true
    paths: ["$R/input.log"]
upload:
  backend: localfs
  bucket: telemetry-data
  local_path: $R/store
partitioning: {}
YAML

  "$B" process-once --source file --config "$R/config.yaml" > "$R/process-once.log" 2>&1 \
    || { cat "$R/process-once.log" >&2; fail "$run: process-once failed"; }

  mapfile -t manifests < <(find "$R/store" -name '*.manifest.json' | sort)
  [[ ${#manifests[@]} -eq 1 ]] || fail "$run: expected one manifest, found ${#manifests[@]}"
  manifest="${manifests[0]}"
  grep -q "\"version\": *\"$version\"" "$manifest" || fail "$run: the manifest is not version $version"
  if [[ -n "$key" ]]; then
    grep -q '"mac": *"[0-9a-f]' "$manifest" || fail "$run: the manifest carries no MAC"
  fi

  # The release accepts what it wrote.
  uri="s3://${manifest#"$R/store/"}"
  "$B" verify-manifest --config "$R/config.yaml" --manifest "$uri" > "$R/verify.log" 2>&1 \
    || { cat "$R/verify.log" >&2; fail "$run: the release's verify-manifest refused its own manifest"; }
  grep -q PASSED "$R/verify.log" || { cat "$R/verify.log" >&2; fail "$run: verify-manifest did not say PASSED"; }

  cp "$manifest" "$D/$run.manifest.json"
  receipt="${manifest%.manifest.json}.receipt.json"
  if [[ "$receipts" == true ]]; then
    [[ -f "$receipt" ]] || fail "$run: no verification receipt beside $manifest"
    cp "$receipt" "$D/$run.receipt.json"
  elif [[ -e "$receipt" ]]; then
    fail "$run: a receipt was written with receipts off"
  fi
  echo "[manifest-scenario] $run: $(basename "$manifest")" >&2
done
