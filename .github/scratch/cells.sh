#!/usr/bin/env bash
# The changed cells of the matrix, both ways, against every release the
# nightly run picks. All of them run; any failure fails the job.
set -euo pipefail
matrix="$(python3 scripts/compat/select_cells.py --mode full --tags-from-releases)"
jq -r '.include[] | select(.cell == "manifest" or .cell == "digests-audit" or .cell == "ledger-sqlite")
  | [.cell, .tag, .direction, .expect, (.message // "")] | @tsv' <<< "$matrix" > cells.tsv
test -s cells.tsv
ran=0 bad=0
while IFS=$'\t' read -r cell tag direction expect message <&3; do
  dir="$(scripts/compat/fetch-release.sh "$tag" released x86_64-unknown-linux-gnu)"
  echo "::group::$cell $direction $tag, expect $expect"
  rc=0
  COMPAT_WORKDIR="$PWD/compat-work/$cell-$direction-$tag" \
    scripts/compat/cell.sh "$cell" "$tag" "$direction" "$expect" "$dir" target/debug "$message" 2>&1 || rc=$?
  echo "::endgroup::"
  ran=$((ran + 1))
  if [[ $rc -eq 0 ]]; then r=ok; else r="FAILED ($rc)" bad=$((bad + 1)); fi
  echo "RESULT $cell $direction $tag expect=$expect: $r"
done 3< cells.tsv
echo "$ran cells, $bad failed"
[[ $ran -eq $(wc -l < cells.tsv) && $bad -eq 0 ]]
