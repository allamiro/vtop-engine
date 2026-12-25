#!/usr/bin/env bash
# ingest.sh DIR ROUND: put a verified download's runs into this checkout, for a data pull request. It commits nothing.
#
# DIR is what `collect.py verify` passed. Every complete comparison run in it goes to its kind's results directory:
# its CSVs, its environment.json, and the report.json that the stage in the round file asks for. The logs stay in DIR.
# A run that is not complete is named and left out, since the report generators refuse it. A soak has no results
# directory and is only named, and so is a run whose host died in it or could not pack it. It can be run again: a run
# that is in place already is left as it is, and one that differs from what is in place is named and not replaced (exit
# status 2).
# However it ends, everything in place is scanned for identifiers: exit status 1 if there are any.
set -euo pipefail

[ $# -eq 2 ] || { echo "usage: ingest.sh DIR ROUND" >&2; exit 2; }
DIR="$(cd "$1" && pwd)"
KIT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
RESULTS="${VTOP_KIT_RESULTS:-$(dirname "$KIT")}" # the tests write elsewhere
[ -f "$DIR/verified.json" ] || { echo "$DIR is not verified: run collect.py verify first" >&2; exit 2; }

placed=()
differs=0
at_the_end() {
  local status=$?
  [ -z "${target:-}" ] || rm -rf "$target.partial"
  [ "$status" -ne 0 ] || status="$differs"
  [ ${#placed[@]} -gt 0 ] || { echo "no run was placed"; exit $((status > 0 ? status : 1)); }
  python3 "$KIT/kit.py" scan "${placed[@]}" || exit 1
  exit "$status"
}
trap at_the_end EXIT

for run in "$DIR"/*/*/; do
  id="$(basename "$run")"
  case "$(basename "$(dirname "$run")")" in out | control | runs) continue ;; esac
  # An empty .whole: the archive is older than the run.
  if [ ! -f "$DIR/out/$id.tgz" ] || { [ -f "$DIR/out/$id.whole" ] && [ ! -s "$DIR/out/$id.whole" ]; }; then
    echo "left out $id: raw files only, its host died in it or could not pack it"
  fi
done
for run in "$DIR"/runs/*/; do
  run="${run%/}"
  id="$(basename "$run")"
  kind="${id%%-*}"
  case "$id" in *-gate) echo "left out $id: the gate is a check, not a result"; continue ;; esac
  if [ ! -f "$(dirname "$KIT")/${kind}_compare/run.py" ]; then
    echo "left out $id: a $kind run is not a comparison run"
    continue
  fi
  if ! python3 "$(dirname "$KIT")/${kind}_compare/run.py" --check "$run"; then
    echo "left out $id: it is not complete"
    continue
  fi
  target="$RESULTS/${kind}_compare/results/$id"
  # Made beside its place and moved there whole, so that what is in place was never cut short.
  rm -rf "$target.partial"
  mkdir -p "$target.partial"
  find "$run" -maxdepth 1 -type f \( -name '*.csv' -o -name environment.json \) -exec cp {} "$target.partial/" \;
  if [ -e "$target" ]; then
    if diff -r -x report.json "$target.partial" "$target" > /dev/null; then
      echo "$id is in place already"
      placed+=("$target")
    else
      echo "$target exists and is not this run; nothing is replaced" >&2
      differs=2
    fi
    rm -rf "$target.partial"
    continue
  fi
  python3 - "$KIT/rounds/$2.json" "$id" "$target.partial/report.json" << 'P'
import json, sys
path, run, target = sys.argv[1:]
stages = [s for s in json.load(open(path))["stages"] if run.startswith(s["kind"] + "-") and run.endswith("-" + s["name"])]
report = max(stages, key=lambda s: len(s["name"])).get("report") if stages else None
if report:
    with open(target, "w") as handle:
        handle.write(json.dumps(report, indent=2) + "\n")
print(f"placed {run}" + ("" if report else ": the round file has no report for it, so write its report.json by hand"))
P
  mv "$target.partial" "$target"
  placed+=("$target")
done
