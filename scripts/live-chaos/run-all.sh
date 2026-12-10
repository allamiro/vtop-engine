#!/usr/bin/env bash
# Run every live chaos scenario (#215) in sequence and summarize.
#
#   cargo build --release -p vtop-node -p vtop-cli --no-default-features
#   scripts/live-chaos/run-all.sh
#
# Scenarios are independent; each brings up its own cluster in its own
# scratch dir and tears it down. CHAOS_PROFILE=debug runs debug binaries.
#
# CHAOS_SCENARIOS="04 05b 23" runs only the scenarios whose number is listed
# (the part of the file name before the first `-`); a number that names no
# scenario is an error, so a typo cannot run nothing and pass.
#
# CHAOS_GROUP_COMMIT=on (lib.sh) turns group commit on in every leader,
# standalone and candidate config (#752). With CHAOS_WORKDIR set, a scenario
# that passes is also required to have a data node log saying group commit was
# on, so a scenario whose configs the switch never reached fails here instead
# of passing as evidence it is not.
set -uo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
declare -a RESULTS=()
overall=0

declare -a SCENARIOS=("$SCRIPT_DIR"/scenarios/*.sh)
if [[ -n "${CHAOS_SCENARIOS:-}" ]]; then
  declare -a SELECTED=()
  for wanted in ${CHAOS_SCENARIOS}; do
    found=""
    for scenario in "${SCENARIOS[@]}"; do
      name="$(basename "$scenario")"
      if [[ "${name%%-*}" == "$wanted" ]]; then
        found="$scenario"
        break
      fi
    done
    if [[ -z "$found" ]]; then
      echo "CHAOS_SCENARIOS names '$wanted', and no scenario is numbered that; the numbers are: $(for s in "${SCENARIOS[@]}"; do n="$(basename "$s")"; printf '%s ' "${n%%-*}"; done)" >&2
      exit 2
    fi
    SELECTED+=("$found")
  done
  SCENARIOS=("${SELECTED[@]}")
fi

if [[ "${CHAOS_GROUP_COMMIT:-}" == "on" && -z "${CHAOS_WORKDIR:-}" ]]; then
  echo "note: CHAOS_GROUP_COMMIT=on without CHAOS_WORKDIR: the scenarios' logs are deleted, so this run cannot check that group commit was on in each"
fi

for scenario in "${SCENARIOS[@]}"; do
  name="$(basename "$scenario")"
  echo "=== $name ==="
  scenario_workdir=""
  if [[ -n "${CHAOS_WORKDIR:-}" ]]; then
    scenario_workdir="${CHAOS_WORKDIR%/}/${name%.sh}"
  fi
  # Exit 77 is a SKIP: the scenario needs something this run did not provide
  # (scenario 22: a previous release's binary; scenario 28: an Apache Kafka
  # distribution, CHAOS_KAFKA_HOME or CHAOS_KAFKA_IMAGE). It is reported, not
  # counted as a pass or a failure.
  code=0
  if [[ -n "$scenario_workdir" ]]; then
    CHAOS_WORKDIR="$scenario_workdir" bash "$scenario" || code=$?
  else
    bash "$scenario" || code=$?
  fi
  # The switch reached a leader: some node of the scenario logged the line
  # every leader with group commit on writes at startup (data_node.rs,
  # `with_configured_group_commit`). Every `.log` under the scenario's
  # directory, not only its top-level `logs/`: a scenario that runs several
  # clusters gives each its own directory (33 runs one per client, under
  # `<client>/logs/`).
  if [[ "$code" == 0 && "${CHAOS_GROUP_COMMIT:-}" == "on" && -n "$scenario_workdir" ]] \
    && ! grep -rqs --include='*.log' "group commit on for range" "$scenario_workdir"; then
    echo "[$name] FAIL: passed, but no log under $scenario_workdir says \"group commit on for range\": CHAOS_GROUP_COMMIT=on did not reach a node that took produce requests, so this run is no evidence about group commit" >&2
    code=1
  fi
  case "$code" in
    0) RESULTS+=("PASS $name") ;;
    77) RESULTS+=("SKIP $name") ;;
    *)
      RESULTS+=("FAIL $name")
      overall=1
      ;;
  esac
done

echo
echo "=== live-chaos summary ==="
if [[ -n "${CHAOS_GROUP_COMMIT:-}" ]]; then
  echo "(CHAOS_GROUP_COMMIT=$CHAOS_GROUP_COMMIT)"
fi
printf '%s\n' "${RESULTS[@]}"
exit $overall
