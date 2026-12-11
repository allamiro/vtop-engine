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
# scenario, a number given twice, or a list with no number at all is an error,
# so a typo cannot run nothing and pass.
#
# CHAOS_GROUP_COMMIT=on (lib.sh) turns group commit on in every leader,
# standalone and candidate config (#752). It needs CHAOS_WORKDIR: a scenario
# that passes is also required to have a data node log, written by this run,
# saying group commit was on, so a scenario whose configs the switch never
# reached fails here instead of passing as evidence it is not.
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
    # A repeat would run the scenario twice in one CHAOS_WORKDIR directory.
    for already in ${SELECTED[@]+"${SELECTED[@]}"}; do
      if [[ "$already" == "$found" ]]; then
        echo "CHAOS_SCENARIOS names '$wanted' more than once" >&2
        exit 2
      fi
    done
    SELECTED+=("$found")
  done
  if ((${#SELECTED[@]} == 0)); then
    echo "CHAOS_SCENARIOS must name at least one scenario number" >&2
    exit 2
  fi
  SCENARIOS=("${SELECTED[@]}")
fi

if [[ "${CHAOS_GROUP_COMMIT:-}" == "on" && -z "${CHAOS_WORKDIR:-}" ]]; then
  echo "CHAOS_GROUP_COMMIT=on needs CHAOS_WORKDIR: without it the scenarios' logs are deleted, and no run can check that group commit was on in each" >&2
  exit 2
fi

# group_commit_logged <dir> <since>: a `.log` under <dir>, written after the
# file <since> was, says a leader ran with group commit on. Only logs this run
# wrote count, so a reused CHAOS_WORKDIR cannot pass on an earlier run's logs.
group_commit_logged() {
  local log
  while IFS= read -r -d '' log; do
    grep -qs "group commit on for range" "$log" && return 0
  done < <(find "$1" -name '*.log' -newer "$2" -print0 2>/dev/null)
  return 1
}

# mark_start <file>: write <file>, then wait until a file written now is
# `-newer` than it. Some finds compare whole seconds (busybox: a log written in
# the marker's second is not newer), so without the wait a scenario that logs
# within its first second would fail the check above. Waiting costs at most a
# second and keeps the cut exact: everything before the marker stays older.
mark_start() {
  local probe="$1.probe" tries=0
  touch "$1" || return 1
  until touch "$probe" && [[ -n "$(find "$probe" -newer "$1" 2>/dev/null)" ]]; do
    tries=$((tries + 1))
    if ((tries > 50)); then
      rm -f "$probe"
      return 1
    fi
    sleep 0.1
  done
  rm -f "$probe"
}

for scenario in "${SCENARIOS[@]}"; do
  name="$(basename "$scenario")"
  echo "=== $name ==="
  scenario_workdir=""
  started=""
  if [[ -n "${CHAOS_WORKDIR:-}" ]]; then
    scenario_workdir="${CHAOS_WORKDIR%/}/${name%.sh}"
    started="${CHAOS_WORKDIR%/}/.${name%.sh}.started"
    if ! { mkdir -p "${CHAOS_WORKDIR%/}" && mark_start "$started"; }; then
      echo "cannot write $started, or a file written after it is not newer; set CHAOS_WORKDIR to a writable directory" >&2
      exit 2
    fi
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
  # The switch reached a leader: some node of the scenario logged the line a
  # node with group commit on writes when it starts serving as leader
  # (data_node.rs, `with_configured_group_commit`). Every `.log` under the
  # scenario's directory, not only its top-level `logs/`: a scenario that runs
  # several clusters gives each its own directory (33 runs one per client,
  # under `<client>/logs/`).
  if [[ "$code" == 0 && "${CHAOS_GROUP_COMMIT:-}" == "on" ]] \
    && ! group_commit_logged "$scenario_workdir" "$started"; then
    echo "[$name] FAIL: passed, but no log this run wrote under $scenario_workdir says \"group commit on for range\": CHAOS_GROUP_COMMIT=on did not reach a node that took produce requests, so this run is no evidence about group commit" >&2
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
