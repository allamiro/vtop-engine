#!/usr/bin/env bash
# The benchmark host's queue: check both failsafes, pass the gate, run the round's stages in order, upload after every
# row, power off. It is a service, so it starts again after a reboot and goes on where it was.
#
# It reads the round from /opt/vtop/<round>.json and its settings (BUCKET, TAG, INSTANCE, ...) from the environment.
# What it says goes to out/status.txt in the bucket. Exit status 0 only when the queue reached its end with every stage
# run, or was asked to stop; every other end is non-zero, and both power the host off.
#
# `queue.sh ended` is what the service runs after the queue, however it ended: one more upload, and a line that says
# so when the queue died without a word.
#
# To stop early, write a stage's number to control/stop-after in the bucket (watch.py --stop-after). It is read
# before every stage. The VTOP_KIT_* variables move the paths for benchmarks/tests/test_aws_kit.py.
set -uo pipefail

ROOT="${VTOP_KIT_ROOT:-/opt/vtop}"
ETC="${VTOP_KIT_ETC:-/etc/vtop}"
REPO="${VTOP_KIT_REPO:-/data/repo}"
DATA="${VTOP_KIT_DATA:-/data}"
TICK="${VTOP_KIT_TICK:-60}"
ARM_MINUTES=15
export HOME="${HOME:-/root}" VTOP_ENGINE_REF="$TAG"
OUT="$ROOT/out" DONE="$ROOT/done"
KIT="$REPO/benchmarks/aws"
ROUND_FILE="$ROOT/$ROUND.json"
VERSION="$(printf '%s' "$TAG" | tr -d '.-')"
mkdir -p "$OUT" "$DONE"

sync_up() { timeout -k 10 "$1" python3 "$ROOT/sync.py" "$2" 2>> "$OUT/sync.log"; }
if [ "${1:-}" = ended ]; then
  if [[ "$(tail -n 1 "$OUT/status.txt" 2> /dev/null)" != *"QUEUE END"* ]]; then
    what="THE QUEUE DIED"
    [ "${SERVICE_RESULT:-}" != success ] || what="THE QUEUE WAS STOPPED, as in a shutdown or a reboot"
    echo "$(date -u +%FT%TZ) $what: ${SERVICE_RESULT:-?} ${EXIT_CODE:-?} ${EXIT_STATUS:-?}" >> "$OUT/status.txt"
  fi
  sync_up 540 all
  exit 0
fi
cd "$REPO" || exit 1
say() {
  echo "$(date -u +%FT%TZ) $*" >> "$OUT/status.txt"
  sync_up 120 light || true
}
# finish STATUS WORDS...: the last upload, tried again while it fails (what is not uploaded is lost), then power off.
finish() {
  local status="$1" try
  shift
  say "QUEUE END: $*"
  for try in 1 2 3 4 5; do
    sync_up 900 all && break
    say "the last upload failed (try $try)"
    sleep "$TICK"
  done
  systemctl poweroff
  exit "$status"
}
minutes_left() { echo $((($(cat "$ETC/deadline") - $(date +%s)) / 60)); }
since_boot() { echo $((($(date +%s) - $(cat "$ETC/boot")) / 60)); }

run_dir() { # KIND ID
  case "$1" in
    soak) echo "$DATA/soak/$2" ;;
    throughput | failover) echo "$REPO/benchmarks/kafka_compare/results/$2" ;;
    *) echo "$REPO/benchmarks/$1_compare/results/$2" ;;
  esac
}
table() { # KIND DIR: the CSV a run writes a row to at a time
  if [ "$1" = throughput ]; then echo "$2/results.csv"; else echo "$2/$1.csv"; fi
}
register() { grep -qxF "$1|$2" "$ROOT/runs" 2> /dev/null || echo "$1|$2" >> "$ROOT/runs"; }
# Finished rows. A soak has no CSV: its verdict is its one row.
rows() { # KIND DIR
  if [ "$1" = soak ]; then
    if [ -s "$2/verdict.txt" ]; then echo 1; else echo 0; fi
  elif [ -s "$(table "$1" "$2")" ]; then
    echo $(($(wc -l < "$(table "$1" "$2")") - 1))
  else
    echo 0
  fi
}
run_files() { # KIND ID: what is kept of a run, relative to the directory above it
  if [ "$1" = soak ]; then
    find "$2" -type f \( -path "$2/work/logs/*" -o -not -path "$2/work/*" \) -not -path "$2/release/*"
  else
    find "$2" -type f -not -path '*/snap-*'
  fi
}
# clean KIND DIR: the lab goes, and of the store snapshots those that are counted: a row's evidence is all that is left
# of its bucket then, so it has to be whole and in the results bucket first. Any other snapshot stays, with a line.
clean() {
  local kind dir gone kept
  if command -v docker > /dev/null; then
    docker ps -aq | xargs docker rm -f > /dev/null 2>&1
    docker volume prune -af > /dev/null 2>&1
  fi
  [ -n "$(find "$2" -type d -name 'snap-*' -prune 2> /dev/null)" ] || return 0
  if ! sync_up 900 all; then
    say "WARNING: the evidence is not uploaded, so the store snapshots of ${2##*/} stay"
    return 0
  fi
  # Of every run so far: an upload that failed after an earlier stage may have worked now.
  while IFS='|' read -r kind dir; do
    case "$kind" in soak | throughput | failover) continue ;; esac
    gone="$(python3 "$KIT/kit.py" counted "$(table "$kind" "$dir")" 2> "$ROOT/kept")"
    [ -z "$gone" ] || tr '\n' '\0' <<< "$gone" | xargs -0 rm -rf --
    while read -r kept; do
      [ -z "$kept" ] || say "WARNING: ${dir##*/}: $kept"
    done < "$ROOT/kept"
  done < "$ROOT/runs"
}

# run_one KIND PLAN HOST_CLASS TOOLS ID MINUTES: one run, new or resumed. Every argument is repeated on a resume:
# the link comparison needs them, and the others accept them when they match what the run recorded.
run_one() {
  local kind="$1" plan="$2" class="$3" tools="$4" id="$5" minutes="$6" dir args status
  dir="$(run_dir "$kind" "$id")"
  if [ "$kind" = soak ]; then
    # A soak cannot be resumed: its cluster was in memory.
    [ ! -e "$dir/events.jsonl" ] || { say "$id was cut off by a reboot, and a soak cannot resume"; return 1; }
    mkdir -p "$dir/release" && cp -R "$DATA/release/$TAG" "$dir/release/" || return 1
    timeout -k 120 "${minutes}m" scripts/live-chaos/soak/cluster-soak.sh --release "$TAG" "$plan" "$dir" \
      >> "$OUT/$id.log" 2>&1
    status=$?
    echo "$status" > "$dir/exit_status"
    return "$status"
  fi
  args=(--plan "$plan" --host-class "$class" --budget-minutes "$((minutes > 10 ? minutes - 5 : minutes))")
  [ -z "$tools" ] || args+=(--tools "$tools")
  if [ -d "$dir" ]; then args+=(--resume "$id"); else args+=(--run-id "$id"); fi
  case "$kind" in
    throughput | failover) args=(benchmarks/kafka_compare/planned.py "$kind" "${args[@]}") ;;
    *) args=("benchmarks/${kind}_compare/run.py" "${args[@]}") ;;
  esac
  timeout -k 120 "${minutes}m" python3 "${args[@]}" >> "$OUT/$id.log" 2>&1
}
passed() { # KIND DIR: every row is ok
  [ "$1" = soak ] || python3 "$KIT/kit.py" rows "$(table "$1" "$2")" >> "$OUT/status.txt"
}

usable() { # KIND DIR: at least one row is ok. A soak's verdict is a result either way
  [ "$1" = soak ] || python3 "$KIT/kit.py" usable "$(table "$1" "$2")"
}

gate() {
  local name kind plan minutes class tools must assert id left
  while IFS='|' read -r name kind plan minutes class tools must assert <&3; do
    id="$kind-$VERSION-gate"
    [ ! -f "$DONE/$id" ] || continue
    left=$((GATE_MINUTES - $(since_boot)))
    [ "$left" -ge 1 ] || finish 1 "GATE FAILED: over $GATE_MINUTES minutes since the first boot, before $id"
    rm -rf "$(run_dir "$kind" "$id")"
    register "$kind" "$(run_dir "$kind" "$id")"
    if ! run_one "$kind" "$plan" "$class" "${tools:-$([ "$kind" = soak ] || echo vtop)}" "$id" "$left"; then
      finish 1 "GATE FAILED: $id did not end well"
    fi
    passed "$kind" "$(run_dir "$kind" "$id")" || finish 1 "GATE FAILED: $id has a row that is not ok"
    clean "$kind" "$(run_dir "$kind" "$id")"
    pack "$kind" "$id"
    touch "$DONE/$id"
    say "GATE $id ok"
  done 3<<< "$1"
}

pack() { # KIND ID: one archive and one list of SHA-256 sums per run
  local dir
  dir="$(run_dir "$1" "$2")"
  (cd "$(dirname "$dir")" && run_files "$1" "$2" | LC_ALL=C sort > "$ROOT/files" &&
    tr '\n' '\0' < "$ROOT/files" | xargs -0 sha256sum > "$OUT/$2.sha256" &&
    tar -czf "$OUT/$2.tgz" -T "$ROOT/files") || say "WARNING: $2 could not be packed; its files are uploaded one by one"
}

stage() { # NUMBER NAME KIND PLAN MINUTES HOST_CLASS TOOLS MUST_PASS ASSERT
  local number="$1" name="$2" kind="$3" plan="$4" minutes="$5" class="$6" tools="$7" must="$8" assert="$9"
  local id dir stop status left need try ok=0
  id="$kind-$VERSION-$name"
  dir="$(run_dir "$kind" "$id")"
  [ ! -f "$DONE/$id" ] || return 0
  stop="$(python3 "$ROOT/sync.py" get control/stop-after 2>> "$OUT/sync.log")"
  status=$?
  if [ "$status" -eq 0 ]; then
    # Somebody asked for a stop. One that cannot be read as a number stops here.
    [[ "$stop" =~ ^[0-9]+$ ]] || finish 1 "stop-after is '$stop', not a stage number: stopping before stage $number"
    [ "$number" -le "$stop" ] || finish 0 "stopped before stage $number ($id), as asked: stop-after=$stop"
  elif [ "$status" -ne 3 ]; then
    say "WARNING: could not find out whether a stop was asked for; going on"
  fi
  for try in 1 2; do
    left="$(minutes_left)"
    # A run that used up its time is packed below; the stage after it finds the deadline.
    [ "$try" = 1 ] || [ "$left" -ge 20 ] || break
    [ "$left" -ge 20 ] || finish 1 "DEADLINE: $left minutes left before stage $number ($id)"
    need=$((minutes + 20))
    [ ! -d "$dir" ] || need=20
    if [ "$left" -lt "$need" ]; then
      say "SKIP $id: $left minutes left, and it needs $need"
      SKIPPED+=("$id")
      return 0
    fi
    register "$kind" "$dir"
    say "START $id try=$try left=${left}min"
    run_one "$kind" "$plan" "$class" "$tools" "$id" "$((left - 15))"
    status=$?
    clean "$kind" "$dir"
    say "END $id status=$status rows=$(rows "$kind" "$dir")"
    [ "$(rows "$kind" "$dir")" -gt 0 ] || finish 1 "$id gave no row"
    if [ "$status" -eq 0 ]; then ok=1; break; fi
    [ "$kind" != soak ] || break
  done
  pack "$kind" "$id"
  if [ -n "$assert" ]; then
    (cd benchmarks && python3 -m "$assert" "$dir") > "$OUT/$id.assert.txt" 2>&1
    status=$?
    [ "$status" -eq 0 ] || ok=0
    say "ASSERT $id $assert status=$status"
  fi
  touch "$DONE/$id"
  sync_up 900 all || say "WARNING: not everything of $id was uploaded; it is tried again at the end"
  usable "$kind" "$dir" || finish 1 "$id has no row that is ok: stopping, since the next stage would hardly do better"
  [ "$must" = 1 ] || return 0
  if [ "$ok" != 1 ] || ! passed "$kind" "$dir"; then finish 1 "$id had to pass and did not: stopping"; fi
}

# Both failsafes, before any work. The deadline is a service of this host. The terminate from outside is proven by an
# object that the launch writes only after it has read the schedule back.
if [ ! -s "$ETC/deadline" ] || ! systemctl is-active --quiet vtop-deadline.service; then
  finish 1 "NOT STARTED: this host has no on-host deadline"
fi
until python3 "$ROOT/sync.py" get "control/armed-$INSTANCE" > "$ROOT/armed" 2>> "$OUT/sync.log" && [ -s "$ROOT/armed" ]; do
  [ "$(since_boot)" -lt "$ARM_MINUTES" ] ||
    finish 1 "NOT STARTED: no EventBridge terminate was confirmed for this host within $ARM_MINUTES minutes"
  sleep "$TICK"
done
[ -f "$DONE/armed" ] || say "failsafes: on-host deadline in $(minutes_left) minutes, EventBridge $(cat "$ROOT/armed")"
touch "$DONE/armed"

GATE="$(python3 "$KIT/kit.py" gate "$ROUND_FILE")" || finish 1 "NOT STARTED: the round file was refused"
STAGES="$(python3 "$KIT/kit.py" stages "$ROUND_FILE")" || finish 1 "NOT STARTED: the round file was refused"
# What collect.py holds the bucket against, so that a stage that is missing there is not missed.
python3 "$KIT/kit.py" expected "$ROUND_FILE" "$TAG" > "$OUT/expected.json" ||
  finish 1 "NOT STARTED: the round file was refused"
GATE_MINUTES="$(python3 -c 'import json, sys; print(json.load(open(sys.argv[1]))["gate"]["minutes"])' "$ROUND_FILE")"

# After every finished row, the small files. While a soak runs, everything once an hour: it has no rows.
(
  before=0 hour="$(date +%s)"
  while sleep "$TICK"; do
    count=0
    while IFS='|' read -r kind dir; do
      count=$((count + $(rows "$kind" "$dir")))
      if [ "$kind" = soak ] && [ $(($(date +%s) - hour)) -ge 3600 ]; then
        hour="$(date +%s)"
        nice -n 19 python3 "$ROOT/sync.py" all
      fi
    done < <(cat "$ROOT/runs" 2> /dev/null)
    [ "$count" = "$before" ] || sync_up 300 light
    before="$count"
  done
) 2>> "$OUT/sync.log" &
UPLOADER=$!
trap 'kill "$UPLOADER" 2> /dev/null' EXIT

if [ ! -f "$DONE/gate" ]; then
  say "GATE start"
  gate "$GATE"
  touch "$DONE/gate"
  say "GATE PASS"
fi
SKIPPED=()
number=0
while IFS='|' read -r name kind plan minutes class tools must assert <&3; do
  number=$((number + 1))
  stage "$number" "$name" "$kind" "$plan" "$minutes" "$class" "$tools" "$must" "$assert"
done 3<<< "$STAGES"
[ ${#SKIPPED[@]} -eq 0 ] || finish 1 "queue ended, ${#SKIPPED[@]} stages skipped: ${SKIPPED[*]}"
finish 0 "queue complete"
