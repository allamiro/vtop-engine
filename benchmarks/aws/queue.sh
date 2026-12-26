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
# finish STATUS WORDS...: the last upload, then power off. What is not uploaded is lost, so an upload that fails is tried
# five times and, once the gate has passed, for as long as 15 minutes are left to the deadline.
finish() {
  local status="$1" try=0
  shift
  say "QUEUE END: $*"
  until sync_up 900 all; do
    try=$((try + 1))
    [ $((try % 10)) -ne 1 ] || echo "$(date -u +%FT%TZ) the last upload failed (try $try)" >> "$OUT/status.txt"
    if [ "$try" -ge 5 ] && { [ ! -f "$DONE/gate" ] || [ "$(minutes_left)" -le 15 ]; }; then break; fi
    sleep "$TICK"
  done
  [ "$try" -eq 0 ] || say "QUEUE END: $* (the last upload failed $try times)"
  systemctl poweroff
  exit "$status"
}
minutes_left() { echo $((($(cat "$ETC/deadline") - $(date +%s)) / 60)); }
since_boot() { echo $((($(date +%s) - $(cat "$ETC/boot")) / 60)); }

run_dir() { # KIND ID
  if [ "$1" = soak ]; then echo "$DATA/soak/$2"; else echo "$REPO/benchmarks/$1_compare/results/$2"; fi
}
register() { grep -qxF "$1|$2" "$ROOT/runs" 2> /dev/null || echo "$1|$2" >> "$ROOT/runs"; }
# Finished rows. A soak has no CSV: its verdict is its one row.
rows() { # KIND DIR
  if [ "$1" = soak ]; then
    if [ -s "$2/verdict.txt" ]; then echo 1; else echo 0; fi
  elif [ -s "$2/$1.csv" ]; then
    echo $(($(wc -l < "$2/$1.csv") - 1))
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
    [ "$kind" != soak ] || continue
    gone="$(python3 "$KIT/kit.py" counted "$dir/$kind.csv" 2> "$ROOT/kept")"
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
  [ ! -e "$OUT/$id.tgz" ] || outdated "$id"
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
  timeout -k 120 "${minutes}m" python3 "benchmarks/${kind}_compare/run.py" "${args[@]}" >> "$OUT/$id.log" 2>&1
}
passed() { # KIND DIR: every row is ok
  [ "$1" = soak ] || python3 "$KIT/kit.py" rows "$2/$1.csv" >> "$OUT/status.txt"
}

usable() { # KIND DIR: at least one row is ok. A soak's verdict is a result either way
  [ "$1" = soak ] || python3 "$KIT/kit.py" usable "$2/$1.csv"
}

gate() {
  local name kind plan minutes class tools must assert id left try
  while IFS='|' read -r name kind plan minutes class tools must assert <&3; do
    id="$kind-$VERSION-gate"
    [ ! -f "$DONE/$id" ] || continue
    for try in 1 2; do
      left=$((GATE_MINUTES - $(since_boot)))
      [ "$left" -ge 1 ] || finish 1 "GATE FAILED: over $GATE_MINUTES minutes since the first boot, before $id"
      rm -rf "$(run_dir "$kind" "$id")"
      register "$kind" "$(run_dir "$kind" "$id")"
      ! run_one "$kind" "$plan" "$class" "${tools:-$([ "$kind" = soak ] || echo vtop)}" "$id" "$left" || break
      # Without a row it was the set-up that failed, and that may have been one download. A row is an answer.
      if [ "$try" = 2 ] || [ "$kind" = soak ] || [ "$(rows "$kind" "$(run_dir "$kind" "$id")")" -gt 0 ]; then
        finish 1 "GATE FAILED: $id did not end well"
      fi
      say "GATE $id ended before its first row: once more"
      clean "$kind" "$(run_dir "$kind" "$id")"
      sleep "$TICK"
    done
    passed "$kind" "$(run_dir "$kind" "$id")" || finish 1 "GATE FAILED: $id has a row that is not ok"
    clean "$kind" "$(run_dir "$kind" "$id")"
    pack "$kind" "$id"
    touch "$DONE/$id"
    say "GATE $id ok"
  done 3<<< "$1"
}

# No archive of the run holds what the run holds. The bucket keeps an archive that was uploaded before, so an empty
# .whole goes there too: collect.py takes the run's own files then. It is empty since a full disk has no room for words.
outdated() { # ID
  rm -f "$OUT/$1.tgz" "$OUT/$1.sha256"
  : > "$OUT/$1.whole"
}
# pack KIND ID: one archive per run, one list of SHA-256 sums, and in .whole the archive's own sum. They are made where
# nothing is uploaded from, and get their names when all three are complete.
pack() {
  local dir new="$ROOT/new"
  dir="$(run_dir "$1" "$2")"
  if (cd "$(dirname "$dir")" && run_files "$1" "$2" | LC_ALL=C sort > "$ROOT/files" &&
    tr '\n' '\0' < "$ROOT/files" | xargs -0 -r sha256sum > "$new.sha256" && tar -czf "$new.tgz" -T "$ROOT/files" &&
    sha256sum < "$new.tgz" | cut -c1-64 > "$new.whole") && mv "$new.sha256" "$OUT/$2.sha256" &&
    mv "$new.tgz" "$OUT/$2.tgz" && mv "$new.whole" "$OUT/$2.whole"; then
    return
  fi
  rm -f "$new".*
  outdated "$2"
  say "WARNING: $2 could not be packed; its files are uploaded one by one"
}

lacks() { # what the round lacks so far, for its last line
  [ ${#SKIPPED[@]} -eq 0 ] || printf ', %s stages skipped: %s' "${#SKIPPED[@]}" "${SKIPPED[*]}"
  [ ! -s "$ROOT/empty" ] || printf ', without a row that is ok: %s' "$(paste -s -d ' ' "$ROOT/empty")"
}

fits() { # LEFT "MINUTES ...": one of the stages planned for so many minutes could still start
  local minutes
  for minutes in $2; do
    [ "$1" -lt $((minutes + 20)) ] || return 0
  done
  return 1
}
# share LEFT MINUTES "LATER ...": until when a stage may run, in seconds since 1970, while the stages planned for LATER
# minutes are still wanted. It gets the larger of its minutes and a fifth, and what is left beside the minutes of all of
# them and the 20 more that a stage needs to start. 10 minutes are for what follows a stage that is cut: the pack, its
# check, the upload. It prints nothing when none of the later ones could start after that: there is nothing to protect.
share() {
  local own=$((($2 * 6 + 4) / 5)) spare=$(($1 - 10 - 20)) minutes
  for minutes in $3; do spare=$((spare - minutes)); done
  [ "$spare" -le "$own" ] || own="$spare"
  ! fits $(($1 - 10 - own)) "$3" || echo $(($(date +%s) + own * 60))
}

stage() { # NUMBER NAME KIND PLAN MINUTES HOST_CLASS TOOLS MUST_PASS ASSERT
  local number="$1" name="$2" kind="$3" plan="$4" minutes="$5" class="$6" tools="$7" must="$8" assert="$9"
  local id dir stop="" status left need limit spare try ok=0 later
  id="$kind-$VERSION-$name"
  dir="$(run_dir "$kind" "$id")"
  [ ! -f "$DONE/$id" ] || return 0
  stop="$(python3 "$ROOT/sync.py" get control/stop-after 2>> "$OUT/sync.log")"
  status=$?
  if [ "$status" -eq 0 ]; then
    # Somebody asked for a stop. One that cannot be read as a number stops here.
    [[ "$stop" =~ ^[0-9]+$ ]] || finish 1 "stop-after is '$stop', not a stage number: stopping before stage $number"
    echo "$stop" > "$ROOT/stop-after"
  elif [ "$status" -eq 3 ]; then
    rm -f "$ROOT/stop-after"
  else
    stop="$(cat "$ROOT/stop-after" 2> /dev/null)"
    say "WARNING: could not find out whether a stop was asked for; the last answer was: stop-after=${stop:-none}"
  fi
  if [ -n "$stop" ] && [ "$number" -gt "$stop" ]; then
    left="$(lacks)"
    finish $((${#left} > 0)) "stopped before stage $number ($id), as asked: stop-after=$stop$left"
  fi
  # The minutes of the stages after this one, up to the one to stop after.
  later="$(awk -F'|' -v from="$number" -v to="${stop:-$LAST}" \
    'NR > from && NR <= to + 0 { printf "%s ", $4 }' <<< "$STAGES")"
  for try in 1 2; do
    left="$(minutes_left)"
    # A run that used up its time is packed below; the stage after it finds the deadline.
    [ "$try" = 1 ] || [ "$left" -ge 20 ] || break
    # Never the last 15 minutes. While a later stage is still possible, `share` minutes, both tries together.
    limit=$((left - 15))
    [ -s "$ROOT/$id.until" ] || share "$left" "$minutes" "$later" > "$ROOT/$id.until"
    if [ -s "$ROOT/$id.until" ]; then
      spare=$((($(cat "$ROOT/$id.until") - $(date +%s) + 59) / 60))
      [ "$spare" -ge 0 ] || spare=0
      if fits $((left - spare)) "$later"; then
        if [ "$try" = 2 ] && [ "$spare" -lt 5 ]; then
          say "TIME: $id has used all the time it may have (planned: $minutes minutes): going on with the next stage"
          break
        fi
        [ "$spare" -ge 5 ] || spare=5
        [ "$spare" -ge "$limit" ] || limit="$spare"
      fi
    fi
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
    run_one "$kind" "$plan" "$class" "$tools" "$id" "$limit"
    status=$?
    clean "$kind" "$dir"
    say "END $id status=$status rows=$(rows "$kind" "$dir")"
    if [ "$status" -eq 0 ]; then ok=1; break; fi
    [ "$kind" != soak ] || break
    sleep "$TICK" # what failed may have been one download
  done
  [ ! -d "$dir" ] || pack "$kind" "$id"
  if [ -n "$assert" ]; then
    (cd benchmarks && python3 -m "$assert" "$dir") > "$OUT/$id.assert.txt" 2>&1
    status=$?
    [ "$status" -eq 0 ] || ok=0
    say "ASSERT $id $assert status=$status"
  fi
  touch "$DONE/$id"
  sync_up 900 all || say "WARNING: not everything of $id was uploaded; it is tried again at the end"
  if [ "$must" = 1 ] && { [ "$ok" != 1 ] || ! passed "$kind" "$dir"; }; then
    finish 1 "$id had to pass and did not: stopping"
  fi
  if [ "$(rows "$kind" "$dir")" -eq 0 ] || ! usable "$kind" "$dir"; then
    # The next stage may be another harness on another source: this one's failure is not its failure.
    echo "$id" >> "$ROOT/empty"
    say "NO RESULT: $id has $(rows "$kind" "$dir") rows and none is ok: going on with the next stage"
  fi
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
# And the bucket takes what is written to it: one object goes there and back before any paid work. Results that cannot
# be saved are not worth the round.
proof="$INSTANCE $(date +%s)" try=0
until echo "$proof" > "$OUT/write-check" && sync_up 120 light &&
  [ "$(python3 "$ROOT/sync.py" get out/write-check 2>> "$OUT/sync.log")" = "$proof" ]; do
  try=$((try + 1))
  [ "$try" -lt 3 ] || finish 1 "NOT STARTED: nothing can be saved, since the bucket does not keep what is uploaded to it"
  sleep "$TICK"
done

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
number=0 LAST="$(grep -c . <<< "$STAGES")"
while IFS='|' read -r name kind plan minutes class tools must assert <&3; do
  number=$((number + 1))
  stage "$number" "$name" "$kind" "$plan" "$minutes" "$class" "$tools" "$must" "$assert"
done 3<<< "$STAGES"
lacking="$(lacks)"
[ -z "$lacking" ] || finish 1 "queue ended$lacking"
finish 0 "queue complete"
