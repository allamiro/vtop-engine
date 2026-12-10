#!/usr/bin/env bash
# Engine upgrade under load (#743, row C4 of the 1.0 release gate, #714): the
# archive engine's binary is swapped mid-run from released ones to this build
# over the same ledger, work directory, consumer group and bucket, while a
# producer keeps writing to the Kafka topic it archives.
#
# System model: one crash-recovery engine process (`vtopctl run`) at a time,
# a real Kafka broker, the lab's MinIO and a SQLite ledger; a partially
# synchronous network; honest processes. The fault is the operator's binary
# swap: each binary in ENGINE_UPGRADE_FROM (oldest first) runs until it has
# committed ENGINE_UPGRADE_STEP_RECORDS more records and is then stopped,
# with SIGKILL (ENGINE_UPGRADE_STOP=kill: the swap lands wherever the engine
# is, so a batch the old binary had in flight is the new binary's to recover)
# or SIGTERM (=term: an orderly stop, the upgrade docs/reference/compatibility.md
# describes for state at rest). This build runs last and drains the topic.
#
# Invariants:
#   safety   the commit rule at every swap and at the end: the group's
#            committed offset never passes the end of the highest range the
#            ledger records as VERIFIED, and no SOURCE_COMMITTED row lacks the
#            VERIFIED write's evidence (sweep_checks.py commit-rule)
#   safety   no hole: this build's `vtopctl audit-coverage --check-storage`
#            passes over the ledger every binary wrote to, and `vtopctl scrub`
#            reads every committed object back clean, the older releases'
#            manifests included; and every produced record is found in the
#            objects the store holds, counted by this harness
#   safety   duplicates only where the at-least-once window is open: at most
#            one batch's records for each SIGKILL swap (one batch in flight),
#            none for an orderly stop (docs/ARCHITECTURE.md section 13)
#   liveness each binary commits ENGINE_UPGRADE_STEP_RECORDS more records
#            within ENGINE_UPGRADE_TIMEOUT_SECONDS of its start, and this
#            build commits the rest and stops cleanly on SIGTERM
#
# Needs: ENGINE_UPGRADE_FROM, the released vtopctl binaries (Kafka is a
# default feature of the published archives); this build's vtopctl with the
# Kafka feature (CHAOS_VTOPCTL, or target/$CHAOS_PROFILE/vtopctl); a running
# Kafka container with the Apache CLI tools (ENGINE_SWEEP_KAFKA_CONTAINER,
# found by image when unset) and MinIO from docker-compose.yml, as the engine
# crash sweep (run-sweep.sh) uses them; docker, python3, timeout, tar.
#
# Knobs (validated below):
#   ENGINE_UPGRADE_FROM          released vtopctl binaries, oldest first,
#                                separated by spaces (required)
#   ENGINE_UPGRADE_STOP          `kill` (default) or `term`
#   ENGINE_UPGRADE_RECORDS       records produced in all (default 3000)
#   ENGINE_UPGRADE_STEP_RECORDS  records each released binary commits before
#                                it is swapped (default 600)
#   ENGINE_UPGRADE_BATCH_RECORDS records per batch (default 50)
#   ENGINE_UPGRADE_TIMEOUT_SECONDS bound on each wait (default 180)
#   ENGINE_SWEEP_KAFKA_BOOTSTRAP, ENGINE_SWEEP_KAFKA_CONTAINER,
#   ENGINE_SWEEP_S3_ENDPOINT, ENGINE_SWEEP_BUCKET  as for run-sweep.sh
set -euo pipefail
umask 077
export CHAOS_NO_CERTS=1
SCENARIO="engine-upgrade"
# shellcheck source=scripts/live-chaos/lib.sh
source "$(dirname "${BASH_SOURCE[0]}")/../lib.sh"
CHECKS="$SCRIPT_DIR/engine/sweep_checks.py"

UPGRADE_FROM="${ENGINE_UPGRADE_FROM:-}"
STOP="${ENGINE_UPGRADE_STOP:-kill}"
RECORDS="${ENGINE_UPGRADE_RECORDS:-3000}"
STEP_RECORDS="${ENGINE_UPGRADE_STEP_RECORDS:-600}"
BATCH_RECORDS="${ENGINE_UPGRADE_BATCH_RECORDS:-50}"
TIMEOUT="${ENGINE_UPGRADE_TIMEOUT_SECONDS:-180}"
KAFKA_BOOTSTRAP="${ENGINE_SWEEP_KAFKA_BOOTSTRAP:-localhost:9092}"
KAFKA_CONTAINER="${ENGINE_SWEEP_KAFKA_CONTAINER:-}"
S3_ENDPOINT="${ENGINE_SWEEP_S3_ENDPOINT:-http://127.0.0.1:9000}"
BUCKET="${ENGINE_SWEEP_BUCKET:-telemetry-upgrade}"
RECORD_PREFIX="upgrade-record-"
export AWS_ACCESS_KEY_ID="${AWS_ACCESS_KEY_ID:-minioadmin}"
export AWS_SECRET_ACCESS_KEY="${AWS_SECRET_ACCESS_KEY:-minioadmin}"
export AWS_REGION="${AWS_REGION:-us-east-1}"

[[ -n "$UPGRADE_FROM" ]] || fail "set ENGINE_UPGRADE_FROM to the released vtopctl binaries to swap from, oldest first"
[[ "$STOP" == "kill" || "$STOP" == "term" ]] || fail "ENGINE_UPGRADE_STOP must be kill or term, got '$STOP'"
require_integer_in_range ENGINE_UPGRADE_RECORDS "$RECORDS" 100 1000000
require_integer_in_range ENGINE_UPGRADE_BATCH_RECORDS "$BATCH_RECORDS" 1 "$RECORDS"
require_integer_in_range ENGINE_UPGRADE_TIMEOUT_SECONDS "$TIMEOUT" 10 3600
RECORDS=$((10#$RECORDS))
BATCH_RECORDS=$((10#$BATCH_RECORDS))
TIMEOUT=$((10#$TIMEOUT))
read -r -a FROM_BINS <<< "$UPGRADE_FROM"
# Every released binary commits its step, and this build still has records
# left to archive when it takes over: it must be seen to write, not only to
# read what the others wrote. Each released binary can overshoot its step by
# up to one batch, so a batch per released binary is reserved as well.
require_integer_in_range ENGINE_UPGRADE_STEP_RECORDS "$STEP_RECORDS" 1 \
  $(((RECORDS - ${#FROM_BINS[@]} * BATCH_RECORDS) / (${#FROM_BINS[@]} + 1)))
STEP_RECORDS=$((10#$STEP_RECORDS))
[[ "$BUCKET" =~ ^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$ ]] \
  || fail "ENGINE_SWEEP_BUCKET is not a valid bucket name: '$BUCKET'"
for tool in docker python3 timeout tar; do
  require_command "$tool" "The engine upgrade needs $tool on PATH."
done
[[ -x "$VTOPCTL" ]] || fail "missing $VTOPCTL: build it with 'cargo build -p vtop-cli --bin vtopctl'"
HEAD_VTOPCTL="$VTOPCTL"
declare -a STAGE_BIN=() STAGE_RELEASE=()
for bin in "${FROM_BINS[@]}"; do
  [[ -x "$bin" ]] || fail "ENGINE_UPGRADE_FROM names $bin, which is not executable"
  STAGE_BIN+=("$bin")
  STAGE_RELEASE+=("$("$bin" --version | awk '{print $NF}')")
done
STAGE_BIN+=("$HEAD_VTOPCTL")
STAGE_RELEASE+=("$("$HEAD_VTOPCTL" --version | awk '{print $NF}')")
LAST=$((${#STAGE_BIN[@]} - 1))

if [[ -z "$KAFKA_CONTAINER" ]]; then
  KAFKA_CONTAINER="$(docker ps --filter "ancestor=apache/kafka:4.3.1" --format '{{.ID}}' | head -1)"
  [[ -n "$KAFKA_CONTAINER" ]] \
    || fail "no running apache/kafka:4.3.1 container; start one or set ENGINE_SWEEP_KAFKA_CONTAINER"
fi
kafka_tool() { # <tool> <args...> — an Apache Kafka CLI tool inside the broker's container
  local tool="$1"
  shift
  timeout 120 docker exec -i "$KAFKA_CONTAINER" "/opt/kafka/bin/$tool" \
    --bootstrap-server localhost:9092 "$@"
}

init_workdir
RUN_ID="$(date +%s)-$$"
TOPIC="vtop-upgrade-$RUN_ID"
GROUP="vtop-upgrade-$RUN_ID"
PREFIX="upgrade-$RUN_ID"
DIR="$WORKDIR/engine"
mkdir -p "$DIR"
chain=""
for ((i = 0; i <= LAST; i++)); do chain+="${chain:+ -> }${STAGE_RELEASE[i]}"; done
log "swapping $chain (stop: $STOP), $RECORDS records, $BATCH_RECORDS a batch"

kafka_tool kafka-topics.sh --create --if-not-exists --topic "$TOPIC" \
  --partitions 1 --replication-factor 1 > /dev/null

# The same engine config every binary runs, as the crash sweep writes it:
# one batch in flight, so a SIGKILL can leave at most one batch to archive
# twice.
cat > "$DIR/config.yaml" <<EOF
engine:
  name: vtop-upgrade
  tenant: upgrade
  state_store: "sqlite://$DIR/state.db"
  work_dir: "$DIR/work"
  log_level: info
batching:
  max_records: $BATCH_RECORDS
  max_bytes: 104857600
  max_batch_age_seconds: 2
  source_poll_wait_ms: 250
  idle_poll_interval_ms: 500
  max_concurrent_batches: 1
compression:
  type: gzip
  level: 1
checksum:
  algorithm: sha256
sources:
  kafka:
    enabled: true
    bootstrap_servers: ["$KAFKA_BOOTSTRAP"]
    consumer_group: "$GROUP"
    topic_include_regex: "^${TOPIC}\$"
    auto_offset_reset: earliest
    enable_auto_commit: false
upload:
  backend: s3_native
  bucket: "$BUCKET"
  prefix: "$PREFIX"
  endpoint_url: "$S3_ENDPOINT"
  region: us-east-1
  force_path_style: true
  verify_tls: false
  create_bucket: true
  require_strong_verification: true
EOF

# The producer: RECORDS numbered records in chunks, a chunk about every
# second, so every binary archives a topic that is still growing.
CHUNK=100
producer() {
  local start=0 end
  while ((start < RECORDS)); do
    end=$((start + CHUNK < RECORDS ? start + CHUNK : RECORDS))
    # The numbering runs in the pipeline's own subshell; `start` moves here.
    for ((j = start; j < end; j++)); do
      printf '%s%06d payload for the engine upgrade %s\n' "$RECORD_PREFIX" "$j" "$RUN_ID"
    done | kafka_tool kafka-console-producer.sh --topic "$TOPIC" > /dev/null
    start="$end"
    echo "$start" > "$WORKDIR/produced"
    sleep 0.5
  done
}
producer > "$WORKDIR/logs/producer.log" 2>&1 &
PRODUCER_PID=$!
echo "$PRODUCER_PID" >> "$WORKDIR/pids"

# group_committed — the group's committed offset on the partition (`-` when
# it has none), or non-zero with the tool's error.
group_committed() {
  local out code=0
  out="$(kafka_tool kafka-consumer-groups.sh --describe --group "$GROUP" 2>&1)" || code=$?
  if ((code != 0)); then
    echo "kafka-consumer-groups.sh exited $code: $(tail -n 3 <<< "$out" | tr '\n' ' ')" >&2
    return 1
  fi
  python3 "$CHECKS" group-offset "$GROUP" "$TOPIC" 0 <<< "$out"
}
committed_now() { # the committed offset as a number, 0 when there is none
  local c
  c="$(group_committed 2> /dev/null)" || return 1
  [[ "$c" == "-" ]] && c=0
  echo "$c"
}

check_commit_rule() { # <when> — with the engine stopped, so nothing moves
  local when="$1" committed="" ledger _
  for _ in 1 2 3; do
    committed="$(group_committed 2> "$DIR/group-query.err")" && break
    committed=""
    sleep 2
  done
  [[ -n "$committed" ]] || fail "$when: the group's committed offset was not read: $(cat "$DIR/group-query.err")"
  ledger="$(python3 "$CHECKS" ledger --sqlite "$DIR/state.db" kafka "$TOPIC" 0 "$GROUP")" \
    || fail "$when: the ledger was not read"
  printf '%s committed=%s ledger=%s\n' "$when" "$committed" "$ledger" >> "$DIR/commit-rule.log"
  python3 "$CHECKS" commit-rule "$committed" "$ledger" "swap" "$when" kafka >> "$DIR/commit-rule.log" 2>&1 \
    || fail "$(tail -n 1 "$DIR/commit-rule.log")"
  log "$when: the commit rule holds (group at $committed; ledger $(python3 -c 'import json,sys; print(json.loads(sys.argv[1])["states"])' "$ledger"))"
}

drained() { # every record committed at the source and in the ledger
  local committed ledger
  committed="$(group_committed 2>&1)" || { echo "the group's committed offset was not read: $committed"; return 1; }
  ledger="$(python3 "$CHECKS" ledger --sqlite "$DIR/state.db" kafka "$TOPIC" 0 "$GROUP" 2>&1)" \
    || { echo "the ledger was not read: $ledger"; return 1; }
  if [[ "$committed" == "$RECORDS" ]] \
    && python3 -c 'import json,sys; s=json.loads(sys.argv[1]); sys.exit(0 if s["committed_end"] == int(sys.argv[2]) and not s["in_flight"] else 1)' \
      "$ledger" "$((RECORDS - 1))"; then
    return 0
  fi
  echo "committed=$committed of $RECORDS; ledger=$ledger"
  return 1
}

# kill_in_flight <pid> <ledger> <timeout-seconds> — SIGKILL <pid> while the
# ledger holds a row in flight (sweep_checks.IN_FLIGHT less BATCHING: a batch
# the engine has sealed and not yet committed). Read-only polling, a few
# milliseconds apart, from one process. When a poll sees such a row the engine
# is SIGSTOPped and the ledger read again: a frozen process commits nothing,
# so the row seen then is the row the SIGKILL leaves behind (a transaction it
# had not finished is rolled back). If the row has meanwhile committed, the
# engine is SIGCONTed and polling goes on. Non-zero when no kill landed.
KILL_IN_FLIGHT_PY="$(cat <<'PY'
import os, signal, sqlite3, sys, time
from pathlib import Path
pid, db, timeout, checks = int(sys.argv[1]), sys.argv[2], float(sys.argv[3]), sys.argv[4]
sys.path.insert(0, checks)
from sweep_checks import IN_FLIGHT
states = sorted(s.lower() for s in IN_FLIGHT - {"BATCHING"})
query = f"SELECT state FROM batches WHERE state IN ({','.join('?' * len(states))}) LIMIT 1"
uri = Path(db).resolve().as_uri() + "?mode=ro"


def in_flight():  # the state of a row in flight, or None; raises while unreadable
    conn = sqlite3.connect(uri, uri=True, timeout=0.05)
    try:
        row = conn.execute(query, states).fetchone()
    finally:
        conn.close()
    return row[0] if row else None


deadline = time.monotonic() + timeout
while time.monotonic() < deadline:
    try:
        seen = in_flight()
    except sqlite3.OperationalError:
        seen = None  # no schema yet, or a writer holding the lock
    if seen:
        os.kill(pid, signal.SIGSTOP)
        frozen = None
        for _ in range(200):  # a writer frozen mid-commit may hold the lock
            try:
                frozen = in_flight()
                break
            except sqlite3.OperationalError:
                time.sleep(0.01)
        if frozen:
            os.kill(pid, signal.SIGKILL)
            print(frozen)
            sys.exit(0)
        os.kill(pid, signal.SIGCONT)
    time.sleep(0.005)
sys.exit(1)
PY
)"
kill_in_flight() {
  python3 -c "$KILL_IN_FLIGHT_PY" "$1" "$2" "$3" "$SCRIPT_DIR/engine"
}

# --- the swaps -------------------------------------------------------------------
KILLS=0
before=0
for ((stage = 0; stage < LAST; stage++)); do
  release="${STAGE_RELEASE[stage]}"
  VTOPCTL="${STAGE_BIN[stage]}" engine_start "$DIR/config.yaml" "$DIR/run-$stage-$release.log"
  pid="$ENGINE_PID"
  want=$((before + STEP_RECORDS))
  deadline=$((SECONDS + TIMEOUT))
  until now="$(committed_now)" && ((now >= want)); do
    kill -0 "$pid" 2> /dev/null \
      || fail "$release exited before it committed $want records: $(tail -n 10 "$DIR/run-$stage-$release.log")"
    ((SECONDS < deadline)) \
      || fail "$release committed ${now:-?} of the $want records it was given ${TIMEOUT}s for: $(tail -n 10 "$DIR/run-$stage-$release.log")"
    sleep 0.5
  done
  if [[ "$STOP" == "kill" ]]; then
    # The kill lands while a batch is in flight (a ledger row sealed and not
    # yet SOURCE_COMMITTED), so the swap hands this build a batch the old
    # binary had started: the poller freezes the engine when it reads such a
    # row, reads the ledger again, and sends the SIGKILL only if the row is
    # still in flight. The ledger is read once more after the kill.
    kill_in_flight "$pid" "$DIR/state.db" "$TIMEOUT" > /dev/null \
      || fail "$release: no batch was in flight within ${TIMEOUT}s of the step, so the swap could not land mid-batch"
    wait "$pid" 2> /dev/null || true
    in_flight="$(python3 "$CHECKS" ledger --sqlite "$DIR/state.db" kafka "$TOPIC" 0 "$GROUP" \
      | python3 -c 'import json,sys; print(" ".join(r["state"] for r in json.load(sys.stdin)["in_flight"]))')"
    [[ -n "$in_flight" ]] \
      || fail "$release: the SIGKILL landed after the in-flight batch had committed; the swap was not mid-batch"
    KILLS=$((KILLS + 1))
    how="SIGKILLed with a batch in flight (ledger: $in_flight)"
  else
    kill -TERM "$pid" 2> /dev/null || true
    code=0
    stop_deadline=$((SECONDS + STOP_TIMEOUT_SECONDS * 3))
    while kill -0 "$pid" 2> /dev/null; do
      ((SECONDS < stop_deadline)) || fail "$release did not stop within $((STOP_TIMEOUT_SECONDS * 3))s of SIGTERM"
      sleep 0.2
    done
    wait "$pid" || code=$?
    [[ $code -eq 0 ]] || fail "$release exited $code after SIGTERM, not 0: $(tail -n 10 "$DIR/run-$stage-$release.log")"
    how="stopped by SIGTERM"
  fi
  log "$release committed $now records and was $how; $(cat "$WORKDIR/produced" 2> /dev/null || echo 0) produced so far"
  check_commit_rule "after $release was $how"
  before="$now"
done

# --- this build takes over and drains ----------------------------------------------
release="${STAGE_RELEASE[LAST]}"
VTOPCTL="$HEAD_VTOPCTL" engine_start "$DIR/config.yaml" "$DIR/run-$LAST-$release.log"
deadline=$((SECONDS + TIMEOUT))
while kill -0 "$PRODUCER_PID" 2> /dev/null; do
  ((SECONDS < deadline)) || fail "the producer did not finish its $RECORDS records within ${TIMEOUT}s"
  sleep 0.5
done
wait "$PRODUCER_PID" || fail "the producer failed: $(tail -n 5 "$WORKDIR/logs/producer.log")"
end_offset="$(kafka_tool kafka-get-offsets.sh --topic "$TOPIC" | awk -F: '{print $3}')"
[[ "$end_offset" == "$RECORDS" ]] || fail "the topic's end offset is '$end_offset', not the $RECORDS records produced"
engine_drain "$ENGINE_PID" "$DIR/run-$LAST-$release.log" "$TIMEOUT" drained
check_commit_rule "after $release drained"
grep -qi "refus\|newer" "$DIR/run-$LAST-$release.log" \
  && log "note: $release logged: $(grep -i -m 3 "refus\|newer" "$DIR/run-$LAST-$release.log" | tr '\n' ' ')"

# --- no hole, by this build's checkers and by an independent count ---------------
assert_archive_coverage "$DIR/config.yaml" "$DIR/coverage.log"
log "audit-coverage --check-storage and scrub are clean; their last lines: $(grep -v '^ *$' "$DIR/coverage.log" | tail -n 2 | tr '\n' ' ')"
readback_records "$BUCKET" "$PREFIX" "$DIR/readback"
counts="$(python3 "$CHECKS" readback "$DIR/readback" "$RECORDS" "$RECORD_PREFIX")"
echo "$counts" > "$DIR/readback.json"
read -r missing extra unexpected < <(python3 -c 'import json,sys; c=json.loads(sys.argv[1]); print(len(c["missing"]), c["extra_copies"], len(c["unexpected"]))' "$counts")
((missing == 0)) || fail "$missing of $RECORDS records are missing from the store (a hole): $counts"
((unexpected == 0)) || fail "the store holds records the producer did not write: $counts"
allowed=$((KILLS * BATCH_RECORDS))
((extra <= allowed)) \
  || fail "$extra duplicate record copies after $KILLS SIGKILL swap(s); at most $allowed are allowed: $counts"
# Which manifest versions the archive holds: the releases' and this build's
# writers can differ (0.4 is the default writer from v0.12.0), and scrub
# verified every one above.
manifests="$(python3 - "$DIR/readback" <<'PY'
import collections, json, pathlib, sys
seen = collections.Counter()
for path in pathlib.Path(sys.argv[1]).rglob("*.manifest.json"):
    try:
        seen[str(json.loads(path.read_text()).get("version"))] += 1
    except ValueError:
        seen["unreadable"] += 1
print(", ".join(f"{v} x{n}" for v, n in sorted(seen.items())) or "none")
PY
)"
log "PASS: $chain (stop: $STOP): all $RECORDS records archived, $extra duplicate copies (allowed $allowed), manifests by version: $manifests"
