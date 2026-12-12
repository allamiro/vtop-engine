#!/usr/bin/env bash
# Engine upgrade under load (#743, row C4 of the 1.0 release gate, #714): the
# archive engine's binary is swapped mid-run from released ones to this build
# over the same ledger, work directory, consumer group and bucket, while a
# producer keeps writing to the Kafka topic it archives.
#
# System model: one crash-recovery engine process (`vtopctl run`) at a time,
# a real Kafka broker, the lab's MinIO and a SQLite or PostgreSQL ledger
# (ENGINE_UPGRADE_BACKEND); a partially synchronous network; honest
# processes. The fault is the operator's binary
# swap: each binary in ENGINE_UPGRADE_FROM (oldest first) runs until it has
# committed ENGINE_UPGRADE_STEP_RECORDS more records and is then stopped,
# with SIGKILL (ENGINE_UPGRADE_STOP=kill: the swap lands wherever the engine
# is, so a batch the old binary had in flight is the new binary's to recover)
# or SIGTERM (=term: an orderly stop, the upgrade docs/reference/compatibility.md
# describes for state at rest). This build runs last and drains the topic.
#
# On PostgreSQL the operator's steps are part of the swap: the first released
# binary runs `vtopctl migrate` on a fresh database before it starts, and this
# build runs its own `vtopctl migrate` before it takes over (the ledger's
# migrations are explicit there, never run by `vtopctl run`). After this build
# has drained, the last released binary reads the ledger back with `status`
# and `list-batches` and must list the same batches in the same states:
# the downgrade read the policy promises N-1 only, so a PostgreSQL run takes
# the previous release alone and refuses more. Its database is dropped at exit.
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
#   safety   on PostgreSQL, this build's `vtopctl migrate` exits 0 on the
#            ledger the release wrote, and the release reads back what this
#            build wrote: its `status` and `list-batches` exit 0 and list the
#            batches and states this build lists
#   liveness each binary commits ENGINE_UPGRADE_STEP_RECORDS more records
#            within ENGINE_UPGRADE_TIMEOUT_SECONDS of its start, and this
#            build commits the rest and stops cleanly on SIGTERM
#
# Needs: ENGINE_UPGRADE_FROM, the released vtopctl binaries (Kafka is a
# default feature of the published archives); this build's vtopctl with the
# Kafka feature (CHAOS_VTOPCTL, or target/$CHAOS_PROFILE/vtopctl); a running
# Kafka container with the Apache CLI tools (ENGINE_SWEEP_KAFKA_CONTAINER,
# found by image when unset) and MinIO from docker-compose.yml, as the engine
# crash sweep (run-sweep.sh) uses them; docker, python3, timeout, tar. For
# the PostgreSQL ledger, every binary built with the `postgres` feature as
# well (the published archives lack it, so the release is built from its
# tag; a binary without it fails at its `vtopctl migrate`), and a running
# PostgreSQL container whose psql the harness reads the ledger with
# (ENGINE_UPGRADE_PG_CONTAINER).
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
#   ENGINE_UPGRADE_BACKEND       the ledger: `sqlite` (default) or `postgres`
#   ENGINE_UPGRADE_PG_CONTAINER  container running PostgreSQL (psql inside it
#                                reads the ledger); required for `postgres`
#   ENGINE_UPGRADE_PG_USER, ENGINE_UPGRADE_PG_PASSWORD  the role (default
#                                vtop/vtop), allowed to create databases
#   ENGINE_UPGRADE_PG_HOSTPORT   the server as the engine sees it, plaintext
#                                (default localhost:5432)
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
BACKEND="${ENGINE_UPGRADE_BACKEND:-sqlite}"
PG_CONTAINER="${ENGINE_UPGRADE_PG_CONTAINER:-}"
PG_USER="${ENGINE_UPGRADE_PG_USER:-vtop}"
PG_PASSWORD="${ENGINE_UPGRADE_PG_PASSWORD:-vtop}"
PG_HOSTPORT="${ENGINE_UPGRADE_PG_HOSTPORT:-localhost:5432}"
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
[[ "$BACKEND" == "sqlite" || "$BACKEND" == "postgres" ]] \
  || fail "ENGINE_UPGRADE_BACKEND must be sqlite or postgres, got '$BACKEND'"
[[ "$BACKEND" == "sqlite" || -n "$PG_CONTAINER" ]] \
  || fail "ENGINE_UPGRADE_BACKEND=postgres needs ENGINE_UPGRADE_PG_CONTAINER, the container running PostgreSQL"
[[ "$PG_USER" =~ ^[a-z_][a-z0-9_]*$ && "$PG_PASSWORD" =~ ^[A-Za-z0-9_-]+$ \
  && "$PG_HOSTPORT" =~ ^[A-Za-z0-9.-]+:[0-9]+$ ]] \
  || fail "ENGINE_UPGRADE_PG_USER, _PG_PASSWORD or _PG_HOSTPORT is not a plain name, password or host:port"
require_integer_in_range ENGINE_UPGRADE_RECORDS "$RECORDS" 100 1000000
require_integer_in_range ENGINE_UPGRADE_BATCH_RECORDS "$BATCH_RECORDS" 1 "$RECORDS"
require_integer_in_range ENGINE_UPGRADE_TIMEOUT_SECONDS "$TIMEOUT" 10 3600
RECORDS=$((10#$RECORDS))
BATCH_RECORDS=$((10#$BATCH_RECORDS))
TIMEOUT=$((10#$TIMEOUT))
read -r -a FROM_BINS <<< "$UPGRADE_FROM"
# Only N-1 shares a PostgreSQL ledger with this build
# (docs/reference/compatibility.md), so a PostgreSQL run swaps from one
# release: a chain would hand the ledger from release to release, a path the
# policy does not support, and only the first would run its own migrate.
[[ "$BACKEND" == "sqlite" || ${#FROM_BINS[@]} -eq 1 ]] \
  || fail "ENGINE_UPGRADE_BACKEND=postgres swaps from one release (the previous one) only; ENGINE_UPGRADE_FROM names ${#FROM_BINS[@]}"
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
pg_psql() { # <database> <sql> — one statement through the server's own psql
  timeout 60 docker exec -i -e PGOPTIONS='-c client_min_messages=warning' "$PG_CONTAINER" \
    psql --no-psqlrc -v ON_ERROR_STOP=1 -tA \
    -U "$PG_USER" -d "$1" -c "$2"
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
log "swapping $chain (stop: $STOP, ledger: $BACKEND), $RECORDS records, $BATCH_RECORDS a batch"

# The ledger: a SQLite file in the work directory, or a database of its own
# on the PostgreSQL server, whose URL the engine reads from the environment
# as a deployment does.
LEDGER_DB=""
# The run's database goes at exit, on a pass and on a failure alike, after
# its rows are copied into the work directory (the job uploads them when it
# fails). lib.sh's cleanup calls this and keeps the script's exit status.
chaos_extra_cleanup() {
  [[ -n "$LEDGER_DB" ]] || return 0
  pg_psql "$LEDGER_DB" "SELECT COALESCE(json_agg(t ORDER BY t.created_at, t.batch_id), '[]'::json) FROM (SELECT * FROM batches) t" \
    > "$DIR/ledger-rows.json" 2> /dev/null || true
  pg_psql postgres "DROP DATABASE IF EXISTS $LEDGER_DB WITH (FORCE)" > /dev/null 2>&1 \
    || log "note: the PostgreSQL database $LEDGER_DB was not dropped"
}
if [[ "$BACKEND" == "postgres" ]]; then
  LEDGER_DB="vtop_upgrade_${RUN_ID//-/_}"
  pg_psql postgres "SELECT 1" > /dev/null 2> "$DIR/pg-ready.err" \
    || fail "PostgreSQL in container $PG_CONTAINER did not answer: $(tail -n 3 "$DIR/pg-ready.err")"
  pg_psql postgres "DROP DATABASE IF EXISTS $LEDGER_DB" > /dev/null
  pg_psql postgres "CREATE DATABASE $LEDGER_DB" > /dev/null
  export VTOP_STATE_STORE="postgres://$PG_USER:$PG_PASSWORD@$PG_HOSTPORT/$LEDGER_DB?sslmode=disable"
  STATE_STORE="{ env: VTOP_STATE_STORE }"
else
  STATE_STORE="\"sqlite://$DIR/state.db\""
fi

kafka_tool kafka-topics.sh --create --if-not-exists --topic "$TOPIC" \
  --partitions 1 --replication-factor 1 > /dev/null

# The same engine config every binary runs, as the crash sweep writes it:
# one batch in flight, so a SIGKILL can leave at most one batch to archive
# twice.
cat > "$DIR/config.yaml" <<EOF
engine:
  name: vtop-upgrade
  tenant: upgrade
  state_store: $STATE_STORE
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

# On PostgreSQL the first release migrates the empty database, the
# deployment step `vtopctl run` never takes itself. A binary built without
# the `postgres` feature stops here.
if [[ "$BACKEND" == "postgres" ]]; then
  "${STAGE_BIN[0]}" migrate --config "$DIR/config.yaml" > "$DIR/migrate-0-${STAGE_RELEASE[0]}.log" 2>&1 \
    || fail "${STAGE_RELEASE[0]}'s vtopctl migrate failed on $LEDGER_DB (is it built with the postgres feature?): $(tail -n 5 "$DIR/migrate-0-${STAGE_RELEASE[0]}.log")"
  log "${STAGE_RELEASE[0]} migrated the PostgreSQL ledger $LEDGER_DB"
fi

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

# The ledger as the checks read it: one JSON summary of the topic's rows.
# SQLite is opened read-only by the checks themselves (a read-write
# connection would checkpoint the WAL a kill left); PostgreSQL is asked
# through psql for the rows as JSON, which the checks then read, as the
# crash sweep (run-sweep.sh) does.
ledger_json() {
  local rows
  if [[ "$BACKEND" == "sqlite" ]]; then
    python3 "$CHECKS" ledger --sqlite "$DIR/state.db" kafka "$TOPIC" 0 "$GROUP"
    return
  fi
  rows="$(pg_psql "$LEDGER_DB" "SELECT COALESCE(json_agg(t ORDER BY t.created_at, t.batch_id), '[]'::json) FROM (SELECT batch_id, state, progress_end_json, verification_class, object_uri, manifest_uri, created_at FROM batches WHERE source_type = 'kafka') t" 2>&1)" \
    || { echo "could not read the PostgreSQL ledger $LEDGER_DB: $rows" >&2; return 1; }
  python3 "$CHECKS" ledger --rows-json kafka "$TOPIC" 0 "$GROUP" <<< "$rows"
}

check_commit_rule() { # <when> — with the engine stopped, so nothing moves
  local when="$1" committed="" ledger _
  for _ in 1 2 3; do
    committed="$(group_committed 2> "$DIR/group-query.err")" && break
    committed=""
    sleep 2
  done
  [[ -n "$committed" ]] || fail "$when: the group's committed offset was not read: $(cat "$DIR/group-query.err")"
  ledger="$(ledger_json 2> "$DIR/ledger-query.err")" \
    || fail "$when: the ledger was not read: $(cat "$DIR/ledger-query.err")"
  printf '%s committed=%s ledger=%s\n' "$when" "$committed" "$ledger" >> "$DIR/commit-rule.log"
  python3 "$CHECKS" commit-rule "$committed" "$ledger" "swap" "$when" kafka >> "$DIR/commit-rule.log" 2>&1 \
    || fail "$(tail -n 1 "$DIR/commit-rule.log")"
  log "$when: the commit rule holds (group at $committed; ledger $(python3 -c 'import json,sys; print(json.loads(sys.argv[1])["states"])' "$ledger"))"
}

drained() { # every record committed at the source and in the ledger
  local committed ledger
  committed="$(group_committed 2>&1)" || { echo "the group's committed offset was not read: $committed"; return 1; }
  ledger="$(ledger_json 2>&1)" \
    || { echo "the ledger was not read: $ledger"; return 1; }
  if [[ "$committed" == "$RECORDS" ]] \
    && python3 -c 'import json,sys; s=json.loads(sys.argv[1]); sys.exit(0 if s["committed_end"] == int(sys.argv[2]) and not s["in_flight"] else 1)' \
      "$ledger" "$((RECORDS - 1))"; then
    return 0
  fi
  echo "committed=$committed of $RECORDS; ledger=$ledger"
  return 1
}

# kill_in_flight <pid> <timeout-seconds> — SIGKILL <pid> while the
# ledger holds a row in flight (sweep_checks.IN_FLIGHT less BATCHING: a batch
# the engine has sealed and not yet committed). Read-only polling, a few
# milliseconds apart, from one process. When a poll sees such a row the engine
# is SIGSTOPped and the ledger read again: a frozen process commits nothing,
# so the row seen then is the row the SIGKILL leaves behind (a transaction it
# had not finished is rolled back). If the row has meanwhile committed, the
# engine is SIGCONTed and polling goes on. Exit 0 when the kill landed (the
# state is printed), 1 when no batch was in flight before the timeout, 2 when
# the ledger could not be polled, 3 when the engine had already exited, 4 on
# any other error: each is reported as itself, never as "no batch".
KILL_IN_FLIGHT_PY="$(cat <<'PY'
import os, signal, sqlite3, sys, time
from pathlib import Path


def fault(kind, err, tb):  # an error outside the poll itself (an import, the arguments)
    print(f"the poller failed: {kind.__name__}: {err}", file=sys.stderr)
    os._exit(4)


sys.excepthook = fault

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


def poll():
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
                return 0
            os.kill(pid, signal.SIGCONT)
        time.sleep(0.005)
    print(f"no batch was in flight within {timeout:.0f} s", file=sys.stderr)
    return 1


try:
    code = poll()
except ProcessLookupError:
    print(f"the engine (pid {pid}) had already exited", file=sys.stderr)
    code = 3
except Exception as err:  # anything else is a fault of the poller, named as one
    print(f"the poller failed: {type(err).__name__}: {err}", file=sys.stderr)
    code = 4
sys.exit(code)
PY
)"
# The same poller over PostgreSQL, with the same exit codes. One psql
# session stays open in the server's container for the whole wait, a query
# written to it per poll: a `docker exec` per poll would take tens of
# milliseconds and miss most of a batch's time in flight. psql's output is
# line-buffered (stdbuf), and every answer is exactly one line, since every
# query returns one row. The engine's writes are transactions on the server,
# so a frozen engine cannot start one; but the server finishes a COMMIT it
# has already received whether or not the client still runs (a WAL flush can
# take well over 100 ms on a busy runner). So after the SIGSTOP the poller
# waits, up to 2 s, until no other session on the ledger's database is
# `active` in pg_stat_activity, and only then reads the ledger again; when
# that never happens, or cannot be read, the poller fails (exit 2) rather
# than kill on a guess. The read after the kill (below) is the backstop: it
# must still find a sealed batch.
KILL_IN_FLIGHT_PG_PY="$(cat <<'PY'
import os, select, signal, subprocess, sys, time


def fault(kind, err, tb):  # an error outside the poll itself (an import, the arguments)
    print(f"the poller failed: {kind.__name__}: {err}", file=sys.stderr)
    os._exit(4)


sys.excepthook = fault

pid, container, user, db = int(sys.argv[1]), sys.argv[2], sys.argv[3], sys.argv[4]
timeout, checks = float(sys.argv[5]), sys.argv[6]
sys.path.insert(0, checks)
from sweep_checks import IN_FLIGHT
# The engine stores states in lower case; sweep_checks.summarize upper-cases
# what it reads, so compare case-blind and leave the case to the checks.
states = sorted(s.lower() for s in IN_FLIGHT - {"BATCHING"})
IN_FLIGHT_SQL = (
    "SELECT COALESCE(MAX(state), '') FROM batches WHERE lower(state) IN ("
    + ",".join(f"'{s}'" for s in states)
    + ");"
)
# Sessions on this database, other than the one polling, running a
# statement (a COMMIT waiting on its WAL flush included). An open
# transaction of the frozen engine is `idle in transaction`, not active.
ACTIVE_SQL = (
    "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database()"
    " AND pid <> pg_backend_pid() AND state = 'active';"
)
APP = f"vtop-upgrade-poller-{os.getpid()}"


class PollError(Exception):
    """The ledger could not be read: exit 2."""


psql = subprocess.Popen(
    ["docker", "exec", "-i", "-e", "PGOPTIONS=-c client_min_messages=warning",
     "-e", f"PGAPPNAME={APP}", container,
     "stdbuf", "-oL", "psql", "--no-psqlrc", "-v", "ON_ERROR_STOP=1", "-tAq",
     "-U", user, "-d", db],
    stdin=subprocess.PIPE, stdout=subprocess.PIPE,
)
pending = b""


def ask(sql):  # the one-line answer to a query; raises PollError when psql fails
    global pending
    try:
        psql.stdin.write(sql.encode() + b"\n")
        psql.stdin.flush()
    except BrokenPipeError:
        raise PollError(f"psql exited with status {psql.wait()}")
    answer_by = time.monotonic() + 10
    while b"\n" not in pending:
        left = answer_by - time.monotonic()
        if left <= 0:
            raise PollError("psql gave no answer within 10 s")
        if select.select([psql.stdout], [], [], left)[0]:
            chunk = os.read(psql.stdout.fileno(), 4096)
            if not chunk:
                raise PollError(f"psql exited with status {psql.wait()}")
            pending += chunk
    line, pending = pending.split(b"\n", 1)
    return line.decode(errors="replace").strip()


def settle():  # wait until no other session is mid-statement, at most 2 s
    settle_by = time.monotonic() + 2
    while True:
        active = ask(ACTIVE_SQL)
        if active == "0":
            return
        if not active.isdigit():
            raise PollError(f"pg_stat_activity answered {active!r}, not a count")
        if time.monotonic() >= settle_by:
            raise PollError(
                f"{active} other session(s) still active 2 s after the engine was frozen; "
                "a COMMIT may still land, so the poller does not kill on a guess"
            )
        time.sleep(0.01)


stopped = False


def poll():
    global stopped
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if ask(IN_FLIGHT_SQL):
            os.kill(pid, signal.SIGSTOP)
            stopped = True
            settle()
            frozen = ask(IN_FLIGHT_SQL)
            if frozen:
                os.kill(pid, signal.SIGKILL)
                stopped = False
                print(frozen)
                return 0
            os.kill(pid, signal.SIGCONT)
            stopped = False
        time.sleep(0.005)
    print(f"no batch was in flight within {timeout:.0f} s", file=sys.stderr)
    return 1


def stop_psql():
    # Closing stdin ends the session: psql in the container reads EOF and
    # exits. Should the `docker exec` client hang, killing it would leave psql
    # running in the container, so its backend is terminated on the server by
    # its application name as well.
    try:
        psql.stdin.close()
    except OSError:
        pass
    try:
        psql.wait(timeout=10)
    except subprocess.TimeoutExpired:
        psql.kill()
        psql.wait()
        subprocess.run(
            ["docker", "exec", container, "psql", "--no-psqlrc", "-tAq", "-U", user, "-d", "postgres",
             "-c", f"SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE application_name = '{APP}'"],
            stdout=subprocess.DEVNULL, timeout=30, check=False,
        )


try:
    code = poll()
except ProcessLookupError:
    print(f"the engine (pid {pid}) had already exited", file=sys.stderr)
    code = 3
except PollError as err:
    print(f"the PostgreSQL ledger {db} could not be polled: {err}", file=sys.stderr)
    code = 2
except Exception as err:  # anything else is a fault of the poller, named as one
    print(f"the poller failed: {type(err).__name__}: {err}", file=sys.stderr)
    code = 4
if stopped:
    try:
        os.kill(pid, signal.SIGCONT)
    except ProcessLookupError:
        pass
stop_psql()
sys.exit(code)
PY
)"
kill_in_flight() { # <pid> <timeout-seconds>
  if [[ "$BACKEND" == "postgres" ]]; then
    python3 -c "$KILL_IN_FLIGHT_PG_PY" "$1" "$PG_CONTAINER" "$PG_USER" "$LEDGER_DB" "$2" "$SCRIPT_DIR/engine"
  else
    python3 -c "$KILL_IN_FLIGHT_PY" "$1" "$DIR/state.db" "$2" "$SCRIPT_DIR/engine"
  fi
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
    code=0
    kill_in_flight "$pid" "$TIMEOUT" > /dev/null 2> "$DIR/kill-$stage.err" || code=$?
    case "$code" in
      0) ;;
      1) fail "$release: no batch was in flight within ${TIMEOUT}s of the step, so the swap could not land mid-batch: $(tail -n 3 "$DIR/kill-$stage.err")" ;;
      2) fail "$release: the in-flight poller could not read the ledger: $(tail -n 3 "$DIR/kill-$stage.err")" ;;
      3) fail "$release exited before the poller's kill: $(tail -n 10 "$DIR/run-$stage-$release.log")" ;;
      *) fail "$release: the in-flight poller failed (exit $code): $(tail -n 3 "$DIR/kill-$stage.err")" ;;
    esac
    wait "$pid" 2> /dev/null || true
    # A sealed batch, as the poller saw: BATCHING does not count. The engine
    # reads on while a batch is in flight, so the next window's BATCHING row
    # can be there even when the sealed batch's COMMIT landed after the kill.
    in_flight="$(ledger_json 2> "$DIR/ledger-query.err" \
      | python3 -c 'import json,sys; sys.path.insert(0, sys.argv[1]); from sweep_checks import IN_FLIGHT; print(" ".join(r["state"] for r in json.load(sys.stdin)["in_flight"] if r["state"] in IN_FLIGHT - {"BATCHING"}))' "$SCRIPT_DIR/engine")" \
      || fail "$release: the ledger was not read after the kill: $(cat "$DIR/ledger-query.err")"
    [[ -n "$in_flight" ]] \
      || fail "$release: the ledger holds no sealed batch after the SIGKILL (the batch committed before it landed); the swap was not mid-batch"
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
# The operator's step on PostgreSQL: this build's migrate, before it runs,
# on the ledger the release wrote.
if [[ "$BACKEND" == "postgres" ]]; then
  log "operator step: $release runs vtopctl migrate on $LEDGER_DB before it starts"
  "$HEAD_VTOPCTL" migrate --config "$DIR/config.yaml" > "$DIR/migrate-$LAST-$release.log" 2>&1 \
    || fail "$release's vtopctl migrate failed on the ledger the release wrote: $(tail -n 5 "$DIR/migrate-$LAST-$release.log")"
  log "$release's vtopctl migrate exited 0: $(grep -v '^ *$' "$DIR/migrate-$LAST-$release.log" | tail -n 1)"
fi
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

# --- the downgrade read, on PostgreSQL -------------------------------------------
# The last release reads back the ledger this build wrote: `status` and
# `list-batches` exit 0, and it lists the batches and states this build
# lists. The release does not run again: the ledger-postgres forward cell
# runs its `process-once` on a ledger this build wrote.
# batch_states <vtopctl> — "<batch_id> <state>" per row, sorted; non-zero
# when the binary fails or prints no JSON list.
batch_states() {
  local out
  out="$("$1" --json list-batches --config "$DIR/config.yaml" 2> /dev/null)" || return 1
  python3 -c '
import json, sys
lines = sys.argv[1].splitlines()
start = next(i for i, line in enumerate(lines) if line.startswith("["))
for row in sorted(json.loads("\n".join(lines[start:])), key=lambda r: r["batch_id"]):
    print(row["batch_id"], row["state"])
' "$out"
}
downgrade=""
if [[ "$BACKEND" == "postgres" ]]; then
  prev_bin="${STAGE_BIN[LAST - 1]}"
  prev="${STAGE_RELEASE[LAST - 1]}"
  batch_states "$HEAD_VTOPCTL" > "$DIR/batches-$release.txt" \
    || fail "$release's list-batches --json failed on its own ledger"
  [[ -s "$DIR/batches-$release.txt" ]] || fail "$release lists no batches in $LEDGER_DB"
  for step in status list-batches; do
    "$prev_bin" "$step" --config "$DIR/config.yaml" > "$DIR/downgrade-$step.log" 2>&1 \
      || fail "$prev exited non-zero on $step over the ledger $release wrote: $(tail -n 5 "$DIR/downgrade-$step.log")"
  done
  batch_states "$prev_bin" > "$DIR/batches-$prev.txt" \
    || fail "$prev's list-batches --json failed over the ledger $release wrote"
  cmp -s "$DIR/batches-$release.txt" "$DIR/batches-$prev.txt" \
    || fail "$prev lists other batches or states than $release over the same ledger: $(diff "$DIR/batches-$release.txt" "$DIR/batches-$prev.txt" | head -n 10 | tr '\n' ' ')"
  rows="$(wc -l < "$DIR/batches-$release.txt" | tr -d ' ')"
  log "downgrade read: $prev ran status and list-batches over the ledger $release wrote and listed the same $rows batches in the same states"
  downgrade=", $prev read back all $rows batches"
fi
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
log "PASS: $chain (stop: $STOP, ledger: $BACKEND): all $RECORDS records archived, $missing missing, $extra duplicate copies (allowed $allowed)$downgrade, manifests by version: $manifests"
