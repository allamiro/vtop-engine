#!/usr/bin/env bash
# Engine crash sweep (#725): kill the archive engine with SIGKILL at every
# failpoint, restart it, and check that nothing was lost and nothing was
# committed at the source before it was verified.
#
# System model: one crash-recovery engine process (`vtopctl run`), a real
# source (a Kafka broker, a file, or a syslog spool file), a real S3 store (the lab's MinIO) and a
# ledger (SQLite, or PostgreSQL); a partially synchronous network; honest
# processes. The fault is a SIGKILL of the engine at one line, chosen by a
# failpoint (crates/vtop-cli/src/failpoints.rs) in a build with the
# `failpoints` feature. Optionally the store is down, or the engine's work
# directory is full, while it runs towards that line (ENGINE_SWEEP_FAULT).
# Nothing else fails.
#
# ENGINE_SWEEP_FAULT=ordered_outage is another sweep over the same harness and
# the same invariants. The legs above keep one batch in flight, so no two
# batches of one unit (a partition, a file) can fail together there, and the
# Kafka loss that #1175 fixed passed them for as long as it shipped. Here the
# engine runs at its default width (batching.max_concurrent_batches is left
# out: 8), two batches of one unit are on the wire when the store goes away,
# and outage-proxy.py, in front of the store, fails them in the order the
# round names, the second only after the engine has handed the first back.
# A round is ORDER-KILL:
#   ORDER  upper_first | lower_first: the batch that fails first
#   KILL   none        the store comes back to the same process
#          in_outage   SIGKILL once both have failed, the store still away
#          a failpoint, one after an object is stored: the kill lands in the
#                      first batch to reach it after the outage, or in the
#                      second (kill_pass says which, and why)
# A round proves from the store's and the engine's own records that it reached
# that shape (sweep_checks.py ordered-failures), and one whose kill must come
# after a commit proves that from the ledger (sweep_checks.py kill-position).
# One that did not has shown nothing: it says NO RESULT, the other rounds still
# run, and the run exits 3.
#
# Invariants, checked for every point:
#   safety   the commit rule: the source's committed position never passes
#            the end of the highest range the ledger records as VERIFIED, and
#            no SOURCE_COMMITTED row in the ledger lacks what the VERIFIED
#            write leaves (checked at the kill, and again after the restart
#            has drained). For Kafka the position is the consumer group's
#            committed offset on the broker. A file's committed position
#            lives in the engine, not on the file, and the ledger is its
#            durable record, so for a file the position is the ledger's
#            cursor (the highest SOURCE_COMMITTED end byte), and the check
#            that bites at the kill is the next one
#   safety   the order: at the kill the newest ledger row is in the state the
#            failpoint sits beside (sweep_checks.py KILL_STATE), so the
#            engine never reached the source commit with a batch that was
#            not yet VERIFIED, whatever the source
#   safety   no hole: `audit-coverage --check-storage` passes, `scrub` reads
#            every committed object back clean, and every produced record is
#            found in the objects the store holds, counted by this harness
#   safety   duplicates only where the at-least-once window is open: none
#            for a kill before any object of the batch is in the store, and
#            at most one batch's records after (docs/ARCHITECTURE.md section
#            13, "duplicate, never a hole")
#   liveness the restarted engine, without the failpoint, commits every
#            record within ENGINE_SWEEP_POINT_TIMEOUT_SECONDS and stops
#            cleanly on SIGTERM
#
# Each point gets its own ledger (a SQLite file or a PostgreSQL database),
# work directory and object prefix, and, for Kafka, its own consumer group
# over one topic the harness seeds once (for a file, one input file written
# once), so a failure names its point and keeps its logs (CHAOS_KEEP=1 keeps
# every point's).
#
# Needs: a `failpoints` build of vtopctl (CHAOS_VTOPCTL, or
# target/$CHAOS_PROFILE/vtopctl), built with `--features failpoints,postgres`
# for the PostgreSQL ledger; for Kafka, a running Kafka container with the
# Apache CLI tools (ENGINE_SWEEP_KAFKA_CONTAINER, found by image when unset);
# for PostgreSQL, a running postgres container whose psql the harness uses
# (ENGINE_SWEEP_PG_CONTAINER); MinIO from docker-compose.yml (`docker compose
# up -d minio`), reached by the engine at ENGINE_SWEEP_S3_ENDPOINT and by the
# harness through `docker compose run minio-init`; docker, python3, timeout,
# tar; root or passwordless sudo for ENGINE_SWEEP_FAULT=enospc, which mounts
# a tmpfs.
#
#   cargo build -p vtop-cli --features failpoints --bin vtopctl
#   CHAOS_PROFILE=debug scripts/live-chaos/engine/run-sweep.sh
#   ENGINE_SWEEP_POINTS=before_source_commit,after_source_commit_before_ledger ...
#   ENGINE_SWEEP_SOURCE=file ENGINE_SWEEP_BACKEND=sqlite ...
#
# Knobs (validated below):
#   ENGINE_SWEEP_POINTS       `all` (default: every point the binary lists,
#                             and the run fails if one was not run) or a
#                             comma-separated subset. For ordered_outage the
#                             entries are rounds, `upper_first-none`, and
#                             `all` is both orders with each kill in
#                             ORDERED_KILLS
#   ENGINE_SWEEP_BACKEND      `sqlite` (default) or `postgres`
#   ENGINE_SWEEP_SOURCE       `kafka` (default), `file`, `whole_file` (the
#                             file source with sources.file.whole_file: a read
#                             is one record; ordered_outage only) or
#                             `syslog_spool` (a spool file, read by the spool
#                             source)
#   ENGINE_SWEEP_FAULT        `none` (default), `store_outage` (MinIO is
#                             stopped while the engine runs towards the
#                             failpoint, for ENGINE_SWEEP_FAULT_SECONDS, then
#                             started again) or `enospc` (the engine's work
#                             directory is a full 16 KiB tmpfs for as long,
#                             then space is freed) or `host_loss` (#739: the
#                             kill takes the engine's host, so its work
#                             directory is deleted and a standby with a new
#                             one recovers; needs the PostgreSQL ledger and
#                             the Kafka source) or `ordered_outage` (above;
#                             needs a free local port)
#   ENGINE_SWEEP_COMPRESSION  of the objects: `gzip` (default) or `zstd`
#   ENGINE_SWEEP_FAULT_SECONDS how long the fault holds (default 12; a
#                             point reached sooner is killed with the fault
#                             still on)
#   ENGINE_SWEEP_RECORDS      records produced (default 50; ordered_outage
#                             writes four batches whatever this says)
#   ENGINE_SWEEP_BATCH_RECORDS records per batch (default 20)
#   ENGINE_SWEEP_POINT_TIMEOUT_SECONDS bound on each wait (default 90)
#   ENGINE_SWEEP_KAFKA_BOOTSTRAP  the broker as the engine sees it
#                             (default localhost:9092)
#   ENGINE_SWEEP_KAFKA_CONTAINER  container with /opt/kafka/bin
#   ENGINE_SWEEP_PG_CONTAINER container running PostgreSQL (psql inside it
#                             reads and creates the ledgers)
#   ENGINE_SWEEP_PG_USER, ENGINE_SWEEP_PG_PASSWORD  the role (default
#                             vtop / vtop)
#   ENGINE_SWEEP_PG_HOSTPORT  the server as the engine sees it; plaintext
#                             is accepted only on loopback (default
#                             localhost:5432)
#   ENGINE_SWEEP_MINIO_CONTAINER  the store's container, for store_outage
#                             (default: the compose service `minio`)
#   ENGINE_SWEEP_S3_ENDPOINT  the store as the engine sees it
#                             (default http://127.0.0.1:9000)
#   ENGINE_SWEEP_BUCKET       bucket (default telemetry-sweep; created by the
#                             engine)
#
# Budget: 11 to 12 s a point with a debug build, measured locally (239 s for
# all 21 points, 55 s for the five pull-request points), plus the fault's
# hold for a point that waits on the store or the disk; the measurements are
# in docs/LIVE_CHAOS_VALIDATION.md. The workflow's per-point wait is bounded
# by ENGINE_SWEEP_POINT_TIMEOUT_SECONDS.
#
# Not covered here: power loss (ledger_power_loss.rs).
set -euo pipefail
umask 077
export CHAOS_NO_CERTS=1
SCENARIO="engine-sweep"
# shellcheck source=scripts/live-chaos/lib.sh
source "$(dirname "${BASH_SOURCE[0]}")/../lib.sh"
CHECKS="$SCRIPT_DIR/engine/sweep_checks.py"

POINTS_KNOB="${ENGINE_SWEEP_POINTS:-all}"
BACKEND="${ENGINE_SWEEP_BACKEND:-sqlite}"
SOURCE="${ENGINE_SWEEP_SOURCE:-kafka}"
FAULT="${ENGINE_SWEEP_FAULT:-none}"
FAULT_SECONDS="${ENGINE_SWEEP_FAULT_SECONDS:-12}"
COMPRESSION="${ENGINE_SWEEP_COMPRESSION:-gzip}"
RECORDS="${ENGINE_SWEEP_RECORDS:-50}"
BATCH_RECORDS="${ENGINE_SWEEP_BATCH_RECORDS:-20}"
POINT_TIMEOUT="${ENGINE_SWEEP_POINT_TIMEOUT_SECONDS:-90}"
KAFKA_BOOTSTRAP="${ENGINE_SWEEP_KAFKA_BOOTSTRAP:-localhost:9092}"
KAFKA_CONTAINER="${ENGINE_SWEEP_KAFKA_CONTAINER:-}"
PG_CONTAINER="${ENGINE_SWEEP_PG_CONTAINER:-}"
PG_USER="${ENGINE_SWEEP_PG_USER:-vtop}"
PG_PASSWORD="${ENGINE_SWEEP_PG_PASSWORD:-vtop}"
PG_HOSTPORT="${ENGINE_SWEEP_PG_HOSTPORT:-localhost:5432}"
MINIO_CONTAINER="${ENGINE_SWEEP_MINIO_CONTAINER:-}"
S3_ENDPOINT="${ENGINE_SWEEP_S3_ENDPOINT:-http://127.0.0.1:9000}"
BUCKET="${ENGINE_SWEEP_BUCKET:-telemetry-sweep}"
RECORD_PREFIX="sweep-record-"
export AWS_ACCESS_KEY_ID="${AWS_ACCESS_KEY_ID:-minioadmin}"
export AWS_SECRET_ACCESS_KEY="${AWS_SECRET_ACCESS_KEY:-minioadmin}"
export AWS_REGION="${AWS_REGION:-us-east-1}"

require_integer_in_range ENGINE_SWEEP_RECORDS "$RECORDS" 1 100000
require_integer_in_range ENGINE_SWEEP_BATCH_RECORDS "$BATCH_RECORDS" 1 "$RECORDS"
require_integer_in_range ENGINE_SWEEP_POINT_TIMEOUT_SECONDS "$POINT_TIMEOUT" 5 3600
require_integer_in_range ENGINE_SWEEP_FAULT_SECONDS "$FAULT_SECONDS" 3 600
[[ "$BACKEND" == "sqlite" || "$BACKEND" == "postgres" ]] \
  || fail "ENGINE_SWEEP_BACKEND must be sqlite or postgres, got '$BACKEND'"
[[ "$SOURCE" == "kafka" || "$SOURCE" == "file" || "$SOURCE" == "whole_file" || "$SOURCE" == "syslog_spool" ]] \
  || fail "ENGINE_SWEEP_SOURCE must be kafka, file, whole_file or syslog_spool, got '$SOURCE'"
[[ "$FAULT" == "none" || "$FAULT" == "store_outage" || "$FAULT" == "enospc" || "$FAULT" == "host_loss" \
  || "$FAULT" == "ordered_outage" ]] \
  || fail "ENGINE_SWEEP_FAULT must be none, store_outage, enospc, host_loss or ordered_outage, got '$FAULT'"
[[ "$COMPRESSION" == "gzip" || "$COMPRESSION" == "zstd" ]] \
  || fail "ENGINE_SWEEP_COMPRESSION must be gzip or zstd, got '$COMPRESSION'"
[[ "$COMPRESSION" != "zstd" ]] || command -v zstd > /dev/null \
  || fail "ENGINE_SWEEP_COMPRESSION=zstd needs the zstd program, to read the objects back"
# The source as the ledger and the markers name it: reading files whole is a
# mode of the file source.
SOURCE_TYPE="$SOURCE"
if [[ "$SOURCE" == "whole_file" ]]; then
  [[ "$FAULT" == "ordered_outage" ]] \
    || fail "ENGINE_SWEEP_SOURCE=whole_file runs with ENGINE_SWEEP_FAULT=ordered_outage only: the other legs expect batches of ENGINE_SWEEP_BATCH_RECORDS lines"
  SOURCE_TYPE="file"
fi
# Losing the engine's host loses everything on it: a ledger, a source or a
# store on the host would go with it, and there would be nothing to recover
# onto. So the host-loss leg is the topology #739 supports: the ledger in
# PostgreSQL, the source in Kafka, the store remote.
if [[ "$FAULT" == "host_loss" ]]; then
  [[ "$BACKEND" == "postgres" && "$SOURCE" == "kafka" ]] \
    || fail "ENGINE_SWEEP_FAULT=host_loss needs ENGINE_SWEEP_BACKEND=postgres and ENGINE_SWEEP_SOURCE=kafka: the ledger and the source must outlive the host"
fi
[[ "$PG_USER" =~ ^[a-z_][a-z0-9_]*$ && "$PG_PASSWORD" =~ ^[A-Za-z0-9_-]+$ \
  && "$PG_HOSTPORT" =~ ^[A-Za-z0-9.-]+:[0-9]+$ ]] \
  || fail "ENGINE_SWEEP_PG_USER, _PG_PASSWORD or _PG_HOSTPORT is not a plain name, password or host:port"
[[ "$BUCKET" =~ ^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$ ]] \
  || fail "ENGINE_SWEEP_BUCKET is not a valid bucket name: '$BUCKET'"
[[ "$POINTS_KNOB" =~ ^[a-z_,-]+$ ]] \
  || fail "ENGINE_SWEEP_POINTS must be 'all' or comma-separated point names, got '$POINTS_KNOB'"
for tool in docker python3 timeout tar; do
  require_command "$tool" "The engine sweep needs $tool on PATH."
done
[[ -x "$VTOPCTL" ]] \
  || fail "missing $VTOPCTL: build it with 'cargo build -p vtop-cli --features failpoints --bin vtopctl' (set CHAOS_PROFILE or CHAOS_VTOPCTL to where it is)"

if [[ "$SOURCE" == "kafka" && -z "$KAFKA_CONTAINER" ]]; then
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

if [[ "$BACKEND" == "postgres" && -z "$PG_CONTAINER" ]]; then
  fail "ENGINE_SWEEP_BACKEND=postgres needs ENGINE_SWEEP_PG_CONTAINER, the container running PostgreSQL"
fi
pg_psql() { # <database> <sql> — one statement through the server's own psql
  timeout 60 docker exec -i -e PGOPTIONS='-c client_min_messages=warning' "$PG_CONTAINER" \
    psql --no-psqlrc -v ON_ERROR_STOP=1 -tA \
    -U "$PG_USER" -d "$1" -c "$2"
}

if [[ "$FAULT" == "store_outage" && -z "$MINIO_CONTAINER" ]]; then
  MINIO_CONTAINER="$(cd "$REPO_ROOT" && docker compose ps -q minio | head -1)"
  [[ -n "$MINIO_CONTAINER" ]] \
    || fail "ENGINE_SWEEP_FAULT=store_outage: no running compose service 'minio'; start it or set ENGINE_SWEEP_MINIO_CONTAINER"
fi

as_root() {
  if (( EUID == 0 )); then "$@"; else sudo -n "$@"; fi
}

init_workdir
RUN_ID="$(date +%s)-$$"
TOPIC="vtop-sweep-$RUN_ID"
INPUT="$WORKDIR/input/sweep-$RUN_ID.log"
SOURCE_BYTES=0

# What the faults leave behind must not outlive the run: lib.sh's cleanup
# calls this before it removes the work directory.
chaos_extra_cleanup() {
  if [[ -f "$WORKDIR/mounts" ]]; then
    while read -r mount_point; do
      as_root umount "$mount_point" 2> /dev/null || true
    done < "$WORKDIR/mounts"
  fi
  if [[ "$FAULT" == "store_outage" ]]; then
    docker start "$MINIO_CONTAINER" > /dev/null 2>&1 || true
  fi
}

# ---------------------------------------------------------------------------
# The point list comes from the binary, not from this script: a `failpoints`
# build refuses an unknown point and lists every one it knows. A binary
# without the feature would start instead, so this is also the check that the
# sweep is about to kill anything at all.
# ---------------------------------------------------------------------------
probe="$WORKDIR/probe"
mkdir -p "$probe/in"
cat > "$probe/config.yaml" <<EOF
engine:
  name: vtop-sweep-probe
  tenant: sweep
  state_store: "sqlite://$probe/state.db"
  work_dir: "$probe/work"
batching:
  max_records: 10
  max_bytes: 1048576
  max_batch_age_seconds: 60
compression:
  type: none
checksum:
  algorithm: sha256
sources:
  file:
    enabled: true
    paths: ["$probe/in/*.log"]
upload:
  backend: localfs
  local_path: "$probe/store"
  bucket: "probe"
EOF
probe_code=0
VTOP_FAILPOINT=__list_points__ timeout 60 "$VTOPCTL" process-once --source file \
  --config "$probe/config.yaml" > "$probe/out.log" 2>&1 || probe_code=$?
python3 "$CHECKS" points "$probe/out.log" > "$WORKDIR/listed-points" \
  || fail "$VTOPCTL listed no failpoints (exit $probe_code): it was not built with --features failpoints. Output:
$(tail -n 5 "$probe/out.log")"
mapfile -t LISTED < "$WORKDIR/listed-points"
log "the binary lists ${#LISTED[@]} failpoints"

# The kills of an ordered_outage round. A failpoint before an object is stored
# would fire while the two batches are being built, before the outage.
ORDERED_KILLS=(none in_outage after_object_put_before_ledger after_manifest_put_before_ledger
  before_source_commit after_source_commit_before_ledger after_ledger_source_committed)
if [[ "$FAULT" == "ordered_outage" ]]; then
  LISTED=()
  for order in upper_first lower_first; do
    for kill in "${ORDERED_KILLS[@]}"; do
      [[ "$kill" == "none" || "$kill" == "in_outage" ]] || grep -qx "$kill" "$WORKDIR/listed-points" \
        || fail "the binary does not list the failpoint '$kill': $(tr '\n' ' ' < "$WORKDIR/listed-points")"
      LISTED+=("$order-$kill")
    done
  done
  printf '%s\n' "${LISTED[@]}" > "$WORKDIR/listed-points"
fi

if [[ "$POINTS_KNOB" == "all" ]]; then
  SELECTED=("${LISTED[@]}")
else
  IFS=',' read -r -a SELECTED <<< "$POINTS_KNOB"
  for p in "${SELECTED[@]}"; do
    grep -qx "$p" "$WORKDIR/listed-points" \
      || fail "ENGINE_SWEEP_POINTS names '$p', which this sweep does not have: $(tr '\n' ' ' < "$WORKDIR/listed-points")"
  done
fi

# kill_pass <round> — at which pass through its failpoint the engine is killed.
# The batch before the outage is the first. The second is the first batch after
# it: the ledger then holds no commit from after the outage, so a restart reads
# every failed range again, also one the running engine had skipped for good.
# The third, at the two points beside a source commit, comes when the ledger
# holds a commit above such a range, and a restart retires the range as
# superseded: the loss is final. The lower batch must fail last for a range to
# be skipped, so only upper_first has it. A whole file is left at the second:
# one re-read can take in both ranges, and a third commit is then not certain.
# after_ledger_source_committed needs no third pass: at the second the ledger
# has just recorded the first commit after the outage, whatever the source.
kill_pass() {
  case "$SOURCE/$1" in
    whole_file/*) echo 2 ;;
    */upper_first-before_source_commit | */upper_first-after_source_commit_before_ledger) echo 3 ;;
    *) echo 2 ;;
  esac
}

# after_a_commit <round> — whether its kill must find a commit from after the
# outage in the ledger: without one the round cannot show a skipped range.
after_a_commit() {
  [[ "$1" == upper_first-* && "$1" != *-none && "$1" != *-in_outage ]] || return 1
  [[ "$1" == *-after_ledger_source_committed || "$(kill_pass "$1")" == 3 ]]
}

# Points before any object of the batch is in the store: a replay rebuilds
# the batch from the source, and no copy of its records is in the store yet.
NO_DUPLICATE_POINTS=" before_insert after_insert before_ledger_sealed after_ledger_sealed \
before_ledger_compressed after_ledger_compressed before_ledger_checksummed \
after_ledger_checksummed mid_object_put "
allowed_duplicates() { # <point> -> the most extra copies the docs allow
  if [[ "$FAULT" == "ordered_outage" ]]; then
    # Without a kill nothing is archived twice, but for one case: the re-read
    # of a whole file is not cut where a recorded window started, so when the
    # lower range goes back while the upper one's new upload waits, the upper
    # one is archived by both. For the same reason a kill can leave each of
    # the three uncommitted batches of a whole file to be archived again in
    # another cut. Lines and offsets are rebuilt as they were cut, so for them
    # the bound after a kill is the other legs': one batch.
    case "$SOURCE/$1" in
      whole_file/upper_first-none) echo "$BATCH_RECORDS" ;;
      */*-none) echo 0 ;;
      whole_file/*) echo $((3 * BATCH_RECORDS)) ;;
      *) echo "$BATCH_RECORDS" ;;
    esac
    return
  fi
  if [[ "$NO_DUPLICATE_POINTS" == *" $1 "* ]]; then echo 0; else echo "$BATCH_RECORDS"; fi
}

# ---------------------------------------------------------------------------
# Seed the source once. Records are numbered, so a hole names the record.
# ---------------------------------------------------------------------------
if [[ "$FAULT" == "ordered_outage" ]]; then
  RECORDS=$((4 * BATCH_RECORDS)) # one batch before the outage, two in it, one after
  log "each round writes its own source, a batch of $BATCH_RECORDS records at a time; bucket $BUCKET at $S3_ENDPOINT"
elif [[ "$SOURCE" == "kafka" ]]; then
  kafka_tool kafka-topics.sh --create --if-not-exists --topic "$TOPIC" \
    --partitions 1 --replication-factor 1 > /dev/null
  for ((i = 0; i < RECORDS; i++)); do
    printf '%s%06d sweep payload for the engine crash sweep %s\n' "$RECORD_PREFIX" "$i" "$RUN_ID"
  done | kafka_tool kafka-console-producer.sh --topic "$TOPIC" > /dev/null
  end_offset="$(kafka_tool kafka-get-offsets.sh --topic "$TOPIC" | awk -F: '{print $3}')"
  [[ "$end_offset" == "$RECORDS" ]] \
    || fail "seeded $TOPIC with $RECORDS records, but its end offset is '$end_offset'"
  log "topic $TOPIC holds $RECORDS records; bucket $BUCKET at $S3_ENDPOINT; kafka at $KAFKA_BOOTSTRAP"
else
  mkdir -p "$(dirname "$INPUT")"
  for ((i = 0; i < RECORDS; i++)); do
    printf '%s%06d sweep payload for the engine crash sweep %s\n' "$RECORD_PREFIX" "$i" "$RUN_ID"
  done > "$INPUT"
  SOURCE_BYTES="$(wc -c < "$INPUT" | tr -d ' ')"
  log "file $INPUT holds $RECORDS records ($SOURCE_BYTES bytes); bucket $BUCKET at $S3_ENDPOINT"
fi
log "ledger: $BACKEND; fault: $FAULT"

emit_engine_config() { # <dir> <group> <prefix> <point> <state-store>
  local dir="$1" group="$2" prefix="$3" point="$4" state_store="$5" multipart="" source_block="" width_block
  # One batch in flight, so the batch a kill interrupts is the only one whose
  # records can be archived twice.
  width_block="  max_concurrent_batches: 1"
  if [[ "$FAULT" == "ordered_outage" ]]; then
    width_block="  # max_concurrent_batches is left out: the default width"
  fi
  # The point inside a multipart upload needs one: a one-byte threshold
  # sends every object as a multipart upload (one part at this size).
  if [[ "$point" == "mid_object_put" ]]; then
    multipart="  multipart_threshold_bytes: 1"
  fi
  if [[ "$SOURCE" == "kafka" ]]; then
    source_block="  kafka:
    enabled: true
    bootstrap_servers: [\"$KAFKA_BOOTSTRAP\"]
    consumer_group: \"$group\"
    topic_include_regex: \"^${TOPIC}\$\"
    auto_offset_reset: earliest
    enable_auto_commit: false"
  else
    # A spool file is read as a file is, a line per record, by the spool
    # source's own adapter: its cursor, markers and replay.
    source_block="  $SOURCE_TYPE:
    enabled: true
    paths: [\"$INPUT\"]"
    if [[ "$SOURCE" == "whole_file" ]]; then
      source_block+="
    whole_file: true"
    fi
  fi
  cat > "$dir/config.yaml" <<EOF
engine:
  name: vtop-sweep
  tenant: sweep
  state_store: $state_store
  work_dir: "$dir/work"
  log_level: info
batching:
  max_records: $BATCH_RECORDS
  max_bytes: 104857600
  max_batch_age_seconds: 2
  source_poll_wait_ms: 250
  idle_poll_interval_ms: 500
$width_block
compression:
  type: $COMPRESSION
  level: 1
checksum:
  algorithm: sha256
sources:
$source_block
upload:
  backend: s3_native
  bucket: "$BUCKET"
  prefix: "$prefix"
  endpoint_url: "$S3_ENDPOINT"
  region: us-east-1
  force_path_style: true
  verify_tls: false
  create_bucket: true
  require_strong_verification: true
$multipart
EOF
}

# group_committed <group> — print the group's committed offset on the
# partition, or `-` when the broker answered that it has none. Fails, with
# what the tool printed on stderr, when the answer was not read: the tool
# exits 0 even when its query timed out, and an unread offset taken for an
# absent one would pass the very premature commit the sweep looks for.
group_committed() {
  local out code=0
  out="$(kafka_tool kafka-consumer-groups.sh --describe --group "$1" 2>&1)" || code=$?
  if (( code != 0 )); then
    echo "kafka-consumer-groups.sh --describe --group $1 exited $code: $(tail -n 3 <<< "$out" | tr '\n' ' ')" >&2
    return 1
  fi
  python3 "$CHECKS" group-offset "$1" "$TOPIC" 0 <<< "$out"
}

# group_committed_settled <group> — group_committed, tried up to
# GROUP_QUERY_ATTEMPTS times. Used where the engine is not running, so the
# offset cannot move between attempts; a query that never answers fails the
# check, naming every attempt's error.
GROUP_QUERY_ATTEMPTS=3
group_committed_settled() {
  local group="$1" attempt errors="" value
  for ((attempt = 1; attempt <= GROUP_QUERY_ATTEMPTS; attempt++)); do
    if value="$(group_committed "$group" 2> "$WORKDIR/group-query.err")"; then
      echo "$value"
      return 0
    fi
    errors+=" [attempt $attempt] $(tr '\n' ' ' < "$WORKDIR/group-query.err")"
    (( attempt < GROUP_QUERY_ATTEMPTS )) && sleep 2
  done
  echo "could not read the committed offset of group $group from the broker in $GROUP_QUERY_ATTEMPTS attempts:$errors" >&2
  return 1
}

# The ledger as the checks read it: one JSON summary of the rows for this
# source. SQLite is opened read-only by the checks themselves (a read-write
# connection would checkpoint the WAL a kill left); PostgreSQL is asked
# through psql for the rows as JSON, which the checks then read.
POINT_DB="" # the PostgreSQL database of the point being run
ledger_json() { # <dir> <group>
  local dir="$1" group="$2" rows
  local -a src
  if [[ "$SOURCE" == "kafka" ]]; then src=(kafka "$TOPIC" 0 "$group"); else src=("$SOURCE_TYPE" "$INPUT"); fi
  if [[ "$BACKEND" == "sqlite" ]]; then
    python3 "$CHECKS" ledger --sqlite "$dir/state.db" "${src[@]}"
    return
  fi
  rows="$(pg_psql "$POINT_DB" "SELECT COALESCE(json_agg(t ORDER BY t.created_at, t.batch_id), '[]'::json) FROM (SELECT batch_id, state, progress_end_json, verification_class, object_uri, manifest_uri, created_at FROM batches WHERE source_type = '$SOURCE_TYPE') t" 2>&1)" \
    || { echo "could not read the PostgreSQL ledger $POINT_DB: $rows" >&2; return 1; }
  python3 "$CHECKS" ledger --rows-json "${src[@]}" <<< "$rows"
}

# ledger_cursor <ledger-json> — a file's committed position: the ledger's
# cursor, the end byte of the highest SOURCE_COMMITTED row, or `-`.
ledger_cursor() {
  python3 -c 'import json,sys; c=json.loads(sys.argv[1])["committed_end"]; print("-" if c is None else c)' "$1"
}

check_commit_rule() { # <point> <dir> <group> <when>
  local point="$1" dir="$2" group="$3" when="$4" committed="" ledger failpoint
  # The broker's offset first, then the ledger: the engine is stopped, so
  # neither moves, and a failed read stops the point.
  if [[ "$SOURCE" == "kafka" ]]; then
    committed="$(group_committed_settled "$group" 2> "$dir/group-query.err")" \
      || fail "$point ($when): the commit rule was not checked: $(cat "$dir/group-query.err")"
  fi
  ledger="$(ledger_json "$dir" "$group" 2> "$dir/ledger-query.err")" \
    || fail "$point ($when): the ledger was not read: $(cat "$dir/ledger-query.err")"
  [[ "$SOURCE" == "kafka" ]] || committed="$(ledger_cursor "$ledger")"
  printf '%s %s committed=%s ledger=%s\n' "$when" "$point" "$committed" "$ledger" >> "$dir/commit-rule.log"
  python3 "$CHECKS" commit-rule "$committed" "$ledger" "$point" "$when" "$SOURCE_TYPE" >> "$dir/commit-rule.log" 2>&1 \
    || fail "$(tail -n 1 "$dir/commit-rule.log")"
  # A round of an ordered outage is named ORDER-KILL; a kill of the harness's
  # own, in the outage, is at no failpoint and has no state to be in.
  failpoint="${point#*-}"
  if [[ "$when" == "at the kill" && "$failpoint" != "in_outage" ]]; then
    python3 "$CHECKS" kill-state "$failpoint" "$ledger" >> "$dir/commit-rule.log" 2>&1 \
      || fail "$(tail -n 1 "$dir/commit-rule.log")"
  fi
}

drained() { # <dir> <group> — succeeds once every record is committed
  local dir="$1" group="$2" committed="" ledger want last
  # The engine is running, so a failed query is not retried here: it is
  # "not drained yet", and engine_drain's bounded wait reports it.
  if [[ "$SOURCE" == "kafka" ]]; then
    # The broker holds the next offset to read, RECORDS when drained; the
    # ledger's last row ends at RECORDS - 1.
    if ! committed="$(group_committed "$group" 2>&1)"; then
      echo "the group's committed offset was not read: $committed"
      return 1
    fi
    want="$RECORDS"
    last=$((RECORDS - 1))
  else
    # A file's committed position is the end byte of the ledger's last row,
    # the file's size when drained.
    want="$SOURCE_BYTES"
    last="$SOURCE_BYTES"
  fi
  if ! ledger="$(ledger_json "$dir" "$group" 2>&1)"; then
    echo "the ledger was not read: $ledger"
    return 1
  fi
  [[ "$SOURCE" == "kafka" ]] || committed="$(ledger_cursor "$ledger")"
  if [[ "$committed" == "$want" ]] \
    && python3 -c 'import json,sys; s=json.loads(sys.argv[1]); sys.exit(0 if s["committed_end"] == int(sys.argv[2]) and not s["in_flight"] else 1)' \
      "$ledger" "$last"; then
    return 0
  fi
  echo "committed=$committed of $want; ledger=$ledger"
  return 1
}

drained_quietly() { drained "$@" > /dev/null 2>&1; }

# ---------------------------------------------------------------------------
# Faults: on while the engine runs armed towards its failpoint, off before
# the kill is awaited.
# ---------------------------------------------------------------------------
wait_healthy() { # <container> — healthy, or the container's last state
  local deadline=$((SECONDS + 60)) status=""
  while (( SECONDS < deadline )); do
    status="$(docker inspect -f '{{if .State.Health}}{{.State.Health.Status}}{{else}}{{.State.Status}}{{end}}' "$1" 2>&1)"
    [[ "$status" == "healthy" || "$status" == "running" ]] && return 0
    sleep 1
  done
  fail "$1 is not healthy 60s after it was started: $status"
}

fault_on() { # <dir>
  local dir="$1"
  case "$FAULT" in
    store_outage)
      docker stop "$MINIO_CONTAINER" > /dev/null || fail "could not stop the store $MINIO_CONTAINER"
      log "fault on: the store is stopped"
      ;;
    enospc)
      mkdir -p "$dir/work"
      as_root mount -t tmpfs -o "size=16k,uid=$(id -u),gid=$(id -g),mode=0700" tmpfs "$dir/work" \
        || fail "could not mount a tmpfs at $dir/work; the enospc leg needs root or passwordless sudo"
      echo "$dir/work" >> "$WORKDIR/mounts"
      dd if=/dev/zero of="$dir/work/filler" bs=4096 count=4 2> /dev/null \
        || fail "could not fill the 16 KiB tmpfs at $dir/work"
      if printf x >> "$dir/work/probe" 2> /dev/null; then
        fail "the tmpfs at $dir/work is not full: the enospc leg would not exercise ENOSPC"
      fi
      log "fault on: $dir/work is a full 16 KiB tmpfs"
      ;;
  esac
}

fault_off() { # <dir>
  local dir="$1"
  case "$FAULT" in
    store_outage)
      docker start "$MINIO_CONTAINER" > /dev/null || fail "could not start the store $MINIO_CONTAINER"
      wait_healthy "$MINIO_CONTAINER"
      log "fault off: the store is back"
      ;;
    enospc)
      rm -f "$dir/work/filler" "$dir/work/probe"
      log "fault off: space is free in $dir/work"
      ;;
  esac
}

# fault_hold <pid> <log> — wait while the fault holds: until the engine dies
# (the point fired with the fault on) or FAULT_SECONDS pass with the engine
# alive. A point that waits on the store or the disk is then reached only
# after fault_off. An engine still alive must have FELT the fault, as its log
# shows: a leg whose fault never reached the engine proves nothing.
fault_hold() {
  local pid="$1" logfile="$2" deadline=$((SECONDS + FAULT_SECONDS)) felt pattern
  case "$FAULT" in
    store_outage) pattern='ERROR.*batch failed.*(create_bucket|put_object|upload|dispatch failure)' ;;
    enospc) pattern='No space left on device' ;;
  esac
  while kill -0 "$pid" 2> /dev/null && (( SECONDS < deadline )); do
    sleep 0.2
  done
  if kill -0 "$pid" 2> /dev/null; then
    felt="$(grep -cE "$pattern" "$logfile" || true)"
    (( felt > 0 )) \
      || fail "the engine ran $FAULT_SECONDS s with the $FAULT fault on and its log shows no failure from it (looked for /$pattern/), so this leg proved nothing. Last log lines:
$(tail -n 10 "$logfile")"
    log "the engine ran $FAULT_SECONDS s with the fault on, logged $felt failure(s) from it, and did not reach the failpoint"
  else
    log "the failpoint fired with the fault on"
  fi
}

# ---------------------------------------------------------------------------
# ordered_outage: two batches of one unit fail in an order the round names.
# ---------------------------------------------------------------------------
OUTAGE="$WORKDIR/outage" # the proxy's control file and events
if [[ "$FAULT" == "ordered_outage" ]]; then
  STORE_ENDPOINT="$S3_ENDPOINT"
  [[ "$STORE_ENDPOINT" =~ ^http://([A-Za-z0-9.-]+:[0-9]+)$ ]] \
    || fail "ENGINE_SWEEP_FAULT=ordered_outage needs ENGINE_SWEEP_S3_ENDPOINT as http://host:port, got '$STORE_ENDPOINT'"
  store_hostport="${BASH_REMATCH[1]}"
  mkdir -p "$OUTAGE"
  echo pass > "$OUTAGE/control"
  : > "$OUTAGE/events"
  proxy_port="$(python3 -c 'import socket; s = socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1])')"
  python3 "$SCRIPT_DIR/engine/outage-proxy.py" "$proxy_port" "$store_hostport" \
    "$OUTAGE/control" "$OUTAGE/events" > "$WORKDIR/outage-proxy.log" 2>&1 &
  echo "$!" >> "$WORKDIR/pids"
  S3_ENDPOINT="http://127.0.0.1:$proxy_port"
fi

# no_result <why> — the round did not reach what it is about, so it neither
# passed nor found anything. It ends the round's subshell with 3, not fail's 1,
# and leaves the engine stopped and the store back for the next round.
NO_RESULT_FILE="$WORKDIR/no-result"
: > "$NO_RESULT_FILE"
no_result() {
  log "NO RESULT: $1"
  kill -9 "$ENGINE_PID" 2> /dev/null || true
  wait "$ENGINE_PID" 2> /dev/null || true
  store_says pass
  echo "${SCENARIO#engine-sweep/}" >> "$NO_RESULT_FILE"
  exit 3
}

store_says() { # <control line> — replaced whole, so the proxy never reads half
  echo "$1" > "$OUTAGE/control.new"
  mv "$OUTAGE/control.new" "$OUTAGE/control"
}

WRITTEN=0 # records written in this round
write_batch() { # one batch of records at the end of this round's source
  local chunk="$OUTAGE/chunk" i
  for ((i = WRITTEN; i < WRITTEN + BATCH_RECORDS; i++)); do
    printf '%s%06d sweep payload for the engine crash sweep %s\n' "$RECORD_PREFIX" "$i" "$RUN_ID"
  done > "$chunk"
  WRITTEN=$((WRITTEN + BATCH_RECORDS))
  RECORDS=$WRITTEN
  if [[ "$SOURCE" == "kafka" ]]; then
    kafka_tool kafka-console-producer.sh --topic "$TOPIC" < "$chunk" > /dev/null
  else
    cat "$chunk" >> "$INPUT"
    SOURCE_BYTES="$(wc -c < "$INPUT" | tr -d ' ')"
  fi
}

# await <engine log> <what> <command...> — the step the shape needs next.
await() {
  local logfile="$1" what="$2" deadline=$((SECONDS + POINT_TIMEOUT))
  shift 2
  until "$@"; do
    kill -0 "$ENGINE_PID" 2> /dev/null \
      || no_result "the engine ended before $what. Last log lines:
$(tail -n 10 "$logfile")"
    (( SECONDS < deadline )) \
      || no_result "not seen in ${POINT_TIMEOUT}s: $what. The store: $(tr '\n' ';' < "$OUTAGE/events") Last log lines:
$(tail -n 10 "$logfile")"
    sleep 0.2
  done
}

# The ranges whose upload the store has kept waiting, by where they start.
held_ranges() { awk '$1 == "held" && !seen[$2]++ { print $2 }' "$OUTAGE/events" | sort -t- -k1,1n; }
held_at_least() { (( $(held_ranges | wc -l) >= $1 )); }
# An upload that starts where <range> does arrived after its refusal: the
# engine has read the range again.
held_again() {
  awk -v start="${1%%-*}" '{ split($2, at, "-") } $1 == "refused" && at[1] == start { cut = 1 }
    $1 == "held" && at[1] == start && cut { again = 1 } END { exit !again }' "$OUTAGE/events"
}
# Kafka's ranges name offsets and a file's name bytes; the log prints both as
# the engine's own markers, and batch ids end in them.
handed_back() { grep -qE "range was handed back to the source.* start_(offset|byte): ${2%%-*}[ ,]" "$1"; }
batch_failed() { grep -qE "batch failed.*batch_id=\"?vtop-[^ ]*-(p[0-9]+-|b)$2-[0-9a-f]{8}" "$1"; }

# ordered_outage <order> <log> — with the engine running and one batch
# archived: put two batches on the wire, fail them in that order, and prove
# it. The store is still away at the end. Sets LOWER_END, where the lower
# batch's range ends.
LOWER_END=""
ordered_outage() {
  local order="$1" logfile="$2" lower upper first second message
  store_says hold
  write_batch
  await "$logfile" "the first batch's upload waits at the store" held_at_least 1
  write_batch
  await "$logfile" "a second batch's upload waits with it" held_at_least 2
  lower="$(held_ranges | head -n 1)"
  upper="$(held_ranges | tail -n 1)"
  LOWER_END="${lower##*-}"
  if [[ "$order" == "upper_first" ]]; then first="$upper" second="$lower"; else first="$lower" second="$upper"; fi

  store_says "hold refuse=$first"
  await "$logfile" "the engine hands $first back" handed_back "$logfile" "$first"
  store_says hold
  await "$logfile" "$first is read again and waits at the store" held_again "$first"
  store_says "hold refuse=$second"
  await "$logfile" "$second fails" batch_failed "$logfile" "$second"
  if [[ "$order" == "upper_first" ]]; then
    await "$logfile" "the engine hands $second back" handed_back "$logfile" "$second"
  fi
  store_says hold
  message="$(python3 "$CHECKS" ordered-failures "$order" "$OUTAGE/events" "$logfile" 2>&1)" \
    || no_result "$message"
  log "$message"
}

SUMMARY_FILE="$WORKDIR/summary"
: > "$SUMMARY_FILE"
RAN_FILE="$WORKDIR/ran-points"
: > "$RAN_FILE"
sweep_started=$SECONDS

run_point() { # <point> — in a subshell of its own, see the loop below
  local point="$1"
  started=$SECONDS
  dir="$WORKDIR/points/$point"
  mkdir -p "$dir"
  group="vtop-sweep-$RUN_ID-$point"
  prefix="sweep-$RUN_ID/$point"
  failpoint="$point"
  if [[ "$FAULT" == "ordered_outage" ]]; then
    failpoint="${point#*-}"
    # A source of its own, which grows while the engine reads it.
    WRITTEN=0
    TOPIC="vtop-sweep-$RUN_ID-$point"
    INPUT="$WORKDIR/input/$point.log"
    mkdir -p "$(dirname "$INPUT")"
    if [[ "$SOURCE" == "kafka" ]]; then
      kafka_tool kafka-topics.sh --create --topic "$TOPIC" --partitions 1 --replication-factor 1 > /dev/null
    fi
    : > "$OUTAGE/events"
    write_batch
  fi
  if [[ "$BACKEND" == "postgres" ]]; then
    POINT_DB="vtop_sweep_${point//-/_}"
    pg_psql postgres "DROP DATABASE IF EXISTS $POINT_DB" > /dev/null
    pg_psql postgres "CREATE DATABASE $POINT_DB" > /dev/null
    # The engine reads the URL from the environment, as a deployment does.
    export VTOP_STATE_STORE="postgres://$PG_USER:$PG_PASSWORD@$PG_HOSTPORT/$POINT_DB?sslmode=disable"
    emit_engine_config "$dir" "$group" "$prefix" "$point" "{ env: VTOP_STATE_STORE }"
    "$VTOPCTL" migrate --config "$dir/config.yaml" > "$dir/migrate.log" 2>&1 \
      || fail "vtopctl migrate failed on $POINT_DB: $(tail -n 5 "$dir/migrate.log")"
  else
    emit_engine_config "$dir" "$group" "$prefix" "$point" "\"sqlite://$dir/state.db\""
  fi

  # 1. Run armed until the failpoint kills the engine, with the fault on
  #    while it runs towards the line.
  fault_on "$dir"
  if [[ "$FAULT" == "ordered_outage" ]]; then
    armed=""
    [[ "$failpoint" == "none" || "$failpoint" == "in_outage" ]] || armed="$failpoint:$(kill_pass "$point")"
    engine_start "$dir/config.yaml" "$dir/kill.log" "$armed"
    await "$dir/kill.log" "the batch before the outage is archived" drained_quietly "$dir" "$group"
    ordered_outage "${point%%-*}" "$dir/kill.log"
    cp "$OUTAGE/events" "$dir/outage-events.log"
    if [[ "$failpoint" == "in_outage" ]]; then
      kill -9 "$ENGINE_PID"
      wait "$ENGINE_PID" 2> /dev/null || true
      log "killed by SIGKILL with the store away"
    fi
    store_says pass
    # A later batch, whose commit would pass a range that was skipped.
    write_batch
  else
    engine_start "$dir/config.yaml" "$dir/kill.log" "$failpoint"
  fi
  if [[ "$FAULT" == "store_outage" || "$FAULT" == "enospc" ]]; then
    fault_hold "$ENGINE_PID" "$dir/kill.log"
    fault_off "$dir"
  fi
  if [[ "$failpoint" == "none" ]]; then
    log "the store is back; the same process goes on"
  elif [[ "$failpoint" != "in_outage" ]]; then
    engine_wait_killed "$ENGINE_PID" "$failpoint" "$dir/kill.log" "$POINT_TIMEOUT"
    log "killed by SIGKILL at the failpoint"
  fi
  killed_at=$SECONDS

  # 2. The commit rule at the instant of the kill, before anything restarts.
  [[ "$failpoint" == "none" ]] || check_commit_rule "$point" "$dir" "$group" "at the kill"
  if [[ "$FAULT" == "ordered_outage" ]] && after_a_commit "$point"; then
    message="$(python3 "$CHECKS" kill-position "$LOWER_END" "$(ledger_json "$dir" "$group")" 2>&1)" \
      || no_result "$message"
    log "$message"
  fi

  # 3. Restart without the failpoint and drain to the end of the source.
  #    After a host loss the restart is a standby on another host: the old
  #    host's work directory (its staged batches, multipart sessions and
  #    lock) is gone, and the standby starts with an empty one. The fence is
  #    the kill: the old engine is known dead (engine_wait_killed) before
  #    the standby starts, as an operator powers the old host off first.
  restart_config="$dir/config.yaml"
  if [[ "$FAULT" == "host_loss" ]]; then
    rm -rf "$dir/work"
    restart_config="$dir/standby.yaml"
    sed "s#^  work_dir: \"$dir/work\"\$#  work_dir: \"$dir/standby-work\"#" "$dir/config.yaml" > "$restart_config"
    grep -q "^  work_dir: \"$dir/standby-work\"\$" "$restart_config" \
      || fail "the standby's config does not name a new work directory"
    log "host lost: its work directory is deleted; a standby starts on $dir/standby-work"
  fi
  drain_log="$dir/kill.log"
  if [[ "$failpoint" != "none" ]]; then
    drain_log="$dir/restart.log"
    engine_start "$restart_config" "$drain_log"
  fi
  engine_drain "$ENGINE_PID" "$drain_log" "$POINT_TIMEOUT" drained "$dir" "$group"
  recovered_in=$((SECONDS - killed_at))
  check_commit_rule "$point" "$dir" "$group" "after the restart"

  # 4. No hole, by an independent count and by the engine's own checkers.
  readback_records "$BUCKET" "$prefix" "$dir/readback"
  counts="$(python3 "$CHECKS" readback "$dir/readback" "$RECORDS" "$RECORD_PREFIX")"
  echo "$counts" > "$dir/readback.json"
  read -r missing extra unexpected < <(python3 -c 'import json,sys; c=json.loads(sys.argv[1]); print(len(c["missing"]), c["extra_copies"], len(c["unexpected"]))' "$counts")
  (( missing == 0 )) \
    || fail "$missing of $RECORDS records are missing from the store (a hole): $counts
audit-coverage says: $("$VTOPCTL" audit-coverage --config "$dir/config.yaml" 2>&1 | tail -n 12)"
  assert_archive_coverage "$dir/config.yaml" "$dir/coverage.log"
  (( unexpected == 0 )) || fail "the store holds records the sweep did not produce: $counts"
  allowed="$(allowed_duplicates "$point")"
  (( extra <= allowed )) \
    || fail "$extra duplicate record copies in $point; at most $allowed are allowed there: $counts"

  echo "$point" >> "$RAN_FILE"
  printf '%-36s PASS  %3ss  duplicates %s (allowed %s)  recovered in %ss\n' \
    "$point" "$((SECONDS - started))" "$extra" "$allowed" "$recovered_in" >> "$SUMMARY_FILE"
  log "PASS in $((SECONDS - started))s: $RECORDS records archived, $extra duplicate copies (allowed $allowed); from the kill, or the end of the outage, to every record committed: ${recovered_in}s"
  if [[ "$FAULT" == "enospc" ]]; then
    as_root umount "$dir/work" || fail "could not unmount $dir/work"
  fi
  if [[ "${CHAOS_KEEP:-0}" != "1" ]]; then
    rm -rf "$dir/work" "$dir/standby-work" "$dir/readback"
  fi
}

# A point that fails ends the sweep. A round with no result ends only itself:
# the others can still find something. errexit is off around the subshell, not
# in it: `( ... ) || code=$?` would switch it off inside as well.
for point in "${SELECTED[@]}"; do
  SCENARIO="engine-sweep/$point"
  set +e
  (set -e; run_point "$point")
  code=$?
  set -e
  if [[ $code -ne 0 ]] && ! { [[ $code -eq 3 ]] && grep -qx -- "$point" "$NO_RESULT_FILE"; }; then
    exit "$code"
  fi
done

SCENARIO="engine-sweep"
# F3: a full sweep ran every point the binary lists.
if [[ "$POINTS_KNOB" == "all" && ! -s "$NO_RESULT_FILE" ]]; then
  python3 "$CHECKS" complete "$WORKDIR/listed-points" "$RAN_FILE" \
    || fail "the sweep is incomplete"
fi
echo
echo "=== engine crash sweep ($SOURCE source, $BACKEND ledger, fault: $FAULT): $(wc -l < "$RAN_FILE" | tr -d ' ') of ${#LISTED[@]} points, $RECORDS records each, $((SECONDS - sweep_started))s ==="
cat "$SUMMARY_FILE"
if [[ -s "$NO_RESULT_FILE" ]]; then
  log "NO RESULT in $(wc -l < "$NO_RESULT_FILE" | tr -d ' ') of ${#SELECTED[@]} rounds: $(tr '\n' ' ' < "$NO_RESULT_FILE")"
  exit 3
fi
