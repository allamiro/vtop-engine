#!/usr/bin/env bash
# One batch in a Kafka topic is damaged on the broker's disk (#727). A real
# broker and a real `vtopctl run`.
#
#   scripts/kafka-damaged-batch.sh <vtopctl>
#
# Two topics are read by one engine. One byte of a batch in the middle of the
# second one is changed in the broker's log file. Required:
#   - the first topic is archived in full, records that come later included
#   - of the second, everything before the damaged batch and nothing from it on
#   - the log and the metrics name the partition
#   - with the byte put back, the rest is archived without a restart
#   - nothing is archived twice
#
# Needs: a broker started by scripts/kafka-broker.sh (plain) on localhost:9092,
# docker, python3.
#
#   DAMAGED_WORK   where the log and the ledger go (default ./damaged-batch)
#   DAMAGED_WAIT   seconds each wait lasts at most (default 150: a partition
#                  that was left out is tried again once a minute)
set -euo pipefail

die() { echo "kafka-damaged-batch: $*" >&2; exit 2; }
[ $# -eq 1 ] || die "usage: $0 <vtopctl>"
VTOPCTL=$1
[ -x "$VTOPCTL" ] || die "$VTOPCTL is not an executable"
BROKER="${KAFKA_BROKER_NAME:-vtop-kafka-broker}"
WAIT="${DAMAGED_WAIT:-150}"
ROOT="${DAMAGED_WORK:-$PWD/damaged-batch}"
RUN="damaged$$"
GOOD="$RUN-good" BAD="$RUN-bad" PORT=19464 PID=""
rm -rf "${ROOT:?}/$RUN"; ROOT="$ROOT/$RUN"; mkdir -p "$ROOT"
LOG="$ROOT/engine.log"

say() { echo "[$(date -u +%T)] $*"; }
fail() {
  say "FAILED: $*"
  grep -E 'WARN|ERROR' "$LOG" 2>/dev/null | cut -c1-600 | tail -n 25 || true
  exit 1
}
cleanup() { [ -z "$PID" ] || kill -KILL "$PID" 2>/dev/null || true; }
trap cleanup EXIT

kafka() { # tool args...
  local tool=$1; shift
  docker exec -i "$BROKER" "/opt/kafka/bin/$tool" --bootstrap-server localhost:9092 "$@"
}
produce() { # topic prefix records: one run of the producer is one batch
  seq -f "$2-%05g" 1 "$3" | kafka kafka-console-producer.sh --topic "$1" >/dev/null
}
stored() { find "$ROOT/store" -type f ! -name '*.json' -exec grep -ahoE "$1-[0-9]{5}" {} + 2>/dev/null || true; }
archived() { # prefix records: each of them once
  local until=$((SECONDS + WAIT)) got
  while :; do
    got=$(stored "$1" | sort)
    [ "$got" != "$(seq -f "$1-%05g" 1 "$2")" ] || { say "$1: $2 records, each once"; return; }
    [ $SECONDS -lt $until ] || fail "$1: $(grep -c . <<<"$got") records in the store, $(sort -u <<<"$got" | grep -c .) different, of $2"
    kill -0 "$PID" 2>/dev/null || fail "the engine ended"
    sleep 1
  done
}
write_byte() { # file position byte: in the broker, while it runs
  printf '%s' "$3" | docker exec -i "$BROKER" dd "of=$1" bs=1 "seek=$2" conv=notrunc 2>/dev/null
}

for topic in "$GOOD" "$BAD"; do
  kafka kafka-topics.sh --create --topic "$topic" --partitions 1 --replication-factor 1 >/dev/null
done
produce "$GOOD" early 200
produce "$BAD" before 50
produce "$BAD" within 50
produce "$BAD" behind 50

DIR=$(docker exec "$BROKER" sh -c "find / -type d -name '$BAD-0' -not -path '/proc/*' 2>/dev/null || true" | head -n 1)
[ -n "$DIR" ] || die "no log directory of $BAD in the broker"
SEGMENT="$DIR/00000000000000000000.log"
docker cp "$BROKER:$SEGMENT" "$ROOT/segment" >/dev/null
AT=$(python3 -I -c 'import sys; print(open(sys.argv[1], "rb").read().index(b"within-00025"))' "$ROOT/segment")
write_byte "$SEGMENT" "$AT" W
docker exec "$BROKER" grep -qa 'Within-00025' "$SEGMENT" || die "the byte was not changed"
say "one byte of offset 74 of $BAD is changed"

cat > "$ROOT/config.yaml" <<YAML
engine:
  name: $RUN
  log_level: info
  state_store: 'sqlite://$ROOT/state.db'
  work_dir: '$ROOT/work'
batching: {max_records: 1000, max_batch_age_seconds: 1, idle_poll_interval_ms: 200}
compression: {type: none}
checksum: {algorithm: sha256}
sources:
  kafka:
    enabled: true
    bootstrap_servers: ['localhost:9092']
    consumer_group: $RUN
    topic_include_regex: '^$RUN-(good|bad)\$'
    auto_offset_reset: earliest
upload:
  backend: localfs
  bucket: telemetry-raw
  local_path: '$ROOT/store'
partitioning: {}
YAML
VTOP_METRICS_ADDR="127.0.0.1:$PORT" "$VTOPCTL" run --config "$ROOT/config.yaml" >"$LOG" 2>&1 &
PID=$!

archived early 200
archived before 50
until=$((SECONDS + WAIT))
until grep -q 'a kafka partition cannot be read from this offset on' "$LOG"; do
  [ $SECONDS -lt $until ] || fail "the log does not name the partition"
  sleep 1
done
named=$(grep 'a kafka partition cannot be read from this offset on' "$LOG" | grep -F "$BAD" | head -n 1 || true)
[[ $named == *'Offset(50)'* ]] || fail "the line does not name $BAD at offset 50"
python3 -I - "$PORT" <<'PY' || fail "the metrics do not count it"
import sys, urllib.request
text = urllib.request.urlopen(f"http://127.0.0.1:{sys.argv[1]}/metrics", timeout=10).read().decode()
line = [l for l in text.splitlines() if l.startswith("vtop_kafka_partition_events_total") and '"unreadable"' in l]
sys.exit(0 if line and float(line[0].split()[-1]) >= 1 else 1)
PY
produce "$GOOD" later 200
archived later 200
[ -z "$(stored '[Ww]ithin')$(stored behind)" ] || fail "records from the damaged batch on are in the store"
say "$BAD stands at the damaged batch, and $GOOD goes on"

write_byte "$SEGMENT" "$AT" w
archived within 50
archived behind 50
archived early 200
grep -q 'can be read again' "$LOG" || fail "the log does not say that the partition is back"
kill -TERM "$PID"; wait "$PID" || fail "the engine did not stop cleanly"; PID=""
say "PASS"
