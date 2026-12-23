#!/usr/bin/env bash
# One run of `vtopctl run` on Kafka through object store outages, and a verdict.
#
#   outage3.sh <vtopctl> <old|new> <sqlite|postgres> <stop|stops|none> <name>
#
# stop   MinIO refuses connections once for 60 s; default batching
# stops  five times 20 s down and 15 s up; small batches
# none   no outage; small batches (for the pace)
#
# The verdict: OK, LOST, NOT REACHED or NO RESULT. A run counts only if every offset of the
# log was committed and, with a fault, two or more ranges of one partition were
# handed back. Missing records are counted from the committed objects against
# what was produced, and from the audit's holes; the two have to agree.
# Exit: 0 counted (the old side may lose), 1 no result, 2 the new side lost.
set -uo pipefail
VTOPCTL=$1 SIDE=$2 LEDGER=$3 FAULT=$4 NAME=$5
TOPIC="outage-$NAME" BUCKET="outage-$NAME" ROOT="$PWD/outage/$NAME"
BROKER="${KAFKA_BROKER_NAME:-vtop-kafka-broker}" MINIO="${MINIO:-vtop-minio}" PG="${PG:-outage-postgres}"
S3=http://127.0.0.1:9000
case "$FAULT" in
  stop) PARTS=3 RATE=5000 DOWN=60 BATCHING='{}' ;;
  stops|none) PARTS=2 RATE=1500 DOWN=175 BATCHING='{max_records: 1000, idle_poll_interval_ms: 100}' ;;
  *) echo "unknown fault"; exit 1 ;;
esac
export AWS_ACCESS_KEY_ID=minioadmin AWS_SECRET_ACCESS_KEY=minioadmin AWS_REGION=us-east-1 AWS_DEFAULT_REGION=us-east-1
rm -rf "$ROOT"; mkdir -p "$ROOT/work"
say() { echo "[$(date -u +%T)] $NAME: $*"; }
none() { say "VERDICT side=$SIDE ledger=$LEDGER fault=$FAULT NO RESULT: $*"; tail -5 "$ROOT/engine.log" 2>/dev/null | cut -c1-500; kill -9 "${PID:-}" 2>/dev/null; exit 1; }
k() { local t=$1; shift; docker exec -i "$BROKER" "/opt/kafka/bin/$t" --bootstrap-server localhost:9092 "$@"; }
STATE="'sqlite://$ROOT/state.db'"
if [ "$LEDGER" = postgres ]; then
  docker exec "$PG" psql -q -U vtop -d postgres -c "create database ${TOPIC//-/_}" || none "no database"
  export VTOP_STATE_STORE="postgres://vtop:vtop@127.0.0.1:5432/${TOPIC//-/_}"; STATE="{ env: VTOP_STATE_STORE }"
fi
cat > "$ROOT/config.yaml" <<YAML
engine: {name: $NAME, state_store: $STATE, work_dir: '$ROOT/work'}
batching: $BATCHING
compression: {}
checksum: {algorithm: sha256}
sources:
  kafka:
    enabled: true
    bootstrap_servers: ['localhost:9092']
    consumer_group: $NAME
    topic_include_regex: '^$TOPIC\$'
    auto_offset_reset: earliest
upload:
  backend: s3_native
  bucket: "$BUCKET"
  endpoint_url: "$S3"
  force_path_style: true
  create_bucket: true
  verify_tls: false
partitioning: {}
YAML
[ "$LEDGER" = sqlite ] || "$VTOPCTL" migrate --config "$ROOT/config.yaml" > "$ROOT/migrate.log" 2>&1 || { tail -3 "$ROOT/migrate.log"; none "migrate failed"; }
k kafka-topics.sh --create --topic "$TOPIC" --partitions "$PARTS" --replication-factor 1 >/dev/null || none "no topic"
SECS=$((30 + DOWN + 45)); TOTAL=$((SECS * RATE))
{ for ((s = 0; s < SECS; s++)); do
    seq -f "id-%09.0f $(printf 'x%.0s' {1..80})" $((s * RATE)) $(((s + 1) * RATE - 1)); sleep 1
  done; } | k kafka-console-producer.sh --topic "$TOPIC" --producer-property linger.ms=50 --producer-property acks=all >/dev/null 2>"$ROOT/producer.log" &
FEED=$!
start() { NO_COLOR=1 VTOP_METRICS_ADDR=127.0.0.1:9401 "$VTOPCTL" run --config "$ROOT/config.yaml" >>"$ROOT/engine.log" 2>&1 & PID=$!; }
# Records of the log not committed yet; a partition without a commit makes it "none".
lag() { k kafka-consumer-groups.sh --describe --group "$NAME" 2>/dev/null | awk -v t="$TOPIC" -v want="$PARTS" '$2==t{p++; if($4!~/^[0-9]+$/)bad=1; n+=$5-$4} END{print (p!=want||bad)?"none":n}'; }
start; T0=$SECONDS; sleep 30
kill -0 $PID 2>/dev/null || none "the engine ended before the fault"
[ "$(lag)" != none ] || { sleep 15; [ "$(lag)" != none ] || [ "$FAULT" = stop ] || none "nothing committed before the fault"; }
say "fault: $FAULT"
case "$FAULT" in
  stop) docker stop -t 1 "$MINIO" >/dev/null; sleep "$DOWN"; docker start "$MINIO" >/dev/null ;;
  stops) for _ in 1 2 3 4 5; do docker stop -t 1 "$MINIO" >/dev/null; sleep 20; docker start "$MINIO" >/dev/null; sleep 15; done ;;
  none) sleep "$DOWN" ;;
esac
wait $FEED; FED=$SECONDS
SENT=$(k kafka-get-offsets.sh --topic "$TOPIC" 2>/dev/null | awk -F: '{n+=$3} END{print n+0}')
[ "$SENT" = "$TOTAL" ] || none "the log holds $SENT of $TOTAL records"
LAGFED=$(lag); end=$((SECONDS + 900))
while [ "$(lag)" != 0 ]; do
  kill -0 $PID 2>/dev/null || none "the engine ended by itself"
  [ $SECONDS -lt $end ] || none "lag $(lag) after 900 s"
  sleep 3
done
CAUGHT=$SECONDS; sleep 5; kill -0 $PID 2>/dev/null || none "the engine ended by itself"
sed 's/\x1b\[[0-9;]*m//g' "$ROOT/engine.log" > "$ROOT/plain.log"
"$VTOPCTL" audit-coverage --config "$ROOT/config.yaml" --json > "$ROOT/audit.json" 2>"$ROOT/audit.err"; AUDIT=$?
"$VTOPCTL" list-batches --config "$ROOT/config.yaml" --json > "$ROOT/rows.json" 2>"$ROOT/rows.err" || { tail -3 "$ROOT/rows.err"; none "list-batches failed"; }
aws s3 sync --quiet --endpoint-url "$S3" "s3://$BUCKET" "$ROOT/objects" || none "the objects could not be copied"
say "caught up $((CAUGHT - FED)) s after the last record (lag then $LAGFED), $((TOTAL / (CAUGHT - T0))) records/s over the run; re-assigned after stall: $(grep -c 're-assigned after stall' "$ROOT/plain.log"); batches failed: $(grep -c 'batch failed' "$ROOT/plain.log"); rewinds clamped: $(grep -c 'rewind clamped' "$ROOT/plain.log")"
python3 - "$ROOT" "$SIDE" "$LEDGER" "$FAULT" "$TOTAL" "$PARTS" "$AUDIT" <<'P'; RESULT=$?
import collections, gzip, json, re, sys
root, side, ledger, fault, total, parts, audit_rc = *sys.argv[1:5], *map(int, sys.argv[5:])
def end(verdict, code):
    print(f'VERDICT side={side} ledger={ledger} fault={fault} {verdict}'); sys.exit(code)
back = collections.defaultdict(set)
for line in open(root + '/plain.log'):
    if 'its range was handed back' in line:
        m = re.search(r'partition: (\d+), start_offset: (\d+)', line)
        if not m: end('NO RESULT: a handed-back line does not parse: ' + line[:300], 1)
        back[int(m[1])].add(int(m[2]))
rows = json.load(open(root + '/rows.json'))
if isinstance(rows, dict): rows = rows['batches']
committed = [r for r in rows if r['state'].lower() == 'source_committed']
seen = collections.Counter()
for r in committed:
    key = r['object_uri'].split('/', 3)[3]
    with gzip.open(f'{root}/objects/{key}', 'rt') as f:
        seen.update(int(i) for i in re.findall(r'id-(\d{9}) ', f.read()))
missing = total - sum(1 for i in range(total) if i in seen)
stray = [i for i in seen if i >= total]
audit = json.load(open(root + '/audit.json'))
units = audit['units']
holes = [(u['unit']['partition'], h['start'], h['end']) for u in units for h in u['failed_holes'] + u['unexplained_holes']]
named = sum(e - s for _, s, e in holes)
print(f'  committed objects {len(committed)} of {len(rows)} rows; ranges handed back per partition { {p: len(s) for p, s in sorted(back.items())} }; holes {holes}; audit exits {audit_rc}; records twice {sum(n - 1 for n in seen.values())}')
if len(units) != parts or stray: end(f'NO RESULT: {len(units)} units audited, {len(stray)} strange ids', 1)
if missing != named or (audit_rc != 0) != bool(named): end(f'NO RESULT: {missing} records are missing from the committed objects, the audit names {named} and exits {audit_rc}', 1)
if missing: end(f'LOST {missing} of {total}', 2 if side == 'new' else 0)
if fault != 'none' and max(map(len, back.values()), default=0) < 2:
    # At default batching one range a partition is the usual outcome, and one
    # range cannot be lost this way.
    end('NOT REACHED: no partition had two ranges handed back, 0 lost', 0 if fault == 'stop' else 1)
end(f'OK 0 lost of {total}', 0)
P
if [ $RESULT = 0 ] && [ "$SIDE" = old ] && [ "$AUDIT" = 1 ] && [ -n "${AFTER:-}" ]; then
  seq -f 'id-%09.0f' 0 $((TOTAL - 1)) > "$ROOT/want"
  source "$AFTER"
fi
pkill -TERM -f "$ROOT/config.yaml"; sleep 2
exit $RESULT
