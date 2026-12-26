#!/usr/bin/env bash
# Metadata does not answer for OUTAGE_S seconds, while the members of six consumer
# groups join again: each client is stopped for 9 s, longer than its session of
# 6 s, so its member is gone when it goes on, and it needs its committed offset
# while metadata is still away. Afterwards each group has to read on to the end,
# with every record, and from where it had committed.
# The two old librdkafka clients may stop reading, but never read from the start again.
# lib-old cannot look up an offset on this gateway, so its group gets one from a new client.
# JVM_METADATA_AGE: metadata.max.age.ms of the Java clients (default: their own, 5 min).
# ONLY_COUNT=1: print what happens, no bounds (for the code without the change).
# CHAOS_LEASE_*: with a lease longer than the outage the range keeps its leader.
set -euo pipefail
export CHAOS_LEASE_ADMIN_PEERS=1 CHAOS_LEASE_DURATION_MS="${CHAOS_LEASE_DURATION_MS:-60000}" CHAOS_LEASE_RENEW_MS="${CHAOS_LEASE_RENEW_MS:-20000}" CHAOS_LEASE_POLL_MS=2000
source "$(dirname "${BASH_SOURCE[0]}")/../lib.sh"
export CHAOS_SEGMENT_FORMAT=v2
require_binaries
KCAT="$(command -v kcat || command -v kafkacat)"
init_workdir
bring_up_kafka_candidates
OLD_EPOCH="$EPOCH"
N="${RECORDS:-8000}" OUTAGE_S="${OUTAGE_S:-35}"
TAG="s92-$$"
chaos_extra_cleanup() { docker rm -f $(docker ps -aq --filter "name=$TAG") > /dev/null 2>&1 || true; }
awk -v n="$N" 'BEGIN { for (i = 1; i <= n; i++) { printf "r%d\n", i; if (i % 10 == 0) { fflush(); system("sleep 0.1") } } }' \
  | "$KCAT" -P -b "$KAFKA_BOOTSTRAP" -t "$TOPIC" -p 0 -X acks=all -X enable.idempotence=true 2> "$WORKDIR/logs/producer.log" & PRODUCER=$!
# The clients run in containers on the host's network: `docker pause` stops one.
# lib-old asks for its offsets with v1, jvm-old knows two codes of a group only.
declare -A IMAGE=([lib]=local [lib-old]=edenhill/kafkacat:1.6.0 [lib-mid]=edenhill/kcat:1.7.1 [jvm]="$CHAOS_KAFKA_IMAGE" [jvm-old]=apache/kafka:3.7.0 [jvm-27]=confluentinc/cp-kafka:6.1.15)
ORDER=(lib lib-old lib-mid jvm jvm-old jvm-27) PID=()
MAY_STOP=" ${MAY_STOP-lib-old lib-mid} "
WAITS="${WAITS:-lib jvm jvm-old jvm-27}"
declare -A LOG4J=([jvm]=-Dlog4j2.configurationFile=/opt/kafka/config/connect-log4j2.yaml [jvm-old]=-Dlog4j.configuration=file:/opt/kafka/config/connect-log4j.properties
  [jvm-27]=-Dlog4j.configuration=file:/etc/kafka/connect-log4j.properties)
KARGS=(-b "$KAFKA_BOOTSTRAP" -u -X auto.offset.reset=earliest -X session.timeout.ms=6000 -X heartbeat.interval.ms=2000 -X debug=cgrp -f '%o %s\n')
JARGS=(--bootstrap-server "$KAFKA_BOOTSTRAP" --topic "$TOPIC" --property print.offset=true
  --consumer-property session.timeout.ms=6000 --consumer-property heartbeat.interval.ms=2000 --consumer-property auto.offset.reset=earliest)
[[ -z "${JVM_METADATA_AGE:-}" ]] || JARGS+=(--consumer-property "metadata.max.age.ms=$JVM_METADATA_AGE")
sleep 5
timeout 60 "$KCAT" -G g-lib-old "${KARGS[@]}" -c 50 "$TOPIC" > /dev/null 2> "$WORKDIR/logs/seed.err" || log "no offset for the group of lib-old"
for c in "${ORDER[@]}"; do
  case "$c" in
    lib) run=("$KCAT" -G "g-$c" "${KARGS[@]}" "$TOPIC") ;;
    lib-*) run=(docker run --name "$TAG-$c" --network host "${IMAGE[$c]}" -G "g-$c" "${KARGS[@]}" "$TOPIC") ;;
    *) run=(docker run --name "$TAG-$c" --network host -e KAFKA_LOG4J_OPTS="${LOG4J[$c]}" --entrypoint /opt/kafka/bin/kafka-console-consumer.sh "${IMAGE[$c]}" --group "g-$c" "${JARGS[@]}") ;;
  esac
  [[ "$c" != jvm-27 ]] || run=(docker run --name "$TAG-$c" --network host -e KAFKA_LOG4J_OPTS="${LOG4J[$c]}" --entrypoint kafka-console-consumer "${IMAGE[$c]}" --group "g-$c" "${JARGS[@]}")
  [[ "$c" == lib ]] || docker pull -q "${IMAGE[$c]}" > /dev/null
  "${run[@]}" > >(stamp_stdin_ms > "$WORKDIR/$c.out") 2> >(stamp_stdin_ms > "$WORKDIR/logs/$c.err") &
  PID[${#PID[@]}]=$!; echo "$!" >> "$WORKDIR/pids"
done
"$KCAT" -V 2>&1 | grep -i librdkafka || true
for c in lib-old lib-mid; do docker run --rm "${IMAGE[$c]}" -V 2>&1 | grep -i librdkafka || true; done
for c in "${ORDER[@]}"; do
  for ((i = 0; i < 60; i++)); do ! grep -qE "^[0-9]+ (Offset:)?[0-9]+[[:space:]]" "$WORKDIR/$c.out" 2> /dev/null || break; sleep 1; done
  grep -qE "^[0-9]+ (Offset:)?[0-9]+[[:space:]]" "$WORKDIR/$c.out" || { tail -20 "$WORKDIR/logs/$c.err"; [[ "$c" == lib-old ]] || fail "$c reads nothing"; log "RESULT lib-old reads nothing before the outage"; }
done
sleep 18
stop() { if [[ "$1" == lib ]]; then kill -STOP "${PID[0]}"; else docker pause "$TAG-$1" > /dev/null; fi; }
go() { if [[ "$1" == lib ]]; then kill -CONT "${PID[0]}"; else docker unpause "$TAG-$1" > /dev/null; fi; }
mapfile -t META < <(pgrep -f "vtop-node meta ")
CUT="$(wall_ms)"
for m in "${META[@]}"; do kill -STOP "$m"; done
log "metadata does not answer: ${#META[@]} processes"
sleep 2
for c in "${ORDER[@]}"; do stop "$c" || log "$c is gone"; done
sleep 9
for c in "${ORDER[@]}"; do go "$c" || log "$c is gone"; done
sleep $((OUTAGE_S - 11))
for m in "${META[@]}"; do kill -CONT "$m"; done
BACK="$(wall_ms)"
log "metadata answers again after $((BACK - CUT)) ms"
wait "$PRODUCER" || fail "the producer failed: $(tail -3 "$WORKDIR/logs/producer.log")"
"$KCAT" -C -b "$KAFKA_BOOTSTRAP" -t "$TOPIC" -p 0 -o beginning -e -f '%o\n' > "$WORKDIR/all" 2> /dev/null
[[ "$(wc -l < "$WORKDIR/all")" -ge "$N" ]] || fail "the log holds $(wc -l < "$WORKDIR/all") records of $N"
LAST="$(tail -1 "$WORKDIR/all")"
for ((i = 0; i < 90; i++)); do
  left=0
  for c in $WAITS; do grep -qE "(^| |Offset:)${LAST}[[:space:]]" "$WORKDIR/$c.out" || left=1; done
  [[ "$left" == 1 ]] || break
  sleep 1
done
log "RESULT epoch before $OLD_EPOCH, after $(lease_field 1,2,3 "d['lease']['fencing_epoch']")"
i=0
for c in "${ORDER[@]}"; do
  if kill -0 "${PID[i]}" 2> /dev/null; then echo runs > "$WORKDIR/$c.state"; else echo "HAS ENDED" > "$WORKDIR/$c.state"; fi
  i=$((i + 1))
done
for n in 1 2 3; do curl -s "http://$(data_metrics_addr $((n + 10)))/metrics"; done | grep '^vtop_kafka_requests_refused_total.*offset_fetch' > "$WORKDIR/refused" || true
sed 's/^/RESULT /' "$WORKDIR/refused"
echo "RESULT connections closed on an OffsetFetch: $(cat "$WORKDIR"/logs/*candidate*.log | grep -c "connection closed.*OffsetFetch\|OffsetFetch.*connection closed" || true)"
grep -hE "OffsetFetch" "$WORKDIR"/logs/*candidate*.log | sed -E 's/^[^ ]+ //' | sort | uniq -c | sort -rn | head -12 || true
python3 - "$WORKDIR" "$CUT" "$BACK" "$LAST" "${ONLY_COUNT:-0}" "$MAY_STOP" "${ORDER[@]}" <<'PY'
import re, sys
w, cut, back, last, only_count = sys.argv[1], *map(int, sys.argv[2:6])
may_stop = sys.argv[6]
bad = False
for c in sys.argv[7:]:
    seen, top, low, before, lines = set(), -1, None, -1, []
    for l in open(f"{w}/{c}.out", errors="replace"):
        m = re.match(r"(\d+) (?:Offset:)?(\d+)\s", l)
        if not m: continue
        t, o = map(int, m.groups())
        lines.append(t)
        # Committed at the cut: everything read 12 s before it (every 5 s).
        if t < cut - 12000: before = max(before, o)
        if o <= top: low = o if low is None else min(low, o)
        seen.add(o); top = max(top, o)
    missing = len(set(map(int, open(f"{w}/all"))) - seen)
    after = [t for t in lines if t > back]
    state = open(f"{w}/{c}.state").read().strip()
    text = open(f"{w}/{c}.out", errors="replace").read() + open(f"{w}/logs/{c}.err", errors="replace").read()
    during = [l for l in text.splitlines() if l[:13].isdigit() and int(l[:13]) > cut]
    count = lambda pattern: sum(bool(re.search(pattern, l, re.I)) for l in during)
    again = "none" if low is None else f"from offset {low}"
    print(f"RESULT {c}: {state}; read up to {top} of {last}, missing {missing}; read again: {again} (committed at the cut: at least {before}); "
          f"first record {after[0] - back if after else None} ms after metadata answered; since the cut: joined {count('[(]re-[)]joining group|join.state.*-> wait-join')}, "
          f"looked for the coordinator {count('discovered group coordinator|coordinator.*changed|querying for coordinator')}, lost a connection {count('disconnect')}")
    print(f"RESULT {c}: {count('JoinGroup failed: Broker')} times JoinGroup failed, {count('Unexpected error in join group response')} with an unexpected error in the join group response")
    wrong = (low is not None and low < before) or (f" {c} " not in may_stop and (state != "runs" or missing))
    bad |= bool(wrong)
    if wrong or missing:
        print("  its last lines:", *[l[:240] for l in open(f"{w}/logs/{c}.err", errors="replace").read().splitlines() if "|CGRP" not in l][-6:], sep="\n    ")
sys.exit(bad and not only_count)
PY
log "PASS"
