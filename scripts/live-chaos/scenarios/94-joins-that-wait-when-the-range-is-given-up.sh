#!/usr/bin/env bash
# A member waits in JoinGroup at the moment its coordinator gives up the range.
# For each client: a first member of the group reads and commits, and is stopped with
# a session of 45 s, so it neither leaves nor joins again. The client under test
# joins the same group, and its JoinGroup waits for the stopped member. Then metadata
# does not answer for OUTAGE_S seconds, longer than the lease of 15 s. When it answers
# again a node leads at a new epoch, and the client has to join there and read
# from the committed offset to the end.
# ONLY_COUNT=1: print what happens, no bounds (for the code without the change).
set -euo pipefail
export CHAOS_LEASE_ADMIN_PEERS=1 CHAOS_LEASE_DURATION_MS=15000 CHAOS_LEASE_RENEW_MS=5000 CHAOS_LEASE_POLL_MS=2000
source "$(dirname "${BASH_SOURCE[0]}")/../lib.sh"
export CHAOS_SEGMENT_FORMAT=v2
require_binaries
KCAT="$(command -v kcat || command -v kafkacat)"
init_workdir
bring_up_kafka_candidates
OLD_EPOCH="$EPOCH"
N="${RECORDS:-13000}" OUTAGE_S="${OUTAGE_S:-30}"
TAG="s94-$$" FIRST=() PID=()
chaos_extra_cleanup() {
  for p in "${FIRST[@]}"; do kill -KILL "$p" 2> /dev/null || true; done
  docker ps -aq --filter "name=$TAG" | xargs -r docker rm -f > /dev/null 2>&1 || true
}
awk -v n="$N" 'BEGIN { for (i = 1; i <= n; i++) { printf "r%d\n", i; if (i % 10 == 0) { fflush(); system("sleep 0.1") } } }' \
  | "$KCAT" -P -b "$KAFKA_BOOTSTRAP" -t "$TOPIC" -p 0 -X acks=all -X enable.idempotence=true 2> "$WORKDIR/logs/producer.log" & PRODUCER=$!
declare -A IMAGE=([lib]=local [lib-old]=edenhill/kafkacat:1.6.0 [lib-mid]=edenhill/kcat:1.7.1 [jvm]="$CHAOS_KAFKA_IMAGE" [jvm-old]=apache/kafka:3.7.0 [jvm-27]=confluentinc/cp-kafka:6.1.15)
ORDER=(lib lib-old lib-mid jvm jvm-old jvm-27)
for c in "${ORDER[@]}"; do [[ "$c" == lib ]] || docker pull -q "${IMAGE[$c]}" > /dev/null; done
"$KCAT" -V 2>&1 | grep -i librdkafka || true
for c in lib-old lib-mid; do docker run --rm "${IMAGE[$c]}" -V 2>&1 | grep -i librdkafka || true; done
echo "jvm-27: $(docker run --rm --entrypoint kafka-topics "${IMAGE[jvm-27]}" --version 2> /dev/null | tail -1)"
printf '%s\n' 'log4j.rootLogger=INFO, stdout' 'log4j.appender.stdout=org.apache.log4j.ConsoleAppender' \
  'log4j.appender.stdout.layout=org.apache.log4j.PatternLayout' 'log4j.appender.stdout.layout.ConversionPattern=[%d] %p %m (%c)%n' > "$WORKDIR/log4j.properties"
chmod 644 "$WORKDIR/log4j.properties"
LOG1=(-v "$WORKDIR/log4j.properties:/tmp/vtop-log4j.properties:ro" -e KAFKA_LOG4J_OPTS=-Dlog4j.configuration=file:/tmp/vtop-log4j.properties)
LOG2=(-e KAFKA_LOG4J_OPTS=-Dlog4j2.configurationFile=/opt/kafka/config/connect-log4j2.yaml)
KARGS=(-b "$KAFKA_BOOTSTRAP" -u -X auto.offset.reset=earliest -X partition.assignment.strategy=range -f '%o %s\n')
JARGS=(--bootstrap-server "$KAFKA_BOOTSTRAP" --topic "$TOPIC" --property print.offset=true --consumer-property auto.offset.reset=earliest
  --consumer-property session.timeout.ms=10000 --consumer-property heartbeat.interval.ms=2000)
for c in "${ORDER[@]}"; do
  "$KCAT" -G "g-$c" "${KARGS[@]}" -X session.timeout.ms=45000 -X debug=cgrp "$TOPIC" > "$WORKDIR/first-$c.out" 2> "$WORKDIR/logs/first-$c.err" &
  FIRST[${#FIRST[@]}]=$!; echo "$!" >> "$WORKDIR/pids"
done
for c in "${ORDER[@]}"; do
  for ((i = 0; i < 60; i++)); do [[ "$(wc -l < "$WORKDIR/first-$c.out")" -lt 300 ]] || break; sleep 1; done
  [[ "$(wc -l < "$WORKDIR/first-$c.out")" -ge 300 ]] || fail "the first member of g-$c reads nothing"
  # librdkafka commits every 5 s. kcat hands auto.commit.interval.ms to the topic, where it does nothing.
  for ((i = 0; i < 30; i++)); do ! grep -q "OffsetCommit for 1 partition.*returned: Success" "$WORKDIR/logs/first-$c.err" || break; sleep 1; done
  grep -q "OffsetCommit for 1 partition.*returned: Success" "$WORKDIR/logs/first-$c.err" || fail "the first member of g-$c commits nothing"
done
sleep 1
for p in "${FIRST[@]}"; do kill -STOP "$p"; done
for c in "${ORDER[@]}"; do
  case "$c" in
    lib) run=("$KCAT" -G "g-$c" "${KARGS[@]}" -X session.timeout.ms=10000 -X debug=cgrp "$TOPIC") ;;
    lib-*) run=(docker run --name "$TAG-$c" --network host "${IMAGE[$c]}" -G "g-$c" "${KARGS[@]}" -X session.timeout.ms=10000 -X debug=cgrp "$TOPIC") ;;
    jvm) run=(docker run --name "$TAG-$c" --network host "${LOG2[@]}" --entrypoint /opt/kafka/bin/kafka-console-consumer.sh "${IMAGE[$c]}" --group "g-$c" "${JARGS[@]}") ;;
    jvm-old) run=(docker run --name "$TAG-$c" --network host "${LOG1[@]}" --entrypoint /opt/kafka/bin/kafka-console-consumer.sh "${IMAGE[$c]}" --group "g-$c" "${JARGS[@]}") ;;
    jvm-27) run=(docker run --name "$TAG-$c" --network host "${LOG1[@]}" --entrypoint kafka-console-consumer "${IMAGE[$c]}" --group "g-$c" "${JARGS[@]}") ;;
  esac
  "${run[@]}" > >(stamp_stdin_ms > "$WORKDIR/$c.out") 2> >(stamp_stdin_ms > "$WORKDIR/logs/$c.err") &
  PID[${#PID[@]}]=$!; echo "$!" >> "$WORKDIR/pids"
done
# A stopped member was last heard at most 3 s before: its session ends 42 s after the
# stop at the earliest. The lease ends within 15 s of the cut.
sleep 14
for c in "${ORDER[@]}"; do
  grep -qE "wait-join|[(]Re-[)]joining group" "$WORKDIR/logs/$c.err" "$WORKDIR/$c.out" || { tail -20 "$WORKDIR/logs/$c.err" "$WORKDIR/$c.out"; fail "$c has not joined"; }
  ! grep -qE "^[0-9]+ (Offset:)?[0-9]+[[:space:]]" "$WORKDIR/$c.out" || fail "$c reads, so its join did not wait"
done
mapfile -t META < <(pgrep -f "vtop-node meta ")
CUT="$(wall_ms)"
for m in "${META[@]}"; do kill -STOP "$m"; done
log "metadata does not answer: ${#META[@]} processes"
sleep "$OUTAGE_S"
for m in "${META[@]}"; do kill -CONT "$m"; done
BACK="$(wall_ms)"
log "metadata answers again after $((BACK - CUT)) ms"
wait "$PRODUCER" || fail "the producer failed: $(tail -3 "$WORKDIR/logs/producer.log")"
"$KCAT" -C -b "$KAFKA_BOOTSTRAP" -t "$TOPIC" -p 0 -o beginning -e -f '%o\n' > "$WORKDIR/all" 2> /dev/null
[[ "$(wc -l < "$WORKDIR/all")" -ge "$N" ]] || fail "the log holds $(wc -l < "$WORKDIR/all") records of $N"
LAST="$(tail -1 "$WORKDIR/all")"
for ((i = 0; i < 60; i++)); do
  left=0
  for c in "${ORDER[@]}"; do grep -qE "(^| |Offset:)${LAST}[[:space:]]" "$WORKDIR/$c.out" || left=1; done
  [[ "$left" == 1 ]] || break
  sleep 1
done
NEW_EPOCH="$(lease_field 1,2,3 "d['lease']['fencing_epoch']")"
log "RESULT epoch before $OLD_EPOCH, after $NEW_EPOCH"
[[ "$NEW_EPOCH" != "$OLD_EPOCH" ]] || fail "the range was not given up"
i=0
for c in "${ORDER[@]}"; do
  if kill -0 "${PID[i]}" 2> /dev/null; then echo runs > "$WORKDIR/$c.state"; else echo "HAS ENDED" > "$WORKDIR/$c.state"; fi
  i=$((i + 1))
done
python3 - "$WORKDIR" "$CUT" "$BACK" "$LAST" "${ONLY_COUNT:-0}" "${ORDER[@]}" <<'PY'
import re, sys
w, cut, back, last, only_count = sys.argv[1], *map(int, sys.argv[2:6])
log = set(map(int, open(f"{w}/all")))
bad = False
for c in sys.argv[6:]:
    first = [int(l.split()[0]) for l in open(f"{w}/first-{c}.out", errors="replace") if re.match(r"\d+ r\d", l)]
    # The last commit that was acknowledged to the first member.
    asked = committed = None
    for l in open(f"{w}/logs/first-{c}.err", errors="replace"):
        if m := re.search(r"setting stored offset (\d+) .*for commit", l): asked = int(m[1])
        if re.search(r"OffsetCommit for 1 partition.*returned: Success", l): committed = asked
    lines = [(int(m[1]), int(m[2])) for m in (re.match(r"(\d+) (?:Offset:)?(\d+)\s", l) for l in open(f"{w}/{c}.out", errors="replace")) if m]
    seen = {o for _, o in lines}
    start = min(seen, default=None)
    missing = len({o for o in log if o >= start} - seen) if seen else None
    state = open(f"{w}/{c}.state").read().strip()
    text = open(f"{w}/{c}.out", errors="replace").read() + open(f"{w}/logs/{c}.err", errors="replace").read()
    during = [l for l in text.splitlines() if l[:13].isdigit() and int(l[:13]) > cut]
    count = lambda pattern: sum(bool(re.search(pattern, l, re.I)) for l in during)
    print(f"RESULT {c}: {state}; first offset {start} (acknowledged as committed: {committed}, read by the first member up to {max(first)}), last {max(seen, default=None)} of {last}, missing {missing}, "
          f"read twice {len(lines) - len(seen)}; first record {lines[0][0] - back if lines else None} ms after metadata answered; "
          f"errors 'JoinGroup failed' {count('ERROR.*JoinGroup failed')}, 'Unexpected error in join group response' {count('Unexpected error in join group response')}; "
          f"joins after the cut {count('[(]Re-[)]joining group|join.state.*-> wait-join')}")
    # On from what was committed, not from before it and not from after it, and nothing after it is left out.
    # A commit that was on its way at the stop may have been stored without an answer.
    wrong = state != "runs" or not seen or max(seen) < last or missing or not committed or not committed <= start <= max(first) + 1
    bad |= bool(wrong)
    if wrong:
        print("  its last lines:", *[l[:260] for l in text.splitlines() if "|CGRP" not in l][-5:], sep="\n    ")
sys.exit(bad and not only_count)
PY
log "PASS"
