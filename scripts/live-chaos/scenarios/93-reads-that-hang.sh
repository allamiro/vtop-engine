#!/usr/bin/env bash
# The log's reads do not come back for HANG_S seconds, on every node: a shim holds
# read() on the files of the log. Three consumers have to read on afterwards, with
# every record. Before that, 12 s without a new record: one of the consumers waits
# longer in one fetch than the gateway's ceiling of 5 s.
# JVM_METADATA_AGE: metadata.max.age.ms of the Java clients (default: their own, 5 min).
# ONLY_COUNT=1: print what happens, no bounds (for the code without the change).
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/../lib.sh"
export CHAOS_SEGMENT_FORMAT=v2
require_binaries
KCAT="$(command -v kcat || command -v kafkacat)"
init_workdir
prepare_shim_dir
cat > "$WORKDIR/hang.c" <<'C'
#define _GNU_SOURCE
#include <dlfcn.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
static int of_the_log(int fd) {
    char link[64], path[4096];
    snprintf(link, sizeof link, "/proc/self/fd/%d", fd);
    ssize_t n = readlink(link, path, sizeof path - 1);
    if (n < 8) return 0;
    path[n] = 0;
    return !strcmp(path + n - 7, ".active") || !strcmp(path + n - 8, ".segment");
}
ssize_t read(int fd, void *to, size_t len) {
    static ssize_t (*real)(int, void *, size_t);
    if (!real) real = (ssize_t (*)(int, void *, size_t))dlsym(RTLD_NEXT, "read");
    const char *trigger = getenv("HANG_WHILE");
    if (trigger && !access(trigger, F_OK) && of_the_log(fd))
        while (!access(trigger, F_OK)) usleep(50000);
    return real(fd, to, len);
}
C
cc -shared -fPIC -O2 -o "$SHIM_DIR/hang.so" "$WORKDIR/hang.c" -ldl
printf '#!/bin/sh\nLD_PRELOAD=%s HANG_WHILE=%s exec %s "$@"\n' "$SHIM_DIR/hang.so" "$WORKDIR/hang" "$VTOP_NODE" > "$WORKDIR/vtop-node"
chmod +x "$WORKDIR/vtop-node"
VTOP_NODE="$WORKDIR/vtop-node"
bring_up_kafka_candidates
OLD_EPOCH="$EPOCH"
N="${RECORDS:-6000}" HANG_S="${HANG_S:-25}"
TAG="s93-$$"
chaos_extra_cleanup() { rm -f "$WORKDIR/hang"; docker rm -f $(docker ps -aq --filter "name=$TAG") > /dev/null 2>&1 || true; }
produce() { # <from> <to>
  awk -v a="$1" -v n="$2" 'BEGIN { for (i = a; i <= n; i++) { printf "r%d\n", i; if (i % 10 == 0) { fflush(); system("sleep 0.1") } } }' \
    | "$KCAT" -P -b "$KAFKA_BOOTSTRAP" -t "$TOPIC" -p 0 -X acks=all -X enable.idempotence=true 2>> "$WORKDIR/logs/producer.log"
}
cat > "$WORKDIR/log4j2.yaml" <<'Y'
Configuration:
  Appenders:
    Console:
      name: E
      target: SYSTEM_ERR
      PatternLayout: { pattern: "[%d] %p %m (%c{1})%n" }
  Loggers:
    Root: { level: INFO, AppenderRef: [{ ref: E }] }
    Logger:
      - { name: org.apache.kafka.clients.Metadata, level: DEBUG }
      - { name: org.apache.kafka.clients.consumer.internals.ConsumerCoordinator, level: DEBUG }
      - { name: org.apache.kafka.clients.consumer.internals.AbstractPartitionAssignor, level: DEBUG }
Y
cat > "$WORKDIR/log4j.properties" <<'P'
log4j.rootLogger=INFO, E
log4j.appender.E=org.apache.log4j.ConsoleAppender
log4j.appender.E.target=System.err
log4j.appender.E.layout=org.apache.log4j.PatternLayout
log4j.appender.E.layout.ConversionPattern=[%d] %p %m (%c{1})%n
log4j.logger.org.apache.kafka.clients.Metadata=DEBUG
log4j.logger.org.apache.kafka.clients.consumer.internals.ConsumerCoordinator=DEBUG
log4j.logger.org.apache.kafka.clients.consumer.internals.AbstractPartitionAssignor=DEBUG
P
chmod a+r "$WORKDIR"/log4j*
declare -A LOG4J=([jvm]="$WORKDIR/log4j2.yaml:/opt/log4j2.yaml:ro" [jvm-old]="$WORKDIR/log4j.properties:/opt/log4j.properties:ro")
declare -A LOGOPT=([jvm]=-Dlog4j2.configurationFile=/opt/log4j2.yaml [jvm-old]=-Dlog4j.configuration=file:/opt/log4j.properties)
declare -A IMAGE=([jvm]="$CHAOS_KAFKA_IMAGE" [jvm-old]=apache/kafka:3.7.0)
ORDER=(lib jvm jvm-old) PID=()
for c in "${ORDER[@]}"; do
  if [[ "$c" == lib ]]; then
    run=("$KCAT" -G "g-$c" -b "$KAFKA_BOOTSTRAP" -u -X auto.offset.reset=earliest -f '%o %s\n' "$TOPIC")
  else
    docker pull -q "${IMAGE[$c]}" > /dev/null
    run=(docker run --name "$TAG-$c" --network host -v "${LOG4J[$c]}" -e KAFKA_LOG4J_OPTS="${LOGOPT[$c]}"
      --entrypoint /opt/kafka/bin/kafka-console-consumer.sh "${IMAGE[$c]}"
      --group "g-$c" --bootstrap-server "$KAFKA_BOOTSTRAP" --topic "$TOPIC" --property print.offset=true --consumer-property auto.offset.reset=earliest)
    [[ -z "${JVM_METADATA_AGE:-}" ]] || run+=(--consumer-property "metadata.max.age.ms=$JVM_METADATA_AGE")
    [[ "$c" != jvm-old ]] || run+=(--consumer-property fetch.max.wait.ms=10000)
  fi
  "${run[@]}" > >(stamp_stdin_ms > "$WORKDIR/$c.out") 2> >(stamp_stdin_ms > "$WORKDIR/logs/$c.err") &
  PID[${#PID[@]}]=$!; echo "$!" >> "$WORKDIR/pids"
done
states() { local i=0 c; for c in "${ORDER[@]}"; do if kill -0 "${PID[i]}" 2> /dev/null; then echo runs; else echo "HAS ENDED"; fi > "$WORKDIR/$c.$1"; i=$((i + 1)); done; }
produce 1 $((N / 2)) || fail "the producer failed: $(tail -3 "$WORKDIR/logs/producer.log")"
for c in "${ORDER[@]}"; do
  for ((i = 0; i < 60; i++)); do [[ ! -s "$WORKDIR/$c.out" ]] || break; sleep 1; done
  [[ -s "$WORKDIR/$c.out" ]] || { tail -20 "$WORKDIR/logs/$c.err"; fail "$c reads nothing"; }
done
sleep 12
states idle
produce $((N / 2 + 1)) "$N" & PRODUCER=$!
sleep 5
CUT="$(wall_ms)"
touch "$WORKDIR/hang"
log "reads of the log hang"
sleep "$HANG_S"
rm -f "$WORKDIR/hang"
BACK="$(wall_ms)"
log "reads work again after $((BACK - CUT)) ms"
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
states end
log "RESULT epoch before $OLD_EPOCH, after $(lease_field 1,2,3 "d['lease']['fencing_epoch']")"
for n in 1 2 3; do curl -s "http://$(data_metrics_addr $((n + 10)))/metrics"; done | grep -E '^vtop_kafka_requests_refused_total.*"fetch"' > "$WORKDIR/refused" || true
sed 's/^/RESULT /' "$WORKDIR/refused"
grep -h "kafka fetch refused" "$WORKDIR"/logs/*candidate*.log | head -4 || true
python3 - "$WORKDIR" "$BACK" "$LAST" "${ONLY_COUNT:-0}" "${ORDER[@]}" <<'PY'
import re, sys
w, back, last, only_count = sys.argv[1], *map(int, sys.argv[2:5])
counted = sum(float(l.split()[-1]) for l in open(f"{w}/refused") if "not_read" in l)
bad = counted < 1
for c in sys.argv[5:]:
    seen, lines = [], []
    for l in open(f"{w}/{c}.out"):
        m = re.match(r"(\d+) (?:Offset:)?(\d+)\s", l)
        if m: lines.append(int(m[1])); seen.append(int(m[2]))
    missing = len(set(map(int, open(f"{w}/all"))) - set(seen))
    after = [t for t in lines if t > back]
    idle, end = (open(f"{w}/{c}.{x}").read().strip() for x in ("idle", "end"))
    print(f"RESULT {c}: after 12 s without a record it {idle}, at the end it {end}; read up to {max(seen)} of {last}, missing {missing}, "
          f"read twice {len(seen) - len(set(seen))}; first record {after[0] - back if after else None} ms after the reads worked again")
    wrong = "runs" != idle or "runs" != end or missing
    bad |= bool(wrong)
    if wrong:
        print("  its last lines:", *open(f"{w}/logs/{c}.err").read().splitlines()[-8:], sep="\n    ")
print(f"RESULT fetches answered with not_read: {counted:.0f}")
sys.exit(bool(bad) and not only_count)
PY
log "PASS"
