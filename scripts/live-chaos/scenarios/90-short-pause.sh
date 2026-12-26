#!/usr/bin/env bash
# Metadata does not answer the leader until its deadline has passed, and answers
# again before the lease ends: the leader pauses and goes on at the same epoch.
# CUT=leader (default): the leader alone is cut off, each candidate asks metadata
# through a process of its own. CUT=all: metadata itself stops, for every node.
# ONLY_COUNT=1: the same without the change, where nobody pauses. No bounds.
#
# What a client may see. CUT=leader: the followers read the lease all the time and
# take writes, so nothing is silent for much longer than the leader's own pause.
# CUT=all: a follower that cannot read the lease takes no writes from its leader
# (suspend, in the run loop of lease_agent.rs), so no write has a majority from
# the first failed read on. That is as long as metadata is away, and it has to
# end within seconds after metadata answers: the followers read again after 2 s
# at the most. Each group has to read everything in the end.
# Real clients through it: librdkafka (kcat) and the Java client, each with and
# without idempotence, and a consumer group of each.
# The Java group has a session longer than metadata is away. kcat's has the
# shortest one: its member lapses in that time, joins again, and has to wait for
# its committed offsets until metadata answers. So it is silent for longer than the
# leader pauses, and is judged from the moment metadata answers.
set -euo pipefail
# Refused from 54 s, over for others from 60 s.
export CHAOS_LEASE_ADMIN_PEERS=1 CHAOS_LEASE_DURATION_MS=60000 CHAOS_LEASE_RENEW_MS=20000 CHAOS_LEASE_POLL_MS=2000
source "$(dirname "${BASH_SOURCE[0]}")/../lib.sh"
export CHAOS_SEGMENT_FORMAT=v2
require_binaries
KCAT="$(command -v kcat || command -v kafkacat)"
init_workdir
CUT="${CUT:-leader}"
# `n` is the candidate, a local of emit_candidate_config, which calls this.
eval "orig_$(declare -f emit_lease_yaml)"
emit_lease_yaml() { orig_emit_lease_yaml "$@" | sed -E "s/:920([123])\"/:93${n}\1\"/"; }
RELAYS=("")
for c in 1 2 3; do
  python3 "$SCRIPT_DIR/relay.py" "93${c}1:9201" "93${c}2:9202" "93${c}3:9203" > "$WORKDIR/logs/relay-$c.log" 2>&1 &
  RELAYS[c]=$!; echo "$!" >> "$WORKDIR/pids"
done
kafka_distribution "$WORKDIR" kafka-verifiable-producer kafka-verifiable-consumer
bring_up_kafka_candidates
OLD_EPOCH="$EPOCH"; METRICS="$(data_metrics_addr "$((WINNER + 10))")"
N="${RECORDS:-12000}" SESSION_MS="${SESSION_MS:-90000}" KCAT_SESSION_MS="${KCAT_SESSION_MS:-6000}"
input() { awk -v n="$N" -v p="$1" 'BEGIN { for (i = 1; i <= n; i++) { printf "%s.%d\n", p, i; if (i % 10 == 0) { fflush(); system("sleep 0.1") } } }'; }
kc() { input "$1" | "$KCAT" -P -b "$KAFKA_BOOTSTRAP" -t "$TOPIC" -p 0 -v -v -X acks=all -X enable.idempotence="$2" 2> >(stamp_stdin_ms > "$WORKDIR/$1.acks"); }
jp() {
  printf 'enable.idempotence=%s\nretries=2147483647\n' "$2" > "$WORKDIR/$1.properties"
  "$KAFKA_HOME/bin/kafka-verifiable-producer.sh" --bootstrap-server "$KAFKA_BOOTSTRAP" --topic "$TOPIC" --max-messages "$N" \
    --throughput 100 --acks -1 --value-prefix "$1" --producer.config "$WORKDIR/$1.properties" 2> "$WORKDIR/logs/$1.err" | stamp_stdin_ms > "$WORKDIR/$1.acks"
}
kc 1 true & P1=$!; kc 2 false & P2=$!; jp 3 true & P3=$!; jp 4 false & P4=$!
"$KCAT" -G lib-group -b "$KAFKA_BOOTSTRAP" -u -X auto.offset.reset=earliest -X session.timeout.ms="$KCAT_SESSION_MS" -X heartbeat.interval.ms=2000 \
  -d cgrp,topic,fetch -f '%o:%s\n' "$TOPIC" > >(stamp_stdin_ms > "$WORKDIR/c1") 2> >(stamp_stdin_ms > "$WORKDIR/c1.log") & C1=$!
echo "$C1" >> "$WORKDIR/pids"
"$KAFKA_HOME/bin/kafka-verifiable-consumer.sh" --bootstrap-server "$KAFKA_BOOTSTRAP" --topic "$TOPIC" --group-id jvm-group \
  --session-timeout "$SESSION_MS" --enable-autocommit --reset-policy earliest 2> "$WORKDIR/logs/c2.err" > >(stamp_stdin_ms > "$WORKDIR/c2") & C2=$!
echo "$C2" >> "$WORKDIR/pids"
sleep 20
EXPIRES="$(lease_field 1,2,3 "d['lease']['expires_at_ms']")"
if [[ "$CUT" == all ]]; then mapfile -t STOPPED < <(pgrep -f "vtop-node meta "); else STOPPED=("${RELAYS[$WINNER]}"); fi
STOP_MS="$(wall_ms)"
for m in "${STOPPED[@]}"; do kill -STOP "$m"; done
log "cut off: $CUT, ${#STOPPED[@]} processes; the lease runs for $((EXPIRES - STOP_MS)) ms"
refused() { curl -s "http://$METRICS/metrics" | grep -E "past_lease_deadline_total\{|kafka_requests_refused_total\{.*not_leader" | sed "s/^/  $1: /" || true; }
refused "at the cut"
fetches_refused() { metric_value "$METRICS" 'vtop_kafka_requests_refused_total.api="fetch",reason="not_leader".' || echo 0; }
FETCHES="$(fetches_refused)"
PAUSE_MS=0 ON_MS=0 CONTINUED=0 CONT_MS=0
until [[ "$CONTINUED" == 1 && ( "$ON_MS" != 0 || "$PAUSE_MS" == 0 ) ]]; do
  now="$(wall_ms)"; active="$(metric_value "$METRICS" vtop_broker_lease_active || echo unknown)"
  if [[ "$active" == 0 && "$PAUSE_MS" == 0 ]]; then PAUSE_MS="$now"; refused "the pause begins"; curl -s "http://$METRICS/readyz"; echo; fi
  if [[ "$active" == 1 && "$PAUSE_MS" != 0 && "$ON_MS" == 0 ]]; then ON_MS="$now"; refused "the pause ends"; FETCHES=$(($(fetches_refused) - FETCHES)); fi
  if [[ "$CONTINUED" == 0 && "$now" -ge $((EXPIRES - 3500)) ]]; then
    for m in "${STOPPED[@]}"; do kill -CONT "$m"; done; CONTINUED=1; CONT_MS="$(wall_ms)"; log "metadata answers again"
  fi
  [[ "$now" -lt $((EXPIRES + 20000)) ]] || { tail -20 "$(candidate_log "$WINNER")"; fail "the leader did not go on"; }
  sleep 0.1
done
[[ "$PAUSE_MS" != 0 || -n "${ONLY_COUNT:-}" ]] || fail "the leader never paused"
if [[ "$PAUSE_MS" == 0 ]]; then PAUSE_MS=$((EXPIRES - 6000)); ON_MS="$(wall_ms)"; log "RESULT the leader did not pause"
else
  log "RESULT the leader refused for $((ON_MS - PAUSE_MS)) ms, $((PAUSE_MS - STOP_MS)) ms after the cut, and $FETCHES fetches"
  # Two consumers that wait up to 500 ms for each answer, not thousands a second.
  [[ "$FETCHES" -le 200 ]] || LATE=1
fi
for p in "$P1" "$P2" "$P3" "$P4"; do wait "$p" || fail "a producer failed: $(tail -2 "$WORKDIR"/logs/*.err)"; done
sleep 8
NOW_EPOCH="$(lease_field 1,2,3 "d['lease']['fencing_epoch']")"
log "RESULT epoch before $OLD_EPOCH, after $NOW_EPOCH"
refused "at the end"
kill -0 "$C1" && log "kcat's consumer runs" || log "RESULT kcat's consumer has ended"
"$KCAT" -C -b "$KAFKA_BOOTSTRAP" -t "$TOPIC" -p 0 -o beginning -e -f '%o %s\n' > "$WORKDIR/read" 2> /dev/null
LAST="$(tail -1 "$WORKDIR/read" | cut -d' ' -f1)"
# Whether a consumer that fell silent reads on at all, and when.
caught_up() { if [[ "$1" == kcat ]]; then grep -q " $LAST:" "$WORKDIR/c1"; else grep -q "\"maxOffset\":$LAST[,}]" "$WORKDIR/c2"; fi; }
for who in kcat java; do
  for ((i = 0; i < 240; i++)); do if caught_up "$who"; then break; fi; sleep 1; done
  if caught_up "$who"; then log "RESULT the $who group read everything, up to offset $LAST"
  else log "RESULT the $who group did NOT read on to offset $LAST, $(($(wall_ms) - CONT_MS)) ms after metadata answered"; [[ -n "${ONLY_COUNT:-}" ]] || LATE=1; fi
done
python3 - "$WORKDIR" "$N" "$PAUSE_MS" "$ON_MS" "$OLD_EPOCH" "$NOW_EPOCH" "$STOP_MS" "$CONT_MS" "$CUT" "${ONLY_COUNT:-0}" <<'PY'
import collections, re, sys
w, n, pause, on, before, after, stop, cont = sys.argv[1], *map(int, sys.argv[2:9])
cut, only_count = sys.argv[9], sys.argv[10] == "1"
read = collections.Counter(l.split(" ", 1)[1].strip() for l in open(f"{w}/read"))
bad = before != after
late = []
def gap(times, who, waits=False):
    # The longest silence that ends after the cut, when it began and ended, and
    # how long it still lasted once metadata answered.
    pairs = [(b - a, a, b) for a, b in zip(times, times[1:]) if b > stop]
    if not pairs: late.append(who); return f"nothing after the cut, the last at {times[-1] - stop if times else None}"
    longest, a, b = max(pairs)
    if waits:
        if b > max(on, cont) + 10000: late.append(who)
    elif cut == "leader" and longest > (on - pause) + 3000: late.append(who)
    elif cut == "all" and b > max(on, cont) + 5000: late.append(who)
    return f"{longest} ms (from {a - stop} to {b - stop} after the cut, {b - cont} after metadata answered)"
print(f"metadata answered again {cont - stop} ms after the cut")
print(f"after the cut: the pause at {pause - stop} ms, its end at {on - stop} ms")
for p, who, once in (("1","kcat idempotent",1),("2","kcat not idempotent",0),("3","java idempotent",1),("4","java not idempotent",0)):
    text = open(f"{w}/{p}.acks").read().splitlines()
    acks = [int(l.split()[0]) for l in text if "Message delivered" in l or "producer_send_success" in l]
    failed = sum("Delivery failed" in l or "producer_send_error" in l or "fatal" in l.lower() for l in text)
    mine = {f"{p}.{i}" for i in range(0, n + 1)} & set(read)
    twice = sum(read[v] > 1 for v in mine)
    print(f"RESULT {who}: acknowledged {len(acks)} of {n}, failed {failed}, in the log {len(mine)}, twice {twice}, longest silence {gap(acks, who)}")
    bad |= failed > 0 or len(acks) != n or len(mine) != n or (once and twice > 0)
text = open(f"{w}/c1.log").read()
joins = re.findall(r"^(\d+) .*(?:Assignment for|Partition assignment for|rebalance|revoke).*$", text, re.I | re.M)
print("kcat group lines near the pause:")
for l in text.splitlines():
    s = l.split(" ", 1)
    if s[0].isdigit() and pause - 3000 <= int(s[0]) <= on + 15000 and re.search("join-state|rebalanc|assign|heartbeat.*(fail|err)|coord", l, re.I): print("  ", int(s[0]) - pause, s[1][:200])
def times(f): return [int(l.split()[0]) for l in open(f) if l.split() and l.split()[0].isdigit()]
print("kcat consumer, its last lines:", *text.splitlines()[-5:], sep="\n   ")
print(f"RESULT kcat group: longest silence {gap(times(w + '/c1'), 'kcat group', waits=True)}")
events = [l for l in open(f"{w}/c2")]
got = [l for l in events if '"partitions_assigned"' in l or '"partitions_revoked"' in l]
print(f"RESULT java group: assignments and revocations: {len(got)}; longest silence {gap([int(l.split()[0]) for l in events if 'records_consumed' in l], 'java group')}")
for l in got: print("  ", int(l.split()[0]) - pause, l.split(" ", 1)[1][:200].strip())
print(f"RESULT silent for too long: {late or None}")
sys.exit(not only_count and bool(bad or late))
PY
for n in 1 2 3; do grep -hE "kafka (JoinGroup|group)|expired|rebalanc" "$(candidate_log "$n")" | tail -8 || true; done
[[ "${LATE:-0}" == 0 ]] || fail "a group did not read on, or too many fetches were refused"
log "PASS"
