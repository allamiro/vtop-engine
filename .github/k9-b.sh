#!/usr/bin/env bash
. "$RUNNER_TEMP/k9-lib.sh"
check defaults-kafka 0 "kafka-control: ok: 0 failovers" $FO --run-id k9-defaults-kafka --rate 1000 --profile defaults --systems kafka --faults kill9_leader,partition_leader --idempotence-off kill9_leader,partition_leader --control-seconds 60 --min-ok 1 --max-attempts 3
rows k9-defaults-kafka
for f in kill9_leader partition_leader; do okrow k9-defaults-kafka kafka $f on; okrow k9-defaults-kafka kafka $f off; done
check defaults-vtop 0 "vtop-control: ok: 0 failovers" $FO --run-id k9-defaults-vtop --rate 1000 --profile defaults --systems vtop --faults kill9_leader,partition_leader --control-seconds 60 --min-ok 1 --max-attempts 3
rows k9-defaults-vtop
for f in kill9_leader partition_leader; do okrow k9-defaults-vtop vtop $f on; done

# The connect bound, live: the moment the leader is cut off, the driver's produce is ended, so it looks the lease up
# while the cut node still holds it and opens a connection to a node whose packets are dropped.
(until rules kc-vtop-ha-vtop >/dev/null; do sleep 0.3; done; sudo pkill -KILL -f 'vtop-node[ ]produce'; echo "produce ended" >"$RUNNER_TEMP/ended") & W=$!
check connect 0 "vtop-partition_leader-1: unavailable" $FO --run-id k9-connect --rate 1000 --profile defaults --systems vtop --faults partition_leader --control-seconds 0 --min-ok 1 --max-attempts 1
kill $W 2>/dev/null; cat "$RUNNER_TEMP/ended"
log=$(find $RES/k9-connect/logs -name driver.log | head -1); cat "$log"
grep -q "exit=124 .*connection setup timed out after 10 s" "$log" && result connect-bound yes "$(grep -c 'timed out after 10 s' "$log") attempts ended at 10 s" || result connect-bound no "never fired"
grep -q "connection setup timeout" $RES/k9-connect/failover.csv && result connect-class yes "named in error_classes" || result connect-class no "not named"

# A cut that drops nothing: an ACCEPT stands before it in both chains of every node.
(while sleep 0.5; do for n in 1 2 3; do p=$(docker inspect -f '{{.State.Pid}}' kc-kafka-kafka-$n-1 2>/dev/null) || continue; [ "$p" -gt 0 ] || continue
  sudo nsenter --target "$p" --net sh -c 'iptables -C INPUT -j ACCEPT || { iptables -I INPUT 1 -j ACCEPT; iptables -I OUTPUT 1 -j ACCEPT; }' 2>/dev/null; done; done) & U=$!
check no-cut 1 "the INPUT and OUTPUT rule dropped no packet" $FO --run-id k9-nocut --rate 1000 --systems kafka --faults partition_leader --control-seconds 0 --min-ok 1 --max-attempts 1
kill $U

# SIGTERM while a node is cut off.
$FO --run-id k9-term --rate 1000 --systems vtop --faults partition_leader --control-seconds 0 --min-ok 1 --max-attempts 1 >"$RUNNER_TEMP/term.log" 2>&1 & P=$!
for _ in $(seq 1200); do rules kc-vtop-ha-vtop >/dev/null && break; sleep 0.3; done
docker exec kc-vtop-ha-vtop-1-1 cat /proc/net/if_inet6; echo "(above: the node's IPv6 addresses; only lo is wanted)"
kill -TERM $P; wait $P; rc=$?
left=$(docker ps -q --filter name=kc- | wc -l); state=$(python3 -c "import json; print(json.load(open('$RES/k9-term/environment.json'))['run_state'])")
[ "$rc $left $state" = "143 0 interrupted" ] && result sigterm yes "exit 143, no container left, interrupted" || { tail -20 "$RUNNER_TEMP/term.log"; result sigterm no "exit=$rc left=$left state=$state"; }

# A rate VTOP cannot carry on this path: one record a batch, 1.4 times what one batch in flight commits.
rate=$(python3 -c "import json; m = json.load(open('$RES/k9-defaults-vtop/environment.json'))['matrix']['load_step']['measured']['vtop']; print(int(1400 / m['ms_per_ack']))")
check unsustained 1 "rate not sustained: acknowledged [0-9,]+/s of [0-9,]+/s offered" $FO --run-id k9-unsustained --rate "$rate" --vtop-batch 1 --systems vtop --faults kill9_leader --control-seconds 60 --min-ok 1 --max-attempts 1
rows k9-unsustained
exit $BAD
