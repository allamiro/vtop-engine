#!/usr/bin/env bash
# Scenario 40: a stock idempotent producer with several requests in the broker
# at once loses its quorum again and again, and then its leader (#596).
#
# With `kafka.max_in_flight_produce: 5` the gateway hands the requests of one
# connection to the broker without waiting for the one before. When the quorum
# goes away, several requests of one producer fail at once: some are in the
# leader's log, some are in no log yet. The client sends all of them again. What
# it must not see is a request called out of order because of the one before it.
#
# One leader serves the Kafka gateway under a lease, as long as scenario 39's, and
# has two followers (the shape of scenario 09). Not candidates: a candidate does
# not export the group commit counters that step 1 needs. For each client, on a
# fresh cluster:
#   1. ONE idempotent producer streams small batches. The leader's metrics must
#      show that its requests shared a commit group, or that groups of it
#      overlapped. Without that the rest would prove nothing about the key;
#   2. both followers are SIGSTOPped for longer than the leader waits for a
#      quorum (2 s), and resumed, CHAOS_40_STALLS times;
#   3. the leader is SIGKILLed mid-stream and started again at once, inside its
#      lease;
#   4. the same producer finishes: no failed delivery, no fatal error;
#   5. everything reads back once each, in the order it was produced.
#
# The clients are librdkafka (kcat) and, where CHAOS_KAFKA_HOME or
# CHAOS_KAFKA_IMAGE gives a distribution (see 28), the Java producer
# (kafka-verifiable-producer). Both are stock but for acks, idempotence, and a
# small batch with no linger, so that there is more than one request to send.
#
# The result line counts two things from the nodes' logs: sets that were held
# because an earlier one of their producer had failed, and answers that were
# changed from out of order to a retry. The second needs a set that the log
# refuses while the one before it is not known to have failed, which no signal
# sent from here can place. So it is reported, and a run in which it did not
# happen says so; the tests in crates/vtop-kafka place it every time.
set -euo pipefail
export CHAOS_LEASE_DURATION_MS="${CHAOS_LEASE_DURATION_MS:-15000}"
export CHAOS_LEASE_RENEW_MS="${CHAOS_LEASE_RENEW_MS:-5000}"
export CHAOS_LEASE_POLL_MS="${CHAOS_LEASE_POLL_MS:-2000}"
source "$(dirname "${BASH_SOURCE[0]}")/../lib.sh"

export CHAOS_SEGMENT_FORMAT=v2

require_binaries
KCAT="$(command -v kcat || command -v kafkacat || true)"
[[ -n "$KCAT" ]] || fail "scenario 40 needs kcat, librdkafka's client: brew install kcat / apt-get install kafkacat"
transport_plaintext && fail "scenario 40 needs TLS: a leader with a lease cannot run under CHAOS_TRANSPORT=plaintext"
[[ "${CHAOS_GROUP_COMMIT:-}" != "off" ]] || fail "scenario 40 needs group commit: without it the broker takes one request at a time"
init_workdir
BASE_WORKDIR="$WORKDIR"
BASE_SCENARIO="$SCENARIO"

CLIENTS="${CHAOS_40_CLIENTS:-librdkafka jvm}"
MAX_IN_FLIGHT="${CHAOS_40_MAX_IN_FLIGHT:-5}"
RECORDS="${CHAOS_KAFKA_RECORDS:-18000}"
RATE="${CHAOS_KAFKA_RATE:-300}"
STALLS="${CHAOS_40_STALLS:-3}"
STALL_SECONDS="${CHAOS_KAFKA_STALL_SECONDS:-6}"
# Acknowledged before the first fault, and after each one before the next.
ACKS_BETWEEN="${CHAOS_40_ACKS_BETWEEN:-900}"
require_integer_in_range CHAOS_40_MAX_IN_FLIGHT "$MAX_IN_FLIGHT" 2 5
MAX_IN_FLIGHT=$((10#$MAX_IN_FLIGHT))
require_integer_in_range CHAOS_KAFKA_RECORDS "$RECORDS" 1000 10000000
RECORDS=$((10#$RECORDS))
require_integer_in_range CHAOS_KAFKA_RATE "$RATE" 20 100000
RATE=$((10#$RATE))
require_integer_in_range CHAOS_40_STALLS "$STALLS" 1 100
STALLS=$((10#$STALLS))
require_integer_in_range CHAOS_KAFKA_STALL_SECONDS "$STALL_SECONDS" 3 12
require_integer_in_range CHAOS_40_ACKS_BETWEEN "$ACKS_BETWEEN" 1 "$((RECORDS / (STALLS + 2)))"
ACKS_BETWEEN=$((10#$ACKS_BETWEEN))

RUN=()
for client in $CLIENTS; do
  case "$client" in
    librdkafka) RUN+=("$client") ;;
    jvm)
      if [[ -z "${CHAOS_KAFKA_HOME:-}${CHAOS_KAFKA_IMAGE:-}" ]]; then
        log "without the Java producer: neither CHAOS_KAFKA_HOME nor CHAOS_KAFKA_IMAGE is set"
        continue
      fi
      require_command java "Install a JVM, 17 or newer: the Kafka distribution's client tools run on it."
      kafka_distribution "$BASE_WORKDIR" kafka-verifiable-producer kafka-console-consumer
      RUN+=("$client")
      ;;
    *) fail "CHAOS_40_CLIENTS lists '$client': the clients are librdkafka and jvm" ;;
  esac
done
[[ ${#RUN[@]} -gt 0 ]] || fail "CHAOS_40_CLIENTS leaves no client to run"

# The gateway is where the first candidate's would be.
KAFKA_PORT="$(candidate_kafka_port 1)"
KAFKA_BOOTSTRAP="127.0.0.1:$KAFKA_PORT"
METRICS="$(data_metrics_addr 0)"

# bring_up_cluster: sets META_LEADER_ID, EPOCH, FOLLOWERS, LEADER_CFG, LEADER_LOG
# and LEADER_PID.
bring_up_cluster() {
  local node
  start_meta_node 1 2 3 > /dev/null
  start_meta_node 2 1 3 > /dev/null
  start_meta_node 3 1 2 > /dev/null
  meta_admin 1 init --members 1,2,3 > /dev/null
  META_LEADER_ID="$(wait_meta_leader 1 2 3)"
  meta_admin_leader "$META_LEADER_ID" create-topic \
    --name "$TOPIC" --topic-uuid "$TOPIC_UUID" --root-range-uuid "$RANGE_ID" > /dev/null \
    || fail "could not create the topic in metadata"
  for node in "$LEADER_UUID" "$FOLLOWER1_UUID" "$FOLLOWER2_UUID"; do
    meta_admin_leader "$META_LEADER_ID" register-node \
      --node-uuid "$node" --addr "$REGISTER_HOST_PREFIX.1:$REGISTER_PORT" > /dev/null \
      || fail "could not register data node $node"
  done
  # Before the leader, which asks them before it serves (scenario 09).
  FOLLOWERS=("$(start_follower 1 "" "" "$META_LEADER_ID")" "$(start_follower 2 "" "" "$META_LEADER_ID")")
  LEADER_CFG="$WORKDIR/data-leader-pipelined.yaml"
  {
    cat "$(emit_leader_config_with_lease "$META_LEADER_ID")"
    echo "kafka:"
    echo "  listen: \"$KAFKA_BOOTSTRAP\""
    echo "  max_in_flight_produce: $MAX_IN_FLIGHT"
  } | install_config "$LEADER_CFG"
  LEADER_LOG="$WORKDIR/logs/data-leader-pipelined.log"
  LEADER_PID="$(start_node data-leader-pipelined "data_node_ready" data --config "$LEADER_CFG")"
  await_ready "$METRICS" data-leader-pipelined
  EPOCH="$(await_lease_holder "$META_LEADER_ID" "$LEADER_UUID")"
  log "a leader at epoch $EPOCH (pid $LEADER_PID) and two followers (pids ${FOLLOWERS[*]}) up"
}

cluster_addrs() {
  local n
  for n in 1 2 3; do
    echo "$(meta_host "$n"):$(meta_peer_port "$n")"
    echo "$(meta_host "$n"):$(meta_admin_port "$n")"
    meta_metrics_addr "$n"
    replica_addr "$((n - 1))"
    data_metrics_addr "$((n - 1))"
  done
  native_addr
  echo "$KAFKA_BOOTSTRAP"
}

# start_producer <client>: sets PRODUCER, ACKS (its stamped output) and ACKED
# (what a line of an acknowledged record has in it).
start_producer() {
  ACKS="$WORKDIR/logs/producer.log"
  : > "$ACKS"
  if [[ "$1" == librdkafka ]]; then
    ACKED='Message delivered'
    awk -v n="$RECORDS" 'BEGIN {
      srand(40)
      for (i = 1; i <= n; i++) printf "k%06d:v%06d-%08x\n", i, i, int(rand() * 4294967295)
    }' > "$WORKDIR/kafka-input.txt"
    # -E: kcat would end by itself once its only broker is gone (scenario 25).
    "$KCAT" -P -E -b "$KAFKA_BOOTSTRAP" -t "$TOPIC" -p 0 -K: -v -v \
      -X acks=all -X enable.idempotence=true \
      -X linger.ms=0 -X batch.num.messages=3 \
      < <(awk -v pause="$(awk -v rate="$RATE" 'BEGIN { print 15 / rate }')" \
        '{ print; fflush(); if (NR % 15 == 0) system("sleep " pause) }' "$WORKDIR/kafka-input.txt") \
      2> >(stamp_stdin_ms > "$ACKS") &
  else
    ACKED='"name":"producer_send_success"'
    {
      echo "enable.idempotence=true"
      # The tool sends with no retries unless told (see 28).
      echo "retries=2147483647"
      echo "linger.ms=0"
      echo "batch.size=1024"
    } > "$WORKDIR/producer.properties"
    "$KAFKA_HOME/bin/kafka-verifiable-producer.sh" \
      --bootstrap-server "$KAFKA_BOOTSTRAP" --topic "$TOPIC" \
      --max-messages "$RECORDS" --throughput "$RATE" --acks -1 \
      --producer.config "$WORKDIR/producer.properties" \
      > >(stamp_stdin_ms > "$ACKS") 2> "$WORKDIR/logs/jvm-producer.err" &
  fi
  PRODUCER=$!
  echo "$PRODUCER" >> "$WORKDIR/pids"
}

acked_count() { grep -c "$ACKED" "$ACKS" || true; }

producer_said() { tail -q -n 3 "$ACKS" "$WORKDIR/logs/jvm-producer.err" 2> /dev/null || true; }

# await_acks <count> <what>
await_acks() {
  local deadline=$((SECONDS + 2 * PROGRESS_TIMEOUT_SECONDS))
  until [[ "$(acked_count)" -ge "$1" ]]; do
    kill -0 "$PRODUCER" 2>/dev/null \
      || fail "the producer ended with $(acked_count) acknowledgements, $2: $(producer_said)"
    [[ $SECONDS -lt $deadline ]] \
      || fail "the producer has only $(acked_count) of $1 acknowledgements, $2: $(producer_said)"
    sleep 0.1
  done
}

# count_in_logs <pattern>: over both processes the leader was.
count_in_logs() {
  cat "$WORKDIR"/logs/data-leader-pipelined*.log | grep -c "$1" || true
}

read_back_librdkafka() {
  local output="$WORKDIR/kafka-output.txt"
  "$KCAT" -C -b "$KAFKA_BOOTSTRAP" -t "$TOPIC" -p 0 -o beginning -e -c "$RECORDS" \
    -K: -f '%k:%s\n' > "$output" 2>> "$WORKDIR/logs/kcat-consume.log" \
    || fail "consume failed: $(tail -3 "$WORKDIR/logs/kcat-consume.log")"
  cmp -s "$WORKDIR/kafka-input.txt" "$output" \
    || { diff "$WORKDIR/kafka-input.txt" "$output" | head -5 >&2; fail "the records read back are not the ones produced, once each and in order"; }
}

read_back_jvm() {
  local output="$WORKDIR/kafka-output.txt" help option=--property
  help="$("$KAFKA_HOME/bin/kafka-console-consumer.sh" --help 2>&1 || true)"
  [[ "$help" == *--formatter-property* ]] && option=--formatter-property
  "$KAFKA_HOME/bin/kafka-console-consumer.sh" \
    --bootstrap-server "$KAFKA_BOOTSTRAP" --topic "$TOPIC" --partition 0 --offset earliest \
    --max-messages "$RECORDS" --timeout-ms 60000 \
    "$option" print.offset=true "$option" print.value=true \
    > "$output" 2> "$WORKDIR/logs/jvm-consumer.err" \
    || fail "the readback failed: $(tail -3 "$WORKDIR/logs/jvm-consumer.err")"
  # The tool produces the numbers from 0 on. An acknowledgement without an
  # offset (-1) is right for a batch the log only knows that it has.
  python3 -c '
import json, sys
acks, readback, expected = sys.argv[1], sys.argv[2], int(sys.argv[3])
read = {}
values = []
for line in open(readback):
    head, _, value = line.rstrip("\n").partition("\t")
    if not head.startswith("Offset:"):
        sys.exit("unexpected readback line: %r" % line)
    read[int(head[len("Offset:"):])] = value
    values.append(value)
for position in range(max(expected, len(values))):
    want = str(position) if position < expected else None
    got = values[position] if position < len(values) else None
    if want != got:
        sys.exit("record %d read back is %r, and %r was produced" % (position, got, want))
for line in open(acks):
    _, _, rest = line.partition(" ")
    if "\"name\":\"producer_send_success\"" in rest:
        event = json.loads(rest)
        offset, value = int(event["offset"]), str(event["value"])
        if offset >= 0 and read.get(offset) != value:
            sys.exit("%s was acknowledged at offset %d, which holds %r" % (value, offset, read.get(offset)))
' "$ACKS" "$output" "$RECORDS" \
    || fail "what was read back is not what was produced, once each and in order (see $output and $ACKS)"
}

run_client() {
  local client="$1" n shared="" scrape requests="" commits overlapped deadline
  WORKDIR="$BASE_WORKDIR/$client"
  mkdir -p "$WORKDIR/logs"
  : > "$WORKDIR/pids"
  SCENARIO="$BASE_SCENARIO/$client"
  bring_up_cluster
  start_producer "$client"
  log "one idempotent $client producer (pid $PRODUCER) streaming $RECORDS records at $RATE/s, up to $MAX_IN_FLIGHT requests in the broker"
  await_acks "$ACKS_BETWEEN" "before any fault"

  # --- one producer's requests were in the broker together ---------------------
  # Nobody else produces, so one request in a group at a time would give as many
  # groups as requests, and none that overlap.
  deadline=$((SECONDS + PROGRESS_TIMEOUT_SECONDS))
  until [[ -n "$shared" ]]; do
    # One scrape for all three. A request that is under way may be counted
    # before its group is, and there are at most as many of those as the key
    # allows.
    if scrape="$(curl -sf --max-time 5 "http://$METRICS/metrics")" \
      && [[ "$scrape" == *vtop_broker_group_commits_total* ]]; then
      read -r requests commits overlapped <<<"$(awk '
        /^vtop_broker_group_commit_requests_total/ { requests = $NF }
        /^vtop_broker_group_commits_total/ { commits = $NF }
        /^vtop_broker_group_commit_overlapped_total/ { overlapped = $NF }
        END { print requests + 0, commits + 0, overlapped + 0 }' <<<"$scrape")"
    fi
    if [[ -n "$requests" ]] && ((requests > commits + MAX_IN_FLIGHT || overlapped > 0)); then
      shared=yes
    elif [[ $SECONDS -ge $deadline ]] || ! kill -0 "$PRODUCER" 2>/dev/null; then
      [[ -n "$requests" ]] || fail "http://$METRICS/metrics never gave the group commit counters, so nothing is known about the requests"
      fail "the requests of one producer never shared a group or overlapped before the fault: $requests requests in $commits groups, $overlapped overlapped"
    else
      sleep 0.2
    fi
  done
  log "before the fault: $requests requests in $commits groups, $overlapped of them overlapped the one before"

  # --- the quorum goes away, and comes back ------------------------------------
  for ((n = 1; n <= STALLS; n++)); do
    pause_pid "${FOLLOWERS[0]}"
    pause_pid "${FOLLOWERS[1]}"
    sleep "$STALL_SECONDS"
    resume_pid "${FOLLOWERS[0]}"
    resume_pid "${FOLLOWERS[1]}"
    log "stall $n of $STALLS: both followers stopped for $STALL_SECONDS s and resumed, $(acked_count) records acknowledged"
    await_acks "$(($(acked_count) + ACKS_BETWEEN))" "after stall $n"
  done
  # The retries happened, or the stalls were none.
  [[ "$(count_in_logs 'idempotent retry acknowledged with its original offset')" -ge 1 ]] \
    || fail "the leader names no deduplicated retry: the stalls did not reach the producer"

  # --- the leader goes away, and comes back within its lease -------------------
  local epoch kill_ms
  epoch="$(await_lease_holder "$META_LEADER_ID" "$LEADER_UUID")"
  [[ "$epoch" == "$EPOCH" ]] \
    || fail "the lease ran out during the stalls, from epoch $EPOCH to $epoch: this host is too slow for it"
  kill -0 "$PRODUCER" 2>/dev/null \
    || fail "the producer finished before the leader could be killed; give it more with CHAOS_KAFKA_RECORDS"
  kill_ms="$(wall_ms)"
  stop_node_now "$LEADER_PID"
  # The next process writes the same file from its start.
  cp "$LEADER_LOG" "$WORKDIR/logs/data-leader-pipelined-before.log"
  LEADER_PID="$(start_node data-leader-pipelined "data_node_ready" data --config "$LEADER_CFG")"
  log "the leader was SIGKILLed mid-stream and is up again after $(($(wall_ms) - kill_ms)) ms"
  await_ready "$METRICS" "the restarted leader" $((3 * LEASE_DURATION_MS / 1000 + READY_TIMEOUT_SECONDS))
  log "it serves the range again $(($(wall_ms) - kill_ms)) ms after the kill"

  # --- the same producer finishes ----------------------------------------------
  deadline=$((SECONDS + 3 * RECORDS / RATE + 2 * PROGRESS_TIMEOUT_SECONDS))
  while kill -0 "$PRODUCER" 2>/dev/null; do
    [[ $SECONDS -lt $deadline ]] \
      || fail "the producer had not finished $RECORDS records in time, with $(acked_count) acknowledged: $(producer_said)"
    sleep 0.2
  done
  local producer_exit=0
  wait "$PRODUCER" || producer_exit=$?
  # The stamping process outlives the client by the time it takes to drain its
  # pipe.
  for _ in $(seq 1 50); do
    [[ "$(acked_count)" -ge "$RECORDS" ]] && break
    sleep 0.1
  done
  [[ $producer_exit -eq 0 ]] || fail "the producer exited $producer_exit: $(producer_said)"
  ! grep -qiE 'delivery failed|producer_send_error|fatal' "$ACKS" \
    || fail "a delivery failed: $(grep -iE -m 3 'delivery failed|producer_send_error|fatal' "$ACKS")"
  [[ "$(acked_count)" -eq "$RECORDS" ]] || fail "$(acked_count) of $RECORDS records were acknowledged"

  "read_back_$client"
  log "all $RECORDS records read back once each, in the order they were produced"

  local held rewritten
  held="$(count_in_logs 'native produce held: an earlier set of this producer failed')"
  rewritten="$(count_in_logs 'kafka produce told to retry, not that it is out of order')"
  printf 'PIPELINED_STALL client=%s profile=%s max_in_flight_produce=%s records=%s stalls=%s stall_s=%s requests_before=%s groups_before=%s overlapped_before=%s sets_held=%s answers_changed=%s\n' \
    "$client" "$CHAOS_PROFILE" "$MAX_IN_FLIGHT" "$RECORDS" "$STALLS" "$STALL_SECONDS" \
    "$requests" "$commits" "$overlapped" "$held" "$rewritten" | tee -a "$BASE_WORKDIR/stall-results.txt"
  if [[ "$rewritten" -eq 0 ]]; then
    log "no answer had to be changed from out of order to a retry in this run: this scenario did not exercise that"
  else
    log "$rewritten answers were changed from out of order to a retry"
  fi

  local addrs
  mapfile -t addrs < <(cluster_addrs)
  teardown_cluster "$WORKDIR/pids" "${addrs[@]}"
}

: > "$BASE_WORKDIR/stall-results.txt"
for client in "${RUN[@]}"; do
  run_client "$client"
done
WORKDIR="$BASE_WORKDIR"
SCENARIO="$BASE_SCENARIO"
log "PASS"
