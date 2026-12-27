#!/usr/bin/env bash
# Scenario 39: a leader is killed and started again at once, while its own
# lease still runs.
#
# What a process manager does after a crash: kill -9, then a start on the same
# disk within a second or two. Metadata still names the node as the holder, and
# keeps one promotion for an epoch, so the node cannot lead under its old epoch
# again. Nobody else can take the range while that lease runs.
#
# Three candidates serve the Kafka gateway (as scenario 27), with the lease a
# deployment has by default: 15 s long, renewed every 5 s, polled every 2 s. ONE
# idempotent librdkafka producer streams through the kill. The leader has held
# its epoch for longer than one lease when it is killed.
#
# What it proves:
#   1. a leader is back before the old lease can have run out. That lease was
#      renewed at most one renewal interval before the kill, so it runs for at
#      least the lease less that interval after it. A leader sooner than that
#      did not wait for it (CHAOS_RESTART_LIMIT_MS);
#   2. nobody leads under the old epoch after the kill. The leader has a newer
#      one;
#   3. the same client finishes the stream with no failed delivery, and every
#      record it was acknowledged for reads back byte-exact, in order, once;
#   4. who led was recorded, and the checker finds one holder and one acting
#      leader for each epoch.
#
# CHAOS_39_UNLOCKED=1 makes the lock of the data directory impossible for the
# restarted node. A process that was paused could still be there then, so 1. is
# turned round: nobody leads before the old lease can have run out, and the log of
# the node says why.
#
# The result line has the times and the number of epochs that were taken. To
# measure a build that waits for the old lease, set CHAOS_RESTART_LIMIT_MS above
# two leases.
export CHAOS_LEASE_DURATION_MS="${CHAOS_LEASE_DURATION_MS:-15000}"
export CHAOS_LEASE_RENEW_MS="${CHAOS_LEASE_RENEW_MS:-5000}"
export CHAOS_LEASE_POLL_MS="${CHAOS_LEASE_POLL_MS:-2000}"
source "$(dirname "${BASH_SOURCE[0]}")/../lib.sh"

export CHAOS_SEGMENT_FORMAT=v2

require_binaries
KCAT="$(command -v kcat || command -v kafkacat || true)"
[[ -n "$KCAT" ]] || fail "scenario 39 needs kcat, librdkafka's client: brew install kcat / apt-get install kafkacat"
transport_plaintext && fail "scenario 39 needs TLS: candidates cannot run under CHAOS_TRANSPORT=plaintext"
[[ "$KAFKA_SHAPE" == "split" ]] || fail "scenario 39 restarts a candidate's process alone: CHAOS_KAFKA_SHAPE must be split"
init_workdir

RECORDS="${CHAOS_KAFKA_RECORDS:-4000}"
KILL_AFTER_ACKS="${CHAOS_KAFKA_KILL_AFTER_ACKS:-800}"
# An old lease runs for at least this long after the kill.
LEFT_MS=$((LEASE_DURATION_MS - LEASE_RENEW_MS))
UNLOCKED="${CHAOS_39_UNLOCKED:-0}"
require_integer_in_range CHAOS_39_UNLOCKED "$UNLOCKED" 0 1
LIMIT_MS="${CHAOS_RESTART_LIMIT_MS:-$((LEFT_MS + UNLOCKED * LEASE_DURATION_MS))}"
require_integer_in_range CHAOS_KAFKA_RECORDS "$RECORDS" 1000 10000000
RECORDS=$((10#$RECORDS))
require_integer_in_range CHAOS_KAFKA_KILL_AFTER_ACKS "$KILL_AFTER_ACKS" 1 "$((RECORDS / 2))"
KILL_AFTER_ACKS=$((10#$KILL_AFTER_ACKS))
require_integer_in_range CHAOS_RESTART_LIMIT_MS "$LIMIT_MS" 1 3600000
LIMIT_MS=$((10#$LIMIT_MS))

bring_up_kafka_candidates
CONTROL_NODES=()
for n in 1 2 3; do
  read -r uuid _ <<<"$(candidate_identity "$n")"
  CONTROL_NODES+=("candidate-$n=$(data_metrics_addr $((n + 10)))=$uuid")
done
control_history_start 1 2 3 -- "${CONTROL_NODES[@]}"

# --- the leader holds its epoch for longer than one lease --------------------
HELD_SECONDS=$(((LEASE_DURATION_MS + 2 * LEASE_RENEW_MS + 999) / 1000))
log "candidate $WINNER holds epoch $EPOCH; waiting $HELD_SECONDS s, so that its grant is older than one lease"
sleep "$HELD_SECONDS"

INPUT="$WORKDIR/kafka-input.txt"
awk -v n="$RECORDS" 'BEGIN {
  srand(39)
  for (i = 1; i <= n; i++) printf "k%06d:v%06d-%08x\n", i, i, int(rand() * 4294967295)
}' > "$INPUT"
# One line per acknowledged record on stderr, stamped as it arrives; a hundred
# records a second. Stock settings but for acks and idempotence (scenario 27).
ACKS="$WORKDIR/logs/kcat-produce.log"
: > "$ACKS"
"$KCAT" -P -b "$KAFKA_BOOTSTRAP" -t "$TOPIC" -p 0 -K: -v -v \
  -X acks=all -X enable.idempotence=true \
  < <(awk '{ print; fflush(); if (NR % 10 == 0) system("sleep 0.1") }' "$INPUT") \
  2> >(stamp_stdin_ms > "$ACKS") &
PRODUCER=$!
echo "$PRODUCER" >> "$WORKDIR/pids"
acked_count() { grep -c 'Message delivered' "$ACKS" || true; }
deadline=$((SECONDS + PROGRESS_TIMEOUT_SECONDS))
until [[ "$(acked_count)" -ge "$KILL_AFTER_ACKS" ]]; do
  kill -0 "$PRODUCER" 2>/dev/null \
    || fail "the producer ended before $KILL_AFTER_ACKS acknowledgements: $(tail -3 "$ACKS")"
  [[ $SECONDS -lt $deadline ]] \
    || fail "the producer reached only $(acked_count) acknowledgements in ${PROGRESS_TIMEOUT_SECONDS}s: $(tail -3 "$ACKS")"
  sleep 0.1
done
# The same grant as at the start, or it could be a young one.
read -r HOLDER_NOW EPOCH_NOW <<<"$(await_any_lease_holder "$META_LEADER_ID")"
[[ "$HOLDER_NOW $EPOCH_NOW" == "$HOLDER $EPOCH" ]] \
  || fail "the range changed hands before the kill, from epoch $EPOCH to $EPOCH_NOW: this host is too slow for the lease"

# --- kill the leader and start it again --------------------------------------
KILL_MS="$(wall_ms)"
stop_node_now "${CAND_PIDS[$WINNER]}"
# The next process writes the same file from its start.
cp "$(candidate_log "$WINNER")" "$WORKDIR/logs/data-candidate-$WINNER-before.log"
if [[ "$UNLOCKED" == 1 ]]; then
  # A link to a place that is not there, so the lock file cannot be opened.
  ln -sfn none/file "$WORKDIR/data-candidate-$WINNER/data.lock"
fi
# Not start_candidate: that also waits until /readyz says yes.
CAND_PIDS[WINNER]="$(start_node "data-candidate-$WINNER" "data_node_ready" data \
  --config "$(emit_candidate_config "$WINNER" "$META_LEADER_ID")")"
DOWN_MS=$(($(wall_ms) - KILL_MS))
log "candidate $WINNER (the leader) SIGKILLed mid-stream and up again after $DOWN_MS ms"

# Whoever leads first. The log of the restarted node has only its new process.
NEW_LEADER="" NEW_EPOCH=""
deadline=$((SECONDS + (2 * LEASE_DURATION_MS + LIMIT_MS) / 1000 + ELECTION_TIMEOUT_SECONDS))
until [[ -n "$NEW_LEADER" ]]; do
  for n in 1 2 3; do
    line="$(grep 'data_node_role_changed role=leader' "$(candidate_log "$n")" | tail -1)" || continue
    [[ "$line" =~ epoch=([0-9]+) ]] || continue
    if [[ "$n" == "$WINNER" || "${BASH_REMATCH[1]}" -gt "$EPOCH" ]]; then
      NEW_LEADER="$n" NEW_EPOCH="${BASH_REMATCH[1]}"
      LED_MS=$(($(wall_ms) - KILL_MS))
      break
    fi
  done
  [[ -n "$NEW_LEADER" || $SECONDS -lt $deadline ]] \
    || fail "nobody led $(($(wall_ms) - KILL_MS)) ms after the kill: $(last_lines_of "$WINNER")"
  sleep 0.1
done
[[ "$NEW_EPOCH" -gt "$EPOCH" ]] \
  || fail "candidate $NEW_LEADER leads under epoch $NEW_EPOCH after its restart, and it led under $EPOCH before"
LED_BY=another_node
[[ "$NEW_LEADER" == "$WINNER" ]] && LED_BY=same_node
log "candidate $NEW_LEADER leads at epoch $NEW_EPOCH, $LED_MS ms after the kill"

# --- the same client finishes the stream -------------------------------------
finish_deadline=$((SECONDS + RECORDS * 3 / 100 + 2 * PROGRESS_TIMEOUT_SECONDS))
while kill -0 "$PRODUCER" 2>/dev/null; do
  [[ $SECONDS -lt $finish_deadline ]] \
    || fail "the producer had not finished $RECORDS records in time, with $(acked_count) acknowledged: $(tail -3 "$ACKS")"
  sleep 0.2
done
PRODUCER_EXIT=0
wait "$PRODUCER" || PRODUCER_EXIT=$?
# The stamping process outlives kcat by the time it takes to drain its pipe.
for _ in $(seq 1 50); do
  [[ "$(acked_count)" -ge "$RECORDS" ]] && break
  sleep 0.1
done
[[ $PRODUCER_EXIT -eq 0 ]] || fail "the producer exited $PRODUCER_EXIT: $(tail -3 "$ACKS")"
! grep -q 'Delivery failed' "$ACKS" \
  || fail "a delivery failed across the restart: $(grep -m 3 'Delivery failed' "$ACKS")"
[[ "$(acked_count)" -eq "$RECORDS" ]] || fail "$(acked_count) of $RECORDS records were acknowledged"

read -r FIRST_ACK_MS RESUME_MS GAP_MS < <(ack_outage_report "$ACKS" "$KILL_MS" 'Message delivered')
printf 'LEADER_RESTART client=librdkafka unlocked=%s shape=%s profile=%s lease_ms=%s renew_ms=%s poll_ms=%s down_ms=%s kill_to_leader_ms=%s kill_to_first_ack_ms=%s kill_to_resume_ms=%s longest_silence_ms=%s epochs_taken=%s led_by=%s records=%s\n' \
  "$UNLOCKED" "$KAFKA_SHAPE" "$CHAOS_PROFILE" "$LEASE_DURATION_MS" "$LEASE_RENEW_MS" "$LEASE_POLL_MS" \
  "$DOWN_MS" "$LED_MS" "$FIRST_ACK_MS" "$RESUME_MS" "$GAP_MS" "$((NEW_EPOCH - EPOCH))" "$LED_BY" "$RECORDS" \
  > "$WORKDIR/restart-result.txt"
cat "$WORKDIR/restart-result.txt"

# --- every acknowledged record reads back, once, in order --------------------
OUTPUT="$WORKDIR/kafka-output.txt"
"$KCAT" -C -b "$KAFKA_BOOTSTRAP" -t "$TOPIC" -p 0 -o beginning -e -c "$RECORDS" \
  -K: -f '%k:%s\n' > "$OUTPUT" 2>> "$WORKDIR/logs/kcat-consume.log" \
  || fail "consume failed: $(tail -3 "$WORKDIR/logs/kcat-consume.log")"
cmp -s "$INPUT" "$OUTPUT" \
  || { diff "$INPUT" "$OUTPUT" | head -5 >&2; fail "the records read back are not the ones acknowledged, once each and in order"; }
log "all $RECORDS acknowledged records read back byte-exact, in order, once each"
check_control_history

# Last, so that a build that is too slow still prints its numbers above.
[[ $LED_MS -lt $LIMIT_MS ]] \
  || fail "a leader was back only $LED_MS ms after the kill, over the $LIMIT_MS ms limit: it waited for the old lease"
if [[ "$UNLOCKED" == 1 ]]; then
  [[ $LED_MS -ge $LEFT_MS ]] \
    || fail "candidate $NEW_LEADER led $LED_MS ms after the kill, before the old lease can have run out, and the directory was not locked"
  grep -q 'could not be locked: a process that was paused' "$(candidate_log "$WINNER")" \
    || fail "candidate $WINNER does not say why it waits: $(last_lines_of "$WINNER")"
fi
log "PASS"
