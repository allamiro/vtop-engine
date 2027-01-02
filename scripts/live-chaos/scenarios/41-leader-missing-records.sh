#!/usr/bin/env bash
# Scenario 41: a leader that lacks acknowledged records gives the range up to the
# replica that holds them, while that one can still lead.
#
# System model: crash-recovery processes, honest nodes, a partially synchronous
# network, and one disk that goes back to an older copy, which the cluster does
# not promise to survive (docs/operate/lost-replica-disk.md). Three candidates over
# TLS, on a v1 range: a v2 leader writes a marker of its own when it is promoted,
# and then both sides hold acknowledged records and nobody may choose.
#
#   1. A leads. All three hold the first records. C is killed, and a copy is taken
#      of A's data directory;
#   2. more records are acknowledged, by A and B;
#   3. A and B are killed. A's directory is replaced by the copy. A and C start:
#      they hold the same records and are a majority, so one of them leads,
#      without the records of step 2. Nothing stops that yet;
#   4. B starts. The leader learns from B's session that it lacks acknowledged
#      records, before anything is written;
#   5. 1 to 4 once more, with B in the place of A, and this time the leader without
#      the records has written some of its own before the replica that holds them
#      starts.
#
# Invariants:
#   * SAFETY: the leader stops, B leads, and every acknowledged record is read back
#     byte-exact. Before, the leader went on, its next record was acknowledged at
#     the offset of one of them, and B was kept out.
#   * SAFETY: neither of the other two leads again before it holds them: of the two
#     one would win with the vote of the other.
#   * LIVENESS: B leads within twice the time a failover may take, since a candidate
#     that is refused can hold the lease for a while. The other two take the records
#     from it and a quorum produce goes on.
#   * HISTORY (#728): the producers, every read and who led are recorded, and both
#     history checkers pass. Judged before 5, which loses acknowledged records.
#   * LIVENESS, in 5: the leader goes on, says why, and serves. The replica with the
#     records has no majority any more, so nobody would lead if the leader stopped.
source "$(dirname "${BASH_SOURCE[0]}")/../lib.sh"

export CHAOS_SEGMENT_FORMAT=v1

require_binaries
init_workdir

SHARED=50
MORE=50
AFTER=10
BATCH=10
LEAD_SECONDS=$((2 * LEASE_DURATION_MS / 1000 + ELECTION_TIMEOUT_SECONDS))

metrics_of() { data_metrics_addr $(($1 + 10)); }

# next_leader <epoch> <seconds> <candidate...>: the first of the candidates that led
# at an epoch newer than <epoch>, by epoch, as "<candidate> <epoch>". Also if it leads
# no more. Fails when none did in time.
next_leader() {
  local after="$1" deadline=$((SECONDS + $2)) n line first=""
  shift 2
  while :; do
    while read -r n line; do
      [[ "$line" =~ role=leader.*epoch=([0-9]+) ]] || continue
      [[ "${BASH_REMATCH[1]}" -gt "$after" ]] || continue
      if [[ -z "$first" || "${BASH_REMATCH[1]}" -lt "${first#* }" ]]; then
        first="$n ${BASH_REMATCH[1]}"
      fi
    done < <(for n in "$@"; do
      sed -n "/data_node_role_changed/s/^/$n /p" "$WORKDIR/logs/data-candidate-$n.log"
    done)
    if [[ -n "$first" ]]; then
      echo "$first"
      return 0
    fi
    [[ $SECONDS -lt $deadline ]] || return 1
    sleep 0.2
  done
}

# The range's epoch now. Asked a few times: on a loaded host a metadata read can
# find no quorum in time.
epoch_now() {
  local _
  for _ in 1 2 3 4 5 6 7 8 9 10; do
    lease_field 1,2,3 "d['lease']['fencing_epoch']" && return 0
    sleep 0.5
  done
  echo "[41-leader-missing-records] the range's lease could not be read in 10 attempts" >&2
  return 1
}

# send <name> <candidate> <first-sequence> <records>: until they are acknowledged,
# at the epoch metadata has for the range at each attempt.
send() {
  local name="$1" to="$2" first="$3" records="$4" deadline=$((SECONDS + LEAD_SECONDS)) epoch
  while :; do
    if epoch="$(epoch_now)" \
      && "$VTOP_NODE" produce --client-config "$(emit_client_config_at_epoch "$epoch")" \
        --addr "$(candidate_native_addr "$to")" --first-sequence "$first" \
        --records "$records" --batch "$BATCH" --durability quorum \
        --request-timeout-ms 20000 --history "$(history_file "$name")" \
        > "$WORKDIR/logs/$name.log" 2>&1; then
      return 0
    fi
    [[ $SECONDS -lt $deadline ]] \
      || fail "$name was not acknowledged within ${LEAD_SECONDS}s: $(tail -1 "$WORKDIR/logs/$name.log")"
    sleep 0.5
  done
}

# --- metadata plane and three candidates (scenario 14's bring-up) ------------
M1=$(start_meta_node 1 2 3)
M2=$(start_meta_node 2 1 3)
M3=$(start_meta_node 3 1 2)
log "meta nodes up: $M1 $M2 $M3"
meta_admin 1 init --members 1,2,3 > /dev/null
LEADER_ID="$(wait_meta_leader 1 2 3)"
meta_admin_leader "$LEADER_ID" create-topic \
  --name "$TOPIC" --topic-uuid "$TOPIC_UUID" --root-range-uuid "$RANGE_ID" > /dev/null \
  || fail "could not create the topic in metadata"
for node in "$LEADER_UUID" "$FOLLOWER1_UUID" "$FOLLOWER2_UUID"; do
  meta_admin_leader "$LEADER_ID" register-node \
    --node-uuid "$node" --addr "$REGISTER_HOST_PREFIX.1:$REGISTER_PORT" > /dev/null \
    || fail "could not register data node $node"
done
declare -a PIDS
start() { PIDS[$1]=$(start_candidate "$1" "$LEADER_ID"); }
for n in 1 2 3; do start "$n"; done
CONTROL_NODES=()
for n in 1 2 3; do
  read -r uuid _ <<<"$(candidate_identity "$n")"
  CONTROL_NODES+=("candidate-$n=$(metrics_of "$n")=$uuid")
done
control_history_start 1 2 3 -- "${CONTROL_NODES[@]}"

# --- 1. a copy of A's disk -----------------------------------------------------
read -r A EPOCH_1 <<<"$(next_leader 0 "$LEAD_SECONDS" 1 2 3)" || true
[[ -n "$A" ]] || fail "no candidate took the new range within ${LEAD_SECONDS}s"
read -r B C <<<"$(for n in 1 2 3; do [[ $n -ne $A ]] && printf '%s ' "$n"; done)"
send first "$A" 0 "$SHARED"
for n in "$B" "$C"; do
  await_metric_at_least "$(metrics_of "$n")" vtop_broker_local_committed_offset "$SHARED" \
    "candidate $n must hold the first records"
done
kill9_pid "${PIDS[$C]}"
# Nothing is written meanwhile, so the copy is one of a moment, as a snapshot is.
cp -R "$WORKDIR/data-candidate-$A" "$WORKDIR/old-copy" || fail "could not copy A's directory"
log "A=$A leads at epoch $EPOCH_1; C=$C killed with $SHARED records, and A's directory copied"

# --- 2. more is acknowledged ------------------------------------------------------
send more "$A" "$SHARED" "$MORE"
HELD=$((SHARED + MORE))
# The mark that says they were acknowledged reaches B behind them.
await_metric_at_least "$(metrics_of "$B")" vtop_broker_cluster_committed_offset "$HELD" \
  "B=$B must know that the records were acknowledged"

# --- 3. A goes back to the copy, and a majority lacks them --------------------------
kill9_pid "${PIDS[$A]}"
kill9_pid "${PIDS[$B]}"
mv "$WORKDIR/data-candidate-$A" "$WORKDIR/lost-disk" || fail "could not move A's directory away"
mv "$WORKDIR/old-copy" "$WORKDIR/data-candidate-$A" || fail "could not put the copy in its place"
start "$A"
start "$C"
read -r SHORT EPOCH_2 <<<"$(next_leader "$EPOCH_1" "$LEAD_SECONDS" "$A" "$C")" || true
[[ -n "$SHORT" ]] || fail "neither A=$A nor C=$C took the range within ${LEAD_SECONDS}s"
OTHER=$((A + C - SHORT))
held="$(sample_metric "$(metrics_of "$SHORT")" vtop_broker_local_committed_offset)" || held=""
[[ "$held" == "$SHARED" ]] \
  || fail "precondition: candidate $SHORT leads with ${held:-an unknown number of} records, not $SHARED"
log "candidate $SHORT leads at epoch $EPOCH_2 without the last $MORE acknowledged records"

# --- 4. B is back ---------------------------------------------------------------------
start "$B"
read -r LEADS EPOCH_3 <<<"$(next_leader "$EPOCH_2" $((2 * LEAD_SECONDS)) 1 2 3)" || true
[[ -n "$LEADS" ]] \
  || fail "candidate $SHORT lacks $MORE acknowledged records that B=$B holds, and nobody took the \
range from it: $(grep "missing acknowledged" "$WORKDIR/logs/data-candidate-$SHORT.log" | tail -1)"
[[ "$LEADS" == "$B" ]] \
  || fail "LOST: candidate $LEADS leads at epoch $EPOCH_3 without the records that B=$B holds"
grep -q "is missing acknowledged records.*It has stopped serving the range at fencing epoch $EPOCH_2," \
  "$WORKDIR/logs/data-candidate-$SHORT.log" \
  || fail "candidate $SHORT does not say why it stopped leading"
log "B=$B leads at epoch $EPOCH_3; candidate $SHORT stopped by itself"

send after "$B" "$HELD" "$AFTER"
ALL=$((HELD + AFTER))
for n in "$SHORT" "$OTHER"; do
  await_metric_at_least "$(metrics_of "$n")" vtop_broker_local_committed_offset "$ALL" \
    "candidate $n must take the records it lacked from B=$B"
done
EPOCH_READ="$(epoch_now)" || fail "the range's epoch could not be read"
CHAOS_READ_HISTORY="$(history_file read)" await_verified_floor \
  "$(emit_client_config_at_epoch "$EPOCH_READ")" \
  "$(candidate_native_addr "$B")" "$ALL" "$ALL"
check_history
log "all $ALL acknowledged records read back byte-exact from B=$B"

# --- 5. the same, and the leader without the records writes first ----------------------
kill9_pid "${PIDS[$C]}"
rm -rf "$WORKDIR/lost-disk"
cp -R "$WORKDIR/data-candidate-$B" "$WORKDIR/old-copy" || fail "could not copy B's directory"
# In several batches: a follower that is killed while it stores its mark cannot say
# that the last batch was acknowledged.
send more-again "$B" "$ALL" "$MORE"
await_metric_at_least "$(metrics_of "$A")" vtop_broker_cluster_committed_offset "$((ALL + MORE))" \
  "A=$A must know that the records were acknowledged"
kill9_pid "${PIDS[$A]}"
kill9_pid "${PIDS[$B]}"
mv "$WORKDIR/data-candidate-$B" "$WORKDIR/lost-disk" || fail "could not move B's directory away"
mv "$WORKDIR/old-copy" "$WORKDIR/data-candidate-$B" || fail "could not put the copy in its place"
start "$B"
start "$C"
read -r SHORT_5 EPOCH_5 <<<"$(next_leader "$EPOCH_3" "$LEAD_SECONDS" "$B" "$C")" || true
[[ -n "$SHORT_5" ]] || fail "neither B=$B nor C=$C took the range within ${LEAD_SECONDS}s"
send instead "$SHORT_5" "$ALL" "$((AFTER / 2))"
start "$A"
# All three were started again above, and a start begins a new log. So the line that
# step 4 asked for is gone, and every one found here is of this step.
nobody_stopped() {
  ! grep "It has stopped serving the range" "$WORKDIR"/logs/data-candidate-*.log \
    || fail "a leader stopped for A=$A, which cannot lead any more: nobody can"
}
deadline=$((SECONDS + LEAD_SECONDS))
until grep -q "is missing acknowledged records.*It goes on all the same, because its log has records of its own" \
  "$WORKDIR/logs/data-candidate-$SHORT_5.log"; do
  nobody_stopped
  [[ $SECONDS -lt $deadline ]] \
    || fail "candidate $SHORT_5 does not say within ${LEAD_SECONDS}s that it lacks the records of A=$A"
  sleep 0.5
done
send goes-on "$SHORT_5" "$((ALL + AFTER / 2))" "$AFTER"
nobody_stopped
log "candidate $SHORT_5 lacks the last $MORE records, wrote others, and went on serving"
log "RESULT a=$A b=$B c=$C short_leader=$SHORT epochs=$EPOCH_1,$EPOCH_2,$EPOCH_3,$EPOCH_5"
