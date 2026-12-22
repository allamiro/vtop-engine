#!/usr/bin/env bash
# Scenario 35 — a range nobody can lead stands still, and recovers (#727).
#
# Two of the three things a range needs to elect a leader are gone at once:
# one replica has lost its epoch history (a full disk, planted here as the
# mark the node itself writes), and the leader is killed and stays down. The
# replica left can prove its own records and nobody else's, so no candidate
# may lead. In the seven-day soak the two that were up took the lease in turn
# for 6.5 days: 87,000 epochs, a metadata record for each, and an entry for
# each in the healthy replica's epoch history, until that history was full
# and broke too.
#
# What it proves, in order:
#   1. the broken history is on /metrics, and a mark planted while the node is
#      down is still in force when it is back;
#   2. for CHAOS_WEDGE_SECONDS (120) after the leader dies, nobody leads and
#      the range's epoch moves by at most 4, and 2 more each time the two
#      candidates have waited their longest: 5 minutes, then 10, 20, 40 and an
#      hour (before the fix, one for every two lease lifetimes: about 20 in
#      120 s);
#   3. meanwhile the healthy replica's history stays whole, its refused
#      promotions keep being counted (or an alert on them would clear), and it
#      says that it is waiting;
#   4. the killed node returns as a plain follower, which never campaigns, so
#      only the waiting candidate can take the range: within 30 s it leads and
#      takes a quorum produce, with every acknowledged record still there. A
#      returning candidate campaigns the moment it starts, and would win
#      without anything having waited.
#
# The metadata nodes' resident memory is logged, not judged: two minutes say
# nothing about a trend. The size of a metadata snapshot is not checked at
# all: none is taken before 5,000 log entries, more than this run commits, and
# the 20 epochs of the old loop would not show in one. The same sequence over
# 300 lease lifetimes, and over a week, on virtual time is
# crates/vtop-node/src/wedged_range.rs.

# Short leases, so that the wait covers many lease lifetimes.
export CHAOS_LEASE_DURATION_MS="${CHAOS_LEASE_DURATION_MS:-3000}"
export CHAOS_LEASE_RENEW_MS="${CHAOS_LEASE_RENEW_MS:-800}"
export CHAOS_LEASE_POLL_MS="${CHAOS_LEASE_POLL_MS:-200}"
source "$(dirname "${BASH_SOURCE[0]}")/../lib.sh"

export CHAOS_SEGMENT_FORMAT=v2
# The candidates follow a metadata election instead of losing sight of it.
export CHAOS_LEASE_ADMIN_PEERS=1

WEDGE_SECONDS="${CHAOS_WEDGE_SECONDS:-120}"
RECOVERY_SECONDS="${CHAOS_WEDGE_RECOVERY_SECONDS:-30}"
RECORDS="${CHAOS_WEDGE_RECORDS:-200}"
BATCH=50
require_integer_in_range CHAOS_WEDGE_SECONDS "$WEDGE_SECONDS" 30 604800
require_integer_in_range CHAOS_WEDGE_RECOVERY_SECONDS "$RECOVERY_SECONDS" 1 3600
require_integer_in_range CHAOS_WEDGE_RECORDS "$RECORDS" 1 1000000

# lease_agent.rs, BLIND_CAMPAIGN_FIRST and BLIND_CAMPAIGN_CAP.
MOST_EPOCHS=4
WAIT_SECONDS=300
WAITED=$WAIT_SECONDS
while [[ $WAITED -le $WEDGE_SECONDS ]]; do
  MOST_EPOCHS=$((MOST_EPOCHS + 2))
  WAIT_SECONDS=$((WAIT_SECONDS * 2 > 3600 ? 3600 : WAIT_SECONDS * 2))
  WAITED=$((WAITED + WAIT_SECONDS))
done

require_binaries
init_workdir

metrics_of() { data_metrics_addr "$(($1 + 10))"; } # <candidate>

# refusals_of <candidate> — its refused promotions, over every reason.
refusals_of() {
  curl -s --max-time 5 "http://$(metrics_of "$1")/metrics" \
    | awk '/^vtop_broker_promotion_refusals_total/ { sum += $NF } END { print sum + 0 }'
}

# leading_candidate <candidates...> — the one that says it leads, if any does.
leading_candidate() {
  local n value
  for n in "$@"; do
    value="$(metric_value "$(metrics_of "$n")" vtop_broker_candidate_leading)" || value=""
    if [[ "${value%.*}" == 1 ]]; then
      echo "$n"
      return 0
    fi
  done
  return 1
}

meta_rss_kib() {
  local pid out=""
  for pid in "${META_PIDS[@]}"; do
    out+="$(ps -o rss= -p "$pid" | tr -d ' ') "
  done
  echo "${out% }"
}

# --- the cluster --------------------------------------------------------------
declare -a META_PIDS PIDS
META_PIDS[1]=$(start_meta_node 1 2 3)
META_PIDS[2]=$(start_meta_node 2 1 3)
META_PIDS[3]=$(start_meta_node 3 1 2)
meta_admin 1 init --members 1,2,3 > /dev/null
LEADER_ID="$(wait_meta_leader 1 2 3)"
meta_admin "$LEADER_ID" create-topic \
  --name "$TOPIC" --topic-uuid "$TOPIC_UUID" --root-range-uuid "$RANGE_ID" > /dev/null \
  || fail "could not create the topic in metadata"
for node in "$LEADER_UUID" "$FOLLOWER1_UUID" "$FOLLOWER2_UUID"; do
  meta_admin "$LEADER_ID" register-node \
    --node-uuid "$node" --addr "$REGISTER_HOST_PREFIX.1:$REGISTER_PORT" > /dev/null \
    || fail "could not register data node $node"
done
for n in 1 2 3; do
  PIDS[n]=$(start_candidate "$n" "$LEADER_ID")
done
CONTROL_NODES=()
for n in 1 2 3; do
  read -r uuid _ <<<"$(candidate_identity "$n")"
  CONTROL_NODES+=("candidate-$n=$(metrics_of "$n")=$uuid")
done
control_history_start 1 2 3 -- "${CONTROL_NODES[@]}"

read -r HOLDER EPOCH <<<"$(await_any_lease_holder 1,2,3)"
FIRST="$(candidate_by_uuid "$HOLDER")"
ACKED_FILE="$WORKDIR/acked"
CLIENT_CFG="$(emit_client_config_at_epoch "$EPOCH")"
produce_deadline=$((SECONDS + PROGRESS_TIMEOUT_SECONDS))
until "$VTOP_NODE" produce --client-config "$CLIENT_CFG" \
  --addr "$(candidate_native_addr "$FIRST")" \
  --records "$RECORDS" --batch "$BATCH" --durability quorum \
  --acked-file "$ACKED_FILE" --history "$(history_file produce)" \
  > "$WORKDIR/logs/produce.log" 2>&1; do
  [[ $SECONDS -lt $produce_deadline ]] \
    || fail "quorum produce never reached quorum within ${PROGRESS_TIMEOUT_SECONDS}s: \
$(tail -3 "$WORKDIR/logs/produce.log")"
  sleep 0.2
done
await_acked_floor "$ACKED_FILE" "$RECORDS"
ACKED="$(cat "$ACKED_FILE")"
# A replica that holds nothing has nothing to prove, so each must hold some.
for n in 1 2 3; do
  await_metric_at_least "$(metrics_of "$n")" vtop_broker_local_committed_offset "$ACKED" \
    "candidate $n must hold the acknowledged records before anything fails"
done
log "$ACKED records acknowledged at epoch $EPOCH and held by all three candidates"

# --- one replica loses its epoch history --------------------------------------
BROKEN=$((FIRST % 3 + 1))
stop_node_now "${PIDS[$BROKEN]}"
printf 'planted by live-chaos scenario 35\n' \
  > "$WORKDIR/data-candidate-$BROKEN/fencing-epochs.broken"
PIDS[BROKEN]=$(start_candidate "$BROKEN" "$LEADER_ID")
await_metric_equals "$(metrics_of "$BROKEN")" vtop_broker_epoch_history_broken 1 \
  "candidate $BROKEN restarted beside the mark must report its history broken"
log "candidate $BROKEN is back without its epoch history, and says so on /metrics"

# --- and the leader dies, for good --------------------------------------------
# Read again: the lease may have moved while the other node restarted.
LED_DEADLINE=$((SECONDS + ELECTION_TIMEOUT_SECONDS))
until LOST="$(leading_candidate 1 2 3)"; do
  [[ $SECONDS -lt $LED_DEADLINE ]] || fail "the range has no leader before the kill"
  sleep 0.2
done
[[ "$LOST" != "$BROKEN" ]] || fail "candidate $BROKEN leads without an epoch history"
HEALTHY=$((6 - BROKEN - LOST))
KILLED_AT="$(lease_field 1,2,3 "d['lease']['fencing_epoch']")" \
  || fail "the lease could not be read before the kill"
kill9_pid "${PIDS[$LOST]}"
RSS_BEFORE="$(meta_rss_kib)"
log "leader (candidate $LOST) killed at epoch $KILLED_AT and left down; candidate $HEALTHY can \
prove only its own records"

# --- nobody can lead: the epoch must stand still ------------------------------
STARTED=$SECONDS
NEWEST="$KILLED_AT"
REFUSED_MIDWAY=""
while [[ $((SECONDS - STARTED)) -lt $WEDGE_SECONDS ]]; do
  sleep 2
  # A read that fails is not an epoch; the next one tells.
  if epoch="$(lease_field 1,2,3 "d['lease']['fencing_epoch']")" && [[ -n "$epoch" ]]; then
    NEWEST="$epoch"
  fi
  [[ $((NEWEST - KILLED_AT)) -le $MOST_EPOCHS ]] \
    || fail "$((SECONDS - STARTED)) s with nobody able to lead took the range from epoch \
$KILLED_AT to $NEWEST: refused candidates are minting epochs, each a metadata record and an entry \
in the replicas' epoch histories (#727)"
  if leader="$(leading_candidate "$HEALTHY" "$BROKEN")"; then
    fail "candidate $leader leads at epoch $NEWEST without a provable majority"
  fi
  if [[ -z "$REFUSED_MIDWAY" && $((SECONDS - STARTED)) -ge $((WEDGE_SECONDS / 2)) ]]; then
    REFUSED_MIDWAY="$(refusals_of "$HEALTHY")"
  fi
done
[[ "$NEWEST" -gt "$KILLED_AT" ]] \
  || fail "no candidate ever campaigned after the leader died, so nothing was tested"
REFUSED="$(refusals_of "$HEALTHY")"
[[ "$REFUSED" -gt "$REFUSED_MIDWAY" ]] \
  || fail "candidate $HEALTHY stopped counting refusals ($REFUSED_MIDWAY at half time, $REFUSED \
at the end), so an alert on a range without a leader would clear"
await_metric_equals "$(metrics_of "$HEALTHY")" vtop_broker_epoch_history_broken 0 \
  "the healthy replica's history must survive a range nobody can lead"
await_metric_equals "$(metrics_of "$HEALTHY")" vtop_broker_campaign_withheld 1 \
  "candidate $HEALTHY must say that it is not campaigning for a free lease"
log "after ${WEDGE_SECONDS} s with nobody able to lead: epoch $KILLED_AT -> $NEWEST, \
$REFUSED refusals counted by candidate $HEALTHY; metadata snapshot size not checked; \
metadata RSS in KiB [$RSS_BEFORE] -> [$(meta_rss_kib)]"

# --- the lost node returns ----------------------------------------------------
RETURNED=$SECONDS
PIDS[LOST]=$(start_follower "$((LOST - 1))" "$WORKDIR/data-candidate-$LOST" "" "$LEADER_ID")
until LEADER="$(leading_candidate "$HEALTHY")"; do
  [[ $((SECONDS - RETURNED)) -lt $RECOVERY_SECONDS ]] \
    || fail "candidate $HEALTHY, which was waiting, does not lead ${RECOVERY_SECONDS} s after \
node $LOST returned as a follower"
  sleep 0.2
done
log "candidate $LEADER, which was waiting, leads $((SECONDS - RETURNED)) s after node $LOST was \
started again as a follower"
await_metric_equals "$(metrics_of "$LEADER")" vtop_broker_campaign_withheld 0 \
  "candidate $LEADER leads, so it must not say that it is waiting"

produce_deadline=$((SECONDS + PROGRESS_TIMEOUT_SECONDS))
while :; do
  NEW_EPOCH="$(lease_field 1,2,3 "d['lease']['fencing_epoch']")" || NEW_EPOCH=""
  if [[ -n "$NEW_EPOCH" ]]; then
    CLIENT_CFG="$(emit_client_config_at_epoch "$NEW_EPOCH" 2)"
    "$VTOP_NODE" produce --client-config "$CLIENT_CFG" \
      --addr "$(candidate_native_addr "$LEADER")" \
      --records "$BATCH" --batch "$BATCH" --durability quorum \
      --acked-file "$WORKDIR/acked-after" --history "$(history_file produce-after)" \
      > "$WORKDIR/logs/produce-after.log" 2>&1 && break
  fi
  [[ $SECONDS -lt $produce_deadline ]] \
    || fail "produce to the new leader never reached quorum within \
${PROGRESS_TIMEOUT_SECONDS}s: $(tail -3 "$WORKDIR/logs/produce-after.log")"
  sleep 0.2
done
await_acked_floor "$WORKDIR/acked-after" "$BATCH"
CHAOS_MAX_OFFSET_GAPS="$NEW_EPOCH" CHAOS_READ_HISTORY="$(history_file read)" \
  await_verified_floor "$CLIENT_CFG" "$(candidate_native_addr "$LEADER")" \
  "$((ACKED + BATCH))" "$ACKED"
check_history

log "PASS"
