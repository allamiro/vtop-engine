#!/usr/bin/env bash
# Scenario 23 — a replica holding acknowledged records the candidate lacks
# must keep them and refuse the candidate (#611).
#
# System model: crash-recovery processes, honest nodes, a partially
# synchronous network. Three identical candidates over TLS, as scenario 14.
#
# The #611 shape, placed with signals rather than luck:
#   1. the leader L and both followers take a shared prefix, and both
#      followers' committed offsets are seen to cover it;
#   2. one follower, C, is SIGKILLed, so the suffix L produces next is
#      acknowledged by L and the other follower, R, alone. Killed rather
#      than frozen: a frozen process still has the leader's appends queued in
#      its socket buffer and applies them when it thaws, which is not the
#      shape (a first draft froze C and C came back holding everything);
#   3. L is SIGKILLed while the producer is mid-stream, so R may not have
#      learned the last commit mark;
#   4. R is frozen and C restarted from its own directory, so C is the only
#      candidate that can take the lease, and it does;
#   5. R is thawed the moment C holds the lease, so C's promotion probe fences
#      R. R must keep the suffix C lacks and answer above C, and C must be
#      refused. Before #616, R truncated the suffix at the fence and C was
#      established without it;
#   6. L restarts. C is behind R's tail, and a new leader does not stream a
#      lagging follower up from its log (#341), so R needs L for a quorum.
#
# Invariants:
#   * SAFETY (#611): C, which lacks acknowledged records, never leads, and R
#     takes the range at an epoch newer than both L's and the one C was
#     refused at.
#   * SAFETY: every record acknowledged before the kill is readable,
#     byte-exact, from whichever candidate ends up serving.
#   * LIVENESS: some candidate serves quorum produce at a newer epoch within
#     two lease durations plus an election timeout once every fault is
#     removed.
#   * LIVENESS: the producer is refused at most CHAOS_PRODUCE_MAX_RETRIES
#     times and never waits longer than CHAOS_PRODUCE_MAX_ACK_GAP_MS for an
#     acknowledgement while L lives (lib.sh, start_retrying_producer). Both
#     numbers are in the RESULT line.
#   * HISTORY (#728): the producers, every read and who led are recorded,
#     and both history checkers pass. Should C lead after all, a read of what
#     it serves goes into the history before the scenario fails, so the
#     checker judges the run first and names the lost records.
# When L comes back holding records past R's tail that nobody acknowledged
# (its own copy lands first, so a kill can leave one in-flight batch there),
# nothing fences it and no quorum forms: that is #641. The scenario then
# exits 77 (SKIP) after the #611 check, saying so; it never reports PASS.
# Likewise when C comes back holding every acknowledged record (the
# producer's acknowledged floor trails what the leader has already sent):
# the #611 shape was not reached, and the scenario says so and exits 77.
# It also reports whether C's probe was refused by R's answer (the #611
# path proper) or missed its quorum.
#
# Knobs: CHAOS_611_SEED picks which follower lags and how far into the
# suffix the kill lands (logged, so a failure replays exactly);
# CHAOS_611_SHARED is the shared prefix (default 200), CHAOS_611_BATCH the
# produce batch (default 20), and CHAOS_611_SUFFIX_MAX (default 2000, at
# least one batch) bounds the suffix acknowledged before L dies, chosen in
# [BATCH, SUFFIX_MAX]. CHAOS_611_FORMAT (v1 or v2) is the segment format;
# unset, the seed picks it.
source "$(dirname "${BASH_SOURCE[0]}")/../lib.sh"

# METADATA LEADERSHIP MAY MOVE, so everything here follows it. This scenario
# keeps a loaded host busy (three data nodes, a producer, two kills and a
# freeze), and two early runs (seeds 604 and 609) saw the metadata leader
# change mid-scenario. With the library's single `admin_endpoint`, every lease
# agent then asked the former leader forever ("not the metadata leader; it
# named node 2") and no candidate could take the range: a harness limit, not
# the protocol under test. Scenario-local overrides, so the other scenarios'
# configs stay exactly as they are:
#   * candidates get `lease.admin_peers` for all three metadata nodes, which
#     is how a lease agent follows a redirect (#292);
#   * lease reads try the named node first, then the other two.
emit_lease_yaml() {
  local id="$1" cert="${2:-data-1}" m
  echo "lease:"
  echo "  admin_endpoint: \"$(meta_host "$id"):$(meta_admin_port "$id")\""
  echo "  server_name: \"localhost\""
  echo "  topic_uuid: $TOPIC_UUID"
  echo "  tls: { ca: $CERTS/ca.pem, cert: $CERTS/$cert.pem, key: $CERTS/$cert-key.pem }"
  echo "  lease_duration_ms: $LEASE_DURATION_MS"
  echo "  renew_interval_ms: $LEASE_RENEW_MS"
  echo "  poll_interval_ms: $LEASE_POLL_MS"
  echo "  admin_peers:"
  for m in 1 2 3; do
    echo "    - { node_id: $m, endpoint: \"$(meta_host "$m"):$(meta_admin_port "$m")\" }"
  done
}
eval "lib_$(declare -f lease_field)"
lease_field() { # <meta-id> <python expression over `d`>
  local id="$1" expr="$2" m tried=" "
  for m in "$id" 1 2 3; do
    [[ "$tried" == *" $m "* ]] && continue
    tried+="$m "
    lib_lease_field "$m" "$expr" && return 0
  done
  return 1
}

require_binaries
init_workdir

SEED="${CHAOS_611_SEED:-$RANDOM}"
SHARED="${CHAOS_611_SHARED:-200}"
SUFFIX_MAX="${CHAOS_611_SUFFIX_MAX:-2000}"
BATCH="${CHAOS_611_BATCH:-20}"
require_integer_in_range CHAOS_611_SEED "$SEED" 0 4294967295
require_integer_in_range CHAOS_611_SHARED "$SHARED" 1 100000000
require_integer_in_range CHAOS_611_BATCH "$BATCH" 1 65536
# At least one batch: the kill waits for that much suffix to be acknowledged.
require_integer_in_range CHAOS_611_SUFFIX_MAX "$SUFFIX_MAX" "$BATCH" 100000000
# How much suffix L and R acknowledge before L dies: in [BATCH, SUFFIX_MAX].
SUFFIX=$((BATCH + SEED % (SUFFIX_MAX - BATCH + 1)))
TOTAL=$((SHARED + SUFFIX + 100000))
# The format too: v1, the default, where a promotion leaves nothing in the log,
# or v2, where it appends a boundary marker as in scenario 14. The other
# failovers of the campaign run on v2 only (09, 14) or v1 only (38).
FORMAT="${CHAOS_611_FORMAT:-v$((1 + SEED / 2 % 2))}"
[[ "$FORMAT" == v1 || "$FORMAT" == v2 ]] || fail "CHAOS_611_FORMAT is '$FORMAT', not v1 or v2"
export CHAOS_SEGMENT_FORMAT="$FORMAT"
log "seed=$SEED format=$FORMAT shared=$SHARED suffix=$SUFFIX batch=$BATCH"

# --- metadata plane and three candidates (scenario 14's bring-up) ------------
M1=$(start_meta_node 1 2 3)
M2=$(start_meta_node 2 1 3)
M3=$(start_meta_node 3 1 2)
log "meta nodes up: $M1 $M2 $M3"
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

declare -a PIDS
PIDS[1]=$(start_candidate 1 "$LEADER_ID")
PIDS[2]=$(start_candidate 2 "$LEADER_ID")
PIDS[3]=$(start_candidate 3 "$LEADER_ID")

# Who leads, recorded from here to the end (#728).
CONTROL_NODES=()
for n in 1 2 3; do
  read -r uuid _ <<<"$(candidate_identity "$n")"
  CONTROL_NODES+=("candidate-$n=$(data_metrics_addr $((n + 10)))=$uuid")
done
control_history_start 1 2 3 -- "${CONTROL_NODES[@]}"

read -r HOLDER EPOCH <<<"$(await_any_lease_holder "$LEADER_ID")"
L="$(candidate_by_uuid "$HOLDER")"
await_log_line "$WORKDIR/logs/data-candidate-$L.log" \
  "data_node_role_changed role=leader" "the first leader must take the range"
# The two followers, ordered, and the seed picks which one lags.
read -r F_LOW F_HIGH <<<"$(for n in 1 2 3; do [[ $n -ne $L ]] && printf '%s ' "$n"; done)"
if (( SEED % 2 == 0 )); then C="$F_LOW" R="$F_HIGH"; else C="$F_HIGH" R="$F_LOW"; fi
read -r C_UUID _ <<<"$(candidate_identity "$C")"
log "leader L=$L at epoch $EPOCH; C=$C will lag, R=$R will hold the suffix"

# --- 1. the shared prefix, 2. the suffix only L and R acknowledge ------------
ACKED_FILE="$WORKDIR/acked"
CLIENT_CFG="$(emit_client_config_at_epoch "$EPOCH")"
# Retried within bounds, and only once C is dead (replica_out below): from then
# on one missed metadata read at R is enough for a refusal that the next
# attempt gets past. Before that a refusal is a finding.
start_retrying_producer produce "${PIDS[$L]}" "$ACKED_FILE" "$TOTAL" \
  --client-config "$CLIENT_CFG" --addr "$(candidate_native_addr "$L")" \
  --batch "$BATCH" --durability quorum --history "$(history_file produce)"
PRODUCER=$RETRYING_PRODUCER_PID
await_acked_floor "$ACKED_FILE" "$SHARED" "$PRODUCER" "$WORKDIR/logs/produce.log"
# An acknowledgement proves only that SOME majority holds the prefix (#646
# review). Both followers must hold it before C dies, so that what C lacks is
# exactly the suffix acknowledged after. The target is the leader's own
# committed offset, read once the prefix is acknowledged: it covers the
# prefix and counts exactly the entries the log holds, boundary markers
# included, where an epoch number would count lease grants (a refused grant
# mints an epoch and appends nothing).
PREFIX="$(cat "$ACKED_FILE")"
# The gauge is refreshed only when a scrape gets the log's lock, and keeps
# its last value when it does not, so one sample under load can trail the
# log. Waited for, not sampled once: a single sample failed the scenario in
# two of three runs while #728 was built ("221 committed entries under 240
# acknowledged records").
await_metric_at_least "$(data_metrics_addr $((L + 10)))" \
  vtop_broker_local_committed_offset "$PREFIX" \
  "the leader's committed offset must cover the $PREFIX-record acknowledged prefix"
L_COMMITTED="$(sample_metric "$(data_metrics_addr $((L + 10)))" \
  vtop_broker_local_committed_offset)" \
  || fail "the leader's committed offset could not be read after the $PREFIX-record prefix"
# The leader commits locally before a quorum acknowledges, so this is never
# below the acknowledged prefix.
[[ "$L_COMMITTED" -ge "$PREFIX" ]] \
  || fail "the leader reports $L_COMMITTED committed entries under $PREFIX acknowledged records"
for n in "$C" "$R"; do
  await_metric_at_least "$(data_metrics_addr $((n + 10)))" \
    vtop_broker_local_committed_offset "$L_COMMITTED" \
    "follower $n must hold the leader's first $L_COMMITTED entries (the $PREFIX-record \
shared prefix) before C is killed"
done
# Boundary markers in the log so far, for turning C's entry count into a
# record count below: one per marker the leader published, none on v1.
MARKERS="$(grep -c "boundary_marker_published" "$WORKDIR/logs/data-candidate-$L.log" || true)"
kill9_pid "${PIDS[$C]}"
replica_out produce
FROZEN_AT="$(cat "$ACKED_FILE")"
log "C=$C SIGKILLed with the acknowledged floor at $FROZEN_AT"
await_acked_floor "$ACKED_FILE" $((FROZEN_AT + SUFFIX)) "$PRODUCER" "$WORKDIR/logs/produce.log"

# --- 3. L dies mid-stream --------------------------------------------------
kill9_pid "${PIDS[$L]}"
kill -STOP "${PIDS[$R]}"
stop_retrying_producer produce "$(wall_ms)"
ACKED="$(cat "$ACKED_FILE")"
log "L=$L SIGKILLed mid-stream; $ACKED records acknowledged, $((ACKED - FROZEN_AT)) of \
them by L and R alone; R=$R frozen; $PRODUCER_SUMMARY"
[[ "$ACKED" -gt "$FROZEN_AT" ]] \
  || fail "no record was acknowledged while C was down; the #611 shape was not reached"

# --- 4. C is the only candidate that can take the lease ----------------------
PIDS[C]=$(start_candidate "$C" "$LEADER_ID")
C_NEXT="$(sed -n 's/.*segment_recovered report=.*next_offset: \([0-9]*\).*/\1/p' \
  "$WORKDIR/logs/data-candidate-$C.log" | tail -1)"
C_RECORDS=""
[[ -n "$C_NEXT" ]] && C_RECORDS=$((C_NEXT - MARKERS))
log "C=$C restarted from its own directory holding ${C_NEXT:-?} log entries \
(${C_RECORDS:-?} records and $MARKERS boundary marker(s))"
# The acknowledged floor the producer writes trails what the leader has
# already sent, so C can die holding records acknowledged after it (seed 701
# did: C came back with all 300). Then C lacks nothing, may legitimately
# lead, and the #611 shape was not reached: reported, never a PASS.
if [[ -n "$C_RECORDS" && "$C_RECORDS" -ge "$ACKED" ]]; then
  log "RESULT seed=$SEED format=$FORMAT shared=$FROZEN_AT acked=$ACKED c=$C r=$R c_records=$C_RECORDS \
serving=none (shape not reached) $PRODUCER_SUMMARY"
  log "SKIP: C came back holding every one of the $ACKED acknowledged records; the #611 \
shape (C lacking acknowledged records) was not reached"
  check_control_history
  exit 77
fi
C_EPOCH="$(await_lease_holder "$LEADER_ID" "$C_UUID" \
  $((LEASE_DURATION_MS / 1000 + ELECTION_TIMEOUT_SECONDS)))"
# --- 5. R answers C's fence ------------------------------------------------
kill -CONT "${PIDS[$R]}"
log "C=$C holds the lease at epoch $C_EPOCH; R=$R thawed to answer its fence"

# --- the #611 claim: R, not C, takes the range ------------------------------
R_LOG="$WORKDIR/logs/data-candidate-$R.log"
C_LOG="$WORKDIR/logs/data-candidate-$C.log"
# Whichever leads first. R must; should C, what it serves is read into the
# history and checked before the scenario fails, so the history checker is
# the first to judge the run (#728: it must catch #611 re-introduced).
deadline=$((SECONDS + 2 * LEASE_DURATION_MS / 1000 + ELECTION_TIMEOUT_SECONDS))
until grep -q "data_node_role_changed role=leader" "$R_LOG" "$C_LOG" 2>/dev/null; do
  [[ $SECONDS -lt $deadline ]] \
    || fail "R holds every acknowledged record and must take the range once C is refused: \
neither R nor C logged a role change"
  sleep 0.2
done
if grep -q "data_node_role_changed role=leader" "$C_LOG"; then
  C_LED_AT="$(sed -n 's/.*data_node_role_changed role=leader .* epoch=\([0-9]*\).*/\1/p' "$C_LOG" | tail -1)"
  sleep 2  # the boundary marker, so the read has a published mark to read to
  record_read "$(emit_client_config_at_epoch "${C_LED_AT:-$C_EPOCH}" 2)" \
    "$(candidate_native_addr "$C")" "${C_LED_AT:-$C_EPOCH}"
  check_history
  fail "C=$C became leader without the $((ACKED - FROZEN_AT)) acknowledged records it never \
received (#611): $(grep "data_node_role_changed" "$C_LOG" | tail -1)"
fi
R_EPOCH="$(sed -n 's/.*data_node_role_changed role=leader .* epoch=\([0-9]*\).*/\1/p' "$R_LOG" | tail -1)"
if grep -q "refusing promotion: fewer than a majority" "$C_LOG"; then
  REFUSED=yes
else
  REFUSED=no
fi
[[ -n "$R_EPOCH" ]] \
  || fail "R=$R logged a role change without an epoch: $(grep "data_node_role_changed" "$R_LOG" | tail -1)"
[[ "$R_EPOCH" -gt "$EPOCH" && "$R_EPOCH" -gt "$C_EPOCH" ]] \
  || fail "R=$R must lead at an epoch newer than the deposed leader's $EPOCH and the refused \
candidate's $C_EPOCH; it leads at $R_EPOCH"
log "R=$R took the range at epoch $R_EPOCH (L led at $EPOCH, C was refused at $C_EPOCH); \
C=$C never led (refused by R's answer: $REFUSED)"

# --- liveness needs a second follower that holds R's tail -------------------
# C is behind R's tail, and a new leader does not stream a lagging follower
# up from its log: that is the repair path's job (#341), so R and C alone
# cannot commit R's boundary marker. The deposed leader comes back instead.
# L may hold records past R's tail that nobody acknowledged (its own copy
# lands before the followers'), and nothing fences it on return: that is
# #641, reported here, not judged.
R_NEXT="$(sed -n 's/.*segment_recovered report=.*next_offset: \([0-9]*\).*/\1/p' "$R_LOG" | tail -1)"
PIDS[L]=$(start_candidate "$L" "$LEADER_ID")
L_NEXT="$(sed -n 's/.*segment_recovered report=.*next_offset: \([0-9]*\).*/\1/p' \
  "$WORKDIR/logs/data-candidate-$L.log" | tail -1)"
log "L=$L restarted holding ${L_NEXT:-?} records; R's tail at its promotion was ${R_NEXT:-?}"
SHAPE_641=0
if [[ -n "$L_NEXT" && -n "$R_NEXT" && "$L_NEXT" -gt "$R_NEXT" ]]; then
  # #641, live: L returns with records past R's tail that nobody
  # acknowledged. R's appends there meet a replica that reports holding
  # them, so R cannot reach a quorum with L, and C is behind (#341). The
  # liveness wait below still runs: a build that let L acknowledge R's
  # records over its own (#641 or #261 re-introduced, #728) reaches a quorum
  # here, and the second failover then reads L's copy. When the wait runs
  # out, the scenario exits 77, reported as SKIP by run-all.sh, never PASS.
  SHAPE_641=1
  log "L returned holding $((L_NEXT - R_NEXT)) unacknowledged record(s) past R's tail (#641)"
fi

# --- liveness: some candidate serves at a newer epoch -------------------------
deadline=$((SECONDS + 2 * LEASE_DURATION_MS / 1000 + ELECTION_TIMEOUT_SECONDS))
SERVING="" SERVING_EPOCH=""
while :; do
  if holder="$(lease_field "$LEADER_ID" "d['lease']['holder_node_uuid'] if d.get('lease') else ''")" \
    && [[ -n "$holder" && "$holder" != "$HOLDER" ]] \
    && epoch="$(lease_field "$LEADER_ID" "d['lease']['fencing_epoch']")" && [[ -n "$epoch" ]]; then
    n="$(candidate_by_uuid "$holder")"
    # A bumped producer epoch, so the batch is fresh writes rather than
    # duplicates of the first stream's sequences (scenario 14's lesson).
    if "$VTOP_NODE" produce --client-config "$(emit_client_config_at_epoch "$epoch" 2)" \
      --addr "$(candidate_native_addr "$n")" --records "$BATCH" --batch "$BATCH" \
      --durability quorum --acked-file "$WORKDIR/acked-after" \
      --history "$(history_file produce-after)" \
      > "$WORKDIR/logs/produce-after.log" 2>&1; then
      SERVING="$n" SERVING_EPOCH="$epoch"
      break
    fi
  fi
  if [[ $SECONDS -ge $deadline && "$SHAPE_641" == 1 ]]; then
    log "RESULT seed=$SEED format=$FORMAT shared=$FROZEN_AT acked=$ACKED c=$C r=$R c_records=${C_RECORDS:-?} c_epoch=$C_EPOCH \
c_refused_by_r=$REFUSED r_epoch=$R_EPOCH r_next=$R_NEXT l_next=$L_NEXT serving=none (#641) $PRODUCER_SUMMARY"
    log "SKIP: L returned holding $((L_NEXT - R_NEXT)) unacknowledged record(s) past R's tail \
and is never fenced (#641); no quorum can form until it is"
    check_control_history
    exit 77
  fi
  [[ $SECONDS -lt $deadline ]] \
    || fail "no candidate served quorum produce after the failover (last holder \
${holder:-none}; see $WORKDIR/logs/produce-after.log)"
  sleep 0.5
done
log "candidate $SERVING serves quorum produce at epoch $SERVING_EPOCH"

# --- safety: every acknowledged record, byte-exact ---------------------------
CHAOS_MAX_OFFSET_GAPS="$SERVING_EPOCH" CHAOS_READ_HISTORY="$(history_file read)" \
  await_verified_floor "$(emit_client_config_at_epoch "$SERVING_EPOCH" 2)" \
  "$(candidate_native_addr "$SERVING")" "$ACKED" "$ACKED"
log "all $ACKED acknowledged records read back byte-exact from candidate $SERVING"
check_history

# --- a second failover (#728) --------------------------------------------------
# The serving candidate dies too, and comes back from its own directory once
# another holds the lease, so the log is served from another replica's copy.
# A replica that acknowledged records it does not hold (#261, #641) would
# serve its own records at those offsets now, and the history checker sees
# it. Every acknowledged record must still read back from whoever serves.
# CHAOS_611_SECOND_FAILOVER=0 stops after the first.
if [[ "${CHAOS_611_SECOND_FAILOVER:-1}" == 1 ]]; then
  read -r SERVING_UUID _ <<<"$(candidate_identity "$SERVING")"
  kill9_pid "${PIDS[$SERVING]}"
  log "the serving candidate $SERVING SIGKILLed; it returns once another holds the lease"
  read -r HOLDER2 _ <<<"$(await_lease_holder_changed "$LEADER_ID" "$SERVING_UUID" \
    $((2 * LEASE_DURATION_MS / 1000 + ELECTION_TIMEOUT_SECONDS)))"
  PIDS[SERVING]=$(start_candidate "$SERVING" "$LEADER_ID")
  log "candidate $(candidate_by_uuid "$HOLDER2") took the lease; candidate $SERVING is back"
  deadline=$((SECONDS + 4 * LEASE_DURATION_MS / 1000 + ELECTION_TIMEOUT_SECONDS))
  SERVING2="" SERVING2_EPOCH=""
  while :; do
    if holder="$(lease_field "$LEADER_ID" "d['lease']['holder_node_uuid'] if d.get('lease') else ''")" \
      && [[ -n "$holder" ]] \
      && epoch="$(lease_field "$LEADER_ID" "d['lease']['fencing_epoch']")" && [[ -n "$epoch" ]] \
      && [[ "$epoch" -gt "$SERVING_EPOCH" ]]; then
      n="$(candidate_by_uuid "$holder")"
      if "$VTOP_NODE" produce --client-config "$(emit_client_config_at_epoch "$epoch" 3)" \
        --addr "$(candidate_native_addr "$n")" --records "$BATCH" --batch "$BATCH" \
        --durability quorum --acked-file "$WORKDIR/acked-after-2" \
        --history "$(history_file produce-after-2)" \
        > "$WORKDIR/logs/produce-after-2.log" 2>&1; then
        SERVING2="$n" SERVING2_EPOCH="$epoch"
        break
      fi
    fi
    [[ $SECONDS -lt $deadline ]] \
      || fail "no candidate served quorum produce after the second failover (last holder \
${holder:-none}; see $WORKDIR/logs/produce-after-2.log)"
    sleep 0.5
  done
  log "candidate $SERVING2 serves quorum produce at epoch $SERVING2_EPOCH after the second failover"
  if [[ "$SERVING2" == "$SERVING" ]]; then
    # Another candidate held the lease and did not serve, and the restarted
    # one took the range back (review of #904): liveness and the read-back
    # still hold, but no other replica's copy was read, so the shape this
    # step exists for (#261, #641) was not reached. Said, never hidden.
    log "the second failover came back to candidate $SERVING: no other replica's copy was read"
  fi
  CHAOS_MAX_OFFSET_GAPS="$SERVING2_EPOCH" CHAOS_READ_HISTORY="$(history_file read)" \
    await_verified_floor "$(emit_client_config_at_epoch "$SERVING2_EPOCH" 3)" \
    "$(candidate_native_addr "$SERVING2")" "$ACKED" "$ACKED"
  log "all $ACKED acknowledged records read back byte-exact from candidate $SERVING2"
  check_history
fi

log "RESULT seed=$SEED format=$FORMAT shared=$FROZEN_AT acked=$ACKED c=$C r=$R c_records=${C_RECORDS:-?} c_epoch=$C_EPOCH \
c_refused_by_r=$REFUSED r_epoch=$R_EPOCH r_next=${R_NEXT:-?} l_next=${L_NEXT:-?} \
serving=$SERVING serving_epoch=$SERVING_EPOCH serving2=${SERVING2:-skipped} \
serving2_epoch=${SERVING2_EPOCH:-skipped} $PRODUCER_SUMMARY"
