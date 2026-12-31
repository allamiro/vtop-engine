#!/usr/bin/env bash
# Scenario 38: a record an earlier leader left behind is acknowledged by a
# later one only when no other leader can cut it any more (#727).
#
# System model: crash-recovery processes, honest nodes, a partially
# synchronous network. Three identical candidates over TLS, as scenario 23,
# on a v1 range: a v2 leader appends a marker of its own the moment it is
# promoted, and signals cannot hit the instant before. The promotion crash
# sweep and the broker's tests hold v2 to the same.
#
# Raft's figure 8, placed with SIGKILLs. A, B and C are named by who leads:
#   1. A leads. Everybody holds the first records. B and C are killed, and the
#      record r reaches A alone. A is killed;
#   2. B leads with C's vote. C is killed, and the record x reaches B alone,
#      where A has r. B is killed;
#   3. A leads with C's vote. B may hold another record in the place of r, so
#      A shows its readers what is below its mark and no more. A leader stores
#      its mark about once a second, so the kill at 1 decides which mark A comes
#      back with, and the scenario reads it from A's disk. If acknowledged
#      records are above it, they wait too: a reader gets what is below the
#      mark, and is refused there. If none are, only r waits;
#   4. r is sent again. A and C both store it, and it is refused: B's leader
#      would cut it. It was acknowledged here before the fix;
#   5. one new record ends that. It is A's own, and a replica that holds it
#      gives up nothing below it to an older epoch. r is then acknowledged.
#      A build that acknowledged r at 4 goes the other way: A and C are
#      killed, B leads and cuts r, and the history checker judges what it
#      serves before the scenario fails;
#   6. A is killed and B is back. A leader is not required: B and C may refuse
#      each other until A returns, which loses nothing. If one leads, it has
#      every acknowledged record;
#   7. A is back, and a leader serves.
# In one run of four x is left out. Then B's return alone, with a history that
# shows no record of its own, lets A acknowledge r with nothing new written.
#
# Invariants:
#   * SAFETY: every acknowledged record is read back byte-exact, at the end
#     and from whoever serves in between.
#   * SAFETY: r is refused, retryably, as long as B may hold another record
#     there, and no reader is shown it, before and after it is on a quorum.
#   * SAFETY: a reader that asks at A's mark is refused, not told that the log
#     ends, if acknowledged records are above it. One that stops by itself at
#     the mark it was told does not learn of them (limitations.md).
#   * LIVENESS: one new record, or B's return without a record of its own,
#     ends the refusals, and vtop_broker_boundary_pending goes back to 0.
#   * LIVENESS: with every node up, quorum produce is served within two lease
#     durations plus an election timeout.
#   * HISTORY (#728): the producers, every read and who led are recorded, and
#     both history checkers pass.
# When the kills did not leave the logs as described, the shape was not
# reached: the scenario says which log was wrong and exits 77 (SKIP).
#
# Knobs: CHAOS_38_SEED picks whether x is written, and whether A is killed only
# once it has stored its mark (logged, so a failure replays); CHAOS_38_RIVAL and
# CHAOS_38_STORED, 1 or 0, decide them instead.
source "$(dirname "${BASH_SOURCE[0]}")/../lib.sh"

export CHAOS_SEGMENT_FORMAT=v1

require_binaries
init_workdir

SEED="${CHAOS_38_SEED:-$RANDOM}"
require_integer_in_range CHAOS_38_SEED "$SEED" 0 4294967295
RIVAL="${CHAOS_38_RIVAL:-$((SEED % 4 == 0 ? 0 : 1))}"
require_integer_in_range CHAOS_38_RIVAL "$RIVAL" 0 1
STORED="${CHAOS_38_STORED:-$((SEED / 4 % 2))}"
require_integer_in_range CHAOS_38_STORED "$STORED" 0 1
SHARED=200
BATCH=20
# How long a leader may take once nothing is in its way.
LEAD_SECONDS=$((2 * LEASE_DURATION_MS / 1000 + ELECTION_TIMEOUT_SECONDS))
log "seed=$SEED rival=$RIVAL stored=$STORED shared=$SHARED"

metrics_of() { data_metrics_addr $(($1 + 10)); }
# The range's epoch now. A leader on a loaded host can lose its lease and take
# it again, so no epoch read earlier is reused for a request. Asked a few times:
# on such a host a metadata read can also find no quorum in time, and without an
# epoch the client would refuse its own configuration, which is no answer of a
# node.
epoch_now() {
  local _
  for _ in 1 2 3 4 5 6 7 8 9 10; do
    lease_field 1,2,3 "d['lease']['fencing_epoch']" && return 0
    sleep 0.5
  done
  echo "[38-inherited-record] the range's lease could not be read in 10 attempts" >&2
  return 1
}

# next_leader <epoch> <seconds> <candidate...>: the first of the candidates
# whose process leads at an epoch newer than <epoch>, as "<candidate> <epoch>".
# Fails when none does in time.
next_leader() {
  local after="$1" deadline=$((SECONDS + $2)) n line
  shift 2
  while :; do
    for n in "$@"; do
      line="$(grep "data_node_role_changed" "$WORKDIR/logs/data-candidate-$n.log" | tail -1)" \
        || continue
      [[ "$line" =~ role=leader.*epoch=([0-9]+) ]] || continue
      if [[ "${BASH_REMATCH[1]}" -gt "$after" ]]; then
        echo "$n ${BASH_REMATCH[1]}"
        return 0
      fi
    done
    [[ $SECONDS -lt $deadline ]] || return 1
    sleep 0.2
  done
}

# entries_at_start <candidate>: how many records its log held when its process
# started.
entries_at_start() {
  sed -n 's/.*segment_recovered report=.*next_offset: \([0-9]*\).*/\1/p' \
    "$WORKDIR/logs/data-candidate-$1.log" | head -1
}

# mark_on_disk <candidate>: the committed mark a stopped candidate left, 0 when
# it never stored one. The file holds two frames of 52 bytes, each with the mark
# at byte 12 as a big-endian u64; the higher one is the newer
# (committed_floor.rs). The checksums are not checked: a kill tears no write
# this small, and a mark misread here fails the scenario.
mark_on_disk() {
  python3 -c '
import pathlib, sys
data = pathlib.Path(sys.argv[1]).read_bytes() if pathlib.Path(sys.argv[1]).exists() else b""
frames = [data[at:at + 52] for at in (0, 52)]
print(max([int.from_bytes(f[12:20], "big") for f in frames if f[:8] == b"VTOPFLR1"], default=0))
' "$WORKDIR/data-candidate-$1/committed-floor"
}

# send <name> <candidate> <producer-epoch> <first-sequence> [records]: one
# attempt, at the epoch metadata has for the range now. The same name is the
# same producer's file in the history. The answer is in logs/<name>.log.
send() {
  local name="$1" to="$2" producer_epoch="$3" first="$4" records="${5:-1}" epoch
  epoch="$(epoch_now)" || {
    echo "the lease could not be read" > "$WORKDIR/logs/$name.log"
    return 1
  }
  "$VTOP_NODE" produce --client-config "$(emit_client_config_at_epoch "$epoch" "$producer_epoch")" \
    --addr "$(candidate_native_addr "$to")" --first-sequence "$first" \
    --records "$records" --batch "$BATCH" --durability quorum \
    --request-timeout-ms 20000 --history "$(history_file "$name")" \
    > "$WORKDIR/logs/$name.log" 2>&1
}

# send_until_acknowledged <what fails> <send's arguments...>
send_until_acknowledged() {
  local what="$1" deadline=$((SECONDS + LEAD_SECONDS))
  shift
  until send "$@"; do
    [[ $SECONDS -lt $deadline ]] \
      || fail "$what within ${LEAD_SECONDS}s: $(tail -1 "$WORKDIR/logs/$1.log")"
    sleep 0.5
  done
}

# leave_on_one_disk <record's name> <candidate> <producer-epoch> <sequence>:
# send a record to a leader whose followers are both dead.
leave_on_one_disk() {
  if send "$@"; then
    fail "$1 was acknowledged by candidate $2 with both followers dead"
  fi
  local held
  held="$(sample_metric "$(metrics_of "$2")" vtop_broker_local_committed_offset)" || held=""
  [[ "$held" == $((SHARED + 1)) ]] \
    || not_reached "candidate $2 holds ${held:-an unknown number of} records after it was sent \
$1, not $((SHARED + 1)): $(tail -1 "$WORKDIR/logs/$1.log")"
}

not_reached() {
  log "RESULT seed=$SEED rival=$RIVAL stored=$STORED a=${A:-?} b=${B:-?} c=${C:-?} (shape not reached)"
  log "SKIP: $*"
  check_control_history
  exit 77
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

# --- 1. r on A alone ----------------------------------------------------------
read -r A EPOCH_1 <<<"$(next_leader 0 "$LEAD_SECONDS" 1 2 3)" || true
[[ -n "$A" ]] || fail "no candidate took the new range within ${LEAD_SECONDS}s"
read -r B C <<<"$(for n in 1 2 3; do [[ $n -ne $A ]] && printf '%s ' "$n"; done)"
send_until_acknowledged "the first $SHARED records were not acknowledged" \
  first "$A" 1 0 "$SHARED"
for n in "$B" "$C"; do
  await_metric_at_least "$(metrics_of "$n")" vtop_broker_local_committed_offset "$SHARED" \
    "candidate $n must hold the first records before it is killed"
done
if [[ "$STORED" == 1 ]]; then
  deadline=$((SECONDS + 20))
  until [[ "$(mark_on_disk "$A")" == "$SHARED" ]]; do
    [[ $SECONDS -lt $deadline ]] \
      || fail "A=$A leads and has not stored its mark of $SHARED within 20s, but $(mark_on_disk "$A")"
    sleep 0.2
  done
fi
kill9_pid "${PIDS[$B]}"
kill9_pid "${PIDS[$C]}"
leave_on_one_disk r "$A" 1 "$SHARED"
kill9_pid "${PIDS[$A]}"
log "A=$A led at epoch $EPOCH_1 and died with r, which nobody else has"

# --- 2. x on B alone, in the place of r ---------------------------------------
start "$B"
start "$C"
OTHER=$((B + C))
read -r B EPOCH_2 <<<"$(next_leader "$EPOCH_1" "$LEAD_SECONDS" "$B" "$C")" || true
[[ -n "$B" ]] || fail "neither survivor of three took the range within ${LEAD_SECONDS}s"
C=$((OTHER - B))
kill9_pid "${PIDS[$C]}"
if [[ "$RIVAL" == 1 ]]; then
  leave_on_one_disk x "$B" 2 0
fi
kill9_pid "${PIDS[$B]}"
log "B=$B led at epoch $EPOCH_2 with the vote of C=$C and died \
$([[ "$RIVAL" == 1 ]] && echo "with x, which nobody else has" || echo "without a record")"

# --- 3. A leads again -----------------------------------------------------------
# A has been down since, and nobody leads until it is up: it leads with this.
MARK="$(mark_on_disk "$A")" || fail "the mark A=$A left on its disk could not be read"
[[ "$MARK" -le "$SHARED" ]] \
  || fail "A=$A left the mark $MARK, above the $SHARED records a quorum ever stored"
PENDING=$((MARK < SHARED ? 1 : 0))
log "A=$A comes back with the mark $MARK of $SHARED"
start "$A"
start "$C"
read -r LEADS EPOCH_3 <<<"$(next_leader "$EPOCH_2" "$LEAD_SECONDS" "$A" "$C")" || true
[[ -n "$LEADS" ]] || fail "neither A=$A nor C=$C took the range within ${LEAD_SECONDS}s"
[[ "$(entries_at_start "$A")" == $((SHARED + 1)) ]] \
  || not_reached "A=$A came back with $(entries_at_start "$A") records, not $((SHARED + 1))"
[[ "$(entries_at_start "$C")" == "$SHARED" ]] \
  || not_reached "C=$C came back with $(entries_at_start "$C") records, not $SHARED"
[[ "$LEADS" == "$A" ]] \
  || fail "C=$C leads at epoch $EPOCH_3 without r, which A=$A holds and answered with"

# What A shows meanwhile. Noted here and judged after the resend, so that a
# build with the bug is judged by the history checker first.
WRONG=""
# read_from <offset> <log> [option...]: what a reader is told that starts there.
read_from() {
  local from="$1" to="$WORKDIR/logs/$2.log"
  shift 2
  "$VTOP_NODE" verify --client-config "$(emit_client_config_at_epoch "$(epoch_now)")" \
    --addr "$(candidate_native_addr "$A")" --from-offset "$from" --max-offset-gaps 0 "$@" \
    > "$to" 2>&1
}
# told <log> <records>: whether it got exactly these, and then the mark.
told() {
  grep -q "verify_done records=$2 next_offset=$MARK gaps=0 high_watermark=$MARK\$" \
    "$WORKDIR/logs/$1.log"
}
# judge_what_a_shows <before|after>: the gauge, and a reader below the mark and
# at it. It has to ask at the mark: `verify` stops by itself when it has read up
# to the mark it was told.
judge_what_a_shows() {
  local when="$1 the resend" below="read-below-the-mark-$1" at="read-at-the-mark-$1" is
  is="$(sample_metric "$(metrics_of "$A")" vtop_broker_boundary_pending)" || is="unreadable"
  [[ "$is" == "$PENDING" ]] \
    || WRONG+="$when: vtop_broker_boundary_pending is $is, not $PENDING; "
  if [[ "$MARK" -gt 0 ]]; then
    read_from 0 "$below" || true
    told "$below" "$MARK" || WRONG+="$when: a reader did not get the $MARK records below the mark \
and no more: $(tail -1 "$WORKDIR/logs/$below.log"); "
  fi
  if read_from "$MARK" "$at" --verify-content-through 0; then
    if [[ "$PENDING" == 1 ]]; then
      WRONG+="$when: a reader at the mark was told that the log ends: \
$(tail -1 "$WORKDIR/logs/$at.log"); "
    elif ! told "$at" 0; then
      WRONG+="$when: a reader at the end was shown more: $(tail -1 "$WORKDIR/logs/$at.log"); "
    fi
  elif [[ "$PENDING" == 0 ]] || ! grep -q \
    "fetch rejected: Overloaded end of what this leader can show yet" "$WORKDIR/logs/$at.log"; then
    WRONG+="$when: a reader at the mark was refused, and not for a wait: \
$(tail -1 "$WORKDIR/logs/$at.log"); "
  fi
}
judge_what_a_shows before
[[ "$(probe_readyz "$(metrics_of "$A")")" == 200 ]] \
  || WRONG+="the node is not ready, so the write that ends the wait may not reach it; "

# --- 4. r is sent again ---------------------------------------------------------
REFUSED=0
ACKNOWLEDGED=0
deadline=$((SECONDS + LEAD_SECONDS))
while [[ "$REFUSED" -lt 2 ]]; do
  if send r "$A" 1 "$SHARED"; then
    ACKNOWLEDGED=1
    break
  fi
  # Refused before C's session was open is no answer about r.
  if grep -q "stored on a quorum, but written under" "$WORKDIR/logs/r.log"; then
    REFUSED=$((REFUSED + 1))
  fi
  [[ $SECONDS -lt $deadline ]] \
    || fail "A=$A and C=$C are up, and r was neither acknowledged nor refused for what B may \
hold within ${LEAD_SECONDS}s: $(tail -1 "$WORKDIR/logs/r.log")"
  sleep 0.5
done

if [[ "$ACKNOWLEDGED" == 1 ]]; then
  # --- 5, with the bug: B cuts what was acknowledged ---------------------------
  # Together: C may have learned that r is committed, and has it in memory only.
  kill -9 "${PIDS[$A]}" "${PIDS[$C]}" 2> /dev/null || true
  log "A=$A acknowledged r while B=$B may hold another record there; A and C=$C SIGKILLed"
  start "$B"
  start "$C"
  read -r LEADS _ <<<"$(next_leader "$EPOCH_3" "$LEAD_SECONDS" "$B" "$C")" || true
  if [[ -n "$LEADS" ]]; then
    send_until_acknowledged "candidate $LEADS leads and acknowledges nothing" last "$LEADS" 3 0
    # As record_read, but for any bytes: where r was, B serves x.
    "$VTOP_NODE" verify --client-config "$(emit_client_config_at_epoch "$(epoch_now)" 3)" \
      --addr "$(candidate_native_addr "$LEADS")" --expect-at-least 0 --max-offset-gaps 0 \
      --verify-content-through 0 --dump "$(history_file read)" \
      > "$WORKDIR/logs/record-read.log" 2>&1 || true
    check_history
  fi
  fail "r was acknowledged at epoch $EPOCH_3 while the leader of epoch $EPOCH_2 may hold another \
record there (#727); ${LEADS:-nobody} leads after that"
fi
log "r refused twice: $(tail -1 "$WORKDIR/logs/r.log")"
# C has r now. A that lost its lease and took it again has counted r, and waits
# for that: the mark says nothing about this one any more.
if [[ "$(epoch_now)" == "$EPOCH_3" ]]; then
  judge_what_a_shows after
else
  log "A=$A no longer leads at epoch $EPOCH_3: what it shows after the resend is not judged"
fi
# The line an operator is sent to by the alert; the node looks once a second.
deadline=$((SECONDS + 10))
until grep -q "another leader may have written others at the same offsets.* rival_epoch=$EPOCH_2 " \
  "$WORKDIR/logs/data-candidate-$A.log"; do
  if [[ $SECONDS -ge $deadline ]]; then
    WRONG+="its log does not say what it waits for; "
    break
  fi
  sleep 0.2
done
[[ -z "$WRONG" ]] || fail "while r waits, with the mark at $MARK of $SHARED: $WRONG"

# --- 5. what ends the wait --------------------------------------------------------
if [[ "$RIVAL" == 1 ]]; then
  send_until_acknowledged "a new record was not acknowledged" next "$A" 1 $((SHARED + 1))
  send_until_acknowledged "r was not acknowledged after a new record" r "$A" 1 "$SHARED"
  ACKED=$((SHARED + 2))
else
  start "$B"
  send_until_acknowledged "B is back without a record of its own, and r was not acknowledged" \
    r "$A" 1 "$SHARED"
  ACKED=$((SHARED + 1))
  held="$(sample_metric "$(metrics_of "$A")" vtop_broker_local_committed_offset)"
  [[ "$held" == "$ACKED" ]] || fail "A holds $held records: something new was written"
fi
await_metric_equals "$(metrics_of "$A")" vtop_broker_boundary_pending 0 "the wait is over"
await_verified_floor "$(emit_client_config_at_epoch "$(epoch_now)")" "$(candidate_native_addr "$A")" \
  "$ACKED" "$ACKED"
log "all $ACKED records are acknowledged and shown by A=$A"

# --- 6. without A -------------------------------------------------------------------
kill9_pid "${PIDS[$A]}"
[[ "$RIVAL" == 0 ]] || start "$B"
# One identity until it is acknowledged: a record refused here may be on a disk.
LAST=0
SERVED=nobody
serve_and_check() { # <candidate>
  CHAOS_READ_HISTORY="$(history_file read)" await_verified_floor \
    "$(emit_client_config_at_epoch "$(epoch_now)" 3)" "$(candidate_native_addr "$1")" \
    $((ACKED + LAST)) "$ACKED"
  check_history
}
if read -r LEADS _ <<<"$(next_leader "$EPOCH_3" 30 "$B" "$C")" && [[ -n "$LEADS" ]] \
  && send last "$LEADS" 3 "$LAST"; then
  LAST=$((LAST + 1))
  SERVED="$LEADS"
  serve_and_check "$LEADS"
fi
log "without A, $SERVED serves (leads: ${LEADS:-nobody})"

# --- 7. everybody is up -----------------------------------------------------------
start "$A"
deadline=$((SECONDS + LEAD_SECONDS))
while :; do
  if read -r LEADS EPOCH_5 <<<"$(next_leader "$EPOCH_3" 5 1 2 3)" && [[ -n "$LEADS" ]] \
    && send last "$LEADS" 3 "$LAST"; then
    break
  fi
  [[ $SECONDS -lt $deadline ]] \
    || fail "every node is up and no leader served quorum produce within ${LEAD_SECONDS}s (last \
leader ${LEADS:-none}): $(tail -1 "$WORKDIR/logs/last.log" 2> /dev/null)"
  sleep 0.5
done
LAST=$((LAST + 1))
serve_and_check "$LEADS"
log "all $ACKED acknowledged records read back byte-exact from candidate $LEADS"
log "RESULT seed=$SEED rival=$RIVAL stored=$STORED a=$A b=$B c=$C mark=$MARK epochs=$EPOCH_1,$EPOCH_2,$EPOCH_3,$EPOCH_5 \
refused=$REFUSED served_without_a=$SERVED serving=$LEADS"
