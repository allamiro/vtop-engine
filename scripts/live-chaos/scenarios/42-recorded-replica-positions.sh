#!/usr/bin/env bash
# Scenario 42: what the leaders recorded in metadata keeps a replica from leading
# without acknowledged records, until an operator gives them up.
#
# System model: that of scenario 41, with more than one disk that goes back to an older
# copy or is gone (docs/operate/lost-replica-disk.md). Three candidates over TLS, on a
# v1 range. They start on a new cluster, and it is raised to the level that records
# replica positions while they run. The range changes its leader once after that: one
# that was told that metadata takes no positions asks again after five minutes only.
#
#   1. A leads. C is killed, its directory is copied, and it comes back. More records
#      are acknowledged by all three, and metadata has them as confirmed by B and C;
#   2. all three are killed, and C's directory is replaced by the copy. B, which has
#      every record, and C start. C holds less than it confirmed, so it does not count,
#      and the two wait. Then A starts;
#   3. the disks of both followers are copied, and more records are acknowledged by all
#      three. All are killed, the leader's disk is gone, and the other two are put back
#      to the copies. They hold the same records and are a majority, and nobody has the
#      last records. An operator asks what is lost, and runs the command that it printed.
#
# Invariants:
#   * SAFETY, 2: C never leads, and neither does B with C's answer alone. With A back,
#     one that has every record leads, each acknowledged record is read back byte-exact,
#     C takes what it lacked, and a quorum produce goes on.
#   * HISTORY (#728): as in 41, both history checkers pass. Judged before 3, which loses
#     acknowledged records.
#   * SAFETY, 3: nobody leads before the operator has accepted the loss. What is printed
#     is the loss: how many records, and from which offset on.
#   * LIVENESS, 3: then the replica that the operator named leads. Metadata shows the
#     promotion as ATTESTED, with the mark that was given up. Every record that was not
#     given up is read back byte-exact. The leader fills the replica with the new disk,
#     and a quorum produce goes on.
#
# The control: CHAOS_FEATURE_LEVEL=11 runs the same steps without recorded positions. It
# has to fail in 3, where one of the two leads without the last records.
source "$(dirname "${BASH_SOURCE[0]}")/../lib.sh"

export CHAOS_SEGMENT_FORMAT=v1

require_binaries
init_workdir

SHARED=50
MORE=50
AFTER=10
LAST=50
BATCH=10
LEVEL="${CHAOS_FEATURE_LEVEL:-12}"
POSITIONS_LEVEL=12
LEAD_SECONDS=$((2 * LEASE_DURATION_MS / 1000 + ELECTION_TIMEOUT_SECONDS))
# For how long nobody may lead, after the first refusal.
NOBODY_SECONDS=$((4 * LEASE_DURATION_MS / 1000))

records_positions() { [[ "$LEVEL" -ge "$POSITIONS_LEVEL" ]]; }
metrics_of() { data_metrics_addr $(($1 + 10)); }
log_of() { echo "$WORKDIR/logs/data-candidate-$1.log"; }
uuid_of() {
  local uuid
  read -r uuid _ <<<"$(candidate_identity "$1")"
  echo "$uuid"
}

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
      sed -n "/data_node_role_changed/s/^/$n /p" "$(log_of "$n")"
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
  echo "[42-recorded-replica-positions] the range's lease could not be read in 10 attempts" >&2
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

# await_held <records> <candidate...>: until each has them on its disk and knows that
# they were acknowledged.
await_held() {
  local records="$1" n
  shift
  for n in "$@"; do
    await_metric_at_least "$(metrics_of "$n")" vtop_broker_local_committed_offset "$records" \
      "candidate $n must hold $records records"
    await_metric_at_least "$(metrics_of "$n")" vtop_broker_cluster_committed_offset "$records" \
      "candidate $n must know that $records records were acknowledged"
  done
}

# await_recorded <offset> <candidate...>: until metadata has the mark at <offset>, and
# as much as confirmed by each candidate. Below the level there is nothing to wait for.
await_recorded() {
  local offset="$1" n uuids=() out="$WORKDIR/positions.json" deadline=$((SECONDS + LEAD_SECONDS))
  shift
  records_positions || return 0
  for n in "$@"; do uuids+=("$(uuid_of "$n")"); done
  until meta_admin_leader "$LEADER_ID" replica-positions \
      --topic-uuid "$TOPIC_UUID" --range-uuid "$RANGE_ID" > "$out" 2> "$out.err" \
    && python3 - "$out" "$offset" "${uuids[@]}" <<'PY'
import json, sys
found = json.load(open(sys.argv[1]))["positions"]
offset, nodes = int(sys.argv[2]), sys.argv[3:]
confirmed = {it["node_uuid"]: it["offset"] for it in found["replicas"]} if found else {}
ok = found and found["mark"]["offset"] == offset
sys.exit(0 if ok and all(confirmed.get(node, 0) >= offset for node in nodes) else 1)
PY
  do
    [[ $SECONDS -lt $deadline ]] \
      || fail "metadata does not have offset $offset as confirmed by candidates $* within \
${LEAD_SECONDS}s: $(cat "$out" "$out.err")"
    sleep 0.5
  done
  log "metadata has the mark at $offset, confirmed by candidates $*"
}

# Raise the feature level. Metadata refuses it until every data node has reported what
# it runs, which they do with their next renewal or look at the lease.
raise_to() {
  local out deadline=$((SECONDS + LEAD_SECONDS))
  until out="$(meta_admin_leader "$LEADER_ID" enable-features --level "$1" 2>&1)"; do
    [[ $SECONDS -lt $deadline ]] || fail "the level was not raised to $1 within ${LEAD_SECONDS}s: $out"
    sleep 0.5
  done
  log "feature level $1"
}

# said_since <epoch> <pattern> <log...>: one of the logs has <pattern> in a line about a
# newer epoch. A log goes on after a restart, so it has the lines of earlier steps too.
said_since() {
  local after="$1" pattern="$2"
  shift 2
  sed -n "/$pattern/s/.*fencing_epoch=\([0-9]*\).*/\1/p" "$@" \
    | awk -v after="$after" '$1 > after { found = 1 } END { exit !found }'
}

# nobody_leads <epoch> <pattern> <candidate...>: one of the candidates says <pattern>,
# and none of them leads at a newer epoch until NOBODY_SECONDS after that. If one does,
# LED is "<candidate> <epoch>".
nobody_leads() {
  local after="$1" pattern="$2" n logs=() deadline=$((SECONDS + LEAD_SECONDS))
  shift 2
  for n in "$@"; do logs+=("$(log_of "$n")"); done
  until said_since "$after" "$pattern" "${logs[@]}"; do
    LED="$(next_leader "$after" 0 "$@")" && return 1
    [[ $SECONDS -lt $deadline ]] \
      || fail "none of candidates $* says [$pattern] within ${LEAD_SECONDS}s: $(tail -qn 2 "${logs[@]}")"
    sleep 0.2
  done
  ! LED="$(next_leader "$after" "$NOBODY_SECONDS" "$@")"
}

# replace_disk <candidate> <copy>: its directory becomes the older copy.
replace_disk() {
  rm -rf "$WORKDIR/data-candidate-$1" || fail "could not remove the directory of candidate $1"
  mv "$2" "$WORKDIR/data-candidate-$1" || fail "could not put the copy in its place"
}
copy_disk() { cp -R "$WORKDIR/data-candidate-$1" "$2" || fail "could not copy the directory of candidate $1"; }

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
for n in 1 2 3; do CONTROL_NODES+=("candidate-$n=$(metrics_of "$n")=$(uuid_of "$n")"); done
control_history_start 1 2 3 -- "${CONTROL_NODES[@]}"

# --- the level is raised while the range is led --------------------------------
read -r C EPOCH_0 <<<"$(next_leader 0 "$LEAD_SECONDS" 1 2 3)" || true
[[ -n "$C" ]] || fail "no candidate took the new range within ${LEAD_SECONDS}s"
send first "$C" 0 "$SHARED"
await_held "$SHARED" 1 2 3
# Level 7 is where data nodes begin to report what they run, and a raise above it waits
# for that.
raise_to 7
raise_to "$LEVEL"
kill9_pid "${PIDS[$C]}"
mapfile -t OTHERS < <(for n in 1 2 3; do [[ $n -ne $C ]] && echo "$n"; done)
read -r A EPOCH_1 <<<"$(next_leader "$EPOCH_0" "$LEAD_SECONDS" "${OTHERS[@]}")" || true
[[ -n "$A" ]] || fail "nobody took the range over within ${LEAD_SECONDS}s"
B=$((6 - A - C))
start "$C"
await_held "$SHARED" "$B" "$C"
await_recorded "$SHARED" "$B" "$C"
log "A=$A leads at epoch $EPOCH_1, B=$B and C=$C follow, and all hold $SHARED records"

# --- 1. a copy of C's disk, and more is acknowledged by all ---------------------
kill9_pid "${PIDS[$C]}"
copy_disk "$C" "$WORKDIR/old-copy"
start "$C"
send more "$A" "$SHARED" "$MORE"
HELD=$((SHARED + MORE))
await_held "$HELD" "$B" "$C"
await_recorded "$HELD" "$B" "$C"

# --- 2. C goes back to the copy, and A is down -----------------------------------
for n in 1 2 3; do kill9_pid "${PIDS[$n]}"; done
replace_disk "$C" "$WORKDIR/old-copy"
start "$B"
start "$C"
LED=""
if nobody_leads "$EPOCH_1" "refusing promotion: the replicas in behind hold less than they" "$B" "$C"; then
  log "B=$B and C=$C wait: C holds less than it confirmed, so it does not count for B"
elif [[ "${LED% *}" == "$C" ]]; then
  fail "LOST: C=$C leads at epoch ${LED#* } with $SHARED of $HELD acknowledged records"
elif records_positions; then
  fail "B=$B leads at epoch ${LED#* } with the answer of C=$C alone, which lost records"
else
  log "level $LEVEL: B=$B leads at epoch ${LED#* } with the answer of C=$C, which lost records"
fi
start "$A"
read -r LEADS EPOCH_2 <<<"$(next_leader "$EPOCH_1" "$((2 * LEAD_SECONDS))" 1 2 3)" || true
[[ -n "$LEADS" ]] || fail "A=$A and B=$B have every record, and nobody leads"
[[ "$LEADS" != "$C" ]] || fail "LOST: C=$C leads at epoch $EPOCH_2 without the records of A and B"
log "candidate $LEADS leads at epoch $EPOCH_2"

send after "$LEADS" "$HELD" "$AFTER"
ALL=$((HELD + AFTER))
await_held "$ALL" "$A" "$B" "$C"
EPOCH_READ="$(epoch_now)" || fail "the range's epoch could not be read"
CHAOS_READ_HISTORY="$(history_file read)" await_verified_floor \
  "$(emit_client_config_at_epoch "$EPOCH_READ")" \
  "$(candidate_native_addr "$LEADS")" "$ALL" "$ALL"
check_history
log "all $ALL acknowledged records read back byte-exact from candidate $LEADS, and C=$C has them"

# --- 3. no disk has the last records any more ---------------------------------------
GONE="$LEADS"
mapfile -t LEFT < <(for n in 1 2 3; do [[ $n -ne $GONE ]] && echo "$n"; done)
NAMED="${LEFT[0]}"
OTHER="${LEFT[1]}"
for n in "${LEFT[@]}"; do
  kill9_pid "${PIDS[$n]}"
  copy_disk "$n" "$WORKDIR/old-copy-$n"
  start "$n"
done
send last "$GONE" "$ALL" "$LAST"
LOST=$((ALL + LAST))
await_held "$LOST" "$NAMED" "$OTHER"
await_recorded "$LOST" "$NAMED" "$OTHER"
EPOCH_3="$(epoch_now)" || fail "the range's epoch could not be read"
for n in 1 2 3; do kill9_pid "${PIDS[$n]}"; done
rm -rf "$WORKDIR/data-candidate-$GONE"
for n in "${LEFT[@]}"; do
  replace_disk "$n" "$WORKDIR/old-copy-$n"
  start "$n"
done
log "the disk of candidate $GONE is gone, and $NAMED and $OTHER are back at $ALL of $LOST records"
nobody_leads "$EPOCH_3" "refusing promotion: " "$NAMED" "$OTHER" \
  || fail "LOST: candidate ${LED% *} leads at epoch ${LED#* } with $ALL of $LOST acknowledged records, \
and nobody was asked"
log "nobody leads without the last $LAST records"

REPLICAS="$(emit_node_status_config)"
ADMIN="$(emit_leader_admin_config "$LEADER_ID")"
PREVIEW="$WORKDIR/logs/preview.log"
"$VTOPCTL" node accept-lost-records --meta-config "$ADMIN" --topic "$TOPIC_UUID" \
  --range "$RANGE_ID" --replica "$(uuid_of "$NAMED")" --replicas "$REPLICAS" \
  > "$PREVIEW" 2>&1 || fail "what is lost was not shown: $(cat "$PREVIEW")"
for said in \
  "$(uuid_of "$NAMED") ends at offset $ALL: at least $LAST acknowledged record(s), from offset $ALL to $((LOST - 1)), are lost" \
  "$(uuid_of "$GONE") did not say what it holds: it may hold the records" \
  "nothing was recorded"; do
  grep -qF "$said" "$PREVIEW" || fail "the command does not say [$said]: $(cat "$PREVIEW")"
done
ACCEPT="$(sed -n 's/^To accept the loss: //p' "$PREVIEW")"
[[ "$ACCEPT" == "vtopctl node accept-lost-records "* ]] \
  || fail "no command was printed: $(cat "$PREVIEW")"
log "an operator runs: $ACCEPT"
# As it was printed, by a shell that finds vtopctl.
PATH="$(cd "$(dirname "$VTOPCTL")" && pwd):$PATH" USER="${USER:-oncall}" bash -c "$ACCEPT" \
  > "$WORKDIR/logs/accept.log" 2>&1 \
  || fail "the printed command failed: $(cat "$WORKDIR/logs/accept.log")"

read -r LEADS EPOCH_4 <<<"$(next_leader "$EPOCH_3" "$((2 * LEAD_SECONDS))" "$NAMED" "$OTHER")" || true
[[ -n "$LEADS" ]] || fail "the loss was accepted for candidate $NAMED, and it does not lead"
[[ "$LEADS" == "$NAMED" ]] \
  || fail "the loss was accepted for candidate $NAMED, and candidate $LEADS leads at epoch $EPOCH_4"
CHAIN="$WORKDIR/logs/transitions.log"
deadline=$((SECONDS + PROGRESS_TIMEOUT_SECONDS))
until "$VTOPCTL" meta transitions --config "$ADMIN" --topic-uuid "$TOPIC_UUID" \
    --range-uuid "$RANGE_ID" > "$CHAIN" 2>&1 \
  && grep -q "ATTESTED.*replica=$(uuid_of "$NAMED") .*every record below offset $LOST of epoch .* was confirmed by a majority" \
    "$CHAIN"; do
  [[ $SECONDS -lt $deadline ]] \
    || fail "metadata does not show the promotion as ATTESTED with the mark $LOST: $(tail -3 "$CHAIN")"
  sleep 0.5
done
log "candidate $NAMED leads at epoch $EPOCH_4, ATTESTED, with $LAST records given up"

# The third replica comes back on a new, empty disk, as the documentation says: after the
# loss was accepted.
start "$GONE"
send instead "$NAMED" "$ALL" "$AFTER"
await_held "$((ALL + AFTER))" "$NAMED" "$OTHER" "$GONE"
await_recorded "$((ALL + AFTER))" "$OTHER" "$GONE"
EPOCH_READ="$(epoch_now)" || fail "the range's epoch could not be read"
await_verified_floor "$(emit_client_config_at_epoch "$EPOCH_READ")" \
  "$(candidate_native_addr "$NAMED")" "$((ALL + AFTER))" "$((ALL + AFTER))"
log "the $ALL records that were not given up and $AFTER new ones read back byte-exact"
log "RESULT level=$LEVEL a=$A b=$B c=$C gone=$GONE named=$NAMED epochs=$EPOCH_0,$EPOCH_1,$EPOCH_2,$EPOCH_3,$EPOCH_4"
