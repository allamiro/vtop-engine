#!/usr/bin/env bash
# The operator's repair of a replica whose epoch history broke, done by the
# runbook on real processes (#727).
#
#   scripts/live-chaos/soak/repair-drill.sh RUN_DIR
#
# Three metadata nodes and three data candidates, under a producer that does
# not stop for the repair. The drill passes when
#
#   1. a replica whose epoch history is marked broken gets no replication
#      session: it stops at an offset while the range goes on, and restarting
#      it does not help;
#   2. `vtopctl node repair`, as docs/operate/runbooks.md (VtopEpochHistoryBroken)
#      gives it, rebuilds that replica from the live leader into a new, empty
#      directory, with the replica stopped and the range serving. The copy
#      reaches every record acknowledged before the command, which is what
#      `--seal-tail` is for, and carries the leader's epoch history, two
#      epochs here. It is held to what metadata records (`--meta-config`): from
#      a node that does not lead, or at an epoch that has passed, it is refused
#      and copies nothing;
#   3. started on that directory, the replica is caught up to the leader;
#   4. with the old leader stopped, it takes the range over, accepts new
#      records, and serves every record that was ever acknowledged (the
#      operation history, #728), and its segments verify.
#
# The break is the mark a node leaves when its epoch history may have a hole
# (`fencing-epochs.broken`, #881), put there while the node is stopped, so the
# drill does not depend on what causes it. v0.12.2 and older left it after any
# failed write to the epoch journal; later releases wait for a full disk
# instead, and still refuse a replica that carries the mark (#727).
#
# It takes a few minutes and needs no namespaces: every node listens on
# loopback. Exit status: 0 it passed, 1 it failed, 2 it could not start.
# shellcheck disable=SC2034 # read by lib.sh
SCENARIO=repair-drill
[[ $# -eq 1 && -n "$1" ]] || { echo "usage: repair-drill.sh RUN_DIR" >&2; exit 2; }
# lib.sh kills what an earlier run's pid file names, so a used directory is
# refused before it is read.
[[ ! -e "$1/pids" ]] || { echo "$1 already holds a run; give the drill a new directory" >&2; exit 2; }
export CHAOS_WORKDIR="$1"
# Small segments, so the repair moves several sealed ones and a tail.
export CHAOS_MAX_SEGMENT_BYTES="${CHAOS_MAX_SEGMENT_BYTES:-65536}"
export CHAOS_MAX_GROUP_BYTES="${CHAOS_MAX_GROUP_BYTES:-16384}"
export CHAOS_MAX_RECORD_BYTES="${CHAOS_MAX_RECORD_BYTES:-4096}"
# shellcheck source=../lib.sh
source "$(dirname "${BASH_SOURCE[0]}")/../lib.sh"

require_binaries
init_workdir

BATCH=10
RATE="${CHAOS_REPAIR_DRILL_RATE:-100}"
# How many records the range takes while the replica is out.
MISSED="${CHAOS_REPAIR_DRILL_MISSED:-1000}"
require_integer_in_range CHAOS_REPAIR_DRILL_RATE "$RATE" 1 100000
require_integer_in_range CHAOS_REPAIR_DRILL_MISSED "$MISSED" "$BATCH" 1000000

metrics_of() { data_metrics_addr $(($1 + 10)); }
committed_at() { sample_metric "$(metrics_of "$1")" vtop_broker_local_committed_offset; }

# start_on <candidate> <label> [data-dir] — start a candidate under its own
# log name, on its usual directory or on the one given.
start_on() {
  local n="$1" label="$2" dir="${3:-}" cfg pid
  cfg="$(emit_candidate_config "$n" "$META_LEADER")"
  if [[ -n "$dir" ]]; then
    sed "s|^data_dir: .*|data_dir: $dir|" "$cfg" | install_config "$cfg.repaired"
    cfg="$cfg.repaired"
  fi
  pid="$(start_node "data-candidate-$n-$label" "data_node_ready" data --config "$cfg")"
  await_ready "$(metrics_of "$n")" "data-candidate-$n-$label"
  echo "$pid"
}

# epoch_history <journal> — its entries as "epoch@start epoch@start ...": ten
# header bytes, then two big-endian u64 for each (vtop-broker's fencing_epochs.rs).
epoch_history() {
  python3 -c '
import struct, sys
data = open(sys.argv[1], "rb").read()
if data[:8] != b"VTOPFNC1" or (len(data) - 10) % 16:
    sys.exit("not a whole epoch journal")
print(*("%d@%d" % entry for entry in struct.iter_unpack(">QQ", data[10:])))
' "$1"
}

# produce_until <config> <addr> <records> <acked-file> <history> — retried: the
# followers learn a new epoch from their next metadata poll, and refuse before.
produce_until() {
  local deadline=$((SECONDS + PROGRESS_TIMEOUT_SECONDS))
  until "$VTOP_NODE" produce --client-config "$1" --addr "$2" --records "$3" --batch "$BATCH" \
    --durability quorum --acked-file "$4" --history "$5" > "$WORKDIR/logs/produce-once.log" 2>&1; do
    [[ $SECONDS -lt $deadline ]] \
      || fail "no quorum produce succeeded within ${PROGRESS_TIMEOUT_SECONDS}s: $(tail -3 "$WORKDIR/logs/produce-once.log")"
    sleep 0.2
  done
}

# --- the cluster ---------------------------------------------------------------
start_meta_node 1 2 3 > /dev/null
start_meta_node 2 1 3 > /dev/null
start_meta_node 3 1 2 > /dev/null
meta_admin 1 init --members 1,2,3 > /dev/null
META_LEADER="$(wait_meta_leader 1 2 3)"
meta_admin_leader "$META_LEADER" create-topic \
  --name "$TOPIC" --topic-uuid "$TOPIC_UUID" --root-range-uuid "$RANGE_ID" > /dev/null \
  || fail "could not create the topic in metadata"
for node in "$LEADER_UUID" "$FOLLOWER1_UUID" "$FOLLOWER2_UUID"; do
  meta_admin_leader "$META_LEADER" register-node \
    --node-uuid "$node" --addr "$REGISTER_HOST_PREFIX.1:$REGISTER_PORT" > /dev/null \
    || fail "could not register data node $node"
done
PIDS=("")
for n in 1 2 3; do PIDS[n]="$(start_on "$n" first)"; done
read -r HOLDER EPOCH <<< "$(await_any_lease_holder "$META_LEADER")"
FIRST="$(candidate_by_uuid "$HOLDER")"

# A first batch waits for the range to serve. Then the leader is stopped and
# comes back as a follower, so that the range has records of two epochs and the
# history to rebuild has more than one entry.
produce_until "$(emit_client_config_at_epoch "$EPOCH" 1)" "$(candidate_native_addr "$FIRST")" \
  "$BATCH" "$WORKDIR/acked-first" "$(history_file produce-first)"
# One follower is enough for the quorum. If the other one, still without the
# batch, won the lease, its promotion would rightly be refused.
for n in 1 2 3; do
  [[ "$n" != "$FIRST" ]] || continue
  await_metric_at_least "$(metrics_of "$n")" vtop_broker_local_committed_offset "$BATCH" \
    "candidate $n must hold the first batch before the leader stops"
done
stop_node_gracefully "candidate $FIRST (the first leader)" "${PIDS[FIRST]}"
read -r HOLDER _ <<< "$(await_lease_holder_changed "$META_LEADER" "$HOLDER" \
  $((LEASE_DURATION_MS / 1000 + ELECTION_TIMEOUT_SECONDS)))"
PIDS[FIRST]="$(start_on "$FIRST" second)"
LEADER="$(candidate_by_uuid "$HOLDER")"
await_metric_equals "$(metrics_of "$LEADER")" vtop_broker_candidate_leading 1 \
  "the second leader must lead once it holds the lease"
read -r NOW_HOLDER EPOCH <<< "$(await_any_lease_holder "$META_LEADER")"
[[ "$NOW_HOLDER" == "$HOLDER" ]] || fail "the range moved on to $NOW_HOLDER before the drill began"
BROKEN=$((LEADER % 3 + 1))
OTHER=$((6 - LEADER - BROKEN))
read -r BROKEN_UUID BROKEN_CERT <<< "$(candidate_identity "$BROKEN")"
log "candidate $FIRST led first; candidate $LEADER leads at epoch $EPOCH; candidate $BROKEN will break, candidate $OTHER stays"

# One batch waits for the new leader to serve; the load then runs from here to
# the end of the repair, as a producer of its own epoch.
produce_until "$(emit_client_config_at_epoch "$EPOCH" 2)" "$(candidate_native_addr "$LEADER")" \
  "$BATCH" "$WORKDIR/acked-second" "$(history_file produce-second)"
BEFORE_LOAD=$((2 * BATCH))
LOAD_ACKED="$WORKDIR/acked-load"
# Retried within bounds (lib.sh), and only once the broken replica is out
# (replica_out below): from then on one missed metadata read at the other
# follower refuses a batch. Before that a refusal is a finding.
start_retrying_producer produce-load "${PIDS[LEADER]}" "$LOAD_ACKED" 100000000 \
  --client-config "$(emit_client_config_at_epoch "$EPOCH" 3)" \
  --addr "$(candidate_native_addr "$LEADER")" --batch "$BATCH" --rate "$RATE" \
  --durability quorum --history "$(history_file produce-load)"
LOAD=$RETRYING_PRODUCER_PID
await_acked_floor "$LOAD_ACKED" 500 "$LOAD" "$WORKDIR/logs/produce-load.log"
await_metric_at_least "$(metrics_of "$BROKEN")" vtop_broker_local_committed_offset 500 \
  "candidate $BROKEN must follow before it is broken"

# --- 1. broken: it holds records and gets no session ----------------------------
stop_node_gracefully "candidate $BROKEN" "${PIDS[BROKEN]}"
replica_out produce-load
OLD_DIR="$WORKDIR/data-candidate-$BROKEN"
[[ -s "$OLD_DIR/fencing-epochs" ]] \
  || fail "no epoch journal at $OLD_DIR/fencing-epochs; this drill no longer breaks what it means to"
printf 'marked by the repair drill\n' > "$OLD_DIR/fencing-epochs.broken"
PIDS[BROKEN]="$(start_on "$BROKEN" broken)"
await_metric_equals "$(metrics_of "$BROKEN")" vtop_broker_epoch_history_broken 1 \
  "a marked replica must say its history is broken"
await_log_line "$WORKDIR/logs/data-candidate-$LEADER-first.log" "has no epoch history this leader can compare" \
  "the leader must refuse the broken replica a session, and say so"
STUCK="$(committed_at "$BROKEN")" || fail "candidate $BROKEN does not report its offset"
await_acked_floor "$LOAD_ACKED" $(($(cat "$LOAD_ACKED") + MISSED)) "$LOAD" "$WORKDIR/logs/produce-load.log"
STILL="$(committed_at "$BROKEN")" || fail "candidate $BROKEN does not report its offset"
[[ "$STILL" == "$STUCK" ]] \
  || fail "candidate $BROKEN went from $STUCK to $STILL with a broken history: it was given a session"
log "candidate $BROKEN is out: it stands at $STUCK while the range took $MISSED more records"

# --- 2. the runbook's repair, from the live leader ------------------------------
stop_node_gracefully "candidate $BROKEN (broken)" "${PIDS[BROKEN]}"
NODE_CLIENT="$WORKDIR/node-client.yaml"
{
  emit_range_yaml
  echo "ca_cert: $CERTS/ca.pem"
  echo "client_cert: $CERTS/$BROKEN_CERT.pem"
  echo "client_key: $CERTS/$BROKEN_CERT-key.pem"
  echo "replicas:"
  for n in 1 2 3; do
    read -r uuid _ <<< "$(candidate_identity "$n")"
    role=follower
    [[ "$n" != "$LEADER" ]] || role=leader
    echo "  - { node_uuid: $uuid, addr: \"$(replica_addr $((n - 1)))\", server_name: \"localhost\", role: $role }"
  done
} | install_config "$NODE_CLIENT"
# The epoch now, not the one the drill began with.
read -r NOW_HOLDER NOW_EPOCH <<< "$(await_any_lease_holder "$META_LEADER")"
[[ "$NOW_HOLDER $NOW_EPOCH" == "$HOLDER $EPOCH" ]] \
  || fail "the range moved to $NOW_HOLDER at epoch $NOW_EPOCH while one follower was out; the leader was not disturbed"
NEW_DIR="$WORKDIR/data-candidate-$BROKEN-repaired"
# repair_from <source> <epoch> <log>
repair_from() {
  "$VTOPCTL" node repair --config "$NODE_CLIENT" \
    --from "$1" \
    --into "$NEW_DIR" \
    --fencing-epoch "$2" --seal-tail \
    --meta-config "$(emit_leader_admin_config "$META_LEADER")" --topic "$TOPIC_UUID" > "$WORKDIR/logs/$3" 2>&1
}
# What an operator can get wrong: a follower, and the leader's epoch before
# this one. Metadata says so before the leader is asked for anything.
for wrong in "$(candidate_identity "$OTHER" | cut -d' ' -f1) $NOW_EPOCH" "$HOLDER $((NOW_EPOCH - 1))"; do
  read -r source epoch <<< "$wrong"
  code=0
  repair_from "$source" "$epoch" repair-refused.log || code=$?
  if (( code != 1 )) || ! grep -q -- "Repair with --from $HOLDER --fencing-epoch $NOW_EPOCH" "$WORKDIR/logs/repair-refused.log"; then
    fail "a repair from $source at epoch $epoch exited $code and was not refused with the recorded leader: $(tail -5 "$WORKDIR/logs/repair-refused.log")"
  fi
  [[ ! -e "$NEW_DIR" ]] || fail "a refused repair left $NEW_DIR behind"
done
# Every record acknowledged by now is on the leader when it seals its tail.
MUST_HOLD=$((BEFORE_LOAD + $(cat "$LOAD_ACKED")))
code=0
repair_from "$HOLDER" "$NOW_EPOCH" repair.log || code=$?
# 1 is the measured gap the command reports under load: what arrived after the
# seal. The replica gets it from the leader when it starts.
if (( code > 1 )) || ! grep -q "remaining gap" "$WORKDIR/logs/repair.log"; then
  fail "the repair exited $code: $(tail -5 "$WORKDIR/logs/repair.log")"
fi
# How far the COPY reaches. The leader would send a started replica whatever is
# missing, so a repair that copied little shows nowhere else.
REACHED="$(sed -n 's/^ *tail begins at offset: \([0-9][0-9]*\)$/\1/p' "$WORKDIR/logs/repair.log")"
[[ -n "$REACHED" ]] || fail "the repair does not say how far it copied: $(tail -5 "$WORKDIR/logs/repair.log")"
(( REACHED >= MUST_HOLD )) \
  || fail "the repair copied up to offset $REACHED, but $MUST_HOLD records were acknowledged before it began: --seal-tail did not take the leader's tail"
[[ ! -e "$NEW_DIR/fencing-epochs.broken" && -s "$NEW_DIR/fencing-epochs" ]] \
  || fail "the repaired directory has no intact epoch history: $(ls "$NEW_DIR")"
SOURCE_HISTORY="$(epoch_history "$WORKDIR/data-candidate-$LEADER/fencing-epochs")" \
  || fail "the leader's epoch history could not be read"
COPIED_HISTORY="$(epoch_history "$NEW_DIR/fencing-epochs")" \
  || fail "the repaired epoch history could not be read"
[[ "$SOURCE_HISTORY" == *" "* ]] \
  || fail "the leader's history has one entry ($SOURCE_HISTORY); this drill no longer rebuilds what it means to"
[[ "$COPIED_HISTORY" == "$SOURCE_HISTORY" ]] \
  || fail "the repair wrote the epoch history $COPIED_HISTORY, the leader has $SOURCE_HISTORY"
log "repaired (exit $code): the copy reaches offset $REACHED, $MUST_HOLD were acknowledged before it; epoch@start $COPIED_HISTORY, as on the leader"

# --- 3. it rejoins and reaches the leader ----------------------------------------
PIDS[BROKEN]="$(start_on "$BROKEN" repaired "$NEW_DIR")"
AT_START="$(sample_metric "$(metrics_of "$LEADER")" vtop_broker_cluster_committed_offset)" \
  || fail "the leader does not report its committed offset"
await_metric_at_least "$(metrics_of "$BROKEN")" vtop_broker_local_committed_offset "$AT_START" \
  "the repaired replica must be caught up while the load goes on"
await_metric_equals "$(metrics_of "$BROKEN")" vtop_broker_epoch_history_broken 0 \
  "the repaired replica must not call its history broken"
kill -0 "$LOAD" 2> /dev/null \
  || fail "the producer stopped during the repair: $(tail -3 "$WORKDIR/logs/produce-load.log")"
stop_retrying_producer produce-load "$(wall_ms)"
ACKED=$((BEFORE_LOAD + $(cat "$LOAD_ACKED")))
# What the operator waits on (docs/operate/lost-replica-disk.md, step 7): the
# replicas at one offset in one answer of `vtopctl node status`. The producer
# may have been stopped with a batch under way, so the leader can still move
# for a moment.
OTHER_UUID="$(candidate_identity "$OTHER" | cut -d' ' -f1)"
status_of() { sed -n "s/.*$1 .* committed=\([0-9][0-9]*\) .*/\1/p" "$WORKDIR/logs/node-status.log"; }
deadline=$((SECONDS + PROGRESS_TIMEOUT_SECONDS))
while :; do
  code=0
  "$VTOPCTL" node status --config "$NODE_CLIENT" > "$WORKDIR/logs/node-status.log" 2>&1 || code=$?
  END="$(status_of "$HOLDER")"
  (( code == 0 )) && [[ -n "$END" && "$END" -ge "$ACKED" \
    && "$(status_of "$BROKEN_UUID")" == "$END" && "$(status_of "$OTHER_UUID")" == "$END" ]] && break
  [[ $SECONDS -lt $deadline ]] \
    || fail "vtopctl node status (exit $code) never showed every replica at the leader's offset, with $ACKED records acknowledged: $(cat "$WORKDIR/logs/node-status.log")"
  sleep 0.5
done
log "candidate $BROKEN is at the leader's offset $END by vtopctl node status; $ACKED records are acknowledged; $PRODUCER_SUMMARY"

# --- 4. it leads -------------------------------------------------------------------
# The other follower could win the range, and that would prove nothing. So
# metadata has it as draining until the repaired one holds the lease: no node
# that drains is given one. It runs and answers all the while. Were it frozen
# instead, the repaired replica would hear from no majority which epochs were
# used, and would not ask for the lease at all (scenario 23 does the same).
# Its registration is the only change of its record so far.
set_other_state() { # <state> <expected generation>
  meta_admin_leader "$META_LEADER" set-node-state --node-uuid "$OTHER_UUID" \
    --state "$1" --expected-generation "$2" > "$WORKDIR/logs/other-$1.log" 2>&1 \
    || fail "could not make candidate $OTHER $1 in metadata: $(tail -3 "$WORKDIR/logs/other-$1.log")"
}
set_other_state draining 0
stop_node_now "${PIDS[LEADER]}"
# Assigned first: a `fail` inside "$(...)" ends only the subshell.
TAKEN="$(await_lease_holder_changed "$META_LEADER" "$HOLDER" \
  $((LEASE_DURATION_MS / 1000 + ELECTION_TIMEOUT_SECONDS)))" || exit 1
read -r NEW_HOLDER NEW_EPOCH <<< "$TAKEN"
set_other_state active 1
[[ "$NEW_HOLDER" == "$BROKEN_UUID" ]] || fail "$NEW_HOLDER took the range, not the repaired replica $BROKEN_UUID"
await_metric_equals "$(metrics_of "$BROKEN")" vtop_broker_candidate_leading 1 \
  "the repaired replica must lead once it holds the lease"
# Its epoch now: a first promotion that found no majority costs one.
read -r NEW_HOLDER NEW_EPOCH <<< "$(await_any_lease_holder "$META_LEADER")"
[[ "$NEW_HOLDER" == "$BROKEN_UUID" ]] || fail "the repaired replica lost the range again to $NEW_HOLDER"
AFTER_CFG="$(emit_client_config_at_epoch "$NEW_EPOCH" 4)"
produce_until "$AFTER_CFG" "$(candidate_native_addr "$BROKEN")" "$MISSED" "$WORKDIR/acked-after" \
  "$(history_file produce-after)"
log "candidate $BROKEN leads at epoch $NEW_EPOCH and took $MISSED new records under quorum"

# Contents are checked by the history: a record's sequence restarts with each
# producer, so only the first batch's bytes follow from their offsets.
CHAOS_MAX_OFFSET_GAPS="$NEW_EPOCH" CHAOS_READ_HISTORY="$(history_file read)" \
  await_verified_floor "$AFTER_CFG" "$(candidate_native_addr "$BROKEN")" $((ACKED + MISSED)) "$BATCH"
check_history
stop_node_gracefully "candidate $BROKEN (repaired)" "${PIDS[BROKEN]}"
seal_and_verify_active "repaired-replica" "$NEW_DIR"
log "every acknowledged record is served by the repaired replica, and its segments verify"
