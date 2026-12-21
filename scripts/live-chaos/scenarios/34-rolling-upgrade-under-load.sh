#!/usr/bin/env bash
# Scenario 34 — a rolling upgrade of the whole cluster, from released binaries
# to this build, under a producer that never stops (#743, row C4 of the 1.0
# release gate, #714).
#
# System model: crash-recovery processes, a partially synchronous network
# (loopback), honest nodes. The only "fault" is the operator's: every process
# is stopped with SIGTERM and started again on a newer binary over the same
# data directory, one at a time, the way a StatefulSet rolls a cluster
# (highest ordinal first), while the load runs.
#
# The cluster: three metadata voters (`vtop-node meta`) and three data nodes
# that are candidates for one replicated range (`role: candidate`, #284), on
# the OLDEST release of CHAOS_UPGRADE_FROM, at that release's highest feature
# level. A native producer writes to whichever candidate holds the range, at
# a fixed rate, for the whole run: one session after another, each under a new
# producer epoch (the cluster soak's producer, #727), every batch recorded in
# the operation history (#728).
#
# Then each hop: the voters roll to the next release, then the candidates;
# the tier is raised to that release's highest feature level; and the next
# hop starts. The last hop is to this build. A hop is never more than one
# minor: a rolling fleet that mixes N-2 and N is not supported
# (docs/reference/compatibility.md, "Upgrade"), so N-2 reaches this build
# through N-1, two rolling upgrades under one load.
#
# Invariants:
#   safety   no acknowledged record is lost, rewritten, duplicated or
#            reordered, and nothing visible was never written: the history
#            checker (scripts/live-chaos/history/check_history.py) over every
#            batch the producer sent and a final read of the whole range,
#            byte for byte (each value is checked against the producer's
#            value for its sequence)
#   safety   one Raft leader per term, one lease holder and one acting
#            data-plane leader per epoch, linearizable lease reads, a deposed
#            leader stopping by its lease's deadline: the control-plane
#            checker (check_control.py) over the whole run
#   safety   every replica's segments, written by every release in the chain,
#            verify under this build (`vtopctl segment verify --require self`)
#   liveness after every node's restart the producer is acknowledged again
#            (CHAOS_UPGRADE_STEP_RECORDS more records within
#            CHAOS_UPGRADE_STEP_TIMEOUT_SECONDS), a metadata write commits, and
#            the restarted node catches up before the next one stops
#   liveness at the end the tier runs this build's highest feature level, a
#            metadata write commits at it, every data node reports this
#            build's release, and the producer is acknowledged after the raise
#
# Required: CHAOS_UPGRADE_FROM, the released vtop-node binaries to roll
# through, oldest first, separated by spaces (CI passes the published,
# signature-checked archives: scripts/compat/fetch-release.sh). Each
# release's highest feature level is read from its tag's source
# (crates/vtop-meta/src/command.rs), so the tags must be in this clone.
# This build's vtopctl drives the metadata tier throughout (as scenario 22
# does), and this build's vtop-node is the client.
#
# Without CHAOS_UPGRADE_FROM the scenario SKIPS (exit 77, which run-all.sh
# reports as SKIP), before the harness is loaded.
#
# Knobs: CHAOS_UPGRADE_RATE (records a second, default 200),
# CHAOS_UPGRADE_STEP_RECORDS (default 200), CHAOS_UPGRADE_STEP_TIMEOUT_SECONDS
# (default 90), CHAOS_UPGRADE_GRACE_SECONDS (how long a SIGTERM is given
# before the SIGKILL a rollout's grace period ends in, default 30).
UPGRADE_FROM="${CHAOS_UPGRADE_FROM:-}"
if [[ -z "$UPGRADE_FROM" ]]; then
  echo "SKIP: set CHAOS_UPGRADE_FROM to the released vtop-node binaries to roll through, oldest first"
  exit 77
fi
source "$(dirname "${BASH_SOURCE[0]}")/../lib.sh"

RATE="${CHAOS_UPGRADE_RATE:-200}"
STEP_RECORDS="${CHAOS_UPGRADE_STEP_RECORDS:-200}"
STEP_TIMEOUT="${CHAOS_UPGRADE_STEP_TIMEOUT_SECONDS:-90}"
GRACE="${CHAOS_UPGRADE_GRACE_SECONDS:-30}"
require_integer_in_range CHAOS_UPGRADE_RATE "$RATE" 10 100000
require_integer_in_range CHAOS_UPGRADE_STEP_RECORDS "$STEP_RECORDS" 1 1000000
require_integer_in_range CHAOS_UPGRADE_STEP_TIMEOUT_SECONDS "$STEP_TIMEOUT" 10 3600
require_integer_in_range CHAOS_UPGRADE_GRACE_SECONDS "$GRACE" 1 600
RATE=$((10#$RATE))
STEP_RECORDS=$((10#$STEP_RECORDS))
STEP_TIMEOUT=$((10#$STEP_TIMEOUT))
GRACE=$((10#$GRACE))
BATCH=20
VALUE_BYTES=128

require_binaries
transport_plaintext && fail "scenario 34 needs TLS: candidates cannot run under CHAOS_TRANSPORT=plaintext"
# Voters restart, so every lease agent must follow the metadata leader; v2
# is the format a replicated range is recommended to use (the soak's choice).
export CHAOS_LEASE_ADMIN_PEERS=1
export CHAOS_SEGMENT_FORMAT=v2

# --- the chain ----------------------------------------------------------------
# STAGE_BIN[i], STAGE_RELEASE[i] and STAGE_LEVEL[i]: what stage i runs, the
# release it reports and the highest feature level it supports. The last
# stage is this build.
feature_level_in() { # <source of crates/vtop-meta/src/command.rs>
  sed -n 's/^pub const SUPPORTED_FEATURE_LEVEL: u32 = \([0-9][0-9]*\);.*/\1/p' <<< "$1"
}
minor_of() { # <release, e.g. 0.11.2 or 0.12.0-rc.1> — echoes "<major> <minor>"
  [[ "$1" =~ ^v?([0-9]+)\.([0-9]+)\. ]] || fail "cannot read a version from '$1'"
  echo "${BASH_REMATCH[1]} ${BASH_REMATCH[2]}"
}
declare -a STAGE_BIN=() STAGE_RELEASE=() STAGE_LEVEL=()
read -r -a FROM_BINS <<< "$UPGRADE_FROM"
for bin in "${FROM_BINS[@]}"; do
  [[ -x "$bin" ]] || fail "CHAOS_UPGRADE_FROM names $bin, which is not executable"
  release="$("$bin" --version | awk '{print $NF}')"
  tag="v${release#v}"
  source_rs="$(git -C "$REPO_ROOT" show "$tag:crates/vtop-meta/src/command.rs" 2>/dev/null)" \
    || fail "the release tag $tag is not in this clone (fetch it): its feature level decides each raise"
  level="$(feature_level_in "$source_rs")"
  [[ -n "$level" ]] || fail "could not read SUPPORTED_FEATURE_LEVEL from $tag"
  STAGE_BIN+=("$bin")
  STAGE_RELEASE+=("${release#v}")
  STAGE_LEVEL+=("$level")
done
STAGE_BIN+=("$VTOP_NODE")
STAGE_RELEASE+=("$("$VTOP_NODE" --version | awk '{print $NF}')")
level="$(feature_level_in "$(cat "$REPO_ROOT/crates/vtop-meta/src/command.rs")")"
[[ -n "$level" ]] || fail "could not read this build's SUPPORTED_FEATURE_LEVEL"
STAGE_LEVEL+=("$level")
REPORT_LEVEL="$(sed -n 's/^pub const NODE_VERSION_REPORTS_FEATURE_LEVEL: u32 = \([0-9][0-9]*\);.*/\1/p' \
  "$REPO_ROOT/crates/vtop-meta/src/command.rs")"
[[ -n "$REPORT_LEVEL" ]] || fail "could not read NODE_VERSION_REPORTS_FEATURE_LEVEL"
LAST=$((${#STAGE_BIN[@]} - 1))
[[ "${STAGE_LEVEL[0]}" -ge "$REPORT_LEVEL" ]] \
  || fail "the oldest release ${STAGE_RELEASE[0]} (level ${STAGE_LEVEL[0]}) predates version reports (level $REPORT_LEVEL); start from a newer one"
# Each hop at most one minor, never backwards.
for ((i = 1; i <= LAST; i++)); do
  read -r prev_major prev_minor <<< "$(minor_of "${STAGE_RELEASE[i - 1]}")"
  read -r next_major next_minor <<< "$(minor_of "${STAGE_RELEASE[i]}")"
  [[ "$prev_major" == "$next_major" && $((next_minor - prev_minor)) -ge 0 && $((next_minor - prev_minor)) -le 1 ]] \
    || fail "the hop ${STAGE_RELEASE[i - 1]} -> ${STAGE_RELEASE[i]} is not a supported rolling upgrade: one minor at most (docs/reference/compatibility.md)"
done
chain=""
for ((i = 0; i <= LAST; i++)); do chain+="${chain:+ -> }${STAGE_RELEASE[i]} (level ${STAGE_LEVEL[i]})"; done

init_workdir
log "rolling $chain, under load"

# Stop a node the way a rollout does: SIGTERM, then SIGKILL once the grace
# period is out (a kubelet's terminationGracePeriodSeconds). A node that needs
# the SIGKILL is reported, not failed: the data must survive either stop.
GRACE_KILLS=0
roll_stop() { # <label> <pid>
  local label="$1" pid="$2" deadline=$((SECONDS + GRACE)) state
  kill -TERM "$pid" 2> /dev/null || true
  while kill -0 "$pid" 2> /dev/null; do
    state="$(ps -o stat= -p "$pid" 2> /dev/null || true)"
    [[ "$state" == Z* ]] && return 0
    if [[ $SECONDS -ge $deadline ]]; then
      log "$label did not stop within ${GRACE}s of SIGTERM; SIGKILL, as a rollout's grace period ends"
      GRACE_KILLS=$((GRACE_KILLS + 1))
      stop_node_now "$pid"
      return 0
    fi
    sleep 0.1
  done
}

# --- metadata-tier helpers ------------------------------------------------------
declare -A META_PID=() CAND_PID=()
start_voter() { # <vtop-node> <id> — echoes the pid
  local id="$2" peer peers=()
  for peer in 1 2 3; do
    [[ "$peer" == "$id" ]] || peers+=("$peer")
  done
  VTOP_NODE="$1" start_meta_node "$id" "${peers[@]}"
}

applied_on() { # <node-id> <seconds>
  local budget=$(($2 > 0 ? $2 : 1))
  timeout --kill-after=1 "$budget" \
    "$VTOPCTL" --json meta status --config "$(emit_admin_config "$1")" 2>/dev/null \
    | python3 -c 'import json,sys; print(json.load(sys.stdin)["last_applied"]["index"])'
}

# Voter <id> reaches the leader's applied index, within the progress deadline.
await_voter_caught_up() { # <id> <label>
  local id="$1" label="$2" target applied deadline=$((SECONDS + PROGRESS_TIMEOUT_SECONDS))
  target="$(applied_on "$(wait_meta_leader 1 2 3)" "$PROGRESS_TIMEOUT_SECONDS")" \
    || fail "$label: the metadata leader did not report its applied index"
  while :; do
    applied="$(applied_on "$id" $((deadline - SECONDS)) || echo 0)"
    [[ "$applied" -ge "$target" ]] && return 0
    [[ $SECONDS -lt $deadline ]] \
      || fail "$label: voter $id applied $applied, the leader $target, ${PROGRESS_TIMEOUT_SECONDS}s after it restarted"
    sleep 0.2
  done
}

# A metadata write commits within the progress deadline (an unbounded call
# would hang on a tier that stopped committing, instead of failing).
META_WRITES=0
commit_meta_write() { # <label>
  local label="$1" leader code=0 suffix
  META_WRITES=$((META_WRITES + 1))
  suffix="$(printf '%02x' "$META_WRITES")"
  leader="$(wait_meta_leader 1 2 3)"
  timeout --kill-after=1 "$PROGRESS_TIMEOUT_SECONDS" \
    "$VTOPCTL" --json meta register-node \
    --node-uuid "cccccccc-0000-0000-0000-0000000000$suffix" \
    --addr "$REGISTER_HOST_PREFIX.$((16#$suffix)):$REGISTER_PORT" \
    --config "$(emit_admin_config "$leader")" > /dev/null 2> "$WORKDIR/logs/meta-write-$suffix.err" || code=$?
  case "$code" in
    0) ;;
    124|137) fail "$label: a metadata write did not commit within ${PROGRESS_TIMEOUT_SECONDS}s (leader $leader)" ;;
    *) fail "$label: a metadata write through leader $leader was refused (exit $code): $(tail -3 "$WORKDIR/logs/meta-write-$suffix.err")" ;;
  esac
}

level_in_force() {
  local leader
  leader="$(wait_meta_leader 1 2 3)" || return 1
  meta_admin_read "$WORKDIR/level-in-force.json" "$leader" node-versions \
    || fail "the tier did not answer node-versions within ${PROGRESS_TIMEOUT_SECONDS}s"
  json_field "$WORKDIR/level-in-force.json" 'd["feature_level"]'
}

# What metadata holds for data node <uuid>: polled until it holds a report of
# <release> (a data node reports on its lease renewal cadence).
await_report() { # <node uuid> <release>
  local uuid="$1" release="$2" deadline=$((SECONDS + PROGRESS_TIMEOUT_SECONDS)) seen="no answer" leader
  while :; do
    leader="$(wait_meta_leader 1 2 3)" || return 1
    seen="$(timeout --kill-after=1 5 "$VTOPCTL" --json meta node-versions \
        --config "$(emit_admin_config "$leader")" 2> /dev/null \
        | python3 -c '
import json, sys
try:
    view = json.load(sys.stdin)
except ValueError:
    sys.exit("no answer")
node = next((n for n in view["nodes"] if n["node_uuid"] == sys.argv[1]), None)
report = node["report"] if node else None
print(report["release"], report["supported_feature_level"]) if report else print("no report")
' "$uuid" 2>&1)" || true
    [[ "$seen" == "$release "* ]] && return 0
    [[ $SECONDS -lt $deadline ]] \
      || fail "data node $uuid did not report release $release within ${PROGRESS_TIMEOUT_SECONDS}s (metadata holds: $seen)"
    sleep 0.5
  done
}

# Raise the tier to <level> when it is below it; the raise must be accepted:
# every voter and every counted data node runs a release that implements it.
raise_to() { # <level> <label>
  local want="$1" label="$2" before out leader
  before="$(level_in_force)"
  if [[ "$before" -ge "$want" ]]; then
    log "$label: the tier is already at level $before (>= $want)"
    return 0
  fi
  leader="$(wait_meta_leader 1 2 3)"
  out="$(meta_admin "$leader" enable-features --level "$want" 2>&1)" \
    || fail "$label: a raise from $before to $want was refused with every node on a release that implements it: $out"
  [[ "$out" == *"\"generation\": $want"* || "$out" == *"\"generation\":$want"* ]] \
    || fail "$label: enable-features did not report level $want: $out"
  log "$label: feature level $before -> $want"
}

# --- data-plane helpers ---------------------------------------------------------
current_lease() { # "<holder-uuid> <epoch>" from whichever metadata node answers
  # One read for both fields: two could pair one lease's holder with the
  # next lease's epoch.
  local lease
  lease="$(lease_field 1,2,3 "f\"{d['lease']['holder_node_uuid']} {d['lease']['fencing_epoch']}\" if d.get('lease') else ''")" \
    || return 1
  [[ -n "$lease" ]] || return 1
  echo "$lease"
}
range_leader() { # the candidate ordinal holding the range
  local holder epoch
  read -r holder epoch < <(current_lease) || return 1
  candidate_by_uuid "$holder" 2> /dev/null
}

acked_total() {
  local total=0 f
  for f in "$WORKDIR"/acked-*; do
    # Not acked-N.tmp: the producer writes the count there and renames it over
    # acked-N, so counting both would add one session twice.
    [[ -f "$f" && "$f" != *.tmp ]] || continue
    total=$((total + $(cat "$f" 2> /dev/null || echo 0)))
  done
  echo "$total"
}

# The producer: one session after another against whoever holds the range,
# each under a new producer epoch (sequences restart at 0 and the previous
# session is fenced), as the cluster soak runs it. A session ends when its
# leader stops or refuses; the next one asks metadata again.
PRODUCE_HISTORY="$(history_file produce)"
producer_loop() {
  local session=0 holder epoch n cfg pid code
  while [[ ! -e "$WORKDIR/stop-producer" ]]; do
    if read -r holder epoch < <(current_lease) && n="$(candidate_by_uuid "$holder" 2> /dev/null)"; then
      session=$((session + 1))
      cfg="$(emit_client_config_at_epoch "$epoch" "$session")"
      [[ -e "$WORKDIR/stop-producer" ]] && break
      echo "session $session: candidate $n at epoch $epoch" >> "$WORKDIR/logs/produce-sessions.log"
      "$VTOP_NODE" produce --client-config "$cfg" --addr "$(candidate_native_addr "$n")" \
        --records 1000000000000 --batch "$BATCH" --value-bytes "$VALUE_BYTES" --rate "$RATE" \
        --durability quorum --request-timeout-ms 10000 \
        --acked-file "$WORKDIR/acked-$session" --history "$PRODUCE_HISTORY" \
        >> "$WORKDIR/logs/produce.log" 2>&1 &
      pid=$!
      echo "$pid" > "$WORKDIR/producer.pid"
      [[ -e "$WORKDIR/stop-producer" ]] && kill "$pid" 2> /dev/null
      code=0
      wait "$pid" || code=$?
      echo "session $session: exit $code, acked $(cat "$WORKDIR/acked-$session" 2> /dev/null || echo 0)" \
        >> "$WORKDIR/logs/produce-sessions.log"
    fi
    sleep 0.5
  done
}

# The producer is acknowledged <records> more times within the step deadline.
await_progress() { # <label> [records]
  local label="$1" want="${2:-$STEP_RECORDS}" start now deadline=$((SECONDS + STEP_TIMEOUT))
  start="$(acked_total)"
  while :; do
    now="$(acked_total)"
    (( now - start >= want )) && break
    kill -0 "$PRODUCER_LOOP_PID" 2> /dev/null || fail "$label: the producer loop stopped"
    [[ $SECONDS -lt $deadline ]] \
      || fail "$label: the producer was acknowledged $((now - start)) more time(s) in ${STEP_TIMEOUT}s, not $want (holder: $(range_leader || echo none); last sessions: $(tail -3 "$WORKDIR/logs/produce-sessions.log" | tr '\n' ' '))"
    sleep 0.2
  done
  log "$label: $((now - start)) more records acknowledged ($now in all)"
}

# Candidate <n> holds what the range committed when it came back: its local
# committed offset reaches the leader's published mark, read once the range
# has a leader again. A rolling upgrade waits for this before it stops the
# next replica, or the next stop leaves the range one replica short.
await_candidate_in_sync() { # <n> <label>
  local n="$1" label="$2" leader target have deadline=$((SECONDS + STEP_TIMEOUT))
  until leader="$(range_leader)" && [[ -n "$leader" ]]; do
    [[ $SECONDS -lt $deadline ]] || fail "$label: no candidate holds the range ${STEP_TIMEOUT}s after candidate $n restarted"
    sleep 0.5
  done
  target="$(sample_metric "$(data_metrics_addr $((leader + 10)))" vtop_broker_cluster_committed_offset)" \
    || fail "$label: the leader (candidate $leader) published no committed offset"
  [[ "$leader" == "$n" ]] && return 0
  while :; do
    have="$(metric_value "$(data_metrics_addr $((n + 10)))" vtop_broker_local_committed_offset 2> /dev/null || echo -1)"
    (( ${have%.*} >= ${target%.*} )) && return 0
    [[ $SECONDS -lt $deadline ]] \
      || fail "$label: candidate $n holds offset $have, the leader (candidate $leader) had published $target"
    sleep 0.5
  done
}

# --- bring up on the oldest release ----------------------------------------------
for id in 1 2 3; do
  META_PID[$id]="$(start_voter "${STAGE_BIN[0]}" "$id")"
done
meta_admin 1 init --members 1,2,3 > /dev/null
META_LEADER_ID="$(wait_meta_leader 1 2 3)"
meta_admin "$META_LEADER_ID" create-topic \
  --name "$TOPIC" --topic-uuid "$TOPIC_UUID" --root-range-uuid "$RANGE_ID" > /dev/null \
  || fail "could not create the topic in metadata"
for n in 1 2 3; do
  read -r uuid _ <<< "$(candidate_identity "$n")"
  meta_admin "$META_LEADER_ID" register-node \
    --node-uuid "$uuid" --addr "$REGISTER_HOST_PREFIX.1:$REGISTER_PORT" > /dev/null \
    || fail "could not register data node $uuid"
done
# The level at which data nodes report what they run is raised on the
# metadata tier's word alone; then the candidates start and report.
raise_to "$REPORT_LEVEL" "bring-up"
for n in 1 2 3; do
  CAND_PID[$n]="$(VTOP_NODE="${STAGE_BIN[0]}" start_candidate "$n" "$META_LEADER_ID")"
done
read -r HOLDER EPOCH <<< "$(await_any_lease_holder 1,2,3)"
log "${STAGE_RELEASE[0]}: three voters and three candidates up; candidate $(candidate_by_uuid "$HOLDER") holds the range at epoch $EPOCH"
for n in 1 2 3; do
  read -r uuid _ <<< "$(candidate_identity "$n")"
  await_report "$uuid" "${STAGE_RELEASE[0]}"
done
# An operator on a release runs its highest level before the next upgrade.
raise_to "${STAGE_LEVEL[0]}" "${STAGE_RELEASE[0]}"

# Who led, recorded from here to the end (#728), with this build's vtopctl.
CONTROL_NODES=()
for n in 1 2 3; do
  read -r uuid _ <<< "$(candidate_identity "$n")"
  CONTROL_NODES+=("candidate-$n=$(data_metrics_addr $((n + 10)))=$uuid")
done
control_history_start 1 2 3 -- "${CONTROL_NODES[@]}"

producer_loop &
PRODUCER_LOOP_PID=$!
echo "$PRODUCER_LOOP_PID" >> "$WORKDIR/pids"
await_progress "load on ${STAGE_RELEASE[0]}"

# --- the hops ----------------------------------------------------------------------
STEPS=0
for ((stage = 1; stage <= LAST; stage++)); do
  to_bin="${STAGE_BIN[stage]}" to="${STAGE_RELEASE[stage]}" from="${STAGE_RELEASE[stage - 1]}"
  log "hop $stage of $LAST: $from -> $to"
  # The voters, highest ordinal first.
  for id in 3 2 1; do
    led="$(wait_meta_leader 1 2 3)"
    roll_stop "meta-$id ($from)" "${META_PID[$id]}"
    META_PID[$id]="$(start_voter "$to_bin" "$id")"
    await_voter_caught_up "$id" "voter $id on $to"
    commit_meta_write "voter $id on $to"
    await_progress "voter $id on $to (the metadata leader was voter $led)"
    STEPS=$((STEPS + 1))
  done
  # The candidates, highest ordinal first, whoever holds the range.
  for n in 3 2 1; do
    holder="$(range_leader || echo none)"
    roll_stop "candidate-$n ($from)" "${CAND_PID[$n]}"
    CAND_PID[$n]="$(VTOP_NODE="$to_bin" start_candidate "$n" 1)"
    await_candidate_in_sync "$n" "candidate $n on $to"
    commit_meta_write "candidate $n on $to"
    await_progress "candidate $n on $to (the range was held by candidate $holder)"
    STEPS=$((STEPS + 1))
  done
  for n in 1 2 3; do
    read -r uuid _ <<< "$(candidate_identity "$n")"
    await_report "$uuid" "$to"
  done
  raise_to "${STAGE_LEVEL[stage]}" "$to"
  commit_meta_write "after the hop to $to"
  await_progress "after the hop to $to"
done

# --- the end: this build, at its highest level -------------------------------------
LEVEL_AFTER="$(level_in_force)"
[[ "$LEVEL_AFTER" == "${STAGE_LEVEL[LAST]}" ]] \
  || fail "the tier ends at feature level $LEVEL_AFTER, not this build's ${STAGE_LEVEL[LAST]}"
log "the tier runs ${STAGE_RELEASE[LAST]} at feature level $LEVEL_AFTER after $STEPS rolling restarts"

touch "$WORKDIR/stop-producer"
deadline=$((SECONDS + 60))
while kill -0 "$PRODUCER_LOOP_PID" 2> /dev/null; do
  pkill -TERM -P "$PRODUCER_LOOP_PID" 2> /dev/null || true
  [[ $SECONDS -lt $deadline ]] || fail "the producer did not stop within 60s; the final read would overlap production"
  sleep 0.5
done
wait "$PRODUCER_LOOP_PID" 2> /dev/null || true
ACKED="$(acked_total)"
SESSIONS="$(grep -c ': exit ' "$WORKDIR/logs/produce-sessions.log" || true)"
log "the producer stopped: $ACKED records acknowledged over $SESSIONS sessions"

# The final read: the whole range, from the leader, byte-checked by the
# history checker. Retried until it covers every acknowledged record; every
# attempt that reads to the watermark is a read the checker judges too.
LEADER_N="$(range_leader)" || fail "no candidate holds the range after the load stopped"
read -r _ EPOCH <<< "$(current_lease)"
deadline=$((SECONDS + PROGRESS_TIMEOUT_SECONDS))
until timeout --kill-after=5 60 "$VTOP_NODE" verify --client-config "$(emit_client_config_at_epoch "$EPOCH" 1)" \
  --addr "$(candidate_native_addr "$LEADER_N")" --expect-at-least "$ACKED" --verify-content-through 0 \
  --max-offset-gaps 1000000000000 --value-bytes "$VALUE_BYTES" \
  --dump "$(history_file read)" > "$WORKDIR/logs/final-read.log" 2>&1; do
  [[ $SECONDS -lt $deadline ]] \
    || fail "the final read never covered the $ACKED acknowledged records: $(tail -3 "$WORKDIR/logs/final-read.log")"
  sleep 1
done
log "final read through candidate $LEADER_N: $(grep -o 'high_watermark=[0-9]*' "$WORKDIR/logs/final-read.log" | tail -1)"
check_history

# Every replica holds what the range committed, then every segment every
# release wrote verifies under this build.
target="$(sample_metric "$(data_metrics_addr $((LEADER_N + 10)))" vtop_broker_cluster_committed_offset)" \
  || fail "the leader published no committed offset at the end"
for n in 1 2 3; do
  deadline=$((SECONDS + PROGRESS_TIMEOUT_SECONDS))
  until have="$(metric_value "$(data_metrics_addr $((n + 10)))" vtop_broker_local_committed_offset 2> /dev/null)" \
    && (( ${have%.*} >= ${target%.*} )); do
    [[ $SECONDS -lt $deadline ]] || fail "candidate $n holds ${have:-?} at the end, the leader published $target"
    sleep 0.5
  done
done
control_history_stop
for n in 1 2 3; do
  roll_stop "candidate-$n" "${CAND_PID[$n]}"
done
for n in 1 2 3; do
  seal_and_verify_active "candidate-$n" "$WORKDIR/data-candidate-$n"
done
log "rolled $chain under load: $ACKED acknowledged records read back exactly, both histories clean, every replica verified; $GRACE_KILLS of $((STEPS + 3)) stops needed the SIGKILL after the grace period"
