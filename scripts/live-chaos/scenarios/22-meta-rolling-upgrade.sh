#!/usr/bin/env bash
# Scenario 22 — a rolling upgrade of the metadata tier, previous release to
# this one (#554).
#
# Three voters start on the PREVIOUS release (CHAOS_OLD_VTOP_NODE) and are
# replaced one at a time by this build, the way a StatefulSet rolls them. The
# hazard: a voter that cannot decode an entry fails the whole AppendEntries
# batch and appends nothing after it, so a new leader that proposed a command
# kind the old voters do not know would stall the tier mid-rollout. This build
# proposes nothing above the cluster's feature level, so at every mixed step
# the tier must keep committing and every voter must converge.
#
# While one voter is still on the previous release, a raise to this build's
# highest feature level - judged on the voters' own answers (#706) - is
# refused and names it, when the previous release cannot vouch for that level:
# it predates the version question (v0.10.1 and older close the connection),
# or it answers with a lower level. When the previous release answers and
# supports every level this build does (v0.10.2 against a build still at 8),
# there is nothing to refuse, and the step says so instead of failing.
#
# After the last voter is replaced, the operator raises the feature level; the
# new record must be readable by every node, including one restarted on it.
#
# Then the data nodes (#634): the upgraded tier lists what each node runs and
# raises the report level, and a leader on this build must replicate to a
# follower on the previous release - which predates the replica version
# handshake - as well as to one on this build.
#
# Last, this build's highest feature level, which includes the level that
# commits an operator's command together with its actor (kind 40, #706):
# - a data node on the previous release reports what it runs, and the raise
#   waits for it when that release does not implement the level (#634);
# - below that level a command is committed bare, and from it every voter's
#   applied audit record names the actor the leader verified, the same on
#   every replica (#850, #940);
# - from the membership-intent level (10, #706) a change of voters is
#   committed after an attributed intent, whose applied record on every voter
#   names the actor;
# - then a rollback. When the previous release implements the level, two
#   voters go back to it, only they can lead, and an attributed entry their
#   leader commits must reach a voter on this build, which names the same
#   actor (kind 40 written by one release, read by the other). When it does
#   not, a voter rolled back refuses the directory, says downgrade is not
#   supported, and changes nothing (the one-way step of
#   docs/reference/compatibility.md, #743). When the previous release
#   implements the attributed level but not this build's highest (v0.11.x and
#   v0.12.x at 9 under a build at 10), the cluster is first raised to the
#   previous release's level and rolled back at it - a normal downgrade -
#   before the one-way raise. The tier ends on this build.
#
# Required: CHAOS_OLD_VTOP_NODE, the previous release's vtop-node. This
# scenario does not fetch it; CI's upgrade job runs the published binary
# (scripts/compat/fetch-release.sh, #743).
#
# Without it the scenario SKIPS (exit 77, which run-all.sh reports as SKIP),
# before the harness is loaded: a suite run on a workstation has no previous
# release to hand, and that is not a failure of this build.
OLD_VTOP_NODE="${CHAOS_OLD_VTOP_NODE:-}"
if [[ -z "$OLD_VTOP_NODE" ]]; then
  echo "SKIP: set CHAOS_OLD_VTOP_NODE to a vtop-node built from the previous release tag"
  exit 77
fi
source "$(dirname "${BASH_SOURCE[0]}")/../lib.sh"
[[ -x "$OLD_VTOP_NODE" ]] || fail "CHAOS_OLD_VTOP_NODE=$OLD_VTOP_NODE is not executable"

require_binaries
init_workdir

NEW_VTOP_NODE="$VTOP_NODE"
log "rolling $("$OLD_VTOP_NODE" --version) -> $("$NEW_VTOP_NODE" --version)"

# What the previous release can say about itself, read from its tag's source:
# whether it answers the version question (#706), and the highest feature
# level it supports. The binary reports neither, and the tag is what CI built
# it from.
feature_level_in() { # <source of crates/vtop-meta/src/command.rs>
  sed -n 's/^pub const SUPPORTED_FEATURE_LEVEL: u32 = \([0-9][0-9]*\);.*/\1/p' <<< "$1"
}
NEW_LEVEL="$(feature_level_in "$(cat "$REPO_ROOT/crates/vtop-meta/src/command.rs")")"
[[ -n "$NEW_LEVEL" ]] || fail "could not read this build's SUPPORTED_FEATURE_LEVEL"
OLD_RELEASE="$("$OLD_VTOP_NODE" --version | awk '{print $NF}')"
OLD_TAG="v${OLD_RELEASE#v}"
OLD_COMMAND_RS="$(git -C "$REPO_ROOT" show "$OLD_TAG:crates/vtop-meta/src/command.rs" 2>/dev/null)" \
  || fail "the previous release's tag $OLD_TAG is not in this clone (fetch tags): it decides what a raise past it must do"
OLD_LEVEL="$(feature_level_in "$OLD_COMMAND_RS")"
[[ -n "$OLD_LEVEL" ]] || OLD_LEVEL=0
# Read whole, not piped into `grep -q`: grep exits at the first match, and
# under pipefail the writer's SIGPIPE would turn a match into "no".
if grep -q 'PeerVersionRequest' \
    <<< "$(git -C "$REPO_ROOT" show "$OLD_TAG:crates/vtop-meta/src/raft/network.rs" 2>/dev/null)"; then
  OLD_ANSWERS=1
else
  OLD_ANSWERS=0
fi
log "previous release $OLD_TAG: feature level $OLD_LEVEL, answers the version question: $OLD_ANSWERS; this build: level $NEW_LEVEL"

# This build's own levels and release, for the last part of the scenario.
level_const() { # <constant name>: its value in this build's command.rs
  sed -n "s/^pub const $1: u32 = \([0-9][0-9]*\);.*/\1/p" "$REPO_ROOT/crates/vtop-meta/src/command.rs"
}
REPORT_LEVEL="$(level_const NODE_VERSION_REPORTS_FEATURE_LEVEL)"
ATTRIBUTED_LEVEL="$(level_const ATTRIBUTED_COMMANDS_FEATURE_LEVEL)"
INTENT_LEVEL="$(level_const MEMBERSHIP_INTENT_FEATURE_LEVEL)"
[[ -n "$REPORT_LEVEL" && -n "$ATTRIBUTED_LEVEL" && -n "$INTENT_LEVEL" ]] \
  || fail "could not read NODE_VERSION_REPORTS_FEATURE_LEVEL, ATTRIBUTED_COMMANDS_FEATURE_LEVEL and MEMBERSHIP_INTENT_FEATURE_LEVEL"
[[ "$NEW_LEVEL" -ge "$ATTRIBUTED_LEVEL" ]] \
  || fail "this build's level $NEW_LEVEL is below the attributed-commands level $ATTRIBUTED_LEVEL"
# A data node on the previous release must be able to report what it runs.
[[ "$OLD_LEVEL" -ge "$REPORT_LEVEL" ]] \
  || fail "the previous release $OLD_TAG (level $OLD_LEVEL) predates version reports (level $REPORT_LEVEL); roll from a newer one"
NEW_RELEASE="$("$NEW_VTOP_NODE" --version | awk '{print $NF}')"

# A write must COMMIT within the progress deadline. Bounded, because the
# failure this scenario exists to catch - voters that cannot decode an entry
# and append nothing after it - shows up as a write that never commits, and an
# unbounded call would hang instead of failing with a reason. (Converged
# applied indexes alone cannot show it: an entry no quorum accepts is applied
# nowhere.)
commit_write() { # <label> <uuid-suffix (2 hex)> [request-id]
  # Assigned first: a lookup that fails must stop here, not send the write
  # to an empty leader (review).
  local leader
  leader="$(wait_meta_leader 1 2 3)" || return 1
  write_via "$leader" "$@"
}

# The same write, sent to voter <leader>; with a request id when one is given,
# so the voters' applied audit records of it can be found.
write_via() { # <leader> <label> <uuid-suffix (2 hex)> [request-id]
  local leader="$1" label="$2" suffix="$3" id_flag=() code=0
  local err="$WORKDIR/logs/write-$suffix.err"
  [[ -z "${4:-}" ]] || id_flag=(--request-id "$4")
  timeout --kill-after=1 "$PROGRESS_TIMEOUT_SECONDS" \
    "$VTOPCTL" --json meta register-node \
    --node-uuid "cccccccc-0000-0000-0000-0000000000$suffix" \
    --addr "$REGISTER_HOST_PREFIX.$((16#$suffix)):$REGISTER_PORT" \
    ${id_flag[@]+"${id_flag[@]}"} \
    --config "$(emit_admin_config "$leader")" > /dev/null 2> "$err" || code=$?
  case "$code" in
    0) ;;
    124|137) fail "$label: a write did not commit within ${PROGRESS_TIMEOUT_SECONDS}s (leader $leader): the tier stopped committing" ;;
    *) fail "$label: a write through leader $leader was refused (exit $code): $(grep -v '^{' "$err" | tail -3)" ;;
  esac
}

# A node's applied index, asked for within <seconds>: a status request a
# stalled node never answers must not hold the loop past its deadline
# (review), so the call is killed when its budget runs out.
applied_on() { # <node-id> <seconds>
  local budget=$(($2 > 0 ? $2 : 1))
  timeout --kill-after=1 "$budget" \
    "$VTOPCTL" --json meta status --config "$(emit_admin_config "$1")" \
    | python3 -c 'import json,sys; print(json.load(sys.stdin)["last_applied"]["index"])'
}

# Every voter reaches the leader's applied index, within the progress deadline.
await_converged() { # <label>
  local label="$1" target id deadline=$((SECONDS + PROGRESS_TIMEOUT_SECONDS))
  target="$(applied_on "$(wait_meta_leader 1 2 3)" "$PROGRESS_TIMEOUT_SECONDS")" \
    || fail "$label: the leader did not report its applied index"
  for id in 1 2 3; do
    while true; do
      local applied
      applied="$(applied_on "$id" $((deadline - SECONDS)) 2>/dev/null || echo 0)"
      [[ "$applied" -ge "$target" ]] && break
      [[ $SECONDS -lt $deadline ]] \
        || fail "$label: node $id applied $applied, the leader $target - a voter stopped appending"
      sleep 0.2
    done
  done
  log "$label: all voters at applied index >= $target"
}

# Start voter <id> on <vtop-node> with the other two as its peers. Each voter
# writes its audit records to a file of its own (VTOP_AUDIT_LOG): from the
# attributed-commands level its applied record of an operator's command names
# the actor read from the log entry (#940), which is how the last part of this
# scenario reads back what a leader committed. Call it inside $(...): the
# release and the variable it sets stay in that subshell.
start_voter() { # <vtop-node> <id>
  local id="$2" peer peers=()
  for peer in 1 2 3; do
    [[ "$peer" == "$id" ]] || peers+=("$peer")
  done
  VTOP_NODE="$1"
  export VTOP_AUDIT_LOG="$WORKDIR/audit-meta-$id.jsonl"
  start_meta_node "$id" "${peers[@]}"
}

# --- the previous release ----------------------------------------------------
declare -A PID
PID[1]=$(start_voter "$OLD_VTOP_NODE" 1)
PID[2]=$(start_voter "$OLD_VTOP_NODE" 2)
PID[3]=$(start_voter "$OLD_VTOP_NODE" 3)
meta_admin 1 init --members 1,2,3 > /dev/null
commit_write "previous release" 01
await_converged "previous release"

# A raise past a voter on the previous release is refused, naming it (#706).
# Only a leader on this build asks the voters what they run, so while the
# old voter leads it is restarted - still on the previous release - until a
# node on this build does. The previous release has no answer to the
# question and closes the connection, which is what the refusal must name.
raise_refused_past_old_voter() { # <old voter id>
  local old="$1" leader="" attempt out id live=()
  if [[ "$OLD_ANSWERS" == 1 && "$OLD_LEVEL" -ge "$NEW_LEVEL" ]]; then
    log "the previous release $OLD_TAG answers and supports level $OLD_LEVEL >= this build's $NEW_LEVEL: no raise past voter $old to refuse"
    return 0
  fi
  for id in 1 2 3; do
    [[ "$id" != "$old" ]] && live+=("$id")
  done
  for attempt in 1 2 3 4 5; do
    leader="$(wait_meta_leader 1 2 3)"
    [[ "$leader" != "$old" ]] && break
    log "the old voter $old leads (attempt $attempt); restarting it on the previous release"
    stop_node_now "${PID[$old]}"
    # The old voter stays down until a node on this build has won the
    # election: its followers name it as leader until their election
    # timeout runs out, and a restart before then could hand it the
    # leadership straight back (review of #758).
    leader="$(wait_meta_leader_except "$old" "${live[@]}")"
    log "node $leader leads with the old voter $old stopped"
    PID[$old]=$(start_voter "$OLD_VTOP_NODE" "$old")
    await_converged "old voter $old restarted"
  done
  [[ "$leader" != "$old" ]] || fail "the old voter $old kept the leadership through 5 restarts"
  if out="$("$VTOPCTL" --json meta enable-features --level "$NEW_LEVEL" \
      --config "$(emit_admin_config "$leader")" 2>&1)"; then
    fail "a raise to $NEW_LEVEL was accepted while voter $old runs the previous release: $out"
  fi
  # A release without the question closes the connection; one with it names
  # what it runs. Either way the refusal names the voter.
  local named="$old ("
  [[ "$OLD_ANSWERS" == 1 ]] || named="$old (closed without answering"
  [[ "$out" == *"feature level $NEW_LEVEL not raised"* && "$out" == *"$named"* \
    && "$out" == *"Nothing was proposed"* ]] \
    || fail "the refused raise did not name the old voter $old: $out"
  log "a raise to $NEW_LEVEL was refused while voter $old runs the previous release"
}

# --- replace each voter with this build ---------------------------------------
suffix=2
for id in 1 2 3; do
  stop_node_now "${PID[$id]}"
  PID[$id]=$(start_voter "$NEW_VTOP_NODE" "$id")
  # A write through whichever node leads now - old or new - must commit
  # and reach every voter, old ones included.
  commit_write "node $id upgraded" "$(printf '%02x' "$suffix")"
  suffix=$((suffix + 1))
  await_converged "node $id upgraded"
  if [[ "$id" == 2 ]]; then
    raise_refused_past_old_voter 3
  fi
done

# --- every voter is upgraded: raise the feature level -------------------------
LEADER="$(wait_meta_leader 1 2 3)"
RAISED="$(meta_admin "$LEADER" enable-features --level 4)"
[[ "$RAISED" == *'"generation": 4'* || "$RAISED" == *'"generation":4'* ]] \
  || fail "enable-features did not report level 4: $RAISED"
await_converged "feature level raised"

# The cluster-config record is now in every log; a node restarted on it must
# open it, and asking again is a no-op, not an error.
stop_node_now "${PID[2]}"
PID[2]=$(start_voter "$NEW_VTOP_NODE" 2)
LEADER="$(wait_meta_leader 1 2 3)"
AGAIN="$(meta_admin "$LEADER" enable-features --level 3)"
[[ "$AGAIN" == *'"generation": 4'* || "$AGAIN" == *'"generation":4'* ]] \
  || fail "a lower level must leave 4 in force: $AGAIN"
commit_write "restart after the raise" "$(printf '%02x' "$suffix")"
suffix=$((suffix + 1))
await_converged "restart after the raise"
log "rolled the metadata tier from the previous release and raised the feature level"

# --- what each node runs (#634) ----------------------------------------------
# The upgraded tier serves the cluster-versions read. The nodes registered
# above are placeholders: no range, no report, so a raise does not wait for
# them. The level that lets data nodes report is raised on the metadata
# tier's word alone - nothing could vouch for a data node before it.
LEADER="$(wait_meta_leader 1 2 3)"
VERSIONS="$(meta_admin "$LEADER" node-versions --level 8)" \
  || fail "node-versions refused a raise no counted node holds back: $VERSIONS"
python3 -c '
import json, sys
view = json.loads(sys.argv[1])
assert view["feature_level"] == 4, view["feature_level"]
assert view["nodes"], "the registered nodes are listed"
assert all(not node["counted"] and node["report"] is None for node in view["nodes"]), view
assert view["blockers"] == [], view["blockers"]
' "$VERSIONS" || fail "node-versions did not describe the placeholders: $VERSIONS"
REPORTING="$("$VTOPCTL" --json meta enable-features --level 7 --config "$(emit_admin_config "$LEADER")")" \
  || fail "the report level must be raised on the metadata tier alone: $REPORTING"
[[ "$REPORTING" == *'"generation": 7'* || "$REPORTING" == *'"generation":7'* ]] \
  || fail "enable-features did not report level 7: $REPORTING"
await_converged "report level raised"

# --- the replica plane across releases (#634) --------------------------------
# A follower on the PREVIOUS release and one on this build, behind a leader on
# this build, at a static epoch. The leader opens every session with a version
# hello; the old follower answers it the way every release before the
# handshake does, and the leader must fall back to the old protocol rather than
# drop it. No data node here reads a level, so nobody is refused, and every
# acknowledged record must reach BOTH followers.
VTOP_NODE="$OLD_VTOP_NODE"
start_follower 1 > /dev/null
VTOP_NODE="$NEW_VTOP_NODE"
start_follower 2 > /dev/null
start_leader > /dev/null
MIXED_RECORDS=200
"$VTOP_NODE" produce --client-config "$(emit_client_config)" --addr "$(native_addr)" \
  --records "$MIXED_RECORDS" --batch 20 --durability quorum \
  --acked-file "$WORKDIR/acked-mixed" > "$WORKDIR/logs/produce-mixed.log" 2>&1 \
  || fail "produce across releases failed: $(tail -3 "$WORKDIR/logs/produce-mixed.log")"
for n in 1 2; do
  deadline=$((SECONDS + PROGRESS_TIMEOUT_SECONDS))
  until [[ "$(follower_committed_offset "$n" 2>/dev/null || echo 0)" -ge "$MIXED_RECORDS" ]]; do
    [[ $SECONDS -lt $deadline ]] \
      || fail "follower $n ($([[ $n == 1 ]] && echo previous || echo this) release) stopped at $(follower_committed_offset "$n" 2>/dev/null || echo '?') of $MIXED_RECORDS acknowledged records"
    (( deadline - SECONDS > 1 )) && sleep 0.2
  done
done
if grep -q "protocol error" "$WORKDIR/logs/data-follower-1.log"; then
  fail "the previous release's follower dropped a session: $(grep "protocol error" "$WORKDIR/logs/data-follower-1.log" | head -1)"
fi
log "a leader on this build replicated to followers on both releases"

# --- this build's highest level: attributed commands (#706, #743) -------------
# The attributed-commands level is the first whose entries an operator's
# routine commands carry (kind 40), so it is the first a voter rolled back past
# it cannot read: the raise waits for every voter (#758, above) and every
# counted data node (#634), and after it a rollback is either a normal
# downgrade or a refusal, never a misread.

# The actor this harness's operator commands carry: the admin certificate's
# common name (scripts/live-chaos/gen-certs.sh mints it as vtop-admin), or
# `anonymous` on a plaintext admin endpoint.
if transport_plaintext; then
  WANT_ACTOR="anonymous"
else
  WANT_ACTOR="certificate:vtop-admin"
fi

# The actor voter <id>'s applied record of <request-id> names, as
# "requested_by requested_from vouched_by", "-" for a field it does not carry.
# Polled, because a voter writes the record after it applies the entry. Two
# records of one request that disagree fail at once: a record delivered again
# (`replayed`) is built from the same log entry.
ACTOR_PY="$(cat <<'PY'
import json, sys
path, request = sys.argv[1], sys.argv[2]
try:
    lines = open(path, encoding="utf-8").read().splitlines()
except FileNotFoundError:
    sys.exit(1)
seen = set()
for line in lines:
    try:
        record = json.loads(line)
    except ValueError:
        continue  # a record still being appended
    if record.get("stage") != "applied":
        continue
    if (record.get("correlation") or {}).get("request_id") != request:
        continue
    params = record.get("params") or {}
    seen.add(" ".join(params.get(k, "-") for k in ("requested_by", "requested_from", "vouched_by")))
if not seen:
    sys.exit(1)
if len(seen) > 1:
    print(sorted(seen))
    sys.exit(2)
print(seen.pop())
PY
)"
actor_on() { # <voter id> <request id>
  local file="$WORKDIR/audit-meta-$1.jsonl" deadline=$((SECONDS + PROGRESS_TIMEOUT_SECONDS)) out code
  while true; do
    code=0
    out="$(python3 -c "$ACTOR_PY" "$file" "$2" 2>&1)" || code=$?
    case "$code" in
      0) echo "$out"; return 0 ;;
      1) ;;
      *) fail "voter $1's applied records of request $2 disagree on its actor: $out" ;;
    esac
    [[ $SECONDS -lt $deadline ]] \
      || fail "voter $1 wrote no applied audit record of request $2 within ${PROGRESS_TIMEOUT_SECONDS}s ($file)"
    sleep 0.2
  done
}

# Every listed voter's applied record of <request-id> names WANT_ACTOR, an
# address, and a voucher matching <voucher-pattern> (a glob over the voter
# id), and all of them name the same three values: they read them from one
# committed entry, never from what each replica saw.
assert_attributed() { # <request id> <voucher-pattern> <voter ids...>
  local request="$1" voucher="$2" first="" id got by from vouched
  shift 2
  for id in "$@"; do
    got="$(actor_on "$id" "$request")"
    read -r by from vouched <<< "$got"
    [[ "$by" == "$WANT_ACTOR" ]] \
      || fail "voter $id's applied record of request $request names requested_by=$by, not $WANT_ACTOR, the identity the leader verified (record: $got)"
    [[ "$from" != "-" ]] \
      || fail "voter $id's applied record of request $request names no requested_from (record: $got)"
    # shellcheck disable=SC2053 # the voucher is a glob on purpose
    [[ "$vouched" == meta-$voucher ]] \
      || fail "voter $id's applied record of request $request is vouched_by=$vouched, not a leader matching meta-$voucher (record: $got)"
    [[ -z "$first" || "$got" == "$first" ]] \
      || fail "the voters disagree on the actor of request $request: '$first', and '$got' on voter $id"
    first="$got"
  done
  log "request $request: the applied record on voter(s) $* names $first"
}

# Every listed voter's applied record of <request-id> names no actor: the
# command was committed bare, below the attributed-commands level.
assert_bare() { # <request id> <voter ids...>
  local request="$1" id got
  shift
  for id in "$@"; do
    got="$(actor_on "$id" "$request")"
    [[ "$got" == "- - -" ]] \
      || fail "voter $id's applied record of request $request, committed below level $ATTRIBUTED_LEVEL, names an actor: $got"
  done
  log "request $request, committed below level $ATTRIBUTED_LEVEL: no voter's applied record names an actor"
}

# What metadata holds for data node <uuid>: "<release> <level>" once it holds
# a report of <release>, polled for the progress deadline (a data node reports
# on its lease renewal cadence). Echoes the reported level.
await_report() { # <node uuid> <release>
  local uuid="$1" release="$2" deadline=$((SECONDS + PROGRESS_TIMEOUT_SECONDS)) seen="no answer" leader
  while true; do
    leader="$(wait_meta_leader 1 2 3)" || return 1
    # A read the tier cannot serve this instant (#326) is asked again.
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
    if [[ "$seen" == "$release "* ]]; then
      echo "${seen#* }"
      return 0
    fi
    [[ $SECONDS -lt $deadline ]] \
      || fail "data node $uuid did not report release $release within ${PROGRESS_TIMEOUT_SECONDS}s (metadata holds: $seen)"
    sleep 0.5
  done
}

level_in_force() {
  local leader
  leader="$(wait_meta_leader 1 2 3)" || return 1
  meta_admin_read "$WORKDIR/level-in-force.json" "$leader" node-versions \
    || fail "the tier did not answer node-versions within ${PROGRESS_TIMEOUT_SECONDS}s"
  json_field "$WORKDIR/level-in-force.json" 'd["feature_level"]'
}

# Every listed voter's applied record of a membership intent (#706, level
# 10) of a change of voters names WANT_ACTOR, an address and the same
# voucher. The client mints the intent's request id, so the records are found
# by their command instead: the newest intent each voter applied.
INTENT_PY="$(cat <<'PY'
import json, sys
path = sys.argv[1]
try:
    lines = open(path, encoding="utf-8").read().splitlines()
except FileNotFoundError:
    sys.exit(1)
found = None
for line in lines:
    try:
        record = json.loads(line)
    except ValueError:
        continue  # a record still being appended
    params = record.get("params") or {}
    if (record.get("stage") == "applied" and record.get("action") == "cluster.membership"
            and params.get("command") == "MembershipIntent"
            and params.get("operation") == "change_membership"):
        found = (record.get("correlation") or {}).get("request_id", "-") + " " + " ".join(
            params.get(k, "-") for k in ("requested_by", "requested_from", "vouched_by"))
if found is None:
    sys.exit(1)
print(found)
PY
)"
assert_intent_attributed() { # <voter ids...>
  local id got first="" request by from vouched deadline
  for id in "$@"; do
    deadline=$((SECONDS + PROGRESS_TIMEOUT_SECONDS))
    until got="$(python3 -c "$INTENT_PY" "$WORKDIR/audit-meta-$id.jsonl" 2>/dev/null)"; do
      [[ $SECONDS -lt $deadline ]] \
        || fail "voter $id wrote no applied record of a membership intent within ${PROGRESS_TIMEOUT_SECONDS}s: the change of voters at level $NEW_LEVEL was not preceded by who asked for it"
      sleep 0.2
    done
    read -r request by from vouched <<< "$got"
    [[ "$by" == "$WANT_ACTOR" && "$from" != "-" && "$vouched" == meta-* ]] \
      || fail "voter $id's applied record of the membership intent names requested_by=$by requested_from=$from vouched_by=$vouched, not $WANT_ACTOR from an address, vouched by a leader (record: $got)"
    [[ -z "$first" || "$got" == "$first" ]] \
      || fail "the voters disagree on the membership intent: '$first', and '$got' on voter $id"
    first="$got"
  done
  log "the change of voters was preceded by its intent (request $request): every voter's applied record names $by"
}

# Raise the feature level to <level> through the leader, and wait for every
# voter to apply it.
raise_to() { # <level>
  local leader raised
  leader="$(wait_meta_leader 1 2 3)" || return 1
  raised="$(meta_admin "$leader" enable-features --level "$1")" \
    || fail "a raise to $1 was refused with every voter and counted data node on a release that implements it: $raised"
  [[ "$raised" == *"\"generation\": $1"* || "$raised" == *"\"generation\":$1"* ]] \
    || fail "enable-features did not report level $1: $raised"
  await_converged "feature level $1 raised"
}

# A normal downgrade at <level>, which the previous release implements: it
# opens this build's directories, attributed entries included. Two voters go
# back to it, so that with the third stopped only the previous release can
# lead; the attributed entry that leader commits (<request id>) reaches the
# voter on this build, which names the same actor. The tier ends on this
# build.
rollback_round_trip() { # <level> <request id>
  local level="$1" request="$2" id old_leader
  for id in 3 2; do
    stop_node_now "${PID[$id]}"
    PID[$id]=$(start_voter "$OLD_VTOP_NODE" "$id") \
      || fail "voter $id on the previous release (level $OLD_LEVEL) did not open this build's level-$level directory"
    await_converged "voter $id back on the previous release at level $level"
  done
  stop_node_now "${PID[1]}"
  old_leader="$(wait_meta_leader_except 1 2 3)"
  write_via "$old_leader" "a leader on the previous release at level $level" \
    "$(printf '%02x' "$suffix")" "$request"
  suffix=$((suffix + 1))
  # The voter on this build appends the previous release's kind-40 entry and
  # names the actor that leader verified.
  PID[1]=$(start_voter "$NEW_VTOP_NODE" 1)
  await_converged "voter 1 back on this build at level $level"
  assert_attributed "$request" "[23]" 1
  log "at level $level an attributed entry a leader on the previous release committed reads the same on this build"
  for id in 2 3; do
    stop_node_now "${PID[$id]}"
    PID[$id]=$(start_voter "$NEW_VTOP_NODE" "$id")
    await_converged "voter $id upgraded again at level $level"
  done
}

# A hash of every file in a directory, names included.
dir_digest() { # <dir>
  (cd "$1" && find . -type f | LC_ALL=C sort | while read -r f; do
    printf '%s ' "$f"
    shasum -a 256 "$f" | awk '{ print $1 }'
  done) | shasum -a 256 | awk '{ print $1 }'
}

# 1. A data node on the previous release reports what it runs (#634): a
# follower that watches metadata for its epoch, so it has a lease block and
# reports, on replica port 3, apart from the range above.
LEADER="$(wait_meta_leader 1 2 3)"
meta_admin "$LEADER" create-topic --name "$TOPIC" --topic-uuid "$TOPIC_UUID" \
  --root-range-uuid "$RANGE_ID" > /dev/null \
  || fail "could not create the topic the reporting data node watches"
meta_admin "$LEADER" register-node --node-uuid "$SPARE_UUID" \
  --addr "$REGISTER_HOST_PREFIX.200:$REGISTER_PORT" > /dev/null \
  || fail "could not register the reporting data node $SPARE_UUID"
REPORTER=$(CHAOS_LEASE_ADMIN_PEERS=1 VTOP_NODE="$OLD_VTOP_NODE" start_follower 3 "" "" "$LEADER")
REPORTED_LEVEL="$(await_report "$SPARE_UUID" "$OLD_RELEASE")"
[[ "$REPORTED_LEVEL" == "$OLD_LEVEL" ]] \
  || fail "data node $SPARE_UUID on $OLD_RELEASE reports level $REPORTED_LEVEL; its tag's source says $OLD_LEVEL"
log "data node $SPARE_UUID on the previous release reports $OLD_RELEASE, level $OLD_LEVEL"

if [[ "$OLD_LEVEL" -lt "$NEW_LEVEL" ]]; then
  # The raise waits for the data node, and names it.
  LEVEL_BEFORE="$(level_in_force)"
  LEADER="$(wait_meta_leader 1 2 3)"
  if out="$("$VTOPCTL" --json meta enable-features --level "$NEW_LEVEL" \
      --config "$(emit_admin_config "$LEADER")" 2>&1)"; then
    fail "a raise to $NEW_LEVEL was accepted while data node $SPARE_UUID runs $OLD_RELEASE (level $OLD_LEVEL): $out"
  fi
  [[ "$out" == *"feature level $NEW_LEVEL needs every counted node to report it"* \
    && "$out" == *"$SPARE_UUID (release $OLD_RELEASE, supports level $OLD_LEVEL)"* ]] \
    || fail "the refused raise did not name data node $SPARE_UUID on $OLD_RELEASE: $out"
  LEVEL_AFTER="$(level_in_force)"
  [[ "$LEVEL_AFTER" == "$LEVEL_BEFORE" ]] \
    || fail "the refused raise changed the feature level from $LEVEL_BEFORE to $LEVEL_AFTER"
  log "a raise to $NEW_LEVEL was refused while data node $SPARE_UUID runs the previous release"
  stop_node_now "$REPORTER"
  REPORTER=$(CHAOS_LEASE_ADMIN_PEERS=1 VTOP_NODE="$NEW_VTOP_NODE" start_follower 3 "" "" "$LEADER")
  await_report "$SPARE_UUID" "$NEW_RELEASE" > /dev/null
  log "data node $SPARE_UUID upgraded: it reports $NEW_RELEASE"
else
  # The previous release implements the level: its report counts the node,
  # and it holds nothing back.
  LEADER="$(wait_meta_leader 1 2 3)"
  VERSIONS="$(meta_admin "$LEADER" node-versions --level "$NEW_LEVEL")" \
    || fail "node-versions held a raise to $NEW_LEVEL back although data node $SPARE_UUID runs $OLD_RELEASE, which implements level $OLD_LEVEL: $VERSIONS"
  python3 -c '
import json, sys
view, uuid = json.loads(sys.argv[1]), sys.argv[2]
node = next(n for n in view["nodes"] if n["node_uuid"] == uuid)
assert node["counted"], node
assert view["blockers"] == [], view["blockers"]
' "$VERSIONS" "$SPARE_UUID" || fail "node-versions did not count data node $SPARE_UUID or named a blocker: $VERSIONS"
  log "data node $SPARE_UUID on the previous release is counted and holds no raise to $NEW_LEVEL back"
fi

# 2. Below the level a command is committed bare; the raise; from the level
# on every voter names the actor.
BARE_REQUEST="dddddddd-0000-0000-0000-000000000001"
commit_write "below level $ATTRIBUTED_LEVEL" "$(printf '%02x' "$suffix")" "$BARE_REQUEST"
suffix=$((suffix + 1))
# A previous release that implements the attributed level but not this
# build's highest (v0.11.x and v0.12.x at 9 under a build at 10): raised to
# its level first, the tier still rolls back to it - a normal downgrade - and
# only the raise past it is one-way.
if [[ "$OLD_LEVEL" -ge "$ATTRIBUTED_LEVEL" && "$OLD_LEVEL" -lt "$NEW_LEVEL" ]]; then
  raise_to "$OLD_LEVEL"
  rollback_round_trip "$OLD_LEVEL" "dddddddd-0000-0000-0000-000000000004"
fi
raise_to "$NEW_LEVEL"
ATTRIBUTED_REQUEST="dddddddd-0000-0000-0000-000000000002"
commit_write "at level $NEW_LEVEL" "$(printf '%02x' "$suffix")" "$ATTRIBUTED_REQUEST"
suffix=$((suffix + 1))
await_converged "an attributed write"
assert_bare "$BARE_REQUEST" 1 2 3
assert_attributed "$ATTRIBUTED_REQUEST" "[123]" 1 2 3
# From the membership-intent level a change of voters (here to the same
# three) is committed after its intent, which every voter's applied record
# attributes.
if [[ "$NEW_LEVEL" -ge "$INTENT_LEVEL" ]]; then
  LEADER="$(wait_meta_leader 1 2 3)"
  CHANGED="$(meta_admin "$LEADER" change-membership --voters 1,2,3)" \
    || fail "a change of voters at level $NEW_LEVEL was refused: $CHANGED"
  await_converged "a change of voters at level $NEW_LEVEL"
  assert_intent_attributed 1 2 3
fi
stop_node_now "$REPORTER"

# 3. The rollback.
if [[ "$OLD_LEVEL" -ge "$NEW_LEVEL" ]]; then
  rollback_round_trip "$NEW_LEVEL" "dddddddd-0000-0000-0000-000000000003"
else
  # One-way: the previous release must refuse the directory (a newer format
  # below the attributed level, a newer feature level at it), exit non-zero,
  # and change nothing. Every release since v0.8.0 ends both refusals with
  # "downgrade is not supported".
  stop_node_now "${PID[3]}"
  BEFORE="$(dir_digest "$WORKDIR/meta-3")"
  code=0
  timeout --kill-after=1 "$READY_TIMEOUT_SECONDS" \
    "$OLD_VTOP_NODE" meta --config "$(emit_meta_config 3 1 2)" \
    > "$WORKDIR/logs/meta-3-previous-release.log" 2>&1 || code=$?
  case "$code" in
    0) fail "the previous release exited 0 on this build's level-$NEW_LEVEL directory; a refusal exits non-zero" ;;
    124|137) fail "the previous release (level $OLD_LEVEL) kept running for ${READY_TIMEOUT_SECONDS}s on this build's level-$NEW_LEVEL directory instead of refusing it: $(tail -3 "$WORKDIR/logs/meta-3-previous-release.log")" ;;
  esac
  grep -q "downgrade is not supported" "$WORKDIR/logs/meta-3-previous-release.log" \
    || fail "the previous release's refusal (exit $code) does not say downgrade is not supported: $(tail -5 "$WORKDIR/logs/meta-3-previous-release.log")"
  [[ "$(dir_digest "$WORKDIR/meta-3")" == "$BEFORE" ]] \
    || fail "the previous release's refusal changed voter 3's directory"
  log "voter 3 rolled back to the previous release refused the level-$NEW_LEVEL directory (exit $code) and changed nothing"
  PID[3]=$(start_voter "$NEW_VTOP_NODE" 3)
  await_converged "voter 3 back on this build"
fi

# 4. The tier ends on this build and keeps committing.
commit_write "after the rollback" "$(printf '%02x' "$suffix")"
await_converged "after the rollback"
LEVEL_AFTER="$(level_in_force)"
[[ "$LEVEL_AFTER" == "$NEW_LEVEL" ]] \
  || fail "the feature level is $LEVEL_AFTER after the rollback, not $NEW_LEVEL"
log "level $NEW_LEVEL: raised past the previous release's data node, attributed on every voter, and rolled back as the policy says"
