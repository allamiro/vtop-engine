#!/usr/bin/env bash
# Real processes: a candidate that knows one metadata voter, which does not lead.
source "$PWD/scripts/live-chaos/lib.sh"
require_binaries
init_workdir
start_meta_node 1 2 3 >/dev/null; start_meta_node 2 1 3 >/dev/null; start_meta_node 3 1 2 >/dev/null
meta_admin 1 init --members 1,2,3 > /dev/null
L="$(wait_meta_leader 1 2 3)"; F=$(( L % 3 + 1 ))
log "node $L leads; the candidate knows node $F"
# The set-up commands are given a voter that does not lead: they follow.
meta_admin_leader "$F" create-topic --name "$TOPIC" --topic-uuid "$TOPIC_UUID" --root-range-uuid "$RANGE_ID" >/dev/null || fail "create-topic did not follow"
meta_admin_leader "$F" register-node --node-uuid "$LEADER_UUID" --addr "$REGISTER_HOST_PREFIX.1:$REGISTER_PORT" >/dev/null || fail "register-node did not follow"
eval "$(declare -f emit_voter_list | sed '1s/emit_voter_list/listed/')"
emit_voter_list() { if [[ "$1" == "  admin_peers" ]]; then return 0; fi; listed "$@"; }
CFG="$(emit_candidate_config 1 "$F")"; grep -n "admin_peers" "$CFG" && fail "still listed"
"$VTOP_NODE" data --config "$CFG" > "$WORKDIR/logs/one.log" 2>&1 & P=$!
sleep 75
kill -0 $P || log "the candidate has exited"
kill $P || true; wait $P || true
tail -30 "$WORKDIR/logs/one.log" | cut -c1-700
SAID=$(grep -c 'lease.admin_peers has no entry for it' "$WORKDIR/logs/one.log" || true)
FAILED=$(grep -c 'lease agent round failed' "$WORKDIR/logs/one.log" || true)
log "said $SAID, round failed $FAILED"
[[ "$SAID" == 2 && "$FAILED" == 0 ]] || fail "expected 2 and 0"
grep -q "the metadata leader is node $L," "$WORKDIR/logs/one.log" || fail "not the leader"
