#!/usr/bin/env bash
# Scenario 37 — the metadata leader runs out of disk (#727).
#
# Each voter's data dir is a small tmpfs of its own, and the leader's is filled
# to the last byte. A Raft core that cannot write ends, and the process must
# end with it: one that stays up answers every read with an error that names no
# other node, and the clients that were asking it never leave it. Invariants:
# the process exits by itself and says why and what to do, the other two elect
# a leader and commit, and the same node on the same directory catches up once
# it has room and is started again.
#
# The whole scenario re-execs inside a user+mount namespace, so the tmpfs
# mounts need no root and go away with it.
source "$(dirname "${BASH_SOURCE[0]}")/../lib.sh"
if [[ "${VTOP_CHAOS_META_DISKFULL_NS:-0}" != "1" ]]; then
  require_command unshare "Install util-linux and enable unprivileged user namespaces."
  unshare -rm true > /dev/null 2>&1 \
    || fail "unprivileged user/mount namespaces are unavailable. Enable the host's unprivileged-userns setting, or run in a container/VM with them enabled."
  exec unshare -rm env VTOP_CHAOS_META_DISKFULL_NS=1 bash "$0"
fi

require_binaries
require_command timeout "Install GNU coreutils."
init_workdir

TMPFS_MIB="${CHAOS_META_DISKFULL_TMPFS_MIB:-16}"
require_integer_in_range CHAOS_META_DISKFULL_TMPFS_MIB "$TMPFS_MIB" 1 1024

chaos_extra_cleanup() {
  local id
  for id in 1 2 3; do
    # Lazy: a node that was just killed may still hold the mount, and a busy
    # one would make the removal of the workdir fail after a pass.
    umount -l "$WORKDIR/meta-$id" 2>/dev/null || true
  done
}
for id in 1 2 3; do
  mkdir -p "$WORKDIR/meta-$id"
  mount -t tmpfs -o "size=${TMPFS_MIB}m,mode=0700" tmpfs "$WORKDIR/meta-$id" \
    || fail "cannot mount a tmpfs for metadata node $id"
done

declare -A META_PID
META_PID[1]="$(start_meta_node 1 2 3)"
META_PID[2]="$(start_meta_node 2 1 3)"
META_PID[3]="$(start_meta_node 3 1 2)"
meta_admin 1 init --members 1,2,3 > /dev/null
OLD_LEADER="$(wait_meta_leader 1 2 3)"
propose_register "$OLD_LEADER" 20 > /dev/null
log "leader=$OLD_LEADER, each voter on its own ${TMPFS_MIB} MiB tmpfs"

OLD_PID="${META_PID[$OLD_LEADER]}"
OLD_DIR="$WORKDIR/meta-$OLD_LEADER"
OLD_LOG="$WORKDIR/logs/meta-$OLD_LEADER.log"
SURVIVORS=()
for id in 1 2 3; do [[ "$id" != "$OLD_LEADER" ]] && SURVIVORS+=("$id"); done

process_ended() { # <pid>
  kill -0 "$1" 2>/dev/null || return 0
  [[ "$(ps -o stat= -p "$1" 2>/dev/null || true)" == Z* ]]
}

# dd is meant to fail: it writes until there is nothing left.
dd if=/dev/zero of="$OLD_DIR/ballast" bs=4096 > "$WORKDIR/logs/ballast.log" 2>&1 \
  && fail "the ballast fitted: the tmpfs is not full"
FREE="$(df --output=avail -B1 "$OLD_DIR" | tail -1 | tr -d ' ')"
[[ "$FREE" -eq 0 ]] || fail "the leader's disk still has $FREE bytes free"
log "leader $OLD_LEADER's disk is full"

# The last page of its log may still take a few entries, so keep proposing
# until the process is gone. A proposal that fails here is the point.
deadline=$((SECONDS + ELECTION_TIMEOUT_SECONDS))
proposals=0
for ((suffix = 64; suffix < 256; suffix++)); do
  process_ended "$OLD_PID" && break
  [[ $SECONDS -lt $deadline ]] || break
  timeout --kill-after=1 5 "$VTOPCTL" --json meta register-node \
    --node-uuid "cccccccc-0000-0000-0000-0000000000$(printf '%02x' "$suffix")" \
    --addr "$REGISTER_HOST_PREFIX.$suffix:$REGISTER_PORT" \
    --config "$(emit_admin_config "$OLD_LEADER")" \
    >> "$WORKDIR/logs/proposals.log" 2>&1 || true
  proposals=$((proposals + 1))
done
while ! process_ended "$OLD_PID"; do
  [[ $SECONDS -lt $deadline ]] \
    || fail "metadata leader $OLD_LEADER stayed up on a full disk for ${ELECTION_TIMEOUT_SECONDS}s and $proposals proposals; last log lines: $(tail -3 "$OLD_LOG")"
  sleep 0.2
done
for words in "its Raft core ended" "free space"; do
  grep -q "$words" "$OLD_LOG" \
    || fail "the node ended without saying \"$words\": $(tail -3 "$OLD_LOG")"
done
cp "$OLD_LOG" "$WORKDIR/logs/meta-$OLD_LEADER-diskfull.log"
log "leader $OLD_LEADER ended by itself after $proposals proposals, naming the cause and the action"

NEW_LEADER="$(wait_meta_leader_except "$OLD_LEADER" "${SURVIVORS[@]}")"
propose_register "$NEW_LEADER" 21 > /dev/null
log "survivor $NEW_LEADER leads and commits"

# Room again, and the start a supervisor would make: same directory, no repair.
rm -f "$OLD_DIR/ballast"
start_meta_node "$OLD_LEADER" "${SURVIVORS[@]}" > /dev/null
propose_register "$NEW_LEADER" 22 > /dev/null
TARGET="$(meta_status_field "$NEW_LEADER" "['last_applied']['index']")"
deadline=$((SECONDS + ELECTION_TIMEOUT_SECONDS))
while true; do
  APPLIED="$(meta_status_field "$OLD_LEADER" "['last_applied']['index']" 2>/dev/null || echo 0)"
  [[ "$APPLIED" == "null" ]] && APPLIED=0
  [[ "$APPLIED" -ge "$TARGET" ]] && break
  [[ $SECONDS -lt $deadline ]] || fail "restarted node $OLD_LEADER stuck at applied=$APPLIED < $TARGET"
  sleep 0.3
done
log "node $OLD_LEADER restarted on its own directory and caught up at applied=$APPLIED"
