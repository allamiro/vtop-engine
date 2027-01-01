#!/usr/bin/env bash
# Three real voters, writes going on, and backups: one that is checked, damaged
# copies, a caller who is no operator, a leader that is killed in the middle, a
# disk for backups that stops to answer, and a group without a majority.
SCENARIO=meta-backup
source "$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)/scripts/live-chaos/lib.sh"

# Every voter gets a directory for backups.
eval "$(declare -f emit_meta_config | sed '1s/emit_meta_config/plain_meta_config/')"
emit_meta_config() {
  local cfg
  cfg="$(plain_meta_config "$@")"
  if [[ "${WITHOUT_BACKUPS:-0}" != 1 ]]; then
    # A disk that gives no answer gives none here either.
    [[ "${SILENT:-0}" == 1 ]] || install -d -m 0700 "${ROOT:-$WORKDIR}/backups-$1"
    {
      cat "$cfg"
      echo "backup_dir: ${ROOT:-$WORKDIR}/backups-$1"
      echo "backup_max_files: ${MAX_FILES:-50}"
    } | install_config "$cfg"
  fi
  echo "$cfg"
}
field() { python3 -c "import json,sys; print(json.load(open(sys.argv[1]))$2)" "$1"; }
refused() { # <what the message must hold> <command...>
  local wanted="$1" code=0
  shift
  "$@" > "$WORKDIR/refused.out" 2> "$WORKDIR/refused.err" || code=$?
  [[ $code -eq 1 ]] || fail "exit $code, not 1: $*"
  [[ ! -s "$WORKDIR/refused.out" ]] || fail "it printed a report: $*"
  grep -qF -- "$wanted" "$WORKDIR/refused.err" \
    || fail "wanted '$wanted', got: $(cat "$WORKDIR/refused.err")"
  log "refused as it must: $(tail -n 1 "$WORKDIR/refused.err" | cut -c1-260)"
}
# Every file with the name of a backup is whole.
all_whole() {
  local file count=0
  for file in "${ROOT:-$WORKDIR}"/backups-*/meta-backup-*.vmsnap; do
    [[ -e "$file" ]] || continue
    "$VTOPCTL" --json meta backup verify "$file" > "$WORKDIR/held.json" || fail "$file is not whole"
    [[ "$(field "$WORKDIR/held.json" "['description']")" == agrees ]] || fail "$file: description"
    count=$((count + 1))
  done
  echo "$count"
}

require_binaries
init_workdir
export META_ADMIN_OPERATORS="vtop-admin" VTOP_AUDIT_LOG="$WORKDIR/audit.jsonl"
declare -A PID
PID[1]="$(start_meta_node 1 2 3)"
PID[2]="$(start_meta_node 2 1 3)"
PID[3]="$(start_meta_node 3 1 2)"
meta_admin 1 init --members 1,2,3 > /dev/null
LEADER="$(wait_meta_leader 1 2 3)"
CONFIG="$(emit_leader_admin_config "$LEADER")"
log "leader=$LEADER"

# Topics, one after the other. A name is in `acked` once its command succeeded.
touch "$WORKDIR/acked" "$WORKDIR/tried"
(
  n=0
  while [[ ! -e "$WORKDIR/stop" ]]; do
    n=$((n + 1))
    echo "t$n" >> "$WORKDIR/tried"
    if "$VTOPCTL" --json meta create-topic --name "t$n" \
      --topic-uuid "$(printf 'dddddddd-0000-0000-0000-%012d' "$n")" \
      --root-range-uuid "$(printf 'eeeeeeee-0000-0000-0000-%012d' "$n")" \
      --config "$CONFIG" > /dev/null 2>> "$WORKDIR/logs/writer.log"; then
      echo "t$n" >> "$WORKDIR/acked"
    fi
  done
) &
WRITER=$!
echo "$WRITER" >> "$WORKDIR/pids"
acked_beyond() { # <count>
  local deadline=$((SECONDS + 60))
  while [[ "$(wc -l < "$WORKDIR/acked")" -le "$1" ]]; do
    [[ $SECONDS -lt $deadline ]] || fail "the writes stand still after $1"
    sleep 0.05
  done
}
take() { # <name>: what was acknowledged before it is in it, and nothing unknown
  local acked out="$WORKDIR/$1.json"
  acked="$(wc -l < "$WORKDIR/acked")"
  "$VTOPCTL" --json meta backup --config "$CONFIG" > "$out" || fail "no backup"
  "$VTOPCTL" --json meta backup verify "$(field "$out" "['file']")" > "$out.held" \
    || fail "the backup does not verify"
  python3 - "$out" "$out.held" "$acked" "$WORKDIR/tried" <<'PY'
import json, sys
written, held = (json.load(open(path)) for path in sys.argv[1:3])
acked, tried = int(sys.argv[3]), len(open(sys.argv[4]).read().split())
# One range for each topic, and the names are in the file as they are.
state = open(held["file"], "rb").read()
assert acked <= held["ranges"] <= tried, (acked, held["ranges"], tried)
for name in open(sys.argv[4].replace("tried", "acked")).read().split()[:acked]:
    assert name.encode() in state, f"{name} was acknowledged and is not in the backup"
for same in ["bytes", "blake3", "last_index", "last_term", "feature_level", "ranges"]:
    assert written[same] == held[same], same
assert held["description"] == "agrees"
print(f"backup by node {written['node_id']}: index {held['last_index']}, {held['ranges']} topics, "
      f"{acked} acknowledged before it, {tried} asked for by now")
PY
}

acked_beyond 5
for round in 1 2 3 4 5; do take "round-$round"; done
acked_beyond "$(wc -l < "$WORKDIR/acked")"
FILE="$(field "$WORKDIR/round-5.json" "['file']")"
[[ "$FILE" == "$WORKDIR/backups-$LEADER/"* ]] || fail "$FILE is not in the directory of the leader"
[[ "$(stat -c %a "$FILE" "${FILE%.vmsnap}.json" | sort -u)" == 600 ]] || fail "others can read it"
"$VTOPCTL" meta backup verify "$FILE" > "$WORKDIR/text"
head -n 8 "$WORKDIR/text"
"$VTOPCTL" meta backup --config "$CONFIG"
head -n 30 "${FILE%.vmsnap}.json"

log "a follower is asked alone, and a caller who is no operator"
OTHER=$((LEADER % 3 + 1))
refused "not the metadata leader" "$VTOPCTL" meta backup --config "$(emit_admin_config "$OTHER")"
BEFORE="$(find "$WORKDIR"/backups-* -type f | wc -l)"
refused "unauthorized" "$VTOPCTL" meta backup \
  --config "$(emit_admin_config_as "$LEADER" data-1)"
[[ "$(find "$WORKDIR"/backups-* -type f | wc -l)" == "$BEFORE" ]] || fail "a file was written"

log "copies that are damaged, cut, and of another backup"
COPY="$WORKDIR/copy.vmsnap"
damage() { python3 - "$FILE" "$COPY" "$1" <<'PY'
import sys
data = bytearray(open(sys.argv[1], "rb").read())
at = int(len(data) * float(sys.argv[3]))
data[min(at, len(data) - 1)] ^= 0x40
open(sys.argv[2], "wb").write(data)
PY
}
for at in 0 0.01 0.5 0.9 1; do
  damage "$at"
  refused "not a whole backup" "$VTOPCTL" meta backup verify "$COPY"
done
head -c "$(($(stat -c %s "$FILE") - 7))" "$FILE" > "$COPY"
refused "not a whole backup" "$VTOPCTL" meta backup verify "$COPY"
cp "$FILE" "$COPY"
"$VTOPCTL" meta backup verify "$COPY" > "$WORKDIR/text"
grep -q "there is no description" "$WORKDIR/text" || fail "no note"
cp "$(field "$WORKDIR/round-1.json" "['file']" | sed 's/vmsnap$/json/')" "${COPY%.vmsnap}.json"
refused "does not belong to it" "$VTOPCTL" meta backup verify "$COPY"

log "the leader is killed while it writes one, eight times"
for round in 1 2 3 4 5 6 7 8; do
  LEADER="$(wait_meta_leader 1 2 3)"
  "$VTOPCTL" --json meta backup --config "$CONFIG" > "$WORKDIR/killed-$round.json" 2> /dev/null &
  ASKING=$!
  sleep "0.0$round"
  kill9_pid "${PID[$LEADER]}"
  wait "$ASKING" && [[ -s "$WORKDIR/killed-$round.json" ]] \
    && log "round $round: it was acknowledged before the kill"
  log "round $round: $(all_whole) named backups, all whole; $(find "$WORKDIR"/backups-* -name '.*.tmp' | wc -l) unfinished"
  PEERS=(); for id in 1 2 3; do [[ $id -eq $LEADER ]] || PEERS+=("$id"); done
  PID[$LEADER]="$(start_meta_node "$LEADER" "${PEERS[@]}")"
done
LEADER="$(wait_meta_leader 1 2 3)"
acked_beyond "$(wc -l < "$WORKDIR/acked")"
take after-the-kills

log "the disk of the backups stops to answer"
DISK="vtop-silent-$$"
chaos_extra_cleanup() {
  sudo dmsetup resume "$DISK" 2> /dev/null
  sudo umount "$WORKDIR/silent" 2> /dev/null
  sudo dmsetup remove "$DISK" 2> /dev/null
  [[ -z "${LOOP:-}" ]] || sudo losetup -d "$LOOP"
}
truncate -s 128M "$WORKDIR/silent.img"
LOOP="$(sudo losetup --find --show "$WORKDIR/silent.img")"
sudo dmsetup create "$DISK" --table "0 $(sudo blockdev --getsz "$LOOP") linear $LOOP 0"
sudo mkfs.ext4 -q "/dev/mapper/$DISK"
mkdir "$WORKDIR/silent"
sudo mount -o noatime "/dev/mapper/$DISK" "$WORKDIR/silent"
sudo install -d -m 0700 -o "$(id -u)" -g "$(id -g)" "$WORKDIR/silent/vtop"
ROOT="$WORKDIR/silent/vtop"
silence() { sudo dmsetup suspend --nolockfs --noflush "$DISK"; log "the disk is silent"; }
answers() { sudo dmsetup resume "$DISK"; log "the disk answers"; }
restart_all() {
  local id
  for id in 1 2 3; do stop_node_now "${PID[$id]}"; done
  PID[1]="$(start_meta_node 1 2 3)"
  PID[2]="$(start_meta_node 2 1 3)"
  PID[3]="$(start_meta_node 3 1 2)"
  LEADER="$(wait_meta_leader 1 2 3)"
}
restart_all
take on-the-other-disk

log "a process is killed in the middle of a write"
silence
"$VTOPCTL" --json meta backup --config "$CONFIG" > "$WORKDIR/killed.json" 2> "$WORKDIR/killed.err" &
ASKING=$!
# A thread that waits for a disk all through two seconds. One that syncs the
# Raft log does not.
waits() { python3 - "$1" <<'PY'
import glob, sys, time
def waiting():
    for path in glob.glob(f"/proc/{sys.argv[1]}/task/*/stat"):
        try:
            tid, rest = path.split("/")[4], open(path).read().rsplit(")", 1)[1]
        except OSError:
            continue
        if rest.split()[0] == "D":
            yield tid
still = set(waiting())
for _ in range(40):
    time.sleep(0.05)
    still &= set(waiting())
print("threads that wait:", sorted(still))
sys.exit(not still)
PY
}
deadline=$((SECONDS + 60))
until waits "${PID[$LEADER]}"; do
  [[ $SECONDS -lt $deadline ]] || fail "no thread of node $LEADER waits for the disk"
  sleep 0.05
done
acked_beyond "$(wc -l < "$WORKDIR/acked")"
log "writes go on while a backup waits for its disk"
kill9_pid "${PID[$LEADER]}"
answers
stop_node_now "${PID[$LEADER]}"
code=0
wait "$ASKING" || code=$?
[[ $code -eq 1 && ! -s "$WORKDIR/killed.json" ]] || fail "a backup by a dead node: exit $code"
log "the client: $(tail -n 1 "$WORKDIR/killed.err" | cut -c1-260)"
grep -q "the backup may have been written" "$WORKDIR/killed.err" || fail "it does not say what may be there"
ls -lA "$ROOT"/backups-"$LEADER"
[[ "$(all_whole)" == 1 ]] || fail "a file of the killed process has the name of a backup"

log "every node starts while the disk is silent"
for id in 1 2 3; do stop_node_now "${PID[$id]}"; done
# Mounted again, so that nothing of it is in memory.
sudo umount "$WORKDIR/silent"
echo 3 | sudo tee /proc/sys/vm/drop_caches > /dev/null
sudo mount -o noatime "/dev/mapper/$DISK" "$WORKDIR/silent"
silence
STARTED=$SECONDS
SILENT=1 restart_all
log "three nodes lead and follow after $((SECONDS - STARTED)) s"
for id in 1 2 3; do
  grep "gave no answer within" "$WORKDIR/logs/meta-$id.log" || fail "node $id warns of nothing"
done
refused "does not answer since the node started" "$VTOPCTL" meta backup --config "$CONFIG"
acked_beyond "$(wc -l < "$WORKDIR/acked")"
answers
deadline=$((SECONDS + 60))
until "$VTOPCTL" --json meta backup --config "$CONFIG" > "$WORKDIR/late.json" 2> "$WORKDIR/late.err"; do
  [[ $SECONDS -lt $deadline ]] || fail "no backup after the disk answers: $(cat "$WORKDIR/late.err")"
  sleep 0.5
done
take after-the-silence
log "on that disk: $(all_whole) named backups, all whole"
unset ROOT
restart_all

touch "$WORKDIR/stop"
wait "$WRITER" || true

log "without a majority"
LEADER="$(wait_meta_leader 1 2 3)"
for id in 1 2 3; do [[ $id -eq $LEADER ]] || kill9_pid "${PID[$id]}"; done
BEFORE="$(find "$WORKDIR"/backups-* -type f | wc -l)"
code=0
"$VTOPCTL" meta backup --config "$(emit_admin_config "$LEADER")" > "$WORKDIR/refused.out" 2> "$WORKDIR/refused.err" || code=$?
[[ $code -eq 1 && ! -s "$WORKDIR/refused.out" ]] || fail "a backup without a majority: exit $code"
log "refused as it must: $(tail -n 1 "$WORKDIR/refused.err" | cut -c1-260)"
[[ "$(find "$WORKDIR"/backups-* -type f | wc -l)" == "$BEFORE" ]] || fail "a file was written"

log "audit records, by stage and outcome"
cat "$WORKDIR"/audit.jsonl "$WORKDIR"/logs/meta-*.log \
  | grep -o '"action":"cluster.backup".*' | grep -o '"outcome":"[a-z]*"\|"stage":"[a-z]*"' | sort | uniq -c
"$VTOPCTL" audit list --file "$WORKDIR/audit.jsonl" > "$WORKDIR/text"
grep "cluster.backup" "$WORKDIR/text" > "$WORKDIR/backups.text" || fail "no record of cluster.backup"
head -n 3 "$WORKDIR/backups.text"
log "named backups at the end: $(all_whole)"

log "a node with a bad configuration does not start"
stop_node_now "${PID[$LEADER]}"
for bad in "backup_dir: $WORKDIR/meta-$LEADER/backups" "backup_dir: backups"; do
  cfg="$(WITHOUT_BACKUPS=1 emit_meta_config "$LEADER" 1 2 3)"
  echo "$bad" >> "$cfg"
  code=0
  timeout 20 "$VTOP_NODE" meta --config "$cfg" > "$WORKDIR/bad.log" 2>&1 || code=$?
  if [[ $code -ne 1 ]] || ! grep "backup_dir" "$WORKDIR/bad.log"; then
    fail "'$bad': exit $code: $(cat "$WORKDIR/bad.log")"
  fi
done
