#!/usr/bin/env bash
# Scenario 36 — a metadata node that only renews leases stops growing (#727).
#
# In the first eleven hours of the seven-day soak, with every range healthy,
# each metadata node's resident memory grew by about 2 MiB an hour, and the
# code explained less than half of it. What grows there follows the number of
# commands, and the soak made one every two seconds: here four ranges renew
# their leases as fast as the lease agent goes, so an hour of the soak passes
# in under half a minute.
#
# Growth is expected until the table of recent request ids holds its 65,536
# entries. What is judged comes after it: over the next CHAOS_PLATEAU_COMMANDS
# (100,000, the soak's 55 hours), a line fitted to each metadata node's
# resident memory may rise by less than 1 MiB for every 10,000 commands (the
# soak's 2 MiB an hour is 11). A fitted line and not the two ends: memory moves
# in steps, up and down. The largest step is reported, with whether the node
# took a snapshot in it, which it does every 5,000 commands. The whole series
# is logged, and kept in logs/meta-rss.tsv.
#
# It takes up to an hour, so the suite skips it: it runs when CHAOS_SCENARIOS
# names 36, or CHAOS_PLATEAU_COMMANDS is set. Run it on a release build, the
# default: a debug build renews too slowly to get there in time.

export CHAOS_LEASE_DURATION_MS="${CHAOS_LEASE_DURATION_MS:-6000}"
export CHAOS_LEASE_RENEW_MS="${CHAOS_LEASE_RENEW_MS:-10}"
export CHAOS_LEASE_POLL_MS="${CHAOS_LEASE_POLL_MS:-50}"
source "$(dirname "${BASH_SOURCE[0]}")/../lib.sh"

if [[ -z "${CHAOS_PLATEAU_COMMANDS:-}" && " ${CHAOS_SCENARIOS:-} " != *" 36 "* ]]; then
  log "SKIP: up to an hour long; set CHAOS_SCENARIOS=36 or CHAOS_PLATEAU_COMMANDS to run it"
  exit 77
fi
COMMANDS="${CHAOS_PLATEAU_COMMANDS:-100000}"
MOST_SECONDS="${CHAOS_PLATEAU_SECONDS:-3600}"
SAMPLE_SECONDS="${CHAOS_PLATEAU_SAMPLE_SECONDS:-5}"
MOST_KIB_PER_10K="${CHAOS_PLATEAU_KIB_PER_10K:-1024}"
# vtop_meta::DEDUP_CAPACITY: the state itself grows until this many commands.
TABLE_FULL=65536
require_integer_in_range CHAOS_PLATEAU_COMMANDS "$COMMANDS" 20000 100000000
require_integer_in_range CHAOS_PLATEAU_SECONDS "$MOST_SECONDS" 60 604800
require_integer_in_range CHAOS_PLATEAU_SAMPLE_SECONDS "$SAMPLE_SECONDS" 1 3600
require_integer_in_range CHAOS_PLATEAU_KIB_PER_10K "$MOST_KIB_PER_10K" 1 1048576

require_binaries
init_workdir

# range_field <n: 0..3> — "<node uuid> <cert> <topic uuid> <range uuid>
# <segment uuid> <native port>" of the n-th leased range.
range_field() {
  local n="$1" uuid port
  case "$n" in
    0) uuid="$LEADER_UUID"; port="$NATIVE_PORT" ;;
    1) uuid="$FOLLOWER1_UUID"; port="$((NATIVE_PORT + 2))" ;;
    2) uuid="$FOLLOWER2_UUID"; port="$((NATIVE_PORT + 11))" ;;
    3) uuid="$SPARE_UUID"; port="$((NATIVE_PORT + 12))" ;;
    *) fail "no range $n" ;;
  esac
  echo "$uuid data-$((n + 1)) bbbbbbbb-0000-0000-0000-0000000000b$n \
bbbbbbbb-0000-0000-0000-0000000000c$n bbbbbbbb-0000-0000-0000-0000000000d$n $port"
}

emit_leased_standalone_config() { # <n> <meta-id>
  local n="$1" id="$2" uuid cert topic_uuid range_id segment_id port
  local cfg="$WORKDIR/data-range-$n.yaml"
  read -r uuid cert topic_uuid range_id segment_id port <<<"$(range_field "$n")"
  {
    echo "role: standalone"
    echo "node_uuid: $uuid"
    echo "cluster_id: $CLUSTER_ID"
    echo "data_dir: $WORKDIR/data-range-$n"
    echo "fencing_epoch: 0"
    emit_group_commit_yaml
    echo "range: { topic: \"$TOPIC-$n\", topic_epoch: 1, range_id: $range_id, range_generation: 0 }"
    echo "segment_id: $segment_id"
    echo "native_listen: \"$DATA_HOST:$port\""
    echo "replica_listen: \"$(replica_addr "$n")\""
    if transport_plaintext; then
      echo "replica_transport: plaintext"
      echo "native_transport: plaintext"
    else
      echo "replica_tls: { ca: $CERTS/ca.pem, cert: $CERTS/$cert.pem, key: $CERTS/$cert-key.pem }"
      echo "native_tls: { ca: $CERTS/ca.pem, cert: $CERTS/$cert.pem, key: $CERTS/$cert-key.pem }"
    fi
    echo "principal_id: $PRINCIPAL_ID"
    echo "observability: { listen: \"$(data_metrics_addr "$n")\" }"
    CHAOS_LEASE_ADMIN_PEERS=1 TOPIC_UUID="$topic_uuid" emit_lease_yaml "$id" "$cert"
  } | install_config "$cfg"
  echo "$cfg"
}

declare -a META_PIDS
META_PIDS[1]=$(start_meta_node 1 2 3)
META_PIDS[2]=$(start_meta_node 2 1 3)
META_PIDS[3]=$(start_meta_node 3 1 2)
meta_admin 1 init --members 1,2,3 > /dev/null
LEADER_ID="$(wait_meta_leader 1 2 3)"
for n in 0 1 2 3; do
  read -r uuid _ topic_uuid range_id _ _ <<<"$(range_field "$n")"
  meta_admin "$LEADER_ID" create-topic --name "$TOPIC-$n" \
    --topic-uuid "$topic_uuid" --root-range-uuid "$range_id" > /dev/null \
    || fail "could not create topic $n in metadata"
  meta_admin "$LEADER_ID" register-node \
    --node-uuid "$uuid" --addr "$REGISTER_HOST_PREFIX.1:$REGISTER_PORT" > /dev/null \
    || fail "could not register data node $n"
done
for n in 0 1 2 3; do
  start_node "data-range-$n" "data_node_ready" data \
    --config "$(emit_leased_standalone_config "$n" "$LEADER_ID")" > /dev/null
  await_metric_equals "$(data_metrics_addr "$n")" vtop_broker_lease_active 1 \
    "data node $n must hold its range before its renewals are counted"
done
# A snapshot past a full table: the commands that set the cluster up are not
# renewals, and the first snapshot of the full table is the first of its size.
JUDGED_FROM=$((TABLE_FULL + 5000))
JUDGED_TO=$((JUDGED_FROM + COMMANDS))
log "three metadata nodes, four leases renewed every ${LEASE_RENEW_MS} ms, until $JUDGED_TO commands"

# newest_snapshot <meta-id> — the last log index in its newest snapshot, or 0.
newest_snapshot() {
  local name
  name="$(find "$WORKDIR/meta-$1" -name 'snapshot-*.vmsnap' -exec basename {} \; 2> /dev/null \
    | sort | tail -1)" || true
  name="${name#snapshot-}"
  name="${name%%-*}"
  echo "$((10#${name:-0}))"
}

SERIES="$WORKDIR/logs/meta-rss.tsv"
printf 'seconds\tcommands\tmeta-1_kib\tmeta-2_kib\tmeta-3_kib\tsnapshot-1\tsnapshot-2\tsnapshot-3\n' \
  > "$SERIES"
STARTED=$SECONDS
applied=0
while [[ "$applied" -lt $JUDGED_TO ]]; do
  [[ $((SECONDS - STARTED)) -lt $MOST_SECONDS ]] \
    || fail "$applied commands in ${MOST_SECONDS} s, and $JUDGED_TO are needed to judge: is this a \
debug build? If not, give it longer (CHAOS_PLATEAU_SECONDS)"
  sleep "$SAMPLE_SECONDS"
  # Any voter's applied index will do; one that cannot answer loses a sample.
  read_index="$(meta_status_field 1 "['last_applied']['index']" 2> /dev/null)" || continue
  applied="$read_index"
  row="$((SECONDS - STARTED))"$'\t'"$applied"
  for id in 1 2 3; do
    rss="$(ps -o rss= -p "${META_PIDS[$id]}" | tr -d ' ')" || rss=""
    [[ -n "$rss" ]] || fail "metadata node $id is not running"
    row+=$'\t'"$rss"
  done
  for id in 1 2 3; do
    row+=$'\t'"$(newest_snapshot "$id")"
  done
  printf '%s\n' "$row" >> "$SERIES"
done
for n in 0 1 2 3; do
  await_metric_equals "$(data_metrics_addr "$n")" vtop_broker_lease_active 1 \
    "data node $n must still hold its range at the end"
done

log "resident memory of the metadata nodes, by commands applied:"
sed 's/^/    /' "$SERIES"
python3 - "$SERIES" "$JUDGED_FROM" "$MOST_KIB_PER_10K" <<'PY' || fail "see the series above (kept in $SERIES)"
import sys

path, since, limit = sys.argv[1], int(sys.argv[2]), float(sys.argv[3])
with open(path) as series:
    rows = [[int(cell) for cell in line.split("\t")] for line in list(series)[1:]]
judged = [row for row in rows if row[1] >= since]
if len(judged) < 30:
    sys.exit(f"{len(judged)} samples from command {since} on are too few to judge; sample more "
             "often (CHAOS_PLATEAU_SAMPLE_SECONDS)")
first, last = judged[0][1], judged[-1][1]
failed = False
mean_x = sum(row[1] for row in judged) / len(judged)
spread = sum((row[1] - mean_x) ** 2 for row in judged)
for node in (1, 2, 3):
    rss = [row[1 + node] for row in judged]
    mean_y = sum(rss) / len(rss)
    slope = sum((row[1] - mean_x) * (y - mean_y) for row, y in zip(judged, rss)) / spread
    per_10k = slope * 10_000
    verdict = "ok" if per_10k < limit else "STILL GROWING"
    failed |= per_10k >= limit
    print(f"    meta-{node}: {per_10k:+.0f} KiB per 10,000 commands, fitted to {len(judged)} samples "
          f"from {first} to {last}, limit {limit:.0f}: {verdict}")
    print(f"        between {min(rss)} and {max(rss)} KiB, mean {mean_y:.0f}")
    steps = [(after[1 + node] - before[1 + node], after[1], after[4 + node] != before[4 + node])
             for before, after in zip(judged, judged[1:])]
    size, at, snapshot = max(steps, key=lambda step: abs(step[0]))
    print(f"        largest step: {size:+d} KiB, seen at {at}, "
          f"{'with' if snapshot else 'WITHOUT'} a snapshot taken in it")
    large = [step for step in steps if abs(step[0]) >= 256]
    print(f"        steps of 256 KiB or more: {len(large)}, "
          f"{sum(step[2] for step in large)} of them with a snapshot taken in them")
sys.exit(1 if failed else 0)
PY

log "PASS"
