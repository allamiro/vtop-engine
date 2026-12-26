#!/usr/bin/env bash
# Shared plumbing for the live 3-node chaos scenarios (#215).
#
# Every scenario sources this file. Nodes are real OS processes started from
# target/release; scenarios kill -9, partition, and starve them, then assert
# invariants with byte-exact verification and admin status probes.
#
# Environment overrides:
#   CHAOS_WORKDIR   exact scratch directory (default: mktemp under $TMPDIR,
#                   falling back to /tmp)
#   CHAOS_TMPDIR    parent for generated workdirs (default: $TMPDIR or /tmp)
#   CHAOS_KEEP=1    keep the workdir on exit (for debugging)
#   CHAOS_PROFILE   cargo profile dir to run from (default: release; the
#                   scenarios assert correctness, so debug also works)
#   CHAOS_MIN_FREE_MIB minimum free scratch space (default: 256)
#   CHAOS_SHIM_DIR  writable directory for compiled fault shims (default:
#                   target/live-chaos)
#   CHAOS_VTOPCTL   the vtopctl to run (default: target/$CHAOS_PROFILE/vtopctl).
#                   The cluster scenarios use no Kafka-source command, so a
#                   build with the default features (as a release archive's
#                   is) serves as well as --no-default-features, which only
#                   skips building librdkafka. The engine crash sweep (#725)
#                   needs a build with the `failpoints` feature, which can
#                   live beside the build the cluster scenarios use.
#   CHAOS_VTOP_NODE the vtop-node to run (default: target/$CHAOS_PROFILE/vtop-node);
#                   the bug re-introduction runner (#728) points both at a patched build.
#   CHAOS_NO_CERTS=1 skip the TLS material init_workdir generates; the
#                   engine sweep starts no cluster node
#   CHAOS_GROUP_COMMIT on|off: write `group_commit: { enabled: ... }` into
#                   every config of a node that takes produce requests
#                   (leader, standalone, candidate, promoted follower; never
#                   a follower). Unset leaves the section out, so the
#                   binary's default decides (#752).
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
SCRIPT_DIR="$REPO_ROOT/scripts/live-chaos"
CHAOS_PROFILE="${CHAOS_PROFILE:-release}"
VTOP_NODE="${CHAOS_VTOP_NODE:-$REPO_ROOT/target/$CHAOS_PROFILE/vtop-node}"
VTOPCTL="${CHAOS_VTOPCTL:-$REPO_ROOT/target/$CHAOS_PROFILE/vtopctl}"

CLUSTER_ID="${CHAOS_CLUSTER_ID:-11111111-2222-3333-4444-555555555555}"
RANGE_ID="${CHAOS_RANGE_ID:-aaaaaaaa-0000-0000-0000-0000000000c1}"
SEGMENT_ID="${CHAOS_SEGMENT_ID:-aaaaaaaa-0000-0000-0000-0000000000d1}"
# The broker requires the producer id to equal the authenticated session
# principal, so the harness uses one identity for both.
PRINCIPAL_ID="${CHAOS_PRINCIPAL_ID:-aaaaaaaa-0000-0000-0000-0000000000ce}"
PRODUCER_ID="$PRINCIPAL_ID"
LEADER_UUID="${CHAOS_LEADER_UUID:-aaaaaaaa-0000-0000-0000-0000000000a1}"
FOLLOWER1_UUID="${CHAOS_FOLLOWER1_UUID:-aaaaaaaa-0000-0000-0000-0000000000a2}"
FOLLOWER2_UUID="${CHAOS_FOLLOWER2_UUID:-aaaaaaaa-0000-0000-0000-0000000000a3}"
# The replacement replica (#242). Registered only when it joins, which is the
# real sequence: a spare is brought in AFTER a replica is lost, not held in the
# cluster waiting. That ordering matters to the scenario, because the
# deterministic placement is computed over the nodes registered AT THE TIME —
# a spare present from the start would be a candidate for the original
# placement and there would be nothing to replace it into.
SPARE_UUID="${CHAOS_SPARE_UUID:-aaaaaaaa-0000-0000-0000-0000000000a4}"
FENCING_EPOCH="${CHAOS_FENCING_EPOCH:-18}"
TOPIC="${CHAOS_TOPIC:-chaos.v1}"
# Metadata's UUID for the topic, distinct from the wire-level topic NAME above.
TOPIC_UUID="${CHAOS_TOPIC_UUID:-aaaaaaaa-0000-0000-0000-0000000000b1}"
# Lease pacing for the failover scenario (#223). Short so a scenario does not
# sit through a production-length TTL; safety does not depend on these values.
LEASE_DURATION_MS="${CHAOS_LEASE_DURATION_MS:-6000}"
LEASE_RENEW_MS="${CHAOS_LEASE_RENEW_MS:-2000}"
LEASE_POLL_MS="${CHAOS_LEASE_POLL_MS:-500}"

META_HOST="${CHAOS_META_HOST:-127.0.0.1}"
DATA_HOST="${CHAOS_DATA_HOST:-127.0.0.1}"
# The transport every plane in this run uses (#294): tls (the default) or
# plaintext. The node configs' transport knobs, the lease block, the client
# configs and vtopctl's admin and status configs all follow it, so one
# variable moves the whole lab — and a plaintext lab binds loopback only,
# which is where these listeners already live.
CHAOS_TRANSPORT="${CHAOS_TRANSPORT:-tls}"
transport_plaintext() { [[ "$CHAOS_TRANSPORT" == "plaintext" ]]; }
META_PEER_BASE_PORT="${CHAOS_META_PEER_BASE_PORT:-9100}"
META_ADMIN_BASE_PORT="${CHAOS_META_ADMIN_BASE_PORT:-9200}"
REPLICA_BASE_PORT="${CHAOS_REPLICA_BASE_PORT:-9300}"
NATIVE_PORT="${CHAOS_NATIVE_PORT:-9400}"
# The Kafka gateway listeners (#225): kafka-0 for the standalones of
# scenarios 16 and 26, kafka-1 for the leader of scenario 17, kafka-2 for the leader of
# scenario 18, kafka-3 for the leader of scenarios 19 and 20, kafka-4 and
# kafka-5 for the two partitions of scenarios 21 and 24, kafka-5 again for
# scenario 25's leader (24 also takes
# replica-4, replica-5 and data-metrics 4 and 5 for its second range's
# followers, and checks its own bound), and kafka-6 to kafka-8 for the three
# candidates of scenarios 27, 28 and 30 to 32 (#751, candidate_kafka_port; one
# scenario at a time, in either shape). Above the
# candidate natives (NATIVE_PORT + 11..13) so the default layout has no overlap.
KAFKA_BASE_PORT="${CHAOS_KAFKA_BASE_PORT:-$((NATIVE_PORT + 20))}"
# Observability endpoints (#224). Every node gets one so scenarios can gate on
# /readyz instead of grepping stdout: a ready marker is a one-shot edge, and a
# scenario that needs to know whether a node is STILL ready after a partition or
# a disk fills has nothing to re-grep for.
META_METRICS_BASE_PORT="${CHAOS_META_METRICS_BASE_PORT:-9500}"
DATA_METRICS_BASE_PORT="${CHAOS_DATA_METRICS_BASE_PORT:-9600}"
REGISTER_HOST_PREFIX="${CHAOS_REGISTER_HOST_PREFIX:-10.0.0}"
REGISTER_PORT="${CHAOS_REGISTER_PORT:-9200}"
READY_TIMEOUT_SECONDS="${CHAOS_READY_TIMEOUT_SECONDS:-20}"
ELECTION_TIMEOUT_SECONDS="${CHAOS_ELECTION_TIMEOUT_SECONDS:-30}"
PROGRESS_TIMEOUT_SECONDS="${CHAOS_PROGRESS_TIMEOUT_SECONDS:-30}"
# What a retrying producer may live through (start_retrying_producer, which
# says where the two numbers come from).
PRODUCE_MAX_RETRIES="${CHAOS_PRODUCE_MAX_RETRIES:-3}"
PRODUCE_MAX_ACK_GAP_MS="${CHAOS_PRODUCE_MAX_ACK_GAP_MS:-10000}"
STOP_TIMEOUT_SECONDS="${CHAOS_STOP_TIMEOUT_SECONDS:-10}"

meta_peer_port()  { echo "$((META_PEER_BASE_PORT + $1))"; }
meta_admin_port() { echo "$((META_ADMIN_BASE_PORT + $1))"; }
meta_host() {
  if [[ -n "${VTOP_META_HOST_PREFIX:-}" ]]; then
    echo "$VTOP_META_HOST_PREFIX.$1"
  else
    echo "$META_HOST"
  fi
}
meta_metrics_port() { echo "$((META_METRICS_BASE_PORT + $1))"; }
meta_metrics_addr() { echo "$(meta_host "$1"):$(meta_metrics_port "$1")"; }
# 0 is the leader/standalone; 1 and 2 are the followers.
data_metrics_port() { echo "$((DATA_METRICS_BASE_PORT + $1))"; }
data_metrics_addr() { echo "$DATA_HOST:$(data_metrics_port "$1")"; }
replica_port()    { echo "$((REPLICA_BASE_PORT + $1))"; }
native_addr()     { echo "$DATA_HOST:$NATIVE_PORT"; }
replica_addr()    { echo "$DATA_HOST:$(replica_port "$1")"; }

SCENARIO="${SCENARIO:-$(basename "${0%.sh}")}"

log()  { printf '[%s] %s\n' "$SCENARIO" "$*"; }
# Failures go to stderr, not stdout. Helpers like `start_follower` return a pid
# on stdout, so callers routinely capture or discard it — and a `fail` written
# to stdout inside one of those disappears, leaving a bare `exit 1` with no
# reason anywhere. The diagnosis matters most exactly when it is hardest to see.
fail() { printf '[%s] FAIL: %s\n' "$SCENARIO" "$*" >&2; exit 1; }

require_command() { # <command> <installation/remediation hint>
  local command="$1" hint="$2"
  command -v "$command" > /dev/null 2>&1 \
    || fail "required command '$command' is unavailable. $hint"
}

preflight_common_tools() {
  require_command openssl "Install OpenSSL or make it available on PATH."
  require_command python3 "Install Python 3 or make it available on PATH."
  require_command df "Install a POSIX df implementation so scratch capacity can be checked."
  require_command awk "Install a POSIX awk implementation."
  require_command grep "Install a POSIX grep implementation."
  require_command sed "Install a POSIX sed implementation."
  # Health gating (#224) polls each node's /readyz over HTTP.
  require_command curl "Install curl; the harness gates node readiness on the /readyz endpoint."
  # meta_admin_read bounds each attempt with GNU timeout: the admin transport
  # has no per-request deadline of its own, so a wedged endpoint would
  # otherwise hold the read past the deadline it advertises.
  require_command timeout "Install GNU coreutils."
}

require_integer_in_range() { # <name> <value> <minimum> <maximum>
  local name="$1" value="$2" minimum="$3" maximum="$4"
  [[ "$value" =~ ^[0-9]+$ ]] \
    || fail "$name must be an integer, got '$value'"
  local numeric=$((10#$value))
  (( numeric >= minimum && numeric <= maximum )) \
    || fail "$name must be between $minimum and $maximum, got '$value'"
}

preflight_settings() {
  [[ "$CHAOS_PROFILE" =~ ^[A-Za-z0-9_-]+$ ]] \
    || fail "CHAOS_PROFILE contains unsupported characters: '$CHAOS_PROFILE'"
  case "$CHAOS_TRANSPORT" in
    tls) ;;
    plaintext) log "CHAOS_TRANSPORT=plaintext: every plane without TLS, on loopback; candidates and promotion are refused in this mode" ;;
    *) fail "CHAOS_TRANSPORT must be tls or plaintext, not '$CHAOS_TRANSPORT'" ;;
  esac
  case "${CHAOS_GROUP_COMMIT:-}" in
    "") ;;
    on|off) log "CHAOS_GROUP_COMMIT=$CHAOS_GROUP_COMMIT: every leader, standalone and candidate config says \`group_commit: { enabled: $([[ "$CHAOS_GROUP_COMMIT" == on ]] && echo true || echo false) }\`" ;;
    *) fail "CHAOS_GROUP_COMMIT must be on or off (or unset, for the binary's default), not '$CHAOS_GROUP_COMMIT'" ;;
  esac
  require_integer_in_range CHAOS_META_PEER_BASE_PORT "$META_PEER_BASE_PORT" 1024 65529
  require_integer_in_range CHAOS_META_ADMIN_BASE_PORT "$META_ADMIN_BASE_PORT" 1024 65529
  require_integer_in_range CHAOS_REPLICA_BASE_PORT "$REPLICA_BASE_PORT" 1024 65532
  # Candidate mode (#284) derives per-node native ports at base+11..base+13,
  # so the ceiling leaves that headroom — the same reasoning as the metrics
  # bases below.
  require_integer_in_range CHAOS_NATIVE_PORT "$NATIVE_PORT" 1024 65522
  # Nine listeners (kafka-0..8), so the base may be at most 65527 (review).
  require_integer_in_range CHAOS_KAFKA_BASE_PORT "$KAFKA_BASE_PORT" 1024 65527
  # Ceilings are the highest port each family actually derives: metadata ids
  # run 1..5 so the top base is 65535-5, and data indices run 0..3 — index 3 is
  # the replacement replica (#242) — so the top base is 65535-3. A tighter bound
  # would reject a valid override; a looser one accepts a base whose highest
  # derived port is above 65535 and fails much later as an invalid address.
  require_integer_in_range CHAOS_META_METRICS_BASE_PORT "$META_METRICS_BASE_PORT" 1024 65530
  # Data indices run 0..3 for the fixed-role scenarios and 11..13 for the
  # candidate scenario (#284), so the top base is 65535-13.
  require_integer_in_range CHAOS_DATA_METRICS_BASE_PORT "$DATA_METRICS_BASE_PORT" 1024 65522
  require_integer_in_range CHAOS_REGISTER_PORT "$REGISTER_PORT" 1 65535
  require_integer_in_range CHAOS_FENCING_EPOCH "$FENCING_EPOCH" 1 2147483647
  require_integer_in_range CHAOS_READY_TIMEOUT_SECONDS "$READY_TIMEOUT_SECONDS" 1 3600
  require_integer_in_range CHAOS_ELECTION_TIMEOUT_SECONDS "$ELECTION_TIMEOUT_SECONDS" 1 3600
  require_integer_in_range CHAOS_PROGRESS_TIMEOUT_SECONDS "$PROGRESS_TIMEOUT_SECONDS" 1 3600
  require_integer_in_range CHAOS_PRODUCE_MAX_RETRIES "$PRODUCE_MAX_RETRIES" 0 1000
  require_integer_in_range CHAOS_PRODUCE_MAX_ACK_GAP_MS "$PRODUCE_MAX_ACK_GAP_MS" 1 3600000
  require_integer_in_range CHAOS_STOP_TIMEOUT_SECONDS "$STOP_TIMEOUT_SECONDS" 1 3600

  local labels=() endpoints=() id existing
  for id in 1 2 3 4 5; do
    labels+=("meta-peer-$id" "meta-admin-$id" "meta-metrics-$id")
    endpoints+=(
      "$(meta_host "$id"):$(meta_peer_port "$id")"
      "$(meta_host "$id"):$(meta_admin_port "$id")"
      "$(meta_metrics_addr "$id")"
    )
  done
  for id in 0 1 2 3; do
    labels+=("replica-$id")
    endpoints+=("$(replica_addr "$id")")
  done
  labels+=("native")
  endpoints+=("$(native_addr)")
  labels+=("native-p1")
  endpoints+=("$DATA_HOST:$((NATIVE_PORT + 2))")
  for id in 0 1 2 3 4 5 6 7 8; do
    labels+=("kafka-$id")
    endpoints+=("$(kafka_addr "$id")")
  done
  for id in 0 1 2 3; do
    labels+=("data-metrics-$id")
    endpoints+=("$(data_metrics_addr "$id")")
  done
  # Candidates (scenario 14) derive their own listeners at offsets 11..13
  # above the shared bases; a base override that lands one of those on an
  # occupied port must fail HERE, not at a mid-scenario bind (review).
  for id in 1 2 3; do
    labels+=("candidate-native-$id" "candidate-metrics-$id")
    endpoints+=(
      "$(candidate_native_addr "$id")"
      "$(data_metrics_addr "$((id + 10))")"
    )
  done
  for ((id = 0; id < ${#endpoints[@]}; id++)); do
    for ((existing = 0; existing < id; existing++)); do
      if [[ "${endpoints[$id]}" == "${endpoints[$existing]}" ]]; then
        fail "configured listen-address collision: ${labels[$id]} and ${labels[$existing]} both use ${endpoints[$id]}. Choose distinct CHAOS_*_HOST/PORT values."
      fi
    done
  done
}

preflight_workdir() {
  local minimum_mib="${CHAOS_MIN_FREE_MIB:-256}"
  [[ "$minimum_mib" =~ ^[0-9]+$ ]] \
    || fail "CHAOS_MIN_FREE_MIB must be a non-negative integer, got '$minimum_mib'"

  local write_probe="$WORKDIR/.vtop-write-probe-$$"
  if ! (umask 077; printf 'vtop-live-chaos\n' > "$write_probe"); then
    fail "scratch directory is not writable: $WORKDIR. Set CHAOS_WORKDIR to a writable local filesystem."
  fi
  rm -f "$write_probe"

  local available_kib
  available_kib="$(LC_ALL=C df -Pk "$WORKDIR" 2>/dev/null | awk 'NR == 2 { print $4 }')"
  if [[ ! "$available_kib" =~ ^[0-9]+$ ]]; then
    fail "could not determine free space for $WORKDIR. Set CHAOS_WORKDIR to a local filesystem visible to df."
  fi
  if (( available_kib < minimum_mib * 1024 )); then
    fail "only $((available_kib / 1024)) MiB is free at $WORKDIR; at least $minimum_mib MiB is required. Set CHAOS_WORKDIR to a larger filesystem or lower CHAOS_MIN_FREE_MIB only after reviewing scenario sizes."
  fi

  # A noexec scratch mount is supported: generated LD_PRELOAD shims are linked
  # under target/live-chaos instead. Report it because ad-hoc executable fault
  # helpers must use an exec-enabled path, and make the remedy explicit.
  local exec_probe="$WORKDIR/.vtop-exec-probe-$$"
  printf '#!/bin/sh\nexit 0\n' > "$exec_probe"
  chmod 700 "$exec_probe"
  if ! "$exec_probe" > /dev/null 2>&1; then
    log "NOTICE: $WORKDIR does not permit executable files (likely a noexec mount); the harness will keep generated shims under $REPO_ROOT/target/live-chaos. For other executable fixtures, set TMPDIR or VTOP_TEST_EXEC_TMPDIR to a writable exec-enabled directory."
  fi
  rm -f "$exec_probe"
}

require_mount_namespace() {
  require_command unshare "Install util-linux and enable unprivileged user namespaces, or run this scenario in a container that permits mount namespaces."
  require_command mount "Install util-linux mount support."
  local probe_dir="$WORKDIR/.vtop-mountns-probe"
  mkdir -p "$probe_dir"
  # The single quotes are deliberate: `$1` must be expanded by the INNER bash
  # -c, which receives $probe_dir as its positional argument. Expanding it here
  # would inline the path into the script text and break on any path needing
  # quoting.
  # shellcheck disable=SC2016
  if ! unshare -rm bash -c \
    'mount -t tmpfs -o size=1m tmpfs "$1" && touch "$1/probe"' bash "$probe_dir" \
    > /dev/null 2>&1; then
    rmdir "$probe_dir" 2>/dev/null || true
    fail "unprivileged user/mount namespaces or tmpfs mounts are unavailable. Enable the host's unprivileged-userns setting, or run in a container/VM with user and mount namespaces enabled."
  fi
  rmdir "$probe_dir" 2>/dev/null || true
}

require_network_namespace() {
  require_command unshare "Install util-linux and enable unprivileged user namespaces."
  require_command mount "Install util-linux mount support."
  require_command ip "Install iproute2."
  require_command iptables "Install iptables with namespace support."
  require_command timeout "Install GNU coreutils."
  if ! unshare -Urnm bash -c \
    'mount -t tmpfs tmpfs /run && mkdir -p /run/netns && ip link add vtop-preflight type bridge && iptables -L >/dev/null' \
    > /dev/null 2>&1; then
    fail "network-namespace packet filtering is unavailable. Enable unprivileged user/network namespaces and iptables, or run scenario 06 in a Linux container/VM with those capabilities."
  fi
}

prepare_shim_dir() {
  SHIM_DIR="${CHAOS_SHIM_DIR:-$REPO_ROOT/target/live-chaos}"
  if ! mkdir -p "$SHIM_DIR"; then
    fail "cannot create fault-shim directory $SHIM_DIR. Set CHAOS_SHIM_DIR to a writable local directory."
  fi
  local probe="$SHIM_DIR/.vtop-shim-write-probe-$$"
  if ! (umask 077; printf 'probe\n' > "$probe"); then
    fail "fault-shim directory is not writable: $SHIM_DIR. Set CHAOS_SHIM_DIR to a writable local directory."
  fi
  rm -f "$probe"
}

# start_node runs in $(...) subshells, so PIDs are tracked in a file, not a
# shell array — otherwise cleanup would never see them.
cleanup() {
  local code=$?
  if [[ -n "${WORKDIR:-}" && -f "$WORKDIR/pids" ]]; then
    while read -r pid; do
      kill -9 "$pid" 2>/dev/null || true
    done < "$WORKDIR/pids"
  fi
  wait 2>/dev/null || true
  # A script that mounts or stops something undoes it here, before the work
  # directory goes (the engine sweep's faults, #725).
  if declare -F chaos_extra_cleanup > /dev/null; then chaos_extra_cleanup || true; fi
  if [[ "${CHAOS_KEEP:-0}" != "1" && "${WORKDIR_GENERATED:-0}" == "1" ]]; then
    rm -rf "$WORKDIR"
  elif [[ -n "${WORKDIR:-}" ]]; then
    log "workdir kept: $WORKDIR"
  fi
  if [[ $code -eq 0 ]]; then log "PASS"; else log "FAILED (exit $code)"; fi
  exit $code
}
trap cleanup EXIT

init_workdir() {
  if [[ -n "${CHAOS_WORKDIR:-}" ]]; then
    WORKDIR="$CHAOS_WORKDIR"
    WORKDIR_GENERATED=0
    mkdir -p "$WORKDIR" \
      || fail "cannot create CHAOS_WORKDIR=$WORKDIR; choose a writable local filesystem"
  else
    local scratch_root="${CHAOS_TMPDIR:-${TMPDIR:-/tmp}}"
    require_command mktemp "Install GNU/coreutils mktemp or provide an exact CHAOS_WORKDIR."
    if [[ -n "${CHAOS_TMPDIR:-}" && ! -d "$scratch_root" ]]; then
      mkdir -p "$scratch_root" \
        || fail "cannot create CHAOS_TMPDIR=$scratch_root; choose a writable parent directory"
    fi
    [[ -d "$scratch_root" ]] \
      || fail "temporary root does not exist: $scratch_root. Create it or set TMPDIR/CHAOS_WORKDIR to a writable directory."
    WORKDIR="$(mktemp -d "$scratch_root/vtop-chaos.XXXXXX")" \
      || fail "cannot create scratch space under $scratch_root. Set TMPDIR or CHAOS_WORKDIR to a writable filesystem."
    WORKDIR_GENERATED=1
  fi
  preflight_workdir
  mkdir -p "$WORKDIR/logs" \
    || fail "cannot create log directory under $WORKDIR; set CHAOS_WORKDIR to a writable filesystem"
  CERTS="$WORKDIR/certs"
  if [[ "${CHAOS_NO_CERTS:-0}" != "1" ]]; then
    NATIVE_CLIENT_CN="$PRINCIPAL_ID" "$SCRIPT_DIR/gen-certs.sh" "$CERTS" 1 2 3 4 5 6 -- \
      "$LEADER_UUID" "$FOLLOWER1_UUID" "$FOLLOWER2_UUID" "$SPARE_UUID" > /dev/null
  fi
  log "workdir=$WORKDIR"
}

require_binaries() {
  preflight_settings
  preflight_common_tools
  [[ -x "$VTOP_NODE" ]] || fail "missing $VTOP_NODE — build vtop-node with the Cargo profile selected by CHAOS_PROFILE (release uses --release; debug uses the default dev profile)"
  [[ -x "$VTOPCTL" ]] || fail "missing $VTOPCTL — build vtop-cli (--no-default-features skips librdkafka; the default features serve too) with the Cargo profile selected by CHAOS_PROFILE (release uses --release; debug uses the default dev profile)"
  "$VTOP_NODE" --help > /dev/null 2>&1 \
    || fail "cannot execute $VTOP_NODE. Its filesystem may be mounted noexec; rebuild with CARGO_TARGET_DIR on an exec-enabled filesystem."
  "$VTOPCTL" --help > /dev/null 2>&1 \
    || fail "cannot execute $VTOPCTL. Its filesystem may be mounted noexec; rebuild with CARGO_TARGET_DIR on an exec-enabled filesystem."
}

# ---------------------------------------------------------------------------
# Config emission
# ---------------------------------------------------------------------------

# install_config <path> — read a config body from stdin and put it in place
# atomically.
#
# Config emitters are called per-invocation, not once: `meta_admin` re-emits
# its client config on every call. Scenario 01 runs a proposal loop in the
# background while the foreground drives membership changes, so two writers
# re-emit the same path concurrently — and a plain `> "$cfg"` redirect
# truncates in place, leaving a window where a reader parses a half-written
# file. That surfaced as `missing field 'endpoint'`, an error about the
# harness's own scratch file that looks like a product failure and points
# nowhere near the race. `mv` within a directory is atomic: a reader sees
# either the previous complete config or the new one, never a fragment.
install_config() {
  local path="$1" tmp
  tmp="$(mktemp "$path.XXXXXX")" || return 1
  cat > "$tmp"
  mv -f "$tmp" "$path"
}

# emit_meta_config <node-id> <peer-ids...>
emit_meta_config() {
  local id="$1"; shift
  local cfg="$WORKDIR/meta-$id.yaml"
  {
    echo "node_id: $id"
    echo "cluster_id: $CLUSTER_ID"
    echo "data_dir: $WORKDIR/meta-$id"
    echo "peer_listen: \"$(meta_host "$id"):$(meta_peer_port "$id")\""
    echo "admin_listen: \"$(meta_host "$id"):$(meta_admin_port "$id")\""
    echo "peers:"
    local peer
    for peer in "$@"; do
      echo "  - { id: $peer, addr: \"$(meta_host "$peer"):$(meta_peer_port "$peer")\", server_name: \"localhost\" }"
    done
    if transport_plaintext; then
      echo "peer_transport: plaintext"
      echo "admin_transport: plaintext"
    else
      echo "tls: { ca: $CERTS/ca.pem, cert: $CERTS/meta-$id.pem, key: $CERTS/meta-$id-key.pem }"
    fi
    # Admin authorization is opt-in (#238), and the harness leaves it off by
    # default so every pre-existing scenario keeps exercising the unrestricted
    # endpoint. Scenario 11 sets META_ADMIN_OPERATORS to turn it on. Note that
    # an EMPTY value is not the same as an unset one: unset omits the block
    # (permissive), while empty emits a block naming no operators, which is the
    # strictest possible policy.
    if [[ -n "${META_ADMIN_OPERATORS+x}" ]]; then
      echo "admin_authorization:"
      echo "  operator_common_names:"
      local operator
      for operator in ${META_ADMIN_OPERATORS}; do
        echo "    - \"$operator\""
      done
    fi
    echo "observability: { listen: \"$(meta_metrics_addr "$id")\" }"
  } | install_config "$cfg"
  echo "$cfg"
}

# emit_admin_config <node-id> — client config for vtopctl meta, operator cert
# that asks this node and no other. For what one node says of itself, and for a
# scenario that wants a certain node to refuse.
emit_admin_config() {
  emit_admin_config_as "$1" admin
}

# emit_leader_admin_config <node-id> — the same, asking <node-id> first and
# following the metadata leader to any of the voters 1 to 3.
emit_leader_admin_config() {
  local id="$1" cfg="$WORKDIR/admin-leader-from-$1.yaml"
  {
    cat "$(emit_admin_config "$id")"
    emit_voter_list "peers"
  } | install_config "$cfg"
  echo "$cfg"
}

# emit_admin_config_as <node-id> <cert-basename> — speak to the admin endpoint
# as an arbitrary certificate holder.
#
# Exists so a scenario can present a DATA-NODE certificate to the admin
# endpoint and prove it is refused. Without this the harness could only ever
# test the happy path, because every admin call would use the operator cert
# that the policy is designed to permit.
emit_admin_config_as() {
  local id="$1"
  local cert="$2"
  local cfg="$WORKDIR/admin-$id-$cert.yaml"
  {
    echo "endpoint: \"$(meta_host "$id"):$(meta_admin_port "$id")\""
    echo "server_name: \"localhost\""
    if transport_plaintext; then
      echo "transport: plaintext"
    else
      echo "ca_cert: $CERTS/ca.pem"
      echo "client_cert: $CERTS/$cert.pem"
      echo "client_key: $CERTS/$cert-key.pem"
    fi
  } | install_config "$cfg"
  echo "$cfg"
}

emit_range_yaml() {
  echo "range: { topic: \"$TOPIC\", topic_epoch: 1, range_id: $RANGE_ID, range_generation: 0 }"
}

# emit_group_commit_yaml [indent] — the `group_commit:` line CHAOS_GROUP_COMMIT
# asks for (#752), or nothing when it is unset, so a run without the switch
# writes byte-for-byte the config it always did and the binary's default
# decides. Every emitter of a node that takes produce requests calls it: a
# leader, a standalone node, a candidate and a promoted follower. A follower
# never does: the node refuses an enabled section there (a follower takes no
# produce request). The group-commit lane of live chaos sets `on`
# (.github/workflows/live-chaos-group-commit.yml); `off` writes the section
# disabled, which is how a run keeps the old path once the default flips.
# Validated in preflight_settings; returns 0 when unset, so it is safe as the
# last command of an emitter's group.
emit_group_commit_yaml() {
  local indent="${1:-}"
  case "${CHAOS_GROUP_COMMIT:-}" in
    on) echo "${indent}group_commit: { enabled: true }" ;;
    off) echo "${indent}group_commit: { enabled: false }" ;;
    *) ;;
  esac
}

# emit_leader_config <role: leader|standalone>
emit_leader_config() {
  local role="$1"
  local cfg="$WORKDIR/data-leader-$role.yaml"
  {
    echo "role: $role"
    echo "node_uuid: $LEADER_UUID"
    echo "cluster_id: $CLUSTER_ID"
    echo "data_dir: $WORKDIR/data-leader"
    echo "fencing_epoch: $FENCING_EPOCH"
    # The on-disk format a NEW range is created in (#240): unset keeps the
    # binary's default. Scenarios that assert the promotion boundary marker
    # set v2, the only format whose frames can carry one.
    [[ -n "${CHAOS_SEGMENT_FORMAT:-}" ]] \
      && echo "segment_format: $CHAOS_SEGMENT_FORMAT"
    # Left at the engine default unless a scenario asks otherwise. A scenario
    # that needs SEALED segments — the only kind that transfer — sets this small
    # so the range rolls under its own load instead of being sealed offline,
    # which is both closer to a real deployment and the only way a leader stays
    # servable while it happens.
    [[ -n "${CHAOS_MAX_SEGMENT_BYTES:-}" ]] \
      && echo "max_segment_bytes: $CHAOS_MAX_SEGMENT_BYTES"
    [[ -n "${CHAOS_MAX_SEGMENT_RECORDS:-}" ]] \
      && echo "max_segment_records: $CHAOS_MAX_SEGMENT_RECORDS"
    [[ -n "${CHAOS_MAX_GROUP_BYTES:-}" ]] \
      && echo "max_group_bytes: $CHAOS_MAX_GROUP_BYTES"
    [[ -n "${CHAOS_MAX_RECORD_BYTES:-}" ]] \
      && echo "max_record_bytes: $CHAOS_MAX_RECORD_BYTES"
    emit_group_commit_yaml
    # Nodes allowed to pull sealed segments beyond this leader's followers. A
    # replacement replica needs naming here for the duration of its repair: it
    # is being repaired precisely because it is not a follower yet.
    if [[ -n "${CHAOS_TRANSFER_PEERS:-}" ]]; then
      echo "transfer_peers:"
      local peer
      for peer in ${CHAOS_TRANSFER_PEERS}; do
        echo "  - $peer"
      done
    fi
    true
    emit_range_yaml
    echo "segment_id: $SEGMENT_ID"
    echo "native_listen: \"$(native_addr)\""
    # The leader answers the replica-status RPC too, so lag is measured
    # against its boundary rather than the furthest-ahead follower (#224).
    echo "replica_listen: \"$(replica_addr 0)\""
    if [[ "$role" == "leader" ]]; then
      echo "followers:"
      echo "  - { node_uuid: $FOLLOWER1_UUID, addr: \"$(replica_addr 1)\", server_name: \"localhost\" }"
      echo "  - { node_uuid: $FOLLOWER2_UUID, addr: \"$(replica_addr 2)\", server_name: \"localhost\" }"
    fi
    if transport_plaintext; then
      echo "replica_transport: plaintext"
      echo "native_transport: plaintext"
    else
      echo "replica_tls: { ca: $CERTS/ca.pem, cert: $CERTS/data-1.pem, key: $CERTS/data-1-key.pem }"
      echo "native_tls: { ca: $CERTS/ca.pem, cert: $CERTS/data-1.pem, key: $CERTS/data-1-key.pem }"
    fi
    echo "principal_id: $PRINCIPAL_ID"
    echo "observability: { listen: \"$(data_metrics_addr 0)\" }"
  } | install_config "$cfg"
  echo "$cfg"
}

# emit_lease_yaml <meta-id> [data-cert-basename] — the `lease` block that hands
# leadership to the metadata plane (#223).
#
# The certificate is the DATA NODE's own (CN = its node UUID), not the metadata
# node's. This block drives `AcquireRangeLease`/`RenewRangeLease` proposals
# naming this broker as holder, so the credential it presents must be the one
# that identifies this broker. It previously reused `meta-$id.pem` — a
# convenience that went unnoticed because nothing inspected admin identity, and
# which meant a data node claimed to be the metadata node it was calling.
# Admin authorization (#238) rejects that, correctly: a metadata voter's
# certificate is not a lease credential.
emit_lease_yaml() {
  local id="$1" cert="${2:-data-1}"
  echo "lease:"
  echo "  admin_endpoint: \"$(meta_host "$id"):$(meta_admin_port "$id")\""
  echo "  server_name: \"localhost\""
  echo "  topic_uuid: $TOPIC_UUID"
  if transport_plaintext; then
    echo "  transport: plaintext"
  else
    echo "  tls: { ca: $CERTS/ca.pem, cert: $CERTS/$cert.pem, key: $CERTS/$cert-key.pem }"
  fi
  echo "  lease_duration_ms: $LEASE_DURATION_MS"
  echo "  renew_interval_ms: $LEASE_RENEW_MS"
  echo "  poll_interval_ms: $LEASE_POLL_MS"
  # All three voters, in every scenario: a metadata election can come at any
  # time on a loaded host, also where nothing touches the metadata plane, and a
  # node that knows one voter only is without metadata once another one leads.
  emit_voter_list "  admin_peers"
}

# emit_voter_list <key> — the metadata voters 1 to 3 under <key>, which is what
# a client follows a redirect with (#292).
emit_voter_list() {
  local m
  echo "$1:"
  for m in 1 2 3; do
    echo "    - { node_id: $m, endpoint: \"$(meta_host "$m"):$(meta_admin_port "$m")\" }"
  done
}

# emit_follower_config <n: 0|1|2|3> [data_dir] [fencing_epoch] [watch-meta-id]
#
# 0 is the node that leads the static scenarios, for one that brings it back as
# a follower (35); 3 is the spare.
#
# `fencing_epoch` is the epoch this follower starts at. With a WATCH-META-ID it
# also gets a `lease` block and learns granted epochs from metadata on its own
# (#239), which is what a replicated lease-driven range needs: without it a
# follower asserts the configured epoch forever and fences the leader out of
# its own quorum the moment metadata mints a newer one.
#
# A watching follower ignores the epoch argument and starts at 0; see below.
emit_follower_config() {
  local n="$1"
  local dir="${2:-$WORKDIR/data-follower-$n}"
  local epoch="${3:-$FENCING_EPOCH}"
  local watch_meta_id="${4:-}"
  # A watching follower starts at epoch floor 0, overriding whatever was asked
  # for. Adoption is monotonic (`fetch_max`), so a follower configured ABOVE
  # the epoch metadata grants would never come down to meet it and would
  # refuse every append forever — the failure looks like a fencing bug and is
  # really a config floor. Same reasoning as emit_leader_config_with_lease.
  if [[ -n "$watch_meta_id" ]]; then
    epoch=0
  fi
  local uuid cert
  case "$n" in
    0) uuid="$LEADER_UUID"; cert="data-1" ;;
    1) uuid="$FOLLOWER1_UUID"; cert="data-2" ;;
    2) uuid="$FOLLOWER2_UUID"; cert="data-3" ;;
    3) uuid="$SPARE_UUID"; cert="data-4" ;;
    *) fail "unknown follower $n" ;;
  esac
  local cfg="$WORKDIR/data-follower-$n.yaml"
  {
    echo "role: follower"
    echo "node_uuid: $uuid"
    echo "cluster_id: $CLUSTER_ID"
    echo "data_dir: $dir"
    echo "fencing_epoch: $epoch"
    # The on-disk format a NEW range is created in (#240): unset keeps the
    # binary's default. Scenarios that assert the promotion boundary marker
    # set v2, the only format whose frames can carry one.
    [[ -n "${CHAOS_SEGMENT_FORMAT:-}" ]] \
      && echo "segment_format: $CHAOS_SEGMENT_FORMAT"
    [[ -n "${CHAOS_MAX_SEGMENT_BYTES:-}" ]] \
      && echo "max_segment_bytes: $CHAOS_MAX_SEGMENT_BYTES"
    [[ -n "${CHAOS_MAX_SEGMENT_RECORDS:-}" ]] \
      && echo "max_segment_records: $CHAOS_MAX_SEGMENT_RECORDS"
    [[ -n "${CHAOS_MAX_GROUP_BYTES:-}" ]] \
      && echo "max_group_bytes: $CHAOS_MAX_GROUP_BYTES"
    [[ -n "${CHAOS_MAX_RECORD_BYTES:-}" ]] \
      && echo "max_record_bytes: $CHAOS_MAX_RECORD_BYTES"
    # Nodes allowed to pull sealed segments beyond this leader's followers. A
    # replacement replica needs naming here for the duration of its repair: it
    # is being repaired precisely because it is not a follower yet.
    if [[ -n "${CHAOS_TRANSFER_PEERS:-}" ]]; then
      echo "transfer_peers:"
      local peer
      for peer in ${CHAOS_TRANSFER_PEERS}; do
        echo "  - $peer"
      done
    fi
    true
    emit_range_yaml
    echo "segment_id: $SEGMENT_ID"
    echo "replica_listen: \"$(replica_addr "$n")\""
    if transport_plaintext; then
      echo "replica_transport: plaintext"
    else
      echo "replica_tls: { ca: $CERTS/ca.pem, cert: $CERTS/$cert.pem, key: $CERTS/$cert-key.pem }"
    fi
    echo "observability: { listen: \"$(data_metrics_addr "$n")\" }"
    # Its OWN certificate, as on a leader: the watcher authenticates to the
    # admin endpoint as this broker, and #238 refuses anything else.
    #
    # An `if`, not `[[ … ]] && …`: as the last statement in this group a false
    # test would make the group exit 1, and `pipefail` turns that into a failed
    # pipeline under `set -e` — breaking every follower that is NOT watching.
    if [[ -n "$watch_meta_id" ]]; then
      emit_lease_yaml "$watch_meta_id" "$cert"
    fi
  } | install_config "$cfg"
  echo "$cfg"
}

# Config for `vtopctl node status`: the leader plus both followers, so lag is
# measured against the replica whose commit boundary defines the range.
emit_node_status_config() {
  local cfg="$WORKDIR/node-status.yaml"
  {
    emit_range_yaml
    if transport_plaintext; then
      echo "transport: plaintext"
    else
      echo "ca_cert: $CERTS/ca.pem"
      echo "client_cert: $CERTS/data-1.pem"
      echo "client_key: $CERTS/data-1-key.pem"
    fi
    echo "replicas:"
    echo "  - { node_uuid: $LEADER_UUID, addr: \"$(replica_addr 0)\", server_name: \"localhost\", role: leader }"
    echo "  - { node_uuid: $FOLLOWER1_UUID, addr: \"$(replica_addr 1)\", server_name: \"localhost\" }"
    echo "  - { node_uuid: $FOLLOWER2_UUID, addr: \"$(replica_addr 2)\", server_name: \"localhost\" }"
  } | install_config "$cfg"
  echo "$cfg"
}

# A client config pinned to a specific fencing epoch, for proving that a stale
# epoch is refused.
# emit_client_config_at_epoch <fencing-epoch> [producer-epoch]
#
# The PRODUCER epoch is overridable — distinct from the range fencing epoch —
# because idempotent producers require gap-free sequences. Sequence state is
# keyed on (producer_id, producer_epoch), so bumping the producer epoch opens a
# fresh sequence space starting at 0 and fences the previous session. That is
# the only way for this producer to resume after a failover: its id is pinned
# to the authenticated principal, so it cannot present a different identity,
# and promotion truncates to the verified quorum floor, so it cannot know where
# its old sequence space now ends.
emit_client_config_at_epoch() {
  local epoch="$1" producer_epoch="${2:-1}"
  local cfg="$WORKDIR/client-epoch-$epoch-p$producer_epoch.yaml"
  {
    echo "cluster_id: $CLUSTER_ID"
    echo "principal_id: $PRINCIPAL_ID"
    echo "producer_id: $PRODUCER_ID"
    echo "producer_epoch: $producer_epoch"
    echo "fencing_epoch: $epoch"
    emit_range_yaml
    echo "server_name: \"localhost\""
    if ! transport_plaintext; then
      echo "tls: { ca: $CERTS/ca.pem, cert: $CERTS/client.pem, key: $CERTS/client-key.pem }"
    fi
  } | install_config "$cfg"
  echo "$cfg"
}

emit_client_config() {
  local cfg="$WORKDIR/client.yaml"
  {
    echo "cluster_id: $CLUSTER_ID"
    echo "principal_id: $PRINCIPAL_ID"
    echo "producer_id: $PRODUCER_ID"
    echo "producer_epoch: 1"
    echo "fencing_epoch: $FENCING_EPOCH"
    emit_range_yaml
    echo "server_name: \"localhost\""
    if ! transport_plaintext; then
      echo "tls: { ca: $CERTS/ca.pem, cert: $CERTS/client.pem, key: $CERTS/client-key.pem }"
    fi
  } | install_config "$cfg"
  echo "$cfg"
}

# Client config that authenticates as the LEADER on the replica plane
# (replica-status probes).
emit_replica_probe_config() {
  local cfg="$WORKDIR/replica-probe.yaml"
  {
    echo "cluster_id: $CLUSTER_ID"
    echo "principal_id: $PRINCIPAL_ID"
    echo "producer_id: $PRODUCER_ID"
    echo "producer_epoch: 1"
    echo "fencing_epoch: $FENCING_EPOCH"
    emit_range_yaml
    echo "server_name: \"localhost\""
    if ! transport_plaintext; then
      echo "tls: { ca: $CERTS/ca.pem, cert: $CERTS/data-1.pem, key: $CERTS/data-1-key.pem }"
    fi
  } | install_config "$cfg"
  echo "$cfg"
}

# ---------------------------------------------------------------------------
# Process lifecycle
# ---------------------------------------------------------------------------

# start_command <log-name> <ready-marker> <command...> — echoes the PID
start_command() {
  local name="$1" marker="$2"; shift 2
  local logfile="$WORKDIR/logs/$name.log"
  "$@" > "$logfile" 2>&1 &
  local pid=$!
  echo "$pid" >> "$WORKDIR/pids"
  local deadline=$((SECONDS + READY_TIMEOUT_SECONDS))
  until grep -q "$marker" "$logfile" 2>/dev/null; do
    if ! kill -0 "$pid" 2>/dev/null; then
      sed 's/^/    /' "$logfile" >&2 || true
      if grep -q "Address already in use" "$logfile" 2>/dev/null; then
        fail "$name could not bind its listen address. Stop the process using the configured ports, select different CHAOS_*_PORT values, or run the harness in an isolated host/network namespace."
      fi
      fail "$name exited before becoming ready"
    fi
    [[ $SECONDS -lt $deadline ]] \
      || fail "$name not ready after ${READY_TIMEOUT_SECONDS}s (see $logfile)"
    sleep 0.1
  done
  echo "$pid"
}

# ---------------------------------------------------------------------------
# Health gating (#224)
# ---------------------------------------------------------------------------
#
# The ready MARKER on stdout proves a node reached the end of its startup path
# exactly once. The /readyz LEVEL proves it is servable right now, which is a
# different and stronger claim: a marker cannot go back to false when a leader
# is fenced, a partition heals, or a disk fills. Scenarios that care about the
# current state ask the endpoint.

# probe_readyz <addr> — echoes the HTTP status; 000 when unreachable.
#
# curl already writes `000` and exits non-zero when it cannot connect, so an
# `|| echo 000` fallback would concatenate a second one and yield `000000` —
# which matches no comparison and silently turns every "wait until it stops
# answering" into a timeout. Take curl's own output and normalise anything that
# is not three digits.
probe_readyz() {
  local code
  code="$(curl -s -o /dev/null -w '%{http_code}' --max-time 2 "http://$1/readyz" 2>/dev/null)"
  case "$code" in
    [0-9][0-9][0-9]) echo "$code" ;;
    *) echo "000" ;;
  esac
}

# await_ready <addr> <what> [timeout-seconds] — block until /readyz is 200.
await_ready() {
  local addr="$1" what="$2" limit="${3:-$READY_TIMEOUT_SECONDS}"
  local deadline=$((SECONDS + limit)) code
  while :; do
    code="$(probe_readyz "$addr")"
    [[ "$code" == "200" ]] && return 0
    [[ $SECONDS -lt $deadline ]] || break
    sleep 0.1
  done
  # Serve the reason, not just the code: /readyz answers "not ready: <why>",
  # which is the whole point of the level carrying a reason.
  local body
  body="$(curl -s --max-time 2 "http://$addr/readyz" 2>/dev/null || echo '<unreachable>')"
  fail "$what not ready after ${limit}s (http $code): $body"
}

# await_not_ready <addr> <what> [timeout-seconds] — block until /readyz is NOT
# 200. Used where a scenario asserts that a node correctly withdrew itself, e.g.
# a leaseholder that metadata has fenced.
await_not_ready() {
  local addr="$1" what="$2" limit="${3:-$READY_TIMEOUT_SECONDS}"
  local deadline=$((SECONDS + limit)) code
  while :; do
    code="$(probe_readyz "$addr")"
    [[ "$code" != "200" ]] && return 0
    [[ $SECONDS -lt $deadline ]] || break
    sleep 0.1
  done
  fail "$what still reports ready after ${limit}s; it should have withdrawn"
}

# metric_value <addr> <metric-name> — the value of a single unlabelled sample,
# or of the first sample when the metric carries labels. Prometheus text is
# `name{labels} value`, so the value is always the last field. Non-zero when
# the endpoint did not answer or the metric is absent.
#
# SCRAPED WHOLE, THEN PARSED — never `curl | grep -m1`, which is how this was
# written and how it failed. `grep -m1` closes the pipe on its first match; a
# curl still writing the rest of a large /metrics body then dies of SIGPIPE
# with exit 23, and under `pipefail` the pipeline reports failure while having
# printed a PERFECTLY GOOD value on stdout. Guarded callers (`|| value=""`)
# threw that value away; the unguarded ones took `set -e` and killed the
# scenario outright.
#
# That is not theoretical: scenario 08 died exactly this way in CI
# (`FAILED (exit 23)`) on the read immediately after a 500-record quorum
# produce — the produce is what made the body big enough for curl to still be
# writing. The size of a metrics page is not something a caller can reason
# about, so the pipeline had to go rather than be made conditional.
#
# The herestring has no pipeline at all, so awk's `exit` after the first match
# costs nothing and can starve no writer.
metric_value() {
  local addr="$1" metric="$2" body value
  body="$(curl -s --max-time 5 "http://$addr/metrics" 2>/dev/null)" || return 1
  value="$(awk -v pattern="^$metric" '$0 ~ pattern { print $NF; exit }' <<< "$body")"
  [[ -n "$value" ]] || return 1
  printf '%s\n' "$value"
}

# sample_metric <addr> <metric> — one gauge's integer value, RETRIED under the
# progress deadline (review): a single scrape can miss — the exporter holds a
# lock the append path also takes and answers "absent" rather than block — and
# a scenario that samples a healthy node must not abort on that. Persistent
# absence still fails, through the caller, once the deadline passes.
sample_metric() {
  local addr="$1" metric="$2"
  local deadline=$((SECONDS + PROGRESS_TIMEOUT_SECONDS)) value
  while :; do
    if value="$(metric_value "$addr" "$metric")"; then
      printf '%s\n' "${value%.*}"
      return 0
    fi
    [[ $SECONDS -lt $deadline ]] || return 1
    sleep 0.2
  done
}

# count_raft_leaders <meta-ids...> — how many nodes report themselves leader.
# Anything but 1 is an incident: 0 is an outage, 2 is split brain.
count_raft_leaders() {
  local id total=0 value
  for id in "$@"; do
    value="$(curl -s --max-time 5 "http://$(meta_metrics_addr "$id")/metrics" 2>/dev/null \
      | awk -F' ' '/^vtop_meta_raft_state\{state="leader"\}/ {print $NF}')"
    [[ "$value" == "1" ]] && total=$((total + 1))
  done
  echo "$total"
}

# await_replicas_settled <expected-offset> <config> — block until every replica
# reports the offset, then return.
#
# Quorum produce acknowledges once the leader plus a MAJORITY of followers are
# durable, so a third replica can legitimately still be catching up the instant
# produce returns. Asserting zero lag immediately would fail a run that
# satisfied quorum durability exactly as designed. Waiting for the tail to
# settle is the assertion that is actually true.
await_replicas_settled() {
  local expected="$1" cfg="$2"
  local deadline=$((SECONDS + PROGRESS_TIMEOUT_SECONDS)) lags
  while :; do
    if "$VTOPCTL" node status --config "$cfg" --json > "$WORKDIR/node-status.json" 2>&1; then
      lags="$(python3 -c "
import json
d=json.load(open('$WORKDIR/node-status.json'))
print(','.join(str(r['lag_records']) for r in d['replicas']))
")"
      [[ "$lags" == "0,0,0" ]] && return 0
    fi
    [[ $SECONDS -lt $deadline ]] \
      || fail "replicas did not all reach offset $expected within ${PROGRESS_TIMEOUT_SECONDS}s (lags: ${lags:-unknown})"
    sleep 0.2
  done
}

# ---------------------------------------------------------------------------
# Range leases (#223)
# ---------------------------------------------------------------------------

# lease_field <meta-id[,meta-id...]> <jq-ish python path> — read one field of
# the range lease through the linearizable read.
#
# More than one id, comma separated, asks each in turn and takes the first
# answer (#751), and after them the voters 1 to 3 that were not named: the
# leader can be another one by now. Only the metadata leader answers the
# linearizable read, and in
# the co-located shape the process a scenario kills may BE the metadata leader:
# a reader pinned to its id would ask a corpse until the deadline. The callers
# that kill a co-located node pass the survivors (lease_readers_without).
lease_field() { # <meta-id[,meta-id...]> <python expression over `d`>
  local ids="$1" expr="$2" id value
  local -a readers
  IFS=',' read -ra readers <<< "$ids"
  for id in 1 2 3; do
    [[ ",$ids," == *",$id,"* ]] || readers+=("$id")
  done
  for id in "${readers[@]}"; do
    if value="$(lease_field_from "$id" "$expr")"; then
      printf '%s\n' "$value"
      return 0
    fi
  done
  return 1
}

lease_field_from() { # <meta-id> <python expression over `d`>
  local id="$1" expr="$2"
  timeout --kill-after=1 10 "$VTOPCTL" --json meta range-lease --config "$(emit_admin_config "$id")" \
    --topic-uuid "$TOPIC_UUID" --range-uuid "$RANGE_ID" 2>/dev/null \
    | python3 -c "
import json,sys
try:
    d = json.load(sys.stdin)
except Exception:
    sys.exit(1)
print($expr)
" 2>/dev/null
}

# await_lease_holder <meta-id> <expected-holder-uuid> [timeout] — block until
# metadata reports the range held by that node; echoes the fencing epoch.
#
# This is the failover assertion: it is what proves a follower actually took
# the range rather than the range simply stopping.
await_lease_holder() {
  local id="$1" expected="$2" limit="${3:-$ELECTION_TIMEOUT_SECONDS}"
  local deadline=$((SECONDS + limit)) holder epoch
  # The failure evidence #318 needed and did not have: a bare
  # "holder: none" cannot distinguish reads that kept FAILING from
  # metadata that truly held no lease, and those verdicts point at
  # different bugs. Count both, and remember every distinct holder
  # observed, so a recurrence carries its own diagnosis.
  local reads_ok=0 reads_failed=0 observed=""
  while :; do
    # A transient failed read — a metadata group mid-election refuses the
    # linearizable read — consumes its share of the timeout rather than
    # aborting the scenario under `set -e`.
    if holder="$(lease_field "$id" "d['lease']['holder_node_uuid'] if d.get('lease') else ''")"; then
      reads_ok=$((reads_ok + 1))
      local tag="${holder:-none}"
      [[ " $observed " == *" $tag "* ]] || observed="$observed $tag"
    else
      holder=""
      reads_failed=$((reads_failed + 1))
    fi
    if [[ "$holder" == "$expected" ]]; then
      # The epoch follow-up is a metadata read too: a run where the holder
      # answers but this one keeps failing must count as read failures, or
      # the evidence points away from the exact fault it is reporting.
      if epoch="$(lease_field "$id" "d['lease']['fencing_epoch']")" && [[ -n "$epoch" ]]; then
        echo "$epoch"
        return 0
      else
        reads_failed=$((reads_failed + 1))
      fi
    fi
    [[ $SECONDS -lt $deadline ]] \
      || fail "range not held by $expected after ${limit}s (last holder: ${holder:-none}; \
${reads_ok} reads answered, ${reads_failed} failed; holders observed:${observed:- none})"
    sleep 0.2
  done
}

# assert_fenced_produce <addr> <stale-epoch> <message> — a produce presenting a
# superseded epoch must be refused BECAUSE it is fenced.
#
# Quorum durability, not local-fsync: a replicated leader rejects local-fsync
# as an invalid durability before it ever reaches the epoch check, so that
# refusal would prove nothing. And the failure must name fencing — accepting
# any failed produce would let a connection refused or a TLS mismatch pass as
# a fencing proof.
#
# The optional 4th argument records the attempt in the scenario's history
# (#728) as a batch the checker must never find visible (`--fenced-probe`:
# a `Fenced` answer on its own does not say whether the batch was appended
# first, so the client records it as unknown unless told the target is
# fenced). The record carries a producer sequence no other producer in a
# scenario reaches (FENCED_PROBE_SEQUENCE), so if it ever surfaced it could
# not pass for one of the stream's own records. The sequence cannot change
# the answer: the broker checks the range's fencing epoch before it looks at
# sequences.
FENCED_PROBE_SEQUENCE=1099511627776 # 2^40
assert_fenced_produce() {
  local addr="$1" epoch="$2" message="$3" history="${4:-}"
  local record=()
  [[ -n "$history" ]] \
    && record=(--history "$history" --fenced-probe --first-sequence "$FENCED_PROBE_SEQUENCE")
  if "$VTOP_NODE" produce --client-config "$(emit_client_config_at_epoch "$epoch")" \
    --addr "$addr" --records 1 --batch 1 --durability quorum \
    ${record[@]+"${record[@]}"} \
    > "$WORKDIR/logs/fenced-produce.log" 2>&1; then
    fail "$message"
  fi
  grep -qi "fenced" "$WORKDIR/logs/fenced-produce.log" \
    || fail "produce failed for a reason other than fencing (see \
$WORKDIR/logs/fenced-produce.log): $message"
}

# await_acked_floor <acked-file> <floor> [<producer-pid> <producer-log>] —
# block until the producer's persisted acknowledged floor reaches <floor>. The
# producer rewrites the file after every acknowledged batch, so this is how a
# scenario knows a kill will land mid-flight rather than after the fact.
#
# With the pid of a producer this shell started, a producer that has exited
# below the floor fails the wait at once, with its exit status and its last
# log line: nobody is left to raise the floor, and "never reached within 30s"
# would name the wait instead of the refusal that ended it.
await_acked_floor() {
  local file="$1" floor="$2" producer="${3:-}" producer_log="${4:-}"
  local deadline=$((SECONDS + PROGRESS_TIMEOUT_SECONDS)) acked gone code
  while :; do
    # Asked before the floor is read, so the last thing a producer persisted
    # before it exited is still seen.
    gone=0
    if [[ -n "$producer" ]] && ! kill -0 "$producer" 2>/dev/null; then gone=1; fi
    acked="$(cat "$file" 2>/dev/null)" || acked=""
    if [[ "$acked" =~ ^[0-9]+$ ]]; then
      [[ "$acked" -ge "$floor" ]] && return 0
    else
      acked="unreadable ($file)" # not there yet, or no number: never "0"
    fi
    if [[ "$gone" == 1 ]]; then
      code=0
      wait "$producer" 2>/dev/null || code=$?
      fail "the producer exited (status $code) with the acknowledged floor $acked, \
below $floor: $(tail -n 1 "$producer_log" 2>/dev/null || echo "no log at '$producer_log'")"
    fi
    [[ $SECONDS -lt $deadline ]] \
      || fail "acknowledged floor $acked never reached $floor within ${PROGRESS_TIMEOUT_SECONDS}s"
    sleep 0.1
  done
}

# --- a producer that outlives a transient refusal ------------------------------
# `vtop-node produce` exits at the first refusal. A cluster with one replica
# down answers "Overloaded quorum not reached" whenever the other follower
# misses one metadata read: that follower
# refuses the batch until its next read (LEASE_POLL_MS), and the leader reports
# it once its wait for the dead replica runs out (2 s, vtop-broker's
# ack_timeout). Run 51064947282 failed scenario 23 on one such refusal.
#
# So a stream that has to survive a dead replica goes through
# start_retrying_producer, which sends the refused batch again from the
# acknowledged floor, under the same producer id, epoch and sequences: to the
# broker, and to check_history.py, the same request. It is bounded, because a
# range that stays refused is what the scenarios are there to find:
#   * at most PRODUCE_MAX_RETRIES (3) retries in the whole stream, each at
#     least PRODUCE_RETRY_SPACING_MS (2.2 s) after the attempt before it and
#     after the last acknowledgement. The refusing replica is back within one
#     poll, so one retry is what the known case needs. A range that does not
#     recover is refused a fourth time after 7 to 9 s, and that fails. The
#     spacing is what makes the count a time: a leader that is waiting for a
#     dead replica refuses after 2 s, but one that has an answer from both
#     followers refuses at once (the repair drill, whose broken replica runs),
#     and three retries were then over in 1.2 s;
#   * at most PRODUCE_MAX_ACK_GAP_MS (10 s) between two acknowledgements, from
#     the start of the stream to its end. That catches a leader which accepts a
#     batch and never answers, and one that recovers too slowly. The longest
#     gap of 1,296 campaign runs of scenario 23 was 619 ms, but for that one.
# And it retries only from replica_out on, which the scenario calls when it has
# taken a replica away. Until then every replica is up, and one refusal is a
# finding: it ends the stream, as every other refusal does at any time (the
# broker's other "Overloaded" ones too: request capacity, byte window), and a
# lost connection and a dead leader. A scenario whose claim is that a healthy
# quorum acknowledges everything has no use for it.
RETRYING_PRODUCER_PID=""
PRODUCER_SUMMARY=""
PRODUCE_RETRY_SPACING_MS=2200
PRODUCE_GAVE_UP=4 # the exit status of a stream that ran into a bound
QUORUM_REFUSAL="error: produce rejected: Overloaded quorum not reached"

# replica_out <name> — the scenario has just stopped or killed a replica: from
# here on the stream <name> may retry a batch refused for want of a quorum. A
# refusal takes the leader's 2 s wait, so one that this replica's absence
# explains cannot come before the call that follows its kill.
replica_out() { : > "$WORKDIR/$1.replica-out"; }

# longest_ack_gap_ms <ack-log> <start-ms> <end-ms> — the longest time without
# an acknowledgement in [start, end], both ends included, so a stream that is
# silent now counts. The log is `produce --ack-log`'s: wall-clock microseconds
# first on each line. A log that is not there is an error, never "no gap".
longest_ack_gap_ms() {
  [[ -r "$1" ]] || return 1
  awk -v last="$2" -v end="$3" '
    NF == 3 { at = $1 / 1000; if (at > end) at = end
              if (at - last > gap) gap = at - last
              if (at > last) last = at }
    END { if (end - last > gap) gap = end - last; printf "%.0f\n", gap }' "$1"
}

# produce_with_retries <name> <leader-pid> <acked-file> <records> <produce args...>
# — the background half of start_retrying_producer. Exits with the client's
# status, or PRODUCE_GAVE_UP; the last line of its log says why.
produce_with_retries() {
  local name="$1" leader="$2" acked="$3" records="$4"
  shift 4
  local out="$WORKDIR/logs/$name.log" acks="$WORKDIR/$name.acks"
  local floor=0 retries=0 started code refusal gap idle sent acked_at pause
  started="$(cat "$WORKDIR/$name.started")"
  # stop_retrying_producer's TERM: the client in flight (or the pause before
  # the next one) goes first, so nothing moves the acknowledged floor
  # afterwards. `$!` names it from the moment it exists; `idle` is what `$!` is while there is none, and it starts as a
  # child that is over, never a process of the scenario's.
  : &
  idle=$!
  trap 'if [[ "$!" != "$idle" ]]; then kill -9 "$!" 2>/dev/null || true; wait "$!" 2>/dev/null || true; fi; exit 143' TERM
  while :; do
    sent="$(wall_ms)"
    "$VTOP_NODE" produce "$@" --records "$((records - floor))" --first-sequence "$floor" \
      --acked-file "$acked" --ack-log "$acks" --request-timeout-ms "$PRODUCE_MAX_ACK_GAP_MS" \
      >> "$out" 2>&1 &
    echo "$!" >> "$WORKDIR/pids"
    code=0
    wait "$!" || code=$?
    idle="$!"
    refusal="$(tail -n 1 "$out")"
    if [[ $code -ne 1 || "$refusal" != "$QUORUM_REFUSAL"* ]]; then
      exit "$code"
    fi
    if [[ ! -e "$WORKDIR/$name.replica-out" ]]; then
      echo "produce_not_retried: every replica is up; refusal: $refusal" >> "$out"
      exit "$code"
    fi
    if ! kill -0 "$leader" 2>/dev/null; then
      echo "produce_not_retried: the leader (pid $leader) is gone; last refusal: $refusal" >> "$out"
      exit "$code"
    fi
    gap="$(longest_ack_gap_ms "$acks" "$started" "$(wall_ms)")" || gap=unknown
    # The floor as the client persisted it. An unreadable one is not zero.
    floor="$(cat "$acked" 2>/dev/null)" || floor=""
    if [[ ! "$floor" =~ ^[0-9]+$ || "$gap" == unknown ]]; then
      echo "produce_gave_up: cannot read where to resume ($acked: '$floor', $acks: gap $gap); last refusal: $refusal" >> "$out"
      exit "$PRODUCE_GAVE_UP"
    fi
    if [[ $retries -ge $PRODUCE_MAX_RETRIES || $gap -gt $PRODUCE_MAX_ACK_GAP_MS ]]; then
      echo "produce_gave_up at floor $floor after $retries retries (at most $PRODUCE_MAX_RETRIES) and up to $gap ms without an acknowledgement (at most $PRODUCE_MAX_ACK_GAP_MS); last refusal: $refusal" >> "$out"
      exit "$PRODUCE_GAVE_UP"
    fi
    retries=$((retries + 1))
    echo "$retries" > "$WORKDIR/$name.retries"
    echo "produce_retry $retries from floor $floor after: $refusal" >> "$out"
    log "$name: retry $retries from the acknowledged floor $floor, after: $refusal"
    # The attempt may have been acknowledging batches for a long time.
    acked_at="$(tail -n 1 "$acks" | awk '{ printf "%d", $1 / 1000 }')"
    [[ "${acked_at:-0}" -le "$sent" ]] || sent="$acked_at"
    pause=$((sent + PRODUCE_RETRY_SPACING_MS - $(wall_ms)))
    [[ $pause -ge 200 ]] || pause=200
    sleep "$((pause / 1000)).$(printf %03d $((pause % 1000)))" &
    wait "$!"
    idle="$!"
  done
}

# start_retrying_producer <name> <leader-pid> <acked-file> <records> <produce args...>
# — produce sequences 0 to <records> in the background and set
# RETRYING_PRODUCER_PID. The records, the sequence, the acked file, the ack log
# and the request timeout are set here; the rest are the caller's. Its output
# goes to logs/<name>.log.
start_retrying_producer() {
  local name="$1"
  wall_ms > "$WORKDIR/$name.started"
  echo 0 > "$WORKDIR/$name.retries"
  produce_with_retries "$@" &
  RETRYING_PRODUCER_PID=$!
  echo "$RETRYING_PRODUCER_PID" >> "$WORKDIR/pids"
}

# stop_retrying_producer <name> <end-ms> — stop it, client included, hold the
# stream to its bounds up to <end-ms> (wall_ms when the scenario ended it, by
# killing the leader or here), and set PRODUCER_SUMMARY for the RESULT line.
stop_retrying_producer() {
  local name="$1" end="$2" code=0 gap retries last
  kill -TERM "$RETRYING_PRODUCER_PID" 2>/dev/null || true
  wait "$RETRYING_PRODUCER_PID" 2>/dev/null || code=$?
  retries="$(cat "$WORKDIR/$name.retries" 2>/dev/null)" \
    || fail "no retry count at $WORKDIR/$name.retries"
  last="$(tail -n 1 "$WORKDIR/logs/$name.log" 2>/dev/null)" || last="no log at $WORKDIR/logs/$name.log"
  gap="$(longest_ack_gap_ms "$WORKDIR/$name.acks" "$(cat "$WORKDIR/$name.started")" "$end")" \
    || fail "no acknowledgement times at $WORKDIR/$name.acks"
  # shellcheck disable=SC2034 # read by the scenarios
  PRODUCER_SUMMARY="produce_retries=$retries longest_ack_gap_ms=$gap"
  [[ $code -ne $PRODUCE_GAVE_UP ]] \
    || fail "the producer ran into its bounds: $last"
  # 143 is the TERM above. A stream that a refusal had ended before it, after
  # the scenario's last look at the floor, was not stopped by the scenario.
  if [[ $code -ne 143 && "$last" == *"produce rejected: "* \
    && "$last" != "produce_not_retried: the leader "* ]]; then
    fail "a refusal had ended the producer (status $code): $last"
  fi
  [[ $gap -le $PRODUCE_MAX_ACK_GAP_MS ]] \
    || fail "no batch was acknowledged for $gap ms, over the $PRODUCE_MAX_ACK_GAP_MS ms a \
transient refusal may cost ($retries retries; see $WORKDIR/logs/$name.log)"
}

# follower_committed_offset <n> — a follower's durable commit boundary, from
# its own metrics endpoint. Used after a leader kill to promote the replica
# that actually holds the acknowledged floor: quorum produce only guarantees
# the floor reached SOME majority, not any one particular follower.
#
# FAILS when the read does not answer; it does NOT report 0. It used to, and
# that is a dangerous answer from this particular helper: 0 is also what a
# replica that legitimately holds nothing reports, so an unreachable endpoint
# and an empty replica were the same number. Callers use this value to choose
# which replica to PROMOTE — so a scrape that failed could hand the range to
# the replica WITHOUT the acknowledged floor, in scenarios whose whole purpose
# is proving no acknowledged record is lost. A helper cannot know whether its
# caller is polling (where a missed read is nothing) or deciding (where it is
# everything), so it reports what happened and lets the caller say.
follower_committed_offset() {
  local n="$1" value
  value="$(metric_value "$(data_metrics_addr "$n")" vtop_broker_local_committed_offset)" \
    || return 1
  printf '%s\n' "$value"
}

# await_follower_committed_offset <n> — the same reading, WAITED FOR rather
# than sampled once.
#
# The gauge is legitimately absent for a moment: `FollowerCollector` omits it
# when its non-blocking read finds the append path holding the lock, and right
# after a leader kill there may be no earlier sample left standing to report.
# So a single read fails runs that are perfectly healthy (review) — while
# promoting on an invented zero fails the safety claim the scenario exists to
# make. Polling is the only answer that serves both: wait for the replica to
# say something, and let a deadline, not one unlucky scrape, decide that it
# never will.
await_follower_committed_offset() {
  local n="$1" deadline=$((SECONDS + PROGRESS_TIMEOUT_SECONDS)) value
  while :; do
    if value="$(follower_committed_offset "$n")"; then
      printf '%s\n' "$value"
      return 0
    fi
    [[ $SECONDS -lt $deadline ]] || return 1
    sleep 0.2
  done
}

# await_verified_floor <client-cfg> <addr> <floor> — retry verify until the
# acknowledged floor is readable. Immediately after a failover the boundary a
# quorum could PROVE may sit below the floor until the new leader's replication
# stream catches the lagging follower up; the eventual assertion is the one
# that is actually promised.
# The optional 4th argument bounds CONTENT verification. Records past the
# acknowledged floor may have been written by a producer whose sequences do not
# equal their offsets — after a failover the resuming producer bumps its epoch
# and restarts at sequence 0 — so their bytes are not reconstructible from the
# offset. Structure (contiguity, high watermark) is still checked throughout.
await_verified_floor() {
  local cfg="$1" addr="$2" floor="$3" content_through="${4:-}" value_bytes="${5:-}"
  local deadline=$((SECONDS + PROGRESS_TIMEOUT_SECONDS))
  # `${bound[@]+"${bound[@]}"}` at the use site, not a bare `"${bound[@]}"`:
  # bash 3.2 — which is what macOS ships — treats an EMPTY array expansion as
  # an unbound variable under `set -u`. The scenarios that always pass a
  # content bound never hit it, so it sat here until one that does not came
  # along, and it aborted a subshell rather than the run: the verification was
  # skipped and the scenario reported PASS.
  local bound=()
  [[ -n "$content_through" ]] && bound=(--verify-content-through "$content_through")
  # THE WIDTH THE RECORDS WERE WRITTEN AT. `verify` reconstructs each expected
  # value from the offset, so a scenario that produced at a non-default width
  # compares real bytes against 128-byte expectations and never converges — it
  # times out reporting a durability failure that is really an argument
  # mismatch.
  [[ -n "$value_bytes" ]] && bound+=(--value-bytes "$value_bytes")
  # THE OFFSETS A CONSUMER MAY LEGITIMATELY NEVER SEE (#240): every promotion
  # on a v2 range appends one boundary marker — a record the consumer
  # boundary filters — so the consumer's view skips one offset per epoch that
  # was ever promoted. A scenario that runs v2 sets this to an upper bound it
  # can justify (epochs are minted from 1, so the current epoch bounds the
  # markers); zero, the default and every v1 scenario, keeps the dense
  # contract where any skipped offset is a lost record.
  [[ -n "${CHAOS_MAX_OFFSET_GAPS:-}" ]] && bound+=(--max-offset-gaps "$CHAOS_MAX_OFFSET_GAPS")
  # CHAOS_READ_HISTORY names a history file (#728): every attempt that reads
  # to the high watermark records what it saw there, including the attempts
  # that come up short of the floor. Those are real reads of committed data,
  # and the checker holds them to the same rules as the last one.
  [[ -n "${CHAOS_READ_HISTORY:-}" ]] && bound+=(--dump "$CHAOS_READ_HISTORY")
  while :; do
    if "$VTOP_NODE" verify --client-config "$cfg" --addr "$addr" \
      --expect-at-least "$floor" ${bound[@]+"${bound[@]}"} \
      > "$WORKDIR/logs/verify-after-failover.log" 2>&1; then
      return 0
    fi
    [[ $SECONDS -lt $deadline ]] \
      || fail "post-failover verify never covered the $floor acknowledged records \
(see $WORKDIR/logs/verify-after-failover.log)"
    sleep 0.5
  done
}

# --- operation histories (#728) ----------------------------------------------
# A scenario's clients record what they did and saw — `produce --history`, one
# line per batch invoked and answered; `verify --dump`, every record a read
# found — under $WORKDIR/history, and check_history holds the whole history to
# the replicated log's promises: every acknowledged record read back once, at
# its acknowledged offset, in order, and nothing visible that no producer
# could have written (a fenced leader's refused batch included). See
# scripts/live-chaos/history/check_history.py for the rules.

# history_file <name> — the path one client appends its history to.
history_file() {
  mkdir -p "$WORKDIR/history" || fail "cannot create $WORKDIR/history"
  printf '%s/history/%s.jsonl\n' "$WORKDIR" "$1"
}

# record_read <client-config> <addr> [max-offset-gaps] — one read to the
# committed high watermark, recorded in the read history whatever it finds,
# for a scenario about to judge a run the checker should see first. It never
# fails: a read that verify rejects leaves nothing in the history.
record_read() {
  "$VTOP_NODE" verify --client-config "$1" --addr "$2" --expect-at-least 0 \
    --max-offset-gaps "${3:-0}" --dump "$(history_file read)" \
    > "$WORKDIR/logs/record-read.log" 2>&1 || true
}

# --- control-plane histories (#728) -------------------------------------------
# Who led, recorded beside what the clients did: record_control.py polls each
# metadata node's Raft status, reads the range's lease through metadata (a
# linearizable read, rotated over the nodes), and scrapes each data node's own
# view of whether it is the authorized leaseholder, stamping every
# observation with the instants it was asked for and answered.
# check_control.py holds that to one Raft leader per term, one lease holder
# and one acting data-plane leader per epoch, linearizable lease reads, and a
# deposed leader stopping by its lease's deadline. The files live under
# history/control/, apart from the data-plane files check_history.py reads.
CONTROL_RECORDER_PID=""
CONTROL_RECORDER_STARTED=0

# control_history_start <meta-ids...> [-- <name>=<metrics-addr>=<node-uuid> ...]
# Starts the recorder in the background; check_history checks what it has
# written, and the scenario's exit stops it. CHAOS_CONTROL_LEASE_MS,
# CHAOS_CONTROL_STATUS_MS and CHAOS_CONTROL_NODE_MS set the polling intervals.
control_history_start() {
  local -a args=()
  while [[ $# -gt 0 && "$1" != "--" ]]; do
    args+=(--meta "$1=$(emit_admin_config "$1")")
    shift
  done
  [[ "${1:-}" == "--" ]] && shift
  while [[ $# -gt 0 ]]; do
    args+=(--node "$1")
    shift
  done
  [[ -z "$CONTROL_RECORDER_PID" ]] || fail "control_history_start: a recorder is already running"
  mkdir -p "$WORKDIR/history/control" || fail "cannot create $WORKDIR/history/control"
  python3 "$SCRIPT_DIR/history/record_control.py" \
    --out "$WORKDIR/history/control/control.jsonl" --vtopctl "$VTOPCTL" \
    --topic "$TOPIC_UUID" --range "$RANGE_ID" \
    --lease-interval-ms "${CHAOS_CONTROL_LEASE_MS:-500}" \
    --status-interval-ms "${CHAOS_CONTROL_STATUS_MS:-2000}" \
    --node-interval-ms "${CHAOS_CONTROL_NODE_MS:-400}" \
    "${args[@]}" > "$WORKDIR/logs/control-recorder.log" 2>&1 &
  CONTROL_RECORDER_PID=$!
  CONTROL_RECORDER_STARTED=1
  echo "$CONTROL_RECORDER_PID" >> "$WORKDIR/pids"
}

# control_history_stop — stop the recorder; it finishes the line it is writing.
control_history_stop() {
  [[ -n "$CONTROL_RECORDER_PID" ]] || return 0
  kill -TERM "$CONTROL_RECORDER_PID" 2>/dev/null || true
  wait "$CONTROL_RECORDER_PID" 2>/dev/null || true
  CONTROL_RECORDER_PID=""
}

# check_control_history — check what the recorder has written so far. The
# recorder keeps running, so a scenario that goes on (scenario 23's second
# failover) is recorded and checked again; a line it is writing at that
# moment is ignored as cut short. A scenario that started the recorder is
# held to it (review of #904): the recorder must still be running, and the
# history must hold an answered observation of every kind, or a recorder that
# failed or saw nothing would pass as a clean history. The summary is kept in
# logs/control-check.json either way.
check_control_history() {
  local files=("$WORKDIR"/history/control/*.jsonl) report="$WORKDIR/logs/control-check.json"
  local -a require=()
  if [[ "$CONTROL_RECORDER_STARTED" == 1 ]]; then
    [[ -e "${files[0]}" ]] \
      || fail "the control recorder wrote nothing (see $WORKDIR/logs/control-recorder.log)"
    if [[ -n "$CONTROL_RECORDER_PID" ]] && ! kill -0 "$CONTROL_RECORDER_PID" 2>/dev/null; then
      fail "the control recorder stopped before the history was checked (see $WORKDIR/logs/control-recorder.log)"
    fi
    require=(--require-observations)
  fi
  [[ -e "${files[0]}" ]] || return 0
  if ! python3 "$SCRIPT_DIR/history/check_control.py" ${require[@]+"${require[@]}"} "${files[@]}" \
    > "$report" 2>&1; then
    cat "$report" >&2
    fail "the control-plane history breaks a leadership promise (see $report)"
  fi
  log "control history checked: $(python3 -c '
import json, sys
d = json.load(open(sys.argv[1]))
o = d["observations"]
n = lambda op: o.get(op, {}).get("ok", 0)
print(n("lease_read"), "lease reads,", n("meta_status"), "Raft status reads,", n("node_lease"),
      "data-node reads; epochs led", d["epochs_led"])
' "$report")"
}

# check_history — check every history file the scenario
# recorded. The summary is kept in logs/history-check.json either way. A
# control-plane history, when one was recorded, is checked too.
check_history() {
  local files=("$WORKDIR"/history/*.jsonl) report="$WORKDIR/logs/history-check.json"
  [[ -e "${files[0]}" ]] || fail "no history was recorded under $WORKDIR/history"
  check_control_history
  if ! python3 "$SCRIPT_DIR/history/check_history.py" "${files[@]}" \
    > "$report" 2>&1; then
    cat "$report" >&2
    fail "the operation history breaks the log's promises (see $report)"
  fi
  log "history checked: $(python3 -c '
import json, sys
d = json.load(open(sys.argv[1]))
print(d["acknowledged_records"], "acknowledged records over", d["reads"],
      "read(s); batches", d["batches"], "; high watermark", d["high_watermark"])
' "$report")"
}

# assert_metric_present <addr> <metric-name> — the scrape contract, checked
# live. A renamed metric silently blanks a dashboard panel while the node keeps
# working perfectly, so the harness pins the names it publishes.
assert_metric_present() {
  local addr="$1" metric="$2" body
  body="$(curl -s --max-time 5 "http://$addr/metrics" 2>/dev/null || true)"
  grep -q "^$metric" <<< "$body" \
    || fail "$metric is missing from http://$addr/metrics; a renamed metric blanks its dashboard panel"
}

start_node() { # <log-name> <ready-marker> <vtop-node args...>
  local name="$1" marker="$2"; shift 2
  start_command "$name" "$marker" "$VTOP_NODE" "$@"
}

start_meta_node() { # <id> <peer-ids...>
  local id="$1" pid; shift
  local cfg; cfg="$(emit_meta_config "$id" "$@")"
  if [[ -n "${VTOP_META_NETNS_PREFIX:-}" ]]; then
    pid="$(start_command "meta-$id" "meta_node_ready" \
      ip netns exec "$VTOP_META_NETNS_PREFIX$id" "$VTOP_NODE" meta --config "$cfg")"
  else
    pid="$(start_node "meta-$id" "meta_node_ready" meta --config "$cfg")"
  fi
  # A node inside its own network namespace is not reachable from here, so the
  # marker remains the only available signal for those. Everywhere else the
  # health gate is authoritative.
  if [[ -z "${VTOP_META_NETNS_PREFIX:-}" ]]; then
    await_ready "$(meta_metrics_addr "$id")" "meta-$id"
  fi
  echo "$pid"
}

start_leader() {
  local pid; pid="$(start_node "data-leader" "data_node_ready" data --config "$(emit_leader_config leader)")"
  await_ready "$(data_metrics_addr 0)" "data-leader"
  echo "$pid"
}

# emit_leader_config_with_lease <meta-id> [label] — a leader whose fencing epoch
# is metadata's to decide (#223), rather than a fixed configured value.
#
# The configured epoch is rewritten to 0: it is only the monotonic FLOOR of the
# broker's epoch view, and metadata mints epochs from 1. Keeping the harness's
# fixed epoch (18) would sit the floor above every real grant, so the broker
# would ignore them all and keep serving the static epoch — the scenario would
# then pass without metadata-driven fencing ever being exercised.
emit_leader_config_with_lease() {
  local id="$1" label="${2:-lease}"
  local cfg="$WORKDIR/data-leader-$label.yaml"
  emit_leader_config leader > /dev/null
  {
    sed 's/^fencing_epoch: .*/fencing_epoch: 0/' "$WORKDIR/data-leader-leader.yaml"
    emit_lease_yaml "$id"
  } | install_config "$cfg"
  echo "$cfg"
}

# emit_leader_config_with_replicas <meta-id> <label> <follower-n...> — a
# lease-driven leader whose follower list is chosen rather than fixed (#242).
#
# THE REPLICA SET IS STATIC CONFIG, which is the operational fact a replacement
# has to work around: retiring a replica in metadata does not remove it from
# the leader's follower list, and adding one does not put it there. The leader
# must be restarted with the new set. That is worth exercising rather than
# hiding, because an operator who retires a replica and does not restart the
# leader still has a leader replicating to a node metadata no longer counts.
emit_leader_config_with_replicas() {
  local id="$1" label="$2"; shift 2
  local cfg="$WORKDIR/data-leader-$label.yaml"
  emit_leader_config leader > /dev/null
  {
    # Drop the fixed follower block, then re-emit the one asked for. Filtered
    # rather than rewritten so every other line of the base config — TLS,
    # listeners, principal — stays byte-identical to what the other scenarios
    # run.
    #
    # `awk`, not a `sed` range: GNU and BSD sed disagree about `{...}` inside an
    # address range, and the BSD failure is a parse error that leaves the
    # config missing whichever fields the range swallowed — which surfaces
    # three steps later as "missing field `role`".
    awk '
      /^fencing_epoch:/ { print "fencing_epoch: 0"; next }
      /^followers:/     { skip = 1; next }
      skip && /^[^ \t-]/ { skip = 0 }
      !skip             { print }
    ' "$WORKDIR/data-leader-leader.yaml"
    echo "followers:"
    local n uuid
    for n in "$@"; do
      case "$n" in
        1) uuid="$FOLLOWER1_UUID" ;;
        2) uuid="$FOLLOWER2_UUID" ;;
        3) uuid="$SPARE_UUID" ;;
        *) fail "unknown follower $n" ;;
      esac
      echo "  - { node_uuid: $uuid, addr: \"$(replica_addr "$n")\", server_name: \"localhost\" }"
    done
    emit_lease_yaml "$id"
  } | install_config "$cfg"
  echo "$cfg"
}

# start_leader_with_replicas <meta-id> <label> <follower-n...>
start_leader_with_replicas() {
  local id="$1" label="$2"; shift 2
  local pid cfg
  cfg="$(emit_leader_config_with_replicas "$id" "$label" "$@")"
  pid="$(start_node "data-leader-$label" "data_node_ready" data --config "$cfg")"
  await_ready "$(data_metrics_addr 0)" "data-leader-$label"
  echo "$pid"
}

# emit_repair_config <source-n> — a `vtopctl node repair` client config naming
# the replica to pull from.
emit_repair_config() {
  # SEPARATE STATEMENTS: `local a=1 b="$a"` expands every argument before it
  # assigns any of them, so `$a` is still unbound there — and under `set -u`
  # that aborts the whole scenario with a line number and no context.
  local n="$1"
  local cfg="$WORKDIR/node-repair-$n.yaml"
  local uuid
  case "$n" in
    0) uuid="$LEADER_UUID" ;;
    1) uuid="$FOLLOWER1_UUID" ;;
    2) uuid="$FOLLOWER2_UUID" ;;
    *) fail "unknown repair source $n" ;;
  esac
  {
    emit_range_yaml
    echo "ca_cert: $CERTS/ca.pem"
    # The SPARE's own certificate: the replica listener identifies every peer
    # by its UUID CN before dispatching a frame, so a repair pulling bytes for
    # the spare must authenticate as the spare.
    echo "client_cert: $CERTS/data-4.pem"
    echo "client_key: $CERTS/data-4-key.pem"
    echo "replicas:"
    echo "  - { node_uuid: $uuid, addr: \"$(replica_addr "$n")\", server_name: \"localhost\", role: leader }"
  } | install_config "$cfg"
  echo "$cfg"
}

# start_leader_with_lease <meta-id> [label]
start_leader_with_lease() {
  local id="$1" label="${2:-lease}" pid cfg
  cfg="$(emit_leader_config_with_lease "$id" "$label")"
  pid="$(start_node "data-leader-$label" "data_node_ready" data --config "$cfg")"
  await_ready "$(data_metrics_addr 0)" "data-leader-$label"
  echo "$pid"
}

# start_promoted_follower <n: 1|2> <meta-id> — restart follower `n` as a
# lease-driven leader over the data directory it already replicated into.
#
# This is the failover path: the replica that has the data becomes the one that
# serves it, and its lease agent must win the range from the dead leader. Its
# identity, certificate, and remaining-follower list are all derived from `n`;
# the original follower process must already be stopped, or two brokers would
# hold the same active segment.
start_promoted_follower() {
  local n="$1" id="$2" pid cfg uuid cert other other_uuid
  # A promoted follower is a leased replicated leader, which the node refuses
  # on a plaintext replica plane (scenario 15 asserts exactly that) — refused
  # here by name (review).
  transport_plaintext && fail "start_promoted_follower: promotion cannot run under CHAOS_TRANSPORT=plaintext (a leased replicated leader needs a TLS replica plane)"
  case "$n" in
    1) uuid="$FOLLOWER1_UUID"; cert="data-2"; other=2; other_uuid="$FOLLOWER2_UUID" ;;
    2) uuid="$FOLLOWER2_UUID"; cert="data-3"; other=1; other_uuid="$FOLLOWER1_UUID" ;;
    *) fail "start_promoted_follower supports followers 1 and 2, not '$n'" ;;
  esac
  cfg="$WORKDIR/data-promoted-$n.yaml"
  {
    # Same range and segment, but now serving the native port and driven by a
    # lease rather than a fixed epoch. Epoch floor 0 for the same reason as
    # emit_leader_config_with_lease: metadata's grants must not be ignored.
    echo "role: leader"
    echo "node_uuid: $uuid"
    echo "cluster_id: $CLUSTER_ID"
    echo "data_dir: $WORKDIR/data-follower-$n"
    echo "fencing_epoch: 0"
    # The on-disk format a NEW range is created in (#240): unset keeps the
    # binary's default. Scenarios that assert the promotion boundary marker
    # set v2, the only format whose frames can carry one.
    [[ -n "${CHAOS_SEGMENT_FORMAT:-}" ]] \
      && echo "segment_format: $CHAOS_SEGMENT_FORMAT"
    emit_group_commit_yaml
    emit_range_yaml
    echo "segment_id: $SEGMENT_ID"
    echo "native_listen: \"$(native_addr)\""
    echo "replica_listen: \"$(replica_addr 0)\""
    echo "followers:"
    echo "  - { node_uuid: $other_uuid, addr: \"$(replica_addr "$other")\", server_name: \"localhost\" }"
    echo "replica_tls: { ca: $CERTS/ca.pem, cert: $CERTS/$cert.pem, key: $CERTS/$cert-key.pem }"
    echo "native_tls: { ca: $CERTS/ca.pem, cert: $CERTS/$cert.pem, key: $CERTS/$cert-key.pem }"
    echo "principal_id: $PRINCIPAL_ID"
    echo "observability: { listen: \"$(data_metrics_addr 0)\" }"
    # The promoted follower acquires the lease as ITSELF, so it presents its
    # own certificate — not the original leader's and not the metadata node's.
    emit_lease_yaml "$id" "$cert"
  } | install_config "$cfg"
  pid="$(start_node "data-promoted-$n" "data_node_ready" data --config "$cfg")"
  echo "$pid"
}

# start_fenced_old_leader <meta-id> <old-epoch> — restart the dead leader
# against its old data directory, on DISTINCT ports, and do NOT gate on
# /readyz.
#
# Distinct ports because the promoted follower now owns the native and
# replica-0 addresses; reusing them would kill the restarted process on a bind
# error while `await_ready` happily polled the promoted follower's endpoint —
# the assertion would then be exercising the wrong process entirely. And no
# /readyz gate because this node must NEVER become ready: metadata holds a
# live lease for its rival, so its lease agent keeps the broker fenced. The
# caller asserts exactly that.
#
# The held epoch is seeded with the OLD grant, exactly as a restarted operator
# process would carry it — not 0. With 0, the stale-epoch produce would be
# refused by a trivial epoch mismatch before the lease machinery ever ran; the
# caller must instead wait for this node's metadata view to reflect the rival
# grant (await_metric_at_least on vtop_broker_meta_fencing_epoch) so the
# refusal it asserts is the one fencing actually provides.
start_fenced_old_leader() {
  local id="$1" old_epoch="$2" pid
  local cfg="$WORKDIR/data-leader-restarted.yaml"
  {
    sed -e "s/^fencing_epoch: .*/fencing_epoch: $old_epoch/" \
        -e "s|^native_listen: .*|native_listen: \"$(old_leader_native_addr)\"|" \
        -e "s|^replica_listen: .*|replica_listen: \"$(replica_addr 3)\"|" \
        -e "s|^observability: .*|observability: { listen: \"$(data_metrics_addr 3)\" }|" \
        "$WORKDIR/data-leader-leader.yaml"
    emit_lease_yaml "$id"
  } | install_config "$cfg"
  pid="$(start_node "data-leader-restarted" "data_node_ready" data --config "$cfg")"
  echo "$pid"
}

# await_metric_at_least <addr> <metric> <floor> <what> — block until a scraped
# gauge reaches <floor>.
await_metric_at_least() {
  local addr="$1" metric="$2" floor="$3" what="$4"
  local deadline=$((SECONDS + PROGRESS_TIMEOUT_SECONDS)) value
  while :; do
    value="$(metric_value "$addr" "$metric")" || value=""
    if [[ -n "$value" && "${value%.*}" -ge "$floor" ]]; then
      return 0
    fi
    [[ $SECONDS -lt $deadline ]] \
      || fail "$what: $metric stayed at '${value:-absent}' (< $floor) for ${PROGRESS_TIMEOUT_SECONDS}s"
    sleep 0.2
  done
}

# await_metric_equals <addr> <metric> <expected> <what> — block until a scraped
# gauge reads EXACTLY <expected>.
#
# Distinct from await_metric_at_least because some gauges are states rather
# than progress: "this replica leads the range" is 1 or 0, and a floor of 0
# would accept the 1 that means the opposite. Absence keeps polling and is
# reported as `absent`, so "the metric does not exist" and "the metric says
# something else" fail with different messages.
await_metric_equals() {
  local addr="$1" metric="$2" expected="$3" what="$4"
  local deadline=$((SECONDS + PROGRESS_TIMEOUT_SECONDS)) value
  while :; do
    value="$(metric_value "$addr" "$metric")" || value=""
    [[ "${value%.*}" == "$expected" ]] && return 0
    [[ $SECONDS -lt $deadline ]] \
      || fail "$what: $metric read '${value:-absent}', expected $expected, for ${PROGRESS_TIMEOUT_SECONDS}s"
    sleep 0.2
  done
}

# The restarted old leader's native address: one past the range's real port.
old_leader_native_addr() { echo "$DATA_HOST:$((NATIVE_PORT + 1))"; }

start_standalone() {
  local pid; pid="$(start_node "data-standalone" "data_node_ready" data --config "$(emit_leader_config standalone)")"
  await_ready "$(data_metrics_addr 0)" "data-standalone"
  echo "$pid"
}

# emit_colocated_config <meta-id> [peer-ids...] — one process, both planes
# (#215): a metadata voter and a standalone data replica composed from the
# same emitters the split-process scenarios use, under ONE observability
# endpoint. Per-role observability blocks are stripped because the co-located
# runner rejects them by design.
# The colocated node <id>'s native produce/fetch address. One per host: two
# co-located processes must not fight over one listener.
colocated_native_addr() { echo "$DATA_HOST:$((NATIVE_PORT + $1 - 1))"; }

emit_colocated_config() {
  local id="$1"; shift
  local cfg="$WORKDIR/colocated-$id.yaml"
  local uuid cert
  # Identity, directory, and ports all derive from the id: a second
  # co-located host must not reuse the first one's segment directory or bind
  # its listeners.
  case "$id" in
    1) uuid="$LEADER_UUID"; cert="data-1" ;;
    2) uuid="$FOLLOWER1_UUID"; cert="data-2" ;;
    3) uuid="$FOLLOWER2_UUID"; cert="data-3" ;;
    *) fail "colocated node ids 1-3 are supported, not '$id'" ;;
  esac
  emit_meta_config "$id" "$@" > /dev/null
  # `peers:` with NO entries is YAML null, which the typed config refuses, so
  # the bare key is dropped only then; with entries it must stay, or the list
  # items underneath would be orphaned and the YAML would not parse at all.
  local strip_peers=()
  [[ $# -eq 0 ]] && strip_peers=('-e' '/^peers:$/d')
  {
    echo "meta:"
    sed -e '/^observability:/d' "${strip_peers[@]}" -e 's/^/  /' "$WORKDIR/meta-$id.yaml"
    echo "data:"
    # Each host carries an independent STANDALONE range: this emitter is
    # scenario 10's, which asserts the co-located runner itself (one
    # endpoint, a conjoined /readyz, shared fate). A replicated range under
    # co-location works and is a different emitter:
    # emit_colocated_candidate_config, three `vtop-node node` processes that
    # are each a voter and a candidate (scenarios 30 and 31, #751).
    echo "  role: standalone"
    echo "  node_uuid: $uuid"
    echo "  cluster_id: $CLUSTER_ID"
    echo "  data_dir: $WORKDIR/data-colocated-$id"
    echo "  fencing_epoch: $FENCING_EPOCH"
    # The on-disk format a NEW range is created in (#240): unset keeps the
    # binary's default. Scenarios that assert the promotion boundary marker
    # set v2, the only format whose frames can carry one.
    [[ -n "${CHAOS_SEGMENT_FORMAT:-}" ]] \
      && echo "  segment_format: $CHAOS_SEGMENT_FORMAT"
    emit_group_commit_yaml "  "
    echo "  $(emit_range_yaml)"
    echo "  segment_id: $SEGMENT_ID"
    echo "  native_listen: \"$(colocated_native_addr "$id")\""
    echo "  replica_listen: \"$(replica_addr $((id - 1)))\""
    if transport_plaintext; then
      # The meta half above came from emit_meta_config, which already wrote
      # its transport knobs; the data half follows the same switch (review).
      echo "  replica_transport: plaintext"
      echo "  native_transport: plaintext"
    else
      echo "  replica_tls: { ca: $CERTS/ca.pem, cert: $CERTS/$cert.pem, key: $CERTS/$cert-key.pem }"
      echo "  native_tls: { ca: $CERTS/ca.pem, cert: $CERTS/$cert.pem, key: $CERTS/$cert-key.pem }"
    fi
    echo "  principal_id: $PRINCIPAL_ID"
    echo "observability: { listen: \"$(data_metrics_addr $((id - 1)))\" }"
  } | install_config "$cfg"
  echo "$cfg"
}

# start_colocated_node <meta-id> [peer-ids...] — the six-to-three process
# change, exercised for real: `vtop-node node` hosting both roles.
#
# Readiness is deliberately NOT awaited here: the shared /readyz is the
# conjunction of both roles, and asserting when it opens (and when it must
# not yet be open) is the scenario's job.
start_colocated_node() {
  local id="$1" pid; shift
  pid="$(start_node "colocated-$id" "colocated_node_starting" node \
    --config "$(emit_colocated_config "$id" "$@")")"
  echo "$pid"
}

# --- candidate mode (#284): the role follows the lease ----------------------
#
# One config shape, identical on every member apart from the node's own
# identity — which is the point: failover becomes a role change inside the
# binary instead of the re-render-and-restart choreography every scenario
# above performs.

candidate_native_addr() { echo "$DATA_HOST:$((NATIVE_PORT + 10 + $1))"; }
# Loopback by name, not $DATA_HOST (review): the Kafka listener is bound and
# dialled on 127.0.0.1 by both scenarios (the gateway admits whoever reaches
# it), so the collision scan must judge the port on the host that will use it.
kafka_addr() { echo "127.0.0.1:$((KAFKA_BASE_PORT + $1))"; }
kafka_port() { echo "$((KAFKA_BASE_PORT + $1))"; }
# The Kafka listener of candidate <n: 1|2|3> (#751): kafka-6 to kafka-8, clear
# of the fixed-role scenarios' kafka-0 to kafka-5.
candidate_kafka_port() { kafka_port "$(($1 + 5))"; }

candidate_identity() { # <n: 1|2|3> — echoes "<uuid> <cert-basename>"
  case "$1" in
    1) echo "$LEADER_UUID data-1" ;;
    2) echo "$FOLLOWER1_UUID data-2" ;;
    3) echo "$FOLLOWER2_UUID data-3" ;;
    *) fail "unknown candidate $1" ;;
  esac
}

# emit_candidate_kafka_yaml <n: 1|2|3> — the `kafka:` block of candidate <n>
# (#751). The block differs between members only in `listen` and `node_id`;
# `brokers` is the same list on every member, this one included, each at its
# own broker id (the candidate's ordinal) and loopback port.
emit_candidate_kafka_yaml() {
  local n="$1" i iu
  echo "kafka:"
  echo "  listen: \"127.0.0.1:$(candidate_kafka_port "$n")\""
  echo "  topic: \"$TOPIC\""
  echo "  node_id: $n"
  echo "  brokers:"
  for i in 1 2 3; do
    read -r iu _ <<<"$(candidate_identity "$i")"
    echo "    - { node_uuid: $iu, node_id: $i, host: \"127.0.0.1\", port: $(candidate_kafka_port "$i") }"
  done
}

# emit_candidate_config <n: 1|2|3> <meta-id>
emit_candidate_config() {
  local n="$1" id="$2"
  # A candidate promotes over the replica plane, and the node refuses that on
  # a plaintext one (fences are refused there) — refused HERE by name rather
  # than three layers down in a node log (review).
  transport_plaintext && fail "emit_candidate_config: candidates cannot run under CHAOS_TRANSPORT=plaintext (promotion needs a TLS replica plane)"
  local uuid cert
  read -r uuid cert <<<"$(candidate_identity "$n")"
  local cfg="$WORKDIR/data-candidate-$n.yaml"
  {
    echo "role: candidate"
    echo "node_uuid: $uuid"
    echo "cluster_id: $CLUSTER_ID"
    echo "data_dir: $WORKDIR/data-candidate-$n"
    # The FLOOR of the epoch view, not an epoch to serve at: metadata mints
    # from 1, and a floor above a real grant would ignore it forever (see
    # emit_leader_config_with_lease).
    echo "fencing_epoch: 0"
    # The on-disk format a NEW range is created in (#240): unset keeps the
    # binary's default. Scenarios that assert the promotion boundary marker
    # set v2, the only format whose frames can carry one.
    [[ -n "${CHAOS_SEGMENT_FORMAT:-}" ]] \
      && echo "segment_format: $CHAOS_SEGMENT_FORMAT"
    [[ -n "${CHAOS_MAX_SEGMENT_BYTES:-}" ]] \
      && echo "max_segment_bytes: $CHAOS_MAX_SEGMENT_BYTES"
    [[ -n "${CHAOS_MAX_SEGMENT_RECORDS:-}" ]] \
      && echo "max_segment_records: $CHAOS_MAX_SEGMENT_RECORDS"
    [[ -n "${CHAOS_MAX_GROUP_BYTES:-}" ]] \
      && echo "max_group_bytes: $CHAOS_MAX_GROUP_BYTES"
    [[ -n "${CHAOS_MAX_RECORD_BYTES:-}" ]] \
      && echo "max_record_bytes: $CHAOS_MAX_RECORD_BYTES"
    emit_group_commit_yaml
    emit_range_yaml
    echo "segment_id: $SEGMENT_ID"
    echo "native_listen: \"$(candidate_native_addr "$n")\""
    echo "replica_listen: \"$(replica_addr $((n - 1)))\""
    # The Kafka gateway (#751), for scenarios 27, 28 and 30 to 32: every member serves
    # it and lists every member as a broker, so a client bootstrapped from any
    # of them finds the holder after a failover.
    [[ -n "${CHAOS_CANDIDATE_KAFKA:-}" ]] && emit_candidate_kafka_yaml "$n"
    # THE SAME LIST ON EVERY MEMBER, this node included; the binary filters
    # its own entry by node_uuid. Symmetry is the feature under test.
    echo "peers:"
    local i iu
    for i in 1 2 3; do
      # The identity's second field (the cert) is this node's concern only;
      # a peer entry names the uuid and where to dial it.
      read -r iu _ <<<"$(candidate_identity "$i")"
      echo "  - { node_uuid: $iu, addr: \"$(replica_addr $((i - 1)))\", server_name: \"localhost\" }"
    done
    echo "replica_tls: { ca: $CERTS/ca.pem, cert: $CERTS/$cert.pem, key: $CERTS/$cert-key.pem }"
    echo "native_tls: { ca: $CERTS/ca.pem, cert: $CERTS/$cert.pem, key: $CERTS/$cert-key.pem }"
    echo "principal_id: $PRINCIPAL_ID"
    echo "observability: { listen: \"$(data_metrics_addr $((n + 10)))\" }"
    emit_lease_yaml "$id" "$cert"
  } | install_config "$cfg"
  echo "$cfg"
}

start_candidate() { # <n> <meta-id>
  local n="$1" id="$2" pid
  pid="$(start_node "data-candidate-$n" "data_node_ready" data \
    --config "$(emit_candidate_config "$n" "$id")")"
  await_ready "$(data_metrics_addr $((n + 10)))" "data-candidate-$n"
  echo "$pid"
}

# await_log_line <file> <pattern> <what> [timeout] — deadline-poll a log for a
# line, per the suite's doctrine: the event and the observation are separate
# moments, and a one-shot grep taken the instant a precondition holds races
# whatever writes the line (#326's lesson, relearned live by scenario 14: the
# lease appears in metadata a beat before the winner logs its role change).
await_log_line() {
  local file="$1" pattern="$2" what="$3" limit="${4:-$PROGRESS_TIMEOUT_SECONDS}"
  local deadline=$((SECONDS + limit))
  until grep -q "$pattern" "$file" 2>/dev/null; do
    [[ $SECONDS -lt $deadline ]] \
      || fail "$what: no line matching [$pattern] in $file within ${limit}s"
    sleep 0.2
  done
}

# await_any_lease_holder <meta-id> [timeout] — block until SOMEBODY holds the
# range; echoes "<holder-uuid> <epoch>". The candidate scenarios cannot name
# the winner in advance — that the winner is not scripted is the point.
await_any_lease_holder() {
  local id="$1" limit="${2:-$ELECTION_TIMEOUT_SECONDS}"
  local deadline=$((SECONDS + limit)) holder epoch
  while :; do
    if holder="$(lease_field "$id" "d['lease']['holder_node_uuid'] if d.get('lease') else ''")" \
      && [[ -n "$holder" ]]; then
      if epoch="$(lease_field "$id" "d['lease']['fencing_epoch']")" && [[ -n "$epoch" ]]; then
        echo "$holder $epoch"
        return 0
      fi
    fi
    [[ $SECONDS -lt $deadline ]] \
      || fail "no candidate acquired the range within ${limit}s"
    sleep 0.2
  done
}

# await_lease_holder_changed <meta-id> <old-holder-uuid> [timeout] — block
# until the range is held by someone OTHER than <old-holder>; echoes
# "<holder> <epoch>". After a leader dies its unexpired lease is still on
# record — correctly, that is what a lease means — so waiting for "any
# holder" right after a kill reads back the corpse.
await_lease_holder_changed() {
  local id="$1" old="$2" limit="${3:-$ELECTION_TIMEOUT_SECONDS}"
  local deadline=$((SECONDS + limit)) holder epoch
  while :; do
    if holder="$(lease_field "$id" "d['lease']['holder_node_uuid'] if d.get('lease') else ''")" \
      && [[ -n "$holder" && "$holder" != "$old" ]]; then
      if epoch="$(lease_field "$id" "d['lease']['fencing_epoch']")" && [[ -n "$epoch" ]]; then
        echo "$holder $epoch"
        return 0
      fi
    fi
    [[ $SECONDS -lt $deadline ]] \
      || fail "no survivor took the range from $old within ${limit}s (last holder: ${holder:-none})"
    sleep 0.2
  done
}

# candidate_by_uuid <uuid> — echoes the candidate ordinal for a holder uuid.
candidate_by_uuid() {
  local n uuid cert
  for n in 1 2 3; do
    read -r uuid cert <<<"$(candidate_identity "$n")"
    [[ "$uuid" == "$1" ]] && { echo "$n"; return 0; }
  done
  fail "lease holder $1 is not one of the three candidates"
}

# assert_metadata_names_leader <bootstrap-candidate> <leader-candidate> — what
# a Kafka client bootstrapped from candidate <bootstrap> alone is told (#751):
# every broker, and <leader> as the partition's leader. A client that dialled
# a member that does not lead is redirected by this answer alone. A member
# learns the holder from its next lease poll, so this is a deadline poll, not
# a one-shot read. Needs KCAT, which the Kafka scenarios set.
assert_metadata_names_leader() { # <bootstrap-candidate> <leader-candidate>
  local listing="" deadline=$((SECONDS + PROGRESS_TIMEOUT_SECONDS))
  until grep -q '^ *3 brokers' <<<"$listing" \
    && grep -q "partition 0, leader $2," <<<"$listing"; do
    [[ $SECONDS -lt $deadline ]] \
      || fail "candidate $1 does not list three brokers and name candidate $2 (the lease holder) as the leader of partition 0: $listing"
    listing="$("${KCAT:?the scenario sets KCAT}" -L -b "127.0.0.1:$(candidate_kafka_port "$1")" -t "$TOPIC" 2>&1)" || true
    sleep 0.2
  done
}

# kafka_raw_produce <port> <key> <value> <wait-seconds> — ONE Kafka Produce
# (acks=all, one record, partition 0 of $TOPIC) sent straight to 127.0.0.1:<port>
# with no Metadata first, and the answer as one line: `acknowledged offset=N`,
# `refused code=N name=NAME`, `closed`, `no-reply` or `unreachable ...`
# (kafka_raw_produce.py says why a stock client cannot be used for this).
kafka_raw_produce() { # <port> <key> <value> <wait-seconds> [--say-sent]
  python3 "$SCRIPT_DIR/kafka_raw_produce.py" "$1" "$TOPIC" "$2" "$3" "$4" "${@:5}"
}

# kafka_distribution <copy-dir> <tool...> — the Apache Kafka distribution whose
# JVM client tools scenarios 28, 31 and 33 run (#751): CHAOS_KAFKA_HOME names an
# unpacked one, or CHAOS_KAFKA_IMAGE an apache/kafka image whose /opt/kafka is
# copied into <copy-dir>/kafka with docker. Sets KAFKA_HOME, and checks each
# named tool (bin/<tool>.sh) is there. Whether to run without either is the
# caller's decision; this fails.
kafka_distribution() { # <copy-dir> <tool...>
  local copy_dir="$1" tool container clients_jar
  shift
  KAFKA_HOME="${CHAOS_KAFKA_HOME:-}"
  if [[ -z "$KAFKA_HOME" ]]; then
    local image="${CHAOS_KAFKA_IMAGE:-}"
    [[ -n "$image" ]] || fail "set CHAOS_KAFKA_HOME to an unpacked Apache Kafka distribution, or CHAOS_KAFKA_IMAGE to an apache/kafka image"
    require_command docker "CHAOS_KAFKA_IMAGE needs docker to copy the distribution out of the image."
    KAFKA_HOME="$copy_dir/kafka"
    if [[ ! -d "$KAFKA_HOME" ]]; then
      container="$(docker create "$image")" \
        || fail "could not create a container from CHAOS_KAFKA_IMAGE=$image"
      docker cp "$container:/opt/kafka" "$KAFKA_HOME" > /dev/null \
        || { docker rm "$container" > /dev/null 2>&1 || true; fail "$image holds no /opt/kafka"; }
      docker rm "$container" > /dev/null
    fi
  fi
  for tool in "$@"; do
    [[ -x "$KAFKA_HOME/bin/$tool.sh" ]] || fail "$KAFKA_HOME/bin/$tool.sh is not an executable Kafka tool"
  done
  clients_jar=("$KAFKA_HOME"/libs/kafka-clients-*.jar)
  log "Kafka client tools: $KAFKA_HOME (${clients_jar[0]##*/}), JVM: $(java -version 2>&1 | head -1)"
}

# group_cursor_offset <group> <meta-id[,meta-id...]> — the group's committed
# offset for the range as the metadata plane holds it (#457 slice 2b, #751):
# the NEXT offset to consume, marker records included, so comparable with the
# Kafka high watermark; -1 while the plane knows no such group. One attempt per
# id, each bounded (the admin transport has no deadline of its own), the first
# that answers taken; non-zero when none did, so the caller polls.
# Each attempt goes on to the voter that leads, like the set-up commands.
group_cursor_offset() { # <group> <meta-id[,meta-id...]>
  local group="$1" ids="$2" id out="$WORKDIR/group-cursor-$1.$BASHPID.json"
  local -a readers
  IFS=',' read -ra readers <<< "$ids"
  for id in "${readers[@]}"; do
    timeout --kill-after=1 10 "$VTOPCTL" --json meta group-cursor --group-name "$group" \
      --cluster-id "$CLUSTER_ID" --topic-uuid "$TOPIC_UUID" --range-uuid "$RANGE_ID" \
      --config "$(emit_leader_admin_config "$id")" > "$out" 2> /dev/null || continue
    python3 -c '
import json, sys
d = json.load(open(sys.argv[1]))
print(d["cursor"]["record_offset"] if d.get("group_found") else -1)
' "$out" 2> /dev/null && return 0
  done
  return 1
}

# The shape of the Kafka-candidate cluster (#751), for scenarios 27 and 28 and
# their co-located wrappers 30 and 31:
#   split      three `vtop-node meta` processes and three `vtop-node data`
#              candidates (the default);
#   colocated  three `vtop-node node` processes, each a metadata voter AND a
#              candidate, the shape the Helm chart renders for a replicated
#              topology and benchmarks/kafka_compare/vtop/ha-node-*.yaml run.
#              A kill there takes a Raft voter and a candidate in one stroke,
#              and the voter may be the metadata leader.
KAFKA_SHAPE="${CHAOS_KAFKA_SHAPE:-split}"

# candidate_log <n: 1|2|3> — the log of the process that hosts candidate <n>.
candidate_log() {
  if [[ "$KAFKA_SHAPE" == "colocated" ]]; then
    echo "$WORKDIR/logs/colocated-candidate-$1.log"
  else
    echo "$WORKDIR/logs/data-candidate-$1.log"
  fi
}

# lease_readers_without <n: 1|2|3> — the metadata ids to read the lease from
# once candidate <n>'s process is gone, comma separated for lease_field. In
# the split shape the metadata plane is untouched by a candidate's death, so
# the first one asked is the metadata leader; co-located, the dead process took its voter with
# it, perhaps the leader, so it is the two survivors (the leader among them
# answers, after an election if it was the one killed).
lease_readers_without() {
  if [[ "$KAFKA_SHAPE" != "colocated" ]]; then
    echo "$META_LEADER_ID"
    return 0
  fi
  local m readers=()
  for m in 1 2 3; do
    [[ "$m" == "$1" ]] || readers+=("$m")
  done
  local IFS=','
  echo "${readers[*]}"
}

# await_failover_leader <old-candidate> <old-epoch> <meta-id[,meta-id...]> —
# the leader after candidate <old-candidate>, which led at <old-epoch>, was
# killed or paused. Follows the LEASE, not the first node that takes it: a
# node learns only by asking the others that it holds fewer records than they
# do. It refuses then, and lets the lease run out for the one that holds more.
#
# Sets, for the caller:
#   NEW_LEADER, NEW_EPOCH  the candidate that says it leads, and at which epoch
#   NEW_HELD_MS            monotonic_ms when its lease was first seen
#   HAND_ONS               how many holders refused before it
#
# Fails, and does not wait on, when
#   * a holder could lead and did not, or gave the range up for a reason that
#     no failover explains (hand_on_of);
#   * an epoch passed whose holder no lease read and no log shows;
#   * more holders handed on than there are other candidates;
#   * nobody leads in time: with who held what, and when. The time is what it
#     takes a lease to run out and a survivor to take it, then
#     PROGRESS_TIMEOUT_SECONDS, and one lease more for each hand-on.
# shellcheck disable=SC2034  # NEW_HELD_MS is read by scenario 14
await_failover_leader() {
  local old="$1" judged="$2" ids="$3" started=$SECONDS lease holder epoch n
  local since=0 now held="" others=2 e who when
  local deadline=$((SECONDS + LEASE_DURATION_MS / 1000 + ELECTION_TIMEOUT_SECONDS))
  NEW_LEADER="" NEW_EPOCH="" NEW_HELD_MS="" HAND_ONS=0
  while :; do
    if [[ -n "$NEW_LEADER" ]]; then
      if grep -qE "$(leads_at "$NEW_EPOCH")" "$(candidate_log "$NEW_LEADER")"; then return 0; fi
      if grep -qE "$(build_failed_at "$NEW_EPOCH")" "$(candidate_log "$NEW_LEADER")"; then
        hand_on_of "$NEW_LEADER" "$NEW_EPOCH"
      fi
    fi
    # One read for both fields: two could pair one lease's holder with the
    # next one's epoch.
    lease="$(lease_field "$ids" "f\"{d['lease']['holder_node_uuid']} {d['lease']['fencing_epoch']}\" if d.get('lease') else ''")" \
      || lease=""
    read -r holder epoch <<<"$lease"
    now=$((SECONDS - started))
    if [[ -n "$epoch" && "$epoch" -gt "${NEW_EPOCH:-$judged}" ]]; then
      n="$(candidate_by_uuid "$holder")"
      if [[ "$n" == "$old" && -z "$NEW_LEADER" ]]; then
        judged="$epoch" # its last lease before it was gone
      else
        [[ "$n" != "$old" ]] || fail "candidate $old, which was gone, holds the range again, at epoch $epoch"
        [[ -n "$NEW_LEADER" ]] || deadline=$((SECONDS + PROGRESS_TIMEOUT_SECONDS))
        # Each grant raises the epoch by one, so each epoch below this one had a
        # holder, and a lease read can be too slow to see it.
        for ((e = judged + 1; e < epoch; e++)); do
          who="$NEW_LEADER" when="from $since s to $now s"
          if [[ "$e" != "$NEW_EPOCH" ]]; then
            who="$(holder_in_logs "$e")" when="unseen by any lease read"
            [[ -n "$who" ]] || fail "epoch $e had a holder nobody saw: metadata is at epoch $epoch, and no candidate's log names epoch $e"
            if [[ "$who" == "$old" ]]; then
              [[ -z "$NEW_LEADER" ]] || fail "candidate $old, which was gone, held the range again, at epoch $e"
              continue # before it was gone
            fi
          fi
          hand_on_of "$who" "$e"
          held+="candidate $who held epoch $e, $when: $HAND_ON_REASON"$'\n'
          HAND_ONS=$((HAND_ONS + 1))
          log "hand-on $HAND_ONS: candidate $who refused epoch $e, $when ($HAND_ON_REASON)"
          [[ $HAND_ONS -le $others ]] \
            || fail "$HAND_ONS holders handed the range on, with $others candidates that could take it:"$'\n'"$held"
          deadline=$((deadline + (LEASE_DURATION_MS + 999) / 1000))
        done
        log "candidate $n holds the range at epoch $epoch, seen $now s after candidate $old was gone"
        judged=$((epoch - 1))
        NEW_LEADER="$n" NEW_EPOCH="$epoch" NEW_HELD_MS="$(monotonic_ms)" since=$now
        continue
      fi
    fi
    if [[ $SECONDS -ge $deadline ]]; then
      [[ -n "$NEW_LEADER" ]] \
        || fail "no survivor took the range from candidate $old within $now s (last lease read: ${lease:-none})"
      n="$(refusals_of "$NEW_LEADER" "$NEW_EPOCH" | tail -1)"
      fail "nobody led $now s after candidate $old was gone:"$'\n'"${held}candidate $NEW_LEADER held epoch $NEW_EPOCH from $since s on: ${n:-it said nothing}"$'\n'"$(last_lines_of "$NEW_LEADER")"
    fi
    sleep 0.2
  done
}

# hand_on_of <candidate> <epoch> — judge a holder that did not keep the range.
# Right is only one that holds fewer records than another replica, and says so;
# HAND_ON_REASON is its line. A missed quorum is what it says while it waits for
# an answer, and no reason to give the range up: the other survivor is there.
# Everything else fails the scenario.
HAND_ON_REASONS='fewer than a majority of the fenced replicas are at or below this node'
HAND_ON_REASONS+='|does not reach the quorum-proven boundary|sits below a watermark'
MOMENTARY_REASONS='too few replicas could confirm|refusing (promotion|to expose the boundary) this round'
hand_on_of() {
  local could said other
  could="$(grep -E "$(could_lead_at "$2")" "$(candidate_log "$1")" | tail -1)" || true
  [[ -z "$could" ]] \
    || fail "candidate $1 could lead at epoch $2 and did not keep the range: $could"$'\n'"$(last_lines_of "$1")"
  said="$(refusals_of "$1" "$2")"
  [[ -n "$said" ]] \
    || fail "candidate $1 held the range at epoch $2 and neither led nor said why not: $(last_lines_of "$1")"
  other="$(grep -vE "$HAND_ON_REASONS|$MOMENTARY_REASONS" <<<"$said" | tail -1)" || true
  HAND_ON_REASON="$(grep -E "$HAND_ON_REASONS" <<<"$said" | tail -1)" || true
  [[ -z "$other" && -n "$HAND_ON_REASON" ]] \
    || fail "candidate $1 gave the range up at epoch $2 for a reason a failover does not explain: ${other:-$(tail -1 <<<"$said")}"
}

# What a candidate's log says about one epoch, as patterns.
leads_at() { printf 'data_node_role_changed role=leader .*epoch=%s( |$)' "$1"; }
build_failed_at() { printf 'leader build failed at epoch %s;' "$1"; }
could_lead_at() {
  printf 'range lease held.* fencing_epoch=%s( |$)|%s|%s' "$1" "$(build_failed_at "$1")" "$(leads_at "$1")"
}

# refusals_of <candidate> <epoch> — each line in which it said why it does not
# lead at that epoch.
refusals_of() {
  { grep -E "refusing (promotion|to expose the boundary).* fencing_epoch=$2( |\$)" "$(candidate_log "$1")" || true; } \
    | sed 's/^.*vtop_node::lease_agent: //'
}

# holder_in_logs <epoch> — the candidate whose log says that it held the epoch.
holder_in_logs() {
  local n
  for n in 1 2 3; do
    if [[ -n "$(refusals_of "$n" "$1")" ]] || grep -qE "$(could_lead_at "$1")" "$(candidate_log "$n")"; then
      printf '%s' "$n"
      return
    fi
  done
}

# last_lines_of <candidate> — the end of its log, without the Raft library's
# lines, which are all there is there while a co-located voter is down.
last_lines_of() {
  printf 'the last lines of candidate %s:\n' "$1"
  grep -v openraft "$(candidate_log "$1")" | tail -8 | cut -c1-400
}

# kafka_failover_conditions <killed-candidate> — the conditions a KAFKA_FAILOVER
# result line carries beside its numbers (#751), as key=value words: the
# shape, the binaries' profile, the lease (duration, renew, poll) and, in the
# co-located shape, whether the killed process hosted the metadata leader
# the cluster started with (the compound fault: a Raft election before the
# lease can move); and how many holders handed the range on before one led
# (HAND_ONS, from await_failover_leader), each of which costs about a lease.
# A number without its conditions is not comparable.
kafka_failover_conditions() { # <killed-candidate>
  local killed_meta_leader="n/a"
  if [[ "$KAFKA_SHAPE" == "colocated" ]]; then
    killed_meta_leader=no
    [[ "$1" == "$META_LEADER_ID" ]] && killed_meta_leader=yes
  fi
  printf 'shape=%s profile=%s lease_ms=%s renew_ms=%s poll_ms=%s killed_meta_leader=%s hand_ons=%s\n' \
    "$KAFKA_SHAPE" "$CHAOS_PROFILE" "$LEASE_DURATION_MS" "$LEASE_RENEW_MS" "$LEASE_POLL_MS" \
    "$killed_meta_leader" "$HAND_ONS"
}

# emit_colocated_candidate_config <n: 1|2|3> — one `vtop-node node` process
# (#751): metadata voter <n> and candidate <n>, each half exactly what the
# split shape runs for it (emit_meta_config and emit_candidate_config, so the
# two shapes cannot drift apart), under ONE top-level observability endpoint
# (the co-located runner refuses a per-role block). The candidate's lease asks
# its own process's voter first and lists all three in `admin_peers`, as
# ha-node-*.yaml does, so a survivor's lease agent follows the metadata
# leader to wherever an election moved it.
emit_colocated_candidate_config() {
  local n="$1" m data_cfg
  local cfg="$WORKDIR/colocated-candidate-$n.yaml"
  local peers=()
  for m in 1 2 3; do
    [[ "$m" == "$n" ]] || peers+=("$m")
  done
  emit_meta_config "$n" "${peers[@]}" > /dev/null
  data_cfg="$(emit_candidate_config "$n" "$n")"
  {
    echo "meta:"
    sed -e '/^observability:/d' -e 's/^/  /' "$WORKDIR/meta-$n.yaml"
    echo "data:"
    sed -e '/^observability:/d' -e 's/^/  /' "$data_cfg"
    # The address the split shape gives candidate <n>'s data process, so a
    # scenario scrapes the same address in either shape.
    echo "observability: { listen: \"$(data_metrics_addr $((n + 10)))\" }"
  } | install_config "$cfg"
  echo "$cfg"
}

# start_colocated_candidate <n: 1|2|3> — echoes the pid. Not gated on /readyz:
# a candidate's half is ready only after its lease agent's first metadata
# exchange, and the metadata plane is not initialised until all three are up.
start_colocated_candidate() {
  local n="$1" pid
  pid="$(start_node "colocated-candidate-$n" "colocated_node_starting" node \
    --config "$(emit_colocated_candidate_config "$n")")"
  echo "$pid"
}

# bring_up_kafka_candidates — the cluster scenarios 27 and 28 (#751) start
# from: a three-node metadata plane, the topic and the three candidates
# registered, then three candidates that each serve the Kafka gateway and list
# all three as brokers. Nothing is scripted about who leads: it returns when
# SOMEBODY holds the range and every member's gateway is listening.
# CHAOS_KAFKA_SHAPE picks the processes (see KAFKA_SHAPE).
#
# Sets, for the caller (the scenario reads them):
#   META_LEADER_ID   the metadata leader's node id
#   CAND_PIDS[1..3]  the pids of the processes hosting the candidates (in the
#                    co-located shape each also hosts metadata voter n)
#   HOLDER, EPOCH    the lease holder's uuid and fencing epoch at the start
#   WINNER           the holder's candidate ordinal
#   KAFKA_BOOTSTRAP  every member's Kafka endpoint, comma separated
# shellcheck disable=SC2034  # read by the scenarios that source this file
bring_up_kafka_candidates() {
  CHAOS_CANDIDATE_KAFKA=1
  case "$KAFKA_SHAPE" in
    split | colocated) ;;
    *) fail "CHAOS_KAFKA_SHAPE must be split or colocated, not '$KAFKA_SHAPE'" ;;
  esac
  local m1 m2 m3 node n
  CAND_PIDS=("" "" "" "")
  if [[ "$KAFKA_SHAPE" == "colocated" ]]; then
    for n in 1 2 3; do
      CAND_PIDS[n]="$(start_colocated_candidate "$n")"
    done
    for n in 1 2 3; do
      await_log_line "$(candidate_log "$n")" "meta_node_ready" \
        "co-located node $n must bind its metadata voter" "$READY_TIMEOUT_SECONDS"
      await_log_line "$(candidate_log "$n")" "data_node_ready role=candidate" \
        "co-located node $n must bind its candidate" "$READY_TIMEOUT_SECONDS"
    done
    log "three co-located nodes up, each a metadata voter and a candidate: ${CAND_PIDS[1]} ${CAND_PIDS[2]} ${CAND_PIDS[3]}"
  else
    m1="$(start_meta_node 1 2 3)"
    m2="$(start_meta_node 2 1 3)"
    m3="$(start_meta_node 3 1 2)"
    log "meta nodes up: $m1 $m2 $m3"
  fi
  meta_admin 1 init --members 1,2,3 > /dev/null
  META_LEADER_ID="$(wait_meta_leader 1 2 3)"
  log "meta leader elected: node $META_LEADER_ID"
  meta_admin_leader "$META_LEADER_ID" create-topic \
    --name "$TOPIC" --topic-uuid "$TOPIC_UUID" --root-range-uuid "$RANGE_ID" > /dev/null \
    || fail "could not create the topic in metadata"
  # The lease is granted only to a REGISTERED node (scenario 14's lesson).
  for node in "$LEADER_UUID" "$FOLLOWER1_UUID" "$FOLLOWER2_UUID"; do
    meta_admin_leader "$META_LEADER_ID" register-node \
      --node-uuid "$node" --addr "$REGISTER_HOST_PREFIX.1:$REGISTER_PORT" > /dev/null \
      || fail "could not register data node $node"
  done
  if [[ "$KAFKA_SHAPE" == "colocated" ]]; then
    # The shared /readyz is the conjunction of both halves, and the
    # candidate's half waits for its lease agent's first metadata exchange,
    # which needed the plane initialised above.
    for n in 1 2 3; do
      await_ready "$(data_metrics_addr $((n + 10)))" "colocated-candidate-$n" "$ELECTION_TIMEOUT_SECONDS"
    done
  else
    CAND_PIDS[1]="$(start_candidate 1 "$META_LEADER_ID")"
    CAND_PIDS[2]="$(start_candidate 2 "$META_LEADER_ID")"
    CAND_PIDS[3]="$(start_candidate 3 "$META_LEADER_ID")"
  fi
  log "three candidates up from one config shape ($KAFKA_SHAPE), each serving Kafka: ${CAND_PIDS[1]} ${CAND_PIDS[2]} ${CAND_PIDS[3]}"
  KAFKA_BOOTSTRAP="127.0.0.1:$(candidate_kafka_port 1),127.0.0.1:$(candidate_kafka_port 2),127.0.0.1:$(candidate_kafka_port 3)"
  read -r HOLDER EPOCH <<<"$(await_any_lease_holder "$META_LEADER_ID")"
  WINNER="$(candidate_by_uuid "$HOLDER")"
  log "candidate $WINNER ($HOLDER) took the range at epoch $EPOCH, unscripted"
  await_log_line "$(candidate_log "$WINNER")" \
    "data_node_role_changed role=leader" \
    "the winner must record its promotion as a role change"
}

# wall_ms — wall-clock milliseconds, from the clock every process on this host
# shares, so a kill and an acknowledgement a client printed can be subtracted.
wall_ms() {
  python3 -c 'import time; print(time.time_ns() // 1000000)'
}

# monotonic_ms — for a length of time within one scenario: no clock step moves
# it, and SECONDS is too coarse to tell 3 s from 10 s with a margin.
monotonic_ms() {
  python3 -c 'import time; print(int(time.monotonic() * 1000))'
}

# stamp_stdin_ms — copy stdin to stdout with each line prefixed by the wall
# clock in milliseconds at which the line arrived. A client's acknowledgements
# go through this, so their times can be compared with wall_ms at a kill.
stamp_stdin_ms() {
  python3 -u -c '
import sys, time
for line in sys.stdin:
    print(time.time_ns() // 1000000, line, end="", flush=True)
'
}

# ack_outage_report <stamped-file> <kill-ms> [needle] — read the lines
# stamp_stdin_ms wrote (only those containing <needle>, when given: an
# acknowledgement among a client's other output) and print three integers, in
# milliseconds, on one line:
#   first   from the kill to the first acknowledgement after it;
#   resume  from the kill to the end of the longest silence that ends after it;
#   silence that longest silence.
# The first acknowledgement after a kill can be a straggler the dead leader
# sent just before it died, so `resume` is the number a client lived through.
ack_outage_report() {
  python3 -c '
import sys
path, kill, needle = sys.argv[1], int(sys.argv[2]), sys.argv[3]
times = []
for line in open(path):
    stamp, _, rest = line.partition(" ")
    if stamp.isdigit() and needle in rest:
        times.append(int(stamp))
after = [t for t in times if t > kill]
if not after:
    sys.exit("no acknowledgement after the kill")
prev = max([t for t in times if t <= kill], default=kill)
best_gap, best_end = 0, after[0]
for t in after:
    if t - prev > best_gap:
        best_gap, best_end = t - prev, t
    prev = t
print(after[0] - kill, best_end - kill, best_gap)
' "$1" "$2" "${3:-}"
}

start_follower() {
  local n="$1" pid
  pid="$(start_node "data-follower-$n" "data_node_ready" data --config "$(emit_follower_config "$@")")"
  await_ready "$(data_metrics_addr "$n")" "data-follower-$n"
  echo "$pid"
}

stop_pid() { kill "$1" 2>/dev/null || true; }
kill9_pid() { kill -9 "$1" 2>/dev/null || true; }

# pause_pid <pid> — SIGSTOP, and REQUIRE the stop (#751). A pause is not a
# kill: the process keeps its sockets, the kernel keeps accepting connections
# and buffering requests for it, and it resumes with every timer and every
# belief it held, which is the stall a lease must survive (a GC or VM pause, a
# hung disk). The stop is checked, not assumed: a scenario that thought it had
# paused a leader that was in fact still running would prove nothing.
pause_pid() { # <pid>
  local pid="$1" deadline=$((SECONDS + STOP_TIMEOUT_SECONDS)) state=""
  kill -STOP "$pid" 2>/dev/null || fail "could not SIGSTOP pid $pid: it is not running"
  while :; do
    state="$(ps -o stat= -p "$pid" 2>/dev/null || true)"
    [[ "$state" == T* ]] && return 0
    [[ $SECONDS -lt $deadline ]] \
      || fail "pid $pid did not stop within ${STOP_TIMEOUT_SECONDS}s of SIGSTOP (state: ${state:-gone})"
    sleep 0.05
  done
}

# resume_pid <pid> — SIGCONT a process pause_pid stopped, and require it runs.
resume_pid() { # <pid>
  local pid="$1" deadline=$((SECONDS + STOP_TIMEOUT_SECONDS)) state=""
  kill -CONT "$pid" 2>/dev/null || fail "could not SIGCONT pid $pid: it is not running"
  while :; do
    state="$(ps -o stat= -p "$pid" 2>/dev/null || true)"
    [[ -n "$state" && "$state" != T* ]] && return 0
    [[ $SECONDS -lt $deadline ]] \
      || fail "pid $pid did not resume within ${STOP_TIMEOUT_SECONDS}s of SIGCONT (state: ${state:-gone})"
    sleep 0.05
  done
}

stop_node_now() { # <pid>
  local pid="$1" deadline=$((SECONDS + STOP_TIMEOUT_SECONDS))
  kill -9 "$pid" 2>/dev/null || true
  while kill -0 "$pid" 2>/dev/null; do
    local state
    state="$(ps -o stat= -p "$pid" 2>/dev/null || true)"
    [[ "$state" == Z* ]] && return 0
    [[ $SECONDS -lt $deadline ]] || fail "pid $pid did not stop"
    sleep 0.05
  done
}

# addresses_in_use <host:port>... — echo each address a node could not bind
# now. The probe binds and listens as the nodes do (SO_REUSEADDR set), so a
# connection left in TIME_WAIT does not count and a listener that is still
# open does.
addresses_in_use() {
  python3 -c '
import errno, socket, sys
for address in sys.argv[1:]:
    host, _, port = address.rpartition(":")
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
        probe.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        try:
            probe.bind((host, int(port)))
            probe.listen(1)
        except OSError as error:
            if error.errno != errno.EADDRINUSE:
                raise
            print(address)
' "$@"
}

# kafka_candidate_addrs — every address the cluster of
# bring_up_kafka_candidates listens on, in the shape KAFKA_SHAPE names.
kafka_candidate_addrs() {
  local n
  for n in 1 2 3; do
    echo "$(meta_host "$n"):$(meta_peer_port "$n")"
    echo "$(meta_host "$n"):$(meta_admin_port "$n")"
    [[ "$KAFKA_SHAPE" == "colocated" ]] || meta_metrics_addr "$n"
    candidate_native_addr "$n"
    replica_addr "$((n - 1))"
    echo "127.0.0.1:$(candidate_kafka_port "$n")"
    data_metrics_addr "$((n + 10))"
  done
}

# teardown_cluster <pids-file> <host:port>... — SIGKILL every process in the
# file, and REQUIRE that they are gone and the addresses free before returning.
# For a scenario that brings up a second cluster on the same ports.
#
# `wait` does not do that. The nodes are started inside $(...), so they are not
# children of this shell, and `wait` returns at once while the kernel is still
# taking them down. The next cluster's first node then meets a listener that is
# still open: "Address already in use".
#
# The deadline is an assertion, as in stop_node_gracefully: a process that
# outlives SIGKILL, or an address something else holds, fails the scenario
# here, by name, and not as a bind error in the next cluster. A wait that was
# needed is logged with what it was for.
teardown_cluster() {
  local pids_file="$1" pid started waited_for="" left
  shift
  while read -r pid; do
    kill -9 "$pid" 2>/dev/null || true
  done < "$pids_file"
  started="$(wall_ms)"
  while :; do
    left="$(teardown_remains "$pids_file" "$@")" \
      || fail "could not check that the cluster is gone (see the error above)"
    [[ -n "$left" ]] || break
    [[ -n "$waited_for" ]] || waited_for="$left"
    (($(wall_ms) - started < STOP_TIMEOUT_SECONDS * 1000)) \
      || fail "the cluster is not gone ${STOP_TIMEOUT_SECONDS}s after SIGKILL, and the next one needs its ports: $left$(listening_sockets)"
    sleep 0.05
  done
  # Reaps this shell's own children (the clients); none of them runs any more.
  wait 2>/dev/null || true
  [[ -z "$waited_for" ]] \
    || log "the cluster was gone $(($(wall_ms) - started)) ms after SIGKILL; still there at first: $waited_for"
}

# teardown_remains <pids-file> <host:port>... — what is left of a cluster, on
# one line; nothing when it is gone. A zombie has exited: only its parent has
# not collected it yet, and its sockets are what the addresses answer for.
teardown_remains() {
  local pids_file="$1" pid state busy sep=""
  shift
  while read -r pid; do
    state="$(ps -o stat= -p "$pid" 2>/dev/null || true)"
    [[ -n "$state" && "$state" != Z* ]] || continue
    printf '%spid %s (%s) is running' "$sep" "$pid" "$(ps -o comm= -p "$pid" 2>/dev/null || true)"
    sep=", "
  done < "$pids_file"
  busy="$(addresses_in_use "$@")" || return 1
  for pid in $busy; do
    printf '%s%s is in use' "$sep" "$pid"
    sep=", "
  done
}

# listening_sockets — who listens, for a failure's message, where ss can say.
listening_sockets() {
  command -v ss > /dev/null 2>&1 || return 0
  printf '\nlistening sockets:\n%s' "$(ss -ltnp 2>/dev/null || true)"
}

# stop_node_gracefully <label> <pid> — SIGTERM and REQUIRE the drain (#280).
#
# The deadline is the assertion, not a courtesy: a node that ignores SIGTERM
# hangs here until the timeout fails the scenario, which is exactly the
# regression this helper exists to catch. Callers that want the crash path
# keep using stop_node_now.
stop_node_gracefully() { # <label> <pid>
  local label="$1" pid="$2" deadline=$((SECONDS + STOP_TIMEOUT_SECONDS))
  kill "$pid" 2>/dev/null || true
  while kill -0 "$pid" 2>/dev/null; do
    local state
    state="$(ps -o stat= -p "$pid" 2>/dev/null || true)"
    [[ "$state" == Z* ]] && break
    [[ $SECONDS -lt $deadline ]] \
      || fail "$label (pid $pid) ignored SIGTERM for ${STOP_TIMEOUT_SECONDS}s; every orderly \
stop is a crash stop again, which is #280 reopened"
    sleep 0.05
  done
}

# seal_and_verify_active <label> <data-dir>
#
# The tail's filename belongs to the storage layer now (#270): a range is a
# set of segments named by base offset, and only the storage layer knows what
# it called the tail. So scenarios hand over the DATA DIRECTORY and this
# helper asks it. Every caller passes a directory — scenario 05 included,
# which copies the frozen follower's whole directory out through /proc.
#
# Segments the range already sealed before shutdown verify as-is, before the
# tail: a sealed prefix that fails verification is a finding the tail's
# freshly minted artifacts must not bury.
#
# Exactly one *.active tail is the quiesced norm. ZERO is survivable only when
# the SIGKILL landed inside a roll, between sealing the old tail and creating
# its successor. The roll's marker says so, and is what lets the node start
# again and create that successor; without it the node would stay down, so its
# absence fails here (#727). More than one active is a real anomaly (discovery
# would quarantine it) and fails.
seal_and_verify_active() {
  local label="$1" target="$2" active
  : > "$WORKDIR/logs/verify-$label.log"
  [[ -d "$target" ]] || fail "$label expects a data directory, got: $target"
  local matches=() sealed_count=0
  for candidate in "$target"/*.active; do
    [[ -f "$candidate" ]] && matches+=("$candidate")
  done
  [[ ${#matches[@]} -le 1 ]] \
    || fail "$label found ${#matches[@]} active segments in $target; discovery would quarantine this"
  for prior in "$target"/*.segment; do
    [[ -f "$prior" ]] || continue
    "$VTOPCTL" segment verify "$prior" --require self >> "$WORKDIR/logs/verify-$label.log" 2>&1 \
      || fail "$label pre-sealed segment verify failed: $(tail -5 "$WORKDIR/logs/verify-$label.log")"
    log "$label pre-sealed $(basename "$prior") passed vtopctl segment verify"
    sealed_count=$((sealed_count + 1))
  done
  if [[ ${#matches[@]} -eq 0 ]]; then
    [[ "$sealed_count" -gt 0 ]] \
      || fail "$label found neither an active tail nor sealed segments in $target"
    [[ -f "$target/range.roll-intent" ]] \
      || fail "$label has no active tail and no marker of a roll in $target: the node would not start again"
    log "$label has no active tail (kill landed mid-roll, and the next start finishes it); sealed prefix verified"
    return 0
  fi
  active="${matches[0]}"
  local sealed="${active%.active}.segment"
  "$VTOP_NODE" seal-active --path "$active" >> "$WORKDIR/logs/verify-$label.log" 2>&1 \
    || fail "$label seal failed: $(tail -3 "$WORKDIR/logs/verify-$label.log")"
  "$VTOPCTL" segment verify "$sealed" --require self >> "$WORKDIR/logs/verify-$label.log" 2>&1 \
    || fail "$label segment verify failed: $(tail -5 "$WORKDIR/logs/verify-$label.log")"
  log "$label sealed artifact passed vtopctl segment verify"
}

# ---------------------------------------------------------------------------
# Admin helpers (vtopctl meta against node <id>)
# ---------------------------------------------------------------------------

# json_field <file> <python expression over `d`> — read one value out of a
# JSON document a `vtopctl --json` call produced.
#
# Every command in the replacement flow takes a compare-and-swap token that the
# PREVIOUS command returned, so a scenario driving that flow has to read values
# back rather than assume them. A hardcoded generation works right up until
# anything else touches the record, and then fails as a rejected write with
# nothing in the message to say the token was stale.
#
# Fails loudly on a missing field rather than printing an empty string: an
# empty CAS argument is refused by the CLI with a parse error three steps later,
# which is a long way from the read that actually went wrong.
json_field() {
  local file="$1" expression="$2" value
  value="$(python3 -c "import json; d=json.load(open('$file')); print($expression)" 2>/dev/null)" \
    || fail "could not read [$expression] from $file: $(head -c 400 "$file")"
  echo "$value"
}

meta_admin() { # <node-id> <subcommand + args...>
  local id="$1"; shift
  "$VTOPCTL" --json meta "$@" --config "$(emit_admin_config "$id")"
}

# meta_admin_leader <node-id> <subcommand + args...> — the same for a step that
# any metadata leader may serve: <node-id> is asked first, and the command goes
# on to the node that leads by then. `vtopctl` may send a proposal to a second
# voter; the state machine applies it once.
meta_admin_leader() {
  local id="$1"; shift
  "$VTOPCTL" --json meta "$@" --config "$(emit_leader_admin_config "$id")"
}

# meta_admin_as <node-id> <cert-basename> <subcommand + args...>
#
# Same call, different certificate. Used to prove #238 refuses a data-node
# credential the operator credential is granted.
meta_admin_as() {
  local id="$1" cert="$2"; shift 2
  "$VTOPCTL" --json meta "$@" --config "$(emit_admin_config_as "$id" "$cert")"
}

# meta_admin_membership <node-id> <subcommand + args...> — a membership
# CHANGE, retried across the one refusal that is transient by construction.
#
# `wait_meta_leader` proves an election finished, not that the INITIAL
# membership entry has committed — and openraft refuses overlapping
# membership changes with "already undergoing a configuration change". A
# membership change proposed as the first command after init can lose that
# race on a loaded runner (#404, observed live: scenario 11, index 0, last
# committed membership None). Retrying EXACTLY that refusal to a deadline is
# the deadline-poll doctrine (#326) applied to a write; every other failure
# stays immediate and loud — an authorization refusal must never be retried
# into silence, because proving those refusals is what scenario 11 exists
# to do.
meta_admin_membership() { # <node-id> <subcommand + args...>
  local id="$1"; shift
  local deadline=$((SECONDS + ELECTION_TIMEOUT_SECONDS)) out
  while true; do
    if out="$(meta_admin "$id" "$@" 2>&1)"; then
      [[ -n "$out" ]] && printf '%s\n' "$out"
      return 0
    fi
    if [[ "$out" != *"already undergoing a configuration change"* ]]; then
      printf '%s\n' "$out" >&2
      return 1
    fi
    sleep 0.3
    # Gate AFTER the sleep, so no attempt runs past the advertised deadline:
    # checked before, the sleep could carry the loop across it and buy one
    # retry more than the timeout promises.
    if [[ $SECONDS -ge $deadline ]]; then
      printf '%s\n' "$out" >&2
      fail "membership change still refused as in-progress after ${ELECTION_TIMEOUT_SECONDS}s: the initial membership never committed"
    fi
  done
}

# meta_admin_read <output-file> <node-id> <subcommand + args...> — a metadata
# admin READ, deadline-polled into <output-file>.
#
# Linearizable reads go through ReadIndex: the leader must hear from a quorum
# before it may answer, and on a loaded runner that round can momentarily find
# only the leader itself. The refusal is CORRECT — the read could not be
# proven linearizable at that instant — but it is a fact about the instant,
# not about the cluster, and a one-shot caller once turned it into a scenario
# failure 76 milliseconds after the write it was reading back (#326). So the
# transient is absorbed under the suite's deadline like every other
# observation of the cluster, and a read that keeps failing until the deadline
# logs what it observed — attempts made, last refusal — before the caller's
# own fail names what the read was for.
#
# READS ONLY. Every mutating admin command carries a compare-and-swap token
# precisely because resubmitting a write that may already have committed is
# ambiguous; a retrying wrapper around a write would launder that ambiguity
# away instead of surfacing it.
#
# Each ATTEMPT is bounded too, not only the loop: the admin transport awaits
# connect, TLS and the response frame with no deadline of its own, so an
# endpoint that accepts the connection and then stalls would hold a one-shot
# attempt — and with it this whole read — past the deadline the helper
# advertises. `timeout` cannot spawn a shell function, so the bound wraps
# meta_admin_leader's body inlined, kept identical deliberately.
meta_admin_read() {
  local out="$1" id="$2"; shift 2
  local deadline=$((SECONDS + PROGRESS_TIMEOUT_SECONDS)) attempts=0 remaining code
  while :; do
    attempts=$((attempts + 1))
    remaining=$((deadline - SECONDS))
    [[ $remaining -ge 1 ]] || remaining=1
    code=0
    # --kill-after makes the bound a guarantee, not a request: on expiry
    # `timeout` only sends TERM, and a process that does not die on TERM
    # would still be waited on indefinitely — the exact stall this bound
    # exists to rule out.
    timeout --kill-after=1 "$remaining" \
      "$VTOPCTL" --json meta "$@" --config "$(emit_leader_admin_config "$id")" \
      > "$out" 2> "$out.stderr" || code=$?
    [[ $code -eq 0 ]] && return 0
    if [[ $SECONDS -ge $deadline ]]; then
      log "metadata refused [$1] $attempts time(s) over ${PROGRESS_TIMEOUT_SECONDS}s \
(last exit $code; 124 means the attempt hit its time bound rather than answering); \
last refusal: $(tail -c 300 "$out.stderr" | tr '\n' ' ')"
      return 1
    fi
    sleep 0.2
  done
}

meta_status_field() { # <node-id> <jq-ish python field path>
  local id="$1" field="$2"
  meta_admin "$id" status | python3 -c "
import json,sys
data = json.load(sys.stdin)
value = data$field
print(json.dumps(value) if not isinstance(value, str) else value)
"
}

# Waits until some node in the list reports a leader; echoes the leader id.
wait_meta_leader() { # <node-ids...>
  local deadline=$((SECONDS + ELECTION_TIMEOUT_SECONDS))
  while [[ $SECONDS -lt $deadline ]]; do
    local id
    for id in "$@"; do
      local leader
      leader="$(meta_status_field "$id" "['current_leader']" 2>/dev/null || echo null)"
      if [[ "$leader" != "null" && -n "$leader" ]]; then
        echo "$leader"
        return 0
      fi
    done
    sleep 0.3
  done
  fail "no meta leader elected within ${ELECTION_TIMEOUT_SECONDS}s"
}

# wait_meta_leader_except <excluded-id> <node-ids...> — the leader once it is
# a node other than <excluded-id>; echoes its id. After the leader is
# killed, its followers keep naming it until their election timeout runs
# out, so wait_meta_leader returns the dead node at once (review of #758).
# Only the given nodes are asked, the leader must be one of them, and it
# must name itself, so a follower's stale or early answer is not taken.
wait_meta_leader_except() { # <excluded-id> <node-ids...>
  local excluded="$1"
  shift
  local deadline=$((SECONDS + ELECTION_TIMEOUT_SECONDS)) last="none"
  while [[ $SECONDS -lt $deadline ]]; do
    local id
    for id in "$@"; do
      local leader
      leader="$(meta_status_field "$id" "['current_leader']" 2>/dev/null || echo null)"
      [[ "$leader" != "null" && -n "$leader" ]] || continue
      last="$leader (from node $id)"
      [[ "$leader" != "$excluded" && " $* " == *" $leader "* ]] || continue
      local own
      own="$(meta_status_field "$leader" "['current_leader']" 2>/dev/null || echo null)"
      if [[ "$own" == "$leader" ]]; then
        echo "$leader"
        return 0
      fi
    done
    sleep 0.3
  done
  fail "no meta leader other than node $excluded among nodes $* within ${ELECTION_TIMEOUT_SECONDS}s (last reported: $last)"
}

# Propose a RegisterNode command through node <id>; used as commit load.
propose_register() { # <via-node-id> <target-uuid-suffix (2 hex)>
  local via="$1" suffix="$2"
  meta_admin "$via" register-node \
    --node-uuid "cccccccc-0000-0000-0000-0000000000$suffix" \
    --addr "$REGISTER_HOST_PREFIX.$((16#$suffix)):$REGISTER_PORT"
}

# ---------------------------------------------------------------------------
# The archive engine (#725)
# ---------------------------------------------------------------------------
# These drive `vtopctl run`, the archive engine, rather than the cluster
# plane: scripts/live-chaos/engine/run-sweep.sh kills it at each failpoint
# against real Kafka and MinIO and checks what a restart makes of it.

# engine_start <config> <log> [failpoint] — start `vtopctl run` in the
# background, armed with the failpoint when one is given, and set ENGINE_PID.
# A variable rather than stdout: the caller must `wait` on the process to
# read how it died, which a $(...) subshell's child would not allow.
engine_start() {
  local config="$1" logfile="$2" point="${3:-}"
  if [[ -n "$point" ]]; then
    VTOP_FAILPOINT="$point" "$VTOPCTL" run --config "$config" > "$logfile" 2>&1 &
  else
    env -u VTOP_FAILPOINT "$VTOPCTL" run --config "$config" > "$logfile" 2>&1 &
  fi
  ENGINE_PID=$!
  echo "$ENGINE_PID" >> "$WORKDIR/pids"
}

# engine_wait_killed <pid> <failpoint> <log> <timeout-seconds> — the engine
# died by SIGKILL at that failpoint. A point that never fires would let the
# engine run on and drain, and the leg would prove nothing: that is a failure
# named as such, not a pass.
engine_wait_killed() {
  local pid="$1" point="$2" logfile="$3" timeout_s="$4"
  local deadline=$((SECONDS + timeout_s))
  while kill -0 "$pid" 2>/dev/null; do
    if (( SECONDS >= deadline )); then
      kill -9 "$pid" 2>/dev/null || true
      wait "$pid" 2>/dev/null || true
      fail "failpoint $point never fired in ${timeout_s}s: the engine was still running. Last log lines:
$(tail -n 15 "$logfile")"
    fi
    sleep 0.2
  done
  local code=0
  wait "$pid" || code=$?
  [[ $code -eq 137 ]] \
    || fail "$point: the engine exited with status $code, not by SIGKILL (137). Last log lines:
$(tail -n 15 "$logfile")"
  grep -q "failpoint $point fired" "$logfile" \
    || fail "$point: the engine died by SIGKILL, but not at its failpoint (no 'failpoint $point fired' line). Last log lines:
$(tail -n 15 "$logfile")"
}

# engine_drain <pid> <log> <timeout-seconds> <condition-command...> — wait
# until the condition command succeeds while the engine runs, then stop the
# engine with SIGTERM and require a clean exit. On expiry the condition's own
# last output (what it observed) is in the failure.
engine_drain() {
  local pid="$1" logfile="$2" timeout_s="$3"
  shift 3
  local deadline=$((SECONDS + timeout_s)) observed=""
  until observed="$("$@" 2>&1)"; do
    kill -0 "$pid" 2>/dev/null \
      || fail "the restarted engine exited before it drained. Last observed: $observed. Last log lines:
$(tail -n 15 "$logfile")"
    if (( SECONDS >= deadline )); then
      kill -9 "$pid" 2>/dev/null || true
      wait "$pid" 2>/dev/null || true
      fail "the restarted engine did not drain in ${timeout_s}s. Last observed: $observed. Last log lines:
$(tail -n 15 "$logfile")"
    fi
    sleep 1
  done
  kill -TERM "$pid" 2>/dev/null || true
  local code=0 stop_deadline=$((SECONDS + STOP_TIMEOUT_SECONDS * 3))
  while kill -0 "$pid" 2>/dev/null; do
    if (( SECONDS >= stop_deadline )); then
      kill -9 "$pid" 2>/dev/null || true
      wait "$pid" 2>/dev/null || true
      fail "the drained engine did not stop within $((STOP_TIMEOUT_SECONDS * 3))s of SIGTERM"
    fi
    sleep 0.2
  done
  wait "$pid" || code=$?
  [[ $code -eq 0 ]] \
    || fail "the drained engine exited with status $code after SIGTERM, not 0. Last log lines:
$(tail -n 15 "$logfile")"
}

# assert_archive_coverage <config> <log> — ddia-fault-testing rule 3a: the
# committed ranges tile every source with no hole, every committed object and
# manifest is in the store at its recorded size, and `scrub` reads each one
# back and verifies it against its manifest.
assert_archive_coverage() {
  local config="$1" logfile="$2"
  "$VTOPCTL" audit-coverage --check-storage --config "$config" > "$logfile" 2>&1 \
    || fail "audit-coverage --check-storage found lost data:
$(tail -n 25 "$logfile")"
  "$VTOPCTL" scrub --config "$config" >> "$logfile" 2>&1 \
    || fail "scrub is not clean:
$(tail -n 25 "$logfile")"
}

# readback_records <bucket> <prefix> <dest-dir> — copy every object under
# the prefix out of MinIO with `mc`, in the lab's own minio-init container
# (docker-compose.yml), so the records are counted from what the store holds
# rather than from what the engine reports it wrote. The copy travels as a
# tar on stdout: nothing is mounted, so it works from a runner and from a
# container driving the host's Docker alike.
readback_records() {
  local bucket="$1" prefix="$2" dest="$3"
  mkdir -p "$dest"
  # shellcheck disable=SC2016  # expanded by the container's shell
  (cd "$REPO_ROOT" && docker compose run --rm -T minio-init \
    'mc alias set local http://minio:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" > /dev/null \
     && mkdir -p /tmp/out \
     && mc mirror --quiet "local/'"$bucket"'/'"$prefix"'" /tmp/out > /dev/null \
     && tar -C /tmp/out -cf - .' 2> "$dest.mc.log") | tar -C "$dest" -xf - \
    || fail "could not copy s3://$bucket/$prefix out of MinIO with mc:
$(tail -n 10 "$dest.mc.log")"
}

# scratch: FORCE_HAND_ON=1 makes the first holder after the leader's kill (or
# pause) one that is behind. B is killed first, so that it misses what A and C
# take; then A; then B comes back and takes the lease before C can. Split: C is
# stopped until B holds it. Co-located: C is a voter that has to run, so all
# nodes ask for the lease rarely from the start, and only the restarted B often.
if [[ "${FORCE_HAND_ON:-0}" == 1 ]]; then
  eval "real_$(declare -f kill9_pid)"
  eval "real_$(declare -f pause_pid)"
  kill9_pid() { force_hand_on real_kill9_pid "$1"; }
  pause_pid() { force_hand_on real_pause_pid "$1"; }
  if [[ "$KAFKA_SHAPE" == colocated ]]; then LEASE_RENEW_MS=100 LEASE_POLL_MS=4500; fi
  force_hand_on() {
    local how="$1" pid="$2" a="" b c n holder="" uuid
    for n in 1 2 3; do [[ "${CAND_PIDS[n]:-}" != "$pid" ]] || a=$n; done
    if [[ -z "$a" || -e "$WORKDIR/forced" ]]; then "$how" "$pid"; return; fi
    : > "$WORKDIR/forced"
    b=$((a % 3 + 1)) c=$((6 - a - a % 3 - 1))
    stop_node_now "${CAND_PIDS[b]}"
    sleep 3
    [[ "$KAFKA_SHAPE" == colocated ]] || kill -STOP "${CAND_PIDS[c]}"
    "$how" "$pid"
    if [[ "$KAFKA_SHAPE" == colocated ]]; then
      CAND_PIDS[b]="$(LEASE_POLL_MS=200 start_colocated_candidate "$b")"
    else
      CAND_PIDS[b]="$(start_candidate "$b" "$META_LEADER_ID")"
      read -r uuid _ <<<"$(candidate_identity "$b")"
      n=$((SECONDS + 60))
      until [[ "$holder" == "$uuid" ]]; do
        [[ $SECONDS -lt $n ]] || fail "forcing: B=$b never took the lease"
        holder="$(lease_field 1,2,3 "d['lease']['holder_node_uuid'] if d.get('lease') else ''")" || holder=""
        sleep 0.2
      done
      kill -CONT "${CAND_PIDS[c]}"
    fi
    log "forced: A=$a gone, B=$b behind, C=$c complete"
  }
fi

# scratch: FORCE_BUILD_FAILURE=1 leaves both survivors unable to start a leader:
# the file that a leader opens anew is a directory once the old one is killed.
if [[ "${FORCE_BUILD_FAILURE:-0}" == 1 ]]; then
  eval "real_$(declare -f kill9_pid)"
  kill9_pid() {
    local n
    if [[ ! -e "$WORKDIR/forced" ]]; then
      : > "$WORKDIR/forced"
      for n in 1 2 3; do
        [[ "${CAND_PIDS[n]}" != "$1" ]] || continue
        mv "$WORKDIR/data-candidate-$n/epochs" "$WORKDIR/data-candidate-$n/epochs.away"
        mkdir "$WORKDIR/data-candidate-$n/epochs"
      done
    fi
    real_kill9_pid "$1"
  }
fi
