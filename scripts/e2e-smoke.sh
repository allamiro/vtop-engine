#!/usr/bin/env bash
# End-to-end smoke test for the VTOP lab.
#
# Brings up the shipped docker-compose stack, feeds all three source types, and
# asserts telemetry actually reaches object storage THROUGH the verified path.
#
# This exists because unit and integration tests never run the real stack: the
# Kafka ingestion P0 shipped with CI fully green precisely because nothing
# assembled the whole thing. It also validates the compose file itself, which is
# what users actually run.
#
# What it asserts (each would have caught a real bug we have already had):
#   1. every source type commits              - the Kafka stall produced zero commits
#   2. objects AND manifests land per format  - a manifest-less object is unusable
#   3. Kafka lag reaches 0                    - offsets advance only post-verify
#   4. the engine's own metrics agree         - commits <= verified (the invariant)
#   5. no errors/panics in the engine log
#
# Usage:
#   scripts/e2e-smoke.sh            # up, assert, tear down
#   KEEP=1 scripts/e2e-smoke.sh     # leave the stack running for debugging
#
# On the binaries of a release archive (#741), whose directory ENGINE_ARCHIVE
# names, instead of the engine image built from this checkout:
#   ENGINE_ARCHIVE=dir ENGINE_IMAGE=debian:12 scripts/e2e-smoke.sh
#       the same lab, with the archive's vtopctl running in that image
#   ENGINE_ARCHIVE=dir LAB=native KAFKA_HOME=dir MINIO=file MC=file scripts/e2e-smoke.sh
#       without Docker, which GitHub's macOS runners do not have: Kafka (it
#       needs a Java 17 or newer), MinIO and the engine as processes of this
#       host, on 127.0.0.1 ports 9000, 9090, 9092 and 9093
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.."

TIMEOUT="${TIMEOUT:-240}"
KEEP="${KEEP:-0}"
LAB="${LAB:-compose}"
ENGINE_ARCHIVE="${ENGINE_ARCHIVE:-}"
ENGINE_IMAGE="${ENGINE_IMAGE:-}"
COMPOSE=(docker compose)
# A directory of this run's own, deleted at the end.
SCRATCH=""
if [ -n "$ENGINE_IMAGE" ] && [ -z "$ENGINE_ARCHIVE" ]; then
  echo "e2e-smoke: ENGINE_IMAGE is the image an archive's vtopctl runs in, and ENGINE_ARCHIVE names no archive" >&2
  exit 2
fi

pass() { printf '  \033[32mPASS\033[0m  %s\n' "$1"; }
fail() { printf '  \033[31mFAIL\033[0m  %s\n' "$1"; FAILED=$((FAILED + 1)); }
info() { printf '\n\033[1m%s\033[0m\n' "$1"; }
FAILED=0

# shellcheck disable=SC2329  # invoked via `trap` below
cleanup() {
  if [ "$KEEP" = "1" ]; then
    echo
    echo "KEEP=1: stack left running. Tear down with: $KEPT"
    return
  fi
  echo
  echo "--- tearing down ---"
  lab_down
  [ -z "$SCRATCH" ] || rm -rf "$SCRATCH"
}

# ---------------------------------------------------------------------------
# The two labs. Each has the same seven functions, and the assertions below
# use nothing else, so they are the same for both.
# ---------------------------------------------------------------------------
case "$LAB" in
compose)
KEPT="docker compose down -v"
lab_down() { "${COMPOSE[@]}" down -v >/dev/null 2>&1 || true; }
# kafka-ui is excluded: it binds 8080, which collides on many machines and is
# irrelevant to whether telemetry flows.
lab_up() {
  "${COMPOSE[@]}" up -d --wait kafka minio minio-init kafka-init vtop-engine 2>&1 && return
  # --wait fails if a one-shot init container exits, which is expected; only a
  # missing engine is fatal. Retry without --wait and keep BOTH transcripts: if
  # the first failure was real rather than the init container, the second says
  # so again, and the pair is what tells them apart.
  "${COMPOSE[@]}" up -d kafka minio minio-init kafka-init vtop-engine 2>&1 || true
}
engine_started() { [ -n "$("${COMPOSE[@]}" ps -q vtop-engine 2>/dev/null)" ]; }
engine_log() { "${COMPOSE[@]}" logs "$@" vtop-engine 2>&1; }

# mc runs AS the compose service that owns it (#507, #550), never from an
# image name written or parsed here. A second literal drifts from the
# manifest Dependabot bumps; parsing `config --images` broke once the lab
# began building its MinIO image instead of pulling one (no registry serves
# it any more). `compose run` takes the image, the network and the
# credentials from the same file that started the server, so the three
# cannot disagree - including credentials overridden in .env or the shell,
# which this script used to re-derive by parsing .env with Compose's rules.
#   --no-deps     the server is already up
#   --pull never  the image was built by `up`; do not build it again here
#   -T            no TTY, so the listing is plain text
# shellcheck disable=SC2016  # expanded by the container's shell, from the service's environment
list_store() {
  "${COMPOSE[@]}" run --rm --no-deps --pull never -T --entrypoint /bin/sh minio-init -c \
    'mc alias set local http://minio:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null 2>&1; mc ls --recursive local'
}
consumer_group() {
  "${COMPOSE[@]}" exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh \
    --bootstrap-server localhost:9092 --describe --group vtop-engine
}
engine_metrics() {
  # The lab is segmented by role (issue #81), so the engine sits on TWO
  # networks and `Networks` names both. This client needs the STORAGE plane,
  # where the engine also lives. Picking whichever name came first would work
  # or fail depending on Docker's ordering — select the storage network by
  # name instead.
  local net
  net="$("${COMPOSE[@]}" ps --format json vtop-engine 2>/dev/null | head -1 | python3 -c 'import json,sys
try:
    nets = json.loads(sys.stdin.read()).get("Networks", "")
    if isinstance(nets, list):
        nets = ",".join(nets)
    names = [n.strip() for n in nets.split(",") if n.strip()]
    storage = [n for n in names if "storage" in n]
    print((storage or names or [""])[0])
except Exception:
    print("")' 2>/dev/null || true)"
  docker run --rm --network "${net:-vtop-engine_storage-net}" curlimages/curl:latest -s \
    http://vtop-engine:9090/metrics
}

if [ -n "$ENGINE_ARCHIVE" ]; then
  : "${ENGINE_IMAGE:?ENGINE_ARCHIVE needs ENGINE_IMAGE, the image to run its vtopctl in}"
  ENGINE_ARCHIVE="$(cd "$ENGINE_ARCHIVE" && pwd)"
  # The engine's service with another image and the archive mounted; all else,
  # its config, volumes, networks and limits, stays the lab's. No entrypoint
  # script: it is bash, which not every distribution's image has. The engine
  # is the invoking user, so that the next run can delete what it wrote.
  SCRATCH="$(mktemp -d "${TMPDIR:-/tmp}/vtop-smoke.XXXXXX")"
  cat >"$SCRATCH/engine.yml" <<YAML
services:
  vtop-engine:
    build: !reset null
    image: "$ENGINE_IMAGE"
    user: "$(id -u):$(id -g)"
    entrypoint: ["/archive/vtopctl"]
    command: ["run", "--config", "/app/examples/config.yaml"]
    volumes:
      - "$ENGINE_ARCHIVE:/archive:ro"
YAML
  COMPOSE=(docker compose -f docker-compose.yml -f "$SCRATCH/engine.yml")
fi
;;

native)
: "${ENGINE_ARCHIVE:?LAB=native runs the vtopctl in ENGINE_ARCHIVE}"
: "${KAFKA_HOME:?LAB=native needs KAFKA_HOME, an unpacked Apache Kafka}"
: "${MINIO:?LAB=native needs MINIO, the path of a minio binary}"
: "${MC:?LAB=native needs MC, the path of an mc binary}"
ENGINE_ARCHIVE="$(cd "$ENGINE_ARCHIVE" && pwd)"
SCRATCH="$(mktemp -d "${TMPDIR:-/tmp}/vtop-smoke.XXXXXX")"
lab="$SCRATCH"
KEPT="kill \$(cat $lab/*.pid)"
export MC_CONFIG_DIR="$lab/mc"

lab_down() {
  local pid
  # The engine first, so that it does not end on a store that is gone.
  for pid in "$lab"/engine.pid "$lab"/kafka.pid "$lab"/minio.pid; do
    [ -f "$pid" ] || continue
    kill "$(cat "$pid")" 2>/dev/null || true
    # `wait` would do for a child of this shell, but not forever.
    for _ in $(seq 1 30); do
      kill -0 "$(cat "$pid")" 2>/dev/null || break
      sleep 1
    done
    kill -9 "$(cat "$pid")" 2>/dev/null || true
    rm -f "$pid"
  done
}
until_it_answers() { # <what> <command...>: up to two minutes, while it runs
  local what="$1"
  shift
  for _ in $(seq 1 60); do
    if "$@" >/dev/null 2>&1; then return; fi
    kill -0 "$(cat "$lab/$what.pid")" 2>/dev/null || break
    sleep 2
  done
  echo "$what did not answer; the end of its log:"
  tail -n 40 "$lab/$what.log"
  return 1
}
# In the foreground of the caller's `$(...)` nothing may keep its stdout, so
# each process writes to a file of its own.
lab_up() {
  local topic format count bucket
  export MINIO_ROOT_USER=minioadmin MINIO_ROOT_PASSWORD=minioadmin
  nohup "$MINIO" server "$lab/minio" --address 127.0.0.1:9000 >"$lab/minio.log" 2>&1 </dev/null &
  echo $! >"$lab/minio.pid"
  # The single-node settings docker-compose.yml gives its broker.
  cat >"$lab/kafka.properties" <<PROPERTIES
node.id=1
process.roles=broker,controller
controller.quorum.voters=1@127.0.0.1:9093
listeners=PLAINTEXT://127.0.0.1:9092,CONTROLLER://127.0.0.1:9093
advertised.listeners=PLAINTEXT://127.0.0.1:9092
listener.security.protocol.map=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
controller.listener.names=CONTROLLER
offsets.topic.replication.factor=1
transaction.state.log.replication.factor=1
transaction.state.log.min.isr=1
group.initial.rebalance.delay.ms=0
log.dirs=$lab/kafka
PROPERTIES
  LOG_DIR="$lab/kafka-logs" "$KAFKA_HOME/bin/kafka-storage.sh" format \
    -t "$("$KAFKA_HOME/bin/kafka-storage.sh" random-uuid)" -c "$lab/kafka.properties" || return 1
  LOG_DIR="$lab/kafka-logs" nohup "$KAFKA_HOME/bin/kafka-server-start.sh" "$lab/kafka.properties" \
    >"$lab/kafka.log" 2>&1 </dev/null &
  echo $! >"$lab/kafka.pid"
  until_it_answers minio curl -fsS -m 5 http://127.0.0.1:9000/minio/health/live || return 1
  until_it_answers kafka "$KAFKA_HOME/bin/kafka-topics.sh" --bootstrap-server 127.0.0.1:9092 --list || return 1
  # The buckets of `minio-init` and the topics of `kafka-init`.
  "$MC" alias set local http://127.0.0.1:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" || return 1
  for bucket in data cef leef json jsonl syslog raw; do
    "$MC" mb --ignore-existing "local/telemetry-$bucket" || return 1
  done
  while read -r topic format count; do
    "$KAFKA_HOME/bin/kafka-topics.sh" --bootstrap-server 127.0.0.1:9092 --create --if-not-exists \
      --topic "$topic" --partitions 1 --replication-factor 1 </dev/null || return 1
    bash docker/seed-events.sh "$format" "$count" \
      | "$KAFKA_HOME/bin/kafka-console-producer.sh" --bootstrap-server 127.0.0.1:9092 --topic "$topic" || return 1
  done <<'TOPICS'
cef_events cef 60
json_events json 60
syslog_events syslog 60
mixed_events mixed 90
TOPICS
  # The lab's own config, with this host's paths and addresses.
  mkdir -p "$lab/examples"
  cp examples/streams.yaml "$lab/examples/"
  sed -e "s|/data/|$PWD/data/|g" -e 's|kafka:9092|127.0.0.1:9092|' -e 's|http://minio:9000|http://127.0.0.1:9000|' \
    examples/config.yaml >"$lab/examples/config.yaml"
  AWS_ACCESS_KEY_ID="$MINIO_ROOT_USER" AWS_SECRET_ACCESS_KEY="$MINIO_ROOT_PASSWORD" AWS_REGION=us-east-1 \
    VTOP_S3_ENDPOINT_URL=http://127.0.0.1:9000 VTOP_S3_FORCE_PATH_STYLE=true VTOP_S3_VERIFY_TLS=false \
    RUST_LOG=info VTOP_LOG_FORMAT=json VTOP_METRICS_ADDR=127.0.0.1:9090 \
    nohup "$ENGINE_ARCHIVE/vtopctl" run --config "$lab/examples/config.yaml" >"$lab/engine.log" 2>&1 </dev/null &
  echo $! >"$lab/engine.pid"
  sleep 2
}
engine_started() { [ -f "$lab/engine.pid" ] && kill -0 "$(cat "$lab/engine.pid")" 2>/dev/null; }
engine_log() {
  [ -f "$lab/engine.log" ] || return 0
  case "${1:-}" in
    --tail=*) tail -n "${1#--tail=}" "$lab/engine.log" ;;
    *) cat "$lab/engine.log" ;;
  esac
}
list_store() { "$MC" ls --recursive local; }
consumer_group() {
  "$KAFKA_HOME/bin/kafka-consumer-groups.sh" --bootstrap-server 127.0.0.1:9092 --describe --group vtop-engine
}
engine_metrics() { curl -fsS -m 10 http://127.0.0.1:9090/metrics; }
;;

*)
echo "e2e-smoke: LAB is '$LAB'; it is compose or native" >&2
exit 2
;;
esac
trap cleanup EXIT

# ---------------------------------------------------------------------------
info "1/6  Starting from a clean slate"
# ---------------------------------------------------------------------------
# A previous run's state store would let the engine skip already-committed data,
# so the test could pass without ingesting anything. Wipe it.
lab_down
rm -rf data/state data/work data/input data/spool
mkdir -p data/state data/work data/input data/spool
# The engine runs as uid 10001 (see docker/Dockerfile) and its entrypoint refuses
# to start on a non-writable volume. Directories created here are owned by the
# invoking user - uid 1001 on a GitHub runner - so the container cannot write to
# them. Docker Desktop on macOS masks this by remapping ownership, which is why
# this passed locally and failed in CI on the first run.
chmod -R 0777 data

# Seed the file and syslog sources BEFORE start-up so the first cycle sees them.
bash docker/seed-events.sh json   200 > data/input/smoke.log
bash docker/seed-events.sh cef    200 > data/input/smoke-cef
bash docker/seed-events.sh syslog 200 > data/spool/smoke.log
# A second chmod, AFTER seeding: the seeded files are created with the invoking
# user's umask, and a restrictive one (077) writes sources the container's
# unprivileged uid cannot read — the engine then skips every read cycle with
# "Permission denied" while the chmod above, which ran before the files
# existed, suggests the permissions were handled. CI never sees this because
# runners default to umask 022.
chmod -R a+r data/input data/spool
pass "seeded file + syslog sources (600 records)"

# ---------------------------------------------------------------------------
info "2/6  Bringing up the lab"
# ---------------------------------------------------------------------------
# Compose's own output is KEPT, not discarded (#507). It is the only place the
# real reason appears — a withdrawn image, a bound port, a failed build — and
# discarding it is precisely how "minio/minio no longer exists on Docker Hub"
# reached CI as the bare line "engine container did not start", accusing the
# engine of a registry's decision. Captured rather than streamed so a passing
# run stays quiet.
up_out="$(lab_up)" || true
if ! engine_started; then
  fail "the engine did not start"
  printf '%s\n' "--- what the lab reported ---" "$up_out" "--- end of its output ---" | sed 's/^/  /'
  # Usually empty when the failure was a pull: there is no container to log.
  # Printed anyway, because when there IS one this is the whole diagnosis.
  engine_log --tail=30 | sed 's/^/  /' || true
  exit 1
fi
pass "stack is up"
if [ -n "$ENGINE_ARCHIVE" ] && [ "$LAB" = compose ]; then
  # What runs is the archive's file, and in the distribution it is meant to.
  want="$(sha256sum "$ENGINE_ARCHIVE/vtopctl" | awk '{ print $1 }')"
  # shellcheck disable=SC2016  # expanded by the container's shell
  runs="$("${COMPOSE[@]}" exec -T vtop-engine sh -c \
    'sha256sum </proc/1/exe; . /etc/os-release; echo "$PRETTY_NAME, $(uname -m)"' 2>&1 || true)"
  if [ "${runs%% *}" = "$want" ]; then
    pass "the engine is the archive's vtopctl, on $(tail -n 1 <<<"$runs")"
  else
    fail "the engine is not the archive's vtopctl ($want): $runs"
  fi
elif [ -n "$ENGINE_ARCHIVE" ]; then
  pass "the engine is $ENGINE_ARCHIVE/vtopctl, on $(uname -srm)"
fi

# ---------------------------------------------------------------------------
info "3/6  Waiting for every source type to commit"
# ---------------------------------------------------------------------------
# The assertion is source_committed - NOT "the engine logged something". Only a
# commit proves the batch went all the way through verification.
# Plain parallel arrays, NOT associative ones: `declare -A` needs bash 4+ and
# macOS still ships bash 3.2, so this script would work in CI and fail on every
# developer's Mac.
SOURCES="file syslog kafka"
# Match each ADAPTER's commit confirmation, which names the real source. The
# generic `source_committed` line carries only the sanitized batch_id
# (`_data_input_smoke_log`), so grepping it for a raw path silently never
# matches - a false negative that would report a healthy pipeline as broken.
pattern_for() {
  case "$1" in
    file)   echo "file source progress committed" ;;
    syslog) echo "syslog spool progress committed" ;;
    kafka)  echo "kafka offset committed" ;;
  esac
}

deadline=$((SECONDS + TIMEOUT))
seen=""
while [ $SECONDS -lt $deadline ]; do
  logs=$(engine_log || true)
  for k in $SOURCES; do
    case " $seen " in *" $k "*) continue ;; esac
    pat="$(pattern_for "$k")"
    if grep -qF "$pat" <<<"$logs"; then
      seen="$seen $k"
      pass "committed: $k"
    fi
  done
  complete=1
  for k in $SOURCES; do
    case " $seen " in *" $k "*) ;; *) complete=0 ;; esac
  done
  [ "$complete" = "1" ] && break
  sleep 5
done
for k in $SOURCES; do
  case " $seen " in
    *" $k "*) ;;
    *) fail "no committed batch for source type: $k (waited ${TIMEOUT}s)" ;;
  esac
done

# ---------------------------------------------------------------------------
info "4/6  Asserting objects AND manifests landed in MinIO"
# ---------------------------------------------------------------------------
# An object without its manifest is unusable: the manifest carries the checksum a
# consumer verifies against. Assert BOTH, per format.
# Only lines in `mc ls` form ("[date] size class bucket/key") are kept: any
# other stdout (build or pull progress) counted as objects otherwise.
raw_listing=$(list_store 2>/tmp/vtop-smoke-mc.err || true)
listing=$(grep '^\[' <<<"$raw_listing" || true)
# An mc run that never ran is not an empty bucket (#507). Swallowing this
# one turned a pull failure into "no data objects in MinIO" — the listing came
# back empty and the report blamed the upload path for a registry's decision.
if [ ! -s /tmp/vtop-smoke-mc.err ]; then
  : # nothing on stderr: a real, possibly empty, listing
elif [ -z "$listing" ]; then
  fail "could not list MinIO at all, so the object counts below mean nothing"
  sed 's/^/  /' /tmp/vtop-smoke-mc.err
fi
rm -f /tmp/vtop-smoke-mc.err

# Count DATA objects only: a manifest ends in `.manifest.json`, so a naive
# extension match counts it twice and makes objects == 2x manifests.
objects=$(grep -vc 'manifest\.json' <<<"$listing" || true)
manifests=$(grep -c 'manifest\.json' <<<"$listing" || true)
if [ "${objects:-0}" -gt 0 ]; then pass "objects in MinIO: $objects"; else fail "no data objects in MinIO"; fi
if [ "${manifests:-0}" -gt 0 ]; then pass "manifests in MinIO: $manifests"; else fail "no manifests in MinIO"; fi
# Several attempts at one range can name one object since #626 (each attempt
# writes its own manifest, a replay of the same bytes reuses the object), so
# manifests may outnumber objects; more objects than manifests means an object
# no manifest names.
if [ "${objects:-0}" -gt "${manifests:-0}" ]; then
  fail "objects ($objects) > manifests ($manifests): every object must have a manifest"
else
  pass "every object has a manifest"
fi

# Per-format buckets prove format detection routed the data - AND that the
# verified pair landed. "any entry" is not enough: a bucket with an object but no
# manifest (or vice versa) is a broken archive, so count both.
for b in telemetry-cef telemetry-jsonl telemetry-syslog; do
  bucket_lines=$(grep -F "$b" <<<"$listing" || true)
  bobj=$(grep -vc 'manifest\.json' <<<"$bucket_lines" || true)
  bman=$(grep -c 'manifest\.json' <<<"$bucket_lines" || true)
  if [ "${bobj:-0}" -gt 0 ] && [ "${bman:-0}" -gt 0 ] && [ "${bobj:-0}" -le "${bman:-0}" ]; then
    pass "bucket $b: $bobj object(s) each with a manifest"
  else
    fail "bucket $b: objects=$bobj manifests=$bman (need >0 and objects <= manifests)"
  fi
done

# ---------------------------------------------------------------------------
info "5/6  Asserting Kafka offsets advanced (only happens post-verify)"
# ---------------------------------------------------------------------------
# Lag reaching 0 is the end-to-end proof: VTOP commits offsets ONLY after
# VERIFIED, so a drained consumer group means the whole verified path worked.
groups=$(consumer_group 2>/dev/null || true)
if grep -qE '^vtop-engine' <<<"$groups"; then
  # `|| true`: with pipefail, a grep that matches nothing (all partitions at 0
  # lag can render as "-") fails the pipe and set -e aborts mid-assertion.
  lag=$(awk '/^vtop-engine/ {print $6}' <<<"$groups" | { grep -E '^[0-9]+$' || true; } | awk '{s+=$1} END {print s+0}')
  committed=$(awk '/^vtop-engine/ {print $4}' <<<"$groups" | grep -cE '^[0-9]+$' || true)
  if [ "${committed:-0}" -gt 0 ]; then pass "kafka: $committed partition(s) have committed offsets"; else fail "kafka: no committed offsets"; fi
  if [ "${lag:-1}" -eq 0 ]; then pass "kafka: total lag = 0"; else fail "kafka: total lag = $lag (expected 0)"; fi
else
  fail "kafka: consumer group 'vtop-engine' not found"
fi

# ---------------------------------------------------------------------------
info "6/6  Asserting the engine's own metrics agree"
# ---------------------------------------------------------------------------
# The engine measures itself; if its metrics disagree with the logs, one of them
# is lying. Most importantly this re-checks the invariant from a second angle.
metrics=$(engine_metrics 2>/dev/null || true)
if grep -q '^vtop_' <<<"$metrics"; then
  pass "engine serves /metrics"
  # awk alone, no grep pipeline: with `set -o pipefail` a grep that matches
  # nothing fails the pipeline and `set -e` kills the script mid-assertion -
  # which is exactly what a HEALTHY run does, because failure counters only
  # exist after the first failure. awk always prints a number.
  sum_metric() { awk -v p="^$1" '$0 ~ p {s+=$2} END {print s+0}' <<<"$metrics"; }
  v=$(sum_metric vtop_verified_total)
  c=$(sum_metric vtop_commits_total)
  f=$(sum_metric vtop_verification_failures_total)
  if [ "${c:-0}" -gt 0 ]; then pass "metrics: commits_total = $c"; else fail "metrics: commits_total = 0"; fi
  if [ "${c:-0}" -le "${v:-0}" ]; then
    pass "metrics: INVARIANT holds (commits $c <= verified $v)"
  else
    fail "metrics: INVARIANT VIOLATED (commits $c > verified $v)"
  fi
  if [ "${f:-0}" -eq 0 ]; then pass "metrics: zero verification failures"; else fail "metrics: $f verification failures"; fi
else
  fail "engine /metrics did not respond (VTOP_METRICS_ADDR set?)"
fi

# A panic is NEVER acceptable.
panics=$(engine_log | grep -c 'panicked' || true)
if [ "${panics:-0}" -eq 0 ]; then pass "no panics"; else
  fail "$panics panic(s) in the engine log"
  engine_log | grep 'panicked' | head -3
fi

# Errors are filtered, NOT ignored. A brand-new broker creates __consumer_offsets
# lazily on the first group operation, so the first reads legitimately get
# NotCoordinator; the engine skips that cycle and retries, which is why every
# topic still committed with lag 0 above. That transient is expected and
# self-healing. ANY OTHER error is not, and still fails this test - the point is
# to be precise, not lenient.
other_errors=$(engine_log \
  | sed 's/\x1b\[[0-9;]*m//g' \
  | grep -E '\bERROR\b' \
  | grep -vc 'NotCoordinator' || true)
if [ "${other_errors:-0}" -eq 0 ]; then
  pass "no unexpected errors (transient NotCoordinator on a fresh broker is expected)"
else
  fail "$other_errors unexpected error line(s) in the engine log"
  engine_log | sed 's/\x1b\[[0-9;]*m//g' \
    | grep -E '\bERROR\b' | grep -v 'NotCoordinator' | head -5
fi

# ---------------------------------------------------------------------------
echo
if [ "$FAILED" -eq 0 ]; then
  printf '\033[32mE2E SMOKE PASSED\033[0m — telemetry flowed from all three sources to verified objects\n'
  exit 0
fi
printf '\033[31mE2E SMOKE FAILED\033[0m — %d assertion(s)\n' "$FAILED"
# Dump logs HERE, before the exit trap tears the stack down - otherwise the
# CI "logs on failure" step finds no container. This is the real diagnostic.
echo "--- engine log (tail) ---"
engine_log --tail=60 || true
exit 1
