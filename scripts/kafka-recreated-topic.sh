#!/usr/bin/env bash
# A Kafka topic is deleted and created again under its name (#727): every
# record of the new topic must be archived, whatever the engine was doing
# meanwhile. A real broker and a real `vtopctl run`.
#
#   scripts/kafka-recreated-topic.sh <vtopctl> [scenario...]
#
# The new topic numbers its offsets from 0. Where it already reached the
# engine's old position when the engine next asked, the broker answers that
# position without any error, and a release before this check went on there:
# the records below it were never read, and nothing said so.
#
# Scenarios (all of them when none is named):
#   away     the engine cannot reach the broker (it is frozen) until the new
#            topic is longer than the old position
#   trickle  a few records first, the rest 20 s later
#   burst    nobody creates the topic: a producer that was writing to the old
#            one goes on and creates it (auto.create.topics.enable), with many
#            records at once
#   busy     the old topic is deleted while the engine reads it, so batches of
#            it are archived and not committed yet
#   stopped  the engine is stopped before the delete and started afterwards
#   killed   as away; SIGKILL as soon as the change is found, and again while
#            the new topic is partly read
#   twice    as killed, and the topic is deleted and created once more
#            between the last kill and the start
#   late     two partitions, auto.offset.reset latest; the topic is recreated
#            while the engine is stopped, and the broker does not answer while
#            it starts: neither the ids nor the group's offsets are known then.
#            Runs alone, after the others, because it freezes the broker.
#   failed   batches of the old topic fail (the work directory cannot be
#            written), so their range waits to be read again when the topic is
#            deleted. It is lost with it: the running engine must say so at once
#            and count it, and must not store records of the new topic as that
#            range
#   epoch    as away, after a broker restart, so the old topic's leader epoch
#            is above the new one's. Runs alone, after the others.
#   skipped  an older release (RECREATED_OLD_VTOPCTL) skips the beginning of
#            the new topic: this build must name what is missing at its start,
#            and the audit must fail. Left out when none is named and
#            RECREATED_OLD_VTOPCTL is unset.
#
# Checked in each: every record of the new topic is in the store; the engine
# says once that the topic was recreated; `audit-coverage` finds the new topic
# whole, from its first offset, under its own id; the group's offset reaches the
# end of the new topic; a restart reads nothing again and goes on with later
# records. In busy and twice a topic is deleted while batches of it are under
# way: those that were not archived went with it, and `audit-coverage` may fail
# for that, and for nothing else.
#
# Needs: a broker started by scripts/kafka-broker.sh (plain) on localhost:9092;
# a vtopctl built with `--features failpoints` (killed, twice), and `postgres`
# for that ledger; docker, python3; the aws CLI for RECREATED_STORE=s3.
#
#   RECREATED_LEDGER        sqlite (default) or postgres: a container that has
#                           psql (RECREATED_PG_CONTAINER), role vtop / vtop, on
#                           localhost:5432
#   RECREATED_STORE         localfs (default) or s3: AWS_ACCESS_KEY_ID,
#                           AWS_SECRET_ACCESS_KEY, RECREATED_S3_ENDPOINT and
#                           RECREATED_S3_BUCKET (default telemetry-raw)
#   RECREATED_OLD_VTOPCTL   an older release, for skipped
#   RECREATED_WORK          where logs and ledgers go (default ./recreated-topic)
#   RECREATED_WAIT          seconds each wait lasts at most (default 180: an
#                           engine that saw nothing asks for the topic's id
#                           once a minute)
set -euo pipefail

die() { echo "kafka-recreated-topic: $*" >&2; exit 2; }
[ $# -ge 1 ] || die "usage: $0 <vtopctl> [scenario...]"
VTOPCTL=$1; shift
[ -x "$VTOPCTL" ] || die "$VTOPCTL is not an executable"
LEDGER="${RECREATED_LEDGER:-sqlite}"
STORE="${RECREATED_STORE:-localfs}"
WAIT="${RECREATED_WAIT:-180}"
BROKER="${KAFKA_BROKER_NAME:-vtop-kafka-broker}"
WORK="${RECREATED_WORK:-$PWD/recreated-topic}"
BUCKET="${RECREATED_S3_BUCKET:-telemetry-raw}"
export AWS_REGION="${AWS_REGION:-us-east-1}"
case "$LEDGER" in
  sqlite) ;;
  postgres) [ -n "${RECREATED_PG_CONTAINER:-}" ] || die "RECREATED_LEDGER=postgres needs RECREATED_PG_CONTAINER" ;;
  *) die "RECREATED_LEDGER=$LEDGER: sqlite or postgres" ;;
esac
case "$STORE" in
  localfs) ;;
  s3) [ -n "${RECREATED_S3_ENDPOINT:-}" ] || die "RECREATED_STORE=s3 needs RECREATED_S3_ENDPOINT" ;;
  *) die "RECREATED_STORE=$STORE: localfs or s3" ;;
esac

kafka() { # tool args...
  local tool=$1; shift
  docker exec -i "$BROKER" "/opt/kafka/bin/$tool" --bootstrap-server localhost:9092 "$@"
}

# ---- One scenario, in a process of its own ---------------------------------

say() { echo "[$(date -u +%T)] $NAME: $*"; }
fail() {
  say "FAILED: $*"
  for log in "$ROOT"/engine-*.log; do
    [ -f "$log" ] || continue
    echo "--- $log"; grep -E 'WARN|ERROR' "$log" | cut -c1-600 | tail -n 25 || true; tail -n 5 "$log" | cut -c1-400
  done
  exit 1
}
create() { # partitions
  local until=$((SECONDS + 60))
  until kafka kafka-topics.sh --create --topic "$TOPIC" --partitions "$1" --replication-factor 1 >/dev/null 2>&1; do
    [ $SECONDS -lt $until ] || fail "SETUP: the topic could not be created"
    sleep 0.5
  done
}
produce() { # prefix records
  if [ "$PARTITIONS" = 1 ]; then
    seq -f "$1-%05g" 1 "$2" | kafka kafka-console-producer.sh --topic "$TOPIC" >/dev/null
  else # a key for each record, so that every partition gets some
    seq "$2" | awk -v p="$1" '{printf "%d:%s-%05d\n", $1, p, $1}' | kafka kafka-console-producer.sh \
      --topic "$TOPIC" --property parse.key=true --property key.separator=: >/dev/null
  fi
}
delete() {
  local until=$((SECONDS + 60))
  kafka kafka-topics.sh --delete --topic "$TOPIC"
  while grep -qxF "$TOPIC" <<<"$(kafka kafka-topics.sh --list)"; do
    [ $SECONDS -lt $until ] || fail "SETUP: the topic is still there"
    sleep 0.5
  done
}
recreate() { # prefix records
  delete
  create "$PARTITIONS"
  produce "$1" "$2"
}
write_config() {
  local state="'sqlite://$ROOT/state.db'" upload
  if [ "$LEDGER" = postgres ]; then
    local db="recreated_${NAME}_$$"
    docker exec "$RECREATED_PG_CONTAINER" psql -q -U vtop -d vtop -c "CREATE DATABASE $db" >/dev/null
    # The engine takes a PostgreSQL URL from a secret reference only.
    export VTOP_STATE_STORE="postgres://vtop:vtop@localhost:5432/$db?sslmode=disable"
    state="{ env: VTOP_STATE_STORE }"
  fi
  if [ "$STORE" = s3 ]; then
    upload="backend: s3_native
  bucket: $BUCKET
  prefix: '$TOPIC'
  endpoint_url: '$RECREATED_S3_ENDPOINT'
  region: $AWS_REGION
  force_path_style: true
  verify_tls: false"
  else
    upload="backend: localfs
  bucket: $BUCKET
  local_path: '$ROOT/store'"
  fi
  cat > "$ROOT/config.yaml" <<YAML
engine:
  name: recreated-$NAME
  log_level: info
  state_store: $state
  work_dir: '$ROOT/work'
batching: {max_records: ${MAX_RECORDS:-1000}, max_batch_age_seconds: 1, idle_poll_interval_ms: 200}
compression: {type: none}
checksum: {algorithm: sha256}
sources:
  kafka:
    enabled: true
    bootstrap_servers: ['localhost:9092']
    consumer_group: $TOPIC
    topic_include_regex: '^$TOPIC\$'
    auto_offset_reset: earliest
upload:
  $upload
partitioning: {}
YAML
}
RUNS=0
start() { # [failpoint]
  RUNS=$((RUNS + 1)); LOG="$ROOT/engine-$RUNS.log"
  env ${1:+"VTOP_FAILPOINT=$1"} VTOP_METRICS_ADDR="127.0.0.1:$PORT" \
    "${ENGINE:-$VTOPCTL}" run --config "$ROOT/config.yaml" >"$LOG" 2>&1 &
  PID=$!
}
stop() { kill -TERM "$PID"; wait "$PID" || fail "the engine did not stop cleanly"; PID=""; }
# Wait until the engine killed itself at its failpoint.
died() {
  local until=$((SECONDS + WAIT)) code=0
  while kill -0 "$PID" 2>/dev/null; do [ $SECONDS -lt $until ] || fail "the engine did not reach its failpoint"; sleep 0.2; done
  wait "$PID" || code=$?
  PID=""
  [ "$code" = 137 ] || fail "the engine ended with $code, not by its failpoint"
}
# Every record with the prefix that is in a data object, once per copy.
stored() {
  if [ "$STORE" = s3 ]; then
    aws --endpoint-url "$RECREATED_S3_ENDPOINT" s3 sync --quiet "s3://$BUCKET/$TOPIC" "$ROOT/store"
  fi
  { grep -rhoE "$1-[0-9]{5}" "$ROOT/store" 2>/dev/null || true; }
}
missing() { comm -23 <(seq -f "$1-%05g" 1 "$2") <(stored "$1" | sort -u); }
archived() { # prefix records
  local until=$((SECONDS + WAIT)) left
  while left=$(missing "$1" "$2"); [ -n "$left" ]; do
    if [ $SECONDS -ge $until ]; then
      fail "$(wc -l <<<"$left") of $2 '$1' records are not archived: $(head -n 1 <<<"$left") to $(tail -n 1 <<<"$left"); the broker's end offset: $(kafka kafka-get-offsets.sh --topic "$TOPIC" 2>&1 | tail -n 1)"
    fi
    kill -0 "$PID" 2>/dev/null || fail "the engine is gone"
    sleep 1
  done
  say "all $2 '$1' records are archived ($(stored "$1" | wc -l) copies)"
}
says() { # text: wait for one line with it in the engine's log
  local until=$((SECONDS + WAIT))
  until grep -q "$1" "$LOG"; do [ $SECONDS -lt $until ] || fail "the engine did not say: $1"; sleep 0.1; done
}
# Longer than the 30 seconds after which the engine asks for the id again: a
# request that was under way when the engine was stopped has timed out.
more_failures() { # lines; or the engine named the loss before
  local until=$((SECONDS + WAIT))
  until [ "$(grep -c 'its range was handed back to the source' "$LOG")" -ge "$1" ] || grep -q 'was to be read again, and its topic' "$LOG"; do
    [ $SECONDS -lt $until ] || fail "SETUP: no batch failed again"; sleep 0.1
  done
}
committed_to_the_end() {
  local until=$((SECONDS + 60)) lag
  while :; do
    lag=$(kafka kafka-consumer-groups.sh --describe --group "$TOPIC" 2>/dev/null | awk -v t="$TOPIC" '$2 == t {n++; lag += $6; if ($6 !~ /^[0-9]+$/) none = 1} END {if (n && !none) print lag}')
    [ "$lag" = 0 ] && return
    [ $SECONDS -lt $until ] || fail "the group's lag is '$lag', not 0"
    sleep 2
  done
}

topic_id() { kafka kafka-topics.sh --describe --topic "$TOPIC" | sed -n 's/.*TopicId: *\([^[:space:]]*\).*/\1/p' | head -n 1; }
audit() { "$VTOPCTL" audit-coverage --config "$ROOT/config.yaml" >"$ROOT/audit.txt" 2>&1; }
# The offset up to which the audit finds one topic id archived from offset 0,
# or 0; the sum of them for more than one partition:
# "ok   kafka <topic>[0] group <g> (topic id <id>): 3 committed range(s)
# over [0, 200), 0 duplicated".
covered() { # topic-id
  audit || true
  { grep -F "(topic id $1)" "$ROOT/audit.txt" || true; } | sed -n 's/.* over \[0, \([0-9]*\)).*/\1/p' | awk '{end += $1} END {print end + 0}'
}

lost_is_named() {
  if audit; then cat "$ROOT/audit.txt"; fail "audit-coverage passes over the lost range"; fi
  grep -q 'hole \[20, 30): failed and never re-archived' "$ROOT/audit.txt" || { cat "$ROOT/audit.txt"; fail "audit-coverage does not name the lost range"; }
}

# After the new topic is archived: what must hold whatever happened.
settled() { # prefix records end-offset
  local copies id code=0 until=$((SECONDS + WAIT))
  id=$(topic_id)
  [ -n "$id" ] || fail "SETUP: the broker names no topic id"
  until [ "$(covered "$id")" = "$3" ]; do
    [ $SECONDS -lt $until ] || { cat "$ROOT/audit.txt"; fail "audit-coverage does not find the new topic ($id) archived from 0 to $3"; }
    sleep 2
  done
  committed_to_the_end
  audit || code=$?
  cat "$ROOT/audit.txt"
  if [ "$code" != 0 ]; then
    case "$NAME" in busy | failed | twice) ;; *) fail "audit-coverage exits $code" ;; esac
    if grep -qF "$id" <<<"$(grep '^FAIL' "$ROOT/audit.txt")"; then fail "audit-coverage fails for the new topic"; fi
    if grep 'hole \[' "$ROOT/audit.txt" | grep -v 'failed and never re-archived' >&2; then fail "audit-coverage names another hole than what was lost with the old topic"; fi
    say "audit-coverage names what was lost with the deleted topic, and nothing else"
  fi
  copies=$(stored "$1" | wc -l)
  stop; start
  produce later 5; archived later 5
  [ "$(stored later | wc -l)" = 5 ] || fail "later records were archived more than once"
  [ "$(stored "$1" | wc -l)" = "$copies" ] || fail "a restart archived records of the new topic again"
  if grep -q 'WARN.*deleted and recreated since' "$LOG"; then fail "a later start calls the topic recreated again"; fi
  stop
}

scenario() {
  NAME=$1 PORT=$2 TOPIC="recreated-$1-$$" ROOT="$WORK/$1" PID="" PARTITIONS=1
  rm -rf "$ROOT"; mkdir -p "$ROOT/work" "$ROOT/store"
  trap '[ -z "$PID" ] || kill -KILL "$PID" 2>/dev/null || true
    [ "$NAME" != late ] || docker unpause "$BROKER" >/dev/null 2>&1 || true' EXIT
  case "$NAME" in killed | twice | busy) MAX_RECORDS=10 ;; esac
  case "$NAME" in skipped) ENGINE=$RECREATED_OLD_VTOPCTL ;; late) PARTITIONS=2 ;; esac
  write_config
  if [ "$LEDGER" = postgres ]; then "${ENGINE:-$VTOPCTL}" migrate --config "$ROOT/config.yaml" >"$ROOT/migrate.log" 2>&1 || { cat "$ROOT/migrate.log"; fail "SETUP: migrate"; }; fi
  create "$PARTITIONS"; produce old 20
  start; archived old 20; committed_to_the_end
  if [ "$NAME" = epoch ]; then
    docker restart "$BROKER" >/dev/null
    until kafka kafka-topics.sh --list >/dev/null 2>&1; do sleep 1; done
    produce after 5; archived after 5; committed_to_the_end
  fi

  case "$NAME" in
    failed)
      # An engine that has just asked for the id asks by itself in a minute.
      stop; start
      local ready_by=$((SECONDS + WAIT))
      until curl -sf --max-time 2 "127.0.0.1:$PORT/metrics" >/dev/null; do
        kill -0 "$PID" 2>/dev/null || fail "SETUP: engine exited before serving metrics"
        [ $SECONDS -lt $ready_by ] || fail "SETUP: metrics unavailable after ${WAIT}s"
        sleep 0.2
      done
      sleep 2
      chmod -R a-w "$ROOT/work"
      produce lost 10; says 'its range was handed back to the source'
      local old_id; old_id=$(topic_id)
      kill -STOP "$PID"; recreate new 200
      # What it had read of the range before the delete fails once more, so
      # only a read of the topic as it is now is left.
      local failures; failures=$(grep -c 'its range was handed back to the source' "$LOG")
      kill -CONT "$PID"; more_failures $((failures + 2)); chmod -R u+w "$ROOT/work" ;;
    away | epoch | skipped)
      kill -STOP "$PID"; recreate new 200; kill -CONT "$PID" ;;
    trickle)
      recreate first 5; sleep 20; produce new 200; archived first 5 ;;
    burst)
      # One producer all the time: it knows the old topic, and is the one that
      # brings the new one into being.
      { seq -f "warm-%05g" 1 5; until [ -e "$ROOT/deleted" ]; do sleep 0.2; done; seq -f "new-%05g" 1 20000; } \
        | kafka kafka-console-producer.sh --topic "$TOPIC" >"$ROOT/producer.txt" 2>&1 &
      local producer=$!
      archived warm 5; committed_to_the_end
      delete; sleep 2; touch "$ROOT/deleted"
      wait "$producer" || { cat "$ROOT/producer.txt"; fail "SETUP: the producer failed"; } ;;
    busy)
      produce more 5000
      local until=$((SECONDS + WAIT))
      while [ "$(stored more | wc -l)" = 0 ]; do [ $SECONDS -lt $until ] || fail "SETUP: nothing of the old topic is read"; done
      recreate new 200
      say "the old topic was deleted with $(stored more | sort -u | wc -l) of its last 5000 records archived" ;;
    stopped)
      stop; recreate new 200; start ;;
    late)
      stop; sed -i.bak 's/auto_offset_reset: earliest/auto_offset_reset: latest/' "$ROOT/config.yaml"
      recreate new 200
      docker pause "$BROKER" >/dev/null
      start; says 'could not ask the broker for topic ids'
      # The lookup of the group's offsets fails as well, after the ids.
      sleep 15
      docker unpause "$BROKER" >/dev/null ;;
    killed | twice)
      kill -STOP "$PID"; recreate new 200; kill -CONT "$PID"
      says 'was deleted and recreated (its id changed)'
      kill -KILL "$PID"; wait "$PID" || true
      say "killed when the change was found"
      start before_ledger_source_committed:3; died
      start after_manifest_put_before_ledger:4; died
      # What it read before it asked for the id is recorded under the old one.
      local part; part=$(covered "$(topic_id)")
      say "killed twice more: the new topic is read up to $part of 200"
      if [ "$part" = 0 ] || [ "$part" -ge 200 ]; then cat "$ROOT/audit.txt"; fail "SETUP: the new topic is not partly read"; fi
      if [ "$NAME" = twice ]; then recreate again 150; fi
      start ;;
  esac

  if [ "$NAME" = skipped ]; then
    # It asks for the id once a minute, and records what it reads before
    # that under the old one: the new topic's own ranges begin after it.
    sleep 90; produce middle 5; archived middle 5; stop
    [ "$(missing new 200 | wc -l)" = 20 ] || fail "SETUP: the older release skipped $(missing new 200 | wc -l) records, not 20"
    ENGINE=$VTOPCTL
    if [ "$LEDGER" = postgres ]; then "$VTOPCTL" migrate --config "$ROOT/config.yaml" >>"$ROOT/migrate.log" 2>&1; fi
    start; says 'are probably missing from the archive'
    grep -q 'are probably missing.*0: 0\.\.200' "$LOG" || fail "the range is not named"
    produce later 5; archived later 5; stop
    local code=0
    "$VTOPCTL" audit-coverage --config "$ROOT/config.yaml" >"$ROOT/audit.txt" 2>&1 || code=$?
    cat "$ROOT/audit.txt"
    [ "$code" != 0 ] || fail "audit-coverage passes"
    grep -q 'hole \[0, 200)' "$ROOT/audit.txt" || fail "audit-coverage does not name the hole"
    # `process-once` says it too, and no run changes it: a drain ends beside it.
    "$VTOPCTL" process-once --source kafka --config "$ROOT/config.yaml" >"$ROOT/once.txt" 2>"$ROOT/once.log" || fail "process-once failed"
    cat "$ROOT/once.txt"
    grep -q 'no records available' "$ROOT/once.txt" || fail "process-once does not end a drain"
    grep -q '^records of 1 Kafka topic(s) are probably missing from the archive: ' "$ROOT/once.txt" || fail "process-once does not name the topic"
    grep -q 'Do not delete the topics' "$ROOT/once.txt" || fail "process-once does not say to keep the topic"
    say "passed"; return
  fi

  local records=200 prefix=new end=200
  case "$NAME" in burst) records=20000 end=20000 ;; twice) records=150 prefix=again end=150 ;; trickle) end=205 ;; esac
  archived "$prefix" "$records"
  case "$NAME" in
    stopped | killed | twice | late)
      grep -q 'WARN.* the kafka topic .* was deleted and recreated' "$ROOT"/engine-*.log || fail "the engine did not say that the topic was recreated" ;;
    *)
      # It can have read all of it before it asks for the id.
      says 'WARN.*was deleted and recreated (its id changed)'
      curl -sf "127.0.0.1:$PORT/metrics" | grep -E '^vtop_kafka_partition_events_total\{.*recreated_or_truncated.* [1-9]' || fail "the change was not counted" ;;
  esac
  if [ "$NAME" = failed ]; then
    says 'ERROR.*a failed range of .* was to be read again, and its topic was deleted and recreated first.*range=p0-20-29'
    curl -sf "127.0.0.1:$PORT/metrics" | grep -E '^vtop_source_replay_refused_total\{.*"kafka".* 1$' || fail "the lost range was not counted once"
    [ "$(stored lost | wc -l)" = 0 ] || fail "SETUP: the failed range was archived before the delete"
    [ "$(stored new | wc -l)" = 200 ] || fail "records of the new topic were archived as the old one's: $(stored new | wc -l) copies"
    [ "$(covered "$old_id")" = 20 ] || { cat "$ROOT/audit.txt"; fail "the audit does not find the old topic archived up to 20"; }
    lost_is_named
  fi
  settled "$prefix" "$records" "$end"
  if [ "$NAME" = failed ]; then
    lost_is_named # and still once the start that settled made has retired it
  fi
  case "$NAME" in
    stopped | killed | twice | late) ;;
    *) [ "$(cat "$ROOT"/engine-*.log | grep -c 'WARN.*was deleted and recreated (its id changed)')" = 1 ] || fail "the engine did not say it once" ;;
  esac
  say "passed"
}

# ---- All of them -----------------------------------------------------------

if [ $# -eq 0 ]; then
  set -- away trickle burst busy failed stopped killed twice late epoch
  [ -z "${RECREATED_OLD_VTOPCTL:-}" ] || set -- "$@" skipped
fi
for name in "$@"; do
  case "$name" in
    away | trickle | burst | busy | failed | stopped | killed | twice | late | epoch) ;;
    skipped) [ -x "${RECREATED_OLD_VTOPCTL:-}" ] || die "skipped needs RECREATED_OLD_VTOPCTL" ;;
    *) die "no scenario $name" ;;
  esac
done
mkdir -p "$WORK"
port=9410 failed=() alone=() pids=() names=()
for name in "$@"; do
  # A broker that restarts or is frozen would disturb the others.
  if [ "$name" = epoch ] || [ "$name" = late ]; then alone+=("$name"); continue; fi
  (scenario "$name" "$port") >"$WORK/$name.txt" 2>&1 &
  pids+=($!); names+=("$name"); port=$((port + 1))
done
for i in "${!pids[@]}"; do
  wait "${pids[$i]}" || failed+=("${names[$i]}")
  cat "$WORK/${names[$i]}.txt"
done
for name in "${alone[@]}"; do
  (scenario "$name" "$port") >"$WORK/$name.txt" 2>&1 || failed+=("$name")
  cat "$WORK/$name.txt"
done
[ "${#failed[@]}" = 0 ] || { echo "kafka-recreated-topic: failed ($LEDGER, $STORE): ${failed[*]}"; exit 1; }
echo "kafka-recreated-topic: $* passed ($LEDGER, $STORE)"
