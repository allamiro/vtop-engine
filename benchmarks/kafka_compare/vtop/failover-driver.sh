#!/usr/bin/env bash
# The VTOP native-path client for the failover benchmark (#597), run by
# failover.py inside a container of the vtop-bench image on the cluster's
# network. It is what a Kafka client does for itself and the native client
# does not: find the leader, produce to it, and when the produce ends early
# (connection lost, refused, or no answer within the request timeout), look
# the leader up again and resume from the acknowledged floor.
#
# NOT the Kafka client path: a candidate node refuses the Kafka gateway, so no
# Kafka client can follow a VTOP failover (see docs/benchmarks/kafka-failover.md).
#
# Behaviour kept comparable with the JVM producer on the Kafka side:
#   - one fixed-rate schedule for the whole run (`--rate` anchored at
#     ANCHOR_US), so records the outage delayed are sent as a backlog after
#     it, as the JVM producer sends what it buffered;
#   - the leader is looked up again only when a produce ends, never on a
#     timer: the JVM client also refreshes metadata on an error or a request
#     timeout, not by watching the controller;
#   - REQUEST_TIMEOUT_MS is the JVM client's request.timeout.ms default and
#     BACKOFF_SECONDS its retry.backoff.ms default;
#   - a leader that does not accept a connection within CONNECT_SECONDS is
#     given up on, as the JVM client does after its
#     socket.connection.setup.timeout.ms default. `vtop-node produce` has no
#     such limit of its own: against a node whose packets are dropped it would
#     wait out the kernel's SYN retries, about two minutes;
#   - one producer identity and epoch for the whole run, resumed with
#     `--first-sequence <acked floor>`: a batch that was written but whose
#     acknowledgement was lost is answered from the broker's deduplication
#     state rather than written twice (the JVM side is idempotent too).
#
# Separately, a lease observer polls metadata every LEASE_POLL_SECONDS and
# logs each change of holder or epoch; it feeds only the "time to new
# leader" measurement, never the producer. A second one logs who leads the
# metadata group (META_POLL_SECONDS), so the roles are known at the fault.
#
# Writes under /out: acks.log (one line per acknowledged batch, from
# `vtop-node produce --ack-log`), acked (the floor), driver.log, lease.log and
# meta.log (`<unix_micros> <event...>`), done (when TOTAL records are acknowledged).
set -u

: "${TOTAL:?}" "${RATE:?}" "${BATCH:?}" "${VALUE_BYTES:?}" "${ANCHOR_US:?}"
REQUEST_TIMEOUT_MS="${REQUEST_TIMEOUT_MS:-30000}"
BACKOFF_SECONDS="${BACKOFF_SECONDS:-0.1}"
CONNECT_SECONDS="${CONNECT_SECONDS:-10}"
LEASE_POLL_SECONDS="${LEASE_POLL_SECONDS:-0.1}"
META_POLL_SECONDS="${META_POLL_SECONDS:-0.5}"
VOTER_SECONDS="${VOTER_SECONDS:-0.5}"
HEAD_START_SECONDS="${HEAD_START_SECONDS:-0.1}"
TOPIC_UUID="aaaaaaaa-0000-0000-0000-0000000000b1"
RANGE_UUID="aaaaaaaa-0000-0000-0000-0000000000c1"
OUT=/out

now_us() { local t="$EPOCHREALTIME"; echo "${t/./}"; }
note() { echo "$(now_us) $*" >> "$OUT/driver.log"; }

# The admin configs, one per metadata voter, written by failover.py. The voters
# are asked in parallel and the first answer is taken, each request bounded by
# VOTER_SECONDS (metadata_probe.py's bound on a broker), so a voter that is
# dead or cut off costs nothing while another answers. The observers ask the
# voter that answered last a moment before the others, so a steady cluster is
# not asked three times over for every reading; the producer, which asks only
# when an attempt has ended, asks all of them at once.
#
# An answer with a lower epoch than one already seen is a voter that lags: it is
# passed over, so a lookup never goes back to a leader known to be replaced.
#
# Parsed with bash alone: the runtime image has perl-base, without JSON::PP.
# `lease` is a flat object, so its fields are read from inside its braces.
ask_voter() { # <lease|status> <voter>: "<voter> <who> <epoch>", or nothing
  local json fields who epoch
  local -a query=(range-lease --topic-uuid "$TOPIC_UUID" --range-uuid "$RANGE_UUID")
  [[ "$1" == status ]] && query=(status)
  json="$(timeout "$VOTER_SECONDS" vtopctl --json meta "${query[@]}" --config "$OUT/admin-$2.yaml" 2>/dev/null)" ||
    return 1
  json="${json//[$'\n\t ']/}"
  if [[ "$1" == status ]]; then
    [[ "$json" =~ \"current_leader\":([0-9]+) ]] || return 1
    who="${BASH_REMATCH[1]}"
    [[ "$json" =~ \"current_term\":([0-9]+) ]] || return 1
  else
    [[ "$json" =~ \"lease\":\{([^}]*)\} ]] || return 1
    fields="${BASH_REMATCH[1]}"
    [[ "$fields" =~ \"holder_node_uuid\":\"([0-9a-f-]+)\" ]] || return 1
    who="${BASH_REMATCH[1]}"
    [[ "$fields" =~ \"fencing_epoch\":([0-9]+) ]] || return 1
  fi
  epoch="${BASH_REMATCH[1]}"
  echo "$2 $who $epoch"
}

first_answer() { # <lease|status> <caller> <head start of the last voter that answered, seconds>
  local voter who epoch first seen
  first="$(cat "$OUT/voter.$2" 2>/dev/null || echo 1)"
  seen="$(cat "$OUT/epoch.$2" 2>/dev/null || echo 0)"
  while read -r voter who epoch; do
    [[ "$epoch" -ge "$seen" ]] || continue
    kill "$!" 2>/dev/null
    echo "$voter" > "$OUT/voter.$2"
    echo "$epoch" > "$OUT/epoch.$2"
    echo "$who $epoch"
    return 0
  done < <(
    ask_voter "$1" "$first" &
    [[ "$3" == 0 ]] || sleep "$3"
    ask_voter "$1" $((first % 3 + 1)) &
    ask_voter "$1" $(((first + 1) % 3 + 1)) &
    wait
  )
  return 1
}

observe() { # <lease|status> <log> <seconds between readings>
  local last="" current
  while [[ ! -e "$OUT/done" ]]; do
    if current="$(first_answer "$1" "$1-observer" "$HEAD_START_SECONDS")"; then
      if [[ "$current" != "$last" ]]; then
        echo "$(now_us) $current" >> "$OUT/$2"
        last="$current"
      fi
    else
      # Written once per reading, and the next good reading is written again:
      # the last line is what is known now.
      echo "$(now_us) unreadable" >> "$OUT/$2"
      last=""
    fi
    sleep "$3"
  done
}

client_config() { # <epoch>
  local path="$OUT/client-$1.yaml"
  cat > "$path" <<EOF
cluster_id: 11111111-2222-3333-4444-555555555555
principal_id: aaaaaaaa-0000-0000-0000-0000000000ce
producer_id: aaaaaaaa-0000-0000-0000-0000000000ce
producer_epoch: 1
fencing_epoch: $1
range: { topic: "bench", topic_epoch: 1, range_id: $RANGE_UUID, range_generation: 0 }
server_name: "localhost"
tls: { ca: /etc/vtop/tls/ca.pem, cert: /etc/vtop/tls/client.pem, key: /etc/vtop/tls/client-key.pem }
EOF
  echo "$path"
}

observe lease lease.log "$LEASE_POLL_SECONDS" &
LEASE_OBSERVER=$!
observe status meta.log "$META_POLL_SECONDS" &
META_OBSERVER=$!

acked=0
attempt=0
note "start total=$TOTAL rate=$RATE batch=$BATCH request_timeout_ms=$REQUEST_TIMEOUT_MS"
while [[ "$acked" -lt "$TOTAL" ]]; do
  attempt=$((attempt + 1))
  if ! lease="$(first_answer lease producer 0)"; then
    note "attempt=$attempt lease_unreadable"
    sleep "$BACKOFF_SECONDS"
    continue
  fi
  read -r holder epoch <<<"$lease"
  # The node uuids end in a1..a3 and the containers are vtop-1..3.
  node="${holder: -1}"
  config="$(client_config "$epoch")"
  note "attempt=$attempt produce holder=$holder epoch=$epoch addr=vtop-$node:9400 first=$acked"
  # Bounded with the shell's own TCP connect, closed again at once.
  timeout "$CONNECT_SECONDS" bash -c "exec 3<>/dev/tcp/vtop-$node/9400" 2> "$OUT/connect.err"
  code=$?
  if [[ "$code" -ne 0 ]]; then
    reason="$(tail -c 300 "$OUT/connect.err" | tr '\n' ' ')"
    [[ "$code" -eq 124 ]] && reason="connection setup timed out after $CONNECT_SECONDS s"
    note "attempt=$attempt exit=$code acked=$acked reason=$reason"
    sleep "$BACKOFF_SECONDS"
    continue
  fi
  vtop-node produce --client-config "$config" --addr "vtop-$node:9400" \
    --records "$((TOTAL - acked))" --first-sequence "$acked" --batch "$BATCH" \
    --value-bytes "$VALUE_BYTES" --durability quorum --acked-file "$OUT/acked" \
    --rate "$RATE" --rate-anchor-unix-micros "$ANCHOR_US" --ack-log "$OUT/acks.log" \
    --request-timeout-ms "$REQUEST_TIMEOUT_MS" > "$OUT/produce.out" 2> "$OUT/produce.err"
  code=$?
  acked="$(cat "$OUT/acked" 2>/dev/null || echo "$acked")"
  reason="$(tail -c 300 "$OUT/produce.err" | tr '\n' ' ')"
  note "attempt=$attempt exit=$code acked=$acked reason=$reason"
  if [[ "$code" -ne 0 ]]; then
    sleep "$BACKOFF_SECONDS"
  fi
done
note "done acked=$acked attempts=$attempt"
touch "$OUT/done"
wait "$LEASE_OBSERVER" "$META_OBSERVER"
