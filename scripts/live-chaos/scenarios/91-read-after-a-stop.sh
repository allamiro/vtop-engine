#!/usr/bin/env bash
# A leader is stopped (SIGSTOP) for longer than its lease with a Fetch and a
# Produce in its sockets. Another node takes the range and is written to. When
# the old one runs again it must answer neither. ROUNDS leaders in turn.
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/../lib.sh"
export CHAOS_SEGMENT_FORMAT=v2
require_binaries
KCAT="$(command -v kcat || command -v kafkacat)"
init_workdir
bring_up_kafka_candidates
put() { for i in 1 2 3 4 5; do echo "$1-$i"; done | "$KCAT" -P -b "$KAFKA_BOOTSTRAP" -t "$TOPIC" -p 0 -X acks=all; }
put start
SERVED=0
for round in $(seq 1 "${ROUNDS:-5}"); do
  old="$WINNER"; port="$(candidate_kafka_port "$old")"; q="$WORKDIR/round-$round"
  pause_pid "${CAND_PIDS[$old]}"
  python3 "$SCRIPT_DIR/kafka_raw_fetch.py" "$port" "$TOPIC" 90 > "$q.fetch" 2> "$q.fetch.err" & f=$!
  kafka_raw_produce "$port" "stale" "round-$round" 90 --say-sent > "$q.produce" 2> "$q.produce.err" & p=$!
  until grep -qx sent "$q.fetch.err" && grep -qx sent "$q.produce.err"; do sleep 0.1; done
  read -r HOLDER EPOCH <<<"$(await_lease_holder_changed "$(lease_readers_without "$old")" "$HOLDER" 60)"
  WINNER="$(candidate_by_uuid "$HOLDER")"
  await_metric_equals "$(data_metrics_addr "$((WINNER + 10))")" vtop_kafka_gateway_serving 1 "the new leader serves"
  for i in 1 2 3; do kafka_raw_produce "$(candidate_kafka_port "$WINNER")" "new" "round-$round-$i" 30; done
  resume_pid "${CAND_PIDS[$old]}"
  wait "$f" "$p" || true
  log "round $round: candidate $old, stopped while candidate $WINNER took over at epoch $EPOCH, answered fetch=[$(cat "$q.fetch")] produce=[$(cat "$q.produce")]"
  grep -q '^served' "$q.fetch" && SERVED=$((SERVED + 1))
  ! grep -q '^acknowledged' "$q.produce" || fail "a deposed leader acknowledged a produce"
  await_log_line "$(candidate_log "$old")" "data_node_role_changed role=follower" "it follows again"
  sleep 3
done
log "RESULT fetches answered with records by a leader that was stopped past its lease: $SERVED of ${ROUNDS:-5}"
[[ -n "${ONLY_COUNT:-}" || "$SERVED" -eq 0 ]] || fail "a stopped leader served a read"
log "PASS"
