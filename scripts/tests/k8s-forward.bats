#!/usr/bin/env bats
# Tests for scripts/k8s-forward.sh, the port-forward helpers of
# scripts/k8s-smoke.sh (#786).
#
# The helm job used to fail with curl exit 7 when `kubectl port-forward` was
# not listening yet after a fixed 4 s sleep. These tests drive the helpers
# against a fake kubectl that listens late, exits once before listening, or
# never listens, and check that a forward is only returned once its port
# accepts, that one which exited is started again, and that one which never
# listens fails within the bound with the pod, the port and kubectl's own
# output in the message.

setup() {
    WORK="$(mktemp -d)"
    FAKE_STATE="$WORK/fake"
    mkdir -p "$WORK/bin" "$FAKE_STATE"
    export FAKE_STATE
    # A fake kubectl: `kubectl -n <ns> port-forward pod/<pod> <local>:<remote>`.
    # FAKE_MODE says how it behaves; every start is counted.
    cat >"$WORK/bin/kubectl" <<'EOF'
#!/usr/bin/env bash
# Close bats' fd 3, or bats waits for this process to exit.
exec 3>&-
echo start >>"$FAKE_STATE/starts"
local_port="${5%%:*}"
case "${FAKE_MODE:-late}" in
  late)
    sleep "${FAKE_DELAY:-0}"
    echo "Forwarding from 127.0.0.1:${local_port} -> ${5##*:}"
    exec nc -lk -p "$local_port" -e true
    ;;
  die-once)
    if [ "$(wc -l <"$FAKE_STATE/starts")" -eq 1 ]; then
      echo "error: unable to forward port because pod is not running. Current status=Pending"
      exit 1
    fi
    exec nc -lk -p "$local_port" -e true
    ;;
  never)
    echo "error: unable to listen on port ${local_port}: address already in use"
    exec sleep 600
    ;;
esac
EOF
    chmod +x "$WORK/bin/kubectl"
    PATH="$WORK/bin:$PATH"
    FORWARDS=""
    PORT=$((20000 + RANDOM % 20000))
    # shellcheck source=scripts/k8s-forward.sh
    . "${BATS_TEST_DIRNAME}/../k8s-forward.sh"
}

teardown() {
    for pid in ${FORWARDS:-}; do
        kill "$pid" 2>/dev/null || true
    done
    rm -rf "$WORK"
}

# Runs a helper in THIS shell, not bats' `run` subshell, so the pids it adds
# to FORWARDS reach teardown. Sets status and output as `run` does.
call() {
    status=0
    "$@" 2>"$WORK/stderr" || status=$?
    output="$(cat "$WORK/stderr")"
}

starts() {
    wc -l <"$FAKE_STATE/starts" | tr -d ' '
}

@test "a forward that starts listening after the old fixed 4 s is waited for" {
    export FAKE_MODE=late FAKE_DELAY=6
    FORWARD_WAIT_SECONDS=30
    begin=$SECONDS
    call forward_open vtop-smoke vtop-0 "$PORT" 9500
    [ "$status" -eq 0 ]
    # It returned only once the port accepted, and no earlier than the
    # forward began listening.
    forward_port_open "$PORT"
    [ $((SECONDS - begin)) -ge 6 ]
}

@test "a forward whose kubectl exited is started again on the same port" {
    export FAKE_MODE=die-once
    FORWARD_WAIT_SECONDS=30
    call forward_open vtop-smoke vtop-0 "$PORT" 9500
    [ "$status" -eq 0 ]
    [ "$(starts)" -eq 2 ]
    forward_port_open "$PORT"
}

@test "a forward that never listens fails within the bound, naming the pod, the port and kubectl's output" {
    export FAKE_MODE=never
    FORWARD_WAIT_SECONDS=3
    begin=$SECONDS
    call forward_open vtop-smoke vtop-1 "$PORT" 9500
    [ "$status" -eq 1 ]
    [ $((SECONDS - begin)) -lt 10 ]
    [[ "$output" == *"pod/vtop-1 port 9500 in namespace vtop-smoke"* ]]
    [[ "$output" == *"localhost:$PORT"* ]]
    [[ "$output" == *"address already in use"* ]]
    [[ "$output" == *"was stopped"* ]]
}

@test "a supervised forward that never listens warns and lets the caller's retries decide" {
    export FAKE_MODE=never
    FORWARD_WAIT_SECONDS=2
    call forward_supervised_open vtop-smoke-replicated vtop-meta-0 "$PORT" 9200
    [ "$status" -eq 0 ]
    [[ "$output" == *"pod/vtop-meta-0 port 9200"* ]]
    [[ "$output" == *"continuing"* ]]
}

@test "a supervised forward that listens late is waited for" {
    export FAKE_MODE=late FAKE_DELAY=5
    FORWARD_WAIT_SECONDS=30
    call forward_supervised_open vtop-smoke-replicated vtop-meta-0 "$PORT" 9200
    [ "$status" -eq 0 ]
    forward_port_open "$PORT"
}

# Review of #789: the replicated `meta init` loop counted attempts, and each
# attempt used to cost a fixed 4 s settle. With the settle replaced by the
# readiness wait, an init that fails at once burned all its attempts in well
# under a minute instead of the six the loop's comment budgets for a cold
# kind install. `retry_for` bounds the loop by elapsed time instead.

# Fails until it has been called $1 times, counting calls in $WORK/tries.
fail_until() {
    echo try >>"$WORK/tries"
    [ "$(wc -l <"$WORK/tries")" -ge "$1" ]
}

tries() {
    wc -l <"$WORK/tries" | tr -d ' '
}

@test "an attempt that fails at once is retried for the whole window, not a count" {
    begin=$SECONDS
    call retry_for 4 1 false
    [ "$status" -eq 1 ]
    [ $((SECONDS - begin)) -ge 4 ]
    [ $((SECONDS - begin)) -lt 10 ]
}

@test "retry_for pauses after a failed attempt and stops at the first success" {
    begin=$SECONDS
    call retry_for 30 1 fail_until 3
    [ "$status" -eq 0 ]
    [ "$(tries)" -eq 3 ]
    # Two pauses of one second: not a busy loop, and no wait after success.
    [ $((SECONDS - begin)) -ge 2 ]
    [ $((SECONDS - begin)) -lt 10 ]
}

# The first quorum produce of the replicated shapes was a single attempt, made
# as soon as metadata named a holder. The holder leads one poll interval later,
# so the job failed with "the range is not actually replicated" about a range
# that was about to serve (#727). `produce_until_served` waits that out, and
# nothing else. The client's words below are vtop-node's own.
CLOSED="error: tls 127.0.0.1:19705: tls handshake eof (the peer closed the handshake unanswered, as a plaintext plane does to a TLS client; if that plane is plaintext, dial it with \`transport: plaintext\`)"
NO_QUORUM="error: produce rejected: Overloaded quorum not reached: 0 follower ack(s), need majority of 3"
NO_REPLICAS="error: produce rejected: InvalidRequest Quorum durability requires a configured replica set"

# A client that says $2 until it has been called $1 times.
client_until() {
    fail_until "$1" && { echo "produce_done acked_total=60"; return 0; } >"$WORK/client.log"
    echo "$2" >"$WORK/client.log"
    return 1
}

@test "a produce the new holder is not serving yet is tried again until it lands" {
    call produce_until_served 30 1 "$WORK/client.log" client_until 3 "$CLOSED"
    [ "$status" -eq 0 ]
    [ "$(tries)" -eq 3 ]
}

@test "a produce that found too few followers is tried again until it lands" {
    call produce_until_served 30 1 "$WORK/client.log" client_until 2 "$NO_QUORUM"
    [ "$status" -eq 0 ]
    [ "$(tries)" -eq 2 ]
}

@test "a range that never replicates still fails, within the limit, with the client's words" {
    begin=$SECONDS
    call produce_until_served 3 1 "$WORK/client.log" client_until 1000 "$NO_QUORUM"
    [ "$status" -eq 1 ]
    [ $((SECONDS - begin)) -ge 3 ]
    [ $((SECONDS - begin)) -lt 10 ]
    [[ "$output" == *"did not serve within 3s"* ]]
    [[ "$output" == *"$NO_QUORUM"* ]]
}

@test "a refusal of any other kind fails at once, with the client's words" {
    call produce_until_served 30 1 "$WORK/client.log" client_until 1000 "$NO_REPLICAS"
    [ "$status" -eq 1 ]
    [ "$(tries)" -eq 1 ]
    [[ "$output" == *"was not tried again"* ]]
    [[ "$output" == *"$NO_REPLICAS"* ]]
}

@test "an attempt that never reached the client is not judged by an earlier answer" {
    echo "$CLOSED" >"$WORK/client.log"
    call produce_until_served 30 1 "$WORK/client.log" fail_until 1000
    [ "$status" -eq 1 ]
    [ "$(tries)" -eq 1 ]
}

# vtop-node's produce in batches of 10, against a broker whose quorum is lost
# once, at sequence 20. The broker answers a batch it already holds with the
# range's present end; the client takes its first answer as it comes and
# refuses every later one that does not advance by one batch.
batch_client() {
    local first=0 records=0 acked="" end next expected=""
    while [ $# -gt 0 ]; do
        case "$1" in
            --first-sequence) first="$2" ;;
            --records) records="$2" ;;
            --acked-file) acked="$2" ;;
        esac
        shift 2
    done
    echo "$first" >>"$WORK/firsts"
    for ((next = first; next < first + records; next += 10)); do
        end="$(cat "$WORK/range-end" 2>/dev/null || echo 0)"
        if [ "$next" -eq 20 ] && [ ! -e "$WORK/lost" ]; then
            touch "$WORK/lost"
            echo "$NO_QUORUM" >"$WORK/client.log"
            return 1
        fi
        [ "$next" -lt "$end" ] || end=$((next + 10))
        echo "$end" >"$WORK/range-end"
        if [ -n "$expected" ] && [ "$end" -ne "$expected" ]; then
            echo "error: committed_next_offset $end after acking 10 records; expected $expected" >"$WORK/client.log"
            return 1
        fi
        expected=$((end + 10))
        [ -z "$acked" ] || echo "$((next + 10))" >"$acked"
    done
    echo "produce_done acked_total=$next" >"$WORK/client.log"
}

@test "a produce that loses its quorum half way goes on from the last acknowledged record" {
    call produce_until_served 30 1 "$WORK/client.log" produce_rest 60 "$WORK/acked" batch_client
    [ "$status" -eq 0 ]
    [ "$(tr '\n' ' ' <"$WORK/firsts")" = "0 20 " ]
    [ "$(cat "$WORK/range-end")" -eq 60 ]
    [ "$(cat "$WORK/acked")" -eq 60 ]
}

@test "a produce with every record acknowledged sends nothing more" {
    echo 60 >"$WORK/acked"
    call produce_rest 60 "$WORK/acked" batch_client
    [ "$status" -eq 0 ]
    [ ! -e "$WORK/firsts" ]
}
