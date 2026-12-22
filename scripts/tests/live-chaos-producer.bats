#!/usr/bin/env bats
# Tests for the producer waits in scripts/live-chaos/lib.sh: await_acked_floor
# on a producer that has died, and the retrying producer's bounds.
#
# Campaign run 51064947282: the produce client exits at the first retryable
# refusal, and the scenario then waited 30 s for a floor nobody was left to
# raise. These tests drive the waits against a fake `vtop-node produce` whose
# invocations are scripted, one line each in $WORK/plan (the last repeats):
#
#   ack <n>          acknowledge up to sequence n and finish (exit 0)
#   refuse <n> <why> acknowledge up to n, then "produce rejected: <why>"
#   wait <n> <why>   the same, but refuse only once $WORK/go exists
#   lose <n>         acknowledge up to n, then lose the server (exit 3)
#   die <n>          acknowledge up to n, then die without a word (SIGKILL)
#   hang <n>         acknowledge up to n, then wait for an answer forever

setup() {
    WORK="$(mktemp -d)"
    export WORK
    mkdir "$WORK/logs"
    cat >"$WORK/vtop-node" <<'NODE'
#!/usr/bin/env bash
echo "$*" >>"$WORK/calls"
shift # produce
while [[ $# -gt 0 ]]; do
    case "$1" in
        --acked-file) acked="$2" ;;
        --ack-log) acks="$2" ;;
        --first-sequence) first="$2" ;;
    esac
    shift 2
done
read -r what upto why <"$WORK/plan"
if [[ "$(wc -l <"$WORK/plan")" -gt 1 ]]; then
    tail -n +2 "$WORK/plan" >"$WORK/plan.next" && mv "$WORK/plan.next" "$WORK/plan"
fi
echo "$first" >"$acked"
[[ -z "$acks" ]] || touch "$acks"
if [[ "$upto" -gt "$first" ]]; then
    [[ -z "$acks" ]] || echo "$(($(cat "$WORK/now") * 1000)) $upto 900" >>"$acks"
    echo "$upto" >"$acked"
fi
case "$what" in
    ack) echo "produce_done acked_total=$upto" ;;
    refuse | wait)
        until [[ "$what" == refuse || -e "$WORK/go" ]]; do sleep 0.05; done
        echo "error: produce rejected: $why" >&2
        exit 1
        ;;
    lose) echo "produce interrupted: server closed the session" >&2; exit 3 ;;
    die) kill -9 $$ ;;
    hang) exec sleep 60 ;;
esac
NODE
    chmod +x "$WORK/vtop-node"
    echo 1000000 >"$WORK/now"
    # A leader to be alive or dead: any process of ours.
    sleep 60 3>&- &
    LEADER=$!
    export LEADER
}

teardown() {
    kill -9 "$LEADER" 2>/dev/null || true
    rm -rf "$WORK"
}

plan() { printf '%s\n' "$@" >"$WORK/plan"; }

# Run <script> with lib.sh sourced over the fake client. The clock is the
# file $WORK/now, in milliseconds.
with_lib() {
    run bash -c '
        SCENARIO=producer-test
        export CHAOS_VTOP_NODE="$WORK/vtop-node" CHAOS_PROGRESS_TIMEOUT_SECONDS="${WAIT_SECONDS:-20}"
        source "$1/scripts/live-chaos/lib.sh"
        trap - EXIT
        WORKDIR="$WORK"
        PRODUCE_RETRY_SPACING_MS="${SPACING:-200}"
        wall_ms() { cat "$WORK/now"; }
        start_healthy() { start_retrying_producer produce "$LEADER" "$WORK/acked" 100 --batch 20; }
        start() { replica_out produce; start_healthy; }
        floor() { await_acked_floor "$WORK/acked" "$1" "$RETRYING_PRODUCER_PID" "$WORK/logs/produce.log"; }
        eval "$2"
    ' _ "$BATS_TEST_DIRNAME/../.." "$1"
}

OVERLOADED="Overloaded quorum not reached: 0 follower ack(s), need majority of 3"
QUORUM_REFUSED="error: produce rejected: $OVERLOADED"

@test "a refused batch is sent again from the acknowledged floor, once" {
    plan "refuse 40 $OVERLOADED" "ack 100"
    with_lib 'start; floor 100; wait "$RETRYING_PRODUCER_PID"; stop_retrying_producer produce 1000000; echo "$PRODUCER_SUMMARY"'
    [ "$status" -eq 0 ]
    [[ "$output" == *"retry 1 from the acknowledged floor 40, after: error: produce rejected: Overloaded"* ]]
    [[ "$output" == *"produce_retries=1 longest_ack_gap_ms=0"* ]]
    [ "$(wc -l <"$WORK/calls")" -eq 2 ]
    [[ "$(sed -n 1p "$WORK/calls")" == *"--batch 20 --records 100 --first-sequence 0 "* ]]
    [[ "$(sed -n 2p "$WORK/calls")" == *"--batch 20 --records 60 --first-sequence 40 "* ]]
}

@test "a range that stays refused ends the stream after three retries, and the wait with it" {
    plan "refuse 40 $OVERLOADED"
    with_lib 'start; floor 100'
    [ "$status" -eq 1 ]
    [ "$(wc -l <"$WORK/calls")" -eq 4 ]
    [[ "$output" == *"the producer exited (status 4) with the acknowledged floor 40, below 100: produce_gave_up at floor 40 after 3 retries"* ]]
    [[ "$output" == *"last refusal: error: produce rejected: Overloaded quorum not reached"* ]]
}

@test "a retry waits until 2.2 s after the last acknowledgement, however fast the refusal was" {
    grep -q "^PRODUCE_RETRY_SPACING_MS=2200$" "$BATS_TEST_DIRNAME/../../scripts/live-chaos/lib.sh"
    # sleep() writes down what it was asked for. The clock stands still, and
    # then moves on with every look at it: the stream starts at the first, the
    # attempt at the second, the acknowledgement comes before the third.
    plan "refuse 40 $OVERLOADED" "ack 100"
    SPACING=2200 with_lib 'sleep() { echo "$1" >>"$WORK/slept"; }; start; wait "$RETRYING_PRODUCER_PID"'
    [ "$(cat "$WORK/slept")" = "2.200" ]
    for step in "1900 0.300" "2100 0.200"; do
        rm "$WORK/slept"
        export STEP="${step% *}"
        plan "refuse 40 $OVERLOADED" "ack 100"
        SPACING=2200 with_lib 'sleep() { echo "$1" >>"$WORK/slept"; }
            wall_ms() { local n; n="$(cat "$WORK/now")"; echo $((n + STEP)) >"$WORK/now"; echo "$n"; }
            start; wait "$RETRYING_PRODUCER_PID"'
        [ "$(cat "$WORK/slept")" = "${step#* }" ]
    done
}

@test "stopping the stream does not wait for the pause before a retry" {
    plan "refuse 40 $OVERLOADED"
    SPACING=30000 with_lib 'start; floor 40
        until [[ "$(cat "$WORK/produce.retries")" == 1 ]]; do sleep 0.05; done; sleep 0.3
        SECONDS=0; stop_retrying_producer produce 1000000; echo "stopped after $SECONDS s"'
    [ "$status" -eq 0 ]
    [[ "$output" == *"stopped after "[01]" s"* ]]
}

@test "too long without an acknowledgement ends the stream before the retries do" {
    # Every look at the clock finds it 11 s further on.
    plan "refuse 0 $OVERLOADED"
    with_lib 'wall_ms() { local n; n="$(cat "$WORK/now")"; echo $((n + 11000)) >"$WORK/now"; echo "$n"; }; start; floor 100'
    [ "$status" -eq 1 ]
    [ "$(wc -l <"$WORK/calls")" -eq 1 ]
    [[ "$output" == *"after 0 retries (at most 3) and up to 22000 ms without an acknowledgement (at most 10000)"* ]]
}

@test "while every replica is up a refusal ends the stream" {
    plan "refuse 40 $OVERLOADED" "ack 100"
    with_lib 'start_healthy; floor 100'
    [ "$status" -eq 1 ]
    [ "$(wc -l <"$WORK/calls")" -eq 1 ]
    [[ "$output" == *"(status 1) with the acknowledged floor 40, below 100: produce_not_retried: every replica is up; refusal: $QUORUM_REFUSED"* ]]
}

@test "a refusal after the scenario said a replica is out is retried in the same stream" {
    plan "wait 40 $OVERLOADED" "ack 100"
    with_lib 'start_healthy; floor 40; replica_out produce; touch "$WORK/go"; floor 100
        wait "$RETRYING_PRODUCER_PID"; stop_retrying_producer produce 1000000; echo "$PRODUCER_SUMMARY"'
    [ "$status" -eq 0 ]
    [ "$(wc -l <"$WORK/calls")" -eq 2 ]
    [[ "$output" == *"produce_retries=1 "* ]]
}

@test "another stream's missing replica allows this one nothing" {
    plan "refuse 40 $OVERLOADED" "ack 100"
    with_lib 'replica_out other; start_healthy; floor 100'
    [ "$status" -eq 1 ]
    [[ "$output" == *"every replica is up"* ]]
}

@test "a refusal other than the missing quorum is not sent again, whatever its code" {
    for why in "Fenced the lease moved" "Storage fsync failed" "SequenceConflict expected 40" \
        "Overloaded broker request capacity is exhausted" \
        "Overloaded session byte window is exhausted; send WindowUpdate" \
        "Overloaded promotion boundary not yet proven: this epoch's marker awaits a quorum; retry"; do
        rm -f "$WORK/calls"
        plan "refuse 40 $why"
        with_lib 'start; floor 100'
        [ "$status" -eq 1 ]
        [ "$(wc -l <"$WORK/calls")" -eq 1 ]
        [[ "$output" == *"(status 1)"*"below 100: error: produce rejected: $why"* ]]
    done
}

@test "a lost connection is not sent again, nor a client that died" {
    plan "lose 40"
    with_lib 'start; floor 100'
    [ "$status" -eq 1 ]
    [[ "$output" == *"(status 3)"*"produce interrupted: server closed the session"* ]]
    [ "$(wc -l <"$WORK/calls")" -eq 1 ]
    # The last line is then the retry's own, which names the refusal before.
    rm -f "$WORK/calls"
    plan "refuse 40 $OVERLOADED" "die 40"
    with_lib 'start; floor 100'
    [ "$status" -eq 1 ]
    [[ "$output" == *"(status 137)"* ]]
    [ "$(wc -l <"$WORK/calls")" -eq 2 ]
}

@test "nothing is sent again to a leader that is gone" {
    kill -9 "$LEADER"
    wait "$LEADER" 2>/dev/null || true
    plan "refuse 40 $OVERLOADED"
    with_lib 'start; floor 100'
    [ "$status" -eq 1 ]
    [ "$(wc -l <"$WORK/calls")" -eq 1 ]
    [[ "$output" == *"produce_not_retried: the leader (pid $LEADER) is gone; last refusal: error: produce rejected: Overloaded"* ]]
}

@test "an acknowledged floor that cannot be read is not taken for zero" {
    plan "refuse 40 $OVERLOADED"
    with_lib 'cat() { if [[ "$1" == "$WORK/acked" ]]; then return 1; fi; command cat "$@"; }
        start; wait "$RETRYING_PRODUCER_PID" || echo "status $?"; tail -n 1 "$WORK/logs/produce.log"'
    [[ "$output" == *"status 4"*"produce_gave_up: cannot read where to resume"* ]]
    [ "$(wc -l <"$WORK/calls")" -eq 1 ]
}

@test "stopping the stream leaves no client behind and touches nothing else" {
    plan "hang 40"
    with_lib 'sleep 30 & other=$!
        start; floor 40; stop_retrying_producer produce 1000500; echo "$PRODUCER_SUMMARY"
        for pid in $(cat "$WORKDIR/pids"); do ! kill -0 "$pid" 2>/dev/null || echo "left $pid"; done
        kill -0 "$other" && echo "other alive"; kill "$other"'
    [ "$status" -eq 0 ]
    [[ "$output" == *"produce_retries=0 longest_ack_gap_ms=500"* ]]
    [[ "$output" == *"other alive"* ]]
    [[ "$output" != *"left "* ]]
}

@test "a silence longer than the bound fails the stream even when nothing was refused" {
    plan "hang 40"
    with_lib 'start; floor 40; stop_retrying_producer produce 1010001'
    [ "$status" -eq 1 ]
    [[ "$output" == *"no batch was acknowledged for 10001 ms, over the 10000 ms"* ]]
}

@test "a stream that ran into its bounds after the floor was reached still fails" {
    plan "refuse 40 $OVERLOADED"
    with_lib 'start; floor 40; wait "$RETRYING_PRODUCER_PID" || true; stop_retrying_producer produce 1000000'
    [ "$status" -eq 1 ]
    [[ "$output" == *"the producer ran into its bounds: produce_gave_up at floor 40 after 3 retries"* ]]
}

@test "a refusal after the last look at the floor still fails the stop" {
    plan "refuse 40 Fenced the lease moved"
    with_lib 'start; floor 40; wait "$RETRYING_PRODUCER_PID" || true; stop_retrying_producer produce 1000000'
    [ "$status" -eq 1 ]
    [[ "$output" == *"a refusal had ended the producer (status 1): error: produce rejected: Fenced the lease moved"* ]]
    plan "refuse 40 $OVERLOADED"
    rm "$WORK/produce.replica-out"
    with_lib 'start_healthy; floor 40; wait "$RETRYING_PRODUCER_PID" || true; stop_retrying_producer produce 1000000'
    [ "$status" -eq 1 ]
    [[ "$output" == *"a refusal had ended the producer (status 1): produce_not_retried: every replica is up"* ]]
}

@test "a stream the leader's death ended passes the stop" {
    for how in "lose 40" "refuse 40 $OVERLOADED"; do
        plan "$how"
        with_lib 'kill() { if [[ "$1 $2" == "-0 $LEADER" ]]; then return 1; fi; builtin kill "$@"; }
            start; floor 40; wait "$RETRYING_PRODUCER_PID" || true; stop_retrying_producer produce 1000000; echo "$PRODUCER_SUMMARY"'
        [ "$status" -eq 0 ]
        [[ "$output" == *"produce_retries=0 longest_ack_gap_ms=0"* ]]
    done
}

@test "a retry count that is gone fails the stop by name" {
    plan "hang 40"
    with_lib 'start; floor 40; rm "$WORK/produce.retries"; stop_retrying_producer produce 1000000'
    [ "$status" -eq 1 ]
    [[ "$output" == *"no retry count at $WORK/produce.retries"* ]]
}

@test "the longest gap counts the start, every pair and the open end" {
    printf '1000100000 20 9\n1000400000 40 9\n1000450000 60 9\n' >"$WORK/acks"
    with_lib 'longest_ack_gap_ms "$WORK/acks" 1000000 1000500
        longest_ack_gap_ms "$WORK/acks" 999000 1000500
        longest_ack_gap_ms "$WORK/acks" 1000000 1003000
        longest_ack_gap_ms "$WORK/none" 1000000 1003000 || echo "no log"'
    [ "$status" -eq 0 ]
    [ "$output" = $'300\n1100\n2550\nno log' ]
}

@test "await_acked_floor accepts a floor the producer reached just before it exited" {
    plan "ack 100"
    with_lib 'start; wait "$RETRYING_PRODUCER_PID"; floor 100; echo reached'
    [ "$status" -eq 0 ]
    [ "$output" = "reached" ]
}

@test "await_acked_floor without a producer waits for its deadline, as before" {
    echo 40 >"$WORK/acked"
    WAIT_SECONDS=1 with_lib 'await_acked_floor "$WORK/acked" 100'
    [ "$status" -eq 1 ]
    [[ "$output" == *"acknowledged floor 40 never reached 100 within 1s"* ]]
    rm "$WORK/acked"
    WAIT_SECONDS=1 with_lib 'await_acked_floor "$WORK/acked" 100'
    [ "$status" -eq 1 ]
    [[ "$output" == *"acknowledged floor unreadable ($WORK/acked) never reached 100 within 1s"* ]]
}
