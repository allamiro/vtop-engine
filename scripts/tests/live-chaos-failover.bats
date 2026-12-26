#!/usr/bin/env bats
# Tests for await_failover_leader in scripts/live-chaos/lib.sh.
#
# The failover scenarios took the first candidate that got the lease for the
# next leader. A candidate that holds fewer records than another refuses to
# lead and lets the lease run out, and the other one leads at the epoch after
# it; the scenario then waited for the wrong node. The log lines here are the
# ones three candidates wrote in such a failover (scenario 31, candidate 2
# killed at epoch 1); the lease is a scripted answer per read, the last one
# repeating.

RANGE=aaaaaaaa-0000-0000-0000-0000000000c1

setup() {
    WORK="$(mktemp -d)"
    export WORK
    mkdir "$WORK/logs"
    touch "$WORK/logs/data-candidate-1.log" "$WORK/logs/data-candidate-2.log" \
        "$WORK/logs/data-candidate-3.log"
    # What a test does not change: the limits of a run that must not need them.
    export CHAOS_LEASE_DURATION_MS=6000 CHAOS_ELECTION_TIMEOUT_SECONDS=30 \
        CHAOS_PROGRESS_TIMEOUT_SECONDS=30
}

teardown() {
    rm -rf "$WORK"
}

# lease <"candidate epoch">... — what each read of the lease says; "none" is a
# read that no metadata node answers.
lease() {
    printf '%s\n' "$@" >"$WORK/lease"
}

says() { # <candidate> <line>
    printf '%s\n' "$2" >>"$WORK/logs/data-candidate-$1.log"
}

leads() { # <candidate> <epoch>
    says "$1" "2026-12-26T09:43:01.673843Z  INFO vtop_node::kafka_candidate: kafka gateway for range $RANGE is now serving at epoch $2, advertised as 127.0.0.1:9426; clients that asked another member are redirected here by metadata range=$RANGE epoch=$2 advertised=127.0.0.1:9426"
    says "$1" "data_node_role_changed role=leader node=aaaaaaaa-0000-0000-0000-0000000000a$1 epoch=$2"
}

no_quorum_yet() { # <candidate> <epoch>
    says "$1" "2026-12-26T09:42:54.789280Z  WARN vtop_node::lease_agent: refusing promotion: too few replicas could confirm the committed boundary range=$RANGE fencing_epoch=$2 reason=\"quorum_unavailable\" without_records=[] answered=1 required=2 unproven=0 candidate_unproven=false"
}

is_behind() { # <candidate> <epoch>
    says "$1" "2026-12-26T09:42:55.298704Z  WARN vtop_node::lease_agent: refusing promotion: fewer than a majority of the fenced replicas are at or below this node's offset (Raft §5.4.1); letting the lease lapse so the more complete replica can win the range range=$RANGE fencing_epoch=$2 candidate_offset=603 votes=1 required=2 most_complete_node=aaaaaaaa-0000-0000-0000-0000000000a1 most_complete_offset=604"
    says "$1" "2026-12-26T09:42:55.305028Z  INFO vtop_node::lease_agent: promotion outcome recorded against the epoch's transition range=$RANGE fencing_epoch=$2 attempt=1"
}

# Candidate 2, which led at epoch 1, is gone: who leads?
run_wait() {
    run bash -c '
        SCENARIO=failover-test
        source "$1/scripts/live-chaos/lib.sh"
        trap - EXIT
        WORKDIR="$WORK"
        lease_field() {
            local answer
            answer="$(head -n 1 "$WORK/lease")"
            if [[ "$(wc -l <"$WORK/lease")" -gt 1 ]]; then
                tail -n +2 "$WORK/lease" >"$WORK/next" && mv "$WORK/next" "$WORK/lease"
            fi
            [[ "$answer" != none ]] || return 1
            echo "aaaaaaaa-0000-0000-0000-0000000000a$answer"
        }
        # The image the tests run in has no python3.
        wall_ms() { echo 0; }
        META_LEADER_ID=1
        await_failover_leader 2 1 1,3
        echo "leader=$NEW_LEADER epoch=$NEW_EPOCH"
        kafka_failover_conditions 2
    ' _ "$BATS_TEST_DIRNAME/../.."
}

@test "the first holder leads" {
    lease "2 1" none "2 1" "3 2"
    no_quorum_yet 3 2
    leads 3 2
    run_wait
    [ "$status" -eq 0 ]
    [[ "$output" == *"leader=3 epoch=2"* ]]
    [[ "$output" == *" hand_ons=0" ]]
    [[ "$output" != *"hand-on "* ]]
}

@test "the first holder is behind and hands on to the one that holds more" {
    lease "2 1" "3 2" "3 2" none "1 3"
    no_quorum_yet 3 2
    is_behind 3 2
    no_quorum_yet 1 3
    leads 1 3
    run_wait
    [ "$status" -eq 0 ]
    [[ "$output" == *"leader=1 epoch=3"* ]]
    [[ "$output" == *" hand_ons=1" ]]
    # One line for it: who, at which epoch, and why.
    [ "$(grep -c "hand-on " <<<"$output")" -eq 1 ]
    [[ "$output" == *"hand-on 1: candidate 3 refused epoch 2 after "*"candidate_offset=603"*"most_complete_offset=604"*"; candidate 1 holds the range at epoch 3"* ]]
}

@test "a hand-on gives the next holder one lease more, and no longer" {
    export CHAOS_LEASE_DURATION_MS=3000 CHAOS_PROGRESS_TIMEOUT_SECONDS=1
    lease "3 2" "1 3"
    is_behind 3 2
    no_quorum_yet 1 3
    (
        sleep 2.5
        leads 1 3
    ) &
    run_wait
    wait
    [ "$status" -eq 0 ]
    [[ "$output" == *"leader=1 epoch=3"* ]]

    lease "3 2" "1 4"
    run_wait
    [ "$status" -eq 1 ]
    [[ "$output" == *"nobody led "* ]]
}

@test "an epoch it led at before is not the one it holds now" {
    export CHAOS_LEASE_DURATION_MS=1000 CHAOS_PROGRESS_TIMEOUT_SECONDS=1
    lease "3 20"
    leads 3 2
    leads 3 200
    run_wait
    [ "$status" -eq 1 ]
    [[ "$output" == *"nobody led "* ]]
}

@test "nobody takes the range" {
    export CHAOS_LEASE_DURATION_MS=1000 CHAOS_ELECTION_TIMEOUT_SECONDS=1
    lease "2 1"
    run_wait
    [ "$status" -eq 1 ]
    [[ "$output" == *"no survivor took the range from candidate 2 within "*"000000a2 1)"* ]]
}

@test "nobody leads in time: who held what, and when" {
    export CHAOS_LEASE_DURATION_MS=1000 CHAOS_PROGRESS_TIMEOUT_SECONDS=1
    lease "3 2" "1 3"
    is_behind 3 2
    no_quorum_yet 1 3
    run_wait
    [ "$status" -eq 1 ]
    [[ "$output" == *"FAIL: nobody led "* ]]
    [[ "$output" == *"candidate 3 held epoch 2 from 0 s to "*" s: refusing promotion: fewer than a majority"* ]]
    [[ "$output" == *"candidate 1 held epoch 3 from "*" s on: refusing promotion: too few replicas"* ]]
}

@test "a holder that hangs without a word fails when its lease has moved on" {
    lease "3 2" "1 3"
    says 3 "2026-12-26T09:42:54.700000Z  INFO vtop_node::lease_agent: the last thing it said"
    says 3 "2026-12-26T09:42:54.700001Z ERROR openraft::replication: RPCError"
    leads 1 3
    SECONDS=0
    run_wait
    [ "$status" -eq 1 ]
    # At once, not at the limit of 30 s.
    [ "$SECONDS" -lt 15 ]
    [[ "$output" == *"candidate 3 held the range at epoch 2 and neither led nor said why not"* ]]
    [[ "$output" == *"the last thing it said"* ]]
    [[ "$output" != *"openraft"* ]]
    [[ "$output" != *"leader="* ]]
}

@test "a holder that hangs and keeps the lease fails at the limit" {
    export CHAOS_PROGRESS_TIMEOUT_SECONDS=1
    lease "3 2"
    says 3 "2026-12-26T09:42:54.700000Z  INFO vtop_node::lease_agent: the last thing it said"
    # An older refusal says nothing about this epoch.
    is_behind 3 1
    run_wait
    [ "$status" -eq 1 ]
    [[ "$output" == *"candidate 3 held epoch 2 from 0 s on: it said nothing"* ]]
    [[ "$output" == *"the last thing it said"* ]]
}

@test "a refusal that no failover explains is not a hand-on" {
    lease "3 2" "1 3"
    is_behind 3 2
    says 3 "2026-12-26T09:42:56.000000Z  WARN vtop_node::lease_agent: refusing promotion: this node's configured replica set is not the one metadata recorded for the range (#553) range=$RANGE fencing_epoch=2 recorded=None"
    leads 1 3
    run_wait
    [ "$status" -eq 1 ]
    [[ "$output" == *"for a reason a failover does not explain: refusing promotion: this node's configured replica set"* ]]
}

@test "two hand-ons are possible with two candidates, a third is not" {
    is_behind 3 2
    no_quorum_yet 1 3
    is_behind 3 4
    leads 3 4
    leads 1 5
    lease "3 2" "1 3" "3 4"
    run_wait
    [ "$status" -eq 0 ]
    [[ "$output" == *"leader=3 epoch=4"* ]]
    [[ "$output" == *" hand_ons=2" ]]

    grep -v role=leader "$WORK/logs/data-candidate-3.log" >"$WORK/without"
    mv "$WORK/without" "$WORK/logs/data-candidate-3.log"
    lease "3 2" "1 3" "3 4" "1 5"
    run_wait
    [ "$status" -eq 1 ]
    [[ "$output" == *"3 holders handed the range on, with 2 candidates that could take it"* ]]
}
