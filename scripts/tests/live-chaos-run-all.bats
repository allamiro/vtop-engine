#!/usr/bin/env bats
# Tests for the scenario list and the group-commit log check in
# scripts/live-chaos/run-all.sh (review of #1018). run-all.sh is copied beside
# two fake scenarios, so nothing here starts a cluster.

setup() {
    WORK="$(mktemp -d)"
    export WORK
    REPO="$BATS_TEST_DIRNAME/../.."
    mkdir -p "$WORK/harness/scenarios" "$WORK/chaos"
    cp "$REPO/scripts/live-chaos/run-all.sh" "$WORK/harness/"
    # A scenario that passes, writing the group-commit line to its log when
    # WRITE_LINE is set.
    for name in 01-first 02-second; do
        cat >"$WORK/harness/scenarios/$name.sh" <<'EOF'
mkdir -p "${CHAOS_WORKDIR:-$WORK/none}/logs"
if [[ -n "${WRITE_LINE:-}" ]]; then
    echo "group commit on for range r" >"$CHAOS_WORKDIR/logs/node.log"
fi
exit 0
EOF
    done
}

teardown() {
    rm -rf "$WORK"
}

run_all() {
    run env "$@" bash "$WORK/harness/run-all.sh"
}

@test "a blank scenario list is refused, not a run of nothing" {
    run_all CHAOS_SCENARIOS="   "
    [ "$status" -eq 2 ]
    [[ "$output" == *"at least one scenario"* ]]
}

@test "a scenario named twice is refused" {
    run_all CHAOS_SCENARIOS="01 02 01"
    [ "$status" -eq 2 ]
    [[ "$output" == *"'01' more than once"* ]]
}

@test "the listed scenarios run" {
    run_all CHAOS_SCENARIOS="02 01" CHAOS_WORKDIR="$WORK/chaos"
    [ "$status" -eq 0 ]
    [[ "$output" == *"PASS 02-second.sh"* ]]
    [[ "$output" == *"PASS 01-first.sh"* ]]
}

@test "group commit on needs CHAOS_WORKDIR" {
    run_all CHAOS_SCENARIOS="01" CHAOS_GROUP_COMMIT=on
    [ "$status" -eq 2 ]
    [[ "$output" == *"needs CHAOS_WORKDIR"* ]]
}

@test "group commit on passes on a log this run wrote" {
    run_all CHAOS_SCENARIOS="01" CHAOS_GROUP_COMMIT=on CHAOS_WORKDIR="$WORK/chaos" WRITE_LINE=1
    [ "$status" -eq 0 ]
    [[ "$output" == *"PASS 01-first.sh"* ]]
}

@test "group commit on does not pass on an earlier run's log" {
    mkdir -p "$WORK/chaos/01-first/logs"
    echo "group commit on for range r" >"$WORK/chaos/01-first/logs/node.log"
    touch -t 202001010000 "$WORK/chaos/01-first/logs/node.log"
    run_all CHAOS_SCENARIOS="01" CHAOS_GROUP_COMMIT=on CHAOS_WORKDIR="$WORK/chaos"
    [ "$status" -eq 1 ]
    [[ "$output" == *"FAIL 01-first.sh"* ]]
    [[ "$output" == *"no log this run wrote"* ]]
}
