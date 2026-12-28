#!/bin/bash
# turns.sh LEDGER TEST TURN...: a turn is "change" or "base", each measured on this machine, one after the other.
set -euo pipefail
ledger=$1; test=$2; shift 2
s=$PWD/.github/scratch; top=$PWD
git worktree add -q ../change HEAD~1; git worktree add -q ../base HEAD~2
for side in change base; do
  cd "$top/../$side"; git log --oneline -1
  [ "$ledger" = sqlite ] || python3 "$s/table_on_postgres.py"
  if [ "$side" = base ]; then BASE=1 python3 "$s/measure_start.py"; else python3 "$s/measure_start.py"; fi
  CARGO_TARGET_DIR=$top/../target-$side cargo test --release -p vtop-cli --no-default-features --features postgres --lib --locked --no-run
done
n=0
for side in "$@"; do
  n=$((n + 1)); echo "TURN $n: $side"
  cd "$top/../$side"
  failed=$FAILED; [ "$side" = base ] || failed=$FAILED${MORE:+,$MORE}
  FAILED=$failed CARGO_TARGET_DIR=$top/../target-$side cargo test --release -p vtop-cli --no-default-features --features postgres --lib --locked -- --ignored --nocapture --test-threads=1 "$test" | grep -E 'START|test result|panicked|error'
done
