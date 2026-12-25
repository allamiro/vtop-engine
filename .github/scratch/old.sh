#!/bin/bash
# The new end-to-end tests on the code before the change. Green when the one with
# two engine names fails for the loss, and the one of a single run passes.
set -uo pipefail
new=$PWD; git worktree add -q /tmp/old HEAD^^ && cd /tmp/old || exit 1
cp "$new/crates/vtop-cli/src/engine/tests/source_matrix/deleted.rs" crates/vtop-cli/src/engine/tests/source_matrix/
python3 - <<'P'
p = "crates/vtop-cli/src/engine/tests/source_matrix.rs"; s = open(p).read()
a = "mod owed;\n"; assert s.count(a) == 1 and "mod deleted;" not in s
open(p, "w").write(s.replace(a, "mod deleted;\n" + a))
P
[ "${1:-}" = postgres ] && python3 "$new/.github/scratch/table_on_postgres.py"
CARGO_TARGET_DIR=/tmp/target cargo test -p vtop-cli --no-default-features --features postgres --lib --locked --no-fail-fast -- source_matrix::deleted --nocapture 2>&1 | tee old.log | grep -v "Compiling" | cut -c1-1500 | tail -40
grep -q "File, start 1 as b: the only copy was deleted" old.log && grep -q "test result: FAILED. 1 passed; 1 failed" old.log
