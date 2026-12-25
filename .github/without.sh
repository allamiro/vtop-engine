set -euo pipefail
# The sources no longer report where a read ended.
sed -i 's/^            lines\.read(path, .*$/            let _ = (\&lines, end);/' crates/vtop-adapters/src/file_source.rs crates/vtop-adapters/src/syslog_spool_source.rs
git diff --stat; test "$(git diff --numstat | wc -l)" = 2
if RUSTFLAGS=-Awarnings cargo test -p vtop-cli --locked --test open_last_line process_once 2>&1 | tee out.txt; then echo "the tests pass without it"; exit 1; fi
grep -q '0 passed; 2 failed' out.txt
