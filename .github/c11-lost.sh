# Every test, with a failed fsync that loses its pages on every simulated disk.
set -u
cp .github/scratch_leader.rs crates/vtop-log/tests/
cargo test --locked -p vtop-log --test scratch_leader -- --nocapture 2>&1 | grep -E 'LEADER|^test|panicked|^error' | cut -c1-400
grep -c 'failed_sync_loses_writes: false,' crates/vtop-log/src/sim.rs
sed -i 's/failed_sync_loses_writes: false,/failed_sync_loses_writes: true,/' crates/vtop-log/src/sim.rs
code=0
cargo test --locked -p vtop-log -p vtop-broker -p vtop-meta -p vtop-node --no-fail-fast > out.txt 2>&1 || code=$?
grep -E '^test .*FAILED|^test result|^error' out.txt | cut -c1-300
grep -A8 -E "panicked at" out.txt | cut -c1-600 | head -300
exit $code
