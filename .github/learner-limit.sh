# The tests pass, and the new one fails without the limit.
set -eu
cargo fmt --all --check
cargo clippy -p vtop-meta --all-targets --locked -- -D warnings
cargo test -p vtop-meta --locked --no-fail-fast
sed -i 's/^        self\.refuse_learner_past_the_bound(node_id)?;$//' crates/vtop-meta/src/raft/consensus.rs
sed -i 's/^    fn refuse_learner_past_the_bound/    #[allow(dead_code)]\n&/' crates/vtop-meta/src/raft/consensus.rs
test "$(git diff crates | grep -c '^-        self.refuse_learner_past_the_bound')" = 1
if cargo test -p vtop-meta --locked --test raft_three_node a_new_learner > out.txt 2>&1; then echo "PASSES WITHOUT THE LIMIT"; exit 1; fi
grep -E '^test |^error' out.txt
grep -q '^test a_new_learner_is_refused_when_the_entry_is_full ... FAILED' out.txt
echo "ok: the test fails without the limit"
