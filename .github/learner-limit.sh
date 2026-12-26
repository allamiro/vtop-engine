# The tests pass, and each part of the change that is taken out fails its test.
set -eu
F=crates/vtop-meta/src/raft/consensus.rs
cargo fmt --all --check
cargo clippy -p vtop-meta --all-targets --locked -- -D warnings
cargo test -p vtop-meta --locked --no-fail-fast
without() { # name, test, filter
  if timeout 1200 cargo test -p vtop-meta --locked $3 > out.txt 2>&1; then echo "PASSES WITHOUT: $1"; exit 1; fi
  grep -E '^test |^error|panicked' out.txt || true
  grep -q "^test .*$2 \.\.\. FAILED" out.txt
  echo "ok without: $1"
  git checkout -- crates
}
sed -i 's/^        self\.refuse_by_the_members(|members| learner_past_the_bound(node_id, members))$/        let _ = (node_id, learner_past_the_bound); Ok(())/' $F
test "$(git diff --numstat $F | cut -f1)" = 1
without "the limit for a new learner" a_new_learner_is_refused_when_the_entry_is_full "--test raft_three_node a_new_learner"
sed -i 's/^        self\.refuse_by_the_members(|members| learners_past_the_entry(voters, members))$/        let _ = (voters, learners_past_the_entry); Ok(())/' $F
test "$(git diff --numstat $F | cut -f1)" = 1
without "the count of the learners a change leaves" a_removed_voter_is_not_kept_when_the_entry_is_full "--test raft_three_node a_removed_voter_is_not_kept"
sed -i 's/drops a voter its list leaves out;/drops every voter that its list leaves out;/' $F
test "$(git diff --numstat $F | cut -f1)" = 1
without "a text that fits" a_learner_past_the_member_bound_is_refused_and_a_known_one_is_not "--lib a_learner_past_the_member_bound"
python3 - $F <<'P'
import sys
p=sys.argv[1]; s=open(p).read()
i=s.index("        match &change {\n            AdminClusterChange::Init(_) => {}\n")
j=s.index("        // Who asked is committed before the change starts", i)
open(p,"w").write(s[:i]+s[j:])
P
without "the check before the record" a_removed_voter_is_not_kept_when_the_entry_is_full "--test raft_three_node a_removed_voter_is_not_kept"
