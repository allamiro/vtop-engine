# Take one part of the fix out at a time; the test named must fail. Then all of them must pass.
set -u
bad=0
must_fail() { # cargo arguments, part, test, message
  test -n "$(git diff crates)" || { echo "NOTHING WAS TAKEN OUT: $2"; bad=1; return; }
  echo "== without $2"; git diff crates | grep '^[-+] '
  timeout 1500 cargo test --locked $1 --no-fail-fast > out.txt 2>&1
  grep -Eq "^test (.*::)?$3 ... FAILED" out.txt && grep -qE "$4" out.txt && echo "ok: $3 fails without: $2" || { echo "PASSES OR FAILS FOR ANOTHER REASON WITHOUT $2: $3"; tail -n 60 out.txt; bad=1; }
  grep -E '^test .*(FAILED|ok)$|^error|panicked' -A2 out.txt | cut -c1-400 | head -60
}
back() { git checkout -q -- crates; }
early() { sed -i 's/if meta_index <= guard\.storage\.last_applied() {$/if meta_index > 0 {/' crates/vtop-meta/src/raft/log_store.rs; }
noheal() { sed -i 's/if saved\.index <= self\.last_applied_index {$/if saved.index > 0 {/' crates/vtop-meta/src/storage/mod.rs; }
novote() { sed -i '/^ *self\.hardstate\.forget_election()?;$/d' crates/vtop-meta/src/storage/mod.rs; }
S="-p vtop-meta --test interrupted_snapshot_install"
G="-p vtop-meta --test raft_three_node a_node_elected"
# With everything in place first: each named test passes.
with_all() { # cargo arguments, tests
  cargo test --locked $1 --no-fail-fast > out.txt 2>&1 || { tail -n 60 out.txt; exit 1; }
  shift
  for t in "$@"; do grep -Eq "^test (.*::)?$t ... ok" out.txt && echo "passes with all parts: $t" || { echo "DID NOT RUN: $t"; exit 1; }; done
}
with_all "-p vtop-meta --lib a_refused_snapshot" a_refused_snapshot_leaves_every_file_as_it_was
with_all "$S" a_purged_frontier_above_the_applied_one_is_corrected_at_the_open a_node_with_a_corrected_frontier_purges_below_the_old_one a_follower_that_stops_in_the_middle_of_an_install_holds_what_it_says_and_catches_up
with_all "-p vtop-meta --test raft_three_node a_follower_with" a_follower_with_a_purged_frontier_it_never_reached_catches_up
with_all "$S until_an" until_an_install_is_done_the_node_saves_no_vote_and_answers_nobody
with_all "$G" a_node_elected_with_a_log_it_does_not_have_takes_no_committed_entry_away
novote
must_fail "$G" "the vote taken back (group)" a_node_elected_with_a_log_it_does_not_have_takes_no_committed_entry_away 'the confirmed entry is gone from node'
must_fail "$S" "the vote taken back" a_purged_frontier_above_the_applied_one_is_corrected_at_the_open 'it leads without an election|committed: true \}, vote_granted: false'; back
novote; sed -i 's/^\( *\)self\.purged\.correct(held)?;$/&\n\1self.hardstate.forget_election()?;/' crates/vtop-meta/src/storage/mod.rs
must_fail "$S" "the vote before the frontier" a_purged_frontier_above_the_applied_one_is_corrected_at_the_open 'the frontier was corrected before the vote'; back
sed -i '/^ *\.filter(|snapshot| snapshot\.last_index > 0)$/d' crates/vtop-meta/src/storage/mod.rs
must_fail "$S" "no frontier from a snapshot of nothing" a_purged_frontier_above_the_applied_one_is_corrected_at_the_open 'New, then Entries'; back
early
must_fail "-p vtop-meta --lib a_refused_snapshot" "the wait of the purge for the install" a_refused_snapshot_leaves_every_file_as_it_was 'purge first: true'; back
noheal
must_fail "$S" "the correction at the open" a_purged_frontier_above_the_applied_one_is_corrected_at_the_open 'then Entries'
must_fail "$S" "the correction at the open (own purge)" a_node_with_a_corrected_frontier_purges_below_the_old_one 'panicked'
must_fail "-p vtop-meta --test raft_three_node a_follower_with" "the correction at the open (group)" a_follower_with_a_purged_frontier_it_never_reached_catches_up 'panicked'; back
early; noheal
must_fail "$S a_follower_that" "both, as it was" a_follower_that_stops_in_the_middle_of_an_install_holds_what_it_says_and_catches_up 'then Entries: purged PurgedLogId|it holds entries through|the end of the log|the next entries'; back
sed -i 's/if saved < index && index <= guard\.storage\.last_applied() {$/if saved > index \&\& index <= guard.storage.last_applied() {/' crates/vtop-meta/src/raft/state_machine.rs
must_fail "$S a_follower_that" "the save at the end of the install" a_follower_that_stops_in_the_middle_of_an_install_holds_what_it_says_and_catches_up 'a finished install'; back
exit $bad
