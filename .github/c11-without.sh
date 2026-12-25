# Take one part of the change out at a time; the test named must fail, for the reason named.
set -u
M=crates/vtop-broker/src/replication/mod.rs
L=crates/vtop-log/src/segment_set.rs
bad=0
must_fail() { # cargo arguments, name of the part, message, tests that must fail...
  run=$1 part=$2 want=$3; shift 3
  test -n "$(git diff crates)" || { echo "NOTHING WAS TAKEN OUT: $part"; bad=1; return; }
  echo "== without $part"; git diff crates | grep '^[-+] '
  timeout 1500 cargo test --locked $run --no-fail-fast > out.txt 2>&1
  for t in "$@"; do
    grep -Eq "^test (.*::)?$t ... FAILED" out.txt && echo "ok: $t fails without: $part" || { echo "PASSES WITHOUT $part: $t"; bad=1; }
  done
  grep -E '^test .*(FAILED|ok)$|^error|STUCK' out.txt | cut -c1-300
  grep -qF "$want" out.txt || { tail -n 60 out.txt; echo "FAILS FOR ANOTHER REASON: $part"; bad=1; }
  git checkout -q -- crates
}
B="-p vtop-broker --test failed_group_commit"
sed -i 's/^        if let Err(source) = self\.file\.sync_data() {$/        if let Err(source) = self.file.sync_data().or_else(|_| self.file.sync_data()) {/' crates/vtop-log/src/segment.rs
must_fail "$B" 'a second fsync taken as proof' 'LOST:' a_follower_does_not_count_on_the_fsync_after_a_failed_one
grep -q '^test a_follower_goes_on_after_a_group_its_disk_refused ... ok' out.txt || { echo "the plain disk shows it too"; bad=1; }
sed -i 's/^\( *\)self\.give_up_uncommitted(&meta, state);$/\1let _ = (Self::give_up_uncommitted, \&meta);/' $M
must_fail "$B" 'the cut' 'STUCK:' a_follower_goes_on_after_a_group_its_disk_refused \
  a_follower_goes_on_when_its_disk_refuses_the_members_before_a_refused_one \
  a_follower_goes_on_when_its_epoch_history_is_on_the_disk_that_failed \
  a_follower_does_not_count_on_the_fsync_after_a_failed_one \
  a_range_takes_writes_again_after_a_failed_group_commit_v1 a_range_takes_writes_again_after_a_failed_group_commit_v2
sed -i 's/^            Some(tail) if tail\.is_poisoned() && offset <= tail\.committed_offset() => {$/            Some(tail) if false \&\& tail.is_poisoned() => {/' $L
must_fail "-p vtop-log --test sim_crash_sweep sim_a_cut" 'the rebuilt tail' 'sim_a_cut_gives_up' sim_a_cut_gives_up_what_a_failed_commit_left
sed -i 's/^                    unretired = Some(problem);$/                    unretired = Some(BrokerError::KeptDispute(problem.to_string().chars().take(0).collect()));/' $M
must_fail "-p vtop-broker --test kept_dispute_crash_sweep" 'the cause of a clear that failed' 'could not be cleared' a_refused_write_in_a_cut_below_the_dispute_leaves_no_record_under_the_wrong_epoch
sed -i 's/^        let _ = self\.finish_owed_cut(meta);$/        let _ = self.finish_owed_cut(meta);\n        self.owed_cut.store(NO_CUT_OWED, Ordering::SeqCst);/' $M
must_fail "$B" 'a cut that stays owed' 'STUCK:' a_follower_goes_on_when_the_cut_after_a_failed_commit_is_interrupted a_follower_goes_on_when_the_cut_of_its_epoch_history_is_interrupted
exit $bad
