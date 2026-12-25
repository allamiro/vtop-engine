# Take one part of the change out at a time; the tests named must fail, for the reason named.
set -u
F=crates/vtop-broker/src/fencing_epochs.rs
bad=0
must_fail() { # cargo arguments, name of the part, message, tests that must fail...
  run=$1 part=$2 want=$3; shift 3
  if [ "$part" != "nothing" ]; then test -n "$(git diff crates)" || { echo "NOTHING WAS TAKEN OUT: $part"; bad=1; return; }; fi
  echo "== without $part"; git diff crates | grep '^[-+] '
  timeout 1500 cargo test --locked $run --no-fail-fast > out.txt 2>&1
  for t in "$@"; do
    grep -Eq "^test (.*::)?$t ... FAILED" out.txt && echo "ok: $t fails without: $part" || { echo "PASSES WITHOUT $part: $t"; bad=1; }
  done
  grep -E '^test .*(FAILED|ok)$|^error' out.txt | cut -c1-200
  grep -hE 'LOST|STUCK|MISFILED|WRONG RECORDS|not twice|on disk|no grant|far ahead' out.txt | sort | uniq -c | sort -rn | cut -c1-420 | head -12
  grep -qE "$want" out.txt || { tail -n 60 out.txt; echo "FAILS FOR ANOTHER REASON: $part"; bad=1; }
}
R=crates/vtop-broker/src/replication/mod.rs
B="-p vtop-broker --test epoch_from_the_config"
sed -i 's/adopt: served\.filter(|_| !self\.broken\.load(Ordering::SeqCst)),/adopt: served.filter(|_| false),/' $F
must_fail "$B" 'the filing at the start of the leader' 'MISFILED' a_raised_epoch_is_filed_before_a_record_is_taken \
  a_start_at_a_raised_epoch_that_is_interrupted_files_it a_raised_epoch_the_disk_refuses_is_filed_later \
  an_empty_log_names_the_epoch_that_writes_first an_older_leaders_records_are_not_the_new_leaders
must_fail "-p vtop-broker --test started_twice needs_no_comparison" 'the filing at the start of the leader' 'LOST' an_epoch_raised_in_the_configuration_needs_no_comparison
must_fail "-p vtop-node an_epoch_raised_before" 'the filing at the start of the leader' 'LOST' \
  an_epoch_raised_before_the_lease_counts_in_an_election_v1 an_epoch_raised_before_the_lease_counts_in_an_election_v2
git checkout -q -- crates
sed -i 's/adopt: served\.filter(|_| !self\.broken\.load(Ordering::SeqCst)),/adopt: served,/' $F
must_fail "$B" 'the look at a broken history' 'panicked' a_broken_history_gets_no_entry
git checkout -q -- crates
sed -i 's/^        epoch > 0 && state\.lease_active && state\.fencing_epoch == epoch$/        epoch > 0 \&\& state.fencing_epoch == epoch/' crates/vtop-broker/src/lib.rs
must_fail "$B" 'the wait for the grant' 'far ahead|no grant' with_a_lease_the_configured_epoch_waits_for_its_grant
git checkout -q -- crates
sed -i 's/^        let advances = epoch > held || (epoch == held && self\.history_ends_before(epoch));$/        let advances = epoch > held || (epoch == held \&\& self.history_ends_before(epoch) \&\& false);/' crates/vtop-broker/src/lib.rs
must_fail "$B" 'the filing at the grant' 'granted' with_a_lease_the_configured_epoch_waits_for_its_grant
git checkout -q -- crates
# The first version of the change: a follower files the epoch by itself.
perl -0pi -e 's/None,\n(\s+\);\n\s+self\.unfenced\.store\(true)/Some(epoch),\n$1/' $R
must_fail "$B" 'the wait for the leader (at a start)' 'panicked' a_follower_names_no_epoch_that_its_leader_does_not
must_fail "-p vtop-node an_upgrade_of_a_range" 'the wait for the leader (at a start)' 'NOBODY LEADS' an_upgrade_of_a_range_without_a_lease_leaves_it_able_to_elect
git checkout -q -- crates
sed -i 's/^            crate::fencing_epochs::ends_with(leader_epoch_starts, epoch),$/            true,/' $R
must_fail "$B" 'the look at what the leader names' 'panicked' a_follower_names_no_epoch_that_its_leader_does_not
must_fail "-p vtop-node an_upgrade_of_a_range" 'the look at what the leader names' 'NOBODY LEADS' an_upgrade_of_a_range_without_a_lease_leaves_it_able_to_elect
git checkout -q -- crates
sed -i 's/if self\.unfenced\.swap(false, Ordering::SeqCst) {/if self.unfenced.swap(false, Ordering::SeqCst) \&\& false {/' $R
must_fail "$B" 'the filing before the first record' 'MISFILED' a_start_at_a_raised_epoch_that_is_interrupted_files_it an_empty_log_names_the_epoch_that_writes_first
must_fail "-p vtop-broker --test failed_group_commit" 'the filing before the first record' 'ConfiguredUnfenced' a_follower_goes_on_when_the_cut_of_its_epoch_history_is_interrupted
git checkout -q -- crates
sed -i 's/LineageFollow::NotHeld if named => {/LineageFollow::NotHeld if named || true => {/' $R
must_fail "$B" 'the condition in the cut' 'run 0' a_follower_names_no_epoch_that_its_leader_does_not
git checkout -q -- crates
exit $bad
