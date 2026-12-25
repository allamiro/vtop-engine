# Take one part of the change out at a time; its test must fail, for the reason named.
set -eu
L=crates/vtop-broker/src/lib.rs H=crates/vtop-broker/src/log_health.rs D=crates/vtop-node/src/data_node.rs
must_fail() { # message, cargo args...
  want=$1; shift
  test -n "$(git diff crates)" || { echo "nothing was taken out"; exit 1; }
  git diff crates | grep '^[-+] '
  if cargo test --locked "$@" > out.txt 2>&1; then cat out.txt; echo "PASSES WITHOUT IT: $*"; exit 1; fi
  grep -F "$want" out.txt || { tail -n 60 out.txt; echo "FAILS FOR ANOTHER REASON: $*"; exit 1; }
  echo "ok: fails without it: $*"
  git checkout -q -- crates
}
sed -i '/note_append(&self.replica_name(), &appended)/d' $L
must_fail 'a leader refuses every write and exports nothing about it' -p vtop-node a_leader_that_cannot_write_its_log_exports_it
sed -i '/note_append(&self.replica_name(), &appended)/d' $L
must_fail 'assertion failed: leader.log_failing().append' -p vtop-broker --test log_failing a_leader_with_a_full_disk
sed -i 's/if self.append.now()$/if true/; s/matches!(outcome, AppendOutcome::Appended { .. })/true || matches!(outcome, AppendOutcome::Appended { .. })/' $H
must_fail 'assertion failed: leader.log_failing().append' -p vtop-broker --test log_failing a_leader_with_a_full_disk
sed -i 's/if !member_can_cause(problem) \&\& /if /' $H
must_fail 'append: true' -p vtop-broker --test log_failing a_record_that_is_too_large
sed -i 's/^        self.from == failed.from$/        true || self.from == failed.from/' $H
must_fail 'a read elsewhere ended it' -p vtop-broker --test log_failing a_failed_read_stands
sed -i 's/if self.refused.is_some() {/if false {/' $L
must_fail 'producer_epoch: true' -p vtop-broker --test log_failing producer_epoch
sed -i 's/spawn_blocking(move || owed.recheck_log())/spawn_blocking(move || drop(owed))/' $D
must_fail 'an idle leader still exports a failing' -p vtop-node a_leader_nobody_asks_again
# The reopen of the journal is not doubted: an epoch goes into the old file.
sed -i '/^                self.set_whole(false);$/d' $L
must_fail "step " -p vtop-broker --test log_failing a_recheck_that_fails_at_any_step
