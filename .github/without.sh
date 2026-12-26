# Take one part of the change out at a time; the tests named must fail.
set -uo pipefail
bad=0
cargo test -p vtop-broker --lib --locked --no-run || exit 1
must_fail() { # name of the part, cargo test arguments, tests that must fail...
  part=$1 run=$2; shift 2
  test -n "$(git diff crates)" || { echo "NOTHING WAS TAKEN OUT: $part"; bad=1; return; }
  echo "== without $part"
  git diff crates | grep '^[-+] '
  timeout 900 cargo test --locked $run --no-fail-fast > out.txt 2>&1
  for t in "$@"; do
    grep -Eq "^test (.*::)?$t ... FAILED" out.txt && echo "ok: $t fails without: $part" || { echo "PASSES WITHOUT $part: $t"; tail -n 40 out.txt; bad=1; }
  done
  grep -E '^test .*FAILED|panicked at|^ +(left|right):|^error' out.txt | cut -c1-260
  git checkout -q -- crates
}
part_of() { sed -i "$2" "$1"; }
G=crates/vtop-broker/src/shorten.rs
L=crates/vtop-broker/src/lib.rs
N=crates/vtop-node/src/data_node.rs
R=crates/vtop-broker/src/replication/mod.rs
RECLAIM='/^    fn reclaim(&self) -> bool {$/,/^    }$/'
B="-p vtop-broker --lib shorten"
part_of $G 's/^            self\._gone = std::mem::take(&mut run\.leaving);$/            let _ = run;/'
must_fail 'who went is gone from the rename on' "$B" a_producer_that_comes_back_after_a_failed_end_is_written_again a_pass_that_failed_after_its_rename_is_tried_again
part_of $G 's/^            self\._gone = std::mem::take(&mut run\.leaving);$/            let _ = run;/; s/^        if some\.is_empty() {$/        if some.is_empty() || !self.whole {/'
must_fail 'also before the pass is given up, not only when they would be put back' "$B" a_producer_that_comes_back_after_a_failed_end_is_written_again
part_of $G 's/^                && last\.committed < committed$/                \&\& last.committed < committed.min(0)/'
must_fail 'the mark makes a pass due' "$B" a_full_journal_makes_room_once_the_newer_epochs_are_committed
part_of $G 's/^            || (!self\.superseded\.is_empty()$/            || (true/'
must_fail 'only with a replaced epoch' "$B" the_mark_alone_makes_no_pass_due_without_a_replaced_epoch
part_of $G 's/^                && Instant::now() >= last\.mark_counts_from)$/                \&\& last.mark_counts_from.elapsed() < PAUSE)/'
must_fail 'the mark waits for the pause' "$B" a_full_journal_makes_room_once_the_newer_epochs_are_committed
part_of $G 's/^            last\.entries = entries;$/            (last.entries, last.committed) = (entries, held.committed);/'
must_fail 'the mark is the one the pass began with' "$B" a_full_journal_makes_room_once_the_newer_epochs_are_committed
part_of $G 's/^            last\.entries = entries;$/            (last.entries, last.log_start) = (entries, held.log.base_offset());/'
must_fail 'the start of the log is the one the pass began with' "$B" retention_during_a_pass_makes_another_one_due
part_of $G '/^            && self\.has_moved(/d'
must_fail 'not while nothing has changed' "$B" a_v1_log_that_keeps_everything_keeps_every_entry
part_of $G 's/^        return offsets\.is_some_and(|(first, _)| first < held\.committed);$/        return offsets.is_some();/'
must_fail 'the committed mark' "$B" a_replaced_epoch_stays_until_the_newer_one_is_committed
part_of $L 's/^                if self\.take_back(producer_id) && epoch == 0 {$/                if false {/'
must_fail 'a producer is taken back' "$B" what_comes_during_a_pass_is_in_the_new_file
part_of $L '/^            self\.spoil_the_shorter();$/d'
must_fail 'a journal written anew ends the pass' "$B" a_journal_written_anew_meanwhile_ends_the_pass
part_of $L 's/^        let producers: BTreeMap<_, _> = current\.chain(leaving)\.collect();$/        let producers: BTreeMap<_, _> = current.chain(leaving.take(0)).collect();/'
must_fail 'what leaves is still written anew' "$B" a_journal_written_anew_meanwhile_ends_the_pass
part_of $G '/pub(crate) fn finish(/,/^    }$/s/^        let _ours = .*$//'
must_fail 'a role change ends the pass' "$B" a_role_change_ends_the_pass_of_the_replica_before
part_of $G 's/^                while replica\.held(|held| held\.journal\.put_back()) {}$//'
must_fail 'a pass given up puts everything back' "$B" a_crash_or_a_refusal_anywhere_in_a_pass_leaves_the_old_journal_or_the_new_one
part_of $G 's/^        self\.not_before = Some(Instant::now() + PAUSE);$//'
must_fail 'not again at once' "$B" a_pass_the_disk_refused_is_tried_again_later
part_of $G '/^    fn try_later/,/^    }$/s/^        self\.last = None;$//'
must_fail 'again later' "$B" a_pass_the_disk_refused_is_tried_again_later
part_of $G 's/^    let ran = catch_unwind(AssertUnwindSafe(|| pass\.run(replica)))$/    let ran = Ok::<_, ()>(pass.run(replica))/'
must_fail 'a panic is caught' "$B" a_panic_ends_the_pass_and_not_the_shortening
part_of $G 's/^        self\.plan\.not_before = in_vain\.then.*$/        self.plan.not_before = None;/'
must_fail 'a pass in vain is not repeated at once' "$B" near_the_limit_a_pass_in_vain_is_not_repeated_at_once
part_of $G 's/^        journal\.settle_the_file()?;$//'
must_fail 'a file left by a failed end is written anew' "$B" a_pass_that_failed_after_its_rename_is_tried_again
part_of $G 's/^        run\.since\.push((producer, 0));$//'
must_fail 'a producer that came back is written' "$B" a_crash_at_the_end_loses_no_producer_that_came_back
part_of $G '/^        if self\.refused {$/,/^        }$/s/^            journal\.plan\.from = 0;$//'
must_fail 'the next pass is due after retention was refused' "$B" a_look_before_the_lease_is_read_holds_nothing_up
part_of $G '/^        if self\.refused {$/,/^        }$/s/^            journal\.plan\.not_before = None;$//'
must_fail 'no pause after retention was refused' "$B" a_look_before_the_lease_is_read_holds_nothing_up
exit $bad
