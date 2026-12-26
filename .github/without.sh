set -uo pipefail
bad=0
N=crates/vtop-kafka/src/native.rs
T='-p vtop-kafka --test shared_producer'
run() { timeout 900 cargo test --locked $T --no-fail-fast > out.txt 2>&1; }
passes() { for t in "$@"; do grep -Eq "^test $t ... ok" out.txt && echo "ok: $t passes" || { echo "FAILS WITH EVERYTHING IN PLACE: $t"; tail -n 60 out.txt; bad=1; }; done; }
must_fail() { # name of the part, tests that must fail...
  part=$1; shift
  test -n "$(git diff crates)" || { echo "NOTHING WAS TAKEN OUT: $part"; bad=1; return; }
  echo "== without $part"
  git diff crates | grep '^[-+] '
  run
  for t in "$@"; do grep -Eq "^test $t ... FAILED" out.txt && echo "ok: $t fails without: $part" || { echo "PASSES WITHOUT $part: $t"; tail -n 40 out.txt; bad=1; }; done
  grep -E '^test |panicked at|^ +(left|right):|^error' out.txt | cut -c1-260
  git checkout -q -- crates
}
OTHER=a_lost_quorum_refuses_no_other_client
LONG=a_long_loss_leaves_one_set_in_the_log
LEASE=a_lease_that_ends_during_the_append_refuses_no_other_client
SPLIT=a_split_set_can_be_retried
BEFORE=a_set_refused_before_its_append_is_not_written_later
PANIC=a_panic_after_the_append_refuses_no_other_client
LINE=a_line_of_clients_waits_for_one_time_out
NEWER=a_newer_lease_does_not_hold_back_every_client
IDEM=an_idempotent_retry_after_a_lost_quorum_is_not_written_twice
run
passes $OTHER $LONG $LEASE $SPLIT $BEFORE $PANIC $LINE $IDEM $NEWER
sed -i 's/^        space\.next = Some(next);$/        space.next = Some(first);/' $N
must_fail 'the count of the log after a refusal' $OTHER $LEASE $SPLIT
sed -i 's/^        if next > failure\.first_missing {$/        if false {/' $N
must_fail 'keeping the open set' $OTHER $LONG $SPLIT $LINE
sed -i 's/^        if next > failure\.first_missing {$/        if true {/' $N
must_fail 'only a set that is in the log' $BEFORE
sed -i 's/^                \.nth(failure\.which)$/                .next()/' $N
must_fail 'the append that failed, not the first' $SPLIT
sed -i '/fn finish_open/,/^    }$/s/^                if a_client_retries(failure\.code)$/                if false \&\& a_client_retries(failure.code)/' $N
must_fail 'holding others back' $LONG
sed -i 's/^                    && open\.fencing_epoch == failure\.fencing_epoch =>$/                    \&\& (true || open.fencing_epoch == failure.fencing_epoch) =>/' $N
must_fail 'the open set of an older lease does not hold others back' $NEWER
sed -i 's/^                    fencing_epoch: failure\.fencing_epoch,$/                    fencing_epoch: self.broker.held_fencing_epoch(),/' $N
must_fail 'the epoch of the records, not the one after the answer' $NEWER
sed -i 's/^                is_the_set\.then_some(outcome)$/                (is_the_set \&\& false).then_some(outcome)/' $N
must_fail 'the answer for the same set' $LONG
sed -i 's/^        space\.open = None;$//' $N
must_fail 'an open set is finished once' $LONG
sed -i 's/^        if refused_at > arrived {$/        if refused_at > arrived \&\& false {/' $N
must_fail 'one time-out for a line' $LINE
sed -i 's/^        let first = space\.next\.take();$/        let first = space.next;/' $N
must_fail 'no number during an append' $PANIC
sed -i '/fn stored_producer/,/^    }$/s/SegmentFormat::V1 => (storage_producer_id(producer_id, producer_epoch), 0),/SegmentFormat::V1 => (producer_id, producer_epoch),/' crates/vtop-broker/src/lib.rs
sed -i 's/^                let (stored_id, stored_epoch) = self\.stored_producer(producer_id, producer_epoch);$/                let (stored_id, stored_epoch) = if self.segment_format == SegmentFormat::V1 { (storage_producer_id(producer_id, producer_epoch), 0) } else { (producer_id, producer_epoch) };/' crates/vtop-broker/src/lib.rs
must_fail 'the name in a log of the first format' $OTHER
KEEP=$T; T='-p vtop-log --test sim_crash_sweep'
sed -i 's/^            \.map_or(0, |tail| tail\.next_sequence(producer_id, producer_epoch))$/            .map(|tail| tail.next_sequence(producer_id, producer_epoch)).unwrap()/' crates/vtop-log/src/segment_set.rs
must_fail 'an answer without a tail' sim_a_truncation_goes_on_after_an_error_at_every_operation
T=$KEEP
echo "== the code before the change"
git checkout -q HEAD~2 -- crates/vtop-kafka/src crates/vtop-broker/src crates/vtop-log/src
run
for t in $OTHER $LONG $LEASE $SPLIT $PANIC $NEWER; do grep -Eq "^test $t ... FAILED" out.txt && echo "ok: $t fails on the old code" || { echo "PASSES ON THE OLD CODE: $t"; bad=1; }; done
cat out.txt | tail -n 90
exit $bad
