# Take one part of the change out at a time; the test named must fail, for the reason named.
set -u
N=crates/vtop-broker/src/replication/network.rs
M=crates/vtop-broker/src/replication/mod.rs
D=crates/vtop-node/src/data_node.rs
bad=0
RUN="-p vtop-broker --test started_twice"
must_fail() { # name of the part, message, tests that must fail...
  part=$1 want=$2; shift 2
  test -n "$(git diff crates)" || { echo "NOTHING WAS TAKEN OUT: $part"; bad=1; return; }
  echo "== without $part"
  git diff crates | grep '^[-+] '
  timeout 900 cargo test --locked $RUN --no-fail-fast > out.txt 2>&1
  for t in "$@"; do
    grep -Eq "^test (.*::)?$t ... FAILED" out.txt && echo "ok: $t fails without: $part" || { echo "PASSES WITHOUT $part: $t"; bad=1; }
  done
  grep -E '^test .*FAILED|LOST|acknowledged on|^error' out.txt | cut -c1-260
  grep -qF "$want" out.txt || { tail -n 60 out.txt; echo "FAILS FOR ANOTHER REASON: $part"; bad=1; }
  git checkout -q -- crates
}
case $1 in
change)
  sed -i 's/^        let mut compare = from_log && .*;$/        let mut compare = false \&\& from_log;/' $N
  must_fail 'the comparison' 'LOST:' one_epoch_v1_with_a_write one_epoch_plaintext_with_a_write one_epoch_v2_with_a_write \
    one_epoch_v2_quiet a_new_epoch_at_the_second_start_only_v2_quiet a_new_epoch_at_the_second_start_only_v1_with_a_write \
    a_lost_record_that_was_written_again_v1 a_queued_retry_of_an_old_record_does_not_end_the_comparison \
    a_follower_that_was_not_compared_counts_for_nothing a_leader_with_another_acknowledged_record_gets_no_session \
    a_shorter_leader_compares_what_it_writes_next a_replica_without_a_mark_is_compared_from_its_first_record
  # Finding 2: compared only where no epoch came from a lease.
  sed -i 's/^        let mut compare = from_log && .*;$/        let mut compare = from_log \&\& self.lineage.leader.get().and_then(std::sync::Weak::upgrade).and_then(|leader| leader.leader_lineage()).is_none_or(|it| it.fencing_epoch == 18);/' $N
  must_fail 'the comparison on a leased range' 'LOST:' a_new_epoch_at_the_second_start_only_v2_quiet \
    a_new_epoch_at_the_second_start_only_v1_with_a_write ;;
parts)
  # Finding 1.
  sed -i 's/mark\.saturating_sub(1)/mark.saturating_sub(0)/' $M
  must_fail 'the record below the mark' 'acknowledged on the word of' a_leader_with_another_acknowledged_record_gets_no_session
  # Finding 3.
  sed -i 's/^        self\.unfinished()$/        false \&\& self.unfinished()/' $N
  must_fail 'the comparison of later rounds' 'LOST:' a_shorter_leader_compares_what_it_writes_next
  # Finding 5: a replica without a mark is taken as compared.
  python3 - <<'P'
p='crates/vtop-broker/src/replication/mod.rs'
s=open(p).read()
a="        let compare_from = durable.min(known);\n"
assert a in s
open(p,'w').write(s.replace(a,"        let compare_from = if mark == 0 { durable } else { durable.min(known) };\n"))
P
  must_fail 'the comparison without a mark' 'started_twice.rs' a_replica_without_a_mark_is_compared_from_its_first_record
  sed -i 's/^            \.filter(|base| \*base >= comparison\.to)$/            .filter(|_| true)/' $N
  must_fail 'the catch-up past the tail' 'was not acknowledged' a_shorter_leader_gets_past_the_followers_tail
  sed -i 's/^            || writer(held) == in_v1(sent)$/            || false/; s/^            || in_v1(held) == writer(sent))$/            || false)/' $M
  must_fail 'the two formats' 'was not acknowledged' a_record_is_the_same_in_both_formats
  # What the leader sends is in its stored form.
  sed -i 's/self\.read_for_a_follower(from, max_bytes, false)/self.read_for_a_follower(from, max_bytes, true)/' $N
  must_fail 'the stored form' 'was not acknowledged' a_v1_leader_that_knows_no_producer_compares_its_records
  sed -i 's/\.max(agreed\.min(status\.next_offset));/.max(agreed.min(0));/' $N
  must_fail 'what it acked before' 'a_quiet_restart_sends_little_again' a_quiet_restart_sends_little_again
  ;;
more)
  # The second review.
  sed -i 's/^                return 0;$/                panic!("no room for {bytes} bytes");/' $N
  must_fail 'the frame beside the budget' 'was not acknowledged' a_large_record_whose_answer_was_lost_does_not_keep_the_follower_out \
    a_full_window_whose_answers_were_lost_does_not_keep_the_follower_out a_record_larger_than_the_budget_is_compared a_record_larger_than_the_budget_is_caught_up
  sed -i 's/self\.flow\.silence_allowed(bytes)/self.flow.silence_allowed(0)/' $N
  must_fail 'the time a slow link needs' 'no session in 15 s' a_slow_link_does_not_keep_the_follower_out
  sed -i 's/log_end < from\.max(comparison\.acknowledged)/log_end < from/' $N
  must_fail 'the one record that is missing' 'it has a session' a_leader_that_ends_below_the_mark_gets_no_session
  sed -i 's/acknowledged_there: compare_from < mark,/acknowledged_there: true,/' $M
  must_fail 'the look at the mark' 'it has no session' a_leader_that_ends_at_the_mark_gets_its_session
  sed -i 's/^        let alone = fenced_range\.is_none();$/        let alone = fenced_range.is_none() \&\& self.connector.is_some();/' $N
  # Either of the two ends such a session. The check alone is enough:
  sed -i 's/^            let _ = follower\.cmd_tx\.try_send(FollowerCmd::DropConnection);$/            let _ = \&follower.cmd_tx;/' $N
  git diff --stat crates; git diff crates > both.patch
  git checkout -q -- crates
  sed -i 's/^            let _ = follower\.cmd_tx\.try_send(FollowerCmd::DropConnection);$/            let _ = \&follower.cmd_tx;/' $N
  cargo test --locked $RUN one_epoch > out.txt 2>&1 && echo "ok: the check alone ends the session that was there first" || { tail -n 40 out.txt; echo "THE CHECK ALONE IS NOT ENOUGH"; bad=1; }
  git checkout -q -- crates; git apply both.patch; touch $N
  must_fail 'the session that was there first' 'LOST:' one_epoch_with_a_follower_that_connects_first
  RUN="-p vtop-broker --test replica_fencing"
  sed -i 's/^            (Some(settled), None) => self\.take_waiting_leader_lineage_locked(settled\.epoch),$/            (Some(_), None) => {}/' $M
  must_fail 'the history that waited' 'cut at 3' a_cut_below_a_kept_suffix_takes_the_leaders_history
  # The third review.
  RUN="-p vtop-broker --test kept_dispute_crash_sweep"
  sed -i 's/^            (_, Some(held)) if held\.from >= offset => {$/            (_, Some(held)) if held.from > u64::MAX - 1 \&\& held.from >= offset => {/' $M
  must_fail 'the error of a cut that left the dispute' 'WRONG EPOCH' a_refused_write_in_a_cut_below_the_dispute_leaves_no_record_under_the_wrong_epoch
  sed -i 's/^        if dispute\.epoch != epoch {$/        if dispute.epoch != epoch || reaches <= dispute.from {/' $M
  must_fail 'the dispute settled above the end of the log' 'WRONG EPOCH' a_refused_write_in_a_cut_below_the_dispute_leaves_no_record_under_the_wrong_epoch \
    a_refused_clear_at_the_start_after_such_a_cut_leaves_no_record_under_the_wrong_epoch
  RUN="-p vtop-broker --test started_twice"
  sed -i '/^ *compare &= reply\.stream_id != vtop_protocol::REPLICA_COMPARE_STREAM;$/d' $N
  must_fail 'the look at the stream it answers on' 'run.connected(AWAY)' a_follower_of_an_older_release_gets_its_session
  RUN="-p vtop-node --bin vtop-node"
  sed -i 's/self\.current()\.session_status(range)/self.current().status(range).map(|s| vtop_broker::replication::SessionStatus { compare_from: s.local_committed_offset, durable: s.next_offset, acknowledged_there: false })/' $D
  must_fail 'the candidate that passes it on' 'a_candidate_passes_a_comparison_on' a_candidate_passes_a_comparison_on_to_its_follower
  sed -i 's/^    if config\.lease\.is_none() {$/    if config.lease.is_none() || true {/' $D
  must_fail 'the stored mark' 'a_leader_with_a_lease_stores_its_mark' a_leader_with_a_lease_stores_its_mark_while_it_leads ;;
speed)
  cat .github/speed_test.rs >> crates/vtop-broker/tests/started_twice.rs
  cargo test --release --locked -p vtop-broker --test started_twice -- --ignored --nocapture 2>&1 | tee out.txt | grep -E 'SPEED|^test result|panicked|^error'
  grep -q '^test result: ok' out.txt || { tail -n 60 out.txt; bad=1; } ;;
esac
exit $bad
