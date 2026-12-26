# Take one part out at a time; each test named must fail. First all of them must pass.
set -u
bad=0
with_all() { # cargo arguments, tests
  cargo test --locked --no-fail-fast $1 > out.txt 2>&1 || { tail -n 80 out.txt; exit 1; }
  shift
  for t in "$@"; do grep -Eq "^test (.*::)?$t ... ok" out.txt && echo "passes with all parts: $t" || { echo "DID NOT RUN: $t"; exit 1; }; done
}
must_fail() { # cargo arguments, part, message, tests
  local args=$1 part=$2 message=$3; shift 3
  test -n "$(git diff crates)" || { echo "NOTHING WAS TAKEN OUT: $part"; bad=1; return; }
  echo "== without $part"; git diff crates | grep '^[-+] '
  timeout 1500 cargo test --locked --no-fail-fast $args > out.txt 2>&1
  grep -E "^error" -A6 out.txt | head -40
  for t in "$@"; do grep -Eq "^test (.*::)?$t ... FAILED" out.txt && echo "ok: fails without $part: $t" || { echo "DOES NOT FAIL WITHOUT $part: $t"; bad=1; }; done
  grep -qE "$message" out.txt && echo "ok: says $message" || { echo "FAILS FOR ANOTHER REASON WITHOUT $part"; tail -n 60 out.txt; bad=1; }
  grep -E '^test .*FAILED$|panicked' -A4 out.txt | cut -c1-400 | head -60
}
back() { git checkout -q -- crates; }
J=crates/vtop-broker/src/fencing_epochs.rs
N=crates/vtop-broker/src/replication/network.rs
D=crates/vtop-node/src/data_node.rs
UNIT="-p vtop-broker --lib -- the_highest_epoch_is_known a_refused_lineage the_log_is_looked_at"
WIRE="-p vtop-broker --test caught_up_epochs a_follower_t"
DISK="-p vtop-broker --test epoch_journal_full_disk cannot_tell_its_highest_epoch"
OLD="-p vtop-broker --test replica_version_handshake an_older_replica_does_not_tell"
NODE="-p vtop-node --bin vtop-node known_epochs_tests"
BESIDE="-p vtop-node --bin vtop-node an_agent_that_waits_for_its_own_replica"
beside=an_agent_that_waits_for_its_own_replica_leaves_the_threads_to_other_work
unit=the_highest_epoch_is_known_where_the_entries_do_not_name_it
damaged=a_refused_lineage_leaves_the_highest_epoch_unknown
log=the_log_is_looked_at_only_where_no_epoch_is_filed
cut=a_follower_tells_an_epoch_that_the_fence_took_out_of_its_history
none=a_follower_tells_that_it_knows_no_epoch_only_if_that_is_so
unread=a_follower_that_cannot_read_its_leaders_history_says_that_it_cannot_tell
holds=a_follower_tells_the_epoch_it_holds_after_its_leader_sent_no_history
owes=a_replica_that_owes_a_journal_write_cannot_tell_its_highest_epoch
old=an_older_replica_does_not_tell_its_highest_epoch
leader=a_leader_tells_an_epoch_that_its_history_does_not_name
follower=a_follower_tells_an_epoch_that_its_history_does_not_name
noleader=a_leader_without_a_usable_history_cannot_tell
nofollower=a_follower_without_a_usable_history_cannot_tell
with_all "$UNIT" $unit $damaged $log
with_all "$WIRE" $cut $none $unread $holds
with_all "$DISK" $owes
with_all "$OLD" $old
with_all "$BESIDE" $beside
with_all "$NODE" $leader $follower $noleader $nofollower

sed -i 's/^\( *let named = named\.max(\)self\.leader_lineage_epoch());$/\1None);/' $J
must_fail "$UNIT" "the leader's history beside the journal" 'highest_epoch: Some\(20\)' $unit $log
must_fail "$WIRE" "the leader's history beside the journal (wire)" 'highest_epoch: AtLeast\(20\)' $cut
must_fail "$NODE" "the leader's history beside the journal (both roles)" 'right: AtLeast\(8\)' $leader $follower; back
sed -i 's/^\( *highest_epoch: \)(!self\.lineage_refused)\.then_some(named\.unwrap_or(0)),$/\1Some(named.unwrap_or(0)),/' $J
must_fail "$UNIT" "the note that the file was refused" 'highest_epoch: Some\(18\)' $damaged
must_fail "$WIRE" "the note that the file was refused (wire)" 'left: 18$' $unread; back
sed -i '/^ *self\.lineage_refused &= written\.is_err();$/d' $J
must_fail "$UNIT" "the end of that note" 'right: Some\(21\)' $damaged; back
sed -i 's/^\( *if known\.epoch_starts\.is_empty() \)&& holds_records() {$/\1\&\& holds_records() \&\& held.load(Ordering::SeqCst) == u64::MAX {/' $J
must_fail "$UNIT" "the look at the records" 'records of whom' $log
must_fail "$WIRE" "the look at the records (wire)" 'highest_epoch: AtLeast\(18\)' $none
must_fail "$NODE" "the look at the records (both roles)" 'left: AtLeast\(3\)' $noleader $nofollower; back
sed -i 's/^\( *if \)known\.epoch_starts\.is_empty() && holds_records() {$/\1holds_records() \&\& known.epoch_starts.is_empty() {/' $J
must_fail "$UNIT" "the journal before the log" 'the log is not looked at' $log; back
sed -i 's/^\( *known\.highest_epoch = known\.highest_epoch\.\)map(|epoch| epoch\.max(held));$/\1filter(|_| held < u64::MAX);/' $J
must_fail "$UNIT" "the epoch it holds" 'right: Some\(3\)' $log
must_fail "$WIRE" "the epoch it holds (wire)" 'highest_epoch: AtLeast\(18\)' $holds; back
sed -i 's/^\( *if \)health\.is_broken() || health\.write_pending() {$/\1health.write_pending() {/' $J
must_fail "$NODE" "the look at the mark of a broken history" 'right: Unknown' $noleader $nofollower; back
sed -i 's/^\( *if health\.is_broken() \)|| health\.write_pending() {$/\1{/' $J
must_fail "$DISK" "the look at a write that is owed" 'follower' $owes; back
sed -i 's/^\( *\)answer_stream = known\.highest_epoch\.stream();$/\1let _ = known.highest_epoch.stream();/' $N
must_fail "$WIRE" "the number in the answer" 'highest_epoch: NotTold' $cut $none $unread $holds; back
sed -i 's/^\( *\)if stream_id == vtop_protocol::REPLICA_HIGHEST_EPOCH_STREAM {$/\1if stream_id < u64::MAX {/' $N
must_fail "$WIRE" "the question before the number" 'left: \(20, ' $cut; back
sed -i '/^ *vtop_protocol::REPLICA_HIGHEST_EPOCH_STREAM => Self::NotTold,$/d' $N
must_fail "$OLD" "the reader's look for its own mark" 'highest_epoch: AtLeast\(75' $old; back
sed -i '/^ *vtop_protocol::REPLICA_HIGHEST_EPOCH_UNKNOWN => Self::Unknown,$/d' $N
must_fail "$WIRE" "the reader's look for cannot tell" 'highest_epoch: AtLeast\(18446744073709551615\)' $none $unread; back
sed -i 's/^\( *\)self\.current()\.known_epochs(range)$/\1self.current().epoch_history(range).map(|epoch_starts| vtop_broker::replication::ReplicaEpochs { epoch_starts, highest_epoch: vtop_broker::replication::HighestEpoch::Unknown })/' $D
must_fail "$NODE" "the switch passing it on to others" 'to itself, and to others' $leader $follower; back
sed -i 's/^\( *\)\.and_then(|view| view\.highest_epoch())$/\1.and_then(|view| view.epoch_starts().last().map(|last| last.epoch))/' $D
must_fail "$NODE" "the switch passing it on to the node itself" 'to itself, and to others' $leader $follower; back
sed -i 's/^\( *\)beside_the_runtime(|| self\.0\.highest_epoch())$/\1self.0.highest_epoch()/' crates/vtop-node/src/lease_agent.rs
must_fail "$BESIDE" "the step aside from the runtime" 'highest_epoch' $beside; back
exit $bad
