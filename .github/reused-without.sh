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
U=crates/vtop-node/src/lease_agent/used_epochs.rs
L=crates/vtop-node/src/lease_agent.rs
J=crates/vtop-broker/src/fencing_epochs.rs
O="-p vtop-node --bin vtop-node"
ALL="$O used_epochs"
SETS="$O wedged_range::a_"
WAITS="$O leader_waits"
REAL="$O the_real_probe_hears"
UNIT="-p vtop-broker --lib a_leader_empties"
M=crates/vtop-broker/src/replication/mod.rs
X=crates/vtop-broker/src/replication/fixed_epoch.rs
NAMED="-p vtop-broker --lib a_refused_leader_is_named"
PACE="-p vtop-broker --lib a_replica_that_keeps_to"
TOLD="-p vtop-broker --test replica_fencing a_replica_without_a_lease"
named=a_refused_leader_is_named_in_the_log_of_a_replica_without_a_lease_block
pace=a_replica_that_keeps_to_its_configured_epoch_names_the_missing_lease_block
told=a_replica_without_a_lease_block_follows_only_the_epoch_of_its_config
count=an_epoch_counts_as_used_when_a_majority_may_have_followed_it
kept=answers_are_kept_until_they_are_old_or_metadata_may_have_been_restored
cut=an_epoch_that_only_the_leaders_history_names_is_not_used_again
differs=a_replica_with_records_nobody_acknowledged_still_says_which_epochs_it_knows
climb=a_node_climbs_above_what_a_majority_may_have_followed
wrong=one_wrong_number_counts_only_while_a_replica_is_missing
attested=an_attested_leader_takes_an_epoch_above_every_one_that_is_known
slow=a_replica_that_is_too_slow_to_say_is_not_counted
disk=a_replica_that_lost_its_disk_does_not_speak_against_an_epoch
new=a_new_range_gets_its_first_leader_with_one_of_three_down
missing=a_replica_that_cannot_tell_is_waited_for_no_longer_than_the_missing_one
again=a_replica_that_cannot_tell_is_asked_again_each_round
pair=a_pair_has_a_leader_while_one_of_the_two_cannot_tell
leads=a_replica_that_cannot_tell_can_again_once_it_leads
nohistory=a_node_without_a_history_campaigns_and_uses_an_attestation_with_the_next_epoch
grows=a_range_grows_from_one_replica_to_two_and_to_three_as_documented
far=an_epoch_far_above_metadatas_is_not_climbed_to
beside=an_agent_that_waits_for_its_own_replica_leaves_the_threads_to_other_work
real=the_real_probe_hears_which_epochs_the_replicas_know
empties=a_leader_empties_a_lineage_that_cannot_be_read
with_all "$ALL" $count $kept $cut $differs $climb $wrong $attested $slow $disk $new $missing $again $pair $leads $nohistory
with_all "$SETS" $grows $far
with_all "$WAITS" $beside
with_all "$REAL" $real
with_all "$UNIT" $empties
with_all "$NAMED" $named
with_all "$PACE" $pace
with_all "$TOLD" $told

sed -i '/^ *Basis::Above(highest) if fencing_epoch <= highest => return false,$/d' $U
must_fail "$ALL" "the look at the grant" 'left: \(1, 2\)' $cut $climb $attested $disk $new; back
sed -i 's/^\( *let used = if has_a_history \)&& count\.enough {$/\1{/' $U
must_fail "$ALL" "the majority before a request" 'an epoch nobody can lead at' $slow $missing $again $attested; back
sed -i 's/^\( *let silent = \)size\.saturating_sub(with_records(0));$/\10;/' $U
must_fail "$ALL" "the replicas that were not heard" 'two of three' $count $climb $disk; back
sed -i 's/^\( *\.filter(|(answer, number)| \)answer\.holds_records() && \(\*number >= epoch)\)$/\1answer.may_vote() \&\& \2/' $U
must_fail "$ALL" "the look for records" 'left: \(0, 2\)' $count $disk; back
sed -i 's/ && telling > size - majority,$/ \&\& telling >= majority,/' $U
must_fail "$ALL" "the smaller number that a pair needs" 'no leader with node 0 damaged' $count $pair; back
sed -i 's/ && telling > size - majority,$/ \&\& telling > 0,/' $U
must_fail "$ALL" "the count of those that can tell" 'an epoch nobody can lead at' $count $missing $again; back
sed -i '/^ *\.filter(|epoch| with_records(\*epoch) + silent >= majority)$/d' $U
must_fail "$ALL" "the look at who else names it" 'A and C do not know that epoch' $count $wrong; back
sed -i 's/^\( *if used\.saturating_sub(recorded) > \)EPOCH_CLIMB_LIMIT {$/\1u64::MAX - 1 {/' $U
must_fail "$ALL" "the limit" 'panicked' $climb
must_fail "$SETS" "the limit (new range)" 'after two hours' $far; back
sed -i '/^ *&& answers\.iter()\.all(EpochAnswer::holds_records)$/d' $U
must_fail "$ALL" "hearing everybody when one holds no records" 'left: \(0, 2\)' $disk; back
sed -i 's/^\( *} else if !has_a_history \)|| self\.promoter\.attestation_here()\.await\.is_some() {$/\1{/' $U
must_fail "$ALL" "the attestation before the majority" 'the replica the operator named' $attested; back
sed -i 's/^\( *\)known\.unwrap_or(0)$/\1known.map_or(0, |_| 0)/' $U
must_fail "$ALL" "the epochs that are known under an attestation" 'panicked' $attested $nohistory; back
sed -i 's/^\( *LeaseDecision::Renew { fencing_epoch } if \)!self\.grant_stands(fencing_epoch) => {$/\1fencing_epoch == u64::MAX => {/' $L
must_fail "$ALL" "the look at a grant whose answer was lost" 'lost: true' $attested; back
sed -i 's/^\( *&& self\.unchecked_epoch == \)Some(fencing_epoch) =>$/\1Some(u64::MAX - fencing_epoch) =>/' $L
must_fail "$ALL" "the mark on a grant that was not checked" 'left: \(0, 2\)' $nohistory; back
sed -i 's/^\( *if !has_a_history && self\.promoter\.attestation_here()\.await\.is_none()\) {$/\1 \&\& recorded == u64::MAX {/' $U
must_fail "$ALL" "the campaign without a history" 'it campaigned' $nohistory; back
sed -i '/^ *self\.promoter\.recorded_replica_set = self\.read_recorded_replica_set()\.await?;$/d' $U
must_fail "$SETS" "the recorded set before the question" 'the old leader, configured with the new set' $grows; back
sed -i '/^ *self\.settle_own_epoch(fencing_epoch);$/d' $L
must_fail "$ALL" "the end of a damaged file" 'older: false' $leads; back
sed -i 's/^\( *\.any(|answer| says(answer, HighestEpoch::NotTold)\))$/\1 \&\& answer.next_offset.is_none())/' $U
must_fail "$ALL" "the look for an older release" 'older: true' $leads; back
sed -i '/^ *self\.kept\.clear();$/d' $U
must_fail "$ALL" "forgetting the answers after a restore" 'restored' $kept; back
sed -i 's/^\( *\.filter(|answer| answer\.node_uuid != me\) && answer\.number()\.is_some())$/\1)/' $U
must_fail "$ALL" "keeping only answers with a number" 'panicked' $kept; back
sed -i 's/^\( *beside_the_runtime(|| \)\(self\.0\.drop_refused_lineage(fencing_epoch)\))$/\2/' $L
must_fail "$WAITS" "the step aside from the runtime" 'drop_refused_lineage' $beside; back
python3 - <<'P'
p='crates/vtop-node/src/lease_agent.rs'
s=open(p).read()
a='''            answers.extend(answer);
            if enough(&answers) {
                break;
            }
'''
assert s.count(a)==1
open(p,'w').write(s.replace(a,'            answers.extend(answer);\n'))
P
must_fail "$REAL" "the end once there is enough" 'it waited' $real; back
sed -i 's/^\( *if self\.entries\.last()\.map(|last| last\.epoch) != Some(epoch)\) {$/\1 \&\& epoch == 0 {/' $J
must_fail "$UNIT" "the look at its own last epoch" 'not on disk yet' $empties; back
sed -i 's/^\( *let line = \)self\.newer_than_the_configured(&meta, epoch, "fence");$/\1None::<String>;/' $M
must_fail "$NAMED" "the line for a refused fence" 'fence: true' $named; back
sed -i 's/^\( *if let Some(line) = \)self\.newer_than_the_configured(meta, epoch, what) {$/\1None::<String> {/' $M
must_fail "$NAMED" "the line for a refused write" 'fence: false' $named; back
sed -i 's/^\( *let then = if \)meta\.reads_the_lease {$/\1true {/' $M
must_fail "$TOLD" "the reason in the refusal" 'Retry once it catches up' $told; back
sed -i 's/^\(const SAID_AGAIN_AFTER: Duration = Duration::from_secs(\)60);$/\10);/' $X
must_fail "$PACE" "the pace of the line" 'left: Some' $pace; back
exit $bad
