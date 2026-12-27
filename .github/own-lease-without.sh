# Take one part out at a time; each test named must fail. First all of them must pass.
set -u
bad=0
with_all() { # cargo arguments, tests
  cargo test --locked --no-fail-fast $1 > out.txt 2> err.txt || { tail -n 80 out.txt err.txt; bad=1; }
  shift
  for t in "$@"; do grep -Eq "^test (.*::)?$t \.\.\. ok" out.txt && echo "passes with all parts: $t" || { echo "DID NOT RUN: $t"; bad=1; }; done
}
must_fail() { # cargo arguments, part, message, tests
  local args=$1 part=$2 message=$3; shift 3
  test -n "$(git diff crates)" || { echo "NOTHING WAS TAKEN OUT: $part"; bad=1; return; }
  echo "== without $part"; git diff crates | grep '^[-+] '
  timeout 1500 cargo test --locked --no-fail-fast $args > out.txt 2> err.txt
  grep -E "^error" -A6 err.txt | head -40
  # Without stderr, whose log lines can split the line "test ... FAILED".
  for t in "$@"; do grep -Eq "^test (.*::)?$t \.\.\. FAILED" out.txt && echo "ok: fails without $part: $t" || { echo "DOES NOT FAIL WITHOUT $part: $t"; bad=1; }; done
  cat out.txt err.txt | grep -E "$message" > /dev/null && echo "ok: says $message" || { echo "FAILS FOR ANOTHER REASON WITHOUT $part"; tail -n 60 out.txt err.txt; bad=1; }
  grep -E '^test .*FAILED$|panicked' -A4 out.txt | cut -c1-400 | head -60
}
back() { git checkout -q -- crates; }
swap() { # file, text, text that takes its place; the first must be there once
  python3 - "$@" <<'P' || bad=1
import sys
p, a, b = sys.argv[1:]
s = open(p).read()
if s.count(a) != 1:
    sys.exit(f"NOT THERE ONCE: {a}")
open(p, "w").write(s.replace(a, b))
P
}
U=crates/vtop-node/src/lease_agent/used_epochs.rs
G=crates/vtop-node/src/lease_agent/led_grant.rs
L=crates/vtop-node/src/lease_agent.rs
W=crates/vtop-node/src/promotion_crash_sweep/inherited_record.rs
O="-p vtop-node --bin vtop-node"
ALL="$O used_epochs"
ONE="$O lease_deadline"
LED="$O led_grant"
SWEEP="$O with_a_restart_within_the_lease"
quick=a_leader_killed_and_started_again_leads_before_its_old_lease_runs_out
used=a_node_does_not_go_on_under_a_lease_whose_epoch_was_used
clock=a_clock_that_jumped_costs_one_epoch
never=a_node_waits_for_a_lease_that_it_never_led_under
setback=a_clock_that_was_set_back_makes_no_grant_a_known_one
again=a_grant_that_could_not_be_written_down_is_written_later
young=a_leader_with_a_young_grant_waits_for_the_end_of_its_lease
loops=a_leader_that_crashes_again_and_again_takes_one_epoch_for_a_lease_length
few=a_restarted_leader_without_a_majority_renews_nothing
unread=a_grant_that_cannot_be_read_counts_as_a_young_one
less=a_restarted_leader_that_holds_less_takes_no_epoch
setting=a_changed_lease_length_costs_one_epoch_or_the_rest_of_the_old_lease
attested=an_attested_leader_that_is_restarted_takes_a_new_epoch_too
nohistory=an_attested_leader_without_a_history_does_not_use_a_known_epoch
later=a_restarted_node_without_a_history_uses_an_attestation_with_the_next_epoch
named=an_attested_leader_that_holds_less_does_not_wait_for_the_others
twice=a_node_restarted_within_its_lease_does_not_lead_twice_under_one_epoch
silent=metadata_keeps_no_verdict_of_a_node_that_did_not_ask
old=a_grant_is_old_once_metadata_renewed_it_a_lease_later
alone=a_restarted_leader_of_one_replica_waits_for_the_end_of_its_old_lease
paused=a_restarted_leader_waits_if_the_process_before_may_be_paused
only=only_the_grant_that_was_written_down_is_the_one
pending=a_grant_without_a_recorded_promotion_is_not_written_down
boot=only_a_process_of_this_boot_is_known_to_be_gone
unknown=a_boot_id_that_cannot_be_read_is_not_known
cut=a_write_that_fails_or_is_cut_short_names_no_other_grant
sweep1=a_crash_at_every_step_with_a_restart_within_the_lease_loses_no_record_v1
sweep2=a_crash_at_every_step_with_a_restart_within_the_lease_loses_no_record_v2
with_all "$ALL" $quick $used $clock $young $loops $few $unread $less $setting $attested $nohistory $later $named $twice $silent $old $never $setback $again $paused
with_all "$LED" $only $pending $cut $boot $unknown
with_all "$ONE" $alone
with_all "$SWEEP" $sweep1 $sweep2

asks='        // An attestation first, as before a request.
'
once='let at_once = is_old && is_gone && !gives_way;'
swap $U "$once" 'let at_once = is_old && !gives_way;'
must_fail "$ALL" "the look who led under the old lease" 'left: ' $paused $never $setback; back
which='promotion.and_then(|line| text.strip_prefix(line.as_bytes()))'
any='promotion.and_then(|line| text.split_at_checked(text.len().saturating_sub(37)).filter(|_| !line.is_empty()).map(|(_, boot)| boot))'
swap $G "$which" "$any"
must_fail "$ALL" "the look which grant is written down" 'left: ' $paused; back
swap $G "$which" "$any"
must_fail "$LED" "the look which grant is written down, in the file alone" 'panicked' $only; back
swap $G '        if of == format!("{boot}\n").as_bytes() {' '        if of.len() == format!("{boot}\n").len() {'
must_fail "$O the_process_before_may_be_paused" "the look at the boot id" 'left: ' $paused; back
swap $G '        if of == format!("{boot}\n").as_bytes() {' '        if of.len() == format!("{boot}\n").len() {'
must_fail "$LED" "the look at the boot id, in the file alone" 'left: IsGone' $boot; back
swap $G '            return Before::NoBootId;' '            return Before::IsGone;'
must_fail "$ALL" "the wait without a boot id" 'left: ' $paused; back
swap $G '    (!id.is_nil()).then_some(id)' '    Some(id)'
must_fail "$LED" "the refusal of an empty boot id" 'panicked' $unknown; back
swap $G 'reported_at_ms={reported_at_ms} \' 'reported_at_ms={} \'
swap $G 'reported_apply_index={reported_apply_index} boot=",' 'reported_apply_index={} boot=",'
swap $G 'grant.granted_at_ms, grant.granted_apply_index
    ))' 'grant.granted_at_ms, grant.granted_apply_index, reported_at_ms.min(&0), reported_apply_index.min(&0)
    ))'
must_fail "$LED" "the promotion in the file" 'panicked' $only; back
swap $G '    else {
        return None;
    };
    Some(' '    else {
        return Some(String::new());
    };
    Some('
must_fail "$LED" "the wait for the recorded promotion" 'unwrap_err' $pending; back
swap $L '                        self.write_down_the_grant(fencing_epoch);
' ''
must_fail "$ALL" "the grant that is written down" 'precondition|a leader without a wait' $quick $clock $young; back
swap $U '        if led.is_done(fencing_epoch)' '        if self.writes_led_grant.is_some()'
must_fail "$ALL" "the second try to write it down" 'a leader without a wait for the old lease' $again; back
swap $U "$asks" "        if self.used_epochs.basis == Basis::NotAsked {
            self.used_epochs.cleared = Some(fencing_epoch);
            return Ok(OwnLease::GoesOn);
        }
$asks"
must_fail "$ALL" "the question about a lease that it found" 'a leader without a wait for the old lease' $quick $used $clock $young $few $nohistory $twice; back
swap $U '        let Some(probe) = self.others_to_ask() else {
            return Ok(OwnLease::GoesOn);' '        let Some(probe) = self.others_to_ask() else {
            return Ok(OwnLease::IsReplaced(None));'
must_fail "$ONE" "the wait of a range with one replica" 's: too early' $alone; back
swap $U "$once" 'let at_once = is_gone && !gives_way;'
must_fail "$ALL" "the age of the grant" 'epochs in [0-9]+ leases' $young $loops $setting; back
swap $U "$once" 'let at_once = false && is_old && is_gone && !gives_way;'
must_fail "$ALL" "the new epoch at once" 'a leader without a wait for the old lease' $quick $clock $setting $attested; back
swap $U 'lease_ms(lease).saturating_mul(2)' 'lease_ms(lease)'
must_fail "$ALL" "the renewal a lease later" 'granted and not renewed' $old $young $loops; back
swap $L 'LeaseDecision::Renew { .. } if own_lease != OwnLease::GoesOn => {' 'LeaseDecision::Renew { .. } if matches!(own_lease, OwnLease::IsReplaced(_)) => {'
must_fail "$ALL" "the end of the renewals" 'left: ' $young $few $unread; back
gives='self.used_epochs.others_hold_more && self.promoter.attestation_here().await.is_none();'
swap $U "$gives" 'false;'
must_fail "$ALL" "the way for the others that hold more" 'left: |B and C are a majority' $less; back
swap $U "$gives" 'self.used_epochs.others_hold_more;'
must_fail "$ALL" "the look for an attestation before it gives way" 'left: ' $named; back
swap $U '            // lead under it yet. So a refusal is no verdict on the epoch.
            self.promoter.unasked_epoch = Some(fencing_epoch);
' ''
must_fail "$ALL" "the silence about a refusal under a lease that it found" 'QuorumUnavailable' $silent; back
swap $U '                self.promoter.unchecked_epoch = Some(fencing_epoch);
            }
            let stands' '            }
            let stands'
must_fail "$ALL" "the mark on a lease that was found and not checked" 'left: ' $later; back
swap $U '            self.used_epochs.basis = basis;
            if basis' '            if basis'
must_fail "$ALL" "the way on under a grant that nobody followed" 'NobodySawIt' $twice; back
swap $U "$once" 'let at_once = (grant.is_none() || is_old && is_gone) && !gives_way;'
must_fail "$ALL" "the wait when metadata does not say" 'left: ' $unread; back
swap $W ' && grant.epoch_to > used)' ' && grant.epoch_to > used.min(0))'
# Not v2: the marker of A's term starts elsewhere than B's record, and that shows the two apart.
must_fail "$SWEEP" "the question in the crash sweep" 'broke the sequence' $sweep1; back
M=crates/vtop-meta/src/state.rs
final=a_promotion_report_fills_the_holders_record_and_an_established_one_is_final
with_all "-p vtop-meta --lib promotion_report" $final
swap $M '            return reject(MetadataError::invalid_transition(format!(
                "epoch {fencing_epoch} is already recorded as established' '            let _ = reject(MetadataError::invalid_transition(format!(
                "epoch {fencing_epoch} is already recorded as established'
must_fail "-p vtop-meta --lib promotion_report" "the refusal of a second promotion" 'a second promotion under one grant' $final; back
look=a_look_that_nobody_serves_leaves_the_next_request_as_it_was
with_all "-p vtop-meta --lib a_look_that" $look
swap crates/vtop-meta/src/transport/admin.rs 'from_epoch, limit, false)' 'from_epoch, limit, true)'
must_fail "-p vtop-meta --lib a_look_that" "the read of a grant that does not count" 'a grant' $look; back
exit $bad
