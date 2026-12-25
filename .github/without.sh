# Take one part of the change out at a time; the tests named must fail.
set -uo pipefail
F=crates/vtop-broker/src/fencing_epochs.rs
L=crates/vtop-broker/src/lib.rs
bad=0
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
B="-p vtop-broker --test journal_limits"
sed -i 's/^        self\.held\.store(self\.entries\.len() as u64, Ordering::SeqCst);$//' $F
must_fail 'the count of epochs' "$B" the_fill_is_what_the_journals_hold
sed -i 's/^        self\.entries\.fetch_add(1, Ordering::SeqCst);$//' $L
must_fail 'the count of new producers' "$B" the_fill_is_what_the_journals_hold
sed -i 's/^            entries: Arc::new(AtomicU64::new(entries)),$/            entries: Arc::new(AtomicU64::new(0)),/' $L
must_fail 'the count at the start' "$B" the_fill_is_what_the_journals_hold a_full_producer_journal_refuses_the_next_producer_and_the_next_leader
sed -i 's/^        if let Some(fill) = self\.view\.journal_fill() {$/        if let Some(fill) = None {/' crates/vtop-node/src/observe.rs
must_fail "a candidate's gauge" '-p vtop-node every_role_exports' every_role_exports_how_full_its_journals_are
C=crates/vtop-observe/src/certificates.rs
O="-p vtop-observe --lib certificates"
sed -i 's/^        let ends: Vec<i64> = certificates.iter().filter_map(not_after).collect();$/        let ends: Vec<i64> = certificates.iter().take(1).filter_map(not_after).collect();/' $C
must_fail 'the rest of a chain' "$O" the_gauge_has_the_first_end_of_a_file
sed -i 's/^            \.min();$/            .last();/' $C
must_fail 'the first end of all that was loaded' "$O" a_renewed_file_does_not_hide_the_certificate_still_in_use
sed -i 's/^        if left > WARN_BEFORE {$/        if left > 0 {/' $C
must_fail 'the warning before the end' "$O" a_certificate_is_warned_about_from_14_days_before_its_end a_certificate_near_its_end_is_said_again_and_again
sed -i 's/^        let unread = (unread > 0)\.then/        let unread = false.then/' $C
must_fail 'the line about an unreadable date' "$O" a_certificate_without_a_readable_date_is_said_and_changes_nothing_else
sed -i 's/^            for warning in self\.due(unix_now()) {$/            for warning in self.due(0) {/' $C
must_fail 'the daily reminder' "$O" a_certificate_near_its_end_is_said_again_and_again
sed -i '/^ *certificates::loaded(Plane::Metrics, /d; s/^use crate::certificates::{self, Part, Plane};$//' crates/vtop-observe/src/server.rs
must_fail 'the report of the endpoint' "$O" the_metrics_endpoint_reports_what_it_loaded
sed -i '/^    certificates::loaded(plane, /d' crates/vtop-node/src/tls.rs
must_fail 'the report of the planes' '-p vtop-node --test certificates_end' a_metadata_group_stops_when_its_certificates_end_until_it_is_restarted_with_new_ones
T=crates/vtop-node/src/data_node/certificate_tests.rs
sed -i 's/^    files\.issue(SELF, end);$/    files.issue(SELF, end + 86_400);/; s/^    files\.issue(LIVE_PEER, end);$/    files.issue(LIVE_PEER, end + 86_400);/' $T
must_fail 'the end of the certificates' '-p vtop-node a_stream_outlives' a_stream_outlives_its_certificates_until_a_restart_and_then_needs_new_ones
H=crates/vtop-node/src/wedged_range/full_history.rs
sed -i 's/^    let named = cluster\.last_established();$/    let named = LOST;/; /^    assert_eq!(named, last\.node);$/d' $H
must_fail 'the last established leader' '-p vtop-node the_last_established' the_last_established_leader_holds_what_was_acknowledged_and_the_longest_log_does_not
sed -i '/^    cluster\.remove_history(named);$/d' $H
must_fail 'the files that are moved away' '-p vtop-node full_history' a_full_epoch_history_leaves_the_range_without_a_leader
exit $bad
