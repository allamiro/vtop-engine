# The new tests on the old code, and without one part of the change at a time.
set -uo pipefail
bad=0
BASE=$(git rev-parse HEAD~2) # the marker fix, which this change stands on
git log --oneline -1 $BASE
S=crates/vtop-log/src; T="-p vtop-log --test open_reads_once"
must_fail() { # part, words, tests...
  part=$1 want=$2; shift 2
  test -n "$(git diff HEAD -- crates)" || { echo "NOTHING WAS TAKEN OUT: $part"; bad=1; return; }
  timeout 1200 cargo test --locked $T --no-fail-fast > out.txt 2>&1
  echo "== without $part"; grep -E '^test |^error' out.txt
  for t in "$@"; do grep -Eq "^test (.*::)?$t ... FAILED" out.txt && echo "ok: $t fails" || { echo "PASSES WITHOUT $part: $t"; bad=1; }; done
  grep -F "$want" out.txt | cut -c1-300 || { tail -n 80 out.txt; echo "FAILS FOR ANOTHER REASON: $part"; bad=1; }
  git checkout -q HEAD -- crates
}
git checkout -q $BASE -- $S
must_pass() { grep -Eq "^test $1 ... ok" out.txt && echo "ok: $1 passes on main too" || { echo "FAILS ON main: $1"; bad=1; }; }
must_fail 'the change (main)' 'bytes were read to open' opening_a_range_reads_it_once adopting_a_sealed_prefix_reads_it_once_and_its_last_segment_again a_range_with_a_gap_is_refused_and_not_changed too_few_open_files_is_reported_as_that_and_not_as_damage too_few_open_files_do_not_unprove_an_interrupted_roll
for t in every_damaged_byte_is_refused_or_repaired a_record_committed_while_the_range_opens_is_kept a_record_written_while_the_range_opens_is_cut_off_if_it_is_not_committed; do must_pass $t; done
python3 - <<'P'
p='crates/vtop-log/src/segment.rs'; s=open(p).read(); a="if len != inspection.actual_len || boundary != inspected {"; assert a in s
open(p,'w').write(s.replace(a,"if false && (len != inspection.actual_len || boundary != inspected) {"))
P
must_fail 'the second look at the tail' 'open_reads_once.rs' a_record_committed_while_the_range_opens_is_kept a_record_written_while_the_range_opens_is_cut_off_if_it_is_not_committed
sed -i 's/if len != inspection.actual_len || boundary != inspected {/if boundary != inspected {/' crates/vtop-log/src/segment.rs
must_fail 'the length of the tail' 'the record was not cut off' a_record_written_while_the_range_opens_is_cut_off_if_it_is_not_committed
sed -i 's/if len != inspection.actual_len || boundary != inspected {/if len != inspection.actual_len {/' crates/vtop-log/src/segment.rs
must_fail 'the boundary of the tail' 'already written: true' a_record_committed_while_the_range_opens_is_kept
python3 - <<'P'
p='crates/vtop-log/src/catalog.rs'; s=open(p).read(); a="if out_of_file_descriptors(&error)"; assert a in s
open(p,'w').write(s.replace(a,"if false && out_of_file_descriptors(&error)"))
P
must_fail 'the error for too few files' 'quarantined' too_few_open_files_is_reported_as_that_and_not_as_damage too_few_open_files_do_not_unprove_an_interrupted_roll
sed -i 's/if out_of_file_descriptors(&error)/if keep \&\& out_of_file_descriptors(\&error)/' crates/vtop-log/src/catalog.rs
must_fail 'the error for too few files, where discovery keeps nothing' 'MarkerOfAnotherRoll' too_few_open_files_do_not_unprove_an_interrupted_roll
python3 - <<'P'
p='crates/vtop-log/src/catalog.rs'; s=open(p).read(); a="matches!(error, LogError::Io { source, .. } if matches!("; assert a in s
open(p,'w').write(s.replace(a,"matches!(error, LogError::Io { source, path } if path.extension().is_some_and(|kind| kind == \"segment\" || kind == \"active\") && matches!("))
P
must_fail 'the error for too few files, at a file beside a segment' 'quarantined' too_few_open_files_is_reported_as_that_and_not_as_damage
python3 - <<'P'
import re
p='crates/vtop-log/src/segment_set.rs'; s=open(p).read(); a="first_gap(&catalog.entries)"; assert s.count(a)==2
open(p,'w').write(s.replace(a,"first_gap(&catalog.entries).filter(|_| false)"))
P
must_fail 'the look for a gap before the writes' 'refused' a_range_with_a_gap_is_refused_and_not_changed
python3 - <<'P'
p='crates/vtop-log/src/segment.rs'; s=open(p).read(); a="        if self.index_is_stale {"; assert a in s
open(p,'w').write(s.replace(a,"        if false && self.index_is_stale {"))
P
must_fail 'rebuilding the index' 'was not rebuilt' every_damaged_byte_is_refused_or_repaired
T="-p vtop-node --bin vtop-node open_report"
sed -i 's/^        large\.done();$/        let _ = large;/' crates/vtop-node/src/data_node.rs
must_fail 'the second line' 'one line before and one after' only_the_opening_of_a_large_range_is_logged_with_its_size_and_time
# What an open answers and leaves behind, against main.
cp .github/outcomes.rs crates/vtop-log/tests/zz_outcomes.rs
run() { cargo test --release --locked -p vtop-log --test zz_outcomes -- --nocapture --test-threads=1 > $1.txt 2>&1 || { grep DIFFERS $1.txt | cut -c1-400 | head -20; bad=1; }; grep -E 'CRASH STATES|CUT SHORT|DIFFERS|^test ' $1.txt | cut -c1-200; grep OUTCOME $1.txt | sed 's/^.*OUTCOME/OUTCOME/' > $1.out; }
run new
git checkout -q $BASE -- $S
run old
wc -l new.out old.out; grep -c 'OPEN ' new.out; grep -c 'ERR ' new.out; cut -d: -f2- new.out | grep -oE 'ERR [a-z ]{0,40}|OPEN|NONE|UNPROVEN [A-Za-z]*' | sort | uniq -c
test -s new.out && cmp new.out old.out && echo "SAME OUTCOMES" || { diff new.out old.out | cut -c1-400 | head -60; diff new.out old.out | grep -c '^<'; bad=1; }
exit $bad
