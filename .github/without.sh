# The new tests on the old code, and without one part of the change at a time.
set -uo pipefail
bad=0
must_fail() { # part, words, cargo arguments, tests...
  part=$1 want=$2 args=$3; shift 3
  test -n "$(git diff HEAD -- crates)" || { echo "NOTHING WAS TAKEN OUT: $part"; bad=1; return; }
  timeout 1800 cargo test --locked $args --no-fail-fast > out.txt 2>&1
  echo "== without $part"; grep -E '^test |^error' out.txt
  if grep -Eq '^error(\[E[0-9]+\])?: ' out.txt && ! grep -q '^running ' out.txt; then grep -E -A8 '^error' out.txt | head -40; echo "DOES NOT COMPILE: $part"; bad=1; return; fi
  for t in "$@"; do grep -Eq "^test (.*::)?$t ... FAILED" out.txt && echo "ok: $t fails" || { echo "PASSES WITHOUT $part: $t"; bad=1; }; done
  grep -F "$want" out.txt | cut -c1-500 | sort -u | head -8; grep -qF "$want" out.txt || { tail -n 80 out.txt; echo "FAILS FOR ANOTHER REASON: $part"; bad=1; }
}
back() { git checkout -q HEAD -- crates; }
LOG="-p vtop-log --test unfinished_marker"
NODE="-p vtop-node --bin vtop-node range_open_sweep"
git checkout -q origin/main -- crates/vtop-log/src
must_fail 'the change in the log (main)' 'the next open deleted' "$LOG" a_cut_finished_late_never_takes_records_acknowledged_since a_retention_is_finished_before_the_range_opens a_marker_that_reads_differently_the_second_time_does_not_open_the_range
must_fail 'the change in the log (main), at the node' 'this replica acknowledged records up to' "$NODE" a_node_does_not_start_on_a_cut_whose_marker_it_could_not_read
sed -i 's/for mark_stored in \[false, true\]/for mark_stored in [true]/' crates/vtop-node/src/data_node/range_open_sweep.rs
must_fail 'the change in the log (main), at the node with the mark stored' 'mark stored: true' "$NODE" a_node_does_not_start_on_a_cut_whose_marker_it_could_not_read
back
sed -i 's/^    match unfinished\.or(catalog\.retention_intent\.as_ref()) {$/    match unfinished.or(catalog.retention_intent.as_ref()).filter(|_| false) {/' crates/vtop-log/src/segment_set.rs
must_fail 'the check after discovery' 'unfinished' "$LOG" a_marker_that_reads_differently_the_second_time_does_not_open_the_range
back
python3 - <<'P'
p='crates/vtop-broker/src/committed_floor.rs'; s=open(p).read()
a="    if !env.storage.exists(path).map_err(failed)? {\n        return Ok(Ok(None));"; assert s.count(a)==1
s=s.replace(a,"    let _ = failed;\n    if !env.storage.exists(path).unwrap_or(false) {\n        return Ok(Ok(None));")
a="    let bytes = env.storage.read(path).map_err(failed)?;"; assert s.count(a)==1
s=s.replace(a,"    let Ok(bytes) = env.storage.read(path) else {\n        return Ok(Ok(None));\n    };")
open(p,'w').write(s)
P
must_fail 'the error of the mark' 'started below its mark' "$NODE" a_mark_that_cannot_be_read_is_not_taken_for_an_absent_one
# The second half of that test, about a whole log.
python3 - <<'P'
p='crates/vtop-node/src/data_node/range_open_sweep.rs'; s=open(p).read()
a="        for entry in &trace {\n            sim.restore(&short);"; assert s.count(a)==1
open(p,'w').write(s.replace(a,"        for entry in &trace[..0] {\n            sim.restore(&short);"))
P
must_fail 'the error of the mark, on a whole log' 'cut acknowledged records' "$NODE" a_mark_that_cannot_be_read_is_not_taken_for_an_absent_one
back
sed -i 's/read_lineage(env, &lineage_path(&path))?;/read_lineage(env, \&lineage_path(\&path)).unwrap_or(None);/' crates/vtop-broker/src/fencing_epochs.rs
must_fail 'the error of the lineage' 'left: None' "-p vtop-broker --lib fencing_epochs" an_open_whose_read_fails_does_not_lose_the_lineage
back
python3 - <<'P'
p='crates/vtop-broker/src/fencing_epochs.rs'; s=open(p).read()
a="break_marker.at_open = break_marker.read()?;"; assert s.count(a)==1
s=s.replace(a,"break_marker.at_open = break_marker.read().unwrap_or_else(|error| Some(error.to_string()));")
a="marker.read().unwrap_or_else(|_| marker.at_open.clone())"; assert s.count(a)==1
s=s.replace(a,"marker.read().unwrap_or_else(|error| Some(error.to_string()))")
open(p,'w').write(s)
P
must_fail 'the error of the broken mark' 'panicked' "-p vtop-broker --lib fencing_epochs" a_break_mark_that_cannot_be_read_is_not_a_reason
must_fail 'the error of the broken mark, at a candidate' 'built with the mark unread' "-p vtop-node --bin vtop-node stream_wait" a_leader_is_not_built_without_reading_the_mark_of_a_broken_history
back
sed -i 's/marker.read().unwrap_or_else(|_| marker.at_open.clone())/marker.read().unwrap_or(None)/' crates/vtop-broker/src/fencing_epochs.rs
must_fail 'what the open read of the mark' 'panicked' "-p vtop-broker --lib fencing_epochs" a_break_mark_that_cannot_be_read_is_not_a_reason
back
exit $bad
