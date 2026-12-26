#!/bin/bash
# The new tests on the engine as it was before the change. Green when each fails for the fault.
set -uo pipefail
git checkout -q HEAD^^ -- crates/vtop-cli/src/engine.rs crates/vtop-cli/src/engine/owed.rs
(cd crates/vtop-adapters/src && git checkout -q HEAD^^ -- rotated.rs lost_range.rs syslog_spool_source.rs)
# What the old engine does not have: the settings and counts that the new tests look at.
python3 .github/scratch/old_tests.py
cargo test -p vtop-cli --no-default-features --lib --locked --no-fail-fast -- source_matrix::owed 2>&1 | tee old.log | grep -E "^error|^test |panicked|^  (left|right)|not closed|given up" 
git checkout -q HEAD -- crates
bad=0
want() { grep -qE -- "$1" old.log || { echo "NOT SEEN: $1"; bad=1; }; }
for t in the_row_of_a_recognised_copy_is_closed_by_a_commit_that_is_tried_again the_row_of_a_recognised_copy_is_closed_by_a_range_archived_late \
  the_row_of_a_recognised_copy_that_was_owed_is_closed a_short_file_written_anew_that_fails_at_the_same_byte_is_archived a_range_whose_directory_cannot_be_listed_is_archived_later \
  the_row_of_a_copy_that_is_closed_while_the_engine_starts_is_closed the_row_of_a_recognised_copy_whose_object_is_gone_is_closed \
  the_row_of_a_copy_whose_mount_is_away_for_a_while_is_closed; do
  want "^test .*$t \.\.\. FAILED"
done
want '^test .*a_failed_row_that_begins_below_the_byte_its_file_is_resumed_at_is_closed \.\.\. ok'
want 'not closed'
want 'File: given up'
exit $bad
