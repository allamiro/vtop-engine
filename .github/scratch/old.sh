#!/bin/bash
# old.sh REF: the new tests fail on REF, for the loss. Green when they do.
set -uo pipefail
here=$PWD; git worktree add -q "/tmp/old-$1" "$1" && cd "/tmp/old-$1" || exit 1
python3 "$here/.github/scratch/on_old_code.py" "$here" || exit 1
export CARGO_TARGET_DIR=/tmp/target
cargo test -p vtop-adapters --lib --locked -- lost_tests 2>&1 | tee adapters.log | grep -v "^   Compiling" | tail -40
cargo test -p vtop-cli --no-default-features --lib --locked --no-fail-fast -- source_matrix 2>&1 | tee table.log | grep -v "^   Compiling" | grep -vE "^source_matrix" | tail -400
bad=0
want() { grep -qE -- "$2" "$1" || { echo "NOT SEEN in $1: $2"; bad=1; }; }
want adapters.log 'lines: said .*truncated.*again: Err'
want adapters.log 'whole files: said .*truncated.*again: Err'
for t in a_failed_range_committed_past_while_its_file_was_closed a_failed_range_whose_file_cannot_be_opened_once \
  many_failed_ranges_whose_files_cannot_be_opened_once a_failed_range_whose_directory_is_closed_once \
  a_failed_range_whose_rotated_file_cannot_be_opened_at_a_start a_failed_range_whose_file_fails_one_read \
  a_file_is_not_deleted_before_a_range_left_behind_is_archived a_row_from_before_a_truncation_does_not_stand_for_the_range \
  a_range_left_behind_is_archived_in_parts_and_each_part_once a_file_with_a_range_that_was_given_up_is_not_deleted; do
  want table.log "^test .*$t \.\.\. FAILED"
done
for s in File WholeFile SyslogSpool; do want table.log "CommittedPastWhileUnreadable / $s \| Outcome \{ lost: \[\"failed\"\], lost_after_restart: \[\"failed\"\]"; done
want table.log '^test .*a_range_that_was_read_again_and_committed_is_retired \.\.\. ok'
exit $bad
