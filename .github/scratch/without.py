"""Each part taken out alone: the tests named for it have to fail, and
everything compiles. A part with no test named for it is only reported."""
import subprocess, sys
EN = "crates/vtop-cli/src/engine.rs"
LA = "crates/vtop-cli/src/engine/late.rs"
OW = "crates/vtop-cli/src/engine/owed.rs"
SH = "crates/vtop-cli/src/engine/shown.rs"
CMD = ["cargo", "test", "-p", "vtop-cli", "--no-default-features", "--lib", "--locked", "--no-fail-fast", "--",
       "source_matrix::", "engine::late::", "engine::shown::", "a_copy_is_not_resumed_above_a_lost_range::lines"]
CASES = [
 ("no answer is taken for a bad object, as before", [(EN, "crate::scrub::ScrubResult::Unreadable => Recheck::Unreadable,", "crate::scrub::ScrubResult::Unreadable => Recheck::Failed,")],
  ["batches_that_cannot_be_read_back_are_committed_once_they_can_be", "a_store_that_answers_for_some_keys_only"]),
 ("the rows of failed tries are judged by themselves", [(EN, "_ if is_held => {", "_ if is_held && rec.batch_id.is_empty() => {")],
  ["a_start_commits_batches_whose_re_reads_failed"]),
 ("nothing looks below a row", [(LA, "        if let Some(why) = self.is_open_below(&window, pass).await {\n            return Err(why);\n        }\n", "        let _ = self.is_open_below(&window, pass).await;\n")],
  ["nothing_is_committed_past_a_failed_range_below"]),
 ("a row held above a late one waits for its source", [(EN, "if self.late.below(&rec) {", "if self.late.below(&rec) && rec.batch_id.is_empty() {")],
  ["a_store_that_answers_for_some_keys_only"]),
 ("the digest of a covered object is not recorded", [(EN, "object_sha256: object_checksum.clone().filter(|_| self.is_covered),", "object_sha256: object_checksum.clone().filter(|_| self.is_covered && batch_id.is_empty()),")],
  ["a_file_deleted_after_its_re_reads_failed_at_the_upload"]),
 ("a failed row that is covered is let go of", [(EN, "                    if self.is_covered {\n", "                    if self.is_covered && batch_id.is_empty() {\n")],
  ["a_file_deleted_after_its_re_reads_failed_at_the_upload"]),
 ("a committed row that is older counts", [(OW, "by.at > of.at || row.state == BatchState::Verified);", "by.at > of.at || !row.batch_id.is_empty());")],
  ["a_copy_is_not_resumed_above_a_lost_range::lines_on_sqlite", "a_failed_row_that_was_let_go_of_is_named"]),
 ("a committed row that is older counts for the file", [(SH, "(row.state == BatchState::Verified && self.is_proven_by(&by))", "(!row.batch_id.is_empty() && self.is_proven_by(&by))")],
  ["an_older_row_counts_only_while_it_is_verified"]),
 ("the tries are not closed before the commit", [(OW, "        let ids = self.late.tries_over(rec);\n", "        let mut ids = self.late.tries_over(rec);\n        ids.clear();\n")],
  ["a_failed_row_is_closed_before_the_batch_is_committed"]),
 ("no digest is borrowed from another try", [(LA, "            || start_position(&failed.progress_start) != 0\n", "            || start_position(&failed.progress_start) >= 0\n")],
  ["a_try_without_a_digest_is_told_by_one_with_the_same_object"]),
 ("a refused re-read of what is held is counted", [(OW, "            held = self.late.of(&source_type).any(|of| of.source() == path);", "            held = self.late.of(&source_type).any(|of| of.source() == path && path.is_empty());")], ["a_deleted_file_is_truncated_while_its_batches_wait"]),
 ("an older row holds a range by its pages", [(SH, "        let is_proven = of.is_proven_by(by);\n", "        let is_proven = of.is_proven_by(by) || of.same_start(by) == Some(true);\n")],
  ["other_bytes_between_the_same_pages_are_not_held", "an_older_row_holds_a_range_only_with_a_proof"]),
 ("a whole file is not held by the rows its digest goes on from", [(SH, "    let of_the_end = by.iter().filter(|by| of.is_same_prefix(by));", "    let of_the_end = by.iter().filter(|by| of.is_same_prefix(by) && by.at.1.is_empty());")],
  ["a_whole_file_is_held_by_the_rows_its_digest_goes_on_from", "a_deleted_file_is_truncated_while_its_batches_wait"]),
 ("held ranges are counted as owed", [(OW, "owed.filter(|owed| !late.holds(&owed.window)).count()", "owed.filter(|owed| !late.holds(&owed.window) || true).count()")],
  ["a_file_that_cannot_be_opened_while_its_batches_wait"]),
 ("a held range that cannot be read is reported", [(OW, "            && !self.late.holds(&owed.window)\n        {", "        {")],
  ["a_file_that_cannot_be_opened_while_its_batches_wait"]),
 ("a held range whose file is gone is owed", [(OW, "            _ if self.late.holds(window) => {", "            _ if self.late.holds(window) && window.source().is_empty() => {")], ["a_file_deleted_while_its_re_reads_are_on_their_way"]),
 ("a held range whose re-read was refused is given up", [(OW, "                _ if self.late.holds(&window) => {", "                _ if self.late.holds(&window) && path.is_empty() => {")], ["a_deleted_file_is_truncated_while_its_batches_wait"]),
 ("a held range is open for what is above it", [(OW, "                && !late.holds(of)\n", "")], ["an_owed_range_is_open_unless_a_batch_that_waits_holds_it"]),
 ("the files of the rows that wait can be deleted", [(LA, "        self.late.push(rec, at_hold);\n        self.keep_file_of(&RecordedWindow::from_row(rec));\n", "        self.late.push(rec, at_hold);\n        self.release_file_of(&RecordedWindow::from_row(rec));\n")],
  []),
 ("a file is let go of though a row that waits has the place", [(LA, "        if !self.late.has_place(window) {\n", "        if !self.late.has_place(window) || true {\n")], []),
 ("a row that was read again is committed too", [(LA, "if row.is_some_and(|row| row.unread.is_empty()) {\n            match", "if row.is_some_and(|row| row.unread.is_empty() && row.unit.is_empty()) {\n            match")],
  ["a_file_deleted_after_its_re_reads_failed_at_the_upload"]),
 ("a file that was written again is told by its pages", [(SH, "        let is_later = by.at > of.at && !is_rewritten;", "        let is_later = by.at > of.at;")],
  ["a_file_that_was_written_again_is_not_told_by_its_pages"]),
 ("one source is asked about at a time", [(LA, "const SOURCES_AT_ONCE: usize = 4;", "const SOURCES_AT_ONCE: usize = 1;")],
  ["a_question_that_hangs_keeps_no_other_source_waiting"]),
 ("a start asks about every row", [(LA, "(waited < self.limits.at_start).then_some(", "(waited * 0 < self.limits.at_start).then_some(")],
  ["a_start_against_a_store_that_never_answers", "a_batch_is_asked_about_for_as_long_as_its_size_takes"]),
]
if "--check" in sys.argv:
    for name, edits, _ in CASES:
        for p, a, b in edits:
            assert open(p).read().count(a) == 1, (name, p, open(p).read().count(a))
    sys.exit("every edit applies: 0" and 0)
bad = []
for name, edits, want in CASES:
    kept = {p: open(p).read() for p, _, _ in edits}
    for p, a, b in edits:
        s = open(p).read(); assert s.count(a) == 1, (name, s.count(a)); open(p, "w").write(s.replace(a, b))
    r = subprocess.run(CMD, capture_output=True, text=True); out = r.stdout + r.stderr
    for p, s in kept.items(): open(p, "w").write(s)
    print("=" * 20, name)
    if "test result:" not in out:
        print(out[-3000:]); bad.append(name); continue
    for line in out.splitlines():
        if line.endswith("FAILED") or line.startswith("test result"): print(line)
    for test in want:
        block = out.split(f"{test} stdout ----", 1)
        failed = f"{test} ... FAILED" in out
        print("--", test, "failed" if failed else "PASSED")
        if failed and len(block) > 1: print(block[1][:1500])
        if not failed: bad.append((name, test))
    sys.stdout.flush()
print("not shown:", bad)
sys.exit(bool(bad))
