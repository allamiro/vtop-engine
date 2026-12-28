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
 ("the rows of failed tries are judged by themselves", [(EN, "_ if held.is_some() => {", "_ if held.is_some() && rec.batch_id.is_empty() => {")],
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
  ["an_older_committed_batch_does_not_count_beside_one_that_waits"]),
 ("a committed row that is older counts for the file", [(SH, "(row.state == BatchState::Verified && self.is_proven_by(&by))", "(!row.batch_id.is_empty() && self.is_proven_by(&by))")],
  ["an_older_row_counts_only_while_it_is_verified"]),
 ("the tries are not closed before the commit", [(OW, "        let ids = self.late.tries_over(rec);\n", "        let mut ids = self.late.tries_over(rec);\n        ids.clear();\n")],
  ["a_failed_row_is_closed_before_the_batch_is_committed"]),
 ("no digest is borrowed from another try", [(LA, "            || start_position(&failed.progress_start) != 0\n", "            || start_position(&failed.progress_start) >= 0\n")],
  ["a_try_without_a_digest_is_told_by_one_with_the_same_object"]),
 ("an older row holds a range by its pages", [(SH, "        let is_proven = of.is_proven_by(by);\n", "        let is_proven = of.is_proven_by(by) || of.same_start(by) == Some(true);\n")],
  ["other_bytes_between_the_same_pages_are_not_held", "an_older_row_holds_a_range_only_with_a_proof"]),
 ("a whole file is not held by the rows its digest goes on from", [(SH, "filter(|by| of.is_same_prefix(by) && !by.is_apart);", "filter(|by| of.is_same_prefix(by) && by.at.1.is_empty());")],
  ["a_whole_file_is_held_by_the_rows_its_digest_goes_on_from", "a_deleted_file_is_truncated_while_its_batches_wait"]),
 ("held ranges are counted as owed", [(OW, "owed.filter(|owed| !late.holds(&owed.window)).count()", "owed.filter(|owed| !late.holds(&owed.window) || true).count()")],
  ["a_file_that_cannot_be_opened_while_its_batches_wait"]),
 ("a held range that cannot be read is reported", [(OW, "            && !self.late.holds(&owed.window)\n        {", "        {")],
  ["a_file_that_cannot_be_opened_while_its_batches_wait"]),
 ("a held range whose file is gone is owed", [(OW, "            _ if self.late.holds(window) => {", "            _ if self.late.holds(window) && window.source().is_empty() => {")], ["a_file_deleted_while_its_re_reads_are_on_their_way"]),
 ("a held range whose re-read was refused is given up", [(OW, "                _ if self.late.holds(&window) => {", "                _ if self.late.holds(&window) && path.is_empty() => {")], ["a_deleted_file_is_truncated_while_its_batches_wait"]),
 ("a held range is open for what is above it", [(OW, "                && !late.holds(of)\n", "")], ["an_owed_range_is_open_unless_a_batch_that_waits_holds_it"]),
 ("the files of the rows that wait can be deleted", [(LA, "        self.keep_file_of(&RecordedWindow::from_row(rec));\n", "        self.release_file_of(&RecordedWindow::from_row(rec));\n")],
  ["a_running_engine_does_not_delete_the_file_of_a_batch_that_waits"]),
 ("a file is let go of though a row that waits has the place", [(LA, "        if !self.late.has_place(window) {\n", "        if !self.late.has_place(window) || true {\n")],
  ["a_running_engine_does_not_delete_the_file_of_a_batch_that_waits"]),
 ("a start lets go of the files of the rows that wait", [(EN, "self.owed.closes(window) || self.late.has_place(window);", "self.owed.closes(window);")],
  ["a_running_engine_does_not_delete_the_file_of_a_batch_that_waits"]),
 ("a start is not told of the file of a row that waits", [(EN, "                    files.range_waits(&window.start, &window.end);\n", "                    let _ = &window;\n")],
  ["what_a_file_that_is_gone_held_above_what_waits_is_named"]),
 ("a renamed file whose re-read is owed is not waited for", [(LA, "                        && !self.owed.holds(&window) => {}", "                        && (!self.owed.holds(&window) || true) => {}")],
  ["a_renamed_file_that_could_not_be_opened_is_read_to_its_end"]),
 ("an unknown topic id is taken for the same", [(LA, "&& Shown::of(&row.rec).same_start(&by) == Some(true)", "&& Shown::of(&row.rec).same_start(&by) != Some(false)")],
  ["an_unknown_topic_id_shows_nothing"]),
 ("a good batch is given up for the pages", [(LA, "        self.proven_archived_since(rec).await\n", "        Ok(self.archived_since(rec).await? != Archived::No)\n")],
  ["a_good_batch_is_not_given_up_for_other_bytes_behind_the_same_page"]),
 ("a good batch waits for ever because of a bad copy", [(LA, "if !has_bad_copy && (is_read_again", "if (is_read_again")],
  ["a_good_batch_is_not_given_up_for_a_bad_copy"]),
 ("a good batch is given up for a copy nobody looked at", [(LA, "digest.filter(|_| known.good.is_none())", "digest.filter(|_| known.good.is_none() && rec.batch_id.is_empty())")],
  ["a_good_batch_is_not_given_up_for_a_bad_copy"]),
 ("a copy has to pass more than a commit", [(EN, "            if self.may_replace(rec, check.result) {\n", "            if check.result == crate::scrub::ScrubResult::Ok {\n")],
  ["a_copy_in_a_store_that_confirms_the_size_alone"]),
 ("a size is enough for a batch whose content was confirmed", [(EN, "            if self.may_replace(rec, check.result) {\n", "            if self.may_commit_on(check.result) {\n")],
  ["a_batch_whose_content_was_confirmed_is_not_given_up_for_a_size"]),
 ("a row that was read again is committed too", [(LA, "let is_read_again = row.is_some_and(|row| row.unread.is_empty());", "let is_read_again = row.is_some_and(|row| row.unread.is_empty() && row.unit.is_empty());")],
  ["a_file_deleted_after_its_re_reads_failed_at_the_upload"]),
 ("a file that was written again is told by its pages", [(SH, "let is_later = by.at > of.at && !is_rewritten && is_of_one_file;", "let is_later = by.at > of.at && is_of_one_file;")],
  ["a_file_that_was_written_again_is_not_told_by_its_pages"]),
 ("one source is asked about at a time", [(LA, "const SOURCES_AT_ONCE: usize = 4;", "const SOURCES_AT_ONCE: usize = 1;")],
  ["a_question_that_hangs_keeps_no_other_source_waiting"]),
 ("a start asks about every row", [(LA, "(waited < self.limits.at_start).then_some(", "(waited * 0 < self.limits.at_start).then_some(")],
  ["a_start_against_a_store_that_never_answers", "a_batch_is_asked_about_for_as_long_as_its_size_takes"]),
 ("a spool is not set back for a batch that was not read", [(EN, "                        self.set_back_for_unread(&rec).await;\n", "")],
  ["a_rewritten_file_and_a_store_that_cannot_be_read_at_the_start"]),
 ("a file is always set back for a batch that was not read", [(EN, "matches!(stays_at(&*self.store, rec, through).await, Ok(true))", "matches!(stays_at(&*self.store, rec, None).await, Ok(true))")],
  ["the_same_and_a_store_that_cannot_be_read_at_the_start"]),
]
NEW = [
 ("a refused re-read of what is held is counted", [(OW, "            held = self.late.of(&source_type).any(|of| of.source() == path);", "            held = self.late.of(&source_type).any(|of| of.source() == path && path.is_empty());")], ["a_file_is_refused_again_when_no_failed_range_is_open"]),
 ("the digest of a range read again below the position proves the rows below it", [(SH, "filter(|by| of.is_same_prefix(by) && !by.is_apart);", "filter(|by| of.is_same_prefix(by));")],
  ["a_whole_file_is_held_by_the_rows_its_digest_goes_on_from"]),
 ("a range read again below the position proves the rows below it on the way", [(SH, "leads_up && !by.is_apart && is_of_one_file && of.same_start(by) == Some(true)", "leads_up && is_of_one_file && of.same_start(by) == Some(true)")],
  ["a_whole_file_is_held_by_the_rows_its_digest_goes_on_from"]),
 ("a batch holds a range that had other bytes", [(SH, "(!is_other).then(||", "(!is_other || true).then(||")],
  ["a_range_is_not_held_by_other_bytes_between_the_same_pages"]),
 ("nothing tells that a file held other bytes below the same end", [(OW, "(Some(a), Some(b)) if a != b)", "(Some(a), Some(b)) if a != b && a == b)")],
  ["a_batch_that_waits_does_not_hold_a_range_that_had_other_bytes"]),
 ("the pages of a file that was made at another time count", [(SH, "Some(is_same) => *is_same,", "Some(_) => true,")],
  ["the_pages_count_for_files_that_were_made_at_the_same_time"]),
 ("the pages of a file that nobody knows the time of are a proof", [(SH, "if !is_proven && same_birth.is_none() {", "if !is_proven && same_birth.is_none() && by.at.1.is_empty() {")],
  ["the_pages_count_for_files_that_were_made_at_the_same_time", "a_start_marks_a_try_that_only_the_pages_tell_of", "a_running_engine_marks_a_try_that_only_the_pages_tell_of"]),
 ("a row without a birth time shows nothing", [(SH, "None => !is_known,", "None => false,")],
  ["the_pages_count_for_files_that_were_made_at_the_same_time", "a_start_marks_a_try_that_only_the_pages_tell_of", "a_running_engine_marks_a_try_that_only_the_pages_tell_of"]),
 ("a row of a deleted file leads up to one of the new file", [(SH, "let is_of_one_file = *same_birth != Some(false);", "let is_of_one_file = *same_birth != Some(false) || !by.at.1.is_empty();")],
  ["the_pages_count_for_files_that_were_made_at_the_same_time"]),
 ("a start closes a try without the mark", [(EN, "if let Some(owed::Proof::Pages(by)) = &held {", "if let (Some(owed::Proof::Pages(by)), true) = (&held, rec.batch_id.is_empty()) {")],
  ["a_start_marks_a_try_that_only_the_pages_tell_of"]),
 ("the running engine closes a try without the mark", [(OW, "Some((Holds::Verified, Proof::Pages(by))) => Some(by),", "Some((Holds::Verified, Proof::Pages(by))) => Some(by).filter(|by| by.is_empty()),")],
  ["a_running_engine_marks_a_try_that_only_the_pages_tell_of"]),
 ("the running engine leaves such a try open", [(OW, "Some((Holds::Verified, Proof::Pages(by))) => Some(by),", "Some((Holds::Verified, Proof::Pages(by))) if by.is_empty() => Some(by),\n                Some((Holds::Verified, Proof::Pages(_))) => continue,")],
  ["a_running_engine_marks_a_try_that_only_the_pages_tell_of"]),
 ("a bad batch is retired without the mark", [(LA, "patch_of_retired(rec, proof.not_proven_by());\n        if let Err(e) = self.write_superseded(rec, &patch).await {\n            tracing::warn!(batch_id = id, error = %e, \"could not retire a VERIFIED batch whose range was archived again; tried again\");\n            return self.late.put_off(id);\n        }\n        count_superseded(rec);\n        if", "patch_of_retired(rec, None);\n        if let Err(e) = self.write_superseded(rec, &patch).await {\n            return self.late.put_off(id);\n        }\n        count_superseded(rec);\n        if")],
  ["a_bad_batch_is_marked_when_only_the_pages_say_that_it_is_archived"]),
 ("a bad batch that only the pages hold is said to be done", [(LA, "            owed::say_without_proof(rec, by);\n        } else {\n", "            owed::say_without_proof(rec, by);\n        }\n        {\n")],
  ["a_bad_batch_is_marked_when_only_the_pages_say_that_it_is_archived"]),
 ("the running engine closes such a try without a WARN", [(OW, "                        say_without_proof(row, by);\n", "                        let _ = by;\n")],
  ["a_running_engine_marks_a_try_that_only_the_pages_tell_of"]),
]
if "--two-files" in sys.argv:
    CASES = [case for case in CASES if any(p in (EN, OW) for p, _, _ in case[1])]
CASES = NEW if "--first" in sys.argv else CASES
PL = "crates/vtop-cli/src/archive_place.rs"
AC = "crates/vtop-cli/src/archive_check.rs"
SC = "crates/vtop-cli/src/scrub.rs"
# The parts of the second commit. A name with its module where two tests share it.
REST = [
 ("a batch on a disk that is away is missing, for the engine", [(PL, "    if check.result != ScrubResult::Missing {\n", "    if check.result != ScrubResult::Missing || !rec.batch_id.is_empty() {\n")],
  ["late::a_disk_that_is_not_mounted_is_no_answer", "a_verified_batch_waits_for_the_disk"]),
 ("a batch on a disk that is away is missing, for a scrub", [(SC, "(ScrubResult::Missing, Some(store)) = (check.result, store) {", "(ScrubResult::Missing, Some(store)) = (check.result, store.filter(|_| row.record.batch_id.is_empty())) {")],
  ["a_scrub_of_a_disk_that_is_away_finds_nothing_missing"]),
 ("a file's object on a disk that is away does not exist", [(AC, "            crate::archive_place::is_here(store.as_ref(), backend.as_ref(), uri).await?;\n", "            let _ = crate::archive_place::is_here(store.as_ref(), backend.as_ref(), uri).await;\n")],
  ["archive_check::tests::a_disk_that_is_not_mounted_is_no_answer"]),
 ("a bad object that a committed batch shares is no ERROR", [(LA, "            if of_row.as_ref() != Some(&object) && !is_committed_copy(rec, &row) {", "            if !is_committed_copy(rec, &row) {")],
  ["a_committed_batch_that_shares_the_bad_object"]),
 ("two bad objects of one range are no ERROR", [(LA, "            if of_row.as_ref() != Some(&object) && !is_committed_copy(rec, &row) {", "            if of_row.as_ref() != Some(&object) {")],
  ["a_range_whose_two_objects_are_bad_is_named"]),
 ("the file of a bad object that is committed is not kept", [(LA, "        self.late.remove(id);\n        keep_file(adapter, &window, true);\n", "        self.let_go(adapter, id);\n")],
  ["a_committed_batch_that_shares_the_bad_object"]),
 ("a disk that hangs is asked again", [(LA, "        if self.left_behind.available_permits() == 0 {", "        if self.left_behind.available_permits() == 0 && rec.batch_id.is_empty() {")],
  ["a_disk_that_hangs_is_not_asked_again"]),
 ("a question that is left behind is not counted", [(LA, "        if let Ok(place) = Arc::clone(&self.left_behind).try_acquire_owned() {", "        if let Ok(place) = Ok::<_, ()>(()) {")],
  ["a_mount_that_hangs_is_not_asked_for_ever"]),
 ("nothing says what a batch waits for", [(LA, "        let Some(row) = row.filter(|row| row.since.elapsed() >= self.late.say_after) else {", "        let Some(row) = row.filter(|row| row.unit.is_empty()) else {")],
  ["nothing_is_committed_past_a_failed_range_below", "a_file_that_cannot_be_opened_while_its_batches_wait", "a_renamed_file_that_could_not_be_opened_is_read_to_its_end"]),
 ("it is said at once", [(LA, "        let Some(row) = row.filter(|row| row.since.elapsed() >= self.late.say_after) else {", "        let Some(row) = row else {")],
  ["nothing_is_committed_past_a_failed_range_below"]),
 ("a renamed file that is not open is said to be read again", [(LA, "                    let why = if is_not_open {", "                    let why = if is_not_open && window.source().is_empty() {")],
  ["a_renamed_file_that_could_not_be_opened_is_read_to_its_end"]),
 ("the batches that wait are not counted", [(LA, "                .set(waiting);", "                .set(waiting * 0);")],
  ["a_verified_batch_waits_for_the_disk"]),
]
if "--rest" in sys.argv:
    CASES = REST
    CMD = CMD[:CMD.index("--")] + ["--test", "archive_not_mounted"] + CMD[CMD.index("--"):] + [
        "archive_check::tests::a_disk", "archive_place::tests::", "a_verified_batch_waits_for_the_disk", "a_scrub_of_a_disk"]
for arg in sys.argv:
    if arg.startswith("--part="):
        i, n = map(int, arg[7:].split("/")); CASES = CASES[i::n]
if "--check" in sys.argv:
    for name, edits, _ in CASES:
        for p, a, b in edits:
            assert open(p).read().count(a) == 1, (name, p, open(p).read().count(a))
    sys.exit("every edit applies: 0" and 0)
bad = []
# With every part in, each named test passes. Or its failure below shows nothing.
r = subprocess.run(CMD, capture_output=True, text=True); out = r.stdout + r.stderr
red = sorted({t for _, _, want in CASES for t in want if f"{t} ... ok" not in out})
red += [l.split()[1] for l in out.splitlines() if l.endswith("... FAILED")]
if red or r.returncode:
    print(r.stdout[r.stdout.find("\nfailures:"):][:12000] or out[-6000:]); sys.exit(f"not green with every part in: {red}")
print("with every part in:", [l for l in out.splitlines() if l.startswith("test result")])
sys.stdout.flush()
for name, edits, want in CASES:
    kept = {p: open(p).read() for p, _, _ in edits}
    for p, a, b in edits:
        s = open(p).read(); assert s.count(a) == 1, (name, s.count(a)); open(p, "w").write(s.replace(a, b))
    # Alone, and beside the others: a test can notice a part only while others run.
    alone = CMD[:CMD.index("--") + 1] + want
    outs = []
    for cmd in [alone, CMD] if "--first" in sys.argv else [alone]:
        r = subprocess.run(cmd, capture_output=True, text=True); outs.append(r.stdout + r.stderr)
    for p, s in kept.items(): open(p, "w").write(s)
    print("=" * 20, name)
    for how, out in zip(("alone", "beside the others"), outs):
        print("-", how)
        if "test result:" not in out:
            print(out[-3000:]); bad.append(name); break
        for line in out.splitlines():
            if line.endswith("FAILED") or line.startswith("test result"): print(line)
        for test in want:
            block = out.split(f"{test} stdout ----", 1)
            failed = f"{test} ... FAILED" in out
            print("--", test, "failed" if failed else "PASSED")
            if failed and len(block) > 1: print(block[1][:1500])
            if not failed: bad.append((name, test))
    sys.stdout.flush()
print("parts taken out:", len(CASES), "not shown:", bad)
sys.exit(bool(bad))
