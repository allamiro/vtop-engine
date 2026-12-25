"""Each part of the fix taken out alone: the tests named for it have to fail, for
the reason given (a text of the failure), and nothing may fail to compile."""
import subprocess, sys
FS = "crates/vtop-adapters/src/file_source.rs"
EN = "crates/vtop-cli/src/engine.rs"
OW = "crates/vtop-cli/src/engine/owed.rs"
SQ = "crates/vtop-state/src/sqlite_store.rs"
A = ["cargo", "test", "-p", "vtop-adapters", "--lib", "--locked", "--no-fail-fast", "--", "lost_tests"]
C = ["cargo", "test", "-p", "vtop-cli", "--no-default-features", "--lib", "--locked", "--no-fail-fast", "--", "source_matrix"]
S = ["cargo", "test", "-p", "vtop-state", "--lib", "--locked", "--no-fail-fast", "--", "sqlite_passes_the_state_store_battery"]
P = S[:-1] + ["sqlite_reads_what_is_committed_over_a_range_by_its_path"]
MI = "crates/vtop-adapters/src/file_source/missing.rs"
CASES = [
 ("the archive asked at a start, not the position", C,
  [(EN, "_ if self.committed_past(&rec) && owed::is_judged(&rec.source_type) => {", "_ if self.committed_past(&rec) && rec.batch_id.is_empty() => {")],
  {"a_range_left_behind_is_archived_and_the_position_stays": "no source_committed row at 0",
   "ranges_left_behind_are_archived_one_after_the_other_over_restarts": "panicked"}),
 ("the ledger's rows as proof where the file is gone", C,
  [(EN, "_ => self.settled(&rec).await?,", "_ => owed::Settled::No,")],
  {"a_range_that_was_read_again_is_retired_without_its_file": "panicked"}),
 ("a file that cannot be opened is tried again", C,
  [(OW, "Some(Reached::Unopenable(why)) => why.to_string(),", "Some(Reached::Unopenable(_)) => return false,")],
  {"a_file_that_can_be_read_again_needs_no_restart": "panicked",
   "a_failed_range_whose_file_cannot_be_opened_once": "refused: 1"}),
 ("the row says where its file resumes", C,
  [(EN, "record.resume = resume.cloned();", "let _ = resume;")],
  {"a_range_left_behind_is_archived_and_the_position_stays": "Some(60)"}),
 ("the position is carried through a chain", C,
  [(OW, "let at = row.resumes_from();", "let at = &row.progress_end;")],
  {"ranges_left_behind_are_archived_one_after_the_other_over_restarts": "panicked"}),
 ("only rows written after the range failed", C,
  [(OW, "missing.is_empty() || written <= failed", "missing.is_empty() || written <= (\"\", \"\")"),
   (OW, "if (&row.created_at, &row.batch_id) <= (&rec.created_at, &rec.batch_id) {", "if row.batch_id.is_empty() {")],
  {"the_same_bytes_written_again_are_archived_again": "left: 1"}),
 ("no delete before the rows are judged", C,
  [(EN, "            self.keep_file_of(&RecordedWindow::from_row(rec));\n", "            let _ = rec;\n")],
  {"a_file_is_not_deleted_before_a_range_left_behind_is_archived": "panicked"}),
 ("the delete asks for missing ranges", C,
  [(FS, "if self.is_needed(path, &candidate) {", "if self.is_needed(path, &candidate) && path.is_empty() {")],
  {"a_file_is_not_deleted_before_a_range_left_behind_is_archived": "panicked",
   "a_file_with_a_range_that_was_given_up_is_not_deleted": "start 1"}),
 ("the same, in the adapter", A,
  [(FS, "if self.is_needed(path, &candidate) {", "if self.is_needed(path, &candidate) && path.is_empty() {")],
  {"a_delete_waits_for_a_range_that_is_not_archived": "kept",
   "a_file_with_a_range_that_was_given_up_is_kept_and_named_once": "kept"}),
 ("an I/O error does not cost the descriptor", A,
  [(FS, "let same = held.judge(content, min_len, start, tail.as_ref())?;", "let same = held.judge(content, min_len, start, tail.as_ref()).unwrap_or(false);")],
  {"an_io_error_at_the_hand_back_does_not_give_the_range_up": "panicked"}),
 ("an I/O error is not called a truncation", A,
  [(FS, "if let Some(error) = unknown {", "if let Some(error) = unknown.filter(|_| path.is_empty()) {")],
  {"an_io_error_at_the_hand_back_does_not_give_the_range_up": "truncated"}),
 ("an I/O error in the middle of a re-read", A,
  [(FS, "            if matches!(error, VtopError::Io(_)) {\n                let rotated", "            if matches!(error, VtopError::Io(_)) && path.is_empty() {\n                let rotated")],
  {"an_io_error_keeps_the_descriptor_a_range_is_read_again_from": "panicked"}),
 ("a re-read that fails after the hand-back: open rows", C,
  [(OW, "let rows = match self.store.list_incomplete_batches().await {", "let rows = match self.store.list_failed_batches().await {")],
  {"a_range_whose_re_read_fails_is_archived_without_a_restart": "left: 0",
   "a_failed_range_whose_file_fails_one_read": "refused: 1"}),
 ("a re-read that fails after the hand-back: no delete", C,
  [(OW, "                Some(Reached::Same(_) | Reached::Unopenable(_)) => {\n                    keep_file(adapter, &window, false);\n", "                Some(Reached::Same(_) | Reached::Unopenable(_)) => {\n")],
  {"a_range_whose_re_read_fails_is_archived_without_a_restart": "deleted too early"}),
 ("another first page", C,
  [(OW, "if of == range && same_start != Some(false) && (same_end(row) || same_object) {", "if of == range && (same_end(row) || same_object) {")],
  {"an_equal_last_page_does_not_stand_for_another_file": "panicked"}),
 ("a file that cannot be opened is not gone", C,
  [(OW, "Some(Reached::Unopenable(why)) => Settled::Unknown(why),", "Some(Reached::Unopenable(_)) => Settled::Yes,")],
  {"a_start_that_cannot_open_the_file_leaves_its_rest_to_the_next": "panicked"}),
 ("no try at a stop", C,
  [(OW, "        if self.shutting_down {\n            return outcomes;", "        if self.shutting_down && force != force {\n            return outcomes;")],
  {"a_stop_leaves_what_is_owed_to_the_next_start": "tried"}),
 ("a forced pass has an end", C,
  [(OW, "&& Instant::now() >= until {\n                self.owed.put_back", "&& !force && Instant::now() >= until {\n                self.owed.put_back")],
  {"a_forced_pass_does_not_go_on_with_a_store_that_takes_nothing": "one was tried"}),
 ("no promise without a row", C,
  [(OW, "    if rows.is_empty() {\n        \". The state", "    if rows.len() > 1_000 {\n        \". The state")],
  {"a_range_with_no_row_is_not_promised_to_the_next_start": "panicked"}),
 ("new names before a file is called gone", C,
  [(OW, "        Some(Reached::Gone) => !was_gone,\n        Some(Reached::Other { .. }) => true,", "        Some(Reached::Gone) => !was_gone && was_gone,\n        Some(Reached::Other { .. }) => false,")],
  {"a_file_renamed_after_its_directory_was_listed_is_found": "panicked"}),
 ("the first bytes of the file that is there", A,
  [(MI, "then.is_none_or(|(then, (_, head))| then.matches_head(head))", "then.is_none_or(|(then, (_, head))| head.len() as u64 != then.len || then.matches_head(head))")],
  {"a_file_with_a_range_that_was_given_up_is_kept_and_named_once": "panicked"}),
 ("the names are kept", A,
  [(FS, "Some(names) => names.of(path, &self.paths, inode),", "Some(_) => rotated::named(path, &self.paths, inode),")],
  {"names_are_listed_once_and_again_when_asked_for": "panicked"}),
 ("the ledger is asked by the path", P,
  [(SQ, "ORDER BY +rowid DESC LIMIT 1", "ORDER BY rowid DESC LIMIT 1")],
  {"sqlite_reads_what_is_committed_over_a_range_by_its_path": "idx_batches_state"}),
 ("a pause after a re-read that failed", C,
  [(OW, "            owed.next += earlier.pause;\n", "")],
  {"a_range_whose_re_read_always_fails_holds_nothing_up": "the file at the path waits"}),
 ("since when, over the hand-backs", C,
  [(OW, "                    self.owed.handed_back.insert(&window, owed);\n", "                    let _ = window;\n")],
  {"a_range_whose_re_read_always_fails_holds_nothing_up": "panicked"}),
 ("counted once over the hand-backs", C,
  [(OW, "            owed.reported |= earlier.reported;\n", "")],
  {"a_range_whose_re_read_always_fails_holds_nothing_up": "left: "}),
 ("a re-read that its source goes on trying is counted", C,
  [(OW, "        self.report_failing_rereads(adapter);\n", "")],
  {"a_range_whose_re_read_always_fails_holds_nothing_up": "not counted"}),
 ("one more pass of process-once", C,
  [(EN, "paths.any(|path| *path == s.source_name)", "paths.any(|path| path.is_empty() && *path == s.source_name)")],
  {"a_failing_re_read_leaves_process_once_a_pass_for_the_file_at_the_path": "panicked"}),
 ("ranges without a row, after a re-read", C,
  [(EN, "self.owed.await_reread(window.clone(), rows);", "drop(rows);")],
  {"a_range_with_no_row_whose_re_read_fails_is_tried_again": "descriptor held: true"}),
 ("ranges without a row, at a stop", C,
  [(EN, "        self.report_owed_without_a_row().await;\n        self.shutting_down = false;", "        self.shutting_down = false;")],
  {"a_stop_names_what_it_leaves_without_a_row": "left: 0"}),
 ("what the next start reads on from is not named", C,
  [(OW, "through.is_some_and(|through| through < to)", "through.is_some_and(|through| through < to && to < 0)")],
  {"a_stop_names_what_it_leaves_without_a_row": "left: 1"}),
 ("what a start recognised is archived", C,
  [(OW, "if let Some(at) = resumed {", "if let Some(at) = resumed.filter(|_| range.1 < 0) {")],
  {"a_file_recognised_above_its_own_failed_row_is_archived": "panicked"}),
 ("a pass of process-once for each renamed file", C,
  [(EN, "if *passes <= MOST_STARVED {", "if *passes <= MOST_STARVED.min(1) {")],
  {"two_failing_re_reads_leave_process_once_a_pass_for_the_file_at_the_path": "new"}),
 ("one range for all its rows", C,
  [(OW, 'format!("{} {from}..{to}", unit_key(&window.start))', 'format!("{} {from}..{to} {:?}", unit_key(&window.start), window.batch_id)')],
  {"a_range_that_failed_three_times_is_owed_and_counted_once": "left: 3"}),
 ("the row of a range whose batch failed later on", C,
  [(OW, "            row.source_name == window.source()\n", "            row.source_name.is_empty()\n"),
   (OW, "if missing.is_empty() || through", "if through")],
  {"a_stop_does_not_deny_a_row_that_is_there": "left: 1"}),
 ("a counted range that is given up is named", C,
  [(OW, "                if owed.reported {\n                    say_given_up", "                if owed.reported && owed.pause.is_zero() {\n                    say_given_up")],
  {"a_counted_range_whose_file_is_replaced_is_given_up_aloud": "left: 0"}),
 ("the same, after a re-read", C,
  [(OW, "                        say_given_up(&window, &\"its file is gone, or is another one\");\n", "")],
  {"a_counted_range_whose_file_is_replaced_is_given_up_aloud": "left: 0"}),
 ("the byte a copy is resumed at", C,
  [(FS, "            end_byte: at,\n            content: row.archived.content.clone(),\n            tail,\n", "            end_byte: end,\n            content: row.archived.content.clone(),\n            tail: row.archived.tail.clone(),\n")],
  {"a_copy_that_fails_above_the_byte_it_is_resumed_at_is_not_taken_for_archived": 'left: ["failed"]'}),
 ("a row that begins below that byte is closed at once", C,
  [(OW, "if judged.by_another_name && !window.above_replay {", "if judged.by_another_name && window.above_replay {")],
  {"a_failed_row_that_begins_below_the_byte_its_file_is_resumed_at_is_closed": "closed by the engine",
   "a_copy_with_a_lost_range_that_was_read_and_not_archived": '"archived", "above"'}),
 ("a late row says nothing of a copy", C,
  [(SQ, "       AND progress_end_json -> '$.resume' IS NULL \\\n     ORDER BY", "     ORDER BY")],
  {"a_copy_of_a_file_with_a_range_archived_late_is_read_from_that_range_on": '"archived"'}),
 ("a late row ends no content", S,
  [(SQ, "                   AND progress_end_json -> '$.resume' IS NULL \\\n", "")],
  {"sqlite_passes_the_state_store_battery": "rc-low"}),
 ("a prune keeps the proof", S,
  [(SQ, "WHERE f.state IN ('failed', 'replay_required')", "WHERE f.state IN ('failed_not')")],
  {"sqlite_passes_the_state_store_battery": "panicked"}),
]
def apply(edits):
    for path, old, new in edits:
        with open(path) as f: text = f.read()
        if text.count(old) != 1: sys.exit(f"{path}: {text.count(old)} times: {old}")
        with open(path, "w") as f: f.write(text.replace(old, new))
def reset(): subprocess.run(["git", "checkout", "-q", "--", "crates"], check=True)
if subprocess.run(["git", "diff", "--quiet", "--", "crates"]).returncode: sys.exit("unstaged changes in crates")
dry, bad = "--dry" in sys.argv, []
for name, command, edits, tests in CASES:
    apply(edits)
    if dry: reset(); continue
    print(f"\n===== without: {name}", flush=True)
    run = subprocess.run(command, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    reset()
    failed = [l.split()[1] for l in run.stdout.splitlines() if l.startswith("test ") and l.endswith("... FAILED")]
    print(f"exit {run.returncode}; failed:", *failed, sep="\n    ", flush=True)
    ok = run.returncode == 101 and "could not compile" not in run.stdout
    for test, why in tests.items():
        full_name = next((f for f in failed if f == test or f.endswith("::" + test)), None)
        if not full_name: ok = False; print("NOT FAILED:", test); continue
        out = run.stdout.split(f"---- {full_name} stdout ----", 1)[-1].split("\n---- ", 1)[0].split("\nfailures:", 1)[0]
        print(out.strip()[:1200], flush=True)
        for part in (why,) if isinstance(why, str) else why:
            if part not in out: ok = False; print("ANOTHER REASON THAN:", part)
    if not ok: bad.append(name); print("##### NOT AS EXPECTED"); print(run.stdout[-3000:] if not failed else "")
if not dry:
    print("\nsummary:", len(CASES) - len(bad), "of", len(CASES), "as expected;", bad)
    sys.exit(bool(bad))
