"""Each part of the change taken out alone: the tests named for it have to fail, for
the reason given (a text of the failure), and nothing may fail to compile."""
import subprocess, sys
O, E = "crates/vtop-cli/src/engine/owed.rs", "crates/vtop-cli/src/engine.rs"
C = ["cargo", "test", "-p", "vtop-cli", "--no-default-features", "--lib", "--locked", "--no-fail-fast", "--", "source_matrix::owed"]
A = ["cargo", "test", "-p", "vtop-adapters", "--no-default-features", "--lib", "--locked", "--no-fail-fast", "--", "file_source::lost_tests"]
R = A[:-1] + ["rotated::"]
U = A[:-1] + ["file_source::reused_tests"]
N = "crates/vtop-adapters/src/rotated.rs"
F = "crates/vtop-adapters/src/file_source.rs"
LISTED = "a_directory_that_cannot_be_listed_does_not_give_the_range_up"
RETRY = "the_row_of_a_recognised_copy_is_closed_by_a_commit_that_is_tried_again"
LATE = "the_row_of_a_recognised_copy_is_closed_by_a_range_archived_late"
START = "the_row_of_a_copy_that_is_closed_while_the_engine_starts_is_closed"
OBJECT = "the_row_of_a_recognised_copy_whose_object_is_gone_is_closed"
BELOW = "all_rows_below_the_byte_a_closed_copy_is_resumed_at_are_closed"
REFUSED = "rows_that_a_start_could_not_close_are_closed_later"
MOUNT = "the_row_of_a_copy_whose_mount_is_away_for_a_while_is_closed"
HANGS = "a_ledger_that_hangs_is_asked_once_for_the_rows_to_close"
TURNS = "rows_to_close_take_turns_when_a_pass_has_no_time_for_all"
CLAIMED = "a_row_that_another_engine_claimed_is_not_closed"
COPY = "the_row_of_a_recognised_copy_is_closed_after_a_commit_that_was_a_copy"
CONTENTS = "a_range_that_failed_with_two_contents_is_owed_for_each"
AGAIN = "a_range_whose_file_was_written_again_between_its_pages_is_named"
LATER = "a_range_of_another_content_is_named_by_a_later_pass"
PUT_BACK = "a_range_whose_file_was_put_back_is_named_and_closed_later"
BELOW_IT = "a_change_below_a_range_says_that_bytes_of_it_may_be_missing"
LAST = "a_batch_that_fails_late_is_not_the_last_read"
SHOWS = "the_row_that_shows_that_a_range_was_rewritten_stays_open"
SHOWS_COPY = "the_row_of_a_copy_that_shows_another_content_stays_open"
HELD = "the_row_of_a_held_batch_that_shows_another_content_stays_open"
STOP = "a_stop_names_a_range_without_a_row_whose_file_was_written_again"
ENTRY = "an_entry_that_cannot_be_looked_at_is_no_answer"
OWED = "the_row_of_a_recognised_copy_that_was_owed_is_closed"
CASES = [
 ("a kept file that cannot be read", C, [(O, "            Some(e) if !is_answer => Some(Reached::Unopenable(e)),", "            Some(e) if !is_answer && false => Some(Reached::Unopenable(e)),")], {"a_kept_file_that_cannot_be_read_is_waited_for": "closed: false"}),
 ("a path that cannot be opened is no answer", C, [(O, "            Some(Reached::Unopenable(_)) => false,\n            Some(Reached::Gone", "            Some(Reached::Unopenable(_)) => !is_early,\n            Some(Reached::Gone")], {"a_kept_file_that_cannot_be_read_is_waited_for": "a file is kept"}),
 ("the place of a range that is done", C, [(O, "    _place: OwnedSemaphorePermit,", "    _place: std::mem::ManuallyDrop<OwnedSemaphorePermit>,"), (O, "place.map(|_place| KeptFile {", "place.map(std::mem::ManuallyDrop::new).map(|_place| KeptFile {")], {"ranges_in_parts_of_two_files_take_turns": "let go"}),
 ("a part counts for a forced pass", C, [(O, "            if force && (gets_on || Some(owed.since) > owed.tried) {", "            if force && gets_on {")], {"a_part_shows_that_a_forced_pass_gets_on": "second"}),
 ("close with the commit", C,
  [(E, "                                    Box::pin(closing).await;\n", "                                    drop(closing);\n")],
  {"a_failed_row_that_begins_below_the_byte_its_file_is_resumed_at_is_closed": "closed with the commit"}),
 ("close after the retried commit", C,
  [(E, "        Box::pin(self.close_archived_again(adapter, &rec.source_type, false)).await;\n", "        let _ = adapter;\n")],
  {RETRY: "not closed", LATE: "refused first: true"}),
 ("a commit below the position", C,
  [(O, "                    self.owed.look_at_closing(resume);\n", "")],
  {LATE: "refused first: false"}),
 ("looked at again", C,
  [(O, "                Ok(false) => {\n                    closing.next = later;\n                    self.owed.closing.insert(&window, closing);\n", "                Ok(false) => {\n                    self.owed.closing.remove(&window);\n")],
  {LATE: "not closed", OWED: "not closed"}),
 ("a list of its own", C,
  [(O, "        let mut owed = Owed::new(window, rows, above, reported);\n", "        self.closing.remove(&window);\n        let mut owed = Owed::new(window, rows, above, reported);\n")],
  {OWED: "not closed"}),
 ("two rows of one range are tried once", C,
  [(O, "        if self.owed.join(owed) {", "        if self.owed.join(owed) && window.source().is_empty() {")],
  {"ranges_left_behind_are_archived_one_after_the_other_over_restarts": "SyslogSpool: ranges tried more than once"}),
 ("one range only when shown", C,
  [(O, "        None => {\n            a == b\n", "        None => {\n            same_content(a, b)\n                || a == b\n")],
  {"a_short_file_written_anew_that_fails_at_the_same_byte_is_archived": "SyslogSpool: two contents count as one range"}),
 ("two contents are two ranges", C,
  [(O, "    if has_other_bytes(a, b) {\n        return false;\n    }\n    match", "    match")],
  {CONTENTS: "two contents count as one range"}),
 ("the order of the rows at a start", C,
  [(E, "            self.owed.was_read(&rec.progress_end, number);\n", "            let _ = (rec, number);\n")],
  {LATER: "not named by a later pass", PUT_BACK: "start 1: one of the two is named"}),
 ("the read of a failed batch", C,
  [(E, "            self.owed.was_read(&window.end, queue[i].read);\n", "")],
  {CONTENTS: "in memory: true"}),
 ("the order of the reads", C,
  [(O, "        if last.number < number {\n", "        if last.number < u64::MAX {\n")],
  {LAST: "late: true"}),
 ("no commit without a digest", C,
  [(O, "                && (has_others || self.is_outdated(&window.end))\n", "                && has_others\n")],
  {LAST: "the first"}),
 ("a range of another content at a start", C,
  [(O, "        if self.owed.is_outdated(&window.end) {\n            let rows", "        if window.source().is_empty() {\n            let rows")],
  {PUT_BACK: "start 1: one of the two is named"}),
 ("a later row of other bytes", C,
  [(O, "                || rows.any(|row| found_other_bytes(row, end, failed)),\n", "                || rows.any(|row| row.batch_id.is_empty()),\n")],
  {AGAIN: "start 0: not counted"}),
 ("only the same bytes count from then on", C,
  [(O, "            is_rewritten: self.owed.is_outdated(end)\n                ||", "            is_rewritten: (self.owed.is_outdated(end) && false)\n                ||")],
  {LATER: "renamed: true: not named by a later pass"}),
 ("and at a start", C,
  [(O, "            self.owed.is_outdated(end) || rows.any(", "            rows.any(")],
  {SHOWS: ": start ", HELD: "start"}),
 ("how sure it is", C,
  [(O, "            return Ok(self.give_up(adapter, owed, WRITTEN_AGAIN));\n", "            return Ok(self.give_up(adapter, owed, \"it is not archived\"));\n")],
  {CONTENTS: "how sure it is", BELOW_IT: "left: 0"}),
 ("a commit of other bytes", C,
  [(O, "            if let Some(owed) = self.handed_back.remove(&window) {\n                self.put_back(owed);\n            }\n", "            drop(window);\n")],
  {AGAIN: "start 0: not counted"}),
 ("rows of other bytes at a start", C,
  [(O, "|| rows.any(|row| found_other_bytes(row, end, failed));\n", "|| rows.any(|row| row.batch_id.is_empty());\n")],
  {"a_row_of_other_bytes_between_the_same_pages_does_not_stand_for_the_range": "other bytes: true", AGAIN: "start 1: not counted"}),
 ("the row that shows the rewrite, at a start", C,
  [(E, "        if self.owed.stays_open(rec) {\n", "        if self.owed.stays_open(rec) && rec.batch_id.is_empty() {\n")],
  {SHOWS: "start 2: not named"}),
 ("and while the engine runs", C,
  [(O, "        for row in open.filter(|row| !self.owed.stays_open(row)) {\n", "        for row in open {\n")],
  {SHOWS_COPY: "another content: true"}),
 ("the row of a held batch whose copy is committed", C,
  [(E, "        if let Some(earlier) = self.shown_only_by(rec, copy).await? {\n", "        let shown = self.shown_only_by(rec, copy).await?;\n        if let Some(earlier) = shown.filter(|row| row.batch_id.is_empty()) {\n")],
  {HELD: "killed: false, start 1: not named"}),
 ("not beside an older copy", C,
  [(O, "            || written(copy) <= written(rec)\n", "            || (written(copy) <= written(rec) && rec.batch_id.is_empty())\n")],
  {HELD: "killed: false: an older copy"}),
 ("no row for a range that was written again", C,
  [(O, "            if self.owed.is_outdated(&window.end) {\n                self.report_owed", "            if window.source().is_empty() {\n                self.report_owed")],
  {STOP: "other bytes: true: not counted"}),
 ("a listing that fails is no answer", C,
  [(N, "map_err(|error| self.unlisted = Some(error))", "map_err(drop)")],
  {"a_range_whose_directory_cannot_be_listed_is_archived_later": "given up"}),
 ("each question hears of it", A,
  [(N, "                self.dirs.remove(dir);\n", "")],
  {LISTED: "listed once: true"}),
 ("on the list at the start", C,
  [(O, "            self.owed.close_when_archived(&window, rows);\n", "            drop((window, rows));\n")],
  {START: "not on the list"}),
 ("rows wholly below the byte", C,
  [(O, "        let closes = self.resumes_above(rec);\n", "        let closes = self.resumes_above(rec) && end_position(&rec.progress_end) > 100;\n")],
  {BELOW: "not on the list", REFUSED: "not on the list"}),
 ("rows that the start could not close", C,
  [(E, "if self.closes_when_archived(rec) {\n", "if rec.batch_id.is_empty() {\n")],
  {REFUSED: "not on the list"}),
 ("rows judged after the first look", C,
  [(O, "        let is_closed_here = self.closes_when_archived(rec);\n", "        let is_closed_here = false;\n")],
  {"rows_of_a_copy_that_is_closed_between_two_looks_of_a_start_are_closed": "not on the list"}),
 ("no more time at a stop", C,
  [(E, "        self.owed.begin_pass(force_flush && !self.shutting_down);\n", "        self.owed.begin_pass(force_flush);\n")],
  {"a_stop_gives_the_rows_to_close_the_time_of_a_pass": "stopping: true"}),
 ("a verified row whose object is gone", C,
  [(E, "        let is_closed_here = self.closes_when_archived(rec);\n", "        let is_closed_here =\n            !why.starts_with(\"recovery: stale\") && self.closes_when_archived(rec);\n")],
  {OBJECT: "not closed"}),
 ("wait for a mount", C,
  [(O, "return Ok(since.elapsed() >= self.owed.gone_for);", "return Ok(since.elapsed() >= Duration::ZERO);")],
  {MOUNT: "waits: true: forgotten, or not"}),
 ("not for ever", C,
  [(O, "return Ok(since.elapsed() >= self.owed.gone_for);", "return Ok(since.elapsed() >= GONE_FOR);")],
  {MOUNT: "waits: false: forgotten, or not"}),
 ("stop when the ledger does not answer", C,
  [(O, "for mut closing in due.by_ref() {", "for mut closing in due.by_ref().take(0) {")],
  {HANGS: "asked in all, after pass 1"}),
 ("a time for each pass", C,
  [(O, "                *left = left.saturating_sub(began.elapsed());\n".replace("                *", "            *"), "            let _ = (left, began);\n")],
  {TURNS: "one row in each pass"}),
 ("take turns", C,
  [(O, "due.sort_by_key(|closing| closing.next);", "due.sort_by_key(|closing| std::cmp::Reverse(closing.next));")],
  {TURNS: "another one in each pass"}),
 ("a claimed row is left alone", C,
  [(O, "                Err(e) if is_lost_claim(&e) => tracing::warn!(", "                Err(e) if is_lost_claim(&e) && row.batch_id.is_empty() => tracing::warn!(")],
  {CLAIMED: "said once"}),
 ("close after a commit that was a copy", C,
  [(E, "                Ok(_) => {\n                    self.late_commit_recorded(adapter, &rec).await;\n                    true\n", "                Ok(_) => {\n                    true\n")],
  {COPY: "not closed"}),
 ("an entry that cannot be looked at", R,
  [(N, "                    Err(error) => self.unlisted = Some(error),\n", "                    Err(_) => {}\n")],
  {ENTRY: "with a file: true"}),
 ("an entry that is no file", R,
  [(N, ".is_ok_and(|kind| !kind.is_file())", ".is_ok_and(|kind| kind.is_symlink())")],
  {ENTRY: "with a file: false"}),
 ("the time of the place noted", U,
  [(F, "            ctime: seen.map(|seen| seen.to_rfc3339()),\n            prefix_digest: prefix,\n", "            ctime: seen.and(None),\n            prefix_digest: prefix,\n")],
  {"what_a_start_recognised_does_not_stand_for_a_new_file_with_the_inode": "new true"}),
 ("the time of a copy", U,
  [(F, "        self.seed_ctime(&path, ctime);\n", "")],
  {"a_file_renamed_again_after_a_start_is_resumed": "copied true"}),
]
def apply(edits):
    for path, old, new in edits:
        with open(path) as f: text = f.read()
        if text.count(old) != 1: sys.exit(f"{path}: {text.count(old)} times: {old}")
        with open(path, "w") as f: f.write(text.replace(old, new))
def reset(): subprocess.run(["git", "checkout", "-q", "--", "crates"], check=True)
if subprocess.run(["git", "diff", "--quiet", "--", "crates"]).returncode: sys.exit("unstaged changes in crates")
dry, bad = "--dry" in sys.argv, []
only = [a[7:] for a in sys.argv if a.startswith("--only=")]
if only:
    CASES = [case for case in CASES if case[0] in only]
    assert len(CASES) == len(only), only
# A test that fails with the change in place shows nothing when a part is taken out.
if not dry:
    for command in {tuple(case[1]) for case in CASES}:
        run = subprocess.run(command, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
        passed = {l.split()[1].rsplit("::", 1)[-1] for l in run.stdout.splitlines() if l.startswith("test ") and l.endswith("... ok")}
        needed = {test.rsplit("::", 1)[-1] for case in CASES if tuple(case[1]) == command for test in case[3]}
        print("===== with everything:", command[3], len(passed), "passed", flush=True)
        if needed - passed: print(run.stdout[-6000:]); sys.exit(f"fail with the change in place: {needed - passed}")
for name, command, edits, tests in CASES:
    apply(edits)
    if dry: reset(); continue
    print(f"\n===== without: {name}", flush=True)
    build = command[:command.index("--")] + ["--no-run"]
    built = subprocess.run(build, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    if built.returncode:
        print(built.stdout[-6000:]); sys.exit(f"does not compile without: {name}")
    run = subprocess.run(command, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    reset()
    failed = [l.split()[1] for l in run.stdout.splitlines() if l.startswith("test ") and l.endswith("... FAILED")]
    print(f"exit {run.returncode}; failed:", *failed, sep="\n    ", flush=True)
    ok = run.returncode == 101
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
