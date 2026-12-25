"""Each fix taken out alone: the tests named for it have to fail, for the reason
given (a text of the failure), and nothing may fail to compile."""
import subprocess, sys
FS = "crates/vtop-adapters/src/file_source.rs"
FO = "crates/vtop-adapters/src/file_source/follow.rs"
EN = "crates/vtop-cli/src/engine.rs"
HELD = "held_files_that_all_rotate_in_one_pass_are_all_held_again"
A = ["cargo", "test", "-p", "vtop-adapters", "--lib", "--locked", "--no-fail-fast", "--", "follow_tests"]
def E(name): return ["cargo", "test", "-p", "vtop-cli", "--lib", "--locked", "--no-fail-fast", "--", name]
several = "a_recovered_batch_of_several_reads_is_counted_from_its_first_byte"
full = "a_start_tells_a_full_batch_from_one_that_read_to_the_end"
rebuilt = "a_start_does_not_take_a_read_after_a_rebuilt_window_for_one_to_the_end"
SQ = "crates/vtop-state/src/sqlite_store.rs"
ONCE = "a_lost_range_of_a_renamed_file_is_counted_once"
BESIDES = "a_start_counts_what_is_missing_besides_the_ranges_it_names"
ABOVE = "what_a_verified_batch_saw_above_a_lost_range_is_counted"
NOT_BOTH = "a_range_a_start_cannot_hand_back_is_not_counted_as_left_behind_too"
BATTERY = "sqlite_passes_the_state_store_battery"
SPEED = "the_cursor_queries_do_not_walk_the_failed_ranges_for_each_file"
ST = ["cargo", "test", "-p", "vtop-state", "--lib", "--locked", "--no-fail-fast", "--"]
LINE = " \\\n                     "
CASE = ("CASE WHEN (path, inode, end_byte) IN (SELECT path, inode, end_byte FROM again)" + LINE + "      OR (path, inode, read_from) IN (SELECT path, inode, end_byte FROM again)"
        + LINE + "    THEN 1 ELSE 0 END AS beside_failed")
IN = "((path, inode, end_byte) IN (SELECT path, inode, end_byte FROM again) OR (path, inode, read_from) IN (SELECT path, inode, end_byte FROM again)) AS beside_failed"
BY_PATH = " \\\n             FROM latest WHERE rn = 1 OR written = last_written ORDER BY path, rn"
BY_FILE = " \\\n             FROM latest WHERE rn = 1 OR written = last_written \\\n             ORDER BY path, created_at"
# (finding, command, [(file, old, new)], {test: text of its failure})
CASES = [
 ("1 a file let go is remembered", A,
  [(FO, "self.settle(&path, inode, now);", "let _ = (&path, inode, now);")],
  {"a_file_let_go_is_not_said_to_be_lost_when_the_next_one_appears": "removed: true",
   "a_last_line_said_when_a_file_is_let_go_is_not_said_again": "panicked"}),
 ("1 a file deleted under its listed name", A,
  [(FS, "self.settle_deleted(path, inode, archived);", "let _ = (inode, archived);")],
  {"a_file_deleted_under_its_listed_name_is_not_said_to_be_lost": "panicked"}),
 ("2a a path no pattern covers", A,
  [(FO, "!self.rereads(path, inode) && covers(&globs, path)", "!self.rereads(path, inode) && (true || covers(&globs, path))")],
  {"a_start_says_nothing_of_a_path_no_pattern_covers": "other.log"}),
 ("2a covered as discovery matches", A,
  [(FO, "require_literal_separator: true", "require_literal_separator: false")],
  {"a_path_is_covered_by_the_patterns_discovery_would_find_it_with": "/var/log/*.log /var/log/a/app.log"}),
 ("2b a last line without a newline, file gone", A,
  [(FO, "if !replaced && !self.whole_file && !stopped_short && rest <= MAX_UNSEEN_LINE {",
    "if !replaced && !self.whole_file && !stopped_short && rest > u64::MAX - 1 {")],
  {"a_last_line_without_a_newline_is_no_warning_at_every_start": "removed"}),
 ("2b a last line without a newline, file found", A,
  [(FO, "if !replaced && !self.whole_file && ends_in_part_of_a_line(found, *archived, bytes) {",
    "if !replaced && bytes == 0 && ends_in_part_of_a_line(found, *archived, bytes) {")],
  {"a_last_line_without_a_newline_is_no_warning_at_every_start": "renamed"}),
 ("2b the evidence of a full batch", A,
  [(FO, "!self.whole_file && !stopped_short && rest", "!self.whole_file && (true || !stopped_short) && rest")],
  {"a_last_line_without_a_newline_is_no_warning_at_every_start": "removed after a full batch"}),
 ("2b the evidence of a long rest", A,
  [(FO, "!stopped_short && rest <= MAX_UNSEEN_LINE {", "!stopped_short && rest <= 1024 * MAX_UNSEEN_LINE {")],
  {"a_last_line_without_a_newline_is_no_warning_at_every_start": "removed with a long rest"}),
 ("3 the message says what a copy costs", A,
  [(FO, "where the archive ends. A copy can be archived again from its start", "where the archive ends")],
  {"a_message_says_to_rename_the_file_and_what_a_copy_costs": "false"}),
 ("4 files recovery committed batches of", A,
  [(FO, "        if !own {\n", "        if !own {\n            return;\n        }\n        if !own {\n")],
  {"a_start_says_what_is_missing_of_every_file_recovery_committed_a_batch_of": "a committed row"}),
 ("4 the file a recovered commit replaces", A,
  [(FS, "self.keep_file_left(path, *marker_inode);", "")],
  {"a_start_says_what_is_missing_of_the_file_a_recovered_commit_replaces": "panicked"}),
 ("4 a recovered file resumed under a listed name", A,
  [(FO, "                    self.remember_recovered(file);\n                    said += 1;", "                    said += 1;")],
  {"a_start_says_what_is_missing_of_every_file_recovery_committed_a_batch_of": "nothing twice"}),
 ("4 a renamed file's recovered batch counts (before this round)", A,
  [(FS, "self.recovered_of_departed(marker);", "")],
  {"a_start_counts_what_recovery_committed_of_a_file_renamed_since": "panicked",
   "a_start_counts_a_first_batch_recovery_committed_of_a_file_renamed_since": "panicked"}),
 ("4 not of a file rewritten in place (before this round)", A,
  [(FS, "generation == continuity::Settled::Unknown && current_inode != *marker_inode {", "generation == continuity::Settled::Unknown {")],
  {"a_recovered_commit_does_not_move_past_a_rewrite_of_the_same_file": "panicked"}),
 ("5 a file found again is followed", A,
  [(FS, "if !follow::covered(&self.paths, &found.to_string_lossy()) {", "if false && !follow::covered(&self.paths, &found.to_string_lossy()) {")],
  {"a_file_found_again_at_a_start_is_followed": "bounded: "}),
 ("5 a failed range that cannot be read is a refused one", A,
  [(FS, "rotated.held.read_end = rotated.held.read_end.max(*end_byte);", "let _ = &rotated.held.read_end.max(*end_byte);")],
  {"a_failed_range_of_a_file_found_again_that_cannot_be_read_is_a_refused_one": "panicked"}),
 ("5 growth after the judgement", A,
  [(FO, "len: found.map_or(file.size, |(_, len)| len).max(file.archived),", "len: u64::MAX,")],
  {"what_is_written_after_a_start_judged_a_file_is_said": "it grew"}),
 ("7 an idle rotation past the limit", A,
  [(FO, "(Some((_, len)), _) if len <= settled", "(Some((_, len)), _) if len < settled")],
  {"an_idle_rotation_without_a_descriptor_is_silent": "panicked"}),
 ("7 the device", A,
  [(FO, "if file.id.map(|(dev, _)| dev) != dev {", "if false && file.id.map(|(dev, _)| dev) != dev {")],
  {"a_listed_file_on_another_filesystem_is_another_file": "and says nothing"}),
 ("R1 a listed file has to have the pages", A,
  [(FO, "match continuity::open_regular(name) {\n", "match continuity::open_regular(name) {\n                Ok(_) if name.exists() => true,\n")],
  {"a_listed_file_given_the_inode_of_a_deleted_one_is_not_that_file": "another"}),
 ("R2 a file read in this pass is not spare", A,
  [(FS, "self.close_one(&pending, false)", "self.close_one(&Default::default(), false)")],
  {"a_file_read_in_this_pass_keeps_its_descriptor": "its range is in flight"}),
 ("R3 a file that waited and is replaced", A,
  [(FO, "self.note_unheld(path, why);\n", "")],
  {"a_file_that_waited_without_a_descriptor_and_is_replaced_is_said": "left: []"}),
 ("R4 a read after a rebuilt window", E(rebuilt),
  [(EN, "if c.beside_failed {", "if false && c.beside_failed {")],
  {rebuilt: "start 1"}),
 ("R4 the ledger's answer", ["cargo", "test", "-p", "vtop-state", "--locked", "--no-fail-fast", "--", "battery"],
  [(SQ, "beside_failed: beside_failed == Some(1),", "beside_failed: beside_failed == Some(2),")],
  {BATTERY: "/bf-end.log"}),
 ("R4 the state a window read again in the same process has", E(rebuilt),
  [(SQ, "        .bind(BatchState::ReplayRequired.as_str())\n        .bind(BatchState::Superseded.as_str())\n        .bind(source_type.as_str())\n        .fetch(&self.pool);",
    "        .bind(BatchState::Failed.as_str())\n        .bind(BatchState::Superseded.as_str())\n        .bind(source_type.as_str())\n        .fetch(&self.pool);")],
  {rebuilt: "start 1"}),
 ("R5 one line for the files let go early", A,
  [(FO, "= closed.follow.as_ref() {", "= closed.follow.as_ref().filter(|_| false) {")],
  {"files_let_go_early_are_said_in_one_line": "left: []"}),
 ("R6 a listed name during a long read", A,
  [(FO, "follow.unlisted &= listed != Some(true);", "let _ = listed != Some(true);")],
  {"a_file_given_a_listed_name_while_it_is_read_on_is_read_once": "renamed to old.log"}),
 ("R6 a listed file read from its start", A,
  [(FS, "self.stop_following_at(path, inode, read);\n", "")],
  {"a_file_read_from_its_start_under_a_listed_name_is_not_read_on": "panicked"}),
 ("R7 our own descriptor and the delete", A,
  [(FS, "self.stop_following_at(path, inode, read);\n", ""), (FO, "follow.unlisted &= listed != Some(true);", "let _ = listed != Some(true);")],
  {"a_renamed_file_given_a_listed_name_is_deleted_there_at_once": "panicked"}),
 ("R7 a lost file is counted once", A,
  [(FS, "self.named_as_lost(path, was.inode);", "let _ = (path, was.inode);")],
  {"a_file_changed_before_its_turn_is_counted_once": "the next file later"}),
 ("7 the entry a read was of", A,
  [(FS, "position(|rotated| {\n            rotated.path == path && rotated.held.inode == inode && rotated.replaying()",
    "position(|rotated| {\n            rotated.path == path && (true || rotated.held.inode == inode) && rotated.replaying()")],
  {"an_end_is_noted_for_the_file_it_was_found_in": "[true, false]"}),
 ("7 a file cut short", A,
  [(FO, "len < held.min_len && (len > 0 || read < held.min_len)", "len < held.min_len && len > read && read > held.min_len")],
  {"a_file_cut_short_before_it_was_renamed_is_not_said_to_be_read": "panicked"}),
 ("7 one listing a pass", A,
  [(FO, "follow.unlisted &= still_unlisted;", "follow.unlisted &= still_unlisted && false;")],
  {"a_growing_renamed_file_has_the_patterns_listed_once_a_pass": "right: 15"}),
 ("a place for the file that replaces a held one", A[:-1] + [HELD],
  [(FS, "if !owed.remove(path) && self.free.available_permits() <= owed.len() {", "if !owed.remove(path) && self.free.available_permits() == 0 {")],
  {HELD: "the new file is held"}),
 ("4 a recovered batch counts from its first byte", E(several),
  [(EN, "ProgressMarker::spanning(&rec.progress_start, &rec.progress_end)\n                }\n                _ =>",
    "rec.progress_end.clone()\n                }\n                _ =>")],
  {several: "all of it is archived"}),
 ("2b a start tells a full batch", E(full),
  [(EN, "    if !to_the_end {\n", "    if false && !to_the_end {\n")],
  {full: "start 1"}),
 ("a refused range is not counted as left behind too, the engine", E(ONCE),
  [(EN, "files.range_refused(start, end);", "let _ = (start, end);")],
  {ONCE: "the file"}),
 ("a refused range is not counted as left behind too, the source", A,
  [(FO, "match verdict.besides(&recovered.named_above(file), archived, len) {", "let _ = len;\n            match verdict.besides(&[], archived, 0) {")],
  {NOT_BOTH: "panicked"}),
 ("what a refused range saw above it is said", A,
  [(FO, "file.size = file.size.max(seen);", "let _ = seen;")],
  {NOT_BOTH: "replaced", BESIDES: "replaced, [(4, 8, 8, false), (8, 16, 24, true)]"}),
 ("F1 what a VERIFIED batch above saw, the engine", E(ABOVE),
  [(EN, "files.range_held_back(&window.start, &window.end);", "let _ = window;")],
  {ABOVE: "whole file: false: the file"}),
 ("F1 what a VERIFIED batch above saw, the source", A,
  [(FO, "self.range_named(start, end, true);", "let _ = (start, end);")],
  {BESIDES: "(8, 16, 24, true)"}),
 ("F1 a VERIFIED batch is archived", A,
  [(FO, "self.range_named(start, end, true);", "self.range_named(end, end, true);")],
  {BESIDES: "(8, 16, 24, true)"}),
 ("F1 a refused range that does not join", A,
  [(FO, "            range.path == file.path && range.inode == file.inode && range.end > file.archived\n",
    "            range.path == file.path && range.inode == file.inode && range.end > file.archived && (range.verified || range.start <= file.archived)\n")],
  {BESIDES: "[(8, 12, 30, false)]"}),
 ("F1 a range below what is archived says nothing", A,
  [(FO, "range.inode == file.inode && range.end > file.archived\n", "range.inode == file.inode\n")],
  {BESIDES: "[(0, 4, 30, false)]"}),
 ("L1 a file let go with a range not committed is counted", A,
  [(FO, "if let Some(follow) = closed.follow.as_ref() {\n            // Said once a pass", "if let Some(follow) = closed.follow.as_ref().filter(|_| closed.resolved()) {\n            // Said once a pass")],
  {"a_file_let_go_with_a_range_not_committed_is_counted_too": "were let go"}),
 ("L2 one that has grown is let go last", A,
  [(FO, "let unread = Self::followed_unread(rotated);", "let unread = false;")],
  {"a_renamed_file_that_has_grown_is_let_go_last": "panicked"}),
 ("B1 IN as a value, one cursor a path", [*ST, SPEED], [(SQ, CASE + BY_PATH, IN + BY_PATH)], {SPEED: "by file: false"}),
 ("B1 IN as a value, one cursor a file", [*ST, SPEED], [(SQ, CASE + BY_FILE, IN + BY_FILE)], {SPEED: "by file: true"}),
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
        full_name = next((f for f in failed if f.endswith("::" + test)), None)
        if not full_name: ok = False; print("NOT FAILED:", test); continue
        out = run.stdout.split(f"---- {full_name} stdout ----", 1)[-1].split("\n---- ", 1)[0].split("\nfailures:", 1)[0]
        print(out.strip()[:1200], flush=True)
        if why not in out: ok = False; print("ANOTHER REASON THAN:", why)
    if not ok: bad.append(name); print("##### NOT AS EXPECTED"); print(run.stdout[-3000:] if not failed else "")
if not dry:
    print("\nsummary:", len(CASES) - len(bad), "of", len(CASES), "as expected;", bad)
    sys.exit(bool(bad))
