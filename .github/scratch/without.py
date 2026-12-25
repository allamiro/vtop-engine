"""Each part of the change taken out alone: the tests named for it have to fail, for
the reason given (a text of the failure), and nothing may fail to compile."""
import subprocess, sys
AC = "crates/vtop-cli/src/archive_check.rs"
SQ = "crates/vtop-state/src/sqlite_store.rs"
FS = "crates/vtop-adapters/src/file_source.rs"
C = ["cargo", "test", "-p", "vtop-cli", "--no-default-features", "--lib", "--locked", "--no-fail-fast", "--", "archive_check", "source_matrix::deleted"]
S = ["cargo", "test", "-p", "vtop-state", "--lib", "--locked", "--no-fail-fast", "--", "the_open_rows_of_a_source", "sqlite_passes_the_state_store_battery"]
A = ["cargo", "test", "-p", "vtop-adapters", "--lib", "--locked", "--no-fail-fast", "--", "an_answer_does_not_stand", "the_store_is_asked_when"]
KEPT = "a_file_is_kept_while_a_range_that_was_read_is_not_archived"
HELD = "a_file_with_a_range_that_another_engine_name_holds_is_not_deleted"
CASES = [
 ("batches that are not finished", C,
  [(AC, "        for row in unfinished.of(Some(inode), &path) {\n            if let Some(range) = Range::of(row) {",
        "        for row in unfinished.of(Some(inode), &path) {\n            if let Some(range) = Range::of(row).filter(|_| row.batch_id.is_empty()) {")],
  {KEPT: "failed", HELD: "the only copy was deleted"}),
 ("only a later batch covers one", C,
  [(AC, "(&waiting.row.created_at, &waiting.row.batch_id) <= at", "!at.1.is_empty()")],
  {KEPT: "made before it"}),
 ("one that was retired", C,
  [(AC, "                        searches[*n].retired(&row, &range);\n", "                        let _ = (&mut searches[*n], &row, &range);\n")],
  {KEPT: "retired"}),
 ("one that was retired as a copy", C,
  [(AC, "let part = if waiting.is_retired() {", "let part = if waiting.row.batch_id.is_empty() {")],
  {KEPT: "a copy of an archived batch, retired"}),
 ("the original of a copy", C,
  [(AC, "                if let Some(theirs) = Range::of(other) {", "                if let Some(theirs) = Range::of(other).filter(|_| other.batch_id.is_empty()) {")],
  {KEPT: "a copy, whose original failed"}),
 ("a batch of other content", C,
  [(AC, "if bytes.has_pages_of(&waiting.row.progress_end)? != Some(false) {", "if bytes.has_pages_of(&waiting.row.progress_end).is_ok() {")],
  {KEPT: "what the file held before"}),
 ("a committed batch of other content", C,
  [(AC, "                if pages.transpose()?.flatten() == Some(false) {", "                if pages.transpose()?.is_none() {")],
  {KEPT: "made anew at the path and inode"}),
 ("it is no answer of the store", C,
  [(AC, "            Ok(held) => {\n                let _ =", "            Ok(held) => {\n                self.unanswered.fetch_add(1, Ordering::Relaxed);\n                let _ =")],
  {"files_kept_for_a_range_do_not_end_the_round": "left:"}),
 ("nor is a file that is gone", C,
  [(AC, "                if matches!(why, NoAnswer::Store(_)) {", "                if !why.to_string().is_empty() {")],
  {"files_that_are_gone_do_not_end_the_round": "left:"}),
 ("what a line leaves out", C,
  [(AC, "        let first = self.first.take_if(|_| is_due)?;", "        let first = self.first.take()?;\n        if !is_due {\n            self.files.clear();\n            return None;\n        }")],
  {"what_a_line_leaves_out_is_in_the_next_one": "left:"}),
 ("the index of the states", S,
  [(SQ, "\" FROM batches WHERE (state < ?1 OR (state > ?1 AND state < ?2) OR state > ?2) \\\n", "\" FROM batches WHERE state NOT IN (?1, ?2) \\\n")],
  {"the_open_rows_of_a_source_are_found_by_an_index": "left: 0"}),
 ("one of the three ranges", S,
  [(SQ, "OR (state > ?1 AND state < ?2) OR state > ?2", "OR state > ?2")],
  {"the_open_rows_of_a_source_are_found_by_an_index": "left: 2"}),
 ("the delete asks for missing ranges", A,
  [(FS, "if self.is_needed(path, &candidate) {", "if self.is_needed(path, &candidate) && path.is_empty() {")],
  {"an_answer_does_not_stand_for_a_range_that_failed_since": "given up: false"}),
 ("no question while a range is read again", A,
  [(FS, "(!waits).then_some((since, question))", "(!waits || !path.is_empty()).then_some((since, question))")],
  {"the_store_is_asked_when_no_range_is_to_be_read_again": "left: 1"}),
 ("the same, in the engine", C,
  [(FS, "if self.is_needed(path, &candidate) {", "if self.is_needed(path, &candidate) && path.is_empty() {")],
  {"a_running_engine_does_not_delete_a_file_with_a_range_it_left_behind": "the only copy was deleted"}),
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
