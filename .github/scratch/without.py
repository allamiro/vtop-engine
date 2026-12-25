"""Each part of the fix taken out alone: the tests named for it have to fail, for
the reason given (a text of the failure), and nothing may fail to compile."""
import subprocess, sys
FS = "crates/vtop-adapters/src/file_source.rs"
AR = "crates/vtop-adapters/src/file_source/archived.rs"
RP = "crates/vtop-adapters/src/file_source/replaced.rs"
EN = "crates/vtop-cli/src/engine.rs"
SQ = "crates/vtop-state/src/sqlite_store.rs"
A = ["cargo", "test", "-p", "vtop-adapters", "--lib", "--locked", "--no-fail-fast", "--", "replaced_tests", "archived"]
C = ["cargo", "test", "-p", "vtop-cli", "--no-default-features", "--locked", "--no-fail-fast"]
S = ["cargo", "test", "-p", "vtop-state", "--lib", "--locked", "--no-fail-fast", "--", "sqlite_passes_the_state_store_battery"]
STARTS = "a_copy_with_nothing_unread_is_archived_once_over_several_starts"
TABLE = "an_archived_copy_with_nothing_unread_over_several_starts"
NOT = "a_file_that_is_not_such_a_copy_is_read_from_its_start"
REACH = "a_copy_is_archived_as_far_as_the_committed_ranges_reach_without_a_gap"
EARLIER = "a_copy_of_an_earlier_content_is_archived_by_the_rows_of_that_content"
NINE = "a_copy_is_not_resumed_above_a_lost_range::"
LOST = "are in no committed batch"
BATTERY = "sqlite_passes_the_state_store_battery"
OFF = [(EN, "if let Some(mut wanted) = fs.wanted_contents() {", "if let Some(mut wanted) = fs.wanted_contents().filter(|_| false) {")]
CASES = [
 ("the whole fix, an engine over several starts", C + ["--test", "rotated_while_stopped"], OFF, {STARTS: "1 rotation(s), start 2"}),
 ("the whole fix, the every-source table", C + ["--lib", "--", TABLE], OFF, {TABLE: "archived"}),
 ("the digest of every byte", A,
  [(FS, "if chain.digest() != of.digest {", "if chain.digest().sha256.len() != of.digest.sha256.len() {")],
  # No byte is skipped without it, as no row counts for such a file.
  {"a_file_with_the_two_pages_of_a_copy_does_not_take_its_row": "app.log.2"}),
 ("a gap ends what is archived", A,
  [(AR, "if row.start_byte <= end && row.end_byte > end {", "if row.end_byte > end {")],
  {REACH: "no row of a gap", "a_copy_is_resumed_where_a_range_of_its_original_is_missing": "panicked"}),
 ("a range counts by its own digest", A,
  [(AR, "self.same[n] = self.rows[n].prefix.as_ref() == Some(&chain.digest());", "self.same[n] = true;")],
  {REACH: "other bytes that fit into the gap"}),
 ("the first committed row of other bytes ends the walk", A,
  [(AR, "} else if !same {\n                break;", "} else if !same {\n                continue;")],
  {REACH: "the same first bytes, and then others"}),
 ("a row that was not committed", A,
  [(AR, "} else if row.end_byte <= read_again_from {", "} else if row.end_byte <= read_again_from || true {")],
  {REACH: "the same first bytes, which then failed", EARLIER: "the same bytes failed next"}),
 ("a row that was not committed, an engine", C + ["--lib", "--", NINE],
  [(AR, "} else if row.end_byte <= read_again_from {", "} else if row.end_byte <= read_again_from || true {")],
  {NINE + "lines_on_sqlite": ("OverTheSameLines", LOST), NINE + "whole_files_on_sqlite": ("OverTheSameLines", LOST)}),
 ("the rows of later contents left out", A,
  [(AR, "self.rows_from(row, next.map_or(0, |(n, _)| n + 1))", "self.rows_from(row, next.map_or(0, |(n, _)| n * 0))")],
  {EARLIER: "other bytes came later"}),
 ("where the copy is resumed, an engine", C + ["--lib", "--", "source_matrix", NINE],
  [(FS, "let archived = proof.archived(&head);", "drop(proof.archived(&head));\n    let archived = Archived { end: of.end, digest: Some(of.digest.clone()), next: of.end };")],
  {"a_copy_that_holds_a_range_its_original_lost": ('lost: ["failed"]', " / File: the known gap", " / WholeFile: the known gap"),
   "a_copy_that_holds_a_range_its_replaced_original_lost": ('lost: ["failed"]', " / File: the known gap", " / WholeFile: the known gap"),
   "a_copy_with_a_lost_range_that_was_read_and_not_archived": ('lost: ["failed"]', " / File: the known gap", " / WholeFile: the known gap"),
   NINE + "lines_on_sqlite": ("BeforeTheReRead", "AndTheCopyFails", "OverOtherLines", "OverTheSameLines", "WithoutARow", "Superseded", LOST),
   NINE + "whole_files_on_sqlite": ("BeforeTheReRead", "AndTheCopyFails", "OverOtherLines", "OverTheSameLines", "WithoutARow", "Superseded", LOST)}),
 ("the time the content was replaced", A,
  [(RP, "written <= *replaced_at\n", "(written <= *replaced_at || true)\n")],
  {NOT: "written after the content was replaced"}),
 ("a write time that no date can hold", A,
  [(RP, ".and_then(continuity::modified) else", ".and_then(|md| md.modified().ok()).map(DateTime::<Utc>::from) else")],
  {"a_copy_with_an_absurd_mtime_is_read_from_its_start": "No such local time"}),
 ("one row resumes one file", A, [(RP, "used.insert(n);", "if n == usize::MAX {\n                        used.insert(n);\n                    }")],
  {"a_replaced_content_resumes_one_file": "app.log.2"}),
 ("the row that ends last", A,
  [(RP, "std::cmp::Reverse((content.row.archived.end_byte, content.replaced_at))", "(content.row.archived.end_byte, content.replaced_at)")],
  {"of_several_rows_that_prove_a_copy_the_one_that_ends_last_is_taken": "14"}),
 ("of rows that end alike the one replaced last", A,
  [(RP, "std::cmp::Reverse((content.row.archived.end_byte, content.replaced_at))", "(std::cmp::Reverse(content.row.archived.end_byte), content.replaced_at)")],
  {"of_two_rows_with_the_same_end_the_one_that_was_replaced_last_is_taken": "14"}),
 ("the bound on what is kept", A, [(RP, "if self.kept.len() >= 2 * MAX_KEPT {", "if self.kept.len() >= 20 * MAX_KEPT {")],
  {"what_is_kept_of_the_ledger_is_bounded": "4096"}),
 ("only the rows that a file starts like", A, [(RP, "if !alike.contains(&page.sha256) {", "if false && !alike.contains(&page.sha256) {")],
  {"what_is_kept_of_the_ledger_is_bounded": "panicked"}),
 ("newest first", S, [(SQ, "ORDER BY created_at DESC, batch_id DESC\";\n\n#[async_trait]", "ORDER BY created_at, batch_id\";\n\n#[async_trait]")],
  {BATTERY: "fr-"}),
 ("only the last row of each content", S, [(SQ, "WHERE f.next_began < f.ended", "WHERE f.next_began IS NOT NULL")],
  {BATTERY: "/rc.log"}),
 ("only committed rows", S, [(SQ, """json_extract(progress_start_json, '$.start_byte') AS INTEGER) AS began, \\
                        CAST(json_extract(progress_end_json, '$.end_byte') AS INTEGER) AS ended, \\
                        created_at, batch_id, rowid AS written \\
                 FROM batches WHERE state = ?""", """json_extract(progress_start_json, '$.start_byte') AS INTEGER) AS began, \\
                        CAST(json_extract(progress_end_json, '$.end_byte') AS INTEGER) AS ended, \\
                        created_at, batch_id, rowid AS written \\
                 FROM batches WHERE ? <> ''""")],
  {BATTERY: "/rc.log"}),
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
