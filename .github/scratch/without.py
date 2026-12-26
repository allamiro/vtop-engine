"""Take out each part of the change alone and check that its tests fail, for the reason given."""
import subprocess, sys
C = ["cargo", "test", "-p", "vtop-cli", "--no-default-features", "--lib", "--locked", "--no-fail-fast", "--", "source_matrix::owed"]
A = ["cargo", "test", "-p", "vtop-adapters", "--no-default-features", "--lib", "--locked", "--no-fail-fast", "--", "file_source::seen_again_tests"]
E = "crates/vtop-cli/src/engine.rs"
F = "crates/vtop-adapters/src/file_source.rs"
P = "crates/vtop-adapters/src/file_source/archived.rs"
STOP = "a_stop_before_the_row_of_a_recognised_copy_is_closed_loses_nothing"
ALL = "a_stop_before_the_rows_below_a_recognised_copy_are_closed_archives_all_once"
PART = "a_stop_when_a_part_of_the_rest_of_a_copy_is_archived_archives_all_once"
MANY = "a_start_asks_the_ledger_once_for_each_file_with_an_open_row"
NOT = "what_is_not_proven_does_not_count_as_archived"
FOUND = "what_an_earlier_start_recognised_is_found_again"
ONCE = "a_file_is_hashed_once_whatever_comes_of_it"
THOUSANDS = "thousands_of_files_are_hashed_once_each"
GOES_ON = "a_stop_before_the_row_of_a_copy_is_closed_whose_original_goes_on_loses_nothing"
WORD = "a_start_goes_on_when_the_ledger_does_not_say_which_files_to_compare"
LIMIT = "no_more_than_the_limit_is_compared_again"
PAGES = "a_file_with_another_last_page_is_not_hashed"
B = "crates/vtop-adapters/src/file_source/replaced.rs"
CASES = [
 ("only files with a position", C,
  [(E, "        if looks_at(&path, inode) {\n", "        if inode < u64::MAX {\n")],
  {MANY: "resumed above their rows"}),
 ("a start goes on without the answer", C,
  [(E, "                Err(e) => tracing::warn!(\n                    error = %e,\n                    \"which files", "                Err(e) => return Err(e),\n                #[cfg(any())]\n                Err(e) => tracing::warn!(\n                    error = %e,\n                    \"which files")],
  {WORD: "no answer in time"}),
 ("what the original held before", C,
  [(B, "        let mut files = self.files_to_compare();\n", "        let mut files = self.unnamed_files();\n")],
  {GOES_ON: "archived twice"}),
 ("no more than the limit", A,
  [(F, "        let is_short = end <= self.compared_again_at_most;\n", "        let is_short = end > 0;\n")],
  {LIMIT: "above the limit: 1"}),
 ("the pages first", A,
  [(F, "            if !of.has_pages(&file) {\n                continue;\n", "            if of.end == 0 {\n                continue;\n")],
  {PAGES: "left: (None, 1)"}),
 ("the second look", C,
  [(E, "                Ok(again) => fs.look_again_at(again),\n", "                Ok(again) => drop(again),\n")],
  {STOP: "archived twice", PART: "archived twice", ALL: "archived twice"}),
 ("only files begun below", C,
  [(E, "        if !is_above.await? {\n", "        if !is_above.await? || !path.is_empty() {\n")],
  {MANY: "resumed above their rows"}),
 ("the rule for a new file with the inode", A,
  [(F, "            self.archived.proves(&file) && can_be_the_one_read(&file, self.ctime, content)\n", "            self.archived.proves(&file) && content.len > 0\n")],
  {NOT: "a new file with the inode, renamed: true"}),
 ("the ranges without a gap", A,
  [(F, "        let Archived { end, digest, .. } = copy.archived;\n        let Some(digest) = digest else {\n", "        let (end, digest) = (row.archived.end_byte, row.prefix.clone());\n        let Some(digest) = digest else {\n")],
  {NOT: "the first bytes failed"}),
 ("nothing with delete_after_commit", A,
  [(F, "        !self.delete_after_commit && seen.and_then(", "        seen.and_then(")],
  {NOT: "delete_after_commit, renamed"}),
 ("the file asked for", A,
  [(F, "seen.and_then(|seen| seen.inode) == Some(inode)\n", "seen.is_some() && inode > 0\n")],
  {NOT: "another file is asked for, renamed"}),
 ("a file of its own renamed since", A,
  [(F, "        if let Some(row) = renamed {\n            return vec![row];\n        }\n", "        drop(renamed);\n")],
  {FOUND: "renamed: true"}),
 ("hashed once", A,
  [(F, "        self.looked_at_again.remove(path);\n", "")],
  {ONCE: "looked_at_again.is_empty()", FOUND: "looked at once"}),
 ("said before", A,
  [(P, "            known.to_hash.1 = known.to_hash.1.saturating_add(bytes);\n", "")],
  {THOUSANDS: "something to hash"}),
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
