"""Take out each part of the change alone and check that its tests fail, for the reason given."""
import subprocess, sys
C = ["cargo", "test", "-p", "vtop-cli", "--no-default-features", "--lib", "--locked", "--no-fail-fast", "--", "archive_check::"]
A = "crates/vtop-cli/src/archive_check.rs"
ONCE = "the_ledger_is_read_once_for_a_copy_and_once_more_for_each_copy_of_one"
LONG = "a_long_history_is_read_a_page_at_a_time"
SAME = "the_answers_are_those_of_every_row_on_sqlite"
CASES = [
 ("nothing", C, [], {}),
 ("the most names", C, [(A, "None if self.names.len() == MOST_NAMES => {", "None if self.names.len() == usize::MAX => {")],
  {"a_file_archived_under_too_many_names_is_kept": "left: There"}),
 ("the rows that were not held", C, [(A, "            self.more_endings = true;\n", "")],
  {"a_copy_is_found_among_many_texts_of_the_same_length": "33 later ones"}),
 ("the next page", C, [(A, "            self.has_more = rows.len() == page as usize;\n", "            self.has_more = rows.len() > page as usize;\n")],
  {LONG: "scans of the ledger"}),
 ("the end at the oldest row", C, [(A, "                let is_last = row.batch_id == self.oldest;\n", "                let is_last = row.batch_id == self.path;\n")],
  {"the_rows_before_a_file_are_not_read": "left: (1, true)"}),
 ("where the rows end", C, [(A, "!self.asked.contains(&to) && ends.has(to)", "!self.asked.contains(&to) && (ends.has(to) || to > 0)")],
  {ONCE: "renamed, the first pruned"}),
 ("the names of an original in the same scan", C, [(A, "        range.inode.filter(|inode| self.inodes.insert(*inode))\n", "        None\n")],
  {ONCE: "a copy of a renamed file"}),
 ("the bytes of the file", C, [(A, "            if !is_of_file {\n                continue;\n            }\n            self.shown", "            if !is_of_file && self.open.is_empty() {\n                continue;\n            }\n            self.shown")],
  {SAME: "history "}),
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
    ok = run.returncode == (101 if edits else 0) and "could not compile" not in run.stdout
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
