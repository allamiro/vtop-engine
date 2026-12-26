"""Each part of the change taken out alone: the tests named for it have to fail, for
the reason given (a text of the failure), and nothing may fail to compile."""
import subprocess, sys
O, E = "crates/vtop-cli/src/engine/owed.rs", "crates/vtop-cli/src/engine.rs"
C = ["cargo", "test", "-p", "vtop-cli", "--no-default-features", "--lib", "--locked", "--no-fail-fast", "--", "source_matrix::owed"]
A = ["cargo", "test", "-p", "vtop-adapters", "--no-default-features", "--lib", "--locked", "--no-fail-fast", "--", "file_source::lost_tests"]
N = "crates/vtop-adapters/src/rotated.rs"
LISTED = "a_directory_that_cannot_be_listed_does_not_give_the_range_up"
RETRY = "the_row_of_a_recognised_copy_is_closed_by_a_commit_that_is_tried_again"
LATE = "the_row_of_a_recognised_copy_is_closed_by_a_range_archived_late"
OWED = "the_row_of_a_recognised_copy_that_was_owed_is_closed"
CASES = [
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
  [(O, "                closing.next = Instant::now() + LONGEST_PAUSE;\n                self.owed.closing.insert(&window, closing);\n", "                self.owed.closing.remove(&window);\n")],
  {LATE: "not closed", RETRY: "not closed"}),
 ("a list of its own", C,
  [(O, "        let mut owed = Owed::new(window, rows, above, reported);\n", "        self.closing.remove(&window);\n        let mut owed = Owed::new(window, rows, above, reported);\n")],
  {OWED: "not closed"}),
 ("two rows of one range are tried once", C,
  [(O, "        if self.owed.join(owed) {", "        if self.owed.join(owed) && window.source().is_empty() {")],
  {"ranges_left_behind_are_archived_one_after_the_other_over_restarts": "SyslogSpool"}),
 ("one range only when shown", C,
  [(O, "        None => {\n            a == b\n", "        None => {\n            same_content(a, b)\n                || a == b\n")],
  {"a_short_file_written_anew_that_fails_at_the_same_byte_is_archived": "SyslogSpool"}),
 ("a listing that fails is no answer", C,
  [(N, "map_err(|error| self.unlisted = Some(error))", "map_err(drop)")],
  {"a_range_whose_directory_cannot_be_listed_is_archived_later": "given up"}),
 ("each question hears of it", A,
  [(N, "                self.dirs.remove(dir);\n", "")],
  {LISTED: "listed once: true"}),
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
