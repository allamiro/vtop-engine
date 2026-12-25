"""Each part of the fix taken out alone: the tests named for it have to fail, for
the reason given (a text of the failure), and nothing may fail to compile."""
import subprocess, sys
EN = "crates/vtop-cli/src/engine.rs"
RR = "crates/vtop-cli/src/refused_range.rs"
RUN = ["cargo", "test", "-p", "vtop-cli", "--no-default-features", "--lib", "--locked", "--no-fail-fast", "--", "archived_range_of_a_file", "refused", "a_failed_range_whose_source_is_deleted_and_made_again"]
GONE = "a_start_does_not_name_an_archived_range_of_a_file_that_is_gone"
PARTS = "a_range_is_lost_less_what_is_archived_of_it"
SAME = "a_range_stays_lost_unless_the_archived_bytes_are_proven_the_same"
GREW = "a_small_file_that_grew_is_told_by_its_last_page"
OBJECT = "the_digest_of_the_object_proves_the_whole_range"
CASES = [
 ("the whole fix", RUN, [(EN, "self.take_out_archived(&mut windows, checked).await;", "let _ = (checked, Self::take_out_archived);")],
  {GONE: 'spool, Committed, replaced: true, start 2: named ["b0-4"]', "a_failed_range_whose_source_is_deleted_and_made_again": "panicked"}),
 ("the VERIFIED rows of this start", RUN, [(EN, "checked.iter().for_each(&mut archived);", "let _ = checked;")],
  {GONE: 'file, AboveALostOne, replaced: false, start 1: named ["b0-4", "b4-8"]'}),
 ("the committed rows", RUN, [(EN, "if row.state == BatchState::SourceCommitted {\n                archived(&row);", "if row.batch_id.is_empty() {\n                archived(&row);")],
  {GONE: 'whole, Committed, replaced: false, start 1: named ["b0-4"]'}),
 ("only committed rows count", RUN, [(EN, "if row.state == BatchState::SourceCommitted {\n                archived(&row);", "if !row.batch_id.is_empty() {\n                archived(&row);")],
  {GONE: 'AboveALostOne, replaced: false, start 1: named []'}),
 ("the proof of the same bytes", RUN, [(RR, "for (from, to) in same_bytes(&self.failed, row) {", "for (from, to) in [(0, i128::MAX)] {\n            let _ = same_bytes;")],
  {GONE: "file, Refilled, replaced: false, start 1: named []", SAME: "written again to the same length"}),
 ("the digest of every byte", RUN, [(RR, "return if a == b { vec![(0, end)] } else { Vec::new() };", "let _ = (a, b);")],
  {SAME: "the same"}),
 ("the first page", RUN, [(RR, "Some(true) => same.push((0, i128::from(a.len))),", "Some(true) => {}")],
  {PARTS: "panicked", SAME: "panicked"}),
 ("the last page", RUN, [(RR, "if same_end && a == b {", "if false && same_end && a == b {")], {GREW: "panicked", SAME: "panicked"}),
 ("the digest of the object", RUN, [(RR, "object(a).is_some() && object(a) == object(b)", "false && object(a) == object(b)")], {OBJECT: "panicked"}),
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
        if why not in out: ok = False; print("ANOTHER REASON THAN:", why)
    if not ok: bad.append(name); print("##### NOT AS EXPECTED"); print(run.stdout[-3000:] if not failed else "")
if not dry:
    print("\nsummary:", len(CASES) - len(bad), "of", len(CASES), "as expected;", bad)
    sys.exit(bool(bad))
