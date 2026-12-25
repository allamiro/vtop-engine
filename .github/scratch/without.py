"""Each part of the fix taken out alone: the tests named for it have to fail, for
the reason given (a text of the failure), and nothing may fail to compile."""
import subprocess, sys
EN = "crates/vtop-cli/src/engine.rs"
FR = "crates/vtop-cli/src/failed_ranges.rs"
RUN = ["cargo", "test", "-p", "vtop-cli", "--no-default-features", "--lib", "--locked", "--no-fail-fast", "--", "recreated", "committed_after_the_start"]
ARCHIVED = """            self.failed_ranges
                .archived(&rec.progress_start, &rec.progress_end);
            if rewinds"""
AT_START = """                self.failed_ranges
                    .committed_row(&**adapter, &rec.progress_end);
"""
LATER = """        self.failed_ranges
            .committed_row(&*adapter, &rec.progress_end);
"""
COMMITS = "a_range_a_start_commits_is_not_named_when_its_topic_is_recreated"
FOUND = "a_start_that_finds_the_topic_recreated_names_only_what_is_not_archived"
KEPT = "a_range_committed_after_the_start_is_not_kept"
CASES = [
 ("the whole fix", RUN,
  [(EN, ARCHIVED, "            if rewinds"), (EN, AT_START, ""), (EN, LATER, ""),
   (EN, "ranges = lost.iter().map(ProgressMarker::range_token).collect();", "let _ = lost;")],
  {COMMITS: "same, commits: true", FOUND: "p0-10-19", KEPT: "nothing is kept"}),
 ("archived rows", RUN, [(EN, ARCHIVED, "            if rewinds")],
  {COMMITS: "below, commits: true", FOUND: "p0-10-19"}),
 ("the commit at the start", RUN, [(EN, AT_START, "")], {COMMITS: "same, commits: true: nothing is kept"}),
 ("the commit in a later pass", RUN, [(EN, LATER, "")], {KEPT: "nothing is kept"}),
 ("what a start that finds the topic new names", RUN,
  [(EN, "ranges = lost.iter().map(ProgressMarker::range_token).collect();", "let _ = lost;")], {FOUND: "p0-10-19"}),
 ("a commit that moves nothing clears nothing", RUN,
  [(FR, "if through.is_some_and(|through| through >= position) {", "if through.is_none_or(|through| through >= position) {")],
  {FOUND: "p0-20-29"}),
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
