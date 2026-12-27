"""Take out each part of the change alone and check that its tests fail, for the reason given."""
import subprocess, sys
C = ["cargo", "test", "-p", "vtop-cli", "--no-default-features", "--lib", "--locked", "--no-fail-fast", "--", "old_seed::"]
A = "crates/vtop-cli/src/engine.rs"
SILENT = "a_rewritten_file_goes_on_there_when_the_ledger_does_not_answer"
BOTH = "a_rewritten_file_goes_on_there_when_a_batch_of_the_old_content_waits_too"
LOST = ["missing: SyslogSpool", '["later ']
ANSWER = (A, "        if let Some(adapter) = self.adapters.get_mut(&rec.source_type) {\n            failpoints::hit(failpoints::BEFORE_SOURCE_COMMIT);\n            if let ProgressMarker", "        if copy.is_err() {\n            summary.still_pending += 1;\n            self.unsettled\n                .push(Unsettled::recovered_commit_failed(rec, recheck));\n            return Ok(());\n        }\n        if let Some(adapter) = self.adapters.get_mut(&rec.source_type) {\n            failpoints::hit(failpoints::BEFORE_SOURCE_COMMIT);\n            if let ProgressMarker")
FORGET = (A, "                    spools.forget_confirmed(path);\n", "                    let _ = (spools, path);\n")
CASES = [
 ("nothing", C, [], {}),
 ("both, as in v0.12.16", C, [ANSWER, FORGET], {SILENT: LOST, BOTH: LOST}),
 ("the source that is committed when the ledger does not answer", C, [ANSWER], {SILENT: LOST}),
 ("each batch of a spool that sets the position", C, [FORGET], {BOTH: LOST}),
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
