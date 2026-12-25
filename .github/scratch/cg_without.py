"""An older rule, or one part of the rule taken out alone: the tests named for it
have to fail, for the reason given (a text of the failure)."""
import subprocess, sys
AR = "crates/vtop-adapters/src/file_source/archived.rs"; PATCH = ".github/scratch/"
A = ["cargo", "test", "-p", "vtop-adapters", "--lib", "--locked", "--no-fail-fast", "--", "file_source::archived"]
E = ["cargo", "test", "-p", "vtop-cli", "--no-default-features", "--features", "postgres", "--lib", "--locked", "--no-fail-fast", "--", "a_copy_is_not_resumed"]
UNIT = "a_copy_is_archived_as_far_as_the_committed_ranges_reach_without_a_gap"
HELD = "only_the_rows_of_the_files_asked_for_are_held"
def engine(*whys, never=()): return {t: (whys, never) for t in ("lines_on_sqlite", "whole_files_on_sqlite", "on_postgres")}
def unit(why, test=UNIT): return {test: ((why,), ())}
gone = lambda case, first, last: f"{case}: bytes {first} to {last} are in no committed batch"
ROW = [gone("BeforeTheReRead", 40, 79), gone("AndTheCopyFails", 40, 79), gone("OverOtherLines", 0, 79), gone("OverTheSameLines", 0, 79)]
NO_ROW = [gone("WithoutARow", 40, 79), gone("Superseded", 40, 79)]
AGAIN = "read_again_from = read_again_from.min(row.start_byte);"
CASES = [
 ("v0.12.13", E, PATCH + "release.patch", engine(*ROW, *NO_ROW, never=("Healthy", "AfterTheReRead", "AfterAReReadFromAbove"))),
 ("0c969070, open rows only", E, PATCH + "open-row.patch", engine(*NO_ROW, "BeforeTheReRead: the copy was read from byte 0", "AfterTheReRead: the copy was read from byte 0", never=(*ROW, "Healthy"))),
 ("rows that were not committed", E, [(AR, AGAIN, "let _ = &mut read_again_from;")], engine(gone("OverTheSameLines", 0, 39), never=(*ROW[:3], *NO_ROW))),
 ("rows that were not committed, in the source", A, [(AR, AGAIN, "let _ = &mut read_again_from;")], unit("the same first bytes, which then failed")),
 ("the end at a committed row of other bytes", A, [(AR, "} else if !same {\n                break;", "} else if !same {\n                continue;")], unit("the same first bytes, and then others")),
 ("the digest of each range", A, [(AR, "self.same[n] = self.rows[n].prefix.as_ref() == Some(&chain.digest());", "self.same[n] = true;")], unit("other bytes that fit into the gap")),
 ("the page of a row that was not committed", A, [(AR, "if !row.is_of_another_content(head) {", "if row.end_byte > 0 || !row.is_of_another_content(head) {")], unit("a failed one of a newer content")),
 ("no gap", A, [(AR, "if row.start_byte <= end && row.end_byte > end {", "if row.end_byte > end {")], unit("no row of a gap")),
 ("a row without an inode", A, [(AR, "None => !row.committed,", "None => false,")], unit("", HELD)),
]
def apply(edits):
    if isinstance(edits, str): return subprocess.run(["git", "apply", edits], check=True)
    for path, old, new in edits:
        text = open(path).read()
        if text.count(old) != 1: sys.exit(f"{path}: {text.count(old)} times: {old}")
        open(path, "w").write(text.replace(old, new))
CODE = ["--", "crates", "Cargo.lock"]
def reset():
    subprocess.run(["git", "checkout", "-q", "HEAD", *CODE], check=True); subprocess.run(["git", "clean", "-fdq", *CODE[:2]], check=True)
if subprocess.run(["git", "diff", "--quiet", "HEAD", *CODE]).returncode: sys.exit("uncommitted changes in crates")
dry, bad = "--dry" in sys.argv, []
part = {"engine": E, "adapters": A}.get(sys.argv[1])
CASES = [c for c in CASES if dry or c[1] is part]
for name, command, edits, tests in CASES:
    apply(edits)
    if dry: reset(); continue
    print(f"\n===== without: {name}" if not isinstance(edits, str) else f"\n===== the rule of {name}", flush=True)
    run = subprocess.run(command, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    reset()
    failed = [l.split()[1] for l in run.stdout.splitlines() if l.startswith("test ") and l.endswith("... FAILED")]
    ok = run.returncode == 101 and "could not compile" not in run.stdout
    for test, (whys, never) in tests.items():
        full = next((f for f in failed if f.endswith("::" + test)), None)
        if not full: ok = False; print("NOT FAILED:", test); continue
        out = run.stdout.split(f"---- {full} stdout ----", 1)[-1].split("\n---- ", 1)[0].split("\nfailures:", 1)[0]
        print(full); print("\n".join(l for l in out.strip().splitlines() if not l.startswith("{") and "Z  " not in l)[:4000], flush=True)
        for why in whys:
            if why not in out: ok = False; print("ANOTHER REASON THAN:", why)
        for why in never:
            if f"{why}: " in out or (" " in why and why in out): ok = False; print("FAILED AS WELL:", why)
    if not ok: bad.append(name); print("##### NOT AS EXPECTED"); print(run.stdout[-6000:])
if not dry:
    print("\nsummary:", len(CASES) - len(bad), "of", len(CASES), "as expected;", bad)
    sys.exit(bool(bad))
