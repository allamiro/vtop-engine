"""Take out the end of the time for a range in parts, and check that its test fails for the reason given."""
import subprocess, sys
C = ["cargo", "test", "-p", "vtop-cli", "--no-default-features", "--lib", "--locked", "--no-fail-fast", "--", "source_matrix::owed::"]
A = ["cargo", "test", "-p", "vtop-adapters", "--no-default-features", "--lib", "--locked", "--no-fail-fast", "--", "held_back"]
SP = "crates/vtop-adapters/src/syslog_spool_source.rs"
OW = "crates/vtop-cli/src/engine/owed.rs"
T = "a_range_in_parts_leaves_time_for_the_other_files"
CASES = [
 ("nothing", C, [], {}),
 ("the end of the time", C, [(OW, "            if from < to && owed.file.is_some() && is_over(until) {\n", "            if from < from && owed.file.is_some() && is_over(until) {\n")], {T: "forced: false: 0 of 10 left"}),
 ("a forced pass without an end", C, [(OW, "let until = (!force).then_some(until);", "let until = Some(until).filter(|_| force || !force);")], {T: "forced: true: one pass for all of it"}),
 ("the file that is kept", C, [(OW, "                Ok(true) => return Some(Reached::Same(file.clone())),", "                Ok(true) => {}")], {"a_file_that_goes_between_two_parts_is_read_to_the_end": ["removed: ", "lost", "failed (8 of 10)"]}),
 ("the spool that waits", C, [(OW, "            spools.hold_back_replacements(self.owed.spools_in_parts());", "            spools.hold_back_replacements(Default::default());")], {"a_file_that_goes_between_two_parts_is_read_to_the_end": ["SyslogSpool", "start 1"]}),
 ("the check of a read", A, [(SP, "        seen.is_some_and(|seen| seen.inode != Some(*inode))", "        seen.is_some_and(|seen| seen.inode.is_none() && *inode > 0)")], {"a_spool_that_is_held_back_is_read_from_its_start_later": "left: [0, 1]"}),
 ("the bound for a range without a place", C, [(OW, "            if from < to && owed.file.is_some() && is_over(until) {", "            if from < to && is_over(until) {")], {"a_range_whose_file_cannot_be_kept_is_archived_in_one_pass": "failed (8 of 10)"}),
 ("the stop between two gaps", C, [(OW, "                        if gaps.peek().is_some() && owed.file.is_some() && is_over(until) =>", "                        if gaps.peek().is_none() && owed.file.is_none() && is_over(until) =>")], {"a_pass_stops_between_two_gaps_of_a_range": "failed (2 of 10)"}),
 ("the turns", C, [(OW, "            (turns[&unit_key(start)], start_position(start))", "            (turns[&unit_key(start)].and(None::<Instant>), start_position(start))")], {"ranges_in_parts_of_two_files_take_turns": "first (6 of 10)"}),
 ("the time of the last part", C, [(OW, "        (owed.since, owed.pause) = (Instant::now(), FIRST_PAUSE);\n", "")], {"a_refusal_soon_after_a_part_is_not_reported": "left: 1"}),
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
