"""Each part of the change taken out alone. It has to compile, and the named tests
have to fail with the text given."""
import re, subprocess, sys
ENG = "crates/vtop-cli/src/engine.rs"; KS = "crates/vtop-adapters/src/kafka_source.rs"
C = ["cargo", "test", "-p", "vtop-cli", "--no-default-features", "--lib", "--locked", "--", "only_the_passes_of_run"]
K = ["cargo", "test", "-p", "vtop-adapters", "--features", "kafka", "--lib", "--locked", "--", "one_full_topic_ends", "a_failed_topic_keeps"]
L = ["cargo", "test", "-p", "vtop-cli", "--test", "integration_kafka_to_minio", "--locked", "--", "--ignored", "the_partitions_of_one_busy"]
SAYS, ONE, FAILED, TURNS = "only_the_passes_of_run_say_that_another_follows", "one_full_topic_ends_a_pass_that_another_follows", "a_failed_topic_keeps_the_pass_going", "the_partitions_of_one_busy_topic_take_turns"
ENGINE = [
 ("run says that another pass follows", C, [(ENG, "        if !force_flush {\n            adapter.another_pass_follows();", "        if force_flush && !force_flush {\n            adapter.another_pass_follows();")], {SAYS: "a pass of `run`"}),
 ("process-once and the stop do not", C, [(ENG, "        if !force_flush {\n            adapter.another_pass_follows();", "        if force_flush || !force_flush {\n            adapter.another_pass_follows();")], {SAYS: "once.contains"}),
]
KAFKA = [
 ("only when another pass follows", K, [(KS, "self.ends_at_a_full_topic && self.full_topics > 0 && !self.failed", "self.full_topics > 0 && !self.failed")], {ONE: "at its records"}),
 ("not once a topic failed", K, [(KS, "self.ends_at_a_full_topic && self.full_topics > 0 && !self.failed", "self.ends_at_a_full_topic && self.full_topics > 0")], {FAILED: "leaves_the_rest"}),
 ("the pass ends at the full topic", L, [(KS, "        acc.ends_at_a_full_topic = another_pass_follows;\n", "        acc.ends_at_a_full_topic = another_pass_follows && false;\n")], {TURNS: "partitions had a turn in"}),
 ("nothing is paused", L, [(KS, "                    if acc.leaves_the_rest() {\n                        return Ok(true);\n                    }\n", ""), (KS, "                    Ok(acc.all_full(assigned_topics))\n", "                    Ok(acc.all_full(assigned_topics) || acc.leaves_the_rest())\n")], {TURNS: "partitions had a turn in"}),
 ("for one pass only", L, [(KS, "std::mem::take(&mut self.another_pass_follows)", "self.another_pass_follows")], {TURNS: "records in the only pass"}),
]
CASES = {"engine": ENGINE, "kafka": KAFKA, "--dry": ENGINE + KAFKA}[sys.argv[1]]
def apply(edits):
    for path, old, new in edits:
        with open(path) as f: text = f.read()
        if text.count(old) != 1: sys.exit(f"{path}: {text.count(old)} times: {old}")
        if old == new: sys.exit(f"CHANGES NOTHING: {old}")
        with open(path, "w") as f: f.write(text.replace(old, new))
    if subprocess.run(["git", "diff", "--quiet", "--", "crates"]).returncode != 1: sys.exit(f"CHANGES NOTHING: {edits}")
def failed_tests(out):
    """From the list at the end: a line that the product writes past the test's
    capture can cut a `test ... FAILED` line in two."""
    if "\nfailures:\n" not in out: return []
    return [l.strip() for l in out.rsplit("\nfailures:\n", 1)[1].split("\ntest result", 1)[0].splitlines() if l.strip()]
def reset(): subprocess.run(["git", "checkout", "-q", "--", "crates"], check=True)
if subprocess.run(["git", "diff", "--quiet", "--", "crates"]).returncode: sys.exit("unstaged changes in crates")
dry, bad = "--dry" in sys.argv, []
# Control: with nothing taken out, every test that is to fail runs and passes. A
# test that is not built, or that a filter does not match, is no proof.
wanted = {}
for _, command, _, tests in CASES: wanted.setdefault(tuple(command), set()).update(tests)
for command, tests in wanted.items():
    if dry: break
    run = subprocess.run(command, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    passed = {n.split("::")[-1] for n in re.findall(r"^test (\S+) \.\.\. (?!ignored)", run.stdout, re.M)} if run.returncode == 0 else set()
    print("control:", *command, "->", len(passed), "passed; not run or not green:", sorted(tests - passed), flush=True)
    if run.returncode or tests - passed: print(run.stdout[-3000:]); sys.exit("the control is not green")
for name, command, edits, tests in CASES:
    apply(edits)
    if dry: reset(); continue
    print(f"\n===== without: {name}", flush=True)
    # A take-out that does not compile proves nothing about a test, so it is
    # told from a failed test, and the script stops at the first one.
    till = command.index("--") if "--" in command else len(command)
    built = subprocess.run(command[:till] + ["--no-run"], stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    if built.returncode:
        reset(); print(built.stdout[-4000:]); sys.exit(f"DID NOT COMPILE without: {name}")
    run = subprocess.run(command, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    reset()
    failed = failed_tests(run.stdout)
    print(f"exit {run.returncode}; failed:", *failed, sep="\n    ", flush=True)
    ok = run.returncode == 101 and "test result: FAILED" in run.stdout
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
