"""Each part of the change taken out alone. It has to compile, and the named tests
have to fail with the text given."""
import re, subprocess, sys
KS, WA = "crates/vtop-adapters/src/kafka_source.rs", "crates/vtop-adapters/src/waiting.rs"
B = ["cargo", "test", "-p", "vtop-adapters", "--features", "kafka", "--lib", "--locked", "--no-fail-fast", "--"]
W = B + ["waiting::", "partitions_that_wait", "what_the_client_is_past", "a_slow_look_does_not"]
O, ONCE = B + ["what_is_removed_is_counted"], "what_is_removed_is_counted_when_the_last_partition_is_left_out"
G, L = B + ["what_the_client_is_past"], B + ["--ignored", "scratch_an_aborted"]
SLOW, OVER, ON = "one_that_nothing_is_read_of_is_named_and_a_slow_one_is_not", "a_partition_that_had_its_turn_starts_over", "one_that_was_read_on_does_not_wait_without_an_answer"
NAMES, PAST, LATE, LIVE = "partitions_that_wait_are_named_after_ten_minutes", "what_the_client_is_past_does_not_wait", "a_slow_look_does_not_hold_the_next_line_back", "scratch_an_aborted_transaction_does_not_wait"
POS, POS12 = "let position = next.get(key).max(stands_at.get(key)).copied();", "let position = next_offset.max(stands_at.get(&key).copied());"
LOOK, SAY = "self.waiting.look(key, position, *low, *high, began);", "        self.say_what_waits(began);\n"
LOOK12 = "self.waiting\n                    .look(&key, position, low_watermark, high_watermark, began);"
BOTH = [
 ("one that is read starts over", W, [(WA, "        if since.next == next {\n", "        if since.next == next || since.lag > 0 {\n")], {SLOW: "t[2] lag 999990", OVER: "t[0] lag 9"}),
 ("one at its end does not wait", W, [(WA, "        if lag == 0 {\n", "        if lag == 0 && high < 0 {\n")], {SLOW: "t[3] lag 0"}),
 ("one that was read on, without an answer", W, [(WA, "        if next.is_some() && stood_at", "        if next.is_none() && stood_at")], {ON: "t[0] lag 5"}),
 ("the names stop at ten", W, [(WA, "            .take(NAMED)\n", "            .take(NAMED * 9)\n")], {"a_line_names_ten_and_counts_all": "left: 60"}),
]
MAIN = BOTH + [
 ("the client's own position", W, [(KS, POS, POS.replace(".max(stands_at.get(key)).copied()", ".copied().filter(|_| stands_at.len() < usize::MAX)"))], {PAST: "t[0] lag 5"}),
 ("the client's own position, with a broker", L, [(KS, POS, POS.replace(".max(stands_at.get(key)).copied()", ".copied().filter(|_| stands_at.len() < usize::MAX)"))], {LIVE: "aborted[0] lag "}),
 ("the look tells that one was read on", W, [(KS, "            self.waiting.read_on(key, position);\n", "")], {NAMES: "t[9] lag 4"}),
 ("the look once a minute tells it", W, [(KS, LOOK, LOOK.replace("self.waiting.look(", "let _ = ("))], {NAMES: "one line containing", PAST: "t[0] lag 2"}),
 ("a wait counts from the start of the look", W, [(KS, LOOK, LOOK.replace("began", "Instant::now()"))], {LATE: "s of "}),
 ("the limiter gets the start of the look", W, [(KS, SAY, SAY.replace("began", "Instant::now()"))], {LATE: "after the look began"}),
 ("one that was just left out is asked for once", O, [(KS, "                self.assigned.retain(|key| !self.unreadable.leaves_out(key));\n", "")], {ONCE: "counted: "}),
 ("not one that is not assigned any more", W, [(KS, "        self.waiting\n            .retain(|key| self.assigned.binary_search(key).is_ok());\n", "")], {NAMES: "t[4] lag 5"}),
 ("not one that latest begins at an unknown place", W, [(KS, "            } else if !resets_to_latest(&self.cfg.auto_offset_reset) {\n                from_start", "            } else {\n                from_start")], {NAMES: "t[1] lag 5"}),
 ("nothing waits when nothing is assigned", W, [(KS, "            self.waiting.retain(|_| false);\n            self.say", "            self.say")], {PAST: "nothing is read"}),
 ("and the gauge goes down", G, [(KS, "            self.waiting.retain(|_| false);\n            self.say_what_waits(Instant::now());\n", "            self.waiting.retain(|_| false);\n")], {PAST: "the gauge stands still"}),
]
V012 = BOTH + [
 ("not one that is not assigned any more", W, [(KS, "        self.waiting\n            .retain(|key| self.assigned.binary_search(key).is_ok());\n", "")], {NAMES: "t[4] lag 5"}),
 ("the client's own position", W, [(KS, POS12, "let position = next_offset.filter(|_| stands_at.len() < usize::MAX);")], {PAST: "t[0] lag 5"}),
 ("the client's own position, with a broker", L, [(KS, POS12, "let position = next_offset.filter(|_| stands_at.len() < usize::MAX);")], {LIVE: "aborted[0] lag "}),
 ("the look tells that one was read on", W, [(KS, "            self.waiting.read_on(&key, position);\n", "")], {NAMES: "t[9] lag 4"}),
 ("the look once a minute tells it", W, [(KS, LOOK12, "let _ = (&key, position, low_watermark, high_watermark, began);")], {NAMES: "one line containing", PAST: "t[0] lag 2"}),
 ("a wait counts from the start of the look", W, [(KS, LOOK12, LOOK12.replace("began", "Instant::now()"))], {LATE: "s of "}),
 ("the limiter gets the start of the look", W, [(KS, SAY, SAY.replace("began", "Instant::now()"))], {LATE: "after the look began"}),
 ("not one that latest begins at an unknown place", W, [(KS, "if let (Some(tpl), false) = (&committed, resets_to_latest(&self.cfg.auto_offset_reset)) {", "if let (Some(tpl), false) = (&committed, false) {")], {NAMES: "t[1] lag 5"}),
 ("nothing waits when nothing is assigned", W, [(KS, "            self.waiting.retain(|_| false);\n", "")], {PAST: "nothing is read"}),
]
CASES = {"main": MAIN, "0.12": V012}[sys.argv[1]]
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
subprocess.run([sys.executable, ".github/scratch/live_test.py"], check=True)
subprocess.run(["git", "add", "crates"], check=True)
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
