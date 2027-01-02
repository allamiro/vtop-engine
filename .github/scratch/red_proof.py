#!/usr/bin/env python3
"""Show that each new test fails without the handling it is for.

Each entry takes one piece of handling out of the source, builds, runs the tests
that guard it, and wants every one of them to FAIL. The source must still
compile: a build error proves nothing. `--check` only looks whether every piece
is found exactly once. `--shard I/N` runs a part.
"""

import argparse
import re
import subprocess
import sys
from pathlib import Path

STORE = "crates/vtop-meta/src/raft/store.rs"
INSTALL = ["-p", "vtop-meta", "--test", "interrupted_snapshot_install"]

SWEEP = "a_follower_that_stops_in_the_middle_of_an_install_holds_what_it_says_and_catches_up"
STOPS = "an_open_that_saves_the_purged_entry_can_stop_anywhere"
LEFT = "a_log_that_begins_after_a_snapshot_has_the_term_from_a_snapshot"

EXACT = "        .find(|snapshot| snapshot.last_index.checked_add(1) == first)\n        .or(published.last())\n"

# name, [(file, old, new)], [(cargo target, [tests])]
ENTRIES = [
    (
        "the entry is saved at the open",
        [(STORE, "            storage.save_purged(term, index)?;\n            Ok(id(term, index))\n", "            Ok(id(term, index))\n")],
        [(INSTALL, [STOPS, LEFT])],
    ),
    (
        "the snapshot that ends where the log begins comes first",
        [(STORE, EXACT, "        .next()\n")],
        [(INSTALL, [LEFT])],
    ),
    (
        "the newest snapshot when none ends there",
        [(STORE, EXACT, "        .find(|snapshot| snapshot.last_index.checked_add(1) == first || first.is_none())\n")],
        [(INSTALL, [LEFT])],
    ),
    (
        "the term is the one of the snapshot",
        [(STORE, "        .map(|snapshot| (snapshot.last_term, snapshot.last_index));\n    match covered {\n        Some((term, index)) if index > 0 => {\n            storage.save_purged(term, index)?;\n",
          "        .map(|snapshot| (snapshot.last_term, snapshot.last_index));\n    match covered {\n        Some((term, index)) if index > 0 => {\n            let term = match first {\n                Some(first) => storage.log().read_range(first, first + 1)?[0].term,\n                None => term,\n            };\n")],
        [(INSTALL, [SWEEP, LEFT])],
    ),
]


def apply(edits):
    """Apply `edits` and return the sources as they were."""
    before = {}
    for path, old, new in edits:
        text = Path(path).read_text()
        before.setdefault(path, text)
        found = text.count(old)
        if found != 1:
            restore(before)
            raise SystemExit(f"{path}: found {found} times, wanted once:\n{old}")
        Path(path).write_text(text.replace(old, new))
    return before


def restore(before):
    for path, text in before.items():
        Path(path).write_text(text)


def cargo(target, *args):
    command = ["cargo", "test", "--locked", *target, *args]
    return subprocess.run(
        command, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, timeout=1500
    )


def prove(name, edits, runs):
    """What is wrong with the proof, or nothing."""
    wrong = []
    before = apply(edits)
    try:
        for target, tests in runs:
            built = cargo(target, "--no-run")
            if built.returncode != 0:
                print(built.stdout[-6000:])
                wrong.append(f"{name}: does not build")
                continue
            for test in tests:
                ran = cargo(target, "--", test)
                failed = re.search(rf"^test \S*{test} \.\.\. FAILED$", ran.stdout, re.M)
                # The test's own, or else the last one: a test may make a thread or a
                # sync panic on purpose, and its threads may panic after it.
                own = rf"thread '\S*{test}'.* panicked at .*(?:\n.*){{0,4}}"
                reasons = re.findall(own, ran.stdout) or re.findall(
                    r"panicked at .*(?:\n.*){0,4}", ran.stdout
                )
                print(f"  {test}: {'red' if failed else 'NOT RED'}")
                if failed:
                    print("    " + (reasons[-1] if reasons else "").replace("\n", "\n    "))
                else:
                    print(ran.stdout[-3000:])
                    wrong.append(f"{name}: {test} did not fail")
    finally:
        restore(before)
    return wrong


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--check", action="store_true")
    parser.add_argument("--shard", default="0/1")
    parser.add_argument("--only", default="", help="the entries that tests of these names guard, with commas")
    args = parser.parse_args()
    if args.check:
        for name, edits, _ in ENTRIES:
            restore(apply(edits))
        print(f"{len(ENTRIES)} entries apply")
        return
    index, count = (int(part) for part in args.shard.split("/"))
    wrong = []
    chosen = [e for e in ENTRIES if any(name in str(e[2]) for name in args.only.split(","))]
    if not chosen:
        sys.exit(f"no entry has a test like {args.only}")
    for name, edits, runs in chosen[index::count]:
        print(f"== without: {name}", flush=True)
        wrong += prove(name, edits, runs)
        sys.stdout.flush()
    for problem in wrong:
        print(f"::error::{problem}")
    sys.exit(1 if wrong else 0)


if __name__ == "__main__":
    main()
