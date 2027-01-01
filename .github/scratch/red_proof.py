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

GROUP = "crates/vtop-broker/src/group_commit.rs"
BROKER = "crates/vtop-broker/src/lib.rs"
NATIVE = "crates/vtop-kafka/src/native.rs"
BRIDGE = "crates/vtop-kafka/src/bridge.rs"
SLOT = "crates/vtop-kafka/src/slot.rs"
GATEWAY = "crates/vtop-kafka/src/gateway.rs"
PIPE = "crates/vtop-kafka/src/gateway/pipeline.rs"
CONFIG = "crates/vtop-node/src/config.rs"

BROKER_LIB = ["-p", "vtop-broker", "--lib"]
BROKER_GC = ["-p", "vtop-broker", "--test", "group_commit"]
BROKER_NET = ["-p", "vtop-broker", "--test", "networked_replication"]
BROKER_INHERITED = ["-p", "vtop-broker", "--test", "inherited_records"]
KAFKA_LIB = ["-p", "vtop-kafka", "--lib"]
KAFKA_SHARED = ["-p", "vtop-kafka", "--test", "shared_producer"]
NODE = ["-p", "vtop-node", "--bin", "vtop-node"]

# name, [(file, old, new)], [(cargo target, [tests])]
ENTRIES = [('the old name is never removed',
  [('crates/vtop-log/src/segment_set.rs',
    '    remove_files_named(env, directory, FIRST_SEGMENT_OLD_STEM)?;\n    env.storage\n',
    '    env.storage\n'),
   ('crates/vtop-log/src/segment_set.rs',
    '    if base_offset == 0 {\n        remove_files_named',
    '    if base_offset == u64::MAX {\n        remove_files_named')],
  [(['-p', 'vtop-log', '--test', 'old_first_name'],
    ['a_range_opens_again_without_its_old_first_segment',
     'a_range_opens_wherever_the_removal_of_its_old_first_segment_stops',
     'a_range_opens_with_any_of_the_old_files_left_and_the_marker'])]),
 ('a retention removes the old name only with a segment at offset 0',
  [('crates/vtop-log/src/segment_set.rs',
    '    remove_files_named(env, directory, FIRST_SEGMENT_OLD_STEM)?;\n    env.storage\n',
    '    env.storage\n')],
  [(['-p', 'vtop-log', '--test', 'old_first_name'],
    ['the_marker_of_a_later_retention_settles_what_an_older_release_left'])]),
 ('a cut does not remove the old name',
  [('crates/vtop-log/src/segment_set.rs',
    '    if base_offset == 0 {\n        remove_files_named',
    '    if base_offset == u64::MAX {\n        remove_files_named')],
  [(['-p', 'vtop-log', '--test', 'old_first_name'],
    ['a_range_opens_again_without_its_old_first_segment',
     'a_range_opens_wherever_the_removal_of_its_old_first_segment_stops'])]),
 ('the marker of a retention goes before the files with the old name',
  [('crates/vtop-log/src/segment_set.rs',
    '    remove_files_named(env, directory, FIRST_SEGMENT_OLD_STEM)?;\n    env.storage\n',
    '    env.storage\n'),
   ('crates/vtop-log/src/segment_set.rs',
    '        env.storage\n'
    '            .remove_file(&marker)\n'
    '            .map_err(|source| io_error(&marker, source))?;\n'
    '        env.storage\n'
    '            .sync_dir(directory)\n'
    '            .map_err(|source| io_error(directory, source))?;\n'
    '    }\n'
    '    Ok(())\n'
    '}\n'
    '\n'
    '/// Zero if the segment has none.\n',
    '        env.storage\n'
    '            .remove_file(&marker)\n'
    '            .map_err(|source| io_error(&marker, source))?;\n'
    '        env.storage\n'
    '            .sync_dir(directory)\n'
    '            .map_err(|source| io_error(directory, source))?;\n'
    '    }\n'
    '    remove_files_named(env, directory, FIRST_SEGMENT_OLD_STEM)?;\n'
    '    env.storage\n'
    '        .sync_dir(directory)\n'
    '        .map_err(|source| io_error(directory, source))\n'
    '}\n'
    '\n'
    '/// Zero if the segment has none.\n'),
   ('crates/vtop-log/src/segment_set.rs',
    '    if base_offset == 0 {\n        remove_files_named',
    '    if base_offset == u64::MAX {\n        remove_files_named')],
  [(['-p', 'vtop-log', '--test', 'old_first_name'],
    ['a_range_opens_wherever_the_removal_of_its_old_first_segment_stops'])]),
 ('the refusal does not explain the old name',
  [('crates/vtop-log/src/segment_set.rs',
    '    if before.path.file_stem() == Some(FIRST_SEGMENT_OLD_STEM.as_ref()) {',
    '    if before.path.file_stem() == Some("none".as_ref()) {')],
  [(['-p', 'vtop-log', '--test', 'old_first_name'],
    ['a_gap_behind_an_old_first_segment_is_refused_and_explained'])])]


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
                reason = re.search(r"panicked at .*(?:\n.*){0,4}", ran.stdout)
                print(f"  {test}: {'red' if failed else 'NOT RED'}")
                if failed:
                    print("    " + (reason.group(0) if reason else "").replace("\n", "\n    "))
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
    args = parser.parse_args()
    if args.check:
        for name, edits, _ in ENTRIES:
            restore(apply(edits))
        print(f"{len(ENTRIES)} entries apply")
        return
    index, count = (int(part) for part in args.shard.split("/"))
    wrong = []
    for name, edits, runs in ENTRIES[index::count]:
        print(f"== without: {name}", flush=True)
        wrong += prove(name, edits, runs)
        sys.stdout.flush()
    for problem in wrong:
        print(f"::error::{problem}")
    sys.exit(1 if wrong else 0)


if __name__ == "__main__":
    main()
