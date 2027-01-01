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

FLOOR = "crates/vtop-broker/src/replication/durable_floor.rs"
REPL = "crates/vtop-broker/src/replication/mod.rs"
DATA_NODE = "crates/vtop-node/src/data_node.rs"

SEGMENT = "crates/vtop-log/src/segment.rs"
SET = "crates/vtop-log/src/segment_set.rs"
MARKER = "crates/vtop-log/src/marker_sync.rs"

UNIT = ["-p", "vtop-broker", "--lib"]
LOG_UNIT = ["-p", "vtop-log", "--lib"]
BESIDE_LOG = ["-p", "vtop-log", "--test", "marker_beside_records"]
BESIDE_BROKER = ["-p", "vtop-broker", "--test", "marker_beside_records"]
EARLY = ["-p", "vtop-broker", "--test", "early_floor"]
NODE = ["-p", "vtop-node", "--bin", "vtop-node"]

BESIDE = "the_floor_is_synced_beside_the_next_append_and_not_after_it"
ANSWERED = "an_append_is_answered_only_when_the_mark_before_it_is_on_disk"
SHARED = "marks_that_arrive_during_a_write_do_not_wait_and_share_the_next"
STOPPED = "a_follower_that_stopped_writes_its_floor_no_more"
SWEEP = "a_power_loss_at_any_operation_leaves_the_floor_an_acknowledgement_promised"

NAMED = "the_marker_gets_its_name_only_when_both_syncs_are_done"
FAILED = "a_commit_with_one_failed_sync_fails_and_closes_the_segment"
SAME_TIME = "the_records_and_their_marker_are_synced_at_the_same_time"
ONE_THREAD = "one_thread_serves_the_range_through_rolls_cuts_and_repairs"
LOSS = "a_power_loss_loses_no_record_when_the_"
LOG_SWEEPS = [LOSS + f"{first}_synced_first_{v}" for first in ("records_are", "marker_is") for v in ("v1", "v2")]
BROKER_SWEEPS = [
    f"a_{role}_keeps_what_it_answered_when_its_{first}_synced_first"
    for role in ("follower", "leader")
    for first in ("records_are", "marker_is")
]


def marker_first(sweeps):
    return [name for name in sweeps if "marker_is_synced_first" in name]


# name, [(file, old, new)], [(cargo target, [tests])]
ENTRIES = [
    (
        "the thread is told that the mark moved",
        [(REPL, "            if visible > shown {\n", "            if visible > shown && false {\n")],
        [
            (EARLY, [BESIDE, SHARED]),
            (NODE, ["the_follower_of_a_node_stores_a_later_mark_without_another_append"]),
        ],
    ),
    (
        "the answer of one append waits for the floor",
        [
            (
                REPL,
                "                if barrier {\n                    self.durable_floor.persist();\n",
                "                if barrier && false {\n                    self.durable_floor.persist();\n",
            )
        ],
        [(EARLY, [ANSWERED, SWEEP])],
    ),
    (
        "the answer of a group waits for the floor",
        [
            (
                REPL,
                "(epoch, tail);\n                self.durable_floor.persist();\n",
                "(epoch, tail);\n",
            )
        ],
        [(EARLY, [ANSWERED, SWEEP])],
    ),
    (
        "a mark is taken without waiting for the disk",
        [(REPL, "self.durable_floor.mark_moved();", "self.durable_floor.persist();")],
        [(EARLY, [SHARED])],
    ),
    (
        "a stop ends the thread",
        [(REPL, "        self.durable_floor.stop_writing_early();\n", "")],
        [(EARLY, [STOPPED])],
    ),
    (
        "a stop ends the thread also when the last commit failed",
        [
            (
                REPL,
                "        self.durable_floor.stop_writing_early();\n        let committed = committed?;\n",
                "        let committed = committed?;\n        self.durable_floor.stop_writing_early();\n",
            )
        ],
        [(EARLY, [STOPPED])],
    ),
    (
        "the thread looks again whether it was stopped, once it has the file",
        [
            (
                FLOOR,
                "            if self.lock_early().stopped {\n                return;\n",
                "            if self.lock_early().stopped {\n                self.save_mark(&mut file);\n"
                "                return;\n",
            )
        ],
        [(UNIT, ["a_write_that_had_not_begun_at_the_stop_is_never_made"])],
    ),
    (
        "the thread ends with its follower",
        [
            (
                FLOOR,
                "    fn drop(&mut self) {\n        self.shared.tell_to_stop();\n",
                "    fn drop(&mut self) {\n",
            )
        ],
        [(UNIT, ["the_thread_ends_with_its_follower"])],
    ),
    (
        "a node asks for the thread",
        [
            (
                DATA_NODE,
                "if let Err(problem) = follower.write_floor_early() {",
                "if let Err(problem) = Ok::<(), std::io::Error>(()) {",
            )
        ],
        [(NODE, ["the_follower_of_a_node_stores_a_later_mark_without_another_append"])],
    ),
    (
        "the marker's name waits for the sync of the records",
        [
            (
                SEGMENT,
                "thread.sync_both(unsynced, || self.file.sync_data());",
                "thread.sync_both(unsynced, || Ok(()));",
            )
        ],
        # With the records synced first the gate waits for a sync that never comes
        # here, which would be red without saying anything about records.
        [(BESIDE_LOG, [NAMED, *marker_first(LOG_SWEEPS)]), (BESIDE_BROKER, marker_first(BROKER_SWEEPS))],
    ),
    (
        "the marker's name waits for the sync of the marker",
        [(MARKER, "let synced = file.sync_data();", "let synced: io::Result<()> = Ok(());")],
        [(BESIDE_LOG, [NAMED, *LOG_SWEEPS]), (BESIDE_BROKER, BROKER_SWEEPS)],
    ),
    (
        "an error of the marker's sync fails the commit",
        [
            (
                SEGMENT,
                "\n            .and(marker_synced.map_err(|source| io_error(&temporary, source)));",
                ";\n        let _ = marker_synced;",
            )
        ],
        [(BESIDE_LOG, [FAILED])],
    ),
    (
        "an error of the records' sync fails the commit",
        [
            (
                SEGMENT,
                "let synced = records\n            .map_err(|source| io_error(&self.path, source))\n",
                "let _ = records;\n        let synced = Ok::<(), LogError>(())\n",
            )
        ],
        [(BESIDE_LOG, [FAILED])],
    ),
    (
        "a thread that ended without an answer fails the commit",
        [(SEGMENT, "unwrap_or_else(|ended| Err(ended.into()))", "unwrap_or(Ok(()))")],
        [(BESIDE_LOG, [FAILED])],
    ),
    (
        "a failed commit closes the segment",
        [
            (
                SEGMENT,
                "        self.poisoned = true;\n        let marker_sync = self.marker_sync.clone();\n",
                "        let marker_sync = self.marker_sync.clone();\n",
            )
        ],
        [(BESIDE_LOG, [FAILED])],
    ),
    (
        "both syncs run at the same time",
        [
            (
                SEGMENT,
                "let marker_sync = self.marker_sync.clone();",
                "let marker_sync: SharedMarkerSync = None;",
            )
        ],
        [(BESIDE_LOG, [SAME_TIME, ONE_THREAD])],
    ),
    (
        "a new tail goes on with the thread",
        [
            (
                SET,
                "        tail.set_marker_sync(self.marker_sync.clone());\n        self.active = Some(tail);",
                "        tail.set_marker_sync(None);\n        self.active = Some(tail);",
            )
        ],
        [(BESIDE_LOG, [ONE_THREAD])],
    ),
    (
        "a range opened again goes on with the thread",
        [
            (
                SET,
                "        *self = rebuilt;\n        self.marker_sync = marker_sync;\n",
                "        *self = rebuilt;\n        drop(marker_sync);\n",
            )
        ],
        [(BESIDE_LOG, [ONE_THREAD])],
    ),
    (
        "the thread is joined when the log is dropped",
        [(MARKER, "let _ = thread.join();", "drop(thread);")],
        [(LOG_UNIT, ["the_thread_has_ended_when_the_log_is_dropped"])],
    ),
    (
        "no thread before there are records to commit",
        [(MARKER, "State::NotStarted) && !new_records", "State::NotStarted) && !new_records && false")],
        [
            (LOG_UNIT, ["no_thread_before_there_are_records_to_commit"]),
            (BESIDE_LOG, [ONE_THREAD]),
        ],
    ),
    (
        "a node asks for both syncs at once",
        [(DATA_NODE, "    set.sync_marker_beside_records();\n    if let", "    let _ = &mut set;\n    if let")],
        [(NODE, ["the_log_of_a_node_syncs_its_marker_beside_the_records"])],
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
                # The last one: a test may make a thread or a sync panic on purpose.
                reasons = re.findall(r"panicked at .*(?:\n.*){0,4}", ran.stdout)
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
    args = parser.parse_args()
    if args.check:
        for name, edits, _ in ENTRIES:
            restore(apply(edits))
        print(f"{len(ENTRIES)} entries apply")
        return
    index, count = (int(part) for part in args.shard.split("/"))
    wrong = []
    # A test that fails as it is proves nothing when it fails below.
    print("== with everything in place", flush=True)
    chosen = ENTRIES[index::count]
    for target, test in sorted({(tuple(t), x) for _, _, runs in chosen for t, xs in runs for x in xs}):
        ran = cargo(list(target), "--", test)
        green = re.search(rf"^test \S*{test} \.\.\. ok$", ran.stdout, re.M)
        print(f"  {test}: {'green' if green else 'NOT GREEN'}", flush=True)
        if not green:
            print(ran.stdout[-3000:])
            wrong.append(f"{test} does not pass with everything in place")
    for name, edits, runs in chosen:
        print(f"== without: {name}", flush=True)
        wrong += prove(name, edits, runs)
        sys.stdout.flush()
    for problem in wrong:
        print(f"::error::{problem}")
    sys.exit(1 if wrong else 0)


if __name__ == "__main__":
    main()
