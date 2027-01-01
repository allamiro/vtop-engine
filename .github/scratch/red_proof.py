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
ENTRIES = [('below the window always reads as delivered',
  [('crates/vtop-broker/src/lib.rs',
    '                        && !self.a_quorum_holds(&state.segment, &batch[0].request) =>',
    '                        && state.segment.next_offset() == 0\n'
    '                        && !self.a_quorum_holds(&state.segment, &batch[0].request) =>')],
  [(['-p', 'vtop-broker', '--test', 'group_commit'],
    ['a_retry_below_the_window_is_not_called_persisted_before_a_quorum_holds_it']),
   (['-p', 'vtop-kafka', '--test', 'shared_producer'],
    ['a_retry_below_the_window_is_not_called_delivered_without_a_quorum'])]),
 ('the mark has to cover only what is below the window',
  [('crates/vtop-broker/src/lib.rs',
    '            .is_some_and(|mark| log.first_sequence_from(stored_id, stored_epoch, mark.get()) >= end)\n',
    '            .is_some_and(|mark| {\n'
    '                let _ = end;\n'
    '                mark.get()\n'
    '                    >= log\n'
    '                        .remembered_offsets(stored_id, stored_epoch)\n'
    '                        .map_or_else(|| log.next_offset(), |(oldest, _)| oldest)\n'
    '            })\n')],
  [(['-p', 'vtop-broker', '--test', 'group_commit'],
    ['a_retry_across_the_window_floor_is_not_called_persisted_past_the_mark']),
   (['-p', 'vtop-kafka', '--test', 'shared_producer'],
    ['a_retry_that_ends_past_the_mark_is_not_called_delivered_without_a_quorum'])]),
 ('a retry below the window starts no round',
  [('crates/vtop-broker/src/lib.rs',
    '        let why = match self.commit_the_log(item) {\n',
    '        let no_round = Err(NotCommitted::Waits(String::new()));\n'
    '        let why = match if item.record_count == usize::MAX {\n'
    '            self.commit_the_log(item)\n'
    '        } else {\n'
    '            no_round\n'
    '        } {\n')],
  [(['-p', 'vtop-kafka', '--test', 'shared_producer'],
    ['a_retry_below_the_window_ends_after_a_leader_restart']),
   (['-p', 'vtop-broker', '--test', 'networked_replication'],
    ['a_resend_below_the_window_brings_a_quorum_all_it_missed'])]),
 ('the round begins with the last record of the log or not at all',
  [('crates/vtop-broker/src/lib.rs',
    '                .and_then(|newest| Some((record_at(newest).ok()?, newest + 1)))\n',
    '                .filter(|_| end == 0)\n'
    '                .and_then(|newest| Some((record_at(newest).ok()?, newest + 1)))\n')],
  [(['-p', 'vtop-kafka', '--test', 'shared_producer'],
    ['a_retry_below_the_window_ends_on_a_leader_that_cannot_name_the_last_producer'])]),
 ('the mark moves past the record that was sent',
  [('crates/vtop-broker/src/lib.rs',
    'Some((record_at(newest).ok()?, newest + 1))',
    'Some((record_at(newest).ok()?, end))')],
  [(['-p', 'vtop-kafka', '--test', 'shared_producer'],
    ['a_retry_below_the_window_ends_on_a_leader_that_cannot_name_the_last_producer'])]),
 ('every retry below the window starts a round of its own',
  [('crates/vtop-broker/src/lib.rs',
    '        if missed().is_some_and(|at| at >= item.enqueued_at) {\n',
    '        if missed().is_some_and(|at| at >= item.enqueued_at && end == 0) {\n')],
  [(['-p', 'vtop-broker', '--test', 'group_commit'],
    ['retries_that_waited_through_a_round_without_a_quorum_start_none_of_their_own'])]),
 ('a round without a quorum is never forgotten',
  [('crates/vtop-broker/src/lib.rs',
    '        if missed().is_some_and(|at| at >= item.enqueued_at) {\n',
    '        if missed().is_some_and(|at| at >= item.enqueued_at || end > 0) {\n')],
  [(['-p', 'vtop-broker', '--test', 'group_commit'],
    ['retries_that_waited_through_a_round_without_a_quorum_start_none_of_their_own']),
   (['-p', 'vtop-kafka', '--test', 'shared_producer'],
    ['a_retry_below_the_window_is_not_called_delivered_without_a_quorum'])]),
 ('what the log forgot of a producer counts as below every offset',
  [('crates/vtop-log/src/segment.rs',
    '        if offset < forgotten_ends {\n',
    '        if offset < forgotten_ends.min(0) {\n')],
  [(['-p', 'vtop-log', '--test', 'producer_window_bound'],
    ['the_log_knows_which_sequences_lie_below_an_offset'])]),
 ('only the lowest set held back is remembered',
  [('crates/vtop-kafka/src/native.rs',
    '        failed.held.retain(|held| *held < set.start);\n        failed.held.insert(set.start);\n',
    '        let lowest = failed.held.first().map_or(set.start, |held| set.start.min(*held));\n'
    '        failed.held = BTreeSet::from([lowest]);\n')],
  [(['-p', 'vtop-kafka', '--test', 'shared_producer'], ['two_late_copies_after_a_restart_hold_nothing_back']),
   (['-p', 'vtop-kafka', '--lib'], ['a_set_goes_on_the_second_time_behind_any_number_of_late_copies'])]),
 ('of too many held sets the highest is forgotten',
  [('crates/vtop-kafka/src/native.rs',
    '            failed.held.pop_first();\n',
    '            failed.held.pop_last();\n')],
  [(['-p', 'vtop-kafka', '--lib'], ['a_set_goes_on_the_second_time_behind_any_number_of_late_copies'])]),
 ('held sets have no limit',
  [('crates/vtop-kafka/src/native.rs',
    '        if failed.held.len() > MAX_FAILED_SETS {\n',
    '        if failed.held.len() > MAX_FAILED_SETS * 1000 {\n')],
  [(['-p', 'vtop-kafka', '--lib'], ['a_set_goes_on_the_second_time_behind_any_number_of_late_copies'])]),
 ('a held set goes on although one before it was tried',
  [('crates/vtop-kafka/src/native.rs', '        failed.held.retain(|held| *held < set.start);\n', '')],
  [(['-p', 'vtop-kafka', '--lib'], ['a_later_set_waits_as_long_as_a_retry_can_come'])]),
 ('a set behind one that is in the log is not held once',
  [('crates/vtop-kafka/src/native.rs', 'let again = failed.held.contains(&set.start);', 'let again = true;')],
  [(['-p', 'vtop-kafka', '--lib'], ['a_later_set_waits_as_long_as_a_retry_can_come'])]),
 ('a try of a failed set does not hold the later ones again',
  [('crates/vtop-kafka/src/native.rs', '        failed.held.clear();\n', '')],
  [(['-p', 'vtop-kafka', '--lib'], ['a_later_set_waits_as_long_as_a_retry_can_come'])]),
 ('the round for the end of the log does not wait for the one under way',
  [('crates/vtop-broker/src/lib.rs',
    '                    stage.drain();\n                }\n                // Alone in its group',
    '                    let _ = stage;\n                }\n                // Alone in its group')],
  [(['-p', 'vtop-broker', '--test', 'group_commit'],
    ['the_round_of_a_retry_below_the_window_comes_after_the_one_under_way'])]),
 ('the round for the end of the log moves the mark without the commit rule',
  [('crates/vtop-broker/src/lib.rs',
    '            self.commit_through(&meta, end)\n'
    '                .map_err(|wait| NotCommitted::Waits(wait.refusal()))?\n',
    '            cluster.advance_to(end)\n')],
  [(['-p', 'vtop-broker', '--test', 'inherited_records'],
    ['v1_a_resend_below_the_window_is_under_the_rule', 'v2_a_resend_below_the_window_is_under_the_rule'])]),
 ('the lease is not judged again after the round for the end of the log',
  [('crates/vtop-broker/src/lib.rs',
    '            self.check_range(&meta, &self.range, fencing_epoch)\n'
    '                .map_err(NotCommitted::Refused)?;\n',
    '            let _ = NotCommitted::Refused;\n')],
  [(['-p', 'vtop-broker', '--test', 'inherited_records'],
    ['v1_a_resend_below_the_window_is_under_the_rule', 'v2_a_resend_below_the_window_is_under_the_rule'])]),
 ('a failed set whose records are acknowledged holds later ones back',
  [('crates/vtop-kafka/src/native.rs',
    '        self.settle(producer, log.acknowledged);\n',
    '        let _ = log.acknowledged;\n')],
  [(['-p', 'vtop-kafka', '--test', 'shared_producer'], ['a_late_copy_of_a_delivered_set_holds_nothing_back']),
   (['-p', 'vtop-kafka', '--lib'], ['a_later_set_waits_as_long_as_a_retry_can_come'])]),
 ('a set is held however often it comes',
  [('crates/vtop-kafka/src/native.rs',
    'if again && set.start <= log.next {',
    'if again && set.start == u64::MAX {')],
  [(['-p', 'vtop-kafka', '--test', 'shared_producer'], ['a_late_copy_after_a_restart_holds_nothing_back']),
   (['-p', 'vtop-kafka', '--lib'], ['a_later_set_waits_as_long_as_a_retry_can_come'])]),
 ('a set that was held is not remembered',
  [('crates/vtop-kafka/src/native.rs',
    '        failed.add(set);\n        Some(missing)\n',
    '        Some(missing)\n')],
  [(['-p', 'vtop-kafka', '--test', 'shared_producer'], ['a_set_waits_for_each_failed_one_before_it'])]),
 ('only the lowest failed set is remembered',
  [('crates/vtop-kafka/src/native.rs',
    '        if self.sets.len() > MAX_FAILED_SETS {\n',
    '        if self.sets.len() > MAX_FAILED_SETS.min(1) {\n')],
  [(['-p', 'vtop-kafka', '--test', 'shared_producer'], ['a_set_waits_for_each_failed_one_before_it']),
   (['-p', 'vtop-kafka', '--lib'], ['every_failed_set_is_remembered_whichever_failed_last'])]),
 ('failed sets of a producer have no limit',
  [('crates/vtop-kafka/src/native.rs',
    '        if self.sets.len() > MAX_FAILED_SETS {\n',
    '        if self.sets.len() > MAX_FAILED_SETS * 1000 {\n')],
  [(['-p', 'vtop-kafka', '--lib'], ['the_failed_sets_of_one_producer_are_bounded'])]),
 ('a set the log refuses for good is still waited for',
  [('crates/vtop-kafka/src/native.rs',
    '            Err(_) => gaps.forget(producer_id, set),\n',
    '            Err(_) => {}\n')],
  [(['-p', 'vtop-kafka', '--test', 'shared_producer'], ['a_retry_that_fails_for_good_is_not_waited_for'])]),
 ('a set refused before the log is still waited for',
  [('crates/vtop-kafka/src/native.rs',
    'self.gaps().forget(producer, first..first + records as u64);',
    'let _ = (producer, first + records as u64);')],
  [(['-p', 'vtop-kafka', '--test', 'shared_producer'], ['a_retry_that_fails_for_good_is_not_waited_for'])]),
 ('a success inside a failed set forgets the rest of it',
  [('crates/vtop-kafka/src/native.rs',
    '            .filter(|last| *last > end);\n',
    '            .filter(|last| *last > end && end == 0);\n')],
  [(['-p', 'vtop-kafka', '--lib'], ['a_later_success_clears_an_earlier_gap'])])]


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
