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
ENTRIES = [
    (
        "the hook runs after the flush",
        [
            (
                GROUP,
                "let hook = std::panic::catch_unwind(std::panic::AssertUnwindSafe(on_queued));",
                "let hook: std::thread::Result<()> = Ok(());",
            ),
            (
                GROUP,
                "        if let Err(panic) = hook {\n",
                "        on_queued();\n        if let Err(panic) = hook {\n",
            ),
        ],
        [
            (BROKER_LIB, ["the_hook_runs_once_the_request_is_queued_and_before_its_flush"]),
            (BROKER_GC, ["one_producer_has_two_requests_in_the_broker_and_they_commit_in_order"]),
        ],
    ),
    (
        "a panic in the hook leaves at once",
        [
            (
                GROUP,
                "let hook = std::panic::catch_unwind(std::panic::AssertUnwindSafe(on_queued));",
                "on_queued();\n        let hook: std::thread::Result<()> = Ok(());",
            )
        ],
        [(BROKER_LIB, ["a_panic_in_the_hook_still_flushes_the_group_and_passes_the_lead"])],
    ),
    (
        "the turn passes on before the broker has queued the set",
        [
            (
                NATIVE,
                "                &mut pass_on\n",
                "                pass_on();\n                &mut in_turn\n",
            )
        ],
        [
            (
                KAFKA_LIB,
                ["a_set_refused_before_queueing_notes_its_gap_before_the_next_is_dispatched"],
            )
        ],
    ),
    (
        "sets under way have no common window",
        [
            (
                NATIVE,
                ".any(|first| end.saturating_sub(*first) > PRODUCER_SEQUENCE_WINDOW)",
                ".any(|first| end.saturating_sub(*first) > PRODUCER_SEQUENCE_WINDOW * 1000)",
            )
        ],
        [
            (KAFKA_LIB, ["sets_under_way_span_the_retry_window_at_most"]),
            (KAFKA_SHARED, ["outstanding_records_never_exceed_the_retry_window"]),
        ],
    ),
    (
        "the bridge removes an entry of other sets",
        [(NATIVE, ".is_some_and(|there| Arc::ptr_eq(there, entry));", ".is_some();")],
        [(KAFKA_LIB, ["a_producers_entry_is_removed_by_its_own_sets_only"])],
    ),
    (
        "the gateway removes an entry of other sets",
        [(GATEWAY, ".is_some_and(|entry| Arc::ptr_eq(entry, &self.turnstile));", ".is_some();")],
        [(KAFKA_LIB, ["a_turn_removes_its_own_entry_only"])],
    ),
    (
        "a set is handed on without waiting for the place of the one before",
        [(PIPE, "(true, false) if placed => {", "(true, false) if placed || next.waited || true => {")],
        [
            (
                KAFKA_LIB,
                [
                    "a_later_set_is_not_dispatched_before_the_earlier_one_is_queued",
                    "a_set_that_is_slow_to_decode_is_not_overtaken",
                ],
            )
        ],
    ),
    (
        "answers leave as they come",
        [
            (
                PIPE,
                "let mut in_flight = FuturesOrdered::new();",
                "let mut in_flight = futures::stream::FuturesUnordered::new();\n"
                "        let _: Option<FuturesOrdered<std::future::Ready<()>>> = None;",
            ),
            (PIPE, "in_flight.push_back(", "in_flight.push("),
        ],
        [(KAFKA_LIB, ["answers_leave_in_request_order_when_a_later_set_finishes_first"])],
    ),
    (
        "a set behind a failed one is told the log's own answer",
        [(PIPE, "                answer.error = code;\n", "                let _ = code;\n")],
        [
            (
                KAFKA_LIB,
                [
                    "a_set_after_a_failed_one_is_never_told_out_of_order",
                    "a_bridge_swap_between_sets_stays_retryable",
                ],
            )
        ],
    ),
    (
        "a failure for good is remembered like any other",
        [
            (
                PIPE,
                "            | ErrorCode::CorruptMessage\n",
                "            | ErrorCode::CorruptMessage\n            | ErrorCode::InvalidRecord\n",
            )
        ],
        [(KAFKA_LIB, ["a_permanent_failure_does_not_rewrite_the_later_out_of_order"])],
    ),
    (
        "a session remembers every producer",
        [(PIPE, "if self.order.len() > MAX_TOLD {", "if self.order.len() > MAX_TOLD * 1000 {")],
        [(KAFKA_LIB, ["what_a_session_remembers_is_bounded"])],
    ),
    (
        "shutdown ends the session at once",
        [
            (
                PIPE,
                "                    reading = false;\n                    held = None;\n",
                "                    return Ok(());\n",
            )
        ],
        [(KAFKA_LIB, ["shutdown_answers_what_was_read_and_reads_no_more"])],
    ),
    (
        "a set that was read is started after shutdown",
        [
            (PIPE, "_ if self.closed.load(Ordering::SeqCst) => reading = false,", "_ if false => {}"),
            (
                PIPE,
                "                    reading = false;\n                    held = None;\n",
                "                    reading = false;\n",
            ),
        ],
        [(KAFKA_LIB, ["shutdown_answers_what_was_read_and_reads_no_more"])],
    ),
    (
        "the end of the connection drops what was sent before it",
        [(PIPE, "Event::Read(Ok(None)) => reading = false,", "Event::Read(Ok(None)) => return Ok(()),")],
        [(KAFKA_LIB, ["sets_sent_before_the_end_of_the_connection_are_answered"])],
    ),
    (
        "the request limit is not kept",
        [
            (
                PIPE,
                "in_flight.len() < self.config.max_in_flight_produce;",
                "in_flight.len() < self.config.max_in_flight_produce + 100;",
            )
        ],
        [(KAFKA_LIB, ["the_request_limit_of_a_connection_holds"])],
    ),
    (
        "the byte limit is not kept",
        [(PIPE, ".acquire_many_owned(share)", ".acquire_many_owned(share.min(1))")],
        [(KAFKA_LIB, ["the_byte_limit_of_a_connection_holds"])],
    ),
    (
        "the process limit is not kept",
        [
            (
                PIPE,
                "                if !std::mem::replace(&mut next.waited, true) {\n",
                "                if !next.waited {\n                    return Start::Beside(None);\n"
                "                }\n                if !std::mem::replace(&mut next.waited, true) {\n",
            )
        ],
        [(KAFKA_LIB, ["the_process_limit_holds_and_leaves_every_connection_one_set"])],
    ),
    (
        "a permit goes back with the answer",
        [
            (
                GATEWAY,
                "        let pipelined = pipelined.take();\n",
                "        let pipelined = pipelined.take().map(|mut set| {\n"
                "            set.slot = None;\n            set\n        });\n",
            )
        ],
        [(KAFKA_LIB, ["a_set_out_of_time_keeps_its_permit_until_its_append_ends"])],
    ),
    (
        "another kind of request does not wait",
        [(PIPE, "(false, true) => Start::Alone,", "(false, _) => Start::Alone,")],
        [(KAFKA_LIB, ["a_non_produce_request_drains_the_pipeline_first"])],
    ),
    (
        "a set without a producer joins others",
        [
            (
                PIPE,
                "&& matches!(sets.as_slice(), [Some(set)] if self.leads(set.lane.1));",
                "&& matches!(sets.as_slice(), [set] if set.as_ref().is_none_or(|set| self.leads(set.lane.1)));",
            )
        ],
        [(KAFKA_LIB, ["a_set_without_a_producer_goes_alone"])],
    ),
    (
        "the slot keeps the signal to itself",
        [
            (
                SLOT,
                "Some(bridge) => bridge.produce_ordered(topic, batches, sequenced, ordered),",
                "Some(bridge) => {\n                let _ = ordered;\n"
                "                bridge.produce(topic, batches, sequenced)\n            }",
            )
        ],
        [(KAFKA_LIB, ["a_bridge_in_a_slot_gives_places_too"])],
    ),
    (
        "a backend that says nothing is taken to have said it",
        [
            (
                BRIDGE,
                "        let outcome = self.produce(topic, batches, sequenced);\n        ordered();\n",
                "        ordered();\n        let outcome = self.produce(topic, batches, sequenced);\n",
            )
        ],
        [(KAFKA_LIB, ["a_bridge_without_produce_ordered_stays_serial"])],
    ),
    (
        "a frame on its way counts as silence",
        [
            (PIPE, "in_flight.is_empty() && !arriving.load(Ordering::SeqCst);", "in_flight.is_empty();"),
            (PIPE, "Event::Idle if arriving.load(Ordering::SeqCst) => {}", "Event::Idle if false => {}"),
        ],
        [(KAFKA_LIB, ["only_a_quiet_connection_is_closed_as_idle"])],
    ),
    (
        "a changed answer is not said",
        [(PIPE, "                tracing::info!(\n", "                tracing::trace!(\n")],
        [(KAFKA_LIB, ["a_changed_answer_is_said_on_the_log"])],
    ),
    (
        "the key takes any number",
        [
            (
                CONFIG,
                "if !(1..=KAFKA_MAX_IN_FLIGHT_PRODUCE).contains(&kafka.max_in_flight_produce) {",
                "if kafka.max_in_flight_produce > 1000 * KAFKA_MAX_IN_FLIGHT_PRODUCE {",
            )
        ],
        [(NODE, ["a_kafka_gateway_takes_one_to_five_produce_requests_of_a_connection"])],
    ),
    (
        "below the window always reads as delivered",
        [(BROKER, "            .is_some_and(|mark| mark.get() >= needed)\n", "            .is_some_and(|mark| mark.get() >= needed || needed > 0)\n")],
        [
            (BROKER_GC, ["a_retry_below_the_window_is_not_called_persisted_before_a_quorum_holds_it"]),
            (KAFKA_SHARED, ["a_retry_below_the_window_is_not_called_delivered_without_a_quorum"]),
        ],
    ),
    (
        "a retry below the window starts no round",
        [
            (
                BROKER,
                "        let committed = self.commit_the_log(batch[0].request.fencing_epoch);\n",
                "        let committed = match batch.len() {\n"
                "            usize::MAX => self.commit_the_log(batch[0].request.fencing_epoch),\n"
                "            _ => Err(NotCommitted::Waits(String::new())),\n        };\n",
            )
        ],
        [
            (KAFKA_SHARED, ["a_retry_below_the_window_ends_after_a_leader_restart"]),
            (BROKER_NET, ["a_resend_below_the_window_brings_a_quorum_all_it_missed"]),
        ],
    ),
    (
        "the round for the end of the log does not wait for the one under way",
        [
            (
                BROKER,
                "                    stage.drain();\n                }\n                return self.answer_below",
                "                    let _ = stage;\n                }\n                return self.answer_below",
            )
        ],
        [(BROKER_GC, ["the_round_of_a_retry_below_the_window_comes_after_the_one_under_way"])],
    ),
    (
        "the round for the end of the log moves the mark without the commit rule",
        [
            (
                BROKER,
                "            self.commit_through(&meta, end)\n"
                "                .map_err(|wait| NotCommitted::Waits(wait.refusal()))?\n",
                "            cluster.advance_to(end)\n",
            )
        ],
        [
            (
                BROKER_INHERITED,
                [
                    "v1_a_resend_below_the_window_is_under_the_rule",
                    "v2_a_resend_below_the_window_is_under_the_rule",
                ],
            )
        ],
    ),
    (
        "the lease is not judged again after the round for the end of the log",
        [
            (
                BROKER,
                "            self.check_range(&meta, &self.range, fencing_epoch)\n"
                "                .map_err(NotCommitted::Refused)?;\n",
                "            let _ = NotCommitted::Refused;\n",
            )
        ],
        [
            (
                BROKER_INHERITED,
                [
                    "v1_a_resend_below_the_window_is_under_the_rule",
                    "v2_a_resend_below_the_window_is_under_the_rule",
                ],
            )
        ],
    ),
    (
        "a failed set whose records are acknowledged holds later ones back",
        [(NATIVE, "        self.settle(producer, log.acknowledged);\n", "        let _ = log.acknowledged;\n")],
        [
            (KAFKA_SHARED, ["a_late_copy_of_a_delivered_set_holds_nothing_back"]),
            (KAFKA_LIB, ["a_later_set_waits_as_long_as_a_retry_can_come"]),
        ],
    ),
    (
        "a set is held however often it comes",
        [(NATIVE, "if again && set.start <= log.next {", "if again && set.start == u64::MAX {")],
        [
            (KAFKA_SHARED, ["a_late_copy_after_a_restart_holds_nothing_back"]),
            (KAFKA_LIB, ["a_later_set_waits_as_long_as_a_retry_can_come"]),
        ],
    ),
    (
        "a set behind one that is in the log is not held once",
        [(NATIVE, "let again = failed.held == Some(set.start);", "let again = true;")],
        [(KAFKA_LIB, ["a_later_set_waits_as_long_as_a_retry_can_come"])],
    ),
    (
        "a set that was held is not remembered",
        [(NATIVE, "        failed.add(set);\n        Some(missing)\n", "        Some(missing)\n")],
        [(KAFKA_SHARED, ["a_set_waits_for_each_failed_one_before_it"])],
    ),
    (
        "only the lowest failed set is remembered",
        [
            (
                NATIVE,
                "        if self.sets.len() > MAX_FAILED_SETS {\n",
                "        if self.sets.len() > MAX_FAILED_SETS.min(1) {\n",
            )
        ],
        [
            (KAFKA_SHARED, ["a_set_waits_for_each_failed_one_before_it"]),
            (KAFKA_LIB, ["every_failed_set_is_remembered_whichever_failed_last"]),
        ],
    ),
    (
        "failed sets of a producer have no limit",
        [
            (
                NATIVE,
                "        if self.sets.len() > MAX_FAILED_SETS {\n",
                "        if self.sets.len() > MAX_FAILED_SETS * 1000 {\n",
            )
        ],
        [(KAFKA_LIB, ["the_failed_sets_of_one_producer_are_bounded"])],
    ),
    (
        "a set the log refuses for good is still waited for",
        [(NATIVE, "            Err(_) => gaps.forget(producer_id, set),\n", "            Err(_) => {}\n")],
        [(KAFKA_SHARED, ["a_retry_that_fails_for_good_is_not_waited_for"])],
    ),
    (
        "a set refused before the log is still waited for",
        [(NATIVE, "self.gaps().forget(producer, first..first + records as u64);", "let _ = (producer, first + records as u64);")],
        [(KAFKA_SHARED, ["a_retry_that_fails_for_good_is_not_waited_for"])],
    ),
    (
        "a success inside a failed set forgets the rest of it",
        [(NATIVE, "            .filter(|last| *last > end);\n", "            .filter(|last| *last > end && end == 0);\n")],
        [(KAFKA_LIB, ["a_later_success_clears_an_earlier_gap"])],
    ),
    (
        "any success forgets what the client was told",
        [(PIPE, "self.forget(&set.lane, |first| first < set.end);", "self.forget(&set.lane, |_| true);")],
        [(KAFKA_LIB, ["a_failed_set_explains_later_ones_until_it_has_landed"])],
    ),
    (
        "a retry that fails for good goes on explaining",
        [(PIPE, "            _ => self.forget(&set.lane, |first| first == set.first),\n", "            _ => {}\n")],
        [
            (
                KAFKA_LIB,
                [
                    "a_retry_that_fails_for_good_explains_nothing_any_more",
                    "a_set_that_was_excused_is_remembered_until_it_is_refused",
                ],
            )
        ],
    ),
    (
        "the session remembers only the lowest failed set",
        [(PIPE, "if failed.len() > MAX_TOLD_SETS {", "if failed.len() > MAX_TOLD_SETS.min(1) {")],
        [
            (
                KAFKA_LIB,
                [
                    "the_second_failed_set_still_explains_a_later_one",
                    "a_failed_set_explains_later_ones_until_it_has_landed",
                ],
            )
        ],
    ),
    (
        "the session remembers every failed set",
        [(PIPE, "if failed.len() > MAX_TOLD_SETS {", "if failed.len() > MAX_TOLD_SETS * 1000 {")],
        [(KAFKA_LIB, ["what_a_session_remembers_is_bounded"])],
    ),
    (
        "a set that was excused is not remembered",
        [
            (
                PIPE,
                "                self.remember(set, code);\n            }\n            // Only",
                "            }\n            // Only",
            )
        ],
        [(KAFKA_LIB, ["a_set_that_was_excused_is_remembered_until_it_is_refused"])],
    ),
    # That the storms find a fault of this kind by themselves.
    (
        "storm: the bridge notes no failed set",
        [
            (
                NATIVE,
                "                gaps.note(producer_id, set, failure.first_missing)\n",
                "                let _ = (set, failure.first_missing);\n",
            )
        ],
        [(KAFKA_SHARED, ["producers_one_set_at_a_time_keep_their_order_in_a_storm_of_faults"])],
    ),
    (
        "storm: a set behind a failed one is told the log's own answer",
        [(PIPE, "                answer.error = code;\n", "                let _ = code;\n")],
        [
            (KAFKA_SHARED, ["producers_like_java_keep_their_order_in_a_storm_of_faults"]),
        ],
    ),
    # A client that drains before it retries meets the one above too seldom.
    (
        "storm: neither the bridge nor the session knows of a failed set",
        [
            (
                NATIVE,
                "                gaps.note(producer_id, set, failure.first_missing)\n",
                "                let _ = (set, failure.first_missing);\n",
            ),
            (PIPE, "                answer.error = code;\n", "                let _ = code;\n"),
        ],
        [(KAFKA_SHARED, ["producers_like_librdkafka_keep_their_order_in_a_storm_of_faults"])],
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
