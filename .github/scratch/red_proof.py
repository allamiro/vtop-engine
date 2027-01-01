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
SEVERAL_BELOW = "several_retries_below_the_window_ask_for_a_quorum_once"
FIVE_BEHIND_COPIES = "five_sets_at_once_go_on_behind_late_copies"

# Fewer syncs in a row.
FLOOR = "crates/vtop-broker/src/replication/durable_floor.rs"
REPL = "crates/vtop-broker/src/replication/mod.rs"
DATA_NODE = "crates/vtop-node/src/data_node.rs"

SEGMENT = "crates/vtop-log/src/segment.rs"
SET = "crates/vtop-log/src/segment_set.rs"
MARKER = "crates/vtop-log/src/marker_sync.rs"

UNIT = BROKER_LIB
LOG_UNIT = ["-p", "vtop-log", "--lib"]
BESIDE_LOG = ["-p", "vtop-log", "--test", "marker_beside_records"]
BESIDE_BROKER = ["-p", "vtop-broker", "--test", "marker_beside_records"]
EARLY = ["-p", "vtop-broker", "--test", "early_floor"]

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
SECOND_FAULT = ["-p", "vtop-log", "--test", "second_fault"]
STOP_FIRST = (
    "        // First, so that it has ended however the commit ends.\n"
    "        self.durable_floor.stop_writing_early();\n"
)
GIVE_UP = "        self.durable_floor.detach();\n"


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
        "a stop ends the thread, and then gives the file up",
        [(REPL, STOP_FIRST, ""), (REPL, GIVE_UP, "")],
        [(EARLY, [STOPPED])],
    ),
    (
        "a stop ends the thread before the last commit",
        [(REPL, STOP_FIRST, "")],
        [(EARLY, ["a_follower_whose_last_commit_panics_writes_its_floor_no_more"])],
    ),
    (
        "a stopped follower has no file",
        [(REPL, GIVE_UP, "")],
        [(EARLY, ["a_first_mark_after_the_stop_writes_no_floor"])],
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
        [(BESIDE_LOG, [NAMED, *marker_first(LOG_SWEEPS)]), (BESIDE_BROKER, marker_first(BROKER_SWEEPS)),
         (SECOND_FAULT, ["v1_marker_first_lost", "v2_marker_first_lost"])],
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
                ".any(|other| set.end.saturating_sub(other.start) > PRODUCER_SEQUENCE_WINDOW)",
                ".any(|other| set.end.saturating_sub(other.start) > PRODUCER_SEQUENCE_WINDOW * 1000)",
            )
        ],
        [
            (KAFKA_LIB, ["sets_under_way_span_the_retry_window_at_most"]),
            (KAFKA_SHARED, ["outstanding_records_never_exceed_the_retry_window", SEVERAL_BELOW]),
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
    # Pieces of the two fixes this stands on, against the tests with several sets
    # at once. Each has a red proof of its own with the tests of its fix.
    (
        "below the window always reads as delivered",
        [
            (
                BROKER,
                "                        && !self.a_quorum_holds(&state.segment, &batch[0].request) =>",
                "                        && state.segment.next_offset() == 0\n"
                "                        && !self.a_quorum_holds(&state.segment, &batch[0].request) =>",
            )
        ],
        [(KAFKA_SHARED, [SEVERAL_BELOW])],
    ),
    (
        "every retry below the window starts a round of its own",
        [
            (
                BROKER,
                "        if missed().is_some_and(|at| at >= item.enqueued_at) {\n",
                "        if missed().is_some_and(|at| at >= item.enqueued_at && end == 0) {\n",
            )
        ],
        [(KAFKA_SHARED, [SEVERAL_BELOW])],
    ),
    (
        "the round begins with the last record of the log or not at all",
        [
            (
                BROKER,
                "                .and_then(|newest| Some((record_at(newest).ok()?, newest + 1)))\n",
                "                .filter(|_| end == 0)\n"
                "                .and_then(|newest| Some((record_at(newest).ok()?, newest + 1)))\n",
            )
        ],
        [(KAFKA_SHARED, [SEVERAL_BELOW])],
    ),
    (
        "only the lowest set held back is remembered",
        [
            (
                NATIVE,
                "        failed.held.retain(|held| *held < set.start);\n        failed.held.insert(set.start);\n",
                "        let lowest = failed.held.first().map_or(set.start, |held| set.start.min(*held));\n"
                "        failed.held = BTreeSet::from([lowest]);\n",
            )
        ],
        [(KAFKA_SHARED, [FIVE_BEHIND_COPIES])],
    ),
    (
        "a failed set holds later ones back until it has landed",
        [
            (
                NATIVE,
                "            if gaps.come_again(producer_id, this.set.start, &this.line.flight()) {\n",
                "            if gaps.come_again(producer_id, this.set.start, &this.line.flight()) && missing_any() {\n",
            ),
            (NATIVE, "fn a_client_retries(code: ErrorCode) -> bool {\n", "fn missing_any() -> bool {\n    false\n}\n\nfn a_client_retries(code: ErrorCode) -> bool {\n"),
        ],
        [(KAFKA_SHARED, ["sets_sent_again_together_take_their_places_together"])],
    ),
    (
        "one failed set that is under way again lets a later one go",
        [
            (
                NATIVE,
                "            failed.sets.range(..first_sequence).all(|(first, end)| {\n",
                "            failed.sets.range(..first_sequence).any(|(first, end)| {\n",
            )
        ],
        [(KAFKA_LIB, ["a_set_goes_behind_failed_ones_that_are_under_way_again"])],
    ),
    (
        "a part of a failed set that is under way again lets a later one go",
        [(NATIVE, ".any(|set| set.start <= *first && *end <= set.end)", ".any(|set| set.start <= *first && *first < set.end.min(*end))")],
        [(KAFKA_LIB, ["a_set_goes_behind_failed_ones_that_are_under_way_again"])],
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
    # A new epoch, numbers that change, and requests that go alone or are refused.
    (
        "the epoch is not a part of the producer's name",
        [(NATIVE, "    name[24..].copy_from_slice(&sequenced.producer_epoch.to_be_bytes());\n", "")],
        [
            (
                KAFKA_SHARED,
                [
                    "a_new_epoch_goes_on_while_five_sets_of_the_old_one_are_under_way",
                    "sets_behind_one_that_was_given_up_go_on_under_a_new_epoch",
                ],
            )
        ],
    ),
    (
        "the bridge does not remember the set that failed",
        [
            (
                NATIVE,
                "                gaps.note(producer_id, set, failure.first_missing)\n",
                "                let _ = (set, failure.first_missing);\n",
            )
        ],
        [(KAFKA_SHARED, ["sets_behind_one_that_was_given_up_go_on_under_a_new_epoch"])],
    ),
    (
        "a failed set is waited for until it comes again under its old number",
        [
            (
                NATIVE,
                "            Ok(_) => gaps.settle(producer_id, set.end),\n",
                "            Ok(_) => gaps.forget(producer_id, set.start..set.start + 1),\n",
            ),
            (
                NATIVE,
                "        self.settle(producer, log.acknowledged);\n",
                "        let _ = log.acknowledged;\n",
            ),
            (
                NATIVE,
                "        if again && set.start <= log.next {\n",
                "        if again && set.start <= log.next && set.is_empty() {\n",
            ),
        ],
        [(KAFKA_SHARED, ["sets_numbered_again_after_a_failure_for_good_are_all_taken"])],
    ),
    (
        "a request for several partitions joins others",
        [(PIPE, "&& matches!(sets.as_slice(), [Some(set)] if", "&& matches!(sets.as_slice(), [Some(set), ..] if")],
        [(KAFKA_LIB, ["a_request_for_two_partitions_goes_alone"])],
    ),
    (
        "a set with acks=0 joins others",
        [
            (
                PIPE,
                "let joins = request.acks != 0\n            && request",
                "let joins = request",
            )
        ],
        [(KAFKA_LIB, ["an_unacknowledged_set_waits_for_the_ones_before_it_and_ends_the_connection"])],
    ),
    (
        "a set past the highest sequence is handed on",
        [
            (
                GATEWAY,
                "    if expected > i64::from(i32::MAX) {\n",
                "    if expected > 2 * i64::from(i32::MAX) {\n",
            )
        ],
        [(KAFKA_LIB, ["a_set_past_the_highest_sequence_is_refused_behind_the_ones_under_way"])],
    ),
    (
        "a set that counts from 0 again is not called delivered",
        [
            (
                NATIVE,
                "next.saturating_sub(first_sequence) > KAFKA_SEQUENCES / 2\n",
                "next.saturating_sub(first_sequence) > KAFKA_SEQUENCES * 2\n",
            )
        ],
        [
            (
                KAFKA_SHARED,
                [
                    "sets_that_count_from_0_again_are_not_called_delivered",
                    "a_set_that_counts_from_0_again_does_not_hold_back_the_one_that_failed_before_it",
                ],
            )
        ],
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
