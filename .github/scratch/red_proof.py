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

BEHIND = "crates/vtop-node/src/lease_agent/metadata_behind.rs"
AGENT = "crates/vtop-node/src/lease_agent.rs"
USED = "crates/vtop-node/src/lease_agent/used_epochs.rs"
PUBLISHER = "crates/vtop-node/src/data_node.rs"
WATCHER = "crates/vtop-node/src/lease_watcher.rs"

NODE = ["-p", "vtop-node", "--bin", "vtop-node"]

COUNTS = "what_counts_as_an_epoch_that_metadata_has_forgotten"
REAL_PROBE = "the_real_probe_hears_which_epochs_the_replicas_know"
NOBODY = "nobody_leads_on_metadata_from_before_the_last_leader_and_no_epoch_is_taken"
SIDECAR = "an_epoch_that_only_the_leaders_history_names_is_not_used_again"
NO_HISTORY = "a_replica_without_a_history_does_not_count_older_metadata_past_the_number"
RUNNING = "a_leader_and_its_followers_stop_and_go_on_with_the_newer_metadata"
BRIEF = "followers_go_on_at_the_same_epoch_when_the_leader_noticed_nothing"
ONE_VETO = "one_replica_that_followed_a_later_leader_stops_a_candidate"
NAMED = "an_operator_who_names_a_replica_ends_the_stop"
CAME_BACK = "an_attestation_that_came_back_with_the_copy_does_not_end_the_stop"
CANNOT_READ = "a_node_that_cannot_read_the_promotions_takes_no_epoch"
ALONE = "a_range_of_one_stops_and_goes_on_above_its_own_history"
MEANWHILE = "a_grant_between_the_read_and_the_answers_is_no_older_metadata"
CONFIGURED = "an_epoch_from_the_configuration_is_no_older_metadata"
CLIMBS = "a_node_climbs_above_what_a_majority_may_have_followed"
FIRST_LEADER = "the_first_leader_is_above_a_number_that_only_one_replica_has"
STOPPED = "nodes_that_only_heard_a_number_go_on_when_its_replica_is_stopped"
NO_VOTE = "a_node_that_heard_a_number_gives_no_vote_while_it_hears_it"
LATE = "a_late_answer_does_not_take_a_number_back"
LOOK = "a_look_between_two_rounds_does_not_follow_older_metadata"
TWICE = "an_attestation_that_comes_with_a_second_copy_does_not_end_the_stop"
USED_UP = "an_attestation_that_was_used_does_not_count_again"
NO_END = "a_named_node_waits_for_the_end_of_an_operators_lease"
FAR = "a_named_node_climbs_as_far_as_it_takes"
FORGOTTEN_V1 = "an_acknowledged_record_survives_a_leader_that_metadata_forgot_v1"
FORGOTTEN_V2 = "an_acknowledged_record_survives_a_leader_that_metadata_forgot_v2"
AT_ONCE = "a_node_that_hears_a_number_takes_no_more_records_at_once"
NEVER_LED = "nodes_that_stopped_see_that_a_second_copy_has_no_promotion"
LITTLE = "a_node_that_has_stopped_asks_metadata_for_little"
UNDISTURBED = "a_replica_with_a_wrong_number_does_not_disturb_a_range_that_has_a_leader"
WAITS = "a_stopped_node_asks_less_often_and_notices_within_ten_seconds"
BUILD = "a_leader_is_not_completed_at_an_epoch_that_was_suspended_meanwhile"

# name, [(file, old, new)], [(cargo target, [tests])]
ENTRIES = [
    (
        "a node that knows a higher number itself stops",
        [
            (
                AGENT,
                "if self.stops_for_older_metadata(&view, own_number).await?",
                "if false && self.stops_for_older_metadata(&view, own_number).await?",
            )
        ],
        [(NODE, [RUNNING, ALONE, NOBODY])],
    ),
    (
        "a follower stops",
        [(WATCHER, "if is_behind {", "if false && is_behind {")],
        [(NODE, [RUNNING])],
    ),
    (
        "a follower that stops can go on at the same epoch",
        [
            (
                WATCHER,
                "if let Some(epoch) = published {\n"
                "                        beside_the_runtime(|| self.publisher.suspend(epoch));\n"
                "                    }\n"
                "                    // An answer, as below",
                "if let Some(epoch) = published {\n"
                "                        beside_the_runtime(|| self.publisher.demote(epoch));\n"
                "                    }\n"
                "                    // An answer, as below",
            )
        ],
        [(NODE, [BRIEF])],
    ),
    (
        "an answer of another replica stops a candidate",
        [(BEHIND, "let Some((number, _)) = above(recorded) else {", "let Some((number, _)) = above(recorded).filter(|_| false) else {")],
        [(NODE, [ONE_VETO, SIDECAR, NO_HISTORY, NOBODY, FORGOTTEN_V1, FORGOTTEN_V2])],
    ),
    (
        "a number without an entry does not count against a majority",
        [
            (
                BEHIND,
                "answer.last_epoch > Some(floor) || (!outweighed && answer.number() > Some(floor))",
                "answer.number() > Some(floor) || (false && outweighed)",
            )
        ],
        [(NODE, [COUNTS, ONE_VETO])],
    ),
    (
        "it counts while one of the others is missing",
        [(BEHIND, "|| (!outweighed && answer.number() > Some(floor))", "|| (false && outweighed)")],
        [(NODE, [COUNTS, SIDECAR])],
    ),
    (
        "a replica without records does not count",
        [(BEHIND, "answers.iter().filter(|answer| answer.holds_records())", "answers.iter().filter(|_| true)")],
        [(NODE, [COUNTS])],
    ),
    (
        "a range that metadata has no promotion of is climbed",
        [
            (
                BEHIND,
                "if !was_led(&*self.admin, self.topic_uuid, self.range_uuid, limit).await? {",
                "if false && !was_led(&*self.admin, self.topic_uuid, self.range_uuid, limit).await? {",
            )
        ],
        [(NODE, [CLIMBS, FIRST_LEADER])],
    ),
    (
        "a node that cannot read the promotions waits",
        [
            (
                BEHIND,
                "if !was_led(&*self.admin, self.topic_uuid, self.range_uuid, limit).await? {",
                "if !was_led(&*self.admin, self.topic_uuid, self.range_uuid, limit)\n"
                "                .await\n                .unwrap_or(false)\n            {",
            )
        ],
        [(NODE, [CANNOT_READ])],
    ),
    (
        "the first leader is above every number",
        [
            (
                BEHIND,
                "Above::NeverLed if number - recorded <= EPOCH_CLIMB_LIMIT => Some(number),",
                "",
            )
        ],
        [(NODE, [FIRST_LEADER])],
    ),
    (
        "an operator's word ends the stop",
        [(BEHIND, "Some(_) if counts => return Ok(Above::Named),", "Some(_) if false && counts => return Ok(Above::Named),")],
        [(NODE, [NAMED, CAME_BACK, ALONE, SIDECAR])],
    ),
    (
        "one that came with the copy does not",
        [(BEHIND, "had: read.attestation.as_ref().map(|live| live.attestation_id),", "had: None,")],
        [(NODE, [CAME_BACK])],
    ),
    (
        "the lease is read again after the answers",
        [(BEHIND, "if heard.is_some_and(|(before, _)| *before == number) {", "if true || heard.is_some_and(|(before, _)| *before == number) {")],
        [(NODE, [MEANWHILE])],
    ),
    (
        "a node's own number from its configuration is none",
        [(BEHIND, "known.filter(|epoch| *epoch > self.configured)", "known")],
        [(NODE, [CONFIGURED])],
    ),
    (
        "nor is that of the others, if it is no higher",
        [(BEHIND, "named_above(answers, recorded.max(configured), size)", "named_above(answers, recorded.max(configured.min(0)), size)")],
        [(NODE, [CONFIGURED])],
    ),
    (
        "a range of one goes above its own history",
        [(USED, "if fencing_epoch > above {", "if true || fencing_epoch > above {")],
        [(NODE, [ALONE])],
    ),
    (
        "a lease below its own history is not gone on under",
        [(USED, ".is_some_and(|number| fencing_epoch <= number)", ".is_some_and(|number| fencing_epoch <= number && false)")],
        [(NODE, [ALONE])],
    ),
    (
        "a node without a history asks the others",
        [
            (
                USED,
                "let asks_nobody = !has_a_history && self.promoter.attestation_here().await.is_none();\n",
                "let asks_nobody = !has_a_history && self.promoter.attestation_here().await.is_none();\n"
                "        if asks_nobody {\n            return Ok(Some(Basis::WithoutAHistory));\n        }\n",
            )
        ],
        [(NODE, [NO_HISTORY])],
    ),
    (
        "the others are heard once there are enough",
        [
            (AGENT, "let mut last_call = None;", "let mut last_call: Option<tokio::time::Instant> = None;"),
            (AGENT, "last_call = Some(tokio::time::Instant::now() + HEARD_AS_WELL);", "last_call = None;\n                break;"),
        ],
        [(NODE, [REAL_PROBE])],
    ),
    (
        "a node that heard a number asks again in every round",
        [(AGENT, "|| self.still_hears_a_higher_number(&view).await?", "|| false && self.still_hears_a_higher_number(&view).await?")],
        [(NODE, [STOPPED, NO_VOTE])],
    ),
    (
        "it follows nobody while it hears the number",
        [(BEHIND, "Some(judged) if judged.what == Above::Stop => true,", "Some(judged) if judged.what == Above::Stop => false,")],
        [(NODE, [NO_VOTE])],
    ),
    (
        "a node that hears a number stops at once",
        [(BEHIND, "// of the leader it followed last.\n                self.stop_serving();", "// of the leader it followed last.")],
        [(NODE, [AT_ONCE])],
    ),
    (
        "silence does not take a number back",
        [(USED, "&& has_to_hear.iter().all(|node| has_answered(answers, node))", "&& (true || has_to_hear.iter().all(|node| has_answered(answers, node)))")],
        [(NODE, [LATE])],
    ),
    (
        "a look does not follow either",
        [(AGENT, " && !self.behind.has_stopped() {", " {")],
        [(NODE, [LOOK])],
    ),
    (
        "an attestation from before the stop does not count",
        [(BEHIND, "if live.attested_at_ms < since {", "if false && live.attested_at_ms < since {")],
        [(NODE, [TWICE])],
    ),
    (
        "nor one of metadata whose index went back",
        [(BEHIND, "index.is_none_or(|index| found.index <= index)", "index.is_none_or(|index| true || found.index <= index)")],
        [(NODE, [TWICE, NEVER_LED])],
    ),
    (
        "nor one that this node has used",
        [
            (
                USED,
                "            self.behind.metadata_is_at(fencing_epoch);\n            if basis == Basis::WithoutAHistory {",
                "            if basis == Basis::WithoutAHistory {",
            ),
            (
                USED,
                "            self.behind.metadata_is_at(fencing_epoch);\n            if fencing_epoch > above {",
                "            if fencing_epoch > above {",
            ),
        ],
        [(NODE, [USED_UP])],
    ),
    (
        "a named node does not follow another one's lease",
        [(BEHIND, "Above::Named if may_take_one(decision) => {", "Above::Named if true || may_take_one(decision) => {")],
        [(NODE, [NO_END])],
    ),
    (
        "nor does one that only heard the number",
        [(BEHIND, "if judged.what == Above::Named && !may_take_one(decision) =>", "if false && judged.what == Above::Named && !may_take_one(decision) =>")],
        [(NODE, [NO_END])],
    ),
    (
        "a named node goes further than 256 epochs",
        [(USED, "            && self.promoter.attestation_here().await.is_none()\n        {\n            self.leave_it_out_of_reach", "        {\n            self.leave_it_out_of_reach")],
        [(NODE, [FAR])],
    ),
    (
        "and no more than that in one round",
        [(USED, "        // request is refused, and the next round reads the lease.\n        let first = view.range_generation;\n        for generation in first..=first + EPOCH_CLIMB_LIMIT {", "        for generation in view.range_generation.. {")],
        [(NODE, [FAR])],
    ),
    (
        "a range of one does not wait for its own leases on the way",
        [(USED, "let at_once = is_of_this_climb || ", "let at_once = (false && is_of_this_climb) || ")],
        [(NODE, [FAR])],
    ),
    (
        "a follower sees too that another copy has no promotion",
        [(BEHIND, "led_at.is_some_and(|led_at| led_at <= index)", "led_at.is_some_and(|led_at| true || led_at <= index)")],
        [(NODE, [NEVER_LED])],
    ),
    (
        "an agent asks once whether the range was led",
        [(BEHIND, "if found.is_none() {\n            self.behind.found = None;", "if true || found.is_none() {\n            self.behind.found = None;")],
        [(NODE, [LITTLE])],
    ),
    (
        "and so does a follower",
        [(BEHIND, "let is_known = led_at", "let is_known = false && led_at")],
        [(NODE, [LITTLE])],
    ),
    (
        "the first page is small",
        [(BEHIND, "let (mut from, mut limit) = (1, 8);", "let (mut from, mut limit) = (1, 256);")],
        [(NODE, [LITTLE])],
    ),
    (
        "the lease is read once if the number is the same",
        [(BEHIND, "if heard.is_some_and(|(before, _)| *before == number) {", "if false && heard.is_some_and(|(before, _)| *before == number) {")],
        [(NODE, [LITTLE])],
    ),
    (
        "a node that has stopped asks less often",
        [(BEHIND, "let Some(doubled) = stops.checked_sub(1) else {", "let Some(doubled) = stops.checked_sub(1).filter(|_| false) else {")],
        [(NODE, [LITTLE, WAITS])],
    ),
    (
        "a follower that has stopped asks less often",
        [(WATCHER, "stops.saturating_add(1),", "0,")],
        [(NODE, [LITTLE])],
    ),
    (
        "but soon enough",
        [(BEHIND, "whole.min(SLOWEST_WHILE_BEHIND).max(poll)", "whole.max(SLOWEST_WHILE_BEHIND * 4).max(poll)")],
        [(NODE, [WAITS])],
    ),
    (
        "a named node says it until it leads, for its own number",
        [(BEHIND, "let counts = stops || self.behind.climbs_above.is_some();", "let counts = stops;")],
        [(NODE, [FAR])],
    ),
    (
        "and for one it heard",
        [(BEHIND, "(what != Above::NeverLed).then(", "(what == Above::Stop).then(")],
        [(NODE, [FAR])],
    ),
    (
        "only a node that heard a number asks the others in each round",
        [(BEHIND, "if self.behind.heard.is_none() {\n            return Ok(false);", "if false && self.behind.heard.is_none() {\n            return Ok(false);")],
        [(NODE, [UNDISTURBED])],
    ),
    (
        "a suspension during the build is remembered",
        [(PUBLISHER, "            self.suspended_through\n                .fetch_max(fencing_epoch, std::sync::atomic::Ordering::SeqCst);\n", "")],
        [(NODE, [BUILD])],
    ),
    (
        "until the agent promotes again",
        [(PUBLISHER, "            self.suspended_through\n                .store(0, std::sync::atomic::Ordering::SeqCst);\n", "")],
        [(NODE, [BUILD])],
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
