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

MISSING = "crates/vtop-broker/src/missing_records.rs"
TERM = "crates/vtop-broker/src/lease_term.rs"
BROKER = "crates/vtop-broker/src/lib.rs"
REPL = "crates/vtop-broker/src/replication/mod.rs"
NET = "crates/vtop-broker/src/replication/network.rs"
AGENT = "crates/vtop-node/src/lease_agent.rs"
DATA_NODE = "crates/vtop-node/src/data_node.rs"

UNIT = ["-p", "vtop-broker", "--lib"]
TWICE = ["-p", "vtop-broker", "--test", "started_twice"]
NODE = ["-p", "vtop-node", "--bin", "vtop-node"]

STOPS = "a_candidate_that_lost_acknowledged_records_stops_leading"
GOES_ON = "a_leader_that_nobody_can_follow_goes_on_without_the_records"
REACHED = "a_leader_that_reached_the_mark_meanwhile_does_not_stop"
CAN_FOLLOW = "only_a_leader_that_another_node_can_follow_gives_way"
ACCEPTED = "a_leader_whose_loss_an_operator_accepted_goes_on"
OVER = "the_wait_is_over_when_the_log_has_the_records"
ONCE = "a_follower_takes_a_leader_down_once_and_for_a_while_only"
NEXT = "the_replica_that_holds_the_records_leads_next"
IN_VAIN = "a_leader_that_gave_way_for_nobody_leads_again_and_then_stays"
OTHERS = "a_leader_that_the_other_replica_could_not_replace_goes_on"
APPEND = "an_append_before_the_stop_keeps_the_leader"
SLOW = "a_slow_copy_of_the_records_is_not_held_against_the_next_wait"
CHOICE = "an_operators_choice_ends_the_wait"
HEARS = "the_agent_hears_that_its_node_waits_for_records"
TWICE_AT_MOST = "a_holder_that_never_sends_the_records_stops_it_twice_at_most"
NOT_COUNTED = "stops_that_brought_the_records_back_are_not_counted"
GETS_THE_VOTE = "an_operators_choice_gets_the_vote"
ONLY_NAMED = "an_operators_choice_is_a_vote_for_the_named_replica_only"
NAMED_GOES_ON = "a_named_leader_goes_on_when_the_records_come_back"
LAST_RECORD = "a_leader_that_is_compared_by_its_last_record"
NO_MORE = "a_node_that_is_named_no_more_leads_as_any_other"
AFTER_THE_WAIT = "stops_whose_records_came_after_the_wait_are_not_counted"
EMPTY = "a_leader_with_an_empty_log_goes_on"
CANNOT = "a_leader_that_cannot_be_compared_goes_on"
LEADS_NO_MORE = "a_leader_that_leads_no_more_gives_nothing_up"
LOGGED = "what_is_missing_is_logged_if_the_leader_does_not_answer"
REAL = "a_leader_without_acknowledged_records_hands_the_range_back"

OUTLASTS = "an_operators_choice_outlasts_a_read_that_fails"
ENDS = "an_operators_choice_ends_when_another_replica_leads"
LASTS = "an_operators_choice_lasts_while_the_named_replica_leads"
HISTORIES = "a_log_with_records_of_another_epoch_cannot_follow"

ENTRIES = [
    (
        "the session tells the leader",
        [(NET, "                    let told = self\n                        .tell_what_is_missing(stream, next_request_id, fence, acknowledged)\n                        .await;\n",
          "                    let _ = (&stream, &next_request_id);\n                    let told: Result<bool, SessionOutcome> = Ok(true);\n")],
        [(TWICE, [STOPS]), (NODE, [REAL])],
    ),
    (
        "the leader stops",
        [(NET, "            self.stop_acknowledging();\n            view.give_way.give_way(",
          "            view.give_way.give_way(")],
        [(TWICE, [STOPS])],
    ),
    (
        "the leader looks at the end of its log again",
        [(NET, "        if log_end >= acknowledged {\n            // It wrote",
          "        if false {\n            // It wrote")],
        [(TWICE, [REACHED])],
    ),
    (
        "no vote for a log without the records",
        [(REPL, "        self.refuse_a_caller_without_the_records(sender, leader_epoch_starts, epoch)?;\n", "")],
        [(TWICE, [STOPS]), (NODE, [NEXT])],
    ),
    (
        "a vote for the replica that holds them",
        [(MISSING, "let votes = tail >= missing.acknowledged || ", "let votes = ")],
        [(TWICE, [STOPS])],
    ),
    (
        "the wait ends when the log has the records",
        [(MISSING, "        if log_end >= missing.acknowledged {\n", "        if false {\n")],
        [(UNIT, [OVER]), (TWICE, [STOPS])],
    ),
    (
        "the old leader does not campaign",
        [(AGENT, "                if self.leaves_the_range_to_a_fuller_replica(view.fencing_epoch) {", "                if false && self.leaves_the_range_to_a_fuller_replica(view.fencing_epoch) {")],
        [(NODE, [NEXT, IN_VAIN])],
    ),
    (
        "the wait has an end",
        [(MISSING, "        if left.is_zero() {\n", "        if false {\n")],
        [(UNIT, [ONCE]), (NODE, [IN_VAIN])],
    ),
    (
        "it gives way in vain only once",
        [(MISSING, "            if !one_has_them {\n", "            if false && !one_has_them {\n")],
        [(UNIT, [ONCE]), (NODE, [IN_VAIN])],
    ),
    (
        "a fixed role goes on",
        [(MISSING, "} else if !state.another_node_can_lead {", "} else if false {")],
        [(UNIT, [CAN_FOLLOW]), (TWICE, [GOES_ON])],
    ),
    (
        "an operator's grant goes on",
        [(MISSING, "} else if !lapses {", "} else if false && !lapses {")],
        [(UNIT, [CAN_FOLLOW]), (TWICE, [GOES_ON])],
    ),
    (
        "a grant without an end is known as one",
        [(TERM, "            Some((_, term)) => term != LeaseTerm::NeverLapses,\n",
          "            Some(_) => true,\n")],
        [(TWICE, [GOES_ON])],
    ),
    (
        "an accepted loss goes on",
        [(MISSING, "        if state.attested_epoch == epoch {", "        if false && state.attested_epoch == epoch {")],
        [(UNIT, [ACCEPTED]), (TWICE, [GOES_ON])],
    ),
    (
        "a leader is told that the loss was accepted",
        [(BROKER, "        self.meta_fencing_epoch.give_way.loss_was_accepted(epoch);\n", "")],
        [(TWICE, [GOES_ON])],
    ),
    (
        "a follower is told that the loss was accepted",
        [(REPL, "        self.meta_fencing_epoch.give_way.loss_was_accepted(epoch);\n", "")],
        [(TWICE, [GOES_ON])],
    ),
    (
        "a candidate says that another node can lead",
        [(DATA_NODE, "    meta.another_node_can_lead();\n", "")],
        [(NODE, [REAL])],
    ),
    (
        "the lease goes back",
        [(DATA_NODE, "        Arc::clone(&stand_down).raise_when_it_gives_way(meta.clone()),\n",
          "        std::future::ready(()),\n")],
        [(NODE, [REAL])],
    ),
    (
        "the view of a candidate passes the question on",
        [(DATA_NODE, "            .and_then(|view| view.waits_for_missing_records())\n",
          "            .and_then(|_| None)\n")],
        [(NODE, [HEARS])],
    ),
    (
        "the view beside the runtime passes the question on",
        [(AGENT, "        beside_the_runtime(|| self.0.waits_for_missing_records())\n", "        None\n")],
        [(NODE, [HEARS])],
    ),
    (
        "the probe passes the question on",
        [(AGENT, "        self.view.waits_for_missing_records()\n", "        None\n")],
        [(NODE, [HEARS])],
    ),
    (
        "a follower answers the question",
        [(AGENT, "        Self::waits_for_missing_records(self)\n", "        None\n")],
        [(NODE, [HEARS])],
    ),
    (
        "no stop with records of a newer epoch",
        [(NET, "            has_records_of_another_history(&own, &holder.epoch_starts, log_end)\n                || same", "            let _ = own;\n            same")],
        [(TWICE, [OTHERS])],
    ),
    (
        "no stop with other records of the same epoch",
        [(NET, "            let same = self\n                .send_from_log(stream, next_request_id, stream_id, appends)\n                .await?;\n            if same != sent || sent <= from {",
          "            let _ = (stream_id, &stream, &next_request_id);\n            if sent <= from {")],
        [(TWICE, [OTHERS])],
    ),
    (
        "no stop over an append that came in between",
        [(NET, "same_through.is_some_and(|same| same != log_end)", "false")],
        [(TWICE, [APPEND])],
    ),
    (
        "the end of the log is compared before the stop",
        [(NET, "        if goes_on.is_none() && same_through.is_none() {\n            return true;", "        if false {\n            return true;")],
        [(TWICE, [APPEND, OTHERS])],
    ),
    (
        "a slow copy is not a wait in vain",
        [(MISSING, "            if !one_has_them {\n", "            if true || !one_has_them {\n")],
        [(UNIT, [SLOW])],
    ),
    (
        "the agent hears of an operator's choice",
        [(AGENT, "        self.heed_an_operators_choice(&view).await;\n", "")],
        [(NODE, [CHOICE])],
    ),
    (
        "a grant is an operator's choice",
        [(AGENT, "            replica.an_operator_chose(Some(lease.holder_node_uuid));\n", "            let _ = lease;\n")],
        [(NODE, [CHOICE])],
    ),
    (
        "the named replica campaigns although it waits",
        [(AGENT, "        if view.and_then(|view| view.operators_choice()) == Some(self.node_uuid) {", "        if false && view.and_then(|view| view.operators_choice()) == Some(self.node_uuid) {")],
        [(NODE, [CHOICE])],
    ),
    (
        "the vote is for the named replica only",
        [(MISSING, "waits.chosen.is_some() && waits.chosen == caller;", "{ let _ = caller; waits.chosen.is_some() };")],
        [(UNIT, [GETS_THE_VOTE]), (NODE, [ONLY_NAMED])],
    ),
    (
        "the last record is compared if the first ones are gone",
        [(NET, "                self.compare_from(stream, next_request_id, fence, end - 1, end)\n                    .await\n",
          "                Err(SessionOutcome::BelowItsLog)\n")],
        [(TWICE, [LAST_RECORD])],
    ),
    (
        "the last record has to be the same",
        [(NET, "                self.compare_from(stream, next_request_id, fence, end - 1, end)\n                    .await\n",
          "                Ok(end)\n")],
        [(TWICE, [LAST_RECORD])],
    ),
    (
        "the follower says that the first ones are gone",
        [(NET, "                } else if message.ends_with(super::BELOW_ITS_LOG) {", "                } else if false && message.ends_with(super::BELOW_ITS_LOG) {")],
        [(TWICE, [LAST_RECORD])],
    ),
    (
        "a node that is named no more forgets it",
        [(AGENT, "                    Some(false) => self.named_at = None,\n", "                    Some(false) => {}\n")],
        [(NODE, [NO_MORE])],
    ),
    (
        "a read that fails does not take the choice back",
        [(AGENT, "                    Some(false) => self.named_at = None,\n                    None => {}\n",
          "                    Some(false) | None => self.named_at = None,\n")],
        [(NODE, [NO_MORE])],
    ),
    (
        "a copy that took longer than the wait ends the count",
        [(MISSING, "        let mut state = self.lock();\n        state.heed_the_log(log_end);\n        if state.attested", "        let state = self.lock();\n        let _ = log_end;\n        if state.attested")],
        [(UNIT, [AFTER_THE_WAIT])],
    ),
    (
        "a named leader goes on when the records come back",
        [(AGENT, "            view.loss_was_accepted(fencing_epoch);\n", "            let _ = view;\n")],
        [(NODE, [NAMED_GOES_ON])],
    ),
    (
        "it does not ask twice for the operator's choice",
        [(AGENT, "    fn leaves_the_range_to_a_fuller_replica(", "    async fn leaves_the_range_to_a_fuller_replica("),
         (AGENT, "self.leaves_the_range_to_a_fuller_replica(view.fencing_epoch) {", "self.leaves_the_range_to_a_fuller_replica(view.fencing_epoch).await {"),
         (AGENT, "        let view = self.promoter.lease_view.as_ref();\n        if view.and_then(|view| view.operators_choice()) == Some(self.node_uuid) {", "        if self.promoter.attestation_here().await.is_some() {")],
        [(NODE, [OUTLASTS])],
    ),
    (
        "a read that fails does not take the vote back",
        [(AGENT, "            Err(()) => {}\n", "            Err(()) => replica.an_operator_chose(None),\n")],
        [(NODE, [OUTLASTS])],
    ),
    (
        "the choice ends when another replica leads",
        [(AGENT, "                if leads != Some(chosen) {", "                if false && leads != Some(chosen) {")],
        [(NODE, [ENDS])],
    ),
    (
        "the choice lasts while the named replica leads",
        [(AGENT, "                if leads != Some(chosen) {", "                if true || leads != Some(chosen) {")],
        [(NODE, [LASTS])],
    ),
    (
        "a node is named at an epoch that nobody checked too",
        [(AGENT, "                    Some(true) => self.named_at = Some(fencing_epoch),\n", "                    Some(true) if self.unchecked_epoch == Some(fencing_epoch) => {}\n                    Some(true) => self.named_at = Some(fencing_epoch),\n")],
        [(NODE, [NO_MORE])],
    ),
    (
        "an older promotion does not end the wait",
        [(MISSING, "epoch > waits.missing.epoch", "epoch > 0 || epoch > waits.missing.epoch")],
        [(UNIT, [GETS_THE_VOTE])],
    ),
    (
        "a replica without a history could not lead",
        [(MISSING, "    if other.is_empty() {\n", "    if false && other.is_empty() {\n")],
        [(UNIT, [HISTORIES])],
    ),
    (
        "a leader without a history cannot tell",
        [(MISSING, "    if own.is_empty() {\n", "    if false && own.is_empty() {\n")],
        [(UNIT, [HISTORIES])],
    ),
    (
        "a leader with an empty log goes on",
        [(NET, "            .or(is_empty.then_some(AN_EMPTY_LOG))\n", "            .or((is_empty && false).then_some(AN_EMPTY_LOG))\n")],
        [(TWICE, [EMPTY])],
    ),
    (
        "the number of stops is bounded",
        [(MISSING, "} else if state.stops >= STOPS_WITHOUT_THE_RECORDS {", "} else if false {")],
        [(UNIT, [TWICE_AT_MOST, ONCE]), (NODE, [IN_VAIN])],
    ),
    (
        "a stop that brought the records back is not counted",
        [(MISSING, "            self.stops = 0;\n", "")],
        [(UNIT, [NOT_COUNTED])],
    ),
    (
        "the session says what is missing if the leader does not answer",
        [(NET, "                    if !matches!(told, Ok(true)) {\n", "                    if false {\n")],
        [(TWICE, [LOGGED])],
    ),
    (
        "a follower does not take what retention removed for the same",
        [(REPL, "                return Err((\n                    ErrorCode::InvalidRequest,\n                    format!(\n                        \"the records from offset {cursor} on cannot",
          "                if earliest > 0 {\n                    cursor = earliest;\n                    continue;\n                }\n                return Err((\n                    ErrorCode::InvalidRequest,\n                    format!(\n                        \"the records from offset {cursor} on cannot")],
        [(TWICE, [CANNOT])],
    ),
    (
        "a leader that has nothing left to compare goes on",
        [(NET, "        if is_compared {\n", "        if is_compared || true {\n")],
        [(TWICE, [CANNOT])],
    ),
    (
        "a leader that was stopped gives nothing up",
        [(NET, "        if !meta.lease_active || meta.fencing_epoch != epoch || self.may_acknowledge().is_err() {\n",
          "        if !meta.lease_active || meta.fencing_epoch != epoch {\n")],
        [(TWICE, [LEADS_NO_MORE])],
    ),
    (
        "a leader whose view is suspended gives nothing up",
        [(NET, "        if !meta.lease_active || meta.fencing_epoch != epoch || self.may_acknowledge().is_err() {\n",
          "        if meta.fencing_epoch != epoch || self.may_acknowledge().is_err() {\n")],
        [(TWICE, [LEADS_NO_MORE])],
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
                # The node did not get as far as the handling.
                if failed and reasons and "the node ended before" in reasons[-1]:
                    wrong.append(f"{name}: {test} failed for another reason")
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
