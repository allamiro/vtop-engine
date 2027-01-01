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

CONFIRMED = "crates/vtop-node/src/confirmed.rs"
AGENT = "crates/vtop-node/src/lease_agent.rs"
RIVALS = "crates/vtop-node/src/rivals.rs"

NODE = ["-p", "vtop-node", "--bin", "vtop-node"]

# The unit tests of the rule.
STAYS = "a_promotion_that_counted_a_replica_with_less_leaves_its_position"
BELOW = "a_replica_is_behind_below_what_it_held_up_to_the_boundary"
ENDS = "what_ends_a_position"
GRANT = "a_grant_to_a_node_that_did_not_agree_ends_a_position"
OWN_CUT = "a_candidate_knows_where_its_own_fence_can_have_cut"
EXCEPTION = "a_replica_that_is_behind_counts_only_if_the_candidate_holds_all_there_is"
# The search for an intact replica that is called behind.
EVERY_ORDER = "no_replica_with_an_intact_disk_is_behind_in_any_order_of_events"
LONG_RUNS = "no_replica_with_an_intact_disk_is_behind_in_long_runs_of_larger_sets"
# The count, for every set of 2 to 5.
COUNT = "no_candidate_leads_beside_a_replica_that_lost_some_of_its_records"
# The agent.
CAUGHT_UP = "a_replica_that_lost_records_is_not_counted_until_it_has_caught_up"
ALL_UP = "with_every_replica_up_only_the_one_that_holds_the_most_leads"
CUT_HERE = "a_replica_this_node_may_have_cut_itself_counts"
RULES_OUT = "a_replica_that_lost_records_rules_no_older_epoch_out"
BELOW_FLOOR = "a_node_below_the_published_boundary_is_refused_for_that"
ORDER = "a_replica_that_is_behind_does_not_vouch_for_an_empty_one"
# The crash sweep.
DIES_AGAIN = "a_leader_that_dies_before_it_has_filled_the_replica_does_not_make_it_count"
FOLLOWER_BACK = "a_follower_put_back_below_its_last_promotion_elects_nobody_without_its_records"
LEADER_BACK = "a_leader_put_back_below_its_last_promotion_elects_nobody_without_its_records"
SWEEP = "no_copy_from_before_the_last_promotion_loses_an_acknowledged_record"
SWEEP_DOWN = "no_copy_from_before_the_last_promotion_loses_a_record_with_the_follower_down"
# The agents over a range that nobody can lead.
WEDGED = "a_disk_put_back_from_an_older_copy_does_not_elect_a_replica_that_lacks_records"
REBUILT = "a_waiting_candidate_leads_soon_after_the_restored_replica_is_rebuilt"

# name, [(file, old, new)], [(cargo target, [tests])]
ENTRIES = [
    (
        "a replica that is behind does not count",
        [
            (
                CONFIRMED,
                "    behind.iter().map(|replica| replica.node).collect()\n}",
                "    Vec::new()\n}",
            )
        ],
        [
            (
                NODE,
                [EXCEPTION, COUNT, CAUGHT_UP, ALL_UP, FOLLOWER_BACK, LEADER_BACK, SWEEP, SWEEP_DOWN, WEDGED],
            )
        ],
    ),
    (
        "it counts only if every replica answered",
        [(CONFIRMED, "answers.len() == replicas\n        && answers\n", "answers\n")],
        [(NODE, [EXCEPTION, COUNT, CAUGHT_UP, FOLLOWER_BACK, LEADER_BACK])],
    ),
    (
        "it counts only if none holds more than the candidate",
        [(CONFIRMED, "answer.is_provable && Some(answer.offset) <= own", "answer.is_provable")],
        [(NODE, [EXCEPTION, COUNT, ALL_UP])],
    ),
    (
        "it counts only if every lineage is proven",
        [(CONFIRMED, "answer.is_provable && Some(answer.offset) <= own", "Some(answer.offset) <= own")],
        [(NODE, [EXCEPTION])],
    ),
    (
        "it counts if the candidate holds all there is",
        [(CONFIRMED, "if holds_all_there_is {", "if holds_all_there_is && false {")],
        [(NODE, [EXCEPTION, ALL_UP])],
    ),
    (
        "a position is no more than the boundary",
        [(CONFIRMED, "offset: answer.offset.min(boundary),", "offset: answer.offset,")],
        [(NODE, [BELOW, EVERY_ORDER, LONG_RUNS])],
    ),
    (
        "a grant to a node that did not agree ends a position",
        [
            (
                CONFIRMED,
                "if position.agreed.contains(&holder) {",
                "if position.agreed.contains(&holder) || holder != viewer {",
            )
        ],
        [(NODE, [GRANT, LONG_RUNS])],
    ),
    (
        "who agrees later has the records too",
        [(CONFIRMED, "if !position.agreed.contains(node) {", "if false {")],
        [(NODE, [GRANT, STAYS])],
    ),
    (
        "a candidate looks for its own cuts",
        [(CONFIRMED, "(!cut_here).then_some(", "(true || !cut_here).then_some(")],
        [(NODE, [OWN_CUT, CUT_HERE, EVERY_ORDER, LONG_RUNS])],
    ),
    (
        "its own cuts are where a stretch of its log begins",
        [(CONFIRMED, "at.start_offset == answer.offset", "at.start_offset == at.start_offset")],
        [(NODE, [OWN_CUT, CUT_HERE])],
    ),
    (
        "another replica may show that the candidate cut nothing",
        [(CONFIRMED, "&& !self.another_goes_on(position, answer.offset, answers)", "")],
        [(NODE, [OWN_CUT, SWEEP, SWEEP_DOWN])],
    ),
    (
        "only one that holds what it confirmed shows it",
        [(CONFIRMED, "held.offset > offset && answer.offset >= held.offset", "held.offset > offset")],
        [(NODE, [OWN_CUT])],
    ),
    (
        "only a candidate that goes on is shown anything",
        [(CONFIRMED, "going_on.clone().any(|answer| answer.node == self.viewer)\n            && ", "")],
        [(NODE, [OWN_CUT])],
    ),
    (
        "a candidate without a history cannot tell",
        [(CONFIRMED, "(own.is_empty() || own", "(own")],
        [(NODE, [OWN_CUT, CUT_HERE])],
    ),
    (
        "its own cuts show only until the next leader",
        [(CONFIRMED, "if position.may_be_cut_here {\n                return false;", "if false {\n                return false;")],
        [(NODE, [OWN_CUT])],
    ),
    (
        "a gap or a folded run ends every position",
        [(CONFIRMED, "if !names_every_holder {", "if !names_every_holder && false {")],
        [(NODE, [ENDS])],
    ),
    (
        "an operator's promotion ends every position",
        [(CONFIRMED, "if has_verdicts && attestation.is_none()", "if has_verdicts")],
        [(NODE, [ENDS])],
    ),
    (
        "a promotion without verdicts ends every position",
        [(CONFIRMED, "if has_verdicts && attestation.is_none()", "if attestation.is_none()")],
        [(NODE, [ENDS])],
    ),
    (
        "a position is of the recorded set",
        [(CONFIRMED, "if epoch > self.set_recorded_at {", "if true {")],
        [(NODE, [ENDS])],
    ),
    (
        "a newer answer replaces an older one",
        [(CONFIRMED, "newer[at].offset < position.offset;", "true;")],
        [(NODE, [STAYS])],
    ),
    (
        "an answer with less leaves the older one",
        [(CONFIRMED, "newer[at].offset < position.offset;", "false;")],
        [(NODE, [STAYS, DIES_AGAIN])],
    ),
    (
        "a node below the published boundary is refused for that",
        [
            (
                AGENT,
                "let below_published = self.ends_below_published(&probes);",
                "let below_published = None::<(u64, u64)>;",
            )
        ],
        [(NODE, [BELOW_FLOOR])],
    ),
    (
        "a waiting node foresees that refusal",
        [(AGENT, "if self.ends_below_published(&answers).is_some() {", "if false {")],
        [(NODE, [BELOW_FLOOR])],
    ),
    (
        "who is behind is set aside before who is empty",
        [
            (
                AGENT,
                "        self.judge_who_is_behind(probe, &mut answers);\n"
                "        self.without_records =\n"
                "            crate::promotion::set_aside_empty(&mut answers, self.node_uuid, &rule);\n",
                "        self.without_records =\n"
                "            crate::promotion::set_aside_empty(&mut answers, self.node_uuid, &rule);\n"
                "        self.judge_who_is_behind(probe, &mut answers);\n",
            )
        ],
        [(NODE, [ORDER])],
    ),
    (
        "an offset without a proven lineage says nothing",
        [(CONFIRMED, "answer.is_provable && answer.offset > 0", "answer.offset > 0")],
        [(NODE, [BELOW])],
    ),
    (
        "a waiting candidate does not count one that is behind",
        [
            (
                AGENT,
                "answer.is_provable &= !behind_left_out.contains(&answer.node);",
                "let _ = (&answer, &behind_left_out);",
            ),
            (AGENT, "left_out.extend(behind_left_out);", ""),
        ],
        [(NODE, [CAUGHT_UP])],
    ),
    (
        "a waiting candidate counts one that has caught up",
        [
            (
                AGENT,
                "now.is_some_and(|answer| answer.offset < replica.confirmed)",
                "now.is_some()",
            )
        ],
        [(NODE, [CAUGHT_UP, REBUILT])],
    ),
    (
        "an answer of one that is behind is no news",
        [(AGENT, "known.past_answers_behind(&self.behind)", "known")],
        [(NODE, [CAUGHT_UP])],
    ),
    (
        "the agent does not take its word on older epochs",
        [(AGENT, ".map(|chain| chain.without_the_word_of(&self.behind))", "")],
        [(NODE, [RULES_OUT])],
    ),
    (
        "one that lost records rules no epoch out",
        [(RIVALS, "chain.lost_records.contains(&grant.holder);", "false;")],
        [(NODE, ["a_holder_that_lost_records_rules_nothing_out", RULES_OUT])],
    ),
    (
        "the agent reads what each replica confirmed",
        [(AGENT, "self.confirmed = source.confirmed(fencing_epoch);", "self.confirmed = None;")],
        [(NODE, [CAUGHT_UP, ALL_UP, WEDGED])],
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
