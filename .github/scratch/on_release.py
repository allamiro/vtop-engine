#!/usr/bin/env python3
"""Run the new tests over the sources of v0.13.1 and say what each one does.

The tests come from the second commit of the branch. Only what a test can say
through the API of the release is here. Fails if a test does something else than
what is written down.
"""

import re
import subprocess
import sys

GROUP = ["-p", "vtop-broker", "--test", "group_commit"]
INHERITED = ["-p", "vtop-broker", "--test", "inherited_records"]
NET = ["-p", "vtop-broker", "--test", "networked_replication"]
SHARED = ["-p", "vtop-kafka", "--test", "shared_producer"]

EXPECTED = [
    (SHARED, "a_late_copy_of_a_delivered_set_holds_nothing_back", "FAILED"),
    (SHARED, "a_late_copy_after_a_restart_holds_nothing_back", "FAILED"),
    # The release does not hang there. It says "delivered" at once.
    (SHARED, "a_retry_below_the_window_ends_after_a_leader_restart", "ok"),
    (SHARED, "a_retry_below_the_window_is_not_called_delivered_without_a_quorum", "FAILED"),
    (GROUP, "a_retry_below_the_window_is_not_called_persisted_before_a_quorum_holds_it", "FAILED"),
    (NET, "a_resend_below_the_window_brings_a_quorum_all_it_missed", "FAILED"),
    (INHERITED, "v1_a_resend_below_the_window_is_under_the_rule", "FAILED"),
    (INHERITED, "v2_a_resend_below_the_window_is_under_the_rule", "FAILED"),
    (GROUP, "a_retry_across_the_window_floor_is_not_called_persisted_past_the_mark", "FAILED"),
    (SHARED, "a_retry_that_ends_past_the_mark_is_not_called_delivered_without_a_quorum", "FAILED"),
    (SHARED, "a_retry_below_the_window_ends_on_a_leader_that_cannot_name_the_last_producer", "FAILED"),
    (SHARED, "two_late_copies_after_a_restart_hold_nothing_back", "FAILED"),
    (SHARED, "a_retry_that_fails_for_good_is_not_waited_for", "FAILED"),
    (SHARED, "a_set_waits_for_each_failed_one_before_it", "FAILED"),
]


def main():
    wrong = 0
    for target, test, expected in EXPECTED:
        ran = subprocess.run(
            ["cargo", "test", "--locked", *target, "--", test],
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, timeout=1800,
        )
        found = re.search(rf"^test \S*{test} \.\.\. (ok|FAILED)$", ran.stdout, re.M)
        result = found.group(1) if found else "DID NOT RUN"
        print(f"v0.13.1: {test}: {result}", flush=True)
        reason = re.search(r"panicked at .*(?:\n.*){0,4}", ran.stdout)
        if result == "FAILED" and reason:
            print("    " + reason.group(0).replace("\n", "\n    "))
        if result != expected:
            wrong += 1
            print(f"::error::{test}: {result}, and {expected} was expected")
            print(ran.stdout[-4000:])
    sys.exit(1 if wrong else 0)


if __name__ == "__main__":
    main()
