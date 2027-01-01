#!/usr/bin/env python3
"""Run the new tests over the sources of v0.13.1 and say what each one does.

The tests come from the second commit of the branch. Only what a test can say
through the API of the release is here. Fails if a test does something else than
what is written down.
"""

import re
import subprocess
import sys

OLD = ["-p", "vtop-log", "--test", "old_first_name"]

EXPECTED = [
    (OLD, "a_range_opens_again_without_its_old_first_segment", "FAILED"),
    (OLD, "a_range_opens_wherever_the_removal_of_its_old_first_segment_stops", "FAILED"),
    (OLD, "a_range_opens_with_any_of_the_old_files_left_and_the_marker", "FAILED"),
    (OLD, "a_gap_behind_an_old_first_segment_is_refused_and_explained", "FAILED"),
    (OLD, "the_marker_of_a_later_retention_settles_what_an_older_release_left", "FAILED"),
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
