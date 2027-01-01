#!/usr/bin/env python3
"""Each test fails on the sources of main, and without each piece of the fix, and
for the right reason. A build that fails proves nothing and ends the run."""

import re
import subprocess
import sys

NATIVE = "crates/vtop-kafka/src/native.rs"
MAIN = "7bf1680d8cf51e46fa5682ba12ec6743af061b56"
CHECK = "if self.counts_from_0_again(producer_id, producer_epoch, first_sequence) {"
HALF = "> KAFKA_SEQUENCES / 2"
CODE = "code: ErrorCode::RequestTimedOut,\n                                first_missing"

LIMIT = "sequence_limit::"
BEHIND = LIMIT + "sets_that_count_from_0_again_are_not_called_delivered"
BEGINS = LIMIT + "the_set_behind_the_last_number_is_told_to_come_again_wherever_it_begins"
OLD = LIMIT + "an_old_set_is_still_called_delivered_when_the_numbers_are_used_up"
LEADER = LIMIT + "another_leader_does_not_call_a_set_that_counts_from_0_again_delivered"
WINDOW = "a_retry_below_the_window_is_not_called_delivered_without_a_quorum"
ALL = [BEHIND, BEGINS, OLD, LEADER, WINDOW]

# What, the change, {test: what its panic must say}. Every other test must pass.
PIECES = [
    ("the sources of main", None,
     {BEHIND: "left: [Ok(3), Err(87), Err(46), Err(46), Err(46)]",
      BEGINS: "left: [Ok(3), Err(87), Err(46)]",
      OLD: "left: [Ok(3), Err(87), Err(46), Ok(3), Err(46)]",
      LEADER: "left: Err(DuplicateSequenceNumber)"}),
    ("the log's word is passed on", (CHECK, "if false && " + CHECK[3:]),
     {BEHIND: "Err(46), Err(46), Err(46)]", BEGINS: "Err(87), Err(46)]",
      OLD: "Err(46), Ok(3), Err(46)]", LEADER: "left: Err(DuplicateSequenceNumber)"}),
    ("every set below the window counts from 0 again", (HALF, "> 0"),
     {OLD: "left: [Ok(3), Err(87), Err(7), Ok(3), Err(7)]", WINDOW: "left: Err(RequestTimedOut)"}),
    ("only a distance of all the sequences counts", (HALF, "> KAFKA_SEQUENCES"),
     {BEHIND: "Err(46), Err(46), Err(46)]", BEGINS: "Err(87), Err(46)]",
      OLD: "Err(46), Ok(3), Err(46)]", LEADER: "left: Err(DuplicateSequenceNumber)"}),
    ("it is called out of order", (CODE, CODE.replace("RequestTimedOut", "OutOfOrderSequenceNumber")),
     {BEHIND: "Err(45), Err(45), Err(45)]", BEGINS: "Err(87), Err(45)]",
      OLD: "Err(45), Ok(3), Err(46)]", LEADER: "left: Err(OutOfOrderSequenceNumber)"}),
]


def run(*args):
    done = subprocess.run(args, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    return done.stdout


def main():
    fixed = open(NATIVE).read()
    wrong = []
    for what, change, red in PIECES:
        if change is None:
            text = subprocess.run(["git", "show", f"{MAIN}:{NATIVE}"], check=True,
                                  stdout=subprocess.PIPE, text=True).stdout
        else:
            assert fixed.count(change[0]) == 1, change[0]
            text = fixed.replace(*change)
        open(NATIVE, "w").write(text)
        said = run("cargo", "test", "-p", "vtop-kafka", "--locked", "--test", "shared_producer", "--",
                   "--exact", *ALL)
        open(NATIVE, "w").write(fixed)
        print(f"== {what}")
        results = dict(re.findall(r"^test (\S+) \.\.\. (ok|FAILED)$", said, re.M))
        if set(results) != set(ALL):
            print(said[-6000:])
            sys.exit("not every test ran")
        for test in ALL:
            part = re.search(rf"^---- {re.escape(test)} stdout ----\n(.*?)(?=^---- |\nfailures:\n)", said, re.M | re.S)
            panic = part.group(1) if part else ""
            shown = " ".join(line.strip() for line in panic.splitlines() if "left:" in line or "right:" in line)
            good = (results[test] == "FAILED" and red[test] in panic) if test in red else results[test] == "ok"
            print(f"{'as wanted' if good else 'NOT AS WANTED'}: {test} {results[test]} {shown}")
            if not good:
                print(panic)
                wrong.append((what, test))
    sys.exit(f"not as wanted: {wrong}" if wrong else 0)


if __name__ == "__main__":
    main()
