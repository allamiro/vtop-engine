#!/usr/bin/env python3
"""Keep the log of a test run readable, and say at its end what failed.

    set -o pipefail
    cargo test 2>&1 | python3 scripts/ci-test-log.py --full test.log

A test that breaks a disk on purpose makes the code under test print what an
operator would see. The test runner cannot hold those lines back for a test
that passes, because `stderr_line!` writes past it. A crash sweep prints
the same line thousands of times, and the log becomes too long for the browser
to show the one test that failed.

This passes the output on and leaves out repeats:

  - lines that differ only in numbers and ids count as the same line, and the
    first REPEATS of each are shown;
  - never left out: the result of a test, a panic and the first line of its
    message, a stack overflow, the code and place of a compile error, which
    program failed, and the whole `failures:` part;
  - --full keeps every line in a file.

At the end it counts what was left out, and writes one `::error::` for each
failure, which GitHub shows on the run's page. It decides nothing: it always
exits 0, so with `pipefail` the exit code is the one of the tests.
"""

import argparse
import re
import sys

REPEATS = 20
MAX_ERRORS = 8  # GitHub shows ten of a step: these, how many more, and the exit code

ID = re.compile(r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F-]{22}")
COLOUR = re.compile(r"\x1b\[[0-9;]*m")
NUMBER = re.compile(r"\d+")
RESULT = re.compile(r"^test result: (ok|FAILED)\. \d+ passed; ")
ALWAYS = re.compile(
    r"^(test |(ok|FAILED)$|running \d+ test|failures:|---- |thread '|fatal runtime error"
    r"|note: |\s+(Running|Doc-tests|Compiling|Finished) "
    r"|error\[E\d+\]|\s*--> |error: (could not compile|test failed|\d+ target)"
    r"|Caused by:|\s+process didn't exit successfully)"
)
FAILURE = [
    # The first is often cut in two by a line of another test. The second comes
    # when all tests have ended.
    (re.compile(r"^test (.+?) \.\.\. FAILED"), "the test {} failed"),
    (re.compile(r"^---- (.+) stdout ----$"), "the test {} failed"),
    (re.compile(r"^thread '(.+?)'.* has overflowed its stack"), "the test {} overflowed its stack"),
    (re.compile(r"^error(?:\[E\d+\])?: (could not compile .*)"), "{}"),
    (re.compile(r"^error: test failed, to rerun pass (.*)"), "a test program failed: {}"),
    # 101 is a program of which a test failed, and that is named above.
    (re.compile(r"^\s+process didn't exit successfully: (.*\((?!exit status: 101\)).*)"), "a test program ended early: {}"),
]


def same(line):
    """What two lines have in common that differ only in numbers and ids."""
    return NUMBER.sub("N", ID.sub("ID", line))


def follow(source, out, full=None):
    """Copy `source` to `out` without the repeats. Returns (left out, failures)."""
    seen, failures, in_failures, in_panic = {}, [], False, False
    for shown in source:
        if full:
            full.write(shown)
        line = COLOUR.sub("", shown)
        if line.startswith("failures:"):
            in_failures = True
        elif RESULT.match(line):
            in_failures = False
        for pattern, text in FAILURE:
            found = pattern.match(line)
            if found and text.format(found.group(1)) not in failures:
                failures.append(text.format(found.group(1)))
        if not (in_failures or in_panic or ALWAYS.match(line) or not line.strip()):
            key = same(line)
            seen[key] = seen.get(key, 0) + 1
            if seen[key] > REPEATS:
                continue
        # The message of a panic is on the line after it.
        in_panic = line.startswith("thread '") and " panicked at " in line
        out.write(shown)
        out.flush()
    return {key: n - REPEATS for key, n in seen.items() if n > REPEATS}, failures


def escaped(text):
    return text.replace("%", "%25").replace("\r", "%0D").replace("\n", "%0A")


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--full", help="write every line to this file")
    args = parser.parse_args(argv)
    sys.stdin.reconfigure(errors="replace")
    sys.stdout.reconfigure(errors="replace")
    # Line by line: a job that reaches its time limit is killed, and then the
    # last lines are the ones that matter.
    full = open(args.full, "w", 1, encoding="utf-8", errors="replace") if args.full else None
    try:
        left_out, failures = follow(sys.stdin, sys.stdout, full)
    finally:
        if full:
            full.close()
    if left_out:
        print(f"\n{sum(left_out.values())} repeated lines were left out of this log:")
        for key, count in sorted(left_out.items(), key=lambda item: -item[1]):
            print(f"  {count} more like: {key.strip()[:160]}")
    for failure in failures[:MAX_ERRORS]:
        print(f"::error::{escaped(failure.strip())}")
    if len(failures) > MAX_ERRORS:
        print(f"::error::{len(failures) - MAX_ERRORS} more failures are in the log")
    return 0


if __name__ == "__main__":
    sys.exit(main())
