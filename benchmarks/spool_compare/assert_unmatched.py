"""Does each row of the rename cells show the result that is known for it? (#748)

    cd benchmarks && python3 -m spool_compare.assert_unmatched <run_dir>

Prints what every row shows. A VTOP row must have kept every line, unless `KNOWN_LOSSES` marks it. A marked row must
have lost exactly the unread lines of the renamed file: when it lost fewer or none, the engine has changed and the
mark has to go, and when it lost others too, that is a loss nobody has documented. Exit 0 when every row is as
described; 1 when one is not, or gave no result; 2 for a run that cannot be read. The other tools' lines are results
of the comparison, printed and not judged. Duplicates are printed, not judged.
"""
from __future__ import annotations

import argparse
import os
import sys
from typing import NamedTuple

from compare_common import plan as plans
from compare_common import schema
from spool_compare import unmatched
from spool_compare.kind import KIND, RENAME_CELLS


class Documented(NamedTuple):
    """Where the documentation says that VTOP loses these lines. A test looks the words up."""

    path: str
    words: str


_FILES = Documented("docs/reference/limitations.md",
                    "What that does not reach is not archived: what is written to a file while no engine runs")
_SPOOL = Documented("docs/reference/limitations.md",
                    "the engine does not follow the spool. What it had not read by the rename is not in the archive")

# (system, profile, cell, source) -> its documentation. Remove a row's mark with the change that ends its loss: the
# marks are those of the engine in this checkout. A running engine reads a renamed file to its end since #1201; an
# older one (v0.12.13) loses it in `rename-while-running` too, and the gate is red for it.
KNOWN_LOSSES: dict[tuple[str, str, str, str], Documented] = {
    ("vtop", "strong-active", "rename-while-stopped", "file"): _FILES,
    ("vtop", "whole-file-active", "rename-while-stopped", "file"): _FILES,
    ("vtop", "strong-active", "rename-while-running", "syslog-spool"): _SPOOL,
    ("vtop", "strong-active", "rename-while-stopped", "syslog-spool"): _SPOOL,
}


def judge(row: dict[str, str] | None) -> tuple[bool, str]:
    """(is the row as it should be, what it shows)."""
    got = unmatched.verdict(row["status"], row["gaps"] or -1, row["note"]) if row else unmatched.NONE
    if row is None or got == unmatched.NONE:
        return False, got
    known = KNOWN_LOSSES.get((row["system"], row["profile"], row["cell"], row["source"]))
    if known is None:
        return row["system"] != "vtop" or got == unmatched.KEPT, got
    seen = unmatched.read_note(row["note"])
    if got == unmatched.LOST and seen.missing == seen.unread and not seen.elsewhere:
        return True, f"KNOWN LOSS ({known.path})"
    return False, (f"{got}, but it is marked as a known loss of every unread line and of no other: if the engine now "
                   f"keeps them, remove the mark in assert_unmatched.KNOWN_LOSSES and correct {known.path}")


def check(run_dir: str, out=sys.stdout) -> int:
    env = schema.read_environment(run_dir)
    rows = {schema.row_key(row, KIND): row
            for row in schema.read_rows(os.path.join(run_dir, f"{KIND.name}.csv"), KIND)}
    items = [item for item in plans.schedule(env["plan"], KIND) if item.cell in RENAME_CELLS]
    if not items:
        print(f"FAIL: the plan of {run_dir} has no rename cell", file=out)
        return 1
    failed = 0
    for item in items:
        key = item.key(KIND.variant_columns)
        row = rows.get(key)
        good, got = judge(row)
        failed += not good
        said = f"{row['duplicates'] or '-'} duplicates; {row['note'][:400]}" if row else "no row"
        print(f"{'' if good else 'FAIL: '}{'/'.join(key)}: {got}; {said}", file=out)
    return 1 if failed else 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("run_dir")
    args = parser.parse_args(argv)
    try:
        return check(args.run_dir)
    except (schema.RunRefused, plans.PlanRefused) as exc:
        print(f"cannot be judged: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
