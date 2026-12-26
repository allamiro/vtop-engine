"""Did VTOP drain the whole spool within its memory, and lose or spoil no line? (#748)

    cd benchmarks && python3 -m spool_compare.assert_drained <run_dir>

`run.py` exits 0 on a complete run whatever its rows say, so a round's stage asks this. In the December round of 2026
the kernel killed VTOP for memory in all three drains of a syslog spool, before the first commit.

**The lines** are judged as in `assert_kill_points`: every VTOP row of the run's plan has to be there, to be `ok`, and
to have 0 in each column of `HARM`. A drain's lines are counted by id, not compared byte for byte: they are too many.

**The memory.** Each VTOP row says how often the kernel killed the tool for memory (`memory_kills`), and for a tool that
did not finish the note has the state of its container. A drain that is `ok` has the peak that was sampled
(`peak_rss_sampled_bytes`), which is printed. A failed drain has none: nothing is measured of a tool that is gone. An
`ok` drain has to say that its tool was still running at the end: one that had ended by then was not within its limits
for certain, whatever ended it.

**The size and the limits.** "Within its memory" means the plan's lines in the `LIMITS` that `run.py` sets by itself. A
drain of another size, or a run with more memory or CPUs, does not answer the question.

**A drain that does not finish** is a failure too, when VTOP ended by itself or had stored nothing when the plan's time
was up. One that was still storing by then was too slow for the plan, which is no result.

Exit 0 when every drain passed; 1 when VTOP lost or spoilt a line, was killed for memory or did not finish; 3 when a row
is missing or not `ok` for another reason, lacks a column, or answers another question, or when the plan has no drain of
VTOP; 2 for a run that cannot be read. 1 wins over 3.
"""
from __future__ import annotations

import argparse
import os
import re
import sys

HERE = os.path.dirname(os.path.realpath(__file__))
BENCH = os.path.dirname(HERE)
if BENCH not in sys.path:
    sys.path.insert(0, BENCH)

from compare_common import plan as plans  # noqa: E402
from compare_common import schema  # noqa: E402
from spool_compare.assert_kill_points import FOUND, LOST, NONE, UNREADABLE, lines  # noqa: E402
from spool_compare.kind import KIND  # noqa: E402

KILLED = "OOMKilled true"  # `lab.exit_note`, in the note of a failed row
RUNNING = "tool at the end: running"  # `lab.ToolLives.exit_note`, in the note of an `ok` one
UNFINISHED = ("the tool exited before the run reached quiescence", "minutes (0 objects)")  # `run.quiesce`
LIMITS = "2 CPUs, 2g, no swap"  # as `environment.json` says them


def check(run_dir: str) -> int:
    rows = {schema.row_key(row, KIND): row for row in
            schema.read_rows(os.path.join(run_dir, f"{KIND.name}.csv"), KIND)}
    env = schema.read_environment(run_dir)
    planned = {item.key(KIND.variant_columns): item.params["records"] for item in plans.schedule(env["plan"], KIND)
               if item.system == "vtop" and item.cell == "drain"}
    codes = [lines(rows, plans.expected_keys(env["plan"], KIND)), memory(rows), finished(rows), size(rows, planned),
             limits(env["comparable"].get("tool_limits") or "")]
    if not planned:
        print("NO RESULT: the plan has no drain of VTOP")
        codes.append(NONE)
    return LOST if LOST in codes else max(codes)


def finished(rows: dict[tuple[str, ...], dict[str, str]]) -> int:
    """Print each of VTOP's drains that ended before its lines did, or never stored one."""
    ended = [key for key, row in sorted(rows.items()) if row["system"] == "vtop" and row["cell"] == "drain"
             and row["status"] == "failed" and any(words in row["note"] for words in UNFINISHED)]
    for key in ended:
        print(f"DID NOT FINISH: {'/'.join(key)}: {rows[key]['note']}")
    return LOST if ended else FOUND


def size(rows: dict[tuple[str, ...], dict[str, str]], planned: dict[tuple[str, ...], int]) -> int:
    """Whether each drain that is `ok` had the lines of the plan."""
    wrong = {key: rows[key]["records_expected"] for key, records in planned.items()
             if key in rows and rows[key]["status"] == "ok" and rows[key]["records_expected"] != str(records)}
    for key, had in sorted(wrong.items()):
        print(f"NO RESULT: {'/'.join(key)}: a drain of {had or 'an unknown number of'} lines, planned {planned[key]}")
    return NONE if wrong else FOUND


def limits(said: str) -> int:
    """Print the limits of the tools' containers; whether they are `LIMITS` or less."""
    given, most = _amounts(said), _amounts(LIMITS)
    if given and most and given[0] <= most[0] and given[1] <= most[1]:
        print(f"each tool had {said}")
        return FOUND
    print(f"NO RESULT: each tool had {said or 'limits that were not recorded'}, and the question is about {LIMITS}")
    return NONE


def _amounts(said: str) -> tuple[float, float] | None:
    """The CPUs and the bytes of memory in `run.py`'s words; None for others, swap included."""
    found = re.fullmatch(r"([0-9.]+) CPUs, ([0-9]+)([bkmg]?), no swap", said, re.IGNORECASE)
    return (float(found[1]), int(found[2]) * 1024 ** "bkmg".index(found[3].lower() or "b")) if found else None


def memory(rows: dict[tuple[str, ...], dict[str, str]]) -> int:
    """Print the memory of each of VTOP's rows; whether the kernel killed one, or a row does not say."""
    codes = [FOUND]
    for key, row in sorted(rows.items()):
        if row["system"] != "vtop":
            continue
        where, peak = "/".join(key), row["peak_rss_sampled_bytes"]
        if row["memory_kills"] not in ("", "0") or KILLED in row["note"]:
            codes.append(LOST)
            print(f"KILLED FOR MEMORY: {where}: {row['memory_kills'] or 'at least 1'}x; {row['note'] or 'no note'}")
        elif row["status"] == "ok" and (row["memory_kills"] == "" or (row["cell"] == "drain" and not peak)):
            codes.append(NONE)
            print(f"NO RESULT: {where}: the row does not say what memory VTOP took, or whether it was killed for it")
        elif row["status"] == "ok" and row["cell"] == "drain" and RUNNING not in row["note"]:
            codes.append(NONE)
            print(f"NO RESULT: {where}: the row does not say that VTOP was running at the end: "
                  f"{row['note'] or 'no note'}")
        elif row["status"] == "ok" and row["cell"] == "drain":
            print(f"{where}: at most {int(peak) / 2**20:.0f} MiB sampled, never killed for memory, "
                  f"{row['lines_per_sec']} lines/s")
    return LOST if LOST in codes else max(codes)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("run_dir", help="a run directory holding spool.csv")
    args = parser.parse_args(argv)
    try:
        return check(args.run_dir)
    except (OSError, KeyError, ValueError, schema.RunRefused, plans.PlanRefused) as problem:
        print(f"{args.run_dir} cannot be read: {problem}")
        return UNREADABLE


if __name__ == "__main__":
    sys.exit(main())
