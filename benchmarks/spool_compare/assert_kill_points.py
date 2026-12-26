"""Did VTOP lose or spoil a line, and did a kill come when some of the lines were archived and some were not? (#748)

    cd benchmarks && python3 -m spool_compare.assert_kill_points <run_dir>

`run.py` exits 0 on a complete run whatever its rows say, so a job or a round's stage asks this.

**The lines.** Every VTOP row of the run's plan has to be there, to be `ok`, and to have 0 in each column of `HARM`. A
gap, a torn object, a line that nobody wrote, a line whose only copy lies in an object that no manifest names
(`unnamed_only`, which `gaps` does not count), or one that is not byte for byte what was written (`altered_lines`) is a
failure. What another tool lost is what was measured and is printed.

**The kills.** A kill before the first archived object shows that a tool reads again what it had never handed on. It
says nothing about lines that the tool already holds for done, and a loss there would be the worse one. The hosted run
of v0.11.1 on the syslog spool had 19 such kills in K1 to K3 and none of the other kind, and its rows said only `ok`.

A kill after the last line shows nothing: in a hosted run every K3 kill came 15 seconds or more after it.

For each system, profile and source, and for K1, K2 and K3 each, this counts the kills with `records_archived_before`
(`kills.csv`) above 0 and below the run's lines (`records_expected`). The kinds are not added up: one of them cannot
answer for another. K4's kills are printed only. Archived is not committed. VTOP's own log says when it committed, so
for VTOP the number of kills after a first `source_committed` is printed as well.

Exit 0 when both are answered well; 1 when VTOP lost or spoilt a line; 3 when a VTOP row has no result or lacks one of
the columns or some of its planned kills, when kills.csv lists other kills than a row counts, when a kind that ran has
no such kill for a system, profile and source, or when the run holds none; 2 for a run that cannot be read. 1 wins over
3. With 3 for the place of the kills alone the rows are valid: it says what they do not show.
"""
from __future__ import annotations

import argparse
import collections
import csv
import os
import re
import sys
from collections.abc import Iterable

HERE = os.path.dirname(os.path.realpath(__file__))
BENCH = os.path.dirname(HERE)
if BENCH not in sys.path:
    sys.path.insert(0, BENCH)

from compare_common import checker, row_evidence, schema  # noqa: E402
from compare_common import plan as plans  # noqa: E402
from spool_compare.kind import KIND  # noqa: E402

JUDGED = ("K1", "K2", "K3")
FOUND, LOST, UNREADABLE, NONE = 0, 1, 2, 3
HARM = ("gaps", "unnamed_only", "torn_objects", "unexpected", "altered_lines")
TIMED = ("altered_lines",)  # not counted in a cell that is timed
COMMITTED = re.compile(r"^(\S+Z)\s.*\bsource_committed\b", re.M)


def first_commit(run_dir: str, key: tuple[str, ...]) -> float | None:
    """When VTOP first said in its log that a source position was committed; None when it never did, or has no log."""
    path = os.path.join(row_evidence.folder(run_dir, key), "vtop.log")
    if not os.path.isfile(path):
        return None
    with open(path, encoding="utf-8", errors="replace") as handle:
        said = COMMITTED.search(handle.read())
    return checker.parse_time(said.group(1)) if said else None


def when(before: str, expected: str) -> str:
    """Which part of the run a kill came in, from the lines archived before it."""
    if not before or not expected:
        return "not measured"
    if int(before) == 0:
        return "before the first archived line"
    return "between" if int(before) < int(expected) else "after the last"


def fewer_kills(row: dict[str, str]) -> str:
    """Why a crash row is no full trial; '' for a full one, for another cell, and for a table without the columns."""
    if KIND.cells[row["cell"]] != "correctness" or not row["cell"].startswith("crash-"):
        return ""
    had, planned = row["kills"], row["kills_planned"]
    if had == "" or planned == "":
        return "how many kills it had, or was to have, was not counted"
    return f"{had} of {planned} planned kills" if int(had) < int(planned) else ""


def check(run_dir: str) -> int:
    rows = {schema.row_key(row, KIND): row for row in
            schema.read_rows(os.path.join(run_dir, f"{KIND.name}.csv"), KIND)}
    lost = lines(rows, plans.expected_keys(schema.read_environment(run_dir)["plan"], KIND))
    try:
        shown = kill_points(run_dir, rows)
    except (OSError, schema.RunRefused) as problem:
        if lost != LOST:
            raise
        print(f"the kills cannot be judged: {problem}")
        return LOST
    return lost if lost == LOST else max(lost, shown)


def lines(rows: dict[tuple[str, ...], dict[str, str]], expected: Iterable[tuple[str, ...]]) -> int:
    """Print what is wrong with each row's lines; whether VTOP lost or spoilt one, or has a row without a result."""
    codes = {LOST: 0, NONE: 0, FOUND: 0}
    for key in sorted({*expected, *rows}):
        row = rows.get(key)
        own = key[KIND.key.index("system")] == "vtop"
        if row is None or row["status"] != "ok":
            if own:
                codes[NONE] += 1
                print(f"NO RESULT: {'/'.join(key)}: " + ("the run holds no such row" if row is None else
                                                         f"{row['status']}: {row['note'] or 'no note'}"))
            continue
        wrong = [f"{name} {row[name]}" for name in HARM if row[name] not in ("", "0")]
        if wrong:
            print(f"{'LOSS' if own else 'measured'}: {'/'.join(key)}: {', '.join(wrong)} of {row['records_expected']} "
                  f"lines; {row['note'] or 'no note'}")
        if own:
            short = fewer_kills(row)
            if short:
                print(f"NO RESULT: {'/'.join(key)}: {short}")
            blank = [name for name in HARM if row[name] == "" and not (
                name in TIMED and KIND.cells[row["cell"]] == "performance")]
            if blank and not wrong:
                print(f"NO RESULT: {'/'.join(key)}: {', '.join(blank)} was not counted")
            codes[LOST if wrong else NONE if blank or short else FOUND] += 1
    print(f"the lines: {codes[FOUND]} VTOP rows lost and spoilt nothing, {codes[LOST]} did, {codes[NONE]} have no "
          "result")
    return LOST if codes[LOST] else NONE if codes[NONE] or not codes[FOUND] else FOUND


def kill_points(run_dir: str, rows: dict[tuple[str, ...], dict[str, str]]) -> int:
    """Print what the kills came after; whether each kind of K1 to K3 has one between the first and the last archived
    line, for each system, profile and source."""
    with open(os.path.join(run_dir, "kills.csv"), newline="", encoding="utf-8") as handle:
        kills = list(csv.DictReader(handle))
    if kills and not {"source", "records_archived_before"} <= set(kills[0]):
        raise schema.RunRefused("its kills.csv is from before a kill was recorded with its source and what was "
                                "archived")
    listed = collections.Counter(tuple(kill[column] for column in KIND.key) for kill in kills)
    unlisted = [key for key, row in sorted(rows.items())
                if row["status"] == "ok" and row["kills"] and int(row["kills"]) != listed[key]]
    for key in unlisted:
        print(f"NO RESULT: {'/'.join(key)}: {rows[key]['kills']} kills, and kills.csv lists {listed[key]}")
    counts: dict[tuple[str, str, str], dict[str, dict[str, int]]] = {}
    commits: dict[tuple[str, ...], float | None] = {}
    after_commit: dict[tuple[str, str, str], int] = {}
    for kill in kills:
        key = tuple(kill[column] for column in KIND.key)
        who = (kill["system"], kill["profile"], kill["source"])
        part = when(kill.get("records_archived_before", ""), rows.get(key, {}).get("records_expected", ""))
        of_kind = counts.setdefault(who, {}).setdefault(kill["kind"], {})
        of_kind[part] = of_kind.get(part, 0) + 1
        if kill["system"] == "vtop":
            if key not in commits:
                commits[key] = first_commit(run_dir, key)
            at = commits[key]
            after_commit[who] = after_commit.get(who, 0) + (at is not None and at < float(kill["killed_at"]))
    answers = []
    for who, by_kind in sorted(counts.items()):
        for kind, parts in sorted(by_kind.items()):
            print(f"{'/'.join(who)} {kind}: " + ", ".join(f"{n} {part}" for part, n in sorted(parts.items()))
                  + ("" if kind in JUDGED else " (of all the run's lines, and more were written after these kills)"))
        if who in after_commit:
            total = sum(sum(parts.values()) for parts in by_kind.values())
            print(f"{'/'.join(who)}: {after_commit[who]} of {total} kills came after the engine had logged its first "
                  "source commit")
        for kind in JUDGED:
            if kind in by_kind:
                between = by_kind[kind].get("between", 0)
                answers.append(between)
                print(f"{'/'.join(who)}: " + (
                    f"kill points: {between} kills of {kind} came with some of the lines archived and some not. This "
                    "says nothing of loss: `the lines` above does" if between else
                    f"NOT SHOWN: no kill of {kind} came with some of the lines archived and some not. The rows are "
                    "valid, and say nothing about such a kill"))
    if not answers:
        print(f"NOT SHOWN: {run_dir} holds no kill of K1 to K3")
    return FOUND if answers and all(answers) and not unlisted else NONE


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("run_dir", help="a run directory holding spool.csv and kills.csv")
    args = parser.parse_args(argv)
    try:
        return check(args.run_dir)
    except (OSError, KeyError, ValueError, schema.RunRefused, plans.PlanRefused) as problem:
        print(f"{args.run_dir} cannot be read: {problem}")
        return UNREADABLE


if __name__ == "__main__":
    sys.exit(main())
