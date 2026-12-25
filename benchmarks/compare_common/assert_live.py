"""Did the `live-check` cell accept the rates its generator can write and refuse the ones it cannot? (#746, #748)

    cd benchmarks && python3 -m compare_common.assert_live <run_dir>

`run.py` exits 0 on a complete run whatever its rows say, so the hosted job asks this. Each variant of a plan's
`live-check` cell says what it `expect`s: `ok` (an `ok` row with no gap whose note carries the generator's measured
capacity) or `refused` (a `refused` row whose reason is the capacity check, not something else). Exit 0 when every row
is what its variant expects and the run holds both kinds; 1 otherwise, naming each row; 2 for a run that cannot be read.
An `ok` row's duplicates are printed, not judged: at-least-once tools may write a line twice.
"""
from __future__ import annotations

import argparse
import os
import sys
from typing import Any

from compare_common import capacity, kinds, schema
from compare_common import plan as plans

CELL = "live-check"
EXPECT = ("ok", "refused")


def row_problem(expect: Any, row: dict[str, str] | None) -> str | None:
    if expect not in EXPECT:
        return f"its variant's `expect` is {expect!r}, not one of {EXPECT}"
    if row is None:
        return "no row"
    said = f"status {row['status']}, gaps {row['gaps'] or '-'}, note: {row['note'][:240] or '-'}"
    if expect == "refused":
        good = row["status"] == "refused" and row["note"].startswith(capacity.REFUSED)
        return None if good else f"not refused by the capacity check ({said})"
    good = row["status"] == "ok" and row["gaps"] == "0" and "generator capacity" in row["note"]
    return None if good else f"not an ok row with every record and a measured capacity ({said})"


def check(run_dir: str, out=sys.stdout) -> int:
    env = schema.read_environment(run_dir)
    kind = kinds.get(env.get("kind"))
    rows = {schema.row_key(row, kind): row
            for row in schema.read_rows(os.path.join(run_dir, f"{kind.name}.csv"), kind)}
    seen = {expect: 0 for expect in EXPECT}
    failed = 0
    for item in plans.schedule(env["plan"], kind):
        if item.cell != CELL:
            continue
        key = item.key(kind.variant_columns)
        expect = item.params.get("expect")
        problem = row_problem(expect, rows.get(key))
        if problem:
            failed += 1
            print(f"FAIL: {'/'.join(key)}: expected {expect}: {problem}", file=out)
        else:
            seen[expect] += 1
            twice = f"{rows[key]['duplicates']} duplicates; " if expect == "ok" else ""
            print(f"{'/'.join(key)}: {expect}, as expected: {twice}{rows[key]['note'][:240]}", file=out)
    absent = [expect for expect, count in seen.items() if not count]
    if absent:
        print(f"FAIL: no {CELL} row was shown to be {' or '.join(absent)}", file=out)
    return 1 if failed or absent else 0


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
