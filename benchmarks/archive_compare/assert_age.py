"""Did VTOP's `age5` profile close its objects sooner than `strong`, and did a rate no profile can hold show? (#746)

    cd benchmarks && python3 -m archive_compare.assert_age <run_dir>

`run.py` exits 0 on a complete run whatever its rows say, so a job or a round's stage asks this. `age5` is `strong`
with a batch age of 5 s; a setting that did not apply would give a latency of `strong` under another name. In the live
cells of the run (`live`, `live-check`):

- for each variant and repetition that has a row of both profiles, `age5` must have written at least twice as many
  objects as `strong`. Twice, not one more: the count of two equal profiles differs by an object or two;
- a variant that says `expect: "not sustained"` offers more than a tool can take. Each of its rows must say
  `sustained = false`: a row that called such a rate held would put its latency in a ranking.

Every row has to be `ok`, with no record lost. Exit 0 when all of that holds and at least one pair was compared; 1
otherwise, naming each row; 2 for a run that cannot be read. `sustained = false` in any other row is printed only.
"""
from __future__ import annotations

import argparse
import os
import sys

from archive_compare.kind import KIND, LIVE_CELLS
from compare_common import plan as plans
from compare_common import schema

BASE, SHORT = "strong", "age5"
TIMES = 2
NOT_SUSTAINED = "not sustained"


def row_problem(expect: str | None, row: dict[str, str] | None) -> str | None:
    if row is None:
        return "no row"
    if row["status"] != "ok":
        return f"{row['status']}: {row['note'][:240] or 'no note'}"
    if row["gaps"] != "0":
        return f"{row['gaps']} records lost"
    if expect == NOT_SUSTAINED and row["sustained"] != "false":
        return f"sustained is {row['sustained']!r} at a rate it was to fall behind ({_rates(row)})"
    if not row["objects"]:
        return "it counts no objects"
    return None


def _rates(row: dict[str, str]) -> str:
    return f"{row['achieved_rate']} of {row['offered_rate']} records/s"


def check(run_dir: str, out=None) -> int:
    env = schema.read_environment(run_dir)
    rows = {schema.row_key(row, KIND): row for row in schema.read_rows(os.path.join(run_dir, f"{KIND.name}.csv"), KIND)}
    failed = 0
    objects: dict[tuple, dict[str, int]] = {}
    for item in plans.schedule(env["plan"], KIND):
        if item.cell not in LIVE_CELLS:
            continue
        key = item.key(KIND.variant_columns)
        row = rows.get(key)
        expect = item.params.get("expect")
        problem = row_problem(expect, row)
        failed += bool(problem)
        if problem or row is None:
            print(f"FAIL: {'/'.join(key)}: {problem}", file=out)
            continue
        print(f"{'/'.join(key)}: {_rates(row)}, sustained {row['sustained']}, {row['objects']} objects", file=out)
        if item.system == "vtop" and expect != NOT_SUSTAINED:
            objects.setdefault(key[2:], {})[item.profile] = int(row["objects"])
    pairs = {key: pair for key, pair in objects.items() if BASE in pair and SHORT in pair}
    for key, pair in pairs.items():
        good = pair[SHORT] >= TIMES * pair[BASE]
        failed += not good
        print(f"{'ok' if good else 'FAIL'}: {'/'.join(key)}: {SHORT} wrote {pair[SHORT]} objects, {BASE} {pair[BASE]}",
              file=out)
    if not pairs:
        print(f"FAIL: no live row of vtop {BASE} and {SHORT} to compare", file=out)
    return 1 if failed or not pairs else 0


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
