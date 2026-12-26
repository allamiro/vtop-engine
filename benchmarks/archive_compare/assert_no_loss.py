"""Did VTOP lose a record in a cell that is scored for loss, and did every row of it come to a result? (#746)

    cd benchmarks && python3 -m archive_compare.assert_no_loss <run_dir>

`run.py` exits 0 on a complete run whatever its rows say, so a job or a round's stage asks this. It judges the rows of
`kind.LOSS_CELLS`:

- a row with `NO RESULT` (the fault was not reached, or the tool did not catch up), or refused or failed for any other
  reason, is neither a pass nor a loss;
- an `ok` row with `gaps` above 0 is a loss, and so is one whose `note` says that committed records of a deleted topic
  are missing. A loss of VTOP is a failure, and so is a torn object, a record that nobody sent, or one that is not byte
  for byte what was sent (`altered_lines`). A VTOP row in which that was not counted has no result. A loss of another
  tool is what was measured and is printed, as `NOT ARCHIVED` where its group never committed an offset for the records;
- a control (`tools.json`) has to lose records: a cell in which it lost none cannot see a loss;
- a variant that says what it must come to (`expect` in plans.json: `not reached` or `not caught up`) is judged by that:
  it is there to show that a run without a fault, or one cut short, is not a pass.

Exit 0 when every row came to a result and is as it should be; 1 when VTOP lost a record or a control's row is not what
it must be; 3 when a row has NO RESULT, or the run holds no such row; 2 for a run that cannot be read. 1 wins over 3.
"""
from __future__ import annotations

import argparse
import os
import sys

from archive_compare import outage, recreated
from archive_compare.kind import CONTROLS, KIND, LOSS_CELLS
from compare_common import plan as plans
from compare_common import schema

EXPECT = {"not reached": outage.NOT_REACHED, "not caught up": outage.NOT_CAUGHT_UP}
OK, WRONG, UNREADABLE, NONE = 0, 1, 2, 3


def judge(system: str, expect: str | None, row: dict[str, str] | None) -> tuple[int, str]:
    """(exit code, what to say) of one row."""
    if row is None:
        return NONE, f"{outage.NO_RESULT}: the run holds no such row"
    note = row["note"] or "no note"
    if expect is not None:
        if expect not in EXPECT:
            return WRONG, f"its variant's `expect` is {expect!r}, not one of {sorted(EXPECT)}"
        if row["status"] == "refused" and row["note"].startswith(EXPECT[expect]):
            return OK, f"as it must be: {note}"
        return WRONG, f"it had to be {EXPECT[expect]!r} and is {row['status']} with {row['gaps'] or '-'} gaps ({note})"
    if row["status"] != "ok":
        said = note if note.startswith(outage.NO_RESULT) else f"{outage.NO_RESULT}: {row['status']}: {note}"
        return NONE, said
    gaps = int(row["gaps"])
    altered = row["altered_lines"]
    counts = (f"{gaps} of {row['records_expected']} records lost, {row['duplicates']} duplicates, "
              f"{row['torn_objects']} torn, {row['unexpected']} unexpected, "
              f"{altered or 'not counted how many'} altered; {note}")
    if system in CONTROLS:
        return (OK, f"LOSS, as it must be: {counts}") if gaps else (WRONG, f"the control lost nothing: {counts}")
    lost = gaps or recreated.old_missing(note)
    broken = int(row["torn_objects"]) or int(row["unexpected"]) or int(altered or 0)
    if system == "vtop" and (lost or broken):
        return WRONG, f"{'LOSS' if lost else 'NOT WHOLE'}: {counts}"
    if system == "vtop" and altered == "":
        return NONE, f"{outage.NO_RESULT}: {counts}"
    said = "NOT ARCHIVED" if note.startswith(recreated.SILENT) else "LOSS"
    return OK, f"{said + ' (measured)' if lost else 'NOT WHOLE (measured)' if broken else 'no loss'}: {counts}"


def check(run_dir: str, out=None) -> int:
    env = schema.read_environment(run_dir)
    rows = {schema.row_key(row, KIND): row for row in schema.read_rows(os.path.join(run_dir, f"{KIND.name}.csv"), KIND)}
    codes = []
    for item in plans.schedule(env["plan"], KIND):
        if item.cell not in LOSS_CELLS:
            continue
        key = item.key(KIND.variant_columns)
        code, said = judge(item.system, item.params.get("expect"), rows.get(key))
        codes.append(code)
        print(f"{'ok' if code == OK else 'FAIL'}: {'/'.join(key)}: {said}", file=out)
    if not codes:
        print(f"FAIL: the plan runs none of {', '.join(LOSS_CELLS)}", file=out)
        return NONE
    return WRONG if WRONG in codes else max(codes)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("run_dir")
    args = parser.parse_args(argv)
    try:
        return check(args.run_dir)
    except (schema.RunRefused, plans.PlanRefused) as exc:
        print(f"cannot be judged: {exc}", file=sys.stderr)
        return UNREADABLE


if __name__ == "__main__":
    sys.exit(main())
