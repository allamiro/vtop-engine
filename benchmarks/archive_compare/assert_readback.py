"""Did the `verify-fault` cell reach VTOP's read-back verification? (#746)

    cd benchmarks && python3 -m archive_compare.assert_readback <run_dir>

Exit 0 when the run holds at least one VTOP `verify-readback` row of the `verify-fault` cell and every such row is
`ok` with `corrupted_read_back >= 1`, `corrupted_noticed >= 1` and `corrupted_committed_past == 0`, and its note
carries the engine's own log evidence (`faults.evidence_note`): a GET seen by the tap, a `batch failed` line naming a
read-back mismatch, a `verification_passed` line naming a BLAKE3 read-back, and no failed batch later committed.
Exit 1 otherwise, naming each row and what it lacks. The object GETs the tap answered for every tool's fault row
(from `logs/<key>/tap.csv`) are printed either way, so a run's log says which tools were shown the fault.

A row is judged on what the run measured, never by re-running anything: this reads `archive.csv` and the tap traces.
"""
from __future__ import annotations

import argparse
import csv
import os
import sys

HERE = os.path.dirname(os.path.realpath(__file__))
BENCH = os.path.dirname(HERE)
if BENCH not in sys.path:
    sys.path.insert(0, BENCH)

from archive_compare import faults  # noqa: E402
from archive_compare.kind import KIND  # noqa: E402
from compare_common import schema  # noqa: E402
from compare_common import tap as tap_module  # noqa: E402

PROFILE = "verify-readback"
CELL = "verify-fault"


def trace_gets(run_dir: str, row: dict[str, str]) -> int | None:
    """Object GETs answered under 300 in the row's tap trace, the count the tap's `gets` is; None with no trace."""
    key = "-".join((row["system"], row["profile"], row["cell"], row["repetition"],
                    *(row.get(column, "") for column in KIND.variant_columns)))
    path = os.path.join(run_dir, "logs", key, "tap.csv")
    if not os.path.isfile(path):
        return None
    with open(path, newline="", encoding="utf-8") as handle:
        return sum(1 for trace in csv.DictReader(handle)
                   if trace.get("method") == "GET" and str(trace.get("status", "")).isdigit()
                   and int(trace["status"]) < 300 and tap_module.is_object_get(trace.get("path", ""),
                                                                               trace.get("query", "")))


def row_problems(row: dict[str, str]) -> list[str]:
    """What a VTOP verify-readback fault row lacks, or nothing."""
    if row["status"] != "ok":
        return [f"status {row['status']} ({row['note'][:200]})"]
    problems = []
    evidence = faults.parse_evidence_note(row.get("note", ""))
    if not evidence:
        problems.append("its note carries no read-back evidence from the VTOP log")
    missing = faults.exercised(row, evidence)
    if missing:
        problems.append(missing)
    return problems


def check(run_dir: str, out=sys.stdout) -> int:
    rows = schema.read_rows(os.path.join(run_dir, f"{KIND.name}.csv"), KIND)
    faulted = [row for row in rows if row["cell"] == CELL]
    for row in faulted:
        gets = trace_gets(run_dir, row)
        print(f"{row['system']} {row['profile']} repetition {row['repetition']}: {row['status']}, "
              f"tap object GETs {'no trace' if gets is None else gets}, read back "
              f"{row.get('corrupted_read_back') or '-'}, noticed {row.get('corrupted_noticed') or '-'}, committed past "
              f"{row.get('corrupted_committed_past') or '-'}", file=out)
    ours = [row for row in faulted if row["system"] == "vtop" and row["profile"] == PROFILE]
    if not ours:
        print(f"FAIL: {run_dir} holds no vtop {PROFILE} {CELL} row", file=out)
        return 1
    failed = 0
    for row in ours:
        problems = row_problems(row)
        if problems:
            failed += 1
            print(f"FAIL: vtop {PROFILE} {CELL} repetition {row['repetition']}: {'; '.join(problems)}", file=out)
    if failed:
        return 1
    print(f"ok: {len(ours)} vtop {PROFILE} {CELL} rows read back a corrupted object, logged the mismatch, replayed "
          "it and committed none of the corrupt reads", file=out)
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("run_dir", help="a run directory holding archive.csv (and logs/ with the tap traces)")
    args = parser.parse_args(argv)
    if not os.path.isfile(os.path.join(args.run_dir, f"{KIND.name}.csv")):
        print(f"FAIL: {args.run_dir} holds no {KIND.name}.csv")
        return 1
    return check(args.run_dir)


if __name__ == "__main__":
    sys.exit(main())
