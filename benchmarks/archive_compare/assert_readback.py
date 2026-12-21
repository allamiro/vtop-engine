"""Did the `verify-fault` cell reach VTOP's read-back verification? (#746)

    cd benchmarks && python3 -m archive_compare.assert_readback <run_dir>

Exit 0 when the run holds at least one VTOP `verify-readback` row of the `verify-fault` cell and every such row is
`ok` with `corrupted_read_back >= 1`, `corrupted_noticed >= 1` and `corrupted_committed_past == 0`, and the engine's
own log shows the chain (`faults.exercised`): a GET seen by the tap, a `batch failed` line naming a read-back failure,
a replay under its attempt key, a `verification_passed` line naming a BLAKE3 read-back, no failed batch later
committed, and key by key every data object the tap flipped refused (a failed object verification on its range for
each, and no flipped attempt key's batch passed or committed). Exit 1 otherwise, naming each row and what it lacks.

The evidence is computed from the row's own `logs/<key>/vtop.log` and `tap.csv` when the run directory holds them,
and read from the row's note (`faults.evidence_note`) when it does not. The object GETs the tap answered for every
tool's fault row are printed either way, so a run's log says which tools were shown the fault.

A row is judged on what the run measured, never by re-running anything.
"""
from __future__ import annotations

import argparse
import csv
import os
import sys
import urllib.parse

HERE = os.path.dirname(os.path.realpath(__file__))
BENCH = os.path.dirname(HERE)
if BENCH not in sys.path:
    sys.path.insert(0, BENCH)

from archive_compare import check_bucket, faults  # noqa: E402
from archive_compare.kind import KIND  # noqa: E402
from compare_common import schema  # noqa: E402
from compare_common import tap as tap_module  # noqa: E402

PROFILE = faults.READBACK_PROFILE
CELL = "verify-fault"


def row_logs(run_dir: str, row: dict[str, str]) -> str:
    """The row's `logs/<key>/` directory, as run.py names it."""
    key = "-".join((row["system"], row["profile"], row["cell"], row["repetition"],
                    *(row.get(column, "") for column in KIND.variant_columns)))
    return os.path.join(run_dir, "logs", key)


def read_trace(run_dir: str, row: dict[str, str]) -> list[dict[str, str]] | None:
    path = os.path.join(row_logs(run_dir, row), "tap.csv")
    if not os.path.isfile(path):
        return None
    with open(path, newline="", encoding="utf-8") as handle:
        return list(csv.DictReader(handle))


def trace_gets(run_dir: str, row: dict[str, str]) -> int | None:
    """Object GETs answered under 300 in the row's tap trace, the count the tap's `gets` is; None with no trace."""
    trace = read_trace(run_dir, row)
    if trace is None:
        return None
    return sum(1 for entry in trace
               if entry.get("method") == "GET" and str(entry.get("status", "")).isdigit()
               and int(entry["status"]) < 300 and tap_module.is_object_get(entry.get("path", ""),
                                                                           entry.get("query", "")))


def flipped_data_keys(trace: list[dict[str, str]]) -> set[str]:
    """The data objects (manifests and receipts left out) whose GET body the tap flipped: `/<bucket>/<key>` paths,
    percent-encoded as the trace records them."""
    out = set()
    for entry in trace:
        if entry.get("flipped") != "1":
            continue
        parts = urllib.parse.unquote(entry.get("path", "")).split("/", 2)
        if len(parts) == 3 and not check_bucket.is_metadata(parts[2]) and not check_bucket.is_orphan(parts[2]):
            out.add(parts[2])
    return out


def row_evidence(run_dir: str, row: dict[str, str]) -> tuple[dict, str]:
    """The row's evidence and where it came from: its own VTOP log and tap trace when the run kept them (a run
    recorded before a check was added is then judged by it too), else its note."""
    log_path = os.path.join(row_logs(run_dir, row), f"{row['system']}.log")
    trace = read_trace(run_dir, row)
    if trace is not None and os.path.isfile(log_path):
        with open(log_path, encoding="utf-8", errors="replace") as handle:
            text = handle.read()
        return {"gets": trace_gets(run_dir, row), **faults.readback_evidence(text, flipped_data_keys(trace))}, "logs"
    return faults.parse_evidence_note(row.get("note", "")), "note"


def row_problems(row: dict[str, str], run_dir: str = "") -> list[str]:
    """What a VTOP verify-readback fault row lacks, or nothing."""
    if row["status"] != "ok":
        return [f"status {row['status']} ({row['note'][:200]})"]
    problems = []
    evidence, source = row_evidence(run_dir, row)
    if not evidence:
        problems.append("its note carries no read-back evidence from the VTOP log, and the run kept no log of it")
    missing = faults.exercised(row, evidence)
    if missing:
        problems.append(f"{missing} (evidence from the row's {source})")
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
        problems = row_problems(row, run_dir)
        if problems:
            failed += 1
            print(f"FAIL: vtop {PROFILE} {CELL} repetition {row['repetition']}: {'; '.join(problems)}", file=out)
    if failed:
        return 1
    print(f"ok: {len(ours)} vtop {PROFILE} {CELL} rows read a corrupted object back, failed its batch on the read-back "
          "check, wrote the replay under a fresh attempt key and committed none of the corrupt reads", file=out)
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
