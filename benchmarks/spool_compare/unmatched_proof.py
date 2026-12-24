#!/usr/bin/env python3
"""Do the rename cells tell a loss from no loss, and refuse a run that shows neither? (#748)

    python3 benchmarks/spool_compare/unmatched_proof.py [--out DIR]

Runs the two cells as `run.py` does, on two small readers whose answer is known (`control_reader`): one that stops at
the rename must be a loss in both cells, one that follows the renamed file must keep every line in both. Then three
broken setups: no line was unread, the tool was not frozen, the tool was not stopped. Each must be `NO RESULT`. Needs
Docker, no engine image and no product. Exit 0 when every case ends as it must, 1 otherwise. The outcomes are written
to `<out>/proof.json`, never into a results CSV: a control reader is not a system of the comparison.
"""
from __future__ import annotations

import argparse
import json
import os
import sys
from typing import Any, NamedTuple

HERE = os.path.dirname(os.path.realpath(__file__))
BENCH = os.path.dirname(HERE)
if BENCH not in sys.path:
    sys.path.insert(0, BENCH)

from compare_common import lab, runner  # noqa: E402
from compare_common import plan as plans  # noqa: E402
from spool_compare import run, unmatched  # noqa: E402

RUNNING, STOPPED = "rename-while-running", "rename-while-stopped"
RECORDS = 30_000


class ControlLab(run.Lab):
    def up_base(self) -> None:
        super().up_base()
        self.mc(f"mc anonymous set public lab/{run.BUCKET}")  # the control readers sign nothing


class NotFrozen(ControlLab):
    def freeze_tool(self) -> None:
        pass


class NotStopped(ControlLab):
    def stop_tool(self) -> None:
        pass


class Case(NamedTuple):
    reader: str
    cell: str
    source: str
    expect: str
    params: dict[str, Any] = {}
    lab_class: type[run.Lab] = ControlLab
    why: str = ""


CASES = [Case(reader, cell, source, expect)
         for reader, expect in (("stops-at-rename", unmatched.LOST), ("follows-rename", unmatched.KEPT))
         for cell in (RUNNING, STOPPED) for source in ("file", "syslog-spool")] + [
    Case("follows-rename", RUNNING, "file", unmatched.NONE, {"unread": 0}, why="no unread line"),
    Case("follows-rename", RUNNING, "file", unmatched.NONE, lab_class=NotFrozen, why="the tool was not held"),
    Case("follows-rename", STOPPED, "file", unmatched.NONE, lab_class=NotStopped, why="the tool was not held"),
]


def outcome(driver: run.Runner, case: Case) -> tuple[str, str]:
    """(verdict, note) of one case, judged by the rule that judges a row."""
    params = {"records": RECORDS, "seed": 748, "quiet_seconds": 15, "timeout_minutes": 5, **case.params}
    item = plans.Planned("control", case.reader, case.cell, driver.index + 1,
                         {"source": case.source, "rotation": unmatched.STYLE}, params, "correctness")
    driver.lab_class = case.lab_class
    try:
        row = driver.run_item(item, os.path.join(HERE, "tools", "control", f"{case.reader}.json"))
    except runner.CellRefused as exc:
        return unmatched.verdict("refused", -1, str(exc)), str(exc)
    except runner.ToolFailed as exc:
        return unmatched.verdict("failed", -1, str(exc)), str(exc)
    return unmatched.verdict("ok", row["gaps"], row["note"]), row["note"]


def as_expected(case: Case, got: str, note: str) -> bool:
    # A broken setup must be refused for what is broken in it. A loss must be all of the unread lines and no other.
    if got != case.expect or (case.why and case.why not in note):
        return False
    seen = unmatched.read_note(note)
    return got != unmatched.LOST or (seen is not None and seen.missing == seen.unread and not seen.elsewhere)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--out", default=os.path.join(run.RESULTS, lab.new_run_id("rename-proof")))
    parser.add_argument("--tool-cpus", default="1")
    parser.add_argument("--tool-memory", default="2g")
    args = parser.parse_args(argv)
    os.makedirs(args.out)
    lab.ensure_minio_image()
    lab.ensure_image(lab.HARNESS_IMAGE)
    driver = run.Runner(args, {"run_id": os.path.basename(os.path.normpath(args.out))}, args.out, "")
    results = []
    for case in CASES:
        got, note = outcome(driver, case)
        good = as_expected(case, got, note)
        results.append({"reader": case.reader, "cell": case.cell, "source": case.source, "broken": case.why,
                        "expected": case.expect, "got": got, "note": note, "as_expected": good})
        print(f"{'ok' if good else 'FAIL'}: {case.reader}, {case.cell}, {case.source}: {got} (expected "
              f"{case.expect}): {note}", flush=True)
        with open(os.path.join(args.out, "proof.json"), "w", encoding="utf-8") as handle:
            json.dump(results, handle, indent=1)
    bad = sum(1 for result in results if not result["as_expected"])
    print(f"{len(results) - bad} of {len(results)} cases ended as they must")
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main())
