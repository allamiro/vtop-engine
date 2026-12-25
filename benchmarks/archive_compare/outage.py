"""The `store-outage` cell's accounting (#746): was the fault reached, did the tool catch up, and what is lost.

The tap takes the store away `stops` times (`compare_common.tap`, `Tap.outage`) while batches are in flight and a
producer writes on. A row that says how many records are missing is worth nothing unless two things hold, so each of
them is a reason for NO RESULT, which is neither a pass nor a loss:

- **the fault was reached**: the tool had a connection reset by an outage. For VTOP more is asked of a row that lost
  nothing: at least one outage in which a range was handed back AFTER a higher one of its partition, because the loss
  of #1175 needs that order. The lower range was never read again; in the other order, or alone, it was.
- **it caught up**: the group's lag reached 0 and the bucket went quiet (`run.quiesce`).

A record is archived when a finished batch names it: for VTOP, a manifest in the bucket names its object; for the other
tools, which write no manifest, its object is at its final key. Records that only lie in an object nothing names (a data
object whose manifest was never written, Connect's `.temp-upload/`) are missing, and are counted apart: a reader who
goes by the archive's own index does not find them.

The counts per outage go into the row's note and, whole, into `logs/<key>/outage.json`.
"""
from __future__ import annotations

import datetime as dt
import re
from collections.abc import Iterable, Sequence
from typing import Any

from archive_compare import faults

NO_RESULT = "NO RESULT"
NOT_REACHED = f"{NO_RESULT}: fault not reached"
NOT_CAUGHT_UP = f"{NO_RESULT}: not caught up"
# Kafka Connect's ERROR line for a task that failed for good; its worker, and so its container, runs on.
TASK_ENDED = "will not recover until manually restarted"
# VTOP's WARN line for a failed batch (crates/vtop-cli/src/engine.rs). One line per pass and partition: two batches that
# fail in the same pass are handed back as one range, from the lower one's start.
HANDED_BACK = "its range was handed back"
_TIME = re.compile(r"(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d)(\.\d+)?Z")
_RANGE = re.compile(r"partition: (\d+), start_offset: (\d+)")


def handed_back(log_text: str) -> list[tuple[float, int, int]]:
    """(epoch seconds, partition, start offset) of every range VTOP handed back to its Kafka source."""
    out = []
    for line in log_text.splitlines():
        if HANDED_BACK not in line:
            continue
        line = faults._ANSI.sub("", line)
        at, where = _TIME.search(line), _RANGE.search(line)
        if at and where:
            stamp = dt.datetime.fromisoformat(at[1] + "+00:00").timestamp() + float(at[2] or 0)
            out.append((stamp, int(where[1]), int(where[2])))
    return out


def rounds(outages: Sequence[dict[str, Any]], ranges: Iterable[tuple[float, int, int]] = ()) -> list[dict[str, Any]]:
    """One entry per outage: what the tap did in it, and the starts of the ranges handed back per partition, in log
    order and without repeats in a row, from its start to the next one's (a batch that was on its way fails a little
    after the store is back)."""
    out = []
    ranges = sorted(ranges, key=lambda back: back[0])  # stable: lines of one instant keep the log's order
    for index, outage in enumerate(outages):
        until = outages[index + 1]["started_at"] if index + 1 < len(outages) else float("inf")
        back: dict[int, list[int]] = {}
        for at, partition, start in ranges:
            if outage["started_at"] <= at < until:
                starts = back.setdefault(partition, [])
                if starts[-1:] != [start]:
                    starts.append(start)
        out.append({**outage, "handed_back": {str(p): starts for p, starts in sorted(back.items())}})
    return out


def reached(entries: Sequence[dict[str, Any]]) -> int:
    """The outages the tool met: a connection of its own was reset while it lasted, or a request was cut off."""
    return sum(1 for entry in entries if entry["refused"] or entry["cut"])


def descents(entries: Sequence[dict[str, Any]]) -> int:
    """The outages in which a range was handed back after a higher one of its partition."""
    return sum(1 for entry in entries
               if any(a > b for starts in entry["handed_back"].values() for a, b in zip(starts, starts[1:])))


def not_reached(system: str, entries: Sequence[dict[str, Any]], harmed: int) -> str | None:
    """Why the row is no result, or None. `harmed` counts the records and objects that are missing or not whole.

    The fault and its shape are asked of a VTOP row that would otherwise be read as a pass. One with harm stands
    whatever came before it: VTOP had committed those records, and a refused row would hide them."""
    if system == "vtop" and harmed:
        return None
    if not reached(entries):
        missing = f"; {harmed} records or objects are missing or not whole, which no outage explains"
        return (f"{NOT_REACHED}: no connection of {system} was reset in {len(entries)} outages"
                + (missing if harmed else ""))
    if system == "vtop" and not descents(entries):
        return (f"{NOT_REACHED}: {len(entries)} outages, and in none was a range handed back after a higher one "
                "of its partition, which the known loss needs; no record is missing, and that shows nothing")
    return None


def note(system: str, entries: Sequence[dict[str, Any]], unnamed: int, objects: int) -> str:
    """What the row says beside its counts."""
    out = (f"{reached(entries)} of {len(entries)} outages met (connections reset "
           f"{'/'.join(str(entry['refused'] + entry['cut']) for entry in entries)})")
    if system == "vtop":
        most = "/".join(str(max((len(set(starts)) for starts in entry["handed_back"].values()), default=0))
                        for entry in entries)
        out += (f"; a range handed back after a higher one of its partition in {descents(entries)} (most ranges of one "
                f"partition per outage {most})")
    return out + f"; {unnamed} missing records lie in {objects} objects no finished batch names"
