"""The `store-outage` cell's accounting (#746): was the fault reached, did the tool catch up, and what is lost.

The tap takes the store away `stops` times (`compare_common.tap`, `Tap.outage`) while batches are in flight and a
producer writes on. A row that says how many records are missing is worth nothing unless two things hold, so each of
them is a reason for NO RESULT, which is neither a pass nor a loss:

- **the fault was reached**: the tool had a connection reset by an outage. For VTOP more is asked of a row that lost
  nothing: at least one outage in which two or more ranges of ONE partition were handed back, because the loss of #1175
  needs that. A range below another one, handed back after it, was never read again; one range alone never was lost.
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
    """One entry per outage: what the tap did in it, and the distinct ranges handed back per partition from its start to
    the next one's (a batch that was on its way fails a little after the store is back)."""
    out = []
    ranges = list(ranges)
    for index, outage in enumerate(outages):
        until = outages[index + 1]["started_at"] if index + 1 < len(outages) else float("inf")
        back: dict[int, set[int]] = {}
        for at, partition, start in ranges:
            if outage["started_at"] <= at < until:
                back.setdefault(partition, set()).add(start)
        out.append({**outage, "handed_back": {str(p): sorted(starts) for p, starts in sorted(back.items())}})
    return out


def reached(entries: Sequence[dict[str, Any]]) -> int:
    """The outages the tool met: a connection of its own was reset while it lasted, or a request was cut off."""
    return sum(1 for entry in entries if entry["refused"] or entry["cut"])


def doubles(entries: Sequence[dict[str, Any]]) -> int:
    """The outages in which two or more ranges of one partition were handed back."""
    return sum(1 for entry in entries if any(len(starts) > 1 for starts in entry["handed_back"].values()))


def not_reached(system: str, entries: Sequence[dict[str, Any]], gaps: int) -> str | None:
    """Why the row is no result, or None. A row with records missing needs the plain fault only: the shape is asked of
    a VTOP row that would otherwise be read as a pass."""
    if not reached(entries):
        return f"{NOT_REACHED}: no connection of {system} was reset in {len(entries)} outages"
    if system == "vtop" and not gaps and not doubles(entries):
        return (f"{NOT_REACHED}: {len(entries)} outages, and in none were two ranges of one partition handed back, "
                "which the known loss needs; no record is missing, and that shows nothing")
    return None


def note(system: str, entries: Sequence[dict[str, Any]], unnamed: int, objects: int) -> str:
    """What the row says beside its counts."""
    out = (f"{reached(entries)} of {len(entries)} outages met (connections reset "
           f"{'/'.join(str(entry['refused'] + entry['cut']) for entry in entries)})")
    if system == "vtop":
        most = "/".join(str(max(map(len, entry["handed_back"].values()), default=0)) for entry in entries)
        out += f"; two or more ranges of one partition handed back in {doubles(entries)} (most per outage {most})"
    return out + f"; {unnamed} missing records lie in {objects} objects no finished batch names"
