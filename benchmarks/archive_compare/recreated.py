"""The `recreated-topic` cell's accounting (#746): a topic is deleted and made again while a tool reads it.

The new topic numbers its records from 0 again. A tool that keeps the position it had in the old one reads on from there
as soon as the new log is longer than that, and nobody tells it that the records below were never read. When the new log
is shorter, the broker answers "out of range" and the tool's reset policy decides. So the cell has both variants
(`new_log` in plans.json: `longer` or `shorter`).

A row is a result only when the fault was reached, else NO RESULT (`outage.py` says why that is neither a pass nor a
loss):

- the group had committed every record of the old topic, so its position was the old log's end on every partition;
- the broker's id of the topic changed;
- `longer`: every new partition was past the old end when the tool saw the topic for the first time. A tool that asks
  while the new log is still short is reset to the start, and that shows nothing about the fault, so the tool stands
  still (`docker pause`) while the topic is made and until the log is long enough (`shown_ends`). It must not stand
  still for as long as its group session lasts (`SESSION_SECONDS`): it would join again, ask for a position that went
  with the old topic, and start at 0;
- `shorter`: the whole new log ends below the old end on every partition.

The records of the two topics have different run tags. The row counts the new topic's records only; what is missing of
the old one goes into its `note`, and `assert_no_loss` reads it there. The facts are in `logs/<key>/recreated.json`.
"""
from __future__ import annotations

import re
from collections.abc import Sequence
from typing import Any, NamedTuple

from archive_compare.outage import NOT_REACHED

NEW_LOGS = ("longer", "shorter")
# After how long without a heartbeat the broker ends the session of the tool's group member: Vector's default
# `session_timeout_ms`, and the Java consumer's `session.timeout.ms` (Connect). VTOP and the control assign themselves
# their partitions and have no session.
SESSION_SECONDS = {"vector": 10.0, "connect-lenses": 45.0}
HEARTBEAT_SECONDS = 3.0  # both clients' default interval: the last one can be this old when the tool is frozen


class Recreated(NamedTuple):
    """What the harness saw of the two topics."""
    new_log: str            # `longer` or `shorter`: what the plan asked for
    old_id: str
    new_id: str
    old_ends: list[int]     # the old topic's end offsets, all committed
    new_ends: list[int]     # the new topic's, when its producer had finished
    shown_ends: list[int]   # `longer`: the new topic's end offsets just before the tool went on
    still_seconds: float    # `longer`: how long the tool stood still
    deleted_at: float
    records: int            # of the new topic

    def facts(self) -> dict[str, Any]:
        return dict(self._asdict())


def not_reached(seen: Recreated, system: str) -> str | None:
    """Why the row is no result, or None."""
    session = SESSION_SECONDS.get(system)
    if not seen.old_id or not seen.new_id:
        return f"{NOT_REACHED}: the broker gave no topic id ({seen.old_id or '-'}, then {seen.new_id or '-'})"
    if seen.old_id == seen.new_id:
        return f"{NOT_REACHED}: the topic is still the one it was (id {seen.old_id})"
    if seen.new_log == "longer" and not _all_above(seen.shown_ends, seen.old_ends):
        return (f"{NOT_REACHED}: the new topic ended at {_join(seen.shown_ends)} when the tool went on, the old one at "
                f"{_join(seen.old_ends)}: the tool could ask while the new log was short")
    if seen.new_log == "longer" and session and seen.still_seconds + HEARTBEAT_SECONDS >= session:
        return (f"{NOT_REACHED}: {system} stood still for {seen.still_seconds:.1f} s and its group session lasts "
                f"{session:.0f} s: it may have joined again without its old position")
    if seen.new_log == "shorter" and not _all_above(seen.old_ends, seen.new_ends):
        return f"{NOT_REACHED}: the new log ends at {_join(seen.new_ends)}, the old one at {_join(seen.old_ends)}"
    return None


def outgrown(new_ends: Sequence[int], old_ends: Sequence[int]) -> bool:
    """Whether every new partition is longer than the old one was."""
    return _all_above(new_ends, old_ends)


def _all_above(high: Sequence[int], low: Sequence[int]) -> bool:
    return len(high) == len(low) and all(a > b for a, b in zip(high, low))


def _join(values: Sequence[int]) -> str:
    return "/".join(map(str, values))


def below(missing: frozenset[int], layout: Sequence[tuple[int, int]], ends: Sequence[int]) -> int:
    """How many of the missing records lie below the old topic's end on their partition: the shape of this fault."""
    return sum(1 for seq in missing if layout[seq][1] < ends[layout[seq][0]])


SILENT = "the group committed no offset of the new topic on partition"
_OLD_MISSING = re.compile(r"of the old topic (\d+) of \d+ committed records are missing")


def silence(partitions: Sequence[int]) -> str:
    return f"{SILENT} {', '.join(map(str, partitions))}"


def old_missing(note: str) -> int:
    """How many committed records of the old topic a row's `note` calls missing."""
    found = _OLD_MISSING.search(note)
    return int(found[1]) if found else 0


def note(seen: Recreated, missing_below: int, old_missing: int, unnamed: int, silent: Sequence[int] = ()) -> str:
    """What the row says beside its counts, which are of the new topic only."""
    said = f"{silence(silent)}: counted in the store alone; " if silent else ""
    ends = f"(old ends {_join(seen.old_ends)}, new {_join(seen.new_ends)})"
    return (f"{said}topic made again, new log {seen.new_log} {ends}; {missing_below} missing records lie below the old "
            f"end; {unnamed} missing records lie in objects no finished batch names; of the old topic {old_missing} of "
            f"{sum(seen.old_ends)} committed records are missing")
