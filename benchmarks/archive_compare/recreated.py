"""The `recreated-topic` cell's accounting (#746): a topic is deleted and made again while a tool reads it.

The new topic numbers its records from 0 again. A tool that keeps the position it had in the old one reads on from there
as soon as the new log is longer than that, and nobody tells it that the records below were never read. When the new log
is shorter, the broker answers "out of range" and the tool's reset policy decides. So the cell has both variants
(`new_log` in plans.json: `longer` or `shorter`).

A row is a result only when the fault was reached, else NO RESULT (`outage.py` says why that is neither a pass nor a
loss):

- the group had committed every record of the old topic, so its position was the old log's end on every partition;
- the broker's id of the topic changed;
- `longer`: the FIRST record batch of every new partition reaches past the old end. A producer is already waiting for
  the topic when it is made, and its batches are filled before they are sent, so no tool can have asked while the new
  log was still short. A tool that asks then is reset to the start, and that shows nothing about the fault;
- `shorter`: the whole new log ends below the old end on every partition.

The records of the two topics have different run tags. The row counts the new topic's records only; what is missing of
the old one goes into its `note`. The facts are in `logs/<key>/recreated.json`.
"""
from __future__ import annotations

from collections.abc import Sequence
from typing import Any, NamedTuple

from archive_compare.outage import NOT_REACHED

NEW_LOGS = ("longer", "shorter")


class Recreated(NamedTuple):
    """What the harness saw of the two topics."""
    new_log: str            # `longer` or `shorter`: what the plan asked for
    old_id: str
    new_id: str
    old_ends: list[int]     # the old topic's end offsets, all committed
    new_ends: list[int]     # the new topic's, when its producer had finished
    first_batches: list[int]  # records in the first batch of each new partition
    deleted_at: float
    records: int            # of the new topic

    def facts(self) -> dict[str, Any]:
        return dict(self._asdict())


def not_reached(seen: Recreated) -> str | None:
    """Why the row is no result, or None."""
    if not seen.old_id or not seen.new_id:
        return f"{NOT_REACHED}: the broker gave no topic id ({seen.old_id or '-'}, then {seen.new_id or '-'})"
    if seen.old_id == seen.new_id:
        return f"{NOT_REACHED}: the topic is still the one it was (id {seen.old_id})"
    if seen.new_log == "longer" and not _all_above(seen.first_batches, seen.old_ends):
        return (f"{NOT_REACHED}: the first batches of the new topic hold {_join(seen.first_batches)} records, the old "
                f"one ended at {_join(seen.old_ends)}: a tool could have asked while the new log was short")
    if seen.new_log == "shorter" and not _all_above(seen.old_ends, seen.new_ends):
        return f"{NOT_REACHED}: the new log ends at {_join(seen.new_ends)}, the old one at {_join(seen.old_ends)}"
    return None


def _all_above(high: Sequence[int], low: Sequence[int]) -> bool:
    return len(high) == len(low) and all(a > b for a, b in zip(high, low))


def _join(values: Sequence[int]) -> str:
    return "/".join(map(str, values))


def below(missing: frozenset[int], layout: Sequence[tuple[int, int]], ends: Sequence[int]) -> int:
    """How many of the missing records lie below the old topic's end on their partition: the shape of this fault."""
    return sum(1 for seq in missing if layout[seq][1] < ends[layout[seq][0]])


def note(seen: Recreated, missing_below: int, old_missing: int, unnamed: int) -> str:
    """What the row says beside its counts, which are of the new topic only."""
    return (f"topic made again, new log {seen.new_log} (old ends {_join(seen.old_ends)}, new {_join(seen.new_ends)}); "
            f"{missing_below} missing records lie below the old end; {unnamed} missing records lie in objects no "
            f"finished batch names; of the old topic {old_missing} of {sum(seen.old_ends)} committed records are "
            "missing")
