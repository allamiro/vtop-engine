"""The seeded kill schedule, the same for every tool (#744 rule 17, section 8 test 13).

A crash cell kills the tool `kills_per_run` times per run, at points drawn from
a recorded seed. The draw depends only on the seed, the kill kind, the run
(repetition) and the kill's index, never on the tool, so every tool meets the
same schedule:

- `K1`: at the START of the Nth store request that is an object PUT (an
  object or a part; a bucket-level PUT such as CreateBucket is not counted,
  #748), counted since the tool's last (re)start; the request is never
  forwarded;
- `K2`: right AFTER the store's answer to the Nth object PUT (counted as for
  `K1`) was delivered to the tool, before the tool's next request is forwarded;
- `K3`: at a random time, `at_seconds` after the tool's last (re)start;
- `K4` (spool kind): inside a rotation window the harness holds: the harness
  rotates the file at `at_seconds`, and the kill follows `window_ms` later.

`kills.csv` (`KillLog`) has a row per kill, with the seconds from its restart
to the first object the tool then wrote. An object counts for a restart only
if the store finished it before the NEXT kill; a life that wrote none says so.
Runs recorded before `RECORDED` was in `environment.json` measured it another
way (`OLD_MEASURE`).

Each row also says which log source and rotation style was read, and how much was
done before the kill: `records_archived_before` counts the records in finished
objects (for a tool that writes manifests, in those that one names), and for Kafka
`records_committed_before` counts the offsets the group had committed. 0 is an
answer: a kill before the first object shows nothing about records that a tool
already holds for done. An empty field was not measured: the run failed first, or
the source has no commit that is seen from outside.
"""
from __future__ import annotations

import csv
import os
import random
from collections.abc import Mapping, Sequence
from typing import Any, NamedTuple

from compare_common import checker, schema

KINDS = ("K1", "K2", "K3", "K4")
READS = {"K1": "n_range", "K2": "n_range", "K3": "seconds_range", "K4": "seconds_range"}


class KillPoint(NamedTuple):
    kind: str
    run: int
    index: int
    n: int | None  # K1, K2: the Nth object PUT since the last (re)start
    at_seconds: float | None  # K3: seconds after the last (re)start; K4: when the harness rotates
    window_ms: int | None  # K4: how long after the rotation the kill follows


def schedule(seed: int, kind: str, run: int, kills_per_run: int = 3, *, n_range: tuple[int, int] = (2, 12),
             seconds_range: tuple[float, float] = (5.0, 40.0), window_ms_range: tuple[int, int] = (0, 500)
             ) -> list[KillPoint]:
    if kind not in KINDS:
        raise ValueError(f"kill kind {kind!r} is not one of {KINDS}")
    if kills_per_run < 1:
        raise ValueError("a crash run has at least one kill")
    rng = random.Random(f"{seed}:{kind}:{run}")
    out = []
    for index in range(kills_per_run):
        n = at = window = None
        if kind in ("K1", "K2"):
            n = rng.randint(*n_range)
        elif kind == "K3":
            at = round(rng.uniform(*seconds_range), 3)
        else:
            at = round(rng.uniform(*seconds_range), 3)
            window = rng.randint(*window_ms_range)
        out.append(KillPoint(kind, run, index, n, at, window))
    return out


def unread(cell: str, params: Mapping[str, Any]) -> list[str]:
    """The ranges among a cell's parameters that its kill kind does not read. Such a one says nothing, and hides that
    the range that counts was left at its default."""
    kind = cell.split("-")[1] if cell.startswith("crash-") else ""
    return [name for name in ("n_range", "seconds_range", "window_ms_range")
            if name in params and name != READS.get(kind)]


KILLS_COLUMNS = ("run_id", "system", "profile", "cell", "repetition", "index", "kind", "trigger", "n",
                 "at_seconds", "window_ms", "killed_at", "kill_delay_ms", "restarted_at",
                 "seconds_to_first_object_after_restart", "last_log_line", "source", "rotation", "record_size",
                 "records_archived_before", "records_committed_before")

NONE_BEFORE_NEXT_KILL = "none before the next kill"
NONE_IN_THE_RUN = "none before the run ended"
# In environment.json of a run whose crash cells were measured this way (outside the fingerprint).
RECORDED = {"first_object_after_restart": "each restart, up to its own next kill"}
COLUMN = "`seconds_to_first_object_after_restart`"
OLD_MEASURE = (
    f"This run's {COLUMN} is not the time a restarted tool needs, and no figure on this page uses it. For each "
    "restart it took the next object of the run, even one written after a later kill and a later restart, and kept "
    "the median. A tool that wrote nothing between two kills was charged with the lives in between. Later runs "
    "measure each restart up to its own next kill, so the two are not comparable.")
NEW_MEASURE = (
    f"This run's {COLUMN} measures each restart up to its own next kill: `kills.csv` has it for every kill, "
    f"with \"{NONE_BEFORE_NEXT_KILL}\" for a life that wrote no object, and the run's row has their median, such a "
    "life counted as the longest. No figure on this page uses it. Runs recorded before this one may have measured "
    "it another way; their pages say so.")


class Life(NamedTuple):
    """A kill and the restart after it, in seconds since the epoch."""

    killed_at: float
    starting_at: float  # when the restart was asked for: the tool may write before `start` returns
    restarted_at: float  # when `start` had returned: the gap counts from here


def first_objects(listing: Sequence[dict[str, Any]], lives: Sequence[Life]) -> list[str]:
    """For each restart, the seconds to the first object the store finished in that life, or that there was none.

    A life ends at the next kill. An object finished after it is never an earlier restart's, and one finished
    between a kill and the restart is nobody's: the killed process had sent it. An object the tool wrote again
    under the same key counts at its last write, the only one a listing shows."""
    stamps = sorted(checker.parse_time(e["lastModified"]) for e in listing if e.get("lastModified"))
    out = []
    for index, life in enumerate(lives):
        last = index + 1 == len(lives)
        end = float("inf") if last else lives[index + 1].killed_at
        first = next((s for s in stamps if life.starting_at <= s < end), None)
        if first is None:
            out.append(NONE_IN_THE_RUN if last else NONE_BEFORE_NEXT_KILL)
        else:
            out.append(f"{max(first - life.restarted_at, 0.0):.1f}")
    return out


def median_gap(gaps: Sequence[str]) -> str:
    """The median of `first_objects`, a life with no object counted as longer than any gap: left out, a tool that
    wrote nothing in most lives would be described by the one in which it did."""
    none = (NONE_BEFORE_NEXT_KILL, NONE_IN_THE_RUN)
    ordered = sorted(gaps, key=lambda gap: float("inf") if gap in none else float(gap))
    middle = ordered[(len(ordered) - 1) // 2: len(ordered) // 2 + 1]
    if middle[-1] in none:
        return NONE_BEFORE_NEXT_KILL if NONE_BEFORE_NEXT_KILL in gaps else NONE_IN_THE_RUN
    return f"{sum(map(float, middle)) / len(middle):.1f}"


class KillLog:
    """One system run's kills, written to `kills.csv` when it is over: only then is each restart's gap known."""

    def __init__(self, path: str, run_id: str, source: str = ""):
        self.path, self.run_id, self.source = path, run_id, source  # `source` where the rows' key has none
        self.rows: list[list[Any]] = []
        self.lives: list[Life] = []

    def add(self, item: Any, point: KillPoint, trigger: str, killed_at: float, delay_ms: Any, starting_at: float,
            restarted_at: float, last_line: str) -> None:
        self.lives.append(Life(killed_at, starting_at, restarted_at))
        self.rows.append([self.run_id, item.system, item.profile, item.cell, item.repetition, point.index, point.kind,
                          trigger, point.n or "", point.at_seconds or "",
                          point.window_ms if point.window_ms is not None else "", f"{killed_at:.3f}", delay_ms,
                          f"{restarted_at:.3f}", "", last_line, item.variant.get("source", self.source),
                          item.variant.get("rotation", ""), item.variant.get("record_size", ""), "", ""])

    @property
    def moments(self) -> list[float]:
        return [life.killed_at for life in self.lives]

    def before(self, column: str, counts: Sequence[int]) -> None:
        """Fill in how many records were archived or committed (`column`) when each kill came."""
        for row, count in zip(self.rows, counts):
            row[KILLS_COLUMNS.index(column)] = count

    def first_object(self, listing: Sequence[dict[str, Any]]) -> str:
        """Fill in every kill's gap from the run's final listing; the run's median."""
        gaps = first_objects(listing, self.lives)
        for row, gap in zip(self.rows, gaps):
            row[KILLS_COLUMNS.index("seconds_to_first_object_after_restart")] = gap
        return median_gap(gaps)

    def write(self) -> None:
        """Append the rows. A run that failed before its final listing leaves the gap empty: not measured."""
        if self.rows:
            new = not os.path.exists(self.path)
            if not new:
                with open(self.path, newline="", encoding="utf-8") as handle:
                    if tuple(next(csv.reader(handle), ())) != KILLS_COLUMNS:
                        raise schema.RunRefused(f"{self.path} has other columns than this harness writes; a run is "
                                                "resumed only by the harness it was started with")
            with open(self.path, "a", newline="", encoding="utf-8") as handle:
                writer = csv.writer(handle)
                if new:
                    writer.writerow(KILLS_COLUMNS)
                writer.writerows(self.rows)
        self.rows, self.lives = [], []


def has_crash_cells(env: dict[str, Any]) -> bool:
    return any(cell["cell"].startswith("crash-") for cell in (env.get("plan") or {}).get("cells", ()))


def recorded(env: dict[str, Any]) -> bool:
    return all(env.get(key) == value for key, value in RECORDED.items())


def measure_note(env: dict[str, Any]) -> str:
    """What a page says of the column: how this run measured it. "" for a run with no crash cell."""
    if not has_crash_cells(env):
        return ""
    return NEW_MEASURE if recorded(env) else OLD_MEASURE


def check_resume(env: dict[str, Any]) -> None:
    """Refuse to add rows measured this way to a run whose earlier rows were measured the old way."""
    if has_crash_cells(env) and not recorded(env):
        raise schema.RunRefused("cannot resume: this harness measures the first object after a restart another way "
                                "than the one the run was started with; finish it with that harness, or start anew")
