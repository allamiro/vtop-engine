"""The `archive` kind (#746): its cells, profiles, columns and row rules.

Cells (#746 "Cells"):

- `smoke` (correctness): a small pre-loaded topic, every record read back by
  the checker; nothing is timed before it passes;
- `drain` (performance): a pre-loaded backlog drained to quiescence;
  records/s, MiB/s, CPU, RSS, requests per GiB;
- `live` (performance): a producer at a fixed fraction of the slowest tool's
  drain rate; time to store-visible and time to source-committed;
- `live-check` (correctness): the same load at a small fixed rate on any host,
  for its counts and for the refusal of a rate the producer cannot write
  (`compare_common.capacity`); it reports no latency;
- `crash-K1..K3` (correctness): three `kill -9` per run through the S3 tap
  (K1, K2) or at a seeded time (K3); gaps, duplicates, torn and orphan objects;
- `verify-fault` (correctness): the tap flips a bit in one read-back in ten
  (one in five in the `verify-readback` plans); corrupt objects committed past.
  A tool the tap saw issue no object GET is refused in this cell, not scored
  (`faults.not_applicable`): it was shown nothing corrupt. A VTOP row carries
  its own log's read-back evidence in `note` (`faults.readback_evidence`);
- `store-outage` (correctness): the store goes away several times while batches
  are in flight and a producer writes on. A row counts what is missing only if
  the tool met the outage and caught up after it; else it is `refused` with
  `NO RESULT` (`outage.py`), and `assert_no_loss` exits non-zero;
- `recreated-topic` (correctness): the topic is deleted and made again under
  its name while the tool reads it, with a new log longer or shorter than the
  old one. A row counts the new topic's records, by the same rule
  (`recreated.py`).

Profiles (#746 "Output normalisation"): VTOP `strong` (the default), the
labelled `verify-off` (non-default, isolates the cost of verification; never in
a crash or fault cell) and the labelled `verify-readback` (non-default: BLAKE3,
designed to verify by reading the object back, so the fault cell's corrupted GET
reaches it; 4 MiB objects; a correctness profile, in no drain or live cell of
a shipped plan); Vector `acks` (sink acknowledgements, memory buffer,
`when_full: block`) and `disk-buffer`; Connect (Lenses) `exactly-once`. The
labelled `strong-small`, `acks-small` and `exactly-once-small` write an object
per 1,000 records, for these two cells. VTOP's labelled `age5` is `strong` with
a batch age of 5 s, for the live cells (`assert_age`). The controls of `tools.json` are not
products: `lossy-control` commits before it uploads, so a fault cell that does
not show it losing records cannot see a loss.
"""
from __future__ import annotations

import json
import os

from compare_common import schema

HERE = os.path.dirname(os.path.abspath(__file__))
CRASH_CELLS = ("crash-K1", "crash-K2", "crash-K3")
LIVE_CELLS = ("live", "live-check")  # a producer runs beside the tool
LOSS_CELLS = ("store-outage", "recreated-topic")  # scored for records lost, or NO RESULT (assert_no_loss)
FAULT_CELLS = ("verify-fault", *LOSS_CELLS)
CELLS = {
    "smoke": "correctness",
    "drain": "performance",
    "live": "performance",
    "crash-K1": "correctness",
    "crash-K2": "correctness",
    "crash-K3": "correctness",
    "verify-fault": "correctness",
    "live-check": "correctness",
    "store-outage": "correctness",
    "recreated-topic": "correctness",
}


def load_tools(path: str = os.path.join(HERE, "tools.json"), part: str = "systems") -> dict:
    """tools.json's systems (or its `controls`): the one place a tool or a profile is added (see its `_comment`)."""
    with open(path, encoding="utf-8") as handle:
        return json.load(handle)[part]


TOOLS = load_tools()
CONTROLS = load_tools(part="controls")
PROFILES = {system: tuple(spec["profiles"]) for system, spec in {**TOOLS, **CONTROLS}.items()}

CHECK_COLUMNS = ("records_expected", "records_present", "gaps", "duplicates", "torn_objects", "orphan_objects",
                 "unexpected")
PERF_COLUMNS = ("window_seconds", "records_per_sec", "mib_per_sec", "source_bytes", "cpu_seconds",
                "cpu_seconds_per_gib", "peak_rss_sampled_bytes", "put_per_gib", "get_per_gib", "head_per_gib",
                "list_per_gib", "other_per_gib", "objects", "object_size_p50_bytes", "object_size_p99_bytes",
                "compression_ratio")
LIVE_COLUMNS = ("offered_rate", "achieved_rate", "sustained", "visible_p50_ms", "visible_p99_ms",
                "committed_p50_ms", "committed_p99_ms")
CRASH_COLUMNS = ("kills", "seconds_to_first_object_after_restart")
FAULT_COLUMNS = ("corrupted_objects", "corrupted_read_back", "corrupted_noticed", "corrupted_committed_past")
# Not in the tables published before January 2027.
ADDED_COLUMNS = ("kills_planned", "memory_kills", "unnamed_only", "altered_lines")
METRIC_COLUMNS = CHECK_COLUMNS + PERF_COLUMNS + LIVE_COLUMNS + CRASH_COLUMNS + FAULT_COLUMNS

# The metric columns an `ok` row of each cell must carry.
REQUIRED = {
    "smoke": CHECK_COLUMNS,
    "drain": CHECK_COLUMNS + PERF_COLUMNS,
    "live": CHECK_COLUMNS + LIVE_COLUMNS,
    "crash-K1": CHECK_COLUMNS + CRASH_COLUMNS,
    "crash-K2": CHECK_COLUMNS + CRASH_COLUMNS,
    "crash-K3": CHECK_COLUMNS + CRASH_COLUMNS,
    "verify-fault": CHECK_COLUMNS + FAULT_COLUMNS,
    "live-check": CHECK_COLUMNS + LIVE_COLUMNS[:3],
    "store-outage": CHECK_COLUMNS,
    "recreated-topic": CHECK_COLUMNS,
}


def forbidden(system: str, profile: str, cell: str) -> str | None:
    if system == "vtop" and profile == "verify-off" and (cell in CRASH_CELLS or cell in FAULT_CELLS):
        return ("VTOP's verify-off profile is a deliberate weakening and is never run in a crash or fault cell; "
                "it exists only to isolate the cost of verification in drain and live")
    return None


def check_row(row: dict[str, str]) -> list[str]:
    if row["status"] != "ok":
        return []
    problems = []
    missing = [column for column in REQUIRED.get(row["cell"], ()) if row.get(column, "") == ""]
    if missing:
        problems.append(f"an ok {row['cell']} row lacks {', '.join(missing)}")
    if row["cell"] == "smoke" and not missing:
        bad = {c: row[c] for c in ("gaps", "duplicates", "torn_objects", "unexpected", "unnamed_only",
                                     "altered_lines")
               if row.get(c, "") not in ("", "0", "0.0")}
        if bad:
            problems.append(f"a smoke row with {bad} is not ok: a smoke that does not read back every record "
                            "byte-exact refuses the tool")
    if row["cell"] in LIVE_CELLS and row.get("sustained") not in ("true", "false"):
        problems.append(f"sustained is {row.get('sustained')!r}, not true or false")
    if row["cell"] in CRASH_CELLS and not missing and int(float(row["kills"])) < 1:
        problems.append("a crash row with no kill")
    if row["cell"] in CRASH_CELLS and not missing and row.get("kills_planned") and \
            int(float(row["kills"])) > int(float(row["kills_planned"])):
        problems.append(f"a crash row with {row['kills']} kills of {row['kills_planned']} planned")
    return problems


def unusable(row: dict[str, str]) -> str | None:
    """Why an ok row cannot be scored. A crash run whose later triggers never fired was killed fewer times than planned,
    and is not comparable with one that took every kill (the spool kind has the same rule).

    A VTOP `verify-fault` row in which VTOP read back none of the objects the
    tap selected never showed VTOP's verification a corrupted read-back (its `strong` profile verifies with the
    store's checksum over HEAD, and the tap corrupts only GET bodies; or nothing was selected), so its "committed
    past" count is of objects that were never corrupt in anything VTOP saw: an untested condition, not a
    verification result (docs/benchmarks/aws-v0.11.1.md). A run recorded since `faults.not_applicable` refuses a
    VTOP row with no GET; this keeps a run recorded before that from ranking one. The counts stay in the CSV."""
    if row["cell"] in CRASH_CELLS and row.get("kills") and row.get("kills_planned"):
        if int(float(row["kills"])) < int(float(row["kills_planned"])):
            return f"incomplete kill schedule: {int(float(row['kills']))} of {int(float(row['kills_planned']))} kills"
    if row["cell"] != "verify-fault" or row.get("system") != "vtop":
        return None
    read_back = row.get("corrupted_read_back", "")
    if read_back != "" and int(float(read_back)) == 0:
        return "not exercised"
    return None


KIND = schema.Kind(
    name="archive",
    family="archive",
    use_cases=("a", "d", "e"),
    variant_columns=("record_size",),
    metric_columns=METRIC_COLUMNS,
    added_columns=ADDED_COLUMNS,
    cells=CELLS,
    profiles=PROFILES,
    forbidden=forbidden,
    check_row=check_row,
    unusable=unusable,
    controls=tuple(CONTROLS),
)
