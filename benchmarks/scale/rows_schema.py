"""What a run of the sizing rows holds, and the one loader that rows.py and the page generator both use (#736).

    rows/<run-id>/environment.json   the host, the binary, the planned points, each point's engine config, `complete`
    rows/<run-id>/points.csv         one row per planned point: its kind, variant, scale, outcome and why
    rows/<run-id>/values.csv         what a point measured, one figure a row; `step` counts a point's rounds from 1

Five kinds of point, one for each quantity that run.py's file and volume points do not measure:

    per-core     records archived by one engine on one logical CPU; variant: the source; scale: sources
    partitions   an engine's resident memory while it reads `scale` Kafka partitions at a fixed total rate
    growth       the ledger after each of `rounds` rounds of appending, with and without `vtopctl prune-ledger`
    ledger       status, list-batches and audit-coverage on a ledger of `scale` rows that the harness filled
    cluster      disk and network of `scale` replicated ranges with their metadata group, idle and under load

`load_rows` refuses (RowsRefused, with every problem listed) a directory that is not a complete run: a missing file,
another header, a value that is not a number, a planned point without its row, an `ok` point without every figure of
its kind, and an `ok` point whose own figures say that it was not: fewer records than it was given, a round of
pruning that deleted nothing, a follower that holds less than was written.
"""

from __future__ import annotations

import csv
import json
import math
import os
from typing import Any

SCHEMA_VERSION = 1
KIND = "sizing-rows"

ENVIRONMENT = "environment.json"
POINTS = "points.csv"
VALUES = "values.csv"
RUN_FILES = (ENVIRONMENT, POINTS, VALUES)

SOURCES = ("file", "whole-file", "syslog-spool", "kafka")
GROWTH_VARIANTS = tuple(f"{source}, {prune}" for source in ("file", "syslog-spool") for prune in ("pruned", "kept"))
LEDGER_COMMANDS = ("status", "list-batches", "audit-coverage")
REPLICAS = 3
VOTERS = 3

# The parameters a point of each kind has beside kind, variant, scale and rep.
PARAMETERS = {
    "per-core": ("bytes_per_source", "record_bytes", "batch_records", "timeout_seconds"),
    "partitions": (
        "rate",
        "record_bytes",
        "batch_age_seconds",
        "warm_seconds",
        "window_seconds",
        "drift_limit_percent",
        "timeout_seconds",
    ),
    "growth": (
        "rounds",
        "batches_per_round",
        "records_per_batch",
        "record_bytes",
        "older_than_days",
        "timeout_seconds",
    ),
    "ledger": ("timeout_seconds",),
    "cluster": ("idle_seconds", "records", "rate", "record_bytes", "node_memory", "timeout_seconds"),
}
VARIANTS = {
    "per-core": SOURCES,
    "partitions": ("kafka",),
    "growth": GROWTH_VARIANTS,
    "ledger": ("copied rows",),
    "cluster": ("replicated",),
}
KINDS = tuple(PARAMETERS)

# What an `ok` point has: figures of the whole point (step 0), and of each round.
_ENGINE = ("wall_seconds", "user_cpu_seconds", "sys_cpu_seconds", "peak_rss_bytes")
REQUIRED = {
    "per-core": (*_ENGINE, "records", "archived_records", "source_bytes", "stored_bytes", "batches"),
    "partitions": (
        *_ENGINE,
        "records",
        "archived_records",
        "offered_rate",
        "steady_rss_bytes",
        "steady_rss_max_bytes",
        "drift_percent",
        "lag_seconds",
        "batches",
    ),
    "growth": ("audited_units",),
    "ledger": tuple(
        f"{command}_{name}"
        for command in ("status", "list_batches", "audit_coverage")
        for name in ("wall_seconds", "peak_rss_bytes", "cpu_seconds")
    )
    + ("db_bytes",),
    "cluster": tuple(
        f"{phase}_{name}"
        for phase in ("idle", "load")
        for name in ("seconds", "meta_sent_bytes", "data_sent_bytes", "meta_written_bytes", "data_written_bytes")
    )
    + ("value_bytes", "least_replica_bytes", "data_disk_bytes", "meta_disk_bytes", "verified_records"),
}
_ROUND = ("archived_batches", "ledger_rows", "db_bytes", "wal_bytes", "deleted", "digest_bytes")
REQUIRED_EACH_ROUND = {"growth": _ROUND}

POINT_COLUMNS = ("point", "kind", "variant", "scale", "rep", "outcome", "exit_code", "detail")
VALUE_COLUMNS = ("point", "step", "name", "value")
OUTCOMES = ("ok", "failed")
ENVIRONMENT_KEYS = (
    "schema_version",
    "kind",
    "run_id",
    "profile",
    "for_the_page",
    "points",
    "complete",
    "started_utc",
    "finished_utc",
    "host",
    "vtopctl",
    "configs",
    "conditions",
)


class RowsRefused(Exception):
    """The directory is not a complete, valid run of the sizing rows; the message lists every reason."""


def point_problems(point: Any) -> list[str]:
    """Why a planned point cannot be measured."""
    if not isinstance(point, dict) or point.get("kind") not in KINDS:
        return [f"{point!r} is not a point of one of {KINDS}"]
    kind = point["kind"]
    out = []
    wanted = {"kind", "variant", "scale", "rep", *PARAMETERS[kind]}
    if set(point) != wanted:
        out.append(
            f"a {kind} point has {sorted(wanted)}; missing {sorted(wanted - set(point))}, unknown "
            f"{sorted(set(point) - wanted)}"
        )
        return out
    if point["variant"] not in VARIANTS[kind]:
        out.append(f"{kind} variant {point['variant']!r} is not one of {VARIANTS[kind]}")
    for name in ("scale", "rep", *PARAMETERS[kind]):
        value = point[name]
        least = 0 if name in ("older_than_days", "warm_seconds") else 1
        if name == "node_memory":
            if not isinstance(value, str) or not value[:-1].isdigit() or value[-1] not in "mg":
                out.append(f"node_memory {value!r} is not a number of m or g")
        elif isinstance(value, bool) or not isinstance(value, int) or value < least:
            out.append(f"{kind} {name} {value!r} is not a whole number of at least {least}")
    return out


def contradictions(point: dict[str, Any], values: dict[int, dict[str, float]]) -> list[str]:
    """Why a point's own figures say it is not `ok`. rows.py asks before it writes the outcome, the loader again."""
    kind = point["kind"]
    whole = values.get(0, {})
    absent = [name for name in REQUIRED[kind] if name not in whole]
    rounds = range(1, point.get("rounds", 0) + 1)
    for step in rounds:
        absent += [f"{name} of round {step}" for name in REQUIRED_EACH_ROUND[kind] if name not in values.get(step, {})]
    if absent:
        return [f"no {', '.join(absent)}"]
    out = []
    if "archived_records" in whole:
        if whole["archived_records"] != whole["records"] or whole["records"] < 1:
            out.append(f"{whole['archived_records']:.0f} records in the ledger, {whole['records']:.0f} in the source")
        if whole["wall_seconds"] <= 0:
            out.append("no time was measured")
    if kind == "partitions" and whole["drift_percent"] > point["drift_limit_percent"]:
        out.append(
            f"memory still grew by {whole['drift_percent']:.1f} % over the window, more than "
            f"{point['drift_limit_percent']} %: not a steady state"
        )
    if kind == "growth":
        if whole["audited_units"] != point["scale"]:
            out.append(f"the audit found {whole['audited_units']:.0f} source units, not {point['scale']}")
        for step in rounds:
            got = values[step]
            if got["archived_batches"] < 1:
                out.append(f"round {step} archived nothing")
            if point["variant"].endswith("pruned") and got["deleted"] < 1:
                out.append(f"the prune of round {step} deleted nothing")
            if point["variant"].endswith("kept") and got["deleted"]:
                out.append(f"round {step} deleted rows without a prune")
    if kind == "ledger" and whole["db_bytes"] < point["scale"]:
        out.append(f"a ledger of {whole['db_bytes']:.0f} bytes does not hold {point['scale']} rows")
    if kind == "cluster":
        if whole["value_bytes"] != point["scale"] * point["records"] * point["record_bytes"]:
            out.append("the bytes written are not the ranges times the records")
        if whole["verified_records"] != point["scale"] * point["records"]:
            out.append(f"{whole['verified_records']:.0f} of {point['scale'] * point['records']} records read back")
        if whole["least_replica_bytes"] < point["records"] * point["record_bytes"]:
            out.append(f"a replica holds {whole['least_replica_bytes']:.0f} bytes, less than was written to its range")
        for name in ("idle_seconds", "load_seconds", "idle_data_sent_bytes", "load_data_sent_bytes"):
            if whole[name] <= 0:
                out.append(f"{name} is not above 0")
    return out


def _read(path: str, columns: tuple[str, ...], problems: list[str]) -> list[dict[str, str]]:
    name = os.path.basename(path)
    try:
        with open(path, newline="", encoding="utf-8") as handle:
            reader = csv.DictReader(handle, strict=True)
            if tuple(reader.fieldnames or ()) != columns:
                problems.append(f"{name}: the header is {reader.fieldnames}, not {list(columns)}")
                return []
            rows = list(reader)
    except (OSError, ValueError, csv.Error) as exc:
        problems.append(f"{name}: cannot be read ({exc})")
        return []
    for index, row in enumerate(rows):
        if None in row or None in row.values():
            problems.append(f"{name} row {index + 2}: not {len(columns)} fields")
    return [row for row in rows if None not in row and None not in row.values()]


def load_rows(run_dir: str) -> dict[str, Any]:
    """{"environment", "points", "dir", "run_id"}; each point is its plan, its row, and `values` by step and name."""
    missing = [name for name in RUN_FILES if not os.path.isfile(os.path.join(run_dir, name))]
    if missing:
        raise RowsRefused(f"{run_dir}: not a run of the sizing rows: missing {', '.join(missing)}")
    try:
        with open(os.path.join(run_dir, ENVIRONMENT), encoding="utf-8") as handle:
            env = json.load(handle)
    except (OSError, ValueError) as exc:
        raise RowsRefused(f"{run_dir}: {ENVIRONMENT} does not parse ({exc})") from exc
    if not isinstance(env, dict):
        raise RowsRefused(f"{run_dir}: {ENVIRONMENT} is not an object")
    problems: list[str] = []
    absent = [key for key in ENVIRONMENT_KEYS if key not in env]
    if absent:
        problems.append(f"{ENVIRONMENT}: no {', '.join(absent)}")
    if env.get("schema_version") != SCHEMA_VERSION or env.get("kind") != KIND:
        problems.append(f"{ENVIRONMENT}: not {KIND} of schema {SCHEMA_VERSION}")
    if env.get("complete") is not True:
        problems.append(f"{ENVIRONMENT}: the run stopped before every planned point was measured")
    if env.get("run_id") != os.path.basename(os.path.normpath(run_dir)):
        problems.append(f"{ENVIRONMENT}: run_id {env.get('run_id')!r} is not the directory's name")
    planned = env.get("points")
    if not isinstance(planned, list) or not planned:
        problems.append(f"{ENVIRONMENT}: `points` names no planned point")
        planned = []
    for index, plan in enumerate(planned):
        problems += [f"{ENVIRONMENT}: point {index}: {why}" for why in point_problems(plan)]

    rows = _read(os.path.join(run_dir, POINTS), POINT_COLUMNS, problems)
    figures = _read(os.path.join(run_dir, VALUES), VALUE_COLUMNS, problems)
    if problems:
        raise RowsRefused(f"{run_dir}: " + "; ".join(problems))

    values: dict[int, dict[int, dict[str, float]]] = {}
    for index, row in enumerate(figures):
        try:
            point, step, value = int(row["point"]), int(row["step"]), float(row["value"])
            if not math.isfinite(value) or not 0 <= point < len(planned):
                raise ValueError(row["value"])
        except ValueError:
            problems.append(f"{VALUES} row {index + 2}: {row} is not a figure of a planned point")
            continue
        if row["name"] in values.setdefault(point, {}).setdefault(step, {}):
            problems.append(f"{VALUES} row {index + 2}: {row['name']} of point {point} appears twice")
        values[point][step][row["name"]] = value

    numbers = [row["point"] for row in rows]
    if numbers != [str(index) for index in range(len(planned))]:
        problems.append(f"{POINTS}: rows for points {numbers}, planned were 0 to {len(planned) - 1}")
        raise RowsRefused(f"{run_dir}: " + "; ".join(problems))
    points = []
    for index, (plan, row) in enumerate(zip(planned, rows)):
        named = [str(plan[key]) for key in ("kind", "variant", "scale", "rep")]
        if [row[key] for key in ("kind", "variant", "scale", "rep")] != named:
            problems.append(f"{POINTS}: point {index} is {row}, but the plan says {plan}")
        if row["outcome"] not in OUTCOMES:
            problems.append(f"{POINTS}: point {index} outcome {row['outcome']!r} is not one of {OUTCOMES}")
        if row["outcome"] == "failed" and not row["detail"]:
            problems.append(f"{POINTS}: point {index} failed without a reason")
        got = values.get(index, {})
        if row["outcome"] == "ok":
            problems += [f"point {index} reads ok, but: {why}" for why in contradictions(plan, got)]
        points.append(
            {
                **plan,
                "point": index,
                "outcome": row["outcome"],
                "exit_code": row["exit_code"],
                "detail": row["detail"],
                "values": got,
            }
        )
    if problems:
        raise RowsRefused(f"{run_dir}: " + "; ".join(problems))
    return {"dir": run_dir, "run_id": env["run_id"], "environment": env, "points": points}
