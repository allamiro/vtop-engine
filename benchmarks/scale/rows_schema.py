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
its kind, and an `ok` point whose own figures say that it was not. `contradictions` holds those rules and is the one
place for them: rows.py asks it before it writes an outcome, so nothing that fails a point there can be edited to `ok`.
"""

from __future__ import annotations

import csv
import json
import math
import os
import re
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
PROFILES = os.path.join(os.path.dirname(os.path.realpath(__file__)), "rows.json")

# The engine's own `batching.max_records`: a row measured with another value says so.
DEFAULT_BATCH_RECORDS = 10_000
# An engine is behind when the records it has not committed are worth more than this beside its batch age.
LAG_SLACK_SECONDS = 60
# The least part of a planned rate that was offered, and of a planned load that took its time.
LEAST_RATE = 0.95
# A process on one CPU cannot use more CPU time than wall time. Its CPU time runs on to its exit and the wall time only
# to the last commit, hence the seconds.
CPU_OF_WALL, CPU_SLACK_SECONDS = 1.05, 2.0
LEAST_SAMPLES = 6

# The parameters a point of each kind has beside kind, variant, scale and rep.
PARAMETERS = {
    "per-core": ("bytes_per_source", "record_bytes", "batch_records", "timeout_seconds"),
    "partitions": (
        "rate",
        "record_bytes",
        "batch_records",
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
    "per-core": (*_ENGINE, "records", "archived_records", "source_bytes", "stored_bytes", "batches", "ran_on_cpu"),
    "partitions": (
        *_ENGINE,
        "records",
        "archived_records",
        "offered_rate",
        "steady_rss_bytes",
        "steady_rss_max_bytes",
        "drift_percent",
        "samples",
        "lag_seconds",
        "batches",
    ),
    "growth": ("audited_units",),
    "ledger": tuple(
        f"{command}_{name}"
        for command in ("status", "list_batches", "audit_coverage")
        for name in ("wall_seconds", "peak_rss_bytes", "cpu_seconds", "rows")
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


def least_samples(window_seconds: int) -> int:
    """Memory is read once a second: a window with fewer readings than this was mostly not looked at."""
    return max(LEAST_SAMPLES, math.ceil(window_seconds / 2))


def _above_zero(whole: dict[str, float], names: tuple[str, ...]) -> list[str]:
    return [f"{name} is not above 0" for name in names if whole[name] <= 0]


def _per_core(point: dict[str, Any], whole: dict[str, float]) -> list[str]:
    each = point["bytes_per_source"] // point["record_bytes"]
    whole_file = point["variant"] == "whole-file"
    records = point["scale"] * (1 if whole_file else each)
    batches = point["scale"] * (1 if whole_file else math.ceil(each / point["batch_records"]))
    size = point["scale"] * each * point["record_bytes"]
    out = _above_zero(whole, ("stored_bytes",))
    if whole["records"] != records or whole["source_bytes"] != size:
        out.append(
            f"{whole['records']:.0f} records of {whole['source_bytes']:.0f} bytes, but the plan has {records} of {size}"
        )
    if whole["batches"] < batches:
        out.append(f"{whole['batches']:.0f} batches, fewer than the {batches} that the records need")
    used = whole["user_cpu_seconds"] + whole["sys_cpu_seconds"]
    if used > CPU_OF_WALL * whole["wall_seconds"] + CPU_SLACK_SECONDS:
        out.append(f"{used:.1f} s of CPU time in {whole['wall_seconds']:.1f} s: more than one CPU")
    return out


def _partitions(point: dict[str, Any], whole: dict[str, float]) -> list[str]:
    out = []
    if whole["offered_rate"] < LEAST_RATE * point["rate"]:
        out.append(f"the producer offered {whole['offered_rate']:,.0f} records/s, not {point['rate']:,}")
    if whole["lag_seconds"] > point["batch_age_seconds"] + LAG_SLACK_SECONDS:
        out.append(
            f"the engine was behind: {whole['lag_seconds']:.0f} s of records were not committed at the end of the "
            f"window, with batches sealed after {point['batch_age_seconds']} s"
        )
    if whole["samples"] < least_samples(point["window_seconds"]):
        out.append(f"only {whole['samples']:.0f} memory samples in a window of {point['window_seconds']} s")
    if whole["drift_percent"] > point["drift_limit_percent"]:
        out.append(
            f"memory still grew by {whole['drift_percent']:.1f} % over the window, more than "
            f"{point['drift_limit_percent']} %: not a steady state"
        )
    out += _above_zero(whole, ("steady_rss_bytes",))
    if whole["steady_rss_bytes"] > whole["steady_rss_max_bytes"]:
        out.append("the median of the memory samples is above the largest")
    least = LEAST_RATE * point["rate"] * (point["warm_seconds"] + point["window_seconds"])
    if whole["records"] < least:
        out.append(f"{whole['records']:.0f} records, fewer than the {least:.0f} of the planned rate")
    if whole["batches"] < point["scale"]:
        out.append(f"{whole['batches']:.0f} batches for {point['scale']} partitions")
    return out


def _growth(point: dict[str, Any], values: dict[int, dict[str, float]]) -> list[str]:
    out = []
    if values[0]["audited_units"] != point["scale"]:
        out.append(f"the audit found {values[0]['audited_units']:.0f} source units, not {point['scale']}")
    pruned, deleted = point["variant"].endswith("pruned"), 0.0
    for step in range(1, point["rounds"] + 1):
        got = values[step]
        deleted += got["deleted"]
        planned = step * point["scale"] * point["batches_per_round"]
        if got["archived_batches"] < planned:
            out.append(f"{got['archived_batches']:.0f} batches after round {step}, planned were {planned}")
        if pruned and got["deleted"] < 1:
            out.append(f"the prune of round {step} deleted nothing")
        if not pruned and got["deleted"]:
            out.append(f"round {step} deleted rows without a prune")
        if got["ledger_rows"] != got["archived_batches"] - deleted:
            out.append(f"{got['ledger_rows']:.0f} rows after round {step}: not the batches less the deleted rows")
        out += [f"{name} of round {step} is not above 0" for name in ("db_bytes",) if got[name] <= 0]
        if pruned and got["digest_bytes"] <= 0:
            out.append(f"round {step} deleted rows and left no digest")
    return out


def _ledger(point: dict[str, Any], whole: dict[str, float]) -> list[str]:
    out = []
    for command in LEDGER_COMMANDS:
        name = command.replace("-", "_")
        if whole[f"{name}_rows"] != point["scale"]:
            out.append(f"vtopctl {command} saw {whole[f'{name}_rows']:,.0f} of {point['scale']:,} rows")
        out += _above_zero(whole, tuple(f"{name}_{what}" for what in ("wall_seconds", "peak_rss_bytes", "cpu_seconds")))
    if whole["db_bytes"] < 100 * point["scale"]:
        out.append(f"a ledger of {whole['db_bytes']:.0f} bytes does not hold {point['scale']} rows")
    return out


def _cluster(point: dict[str, Any], whole: dict[str, float]) -> list[str]:
    records = point["scale"] * point["records"]
    value, each = records * point["record_bytes"], point["records"] * point["record_bytes"]
    out = []
    if whole["value_bytes"] != value:
        out.append("the bytes written are not the ranges times the records")
    if whole["verified_records"] != records:
        out.append(f"{whole['verified_records']:.0f} of {records} records read back")
    if whole["least_replica_bytes"] < each:
        out.append(f"a replica holds {whole['least_replica_bytes']:.0f} bytes, less than was written to its range")
    for name, copies in (
        ("data_disk_bytes", REPLICAS),
        ("load_data_written_bytes", REPLICAS),
        ("load_data_sent_bytes", REPLICAS - 1),
    ):
        if whole[name] < copies * value:
            out.append(f"{name} is {whole[name]:.0f}, less than {copies} copies of the {value} bytes of value")
    for name, least in (
        ("idle_seconds", point["idle_seconds"]),
        ("load_seconds", LEAST_RATE * point["records"] / point["rate"]),
    ):
        if whole[name] < least:
            out.append(f"{name} is {whole[name]:.1f}, less than the planned {least:.1f}")
    names = ("idle_data_sent_bytes", "idle_meta_sent_bytes", "load_meta_sent_bytes", "meta_disk_bytes")
    return out + _above_zero(whole, names)


def contradictions(point: dict[str, Any], values: dict[int, dict[str, float]]) -> list[str]:
    """Why a point's own figures say it is not `ok`. rows.py asks before it writes the outcome, the loader again."""
    kind = point["kind"]
    whole = values.get(0, {})
    absent = [name for name in REQUIRED[kind] if name not in whole]
    for step in range(1, point.get("rounds", 0) + 1):
        absent += [f"{name} of round {step}" for name in REQUIRED_EACH_ROUND[kind] if name not in values.get(step, {})]
    if absent:
        return [f"no {', '.join(absent)}"]
    negative = [name for step in values.values() for name, value in step.items() if value < 0]
    out = [f"{name} is below 0" for name in negative if name not in ("drift_percent", "lag_seconds")]
    if kind == "growth":
        return out + _growth(point, values)
    judge = {"per-core": _per_core, "partitions": _partitions, "ledger": _ledger, "cluster": _cluster}[kind]
    out += judge(point, whole)
    if "archived_records" in whole:
        if whole["archived_records"] != whole["records"] or whole["records"] < 1:
            out.append(f"{whole['archived_records']:.0f} records in the ledger, {whole['records']:.0f} in the source")
        out += _above_zero(whole, ("wall_seconds", "peak_rss_bytes"))
        if whole["user_cpu_seconds"] + whole["sys_cpu_seconds"] <= 0:
            out.append("no CPU time was measured")
    return out


# ------------------------------------------------------------------ the profiles


def expand(spec: dict[str, Any]) -> list[tuple[dict[str, Any], str]]:
    """A profile's points, each with the reason it must fail for ("" for a point that must pass). The variants of a
    repetition run in turn, and each repetition starts with the next one, so that no variant always has the machine
    first."""
    points = []
    for cell in spec["cells"]:
        about = ("variants", "scales", "reps", "fails_with", "_comment")
        fixed = {key: value for key, value in cell.items() if key not in about}
        variants = cell["variants"]
        for rep in range(1, cell.get("reps", 1) + 1):
            turned = [variants[(index + rep - 1) % len(variants)] for index in range(len(variants))]
            points += [
                ({"variant": variant, "scale": scale, "rep": rep, **fixed}, cell.get("fails_with", ""))
                for variant in turned
                for scale in cell["scales"]
            ]
    return points


def load_profile(name: str, path: str | None = None) -> dict[str, Any]:
    """{"profile", "for_the_page", "points", "fails_with"} of a profile in rows.json; RowsRefused when it has none."""
    with open(path or PROFILES, encoding="utf-8") as handle:
        profiles = json.load(handle)["profiles"]
    if name not in profiles:
        raise RowsRefused(f"no profile {name!r}; rows.json has {', '.join(sorted(profiles))}")
    expanded = expand(profiles[name])
    points = [point for point, _ in expanded]
    problems = [why for point in points for why in point_problems(point)]
    if problems or not points:
        raise RowsRefused(f"profile {name!r}: {'; '.join(problems) or 'no point'}")
    return {
        "profile": name,
        "for_the_page": profiles[name]["for_the_page"],
        "points": points,
        "fails_with": [reason for _, reason in expanded],
    }


def version_of(identity: Any) -> str:
    """The version in what a binary's --version printed: `vtopctl 1.2.3` and `vtop-node 1.2.3` are one build's."""
    words = str((identity or {}).get("version", "")).split()
    return words[-1] if words else ""


def not_its_profile(run: dict[str, Any], path: str | None = None) -> str:
    """Why a run is not of the profile that it names, as rows.json has it now, or ""."""
    env = run["environment"]
    try:
        profile = load_profile(env["profile"], path)
    except RowsRefused as exc:
        return str(exc)
    if env["points"] != profile["points"]:
        return f"its points are not those of profile {env['profile']} in rows.json"
    if env["for_the_page"] is not profile["for_the_page"]:
        return f"its `for_the_page` is not that of profile {env['profile']} in rows.json"
    return ""


def not_as_planted(run: dict[str, Any], path: str | None = None) -> list[str]:
    """The points of a planted profile that did not fail, or failed for another reason than the one planted."""
    try:
        reasons = load_profile(run["environment"]["profile"], path)["fails_with"]
    except RowsRefused:
        return []  # a run of another plan: `not_its_profile` says so where that matters
    if not any(reasons):
        return []
    wrong = not_its_profile(run, path)
    if wrong:
        return [wrong]
    return [
        f"point {point['point']} is {point['outcome']} ({point['detail']}), and has to fail with {reason!r}"
        for point, reason in zip(run["points"], reasons)
        if reason and (point["outcome"] != "failed" or not re.search(reason, point["detail"]))
    ]


# ------------------------------------------------------------------ the loader


def ran_elsewhere(values: dict[int, dict[str, float]], conditions: Any) -> list[str]:
    """Why a per-core point was not on the CPU that the run says it chose."""
    cpu = conditions.get("engine_cpu") if isinstance(conditions, dict) else None
    if isinstance(cpu, bool) or not isinstance(cpu, int) or cpu not in (conditions.get("engine_cpu_siblings") or []):
        return [f"{ENVIRONMENT} names no CPU of the engine ({cpu!r})"]
    seen = values.get(0, {}).get("ran_on_cpu")
    return [] if seen == cpu else [f"the engine was seen on CPU {seen}, not on CPU {cpu}"]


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
            wrong = contradictions(plan, got)
            if plan["kind"] == "per-core":
                wrong += ran_elsewhere(got, env["conditions"])
            if row["exit_code"] != "0":
                wrong.append(f"its exit code is {row['exit_code']!r}")
            problems += [f"point {index} reads ok, but: {why}" for why in wrong]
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
