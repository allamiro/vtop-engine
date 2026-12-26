"""What a scale run directory holds, and the one loader both the harness and the page generator use (#736).

    results/<run-id>/environment.json   the host, the binary, the profile, the engine config, `complete`
    results/<run-id>/points.csv         one row per point: the file count and size, the ledger and store sizes
    results/<run-id>/steps.csv          one row per point and measured step: wall time, peak RSS, CPU, outcome

`load_run` refuses (RunRefused, with every problem listed) a directory that is not a complete run: a missing
file, a file that is not UTF-8 text or not CSV, a header that is not this schema's, a row with more or fewer
fields than the header, a value that does not parse, an `ok` step that did not exit 0, a planned point or step
with no row.
`run.py --check` and `report.py` call it, so a run the harness wrote and the page the generator draws from it
cannot disagree about what a row means.
"""

from __future__ import annotations

import csv
import json
import math
import os
from typing import Any

SCHEMA_VERSION = 1

ENVIRONMENT = "environment.json"
POINTS = "points.csv"
STEPS = "steps.csv"
RUN_FILES = (ENVIRONMENT, POINTS, STEPS)

# Every line of a source file is this long, newline included, so a file's size fixes its line count.
LINE_BYTES = 128
MAX_FILES = 1_000_000
MAX_FILE_BYTES = 4 * 1024**3

# The measured steps of one point, in the order they run. Each runs the released or built `vtopctl`.
STEPS_ORDER = (
    "discover",  # `vtopctl discover`: engine start and one glob of every source file
    "archive",  # `vtopctl run` from start until the ledger shows every file committed to its end
    "idle_pass",  # `vtopctl process-once --source file` once everything is committed: recovery and one pass
    "audit_coverage",  # `vtopctl audit-coverage`: the ledger alone
    "audit_coverage_storage",  # `vtopctl audit-coverage --check-storage`: one HEAD per object and manifest
    "scrub",  # `vtopctl scrub`: every committed object and manifest read back and verified
)
OUTCOMES = ("ok", "failed", "skipped")
POINT_OUTCOMES = ("ok", "failed")

POINT_COLUMNS = (
    "point",
    "files",
    "file_bytes",
    "total_bytes",
    "files_per_dir",
    "outcome",
    "seed_seconds",
    "ledger_rows",
    "committed_rows",
    "state_db_bytes",
    "state_wal_bytes",
    "store_files",
    "store_bytes",
    "detail",
)
STEP_COLUMNS = (
    "point",
    "files",
    "file_bytes",
    "step",
    "outcome",
    "wall_seconds",
    "peak_rss_bytes",
    "floor_rss_bytes",
    "user_cpu_seconds",
    "sys_cpu_seconds",
    "exit_code",
    "timeout_seconds",
    "detail",
)
# A run from before `floor_rss_bytes` was recorded.
OLDER_STEP_COLUMNS = tuple(name for name in STEP_COLUMNS if name != "floor_rss_bytes")

# floor_rss_bytes is the least a step's peak_rss_bytes can read: the peak of the process that forked it (spawn.py).
# In an older run that was the harness, at 27 to 34 MB. With a localfs store it grew at the end of each archive, when
# it listed the store: to 65 MB at 100,000 files (SQLite; PostgreSQL 62) and 135 MB at 300,000 (PostgreSQL). Runs
# https://github.com/allamiro/vtop-engine/actions/runs/51165160754 and 51149321190; S3, no such growth: 51149093974.
# With these two and own_peak()'s tenth, a figure at any of those is given as "at most".
OLDER_FLOOR_BYTES = 32 * 1024**2
OLDER_FLOOR_BYTES_A_LOCALFS_FILE = 400

_POINT_INTS = ("point", "files", "file_bytes", "total_bytes", "files_per_dir")
_POINT_FLOATS = ("seed_seconds",)
# Measured after the archive; empty when the archive failed before anything could be counted.
_POINT_OPTIONAL_INTS = (
    "ledger_rows",
    "committed_rows",
    "state_db_bytes",
    "state_wal_bytes",
    "store_files",
    "store_bytes",
)
_STEP_FLOATS = ("timeout_seconds",)
_STEP_OPTIONAL_FLOATS = ("wall_seconds", "user_cpu_seconds", "sys_cpu_seconds")
_STEP_OPTIONAL_INTS = ("peak_rss_bytes", "floor_rss_bytes", "exit_code")

ENVIRONMENT_KEYS = (
    "schema_version",
    "run_id",
    "profile",
    "points",
    "complete",
    "started_utc",
    "finished_utc",
    "host",
    "vtopctl",
    "engine_config",
    "conditions",
)


# Optional: a run from before each existed has none of them, and means a SQLite ledger and a localfs store.
#   ledger, store              {"kind": ..., "version", "settings", "loopback", "note"} (backends.describe)
#   vtopctl.released, .source  whether the binary is a published release's, and which file, image or commit
#   host.shared                how the host is shared with others: no throughput is stated for such a run
#   host.memory_limit_bytes    the cgroup limit the run was under
#   conditions.low_open_files  the run was measured on purpose under a limit on open files the engine can reach
LEDGER_KINDS = ("sqlite", "postgres")
STORE_KINDS = ("localfs", "s3")


def ledger_kind(env: dict[str, Any]) -> str:
    return (env.get("ledger") or {}).get("kind", "sqlite")


def store_kind(env: dict[str, Any]) -> str:
    return (env.get("store") or {}).get("kind", "localfs")


def floor_rss(step: dict[str, Any], env: dict[str, Any]) -> int:
    """The least the step's peak RSS could read, as recorded, or as assumed for an older run."""
    if step["floor_rss_bytes"]:
        return step["floor_rss_bytes"]
    if store_kind(env) != "localfs":
        return OLDER_FLOOR_BYTES
    # The points whose store the harness had listed by then: this one's after its archive.
    listed = step["point"] + (STEPS_ORDER.index(step["step"]) > STEPS_ORDER.index("archive"))
    files = max((point["files"] for point in env["points"][:listed]), default=0)
    return OLDER_FLOOR_BYTES + OLDER_FLOOR_BYTES_A_LOCALFS_FILE * files


def own_peak(step: dict[str, Any], env: dict[str, Any]) -> bool:
    """Whether the step's peak RSS is clearly the command's own: over the floor by a tenth."""
    return step["peak_rss_bytes"] > 1.1 * floor_rss(step, env)


class RunRefused(Exception):
    """The directory is not a complete, schema-valid scale run; the message lists every reason."""


def _int(value: str) -> int:
    return int(value)


def _seconds(value: str) -> float:
    # float() also takes "nan", "inf" and "-1", none of which the harness writes for a time or a limit.
    out = float(value)
    if not math.isfinite(out) or out < 0:
        raise ValueError(value)
    return out


def _parse(
    row: dict[str, Any],
    ints: tuple[str, ...],
    optional_ints: tuple[str, ...],
    optional_floats: tuple[str, ...],
    where: str,
    problems: list[str],
    floats: tuple[str, ...] = (),
) -> dict[str, Any]:
    # csv.DictReader fills a short row's missing fields with None and files a long row's extra fields under
    # the key None: either is a damaged row (a truncated last line, a stray delimiter), named as such rather
    # than left to fail as a TypeError in the conversions below.
    if None in row:
        problems.append(f"{where}: more fields than the header")
    short = [key for key, value in row.items() if key is not None and value is None]
    if short:
        problems.append(f"{where}: fewer fields than the header (no {', '.join(short)})")
    out: dict[str, Any] = {key: value for key, value in row.items() if key is not None}
    for key in ints:
        try:
            out[key] = _int(row[key])
        except (TypeError, ValueError):
            problems.append(f"{where}: {key}={row.get(key)!r} is not an integer")
    for key in floats:
        try:
            out[key] = _seconds(row[key])
        except (TypeError, ValueError):
            problems.append(f"{where}: {key}={row.get(key)!r} is not a finite, non-negative number")
    for key in optional_ints:
        if row.get(key, "") in ("", None):
            out[key] = None
            continue
        try:
            out[key] = _int(row[key])
        except (TypeError, ValueError):
            problems.append(f"{where}: {key}={row[key]!r} is not an integer")
    for key in optional_floats:
        if row.get(key, "") in ("", None):
            out[key] = None
            continue
        try:
            out[key] = _seconds(row[key])
        except (TypeError, ValueError):
            problems.append(f"{where}: {key}={row[key]!r} is not a finite, non-negative number")
    return out


def _read_csv(
    path: str, columns: tuple[str, ...], problems: list[str], older: tuple[str, ...] = ()
) -> list[dict[str, str]]:
    name = os.path.basename(path)
    try:
        with open(path, newline="", encoding="utf-8") as handle:
            # strict: a broken quote (an unterminated last field, text after a closing quote) is a csv.Error
            # rather than a field that silently swallows the rest of the file.
            reader = csv.DictReader(handle, strict=True)
            header = tuple(reader.fieldnames or ())
            if header not in (columns, older or columns):
                problems.append(f"{name}: the header is {list(header)}, not this schema's {list(columns)}")
                return []
            rows = list(reader)
        # Python 3.11 and later read a NUL byte into the field instead of raising; the harness never writes one.
        for i, row in enumerate(rows):
            if any(isinstance(value, str) and "\0" in value for value in row.values()):
                problems.append(f"{name} row {i + 2}: holds a NUL byte")
        return rows
    except (OSError, ValueError, csv.Error) as exc:
        # ValueError covers a file that is not UTF-8 (UnicodeDecodeError); csv.Error a broken quote, or a NUL byte
        # before Python 3.11.
        problems.append(f"{name}: cannot be read ({exc})")
        return []


def load_run(run_dir: str) -> dict[str, Any]:
    """The run as {"environment", "points", "steps", "dir", "run_id"}; RunRefused naming every problem."""
    problems: list[str] = []
    missing = [name for name in RUN_FILES if not os.path.isfile(os.path.join(run_dir, name))]
    if missing:
        raise RunRefused(f"{run_dir}: not a scale run: missing {', '.join(missing)}")
    try:
        with open(os.path.join(run_dir, ENVIRONMENT), encoding="utf-8") as handle:
            env = json.load(handle)
    except (OSError, ValueError) as exc:
        raise RunRefused(f"{run_dir}: {ENVIRONMENT} does not parse ({exc})") from exc
    if not isinstance(env, dict):
        raise RunRefused(f"{run_dir}: {ENVIRONMENT} is not an object")
    absent = [key for key in ENVIRONMENT_KEYS if key not in env]
    if absent:
        problems.append(f"{ENVIRONMENT}: no {', '.join(absent)}")
    if env.get("schema_version") != SCHEMA_VERSION:
        problems.append(f"{ENVIRONMENT}: schema_version {env.get('schema_version')!r}, not {SCHEMA_VERSION}")
    if env.get("complete") is not True:
        problems.append(
            f"{ENVIRONMENT}: the run is not complete (`complete` is {env.get('complete')!r}): "
            f"it stopped before every planned point was measured"
        )
    if env.get("run_id") != os.path.basename(os.path.normpath(run_dir)):
        problems.append(f"{ENVIRONMENT}: run_id {env.get('run_id')!r} is not the directory's name")

    for name, kinds in (("ledger", LEDGER_KINDS), ("store", STORE_KINDS)):
        record = env.get(name, {})
        if not isinstance(record, dict) or (record and record.get("kind") not in kinds):
            problems.append(f"{ENVIRONMENT}: {name} {record!r} is not one of {kinds}")

    points = [
        _parse(row, _POINT_INTS, _POINT_OPTIONAL_INTS, (), f"{POINTS} row {i + 2}", problems, _POINT_FLOATS)
        for i, row in enumerate(_read_csv(os.path.join(run_dir, POINTS), POINT_COLUMNS, problems))
    ]
    steps = [
        _parse(
            row,
            ("point", "files", "file_bytes"),
            _STEP_OPTIONAL_INTS,
            _STEP_OPTIONAL_FLOATS,
            f"{STEPS} row {i + 2}",
            problems,
            _STEP_FLOATS,
        )
        for i, row in enumerate(_read_csv(os.path.join(run_dir, STEPS), STEP_COLUMNS, problems, OLDER_STEP_COLUMNS))
    ]
    if problems:
        raise RunRefused(f"{run_dir}: " + "; ".join(problems))

    # A PostgreSQL server's WAL is shared and recycled, so a point on one has no WAL size of its own.
    sized = [key for key in _POINT_OPTIONAL_INTS if key != "state_wal_bytes" or ledger_kind(env) == "sqlite"]
    planned = env.get("points")
    if not isinstance(planned, list) or not planned:
        problems.append(f"{ENVIRONMENT}: `points` names no planned point")
        planned = []
    by_point = {p["point"]: p for p in points}
    if len(by_point) != len(points):
        problems.append(f"{POINTS}: a point appears twice")
    for index, plan in enumerate(planned):
        got = by_point.get(index)
        if got is None:
            problems.append(f"{POINTS}: planned point {index} ({plan}) has no row")
            continue
        if not isinstance(plan, dict) or (got["files"], got["file_bytes"]) != (
            plan.get("files"),
            plan.get("file_bytes"),
        ):
            problems.append(
                f"{POINTS}: point {index} measured {got['files']} x {got['file_bytes']} bytes, but the plan says {plan}"
            )
    extra = sorted(set(by_point) - set(range(len(planned))))
    if extra:
        problems.append(f"{POINTS}: points {extra} are not in the plan")
    for p in points:
        if p["outcome"] not in POINT_OUTCOMES:
            problems.append(f"{POINTS}: point {p['point']} outcome {p['outcome']!r} is not one of {POINT_OUTCOMES}")
        if p["total_bytes"] != p["files"] * p["file_bytes"]:
            problems.append(f"{POINTS}: point {p['point']} total_bytes is not files x file_bytes")
        if p["outcome"] == "ok" and any(p[key] is None for key in sized):
            problems.append(f"{POINTS}: point {p['point']} is ok but a ledger or store size is empty")

    seen: dict[tuple[int, str], dict[str, Any]] = {}
    for s in steps:
        key = (s["point"], s["step"])
        if key in seen:
            problems.append(f"{STEPS}: point {s['point']} step {s['step']} appears twice")
        seen[key] = s
        if s["step"] not in STEPS_ORDER:
            problems.append(f"{STEPS}: unknown step {s['step']!r}")
        if s["outcome"] not in OUTCOMES:
            problems.append(
                f"{STEPS}: point {s['point']} step {s['step']} outcome {s['outcome']!r} is not one of {OUTCOMES}"
            )
        point = by_point.get(s["point"])
        if point is None:
            problems.append(f"{STEPS}: point {s['point']} has no row in {POINTS}")
        elif (s["files"], s["file_bytes"]) != (point["files"], point["file_bytes"]):
            problems.append(
                f"{STEPS}: point {s['point']} step {s['step']} names a different file count or size from {POINTS}"
            )
        if s["outcome"] == "ok" and (s["wall_seconds"] is None or s["peak_rss_bytes"] is None):
            problems.append(f"{STEPS}: point {s['point']} step {s['step']} is ok but has no wall time or peak RSS")
        if s["outcome"] == "ok" and s["exit_code"] != 0:
            # The harness writes `ok` only for a process that exited 0.
            problems.append(f"{STEPS}: point {s['point']} step {s['step']} is ok but exit_code is {s['exit_code']!r}")
    for p in points:
        for step in STEPS_ORDER:
            if (p["point"], step) not in seen:
                problems.append(f"{STEPS}: point {p['point']} has no {step} row")
        step_ok = all(seen.get((p["point"], step), {}).get("outcome") == "ok" for step in STEPS_ORDER)
        if (p["outcome"] == "ok") != step_ok:
            problems.append(
                f"{POINTS}: point {p['point']} is {p['outcome']} but its steps "
                f"{'all' if step_ok else 'do not all'} read ok"
            )
    if problems:
        raise RunRefused(f"{run_dir}: " + "; ".join(problems))
    return {"dir": run_dir, "run_id": env["run_id"], "environment": env, "points": points, "steps": steps}
