"""The failover CSVs (#597): columns, writing, and the refusals the report applies.

Two files per run, both under results/<run-id>/:

- `failover.csv`: one row per (system, fault, repetition), what that fault did;
- `timeline.csv`: records acknowledged per 100 ms around each fault, for the
  ack-rate chart.

The report draws from `load_failover_run` only, which returns a complete,
single-environment run or raises `schema.ReportRefused` (#595 rule 9). A
repetition that could not be measured is a ROW saying why, never a gap.

Two layouts, told apart by the CSV header (no schema_version change):

- the runs committed before #597's cell matrix (`COLUMNS`, `TIMELINE_COLUMNS`):
  a fixed number of repetitions per (system, fault), checked against
  `matrix.repetitions`, read exactly as before, with the new columns filled in
  empty so the report can ask every row the same questions;
- a cell run (`COLUMNS_V2`, `TIMELINE_COLUMNS_V2`, and `matrix.min_ok_per_cell`):
  attempts per cell (system, fault, profile, idempotence) until it has
  `MIN_OK_PER_CELL` ok rows, at most `matrix.max_attempts_per_cell`. A cell
  with fewer ok rows is refused by name, never drawn; a row says which node
  it killed and why (#597 plan D3, D4).
"""
from __future__ import annotations

import csv
import json
import math
import os
from typing import Any, NamedTuple

from kafka_compare import failover_control as control
from kafka_compare import failover_evidence, failover_load, failover_rate, partition, schema
from kafka_compare.failover_stats import FAULTS, IDEMPOTENCE, SCENARIO_IDS, SELECTED_FAULTS

SYSTEMS = ("kafka", "vtop")
STATUSES = ("ok", "failed", "refused")
CLIENT_PATHS = {"kafka": "kafka-jvm", "vtop": "vtop-native"}

COLUMNS = (
    "run_id",
    "env_fingerprint",
    "vtop_commit",
    "kafka_image",
    "profile",
    "system",
    "client_path",
    "fault",
    "repetition",
    "status",
    "offered_rate",
    "records_target",
    "records_acked",
    "leader_node",
    "leader_was_controller",
    "fault_at",
    "clock_offset_ms",
    "clock_uncertainty_ms",
    "unavailability_ms",
    "gap_start_ms",
    "baseline_max_gap_ms",
    "time_to_leader_ms",
    "new_leader_node",
    "p99_before_ms",
    "p99_after_ms",
    "p50_after_ms",
    "max_latency_ms",
    "send_errors",
    "retries",
    "reroutes",
    "error_classes",
    "acked_lost",
    "duplicates",
    "unacked_present",
    "verify",
    "started_at",
    "wall_seconds",
    "note",
)

# What a cell run adds to each row, after every column above (#597 plan section 4). `idempotence` is the producer's
# (`on`: the client default); `controller_node` and `faulted_node` say what the selector saw and hit;
# `selector_note` why a selection was refused; `profile_params_hash` which timeout table ran (profiles.py);
# `rate_source` where the offered rate came from (`manual`: given on the command line; `run:<id>`: failover_rate.py).
# `metadata_refreshes` and `rebootstraps` are the producer's in the 60 s from the fault (#597 metric 6; a VTOP row's
# refreshes are its lease lookups, and it has no rebootstrap), empty when they could not be counted.
# `evidence_flags` is metric 7 (failover_evidence.py). All three are empty in the runs made before them.
CELL_COLUMNS = (
    "idempotence",
    "controller_node",
    "faulted_node",
    "selector_note",
    "profile_params_hash",
    "rate_source",
    "metadata_refreshes",
    "rebootstraps",
    "evidence_flags",
)
COLUMNS_V2 = COLUMNS + CELL_COLUMNS

TIMELINE_COLUMNS = ("run_id", "env_fingerprint", "system", "fault", "repetition", "t_ms", "records")
TIMELINE_COLUMNS_V2 = TIMELINE_COLUMNS + ("idempotence",)

RUN_CONSTANT = ("run_id", "env_fingerprint", "vtop_commit", "kafka_image", "profile")
RUN_CONSTANT_V2 = RUN_CONSTANT + ("profile_params_hash", "rate_source")

# #595 rule 7 for failover: at least ten ok kills per cell. A run that records a lower target is still held to it.
MIN_OK_PER_CELL = 10
MAX_ATTEMPTS_PER_CELL = 20

# An ok row must carry every one of these as a number. time_to_leader_ms may be
# empty on an ok row only when the observer saw no new leader (said in `note`).
_NUMERIC_OK = ("offered_rate", "records_target", "records_acked", "unavailability_ms", "baseline_max_gap_ms",
               "p99_before_ms", "p99_after_ms", "p50_after_ms", "max_latency_ms", "send_errors", "retries")
# The correctness columns: numbers whenever the read-back finished. A
# verification that FAILED (VTOP's verify stops at the first bad record, so it
# cannot count) leaves them empty and says so in `verify`; that row is the
# finding, and the report puts it at the top, never only in a chart.
_CORRECTNESS = ("acked_lost", "duplicates")


def write_header(path: str, columns: tuple[str, ...] = COLUMNS) -> None:
    with open(path, "w", newline="") as handle:
        csv.writer(handle).writerow(columns)


def append_rows(path: str, rows: list[dict[str, Any]], columns: tuple[str, ...] = COLUMNS) -> None:
    """Append rows, fsynced, so an interrupted run keeps what it measured."""
    for row in rows:
        unknown = set(row) - set(columns)
        if unknown:
            raise ValueError(f"unknown columns for {os.path.basename(path)}: {sorted(unknown)}")
    with open(path, "a", newline="") as handle:
        writer = csv.writer(handle)
        for row in rows:
            writer.writerow([schema.format_value(row.get(column)) for column in columns])
        handle.flush()
        os.fsync(handle.fileno())


def _read(path: str, columns: tuple[str, ...], allow_empty: bool = False) -> list[dict[str, str]]:
    if not os.path.isfile(path):
        raise schema.ReportRefused(f"no {os.path.basename(path)} at {path}")
    with open(path, newline="", encoding="utf-8") as handle:
        reader = csv.DictReader(handle)
        if tuple(reader.fieldnames or ()) != columns:
            raise schema.ReportRefused(f"{path} has columns {reader.fieldnames}, expected {list(columns)}")
        rows = list(reader)
    if not rows and not allow_empty:
        raise schema.ReportRefused(f"{path} has a header and no rows")
    for line, row in enumerate(rows, start=2):
        if None in row or any(value is None for value in row.values()):
            raise schema.ReportRefused(f"{os.path.basename(path)} line {line} has the wrong number of fields")
    return rows


def _number(row: dict[str, str], column: str, line: int, allow_negative: bool = False) -> float:
    text = row.get(column, "")
    try:
        value = float(text)
    except ValueError as exc:
        raise schema.ReportRefused(f"failover.csv line {line}: {column} is {text!r}, not a number") from exc
    if math.isnan(value) or math.isinf(value) or (value < 0 and not allow_negative):
        raise schema.ReportRefused(f"failover.csv line {line}: {column} is {text!r}")
    return value


def is_cell_run(environment: dict[str, Any]) -> bool:
    """A run planned as cells with an ok-row floor, rather than a fixed count of repetitions."""
    matrix = environment.get("matrix")
    return isinstance(matrix, dict) and "min_ok_per_cell" in matrix


def cases(matrix: dict[str, Any]) -> list[tuple[str, str]]:
    """(fault, idempotence) in report order: each fault with the client default (on), then off where planned."""
    off = set(matrix.get("idempotence_off") or ())
    out = []
    for fault in matrix["faults"]:
        out.append((fault, "on"))
        if fault in off:
            out.append((fault, "off"))
    return out


def rep_tag(system: str, fault: str, rep: int | str, idempotence: str = "on") -> str:
    """A repetition's name (its `logs/` directory, its host-noise key): the first runs' shape when the client
    default ran, so their names do not move."""
    middle = f"{fault}-idem-off" if idempotence == "off" else fault
    return f"{system}-{middle}-{rep}"


def cell_name(system: str, fault: str, profile: str, idempotence: str) -> str:
    return (f"{system} {fault} ({SCENARIO_IDS.get(fault, '?')}), profile {profile}, idempotence {idempotence}")


def _int_or_empty(row: dict[str, str], column: str, line: int) -> None:
    text = row[column]
    if text and not text.isdigit():
        raise schema.ReportRefused(f"failover.csv line {line}: {column} is {text!r}, not a count")


def validate_cell_rows(rows: list[dict[str, str]]) -> None:
    """What a cell run's rows must say beyond the first runs' columns: the idempotence of the cell, the rate's
    source, and for a selected fault (#597 plan D4) that the node killed is the one its cell names."""
    for line, row in enumerate(rows, start=2):
        if not row["repetition"].isdigit() or int(row["repetition"]) < 1 or str(int(row["repetition"])) != \
                row["repetition"]:
            raise schema.ReportRefused(f"failover.csv line {line}: repetition is {row['repetition']!r}, not an "
                                       "attempt number (1, 2, ...)")
        if row["idempotence"] not in IDEMPOTENCE:
            raise schema.ReportRefused(f"failover.csv line {line}: idempotence is {row['idempotence']!r}, "
                                       f"expected one of {list(IDEMPOTENCE)}")
        if not row["rate_source"].strip():
            raise schema.ReportRefused(f"failover.csv line {line}: no rate_source: the offered rate must say "
                                       "where it came from")
        for column in ("metadata_refreshes", "rebootstraps"):
            _int_or_empty(row, column, line)
        try:
            failover_evidence.parse(row["evidence_flags"])
        except ValueError as exc:
            raise schema.ReportRefused(f"failover.csv line {line}: {exc}") from exc
        if row["status"] == "refused" or row["fault"] not in SELECTED_FAULTS:
            continue
        if not row["faulted_node"]:
            if row["status"] == "ok":
                raise schema.ReportRefused(f"failover.csv line {line}: an ok {row['fault']} row names no "
                                           "faulted_node")
            continue  # a failed row may have failed before the selector ran
        leader, controller, target = row["leader_node"], row["controller_node"], row["faulted_node"]
        rule = {
            "kill9_leader": target == leader and controller not in ("", leader),
            "kill9_leader_controller": target == leader == controller,
            "kill9_controller": target == controller and controller not in ("", leader),
            "kill9_follower": controller != "" and target not in (leader, controller),
        }[row["fault"]]
        if not rule:
            raise schema.ReportRefused(
                f"failover.csv line {line}: {row['fault']} ({SCENARIO_IDS[row['fault']]}) killed node {target!r} "
                f"with the partition leader {leader!r} and the controller {controller!r}: that kill belongs to "
                "another cell, and one cell must not hold two mechanisms"
            )


def validate_rows(rows: list[dict[str, str]], run_constant: tuple[str, ...] = RUN_CONSTANT) -> None:
    for line, row in enumerate(rows, start=2):
        if row["system"] not in SYSTEMS:
            raise schema.ReportRefused(f"failover.csv line {line}: unknown system {row['system']!r}")
        if row["fault"] not in FAULTS:
            raise schema.ReportRefused(f"failover.csv line {line}: unknown fault {row['fault']!r}")
        if row["status"] not in STATUSES:
            raise schema.ReportRefused(f"failover.csv line {line}: unknown status {row['status']!r}")
        if row["client_path"] != CLIENT_PATHS[row["system"]]:
            raise schema.ReportRefused(
                f"failover.csv line {line}: {row['system']} measured through {row['client_path']!r}, "
                f"expected {CLIENT_PATHS[row['system']]!r}"
            )
        _number(row, "repetition", line)
        if row["status"] == "ok":
            for column in _NUMERIC_OK:
                _number(row, column, line)
            if row["verify"] == "passed":
                for column in _CORRECTNESS:
                    _number(row, column, line)
            elif not row["verify"].startswith("FAILED"):
                raise schema.ReportRefused(
                    f"failover.csv line {line}: verify is {row['verify']!r}, expected 'passed' or 'FAILED: ...'"
                )
            if row["time_to_leader_ms"]:
                _number(row, "time_to_leader_ms", line, allow_negative=True)
            elif not row["note"].strip():
                raise schema.ReportRefused(
                    f"failover.csv line {line}: no time to leader and no note saying why"
                )
            _number(row, "gap_start_ms", line, allow_negative=True)
        elif not row["note"].strip():
            raise schema.ReportRefused(f"failover.csv line {line}: a {row['status']} row must say why in `note`")
    for column in run_constant:
        values = sorted({row[column] for row in rows})
        if len(values) != 1:
            raise schema.ReportRefused(
                f"failover.csv mixes {len(values)} values of {column} ({', '.join(values)}): "
                "one chart must come from one environment and one commit"
            )


def expected_keys(matrix: dict[str, Any]) -> set[tuple[str, str, int]]:
    return {(system, fault, rep) for system in matrix["systems"] for fault in matrix["faults"]
            for rep in range(1, int(matrix["repetitions"]) + 1)}


def check_complete(rows: list[dict[str, str]], matrix: dict[str, Any]) -> None:
    seen: dict[tuple, int] = {}
    for row in rows:
        key = (row["system"], row["fault"], int(float(row["repetition"])))
        seen[key] = seen.get(key, 0) + 1
    duplicates = sorted(key for key, count in seen.items() if count > 1)
    if duplicates:
        raise schema.ReportRefused(f"failover.csv has duplicate rows for {duplicates[:3]}")
    expected = expected_keys(matrix)
    missing = sorted(expected - set(seen))
    if missing:
        raise schema.ReportRefused(
            f"failover.csv is partial: {len(missing)} of {len(expected)} expected rows are missing, first {missing[:3]}"
        )
    extra = sorted(set(seen) - expected)
    if extra:
        raise schema.ReportRefused(f"failover.csv has rows outside the recorded matrix: {extra[:3]}")


def expected_cells(matrix: dict[str, Any], profile: str) -> set[tuple[str, str, str, str]]:
    """(system, fault, profile, idempotence) for every cell a cell run's matrix plans."""
    return {(system, fault, profile, idempotence) for system in matrix["systems"]
            for fault, idempotence in cases(matrix)}


def check_cells(rows: list[dict[str, str]], environment: dict[str, Any]) -> None:
    """A cell run is complete when every planned cell holds at least its floor of ok rows (MIN_OK_PER_CELL, or
    the run's own target when that is higher: the runner called a cell under it incomplete), its attempts are
    numbered 1..n with none missing or doubled, n is within the recorded attempt limit, and no row is outside
    the plan. A refused or failed attempt stays a row and does not count towards the floor. The rows' profile
    and its table are the ones environment.json records: a row cannot bring another timeout table in."""
    matrix = environment["matrix"]
    try:
        limit = int(matrix["max_attempts_per_cell"])
        floor = max(MIN_OK_PER_CELL, int(matrix["min_ok_per_cell"]))
    except (KeyError, TypeError, ValueError) as exc:
        raise schema.ReportRefused("the matrix records no max_attempts_per_cell or min_ok_per_cell to check the "
                                   "attempts against") from exc
    if "vtop" in matrix["systems"] and matrix.get("idempotence_off"):
        raise schema.ReportRefused("the matrix plans VTOP idempotence-off cells, which the native driver cannot "
                                   "run (it resumes one producer identity)")
    comparable = environment.get("comparable") or {}
    profile = comparable.get("profile")
    recorded = comparable.get("profile_params")
    if not isinstance(recorded, dict):
        raise schema.ReportRefused("environment.json records no comparable.profile_params for this cell run")
    table_hash = profile_params_hash(recorded)
    for line, row in enumerate(rows, start=2):
        if row["profile"] != profile or row["profile_params_hash"] != table_hash:
            raise schema.ReportRefused(
                f"failover.csv line {line}: profile {row['profile']!r} with table {row['profile_params_hash']!r}, "
                f"but environment.json records profile {profile!r} with table {table_hash!r}"
            )
    expected = expected_cells(matrix, profile)
    attempts: dict[tuple, list[int]] = {}
    ok: dict[tuple, int] = {}
    for row in rows:
        cell = (row["system"], row["fault"], row["profile"], row["idempotence"])
        if cell not in expected:
            raise schema.ReportRefused(f"failover.csv has rows outside the recorded matrix: {cell_name(*cell)}")
        attempts.setdefault(cell, []).append(int(float(row["repetition"])))
        ok[cell] = ok.get(cell, 0) + (row["status"] == "ok")
    for cell in sorted(expected):
        numbers = sorted(attempts.get(cell, []))
        if numbers != list(range(1, len(numbers) + 1)):
            raise schema.ReportRefused(f"failover.csv: {cell_name(*cell)} has attempts {numbers[:25]}, not "
                                       "1..n each once")
        if len(numbers) > limit:
            raise schema.ReportRefused(f"failover.csv: {cell_name(*cell)} has {len(numbers)} attempts, over "
                                       f"the {limit} its matrix allows")
        if ok.get(cell, 0) < floor:
            raise schema.ReportRefused(
                f"cell {cell_name(*cell)} has {ok.get(cell, 0)} ok rows in {len(numbers)} attempts; the floor is "
                f"{floor} (#595 rule 7{'' if floor == MIN_OK_PER_CELL else ', and the run asked for more'}), and a "
                "cell below it is refused, not drawn"
            )


def profile_params_hash(params: dict[str, Any]) -> str:
    """Sixteen hex digits over a recorded timeout table (`comparable.profile_params`), as profiles.params_hash."""
    import hashlib

    canonical = json.dumps(params, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode()).hexdigest()[:16]


def _timeline_key(point: dict[str, str], cells: bool) -> tuple:
    key = (point["system"], point["fault"], int(float(point["repetition"])))
    return key + (point["idempotence"],) if cells else key


def check_timeline(timeline: list[dict[str, str]], rows: list[dict[str, str]], fingerprint: str,
                   cells: bool = False, matrix: dict[str, Any] | None = None) -> None:
    """Every ok repetition has its timeline, from the same run and environment, and nothing else does. A cell
    run's repetitions also hold exactly the bins its matrix records, each once."""
    have = {}
    bins: dict[tuple, list[float]] = {}
    for line, point in enumerate(timeline, start=2):
        if point["env_fingerprint"] != fingerprint or point["run_id"] != rows[0]["run_id"]:
            raise schema.ReportRefused(f"timeline.csv line {line} comes from another run or environment")
        try:
            key = _timeline_key(point, cells)
            bins.setdefault(key, []).append(float(point["t_ms"]))
            records = int(point["records"])
        except ValueError as exc:
            raise schema.ReportRefused(f"timeline.csv line {line}: {exc}") from exc
        if records < 0:
            raise schema.ReportRefused(f"timeline.csv line {line}: negative record count")
        have[key] = have.get(key, 0) + 1
    ok = {_timeline_key(row, cells) for row in rows if row["status"] == "ok"}
    missing = sorted(ok - set(have))
    if missing:
        raise schema.ReportRefused(f"timeline.csv has no points for the ok repetitions {missing[:3]}")
    extra = sorted(set(have) - ok)
    if extra:
        raise schema.ReportRefused(f"timeline.csv has points for repetitions that are not ok: {extra[:3]}")
    if len(set(have.values())) > 1:
        raise schema.ReportRefused("timeline.csv repetitions have different numbers of bins")
    if cells and matrix is not None:
        try:
            step = int(matrix["timeline_bin_ms"])
            wanted = [float(t) for t in range(int(matrix["timeline_from_ms"]), int(matrix["timeline_to_ms"]), step)]
        except (KeyError, TypeError, ValueError) as exc:
            raise schema.ReportRefused("the matrix records no timeline bins to check timeline.csv against") from exc
        for key, times in sorted(bins.items()):
            if sorted(times) != wanted:
                raise schema.ReportRefused(f"timeline.csv: repetition {key} does not hold each of the matrix's "
                                           f"{len(wanted)} bins once")


class FailoverRun(NamedTuple):
    rows: list[dict[str, str]]
    timeline: list[dict[str, str]]
    environment: dict[str, Any]
    run_dir: str
    # The no-fault control's rows (failover_control.py), one per system; empty for a run without one.
    control: list[dict[str, str]] = []


def check_run_facts(rows: list[dict[str, str]], environment: dict[str, Any], run_dir: str) -> list[dict[str, str]]:
    """What a cell run's matrix records beside its cells, held to its rows: the rate's source, how the partition
    was made and the no-fault control, whose rows are returned. A run made before any of them has none."""
    matrix = environment["matrix"]
    why = failover_rate.problem(matrix, rows[0]["rate_source"]) or failover_load.problem(matrix)
    if why:
        raise schema.ReportRefused(f"failover.csv: {why}")
    method = matrix.get("partition_method")
    if method is not None and method not in partition.METHODS:
        raise schema.ReportRefused(f"the matrix's partition_method is {method!r}, not one of {partition.METHODS}")
    if method != (environment.get("comparable") or {}).get("partition_method"):
        raise schema.ReportRefused(f"the matrix's partition_method is {method!r}, but the fingerprinted environment "
                                   f"records {environment['comparable'].get('partition_method')!r}")
    path = os.path.join(run_dir, control.FILE)
    held = _read(path, control.COLUMNS) if matrix.get("control_seconds") or os.path.exists(path) else []
    why = control.problems(held, matrix, environment["run_id"], schema.fingerprint(environment))
    if why:
        raise schema.ReportRefused(why)
    return held


def load_failover_run(run_dir: str) -> FailoverRun:
    env_path = os.path.join(run_dir, "environment.json")
    if not os.path.isfile(env_path):
        raise schema.ReportRefused(f"no environment.json in {run_dir}")
    with open(env_path, encoding="utf-8") as handle:
        try:
            environment = json.load(handle)
        except json.JSONDecodeError as exc:
            raise schema.ReportRefused(f"{env_path} is not JSON: {exc}") from exc
    if environment.get("kind") != "failover":
        raise schema.ReportRefused(f"{env_path} is not a failover run (kind={environment.get('kind')!r})")
    schema.check_schema_version(environment, env_path)
    if environment.get("run_state") != "complete":
        raise schema.ReportRefused(
            f"{env_path} says run_state={environment.get('run_state')!r}: the run did not finish"
        )
    matrix = environment.get("matrix")
    if not isinstance(matrix, dict):
        raise schema.ReportRefused(f"{env_path} records no matrix to check the CSV against")
    cells = is_cell_run(environment)
    # The header says which layout the CSV is; the matrix must say the same, or a header and a plan from two
    # different harnesses would be checked against each other's rules.
    columns, timeline_columns = (COLUMNS_V2, TIMELINE_COLUMNS_V2) if cells else (COLUMNS, TIMELINE_COLUMNS)
    rows = _read(os.path.join(run_dir, "failover.csv"), columns)
    validate_rows(rows, RUN_CONSTANT_V2 if cells else RUN_CONSTANT)
    fingerprint = schema.fingerprint(environment)
    if rows[0]["env_fingerprint"] != fingerprint:
        raise schema.ReportRefused(
            f"failover.csv was written under environment {rows[0]['env_fingerprint']}, "
            f"but environment.json fingerprints to {fingerprint}"
        )
    controls: list[dict[str, str]] = []
    if cells:
        validate_cell_rows(rows)
        check_cells(rows, environment)
        controls = check_run_facts(rows, environment, run_dir)
    else:
        check_complete(rows, matrix)
    # Only ok repetitions have timeline points, so a run in which none was ok
    # has a header-only timeline.csv; check_timeline still requires a point
    # set for every ok row, and none for any other.
    any_ok = any(row["status"] == "ok" for row in rows)
    timeline = _read(os.path.join(run_dir, "timeline.csv"), timeline_columns, allow_empty=not any_ok)
    check_timeline(timeline, rows, fingerprint, cells, matrix)
    if not cells:
        # The first runs' rows, given the cell columns empty: the report asks every row the same questions.
        for row in rows:
            for column in CELL_COLUMNS:
                row[column] = ""
        for point in timeline:
            point["idempotence"] = ""
    return FailoverRun(rows, timeline, environment, run_dir, controls)
