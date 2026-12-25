"""`--rate-from RUN`: the offered rate of a failover run, taken from a #596 throughput run (#597).

A failover measured above a system's saturation is a queue, not a failover, and one measured far below it says
little about load. So the rate is a share of what the SLOWER system sustained on this host: LOAD_PCT of its
median saturation, both systems offered the same rate. The source run must be complete (`schema.load_run` refuses
one that is not), hold the cell below for both systems, and come from this host, node limits, Kafka image and
engine. Each refusal names what is missing and what to do. Nothing here needs Docker, so it runs first.
"""
from __future__ import annotations

import os
import subprocess
from typing import Any

from compare_common import environment as cenv
from kafka_compare import e2e, failover_load, schema, stats

LOAD_PCT = 50
MIN_SATURATION_REPS = 3  # #595 rule 7
# The cell the rate is read from: one partition, one producer, as the failover load is.
CELL = {"mode": "saturation", "record_size": "1024", "partitions": "1", "producers": "1", "compression": "none",
        "acks": "all", "profile": "defaults"}
CELL_TEXT = "1024 B, 1 partition, 1 producer, no compression, acks=all, profile defaults"
# What must be the same here as in the source run, or its saturation says nothing about this one.
SAME = ("host_cpu", "host_logical_cpus", "node_limits", "kafka_image")
# The same, known only once Docker has been asked: what an fsync costs decides VTOP's saturation.
SAME_DISK = ("host_disk", "volume_filesystem")

NO_SOURCE = ("failover run refused: the offered rate has no source. It is taken from #596's official run "
             "(`--rate-from <run-id>`); none was given. Pass the run id, or `--rate N` to label this run manual.")


class RateRefused(Exception):
    """No rate can be taken from the run named; the message says why and what to do."""


def run_dir_of(given: str, results: str) -> str:
    """`given` as a directory, or as a run id under `results`."""
    for path in (os.path.join(results, given), given):
        if os.path.isdir(path):
            return path
    raise RateRefused(f"failover run refused: --rate-from {given!r} is neither a run id under {results} nor a "
                      "directory")


def _saturation(rows: list[dict[str, str]], system: str) -> tuple[list[float], str]:
    """(the ok repetitions' rates, the group-commit setting they ran under). VTOP measured under several settings
    is read at its slowest, as run.py's end-to-end stage does."""
    by_setting: dict[str, list[dict[str, str]]] = {}
    for row in rows:
        if row["system"] == system and all(row[key] == value for key, value in CELL.items()):
            by_setting.setdefault(row["group_commit"], []).append(row)
    if not by_setting:
        raise RateRefused(f"has no saturation row for {system} in the cell the rate is read from ({CELL_TEXT}). Run "
                          "it with 1024 among run.py's --sizes")
    found = {}
    for setting, cell in by_setting.items():
        ok = [float(row["records_per_sec"]) for row in cell if row["status"] == "ok"]
        if len(ok) < MIN_SATURATION_REPS:
            why = next((row["note"] for row in cell if row["status"] != "ok"), "too few repetitions were run")
            raise RateRefused(f"has {len(ok)} ok saturation repetitions for {system}"
                              f"{f' with group commit {setting}' if setting else ''} ({CELL_TEXT}); "
                              f"{MIN_SATURATION_REPS} are needed (#595 rule 7). First reason: {why[:200]}")
        found[setting] = ok
    slowest = min(found, key=lambda setting: stats.median(found[setting]))
    return found[slowest], slowest


def derive(run_dir: str) -> dict[str, Any]:
    """The rate and where it came from, as `matrix.rate_from` records it."""
    try:
        run = schema.load_run(run_dir)
    except schema.ReportRefused as exc:
        raise RateRefused(f"failover run refused: --rate-from {run_dir}: the run is not a complete throughput run: "
                          f"{exc}") from exc
    try:
        measured = {system: _saturation(run.rows, system) for system in ("kafka", "vtop")}
        rate = e2e.common_rate(measured["kafka"][0], measured["vtop"][0], LOAD_PCT)
    except RateRefused as exc:
        raise RateRefused(f"failover run refused: --rate-from {run_dir}: the run {exc}.") from None
    except e2e.E2eRefused as exc:
        raise RateRefused(f"failover run refused: --rate-from {run_dir}: {exc}.") from exc
    medians = {system: stats.median(rates) for system, (rates, _) in measured.items()}
    comparable = run.environment["comparable"]
    return {"run_id": run.environment["run_id"], "env_fingerprint": schema.fingerprint(run.environment),
            "cell": CELL_TEXT, "load_pct": LOAD_PCT, "rate": rate, "slower_system": min(medians, key=medians.get),
            "median_records_per_sec": {system: round(value, 1) for system, value in medians.items()},
            "repetitions": {system: len(rates) for system, (rates, _) in measured.items()},
            "vtop_group_commit": measured["vtop"][1], "vtop_commit": comparable.get("vtop_commit"),
            "same_as": {key: comparable.get(key) for key in (*SAME, *SAME_DISK)}}


def engine_differs(commit: str | None, repo: str = cenv.REPO) -> str | None:
    """Why the engine measured at `commit` is not the one HEAD builds, or None: every build input is compared, so a
    changed lock file or Dockerfile counts as another engine and a commit to the harness does not."""
    if not commit:
        return "vtop_commit was not recorded"
    try:
        cenv.git("rev-parse", "--verify", f"{commit}^{{commit}}", repo=repo)
    except (OSError, subprocess.SubprocessError):
        return f"vtop_commit was {commit[:12]}, which this repository does not have"
    changed = [path for path in cenv.ENGINE_INPUTS
               if cenv.source_tree(commit, path, repo) != cenv.source_tree("HEAD", path, repo)]
    return f"vtop_commit was {commit[:12]}, and {', '.join(changed)} changed since" if changed else None


def check_same(source: dict[str, Any], here: dict[str, Any]) -> None:
    """Refuse a source run from another host, node limits, Kafka image or engine; from another disk too, once `here`
    holds what Docker says of it."""
    differ = [f"{key} was {source['same_as'].get(key)!r}, here {here.get(key)!r}" for key in (*SAME, *SAME_DISK)
              if key in here and source["same_as"].get(key) != here.get(key)]
    engine = engine_differs(source.get("vtop_commit"))
    if engine:
        differ.append(engine)
    if differ:
        raise RateRefused(f"failover run refused: run {source['run_id']} did not measure what this run uses "
                          f"({'; '.join(differ)}), so its saturation is not this run's. Run run.py here first, or "
                          "pass `--rate N` to label this run manual.")


def source_label(rate_from: dict[str, Any] | None) -> str:
    """The `rate_source` column."""
    return "manual" if rate_from is None else f"run:{rate_from['run_id']}"


def problem(matrix: dict[str, Any], rate_source: str) -> str | None:
    """Why a recorded run's rate does not follow from the source it names, or None. A run recorded before
    `rate_from` has no such key and says `manual`."""
    recorded = matrix.get("rate_from")
    if rate_source != source_label(recorded):
        return f"rate_source {rate_source!r}, but the matrix records {source_label(recorded)!r}"
    if recorded is None:
        return None
    try:
        slower = min(float(value) for value in recorded["median_records_per_sec"].values())
        wanted = stats.derive_offered_rates([slower], (int(recorded["load_pct"]),))[int(recorded["load_pct"])]
        # The load step may have lowered the rate since; it answers for that itself (failover_load.problem).
        asked = (matrix.get("load_step") or {}).get("asked_rate", matrix["offered_rate"])
        rates = (int(recorded["rate"]), int(asked))
    except (KeyError, TypeError, ValueError, AttributeError) as exc:
        return f"matrix.rate_from is not a rate record ({type(exc).__name__}: {exc})"
    # The medians are recorded to a tenth, so the share of one can floor a record per second away.
    if rates[0] != rates[1] or abs(rates[0] - wanted) > 1:
        return (f"offered rate {rates[1]}, but matrix.rate_from gives {rates[0]} and {recorded['load_pct']} % of its "
                f"slower median is {wanted}")
    return None


def sentence(matrix: dict[str, Any]) -> str:
    """The method section's sentence on where the rate came from."""
    recorded = matrix.get("rate_from")
    if recorded is None:
        return ("The rate was given on the command line (`rate_source` manual), not derived from a throughput run. "
                + failover_load.sentence(matrix)).rstrip()
    medians = recorded["median_records_per_sec"]
    setting = recorded.get("vtop_group_commit")
    commits = f"group commit {setting}" if setting else "group commit at the node's default"
    return (f"The rate starts from {recorded['load_pct']} % of the slower system's median saturation in throughput run "
            f"`{recorded['run_id']}` on this host ({recorded['cell']}: Kafka {medians['kafka']:,.0f} records/s, VTOP "
            f"{medians['vtop']:,.0f}). Both figures are the JVM client's: VTOP's is its Kafka gateway on a cluster "
            f"with a fixed leader, {commits}, which is not the path measured here. "
            + failover_load.sentence(matrix) + " This run's records are smaller than that cell's.")
