"""The resumable cell runner every comparison shares (#744 sections 4.1 and 4.4).

A plan is run one system run at a time, in `plan.schedule` order. Each finished
run is appended to the CSV and fsynced before the next starts, so the CSV is
the progress record: `--resume` re-reads it and skips every key already there,
and never repeats a finished run. A resumed run must be in the environment it
was started in: a changed `comparable` block (another host, image, config or
commit) is refused by fingerprint.

Rule 18, tool failures are reported as measured: `execute` raising
`ToolFailed` writes a `failed` row with the tool's own error and moves on; the
harness never retries a run. `CellRefused` writes a `refused` row (the run
could not start: a smoke that failed, a configuration the tool would not
take). Anything else is a harness fault: it stops the run with no row written,
so a resume tries that run again.

A `live` row that names the generator and not the tool (`compare_common.capacity`)
describes nothing, so a run that holds one does not end like a good run: its exit
code is `LIVE_SHORT` or `LIVE_REFUSED` (`live_verdict`). A SHORT row is a load that
went wrong once, beside a tool on a busy host: `--resume` drops it and runs it again
(`drop_short`). A REFUSED row is the host's answer to the plan's rate, and a resume
runs the same plan: it stays, and the operator lowers the rate or takes a faster host.

`--budget-minutes` stops cleanly after the run that crosses the budget;
`--cooldown-seconds` sleeps between runs (the Mac overheats, #744 section 4.4).
"""
from __future__ import annotations

import csv
import os
import time
from collections.abc import Callable, Sequence
from typing import Any, NamedTuple

from compare_common import capacity, row_evidence, schema
from compare_common import plan as plans

LIVE_SHORT = 3  # exit code: a `live` row whose generator fell short of the rate; `--resume` runs it again
LIVE_REFUSED = 4  # exit code: a `live` row whose rate this host's generator cannot write; a resume cannot help


class ToolFailed(Exception):
    """The tool ran and did not give a usable result; the message is its own error."""


class CellRefused(Exception):
    """The run could not start (smoke failed, config refused, tool exited at start); the message says why."""


class Outcome(NamedTuple):
    done: int
    skipped: int
    remaining: int
    stopped_by_budget: bool


def finished_keys(csv_path: str, kind: schema.Kind) -> set[tuple[str, ...]]:
    if not os.path.exists(csv_path) or os.path.getsize(csv_path) == 0:
        return set()
    return {schema.row_key(row, kind) for row in schema.read_rows(csv_path, kind)}


def _live_rows(rows: Sequence[dict[str, str]], reason: str) -> list[dict[str, str]]:
    return [row for row in rows if row["cell"] == "live" and row["status"] == "refused"
            and row["note"].startswith(reason)]


def live_verdict(rows: Sequence[dict[str, str]], kind: schema.Kind, run_id: str,
                 log: Callable[[str], None] = print) -> int:
    """The exit code of a complete run by its `live` rows, saying what to do: 0, `LIVE_SHORT` while a resume has
    something to run again, else `LIVE_REFUSED`. A `live-check` row is refused on purpose and never counts."""
    short, refused = _live_rows(rows, capacity.SHORT), _live_rows(rows, capacity.REFUSED)
    for row in short + refused:
        log(f"no live result: {'/'.join(schema.row_key(row, kind))}: {row['note']}")
    if short:
        log(f"{len(short)} live rows were not offered their rate: --resume {run_id} runs them again "
            f"(exit {LIVE_SHORT})")
        return LIVE_SHORT
    if refused:
        log(f"{len(refused)} live rows ask for more than this host's generator writes, and a resume would ask for the "
            "same: start a new run with a lower `rate` (--plans FILE) or on a faster host "
            f"(exit {LIVE_REFUSED})")
        return LIVE_REFUSED
    return 0


def drop_short(run_dir: str, kind: schema.Kind, env: dict[str, Any], log: Callable[[str], None] = print) -> int:
    """On a resume: take the `live` rows whose generator fell short out of the CSV, so that they are run again.
    Each goes into `env["events"]` with its reason, saved before the CSV is replaced; returns how many."""
    path = os.path.join(run_dir, f"{kind.name}.csv")
    if not finished_keys(path, kind):
        return 0
    rows = schema.read_rows(path, kind)
    short = _live_rows(rows, capacity.SHORT)
    if not short:
        return 0
    for row in short:
        key = "/".join(schema.row_key(row, kind))
        env.setdefault("events", []).append({"event": "live row run again", "row": key, "note": row["note"],
                                             "started_at": row["started_at"], "dropped_at": _now()})
        log(f"{key}: runs again ({row['note']})")
    env["run_state"] = "running"
    env.pop("finished_at", None)
    from compare_common import environment

    environment.save(run_dir, env)
    again = {schema.row_key(row, kind) for row in short}
    with open(path + ".tmp", "w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=kind.columns)
        writer.writeheader()
        writer.writerows(row for row in rows if schema.row_key(row, kind) not in again)
        handle.flush()
        os.fsync(handle.fileno())
    os.replace(path + ".tmp", path)
    return len(short)


def check_resume(env_recorded: dict[str, Any], comparable_now: dict[str, Any]) -> None:
    then = schema.fingerprint(env_recorded.get("comparable") or {})
    now = schema.fingerprint(comparable_now)
    if then != now:
        changed = sorted(key for key in set(env_recorded.get("comparable") or {}) | set(comparable_now)
                         if (env_recorded.get("comparable") or {}).get(key) != comparable_now.get(key))
        raise schema.RunRefused(f"cannot resume: the environment changed (fingerprint {then} then, {now} now; "
                                f"changed: {', '.join(changed) or 'unknown'}). Start a new run.")


def base_row(env: dict[str, Any], item: plans.Planned, *, system_version: str, image_digest: str,
             config_sha256: str) -> dict[str, Any]:
    comparable = env["comparable"]
    row = {
        "run_id": env["run_id"],
        "env_fingerprint": schema.fingerprint(comparable),
        "vtop_commit": comparable["vtop_commit"],
        "host_class": comparable["host_class"],
        "vtop_release": comparable.get("vtop_release", ""),
        "system": item.system,
        "profile": item.profile,
        "cell": item.cell,
        "repetition": item.repetition,
        "system_version": system_version,
        "image_digest": image_digest,
        "config_sha256": config_sha256,
        "metric_class": item.metric_class,
    }
    row.update(item.variant)
    return row


def run_plan(run_dir: str, kind: schema.Kind, env: dict[str, Any],
             describe: Callable[[plans.Planned], dict[str, str]],
             execute: Callable[[plans.Planned], dict[str, Any]], *,
             budget_minutes: float | None = None, cooldown_seconds: float = 0.0,
             clock: Callable[[], float] = time.monotonic, sleep: Callable[[float], None] = time.sleep,
             log: Callable[[str], None] = print) -> Outcome:
    """Run every planned run the CSV does not hold yet.

    `describe(item)` gives the row's `system_version`, `image_digest` and
    `config_sha256`; `execute(item)` runs it and returns its metric columns
    (and may set `note`)."""
    csv_path = os.path.join(run_dir, f"{kind.name}.csv")
    schema.ensure_header(csv_path, kind)
    done_keys = finished_keys(csv_path, kind)
    # Nothing is timed for a tool whose smoke did not pass (#744): a configuration that lost or duplicated
    # records must not get a performance ranking (review of #908). Rows read on a resume count too.
    smoke_failed = {(row["system"], row["profile"]) for row in
                    (schema.read_rows(csv_path, kind) if done_keys else []) if row["cell"] == "smoke"
                    and row["status"] != "ok"}
    items = plans.schedule(env["plan"], kind)
    start = clock()
    done = skipped = 0
    for index, item in enumerate(items):
        key = item.key(kind.variant_columns)
        if key in done_keys:
            skipped += 1
            continue
        if budget_minutes is not None and done and (clock() - start) / 60.0 >= budget_minutes:
            remaining = sum(1 for later in items[index:] if later.key(kind.variant_columns) not in done_keys)
            log(f"budget of {budget_minutes} minutes spent: stopping before {'/'.join(key)}; "
                f"{remaining} runs remain (--resume {env['run_id']})")
            return Outcome(done, skipped, remaining, True)
        if done and cooldown_seconds > 0:
            sleep(cooldown_seconds)
        row = base_row(env, item, **describe(item))
        began = clock()
        row["started_at"] = _now()
        try:
            if kind.cells.get(item.cell) == "performance" and (item.system, item.profile) in smoke_failed:
                raise CellRefused(f"the {item.system} {item.profile} smoke did not pass, so nothing is timed for it")
            metrics = execute(item)
            row.update(metrics)
            row.setdefault("status", "ok")
        except ToolFailed as exc:
            row["status"] = "failed"
            row["note"] = str(exc) or "the tool failed and gave no message"
        except CellRefused as exc:
            row["status"] = "refused"
            row["note"] = str(exc) or "refused, no reason given"
        if env.get("stored_records") and row["status"] == "ok":
            why = row_evidence.why_not(run_dir, key, row)
            if why:  # a count that nobody can check is no result
                row.update(status="failed", note="; ".join(filter(None, (f"no evidence: {why}", row.get("note")))))
        row["wall_seconds"] = f"{clock() - began:.1f}"
        if item.cell == "smoke" and row["status"] != "ok":
            smoke_failed.add((item.system, item.profile))
        schema.append_row(csv_path, kind, row)
        done_keys.add(key)
        done += 1
        log(f"{'/'.join(key)}: {row['status']}" + (f" ({row.get('note')})" if row.get("note") else ""))
    return Outcome(done, skipped, 0, False)


def _now() -> str:
    from compare_common.environment import utc_now

    return utc_now()
