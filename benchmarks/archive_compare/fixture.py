"""A synthetic, complete archive run for the report tests (never committed as a result).

`write_run(parent)` writes `<parent>/archive-fixture/` with an environment.json
and an archive.csv that hold every row the `full` plan owes, with made-up but
well-formed numbers, so the report and drift tests can
draw every chart without Docker. VTOP is given the worst throughput on purpose:
the scoreboard must still carry its row.
"""
from __future__ import annotations

import json
import os

from archive_compare.kind import KIND, LIVE_CELLS, LOSS_CELLS, REQUIRED
from compare_common import plan as plans
from compare_common import runner, schema

HERE = os.path.dirname(os.path.abspath(__file__))
RATE = {"connect-lenses": 40000.0, "vtop": 25000.0, "vector": 90000.0}


def environment(run_id: str, plan_name: str = "full", host_class: str = "dedicated") -> dict:
    plan = plans.select(plans.load_plans(os.path.join(HERE, "plans.json")), plan_name)
    plan["host_class"] = host_class
    text = {system: f"# fixture config for {system}\n" for system in KIND.profiles}
    configs = {system: {profile: {"path": f"benchmarks/archive_compare/tools/{system}/{profile}",
                                  "sha256": schema.sha256_text(text[system]), "text": text[system]}
                        for profile in KIND.profiles[system]} for system in KIND.profiles}
    comparable = {"host_class": host_class, "vtop_commit": "0" * 40, "host_cpu": "fixture CPU",
                  "host_logical_cpus": "8", "host_os": "Linux 6.1", "host_disk": "fixture NVMe (SSD), ext4",
                  "docker_platform": "Docker Engine", "docker_vm_cpus": 8, "docker_vm_kernel": "6.1",
                  "tool_limits": "2 CPUs, 2g"}
    return {"schema_version": schema.SCHEMA_VERSION, "kind": KIND.name, "run_id": run_id, "run_state": "complete",
            "started_at": "2026-11-22T00:00:00+00:00", "private": False,
            "store": "MinIO (lab build, upstream archived)",
            "comparable": comparable, "plan": plan, "configs": configs, "telemetry": {}, "events": [],
            "deviations": ["fixture: no deviation was measured"]}


def metrics(item: plans.Planned) -> dict:
    speedup = 1.3 if item.profile == "verify-off" else 1.0
    rate = RATE.get(item.system, 20000.0) * speedup * (1 + 0.01 * item.repetition)
    size = int(item.variant["record_size"])
    out = {column: "" for column in REQUIRED[item.cell]}
    records = int(item.params.get("records", 100000))
    out.update({"records_expected": records, "records_present": records, "gaps": 0, "duplicates": 0,
                "torn_objects": 0, "orphan_objects": 0, "unexpected": 0})
    if item.cell == "drain":
        out.update({"window_seconds": f"{records / rate:.1f}", "records_per_sec": f"{rate:.1f}",
                    "mib_per_sec": f"{rate * size / 2**20:.2f}", "source_bytes": records * size,
                    "cpu_seconds": "10.0", "cpu_seconds_per_gib": f"{2e5 / rate:.2f}",
                    "peak_rss_sampled_bytes": {"connect-lenses": 900_000_000, "vtop": 120_000_000,
                                               "vector": 200_000_000}[item.system],
                    "put_per_gib": "40.0", "get_per_gib": "30.0" if item.system == "vtop" else "0.0",
                    "head_per_gib": "1.0", "list_per_gib": "0.5", "other_per_gib": "0.1", "objects": 40,
                    "object_size_p50_bytes": 8_000_000, "object_size_p99_bytes": 9_000_000,
                    "compression_ratio": "4.0"})
    elif item.cell in LIVE_CELLS:
        out.update({"offered_rate": "12500", "achieved_rate": "12500", "sustained": "true",
                    "objects": 90 if item.profile == "age5" else 9,
                    "object_size_p50_bytes": 8_000_000, "object_size_p99_bytes": 9_000_000,
                    "visible_p50_ms": "30000", "visible_p99_ms": "61000", "committed_p50_ms": "31000",
                    "committed_p99_ms": "62000"})
    elif item.cell.startswith("crash"):
        out.update({"kills": item.params.get("kills_per_run", 3), "seconds_to_first_object_after_restart": "5.0",
                    "duplicates": 0 if item.system == "vtop" else 120})
    elif item.cell == "verify-fault":
        out.update({"corrupted_objects": 3, "corrupted_read_back": 3 if item.system == "vtop" else 0,
                    "corrupted_noticed": 3 if item.system == "vtop" else 0,
                    "corrupted_committed_past": 0 if item.system == "vtop" else 3})
    elif item.cell in LOSS_CELLS:
        out["note"] = "the fault was met (fixture)"
        out["altered_lines"] = 0 if item.system in ("vtop", "vector") else ""
    return out


def write_run(parent: str, run_id: str = "archive-fixture", **env_kw) -> str:
    env = environment(run_id, **env_kw)
    run_dir = os.path.join(parent, run_id)
    os.makedirs(run_dir)
    with open(os.path.join(run_dir, "environment.json"), "w", encoding="utf-8") as handle:
        json.dump(env, handle, indent=2, sort_keys=True)
    path = os.path.join(run_dir, f"{KIND.name}.csv")
    for item in plans.schedule(env["plan"], KIND):
        row = runner.base_row(env, item, system_version="fixture", image_digest="sha256:" + "0" * 64,
                              config_sha256=env["configs"][item.system][item.profile]["sha256"])
        row.update({"status": "ok", "note": "", "started_at": env["started_at"], "wall_seconds": "60.0"})
        row.update(metrics(item))
        schema.append_row(path, KIND, row)
    return run_dir


def refuse_verify_fault(run_dir: str, system: str, note: str) -> None:
    """Rewrite `system`'s verify-fault rows as the refusals a run writes for a tool the tap saw issue no object GET
    (#746): status `refused`, the reason in `note`, no fault columns."""
    path = os.path.join(run_dir, f"{KIND.name}.csv")
    rows = schema.read_rows(path, KIND)
    os.remove(path)
    for row in rows:
        if row["system"] == system and row["cell"] == "verify-fault":
            row.update({column: "" for column in REQUIRED["verify-fault"]})
            row.update({"status": "refused", "note": note})
        schema.append_row(path, KIND, row)


def update_rows(run_dir: str, system: str, cell: str, **values: str) -> None:
    """Set `values` on every row of `system` in `cell`, as a run with those measurements would have written them."""
    path = os.path.join(run_dir, f"{KIND.name}.csv")
    rows = schema.read_rows(path, KIND)
    os.remove(path)
    for row in rows:
        if row["system"] == system and row["cell"] == cell:
            row.update(values)
        schema.append_row(path, KIND, row)
