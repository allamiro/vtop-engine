#!/usr/bin/env python3
"""Run the spool comparison (#748): files and a syslog spool to object storage, VTOP against Vector and Fluent Bit.

    python3 benchmarks/spool_compare/run.py --plan smoke                 # minutes, any host
    python3 benchmarks/spool_compare/run.py --plan full --dry-run        # the cells and projected hours
    python3 benchmarks/spool_compare/run.py --plan full --budget-minutes 120 --cooldown-seconds 60
    python3 benchmarks/spool_compare/run.py --resume spool-<stamp> --budget-minutes 120
    python3 benchmarks/spool_compare/run.py --check benchmarks/spool_compare/results/spool-<stamp>

Each system run is its own Compose project (`compose.yml`) on fresh volumes: the
lab MinIO, the generator (the only writer of the spool, and the owner of every
rotation), the tool in its limit class, and in crash cells the S3 tap under
the store's name. The checker reads a snapshot of the tool's prefix and the
generator's expected sequence numbers; it never reads a tool's state.

Before a live cell's tool starts the generator is measured flat out, and a
rate above 0.8 of that is a `refused` row (`compare_common.capacity`).

A rename cell (`spool_compare.unmatched`) that does not show unread lines in
the renamed file is a `refused` row that says `NO RESULT`, and a run with one
exits non-zero.

Refused before any Docker work: a plan the kind cannot run, a projection over
`--max-hours`, a tool configuration that differs from HEAD (the CSV records
the hash of what ran, rule 13), a product the registry does not let run, and
a Fluent Bit configuration that does not state `storage.type` and `db.sync`
(the settings that decide its crash result, #748 test 8).

Results: `results/<run-id>/spool.csv` (schema `compare_common.schema`),
`kills.csv`, `environment.json`, and `logs/` (each run's tool log, tap trace,
generator state). `results/` runs are committed by hand in a data PR; nothing
here commits.
"""
from __future__ import annotations

import argparse
import copy
import json
import os
import re
import sys
import tempfile
import time
import urllib.request
from collections.abc import Callable
from typing import Any, NamedTuple

HERE = os.path.dirname(os.path.realpath(__file__))
BENCH = os.path.dirname(HERE)
REPO = os.path.dirname(BENCH)
if BENCH not in sys.path:
    sys.path.insert(0, BENCH)

from compare_common import (  # noqa: E402
    capacity,
    cgroup,
    checker,
    docker_api,
    environment,
    kills,
    lab,
    registry,
    row_evidence,
    runner,
    schema,
    store,
)
from compare_common import plan as plans  # noqa: E402
from kafka_compare import stats  # noqa: E402
from spool_compare import unmatched  # noqa: E402
from spool_compare.kind import KIND, LIVE_CELLS, RENAME_CELLS  # noqa: E402

COMPOSE = os.path.join(HERE, "compose.yml")
RESULTS = os.path.join(HERE, "results")
BUCKET = "bench"
TOOLS = "benchmarks/spool_compare/tools"
CONFIGS = {
    "fluent-bit": {"durable": f"{TOOLS}/fluent-bit/durable.conf",
                   "durable-active": f"{TOOLS}/fluent-bit/durable-active.conf"},
    "vtop": {"strong": f"{TOOLS}/vtop/strong.yaml", "strong-active": f"{TOOLS}/vtop/strong-active.yaml",
             "whole-file-active": f"{TOOLS}/vtop/whole-file-active.yaml"},
    "vector": {"acks": f"{TOOLS}/vector/acks.yaml", "disk-buffer": f"{TOOLS}/vector/disk-buffer.yaml",
               "acks-active": f"{TOOLS}/vector/acks-active.yaml"},
    "otel-collector": {"file-storage": f"{TOOLS}/otel-collector/file-storage.yaml"},
}
# A cell a profile runs with a file of its own: the same settings, another `path`. Fluent Bit's page rules out a
# pattern that matches rotated files, and only these cells can follow it: they start on an empty spool, while every
# other cell's backlog is in rotated files before the tool starts.
CELL_CONFIGS = {
    "fluent-bit": {"durable": {cell: f"{TOOLS}/fluent-bit/durable-live.conf" for cell in LIVE_CELLS}},
}
PREFIX = {"fluent-bit": "fluent-bit", "vtop": "vtop", "vector": "vector", "otel-collector": "otel",
          "control": "control"}
TELEMETRY = {
    "vtop": "no usage reporting; OpenTelemetry export off (OTEL_SDK_DISABLED=true, no endpoint set)",
    "vector": "no usage reporting; API server off (api.enabled: false)",
    "fluent-bit": "no usage reporting; HTTP monitoring server off (http_server off)",
    "otel-collector": "no usage reporting; own metrics off (service.telemetry.metrics.level: none)",
}
DEVIATIONS = [
    "VTOP stores each line as read (newline-framed syslog, gzip); Vector and Fluent Bit wrap each line in a JSON "
    "object (their documented JSON output). The checker reads the id token in either form; object sizes and "
    "MiB/s are of SOURCE bytes, so the wrapping does not change them (rule 15).",
    "Fluent Bit's S3 output has no byte-and-age pair identical to the others': `total_file_size 32M` and "
    "`upload_timeout 60s` are the closest documented settings.",
    "Every tool reads the active file and its rotated names (`app.log*`): a backlog is written across rotated "
    "files before the tool starts. Rotated names are `app.log.<k>`, k never reused, never deleted. The live cells "
    "start on an empty spool, and there Fluent Bit reads `app.log` alone: its documentation says that a pattern "
    "matching rotated files makes it read them again, which is what it does with a copytruncate copy in the other "
    "cells.",
    "Fluent Bit runs with `db.sync full` and `storage.sync full`, not its defaults (`normal`): its documentation "
    "gives `db.sync full` a high I/O performance cost, so its drain rate here is that of its safest settings.",
    "Time to store-visible uses the generator's write time and MinIO's LastModified (milliseconds), both on the "
    "Docker VM's clock.",
]
LAG_GROWTH = 0.05  # the live window's allowed lag growth, a share of its offered lines (stats.sustained's tolerance)
ACTIVE_ONLY = ("Every tool watches `app.log` alone. The harness renames it once, to `app.log.1`, with lines in it that "
               "the tool has not read; no file is rotated by size.")
QUIET_SECONDS = 75  # one 60 s batch age and margin: no new object for this long is quiescence
NEW_OBJECT_SECONDS = 240  # how long a tool has to store its first object after a rename: four batch ages


def deviations(plan: dict[str, Any]) -> list[str]:
    if not any(cell["cell"] in RENAME_CELLS for cell in plan["cells"]):
        return DEVIATIONS
    return [ACTIVE_ONLY if text.startswith("Every tool reads the active file and its rotated names") else text
            for text in DEVIATIONS] + unmatched.settings(plan["systems"])


def log(message: str) -> None:
    lab.log("spool-compare", message)


# ------------------------------------------------------------------ configs


def durability_settings(system: str, text: str) -> dict[str, str]:
    """The settings that decide a tool's crash result, as its configuration file states them (#748 test 8)."""
    def find(pattern: str) -> str:
        match = re.search(pattern, text, re.M)
        return match.group(1) if match else ""

    if system == "fluent-bit":
        return {"storage.type": find(r"^\s*storage\.type\s+(\S+)"), "db.sync": find(r"^\s*db\.sync\s+(\S+)"),
                "storage.sync": find(r"^\s*storage\.sync\s+(\S+)"),
                "storage.checksum": find(r"^\s*storage\.checksum\s+(\S+)"),
                "retry_limit": find(r"^\s*retry_limit\s+(\S+)"), "db": find(r"^\s*db\s+(\S+)")}
    if system == "vector":
        return {"fingerprint.strategy": find(r"^\s*strategy:\s*(\S+)"),
                "buffer.type": find(r"^\s{6}type:\s*(memory|disk)\s*$"),
                "acknowledgements.enabled": find(r"acknowledgements:\s*\n\s*enabled:\s*(\S+)")}
    if system == "vtop":
        return {"require_strong_verification": find(r"^\s*require_strong_verification:\s*(\S+)")}
    if system == "otel-collector":
        return {"file_storage.fsync": find(r"^\s*fsync:\s*(\S+)"), "sending_queue.storage": find(r"storage:\s*(\S+)")}
    return {}


def record_durability(configs: dict[str, dict[str, dict[str, str]]]) -> dict[str, dict[str, dict[str, str]]]:
    """{system: {profile: settings}}; refuses a Fluent Bit config that does not state both deciding settings."""
    out: dict[str, dict[str, dict[str, str]]] = {}
    for system, profiles in configs.items():
        for profile, recorded in profiles.items():
            settings = durability_settings(system, recorded["text"])
            if system == "fluent-bit" and not (settings.get("storage.type") and settings.get("db.sync")):
                raise SystemExit(f"{recorded['path']} does not state storage.type and db.sync; they decide Fluent "
                                 "Bit's crash result and must be visible in the environment block (#748 test 8)")
            out.setdefault(system, {})[profile] = settings
    return out


def config_path(system: str, profile: str, cell: str = "") -> str | None:
    """The file (repo-relative) a profile runs with in a cell: the cell's own, else the profile's."""
    own = CELL_CONFIGS.get(system, {}).get(profile, {})
    return own.get(cell) or CONFIGS.get(system, {}).get(profile)


def configs_of(plan: dict[str, Any]) -> tuple[dict[str, dict[str, str]], dict[str, dict[str, dict[str, str]]]]:
    """What `environment.record_configs` takes for a plan: each system's profiles, and the files of the cells it runs
    that have their own."""
    named = {cell["cell"] for cell in plan["cells"]}
    cells = {system: {profile: {cell: path for cell, path in own.items() if cell in named}
                      for profile, own in CELL_CONFIGS.get(system, {}).items()} for system in plan["systems"]}
    return {system: dict(CONFIGS[system]) for system in plan["systems"]}, cells


def require_config(system: str, profile: str, cell: str = "") -> str:
    """The committed configuration file of a profile in a cell; a missing one is a refused row, never a weaker
    stand-in."""
    rel = config_path(system, profile, cell)
    if not rel or not os.path.isfile(os.path.join(REPO, rel)):
        raise runner.CellRefused(f"{system} profile {profile}: its documented-best configuration "
                                 f"({rel or 'none registered'}) cannot be written, so it is not run; no weaker "
                                 "configuration is substituted (#748 test 9)")
    return os.path.join(REPO, rel)


# ---------------------------------------------------------------- the lab


class Lab(lab.ToolLives):
    """One Compose project: the store, the generator, one tool, and in crash cells the tap."""

    def __init__(self, project: str, system: str, config: str, *, vtop_image: str, tap: bool, logs: str,
                 cpus: str, memory: str):
        self.project, self.system, self.tap = project, system, tap
        self.env = {"VTOP_IMAGE": vtop_image, "TOOL_CONFIG": config, "BENCH_DIR": BENCH, "RUN_LOGS": logs,
                    "TOOL_CPUS": cpus, "TOOL_MEMORY": memory, "STORE_ALIAS": "minio-real" if tap else "minio",
                    "DOCKER_SOCKET": "/var/run/docker.sock", "HARNESS_IMAGE": lab.HARNESS_IMAGE}
        self.profiles = ["--profile", system] + (["--profile", "tap"] if tap else [])
        self.ports: dict[str, int] = {}
        self.polls = 0  # the harness's own listings, taken out of the store's request counts
        self.files = [COMPOSE]
        subnet = os.environ.get("VTOP_LAB_SUBNET")
        if subnet:
            # A host whose Docker address pools are used up (many projects' networks) can still give
            # the lab an explicit subnet. One project runs at a time, so one subnet is enough.
            override = os.path.join(logs, "compose.subnet.yml")
            with open(override, "w", encoding="utf-8") as handle:
                handle.write(f"networks:\n  lab:\n    ipam:\n      config:\n        - subnet: \"{subnet}\"\n")
            self.files.append(override)

    def compose(self, *args: str, timeout: float = 600, check: bool = True):
        return lab.compose(self.project, self.files, *self.profiles, *args, env=self.env, timeout=timeout,
                           check=check)

    def port(self, service: str, inner: int) -> int:
        key = f"{service}:{inner}"
        if key not in self.ports:
            out = self.compose("port", service, str(inner)).stdout.strip()
            self.ports[key] = int(out.rsplit(":", 1)[1])
        return self.ports[key]

    def up_base(self) -> None:
        self.compose("up", "-d", "--wait", "store")
        self.compose("run", "--rm", "volume-init")
        services = ["generator"] + (["tap"] if self.tap else [])
        self.compose("up", "-d", *services)
        self.mc(f"mc mb --ignore-existing lab/{BUCKET}")
        _wait(lambda: self._http("generator", 9400, "/state", None) is not None, 60, "the generator")

    def mc(self, script: str) -> str:
        return self.compose("exec", "-T", "store", "sh", "-c", script).stdout

    def _http(self, service: str, inner: int, path: str, body: dict | None, timeout: float = 600) -> Any:
        url = f"http://127.0.0.1:{self.port(service, inner)}{path}"
        data = None if body is None else json.dumps(body).encode()
        request = urllib.request.Request(url, data=data, method="GET" if body is None else "POST",
                                         headers={"Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(request, timeout=timeout) as response:
                raw = response.read()
        except OSError:
            return None
        text = raw.decode()
        return json.loads(text) if text.startswith(("{", "[")) else text

    def gen(self, path: str, body: dict | None = None) -> Any:
        # A 4 GiB backlog is written in one request: allow it an hour.
        answer = self._http("generator", 9400, path, body, timeout=3600)
        if answer is None:
            raise RuntimeError(f"generator {path} did not answer")
        return answer

    def tap_ctl(self, path: str, body: dict | None = None) -> Any:
        answer = self._http("tap", 9300, path, body, timeout=30)
        if answer is None:
            raise RuntimeError(f"tap {path} did not answer")
        return answer

    def container(self) -> str:
        return self.compose("ps", "-a", "-q", self.system).stdout.strip()

    def create_tool(self) -> str:
        """Create the tool's container without starting it, so a kill can be armed and the cgroup sampled
        before the tool can issue a single request or spend a cycle."""
        self.compose("up", "--no-start", self.system)
        return self.container()

    def start_tool(self) -> float:
        """Start the created tool; a tool that exits at start is a refused row with its own error.

        Exit 137 is SIGKILL: a K1 or K2 kill the tap fired during the first seconds, not a failed start."""
        started = time.time()
        self.compose("start", self.system)
        time.sleep(3)
        state = lab.container_exit(self.container())
        if not state["running"] and state["exit_code"] != 137:
            raise runner.CellRefused(f"{self.system} exited {state['exit_code']} at start: "
                                     f"{lab.logs_tail(self.container(), 15)}")
        return started

    def running(self) -> bool:
        name = self.container()
        return bool(name) and bool(lab.container_exit(name)["running"])

    def kill(self) -> float:
        docker_api.kill(self.container())
        return time.time()

    def stop_tool(self) -> None:
        self.compose("stop", "-t", "30", self.system)
        self.end_of_life()  # a restart forgets how this life ended

    def freeze_tool(self) -> None:
        self.compose("pause", self.system)

    def frozen(self) -> bool:
        return lab.sh(["docker", "inspect", "-f", "{{.State.Paused}}", self.container()]).stdout.strip() == "true"

    def thaw_tool(self) -> None:
        self.compose("unpause", self.system)

    def restart_tool(self) -> float:
        self.compose("start", self.system)
        return time.time()

    def listing(self, prefix: str) -> list[dict[str, Any]]:
        self.polls += 1
        out = self.mc(f"mc ls --json --recursive lab/{BUCKET}/{prefix}/ || true")
        return [entry for entry in (json.loads(line) for line in out.splitlines() if line.strip())
                if entry.get("type") == "file"]

    def snapshot(self, prefix: str, out_dir: str) -> checker.Snapshot:
        inner = "/tmp/snap"
        lines = store.snapshot_commands("", BUCKET, prefix, inner)
        self.mc(f"rm -rf {inner} && " + " && ".join(lines))
        self.compose("cp", f"store:{inner}/.", out_dir)
        listing = checker.read_json_lines(os.path.join(out_dir, "listing.jsonl"))
        incomplete = [entry.get("key", "") for entry in checker.read_json_lines(
            os.path.join(out_dir, "incomplete.jsonl")) if entry.get("key")]
        return checker.snapshot_from_dir(os.path.join(out_dir, "objects"), listing, incomplete)

    def request_counts(self) -> dict[str, float]:
        url = f"http://127.0.0.1:{self.port('store', 9000)}/minio/v2/metrics/cluster"
        with urllib.request.urlopen(url, timeout=30) as response:
            return store.request_counts(response.read().decode())

    def save_logs(self, out_dir: str) -> None:
        os.makedirs(out_dir, exist_ok=True)
        name = self.container()
        if name:
            text = lab.sh(["docker", "logs", name], check=False)
            with open(os.path.join(out_dir, f"{self.system}.log"), "w", encoding="utf-8") as handle:
                handle.write(text.stdout + text.stderr)
        state = self._http("generator", 9400, "/state", None, timeout=10)
        with open(os.path.join(out_dir, "generator-state.json"), "w", encoding="utf-8") as handle:
            json.dump(state, handle, indent=1)

    def down(self) -> None:
        self.compose("unpause", self.system, timeout=60, check=False)  # a run that ended while its tool was frozen
        self.compose("down", "-v", "--remove-orphans", timeout=300, check=False)


def _wait(predicate: Callable[[], bool], seconds: float, what: str, interval: float = 1.0) -> None:
    deadline = time.time() + seconds
    while time.time() < deadline:
        if predicate():
            return
        time.sleep(interval)
    raise RuntimeError(f"{what} was not ready within {seconds:.0f} s")


def quiesce(listing: Callable[[], list[dict[str, Any]]], running: Callable[[], bool], *, quiet: float,
            timeout: float, clock: Callable[[], float] = time.time, sleep: Callable[[float], None] = time.sleep,
            poll: float = 5.0) -> list[dict[str, Any]]:
    """Wait until the prefix has at least one object and no new object for `quiet` seconds.

    A tool that exits meanwhile is a failed row, with no retry (rule 18)."""
    deadline = clock() + timeout
    last_shape, changed = None, clock()
    while True:
        entries = listing()
        shape = (len(entries), sum(int(e.get("size", 0)) for e in entries))
        if shape != last_shape:
            last_shape, changed = shape, clock()
        if entries and clock() - changed >= quiet:
            return entries
        if not running():
            raise runner.ToolFailed("the tool exited before the run reached quiescence")
        if clock() > deadline:
            raise runner.ToolFailed(f"no quiescence within {timeout / 60:.0f} minutes ({shape[0]} objects)")
        sleep(poll)


# ------------------------------------------------------------ cell drivers


def run_k4(point: kills.KillPoint, started_at: float, rotate: Callable[[], Any], kill: Callable[[], float],
           clock: Callable[[], float] = time.time, sleep: Callable[[float], None] = time.sleep
           ) -> tuple[float, float]:
    """K4: rotate the active file `at_seconds` after the tool's (re)start, then kill `window_ms` after the
    rotation returned. Returns (rotated_at, killed_at); the kill never precedes the rotation."""
    wait = started_at + float(point.at_seconds) - clock()
    if wait > 0:
        sleep(wait)
    rotate()
    rotated_at = clock()
    sleep(int(point.window_ms) / 1000.0)
    return rotated_at, kill()


def down_while_rotating(running: Callable[[], bool], stop: Callable[[], None], rotate: Callable[[], Any],
                        write: Callable[[], Any], start: Callable[[], Any], rotations: int = 2) -> int:
    """Stop the tool, rotate `rotations` times with lines written after each, start it again.

    Refuses the run (CellRefused) if the tool is running at any rotation: the cell
    measures rotations that happened while the tool was down, nothing else (#748 test 7)."""
    stop()
    for index in range(rotations):
        if running():
            raise runner.CellRefused(f"the tool was running at rotation {index + 1} of a down-while-rotating run; "
                                     "the run does not measure what the cell names")
        rotate()
        write()
    if running():
        raise runner.CellRefused("the tool was running before its restart in a down-while-rotating run")
    start()
    return rotations


class Runner:
    lab_class: type[Lab] = Lab  # the proof of the rename cells plants a lab that does not hold its tool

    def __init__(self, args: argparse.Namespace, env: dict[str, Any], run_dir: str, vtop_image: str):
        self.args, self.env, self.run_dir, self.vtop_image = args, env, run_dir, vtop_image
        self.tag = lab.run_tag(env["run_id"])
        self.index = 0
        self.kill_log = kills.KillLog(os.path.join(run_dir, "kills.csv"), env["run_id"])

    def describe(self, item: plans.Planned) -> dict[str, str]:
        reg = registry.load()
        entry = registry.product(reg, item.system)
        image = self.vtop_image if item.system == "vtop" else entry.get("image", "")
        recorded = schema.recorded_config(self.env["configs"], item.system, item.profile, item.cell)
        version = self.env["comparable"]["vtop_commit"][:12] if item.system == "vtop" else entry["version"]
        return {"system_version": version,
                "image_digest": self.env["comparable"]["images"].get(item.system, image),
                "config_sha256": recorded.get("sha256", "")}

    def execute(self, item: plans.Planned) -> dict[str, Any]:
        config = require_config(item.system, item.profile, item.cell)
        reason = self.smoke_failed(item)
        if reason:
            raise runner.CellRefused(reason)
        return self.run_item(item, config)

    def run_item(self, item: plans.Planned, config: str) -> dict[str, Any]:
        self.index += 1
        key = "-".join(item.key(KIND.variant_columns))
        logs = os.path.join(self.run_dir, "logs", key)
        os.makedirs(logs, exist_ok=True)
        tap = item.cell in ("crash-K1", "crash-K2")
        project = f"vtop748-{self.tag}-{self.index}"
        tool = self.lab_class(project, item.system, config, vtop_image=self.vtop_image, tap=tap, logs=logs,
                              cpus=self.args.tool_cpus, memory=self.args.tool_memory)
        p = item.params
        tool.down()
        try:
            tool.up_base()
            tool.gen("/setup", {"source": item.variant["source"], "rotation": item.variant["rotation"],
                                "seed": int(p.get("seed", 748)), "tag": self.tag,
                                "line_bytes": int(p.get("line_bytes", 200)),
                                "rotate_bytes": int(p.get("rotate_bytes", 64 * 2**20))})
            out = self._cell(item, tool, logs)
            out["note"] = "; ".join(filter(None, (out.get("note"), tool.exit_note())))
            return {**out, "memory_kills": tool.memory_kills}
        except runner.ToolFailed as exc:
            raise runner.ToolFailed(f"{exc} ({lab.exit_note(tool.container())})") from exc
        finally:
            self.kill_log.write()  # a failed run's kills too, with no gap
            try:
                tool.save_logs(logs)
            except (OSError, RuntimeError) as exc:  # best effort: never hide the run's own error
                log(f"could not save the logs of {project}: {exc}")
            finally:
                tool.down()

    def _wait_fired(self, tool: Lab, prefix: str, fired: int, timeout: float) -> bool:
        """Wait for the tap's next kill; give up when the tool has gone quiet (no new object for the quiet
        period) or the cell's timeout passes: a trigger past the tool's last PUT can never fire."""
        deadline = time.time() + timeout
        shape, changed = None, time.time()
        while time.time() < deadline:
            if len(tool.tap_ctl("/state")["fired"]) > fired:
                return True
            entries = tool.listing(prefix)
            now = (len(entries), sum(int(e.get("size", 0)) for e in entries))
            if now != shape:
                shape, changed = now, time.time()
            elif time.time() - changed >= QUIET_SECONDS:
                return False
            time.sleep(2)
        return False

    def smoke_failed(self, item: plans.Planned) -> str | None:
        """Why a system's smoke did not pass in this run, if it did not: nothing is timed or crashed before it
        passes (#748). None when the smoke passed or this run has no smoke for the system and profile."""
        if item.cell == "smoke":
            return None
        path = os.path.join(self.run_dir, f"{KIND.name}.csv")
        if not os.path.exists(path):
            return None
        smokes = [row for row in schema.read_rows(path, KIND)
                  if row["cell"] == "smoke" and row["system"] == item.system and row["profile"] == item.profile]
        bad = [row for row in smokes if row["status"] != "ok"]
        if bad:
            return (f"{item.system} {item.profile} did not pass its smoke ({bad[0]['source']}/{bad[0]['rotation']}: "
                    f"{bad[0]['status']}, {bad[0]['note'][:160]}); nothing is timed or crashed before it does")
        return None

    def _rename(self, item: plans.Planned, tool: Lab, prefix: str, logs: str, timeout: float) -> range:
        """The rename of `rename-while-running` and `rename-while-stopped`; returns the lines that were unread."""
        p, source = item.params, item.variant["source"]
        third, line_bytes = int(p["records"]) // 3, int(p.get("line_bytes", 200)) + 1
        quiet = float(p.get("quiet_seconds", QUIET_SECONDS))
        with open(tool.env["TOOL_CONFIG"], encoding="utf-8") as handle:
            unmatched.check_patterns(handle.read(), source, f"{unmatched.ACTIVE}.1")
        before = quiesce(lambda: tool.listing(prefix), tool.running, quiet=quiet, timeout=timeout)
        hold, held, release = (
            (tool.freeze_tool, tool.frozen, tool.thaw_tool) if item.cell == "rename-while-running"
            else (tool.stop_tool, lambda: not tool.running(), tool.restart_tool))
        unread, event = unmatched.rename_with_unread(
            hold, held, release, lambda count: int(tool.gen("/backlog", {"count": count})["next_seq"]),
            lambda: tool.gen("/rotate", {}), int(p.get("unread", third)), third)
        with open(os.path.join(logs, "rename.json"), "w", encoding="utf-8") as handle:
            json.dump({"unread": [unread.start, unread.stop], "event": event}, handle, indent=1)
        unmatched.check_rename(event, unread, line_bytes)
        # Quiet counts from the first object after the rename: a tool that uploads once a minute is quiet until then.
        # A tool that stores nothing more at all is judged on what it left out.
        _until(lambda: len(tool.listing(prefix)) > len(before), NEW_OBJECT_SECONDS, 2)
        return unread

    def _cell(self, item: plans.Planned, tool: Lab, logs: str) -> dict[str, Any]:
        p = item.params
        records = int(p.get("records", 0))
        timeout = float(p.get("timeout_minutes", 30)) * 60
        prefix = PREFIX[item.system]
        out: dict[str, Any] = {}
        rotations_by_harness = 0
        live_cell = item.cell in LIVE_CELLS
        if live_cell:
            rate = live_rate(self.run_dir, item, float(p.get("live_fraction", 0.5)), p.get("rate"),
                             live_participants(self.env.get("plan") or {}))
            p = dict(p, rate=rate)
            able = float(tool.gen("/probe", {})["per_second"])
            reason = capacity.refusal(rate, able, "lines")
            if reason:
                raise runner.CellRefused(reason)
            out["note"] = capacity.note(rate, able, "lines")
            written: list[tuple[int, float]] = []
        else:
            preload = records // 3 if item.cell in ("down-while-rotating", *RENAME_CELLS) else records
            tool.gen("/backlog", {"count": preload})
        kind = item.cell.split("-")[1] if item.cell.startswith("crash-") else ""
        points = []
        if kind:
            points = kills.schedule(int(p.get("kill_seed", 748)), kind, item.repetition,
                                    int(p.get("kills_per_run", 3)), n_range=tuple(p.get("n_range", (2, 12))),
                                    seconds_range=tuple(p.get("seconds_range", (5.0, 40.0))))
        container = tool.create_tool()
        if kind in ("K1", "K2"):
            # Armed before the container's first life can send a request (review of #908).
            tool.tap_ctl("/reset", {})
            tool.tap_ctl("/arm", {"kind": kind, "n": points[0].n, "container": container})
        before = tool.request_counts() if not live_cell else None
        # Sampled from before the start: the drain window opens at the start, and the CPU baseline must too.
        sampler = cgroup.Sampler(container, docker_api.stats)
        with sampler:
            started = tool.start_tool()
            if live_cell:
                seconds = float(p.get("warmup_seconds", 120)) + float(p.get("measure_seconds", 600))
                tool.gen("/live", {"rate": p["rate"], "seconds": seconds})
                _wait(lambda: not tool.gen("/state").get("live_running"), seconds + 120, "the live writer", 5)
                written, offered = offered_load(tool, p, started)
                out["note"] += "; " + capacity.wrote(offered, "lines")
            if kind:
                life = started
                fired = 0
                for index, point in enumerate(points):
                    if kind in ("K1", "K2"):
                        if not self._wait_fired(tool, prefix, fired, timeout):
                            break  # the tool went idle before its Nth PUT: fewer kills, recorded as such
                        event = tool.tap_ctl("/state")["fired"][-1]
                        killed_at, delay = event["killed_at"], event["kill_delay_ms"]
                    elif kind == "K3":
                        wait = life + float(point.at_seconds) - time.time()
                        if wait > 0:
                            time.sleep(wait)
                        killed_at, delay = tool.kill(), ""
                    else:
                        _rotated, killed_at = run_k4(point, life, lambda: tool.gen("/rotate", {}), tool.kill)
                        rotations_by_harness += 1
                        delay = ""
                        tool.gen("/backlog", {"count": max(records // 10, 1)})
                    fired += 1
                    last = lab.last_log_line(container)
                    _until(lambda: not tool.running(), 30)
                    tool.end_of_life()
                    if kind in ("K1", "K2"):
                        # The restarted life counts its PUTs from zero, and its trigger is armed before it starts.
                        tool.tap_ctl("/reset", {})
                        if index + 1 < len(points):
                            tool.tap_ctl("/arm", {"kind": kind, "n": points[index + 1].n, "container": container})
                    starting = time.time()
                    life = tool.restart_tool()
                    self.kill_log.add(item, point, kind, killed_at, delay, starting, life, last)
                if fired == 0:
                    raise runner.ToolFailed(f"no {kind} kill fired: the tool went idle before the first trigger")
                out["kills"] = fired
                out["kills_planned"] = len(points)
                if fired < len(points):
                    out["note"] = (f"{fired} of {len(points)} planned kills: the tool went idle before the next "
                                   "trigger, so this run is left out of comparative totals")
            elif item.cell == "down-while-rotating":
                quiesce(lambda: tool.listing(prefix), tool.running, quiet=QUIET_SECONDS, timeout=timeout)
                third = records // 3
                rotations_by_harness = down_while_rotating(
                    tool.running, tool.stop_tool, lambda: tool.gen("/rotate", {}),
                    lambda: tool.gen("/backlog", {"count": third}), tool.restart_tool)
            elif item.cell in RENAME_CELLS:
                unread = self._rename(item, tool, prefix, logs, timeout)
            entries = quiesce(lambda: tool.listing(prefix), tool.running,
                              quiet=float(p.get("quiet_seconds", QUIET_SECONDS)), timeout=timeout)
            ended = time.time()
        after = tool.request_counts() if before is not None else None
        harness_requests = None
        if before is not None:
            # The harness's own listings (quiescence polling) hit the same store whose counters are the tool's
            # request cost. One idle listing is measured now; the polls are taken out at that price. The price
            # of a poll grows with the objects listed, so this is an upper bound on the harness's share and the
            # tool's LIST count can be understated, never inflated by the run's length (review of #908).
            idle_before = tool.request_counts()
            tool.listing(prefix)
            tool.polls -= 1
            unit = store.requests_by_method(idle_before, tool.request_counts())
            harness_requests = {method: unit[method] * tool.polls for method in unit}
        state = tool.gen("/state")
        expected = range(0, int(state["next_seq"]))
        snap = tool.snapshot(prefix, tempfile.mkdtemp(prefix="snap-", dir=logs))
        result = checker.check(snap, expected, self.tag, is_metadata=is_metadata)
        out["evidence_sha256"], archived = row_evidence.write_ids(
            logs, snap, result, tag=self.tag, is_metadata=is_metadata, manifests=item.system == "vtop", prefix=prefix,
            moments=self.kill_log.moments)
        self.kill_log.before("records_archived_before", archived)
        cut = row_evidence.write_lists(logs, self.tag, result)
        out.update({"records_expected": result.expected, "records_present": result.present_unique,
                    "gaps": result.gaps, "duplicates": result.duplicates, "torn_objects": result.torn_objects,
                    "orphan_objects": result.orphan_objects, "unexpected": result.unexpected})
        if item.cell in RENAME_CELLS:
            missing = checker.check(snap, unread, self.tag).gaps
            out["rotations"] = len(state.get("rotations", []))
            out["note"] = unmatched.note(item.system, item.cell,
                                         unmatched.Seen(len(unread), missing, result.gaps - missing))
        if item.cell in ("crash-K4-rotation", "down-while-rotating"):
            out["rotations"] = len(state.get("rotations", []))
        if cut:
            out["note"] = "; ".join(filter(None, (out.get("note"), cut)))
        if self.kill_log.lives:
            out["seconds_to_first_object_after_restart"] = self.kill_log.first_object(entries)
        if item.cell == "smoke" and (result.gaps or result.duplicates or result.torn_objects or result.unexpected):
            raise runner.ToolFailed(f"smoke: {result.gaps} gaps, {result.duplicates} duplicates, "
                                    f"{result.torn_objects} torn, {result.unexpected} unexpected; the tool is not "
                                    "timed (sample gaps: " + ",".join(map(str, result.gap_sample[:5])) + ")")
        line_bytes = int(p.get("line_bytes", 200)) + 1
        if item.cell == "drain":
            last = max(checker.parse_time(e["lastModified"]) for e in entries)
            window = max(last - started, 1e-3)
            source_bytes = result.present_unique * line_bytes
            # CPU and RSS over the window throughput is reported for (to the last object's LastModified), not
            # to `ended`, which also holds the quiescence wait: a tool's idle polling after the last object
            # would otherwise be ranked as drain cost (review of #908).
            usage = cgroup.window(sampler.samples, started, usage_end(started, window, ended, sampler.interval))
            gib = source_bytes / 2**30
            counts = store.requests_by_method(before, after)
            counts = without_harness(counts, harness_requests)
            per = store.per_gib(counts, source_bytes)
            sizes = result.object_sizes or [0]
            out.update({"window_seconds": f"{window:.1f}", "lines_per_sec": f"{result.present_unique / window:.1f}",
                        "mib_per_sec": f"{source_bytes / 2**20 / window:.2f}", "source_bytes": source_bytes,
                        "cpu_seconds": f"{usage.cpu_seconds:.2f}", "cpu_seconds_per_gib":
                        f"{usage.cpu_seconds / gib:.2f}", "peak_rss_sampled_bytes": usage.peak_rss_sampled_bytes,
                        "put_per_gib": f"{per['PUT']:.2f}", "get_per_gib": f"{per['GET']:.2f}",
                        "head_per_gib": f"{per['HEAD']:.2f}", "list_per_gib": f"{per['LIST']:.2f}",
                        "other_per_gib": f"{per['POST'] + per['DELETE'] + per['OTHER']:.2f}",
                        "objects": result.data_objects, "object_size_p50_bytes": int(stats.percentile(sizes, 50)),
                        "object_size_p99_bytes": int(stats.percentile(sizes, 99))})
        if live_cell:
            warmup, measure = float(p.get("warmup_seconds", 120)), float(p.get("measure_seconds", 600))
            warm, _end = window_bounds(started, warmup, measure)
            lags = [(result.first_visible[seq] - at) * 1000 for seq, at in written
                    if at >= warm and seq in result.first_visible] if item.cell == "live" else []
            progress = live_progress(written, result.first_visible, started, warmup, measure)
            out.update({"offered_rate": p["rate"], "achieved_rate": f"{progress.visible_rate:.1f}",
                        # The rate the SINK kept up with (lines that became store-visible in the window), not what
                        # the open-loop writer logged. A tool that lost lines, or that falls behind and drains
                        # after the window, is not sustaining the offered rate (reviews of #908 and #925).
                        "sustained": "true" if live_sustained(float(p["rate"]), progress, measure, result.gaps)
                        else "false",
                        "visible_p50_ms": f"{stats.percentile(lags, 50):.0f}" if lags else "",
                        "visible_p99_ms": f"{stats.percentile(lags, 99):.0f}" if lags else ""})
        if sampler.errors:
            out["note"] = "; ".join(filter(None, (out.get("note"),
                f"{len(sampler.errors)} cgroup samples failed: {sampler.errors[0][:120]}")))
        return out


def is_metadata(key: str) -> bool:
    """VTOP's manifest and receipt objects: written beside each batch, never lines."""
    return key.endswith((".manifest.json", ".receipt.json"))


def rename_problems(run_dir: str) -> list[str]:
    """The rename cells of a run that gave no result: such a run is never a pass."""
    path = os.path.join(run_dir, f"{KIND.name}.csv")
    rows = schema.read_rows(path, KIND) if os.path.exists(path) else []
    return [f"{'/'.join(schema.row_key(row, KIND))}: {row['status']}, {row['note'][:300]}" for row in rows
            if row["cell"] in RENAME_CELLS
            and unmatched.verdict(row["status"], row["gaps"] or -1, row["note"]) == unmatched.NONE]


def usage_end(started: float, window: float, ended: float, interval: float) -> float:
    """Where the drain cell's resource window ends: the throughput window's end, but never before two
    samples can fit in it, and never after the run."""
    return min(ended, started + max(window, 2 * interval))


def without_harness(counts: dict[str, int], harness: dict[str, int]) -> dict[str, int]:
    """The tool's request counts: the store's, less the harness's own polling, never below zero."""
    return {method: max(0, counts[method] - harness.get(method, 0)) for method in counts}


class LiveProgress(NamedTuple):
    """What the sink did during the live cell's measured window, from when objects became store-visible."""
    visible_rate: float  # lines a second that became visible in the store over the window
    lag_start: int       # lines written but not yet visible, when the window opened
    lag_end: int         # the same, when it closed


def window_bounds(started: float, warmup: float, measure: float) -> tuple[float, float]:
    """The measured window's start and end, in epoch seconds: `warmup` after the tool's start."""
    return started + warmup, started + warmup + measure


def offered_load(tool: Lab, p: dict[str, Any], started: float) -> tuple[list[tuple[int, float]], float]:
    """What the live writer logged, (seq, epoch seconds), and the lines a second it wrote in the measured window.
    Refused, right after the load, when that is short of the plan's rate: the row would name a load that was not
    offered, and the wait for quiescence would only make the refusal later."""
    written = [(int(seq), float(at)) for seq, at in
               (line.split(",") for line in str(tool.gen("/written")).splitlines() if line)]
    measure = float(p.get("measure_seconds", 600))
    warm, end = window_bounds(started, float(p.get("warmup_seconds", 120)), measure)
    offered = sum(1 for _seq, at in written if warm <= at < end) / measure
    reason = capacity.short(p["rate"], offered, "lines")
    if reason:
        raise runner.CellRefused(reason)
    return written, offered


def live_progress(written: list[tuple[int, float]], first_visible: dict[int, float], started: float, warmup: float,
                  measure: float) -> LiveProgress:
    """The sink's progress over the measured window: `written` is (seq, epoch seconds) from the writer's log and
    `first_visible` the store's LastModified of the first object holding each line (the checker's).

    The writer is open-loop, so its log says what was OFFERED, never what the tool delivered; a tool that writes
    half the offer to the store in the window and drains the rest afterwards must not look as if it kept up
    (the rule #925 applied to the archive comparison). The rate is the lines that became visible between the
    window's start and end, and the lag is the lines written so far less the lines visible by then. A line that
    never became visible is lag, not progress."""
    start, end = window_bounds(started, warmup, measure)
    visible_at = sorted(first_visible[seq] for seq, _at in written if seq in first_visible)

    def visible(at: float) -> int:
        return sum(1 for stamp in visible_at if stamp <= at)

    def lag(at: float) -> int:
        return sum(1 for _seq, wrote in written if wrote <= at) - visible(at)

    return LiveProgress((visible(end) - visible(start)) / measure, lag(start), lag(end))


def live_sustained(offered: float, progress: LiveProgress, measure: float, gaps: int) -> bool:
    """A live run sustained the offered rate only if the SINK kept up through the measured window and the lines
    were delivered too: lines became visible at the offered rate (within the shared tolerance) and the lag did not
    grow by more than that tolerance of the window's offered lines. A tool that drains its backlog after the
    window ended did not sustain the rate in it."""
    growth = progress.lag_end - progress.lag_start
    return stats.sustained(offered, progress.visible_rate) and growth <= offered * measure * LAG_GROWTH and not gaps


def live_participants(plan: dict[str, Any]) -> dict[str, set[str]]:
    """The profiles each system runs in the plan's live cell: the cell's own list, else the plan's."""
    for cell in plan.get("cells") or []:
        if cell.get("cell") == "live":
            return {system: set(plans.cell_profiles(plan, cell, system)) for system in plan.get("systems") or []}
    return {}


def live_rate(run_dir: str, item: plans.Planned, fraction: float, fixed: Any = None,
              participants: dict[str, set[str]] | None = None) -> float:
    """The live cell's offered rate: `fraction` of the SLOWEST system's median drain rate for the same variant
    in this run (#748: an offer above a tool's capacity measures its queue, not its latency). Only the
    profiles that run the live cell count (`participants`: system -> its live profiles; Vector's `disk-buffer`
    drains but is not offered load, so its rate must not lift the median of a profile that is, review of
    #908). A plan may fix `rate` instead (the smoke and hosted plans, which have no drain cell)."""
    if fixed is not None:
        return float(fixed)
    path = os.path.join(run_dir, f"{KIND.name}.csv")
    rows = schema.read_rows(path, KIND) if os.path.exists(path) else []
    by_system: dict[str, list[float]] = {}
    for row in rows:
        if (row["cell"] == "drain" and row["status"] == "ok" and row["source"] == item.variant["source"]
                and row["rotation"] == item.variant["rotation"] and row["lines_per_sec"]
                and (not participants or row["profile"] in participants.get(row["system"], ()))):
            by_system.setdefault(row["system"], []).append(float(row["lines_per_sec"]))
    if not by_system:
        raise runner.CellRefused("no drain result for this variant in the run, so the live rate cannot be derived; "
                                 "run the drain cell first, or give the plan a fixed `rate`")
    return round(min(stats.median(v) for v in by_system.values()) * fraction, 1)


def _until(predicate: Callable[[], bool], seconds: float, interval: float = 0.5) -> bool:
    deadline = time.time() + seconds
    while time.time() < deadline:
        if predicate():
            return True
        time.sleep(interval)
    return False


# --------------------------------------------------------------------- main


def comparable_block(args: argparse.Namespace, plan: dict[str, Any], vtop_image: str, configs: dict) -> dict:
    reg = registry.load()
    images = {s: registry.product(reg, s).get("image", "") for s in plan["systems"] if s != "vtop"}
    images["vtop"] = lab.image_id(vtop_image) if vtop_image else ""
    facts = environment.host_facts(probe_disk=not args.no_disk_probe)
    facts.update({
        "host_class": plan["host_class"],
        "vtop_commit": environment.engine_commit(),
        "vtop_release": environment.engine_release(),
        "vtop_engine_tree": lab.engine_tree(),
        "tool_limits": f"{args.tool_cpus} CPUs, {args.tool_memory}, no swap",
        "images": images,
        "minio_image": lab.MINIO_IMAGE,
        "harness_image": lab.HARNESS_IMAGE,
        "config_sha256": environment.config_hashes(configs),
    })
    return facts


def check(run_dir: str) -> int:
    try:
        env = schema.read_environment(run_dir)
        rows = schema.read_rows(os.path.join(run_dir, "spool.csv"), KIND)
        problems = schema.check_rows(rows, KIND, env)
        problems += row_evidence.problems(run_dir, rows, KIND.key, env)
        extra, missing = schema.check_completeness(rows, KIND, env["plan"])
    except schema.RunRefused as exc:
        print(f"check refused: {exc}", file=sys.stderr)
        return 2
    expected = len(plans.expected_keys(env["plan"], KIND))
    print(f"{expected - len(missing)} of {expected} expected rows present")
    for problem in problems + extra:
        print(f"problem: {problem}")
    for key in missing:
        print(f"missing: {key}")
    if problems or extra or missing:
        return 2
    return runner.live_verdict(rows, KIND, env["run_id"])


def plan_for(args: argparse.Namespace, recorded: dict[str, Any] | None) -> dict[str, Any]:
    """The plan this invocation runs. A fresh run builds it from the arguments; a resume takes the plan the
    run recorded (its name, its tool selection after `--tools`, its host class), so `--resume <dir>` needs no
    repeated arguments and builds the same environment the run began with. An argument that was repeated and
    disagrees with the record is refused, not silently ignored (review of #908)."""
    wanted_name = "smoke" if args.smoke else args.plan
    wanted_tools = [t.strip() for t in args.tools.split(",") if t.strip()] if args.tools else None
    if recorded is not None:
        plan = copy.deepcopy(recorded.get("plan"))
        if not isinstance(plan, dict):
            raise plans.PlanRefused("cannot resume: environment.json records no plan")
        disagree = []
        if wanted_name and wanted_name != plan.get("name"):
            disagree.append(f"--plan {wanted_name} (recorded: {plan.get('name')})")
        if wanted_tools is not None and set(wanted_tools) != set(plan.get("systems") or []):
            disagree.append(f"--tools {args.tools} (recorded: {','.join(plan.get('systems') or [])})")
        if args.host_class and args.host_class != plan.get("host_class"):
            disagree.append(f"--host-class {args.host_class} (recorded: {plan.get('host_class')})")
        if getattr(args, "plans", None):
            disagree += filter(None, [plans.disagreement(plan, args.plans)])
        if disagree:
            raise plans.PlanRefused("cannot resume with " + "; ".join(disagree) + ": a resume continues the plan "
                                    "the run recorded, so leave these arguments out")
        return plan
    plan = plans.select(plans.load_plans(getattr(args, "plans", None) or os.path.join(HERE, "plans.json")),
                        wanted_name or "smoke")
    if wanted_tools is not None:
        plans.narrow(plan, wanted_tools)
    if args.host_class:
        plan["host_class"] = args.host_class
    return plan


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--plan", default=None, help="a plan in plans.json: smoke (the default), hosted-*, full, "
                        "jan-*; a resume reads the plan the run recorded")
    parser.add_argument("--plans", default=None, metavar="FILE", help="a plans file other than plans.json, for a "
                        "scaled-down plan of your own (a run records the plan it ran, so it is judged against it)")
    parser.add_argument("--smoke", action="store_true", help="the same as --plan smoke")
    parser.add_argument("--tools", default=None, help="comma-separated subset of the plan's systems")
    parser.add_argument("--host-class", choices=plans.HOST_CLASSES, default=None,
                        help="override the plan's host class (laptop for a smoke on a laptop)")
    parser.add_argument("--run-id", default=None)
    parser.add_argument("--resume", default=None, metavar="RUN_ID",
                        help="continue a run from its directory; its plan, tool selection and host class are "
                        "the recorded ones, so none of them is repeated")
    parser.add_argument("--budget-minutes", type=float, default=None)
    parser.add_argument("--cooldown-seconds", type=float, default=None,
                        help="slept between runs; default: the plan's own `cooldown_seconds`, or 0")
    parser.add_argument("--max-hours", type=float, default=30.0)
    parser.add_argument("--tool-cpus", default="2")
    parser.add_argument("--tool-memory", default="2g")
    parser.add_argument("--private", action="store_true")
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--check", default=None, metavar="RUN_DIR")
    parser.add_argument("--results", default=RESULTS)
    parser.add_argument("--no-disk-probe", action="store_true", help="hosted runners: record the disk as not probed")
    parser.add_argument("--rebuild", action="store_true")
    args = parser.parse_args(argv)
    command = environment.command_line("benchmarks/spool_compare/run.py", argv)
    if args.check:
        return check(args.check)
    recorded = None
    if args.resume:
        resume_dir = os.path.join(args.results, lab.check_run_id(args.resume))
        try:
            recorded = schema.read_environment(resume_dir)
        except schema.RunRefused as exc:
            print(f"resume refused: {exc}", file=sys.stderr)
            return 2
        if (recorded.get("comparable") or {}).get("host_disk") == "not probed":
            args.no_disk_probe = True  # a hosted run recorded no disk probe; its resume must not add one
    try:
        plan = plan_for(args, recorded)
        environment.check_host_class(plan, args.host_class)  # a resumed laptop plan too (plan_for kept its class)
        plans.check_plan(plan, KIND)
        print(plans.describe(plan, KIND, args.cooldown_seconds))
        plans.check_budget(plan, KIND, args.max_hours, args.cooldown_seconds)
    except plans.PlanRefused as exc:
        print(f"plan refused: {exc}", file=sys.stderr)
        return 2
    if args.dry_run:
        return 0
    refusal = environment.engine_ref_refusal()
    if refusal:
        print(refusal, file=sys.stderr)
        return 2
    reg = registry.load()
    registry.check(reg)
    for system in plan["systems"]:
        registry.require_runnable(reg, system, private=args.private, use_case="b")
    files, cell_files = configs_of(plan)
    paths = [path for own in files.values() for path in own.values()]
    paths += sorted({path for own in cell_files.values() for cells in own.values() for path in cells.values()})
    drift = environment.config_drift(paths + ["benchmarks/spool_compare/compose.yml"])
    if drift:
        raise SystemExit(f"tool configuration differs from HEAD ({', '.join(drift)}): commit it, so the hash the "
                         "CSV records names a file a reader can find (rule 13)")
    configs = environment.record_configs(files, cells=cell_files)
    durability = record_durability(configs)
    vtop_image = lab.ensure_vtop_image(args.rebuild) if "vtop" in plan["systems"] else ""
    lab.ensure_minio_image()
    lab.ensure_image(lab.HARNESS_IMAGE)
    for system in plan["systems"]:
        if system != "vtop":
            lab.ensure_image(registry.product(reg, system)["image"])
    comparable = comparable_block(args, plan, vtop_image, configs)
    if args.resume:
        run_dir = resume_dir
        env = recorded
        try:
            runner.check_resume(env, comparable)
            kills.check_resume(env)
            env.setdefault("commands", []).append(command)
        except schema.RunRefused as exc:
            print(f"resume refused: {exc}", file=sys.stderr)
            return 2
        environment.save(run_dir, env)  # the command, now: a resume its budget stops saves nothing more
        runner.drop_short(run_dir, KIND, env, log)
    else:
        run_id = lab.check_run_id(args.run_id or lab.new_run_id("spool"))
        run_dir = os.path.join(args.results, run_id)
        os.makedirs(run_dir)
        env = environment.new_environment(KIND.name, run_id, plan, comparable, configs, telemetry={
            s: TELEMETRY[s] for s in plan["systems"]}, private=args.private,
            extra={"durability": durability, "deviations": deviations(plan), "commands": [command], **kills.RECORDED,
                   **row_evidence.RECORDED})
        environment.save(run_dir, env)
    driver = Runner(args, env, run_dir, vtop_image)
    outcome = runner.run_plan(run_dir, KIND, env, driver.describe, driver.execute,
                              budget_minutes=args.budget_minutes,
                              cooldown_seconds=plans.cooldown_of(plan, args.cooldown_seconds), log=log)
    if not outcome.stopped_by_budget:
        env["run_state"] = "complete"
        env["finished_at"] = environment.utc_now()
        environment.save(run_dir, env)
    log(f"{outcome.done} runs done, {outcome.skipped} skipped, {outcome.remaining} remaining; {run_dir}")
    problems = rename_problems(run_dir)
    for problem in problems:
        print(f"no result: {problem}")
    return check(run_dir) or (1 if problems else 0)


if __name__ == "__main__":
    sys.exit(main())
