#!/usr/bin/env python3
"""Run the archive comparison (#746): a Kafka topic to object storage, VTOP, Vector and Kafka Connect S3 (Lenses).

    python3 benchmarks/archive_compare/run.py --plan smoke                 # minutes, any host
    python3 benchmarks/archive_compare/run.py --plan full --dry-run        # the cells and projected hours
    python3 benchmarks/archive_compare/run.py --plan full --budget-minutes 120 --cooldown-seconds 60
    python3 benchmarks/archive_compare/run.py --resume archive-<stamp> --budget-minutes 120
    python3 benchmarks/archive_compare/run.py --check benchmarks/archive_compare/results/archive-<stamp>

Each system run is its own Compose project (`compose.yml`) on fresh volumes: one Apache Kafka node (the source, not
under test), the lab MinIO, the offset sampler, the tool in its limit class, and in crash and fault cells the S3 tap
under the store's name. The seeded producer (`producer.py`) writes the records; the checker (`check_bucket.py`)
reads a snapshot of the bucket and the producer's expected sequence numbers, and never reads a tool's state. The
offset sampler (`commits.py`) turns the broker's own record of every offset commit into the consumer group's lag
and into time to source-committed.

Durations are the plan's (`plans.json`): `smoke` is minutes (CI's nightly and any laptop), `hosted` is the
correctness cells on a hosted runner, `full` is every cell at the sizes #746 names, on the dedicated host, and the
`jan-*` plans are that host's rounds of January 2027. A live cell's warm-up and measured seconds are `warmup_seconds`
and `measure_seconds` in its plan entry; before its tool starts the producer is measured flat out, and a rate above
0.8 of that is a `refused` row (`compare_common.capacity`).

Refused before any Docker work: a plan the kind cannot run, a projection over `--max-hours`, a performance cell on a
hosted host class, a tool configuration that differs from HEAD (the CSV records the hash of what ran, rule 13), and a
product the registry does not let run.

Results: `results/<run-id>/archive.csv` (schema `compare_common.schema`), `kills.csv`, `environment.json`, and
`logs/` (each run's tool log, tap trace, the offset commits, the producer's log, the bucket snapshot). Runs are
committed by hand in a data PR; nothing here commits.
"""
from __future__ import annotations

import argparse
import concurrent.futures
import contextlib
import copy
import csv
import functools
import json
import os
import re
import subprocess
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

from archive_compare import check_bucket, commits, evidence, faults, outage, producer, recreated  # noqa: E402
from archive_compare.kind import CONTROLS, KIND, LIVE_CELLS, LOSS_CELLS  # noqa: E402
from archive_compare.kind import TOOLS as PRODUCTS  # noqa: E402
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
from compare_common import tap as tap_module  # noqa: E402
from kafka_compare import stats  # noqa: E402

COMPOSE = os.path.join(HERE, "compose.yml")
RESULTS = os.path.join(HERE, "results")
BUCKET = "bench"
TOPIC = "bench"
PROBE_TOPIC = "capacity-probe"  # the producer's own capacity is measured here, before the tool starts
STOP_FILE = "stop-producing"  # in the run's logs, where the producer looks for it
TOOLS = {**PRODUCTS, **CONTROLS}  # what a plan can name; a control has no entry in products.toml
CONFIGS = {system: dict(spec["profiles"]) for system, spec in TOOLS.items()}
EXTRA_CONFIGS = {system: dict(spec.get("extra_configs") or {}) for system, spec in TOOLS.items()}
KAFKA_IMAGE = "apache/kafka:4.3.2@sha256:852a0d49fc4e656b022e7f23785411802c9a088c78a7c5e39f33969de9c227a7"
DEVIATIONS = [
    "The record is one JSON object per Kafka value. VTOP and Vector store the value as it came, newline-framed; "
    "Connect (Lenses) parses it with its JSON converter and writes it again, so its bytes may differ and its "
    "content may not. The smoke counts byte-exact and JSON-equal records separately; the checker reads the id token "
    "in either form, and MiB/s is of source bytes (the value as produced), so the framing does not change it "
    "(rule 15).",
    # Vector 0.61.0, `batch.max_bytes`: "This is based on the uncompressed size of the batched events, before they are
    # serialized or compressed." The size of an event, not of its payload: the S3 sink batches with
    # `as_byte_size_config`, which adds up `ByteSizeOf::size_of`, "the in-memory size of this type".
    # https://github.com/vectordotdev/vector/blob/v0.61.0/src/sinks/util/batch.rs#L100-L106
    # https://github.com/vectordotdev/vector/blob/v0.61.0/src/sinks/s3_common/sink.rs#L50-L51
    # https://github.com/vectordotdev/vector/blob/v0.61.0/lib/vector-stream/src/batcher/limiter.rs#L77-L83
    # https://github.com/vectordotdev/vector/blob/v0.61.0/lib/vector-common/src/byte_size_of.rs#L11-L21
    "Object size is set by each tool's documented threshold nearest to 'about 32 MiB or 60 s', and the three count "
    "different bytes: VTOP `batching.max_bytes` the uncompressed payload; Vector `batch.max_bytes` the size of its "
    "events in memory, which includes about 950 bytes an event beside the payload here; Connect (Lenses) `flush.size` "
    "the staged file, which is compressed. So object counts, object sizes and PUTs per GiB are not on an equal "
    "footing. The measured object sizes (p50 and p99) are reported.",
    "Connect's `.temp-upload/` objects (the staging step of its exactly-once commit) and `.indexes/` entries "
    "(its commit-chain bookkeeping) are counted as orphan objects and listed by name, as #746 specifies; the "
    "`.indexes/` entries are permanent by design, so Connect's orphan count has a floor.",
    "Connect's offsets are committed by its worker at `offset.flush.interval.ms` (the 60 s default), so its time "
    "to source-committed includes up to that interval; Vector commits every 5 s by default; VTOP after VERIFIED.",
    "The producer is `kafka-console-producer.sh` (acks=all, linger.ms=5) fed by the seeded generator; the produce "
    "time of a record is the generator's write time, up to 5 ms before the send. Partitions come from the key's "
    "murmur2 hash, the broker's default partitioner, checked against the partition end offsets before a tool starts.",
    "Time to store-visible (MinIO's LastModified, ms), time to source-committed (the broker's stamp on the group's "
    "offset commit) and the producer's write time share the Docker VM's clock; the window start and the kill times "
    "are the harness host's clock, which is the same clock on a Linux host.",
    "Connect runs in standalone mode (one worker, no internal topics); its sink tasks' offsets are committed to the "
    "consumer group, as in distributed mode (#746 open question 2).",
]
CATCH_UP_SECONDS = 900  # a cell scored for loss: a tool that is not done by then has no result, and the job has a limit
NOTICE_SECONDS = 330  # Kafka clients ask for a topic's metadata at least every 5 min by default (recreated-topic)
QUIET_SECONDS = 75  # one 60 s batch age and margin: no new object for this long is quiescence
LAG_GROWTH = 0.05  # the live window's allowed lag growth, a share of its offered records (stats.sustained's tolerance)
# A frozen tool waits for two of the broker's own commands (recreated-topic), and most of their time is the JVM's start.
QUICK_JVM = ("-e", "KAFKA_HEAP_OPTS=-Xmx256m",
             "-e", "KAFKA_JVM_PERFORMANCE_OPTS=-XX:TieredStopAtLevel=1 -XX:+UseSerialGC")
SOURCE_CPUS, SOURCE_MEMORY = "2", "3g"


def log(message: str) -> None:
    lab.log("archive-compare", message)


# ------------------------------------------------------------------ configs


def require_config(system: str, profile: str) -> str:
    """The profile's committed configuration file; a missing one is a refused row, never a weaker stand-in."""
    rel = CONFIGS.get(system, {}).get(profile)
    if not rel or not os.path.isfile(os.path.join(REPO, rel)):
        raise runner.CellRefused(f"{system} profile {profile}: its documented-best configuration "
                                 f"({rel or 'none registered'}) cannot be written, so it is not run; no weaker "
                                 "configuration is substituted")
    return os.path.join(REPO, rel)


def config_paths(systems: list[str]) -> list[str]:
    """Every committed file a run of these systems is made of, for the drift check (rule 13)."""
    paths = ["benchmarks/archive_compare/compose.yml", "benchmarks/archive_compare/tools.json"]
    for system in systems:
        paths += list(CONFIGS[system].values()) + list(EXTRA_CONFIGS[system].values())
        if TOOLS[system].get("dockerfile"):
            paths.append(TOOLS[system]["dockerfile"])
    return paths


def extra_config_hashes(systems: list[str]) -> dict[str, dict[str, str]]:
    out: dict[str, dict[str, str]] = {}
    for system in systems:
        for name, rel in EXTRA_CONFIGS[system].items():
            with open(os.path.join(REPO, rel), encoding="utf-8") as handle:
                out.setdefault(system, {})[name] = schema.sha256_text(handle.read())
    return out


# ---------------------------------------------------------------- the lab


class Lab(lab.ToolLives):
    """One Compose project: the source, the store, the offset sampler, one tool, and in some cells the tap."""

    def __init__(self, project: str, system: str, config: str, *, cell: str, vtop_image: str, tap: bool, logs: str,
                 cpus: str, memory: str, partitions: int, fault_args: str = "", tool_env: dict[str, str] | None = None):
        if tap:
            tap_module.refuse_in_cell(cell)  # a drain or live cell through the tap is refused (rule 17)
        self.project, self.system, self.tap, self.logs = project, system, tap, logs
        self.service = TOOLS[system]["service"]
        self.partitions = partitions
        worker = EXTRA_CONFIGS[system].get("worker")
        self.env = {"VTOP_IMAGE": vtop_image, "TOOL_CONFIG": config, "BENCH_DIR": BENCH, "RUN_LOGS": logs,
                    "WORKER_CONFIG": os.path.join(REPO, worker) if worker else "/dev/null",
                    "TOOL_CPUS": cpus, "TOOL_MEMORY": memory, "KAFKA_CPUS": SOURCE_CPUS,
                    "KAFKA_MEMORY": SOURCE_MEMORY, "KAFKA_IMAGE": KAFKA_IMAGE, "TOPIC": TOPIC,
                    "PARTITIONS": str(partitions), "STORE_ALIAS": "minio-real" if tap else "minio",
                    "DOCKER_SOCKET": "/var/run/docker.sock", "HARNESS_IMAGE": lab.HARNESS_IMAGE,
                    "FAULT_ARGS": fault_args, **(tool_env or {})}
        self.env.update({k: v for k, v in (("KAFKA_CPUS", os.environ.get("VTOP_SOURCE_CPUS")),
                                           ("KAFKA_MEMORY", os.environ.get("VTOP_SOURCE_MEMORY"))) if v})
        self.profiles = ["--profile", self.service] + (["--profile", "tap"] if tap else [])
        self.ports: dict[str, int] = {}
        self.polls = 0  # the harness's own listings, taken out of the store's request counts
        self.files = [COMPOSE]
        os.makedirs(logs, exist_ok=True)
        os.chmod(logs, 0o777)  # the source's tools write commits.jsonl as their own user
        subnet = os.environ.get("VTOP_LAB_SUBNET")
        if subnet:
            # A host whose Docker address pools are used up (many projects' networks) can still give
            # the lab an explicit subnet. One project runs at a time, so one subnet is enough.
            override = os.path.join(logs, "compose.subnet.yml")
            with open(override, "w", encoding="utf-8") as handle:
                handle.write(f"networks:\n  lab:\n    ipam:\n      config:\n        - subnet: \"{subnet}\"\n")
            self.files.append(override)
        self.commits_path = os.path.join(logs, "commits.jsonl")
        self.produced_path = os.path.join(logs, "produced.csv")

    def command(self, *args: str) -> list[str]:
        out = ["docker", "compose", "-p", self.project]
        for path in self.files:
            out += ["-f", path]
        return out + self.profiles + list(args)

    def compose(self, *args: str, timeout: float = 600, check: bool = True):
        return lab.sh(self.command(*args), env=self.env, timeout=timeout, check=check)

    def port(self, service: str, inner: int) -> int:
        key = f"{service}:{inner}"
        if key not in self.ports:
            out = self.compose("port", service, str(inner)).stdout.strip()
            self.ports[key] = int(out.rsplit(":", 1)[1])
        return self.ports[key]

    def up_base(self) -> None:
        try:
            self.compose("up", "-d", "--wait", "kafka", "store", timeout=900)
        except RuntimeError as exc:
            if "No such image" not in str(exc):
                raise
            # An image was pruned between the check and the start (a shared host): make it again, once.
            log(f"an image went missing ({str(exc)[-160:]}); pulling or building it again")
            self.down()
            ensure_tool_images([self.system], registry.load(), False)
            self.compose("up", "-d", "--wait", "kafka", "store", timeout=900)
        self.compose("run", "--rm", "-T", "volume-init")
        self.compose("run", "--rm", "-T", "topic-init", timeout=300)
        self.compose("up", "-d", "commits")
        if self.tap:
            self.compose("up", "-d", "tap")
            _wait(lambda: self._http("tap", 9300, "/state", None, 10) is not None, 60, "the tap")
        self.mc(f"mc mb --ignore-existing lab/{BUCKET}")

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

    def tap_ctl(self, path: str, body: dict | None = None) -> Any:
        answer = self._http("tap", 9300, path, body, timeout=30)
        if answer is None:
            raise RuntimeError(f"tap {path} did not answer")
        return answer

    # ---- the source and the producer

    def topics(self, *args: str) -> str:
        return self.compose("exec", "-T", *QUICK_JVM, "kafka", "/opt/kafka/bin/kafka-topics.sh", "--bootstrap-server",
                            "kafka:9092", *args, timeout=120).stdout

    def topic_id(self) -> str:
        """The broker's id of the topic, which a topic made again under the same name does not keep; '' if none."""
        found = re.search(r"TopicId: (\S+)", self.topics("--describe", "--topic", TOPIC))
        return found[1] if found else ""

    def make_topic(self, topic: str) -> None:
        self.topics("--create", "--topic", topic, "--partitions", str(self.partitions), "--replication-factor", "1")

    @contextlib.contextmanager
    def standing_still(self):
        """The tool's container is frozen meanwhile: it asks the broker for nothing."""
        self.compose("pause", self.service)
        try:
            yield
        finally:
            self.compose("unpause", self.service)

    def console_producer(self, topic: str = TOPIC) -> list[str]:
        return self.command("exec", "-T", "-e", "KAFKA_HEAP_OPTS=-Xmx256m", "kafka",
                            "/opt/kafka/bin/kafka-console-producer.sh", "--bootstrap-server", "kafka:9092",
                            "--topic", topic, "--reader-property", "parse.key=true",
                            "--reader-property", f"key.separator={producer.KEY_SEPARATOR}",
                            "--command-property", "acks=all", "--command-property", "linger.ms=5",
                            "--batch-size", "131072")

    def produce(self, producer_args: list[str], timeout: float, topic: str = TOPIC) -> None:
        """Pipe the seeded producer (in the lab) into the console producer (in the source's container)."""
        gen_err = os.path.join(self.logs, "producer.err")
        with open(gen_err, "ab") as err:
            gen = subprocess.Popen(self.command("run", "--rm", "-T", "--no-deps", "producer", "python", "-m",
                                                "archive_compare.producer", *producer_args),
                                   stdout=subprocess.PIPE, stderr=err, env={**os.environ, **self.env})
            sink = subprocess.Popen(self.console_producer(topic), stdin=gen.stdout, stdout=subprocess.PIPE,
                                    stderr=subprocess.STDOUT, env={**os.environ, **self.env})
            gen.stdout.close()
            try:
                out, _ = sink.communicate(timeout=timeout)
                gen.wait(timeout=60)
            except subprocess.TimeoutExpired:
                gen.kill()
                sink.kill()
                raise RuntimeError("the producer did not finish in time") from None
        if gen.returncode != 0 or sink.returncode != 0:
            raise RuntimeError(f"the producer failed (generator {gen.returncode}, console producer "
                               f"{sink.returncode}): {out.decode(errors='replace')[-400:]}")

    def backlog(self, seed: int, tag: str, start: int, count: int, size: int) -> None:
        self.produce(["backlog", "--seed", str(seed), "--tag", tag, "--start", str(start), "--count", str(count),
                      "--size", str(size), "--partitions", str(self.partitions)], timeout=7200)

    def producer_capacity(self, seed: int, size: int) -> float:
        """The records a second the live cell's own path (the seeded producer, the pipe, the console producer, the
        broker) carries flat out, measured on a topic of its own that no tool reads."""
        self.make_topic(PROBE_TOPIC)
        self.produce(["probe", "--seed", str(seed), "--tag", "probe000", "--size", str(size), "--partitions",
                      str(self.partitions), "--log", "/logs/probe.json"], timeout=300, topic=PROBE_TOPIC)
        with open(os.path.join(self.logs, "probe.json"), encoding="utf-8") as handle:
            return float(json.load(handle)["per_second"])

    def end_offsets(self) -> list[int]:
        out = self.compose("exec", "-T", *QUICK_JVM, "kafka", "/opt/kafka/bin/kafka-get-offsets.sh",
                           "--bootstrap-server", "kafka:9092", "--topic", TOPIC, timeout=120).stdout
        ends = {}
        for row in out.splitlines():
            parts = row.strip().split(":")
            if len(parts) == 3 and parts[0] == TOPIC:
                ends[int(parts[1])] = int(parts[2])
        return [ends.get(p, 0) for p in range(self.partitions)]

    # ---- the tool

    def container(self) -> str:
        return self.compose("ps", "-a", "-q", self.service).stdout.strip()

    def create_tool(self) -> str:
        """Create the tool's container without starting it, so a kill can be armed and the cgroup sampled
        before the tool can issue a single request or spend a cycle."""
        self.compose("up", "--no-start", self.service)
        return self.container()

    def start_tool(self) -> float:
        """Start the created tool; a tool that exits at start is a refused row with its own error.

        Exit 137 is SIGKILL: a K1 or K2 kill the tap fired during the first seconds, not a failed start."""
        started = time.time()
        self.compose("start", self.service)
        time.sleep(3)
        state = lab.container_exit(self.container())
        if not state["running"] and state["exit_code"] != 137:
            raise runner.CellRefused(f"{self.system} exited {state['exit_code']} at start: "
                                     f"{lab.logs_tail(self.container(), 15)}")
        return started

    def running(self) -> bool:
        name = self.container()
        return bool(name) and bool(lab.container_exit(name)["running"])

    def copy_out(self, path: str, target: str) -> None:
        """A directory of the tool's container, running or not, copied into the existing directory `target`."""
        lab.sh(["docker", "cp", f"{self.container()}:{path}/.", target], timeout=600)

    def restart_tool(self) -> float:
        self.compose("start", self.service)
        return time.time()

    # ---- the store

    def listing(self, prefix: str = "") -> list[dict[str, Any]]:
        self.polls += 1
        out = self.mc(f"mc ls --json --recursive lab/{BUCKET}/{prefix} || true")
        return [entry for entry in (json.loads(line) for line in out.splitlines() if line.strip())
                if entry.get("type") == "file"]

    def snapshot(self, out_dir: str) -> checker.Snapshot:
        """The whole bucket: a run has one tool and a fresh bucket (check_bucket.py)."""
        inner = "/tmp/snap"
        lines = store.snapshot_commands("", BUCKET, "", inner)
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

    def timeline(self) -> commits.Timeline:
        return commits.Timeline(commits.read(self.commits_path), TOOLS[self.system]["group"], TOPIC)

    def log_text(self) -> str:
        """The tool container's whole log (every life of it, since a restart keeps the container), or ''."""
        name = self.container()
        if not name:
            return ""
        text = lab.sh(["docker", "logs", name], check=False)
        return text.stdout + text.stderr

    def save_logs(self, out_dir: str) -> None:
        os.makedirs(out_dir, exist_ok=True)
        if self.container():
            with open(os.path.join(out_dir, f"{self.system}.log"), "w", encoding="utf-8") as handle:
                handle.write(self.log_text())

    def down(self) -> None:
        self.compose("down", "-v", "--remove-orphans", timeout=300, check=False)


def _wait(predicate: Callable[[], bool], seconds: float, what: str, interval: float = 1.0) -> None:
    deadline = time.time() + seconds
    while time.time() < deadline:
        if predicate():
            return
        time.sleep(interval)
    raise RuntimeError(f"{what} was not ready within {seconds:.0f} s")


def _written(seed: int, size: int, partitions: int, tag: str, seq: int) -> bytes:
    """The value that the producer sent for this id."""
    return producer.record(seed, tag, seq, size, partitions)


def _with(note: str | None, more: str) -> str:
    return "; ".join(part for part in (note, more) if part)


def _state_of(tool: Lab) -> str:
    """`exit_note` for a run that failed: what it cannot tell must not hide the failure itself."""
    try:
        return tool.exit_note()
    except (OSError, RuntimeError, subprocess.SubprocessError) as exc:
        return f"the tool's state is not known ({str(exc)[-120:]})"


def _until(predicate: Callable[[], bool], seconds: float, interval: float = 0.5) -> bool:
    deadline = time.time() + seconds
    while time.time() < deadline:
        if predicate():
            return True
        time.sleep(interval)
    return False


def quiesce(listing: Callable[[], list[dict[str, Any]]], running: Callable[[], bool], lag: Callable[[], int], *,
            quiet: float, timeout: float, clock: Callable[[], float] = time.time,
            sleep: Callable[[float], None] = time.sleep, poll: float = 5.0) -> list[dict[str, Any]]:
    """Wait until the group's lag is 0 and the bucket has at least one object and none new for `quiet` seconds.

    A tool that exits meanwhile is a failed row, with no retry (rule 18)."""
    deadline = clock() + timeout
    last_shape, changed = None, clock()
    while True:
        entries = listing()
        shape = (len(entries), sum(int(e.get("size", 0)) for e in entries))
        if shape != last_shape:
            last_shape, changed = shape, clock()
        remaining = lag()
        if entries and remaining == 0 and clock() - changed >= quiet:
            return entries
        if not running():
            raise runner.ToolFailed(f"the tool exited before the run reached quiescence (lag {remaining} records)")
        if clock() > deadline:
            raise runner.ToolFailed(f"no quiescence within {timeout / 60:.0f} minutes ({shape[0]} objects, "
                                    f"the group's lag {remaining} records)")
        sleep(poll)


def usage_end(started: float, window: float, ended: float, interval: float) -> float:
    """Where the drain cell's resource window ends: the throughput window's end, but never before two
    samples can fit in it, and never after the run."""
    return min(ended, started + max(window, 2 * interval))


def without_harness(counts: dict[str, int], harness: dict[str, int]) -> dict[str, int]:
    """The tool's request counts: the store's, less the harness's own polling, never below zero."""
    return {method: max(0, counts[method] - harness.get(method, 0)) for method in counts}


class LiveProgress(NamedTuple):
    """What the sink did during the live cell's measured window, from the group's own commits."""
    committed_rate: float  # records a second the group committed past, over the window
    lag_start: int         # records produced but not yet committed past, when the window opened
    lag_end: int           # the same, when it closed


def window_bounds(produced: list[tuple[int, int, int, float]], warmup: float, measure: float) -> tuple[float, float]:
    """The measured window's start and end, in epoch seconds: after `warmup` from the producer's FIRST record."""
    first = min(at for _seq, _part, _off, at in produced)
    return first + warmup, first + warmup + measure


def live_progress(timeline: commits.Timeline, produced: list[tuple[int, int, int, float]], warmup: float,
                  measure: float) -> LiveProgress:
    """The sink's progress over the measured window, taken from the offset sampler's commits (the broker's stamps).

    The producer is open-loop, so what it logged says what was OFFERED, never what the tool archived; a tool that
    archives half the offer and drains its backlog after the window must not look as if it kept up. The rate is
    the offsets the group committed past between the window's start and end, and the lag is the records produced
    so far less the group's committed offsets at those two instants."""
    start, end = window_bounds(produced, warmup, measure)
    partitions = max(part for _seq, part, _off, _at in produced) + 1

    def lag(at: float) -> int:
        ends = [0] * partitions
        for _seq, part, offset, stamp in produced:
            if stamp <= at:
                ends[part] = max(ends[part], offset + 1)
        return timeline.lag(ends, at)

    done = sum(timeline.committed(part, end) - timeline.committed(part, start) for part in range(partitions))
    return LiveProgress(done / measure, lag(start), lag(end))


def live_sustained(offered: float, progress: LiveProgress, measure: float, gaps: int) -> bool:
    """A live run sustained the offered rate only if the SINK kept up through the measured window and the records
    were delivered too: the group committed at the offered rate (within the shared tolerance) and its lag did not
    grow by more than that tolerance of the window's offered records. A tool that drains its backlog after the
    window ended did not sustain the rate in it."""
    growth = progress.lag_end - progress.lag_start
    return (stats.sustained(offered, progress.committed_rate) and growth <= offered * measure * LAG_GROWTH
            and not gaps)


def drain_window(started: float, last_object: float, lag_zero_at: float | None) -> float:
    """Seconds from the tool's start to the later of its last data object and the group's lag reaching 0."""
    end = max(last_object, lag_zero_at or 0.0)
    return max(end - started, 1e-3)


def live_rate(run_dir: str, item: plans.Planned, fraction: float, fixed: Any = None) -> float:
    """The live cell's offered rate: `fraction` of the SLOWEST system's median drain rate for the same record size
    in this run (#746: an offer above a tool's capacity measures its queue, not its latency; the lesson of #596).
    A plan may fix `rate` instead (a plan with no drain cell)."""
    if fixed is not None:
        return float(fixed)
    path = os.path.join(run_dir, f"{KIND.name}.csv")
    rows = schema.read_rows(path, KIND) if os.path.exists(path) else []
    by_system: dict[str, list[float]] = {}
    for row in rows:
        if (row["cell"] == "drain" and row["status"] == "ok" and row["record_size"] == str(item.variant["record_size"])
                and row["records_per_sec"]):
            by_system.setdefault(row["system"], []).append(float(row["records_per_sec"]))
    if not by_system:
        raise runner.CellRefused("no drain result for this record size in the run, so the live rate cannot be "
                                 "derived; run the drain cell first, or give the plan a fixed `rate`")
    return round(min(stats.median(v) for v in by_system.values()) * fraction, 1)


def measured_window(produced: list[tuple[int, int, int, float]], warmup: float,
                    measure: float) -> list[tuple[int, int, int, float]]:
    """The records of the measured window: after `warmup` seconds from the producer's FIRST record (not from the
    tool's start, which the producer's own start-up follows), and for `measure` seconds."""
    if not produced:
        return []
    start, end = window_bounds(produced, warmup, measure)
    return [row for row in produced if start <= row[3] < end]


def kill_points(item: plans.Planned) -> list[kills.KillPoint]:
    p = item.params
    kind = item.cell.split("-")[1] if item.cell.startswith("crash-") else ""
    if not kind:
        return []
    return kills.schedule(int(p.get("kill_seed", 746)), kind, item.repetition, int(p.get("kills_per_run", 3)),
                          n_range=tuple(p.get("n_range", (2, 12))),
                          seconds_range=tuple(p.get("seconds_range", (5.0, 40.0))))


def read_trace(logs: str) -> list[dict[str, str]]:
    """The tap's trace of this run (`logs/<key>/tap.csv`), or no rows when the tap wrote none."""
    path = os.path.join(logs, "tap.csv")
    if not os.path.exists(path):
        return []
    with open(path, encoding="utf-8") as handle:
        return list(csv.DictReader(handle))


def uses_tap(cell: str) -> bool:
    """K1 and K2 fire on the store's requests, `verify-fault` flips a read-back and `store-outage` takes the store away,
    so they go through the tap; every other cell goes straight to the store (K3 kills at a seeded time)."""
    return cell in ("crash-K1", "crash-K2", "verify-fault", "store-outage")


class Runner:
    def __init__(self, args: argparse.Namespace, env: dict[str, Any], run_dir: str, vtop_image: str):
        self.args, self.env, self.run_dir, self.vtop_image = args, env, run_dir, vtop_image
        self.tag = lab.run_tag(env["run_id"])
        self.new_tag = lab.run_tag(f"{env['run_id']}/again")  # the records of a topic made again (`recreated-topic`)
        self.index = 0
        self.kill_log = kills.KillLog(os.path.join(run_dir, "kills.csv"), env["run_id"], source="kafka")

    def describe(self, item: plans.Planned) -> dict[str, str]:
        if item.system in CONTROLS:
            return {"system_version": "this repository", "image_digest": lab.HARNESS_IMAGE,
                    "config_sha256": self.env["configs"][item.system][item.profile]["sha256"]}
        reg = registry.load()
        entry = registry.product(reg, item.system)
        image = self.vtop_image if item.system == "vtop" else entry.get("image", "")
        recorded = self.env["configs"].get(item.system, {}).get(item.profile, {})
        version = self.env["comparable"]["vtop_commit"][:12] if item.system == "vtop" else entry["version"]
        return {"system_version": version,
                "image_digest": self.env["comparable"]["images"].get(item.system, image),
                "config_sha256": recorded.get("sha256", "")}

    def smoke_failed(self, item: plans.Planned) -> str | None:
        """Why a system's smoke did not pass in this run, if it did not: nothing is timed or crashed before it
        passes. None when the smoke passed or this run has no smoke for the system and profile."""
        if item.cell == "smoke":
            return None
        path = os.path.join(self.run_dir, f"{KIND.name}.csv")
        if not os.path.exists(path):
            return None
        bad = [row for row in schema.read_rows(path, KIND)
               if row["cell"] == "smoke" and row["system"] == item.system and row["profile"] == item.profile
               and row["status"] != "ok"]
        if bad:
            return (f"{item.system} {item.profile} did not pass its smoke ({bad[0]['status']}, "
                    f"{bad[0]['note'][:160]}); nothing is timed or crashed before it does")
        return None

    def execute(self, item: plans.Planned) -> dict[str, Any]:
        config = require_config(item.system, item.profile)
        forbidden = KIND.forbidden(item.system, item.profile, item.cell) if KIND.forbidden else None
        if forbidden:
            raise runner.CellRefused(forbidden)
        reason = self.smoke_failed(item)
        if reason:
            raise runner.CellRefused(reason)
        self.ensure_images(item.system)
        self.index += 1
        key = "-".join(item.key(KIND.variant_columns))
        logs = os.path.join(self.run_dir, "logs", key)
        os.makedirs(logs, exist_ok=True)
        p = item.params
        tap = uses_tap(item.cell)
        fault_args = ""
        if item.cell == "verify-fault":
            fault_args = f"--fault-seed {int(p.get('fault_seed', 746))} --fault-one-in {int(p.get('fault_one_in', 10))}"
        project = f"vtop746-{self.tag}-{self.index}"
        buffer = evidence.buffer_of(item.system, item.profile, item.cell)
        tool = Lab(project, item.system, config, cell=item.cell, vtop_image=self.vtop_image, tap=tap, logs=logs,
                   cpus=self.args.tool_cpus, memory=self.args.tool_memory, partitions=int(p.get("partitions", 3)),
                   fault_args=fault_args, tool_env=buffer.env if buffer else None)
        tool.down()
        try:
            tool.up_base()
            out = self._cell(item, tool, logs)
            note = _with(out.get("note"), tool.exit_note())  # it looks at the last life, so it goes first
            return {**out, "note": note, "memory_kills": tool.memory_kills}
        except (runner.ToolFailed, runner.CellRefused) as exc:
            raise type(exc)(_with(str(exc), _state_of(tool))) from exc
        finally:
            self.kill_log.write()  # a failed run's kills too, with no gap
            try:
                tool.save_logs(logs)
            except (OSError, RuntimeError) as exc:  # best effort: never hide the run's own error
                log(f"could not save the logs of {project}: {exc}")
            finally:
                tool.down()

    def ensure_images(self, system: str) -> None:
        """Every image this run uses is there before the run starts: a host shared with other work prunes unused
        images, and a long plan must not fail an hour in on one that went missing (each is a cheap inspect)."""
        if system == "vtop":
            lab.ensure_vtop_image(False)
        lab.ensure_minio_image()
        lab.ensure_image(lab.HARNESS_IMAGE)
        ensure_tool_images([system], registry.load(), False)

    def _wait_fired(self, tool: Lab, fired: int, timeout: float) -> bool:
        """Wait for the tap's next kill; give up when the tool has gone quiet (no new object for the quiet
        period) or the cell's timeout passes: a trigger past the tool's last PUT can never fire."""
        deadline = time.time() + timeout
        shape, changed = None, time.time()
        while time.time() < deadline:
            if len(tool.tap_ctl("/state")["fired"]) > fired:
                return True
            entries = tool.listing()
            now = (len(entries), sum(int(e.get("size", 0)) for e in entries))
            if now != shape:
                shape, changed = now, time.time()
            elif time.time() - changed >= QUIET_SECONDS:
                return False
            time.sleep(2)
        return False

    def _cell(self, item: plans.Planned, tool: Lab, logs: str) -> dict[str, Any]:
        p = item.params
        size = int(item.variant["record_size"])
        partitions = int(p.get("partitions", 3))
        seed = int(p.get("seed", 746))
        records = int(p.get("records", 0))
        timeout = float(p.get("timeout_minutes", 45)) * 60
        out: dict[str, Any] = {}
        live_cell = item.cell in LIVE_CELLS
        if not live_cell:
            tool.backlog(seed, self.tag, 0, records, size)
            ends = producer.counts(0, records, partitions)
            loaded = tool.end_offsets()
            if loaded != ends:
                raise RuntimeError(f"the topic holds {loaded} records per partition, the seeded producer wrote "
                                   f"{ends}: the partitioner is not the one producer.py assumes")
        else:
            rate = live_rate(self.run_dir, item, float(p.get("live_fraction", 0.5)), p.get("rate"))
            p = dict(p, rate=rate)
            able = tool.producer_capacity(seed, size)
            reason = capacity.refusal(rate, able, "records")
            if reason:
                raise runner.CellRefused(reason)
            out["note"] = capacity.note(rate, able, "records")
        points = kill_points(item)
        kind = points[0].kind if points else ""
        container = tool.create_tool()
        if kind in ("K1", "K2"):
            # Armed before the container's first life can send a request.
            tool.tap_ctl("/reset", {})
            tool.tap_ctl("/arm", {"kind": kind, "n": points[0].n, "container": container})
        before = tool.request_counts() if item.cell == "drain" else None
        sampler = cgroup.Sampler(container, docker_api.stats)
        total = records
        again: recreated.Recreated | None = None
        keeper = evidence.Keeper(logs) if evidence.buffer_of(item.system, item.profile, item.cell) else None
        with sampler:
            started = tool.start_tool()
            # What happens to the running tool: one driver per kind of cell. A new fault cell adds its own here, a
            # method like the two below (README, "Adding a cell").
            if live_cell:
                produced, offered = self._offer_live(tool, p, seed, size, partitions)
                out["note"] += "; " + capacity.wrote(offered, "records")
                total = len(produced)
                ends = producer.counts(0, total, partitions)
            elif kind:
                out.update(self._kill_and_restart(item, tool, points, kind, container, started, timeout, keeper))
            elif item.cell == "store-outage":
                total = self._store_outage(tool, p, seed, size, partitions, records)
                ends = producer.counts(0, total, partitions)
            elif item.cell == "recreated-topic":
                again = self._recreate_topic(tool, p, seed, size, partitions, ends)

            def lag() -> int:
                seen = tool.timeline()
                return seen.lag_since(again.new_ends, again.deleted_at, silent(seen)) if again else seen.lag(ends)

            def silent(seen: commits.Timeline) -> list[int]:
                """The partitions of a topic made again that the group commits nothing for, once it had time to. Vector
                and Connect read a new log that is shorter than the old one, but commit no offset below their last."""
                if not again or time.time() < again.deleted_at + NOTICE_SECONDS:
                    return []
                return seen.silent_since(again.new_ends, again.deleted_at)

            catch_up = float(p.get("catch_up_seconds", CATCH_UP_SECONDS if item.cell in LOSS_CELLS else timeout))

            def settle() -> list[dict[str, Any]]:
                try:
                    return quiesce(lambda: tool.listing(), tool.running, lag,
                                   quiet=QUIET_SECONDS, timeout=catch_up)
                except runner.ToolFailed as exc:
                    if item.cell not in LOSS_CELLS:
                        raise
                    if item.cell == "store-outage":
                        self._outages(tool, logs)  # what happened, for whoever reads why it did not catch up
                    raise runner.CellRefused(f"{outage.NOT_CAUGHT_UP}: {exc}") from exc

            entries = settle()
            ended = time.time()
        after = tool.request_counts() if before is not None else None
        harness_requests = None
        if before is not None:
            # The harness's own listings (quiescence polling) hit the same store whose counters are the tool's
            # request cost. One idle listing is measured now; the polls are taken out at that price, an upper
            # bound on the harness's share (the tool's LIST count can be understated, never inflated).
            idle_before = tool.request_counts()
            tool.listing()
            tool.polls -= 1
            unit = store.requests_by_method(idle_before, tool.request_counts())
            harness_requests = {method: unit[method] * tool.polls for method in unit}
        snap = tool.snapshot(tempfile.mkdtemp(prefix="snap-", dir=logs))
        # VTOP and Vector store the value as it came; the others write the record their own way. The timed cells have
        # too many records to compare each: about 30 us a record.
        as_sent = functools.partial(_written, seed, size, partitions) \
            if item.system in ("vtop", "vector") and item.metric_class == "correctness" else None
        kept = functools.partial(self._keep, logs, out, manifests=item.system == "vtop", written=as_sent)
        if item.cell == "store-outage":
            named, loose = check_bucket.finished(snap, manifests=item.system == "vtop")
            result = check_bucket.check(named, total, self.tag)
            cut = kept(snap, result, self.tag, named_only=item.system == "vtop")
            met = self._outages(tool, logs)
            harmed = (result.gaps + result.torn_objects + result.unexpected
                      + (out["altered_lines"] or 0))
            reason = outage.not_reached(item.system, met, harmed)
            if reason:
                raise runner.CellRefused(reason)
            unnamed = check_bucket.only_in(loose, result.missing, self.tag)
            out["note"] = outage.note(item.system, met, unnamed, len(loose))
        elif again:
            named, loose = check_bucket.finished(snap, manifests=item.system == "vtop")
            late = again.deleted_at + NOTICE_SECONDS - time.time()
            if check_bucket.check(named, again.records, self.new_tag).gaps and late > 0:
                time.sleep(late)  # a tool that has yet to notice the new topic may still go back for them
                settle()
                snap = tool.snapshot(tempfile.mkdtemp(prefix="snap-", dir=logs))
                named, loose = check_bucket.finished(snap, manifests=item.system == "vtop")
            result, old = check_bucket.check_again(named, again.records, self.new_tag, records, self.tag)
            cut = kept(snap, result, self.new_tag, named_only=item.system == "vtop", ignore=(self.tag,))
            unnamed = check_bucket.only_in(loose, result.missing, self.new_tag)
            uncommitted = silent(tool.timeline())
            if uncommitted and result.gaps and outage.TASK_ENDED in tool.log_text():
                raise runner.CellRefused(f"{outage.NOT_CAUGHT_UP}: a task of the tool had ended; the store holds "
                                         f"{result.present_unique} of the {result.expected} records")
            under = recreated.below(result.missing, producer.layout(again.records, partitions), again.old_ends)
            out["note"] = recreated.note(again, under, old.gaps, unnamed, uncommitted)
        else:
            result = check_bucket.check(snap, total, self.tag)
            cut = kept(snap, result, self.tag)
        if cut:
            out["note"] = _with(out.get("note"), cut)
        evidence.write_missing(logs, self.new_tag if again else self.tag, result.missing)
        if keeper:
            keeper.finish(snap, self.tag, bool(result.gaps))
        out.update({"records_expected": result.expected, "records_present": result.present_unique,
                    "gaps": result.gaps, "duplicates": result.duplicates, "torn_objects": result.torn_objects,
                    "orphan_objects": result.orphan_objects, "unexpected": result.unexpected})
        if self.kill_log.lives:
            out["seconds_to_first_object_after_restart"] = self.kill_log.first_object(entries)
        timeline = tool.timeline()
        self.kill_log.before("records_committed_before", [
            sum(min(timeline.committed(part, at), end) for part, end in enumerate(ends))
            for at in self.kill_log.moments])
        if item.cell == "smoke":
            exact, same_json, wrong = check_bucket.verify_records(snap, seed, self.tag, size, partitions)
            out["note"] = _with(out.get("note"), f"{exact} records byte-exact, {same_json} equal as JSON only")
            if (wrong or result.gaps or result.duplicates or result.torn_objects or result.unexpected
                    or out["unnamed_only"] or out["altered_lines"]):
                raise runner.ToolFailed(
                    f"smoke: {result.gaps} gaps, {result.duplicates} duplicates, {result.torn_objects} torn, "
                    f"{result.unexpected} unexpected, {out['unnamed_only'] or 0} only in unnamed objects, "
                    f"{out['altered_lines'] or 0} altered, "
                    f"{len(wrong)} records that differ from the seeded one; the "
                    "tool is not timed (sample gaps: " + ",".join(map(str, result.gap_sample[:5])) + ")")
        if item.cell == "drain" or live_cell:
            sizes = result.object_sizes or [0]
            out.update({"objects": result.data_objects, "object_size_p50_bytes": int(stats.percentile(sizes, 50)),
                        "object_size_p99_bytes": int(stats.percentile(sizes, 99))})
        if item.cell == "drain":
            last_object = max(result.first_visible.values()) if result.first_visible else started
            lag_zero = [timeline.committed_at(part, end - 1) for part, end in enumerate(ends) if end]
            window = drain_window(started, last_object, max((t for t in lag_zero if t), default=None))
            source_bytes = result.present_unique * size
            usage = cgroup.window(sampler.samples, started, usage_end(started, window, ended, sampler.interval))
            gib = source_bytes / 2**30
            counts = without_harness(store.requests_by_method(before, after), harness_requests)
            per = store.per_gib(counts, source_bytes)
            out.update({"window_seconds": f"{window:.1f}", "records_per_sec": f"{result.present_unique / window:.1f}",
                        "mib_per_sec": f"{source_bytes / 2**20 / window:.2f}", "source_bytes": source_bytes,
                        "cpu_seconds": f"{usage.cpu_seconds:.2f}",
                        "cpu_seconds_per_gib": f"{usage.cpu_seconds / gib:.2f}",
                        "peak_rss_sampled_bytes": usage.peak_rss_sampled_bytes,
                        "put_per_gib": f"{per['PUT']:.2f}", "get_per_gib": f"{per['GET']:.2f}",
                        "head_per_gib": f"{per['HEAD']:.2f}", "list_per_gib": f"{per['LIST']:.2f}",
                        "other_per_gib": f"{per['POST'] + per['DELETE'] + per['OTHER']:.2f}",
                        "compression_ratio": f"{result.present_unique * (size + 1) / max(result.data_bytes, 1):.2f}"})
        if live_cell:
            measured = measured_window(produced, float(p.get("warmup_seconds", 120)),
                                       float(p.get("measure_seconds", 600)))
            visible = [(result.first_visible[seq] - at) * 1000 for seq, _part, _off, at in measured
                       if seq in result.first_visible]
            committed = commits.source_committed_ms(timeline, measured)
            seconds = float(p.get("measure_seconds", 600))
            progress = live_progress(timeline, produced, float(p.get("warmup_seconds", 120)), seconds)
            # achieved_rate is the SINK's rate: records a second the tool's group committed past in the window.
            # The producer is open-loop, so its own count is the offer, not what the tool achieved.
            out.update({"offered_rate": p["rate"], "achieved_rate": f"{progress.committed_rate:.1f}",
                        # A tool that fell behind in the window is not sustaining the offered rate, even if it
                        # drained after (quiescence), and neither is one that lost records: its latency would be
                        # ranked over the survivors only.
                        "sustained": "true" if live_sustained(float(p["rate"]), progress, seconds, result.gaps)
                        else "false"})
            if visible and item.cell == "live":  # latency is a performance figure: live-check reports none
                out.update({"visible_p50_ms": f"{stats.percentile(visible, 50):.0f}",
                            "visible_p99_ms": f"{stats.percentile(visible, 99):.0f}"})
            if committed and item.cell == "live":
                out.update({"committed_p50_ms": f"{stats.percentile(committed, 50):.0f}",
                            "committed_p99_ms": f"{stats.percentile(committed, 99):.0f}"})
        if item.cell == "verify-fault":
            # A tool that read nothing back was shown nothing corrupt: refuse the row rather than score it (#746).
            gets = int(tool.tap_ctl("/state").get("gets", 0))
            reason = faults.not_applicable(item.system, item.profile, gets, read_trace(logs))
            if reason:
                raise runner.CellRefused(reason)
            out.update(self._fault_columns(item, tool, snap, timeline, logs, partitions, total))
            if item.system == "vtop" and item.profile == faults.READBACK_PROFILE:
                # What VTOP's own log says its verification did, key by key against the objects the tap flipped
                # (faults.readback_evidence). The counts go in the note; assert_readback checks them.
                out["note"] = "; ".join(filter(None, (out.get("note"), readback_note(
                    out, gets, tool.log_text(), tool.tap_ctl("/state").get("corrupted", [])))))
        if sampler.errors:
            out["note"] = "; ".join(filter(None, (out.get("note"),
                f"{len(sampler.errors)} cgroup samples failed: {sampler.errors[0][:120]}")))
        return out

    def _keep(self, logs: str, out: dict[str, Any], snap: checker.Snapshot, result: checker.Result, tag: str, *,
              manifests: bool, named_only: bool = False, ignore: tuple[str, ...] = (),
              written: Callable[[str, int], bytes] | None = None) -> str:
        """Write what the row can be counted again from (`compare_common.row_evidence`), before anything can refuse
        the row; returns what the note has to say of a list that was cut, of records that nothing names and of altered
        lines."""
        kept = row_evidence.write_ids(
            logs, snap, result, tag=tag, is_metadata=check_bucket.is_metadata, is_orphan=check_bucket.is_orphan,
            manifests=manifests, named_only=named_only, ignore=ignore, moments=self.kill_log.moments,
            written=written)
        out.update(kept.columns)
        self.kill_log.before("records_archived_before", kept.archived)
        return "; ".join(filter(None, (row_evidence.write_lists(logs, tag, result), kept.note)))

    def _offer_live(self, tool: Lab, p: dict[str, Any], seed: int, size: int,
                    partitions: int) -> tuple[list[tuple[int, int, int, float]], float]:
        """Run the open-loop producer beside the tool; returns what it logged, and the records a second it wrote in
        the measured window. Refused when that is short of the plan's rate: the row would name a load that was not
        offered."""
        warmup, measure = float(p.get("warmup_seconds", 120)), float(p.get("measure_seconds", 600))
        tool.produce(["live", "--seed", str(seed), "--tag", self.tag, "--size", str(size), "--rate", str(p["rate"]),
                      "--seconds", str(warmup + measure), "--log", "/logs/produced.csv", "--partitions",
                      str(partitions)], timeout=warmup + measure + 600)
        produced = commits.read_produced(tool.produced_path)
        if not produced:
            raise RuntimeError("the live producer logged no record: nothing was offered")
        offered = len(measured_window(produced, warmup, measure)) / measure
        reason = capacity.short(p["rate"], offered, "records")
        if reason:
            raise runner.CellRefused(reason)
        return produced, offered

    def _store_outage(self, tool: Lab, p: dict[str, Any], seed: int, size: int, partitions: int, backlog: int) -> int:
        """Take the store away `stops` times for `outage_seconds`, with a producer writing on beside the tool; returns
        how many records the topic then holds.

        The first outage waits for `after_puts` object PUTs, so that there is a commit before it. The next one waits
        until the store has answered an object PUT again (at most `recover_seconds`: the tools wait up to a minute
        between tries) and `up_seconds` more, so that each outage meets a tool at work, whatever its pace."""
        down, up = float(p["outage_seconds"]), float(p.get("up_seconds", 15))
        stop = os.path.join(tool.logs, STOP_FILE)
        if os.path.exists(stop):
            os.remove(stop)
        base = producer.counts(0, backlog, partitions)
        with concurrent.futures.ThreadPoolExecutor(1) as pool:
            feed = pool.submit(tool.produce, [
                "live", "--seed", str(seed), "--tag", self.tag, "--size", str(size), "--rate", str(p["rate"]),
                "--start", str(backlog), "--base-offsets", ",".join(map(str, base)), "--seconds", "3600",
                "--stop-file", f"/logs/{STOP_FILE}", "--log", "/logs/produced.csv", "--partitions", str(partitions)],
                4000)
            try:
                puts = int(p.get("after_puts", 10))
                if not _until(lambda: feed.done() or tool.tap_ctl("/state")["put_count"] >= puts, 300, 1):
                    raise runner.CellRefused(f"{outage.NOT_REACHED}: the tool made fewer than {puts} object PUTs in "
                                             "300 s, so nothing was in flight to cut")
                for _ in range(int(p["stops"])):
                    if feed.done():
                        break  # it failed: `result` below says why
                    until = tool.tap_ctl("/outage", {"seconds": down})["outages"][-1]["ends_at"]
                    time.sleep(down)
                    _until(lambda until=until: tool.tap_ctl("/state")["last_put_ok_at"] > until or not tool.running(),
                           float(p.get("recover_seconds", 120)), 1)
                    time.sleep(up)
                early = feed.done()
            finally:
                with open(stop, "w", encoding="utf-8"):
                    pass
            feed.result()
        if early:
            raise RuntimeError("the producer ended before the last outage")
        total = backlog + len(commits.read_produced(tool.produced_path))
        ends = producer.counts(0, total, partitions)
        if tool.end_offsets() != ends:
            raise RuntimeError(f"the topic holds {tool.end_offsets()} records a partition, the producer logged {ends}")
        return total

    def _recreate_topic(self, tool: Lab, p: dict[str, Any], seed: int, size: int, partitions: int,
                        old_ends: list[int]) -> recreated.Recreated:
        """Delete the topic once the group has committed all of it, start the new topic's producer, and only then make
        the topic again: the producer is waiting for it.

        `longer`: the tool stands still while the topic is made and until each partition has outgrown the old one. The
        producer alone does not win that race: a tool that asked the empty log first was reset to the start.
        `recreate: false` leaves the topic as it is, for the control that must end as `fault not reached`."""
        if not _until(lambda: tool.timeline().lag(old_ends) == 0 or not tool.running(), 300, 2) or not tool.running():
            raise runner.CellRefused(f"{outage.NOT_REACHED}: the group had not committed the whole of the first topic "
                                     f"in 300 s (lag {tool.timeline().lag(old_ends)} records), so its position there "
                                     "is not known")
        old_id = tool.topic_id()
        again = bool(p.get("recreate", True))
        if again:
            tool.topics("--delete", "--topic", TOPIC)
        deleted_at = time.time()
        with concurrent.futures.ThreadPoolExecutor(1) as pool:
            feed = pool.submit(tool.produce, [
                "live", "--seed", str(seed), "--tag", self.new_tag, "--size", str(size), "--rate", str(p["rate"]),
                "--seconds", str(p["new_seconds"]), "--log", "/logs/produced.csv", "--partitions", str(partitions)],
                float(p["new_seconds"]) + 300)
            time.sleep(float(p.get("away_seconds", 10)))  # a JVM starts and asks for the topic meanwhile
            shown: list[int] = []
            still = 0.0

            def outgrown() -> bool:
                shown[:] = tool.end_offsets()
                return recreated.outgrown(shown, old_ends)

            if again and p["new_log"] == "longer":
                frozen = time.time()
                with tool.standing_still():
                    tool.make_topic(TOPIC)
                    _until(outgrown, 60, 0.1)
                still = time.time() - frozen
            elif again:
                tool.make_topic(TOPIC)
            feed.result()
        seen = recreated.Recreated(p["new_log"], old_id, tool.topic_id(), old_ends, tool.end_offsets(),
                                   shown, still, deleted_at, len(commits.read_produced(tool.produced_path)))
        with open(os.path.join(tool.logs, "recreated.json"), "w", encoding="utf-8") as handle:
            json.dump(seen.facts(), handle, indent=1)
        reason = recreated.not_reached(seen, tool.system)
        if reason:
            raise runner.CellRefused(reason)
        wrote = producer.counts(0, seen.records, partitions)
        if seen.new_ends != wrote:
            raise RuntimeError(f"the new topic holds {seen.new_ends} records a partition, the producer logged {wrote}")
        return seen

    def _outages(self, tool: Lab, logs: str) -> list[dict[str, Any]]:
        """The run's outages with what the tap and VTOP's own log say of each; kept in `logs/<key>/outage.json`."""
        ranges = outage.handed_back(tool.log_text()) if tool.system == "vtop" else []
        met = outage.rounds(tool.tap_ctl("/state")["outages"], ranges)
        with open(os.path.join(logs, "outage.json"), "w", encoding="utf-8") as handle:
            json.dump(met, handle, indent=1)
        return met

    def _kill_and_restart(self, item: plans.Planned, tool: Lab, points: list[kills.KillPoint], kind: str,
                          container: str, started: float, timeout: float,
                          keeper: evidence.Keeper | None = None) -> dict[str, Any]:
        """Take the schedule's kills, restarting the tool after each; returns the row's `kills` (and a `note`)."""
        out: dict[str, Any] = {}
        life = started
        fired = 0
        for index, point in enumerate(points):
            if kind in ("K1", "K2"):
                if not self._wait_fired(tool, fired, timeout):
                    break  # the tool went idle before its Nth PUT: fewer kills, recorded as such
                event = tool.tap_ctl("/state")["fired"][-1]
                killed_at, delay = event["killed_at"], event["kill_delay_ms"]
            else:
                wait = life + float(point.at_seconds) - time.time()
                if wait > 0:
                    time.sleep(wait)
                killed_at, delay = tool.kill(), ""
            fired += 1
            last = lab.last_log_line(container)
            _until(lambda: not tool.running(), 30)
            tool.end_of_life()
            if keeper:
                path = evidence.BUFFERS[item.system, item.profile].path
                keeper.at_kill(lambda target, path=path: tool.copy_out(path, target),
                               [entry["key"] for entry in tool.listing()])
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
        out["kills"], out["kills_planned"] = fired, len(points)
        if fired < len(points):
            out["note"] = (f"{fired} of {len(points)} planned kills: the tool went idle before the next "
                           "trigger, so this run is not comparable with runs that took every kill")
        return out

    def _fault_columns(self, item: plans.Planned, tool: Lab, snap: checker.Snapshot, timeline: commits.Timeline,
                       logs: str, partitions: int, total: int) -> dict[str, int]:
        p = item.params
        state = tool.tap_ctl("/state")
        data_keys = [key for key in snap.objects
                     if not check_bucket.is_orphan(key) and not check_bucket.is_metadata(key)]
        selected = faults.selected_keys(data_keys, BUCKET, int(p.get("fault_seed", 746)),
                                        int(p.get("fault_one_in", 10)))
        flipped = faults.flipped_keys(state.get("corrupted", []), BUCKET)
        reacted = faults.put_after_flip(read_trace(logs), BUCKET)
        # An object is committed past when the group committed beyond every record in it.
        layout = producer.layout(total, partitions)
        committed = set()
        ids: dict[str, list[int]] = {}
        for key in data_keys:
            text = checker.decode(snap.objects[key])
            ids[key] = checker.ids_in(text, self.tag)[0] if text is not None else []
            if ids[key] and all(timeline.committed_at(*layout[seq]) is not None for seq in ids[key] if seq < total):
                committed.add(key)
        holders: dict[int, set[str]] = {}
        for key, seqs in ids.items():
            for seq in seqs:
                holders.setdefault(seq, set()).add(key)
        replayed = {key for key in selected if any(len(holders.get(seq, ())) > 1 for seq in ids.get(key, ()))}
        return faults.classify(selected, flipped, reacted | replayed, committed).columns()


def readback_note(out: dict[str, Any], gets: int, log_text: str, tap_corrupted: list[str]) -> str:
    """The note a VTOP `verify-readback` fault row carries: the read-back evidence from its log, judged against the
    data objects the tap flipped, why its duplicates are expected, and what is missing if the chain is not shown."""
    flipped = {key for key in faults.flipped_keys(tap_corrupted, BUCKET)
               if not check_bucket.is_metadata(key) and not check_bucket.is_orphan(key)}
    evidence = {"gets": gets, **faults.readback_evidence(log_text, flipped)}
    missing = faults.exercised(out, evidence)
    copies = (f"{out['duplicates']} duplicates: a failed batch's object and its replay under a fresh attempt key hold "
              "the same records, expected in this cell" if out.get("duplicates") else None)
    return "; ".join(filter(None, (faults.evidence_note(evidence), copies,
                                   f"not exercised: {missing}" if missing else None)))


# --------------------------------------------------------------------- main


def comparable_block(args: argparse.Namespace, plan: dict[str, Any], vtop_image: str, configs: dict) -> dict:
    reg = registry.load()
    images = {s: lab.HARNESS_IMAGE if s in CONTROLS else registry.product(reg, s).get("image", "")
              for s in plan["systems"] if s != "vtop"}
    images["vtop"] = lab.image_id(vtop_image) if vtop_image else ""
    for system in plan["systems"]:
        if TOOLS[system].get("image_tag"):
            images[system] = lab.image_id(TOOLS[system]["image_tag"])
    facts = environment.host_facts(probe_disk=not args.no_disk_probe)
    facts.update({
        "host_class": plan["host_class"],
        "vtop_commit": environment.engine_commit(),
        "vtop_release": environment.engine_release(),
        "vtop_engine_tree": lab.engine_tree(),
        "tool_limits": f"{args.tool_cpus} CPUs, {args.tool_memory}, no swap",
        "source_limits": f"{os.environ.get('VTOP_SOURCE_CPUS', SOURCE_CPUS)} CPUs, "
                         f"{os.environ.get('VTOP_SOURCE_MEMORY', SOURCE_MEMORY)}, no swap",
        "kafka_image": KAFKA_IMAGE,
        "images": images,
        "minio_image": lab.MINIO_IMAGE,
        "harness_image": lab.HARNESS_IMAGE,
        "jvm_flags": {s: TOOLS[s]["jvm_flags"] for s in plan["systems"] if TOOLS[s].get("jvm_flags")},
        "config_sha256": {s: {p: c["sha256"] for p, c in v.items()} for s, v in configs.items()},
        "extra_config_sha256": extra_config_hashes(plan["systems"]),
    })
    return facts


def check(run_dir: str) -> int:
    try:
        env = schema.read_environment(run_dir)
        rows = schema.read_rows(os.path.join(run_dir, f"{KIND.name}.csv"), KIND)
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


def check_hosted(plan: dict[str, Any]) -> None:
    """A hosted runner is valid for correctness metrics only (#744 section 4.4): refuse the plan before any Docker
    work, by the rule the loader checks."""
    if plan.get("host_class") != "hosted":
        return
    performance = sorted(cell["cell"] for cell in plan["cells"] if KIND.cells.get(cell["cell"]) == "performance")
    if performance:
        raise plans.PlanRefused(f"plan {plan.get('name')} runs {', '.join(performance)} on a hosted host class; "
                                "a shared runner's CPU is not a measurement host, so only correctness cells run there")


def plan_for(args: argparse.Namespace, recorded: dict[str, Any] | None) -> dict[str, Any]:
    """The plan this invocation runs. A fresh run builds it from the arguments; a resume takes the plan the
    run recorded (its name, its tool selection after `--tools`, its host class), so `--resume <dir>` needs no
    repeated arguments. An argument that was repeated and disagrees with the record is refused."""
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


def ensure_tool_images(systems: list[str], reg: dict[str, Any], rebuild: bool) -> None:
    lab.ensure_image(KAFKA_IMAGE)
    for system in systems:
        spec = TOOLS[system]
        if spec.get("dockerfile"):
            tag = spec["image_tag"]
            if rebuild or lab.sh(["docker", "image", "inspect", tag], check=False).returncode != 0:
                log(f"building {tag} from {spec['dockerfile']}")
                lab.sh(["docker", "build", "-f", os.path.join(REPO, spec["dockerfile"]), "-t", tag,
                        os.path.dirname(os.path.join(REPO, spec["dockerfile"]))], timeout=3600)
        elif system != "vtop" and system not in CONTROLS:
            lab.ensure_image(registry.product(reg, system)["image"])


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--plan", default=None, help="a plan in plans.json: smoke (the default), hosted, full, jan-*; "
                        "a resume reads the plan the run recorded")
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
    command = environment.command_line("benchmarks/archive_compare/run.py", argv)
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
        check_hosted(plan)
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
    for system in [s for s in plan["systems"] if s not in CONTROLS]:
        registry.require_runnable(reg, system, private=args.private, use_case="a")
    drift = environment.config_drift(config_paths(plan["systems"]))
    if drift:
        raise SystemExit(f"tool configuration differs from HEAD ({', '.join(drift)}): commit it, so the hash the "
                         "CSV records names a file a reader can find (rule 13)")
    configs = environment.record_configs({s: dict(CONFIGS[s]) for s in plan["systems"]})
    vtop_image = lab.ensure_vtop_image(args.rebuild) if "vtop" in plan["systems"] else ""
    lab.ensure_minio_image()
    lab.ensure_image(lab.HARNESS_IMAGE)
    ensure_tool_images(plan["systems"], reg, args.rebuild)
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
        run_id = lab.check_run_id(args.run_id or lab.new_run_id("archive"))
        run_dir = os.path.join(args.results, run_id)
        os.makedirs(run_dir)
        env = environment.new_environment(KIND.name, run_id, plan, comparable, configs, telemetry={
            s: TOOLS[s]["telemetry"] for s in plan["systems"]}, private=args.private,
            extra={"deviations": DEVIATIONS, "commands": [command], **kills.RECORDED,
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
    return check(run_dir)


if __name__ == "__main__":
    sys.exit(main())
