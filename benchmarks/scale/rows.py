#!/usr/bin/env python3
"""Measure the sizing rows that file count and data volume do not cover (#736).

    python3 benchmarks/scale/rows.py --profile smoke --dry-run                # the points, their longest time
    python3 benchmarks/scale/rows.py --profile per-core --vtopctl PATH --release "which file"
    python3 benchmarks/scale/rows.py --check benchmarks/scale/rows/<run-id>   # is the run complete and valid?

run.py's points answer what many files and much data cost. These five kinds of point answer the rest (`rows.json`
holds the profiles, `rows_schema.py` the figures each kind must have):

    per-core     one engine held to one logical CPU archives a backlog of `scale` sources, from each source the engine
                 has: `file`, `whole-file`, `syslog-spool` and `kafka`. The CPU's other hardware thread, when it has
                 one, is left idle; the harness and the Kafka broker are held to the other CPUs. Whether the engine
                 really ran on that CPU is read from the running process.
    partitions   one engine reads a topic of `scale` partitions that is written to at a fixed total rate. Its
                 resident memory is read once a second over a window after a warm-up. The point fails when memory was
                 still growing, when the engine was behind the producer, or when a record is missing at the end.
    growth       every round appends to each source, archives it, and, in the `pruned` variants, runs
                 `vtopctl prune-ledger` until it finds nothing more. The ledger is sized after each round. A round
                 whose prune deletes nothing fails the point, and so does a coverage audit that misses a source.
    ledger       one real row, archived by the binary under test, is copied until the ledger has `scale` rows (path,
                 inode and batch id varied), and status, list-batches and audit-coverage read it. No object is
                 behind the copies, so nothing here says what a scrub or a storage check costs.
    cluster      `scale` replicated ranges with their metadata group: see `cluster.py`.

A point ends as `ok` or `failed`, with the reason, and the run goes on with the next one. An engine that is killed for
memory, a point that passes its time limit and a prune that deletes nothing are failed points: `rows_schema.py` judges
the figures once more, here before the outcome is written and again whenever the run is loaded. The run exits 1 when a
point failed, and 2 when it could not start.

The ledger is SQLite and the store `localfs`, both under --work-root. Compression is gzip at level 6, the engine's
default. `kafka`, `partitions` and `cluster` points need Docker; those, and `per-core`, need Linux.

Results: `rows/<run-id>/`, committed by hand in a data pull request; `report.py` draws docs/operate/sizing.md from
committed runs only, and refuses a profile that is not for the page, an unreleased binary, and a throughput figure
from a shared host.
"""

from __future__ import annotations

import argparse
import csv
import datetime as dt
import functools
import json
import os
import random
import re
import secrets
import shutil
import sqlite3
import statistics
import sys
import tempfile
import time
from collections.abc import Callable, Iterable
from typing import Any

HERE = os.path.dirname(os.path.realpath(__file__))
BENCH = os.path.dirname(HERE)
if BENCH not in sys.path:
    sys.path.insert(0, BENCH)

from scale import backends as be  # noqa: E402
from scale import cluster, kafka_lab  # noqa: E402
from scale import rows_schema as schema  # noqa: E402
from scale import run as harness  # noqa: E402

PROFILES = os.path.join(HERE, "rows.json")
RESULTS = os.path.join(HERE, "rows")
PER_DIR = 1000
# What a point may take beside its own limit: seeding, starting servers, stopping the engine, reading back.
STOP_SECONDS = 60
SETUP_SECONDS = 180
FILL_SETUP_SECONDS = kafka_lab.FILL_SECONDS + 40
# An engine is behind when the records it has not committed are worth more than this beside its batch age.
LAG_SLACK_SECONDS = 60
LEAST_RATE = 0.95
# Bytes a ledger row and its index entries take at most, for the space check only.
LEDGER_ROW_BYTES = 8192
SOURCE_TYPES = {"file": "file", "whole-file": "file", "syslog-spool": "syslog_spool", "kafka": "kafka"}
DOCKER_KINDS = ("partitions", "cluster")


class PointFailed(Exception):
    """The point is a failed row; the message is its reason."""

    def __init__(self, reason: str, exit_code: int | None = None):
        super().__init__(reason)
        self.exit_code = exit_code


# ------------------------------------------------------------------ the plan


def expand(spec: dict[str, Any]) -> list[dict[str, Any]]:
    """A profile's points. The variants of a repetition run in turn, and each repetition starts with the next one, so
    that no variant always has the machine first."""
    points = []
    for cell in spec["cells"]:
        fixed = {key: value for key, value in cell.items() if key not in ("variants", "scales", "reps", "_comment")}
        variants = cell["variants"]
        for rep in range(1, cell.get("reps", 1) + 1):
            turned = [variants[(index + rep - 1) % len(variants)] for index in range(len(variants))]
            points += [
                {"variant": variant, "scale": scale, "rep": rep, **fixed}
                for variant in turned
                for scale in cell["scales"]
            ]
    return points


def load_profile(name: str, path: str = PROFILES) -> dict[str, Any]:
    with open(path, encoding="utf-8") as handle:
        profiles = json.load(handle)["profiles"]
    if name not in profiles:
        raise harness.Refused(f"no profile {name!r}; rows.json has {', '.join(sorted(profiles))}")
    points = expand(profiles[name])
    problems = [why for point in points for why in schema.point_problems(point)]
    if problems or not points:
        raise harness.Refused(f"profile {name!r}: {'; '.join(problems) or 'no point'}")
    return {"profile": name, "for_the_page": profiles[name]["for_the_page"], "points": points}


def worst_seconds(the_plan: dict[str, Any]) -> int:
    """The longest the points may take when every one of them runs into its limit."""
    total = 0
    for point in the_plan["points"]:
        fills = point["kind"] == "per-core" and point["variant"] == "kafka"
        total += point["timeout_seconds"] + STOP_SECONDS + (FILL_SETUP_SECONDS if fills else SETUP_SECONDS)
    return total


def as_files(point: dict[str, Any]) -> tuple[int, int]:
    """(files, bytes a file) with the space of a point, for run.py's space check."""
    kind, scale = point["kind"], point["scale"]
    if kind == "per-core":
        return scale, point["bytes_per_source"] * (2 if point["variant"] == "kafka" else 1)
    if kind == "growth":
        batches = point["rounds"] * point["batches_per_round"]
        return scale * batches, point["records_per_batch"] * point["record_bytes"] + LEDGER_ROW_BYTES
    if kind == "ledger":
        return 1, scale * LEDGER_ROW_BYTES
    if kind == "cluster":
        return scale, schema.REPLICAS * point["records"] * point["record_bytes"]
    seconds = point["warm_seconds"] + point["window_seconds"]
    return scale, point["rate"] * seconds * point["record_bytes"] // scale + 1


# ------------------------------------------------------------------ records

_POOL = 4096
_WORDS = (
    "auth session opened closed user denied granted route edge core latency bytes packets dropped allowed policy rule "
    "flow port kernel audit login token refresh expired cache miss hit queue depth retry backoff timeout status error"
).split()


@functools.lru_cache(maxsize=4)
def _texts(room: int) -> list[bytes]:
    """The texts of a record's `room`, one list for all streams: the harness has to stay far smaller than the engine,
    or a memory limit over both ends the harness first."""
    chosen = random.Random(736)
    pool = []
    for _ in range(_POOL):
        text = (
            f"src=10.{chosen.randrange(256)}.{chosen.randrange(256)}.{chosen.randrange(256)} "
            f"bytes={chosen.randrange(10**6)} session={chosen.getrandbits(64):016x} msg="
        )
        while len(text) < room:
            text += chosen.choice(_WORDS) + " "
        pool.append(text[:room].encode() + b"\n")
    return pool


def record_maker(size: int, stream: int = 0) -> Callable[[int], bytes]:
    """record(n): the n-th syslog line of a stream, `size` bytes with its newline, a pure function of (stream, n, size).

    The number is new in each line; the rest comes from 4,096 texts of random words, addresses and hexadecimal ids, a
    set wider than gzip's 32 KiB window, so a line does not compress away against an earlier copy of itself."""
    head = b"<134>1 2026-12-01T00:00:00.000Z edge-1 sshd 101 - - seq=%03d.%010d "
    room = size - len(head % (stream, 0)) - 1
    if room < 16:
        raise harness.Refused(f"a record of {size} bytes has no room for its text")
    pool = _texts(room)
    return lambda n: head % (stream, n) + pool[n % _POOL]


def source_path(src: str, index: int) -> str:
    return os.path.join(src, f"d{index // PER_DIR:06d}", f"f{index:07d}.log")


def append(src: str, sources: int, first: int, count: int, size: int) -> None:
    """Records first .. first+count-1 at the end of each of `sources` files under `src`."""
    makers = [record_maker(size, stream) for stream in range(min(sources, 16))]
    for index in range(sources):
        path = source_path(src, index)
        os.makedirs(os.path.dirname(path), exist_ok=True)
        record = makers[index % len(makers)]
        with open(path, "ab") as handle:
            for start in range(first, first + count, 8192):
                handle.write(b"".join(map(record, range(start, min(first + count, start + 8192)))))
            # On disk before anything is measured: the engine shares neither the disk nor a memory limit with what
            # the kernel has yet to write of its sources.
            handle.flush()
            os.fsync(handle.fileno())


# ------------------------------------------------------------------ the engine's config and ledger


def source_yaml(variant: str, src: str, topic: str = "") -> str:
    if variant == "kafka":
        return (
            "  kafka:\n    enabled: true\n"
            f'    bootstrap_servers: ["{kafka_lab.BOOTSTRAP}"]\n'
            f"    consumer_group: {topic}\n    topic_include_regex: \"^{topic}$\"\n"
            "    auto_offset_reset: earliest\n    enable_auto_commit: false\n"
        )
    paths = f"    enabled: true\n    paths: [{json.dumps(harness.source_glob(src))}]\n"
    if variant == "syslog-spool":
        return "  syslog_spool:\n" + paths
    return "  file:\n" + paths + ("    whole_file: true\n" if variant == "whole-file" else "")


def engine_config(work: str, source: str, batching: dict[str, int]) -> str:
    q = json.dumps
    return (
        "engine:\n  name: scale\n"
        f"  state_store: {q('sqlite://' + os.path.join(work, 'state.db'))}\n"
        f"  work_dir: {q(os.path.join(work, 'engine'))}\n"
        f"  ledger_digest_dir: {q(os.path.join(work, 'digests'))}\n"
        "batching:\n" + "".join(f"  {name}: {value}\n" for name, value in sorted(batching.items())) + "compression: "
        "{type: gzip, level: 6}\nchecksum: {algorithm: sha256}\n"
        f"sources:\n{source}upload:\n{be.LocalStore(os.path.join(work, 'store')).config()}partitioning: {{}}\n"
    )


_BYTES_REACHED = (
    "SELECT COUNT(*) FROM (SELECT 1 FROM batches WHERE source_type = ? AND state = 'source_committed' "
    "GROUP BY source_name HAVING MAX(CAST(json_extract(progress_end_json, '$.end_byte') AS INTEGER)) >= ?)"
)
_OFFSETS_REACHED = (
    "SELECT json_extract(progress_end_json, '$.partition'), "
    "MAX(CAST(json_extract(progress_end_json, '$.end_offset') AS INTEGER)) + 1 FROM batches "
    "WHERE source_type = 'kafka' AND state = 'source_committed' GROUP BY 1"
)
_COMMITTED = "SELECT COUNT(*), COALESCE(SUM(record_count), 0) FROM batches WHERE state = 'source_committed'"


def query(db: str, sql: str, *values: Any) -> list[tuple]:
    conn = sqlite3.connect(db, timeout=30)
    try:
        return conn.execute(sql, values).fetchall()
    finally:
        conn.close()


class Bytes:
    """run.archive's ledger for files and spools: sources committed to `end` bytes."""

    min_poll_seconds = 0.1

    def __init__(self, db: str, source_type: str, end: int):
        self.db, self.source_type, self.end = db, source_type, end

    def covered(self, _: int) -> int:
        try:
            return query(self.db, _BYTES_REACHED, self.source_type, self.end)[0][0] if os.path.exists(self.db) else 0
        except sqlite3.Error:
            return 0


class Offsets:
    """run.archive's ledger for a topic: partitions committed to their end."""

    min_poll_seconds = 0.1

    def __init__(self, db: str, ends: list[int]):
        self.db, self.ends = db, ends

    def covered(self, _: int) -> int:
        try:
            got = dict(query(self.db, _OFFSETS_REACHED)) if os.path.exists(self.db) else {}
        except sqlite3.Error:
            return 0
        return sum(got.get(partition, 0) >= end for partition, end in enumerate(self.ends))


# ------------------------------------------------------------------ the running process


def process_status(pid: int) -> dict[str, str]:
    """/proc/<pid>/status, or {} when the process is gone or the system has none."""
    try:
        with open(f"/proc/{pid}/status", encoding="ascii", errors="replace") as handle:
            return dict(text.rstrip("\n").split(":", 1) for text in handle if ":" in text)
    except OSError:
        return {}


def resident_bytes(pid: int) -> int | None:
    held = process_status(pid).get("VmRSS", "").split()
    return int(held[0]) * 1024 if held else None


def cpu_list(text: str) -> set[int]:
    """The CPUs of a kernel list such as `0-2,5`."""
    out: set[int] = set()
    for part in filter(None, text.strip().split(",")):
        low, _, high = part.partition("-")
        out |= set(range(int(low), int(high or low) + 1))
    return out


def choose_cpu(allowed: set[int], siblings: Callable[[int], set[int]]) -> tuple[int, set[int]]:
    """(the engine's CPU, the CPUs of everything else): the last one allowed, and those on other cores."""
    if not allowed:
        raise harness.Refused("no CPU is allowed to this process")
    cpu = max(allowed)
    others = allowed - siblings(cpu) - {cpu}
    if not others:
        raise harness.Refused(
            f"CPU {cpu} and its hardware thread are all this process may use: a per-core point needs another core "
            "for the harness and the Kafka broker"
        )
    return cpu, others


def thread_siblings(cpu: int) -> set[int]:
    try:
        with open(f"/sys/devices/system/cpu/cpu{cpu}/topology/thread_siblings_list", encoding="ascii") as handle:
            return cpu_list(handle.read())
    except (OSError, ValueError):
        return {cpu}


def steady(samples: list[tuple[float, int]]) -> dict[str, float]:
    """The median and the largest of a window's samples, and by how much the last third is above the first."""
    if len(samples) < 6:
        raise PointFailed(f"only {len(samples)} memory samples in the window")
    held = [size for _, size in samples]
    third = len(held) // 3
    first, last = statistics.median(held[:third]), statistics.median(held[-third:])
    return {
        "steady_rss_bytes": statistics.median(held),
        "steady_rss_max_bytes": max(held),
        "drift_percent": 100 * (last - first) / first,
        "samples": len(held),
    }


# ------------------------------------------------------------------ a point


class Point:
    """What every kind of point shares: its directory, its limit, its figures and how its processes are judged."""

    def __init__(self, lab: Lab, index: int, plan: dict[str, Any], work: str):
        self.lab, self.index, self.plan, self.work = lab, index, plan, work
        self.values: dict[int, dict[str, float]] = {}
        self.src, self.db = os.path.join(work, "src"), os.path.join(work, "state.db")
        self.config = os.path.join(work, "config.yaml")
        self.topic = ""  # the point's topic, once it exists: deleted after the point
        self.deadline = time.monotonic() + plan["timeout_seconds"]
        os.makedirs(os.path.join(work, "logs"))

    def begin(self) -> None:
        """The limit starts here: what comes before is the harness's own work."""
        self.deadline = time.monotonic() + self.plan["timeout_seconds"]

    def left(self) -> float:
        seconds = self.deadline - time.monotonic()
        if seconds <= 0:
            raise PointFailed(f"timed out: the point passed its limit of {self.plan['timeout_seconds']} s")
        return seconds

    def note(self, step: int = 0, **figures: float) -> None:
        self.values.setdefault(step, {}).update(figures)

    def write_config(self, source: str, **batching: int) -> None:
        text = engine_config(self.work, source, batching)
        with open(self.config, "w", encoding="utf-8") as handle:
            handle.write(text)
        self.lab.configs[f"{self.plan['kind']}, {self.plan['variant']}"] = text.replace(self.work, "<work>")

    def log(self, name: str) -> str:
        return os.path.join(self.work, "logs", name)

    def used(self, m: harness.Measured, prefix: str = "") -> None:
        cpu = {"user_cpu_seconds": m.user_cpu_seconds, "sys_cpu_seconds": m.sys_cpu_seconds}
        if prefix:
            cpu = {f"{prefix}cpu_seconds": m.user_cpu_seconds + m.sys_cpu_seconds}
        self.note(
            **{
                f"{prefix}wall_seconds": m.wall_seconds,
                f"{prefix}peak_rss_bytes": m.peak_rss_bytes,
                f"{prefix}floor_rss_bytes": m.floor_rss_bytes,
                **cpu,
            }
        )

    def judge(self, m: harness.Measured, reason: str, ok: bool, stderr: str) -> None:
        """PointFailed unless the process did its work; a kill that the harness did not send is named as one."""
        unread = harness.failed_reads(stderr) if os.path.exists(stderr) else ""
        if ok and not unread:
            return
        if m.exit_code == -9 and not m.timed_out and "was killed" not in reason:
            limit = min(filter(None, (harness.memory_bytes(), harness.memory_limit())), default=0)
            reason += (
                f"; killed by signal 9, which the harness did not send, at a peak of {m.peak_rss_bytes:,} bytes "
                f"resident where {limit:,} bytes of memory are allowed"
            )
        raise PointFailed("; ".join(filter(None, (reason, unread))), m.exit_code)

    def archive(self, ledger: Any, units: int, name: str = "archive", **more: Any) -> harness.Measured:
        out, err = self.log(f"{name}.stdout"), self.log(f"{name}.stderr")
        more.setdefault("interval", 0.5)
        m, detail, ok = harness.archive(
            self.lab.binary, self.config, ledger, units, 0, self.left(), STOP_SECONDS, out, err, unit="source", **more
        )
        self.used(m)
        self.judge(m, detail, ok, err)
        return m

    def command(self, name: str, *args: str) -> tuple[harness.Measured, str]:
        """A `vtopctl` command to its end; (what it used, the file with its output)."""
        out, err = self.log(f"{name}.stdout"), self.log(f"{name}.stderr")
        argv = [self.lab.binary, "--log-level", harness.LOG_LEVEL, *args, "--config", self.config]
        m = harness.measure(argv, self.left(), out, err)
        reason = f"vtopctl {args[0]} " + ("timed out and was killed" if m.timed_out else f"exited {m.exit_code}")
        self.judge(m, reason, m.exit_code == 0 and not m.timed_out, err)
        return m, out

    def committed(self) -> tuple[int, int]:
        """(batches, records) committed, from the ledger."""
        return query(self.db, _COMMITTED)[0]


class Lab:
    """The binaries, and what a run's points share. The Kafka broker is started for the first point that needs it."""

    def __init__(self, binary: str, vtop_node: str, run_dir: str, token: str):
        self.binary, self.vtop_node, self.run_dir, self.token = binary, vtop_node, run_dir, token
        self.configs: dict[str, str] = {}
        self.cpu: int | None = None
        self.others: set[int] = set()
        self._broker: Any = None

    def hold_cpus(self) -> None:
        """Choose the engine's CPU and move this process, and so everything it starts, off its core."""
        self.cpu, self.others = choose_cpu(os.sched_getaffinity(0), thread_siblings)
        os.sched_setaffinity(0, self.others)

    def broker(self) -> Any:
        if self._broker is None:
            cpus = ",".join(map(str, sorted(self.others)))
            self._broker = kafka_lab.Broker(f"vtop-scale-{self.token}-kafka", cpus)
            self._broker.start()
        return self._broker

    def close(self) -> None:
        if self._broker is not None:
            self._broker.remove()


def per_core(point: Point) -> None:
    plan, lab = point.plan, point.lab
    variant, sources, size = plan["variant"], plan["scale"], plan["record_bytes"]
    each = plan["bytes_per_source"] // size
    topic = f"scale-core-{point.index}"
    if variant == "kafka":
        broker = lab.broker()
        broker.create(topic, sources)
        point.topic = topic
        with open(point.log("producer.stderr"), "wb") as errors:
            broker.fill(topic, sources, each * sources, record_maker(size), errors)
        ledger: Any = Offsets(point.db, [each] * sources)
    else:
        append(point.src, sources, 0, each, size)
        ledger = Bytes(point.db, SOURCE_TYPES[variant], each * size)
    point.write_config(
        source_yaml(variant, point.src, topic),
        max_batch_age_seconds=1,
        idle_poll_interval_ms=200,
        max_records=plan["batch_records"],
    )
    records = sources if variant == "whole-file" else each * sources
    ran_on: list[str] = []

    def watch(pid: int) -> None:
        ran_on.append(process_status(pid).get("Cpus_allowed_list", "").strip())

    point.begin()
    point.archive(ledger, sources, prefix=("taskset", "-c", str(lab.cpu)), watch=watch)
    # The first look may come before taskset has replaced itself with the engine.
    if set(ran_on[1:] or ran_on) != {str(lab.cpu)}:
        raise PointFailed(f"the engine was not held to CPU {lab.cpu}: it was allowed {sorted(set(ran_on))}")
    batches, archived = point.committed()
    point.note(
        records=records,
        archived_records=archived,
        source_bytes=each * size * sources,
        stored_bytes=be.LocalStore(os.path.join(point.work, "store")).size()[1],
        batches=batches,
    )


class Window:
    """run.archive's ledger for a topic that is written to: nothing is done before the window is over. Then the
    producer stops, and the archive is done when every partition is committed to its end."""

    min_poll_seconds = 1.0

    def __init__(self, point: Point, broker: Any, topic: str, feeder: Any):
        self.point, self.broker, self.topic, self.feeder = point, broker, topic, feeder
        plan = point.plan
        self.opens = feeder.started + plan["warm_seconds"]
        self.closes = self.opens + plan["window_seconds"]
        self.samples: list[tuple[float, int]] = []
        self.offered = self.lag = 0.0
        self.ends: Offsets | None = None
        self.problem: Exception | None = None

    def watch(self, pid: int) -> None:
        now = time.monotonic()
        held = resident_bytes(pid)
        if self.opens <= now <= self.closes and held:
            self.samples.append((now, held))

    def covered(self, _: int) -> int:
        partitions = self.point.plan["scale"]
        if self.ends is None and time.monotonic() < self.closes:
            return 0
        try:
            if self.ends is None:
                self.offered = self.feeder.achieved()
                sent, archived = self.feeder.sent, self.point.committed()[1]
                self.lag = (sent - archived) / self.point.plan["rate"]
                sent = self.feeder.stop()
                self.broker.expect(self.topic, partitions, sent)
                self.ends = Offsets(self.point.db, kafka_lab.shares(sent, partitions))
            return self.ends.covered(0)
        except (kafka_lab.LabError, sqlite3.Error) as exc:
            # Raised here it would leave the engine running: say that all is done, and fail the point after.
            self.problem = exc
            return partitions


def partitions(point: Point) -> None:
    plan, topic = point.plan, f"scale-partitions-{point.index}"
    broker = point.lab.broker()
    broker.create(topic, plan["scale"])
    point.topic = topic
    source = source_yaml("kafka", "", topic)
    point.write_config(source, max_batch_age_seconds=plan["batch_age_seconds"])
    keys = kafka_lab.keys_for(plan["scale"])
    with open(point.log("producer.stderr"), "wb") as errors:
        feeder = kafka_lab.Feeder(
            broker.producer(topic, errors), keys, record_maker(plan["record_bytes"]), plan["rate"]
        )
        window = Window(point, broker, topic, feeder)
        try:
            point.begin()
            point.archive(window, plan["scale"], interval=1.0, watch=window.watch)
        finally:
            if window.ends is None:
                try:
                    feeder.stop(10)
                except kafka_lab.LabError:
                    pass  # the point has failed already, for a reason of its own
    if window.problem:
        raise PointFailed(str(window.problem))
    batches, archived = point.committed()
    point.note(
        records=feeder.sent,
        archived_records=archived,
        batches=batches,
        offered_rate=window.offered,
        lag_seconds=window.lag,
        **steady(window.samples),
    )
    if window.offered < LEAST_RATE * plan["rate"]:
        raise PointFailed(f"the producer offered {window.offered:,.0f} records/s, not {plan['rate']:,}")
    if window.lag > plan["batch_age_seconds"] + LAG_SLACK_SECONDS:
        raise PointFailed(
            f"the engine was behind: {window.lag:.0f} s of records were not committed at the end of the window, with "
            f"batches sealed after {plan['batch_age_seconds']} s"
        )


_PRUNED = re.compile(r"^pruned (\d+) committed ledger row", re.MULTILINE)


def prune(point: Point) -> int:
    """Rows deleted by `prune-ledger`, run until it finds none."""
    total = 0
    while True:
        older = str(point.plan["older_than_days"])
        _, out = point.command("prune", "prune-ledger", "--older-than-days", older, "--limit", "10000")
        with open(out, encoding="utf-8", errors="replace") as handle:
            found = _PRUNED.search(handle.read())
        if not found:
            raise PointFailed("prune-ledger did not say how many rows it deleted")
        if not int(found.group(1)):
            return total
        total += int(found.group(1))


def growth(point: Point) -> None:
    plan = point.plan
    source, _, pruning = plan["variant"].partition(", ")
    sources, size = plan["scale"], plan["record_bytes"]
    each = plan["batches_per_round"] * plan["records_per_batch"]
    point.write_config(
        source_yaml(source, point.src),
        max_batch_age_seconds=1,
        idle_poll_interval_ms=200,
        max_records=plan["records_per_batch"],
    )
    point.begin()
    archived = 0
    for step in range(1, plan["rounds"] + 1):
        append(point.src, sources, (step - 1) * each, each, size)
        before = point.committed()[0] if archived else 0
        point.archive(Bytes(point.db, SOURCE_TYPES[source], step * each * size), sources, interval=0.2)
        archived += point.committed()[0] - before
        deleted = prune(point) if pruning == "pruned" else 0
        ledger = be.SqliteLedger(point.db)
        db_bytes, wal_bytes = ledger.sizes()
        digests = os.path.join(point.work, "digests")
        point.note(
            step,
            archived_batches=archived,
            ledger_rows=ledger.counts()[0],
            db_bytes=db_bytes,
            wal_bytes=wal_bytes,
            deleted=deleted,
            digest_bytes=be.tree_size(digests)[1] if os.path.isdir(digests) else 0,
        )
        if pruning == "pruned" and not deleted:
            raise PointFailed(f"the prune of round {step} deleted nothing")
    point.values.pop(0)  # what the last round's archive used is no figure of the whole point
    _, out = point.command("audit", "audit-coverage")
    point.note(audited_units=(harness.audit_summary(out) or {"units": 0})["units"])


def copies(row: dict[str, Any], count: int) -> Iterable[tuple]:
    """`count` rows like `row`, each with a batch id, a path and an inode of its own."""
    batch, path = row["batch_id"], row["source_name"]
    inode = re.compile(r'"inode":\d+')
    fixed = {name: value for name, value in row.items() if not isinstance(value, str)}
    texts = {name: value for name, value in row.items() if isinstance(value, str)}
    quoted = json.dumps(path)[1:-1]
    for number in range(1, count + 1):
        new_batch, new_path = f"{batch}-{number:07d}", f"{path[:-4]}-{number:07d}.log"
        new_quoted = json.dumps(new_path)[1:-1]
        changed = {}
        for name, value in texts.items():
            value = value.replace(batch, new_batch)
            if name.startswith("progress_"):
                value = inode.sub(f'"inode":{10**9 + number}', value.replace(quoted, new_quoted))
            changed[name] = value.replace(path, new_path) if name == "source_name" else value
        yield tuple(changed[name] if name in changed else fixed[name] for name in row)


def fill_ledger(db: str, rows: int) -> None:
    """Copy the one row of `db` until it has `rows`."""
    conn = sqlite3.connect(db, timeout=30)
    try:
        conn.row_factory = sqlite3.Row
        found = [dict(row) for row in conn.execute("SELECT * FROM batches")]
        if len(found) != 1 or found[0]["state"] != "source_committed":
            raise PointFailed(f"the ledger to copy from has {len(found)} rows, not one committed row")
        conn.execute("PRAGMA synchronous = OFF")
        # The engine's own guards let a row in only as `batching`: they are put back once the copies are in.
        guards = conn.execute(
            "SELECT name, sql FROM sqlite_master WHERE type = 'trigger' AND tbl_name = 'batches'"
        ).fetchall()
        for guard in guards:
            conn.execute(f'DROP TRIGGER "{guard["name"]}"')
        names = ", ".join(found[0])
        marks = ", ".join("?" * len(found[0]))
        conn.executemany(f"INSERT INTO batches ({names}) VALUES ({marks})", copies(found[0], rows - 1))
        for guard in guards:
            conn.execute(guard["sql"])
        conn.commit()
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    finally:
        conn.close()


def ledger(point: Point) -> None:
    rows, size = point.plan["scale"], 256
    append(point.src, 1, 0, 16, size)
    point.write_config(source_yaml("file", point.src), max_batch_age_seconds=1, idle_poll_interval_ms=200)
    point.begin()
    point.archive(Bytes(point.db, "file", 16 * size), 1)
    point.values.clear()  # what the one archive used is no figure of this point
    fill_ledger(point.db, rows)
    point.note(db_bytes=sum(size or 0 for size in be.SqliteLedger(point.db).sizes()))
    for name in schema.LEDGER_COMMANDS:
        m, out = point.command(name, name)
        point.used(m, name.replace("-", "_") + "_")
        if name == "status":
            with open(out, encoding="utf-8") as handle:
                seen = int((re.search(r"^total batches: (\d+)$", handle.read(), re.MULTILINE) or [0, 0])[1])
        elif name == "list-batches":
            with open(out, "rb") as handle:
                seen = sum(1 for text in handle if text.startswith(b"source_committed "))
        else:
            got = harness.audit_summary(out) or {"ledger_rows": 0, "units": 0}
            seen = min(got["ledger_rows"], got["units"])
        if seen != rows:
            raise PointFailed(f"vtopctl {name} saw {seen:,} of {rows:,} rows")


def cluster_point(point: Point) -> None:
    plan, lab = point.plan, point.lab
    token = f"{lab.token}-{point.index}"
    nodes = cluster.Cluster(lab.binary, lab.vtop_node, point.work, token, harness.REPO, plan["node_memory"])
    point.begin()
    try:
        nodes.start(plan["scale"], min(180, point.left()))
        lab.configs.setdefault("cluster, metadata voter", nodes.meta_config(1).replace(point.work, "<work>"))
        lab.configs.setdefault("cluster, data node", nodes.data_config(1, 1).replace(point.work, "<work>"))
        point.note(**nodes.measure(plan, point.left))
        point.left()
    finally:
        nodes.remove()


MEASURE = {
    "per-core": per_core,
    "partitions": partitions,
    "growth": growth,
    "ledger": ledger,
    "cluster": cluster_point,
}


def measure_point(lab: Lab, index: int, plan: dict[str, Any], work: str) -> tuple[dict[str, Any], dict[int, dict]]:
    """(the point's row, its values). A point that raises is a failed row with what it had measured so far."""
    point = Point(lab, index, plan, work)
    outcome, code, detail = "ok", 0, "every check passed"
    try:
        MEASURE[plan["kind"]](point)
        wrong = schema.contradictions(plan, point.values)
        if wrong:
            raise PointFailed("; ".join(wrong))
    except PointFailed as exc:
        outcome, code, detail = "failed", exc.exit_code, str(exc)
    except (kafka_lab.LabError, cluster.ClusterError, be.BackendError, OSError, sqlite3.Error) as exc:
        outcome, code, detail = "failed", None, f"{type(exc).__name__}: {exc}"
    if point.topic:
        try:
            lab.broker().drop(point.topic)
        except kafka_lab.LabError as exc:
            print(f"[rows]   the topic {point.topic} stays: {exc}", flush=True)
    if outcome == "failed":
        for name in sorted(os.listdir(os.path.join(work, "logs"))):
            harness.keep_tail(point.log(name), os.path.join(lab.run_dir, "logs", f"point-{index}.txt"))
    row = {
        "point": index,
        **{key: plan[key] for key in ("kind", "variant", "scale", "rep")},
        "outcome": outcome,
        "exit_code": "" if code is None else code,
        "detail": " ".join(detail.split()),
    }
    return row, point.values


# ------------------------------------------------------------------ the run


def requirements(the_plan: dict[str, Any], vtop_node: str) -> None:
    """Refuse a plan whose points cannot run on this host."""
    points = the_plan["points"]
    docker = [p for p in points if p["kind"] in DOCKER_KINDS or p["variant"] == "kafka"]
    linux = docker or [p for p in points if p["kind"] == "per-core"]
    if linux and not sys.platform.startswith("linux"):
        raise harness.Refused(f"{linux[0]['kind']} points need Linux (/proc, CPU affinity, the host's network)")
    if any(p["kind"] == "per-core" for p in points) and shutil.which("taskset") is None:
        raise harness.Refused("per-core points need `taskset` (util-linux)")
    if docker:
        try:
            kafka_lab.docker("version", timeout=30)
        except kafka_lab.LabError as exc:
            raise harness.Refused(f"{docker[0]['kind']} points need Docker: {exc}") from exc
    if any(p["kind"] == "cluster" for p in points):
        if shutil.which("openssl") is None:
            raise harness.Refused("cluster points need `openssl` for the nodes' certificates")
        if not os.access(vtop_node, os.X_OK):
            raise harness.Refused(f"{vtop_node} is not an executable vtop-node; pass --vtop-node")


def append_rows(path: str, columns: tuple[str, ...], rows: list[dict[str, Any]]) -> None:
    with open(path, "a", newline="", encoding="utf-8") as handle:
        csv.DictWriter(handle, fieldnames=columns, lineterminator="\n").writerows(rows)


def run(
    the_plan: dict[str, Any],
    binary: str,
    vtop_node: str,
    results: str,
    run_id: str,
    work_root: str,
    build: dict[str, Any] | None = None,
    shared_host: str | None = None,
) -> int:
    run_dir = os.path.join(results, run_id)
    if os.path.exists(run_dir):
        raise harness.Refused(f"{run_dir} exists; a run is never overwritten. Name another --run-id")
    harness.check_sqlite_json()
    requirements(the_plan, vtop_node)
    spaces = [dict(zip(("files", "file_bytes"), as_files(point))) for point in the_plan["points"]]
    space = harness.check_space(work_root, {"points": spaces, "files_per_dir": PER_DIR})
    open_files = harness.set_open_files({"points": spaces})
    identity = {**harness.vtopctl_identity(binary), **(build or {})}
    if any(point["kind"] == "cluster" for point in the_plan["points"]):
        identity["vtop_node"] = harness.vtopctl_identity(vtop_node)
    host = harness.host_record(work_root, space, shared_host, open_files)
    lab = Lab(binary, vtop_node, run_dir, secrets.token_hex(3))
    if any(point["kind"] == "per-core" for point in the_plan["points"]):
        lab.hold_cpus()
    env = {
        "schema_version": schema.SCHEMA_VERSION,
        "kind": schema.KIND,
        "run_id": run_id,
        "profile": the_plan["profile"],
        "for_the_page": the_plan["for_the_page"],
        "points": the_plan["points"],
        "complete": False,
        "started_utc": harness.utc_now(),
        "finished_utc": None,
        "host": host,
        "vtopctl": identity,
        "configs": lab.configs,
        "conditions": {
            "ledger": "SQLite, one file per point, the engine's own settings (WAL)",
            "store": "localfs on the work filesystem (no network, no S3)",
            "log_level": harness.LOG_LEVEL,
            "child_env_removed": harness.CHILD_ENV_REMOVED,
            "record": "one syslog line of record_bytes with its newline; as a whole file, the file is one record",
            "kafka": f"{kafka_lab.IMAGE}, one KRaft node on the host's network, {kafka_lab.MEMORY} of memory",
            "cluster": f"{cluster.IMAGE} with the binary under test mounted; the binary's own defaults",
            "engine_cpu": lab.cpu,
            "engine_cpu_siblings": sorted(thread_siblings(lab.cpu)) if lab.cpu is not None else [],
            "other_cpus": sorted(lab.others),
        },
        "harness_commit": harness.harness_commit(),
    }
    work_base = tempfile.mkdtemp(prefix="vtop-scale-", dir=work_root)
    os.makedirs(run_dir)
    environment = os.path.join(run_dir, schema.ENVIRONMENT)
    harness.write_json(environment, env)
    for name, columns in ((schema.POINTS, schema.POINT_COLUMNS), (schema.VALUES, schema.VALUE_COLUMNS)):
        append_rows(os.path.join(run_dir, name), columns, [dict(zip(columns, columns))])
    failed = 0
    try:
        for index, point in enumerate(the_plan["points"]):
            label = f"point {index}: {point['kind']}, {point['variant']}, {point['scale']:,}, run {point['rep']}"
            print(f"[rows] {label}", flush=True)
            work = os.path.join(work_base, f"point-{index}")
            os.makedirs(work)
            row, values = measure_point(lab, index, point, work)
            shutil.rmtree(work, ignore_errors=True)
            append_rows(os.path.join(run_dir, schema.POINTS), schema.POINT_COLUMNS, [row])
            figures = [
                {"point": index, "step": step, "name": name, "value": f"{value:.12g}"}
                for step, named in sorted(values.items())
                for name, value in named.items()
            ]
            append_rows(os.path.join(run_dir, schema.VALUES), schema.VALUE_COLUMNS, figures)
            print(f"[rows]   {row['outcome']}: {row['detail']}", flush=True)
            failed += row["outcome"] != "ok"
    finally:
        lab.close()
        shutil.rmtree(work_base, ignore_errors=True)
    env.update(complete=True, finished_utc=harness.utc_now())
    harness.write_json(environment, env)
    print(f"[rows] wrote {run_dir}" + (f"; {failed} point(s) failed" if failed else ""), flush=True)
    return 1 if failed else 0


def check(run_dir: str, every_point: str = "") -> int:
    """0 for a complete, valid run (whose points all have the outcome `every_point`, when one is given), else 2."""
    try:
        loaded = schema.load_rows(run_dir)
    except schema.RowsRefused as exc:
        print(f"refused: {exc}", file=sys.stderr)
        return 2
    for point in loaded["points"]:
        named = f"{point['kind']}, {point['variant']}, {point['scale']:,}, run {point['rep']}"
        print(f"{point['outcome']:<7} {named}: {point['detail']}")
    other = [point["point"] for point in loaded["points"] if every_point and point["outcome"] != every_point]
    if other:
        print(f"points {other} are not {every_point}", file=sys.stderr)
        return 2
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--profile", help="a profile from rows.json")
    parser.add_argument("--vtopctl", help="the binary (default: VTOPCTL_BIN, else target/release/vtopctl)")
    parser.add_argument("--vtop-node", help="the node binary, for cluster points (default: beside vtopctl)")
    parser.add_argument("--results", default=RESULTS, help="where the run directory goes (default: rows/)")
    parser.add_argument("--run-id", help="the run directory's name (default: rows-<profile>-<UTC stamp>)")
    parser.add_argument("--work-root", default=tempfile.gettempdir(), help="where sources, ledgers and stores are made")
    built = parser.add_mutually_exclusive_group()
    built.add_argument("--release", metavar="TEXT", help="the binary is a published release's: which file or image")
    built.add_argument("--unreleased", metavar="COMMIT", help="built from this commit: the page refuses the run")
    parser.add_argument("--shared-host", metavar="TEXT", help="the host is shared (say how): no throughput is stated")
    parser.add_argument("--dry-run", action="store_true", help="print the points and the longest the run may take")
    parser.add_argument("--check", metavar="RUN_DIR", help="exit 0 when RUN_DIR is a complete, valid run, else 2")
    parser.add_argument("--every-point", choices=schema.OUTCOMES, help="with --check: every point has this outcome")
    args = parser.parse_args(argv)
    if args.check:
        return check(args.check, args.every_point or "")
    try:
        if not args.profile:
            raise harness.Refused("name a --profile from rows.json")
        the_plan = load_profile(args.profile)
        if args.dry_run:
            for index, point in enumerate(the_plan["points"]):
                name = f"{point['kind']}, {point['variant']}, {point['scale']:,}, run {point['rep']}"
                print(f"{index:>3} {name}: at most {point['timeout_seconds']} s")
            print(f"longest: {worst_seconds(the_plan) / 60:.0f} min, with setting up and stopping")
            return 0
        binary = harness.resolve_vtopctl(args.vtopctl)
        vtop_node = os.path.abspath(args.vtop_node or os.path.join(os.path.dirname(binary), "vtop-node"))
        stamp = dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        run_id = args.run_id or f"rows-{the_plan['profile']}-{stamp}"
        if not re.match(r"^[A-Za-z0-9][A-Za-z0-9._-]*$", run_id):
            raise harness.Refused(f"run id {run_id!r}: letters, digits, dot, dash and underscore only")
        if not os.path.isdir(args.work_root):
            raise harness.Refused(f"--work-root {args.work_root} is not a directory")
        build: dict[str, Any] = {}
        if args.release:
            build = {"released": True, "source": args.release}
        elif args.unreleased:
            build = {"released": False, "source": f"built from commit {args.unreleased}, not a release"}
        work_root = os.path.realpath(args.work_root)
        return run(the_plan, binary, vtop_node, args.results, run_id, work_root, build, args.shared_host)
    except harness.Refused as exc:
        print(f"rows refused: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
