#!/usr/bin/env python3
"""Two releases on one machine, in turn: the archive and the idle pass (#736).

A run of run.py says what one release needs on one host. Two of them, on two shared runners, cannot say which release
is faster: at 100,000 files one release differed by more between two runners than two releases did on one. This runs
both releases in one job, in the order old, new, new, old, old, new, then once each at a larger size.

    python3 benchmarks/scale/pair.py --bin v0.12.5=PATH --bin v0.12.7=PATH --work DIR --out DIR

It uses run.py's own seeding, engine configuration, archive and idle pass, on a SQLite ledger and a localfs store. Every
archive has a new ledger, source tree and store, and a page cache that was emptied before its source was written, so
that it starts with its source files cached and nothing else. An idle pass is timed once on an emptied cache and then
on the cache the pass before it left. At the larger size both releases read both ledgers.

`runs.csv` gets a row when a run ends, with what can explain a difference: CPU time, /proc/PID/io, the system calls
perf counts where it is installed, the CPU time other machines took from this one, and the engine's slow start-up
queries. One more archive of the new release runs at INFO, for its own account of its bounded passes (`passes-N.csv`);
it is not part of the comparison. Linux, with sudo for the page cache and perf. report.py draws the archives of the
committed pairs under `benchmarks/scale/pairs/`."""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import threading
import time

HERE = os.path.dirname(os.path.realpath(__file__))
BENCH = os.path.dirname(HERE)
if BENCH not in sys.path:
    sys.path.insert(0, BENCH)

from scale import backends  # noqa: E402
from scale import run as scale  # noqa: E402

FILE_BYTES = 4096
FILES_PER_DIR = 1000
ANSI = re.compile(r"\x1b\[[0-9;]*m")
IO = ("rchar", "syscr", "read_bytes", "syscw", "write_bytes")
CALLS = ("openat", "statx", "newfstatat", "read", "pread64", "getdents64", "fsync", "fdatasync")
FIELDS = [
    "run", "phase", "version", "ledger_by", "files", "step", "cache", "outcome", "wall_seconds", "user_cpu_seconds",
    "sys_cpu_seconds", "peak_rss_bytes", *IO, *(f"calls_{c}" for c in CALLS), "machine_steal_seconds",
    "machine_iowait_seconds", "cursor_query_seconds", "newest_row_query_seconds", "bounded_passes",
    "bounded_discovery_seconds", "bounded_read_seconds", "detail",
]  # fmt: skip


def sudo(*argv):
    quiet = {"stdout": subprocess.DEVNULL, "stderr": subprocess.DEVNULL}
    return subprocess.run(["sudo", "-n", *argv], check=False, **quiet).returncode == 0


def traced_calls():
    """The system calls perf can count here: none without perf, and the run goes on without the counts."""
    if not shutil.which("perf"):
        return []
    events = [c for c in CALLS if sudo("test", "-d", f"/sys/kernel/tracing/events/syscalls/sys_enter_{c}")]
    return events if events and sudo("perf", "stat", "-e", f"syscalls:sys_enter_{events[0]}", "true") else []


class Watch:
    """/proc/PID/io four times a second and perf's counts, for one process, from just after its start to its end."""

    def __init__(self, pid, calls, out):
        self.pid, self.out, self.io, self.perf, self.done = pid, out, {}, None, threading.Event()
        if os.path.exists(out):
            os.remove(out)  # never the counts of the run before
        if calls:
            names = ",".join(f"syscalls:sys_enter_{c}" for c in calls)
            self.perf = subprocess.Popen(
                ["sudo", "-n", "perf", "stat", "-x", ",", "-o", out, "-e", names, "-p", str(pid)],
                stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, start_new_session=True,
            )  # fmt: skip
        self.thread = threading.Thread(target=self._sample, daemon=True)
        self.thread.start()

    def _sample(self):
        while True:
            try:
                with open(f"/proc/{self.pid}/io") as handle:
                    self.io = dict(text.split(": ") for text in handle.read().splitlines()) or self.io
            except (OSError, ValueError):
                pass
            if self.done.wait(0.25):
                return

    def stop(self):
        self.done.set()
        self.thread.join()
        row = {k: int(self.io[k]) for k in IO if k in self.io}
        if self.perf:
            try:
                self.perf.wait(10)
            except subprocess.TimeoutExpired:
                sudo("pkill", "-INT", "-P", str(self.perf.pid))
        try:
            if self.perf:
                self.perf.wait(10)
                sudo("chmod", "a+r", self.out)
            with open(self.out if self.perf else os.devnull) as handle:
                for text in handle:
                    part = text.split(",")
                    name = part[2].rsplit("sys_enter_", 1)[-1] if len(part) > 2 else ""
                    if name in CALLS and part[0].isdigit():
                        row[f"calls_{name}"] = int(part[0])
        except (OSError, subprocess.TimeoutExpired) as problem:
            print(f"no system call counts for this run: {problem}", flush=True)  # the timing stands without them
        return row


def machine():
    """(steal, iowait) seconds of the whole machine so far."""
    try:
        with open("/proc/stat") as handle:
            part = [int(x) for x in handle.readline().split()[1:]]
        tick = os.sysconf("SC_CLK_TCK")
        return part[7] / tick, part[4] / tick
    except (OSError, IndexError):
        return 0.0, 0.0


PASS = ("discovered", "discovery_ms", "read_pass_ms", "taken_in", "left", "room_files", "room_bytes")


def pass_rows(*paths):
    """Every bounded pass as the engine logged it: when, and its numbers."""
    for path in paths:
        with open(path, encoding="utf-8", errors="replace") as handle:
            for text in handle:
                if "file_pass_bounded" in text:
                    text = ANSI.sub("", text)
                    found = {k: re.search(rf"\b{k}=(\d+)", text) for k in PASS}
                    yield {"time": text.split()[0], **{k: m[1] if m else "" for k, m in found.items()}}


def from_log(*paths):
    """What the engine's own log says: its slow start-up queries, and its bounded passes (logged at INFO only)."""
    got, passes, discovery, reads = {}, 0, 0, 0
    for path in paths:
        with open(path, encoding="utf-8", errors="replace") as handle:
            for text in handle:
                text = ANSI.sub("", text)
                took = re.search(r"elapsed_secs=([\d.]+)", text)
                if took and 'summary="WITH committed' in text:
                    got["cursor_query_seconds"] = took[1]
                elif took and "MAX(created_at)" in text:
                    got["newest_row_query_seconds"] = took[1]
                elif "file_pass_bounded" in text:
                    passes += 1
                    discovery += int(re.search(r"discovery_ms=(\d+)", text)[1])
                    reads += int(re.search(r"read_pass_ms=(\d+)", text)[1])
    if passes:
        got["bounded_passes"] = passes
        got["bounded_discovery_seconds"] = discovery / 1000
        got["bounded_read_seconds"] = reads / 1000
    return got


def sha256(path):
    with open(path, "rb") as handle:
        return hashlib.sha256(handle.read()).hexdigest()


class Pair:
    def __init__(self, a):
        self.a, self.n, self.last, self.written_by = a, 0, None, ""
        self.calls = traced_calls()
        os.makedirs(os.path.join(a.out, "logs"))
        with open(os.path.join(a.out, "runs.csv"), "w", newline="") as handle:
            csv.DictWriter(handle, FIELDS).writeheader()
        pair = self

        class Watched(scale.Command):
            def __init__(self, *argv):
                super().__init__(*argv)
                self.watch = Watch(self.pid, pair.calls, os.path.join(a.work, "perf.csv"))

            def measured(self, timeout):
                try:
                    return super().measured(timeout)
                finally:
                    pair.last = self.watch.stop()

        scale.Command = Watched

    def empty_cache(self):
        if not self.a.keep_cache:
            os.sync()
            if not sudo("sh", "-c", "echo 3 > /proc/sys/vm/drop_caches"):
                raise SystemExit("the page cache could not be emptied, so the runs would not start alike")

    def step(self, row, work, call):
        out, err = os.path.join(work, "step.stdout"), os.path.join(work, "step.stderr")
        steal, wait = machine()
        m, detail, ok = call(out, err)
        after = machine()
        unread = scale.failed_reads(err)
        self.n += 1
        row = {
            "run": self.n, **row, "outcome": "ok" if ok and not unread else "failed",
            "wall_seconds": f"{m.wall_seconds:.3f}", "user_cpu_seconds": f"{m.user_cpu_seconds:.3f}",
            "sys_cpu_seconds": f"{m.sys_cpu_seconds:.3f}", "peak_rss_bytes": m.peak_rss_bytes, **(self.last or {}),
            "machine_steal_seconds": f"{after[0] - steal:.2f}", "machine_iowait_seconds": f"{after[1] - wait:.2f}",
            **from_log(out, err), "detail": "; ".join(filter(None, (detail, unread))),
        }  # fmt: skip
        with open(os.path.join(self.a.out, "runs.csv"), "a", newline="") as handle:
            csv.DictWriter(handle, FIELDS).writerow(row)
        passes = list(pass_rows(out, err))
        if passes:
            with open(os.path.join(self.a.out, f"passes-{self.n:02d}.csv"), "w", newline="") as handle:
                writer = csv.DictWriter(handle, ("time", *PASS))
                writer.writeheader()
                writer.writerows(passes)
        name = f"{self.n:02d}-{row['version']}-{row['step']}.stderr"
        scale.keep_stderr(err, os.path.join(self.a.out, "logs", name))
        print({k: v for k, v in row.items() if v != ""}, flush=True)
        return row["outcome"] == "ok"

    def archive(self, phase, version, files, level="warn"):
        """A new work directory, archived once. Its path; `idle` runs on it, and `remove` ends it."""
        work = os.path.join(self.a.work, "pair")
        shutil.rmtree(work, ignore_errors=True)
        os.makedirs(work)
        self.empty_cache()
        scale.seed(os.path.join(work, "src"), files, FILE_BYTES, FILES_PER_DIR)
        os.sync()
        ledger, cfg = backends.SqliteLedger(os.path.join(work, "state.db")), os.path.join(work, "config.yaml")
        with open(cfg, "w") as handle:
            handle.write(scale.engine_config(work))

        def call(out, err):
            scale.LOG_LEVEL = level
            try:
                m, detail, ok = scale.archive(self.a.bin[version], cfg, ledger, files, FILE_BYTES, 5400, 300, out, err)
            finally:
                scale.LOG_LEVEL = "warn"
            rows, committed = ledger.counts()
            return m, f"{detail}; {committed} of {rows} rows committed", ok and rows == committed == files

        self.written_by = version
        cache = "source files only" + ("" if level == "warn" else f"; log level {level}")
        row = {"phase": phase, "version": version, "ledger_by": version, "files": files, "step": "archive"}
        return work if self.step({**row, "cache": cache}, work, call) else None

    def idle(self, phase, version, files, work, cache):
        if cache == "empty":
            self.empty_cache()

        def call(out, err):
            argv = [self.a.bin[version], "--log-level", "warn", *scale.COMMANDS["idle_pass"]]
            m = scale.measure([*argv, "--config", os.path.join(work, "config.yaml")], 900, out, err)
            ok, detail = scale.judge("idle_pass", m, out, files, files)
            return m, detail, ok

        row = {"phase": phase, "version": version, "ledger_by": self.written_by, "files": files, "step": "idle_pass"}
        self.step({**row, "cache": cache}, work, call)


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--bin", action="append", required=True, metavar="VERSION=PATH", help="the older release first")
    p.add_argument("--work", required=True)
    p.add_argument("--out", required=True)
    p.add_argument("--files", type=int, default=100_000)
    p.add_argument("--large", type=int, default=300_000, help="0 for none")
    p.add_argument("--warm-up", type=int, default=10_000)
    p.add_argument("--large-until", type=float, default=10_800, help="start none later than this, in seconds")
    p.add_argument("--keep-cache", action="store_true", help="do not empty the page cache (a trial without sudo)")
    a = p.parse_args()
    a.bin = dict(b.split("=", 1) for b in a.bin)
    if len(a.bin) != 2:
        p.error("give --bin twice, with two different versions")
    old, new = a.bin
    began = time.monotonic()
    pair = Pair(a)
    with open("/proc/cpuinfo" if os.path.exists("/proc/cpuinfo") else os.devnull) as handle:
        cpu = re.search(r"model name\s*: (.*)", handle.read())
    facts = {
        "cpu": cpu and cpu[1],
        "cpus": os.cpu_count(),
        "kernel": os.uname().release,
        "counted_calls": pair.calls,
        "open_files": scale.set_open_files({"points": [{"files": max(a.files, a.large)}]}),
        "order": [old, new, new, old, old, new],
        "sha256": {version: sha256(path) for version, path in a.bin.items()},
    }
    with open(os.path.join(a.out, "machine.json"), "w") as handle:
        json.dump(facts, handle, indent=1)
    print(facts, flush=True)

    for version in (old, new):
        pair.archive("warm-up", version, a.warm_up)
    for version in facts["order"]:
        work = pair.archive("pair", version, a.files)
        for cache in ("empty", "after a pass", "after a pass") if work else ():
            pair.idle("pair", version, a.files, work, cache)
    # Not a timed run: the engine's own account of its passes, which only INFO gives, with a line a batch beside it.
    pair.archive("passes", new, a.files, "info")
    if a.large:
        for version in (old, new):
            if time.monotonic() - began > a.large_until:
                print(f"no time left for {a.large} files on {version}", flush=True)
                continue
            work = pair.archive("large", version, a.large)
            # Both releases on one ledger, so that only the release differs between these.
            for reader in (old, new, new, old) if work else ():
                pair.idle("large", reader, a.large, work, "empty")
                pair.idle("large", reader, a.large, work, "after a pass")
    shutil.rmtree(os.path.join(a.work, "pair"), ignore_errors=True)
    with open(os.path.join(a.out, "runs.csv"), newline="") as handle:
        bad = [r["run"] for r in csv.DictReader(handle) if r["outcome"] != "ok"]
    print(f"done in {time.monotonic() - began:.0f} s; runs that failed: {', '.join(bad) or 'none'}", flush=True)
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main())
