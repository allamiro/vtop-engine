#!/usr/bin/env python3
"""Measure what file count and data volume cost the engine, up to a million files (#736).

    python3 benchmarks/scale/run.py --profile smoke --vtopctl target/debug/vtopctl      # seconds, any host
    python3 benchmarks/scale/run.py --profile files --dry-run                          # the points, the space
    python3 benchmarks/scale/run.py --profile files                                    # up to 1,000,000 files
    python3 benchmarks/scale/run.py --files 50000 --file-bytes 8192                    # one point of your own
    python3 benchmarks/scale/run.py --check benchmarks/scale/results/<run-id>          # is the run complete?

Each point is a fresh work directory: `files` source files of `file_bytes` each (128-byte lines, so a size
fixes the line count), `files_per_dir` to a directory, a new SQLite ledger and a new `localfs` store, or with
`--ledger postgres` a new PostgreSQL database and with `--store s3` a new bucket (`backends.py`). The
harness drives the released or built `vtopctl` (`--vtopctl`, else `VTOPCTL_BIN`, else
`target/release/vtopctl`; it never builds one) and never imports engine code. For each point it measures,
each as its own process:

    discover                 `vtopctl discover`: engine start and one glob of every source file
    archive                  `vtopctl run` from start until the ledger shows every file committed to its end
                             (polled; the poll interval is recorded), then SIGTERM and a clean exit
    idle_pass                `vtopctl process-once --source file` with everything committed: recovery and a pass
                             that finds nothing new
    audit_coverage           `vtopctl audit-coverage`: the ledger alone
    audit_coverage_storage   `vtopctl audit-coverage --check-storage`: one HEAD per object and manifest
    scrub                    `vtopctl scrub`: every committed object and manifest read back and verified

Wall time is the harness's monotonic clock around the process. Peak memory is the process's own peak resident
set as the kernel counted it (`wait4`'s `ru_maxrss`), not a sample; CPU is its user and system time. After the
archive the ledger's rows and file sizes and the store's files and bytes are recorded (objects, manifests and
the localfs backend's checksum sidecars). A step counts as `ok`
only when it exits 0 and its output shows the step did its whole job: every source discovered, every file
committed to its end, a pass that found nothing new, every file's source unit audited (and every object
present), every committed batch scrubbed; and when its stderr reports no source read that failed, because the
engine goes on past a file it could not read, exits 0 and, before v0.12.6, can still print `no records
available`. Otherwise it is a `failed` row with the reason. An archive that did not commit every file leaves
nothing for the later steps to read, so they are `skipped`; any other failed step does not stop the point's
later steps, which measure independent things. A failed point is kept, and the run still attempts
the plan's later points and exits 1 at the end; the page's "tested up to" is the largest point at which a
step passed, and a larger failed point is named beside it.

The archive's end is found by polling the ledger, so its wall time is late by up to one poll interval and the
poll's own query time; the interval is 0.1 s at 10,000 files or fewer (0.5 s with a PostgreSQL ledger), growing
with the ledger to 10 s at a million (`poll_seconds`); each archive row's detail names its interval.

The engine may hold a descriptor for every file of a pass, so the harness raises its own soft limit on open
files, which the engine inherits, to 1,048,576 or as near as the hard limit allows (`set_open_files`), and
records it. `--open-files N` sets another limit on purpose; one the engine can reach (the largest point's file
count and 1,024 more, or less) is marked in `environment.json`, and the sizing page never shows such a run.

Refused, exit 2, before any file is written: a limit on open files that cannot be raised above the largest
point's file count; no executable `vtopctl`, or one whose `--version` fails; an
unknown profile; a point above 1,000,000 files or 4 GiB a file, or a size that is not a whole number of lines;
a run directory that already exists (a run is never overwritten); less free space or fewer free inodes than
the largest point needs, or with `--keep-work` all of them (`--dry-run` prints both); a PostgreSQL or S3
server that is not named, or a PostgreSQL server that does not answer; and a Python whose SQLite has no JSON
functions (the completion poll reads the ledger's progress JSON).

Results: `results/<run-id>/environment.json`, `points.csv`, `steps.csv` (schema in `schema.py`), and
`logs/`. In it, `point-N-STEP.stderr` is what a step wrote to stderr (the start and the end of it when it is
long): for diagnosis, not committed (git ignores it). `point-N-STEP.txt` is the tail of a failed step's output and
is committed with its run: read it, and the failed step's row, for bucket, host and account names first. Nothing
here commits: a run is committed by hand in a data PR, and `report.py` draws docs/operate/sizing.md from committed
runs only.
"""

from __future__ import annotations

import argparse
import csv
import datetime as dt
import hashlib
import json
import os
import platform
import re
import select
import shutil
import signal
import sqlite3
import subprocess
import sys
import tempfile
import time
from collections.abc import Callable
from typing import Any, NamedTuple

HERE = os.path.dirname(os.path.realpath(__file__))
BENCH = os.path.dirname(HERE)
REPO = os.path.dirname(BENCH)
if BENCH not in sys.path:
    sys.path.insert(0, BENCH)

from compare_common import hostmeta  # noqa: E402
from scale import backends as be  # noqa: E402
from scale import schema  # noqa: E402

PROFILES = os.path.join(HERE, "profiles.json")
RESULTS = os.path.join(HERE, "results")
LOG_LEVEL = "warn"
# Per file in the store and the ledger beyond its own bytes: an object, a manifest and the localfs backend's
# checksum sidecar of each, at least one 4 KiB block apiece, and a ledger row with its index entries. An upper
# bound for the space check, not a measurement.
PER_FILE_OVERHEAD_BYTES = 4 * 4096 + 2048
SPACE_MARGIN_BYTES = 512 * 1024**2
# Per file: the source, the object, the manifest, their two sidecars and one spare; plus a directory per
# `files_per_dir`.
INODES_PER_FILE = 6
# Every file is its own source, and the default partition template (`partitioning: {}` in `engine_config`,
# `DEFAULT_TEMPLATE` in crates/vtop-core/src/partitioning.rs) gives each source its own
# `source=/format=/year=/month=/day=/hour=` chain under the shared `tenant=` directory: six directories,
# each an inode and at least one 4 KiB block. At a million files that is six million inodes, more than the
# files themselves need, so the space check counts them.
PARTITION_DIRS_PER_SOURCE = 6
DIR_BLOCK_BYTES = 4096
INODE_MARGIN = 10_000
TAIL_LINES = 40
# Of a step's stderr, at most this much from its start and as much from its end go into the run directory.
STDERR_KEPT_BYTES = 256 * 1024
# What the engine's soft limit on open files is raised to, and what it needs beside one descriptor a file: its
# ledger, sockets, runtime and the reads in flight.
OPEN_FILES = 1_048_576
OPEN_FILES_SPARE = 1_024
# Below this the engine cannot start; and to setrlimit -1 means unlimited.
OPEN_FILES_LEAST = 64


class Refused(Exception):
    """The run cannot start; nothing was written. The message says why and what to do."""


# ------------------------------------------------------------------ the plan


def load_profiles(path: str = PROFILES) -> dict[str, Any]:
    with open(path, encoding="utf-8") as handle:
        return json.load(handle)["profiles"]


def check_point(files: int, file_bytes: int) -> None:
    if not 1 <= files <= schema.MAX_FILES:
        raise Refused(f"{files} files: a point has 1 to {schema.MAX_FILES:,} files")
    if not schema.LINE_BYTES <= file_bytes <= schema.MAX_FILE_BYTES:
        raise Refused(
            f"{file_bytes} bytes a file: a file holds {schema.LINE_BYTES} bytes to {schema.MAX_FILE_BYTES:,} bytes"
        )
    if file_bytes % schema.LINE_BYTES:
        raise Refused(
            f"{file_bytes} bytes a file is not a whole number of {schema.LINE_BYTES}-byte lines; "
            f"use a multiple of {schema.LINE_BYTES}"
        )


def plan(
    profile: str | None,
    files: int | None,
    file_bytes: int | None,
    files_per_dir: int | None,
    profiles: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """The run's plan: {"profile", "points", "files_per_dir", "archive_timeout_seconds", "step_timeout_seconds"}."""
    if profile and (files is not None or file_bytes is not None):
        raise Refused("name a --profile or a point (--files and --file-bytes), not both")
    if profile:
        profiles = load_profiles() if profiles is None else profiles
        if profile not in profiles:
            raise Refused(f"no profile {profile!r}; profiles.json has {', '.join(sorted(profiles))}")
        spec = profiles[profile]
        out = {
            "profile": profile,
            "points": [{"files": p["files"], "file_bytes": p["file_bytes"]} for p in spec["points"]],
            "files_per_dir": spec["files_per_dir"] if files_per_dir is None else files_per_dir,
            "archive_timeout_seconds": spec["archive_timeout_seconds"],
            "step_timeout_seconds": spec["step_timeout_seconds"],
        }
    else:
        if files is None or file_bytes is None:
            raise Refused("name a --profile, or a point with both --files and --file-bytes")
        out = {
            "profile": "custom",
            "points": [{"files": files, "file_bytes": file_bytes}],
            "files_per_dir": 1000 if files_per_dir is None else files_per_dir,
            "archive_timeout_seconds": 43200,
            "step_timeout_seconds": 21600,
        }
    if not out["points"]:
        raise Refused(f"profile {profile!r} has no point")
    if out["files_per_dir"] < 1:
        raise Refused("--files-per-dir must be at least 1")
    for point in out["points"]:
        check_point(point["files"], point["file_bytes"])
    return out


def space_needed(files: int, file_bytes: int, files_per_dir: int) -> tuple[int, int]:
    """(bytes, inodes) one point needs at most: the sources, a store as large again, the per-file overhead,
    and each source's partition directories in the store."""
    total = files * file_bytes
    dirs = files * PARTITION_DIRS_PER_SOURCE + -(-files // files_per_dir)
    needed_bytes = 2 * total + files * PER_FILE_OVERHEAD_BYTES + dirs * DIR_BLOCK_BYTES + SPACE_MARGIN_BYTES
    needed_inodes = files * INODES_PER_FILE + dirs + INODE_MARGIN
    return needed_bytes, needed_inodes


def plan_space(the_plan: dict[str, Any], keep_work: bool = False) -> tuple[int, int]:
    """(bytes, inodes) the plan needs at most: its largest point, since points run one at a time and each is
    removed after, or with `keep_work` all of them together."""
    each = [space_needed(p["files"], p["file_bytes"], the_plan["files_per_dir"]) for p in the_plan["points"]]
    total = sum if keep_work else max
    return total(point[0] for point in each), total(point[1] for point in each)


def check_space(
    work_root: str,
    the_plan: dict[str, Any],
    disk_usage: Callable[[str], Any] = shutil.disk_usage,
    statvfs: Callable[[str], Any] = os.statvfs,
    keep_work: bool = False,
) -> dict[str, Any]:
    """Refuse when the plan does not fit (`plan_space`)."""
    need_bytes, need_inodes = plan_space(the_plan, keep_work)
    free = disk_usage(work_root).free
    vfs = statvfs(work_root)
    # A filesystem with no inode table (btrfs, some overlays) reports zero inodes in all: not a limit.
    free_inodes = vfs.f_favail if vfs.f_files else None
    problems = []
    if free < need_bytes:
        problems.append(f"{free:,} bytes free, {need_bytes:,} needed")
    if free_inodes is not None and free_inodes < need_inodes:
        problems.append(f"{free_inodes:,} inodes free, {need_inodes:,} needed")
    if problems:
        what = "every point, kept" if keep_work else "the largest point"
        raise Refused(
            f"{work_root} is too small for {what}: {'; '.join(problems)}. Name a larger --work-root, or a "
            f"smaller profile"
        )
    return {"free_bytes": free, "free_inodes": free_inodes, "needed_bytes": need_bytes, "needed_inodes": need_inodes}


def check_sqlite_json(connect: Callable[..., Any] = sqlite3.connect) -> None:
    try:
        connect(":memory:").execute("""SELECT json_extract('{"a": 1}', '$.a')""").fetchone()
    except sqlite3.Error as exc:
        raise Refused(
            f"this Python's SQLite has no JSON functions ({exc}); the completion poll reads the "
            f"ledger's progress JSON. Use a Python built with SQLite 3.38 or later, or with JSON1"
        ) from exc


def open_files_needed(the_plan: dict[str, Any]) -> int:
    return max(p["files"] for p in the_plan["points"]) + OPEN_FILES_SPARE


def set_open_files(the_plan: dict[str, Any], wanted: int | None = None, limits: Any = None) -> int:
    """Set this process's soft limit on open files, which every measured process inherits, and return it.

    A pass can hold one descriptor for each file it reads. Past the limit the engine's opens fail, it logs a line a
    file and goes on, so a run under a low limit measures passes that read a part of the files. `wanted` is taken as
    given; without it the limit is OPEN_FILES, or what the hard limit allows, and never less than the largest point
    needs."""
    if wanted is not None and wanted < OPEN_FILES_LEAST:
        raise Refused(f"--open-files {wanted}: at least {OPEN_FILES_LEAST}")
    if limits is None:
        import resource as limits
    _, hard = limits.getrlimit(limits.RLIMIT_NOFILE)
    most = float("inf") if hard == limits.RLIM_INFINITY else hard
    need = open_files_needed(the_plan)
    if wanted is not None:
        targets = [wanted] if wanted <= most else []
    else:
        # The second is for a system whose own ceiling is below an unlimited hard limit (macOS).
        targets = [t for t in (int(min(OPEN_FILES, most)), need) if need <= t <= most]
    for target in targets:
        try:
            limits.setrlimit(limits.RLIMIT_NOFILE, (target, hard))
        except (OSError, ValueError):
            continue
        return target
    raise Refused(
        f"the limit on open files cannot be set to {wanted if wanted is not None else need:,} here (the hard limit is "
        f"{'unlimited, but the system refuses it' if most == float('inf') else f'{hard:,}'}). The engine may hold a "
        f"descriptor for every file of a pass, and past the limit it leaves files unread. Raise this shell's limit "
        f"and start again (on Linux: `sudo prlimit --nofile={OPEN_FILES}:{OPEN_FILES} --pid $$`), name a smaller "
        f"profile, or measure a low limit on purpose with --open-files N"
    )


def resolve_vtopctl(given: str | None) -> str:
    path = given or os.environ.get("VTOPCTL_BIN") or os.path.join(REPO, "target", "release", "vtopctl")
    if not os.path.isfile(path) or not os.access(path, os.X_OK):
        raise Refused(
            f"{path} is not an executable vtopctl. Pass --vtopctl (a release's binary, or "
            f"`cargo build --release --bin vtopctl`); this harness never builds one"
        )
    return os.path.abspath(path)


def vtopctl_identity(path: str) -> dict[str, str]:
    try:
        proc = subprocess.run([path, "--version"], capture_output=True, text=True, timeout=60)
    except (OSError, subprocess.SubprocessError) as exc:
        raise Refused(f"{path} --version did not run ({exc})") from exc
    if proc.returncode != 0 or not proc.stdout.strip():
        raise Refused(f"{path} --version exited {proc.returncode}: {proc.stderr.strip() or '(no output)'}")
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        for block in iter(lambda: handle.read(1 << 20), b""):
            digest.update(block)
    return {"version": proc.stdout.strip(), "sha256": digest.hexdigest(), "name": os.path.basename(path)}


# ------------------------------------------------------------------ one point's files and config


def line(file_index: int, line_index: int) -> bytes:
    text = f"scale file={file_index:07d} line={line_index:010d} "
    return (text.ljust(schema.LINE_BYTES - 1, "x") + "\n").encode("ascii")


def seed(src: str, files: int, file_bytes: int, files_per_dir: int) -> None:
    """`files` files of `file_bytes` each under `src`, `files_per_dir` to a directory, every line unique."""
    lines = file_bytes // schema.LINE_BYTES
    chunk = 8192
    for index in range(files):
        directory = os.path.join(src, f"d{index // files_per_dir:06d}")
        if index % files_per_dir == 0:
            os.makedirs(directory)
        with open(os.path.join(directory, f"f{index:07d}.log"), "wb") as handle:
            for start in range(0, lines, chunk):
                handle.write(b"".join(line(index, n) for n in range(start, min(lines, start + chunk))))


def source_glob(src: str) -> str:
    return os.path.join(src, "d*", "f*.log")


def engine_config(work: str, ledger: Any = None, store: Any = None) -> str:
    """The engine's config.yaml for a point under `work`, on a SQLite ledger and a localfs store unless others
    are given. JSON strings are YAML strings, so a path is quoted."""
    q = json.dumps
    ledger = ledger or be.SqliteLedger(os.path.join(work, "state.db"))
    store = store or be.LocalStore(os.path.join(work, "store"))
    return (
        "engine:\n"
        "  name: scale\n"
        f"  state_store: {ledger.config()}\n"
        f"  work_dir: {q(os.path.join(work, 'engine'))}\n"
        f"  ledger_digest_dir: {q(os.path.join(work, 'digests'))}\n"
        "batching:\n"
        "  max_batch_age_seconds: 1\n"
        "  idle_poll_interval_ms: 200\n"
        "compression: {type: gzip, level: 1}\n"
        "checksum: {algorithm: sha256}\n"
        "sources:\n"
        "  file:\n"
        "    enabled: true\n"
        f"    paths: [{q(source_glob(os.path.join(work, 'src')))}]\n"
        "upload:\n"
        f"{store.config()}"
        "partitioning: {}\n"
    )


# ------------------------------------------------------------------ running a step


class Measured(NamedTuple):
    exit_code: int | None
    wall_seconds: float
    peak_rss_bytes: int
    user_cpu_seconds: float
    sys_cpu_seconds: float
    timed_out: bool
    floor_rss_bytes: int = 0


def rss_bytes(ru_maxrss: int, system: str = sys.platform) -> int:
    """`ru_maxrss` is bytes on macOS and KiB on Linux and the BSDs."""
    return ru_maxrss if system == "darwin" else ru_maxrss * 1024


# Removed from every measured process's environment, and recorded in the run's conditions. RUST_LOG would
# override --log-level; VTOP_LOG_FORMAT changes what the output parsers read; the other VTOP_* and OTEL_*
# variables switch on work the run does not record (a metrics listener with VTOP_METRICS_ADDR, an OTLP
# export, a failpoint with VTOP_FAILPOINT) and would skew it. Removing the whole prefix rather than a list
# keeps a variable added to the engine later from reaching the measured process unnoticed.
CHILD_ENV_REMOVED = "RUST_LOG and every VTOP_* and OTEL_* variable"


def _child_env(environ: dict[str, str] | None = None) -> dict[str, str]:
    environ = os.environ if environ is None else environ
    return {k: v for k, v in environ.items() if k != "RUST_LOG" and not k.startswith(("VTOP_", "OTEL_"))}


class Command:
    """A measured command, started by spawn.py so that its peak RSS does not begin at this process's."""

    def __init__(self, argv: list[str], stdout_path: str, stderr_path: str):
        helper = [sys.executable, "-I", "-S", os.path.join(os.path.dirname(os.path.abspath(__file__)), "spawn.py")]
        # Unbuffered, so that select() sees every line that has not been read.
        self._helper = subprocess.Popen(
            [*helper, stdout_path, stderr_path, *argv], stdout=subprocess.PIPE, bufsize=0, env=_child_env()
        )
        self.pid = int(self._line()[0])
        self.start = time.monotonic()

    def _line(self) -> list[str]:
        words = self._helper.stdout.readline().split()
        if not words:
            raise RuntimeError(f"spawn.py ended before its command did (exit {self._helper.wait()})")
        return [word.decode() for word in words]

    def ended(self, timeout: float) -> bool:
        """Whether the command ends within `timeout` seconds."""
        return bool(select.select([self._helper.stdout], [], [], max(0.0, timeout))[0])

    def signal(self, number: int) -> None:
        try:
            os.kill(self.pid, number)
        except ProcessLookupError:
            pass

    def measured(self, timeout: float) -> Measured:
        """Wait for the end, with a SIGKILL after `timeout` seconds."""
        timed_out = not self.ended(timeout)
        if timed_out:
            self.signal(signal.SIGKILL)
        status, wall, peak, user, system, floor = self._line()
        with self._helper:
            pass  # closes the pipe and reaps the helper, which has nothing left to do
        return Measured(
            os.waitstatus_to_exitcode(int(status)),
            float(wall),
            rss_bytes(int(peak)),
            float(user),
            float(system),
            timed_out,
            rss_bytes(int(floor)),
        )


def measure(argv: list[str], timeout: float, stdout_path: str, stderr_path: str) -> Measured:
    return Command(argv, stdout_path, stderr_path).measured(timeout)


def poll_seconds(files: int) -> float:
    """The completion poll's interval: the poll is a GROUP BY over the whole ledger, so its cost grows with the
    ledger and the interval grows with it, files / 100,000 s, kept between 0.1 s (10,000 files or fewer) and
    10 s (a million). The archive's wall time is late by at most one interval plus one poll, and the interval
    is in the CSV's detail."""
    return min(10.0, max(0.1, round(files / 100_000, 1)))


def archive(
    binary: str,
    cfg: str,
    ledger: Any,
    files: int,
    file_bytes: int,
    timeout: float,
    shutdown_timeout: float,
    stdout_path: str,
    stderr_path: str,
    *,
    unit: str = "file",
    interval: float | None = None,
    prefix: tuple[str, ...] = (),
    watch: Callable[[int], None] | None = None,
) -> tuple[Measured, str, bool]:
    """`vtopctl run` until every file is committed to its end, then SIGTERM. (measured, detail, ok).

    rows.py also archives partitions (`unit`), polls at an `interval` of its own, starts the engine through another
    command (`prefix`) and looks at the running process at every poll (`watch`, given its pid)."""
    interval = max(ledger.min_poll_seconds, poll_seconds(files) if interval is None else interval)
    covered = 0
    argv = [*prefix, binary, "--log-level", LOG_LEVEL, "run", "--config", cfg]
    command = Command(argv, stdout_path, stderr_path)
    start = command.start
    done_at = None
    early = False
    while True:
        if command.ended(0):
            early = True
            break
        if watch:
            watch(command.pid)
        covered = ledger.covered(file_bytes)
        now = time.monotonic()
        # A completion first seen after the deadline is a timeout, not a pass: the poll itself (a GROUP BY
        # over the ledger) can run past it.
        if covered >= files and now - start <= timeout:
            done_at = now
            break
        if now - start >= timeout:
            break
        # Never sleep past the deadline, so the last poll is at the deadline and not up to an interval after.
        time.sleep(min(interval, timeout - (now - start)))
    stopping = time.monotonic()
    if not early:
        command.signal(signal.SIGTERM)
    measured = command.measured(shutdown_timeout)
    stop_seconds = time.monotonic() - stopping
    code, killed = measured.exit_code, measured.timed_out
    measured = measured._replace(
        wall_seconds=done_at - start if done_at is not None else measured.wall_seconds,
        timed_out=done_at is None and not early,
    )
    if early:
        return (
            measured,
            (
                f"the engine exited {code} before every {unit} was committed: {covered} of {files} "
                f"(poll every {interval:g} s)"
            ),
            False,
        )
    if done_at is None:
        late = f"every {unit} committed, but first seen after the deadline" if covered >= files else ""
        return (
            measured,
            (
                f"timed out after {timeout:g} s with {late or f'{covered} of {files} {unit}s committed'} "
                f"(poll every {interval:g} s)"
            ),
            False,
        )
    if killed:
        return (
            measured,
            (
                f"all {files} {unit}s committed, but the engine did not stop within "
                f"{shutdown_timeout:g} s of SIGTERM and was killed"
            ),
            False,
        )
    detail = (
        f"all {files} {unit}s committed to their end (poll every {interval:g} s); stopped "
        f"{stop_seconds:.1f} s after SIGTERM, exit {code}"
    )
    return measured, detail, code == 0


# ------------------------------------------------------------------ reading the commands' output


def _lines(path: str):
    with open(path, encoding="utf-8", errors="replace") as handle:
        yield from handle


def discovered(path: str) -> int:
    """Sources `vtopctl discover` printed (its table rows; a log line never starts with `file `)."""
    return sum(1 for text in _lines(path) if re.match(r"^file\s+\S+\s+\S", text))


_AUDIT = re.compile(
    r"^audited (\d+) ledger row\(s\) and (\d+) digested row\(s\) from (\d+) digest file\(s\); "
    r"(\d+) source unit\(s\)"
)
_SCRUB = re.compile(r"^scrubbed (\d+) of (\d+) committed batch\(es\)")
# `vtopctl process-once` prints this, and nothing else on stdout, when the pass produced no batch.
_IDLE = re.compile(r"^no records available for source type ")
_STORAGE_OK = "storage: every committed object and manifest is present"


def audit_summary(path: str) -> dict[str, Any] | None:
    found: dict[str, Any] | None = None
    storage = False
    for text in _lines(path):
        m = _AUDIT.match(text)
        if m and found is None:
            found = {"ledger_rows": int(m.group(1)), "digest_rows": int(m.group(2)), "units": int(m.group(4))}
        if text.startswith(_STORAGE_OK):
            storage = True
    if found is not None:
        found["storage_ok"] = storage
    return found


def idle(path: str) -> bool:
    """Whether `vtopctl process-once` reported a pass with no batch."""
    return any(_IDLE.match(text) for text in _lines(path))


def scrub_summary(path: str) -> dict[str, int] | None:
    for text in _lines(path):
        m = _SCRUB.match(text)
        if m:
            return {"checked": int(m.group(1)), "committed": int(m.group(2))}
    return None


def judge(step: str, m: Measured, stdout_path: str, files: int, committed_rows: int | None) -> tuple[bool, str]:
    """Whether a finished step counts, and the detail the CSV carries."""
    if m.timed_out:
        return False, f"timed out and was killed (exit {m.exit_code})"
    if m.exit_code != 0:
        return False, f"exit {m.exit_code}"
    if step == "discover":
        n = discovered(stdout_path)
        return n == files, f"{n} of {files} sources discovered"
    if step == "idle_pass":
        # With every file committed, the pass must find nothing; a batch here means the archive was not done.
        if idle(stdout_path):
            return True, "nothing new to archive"
        return False, (
            "the pass did not report `no records available`: it found work after the archive, or could not "
            "read a source"
        )
    if step in ("audit_coverage", "audit_coverage_storage"):
        got = audit_summary(stdout_path)
        if got is None:
            return False, "no `audited ...` summary line in the output"
        detail = f"{got['ledger_rows']} ledger rows, {got['units']} of {files} source units"
        ok = got["units"] == files
        if step == "audit_coverage_storage":
            detail += "; every object and manifest present" if got["storage_ok"] else "; storage NOT confirmed"
            ok = ok and got["storage_ok"]
        return ok, detail
    if step == "scrub":
        got = scrub_summary(stdout_path)
        if got is None:
            return False, "no `scrubbed ...` summary line in the output"
        ok = got["checked"] == got["committed"] == committed_rows and got["checked"] >= files
        return ok, f"scrubbed {got['checked']} of {got['committed']} committed batches"
    raise ValueError(step)


# The engine's line for a file it could not read (crates/vtop-cli/src/engine.rs); it then goes on with the others and
# the command still exits 0. The second is the system's own text, wherever else in the engine it surfaces.
_READ_FAILED = (b"source read failed", b"Too many open files")


def failed_reads(path: str) -> str:
    """How many lines of a step's stderr report a read that failed, with the first of them; "" when none does."""
    count, first = 0, b""
    with open(path, "rb") as handle:
        for text in handle:
            if any(mark in text for mark in _READ_FAILED):
                count += 1
                first = first or text
    if not count:
        return ""
    shown = first.decode("utf-8", "replace").strip()[:300]
    return f"{count} line(s) of its stderr report a failed read, first: {shown}"


def keep_stderr(src: str, dest: str) -> None:
    """A step's stderr, into the run directory; of a long one the start and the end, and how much was left out."""
    size = os.path.getsize(src)
    if not size:
        return
    os.makedirs(os.path.dirname(dest), exist_ok=True)
    with open(src, "rb") as handle, open(dest, "wb") as out:
        if size <= 2 * STDERR_KEPT_BYTES:
            shutil.copyfileobj(handle, out)
            return
        out.write(handle.read(STDERR_KEPT_BYTES))
        out.write(f"\n--- {size - 2 * STDERR_KEPT_BYTES} bytes left out by the harness ---\n".encode())
        handle.seek(size - STDERR_KEPT_BYTES)
        shutil.copyfileobj(handle, out)


def keep_tail(src: str, dest: str) -> None:
    try:
        with open(src, "rb") as handle:
            handle.seek(0, os.SEEK_END)
            handle.seek(max(0, handle.tell() - 64 * 1024))
            tail = handle.read().decode("utf-8", "replace").splitlines()[-TAIL_LINES:]
    except OSError:
        return
    os.makedirs(os.path.dirname(dest), exist_ok=True)
    with open(dest, "a", encoding="utf-8") as handle:
        handle.write(f"--- last {TAIL_LINES} lines of {os.path.basename(src)}\n")
        handle.writelines(text[:400] + "\n" for text in tail)


# ------------------------------------------------------------------ one point


COMMANDS = {
    "discover": ["discover"],
    "idle_pass": ["process-once", "--source", "file"],
    "audit_coverage": ["audit-coverage"],
    "audit_coverage_storage": ["audit-coverage", "--check-storage"],
    "scrub": ["scrub"],
}


def migrate(binary: str, cfg: str) -> None:
    """Install the schema in a point's new PostgreSQL database: the engine never does it by itself. Not measured."""
    argv = [binary, "--log-level", LOG_LEVEL, "migrate", "--config", cfg]
    try:
        proc = subprocess.run(argv, capture_output=True, text=True, timeout=300, env=_child_env())
    except (OSError, subprocess.SubprocessError) as exc:
        raise be.BackendError(f"vtopctl migrate did not run ({exc})") from exc
    if proc.returncode != 0:
        raise be.BackendError(
            f"vtopctl migrate exited {proc.returncode}: {proc.stderr.strip()[-400:]} (a release's archive is built "
            "without PostgreSQL; its container image has it)"
        )


def measure_point(
    index: int,
    point: dict[str, int],
    the_plan: dict[str, Any],
    binary: str,
    work: str,
    run_dir: str,
    backends: be.Backends,
) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    files, file_bytes, per_dir = point["files"], point["file_bytes"], the_plan["files_per_dir"]
    step_timeout = float(the_plan["step_timeout_seconds"])
    os.makedirs(os.path.join(work, "logs"))
    ledger, store = backends.ledger(work, index), backends.store(work, index)
    cfg = os.path.join(work, "config.yaml")
    with open(cfg, "w", encoding="utf-8") as handle:
        handle.write(engine_config(work, ledger, store))
    ledger.prepare()
    if ledger.kind == "postgres":
        migrate(binary, cfg)
    started = time.monotonic()
    seed(os.path.join(work, "src"), files, file_bytes, per_dir)
    seed_seconds = time.monotonic() - started

    base = {"point": index, "files": files, "file_bytes": file_bytes}
    steps: list[dict[str, Any]] = []
    sizes: dict[str, Any] = {
        key: ""
        for key in ("ledger_rows", "committed_rows", "state_db_bytes", "state_wal_bytes", "store_files", "store_bytes")
    }
    blocked = ""

    def record(step: str, outcome: str, detail: str, m: Measured | None = None, timeout: float = step_timeout):
        steps.append(
            {
                **base,
                "step": step,
                "outcome": outcome,
                "wall_seconds": f"{m.wall_seconds:.3f}" if m else "",
                "peak_rss_bytes": m.peak_rss_bytes if m else "",
                "floor_rss_bytes": m.floor_rss_bytes if m else "",
                "user_cpu_seconds": f"{m.user_cpu_seconds:.3f}" if m else "",
                "sys_cpu_seconds": f"{m.sys_cpu_seconds:.3f}" if m else "",
                "exit_code": "" if m is None or m.exit_code is None else m.exit_code,
                "timeout_seconds": f"{timeout:g}",
                "detail": detail,
            }
        )
        if m:
            keep_stderr(
                os.path.join(work, "logs", f"{step}.stderr"),
                os.path.join(run_dir, "logs", f"point-{index}-{step}.stderr"),
            )
        if outcome == "failed":
            for name in (f"{step}.stdout", f"{step}.stderr"):
                keep_tail(os.path.join(work, "logs", name), os.path.join(run_dir, "logs", f"point-{index}-{step}.txt"))

    for step in schema.STEPS_ORDER:
        out = os.path.join(work, "logs", f"{step}.stdout")
        err = os.path.join(work, "logs", f"{step}.stderr")
        if blocked:
            record(step, "skipped", blocked)
            continue
        if step == "archive":
            timeout = float(the_plan["archive_timeout_seconds"])
            m, detail, complete = archive(binary, cfg, ledger, files, file_bytes, timeout, step_timeout, out, err)
            unread = failed_reads(err)
            detail = "; ".join(filter(None, (detail, unread)))
            record(step, "ok" if complete and not unread else "failed", detail, m, timeout)
            if not complete:
                blocked = "skipped: the archive did not complete"
                continue
            rows, committed = ledger.counts()
            db_bytes, wal_bytes = ledger.sizes()
            objects, stored = store.size()
            sizes.update(
                ledger_rows=rows,
                committed_rows=committed,
                state_db_bytes=db_bytes,
                state_wal_bytes="" if wal_bytes is None else wal_bytes,
                store_files=objects,
                store_bytes=stored,
            )
            continue
        m = measure([binary, "--log-level", LOG_LEVEL, *COMMANDS[step], "--config", cfg], step_timeout, out, err)
        committed_rows = sizes["committed_rows"] if sizes["committed_rows"] != "" else None
        ok, detail = judge(step, m, out, files, committed_rows)
        unread = failed_reads(err)
        record(step, "ok" if ok and not unread else "failed", "; ".join(filter(None, (detail, unread))), m)

    failed = [s["step"] for s in steps if s["outcome"] != "ok"]
    row = {
        **base,
        "total_bytes": files * file_bytes,
        "files_per_dir": per_dir,
        "outcome": "failed" if failed else "ok",
        "seed_seconds": f"{seed_seconds:.3f}",
        **sizes,
        "detail": f"not ok: {', '.join(failed)}" if failed else "every step ok",
    }
    return row, steps


# ------------------------------------------------------------------ the run


def utc_now() -> str:
    return dt.datetime.now(dt.timezone.utc).replace(microsecond=0).isoformat()


def memory_bytes() -> int | None:
    try:
        with open("/proc/meminfo", encoding="ascii") as handle:
            for text in handle:
                if text.startswith("MemTotal:"):
                    return int(text.split()[1]) * 1024
    except OSError:
        pass
    try:
        out = subprocess.run(["sysctl", "-n", "hw.memsize"], capture_output=True, text=True, timeout=5).stdout
        return int(out.strip())
    except (OSError, ValueError, subprocess.SubprocessError):
        return None


def memory_limit(cgroup_file: str = "/proc/self/cgroup", root: str = "/sys/fs/cgroup") -> int | None:
    """The smallest cgroup v2 `memory.max` over this process, or None: a run started under a limit has less than
    the host's memory, and its engine is killed at the limit."""
    try:
        with open(cgroup_file, encoding="ascii") as handle:
            path = next(text.strip()[3:] for text in handle if text.startswith("0::"))
    except (OSError, StopIteration, ValueError):
        return None
    limits = []
    parts = [part for part in path.split("/") if part]
    for depth in range(len(parts) + 1):
        try:
            with open(os.path.join(root, *parts[:depth], "memory.max"), encoding="ascii") as handle:
                limits.append(int(handle.read()))
        except (OSError, ValueError):  # no such file at the root; "max" is no limit
            continue
    return min(limits, default=None)


def filesystem(path: str) -> str:
    """The filesystem type `path` is on (Linux, from /proc/self/mounts), else `unknown`."""
    best, kind = "", "unknown"
    real = os.path.realpath(path)
    try:
        with open("/proc/self/mounts", encoding="utf-8") as handle:
            for text in handle:
                parts = text.split()
                if (
                    len(parts) >= 3
                    and (real == parts[1] or real.startswith(parts[1].rstrip("/") + "/"))
                    and len(parts[1]) >= len(best)
                ):
                    best, kind = parts[1], parts[2]
    except OSError:
        pass
    return kind


def harness_commit() -> str:
    try:
        return subprocess.run(
            ["git", "-C", REPO, "rev-parse", "HEAD"], capture_output=True, text=True, check=True
        ).stdout.strip()
    except (OSError, subprocess.CalledProcessError):
        return "unknown"


def host_record(
    work_root: str, space: dict[str, Any], shared_host: str | None = None, open_files: int | None = None
) -> dict[str, Any]:
    limit = memory_limit()
    return {
        "host_metadata": hostmeta.collect(),
        "cpus": os.cpu_count(),
        "memory_bytes": memory_bytes(),
        "platform": platform.platform(),
        "python": platform.python_version(),
        "sqlite": sqlite3.sqlite_version,
        "work_filesystem": filesystem(work_root),
        "work_free_bytes": space["free_bytes"],
        "work_free_inodes": space["free_inodes"],
        "open_files_limit": open_files,
        **({"memory_limit_bytes": limit} if limit else {}),
        **({"shared": shared_host} if shared_host else {}),
    }


def environment(
    run_id: str,
    the_plan: dict[str, Any],
    identity: dict[str, Any],
    work_root: str,
    space: dict[str, Any],
    backends: be.Backends,
    shared_host: str | None = None,
    open_files: int | None = None,
) -> dict[str, Any]:
    ledger, store = backends.describe()
    return {
        "schema_version": schema.SCHEMA_VERSION,
        "run_id": run_id,
        "profile": the_plan["profile"],
        "points": the_plan["points"],
        "complete": False,
        "started_utc": utc_now(),
        "finished_utc": None,
        "host": host_record(work_root, space, shared_host, open_files),
        "ledger": ledger,
        "store": store,
        "vtopctl": identity,
        "engine_config": engine_config(
            "<work>", backends.ledger("<work>", "<point>"), backends.store("<work>", "<point>")
        ),
        "conditions": {
            **backends.conditions(),
            "line_bytes": schema.LINE_BYTES,
            "files_per_dir": the_plan["files_per_dir"],
            "log_level": LOG_LEVEL,
            "archive_timeout_seconds": the_plan["archive_timeout_seconds"],
            "step_timeout_seconds": the_plan["step_timeout_seconds"],
            "peak_rss": "wait4 ru_maxrss: the process's peak resident set as the kernel counted it, never less than "
            "that of the process that forked it (floor_rss_bytes)",
            "child_env_removed": CHILD_ENV_REMOVED,
            **(
                {
                    "low_open_files": f"measured on purpose under {open_files} open files, fewer than the "
                    f"{open_files_needed(the_plan)} the largest point may need: never for the sizing page"
                }
                if open_files is not None and open_files < open_files_needed(the_plan)
                else {}
            ),
            "wall": "the harness's monotonic clock from process start to exit (the archive: to the poll that "
            "saw every file committed)",
        },
        "deviations": [
            "batching.max_batch_age_seconds is 1 (default larger), so a small file is committed within a "
            "second rather than waiting for the default age; the archive's wall time is the engine's work, "
            "not its batching window",
            f"--log-level {LOG_LEVEL}: info logs one line per batch, which at a million files is its own load",
        ],
        "harness_commit": harness_commit(),
    }


def write_json(path: str, data: dict[str, Any]) -> None:
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as handle:
        json.dump(data, handle, indent=2, sort_keys=True)
        handle.write("\n")
    os.replace(tmp, path)


def append_csv(path: str, columns: tuple[str, ...], rows: list[dict[str, Any]]) -> None:
    new = not os.path.exists(path)
    with open(path, "a", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=columns, lineterminator="\n")
        if new:
            writer.writeheader()
        writer.writerows(rows)


def run(
    the_plan: dict[str, Any],
    binary: str,
    results: str,
    run_id: str,
    work_root: str,
    keep_work: bool = False,
    backends: be.Backends | None = None,
    build: dict[str, Any] | None = None,
    shared_host: str | None = None,
    open_files: int | None = None,
) -> int:
    backends = backends or be.Backends()
    run_dir = os.path.join(results, run_id)
    if os.path.exists(run_dir):
        raise Refused(f"{run_dir} exists; a run is never overwritten. Name another --run-id")
    check_sqlite_json()
    space = check_space(work_root, the_plan, keep_work=keep_work)
    open_files = set_open_files(the_plan, open_files)
    identity = {**vtopctl_identity(binary), **(build or {})}
    try:
        env = environment(run_id, the_plan, identity, work_root, space, backends, shared_host, open_files)
    except be.BackendError as exc:
        raise Refused(str(exc)) from exc
    work_base = tempfile.mkdtemp(prefix="vtop-scale-", dir=work_root)
    os.makedirs(run_dir)
    write_json(os.path.join(run_dir, schema.ENVIRONMENT), env)
    failed = 0
    try:
        for index, point in enumerate(the_plan["points"]):
            work = os.path.join(work_base, f"point-{index}")
            print(f"[scale] point {index}: {point['files']:,} files x {point['file_bytes']:,} bytes", flush=True)
            try:
                row, steps = measure_point(index, point, the_plan, binary, work, run_dir, backends)
            finally:
                # Also when the point raised: its database would otherwise stay on the caller's server, with the
                # file that names it already gone.
                if not keep_work:
                    try:
                        backends.ledger(work, index).remove()
                    except be.BackendError as exc:
                        print(f"[scale] the point's database was left on the server: {exc}", file=sys.stderr)
                    shutil.rmtree(work, ignore_errors=True)
            append_csv(os.path.join(run_dir, schema.POINTS), schema.POINT_COLUMNS, [row])
            append_csv(os.path.join(run_dir, schema.STEPS), schema.STEP_COLUMNS, steps)
            for s in steps:
                print(
                    f"[scale]   {s['step']:<24} {s['outcome']:<8} {s['wall_seconds'] or '-':>10} s  {s['detail']}",
                    flush=True,
                )
            failed += row["outcome"] != "ok"
    finally:
        if not keep_work:
            shutil.rmtree(work_base, ignore_errors=True)
    env["complete"] = True
    env["finished_utc"] = utc_now()
    write_json(os.path.join(run_dir, schema.ENVIRONMENT), env)
    print(f"[scale] wrote {run_dir}" + (f"; {failed} point(s) failed" if failed else ""), flush=True)
    return 1 if failed else 0


def check(run_dir: str) -> int:
    try:
        loaded = schema.load_run(run_dir)
    except schema.RunRefused as exc:
        print(f"incomplete: {exc}", file=sys.stderr)
        return 2
    failed = [p["point"] for p in loaded["points"] if p["outcome"] != "ok"]
    print(f"complete: {len(loaded['points'])} point(s)" + (f", failed: {failed}" if failed else ", all ok"))
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--profile", help="a profile from profiles.json (smoke, files, volume)")
    parser.add_argument("--files", type=int, help="one point of your own: this many files")
    parser.add_argument("--file-bytes", type=int, help="one point of your own: this many bytes a file")
    parser.add_argument("--files-per-dir", type=int, help="files to a directory (default: the profile's)")
    parser.add_argument("--vtopctl", help="the binary (default: VTOPCTL_BIN, else target/release/vtopctl)")
    parser.add_argument("--results", default=RESULTS, help="where the run directory goes (default: results/)")
    parser.add_argument("--run-id", help="the run directory's name (default: scale-<profile>-<UTC stamp>)")
    parser.add_argument(
        "--work-root",
        default=tempfile.gettempdir(),
        help="where each point's files, ledger and store are made (default: the temp dir)",
    )
    parser.add_argument("--ledger", choices=be.LEDGERS, default="sqlite", help="the ledger (default: sqlite)")
    parser.add_argument("--store", choices=be.STORES, default="localfs", help="the store (default: localfs)")
    parser.add_argument("--s3-endpoint", metavar="URL", help="the S3 server, http(s)://host:port, for --store s3")
    parser.add_argument("--ledger-note", metavar="TEXT", help="which PostgreSQL server, for the run's environment")
    parser.add_argument("--store-note", metavar="TEXT", help="which S3 server, for the run's environment")
    built = parser.add_mutually_exclusive_group()
    built.add_argument("--release", metavar="TEXT", help="the binary is a published release's: which file or image")
    built.add_argument(
        "--unreleased", metavar="COMMIT", help="the binary was built from this commit: the sizing page refuses the run"
    )
    parser.add_argument(
        "--shared-host", metavar="TEXT", help="the host is shared (say how): the page then states no throughput"
    )
    parser.add_argument(
        "--open-files",
        type=int,
        metavar="N",
        help=f"the soft limit on open files to measure under (default: {OPEN_FILES}, or the hard limit when lower)",
    )
    parser.add_argument("--keep-work", action="store_true", help="keep each point's work directory")
    parser.add_argument("--dry-run", action="store_true", help="print the points and the space they need")
    parser.add_argument("--check", metavar="RUN_DIR", help="exit 0 when RUN_DIR is a complete run, else 2")
    args = parser.parse_args(argv)
    if args.check:
        return check(args.check)
    try:
        the_plan = plan(args.profile, args.files, args.file_bytes, args.files_per_dir)
        if args.dry_run:
            for p in the_plan["points"]:
                need_bytes, need_inodes = space_needed(p["files"], p["file_bytes"], the_plan["files_per_dir"])
                print(
                    f"{p['files']:>9,} files x {p['file_bytes']:>11,} bytes: up to {need_bytes / 1024**3:.1f} GiB "
                    f"and {need_inodes:,} inodes"
                )
            if args.keep_work:
                need_bytes, need_inodes = plan_space(the_plan, keep_work=True)
                print(f"every point, kept: up to {need_bytes / 1024**3:.1f} GiB and {need_inodes:,} inodes")
            return 0
        binary = resolve_vtopctl(args.vtopctl)
        stamp = dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        run_id = args.run_id or f"scale-{the_plan['profile']}-{stamp}"
        if not re.match(r"^[A-Za-z0-9][A-Za-z0-9._-]*$", run_id):
            raise Refused(f"run id {run_id!r}: letters, digits, dot, dash and underscore only")
        if not os.path.isdir(args.work_root):
            raise Refused(f"--work-root {args.work_root} is not a directory")
        notes = {"ledger": args.ledger_note or "", "store": args.store_note or ""}
        build: dict[str, Any] = {}
        if args.release:
            build = {"released": True, "source": args.release}
        elif args.unreleased:
            build = {"released": False, "source": f"built from commit {args.unreleased}, not a release"}
        try:
            backends = be.Backends(args.ledger, args.store, args.s3_endpoint, notes)
        except be.BackendError as exc:
            raise Refused(str(exc)) from exc
        return run(
            the_plan,
            binary,
            args.results,
            run_id,
            args.work_root,
            args.keep_work,
            backends,
            build,
            args.shared_host,
            args.open_files,
        )
    except Refused as exc:
        print(f"scale refused: {exc}", file=sys.stderr)
        return 2
    except be.BackendError as exc:
        # A ledger or store server failed after the first point started: the run directory stays, incomplete.
        print(f"scale stopped: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
