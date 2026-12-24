#!/usr/bin/env python3
"""The cluster-plane soak's profile, fault plan, recorder and sampler (#727).

`cluster-soak.sh` drives the run: three metadata and three data nodes from
the live-chaos library, a producer and a reader that never stop, and a fault
every `fault_interval_s`. This module is the part of it that is easier to get
right in Python than in shell, and that the evaluator must agree with:

  plan          the faults the run injects, one line each. The plan is the
                engine soak's (`benchmarks/soak/soak_profile.build_plan`, #726)
                over this profile, so the driver and the evaluator derive it
                from the same file and cannot drift apart.
  event         append one event to events.jsonl
  sampler       sample every node until the run's stop file appears
  abort-check   decide whether the run can still pass; when it cannot (a node
                stays down, stays out of the replica set or keeps exiting,
                recovery after recovery fails,
                nothing is acknowledged any more, the sampler has stopped, or
                the cluster's feature level is below what the fix it is there
                to try needs, or is still not known after two asks),
                write aborted.json and say so
  leaders       every leadership a data node logged, as leaders.jsonl; refuses
                when a node lifetime's log is missing or cut short
  shim-source   the clock-skew shim's C source, read out of live-chaos
                scenario 07 the way the engine soak reads it
  field         print one value out of the profile, for the shell
  binaries      record what the run runs, as binaries.json: a release's tag
                and archive digest (checked against its SHA256SUMS once more,
                so the digest recorded is one that was checked) or a build;
                each binary's digest and version; this harness's commit

Times in the records are seconds since the run started on the system's
monotonic clock (`origin` in the run directory), which every process on the
host shares and which the clock-step fault does not move.
"""

from __future__ import annotations

import argparse
import hashlib
import http.client
import json
import math
import os
import re
import subprocess
import sys
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

HERE = Path(__file__).resolve().parent
REPO_ROOT = HERE.parents[2]
sys.path.insert(0, str(REPO_ROOT / "benchmarks" / "soak"))

import soak_lab  # noqa: E402
import soak_profile  # noqa: E402
from soak_profile import ProfileError  # noqa: E402

PROFILE_DIR = HERE / "profiles"

# The faults the driver can inject. A profile names a subset, in its order.
FAULT_KINDS = (
    "range_leader_kill",
    "meta_leader_kill",
    "partition",
    "pause",
    "disk_full",
    "clock_step",
)

# Per-node series the evaluator holds to a trend limit (and, for the data
# directory, to an absolute ceiling). `scope` has the engine soak's meaning
# (benchmarks/soak/soak_profile.TREND_SERIES): `lifetime` for what belongs to
# one process and starts again with the next (memory, open files), judged by
# comparing each process's peak across the window; `run` for what outlives a
# process (the data directory, on the node's own tmpfs), fitted across the
# whole window, restarts included. `sampled` is the sample's field when it is not
# the series' own name.
TREND_SERIES = {
    "rss_bytes": {"label": "resident memory", "unit": "bytes", "nodes": ("meta", "data"), "scope": "lifetime"},
    "open_fds": {"label": "open files", "unit": "files", "nodes": ("meta", "data"), "scope": "lifetime"},
    "data_dir_bytes": {"label": "data directory", "unit": "bytes", "nodes": ("data",), "scope": "run"},
    "meta_dir_bytes": {
        "label": "metadata directory",
        "unit": "bytes",
        "nodes": ("meta",),
        "scope": "run",
        "sampled": "data_dir_bytes",
    },
}

# What a series' entry in criteria.trend sets, for every node or, under `data` or
# `meta`, for one kind of node.
TREND_LIMITS = ("max_growth_pct", "min_abs_growth")

REQUIRED_KEYS = (
    "name",
    "description",
    "duration_s",
    "first_fault_after_s",
    "fault_interval_s",
    "quiet_tail_s",
    "fault_cycle",
    "fault_hold_s",
    "clock_step_seconds",
    "recovery_timeout_s",
    "node_down_abort_s",
    "failed_recoveries_abort",
    "no_ack_abort_s",
    "rate_records_per_s",
    "batch",
    "value_bytes",
    "sample_interval_s",
    "read_interval_s",
    "max_segment_bytes",
    "retention_bytes",
    "data_tmpfs_mib",
    "criteria",
)

# When the driver stops a run that can no longer pass (abort_decision).
ABORT_KEYS = ("node_down_abort_s", "failed_recoveries_abort", "no_ack_abort_s")

INTEGER_KEYS = (
    "duration_s",
    "first_fault_after_s",
    "fault_interval_s",
    "quiet_tail_s",
    "recovery_timeout_s",
    *ABORT_KEYS,
    "rate_records_per_s",
    "batch",
    "value_bytes",
    "sample_interval_s",
    "read_interval_s",
    "max_segment_bytes",
    "retention_bytes",
    "data_tmpfs_mib",
)

CRITERIA_KEYS = (
    "trend_window_fraction",
    "trend_min_pairs",
    "trend",
    "max_rss_bytes",
    "min_samples_fraction",
    "max_sample_gap_s",
    "min_acked_fraction",
    "max_read_gap_s",
    "max_epochs_per_fault",
    "max_mean_epochs_per_fault",
)

# The 7d profile's limits that came after its first run (#727), for judging a run
# archived with a profile that has none of them.
LATER_CRITERIA = {"max_epochs_per_fault": 4, "max_mean_epochs_per_fault": 0.9}
LATER_TRENDS = {"meta_dir_bytes": {"max_growth_pct": 10, "min_abs_growth": 8 * 2**20}}

# What a metadata directory holds once it stops growing, which a week of this
# load reaches on its second day: a full log chunk, that is only removed whole
# (vtop-meta, DEFAULT_MAX_CHUNK_BYTES); up to 6,000 entries of about 155 bytes
# that no snapshot has replaced yet (openraft takes one every 5,000 and keeps
# 1,000 before it); and three snapshots, the two kept (KEEP_NEWEST) and the one
# being written, each about 1.9 MiB, nearly all of it the 65,536 commands
# remembered against a second try (DEDUP_CAPACITY). None of it depends on the
# profile. A run of 388,000 commands, more than a week's, peaked at 12.6 MiB of
# the 15 (#727). The log and the rest have a ceiling each: the log alone rises
# and falls by a chunk, which would hide what the rest gains.
META_LOG_CEILING = round((8 + 1) * 2**20 * 1.2)
META_REST_CEILING = round(3 * 2 * 2**20 * 1.2)
META_DIR_CEILING = META_LOG_CEILING + META_REST_CEILING

# How far the largest a metadata directory gets may move from one quarter of the
# run to the next: one snapshot, and the 0.8 MiB of log between two of them.
META_DIR_LEVEL_LIMIT = 3 * 2**20

# Metadata's records grow by one for each epoch (measured: 14 and one an epoch).
# What else may be added while the soak runs, which creates nothing.
META_RECORDS_MARGIN = 8

# From this feature level metadata folds a range's old epochs into one record
# (crates/vtop-meta/src/command.rs, TRANSITION_FOLDING_FEATURE_LEVEL), once they
# are this many behind the newest (state.rs, RETAINED_TRANSITION_EPOCHS). A run
# below it has not run the fix for the metadata growth of the first one (#727).
FOLDING_FEATURE_LEVEL = 11
RETAINED_TRANSITION_EPOCHS = 1024


# How many bytes of records a replica may have held at its last sample over what
# the segments verified after it can hold: two segments that retention may have
# removed in between.
SEGMENTS_GONE_AT_THE_END = 2


def trend_limits(profile: dict, series: str, kind: str) -> dict:
    """The growth limits of a series for a `data` or a `meta` node: the series'
    own, or what its entry says for that kind of node."""
    limits = profile["criteria"]["trend"][series]
    return {**{key: limits[key] for key in TREND_LIMITS}, **limits.get(kind, {})}


def level_interval_s(profile: dict) -> int:
    """How often the driver asks for the level (cluster-soak.sh, LEVEL_INTERVAL)."""
    return min(profile["duration_s"] // 6, 3600)


# What the log keeps beside the records of every segment after the first: the
# producer's retry window, up to this many records of 48 bytes each
# (`PRODUCER_SEQUENCE_WINDOW` and the `.producers` encoding in vtop-log). The
# load is one producer, whose epochs share one window (#727).
PRODUCER_WINDOW_RECORDS = 65_536
PRODUCER_WINDOW_RECORD_BYTES = 48

# The first release whose retention bound includes the producer sidecars (#727).
SIDECARS_COUNTED_SINCE = (0, 13, 0)

# Room over the calculated size for what it leaves out: each segment's index,
# chunk index and manifest, an old epoch's 52 bytes, the node's journals, and
# the filesystem's block rounding.
DATA_DIR_MARGIN = 0.2


def producer_window_bytes(profile: dict, elapsed_s: float) -> float:
    """What one segment's producer sidecar holds after `elapsed_s` of load."""
    records = min(PRODUCER_WINDOW_RECORDS, profile["rate_records_per_s"] * elapsed_s)
    return records * PRODUCER_WINDOW_RECORD_BYTES


def retained_segments(profile: dict) -> int:
    """The most segments retention leaves: a bound's worth, and the one being
    written."""
    return math.ceil(profile["retention_bytes"] / profile["max_segment_bytes"]) + 1


def counts_sidecars(soaked: dict | None, samples: list[dict]) -> bool:
    """Whether retention counts the producer sidecars in what was soaked.

    A release (binaries.json) says so by its tag. A build can be of any commit,
    older ones included, so it is judged by what its nodes reported: retention
    has exported the sidecars' size since the change that counts them. With no
    word on retention at all, the lower ceiling applies."""
    release = (soaked or {}).get("release")
    if release:
        match = RELEASE_TAG.match(release["tag"])
        if not match:
            raise ReleaseError(f"{release['tag']!r} is not a release tag (vX.Y.Z or vX.Y.Z-rc.N)")
        return tuple(int(part) for part in match[1].split("-")[0].split(".")) >= SIDECARS_COUNTED_SINCE
    reported = {name for s in samples for node in s["nodes"].values() for name in node.get("metrics") or {}}
    return RETAINED_SIDECARS in reported or RETAINED_RECORDS not in reported


def data_dir_ceiling(profile: dict, sidecars_counted: bool = True) -> int:
    """The most a data directory may hold, plus DATA_DIR_MARGIN.

    Calculated, not a profile key: a number written down went stale when the
    sidecars were not in it, and one raised to fit a run hides the next leak.

    Up to v0.12 the retention bound counts records only, and every retained
    segment has a sidecar beside it. Since v0.13.0 the bound includes the
    sidecars, except that they never take the records below half of it: a range
    whose sidecars need more keeps half the bound and up to one segment in
    records. A pass follows every append, so a roll adds one sidecar before the
    next pass."""
    bound, segment = profile["retention_bytes"], profile["max_segment_bytes"]
    sidecar = producer_window_bytes(profile, profile["duration_s"])
    if sidecars_counted:
        held_at_half = bound / 2 + segment + (math.ceil(bound / 2 / segment) + 2) * sidecar
        most = max(bound, held_at_half) + sidecar
    else:
        most = bound + retained_segments(profile) * sidecar
    return math.ceil(most * (1 + DATA_DIR_MARGIN))


def _positive_int(profile: dict, key: str) -> int:
    value = profile.get(key)
    if not isinstance(value, int) or isinstance(value, bool) or value < 1:
        raise ProfileError(f"profile key '{key}' must be a positive integer, got {value!r}")
    return value


def validate(profile: dict, judging: bool = False) -> dict:
    """Return the profile when it can be run; raise ProfileError naming the key.
    `judging` accepts the profile of a run archived before ABORT_KEYS existed,
    which only the driver needs, or before LATER_CRITERIA, which it is given."""
    if not isinstance(profile, dict):
        raise ProfileError("a profile is a JSON object")
    if judging and not any(key in profile for key in ABORT_KEYS):
        profile = {**profile, **dict.fromkeys(ABORT_KEYS, sys.maxsize)}
    if judging and isinstance(profile.get("criteria"), dict) and isinstance(profile["criteria"].get("trend"), dict):
        criteria = {**LATER_CRITERIA, **profile["criteria"]}
        profile = {**profile, "criteria": {**criteria, "trend": {**LATER_TRENDS, **criteria["trend"]}}}
    missing = [key for key in REQUIRED_KEYS if key not in profile]
    if missing:
        raise ProfileError(f"profile is missing keys: {', '.join(missing)}")
    for key in INTEGER_KEYS:
        _positive_int(profile, key)
    # Whether only a run of a release can pass (7d). Optional: a run archived
    # before the key existed is judged without it.
    profile = {"release_required": False, **profile}
    if not isinstance(profile["release_required"], bool):
        raise ProfileError("release_required must be true or false")
    cycle = profile["fault_cycle"]
    if not isinstance(cycle, list) or not cycle:
        raise ProfileError("profile key 'fault_cycle' must be a non-empty list")
    for kind in cycle:
        if kind not in FAULT_KINDS:
            raise ProfileError(f"fault_cycle names '{kind}', which is not one of {', '.join(FAULT_KINDS)}")
    hold = profile["fault_hold_s"]
    if not isinstance(hold, dict):
        raise ProfileError("profile key 'fault_hold_s' must be an object")
    for kind in cycle:
        if not isinstance(hold.get(kind), int) or hold[kind] < 0:
            raise ProfileError(f"fault_hold_s must give a non-negative integer for '{kind}'")
    steps = profile["clock_step_seconds"]
    if not isinstance(steps, list) or not all(isinstance(s, int) and not isinstance(s, bool) and s != 0 for s in steps):
        raise ProfileError("clock_step_seconds must be a list of non-zero integers")
    if "clock_step" in cycle and not steps:
        raise ProfileError("clock_step is in fault_cycle but clock_step_seconds is empty")
    # A fault may hold a node down and then take the whole recovery timeout, and
    # that run may still pass: neither time limit may be shorter than that.
    allowed_s = max(hold[kind] for kind in cycle) + profile["recovery_timeout_s"]
    for key in ("node_down_abort_s", "no_ack_abort_s"):
        if profile[key] < allowed_s:
            raise ProfileError(
                f"{key} is {profile[key]} s; it must be at least {allowed_s} s, the longest fault hold "
                "and recovery_timeout_s, or it would abort a run whose recovery is still in time"
            )
    if profile["quiet_tail_s"] >= profile["duration_s"]:
        raise ProfileError("quiet_tail_s must be shorter than duration_s")
    if profile["retention_bytes"] < 2 * profile["max_segment_bytes"]:
        raise ProfileError("retention_bytes must hold at least two segments (max_segment_bytes)")
    if profile["data_tmpfs_mib"] * 2**20 < 2 * profile["retention_bytes"]:
        raise ProfileError("data_tmpfs_mib must be at least twice retention_bytes, or retention cannot keep up")
    # The history proves an acknowledged record was kept only if some read saw
    # it before retention reclaimed it: the retained window must outlast
    # several read intervals at the offered rate.
    record_bytes = profile["value_bytes"] + 64
    window_s = profile["retention_bytes"] / (profile["rate_records_per_s"] * record_bytes)
    if window_s < 4 * profile["read_interval_s"]:
        raise ProfileError(
            f"retention_bytes keeps about {window_s:.0f} s of records at the offered rate; it must keep "
            f"at least four read intervals ({4 * profile['read_interval_s']} s), or records can be "
            "reclaimed before a read sees them"
        )
    criteria = profile["criteria"]
    if not isinstance(criteria, dict):
        raise ProfileError("profile key 'criteria' must be an object")
    absent = [key for key in CRITERIA_KEYS if key not in criteria]
    if absent:
        raise ProfileError(f"criteria is missing keys: {', '.join(absent)}")
    fraction = criteria["trend_window_fraction"]
    if not isinstance(fraction, (int, float)) or not 0 < fraction <= 1:
        raise ProfileError("criteria.trend_window_fraction must be in (0, 1]")
    trend = criteria["trend"]
    if not isinstance(trend, dict):
        raise ProfileError("criteria.trend must be an object")
    for series in TREND_SERIES:
        entry = trend.get(series)
        if not isinstance(entry, dict):
            raise ProfileError(f"criteria.trend has no entry for '{series}'")
        own = {kind: entry[kind] for kind in ("data", "meta") if kind in entry}
        for kind, limits in own.items():
            if not isinstance(limits, dict) or not limits or set(limits) - set(TREND_LIMITS):
                raise ProfileError(f"criteria.trend.{series}.{kind} must set {' or '.join(TREND_LIMITS)}, and nothing else")
        for where, limits in ((series, entry), *((f"{series}.{kind}", limits) for kind, limits in own.items())):
            for key in TREND_LIMITS if where == series else limits:
                value = limits.get(key)
                if not isinstance(value, (int, float)) or isinstance(value, bool) or value < 0:
                    raise ProfileError(f"criteria.trend.{where}.{key} must be a non-negative number")
    _positive_int(criteria, "max_epochs_per_fault")
    mean = criteria["max_mean_epochs_per_fault"]
    if not isinstance(mean, (int, float)) or isinstance(mean, bool) or mean <= 0:
        raise ProfileError("criteria.max_mean_epochs_per_fault must be a positive number")
    # Optional, as in the engine soak's profile (default 8): the fewest
    # comparable processes memory and open files are compared across.
    if "trend_min_lifetimes" in criteria:
        soak_profile._positive_int(criteria, "trend_min_lifetimes", minimum=2)
    ceiling = max(data_dir_ceiling(profile, counted) for counted in (False, True))
    if profile["data_tmpfs_mib"] * 2**20 <= ceiling:
        raise ProfileError(
            f"data_tmpfs_mib must be over {ceiling / 2**20:.0f} MiB, what a data directory may hold: "
            "retention's records and a producer sidecar for each segment"
        )
    plan = build_plan(profile)
    if not plan:
        raise ProfileError("the profile schedules no fault: duration_s is too short")
    unscheduled = [kind for kind in cycle if kind not in {fault.kind for fault in plan}]
    if unscheduled:
        raise ProfileError(f"the plan never reaches {', '.join(unscheduled)}: lengthen duration_s")
    return profile


def build_plan(profile: dict) -> list[soak_profile.PlannedFault]:
    """The engine soak's plan over this profile: one fault every
    `fault_interval_s` from `first_fault_after_s`, cycling through
    `fault_cycle`, none in the last `quiet_tail_s`."""
    return soak_profile.build_plan(profile)


def clock_step_for(profile: dict, occurrence: int) -> int:
    return soak_profile.clock_step_for(profile, occurrence)


def load(name_or_path: str, judging: bool = False) -> dict:
    """A profile by name (`7d`) or by path, validated."""
    path = Path(name_or_path)
    if not path.suffix:
        path = PROFILE_DIR / f"{name_or_path}.json"
    try:
        profile = json.loads(path.read_text())
    except FileNotFoundError:
        known = ", ".join(sorted(p.stem for p in PROFILE_DIR.glob("*.json")))
        raise ProfileError(f"no profile at {path} (known: {known})") from None
    except json.JSONDecodeError as error:
        raise ProfileError(f"{path} is not valid JSON: {error}") from None
    return validate(profile, judging)


# ---------------------------------------------------------------------------
# Recording
# ---------------------------------------------------------------------------


def elapsed(run_dir: Path) -> float:
    origin = float((run_dir / "origin").read_text())
    return round(time.monotonic() - origin, 3)


def _stamp() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _value(text: str):
    """A `key=value` argument's value: JSON when it parses (numbers, true,
    false, null, quoted strings), the text itself otherwise."""
    try:
        return json.loads(text)
    except json.JSONDecodeError:
        return text


def append(path: Path, row: dict) -> None:
    # One write of one line on an O_APPEND descriptor: the driver, the
    # producer loop, the reader loop and the sampler append to the same files.
    line = (json.dumps(row, sort_keys=True) + "\n").encode()
    fd = os.open(path, os.O_WRONLY | os.O_APPEND | os.O_CREAT, 0o644)
    try:
        os.write(fd, line)
    finally:
        os.close(fd)


def say(text: str, stream=None) -> None:
    """Print a line that nothing depends on. The terminal or the pipe the soak
    was started from can go away in a week, and a line nobody reads must not
    change what a command answers: Python exits with 1, or with 120, when its
    output cannot be written."""
    stream = stream or sys.stdout
    try:
        print(text, file=stream, flush=True)
    except (OSError, ValueError):
        try:
            os.dup2(os.open(os.devnull, os.O_WRONLY), stream.fileno())
        except (OSError, ValueError):
            pass


def record_event(run_dir: Path, kind: str, fields: dict) -> dict:
    row = {"elapsed_s": elapsed(run_dir), "ts": _stamp(), "kind": kind, **fields}
    append(run_dir / "events.jsonl", row)
    return row


# ---------------------------------------------------------------------------
# Sampling
# ---------------------------------------------------------------------------

METRIC_LINE = re.compile(r"^([a-zA-Z_:][a-zA-Z0-9_:]*)(\{[^}]*\})?\s+(\S+)")

# What retention kept on a data node after its latest pass.
RETAINED_RECORDS = "vtop_broker_retention_retained_bytes"
RETAINED_SIDECARS = "vtop_broker_retention_producer_state_bytes"

# What the sampler keeps from each node's /metrics, by node kind. Summed over
# labels; a gauge a node does not export in its current role is left out.
META_METRICS = (
    "vtop_meta_raft_term",
    "vtop_meta_raft_leader_id",
    "vtop_meta_raft_last_applied_index",
    # What a metadata directory's size is made of. Recorded to explain it; the
    # size is what is judged.
    "vtop_meta_state_records",
    "vtop_meta_snapshot_bytes",
)
DATA_METRICS = (
    "vtop_broker_candidate_leading",
    "vtop_broker_held_fencing_epoch",
    "vtop_broker_lease_active",
    "vtop_broker_log_start_offset",
    "vtop_broker_local_committed_offset",
    "vtop_broker_cluster_committed_offset",
    RETAINED_RECORDS,
    RETAINED_SIDECARS,
)


def parse_metrics(text: str, wanted: tuple[str, ...]) -> dict:
    out: dict = {}
    for line in text.splitlines():
        if line.startswith("#"):
            continue
        match = METRIC_LINE.match(line)
        if not match:
            continue
        name, labels, value = match[1], match[2] or "", match[3]
        try:
            number = float(value)
        except ValueError:
            continue
        if name == "vtop_meta_raft_state":
            if 'state="leader"' in labels and number == 1:
                out["raft_leader"] = True
            continue
        if name in wanted:
            out[name] = out.get(name, 0.0) + number
    return out


def scrape(addr: str, wanted: tuple[str, ...], timeout: float = 3.0) -> dict | None:
    try:
        with urllib.request.urlopen(f"http://{addr}/metrics", timeout=timeout) as response:
            return parse_metrics(response.read().decode(errors="replace"), wanted)
    except (urllib.error.URLError, http.client.HTTPException, OSError, ValueError):
        # HTTPException: a node killed in the middle of its answer
        # (IncompleteRead). No scrape may end the sampler.
        return None


def proc_stats(pid: int) -> dict | None:
    """Resident memory and open files of a live process, from /proc."""
    try:
        status = Path(f"/proc/{pid}/status").read_text()
    except OSError:
        return None
    if re.search(r"^State:\s+Z", status, re.M):
        return None
    rss = re.search(r"^VmRSS:\s+(\d+) kB", status, re.M)
    try:
        fds = len(os.listdir(f"/proc/{pid}/fd"))
    except OSError:
        fds = None
    return {"rss_bytes": int(rss[1]) * 1024 if rss else None, "open_fds": fds}


def dir_bytes(path: Path) -> tuple[int | None, int | None]:
    """Total and log bytes from the same file stats. A purge between two
    walks would charge the removed log chunk to the snapshots instead."""
    def unreadable(error: OSError) -> None:
        raise error

    total = log = 0
    try:
        for root, _, files in os.walk(path, onerror=unreadable):
            for name in files:
                size = os.lstat(os.path.join(root, name)).st_blocks * 512
                total += size
                if name.endswith(META_LOG_SUFFIX):
                    log += size
    except OSError:
        # A partial walk would look like a smaller directory.
        return None, None
    return total, log


def node_state(workdir: Path, name: str) -> tuple[int | None, int]:
    """The node's current pid (None while it is down) and lifetime."""
    nodes = workdir / "nodes"
    try:
        pid = int((nodes / f"{name}.pid").read_text().strip())
    except (OSError, ValueError):
        pid = None
    try:
        life = int((nodes / f"{name}.life").read_text().strip())
    except (OSError, ValueError):
        life = 0
    return pid, life


# A chunk of the metadata log (vtop-meta, storage/log.rs).
META_LOG_SUFFIX = ".vmlog"


def oom_kills(vmstat: Path = Path("/proc/vmstat")) -> int | None:
    """Processes the host's kernel has killed for memory since it booted."""
    try:
        found = re.search(r"^oom_kill (\d+)$", vmstat.read_text(), re.MULTILINE)
    except OSError:
        return None
    return int(found[1]) if found else None


def acked_total(workdir: Path) -> int:
    """Records acknowledged so far, over every producer session (`acked-<n>`;
    `acked-<n>.tmp` is a count about to replace it, not another session)."""
    total = 0
    for path in workdir.glob("acked-*"):
        if path.suffix == ".tmp":
            continue
        try:
            total += int(path.read_text().strip() or 0)
        except (OSError, ValueError):
            pass
    return total


def sample_once(run_dir: Path, workdir: Path, layout: dict, down_since: dict | None = None) -> dict:
    """What the producer had acknowledged, how many processes the kernel had
    killed for memory, and one record per node: up,
    lifetime, the process's memory and open files, the data directory's size
    and the gauges the evaluator reads. A node that is down says since when it
    was first sampled down (`down_since` carries that between samples)."""
    down_since = {} if down_since is None else down_since
    row: dict = {
        "elapsed_s": elapsed(run_dir),
        "ts": _stamp(),
        "acked": acked_total(workdir),
        "oom_kills": oom_kills(),
        "nodes": {},
    }
    for name, node in layout.items():
        pid, life = node_state(workdir, name)
        stats = proc_stats(pid) if pid else None
        entry: dict = {"kind": node["kind"], "lifetime": life, "up": stats is not None}
        if stats:
            entry.update(stats)
            down_since.pop(name, None)
        else:
            entry["node_down_since"] = down_since.setdefault(name, row["elapsed_s"])
        wanted = META_METRICS if node["kind"] == "meta" else DATA_METRICS
        metrics = scrape(node["metrics"], wanted) if stats else None
        if metrics is not None:
            entry["metrics"] = metrics
        if node.get("data_dir"):
            entry["data_dir_bytes"], log_bytes = dir_bytes(Path(node["data_dir"]))
            if node["kind"] == "meta":
                entry["log_bytes"] = log_bytes
        if node.get("disk"):
            try:
                st = os.statvfs(node["disk"])
                entry["disk_free_bytes"] = st.f_bavail * st.f_frsize
            except OSError:
                pass
        row["nodes"][name] = entry
    append(run_dir / "samples.jsonl", row)
    return row


def sampler(run_dir: Path, workdir: Path, interval: float) -> int:
    layout = json.loads((run_dir / "nodes.json").read_text())
    stop = run_dir / "stop-sampler"
    down_since: dict = {}
    while not stop.exists():
        started = time.monotonic()
        sample_once(run_dir, workdir, layout, down_since)
        remaining = interval - (time.monotonic() - started)
        while remaining > 0 and not stop.exists():
            time.sleep(min(remaining, 1.0))
            remaining -= 1.0
    return 0


# ---------------------------------------------------------------------------
# Stopping a run that can no longer pass (#727)
# ---------------------------------------------------------------------------

# This many unplanned exits of one node inside `node_down_abort_s` are a
# restart loop: it comes back each time, so it is never down for long.
RESTART_LOOP_EXITS = 3
# `abort-check` exits with this when the run is to stop. Not 1 or 2, which a
# check that broke would give, and a broken check must not end a run.
ABORT_EXIT = 3
# The sampler is taken for dead when its last sample is older than this many
# `criteria.max_sample_gap_s`: one gap over that limit has failed the verdict.
SAMPLER_STOPPED_GAPS = 2
# How much of samples.jsonl's end the check reads: at about 2 KB a sample, a
# week's file is some 40 MB, and the no-acknowledgement limit needs its last
# hour or so.
SAMPLES_TAIL_BYTES = 8 << 20


# What says how far a node has got, and how far its peers have.
PROGRESS_METRICS = {
    "data": ("vtop_broker_local_committed_offset", "vtop_broker_cluster_committed_offset"),
    "meta": ("vtop_meta_raft_last_applied_index", "vtop_meta_raft_last_applied_index"),
}


def out_stretches(events: list[dict], samples: list[dict]) -> list[dict]:
    """Every stretch in which a node was out of its replica set, in order.

    A node is in when it is up, answers, and holds what the cluster had
    committed (for a metadata node: applied) one sample earlier; a replica that
    runs but gets no replication session stops at an offset and is out. Each
    stretch has its `node`, `from_s`, the first sample that found it out,
    `to_s`, the first that found it back (None while it is out), `counted_s`,
    from when that counts, `seen_s`, the last sample of it, and `why`. A
    stretch that began while a fault ran counts from that fault's end, and not
    at all while the fault still runs; a later fault does not start it anew."""
    faults: list[list] = []
    for event in events:
        if event.get("kind") == "fault_start":
            if faults and faults[-1][1] is None:
                faults[-1][1] = event["elapsed_s"]  # its end went unrecorded
            faults.append([event["elapsed_s"], None])
        elif event.get("kind") == "fault_end" and faults and faults[-1][1] is None:
            faults[-1][1] = event["elapsed_s"]
    stretches: list[dict] = []
    current: dict[str, dict] = {}
    furthest = {"data": 0.0, "meta": 0.0}
    for sample in samples:
        at, before = sample["elapsed_s"], dict(furthest)
        for node, entry in (sample.get("nodes") or {}).items():
            metrics, kind = entry.get("metrics") or {}, entry.get("kind")
            own, peers = PROGRESS_METRICS.get(kind, (None, None))
            furthest[kind] = max(furthest.get(kind, 0.0), metrics.get(peers, 0.0))
            has, needed = metrics.get(own), before.get(kind, 0.0)
            if not entry.get("up"):
                why = "it is down"
            elif not metrics:
                why = "it is up but does not answer"
            elif has is None:
                # A metadata node sampled before its index was recorded.
                why = None if kind == "meta" else "it is up but does not say what it holds"
            elif has < needed:
                why = f"it is up but stands at {has:.0f} where the others had {needed:.0f}"
            else:
                why = None
            if why is None:
                if node in current:
                    current.pop(node)["to_s"] = at
                continue
            if node not in current:
                during = next((end for start, end in reversed(faults) if start <= at and (end is None or at < end)), at)
                current[node] = {"node": node, "from_s": at, "to_s": None, "counted_s": during}
                stretches.append(current[node])
            current[node].update(seen_s=at, why=why)
    return stretches


def abort_decision(events: list[dict], samples: list[dict], now_s: float, profile: dict) -> dict | None:
    """Why the run should stop now, or None while it may go on.

    `events` are the run's events in the order they were recorded, `samples`
    the latest ones. The answer names the `rule` that fired, the `node` it is
    about (None for the cluster), `since_s`, when that began, and the `reason`
    in words; `harness_fault` marks the one that says nothing about the
    cluster. A node a fault holds down is down on purpose: it counts from the
    fault's end, if the fault did not bring it back.

    The events say why a node is down, the samples that it is. An event can be
    lost (a host too short of memory to start the recorder, say), and a node
    whose start went unrecorded must not end a healthy run (review of #1076):
    a node counts as down only while the samples find it down too, from the
    later of the two. One whose exit went unrecorded counts from the first
    sample that found it down, or from the end of the fault that ran then."""
    window = profile["node_down_abort_s"]
    down: dict[str, tuple[bool, float]] = {}  # node -> (planned, since)
    exits: dict[str, list[float]] = {}
    failed: list[float] = []
    faults: list[list] = []  # [start, end or None while it runs]
    fault_running = False
    load_start = None
    start_level_known = False
    for event in events:
        kind, at, node = event.get("kind"), event["elapsed_s"], event.get("node")
        if kind == "node_exit":
            down[node] = (bool(event.get("planned")), at)
            if not event.get("planned"):
                exits.setdefault(node, []).append(at)
        elif kind == "node_start":
            down.pop(node, None)
        elif kind == "fault_start":
            fault_running = True
            faults.append([at, None])
        elif kind == "fault_end":
            fault_running = False
            if faults:
                faults[-1][1] = at
            down = {name: (False, at if planned else since) for name, (planned, since) in down.items()}
        elif kind == "recovered":
            failed = [] if event.get("ok") else [*failed, at]
        elif kind == "load_start":
            load_start = at
        elif kind == "feature_level" and isinstance(event.get("level"), int):
            if event.get("when") == "start" and 0 <= at <= profile["duration_s"] / 4:
                start_level_known = True
            if event["level"] < FOLDING_FEATURE_LEVEL:
                return {
                    "rule": "feature_level",
                    "node": None,
                    "since_s": at,
                    "reason": f"the cluster runs at feature level {event['level']}, and the fix for the metadata "
                    f"growth needs {FOLDING_FEATURE_LEVEL}: this run could not show it",
                }

    # What the last sample found, and whether it is recent enough to go by.
    last_s = samples[-1]["elapsed_s"] if samples else load_start
    sampler_limit = SAMPLER_STOPPED_GAPS * profile["criteria"]["max_sample_gap_s"]
    sampled = last_s is not None and now_s - last_s < sampler_limit
    found = (samples[-1].get("nodes") or {}) if samples and sampled else {}
    for node, entry in found.items():
        sampled_since = entry.get("node_down_since")
        if node not in down and sampled_since is not None:
            during = [end for start, end in faults if start <= sampled_since and (end is None or sampled_since < end)]
            since = during[-1] if during else sampled_since
            down[node] = (since is None, sampled_since if since is None else since)
    for node, (planned, since) in sorted(down.items(), key=lambda item: item[1][1]):
        sampled_since = (found.get(node) or {}).get("node_down_since")
        if (planned and fault_running) or sampled_since is None:
            continue
        if now_s - max(since, sampled_since) >= window:
            return _abort("node_down", node, since, f"{node} has been down since {since:.0f} s", now_s - since, window)
    for node, times in sorted(exits.items()):
        recent = [at for at in times if now_s - at <= window]
        if len(recent) >= RESTART_LOOP_EXITS:
            return {
                "rule": "restart_loop",
                "node": node,
                "since_s": recent[0],
                "reason": f"{node} exited {len(recent)} times on its own since {recent[0]:.0f} s "
                f"(the limit is {RESTART_LOOP_EXITS} within {window} s)",
            }
    # The same limit for a node that runs and is out of its replica set: the
    # others keep acknowledging, so nothing above notices it.
    for stretch in out_stretches(events, samples) if sampled else ():
        node, since = stretch["node"], stretch["counted_s"]
        if stretch["to_s"] is None and since is not None and stretch["seen_s"] - since >= window:
            what = f"{node} has been out of the replica set since {since:.0f} s: {stretch['why']}"
            return _abort("replica_out", node, since, what, stretch["seen_s"] - since, window)
    if len(failed) >= profile["failed_recoveries_abort"]:
        return {
            "rule": "failed_recoveries",
            "node": None,
            "since_s": failed[0],
            "reason": f"the cluster did not recover from the last {len(failed)} faults, since {failed[0]:.0f} s "
            f"(the limit is {profile['failed_recoveries_abort']} in a row)",
        }
    if last_s is not None and not sampled:
        what = f"the sampler has recorded nothing since {last_s:.0f} s, a fault of this harness and not of the cluster"
        return {
            **_abort("sampler_stopped", None, last_s, what, now_s - last_s, sampler_limit),
            "harness_fault": True,
        }
    counts = [(s["elapsed_s"], s["acked"]) for s in samples if isinstance(s.get("acked"), int)]
    if load_start is not None and counts:
        # When the count last moved, as far back as these samples go.
        since = max(load_start, counts[0][0])
        for (_, before), (at, after) in zip(counts, counts[1:]):
            if after > before:
                since = max(load_start, at)
        # Up to the last sample, not to now: what came after it is unknown.
        idle = counts[-1][0] - since
        if idle >= profile["no_ack_abort_s"]:
            what = f"the producer has had nothing acknowledged since {since:.0f} s"
            return _abort("no_acknowledgement", None, since, what, idle, profile["no_ack_abort_s"])
    # The driver records the start level before load_start. A later hourly
    # answer cannot establish what the cluster ran at the start. Keep a
    # deadline as well in case load_start itself was lost.
    if load_start is not None and not start_level_known:
        return {"rule": "feature_level", "node": None, "since_s": load_start, "harness_fault": True,
                "reason": "no feature level recorded at the start of the load"}
    limit = 2 * level_interval_s(profile) + 120
    if not start_level_known and now_s >= limit:
        what = "the cluster has not said which feature level it ran at on startup"
        return {**_abort("feature_level", None, 0.0, what, now_s, limit), "harness_fault": True}
    return None


def _abort(rule: str, node: str | None, since: float, what: str, lasted: float, limit: int) -> dict:
    return {"rule": rule, "node": node, "since_s": since, "reason": f"{what} ({lasted:.0f} s; the limit is {limit} s)"}


def _complete_rows(path: Path, tail_bytes: int | None = None) -> tuple[list[dict], int]:
    """The records of a file others are appending to (the whole file, or what
    its last `tail_bytes` hold), and how many lines were damaged. The line
    still being written, and the one the tail cuts into, are left out. A
    damaged line is skipped: one of them must not blind every later check."""
    try:
        with open(path, "rb") as handle:
            size = handle.seek(0, os.SEEK_END)
            start = max(0, size - tail_bytes) if tail_bytes else 0
            handle.seek(start)
            lines = handle.read().split(b"\n")
    except FileNotFoundError:
        return [], 0
    rows, damaged = [], 0
    for line in lines[1 if start else 0 : -1]:
        if not line.strip():
            continue
        try:
            row = json.loads(line)
        except ValueError:
            row = None
        if isinstance(row, dict) and isinstance(row.get("elapsed_s"), (int, float)):
            rows.append(row)
        else:
            damaged += 1
    return rows, damaged


def _said_before(path: Path, count: int) -> bool:
    """Whether this count was reported already, and note it if not: the check
    runs every 30 s, and a week of one warning would bury the rest of the log."""
    try:
        if path.exists() and path.read_text().strip() == str(count):
            return True
        path.write_text(f"{count}\n")
    except OSError:
        pass
    return False


def sample_gaps(profile: dict, samples: list[dict]) -> list[tuple[str, float, float]]:
    """(node, from, to) for every stretch over `criteria.max_sample_gap_s` in which
    a node was not both measured and scraped. One of them is enough for the
    evaluator's `samples` criterion to be no result."""
    limit = profile["criteria"]["max_sample_gap_s"]
    seen: dict[str, float] = {}
    gaps = []
    for sample in samples:
        at = sample["elapsed_s"]
        for name, node in (sample.get("nodes") or {}).items():
            before = seen.setdefault(name, at)
            if node.get("up") and node.get("rss_bytes") is not None and node.get("metrics"):
                if at - before > limit:
                    gaps.append((name, before, at))
                seen[name] = at
    if samples:
        last = samples[-1]["elapsed_s"]
        gaps += [(name, since, last) for name, since in seen.items() if last - since > limit]
    return gaps


def pass_ruled_out(profile: dict, run_dir: Path, samples: list[dict], damaged_events: int) -> dict[str, str]:
    """What has already made a pass impossible without being a fault of the cluster:
    a key for each, and what to say. The run goes on, for what it may still
    find, and whoever watches it has to know that it cannot pass any more."""
    found = {}
    try:
        lost = sum(1 for line in (run_dir / "events-lost.txt").read_bytes().splitlines() if line.strip())
    except OSError:
        lost = 0
    if lost:
        found["events lost"] = f"{lost} event(s) could not be recorded (events-lost.txt)"
    if damaged_events:
        found["events damaged"] = f"{damaged_events} damaged line(s) in events.jsonl"
    limit = profile["criteria"]["max_sample_gap_s"]
    for name, since, _ in sample_gaps(profile, samples):
        found[f"gap {name} {since:.0f}"] = f"{name} was not sampled for over {limit} s from {since:.0f} s"
    return found


def warn_pass_ruled_out(run_dir: Path, found: dict[str, str]) -> None:
    """Say each of them once, loudly: cannot-pass.txt holds what was said."""
    path = run_dir / "cannot-pass.txt"
    try:
        said = {line.split("\t", 1)[0] for line in path.read_text().splitlines()}
    except (OSError, ValueError):
        said = set()
    new = {key: text for key, text in found.items() if key not in said}
    if not new:
        return
    try:
        with open(path, "a") as handle:
            handle.write("".join(f"{key}\t{text}\n" for key, text in new.items()))
    except OSError:
        pass
    say(f"=== THIS RUN CAN NO LONGER PASS: {'; '.join(new.values())}. It goes on, because it can still find a fault ===")


def abort_check(profile: dict, run_dir: Path) -> int:
    """Decide from what the run has recorded; 0 to go on, ABORT_EXIT to stop.
    An abort is said on stdout, where the operator's terminal or log has it,
    written to aborted.json and recorded as `soak_aborted`. The exit status is
    what stops the run, so a disk too full for either record does not keep a
    failed run going."""
    now_s = elapsed(run_dir)
    events, damaged_events = _complete_rows(run_dir / "events.jsonl")
    samples, damaged_samples = _complete_rows(run_dir / "samples.jsonl", SAMPLES_TAIL_BYTES)
    for name, damaged in (("events", damaged_events), ("samples", damaged_samples)):
        if damaged and not _said_before(run_dir / f"{name}-damaged.txt", damaged):
            say(f"WARNING: {damaged} damaged line(s) in {name}.jsonl left out of the check")
    found = abort_decision(events, samples, now_s, profile)
    if found is None:
        warn_pass_ruled_out(run_dir, pass_ruled_out(profile, run_dir, samples, damaged_events))
        return 0
    say(f"=== SOAK ABORTED EARLY: {found['reason']} ===")
    text = json.dumps({**found, "elapsed_s": now_s, "ts": _stamp()}, indent=2, sort_keys=True) + "\n"
    for what, write in (
        ("aborted.json", lambda: (run_dir / "aborted.json").write_text(text)),
        ("the soak_aborted event", lambda: record_event(run_dir, "soak_aborted", found)),
    ):
        try:
            write()
        except OSError as error:
            say(f"WARNING: could not write {what} ({error}); the run stops all the same")
    return ABORT_EXIT


# ---------------------------------------------------------------------------
# Leadership as the data nodes logged it
# ---------------------------------------------------------------------------

ROLE_LINE = re.compile(r"data_node_role_changed role=leader\b.*?\bepoch=(\d+)")
# A leader whose lease is granted again while it still leads goes on at the new
# epoch without changing its role, and logs this line only (vtop-node,
# lease_agent.rs).
GRANT_LINE = re.compile(r"\brange lease held\b.*?\bfencing_epoch=(\d+)")
# The driver waits for this line before it counts a lifetime.
READY_LINE = "data_node_ready"


def leaders(log_dir: Path) -> list[dict]:
    """Every leadership in every data node's logs, one row per epoch: which node, in
    which of its lifetimes, at which epoch, from the `role=leader` line or, when
    there is none for that epoch, from the lease it was granted (`grant`). Each
    node lifetime logs to its own file, `data-candidate-<n>-<lifetime>.log`.

    Raises OSError when a log is missing or has lost a part, as far as that
    shows (check_lifetime_logs)."""
    rows = []
    pattern = re.compile(r"^data-candidate-(\d+)-(\d+)\.log$")
    logged: dict[tuple[str, int], str] = {}
    for path in sorted(log_dir.iterdir()):
        match = pattern.match(path.name)
        if not match:
            continue
        node, life = f"data-{match[1]}", int(match[2])
        text = logged[node, life] = path.read_text(errors="replace")
        led: dict[int, dict] = {}
        for number, line in enumerate(text.splitlines(), 1):
            role, grant = ROLE_LINE.search(line), GRANT_LINE.search(line)
            if not role and not grant:
                continue
            epoch = int((role or grant)[1])
            row = {"node": node, "lifetime": life, "epoch": epoch, "log": path.name, "line": number}
            if role:
                led[epoch] = row
            else:
                led.setdefault(epoch, {**row, "grant": True})
        rows += led.values()
    check_lifetime_logs(log_dir, logged)
    return rows


def check_lifetime_logs(log_dir: Path, logged: dict[tuple[str, int], str]) -> None:
    """Every data node lifetime the driver counted has its log, from its start to at
    least where it was when the process had gone.

    The counters (work/nodes) say how many lifetimes there were, and without
    them a missing log cannot be told from a node that never restarted. The
    driver counts a lifetime once its log says it is ready, and records the
    log's size (`log_bytes` in `node_exit`) once the process is gone. A log
    changed in its middle at the same size does not show."""
    nodes = log_dir.parent / "nodes"
    if not nodes.is_dir():
        raise OSError(f"no {nodes}: how many lifetimes each data node had is not known")
    counted = {}
    for counter in nodes.iterdir():
        match = re.fullmatch(r"(data-\d+)\.life", counter.name)
        if match:
            counted[match[1]] = int(counter.read_text())
    for (node, life), text in logged.items():
        # A lifetime that never got ready has a log and is not counted.
        if life > counted.get(node, 0) and READY_LINE in text:
            raise OSError(f"{node} logged a lifetime {life} that nodes/{node}.life does not count")
    for node, lives in counted.items():
        for life in range(1, lives + 1):
            name = f"data-candidate-{node.removeprefix('data-')}-{life}.log"
            if not logged.get((node, life)):
                raise OSError(f"missing or empty data node log: {name}")
            if READY_LINE not in logged[node, life]:
                raise OSError(f"data node log cut short: {name} does not say the node was ready")
    lifetime_of = {}
    for event in _complete_rows(log_dir.parent.parent / "events.jsonl")[0]:
        node, pid, size = event.get("node"), event.get("pid"), event.get("log_bytes")
        if event.get("kind") == "node_start":
            lifetime_of[node, pid] = event.get("lifetime")
        elif event.get("kind") == "node_exit" and isinstance(size, int) and (node, pid) in lifetime_of:
            life = lifetime_of[node, pid]
            if (node, life) not in logged:
                continue
            path = log_dir / f"data-candidate-{node.removeprefix('data-')}-{life}.log"
            if path.stat().st_size < size:
                raise OSError(f"data node log cut short: {path.name} had {size} bytes when its node exited")


# ---------------------------------------------------------------------------
# What the run runs (binaries.json)
# ---------------------------------------------------------------------------

RELEASE_REPOSITORY = "allamiro/vtop-engine"
# A final release or a release candidate: no other pre-release gates a release.
RELEASE_TAG = re.compile(r"^v(\d+\.\d+\.\d+(?:-rc\.\d+)?)$")
SHA256_HEX = re.compile(r"^[0-9a-f]{64}$")


class ReleaseError(Exception):
    """The release's files do not check out, or a binary is not the release's."""


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        for chunk in iter(lambda: handle.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def listed_digest(sums_text: str, name: str) -> str:
    """The digest SHA256SUMS gives `name`. The release job writes
    `<hex>  ./<name>` (sha256sum over ./*); a bare or `*`-prefixed name is
    accepted too. Refuses a name listed other than exactly once."""
    found = []
    for line in sums_text.splitlines():
        parts = line.split(None, 1)
        if len(parts) != 2:
            continue
        listed = parts[1].strip().lstrip("*")
        if listed in (name, "./" + name):
            found.append(parts[0].lower())
    if len(found) != 1:
        raise ReleaseError(f"{name} is listed {len(found)} times in SHA256SUMS; it must be listed once")
    if not SHA256_HEX.match(found[0]):
        raise ReleaseError(f"SHA256SUMS gives {name} the digest {found[0]!r}, which is not a SHA-256")
    return found[0]


def verify_archive(archive: Path, sums: Path) -> str:
    """The archive's SHA-256, when it is the one SHA256SUMS lists for it."""
    try:
        text = sums.read_text()
    except OSError as error:
        raise ReleaseError(f"cannot read {sums}: {error}") from None
    expected = listed_digest(text, archive.name)
    try:
        actual = sha256_file(archive)
    except OSError as error:
        raise ReleaseError(f"cannot read {archive}: {error}") from None
    if actual != expected:
        raise ReleaseError(f"{archive.name} has sha256 {actual}; SHA256SUMS says {expected}")
    return actual


def binary_record(path: Path) -> dict:
    """A binary's path, digest and what `--version` prints (None when it does not run)."""
    try:
        done = subprocess.run([str(path), "--version"], capture_output=True, text=True, timeout=60, check=False)
        version = done.stdout.strip().splitlines()[-1] if done.returncode == 0 and done.stdout.strip() else None
    except (OSError, subprocess.SubprocessError):
        version = None
    return {"path": str(path), "sha256": sha256_file(path), "version": version}


def harness_commit(repo: Path = REPO_ROOT) -> dict:
    """The commit this harness runs from, and whether the checkout differs from it."""

    def git(*args: str) -> str | None:
        try:
            done = subprocess.run(
                ["git", "-C", str(repo), *args], capture_output=True, text=True, timeout=30, check=False
            )
        except (OSError, subprocess.SubprocessError):
            return None
        return done.stdout.strip() if done.returncode == 0 else None

    status = git("status", "--porcelain", "--untracked-files=no")
    return {"commit": git("rev-parse", "HEAD"), "dirty": None if status is None else bool(status)}


def binaries_record(
    *,
    vtop_node: Path,
    vtopctl: Path,
    feature_level: int,
    feature_level_source: str,
    release: str | None = None,
    target: str | None = None,
    archive: Path | None = None,
    sums: Path | None = None,
    repository: str = RELEASE_REPOSITORY,
    verified_by_fetch_release: bool = False,
) -> dict:
    """What binaries.json says. For a release, the archive must match its
    SHA256SUMS line, its Sigstore bundle must sit beside it, both binaries
    must report the tag's version, and the caller must have had
    scripts/compat/fetch-release.sh verify the files against `repository`
    (`verified_by_fetch_release`): this function checks the digest and the
    versions again but not the signature, so it records a release only when
    that verification ran."""
    record: dict = {
        "source": "release" if release else "build",
        "harness": harness_commit(),
        "feature_level": feature_level,
        "feature_level_source": feature_level_source,
        "vtop_node": binary_record(vtop_node),
        "vtopctl": binary_record(vtopctl),
        "release": None,
    }
    if release:
        match = RELEASE_TAG.match(release)
        if not match:
            raise ReleaseError(f"{release!r} is not a release tag (vX.Y.Z or vX.Y.Z-rc.N)")
        if archive is None or sums is None or not target:
            raise ReleaseError("a release record needs its target, archive and SHA256SUMS")
        if not verified_by_fetch_release:
            raise ReleaseError(
                "a release record needs the files verified by scripts/compat/fetch-release.sh first "
                "(cluster-soak.sh --release does it); this records no signature check it did not see"
            )
        expected_name = f"vtop-engine-{match[1]}-{target}.tar.gz"
        if archive.name != expected_name:
            raise ReleaseError(f"{archive.name} is not {release}'s archive for {target} ({expected_name})")
        digest = verify_archive(archive, sums)
        bundle = archive.with_name(archive.name + ".sigstore.json")
        if not bundle.is_file():
            raise ReleaseError(f"{bundle.name} is not beside {archive.name}: fetch-release.sh verifies with it")
        for name in ("vtop_node", "vtopctl"):
            reported = record[name]["version"]
            if not reported or not reported.endswith(" " + match[1]):
                raise ReleaseError(f"{record[name]['path']} reports {reported!r}, not version {match[1]}")
        record["release"] = {
            "tag": release,
            "repository": repository,
            "target": target,
            "archive": archive.name,
            "archive_sha256": digest,
            "sha256sums_sha256": sha256_file(sums),
            "sigstore_bundle_sha256": sha256_file(bundle),
            "verified_by": "scripts/compat/fetch-release.sh: SHA256SUMS, the Sigstore bundle, the archive's layout",
            "sigstore_identity": f"https://github.com/{repository}/.github/workflows/release.yml@refs/tags/{release}",
        }
    return record


# ---------------------------------------------------------------------------
# Command line
# ---------------------------------------------------------------------------


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    sub = parser.add_subparsers(dest="command", required=True)
    p = sub.add_parser("plan")
    p.add_argument("profile")
    p = sub.add_parser("field")
    p.add_argument("profile")
    p.add_argument("key", help="a top-level key, or criteria.<key>")
    p = sub.add_parser("step")
    p.add_argument("profile")
    p.add_argument("occurrence", type=int)
    p = sub.add_parser("event")
    p.add_argument("run_dir", type=Path)
    p.add_argument("kind")
    p.add_argument("fields", nargs="*", help="key=value; the value is JSON when it parses")
    p = sub.add_parser("sampler")
    p.add_argument("run_dir", type=Path)
    p.add_argument("workdir", type=Path)
    p.add_argument("interval", type=float)
    p = sub.add_parser("abort-check", help=f"exit {ABORT_EXIT}, having said why, when the run is to stop now")
    p.add_argument("profile")
    p.add_argument("run_dir", type=Path)
    p = sub.add_parser("leaders")
    p.add_argument("log_dir", type=Path)
    sub.add_parser("shim-source")
    p = sub.add_parser("binaries", help="write binaries.json: what the run runs")
    p.add_argument("out", type=Path)
    p.add_argument("--vtop-node", required=True, type=Path)
    p.add_argument("--vtopctl", required=True, type=Path)
    p.add_argument("--feature-level", required=True, type=int)
    p.add_argument("--feature-level-source", required=True)
    p.add_argument("--release", help="the release tag the binaries came from (vX.Y.Z or vX.Y.Z-rc.N)")
    p.add_argument("--target", help="the release archive's target triple")
    p.add_argument("--archive", type=Path, help="the release archive, checked against --sums")
    p.add_argument("--sums", type=Path, help="the release's SHA256SUMS")
    p.add_argument(
        "--repository",
        default=RELEASE_REPOSITORY,
        help=f"the repository fetch-release.sh verified the release against (default {RELEASE_REPOSITORY})",
    )
    p.add_argument(
        "--verified-by-fetch-release",
        action="store_true",
        help="scripts/compat/fetch-release.sh verified the release's files (SHA256SUMS, Sigstore bundle, layout); "
        "required with --release",
    )
    args = parser.parse_args(argv)
    if (
        args.command == "binaries"
        and not args.release
        and (args.archive or args.sums or args.target or args.verified_by_fetch_release)
    ):
        parser.error(
            "--archive, --sums, --target and --verified-by-fetch-release describe a release: "
            "give --release TAG with them"
        )
    try:
        if args.command == "plan":
            for fault in build_plan(load(args.profile)):
                print(fault.id, fault.at_s, fault.kind, fault.hold_s)
        elif args.command == "field":
            value = load(args.profile)
            for part in args.key.split("."):
                value = value[part]
            print(json.dumps(value) if isinstance(value, (dict, list)) else value)
        elif args.command == "step":
            print(clock_step_for(load(args.profile), args.occurrence))
        elif args.command == "event":
            fields = {}
            for item in args.fields:
                key, sep, text = item.partition("=")
                if not sep:
                    parser.error(f"event field '{item}' is not key=value")
                fields[key] = _value(text)
            record_event(args.run_dir, args.kind, fields)
        elif args.command == "sampler":
            return sampler(args.run_dir, args.workdir, args.interval)
        elif args.command == "abort-check":
            return abort_check(load(args.profile), args.run_dir)
        elif args.command == "leaders":
            try:
                for row in leaders(args.log_dir):
                    print(json.dumps(row, sort_keys=True))
            except (OSError, ValueError) as error:
                print(f"cluster_soak: cannot collect leaderships: {error}", file=sys.stderr)
                return 2
        elif args.command == "shim-source":
            sys.stdout.write(soak_lab.extract_skew_shim_source())
        elif args.command == "binaries":
            record = binaries_record(
                vtop_node=args.vtop_node,
                vtopctl=args.vtopctl,
                feature_level=args.feature_level,
                feature_level_source=args.feature_level_source,
                release=args.release,
                target=args.target,
                archive=args.archive,
                sums=args.sums,
                repository=args.repository,
                verified_by_fetch_release=args.verified_by_fetch_release,
            )
            args.out.write_text(json.dumps(record, indent=2, sort_keys=True) + "\n")
    except ReleaseError as error:
        print(f"cluster_soak: {error}", file=sys.stderr)
        return 2
    except ProfileError as error:
        print(f"cluster_soak: {error}", file=sys.stderr)
        return 2
    except KeyError as error:
        print(f"cluster_soak: no such profile key {error}", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
