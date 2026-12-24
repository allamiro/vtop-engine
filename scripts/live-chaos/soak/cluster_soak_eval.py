#!/usr/bin/env python3
"""The cluster-plane soak's pass/fail evaluator (#727, criterion A3 of #714).

It reads what `cluster-soak.sh` recorded and decides, criterion by criterion,
whether the run shows what A3 asks for: seven days of three metadata and
three data nodes under continuous produce with a fault every hour, and

  * no acknowledged record lost: the operation history (#728) holds every
    acknowledged record once, at its offset, and nothing nobody wrote;
  * one leader per epoch: no fencing epoch was ever led by two data nodes,
    and no Raft term by two metadata nodes;
  * bounded memory and disk: no growth trend in any node's memory or open
    files, nor in any node's directory; a data node's stays under the ceiling
    its retention settings give and has levelled off by the end, a metadata
    node's under the one its log and snapshots give;
  * the range's fencing epoch moves with the faults, not by itself;
  * `vtopctl segment verify` clean on every replica at the end;
  * the cluster ran at the feature level the fixes for the first run's faults
    need, or it did not exercise them.

It is built on the engine soak's evaluator (benchmarks/soak/soak_eval.py,
#726): the same criterion record, trend fit (memory and open files compared
across a node's processes, the data directory fitted across the run),
coverage rule, fault-plan check and report, so the two soaks judge the same
way. A criterion with nothing, or too little, to judge is NO RESULT, never a
pass. A run is PASS when every criterion passed, FAIL when any found a fault,
and otherwise NO RESULT. A run the driver stopped early is never a pass, and the
verdict's first line says so.

Inputs, in the run directory: profile.json, events.jsonl, samples.jsonl,
leaders.jsonl, finals.json, history-check.json (check_history.py's
summary over history/) and, when the driver stopped the run early,
aborted.json. Exit status: 0 PASS, 1 FAIL, 2 NO RESULT, an input that could
not be read included.
"""

from __future__ import annotations

import argparse
import json
import math
import statistics
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

import cluster_soak  # noqa: E402  (puts benchmarks/soak on the path)
import soak_eval  # noqa: E402
import soak_profile  # noqa: E402
from soak_eval import Criterion, InputError, _coverage, _duration, _fit, _fmt, read_jsonl, sha256_of  # noqa: E402

EVALUATOR_VERSION = 7

PASS, FAIL, NO_RESULT = "PASS", "FAIL", "NO RESULT"
EXIT_STATUS = {PASS: 0, FAIL: 1, NO_RESULT: 2}


class NoResult(Criterion):
    """A criterion that nothing, or too little, was recorded for: no pass, and
    no evidence of a fault either."""


def outcome(criterion: Criterion) -> str:
    if criterion.passed:
        return PASS
    return NO_RESULT if isinstance(criterion, NoResult) else FAIL


def decided(judged: bool, *args) -> Criterion:
    """A criterion that could be judged, or one that could not."""
    return Criterion(*args) if judged else NoResult(*args)


def _nodes(samples: list[dict], kind: str | None = None) -> list[str]:
    names: set[str] = set()
    for sample in samples:
        for name, node in (sample.get("nodes") or {}).items():
            if kind is None or node.get("kind") == kind:
                names.add(name)
    return sorted(names)


def abort_record(events: list[dict], saved) -> dict | None:
    """What says the driver stopped the run early: aborted.json, or the
    `soak_aborted` event when that file is missing or says nothing. Either one
    is an abort, and so is a file that cannot be read, or a `run_end` that
    says the run was aborted when neither could be written: the run's
    directory must not pass because its record of the abort was damaged."""
    if isinstance(saved, dict) and saved.get("reason"):
        return saved
    recorded = [e for e in events if e.get("kind") == "soak_aborted"]
    if recorded:
        return {k: v for k, v in recorded[-1].items() if k != "kind"}
    if saved is not None:
        return {"rule": None, "node": None, "reason": "aborted.json is there but does not say why"}
    ends = [e for e in events if e.get("kind") == "run_end" and e.get("aborted")]
    if ends:
        return {"rule": None, "node": None, "reason": f"{ends[-1]['aborted']} (no other record of it was written)"}
    return None


def abort_text(aborted: dict) -> str:
    at = aborted.get("elapsed_s")
    when = f" at {at:.0f} s" if isinstance(at, (int, float)) else ""
    return f"SOAK ABORTED EARLY{when}: {aborted.get('reason')}"


def check_ran_to_completion(aborted: dict | None) -> Criterion:
    """A run that was stopped is no result. What made it stop, when that was the
    cluster, fails the criterion it belongs to."""
    return decided(
        aborted is None,
        "ran_to_completion",
        "the driver did not have to stop the run early",
        aborted is None,
        abort_text(aborted) if aborted else "not aborted",
        "no abort: no node down, out of its replica set or restarting past the profile's limits, no run of failed recoveries, "
        "and the producer acknowledged",
    )


def check_samples(profile: dict, samples: list[dict]) -> Criterion:
    """Every node sampled throughout: a record that found the node up and
    measured it counts, one each `sample_interval_s`."""
    criteria = profile["criteria"]
    duration = float(profile["duration_s"])
    wanted = criteria["min_samples_fraction"] * duration / profile["sample_interval_s"]
    nodes = _nodes(samples)
    said, ok = [], bool(nodes)
    for name in nodes:
        times = [
            s["elapsed_s"]
            for s in samples
            if (s.get("nodes") or {}).get(name, {}).get("up") and s["nodes"][name].get("rss_bytes") is not None
        ]
        good, text = _coverage(times, wanted, criteria["max_sample_gap_s"], duration)
        ok = ok and good
        if not good:
            said.append(f"{name}: {text}")
        # Its /metrics too, on its own: the leadership checks read them, and a
        # node measured but never scraped would leave them nothing to judge
        # (review of #881).
        scraped = [
            s["elapsed_s"] for s in samples if (s.get("nodes") or {}).get(name, {}).get("metrics")
        ]
        good, text = _coverage(scraped, wanted, criteria["max_sample_gap_s"], duration)
        ok = ok and good
        if not good:
            said.append(f"{name} /metrics: {text}")
    return decided(
        ok and len(nodes) == 6,
        "samples",
        "every node was sampled throughout",
        ok and len(nodes) == 6,
        f"{len(nodes)} nodes sampled" + (f"; short: {'; '.join(said)}" if said else ""),
        f"six nodes, each measured and scraped at least {criteria['min_samples_fraction']:.0%} of its interval's worth "
        f"over {duration:.0f} s, no gap over {criteria['max_sample_gap_s']} s",
    )


def check_unplanned_exits(events: list[dict]) -> Criterion:
    bad = [e for e in events if e.get("kind") == "node_exit" and not e.get("planned")]
    return Criterion(
        "no_unplanned_exit",
        "no node exits except when a fault stops it",
        not bad,
        f"{len(bad)} unplanned exit(s)",
        "0",
        "; ".join(
            f"{e.get('node')} at {e['elapsed_s']:.0f} s" + (", killed for memory" if e.get("oom") else "")
            for e in bad[:5]
        ),
    )


def check_memory_kills(samples: list[dict], events: list[dict]) -> Criterion:
    """The host's kernel killed nothing for memory. A node it killed is a fault
    of the cluster; anything else (the producer, a reader, the harness) means
    the host was too small, and the run says nothing. Counted from the samples,
    so a node killed during a fault, when no exit is unplanned, counts too."""
    counts = [s["oom_kills"] for s in samples if isinstance(s.get("oom_kills"), int)]
    nodes = [e for e in events if e.get("kind") == "node_exit" and e.get("oom")]
    killed = max(counts) - min(counts) if counts else 0
    return decided(
        bool(nodes) or (bool(counts) and not killed),
        "no_memory_kill",
        "the kernel killed no process for memory",
        bool(counts) and not killed and not nodes,
        (f"{max(killed, len(nodes))} killed" if counts or nodes else "not recorded")
        + (f", nodes among them: {len(nodes)}" if killed or nodes else ""),
        "0",
        "; ".join(f"{e.get('node')} at {e['elapsed_s']:.0f} s" for e in nodes[:5])
        or ("no node's exit was seen with it; kernel-oom.txt names the process, if the kernel's log could be read" if killed else ""),
    )


def check_replicas_return(profile: dict, samples: list[dict], events: list[dict]) -> Criterion:
    """Every node back in its replica set within the recovery timeout after
    each fault, and in it when the run ended. Recovery itself asks for less:
    the processes up and the producer acknowledging, which two replicas of
    three are enough for."""
    limit = profile["recovery_timeout_s"]
    last = samples[-1]["elapsed_s"] if samples else 0.0
    late, slowest = [], 0.0
    for stretch in cluster_soak.out_stretches(events, samples):
        node, since, back = stretch["node"], stretch["counted_s"], stretch["to_s"]
        since = stretch["from_s"] if since is None else since
        lasted = max((last if back is None else back) - since, 0.0)
        slowest = max(slowest, lasted)
        if back is None and stretch["from_s"] < last:
            # The very last sample alone may have met a node being stopped.
            late.append(f"{node} out from {since:.0f} s to the end: {stretch['why']}")
        elif lasted > limit:
            late.append(f"{node} out for {lasted:.0f} s from {since:.0f} s")
    return decided(
        bool(samples),
        "replicas_return",
        "every replica came back into the set after each fault, and was in it at the end",
        bool(samples) and not late,
        f"{len(late)} time(s) a node was out too long or at the end; the longest out {slowest:.0f} s after its fault"
        if samples
        else "no samples",
        f"back within {limit} s of the fault's end, and in the set at the last samples",
        "; ".join(late[:5]),
    )


def check_history(history: dict | None) -> Criterion:
    expected = "the history check valid: no acknowledged record lost, duplicated or reordered, no phantom"
    title = "no acknowledged record was lost (the operation history, #728)"
    if not history:
        return NoResult("history", title, False, "no history check was recorded", expected)
    violations = history.get("violations") or {}
    observed = (
        f"{history.get('acknowledged_records', 0)} acknowledged records over {history.get('reads', 0)} reads; "
        f"batches {history.get('batches', {})}; "
        + (", ".join(f"{kind} {v['count']}" for kind, v in violations.items()) or "no violation")
    )
    first = [f"{kind}: {v['first'][0]}" for kind, v in violations.items() if v.get("first")]
    passed = bool(history.get("valid")) and history.get("acknowledged_records", 0) > 0
    return Criterion("history", title, passed, observed, expected, "; ".join(first[:5]))


def check_progress(
    profile: dict, events: list[dict], history: dict | None, aborted: dict | None = None
) -> Criterion:
    """The load kept going: enough records acknowledged for the time it ran, and
    the run not stopped because nothing was acknowledged any more."""
    stalled = (aborted or {}).get("rule") == "no_acknowledgement"
    stops = [e["elapsed_s"] for e in events if e.get("kind") == "producer_stopped"]
    starts = [e["elapsed_s"] for e in events if e.get("kind") == "load_start"]
    ran = (min(stops) if stops else float(profile["duration_s"])) - (min(starts) if starts else 0.0)
    acked = (history or {}).get("acknowledged_records", 0)
    wanted = profile["criteria"]["min_acked_fraction"] * profile["rate_records_per_s"] * max(ran, 0.0)
    return decided(
        history is not None or stalled,
        "progress",
        "the producer kept acknowledging through the run",
        acked > 0 and acked >= wanted and not stalled,
        f"{acked} records acknowledged over {ran:.0f} s",
        f"at least {wanted:.0f} ({profile['criteria']['min_acked_fraction']:.0%} of "
        f"{profile['rate_records_per_s']}/s)",
        str(aborted.get("reason")) if stalled else "",
    )


def check_reads(profile: dict, events: list[dict], cut: bool = False) -> Criterion:
    duration = float(profile["duration_s"])
    times = [e["elapsed_s"] for e in events if e.get("kind") == "read" and e.get("ok")]
    wanted = 0.5 * duration / profile["read_interval_s"]
    good, text = _coverage(times, wanted, profile["criteria"]["max_read_gap_s"], duration)
    final = [e for e in events if e.get("kind") == "final_read"]
    final_ok = bool(final) and bool(final[-1].get("ok"))
    return decided(
        not cut,
        "reads",
        "the range was read throughout, and once more after the load stopped",
        good and final_ok,
        f"successful reads {text}; final read {'ok' if final_ok else 'missing or failed'}",
        f"at least half of one every {profile['read_interval_s']} s, no gap over "
        f"{profile['criteria']['max_read_gap_s']} s, and a final read",
    )


def check_read_integrity(events: list[dict]) -> Criterion:
    """No read was stopped by what the leader served: verify gives up before
    it records such a read, so the history cannot judge it, and one bad read
    among good ones is still a broken promise."""
    bad = [e for e in events if e.get("kind") == "read" and e.get("integrity")]
    return Criterion(
        "read_integrity",
        "no read found the leader serving what the log forbids",
        not bad,
        f"{len(bad)} read(s) stopped on a served record at or above the committed high watermark, "
        "offsets going backwards or the watermark going back",
        "0",
        "; ".join(f"at {e['elapsed_s']:.0f} s from {e.get('node')}: {str(e.get('detail', ''))[-160:]}" for e in bad[:3]),
    )


def check_range_leaders(samples: list[dict], leaders: list[dict]) -> Criterion:
    """No fencing epoch led by two data nodes: from every `role=leader` the
    nodes logged, and from every sample in which a node said it leads."""
    by_epoch: dict[int, set[str]] = {}
    for row in leaders:
        by_epoch.setdefault(int(row["epoch"]), set()).add(row["node"])
    sampled = 0
    for sample in samples:
        for name, node in (sample.get("nodes") or {}).items():
            metrics = node.get("metrics") or {}
            if node.get("kind") == "data" and metrics.get("vtop_broker_candidate_leading") == 1:
                epoch = metrics.get("vtop_broker_held_fencing_epoch")
                if epoch is not None:
                    sampled += 1
                    by_epoch.setdefault(int(epoch), set()).add(name)
    shared = {epoch: sorted(nodes) for epoch, nodes in sorted(by_epoch.items()) if len(nodes) > 1}
    return decided(
        bool(by_epoch),
        "one_range_leader_per_epoch",
        "one data node led each fencing epoch",
        bool(by_epoch) and not shared,
        f"{len(by_epoch)} epochs led ({len(leaders)} logged leaderships, {sampled} leading samples); "
        f"{len(shared)} epoch(s) led by more than one node",
        "every epoch led by exactly one node, and at least one leadership observed",
        "; ".join(f"epoch {e}: {', '.join(n)}" for e, n in list(shared.items())[:5]),
    )


def check_meta_leaders(samples: list[dict]) -> Criterion:
    by_term: dict[int, set[str]] = {}
    for sample in samples:
        for name, node in (sample.get("nodes") or {}).items():
            metrics = node.get("metrics") or {}
            if node.get("kind") == "meta" and metrics.get("raft_leader"):
                term = metrics.get("vtop_meta_raft_term")
                if term is not None:
                    by_term.setdefault(int(term), set()).add(name)
    shared = {term: sorted(nodes) for term, nodes in sorted(by_term.items()) if len(nodes) > 1}
    return decided(
        bool(by_term),
        "one_meta_leader_per_term",
        "one metadata node led each Raft term",
        bool(by_term) and not shared,
        f"{len(by_term)} terms with a sampled leader; {len(shared)} with more than one",
        "every term led by at most one node, and at least one leader sampled",
        "; ".join(f"term {t}: {', '.join(n)}" for t, n in list(shared.items())[:5]),
    )


def series_points(samples: list[dict], name: str, series: str) -> list[tuple[float, float, int]]:
    """(elapsed_s, value, lifetime) for one node's series, while it was up."""
    points = []
    for sample in samples:
        node = (sample.get("nodes") or {}).get(name)
        if not node or not node.get("up"):
            continue
        value = node.get(series)
        if isinstance(value, (int, float)):
            points.append((float(sample["elapsed_s"]), float(value), int(node.get("lifetime", 0))))
    return points


def _trend_text(name: str, trend, unit: str, min_lifetimes: int) -> str:
    """One node's fit, saying what was fitted (soak_eval.Trend.basis)."""
    pct = "unbounded" if math.isinf(trend.growth_pct) else f"{trend.growth_pct:+.1f}%"
    growth, level = _fmt(trend.growth, unit), _fmt(trend.level, unit)
    if trend.basis == "lifetimes":
        return (
            f"{name} {growth} ({pct}) from a median peak of {level}, "
            f"{trend.lifetimes_compared} of {trend.lifetimes_seen} processes compared"
        )
    if trend.basis == "process":
        return (
            f"{name} {growth} over {_duration(trend.window_s)}, its longest process ({pct}), from {level}, "
            f"within each process ({trend.lifetimes_compared} comparable, {min_lifetimes} needed to compare)"
        )
    return f"{name} {growth} ({pct}) from {level}, across the run"


def check_trends(profile: dict, samples: list[dict]) -> list[Criterion]:
    """No growth trend over the last `trend_window_fraction` of the run, per
    series and node, judged the way the engine soak judges it (soak_eval._fit):
    growth fails when it is over both the absolute and the relative limit.

    Memory and open files (`scope: lifetime`) are compared across a node's
    processes by their peaks, or, with fewer than `trend_min_lifetimes`
    comparable processes, fitted inside each process and projected over the
    longest one only. Fitting inside a process and projecting over the whole
    window read the first 72 hour engine soak's warm-up ramps as 4.9 GiB of
    growth while its peaks were flat (#973); a node restarted by a fault starts
    the same ramp. The data directory (`scope: run`) outlives a process and is
    fitted across the window, restarts included."""
    criteria = profile["criteria"]
    duration = float(profile["duration_s"])
    fraction = criteria["trend_window_fraction"]
    window = (duration * (1 - fraction), duration)
    min_lifetimes = soak_profile.trend_min_lifetimes(profile)
    out = []
    for series, meta in cluster_soak.TREND_SERIES.items():
        limits = criteria["trend"][series]
        nodes = [n for kind in meta["nodes"] for n in _nodes(samples, kind)]
        said, failed, unmeasured = [], [], []
        for name in nodes:
            points = series_points(samples, name, meta.get("sampled", series))
            trend = _fit(profile, points, window, meta["scope"])
            if trend is None:
                # What was missing, as the engine soak's check_trends says it:
                # a series fitted inside a process needs its pairs there.
                where = "inside one process" if meta["scope"] == "lifetime" else "across the window"
                unmeasured.append(
                    f"{name}: too few points to fit a trend (needs at least "
                    f"{criteria['trend_min_pairs']} pairs of buckets {where})"
                )
                continue
            grew = trend.growth > limits["min_abs_growth"] and trend.growth_pct > limits["max_growth_pct"]
            text = _trend_text(name, trend, meta["unit"], min_lifetimes)
            said.append(text)
            if grew:
                failed.append(text)
        how = (
            f"per node, its processes' peaks compared (at least {min_lifetimes} comparable), "
            "else within each process, projected over the longest"
            if meta["scope"] == "lifetime"
            else "per node, fitted across the run, restarts included"
        )
        out.append(
            decided(
                bool(failed) or (bool(nodes) and not unmeasured),
                f"trend_{series}",
                f"no node's {meta['label']} shows a growth trend",
                bool(nodes) and not failed and not unmeasured,
                "; ".join(said) or "no node measured",
                f"growth over the last {fraction:.0%} of the run at most {limits['max_growth_pct']}% "
                f"or {_fmt(limits['min_abs_growth'], meta['unit'])}, {how}",
                "; ".join([*failed, *unmeasured][:6]),
            )
        )
    return out


def check_ceilings(profile: dict, samples: list[dict], soaked: dict | None = None) -> list[Criterion]:
    criteria = profile["criteria"]
    ceiling = cluster_soak.data_dir_ceiling(profile, cluster_soak.counts_sidecars(soaked, samples))
    out = []
    for series, sampled, limit, kind, title in (
        ("data_dir_bytes", "data_dir_bytes", ceiling, "data", "every data directory stayed under its ceiling"),
        ("meta_dir_bytes", "data_dir_bytes", cluster_soak.META_DIR_CEILING, "meta",
         "every metadata directory stayed under its ceiling"),
        ("rss_bytes", "rss_bytes", criteria["max_rss_bytes"], None, "every node's memory stayed under its ceiling"),
    ):
        peaks = {}
        for name in _nodes(samples, kind):
            values = [v for _, v, _ in series_points(samples, name, sampled)]
            if values:
                peaks[name] = max(values)
        over = {name: peak for name, peak in peaks.items() if peak > limit}
        out.append(
            decided(
                bool(peaks),
                f"ceiling_{series}",
                title,
                bool(peaks) and not over,
                "; ".join(f"{name} peak {_fmt(peak, 'bytes')}" for name, peak in sorted(peaks.items()))
                or "nothing measured",
                f"at most {_fmt(limit, 'bytes')}",
            )
        )
    return out


# The end of the run a data directory must have levelled off in.
LEVEL_FRACTION = 0.25


def check_data_dir_levels(profile: dict, samples: list[dict]) -> Criterion:
    """No data directory is still growing at the end of the run.

    A ceiling says nothing about a directory on its way to it, and the trend
    allows 16 MiB over most of the run. This compares the median size in the
    two halves of the last LEVEL_FRACTION. A directory under retention rises
    and falls by one segment and its sidecar, so that is what the median may
    move by. A run too short to fill the producer's retry window is still
    filling it in every retained segment, at a known rate, which is allowed
    on top; a run that filled it is allowed nothing."""
    duration = float(profile["duration_s"])
    start = duration * (1 - LEVEL_FRACTION)
    middle = (start + duration) / 2
    window = cluster_soak.producer_window_bytes
    filling = cluster_soak.retained_segments(profile) * (window(profile, duration) - window(profile, middle))
    limit = profile["max_segment_bytes"] + window(profile, duration) + filling
    said, failed, unmeasured = [], [], []
    nodes = _nodes(samples, "data")
    for name in nodes:
        points = [(t, v) for t, v, _ in series_points(samples, name, "data_dir_bytes") if t >= start]
        before = [v for t, v in points if t < middle]
        after = [v for t, v in points if t >= middle]
        if not before or not after:
            unmeasured.append(f"{name}: not measured in both halves of the last {_duration(duration - start)}")
            continue
        grew = statistics.median(after) - statistics.median(before)
        sign = "+" if grew >= 0 else "-"
        text = f"{name} {sign}{_fmt(abs(grew), 'bytes')} to {_fmt(statistics.median(after), 'bytes')}"
        said.append(text)
        if grew > limit:
            failed.append(text)
    return decided(
        bool(failed) or (bool(nodes) and not unmeasured),
        "level_data_dir_bytes",
        "every data directory had levelled off by the end",
        bool(nodes) and not failed and not unmeasured,
        "; ".join(said) or "nothing measured",
        f"the median of the last {_duration(duration - middle)} at most {_fmt(limit, 'bytes')} over the "
        f"{_duration(middle - start)} before",
        "; ".join([*failed, *unmeasured]),
    )


def check_meta_dir_samples(profile: dict, samples: list[dict]) -> Criterion:
    """Every metadata directory measured throughout. `samples` asks for each
    node's memory and /metrics only, and a size nobody recorded would leave the
    trend and the ceiling with part of the run, or with nothing."""
    criteria, duration = profile["criteria"], float(profile["duration_s"])
    wanted = criteria["min_samples_fraction"] * duration / profile["sample_interval_s"]
    nodes, short = _nodes(samples, "meta"), []
    for name in nodes:
        times = [t for t, _, _ in series_points(samples, name, "data_dir_bytes")]
        good, text = _coverage(times, wanted, criteria["max_sample_gap_s"], duration)
        if not good:
            short.append(f"{name}: {text}")
    ok = len(nodes) == 3 and not short
    return decided(
        ok,
        "meta_dir_samples",
        "every metadata directory was measured throughout",
        ok,
        f"{len(nodes)} measured" + (f"; short: {'; '.join(short)}" if short else ""),
        f"three, each at least {criteria['min_samples_fraction']:.0%} of its interval's worth, "
        f"no gap over {criteria['max_sample_gap_s']} s",
    )


def held_epochs(samples: list[dict]) -> list[tuple[float, float]]:
    """(elapsed_s, the newest fencing epoch any data node held), where one said."""
    found = []
    for sample in samples:
        held = [
            (node.get("metrics") or {}).get("vtop_broker_held_fencing_epoch")
            for node in (sample.get("nodes") or {}).values()
            if node.get("kind") == "data"
        ]
        held = [epoch for epoch in held if epoch is not None]
        if held:
            found.append((float(sample["elapsed_s"]), max(held)))
    return found


def check_epoch_churn(profile: dict, samples: list[dict], events: list[dict]) -> Criterion:
    """The range's epoch moves when a fault makes it, and not by itself.

    Each takeover, and each try at one, takes a fencing epoch. What is judged is
    the growth from each fault to the next, not the week's average alone: a loop
    that starts after the last faults, or lasts an hour, is as much a fault as
    the first run's, which never ended (#727)."""
    criteria, duration = profile["criteria"], float(profile["duration_s"])
    limit = criteria["max_epochs_per_fault"]
    held = held_epochs(samples)
    faults = [e for e in events if e.get("kind") == "fault_start"]
    title = "the range's fencing epoch grew with the faults only"
    expected = f"at most {limit} epochs from each fault to the next, and before the first"
    if not held:
        return NoResult("epoch_churn", title, False, "no data node said which epoch it held", expected)
    edges = [(-math.inf, "before the first fault")]
    edges += [(e["elapsed_s"], f"after fault #{e.get('id')} {e.get('fault')}") for e in faults]
    grown, newest, position = [], held[0][1], 0
    for (_, name), (until, _) in zip(edges, [*edges[1:], (math.inf, "")]):
        before = newest
        while position < len(held) and held[position][0] < until:
            newest = max(newest, held[position][1])
            position += 1
        grown.append((newest - before, name))
    over = [(epochs, name) for epochs, name in grown if epochs > limit]
    wanted = criteria["min_samples_fraction"] * duration / profile["sample_interval_s"]
    good, coverage = _coverage([t for t, _ in held], wanted, criteria["max_sample_gap_s"], duration)
    judged = bool(over) or (good and bool(faults))
    most, where = max(grown, key=lambda entry: entry[0])
    total = newest - held[0][1]
    return decided(
        judged,
        "epoch_churn",
        title,
        judged and not over,
        f"{total:.0f} epochs over {len(faults)} faults"
        + (f" ({total / len(faults):.1f} a fault)" if faults else "")
        + f", the most {most:.0f}, {where}"
        + ("" if good else f"; the epoch was sampled {coverage}"),
        expected,
        "; ".join(f"{epochs:.0f} {name}" for epochs, name in over[:5])
        + (f"; and {len(over) - 5} more" if len(over) > 5 else ""),
    )


def check_feature_level(samples: list[dict], events: list[dict], soaked: dict | None = None) -> Criterion:
    """The cluster ran at the level the fix for the metadata growth needs, by its
    own word at the start and at the end. A run below it passes the rest without
    having tried that fix (#727)."""
    needed = cluster_soak.FOLDING_FEATURE_LEVEL
    said = {e.get("when"): e.get("level") for e in events if e.get("kind") == "feature_level"}
    levels = [level for level in said.values() if isinstance(level, int)]
    raised_to = (soaked or {}).get("feature_level")
    # A run archived before the level was asked for: what it was raised to.
    if not said and isinstance(raised_to, int) and raised_to < needed:
        levels = [raised_to]
    low = bool(levels) and min(levels) < needed
    known = isinstance(said.get("start"), int) and isinstance(said.get("end"), int)
    text = ", ".join(f"{when} {'not known' if level is None else level}" for when, level in said.items())
    if not said:
        text = f"not recorded (binaries.json: raised to {raised_to})"
    newest = max((epoch for _, epoch in held_epochs(samples)), default=0.0)
    kept = cluster_soak.RETAINED_TRANSITION_EPOCHS
    folded = f"past {kept}, so old epochs were folded" if newest > kept else f"folding begins past {kept}"
    return decided(
        low or known,
        "feature_level",
        "the cluster ran at the feature level of the metadata growth fix",
        known and not low,
        f"{text}; newest epoch {newest:.0f} ({folded})",
        f"level {needed} or higher at the start and at the end",
        f"did not exercise the fix: metadata folds old epochs from level {needed}" if low else "",
    )


def check_segments(finals: dict) -> Criterion:
    replicas = (finals or {}).get("replicas") or {}
    problems, unverified = [], []
    for name in ("data-1", "data-2", "data-3"):
        replica = replicas.get(name)
        if replica is None:
            unverified.append(f"{name}: not verified")
        elif replica.get("failed"):
            problems.append(f"{name}: {', '.join(replica['failed'][:3])}")
        elif not replica.get("segments"):
            unverified.append(f"{name}: no segment to verify")
    return decided(
        bool(problems) or not unverified,
        "segment_verify",
        "vtopctl segment verify is clean on every replica",
        not problems and not unverified,
        "; ".join(
            f"{name} {r.get('segments', 0)} segments, {len(r.get('failed') or [])} failed"
            for name, r in sorted(replicas.items())
        )
        or "no replica verified",
        "every segment of all three replicas verifies",
        "; ".join([*problems, *unverified]),
    )


def _no_result(criterion: Criterion) -> Criterion:
    return NoResult(**vars(criterion))


def check_run_completed(profile: dict, samples: list[dict], events: list[dict]) -> Criterion:
    completed = soak_eval.check_run_completed(profile, samples, events)
    return completed if completed.passed else _no_result(completed)


def check_faults(profile: dict, events: list[dict], cut: bool) -> list[Criterion]:
    """The engine soak's check. In a run that was cut short the faults that never
    came say nothing; one that did not land, or that the cluster did not recover
    from in the time it had, still does."""
    executed, recovery = soak_eval.check_faults(profile, events)
    executed.title = executed.title.replace("the engine recovered", "the cluster recovered")
    broken = [
        e
        for e in events
        if (e.get("kind") == "fault_end" or (e.get("kind") == "recovered" and not e.get("aborted"))) and not e.get("ok")
    ]
    if cut and not executed.passed and not broken:
        executed = _no_result(executed)
    if not any(e.get("kind") == "recovered" for e in events):
        recovery = _no_result(recovery)
    return [executed, recovery]


def evaluate(
    profile: dict,
    samples: list[dict],
    events: list[dict],
    leaders: list[dict],
    finals: dict,
    history: dict | None,
    aborted: dict | None = None,
    soaked: dict | None = None,
) -> dict:
    samples = sorted(samples, key=lambda s: s["elapsed_s"])
    events = sorted(events, key=lambda e: e["elapsed_s"])
    completed = check_run_completed(profile, samples, events)
    cut = aborted is not None or not completed.passed
    criteria: list[Criterion] = [
        completed,
        check_ran_to_completion(aborted),
        check_feature_level(samples, events, soaked),
        check_samples(profile, samples),
        *check_faults(profile, events, cut),
        check_unplanned_exits(events),
        check_memory_kills(samples, events),
        check_replicas_return(profile, samples, events),
        check_history(history),
        check_progress(profile, events, history, aborted),
        check_reads(profile, events, cut),
        check_read_integrity(events),
        check_range_leaders(samples, leaders),
        check_meta_leaders(samples),
        check_epoch_churn(profile, samples, events),
        check_meta_dir_samples(profile, samples),
        *check_trends(profile, samples),
        *check_ceilings(profile, samples, soaked),
        check_data_dir_levels(profile, samples),
        check_segments(finals),
    ]
    # A fault that was found stands however short the run was; without one, a run
    # that left any criterion open is no result.
    outcomes = [outcome(c) for c in criteria]
    result = next((bad for bad in (FAIL, NO_RESULT) if bad in outcomes), PASS)
    return {
        "evaluator_version": EVALUATOR_VERSION,
        "profile": profile["name"],
        "aborted": aborted,
        "result": result,
        "passed": result == PASS,
        "criteria": [{**c.as_dict(), "result": said} for c, said in zip(criteria, outcomes)],
    }


def render(verdict: dict) -> str:
    lines = [f"cluster soak verdict ({verdict['profile']}): {verdict['result']}"]
    for c in verdict["criteria"]:
        lines += [f"  {c['result']:<9}  {c['title']}", f"             observed: {c['observed']}"]
        if not c["passed"]:
            lines.append(f"             expected: {c['expected']}")
            if c["detail"]:
                lines.append(f"             detail:   {c['detail']}")
    return "\n".join(lines)


def _json(path: Path, default):
    if not path.exists():
        return default
    try:
        return json.loads(path.read_text())
    except (OSError, json.JSONDecodeError) as error:
        raise InputError(f"cannot read {path}: {error}") from None


def _summary(path: Path):
    """A summary written after the run. One cut short, because what wrote it was
    killed, leaves its own criterion open, not the whole verdict."""
    try:
        return _json(path, None)
    except InputError as error:
        print(f"cluster_soak_eval: {error}", file=sys.stderr)
        return None


def evaluate_run_dir(profile: dict, run_dir: Path) -> dict:
    paths = {name: run_dir / name for name in (
        "samples.jsonl", "events.jsonl", "leaders.jsonl", "finals.json", "history-check.json"
    )}
    samples = read_jsonl(paths["samples.jsonl"])
    events = read_jsonl(paths["events.jsonl"])
    leaders = read_jsonl(paths["leaders.jsonl"]) if paths["leaders.jsonl"].exists() else []
    for index, row in enumerate(samples):
        if not isinstance(row.get("elapsed_s"), (int, float)):
            raise InputError(f"{paths['samples.jsonl']} record {index + 1} has no numeric elapsed_s")
    for index, row in enumerate(events):
        if not isinstance(row.get("elapsed_s"), (int, float)) or not isinstance(row.get("kind"), str):
            raise InputError(f"{paths['events.jsonl']} record {index + 1} lacks elapsed_s or kind")
    abort_file = run_dir / "aborted.json"
    saved = None
    if abort_file.exists():
        try:
            saved = _json(abort_file, None) or {}
        except InputError:
            saved = {}
    # What was soaked (cluster_soak.py binaries): a release's tag and archive
    # digest, or a build. The verdict names it, and the data directory's
    # ceiling depends on it.
    soaked = run_dir / "binaries.json"
    record = _json(soaked, None)
    verdict = evaluate(
        profile,
        samples,
        events,
        leaders,
        _summary(paths["finals.json"]) or {},
        _summary(paths["history-check.json"]),
        abort_record(events, saved),
        record,
    )
    verdict["inputs"] = {name: sha256_of(path) for name, path in paths.items()}
    if abort_file.is_file():
        verdict["inputs"]["aborted.json"] = sha256_of(abort_file)
    verdict["soaked"] = record
    if soaked.exists():
        verdict["inputs"]["binaries.json"] = sha256_of(soaked)
    return verdict


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Decide whether a cluster soak run passed.")
    parser.add_argument("--profile", required=True, help="a profile name (7d, smoke) or a path to one")
    parser.add_argument("--run-dir", required=True, type=Path, help="the run directory the driver wrote")
    parser.add_argument("--out", type=Path, help="where to write verdict.json (default: <run-dir>/verdict.json)")
    args = parser.parse_args(argv)
    try:
        profile = cluster_soak.load(args.profile, judging=True)
        verdict = evaluate_run_dir(profile, args.run_dir)
    except (cluster_soak.ProfileError, cluster_soak.ReleaseError, InputError) as error:
        print(f"cluster_soak_eval: {error}", file=sys.stderr)
        if (args.run_dir / "aborted.json").exists():
            print("SOAK ABORTED EARLY (see aborted.json); its records could not be judged")
        print(f"cluster soak verdict: {NO_RESULT}: {error}")
        return EXIT_STATUS[NO_RESULT]
    out = args.out or args.run_dir / "verdict.json"
    out.write_text(json.dumps(verdict, indent=2) + "\n")
    if verdict["aborted"]:
        print(abort_text(verdict["aborted"]))
    print(render(verdict))
    return EXIT_STATUS[verdict["result"]]


if __name__ == "__main__":
    sys.exit(main())
