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
    need; that alone does not show the fixes at work.

It is built on the engine soak's evaluator (benchmarks/soak/soak_eval.py,
#726): the same criterion record, trend fit (memory and open files compared
across a node's processes, the data directory fitted across the run),
coverage rule, fault-plan check and report, so the two soaks judge the same
way. A criterion with nothing, or too little, to judge is NO RESULT, never a
pass. A run is PASS when every criterion passed, FAIL when any found a fault,
and otherwise NO RESULT. A run the driver stopped early is never a pass, and the
verdict's first line says so.

Inputs, in the run directory: profile.json, binaries.json, nodes.json,
events.jsonl, samples.jsonl, leaders.jsonl, finals.json, history-check.json (check_history.py's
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
from soak_eval import Criterion, InputError, _coverage, _duration, _fit, _fmt, sha256_of  # noqa: E402

EVALUATOR_VERSION = 9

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


def _throughout(profile: dict, times: list[float]) -> tuple[bool, str]:
    """Whether what was measured at `times` was measured throughout the run: as
    much of it as `samples` asks of a node, and no longer without it than a
    sample may be missing. One observation proves nothing about a week."""
    criteria, duration = profile["criteria"], float(profile["duration_s"])
    wanted = criteria["min_samples_fraction"] * duration / profile["sample_interval_s"]
    return _coverage(times, wanted, criteria["max_sample_gap_s"], duration)


# The part of the run a leader has to have been sampled in.
LED_FRACTION = 0.5


def _led_throughout(profile: dict, times: list[float]) -> tuple[bool, str]:
    """Whether a leader was seen throughout, `times` being the samples that show
    one. A run that may still pass has samples without one, after each fault
    and for as long as the fault is held and the cluster has to recover. The
    smoke runs so far had one in as few as 90% of their samples, so this asks
    for less than `samples` does. That every data node said whether it leads
    is judged by series_samples."""
    criteria, duration = profile["criteria"], float(profile["duration_s"])
    allowed = max(max(profile["fault_hold_s"].values()) + profile["recovery_timeout_s"], criteria["max_sample_gap_s"])
    return _coverage(times, LED_FRACTION * duration / profile["sample_interval_s"], allowed, duration)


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
            f"{e.get('node')} at {e['elapsed_s']:.0f} s" + (", within a minute of a kill for memory" if e.get("oom") else "")
            for e in bad[:5]
        ),
    )


def check_memory_kills(profile: dict, samples: list[dict], events: list[dict]) -> Criterion:
    """The host's kernel killed nothing for memory. A node it killed is a fault
    of the cluster; anything else (the producer, a reader, the harness) means
    the host was too small, and the run says nothing. Counted from the samples,
    so a node killed during a fault, when no exit is unplanned, counts too."""
    counted = [(s["elapsed_s"], s["oom_kills"]) for s in samples if isinstance(s.get("oom_kills"), int)]
    counts = [count for _, count in counted]
    nodes = [e for e in events if e.get("kind") == "node_exit" and e.get("oom")]
    killed = max(counts) - min(counts) if counts else 0
    known, coverage = _throughout(profile, [at for at, _ in counted])
    return decided(
        bool(nodes) or (known and not killed),
        "no_memory_kill",
        "the kernel killed no process for memory",
        known and not killed and not nodes,
        (f"{max(killed, len(nodes))} killed" if counts or nodes else "not recorded")
        + (f", nodes among them: {len(nodes)}" if killed or nodes else "")
        + ("" if known or not counts else f"; the count was sampled {coverage}"),
        "0, counted throughout",
        "; ".join(f"{e.get('node')} at {e['elapsed_s']:.0f} s" for e in nodes[:5])
        or ("no node's exit was seen with it; kernel-oom.txt names the process, if the kernel's log could be read" if killed else ""),
    )


def check_replicas_return(profile: dict, samples: list[dict], events: list[dict], cut: bool = False) -> Criterion:
    """Every node back in its replica set within the recovery timeout after
    each fault, and in it when the run ended. Recovery itself asks for less:
    the processes up and the producer acknowledging, which two replicas of
    three are enough for.

    A run that was cut short ended with no regard to its faults: a node that was
    out then, and not for too long yet, shows nothing."""
    limit = profile["recovery_timeout_s"]
    last = samples[-1]["elapsed_s"] if samples else 0.0
    late, open_, slowest = [], [], 0.0
    for stretch in cluster_soak.out_stretches(events, samples):
        node, since, back = stretch["node"], stretch["counted_s"], stretch["to_s"]
        since = stretch["from_s"] if since is None else since
        lasted = max((last if back is None else back) - since, 0.0)
        if cut and back is None and (stretch["counted_s"] is None or lasted <= limit):
            open_.append(node)
            continue
        slowest = max(slowest, lasted)
        if back is None and stretch["from_s"] < last:
            # The very last sample alone may have met a node being stopped.
            late.append(f"{node} out from {since:.0f} s to the end: {stretch['why']}")
        elif lasted > limit:
            late.append(f"{node} out for {lasted:.0f} s from {since:.0f} s")
    return decided(
        bool(late) or bool(samples) and not open_,
        "replicas_return",
        "every replica came back into the set after each fault, and was in it at the end",
        bool(samples) and not late and not open_,
        f"{len(late)} time(s) a node was out too long or at the end; the longest out {slowest:.0f} s after its fault"
        + (f"; the run was cut short while {', '.join(open_)} was still out" if open_ else "")
        if samples
        else "no samples",
        f"back within {limit} s of the fault's end, and in the set at the last samples",
        "; ".join(late[:5]),
    )


def acknowledged_count(samples: list[dict], events: list[dict]) -> tuple[int | None, bool]:
    """The most records the producer had counted as acknowledged, by the samples and
    by the driver once it had stopped; and whether that is its last word."""
    stops = [e for e in events if e.get("kind") == "producer_stopped" and isinstance(e.get("acked"), int)]
    counts = [s["acked"] for s in samples if isinstance(s.get("acked"), int)] + [e["acked"] for e in stops]
    return max(counts, default=None), any(e.get("exited") is not False for e in stops)


def check_history(profile: dict, samples: list[dict], events: list[dict], history: dict | None) -> Criterion:
    """The history checker's answer, about a history that is whole.

    The checker can only judge the records it was given. The producer writes a
    batch to the history before it counts it, so a history that holds over a
    batch less than was counted has lost a part, and so has one with fewer
    reads than succeeded. What the missing part explains is no fault of the
    cluster: a read finds records nobody seems to have written, or a record
    seems lost because the read that saw it is gone. Nor is a record that was
    acknowledged after the last read of a run that was cut short: no read
    looked for it. A read after the producer stopped looked for all of them,
    so what it did not find is lost. What the history itself proves, such as a wrong value in a read, is a fault
    whatever is missing. The checker counts what can be explained (`unproven`);
    without that count, from before it was kept, all of a kind can."""
    expected = "the history check valid: no acknowledged record lost, duplicated or reordered, no phantom; the history whole"
    title = "no acknowledged record was lost (the operation history, #728)"
    if not history:
        return NoResult("history", title, False, "no history check was recorded", expected)
    violations = history.get("violations") or {}
    acked, reads = history.get("acknowledged_records", 0), history.get("reads", 0)
    batch = profile["batch"]
    counted, final = acknowledged_count(samples, events)
    # A producer that failed or was killed between the two leaves one batch in
    # the history and not in its count.
    uncounted = 1 + sum(1 for e in events if e.get("kind") == "produce_session_end" and e.get("exit_code") != 0)
    succeeded = sum(1 for e in events if e.get("kind") == "read" and e.get("ok") is True)
    found = {kind: v["count"] for kind, v in violations.items()}
    unproven = history.get("unproven")
    if unproven is None:
        unproven = {**found, "lost": 0, "reclaimed": found.get("lost", 0)}
    stopped = min((e["elapsed_s"] for e in events if e.get("kind") == "producer_stopped"), default=None)
    read_at_the_end = stopped is not None and any(
        e.get("kind") == "read" and e.get("ok") is True and e["elapsed_s"] >= stopped for e in events
    )
    short, explained = [], set()
    if counted is None:
        short.append("what the producer counted as acknowledged was not recorded")
    elif acked < counted - batch:
        short.append(f"it holds {acked} acknowledged records, and the producer had counted {counted}")
        explained |= {kind for kind in ("duplicate", "phantom") if unproven.get(kind, 0) >= found.get(kind, 0)}
    elif final and acked > counted + batch * uncounted:
        short.append(f"it holds {acked} acknowledged records, and the producer had counted only {counted}")
    if reads < succeeded:
        short.append(f"it holds {reads} reads, and {succeeded} succeeded")
        explained.add("input")
        if unproven.get("lost", 0) + unproven.get("reclaimed", 0) >= found.get("lost", 0):
            explained.add("lost")
    elif found.get("lost") and not read_at_the_end and unproven.get("lost", 0) >= found["lost"]:
        short.append(f"no read came after the last {found['lost']} acknowledged records")
        explained.add("lost")
    observed = (
        f"{acked} acknowledged records over {reads} reads; "
        f"batches {history.get('batches', {})}; "
        + (", ".join(f"{kind} {v['count']}" for kind, v in violations.items()) or "no violation")
        + (f"; the history is not whole: {'; '.join(short)}" if short else "")
    )
    first = [f"{kind}: {v['first'][0]}" for kind, v in violations.items() if v.get("first")]
    return decided(
        bool(set(violations) - explained) or not short,
        "history",
        title,
        bool(history.get("valid")) and acked > 0 and not short,
        observed,
        expected,
        "; ".join(first[:5]),
    )


def check_progress(
    profile: dict, samples: list[dict], events: list[dict], history: dict | None, aborted: dict | None = None
) -> Criterion:
    """The load kept going: enough records acknowledged for the time it ran, and
    the run not stopped because nothing was acknowledged any more. By the
    history or by the producer's own count, whichever is more: a history that
    lost a part is not a producer that stalled. A run whose load has no recorded
    end, because the driver was killed, was not as long as planned, and how long
    it was is not known: only a stall that stopped it is a fault then."""
    stalled = (aborted or {}).get("rule") == "no_acknowledgement"
    stops = [e["elapsed_s"] for e in events if e.get("kind") == "producer_stopped"]
    starts = [e["elapsed_s"] for e in events if e.get("kind") == "load_start"]
    ran = (min(stops) if stops else float(profile["duration_s"])) - (min(starts) if starts else 0.0)
    counted = acknowledged_count(samples, events)[0]
    acked = max((history or {}).get("acknowledged_records", 0), counted or 0)
    wanted = profile["criteria"]["min_acked_fraction"] * profile["rate_records_per_s"] * max(ran, 0.0)
    return decided(
        stalled or bool(stops) and (history is not None or counted is not None),
        "progress",
        "the producer kept acknowledging through the run",
        acked > 0 and acked >= wanted and not stalled,
        f"{acked} records acknowledged over {ran:.0f} s"
        if stops
        else f"{acked} records acknowledged; when the load stopped was not recorded",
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


def check_range_leaders(profile: dict, samples: list[dict], leaders: list[dict]) -> Criterion:
    """No fencing epoch led by two data nodes: from every leadership the nodes
    logged, and from every sample in which a node said it leads.

    The log is what sees a leadership between two samples, so it has to be
    whole: a leadership that was sampled and is not in it shows that it is
    not. One shorter than a sample, whose line is gone, shows nowhere."""
    by_epoch: dict[int, set[str]] = {}
    for row in leaders:
        by_epoch.setdefault(int(row["epoch"]), set()).add(row["node"])
    logged = {(row["node"], int(row["epoch"])) for row in leaders}
    led: dict[tuple[str, int], float] = {}
    times: list[float] = []
    for sample in samples:
        leading = False
        for name, node in (sample.get("nodes") or {}).items():
            metrics = node.get("metrics") or {}
            if node.get("kind") == "data" and metrics.get("vtop_broker_candidate_leading") == 1:
                epoch = metrics.get("vtop_broker_held_fencing_epoch")
                if epoch is not None:
                    leading = True
                    led.setdefault((name, int(epoch)), sample["elapsed_s"])
                    by_epoch.setdefault(int(epoch), set()).add(name)
        if leading:
            times.append(sample["elapsed_s"])
    shared = {epoch: sorted(nodes) for epoch, nodes in sorted(by_epoch.items()) if len(nodes) > 1}
    unlogged = sorted((at, name, epoch) for (name, epoch), at in led.items() if (name, epoch) not in logged)
    known, coverage = _led_throughout(profile, times)
    complete = bool(leaders) and not unlogged and known
    return decided(
        bool(shared) or complete,
        "one_range_leader_per_epoch",
        "one data node led each fencing epoch",
        complete and not shared,
        f"{len(by_epoch)} epochs led ({len(leaders)} logged leaderships, {len(times)} samples with a leader); "
        f"{len(shared)} epoch(s) led by more than one node; {len(unlogged)} sampled leadership(s) not in the log"
        + ("" if known else f"; a leader was sampled {coverage}"),
        "every epoch led by exactly one node, a leader sampled throughout, and every sampled leadership in the nodes' logs",
        "; ".join(
            [f"epoch {e}: {', '.join(n)}" for e, n in list(shared.items())[:5]]
            + [f"{name} led epoch {epoch} at {at:.0f} s and leaders.jsonl does not have it" for at, name, epoch in unlogged[:5]]
        ),
    )


def check_meta_leaders(profile: dict, samples: list[dict]) -> Criterion:
    by_term: dict[int, set[str]] = {}
    times: list[float] = []
    for sample in samples:
        leading = False
        for name, node in (sample.get("nodes") or {}).items():
            metrics = node.get("metrics") or {}
            if node.get("kind") == "meta" and metrics.get("raft_leader"):
                term = metrics.get("vtop_meta_raft_term")
                if term is not None:
                    leading = True
                    by_term.setdefault(int(term), set()).add(name)
        if leading:
            times.append(sample["elapsed_s"])
    shared = {term: sorted(nodes) for term, nodes in sorted(by_term.items()) if len(nodes) > 1}
    known, coverage = _led_throughout(profile, times)
    return decided(
        bool(shared) or known,
        "one_meta_leader_per_term",
        "one metadata node led each Raft term",
        known and not shared,
        f"{len(by_term)} terms with a sampled leader; {len(shared)} with more than one"
        + ("" if known else f"; a leader was sampled {coverage}"),
        "every term led by at most one node, and a leader sampled throughout",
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


def rest_points(samples: list[dict], name: str) -> list[tuple[float, float, int]]:
    """A metadata directory without its log. The sampler counts each log file
    in both totals from the same stat."""
    logs = {t: v for t, v, _ in series_points(samples, name, "log_bytes")}
    return [(t, max(v - logs[t], 0.0), n) for t, v, n in series_points(samples, name, "data_dir_bytes") if t in logs]


# What a trend rests on, in the verdict, so that a reader knows how far to trust it.
TREND_BASIS = {
    "lifetimes": "by the peaks of its processes",
    "process": "only by the in-process projection, the fallback for too few comparable processes",
}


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


def _limits_text(limits: dict[str, dict], unit: str) -> str:
    """The growth limits, for each kind of node when they differ."""
    texts = {kind: f"{own['max_growth_pct']}% or {_fmt(own['min_abs_growth'], unit)}" for kind, own in limits.items()}
    if len(set(texts.values())) == 1:
        return next(iter(texts.values()))
    return ", ".join(f"{text} ({kind} nodes)" for kind, text in texts.items())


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
        limits = {kind: cluster_soak.trend_limits(profile, series, kind) for kind in meta["nodes"]}
        nodes = {n: kind for kind in meta["nodes"] for n in _nodes(samples, kind)}
        said, failed, unmeasured = [], [], []
        for name, kind in nodes.items():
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
            grew = (
                trend.growth > limits[kind]["min_abs_growth"] and trend.growth_pct > limits[kind]["max_growth_pct"]
            )
            text = _trend_text(name, trend, meta["unit"], min_lifetimes)
            said.append(text)
            if grew:
                basis = TREND_BASIS.get(trend.basis)
                failed.append(f"{text} [{basis}]" if basis else text)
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
                f"growth over the last {fraction:.0%} of the run at most {_limits_text(limits, meta['unit'])}, {how}",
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
        ("meta_log_bytes", "log_bytes", cluster_soak.META_LOG_CEILING, "meta",
         "every metadata log stayed under its ceiling"),
        ("meta_rest_bytes", None, cluster_soak.META_REST_CEILING, "meta",
         "every metadata directory's snapshots, and what else is beside its log, stayed under their ceiling"),
        ("rss_bytes", "rss_bytes", criteria["max_rss_bytes"], None, "every node's memory stayed under its ceiling"),
    ):
        peaks = {}
        for name in _nodes(samples, kind):
            values = [v for _, v, _ in (series_points(samples, name, sampled) if sampled else rest_points(samples, name))]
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


def _metric(name: str):
    return lambda node: (node.get("metrics") or {}).get(name)


# What else is judged of a node, beside the memory and the /metrics that `samples`
# asks for and a metadata directory's two sizes (meta_dir_samples).
SAMPLED_SERIES = {
    "data": {
        "open files": lambda node: node.get("open_fds"),
        "data directory": lambda node: node.get("data_dir_bytes"),
        "whether it leads": _metric("vtop_broker_candidate_leading"),
        "the epoch it holds": _metric("vtop_broker_held_fencing_epoch"),
    },
    "meta": {
        "open files": lambda node: node.get("open_fds"),
        "Raft term": _metric("vtop_meta_raft_term"),
        "what it has applied": _metric("vtop_meta_raft_last_applied_index"),
    },
}


def check_series_samples(profile: dict, samples: list[dict]) -> Criterion:
    """Every series a criterion goes by, of every node, was measured throughout. One
    that stopped, or that nobody measured until late, leaves its criterion
    with a part of the run, and the part it does not have may be the one that
    fails it."""
    short, series = [], 0
    for kind, wanted in SAMPLED_SERIES.items():
        for name in _nodes(samples, kind):
            for what, value in wanted.items():
                series += 1
                times = [
                    s["elapsed_s"]
                    for s in samples
                    if (node := (s.get("nodes") or {}).get(name)) and node.get("up") and _number(value(node))
                ]
                good, text = _throughout(profile, times)
                if not good:
                    short.append(f"{name}, {what}: {text}")
    ok = bool(series) and not short
    return decided(
        ok,
        "series_samples",
        "every series a limit goes by was measured throughout",
        ok,
        f"{series} series of {len(_nodes(samples))} nodes" + (f"; {len(short)} short: {'; '.join(short[:6])}" if short else ""),
        f"each at least {profile['criteria']['min_samples_fraction']:.0%} of its interval's worth, "
        f"no gap over {profile['criteria']['max_sample_gap_s']} s",
    )


def check_meta_dir_samples(profile: dict, samples: list[dict]) -> Criterion:
    """Every metadata directory measured throughout. `samples` asks for each
    node's memory and /metrics only, and a size nobody recorded would leave the
    trend and the ceiling with part of the run, or with nothing."""
    criteria, duration = profile["criteria"], float(profile["duration_s"])
    wanted = criteria["min_samples_fraction"] * duration / profile["sample_interval_s"]
    nodes, short = _nodes(samples, "meta"), []
    for name in nodes:
        times = [t for t, _, _ in rest_points(samples, name)]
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


def check_meta_dir_levels(samples: list[dict], duration: float) -> Criterion:
    """No metadata directory is larger at its largest late in the run than before.

    The trend is one figure for most of the run, and growth that starts in its
    last days hardly moves it. The log rises and falls by a chunk about every 30
    hours of the week, so what is compared is the largest size in the last quarter
    with the one in the quarter before, 42 hours each."""
    limit = cluster_soak.META_DIR_LEVEL_LIMIT
    said, failed, unmeasured = [], [], []
    nodes = _nodes(samples, "meta")
    for name in nodes:
        points = [(t, v) for t, v, _ in series_points(samples, name, "data_dir_bytes")]
        before = [v for t, v in points if duration / 2 <= t < duration * 3 / 4]
        after = [v for t, v in points if t >= duration * 3 / 4]
        if not before or not after:
            unmeasured.append(f"{name}: not measured in both of the last two quarters")
            continue
        text = f"{name} {_fmt(max(before), 'bytes')}, then {_fmt(max(after), 'bytes')}"
        said.append(text)
        if max(after) - max(before) > limit:
            failed.append(text)
    return decided(
        bool(failed) or (bool(nodes) and not unmeasured),
        "level_meta_dir_bytes",
        "every metadata directory had levelled off by the end",
        bool(nodes) and not failed and not unmeasured,
        "; ".join(said) or "nothing measured",
        f"the largest size in the last {_duration(duration / 4)} at most {_fmt(limit, 'bytes')} over the largest in the "
        f"{_duration(duration / 4)} before",
        "; ".join([*failed, *unmeasured]),
    )


# The end of the run whose memory is compared with what came before it.
MEMORY_LEVEL_FRACTION = 0.2


def check_memory_levels(profile: dict, samples: list[dict]) -> Criterion:
    """No node's memory reaches a new height at the end of the run: its peak in
    the last fifth against its peak in the three fifths before, with the trend's
    limits. The first fifth is the warm-up."""
    duration = float(profile["duration_s"])
    limits = {kind: cluster_soak.trend_limits(profile, "rss_bytes", kind) for kind in ("meta", "data")}
    said, failed, unmeasured = [], [], []
    nodes = {name: kind for kind in limits for name in _nodes(samples, kind)}
    for name, kind in nodes.items():
        points = [(t, v) for t, v, _ in series_points(samples, name, "rss_bytes")]
        end = duration * (1 - MEMORY_LEVEL_FRACTION)
        before = [v for t, v in points if duration * MEMORY_LEVEL_FRACTION <= t < end]
        after = [v for t, v in points if t >= end]
        if not before or not after:
            unmeasured.append(f"{name}: not measured in both parts")
            continue
        grew = max(after) - max(before)
        text = f"{name} {_fmt(max(before), 'bytes')}, then {_fmt(max(after), 'bytes')}"
        said.append(text)
        if grew > limits[kind]["min_abs_growth"] and grew > max(before) * limits[kind]["max_growth_pct"] / 100:
            failed.append(text)
    return decided(
        bool(failed) or (bool(nodes) and not unmeasured),
        "level_rss_bytes",
        "no node's memory reached a new height at the end",
        bool(nodes) and not failed and not unmeasured,
        "; ".join(said) or "nothing measured",
        f"the peak of the last {_duration(duration * MEMORY_LEVEL_FRACTION)} over the peak before it by at most "
        f"{_limits_text(limits, 'bytes')}",
        "; ".join([*failed, *unmeasured]),
    )


def check_meta_records(profile: dict, samples: list[dict]) -> Criterion:
    """Metadata's records grow by one an epoch, which is what the range's history
    costs, and by nothing else: this load creates no topic, range or node."""
    margin = cluster_soak.META_RECORDS_MARGIN
    records, times = [], []
    for sample in samples:
        said = [
            (node.get("metrics") or {}).get("vtop_meta_state_records")
            for node in (sample.get("nodes") or {}).values()
            if node.get("kind") == "meta"
        ]
        said = [value for value in said if value is not None]
        if said:
            records.append(max(said))
            times.append(sample["elapsed_s"])
    held = [epoch for _, epoch in held_epochs(samples)]
    title = "metadata's records grew with the epochs only"
    expected = f"at most one record an epoch, and {margin} more, counted throughout"
    if not records or not held:
        return NoResult("meta_records", title, False, "metadata's records or the epochs were not recorded", expected)
    grew, epochs = max(records) - records[0], max(held) - held[0]
    known, coverage = _throughout(profile, times)
    within = grew <= epochs + margin
    return decided(
        known or not within,
        "meta_records",
        title,
        known and within,
        f"{records[0]:.0f} records, at most {max(records):.0f}: {grew:.0f} more over {epochs:.0f} epochs"
        + ("" if known else f"; the records were sampled {coverage}"),
        expected,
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


def check_epoch_churn(profile: dict, samples: list[dict], events: list[dict], incomplete: bool = False) -> Criterion:
    """The range's epoch moves when a fault makes it, and not by itself.

    Each takeover, and each try at one, takes a fencing epoch. What is judged is
    the growth from each fault to the next, not the week's average alone: a loop
    that starts after the last faults, or lasts an hour, is as much a fault as
    the first run's, which never ended (#727). In `incomplete` records a fault
    of the plan that was not recorded is taken to have come at its time."""
    criteria, duration = profile["criteria"], float(profile["duration_s"])
    limit, mean = criteria["max_epochs_per_fault"], criteria["max_mean_epochs_per_fault"]
    held = held_epochs(samples)
    faults = [e for e in events if e.get("kind") == "fault_start"]
    if incomplete:
        there = {e.get("id") for e in faults}
        faults += [
            {"elapsed_s": float(f.at_s), "id": f.id, "fault": f.kind}
            for f in cluster_soak.build_plan(profile)
            if f.id not in there
        ]
        faults.sort(key=lambda e: e["elapsed_s"])
    title = "the range's fencing epoch grew with the faults only"
    expected = f"at most {limit} epochs from each fault to the next and before the first, and {mean} a fault on average"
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
    # The average only over a whole plan: its first faults cost more than the rest.
    total = newest - held[0][1]
    whole = len(faults) >= len(cluster_soak.build_plan(profile))
    often = whole and total > mean * len(faults)
    wanted = criteria["min_samples_fraction"] * duration / profile["sample_interval_s"]
    good, coverage = _coverage([t for t, _ in held], wanted, criteria["max_sample_gap_s"], duration)
    judged = bool(over) or often or (good and bool(faults))
    most, where = max(grown, key=lambda entry: entry[0])
    return decided(
        judged,
        "epoch_churn",
        title,
        judged and not over and not often,
        f"{total:.0f} epochs over {len(faults)} faults"
        + (f" ({total / len(faults):.1f} a fault)" if faults else "")
        + f", the most {most:.0f}, {where}"
        + ("" if good else f"; the epoch was sampled {coverage}"),
        expected,
        ("too many on average; " if often else "")
        + "; ".join(f"{epochs:.0f} {name}" for epochs, name in over[:5])
        + (f"; and {len(over) - 5} more" if len(over) > 5 else ""),
    )


def check_feature_level(
    profile: dict, samples: list[dict], events: list[dict], soaked: dict | None = None
) -> Criterion:
    """The cluster ran at the level the fix for the metadata growth needs, by its
    own word. A run below it passes the rest without having tried that fix (#727).
    Periodic observations can disprove the level but cannot stand in for
    either of the two checks that bracket the load."""
    needed = cluster_soak.FOLDING_FEATURE_LEVEL
    said = [e for e in events if e.get("kind") == "feature_level"]
    answers = [e for e in said if isinstance(e.get("level"), int)]
    levels = [e["level"] for e in answers]
    raised_to = (soaked or {}).get("feature_level")
    # A run archived before the level was asked for: what it was raised to.
    if not said and isinstance(raised_to, int) and raised_to < needed:
        levels = [raised_to]
    low = bool(levels) and min(levels) < needed
    duration = float(profile["duration_s"])
    # The driver asks before it starts the load; a later answer cannot say what
    # the cluster ran at then.
    loaded = min((e["elapsed_s"] for e in events if e.get("kind") == "load_start"), default=duration / 4)
    start = any(e.get("when") == "start" and 0 <= e["elapsed_s"] <= loaded for e in answers)
    end = any(e.get("when") == "end" and e["elapsed_s"] >= duration * 3 / 4 for e in answers)
    known = start and end
    text = ""
    if answers:
        text = f"level {min(levels)} in {len(answers)} of {len(said)} answers, from {answers[0]['elapsed_s']:.0f} s to {answers[-1]['elapsed_s']:.0f} s"
    elif said:
        text = f"no answer to {len(said)} question(s)"
    if not said:
        text = f"not recorded (binaries.json: raised to {raised_to})"
    newest = max((epoch for _, epoch in held_epochs(samples)), default=0.0)
    kept = cluster_soak.RETAINED_TRANSITION_EPOCHS
    folded = (
        f"past {kept}, the threshold for folding old epochs" if newest > kept
        else f"folding was not exercised: it begins past {kept}"
    )
    return decided(
        low or known,
        "feature_level",
        "the cluster ran at the feature level of the metadata growth fix",
        known and not low,
        f"{text}; newest epoch {newest:.0f} ({folded})",
        f"level {needed} or higher in every answer, with one before the load started and one in or after the last quarter",
        f"did not have the fix on: metadata folds old epochs from level {needed}" if low else "",
    )


def check_segments(profile: dict, samples: list[dict], finals: dict) -> Criterion:
    """Every segment of every replica verified, and as many of them as the records
    it held at its last sample need, less what retention may have removed
    since: a check of a part of the directory is not one of the replica."""
    replicas = (finals or {}).get("replicas") or {}
    problems, unverified = [], []
    full = profile["max_segment_bytes"]
    held = {
        name: node["metrics"][cluster_soak.RETAINED_RECORDS]
        for sample in samples
        for name, node in (sample.get("nodes") or {}).items()
        if (node.get("metrics") or {}).get(cluster_soak.RETAINED_RECORDS) is not None
    }
    for name in ("data-1", "data-2", "data-3"):
        replica = replicas.get(name)
        if replica is None:
            unverified.append(f"{name}: not verified")
        elif replica.get("failed"):
            problems.append(f"{name}: {', '.join(replica['failed'][:3])}")
        elif not replica.get("segments"):
            unverified.append(f"{name}: no segment to verify")
        elif (replica["segments"] + cluster_soak.SEGMENTS_GONE_AT_THE_END) * full < held.get(name, 0):
            unverified.append(
                f"{name}: {replica['segments']} segment(s) verified, of at most {_fmt(full, 'bytes')} each, "
                f"and it held {_fmt(held[name], 'bytes')} of records when it was last sampled"
            )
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
    """The engine soak's check. In a run that was cut short, or whose records are
    not complete, a fault that is not there says nothing; one that did not land, or that the cluster did not recover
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


def _guarded(name: str, check, *args) -> list[Criterion]:
    """A check's criteria, or no result for it when it broke on what it was given:
    the others still stand, and so does a fault they found."""
    try:
        found = check(*args)
    except Exception as error:  # noqa: BLE001 (whatever a damaged record does to it)
        return [NoResult(name, f"{name} could be judged", False, f"{type(error).__name__}: {error}", "no error")]
    return found if isinstance(found, list) else [found]


def check_records_complete(problems: list[str]) -> Criterion:
    """What the run recorded was read whole. A lost or damaged record may be the one
    that says what went wrong."""
    return decided(
        not problems,
        "records_complete",
        "nothing the run had to record was lost or damaged",
        not problems,
        "; ".join(problems) or "complete",
        "no event lost, recorded twice or missing, no damaged line, every file there and readable",
    )


# Events a run records exactly once, and whether a run that ended early has it too.
ONCE = {"run_start": True, "load_start": False, "producer_stopped": False, "run_end": False}


def event_problems(samples: list[dict], events: list[dict]) -> list[str]:
    """What the events, held against themselves and the samples, show to be missing.

    A file cut at the end of a line has no damaged line, and an empty one has
    none either. The driver records run_start before it starts anything, each
    of ONCE one time, and an exit and a start for every new process of a node,
    whose number the sampler reads elsewhere (nodes/<name>.life)."""
    problems = []
    ended = any(e.get("kind") == "run_end" and not e.get("aborted") for e in events)
    for kind, always in ONCE.items():
        found = sum(1 for e in events if e.get("kind") == kind)
        if found > 1:
            problems.append(f"events.jsonl: {kind} recorded {found} times")
        elif not found and (always or ended):
            problems.append(f"events.jsonl: no {kind}" + ("" if events else ", and nothing else"))
    for name in _nodes(samples):
        lives = [
            life
            for s in samples
            if isinstance(life := ((s.get("nodes") or {}).get(name) or {}).get("lifetime"), int)
        ]
        starts: dict[int, float] = {}
        for event in events:
            if event.get("kind") == "node_start" and event["node"] == name:
                # Events from before a start said which lifetime it was: in order.
                life = event.get("lifetime")
                starts.setdefault(life if isinstance(life, int) else len(starts) + 1, event["elapsed_s"])
        exits = [e["elapsed_s"] for e in events if e.get("kind") == "node_exit" and e["node"] == name]
        for life in range(1, max(lives, default=0) + 1):
            if life not in starts:
                problems.append(f"events.jsonl: {name} was sampled in its lifetime {max(lives)}, and no start of lifetime {life} is recorded")
                break
            if life > 1 and not any(starts[life - 1] <= at <= starts[life] for at in exits):
                problems.append(f"events.jsonl: {name} started lifetime {life}, and no exit of lifetime {life - 1} is recorded")
                break
    return problems


def identity_problem(profile: dict, record: dict | None) -> str:
    """Why binaries.json does not say what was soaked, or nothing. A verdict that
    cannot name it is evidence for no release. A profile with
    `release_required` (7d) judges a release and nothing else."""
    if record is None:
        return "binaries.json is not there: what was soaked is not known"

    def digest(value) -> bool:
        return isinstance(value, str) and bool(cluster_soak.SHA256_HEX.match(value))

    release = record.get("release")
    if release or record.get("source") == "release":
        release = release if isinstance(release, dict) else {}
        if not cluster_soak.RELEASE_TAG.match(str(release.get("tag"))) or not digest(release.get("archive_sha256")):
            return "binaries.json does not name the release's tag and its archive's SHA-256"
    elif profile.get("release_required"):
        return "binaries.json names no release, and this profile judges a release only (release_required)"
    for name in ("vtop_node", "vtopctl"):
        binary = record.get(name)
        if not isinstance(binary, dict) or not digest(binary.get("sha256")):
            return f"binaries.json does not have the SHA-256 of {name}"
    return ""


def evaluate(
    profile: dict,
    samples: list[dict],
    events: list[dict],
    leaders: list[dict],
    finals: dict,
    history: dict | None,
    aborted: dict | None = None,
    soaked: dict | None = None,
    unrecorded: list[str] | None = None,
) -> dict:
    samples = sorted(samples, key=lambda s: s["elapsed_s"])
    events = sorted(events, key=lambda e: e["elapsed_s"])
    duration = float(profile["duration_s"])
    completed = _guarded("run_completed", check_run_completed, profile, samples, events)
    unrecorded = [*(unrecorded or []), *event_problems(samples, events)]
    # Without a run_end the events may stop anywhere: at the end of a line too.
    incomplete = bool(unrecorded) or not any(e.get("kind") == "run_end" for e in events)
    cut = aborted is not None or incomplete or not completed[0].passed
    criteria: list[Criterion] = [
        *completed,
        check_ran_to_completion(aborted),
        check_records_complete(unrecorded),
        *_guarded("feature_level", check_feature_level, profile, samples, events, soaked),
        *_guarded("samples", check_samples, profile, samples),
        *_guarded("faults", check_faults, profile, events, cut),
        *_guarded("no_unplanned_exit", check_unplanned_exits, events),
        *_guarded("no_memory_kill", check_memory_kills, profile, samples, events),
        *_guarded("replicas_return", check_replicas_return, profile, samples, events, cut),
        *_guarded("history", check_history, profile, samples, events, history),
        *_guarded("progress", check_progress, profile, samples, events, history, aborted),
        *_guarded("reads", check_reads, profile, events, cut),
        *_guarded("read_integrity", check_read_integrity, events),
        *_guarded("one_range_leader_per_epoch", check_range_leaders, profile, samples, leaders),
        *_guarded("one_meta_leader_per_term", check_meta_leaders, profile, samples),
        *_guarded("epoch_churn", check_epoch_churn, profile, samples, events, incomplete),
        *_guarded("meta_records", check_meta_records, profile, samples),
        *_guarded("series_samples", check_series_samples, profile, samples),
        *_guarded("meta_dir_samples", check_meta_dir_samples, profile, samples),
        *_guarded("trends", check_trends, profile, samples),
        *_guarded("ceilings", check_ceilings, profile, samples, soaked),
        *_guarded("level_data_dir_bytes", check_data_dir_levels, profile, samples),
        *_guarded("level_meta_dir_bytes", check_meta_dir_levels, samples, duration),
        *_guarded("level_rss_bytes", check_memory_levels, profile, samples),
        *_guarded("segment_verify", check_segments, profile, samples, finals),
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


def soaked_text(record: dict | None) -> str:
    """What was soaked, in a line: a pass is evidence for that and nothing else."""
    if not record:
        return "not known (binaries.json)"
    release = record.get("release")
    if isinstance(release, dict):
        return f"release {release.get('tag')} ({release.get('archive')}, sha256 {release.get('archive_sha256')})"
    node = record.get("vtop_node")
    node = node if isinstance(node, dict) else {}
    return f"a build, no release's evidence ({node.get('version')}, vtop-node sha256 {node.get('sha256')})"


def render(verdict: dict) -> str:
    lines = [f"cluster soak verdict ({verdict['profile']}): {verdict['result']}", f"  soaked:    {soaked_text(verdict.get('soaked'))}"]
    if verdict.get("damaged_samples"):
        lines.append(f"  note:      {verdict['damaged_samples']}, judged as samples that are missing")
    for c in verdict["criteria"]:
        lines += [f"  {c['result']:<9}  {c['title']}", f"             observed: {c['observed']}"]
        if not c["passed"]:
            lines.append(f"             expected: {c['expected']}")
            if c["detail"]:
                lines.append(f"             detail:   {c['detail']}")
    return "\n".join(lines)


def _json(path: Path) -> tuple[dict | None, str]:
    """A JSON object, or None; and what was wrong with a file that is there."""
    try:
        found = json.loads(path.read_bytes())
    except FileNotFoundError:
        return None, ""
    except (OSError, ValueError, RecursionError) as error:
        return None, f"{path.name} cannot be read ({type(error).__name__})"
    return (found, "") if isinstance(found, dict) else (None, f"{path.name} is not an object")


def _number(value) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value)


def _is_event(row: dict) -> bool:
    kind = row.get("kind")
    if not _number(row.get("elapsed_s")) or not isinstance(kind, str):
        return False
    if kind in ("fault_start", "fault_end", "recovered"):
        return isinstance(row.get("id"), int)
    return kind not in ("node_start", "node_exit") or isinstance(row.get("node"), str)


def _is_sample(row: dict) -> bool:
    nodes = row.get("nodes")
    return (
        _number(row.get("elapsed_s"))
        and isinstance(nodes, dict)
        and all(isinstance(n, dict) and isinstance(n.get("metrics") or {}, dict) for n in nodes.values())
    )


def _is_leader(row: dict) -> bool:
    return isinstance(row.get("node"), str) and _number(row.get("epoch"))


def _rows(path: Path, valid) -> tuple[list[dict], str]:
    """The records of a JSONL file that are whole, and what was wrong with it."""
    try:
        lines = path.read_bytes().splitlines()
    except OSError as error:
        return [], f"{path.name} cannot be read ({type(error).__name__})"
    rows, damaged = [], 0
    for line in lines:
        if not line.strip():
            continue
        try:
            row = json.loads(line)
        except (ValueError, RecursionError):
            row = None
        if isinstance(row, dict) and valid(row):
            rows.append(row)
        else:
            damaged += 1
    return rows, f"{path.name}: {damaged} damaged line(s)" if damaged else ""


def evaluate_run_dir(profile: dict, run_dir: Path) -> dict:
    paths = {name: run_dir / name for name in (
        "samples.jsonl", "events.jsonl", "leaders.jsonl", "finals.json", "history-check.json"
    )}
    samples, samples_problem = _rows(paths["samples.jsonl"], _is_sample)
    events, events_problem = _rows(paths["events.jsonl"], _is_event)
    leaders, leaders_problem = _rows(paths["leaders.jsonl"], _is_leader)
    finals, finals_problem = _json(paths["finals.json"])
    history, history_problem = _json(paths["history-check.json"])
    problems = [events_problem, leaders_problem, finals_problem, history_problem]
    # A damaged sample is a gap, which the checks on the samples judge by its length.
    if samples_problem and not samples:
        problems.append(samples_problem)
    # What the driver could not write down (cluster-soak.sh, event).
    lost_file = run_dir / "events-lost.txt"
    try:
        lost = len([line for line in lost_file.read_bytes().splitlines() if line.strip()])
        if lost:
            problems.append(f"{lost_file.name}: {lost} event(s) could not be recorded")
    except FileNotFoundError:
        pass
    except OSError as error:
        problems.append(f"{lost_file.name} cannot be read ({type(error).__name__})")
    abort_file = run_dir / "aborted.json"
    saved = (_json(abort_file)[0] or {}) if abort_file.exists() else None
    # What was soaked (cluster_soak.py binaries): a release's tag and archive
    # digest, or a build. The verdict names it, and the data directory's
    # ceiling depends on it.
    soaked = run_dir / "binaries.json"
    record, record_problem = _json(soaked)
    problems.append(record_problem or identity_problem(profile, record))
    # The nodes the samples are of: the sampler's own list, written before it starts.
    layout, layout_problem = _json(run_dir / "nodes.json")
    if layout is None or not {n for s in samples for n in s["nodes"]} <= set(layout):
        problems.append(layout_problem or "nodes.json is not there, or does not have every node that was sampled")
    # A failed digest must not discard a fault found in the readable records.
    inputs = {}
    for path in (*paths.values(), abort_file, soaked, lost_file):
        try:
            digest = sha256_of(path)
        except OSError as error:
            digest = None
            problems.append(f"{path.name} cannot be hashed ({type(error).__name__})")
        if digest is not None or path.name in paths:
            inputs[path.name] = digest
    verdict = evaluate(
        profile,
        samples,
        events,
        leaders,
        finals or {},
        history,
        abort_record(events, saved),
        record,
        [problem for problem in problems if problem],
    )
    verdict["damaged_samples"] = samples_problem or None
    verdict["inputs"] = inputs
    verdict["soaked"] = record
    return verdict


def save(verdict: dict, out: Path) -> str:
    """Write the verdict whole or not at all; what went wrong, if anything."""
    partial = out.with_name(out.name + ".partial")
    try:
        partial.write_text(json.dumps(verdict, indent=2) + "\n")
        partial.replace(out)
    except OSError as error:
        return f"the verdict could not be written to {out}: {error}"
    return ""


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Decide whether a cluster soak run passed.")
    parser.add_argument("--profile", required=True, help="a profile name (7d, smoke) or a path to one")
    parser.add_argument("--run-dir", required=True, type=Path, help="the run directory the driver wrote")
    parser.add_argument("--out", type=Path, help="where to write verdict.json (default: <run-dir>/verdict.json)")
    args = parser.parse_args(argv)
    out = args.out or args.run_dir / "verdict.json"
    try:
        verdict = evaluate_run_dir(cluster_soak.load(args.profile, judging=True), args.run_dir)
        text = render(verdict)
    except Exception as error:  # noqa: BLE001 (a crash must not pass for a verdict of FAIL)
        what = f"{type(error).__name__}: {error}"
        cluster_soak.say(f"cluster_soak_eval: {what}", sys.stderr)
        if (args.run_dir / "aborted.json").exists():
            print("SOAK ABORTED EARLY (see aborted.json); its records could not be judged")
        print(f"cluster soak verdict: {NO_RESULT}: {what}")
        save({"evaluator_version": EVALUATOR_VERSION, "result": NO_RESULT, "passed": False, "error": what,
              "criteria": []}, out)
        return EXIT_STATUS[NO_RESULT]
    result, problem = verdict["result"], save(verdict, out)
    if verdict["aborted"]:
        print(abort_text(verdict["aborted"]))
    if problem and result == PASS:
        # A pass nobody can show is none.
        result = NO_RESULT
        text = f"cluster soak verdict: {NO_RESULT}: {problem}\n{text}"
    elif problem:
        cluster_soak.say(problem, sys.stderr)
    print(text)
    return EXIT_STATUS[result]


if __name__ == "__main__":
    sys.exit(main())
