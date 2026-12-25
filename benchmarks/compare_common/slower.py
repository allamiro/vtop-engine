"""Where VTOP is slower, and by how much, per source (#737): one section of the cross-product summary.

    summary.py writes it into docs/benchmarks/comparison-summary.md; it has no command of its own.

Each source is a table of its own, since a result for one source says nothing about another: the comparisons that
archive to object storage (Kafka, plain files, whole files, a syslog spool), and apart from them VTOP as a cluster
behind its Kafka gateway, against Apache Kafka.

A line is a metric of a performance cell where VTOP's median is worse than the best other product's by more than the
5% that counts as level (`report.py`, LEVEL_BAND), with the factor between the two medians. What the products are
ranked on and VTOP is not behind in is named below the table. A repetition that failed or was refused is never left
out: it has a line of its own, with its count and the reason it recorded.

Everything is computed from the committed CSVs through the loaders and medians the pages themselves use. Runs on two
classes of host give two lines, never one figure.
"""
from __future__ import annotations

import os
from collections.abc import Mapping, Sequence
from typing import Any, NamedTuple

from compare_common import hostmeta
from compare_common import report as creport

TITLE = "## Where VTOP is slower, and by how much"
# What an object looks like, not what it cost; both are on each run's own page.
SHAPE = ("objects", "size", "live_objects", "live_size")


class Source(NamedTuple):
    title: str
    kind: str
    variant: str | None  # the value of the kind's `source` column, where it has one


SOURCES = (
    Source("Kafka topic", "archive", None),
    Source("Plain files", "spool", "file"),
    Source("Whole files, over a shaped link", "link", None),
    Source("Syslog spool", "spool", "syslog-spool"),
)
CLUSTER = "Cluster and Kafka gateway, against Apache Kafka"


class Line(NamedTuple):
    """One comparison of VTOP with the best other product."""

    case: str
    metric: str
    vtop: str
    other: str
    ratio: float | None  # how many times worse VTOP's median is; None where it has no usable value
    standing: str  # behind, level, ahead, or "no comparison"
    host: str
    run: str


def factor(vtop: float, other: float, better: str) -> float | None:
    """How many times worse VTOP is: 2.0 is half the throughput, or twice the latency."""
    worse, best = (other, vtop) if better == "higher" else (vtop, other)
    return worse / best if best else None


def _text(summary: Any, digits: int) -> str:
    spread = "" if summary.low == summary.high else f" ({summary.low:,.{digits}f}-{summary.high:,.{digits}f})"
    return f"{summary.median:,.{digits}f}{spread}"


def compare(m: Any, source: Source) -> list[Line]:
    """VTOP against the best other product in every ranked metric of the run's performance cells for the source."""
    kind = m.spec.kind
    host, run = hostmeta.host_name(m.env), m.env["run_id"]
    out = []
    for metric in (metric for chart in m.spec.charts for metric in chart.metrics):
        if not metric.ranked or metric.id in SHAPE or any(kind.cells[cell] != "performance" for cell in metric.cells):
            continue
        for group in creport.groups(m.rows, kind, metric):
            variant = dict(zip(kind.variant_columns, group[1]))
            if source.variant and variant.get("source") != source.variant:
                continue
            values = {s: creport.value(m.rows, kind, metric, group, s, m.profiles[s]) for s in m.systems}
            others = {s: v.summary for s, v in values.items() if s != "vtop" and v.summary}
            case, vtop = m.spec.group_label(group[0], variant), values["vtop"]
            if not others:
                out.append(Line(case, metric.label, creport.format_value(vtop, metric), "no other product finished",
                                None, "no comparison", host, run))
                continue
            pick = max if metric.better == "higher" else min
            best = pick(sorted(others), key=lambda s: others[s].median)
            other = f"{m.names[best]} {_text(others[best], metric.digits)}"
            if vtop.summary is None:
                out.append(Line(case, metric.label, vtop.stub or "no row", other, None, "no comparison", host, run))
                continue
            standing = creport._standing(metric, vtop.summary.median, 0, False, {best: others[best].median})
            out.append(Line(case, metric.label, _text(vtop.summary, metric.digits), other,
                            factor(vtop.summary.median, others[best].median, metric.better), standing, host, run))
    return out


def not_ok(m: Any, source: Source) -> list[list[str]]:
    """One line per product, cell and reason, for the source's rows that are not `ok`."""
    kind = m.spec.kind
    rows = [row for row in m.rows if not source.variant or row.get("source") == source.variant]

    def case(row: Mapping[str, str]) -> tuple[str, str]:
        label = m.spec.group_label(row["cell"], {column: row[column] for column in kind.variant_columns})
        return f"{m.names[row['system']]} ({row['profile']})", label

    return _count_not_ok(rows, case, hostmeta.host_name(m.env), m.env["run_id"])


def _count_not_ok(rows: Sequence[Mapping[str, str]], case: Any, host: str, run: str) -> list[list[str]]:
    total: dict[tuple[str, str], int] = {}
    bad: dict[tuple[str, str, str, str], int] = {}
    for row in rows:
        key = case(row)
        total[key] = total.get(key, 0) + 1
        if row["status"] != "ok":
            reason = (*key, row["status"], " ".join((row.get("note") or "no reason recorded").split()))
            bad[reason] = bad.get(reason, 0) + 1
    return [[product, where, status, f"{count} of {total[(product, where)]}", note, host, run]
            for (product, where, status, note), count in bad.items()]


# ------------------------------------------------------------------ the cluster and its gateway


def _judge(vtop: float, other: float, better: str) -> str:
    metric = creport.Metric("", "", "", better, ())
    return creport._standing(metric, vtop, 0, False, {"kafka": other})


def throughput_lines(run_dir: str) -> tuple[list[Line], list[list[str]]]:
    """Saturation, consume, and p99 at each offered rate, of a `kafka_compare/run.py` run."""
    from kafka_compare import report, schema

    run = schema.load_run(run_dir)
    env, rows = run.environment, run.rows
    host, run_id = hostmeta.host_name(env), env["run_id"]
    modes = [("saturation", "produced, records/s", "records_per_sec", "higher", None)]
    if env["matrix"].get("consume"):
        modes.append(("consume", "consumed, records/s", "records_per_sec", "higher", None))
    modes += [("fixed_rate", "produce p99, ms", "lat_p99_ms", "lower", pct) for pct in env["matrix"]["load_pcts"]]
    out = []
    for size in env["matrix"]["record_sizes"]:
        for mode, label, column, better, pct in modes:
            kafka = report.cell_summary(rows, "kafka", mode, size, column, pct)
            for series in report._vtop_series(report.series_for(env)):
                vtop = report.cell_summary(rows, "vtop", mode, size, column, pct, series.group_commit)
                case = f"{report.size_label(size)} records" + (
                    f", offered {pct}% of Kafka's saturation" if pct else "") + (
                    f", group commit {series.group_commit}" if series.group_commit else "")
                mine, best = vtop["summary"], kafka["summary"]
                if mine is None or best is None:
                    states = ["failed or refused" if s is None else f"{s.median:,.0f}" for s in (mine, best)]
                    out.append(Line(case, label, states[0], f"Apache Kafka {states[1]}", None, "no comparison", host,
                                    run_id))
                elif pct and not vtop["sustained"]:
                    # Its p99 is that of a slower load, so there is no factor; that it fell short is the finding.
                    reached = f"not sustained: {vtop['achieved'].median:,.0f} of {vtop['offered']:,} records/s"
                    held = "" if kafka["sustained"] else ", not sustained in every repetition"
                    out.append(Line(case, label, f"{reached}, p99 {_text(mine, 0)}",
                                    f"Apache Kafka {_text(best, 0)}{held}", None, "behind", host, run_id))
                else:
                    out.append(Line(case, label, _text(mine, 0), f"Apache Kafka {_text(best, 0)}",
                                    factor(mine.median, best.median, better), _judge(mine.median, best.median, better),
                                    host, run_id))
    names = {"kafka": "Apache Kafka", "vtop": "VTOP"}
    return out, _count_not_ok(rows, lambda row: (names[row["system"]], f"{row['mode']}, {row['record_size']} B"), host,
                              run_id)


def failover_lines(run_dir: str) -> tuple[list[Line], list[list[str]]]:
    """How long writes stop, and how long until there is a leader, of a `kafka_compare/failover.py` run."""
    from kafka_compare import failover_report, failover_schema

    run = failover_schema.load_failover_run(run_dir)
    env, rows = run.environment, run.rows
    host, run_id = hostmeta.host_name(env), env["run_id"]
    timeouts = {"defaults": "default timeouts"}
    profile = env["comparable"].get("profile", "defaults")
    profile = timeouts.get(profile, f"{profile} timeouts")
    out = []
    for fault, idempotence in failover_report.run_cases(env):
        for label, column in (("writes stopped, s", "unavailability_ms"),
                              ("until a new leader, s", "time_to_leader_ms")):
            kafka, vtop = (failover_report.summary(rows, system, fault, column, idempotence)
                           for system in ("kafka", "vtop"))
            if kafka is None or vtop is None:
                continue
            texts = [f"{s.median / 1000:,.2f} ({s.low / 1000:,.2f}-{s.high / 1000:,.2f})" for s in (vtop, kafka)]
            out.append(Line(f"{failover_report.case_label(fault, idempotence)}, {profile}", label, texts[0],
                            f"Apache Kafka {texts[1]}", factor(vtop.median, kafka.median, "lower"),
                            _judge(vtop.median, kafka.median, "lower"), host, run_id))
    names = {"kafka": "Apache Kafka", "vtop": "VTOP"}
    return out, _count_not_ok(
        rows, lambda row: (names[row["system"]], failover_report.FAULT_LABELS[row["fault"]]), host, run_id)


def cluster_runs(repo: str) -> list[str]:
    """The Kafka comparison's current throughput and failover runs, or none where the repository holds no such
    comparison (a test's scratch directory)."""
    from kafka_compare import regenerate, run_outputs

    if not os.path.isdir(os.path.join(repo, regenerate.RESULTS)):
        return []
    runs = regenerate.current_runs(regenerate.committed_runs(repo), repo)
    order = ("throughput", "failover")
    return sorted((run for run in runs if run_outputs.run_kind(run) in order),
                  key=lambda run: (order.index(run_outputs.run_kind(run)), run))


# --------------------------------------------------------------------------------- the page


def _tables(lines: Sequence[Line], bad: Sequence[Sequence[str]]) -> list[str]:
    behind = [line for line in lines if line.standing == "behind"]
    out = []
    if behind:
        out += [creport.md_table(
            ["case", "measured", "VTOP", "best other", "VTOP is worse by", "host", "run"],
            [[line.case, line.metric, line.vtop, line.other,
              "no factor" if line.ratio is None else f"{line.ratio:,.2f}x", line.host, line.run]
             for line in behind]), ""]
    elif any(line.standing != "no comparison" for line in lines):
        out += ["VTOP is behind in nothing that was measured and could be compared.", ""]
    else:
        out += ["VTOP has no value to compare: how much slower it is here is unknown.", ""]
    for standing, words in (("level", "Level, within 5%"), ("ahead", "VTOP is ahead"),
                            ("no comparison", "No comparison, since VTOP or every other product has no usable value")):
        picked = [f"{line.metric}, {line.case} ({line.vtop} against {line.other}; {line.host})" for line in lines
                  if line.standing == standing]
        if picked:
            out += [f"- {words}: " + "; ".join(creport.md_cell(text) for text in picked) + "."]
    if out[-1]:
        out.append("")
    if bad:
        out += ["Failed or refused, and so in no figure above:", "",
                creport.md_table(
                    ["product", "case", "status", "repetitions", "reason recorded", "host", "run"], bad), ""]
    return out


def link_times(m: Any) -> list[str]:
    """What a link run without a performance cell still recorded: how long each product took for the cell that
    checks correctness. Shown, since VTOP is not the fastest in it, and not ranked, since it was not run for speed."""
    rows = [row for row in m.rows if m.spec.kind.cells[row["cell"]] != "performance" and row["cell"] != "smoke"]
    if not rows:
        return []
    body = [[m.names[row["system"]], m.spec.group_label(row["cell"], {c: row[c] for c in m.spec.kind.variant_columns}),
             row["repetition"], row["status"], row["seconds_to_complete"] or "did not finish",
             f"{row['objects_committed']} of {row['files_expected']}"] for row in rows]
    return [f"Run `{m.env['run_id']}` has no performance cell, so it ranks no product on speed. These are the times "
            "its correctness cell recorded, which are not a speed comparison:", "",
            creport.md_table(["product", "case", "repetition", "status", "seconds to complete", "objects committed"],
                             body), ""]


def section(measured: Mapping[str, Sequence[Any]], repo: str) -> list[str]:
    """The section's Markdown lines. `measured` is the summary's: kind to its runs."""
    out = [TITLE, "",
           "One table per source, because a result for one source says nothing about another. A line is a performance "
           "metric in which VTOP's median is worse than the best other product's by more than 5%; the factor is "
           "between the two medians, and a factor of two is half the throughput or twice the time. Failed and refused "
           "repetitions are listed, never left out. Correctness results (lost and duplicate records) are in the "
           "sections below.", ""]
    for source in SOURCES:
        out += [f"### {source.title}", ""]
        lines, bad, extra = [], [], []
        for m in measured.get(source.kind, ()):
            lines += compare(m, source)
            bad += not_ok(m, source)
            if source.kind == "link":
                extra += link_times(m)
        if not lines and not bad and not extra:
            out += ["No committed run.", ""]
            continue
        out += (_tables(lines, bad) if lines else ["No performance cell is committed for this source, so VTOP's speed "
                                                   "is neither better nor worse here: it is unknown.", ""]
                + (_tables([], bad)[2:] if bad else [])) + extra
    out += [f"### {CLUSTER}", ""]
    runs = cluster_runs(repo)
    if not runs:
        return [*out, "No committed run.", ""]
    from kafka_compare import run_outputs

    lines, bad = [], []
    for run_dir in runs:
        read = throughput_lines if run_outputs.run_kind(run_dir) == "throughput" else failover_lines
        more, more_bad = read(run_dir)
        lines += more
        bad += more_bad
    out += ["These runs move no object to a store: VTOP is a replicated log here, driven through its Kafka gateway "
            "(throughput) or its own client (failover), and the comparison is with Kafka itself. VTOP acknowledges "
            "after two of three nodes have synced to disk, Kafka as shipped after replication; the "
            "[comparison](kafka-comparison.md) and [failover](kafka-failover.md) pages say what that means.", ""]
    return out + _tables(lines, bad)
