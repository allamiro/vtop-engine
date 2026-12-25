"""Charts and report for the failover comparison (#597, #600), from one failover run's CSVs.

Called by report.py when the run directory holds a failover.csv:

    python3 benchmarks/kafka_compare/report.py benchmarks/kafka_compare/results/<failover-run-id>

Writes PNG + SVG to docs/benchmarks/img/ and docs/benchmarks/kafka-failover.md.
Every measured number comes from failover.csv / timeline.csv, the conditions
from environment.json; `failover_schema` refuses a missing, partial or mixed
run before anything is drawn. Correctness (lost and duplicated acknowledged
records) is a table at the top of the report, never only a chart.
"""
from __future__ import annotations

import csv
import json
import os
from typing import Any

from kafka_compare import failover_control as control
from kafka_compare import failover_evidence, failover_rate, footer, partition, profiles, reply_note, stats
from kafka_compare import failover_schema as fschema
from kafka_compare import report as base
from kafka_compare.failover_stats import FAULT_LABELS, SCENARIO_IDS, classify_vtop_reason

SYSTEMS = ("kafka", "vtop")
STYLE = {
    "kafka": {**base.SYSTEM_STYLE["kafka"], "label": "Apache Kafka (JVM client)"},
    "vtop": {**base.SYSTEM_STYLE["vtop"], "label": "VTOP (native client, NOT the Kafka path)"},
}
SHORT = {"kafka": "Kafka", "vtop": "VTOP"}

LEASE_OBSERVER_SOURCE = ("vtop/failover-driver.sh `LEASE_POLL_SECONDS`: the lease observer's poll, which feeds "
                         "only the time to new leader, never the producer")

# What a candidate printed when this harness was built (the laptop run of 2026-11-11). A candidate serves the
# gateway since #751 (v0.11.0), and the harness still drives VTOP through its native client.
CANDIDATE_GATEWAY_ERROR = (
    "error: `kafka` is configured on a Candidate node: the gateway is served by a leader or standalone only "
    "— it holds one broker, and a candidate's changes with the lease (#225)"
)


# ----------------------------------------------------------------------------- data


def _f(value: str) -> float | None:
    return float(value) if value not in ("", None) else None


def _in_case(row: dict[str, str], system: str, fault: str, idempotence: str | None) -> bool:
    """`idempotence` None is every row of the fault (the first runs have one producer setting per fault)."""
    return (row["system"] == system and row["fault"] == fault
            and (idempotence is None or row.get("idempotence") == idempotence))


def ok_rows(rows, system: str, fault: str, idempotence: str | None = None) -> list[dict[str, str]]:
    return [row for row in rows if _in_case(row, system, fault, idempotence) and row["status"] == "ok"]


def all_rows(rows, system: str, fault: str, idempotence: str | None = None) -> list[dict[str, str]]:
    return [row for row in rows if _in_case(row, system, fault, idempotence)]


def summary(rows, system: str, fault: str, column: str, idempotence: str | None = None) -> stats.Summary | None:
    values = [_f(row[column]) for row in ok_rows(rows, system, fault, idempotence)]
    values = [value for value in values if value is not None]
    return stats.summarize(values) if values else None


def run_cases(env: dict[str, Any]) -> list[tuple[str, str | None]]:
    """(fault, idempotence) per chart column and table group: a cell run's planned cases, or each fault of a
    first run with no idempotence split (None), so a committed page does not change."""
    if fschema.is_cell_run(env):
        return fschema.cases(env["matrix"])
    return [(fault, None) for fault in env["matrix"]["faults"]]


def evidence_tag(row: dict[str, str]) -> str:
    """The `logs/` directory of a row's repetition (an idempotence-off one has its own name)."""
    return fschema.rep_tag(row["system"], row["fault"], row["repetition"], row["idempotence"] or "on")


def run_systems(env: dict[str, Any]) -> tuple[str, ...]:
    """The systems a run measured, in chart order: a cell run's matrix may hold one (Kafka's idempotence-off
    cells run alone); the first runs always drew both."""
    if fschema.is_cell_run(env):
        return tuple(system for system in SYSTEMS if system in env["matrix"]["systems"])
    return SYSTEMS


def case_label(fault: str, idempotence: str | None) -> str:
    """The fault's label; a cell run's also carries #597's name for it and an idempotence-off mark."""
    if idempotence is None:
        return FAULT_LABELS[fault]
    return f"{FAULT_LABELS[fault]} ({SCENARIO_IDS[fault]})" + (", idempotence off" if idempotence == "off" else "")


def case_key(fault: str, idempotence: str | None) -> str:
    """The fault column of the tables: the fault id, marked when the producer's idempotence was off."""
    return fault + (" (idempotence off)" if idempotence == "off" else "")


def on_docker_desktop(comparable: dict[str, Any]) -> bool:
    return "Desktop" in (comparable.get("docker_platform") or "")


def host_sentence(comparable: dict[str, Any]) -> str:
    """Where the run was made, for the limits of what it says: never assumed, read from what Docker reported."""
    if on_docker_desktop(comparable):
        return "Every node ran on one host, inside Docker Desktop's VM"
    return "Every node ran on one host, on the host's Docker Engine"


def partition_method(env: dict[str, Any]) -> str:
    """How `partition_leader` cut the node off; a run that does not say took the network away."""
    return env["matrix"].get("partition_method") or partition.NETWORK_DISCONNECT


def timeouts_phrase(env: dict[str, Any]) -> str:
    """Which timeouts the run's numbers follow, for the chart subtitle and the headline."""
    c = env["comparable"]
    if c.get("profile", profiles.DEFAULTS) == profiles.DEFAULTS:
        return ("Both systems at their shipped timeouts (Kafka broker.session.timeout.ms 9 s, VTOP lease 15 s).")
    budget = (c.get("profile_params") or {}).get("budget_ms")
    lease = env["timeouts"]["vtop_lease"]["lease_duration_ms"]
    return (f"Both systems at profile {c['profile']} (one detection budget, {budget / 1000:g} s: Kafka "
            f"broker.session.timeout.ms and replica.lag.time.max.ms, VTOP lease {lease / 1000:g} s).")


def fmt_ms(value: float) -> str:
    if value >= 10_000:
        return f"{value / 1000:,.1f} s"
    if value >= 1000:
        return f"{value / 1000:,.2f} s"
    return f"{value:,.0f} ms"


def fmt_count(value: float) -> str:
    return f"{value:,.0f}"


def error_classes(text: str) -> dict[str, int]:
    """The `label=count` pairs of an error_classes cell, labels normalised for display
    (the run classified some VTOP refusals as `other: <first 60 chars>`; the same refusal
    from different nodes is one class here), counts summed."""
    out: dict[str, int] = {}
    for part in (text or "").split("; "):
        label, _, count = part.rpartition("=")
        if not label or not count.isdigit():
            continue
        out[classify_label(label)] = out.get(classify_label(label), 0) + int(count)
    return out


def classify_label(label: str) -> str:
    if label.startswith("other:"):
        return classify_vtop_reason(label[len("other:"):])
    return label


def fmt_classes(text: str) -> str:
    classes = error_classes(text)
    return "; ".join(f"{label} {count}" for label, count in sorted(classes.items())) or "-"


def readback_sentence(rows: list[dict[str, str]]) -> str:
    """What the read-back of these repetitions found, from their `verify` and correctness columns."""
    failed = [row for row in rows if row["verify"].startswith("FAILED")]
    missing = [row for row in rows if not row["verify"]]
    lost = sum(int(float(row["acked_lost"])) for row in rows if row["acked_lost"])
    dups = sum(int(float(row["duplicates"])) for row in rows if row["duplicates"])
    if failed:
        return (f"The read-back FAILED in {len(failed)} of them; see the correctness table at the top.")
    if missing:
        return f"{len(missing)} of them never reached a read-back; see the correctness table at the top."
    return (f"The read-back of {'each' if len(rows) > 1 else 'it'} passed: {lost} acknowledged records lost, "
            f"{dups} duplicated.")


def no_outage(row: dict[str, str]) -> bool:
    """Whether the producer saw no outage from the fault, so the "window" is not a failover time:
    the longest acknowledgement gap after the fault is within twice the longest gap of the steady
    30 s before it, or it began only after a new leader had already been named (an orderly stop
    whose leadership moved first, with an ordinary gap later in the window)."""
    gap, steady = _f(row["unavailability_ms"]), _f(row["baseline_max_gap_ms"])
    start, to_leader = _f(row["gap_start_ms"]), _f(row["time_to_leader_ms"])
    if gap is None:
        return False
    within_jitter = steady is not None and gap <= 2 * steady
    after_handover = start is not None and to_leader is not None and start >= to_leader
    return within_jitter or after_handover


# A 30 s-before p99 above this means the producer was over a second behind its fixed-rate
# schedule BEFORE any fault: the offered rate was not being sustained in that window.
BEHIND_SCHEDULE_MS = 1000.0


def contention_note(env: dict[str, Any], rows: list[dict[str, str]]) -> str:
    """Repetitions whose pre-fault window or host cannot be read as a quiet steady state,
    named with what the run recorded about them; none is dropped from any table."""
    per = (env.get("host_noise") or {}).get("per_repetition") or {}
    try:
        cpus = float(env["comparable"]["host_logical_cpus"])
    except (KeyError, TypeError, ValueError):
        cpus = None
    tag = lambda row: fschema.rep_tag(row["system"], row["fault"], row["repetition"],  # noqa: E731
                                      row.get("idempotence") or "on")
    behind = [row for row in rows if row["status"] == "ok" and (_f(row["p99_before_ms"]) or 0) > BEHIND_SCHEDULE_MS]
    loaded = [row for row in rows if cpus and (per.get(tag(row)) or {}).get("load1_max", 0) > cpus]
    if not behind and not loaded:
        return ""

    def noise(row):
        n = per.get(tag(row)) or {}
        if not n.get("samples"):
            return "no host sample"
        return (f"host load up to {n['load1_max']}, CPU idle down to {n['cpu_idle_pct_min']}%, "
                f"up to {n['docker_rust_builds_max']} `rust:` build containers")

    parts = ["**Pre-fault windows that were not a quiet steady state.** Kept in every table above, and named "
             "here."]
    # A run that records `latency_windows` (#597) selects "before" by acknowledgement time: name that window.
    before = ("p99 of the records acknowledged in the 30 s before"
              if (env.get("comparable") or {}).get("latency_windows") else "30 s-before p99")
    if behind:
        parts.append("In " + "; ".join(
            f"{SHORT[r['system']]} {r['fault']} repetition {r['repetition']} ({before} "
            f"{fmt_ms(float(r['p99_before_ms']))}, steady-state longest gap {fmt_ms(float(r['baseline_max_gap_ms']))}; "
            f"{noise(r)})" for r in behind)
            + " the producer was more than a second behind its schedule before any fault, so the offered rate was "
            "not sustained there and that p99 is queueing, not service latency.")
    if loaded:
        parts.append(f"The host was oversubscribed (one-minute load above its {cpus:g} logical CPUs) during "
                     + ", ".join(f"{SHORT[r['system']]} {r['fault']} repetition {r['repetition']}" for r in loaded)
                     + ": every number from those repetitions carries that contention.")
    return " ".join(parts)


def fmt_summary(s: stats.Summary | None, n_all: int, unit=fmt_ms) -> str:
    if s is None:
        return "no result"
    text = f"{unit(s.median)} ({unit(s.low)} - {unit(s.high)})"
    if s.n < n_all:
        text += f" [{s.n}/{n_all} reps]"
    return text


# --------------------------------------------------------------------------- charts


def timeline_chart(plt, run: fschema.FailoverRun, img_dir: str) -> list[str]:
    from matplotlib.lines import Line2D

    env = run.environment
    cases = run_cases(env)
    systems = run_systems(env)
    bin_ms = int(env["matrix"]["timeline_bin_ms"])
    width_in = 12.0
    height_in = 2.55 * len(cases) + 2.2
    fig, axes = plt.subplots(len(cases), len(systems), figsize=(width_in, height_in), squeeze=False, sharex=True,
                             sharey=True)
    fig.subplots_adjust(left=0.07, right=0.99, top=1 - 1.55 / height_in, bottom=1.05 / height_in, hspace=0.42,
                        wspace=0.05)
    per_second = 1000 / bin_ms
    # The axis stops at a few times the offered rate: the backlog burst after an
    # outage can be 50x the steady rate, and drawn to scale it would flatten the
    # steady state and the outage into the baseline. A clipped burst says so.
    cap = env["matrix"]["offered_rate"] * 8
    for r, (fault, idempotence) in enumerate(cases):
        for c, system in enumerate(systems):
            ax = axes[r][c]
            base._style_axes(ax)
            ax.grid(axis="y")
            style = STYLE[system]
            series: dict[int, list[tuple[float, float]]] = {}
            for point in run.timeline:
                if _in_case(point, system, fault, idempotence):
                    series.setdefault(int(point["repetition"]), []).append(
                        (float(point["t_ms"]) / 1000, int(point["records"]) * per_second))
            peak = 0.0
            for rep in sorted(series):
                xs, ys = zip(*sorted(series[rep]))
                ax.plot(xs, ys, color=style["color"], linewidth=0.9, alpha=0.75, zorder=3, drawstyle="steps-post")
                peak = max(peak, max(ys))
            if peak > cap:
                ax.text(0.99, 0.96, f"bursts clipped; highest {base.compact(peak)}/s", transform=ax.transAxes,
                        ha="right", va="top", fontsize=7, color=base.INK_2)
            ax.axvline(0, color=base.INK, linewidth=1.1, zorder=4)
            ax.text(0.4, 0.96, "fault", transform=ax.get_xaxis_transform(), fontsize=7.5, color=base.INK, va="top")
            if fault == "partition_leader":
                heal = env["matrix"]["heal_after_s"]
                ax.axvline(heal, color=base.INK_2, linewidth=1, linestyle=(0, (4, 3)), zorder=4)
                ax.text(heal + 0.4, 0.96, "healed", transform=ax.get_xaxis_transform(), fontsize=7.5,
                        color=base.INK_2, va="top")
            n_ok = len(series)
            n_all = len(all_rows(run.rows, system, fault, idempotence))
            ax.set_title(f"{SHORT[system]}: {case_label(fault, idempotence)} ({n_ok}/{n_all} repetitions)",
                         loc="left", fontsize=9)
            if not series:
                ax.text(0.5, 0.5, "no ok repetition", transform=ax.transAxes, ha="center", color=base.INK_2)
            if c == 0:
                ax.set_ylabel("records acknowledged / s")
            if r == len(cases) - 1:
                ax.set_xlabel("seconds from the fault")
            ax.yaxis.set_major_formatter(plt.FuncFormatter(lambda v, _p: base._tick(v)))
    axes[0][0].set_ylim(0, cap)
    axes[0][0].set_xlim(env["matrix"]["timeline_from_ms"] / 1000, env["matrix"]["timeline_to_ms"] / 1000)
    handles = [Line2D([], [], color=STYLE[s]["color"], linewidth=1.6, label=STYLE[s]["label"]) for s in systems]
    fig.legend(handles=handles, loc="upper left", ncol=2, fontsize=8.5, handlelength=2,
               bbox_to_anchor=(0.06, 1 - 0.95 / height_in))
    base._header(fig, height_in, "Acknowledgement rate around a leader fault, Apache Kafka vs VTOP",
                 base._wrap(f"One line per repetition, {bin_ms} ms bins, offered "
                            f"{env['matrix']['offered_rate']:,} records/s. A flat zero is the outage; the spike after "
                            "it is the backlog the outage held back. The two systems are driven by DIFFERENT "
                            "clients (VTOP is driven through its native client in this run).", 210))
    text = footer.footer_text(env)
    base._footer(fig, text, 230)
    paths = base._save(fig, img_dir, "kafka-failover-timeline", text)
    plt.close(fig)
    return paths


def box_chart(plt, run: fschema.FailoverRun, img_dir: str) -> list[str]:
    from matplotlib.lines import Line2D

    env = run.environment
    cases = run_cases(env)
    metrics = (("unavailability_ms", "Unavailability window (longest acknowledgement gap)"),
               ("time_to_leader_ms", "Time to new leader (fault to metadata naming it)"))
    width_in, height_in = 12.0, 5.6
    fig, axes = plt.subplots(1, len(metrics), figsize=(width_in, height_in))
    fig.subplots_adjust(left=0.07, right=0.99, top=1 - 1.6 / height_in, bottom=1.35 / height_in, wspace=0.18)
    offsets = {"kafka": -0.17, "vtop": 0.17}
    for ax, (column, title) in zip(axes, metrics):
        base._style_axes(ax)
        ax.set_yscale("log")
        ax.grid(axis="y", which="major")
        low = high = None
        for i, (fault, idempotence) in enumerate(cases):
            for system in run_systems(env):
                style = STYLE[system]
                measured = [_f(row[column]) for row in ok_rows(run.rows, system, fault, idempotence)]
                measured = [v for v in measured if v is not None]
                values = [v for v in measured if v > 0]
                x = i + offsets[system]
                if len(values) < len(measured):
                    ax.text(x, 0.01, f"{len(measured) - len(values)} at <= 0 ms\nnot drawn", ha="center",
                            va="bottom", transform=ax.get_xaxis_transform(), fontsize=6.5, color=base.INK_2)
                if not values:
                    ax.text(x, 0.03, "no\nresult", transform=ax.get_xaxis_transform(), ha="center", fontsize=6.5,
                            color=base.INK_2)
                    continue
                low = min(values) if low is None else min(low, min(values))
                high = max(values) if high is None else max(high, max(values))
                ax.boxplot([values], positions=[x], widths=0.26, whis=(0, 100), showfliers=False,
                           patch_artist=True, manage_ticks=False,
                           boxprops={"facecolor": base.SURFACE, "edgecolor": style["color"], "linewidth": 1.4},
                           medianprops={"color": style["color"], "linewidth": 2.2},
                           whiskerprops={"color": style["color"], "linewidth": 1.1},
                           capprops={"color": style["color"], "linewidth": 1.1})
                spread = [x + (j - (len(values) - 1) / 2) * 0.035 for j in range(len(values))]
                ax.scatter(spread, values, marker=style["marker"], s=22, color=style["color"],
                           edgecolors=base.SURFACE, linewidths=0.8, zorder=4)
                # The label is the median of every measured value, as in the
                # headline table, whether or not each one could be drawn.
                median = stats.median(measured)
                ax.annotate(fmt_ms(median), (x, max(values)), xytext=(0, 5), textcoords="offset points",
                            ha="center", fontsize=7.5, color=base.INK)
        ax.set_xticks(range(len(cases)))
        ax.set_xticklabels([case_label(f, i).replace(" of the leader", "\nof the leader") for f, i in cases],
                           fontsize=8)
        ax.set_xlim(-0.6, len(cases) - 0.4)
        ax.set_title(title, loc="left", fontsize=9)
        ax.set_ylabel("ms (log scale)")
        ax.yaxis.set_major_formatter(plt.FuncFormatter(lambda v, _p: fmt_ms(v)))
        ax.yaxis.set_minor_formatter(plt.NullFormatter())
        if low is not None:
            ax.set_ylim(max(0.5, low / 3), high * 2.5)
    handles = [Line2D([], [], color=STYLE[s]["color"], marker=STYLE[s]["marker"], linewidth=0, markersize=6.5,
                      markeredgecolor=base.SURFACE, label=STYLE[s]["label"]) for s in run_systems(env)]
    fig.legend(handles=handles, loc="upper left", ncol=2, fontsize=8.5, handlelength=1.4,
               bbox_to_anchor=(0.06, 1 - 0.98 / height_in))
    base._header(fig, height_in, "Failover under load: how long the producer waited, Apache Kafka vs VTOP",
                 base._wrap("Box: quartiles; line: median; whiskers: min-max; dots: each repetition (label: median). "
                            + timeouts_phrase(env)
                            + " DIFFERENT clients: the JVM Kafka producer vs VTOP's native producer.", 210))
    text = footer.footer_text(env)
    base._footer(fig, text, 230)
    paths = base._save(fig, img_dir, "kafka-failover-unavailability", text)
    plt.close(fig)
    return paths


# --------------------------------------------------------------------------- report


def write_markdown(run: fschema.FailoverRun, images: dict[str, str], csv_rel: dict[str, str], doc_path: str) -> None:
    import matplotlib

    env = run.environment
    rows = run.rows
    c = env["comparable"]
    m = env["matrix"]
    cells = fschema.is_cell_run(env)
    cases = run_cases(env)
    reps = m.get("repetitions")
    lines: list[str] = []
    add = lines.append
    add("# Failover under load: VTOP vs Apache Kafka, measured")
    add("")
    add("<!-- Generated by benchmarks/kafka_compare/report.py from the committed CSVs. Do not edit by hand: "
        "change the generator or re-run the benchmark. -->")
    add("")
    model = f" ({c['host_model']})" if c.get("host_model") else ""
    where = "in the same Docker Desktop VM" if on_docker_desktop(c) else "on the host's Docker Engine"
    add(f"> **Single host, {c['host_cpu']}{model}, {c['docker_platform']}; indicative, not a "
        f"production benchmark.** Both clusters ran as Linux containers {where}, one at a "
        "time, with identical per-node limits.")
    add("")
    lines.extend(reply_note.lines(reply_note.kafka_tools("failover", env), reply_note.prefix_for(doc_path),
                                  reply_note.rules_href(doc_path)))
    add("[#597](https://github.com/allamiro/vtop-engine/issues/597), part of "
        "[#595](https://github.com/allamiro/vtop-engine/issues/595); charts per "
        "[#600](https://github.com/allamiro/vtop-engine/issues/600). Raw data: "
        f"[`failover.csv`]({csv_rel['failover']}), [`timeline.csv`]({csv_rel['timeline']}) and "
        f"[`environment.json`]({csv_rel['environment']}), run `{env['run_id']}`. Every number below is generated "
        "from those files by `benchmarks/kafka_compare/report.py`.")
    add("")
    add("## How VTOP is driven here: through its native client")
    add("")
    add("The only VTOP topology that fails over by itself is the one the Helm chart renders for a replicated "
        "range: every node a **candidate**, the role following the metadata lease (#284). When this harness was "
        "built (the laptop run of 2026-11-11), a candidate refused the Kafka gateway at startup, as a co-located "
        "node and as a data node alike:")
    add("")
    add("```")
    add(CANDIDATE_GATEWAY_ERROR)
    add("```")
    add("")
    add("So there was then no promoted node for a Kafka client's metadata refresh to find, and the harness "
        "drives VTOP through its native client. The phase-1 static leader could not fail over at all (no lease, "
        "plaintext replica plane).")
    add("")
    add("**That gap is closed since #751 (v0.11.0), but this harness still drives VTOP natively.** A candidate "
        "now serves "
        "the gateway, and live-chaos scenarios 27, 28, 30, 31 and 33 show a stock librdkafka client and the JVM "
        "client of Apache Kafka follow a leader kill with no restart and no configuration change, every "
        "acknowledged record read back once and in order ([the scenarios](../LIVE_CHAOS_VALIDATION.md"
        "#kafka-clients-and-a-failover-751)). With release binaries and the chart's default lease (15 s, renewed "
        "every 5 s, polled every 2 s), four runs each on one GitHub-hosted runner (2 vCPUs, every process on one "
        "host), producers resumed 12.5 s to 13.5 s after the kill under librdkafka and 13.7 s to 15.9 s under the "
        "JVM client, in the split shape and in the co-located `vtop-node node` shape this page's cluster uses "
        "alike, and a consumer group rejoined and read on 13.0 s to 14.4 s after it. Those numbers are one host "
        "and a different client path from the ones below, so they are not comparable with them.")
    add("")
    add("**What was measured here, labelled everywhere:** VTOP's failover through its **native** client "
        "(`vtop-node produce`, driven by `vtop/failover-driver.sh`, which looks the leader up in the range lease "
        "and resumes from the acknowledged floor), against Kafka's failover through its own JVM client. The "
        "clusters are the fair part of the comparison (three nodes each, identical limits, both voters of their "
        "metadata quorum and replicas of the partition); the clients are not the same program, so the numbers "
        "compare two client+cluster paths, not two clusters behind one client.")
    add("")
    add("## Correctness: acknowledged records lost and duplicated")
    add("")
    add("After every repetition the whole partition was read back: Kafka with `kafka-console-consumer.sh` from "
        "offset 0, every acknowledged value compared as text with what was sent; VTOP with `vtop-node verify`, "
        "which checks every visible record byte-exact against the producer's sequence, in order (a duplicate or a "
        "gap fails it).")
    add("")
    add("| system | fault | repetitions read back | acknowledged records lost | duplicates | read-back failures |")
    add("|---|---|---|---|---|---|")
    failures = []
    for system in run_systems(env):
        for fault, idempotence in cases:
            attempted = all_rows(rows, system, fault, idempotence)
            done = [row for row in attempted if row["verify"]]
            lost = sum(int(float(row["acked_lost"])) for row in done if row["acked_lost"])
            dups = sum(int(float(row["duplicates"])) for row in done if row["duplicates"])
            failed = [row for row in done if row["verify"].startswith("FAILED")]
            failures += failed
            # A cell run's denominator is the attempts that were not refused by the selector before any load.
            of = reps if not cells else len([row for row in attempted if row["status"] != "refused"])
            add(f"| {STYLE[system]['label']} | {case_label(fault, idempotence)} | {len(done)} of {of} | "
                f"**{lost}** | **{dups}** | {len(failed)} |")
    add("")
    if cells and any(idempotence == "off" for _, idempotence in cases):
        add("With the producer's idempotence off, a retried batch can be written twice: those cells count "
            "duplicates (#597 metric 5), and a duplicate there is not a failed read-back. A lost acknowledged "
            "record is, in every cell.")
        add("")
    if failures:
        add("**READ-BACK FAILURES (the finding of this run):**")
        add("")
        for row in failures:
            add(f"- {row['system']} / {row['fault']} / repetition {row['repetition']}: `{row['verify']}` "
                f"(evidence under `logs/{evidence_tag(row)}/`)")
        add("")
    else:
        add("Every repetition that reached its read-back found every acknowledged record, once, byte-exact, on "
            "both systems.")
        add("")
    not_ok = [row for row in rows if row["status"] != "ok" and not (cells and row["selector_note"])]
    if not_ok:
        add("Attempts that did not produce a measurement (each is recorded and none counts; its cell was attempted "
            "again until it had its ok repetitions):" if cells else
            "Repetitions that did not produce a measurement (recorded, not retried):")
        add("")
        for row in not_ok:
            add(f"- {row['system']} / {case_key(row['fault'], row['idempotence'] or None)} / repetition "
                f"{row['repetition']}: **{row['status']}**, {row['note']}")
        add("")
    if cells:
        selector = selector_paragraph(rows, cases)
        if selector:
            add(selector)
            add("")
    if cells:
        for line in control_section(run):
            add(line)
    add("## Headline")
    add("")
    add("Median (min - max) over the repetitions that ran, each system at its shipped timeouts." if not cells else
        f"Median (min - max) over the ok repetitions of each cell (at least {fschema.MIN_OK_PER_CELL}), profile "
        f"`{c['profile']}`. {timeouts_phrase(env)}")
    add("")
    add("| fault | system | unavailability window (longest ack gap after the fault) | time to new leader | "
        "p99 latency, 30 s after | p99 latency, "
        "30 s before | client retries (each client's own count, not comparable) | acked lost | duplicates |")
    add("|---|---|---|---|---|---|---|---|---|")
    for fault, idempotence in cases:
        for system in run_systems(env):
            n_all = len(all_rows(rows, system, fault, idempotence))

            def cell(column, unit=fmt_ms, s=system, f=fault, i=idempotence, n=n_all):
                return fmt_summary(summary(rows, s, f, column, i), n, unit)

            add(f"| {case_label(fault, idempotence)} | {SHORT[system]} | {cell('unavailability_ms')} | "
                f"{cell('time_to_leader_ms')} | {cell('p99_after_ms')} | {cell('p99_before_ms')} | "
                f"{cell('retries', fmt_count)} | {cell('acked_lost', fmt_count)} | "
                f"{cell('duplicates', fmt_count)} |")
    add("")
    quiet = [row for row in rows if row["status"] == "ok" and no_outage(row)]
    if quiet:
        add("The unavailability window is the longest gap between acknowledgements after the fault, so a "
            "repetition with no outage still reports one: its longest ordinary gap. In "
            + ", ".join(f"{SHORT[row['system']]} {row['fault']} repetition {row['repetition']} "
                        f"({fmt_ms(float(row['unavailability_ms']))}, starting {fmt_ms(float(row['gap_start_ms']))} "
                        f"after the fault, against a {fmt_ms(float(row['baseline_max_gap_ms']))} steady-state "
                        "longest gap)" for row in quiet)
            + " the gap is within twice the steady-state one or began after a new leader had been named: the "
            "producer saw no outage from the fault, and that value is not a failover time. It is still counted "
            "in the median and range above.")
        add("")
    contention = contention_note(env, rows)
    if contention:
        add(contention)
        add("")
    ab = steady_ab_note(run.run_dir)
    if ab:
        add(ab)
        add("")
    batch_note = vtop_batch_pacing_note(env, rows)
    if batch_note:
        add(batch_note)
        add("")
    add(f"![Unavailability and time to leader]({images['unavailability']})")
    add("")
    add(f"![Acknowledgement rate around the fault]({images['timeline']})")
    add("")
    if cells:
        for line in [*metadata_section(env, rows, cases), *evidence_section(env, rows, cases)]:
            add(line)
    add("## Per repetition")
    add("")
    if not cells:
        add("| system | fault | rep | status | leader | leader was metadata leader | unavailable | gap starts | "
            "steady max gap | to new leader | new leader | p99 after | sent errors | retries | re-routes | "
            "error classes | verify |")
        add("|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|")
    else:
        add("| system | fault | rep | status | leader | controller | node killed | unavailable | gap starts | "
            "steady max gap | to new leader | new leader | p99 after | sent errors | retries | re-routes | "
            "error classes | verify |")
        add("|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|")
    for system in run_systems(env):
        for fault, idempotence in cases:
            for row in sorted(all_rows(rows, system, fault, idempotence), key=lambda r: int(r["repetition"])):
                def ms(column, r=row):
                    value = _f(r[column])
                    return "-" if value is None else fmt_ms(value) if value >= 0 else f"{value:,.0f} ms"
                roles = (f"{row['leader_node'] or '-'} | {row['leader_was_controller'] or '-'}" if not cells else
                         f"{row['leader_node'] or '-'} | {row['controller_node'] or '-'} | "
                         f"{row['faulted_node'] or '-'}")
                add(f"| {SHORT[system]} | {case_key(fault, idempotence)} | {row['repetition']} | {row['status']} | "
                    f"{roles} | "
                    f"{ms('unavailability_ms')} | {ms('gap_start_ms')} | {ms('baseline_max_gap_ms')} | "
                    f"{ms('time_to_leader_ms')} | {row['new_leader_node'] or '-'} | {ms('p99_after_ms')} | "
                    f"{row['send_errors'] or '-'} | {row['retries'] or '-'} | {row['reroutes'] or '-'} | "
                    f"{fmt_classes(row['error_classes']).replace('|', '/')} | {row['verify'] or '-'} |")
    add("")
    add("## Method")
    add("")
    add(method_text(c, cells, m, rows, env).format(rate=m["offered_rate"], total=m["records_per_repetition"],
                              warm=m["warmup_s"],
                              pre=m["pre_s"], post=m["post_s"], heal=m["heal_after_s"], grace=m["stop_grace_s"],
                              batch=m["vtop_batch"], value=m["vtop_value_bytes"], reps=reps,
                              cpus=c["node_limits"]["cpus"], mem=c["node_limits"]["mem_limit"],
                              fs=c["volume_filesystem"]))
    add("")
    add("## Timeouts that decide these numbers (rule 5)")
    add("")
    observed = env.get("observed", {})
    broker = observed.get("kafka_broker_1_config", {})
    producer = observed.get("kafka_producer_config", {})
    t = env["timeouts"]
    add("| system | setting | value | source |")
    add("|---|---|---|---|")
    for key in ("broker.session.timeout.ms", "replica.lag.time.max.ms", "unclean.leader.election.enable"):
        add(f"| Kafka broker | `{key}` | `{broker.get(key, '?')}` | `kafka-configs --describe --all`, broker 1 |")
    for key in ("request.timeout.ms", "delivery.timeout.ms", "retry.backoff.ms", "metadata.max.age.ms",
                "enable.idempotence", "acks", "linger.ms", "metadata.recovery.strategy"):
        add(f"| Kafka client | `{key}` | `{producer.get(key, '?')}` | the producer's own config dump |")
    for key, value in t["vtop_lease"].items():
        if key != "source":
            add(f"| VTOP lease | `{key}` | `{value}` | {t['vtop_lease']['source']} |")
    for key, value in t["vtop_raft"].items():
        if key != "source":
            add(f"| VTOP metadata Raft | `{key}` | `{value}` | {t['vtop_raft']['source']} |")
    for key, value in t["vtop_driver"].items():
        if key == "source":
            continue
        # Runs before the #613 review filed the lease observer's poll under
        # the driver's shared source, which names only the JVM client
        # defaults the request timeout and back-off copy.
        source = LEASE_OBSERVER_SOURCE if key == "lease_observer_poll_ms" else t["vtop_driver"]["source"]
        add(f"| VTOP native driver | `{key}` | `{value}` | {source} |")
    for key, value in t.get("vtop_lease_observer", {}).items():
        if key != "source":
            add(f"| VTOP lease observer | `{key}` | `{value}` | {t['vtop_lease_observer']['source']} |")
    add(f"| both observers | poll interval | `{t['kafka_observer_poll_ms']} ms` | `metadata_probe.py`, "
        "`failover-driver.sh` |")
    add("")
    if c.get("profile", profiles.DEFAULTS) == profiles.DEFAULTS:
        add("No `matched-timeouts` profile was run: these are the shipped defaults, and the failover times follow "
            "from them more than from either mechanism.")
    else:
        add(profile_paragraph(c))
    add("")
    add("## Reading the results")
    add("")
    add(READING if not cells else READING_CELLS)
    add("")
    # Produce attempts the VTOP leader answered with a refusal (rather than a lost
    # connection): the run classed them "produce rejected", later runs by their reason.
    rejected_labels = ("produce rejected", "quorum not reached (Overloaded)")
    refused = [(row, sum(error_classes(row["error_classes"]).get(label, 0) for label in rejected_labels))
               for row in rows if row["system"] == "vtop"]
    refused = [(row, count) for row, count in refused if count]
    if refused:
        add("- **Produce refused by a serving leader.** In " + ", ".join(
            f"{row['fault']} repetition {row['repetition']} ({count} attempts)" for row, count in refused)
            + ", a VTOP leader answered produce attempts with a refusal rather than an acknowledgement. "
            + readback_sentence([row for row, _ in refused])
            + " The driver log of each such repetition (`logs/vtop-<fault>-<rep>/driver.log`) has the exact lines.")
    add("")
    add("## Not measured here")
    add("")
    add(NOT_MEASURED + f"\n- **Single host.** {host_sentence(c)};\n  network partitions are `docker network "
        "disconnect`, not a packet-loss link." if not cells else not_measured_cells(env))
    add("")
    add("## Environment")
    add("")
    add("| | |")
    add("|---|---|")
    for key in ("host_cpu", "host_model", "host_logical_cpus", "host_memory_bytes", "host_os", "docker_platform",
                "docker_server_version", "docker_vm_cpus", "docker_vm_memory_bytes", "docker_vm_kernel",
                "docker_vm_arch", "docker_storage_driver", "volume_filesystem", "kafka_image", "vtop_commit",
                "harness_commit", "vtop_image", "client_kafka", "client_vtop", "client_java", "observer_image",
                "profile"):
        add(f"| `{key}` | `{c.get(key)}` |")
    add(f"| run | `{env['run_id']}`, started {env['started_at']}, finished {env.get('finished_at', '?')} |")
    add(f"| charts | matplotlib {matplotlib.__version__} |")
    add("")
    others = env.get("other_containers_at_start_count")
    if others:
        add(f"{others} unrelated containers were running on the same Docker host when the run started "
            "(`environment.json`, `other_containers_at_start_count`). Both systems shared the VM with them, one "
            "system at a time; they are noise neither system chose, and part of why these are one host's numbers.")
        add("")
    noise = host_noise_paragraph(env)
    if noise:
        add(noise)
        add("")
    with open(doc_path, "w", encoding="utf-8") as handle:
        handle.write("\n".join(lines))


def control_section(run: fschema.FailoverRun) -> list[str]:
    """The no-fault control's table; nothing for a run without one (said under "Not measured here")."""
    if not run.control:
        return []
    lines = ["## No-fault control", "",
             "Before any cell, each system carried the same load under the same timeouts with nothing injected. A "
             "failover here would mean the timeouts are too short for this host, and the run would have stopped. The "
             "counts are how much the leader's epoch and the controller's epoch grew, so a change and a change back "
             "count too. It would have stopped as well for a system acknowledged at under "
             f"{control.SUSTAINED_SHARE:.0%} of the offered rate, or stalled for {control.STALL_MS / 1000:g} s.", "",
             "| system | watched | failovers | new leader epochs | controller elections | acknowledged | longest ack "
             "gap |",
             "|---|---|---|---|---|---|---|"]
    for system in run_systems(run.environment):
        for row in (r for r in run.control if r["system"] == system):
            gap = _f(row["longest_ack_gap_ms"])
            lines.append(f"| {SHORT[system]} | {float(row['seconds']):,.0f} s | **{row['failovers']}** | "
                         f"{row['leader_epochs']} | {row['controller_elections']} | "
                         f"{float(row['acked_per_sec']):,.0f} of {float(row['offered_rate']):,.0f} records/s | "
                         f"{'-' if gap is None else fmt_ms(gap)} |")
    return [*lines, ""]


def metadata_section(env: dict[str, Any], rows: list[dict[str, str]], cases) -> list[str]:
    """#597 metric 6: what the client saw and asked while the leader was gone."""
    window = env["matrix"].get("metadata_window_s")
    if not window:
        return []
    lines = ["## What the client saw (#597 metric 6)", "",
             f"Median (min - max). Metadata refreshes and rebootstraps are counted in the {window} s from the fault; "
             "failed sends and retries over the whole repetition, the time before the fault included. Kafka: metadata "
             "responses the producer took and rebootstraps it made, from its own log. VTOP: the native driver's "
             "lookups of the range lease, one before every produce attempt; it has no rebootstrap. Failed sends: "
             "Kafka, records reported failed to "
             "the application; VTOP, produce attempts that ended early. The two clients count different events, so "
             "read each row against its own system only.", "",
             "| fault | system | metadata refreshes, after the fault | rebootstraps, after the fault | "
             "failed sends, whole repetition | retries, whole repetition |",
             "|---|---|---|---|---|---|"]
    for fault, idempotence in cases:
        for system in run_systems(env):
            ok = ok_rows(rows, system, fault, idempotence)

            cells = []
            for column in ("metadata_refreshes", "rebootstraps", "send_errors", "retries"):
                found = summary(rows, system, fault, column, idempotence)
                cells.append("none exists" if (system, column) == ("vtop", "rebootstraps") else
                             "not counted" if found is None else fmt_summary(found, len(ok), fmt_count))
            lines.append(f"| {case_label(fault, idempotence)} | {SHORT[system]} | " + " | ".join(cells) + " |")
    return [*lines, ""]


def evidence_section(env: dict[str, Any], rows: list[dict[str, str]], cases) -> list[str]:
    """#597 metric 7: what each system can show afterwards about the leader change."""
    if not env["matrix"].get("metadata_window_s"):
        return []
    items = failover_evidence.ITEMS
    lines = ["## Evidence left behind (#597 metric 7)", "",
             "Read back after each repetition whose leader changed: how many of them left each item. Kafka: the "
             "`PARTITION_CHANGE_RECORD` in the KRaft metadata log and the new leader's `leader-epoch-checkpoint`. "
             "VTOP: `vtopctl meta transitions`. Kafka keeps no per-replica answers because its rule needs none: any "
             "in-sync replica may lead. The excerpts are in `logs/<repetition>/transition/`.", "",
             "| fault | system | leader changes | " + " | ".join(failover_evidence.LABELS[i] for i in items) + " |",
             "|---|---|---|" + "---|" * len(items)]
    unread = 0
    for fault, idempotence in cases:
        for system in run_systems(env):
            states = [failover_evidence.parse(row["evidence_flags"])
                      for row in ok_rows(rows, system, fault, idempotence)]
            states = [state for state in states if state]
            counts = []
            for item in items:
                kinds = [state[item] for state in states]
                unread += kinds.count("unread")
                counts.append("-" if not kinds else "not kept, by design" if set(kinds) == {"not-kept"} else
                              f"{kinds.count('present')} of {len(kinds)}"
                              + (f" ({kinds.count('unread')} unread)" if "unread" in kinds else ""))
            lines.append(f"| {case_label(fault, idempotence)} | {SHORT[system]} | {len(states)} | "
                         + " | ".join(counts) + " |")
    lines.append("")
    if unread:
        lines += ["*Unread* means the file or command could not be read, not that the system kept nothing.", ""]
    return lines


def selector_paragraph(rows: list[dict[str, str]], cases: list[tuple[str, str | None]]) -> str:
    """How many attempts per cell the selector refused (#597 plan D4), and the first reason; each is a row."""
    parts = []
    for fault, idempotence in cases:
        for system in SYSTEMS:  # every row the run has, whichever systems it planned
            refused = [row for row in all_rows(rows, system, fault, idempotence) if row["selector_note"]]
            if refused:
                attempts = len(all_rows(rows, system, fault, idempotence))
                parts.append(f"{SHORT[system]} {case_key(fault, idempotence)}: {len(refused)} of {attempts} "
                             f"attempts (first: {refused[0]['selector_note']})")
    if not parts:
        return ""
    return ("**Attempts the selector refused** (the cluster's roles did not allow the cell's kill; each is a "
            "`refused` row in `failover.csv`, and none counts towards a cell's ok rows): " + "; ".join(parts) + ".")


def profile_paragraph(comparable: dict[str, Any]) -> str:
    """The timeout table a non-default profile ran, from what the run recorded (`comparable.profile_params`)."""
    recorded = comparable.get("profile_params") or {}
    table = profiles.Profile(recorded.get("name", comparable["profile"]), recorded.get("budget_ms"),
                             tuple(profiles.Setting(**row) for row in recorded.get("settings") or ()))
    lines = [f"Profile `{table.name}` (`benchmarks/kafka_compare/profiles.py`): one failure-detection budget, "
             f"B = {table.budget_ms:,} ms, rendered into both systems' configs; everything not listed is the "
             "shipped default.", "", "| where | setting | value | from B |", "|---|---|---|---|"]
    lines += [f"| {where} | `{key}` | {value} | {why} |" for where, key, value, why in profiles.table_rows(table)]
    return "\n".join(lines)


def not_measured_cells(env: dict[str, Any]) -> str:
    """What a cell run leaves out, from its own matrix and profile."""
    m = env["matrix"]
    missing = [f"{SCENARIO_IDS[f]} ({FAULT_LABELS[f]})" for f in SCENARIO_IDS if f not in m["faults"]]
    other = [p for p in profiles.PROFILES if p != env["comparable"].get("profile")]
    items = ["- **The Kafka client path on VTOP:** this harness drives VTOP through its native client; no VTOP "
             "number on this page is a Kafka client's."]
    if missing:
        items.append("- **Cells not in this run:** " + ", ".join(missing) + ".")
    items.append(f"- **Profile {', '.join(f'`{p}`' for p in other)}:** one profile per run; this run is "
                 f"`{env['comparable'].get('profile')}`.")
    if "vtop" in m["systems"]:
        items.append("- **VTOP with idempotence off:** the native driver resumes one producer identity, so it has "
                     "no idempotence-off cell.")
    if not m.get("metadata_window_s"):
        items.append("- **Client metadata refreshes and evidence left behind** (#597 metrics 6 and 7): their columns "
                     "are empty in this run.")
    if not m.get("control_seconds"):
        items.append("- **A no-fault control:** this run did not first watch the clusters with nothing injected, so it "
                     "does not show that its timeouts cause no failover by themselves.")
    if "partition_leader" in m["faults"] and partition_method(env) == partition.NETWORK_DISCONNECT:
        items.append("- **Partitions by packet loss:** `partition_leader` is `docker network disconnect`, which also "
                     "removes the node from the network's DNS.")
    items.append(f"- **More than one host.** {host_sentence(env['comparable'])}, so no number here includes a "
                 "network between machines.")
    return "\n".join(items)


def host_noise_paragraph(env: dict[str, Any]) -> str:
    """The host contention the run recorded (environment.json `host_noise`), if it recorded any."""
    noise = env.get("host_noise") or {}
    run = noise.get("run") or {}
    if not run.get("samples"):
        return ""
    per = noise.get("per_repetition") or {}
    busiest = sorted(((s.get("load1_max", 0), tag) for tag, s in per.items() if s.get("samples")), reverse=True)[:3]
    lima = run.get("lima_running_seen") or []
    idle = (f"; CPU idle {run['cpu_idle_pct_mean']}% on average, {run['cpu_idle_pct_min']}% at the lowest"
            if run.get("cpu_idle_pct_mean") is not None else "")
    return (f"**Host contention, recorded, not removed.** The host was shared and nothing was stopped. Sampled "
            f"every {noise['interval_s']} s ({run['samples']} samples, `{noise['file']}`): one-minute load average "
            f"{run['load1_mean']} on average and {run['load1_max']} at the highest, on "
            f"{env['comparable']['host_logical_cpus']} logical CPUs{idle}; up to {run['docker_other_max']} Docker "
            f"containers besides this benchmark's, of them up to {run['docker_rust_builds_max']} `rust:` build "
            "containers; Lima VMs running: " + (", ".join(f"`{name}`" for name in lima) if lima else "none")
            + ". Each repetition's own summary is in `environment.json` (`host_noise.per_repetition`)"
            + ("; the highest load maxima were in " + ", ".join(f"{tag} ({load})" for load, tag in busiest)
               if busiest else "") + ".")


def steady_ab_note(run_dir: str) -> str:
    """The steady-state A/B committed beside the run (`steady-ab/`, made by steady_ab.py), if any:
    each node image's longest gap, schedule p99 and round-trip p99, and whether each image's worst
    gap came in its own busiest round. Numbers only; the reader draws the comparison."""
    path = os.path.join(run_dir, "steady-ab", "ab.csv")
    if not os.path.isfile(path):
        return ""
    with open(path, newline="", encoding="utf-8") as handle:
        runs = [r for r in csv.DictReader(handle) if r["max_gap_ms"]]
    with open(os.path.join(run_dir, "steady-ab", "environment.json"), encoding="utf-8") as handle:
        ab_env = json.load(handle)
    if not runs:
        return ""

    def spread(engine, column):
        values = [float(r[column]) for r in runs if r["engine"] == engine]
        return f"{fmt_ms(stats.median(values))} ({fmt_ms(min(values))} - {fmt_ms(max(values))})"

    engines = sorted({r["engine"] for r in runs})
    worst = []
    for engine in engines:
        mine = [r for r in runs if r["engine"] == engine]
        by_gap = max(mine, key=lambda r: float(r["max_gap_ms"]))
        by_load = max(mine, key=lambda r: float(r["load1_max"] or 0))
        if by_gap is by_load:
            worst.append(f"{engine} {fmt_ms(float(by_gap['max_gap_ms']))} at load {by_gap['load1_max']}")
    images = "; ".join(f"{e} = `{ab_env['engines'][e]['image']}`" for e in engines)
    rounds = max(int(r["round"]) for r in runs)
    text = (f"**Steady-state A/B, no faults** (`steady-ab/`, made by `steady_ab.py`: {images}; interleaved over "
            f"{rounds} rounds, one client image `{ab_env['client_image']}`, {ab_env['rate']:,} records/s, "
            f"{ab_env['seconds']} s per run). Median (min - max) per image: longest ack gap "
            + ", ".join(f"{e} {spread(e, 'max_gap_ms')}" for e in engines)
            + "; schedule p99 " + ", ".join(f"{e} {spread(e, 'lat_p99_ms')}" for e in engines)
            + "; batch round-trip p99 " + ", ".join(f"{e} {spread(e, 'rtt_p99_ms')}" for e in engines) + ".")
    if len(worst) == len(engines):
        text += (" Each image's longest gap came in its own busiest round (" + "; ".join(worst)
                 + "); per-run host noise is in `steady-ab/ab.csv`.")
    return text


def _sentence(text: str) -> str:
    return text[:1].upper() + text[1:] + "."


def vtop_batch_pacing_note(env: dict[str, Any], rows: list[dict[str, str]]) -> str:
    """The run's VTOP latency caveats, for the producer timing faults the #613 review found.

    Until then, `vtop-node produce --rate` (1) sent a batch when its FIRST record was due, so
    the batch's other records left before their scheduled time and a latency taken from each
    record's schedule came out short by up to (batch - 1) / rate; and (2) stamped each
    acknowledgement in its ack log only after fsyncing the acked-floor file, which adds that
    local fsync to every latency and gap. A run whose environment records the fixed behaviour
    (`vtop_pacing: last-record-due`, `vtop_ack_stamp: on-answer`) carries no caveat for it.
    """
    c = env.get("comparable", {})
    early = c.get("vtop_pacing") != "last-record-due"
    late = c.get("vtop_ack_stamp") != "on-answer"
    vtop = [row for row in rows if row["system"] == "vtop" and row["status"] == "ok"]
    if not vtop or not (early or late):
        return ""
    m = env["matrix"]
    early_ms = (int(m["vtop_batch"]) - 1) / int(m["offered_rate"]) * 1000
    before = max(float(row["p99_before_ms"]) for row in vtop)
    after = min(float(row["p99_after_ms"]) for row in vtop)
    causes = []
    if early:
        causes.append(f"its producer (`vtop-node produce --rate`, batches of {m['vtop_batch']}) sent each batch "
                      f"when the batch's FIRST record was due, so the other records left up to {early_ms:.1f} ms "
                      "before their scheduled send time, which makes a latency measured from the schedule short "
                      "by up to that much")
    if late:
        causes.append("it stamped each acknowledgement only after fsyncing its acked-floor file to the bind-mounted "
                      "output directory, which makes every latency long by that fsync, a time this run did not "
                      "record")
    return ("**VTOP's latency in this run is off in a way the run cannot correct.** "
            + _sentence("; and ".join(causes)) + " "
            # Only the early send has a known size; the fsync was never timed.
            + (f"The early send alone (up to {early_ms:.1f} ms) is not small against VTOP's 30 s-before p99 "
               f"(at most {fmt_ms(before)} here)" if early else
               "The fsync's effect cannot be quantified from this run")
            + (", and the fsync's effect cannot be quantified" if early and late else "")
            + ", so that column is not comparable with Kafka's. "
            + (f"Against its 30 s-after p99 (at least {fmt_ms(after)} here) the early send is small. " if early
               else "")
            + "The unavailability window and the time to new leader do not use the schedule"
            + (" (the window's ends can each move by one fsync)" if late else "")
            + ". The producer has been fixed; a VTOP p99 before that is comparable needs a re-run.")


METHOD = """\
- **Clusters (rule 1).** Kafka: three combined broker+controller nodes in KRaft mode
  (`compose.kafka.yml`), the topic created with one partition, RF=3, `min.insync.replicas=2`. VTOP: three
  co-located nodes, each a metadata Raft voter and a candidate replica of one range
  (`compose.vtop-ha.yml`, `vtop/ha-node-*.yaml`), quorum acknowledgement (2 of 3), TLS on every plane
  (promotion is refused on a plaintext replica plane); Kafka's listeners are PLAINTEXT, as `compose.kafka.yml`
  ships them, so the VTOP side also pays TLS handshakes on every reconnect. Every node {cpus} CPUs, {mem}, no
  swap, a named volume on `{fs}`. Each repetition starts from empty volumes, one system at a time.
- **Load.** {rate:,} records/s offered for {total:,} records, `acks=all`, one partition, one producer. The
  rate is well under both systems' saturation (phase 1: about 24K records/s for VTOP at 100 B through the
  gateway; its native client reached about 16K records/s closed-loop in batches of {batch} while this
  benchmark was built), so neither cluster recovers from a full queue. Kafka:
  `kafka-verifiable-producer.sh --throughput {rate} --acks -1`, bootstrapped at all three brokers, idempotent
  and every timeout at the client's default; its records are the decimal sequence numbers (1-6 bytes, no
  key). VTOP: `vtop-node produce --rate {rate}` in batches of {batch} records (8-byte key, {value}-byte value),
  one producer identity for the run, `--request-timeout-ms 30000` and a 100 ms back-off (the JVM client's
  `request.timeout.ms` and `retry.backoff.ms` defaults). The driver looks the leader up in the range lease
  only when a produce ends, the way the JVM client refreshes metadata on an error; both schedules are anchored
  for the whole run, so what an outage held back is sent as a backlog afterwards.
- **Timeline.** {warm} s warm-up, {pre} s "before" window, the fault, {post} s "after". Faults, on the
  partition's leader (Kafka: the broker all three name as leader, ISR full; VTOP: the lease holder):
  `kill9_leader` = `docker kill --signal KILL`; `stop_leader` = `docker stop -t {grace}` (SIGTERM: Kafka's
  controlled shutdown, VTOP's orderly shutdown that releases the lease); `partition_leader` =
  `docker network disconnect`, reconnected after {heal} s. A killed or stopped node stays down for the rest
  of the repetition.
- **Measurements.** *Unavailability window*: the longest gap between consecutive acknowledgements that ends
  after the fault (for a crash, the last ack before the fault to the first after; it also catches an outage
  that starts after the signal, as an orderly stop's does). *Steady max gap*: the longest such gap in the 30 s
  before the fault, for scale. *Time to new leader*: fault to the first observation naming another leader:
  Kafka, any broker's Metadata answer (`metadata_probe.py`, each broker every 100 ms); VTOP, the range lease
  read every 100 ms. *Latency*: acknowledgement time minus the record's intended send time on the fixed-rate
  schedule (no coordinated omission), p99 of the records due in the 30 s after the fault vs the 30 s before.
  *Retries*: Kafka, the producer's logged retried requests; VTOP, produce attempts after the first.
  Timestamps are the Docker VM's clock (producer, observers); the fault is stamped on the host and moved onto
  that clock by a per-repetition `docker exec date` probe, whose half-width is recorded
  (`clock_uncertainty_ms`).
- **Repetition (rule 7).** {reps} repetitions per (system, fault), Kafka and VTOP alternating; median and
  min-max reported, every repetition listed. A repetition that failed is a row, not a retry."""

# The latency sentence of METHOD for a run that records `latency_windows` (#597): "before" is selected by
# acknowledgement time, "after" holds what the fault delayed. A run without the key keeps the old sentence.
METHOD_WINDOWS_BY_SCHEDULE = ("schedule (no coordinated omission), p99 of the records due in the 30 s after the "
                              "fault vs the 30 s before.")
METHOD_WINDOWS_BY_ACK = """\
schedule (no coordinated omission). p99 before: the records acknowledged in the {pre} s before the fault;
  p99 after: the records acknowledged at or after the fault and due before 30 s after it. A record due before
  the fault but acknowledged after it (in flight, or held back by a producer behind its schedule) counts after,
  not before."""


# The repetition sentence of METHOD for a cell run: an ok-row floor per cell rather than a fixed count, and which
# node each fault hits. `{reps}` is not used there; the floor is a constant of the schema.
METHOD_REPETITION_FIXED = """\
- **Repetition (rule 7).** {reps} repetitions per (system, fault), Kafka and VTOP alternating; median and
  min-max reported, every repetition listed. A repetition that failed is a row, not a retry."""
METHOD_REPETITION_CELLS = f"""\
- **Cells (rule 7).** A cell is (system, fault, profile, idempotence). Each is attempted until it has
  {fschema.MIN_OK_PER_CELL} ok repetitions, Kafka and VTOP alternating, at most the attempts the matrix records;
  a cell under {fschema.MIN_OK_PER_CELL} ok repetitions is refused and nothing is drawn. Median and min-max over
  the ok repetitions; every attempt is listed. Which node a fault hits (the "controller": Kafka's active KRaft
  controller, VTOP's metadata Raft leader): F1 `kill9_leader`, the partition leader when it is not the
  controller; F1c `kill9_leader_controller`, the partition leader when it is; F2 `kill9_controller`, the
  controller when it does not lead the partition; F5 `kill9_follower`, the lowest-numbered node that is
  neither; F3 and F4 the partition leader. An attempt whose roles do not allow its kill is a `refused` row and
  does not count."""


METHOD_CLOCK_VM = """\
  Timestamps are the Docker VM's clock (producer, observers); the fault is stamped on the host and moved onto
  that clock by a per-repetition"""
METHOD_CLOCK_HOST = """\
  Timestamps are the containers' clock (producer, observers), which without a VM is the host's own; the fault
  is stamped on the host and moved onto that clock by a per-repetition"""
METHOD_RATE_FIRST = """The
  rate is well under both systems' saturation (phase 1: about 24K records/s for VTOP at 100 B through the
  gateway; its native client reached about 16K records/s closed-loop in batches of {batch} while this
  benchmark was built), so neither cluster recovers from a full queue."""
METHOD_PARTITION_DISCONNECT = """`partition_leader` =
  `docker network disconnect`, reconnected after {heal} s."""
METHOD_TIMEOUTS_KAFKA = "idempotent\n  and every timeout at the client's default"
METHOD_TIMEOUTS_VTOP = "`--request-timeout-ms 30000`"
METHOD_CONNECT = """and a 100 ms back-off (the JVM client's
  `request.timeout.ms` and `retry.backoff.ms` defaults)."""


def _swap(text: str, old: str, new: str) -> str:
    if old not in text:
        raise AssertionError(f"METHOD no longer holds the sentence method_text replaces: {old[:60]!r}")
    return text.replace(old, new.replace("{", "{{").replace("}", "}}"))


METHOD_CLOCK_PROBED = """`docker exec date` probe, whose half-width is recorded
  (`clock_uncertainty_ms`)."""
METHOD_CLOCK_SHARED = """\
  Timestamps are the host's clock throughout (producer, observers and the fault): the containers of a Linux
  daemon read it, so no correction is applied."""
METHOD_NO_QUEUE = ", so neither cluster recovers from a full queue."
METHOD_LOOKUP = """The driver looks the leader up in the range lease
  only when a produce ends, the way the JVM client refreshes metadata on an error;"""


def clock_text(comparable: dict[str, Any], rows: list[dict[str, str]]) -> tuple[str, str]:
    """(METHOD's clock sentence, what stands there for this run). On native Linux the containers read the host's
    clock; the first runs there still moved the fault by the probe's own delay, and their page says by how much."""
    old = METHOD_CLOCK_VM + " " + METHOD_CLOCK_PROBED
    if comparable.get("clock") == "shared":
        return old, METHOD_CLOCK_SHARED
    new = METHOD_CLOCK_HOST + "\n  " + METHOD_CLOCK_PROBED
    offsets = [value for value in (_f(row.get("clock_offset_ms", "")) for row in rows) if value is not None]
    if offsets:
        new += (f" On this host the two are one clock, so the correction ({min(offsets):.0f} to {max(offsets):.0f} "
                "ms)\n  is the probe's own delay: every time to new leader here reads that much too short, on both "
                "systems. The\n  unavailability window does not use it.")
    return old, new


def method_text(comparable: dict[str, Any], cells: bool = False, matrix: dict[str, Any] | None = None,
                rows: list[dict[str, str]] | None = None, env: dict[str, Any] | None = None) -> str:
    text = METHOD
    if not on_docker_desktop(comparable) and comparable.get("docker_platform"):
        text = _swap(text, *clock_text(comparable, rows or []))
    if any((_f(row["p99_before_ms"]) or 0) > BEHIND_SCHEDULE_MS for row in rows or [] if row["status"] == "ok") \
            and not (cells and matrix and matrix.get("metadata_window_s")):
        text = _swap(text, METHOD_NO_QUEUE, ". That did not hold in this run for the\n  repetitions named above "
                     "as behind their schedule before the fault: their numbers include a queue.")
    if "timeout 2 vtopctl" in ((env or {}).get("configs") or {}).get("vtop_driver", ""):
        text = _swap(text, METHOD_LOOKUP, """The driver looks the leader up in the range lease
  only when a produce ends, the way the JVM client refreshes metadata on an error. In this run it asked the
  three metadata voters one after another and waited up to 2 s for one that did not answer, so when that voter was
  the faulted node up to 2 s of VTOP's outage, and of its time to new leader, can be the driver's own wait;
 """)
    if cells and matrix is not None and matrix.get("metadata_window_s"):
        # A run by the harness that records them: the rate's source, how the partition was made, the connect bound.
        text = _swap(text, METHOD_RATE_FIRST, failover_rate.sentence(matrix))
        copied = "`request.timeout.ms`, `retry.backoff.ms` and\n  `socket.connection.setup.timeout.ms`"
        if comparable.get("profile", profiles.DEFAULTS) != profiles.DEFAULTS:
            copied = "`retry.backoff.ms` and `socket.connection.setup.timeout.ms`"
            text = _swap(text, METHOD_TIMEOUTS_KAFKA, "idempotent\n  and its timeouts from the profile table below")
            text = _swap(text, METHOD_TIMEOUTS_VTOP, "its request timeout from the same table")
        if matrix.get("partition_method") == partition.IPTABLES:
            text = _swap(text, METHOD_PARTITION_DISCONNECT, "`partition_leader` =\n  " + partition.TEXT[
                partition.IPTABLES] + f", healed after {matrix['heal_after_s']} s.")
        text = _swap(text, METHOD_CONNECT, f"""with a 100 ms back-off and a 10 s
  limit on opening a connection (the JVM client's defaults for {copied}). Both clients name all three brokers or
  voters.""")
        text = _swap(text, METHOD_LOOKUP, """The driver looks the leader up in the range lease only when a
  produce ends, the way the JVM client refreshes metadata on an error: it asks the three voters at once and takes
  the first answer, waiting at most 0.5 s for each, as the Kafka observer waits for a broker;""")
    if comparable.get("latency_windows"):
        if METHOD_WINDOWS_BY_SCHEDULE not in METHOD:
            raise AssertionError("METHOD no longer holds the latency sentence that method_text replaces")
        text = text.replace(METHOD_WINDOWS_BY_SCHEDULE, METHOD_WINDOWS_BY_ACK)
    if cells:
        if METHOD_REPETITION_FIXED not in text:
            raise AssertionError("METHOD no longer holds the repetition sentence that method_text replaces")
        text = text.replace(METHOD_REPETITION_FIXED, METHOD_REPETITION_CELLS.replace("{", "{{").replace("}", "}}"))
    return text


READING = """\
- **Crash (`kill -9`).** Both systems wait out a timeout before anything else can happen. Kafka's controller
  fences the dead broker after `broker.session.timeout.ms` (9 s) and elects a leader from the ISR; the client
  finds it on its next metadata refresh. VTOP's survivors cannot take the range until the dead holder's lease
  expires (15 s), then the winner fences the replicas at a new epoch and establishes the committed boundary
  from a quorum before serving. The node logs of every VTOP crash repetition (`logs/vtop-kill9_leader-*/`)
  show three steps after the fault, in order: (1) the lease lapses and a survivor is granted it (the time-to-
  leader column; the dead holder's last renewal sets how much of the 15 s remains); (2) the first promotion
  attempt is refused with `too few replicas could confirm the committed boundary ... answered=1 required=2`,
  because the other survivor has not yet adopted the new epoch from its own lease poll (2 s), and the retry
  succeeds (`verified promotion`); (3) **`range lease held` is followed about 10 s later by
  `data_node_role_changed role=leader`**: on taking the range, a candidate waits up to 10 s for a replica
  stream to EVERY peer before it serves (`crates/vtop-node/src/data_node.rs`, the wait before
  `LocalBroker::with_replication` in the candidate's leader build), and after a crash one peer is the dead
  node, so the full 10 s always elapses although a quorum (itself plus the live follower) is already
  there. Step 3 is a third or more of every VTOP crash window here and is not a safety requirement;
  waiting for a quorum of streams instead of all of them would remove it. Kafka has no counterpart: its
  window is the 9 s session timeout plus the election and the client's metadata refresh. Part of the
  remaining difference is 9 s vs 15 s, i.e. configuration; a matched-timeouts profile would separate the two.
- **Orderly stop.** Kafka's controlled shutdown moves leadership before the broker exits. VTOP releases its
  lease on SIGTERM (#280; the node logs `range lease released for shutdown`), so a survivor acquires it
  within its next lease poll instead of waiting out the expiry, which is why its time to new leader is short.
  The same two steps as after a crash then follow (a refused first promotion attempt, then the ~10 s wait for
  a replica stream to the node that has just stopped), so the producer's window is much longer than the
  leader handover itself.
- **Partition.** The isolated leader cannot be told it is deposed. Kafka's controller fences it after the
  session timeout and elects another leader, but the JVM producer holds its in-flight request to the isolated
  broker until `request.timeout.ms` (30 s) before it refreshes metadata; VTOP's isolated holder cannot renew its
  lease, and the native driver also waits out its 30 s request timeout. In both, the client's request timeout,
  not the cluster's election, sets the window.
- **What VTOP's promotion adds** (verified boundary, fenced epochs, the transition record in metadata) costs
  little time next to the lease expiry; it is why no acknowledged record may be lost, and the read-back table
  above is the evidence for this run. Issue #611 (a promotion could truncate a quorum-acknowledged record a
  replica held and the candidate lacked) was confirmed by a deterministic test and fixed in #616 (commit
  1c6ab48); an engine whose `vtop_commit` (below) descends from it has the fix. The read-backs here are
  evidence for this run only, not a proof that no such path remains.
- **The clients differ.** The JVM producer buffers records while it has no leader and sends them as soon as
  metadata names one; the native driver re-reads the lease only after its produce ends (connection lost,
  refused, or a 30 s request timeout). Part of every VTOP window is that client's behaviour, not the cluster's."""

READING_CELLS = """\
- **What each cell isolates.** F1 and F2 separate the two roles a co-located process can hold: F1 takes the
  partition's leader away and leaves the metadata quorum its leader, F2 the reverse; F1c takes both at once.
  F5 takes neither, so it shows what losing a replica costs the producer while the leader stays.
- **Where the two acknowledgement rules differ.** A Kafka `acks=all` produce waits for every replica in the ISR,
  and a dead follower leaves the ISR only after `replica.lag.time.max.ms`; a VTOP produce is acknowledged at 2
  of 3 replicas. F5 is the cell where that difference is measured, not assumed.
- **Time to new leader** is empty, with a note, when the partition's leader did not change (F2 and F5 usually):
  the observer saw no other leader during the run."""

NOT_MEASURED = """\
- **The Kafka client path on VTOP** (see how VTOP is driven, above): this harness still drives VTOP through \
its native client after #751 closed the gap. No VTOP number on this page is a Kafka client's.
- **#597's other faults:** `kill -9` of the metadata leader alone (F2) and of a follower (F5). In both
  co-located clusters the partition leader is often also the metadata leader; the per-repetition table says
  when it was.
- **`matched-timeouts` profile** and the idempotent producer turned off (#597 metric 5 asks for both).
- **Ten kills per cell** (#595 rule 7 for failover): this run has the repetitions its matrix records.
- **Evidence left behind** (#597 metric 7): VTOP's transition record is not read back here."""


def build(run_dir: str, img_dir: str, doc_path: str, setup_matplotlib) -> list[str]:
    run = fschema.load_failover_run(run_dir)  # raises ReportRefused before anything is written
    plt = setup_matplotlib()
    os.makedirs(img_dir, exist_ok=True)
    os.makedirs(os.path.dirname(os.path.abspath(doc_path)), exist_ok=True)
    written = []
    written += box_chart(plt, run, img_dir)
    written += timeline_chart(plt, run, img_dir)
    doc_dir = os.path.dirname(os.path.abspath(doc_path))
    images = {key: os.path.relpath(os.path.join(img_dir, f"kafka-failover-{key}.png"), doc_dir)
              for key in ("unavailability", "timeline")}
    rel = {name: os.path.relpath(os.path.join(run_dir, f"{name}.{ext}"), doc_dir)
           for name, ext in (("failover", "csv"), ("timeline", "csv"), ("environment", "json"))}
    write_markdown(run, images, rel, doc_path)
    written.append(doc_path)
    return written
