#!/usr/bin/env python3
"""Charts and report for the VTOP vs Apache Kafka comparison (#600), from one run's CSV.

    python3 benchmarks/kafka_compare/report.py benchmarks/kafka_compare/results/<run-id>

Reads `results.csv` and `environment.json`, refuses (exit 2, the reason on
stderr) a missing, partial or mixed-environment run (#595 rule 9), and writes
PNG + SVG charts to docs/benchmarks/img/ and docs/benchmarks/kafka-comparison.md.
Every measured number in them (tables, charts, ratios) comes from the CSV; the
run's conditions (machine, limits, images, commit, matrix, dates) come from
environment.json. None is typed here.

A failover run (#597; its directory holds `failover.csv`) is handed to
failover_report.py, which writes docs/benchmarks/kafka-failover.md under the
same rules. A crash run (#599; `crash.csv`) is handed to crash_report.py, which
writes docs/benchmarks/kafka-crash.md. A run whose directory holds a
`report.json` writes its page and images where that file says (run_outputs.py),
so a second run of a kind can sit beside the first.

Output is deterministic for a given CSV, environment.json and matplotlib
version: fixed rcParams, a fixed SVG hash salt, and no timestamps or software
banners in the metadata.
"""
from __future__ import annotations

import argparse
import os
import sys
from typing import Any, NamedTuple

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))

from kafka_compare import colours, footer, reply_note, run_outputs, schema, stats  # noqa: E402

REPO = os.path.dirname(os.path.dirname(HERE))
DEFAULT_IMG_DIR = os.path.join(REPO, "docs", "benchmarks", "img")
DEFAULT_DOC = os.path.join(REPO, "docs", "benchmarks", "kafka-comparison.md")
DEFAULT_FAILOVER_DOC = os.path.join(REPO, "docs", "benchmarks", "kafka-failover.md")
DEFAULT_CRASH_DOC = os.path.join(REPO, "docs", "benchmarks", "kafka-crash.md")
IMG_ROOT = "docs/benchmarks/img"

# One colour per system in every chart, from the registry in colours.py
# (categorical slots 1 and 2, blue and orange, validated for CVD separation
# and contrast; never red vs green). The images carry their own light
# surface, so the hue is the same wherever the page puts them (light or dark
# mode).
SYSTEM_STYLE = {
    "kafka": {"label": "Apache Kafka", "color": colours.colour("kafka", "light"), "marker": "o", "hatch": ""},
    "vtop": {"label": "VTOP (Kafka gateway)", "color": colours.colour("vtop", "light"), "marker": "s", "hatch": ""},
}


class Series(NamedTuple):
    """One thing a chart draws and a table lists: Kafka, or VTOP at one `group_commit` setting.

    A run that did not vary group commit has the two series it always had. One that did (#752) has
    Kafka and one VTOP series per setting. Both VTOP series take VTOP's one validated colour
    (colours.py has two validated slots, and a third system needs its own): `off` is told apart from
    `on` by a hatched bar, a diamond marker and a dashed line, never by colour alone."""

    system: str
    group_commit: str  # "" for Kafka and for a run without the axis
    label: str
    short: str  # in a chart's "no result" note
    color: str
    marker: str
    hatch: str
    linestyle: str


GROUP_COMMIT_STYLE = {"off": {"marker": "D", "hatch": "////", "linestyle": "--"},
                      "on": {"marker": "s", "hatch": "", "linestyle": "-"}}


def series_for(env: dict[str, Any]) -> list[Series]:
    """The series of the run `env` describes, Kafka first."""
    kafka, vtop = SYSTEM_STYLE["kafka"], SYSTEM_STYLE["vtop"]
    out = [Series("kafka", "", kafka["label"], "Kafka", kafka["color"], kafka["marker"], kafka["hatch"], "-")]
    settings = env["matrix"].get("group_commits") or []
    if not settings:
        return out + [Series("vtop", "", vtop["label"], "VTOP", vtop["color"], vtop["marker"], vtop["hatch"], "-")]
    for setting in settings:
        style = GROUP_COMMIT_STYLE[setting]
        out.append(Series("vtop", setting, f"VTOP, group commit {setting}", f"gc {setting}", vtop["color"],
                          style["marker"], style["hatch"], style["linestyle"]))
    return out


def _vtop_series(series: list[Series]) -> list[Series]:
    return [ser for ser in series if ser.system == "vtop"]


def _offsets(count: int, step: float) -> list[float]:
    """Positions of `count` side-by-side marks about 0, `step` apart."""
    return [(index - (count - 1) / 2) * step for index in range(count)]


def series_note(series: list[Series]) -> str:
    """One sentence for a chart's subtitle saying how the settings are told apart; empty when there is only the
    one VTOP series."""
    settings = [ser.group_commit for ser in _vtop_series(series) if ser.group_commit]
    if len(settings) < 2:
        return ""
    return (" VTOP is drawn at each group commit setting (#752), in its one colour: off hatched or dashed, with "
            "diamond markers; on solid, with square markers.")


def _legend_patch_style(ser: Series) -> dict[str, Any]:
    """A legend swatch matching the bar: a hatched series sets face and edge apart, which `color=` would override."""
    if ser.hatch:
        return {"facecolor": ser.color, "linewidth": 0, **_bar_style(ser)}
    return {"color": ser.color}


def _bar_style(ser: Series) -> dict[str, Any]:
    """Extra bar arguments: a hatch in the surface colour, for the series that has one."""
    return {"hatch": ser.hatch, "edgecolor": SURFACE} if ser.hatch else {}


SURFACE = colours.SURFACES["docs"]
INK = "#0b0b0b"
INK_2 = "#52514e"
GRID = "#e2e1dc"
PERCENTILES = (("lat_p50_ms", "p50"), ("lat_p95_ms", "p95"), ("lat_p99_ms", "p99"), ("lat_p999_ms", "p99.9"))
# The perf tool reports percentiles in whole milliseconds; a 0 is "under 1 ms"
# and is drawn at this floor on the log axis rather than dropped.
LOG_FLOOR_MS = 0.5

GATEWAY_GAPS = (
    ("CreateTopics", "kafka-topics.sh --create",
     "UnsupportedVersionException: The node does not support CREATE_TOPICS",
     "The VTOP topic is the range in the node config; Kafka's is created by run.py with kafka-topics.sh."),
    ("DescribeConfigs", "kafka-topics.sh --describe",
     "UnsupportedVersionException: The node does not support DESCRIBE_CONFIGS",
     "Not needed by the perf tools; the topic layout is recorded from the node config instead."),
    ("OffsetCommit (no metadata plane)", "kafka-consumer-perf-test.sh with auto-commit on",
     "Offset commit failed on partition bench-0 at offset <n>: The message format version on the broker "
     "does not support the request (gateway: \"kafka OffsetCommit refused: this gateway has no durable offset "
     "store\")",
     "enable.auto.commit=false for BOTH systems; reads are measured, commits are not."),
    ("Compressed batches", "producer with compression.type=zstd",
     "UnsupportedCompressionTypeException: batch 0: record batch is compressed (codec 4), which this gateway "
     "does not decompress",
     "compression.type=none for both systems; compression is out of phase 1."),
    ("Gateway on followers", "vtop-node with a `kafka` block on a follower",
     "the node refuses a kafka block on any role but leader or standalone (the gateway is served by a leader or "
     "standalone only)",
     "The gateway runs on the range's leader only; one partition means one gateway."),
)


# ----------------------------------------------------------------------------- data


def _float(row: dict[str, str], column: str) -> float:
    return float(row[column])


def _all_sustained(selected: list[dict[str, str]]) -> bool:
    """Whether the offered rate held in EVERY repetition of the cell.

    A failed or refused repetition did not hold it either, so it counts
    against the cell rather than dropping out of the judgement.
    """
    return bool(selected) and all(row["status"] == "ok" and row.get("sustained") == "true" for row in selected)


def cell_summary(rows: list[dict[str, str]], system: str, mode: str, size: int, column: str,
                 load_pct: int | None = None, group_commit: str | None = None) -> dict[str, Any]:
    """Median/min/max of `column` over the ok repetitions, plus what did not run.

    `group_commit` selects VTOP's setting (`""` for a row with none); left out, every row of the system is
    taken, which is refused when they hold more than one setting: a median over `off` and `on` together
    describes neither."""
    criteria: dict[str, Any] = {"system": system, "mode": mode, "record_size": size}
    if load_pct is not None:
        criteria["load_pct"] = load_pct
    if group_commit is not None:
        criteria["group_commit"] = group_commit
    selected = schema.select(rows, **criteria)
    if group_commit is None and len({row["group_commit"] for row in selected}) > 1:
        raise schema.ReportRefused(f"the {system} rows of this cell hold several group commit settings "
                                   f"({', '.join(sorted({row['group_commit'] for row in selected}))}); name "
                                   "one rather than pool them into one median")
    ok = [row for row in selected if row["status"] == "ok"]
    not_ok = [row for row in selected if row["status"] != "ok"]
    out: dict[str, Any] = {"n": len(selected), "ok": len(ok), "not_ok": not_ok, "summary": None,
                           "sustained": _all_sustained(selected),
                           "offered": None}
    if ok:
        out["summary"] = stats.summarize([_float(row, column) for row in ok])
        if mode == "fixed_rate":
            out["offered"] = int(float(ok[0]["offered_rate"]))
            out["achieved"] = stats.summarize([_float(row, "records_per_sec") for row in ok])
    elif selected and selected[0].get("offered_rate"):
        out["offered"] = int(float(selected[0]["offered_rate"]))
    return out


def size_label(size: int) -> str:
    return f"{size // 1024} KiB" if size % 1024 == 0 else f"{size} B"


def compact(value: float) -> str:
    if value >= 1_000_000:
        return f"{value / 1_000_000:.2f}M"
    if value >= 10_000:
        return f"{value / 1000:.0f}K"
    if value >= 1000:
        return f"{value / 1000:.1f}K"
    if value >= 10:
        return f"{value:.0f}"
    return f"{value:.2f}"


gib = footer.gib


# --------------------------------------------------------------------------- charts


def _setup_matplotlib():
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    matplotlib.rcdefaults()
    matplotlib.rcParams.update({
        "svg.hashsalt": "vtop-kafka-compare",
        "svg.fonttype": "path",
        "font.family": "DejaVu Sans",
        "font.size": 9,
        "axes.edgecolor": GRID,
        "axes.linewidth": 0.8,
        "axes.labelcolor": INK_2,
        "axes.titlecolor": INK,
        "axes.titlesize": 10,
        "axes.facecolor": SURFACE,
        "figure.facecolor": SURFACE,
        "savefig.facecolor": SURFACE,
        "xtick.color": INK_2,
        "ytick.color": INK_2,
        "grid.color": GRID,
        "grid.linewidth": 0.8,
        "grid.linestyle": "-",
        "legend.frameon": False,
        "path.simplify": False,
    })
    return plt


def _save(fig, img_dir: str, name: str, footer_text: str) -> list[str]:
    """PNG and SVG, each with the footer in its metadata (the drawn glyphs are paths)."""
    paths = []
    for ext in ("png", "svg"):
        path = os.path.join(img_dir, f"{name}.{ext}")
        fig.savefig(path, dpi=150, metadata=footer.metadata(footer_text, ext))
        paths.append(path)
    return paths


def _wrap(text: str, width: int) -> str:
    import textwrap

    return "\n".join(textwrap.fill(line, width) for line in text.split("\n"))


def _header(fig, height_in: float, title: str, subtitle: str) -> None:
    """Title and subtitle pinned in inches from the top, so they never move with the plot."""
    fig.text(0.012, 1 - 0.18 / height_in, title, fontsize=12.5, color=INK, ha="left", va="top")
    fig.text(0.012, 1 - 0.50 / height_in, subtitle, fontsize=8, color=INK_2, ha="left", va="top", linespacing=1.4)


def _footer(fig, text: str, width_chars: int) -> None:
    fig.text(0.012, 0.012, footer.wrap(text, width_chars), fontsize=6.5, color=INK_2, ha="left", va="bottom",
             linespacing=1.45)


def _style_axes(ax) -> None:
    for side in ("top", "right"):
        ax.spines[side].set_visible(False)
    ax.tick_params(length=0)
    ax.set_axisbelow(True)


def _mib(value: float) -> str:
    return f"{value:,.0f}" if value >= 10 else f"{value:.2f}"


def _tick(value: float) -> str:
    if value == 0:
        return "0"
    if value >= 10_000:
        return compact(value)
    if value >= 1:
        return f"{value:,.0f}"
    return f"{value:g}"


def throughput_chart(plt, rows, env, run_id, mode: str, title: str, subtitle: str, name: str,
                     img_dir: str) -> list[str]:
    sizes = env["matrix"]["record_sizes"]
    series = series_for(env)
    width_in, height_in = 10.0, 5.0
    fig, axes = plt.subplots(1, 2, figsize=(width_in, height_in))
    fig.subplots_adjust(left=0.08, right=0.985, top=1 - 1.55 / height_in, bottom=1.05 / height_in, wspace=0.26)
    metrics = (("records_per_sec", "records/s"), ("mib_per_sec", "MiB/s"))
    # Thin bars (the band's leftover is air) with a surface gap between the pair.
    width, gap = 0.13, 0.02
    for ax, (column, unit) in zip(axes, metrics):
        _style_axes(ax)
        ax.grid(axis="y")
        top = 0.0
        for ser, offset in zip(series, _offsets(len(series), width + gap)):
            for position, size in enumerate(sizes):
                cell = cell_summary(rows, ser.system, mode, size, column, group_commit=ser.group_commit)
                x = position + offset
                summary = cell["summary"]
                if summary is None:
                    # The gap is drawn by name; the reason is in the report's table.
                    status = cell["not_ok"][0]["status"] if cell["not_ok"] else "missing"
                    ax.text(x, 0, f" no result ({status})", rotation=90, ha="center", va="bottom",
                            fontsize=7, color=INK_2)
                    continue
                ax.bar(x, summary.median, width=width, color=ser.color, linewidth=0,
                       label=ser.label if position == 0 else None, **_bar_style(ser))
                ax.errorbar(x, summary.median, yerr=[[summary.median - summary.low], [summary.high - summary.median]],
                            fmt="none", ecolor=INK_2, elinewidth=1, capsize=3, capthick=1)
                label = compact(summary.median) if column == "records_per_sec" else _mib(summary.median)
                if cell["ok"] < cell["n"]:
                    label += f"\n({cell['ok']}/{cell['n']} reps)"
                ax.annotate(label, (x, summary.high), xytext=(0, 4), textcoords="offset points", ha="center",
                            va="bottom", fontsize=7.5, color=INK)
                top = max(top, summary.high)
        ax.set_xticks(range(len(sizes)))
        ax.set_xticklabels([f"{size_label(size)} records" for size in sizes])
        ax.set_xlim(-0.6, len(sizes) - 0.4)
        ax.set_ylim(0, top * 1.15 if top else 1)
        ax.set_ylabel(unit)
        ax.yaxis.set_major_formatter(plt.FuncFormatter(lambda v, _p: _tick(v)))
        ax.set_title(f"{unit} (bar: median of repetitions; whiskers: min-max)", loc="left", fontsize=8.5,
                     color=INK_2)
    handles = [plt.Rectangle((0, 0), 1, 1, label=ser.label, **_legend_patch_style(ser)) for ser in series]
    fig.legend(handles=handles, loc="upper left", ncol=len(series), fontsize=8.5,
               bbox_to_anchor=(0.07, 1 - 0.88 / height_in), handlelength=1.2, columnspacing=1.6)
    _header(fig, height_in, title, subtitle)
    text = footer.footer_text(env)
    _footer(fig, text, 190)
    paths = _save(fig, img_dir, name, text)
    plt.close(fig)
    return paths


def latency_chart(plt, rows, env, run_id, img_dir: str) -> list[str]:
    from matplotlib.lines import Line2D

    sizes = env["matrix"]["record_sizes"]
    pcts = env["matrix"]["load_pcts"]
    series = series_for(env)
    width_in = 12.0
    # A third series (VTOP at two group commit settings) can wrap the legend onto a second row: room for it.
    spare = 0.0 if len(series) == 2 else 0.35
    height_in = 2.9 * len(sizes) + 2.3 + spare
    fig, axes = plt.subplots(len(sizes), len(PERCENTILES), figsize=(width_in, height_in), squeeze=False,
                             sharey=True)
    fig.subplots_adjust(left=0.065, right=0.99, top=1 - (1.6 + spare) / height_in, bottom=1.1 / height_in,
                        hspace=0.55, wspace=0.07)
    hollow_seen = False
    high = None
    dodge = _offsets(len(series), 0.14 if len(series) == 2 else 0.2)
    for r, size in enumerate(sizes):
        for c, (column, label) in enumerate(PERCENTILES):
            ax = axes[r][c]
            _style_axes(ax)
            ax.set_yscale("log")
            ax.grid(axis="y", which="major")
            for ser, shift in zip(series, dodge):
                xs, ys = [], []
                for i, pct in enumerate(pcts):
                    x = i + shift
                    cell = cell_summary(rows, ser.system, "fixed_rate", size, column, pct,
                                        group_commit=ser.group_commit)
                    summary = cell["summary"]
                    if summary is None:
                        ax.text(x, 0.97, f"{ser.short}:\nno\nresult", transform=ax.get_xaxis_transform(), ha="center",
                                va="top", fontsize=6.5, color=INK_2, linespacing=1.1)
                        continue
                    median = max(summary.median, LOG_FLOOR_MS)
                    lo = max(summary.low, LOG_FLOOR_MS)
                    hi = max(summary.high, LOG_FLOOR_MS)
                    high = hi if high is None else max(high, hi)
                    ax.errorbar(x, median, yerr=[[median - lo], [hi - median]], fmt="none", ecolor=INK_2,
                                elinewidth=1, capsize=2.5, capthick=1, zorder=2)
                    sustained = cell["sustained"]
                    hollow_seen = hollow_seen or not sustained
                    ax.plot(x, median, marker=ser.marker, markersize=7.5, zorder=4,
                            markerfacecolor=ser.color if sustained else SURFACE,
                            markeredgecolor=SURFACE if sustained else ser.color,
                            markeredgewidth=1.6, linestyle="none")
                    if sustained:
                        xs.append(i)
                        ys.append(median)
                # A line joins only consecutive sustained points: a run that
                # fell behind its offer is not a latency AT that offer.
                for j in range(1, len(xs)):
                    if xs[j] == xs[j - 1] + 1:
                        ax.plot([xs[j - 1] + shift, xs[j] + shift], ys[j - 1:j + 1],
                                color=ser.color, linewidth=2, solid_capstyle="round", zorder=3,
                                **({"linestyle": ser.linestyle} if ser.linestyle != "-" else {}))
            offered = [cell_summary(rows, "kafka", "fixed_rate", size, column, pct, group_commit="")["offered"]
                       for pct in pcts]
            ax.set_xticks(range(len(pcts)))
            ax.set_xticklabels([f"{pct}%\n{compact(rate)}/s" if rate else f"{pct}%" for pct, rate in
                                zip(pcts, offered)], fontsize=7.5)
            ax.set_xlim(-0.5, len(pcts) - 0.5)
            ax.set_title(f"{label}, {size_label(size)} records", loc="left", fontsize=9)
            ax.yaxis.set_major_formatter(plt.FuncFormatter(lambda v, _p: _tick(v)))
            ax.yaxis.set_minor_formatter(plt.NullFormatter())
            if c == 0:
                ax.set_ylabel("produce latency, ms (log scale)")
    if high is not None:
        axes[0][0].set_ylim(LOG_FLOOR_MS * 0.8, high * 1.8)
    handles = [Line2D([], [], color=ser.color, marker=ser.marker, linewidth=2, markersize=7,
                      markeredgecolor=SURFACE, label=ser.label,
                      **({"linestyle": ser.linestyle} if ser.linestyle != "-" else {})) for ser in series]
    if hollow_seen:
        handles.append(Line2D([], [], color=INK_2, marker="o", linestyle="none", markersize=7,
                              markerfacecolor=SURFACE, markeredgecolor=INK_2,
                              label="hollow marker: offered rate NOT sustained (achieved >5% short); "
                                    "closed-loop latency, no curve drawn"))
    fig.legend(handles=handles, loc="upper left", ncol=3, fontsize=8, handlelength=2.2, columnspacing=1.6,
               bbox_to_anchor=(0.055, 1 - 1.02 / height_in))
    _header(fig, height_in, "Produce latency at fixed offered load (open loop), VTOP vs Apache Kafka",
            _wrap("x axis: % of KAFKA's median saturation for the cell (records/s beneath), offered to both systems. "
                  "Marker: median of repetitions; whiskers: min-max. Latency is send() to acknowledgement as the "
                  "JVM perf tool measures it, in whole ms (a 0 is drawn at 0.5)." + series_note(series), 200))
    text = footer.footer_text(env)
    _footer(fig, text, 230)
    paths = _save(fig, img_dir, "kafka-compare-produce-latency", text)
    plt.close(fig)
    return paths


# --------------------------------------------------------------------------- report


def _fmt(value: float, digits: int = 0) -> str:
    return f"{value:,.{digits}f}"


def md_cell(text: str) -> str:
    """Free text made safe for one Markdown table cell: line breaks flattened,
    and the characters that end a cell, open a tag or a code span escaped."""
    flat = " ".join(text.split())
    for char in ("\\", "|", "`", "*", "_", "[", "]", "<", ">"):
        flat = flat.replace(char, "\\" + char)
    return flat


def _summary_cell(cell: dict[str, Any], digits: int = 0) -> str:
    summary = cell["summary"]
    if summary is None:
        reason = cell["not_ok"][0]["note"] if cell["not_ok"] else "no rows"
        return f"no result ({md_cell(reason[:60])})"
    text = f"{_fmt(summary.median, digits)} ({_fmt(summary.low, digits)}-{_fmt(summary.high, digits)})"
    if cell["ok"] < cell["n"]:
        text += f" [{cell['ok']}/{cell['n']} reps ok]"
    return text


def _ratio(a: dict[str, Any], b: dict[str, Any]) -> float | None:
    # Either side at zero has no ratio: a/0 is undefined, and 0/b would later
    # be inverted to say which system is faster.
    if a["summary"] is None or b["summary"] is None or a["summary"].median == 0 or b["summary"].median == 0:
        return None
    return a["summary"].median / b["summary"].median


def _times(ratio: float) -> str:
    """A factor to one decimal, or to two where one would print an unequal pair as 1.0x."""
    return f"{ratio:.2f}x" if f"{ratio:.1f}" == "1.0" else f"{ratio:.1f}x"


def _held_line(rows, sizes: list[int], pcts: list[int], ser: Series) -> str:
    """How often one system held the offered rate, counted in repetitions and naming the cells that missed."""
    rates, total, missed = 0, 0, []
    for size in sizes:
        for pct in pcts:
            criteria: dict[str, Any] = {"system": ser.system, "mode": "fixed_rate", "record_size": size,
                                        "load_pct": pct, "group_commit": ser.group_commit}
            reps = schema.select(rows, **criteria)
            if not reps:
                continue
            rates += 1
            total += len(reps)
            lost = sum(not _all_sustained([row]) for row in reps)
            if lost:
                missed.append((f"{size_label(size)} at {pct}%", lost, len(reps)))
    if not rates:
        return ""
    name = ser.label.replace(", group commit", " with group commit")
    offered = f"{rates} offered rate" + ("" if rates == 1 else "s")
    count = sum(lost for _, lost, _ in missed)
    if not count:
        return f"{name} held every one of the {offered} in every repetition."
    if count == total:
        return f"{name} held none of the {offered} in any repetition."
    cells = ", ".join(f"{cell} ({lost} of {reps})" for cell, lost, reps in missed)
    return f"{name} did not hold the offered rate in {count} of {total} repetitions: {cells}."


def slower_section(rows, sizes: list[int], pcts: list[int], series: list[Series], env: dict[str, Any]) -> list[str]:
    """"Where VTOP is slower, and by how much" (#737), from this run's rows and nothing else.

    A latency is compared only where both systems held the offered rate in every repetition: a run short
    of its rate is a closed loop, and its latency is not comparable."""
    m, c = env["matrix"], env["comparable"]
    model = f" ({c['host_model']})" if c.get("host_model") else ""
    out = ["## Where VTOP is slower, and by how much", "",
           f"From this run only: {c['host_cpu']}{model}, {c['docker_platform']}, "
           f"{_counted(m['partitions'], 'partition')}, {_counted(m['producers'], 'producer')}, "
           f"`acks=all`, profile `{c.get('profile')}`, {_counted([m['repetitions']], 'repetition')}, VTOP at "
           f"{str(c.get('vtop_commit'))[:9]}. Each cell is the median with the min-max, as in the tables above, "
           "and the last column compares the medians. Read *Method* first: what an acknowledgement means "
           "differs between the two systems under this profile.", "",
           "| measure | record size | Apache Kafka | VTOP | VTOP against Kafka |", "|---|---|---|---|---|"]
    held_back = []
    for mode, measure in (("saturation", "produce at saturation, records/s"), ("consume", "consume, records/s")):
        if not any(row["mode"] == mode for row in rows):
            continue
        for size in sizes:
            for ser in series[1:]:
                kafka = cell_summary(rows, "kafka", mode, size, "records_per_sec", group_commit="")
                vtop = cell_summary(rows, "vtop", mode, size, "records_per_sec", group_commit=ser.group_commit)
                ratio = _ratio(kafka, vtop)
                if ratio is None:
                    verdict = "not compared: no result"
                elif ratio > 1:
                    verdict = f"slower: Kafka's rate is {_times(ratio)} VTOP's"
                else:
                    verdict = f"not slower: VTOP's rate is {_times(1 / ratio)} Kafka's"
                label = measure + (f" ({ser.label})" if ser.group_commit else "")
                out.append(f"| {label} | {size_label(size)} | {_summary_cell(kafka)} | {_summary_cell(vtop)} | "
                           f"{verdict} |")
    for size in sizes:
        for pct in pcts:
            for ser in series[1:]:
                for column, name in (("lat_p50_ms", "p50"), ("lat_p99_ms", "p99")):
                    kafka = cell_summary(rows, "kafka", "fixed_rate", size, column, pct, group_commit="")
                    vtop = cell_summary(rows, "vtop", "fixed_rate", size, column, pct, group_commit=ser.group_commit)
                    ratio = _ratio(vtop, kafka)
                    if not (kafka["sustained"] and vtop["sustained"]) or ratio is None:
                        where = f"{size_label(size)} at {pct}%" + (f" ({ser.label})" if ser.group_commit else "")
                        if where not in held_back:
                            held_back.append(where)
                        continue
                    verdict = (f"slower: {_times(ratio)} Kafka's latency" if ratio > 1
                               else f"not slower: {_times(ratio)} Kafka's latency")
                    label = f"produce latency {name} at {pct}% load, ms" + (
                        f" ({ser.label})" if ser.group_commit else "")
                    out.append(f"| {label} | {size_label(size)} | {_summary_cell(kafka)} | {_summary_cell(vtop)} | "
                               f"{verdict} |")
    out.append("")
    if held_back:
        out += ["Latency at a fixed offered rate is left out where either system did not hold the rate in every "
                f"repetition (or a median is zero): {', '.join(held_back)}.", ""]
        out += [" ".join(filter(None, (_held_line(rows, sizes, pcts, ser) for ser in series))), ""]
    return out


def write_markdown(rows, env, run_id, csv_rel: str, env_rel: str, images: dict[str, str], doc_path: str,
                   extra_lines: list[str] | None = None) -> None:
    import matplotlib

    from kafka_compare import extra_charts

    c = env["comparable"]
    sizes = env["matrix"]["record_sizes"]
    pcts = env["matrix"]["load_pcts"]
    reps = env["matrix"]["repetitions"]
    series = series_for(env)
    vtops = _vtop_series(series)
    settings = [ser.group_commit for ser in vtops if ser.group_commit]
    machine = f"{c['host_cpu']} ({c['host_model']}), {c['docker_platform']}"
    lines: list[str] = []
    add = lines.append
    add("# VTOP vs Apache Kafka: measured")
    add("")
    add("<!-- Generated by benchmarks/kafka_compare/report.py from the committed CSV. Do not edit by hand: "
        "change the generator or re-run the benchmark. -->")
    add("")
    add(f"> **Single host, {machine}; indicative, not a production benchmark.** Both clusters ran as Linux "
        "containers in the same Docker Desktop VM, one at a time, with identical per-node limits. Treat the "
        "numbers as a relative reading on a laptop, not as capacity figures for either system.")
    add("")
    lines.extend(reply_note.lines(reply_note.kafka_tools("throughput", env), reply_note.prefix_for(doc_path),
                                  reply_note.rules_href(doc_path)))
    add(f"Phase 1 of [#595](https://github.com/allamiro/vtop-engine/issues/595) "
        f"([#596](https://github.com/allamiro/vtop-engine/issues/596) throughput and latency, "
        f"[#600](https://github.com/allamiro/vtop-engine/issues/600) charts). Raw data: [`{os.path.basename(csv_rel)}`]"
        f"({csv_rel}) and [`{os.path.basename(env_rel)}`]({env_rel}), run `{run_id}`. Every measured number on "
        "this page and in the images (tables, charts, ratios) is generated from that CSV, and the stated "
        "conditions (machine, limits, images, commit, matrix, dates) from that `environment.json`, by "
        "`benchmarks/kafka_compare/report.py`.")
    add("")
    add("## Method")
    add("")
    add("- **Same machine, same limits (rule 1).** Three Kafka brokers (KRaft, combined broker+controller) and "
        f"three VTOP nodes, each a container with {c['node_limits']['cpus']} CPUs and "
        f"{c['node_limits']['mem_limit']} of memory, no swap, data on named volumes on the Docker VM's disk "
        f"(`{c['volume_filesystem']}`). One system runs at a time; each cell starts from empty volumes.")
    add(f"- **Same client (rule 2).** `{c['client']}` from `{c['kafka_image']}`, in its own container "
        f"({c['client_limits']['cpus']} CPUs, {c['client_limits']['memory']}), pointed at each cluster in turn. "
        f"Producer properties set: `{' '.join(c['producer_props'])}`; everything else is the client's default "
        "for both (its own config dump for each system is in `environment.json` under `observed.producer_config`).")
    add("- **Same replication contract (rule 3).** Kafka: RF=3, `min.insync.replicas=2`, `acks=all`. VTOP: one "
        "range replicated to three nodes, acknowledged at a write quorum of 2 of 3 (`Durability::Quorum`), "
        "`acks=all` from the client.")
    if extra_charts.has_profile_cost(env):
        parity = ("The `fsync-parity` profile (Kafka with an fsync after every message, `flush.messages=1`) is "
                  "measured for Kafka in the end-to-end runs only, at the same offered rate as the others; see "
                  "*What each durability profile costs in latency*.")
    else:
        parity = "The `fsync-parity` profile is phase 2."
    add(f"- **Profile `{c['profile']}` (rule 4).** Each system as shipped. This is **not** durability parity: "
        "Kafka acknowledges once the in-sync replicas have the batch in their page cache (`flush.messages` "
        "unset), while a VTOP quorum acknowledgement means two replicas have **fsynced** the append. " + parity)
    if settings:
        asked = " and ".join(f"`group_commit: {{enabled: {'true' if name == 'on' else 'false'}}}`"
                             for name in settings)
        add(f"- **VTOP's group commit (#752).** VTOP ran with {asked} in the leader's node config, "
            "written explicitly for each setting (a change of the node's default cannot change what a setting "
            "means), and the node's own `vtop_broker_group_commit_enabled` gauge was read to confirm it before "
            "anything was timed. Every other VTOP setting is the same in each. Kafka has no counterpart, so it "
            "ran once and is one series; each VTOP row names its setting in the CSV's `group_commit` column.")
    add("- **Open-loop latency (rule 6).** Latency comes from fixed offered rates (`--throughput`) at "
        f"{', '.join(f'{p}%' for p in pcts)} of **Kafka's** median saturation for the cell, offered to both "
        "systems. A run more than 5% short of its offered rate is flagged *not sustained*: the tool's throttle "
        "then becomes a closed loop and its latency understates the real one, so the chart draws such points "
        "hollow and joins no line through them.")
    add(f"- **Repetition (rule 7).** {reps} repetitions per measurement; the first "
        f"{percent(env['matrix']['warmup_fraction'])} of each run's records are "
        "warm-up (`--warmup-records`) and excluded, after an unrecorded warm-up run per cell. Tables show the "
        "median with the min-max across repetitions.")
    add("- **Correctness first.** Before any timing, each fresh cluster took "
        f"{env['matrix']['smoke_records']:,} records of the cell's size with `acks=all` and handed every one "
        "back, byte-exact and in order, through the same client; a cluster that failed would have been refused.")
    add("")
    add("## Produce throughput at saturation")
    add("")
    add(f"![Produce throughput]({images['produce-throughput']})")
    add("")
    add("| record size | system | records/s | MiB/s |")
    add("|---|---|---|---|")
    for size in sizes:
        for ser in series:
            rps = cell_summary(rows, ser.system, "saturation", size, "records_per_sec", group_commit=ser.group_commit)
            mib = cell_summary(rows, ser.system, "saturation", size, "mib_per_sec", group_commit=ser.group_commit)
            add(f"| {size_label(size)} | {ser.label} | {_summary_cell(rps)} | {_summary_cell(mib, 2)} |")
    add("")
    kafka_series = series[0]
    for size in sizes:
        for ser in vtops:
            ratio = _ratio(cell_summary(rows, "kafka", "saturation", size, "records_per_sec", group_commit=""),
                           cell_summary(rows, "vtop", "saturation", size, "records_per_sec",
                                        group_commit=ser.group_commit))
            if ratio is not None:
                faster = "Kafka" if ratio >= 1 else "VTOP"
                factor = ratio if ratio >= 1 else 1 / ratio
                against = f" ({kafka_series.short} vs {ser.label})" if ser.group_commit else ""
                add(f"- {size_label(size)} records{against}: **{faster}** saturates at {factor:.1f}x the other's "
                    "median records/s.")
    add("")
    if len(settings) >= 2:
        add(ablation_section(rows, sizes, series, env))
    add("## Produce latency at fixed offered load")
    add("")
    add(f"![Produce latency]({images['produce-latency']})")
    add("")
    add("| record size | load | offered records/s | system | achieved records/s | sustained | p50 ms | p99 ms "
        "| p99.9 ms |")
    add("|---|---|---|---|---|---|---|---|---|")
    for size in sizes:
        for pct in pcts:
            for ser in series:
                kw = {"group_commit": ser.group_commit}
                p50 = cell_summary(rows, ser.system, "fixed_rate", size, "lat_p50_ms", pct, **kw)
                p99 = cell_summary(rows, ser.system, "fixed_rate", size, "lat_p99_ms", pct, **kw)
                p999 = cell_summary(rows, ser.system, "fixed_rate", size, "lat_p999_ms", pct, **kw)
                offered = p50["offered"]
                achieved = _fmt(p50["achieved"].median) if p50["summary"] is not None else "-"
                sustained = ("yes" if p50["sustained"] else "**no**") if p50["summary"] is not None else "-"
                add(f"| {size_label(size)} | {pct}% | {_fmt(offered) if offered else '-'} | "
                    f"{ser.label} | {achieved} | {sustained} | {_summary_cell(p50)} | "
                    f"{_summary_cell(p99)} | {_summary_cell(p999)} |")
    add("")
    for size in sizes:
        for ser in series:
            cells = [cell_summary(rows, ser.system, "fixed_rate", size, "lat_p50_ms", pct,
                                  group_commit=ser.group_commit) for pct in pcts]
            held = [pct for pct, cell in zip(pcts, cells) if cell["summary"] is not None and cell["sustained"]]
            add(f"- {size_label(size)} records, {ser.label}: sustained "
                f"{len(held)} of {len(pcts)} offered rates in every repetition"
                + (f" ({', '.join(f'{p}%' for p in held)})." if held else "."))
        lowest = cell_summary(rows, "kafka", "fixed_rate", size, "lat_p50_ms", pcts[0], group_commit="")["offered"]
        for ser in vtops:
            vtop_sat = cell_summary(rows, "vtop", "saturation", size, "records_per_sec",
                                    group_commit=ser.group_commit)["summary"]
            if vtop_sat is not None and lowest and vtop_sat.high < lowest:
                who = "VTOP" if not ser.group_commit else f"VTOP (group commit {ser.group_commit})"
                add(f"- {size_label(size)} records: {who}'s fastest saturation repetition ({_fmt(vtop_sat.high)} "
                    f"records/s) is below the lowest offered rate ({_fmt(lowest)} records/s), so none of its "
                    "fixed-rate runs could be open-loop; see *Reading the results*.")
    add("")
    if any(row["mode"] == "consume" for row in rows):
        add("## Consume throughput")
        add("")
        add(f"![Consume throughput]({images['consume-throughput']})")
        add("")
        add("`kafka-consumer-perf-test` reading the first records of the partition with a fresh group each "
            "repetition, offset commits off for both. The rates are the tool's `fetch.*` columns, which exclude "
            "the group join (Kafka's `group.initial.rebalance.delay.ms` alone is 3 s).")
        add("")
        add("| record size | system | records/s | MiB/s |")
        add("|---|---|---|---|")
        for size in sizes:
            for ser in series:
                rps = cell_summary(rows, ser.system, "consume", size, "records_per_sec",
                                   group_commit=ser.group_commit)
                mib = cell_summary(rows, ser.system, "consume", size, "mib_per_sec", group_commit=ser.group_commit)
                add(f"| {size_label(size)} | {ser.label} | {_summary_cell(rps)} | {_summary_cell(mib, 2)} |")
        add("")
    lines += extra_lines or []
    lines.extend(slower_section(rows, sizes, pcts, series, env))
    add("## Reading the results")
    add("")
    add(reading(env, pcts[0], bool(settings)))
    add("")
    add("## Gateway gaps met (rule 10)")
    add("")
    add("| gap | met by | exact error | what was done |")
    add("|---|---|---|---|")
    for gap, met_by, error, done in GATEWAY_GAPS:
        add(f"| {gap} | {met_by} | `{error}` | {done} |")
    add("")
    add("## Known gaps in this phase")
    add("")
    add(known_gaps(env))
    add("")
    add("## Environment")
    add("")
    add("| | |")
    add("|---|---|")
    for key in ("host_cpu", "host_model", "host_logical_cpus", "host_memory_bytes", "host_os", "docker_platform",
                "docker_server_version", "docker_vm_cpus", "docker_vm_memory_bytes", "docker_vm_kernel",
                "docker_vm_arch", "docker_storage_driver", "volume_filesystem", "kafka_image", "vtop_commit",
                "vtop_image", "client", "client_java", "profile"):
        add(f"| `{key}` | `{c.get(key)}` |")
    if settings:
        add(f"| `vtop_group_commit` | `{', '.join(settings)}` |")
    add(f"| run | `{run_id}`, started {env['started_at']}, finished {env.get('finished_at', '?')} |")
    add(f"| charts | matplotlib {matplotlib.__version__} |")
    add("")
    others = env.get("other_containers_at_start_count")
    if others:
        add(f"{others} unrelated containers were running on the same Docker host when the run started "
            "(`environment.json`, `other_containers_at_start_count`). Both systems shared the VM with them, one "
            "system at a time; they are noise neither system chose, and part of why these are laptop numbers.")
    add("")
    with open(doc_path, "w", encoding="utf-8") as handle:
        handle.write("\n".join(lines))


GROUP_COMMIT_UNWIRED = """\
2. **No group commit on the gateway path.** `vtop-node data` appends each produce request as its own durability
   barrier: the broker's group-commit mode (one fsync and replication round shared by many concurrent
   requests) exists in `vtop-broker`; the build these cells were measured on did not wire it into the node \
(v0.11.0 does, off by default). The client caps a request at
   `batch.size` (16 KiB by default) whatever the record size, so a ceiling set per request shows up as a
   roughly constant MiB/s across record sizes and a record rate that falls as records grow, which is the shape
   of VTOP's cells here.
"""

# For a run that varied the node's group commit (#752): what it measured is in the ablation table, so
# nothing is argued from the code about it.
GROUP_COMMIT_MEASURED = """\
2. **Group commit on the gateway path.** The node's group commit (`group_commit.enabled`, #752: one fsync
   and replication round shared by concurrent produce requests on a range) is a setting, and this run measured
   VTOP with it off and on, so its effect on these cells is in the tables above, not argued from the code. The
   client caps a request at `batch.size` (16 KiB by default) whatever the record size, and one connection has
   one request in the broker at a time, so a ceiling set per request shows up as a roughly constant MiB/s
   across record sizes and a record rate that falls as records grow; whether sharing a barrier lifts that
   ceiling depends on how many requests are in the broker at once, which is what the ablation reads out.
"""

READING = """\
Where Kafka is faster, the reasons known from the code and the configuration are these. {none_of_them} was
isolated by a separate measurement in this phase; they are the explanation the code supports, not a proof.

1. **What an acknowledgement costs.** Under `defaults`, a Kafka `acks=all` acknowledgement waits for the
   in-sync replicas to have the batch in their logs (page cache); nothing is fsynced. A VTOP quorum
   acknowledgement waits until a majority of the three replicas, the leader counted, has made the append
   *durable* (fsync), and the leader has advanced the committed high-water mark. Every produce request pays
   for fsyncs and a replication round trip before it is answered. This is the largest single difference, and
   it is a difference in the guarantee as much as in speed; the `fsync-parity` profile (phase 2) prices the
   same guarantee on Kafka.
{group_commit_item}
3. **Translation in the gateway.** Every Kafka record batch is decoded, validated (CRC, attributes) and
   re-appended through the native broker, which frames it again for the replica plane; Kafka validates the
   batch and appends it with offsets assigned in place, without taking its records apart. The cost is CPU and
   copies, not round trips.
4. **Fetch path.** Kafka serves a fetch from stored batches with a zero-copy file transfer; the gateway reads
   records through the native broker and re-encodes them as a Kafka record batch.

A separate, unrecorded probe during development showed the VTOP nodes far below their CPU limit while
saturated, which fits (1) and (2): the produce path is bound by durability round trips, not CPU. Per-node CPU
and bytes written are not in this run's CSV; recording them is #596's resource metric (phase 2).

**On the latency chart:** where VTOP's saturation is below the lowest offered rate ({lowest_pct}% of Kafka's), no VTOP
fixed-rate run can be sustained, and the perf tool's throttle degenerates into a closed loop against a full
producer buffer. Those VTOP latencies are queueing in the client (seconds), not VTOP's service latency at that
load; they are drawn hollow and must not be read as "VTOP's p99 at {lowest_pct}% load". A fair open-loop VTOP latency
curve needs offered rates below VTOP's own saturation, which the issue's Kafka-relative rule does not produce
here; adding VTOP-relative rates is a phase-2 item.

Nothing here measures what VTOP adds over Kafka on this path (fenced epochs, the verified commit rule, the
evidence chain; see [COMPARISON.md](../COMPARISON.md)), and nothing here is a failover, archive or crash
measurement (#597, #598, #599)."""

_PROBE_START = "A separate, unrecorded probe"
_PROBE_END = "**On the latency chart:**"
_PARITY_PHRASE = "the `fsync-parity` profile (phase 2) prices the\n   same guarantee on Kafka."
_RELATIVE_PHRASE = "adding VTOP-relative rates is a phase-2 item."


def reading(env: dict[str, Any], lowest_pct: int, group_commit_measured: bool) -> str:
    """The "Reading the results" text: READING, with each sentence that says a measurement is missing replaced
    by what this run has (a run without the data reads exactly as before), and its second explanation chosen
    by whether the run measured group commit (#752)."""
    from kafka_compare import extra_charts

    text = READING
    if extra_charts.has_resources(env):
        start, end = text.index(_PROBE_START), text.index(_PROBE_END)
        text = text[:start] + (
            "This run records each system's CPU seconds and bytes written (*CPU and bytes written*, above), so "
            "whether the produce path is bound by CPU or by durability round trips can be read from the run's own "
            "counters rather than from a probe.\n\n") + text[end:]
    if extra_charts.has_profile_cost(env):
        text = text.replace(_PARITY_PHRASE, "the `fsync-parity` end-to-end runs (*What each durability profile "
                                            "costs in latency*) price the\n   same guarantee on Kafka.")
    if extra_charts.has_e2e(env) and env["matrix"]["e2e"]["load_basis"] == "common":
        text = text.replace(_RELATIVE_PHRASE, "the end-to-end runs are offered a rate relative to the slower "
                                              "system's saturation for that reason.")
    item = GROUP_COMMIT_MEASURED if group_commit_measured else GROUP_COMMIT_UNWIRED
    none_of_them = ("Except for group commit (2), which the ablation above measures, none of them"
                    if group_commit_measured else "None of them")
    return text.format(lowest_pct=lowest_pct, group_commit_item=item.rstrip("\n"), none_of_them=none_of_them)


# The leader's counters the harness reads around each saturation run of a group-commit run (run.py,
# `observed.vtop_produce_counters`), and the phases of vtop_broker_produce_phase_seconds_total.
GC_REQUESTS = "vtop_broker_group_commit_requests_total"
GC_COMMITS = "vtop_broker_group_commits_total"
GC_OVERLAPPED = "vtop_broker_group_commit_overlapped_total"
PHASE_COUNTER = 'vtop_broker_produce_phase_seconds_total{{phase="{}"}}'
PHASES = ("local_fsync", "replicate", "commit")

# What the ablation can and cannot show, from how the gateway and the broker are built, not from the run.
ABLATION_READING = """\
How to read it:

- **One producer cannot show group commit.** A group can only hold requests that are in the broker at the same
  time, and one producer never has two there: the gateway's session loop answers a Produce request before it
  reads the next one from that connection, and the gateway's bridge to the broker queues an idempotent
  producer's record sets one after another (the producer turnstile). So with one producer every group is one
  request, and the setting can only show its own cost; a ratio near 1 there is the expected result, not
  evidence that group commit does nothing. Several producers on one partition (`--producers N`: separate
  connections, separate producer ids, one range) are what can share a barrier.
- **Partitions do not merge.** A group is formed per range: each partition is its own range with its own
  leader log and its own coordinator, and fsyncs of different logs cannot be shared. Several partitions are
  not evidence for or against group commit.
- **Pipelining one producer's requests is not built.** Letting one connection have several record sets in
  flight before the earlier one is durable (answered in order) is the only change that could move the
  1-producer cell; it is not part of group commit and does not exist yet.
- **Several producers in one row.** A row's records/s and MiB/s are what all its producers delivered over one
  shared window, from their common start to the last one's end, not the sum of their own rates, which would
  overstate a row whose producers finish at different times.
- **The counters.** `mean group size` is the leader's `vtop_broker_group_commit_requests_total` over
  `vtop_broker_group_commits_total`; `overlapped` is the share of groups whose local append and fsync ran
  while the previous group replicated (`vtop_broker_group_commit_overlapped_total`); the last column is
  `vtop_broker_produce_phase_seconds_total` per phase (local fsync / replicate / commit) over the requests, so
  a time shared by a group is divided among its requests. Each is read on the leader before and after every
  saturation repetition of the `on` setting, summed over the repetitions; the window includes the tool's
  warm-up records, which it produces and leaves out of its own rate. With group commit off the node exports
  no request count, so the off runs' phase totals stay in `environment.json` under
  `observed.vtop_produce_counters`. A dash is a cell whose counters were not read (named in `events`)."""


def _is_count(value: Any) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool) and 0 <= value < float("inf")


def counter_entries(env: dict[str, Any]) -> list[dict[str, Any]]:
    """The leader's counter deltas the harness recorded (`observed.vtop_produce_counters`), each checked to be
    what run.py writes; anything else is refused rather than read, before anything is drawn."""
    entries = (env.get("observed") or {}).get("vtop_produce_counters") or []
    if not isinstance(entries, list):
        raise schema.ReportRefused("environment.json: observed.vtop_produce_counters is not a list")
    for entry in entries:
        deltas = entry.get("deltas") if isinstance(entry, dict) else None
        if (not isinstance(deltas, dict) or not all(_is_count(value) for value in deltas.values())
                or entry.get("group_commit") not in schema.GROUP_COMMITS):
            raise schema.ReportRefused(f"environment.json: a vtop_produce_counters entry is malformed: {entry!r}"[:300])
    return entries


def _counter_totals(env: dict[str, Any], size: int, setting: str) -> dict[str, float] | None:
    """The counters' deltas over the saturation repetitions of one record size and setting, summed; None
    when none was read."""
    totals: dict[str, float] = {}
    found = False
    for entry in counter_entries(env):
        if (entry.get("mode"), entry.get("record_size"), entry.get("group_commit")) != ("saturation", size, setting):
            continue
        found = True
        for key, value in entry["deltas"].items():
            totals[key] = totals.get(key, 0.0) + float(value)
    return totals if found else None


def _counter_cells(totals: dict[str, float] | None) -> tuple[str, str, str]:
    """(mean group size, overlapped share, ms per request per phase) for one cell's counters."""
    requests = (totals or {}).get(GC_REQUESTS)
    commits = (totals or {}).get(GC_COMMITS)
    if not requests or not commits:
        return "-", "-", "-"
    overlapped = totals.get(GC_OVERLAPPED)
    share = f"{overlapped / commits:.0%}" if overlapped is not None else "-"
    per_request = " / ".join(f"{totals[PHASE_COUNTER.format(phase)] * 1000 / requests:.2f}"
                             if PHASE_COUNTER.format(phase) in totals else "-" for phase in PHASES)
    return f"{requests / commits:.2f}", share, per_request


def ablation_section(rows, sizes: list[int], series: list[Series], env: dict[str, Any] | None = None) -> str:
    """The group-commit ablation (#752): VTOP's saturation with the setting off and on, per record size, and
    what the leader's own counters say about the groups the `on` runs formed."""
    off = next(ser for ser in series if ser.group_commit == "off")
    on = next(ser for ser in series if ser.group_commit == "on")
    producers = (env or {}).get("matrix", {}).get("producers") or [1]
    lines = [
        "## Group commit ablation",
        "",
        "VTOP's produce throughput at saturation with the node's `group_commit.enabled` off and on (#752): the "
        "same cells, the same client, one VTOP cluster brought up fresh per setting. `on / off` is the ratio "
        "of the two medians (the ranges are in the throughput table above). It says how far the setting moved "
        "the cell, not why; a ratio near 1 means it did not. This run had "
        f"{_counted(producers, 'producer')}. The last three columns are the leader's own counters for the `on` "
        "runs.",
        "",
        "| record size | group commit off records/s | group commit on records/s | on / off "
        "| mean group size (on) | overlapped (on) | ms per request (on) |",
        "|---|---|---|---|---|---|---|",
    ]
    for size in sizes:
        cells = {ser.group_commit: cell_summary(rows, "vtop", "saturation", size, "records_per_sec",
                                                group_commit=ser.group_commit) for ser in (off, on)}
        ratio = _ratio(cells["on"], cells["off"])
        group, share, per_request = _counter_cells(_counter_totals(env or {}, size, "on"))
        lines.append(f"| {size_label(size)} | {_summary_cell(cells['off'])} | {_summary_cell(cells['on'])} | "
                     f"{f'{ratio:.2f}x' if ratio is not None else '-'} | {group} | {share} | {per_request} |")
    lines.append("")
    lines.append(ABLATION_READING)
    lines.append("")
    return "\n".join(lines)


def percent(fraction: float) -> str:
    return f"{fraction * 100:g}%"


def _counted(values: list[int], noun: str) -> str:
    joined = " and ".join(str(v) for v in values)
    return f"{joined} {noun}" + ("" if values == [1] else "s")


def known_gaps(env: dict[str, Any]) -> str:
    """The known-gaps list, with the matrix facts read from the run, not typed in."""
    m = env["matrix"]
    sizes, partitions, producers = m["record_sizes"], m["partitions"], m["producers"]
    from kafka_compare import extra_charts

    profile = env["comparable"]["profile"]
    parity_slice = extra_charts.has_profile_cost(env)
    # #596's full matrix, and which parts of it this run did not cover.
    full = (("10 KiB", 10240 in sizes), ("6 partitions", 6 in partitions), ("4 producers", 4 in producers),
            ("zstd", False), ("`fsync-parity`", profile == "fsync-parity" or parity_slice))
    missing = [name for name, covered in full if not covered]
    only = (f"profile\n  `{profile}` only." if not parity_slice else
            f"profile\n  `{profile}` in every mode, and `fsync-parity` for Kafka's end-to-end runs only.")
    lines = [
        f"- **Matrix size.** Record sizes {' and '.join(size_label(size) for size in sizes)} only; "
        f"{_counted(partitions, 'partition')}, {_counted(producers, 'producer')}, no compression, " + only
        + (f" #596's full matrix ({', '.join(missing)}) is not run." if missing else ""),
    ]
    if max(partitions) == 1:
        lines.append(
            "- **One gateway, one partition.** The gateway runs on the range's leader only; a multi-partition VTOP "
            "topic\n  needs one leader per partition and is not exercised here.")
    else:
        lines.append(
            f"- **VTOP at {_counted(partitions, 'partition')} is not measured.** Its gateway serves one partition "
            "per node process, so\n  that many partitions need as many replicated ranges, three node processes "
            "each; this harness runs VTOP as three\n  single-process nodes at Kafka's per-node limits, so VTOP's "
            "rows are `refused` rows saying so.")
    if max(producers) > 1:
        lines.append(
            f"- **{_counted(producers, 'producer')}, worst of their percentiles.** Each producer is its own perf-tool "
            "container and\n  idempotent producer, offered its share of the rate. A row's rate is their records over "
            "one shared window (they\n  start together, so it is the longest producer's steady-state window), "
            "not the sum of their own rates, and it\n  carries the worst of their percentiles (`lat_basis` "
            "worst-of-N): a percentile of all their latencies merged\n  cannot exceed the worst producer's, so the "
            "latencies are an upper bound.")
    fixed = KNOWN_GAPS_FIXED
    if extra_charts.has_e2e(env) or extra_charts.has_resources(env):
        measured = [what for what, present in (("end-to-end latency", extra_charts.has_e2e(env)),
                                               ("CPU and bytes written", extra_charts.has_resources(env)))
                    if present]
        fixed = fixed.replace(
            "- **End-to-end latency, CPU and write amplification** (#596 metrics 3 and 4) are not measured yet.",
            f"- **{' and '.join(measured).capitalize()}** (#596 metrics 3 and 4) are measured at one offered load "
            "per cell, not as a curve. End-to-end latency has the resolution of a record's `CreateTime`, 1 ms.")
    return "\n".join(lines) + "\n" + fixed


# The gaps that do not depend on the run's matrix: how the harness is built.
KNOWN_GAPS_FIXED = """\
- **No metadata plane.** VTOP runs as a static leader with two followers (live-chaos scenario 17's shape), so
  there is no lease, no failover and no durable consumer-offset store; Kafka runs its full KRaft quorum. Neither
  matters to a steady-state produce/fetch measurement, but the two clusters are not doing identical background
  work.
- **Latency resolution.** The JVM perf tool reports percentiles in whole milliseconds, from a sample of the
  run's records; sub-millisecond differences are invisible.
- **End-to-end latency, CPU and write amplification** (#596 metrics 3 and 4) are not measured yet."""


# ----------------------------------------------------------------------------- main


# The dimensions this report draws one value of. A run with several needs the
# grouped charts the #600 generator draws; until then it is refused by name
# rather than having its cells pooled into one median.
SINGLE_VALUED = ("partitions", "producers", "compression", "acks", "profile")


def check_drawable(rows: list[dict[str, str]], environment: dict[str, Any],
                   hist: dict[tuple, dict[int, int]] | None = None) -> None:
    """Refuse a run this report would pool or mislabel (#596): one that varies
    along a dimension it does not draw, or holds a value its text does not
    say (it writes "no compression", `acks=all` and the environment's
    profile), or rows it does not draw at all.

    End-to-end rows are drawn (schema 4), with their histograms; so are Kafka's
    end-to-end rows under the matrix's extra profiles, the one place a second profile is
    allowed, because that is the profile latency chart."""
    profile = environment["comparable"].get("profile")
    extra = schema.plan.extra_profiles(environment["matrix"])
    main = [row for row in rows if not (row["mode"] == "e2e" and row["system"] == "kafka"
                                        and row["profile"] in extra)]
    for column, said, held in (("compression", "none", rows), ("acks", "all", rows), ("profile", profile, main)):
        values = sorted({row[column] for row in held})
        if values != [said]:
            raise schema.ReportRefused(
                f"the run's {column} is {', '.join(values)}; this report's text says {column} {said} and "
                "draws nothing else until the grouped charts do (#600)")
    ok_e2e = [row for row in rows if row["mode"] == "e2e" and row["status"] == "ok"]
    if any(row["mode"] == "e2e" for row in rows) and (
            hist is None or any(schema.row_key(row) not in hist for row in ok_e2e)):
        raise schema.ReportRefused("the run has end-to-end rows without their latency histograms (schema 4's "
                                   "e2e_hist.csv), so it cannot draw them; refused rather than left out")
    for column in SINGLE_VALUED:
        values = sorted({row[column] for row in (main if column == "profile" else rows)})
        if len(values) > 1:
            raise schema.ReportRefused(
                f"the run has {len(values)} values of {column} ({', '.join(values)}); this report draws one "
                "value of each and would pool them into one median, so it is refused until the grouped "
                "charts draw that dimension (#600)")
    bases = sorted({row["load_basis"] for row in rows if row["mode"] == "fixed_rate"})
    if len(bases) > 1 or any(b != "kafka" for b in bases):
        raise schema.ReportRefused(
            f"the run's fixed-rate rows use load bases {bases}; this report draws Kafka-relative rates "
            "only (#600)")


def build(run_dir: str, img_dir: str, doc_path: str) -> list[str]:
    from kafka_compare import extra_charts

    run = schema.load_run(run_dir)  # raises ReportRefused before anything is written
    check_drawable(run.rows, run.environment, run.hist)
    counter_entries(run.environment)
    plt = _setup_matplotlib()
    os.makedirs(img_dir, exist_ok=True)
    os.makedirs(os.path.dirname(os.path.abspath(doc_path)), exist_ok=True)
    run_id = run.environment["run_id"]
    m = run.environment["matrix"]
    shape = f"{_counted(m['partitions'], 'partition')}, {_counted(m['producers'], 'producer')}"
    written = []
    written += throughput_chart(plt, run.rows, run.environment, run_id, "saturation",
                                "Produce throughput at saturation, VTOP vs Apache Kafka",
                                f"{shape}, acks={'/'.join(m['acks'])}, RF 3 / min ISR 2 (VTOP: write quorum 2 of 3). "
                                "Same JVM client container for both systems.",
                                "kafka-compare-produce-throughput", img_dir)
    written += latency_chart(plt, run.rows, run.environment, run_id, img_dir)
    if run.environment["matrix"].get("consume"):
        written += throughput_chart(plt, run.rows, run.environment, run_id, "consume",
                                    "Consume throughput, VTOP vs Apache Kafka",
                                    f"{_counted(m['partitions'], 'partition')}, 1 consumer in a fresh group, "
                                    "offset commits off for both; the tool's "
                                    "fetch rate, which excludes the group join. Same JVM client container for both.",
                                    "kafka-compare-consume-throughput", img_dir)
    extra_written, extra_files = extra_charts.draw(plt, run, img_dir)
    written += extra_written
    doc_dir = os.path.dirname(os.path.abspath(doc_path))
    images = {
        key: os.path.relpath(os.path.join(img_dir, f"kafka-compare-{key}.png"), doc_dir)
        for key in ("produce-throughput", "produce-latency", "consume-throughput")
    }
    images.update({key: os.path.relpath(path, doc_dir) for key, path in extra_files.items()})
    csv_rel = os.path.relpath(os.path.join(run_dir, "results.csv"), doc_dir)
    env_rel = os.path.relpath(os.path.join(run_dir, "environment.json"), doc_dir)
    hist_rel = os.path.relpath(os.path.join(run_dir, schema.E2E_HIST), doc_dir)
    write_markdown(run.rows, run.environment, run_id, csv_rel, env_rel, images, doc_path,
                   extra_charts.sections(run, images, hist_rel))
    written.append(doc_path)
    return written


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("run_dir", help="benchmarks/kafka_compare/results/<run-id>")
    parser.add_argument("--img-dir", default=None, help="default: docs/benchmarks/img/, or where the run's "
                                                         "report.json says")
    parser.add_argument("--doc", default=None, help="default: kafka-comparison.md, kafka-failover.md for a "
                                                     "failover run or kafka-crash.md for a crash run, or where "
                                                     "the run's report.json says")
    parser.add_argument("--min-ok", type=int, default=None,
                        help="crash run only: the fewest ok crashes a configuration may have (default "
                             "crash_report.MIN_OK_CRASHES); lower it to preview a short run, never to commit one")
    args = parser.parse_args(argv)
    try:
        own = run_outputs.resolve(args.run_dir, REPO, IMG_ROOT, allow_latency_run=True, allow_supersedes=True)
        img_dir = args.img_dir or (own.img_dir if own and own.img_dir else DEFAULT_IMG_DIR)
        doc = args.doc or (own.doc if own else None)
        is_crash = os.path.isfile(os.path.join(args.run_dir, "crash.csv"))
        if own and own.latency_run and not is_crash:
            raise run_outputs.OutputsRefused(
                f"{args.run_dir}/report.json names latency_run {own.latency_run!r}, which only a crash run may "
                "(its page draws that run's latencies beside its losses)")
        if os.path.isfile(os.path.join(args.run_dir, "failover.csv")):
            from kafka_compare import failover_report

            written = failover_report.build(args.run_dir, img_dir, doc or DEFAULT_FAILOVER_DOC, _setup_matplotlib)
        elif os.path.isfile(os.path.join(args.run_dir, "crash.csv")):
            from kafka_compare import crash_report

            latency = (os.path.join(os.path.dirname(os.path.abspath(args.run_dir)), own.latency_run)
                       if own and own.latency_run else None)
            written = crash_report.build(args.run_dir, img_dir, doc or DEFAULT_CRASH_DOC, _setup_matplotlib,
                                         **({} if args.min_ok is None else {"min_ok": args.min_ok}),
                                         latency_run=latency)
        else:
            written = build(args.run_dir, img_dir, doc or DEFAULT_DOC)
    except (run_outputs.OutputsRefused, schema.ReportRefused) as exc:
        print(f"report refused: {exc}", file=sys.stderr)
        return 2
    for path in written:
        print(path)
    return 0


if __name__ == "__main__":
    sys.exit(main())
