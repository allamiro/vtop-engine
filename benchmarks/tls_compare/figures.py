#!/usr/bin/env python3
"""The TLS cost cell's figures, as differences between the arms of the same round (#747).

    python3 benchmarks/tls_compare/figures.py benchmarks/tls_compare/results/<run-id>

Only rounds count in which all three arms are `ok`, archived the same bytes and signed their requests the same way.
A source, workload and delay with fewer than three such rounds gets no figure. A difference is taken inside each
round, so a host that slows down for a while moves both sides of it. When the rounds do not agree on its sign, it is
printed as `not resolved` with its range.

Not named report.py on purpose: compare_common/regenerate.py draws the published pages from every kind that has one,
and indicative rows do not belong there.
"""
from __future__ import annotations

import argparse
import os
import sys
from typing import NamedTuple

BENCH = os.path.dirname(os.path.dirname(os.path.realpath(__file__)))
if BENCH not in sys.path:
    sys.path.insert(0, BENCH)

from compare_common import schema  # noqa: E402
from region_compare.kind import median  # noqa: E402
from tls_compare import kind, run  # noqa: E402

MIN_ROUNDS = 3
FIGURES = {"archived_mbps": "archived Mbit/s", "cpu_seconds": "engine CPU, s", "cpu_user_seconds": "of it user, s",
           "wire_sent_bytes": "sent, bytes on the wire", "wire_received_bytes": "received, bytes on the wire"}
PAIRS = (("tls-x25519", "plain"), ("tls-hybrid", "plain"), ("tls-hybrid", "tls-x25519"))
Round = dict[str, dict[str, str]]  # arm -> row


class Group(NamedTuple):
    rounds: list[Round]  # the ones that can be compared
    left_out: list[str]  # the others, and why


def unusable(arms: Round) -> str:
    """Why a round cannot be compared; empty when it can."""
    bad = [f"{arm} is {arms[arm]['status'] if arm in arms else 'missing'}" for arm in kind.ARMS
           if arm not in arms or arms[arm]["status"] != "ok"]
    if bad:
        return ", ".join(bad)
    if len({row["payload_bytes"] for row in arms.values()}) > 1:
        return "the arms archived different bytes"
    signed = {arm: "/".join(sorted(kind.names(arms[arm]["payload_signing"]))) for arm in kind.ARMS}
    if len(set(signed.values())) > 1:
        return "the arms signed their requests differently: " + ", ".join(f"{a} {how}" for a, how in signed.items())
    return ""


def groups(rows: list[dict[str, str]]) -> dict[tuple[str, str, str], Group]:
    found: dict[tuple[str, str, str], dict[str, Round]] = {}
    for row in rows:
        key = (row["source"], row["workload"], row["delay_ms"])
        found.setdefault(key, {}).setdefault(row["round"], {})[row["arm"]] = row
    out = {}
    for key, rounds in found.items():
        why = {number: unusable(arms) for number, arms in rounds.items()}
        out[key] = Group([arms for number, arms in rounds.items() if not why[number]],
                         [f"round {number}: {reason}" for number, reason in why.items() if reason])
    return out


def difference(rounds: list[Round], figure: str, arm: str, against: str) -> str:
    """How far `arm` is from `against`, in percent of the latter: the median of the rounds and their range."""
    each = [(float(arms[arm][figure]) / float(arms[against][figure]) - 1) * 100 for arms in rounds]
    text = f"{median(each):+.2f}% [{min(each):+.2f}, {max(each):+.2f}]"
    return text if min(each) > 0 or max(each) < 0 else f"not resolved: {text}"


def section(key: tuple[str, str, str], group: Group) -> list[str]:
    source, workload, delay = key
    lines = [f"## {source}, {workload}, {delay} ms", ""]
    lines += [f"- left out, {reason}" for reason in group.left_out] + ([""] if group.left_out else [])
    if len(group.rounds) < MIN_ROUNDS:
        return lines + [f"NOT REPORTED: {len(group.rounds)} rounds with all three arms, {MIN_ROUNDS} needed.", ""]
    payload = int(group.rounds[0]["plain"]["payload_bytes"])
    objects = "/".join(sorted({row["objects"] for arms in group.rounds for row in arms.values()}))
    lines += [f"{len(group.rounds)} rounds, {payload} bytes in {objects} objects.", "",
              "| Median | " + " | ".join(kind.ARMS) + " | " + " | ".join(f"{a} against {b}" for a, b in PAIRS) + " |",
              "|---" * (1 + len(kind.ARMS) + len(PAIRS)) + "|"]
    for figure, title in FIGURES.items():
        middles = [median(float(arms[arm][figure]) for arms in group.rounds) for arm in kind.ARMS]
        places = 0 if figure.endswith("bytes") else 3
        lines.append(f"| {title} | " + " | ".join(f"{value:.{places}f}" for value in middles) + " | "
                     + " | ".join(difference(group.rounds, figure, *pair) for pair in PAIRS) + " |")
    for figure, title in (("connections", "connections"), ("handshakes_retried", "handshakes asked again"),
                          ("retransmitted_segments", "segments sent again")):
        cells = ["/".join(arms[arm][figure] for arms in group.rounds) for arm in kind.ARMS]
        lines.append(f"| {title}, each round | " + " | ".join(cells) + " |" + "  |" * len(PAIRS))
    return lines + [""]


def report(run_dir: str) -> str:
    env, rows, problems, missing = run.load(run_dir)
    if problems:
        raise schema.RunRefused(f"{run_dir}: " + "; ".join(problems[:10]))
    if env.get("private"):
        raise schema.RunRefused(f"{run_dir}: a planted run has no figures")
    host = env["comparable"]
    lines = ["# What TLS costs an archive upload", "",
             f"Run `{env['run_id']}`, VTOP {host['vtop_release'] or host['vtop_commit'][:12]}, host class "
             f"{host['host_class']}, {host['host_cpu']} ({host['host_cpu_features']}), {host['host_logical_cpus']} "
             f"CPUs. {len(rows)} runs, {len(missing)} missing.", ""]
    if host["host_class"] == "hosted":
        lines += ["**Indicative.** A shared runner carried the engine, the endpoint and the store. The differences "
                  "between arms are of this host; the rates are not a measure of VTOP.", ""]
    for key, group in groups(rows).items():
        lines += section(key, group)
    lines += ["## What this does not show", ""] + [f"- {name}: {text}" for name, text in env["scope"].items()]
    return "\n".join(lines) + "\n"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("run_dir")
    args = parser.parse_args(argv)
    try:
        print(report(args.run_dir), end="")
    except schema.RunRefused as exc:
        print(f"report refused: {exc}", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
