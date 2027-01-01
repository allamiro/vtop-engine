"""Saturation of several builds and Kafka profiles on ONE host, repetitions interleaved (#596).

    python3 benchmarks/kafka_compare/ab.py --size 100 --reps 3 --out DIR \
        --vtop before=ghcr.io/allamiro/vtop-engine:0.13.1 --vtop after=vtop:after

Every repetition runs every variant on a fresh cluster, and each repetition starts at the next variant, so a
host that slows down over the run slows all of them. Kafka runs twice: as shipped, and with an fsync for
every append (`fsync-parity`), which is the one that promises what a VTOP acknowledgement promises.
"""
from __future__ import annotations

import argparse
import csv
import os
import statistics
import subprocess
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from kafka_compare import run  # noqa: E402

COLUMNS = ["size", "producers", "variant", "rep", "status", "records_per_sec", "mib_per_sec", "p50_ms", "p99_ms",
           "wall_s", "requests", "groups", "fsync_ms_per_group", "replicate_ms_per_group", "commit_ms_per_group",
           "overlapped", "host_busy_pct", "host_iowait_pct", "host_steal_pct", "note"]


def cpu_ticks() -> list[int]:
    """The host's CPU time so far: user, nice, system, idle, iowait, irq, softirq, steal."""
    with open("/proc/stat") as handle:
        return [int(field) for field in handle.readline().split()[1:9]]


def cpu_share(before: list[int], after: list[int]) -> dict[str, float]:
    """Where the host's CPU time went. A rate measured on a host with none left is the host's, not the system's."""
    moved = [b - a for a, b in zip(before, after)]
    total = max(1, sum(moved))
    return {"host_busy_pct": round(100 * (total - moved[3] - moved[4]) / total, 1),
            "host_iowait_pct": round(100 * moved[4] / total, 1), "host_steal_pct": round(100 * moved[7] / total, 1)}


def per_group(moved: dict[str, float]) -> dict[str, object]:
    groups = moved.get("vtop_broker_group_commits_total", 0.0)
    out: dict[str, object] = {"requests": int(moved.get("vtop_broker_group_commit_requests_total", 0)),
                              "groups": int(groups),
                              "overlapped": int(moved.get("vtop_broker_group_commit_overlapped_total", 0))}
    for phase, column in (("local_fsync", "fsync_ms_per_group"), ("replicate", "replicate_ms_per_group"),
                          ("commit", "commit_ms_per_group")):
        seconds = moved.get(f'vtop_broker_produce_phase_seconds_total{{phase="{phase}"}}')
        if groups and seconds is not None:
            out[column] = round(1000 * seconds / groups, 3)
    return out


def leader_file(name: str, settings: dict[str, int], out: str) -> str | None:
    """The shipped leader config with this variant's settings, or None for the shipped one as it is."""
    if not settings:
        return None
    with open(run.LEADER_CONFIG) as handle:
        text = handle.read().rstrip("\n") + "\n"
    assert text.splitlines()[-1].startswith("  node_id:"), "the kafka section is no longer the file's last"
    for key, value in settings.items():
        if key == "max_in_flight_produce":
            text += f"  {key}: {value}\n"
    group = {key: value for key, value in settings.items() if key != "max_in_flight_produce"}
    if group:
        text += "group_commit:\n  enabled: true\n" + "".join(f"  {key}: {value}\n" for key, value in group.items())
    path = os.path.abspath(os.path.join(out, f"leader-{name}.yaml"))
    with open(path, "w") as handle:
        handle.write(text)
    os.chmod(path, 0o644)
    return path


def one(variant: tuple[str, str, str, str, str | None], size: int, seconds: float, producers: int, out: str, rep: int) -> dict:
    name, system, profile, image, leader = variant
    row: dict[str, object] = {"size": size, "producers": producers, "variant": name, "rep": rep}
    ctx = {"producers": producers, "env": {"events": []}}

    def sized(rate: float) -> int:
        return max(2_000 * producers, int(rate * seconds))

    try:
        if os.environ.get("AB_NODE_DISKS"):  # each node's volume is a directory of a disk of its own
            subprocess.run(["sudo", "sh", "-c", "rm -rf /mnt/node[123]/data && mkdir /mnt/node1/data "
                            "/mnt/node2/data /mnt/node3/data"], check=True)
        run.cluster_up(system, image, profile=profile, leader_config=leader)
        run.smoke(system, 10_000, size)
        # The warm-up also says how fast this variant is here, so each timed run lasts about `seconds`.
        # Small first: a few MiB wait behind a slow disk for longer than the client's 120 s delivery timeout.
        probe, note, wall, _ = run.run_producers(ctx, system, 2_000 * producers, size, -1, 180)
        if probe is None:
            raise RuntimeError(f"warm-up: {note}")
        # A second, longer warm-up at that rate: a broker on a JVM that started seconds ago is still compiling.
        warm, note, wall, _ = run.run_producers(ctx, system, sized(probe.records_per_sec), size, -1, 300)
        if warm is None:
            raise RuntimeError(f"second warm-up: {note}")
        records = sized(warm.records_per_sec)
        before = run.parse_counters(run.scrape_leader_metrics(system)) if system == "vtop" else {}
        ticks = cpu_ticks()
        result, note, wall, _ = run.run_producers(ctx, system, records, size, -1, 300)
        row.update(cpu_share(ticks, cpu_ticks()))
        after = run.parse_counters(run.scrape_leader_metrics(system)) if system == "vtop" else {}
        row["wall_s"] = round(wall, 1)
        if result is None:
            raise RuntimeError(note)
        row.update(status="ok", records_per_sec=round(result.records_per_sec), mib_per_sec=result.mib_per_sec,
                   p50_ms=result.lat_p50_ms, p99_ms=result.lat_p99_ms, note="")
        if system == "vtop":
            row.update(per_group(run.counter_deltas(before, after)))
    except Exception as exc:  # a failed variant is a row that says so, not the end of the run
        row.update(status="failed", note=f"{type(exc).__name__}: {exc}"[:600])
    finally:
        run._save_leader_log(system, out, f"{name}-{size}-p{producers}-r{rep}", image)
        run.cluster_down(system, image)
    return row


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--size", type=int, required=True)
    parser.add_argument("--reps", type=int, default=3)
    parser.add_argument("--seconds", type=float, default=15)
    parser.add_argument("--producers", type=int, default=1)
    parser.add_argument("--vtop", action="append", default=[], metavar="NAME=IMAGE[,KEY=N]",
                        help="a build, with settings for its leader")
    parser.add_argument("--out", required=True)
    args = parser.parse_args()
    run.check_equal_limits()
    os.makedirs(args.out, exist_ok=True)
    variants = [("kafka", "kafka", "defaults", "unused", None),
                ("kafka-fsync", "kafka", "fsync-parity", "unused", None)]
    if os.environ.get("AB_NODE_DISKS"):
        variants = []  # only the VTOP nodes have them
    for given in args.vtop:
        name, _, rest = given.partition("=")
        image, *settings = rest.split(",")
        chosen = {key: int(value) for key, value in (item.split("=") for item in settings)}
        variants.append((name, "vtop", "defaults", image, leader_file(name, chosen, args.out)))
    rows = []
    with open(os.path.join(args.out, "ab.csv"), "w", newline="") as handle:
        writer = csv.DictWriter(handle, COLUMNS)
        writer.writeheader()
        for rep in range(1, args.reps + 1):
            turn = (rep - 1) % len(variants)
            for variant in variants[turn:] + variants[:turn]:
                started = time.monotonic()
                row = one(variant, args.size, args.seconds, args.producers, args.out, rep)
                print({k: v for k, v in row.items() if v != ""}, f"unit {time.monotonic() - started:.0f} s", flush=True)
                rows.append(row)
                writer.writerow(row)
                handle.flush()
    lines = [f"### {args.size} B, {args.producers} producer(s), {args.reps} repetitions", "",
             "| variant | records/s, median (min to max) | p50 ms | p99 ms | requests per group | fsync, replicate ms | host CPU busy |",
             "|---|---|---|---|---|---|---|"]
    for name, *_ in variants:
        good = [r for r in rows if r["variant"] == name and r["status"] == "ok"]
        if not good:
            lines.append(f"| {name} | all failed | | | | | |")
            continue
        def mid(key: str) -> float:
            return statistics.median(float(r[key]) for r in good if r.get(key) not in (None, ""))
        rates = [float(r["records_per_sec"]) for r in good]
        shared = f"{mid('requests') / max(1.0, mid('groups')):.2f}" if good[0].get("groups") else ""
        phases = f"{mid('fsync_ms_per_group')}, {mid('replicate_ms_per_group')}" if shared else ""
        lines.append(f"| {name} ({len(good)}/{args.reps}) | {statistics.median(rates):,.0f} ({min(rates):,.0f} to "
                     f"{max(rates):,.0f}) | {mid('p50_ms'):.0f} | {mid('p99_ms'):.0f} | {shared} | {phases} "
                     f"| {mid('host_busy_pct'):.0f}% |")
    text = "\n".join(lines) + "\n"
    print(text)
    with open(os.path.join(args.out, "summary.md"), "w") as handle:
        handle.write(text)
    return 0 if all(r["status"] == "ok" for r in rows) else 1


if __name__ == "__main__":
    raise SystemExit(main())
