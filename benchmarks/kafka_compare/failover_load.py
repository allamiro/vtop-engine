"""The load step of the failover comparison (#597): what each system carries on the path the cells use.

A throughput run (`--rate-from`) measures both systems through the JVM client, VTOP through its Kafka gateway on a
cluster with a fixed leader. The cells drive VTOP with `vtop-node produce` on the candidate cluster, over mutual TLS,
and that client has one batch in flight: it sends the next when the last is acknowledged. What it can carry is the
batch size over the commit time, so a figure from the other path does not bound it, and a lower offered rate cut into
proportionally smaller batches asks for just as many commits per second.

So before the control each system runs its own cell client on its own cell cluster, under the run's profile, with no
rate limit. From that:

- VTOP's batch is spaced at twice its measured mean commit time (never under 20 ms), which keeps its one batch in
  flight at most half of the time;
- with `--rate-from`, the offered rate is lowered to LOAD_PCT of what the slower path carried, when that is less than
  the throughput run gives. A `--rate` given by hand stays as given.

The control then has to sustain the result (failover_control.py), so a wrong estimate stops the run.
"""
from __future__ import annotations

import math
from collections.abc import Sequence
from typing import Any

from kafka_compare import failover_stats as fstats

LOAD_PCT = 50
MIN_INTERVAL_MS = 20.0
MAX_BATCH = 1000
# The part of the acknowledgements left out at the start: a JVM and a cluster still warming up.
SKIP_SHARE = 0.2
MIN_ACKS = 50
# How many batches VTOP commits, and Kafka's records: at least LOAD_SECONDS at twice the rate asked for.
VTOP_BATCHES = 1000
LOAD_SECONDS = 25
MIN_KAFKA_RECORDS = 100_000


class NoLoad(RuntimeError):
    """The load step gave no figure for a system."""


def default_batch(rate: int, interval_ms: float = MIN_INTERVAL_MS) -> int:
    """One batch every `interval_ms`: a batch leaves when its last record is due, so a fixed count would add a wait
    to VTOP alone that grows as the rate falls."""
    return min(MAX_BATCH, max(1, math.ceil(rate * interval_ms / 1000)))


def carried(acks: Sequence[fstats.AckEvent]) -> dict[str, float]:
    """The rate an unthrottled producer was acknowledged at, and the mean time between acknowledgements, after the
    first SKIP_SHARE of them."""
    kept = sorted(acks, key=lambda ack: ack.t_ms)[int(len(acks) * SKIP_SHARE):]
    if len(kept) < MIN_ACKS or kept[-1].t_ms <= kept[0].t_ms:
        raise NoLoad(f"{len(kept)} acknowledgements after the warm-up; {MIN_ACKS} over a measurable time are needed")
    span = kept[-1].t_ms - kept[0].t_ms
    return {"records_per_sec": round(sum(ack.records for ack in kept[1:]) * 1000 / span, 1),
            "ms_per_ack": round(span / (len(kept) - 1), 3)}


def settle(asked: int, measured: dict[str, dict[str, float]], fixed_batch: int | None,
           lower: bool) -> dict[str, int | float]:
    """The offered rate, VTOP's batch and its spacing, from what each system carried. `lower` is False for a rate
    given by hand, which stays."""
    rate = asked
    interval = MIN_INTERVAL_MS
    if "vtop" in measured:
        interval = max(MIN_INTERVAL_MS, 100 / LOAD_PCT * measured["vtop"]["ms_per_ack"])
    limits = [value["records_per_sec"] for system, value in measured.items() if system != "vtop"]
    if "vtop" in measured:
        limits.append((fixed_batch or MAX_BATCH) * 1000 / measured["vtop"]["ms_per_ack"])
    if lower and limits:
        rate = max(1, min(asked, int(min(limits) * LOAD_PCT / 100)))
    return {"rate": rate, "vtop_batch": fixed_batch or default_batch(rate, interval),
            "vtop_interval_ms": round(interval, 1)}


def problem(matrix: dict[str, Any]) -> str | None:
    """Why a recorded run's rate and batch do not follow from its load step, or None (a run without one owes none)."""
    step = matrix.get("load_step")
    if step is None:
        return None
    try:
        if sorted(step["measured"]) != sorted(matrix["systems"]):
            return f"the load step measured {sorted(step['measured'])}, not each of {sorted(matrix['systems'])}"
        wanted = settle(int(step["asked_rate"]), step["measured"], step["fixed_batch"],
                        matrix.get("rate_from") is not None)
        found = (int(matrix["offered_rate"]), int(matrix["vtop_batch"]))
    except (KeyError, TypeError, ValueError, AttributeError, ZeroDivisionError) as exc:
        return f"matrix.load_step is not a load record ({type(exc).__name__}: {exc})"
    if found != (wanted["rate"], wanted["vtop_batch"]):
        return (f"offered rate and VTOP batch {found}, but the load step gives "
                f"{(wanted['rate'], wanted['vtop_batch'])}")
    return None


def sentence(matrix: dict[str, Any]) -> str:
    """What the load step measured, for the method section."""
    step = matrix.get("load_step")
    if step is None:
        return ""
    parts = []
    measured = step["measured"]
    if "kafka" in measured:
        parts.append(f"Kafka was acknowledged at {measured['kafka']['records_per_sec']:,.0f} records/s")
    if "vtop" in measured:
        parts.append(f"VTOP's native client, which has one batch in flight, at "
                     f"{measured['vtop']['records_per_sec']:,.0f} records/s in batches of {step['probe_batch']} "
                     f"({measured['vtop']['ms_per_ack']:.1f} ms per commit)")
    text = ("Before the control, each system's own client ran unthrottled on the cluster the cells use: "
            + "; ".join(parts) + ".")
    if "vtop" in measured and step["fixed_batch"] is None:
        text += (f" VTOP's batches are therefore spaced {step['vtop_interval_ms']:g} ms apart, at least twice a "
                 "commit; a record waits up to that long for its batch to fill, which is in VTOP's latencies.")
    if matrix["offered_rate"] < step["asked_rate"]:
        text += (f" The offered rate was lowered from {step['asked_rate']:,} to {matrix['offered_rate']:,} records/s, "
                 f"{LOAD_PCT} % of what the slower path carried.")
    return text
