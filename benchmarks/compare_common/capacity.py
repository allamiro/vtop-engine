"""What a live cell's own load generator can write, and whether the offered rate is within its reach (#746, #748).

A live cell offers load open loop. A generator that cannot write the offered rate offers less than the row says and
runs past its time, so the row would describe a load that never existed. Two checks, both made by the runner:

- before the tool starts, the generator is run flat out for a few seconds in the lab the cell runs in, and a rate
  above `SHARE` of what it wrote is refused (`refusal`): a `refused` row that says so, never a pass;
- after the load, the rate the generator really wrote in the measured window is compared with the plan's (`short`),
  because the tool under test shares the host with the generator and the probe ran without it.

The measured capacity and the rate really written go into the row's `note`. A `live` row refused by either check gives
the run an exit code of its own (`runner.live_verdict`). Standard library only: the generators import `measure` in the
harness container.
"""
from __future__ import annotations

import time
from collections.abc import Callable

SHARE = 0.8  # the largest share of the generator's measured capacity a live cell may offer
TOLERANCE = 0.05  # how far under its rate the generator may run in the window (kafka_compare.stats.sustained's)
PAUSE = 0.01  # the live writers' sleep between bursts
REFUSED = "offered rate out of the generator's reach"
SHORT = "the generator did not offer the rate"


def measure(burst: Callable[[], int], *, settle: float, seconds: float, clock: Callable[[], float] = time.time,
            sleep: Callable[[float], None] = time.sleep) -> dict[str, float]:
    """Run `burst` (it writes some records and returns how many) flat out, and count the bursts that end in the
    `seconds` after `settle`: a downstream that is still starting, or a pipe still filling, is not a rate. Each burst
    is followed by the live writer's own sleep."""
    began = clock()
    opened = None
    count = 0
    while True:
        wrote = burst()
        sleep(PAUSE)
        now = clock()
        if opened is None:
            if now - began >= settle:
                opened = now
            continue
        count += wrote
        if now - opened >= seconds:
            return {"per_second": count / (now - opened), "count": count, "seconds": now - opened}


def refusal(rate: float, capacity: float, unit: str) -> str | None:
    """Why a live cell at `rate` is refused given the generator's measured `capacity`, or None."""
    if rate <= SHARE * capacity:
        return None
    return (f"{REFUSED}: {rate:.1f} {unit}/s is above {SHARE} of the {capacity:.0f} {unit}/s it wrote flat out on this "
            "host, so the row would not describe the load it names")


def note(rate: float, capacity: float, unit: str) -> str:
    """What an accepted live row says about its generator."""
    return f"generator capacity {capacity:.0f} {unit}/s, offered {rate / capacity:.2f} of it"


def wrote(offered: float, unit: str) -> str:
    """What the generator really wrote beside the tool, for the row's note."""
    return f"it wrote {offered:.1f} {unit}/s in the measured window"


def short(rate: float, offered: float, unit: str) -> str | None:
    """Why a finished live cell is refused: the generator wrote `offered` a second in the measured window, under
    `rate` by more than the tolerance. None when it wrote what the plan asked."""
    if offered >= rate * (1.0 - TOLERANCE):
        return None
    return f"{SHORT}: it wrote {offered:.1f} of {rate:.1f} {unit}/s in the measured window"
