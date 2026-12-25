"""What a plan costs per region, from its requests and bytes (#747).

    python3 benchmarks/region_compare/cost.py smoke jan-regions jan-limited jan-loss1

Made before the money is spent: what a plan should cost, and the most it can, which is what run.py's limits on the
engine leave (`worst_usd`) and what the round's `extras_usd` has to cover. The prices are list prices written down
here, and the page they come from has to be read again before a round (`PRICES`, `UNCONFIRMED`). The host's hours are
not in it: the launch kit counts those.
"""
from __future__ import annotations

import os
import sys
from collections.abc import Iterator
from typing import Any, NamedTuple

BENCH = os.path.dirname(os.path.dirname(os.path.realpath(__file__)))
if BENCH not in sys.path:
    sys.path.insert(0, BENCH)

from compare_common import plan as plans  # noqa: E402

GB = 1e9
HOME = "us-east-1"
PART_BYTES = 8 * 1024 * 1024
# CloudTrail S3 data events, USD each; every request below is one, the harness's own included.
EVENT_USD = 0.10 / 100_000


class Price(NamedTuple):
    to_region: float  # USD per GB from the host's region into the bucket's
    from_region: float  # USD per GB from the bucket's region back to the host's
    put_1000: float  # PUT, POST and LIST
    get_1000: float  # GET and HEAD


# USD, S3 Standard. Data that comes back from Sydney costs five times what it does from the others: AWS's notice of
# 2020 gives 0.098 a GB.
PRICES = {
    "us-east-1": Price(0.0, 0.0, 0.005, 0.0004),
    "us-west-2": Price(0.02, 0.02, 0.005, 0.0004),
    "eu-west-1": Price(0.02, 0.02, 0.005, 0.0004),
    "ap-southeast-2": Price(0.02, 0.098, 0.0055, 0.00044),
}
# Nobody has read these on https://aws.amazon.com/s3/pricing/ yet, and the output says so. Whoever launches the round
# reads them there, corrects PRICES where they differ, and takes them out of here.
UNCONFIRMED = {
    "eu-west-1": "transfer to us-east-1, requests",
    "ap-southeast-2": "requests",
}

# ------------------------------------------------------------- the limits
# An engine that keeps failing sends the same bytes again and again, so an estimate alone is no maximum. run.py counts
# the bytes that cross the engine's interface, and stops an engine that goes past what its run may use.
WIDTH = 8  # batches the engine has in progress at once (batching.max_concurrent_batches, its default)
FRAMING = 1.06  # bytes on the interface for one byte of an object: packet headers, TLS, HTTP
FILE_OVERHEAD = 32 * 1024  # and for each file whatever its size: its manifest, its HEADs, their headers
# What all the runs of one plan may use in one region over that.
SPARE_SHARE, SPARE_BYTES = 0.05, 200_000_000
# The limit is looked at once a second, and this may pass in that second (1.6 Gbit/s).
OVERSHOOT_BYTES = 200_000_000
MAX_FAILED_BATCHES = 20  # in one run
ATTEMPTS = 3  # the SDK's tries of one request


class Traffic(NamedTuple):
    puts: int
    gets: int
    deleted: int  # objects; free, but each is an event of the trail
    engine: int  # of the puts and gets, those of the engine and its commands
    bytes_out: int  # from the host to the bucket
    bytes_back: int

    def __add__(self, other: Any) -> Traffic:
        return Traffic(*(a + b for a, b in zip(self, other)))


def parts_of(file_bytes: int) -> int:
    return -(-file_bytes // PART_BYTES) if file_bytes >= PART_BYTES else 0


def engine_requests(files: int, file_bytes: int) -> tuple[int, int]:
    """(PUTs, GETs) while the engine runs. An object above the part size goes up in parts, and the store then has no
    SHA-256 for the whole of it, so the engine reads it back to verify it."""
    parts = parts_of(file_bytes)
    # The object, or create, parts and complete; then the manifest. Three HEADs, the manifest, and the object.
    return files * ((parts + 2 if parts else 1) + 1), files * (5 if parts else 4)


def engine_bytes(files: int, file_bytes: int, killed: bool) -> int:
    """What an engine that repeats nothing moves across its interface, both ways. A kill repeats the batches it cut, at
    most: recovery sends only the parts that are missing where it can."""
    again = min(WIDTH, files) if killed else 0
    one = file_bytes * (2 if parts_of(file_bytes) else 1)
    return int((files + again) * (one * FRAMING + FILE_OVERHEAD))


def run_traffic(files: int, file_bytes: int, scrub: bool, killed: bool = False, tampered: bool = False) -> Traffic:
    """One run's requests and bytes. Each file is one object and one manifest.

    Beside the engine, the coverage audit asks for both (two HEADs), each `scrub` reads what the engine read once
    more, and the harness reads every object and manifest back. The tamper cell adds four scrubs and two readings.

    The counts per file are those of the lab's MinIO, read from its own request counters around such runs. A kill and
    the tamper cell stay a little under them."""
    body = file_bytes if parts_of(file_bytes) else 0
    sent = files + (min(WIDTH, files) if killed else 0)
    puts, gets = engine_requests(sent, file_bytes)
    scrubs, readings = int(scrub) + 4 * int(tampered), 1 + 2 * int(tampered)
    look = 3 if body else 2  # the manifest, the object's HEAD, and the object where the HEAD has no SHA-256 of it
    engine = puts + gets + files * (2 + look * scrubs)
    back = sent * body + files * (body * scrubs + file_bytes * readings)
    # LISTs, a thousand keys to each: before the run, for every reading, to empty the prefix; and of open uploads.
    listing = 4 + (readings + 1) * (1 + 2 * files // 1000) + (2 * WIDTH + 2 if killed else 0)
    return Traffic(puts + listing + (4 if tampered else 0), gets + files * (2 + look * scrubs + 2 * readings) +
                   (2 if tampered else 0), 2 * files, engine, sent * file_bytes, back)


def region_usd(region: str, traffic: Traffic) -> float:
    """What this traffic costs with a bucket in `region`, CloudTrail's data events included."""
    price = PRICES[region]
    return (traffic.bytes_out / GB * price.to_region + traffic.bytes_back / GB * price.from_region
            + traffic.puts / 1000 * price.put_1000 + traffic.gets / 1000 * price.get_1000
            + (traffic.puts + traffic.gets + traffic.deleted) * EVENT_USD)


def runs_of(plan: dict[str, Any]) -> Iterator[tuple[str, int, int, bool, Traffic]]:
    """(region, files, bytes each, whether it is killed, traffic) of every run that sends something."""
    from region_compare.kind import KIND
    from region_compare.run import workload

    for item in plans.schedule(plan, KIND):
        if item.cell != "untrusted":  # there the engine is not allowed to send anything
            files, size = workload(item)
            killed = item.cell == "kill"
            yield item.variant["region"], files, size, killed, run_traffic(
                files, size, item.params.get("scrub", True), killed, item.cell == "tamper")


def plan_traffic(plan: dict[str, Any]) -> dict[str, Traffic]:
    """Every region's traffic in one plan."""
    out: dict[str, Traffic] = {}
    for region, _files, _size, _killed, traffic in runs_of(plan):
        out[region] = out.get(region, Traffic(0, 0, 0, 0, 0, 0)) + traffic
    return out


def spare_bytes(plan: dict[str, Any], region: str) -> int:
    """What the plan's runs against `region` may move together over what they should."""
    return int(SPARE_BYTES + SPARE_SHARE * sum(engine_bytes(files, size, killed)
                                               for name, files, size, killed, _ in runs_of(plan) if name == region))


def worst_usd(plan: dict[str, Any]) -> float:
    """The most a plan can cost: every engine uses its limits up, and one run is cut off hard and run again.

    The bytes are held by run.py. Of the requests it sees only failed batches, so the bound takes every run to its
    limit of those with each request tried as often as the SDK does. What the SDK repeats inside a batch that then
    succeeds is in the bytes and not in the requests."""
    total, dearest = 0.0, 0.0
    spare: dict[str, int] = {}
    for region, files, size, _killed, traffic in runs_of(plan):
        framed = traffic._replace(bytes_out=int(traffic.bytes_out * FRAMING), bytes_back=int(
            traffic.bytes_back * FRAMING))
        puts, gets = engine_requests(MAX_FAILED_BATCHES * ATTEMPTS, size)
        one = region_usd(region, framed + Traffic(puts, gets, 0, 0, files * FILE_OVERHEAD, 0))
        total, dearest = total + one, max(dearest, one)
        spare[region] = spare.get(region) or spare_bytes(plan, region) + OVERSHOOT_BYTES
    return total + dearest + sum(size / GB * max(PRICES[region][:2]) for region, size in spare.items())


def main(argv: list[str]) -> int:
    from region_compare.kind import KIND
    from region_compare.run import PLANS

    if not argv:
        print(__doc__, file=sys.stderr)
        return 2
    total = worst = 0.0
    requests = dict.fromkeys(PRICES, 0)
    try:
        loaded = plans.load_plans(PLANS)
        for name in argv:
            plan = plans.select(loaded, name)
            most = worst_usd(plan)
            worst += most
            print(f"{name}: {plans.projected_hours(plan, KIND):.1f} hours, at most ${most:.2f}")
            for region, traffic in sorted(plan_traffic(plan).items()):
                usd = region_usd(region, traffic)
                total += usd
                requests[region] += traffic.engine
                doubt = f"   price not confirmed: {UNCONFIRMED[region]}" if region in UNCONFIRMED else ""
                print(f"  {region:<15} {traffic.puts:>8} PUT {traffic.gets:>8} GET {traffic.bytes_out / GB:>7.1f} GB "
                      f"out {traffic.bytes_back / GB:>7.1f} GB back   ${usd:.2f}{doubt}")
    except (plans.PlanRefused, KeyError) as exc:
        print(f"refused: {exc}", file=sys.stderr)
        return 2
    print(f"transfer, requests and data events, without the host: ${total:.2f}, and at most ${worst:.2f}")
    print("for cloudtrail.py, the engine's requests to the buckets in the order "
          f"{', '.join(requests)}:\n--expected {','.join(map(str, requests.values()))}")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
