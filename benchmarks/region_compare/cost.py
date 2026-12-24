"""What a plan costs per region, from its requests and bytes (#747).

    python3 benchmarks/region_compare/cost.py jan-regions jan-limited jan-loss1

An estimate, made before the money is spent. The prices are list prices written down here, and the page they come
from has to be read again before a round (`PRICES`). The host's hours are not in it: the launch kit counts those.
"""
from __future__ import annotations

import os
import sys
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
# 2020 gives 0.098 a GB. The other figures were not confirmed against the price list when this was written. Check all
# of them at https://aws.amazon.com/s3/pricing/ before a round.
PRICES = {
    "us-east-1": Price(0.0, 0.0, 0.005, 0.0004),
    "us-west-2": Price(0.02, 0.02, 0.005, 0.0004),
    "eu-west-1": Price(0.02, 0.02, 0.005, 0.0004),
    "ap-southeast-2": Price(0.02, 0.098, 0.0055, 0.00044),
}


class Traffic(NamedTuple):
    puts: int
    gets: int
    bytes_out: int  # from the host to the bucket
    bytes_back: int

    def __add__(self, other: Any) -> Traffic:
        return Traffic(*(a + b for a, b in zip(self, other)))


def run_traffic(files: int, file_bytes: int, scrub: bool, resent: float = 0.0) -> Traffic:
    """One run's requests and bytes. Each file is one object and one manifest.

    An object above the part size goes up in parts, and the store then has no SHA-256 for the whole of it, so the
    engine reads it back to verify it. The harness reads every object and manifest back once, and `scrub` reads what
    the engine read once more. `resent` is the share sent again (retries, or a kill)."""
    parts = -(-file_bytes // PART_BYTES) if file_bytes >= PART_BYTES else 0
    puts = files * ((parts + 2 if parts else 1) + 1)  # the object, or create, parts and complete; then the manifest
    body = file_bytes if parts else 0
    # Engine: is the key there, object HEAD, manifest GET. Harness: two GETs. Coverage audit: two HEADs.
    gets = files * (3 + 2 + 2) + (files if parts else 0)
    back = files * (body + file_bytes)
    if scrub:
        gets += files * 4  # manifest at its version and at its key, object HEAD, and the object
        back += files * body
    listing = 2 + 2 * files // 1000  # and as many again to empty the prefix, a thousand keys at a time
    return Traffic(int(puts * (1 + resent)) + 2 * listing, int(gets * (1 + resent)),
                   int(files * file_bytes * (1 + resent)), int(back * (1 + resent)))


def region_usd(region: str, traffic: Traffic) -> float:
    """What this traffic costs with a bucket in `region`, CloudTrail's data events included."""
    price = PRICES[region]
    return (traffic.bytes_out / GB * price.to_region + traffic.bytes_back / GB * price.from_region
            + traffic.puts / 1000 * price.put_1000 + traffic.gets / 1000 * price.get_1000
            + (traffic.puts + traffic.gets) * EVENT_USD)


def plan_traffic(plan: dict[str, Any]) -> dict[str, Traffic]:
    """Every region's traffic in one plan."""
    from region_compare.kind import KIND
    from region_compare.run import workload

    out: dict[str, Traffic] = {}
    for item in plans.schedule(plan, KIND):
        if item.cell == "untrusted":
            continue  # the engine is not allowed to send anything
        files, size = workload(item)
        # A kill sends the uploads it cut again: with eight in progress of 20 MiB each, well under half of the run.
        traffic = run_traffic(files, size, item.params.get("scrub", True), 0.5 if item.cell == "kill" else 0.0)
        region = item.variant["region"]
        out[region] = out.get(region, Traffic(0, 0, 0, 0)) + traffic
    return out


def main(argv: list[str]) -> int:
    from region_compare.kind import KIND
    from region_compare.run import PLANS

    if not argv:
        print(__doc__, file=sys.stderr)
        return 2
    total = 0.0
    try:
        loaded = plans.load_plans(PLANS)
        for name in argv:
            plan = plans.select(loaded, name)
            print(f"{name}: {plans.projected_hours(plan, KIND):.1f} hours")
            for region, traffic in sorted(plan_traffic(plan).items()):
                usd = region_usd(region, traffic)
                total += usd
                print(f"  {region:<15} {traffic.puts:>8} PUT {traffic.gets:>8} GET {traffic.bytes_out / GB:>7.1f} GB "
                      f"out {traffic.bytes_back / GB:>7.1f} GB back   ${usd:.2f}")
    except (plans.PlanRefused, KeyError) as exc:
        print(f"refused: {exc}", file=sys.stderr)
        return 2
    print(f"transfer, requests and data events: ${total:.2f}, without the host")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
