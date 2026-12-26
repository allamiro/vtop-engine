#!/usr/bin/env python3
"""Print the script that rehearses both failsafes on two small hosts, and the one that judges it (README.md).

    python3 benchmarks/aws/rehearse.py --spent-month ... (the money arguments of launch.py)    two t3.micro, about $0.01
    python3 benchmarks/aws/rehearse.py --launch ID                                             15 to 50 minutes later

One host has to power itself off at its on-host deadline, the other has to be terminated by EventBridge. The judgement
goes by the reason AWS records and by the time, so a host that ended for another reason does not pass. AWS lists a
terminated host for about an hour. Launch no round before `passed` is true.
"""
from __future__ import annotations

import argparse
import os
import sys

if __name__ == "__main__":
    sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.realpath(__file__))))

from aws import kit  # noqa: E402

ROUND = "rehearsal"
INSTANCE_TYPE = "t3.micro"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--launch", default=None, help="judge the rehearsal with this id")
    parser.add_argument("--new-ledger", action="store_true", help="make the ledger of the kit's hosts: once per "
                        "account, before the first launch (README.md, The money guard)")
    parser.add_argument("--region", default=kit.region_default())
    parser.add_argument("--terminator-role", default="vtop-bench-terminator")
    parser.add_argument("--image-owner", default="amazon")
    kit.add_money(parser)
    args = parser.parse_args(argv)
    if args.launch:
        args.round = ROUND
        print(kit.compose("rehearsal", kit.launch_settings(args)), end="")
        return 0
    now = kit.now()
    head, _, _ = kit.template().partition(kit.END_OF_FAILSAFE)
    P = {"region": args.region, "round": ROUND, "launch": f"{now:%Y%m%dt%H%Mz}", "instance_type": INSTANCE_TYPE,
         "root_gib": 8, "min_hours": 2, "fit": False, "new_ledger": args.new_ledger, **kit.money_settings(args),
         "terminator_role": args.terminator_role, "image_owner": args.image_owner, "userdata": head}
    from aws import guard

    guard.check_spend(P["spend"], now)
    print(f"# judge it: python3 benchmarks/aws/rehearse.py --launch {P['launch']}")
    print(kit.compose("rehearse", P), end="")
    return 0


if __name__ == "__main__":
    sys.exit(kit.command(main))
