#!/usr/bin/env python3
"""Print a script that shows a launch, or that stops it (README.md).

    python3 benchmarks/aws/watch.py --round R --launch ID                   read only: state, failsafes, status, rows
    python3 benchmarks/aws/watch.py --round R --launch ID --stop-after 2    end the queue after stage 2
    python3 benchmarks/aws/watch.py --round R --launch ID --stop-now        terminate the host; what it uploaded stays
"""
from __future__ import annotations

import argparse
import os
import sys

if __name__ == "__main__":
    sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.realpath(__file__))))

from aws import guard, kit  # noqa: E402


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    kit.add_launch(parser)
    stop = parser.add_mutually_exclusive_group()
    stop.add_argument("--stop-after", type=int, metavar="STAGE", help="a stage number; 0 stops before the first")
    stop.add_argument("--stop-now", action="store_true")
    args = parser.parse_args(argv)
    P = kit.launch_settings(args)
    if args.stop_after is not None:
        if args.stop_after < 0:
            raise guard.Refused("--stop-after takes a stage number")
        P["stop_after"] = args.stop_after
    entry = "stop_now" if args.stop_now else "watch" if args.stop_after is None else "stop_after"
    print(kit.compose(entry, P), end="")
    return 0


if __name__ == "__main__":
    sys.exit(kit.command(main))
