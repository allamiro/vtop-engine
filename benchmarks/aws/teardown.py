#!/usr/bin/env python3
"""Print the script that deletes a launch's bucket and lists what is left in the region (README.md).

    python3 benchmarks/aws/teardown.py --round R --launch ID --from DIR

    python3 benchmarks/aws/teardown.py --round R --launch ID --empty

DIR is the download that `collect.py verify` passed: it left `verified.json` there. The script refuses while a host of
the launch is not terminated, and when the bucket no longer holds exactly what was verified. `--empty` is for a launch
that failed before its host wrote anything: it deletes the bucket only if there is nothing in it.
"""
from __future__ import annotations

import argparse
import json
import os
import sys

if __name__ == "__main__":
    sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.realpath(__file__))))

from aws import guard, kit  # noqa: E402


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    kit.add_launch(parser)
    which = parser.add_mutually_exclusive_group(required=True)
    which.add_argument("--from", dest="source", metavar="DIR", help="the verified download")
    which.add_argument("--empty", action="store_true", help="nothing was uploaded, and there is nothing to verify")
    args = parser.parse_args(argv)
    P = kit.launch_settings(args)
    if args.empty:
        print(kit.compose("teardown", {**P, "checked": [0, 0]}), end="")
        return 0
    try:
        with open(os.path.join(args.source, "verified.json"), encoding="utf-8") as handle:
            verified = json.load(handle)
    except (OSError, ValueError) as problem:
        raise guard.Refused(f"{args.source} is not a verified download ({problem}): run collect.py verify") from None
    if (verified.get("round"), verified.get("launch")) != (P["round"], P["launch"]):
        raise guard.Refused(f"{args.source} is the download of {verified.get('round')} {verified.get('launch')}")
    P["checked"] = [verified["objects"], verified["bytes"]]
    print(kit.compose("teardown", P), end="")
    return 0


if __name__ == "__main__":
    sys.exit(kit.command(main))
