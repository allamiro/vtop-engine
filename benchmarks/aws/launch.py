#!/usr/bin/env python3
"""Launch one benchmark round on one EC2 host, or say why not (README.md).

    python3 benchmarks/aws/launch.py --round january-a1 --tag v0.12.14 --harness <commit of main> \\
        --spent-month 12.40 --spent-total 23.10 --unbilled 0 --spent-as-of 2027-01-05T12:00Z --dry-run

`--dry-run` makes no AWS call: it checks the round, the release and the money on your figures, and prints them.
`--print-script` prints one self-contained script for the script runner, which does the same checks again with what
AWS says, and launches. The two together print that script with the launch itself replaced by EC2's own dry run.
A refusal goes to stderr, with exit status 2.
"""
from __future__ import annotations

import argparse
import json
import os
import sys

if __name__ == "__main__":
    sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.realpath(__file__))))

from aws import guard, kit  # noqa: E402


def settings(args: argparse.Namespace, data: dict, now) -> dict:
    """The `P` of remote.launch: everything but what depends on the release."""
    hours = data["hours"] if args.hours is None else args.hours
    if not data["min_hours"] <= hours <= data["hours"]:
        raise guard.Refused(f"--hours {hours}: this round takes {data['min_hours']} to {data['hours']}")
    extras = round(float(data["extras_usd"]) + guard.evidence_usd(kit.evidence_rows(data)), 4)
    return {
        "region": args.region, "round": data["name"], "launch": f"{now:%Y%m%dt%H%Mz}",
        "made_at": f"{now:%Y-%m-%dT%H:%M:%SZ}", "dry": args.dry_run, "instance_type": data["instance_type"],
        "root_gib": data["root_gib"], "data_gib": data["data_gib"], "hours": hours, "min_hours": data["min_hours"],
        "fit": args.fit, "extras_usd": extras, **kit.money_settings(args),
        "instance_profile": args.instance_profile, "terminator_role": args.terminator_role,
        "image_owner": args.image_owner, "userdata": kit.template(),
        "bucket_regions": data.get("bucket_regions", []), "stop_after": args.stop_after,
        "values": {"REGION": args.region, "ROUND": data["name"], "SWAP_GIB": data.get("swap_gib", 0),
                   "GATE_MINUTES": data["gate"]["minutes"] + kit.GATE_MARGIN_MINUTES,
                   "PACKAGES": " ".join(data.get("packages", [])),
                   "KERNEL_MODULES": " ".join(data.get("kernel_modules", [])),
                   "DOCKER": int(data.get("docker", True)),
                   "RELEASE_BINARIES": int(data.get("release_binaries", False))}}


def money(P: dict, now) -> dict:
    """The guard on the operator's figures alone: it knows of no host, live or ended."""
    month, total, unbilled = guard.check_spend(P["spend"], now)
    hourly = guard.hourly_usd(P["region"], P["instance_type"], P["root_gib"] + P["data_gib"])
    return guard.decide(month=month, total=total, unbilled=unbilled, live=0.0, hours=P["hours"],
                        min_hours=P["min_hours"], fit=P["fit"], hourly=hourly, extras=P["extras_usd"],
                        caps=P["caps"], approved_month=P["approved_month"])


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--round", required=True, help="a file in benchmarks/aws/rounds/, without .json")
    parser.add_argument("--tag", default=os.environ.get("VTOP_BENCH_TAG"), help="the published release or release "
                        "candidate to run (default: VTOP_BENCH_TAG)")
    parser.add_argument("--harness", default=None, metavar="COMMIT", help="a commit of main whose benchmarks/ and "
                        "scripts/ are laid over the release (default: the release's own)")
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--print-script", action="store_true")
    length = parser.add_mutually_exclusive_group()
    length.add_argument("--hours", type=int, default=None, help="hours until the EventBridge terminate, at most the "
                        "round's own; the on-host deadline is one hour earlier")
    length.add_argument("--fit", action="store_true", help="shorten the round to what the money allows")
    parser.add_argument("--stop-after", type=int, default=None, metavar="STAGE", help="end the queue after this stage "
                        "number; `watch.py --stop-after` changes it later")
    parser.add_argument("--region", default=kit.region_default())
    parser.add_argument("--instance-profile", default="vtop-bench-host")
    parser.add_argument("--terminator-role", default="vtop-bench-terminator", help="the role EventBridge Scheduler "
                        "takes to terminate the host")
    parser.add_argument("--image-owner", default="amazon", help="whose Ubuntu 24.04 image to use; AWS's alias "
                        "`amazon`, or Canonical's account number (README.md)")
    kit.add_money(parser)
    args = parser.parse_args(argv)
    if not (args.dry_run or args.print_script):
        parser.error("say --dry-run, --print-script or both")
    now = kit.now()
    data = kit.committed_round(args.round)
    if args.stop_after is not None and not 1 <= args.stop_after <= len(data["stages"]):
        raise guard.Refused(f"--stop-after {args.stop_after}: {args.round} has the stages 1 to {len(data['stages'])}")
    P = settings(args, data, now)
    figures = money(P, now)
    commit = kit.released_commit(args.tag)
    harness = kit.harness_commit(args.harness, args.tag, commit)
    kit.check_plans(data, harness)
    kit.check_soak_release(data, commit, harness)
    P["values"].update(TAG=args.tag, SHA=commit, HARNESS=harness)
    if args.print_script:
        script = kit.compose("launch", P)
        print(f"# watch it: python3 benchmarks/aws/watch.py --round {P['round']} --launch {P['launch']}")
        print(script, end="")
        return 0
    print(json.dumps({"round": P["round"], "tag": args.tag, "commit": commit, "harness": harness, "money": figures,
                      "evidence_rows": kit.evidence_rows(data), "fixed_costs_usd": P["extras_usd"],
                      "on_host_deadline_hours": figures["hours"] - 1, "stages": kit.stage_lines(data["stages"]),
                      "stop_after": args.stop_after,
                      "not_checked_here": ["live hosts", "hosts in the ledger", "Cost Explorer",
                                           "permissions", "vCPU quota"]}, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(kit.command(main))
