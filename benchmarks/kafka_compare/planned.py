#!/usr/bin/env python3
"""Run a named plan of the Kafka comparison with the arguments the AWS launch kit gives every kind (#737).

    python3 benchmarks/kafka_compare/planned.py throughput --plan matrix --run-id ID     run.py, that plan's arguments
    python3 benchmarks/kafka_compare/planned.py failover --plan defaults --run-id ID     failover.py, the same way
    python3 benchmarks/kafka_compare/planned.py throughput --check RUN_DIR               0 when the run is complete

The plans are in plans.json. The runner replaces this process, so the command a run records is the runner's own, with
every argument in it. The kit's other arguments: --host-class is `dedicated` or nothing, --tools is both systems or
nothing (a run compares the two), and --budget-minutes is accepted and left to the caller's own time limit, which the
runners record as an interruption. A throughput run continues with --resume; a failover run cannot.
"""
from __future__ import annotations

import argparse
import json
import os
import sys

HERE = os.path.dirname(os.path.realpath(__file__))
PLANS = os.path.join(HERE, "plans.json")
RUNNERS = {"throughput": "run.py", "failover": "failover.py"}
SYSTEMS = {"kafka", "vtop"}


class Refused(Exception):
    """The arguments cannot be run; the message says why."""


def load(kind: str) -> dict:
    with open(PLANS, encoding="utf-8") as handle:
        return json.load(handle)[kind]


def arguments(kind: str, args: argparse.Namespace) -> list[str]:
    """The runner's arguments for this call."""
    known = load(kind)
    if args.plan not in known:
        raise Refused(f"no {kind} plan named {args.plan!r}; there are {sorted(known)}")
    if args.host_class not in (None, "dedicated"):
        raise Refused("this comparison needs a host of its own: --host-class is dedicated")
    if args.tools and {tool.strip() for tool in args.tools.split(",")} != SYSTEMS:
        raise Refused(f"a run compares both systems: leave --tools out, or give kafka,vtop (not {args.tools})")
    if bool(args.run_id) == bool(args.resume):
        raise Refused("give --run-id for a new run, or --resume for an interrupted one")
    if args.resume and kind == "failover":
        raise Refused("failover.py cannot continue a run; start a new one")
    return [*known[args.plan]["args"], *(["--resume", args.resume] if args.resume else ["--run-id", args.run_id])]


def check(kind: str, run_dir: str) -> int:
    sys.path.insert(0, os.path.dirname(HERE))
    from kafka_compare import failover_schema, run, schema

    if kind == "throughput":
        return run.check(run_dir)
    try:
        with open(os.path.join(run_dir, "environment.json"), encoding="utf-8") as handle:
            env = json.load(handle)
        floor = failover_schema.MIN_OK_PER_CELL
        if int((env.get("matrix") or {}).get("min_ok_per_cell", floor)) < floor:
            print(f"{run_dir}: a rehearsal, run_state {env.get('run_state')}; its report would be refused")
            return 2
        rows = failover_schema.load_failover_run(run_dir).rows
    except (OSError, ValueError, schema.ReportRefused) as why:
        print(f"check refused: {why}", file=sys.stderr)
        return 2
    print(f"{run_dir}: {len(rows)} attempts, {sum(row['status'] == 'ok' for row in rows)} of them ok; every case has "
          "enough")
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("kind", choices=sorted(RUNNERS))
    for flag in ("--plan", "--host-class", "--tools", "--budget-minutes", "--run-id", "--resume"):
        parser.add_argument(flag)
    parser.add_argument("--check", metavar="RUN_DIR")
    args = parser.parse_args(argv)
    if args.check:
        return check(args.kind, args.check)
    try:
        words = arguments(args.kind, args)
    except Refused as why:
        print(f"refused: {why}", file=sys.stderr)
        return 2
    runner = os.path.join(HERE, RUNNERS[args.kind])
    sys.stdout.flush()
    os.execv(sys.executable, [sys.executable, runner, *words])


if __name__ == "__main__":
    sys.exit(main())
