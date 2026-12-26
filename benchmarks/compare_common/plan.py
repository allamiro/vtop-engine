"""What a cross-product run owes, and how long it is projected to take (#744 section 4.1).

One definition of "complete", shared by the runner, `--check` and the report,
as `kafka_compare/plan.py` is for the Kafka comparison: a plan lists the cells,
the systems and their durability profiles per cell, the key variants of each
cell (record size, link profile, rotation style...) and the repetitions, and
`expected_keys` turns it into the rows a run must hold. A run records the plan
it ran in `environment.json`, so the report judges completeness against what
was asked, not against what the code would ask today.

Each kind commits its plans in `<kind>_compare/plans.json` under names
(`smoke`, `hosted`, `full`); `load_plans` reads them and `check_plan` refuses a
plan that names an unknown cell, system or profile, a profile a cell forbids,
or a variant missing a key column.

    python3 -m compare_common.plan archive_compare/plans.json full --max-hours 12

prints the cells, the expected row count and the projected hours, and exits 2
when the projection is over `--max-hours`.

A plan may state its `expected_rows` and `projected_hours`; one whose cells no
longer add up to them is refused, so neither can change without the other. Its
`cooldown_seconds` (default 0) is slept between runs and is in the hours.

`minutes_per_run` is an estimate, but not a free one: a cell whose load alone
takes longer than its minutes is refused (`minutes_problems`), so a longer
window or a bigger backlog cannot keep yesterday's hours.
"""
from __future__ import annotations

import argparse
import json
import os
import sys
from collections.abc import Sequence
from typing import Any, NamedTuple

HOST_CLASSES = ("laptop", "hosted", "dedicated")
LIVE_MARGIN_MINUTES = 2.0  # the least a live run needs beside its load: the lab, the probe, 75 s of quiescence
# A drain's, over all tools: December 2026 took 4.2 minutes a run at 0.2 and 1 GiB and 9 at 4 GiB (compare
# results/archive-v0127-drain and spool-v0127-drain; a tool that failed early not counted).
DRAIN_BASE_MINUTES, DRAIN_MINUTES_PER_GIB = 3.0, 1.4


class PlanRefused(Exception):
    """The plan, or the projected cost of it, is not acceptable; the message says why."""


class Planned(NamedTuple):
    """One run of one system, in one profile, cell, variant and repetition."""

    system: str
    profile: str
    cell: str
    repetition: int
    variant: dict[str, Any]
    params: dict[str, Any]
    metric_class: str

    def key(self, variant_columns: Sequence[str]) -> tuple[str, ...]:
        return key_of(self.system, self.profile, self.cell, self.repetition, self.variant, variant_columns)


def key_of(system: str, profile: str, cell: str, repetition: Any, variant: dict[str, Any],
           variant_columns: Sequence[str]) -> tuple[str, ...]:
    """The row key as strings, the form the CSV holds it in."""
    return (str(system), str(profile), str(cell), str(repetition),
            *(str(variant.get(column, "")) for column in variant_columns))


def load_plans(path: str) -> dict[str, Any]:
    with open(path, encoding="utf-8") as handle:
        data = json.load(handle)
    if not isinstance(data, dict) or not isinstance(data.get("plans"), dict):
        raise PlanRefused(f"{path}: no `plans` object")
    return data


def select(plans: dict[str, Any], name: str) -> dict[str, Any]:
    try:
        plan = dict(plans["plans"][name])
    except KeyError:
        raise PlanRefused(f"no plan named {name!r}; there are {sorted(plans['plans'])}") from None
    plan["name"] = name
    plan.setdefault("kind", plans.get("kind"))
    return plan


def check_plan(plan: dict[str, Any], kind: Any) -> None:
    """Refuse a plan the kind cannot run, or whose rows could not be told apart."""
    problems = []
    if plan.get("kind") != kind.name:
        problems.append(f"plan kind is {plan.get('kind')!r}, not {kind.name!r}")
    if plan.get("host_class") not in HOST_CLASSES:
        problems.append(f"host_class {plan.get('host_class')!r} is not one of {HOST_CLASSES}")
    systems = plan.get("systems") or []
    if not systems:
        problems.append("no systems")
    for system in systems:
        if system not in kind.profiles:
            problems.append(f"system {system!r} is not run by the {kind.name} kind")
    cells = plan.get("cells") or []
    if not cells:
        problems.append("no cells")
    cooldown = plan.get("cooldown_seconds", 0)
    if isinstance(cooldown, bool) or not isinstance(cooldown, (int, float)) or cooldown < 0:
        problems.append(f"cooldown_seconds must be zero or more, got {cooldown!r}")
    seen = set()
    for index, cell in enumerate(cells):
        name = cell.get("cell")
        where = f"cells[{index}] ({name})"
        if name not in kind.cells:
            problems.append(f"{where}: unknown cell; the kind has {sorted(kind.cells)}")
            continue
        if name in seen:
            problems.append(f"{where}: listed twice")
        seen.add(name)
        reps = cell.get("repetitions")
        if not isinstance(reps, int) or reps < 1:
            problems.append(f"{where}: repetitions must be a positive integer, got {reps!r}")
        minutes = cell.get("minutes_per_run")
        if not isinstance(minutes, (int, float)) or minutes <= 0:
            problems.append(f"{where}: minutes_per_run must be positive, got {minutes!r}")
        else:
            problems.extend(f"{where}: {problem}" for problem in minutes_problems(cell))
        variants = cell.get("variants") or [{}]
        keys = set()
        for variant in variants:
            missing = [column for column in kind.variant_columns if column not in variant]
            if missing:
                problems.append(f"{where}: a variant lacks {missing}")
            key = tuple(str(variant.get(column, "")) for column in kind.variant_columns)
            if key in keys:
                problems.append(f"{where}: two variants with the key {key}")
            keys.add(key)
        for system in systems:
            for profile in cell_profiles(plan, cell, system):
                if profile not in kind.profiles.get(system, ()):
                    problems.append(f"{where}: {system} has no profile {profile!r}")
                reason = kind.forbidden(system, profile, name) if kind.forbidden else None
                if reason:
                    problems.append(f"{where}: {system} {profile}: {reason}")
    if not problems:
        problems = stated_problems(plan, kind)
    if problems:
        raise PlanRefused("; ".join(problems))


def minutes_problems(cell: dict[str, Any]) -> list[str]:
    """Where `minutes_per_run` is less than the cell's own load takes: a live window, or a drain's backlog."""
    problems = []
    minutes = float(cell["minutes_per_run"])
    variants = [{**(cell.get("params") or {}), **variant} for variant in cell.get("variants") or [{}]]
    if cell.get("cell") in ("live", "live-check"):
        load = max(float(p.get("warmup_seconds", 120)) + float(p.get("measure_seconds", 600)) for p in variants) / 60.0
        if minutes < load + LIVE_MARGIN_MINUTES:
            problems.append(f"minutes_per_run is {minutes:g}, but the load alone runs {load:g} minutes and the rest of "
                            f"the run at least {LIVE_MARGIN_MINUTES:g}")
    if cell.get("cell") == "drain":
        sizes = [int(p.get("records", 0)) * int(p.get("record_size") or p.get("line_bytes", 200)) for p in variants]
        needs = DRAIN_BASE_MINUTES + DRAIN_MINUTES_PER_GIB * sum(sizes) / len(sizes) / 2**30
        if minutes < needs:
            problems.append(f"minutes_per_run is {minutes:g}, but a backlog of {sum(sizes) / len(sizes) / 2**30:.1f} "
                            f"GiB takes about {needs:.1f}")
    return problems


def cooldown_of(plan: dict[str, Any], given: float | None) -> float:
    """The seconds slept between runs: the command's `--cooldown-seconds` when given, else the plan's own."""
    return float(plan.get("cooldown_seconds", 0) if given is None else given)


def disagreement(recorded: dict[str, Any], path: str) -> str | None:
    """For a resume that names a plans file: why the plan of the recorded name in it is not the plan the run
    recorded (after the selection of tools and the host class the run was given), or None when it is."""
    try:
        named = select(load_plans(path), str(recorded.get("name")))
    except (OSError, ValueError, PlanRefused) as exc:
        return f"--plans {os.path.basename(path)} ({exc})"
    narrow(named, recorded.get("systems") or [])
    named["host_class"] = recorded.get("host_class")

    def bare(plan: dict[str, Any]) -> dict[str, Any]:
        return {key: value for key, value in plan.items() if key != "_comment"}

    if bare(named) == bare(recorded):
        return None
    return f"--plans {os.path.basename(path)} (its {recorded.get('name')} is not the plan the run recorded)"


def stated_problems(plan: dict[str, Any], kind: Any) -> list[str]:
    """Where the rows and hours a plan states are not the ones its cells add up to."""
    problems = []
    rows, hours = len(schedule(plan, kind)), round(projected_hours(plan, kind), 1)
    if plan.get("expected_rows", rows) != rows:
        problems.append(f"expected_rows says {plan['expected_rows']}, the cells make {rows} rows")
    if plan.get("projected_hours", hours) != hours:
        problems.append(f"projected_hours says {plan['projected_hours']}, the cells add up to {hours}")
    return problems


def narrow(plan: dict[str, Any], systems: Sequence[str]) -> None:
    """Keep only these systems of the plan (`--tools`); what it stated about the whole of it no longer holds."""
    kept = [system for system in plan["systems"] if system in systems]
    if kept != plan["systems"]:
        plan.pop("expected_rows", None)
        plan.pop("projected_hours", None)
    plan["systems"] = kept


def cell_profiles(plan: dict[str, Any], cell: dict[str, Any], system: str) -> list[str]:
    """The profiles `system` runs in `cell`: the cell's own list, else the plan's."""
    own = (cell.get("profiles") or {}).get(system)
    if own is not None:
        return list(own)
    return list((plan.get("profiles") or {}).get(system) or [])


def schedule(plan: dict[str, Any], kind: Any) -> list[Planned]:
    """Every run the plan asks for, in the order they run.

    Cells in plan order; inside a cell, each variant, each repetition, then the
    systems. With the kind's `rotate_systems`, the systems' order is rotated by
    one per repetition (A B C D, then B C D A...), so a drift in the host over
    a long cell is spread across the systems instead of landing on whichever
    runs last (#747)."""
    out = []
    systems = list(plan["systems"])
    for cell in plan["cells"]:
        name = cell["cell"]
        metric_class = kind.cells[name]
        for variant in cell.get("variants") or [{}]:
            for repetition in range(1, cell["repetitions"] + 1):
                order = systems
                if kind.rotate_systems:
                    shift = (repetition - 1) % len(systems)
                    order = systems[shift:] + systems[:shift]
                for system in order:
                    for profile in cell_profiles(plan, cell, system):
                        params = dict(cell.get("params") or {})
                        params.update({k: v for k, v in variant.items() if k not in kind.variant_columns})
                        out.append(Planned(system, profile, name, repetition,
                                           {column: variant[column] for column in kind.variant_columns},
                                           params, metric_class))
    return out


def expected_keys(plan: dict[str, Any], kind: Any) -> list[tuple[str, ...]]:
    return [item.key(kind.variant_columns) for item in schedule(plan, kind)]


def projected_hours(plan: dict[str, Any], kind: Any, cooldown_seconds: float | None = None) -> float:
    minutes = 0.0
    cooldown_seconds = cooldown_of(plan, cooldown_seconds)
    by_cell = {cell["cell"]: cell for cell in plan["cells"]}
    for item in schedule(plan, kind):
        minutes += float(by_cell[item.cell]["minutes_per_run"]) + cooldown_seconds / 60.0
    return minutes / 60.0


def describe(plan: dict[str, Any], kind: Any, cooldown_seconds: float | None = None) -> str:
    lines = [f"plan {plan.get('name')} ({plan['kind']}), host class {plan['host_class']}, "
             f"systems {', '.join(plan['systems'])}"]
    items = schedule(plan, kind)
    for cell in plan["cells"]:
        count = sum(1 for item in items if item.cell == cell["cell"])
        lines.append(f"  {cell['cell']:<20} {kind.cells[cell['cell']]:<12} {count:>4} runs x "
                     f"{cell['minutes_per_run']} min")
    lines.append(f"{len(items)} rows expected, projected {projected_hours(plan, kind, cooldown_seconds):.1f} hours "
                 f"with {cooldown_of(plan, cooldown_seconds):g} s between runs "
                 "(an estimate from per-run costs, not a measurement)")
    return "\n".join(lines)


def check_budget(plan: dict[str, Any], kind: Any, max_hours: float, cooldown_seconds: float | None = None) -> float:
    hours = projected_hours(plan, kind, cooldown_seconds)
    if hours > max_hours:
        raise PlanRefused(f"plan {plan.get('name')} is projected at {hours:.1f} hours, over --max-hours {max_hours}; "
                          "run it in pieces with --budget-minutes and --resume, or raise the limit")
    return hours


def main(argv: list[str] | None = None) -> int:
    from compare_common import kinds

    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("plans", help="a <kind>_compare/plans.json")
    parser.add_argument("name", help="the plan's name in that file (smoke, hosted, full)")
    parser.add_argument("--max-hours", type=float, default=None)
    parser.add_argument("--cooldown-seconds", type=float, default=None, help="default: the plan's own, or 0")
    args = parser.parse_args(argv)
    try:
        plans = load_plans(args.plans)
        kind = kinds.get(plans.get("kind"))
        plan = select(plans, args.name)
        check_plan(plan, kind)
        print(describe(plan, kind, args.cooldown_seconds))
        if args.max_hours is not None:
            check_budget(plan, kind, args.max_hours, args.cooldown_seconds)
    except PlanRefused as exc:
        print(f"plan refused: {exc}", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
