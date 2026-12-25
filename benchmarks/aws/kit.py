"""What the kit's commands share: the round files, the release check, the script composer and the identifier scan.

Standard library only. It also runs on the benchmark host, where `queue.sh` reads the round through it:

    python3 benchmarks/aws/kit.py stages ROUND_FILE      one line per stage, fields separated by "|"
    python3 benchmarks/aws/kit.py gate ROUND_FILE        the gate's stages, the same way
    python3 benchmarks/aws/kit.py rows RUN.csv           print each row's cell and status; exit 1 unless all are ok
    python3 benchmarks/aws/kit.py usable RUN.csv         exit 0 when at least one row is ok
    python3 benchmarks/aws/kit.py counted RUN.csv        print the store snapshots that may go, since what is kept of
                                                         them is whole; exit 1 when others have to stay
    python3 benchmarks/aws/kit.py expected ROUND_FILE TAG    the runs the round should leave, as JSON
    python3 benchmarks/aws/kit.py place KIND             a kind's runner, results directory and table, separated by "|"
    python3 benchmarks/aws/kit.py scan PATH...           print every AWS or personal identifier; exit 1 if there is one
"""
from __future__ import annotations

import ast
import csv
import datetime as dt
import glob
import json
import os
import pprint
import re
import subprocess
import sys
import urllib.error
import urllib.request
from typing import Any

HERE = os.path.dirname(os.path.realpath(__file__))
BENCH = os.path.dirname(HERE)
REPO = os.path.dirname(BENCH)
if BENCH not in sys.path:
    sys.path.insert(0, BENCH)

from aws.guard import LIMITS, RATES, Refused, limits  # noqa: E402
from compare_common import kinds, row_evidence  # noqa: E402
from compare_common import plan as plans  # noqa: E402

ROUNDS = os.path.join(HERE, "rounds")
REMOTE = "https://github.com/allamiro/vtop-engine.git"
RELEASES = "https://api.github.com/repos/allamiro/vtop-engine/releases/tags/"
RELEASE_TAG = re.compile(r"^v\d+\.\d+\.\d+(-rc\.\d+)?$")
LAUNCH_ID = re.compile(r"^\d{8}t\d{4}z$")
END_OF_FAILSAFE = "# --- end of the on-host failsafe ---\n"
# The queue ends a late gate itself and uploads. The deadline service is there for a boot that never gets that far.
GATE_MARGIN_MINUTES = 15

# ---------------------------------------------------------------- the round file (README.md, "The round file")

SOURCES = ("file", "whole-file", "syslog-spool", "kafka", "cluster")
_NAME = re.compile(r"^[a-z0-9]([a-z0-9-]*[a-z0-9])?$")
_KIND = re.compile(r"^[a-z][a-z0-9_]*$")
_REGION = re.compile(r"^[a-z]{2}(-[a-z]+)+-\d$")
_WORD = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.+,-]*$")
_ROUND_KEYS = {"name": str, "issues": list, "about": str, "instance_type": str, "root_gib": int, "data_gib": int,
               "hours": int, "min_hours": int, "extras_usd": (int, float), "gate": dict, "stages": list}
_ROUND_OPTIONAL = {"docker": bool, "swap_gib": int, "packages": list, "kernel_modules": list,
                   "release_binaries": bool, "bucket_regions": list}
_STAGE_KEYS = {"name": str, "kind": str, "plan": str, "minutes": int, "sources": list}
_STAGE_OPTIONAL = {"host_class": str, "tools": str, "must_pass": bool, "assert": str, "report": dict, "pending": bool}
_GATE_STAGE_KEYS = {"kind": str, "plan": str}


# The Kafka comparison is one package with two runners the kit can drive, through planned.py: {kind: its table}.
KAFKA_KINDS = {"throughput": "results.csv", "failover": "failover.csv"}


def place(kind: str) -> tuple[str, str, str]:
    """(runner with its first arguments, results directory, table) of a comparison kind, relative to benchmarks/.
    queue.sh holds the same three in shell, since it asks after every row."""
    if kind in KAFKA_KINDS:
        return f"kafka_compare/planned.py {kind}", "kafka_compare/results", KAFKA_KINDS[kind]
    return f"{kind}_compare/run.py", f"{kind}_compare/results", f"{kind}.csv"


def _check_keys(entry: Any, needed: dict, optional: dict, where: str) -> list[str]:
    if not isinstance(entry, dict):
        return [f"{where} is not an object"]
    problems = [f"{where}: no {key!r}" for key in needed if key not in entry]
    for key, value in entry.items():
        kind = needed.get(key) or optional.get(key)
        if kind is None:
            problems.append(f"{where}: unknown key {key!r}")
        elif not isinstance(value, kind) or (kind is not bool and isinstance(value, bool)):
            problems.append(f"{where}: {key} is {value!r}")
    return problems


def round_problems(data: Any, name: str) -> list[str]:
    """Everything wrong with a round file, or an empty list."""
    problems = _check_keys(data, _ROUND_KEYS, _ROUND_OPTIONAL, "the round")
    if problems:
        return problems
    if data["name"] != name:
        problems.append(f"the name is {data['name']!r}, and the file is {name}.json")
    if not _NAME.match(data["name"]) or len(data["name"]) > 24:
        problems.append("the name takes lower-case letters, digits and dashes, 24 at most (it is part of a bucket's)")
    if not any(data["instance_type"] in types for types in RATES.values()):
        problems.append(f"no price is written down for {data['instance_type']} (guard.py, RATES)")
    if data["root_gib"] < 20 or data["data_gib"] < 1 or data["extras_usd"] < 0:
        problems.append("root_gib is at least 20, data_gib at least 1, and extras_usd is not negative")
    if not 2 <= data["min_hours"] <= data["hours"]:
        problems.append("2 <= min_hours <= hours: the on-host deadline is one hour before the EventBridge terminate")
    for key in ("packages", "kernel_modules"):
        if not all(isinstance(word, str) and _WORD.match(word) for word in data.get(key, [])):
            problems.append(f"{key} holds something that is not a plain name")
    regions = data.get("bucket_regions", [])
    if not all(isinstance(one, str) and _REGION.match(one) for one in regions) or len(set(regions)) != len(regions):
        problems.append("bucket_regions holds region names such as eu-west-1, each once")
    problems += _check_keys(data["gate"], {"minutes": int, "stages": list}, {}, "the gate")
    if problems:
        return problems
    if not data["gate"]["stages"] or not 1 <= data["gate"]["minutes"] <= 60:
        problems.append("the gate needs a stage and 1 to 60 minutes")
    for index, stage in enumerate(data["gate"]["stages"], 1):
        problems += _check_keys(stage, _GATE_STAGE_KEYS, {"tools": str}, f"gate stage {index}")
    seen = set()
    if not data["stages"]:
        problems.append("no stages")
    for index, stage in enumerate(data["stages"], 1):
        where = f"stage {index}"
        wrong = _check_keys(stage, _STAGE_KEYS, _STAGE_OPTIONAL, where)
        problems += wrong
        if wrong:
            continue
        if not _NAME.match(stage["name"]) or (stage["kind"], stage["name"]) in seen:
            problems.append(f"{where}: the name {stage['name']!r} is not plain, or is used twice in its kind")
        seen.add((stage["kind"], stage["name"]))
        if stage["minutes"] < 1:
            problems.append(f"{where}: minutes must be positive")
        if not stage["sources"] or not set(stage["sources"]) <= set(SOURCES):
            problems.append(f"{where}: sources names what VTOP reads in it, from {SOURCES}")
        if stage.get("host_class", "dedicated") not in ("dedicated", "hosted"):
            problems.append(f"{where}: host_class is dedicated or hosted")
        if "report" in stage and not set(stage["report"]) <= {"doc", "img_dir", "supersedes"}:
            problems.append(f"{where}: report holds doc, img_dir and supersedes only")
    for stage in [s for s in data["stages"] + data["gate"]["stages"] if isinstance(s, dict)]:
        if not _KIND.match(str(stage.get("kind"))):
            problems.append(f"the kind {stage.get('kind')!r} takes lower-case letters, digits and _: verify and "
                            "ingest.sh read the kind from a run id, up to its first dash")
        for key in ("kind", "plan", "tools", "assert"):
            if key in stage and not _WORD.match(str(stage[key])):
                problems.append(f"{key} {stage[key]!r} is not a plain name")
    if not problems:
        planned = data["gate"]["minutes"] + sum(stage["minutes"] for stage in data["stages"])
        if planned > (data["hours"] - 1) * 60:
            problems.append(f"the gate and the stages take {planned} minutes, and the on-host deadline is after "
                            f"{(data['hours'] - 1) * 60}")
    return problems


def load_round(path: str) -> dict[str, Any]:
    """The round file at `path`."""
    try:
        with open(path, encoding="utf-8") as handle:
            data = json.load(handle)
    except (OSError, ValueError) as problem:
        raise Refused(f"no round at {path}: {problem}") from None
    problems = round_problems(data, os.path.basename(path)[:-5])
    if problems:
        raise Refused(f"{path}: " + "; ".join(problems))
    return data


def committed_round(name: str) -> dict[str, Any]:
    """The round of that name in this checkout. Never a path: the host runs the committed file, so the money has to be
    judged on that one."""
    if not _NAME.match(name):
        raise Refused(f"{name!r} is not a round: give the name of a file in benchmarks/aws/rounds/, without .json")
    return load_round(os.path.join(ROUNDS, name + ".json"))


def run_id(kind: str, tag: str, name: str) -> str:
    return f"{kind}-{re.sub('[.-]', '', tag)}-{name}"


def expected(data: dict[str, Any], tag: str) -> list[dict[str, Any]]:
    """The runs the round should leave, with what VTOP reads in each."""
    return [{"run": run_id(stage["kind"], tag, stage["name"]), "sources": stage["sources"]} for stage in data["stages"]]


def stage_lines(stages: list[dict[str, Any]]) -> list[str]:
    """name|kind|plan|minutes|host class|tools|must pass|assert module, one line per stage."""
    return ["|".join(str(value) for value in (
        stage.get("name", stage["kind"]), stage["kind"], stage["plan"], stage.get("minutes", 0),
        stage.get("host_class", "dedicated"), stage.get("tools", ""), int(stage.get("must_pass", False)),
        stage.get("assert", ""))) for stage in stages]


def read_rows(path: str) -> list[dict[str, str]]:
    with open(path, newline="", encoding="utf-8") as handle:
        return list(csv.DictReader(handle))


def no_evidence(path: str, row: dict[str, str]) -> str | None:
    """Why a row that says ok has no evidence that somebody could count again, or None. A run says in its environment
    whether its rows have any (`row_evidence.RECORDED`): the Kafka comparison's archive nothing, and older runs kept
    none."""
    run_dir, name = os.path.split(path)
    if name in KAFKA_KINDS.values() or row.get("status") != "ok":
        return None
    try:
        with open(os.path.join(run_dir, "environment.json"), encoding="utf-8") as handle:
            recorded = json.load(handle).get("stored_records")
    except (OSError, ValueError) as problem:
        return f"environment.json cannot be read: {problem}"
    if not recorded:
        return None
    return row_evidence.why_not(run_dir, [row.get(column, "") for column in kinds.get(name[:-4]).key], row, count=False)


def bad_rows(path: str) -> int:
    """Print every row's cell and status. The number of rows that are not ok, and 1 when there is no row. A row that
    says ok and has no evidence is not."""
    rows = read_rows(path)
    lacks = [no_evidence(path, row) for row in rows]
    for row, why in zip(rows, lacks):
        print(row.get("cell") or f"{row.get('system')} {row.get('mode') or row.get('fault')}", row.get("status"),
              row.get("note") or "", *([f"NO EVIDENCE: {why}"] if why else []))
    return sum(1 for row, why in zip(rows, lacks) if row.get("status") != "ok" or why) if rows else 1


def counted_snapshots(path: str) -> tuple[list[str], list[str]]:
    """(the store snapshots of a run whose evidence is whole, a line for each of the others). A snapshot is all there
    is of a bucket until its row's evidence is written, so one without good evidence stays, whatever its row says.
    Evidence that is larger than the money guard counts has a line too, and its snapshot goes."""
    run_dir, name = os.path.dirname(path), os.path.basename(path)
    found = sorted(glob.glob(os.path.join(glob.escape(run_dir), "logs", "*", "snap-*")))
    if not found:
        return [], []
    key = kinds.get(name[:-4]).key
    rows = {row_evidence.folder(run_dir, [row.get(column, "") for column in key]): row
            for row in (read_rows(path) if os.path.isfile(path) else [])}
    gone, said = [], []
    for snapshot in found:
        row = rows.get(os.path.dirname(snapshot))
        why = "no row" if row is None else row_evidence.why_not(
            run_dir, [row.get(column, "") for column in key], row, count=False)
        if why:
            said.append(f"{os.path.relpath(snapshot, run_dir)} stays, since nothing holds what was in it: {why}")
        else:
            gone.append(snapshot)
            large = row_evidence.why_large(run_dir, [row.get(column, "") for column in key])
            said += [f"{os.path.relpath(os.path.dirname(snapshot), run_dir)}: {large}"] if large else []
    return gone, said


# ---------------------------------------------------------------- the release, and the harness laid over it


def git(*args: str) -> subprocess.CompletedProcess:
    return subprocess.run(["git", "-C", REPO, *args], capture_output=True, text=True)


def released_commit(tag: str) -> str:
    """The commit of a published release or release candidate. A branch, a commit id, a tag with no release and a
    draft are refused, and "could not find out" is refused in its own words."""
    if not RELEASE_TAG.match(tag or ""):
        raise Refused(f"{tag!r} is not a release tag (vX.Y.Z or vX.Y.Z-rc.N). A round never runs a branch or a commit")
    listed = subprocess.run(["git", "ls-remote", REMOTE, f"refs/tags/{tag}", f"refs/tags/{tag}^{{}}"],
                            capture_output=True, text=True)
    if listed.returncode != 0:
        raise Refused(f"could not find out whether {tag} exists: {listed.stderr.strip()[:200]}")
    refs = dict(reversed(line.split("\t")) for line in listed.stdout.splitlines())
    commit = refs.get(f"refs/tags/{tag}^{{}}") or refs.get(f"refs/tags/{tag}")
    if not commit:
        raise Refused(f"there is no tag {tag}")
    try:
        with urllib.request.urlopen(RELEASES + tag, timeout=30) as answer:
            release = json.load(answer)
    except urllib.error.HTTPError as problem:
        if problem.code == 404:
            raise Refused(f"{tag} is a tag with no published release (a draft is not published)") from None
        raise Refused(f"could not find out whether {tag} is published: HTTP {problem.code}") from None
    except (OSError, ValueError) as problem:
        raise Refused(f"could not find out whether {tag} is published: {problem}") from None
    if release.get("tag_name") != tag or release.get("draft") is not False:
        raise Refused(f"{tag} has no published release")
    if release.get("prerelease") is not ("-rc." in tag):
        raise Refused(f"{tag} is published as {'a pre-release' if release.get('prerelease') else 'a final release'}, "
                      "which its name does not say")
    return commit


def harness_commit(harness: str | None, tag: str, tag_commit: str) -> str:
    """The commit whose `benchmarks/` and `scripts/` run: the release's own, or a commit of main laid over it.

    The engine is always the release's. The harness may be newer, since a round's plans are often written after the
    release, but it has to be a commit of main, in full, so that a reader can find it."""
    commit = harness or tag_commit
    if not re.match(r"^[0-9a-f]{40}$", commit):
        raise Refused(f"--harness is {commit!r}: give the full commit id of a commit on main")
    if git("cat-file", "-e", f"{commit}^{{commit}}").returncode != 0:
        raise Refused(f"the commit {commit[:12]} is not in this clone: git fetch origin --tags")
    if commit != tag_commit and git("merge-base", "--is-ancestor", commit, "refs/remotes/origin/main").returncode != 0:
        raise Refused(f"the harness {commit[:12]} is not on origin/main (or this clone is behind: git fetch origin)")
    if git("cat-file", "-e", f"{commit}:benchmarks/aws/queue.sh").returncode != 0:
        raise Refused(f"{'the release ' + tag if commit == tag_commit else 'the harness ' + commit[:12]} does not hold "
                      "benchmarks/aws: pass --harness with a commit of main that does")
    if git("diff", "--quiet", commit, "--", "benchmarks/aws").returncode != 0:
        raise Refused(f"benchmarks/aws here is not what {commit[:12]} holds, and the host runs that commit: check "
                      "it out")
    return commit


def check_soak_release(data: dict[str, Any], release: str, harness: str) -> None:
    """Refuse an incompatible release before printing a script that could start a paid host."""
    if not any(stage["kind"] == "soak" for stage in data["gate"]["stages"] + data["stages"]):
        return

    def level(commit: str, path: str, pattern: str) -> int:
        source = git("show", f"{commit}:{path}")
        matches = re.findall(pattern, source.stdout, re.MULTILINE) if source.returncode == 0 else []
        if len(matches) != 1:
            raise Refused(f"could not read a unique feature level from {commit[:12]}:{path}")
        return int(matches[0])

    supported = level(release, "crates/vtop-meta/src/command.rs",
                      r"^pub const SUPPORTED_FEATURE_LEVEL: u32 = ([0-9]+);")
    needed = level(harness, "scripts/live-chaos/soak/cluster_soak.py", r"^FOLDING_FEATURE_LEVEL = ([0-9]+)$")
    if supported < needed:
        raise Refused(f"the release supports feature level {supported}, but this soak needs at least {needed}")


def evidence_rows(data: dict[str, Any], commit: str | None = None) -> int:
    """How many rows of a round write evidence, for the money guard: the rows of every plan, with every tool. The plans
    are this checkout's, or a commit's. A plan that is not there counts nothing: `check_plans` refuses it."""
    count = 0
    for stage in data["gate"]["stages"] + data["stages"]:
        if stage["kind"] == "soak" or stage["kind"] in KAFKA_KINDS:
            continue
        path = f"{os.path.dirname(place(stage['kind'])[1])}/plans.json"
        if commit is None:
            with open(os.path.join(REPO, "benchmarks", path), encoding="utf-8") as handle:
                listed = json.load(handle)
        else:
            listed = json.loads(git("show", f"{commit}:benchmarks/{path}").stdout or '{"plans": {}}')
        if stage["plan"] in listed["plans"]:
            count += len(plans.expected_keys(plans.select(listed, stage["plan"]), kinds.get(stage["kind"])))
    return count


def check_plans(data: dict[str, Any], commit: str) -> None:
    """Every plan the round names exists at the harness commit, and has the rows whose evidence was paid for."""
    if git("cat-file", "-e", f"{commit}:benchmarks/aws/rounds/{data['name']}.json").returncode != 0:
        raise Refused(f"the round {data['name']} is not committed at {commit[:12]}")
    missing = []
    for stage in data["gate"]["stages"] + data["stages"]:
        if stage["kind"] == "soak":
            path = f"scripts/live-chaos/soak/profiles/{stage['plan']}.json"
            found = git("cat-file", "-e", f"{commit}:{path}").returncode == 0
        else:
            path = f"benchmarks/{os.path.dirname(place(stage['kind'])[1])}/plans.json"
            shown = git("show", f"{commit}:{path}")
            key = stage["kind"] if stage["kind"] in KAFKA_KINDS else "plans"
            found = shown.returncode == 0 and stage["plan"] in json.loads(shown.stdout)[key]
        if not found:
            missing.append(f"{stage['plan']} ({path})")
    if missing:
        raise Refused(f"not at {commit[:12]}: {', '.join(missing)}")
    here, there = evidence_rows(data), evidence_rows(data, commit)
    if here != there:
        raise Refused(f"the plans here give {here} rows and those of {commit[:12]} give {there}: check it out, so that "
                      "the money is judged on what runs")


# ---------------------------------------------------------------- the script composer

HEADER = """import datetime
import json
import math
import re
import uuid

import boto3
from botocore.exceptions import ClientError
"""


def _definitions(path: str) -> dict[str, tuple[str, set[str]]]:
    """{top-level name: (its source with the comment above it, the names it uses)}."""
    with open(path, encoding="utf-8") as handle:
        text = handle.read()
    lines = text.splitlines()
    out = {}
    for node in ast.parse(text).body:
        if isinstance(node, (ast.FunctionDef, ast.ClassDef)):
            name = node.name
        elif isinstance(node, ast.Assign) and isinstance(node.targets[0], ast.Name):
            name = node.targets[0].id
        else:
            continue
        start = node.lineno - 1
        while start and lines[start - 1].startswith("# ") and not lines[start - 1].startswith("# ---"):
            start -= 1
        uses = {n.id for n in ast.walk(node) if isinstance(n, ast.Name)}
        out[name] = ("\n".join(lines[start:node.end_lineno]), uses)
    return out


def compose(entry: str, settings: dict[str, Any]) -> str:
    """One self-contained script that runs `remote.<entry>` on `settings`: the function, and only what it uses."""
    known = {**_definitions(os.path.join(HERE, "guard.py")), **_definitions(os.path.join(HERE, "remote.py"))}
    wanted, queue = set(), ["run", entry]
    while queue:
        name = queue.pop()
        if name in known and name not in wanted:
            wanted.add(name)
            queue.extend(known[name][1])
    settings = dict(settings)
    userdata = settings.pop("userdata", None)
    parts = [f"# benchmarks/aws: {entry}. Printed by the launch kit; do not edit.\n" + HEADER]
    parts += [source for name, (source, _) in known.items() if name in wanted]
    parts.append("P = " + pprint.pformat(settings, width=110, sort_dicts=False))
    if userdata is not None:
        if "'''" in userdata or userdata.endswith("\\"):
            raise Refused("the user-data holds ''' and cannot be put into a script")
        parts.append(f"P[\"userdata\"] = r'''{userdata}'''")
    parts.append(f"result = run({entry}, P)\nresult")
    return "\n\n\n".join(part.rstrip("\n") for part in parts) + "\n"


# ---------------------------------------------------------------- what every command takes


def region_default() -> str:
    return os.environ.get("VTOP_AWS_REGION") or os.environ.get("AWS_REGION") or "us-east-1"


def add_money(parser: Any) -> None:
    """The spend and the limits. The spend has no default: nothing is launched on a figure nobody read."""
    group = parser.add_argument_group("money, in USD")
    group.add_argument("--spent-month", metavar="USD", help="this month's bill so far, for the whole account")
    group.add_argument("--spent-total", metavar="USD", help="what the bill holds for the open test rounds, all months")
    group.add_argument("--unbilled", metavar="USD", help="spent in the last 48 hours on anything that this kit did not "
                       "launch, or 0. The kit's own hosts are counted from its ledger")
    group.add_argument("--spent-as-of", metavar="TIME", help="when these were read, such as 2027-01-05T12:00Z; "
                       "over an hour old is refused")
    for name, flag, what in (("month", "--cap-month", "the month"), ("total", "--cap-total", "all open rounds"),
                             ("warn", "--warn-month", "the month total above which a person decides")):
        group.add_argument(flag, default=LIMITS[name], metavar="USD",
                           help=f"a lower limit for {what} than the {LIMITS[name]:.0f} that holds; it cannot be raised")
    group.add_argument("--approved-month-usd", default=None, metavar="USD",
                       help="the month total a person accepted, above --warn-month")


def money_settings(args: Any) -> dict[str, Any]:
    caps = dict(zip(LIMITS, limits({"month": args.cap_month, "total": args.cap_total, "warn": args.warn_month})))
    return {"spend": {"month": args.spent_month, "total": args.spent_total, "unbilled": args.unbilled,
                      "as_of": args.spent_as_of},
            "caps": caps, "approved_month": args.approved_month_usd}


def add_launch(parser: Any) -> None:
    parser.add_argument("--round", required=True, help="the round's name")
    parser.add_argument("--launch", required=True, help="the launch id that launch.py printed")
    parser.add_argument("--region", default=region_default())


def launch_settings(args: Any) -> dict[str, Any]:
    if not LAUNCH_ID.match(args.launch) or not _NAME.match(args.round):
        raise Refused(f"{args.launch!r} is not a launch id (20270105t1200z), or {args.round!r} is not a round")
    return {"region": args.region, "round": args.round, "launch": args.launch}


def now() -> dt.datetime:
    return dt.datetime.now(dt.timezone.utc)


def template() -> str:
    """The user-data, without its comments: EC2 takes 16 KB."""
    with open(os.path.join(HERE, "userdata.sh.tmpl"), encoding="utf-8") as handle:
        lines = handle.read().split("\n")
    return "\n".join(line for i, line in enumerate(lines)
                     if i == 0 or not line.startswith("# ") or line + "\n" == END_OF_FAILSAFE)


def command(main: Any) -> int:
    """Run a command's main(); a refusal goes to stderr with exit status 2."""
    try:
        return main() or 0
    except Refused as why:
        print(f"refused: {why}", file=sys.stderr)
        return 2


# ---------------------------------------------------------------- the identifier scan

_OCTET = r"(?:25[0-5]|2[0-4]\d|1?\d?\d)"
# Loopback, "every address", the metadata service, and what Docker and the soak give their containers. 172.31 is not
# among Docker's here, since it is what AWS gives a host by default.
_LAB_ADDRESSES = (rf"(?:127\.{_OCTET}\.{_OCTET}\.{_OCTET}|0\.0\.0\.0|169\.254\.169\.254|10\.216\.0\.{_OCTET}|"
                  rf"172\.(?:1[7-9]|2\d|30)\.{_OCTET}\.{_OCTET}|192\.168\.{_OCTET}\.{_OCTET})(?!\w|\.\d)")
# What the labs write into every result is no identifier: their own buckets (`bench`, `vtop-link-<hash>`), the image's
# home directory, a UUID that is all digits, a number of bytes. The committed results have to pass this scan.
_IDENTIFIERS = {
    "an account number": r"(?<![0-9a-zA-Z.])(?<!-[0-9a-f]{4}-)(?<!_bytes\": )(?<!_bytes\": \")\d{12}(?![0-9a-zA-Z])",
    "an ARN with an account": r"arn:aws[a-z-]*:[^:\s]*:[^:\s]*:\d",
    "a resource id": r"\b(?:i|ami|vol|sg|subnet|vpc|eni|snap|igw|rtb|eipalloc)-(?=[0-9a-f]*\d)[0-9a-f]{8,17}\b",
    "a bucket name": r"vtop-bench-(?=[0-9a-f]*\d)[0-9a-f]{6,12}-|\bs3://(?!bench\b(?![.-])|vtop-link-[0-9a-f]{10}\b)[0-9a-z]",
    "an access key": r"\b(?:AKIA|ASIA)[0-9A-Z]{12,}",
    "an email address": r"\b[\w.+-]+@[\w-]+\.[a-z]{2,}\b",
    "an IP address": rf"\b(?=\d{{1,3}}\.\d{{1,3}}\.\d)(?<![\w.])(?<!openjdk version \\\")(?!{_LAB_ADDRESSES})"
                     rf"(?:{_OCTET}\.){{3}}{_OCTET}(?!\w|\.\d)",
    "an internal host name": r"\bip-\d+-\d+-\d+-\d+\b",
    "a home directory": r"/(?:Users|home)/(?!(?:ubuntu|vtop)\b)[A-Za-z]",
}


def author_names() -> list[str]:
    """The names in CITATION.cff, so that the scan knows whom to look for without holding a name."""
    with open(os.path.join(REPO, "CITATION.cff"), encoding="utf-8") as handle:
        return re.findall(r"^\s*(?:- )?(?:family|given)-names:\s*\"?([^\"\n]+?)\"?\s*$", handle.read(), re.M)


def scan(text: str) -> list[str]:
    """Every identifier in `text` that must not be published, as "what: the match"."""
    patterns = dict(_IDENTIFIERS)
    for name in author_names():
        patterns[f"a person's name ({len(name)} letters)"] = rf"(?i)\b{re.escape(name)}\b"
    return [f"{what}: {match.group(0)}" for what, pattern in patterns.items() for match in re.finditer(pattern, text)]


def scan_paths(paths: list[str]) -> list[str]:
    found = []
    for path in paths:
        files = [path] if os.path.isfile(path) else [
            os.path.join(root, name) for root, dirs, names in os.walk(path) if "__pycache__" not in root
            for name in names]
        if not files:
            raise Refused(f"nothing to scan at {path}")
        for name in sorted(files):
            with open(name, encoding="utf-8", errors="replace") as handle:
                for number, line in enumerate(handle, 1):
                    found += [f"{name}:{number}: {hit}" for hit in scan(line)]
    return found


def main(argv: list[str]) -> int:
    if len(argv) < 2 or argv[0] not in ("stages", "gate", "rows", "usable", "counted", "expected", "place", "scan") or (
            argv[0] == "expected" and len(argv) != 3):
        print(__doc__, file=sys.stderr)
        return 2
    if argv[0] == "rows":
        return 1 if bad_rows(argv[1]) else 0
    if argv[0] == "usable":
        return 0 if any(row.get("status") == "ok" and not no_evidence(argv[1], row)
                        for row in read_rows(argv[1])) else 1
    if argv[0] == "counted":
        gone, said = counted_snapshots(argv[1])
        print("\n".join(gone))
        print("\n".join(said), file=sys.stderr)
        return 1 if said else 0
    if argv[0] == "place":
        print("|".join(place(argv[1])))
        return 0
    if argv[0] == "scan":
        found = scan_paths(argv[1:])
        print("\n".join(found) or "no identifier found")
        return 1 if found else 0
    data = load_round(argv[1])
    if argv[0] == "expected":
        print(json.dumps(expected(data, argv[2]), indent=2))
        return 0
    print("\n".join(stage_lines(data["stages"] if argv[0] == "stages" else data["gate"]["stages"])))
    return 0


if __name__ == "__main__":
    sys.exit(command(lambda: main(sys.argv[1:])))
