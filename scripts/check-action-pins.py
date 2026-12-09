#!/usr/bin/env python3
"""Fail when a GitHub Actions workflow uses an action that is not pinned to a commit.

A tag or a branch (`actions/checkout@v7`, `@main`) is a mutable name: whoever
controls the action's repository can move it, and the next run executes the
new code with this repository's token and secrets. A full 40-character commit
SHA cannot be moved. Every `uses` in .github/workflows, in any local
composite action under .github/actions, and in any local action a `./path`
reference names, must therefore be one of:

  - `owner/repo[/path]@<40 lowercase hex>  # <comment>`: a commit, with a
    non-empty trailing comment (by convention the version it stands for, so a
    reviewer and dependabot can read it; the check requires only that the
    comment is there);
  - `./path`: a workflow or action in this repository, pinned by the
    checkout; the action it names is read too, and must exist;
  - `docker://image@sha256:<64 hex>`: an image by digest, not by tag.

Every `uses` key is found by parsing the YAML, so a flow mapping
(`- {uses: ...}`) or a quoted key (`"uses": ...`) is seen like any other. The
version comment is read from the text, and only a block-style
`uses: value  # comment` line carries one, so a `uses` the YAML holds but no
such line spells is refused as a form this check cannot read.

Usage:
  scripts/check-action-pins.py [--root DIR]

Needs PyYAML (scripts/compat/requirements.txt pins it). Exit status: 0 every
action is pinned, 1 one is not.
"""

from __future__ import annotations

import argparse
import collections
import pathlib
import re
import sys

import yaml

ROOT = pathlib.Path(__file__).resolve().parent.parent

USES_LINE = re.compile(
    r"""^\s*(?:-\s+)?(?P<q>["']?)uses(?P=q):\s*(?P<value>["']?[^\s"'#]+["']?)\s*(?P<comment>#.*)?$"""
)
PINNED = re.compile(r"^[A-Za-z0-9_.-]+/[A-Za-z0-9_./-]+@[0-9a-f]{40}$")
DOCKER = re.compile(r"^docker://[^@\s]+@sha256:[0-9a-f]{64}$")


def pin_problem(value: object) -> str | None:
    """Why `value`, a `uses` value, is not pinned; None when it is (or is local)."""
    if not isinstance(value, str):
        return f"`{value!r}` is not an action reference this check can read"
    if value.startswith("./"):
        return None
    if value.startswith("docker://"):
        if DOCKER.match(value):
            return None
        return f"`{value}` is an image by tag; pin it by digest (docker://image@sha256:...)"
    if not PINNED.match(value):
        return f"`{value}` is not pinned to a 40-character commit SHA"
    return None


def check_line(line: str) -> str | None:
    """Why a block-style `uses:` line is unpinned or has no comment; None otherwise.

    Lines that are not a block-style `uses:` are not judged here: the YAML
    walk in `check_file` finds every `uses` key, whatever its form.
    """
    if line.lstrip().startswith("#"):
        return None
    match = USES_LINE.match(line)
    if not match:
        return None
    value = match.group("value").strip("\"'")
    problem = pin_problem(value)
    if problem:
        return problem
    comment = (match.group("comment") or "").lstrip("#").strip()
    if not value.startswith(("./", "docker://")) and not comment:
        return f"`{value}` has no trailing `# <version>` comment naming what the SHA stands for"
    return None


def uses_values(node) -> list:
    """Every value of a `uses` key anywhere in a parsed YAML document."""
    found = []
    if isinstance(node, dict):
        for key, value in node.items():
            if key == "uses":
                found.append(value)
            found.extend(uses_values(value))
    elif isinstance(node, list):
        for item in node:
            found.extend(uses_values(item))
    return found


def check_file(root: pathlib.Path, file: pathlib.Path) -> tuple[list[str], list[str], int]:
    """The problems in one file, the local `./` references it makes, and its `uses` count."""
    rel = file.relative_to(root)
    problems: list[str] = []
    text = file.read_text(encoding="utf-8")
    try:
        docs = list(yaml.safe_load_all(text))
    except yaml.YAMLError as e:
        return [f"{rel}: does not parse as YAML: {e}"], [], 0
    values = [v for doc in docs for v in uses_values(doc)]

    spelled: collections.Counter = collections.Counter()
    for number, line in enumerate(text.splitlines(), start=1):
        if line.lstrip().startswith("#"):
            continue
        match = USES_LINE.match(line)
        if match:
            spelled[match.group("value").strip("\"'")] += 1
        problem = check_line(line)
        if problem:
            problems.append(f"{rel}:{number}: {problem}")

    local: list[str] = []
    for value in values:
        problem = pin_problem(value)
        if problem:
            # Reported once: a block-style line already said it.
            if not (isinstance(value, str) and spelled[value]):
                problems.append(f"{rel}: {problem}")
            continue
        if spelled[value] > 0:
            spelled[value] -= 1
        else:
            problems.append(
                f"{rel}: `uses: {value}` is written in a form this check cannot read for its "
                "version comment; write it as a block `uses: owner/repo@<sha> # <version>` line"
            )
        if value.startswith("./"):
            local.append(value)
    return problems, local, len(values)


def workflow_files(root: pathlib.Path) -> list[pathlib.Path]:
    github = root / ".github"
    files = sorted((github / "workflows").glob("*.yml")) + sorted((github / "workflows").glob("*.yaml"))
    actions = github / "actions"
    if actions.is_dir():
        files += sorted(actions.rglob("action.yml")) + sorted(actions.rglob("action.yaml"))
    return files


def resolve_local(root: pathlib.Path, ref: str) -> pathlib.Path | None:
    """The file a `./path` reference runs: a workflow file, or an action's metadata."""
    target = (root / ref).resolve()
    if target.is_file():
        return target
    for name in ("action.yml", "action.yaml"):
        if (target / name).is_file():
            return target / name
    return None


def check(root: pathlib.Path) -> tuple[list[str], int, int]:
    """The problems, the number of files read and the number of `uses` seen."""
    root = root.resolve()
    problems: list[str] = []
    queue = workflow_files(root)
    read: set[pathlib.Path] = set()
    seen = 0
    while queue:
        file = queue.pop(0).resolve()
        if file in read:
            continue
        read.add(file)
        file_problems, local, count = check_file(root, file)
        problems.extend(file_problems)
        seen += count
        for ref in local:
            target = resolve_local(root, ref)
            if target is None:
                problems.append(f"{file.relative_to(root)}: `uses: {ref}` names no workflow or action in this repository")
            else:
                queue.append(target)
    return problems, len(read), seen


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--root", type=pathlib.Path, default=ROOT, help="the repository root")
    args = ap.parse_args(argv)
    problems, files, seen = check(args.root)
    if files == 0 or seen == 0:
        print(f"action pin check: found {files} workflow files and {seen} `uses` under {args.root}/.github; nothing was checked")
        return 1
    if problems:
        print("action pin check: an action is referenced by a name its owner can move, or in a form this check cannot read:")
        for p in problems:
            print(f"  {p}")
        return 1
    print(f"action pin check: {seen} `uses` in {files} files, every one pinned to a commit, a digest or this repository")
    return 0


if __name__ == "__main__":
    sys.exit(main())
