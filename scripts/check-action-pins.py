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
    checkout; the action it names is read too, and must exist. A path under
    `./.workflow-source/` is the same file of the commit the workflow itself
    comes from: an earlier step of the job must check that commit out there
    (release.yml does, because it builds the tree of a tag);
  - `docker://image@sha256:<64 hex>`: an image by digest, not by tag.

Every `uses` key is found by parsing the YAML, so a flow mapping
(`- {uses: ...}`) or a quoted key (`"uses": ...`) is seen like any other. The
comment is read from the line the parsed value sits on, right after the
value, so only a block-style `uses: value  # comment` carries one; any other
form (a flow mapping, a value split across lines) is refused as one this
check cannot read, and a comment spelled elsewhere in the file (inside a
`run: |` script, say) cannot stand in for it.

Usage:
  scripts/check-action-pins.py [--root DIR]

Needs PyYAML (scripts/compat/requirements.txt pins it). Exit status: 0 every
action is pinned, 1 one is not.
"""

from __future__ import annotations

import argparse
import pathlib
import re
import sys

import yaml

ROOT = pathlib.Path(__file__).resolve().parent.parent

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


def uses_nodes(node, seen: set[int] | None = None) -> list:
    """Every value node of a `uses` key anywhere in a composed YAML tree.

    Composed nodes keep their position in the text, so each value's comment
    is read from the line the value itself sits on, not from any line that
    happens to spell the same value (a `run: |` script, say).
    """
    seen = set() if seen is None else seen
    if id(node) in seen:
        return []
    seen.add(id(node))
    found = []
    if isinstance(node, yaml.MappingNode):
        for key, value in node.value:
            if isinstance(key, yaml.ScalarNode) and key.value == "uses":
                found.append(value)
            found.extend(uses_nodes(value, seen))
    elif isinstance(node, yaml.SequenceNode):
        for item in node.value:
            found.extend(uses_nodes(item, seen))
    return found


TRAILING_COMMENT = re.compile(r"^\s+#\s*(?P<comment>.*?)\s*$")


def node_problem(lines: list[str], node) -> str | None:
    """Why one `uses` value node is unpinned or carries no comment; None otherwise."""
    if not isinstance(node, yaml.ScalarNode):
        return pin_problem(node)
    value = node.value
    problem = pin_problem(value)
    if problem or value.startswith(("./", "docker://")):
        return problem
    start, end = node.start_mark, node.end_mark
    if start.line != end.line:
        return f"`{value}` spans lines; write it as one block `uses: owner/repo@<sha> # <version>` line"
    rest = lines[end.line][end.column:] if end.line < len(lines) else ""
    match = TRAILING_COMMENT.match(rest)
    if match is None:
        if rest.strip():
            return (
                f"`uses: {value}` is written in a form this check cannot read for its version "
                "comment; write it as a block `uses: owner/repo@<sha> # <version>` line"
            )
        return f"`{value}` has no trailing `# <version>` comment naming what the SHA stands for"
    if not match.group("comment"):
        return f"`{value}` has no trailing `# <version>` comment naming what the SHA stands for"
    return None


WORKFLOW_SOURCE = "./.workflow-source/"


def workflow_source_problems(document) -> list[str]:
    """The `./.workflow-source/` steps with no earlier checkout of the workflow's own commit."""
    problems = []
    jobs = document.get("jobs") if isinstance(document, dict) else None
    for name, job in (jobs if isinstance(jobs, dict) else {}).items():
        fetched = False
        for step in (job.get("steps") if isinstance(job, dict) else None) or []:
            if not isinstance(step, dict):
                continue
            uses, given = str(step.get("uses", "")), step.get("with") or {}
            if uses.startswith("actions/checkout@") and given.get("path") == ".workflow-source":
                fetched = given.get("ref") == "${{ github.workflow_sha }}" and "repository" not in given
            if uses.startswith(WORKFLOW_SOURCE) and not fetched:
                problems.append(
                    f"job {name}: `uses: {uses}` has no earlier checkout of "
                    "`${{ github.workflow_sha }}` into .workflow-source"
                )
    return problems


def check_file(root: pathlib.Path, file: pathlib.Path) -> tuple[list[str], list[str], int]:
    """The problems in one file, the local `./` references it makes, and its `uses` count."""
    rel = file.relative_to(root)
    text = file.read_text(encoding="utf-8")
    try:
        docs = list(yaml.compose_all(text, Loader=yaml.SafeLoader))
    except yaml.YAMLError as e:
        return [f"{rel}: does not parse as YAML: {e}"], [], 0
    lines = text.splitlines()
    nodes = [n for doc in docs if doc is not None for n in uses_nodes(doc)]

    problems = [f"{rel}: {p}" for doc in yaml.safe_load_all(text) for p in workflow_source_problems(doc)]
    local: list[str] = []
    for node in nodes:
        problem = node_problem(lines, node)
        if problem:
            problems.append(f"{rel}:{node.start_mark.line + 1}: {problem}")
            continue
        if node.value.startswith("./"):
            local.append(node.value)
    return problems, local, len(nodes)


def workflow_files(root: pathlib.Path) -> list[pathlib.Path]:
    github = root / ".github"
    files = sorted((github / "workflows").glob("*.yml")) + sorted((github / "workflows").glob("*.yaml"))
    actions = github / "actions"
    if actions.is_dir():
        files += sorted(actions.rglob("action.yml")) + sorted(actions.rglob("action.yaml"))
    return files


def resolve_local(root: pathlib.Path, ref: str) -> pathlib.Path | None:
    """The file a `./path` reference runs: a workflow file, or an action's metadata."""
    if ref.startswith(WORKFLOW_SOURCE):
        ref = ref[len(WORKFLOW_SOURCE):]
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
