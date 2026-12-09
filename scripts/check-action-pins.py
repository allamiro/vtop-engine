#!/usr/bin/env python3
"""Fail when a GitHub Actions workflow uses an action that is not pinned to a commit.

A tag or a branch (`actions/checkout@v7`, `@main`) is a mutable name: whoever
controls the action's repository can move it, and the next run executes the
new code with this repository's token and secrets. A full 40-character commit
SHA cannot be moved. Every `uses:` in .github/workflows (and in any local
composite action under .github/actions) must therefore be one of:

  - `owner/repo[/path]@<40 hex>  # <version>`: a commit, with the version it
    stands for in a trailing comment, so a reviewer and dependabot can read it;
  - `./path`: a workflow or action in this repository, pinned by the checkout;
  - `docker://image@sha256:<64 hex>`: an image by digest, not by tag.

The check reads the files as text, a line at a time, so it needs no YAML
library and sees a `uses:` wherever it is (a step, a reusable-workflow job).
Comment lines are skipped.

Usage:
  scripts/check-action-pins.py [--root DIR]

Exit status: 0 every action is pinned, 1 one is not.
"""

from __future__ import annotations

import argparse
import pathlib
import re
import sys

ROOT = pathlib.Path(__file__).resolve().parent.parent

USES = re.compile(r"""^\s*(?:-\s+)?uses:\s*(?P<value>["']?[^\s"'#]+["']?)\s*(?P<comment>#.*)?$""")
PINNED = re.compile(r"^[A-Za-z0-9_.-]+/[A-Za-z0-9_./-]+@[0-9a-f]{40}$")
DOCKER = re.compile(r"^docker://[^@\s]+@sha256:[0-9a-f]{64}$")


def check_line(line: str) -> str | None:
    """Why `line` is an unpinned `uses:`, or None when it is pinned or not a `uses:`."""
    if line.lstrip().startswith("#"):
        return None
    match = USES.match(line)
    if not match:
        if re.match(r"^\s*(?:-\s+)?uses:", line):
            return "a `uses:` this check cannot read; write it as `uses: owner/repo@<sha> # <version>`"
        return None
    value = match.group("value").strip("\"'")
    comment = (match.group("comment") or "").lstrip("#").strip()
    if value.startswith("./"):
        return None
    if value.startswith("docker://"):
        if DOCKER.match(value):
            return None
        return f"`{value}` is an image by tag; pin it by digest (docker://image@sha256:...)"
    if not PINNED.match(value):
        return f"`{value}` is not pinned to a 40-character commit SHA"
    if not comment:
        return f"`{value}` has no trailing `# <version>` comment naming what the SHA stands for"
    return None


def workflow_files(root: pathlib.Path) -> list[pathlib.Path]:
    github = root / ".github"
    files = sorted((github / "workflows").glob("*.yml")) + sorted((github / "workflows").glob("*.yaml"))
    actions = github / "actions"
    if actions.is_dir():
        files += sorted(actions.rglob("action.yml")) + sorted(actions.rglob("action.yaml"))
    return files


def check(root: pathlib.Path) -> tuple[list[str], int, int]:
    """The problems, the number of files read and the number of `uses:` lines seen."""
    problems: list[str] = []
    files = workflow_files(root)
    seen = 0
    for file in files:
        rel = file.relative_to(root)
        for number, line in enumerate(file.read_text(encoding="utf-8").splitlines(), start=1):
            if not line.lstrip().startswith("#") and re.match(r"^\s*(?:-\s+)?uses:", line):
                seen += 1
            problem = check_line(line)
            if problem:
                problems.append(f"{rel}:{number}: {problem}")
    return problems, len(files), seen


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--root", type=pathlib.Path, default=ROOT, help="the repository root")
    args = ap.parse_args(argv)
    problems, files, seen = check(args.root)
    if files == 0 or seen == 0:
        print(f"action pin check: found {files} workflow files and {seen} `uses:` lines under {args.root}/.github; nothing was checked")
        return 1
    if problems:
        print("action pin check: an action is referenced by a name its owner can move:")
        for p in problems:
            print(f"  {p}")
        return 1
    print(f"action pin check: {seen} `uses:` in {files} files, every one pinned to a commit, a digest or this repository")
    return 0


if __name__ == "__main__":
    sys.exit(main())
