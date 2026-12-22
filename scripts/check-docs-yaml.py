#!/usr/bin/env python3
"""Fail when a YAML block in the documentation does not read as one document.

The config corpus test (crates/vtop-cli/src/config_corpus.rs) reads every
fenced `yaml` block in README.md, docs/ and helm/ and checks it against the
config types. A pull request that changes only the documentation does not
build the Rust code, so a broken block passed there and failed that test in
other pull requests after the merge. This check needs no build and fails when
one of those blocks:

  - is not valid YAML;
  - holds more than one document (`---` in the middle): show two manifests in
    two blocks;
  - repeats a key in one mapping;
  - is empty, or is never closed.

What a block means stays with the Rust test.

Usage: scripts/check-docs-yaml.py [REPO_ROOT]
"""

from __future__ import annotations

import pathlib
import sys

import yaml


def blocks_of(text: str) -> list[tuple[int, str | None]]:
    """Each block as (line of its fence, text); None for one never closed.

    The same reading as `blocks_of` in config_corpus.rs.
    """
    blocks: list[tuple[int, str | None]] = []
    start, indent, body = 0, 0, []
    for number, line in enumerate(text.splitlines(), 1):
        trimmed = line.lstrip()
        if not start:
            if trimmed in ("```yaml", "```yml"):
                start, indent, body = number, len(line) - len(trimmed), []
        elif trimmed == "```":
            blocks.append((start, "\n".join(body)))
            start = 0
        else:
            cut = min(indent, len(line) - len(line.lstrip(" ")))
            body.append(line[cut:])
    if start:
        blocks.append((start, None))
    return blocks


def _repeated_key(node: yaml.Node) -> yaml.Node | None:
    children = []
    if isinstance(node, yaml.MappingNode):
        seen = set()
        for key, value in node.value:
            if isinstance(key, yaml.ScalarNode):
                if (key.tag, key.value) in seen:
                    return key
                seen.add((key.tag, key.value))
            children += [key, value]
    elif isinstance(node, yaml.SequenceNode):
        children = node.value
    return next((found for child in children if (found := _repeated_key(child))), None)


def problem_with(block: str | None) -> str | None:
    if block is None:
        return "is never closed"
    try:
        # Reads the structure only, so a tag of another tool is no error.
        node = yaml.compose(block, Loader=yaml.SafeLoader)
    except yaml.YAMLError as error:
        return "does not read as one YAML document: " + " ".join(str(error).split())
    if node is None:
        return "is empty"
    repeated = _repeated_key(node)
    if repeated is not None:
        line = repeated.start_mark.line + 1
        return f"repeats the key `{repeated.value}` in one mapping (line {line} of the block)"
    return None


def check(root: pathlib.Path) -> tuple[int, list[str]]:
    files = [root / "README.md"]
    for directory in ("docs", "helm"):
        files += sorted((root / directory).rglob("*.md"))
    count, problems = 0, []
    for path in files:
        for line, block in blocks_of(path.read_text(encoding="utf-8")):
            count += 1
            problem = problem_with(block)
            if problem:
                problems.append(f"{path.relative_to(root)}:{line}: the yaml block {problem}")
    return count, problems


def main(argv: list[str]) -> int:
    root = pathlib.Path(argv[1]) if len(argv) > 1 else pathlib.Path(__file__).resolve().parent.parent
    count, problems = check(root)
    if not count:
        problems.append("no yaml block found in README.md, docs/ and helm/")
    for problem in problems:
        print(f"docs yaml check: {problem}")
    if problems:
        return 1
    print(f"docs yaml check: each of the {count} yaml blocks reads as one document")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
