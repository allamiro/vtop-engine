"""The review-status note every generated comparison page carries (#744, #746, #747).

The comparison rules give the maintainers of each open-source tool a right of
reply (rule 20: the configuration files and the method are posted for them to
review). Nothing in the repository records that a review has happened, so each
generated page says so, near the top: the configurations and results have not
been reviewed by those maintainers, where each tool's exact configuration is
committed, and how to send a correction. Every generator that writes a page
under docs/benchmarks/ draws the note from `lines`, so the wording is one
source and a page cannot omit it (`tests/test_reply_note.py` checks every
committed page).

When a review does happen, change `STATUS` here and regenerate; the pages
follow.
"""
from __future__ import annotations

import os
import posixpath
from collections.abc import Mapping, Sequence

HERE = os.path.dirname(os.path.realpath(__file__))
REPO = os.path.dirname(os.path.dirname(HERE))
REPO_URL = "https://github.com/allamiro/vtop-engine"

# The first words of the note's heading line: the test looks for exactly this on every page.
HEADING = "**Not yet reviewed by the other tools' maintainers.**"

STATUS = (
    "The configurations and results on this page have not been reviewed by the maintainers of the other "
    "tools named here. The VTOP project chose each configuration and ran each tool; a setting may be wrong "
    "for a tool, or a better one missed. Corrections are welcome: open an issue or a pull request on "
    f"[the VTOP repository]({REPO_URL})."
)


class Tool:
    """One tool and the committed paths (repo-relative; a trailing `/` is a directory) of its configuration."""

    __slots__ = ("name", "paths", "files")

    def __init__(self, name: str, paths: Sequence[str], files: Sequence[str] = ()):
        self.name = name
        self.paths = tuple(paths)
        self.files = tuple(files)


_K = "benchmarks/kafka_compare/"

# The Kafka comparison's pages (kafka-comparison, kafka-failover, kafka-crash): the files each run's harness
# brings the two systems up from, by page.
KAFKA_TOOLS: dict[str, tuple[Tool, ...]] = {
    "throughput": (
        Tool("Apache Kafka", [_K + "compose.kafka.yml"]),
        Tool("VTOP", [_K + "compose.vtop.yml", _K + "vtop/leader.yaml", _K + "vtop/follower-1.yaml",
                      _K + "vtop/follower-2.yaml"]),
    ),
    "failover": (
        Tool("Apache Kafka", [_K + "compose.kafka.yml"]),
        Tool("VTOP", [_K + "compose.vtop-ha.yml", _K + "vtop/ha-node-1.yaml", _K + "vtop/ha-node-2.yaml",
                      _K + "vtop/ha-node-3.yaml", _K + "vtop/failover-driver.sh"]),
        Tool("Timeout profiles (both systems)", [_K + "profiles.py"]),
    ),
    "crash": (
        Tool("Apache Kafka", [_K + "compose.kafka.yml", _K + "crash/compose.kafka.crash.yml",
                              _K + "crash/compose.kafka.fsync-parity.yml"]),
        Tool("VTOP", [_K + "compose.vtop.yml", _K + "crash/compose.vtop.crash.yml",
                      _K + "crash/leader-group-commit-off.yaml", _K + "crash/leader-group-commit-on.yaml"]),
    ),
}


def tools_from_configs(names: Mapping[str, str], configs: Mapping[str, Mapping[str, Mapping[str, str]]],
                       systems: Sequence[str]) -> list[Tool]:
    """One Tool per system from a run's `environment.json` `configs`: the directory of each committed
    configuration file the run used (`benchmarks/<kind>_compare/tools/<system>/`, which also holds the files a
    tool needs beside its profile, such as a Dockerfile) and the profile files' names."""
    out = []
    for system in systems:
        entries = [entry for entry in (configs.get(system) or {}).values() if entry.get("path")]
        dirs = sorted({os.path.dirname(entry["path"]) + "/" for entry in entries})
        files = sorted({os.path.basename(entry["path"]) for entry in entries})
        out.append(Tool(names[system], dirs, files))
    return out


def merge(tools: Sequence[Tool]) -> list[Tool]:
    """One Tool per name, the paths and files of the repeats joined (a summary reads several runs)."""
    seen: dict[str, Tool] = {}
    for tool in tools:
        if tool.name in seen:
            old = seen[tool.name]
            seen[tool.name] = Tool(tool.name, sorted(set(old.paths) | set(tool.paths)),
                                   sorted(set(old.files) | set(tool.files)))
        else:
            seen[tool.name] = tool
    return list(seen.values())


def _link(path: str, prefix: str) -> str:
    return f"[`{path}`]({prefix}{path})"


def lines(tools: Sequence[Tool], prefix: str, rules_href: str) -> list[str]:
    """The note as Markdown lines (a blockquote, a blank line after), for a page whose directory is `prefix`
    from the repository root (`../../` for docs/benchmarks/). `rules_href` is the link to the fairness rules."""
    out = [
        f"> {HEADING} {STATUS} This is the right of reply in [fairness rule 20]({rules_href}).",
    ]
    if tools:
        out += [">",
                "> Where each tool's exact configuration, as run, is committed (each run's `environment.json` "
                "also records it verbatim):",
                ">"]
    for tool in tools:
        where = ", ".join(_link(path, prefix) for path in tool.paths)
        files = f" (files run: {', '.join(f'`{name}`' for name in tool.files)})" if tool.files else ""
        out.append(f"> - {tool.name}: {where}{files}")
    out.append("")
    return out


def _under_docs(doc_path: str) -> list[str] | None:
    """The directory components of a page below its `docs/` directory, or None when it is not under one: the
    repository's docs/ tree is where every generated page lives, and a test may write one into a scratch copy
    of it, so the links are read off the page's own position, not this checkout's."""
    parts = os.path.dirname(os.path.abspath(doc_path)).split(os.sep)
    if "docs" not in parts:
        return None
    return parts[len(parts) - 1 - parts[::-1].index("docs") + 1:]


def prefix_for(doc_path: str, repo: str = REPO) -> str:
    """The relative prefix from a page's directory to the repository root, with a trailing slash."""
    below = _under_docs(doc_path)
    if below is not None:
        return "../" * (len(below) + 1)
    rel = os.path.relpath(repo, os.path.dirname(os.path.abspath(doc_path)))
    return "" if rel == "." else rel.replace(os.sep, "/") + "/"


def rules_href(doc_path: str, repo: str = REPO) -> str:
    """The link from a page to the summary page's fairness rules (an in-page anchor on the summary itself)."""
    if os.path.basename(doc_path) == "comparison-summary.md":
        return "#fairness-rules"
    below = _under_docs(doc_path)
    if below is not None:
        here = "/".join(below) or "."
        return posixpath.relpath("benchmarks/comparison-summary.md", here) + "#fairness-rules"
    summary = os.path.join(repo, "docs", "benchmarks", "comparison-summary.md")
    return os.path.relpath(summary, os.path.dirname(os.path.abspath(doc_path))).replace(os.sep, "/") + "#fairness-rules"
