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

When a review does happen, change `REVIEW_STATUS` here and regenerate; the
pages and the test follow, because both read the one value.
"""
from __future__ import annotations

import os
from collections.abc import Mapping, Sequence

HERE = os.path.dirname(os.path.realpath(__file__))
REPO = os.path.dirname(os.path.dirname(HERE))
REPO_URL = "https://github.com/allamiro/vtop-engine"

# The note's bold heading and its first paragraph, as one value so they cannot disagree: a page whose heading
# says "not yet reviewed" cannot carry a paragraph that says it was. The test reads both from here.
REVIEW_STATUS = (
    "**Not yet reviewed by the other tools' maintainers.**",
    "The configurations and results on this page have not been reviewed by the maintainers of the other "
    "tools named here. The VTOP project chose each configuration and ran each tool; a setting may be wrong "
    "for a tool, or a better one missed. Corrections are welcome: open an issue or a pull request on "
    f"[the VTOP repository]({REPO_URL}).",
)
HEADING, STATUS = REVIEW_STATUS

# What the lists below are, said once: the text a run used is in its environment.json, the files are where
# it was taken from, and a committed file can have changed since a run (the run's own record is the authority).
SOURCE_NOTE = (
    "The exact text each tool ran with is recorded verbatim in the run's `environment.json` (linked below). "
    "These are the committed files it was taken from, and a file can have changed since the run:"
)


class Tool:
    """One tool: `files` are the committed configuration files of the run (repo-relative), `dirs` the directories
    that hold them and whatever else the tool needs beside them (a Dockerfile, a worker config)."""

    __slots__ = ("name", "files", "dirs")

    def __init__(self, name: str, files: Sequence[str] = (), dirs: Sequence[str] = ()):
        self.name = name
        self.files = tuple(files)
        self.dirs = tuple(dirs)


_K = "benchmarks/kafka_compare/"

# The Kafka comparison pages (kafka-comparison = "throughput", kafka-failover, kafka-crash): for each page, the
# key a run's `environment.json` `configs` records a file under -> (tool, the committed file it was read from).
# Only the keys the run recorded are listed, so a page names the files its own run used and no others.
KAFKA_FILES: dict[str, dict[str, tuple[str, str]]] = {
    "throughput": {
        "kafka_compose": ("Apache Kafka", _K + "compose.kafka.yml"),
        "kafka_fsync_parity_override": ("Apache Kafka", _K + "compose.kafka.fsync-parity.yml"),
        "vtop_compose": ("VTOP", _K + "compose.vtop.yml"),
        "vtop_leader": ("VTOP", _K + "vtop/leader.yaml"),
        "vtop_follower_1": ("VTOP", _K + "vtop/follower-1.yaml"),
        "vtop_follower_2": ("VTOP", _K + "vtop/follower-2.yaml"),
    },
    "failover": {
        "kafka_compose": ("Apache Kafka", _K + "compose.kafka.yml"),
        "vtop_compose": ("VTOP", _K + "compose.vtop-ha.yml"),
        "vtop_node_1": ("VTOP", _K + "vtop/ha-node-1.yaml"),
        "vtop_node_2": ("VTOP", _K + "vtop/ha-node-2.yaml"),
        "vtop_node_3": ("VTOP", _K + "vtop/ha-node-3.yaml"),
        "vtop_driver": ("VTOP", _K + "vtop/failover-driver.sh"),
    },
    "crash": {
        "kafka_compose": ("Apache Kafka", _K + "compose.kafka.yml"),
        "kafka_crash_override": ("Apache Kafka", _K + "crash/compose.kafka.crash.yml"),
        "kafka_fsync_parity_override": ("Apache Kafka", _K + "crash/compose.kafka.fsync-parity.yml"),
        "vtop_compose": ("VTOP", _K + "compose.vtop.yml"),
        "vtop_crash_override": ("VTOP", _K + "crash/compose.vtop.crash.yml"),
        "vtop_leader": ("VTOP", _K + "vtop/leader.yaml"),
        "vtop_follower_1": ("VTOP", _K + "vtop/follower-1.yaml"),
        "vtop_follower_2": ("VTOP", _K + "vtop/follower-2.yaml"),
        "vtop_leader_group_commit_off": ("VTOP", _K + "crash/leader-group-commit-off.yaml"),
        "vtop_leader_group_commit_on": ("VTOP", _K + "crash/leader-group-commit-on.yaml"),
        "ack_producer_dockerfile": ("Load client and fault driver (both systems)", _K + "crash/client/Dockerfile"),
        "ack_producer_java": ("Load client and fault driver (both systems)", _K + "crash/client/AckProducer.java"),
        "powercut": ("Load client and fault driver (both systems)", _K + "crash/powercut.sh"),
    },
}

# A group-commit run's leader config is the shipped one with `group_commit:` set, written per setting.
GENERATED_PREFIXES = {"vtop_leader_group_commit_": ("VTOP", _K + "vtop/leader.yaml")}

# What a page's harness sets on the client and the faults, in code rather than in a config file, and the
# timeout profile table: always listed, since they decide what ran.
KAFKA_CODE: dict[str, tuple[Tool, ...]] = {
    "throughput": (Tool("Load client (both systems)", [_K + "run.py"]),),
    "failover": (Tool("Load client, fault driver and timeout profiles (both systems)",
                      [_K + "failover.py", _K + "profiles.py"]),),
    "crash": (Tool("Load client and fault driver (both systems)", [_K + "crash.py"]),),
}


def _ran_fsync_parity(env: Mapping[str, object]) -> bool:
    """Whether a throughput run's end-to-end stage ran Kafka under `fsync-parity`, which layers
    compose.kafka.fsync-parity.yml over the base file (run.py `compose_files`)."""
    matrix = env.get("matrix")
    e2e = matrix.get("e2e") if isinstance(matrix, Mapping) else None
    return isinstance(e2e, Mapping) and "fsync-parity" in (e2e.get("extra_profiles") or [])


def kafka_tools(page: str, env: Mapping[str, object]) -> list[Tool]:
    """The tools of one Kafka comparison page: the committed files the run recorded under `configs`, then the
    code that sets the client and the faults. A throughput run recorded before run.py wrote the `fsync-parity`
    override under `configs` still used it when its matrix ran that profile, so it is listed for such a run too."""
    recorded = dict(env.get("configs") or {})
    if page == "throughput" and _ran_fsync_parity(env):
        recorded.setdefault("kafka_fsync_parity_override", "")
    order: list[str] = []
    files: dict[str, list[str]] = {}
    for key in recorded:
        found = KAFKA_FILES[page].get(key) or next(
            (hit for prefix, hit in GENERATED_PREFIXES.items() if key.startswith(prefix)), None)
        if found is None:
            continue
        name, path = found
        if name not in files:
            order.append(name)
            files[name] = []
        if path not in files[name]:
            files[name].append(path)
    # The two systems first, whatever order the run recorded its files in.
    order.sort(key=lambda name: {"Apache Kafka": 0, "VTOP": 1}.get(name, 2))
    out = [Tool(name, files[name]) for name in order]
    for extra in KAFKA_CODE[page]:
        for i, tool in enumerate(out):
            if tool.name == extra.name:
                out[i] = Tool(tool.name, [*tool.files, *extra.files])
                break
        else:
            out.append(extra)
    return out


def tools_from_configs(names: Mapping[str, str], configs: Mapping[str, Mapping[str, Mapping[str, str]]],
                       systems: Sequence[str], run_dir: str | None = None) -> list[Tool]:
    """One Tool per system from a run's `environment.json` `configs`: each committed profile file the run used,
    and the directory that holds them (`benchmarks/<kind>_compare/tools/<system>/`, which also has the files a
    tool needs beside its profile, such as a worker config or a Dockerfile). When the run keeps the files as
    rendered for each cell (`run_dir` is the repo-relative run directory), that directory is listed too: a
    template such as VTOP's `config.yaml.in` is committed with its placeholders, and the rendered file is the
    one that ran."""
    out = []
    for system in systems:
        entries = [entry for entry in (configs.get(system) or {}).values() if entry.get("path")]
        files = sorted({entry["path"] for entry in entries})
        dirs = sorted({os.path.dirname(entry["path"]) + "/" for entry in entries})
        out.append(Tool(names[system], files, dirs))
    return out


def rendered(run_dir: str, repo: str) -> list[Tool]:
    """The run's own `configs/` directory (the files as rendered for each cell), when it has one. It is named by
    its run: a page that reads several runs (the summary) lists only the runs that keep one, so "all tools" would
    claim files the other runs' tools never had."""
    path = os.path.join(run_dir, "configs")
    if not os.path.isdir(path):
        return []
    rel = os.path.relpath(path, repo).replace(os.sep, "/") + "/"
    run_id = os.path.basename(os.path.normpath(run_dir))
    return [Tool(f"As rendered for each cell of run `{run_id}`", dirs=[rel])]


def merge(tools: Sequence[Tool]) -> list[Tool]:
    """One Tool per name, the files and directories of the repeats joined (a summary reads several runs)."""
    seen: dict[str, Tool] = {}
    for tool in tools:
        if tool.name in seen:
            old = seen[tool.name]
            seen[tool.name] = Tool(tool.name, sorted(set(old.files) | set(tool.files)),
                                   sorted(set(old.dirs) | set(tool.dirs)))
        else:
            seen[tool.name] = tool
    return list(seen.values())


def _link(path: str, prefix: str) -> str:
    return f"[`{path}`]({prefix}{path})"


def lines(tools: Sequence[Tool], prefix: str, rules_href: str) -> list[str]:
    """The note as Markdown lines (a blockquote, a blank line after), for a page whose directory is `prefix`
    from the repository root (`../../` for docs/benchmarks/). `rules_href` is the link to the fairness rules."""
    out = [f"> {HEADING} {STATUS} This is the right of reply in [fairness rule 20]({rules_href})."]
    if tools:
        out += [">", f"> {SOURCE_NOTE}", ">"]
    for tool in tools:
        parts = []
        if tool.files:
            parts.append("files " + ", ".join(_link(path, prefix) for path in tool.files))
        if tool.dirs:
            parts.append(("and everything in " if tool.files else "all files in ")
                         + ", ".join(_link(path, prefix) for path in tool.dirs))
        out.append(f"> - {tool.name}: {'; '.join(parts)}")
    out.append("")
    return out


def _under_docs(doc_path: str) -> list[str] | None:
    """The directory components of a page below the repository's `docs/benchmarks/` (empty for a page directly in
    it), or None when it is not under such a directory. Every generated page lives there, and a test may write
    one into a scratch copy of the tree, so the links are read off the page's own position, not this checkout's."""
    parts = os.path.dirname(os.path.abspath(doc_path)).split(os.sep)
    for i in range(len(parts) - 1, 0, -1):
        if parts[i - 1] == "docs" and parts[i] == "benchmarks":
            return parts[i + 1:]
    return None


def prefix_for(doc_path: str, repo: str = REPO) -> str:
    """The relative prefix from a page's directory to the repository root, with a trailing slash."""
    below = _under_docs(doc_path)
    if below is not None:
        return "../" * (len(below) + 2)
    rel = os.path.relpath(repo, os.path.dirname(os.path.abspath(doc_path)))
    return "" if rel == "." else rel.replace(os.sep, "/") + "/"


def rules_href(doc_path: str, repo: str = REPO) -> str:
    """The link from a page to the summary page's fairness rules (an in-page anchor on the summary itself)."""
    if os.path.basename(doc_path) == "comparison-summary.md":
        return "#fairness-rules"
    below = _under_docs(doc_path)
    if below is not None:
        return "../" * len(below) + "comparison-summary.md#fairness-rules"
    summary = os.path.join(repo, "docs", "benchmarks", "comparison-summary.md")
    return os.path.relpath(summary, os.path.dirname(os.path.abspath(doc_path))).replace(os.sep, "/") + "#fairness-rules"
