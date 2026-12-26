"""environment.json for a cross-product run (#744 section 4.2): what was measured, where, with what.

The `comparable` block is what makes two runs comparable: host, Docker VM,
limits, every image and connector pin, the store build, the VTOP commit and the
host class. It is hashed into `env_fingerprint`, which every CSV row carries,
so rows from two environments can never be drawn as one (rule 9). Each tool's
configuration file is recorded verbatim with its sha256 under `configs`
(rule 13), and the telemetry setting each one carries under `telemetry`
(rule 19).

A configuration file that differs from HEAD is refused before a run starts
(`config_drift`): the CSV records the hash of what ran, and a reader must be
able to find that file in the commit the run names.

`vtop_commit` is the engine's commit (`engine_commit`: the last commit that
changed what the image is built from, or `VTOP_ENGINE_REF`), not the
checkout's HEAD: a harness laid over a release tag and committed (an overlay)
would otherwise be recorded as the engine. HEAD is `harness_commit`, a
top-level key beside `host_metadata` and outside the fingerprint, so a resume
after a harness-only commit is not refused for it.
"""
from __future__ import annotations

import datetime as dt
import json
import os
import platform
import re
import shlex
import subprocess
import sys
from collections.abc import Iterable
from typing import Any

from compare_common import hostmeta, schema
from compare_common import plan as plans

BENCH = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
REPO = os.path.dirname(BENCH)
STORE_LABEL = "MinIO (lab build, upstream archived)"


def utc_now() -> str:
    return dt.datetime.now(dt.timezone.utc).replace(microsecond=0).isoformat()


def git(*args: str, repo: str = REPO) -> str:
    return subprocess.run(["git", "-C", repo, *args], check=True, capture_output=True, text=True).stdout.strip()


def config_drift(paths: Iterable[str], repo: str = REPO) -> list[str]:
    """The configuration files (repo-relative) whose working copy is not HEAD's, staged or not, or untracked."""
    paths = sorted(set(paths))
    if not paths:
        return []
    out = subprocess.run(["git", "-C", repo, "status", "--porcelain", "--untracked-files=all", "--", *paths],
                         check=True, capture_output=True, text=True).stdout
    return [line[3:] for line in out.splitlines() if line.strip()]


# What docker/Dockerfile builds the VTOP image from: kafka_compare.run.BUILD_INPUTS and lab.engine_tree() name the
# same paths. `.cargo/config.toml` sets build flags, so a commit that changes only it is a new engine.
ENGINE_INPUTS = ("Cargo.toml", "Cargo.lock", ".cargo", "crates", "docker")


class EngineRefRefused(ValueError):
    """VTOP_ENGINE_REF names no commit, or one whose engine inputs differ from the checkout's."""


def _tree(rev: str, path: str, repo: str) -> str:
    """The object id of `path` at `rev`, or "" when it is not there."""
    done = subprocess.run(["git", "-C", repo, "rev-parse", "--verify", "--quiet", f"{rev}:{path}"],
                          capture_output=True, text=True)
    return done.stdout.strip() if done.returncode == 0 else ""


def engine_commit(repo: str = REPO, ref: str | None = None) -> str:
    """The commit recorded as `vtop_commit`: `ref` (default: the environment's VTOP_ENGINE_REF) when given, else the
    last commit that touched the engine's build inputs.

    A ref is refused unless every engine input (`ENGINE_INPUTS`) is the same tree at the ref as at HEAD: the image
    is built from the checkout, so the commit recorded must describe what it was built from."""
    ref = os.environ.get("VTOP_ENGINE_REF", "") if ref is None else ref
    if not ref:
        return git("log", "-1", "--format=%H", "--", *ENGINE_INPUTS, repo=repo)
    done = subprocess.run(["git", "-C", repo, "rev-parse", "--verify", "--quiet", f"{ref}^{{commit}}"],
                          capture_output=True, text=True)
    if done.returncode != 0:
        raise EngineRefRefused(f"VTOP_ENGINE_REF={ref!r} names no commit in this repository")
    sha = done.stdout.strip()
    differ = [path for path in ENGINE_INPUTS if _tree(sha, path, repo) != _tree("HEAD", path, repo)]
    if differ:
        raise EngineRefRefused(f"VTOP_ENGINE_REF={ref!r} ({sha[:12]}) is not the engine this checkout builds: "
                               f"{', '.join(differ)} differ from HEAD's, so the image would be misdescribed")
    return sha


RELEASE_TAG = re.compile(r"^v\d+\.\d+\.\d+(-rc\.\d+)?$")
UNRELEASED = "unreleased"


def engine_release(ref: str | None = None) -> str:
    """The release recorded as `vtop_release` beside `vtop_commit`: the tag that VTOP_ENGINE_REF names, or `unreleased`
    for an engine built from a commit. `engine_commit` has checked that the tag is what the checkout builds."""
    ref = os.environ.get("VTOP_ENGINE_REF", "") if ref is None else ref
    return ref if RELEASE_TAG.match(ref) else UNRELEASED


def engine_ref_refusal(repo: str = REPO) -> str | None:
    """Why VTOP_ENGINE_REF is refused (`engine_commit`), for a runner to print and exit 2 on before any Docker work,
    or None when it is unset or names this checkout's engine."""
    try:
        engine_commit(repo=repo)
    except EngineRefRefused as exc:
        return f"refused: {exc}"
    return None


def harness_commit(repo: str = REPO) -> str:
    """The checkout's HEAD: the harness that ran (`harness_commit`, beside `vtop_commit`)."""
    return git("rev-parse", "HEAD", repo=repo)


# Other runs' output directories: an untracked one does not make this run's checkout dirty (#599).
_RESULTS = re.compile(r"^benchmarks/[^/]+/results/")


def worktree_dirty(repo: str = REPO) -> bool:
    """Whether the checkout differs from HEAD in a way that matters to a run: any modified, staged or deleted
    tracked file (results included), or any untracked file outside `benchmarks/*/results/`. The results of
    another run, not yet committed, are not a change to what this run executes."""
    out = subprocess.run(["git", "-C", repo, "status", "--porcelain", "--untracked-files=all"], check=True,
                         capture_output=True, text=True).stdout
    for line in out.splitlines():
        if not line.strip():
            continue
        status, path = line[:2], line[3:].strip('"')
        if status == "??" and _RESULTS.match(path):
            continue
        return True
    return False


# The variables that change what a run is; a command line without them would not repeat it.
COMMAND_VARIABLES = ("VTOP_ENGINE_REF", "VTOP_SOURCE_CPUS", "VTOP_SOURCE_MEMORY", "VTOP_LAB_SUBNET")


OUTSIDE = "<outside the repository>"


# The options of the comparison runners whose value is a path, whatever it looks like.
PATH_OPTIONS = ("--plans", "--results", "--check")


def _public_path(argument: str, option: str = "") -> str:
    """An argument with any path made safe to publish and right from the repository root: one inside the repository
    relative to its root, one outside it as its last part only (a home directory names its owner). A relative path is
    read from the directory the runner was started in. `option` is the argument before this one."""
    flag, equals, value = argument.partition("=") if argument.startswith("--") else ("", "", argument)
    named = value and (flag or option) in PATH_OPTIONS
    if not (named or value.startswith(("/", "~", "..")) or os.sep in value):
        return argument
    path = os.path.realpath(os.path.expanduser(value))
    inside = os.path.relpath(path, os.path.realpath(REPO))
    if inside.split(os.sep)[0] == os.pardir:
        inside = f"{OUTSIDE}/{os.path.basename(path)}"
    return f"{flag}{equals}{inside}"


def command_line(script: str, argv: list[str] | None) -> str:
    """The command that started this run, from the repository root: the variables above that are set, the script and
    its arguments as they were given, but for paths (`_public_path`). environment.json's `commands` holds it, and one
    more for each `--resume`, so a published run can be repeated from its own record. Outside the fingerprint: a
    resume has another command."""
    given = [f"{name}={os.environ[name]}" for name in COMMAND_VARIABLES if os.environ.get(name)]
    arguments = sys.argv[1:] if argv is None else argv
    return shlex.join([*given, "python3", script, *map(_public_path, arguments, ["", *arguments])])


def host_label(docker_platform: str) -> str:
    """environment.json's `label`, from what Docker said it is (`Server.Platform.Name`), never assumed."""
    if "Desktop" in docker_platform:
        return "single host, Docker Desktop; indicative, not a production benchmark"
    if "Docker Engine" in docker_platform:
        return "single Linux host, Docker Engine; indicative, not a production benchmark"
    return f"single host, {docker_platform or 'Docker'}; indicative, not a production benchmark"


def check_host_class(plan: dict[str, Any], requested: str | None, instance_type: str | None = None) -> None:
    """Refuse a `laptop` host class on a cloud instance (#747: the v0.11.1 link smoke on EC2 was recorded as
    `laptop`), whether the plan says it or `--host-class laptop` does, and whether the run is new or resumed.
    Whether that host is `dedicated` or `hosted` is the operator's statement, so it is refused, never guessed. A
    host whose instance type is unknown (a laptop, a non-EC2 runner, `VTOP_BENCH_NO_IMDS=1`) passes."""
    if (requested or plan.get("host_class")) != "laptop":
        return
    found = hostmeta.instance_type() if instance_type is None else instance_type
    if found and found != hostmeta.UNKNOWN:
        said = "--host-class laptop was given" if requested else f"the {plan.get('name')} plan is labelled laptop"
        raise plans.PlanRefused(f"{said} but this host is {found}; pass --host-class dedicated or hosted")


def record_configs(files: dict[str, dict[str, str]], repo: str = REPO,
                   cells: dict[str, dict[str, dict[str, str]]] | None = None) -> dict[str, dict[str, dict[str, Any]]]:
    """{system: {profile: {path, sha256, text}}} from {system: {profile: repo-relative path}}. `cells` is
    {system: {profile: {cell: path}}} for the cells a profile runs with a file of their own; they are recorded the
    same way under the profile's `cells` (`schema.recorded_config`)."""
    def record(rel: str) -> dict[str, Any]:
        with open(os.path.join(repo, rel), encoding="utf-8") as handle:
            text = handle.read()
        return {"path": rel, "sha256": schema.sha256_text(text), "text": text}

    out: dict[str, dict[str, dict[str, Any]]] = {}
    for system, profiles in sorted(files.items()):
        for profile, rel in sorted(profiles.items()):
            out.setdefault(system, {})[profile] = record(rel)
            own = ((cells or {}).get(system) or {}).get(profile)
            if own:
                out[system][profile]["cells"] = {cell: record(path) for cell, path in sorted(own.items())}
    return out


def config_hashes(configs: dict[str, dict[str, dict[str, Any]]]) -> dict[str, dict[str, Any]]:
    """The fingerprint's part of `record_configs`: {system: {profile: sha256}}, and `profile in cell` for a file a
    cell has of its own."""
    out: dict[str, dict[str, Any]] = {}
    for system, profiles in configs.items():
        out[system] = {}
        for profile, recorded in profiles.items():
            out[system][profile] = recorded["sha256"]
            for cell, own in (recorded.get("cells") or {}).items():
                out[system][f"{profile} in {cell}"] = own["sha256"]
    return out


def host_facts(probe_disk: bool = True) -> dict[str, Any]:
    """The host and Docker VM, as kafka_compare records them (#600), so the footers read alike."""
    from kafka_compare import run as kafka_run

    def docker_json(*args: str) -> dict[str, Any]:
        try:
            return json.loads(subprocess.run(["docker", *args, "--format", "{{json .}}"], check=True,
                                             capture_output=True, text=True).stdout)
        except (OSError, subprocess.CalledProcessError, ValueError):
            return {}

    info = docker_json("info")
    version = docker_json("version")
    return {
        "host_cpu": kafka_run._sysctl("machdep.cpu.brand_string") or _linux_cpu() or platform.processor(),
        "host_logical_cpus": kafka_run._sysctl("hw.ncpu") or str(os.cpu_count()),
        "host_memory_bytes": kafka_run.host_memory_bytes(),
        "host_os": f"macOS {platform.mac_ver()[0]}" if platform.mac_ver()[0] else
                   f"{platform.system()} {platform.release()}",
        "host_disk": kafka_run.probe_host_disk() if probe_disk else "not probed",
        "docker_platform": (version.get("Server") or {}).get("Platform", {}).get("Name", ""),
        "docker_server_version": info.get("ServerVersion", ""),
        "docker_vm_kernel": info.get("KernelVersion", ""),
        "docker_vm_arch": info.get("Architecture", ""),
        "docker_vm_cpus": info.get("NCPU", ""),
        "docker_vm_memory_bytes": info.get("MemTotal", ""),
        "docker_storage_driver": info.get("Driver", ""),
        "docker_cgroup_version": info.get("CgroupVersion", ""),
    }


def _linux_cpu() -> str:
    try:
        with open("/proc/cpuinfo", encoding="utf-8") as handle:
            for line in handle:
                if line.lower().startswith(("model name", "hardware")):
                    return line.split(":", 1)[1].strip()
    except OSError:
        pass
    return ""


def new_environment(kind: str, run_id: str, plan: dict[str, Any], comparable: dict[str, Any],
                    configs: dict[str, Any], *, telemetry: dict[str, str], private: bool,
                    extra: dict[str, Any] | None = None) -> dict[str, Any]:
    for key in ("host_class", "vtop_commit"):
        if not comparable.get(key):
            raise ValueError(f"comparable block lacks {key}")
    env = {
        "schema_version": schema.SCHEMA_VERSION,
        "kind": kind,
        "run_id": run_id,
        "run_state": "running",
        "started_at": utc_now(),
        "private": private,
        "store": STORE_LABEL,
        "comparable": comparable,
        # Which machine this was (#737). Beside `comparable`, not in it: not part of the fingerprint, so a
        # resume never refuses over what the metadata service said this time.
        "host_metadata": hostmeta.collect(),
        # The checkout that ran, when it is not the engine's commit (an overlay); outside the fingerprint.
        "harness_commit": harness_commit(),
        "plan": plan,
        "configs": configs,
        "telemetry": telemetry,
        "events": [],
    }
    env.update(extra or {})
    return env


def save(run_dir: str, env: dict[str, Any]) -> None:
    path = os.path.join(run_dir, "environment.json")
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as handle:
        json.dump(env, handle, indent=2, sort_keys=True)
        handle.write("\n")
        handle.flush()
        os.fsync(handle.fileno())
    os.replace(tmp, path)
