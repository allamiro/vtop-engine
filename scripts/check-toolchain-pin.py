#!/usr/bin/env python3
"""Fail when a workflow can build with a Rust release that nobody chose.

`toolchain: stable` installs whatever is newest that day. On 24 December 2026
a new release brought new clippy lints, and main, the release branch and the
engine crash sweep were red with no change of ours. One file now names the
release, .github/rust-toolchain.toml, and .github/actions/setup-rust installs
it. This check reads every workflow and local action and fails when:

  - the file does not name one full release (X.Y.Z);
  - a rust-toolchain file is in the repository root, where rustup obeys it
    everywhere: the MSRV job would build with it and still be called MSRV;
  - a toolchain action other than setup-rust is used, except for the two
    jobs that need another compiler on purpose: a nightly named by its date
    (`nightly-YYYY-MM-DD`), and the version a step with the id `msrv` reads
    from `rust-version` in Cargo.toml;
  - a script or a variable names a floating channel: `cargo +stable`,
    `rustup default nightly`, `RUSTUP_TOOLCHAIN: stable`;
  - a `rust:` container image is named without its digest;
  - a job runs cargo or rustc with no earlier step that installs a
    toolchain, and so uses the one the runner image happens to carry.
    `cargo audit` and `cargo deny` are exempt: they compile nothing.

It reads the text of the workflows. It does not see a cargo call inside a
script that a workflow runs, nor a channel built from a variable.

Usage:
  scripts/check-toolchain-pin.py [--root DIR]

Needs PyYAML (scripts/compat/requirements.txt pins it). Exit status: 0 every
workflow builds with the pinned Rust, 1 one does not.
"""

from __future__ import annotations

import argparse
import pathlib
import re
import sys

import yaml

ROOT = pathlib.Path(__file__).resolve().parent.parent
PIN = pathlib.Path(".github/rust-toolchain.toml")
SETUP = pathlib.Path(".github/actions/setup-rust/action.yml")

CHANNEL = re.compile(r'^\s*channel\s*=\s*"(\d+\.\d+\.\d+)"\s*$', re.MULTILINE)
SETUP_USE = re.compile(r"^\./(?:[^/]+/)?\.github/actions/setup-rust/?$")
# dtolnay/rust-toolchain, actions-rs/toolchain, moonrepo/setup-rust, ...
TOOLCHAIN_ACTION = re.compile(r"^[^./][^@]*(toolchain|setup-rust|rustup)[^@]*@", re.IGNORECASE)
DATED_NIGHTLY = re.compile(r"^nightly-\d{4}-\d{2}-\d{2}$")
MSRV = "${{ steps.msrv.outputs.version }}"
PINNED = "${{ steps.pin.outputs.version }}"

FLOATING = r"(?:stable|beta|nightly)(?![\w-]*\d{4}-\d{2}-\d{2})\b"
SCRIPT_CHANNEL = re.compile(
    rf"(?:\b(?:cargo|rustc|rustup|rustfmt|rustdoc)\s+\+{FLOATING}"
    rf"|\brustup\s+(?:toolchain\s+install|install|update|default|override\s+set|run)\b[^\n;&|]*?(?<![\w-]){FLOATING}"
    rf"|\bRUSTUP_TOOLCHAIN=[\"']?{FLOATING})"
)
RUST_IMAGE = re.compile(r"(?<![\w./-])(?:docker\.io/)?(?:library/)?rust:[\w.-]+(?!\S*@sha256:)(?![\w.-])")
COMPILES = re.compile(r"(?:^|[\s;&|(])(?:cargo\s+(?!(?:audit|deny)\b)[+\w-]|rustc\s)")


def code(script: str) -> str:
    """A script without its comment lines."""
    return "\n".join(line for line in script.split("\n") if not line.lstrip().startswith("#"))


def strings(node):
    """Every string value below a parsed YAML node, with its key."""
    if isinstance(node, dict):
        for key, value in node.items():
            if isinstance(value, str):
                yield str(key), value
            else:
                yield from strings(value)
    elif isinstance(node, list):
        for item in node:
            if isinstance(item, str):
                yield "", item
            else:
                yield from strings(item)


def installs(step: dict, before: list[dict], in_setup: bool) -> tuple[bool, str | None]:
    """Whether a step installs a toolchain, and what is wrong with the one it names."""
    uses = step.get("uses")
    if not isinstance(uses, str):
        return False, None
    if SETUP_USE.match(uses):
        return True, None
    if not TOOLCHAIN_ACTION.match(uses):
        return False, None
    asked = (step.get("with") or {}).get("toolchain")
    if in_setup and asked == PINNED:
        return True, None
    if isinstance(asked, str) and DATED_NIGHTLY.match(asked):
        return True, None
    if asked == MSRV:
        source = [s for s in before if s.get("id") == "msrv"]
        if source and "rust-version" in code(source[0].get("run") or "") and "Cargo.toml" in source[0]["run"]:
            return True, None
        return True, "asks for steps.msrv, but no earlier step with that id reads `rust-version` from Cargo.toml"
    return True, (
        f"installs Rust `{asked}` with {uses.split('@')[0]}; use ./.github/actions/setup-rust, "
        f"which installs the release {PIN} names"
    )


def check_steps(where: str, steps: list, in_setup: bool = False) -> list[str]:
    problems = []
    before: list[dict] = []
    installed = in_setup
    for step in steps:
        if not isinstance(step, dict):
            continue
        name = step.get("name") or step.get("id") or step.get("uses") or "a step"
        did, problem = installs(step, before, in_setup)
        installed = installed or did
        if problem:
            problems.append(f"{where}: `{name}` {problem}")
        if not installed and isinstance(step.get("run"), str) and COMPILES.search(code(step["run"])):
            problems.append(
                f"{where}: `{name}` runs cargo or rustc before any step installs a toolchain, "
                "so it uses the one on the runner image; add ./.github/actions/setup-rust"
            )
            installed = True  # once for a job
        before.append(step)
    return problems


def check_strings(where: str, document) -> list[str]:
    problems = []
    for key, value in strings(document):
        if key in ("description", "name"):
            continue
        text = code(value)
        if key == "RUSTUP_TOOLCHAIN" and re.match(FLOATING, text):
            problems.append(f"{where}: RUSTUP_TOOLCHAIN is `{text}`, a channel that moves")
        for match in SCRIPT_CHANNEL.finditer(text):
            problems.append(f"{where}: `{match.group(0)}` names a channel that moves")
        for match in RUST_IMAGE.finditer(text):
            problems.append(f"{where}: the image `{match.group(0)}` has no @sha256 digest")
    return problems


def check(root: pathlib.Path) -> tuple[list[str], str, int]:
    """The problems, the pinned release and the number of uses of setup-rust."""
    problems = []
    pin = root / PIN
    channels = CHANNEL.findall(pin.read_text(encoding="utf-8")) if pin.is_file() else []
    if len(channels) != 1:
        problems.append(f'{PIN}: must have one line channel = "X.Y.Z" naming a full Rust release')
    for name in ("rust-toolchain", "rust-toolchain.toml"):
        if (root / name).exists():
            problems.append(
                f"{name}: rustup obeys this file for every build in the repository, the MSRV job "
                f"included; the release belongs in {PIN}"
            )
    github = root / ".github"
    files = [f for d in ("workflows", "actions") for p in ("*.yml", "*.yaml") for f in sorted((github / d).rglob(p))]
    used = 0
    for file in files:
        rel = file.relative_to(root)
        document = yaml.safe_load(file.read_text(encoding="utf-8")) or {}
        problems += check_strings(str(rel), document)
        for job, body in (document.get("jobs") or {}).items():
            steps = body.get("steps") or []
            problems += check_steps(f"{rel}, job {job}", steps)
            used += sum(1 for s in steps if SETUP_USE.match(str(s.get("uses"))))
        steps = (document.get("runs") or {}).get("steps") or []
        problems += check_steps(str(rel), steps, in_setup=rel == SETUP)
    return problems, channels[0] if len(channels) == 1 else "", used


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--root", type=pathlib.Path, default=ROOT, help="the repository root")
    problems, version, used = check(ap.parse_args(argv).root)
    if problems:
        print("Rust pin check: a workflow can build with a Rust release that nobody chose:")
        for p in problems:
            print(f"  {p}")
        return 1
    if used == 0:
        print("Rust pin check: no workflow uses ./.github/actions/setup-rust; nothing was checked")
        return 1
    print(f"Rust pin check: {used} steps install Rust {version}, and no workflow uses another stable release")
    return 0


if __name__ == "__main__":
    sys.exit(main())
