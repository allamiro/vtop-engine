#!/usr/bin/env python3
"""Fail when a place readers copy the release version from names another one.

The release bump moves the workspace version in Cargo.toml. These places are
edited by hand, and each has gone stale before (the container page pulled
0.8.0 through v0.9.0 and v0.10.0; the README's BibTeX stayed at 0.8.0):

  - docs/install/container.md: every pinned image reference
    (ghcr.io/allamiro/vtop-engine:X.Y.Z) and the "currently X.Y.Z" note beside
    the `latest` pull. At least one pinned reference must exist. For a
    pre-release (X.Y.Z-rc.N) the note names instead the newest final release
    before X.Y.Z that docs/ROADMAP.md has a section for, because release.yml
    does not move `latest` to a pre-release;
  - every other page under docs/install/: any pinned image reference;
  - docs/install/helm.md: the `appVersion` row and the `--branch vX.Y.Z`
    checkout, and the chart version row, which must equal Chart.yaml's own
    `version` (the chart's version follows its contract, not the workspace);
  - README.md: the BibTeX `version = {X.Y.Z}`;
  - CITATION.cff: `version: "X.Y.Z"`;
  - helm/vtop/Chart.yaml: `appVersion: "X.Y.Z"` (the chart's default image tag).

Each must equal the workspace version, so a bump PR that misses one fails.

It also refuses a dated status lead-in such as "As of August 2026 (repo at
v0.3.0)" in README.md, CONTRIBUTING.md or any page under docs/: that sentence
in PRODUCTION_HA.md was true once and then stood for six releases. A status
section describes `main` and points at ROADMAP.md for what each release
shipped.

Usage: scripts/check-release-versions.py [REPO_ROOT]
"""

from __future__ import annotations

import pathlib
import re
import sys

IMAGE = "ghcr.io/allamiro/vtop-engine"
# A pinned tag: the image followed by ':' and anything but whitespace, a
# backtick or a closing bracket. `latest` is checked separately.
PINNED = re.compile(re.escape(IMAGE) + r":([^\s`)\]]+)")
CURRENTLY = re.compile(r"\bcurrently\s+`?(\d+\.\d+\.\d+[^\s`]*?)`?(?=[.,;:)]*(?:\s|$))")
# A final release's section in docs/ROADMAP.md: "## vX.Y.Z — title". A pre-release
# (vX.Y.Z-rc.N) and a planning heading ("## vX.Y.Z and beyond") do not match.
RELEASE_HEADING = re.compile(r"^## v(\d+\.\d+\.\d+) — ", re.MULTILINE)
WORKSPACE_VERSION = re.compile(r'^version\s*=\s*"([^"]+)"', re.M)
BIBTEX = re.compile(r"^\s*version\s*=\s*\{([^}]*)\}", re.M)
CITATION = re.compile(r'^version:\s*"?([^"\s]+)"?\s*$', re.M)
APP_VERSION = re.compile(r'^appVersion:\s*"?([^"\s]+)"?\s*$', re.M)
CHART_VERSION = re.compile(r'^version:\s*"?([^"\s]+)"?\s*$', re.M)
HELM_CHART_ROW = re.compile(r"^\|\s*Chart version\s*\|\s*`([^`]+)`", re.M)
HELM_APP_ROW = re.compile(r"^\|\s*`appVersion`[^|]*\|\s*`([^`]+)`", re.M)
HELM_BRANCH = re.compile(r"--branch\s+v(\S+)")
DATED_LEAD_IN = re.compile(r"\bas of\b[^\n]{0,60}\(\s*repo at v?\d", re.I)


def workspace_version(root: pathlib.Path) -> str:
    text = (root / "Cargo.toml").read_text()
    section = text.split("[workspace.package]", 1)
    if len(section) != 2:
        raise SystemExit("Cargo.toml has no [workspace.package] section")
    m = WORKSPACE_VERSION.search(section[1])
    if not m:
        raise SystemExit("Cargo.toml [workspace.package] has no version")
    return m.group(1)


def _line(text: str, pos: int) -> int:
    return text.count("\n", 0, pos) + 1


FINAL = re.compile(r"(\d+)\.(\d+)\.(\d+)")


def _final(text: str) -> tuple[int, int, int] | None:
    """(major, minor, patch) of a final version such as 1.2.3, or None."""
    m = FINAL.fullmatch(text)
    return tuple(int(g) for g in m.groups()) if m else None


def newest_final_before(root: pathlib.Path, base: tuple[int, int, int]) -> str | None:
    """The newest final release older than `base` that docs/ROADMAP.md has a
    section for, or None. Every release, pre-releases included, gets a section,
    and the bump PR adds it, so this needs no git tags."""
    roadmap = root / "docs/ROADMAP.md"
    if not roadmap.is_file():
        return None
    finals = [v for v in RELEASE_HEADING.findall(roadmap.read_text()) if _final(v) and _final(v) < base]
    return max(finals, key=_final) if finals else None


def _currently_problem(root: pathlib.Path, named: str, version: str) -> str | None:
    """What is wrong with "currently <named>" beside the `latest` pull, or None.

    `latest` follows the newest final release (release.yml withholds it from a
    version with a pre-release suffix), so for a final workspace version the
    note names that version, and for a pre-release it names the newest final
    release before the pre-release's own X.Y.Z, as docs/ROADMAP.md lists them."""
    if "-" not in version:
        return None if named == version else f"but the workspace version is {version}"
    base_text = version.split("-", 1)[0]
    base = _final(base_text)
    if base is None:
        return f"but the workspace version {version} has no X.Y.Z base"
    newest = newest_final_before(root, base)
    if newest is None:
        return f"but docs/ROADMAP.md has no section for a final release before {base_text}"
    if named == newest:
        return None
    return (f"but `latest` skips the pre-release {version}: name the newest final release "
            f"before {base_text}, {newest}")


def check(root: pathlib.Path) -> list[str]:
    version = workspace_version(root)
    problems: list[str] = []

    page = root / "docs/install/container.md"
    text = page.read_text()
    pinned = 0
    for m in PINNED.finditer(text):
        tag = m.group(1)
        if tag == "latest":
            continue
        pinned += 1
        if tag != version:
            problems.append(
                f"{page.relative_to(root)}:{_line(text, m.start())}: pulls {IMAGE}:{tag}, "
                f"but the workspace version is {version}"
            )
    if pinned == 0:
        problems.append(f"{page.relative_to(root)}: no pinned {IMAGE}:{version} reference")
    for m in CURRENTLY.finditer(text):
        why = _currently_problem(root, m.group(1), version)
        if why:
            problems.append(f"{page.relative_to(root)}:{_line(text, m.start())}: says currently {m.group(1)}, {why}")

    for other in sorted((root / "docs/install").glob("*.md")):
        if other == page:
            continue
        text = other.read_text()
        for m in PINNED.finditer(text):
            if m.group(1) not in ("latest", version):
                problems.append(
                    f"{other.relative_to(root)}:{_line(text, m.start())}: pulls {IMAGE}:{m.group(1)}, "
                    f"but the workspace version is {version}"
                )

    chart = (root / "helm/vtop/Chart.yaml").read_text()
    chart_version = CHART_VERSION.search(chart)
    helm = root / "docs/install/helm.md"
    text = helm.read_text()
    for pattern, what, want in (
        (HELM_CHART_ROW, "the chart version row", chart_version.group(1) if chart_version else None),
        (HELM_APP_ROW, "the appVersion row", version),
        (HELM_BRANCH, "the --branch checkout", version),
    ):
        found = list(pattern.finditer(text))
        if not found:
            problems.append(f"{helm.relative_to(root)}: {what} not found")
        for m in found:
            if want is not None and m.group(1) != want:
                problems.append(
                    f"{helm.relative_to(root)}:{_line(text, m.start())}: {what} is {m.group(1)}, "
                    f"expected {want}"
                )
    if chart_version is None:
        problems.append("helm/vtop/Chart.yaml: version not found")

    pages = [root / "README.md", root / "CONTRIBUTING.md"]
    if (root / "docs").is_dir():
        pages += sorted((root / "docs").rglob("*.md"))
    for doc in pages:
        if not doc.is_file():
            continue
        text = doc.read_text()
        for m in DATED_LEAD_IN.finditer(text):
            problems.append(
                f"{doc.relative_to(root)}:{_line(text, m.start())}: dated status lead-in "
                f"{m.group(0)!r}; describe main and point at ROADMAP.md for each release"
            )

    for rel, pattern, what in (
        ("README.md", BIBTEX, "the BibTeX version"),
        ("CITATION.cff", CITATION, "version"),
        ("helm/vtop/Chart.yaml", APP_VERSION, "appVersion"),
    ):
        text = (root / rel).read_text()
        found = pattern.findall(text)
        if not found:
            problems.append(f"{rel}: {what} not found")
        for value in found:
            if value != version:
                problems.append(f"{rel}: {what} is {value}, but the workspace version is {version}")
    return problems


def main(argv: list[str]) -> int:
    root = pathlib.Path(argv[1] if len(argv) > 1 else ".").resolve()
    problems = check(root)
    if problems:
        for p in problems:
            print(p)
        print(f"{len(problems)} release-version problem(s): move each to the version it names")
        return 1
    print(f"release versions: every copied version names {workspace_version(root)}")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
