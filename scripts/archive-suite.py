#!/usr/bin/env python3
"""The tests that start vtopctl or vtop-node, made ready to run on a release archive's binaries (#741, B4).

    scripts/archive-suite.py targets [--os linux|darwin]
    scripts/archive-suite.py collect --messages FILE --out DIR --trap-log FILE [--built-root DIR]
    scripts/archive-suite.py machine FILE

`targets` prints the cargo arguments that build those tests and nothing else, one a line:

    cargo test --no-run --locked --message-format=json -p vtop-cli -p vtop-node $(scripts/archive-suite.py targets)

A test program is one of them when it calls `tested_binary` (tests/tested_binary.rs), itself or through a file it
includes with `#[path]`. Left out, with the reason on stderr: a program that cargo builds only with a feature the
archives do not have (`required-features` in Cargo.toml), and, off Linux, one that is compiled for Linux only.
A test that reaches `tested_binary` another way, through `mod common;` or from a file a `[[test]]` path names outside
crates/*/tests, would not be found; scripts/tests/test_archive_suite.py fails on one (`not_reached`).

`collect` reads what that cargo command wrote and makes DIR, which scripts/archive-suite-run.sh runs:

    DIR/bin/NAME     each test program
    DIR/targets      NAME, a tab, and the directory of its package, in which cargo would run it
    DIR/traps        the path of each binary cargo built from source

It also puts a trap in the place of each of those binaries: a script that writes a line to the trap log and exits
with 97. A test that starts the source build after all is then seen, whatever the test makes of the exit status.

--built-root is the checkout's path as cargo saw it, when it ran in a container (default: this checkout). The trap
log is named as the tests will see it.

`machine` prints what an executable is for, from its own header: x86_64-linux, aarch64-darwin and so on. Running it
does not tell: a Mac with Apple silicon runs an Intel program too.

Needs Python 3.11 or newer.
"""
from __future__ import annotations

import argparse
import json
import pathlib
import re
import shlex
import shutil
import sys
import tomllib

ROOT = pathlib.Path(__file__).resolve().parent.parent
BINARIES = ("vtop-node", "vtopctl")
TRAP = "archive-suite trap"
ASKS = re.compile(r'\btested_binary\(')
CALL = re.compile(r'\btested_binary\(\s*env!\("CARGO_BIN_EXE_[^"]+"\)\s*\)')
INCLUDE = re.compile(r'^\s*#\[path = "([^"]+)"\]', re.MULTILINE)
MODULE = re.compile(r'^\s*(?:pub(?:\([^)]*\))?\s+)?mod (\w+);', re.MULTILINE)
LINUX_ONLY = re.compile(r'^#!\[cfg\(target_os = "linux"\)\]', re.MULTILINE)


def sources(source: pathlib.Path) -> set[pathlib.Path]:
    """A test program's own source and the files it includes with `#[path]`."""
    found = {source.resolve()}
    for name in INCLUDE.findall(source.read_text(encoding="utf-8")):
        path = (source.parent / name).resolve()
        if path.is_file():
            found |= sources(path)
    return found


def starts_a_binary(source: pathlib.Path) -> bool:
    return any(CALL.search(path.read_text(encoding="utf-8")) for path in sources(source))


def plain_modules(source: pathlib.Path) -> set[pathlib.Path]:
    """The files a source includes with a plain `mod x;`, which `sources` does not follow."""
    text = re.sub(INCLUDE.pattern + r'(?:\s*#\[[^\n]*\])*\s*(?:pub(?:\([^)]*\))?\s+)?mod \w+;', "",
                  source.read_text(encoding="utf-8"), flags=re.MULTILINE)
    places = (folder / name for name in MODULE.findall(text)
              for folder in (source.parent, source.parent / source.stem))
    return {path.resolve() for place in places for path in (place.with_suffix(".rs"), place / "mod.rs")
            if path.is_file()}


def asks_unseen(source: pathlib.Path) -> bool:
    """Whether a program that `targets` does not know reaches a file that asks for a binary."""
    if starts_a_binary(source):
        return False
    seen, left = set(), {source.resolve()}
    while left:
        path = left.pop()
        seen.add(path)
        left |= (sources(path) | plain_modules(path)) - seen
    return any(CALL.search(path.read_text(encoding="utf-8")) for path in seen)


def not_reached(root: pathlib.Path) -> list[str]:
    """The programs that ask for a binary unseen by `targets`, and the files that ask and are in no program it names."""
    reached = {(root / "tests" / "tested_binary.rs").resolve()}
    unseen = set()
    for source in root.glob("crates/*/tests/*.rs"):
        if starts_a_binary(source):
            reached |= sources(source)
        elif asks_unseen(source):
            unseen.add(source)
    asking = (path for folder in ("crates", "tests") for path in (root / folder).rglob("*.rs")
              if ASKS.search(path.read_text(encoding="utf-8")))
    unseen |= {path for path in asking if path.resolve() not in reached}
    return sorted(str(path.relative_to(root)) for path in unseen)


def machine(program: pathlib.Path) -> str:
    with program.open("rb") as file:
        head = file.read(20)
    if head[:4] == b"\x7fELF":
        system, kind = "linux", {0x3E: "x86_64", 0xB7: "aarch64"}.get(int.from_bytes(head[18:20], "little"))
    elif head[:4] == b"\xcf\xfa\xed\xfe":
        system, kind = "darwin", {0x01000007: "x86_64", 0x0100000C: "aarch64"}.get(int.from_bytes(head[4:8], "little"))
    else:
        raise SystemExit(f"archive-suite: {program} is no program for one 64-bit machine")
    if kind is None:
        raise SystemExit(f"archive-suite: {program} is for neither x86_64 nor aarch64")
    return f"{kind}-{system}"


def missing_features(manifest: pathlib.Path) -> dict[str, list[str]]:
    """The test programs that need a feature outside the package's default ones, which are the archives'."""
    data = tomllib.loads(manifest.read_text(encoding="utf-8"))
    default = set(data.get("features", {}).get("default", []))
    found = {}
    for test in data.get("test", []):
        missing = [name for name in test.get("required-features", []) if name not in default]
        if missing:
            found[test["name"]] = missing
    return found


def targets(root: pathlib.Path, system: str) -> tuple[list[str], dict[str, str]]:
    """The names of the test programs to run, and why each other one that starts a binary is left out."""
    run, left_out = [], {}
    for source in sorted(root.glob("crates/*/tests/*.rs")):
        if not starts_a_binary(source):
            continue
        name = source.stem
        features = missing_features(source.parent.parent / "Cargo.toml").get(name)
        if features:
            left_out[name] = f"needs the feature {', '.join(features)}, which no archive is built with"
        elif system != "linux" and LINUX_ONLY.search(source.read_text(encoding="utf-8")):
            left_out[name] = "is compiled on Linux only"
        else:
            run.append(name)
    return run, left_out


def collect(messages: pathlib.Path, out: pathlib.Path, trap_log: str, built_root: pathlib.PurePosixPath,
            root: pathlib.Path, expected: list[str]) -> None:
    def here(path: str) -> pathlib.Path:
        return root / pathlib.PurePosixPath(path).relative_to(built_root)

    programs: dict[str, tuple[str, str]] = {}
    built: dict[str, str] = {}
    for line in messages.read_text(encoding="utf-8").splitlines():
        if not line.startswith("{"):
            continue
        message = json.loads(line)
        if message.get("reason") != "compiler-artifact" or not message.get("executable"):
            continue
        name = message["target"]["name"]
        if message["profile"]["test"] and message["target"]["kind"] == ["test"]:
            package = str(pathlib.PurePosixPath(message["manifest_path"]).parent)
            programs[name] = (message["executable"], package)
        elif message["target"]["kind"] == ["bin"] and not message["profile"]["test"]:
            built[name] = message["executable"]
    if sorted(programs) != sorted(expected):
        raise SystemExit(f"archive-suite: cargo built {sorted(programs)}, not {sorted(expected)}")
    if sorted(built) != sorted(BINARIES):
        raise SystemExit(f"archive-suite: cargo names the binaries {sorted(built)}, not {sorted(BINARIES)}")

    if out.exists():
        shutil.rmtree(out)
    (out / "bin").mkdir(parents=True)
    for name, (executable, _) in programs.items():
        shutil.copy2(here(executable), out / "bin" / name)
    rows = "".join(f"{name}\t{programs[name][1]}\n" for name in sorted(programs))
    (out / "targets").write_text(rows, encoding="utf-8")
    for path in built.values():
        # Removed, not written over: cargo's copy under deps/ is the same file.
        here(path).unlink()
        here(path).write_text(
            f"#!/bin/sh\n# {TRAP}\n"
            f"printf '%s %s\\n' \"$0\" \"$*\" >>{shlex.quote(trap_log)}\n"
            "echo 'archive-suite: this test started the source build, not the archive' >&2\n"
            "exit 97\n", encoding="utf-8")
        here(path).chmod(0o755)
    (out / "traps").write_text("".join(f"{path}\n" for path in sorted(built.values())), encoding="utf-8")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    commands = parser.add_subparsers(dest="command", required=True)
    listing = commands.add_parser("targets")
    gather = commands.add_parser("collect")
    gather.add_argument("--messages", type=pathlib.Path, required=True)
    gather.add_argument("--out", type=pathlib.Path, required=True)
    gather.add_argument("--trap-log", required=True)
    gather.add_argument("--built-root", type=pathlib.PurePosixPath, default=pathlib.PurePosixPath(ROOT))
    header = commands.add_parser("machine")
    header.add_argument("file", type=pathlib.Path)
    for command in (listing, gather):
        command.add_argument("--os", choices=("linux", "darwin"), default=sys.platform)
    args = parser.parse_args()
    if args.command == "machine":
        print(machine(args.file))
        return 0

    run, left_out = targets(ROOT, args.os)
    if args.command == "collect":
        collect(args.messages, args.out, args.trap_log, args.built_root, ROOT, run)
        print(f"archive-suite: {len(run)} test programs in {args.out}")
        return 0
    for name, why in left_out.items():
        print(f"archive-suite: {name} {why}", file=sys.stderr)
    if not run:
        # Printing nothing would have cargo run every test there is.
        raise SystemExit("archive-suite: no test starts a binary")
    for name in run:
        print(f"--test={name}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
