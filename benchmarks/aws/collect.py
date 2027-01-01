#!/usr/bin/env python3
"""Bring a launch's results home, check them and read them (README.md).

    collect.py list --round R --launch ID          print the script that lists the bucket; save its answer as LISTING
    collect.py need LISTING                        the keys to download: everything the queue wrote, and the raw files
                                                   of a run whose archive is not there or is older than the run
    collect.py fetch URLS DIR                      download "KEY URL" lines (one presigned URL per key) into DIR
    collect.py verify LISTING DIR                  sizes, SHA-256 sums, completeness, missing stages, sources, cost;
                                                   writes DIR/verified.json, with the runs that are not whole
    collect.py figures RUN_DIR...                  per cell: rows, ok rows, sums, medians (min-max), and the notes
"""
from __future__ import annotations

import argparse
import csv
import glob
import hashlib
import json
import os
import shutil
import statistics
import subprocess
import sys
import tarfile
import urllib.request
import zlib

if __name__ == "__main__":
    sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.realpath(__file__))))

from aws import kit  # noqa: E402
from aws.guard import Refused  # noqa: E402


def read_listing(path: str) -> dict:
    """The answer of the listing script, as it was saved."""
    try:
        with open(path, encoding="utf-8") as handle:
            listing = json.load(handle)
        listing["objects"] = [(str(key), int(size)) for key, size in listing["objects"]]
        return {key: listing[key] for key in ("round", "launch", "objects", "hosts")}
    except (OSError, ValueError, KeyError, TypeError) as problem:
        raise Refused(f"{path} is not a listing: {problem!r}. Save the script's answer as JSON") from None


def outdated(objects: list[tuple[str, int]]) -> set[str]:
    """The runs whose archive in the bucket, if there is one, is not to be used: the run went on after it, or could not
    be packed again. The queue says so with an empty out/<run>.whole."""
    return {key[len("out/"):-len(".whole")] for key, size in objects
            if key.startswith("out/") and key.endswith(".whole") and not size}


def needed(objects: list[tuple[str, int]]) -> list[tuple[str, int]]:
    """Everything under out/, and every file of a run that has no archive there, or an outdated one."""
    archived = {key[len("out/"):-len(".tgz")] for key, _ in objects
                if key.startswith("out/") and key.endswith(".tgz")} - outdated(objects)
    return [(key, size) for key, size in objects if key.startswith("out/") or (
        key.count("/") >= 2 and key.split("/")[1] not in archived)]


def place(directory: str, key: str) -> str:
    """Where a key goes. A key that would leave the directory is refused."""
    root = os.path.realpath(directory)
    path = os.path.realpath(os.path.join(root, key))
    if not path.startswith(root + os.sep):
        raise Refused(f"the key {key!r} leaves {directory}")
    return path


def fetch(urls: str, directory: str) -> int:
    with open(urls, encoding="utf-8") as handle:
        pairs = [line.split(None, 1) for line in handle if line.strip()]
    for pair in pairs:
        if len(pair) != 2 or not pair[1].startswith("https://"):
            raise Refused(f"{urls} takes lines of KEY and https URL")
    for key, url in pairs:
        path = place(directory, key)
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with urllib.request.urlopen(url.strip(), timeout=60) as answer, open(path, "wb") as target:
            while block := answer.read(1 << 20):
                target.write(block)
        print(key, os.path.getsize(path))
    return 0


def sha256(path: str) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        while block := handle.read(1 << 20):
            digest.update(block)
    return digest.hexdigest()


def check_archive(directory: str, run: str) -> list[str]:
    """Unpack out/<run>.tgz into DIR/runs and check every file in it against out/<run>.sha256, both ways. A run whose
    directory held no file has an empty archive and no sums."""
    out, runs = os.path.join(directory, "out"), os.path.join(directory, "runs")
    tgz, whole = os.path.join(out, run + ".tgz"), os.path.join(out, run + ".whole")
    try:
        with open(os.path.join(out, run + ".sha256"), encoding="utf-8") as handle:
            sums = {name.strip().lstrip("*"): digest for digest, name in (line.split(None, 1) for line in handle)}
    except (OSError, ValueError) as problem:
        return [f"{run}: no list of sums ({problem})"]
    os.makedirs(runs, exist_ok=True)
    problems, found = [], set()
    if os.path.exists(whole):
        with open(whole, encoding="utf-8", errors="replace") as handle:
            if handle.read().strip() != sha256(tgz):
                problems.append(f"{run}: the archive is not the one that the host packed last")
    try:
        with tarfile.open(tgz) as archive:
            for member in archive:
                if not member.isfile() or member.name.split("/")[0] != run:
                    problems.append(f"{run}: {member.name} is not a file of the run")
                    continue
                path = place(runs, member.name)
                os.makedirs(os.path.dirname(path), exist_ok=True)
                with archive.extractfile(member) as source, open(path, "wb") as target:
                    while block := source.read(1 << 20):
                        target.write(block)
                found.add(member.name)
                if sums.get(member.name) != sha256(path):
                    problems.append(f"{run}: {member.name} is not what the host hashed")
    except (tarfile.TarError, EOFError, OSError, zlib.error) as problem:
        return problems + [f"{run}: the archive cannot be read ({problem!r})"]
    return problems + [f"{run}: {name} is missing from the archive" for name in sorted(set(sums) - found)]


EVERY_STAGE = "every-stage"


def against_the_round(directory: str, runs: list[str], raw: list[str]) -> tuple[list[str], list[str]]:
    """(what to say of it, the runs) that the round asked for and that the bucket does not hold, or with other sources.
    The host wrote the list before its first stage."""
    try:
        with open(os.path.join(directory, "out", "expected.json"), encoding="utf-8") as handle:
            asked = {one["run"]: set(one["sources"]) for one in json.load(handle)}
    except (OSError, ValueError, KeyError, TypeError):
        return ["MISSING every stage: the host did not get as far as writing out/expected.json"], [EVERY_STAGE]
    lines, wrong = [], []
    for run, sources in asked.items():
        if run not in runs + raw:
            lines.append(f"MISSING {run}: the round has this stage, and there is no result of it")
            wrong.append(run)
        elif run in runs and run.split("-")[0] != "soak":
            read = {row["source"] for row in rows_of(directory, run)[0] if row.get("source")}
            if read and read != sources:
                lines.append(f"SOURCES of {run}: the round says {', '.join(sorted(sources))}, and its rows say "
                             f"{', '.join(sorted(read))}")
                wrong.append(run)
    return lines, wrong


def judged_badly(directory: str) -> list[str]:
    """The lines in which the queue says that a stage's assert did not pass. That is a result, and no fault of a run."""
    try:
        with open(os.path.join(directory, "out", "status.txt"), encoding="utf-8", errors="replace") as handle:
            said = [line.split(" ", 1)[1].strip() for line in handle if " ASSERT " in line.strip()]
    except OSError:
        return []
    return [f"{line}: read out/{line.split()[1]}.assert.txt" for line in said if not line.endswith(" status=0")]


def table_of(directory: str, run: str) -> str:
    return os.path.join(directory, "runs", run, f"{run.split('-')[0]}.csv")


def rows_of(directory: str, run: str) -> tuple[list[dict[str, str]], str]:
    """(the run's rows, why there is none). Its files are what the host hashed, so a table that is missing or cut short
    was so on the host: the run stopped before its first row, or in one."""
    path = table_of(directory, run)
    try:
        rows = kit.read_rows(path)
    except FileNotFoundError:
        return [], f"it left no {os.path.basename(path)}"
    except (OSError, ValueError, csv.Error) as problem:
        return [], f"its {os.path.basename(path)} cannot be read ({problem})"
    return rows, "" if rows else f"its {os.path.basename(path)} has no row"


NOT_COMPLETE = "(NOT COMPLETE)"


def read_run(directory: str, run: str) -> list[str]:
    """What the run says of itself. An incomplete run is a fact to print, not a fault of the download."""
    kind = run.split("-")[0]
    path = os.path.join(directory, "runs", run)
    if kind == "soak":
        try:
            with open(os.path.join(path, "verdict.txt"), encoding="utf-8", errors="replace") as handle:
                verdict = handle.readline().strip()
        except FileNotFoundError:
            verdict = ""
        return [f"{run}: {verdict or f'it left no verdict {NOT_COMPLETE}'}"]
    runner = os.path.join(kit.BENCH, f"{kind}_compare", "run.py")
    checked = subprocess.run([sys.executable, runner, "--check", path], capture_output=True, text=True)
    told = (checked.stdout + checked.stderr).strip().splitlines() or ["its check printed nothing"]
    rows, why = rows_of(directory, run)
    lines = [f"{run}: {told[-1] if told[0].startswith('Traceback') else told[0]}" + (
        "" if checked.returncode == 0 and checked.stdout.strip() and rows else f" {NOT_COMPLETE}")]
    lines += [f"{run}: {line}" for line in told[1:] if line.startswith("problem:")][:10]
    if not rows:
        return lines + [f"{run}: {why}"]
    states: dict[str, int] = {}
    for row in rows:
        state = row.get("status") or "without a status"
        states[state] = states.get(state, 0) + 1
    sources = sorted({row["source"] for row in rows if row.get("source")})
    read = f"; sources in its rows: {', '.join(sources)}" if sources else ""
    return lines + [f"{run}: " + ", ".join(f"{count} {state}" for state, count in sorted(states.items())) + read]


def verify(listing_path: str, directory: str) -> int:
    done = os.path.join(directory, "verified.json")
    if os.path.exists(done):  # an earlier answer must not outlive this check
        os.remove(done)
    listing = read_listing(listing_path)
    problems, wanted = [], needed(listing["objects"])
    if not wanted:
        problems.append("the listing holds nothing from the host")
    for key, size in wanted:
        path = place(directory, key)
        if not os.path.isfile(path):
            problems.append(f"{key} was not downloaded")
        elif os.path.getsize(path) != size:
            problems.append(f"{key} has {os.path.getsize(path)} bytes, and the bucket holds {size}")
    archives = [os.path.basename(key)[:-4] for key, _ in wanted if key.startswith("out/") and key.endswith(".tgz")]
    runs = [run for run in archives if run not in outdated(wanted)]
    if not problems:
        shutil.rmtree(os.path.join(directory, "runs"), ignore_errors=True)  # what an earlier check unpacked
        for run in runs:
            problems += check_archive(directory, run)
    if problems:
        print("\n".join(problems))
        print("NOT VERIFIED")
        return 1
    lacking = []
    for run in runs:
        said = read_run(directory, run)
        print("\n".join(said))
        lacking += [run] if said[0].endswith(NOT_COMPLETE) else []
    raw = sorted({"/".join(key.split("/")[:2]) for key, _ in wanted if not key.startswith("out/")
                  and not key.startswith("control/")})
    for key in raw:
        print(f"{key}: no archive, raw files only")
    for run in sorted(set(archives) - set(runs)):
        print(f"out/{run}.tgz is older than the run's own files, and is not used")
    lines, wrong = against_the_round(directory, runs, [key.split("/")[1] for key in raw])
    for line in lines + judged_badly(directory):
        print(line)
    lacking = sorted({*lacking, *wrong, *(key.split("/")[1] for key in raw)})
    priced = [host for host in listing["hosts"] if host["cost_usd"] is not None]
    for host in priced:
        print(f"the host is {host['state']} and cost at most ${host['cost_usd']:.2f}. For 48 hours after its end every "
              "launch counts that by itself, from the ledger. After that it has to be in --spent-total")
    if not priced or len(priced) < len(listing["hosts"]):
        print("COST UNKNOWN: neither EC2 nor the ledger knows what a host of this launch cost. Find it on the bill, "
              "and count it in --unbilled for 48 hours, before anything else is launched")
    with open(done, "w", encoding="utf-8") as handle:
        json.dump({"round": listing["round"], "launch": listing["launch"], "objects": len(listing["objects"]),
                   "bytes": sum(size for _, size in listing["objects"]), "lacking": lacking}, handle)
    print("verified")
    if lacking:
        print(f"The download is whole, and the round is not. Tear it down only with --without {','.join(lacking)}")
    return 0


SUMS = ("kills_planned", "kills", "memory_kills", "gaps", "duplicates", "torn_objects", "orphan_objects", "unexpected",
        "unnamed_only", "altered_lines", "corrupted_objects", "corrupted_read_back", "corrupted_noticed",
        "corrupted_committed_past")
MEDIANS = ("window_seconds", "lines_per_sec", "records_per_sec", "mib_per_sec", "cpu_seconds_per_gib",
           "peak_rss_sampled_bytes", "put_per_gib", "get_per_gib", "head_per_gib", "objects",
           "seconds_to_first_object_after_restart", "visible_p50_ms", "visible_p99_ms")
VARIANTS = ("source", "rotation", "record_size")


def number(cell: str) -> float | None:
    """The number in a cell, or None for a cell that says something in words."""
    try:
        return float(cell)
    except ValueError:
        return None


def figures(run_dir: str) -> int:
    """The figures a results page quotes, from the run's `<kind>.csv`. Failed and refused rows are counted and their
    notes printed. Any other table beside it, such as a timeline, is not read."""
    named = os.path.join(run_dir, os.path.basename(os.path.realpath(run_dir)).split("-")[0] + ".csv")
    tables = [named] if os.path.isfile(named) else [
        path for path in glob.glob(os.path.join(run_dir, "*.csv")) if not path.endswith("kills.csv")]
    if len(tables) != 1:
        raise Refused(f"{run_dir} holds {len(tables)} result tables, not one")
    with open(tables[0], newline="", encoding="utf-8") as handle:
        rows = list(csv.DictReader(handle))
    print("#", os.path.basename(run_dir.rstrip("/")), len(rows), "rows")
    groups: dict[tuple, list] = {}
    for row in rows:
        variant = tuple(row[name] for name in VARIANTS if row.get(name))
        groups.setdefault((row["cell"], *variant, row["system"], row["profile"]), []).append(row)
    for key, members in sorted(groups.items()):
        ok = [row for row in members if row["status"] == "ok"]
        parts = [f"{name}={'+'.join(row[name] for row in ok if row.get(name))}" for name in SUMS
                 if any(row.get(name) for row in ok)]
        for name in MEDIANS:
            cells = [row[name] for row in ok if row.get(name)]
            values = [value for value in map(number, cells) if value is not None]
            if values:
                parts.append(f"{name}={statistics.median(values):,.1f} ({min(values):,.1f}-{max(values):,.1f})")
            # Such as "none before the next kill". The median is of the other rows, so these are named.
            for said in sorted({cell for cell in cells if number(cell) is None}):
                parts.append(f"{name}: {said} in {cells.count(said)}")
        print(" ", " ".join(key), f"ok {len(ok)}/{len(members)}", "; ".join(parts))
        for note in sorted({f"{row['status']}: {row['note']}" for row in members if row.get("note")}):
            print("     ", note[:300])
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    commands = parser.add_subparsers(dest="command", required=True)
    kit.add_launch(commands.add_parser("list"))
    commands.add_parser("need").add_argument("listing")
    for name, first in (("fetch", "urls"), ("verify", "listing")):
        command = commands.add_parser(name)
        command.add_argument(first)
        command.add_argument("directory")
    commands.add_parser("figures").add_argument("runs", nargs="+")
    args = parser.parse_args(argv)
    if args.command == "list":
        print(kit.compose("listing", kit.launch_settings(args)), end="")
    elif args.command == "need":
        print("\n".join(key for key, _ in needed(read_listing(args.listing)["objects"])))
    elif args.command == "fetch":
        return fetch(args.urls, args.directory)
    elif args.command == "verify":
        return verify(args.listing, args.directory)
    else:
        for run in args.runs:
            figures(run)
    return 0


if __name__ == "__main__":
    sys.exit(kit.command(main))
