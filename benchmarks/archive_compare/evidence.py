"""What a kill run of a tool with a disk buffer keeps, so that a loss in it can be explained (#746).

    cd benchmarks && python3 -m archive_compare.evidence <run_dir>     # one line per kill, one per run that lost

In the v0.11.1 round Vector with a disk buffer lost 934 of 100,000 records in one of three K2 runs, and the run's files
could not say why. So every kill run of a profile in `BUFFERS` now runs with the buffer's debug log on and keeps, under
`logs/<key>/`:

- `buffer/kill-<n>/`: a copy of the buffer directory as the kill left it, taken before the restart. The ledger
  (`buffer.db`, 24 bytes) always stays; the data files only when the run lost a record, gzipped, because they are as
  large as the backlog;
- `buffer.json`: per kill the ledger's two positions and what the store held then;
- `vector.log`: every life's log. After a restart it names the record that the reader resumes behind
  (`last_acknowledged_record_id`).

`missing.json`, the ids of the records that a run lost, is written for every cell and tool.

What it can show. A buffer numbers its events from 1, and its ledger holds the last one it takes for delivered. A tool
that has delivered an event has put a line into the store, so a ledger that is ahead of the lines in the store
(`beyond` above 0) has acknowledged events that were not delivered. The reverse proves nothing: a line can be in the
store twice. An open report upstream describes such a fault (https://github.com/vectordotdev/vector/issues/26564: after
a restart with a history in the buffer, records count as acknowledged before their delivery, and a later SIGKILL loses
them). It was reported for 0.58.0, and a comment there reproduces it on 0.57.0, 0.59.0 and 0.61.0, the version that
`products.toml` pins. No fix is released. Whether it is what happened in our run is not known: this is to find out.
"""
from __future__ import annotations

import argparse
import glob
import gzip
import json
import os
import shutil
import struct
import sys
from typing import Any, NamedTuple

from archive_compare import check_bucket
from compare_common import checker

# lib/vector-buffers/src/variants/disk_v2/ledger.rs (v0.61.0), `LedgerState`: the next record the writer takes, the
# writer's and the reader's data file, the last record the reader has acknowledged.
LEDGER = struct.Struct("<QHH4xQ")
LEDGER_FILE = "buffer.db"


class Buffer(NamedTuple):
    path: str            # in the tool's container
    env: dict[str, str]  # what makes the tool log what its buffer does


BUFFERS = {("vector", "disk-buffer"): Buffer("/var/lib/vector/buffer", {"VECTOR_LOG": "info,vector_buffers=debug"})}


def buffer_of(system: str, profile: str, cell: str) -> Buffer | None:
    return BUFFERS.get((system, profile)) if cell.startswith("crash-") else None


def read_ledger(folder: str) -> dict[str, int] | None:
    """The positions in the one ledger below `folder`, or None when there is none yet."""
    found = glob.glob(os.path.join(folder, "**", LEDGER_FILE), recursive=True)
    if len(found) != 1:
        return None
    with open(found[0], "rb") as handle:
        data = handle.read(LEDGER.size)
    if len(data) < LEDGER.size:
        return None
    writer_next, writer_file, reader_file, reader_last = LEDGER.unpack(data)
    return {"writer_next_record": writer_next, "writer_file": writer_file, "reader_file": reader_file,
            "reader_last_record": reader_last}


class Keeper:
    """Collects the evidence of one run. `copy(target)` puts the stopped tool's buffer directory there."""

    def __init__(self, logs: str):
        self.folder, self.path = os.path.join(logs, "buffer"), os.path.join(logs, "buffer.json")
        self.kills: list[dict[str, Any]] = []
        shutil.rmtree(self.folder, ignore_errors=True)  # of an attempt that did not finish

    def at_kill(self, copy: Any, keys: list[str]) -> None:
        number = len(self.kills) + 1
        target = os.path.join(self.folder, f"kill-{number}")
        os.makedirs(target)
        copy(target)
        self.kills.append({"kill": number, "ledger": read_ledger(target), "keys": keys})

    def finish(self, snapshot: checker.Snapshot, tag: str, lost: bool) -> list[dict[str, Any]]:
        """Say for each kill how far the ledger was beyond the store; keep the data files of a run that lost."""
        lines = {}
        for key, body in snapshot.objects.items():
            text = None if check_bucket.is_metadata(key) or check_bucket.is_orphan(key) else checker.decode(body)
            lines[key] = 0 if text is None else len(checker.ids_in(text, tag)[0])
        out = []
        for kill in self.kills:
            stored = sum(lines.get(key, 0) for key in kill["keys"])
            ledger = kill["ledger"]
            known = ledger is not None and all(key in lines for key in kill["keys"])  # else a count would mislead
            beyond = max(0, ledger["reader_last_record"] - stored) if known else None
            out.append({"kill": kill["kill"], "ledger": ledger, "objects": len(kill["keys"]), "lines": stored,
                        "beyond": beyond})
        for path in [p for p in glob.glob(os.path.join(self.folder, "**"), recursive=True) if os.path.isfile(p)]:
            if os.path.basename(path) == LEDGER_FILE:
                continue
            if lost:
                with open(path, "rb") as source, gzip.open(path + ".gz", "wb", compresslevel=6) as target:
                    shutil.copyfileobj(source, target)
            os.remove(path)
        with open(self.path, "w", encoding="utf-8") as handle:
            json.dump(out, handle, indent=1)
        return out


def write_missing(logs: str, tag: str, missing: frozenset[int]) -> None:
    """`missing.json`: every record id the run lost. No file when it lost none."""
    path = os.path.join(logs, "missing.json")
    if os.path.exists(path):
        os.remove(path)
    if missing:
        with open(path, "w", encoding="utf-8") as handle:
            json.dump({"tag": tag, "missing": sorted(missing)}, handle)


def show(run_dir: str, out=None) -> int:
    """Print what the run's kills left; 1 when the run holds no such evidence."""
    found = sorted(glob.glob(os.path.join(run_dir, "logs", "*", "buffer.json")))
    for path in found:
        logs = os.path.dirname(path)
        with open(path, encoding="utf-8") as handle:
            kills = json.load(handle)
        missing: list[int] = []
        if os.path.exists(os.path.join(logs, "missing.json")):
            with open(os.path.join(logs, "missing.json"), encoding="utf-8") as handle:
                missing = json.load(handle)["missing"]
        ahead = [str(kill["kill"]) for kill in kills if kill["beyond"]]
        for kill in kills:
            ledger = kill["ledger"] or {}
            written = ledger["writer_next_record"] - 1 if ledger else "-"
            print(f"  kill {kill['kill']}: the ledger acknowledges {ledger.get('reader_last_record', '-')} of "
                  f"{written} events, the store holds {kill['lines']} lines in {kill['objects']} objects, beyond: "
                  f"{kill['beyond']}", file=out)
        said = f"the ledger was ahead of the store at kill {', '.join(ahead)}" if ahead else \
            "at no kill was the ledger seen ahead of the store"
        print(f"{os.path.basename(logs)}: {len(missing)} records lost; {said}", file=out)
    if not found:
        print("the run holds no kill run of a tool with a disk buffer", file=out)
    return 0 if found else 1


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("run_dir")
    return show(parser.parse_args(argv).run_dir)


if __name__ == "__main__":
    sys.exit(main())
