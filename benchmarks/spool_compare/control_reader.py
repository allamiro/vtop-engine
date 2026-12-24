"""Two small readers with a known answer, for the proof that the rename cells tell loss from no loss (#748).

    python3 -m spool_compare.control_reader <config.json> [--store http://minio:9000/bench/control] [--state FILE]

The configuration (`tools/control/`) lists the paths to watch and what to do `at_rename`:

- `stop`: read by path. When another file is at the path, the old one is given up and the new one read from its start,
  so lines that were unread at the rename are lost;
- `follow`: read the renamed file to its end first. While running it is still open; after a restart it is looked for in
  its directory by the inode in the state file.

Complete lines go to the store as plain-text objects with an anonymous PUT; the position is saved after the store has
answered. This is not a product and never a row of a comparison: only `spool_compare.unmatched_proof` runs it.
"""
from __future__ import annotations

import argparse
import json
import os
import time
import urllib.request
from collections.abc import Callable
from typing import Any, BinaryIO

CHUNK = 4 * 2**20


def put(store: str, key: str, body: bytes) -> None:
    request = urllib.request.Request(f"{store}/{key}", data=body, method="PUT")
    with urllib.request.urlopen(request, timeout=30):
        pass


class Reader:
    def __init__(self, path: str, follow: bool, state: dict[str, Any], save: Callable[[], None],
                 send: Callable[[str, bytes], None]):
        self.path, self.follow, self.state, self.save, self.send = path, follow, state, save, send
        self.handle: BinaryIO | None = None

    def _open(self, path: str, inode: int | None) -> None:
        """Open `path`, at the saved position when it is the file that was being read."""
        self.handle = open(path, "rb")  # noqa: SIM115 - kept open between passes
        found = os.fstat(self.handle.fileno()).st_ino
        if found != inode:
            self.state.update(inode=found, offset=0)
            self.save()

    def _find(self, inode: int) -> str | None:
        directory = os.path.dirname(self.path)
        for name in os.listdir(directory):
            path = os.path.join(directory, name)
            if os.stat(path).st_ino == inode:
                return path
        return None

    def _drain(self) -> None:
        """Send every complete line from the position on."""
        assert self.handle is not None
        while True:
            self.handle.seek(self.state["offset"])
            data = self.handle.read(CHUNK)
            data = data[:data.rfind(b"\n") + 1]
            if not data:
                return
            source = os.path.basename(os.path.dirname(self.path))
            self.send(f"{source}/{self.state['inode']}-{self.state['offset']:012d}.txt", data)
            self.state["offset"] += len(data)
            self.save()

    def step(self) -> None:
        """One pass: finish or give up a file that left the path, then read what is at the path."""
        try:
            at_path = os.stat(self.path).st_ino
        except FileNotFoundError:
            return
        inode = self.state.get("inode")
        if inode is not None and at_path != inode:
            if self.follow:
                if self.handle is None:
                    left = self._find(inode)
                    if left is not None:
                        self._open(left, inode)
                if self.handle is not None:
                    self._drain()
            if self.handle is not None:
                self.handle.close()
                self.handle = None
        if self.handle is None:
            self._open(self.path, inode)
        self._drain()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("config")
    parser.add_argument("--store", default="http://minio:9000/bench/control")
    parser.add_argument("--state", default="/data/state.json")
    parser.add_argument("--interval", type=float, default=0.5)
    args = parser.parse_args(argv)
    with open(args.config, encoding="utf-8") as handle:
        config = json.load(handle)
    if config["at_rename"] not in ("stop", "follow"):
        raise SystemExit(f"at_rename is {config['at_rename']!r}, not stop or follow")
    states: dict[str, dict[str, Any]] = {}
    if os.path.exists(args.state):
        with open(args.state, encoding="utf-8") as handle:
            states = json.load(handle)

    def save() -> None:
        with open(args.state + ".new", "w", encoding="utf-8") as handle:
            json.dump(states, handle)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(args.state + ".new", args.state)

    readers = [Reader(path, config["at_rename"] == "follow", states.setdefault(path, {}), save,
                      lambda key, body: put(args.store, key, body)) for path in config["paths"]]
    print(f"control reader: {config}", flush=True)
    while True:
        for reader in readers:
            reader.step()
        time.sleep(args.interval)


if __name__ == "__main__":
    main()
