"""Every archived object against the bytes of the source it says it holds (#747).

A manifest names a source file and a byte range. The object must have the size and the SHA-256 of exactly those bytes,
read from the source files here, and the ranges must cover every file once. That holds for whole files and for line
files alike, because the objects are not compressed. `region_compare.check` reads the bucket.
"""
from __future__ import annotations

import hashlib
import json
import os
from collections.abc import Sequence
from typing import NamedTuple

from region_compare import check


class Verdict(NamedTuple):
    files_expected: int
    source_bytes: int
    payload_bytes: int
    objects: int
    objects_mismatched: int
    objects_unexplained: int  # an object without a manifest, or a manifest that names nothing that is there
    ranges_wrong: int
    problems: list[str]

    def columns(self) -> dict[str, int]:
        return {name: value for name, value in self._asdict().items() if name != "problems"}


class Source:
    """The files a run archives, and the SHA-256 of their ranges."""

    def __init__(self, directory: str):
        self.directory = directory
        self.sizes = {name: os.path.getsize(os.path.join(directory, name)) for name in sorted(os.listdir(directory))}
        self._digests: dict[tuple[str, int, int], str] = {}

    def digest(self, name: str, start: int, end: int) -> str:
        key = (name, start, end)
        if key not in self._digests:
            digest, left = hashlib.sha256(), end - start
            with open(os.path.join(self.directory, name), "rb") as handle:
                handle.seek(start)
                while left and (block := handle.read(min(left, 1 << 20))):
                    digest.update(block)
                    left -= len(block)
            self._digests[key] = digest.hexdigest()
        return self._digests[key]


def judge(source: Source, bucket: str, objects: Sequence[check.Object]) -> Verdict:
    """`objects` is all that the run's prefix holds."""
    data = {one.key: one for one in objects if not one.key.endswith((check.MANIFEST, ".receipt.json"))}
    ranges: dict[str, list[tuple[int, int]]] = {name: [] for name in source.sizes}
    problems, wrong, unexplained, vouched = [], set(), 0, set()
    for manifest in (one for one in objects if one.key.endswith(check.MANIFEST)):
        try:
            said = json.loads(manifest.body)
            uri, stated = said["object"]["uri"], said["object"]["checksum"]
            progress = said["source_progress"]
            name = os.path.basename(progress["path"])
            start, end = int(progress["start_byte"]), int(progress["end_byte"])
        except (ValueError, KeyError, TypeError) as exc:
            unexplained += 1
            problems.append(f"{manifest.key} cannot be read: {exc!r}")
            continue
        key = uri[len(f"s3://{bucket}/"):] if uri.startswith(f"s3://{bucket}/") else uri
        stored = data.get(key)
        if stored is None or name not in ranges or not 0 <= start < end <= source.sizes[name]:
            unexplained += 1
            problems.append(f"{manifest.key} names an object or a range that is not there")
            continue
        vouched.add(key)
        if (stored.size, stored.sha256) != (end - start, source.digest(name, start, end)) or stored.sha256 != stated:
            wrong.add(key)
            problems.append(f"{key} does not hold bytes {start} to {end} of {name}")
        ranges[name].append((start, end))
    for key in sorted(set(data) - vouched):
        unexplained += 1
        problems.append(f"{key} has no manifest")
    uncovered = 0
    for name, held in ranges.items():
        at = 0
        for start, end in sorted(held):
            if start != at:
                break
            at = end
        else:
            if at == source.sizes[name]:
                continue
        uncovered += 1
        problems.append(f"{name} is not covered exactly once")
    return Verdict(len(source.sizes), sum(source.sizes.values()), sum(one.size for one in data.values()), len(data),
                   len(wrong), unexplained, uncovered, problems)
