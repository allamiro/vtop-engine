#!/usr/bin/env python3
"""Put the sources of an archive together again, from a copy of the bucket alone.

    python3 scripts/restore-from-bucket.py --archive <copy of the bucket> --out <directory> [--json report.json]

It needs no ledger, no engine and no source. It reads every manifest, checks each object against the manifest's size
and SHA-256, puts the ranges of each file, spool and Kafka partition in order, and writes one file for each:

    <out>/<tenant>/file/var/log/app.log
    <out>/<tenant>/syslog_spool/...
    <out>/<tenant>/kafka/<topic>/<partition>      the values, each followed by a newline

A range that was archived twice is written once. A file that was renamed is one file, under its first name. Where a
path held several files one after the other, each gets a number, the oldest first: `app.log~1`, `app.log~2`.

Exit status: 0 when nothing between the first and the last archived byte is missing and every object matches its
manifest; 1 when there is a `PROBLEM:` line, which says what is missing, damaged, or had to be guessed; 2 when it could
not run. A `NOTE:` line says what to look at, and does not change the status.

A manifest names no content of a file. Two ranges that only touch are taken for one file when the path, or the inode,
and the order speak for it. And nothing here proves that a manifest is genuine: run `vtopctl verify-manifest` with the
archive's key first. The operator page is docs/operate/restore.md.
"""
from __future__ import annotations

import argparse
import bisect
import collections
import gzip
import hashlib
import itertools
import json
import os
import re
import subprocess
import sys
from typing import Dict, List, Optional, Tuple

STAMP = re.compile(r"^\d{8}T\d{6}Z$")
WHEN = re.compile(r"^(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d)(?:\.(\d+))?(?:Z|\+00:00)$")
VERSIONS = ("0.1", "0.2", "0.3", "0.4")
KINDS = ("file", "syslog_spool", "kafka")
UNPLACED = "vtop-unplaced"
TOKEN = re.compile(r"[^A-Za-z0-9_-]")
SHORT = re.compile(r"^(.{1,24})-[0-9a-f]{16}$")
Range = Tuple[int, int]


def shown(text: object) -> str:
    """A name from a manifest on one line: a newline in it must not look like a line of this script."""
    return "".join(c if c.isprintable() else c.encode("unicode_escape", "surrogatepass").decode() for c in str(text))


def field(of: object, name: str, kind: type, optional: bool = False):
    value = of.get(name) if isinstance(of, dict) else None
    if value is None and optional:
        return None
    if not isinstance(value, kind) or isinstance(value, bool):
        raise ValueError(f"its {name} is {value!r}")
    return value


class Damaged(Exception):
    """An object that is not what its manifest says."""


def decompress(data: bytes, compression: str) -> bytes:
    if compression == "none":
        return data
    if compression == "gzip":
        return gzip.decompress(data)
    if compression == "zstd":
        try:
            from compression import zstd  # Python 3.14
        except ImportError:
            done = subprocess.run(["zstd", "-dcq"], input=data, capture_output=True, check=False)
            if done.returncode:
                raise Damaged(f"zstd: {done.stderr.decode(errors='replace').strip()}")
            return done.stdout
        return zstd.decompress(data)
    raise Damaged(f"unknown compression {compression!r}")


class Piece:
    """One manifest: a range of one source. A byte range is [start, end), and so are Kafka offsets here."""

    def __init__(self, manifest: dict, object_path: str):
        self.object_path = object_path
        stored = field(manifest, "object", dict)
        self.uri = field(stored, "uri", str)
        self.size = field(stored, "size_bytes", int)
        self.algorithm = field(stored, "checksum_algorithm", str, optional=True)
        self.checksum = field(stored, "checksum", str, optional=True)
        self.compression = field(manifest, "compression", str)
        self.batch_id = field(manifest, "batch_id", str)
        when = WHEN.match(field(manifest, "created_at", str))
        if not when:
            raise ValueError(f"its created_at is {manifest['created_at']!r}")
        self.created_at = (when[1], (when[2] or "").ljust(9, "0"))
        self.record_count = field(manifest, "record_count", int)
        self.tenant = field(manifest, "tenant", str)
        # Up to 0.2 the range of a batch of several reads began at the last of them.
        self.may_begin_earlier = field(manifest, "version", str) in ("0.1", "0.2")
        progress = field(manifest, "source_progress", dict)
        self.kind = field(progress, "source_type", str)
        if self.kind not in KINDS:
            raise ValueError(f"its source_type is {self.kind!r}")
        self.is_kafka = self.kind == "kafka"
        self.inode, self.engine, self.file_size = None, None, 0
        if self.is_kafka:
            self.path = f"{field(progress, 'topic', str)}/{field(progress, 'partition', int)}"
            self.start, self.end = field(progress, "start_offset", int), field(progress, "end_offset", int) + 1
        else:
            self.path = field(progress, "path", str)
            self.start, self.end = field(progress, "start_byte", int), field(progress, "end_byte", int)
            self.inode = field(progress, "inode", int, optional=True)
            self.file_size = field(progress, "file_size", int, optional=True) or 0
            self.engine = engine_of(self.uri, self.path, self.start, self.end)
        if not 0 <= self.start < self.end:
            raise ValueError(f"its range is {self.start}..{self.end}")

    @property
    def order(self) -> tuple:
        return self.created_at, self.start

    def __str__(self) -> str:
        return f"{self.path} {self.start}..{self.end} ({self.batch_id})"


def shortened(raw: str, kept: int) -> str:
    """A name as the engine writes it into an object's name when it is too long: its end, and a hash of all of it."""
    return f"{TOKEN.sub('_', raw)[-kept:]}-{hashlib.sha256(raw.encode()).hexdigest()[:16]}"


def engine_of(uri: str, source: str, start: int, end: int) -> Optional[str]:
    """The engine in an object's name, `vtop-<engine>-<source>-b<start>-<end>...`: two hosts that share a bucket can
    have the same path and inode. None for an object that is named by its batch, which carries no engine."""
    # The last place that fits: a path or an engine's name can hold the same text, what follows the range cannot.
    head, found, _ = uri.rsplit("/", 1)[-1].rpartition(f"-b{start}-{end}-")
    if not found or not head.startswith("vtop-"):
        return None
    head = head[len("vtop-"):]
    for name in (TOKEN.sub("_", source), shortened(source, 48), shortened(source, 24)):
        if head.endswith("-" + name):
            engine = head[: -len(name) - 1]
            return None if STAMP.match(engine) else engine
    return None


class Objects:
    """The checked and decoded bytes of the objects, the last few kept. By piece and not by object: two manifests can
    name one object, and what it holds has to match each of them."""

    def __init__(self, keep: int = 4):
        self.keep = keep
        self.cache: "collections.OrderedDict[Piece, bytes]" = collections.OrderedDict()
        self.unchecked: Dict[str, Piece] = {}

    def data(self, piece: Piece) -> bytes:
        if piece in self.cache:
            self.cache.move_to_end(piece)
            return self.cache[piece]
        self.cache[piece] = data = self.read(piece)
        if len(self.cache) > self.keep:
            self.cache.popitem(last=False)
        return data

    def read(self, piece: Piece) -> bytes:
        try:
            with open(piece.object_path, "rb") as f:
                stored = f.read()
        except (OSError, ValueError) as e:  # ValueError: a name that no file can have
            raise Damaged(f"its object cannot be read: {e}") from e
        if len(stored) != piece.size:
            raise Damaged(f"its object has {len(stored)} bytes, not {piece.size}")
        digest = self.digest(piece, stored)
        if digest is None:
            self.unchecked[piece.object_path] = piece
        elif digest != piece.checksum:
            raise Damaged(f"its object does not match the checksum ({piece.algorithm}) in the manifest")
        try:
            data = decompress(stored, piece.compression)
        except Damaged:
            raise
        except Exception as e:  # each library has its own, and one bad object must not end the run
            raise Damaged(f"its object cannot be decompressed: {e}") from e
        if piece.is_kafka:
            if data.count(b"\n") < piece.record_count:
                raise Damaged(f"its object holds fewer than {piece.record_count} records")
            return data
        if piece.may_begin_earlier and piece.end - piece.start < len(data) <= piece.end:
            piece.start = piece.end - len(data)
        if len(data) != piece.end - piece.start:
            raise Damaged(f"its object holds {len(data)} bytes for a range of {piece.end - piece.start}")
        return data

    @staticmethod
    def digest(piece: Piece, stored: bytes) -> Optional[str]:
        """None when there is nothing to compare with, or no program that can."""
        if piece.checksum and piece.algorithm == "sha256":
            return hashlib.sha256(stored).hexdigest()
        if piece.checksum and piece.algorithm == "blake3":
            try:
                done = subprocess.run(["b3sum", "--no-names"], input=stored, capture_output=True, check=True)
            except (OSError, subprocess.CalledProcessError):
                return None
            return done.stdout.decode().strip()
        return None

    def part(self, piece: Piece, start: int, end: int) -> Optional[bytes]:
        """The bytes of [start, end) of a piece. None when its records cannot be told apart by offset: a Kafka value
        with a newline in it, or offsets without a record."""
        data = self.data(piece)
        if (start, end) == (piece.start, piece.end):
            return data
        if not piece.is_kafka:
            return data[start - piece.start: end - piece.start]
        lines = [line + b"\n" for line in data.split(b"\n")[:-1]]
        if not len(lines) == piece.record_count == piece.end - piece.start:
            return None
        return b"".join(lines[start - piece.start: end - piece.start])


class Generation:
    """What one path (or partition) held at one time: segments in order, without overlap."""

    def __init__(self) -> None:
        self.starts: List[int] = []
        self.segments: List[Tuple[int, int, Piece]] = []
        self.paths: List[str] = []
        self.repeated: List[Piece] = []
        # Each with why it is not certain that the piece belongs here.
        self.unsure: List[Tuple[Piece, str]] = []
        self.by_order = 0
        # When its first piece was archived. The generations of a path are numbered by it.
        self.founded: tuple = ()

    def overlaps(self, piece: Piece) -> List[Tuple[int, int, Piece]]:
        at = max(bisect.bisect_right(self.starts, piece.start) - 1, 0)
        found = []
        for start, end, held in self.segments[at:]:
            if start >= piece.end:
                break
            if end > piece.start:
                found.append((max(start, piece.start), min(end, piece.end), held))
        return found

    def touches(self, piece: Piece) -> bool:
        at = bisect.bisect_left(self.starts, piece.end)
        after = at < len(self.starts) and self.starts[at] == piece.end
        at = bisect.bisect_left(self.starts, piece.start)
        return after or (at > 0 and self.segments[at - 1][1] == piece.start)

    def fits(self, piece: Piece, objects: Objects) -> int:
        """3: it repeats bytes that are here or touches them, under a name this file had. 2: it has such a name, and
        nothing speaks against it. 1: it repeats or touches bytes that are here, under another name. 0: it is not of this
        generation. -1: it overlaps what is here, and nobody can say whether with the same records.

        A repetition is no better evidence than a touch: log lines of the same length and content are common, so a
        range of a new file can equal the same range of the old one."""
        same_path = piece.path in self.paths
        if not same_path and piece.start == 0:
            return 0
        common = self.overlaps(piece)
        for start, end, held in common:
            mine, theirs = objects.part(piece, start, end), objects.part(held, start, end)
            if mine is None or theirs is None:
                return -1
            if mine != theirs:
                return 0
        if common or self.touches(piece):
            return 3 if same_path else 1
        return 2 if same_path else 0

    def adds(self, piece: Piece) -> bool:
        return sum(end - start for start, end, _ in self.overlaps(piece)) < piece.end - piece.start

    def add(self, piece: Piece) -> None:
        self.founded = self.founded or piece.order
        if piece.path not in self.paths:
            self.paths.append(piece.path)
        at, new = piece.start, []
        for start, end, _ in self.overlaps(piece):
            if at < start:
                new.append((at, start, piece))
            at = end
        if at < piece.end:
            new.append((at, piece.end, piece))
        if not new:
            self.repeated.append(piece)
        for segment in new:
            index = bisect.bisect_left(self.starts, segment[0])
            self.starts.insert(index, segment[0])
            self.segments.insert(index, segment)

    def holes(self, from_zero: bool) -> List[Range]:
        found, at = [], 0 if from_zero else self.starts[0]
        for start, end, _ in self.segments:
            if start > at:
                found.append((at, start))
            at = end
        return found


def generations(pieces: List[Piece], objects: Objects) -> List[Generation]:
    """Sort the pieces of one source into the generations it had, by their bytes, in the order they were archived. The
    name decides before the bytes, and of two that fit alike the newest is taken: a file that is gone gets no more
    ranges. One that fits only an older file is put there and said: it came late, or it is from a file that begins or
    goes on like the older one."""
    found: List[Generation] = []
    for piece in sorted(pieces, key=lambda p: p.order):
        fits = [(generation.fits(piece, objects), generation) for generation in reversed(found)]
        best = max((how for how, _ in fits), default=0)
        why = ""
        if best <= 0:
            if any(how < 0 for how, _ in fits):
                why = "overlaps an object with other records or offsets, so its records can be there twice"
            chosen = Generation()
            found.append(chosen)
        else:
            at = next(n for n, (how, _) in enumerate(fits) if how == best)
            chosen = fits[at][1]
            if chosen.adds(piece) and any(how == best for how, _ in fits[at + 1:]):
                why = "fits more than one file that this path held"
            elif at > 0:
                why = "fits an older file, although this path, or this inode, held a newer one by then"
            elif best == 1 and not chosen.overlaps(piece) and (
                    os.path.dirname(piece.path) not in map(os.path.dirname, chosen.paths)):
                why = f"has the inode of {chosen.paths[0]} and begins where that ends, but is in another directory"
            elif len(found) > 1 and chosen.adds(piece):
                chosen.by_order += 1
        if why:
            chosen.unsure.append((piece, why))
        chosen.add(piece)
        if best <= 0:
            take_back_the_start(chosen, found)
    for generation in found:
        take_back_the_start(generation, found)
    return found


def take_back_the_start(generation: Generation, found: List[Generation]) -> None:
    """A new file can begin with the bytes of the old one. Its first pieces were then taken for repetitions, until one
    came that differs."""
    while generation.starts[0] > 0:
        first, before = generation.starts[0], generation.segments[0][2].order
        alike = [(piece.order, other, piece) for other in found if other is not generation for piece in other.repeated
                 if piece.end == first and piece.path in generation.paths]
        if not alike:
            return
        earlier = [item for item in alike if item[0] <= before]
        pick = max if earlier else min
        _, other, piece = pick(earlier or alike, key=lambda item: item[0])
        other.repeated.remove(piece)
        generation.add(piece)
        if piece.is_kafka:  # a file has a beginning; a partition may have lost its own to retention
            generation.unsure.append((piece, "has the records that an older topic had at these offsets"))


def key_of(uri: str) -> str:
    """`s3://bucket/key` to `key`, refusing one that leads out of the bucket."""
    key = uri.partition("://")[2].partition("/")[2]
    if "\0" in key or any(part in ("", ".", "..") for part in key.split("/")):
        raise ValueError(f"not a key of this archive: {uri}")
    return key


def lies_at(path: str, key: str) -> Tuple[str, str]:
    """The directory of this copy that `path`, which has the key `key` in the bucket, was copied to, and what is in
    front of the names there in the bucket: a copy of a prefix alone does not have the prefix in it."""
    parts, names = path.replace(os.sep, "/").split("/"), key.split("/")
    alike = 0
    while alike < min(len(parts), len(names)) and parts[-1 - alike] == names[-1 - alike]:
        alike += 1
    if not alike:
        raise ValueError(f"it belongs at {key}")
    return "/".join(parts[:-alike]) + "/", "".join(name + "/" for name in names[:-alike])


def collect(archive: str, problems: List[str]) -> List[Piece]:
    """Read every manifest. One that cannot be used is a problem, and no reason to leave out the others."""
    pieces: List[Piece] = []
    objects, named = set(), set()
    found = []

    def closed(error: OSError) -> None:
        problems.append(f"{error.filename} cannot be listed, so what is in it is not restored: {error.strerror}")

    for directory, names, files in os.walk(os.path.abspath(archive), onerror=closed):
        names.sort()
        for name in names:
            if os.path.islink(os.path.join(directory, name)):
                problems.append(f"{os.path.join(directory, name)} is a symbolic link to a directory, so what is in it "
                                "is not restored")
        for name in sorted(files):
            path = os.path.join(directory, name)
            if not name.endswith(".manifest.json"):
                if name.startswith("vtop-") and not name.endswith((".receipt.json", ".partial", ".vtopck")):
                    objects.add(path)
                continue
            try:
                with open(path, "rb") as f:
                    manifest = json.load(f)
                if not isinstance(manifest, dict) or manifest.get("protocol") != "VTOP":
                    raise ValueError("it is not a manifest of this engine")
                if manifest.get("version") not in VERSIONS:
                    raise ValueError(f"its version is {manifest.get('version')!r}, which this script does not know")
                key = key_of(field(field(manifest, "manifest", dict), "uri", str))
                found.append((path, manifest, key, *lies_at(path, key)))
            except (OSError, ValueError, RecursionError) as e:
                problems.append(f"manifest {path} cannot be used, and its range is not restored: {e}")
    # With whole keys in the copy, one that lies elsewhere was moved there.
    whole = any(not prefix for _, _, _, _, prefix in found)
    for path, manifest, key, root, prefix in found:
        try:
            if whole and prefix:
                raise ValueError(f"it belongs at {key}")
            of = key_of(field(field(manifest, "object", dict), "uri", str))
            if not of.startswith(prefix):
                raise ValueError(f"its object is at {of} in the bucket, and this is a copy of {prefix} alone")
            stored = os.path.join(root, *of[len(prefix):].split("/"))
            named.add(stored)
            pieces.append(Piece(manifest, stored))
        except (OSError, ValueError, RecursionError) as e:
            problems.append(f"manifest {path} cannot be used, and its range is not restored: {e}")
    lost = sorted(objects - named)
    if lost:
        problems.append(f"{len(lost)} object(s) have no manifest here and are not restored: an upload that never "
                        f"finished, or a manifest that is lost. The first is {lost[0]}")
    return pieces


def name_engines_alike(pieces: List[Piece], problems: List[str]) -> None:
    """One engine can have two names here: an object's name with a long engine and a long source shortens both, and it
    gets too long only when the offsets have enough digits. Each shortened name is replaced by the full one."""
    names = {piece.engine for piece in pieces if piece.engine is not None}
    full = {}
    for name in sorted(names):
        short = SHORT.match(name)
        ends = [other for other in sorted(names) if short and other != name and other[-24:] == short[1]]
        # The hash is of the name in the configuration. What stands for a `_` there is not known: often a dot.
        sure = [other for other in ends if name in (shortened(other, 24), shortened(other.replace("_", "."), 24))]
        maybe = [other for other in ends if "_" in other]
        if sure:
            full[name] = sure[0]
        elif len(maybe) == 1:
            full[name] = maybe[0]
            problems.append(f"the engine names {name} and {maybe[0]} were taken for one engine: they end alike")
    for piece in pieces:
        piece.engine = full.get(piece.engine, piece.engine)


def group(pieces: List[Piece]) -> Dict[tuple, List[Piece]]:
    """The pieces of each source: a partition, or a file by its engine and inode, since a file keeps its inode when it
    is renamed. Without an inode, by its path."""
    def unit(piece: Piece) -> object:
        return piece.path if piece.inode is None else piece.inode

    # An object of a release before the engine was in the name takes the engine that the same file has elsewhere: under
    # the same path, or else under another, since it can have been renamed between the two releases.
    by_path, by_unit = collections.defaultdict(set), collections.defaultdict(set)
    for piece in pieces:
        if piece.engine is not None:
            by_path[(piece.tenant, piece.kind, piece.path, piece.inode)].add(piece.engine)
            by_unit[(piece.tenant, piece.kind, unit(piece))].add(piece.engine)
    groups = collections.defaultdict(list)
    for piece in pieces:
        engine = piece.engine
        if engine is None and not piece.is_kafka:
            known = by_path.get((piece.tenant, piece.kind, piece.path, piece.inode)) \
                or by_unit[(piece.tenant, piece.kind, unit(piece))]
            engine = next(iter(known)) if len(known) == 1 else None
        groups[(piece.tenant, piece.kind, engine or "", str(unit(piece)))].append(piece)
    return groups


def place(out: str, tenant: str, kind: str, path: str) -> str:
    """Where a source goes. The names come from a manifest, which somebody else may have written."""
    parts = [tenant, kind] + [part for part in path.split("/") if part not in ("", ".")]
    if any(part in ("", ".", "..") or "\0" in part or os.sep in part for part in parts):
        raise ValueError("it leads out of the output directory")
    return os.path.join(out, *parts)


def create(out: str, tenant: str, kind: str, name: str, problems: List[str]):
    """The new file for a source. A name that cannot be used here, or that is taken, gets a number instead."""
    try:
        target = place(out, tenant, kind, name)
        os.makedirs(os.path.dirname(target), exist_ok=True)
        return open(target, "xb")
    except (OSError, ValueError) as e:
        os.makedirs(os.path.join(out, UNPLACED), exist_ok=True)
        for number in itertools.count(1):
            try:
                made = open(os.path.join(out, UNPLACED, str(number)), "xb")
            except FileExistsError:
                continue
            problems.append(f"{tenant}/{kind}/{name} is in {UNPLACED}/{number}: its name cannot be used ({e})")
            return made


def hint(outputs: dict, generation: Generation, end: int) -> str:
    """logrotate's copytruncate leaves a copy, and the engine archives only what it had not read of the original. The
    manifests do not say so, but the original then ends where the copy begins."""
    if generation.starts[0] != end or generation.segments[0][2].is_kafka:
        return ""
    ends = [g.paths[-1] for found in outputs.values() for _, g in found if g is not generation
            and g.segments[-1][1] == end and not g.segments[-1][2].is_kafka]
    return f"; {', '.join(sorted(set(ends)))} ends there, so this may be a copy of it" if ends else ""


def restore(archive: str, out: str) -> dict:
    problems: List[str] = []
    notes: List[str] = []
    objects = Objects()
    outputs = collections.defaultdict(list)
    pieces = collect(archive, problems)
    name_engines_alike(pieces, problems)
    for (tenant, kind, engine, _), members in sorted(group(pieces).items()):
        good, bad = [], []
        for piece in members:
            try:
                objects.data(piece)
                good.append(piece)
            except Damaged as e:
                bad.append((piece, e))
        # An object with the same range and the same checksum holds the same bytes. They stand in for the damaged ones,
        # and not for the piece: it can belong to another of the files that this path held.
        twins = {(piece.start, piece.end, piece.algorithm, piece.checksum): piece for piece in good if piece.checksum}
        for piece, why in bad:
            twin = twins.get((piece.start, piece.end, piece.algorithm, piece.checksum))
            if twin is None:
                problems.append(f"{piece} is not restored: {why}")
                continue
            notes.append(f"{piece}: {why}. {twin.batch_id} has the same bytes, and they were taken")
            piece.object_path, piece.size, piece.compression = twin.object_path, twin.size, twin.compression
            piece.record_count = twin.record_count
            good.append(piece)
        for generation in generations(good, objects):
            outputs[(tenant, kind, generation.paths[0])].append((engine, generation))
    report = []
    for (tenant, kind, path), found in sorted(outputs.items()):
        found.sort(key=lambda item: item[1].founded)
        for number, (engine, generation) in enumerate(found, 1):
            name = path if len(found) == 1 else f"{path}~{number}"
            with create(out, tenant, kind, name, problems) as f:
                for start, end, piece in generation.segments:
                    try:
                        part = objects.part(piece, start, end)
                        if part is None:
                            problems.append(f"{piece} overlaps another object and cannot be cut at {start}..{end}; "
                                            "its records are written in full")
                            part = objects.data(piece)
                    except Damaged as e:
                        problems.append(f"{piece} is not restored: it was read before, and now {e}")
                        continue
                    f.write(part)
            describe(name, kind, generation, outputs, problems, notes)
            report.append({
                "file": os.path.relpath(f.name, out), "engine": engine, "names": generation.paths,
                "start": generation.starts[0], "end": generation.segments[-1][1],
                "missing": generation.holes(from_zero=kind != "kafka"),
                "objects": len({piece.object_path for _, _, piece in generation.segments}),
                "repeated": len(generation.repeated),
            })
    if objects.unchecked:
        first = next(iter(objects.unchecked.values()))
        problems.append(f"{len(objects.unchecked)} object(s) were checked by their size only: the manifest has no "
                        f"checksum, or it is a blake3 one and there is no b3sum here. The first is {first}")
    return {"restored": report, "problems": problems, "notes": notes}


def describe(name: str, kind: str, generation: Generation, outputs: dict, problems: List[str],
             notes: List[str]) -> None:
    """Say what is missing from one restored file, and what about it is a guess."""
    first, last = generation.starts[0], generation.segments[-1][1]
    what = "offsets" if kind == "kafka" else "bytes"
    for start, end in generation.holes(from_zero=kind != "kafka"):
        problems.append(f"{name}: {what} {start}..{end} are not in the archive{hint(outputs, generation, end)}")
    for piece, why in generation.unsure:
        problems.append(f"{piece} {why}; it was put into {name}")
    if generation.by_order:
        notes.append(f"{name}: {generation.by_order} range(s) were put here by their order alone. This path, or this "
                     "inode, held several files")
    used = {piece.object_path: piece for _, _, piece in generation.segments}.values()
    if kind == "kafka":
        without = sum(max(piece.end - piece.start - piece.record_count, 0) for piece in used)
        if without:
            problems.append(f"{name}: {without} of the offsets {first}..{last} have no record in the objects that "
                            "cover them")
        for piece in used:
            if piece.record_count > piece.end - piece.start:
                problems.append(f"{piece} holds {piece.record_count} records, more than it has offsets")
        return
    size = max(piece.file_size for piece in used)
    if size > last:
        notes.append(f"{name}: the file had at least {size} bytes when it was last read; {last}..{size} are not in the "
                     "archive")


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n", 1)[0])
    parser.add_argument("--archive", required=True, help="a local copy of the bucket, or of a prefix of it")
    parser.add_argument("--out", required=True, help="a directory that does not exist yet, or is empty")
    parser.add_argument("--json", help="write the report to this file too")
    args = parser.parse_args(argv)
    if not os.path.isdir(args.archive):
        parser.error(f"{args.archive} is not a directory")
    if os.path.isdir(args.out) and os.listdir(args.out):
        parser.error(f"{args.out} is not empty")
    try:
        report = restore(args.archive, args.out)
        if args.json:
            with open(args.json, "w", encoding="utf-8") as f:
                json.dump(report, f, indent=2)
    except OSError as e:
        print(f"PROBLEM: stopped, and what is in {args.out} is not complete: {e}", file=sys.stderr)
        return 2
    for item in report["restored"]:
        names = f", also named {', '.join(item['names'][1:])}" if item["names"][1:] else ""
        print(shown(f"{item['file']}: {item['start']}..{item['end']} from {item['objects']} object(s){names}"))
    if not report["restored"] and not report["problems"]:
        report["problems"].append("no manifest found")
    for line in report["notes"]:
        print(f"NOTE: {shown(line)}", file=sys.stderr)
    for line in report["problems"]:
        print(f"PROBLEM: {shown(line)}", file=sys.stderr)
    return 1 if report["problems"] else 0


if __name__ == "__main__":
    sys.exit(main())
