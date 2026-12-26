"""What is kept of a run's bucket once the bucket is gone: one small file per row, and the ids that are wrong.

A row's counts come from the stored objects, and those are deleted: a full-size run would keep hundreds of gigabytes.
So every row writes `logs/<row>/stored.jsonl.gz` before that, enough to count the row again without the harness:

- line 1: `{"format": 1, "of": "ids", "tag", "expected", "ignore", "named_only", "manifests", "compared", "objects"}`.
  The run sent the sequence numbers 0 to `expected` - 1 under `tag`. `ignore` holds tags whose ids are no finding (a
  topic that was made again). With `named_only` an object counts only when a manifest names it. `compared` says whether
  its lines were compared with what was written; it is absent in a file from before that;
- then one line per object: `key`, `what` (`data`, `metadata`, `orphan`, `incomplete`), `bytes`, `sha256`, `modified`
  (the store's LastModified, epoch seconds), and for data `named` (whether a manifest names it, null for a tool that
  writes none), `torn`, and `ids`: per tag the sequence numbers in the order they are stored, as the first one and then
  the difference to the one before (`numbers`). `altered` is the number of its lines that are not byte for byte what
  the generator or the producer wrote for the id in them, or that have no such id; null for a tool that writes records
  its own way and in a cell that is timed, absent in a file from before it was counted. A manifest has `names` and
  `source_type`.

For whole files (`"of": "files"`) line 1 holds `files` ({name: [bytes, SHA-256]}), and a data object `file`, the name
of the file whose content it has, or null. With `by_key` an object of other content is a damaged copy only when its key
ends in a file's name (`meant`), and else one too many, as the link kind counts.

A tool that names its objects in manifests has done with a record when a manifest names the object that holds it. The
counts of a row take every object, for every tool and in every table so far, so `unnamed_only` stands beside them: the
expected records whose only copies are in objects that no manifest names. For the tool those are not archived, whatever
`gaps` says. It is null for a tool without manifests.

The row holds the file's SHA-256 (`evidence_sha256`). `recount` reads a file back and counts; `why_not` says why a row
has no good evidence, and `runner.run_plan` makes such a row `failed`: a count that nobody can check is no result. The
same goes for a table from before the column `altered_lines` whose note does not name the altered lines.

`missing-repeated.json.gz` beside it lists the ids that are in no object and those that are there more than once, as
ranges. Each list holds `LIST_LIMIT` ranges at most; `cut` says whether it was cut, and the row's note does too.
"""
from __future__ import annotations

import array
import gzip
import hashlib
import json
import os
import re
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from typing import Any, NamedTuple

from compare_common import checker

FORMAT = 1
RECORDED = {"stored_records": FORMAT}  # in environment.json of a run whose rows have this file (not in the fingerprint)
STORED, LISTS = "stored.jsonl.gz", "missing-repeated.json.gz"
LIST_LIMIT = 100_000
SIZE_LIMIT_MIB = 8  # what aws/guard.py counts per row (EVIDENCE_MIB); `why_large` names a file above it
MANIFEST = ".manifest.json"
NEVER = float("inf")


class Counts(NamedTuple):
    """A row's counts as its evidence gives them, under the names of the ids kinds (`NAMES` has the others)."""

    records_expected: int
    records_present: int
    gaps: int
    duplicates: int
    torn_objects: int
    orphan_objects: int
    unexpected: int


class Kept(NamedTuple):
    """What `write_ids` has to say of a row's evidence."""

    sha256: str
    archived: list[int]  # for each of `moments`, how many of the expected records were archived by then
    unnamed_only: int | None
    altered_lines: int | None
    first_altered: str

    @property
    def columns(self) -> dict[str, Any]:
        return {"evidence_sha256": self.sha256, "unnamed_only": "" if self.unnamed_only is None else self.unnamed_only,
                "altered_lines": "" if self.altered_lines is None else self.altered_lines}

    @property
    def note(self) -> str:
        return "; ".join(filter(None, (
            self.unnamed_only and f"{self.unnamed_only} records are only in objects that no manifest names",
            self.altered_lines and f"{said_altered(self.altered_lines)}, the first {self.first_altered}")))


# The same counts of a run of whole files.
FILE_COUNTS = ("files_expected", "objects_committed", "objects_mismatched", "objects_extra")


def folder(run_dir: str, key: Sequence[str]) -> str:
    """Where a row's files are: `logs/` and its key."""
    return os.path.join(run_dir, "logs", re.sub(r"[^\w.-]+", "_", "-".join(key)))


# ------------------------------------------------------------------- writing


def differences(numbers: Sequence[int]) -> list[int]:
    return [number - before for number, before in zip(numbers, (0, *numbers))]


def numbers(kept: Iterable[int]) -> Iterator[int]:
    """The sequence numbers that `differences` packed."""
    at = 0
    for step in kept:
        at += step
        yield at


def _write(path: str, lines: Iterable[Any]) -> str:
    """Write JSON lines, compressed and the same bytes every time, durable before the name exists; their SHA-256."""
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path + ".tmp", "wb") as raw:
        with gzip.GzipFile(filename="", mode="wb", fileobj=raw, mtime=0, compresslevel=6) as handle:
            for line in lines:
                handle.write(json.dumps(line, separators=(",", ":")).encode() + b"\n")
        raw.flush()
        os.fsync(raw.fileno())
    os.replace(path + ".tmp", path)
    return sha256_of(path)


def sha256_of(path: str) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        while block := handle.read(1 << 20):
            digest.update(block)
    return digest.hexdigest()


def read_manifest(body: bytes, prefix: str) -> dict[str, Any]:
    """The object key a VTOP manifest names, below `prefix`, and its source; `unreadable` when it cannot be read."""
    try:
        said = json.loads(body)
        key = said["object"]["uri"].split("/", 3)[3]
        return {"names": key[len(prefix) + 1:] if prefix and key.startswith(prefix + "/") else key,
                "source_type": said.get("source_type")}
    except (ValueError, KeyError, IndexError, TypeError, AttributeError):
        return {"unreadable": True}


def altered_lines(text: bytes, written: Callable[[str, int], bytes], tags: Iterable[str]) -> tuple[int, str]:
    """How many lines of an object's text are not what `written` gives for the tag and the number in them, and what the
    first of those is: its id, or its number in the text when it has none of `tags`."""
    lines = text.split(b"\n")
    if not lines[-1]:
        lines.pop()
    count, first, known = 0, "", {tag.encode(): tag for tag in tags}
    for at, line in enumerate(lines, 1):
        found = checker.ID_TOKEN.search(line)
        if found is None or found[1] not in known or line != written(known[found[1]], int(found[2])):
            count += 1
            first = first or (found[0].decode() if found else f"line {at}")
    return count, first


def said_altered(count: int) -> str:
    """How a row's note names its altered lines; `why_not` looks for it in a table from before `altered_lines`."""
    return f"{count} stored lines are not byte for byte what was written"


def write_ids(where: str, snapshot: checker.Snapshot, result: checker.Result, *, tag: str,
              is_metadata: Callable[[str], bool], is_orphan: Callable[[str], bool] = lambda key: False,
              manifests: bool = False, prefix: str = "", named_only: bool = False, ignore: Sequence[str] = (),
              moments: Sequence[float] = (), written: Callable[[str, int], bytes] | None = None) -> Kept:
    """Write `stored.jsonl.gz` of a run that archived records. `written` gives the line that was written for a tag and a
    number, for a tool that stores it as it came.

    Archived means in an object that the store had finished, and for a tool with `manifests` in one that a manifest
    names, from the time of the first such manifest. An object that was written again counts from its last write, the
    only one a store shows."""
    metadata = {key: read_manifest(snapshot.objects[key], prefix) if key.endswith(MANIFEST) else {}
                for key in snapshot.objects if is_metadata(key) and not is_orphan(key)}
    named: dict[str, float] = {}
    for key, said in metadata.items():
        if "names" in said:  # an object that a restart used again has a second manifest: the first archived it
            named[said["names"]] = min(snapshot.last_modified.get(key, NEVER), named.get(said["names"], NEVER))
    torn, expected = set(result.torn_keys), result.expected
    since = array.array("d", [NEVER]) * (expected if moments else 0)
    loose: set[int] = set()
    altered: list[tuple[int, str]] = []

    def lines() -> Iterator[Any]:
        yield {"format": FORMAT, "of": "ids", "tag": tag, "expected": expected, "ignore": list(ignore),
               "named_only": named_only, "manifests": manifests, "compared": written is not None,
               "objects": len(snapshot.objects) + len(snapshot.incomplete_uploads)}
        for key in sorted(snapshot.objects):
            body = snapshot.objects[key]
            line: dict[str, Any] = {"key": key, "what": "data", "bytes": len(body),
                                    "sha256": hashlib.sha256(body).hexdigest(),
                                    "modified": snapshot.last_modified.get(key)}
            if is_orphan(key):
                line["what"] = "orphan"
            elif key in metadata:
                line.update(what="metadata", **metadata[key])
            else:
                line["named"] = key in named if manifests else None
                line["torn"] = key in torn
                text = checker.decode(body) or b""
                line["altered"] = None
                if written is not None:
                    line["altered"], first = altered_lines(text, written, (tag, *ignore))
                    if line["altered"]:
                        altered.append((line["altered"], f"{first} in {key}"))
                ids: dict[str, list[int]] = {}
                for found, number in checker.ID_TOKEN.findall(text):
                    ids.setdefault(found.decode(), []).append(int(number))
                line["ids"] = {found: differences(those) for found, those in ids.items()}
                if line["named"] is False:
                    loose.update(number for number in ids.get(tag, ()) if number < expected)
                if moments:
                    at = named.get(key, NEVER) if manifests else snapshot.last_modified.get(key, NEVER)
                    for number in ids.get(tag, ()):
                        if number < expected and at < since[number]:
                            since[number] = at
            yield line
        for name in sorted(snapshot.incomplete_uploads):
            yield {"key": name, "what": "incomplete"}

    digest = _write(os.path.join(where, STORED), lines())
    for key in named if loose else ():
        body = snapshot.objects.get(key, b"")
        loose.difference_update(int(number) for found, number in checker.ID_TOKEN.findall(checker.decode(body) or b"")
                                if found.decode() == tag)
    return Kept(digest, [sum(1 for at in since if at <= moment) for moment in moments],
                len(loose) if manifests else None, None if written is None else sum(count for count, _ in altered),
                altered[0][1] if altered else "")


def write_files(where: str, sent: Mapping[str, tuple[int, str]], objects: Iterable[tuple[str, int, str, bytes]],
                by_key: bool = False) -> str:
    """Write `stored.jsonl.gz` of a run that archived whole files: `sent` is {name: (bytes, SHA-256)}, `objects` holds
    (key, bytes, SHA-256, a manifest's text). Returns its SHA-256. A manifest is kept without its bucket's name."""
    objects = sorted(objects)
    names = {tuple(facts): name for name, facts in sent.items()}
    said = {key: read_manifest(body, "") for key, _size, _digest, body in objects if key.endswith(MANIFEST)}
    named = {facts["names"] for facts in said.values() if "names" in facts}

    def lines() -> Iterator[Any]:
        yield {"format": FORMAT, "of": "files", "files": {name: list(facts) for name, facts in sorted(sent.items())},
               "by_key": by_key, "manifests": bool(said), "objects": len(objects)}
        for key, size, digest, _body in objects:
            line: dict[str, Any] = {"key": key, "what": "data", "bytes": size, "sha256": digest}
            if key in said or key.endswith(".receipt.json"):
                line.update(what="metadata", **said.get(key, {}))
            else:
                line.update(named=key in named if said else None, file=names.get((size, digest)))
                if by_key:
                    line["meant"] = next((name for name in sorted(sent) if key.endswith(name)), None)
            yield line

    return _write(os.path.join(where, STORED), lines())


def ranges(marked: Iterable[tuple[int, int]]) -> list[list[int]]:
    """[first, last, copies] for (sequence, copies) pairs in order: neighbours with as many copies are one range."""
    out: list[list[int]] = []
    for number, copies in marked:
        if out and out[-1][1] == number - 1 and out[-1][2] == copies:
            out[-1][1] = number
        else:
            out.append([number, number, copies])
    return out


def write_lists(where: str, tag: str, result: checker.Result, limit: int = LIST_LIMIT) -> str:
    """Write `missing-repeated.json.gz`; returns what the row's note has to say, "" when neither list was cut."""
    out: dict[str, Any] = {"format": FORMAT, "tag": tag, "expected": result.expected}
    cut = []
    for name, found in (("missing", [one[:2] for one in ranges((n, 0) for n in sorted(result.missing))]),
                        ("repeated", ranges(sorted(result.repeated.items())))):
        ids = len(result.missing) if name == "missing" else len(result.repeated)
        out[name] = {"ids": ids, "ranges": found[:limit], "listed": sum(r[1] - r[0] + 1 for r in found[:limit]),
                     "cut": len(found) > limit}
        if len(found) > limit:
            cut.append(f"the list of {name} ids was cut after {out[name]['listed']} of {ids}")
    out["repeated"]["extra_copies"] = result.duplicates
    _write(os.path.join(where, LISTS), [out])
    return "; ".join(cut)


# ------------------------------------------------------------------- reading


def read(path: str) -> Iterator[dict[str, Any]]:
    """The file's lines: the first one says what it is."""
    with gzip.open(path, "rt", encoding="utf-8") as handle:
        for line in handle:
            yield json.loads(line)


def read_lists(where: str) -> dict[str, Any]:
    return next(read(os.path.join(where, LISTS)))


def recount(path: str) -> dict[str, int | None]:
    """Count a row's records or files again, from its evidence alone."""
    lines = read(path)
    head = next(lines, None) or {}
    if head.get("format") != FORMAT or head.get("of") not in ("ids", "files"):
        raise ValueError(f"not evidence of format {FORMAT}")
    if head["of"] == "files":
        copies: dict[str, int] = {}
        found = damaged = extra = 0
        for line in lines:
            found += 1
            if line["what"] == "data" and line["file"] is not None:
                copies[line["file"]] = copies.get(line["file"], 0) + 1
            elif line["what"] == "data" and head["by_key"] and line["meant"] is None:
                extra += 1
            elif line["what"] == "data":
                damaged += 1
        counts = dict(zip(FILE_COUNTS, (len(head["files"]), len(copies), damaged,
                                        extra + sum(copies.values()) - len(copies))))
    else:
        seen = array.array("I", [0]) * head["expected"]
        loose: dict[int, int] = {}  # copies in objects that no manifest names
        found = torn = orphans = unexpected = altered = 0
        for line in lines:
            found += 1
            orphans += line["what"] in ("orphan", "incomplete")
            if line["what"] == "data":
                altered += line.get("altered") or 0
            if line["what"] == "data" and line["named"] is False:
                for number in numbers(line["ids"].get(head["tag"], ())):
                    if number < head["expected"]:
                        loose[number] = loose.get(number, 0) + 1
            if line["what"] != "data" or (head["named_only"] and not line["named"]):
                continue
            torn += line["torn"]
            for tag, kept in line["ids"].items():
                for number in numbers(kept):
                    if tag == head["tag"] and number < head["expected"]:
                        seen[number] += 1
                    elif tag not in head["ignore"]:
                        unexpected += 1
        present = sum(1 for count in seen if count)
        counts = Counts(head["expected"], present, head["expected"] - present, sum(seen) - present, torn, orphans,
                        unexpected)._asdict()
        counts["altered_lines"] = altered if head.get("compared", altered) else None
        counts["unnamed_only"] = None if not head["manifests"] else sum(
            1 for number, copies in loose.items() if seen[number] == (0 if head["named_only"] else copies))
    if found != head["objects"]:
        raise ValueError(f"it holds {found} objects of {head['objects']}")
    return counts


def why_not(run_dir: str, key: Sequence[str], row: Mapping[str, Any], *, count: bool = True) -> str | None:
    """Why a row has no good evidence, or None: the file is there, has the row's SHA-256 and, with `count`, gives the
    row's counts. A column that the table does not have yet is not compared, but its note must name altered lines."""
    path = os.path.join(folder(run_dir, key), STORED)
    if not row.get("evidence_sha256"):
        return "the row names no evidence"
    if not os.path.isfile(path):
        return f"its evidence ({os.path.relpath(path, run_dir)}) is missing"
    if sha256_of(path) != row["evidence_sha256"]:
        return f"its evidence ({os.path.relpath(path, run_dir)}) has another SHA-256 than the row says"
    if not count:
        return None
    try:
        counted = recount(path)
    except (OSError, EOFError, ValueError, KeyError, TypeError) as problem:
        return f"its evidence cannot be read: {problem}"
    differ = [f"{name} {row[name]}, and the evidence gives {value}" for name, value in counted.items()
              if str(row.get(name, "")) not in ("", str(value))]  # "": a table from before the column
    changed = counted.get("altered_lines")
    if changed and row.get("altered_lines", "") == "" and said_altered(changed) not in row.get("note", ""):
        differ.append(f"nothing of the {changed} altered lines in its evidence")
    return f"the row says {'; '.join(differ)}" if differ else None


def why_large(run_dir: str, key: Sequence[str]) -> str | None:
    """A file larger than the money guard counts; it stays, and somebody has to know."""
    path = os.path.join(folder(run_dir, key), STORED)
    size = os.path.getsize(path) / 2**20 if os.path.isfile(path) else 0.0
    return f"{size:.1f} MiB of evidence, more than the {SIZE_LIMIT_MIB} counted" if size > SIZE_LIMIT_MIB else None


def problems(run_dir: str, rows: Iterable[Mapping[str, Any]], key: Sequence[str], env: Mapping[str, Any]) -> list[str]:
    """Every ok row whose evidence is not good. Nothing for a run from before this file existed, and nothing for a
    published copy of a run, which holds the tables and no `logs/`."""
    if not env.get("stored_records") or not os.path.isdir(os.path.join(run_dir, "logs")):
        return []
    out = []
    for row in rows:
        if row["status"] == "ok":
            named = [str(row[column]) for column in key]
            why = why_not(run_dir, named, row)
            out += [f"{'/'.join(named)}: {why}"] if why else []
    return out
