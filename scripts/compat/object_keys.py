#!/usr/bin/env python3
"""The golden object keys, computed without the engine's code (#743).

crates/vtop-core/tests/fixtures/object-keys/keys.json holds batches and the
keys each must get. The keys are what this program makes of the batch: it
writes the rules of crates/vtop-core/src/partitioning.rs and batch.rs a second
time, so the Rust test does not compare the engine with its own output. That
the second writing is right is shown by the manifests of released binaries: it
must give the keys they recorded.

To add a case, add the batch to keys.json without ``keys`` and run --write.

Usage: object_keys.py            check keys.json and the released manifests
       object_keys.py --write    compute the ``keys`` of every case again
"""

from __future__ import annotations

import hashlib
import json
import pathlib
import re
import sys

ROOT = pathlib.Path(__file__).resolve().parents[2]
FIXTURES = pathlib.Path("crates/vtop-core/tests/fixtures")
KEYS = FIXTURES / "object-keys/keys.json"
# What scripts/compat/manifest-scenario.sh configures for them.
RELEASED = {"engine": "compat-manifest", "bucket": "telemetry-data", "prefix": ""}
SUFFIX = {"gzip": ".gz", "zstd": ".zst", "none": ""}


def hash16(text: str) -> str:
    return hashlib.sha256(text.encode()).hexdigest()[:16]


def token(text: str) -> str:
    """A part of an object's name."""
    return re.sub(r"[^A-Za-z0-9_-]", "_", text)


def short(text: str, keep: int) -> str:
    """A part too long for the name: its end, and a hash of all of it."""
    return f"{token(text)[-keep:]}-{hash16(text)}"


def value(text: str) -> str:
    """A template placeholder's value."""
    text = re.sub(r"[^A-Za-z0-9._=-]", "_", text)
    while ".." in text:
        text = text.replace("..", "_")
    return text or "_"


def component(text: str) -> str:
    """A path component, within a file system's 255 bytes."""
    return text if len(text) <= 255 else f"{text[:200]}-{hash16(text)}"


def object_name(case: dict) -> str:
    marker = case["marker"]
    engine, source = case["engine"], case["source_name"]
    if marker["source_type"] == "kafka":
        # Any engine reads the same records, so the name says no engine.
        where = f"p{marker['partition']}-{marker['start_offset']}-{marker['end_offset']}"
        name = "vtop-{source}-{where}-{digest}"
    else:
        where = f"b{marker['start_byte']}-{marker['end_byte']}"
        if marker.get("inode") is not None:
            where += f"-i{marker['inode']}"
        name = "vtop-{engine}-{source}-{where}-{digest}"
    for engine_part, source_part in (
        (token(engine), token(source)),
        (token(engine), short(source, 48)),
        (short(engine, 24), short(source, 24)),
    ):
        made = name.format(engine=engine_part, source=source_part, where=where, digest=case["object_sha256"][:32])
        if len(made) <= 200:
            break
    return made


def keys(case: dict) -> dict[str, str]:
    time = case["partition_time"]
    values = {
        "tenant": value(case["tenant"]), "source": value(case["source_name"]), "format": case["format"],
        "yyyy": time[:4], "mm": time[5:7], "dd": time[8:10], "hh": time[11:13],
    }
    path = re.sub(r"\{(\w+)\}", lambda name: values[name.group(1)], case["path_template"])
    path = "/".join(component(part) for part in path.split("/") if part)
    prefix = "/".join(part for part in case["prefix"].split("/") if part)
    base = "s3://" + "/".join(part for part in (case["bucket"], prefix, path) if part)
    return {
        "resolved_prefix": path,
        "object": f"{base}/{object_name(case)}.{case['format']}{SUFFIX[case['compression']]}",
        "manifest": f"{base}/{case['batch_id']}.manifest.json",
        "receipt": f"{base}/{case['batch_id']}.receipt.json",
    }


def released_problems(root: pathlib.Path) -> list[str]:
    """Released manifests whose recorded keys are not the ones computed here."""
    # v0.9.0 is the first release that names an object by its range and bytes.
    files = sorted((root / FIXTURES / "manifests").glob("v*/*.manifest.json"))
    if not files:
        return ["no released manifest to check the rules against"]
    problems = []
    for file in files:
        manifest = json.loads(file.read_text(encoding="utf-8"))
        batch = manifest["batch_id"]
        year, month, day, hour = re.match(r"vtop-(\d{4})(\d\d)(\d\d)T(\d\d)", batch).groups()
        made = keys({
            **RELEASED,
            "tenant": manifest["tenant"], "source_name": manifest["source_name"], "format": manifest["format"],
            "compression": manifest["compression"], "partition_time": f"{year}-{month}-{day}T{hour}",
            "path_template": manifest["partitioning"]["path_template"], "marker": manifest["source_progress"],
            "object_sha256": manifest["object"]["checksum"], "batch_id": batch,
        })
        recorded = (manifest["partitioning"]["resolved_prefix"], manifest["object"]["uri"], manifest["manifest"]["uri"])
        if (made["resolved_prefix"], made["object"], made["manifest"]) != recorded:
            problems.append(f"{file.relative_to(root)}: the release recorded {recorded}, the rules give {made}")
    return problems


def main(argv: list[str], root: pathlib.Path = ROOT) -> int:
    cases = json.loads((root / KEYS).read_text(encoding="utf-8"))
    problems = released_problems(root)
    if "--write" in argv and not problems:
        for case in cases:
            case["keys"] = keys(case)
        body = ",\n".join(json.dumps(case, indent=2) for case in cases)
        (root / KEYS).write_text(f"[\n{body}\n]\n", encoding="utf-8")
    problems += [f"{KEYS}: {case['what']}: the rules give {keys(case)}" for case in cases if case.get("keys") != keys(case)]
    for problem in problems:
        print(f"error: {problem}", file=sys.stderr)
    if not problems:
        print(f"ok: the keys of {len(cases)} cases, and those the released manifests recorded")
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
