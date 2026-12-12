"""The `verify-fault` cell's accounting (#746, #744 use case (e)).

The tap flips one bit in the body of a read-back (a GET of an object) for one object in `one_in`, chosen by a
seeded hash of the object's path (`compare_common.tap.fault_selected`), so every tool's corrupted set is decided by
the same rule. Nothing in the bucket is corrupted: only the tool's view of it is. Four numbers per run:

- `corrupted_objects`: the data objects the rule selects, whether or not a tool ever reads them;
- `corrupted_read_back`: of those, the ones the tool read back, so the tap flipped a bit in what it saw;
- `corrupted_noticed`: of those, the ones the tool reacted to before its source offset passed them: it wrote the
  object (or its records) again after the corrupt read;
- `corrupted_committed_past`: selected objects whose records the group committed past with no reaction. A tool that
  never reads an object back cannot notice it, and every selected object it committed counts here: that is the
  measured result, not a ranking (a design difference, #746).

The cell is not applicable to a tool the tap saw issue no object GET (`not_applicable`): with nothing read back there
was nothing to corrupt, so the run is a `refused` row with the reason, never a "committed past" score. In the
v0.11.1 AWS round the tap saw no GET from VTOP `strong` (its SHA-256 check uses the store's own checksum over HEAD,
docs/configure/reference.md "checksum"), and the page scored it behind for objects it was never shown corrupt
(docs/benchmarks/aws-v0.11.1.md).

VTOP's `verify-readback` profile (`checksum.algorithm: blake3`) is designed to read every object back with a GET
streamed through BLAKE3 (crates/vtop-upload/src/s3_native.rs `verify_object`), so the tap's flip reaches its
verification. The engine is designed to fail that batch (`batch failed`, "object verification failed: stored content
BLAKE3 mismatch", or "failed the checksum the store sent" when the SDK's own response check fires first), hand the
range back, and write the replay under a fresh attempt key once its probe of the derived key reads the flipped bytes
again (`object_key_fallback`, `fallback_differs`); the derived key is never written over. Both keys then hold the
records, so `duplicates` is above 0 in this cell by design, and the replay counts as noticed (`run.py`'s `replayed`).
`readback_evidence` reads those lines from the tool's log and `exercised` says whether a VTOP row shows the whole
chain: a GET, a corrupted read-back, a read-back failure logged, a replay under its attempt key, a pass logged, and,
key by key, every flipped data object refused (a failed verification on its range for each, and no flipped attempt
key's batch passed or committed).
"""
from __future__ import annotations

import json
import re
from collections import Counter
from collections.abc import Iterable, Mapping
from typing import NamedTuple

from compare_common import tap


class Outcome(NamedTuple):
    corrupted_objects: int
    corrupted_read_back: int
    corrupted_noticed: int
    corrupted_committed_past: int

    def columns(self) -> dict[str, int]:
        return self._asdict()


def selected_keys(keys: Iterable[str], bucket: str, seed: int, one_in: int) -> set[str]:
    """The bucket keys the tap's rule selects. The tap hashes the request path, `/<bucket>/<key>`."""
    return {key for key in keys if tap.fault_selected(seed, f"/{bucket}/{key}", one_in)}


def flipped_keys(tap_corrupted: Iterable[str], bucket: str) -> set[str]:
    """The bucket keys of the paths the tap actually flipped (`Tap.corrupted`)."""
    prefix = f"/{bucket}/"
    return {path[len(prefix):] for path in tap_corrupted if path.startswith(prefix)}


def put_after_flip(trace: Iterable[dict[str, str]], bucket: str) -> set[str]:
    """Bucket keys that a PUT or DELETE followed, in the tap's trace, after the flipped read of the same key."""
    prefix = f"/{bucket}/"
    flipped_at: dict[str, float] = {}
    out: set[str] = set()
    for row in sorted(trace, key=lambda r: float(r.get("t_start") or 0)):
        path = row.get("path", "")
        if not path.startswith(prefix):
            continue
        key, at = path[len(prefix):], float(row.get("t_start") or 0)
        if row.get("flipped") == "1":
            flipped_at.setdefault(key, at)
        elif row.get("method") in ("PUT", "DELETE") and key in flipped_at and at > flipped_at[key]:
            out.add(key)
    return out


def classify(selected: set[str], flipped: set[str], reacted: set[str], committed: set[str]) -> Outcome:
    """The four counts. `reacted` are keys the tool wrote or deleted again, or whose records another object holds,
    after the flipped read; `committed` are keys whose every record the group committed past."""
    read_back = selected & flipped
    noticed = read_back & reacted
    past = (selected & committed) - noticed
    return Outcome(len(selected), len(read_back), len(noticed), len(past))


def not_applicable(system: str, profile: str, gets: int, trace: Iterable[dict[str, str]]) -> str | None:
    """Why the cell does not apply to this tool, or None when it does. `gets` is the tap's count of object GETs it
    answered under 300 (`Tap.state()["gets"]`); `trace` is the tap's trace, read for the HEAD and PUT counts the
    reason names."""
    if gets > 0:
        return None
    methods = Counter(row.get("method", "") for row in trace)
    return (f"verify-fault does not apply to {system} {profile}: the tap answered 0 object GETs from it with a "
            f"success status ({methods['HEAD']} HEAD, {methods['PUT']} PUT in the trace), so there was nothing to "
            "corrupt and no \"committed past\" figure is scored")


# What VTOP logs when a read-back fails (crates/vtop-upload/src/s3_native.rs): its own BLAKE3 over the stored body
# does not match, or the SDK's check of the checksum the store sent with the body fails first.
READBACK_FAILURES = ("BLAKE3 mismatch", "failed the checksum the store sent")
READBACK_PASSED = "BLAKE3 verified"
# The VTOP profile whose fault rows carry this evidence (tools.json); assert_readback checks its rows.
READBACK_PROFILE = "verify-readback"
EVIDENCE_KEYS = ("gets", "readback_failures", "object_readback_failures", "readback_verified", "key_fallbacks",
                 "failed_then_committed", "flipped_data_keys", "ranges_short", "flipped_attempts_accepted")

_ANSI = re.compile(r"\x1b\[[0-9;]*m")
_BATCH_ID = re.compile(r'\bbatch_id=("?)([^"\s]+)\1')
# In the text log the message follows the target ("vtop_cli::engine: batch failed batch_id=..."): anchoring on ": "
# keeps "recovery: VERIFIED batch failed storage re-check" from reading as a failed batch.
_TEXT_MESSAGE = re.compile(r"(?:^|: )(batch failed|verification_passed|(?:recovered: )?source_committed)(?=[\s(]|$)")
# A Kafka range token at the end of a batch id or an object key's stem: `...-p0-0-3949-ac07c608` (an attempt key,
# which is its batch id) or `...-p0-0-3949-<digest>` (the derived key).
_RANGE = re.compile(r"-(p\d+-\d+-\d+)-[0-9a-f]+$")


def key_stem(key: str) -> str:
    """An object key's last segment without its extensions: an attempt key's stem is its batch id."""
    return key.rsplit("/", 1)[-1].split(".", 1)[0]


def range_of(name: str) -> str:
    """The source range a batch id or object key names (`p0-0-3949`), or its stem when it names none."""
    stem = key_stem(name)
    found = _RANGE.search(stem)
    return found.group(1) if found else stem


def _event(line: str) -> tuple[str, str, str] | None:
    """(message, batch_id, the line's text) of one log line, from the engine's text or JSON log format."""
    line = _ANSI.sub("", line).strip()
    if line.startswith("{"):
        try:
            record = json.loads(line)
        except ValueError:
            return None
        fields = record.get("fields", record) if isinstance(record, dict) else {}
        if not isinstance(fields, dict):
            return None
        message = str(fields.get("message", ""))
        return message, str(fields.get("batch_id", "")), " ".join(str(v) for v in fields.values())
    found = _TEXT_MESSAGE.search(line)
    batch = _BATCH_ID.search(line)
    if found:
        return found.group(1), batch.group(2) if batch else "", line
    return "", batch.group(2) if batch else "", line


def readback_evidence(log_text: str, flipped_data_keys: Iterable[str] = ()) -> dict:
    """What VTOP's log says its read-back verification did in one run, judged key by key against the data objects
    the tap flipped (`flipped_data_keys`, bucket keys, manifests left out).

    - `readback_failures`: `batch failed` lines whose error names a read-back failure (READBACK_FAILURES), of the
      object or of the manifest; `object_readback_failures`: those of the object;
    - `readback_verified`: `verification_passed` lines whose check is a BLAKE3 read-back;
    - `key_fallbacks`: `object_key_fallback` lines with `fallback_differs`: a replay found the derived key's bytes
      differ (they were flipped again on the probe's read) and wrote under its attempt key instead;
    - `failed_then_committed`: batches that failed on a read-back and were later logged `source_committed` (must be
      0: a batch id names one attempt, and a failed attempt is never committed), ids in `failed_then_committed_ids`;
    - `flipped_data_keys`: how many data objects the tap flipped. Every GET of a selected key is flipped, so each
      costs exactly one failed first verification (a replay's probe of it is a key fallback, not a failed batch);
    - `ranges_short`: source ranges with more flipped data keys than object read-back failures, so at least one
      flipped object there passed its verification (ranges in `ranges_short_ids`);
    - `flipped_attempts_accepted`: flipped attempt keys (an attempt key's stem is its batch id) whose batch was then
      logged `verification_passed` or `source_committed` (ids in `flipped_attempts_accepted_ids`).

    The last two tie "noticed" to the verification step: a replay's copy of the records alone does not show that the
    flipped object itself was refused (review of #1043)."""
    failures = verified = fallbacks = 0
    failed: list[str] = []
    object_failures: Counter[str] = Counter()
    accepted: set[str] = set()
    committed: set[str] = set()
    for line in log_text.splitlines():
        event = _event(line)
        if event is None:
            continue
        message, batch_id, text = event
        if message == "batch failed" and any(why in text for why in READBACK_FAILURES):
            failures += 1
            if batch_id:
                failed.append(batch_id)
            if "object verification failed" in text:
                object_failures[range_of(batch_id)] += 1
        elif message.startswith("verification_passed"):
            if READBACK_PASSED in text:
                verified += 1
            if batch_id:
                accepted.add(batch_id)
        elif "source_committed" in message:
            if batch_id:
                committed.add(batch_id)
                accepted.add(batch_id)
        elif "object_key_fallback" in text and "fallback_differs" in text:
            fallbacks += 1
    flipped = sorted(set(flipped_data_keys))
    flipped_by_range = Counter(range_of(key) for key in flipped)
    short = sorted(r for r, n in flipped_by_range.items() if n > object_failures[r])
    taken = sorted(key_stem(key) for key in flipped if key_stem(key) in accepted)
    both = sorted(set(failed) & committed)
    return {"readback_failures": failures, "object_readback_failures": sum(object_failures.values()),
            "readback_verified": verified, "key_fallbacks": fallbacks,
            "failed_then_committed": len(both), "failed_then_committed_ids": both,
            "flipped_data_keys": len(flipped), "ranges_short": len(short), "ranges_short_ids": short,
            "flipped_attempts_accepted": len(taken), "flipped_attempts_accepted_ids": taken}


def _count(value: object) -> int:
    return int(float(str(value))) if str(value if value is not None else "").strip() else 0


def exercised(row: Mapping[str, object], evidence: Mapping[str, object]) -> str | None:
    """None when a VTOP `verify-fault` row shows the read-back chain end to end, else what is missing. `row` holds
    the fault columns; `evidence` is `readback_evidence`'s dict, with the tap's `gets` when known."""
    def ids(name: str) -> str:
        found = ", ".join(str(item) for item in list(evidence.get(f"{name}_ids") or [])[:3])
        return f" ({found})" if found else ""

    missing = []
    read_back = _count(row.get("corrupted_read_back"))
    if "gets" in evidence and _count(evidence["gets"]) == 0:
        missing.append("the tap answered no object GET")
    if read_back < 1:
        missing.append("no selected object was read back corrupted")
    if _count(row.get("corrupted_noticed")) < 1:
        missing.append("no corrupted read-back was noticed")
    if _count(row.get("corrupted_committed_past")) != 0:
        missing.append(f"{_count(row.get('corrupted_committed_past'))} corrupted objects committed past")
    if _count(evidence.get("readback_failures")) < 1:
        missing.append("no `batch failed` line names a read-back failure")
    if _count(evidence.get("readback_verified")) < 1:
        missing.append("no `verification_passed` line names a BLAKE3 read-back")
    if _count(evidence.get("key_fallbacks")) < 1:
        missing.append("no replay wrote under its attempt key (`object_key_fallback`, `fallback_differs`)")
    if _count(evidence.get("flipped_data_keys")) < read_back:
        missing.append(f"the evidence names {_count(evidence.get('flipped_data_keys'))} flipped data objects, the "
                       f"row {read_back} read back corrupted")
    if _count(evidence.get("object_readback_failures")) < read_back:
        missing.append(f"{_count(evidence.get('object_readback_failures'))} object read-back failures for "
                       f"{read_back} corrupted read-backs")
    if _count(evidence.get("ranges_short")) != 0:
        missing.append(f"{_count(evidence['ranges_short'])} ranges have more flipped objects than failed "
                       f"verifications" + ids("ranges_short"))
    if _count(evidence.get("flipped_attempts_accepted")) != 0:
        missing.append(f"{_count(evidence['flipped_attempts_accepted'])} flipped attempt keys were logged "
                       "verification_passed or source_committed" + ids("flipped_attempts_accepted"))
    if _count(evidence.get("failed_then_committed")) != 0:
        missing.append(f"{_count(evidence['failed_then_committed'])} batches failed verification and were later "
                       "logged source_committed" + ids("failed_then_committed"))
    return "; ".join(missing) or None


def evidence_note(evidence: Mapping[str, object]) -> str:
    """The evidence as the row's note carries it, `key=value` pairs that `parse_evidence_note` reads back."""
    return "read-back evidence: " + " ".join(f"{key}={_count(evidence.get(key))}" for key in EVIDENCE_KEYS
                                             if key in evidence)


def parse_evidence_note(note: str) -> dict[str, int]:
    """The `key=value` pairs `evidence_note` wrote into a row's note; empty when the note has none."""
    found = re.search(r"read-back evidence:((?: \w+=\d+)+)", note or "")
    if not found:
        return {}
    return {key: int(value) for key, value in re.findall(r"(\w+)=(\d+)", found.group(1))}
