"""What each system leaves behind about a leader change (#597 metric 7), read back after the repetition.

Three questions, asked of both:

- `transition_record`: is there a durable, replicated record naming the new leader? Kafka: the
  PARTITION_CHANGE_RECORD in the KRaft metadata log. VTOP: the range's leadership-transition record.
- `boundary`: at which offset did the new leader's epoch start? Kafka: the new leader's
  `leader-epoch-checkpoint`. VTOP: the promotion's `boundary_offset`.
- `quorum_answers`: which replicas proved that boundary, and with what offset each? VTOP: the promotion's quorum.
  Kafka keeps none, by design: any member of the ISR may lead, and the controller asks no replica for its offset.
  That is written as `not-kept`, never as a failure to find it.

`absent` is "looked, and it is not there"; `unread` is "could not look". Neither changes a repetition's status.
The excerpts are in `logs/<repetition>/transition/`, each flag carrying the first 12 hex digits of its file's sha256.
"""
from __future__ import annotations

import hashlib
import json
import os
import re
from typing import Any

ITEMS = ("transition_record", "boundary", "quorum_answers")
STATES = ("present", "absent", "unread", "not-kept")
NO_TRANSITION = "no-transition"
LABELS = {"transition_record": "replicated record of the change", "boundary": "offset the new epoch starts at",
          "quorum_answers": "replicas that proved that offset"}
FILES = {"transition_record": "record.txt", "boundary": "boundary.txt", "quorum_answers": "quorum.txt"}
_FLAG = re.compile(r"^([a-z_]+)=(present:[0-9a-f]{12}|absent|unread|not-kept)$")

KAFKA_METADATA_LOG = "/var/lib/kafka/data/__cluster_metadata-0/00000000000000000000.log"


def kafka_checkpoint_path(topic: str) -> str:
    return f"/var/lib/kafka/data/{topic}-0/leader-epoch-checkpoint"


_PAYLOAD = re.compile(r"CreateTime: (\d+).*?payload: (\{.*\})\s*$")


def kafka_change_record(dump: str, topic: str, new_leader: int, after_ms: float) -> str | None:
    """The `kafka-dump-log.sh --cluster-metadata-decoder` line that made `new_leader` lead partition 0 at or after
    `after_ms`, or None."""
    topic_id = None
    for line in dump.splitlines():
        match = _PAYLOAD.search(line)
        if not match:
            continue
        try:
            record = json.loads(match.group(2))
        except json.JSONDecodeError:
            continue
        data = record.get("data") or {}
        if record.get("type") == "TOPIC_RECORD" and data.get("name") == topic:
            topic_id = data.get("topicId")
        elif (record.get("type") == "PARTITION_CHANGE_RECORD" and topic_id is not None
              and data.get("topicId") == topic_id and data.get("partitionId") == 0
              and data.get("leader") == new_leader and int(match.group(1)) >= after_ms):
            return line.strip()
    return None


def kafka_boundary(checkpoint: str, old_epoch: int) -> str | None:
    """The first `<epoch> <start offset>` entry past `old_epoch` in a leader-epoch-checkpoint, or None."""
    for line in checkpoint.splitlines()[2:]:  # version, entry count, then the entries
        parts = line.split()
        if len(parts) == 2 and all(part.isdigit() for part in parts) and int(parts[0]) > old_epoch:
            return line.strip()
    return None


def kafka_items(dump: str | None, checkpoint: str | None, topic: str, new_leader: int, old_epoch: int | None,
                after_ms: float) -> dict[str, str | None]:
    """{item: excerpt, "" for absent, None for unread}; `quorum_answers` is left out (Kafka keeps none)."""
    return {
        "transition_record": None if dump is None else kafka_change_record(dump, topic, new_leader, after_ms) or "",
        "boundary": None if checkpoint is None or old_epoch is None else kafka_boundary(checkpoint, old_epoch) or "",
    }


def vtop_items(answer: dict[str, Any] | None, new_holder: str, old_epoch: int) -> dict[str, str | None]:
    """The same from `vtopctl --json meta transitions`: the newest record past `old_epoch` that gave the range to
    `new_holder`, preferring one whose promotion was established."""
    if answer is None:
        return dict.fromkeys(ITEMS)
    links = [link for link in answer.get("transitions") or []
             if link.get("holder_to") == new_holder and int(link.get("epoch_to") or 0) > old_epoch]
    if not links:
        return dict.fromkeys(ITEMS, "")
    established = [link for link in links if (link.get("outcome") or {}).get("kind") == "established"]
    link = (established or links)[-1]
    outcome = link.get("outcome") or {}
    out = {"transition_record": json.dumps(link, sort_keys=True), "boundary": "", "quorum_answers": ""}
    if established:
        if outcome.get("boundary_offset") is not None:
            out["boundary"] = f"epoch {link['epoch_to']} starts at offset {outcome['boundary_offset']}"
        counted = [a for a in outcome.get("quorum") or [] if a.get("counted", True)]
        if counted and len(counted) >= int(outcome.get("required") or 1):
            out["quorum_answers"] = json.dumps({"required": outcome.get("required"), "quorum": outcome["quorum"]},
                                               sort_keys=True)
    return out


def write(items: dict[str, str | None], directory: str) -> str:
    """Save each excerpt and return the `evidence_flags` cell."""
    flags = []
    for item in ITEMS:
        if item not in items:
            flags.append(f"{item}=not-kept")
            continue
        text = items[item]
        if text is None or text == "":
            flags.append(f"{item}={'unread' if text is None else 'absent'}")
            continue
        os.makedirs(directory, exist_ok=True)
        data = (text + "\n").encode()
        with open(os.path.join(directory, FILES[item]), "wb") as handle:
            handle.write(data)
        flags.append(f"{item}=present:{hashlib.sha256(data).hexdigest()[:12]}")
    return "; ".join(flags)


def parse(cell: str) -> dict[str, str]:
    """{item: state} of an `evidence_flags` cell; ValueError when it is not one. Empty for a cell without evidence
    and for a repetition whose leader did not change."""
    if cell in ("", NO_TRANSITION):
        return {}
    out = {}
    for part in cell.split("; "):
        match = _FLAG.match(part)
        if not match or match.group(1) not in ITEMS or match.group(1) in out:
            raise ValueError(f"evidence flag {part!r}")
        out[match.group(1)] = match.group(2).split(":")[0]
    if set(out) != set(ITEMS):
        raise ValueError(f"evidence flags name {sorted(out)}, not {sorted(ITEMS)}")
    return out
