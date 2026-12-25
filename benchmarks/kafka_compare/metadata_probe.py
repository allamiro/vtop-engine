#!/usr/bin/env python3
"""Who leads the partition, as each Kafka broker says it (#597): the Kafka side's
"time to new leader" observer.

    python3 metadata_probe.py --brokers kafka-1:9092,kafka-2:9092,kafka-3:9092 \
        --topic bench --out /out/metadata.jsonl --stop-file /out/stop

One thread per broker sends a Metadata request (v7, the first whose answer
carries the partition's leader epoch) every `--interval`
seconds and writes a JSON line whenever that broker's answer CHANGES: reachable
or not, the partition's leader and its epoch, its ISR. Standard library only, so it runs in a
stock python image on the cluster's network, where the brokers' advertised
names resolve and its clock is the Docker VM's, the clock the producer stamps
its acknowledgements with.

With `--quorum-out FILE` a second thread per broker asks for the metadata quorum's leader (DescribeQuorum v0, what
`kafka-metadata-quorum.sh describe --status` asks) every `--quorum-interval` seconds and writes its changes there: the
active controller and its epoch. Metadata answers cannot say it, since a KRaft broker names any live broker there.

It feeds no client: the producer finds leaders through its own metadata
refreshes. It only says when the cluster began to name the new leader.
"""
from __future__ import annotations

import argparse
import json
import os
import socket
import struct
import threading
import time

API_METADATA = 3
VERSION = 7
API_DESCRIBE_QUORUM = 55
QUORUM_TOPIC = b"__cluster_metadata"


class ProtocolError(Exception):
    pass


def encode_request(correlation_id: int, topic: str, client_id: str = "kc-metadata-probe") -> bytes:
    """A size-prefixed Metadata v7 request for one topic, auto-creation off."""
    client = client_id.encode()
    name = topic.encode()
    body = (struct.pack(">hhi", API_METADATA, VERSION, correlation_id) + struct.pack(">h", len(client)) + client
            + struct.pack(">i", 1) + struct.pack(">h", len(name)) + name + struct.pack(">b", 0))
    return struct.pack(">i", len(body)) + body


class _Reader:
    def __init__(self, data: bytes) -> None:
        self.data = data
        self.pos = 0

    def take(self, fmt: str):
        size = struct.calcsize(fmt)
        if self.pos + size > len(self.data):
            raise ProtocolError(f"response truncated at byte {self.pos} reading {fmt}")
        value = struct.unpack_from(fmt, self.data, self.pos)
        self.pos += size
        return value[0] if len(value) == 1 else value

    def string(self, nullable: bool = False) -> str | None:
        length = self.take(">h")
        if length < 0:
            if nullable:
                return None
            raise ProtocolError(f"null string at byte {self.pos}")
        if self.pos + length > len(self.data):
            raise ProtocolError(f"string of {length} bytes runs past the response")
        text = self.data[self.pos:self.pos + length].decode()
        self.pos += length
        return text

    def skip(self, size: int) -> None:
        if size < 0 or self.pos + size > len(self.data):
            raise ProtocolError(f"{size} bytes at byte {self.pos} run past the response")
        self.pos += size

    def uvarint(self) -> int:
        value = shift = 0
        while True:
            byte = self.take(">B")
            value |= (byte & 0x7F) << shift
            if byte < 0x80:
                return value
            shift += 7

    def tags(self) -> None:
        for _ in range(self.uvarint()):
            self.uvarint()
            self.skip(self.uvarint())

    def int32s(self) -> list[int]:
        count = self.take(">i")
        if count < 0:
            return []
        return [self.take(">i") for _ in range(count)]


def decode_response(payload: bytes, topic: str, partition: int = 0) -> dict:
    """The fields of a Metadata v7 response (without its size prefix) the probe records.

    Returns {"correlation_id", "brokers": {id: "host:port"}, "controller", "leader",
    "leader_epoch", "isr", "replicas", "error"}; a topic or partition error is reported, not raised, since a
    broker that answers "leader not available" is itself an observation.
    """
    reader = _Reader(payload)
    correlation_id = reader.take(">i")
    reader.take(">i")  # throttle_time_ms
    brokers = {}
    for _ in range(reader.take(">i")):
        node_id = reader.take(">i")
        host = reader.string()
        port = reader.take(">i")
        reader.string(nullable=True)  # rack
        brokers[node_id] = f"{host}:{port}"
    reader.string(nullable=True)  # cluster_id
    controller = reader.take(">i")
    out = {"correlation_id": correlation_id, "brokers": brokers, "controller": controller, "leader": None,
           "leader_epoch": None, "isr": None, "replicas": None, "error": None}
    found = False
    for _ in range(reader.take(">i")):
        topic_error = reader.take(">h")
        name = reader.string()
        reader.take(">b")  # is_internal
        for _ in range(reader.take(">i")):
            part_error = reader.take(">h")
            index = reader.take(">i")
            leader = reader.take(">i")
            leader_epoch = reader.take(">i")
            replicas = reader.int32s()
            isr = reader.int32s()
            reader.int32s()  # offline_replicas
            if name == topic and index == partition:
                found = True
                out.update(leader=leader, leader_epoch=leader_epoch, isr=sorted(isr), replicas=sorted(replicas))
                if part_error:
                    out["error"] = f"partition error {part_error}"
        if name == topic and topic_error:
            out["error"] = f"topic error {topic_error}"
    if not found and out["error"] is None:
        out["error"] = "partition not in response"
    return out


def encode_quorum_request(correlation_id: int, client_id: str = "kc-metadata-probe") -> bytes:
    """A size-prefixed DescribeQuorum v0 request for the metadata partition (request header v2, flexible)."""
    client = client_id.encode()
    header = struct.pack(">hhih", API_DESCRIBE_QUORUM, 0, correlation_id, len(client)) + client + b"\0"
    body = (bytes([2, len(QUORUM_TOPIC) + 1]) + QUORUM_TOPIC  # one topic: its compact name
            + b"\x02" + struct.pack(">i", 0) + b"\0"  # one partition: index 0, no tagged fields
            + b"\0\0")  # the topic's and the request's tagged fields
    return struct.pack(">i", len(header) + len(body)) + header + body


def decode_quorum_response(payload: bytes) -> dict:
    """{"correlation_id", "leader", "leader_epoch", "error"} of a DescribeQuorum v0 response (response header v1)."""
    reader = _Reader(payload)
    out = {"correlation_id": reader.take(">i"), "leader": None, "leader_epoch": None, "error": None}
    reader.tags()
    code = reader.take(">h")
    if code:
        out["error"] = f"error {code}"
        return out
    if reader.uvarint() != 2:
        raise ProtocolError("the answer does not hold exactly one topic")
    reader.skip(reader.uvarint() - 1)  # its name
    if reader.uvarint() != 2:
        raise ProtocolError("the answer does not hold exactly one partition")
    reader.take(">i")
    code = reader.take(">h")
    leader, epoch = reader.take(">i"), reader.take(">i")
    if code or leader < 0:
        out["error"] = f"partition error {code}" if code else "no leader"
    else:
        out.update(leader=leader, leader_epoch=epoch)
    return out


def _recv_exact(sock: socket.socket, size: int) -> bytes:
    chunks = []
    while size:
        chunk = sock.recv(size)
        if not chunk:
            raise ConnectionError("broker closed the connection")
        chunks.append(chunk)
        size -= len(chunk)
    return b"".join(chunks)


def _ask_partition(topic: str):
    """(request encoder, answer decoder) for the partition's leader."""

    def decode(payload: bytes) -> tuple[int, dict]:
        answer = decode_response(payload, topic)
        return answer["correlation_id"], {key: answer[key] for key in ("leader", "leader_epoch", "isr", "error")}

    return (lambda correlation: encode_request(correlation, topic)), decode


def _ask_quorum():
    """The same for the metadata quorum's leader."""

    def decode(payload: bytes) -> tuple[int, dict]:
        answer = decode_quorum_response(payload)
        return answer["correlation_id"], {key: answer[key] for key in ("leader", "leader_epoch", "error")}

    return encode_quorum_request, decode


def _poll(address: str, ask, out_path: str, stop_file: str, interval: float, timeout: float,
          lock: threading.Lock) -> None:
    encode, decode = ask
    host, _, port = address.rpartition(":")
    sock = None
    correlation = 0
    last = None
    while not os.path.exists(stop_file):
        started = time.time()
        observed: dict
        try:
            if sock is None:
                sock = socket.create_connection((host, int(port)), timeout=timeout)
                sock.settimeout(timeout)
            correlation += 1
            sock.sendall(encode(correlation))
            size = struct.unpack(">i", _recv_exact(sock, 4))[0]
            echoed, answer = decode(_recv_exact(sock, size))
            if echoed != correlation:
                raise ProtocolError(f"correlation {echoed} for request {correlation}")
            observed = {"ok": True, **answer}
        except (OSError, ProtocolError, ConnectionError) as exc:
            if sock is not None:
                sock.close()
                sock = None
            observed = {"ok": False, "leader": None, "leader_epoch": None, "error": type(exc).__name__}
        if observed != last:
            # Stamped under the lock, so the file is in time order across the
            # per-broker threads (a stamp taken before waiting for the lock
            # could land after a later one).
            with lock, open(out_path, "a") as handle:
                line = {"t_us": int(time.time() * 1e6), "broker": address, **observed}
                handle.write(json.dumps(line, sort_keys=True) + "\n")
            last = observed
        time.sleep(max(0.0, interval - (time.time() - started)))


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--brokers", required=True)
    parser.add_argument("--topic", required=True)
    parser.add_argument("--out", required=True)
    parser.add_argument("--stop-file", required=True)
    parser.add_argument("--interval", type=float, default=0.1)
    parser.add_argument("--timeout", type=float, default=0.5)
    parser.add_argument("--quorum-out")
    parser.add_argument("--quorum-interval", type=float, default=0.5)
    args = parser.parse_args()
    asks = [(_ask_partition(args.topic), args.out, args.interval)]
    if args.quorum_out:
        asks.append((_ask_quorum(), args.quorum_out, args.quorum_interval))
    lock = threading.Lock()
    threads = [threading.Thread(target=_poll, args=(broker, ask, out, args.stop_file, interval, args.timeout, lock),
                                daemon=True)
               for ask, out, interval in asks for broker in args.brokers.split(",")]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
