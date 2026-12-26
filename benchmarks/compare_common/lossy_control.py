"""The lossy control: an archiver built to lose records, so that a cell that looks for a loss is shown one.

    python -m compare_common.lossy_control --kafka kafka:9092 --topic bench --partitions 3 --group lossy-control \\
        --store minio:9000 --bucket bench

It copies a topic to a bucket, one gzip object of up to `--batch-records` lines at a time, and it is wrong on purpose
in the order of its two steps: it COMMITS the offset of what it read and only then uploads it, once, as an application
with auto-commit does. What it was holding when the store went away is gone, and the consumer group shows no lag. With
nothing in its way it archives every record, so it passes a smoke; only a fault shows what it is.

It is not a product and is in no chart (`archive_compare/tools.json`, `controls`). A cell whose control loses nothing
cannot see a loss, and its other rows say nothing.

Standard library only, since it runs in the harness image: three requests of the Kafka protocol (FindCoordinator,
Fetch, OffsetCommit; one broker, which is the leader and the coordinator) and a signed S3 PUT.
"""
from __future__ import annotations

import argparse
import datetime as dt
import gzip
import hashlib
import hmac
import http.client
import os
import socket
import struct
import sys
import time
import urllib.parse
from typing import Any

FETCH, OFFSET_COMMIT, FIND_COORDINATOR = (1, 4), (8, 2), (10, 0)  # (key, version); Kafka 4 still answers these
BATCH_HEAD = struct.Struct(">qiibIhiqqqhii")  # a v2 record batch up to its records


class ProtocolError(Exception):
    pass


# ------------------------------------------------------------ the Kafka wire


def _string(text: str) -> bytes:
    data = text.encode()
    return struct.pack(">h", len(data)) + data


class Reader:
    """A cursor over one response."""

    def __init__(self, data: bytes):
        self.data, self.at = data, 0

    def take(self, fmt: str) -> int:
        value = struct.unpack_from(">" + fmt, self.data, self.at)[0]
        self.at += struct.calcsize(">" + fmt)
        return value

    def bytes(self, length: int) -> bytes:
        out = self.data[self.at:self.at + length]
        self.at += length
        return out

    def string(self) -> str:
        return self.bytes(max(self.take("h"), 0)).decode()


def fetch_request(topic: str, positions: dict[int, int], *, wait_ms: int = 500, max_bytes: int = 4 << 20) -> bytes:
    body = struct.pack(">iiiibi", -1, wait_ms, 1, max_bytes, 0, 1) + _string(topic) + struct.pack(">i", len(positions))
    return body + b"".join(struct.pack(">iqi", part, offset, 1 << 20) for part, offset in sorted(positions.items()))


def commit_request(group: str, topic: str, offsets: dict[int, int]) -> bytes:
    """A commit by a consumer that is in no group generation, which the broker takes for a group with no member."""
    body = _string(group) + struct.pack(">i", -1) + _string("") + struct.pack(">qi", -1, 1) + _string(topic)
    return body + struct.pack(">i", len(offsets)) + b"".join(
        struct.pack(">iq", part, offset) + _string("") for part, offset in sorted(offsets.items()))


def _varint(data: bytes, at: int) -> tuple[int, int]:
    shift = value = 0
    while True:
        byte = data[at]
        at += 1
        value |= (byte & 0x7F) << shift
        if not byte & 0x80:
            return (value >> 1) ^ -(value & 1), at
        shift += 7


def records_in(data: bytes) -> list[tuple[int, bytes]]:
    """(offset, value) of every record in a fetch's record set. A batch cut off at the end is left for the next one."""
    out = []
    at = 0
    while at + BATCH_HEAD.size <= len(data):
        head = BATCH_HEAD.unpack_from(data, at)
        base, length, magic, attributes, count = head[0], head[1], head[3], head[5], head[12]
        end = at + 12 + length
        if end > len(data):
            break
        if magic != 2 or attributes & 7:
            raise ProtocolError(f"a batch of magic {magic}, attributes {attributes}: only uncompressed v2 is read")
        cursor = at + BATCH_HEAD.size
        for _ in range(count):
            size, cursor = _varint(data, cursor)
            stop = cursor + size
            _delta, cursor = _varint(data, cursor + 1)  # past the record's attributes
            offset, cursor = _varint(data, cursor)
            key, cursor = _varint(data, cursor)
            value, cursor = _varint(data, cursor + max(key, 0))
            out.append((base + offset, data[cursor:cursor + max(value, 0)]))
            cursor = stop
        at = end
    return out


def parse_fetch(body: bytes) -> dict[int, tuple[int, list[tuple[int, bytes]]]]:
    """{partition: (error code, records)}."""
    reader = Reader(body)
    reader.take("i")  # throttle time
    out = {}
    for _ in range(reader.take("i")):
        reader.string()
        for _ in range(reader.take("i")):
            part, error = reader.take("i"), reader.take("h")
            reader.take("q"), reader.take("q")  # high watermark, last stable offset
            for _ in range(max(reader.take("i"), 0)):
                reader.take("q"), reader.take("q")  # aborted transactions
            out[part] = (error, records_in(reader.bytes(max(reader.take("i"), 0))))
    return out


def parse_commit(body: bytes) -> dict[int, int]:
    """{partition: error code}."""
    reader = Reader(body)
    out = {}
    for _ in range(reader.take("i")):
        reader.string()
        for _ in range(reader.take("i")):
            part = reader.take("i")
            out[part] = reader.take("h")
    return out


class Broker:
    def __init__(self, address: str, timeout: float = 30.0):
        self.address, self.timeout = address, timeout
        self.sock: socket.socket | None = None
        self.correlation = 0

    def call(self, api: tuple[int, int], body: bytes) -> bytes:
        if self.sock is None:
            host, _, port = self.address.rpartition(":")
            self.sock = socket.create_connection((host, int(port)), timeout=self.timeout)
        self.correlation += 1
        head = struct.pack(">hhi", *api, self.correlation) + _string("lossy-control")
        try:
            self.sock.sendall(struct.pack(">i", len(head) + len(body)) + head + body)
            answer = self._read(struct.unpack(">i", self._read(4))[0])
        except OSError:
            self.sock.close()
            self.sock = None
            raise
        if struct.unpack_from(">i", answer)[0] != self.correlation:
            raise ProtocolError("an answer to another request")
        return answer[4:]

    def _read(self, length: int) -> bytes:
        out = b""
        while len(out) < length:
            chunk = self.sock.recv(length - len(out)) if self.sock else b""
            if not chunk:
                raise ConnectionError("the broker closed the connection")
            out += chunk
        return out


# ------------------------------------------------------------------ the store


def signed_put(store: str, bucket: str, key: str, body: bytes, access: str, secret: str, region: str = "us-east-1",
               now: dt.datetime | None = None, timeout: float = 10.0) -> int:
    """One PUT, signed (AWS Signature Version 4), no retry. Returns the status; a dead store raises OSError."""
    now = now or dt.datetime.now(dt.timezone.utc)
    stamp, day = now.strftime("%Y%m%dT%H%M%SZ"), now.strftime("%Y%m%d")
    path = urllib.parse.quote(f"/{bucket}/{key}")
    digest = hashlib.sha256(body).hexdigest()
    headers = {"host": store, "x-amz-content-sha256": digest, "x-amz-date": stamp}
    signed = ";".join(sorted(headers))
    lines = [f"{name}:{headers[name]}" for name in sorted(headers)]
    canonical = "\n".join(["PUT", path, "", *lines, "", signed, digest])
    scope = f"{day}/{region}/s3/aws4_request"
    text = "\n".join(["AWS4-HMAC-SHA256", stamp, scope, hashlib.sha256(canonical.encode()).hexdigest()])
    signing = ("AWS4" + secret).encode()
    for part in (day, region, "s3", "aws4_request", text):
        signing = hmac.new(signing, part.encode(), hashlib.sha256).digest()
    headers["authorization"] = (f"AWS4-HMAC-SHA256 Credential={access}/{scope}, SignedHeaders={signed}, "
                                f"Signature={signing.hex()}")
    conn = http.client.HTTPConnection(store, timeout=timeout)
    try:
        conn.request("PUT", path, body=body, headers=headers)
        response = conn.getresponse()
        response.read()
        return response.status
    except http.client.HTTPException as exc:
        raise ConnectionError(str(exc)) from exc
    finally:
        conn.close()


# ---------------------------------------------------------------- the control


class Control:
    """The loop's state: what was read and not yet handed on, per partition. `commit` and `upload` are callables."""

    def __init__(self, partitions: int, batch_records: int, linger: float, commit: Any, upload: Any, log: Any = print):
        self.positions = {part: 0 for part in range(partitions)}
        self.held: dict[int, list[bytes]] = {part: [] for part in range(partitions)}
        self.since = {part: 0.0 for part in range(partitions)}
        self.batch_records, self.linger = batch_records, linger
        self.commit, self.upload, self.log = commit, upload, log
        self.lost = 0

    def take(self, answer: dict[int, tuple[int, list[tuple[int, bytes]]]], now: float) -> None:
        for part, (error, records) in answer.items():
            if error:
                self.log(f"partition {part}: fetch error {error} at offset {self.positions[part]}; it is asked again")
                continue
            for offset, value in records:
                if offset < self.positions[part]:
                    continue  # a batch is served whole, from its first record
                if not self.held[part]:
                    self.since[part] = now
                self.held[part].append(value)
                self.positions[part] = offset + 1
                if len(self.held[part]) >= self.batch_records:
                    self.flush(part)
            if self.held[part] and now - self.since[part] >= self.linger:
                self.flush(part)

    def flush(self, part: int) -> None:
        """The fault this tool exists for: the offset is committed first, and a failed upload is not tried again."""
        lines, self.held[part] = self.held[part], []
        end = self.positions[part]
        self.commit({part: end})
        key = f"control/p{part}/{end - len(lines):012d}-{end:012d}.jsonl.gz"
        try:
            status: Any = self.upload(key, gzip.compress(b"\n".join(lines) + b"\n", mtime=0))
        except OSError as exc:
            status = exc
        if status != 200:
            self.lost += len(lines)
            self.log(f"lost: {len(lines)} records of partition {part} up to {end}, committed and not stored ({status})")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--kafka", default="kafka:9092")
    parser.add_argument("--topic", default="bench")
    parser.add_argument("--partitions", type=int, default=3)
    parser.add_argument("--group", default="lossy-control")
    parser.add_argument("--store", default="minio:9000")
    parser.add_argument("--bucket", default="bench")
    parser.add_argument("--batch-records", type=int, default=1000)
    parser.add_argument("--linger-seconds", type=float, default=2.0)
    args = parser.parse_args(argv)
    broker = Broker(args.kafka)
    access, secret = os.environ["AWS_ACCESS_KEY_ID"], os.environ["AWS_SECRET_ACCESS_KEY"]

    def log(text: str) -> None:
        print(f"{dt.datetime.now(dt.timezone.utc).isoformat(timespec='milliseconds')} {text}", flush=True)

    def commit(offsets: dict[int, int]) -> None:
        for attempt in range(30):  # the coordinator is not there until its topic is made
            errors = {p: e for p, e in parse_commit(broker.call(OFFSET_COMMIT, commit_request(
                args.group, args.topic, offsets))).items() if e}
            if not errors:
                return
            log(f"offset commit refused {errors}, try {attempt + 1}")
            time.sleep(1)
        raise ProtocolError(f"the broker refused the commit of {offsets}")

    broker.call(FIND_COORDINATOR, _string(args.group))  # makes the offsets topic when it is not there yet
    control = Control(args.partitions, args.batch_records, args.linger_seconds, commit,
                      lambda key, body: signed_put(args.store, args.bucket, key, body, access, secret), log)
    log(f"reading {args.topic} from the start: every offset is committed before its records are stored")
    while True:
        control.take(parse_fetch(broker.call(FETCH, fetch_request(args.topic, control.positions))), time.time())


if __name__ == "__main__":
    sys.exit(main())
