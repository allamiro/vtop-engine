"""One Apache Kafka broker in a container, and the producer that fills it, for the sizing rows (#736).

The broker is the source and not what is measured: one KRaft node, replication factor 1, on the host's network at a
loopback port, its data in a volume of its own that goes with it. Records are written with the broker's own
`kafka-console-producer.sh`, one after another over the partitions: each partition has a key that Kafka's default
partitioner sends to it (archive_compare.producer.murmur2), and the partitions' end offsets are read back and compared
before the figures count.
"""

from __future__ import annotations

import subprocess
import threading
import time
from collections.abc import Callable
from typing import IO

from archive_compare.producer import murmur2

# The image and digest that every Kafka benchmark here uses (archive_compare/compose.yml; a test holds them equal).
IMAGE = "apache/kafka:4.3.2@sha256:852a0d49fc4e656b022e7f23785411802c9a088c78a7c5e39f33969de9c227a7"
PORT, CONTROLLER_PORT = 19092, 19093
BOOTSTRAP = f"127.0.0.1:{PORT}"
MEMORY = "3g"
HEAP = "-Xms1g -Xmx1g"
SETTINGS = {
    "CLUSTER_ID": "a2NvbXBhcmUtcGhhc2UtMQ",
    "KAFKA_NODE_ID": "1",
    "KAFKA_PROCESS_ROLES": "broker,controller",
    "KAFKA_LISTENERS": f"PLAINTEXT://127.0.0.1:{PORT},CONTROLLER://127.0.0.1:{CONTROLLER_PORT}",
    "KAFKA_ADVERTISED_LISTENERS": f"PLAINTEXT://127.0.0.1:{PORT}",
    "KAFKA_CONTROLLER_LISTENER_NAMES": "CONTROLLER",
    "KAFKA_INTER_BROKER_LISTENER_NAME": "PLAINTEXT",
    "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP": "CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT",
    "KAFKA_CONTROLLER_QUORUM_VOTERS": f"1@127.0.0.1:{CONTROLLER_PORT}",
    "KAFKA_LOG_DIRS": "/var/lib/kafka/data",
    "KAFKA_DEFAULT_REPLICATION_FACTOR": "1",
    "KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR": "1",
    "KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR": "1",
    "KAFKA_TRANSACTION_STATE_LOG_MIN_ISR": "1",
    "KAFKA_AUTO_CREATE_TOPICS_ENABLE": "false",
    "KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS": "0",
    "KAFKA_HEAP_OPTS": HEAP,
}
SEPARATOR = "|"
# The longest a fill may take: 8 GiB of 256-byte records need 29,000 records a second, with the broker, its producer and
# the harness on what one engine core leaves of a small host. rows.py counts it in a point's setting up.
FILL_SECONDS = 1160


class LabError(Exception):
    """The broker or its producer did not do what a point needs. The message says what."""


def docker(*args: str, timeout: float = 120, check: bool = True) -> subprocess.CompletedProcess:
    try:
        done = subprocess.run(["docker", *args], capture_output=True, text=True, timeout=timeout)
    except (OSError, subprocess.SubprocessError) as exc:
        raise LabError(f"docker {args[0]} did not run ({exc})") from exc
    if check and done.returncode != 0:
        raise LabError(f"docker {' '.join(args[:3])} exited {done.returncode}: {done.stderr.strip()[-400:]}")
    return done


def keys_for(partitions: int) -> list[bytes]:
    """A record key for each partition, as Kafka's default partitioner maps keys."""
    keys: list[bytes] = [b""] * partitions
    left, number = partitions, 0
    while left:
        key = b"k%d" % number
        number += 1
        at = (murmur2(key) & 0x7FFFFFFF) % partitions
        if not keys[at]:
            keys[at] = key
            left -= 1
    return keys


def shares(records: int, partitions: int) -> list[int]:
    """How many of `records`, written one after another over the partitions, each one holds."""
    return [records // partitions + (index < records % partitions) for index in range(partitions)]


def chunk(keys: list[bytes], record: Callable[[int], bytes], first: int, count: int) -> bytes:
    """Lines `key|record` of records first .. first+count-1. `record` ends in a newline."""
    separator, partitions = SEPARATOR.encode(), len(keys)
    return b"".join(keys[n % partitions] + separator + record(n) for n in range(first, first + count))


class Broker:
    def __init__(self, name: str, cpus: str = "", ready_seconds: float = 120):
        self.name = name
        self.cpus = cpus
        self.ready_seconds = ready_seconds

    def start(self) -> None:
        environment = [part for key, value in SETTINGS.items() for part in ("-e", f"{key}={value}")]
        pinned = ["--cpuset-cpus", self.cpus] if self.cpus else []
        limits = ["--memory", MEMORY, "--memory-swap", MEMORY, "--ulimit", "nofile=1048576:1048576"]
        docker(
            *("run", "-d", "--name", self.name, "--network", "host", "-v", "/var/lib/kafka/data"),
            *(*limits, *pinned, *environment, IMAGE),
            timeout=600,
        )
        deadline = time.monotonic() + self.ready_seconds
        while self._tool("kafka-broker-api-versions.sh", check=False).returncode != 0:
            if time.monotonic() > deadline:
                raise LabError(f"the broker did not answer within {self.ready_seconds:g} s: {self.last_log()}")
            time.sleep(1)

    def _tool(self, script: str, *args: str, check: bool = True, timeout: float = 120) -> subprocess.CompletedProcess:
        tool = ["env", "KAFKA_HEAP_OPTS=-Xmx256m", f"/opt/kafka/bin/{script}", "--bootstrap-server", BOOTSTRAP]
        return docker("exec", self.name, *tool, *args, check=check, timeout=timeout)

    def last_log(self) -> str:
        done = docker("logs", "--tail", "3", self.name, check=False)
        return (done.stdout + done.stderr).strip()[-300:]

    def create(self, topic: str, partitions: int) -> None:
        shape = ("--partitions", str(partitions), "--replication-factor", "1", "--config", "file.delete.delay.ms=1000")
        self._tool("kafka-topics.sh", "--create", "--topic", topic, *shape, timeout=300)

    def drop(self, topic: str) -> None:
        """Delete a topic that no later point reads, so that a run needs the disk of one."""
        self._tool("kafka-topics.sh", "--delete", "--topic", topic, check=False)

    def ends(self, topic: str) -> dict[int, int]:
        """Each partition's end offset."""
        found = {}
        for text in self._tool("kafka-get-offsets.sh", "--topic", topic, timeout=300).stdout.splitlines():
            parts = text.strip().rsplit(":", 2)
            if len(parts) == 3 and parts[0] == topic:
                found[int(parts[1])] = int(parts[2])
        return found

    def producer(self, topic: str, errors: IO[bytes]) -> subprocess.Popen:
        """Reads `key|record` lines from its stdin until that is closed."""
        script = "/opt/kafka/bin/kafka-console-producer.sh"
        properties = ("acks=all", "linger.ms=5", "buffer.memory=134217728")
        return subprocess.Popen(
            [
                *("docker", "exec", "-i", "-e", "KAFKA_HEAP_OPTS=-Xmx512m", self.name, script),
                *("--bootstrap-server", BOOTSTRAP, "--topic", topic),
                *("--reader-property", "parse.key=true", "--reader-property", f"key.separator={SEPARATOR}"),
                *(part for text in properties for part in ("--command-property", text)),
            ],
            stdin=subprocess.PIPE,
            stdout=subprocess.DEVNULL,
            stderr=errors,
        )

    def fill(self, topic: str, partitions: int, records: int, record: Callable[[int], bytes], errors: IO[bytes]):
        """Write `records` records and check that each partition holds its share."""
        keys = keys_for(partitions)
        producer = self.producer(topic, errors)
        # A write to a producer that hangs would never return: its end makes the write fail.
        limit = threading.Timer(FILL_SECONDS, producer.kill)
        limit.start()
        try:
            for first in range(0, records, 8192):
                producer.stdin.write(chunk(keys, record, first, min(8192, records - first)))
            producer.stdin.close()
            code = producer.wait()
        except (OSError, subprocess.SubprocessError) as exc:
            producer.kill()
            producer.wait()
            raise LabError(f"the producer stopped before its input ended ({exc}; its limit: {FILL_SECONDS} s)") from exc
        finally:
            limit.cancel()
        if code != 0:
            raise LabError(f"the producer exited {code}")
        self.expect(topic, partitions, records)

    def expect(self, topic: str, partitions: int, records: int) -> None:
        got, wanted = self.ends(topic), dict(enumerate(shares(records, partitions)))
        if got != wanted:
            wrong = {p: (got.get(p), n) for p, n in wanted.items() if got.get(p) != n}
            example = next(iter(wrong.items()), ("?", "?"))
            raise LabError(
                f"{len(wrong)} of {partitions} partitions do not hold what was written ({records} records in all); "
                f"partition {example[0]}: (held, written) {example[1]}"
            )

    def remove(self) -> None:
        docker("rm", "--force", "--volumes", self.name, check=False)


class Feeder:
    """Writes records at a fixed total rate, one after another over the partitions, until `stop`."""

    TICK_SECONDS = 0.05

    def __init__(self, producer: subprocess.Popen, keys: list[bytes], record: Callable[[int], bytes], rate: int):
        self.process, self.keys, self.record, self.rate = producer, keys, record, rate
        self.sent = 0
        self.problem = ""
        self.started = time.monotonic()
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._thread.start()

    def _run(self) -> None:
        try:
            while not self._stop.is_set():
                due = int((time.monotonic() - self.started) * self.rate) - self.sent
                if due > 0:
                    due = min(due, 8192)
                    self.process.stdin.write(chunk(self.keys, self.record, self.sent, due))
                    self.process.stdin.flush()
                    self.sent += due
                self._stop.wait(self.TICK_SECONDS)
        except (OSError, ValueError) as exc:
            self.problem = f"the producer stopped taking records ({exc})"

    def achieved(self) -> float:
        """Records a second since the start."""
        return self.sent / max(1e-9, time.monotonic() - self.started)

    def stop(self, timeout: float = 120) -> int:
        """End the input, wait for the last acknowledgement, and return how many records were written."""
        self._stop.set()
        self._thread.join(timeout)
        try:
            if self._thread.is_alive():
                raise LabError("the producer did not take its records")
            if self.problem:
                raise LabError(self.problem)
            self.process.stdin.close()
            code = self.process.wait(timeout=timeout)
        except (OSError, subprocess.SubprocessError) as exc:
            raise LabError(f"the producer did not end ({exc})") from exc
        finally:
            if self.process.poll() is None:
                self.process.kill()
                self.process.wait()
        if code != 0:
            raise LabError(f"the producer exited {code}")
        return self.sent
