"""The containers of the TLS cost cell (#747): the cross-region rig, with an endpoint whose TLS is the arm's.

    engine, tcpdump          gateway                 endpoint (nginx)  ->  MinIO, plain, on loopback
    (one namespace)   --->   (counts frames)  --->   (one network namespace, answers delayed)

MinIO cannot be limited to X25519: it names its key-exchange groups in code. So one TLS endpoint stands in front of
it in all three arms, plain HTTP included, and only its TLS lines differ. It is started anew for every run. The
harness reads the store directly and does not cross the gateway or the endpoint.
"""
from __future__ import annotations

import os
import re
import socket
import sqlite3
import time
from collections.abc import Callable
from typing import Any, NamedTuple

from compare_common import cgroup, docker_api, lab
from region_compare import rig as base
from region_compare.kind import tally
from tls_compare import kind

HERE = os.path.dirname(os.path.realpath(__file__))
# The image benchmarks/docker-compose.benchmark.yml uses, by digest. Alpine 3.24, so its OpenSSL has ML-KEM.
ENDPOINT_IMAGE = "nginx:1.31.11-alpine@sha256:25a0ee122bb000ec1286aa01f6dd34c8e01fb1a2c730e723398c513093cdc2c8"
PORT, STORE_PORT = 9443, 9000
ENDPOINT = (base.STORE, PORT)
CPU_INTERVAL = 0.2


def listen_lines(arm: str) -> str:
    """The endpoint's `listen` line, and what makes its TLS that of the arm. Every handshake is a full one."""
    if arm == "plain":
        return f"    listen {PORT};"
    return "\n".join([
        f"    listen {PORT} ssl;",
        "    ssl_certificate /conf/public.crt;",
        "    ssl_certificate_key /conf/private.key;",
        f"    ssl_protocols {kind.VERSION};",
        f"    ssl_conf_command Ciphersuites {kind.CIPHER};",
        f"    ssl_ecdh_curve {kind.GROUPS[arm].replace('x25519', 'X25519')};",
        "    ssl_session_cache off;",
        "    ssl_session_tickets off;"])


def endpoint_url(arm: str) -> str:
    return f"{'http' if arm == 'plain' else 'https'}://{base.STORE}:{PORT}"


def frames(text: str) -> list[tuple[int, int]]:
    """(bytes, packets) of each counter in what `tc -s filter show` printed."""
    return [(int(size), int(packets)) for size, packets in re.findall(r"Sent (\d+) bytes (\d+) pkt", text)]


class Reading(NamedTuple):
    at: float
    total: int  # nanoseconds, as the three below
    user: int
    kernel: int
    throttled: int


def parse_cpu(answer: dict[str, Any], at: float) -> Reading:
    used = answer["cpu_stats"]["cpu_usage"]
    return Reading(at, int(used["total_usage"]), int(used["usage_in_usermode"]), int(used["usage_in_kernelmode"]),
                   int((answer["cpu_stats"].get("throttling_data") or {}).get("throttled_time") or 0))


def cpu_until(readings: list[Reading], moment: float) -> tuple[Reading, int]:
    """The first reading at or after `moment`, and how many there were up to it. The counter began at 0 with the
    container, so that reading is the CPU time of its life so far."""
    for number, reading in enumerate(readings, 1):
        if number > 1 and reading.total < readings[number - 2].total:
            raise ValueError("the engine's CPU counter went back: it was started again")
        if reading.at >= moment:
            return reading, number
    raise ValueError("there is no CPU reading after the last commit")


class CpuMeter(cgroup.Sampler):
    """The engine container's CPU counters, total, user and kernel. The kernel divides its exact total between the
    two by where its timer ticks fell, so the division is an estimate and the total is not."""

    def __init__(self, container: str, fetch: Callable[[str], dict[str, Any]] = docker_api.stats):
        self.readings: list[Reading] = []

        def keep(name: str) -> dict[str, Any]:
            answer = fetch(name)
            self.readings.append(parse_cpu(answer, time.time()))
            return answer

        super().__init__(container, keep, CPU_INTERVAL)

    def reached(self, moment: float) -> bool:
        return bool(self.readings) and self.readings[-1].at >= moment


def host_ticks() -> list[int]:
    """user, nice, system, idle, iowait, irq, softirq, steal of the whole host."""
    with open("/proc/stat", encoding="utf-8") as handle:
        return [int(field) for field in handle.readline().split()[1:9]]


def host_shares(before: list[int], after: list[int]) -> tuple[float, float]:
    """(busy, steal) as shares of all CPU time between two readings."""
    spent = [b - a for a, b in zip(before, after)]
    whole = sum(spent) or 1
    return (whole - spent[3] - spent[4]) / whole, spent[7] / whole


def cpu_features(text: str | None = None) -> str:
    """The instructions of this CPU that decide how much TLS costs on it."""
    if text is None:
        with open("/proc/cpuinfo", encoding="utf-8") as handle:
            text = handle.read()
    match = re.search(r"^(?:flags|Features)\s*:\s*(.*)$", text, re.MULTILINE)
    held = set(match[1].split()) if match else set()
    return " ".join(sorted(held & {"aes", "vaes", "pclmulqdq", "vpclmulqdq", "avx2", "avx512f", "sha_ni", "adx",
                                   "bmi2", "pmull", "sha2", "sha3"}))


class Rig(base.Rig):
    def __init__(self, prefix: str, image: str, work: str):
        super().__init__(prefix, image, work, with_store=False, delay_ms=0)
        self.inward = ""
        os.makedirs(self.path("endpoint"), exist_ok=True)

    def up(self) -> None:
        super().up()
        self.offload(True)  # as an engine has it; the gateway's counters count frames all the same
        self.inward = self._interface("gateway", base.GATEWAY_IN)
        self._sh("gateway", "\n".join([
            "set -e", f"iptables -A FORWARD -s {base.INNER} -d {base.STORE} -p tcp --dport {PORT} -j ACCEPT",
            *(line for face in (self.outward, self.inward) for line in (
                f"tc qdisc add dev {face} clsact",
                f"tc filter add dev {face} egress protocol all prio 1 matchall action pass"))]))
        base.make_certificate(self.path("tls"), "authority", self.path("endpoint"), base.STORE)
        base.docker("run", "-d", "--name", self.name("store"), "--network", self.name("outer"), "--ip", base.STORE,
                    "-e", f"MINIO_ROOT_USER={lab.LAB_ACCESS_KEY}", "-e", f"MINIO_ROOT_PASSWORD={lab.LAB_SECRET_KEY}",
                    "--security-opt", "no-new-privileges", lab.MINIO_IMAGE, "server", "/data")
        base.docker("run", "-d", "--init", "--name", self.name("delay"), "--network", self._beside_store(),
                    "--cap-drop", "ALL", "--cap-add", "NET_ADMIN", "--security-opt", "no-new-privileges",
                    base.TOOLS_IMAGE, "sleep", "infinity", timeout=600)
        self._listening("store", STORE_PORT)

    def down(self) -> None:
        for service in ("endpoint", "delay"):
            base.docker("rm", "-f", self.name(service), check=False)
        super().down()

    def _beside_store(self) -> str:
        return f"container:{self.name('store')}"

    def _listening(self, service: str, port: int) -> None:
        deadline = time.monotonic() + 60
        while True:
            try:
                socket.create_connection((base.STORE, port), timeout=5).close()
                return
            except OSError as exc:
                if time.monotonic() > deadline or not lab.container_exit(self.name(service))["running"]:
                    raise RuntimeError(f"the lab's {service} did not come up: "
                                       f"{lab.logs_tail(self.name(service))}") from exc
                time.sleep(0.2)

    # ------------------------------------------------------------ the endpoint

    def serve(self, arm: str) -> None:
        """A new endpoint with this arm's TLS, its counters and its log at zero."""
        with open(os.path.join(HERE, "tools", "nginx.conf.in"), encoding="utf-8") as handle:
            text = handle.read().replace("@LISTEN@", listen_lines(arm))
        with open(self.path("endpoint", "nginx.conf"), "w", encoding="utf-8") as handle:
            handle.write(text)
        base.docker("rm", "-f", self.name("endpoint"), check=False)
        base.docker("run", "-d", "--name", self.name("endpoint"), "--network", self._beside_store(),
                    "--user", f"{os.getuid()}:{os.getgid()}", "--read-only", "--tmpfs", "/tmp", "--cap-drop", "ALL",
                    "--security-opt", "no-new-privileges", "-v", f"{self.path('endpoint')}:/conf:ro",
                    "--entrypoint", "nginx", ENDPOINT_IMAGE, "-c", "/conf/nginx.conf", "-g", "daemon off;")
        self._listening("endpoint", PORT)

    def requests(self) -> str:
        return self._sh("endpoint", "cat /tmp/requests.log")

    def endpoint_cpu(self) -> int:
        return parse_cpu(docker_api.stats(self.name("endpoint")), 0).total

    def delay(self, milliseconds: int) -> None:
        """Delay everything that leaves the store's namespace, so a round trip takes this much longer. 0: nothing is
        installed. What goes over loopback, the endpoint to MinIO, is never delayed."""
        self._sh("delay", "tc qdisc del dev eth0 root 2> /dev/null || true\n" + (
            f"tc qdisc add dev eth0 root netem limit 50000 delay {milliseconds}ms" if milliseconds else ""))

    # -------------------------------------------------------------- the wire

    def frames(self) -> tuple[tuple[int, int], tuple[int, int]]:
        """((bytes, packets) the engine sent, the same it received) so far, as frames on the wire.

        The interface's own counters add the headers of a segment once for every packet the kernel handed over, and
        that can be 64 kB of them. `tc` counts what each packet becomes on the wire."""
        said = frames(self._sh("gateway", "\n".join(f"tc -s filter show dev {face} egress"
                                                    for face in (self.outward, self.inward))))
        if len(said) != 2:
            raise RuntimeError(f"the gateway shows {len(said)} frame counters, not 2")
        return said[0], said[1]

    def verification(self) -> str:
        """How the stopped engine's ledger says its committed batches were verified."""
        lab.sh(["rm", "-rf", self.path("copy", "state")])
        base.docker("cp", f"{self.name('engine')}:/state", self.path("copy", "state"), timeout=600)
        connection = sqlite3.connect(self.path("copy", "state", "vtop.db"))
        try:
            return tally([str(kind) for (kind,) in connection.execute(
                "SELECT verification_class FROM batches WHERE state = 'source_committed'")])
        finally:
            connection.close()
