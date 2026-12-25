"""The containers of the cross-region cell (#747): the engine, and a gateway that only the engine's traffic crosses.

    engine, tcpdump, iperf3 client          gateway                       host's network
    (one network namespace)      ---->      (forwards, shapes)   ---->    S3 in some region, or
                                                                          the lab's MinIO; iperf3 server

The engine shares the network namespace of `wire`, whose only way out is the gateway. The gateway forwards TCP to
the endpoint's TLS port, DNS, and the calibration, and drops everything else, so nothing can leave in clear text.
shape.sh works on its outward interface. The benchmark's own reads, the upload of results and the host's remote
control do not cross it: they are never shaped.

The lab stands in for a region on a hosted runner: MinIO behind TLS with a certificate of a private authority made
for the run, and a delay on the answers.
"""
from __future__ import annotations

import contextlib
import datetime as dt
import ipaddress
import json
import os
import re
import secrets
import socket
import sqlite3
import statistics
import subprocess
import threading
import time
from collections.abc import Callable
from typing import Any, NamedTuple

from compare_common import lab
from region_compare import capture
from region_compare import kind as region

HERE = os.path.dirname(os.path.realpath(__file__))
CAPTURE_SETTLES = 1.5  # seconds: longer than the kernel keeps a packet before tcpdump gets it
TOOLS_IMAGE = "nicolaka/netshoot:v0.16@sha256:b09d9b21381f47a79b3cbcb30da25266dc17186ea00ae65e99fdc51396f48e70"
ENGINE_CPUS, ENGINE_MEMORY = "2", "2g"
INNER = ipaddress.ip_network(os.environ.get("REGION_LAB_SUBNET", "192.168.248.0/24"))
OUTER = ipaddress.ip_network(os.environ.get("REGION_LAB_OUTER_SUBNET", "192.168.249.0/24"))
GATEWAY_IN, GATEWAY_OUT, WIRE = str(INNER[2]), str(OUTER[2]), str(INNER[3])
PEER, STORE = str(OUTER[3]), str(OUTER[10])
LAB_PORT = 9000
CALIBRATION_PORT = 5201
CALIBRATION_SECONDS = 6
CREDENTIAL_SECONDS = 120


class Target(NamedTuple):
    """Where one region's bucket is."""

    region: str
    bucket: str
    endpoint: str | None  # None: AWS's own endpoint of the region
    host: str  # for the round-trip probe
    port: int

    @property
    def lab(self) -> bool:
        return self.endpoint is not None


def target(name: str, bucket: str) -> Target:
    if name == "lab":
        return Target("lab", bucket, f"https://{STORE}:{LAB_PORT}", STORE, LAB_PORT)
    return Target(name, bucket, None, f"{bucket}.s3.{name}.amazonaws.com", 443)


def docker(*args: str, check: bool = True, timeout: float = 120, input_text: str | None = None,
           env: dict[str, str] | None = None) -> subprocess.CompletedProcess:
    return lab.sh(["docker", *args], check=check, timeout=timeout, input_text=input_text, env=env)


# ------------------------------------------------------------------ TLS


def make_authority(directory: str, name: str) -> str:
    """A new certificate authority in `directory`: NAME.pem and NAME.key. Returns the certificate's file name."""
    lab.sh(["openssl", "req", "-x509", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:P-256", "-nodes", "-days", "3",
            "-subj", f"/CN=vtop region lab {name}", "-keyout", os.path.join(directory, f"{name}.key"),
            "-out", os.path.join(directory, f"{name}.pem")])
    return f"{name}.pem"


def make_certificate(directory: str, authority: str, out: str, address: str) -> None:
    """The lab store's certificate for its address, signed by `authority`, as MinIO wants the files named."""
    os.makedirs(out, exist_ok=True)
    request, extension = os.path.join(directory, "store.csr"), os.path.join(directory, "store.ext")
    lab.sh(["openssl", "req", "-new", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:P-256", "-nodes", "-subj",
            "/CN=vtop region lab store", "-keyout", os.path.join(out, "private.key"), "-out", request])
    with open(extension, "w", encoding="utf-8") as handle:
        handle.write(f"subjectAltName=IP:{address}\nextendedKeyUsage=serverAuth\n")
    lab.sh(["openssl", "x509", "-req", "-in", request, "-days", "3", "-CAcreateserial", "-extfile", extension,
            "-CA", os.path.join(directory, f"{authority}.pem"), "-CAkey", os.path.join(directory, f"{authority}.key"),
            "-out", os.path.join(out, "public.crt")])
    os.chmod(os.path.join(out, "private.key"), 0o644)  # the lab's own throwaway key, read by MinIO's user


# ------------------------------------------------------------ credentials


class Credentials:
    """The engine's credentials, through a file that is kept fresh.

    The host's role gives temporary ones, and a run on a slow link can outlast them. So the engine gets a
    `credential_process` that prints a file, the file says it is good for two minutes, and this rewrites it every
    twenty seconds from the host's own session, which renews itself. The engine never sees the host's metadata
    service. The lab goes the same way, so that the renewal is tried on every run there."""

    def __init__(self, directory: str, static: dict[str, str] | None):
        self.directory, self.static = directory, static
        self.failure: Exception | None = None
        self._session: Any = None
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._loop, daemon=True)

    def _now(self) -> dict[str, str]:
        if self.static:
            return {"AccessKeyId": self.static["aws_access_key_id"],
                    "SecretAccessKey": self.static["aws_secret_access_key"]}
        if self._session is None:
            import boto3

            self._session = boto3.Session().get_credentials()
            if self._session is None:
                raise RuntimeError("this host has no AWS credentials: no role, no profile, no environment")
        frozen = self._session.get_frozen_credentials()
        out = {"AccessKeyId": frozen.access_key, "SecretAccessKey": frozen.secret_key}
        return {**out, "SessionToken": frozen.token} if frozen.token else out

    def write(self) -> None:
        expires = dt.datetime.now(dt.timezone.utc) + dt.timedelta(seconds=CREDENTIAL_SECONDS)
        text = json.dumps({"Version": 1, **self._now(), "Expiration": expires.strftime("%Y-%m-%dT%H:%M:%SZ")})
        path = os.path.join(self.directory, "credentials.json")
        with open(path + ".new", "w", encoding="utf-8") as handle:
            handle.write(text)
        os.replace(path + ".new", path)

    def _loop(self) -> None:
        while not self._stop.wait(20):
            try:
                self.write()
                self.failure = None
            except Exception as exc:  # noqa: BLE001 - tried again in 20 s; a run that fails for it says so
                self.failure = exc

    def __enter__(self) -> Credentials:
        with open(os.path.join(self.directory, "config"), "w", encoding="utf-8") as handle:
            handle.write("[default]\ncredential_process = cat /aws/credentials.json\n")
        with open(os.path.join(self.directory, "none"), "w", encoding="utf-8"):
            pass  # the other file the SDK reads, empty
        self.write()
        self._thread.start()
        return self

    def __exit__(self, *exc: Any) -> None:
        self._stop.set()
        self._thread.join(timeout=30)
        with contextlib.suppress(FileNotFoundError):
            os.remove(os.path.join(self.directory, "credentials.json"))


# ------------------------------------------------------------------ engine


class Log:
    """What the engine said, line by line as it comes: commits, verifications, times, and what went wrong."""

    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.committed: dict[str, float] = {}  # batch id -> when
        self.verified: set[str] = set()
        self.unverified_commits = 0
        self.batches: dict[str, dict[str, Any]] = {}
        self.failed = 0
        self.notes: list[str] = []  # warnings and errors, the first 200

    def line(self, text: str) -> None:
        try:
            entry = json.loads(text)
        except ValueError:
            if text.strip():
                self._note(text)
            return
        if not isinstance(entry, dict):
            return
        fields = entry.get("fields") if isinstance(entry.get("fields"), dict) else entry
        message, batch = str(fields.get("message", "")), str(fields.get("batch_id", ""))
        with self.lock:
            if message == "verification_passed":
                self.verified.add(batch)
            elif message.startswith("source_committed") or message == "recovered: source_committed":
                self.committed[batch] = _epoch(str(entry.get("timestamp", "")))
                # A batch that an earlier life verified is committed by recovery, which says so in other words.
                self.unverified_commits += message == "source_committed" and batch not in self.verified
            elif message == "batch_metrics":
                self.batches[batch] = fields
            elif message == "batch failed":
                self.failed += 1
        if entry.get("level") in ("WARN", "ERROR"):
            self._note(text)

    def _note(self, text: str) -> None:
        with self.lock:
            if len(self.notes) < 200:
                self.notes.append(text.strip()[:2000])

    def mentions(self, pattern: str) -> bool:
        with self.lock:
            return any(re.search(pattern, note, re.IGNORECASE) for note in self.notes)


def _epoch(stamp: str) -> float:
    match = re.match(r"(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d)(\.\d+)?Z$", stamp)
    if not match:
        return time.time()
    whole = dt.datetime.strptime(match[1], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=dt.timezone.utc).timestamp()
    return whole + float(match[2] or 0)


class Ledger(NamedTuple):
    """The engine's ledger, read from a copy: files committed, those verified strongly, and unfinished uploads."""

    committed: set[str]
    strong: set[str]
    sessions: list[tuple[str, str]]


def read_ledger(directory: str, bucket: str) -> Ledger:
    connection = sqlite3.connect(os.path.join(directory, "vtop.db"))
    try:
        rows = connection.execute("SELECT source_name, verification_class FROM batches "
                                  "WHERE state = 'source_committed'").fetchall()
    finally:
        connection.close()
    names = {os.path.basename(name): kind for name, kind in rows}
    sessions = []
    for base, _dirs, files in os.walk(os.path.join(directory, "work")):
        for name in files:
            if not name.endswith(".json"):
                continue
            with open(os.path.join(base, name), encoding="utf-8") as handle, contextlib.suppress(ValueError):
                found = json.load(handle)
                uri = str(found.get("object_uri", "")) if isinstance(found, dict) else ""
                if found and uri.startswith(f"s3://{bucket}/") and found.get("upload_id"):
                    sessions.append((uri[len(f"s3://{bucket}/"):], found["upload_id"]))
    return Ledger(set(names), {name for name, kind in names.items() if kind == "strong"}, sessions)


def forwarding(outward: str, ports: list[int]) -> str:
    """The gateway's rules: only what is named here leaves, and the engine has no other way out."""
    return "\n".join([
        "set -e",
        # Docker may have made either network the way out.
        f"ip route replace default via {OUTER[1]}",
        f"iptables -t nat -A POSTROUTING -o {outward} -j MASQUERADE",
        "iptables -P FORWARD DROP",
        "iptables -A FORWARD -m conntrack --ctstate ESTABLISHED,RELATED -j ACCEPT",
        f"iptables -A FORWARD -s {INNER} -d {PEER} -j ACCEPT",
        f"iptables -A FORWARD -s {INNER} -p udp --dport 53 -j ACCEPT",
        f"iptables -A FORWARD -s {INNER} -p tcp --dport 53 -j ACCEPT",
        *(f"iptables -A FORWARD -s {INNER} -p tcp --dport {port} -j ACCEPT" for port in ports)])


def packets_lost(said: str) -> int | None:
    """How many packets tcpdump saw and did not write, from what it says when it ends: those the kernel dropped, and
    those that passed the filter and were still in the kernel's buffer. None when it did not say."""
    counts = [re.search(rf"(\d+) packets? {what}", said)
              for what in ("captured", "received by filter", "dropped by kernel")]
    if not all(counts):
        return None
    captured, received, dropped = (int(count[1]) for count in counts if count)
    return max(dropped, received - captured)


class Rig:
    def __init__(self, prefix: str, image: str, work: str, with_store: bool, delay_ms: int):
        self.prefix, self.image, self.work = prefix, image, work
        self.with_store, self.delay_ms = with_store, delay_ms
        self.outward = ""
        for name in ("aws", "tls", "config", "files", "store", "copy"):
            os.makedirs(os.path.join(work, name), exist_ok=True)

    def name(self, service: str) -> str:
        return f"{self.prefix}-{service}"

    def path(self, *parts: str) -> str:
        return os.path.join(self.work, *parts)

    # ------------------------------------------------------- up and down

    def up(self) -> None:
        for net, subnet in (("inner", INNER), ("outer", OUTER)):
            docker("network", "create", "--subnet", str(subnet), "--gateway", str(subnet[1]), self.name(net))
        make_authority(self.path("tls"), "authority")
        make_authority(self.path("tls"), "stranger")
        for key in ("authority.key", "stranger.key"):
            os.chmod(self.path("tls", key), 0o600)
        self._start("gateway", "outer", GATEWAY_OUT, "sleep infinity", "--sysctl", "net.ipv4.ip_forward=1")
        docker("network", "connect", "--ip", GATEWAY_IN, self.name("inner"), self.name("gateway"))
        self.outward = self._interface("gateway", GATEWAY_OUT)
        ports = [443, LAB_PORT] if self.with_store else [443]
        self._sh("gateway", forwarding(self.outward, ports))
        self._start("peer", "outer", PEER, f"iperf3 -s -p {CALIBRATION_PORT}")
        # tcpdump sets its user even when that is the one it has.
        self._start("wire", "inner", WIRE, "sleep infinity", "--cap-add", "SETUID", "--cap-add", "SETGID")
        self._sh("wire", f"ip route replace default via {GATEWAY_IN}")
        if self.with_store:
            self._up_store()

    def _start(self, service: str, net: str, address: str, command: str, *extra: str) -> None:
        docker("run", "-d", "--init", "--name", self.name(service), "--network", self.name(net), "--ip", address,
               "--cap-drop", "ALL", "--cap-add", "NET_ADMIN", "--cap-add", "NET_RAW",
               "--security-opt", "no-new-privileges", *extra, TOOLS_IMAGE, "sh", "-c", command, timeout=600)

    def _up_store(self) -> None:
        make_certificate(self.path("tls"), "authority", self.path("store"), STORE)
        docker("run", "-d", "--name", self.name("store"), "--network", self.name("outer"), "--ip", STORE,
               "-e", f"MINIO_ROOT_USER={lab.LAB_ACCESS_KEY}", "-e", f"MINIO_ROOT_PASSWORD={lab.LAB_SECRET_KEY}",
               "-v", f"{self.path('store')}:/certs:ro", "--security-opt", "no-new-privileges", lab.MINIO_IMAGE,
               "server", "/data", "--certs-dir", "/certs")
        # The region's distance: a delay on everything the store sends, so a round trip takes this much longer.
        docker("run", "--rm", "--network", f"container:{self.name('store')}", "--cap-drop", "ALL", "--cap-add",
               "NET_ADMIN", TOOLS_IMAGE, "tc", "qdisc", "add", "dev", "eth0", "root", "netem", "limit", "50000",
               "delay", f"{self.delay_ms}ms")
        deadline = time.monotonic() + 60
        while True:
            try:
                socket.create_connection((STORE, LAB_PORT), timeout=5).close()
                return
            except OSError as exc:
                if time.monotonic() > deadline:
                    raise RuntimeError(f"the lab's store did not come up: {lab.logs_tail(self.name('store'))}") from exc
                time.sleep(0.5)

    def down(self) -> None:
        for service in ("engine", "wire", "peer", "gateway", "store"):
            docker("rm", "-f", "-v", self.name(service), check=False)
        docker("volume", "rm", "-f", self.name("state"), check=False)
        for net in ("inner", "outer"):
            docker("network", "rm", self.name(net), check=False)

    def _sh(self, service: str, script: str, check: bool = True, timeout: float = 120) -> str:
        return docker("exec", "-i", self.name(service), "sh", "-s", input_text=script, check=check,
                      timeout=timeout).stdout

    def _interface(self, service: str, address: str) -> str:
        for line in self._sh(service, "ip -o -4 addr show").splitlines():
            fields = line.split()
            if fields[3].split("/")[0] == address:
                return fields[1]
        raise RuntimeError(f"{service} has no interface with {address}")

    # ------------------------------------------------------------- the link

    def shape(self, action: str, *arguments: str) -> str:
        with open(os.path.join(HERE, "shape.sh"), encoding="utf-8") as handle:
            return docker("exec", "-i", self.name("gateway"), "sh", "-s", "--", action, self.outward, *arguments,
                          input_text=handle.read()).stdout

    def offload(self, on: bool) -> None:
        """Whether the engine's kernel hands over packets of many segments. Off on a shaped link: the shape would
        count, delay and drop sixty kilobytes as one packet."""
        state = "on" if on else "off"
        self._sh("wire", f"ethtool -K eth0 tso {state} gso {state}")

    def calibrate(self) -> float:
        """Mbit/s that a flood of twice the rate delivers through the installed shape, to a peer on this host."""
        report = json.loads(self._sh(
            "wire", f"iperf3 -c {PEER} -p {CALIBRATION_PORT} -u -b 20M -l {region.CALIBRATION_PAYLOAD} "
                    f"-t {CALIBRATION_SECONDS} -O 1 -J", check=False, timeout=90))
        if "error" in report:
            raise RuntimeError(f"the calibration did not run: {report['error']}")
        return delivered_mbps(report)

    def round_trip_ms(self, target: Target) -> float:
        """The median of nine TCP connects from the host to the endpoint, past the gateway and its shape."""
        address = socket.getaddrinfo(target.host, target.port, socket.AF_INET, socket.SOCK_STREAM)[0][4]
        took = []
        for _ in range(9):
            began = time.monotonic()
            socket.create_connection(address[:2], timeout=10).close()
            took.append((time.monotonic() - began) * 1000)
        return statistics.median(took)

    def retransmitted(self) -> int:
        """TCP segments sent again by the engine's network namespace so far."""
        lines = [line.split() for line in self._sh("wire", "cat /proc/net/snmp").splitlines()
                 if line.startswith("Tcp:")]
        return int(dict(zip(*lines))["RetransSegs"])

    def traffic(self) -> tuple[int, int]:
        """Bytes sent and received so far by the engine's network namespace, headers and repeats included."""
        for line in self._sh("wire", "cat /proc/net/dev").splitlines():
            name, _, counters = line.partition(":")
            if name.strip() == "eth0":
                fields = counters.split()
                return int(fields[8]), int(fields[0])
        raise RuntimeError("the engine's network namespace has no eth0")

    @contextlib.contextmanager
    def captured(self, port: int, into: dict[str, Any], expression: str | None = None):
        """Capture the handshakes, or what `expression` names, for the length of the block; then into["data"] and
        into["dropped"], which is None when tcpdump did not say."""
        self._sh("wire", "rm -f /tmp/wire.pcap /tmp/wire.log")
        docker("exec", "-d", self.name("wire"), "sh", "-c",
               "exec tcpdump -i eth0 -n -U -Z root -B 16384 -s 0 -w /tmp/wire.pcap \"$0\" 2> /tmp/wire.log",
               expression or capture.packet_filter(port))
        for _ in range(100):
            if "listening on" in self._sh("wire", "cat /tmp/wire.log 2> /dev/null", check=False):
                break
            time.sleep(0.1)
        else:
            raise RuntimeError(f"tcpdump did not start: {self._sh('wire', 'cat /tmp/wire.log', check=False)}")
        try:
            yield
        finally:
            # The kernel hands packets over in blocks, a block that is not full after up to a second, and tcpdump
            # leaves without the block it has not been given.
            time.sleep(CAPTURE_SETTLES)
            said = self._sh("wire", "pkill -INT tcpdump\nfor i in $(seq 100); do pgrep tcpdump > /dev/null || break\n"
                                    "sleep 0.1\ndone\ncat /tmp/wire.log")
        docker("cp", f"{self.name('wire')}:/tmp/wire.pcap", self.path("copy", "wire.pcap"))
        with open(self.path("copy", "wire.pcap"), "rb") as handle:
            into.update(data=handle.read(), dropped=packets_lost(said))

    # ------------------------------------------------------------ the engine

    def write_config(self, text: str) -> None:
        with open(self.path("config", "config.yaml"), "w", encoding="utf-8") as handle:
            handle.write(text)

    def _engine(self, environment: dict[str, str]) -> list[str]:
        names = [word for name in environment for word in ("-e", name)]  # the values stay off the command line
        return ["--network", f"container:{self.name('wire')}", "--cpus", ENGINE_CPUS, "--memory", ENGINE_MEMORY,
                "--memory-swap", ENGINE_MEMORY, "--cap-drop", "ALL", "--security-opt", "no-new-privileges",
                "-v", f"{self.path('files')}:/data/files:ro", "-v", f"{self.path('config')}:/cfg:ro",
                "-v", f"{self.path('aws')}:/aws:ro", "-v", f"{self.path('tls')}:/tls:ro",
                "-v", f"{self.name('state')}:/state", *names, "--entrypoint", "vtopctl", self.image, "--json"]

    def fresh_state(self) -> None:
        docker("rm", "-f", self.name("engine"), check=False)
        docker("volume", "rm", "-f", self.name("state"))
        docker("volume", "create", self.name("state"))
        docker("run", "--rm", "--user", "0", "-v", f"{self.name('state')}:/state", "--entrypoint", "sh", self.image,
               "-c", "chown 10001:10001 /state && chmod 700 /state")

    def start(self, environment: dict[str, str]) -> float:
        docker("run", "-d", "--name", self.name("engine"), *self._engine(environment),
               "run", "--config", "/cfg/config.yaml", env=environment)
        return _epoch(re.sub(r"(\.\d{1,9})Z$", r"\1Z", json.loads(
            docker("inspect", self.name("engine")).stdout)[0]["State"]["StartedAt"]))

    def discard(self) -> None:
        docker("rm", "-f", self.name("engine"), check=False)

    def follow(self, log: Log, since: float | None = None) -> threading.Thread:
        """Read the engine's log into `log` until the container stops."""
        argv = ["docker", "logs", "-f", *(["--since", f"{since:.3f}"] if since else []), self.name("engine")]

        def read() -> None:
            with subprocess.Popen(argv, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True) as proc:
                for text in proc.stdout or ():
                    log.line(text)

        thread = threading.Thread(target=read, daemon=True)
        thread.start()
        return thread

    def running(self) -> bool:
        return bool(lab.container_exit(self.name("engine"))["running"])

    def kill(self) -> None:
        docker("kill", "--signal", "KILL", self.name("engine"))
        docker("wait", self.name("engine"))

    def restart(self) -> float:
        now = time.time()
        docker("start", self.name("engine"))
        return now

    def stop(self) -> None:
        docker("stop", "--time", "60", self.name("engine"), timeout=120)

    def ledger(self, bucket: str) -> Ledger:
        """The stopped engine's ledger and upload sessions, from a copy of its volume."""
        lab.sh(["rm", "-rf", self.path("copy", "state")])
        docker("cp", f"{self.name('engine')}:/state", self.path("copy", "state"), timeout=600)
        return read_ledger(self.path("copy", "state"), bucket)

    def command(self, environment: dict[str, str], *arguments: str, timeout: float = 3600) -> tuple[int, str, str]:
        """One vtopctl command on the stopped engine's ledger: its exit code, its report, and what it logged."""
        done = docker("run", "--rm", *self._engine(environment), *arguments, check=False, timeout=timeout,
                      env=environment)
        return done.returncode, done.stdout, done.stderr


def delivered_mbps(report: dict[str, Any]) -> float:
    """What the far end received, from a UDP iperf3 client's JSON report."""
    received = report["end"].get("sum_received") or {}
    if not received.get("bytes") or not received.get("seconds"):
        raise RuntimeError(f"the calibration reports no received rate: {json.dumps(report['end'])[:400]}")
    return received["bytes"] * 8 / 1e6 / received["seconds"]


def wait_for(condition: Callable[[], bool], seconds: float, every: float = 0.1) -> bool:
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        if condition():
            return True
        time.sleep(every)
    return condition()


def new_key() -> str:
    return secrets.token_hex(32)
