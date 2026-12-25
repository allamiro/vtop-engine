"""What a replicated range costs its cluster in disk and network: the `cluster` point of the sizing rows (#736).

One metadata group of three voters, and for each range three data-node candidates of its own: a data node serves one
range, so ranges are added as processes. Every node is a container with its own network interface and cgroup, so what
it sent and wrote are the kernel's own counters (`/proc/net/dev`, `io.stat`) and not a sample. The containers run the
`vtop-node` under test, mounted into a plain system image. Leases, elections and segments are the binary's defaults.

A point has two windows. Idle: leases are renewed and candidates poll, nothing is produced. Load: a native producer
for each range writes `records` records at `rate` a second with quorum durability, all ranges at once; afterwards every
record is read back and compared. A lease that changes hands in between fails the point: its figures would include an
election.

Sent bytes are counted at the sender, so nothing is counted twice; the producers are outside the cluster, and what they
send is not in the figures. A producer, `vtopctl` and the harness run on the host and reach the containers by address,
which needs Linux.
"""

from __future__ import annotations

import concurrent.futures
import json
import os
import subprocess
import time
from typing import Any

from kafka_compare import resources

from . import kafka_lab

IMAGE = "ubuntu:24.04@sha256:9c7f200c07e3d4a03e7249d2c16bf66a51120fb876aa2242cf31451412543289"
CLUSTER_ID = "11111111-2222-3333-4444-555555555555"
PRINCIPAL = "aaaaaaaa-0000-0000-0000-0000000000ce"
SETTLE_SECONDS = 15
BATCH = 64
PEER, ADMIN, NATIVE, REPLICA, METRICS = 9100, 9200, 9400, 9300, 9600
SPLIT = "=== next file"


class ClusterError(Exception):
    """The cluster did not do what the point needs. The message says what."""


def uuid_of(kind: str, number: int) -> str:
    return f"{kind * 8}-0000-0000-0000-{number:012d}"


def interface_sent(net_dev: str) -> int:
    """Bytes sent on every interface but the loopback, from /proc/net/dev."""
    total = found = 0
    for text in net_dev.splitlines():
        name, colon, fields = text.partition(":")
        if colon and name.strip() != "lo" and len(fields.split()) >= 16:
            total += int(fields.split()[8])
            found += 1
    if not found:
        raise ClusterError("/proc/net/dev lists no interface but the loopback")
    return total


def disk_size(root: str) -> tuple[int, int]:
    """(bytes the files under `root` take on disk, their length)."""
    taken = length = 0
    for directory, _, names in os.walk(root):
        for name in names:
            try:
                stat = os.lstat(os.path.join(directory, name))
            except FileNotFoundError:  # a snapshot or a purged log file, gone since it was listed
                continue
            taken, length = taken + stat.st_blocks * 512, length + stat.st_size
    return taken, length


def tls(certs: str, name: str) -> str:
    return json.dumps({part: os.path.join(certs, file) for part, file in
                       (("ca", "ca.pem"), ("cert", f"{name}.pem"), ("key", f"{name}-key.pem"))})  # fmt: skip


class Cluster:
    def __init__(self, vtopctl: str, vtop_node: str, work: str, token: str, repo: str, memory: str):
        self.vtopctl, self.vtop_node, self.work, self.repo, self.memory = vtopctl, vtop_node, work, repo, memory
        self.name = f"vtop-scale-{token}"
        self.certs = os.path.join(work, "certs")
        self.meta = [f"{self.name}-meta-{n}" for n in (1, 2, 3)]
        self.data: list[str] = []
        self.address: dict[str, str] = {}
        self.leases: dict[int, tuple[str, int]] = {}
        self.written: dict[str, int] = {}

    # -------------------------------------------------------------- configs

    def _write(self, name: str, text: str) -> str:
        path = os.path.join(self.work, name)
        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            handle.write(text)
        return path

    def data_name(self, scope: int, replica: int) -> str:
        return f"{self.name}-r{scope}-{replica}"

    def node_uuid(self, scope: int, replica: int) -> str:
        return uuid_of("d", scope * 10 + replica)

    def range_yaml(self, scope: int) -> str:
        return (
            f'range: {{ topic: "scale-{scope}", topic_epoch: 1, range_id: {uuid_of("c", scope)}, '
            "range_generation: 0 }\n"
        )

    def meta_config(self, number: int) -> str:
        peers = "".join(
            f'  - {{ id: {n}, addr: "{self.meta[n - 1]}:{PEER}", server_name: "localhost" }}\n' for n in (1, 2, 3)
        )
        return (
            f"node_id: {number}\ncluster_id: {CLUSTER_ID}\n"
            f"data_dir: {json.dumps(os.path.join(self.work, f'meta-{number}'))}\n"
            f'peer_listen: "0.0.0.0:{PEER}"\nadmin_listen: "0.0.0.0:{ADMIN}"\n'
            f"peers:\n{peers}tls: {tls(self.certs, f'meta-{number}')}\n"
            f'observability: {{ listen: "0.0.0.0:{METRICS}" }}\n'
        )

    def data_config(self, scope: int, replica: int) -> str:
        """A candidate: whichever of a range's three takes its lease leads it."""
        secured = tls(self.certs, f"data-{(scope - 1) * 3 + replica}")
        peers = "".join(
            f"  - {{ node_uuid: {self.node_uuid(scope, n)}, "
            f'addr: "{self.data_name(scope, n)}:{REPLICA}", server_name: "localhost" }}\n'
            for n in (1, 2, 3)
        )
        voters = "".join(
            f'    - {{ node_id: {n}, endpoint: "{self.meta[n - 1]}:{ADMIN}", server_name: "localhost" }}\n'
            for n in (1, 2, 3)
        )
        return (
            f"role: candidate\nnode_uuid: {self.node_uuid(scope, replica)}\ncluster_id: {CLUSTER_ID}\n"
            f"data_dir: {json.dumps(os.path.join(self.work, f'data-{scope}-{replica}'))}\nfencing_epoch: 0\n"
            f"{self.range_yaml(scope)}segment_id: {uuid_of('e', scope)}\n"
            f'native_listen: "0.0.0.0:{NATIVE}"\nreplica_listen: "0.0.0.0:{REPLICA}"\npeers:\n{peers}'
            f"replica_tls: {secured}\nnative_tls: {secured}\nprincipal_id: {PRINCIPAL}\n"
            f'observability: {{ listen: "0.0.0.0:{METRICS}" }}\n'
            f'lease:\n  admin_endpoint: "{self.meta[0]}:{ADMIN}"\n  server_name: "localhost"\n'
            f"  topic_uuid: {uuid_of('b', scope)}\n  tls: {secured}\n  admin_peers:\n{voters}"
        )

    def client_config(self, scope: int) -> str:
        return (
            f"cluster_id: {CLUSTER_ID}\nprincipal_id: {PRINCIPAL}\nproducer_id: {PRINCIPAL}\n"
            f"producer_epoch: 1\nfencing_epoch: {self.leases[scope][1]}\n{self.range_yaml(scope)}"
            f'server_name: "localhost"\ntls: {tls(self.certs, "client")}\n'
        )

    # -------------------------------------------------------------- lifecycle

    def _start(self, name: str, command: str, config: str) -> None:
        path = self._write(f"{name}.yaml", config)
        kafka_lab.docker(
            *("run", "-d", "--name", name, "--hostname", name, "--network", self.name),
            *("--user", f"{os.getuid()}:{os.getgid()}", "--cap-drop", "ALL", "--security-opt", "no-new-privileges"),
            *("--memory", self.memory, "--memory-swap", self.memory, "--ulimit", "nofile=65536:65536"),
            *("-v", f"{self.work}:{self.work}", "-v", f"{self.vtop_node}:/usr/local/bin/vtop-node:ro"),
            *("-w", self.work, IMAGE, "vtop-node", command, "--config", path),
            timeout=600,
        )
        found = kafka_lab.docker(
            "inspect", "--format", "{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}", name
        ).stdout.strip()
        if not found:
            raise ClusterError(f"{name} has no address: {self.why_down(name) or 'it is not on the network'}")
        self.address[name] = found

    def why_down(self, name: str) -> str:
        """Why a node does not run any more, or "" while it does."""
        state = json.loads(kafka_lab.docker("inspect", "--format", "{{json .State}}", name).stdout)
        if state["Running"]:
            return ""
        log = kafka_lab.docker("logs", "--tail", "3", name, check=False)
        memory = f", killed for memory at its limit of {self.memory}" if state.get("OOMKilled") else ""
        return f"{name} exited {state['ExitCode']}{memory}: {(log.stdout + log.stderr).strip()[-300:]}"

    def check_running(self) -> None:
        down = [why for why in map(self.why_down, [*self.meta, *self.data]) if why]
        if down:
            raise ClusterError(f"{len(down)} node(s) ended: {down[0]}")

    def admin(self, *args: str) -> dict[str, Any]:
        """One `vtopctl meta` call, tried at each voter in turn."""
        last = ""
        for number, name in enumerate(self.meta, 1):
            config = self._write(
                f"admin-{number}.yaml",
                f'endpoint: "{self.address[name]}:{ADMIN}"\nserver_name: "localhost"\n'
                f"ca_cert: {json.dumps(os.path.join(self.certs, 'ca.pem'))}\n"
                f"client_cert: {json.dumps(os.path.join(self.certs, 'admin.pem'))}\n"
                f"client_key: {json.dumps(os.path.join(self.certs, 'admin-key.pem'))}\n",
            )
            try:
                done = subprocess.run(
                    [self.vtopctl, "--json", "meta", *args, "--config", config],
                    capture_output=True,
                    text=True,
                    timeout=30,
                )
                if done.returncode == 0:
                    return json.loads(done.stdout)
                last = (done.stderr or done.stdout).strip()[-300:]
            except (OSError, ValueError, subprocess.SubprocessError) as exc:
                last = str(exc)
        raise ClusterError(f"vtopctl meta {args[0]} was answered by no voter: {last}")

    def until(self, what: str, seconds: float, ready: Any) -> Any:
        """The first true answer of `ready`, or why there was none."""
        deadline = time.monotonic() + seconds
        last = "no answer"
        while time.monotonic() < deadline:
            try:
                got = ready()
                if got:
                    return got
            except ClusterError as exc:
                last = str(exc)
            time.sleep(1)
        self.check_running()
        raise ClusterError(f"{what} within {seconds:g} s: {last}")

    def lease(self, scope: int) -> tuple[str, int] | None:
        answer = self.admin(
            "range-lease", "--topic-uuid", uuid_of("b", scope), "--range-uuid", uuid_of("c", scope)
        ).get("lease")
        return (answer["holder_node_uuid"], int(answer["fencing_epoch"])) if answer else None

    def start(self, ranges: int, seconds: float) -> None:
        uuids = [self.node_uuid(scope, replica) for scope in range(1, ranges + 1) for replica in (1, 2, 3)]
        script = os.path.join(self.repo, "scripts", "live-chaos", "gen-certs.sh")
        made = subprocess.run(
            ["bash", script, self.certs, "1", "2", "3", "--", *uuids],
            capture_output=True,
            text=True,
            timeout=600,
            env={**os.environ, "NATIVE_CLIENT_CN": PRINCIPAL},
        )
        if made.returncode != 0:
            raise ClusterError(f"gen-certs.sh exited {made.returncode}: {made.stderr.strip()[-300:]}")
        kafka_lab.docker("network", "create", self.name)
        for number, name in enumerate(self.meta, 1):
            self._start(name, "meta", self.meta_config(number))
        self.until("the metadata group was not initialised", 60, lambda: self.admin("init", "--members", "1,2,3"))
        self.until("no metadata leader", 60, lambda: self.admin("status").get("current_leader"))
        for scope in range(1, ranges + 1):
            made_topic = ("--topic-uuid", uuid_of("b", scope), "--root-range-uuid", uuid_of("c", scope))
            self.admin("create-topic", "--name", f"scale-{scope}", *made_topic)
            for replica in (1, 2, 3):
                name = self.data_name(scope, replica)
                self.admin("register-node", "--node-uuid", self.node_uuid(scope, replica), "--addr", f"{name}:{NATIVE}")
        for scope in range(1, ranges + 1):
            for replica in (1, 2, 3):
                name = self.data_name(scope, replica)
                self.data.append(name)
                self._start(name, "data", self.data_config(scope, replica))
        for scope in range(1, ranges + 1):
            self.leases[scope] = self.until(
                f"no candidate held range {scope}", seconds, lambda scope=scope: self.lease(scope)
            )

    def check_leases(self) -> None:
        for scope, held in self.leases.items():
            now = self.lease(scope)
            if now != held:
                raise ClusterError(
                    f"the lease of range {scope} changed hands during the point (epoch {held[1]} to "
                    f"{now[1] if now else 'none'}): the figures include an election"
                )

    def remove(self) -> None:
        kafka_lab.docker("rm", "--force", "--volumes", *self.meta, *self.data, check=False, timeout=300)
        kafka_lab.docker("network", "rm", self.name, check=False)

    # -------------------------------------------------------------- measuring

    def counters(self, name: str) -> tuple[int, int]:
        """(bytes the node has sent, bytes it has written to disk) since it started."""
        files = ("/proc/net/dev", "/sys/fs/cgroup/io.stat")
        read = f"cat {files[0]} && echo '{SPLIT}' && cat {files[1]}"
        try:
            sent, written = kafka_lab.docker("exec", name, "sh", "-c", read).stdout.split(SPLIT)
            return interface_sent(sent), resources.io_bytes(written).wbytes
        except kafka_lab.LabError as exc:
            raise ClusterError(self.why_down(name) or str(exc)) from exc
        except resources.CgroupRefused as exc:
            raise ClusterError(f"{name}: {exc}") from exc

    def snapshot(self) -> tuple[float, dict[str, int]]:
        names = [*self.meta, *self.data]
        with concurrent.futures.ThreadPoolExecutor(8) as pool:
            got = dict(zip(names, pool.map(self.counters, names)))
        self.written = {name: got[name][1] for name in names}
        out = {}
        for role, members in (("meta", self.meta), ("data", self.data)):
            out[f"{role}_sent_bytes"] = sum(got[name][0] for name in members)
            out[f"{role}_written_bytes"] = sum(got[name][1] for name in members)
        return time.monotonic(), out

    def window(self, phase: str, before: tuple[float, dict[str, int]]) -> dict[str, float]:
        after = self.snapshot()
        out = {f"{phase}_{name}": after[1][name] - before[1][name] for name in after[1]}
        return {f"{phase}_seconds": after[0] - before[0], **out}

    def client(self, scope: int, verb: str, *args: str) -> list[str]:
        replica = int(self.leases[scope][0][-1])
        address = f"{self.address[self.data_name(scope, replica)]}:{NATIVE}"
        config = self._write(f"client-{scope}.yaml", self.client_config(scope))
        return [self.vtop_node, verb, "--client-config", config, "--addr", address, *args]

    def _run_client(self, argv: list[str], timeout: float) -> str:
        try:
            done = subprocess.run(argv, capture_output=True, text=True, timeout=timeout)
        except (OSError, subprocess.SubprocessError) as exc:
            raise ClusterError(f"vtop-node {argv[1]} did not finish: {exc}") from exc
        if done.returncode != 0:
            raise ClusterError(f"vtop-node {argv[1]} exited {done.returncode}: {done.stderr.strip()[-300:]}")
        return done.stdout

    def measure(self, point: dict[str, Any], left: Any) -> dict[str, float]:
        """Both windows of a started cluster. `left()` is how many seconds the point still has."""
        ranges, records, size = point["scale"], point["records"], point["record_bytes"]
        time.sleep(SETTLE_SECONDS)
        self.check_leases()
        before = self.snapshot()
        time.sleep(point["idle_seconds"])
        values = self.window("idle", before)
        self.check_leases()

        shape = ("--batch", str(BATCH), "--value-bytes", str(size))
        produce = ("--records", str(records), "--rate", str(point["rate"]), "--durability", "quorum")
        scopes = range(1, ranges + 1)
        before = self.snapshot()
        with concurrent.futures.ThreadPoolExecutor(ranges) as pool:
            for said in pool.map(
                lambda scope: self._run_client(self.client(scope, "produce", *shape, *produce), left()), scopes
            ):
                if f"acked_total={records} " not in said.splitlines()[-1]:
                    raise ClusterError(f"a producer ended with {said.splitlines()[-1]!r}, not {records} acknowledged")
        # A follower may still be writing the last batch that the other one acknowledged.
        least = self.until("a replica does not hold what was written", 60, lambda: self.replicas_hold(records * size))
        values.update(self.window("load", before))
        # Every node has synced a log by now: a counter still at 0 does not count this node's writes.
        silent = [name for name, written in self.written.items() if written <= 0]
        if silent:
            raise ClusterError(f"io.stat counts no byte written by {', '.join(silent)}: its figures are not measured")
        self.check_leases()
        verified = 0
        for scope in scopes:
            # Contents are compared by sequence, so a record that is missing is found whatever the offsets are; an
            # offset may be taken by a promotion marker, which no reader sees.
            read = (*shape, "--expect-at-least", str(records), "--max-offset-gaps", "16")
            said = self._run_client(self.client(scope, "verify", *read), left())
            verified += int(said.rpartition("verify_done records=")[2].split()[0])
        self.check_running()
        values.update(
            value_bytes=ranges * records * size,
            least_replica_bytes=least,
            verified_records=verified,
            data_disk_bytes=sum(size[0] for size in self.sizes("data-")),
            meta_disk_bytes=sum(size[0] for size in self.sizes("meta-")),
        )
        return values

    def sizes(self, prefix: str) -> list[tuple[int, int]]:
        found = [entry.path for entry in os.scandir(self.work) if entry.is_dir() and entry.name.startswith(prefix)]
        return [disk_size(path) for path in sorted(found)]

    def replicas_hold(self, wanted: int) -> int:
        """The least any replica's files hold, once that is at least `wanted` bytes; else a ClusterError."""
        lengths = [size[1] for size in self.sizes("data-")]
        if len(lengths) != len(self.data) or min(lengths) < wanted:
            raise ClusterError(f"the least of {len(lengths)} replicas holds {min(lengths, default=0)} bytes")
        return min(lengths)
