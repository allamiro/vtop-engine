"""A Docker-free failover cluster, in simulated time, for driving `kafka_compare/failover.py` end to end (#597).

`Lab(...).install(monkeypatch)` replaces what the harness reaches outside Python: `sh` (docker, sudo nsenter, ping),
the JVM client, the producer process and the clock. Everything else is the real code: the selector, the observers'
files, the parsers, the control, the load step, the rows and the run directory. Each stand-in answers in the form
the real tool prints, and the lab keeps the rules a test would otherwise have to assume: a node that is killed stops
running and loses its roles, an epoch grows with every change, a cut drops packets until it is healed, and what the
observers write is what the cluster is at that moment.

Faults of the harness's world are planted with the constructor's flags (see `Lab.__init__`).
"""
from __future__ import annotations

import json
import os
import re
import subprocess

import kafka_compare_stub

from kafka_compare import failover, failover_evidence

START = 1_798_000_000.0
NODES = (1, 2, 3)
RECOVERY_S = 4.0


def listing(inbound: int, outbound: int) -> str:
    """`iptables -nvxL` of both chains, as `partition.heal_script` prints them."""
    rows = []
    for chain, packets, where in (("INPUT", inbound, "!lo    *   "), ("OUTPUT", outbound, "*      !lo ")):
        rows += [f"Chain {chain} (policy ACCEPT 10 packets, 600 bytes)",
                 "    pkts      bytes target     prot opt in     out     source               destination",
                 f"     {packets}     9000 DROP       all  --  {where}    0.0.0.0/0            0.0.0.0/0            "
                 "/* vtop-failover-cut */"]
    return "\n".join(rows) + "\n"


class Clock:
    """The `time` module of failover.py: sleeping moves the lab's time and lets what is due happen."""

    def __init__(self, lab: Lab) -> None:
        self.lab = lab

    def time(self) -> float:
        return self.lab.now

    monotonic = time

    def time_ns(self) -> int:
        return int(self.lab.now * 1e9)

    def sleep(self, seconds: float) -> None:
        self.lab.advance(seconds)


class Lab:
    def __init__(self, *, move: str = "", when: float = 20.0, survives: bool = False, dropped=(120, 80),
                 acked_share: float = 1.0, stall_s: float = 0.0, commit_ms: float = 5.0, kafka_rps: float = 50_000.0,
                 lose: int = 0, bad_verify: bool = False, disk: str = "Stub NVMe, SSD, NVMe, ext4") -> None:
        """`move` happens `when` seconds into the producer's schedule: `leader`, `controller`, `both` (each role to
        another node), `unreadable` (the observers' readings fail) or `observer` (its container stops). A killed node
        `survives`; a cut drops `dropped` packets (in, out); the producer is acknowledged at `acked_share` of its
        rate until the fault, and not at all for `stall_s` from second 40 on; `lose` acknowledged records are missing
        from the read-back, and `bad_verify` makes it fail without saying so."""
        self.move, self.when, self.survives, self.dropped = move, when, survives, dropped
        self.acked_share, self.stall_s, self.commit_ms, self.kafka_rps = acked_share, stall_s, commit_ms, kafka_rps
        self.lose, self.bad_verify, self.disk = lose, bad_verify, disk
        self.now = START
        self.commands: list[list[str]] = []
        self.clients: list[list[str]] = []
        self.faults: list[str] = []
        self.downs: list[str] = []
        self.preflights = 0
        self.base = kafka_compare_stub._fake_sh("")
        self.fresh("kafka")

    # ------------------------------------------------------------------ the cluster

    def fresh(self, system: str) -> None:
        self.system = system
        self.running = dict.fromkeys(NODES, True)
        self.stopped_by = dict.fromkeys(NODES, 0)
        self.leader, self.leader_epoch, self.controller, self.controller_epoch = None, 3, 2, 7
        self.registered: list[int] = []
        self.events: list[tuple[float, object]] = []
        self.changes: list[tuple[float, int, int]] = []
        self.raw = None
        self.observing = self.readable = False
        self.fault_at = None
        self.cut = False
        self.load = None

    def advance(self, seconds: float) -> None:
        end = self.now + max(0.0, seconds)
        while True:
            due = sorted((event for event in self.events if event[0] <= end), key=lambda event: event[0])
            if not due:
                break
            self.events.remove(due[0])
            self.now = max(self.now, due[0][0])
            due[0][1]()
        self.now = end

    def after(self, seconds: float, action) -> None:
        self.events.append((self.now + seconds, action))

    def lead(self, node: int) -> None:
        self.leader, self.leader_epoch = node, self.leader_epoch + 1
        self.changes.append((self.now, node, self.leader_epoch))
        self.tell()

    def elect(self, node: int) -> None:
        self.controller, self.controller_epoch = node, self.controller_epoch + 1
        self.tell()

    def other(self, *nodes: int | None) -> int:
        return next(node for node in NODES if node not in nodes and self.running[node])

    def planted(self) -> None:
        if self.move in ("leader", "both"):
            self.lead(self.other(self.leader))
        if self.move in ("controller", "both"):
            self.elect(self.other(self.controller))
        if self.move == "unreadable":
            self.readable = False
            self.tell()
        if self.move == "observer":
            self.observing = False

    def lose_node(self, node: int) -> None:
        self.fault_at = self.now
        if node == self.leader:
            self.after(3.0, lambda: self.lead(self.other(node, None)))
        if node == self.controller:
            self.after(1.0, lambda: self.elect(self.other(node)))

    # --------------------------------------------------------------- what the observers write

    def tell(self) -> None:
        if not self.observing:
            return
        stamp = int(self.now * 1e6)
        if self.system == "vtop":
            self.append("lease.log", f"{stamp} {failover.NODE_UUID[self.leader]} {self.leader_epoch}"
                        if self.readable else f"{stamp} unreadable")
            self.append("meta.log", f"{stamp} {self.controller} {self.controller_epoch}"
                        if self.readable else f"{stamp} unreadable")
            return
        for node in NODES:
            ok = self.readable and self.running[node]
            for name, leader, epoch, more in (
                    ("metadata.jsonl", self.leader, self.leader_epoch, {"isr": sorted(NODES)}),
                    ("quorum.jsonl", self.controller, self.controller_epoch, {})):
                if name == "quorum.jsonl" and not self.quorum_asked:
                    continue
                line = {"t_us": stamp, "broker": f"kafka-{node}:9092", "ok": ok, "leader": leader if ok else None,
                        "leader_epoch": epoch if ok else None, "error": None if ok else "TimeoutError", **more}
                self.append(name, json.dumps(line, sort_keys=True))

    def append(self, name: str, line: str) -> None:
        with open(os.path.join(self.raw, name), "a") as handle:
            handle.write(line + "\n")

    # ------------------------------------------------------------------------- the load

    def start_load(self, origin: float, total: int, rate: int, batch: int) -> None:
        self.load = {"origin": origin, "total": total, "rate": rate, "batch": batch}
        if self.move and rate > 0:
            self.events.append((origin + self.when, self.planted))

    def acknowledged(self, due: float) -> float:
        """When a record due then is acknowledged: late while the producer is slow, stalled or without a leader."""
        origin = self.load["origin"]
        done = origin + (due - origin) / self.acked_share + self.commit_ms / 1000
        if self.stall_s and origin + 40 <= due < origin + 40 + self.stall_s:
            done = max(done, origin + 40 + self.stall_s)
        if self.fault_at is not None and self.fault_at <= done < self.fault_at + RECOVERY_S:
            done = self.fault_at + RECOVERY_S
        return done

    def acks(self) -> list[tuple[float, int]]:
        """(time, acknowledged total) per batch, once the load is over; the lab's time moves to its end."""
        total, rate, batch, origin = (self.load[key] for key in ("total", "rate", "batch", "origin"))
        ends = [*range(batch, total, batch), total]
        if rate <= 0:
            step = self.commit_ms / 1000 if self.system == "vtop" else batch / self.kafka_rps
            out = [(origin + (index + 1) * step, end) for index, end in enumerate(ends)]
        else:
            self.advance(origin + total / rate + RECOVERY_S - self.now)
            out = [(self.acknowledged(origin + end / rate), end) for end in ends]
        self.advance(out[-1][0] - self.now)
        return out

    def kafka_output(self) -> str:
        lines = [json.dumps({"timestamp": int(self.load["origin"] * 1000), "name": "startup_complete"})]
        done = 0
        for t, end in self.acks():
            lines += [json.dumps({"timestamp": int(t * 1000), "name": "producer_send_success", "key": None,
                                  "value": str(value), "offset": value, "partition": 0, "topic": "bench"})
                      for value in range(done, end)]
            done = end
        lines.append(json.dumps({"timestamp": int(self.now * 1000), "name": "tool_data", "sent": done, "acked": done}))
        return "\n".join(lines) + "\n"

    def vtop_output(self) -> None:
        acks = self.acks()
        epochs = [(self.load["origin"] - 1, None, None), *self.changes]
        for index, (t, node, epoch) in enumerate(epochs, start=1):
            node, epoch = node or self.first_leader, epoch or 3
            self.append("driver.log", f"{int(t * 1e6)} attempt={index} produce holder={failover.NODE_UUID[node]} "
                                      f"epoch={epoch} addr=vtop-{node}:9400 first=0")
        for t, end in acks:
            self.append("acks.log", f"{int(t * 1e6)} {end} 5000")
        self.append("done", "")

    # ------------------------------------------------------------------- docker and sudo

    def sh(self, args, *, check=True, timeout=None, input_text=None, env=None, cwd=None):
        self.commands.append(list(args))
        text = " ".join(args)
        out = self.answer(args, text)
        if out is None:
            return self.base(args, check=check)
        if isinstance(out, RuntimeError):
            if check:
                raise out
            return subprocess.CompletedProcess(args, 1, "", str(out))
        return subprocess.CompletedProcess(args, 0, out, "")

    def answer(self, args, text):
        if args[:2] == ["docker", "compose"]:
            system = "kafka" if "compose.kafka.yml" in text else "vtop"
            if "up" in args:
                self.fresh(system)
            else:
                self.downs.append(system)
            return ""
        if args[:3] == ["docker", "run", "-d"] and failover.OBSERVER in args:
            self.observe(args)
            return "id"
        if args[:3] == ["docker", "run", "-d"] and failover.PRODUCER in args:
            values = dict(part.split("=", 1) for part in args if re.match(r"^[A-Z_]+=", part))
            self.first_leader = self.leader
            self.observe(args)
            self.start_load(int(values["ANCHOR_US"]) / 1e6, int(values["TOTAL"]), int(values["RATE"]),
                            int(values["BATCH"]))
            return "id"
        if "kafka-verifiable-producer.sh" in text:
            total = int(args[args.index("--max-messages") + 1])
            self.start_load(self.now + 2, total, int(args[args.index("--throughput") + 1]), 1)
            return self.kafka_output()
        if args[:2] == ["docker", "wait"]:
            self.vtop_output()
            return "0"
        if "--entrypoint" in args and "vtopctl" in args:
            return self.vtopctl(args)
        if "verify" in args and "vtop-node" in args:
            if self.bad_verify:
                return "verify_error content mismatch"
            records = self.load["total"] - self.lose
            return f"verify_done records={records} next_offset={records} gaps=0 high_watermark={records}"
        if "tar" in args:  # the evidence of a failed read-back
            host = next(part for part in args if part.endswith(":/e")).rsplit(":", 1)[0]
            with open(os.path.join(host, os.path.basename(args[args.index("czf") + 1])), "w") as handle:
                handle.write("an archive")
            return ""
        if args[:2] == ["docker", "inspect"]:
            return self.inspect(args[-1], text)
        if args[:2] in (["docker", "kill"], ["docker", "stop"]) or args[:3] == ["docker", "network", "disconnect"]:
            node = int(args[-1].split("-")[-2])
            self.faults.append(f"{args[1]} {node}")
            if not self.survives:
                if args[1] != "network":
                    self.running[node], self.stopped_by[node] = False, 137 if args[1] == "kill" else 143
                self.lose_node(node)
            return ""
        if args[0] == "sudo":
            return self.enter(args)
        if args[:2] == ["docker", "cp"]:
            with open(args[-1], "w") as handle:
                handle.write("binary")
            return ""
        if "kafka-dump-log.sh" in text:
            return self.metadata_log()
        if args[:2] == ["docker", "exec"] and "leader-epoch-checkpoint" in text:
            return "0\n2\n3 0\n" + "".join(f"{epoch} {3500 + epoch}\n" for _, _, epoch in self.changes)
        if args[:2] == ["docker", "exec"] and "date" in args:
            return str(int((self.now + 0.02) * 1e9))
        if args[:2] == ["docker", "logs"]:
            return "a line about a leader\n"
        return None

    def observe(self, args) -> None:
        self.raw = next(part for part in args if part.endswith(":/out")).rsplit(":", 1)[0]
        self.observing = self.readable = True
        self.quorum_asked = "--quorum-out" in args
        self.tell()

    def inspect(self, name: str, text: str) -> str:
        if name in (failover.PRODUCER, failover.OBSERVER):
            return "true\n" if self.observing else "false\n"
        if "{{.State.Pid}}" in text:
            return "4242\n"
        if "Networks" in text:
            return "{}" if self.fault_at else '{"kc-kafka-bench": {}, "kc-vtop-ha-bench": {}}'
        node = int(name.split("-")[-2])
        return f"{str(self.running[node]).lower()} {self.stopped_by[node]}\n"

    def enter(self, args) -> str:
        assert args[:6] == ["sudo", "-n", "nsenter", "--target", "4242", "--net"]
        if " -A " in args[-1]:
            assert not self.cut, "a node is cut off once"
            self.cut = True
            self.faults.append(f"cut {self.leader}")
            if any(self.dropped):
                self.lose_node(self.leader)
            return ""
        assert self.cut, "a node is healed only when it is cut off"
        self.cut = False
        return listing(*self.dropped)

    def metadata_log(self) -> str:
        def record(ms, kind, **data):
            return (f"| offset: 9 CreateTime: {int(ms)} keySize: 4 valueSize: 30 sequence: -1 headerKeys: [] payload: "
                    + json.dumps({"type": kind, "version": 0, "data": data}))

        lines = [record(START * 1000, "TOPIC_RECORD", name="bench", topicId="tid")]
        lines += [record(t * 1000, "PARTITION_CHANGE_RECORD", partitionId=0, topicId="tid", leader=node)
                  for t, node, _ in self.changes]
        return "\n".join(lines)

    def vtopctl(self, args) -> str:
        if "init" in args or "create-topic" in args:
            return "{}"
        if "register-node" in args:
            uuid = args[args.index("--node-uuid") + 1]
            self.registered.append(int(uuid[-1]))
            self.leader = self.leader or self.registered[0]
            return "{}"
        if "status" in args:
            return json.dumps({"current_leader": self.controller, "current_term": self.controller_epoch})
        if "range-lease" in args:
            return json.dumps({"lease": self.leader and {"holder_node_uuid": failover.NODE_UUID[self.leader],
                                                         "fencing_epoch": self.leader_epoch}})
        assert "transitions" in args, args
        votes = {"kind": "established", "boundary_offset": 41, "votes": 2, "required": 2,
                 "quorum": [{"node_uuid": "b", "offset": 41}, {"node_uuid": "c", "offset": 41}]}
        return json.dumps({"transitions": [
            {"epoch_from": epoch - 1, "epoch_to": epoch, "holder_to": failover.NODE_UUID[node], "outcome": votes}
            for _, node, epoch in self.changes]})

    # -------------------------------------------------------------------- the JVM clients

    def client(self, _system, command, *, timeout, input_text=None, info_logging=False, check=True):
        self.clients.append(list(command))
        text = " ".join(command)
        out = ""
        if "kafka-topics.sh" in text:
            self.leader = (int(command[command.index("--replica-assignment") + 1].split(":")[0])
                           if "--replica-assignment" in command else 1)
        elif "kafka-metadata-quorum.sh" in text:
            out = f"ClusterId: x\nLeaderId:              {self.controller}\nLeaderEpoch:  {self.controller_epoch}\n"
        elif "kafka-console-consumer.sh" in text:
            out = "".join(f"Offset:{n}\t{n}\n" for n in range(self.lose, self.load["total"]))
            if self.bad_verify:
                out += "Offset:999999\tnever-sent\n"
        return subprocess.CompletedProcess(command, 0, out, "")

    def popen(self, command, *args, **kwargs):
        if "docker" not in command[0]:
            return self.real_popen(command, *args, **kwargs)  # git, gzip
        lab, stdout, stderr = self, kwargs["stdout"], kwargs["stderr"]

        class Producer:
            returncode = None

            def poll(self):
                return self.returncode

            def wait(self, timeout=None):
                if self.returncode is None:
                    self.write()
                    self.returncode = 0
                return 0

            def write(self):
                with open(stdout.name, "w") as handle:
                    handle.write(lab.kafka_output())
                stamps = [lab.load["origin"], *([lab.fault_at + 1, lab.fault_at + 4] if lab.fault_at else [])]
                with open(stderr.name, "w") as handle:
                    for stamp in stamps:
                        when = failover.dt.datetime.fromtimestamp(stamp, failover.dt.timezone.utc)
                        handle.write(f"[{when:%Y-%m-%d %H:%M:%S},000] DEBUG [Producer clientId=p] Updated cluster "
                                     "metadata updateVersion 2 to X (org.apache.kafka.clients.Metadata)\n")

        self.start_load(self.now + 2, int(command[command.index("--max-messages") + 1]),
                        int(command[command.index("--throughput") + 1]), 1)
        return Producer()

    # ------------------------------------------------------------------------ installation

    def install(self, monkeypatch, root: str | None = None) -> Lab:
        """Put the lab in the harness's place; with `root`, a whole `failover.main` can run, its files under it."""
        phase1 = failover.phase1
        self.real_popen = subprocess.Popen
        monkeypatch.setattr(failover, "sh", self.sh)
        monkeypatch.setattr(failover, "time", Clock(self))
        monkeypatch.setattr(failover.subprocess, "Popen", self.popen)
        monkeypatch.setattr(failover.platform, "system", lambda: "Linux")
        monkeypatch.setattr(phase1, "client", self.client)
        monkeypatch.setattr(failover, "record_host_noise", lambda *_a: None)
        if root is None:
            return self
        for name in os.listdir(failover.HERE):
            if name not in ("results", "__pycache__"):
                os.symlink(os.path.join(failover.HERE, name), os.path.join(root, name))
        monkeypatch.setattr(failover, "HERE", root)
        monkeypatch.setattr(failover, "RESULTS", os.path.join(root, "results"))
        monkeypatch.setattr(failover, "engine_commit", lambda: "a" * 40)
        monkeypatch.setattr(failover, "ensure_vtop_image", lambda _rebuild: "vtop-bench:stub")
        monkeypatch.setattr(failover, "mint_certs", lambda directory, _image: os.makedirs(directory))
        monkeypatch.setattr(failover.host_noise, "Sampler", _Sampler)
        monkeypatch.setattr(phase1, "sh", self.sh)
        monkeypatch.setattr(phase1, "_observe_kafka", lambda ctx: ctx["env"]["observed"].update(
            kafka_broker_1_config={"min.insync.replicas": "2"}))
        monkeypatch.setattr(phase1, "resolve_host_disk", lambda _given: self.disk)
        monkeypatch.setattr(failover, "observe_kafka_producer_config", lambda *_a: None)

        def preflight(_sh, _image, network="bridge"):
            self.preflights += 1

        monkeypatch.setattr(failover.partition, "preflight", preflight)
        return self


class _Sampler:
    def __init__(self, *_a) -> None:
        self.errors: list[str] = []

    def start(self) -> None:
        pass

    def stop(self) -> None:
        pass


assert failover_evidence.ITEMS  # the lab answers for each of them
