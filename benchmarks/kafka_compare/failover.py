#!/usr/bin/env python3
"""Failover under load, VTOP vs Apache Kafka (#597), on this Docker host.

    python3 benchmarks/kafka_compare/failover.py --profile defaults --rate-from <throughput-run-id>

The matrix is cells: (system, fault, profile, idempotence). Each cell is
attempted until it has --min-ok ok rows (10, #595 rule 7), at most
--max-attempts times (20); a cell that ends below the floor is named, the run
exits 1, and the report refuses it. Within a fault, the systems alternate,
Kafka then VTOP. Each attempt: a fresh three-node cluster, a producer at a
fixed rate with acks=all, the fault 35 s in (5 s warm-up, then the 30 s
"before" window), 60 s more of load, then a read of the whole partition to
check every acknowledged record. One row per attempt in failover.csv, its
ack-rate timeline in timeline.csv.

The offered rate is half of what the slower system sustained in a #596 run on
this host (`--rate-from`, failover_rate.py), or a number given with `--rate`,
which labels the run `manual`. One of the two is required.

A throughput run measures VTOP through its Kafka gateway, which is not the
path driven here. So each system first runs its own cell client unthrottled
(failover_load.py): with --rate-from the rate is lowered to half of what the
slower path carried, and VTOP's batches are spaced at twice a measured commit.

Before any cell, each system runs --control-seconds with nothing injected
(failover_control.py). A failover there means the timeouts are too short for
the host, a rate that is not sustained that the load is too high: the run stops
and exits 1, with no cell measured.

A lost acknowledged record stops the run at once: the row is written, the
ids go to logs/lost-ids.txt, the text of a finding is printed, and the exit
code is 1.

THE TWO CLIENT PATHS DIFFER, and every output says so. A Kafka client cannot
follow a VTOP failover: the gateway is refused on a candidate node, and only a
candidate takes a range over in place (see the report). So:

- Kafka: `kafka-verifiable-producer.sh` (the JVM client from the pinned
  apache/kafka image), bootstrapped at all three brokers, idempotent by
  default, every client timeout at its default;
- VTOP: `vtop-node produce` (the native client), driven by
  vtop/failover-driver.sh, which looks the leader up in the range lease and
  resumes from the acknowledged floor after an early exit.

Faults (#597's names in brackets): kill9_leader [F1] (`docker kill -s
KILL` of the partition leader, only when it is not the controller),
kill9_leader_controller [F1c] (the same, only when it is),
kill9_controller [F2] (the controller, only when it does not lead the
partition), partition_leader [F3] (every packet to and from the node dropped by
iptables, healed after 30 s; or --partition-method network-disconnect),
stop_leader [F4] (`docker stop -t 30`: SIGTERM, Kafka's controlled shutdown /
VTOP's orderly shutdown), kill9_follower [F5] (a node that is
neither). A selection the cluster's roles do not allow is a `refused` row
(failover_stats.select_target); each fresh cluster is started with the leader
where its cell needs it (steer_leader), so that is rare. A repetition whose
fault cannot be shown to have happened (the container still runs, the cut
dropped no packet) is `failed`, never ok. The faulted node is left down (kill, stop)
for the rest of the repetition.

Profiles (profiles.py): `defaults` runs every committed file as it is;
`matched-timeouts` gives both systems one failure-detection budget.
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import platform
import shutil
import subprocess
import sys
import tempfile
import time
from collections import Counter
from collections.abc import Iterable
from typing import Any

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))

from compare_common import environment as cenv  # noqa: E402
from compare_common import hostmeta  # noqa: E402
from kafka_compare import failover_control as control  # noqa: E402
from kafka_compare import failover_evidence as evidence_kinds  # noqa: E402
from kafka_compare import failover_load, failover_plan, failover_rate, host_noise, partition, perftool, profiles, schema  # noqa: E402
from kafka_compare import failover_schema as fschema  # noqa: E402
from kafka_compare import failover_stats as fstats  # noqa: E402
from kafka_compare import run as phase1  # noqa: E402

REPO = phase1.REPO
KAFKA_IMAGE = phase1.KAFKA_IMAGE
PYTHON_IMAGE = "python:3.13-slim@sha256:bf44cdfcb76cd3b41e879bc058fc37ec5872002ccfde7fcb765e218cde0cd79c"
PROFILE = profiles.DEFAULTS
RESULTS = os.path.join(HERE, "results")
TOPIC = "bench"
CLIENT_CPUS = phase1.CLIENT_CPUS
CLIENT_MEMORY = phase1.CLIENT_MEMORY
CLIENT_HEAP = phase1.CLIENT_HEAP

WARMUP_S = 5
PRE_S = 30
POST_S = 60
# The "after" latency window: records due before this long after the fault (and acknowledged at or after it).
LATENCY_AFTER_MS = 30_000
LATENCY_WINDOWS = ("before: acknowledged in the 30 s before the fault; after: acknowledged at or after it and due "
                   "before 30 s after it")
HEAL_AFTER_S = 30
STOP_GRACE_S = 30
BIN_MS = 100
TIMELINE_FROM_MS = -10_000
TIMELINE_TO_MS = 60_000
DRAIN_DEADLINE_S = 240
# The metadata counts (#597 metric 6) cover this long from the fault, as the "after" part of the timeline does.
METADATA_WINDOW_S = 60
# Load past the control's seconds: reading the roles takes a few seconds after the producer's schedule reached the
# window, and a control that watched for less than it was asked to is no result.
CONTROL_MARGIN_S = 15

TOPIC_UUID = "aaaaaaaa-0000-0000-0000-0000000000b1"
RANGE_UUID = "aaaaaaaa-0000-0000-0000-0000000000c1"
NODE_UUID = {n: f"aaaaaaaa-0000-0000-0000-0000000000a{n}" for n in (1, 2, 3)}
# The one client principal the nodes' native plane serves (`principal_id` in vtop/ha-node-*.yaml).
# A node admits a native session only on the certificate issued to that principal, so the clients
# present `client.pem`, minted with this as its CN, and not a node's own certificate.
PRINCIPAL_UUID = "aaaaaaaa-0000-0000-0000-0000000000ce"

SPEC = {
    "kafka": {"compose": "compose.kafka.yml", "project": "kc-kafka", "network": "kc-kafka-bench",
              "container": "kc-kafka-kafka-{n}-1", "alias": "kafka-{n}",
              "bootstrap": "kafka-1:9092,kafka-2:9092,kafka-3:9092"},
    "vtop": {"compose": "compose.vtop-ha.yml", "project": "kc-vtop-ha", "network": "kc-vtop-ha-bench",
             "container": "kc-vtop-ha-vtop-{n}-1", "alias": "vtop-{n}"},
}
PRODUCER_LOG4J = os.path.join(HERE, "client", "failover-log4j2.yaml")
PRODUCER = "kc-fo-producer"
OBSERVER = "kc-fo-observer"
# kafka-verifiable-producer.sh sets retries=0 for itself, which also turns
# idempotence off: every batch in flight at a fault would fail at once, which
# is not how a Kafka producer behaves with the client's defaults. Both are put
# back to the client defaults (found in the trial run, where 65 records failed
# with "Disconnected from node 3" the instant the leader died).
KAFKA_PRODUCER_PROPS = ("retries=2147483647", "enable.idempotence=true")
# The idempotence-off cells (#597 metric 5) put retries back too, and turn only idempotence off.
KAFKA_PRODUCER_PROPS_IDEMPOTENCE_OFF = ("retries=2147483647", "enable.idempotence=false")

log = phase1.log
sh = phase1.sh
utc_now = phase1.utc_now


class Refused(Exception):
    """The repetition could not run as specified; the message goes in `note`."""


class FaultNotReached(RuntimeError):
    """The fault did not happen as asked, so what was measured is not its result: a failed repetition."""


class AcknowledgedLoss(Exception):
    """A read-back found acknowledged records missing: the run stops here (#597 plan D11)."""


class Incomplete(Exception):
    """The producer did not acknowledge every record it was asked to send, or was behind its schedule before the
    fault: a failed repetition, whose latencies and gaps are not a measurement of the fault."""


def check_complete(row: dict[str, Any], producer_finished: bool, how: str) -> None:
    """Refuse to summarise a repetition whose producer did not finish, or finished short.

    A producer stopped at the drain deadline leaves its last outage unresolved
    (no acknowledgement ends the gap) and its unsent records out of the latency
    percentiles, so the numbers would describe a better run than the one that
    happened. The read-back still ran and stays in the row.
    """
    acked, target = row.get("records_acked"), row["records_target"]
    if not producer_finished or acked != target:
        raise Incomplete(f"producer incomplete ({how}): {acked} of {target} records acknowledged")


# ----------------------------------------------------------------------- environment


def check_equal_limits() -> dict[str, str]:
    kafka = phase1._compose_limits(os.path.join(HERE, "compose.kafka.yml"))
    vtop = phase1._compose_limits(os.path.join(HERE, "compose.vtop-ha.yml"))
    if kafka != vtop:
        raise SystemExit(f"per-node limits differ (rule 1): kafka {kafka} vs vtop {vtop}")
    return kafka


def engine_commit() -> str:
    """The last commit that changed what the VTOP image is built from (or VTOP_ENGINE_REF, checked against
    the checkout): the image is tagged by it, so documentation and harness commits do not force a rebuild."""
    return cenv.engine_commit()


def ensure_vtop_image(rebuild: bool) -> str:
    dirty = phase1.dirty_build_inputs()
    if dirty:
        raise SystemExit(f"the engine's build inputs differ from HEAD ({'; '.join(dirty[:5])}): "
                         "commit or stash them, so the image benchmarked is the commit recorded")
    image = f"vtop-bench:{engine_commit()[:12]}"
    exists = sh(["docker", "image", "inspect", image], check=False).returncode == 0
    if rebuild or not exists:
        log(f"building {image} from docker/Dockerfile")
        sh(["docker", "build", "-f", os.path.join(REPO, "docker", "Dockerfile"), "-t", image, REPO], timeout=3600)
    return image


def capture_environment(run_id: str, matrix: dict, vtop_image: str, limits: dict, disk: str,
                        profile: profiles.Profile | None = None, overrides: dict | None = None) -> dict:
    profile = profile or profiles.render(PROFILE)
    env = phase1.capture_environment(run_id, matrix, vtop_image, limits, disk)
    c = env["comparable"]
    c["vtop_commit"] = engine_commit()
    c["harness_commit"] = phase1.git("rev-parse", "HEAD")
    c["profile"] = profile.name
    # The timeout table that ran (profiles.py), so two runs under different tables never share a fingerprint.
    c["profile_params"] = profiles.params(profile)
    # Which records each latency window holds (#597); a run without the key selected both by intended send time.
    c["latency_windows"] = LATENCY_WINDOWS
    # The HA cluster has no `group_commit:` axis (#752); the throughput run's record of one is not its own.
    c.pop("vtop_group_commit", None)
    # Whether a container's timestamps are the host's own (a new run on native Linux) or moved by a probed offset.
    c["clock"] = "shared" if shared_clock({"env": env}) else "probed"
    if matrix.get("partition_method"):
        c["partition_method"] = matrix["partition_method"]
    c["client"] = "kafka-verifiable-producer (JVM) vs vtop-node produce (native); NOT the same client path"
    c["client_kafka"] = f"kafka-verifiable-producer.sh {KAFKA_IMAGE.split('@')[0].split(':')[-1]} (JVM)"
    c["client_vtop"] = "vtop-node produce (native protocol, TLS) via vtop/failover-driver.sh"
    c["observer_image"] = PYTHON_IMAGE
    # The two transports differ, and reconnect timings carry it: every VTOP
    # plane is mutual TLS (promotion is refused on a plaintext replica plane),
    # Kafka's listeners are PLAINTEXT as compose.kafka.yml ships them.
    c["transport"] = "Kafka: PLAINTEXT on every listener; VTOP: mutual TLS on every plane"
    # How `vtop-node produce --rate` paces a batch: it goes out once its LAST
    # record is due (#613 review), so no record leaves before its schedule.
    c["vtop_pacing"] = "last-record-due"
    # Where its ack log stamps an acknowledgement: on the answer, before the
    # acked-floor file's fsync (#613 review), not after it.
    c["vtop_ack_stamp"] = "on-answer"
    c["producer_props"] = ["acks=all (--acks -1)", *KAFKA_PRODUCER_PROPS, *profiles.kafka_client_properties(profile),
                           "every other producer setting at the client default"]
    if matrix.get("idempotence_off"):
        c["producer_props_idempotence_off"] = list(KAFKA_PRODUCER_PROPS_IDEMPOTENCE_OFF)
    c.pop("consumer_props", None)
    env["kind"] = "failover"
    env["label"] = cenv.host_label(c.get("docker_platform", ""))
    env.pop("harness_commit", None)  # recorded in `comparable` for this kind, as shipped
    env["configs"] = {
        "kafka_compose": phase1._read(os.path.join(HERE, "compose.kafka.yml")),
        "vtop_compose": phase1._read(os.path.join(HERE, "compose.vtop-ha.yml")),
        **{f"vtop_node_{n}": phase1._read(os.path.join(HERE, "vtop", f"ha-node-{n}.yaml")) for n in (1, 2, 3)},
        "vtop_driver": phase1._read(os.path.join(HERE, "vtop", "failover-driver.sh")),
        "kafka_producer_log4j2": phase1._read(PRODUCER_LOG4J),
        # What a profile layered over the committed files (none under `defaults`).
        **{f"profile_{name}": text for name, text in sorted((overrides or {}).items())},
    }
    lease = profiles.effective_vtop_lease(profile)
    lease_source = ("binary defaults (crates/vtop-node/src/config.rs), no override in vtop/ha-node-*.yaml"
                    if not profiles.vtop_lease(profile) else
                    f"profile {profile.name} (profiles.py), written under data.lease in each node's config")
    driver_timeout = int(profiles.vtop_driver_env(profile).get("REQUEST_TIMEOUT_MS", 30000))
    driver_source = ("vtop/failover-driver.sh, set to the JVM client's request.timeout.ms and retry.backoff.ms "
                     "defaults" if driver_timeout == 30000 else
                     f"profile {profile.name} (profiles.py): request timeout B; back-off the driver's default")
    env["timeouts"] = {
        "kafka_client": "request.timeout.ms, delivery.timeout.ms, retry.backoff.ms, metadata.max.age.ms: see "
                        "observed.kafka_producer_config (the client's own dump)",
        "kafka_broker": "broker.session.timeout.ms, replica.lag.time.max.ms: see observed.kafka_broker_1_config",
        "vtop_lease": {**lease, "source": lease_source},
        "vtop_raft": {"election_timeout_min_ms": 300, "election_timeout_max_ms": 600, "heartbeat_interval_ms": 60,
                      "source": "binary defaults"},
        "vtop_driver": {"request_timeout_ms": driver_timeout, "backoff_ms": 100,
                        "connect_timeout_ms": 10_000, "voter_timeout_ms": 500,
                        "source": driver_source + "; connect timeout: the JVM client's "
                                                  "socket.connection.setup.timeout.ms default"},
        "vtop_lease_observer": {"poll_ms": 100,
                                "source": "vtop/failover-driver.sh LEASE_POLL_SECONDS: the lease observer, which "
                                          "feeds only the time to new leader, never the producer"},
        "kafka_observer_poll_ms": 100,
    }
    return env


# --------------------------------------------------------------------------- clusters


def compose_files(system: str, ctx: dict) -> list[str]:
    """`-f` arguments: the committed compose file, then the profile's override when it has one."""
    files = ["-f", os.path.join(HERE, SPEC[system]["compose"])]
    override = (ctx.get("overrides") or {}).get(system)
    if override:
        files += ["-f", override]
    return files


def compose(system: str, *args: str, ctx: dict, timeout: float = 600) -> subprocess.CompletedProcess:
    return sh(["docker", "compose", *compose_files(system, ctx), *args],
              env={"VTOP_IMAGE": ctx["vtop_image"], "KAFKA_IMAGE": KAFKA_IMAGE, "VTOP_TLS_DIR": ctx["certs"]},
              timeout=timeout, cwd=HERE)


def write_profile_overrides(profile: profiles.Profile, directory: str) -> dict[str, str]:
    """Render the profile's compose overrides (and VTOP's node configs) under `directory`; returns
    {system: override path} for the systems it changes, so `defaults` returns {} and writes nothing."""
    out: dict[str, str] = {}
    node_configs = {}
    if profiles.vtop_lease(profile):
        os.makedirs(directory, exist_ok=True)
        for n in (1, 2, 3):
            path = os.path.join(directory, f"ha-node-{n}.yaml")
            with open(path, "w") as handle:
                handle.write(profiles.vtop_node_config(phase1._read(os.path.join(HERE, "vtop", f"ha-node-{n}.yaml")),
                                                       profile))
            node_configs[n] = path
    for system in SPEC:
        override = profiles.compose_override(system, profile, node_configs or None)
        if override is None:
            continue
        os.makedirs(directory, exist_ok=True)
        path = os.path.join(directory, f"compose.{system}.profile.json")
        with open(path, "w") as handle:
            json.dump(override, handle, indent=2, sort_keys=True)  # JSON is YAML: compose reads it as is
        out[system] = path
    return out


def remove_helpers() -> None:
    for name in (PRODUCER, OBSERVER):
        sh(["docker", "rm", "-f", name], check=False)


def cluster_down(system: str, ctx: dict) -> None:
    remove_helpers()
    compose(system, "down", "-v", "--remove-orphans", ctx=ctx)


def container(system: str, node: int) -> str:
    return SPEC[system]["container"].format(n=node)


def vtop_tool(ctx: dict, raw: str, *args: str, entrypoint: str = "vtopctl", timeout: float = 60,
              check: bool = False) -> subprocess.CompletedProcess:
    return sh(["docker", "run", "--rm", "--network", SPEC["vtop"]["network"], "-v", f"{ctx['certs']}:/etc/vtop/tls:ro",
               "-v", f"{raw}:/out", "--entrypoint", entrypoint, ctx["vtop_image"], *args], timeout=timeout,
              check=check)


def write_admin_configs(raw: str) -> None:
    for n in (1, 2, 3):
        with open(os.path.join(raw, f"admin-{n}.yaml"), "w") as handle:
            handle.write(f'endpoint: "vtop-{n}:9200"\nserver_name: "localhost"\nca_cert: /etc/vtop/tls/ca.pem\n'
                         "client_cert: /etc/vtop/tls/admin.pem\nclient_key: /etc/vtop/tls/admin-key.pem\n")


def vtop_meta(ctx: dict, raw: str, *args: str) -> dict:
    """One `vtopctl meta` call, tried at each voter in turn; the first JSON answer."""
    last = ""
    for n in (1, 2, 3):
        done = vtop_tool(ctx, raw, "--json", "meta", *args, "--config", f"/out/admin-{n}.yaml", timeout=30)
        if done.returncode == 0:
            try:
                return json.loads(done.stdout)
            except json.JSONDecodeError:
                last = done.stdout[-300:]
                continue
        last = (done.stderr or done.stdout).strip()[-300:]
    raise RuntimeError(f"vtopctl meta {' '.join(args[:2])} answered at no voter: {last}")


def vtop_lease(ctx: dict, raw: str) -> tuple[str, int] | None:
    answer = vtop_meta(ctx, raw, "range-lease", "--topic-uuid", TOPIC_UUID, "--range-uuid", RANGE_UUID)
    lease = answer.get("lease")
    if not lease:
        return None
    return lease["holder_node_uuid"], int(lease["fencing_epoch"])


def vtop_roles(ctx: dict, raw: str) -> control.Roles:
    """Who holds the range and who leads the metadata group now, each with its epoch; None for what no voter
    answered."""
    try:
        lease = vtop_lease(ctx, raw)
        leader, epoch = (int(lease[0][-1]), lease[1]) if lease else (None, None)
    except (RuntimeError, subprocess.TimeoutExpired, KeyError, ValueError, TypeError):
        leader = epoch = None
    try:
        status = vtop_meta(ctx, raw, "status")
        meta, term = status.get("current_leader"), status.get("current_term")
    except (RuntimeError, subprocess.TimeoutExpired):
        meta = term = None
    return control.Roles(leader, epoch, None if meta is None else int(meta), None if term is None else int(term))


def vtop_roles_seen(raw: str) -> control.Roles:
    """The roles as the driver's two observers last saw them, from the files they write: no request, no delay. None
    for a role whose last reading failed, and for both once the container the observers run in has stopped."""
    if not container_running(PRODUCER):
        return control.Roles(None, None, None, None)
    lease, meta = (fstats.lease_holder_at(_lines(os.path.join(raw, name)), float("inf"))
                   for name in ("lease.log", "meta.log"))
    return control.Roles(*((int(lease[0][-1]), lease[1]) if lease else (None, None)),
                         *((int(meta[0]), meta[1]) if meta else (None, None)))


def _lines(path: str) -> list[str]:
    """The complete lines of a file another process is writing; none when it is not there yet."""
    if not os.path.exists(path):
        return []
    with open(path) as handle:
        return [line for line in handle if line.endswith("\n")]


def container_running(name: str) -> bool:
    return sh(["docker", "inspect", "--format", "{{.State.Running}}", name], check=False).stdout.strip() == "true"


def vtop_wait_lease(ctx: dict, raw: str, seconds: float) -> tuple[str, int] | None:
    deadline = time.monotonic() + seconds
    while True:
        try:
            lease = vtop_lease(ctx, raw)
        except RuntimeError:
            lease = None
        if lease or time.monotonic() > deadline:
            return lease
        time.sleep(0.5)


def vtop_up(ctx: dict, raw: str, fault: str = "") -> tuple[int, int]:
    """A fresh co-located cluster, its metadata group initialised, the topic created and the
    three nodes registered; returns (leader node, its epoch) once a candidate holds the range.

    Metadata grants the range only to a registered node, so when `fault` needs the leader in a role
    (`failover_stats.steer_leader`) that node is registered first and the others once it holds the lease."""
    cluster_down("vtop", ctx)
    compose("vtop", "up", "-d", ctx=ctx, timeout=300)
    write_admin_configs(raw)
    deadline = time.monotonic() + 60
    while True:
        done = vtop_tool(ctx, raw, "--json", "meta", "init", "--members", "1,2,3", "--config", "/out/admin-1.yaml")
        if done.returncode == 0:
            break
        if time.monotonic() > deadline:
            raise Refused(f"metadata init never succeeded: {(done.stderr or done.stdout).strip()[-300:]}")
        time.sleep(1)
    deadline = time.monotonic() + 60
    while True:
        try:
            meta_leader = vtop_meta(ctx, raw, "status").get("current_leader")
            if meta_leader:
                break
        except RuntimeError:
            pass
        if time.monotonic() > deadline:
            raise Refused("no metadata leader within 60 s of init")
        time.sleep(0.5)
    vtop_meta(ctx, raw, "create-topic", "--name", TOPIC, "--topic-uuid", TOPIC_UUID, "--root-range-uuid", RANGE_UUID)
    first = fstats.steer_leader(fault, int(meta_leader))
    order = [1, 2, 3] if first is None else [first, *(n for n in (1, 2, 3) if n != first)]
    for n in order:
        vtop_meta(ctx, raw, "register-node", "--node-uuid", NODE_UUID[n], "--addr", f"vtop-{n}:9400")
        if n == first:
            # Not granted in time: the others are registered anyway, and the selector judges who leads.
            vtop_wait_lease(ctx, raw, 30)
    lease = vtop_wait_lease(ctx, raw, 90)
    if lease is None:
        raise Refused("no candidate acquired the range within 90 s of registration")
    holder, epoch = lease
    return int(holder[-1]), epoch


def kafka_up(ctx: dict, fault: str = "") -> None:
    """A fresh cluster and its topic. When `fault` needs the leader in a role (`failover_stats.steer_leader`), the
    topic is created with that broker as its preferred replica; otherwise the controller assigns it."""
    cluster_down("kafka", ctx)
    compose("kafka", "up", "-d", "--wait", "--wait-timeout", "300", ctx=ctx, timeout=400)
    first = fstats.steer_leader(fault, kafka_controller()) if fault in fstats.SELECTED_FAULTS else None
    layout = (["--partitions", "1", "--replication-factor", "3"] if first is None else
              ["--replica-assignment", ":".join(str(n) for n in [first, *(n for n in (1, 2, 3) if n != first)])])
    phase1.client("kafka", ["/opt/kafka/bin/kafka-topics.sh", "--bootstrap-server", "kafka-1:9092", "--create",
                            "--topic", TOPIC, *layout, "--config", "min.insync.replicas=2"], timeout=120)


def start_kafka_observer(raw: str) -> None:
    sh(["docker", "run", "-d", "--name", OBSERVER, "--network", SPEC["kafka"]["network"], "-v", f"{raw}:/out",
        "-v", f"{os.path.join(HERE, 'metadata_probe.py')}:/probe.py:ro", PYTHON_IMAGE, "python3", "/probe.py",
        "--brokers", SPEC["kafka"]["bootstrap"], "--topic", TOPIC, "--out", "/out/metadata.jsonl",
        "--stop-file", "/out/stop", "--interval", "0.1", "--quorum-out", "/out/quorum.jsonl"])


def broker_views(raw: str, name: str = "metadata.jsonl") -> dict[str, dict]:
    """Each broker's newest line in the probe's log: what it answers now, since the probe writes only changes."""
    latest: dict[str, dict] = {}
    for line in _lines(os.path.join(raw, name)):
        event = json.loads(line)
        latest[event["broker"]] = event
    return latest


def kafka_leader_now(raw: str, name: str = "metadata.jsonl") -> tuple[int | None, int | None]:
    """(leader, leader epoch) at the highest epoch any answering broker names, or (None, None); of the metadata
    quorum when `name` is quorum.jsonl."""
    views = [(e["leader_epoch"], e["leader"]) for e in broker_views(raw, name).values()
             if e.get("ok") and e.get("leader") is not None and e["leader"] >= 0 and e.get("leader_epoch") is not None]
    return (max(views)[1], max(views)[0]) if views else (None, None)


def kafka_roles_seen(raw: str) -> control.Roles:
    """The roles as the brokers last answered the probe, from the files it writes; all None once it has stopped, whose
    last lines are not what the brokers say now."""
    if not container_running(OBSERVER):
        return control.Roles(None, None, None, None)
    return control.Roles(*kafka_leader_now(raw), *kafka_leader_now(raw, "quorum.jsonl"))


def kafka_settled_leader(raw: str, timeout: float = 60) -> int:
    """The leader all three brokers name, with all three replicas in the ISR."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        latest = broker_views(raw)
        views = {(e.get("leader"), tuple(e.get("isr") or ())) for e in latest.values() if e.get("ok")}
        if len(latest) == 3 and all(e.get("ok") for e in latest.values()) and len(views) == 1:
            leader, isr = views.pop()
            if leader is not None and leader >= 0 and len(isr) == 3:
                return leader
        time.sleep(0.2)
    raise Refused(f"the brokers never agreed on a leader with a full ISR within {timeout:.0f} s")


def kafka_controller() -> int | None:
    """The active controller from the metadata quorum, or None when the tool does not name one."""
    done = phase1.client("kafka", ["/opt/kafka/bin/kafka-metadata-quorum.sh", "--bootstrap-server",
                                   SPEC["kafka"]["bootstrap"], "describe", "--status"], timeout=120, check=False)
    for line in done.stdout.splitlines():
        key, _, value = line.partition(":")
        if key == "LeaderId" and value.strip().isdigit():
            return int(value)
    return None


def shared_clock(ctx: dict) -> bool:
    """Whether the containers read the host's own clock: a Linux daemon without Docker Desktop's VM. The probe below
    would then measure only its own delay (17 to 31 ms on the first hosts) and shift every time by it."""
    platform_name = ((ctx.get("env") or {}).get("comparable") or {}).get("docker_platform") or ""
    return platform.system() == "Linux" and "Desktop" not in platform_name


def read_clock(ctx: dict, name: str) -> tuple[float, float]:
    """(offset, half-width) in ms from the host's clock to the containers': none when it is one clock."""
    return (0.0, 0.0) if shared_clock(ctx) else clock_probe(name)


def clock_probe(name: str) -> tuple[float, float]:
    samples = []
    for _ in range(7):
        before = time.time_ns()
        done = sh(["docker", "exec", name, "date", "+%s%N"], check=False)
        after = time.time_ns()
        if done.returncode == 0 and done.stdout.strip().isdigit():
            samples.append((before, int(done.stdout.strip()), after))
    return fstats.clock_offset(samples)


def inject(system: str, fault: str, node: int, cut_pid: int | None = None) -> float:
    """Apply the fault to `node`; returns its host-clock start in unix ms. A partition drops packets in the
    namespace of `cut_pid` (`cut_target`, looked up beforehand), or takes the network away when it is None."""
    name = container(system, node)
    started = time.time_ns() / 1e6
    # Every kill: the selector has already chosen which node (leader, controller, follower) the cell's fault hits.
    if fault in ("kill9_leader", "kill9_leader_controller", "kill9_controller", "kill9_follower"):
        sh(["docker", "kill", "--signal", "KILL", name])
    elif fault == "stop_leader":
        sh(["docker", "stop", "-t", str(STOP_GRACE_S), name], timeout=STOP_GRACE_S + 60)
    elif fault == "partition_leader" and cut_pid is not None:
        partition.cut(sh, cut_pid)
    elif fault == "partition_leader":
        sh(["docker", "network", "disconnect", SPEC[system]["network"], name])
    else:
        raise ValueError(fault)
    return started


def cut_target(ctx: dict, system: str, fault: str, node: int) -> int | None:
    """The process whose network namespace a packet-dropping partition cuts, or None for any other fault."""
    if fault != "partition_leader" or ctx.get("partition_method") != partition.IPTABLES:
        return None
    return partition.container_pid(sh, container(system, node))


def confirm_fault(system: str, fault: str, node: int) -> None:
    """After a kill or a stop: the container is down, and a stop ended before Docker's SIGKILL."""
    if fault == "partition_leader":
        return  # judged when it is healed
    name = container(system, node)
    state = ""
    for _ in range(25):
        state = sh(["docker", "inspect", "--format", "{{.State.Running}} {{.State.ExitCode}}", name],
                   check=False).stdout.strip()
        if state.startswith("false"):
            break
        time.sleep(0.2)
    else:
        raise FaultNotReached(f"fault not reached: {name} is not stopped after {fault} "
                              f"(docker inspect: {state or 'no answer'})")
    if fault == "stop_leader" and state.split()[-1] == "137":
        raise FaultNotReached(f"fault not reached: {name} did not stop within {STOP_GRACE_S} s of SIGTERM and Docker "
                              "killed it, so this is a kill, not an orderly stop")


def heal(system: str, node: int, cut_pid: int | None = None) -> None:
    """End the partition; FaultNotReached when the cut had not cut anything."""
    if cut_pid is not None:
        try:
            counts = partition.heal(sh, cut_pid)
        except partition.NotCut as exc:
            raise FaultNotReached(str(exc)) from exc
        log(f"{system} node {node}: partition healed; packets dropped {counts}")
        return
    attached = sh(["docker", "inspect", "--format", "{{json .NetworkSettings.Networks}}", container(system, node)],
                  check=False).stdout
    if SPEC[system]["network"] in attached:
        raise FaultNotReached(f"fault not reached: {container(system, node)} was still on its network when the "
                              "partition was to be healed")
    sh(["docker", "network", "connect", "--alias", SPEC[system]["alias"].format(n=node), SPEC[system]["network"],
        container(system, node)])


def save_node_logs(system: str, logs: str, full: bool) -> None:
    """Each node's log: whole when `full` (a VTOP run whose read-back failed), else the lines
    that tell the failover story plus the tail."""
    keep = ("role", "lease", "promot", "fence", "boundary", "ready", "shutdown", "WARN", "ERROR", "leader",
            "Leader", "ISR", "isr", "elect", "Fenc", "Shutting down", "controlled")
    for n in (1, 2, 3):
        done = sh(["docker", "logs", "-t", container(system, n)], check=False)
        text = (done.stdout + done.stderr).splitlines()
        if not full:
            # Raft's per-heartbeat replication errors to a dead peer (two a
            # second, each several lines) would push the promotion lines out
            # of any window; they say nothing the role lines do not.
            picked = [line for line in text if any(word in line for word in keep)
                      and "openraft::replication" not in line and "replication_handler" not in line]
            text = picked[-600:] + ["--- tail ---"] + text[-40:]
        with open(os.path.join(logs, f"node-{n}.log"), "w") as handle:
            handle.write("\n".join(text) + "\n")


class EvidenceKept(Exception):
    """A failed read-back's node volumes could not be archived, so they are left in place
    and the run stops: the next repetition's `down -v` would destroy them."""


def save_vtop_evidence(ctx: dict, raw: str, evidence: str) -> list[str]:
    """Everything a VTOP run with a failed read-back left: raw client data and each node's
    volume. Returns the volumes whose archive is missing or empty (none when all were saved).

    Every volume is marked kept (`ctx["kept_volumes"]`) BEFORE any of this runs, and a mark
    is cleared only once that volume's archive is verified. So an exception, the archiver's
    timeout or an interrupt anywhere in here leaves the marks set, and nothing tears the
    volumes down (#613 review): `run_rep` and `main` skip `down -v` while any mark is set.
    """
    volumes = [f"{SPEC['vtop']['project']}_vtop-{n}-data" for n in (1, 2, 3)]
    ctx["kept_volumes"] = [f"{volume} (not archived yet)" for volume in volumes]
    os.makedirs(evidence, exist_ok=True)
    # The archiver runs as the image's user (vtop, uid 10001). On a native Linux
    # daemon a host-owned 0755 directory is not writable by it, so the archive
    # would fail and the volumes then be removed (#613 review); same as `raw`.
    os.chmod(evidence, 0o777)
    for name in os.listdir(raw):
        path = os.path.join(raw, name)
        if os.path.isfile(path):
            shutil.copy2(path, evidence)
    failed = []
    for n, volume in enumerate(volumes, start=1):
        archive = os.path.join(evidence, f"vtop-{n}-volume.tgz")
        done = sh(["docker", "run", "--rm", "-v", f"{volume}:/d:ro", "-v", f"{evidence}:/e", "--entrypoint", "tar",
                   ctx["vtop_image"], "czf", f"/e/vtop-{n}-volume.tgz", "-C", "/d", "."], check=False, timeout=600)
        if done.returncode != 0 or not os.path.isfile(archive) or os.path.getsize(archive) == 0:
            failed.append(f"{volume} (tar exit {done.returncode}: {(done.stderr or '').strip()[-200:]})")
    # Only now, with every archive checked, do the marks drop to what was not saved.
    ctx["kept_volumes"] = failed
    return failed


# ------------------------------------------------------------------------ repetitions


def base_row(ctx: dict, system: str, fault: str, rep: int, idempotence: str = "on") -> dict[str, Any]:
    c = ctx["env"]["comparable"]
    profile = ctx.get("profile") or profiles.render(PROFILE)
    return {"run_id": ctx["run_id"], "env_fingerprint": ctx["fingerprint"], "vtop_commit": c["vtop_commit"],
            "kafka_image": KAFKA_IMAGE, "profile": profile.name, "system": system,
            "client_path": fschema.CLIENT_PATHS[system], "fault": fault, "repetition": rep,
            "offered_rate": ctx["rate"], "records_target": ctx["total"], "started_at": utc_now(),
            "idempotence": idempotence, "profile_params_hash": profiles.params_hash(profile),
            "rate_source": ctx.get("rate_source", "manual")}


def select(row: dict[str, Any], fault: str, leader: int, controller: int | None) -> int:
    """Record the roles and the node `fault` hits in the row; a selection the roles do not allow is Refused."""
    row.update(leader_node=leader, controller_node=controller,
               leader_was_controller=None if controller is None else controller == leader)
    if fault == control.NO_FAULT:
        return leader
    selection = fstats.select_target(fault, leader, controller)
    if selection.target is None:
        row["selector_note"] = selection.note
        raise Refused(selection.note)
    row["faulted_node"] = selection.target
    return selection.target


def recheck(row: dict[str, Any], what: str, before: int | None, now: int | None) -> None:
    """Refuse the repetition when the role its cell was selected by has moved, or cannot be read, since."""
    if now == before:
        return
    seen = "could not be read" if now is None else f"is now node {now}"
    row["selector_note"] = (f"selector: the {what} was node {before} when the cell's node was chosen and {seen} just "
                            "before the fault; nothing was injected")
    raise Refused(row["selector_note"])


def roles_at_fault(system: str, raw: str, fault: str, row: dict[str, Any]) -> control.Roles:
    """The roles as the observers have them the moment before the injection, held to the ones the node was chosen by.

    The leader is read every 0.1 s and the controller every 0.5 s, each answer waited for up to 0.5 s, so a move in
    the last second before the fault can still be missed. A fault that hits the leader whatever the controller is
    (F3, F4) publishes the controller of this moment rather than refusing on it."""
    now = kafka_roles_seen(raw) if system == "kafka" else vtop_roles_seen(raw)
    recheck(row, "partition leader", row["leader_node"], now.leader)
    if fault in fstats.SELECTED_FAULTS:
        recheck(row, "controller", row["controller_node"], now.controller)
    else:
        row.update(controller_node=now.controller,
                   leader_was_controller=None if now.controller is None else now.controller == now.leader)
    return now


def watch_without_fault(ctx: dict, roles) -> float:
    """The control's counterpart of a fault: read the roles and say on the log what is being watched, by which
    names, so that a failover can be planted from outside to prove the control sees one."""
    before = roles()
    ctx["control_window"] = {"before": before, "from": time.time()}
    log(f"control: watching for at least {ctx['post_s']} s with nothing injected: {before}")
    return time.time_ns() / 1e6


def end_watch(ctx: dict, roles) -> None:
    ctx["control_window"]["to"] = time.time()
    ctx["control_window"]["after"] = roles()


def wait_until(t_unix_s: float) -> None:
    delay = t_unix_s - time.time()
    if delay > 0:
        time.sleep(delay)


def producer_properties(idempotence: str = "on", profile: profiles.Profile | None = None) -> list[str]:
    """The JVM producer's --command-config lines: the harness's own, then the profile's (none under defaults)."""
    own = KAFKA_PRODUCER_PROPS if idempotence == "on" else KAFKA_PRODUCER_PROPS_IDEMPOTENCE_OFF
    return [*own, *profiles.kafka_client_properties(profile or profiles.render(PROFILE))]


def write_producer_properties(raw: str, idempotence: str = "on", profile: profiles.Profile | None = None) -> None:
    with open(os.path.join(raw, "producer.properties"), "w") as handle:
        handle.write("".join(f"{line}\n" for line in producer_properties(idempotence, profile)))


def verifiable_producer(raw: str, *args: str, info_logging: bool = False, name: str = PRODUCER) -> list[str]:
    env = ["-e", f"KAFKA_HEAP_OPTS={CLIENT_HEAP}"]
    if info_logging:
        env += ["-e", "KAFKA_LOG4J_OPTS=-Dlog4j2.configurationFile=/opt/kafka/config/log4j2.yaml"]
    else:
        env += ["-e", "KAFKA_LOG4J_OPTS=-Dlog4j2.configurationFile=/failover-log4j2.yaml",
                "-v", f"{PRODUCER_LOG4J}:/failover-log4j2.yaml:ro"]
    return ["docker", "run", "--rm", "--name", name, "--network", SPEC["kafka"]["network"], "--cpus", CLIENT_CPUS,
            "--memory", CLIENT_MEMORY, *env, "-v", f"{raw}:/out", KAFKA_IMAGE,
            "/opt/kafka/bin/kafka-verifiable-producer.sh", "--bootstrap-server", SPEC["kafka"]["bootstrap"],
            "--topic", TOPIC, "--acks", "-1", "--command-config", "/out/producer.properties", *args]


def run_kafka(ctx: dict, fault: str, raw: str, logs: str, row: dict) -> tuple[list, dict]:
    kafka_up(ctx, fault)
    post_s = ctx.get("post_s", POST_S)
    idempotence = row.get("idempotence", "on")
    write_producer_properties(raw, idempotence, ctx.get("profile"))
    if "kafka_broker_1_config" not in ctx["env"]["observed"]:
        phase1._observe_kafka({"env": ctx["env"]})
        observe_kafka_producer_config(ctx, raw)
    start_kafka_observer(raw)
    leader = kafka_settled_leader(raw)
    target = select(row, fault, leader, kafka_controller())
    out_path = os.path.join(raw, "producer.out")
    err_path = os.path.join(raw, "producer.err")
    command = verifiable_producer(raw, "--throughput", str(ctx["rate"]), "--max-messages", str(ctx["total"]))
    stopped = False
    with open(out_path, "w") as out, open(err_path, "w") as err:
        producer = subprocess.Popen(command, stdout=out, stderr=err)
    launched = time.time()
    fault_at = launched + 2 + WARMUP_S + PRE_S  # ~2 s of JVM start before the schedule's origin
    try:
        wait_until(fault_at - 3)
        row["clock_offset_ms"], row["clock_uncertainty_ms"] = read_clock(ctx, OBSERVER)
        wait_until(fault_at)
        if fault == control.NO_FAULT:
            fault_ms = watch_without_fault(ctx, lambda: kafka_roles_seen(raw))
        else:
            old_epoch = roles_at_fault("kafka", raw, fault, row).leader_epoch
            cut_pid = cut_target(ctx, "kafka", fault, target)
            fault_ms = inject("kafka", fault, target, cut_pid)
            confirm_fault("kafka", fault, target)
        row["fault_at"] = dt.datetime.fromtimestamp(fault_ms / 1000, dt.timezone.utc).isoformat()
        if fault == "partition_leader":
            wait_until(fault_ms / 1000 + HEAL_AFTER_S)
            heal("kafka", leader, cut_pid)
        try:
            producer.wait(timeout=post_s + DRAIN_DEADLINE_S)
        except subprocess.TimeoutExpired:
            sh(["docker", "rm", "-f", PRODUCER], check=False)
            producer.wait()
            row["note"] = f"producer still running {post_s + DRAIN_DEADLINE_S} s after the fault; stopped"
            stopped = True
    finally:
        if producer.poll() is None:
            sh(["docker", "rm", "-f", PRODUCER], check=False)
            producer.wait()
    if fault == control.NO_FAULT:
        end_watch(ctx, lambda: kafka_roles_seen(raw))
    with open(os.path.join(raw, "stop"), "w"):
        pass
    sh(["docker", "rm", "-f", OBSERVER], check=False)

    with open(out_path) as handle:
        run = fstats.parse_verifiable_producer(handle)
    with open(err_path) as handle:
        stderr = handle.read()
    consumed = phase1.client("kafka", [
        "/opt/kafka/bin/kafka-console-consumer.sh", "--bootstrap-server", SPEC["kafka"]["bootstrap"], "--topic",
        TOPIC, "--partition", "0", "--offset", "earliest", "--timeout-ms", "20000",
        "--property", "print.offset=true"], timeout=600, check=False)
    with open(os.path.join(raw, "consumer.out"), "w") as handle:
        handle.write(consumed.stdout)
    records = fstats.parse_console_consumer(consumed.stdout)
    check = fstats.kafka_loss_check([a.first_seq for a in run.acks], [value for _, value in records])
    ctx["lost_ids"] = list(check.lost_ids)
    warnings = fstats.kafka_client_warnings(stderr)
    fault_vm_ms = fault_ms + row["clock_offset_ms"]
    with open(os.path.join(raw, "metadata.jsonl")) as handle:
        leader_seen = fstats.kafka_time_to_leader(handle, fault_vm_ms, leader, row["clock_uncertainty_ms"])
    if fault == control.NO_FAULT:
        pass  # judged by the control, from the epochs
    elif leader_seen:
        row.update(time_to_leader_ms=round(leader_seen[0], 1), new_leader_node=leader_seen[1])
    else:
        row["note"] = (row.get("note", "") + "; no broker named a new leader during the run").lstrip("; ")
    row.update(send_errors=len(run.errors), retries=warnings["retries"], reroutes=None,
               error_classes=kafka_error_classes(warnings, run.errors),
               acked_lost=check.acked_lost, duplicates=check.duplicates, unacked_present=check.unacked_present,
               records_acked=len({a.first_seq for a in run.acks}))
    activity = fstats.kafka_metadata_activity(stderr, fault_vm_ms, fault_vm_ms + METADATA_WINDOW_S * 1000)
    if activity is None:
        row["note"] = (row.get("note", "") + "; the producer's log holds no metadata line, so its refreshes were not "
                       "counted").lstrip("; ")
    else:
        row.update(metadata_refreshes=activity.refreshes, rebootstraps=activity.rebootstraps)
    if fault != control.NO_FAULT:
        row["evidence_flags"] = kafka_transition_evidence(ctx, raw, logs, leader_seen, old_epoch,
                                                          fault_vm_ms - row["clock_uncertainty_ms"])
    if kafka_readback_failed(check, idempotence):
        row["verify"] = (f"FAILED: {check.acked_lost} acknowledged records missing (first {check.first_lost}), "
                         f"{check.duplicates} duplicates, {check.unexpected} unexpected values, "
                         f"{len(records)} records read")
        log(f"KAFKA READ-BACK FAILED ({row['verify']}): keeping the producer and consumer output")
        evidence = os.path.join(logs, "evidence")
        os.makedirs(evidence, exist_ok=True)
        for name in ("producer.out", "consumer.out"):
            with open(os.path.join(evidence, f"{name}.gz"), "wb") as handle:
                subprocess.run(["gzip", "-9", "-c", os.path.join(raw, name)], stdout=handle, check=False)
    else:
        row["verify"] = "passed"
    for name, keep in (("producer.err", True), ("metadata.jsonl", True), ("quorum.jsonl", True)):
        if keep:
            shutil.copy2(os.path.join(raw, name), os.path.join(logs, name))
    with open(os.path.join(logs, "consumer.err"), "w") as handle:
        handle.write(consumed.stderr[-4000:])
    with open(os.path.join(logs, "summary.json"), "w") as handle:
        json.dump({"tool_data": run.tool_data, "non_json_stdout_lines": run.non_json_lines,
                   "records_read": len(records),
                   "loss_check": {k: v for k, v in check._asdict().items() if k != "lost_ids"},
                   "first_send_errors": run.errors[:5]}, handle, indent=2, sort_keys=True)
    finished = not stopped and producer.returncode == 0
    how = "stopped at the drain deadline" if stopped else f"exit {producer.returncode}"
    return run.acks, {"origin_ms": run.startup_ms, "fault_vm_ms": fault_vm_ms, "finished": finished, "how": how}


def kafka_transition_evidence(ctx: dict, raw: str, logs: str, leader_seen: tuple[float, int] | None,
                              old_epoch: int | None, after_ms: float) -> str:
    """The `evidence_flags` cell of a Kafka repetition (failover_evidence.py): the metadata log and the leader-epoch
    checkpoint of the new leader, copied out of its container and read by the image's own tool."""
    if leader_seen is None:
        return evidence_kinds.NO_TRANSITION
    name = container("kafka", leader_seen[1])
    dump = checkpoint = None
    try:
        copied = os.path.join(raw, "cluster-metadata")
        os.makedirs(copied, exist_ok=True)
        log_name = os.path.basename(evidence_kinds.KAFKA_METADATA_LOG)
        sh(["docker", "cp", f"{name}:{evidence_kinds.KAFKA_METADATA_LOG}", os.path.join(copied, log_name)])
        os.chmod(os.path.join(copied, log_name), 0o644)
        os.chmod(copied, 0o755)
        dump = sh(["docker", "run", "--rm", "-v", f"{copied}:/m:ro", KAFKA_IMAGE, "/opt/kafka/bin/kafka-dump-log.sh",
                   "--cluster-metadata-decoder", "--files", f"/m/{log_name}"], timeout=180).stdout
    except (RuntimeError, OSError, subprocess.TimeoutExpired) as exc:
        log(f"kafka: the metadata log could not be read for metric 7: {exc}")
    try:
        checkpoint = sh(["docker", "exec", name, "cat", evidence_kinds.kafka_checkpoint_path(TOPIC)], timeout=60).stdout
    except (RuntimeError, OSError, subprocess.TimeoutExpired) as exc:
        log(f"kafka: the leader-epoch checkpoint could not be read for metric 7: {exc}")
    return evidence_kinds.write(
        evidence_kinds.kafka_items(dump, checkpoint, TOPIC, leader_seen[1], old_epoch, after_ms),
        os.path.join(logs, "transition"))


def vtop_transition_evidence(ctx: dict, raw: str, logs: str, leader_seen: tuple[float, str, int] | None,
                             old_epoch: int) -> str:
    """The `evidence_flags` cell of a VTOP repetition: the range's transition chain, asked of each voter in turn.
    The command exits non-zero when a check of the chain fails but still prints it, so the text is what decides."""
    if leader_seen is None:
        return evidence_kinds.NO_TRANSITION
    answer = None
    for n in (1, 2, 3):
        try:
            done = vtop_tool(ctx, raw, "--json", "meta", "transitions", "--config", f"/out/admin-{n}.yaml",
                             "--topic-uuid", TOPIC_UUID, "--range-uuid", RANGE_UUID, timeout=30)
            answer = json.loads(done.stdout)
            break
        except (RuntimeError, OSError, subprocess.TimeoutExpired, ValueError):
            continue
    if answer is None:
        log("vtop: no voter gave the range's transitions for metric 7")
    return evidence_kinds.write(evidence_kinds.vtop_items(answer, leader_seen[1], old_epoch),
                                os.path.join(logs, "transition"))


def kafka_readback_failed(check: fstats.LossCheck, idempotence: str) -> bool:
    """A lost acknowledged record or a value never sent fails a read-back in every cell. A duplicate fails it
    only with idempotence on: with it off, a retried batch written twice is what the cell measures (#597
    metric 5), counted in `duplicates`."""
    return bool(check.acked_lost or check.unexpected or (check.duplicates and idempotence == "on"))


def kafka_error_classes(warnings: dict[str, int], errors: list[tuple[float, str, str]]) -> str:
    """The Kafka row's `error_classes` cell: the client's warning counts, then each
    exception class the producer reported a failed send with, all as `label=count`,
    the form `failover_report.error_classes` reads (a bare label is dropped there)."""
    sends = Counter(f"send_error:{exception}" for _, exception, _ in errors)
    classes = [f"{k}={v}" for k, v in warnings.items() if v] + [f"{k}={v}" for k, v in sorted(sends.items())]
    return "; ".join(classes)


def observe_kafka_producer_config(ctx: dict, raw: str) -> None:
    """The JVM producer's own dump of its resolved config (INFO), once per run set (rule 8).
    Zero records: anything it sent would be in the measured partition."""
    done = sh(verifiable_producer(raw, "--max-messages", "0", info_logging=True, name="kc-fo-config"),
              timeout=120, check=False)
    try:
        config = perftool.parse_client_config(done.stdout + "\n" + done.stderr)
    except perftool.PerfParseError as exc:
        config = {"error": str(exc)}
    ctx["env"]["observed"]["kafka_producer_config"] = config


def start_vtop_driver(ctx: dict, raw: str, rate: int, total: int, batch: int) -> int:
    """Start the driver container; returns its schedule's origin (unix micros). Rate 0 is unthrottled."""
    anchor_us = int((time.time() + 3) * 1e6)
    os.chmod(raw, 0o777)
    driver = os.path.join(HERE, "vtop", "failover-driver.sh")
    sh(["docker", "run", "-d", "--name", PRODUCER, "--network", SPEC["vtop"]["network"], "--cpus", CLIENT_CPUS,
        "--memory", CLIENT_MEMORY, "-v", f"{ctx['certs']}:/etc/vtop/tls:ro", "-v", f"{raw}:/out",
        "-v", f"{driver}:/driver.sh:ro", "-e", f"TOTAL={total}", "-e", f"RATE={rate}",
        "-e", f"BATCH={batch}", "-e", f"VALUE_BYTES={ctx['vtop_value_bytes']}",
        "-e", f"ANCHOR_US={anchor_us}",
        *[arg for key, value in profiles.vtop_driver_env(ctx.get("profile") or profiles.render(PROFILE)).items()
          for arg in ("-e", f"{key}={value}")],
        "--entrypoint", "bash", ctx["vtop_image"], "/driver.sh"])
    return anchor_us


def run_vtop(ctx: dict, fault: str, raw: str, logs: str, row: dict) -> tuple[list, dict]:
    if row.get("idempotence", "on") != "on":
        raise Refused("the native driver has no idempotence-off mode: it resumes one producer identity")
    leader, _epoch = vtop_up(ctx, raw, fault)
    post_s = ctx.get("post_s", POST_S)
    status = vtop_meta(ctx, raw, "status")
    meta_leader = status.get("current_leader")
    target = select(row, fault, leader, None if meta_leader is None else int(meta_leader))
    anchor_us = start_vtop_driver(ctx, raw, ctx["rate"], ctx["total"], ctx["vtop_batch"])
    fault_at = anchor_us / 1e6 + WARMUP_S + PRE_S
    wait_until(fault_at - 3)
    row["clock_offset_ms"], row["clock_uncertainty_ms"] = read_clock(ctx, PRODUCER)
    wait_until(fault_at)
    if fault == control.NO_FAULT:
        fault_ms = watch_without_fault(ctx, lambda: vtop_roles(ctx, raw))
    else:
        epoch = roles_at_fault("vtop", raw, fault, row).leader_epoch
        cut_pid = cut_target(ctx, "vtop", fault, target)
        fault_ms = inject("vtop", fault, target, cut_pid)
        confirm_fault("vtop", fault, target)
    row["fault_at"] = dt.datetime.fromtimestamp(fault_ms / 1000, dt.timezone.utc).isoformat()
    if fault == "partition_leader":
        wait_until(fault_ms / 1000 + HEAL_AFTER_S)
        heal("vtop", leader, cut_pid)
    try:
        sh(["docker", "wait", PRODUCER], check=False, timeout=post_s + DRAIN_DEADLINE_S)
    except subprocess.TimeoutExpired:
        pass  # judged by the `done` marker below; the driver is removed either way
    finished = os.path.exists(os.path.join(raw, "done"))
    if not finished:
        row["note"] = f"driver did not finish within {post_s + DRAIN_DEADLINE_S} s after the fault"
    if fault == control.NO_FAULT:
        end_watch(ctx, lambda: vtop_roles(ctx, raw))
    sh(["docker", "rm", "-f", PRODUCER], check=False)

    with open(os.path.join(raw, "acks.log")) as handle:
        acks = fstats.parse_ack_log(handle.read())
    with open(os.path.join(raw, "lease.log")) as handle:
        lease_lines = handle.read().splitlines()
    with open(os.path.join(raw, "driver.log")) as handle:
        driver_log = handle.read()
    fault_vm_ms = fault_ms + row["clock_offset_ms"]
    leader_seen = fstats.vtop_time_to_leader(lease_lines, fault_vm_ms, NODE_UUID[leader], row["clock_uncertainty_ms"])
    if fault == control.NO_FAULT:
        pass  # judged by the control, from the epochs
    elif leader_seen:
        row.update(time_to_leader_ms=round(leader_seen[0], 1), new_leader_node=int(leader_seen[1][-1]))
    else:
        row["note"] = (row.get("note", "") + "; the lease never named a new holder during the run").lstrip("; ")
    summary = fstats.driver_summary(driver_log)
    acked = acks[-1].first_seq + acks[-1].records if acks else 0
    row.update(send_errors=summary["failed_attempts"], retries=max(0, summary["attempts"] - 1),
               reroutes=max(0, summary["leaders_used"] - 1),
               error_classes="; ".join(f"{k}={v}" for k, v in summary["reasons"].items()), records_acked=acked,
               # No rebootstrap count: the driver holds the voters' addresses for good, so it has none to make.
               metadata_refreshes=fstats.vtop_lease_lookups(driver_log, fault_vm_ms,
                                                            fault_vm_ms + METADATA_WINDOW_S * 1000))

    # Read the whole range back from whoever holds it now, byte-exact (vtop-node verify).
    # Until the read-back has PASSED, the volumes are the evidence: marked kept before
    # it starts, so a lease lookup or verify that hangs past its timeout, raises or is
    # interrupted leaves them in place rather than to run_rep's `down -v`.
    ctx["kept_volumes"] = [f"{SPEC['vtop']['project']}_vtop-{n}-data (read-back unfinished)" for n in (1, 2, 3)]
    holder = vtop_lease(ctx, raw)
    if holder is None:
        row["verify"] = "FAILED: no lease holder to read back from"
    else:
        node, current_epoch = int(holder[0][-1]), holder[1]
        with open(os.path.join(raw, "verify-client.yaml"), "w") as handle:
            handle.write(f"cluster_id: 11111111-2222-3333-4444-555555555555\n"
                         f"principal_id: {PRINCIPAL_UUID}\n"
                         f"producer_id: {PRINCIPAL_UUID}\nproducer_epoch: 1\n"
                         f"fencing_epoch: {current_epoch}\n"
                         f'range: {{ topic: "bench", topic_epoch: 1, range_id: {RANGE_UUID}, range_generation: 0 }}\n'
                         f'server_name: "localhost"\n'
                         f"tls: {{ ca: /etc/vtop/tls/ca.pem, cert: /etc/vtop/tls/client.pem, "
                         f"key: /etc/vtop/tls/client-key.pem }}\n")
        try:
            done = vtop_tool(ctx, raw, "verify", "--client-config", "/out/verify-client.yaml", "--addr",
                             f"vtop-{node}:9400", "--expect-at-least", str(acked), "--max-offset-gaps",
                             "0", "--value-bytes", str(ctx["vtop_value_bytes"]), "--batch", "512",
                             entrypoint="vtop-node", timeout=600)
        except (subprocess.TimeoutExpired, RuntimeError, OSError) as exc:
            # A read-back that did not finish is a failed one, and gets its evidence saved below.
            row["verify"] = f"FAILED: the read-back did not finish ({type(exc).__name__}: {exc})"[:600]
        else:
            result = fstats.parse_vtop_verify(done.stdout, done.stderr, done.returncode)
            with open(os.path.join(logs, "verify.out"), "w") as handle:
                handle.write(done.stdout[-2000:] + "\n--- stderr ---\n" + done.stderr[-2000:])
            if result.passed:
                row.update(verify="passed", acked_lost=0, duplicates=0,
                           unacked_present=max(0, (result.records or 0) - acked))
                ctx["kept_volumes"] = []
            else:
                row["verify"] = f"FAILED: {result.error or 'no verify_done line'} (exit {done.returncode})"
                lost = confirmed_vtop_loss(result, acked)
                if lost:
                    # The read finished and saw fewer records than were acknowledged: a confirmed loss, which
                    # stops the run as Kafka's does (review of #983). Other failures keep their unknown count.
                    row["acked_lost"] = len(lost)
                    ctx["lost_ids"] = lost
    # After the read-back, whose marks above keep the volumes whatever happens in here.
    if fault != control.NO_FAULT:
        row["evidence_flags"] = vtop_transition_evidence(ctx, raw, logs, leader_seen, epoch)
    for name in ("driver.log", "lease.log", "meta.log"):
        shutil.copy2(os.path.join(raw, name), os.path.join(logs, name))
    if row.get("verify", "").startswith("FAILED"):
        log(f"VTOP READ-BACK FAILED ({row['verify']}): keeping the run's data in full")
        # Keeps the volumes (ctx["kept_volumes"]) unless every archive is verified.
        unsaved = save_vtop_evidence(ctx, raw, os.path.join(logs, "evidence"))
        if unsaved:
            row["verify"] += f"; volumes NOT archived, left in place: {'; '.join(unsaved)}"
    origin_ms = anchor_us / 1000.0
    how = "driver finished" if finished else "driver stopped at the drain deadline"
    return acks, {"origin_ms": origin_ms, "fault_vm_ms": fault_vm_ms, "finished": finished, "how": how}


def confirmed_vtop_loss(result: fstats.VerifyResult, acked: int) -> list[int]:
    """The acknowledged sequences a finished VTOP read-back did not see, or [] when it cannot say.

    `vtop-node verify` checks every visible record in order against the producer's sequence, so when it ran to
    its `verify_done` line and saw `records` of them, sequences `records` to `acked - 1` were acknowledged and
    are not there. A read that stopped early (a content mismatch, a timeout) leaves the count unknown."""
    if result.records is None or result.records >= acked:
        return []
    return list(range(result.records, acked))


def not_sustained(acks: Iterable[fstats.AckEvent], fault_ms: float, offered: float) -> str:
    """Why a producer acknowledged at under SUSTAINED_SHARE of the offered rate in the "before" window measures no
    failover (its queue was already growing, and is in every number after the fault); empty otherwise."""
    records = sum(event.records for event in acks if fault_ms - PRE_S * 1000 <= event.t_ms < fault_ms)
    rate = records / PRE_S
    if rate >= control.SUSTAINED_SHARE * offered:
        return ""
    return (f"rate not sustained before the fault: acknowledged {rate:,.0f}/s of {offered:,.0f}/s in the {PRE_S} s "
            "before it")


def run_rep(ctx: dict, system: str, fault: str, rep: int, idempotence: str = "on") -> dict[str, Any]:
    tag = fschema.rep_tag(system, fault, rep, idempotence)
    raw = os.path.join(ctx["work"], tag)
    logs = os.path.join(ctx["run_dir"], "logs", tag)
    os.makedirs(raw)
    os.makedirs(logs)
    row = base_row(ctx, system, fault, rep, idempotence)
    ctx["lost_ids"] = []
    started = time.monotonic()
    started_unix = time.time()
    timeline: list[dict] = []
    log(f"{tag}: start")
    try:
        runner = run_kafka if system == "kafka" else run_vtop
        acks, times = runner(ctx, fault, raw, logs, row)
        check_complete(row, times["finished"], times["how"])
        fault_vm_ms = times["fault_vm_ms"]
        ack_times = [event.t_ms for event in acks]
        behind = not_sustained(acks, fault_vm_ms, ctx["rate"])
        if behind:
            raise Incomplete(behind)
        gap = fstats.unavailability(ack_times, fault_vm_ms, POST_S * 1000)
        if gap is None:
            raise Refused("nothing was acknowledged after the fault within the post-fault window: no recovery")
        latencies = fstats.record_latencies(acks, times["origin_ms"], ctx["rate"])
        # "Before" is what was acknowledged before the fault; a record due before it but acknowledged after it is
        # the fault's, so it is in "after" (#597, recorded as comparable.latency_windows).
        p99_before = fstats.acked_window_percentile(latencies, fault_vm_ms - PRE_S * 1000, fault_vm_ms, 99)
        p99_after = fstats.affected_percentile(latencies, fault_vm_ms, LATENCY_AFTER_MS, 99)
        p50_after = fstats.affected_percentile(latencies, fault_vm_ms, LATENCY_AFTER_MS, 50)
        row.update(status="ok", unavailability_ms=round(gap.gap_ms, 1), gap_start_ms=round(gap.start_rel_ms, 1),
                   baseline_max_gap_ms=round(fstats.max_gap(ack_times, fault_vm_ms - PRE_S * 1000, fault_vm_ms), 1),
                   p99_before_ms=None if p99_before is None else round(p99_before, 1),
                   p99_after_ms=None if p99_after is None else round(p99_after, 1),
                   p50_after_ms=None if p50_after is None else round(p50_after, 1),
                   max_latency_ms=round(max(latency for _, latency in latencies), 1))
        for t_ms, records in fstats.ack_rate_bins(acks, fault_vm_ms, TIMELINE_FROM_MS, TIMELINE_TO_MS, BIN_MS):
            timeline.append({"run_id": ctx["run_id"], "env_fingerprint": ctx["fingerprint"], "system": system,
                             "fault": fault, "repetition": rep, "t_ms": t_ms, "records": records,
                             "idempotence": idempotence})
        log(f"{tag}: unavailable {row['unavailability_ms']} ms, leader in {row.get('time_to_leader_ms')} ms, "
            f"lost {row.get('acked_lost')}, dups {row.get('duplicates')}, verify {row.get('verify')}")
    except Incomplete as exc:
        row.update(status="failed", note=(str(exc) + ("; " + row["note"] if row.get("note") else ""))[:900])
        log(f"{tag}: failed: {exc}")
    except Refused as exc:
        row.update(status="refused" if "acknowledged after the fault" not in str(exc) else "failed",
                   note=(str(exc) + ("; " + row["note"] if row.get("note") else ""))[:900])
        log(f"{tag}: {row['status']}: {exc}")
    except (RuntimeError, subprocess.TimeoutExpired, fstats.ParseError, ValueError, OSError) as exc:
        row.update(status="failed", note=f"{type(exc).__name__}: {exc}"[:900])
        log(f"{tag}: failed: {exc}")
    finally:
        try:
            save_node_logs(system, logs, full=row.get("verify", "").startswith("FAILED"))
        except Exception as exc:  # the row still records what was measured
            log(f"{tag}: saving node logs failed: {exc}")
        if ctx.get("kept_volumes"):
            log(f"{tag}: evidence archive failed; leaving the cluster and its volumes for inspection")
        else:
            try:
                cluster_down(system, ctx)
            except Exception as exc:  # the next repetition's `up` starts with a down anyway
                log(f"{tag}: down failed: {exc}")
    if row.get("verify", "").startswith("FAILED"):
        ctx["losses"].append(tag)
    row["wall_seconds"] = round(time.monotonic() - started, 1)
    ctx.setdefault("rep_windows", {})[tag] = (started_unix, time.time())
    fschema.append_rows(ctx["csv"], [row], fschema.COLUMNS_V2)
    if timeline:
        fschema.append_rows(ctx["timeline"], timeline, fschema.TIMELINE_COLUMNS_V2)
    if not ctx["keep_raw"]:
        shutil.rmtree(raw, ignore_errors=True)
    if ctx.get("kept_volumes"):
        raise EvidenceKept(f"{tag}: read-back failed and these volumes could not be archived, so they are left in "
                           f"place and the run stops here: {'; '.join(ctx['kept_volumes'])}")
    if (row.get("acked_lost") or 0) > 0:
        raise AcknowledgedLoss(record_loss(ctx, row, tag))
    return row


def record_loss(ctx: dict, row: dict[str, Any], tag: str) -> str:
    """Write the lost ids to logs/lost-ids.txt and the finding beside them; returns the text to print.

    The finding names its conditions (run, commit, profile, cell) so it can be filed as it stands."""
    path = os.path.join(ctx["run_dir"], "logs", "lost-ids.txt")
    ids = ctx.get("lost_ids") or []
    with open(path, "a") as handle:
        handle.write(f"# {tag}: {len(ids)} acknowledged sequences missing from the read-back\n")
        handle.write("".join(f"{seq}\n" for seq in ids))
    lost, acked = row["acked_lost"], row.get("records_acked")
    scenario = f"{row['fault']} ({fstats.SCENARIO_IDS.get(row['fault'], 'the control, nothing injected')})"
    text = "\n".join([
        f"acknowledged records were lost: {lost} of {acked} in {row['system']} {scenario} repetition "
        f"{row['repetition']}. The run was stopped and the ids are in `logs/lost-ids.txt`. This is a data-loss "
        "finding: file it with the printed text and do not publish this run.",
        "",
        f"Failover benchmark (#597): {lost} acknowledged records lost, {row['system']} {scenario}",
        "",
        f"- run: `{row['run_id']}` (environment fingerprint `{row['env_fingerprint']}`)",
        f"- VTOP commit: `{row['vtop_commit']}`; Kafka image: `{row['kafka_image']}`",
        f"- profile: `{row['profile']}`; idempotence: {row.get('idempotence', 'on')}; offered "
        f"{row['offered_rate']} records/s, `acks=all`",
        f"- faulted node {row.get('faulted_node')}, partition leader {row.get('leader_node')}, controller "
        f"{row.get('controller_node')}, fault at {row.get('fault_at')}",
        f"- read-back: `{row.get('verify')}`",
        f"- first lost sequences: {ids[:10]}; all of them in `logs/lost-ids.txt`, the raw output under "
        f"`logs/{tag}/`",
    ])
    with open(os.path.join(ctx["run_dir"], "logs", "loss-finding.md"), "a") as handle:
        handle.write(text + "\n")
    return text


def load_kafka(ctx: dict, raw: str) -> list[fstats.AckEvent]:
    """The cells' Kafka producer on the cells' cluster, unthrottled."""
    kafka_up(ctx)
    write_producer_properties(raw, "on", ctx.get("profile"))
    records = max(failover_load.MIN_KAFKA_RECORDS, 2 * ctx["rate"] * failover_load.LOAD_SECONDS)
    done = sh(verifiable_producer(raw, "--throughput", "-1", "--max-messages", str(records)), timeout=300)
    acks = fstats.parse_verifiable_producer(done.stdout.splitlines()).acks
    if len(acks) != records:
        raise failover_load.NoLoad(f"{len(acks)} of {records} records acknowledged")
    return acks


def load_vtop(ctx: dict, raw: str) -> list[fstats.AckEvent]:
    """The cells' VTOP driver on the cells' cluster, unthrottled: each batch goes when the last is acknowledged."""
    vtop_up(ctx, raw)
    start_vtop_driver(ctx, raw, 0, ctx["vtop_batch"] * failover_load.VTOP_BATCHES, ctx["vtop_batch"])
    sh(["docker", "wait", PRODUCER], check=False, timeout=300)
    if not os.path.exists(os.path.join(raw, "done")):
        raise failover_load.NoLoad("the driver ended before every record was acknowledged")
    with open(os.path.join(raw, "acks.log")) as handle:
        return fstats.parse_ack_log(handle.read())


def run_load_step(ctx: dict, systems: list[str], matrix: dict[str, Any]) -> None:
    """Measure what each system carries on the cells' path and settle the offered rate and VTOP's batch from it, in
    `matrix` and `ctx` (failover_load.py); ControlStopped when a system gives no figure."""
    step = matrix["load_step"]
    step.update(probe_batch=ctx["vtop_batch"], measured={})
    for system in systems:
        tag = f"{system}-load"
        raw = os.path.join(ctx["work"], tag)
        os.makedirs(raw)
        log(f"{tag}: start, unthrottled")
        try:
            step["measured"][system] = failover_load.carried(
                load_kafka(ctx, raw) if system == "kafka" else load_vtop(ctx, raw))
        except (Refused, RuntimeError, subprocess.TimeoutExpired, fstats.ParseError, ValueError, OSError) as exc:
            save_node_logs(system, os.path.join(ctx["run_dir"], "logs"), full=False)
            raise control.ControlStopped(
                f"failover run stopped: the load step of {system} gave no result: {type(exc).__name__}: {exc}. The "
                "rate and batch this host carries are not known, so no cell was measured.") from exc
        finally:
            cluster_down(system, ctx)
        log(f"{tag}: {step['measured'][system]}")
        if not ctx["keep_raw"]:
            shutil.rmtree(raw, ignore_errors=True)
    settled = failover_load.settle(ctx["rate"], step["measured"], step["fixed_batch"], "rate_from" in matrix)
    step["vtop_interval_ms"] = settled["vtop_interval_ms"]
    rate, batch = int(settled["rate"]), int(settled["vtop_batch"])
    total = rate * (WARMUP_S + PRE_S + POST_S)
    matrix.update(offered_rate=rate, vtop_batch=batch, records_per_repetition=total)
    ctx.update(rate=rate, vtop_batch=batch, total=total)
    log(f"load step: {rate} records/s offered (asked for {step['asked_rate']}), VTOP batches of {batch}")


def run_control(ctx: dict, system: str, seconds: int) -> None:
    """One system under the run's load and timeouts for `seconds` with nothing injected: its row in control.csv,
    and ControlStopped unless it saw no failover at all (failover_control.py)."""
    tag = f"{system}-control"
    raw, logs = os.path.join(ctx["work"], tag), os.path.join(ctx["run_dir"], "logs", tag)
    os.makedirs(raw)
    os.makedirs(logs)
    was = {key: ctx.get(key) for key in ("total", "post_s")}
    ctx.update(total=ctx["rate"] * (WARMUP_S + PRE_S + seconds + CONTROL_MARGIN_S), post_s=seconds, lost_ids=[],
               control_window={})
    row = base_row(ctx, system, control.NO_FAULT, 1)
    started_unix = time.time()
    log(f"{tag}: start, {seconds} s with nothing injected")
    try:
        runner = run_kafka if system == "kafka" else run_vtop
        acks, times = runner(ctx, control.NO_FAULT, raw, logs, row)
        check_complete(row, times["finished"], times["how"])
        window = ctx["control_window"]
        held = round(window["to"] - window["from"], 1)
        judged = {"seconds": held, **control.verdict(window["before"], window["after"])}
        start = times["fault_vm_ms"]
        end = start + seconds * 1000
        judged["longest_ack_gap_ms"] = round(fstats.max_gap([a.t_ms for a in acks], start, end), 1)
        judged["acked_per_sec"] = round(sum(a.records for a in acks if start <= a.t_ms < end) / seconds, 1)
        unable = control.carry_problem(judged["acked_per_sec"], ctx["rate"], judged["longest_ack_gap_ms"])
        if judged["status"] == "ok" and unable:
            judged.update(status="failed", note=unable)
        if judged["status"] == "ok" and row.get("verify") != "passed":
            judged.update(status="failed", note=f"the read-back did not pass: {row.get('verify')}")
        if judged["status"] == "ok" and held < seconds:
            judged.update(status="failed", note=f"NO RESULT: watched {held:g} s of {seconds} s")
    except (Incomplete, Refused, RuntimeError, subprocess.TimeoutExpired, fstats.ParseError, ValueError,
            OSError) as exc:
        judged = {"status": "failed", "note": f"NO RESULT: {type(exc).__name__}: {exc}"[:900]}
    finally:
        ctx.update(was)
        if was["post_s"] is None:
            ctx.pop("post_s")
        try:
            save_node_logs(system, logs, full=row.get("verify", "").startswith("FAILED"))
        except Exception as exc:  # the row still records what was seen
            log(f"{tag}: saving node logs failed: {exc}")
        if not ctx.get("kept_volumes"):
            try:
                cluster_down(system, ctx)
            except Exception as exc:  # the next `up` starts with a down anyway
                log(f"{tag}: down failed: {exc}")
    ctx.setdefault("rep_windows", {})[tag] = (started_unix, time.time())
    out = {**{key: row.get(key) for key in control.COLUMNS}, **judged}
    fschema.append_rows(os.path.join(ctx["run_dir"], control.FILE), [out], control.COLUMNS)
    log(f"{tag}: {out['status']}: {out.get('failovers')} failovers in {out.get('seconds')} s"
        + (f"; {out['note']}" if out.get("note") else ""))
    if not ctx["keep_raw"]:
        shutil.rmtree(raw, ignore_errors=True)
    if ctx.get("kept_volumes"):
        raise EvidenceKept(f"{tag}: read-back failed and these volumes could not be archived, so they are left in "
                           f"place and the run stops here: {'; '.join(ctx['kept_volumes'])}")
    if (row.get("acked_lost") or 0) > 0:
        raise AcknowledgedLoss(record_loss(ctx, row, tag))
    if out["status"] != "ok":
        raise control.ControlStopped(control.stop_message(out))


def run_cells(ctx: dict, systems: list[str], matrix: dict[str, Any], save) -> list[str]:
    """Every cell until it has its ok rows or has used its attempts; Kafka and VTOP alternate within a fault.
    Returns, for each cell that ended below the floor, the sentence that says so; an acknowledged loss raises
    AcknowledgedLoss at once and nothing after it runs."""
    floor, limit = int(matrix["min_ok_per_cell"]), int(matrix["max_attempts_per_cell"])
    incomplete = []
    for fault, idempotence in fschema.cases(matrix):
        ok = dict.fromkeys(systems, 0)
        attempts = dict.fromkeys(systems, 0)
        refused: dict[str, list[str]] = {system: [] for system in systems}
        while any(ok[s] < floor and attempts[s] < limit for s in systems):
            for system in systems:
                if ok[system] >= floor or attempts[system] >= limit:
                    continue
                attempts[system] += 1
                row = run_rep(ctx, system, fault, attempts[system], idempotence)
                save()
                if row.get("status") == "ok":
                    ok[system] += 1
                elif row.get("selector_note"):
                    refused[system].append(row["selector_note"])
        for system in systems:
            if ok[system] < floor:
                incomplete.append(incomplete_message(fschema.cell_name(system, fault, ctx["profile"].name, idempotence),
                                                     ok[system], attempts[system], refused[system], floor))
    return incomplete


def incomplete_message(cell: str, ok: int, attempts: int, refused: list[str], floor: int) -> str:
    why = ""
    if refused:
        why = (f" {len(refused)} of {attempts} attempts were refused by the selector (first: {refused[0]})."
               " Nothing was dropped: each attempt is a `refused` row. Re-run with more attempts or restart the"
               " cluster to move the leadership.")
    return (f"failover run refused: {cell} has {ok} ok rows after {attempts} attempts, under the {floor} the "
            f"report needs.{why}")


# ------------------------------------------------------------------------------- main


def key_mode() -> int:
    """The mode of a private key: owner-only, everywhere.

    vtop-node refuses a TLS private key that other users can read (#732), and
    the container's /etc/vtop/tls is not a directory closed to them, so a
    world-readable key no longer starts a node. Docker Desktop's file sharing
    presents a bind-mounted file as owned by the user reading it, so an
    owner-only key is readable in the container (checked with a uid-10001
    container on Docker Desktop 4.99). A native Linux daemon keeps the host
    owner, so there the keys are handed to the container user instead
    (`give_keys_to_container_user`).
    """
    return 0o600


CONTAINER_UID = 10001


def give_keys_to_container_user(directory: str, image: str) -> None:
    """On a native Linux daemon, make the private keys owner-only for the
    containers' user (vtop, uid 10001), so a node and vtopctl can read them and
    nobody else can.

    Done by a root container from the image under test, since the host user
    cannot chown to another uid. Docker Desktop needs none of this (`key_mode`).
    The host user can still remove the files with the work directory, which it
    owns.
    """
    if platform.system() != "Linux":
        return
    keys = sorted(name for name in os.listdir(directory) if name.endswith("-key.pem"))
    sh(["docker", "run", "--rm", "--user", "0", "-v", f"{directory}:/certs", "--entrypoint", "sh", image, "-c",
        f"cd /certs && chown {CONTAINER_UID}:{CONTAINER_UID} {' '.join(keys)} && chmod 0400 {' '.join(keys)}"])


NOISE_INTERVAL_S = 30


def record_host_noise(env: dict, ctx: dict, sampler: host_noise.Sampler, path: str) -> None:
    """Stop the sampler and put its run and per-repetition summaries in environment.json
    (outside `comparable`: noise describes the run, it does not define the environment)."""
    sampler.stop()
    rows = host_noise.read(path)
    env["host_noise"] = {
        "file": "host_noise.csv", "interval_s": NOISE_INTERVAL_S,
        "what": "host load average and CPU idle, Docker containers running (all, this benchmark's kc-*, "
                "rust:* builds) and Lima VMs running, sampled during the run; nothing was stopped",
        "run": host_noise.summarize(rows),
        # Samples that failed, with when and why; the summary covers only the rest.
        "probe_errors": sampler.errors,
        "per_repetition": {tag: host_noise.summarize(host_noise.window(rows, start, end))
                           for tag, (start, end) in sorted(ctx.get("rep_windows", {}).items())},
    }


def mint_certs(directory: str, image: str) -> None:
    sh(["bash", os.path.join(REPO, "scripts", "live-chaos", "gen-certs.sh"), directory, "1", "2", "3", "--",
        NODE_UUID[1], NODE_UUID[2], NODE_UUID[3]], env={"NATIVE_CLIENT_CN": PRINCIPAL_UUID})
    # The CA key signs nothing after minting; removed, no container can see it.
    os.remove(os.path.join(directory, "ca-key.pem"))
    for name in os.listdir(directory):
        os.chmod(os.path.join(directory, name), key_mode() if name.endswith("-key.pem") else 0o644)
    give_keys_to_container_user(directory, image)


def resolve_rate(args: argparse.Namespace) -> tuple[int, dict[str, Any] | None]:
    """(the offered rate, its `matrix.rate_from` record or None for a manual one), refused before any Docker work."""
    if args.rate is not None and args.rate_from is not None:
        raise SystemExit("failover run refused: --rate-from and --rate both give the offered rate; give one of them")
    if args.rate_from is not None:
        try:
            source = failover_rate.derive(failover_rate.run_dir_of(args.rate_from, RESULTS))
        except failover_rate.RateRefused as exc:
            raise SystemExit(str(exc)) from None
        return source["rate"], source
    if args.rate is None:
        raise SystemExit(failover_rate.NO_SOURCE)
    if args.rate < 1:
        raise SystemExit(f"--rate {args.rate}: at least one record per second")
    return args.rate, None


def host_facts(limits: dict[str, str]) -> dict[str, Any]:
    """This host, in the words run.py's environment records it, without asking Docker."""
    return {"host_cpu": phase1._sysctl("machdep.cpu.brand_string") or hostmeta.cpu_model(),
            "host_logical_cpus": phase1._sysctl("hw.ncpu") or str(os.cpu_count()), "node_limits": limits,
            "kafka_image": KAFKA_IMAGE}


def build_matrix(args: argparse.Namespace, systems: list[str], faults: list[str], idempotence_off: list[str],
                 rate: int, rate_from: dict[str, Any] | None, method: str | None) -> dict[str, Any]:
    """What this invocation runs, as environment.json records it."""
    matrix = {"systems": systems, "faults": faults, "idempotence_off": idempotence_off,
              "min_ok_per_cell": args.min_ok, "max_attempts_per_cell": args.max_attempts,
              "selector": "F1: the partition leader when it is not the controller; F1c: when it is; F2: the "
                          "controller when it is not the partition leader; F5: the lowest-numbered node that is "
                          "neither; otherwise a refused row",
              "role_steering": "F1, F1c and F2: the fresh cluster is started with the partition leader where the cell "
                               "needs it (Kafka: the topic's preferred replica; VTOP: that node registered first)",
              "control_seconds": args.control_seconds, "metadata_window_s": METADATA_WINDOW_S,
              "offered_rate": rate,
              "records_per_repetition": rate * (WARMUP_S + PRE_S + POST_S), "warmup_s": WARMUP_S, "pre_s": PRE_S,
              "post_s": POST_S, "heal_after_s": HEAL_AFTER_S, "stop_grace_s": STOP_GRACE_S,
              "timeline_bin_ms": BIN_MS, "timeline_from_ms": TIMELINE_FROM_MS, "timeline_to_ms": TIMELINE_TO_MS,
              "drain_deadline_s": DRAIN_DEADLINE_S,
              "vtop_batch": args.vtop_batch or failover_load.default_batch(rate),
              "load_step": {"asked_rate": rate, "fixed_batch": args.vtop_batch},
              "vtop_value_bytes": args.vtop_value_bytes,
              "order": "per fault and idempotence, attempts alternating kafka then vtop until each cell has its ok "
                       "rows"}
    if rate_from is not None:
        matrix["rate_from"] = rate_from
    if method is not None:
        matrix["partition_method"] = method
    return matrix


def main(argv: list[str] | None = None) -> int:
    """The run, with SIGTERM handled as Ctrl-C is for its whole length: recorded, and the clusters taken down with
    whatever cut a node still had (run.sigterm_raises)."""
    with phase1.sigterm_raises():
        return _main(argv)


def entry(argv: list[str] | None = None) -> int:
    """The command line: a run ended by SIGTERM exits 143, as an unhandled SIGTERM would, after recording it."""
    try:
        return main(argv)
    except phase1.Terminated as exc:
        return 128 + exc.signum


def _main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--run-id", default=None)
    parser.add_argument("--profile", default=PROFILE, choices=profiles.PROFILES,
                        help="timeout profile for both systems (profiles.py); one profile per run")
    parser.add_argument("--min-ok", type=int, default=fschema.MIN_OK_PER_CELL,
                        help="ok rows each cell is run until it has (the report refuses a cell under "
                             f"{fschema.MIN_OK_PER_CELL})")
    parser.add_argument("--max-attempts", type=int, default=fschema.MAX_ATTEMPTS_PER_CELL,
                        help="attempts per cell before it is given up as incomplete")
    # The first runs' fixed count; a cell run attempts each cell until it has --min-ok ok rows instead.
    parser.add_argument("--reps", type=int, default=None, help=argparse.SUPPRESS)
    parser.add_argument("--rate-from", default=None, metavar="RUN",
                        help="take the offered rate from this run.py run (an id under results/, or a directory): "
                             f"{failover_rate.LOAD_PCT} %% of the slower system's median saturation at "
                             f"{failover_rate.CELL_TEXT}. Refused when the run has no such figure or is not of this "
                             "host, node limits, Kafka image and engine")
    parser.add_argument("--rate", type=int, default=None,
                        help="offered records/s, both systems, chosen by you: the run is labelled `manual`")
    parser.add_argument("--control-seconds", type=int, default=control.DEFAULT_SECONDS,
                        help="how long each system first runs with nothing injected; a failover there stops the run. "
                             "0 leaves the control out, and the report says so")
    parser.add_argument("--partition-method", choices=partition.METHODS, default=partition.IPTABLES,
                        help="how partition_leader cuts the node off: iptables drops its packets (Linux host, "
                             "passwordless sudo), network-disconnect takes its network away")
    parser.add_argument("--max-hours", type=float, default=40.0,
                        help="refuse a matrix projected to take longer if every attempt is ok")
    parser.add_argument("--dry-run", action="store_true",
                        help="check the arguments, print the matrix and its projected hours, and stop: no Docker")
    parser.add_argument("--faults", default=",".join(fstats.FAULTS))
    parser.add_argument("--idempotence-off", default="", metavar="FAULTS",
                        help="faults that also get an idempotence-off cell (#597 metric 5: kill9_leader and "
                             "partition_leader); Kafka only, the native VTOP driver has no such mode")
    parser.add_argument("--systems", default="kafka,vtop")
    parser.add_argument("--vtop-batch", type=int, default=None,
                        help="records per VTOP batch (default: batches spaced at twice the commit time the load step "
                             "measures, at least 20 ms, up to 1,000 records)")
    parser.add_argument("--vtop-value-bytes", type=int, default=8)
    parser.add_argument("--work-dir", default=None, help="raw per-repetition data (default: a temp dir)")
    parser.add_argument("--keep-raw", action="store_true")
    parser.add_argument("--rebuild", action="store_true")
    parser.add_argument("--host-disk", default=None, metavar="TEXT",
                        help="name the disk behind Docker's data yourself, for a host whose probe cannot (an EBS "
                             "NVMe volume that reports no model); recorded as given, one line, no '|'")
    args = parser.parse_args(argv)
    if args.reps is not None:
        raise SystemExit("--reps is gone: each cell (system, fault, profile, idempotence) is attempted until it has "
                         f"--min-ok ok rows (default {fschema.MIN_OK_PER_CELL}), at most --max-attempts times (#597)")
    phase1.checked_host_disk(args.host_disk)

    faults = [fault for fault in args.faults.split(",") if fault]
    systems = [system for system in args.systems.split(",") if system]
    idempotence_off = [fault for fault in args.idempotence_off.split(",") if fault]
    unknown = [f for f in faults + idempotence_off if f not in fstats.FAULTS] + [s for s in systems if s not in SPEC]
    if unknown:
        raise SystemExit(f"unknown faults or systems: {unknown}")
    stray = sorted(set(idempotence_off) - set(faults))
    if stray:
        raise SystemExit(f"--idempotence-off names faults the run does not have: {stray}")
    if not faults or not systems:
        raise SystemExit("--faults and --systems must each name at least one")
    if args.control_seconds and args.control_seconds < control.MIN_SECONDS:
        raise SystemExit(f"--control-seconds {args.control_seconds}: must be 0 (no control) or at least "
                         f"{control.MIN_SECONDS}")
    if args.vtop_batch is not None and args.vtop_batch < 1:
        raise SystemExit(f"--vtop-batch {args.vtop_batch}: at least one record")
    rate, rate_from = resolve_rate(args)
    if idempotence_off and "vtop" in systems:
        raise SystemExit("failover run refused: an idempotence-off cell needs a VTOP producer that can turn "
                         "idempotence off, and vtop/failover-driver.sh resumes one producer identity. Run the "
                         "idempotence-off cells with --systems kafka, or leave --idempotence-off empty.")
    if not 1 <= args.min_ok <= args.max_attempts:
        raise SystemExit(f"--min-ok {args.min_ok} must be at least 1 and at most --max-attempts {args.max_attempts}")
    if args.min_ok < fschema.MIN_OK_PER_CELL:
        log(f"warning: {args.min_ok} ok rows per cell is under the {fschema.MIN_OK_PER_CELL} the report needs: "
            "this run is a rehearsal, and its report will be refused")
    profile = profiles.render(args.profile)
    limits = check_equal_limits()
    if rate_from is not None:
        try:
            failover_rate.check_same(rate_from, host_facts(limits))
        except failover_rate.RateRefused as exc:
            raise SystemExit(str(exc)) from None
    method = args.partition_method if "partition_leader" in faults else None
    matrix = build_matrix(args, systems, faults, idempotence_off, rate, rate_from, method)
    log(f"offered rate {rate} records/s ({failover_rate.source_label(rate_from)}); {failover_plan.summary(matrix)}")
    if failover_plan.projected_hours(matrix) > args.max_hours:
        raise SystemExit(f"failover run refused: projected {failover_plan.projected_hours(matrix):.1f} h is over "
                         f"--max-hours {args.max_hours:g}; run fewer faults, or raise the limit")
    if args.dry_run:
        print(json.dumps(matrix, indent=2, sort_keys=True))
        return 0
    for system in SPEC:
        running = sh(["docker", "ps", "-q", "--filter", f"label=com.docker.compose.project={SPEC[system]['project']}"])
        if running.stdout.strip():
            raise SystemExit(f"{SPEC[system]['project']} is already running; stop it first (one system at a time)")
    disk = phase1.resolve_host_disk(args.host_disk)
    sh(["docker", "pull", "-q", KAFKA_IMAGE], timeout=1800)
    sh(["docker", "pull", "-q", PYTHON_IMAGE], timeout=1800)
    if method == partition.IPTABLES:
        partition.preflight(sh, PYTHON_IMAGE)
    vtop_image = ensure_vtop_image(args.rebuild)

    run_id = args.run_id or ("failover-" + dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%SZ"))
    run_dir = os.path.join(HERE, "results", run_id)
    if os.path.exists(run_dir):
        raise SystemExit(f"{run_dir} exists; runs never overwrite each other")
    os.makedirs(os.path.join(run_dir, "logs"))
    work = args.work_dir or tempfile.mkdtemp(prefix="kc-failover-")
    os.makedirs(work, exist_ok=True)
    certs = os.path.join(work, "certs")
    mint_certs(certs, vtop_image)
    overrides = write_profile_overrides(profile, os.path.join(work, "profile"))
    env = capture_environment(run_id, matrix, vtop_image, limits, disk, profile,
                              {system: phase1._read(path) for system, path in overrides.items()})
    if rate_from is not None:
        # The disk and the volumes' filesystem are known only now; an fsync's cost decides VTOP's saturation.
        try:
            failover_rate.check_same(rate_from, env["comparable"])
        except failover_rate.RateRefused as exc:
            shutil.rmtree(run_dir)
            if args.work_dir is None:
                shutil.rmtree(work, ignore_errors=True)
            raise SystemExit(str(exc)) from None
    ctx = {"run_id": run_id, "run_dir": run_dir, "work": work, "certs": certs, "env": env, "profile": profile,
           "overrides": overrides,
           "fingerprint": schema.fingerprint(env), "vtop_image": vtop_image, "rate": rate,
           "rate_source": failover_rate.source_label(rate_from), "partition_method": method,
           "total": matrix["records_per_repetition"],
           "vtop_batch": matrix["vtop_batch"], "vtop_value_bytes": args.vtop_value_bytes, "keep_raw": args.keep_raw,
           "csv": os.path.join(run_dir, "failover.csv"), "timeline": os.path.join(run_dir, "timeline.csv"),
           "losses": []}
    fschema.write_header(ctx["csv"], fschema.COLUMNS_V2)
    fschema.write_header(ctx["timeline"], fschema.TIMELINE_COLUMNS_V2)
    if matrix["control_seconds"]:
        fschema.write_header(os.path.join(run_dir, control.FILE), control.COLUMNS)
    phase1.save_environment(run_dir, env)
    log(f"run {run_id} -> {run_dir} (fingerprint {ctx['fingerprint']}, raw data in {work})")
    # The host is shared and not quieted; what else ran is sampled, not assumed away.
    noise_path = os.path.join(run_dir, "host_noise.csv")
    sampler = host_noise.Sampler(noise_path, NOISE_INTERVAL_S)
    sampler.start()
    return run_and_finish(ctx, systems, matrix, sampler, noise_path, args.work_dir is None and not args.keep_raw)


def run_and_finish(ctx: dict, systems: list[str], matrix: dict[str, Any], sampler, noise_path: str,
                   remove_work: bool) -> int:
    """Run the cells and close the run: 0 when every cell reached its floor and every read-back passed, 1 on
    an acknowledged loss or a control that is not clean (the run stops there, `run_state: stopped`), an incomplete
    cell or a failed read-back."""
    env, run_dir = ctx["env"], ctx["run_dir"]
    try:
        if matrix.get("load_step"):
            run_load_step(ctx, systems, matrix)
            phase1.save_environment(run_dir, env)
        for system in systems if matrix.get("control_seconds") else ():
            run_control(ctx, system, int(matrix["control_seconds"]))
            phase1.save_environment(run_dir, env)
        incomplete = run_cells(ctx, systems, matrix, lambda: phase1.save_environment(run_dir, env))
    except control.ControlStopped as stop:
        record_host_noise(env, ctx, sampler, noise_path)
        env["run_state"] = "stopped"
        env["events"].append({"at": utc_now(), "event": str(stop)})
        phase1.save_environment(run_dir, env)
        log(str(stop))
        log("FAIL: the load step or the no-fault control is not clean; no cell was measured")
        return 1
    except AcknowledgedLoss as loss:
        record_host_noise(env, ctx, sampler, noise_path)
        env["run_state"] = "stopped"
        env["events"].append({"at": utc_now(), "event": "run stopped: acknowledged records were lost"})
        phase1.save_environment(run_dir, env)
        print(str(loss), flush=True)
        log("FAIL: acknowledged records were lost; the finding is in logs/loss-finding.md")
        return 1
    except BaseException as exc:
        record_host_noise(env, ctx, sampler, noise_path)
        env["run_state"] = "interrupted"
        env["events"].append(phase1.interruption_event(exc))
        phase1.save_environment(run_dir, env)
        for system in SPEC:
            if system == "vtop" and ctx.get("kept_volumes"):
                continue  # the evidence the archive could not save
            try:
                cluster_down(system, ctx)
            except Exception:  # best effort on the way out
                pass
        raise
    record_host_noise(env, ctx, sampler, noise_path)
    env["run_state"] = "complete"
    env["finished_at"] = utc_now()
    env["fingerprint_check"] = schema.fingerprint(env)
    phase1.save_environment(run_dir, env)
    if remove_work:
        shutil.rmtree(ctx["work"], ignore_errors=True)
    for message in incomplete:
        log(message)
    if ctx["losses"]:
        log(f"FAIL: the read-back found missing or duplicated acknowledged records in {ctx['losses']}")
        return 1
    if incomplete:
        log(f"FAIL: {len(incomplete)} cells are under their ok-row floor; the report will refuse this run")
        return 1
    log(f"done: {ctx['csv']}")
    return 0


if __name__ == "__main__":
    sys.exit(entry())
