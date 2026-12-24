"""What the failover comparison gained after its cell matrix (#597): the offered rate from a throughput run, the
no-fault control, the packet-dropping partition, the client's metadata work (metric 6) and the evidence a leader
change leaves (metric 7); and run.py's `--compression` (#596).

No Docker: the decisions, the parsing and the refusals, with Docker stubbed out. Every stand-in answers in the
form the real tool prints (Kafka 4.3.2's log pattern and kafka-dump-log, vtopctl's JSON, `iptables -nvxL`).
"""
import copy
import csv
import json
import os
import shutil
import subprocess
import time

import kafka_compare_stub as stub
import pytest
from test_kafka_compare_failover_cells import (
    _csv_rows,
    _ctx,
    _Sampler,
    cell_environment,
    cell_run,
    write_cell_run,
)

from kafka_compare import (
    failover,
    failover_plan,
    failover_rate,
    partition,
    plan,
    profiles,
    run,
    schema,
)
from kafka_compare import failover_control as control
from kafka_compare import failover_evidence as evidence
from kafka_compare import failover_schema as fschema
from kafka_compare import failover_stats as fstats

KC = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "kafka_compare")
PHASE_1 = os.path.join(KC, "results", "20261109T232328Z")


# --------------------------------------------------------------------- --rate-from


def _throughput_run(tmp_path, change):
    """The committed phase-1 run with its rows changed by `change(row)` (None drops the row)."""
    directory = tmp_path / "source"
    directory.mkdir()
    shutil.copy2(os.path.join(PHASE_1, "environment.json"), directory)
    with open(os.path.join(PHASE_1, "results.csv"), newline="") as handle:
        reader = csv.DictReader(handle)
        rows = [change(dict(row)) for row in reader]
    with open(directory / "results.csv", "w", newline="") as handle:
        writer = csv.DictWriter(handle, reader.fieldnames)
        writer.writeheader()
        writer.writerows(row for row in rows if row is not None)
    return str(directory)


def _vtop_saturation(row):
    return (row["system"], row["mode"], row["record_size"]) == ("vtop", "saturation", "1024")


def test_the_rate_is_half_of_the_slower_systems_median_saturation():
    source = failover_rate.derive(PHASE_1)
    assert source["slower_system"] == "vtop" and source["median_records_per_sec"]["vtop"] == 2373.9
    assert source["rate"] == 1186 and source["load_pct"] == 50
    assert source["repetitions"] == {"kafka": 3, "vtop": 3}
    matrix = {"offered_rate": 1186, "rate_from": source}
    assert failover_rate.source_label(source) == "run:20261109T232328Z"
    assert failover_rate.problem(matrix, "run:20261109T232328Z") is None
    assert "50 % of the slower system's median saturation" in failover_rate.sentence(matrix)
    # A recorded run cannot name a source its rate does not follow from.
    assert "is 1186" in failover_rate.problem({**matrix, "rate_from": {**source, "rate": 5000},
                                               "offered_rate": 5000}, "run:20261109T232328Z")
    assert "'manual'" in failover_rate.problem(matrix, "manual")
    assert failover_rate.problem({"offered_rate": 5000}, "manual") is None  # the runs before --rate-from


def test_a_source_run_without_a_saturation_figure_is_refused(tmp_path):
    def failed(row):
        if _vtop_saturation(row):
            row.update(status="failed", note="timed out after 1800 s")
        return row

    with pytest.raises(failover_rate.RateRefused, match=r"0 ok saturation repetitions for vtop .*timed out after"):
        failover_rate.derive(_throughput_run(tmp_path, failed))


def test_a_source_run_that_did_not_measure_the_cell_is_refused(tmp_path, monkeypatch):
    loaded = schema.load_run(PHASE_1)
    rows = [row for row in loaded.rows if row["record_size"] == "100"]
    monkeypatch.setattr(schema, "load_run", lambda _dir: loaded._replace(rows=rows))
    with pytest.raises(failover_rate.RateRefused, match="no saturation row for kafka in the cell .*1024 B"):
        failover_rate.derive(PHASE_1)


def test_a_partial_or_missing_source_run_is_refused(tmp_path):
    partial = _throughput_run(tmp_path, lambda row: None if _vtop_saturation(row) else row)
    with pytest.raises(failover_rate.RateRefused, match="not a complete throughput run: results.csv is partial"):
        failover_rate.derive(partial)
    with pytest.raises(failover_rate.RateRefused, match="neither a run id under"):
        failover_rate.run_dir_of("no-such-run", str(tmp_path))


def test_a_source_run_from_another_host_disk_or_engine_is_refused(monkeypatch):
    source = failover_rate.derive(PHASE_1)
    monkeypatch.setattr(failover_rate, "engine_differs", lambda _commit: None)
    same = dict(source["same_as"])
    failover_rate.check_same(source, same)
    early = {key: same[key] for key in failover_rate.SAME}
    failover_rate.check_same(source, early)  # the disk is not known before Docker is asked
    for key, other in (("host_logical_cpus", "4"), ("host_disk", "another disk"), ("volume_filesystem", "xfs")):
        with pytest.raises(failover_rate.RateRefused, match=f"{key} was .*, here '{other}'"):
            failover_rate.check_same(source, {**same, key: other})
    monkeypatch.setattr(failover_rate, "engine_differs", lambda commit: f"{commit[:4]} differs")
    with pytest.raises(failover_rate.RateRefused, match="fb20 differs"):
        failover_rate.check_same(source, same)


def _commit(repo, name, text):
    path = repo / name
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text)
    git = ["git", "-C", str(repo), "-c", "user.name=t", "-c", "user.email=t@example.invalid", "-c",
           "commit.gpgsign=false"]
    subprocess.run([*git, "add", "-A"], check=True)
    subprocess.run([*git, "commit", "-qm", name], check=True)
    return subprocess.run([*git, "rev-parse", "HEAD"], check=True, capture_output=True, text=True).stdout.strip()


def test_every_build_input_of_the_engine_counts_and_the_harness_does_not(tmp_path):
    subprocess.run(["git", "init", "-q", str(tmp_path)], check=True)
    first = _commit(tmp_path, "crates/a.rs", "1")
    _commit(tmp_path, "benchmarks/x.py", "1")
    assert failover_rate.engine_differs(first, str(tmp_path)) is None
    lock = _commit(tmp_path, "Cargo.lock", "1")
    assert "Cargo.lock changed since" in failover_rate.engine_differs(first, str(tmp_path))
    assert failover_rate.engine_differs(lock, str(tmp_path)) is None
    _commit(tmp_path, "docker/Dockerfile", "FROM x")
    assert "docker changed since" in failover_rate.engine_differs(lock, str(tmp_path))
    assert "does not have" in failover_rate.engine_differs("b" * 40, str(tmp_path))
    assert "not recorded" in failover_rate.engine_differs(None, str(tmp_path))


def test_the_runner_needs_exactly_one_source_for_the_rate_before_any_docker_work(monkeypatch):
    monkeypatch.setattr(failover, "sh", lambda *_a, **_k: pytest.fail("Docker was asked"))
    with pytest.raises(SystemExit, match="the offered rate has no source"):
        failover.main([])
    with pytest.raises(SystemExit, match="give one of them"):
        failover.main(["--rate", "100", "--rate-from", "x"])
    with pytest.raises(SystemExit, match="did not measure what this run uses"):
        failover.main(["--rate-from", PHASE_1])


def test_a_dry_run_prints_the_matrix_and_its_hours_without_docker(monkeypatch, capsys):
    monkeypatch.setattr(failover, "sh", lambda *_a, **_k: pytest.fail("Docker was asked"))
    facts = failover_rate.derive(PHASE_1)["same_as"]
    monkeypatch.setattr(failover, "host_facts", lambda _limits: {key: facts[key] for key in failover_rate.SAME})
    monkeypatch.setattr(failover_rate, "engine_differs", lambda _commit: None)
    assert failover.main(["--rate-from", "20261109T232328Z", "--dry-run"]) == 0
    out = capsys.readouterr().out
    matrix = json.loads(out[out.index("\n{") :])
    assert matrix["offered_rate"] == 1186 and matrix["records_per_repetition"] == 1186 * 95
    assert matrix["rate_from"]["run_id"] == "20261109T232328Z" and matrix["control_seconds"] == 300
    assert matrix["partition_method"] == "iptables"
    assert matrix["vtop_batch"] == 24 and matrix["load_step"] == {"asked_rate": 1186, "fixed_batch": None}
    # 12 cells of 10: 60 x 175 s + 60 x 200 s, both controls and the load step.
    assert failover_plan.projected_hours(matrix) == pytest.approx((60 * 375 + 600 + 255 + 210) / 3600)
    assert "projected 6.5 h if every attempt is ok" in out
    with pytest.raises(SystemExit, match="is over --max-hours 2"):
        failover.main(["--rate", "100", "--dry-run", "--max-hours", "2"])


# ------------------------------------------------------------------------- roles


@pytest.mark.parametrize("fault, controller, leader", [
    ("kill9_leader_controller", 2, 2), ("kill9_leader", 1, 2), ("kill9_controller", 3, 1), ("kill9_leader", None, None),
    ("stop_leader", 1, None), ("partition_leader", 1, None), ("kill9_follower", 1, None)])
def test_a_fresh_cluster_is_started_with_the_leader_where_the_cell_needs_it(fault, controller, leader):
    steered = fstats.steer_leader(fault, controller)
    assert steered == leader
    if steered is not None:
        assert fstats.select_target(fault, steered, controller).target is not None


def test_kafka_gets_the_leader_as_preferred_replica_and_vtop_registers_it_first(tmp_path, monkeypatch):
    commands = []
    monkeypatch.setattr(failover, "cluster_down", lambda *_a: None)
    monkeypatch.setattr(failover, "compose", lambda *_a, **_k: None)
    monkeypatch.setattr(failover, "kafka_controller", lambda: 3)
    monkeypatch.setattr(failover.phase1, "client", lambda _s, command, **_k: commands.append(command))
    failover.kafka_up({}, "kill9_leader_controller")
    assert commands[-1][commands[-1].index("--replica-assignment") + 1] == "3:1:2"
    failover.kafka_up({}, "stop_leader")
    assert "--replica-assignment" not in commands[-1] and "--partitions" in commands[-1]

    asked = []

    def meta(_ctx, _raw, *args):
        asked.append(args)
        return {"current_leader": 2}

    monkeypatch.setattr(failover, "vtop_tool", lambda *a, **_k: subprocess.CompletedProcess(a, 0, "{}", ""))
    monkeypatch.setattr(failover, "vtop_meta", meta)
    monkeypatch.setattr(failover, "vtop_lease", lambda *_a: asked.append(("lease",)) or (failover.NODE_UUID[2], 1))
    assert failover.vtop_up({}, str(tmp_path), "kill9_leader_controller") == (2, 1)
    order = [args[2] if args[0] == "register-node" else "lease" for args in asked if args[0] in ("register-node",
                                                                                                  "lease")]
    assert order[:4] == [failover.NODE_UUID[2], "lease", failover.NODE_UUID[1], failover.NODE_UUID[3]]


def test_roles_that_moved_before_the_fault_refuse_the_repetition():
    row = {"controller_node": 1}
    failover.recheck(row, "controller", 1, 1)
    with pytest.raises(failover.Refused, match="was node 1 .* is now node 3 just before the fault"):
        failover.recheck(row, "controller", 1, 3)
    with pytest.raises(failover.Refused, match="could not be read"):
        failover.recheck(row, "controller", 1, None)
    assert "nothing was injected" in row["selector_note"]


# ----------------------------------------------------------------- the fault happened


@pytest.mark.parametrize("fault, state, why", [
    ("kill9_leader", "false 137", None), ("kill9_leader", "true 0", "is not stopped"),
    ("kill9_leader", "", "no answer"),
    ("stop_leader", "false 143", None), ("stop_leader", "false 137", "a kill, not an orderly stop")])
def test_a_kill_or_a_stop_that_did_not_happen_fails_the_repetition(monkeypatch, fault, state, why):
    monkeypatch.setattr(failover, "sh", lambda args, **_k: subprocess.CompletedProcess(args, 0, state + "\n", ""))
    monkeypatch.setattr(failover.time, "sleep", lambda _s: None)
    if why is None:
        failover.confirm_fault("kafka", fault, 1)
        return
    with pytest.raises(failover.FaultNotReached, match=why):
        failover.confirm_fault("kafka", fault, 1)


LISTING = """Chain INPUT (policy ACCEPT 10 packets, 600 bytes)
    pkts      bytes target     prot opt in     out     source               destination
     {i}     9000 DROP       all  --  !lo    *       0.0.0.0/0            0.0.0.0/0            /* vtop-failover-cut */
Chain OUTPUT (policy ACCEPT 10 packets, 600 bytes)
    pkts      bytes target     prot opt in     out     source               destination
     {o}     9000 DROP       all  --  *      !lo     0.0.0.0/0            0.0.0.0/0            /* vtop-failover-cut */
"""


def test_the_partition_drops_every_packet_but_loopback_and_proves_it(monkeypatch):
    ran = []
    answer = {"out": LISTING.format(i=120, o=80)}

    def sh(args, **_k):
        ran.append(args)
        return subprocess.CompletedProcess(args, 0, "4242\n" if "{{.State.Pid}}" in args else answer["out"], "")

    monkeypatch.setattr(failover, "sh", sh)
    pid = failover.cut_target({"partition_method": "iptables"}, "kafka", "partition_leader", 2)
    assert pid == 4242
    failover.inject("kafka", "partition_leader", 2, pid)
    assert ran[-1][:6] == ["sudo", "-n", "nsenter", "--target", "4242", "--net"]
    assert "INPUT ! -i lo" in ran[-1][-1] and "OUTPUT ! -o lo" in ran[-1][-1]
    failover.heal("kafka", 2, pid)
    assert ran[-1][-1].count("iptables -w 5 -D ") == 2
    # A cut through which nothing was dropped cut nothing.
    answer["out"] = LISTING.format(i=120, o=0)
    with pytest.raises(failover.FaultNotReached, match="the OUTPUT rule dropped no packet"):
        failover.heal("kafka", 2, pid)
    # The other method is judged too: the node must have been off its network.
    answer["out"] = '{"kc-kafka-bench": {}}'
    with pytest.raises(failover.FaultNotReached, match="was still on its network"):
        failover.heal("kafka", 2, None)
    assert failover.cut_target({"partition_method": "network-disconnect"}, "kafka", "partition_leader", 2) is None
    assert failover.cut_target({"partition_method": "iptables"}, "kafka", "kill9_leader", 2) is None


def _enter(tmp_path, script, ours="net:[2]", host="net:[1]", if_inet6=""):
    """Run one of partition.py's scripts with the namespaces and the IPv6 addresses it would see; (exit code,
    stderr, the iptables calls it made)."""
    (tmp_path / "if_inet6").write_text(if_inet6)
    script = script.replace("/proc/self/net/if_inet6", str(tmp_path / "if_inet6"))
    stubs = f"""readlink() {{ case "$1" in /proc/self/ns/net) echo '{ours}' ;; /proc/1/ns/net) echo '{host}' ;; esac; }}
iptables() {{ echo "$*" >> {tmp_path}/calls; }}
"""
    calls = tmp_path / "calls"
    calls.unlink(missing_ok=True)
    done = subprocess.run(["sh", "-c", stubs + script], capture_output=True, text=True, stdin=subprocess.DEVNULL)
    return done.returncode, done.stderr, calls.read_text().splitlines() if calls.exists() else []


@pytest.mark.parametrize("script", [partition.cut_script(), partition.heal_script()], ids=["cut", "heal"])
def test_the_rules_are_never_written_in_the_hosts_own_namespace(tmp_path, script):
    """A pid whose container died can belong to a host process by the time it is entered."""
    assert _enter(tmp_path, script, ours="net:[1]")[::2] == (97, [])
    code, said, calls = _enter(tmp_path, script, host="")
    assert (code, calls) == (97, []) and "cannot be compared" in said
    code, _said, calls = _enter(tmp_path, script)
    assert code == 0 and calls


def test_a_container_with_an_ipv6_address_is_not_called_cut_off(tmp_path):
    loopback = "00000000000000000000000000000001 01 80 10 80       lo\n"
    code, said, calls = _enter(tmp_path, partition.cut_script(), if_inet6=loopback
                               + "fe800000000000000042acfffe110002 1b 40 20 80     eth0\n")
    assert (code, calls) == (98, []) and "IPv6" in said
    code, _said, calls = _enter(tmp_path, partition.cut_script(), if_inet6=loopback)
    assert code == 0 and [call.split()[3] for call in calls] == ["INPUT", "OUTPUT"]


def test_a_host_that_cannot_drop_packets_is_refused_before_the_run(monkeypatch):
    monkeypatch.setattr(partition.platform, "system", lambda: "Darwin")
    with pytest.raises(SystemExit, match="needs a Linux host .*--partition-method network-disconnect"):
        partition.preflight(lambda *_a, **_k: None, "img")
    monkeypatch.setattr(partition.platform, "system", lambda: "Linux")

    def no_sudo(args, **_k):
        if args[0] == "sudo":
            raise RuntimeError("sudo: a password is required")
        return subprocess.CompletedProcess(args, 0, "77", "")

    with pytest.raises(SystemExit, match="a password is required.*passwordless sudo"):
        partition.preflight(no_sudo, "img")


# --------------------------------------------------------------------------- metric 6

T0 = 1_798_000_000_000  # 2026-12-23T04:26:40Z
CLIENT_LOG = """\
[2026-12-23 04:26:30,000] DEBUG [Producer clientId=p] Updated cluster metadata updateVersion 2 to X (org.apache.kafka.clients.Metadata)
[2026-12-23 04:26:41,000] WARN [Producer clientId=p] Connection to node 1 could not be established. (o.a.k.c.NetworkClient)
[2026-12-23 04:26:42,500] DEBUG [Producer clientId=p] Updated cluster metadata updateVersion 3 to X (org.apache.kafka.clients.Metadata)
[2026-12-23 04:26:43,500] INFO [Producer clientId=p] Rebootstrapping with [kafka-1:9092] (org.apache.kafka.clients.Metadata)
[2026-12-23 04:26:44,500] DEBUG [Producer clientId=p] Updated cluster metadata updateVersion 4 to X (org.apache.kafka.clients.Metadata)
[2026-12-23 04:28:00,000] DEBUG [Producer clientId=p] Updated cluster metadata updateVersion 5 to X (org.apache.kafka.clients.Metadata)
"""  # noqa: E501


def test_the_producers_metadata_work_is_counted_inside_the_window():
    assert fstats.kafka_metadata_activity(CLIENT_LOG, T0, T0 + 60_000) == (2, 1)
    # Logging that was not on is "could not count", never a zero.
    assert fstats.kafka_metadata_activity(CLIENT_LOG.splitlines()[1], T0, T0 + 60_000) is None
    driver = "\n".join(f"{(T0 + ms) * 1000} attempt={n} {what}" for n, ms, what in (
        (1, -30_000, "produce holder=x epoch=1"), (1, 900, "exit=1 acked=5 reason=interrupted"),
        (2, 1000, "produce holder=x epoch=1"), (3, 2000, "lease_unreadable"), (4, 70_000, "produce holder=y epoch=2")))
    assert fstats.vtop_lease_lookups(driver, T0, T0 + 60_000) == 2
    assert fstats.vtop_lease_lookups("start", T0, T0 + 60_000) is None


def test_metric_6_says_which_counts_are_after_the_fault_and_which_are_the_whole_repetitions():
    pytest.importorskip("matplotlib")
    from kafka_compare import failover_report

    env = cell_environment()
    env["matrix"]["metadata_window_s"] = 60
    rows, _ = cell_run(env)
    rows = [{key: str(value) for key, value in {**row, "metadata_refreshes": 4, "rebootstraps": 1}.items()}
            for row in rows]
    text = "\n".join(failover_report.metadata_section(env, rows, fschema.cases(env["matrix"])))
    assert "Metadata refreshes and rebootstraps are counted in the 60 s from the fault; failed sends and retries " \
           "over the whole repetition" in text
    assert "| fault | system | metadata refreshes, after the fault | rebootstraps, after the fault | " \
           "failed sends, whole repetition | retries, whole repetition |" in text


def test_the_producers_log_config_turns_on_the_class_the_counts_read():
    with open(failover.PRODUCER_LOG4J) as handle:
        text = handle.read()
    assert "org.apache.kafka.clients.Metadata" in text and "level: DEBUG" in text and "[%d] %p %m (%c)%n" in text
    command = failover.verifiable_producer("/raw")
    assert f"{failover.PRODUCER_LOG4J}:/failover-log4j2.yaml:ro" in command
    assert command.index("KAFKA_LOG4J_OPTS=-Dlog4j2.configurationFile=/failover-log4j2.yaml") < command.index(
        failover.KAFKA_IMAGE)


# --------------------------------------------------------------------------- metric 7


def _record(ms, kind, **data):
    return (f"| offset: 9 CreateTime: {ms} keySize: 4 valueSize: 30 sequence: -1 headerKeys: [] payload: "
            + json.dumps({"type": kind, "version": 0, "data": data}))


DUMP = "\n".join(["Dumping /m/00000000000000000000.log", "baseOffset: 9 lastOffset: 9 count: 1",
                  _record(T0 - 60_000, "TOPIC_RECORD", name="bench", topicId="tid"),
                  _record(T0 - 50_000, "PARTITION_CHANGE_RECORD", partitionId=0, topicId="tid", leader=2),
                  _record(T0 + 9_000, "PARTITION_CHANGE_RECORD", partitionId=0, topicId="other", leader=2),
                  _record(T0 + 9_100, "PARTITION_CHANGE_RECORD", partitionId=0, topicId="tid", leader=2, isr=[2, 3])])


def test_kafkas_own_record_of_the_change_is_found_and_only_this_one(tmp_path):
    items = evidence.kafka_items(DUMP, "0\n2\n0 0\n1 3500\n", "bench", 2, 0, T0)
    assert '"isr": [2, 3]' in items["transition_record"] and items["boundary"] == "1 3500"
    cell = evidence.write(items, str(tmp_path / "t"))
    assert evidence.parse(cell) == {"transition_record": "present", "boundary": "present",
                                    "quorum_answers": "not-kept"}
    assert (tmp_path / "t" / "boundary.txt").read_text() == "1 3500\n"
    # A change to another node, or before the fault, is not this transition; an unread file is not an absent record.
    gone = evidence.kafka_items(DUMP, None, "bench", 3, 0, T0)
    assert evidence.write(gone, str(tmp_path / "u")) == "transition_record=absent; boundary=unread; " \
                                                        "quorum_answers=not-kept"
    assert evidence.kafka_change_record(DUMP, "bench", 2, T0 + 10_000) is None
    assert evidence.kafka_boundary("0\n1\n0 0\n", 0) is None


def _link(epoch, holder, outcome):
    return {"epoch_from": epoch - 1, "epoch_to": epoch, "holder_to": holder, "outcome": outcome}


def test_vtops_transition_boundary_and_quorum_are_read_from_its_chain(tmp_path):
    established = {"kind": "established", "boundary_offset": 41, "votes": 2, "required": 2,
                   "quorum": [{"node_uuid": "b", "offset": 41}, {"node_uuid": "c", "offset": 41}]}
    chain = {"transitions": [_link(1, "a", {"kind": "established", "boundary_offset": 0}),
                             _link(2, "b", {"kind": "refused", "reason": "x"}), _link(3, "b", established)]}
    items = evidence.vtop_items(chain, "b", 1)
    assert items["boundary"] == "epoch 3 starts at offset 41" and '"required": 2' in items["quorum_answers"]
    assert set(evidence.parse(evidence.write(items, str(tmp_path / "v"))).values()) == {"present"}
    refused = evidence.vtop_items({"transitions": chain["transitions"][:2]}, "b", 1)
    assert refused["transition_record"] and refused["boundary"] == "" and refused["quorum_answers"] == ""
    assert set(evidence.vtop_items(chain, "z", 1).values()) == {""}  # no record of that change
    assert set(evidence.vtop_items(None, "b", 1).values()) == {None}  # nobody answered


@pytest.mark.parametrize("cell", ["transition_record=yes", "transition_record=present:0123456789ab", "x"])
def test_an_evidence_cell_the_report_cannot_read_is_refused(cell):
    with pytest.raises(ValueError):
        evidence.parse(cell)
    assert evidence.parse("") == {} == evidence.parse(evidence.NO_TRANSITION)


# ----------------------------------------------------------------- the no-fault control

CALM = control.Roles(1, 3, 2, 7)


@pytest.mark.parametrize("after, status, failovers, why", [
    (CALM, "ok", 0, ""),
    (CALM._replace(leader=2, leader_epoch=4), "red", 1, "partition leader node 1 -> 2"),
    (CALM._replace(leader_epoch=5), "red", 2, "2 new epochs"),  # away and back again: the same node, two failovers
    (CALM._replace(controller=3, controller_epoch=8), "red", 1, "1 elections"),
    (CALM._replace(leader_epoch=None), "failed", None, "could not read the leader epoch at the end"),
    (CALM._replace(controller_epoch=1), "failed", None, "went backwards")])
def test_a_control_counts_epochs_and_never_passes_what_it_could_not_read(after, status, failovers, why):
    row = control.verdict(CALM, after)
    assert row["status"] == status and row.get("failovers") == failovers and why in row.get("note", "")


def _control_run(tmp_path, monkeypatch, after, held=60, finished=True):
    """run_and_finish with a control whose window ends in `after`; returns (exit code, environment, cells run, dir)."""
    cells = []

    def fake(ctx, fault, raw, logs, row):
        assert fault == control.NO_FAULT and ctx["post_s"] == 60
        # More load than 5 + 30 + 60 s, so the watch can still last its 60 s after the roles were read.
        assert ctx["total"] == 100 * (95 + failover.CONTROL_MARGIN_S)
        ctx["control_window"] = {"before": CALM, "after": after, "from": 0.0, "to": float(held)}
        row.update(records_acked=ctx["total"], verify="passed", acked_lost=0)
        acks = [fstats.AckEvent(ms, n, 1) for n, ms in enumerate(range(0, 60_000, 10))]
        return acks, {"finished": finished, "how": "exit 0", "fault_vm_ms": 0.0, "origin_ms": 0.0}

    monkeypatch.setattr(failover, "run_kafka", fake)
    monkeypatch.setattr(failover, "save_node_logs", lambda *_a, **_k: None)
    monkeypatch.setattr(failover, "cluster_down", lambda *_a: None)
    monkeypatch.setattr(failover, "record_host_noise", lambda *_a: None)
    monkeypatch.setattr(failover.phase1, "save_environment", lambda *_a: None)
    monkeypatch.setattr(failover, "run_rep", lambda *a, **_k: cells.append(a[2]) or {"status": "ok"})
    ctx = _ctx(tmp_path, profiles.MATCHED)
    ctx["env"].update(events=[], run_id="r")
    fschema.write_header(os.path.join(ctx["run_dir"], control.FILE), control.COLUMNS)
    matrix = {"faults": ["kill9_leader"], "idempotence_off": [], "min_ok_per_cell": 1, "max_attempts_per_cell": 1,
              "control_seconds": 60}
    code = failover.run_and_finish(ctx, ["kafka"], matrix, _Sampler(), str(tmp_path / "n.csv"), False)
    assert ctx["total"] == 9500 and "post_s" not in ctx  # the cells get their own length back
    return code, ctx, cells


def test_a_quiet_control_lets_the_cells_run(tmp_path, monkeypatch):
    code, ctx, cells = _control_run(tmp_path, monkeypatch, CALM)
    assert code == 0 and cells == ["kill9_leader"] and ctx["env"]["run_state"] == "complete"
    (row,) = _csv_rows(os.path.join(ctx["run_dir"], control.FILE))
    assert (row["status"], row["failovers"], row["longest_ack_gap_ms"]) == ("ok", "0", "10")


@pytest.mark.parametrize("case, status, said", [
    ({"after": CALM._replace(leader=3, leader_epoch=4)}, "red", "is red: 1 failovers with nothing injected"),
    ({"after": CALM._replace(controller=None, controller_epoch=None)}, "failed", "gave no result: NO RESULT"),
    ({"after": CALM, "held": 12}, "failed", "watched 12 s of 60 s"),
    ({"after": CALM, "finished": False}, "failed", "producer incomplete")])
def test_a_control_that_is_red_or_has_no_result_stops_the_run_nonzero(tmp_path, monkeypatch, capsys, case, status,
                                                                      said):
    code, ctx, cells = _control_run(tmp_path, monkeypatch, **case)
    assert code == 1 and cells == [] and ctx["env"]["run_state"] == "stopped"
    (row,) = _csv_rows(os.path.join(ctx["run_dir"], control.FILE))
    assert row["status"] == status
    assert said in capsys.readouterr().out and said in ctx["env"]["events"][-1]["event"]


def _controlled(tmp_path, name, asked=300, **values):
    env = cell_environment()
    env["matrix"]["control_seconds"] = asked
    rows, timeline = cell_run(env)
    directory = write_cell_run(tmp_path / name, env, rows, timeline)
    path = os.path.join(directory, control.FILE)
    fschema.write_header(path, control.COLUMNS)
    good = {"run_id": "fo-cells", "env_fingerprint": schema.fingerprint(env), "profile": "matched-timeouts",
            "status": "ok", "seconds": 300.4, "failovers": 0, "leader_epochs": 0, "controller_elections": 0,
            "longest_ack_gap_ms": 21.0, "acked_per_sec": 99.8, "offered_rate": 100, "verify": "passed"}
    fschema.append_rows(path, [{**good, "system": "kafka"}, {**good, "system": "vtop", **values}], control.COLUMNS)
    return directory


def test_a_recorded_run_is_refused_unless_every_control_is_clean(tmp_path):
    assert len(fschema.load_failover_run(_controlled(tmp_path, "clean")).control) == 2
    for name, values, why in (("red", {"status": "red", "failovers": 1, "note": "moved"}, "is red .1 failovers"),
                              ("short", {"seconds": 20}, "watched 20 s of the 300 s"),
                              ("slow", {"acked_per_sec": 50}, "vtop: NO RESULT: rate not sustained: .* 50/s of 100/s"),
                              ("stalled", {"longest_ack_gap_ms": 8000}, "stalled for 8.0 s"),
                              ("unrated", {"acked_per_sec": ""}, "acked_per_sec and longest_ack_gap_ms are"),
                              ("once", {"system": "kafka"}, "one control for each"),
                              ("other", {"run_id": "x"}, "another run")):
        with pytest.raises(schema.ReportRefused, match=why):
            fschema.load_failover_run(_controlled(tmp_path, name, **values))
    with pytest.raises(schema.ReportRefused, match="a control of 59 s; 60 s is the shortest"):
        fschema.load_failover_run(_controlled(tmp_path, "tiny", asked=59))
    missing = _controlled(tmp_path, "missing")
    os.remove(os.path.join(missing, control.FILE))
    with pytest.raises(schema.ReportRefused, match="no control.csv"):
        fschema.load_failover_run(missing)


# ------------------------------------------------------------------------- the driver


def _bash():
    for path in ("/opt/homebrew/bin/bash", "/usr/bin/bash", "/bin/bash"):
        if os.path.exists(path):
            major = subprocess.run([path, "-c", "echo ${BASH_VERSINFO[0]}"], capture_output=True, text=True).stdout
            if int(major) >= 5:
                return path
    return None


# A `timeout` for a host without coreutils, and voters by their admin config: 1 never answers, 2 answers with the
# epoch in $OUT/two, 3 with the one in $OUT/three.
DRIVER_STUBS = r"""
timeout() { local s="$1" p w code; shift; "$@" & p=$!; ( sleep "$s"; kill "$p" ) >/dev/null 2>&1 & w=$!
  wait "$p"; code=$?; kill "$w" 2>/dev/null; [[ "$code" == 143 ]] && code=124
  return "$code"; }
vtopctl() { local v="${*: -1}"; v="${v##*admin-}"; v="${v%.yaml}"; echo "$v" >> "$OUT/asked"
  case "$v" in 1) exec sleep 20 ;; 2) e="$(cat "$OUT/two")" ;; 3) sleep 0.15; e="$(cat "$OUT/three")" ;; esac
  [[ "$*" == *status* ]] && { echo "{\"current_leader\": $v, \"current_term\": $e}"; return; }
  echo "{\"lease\": {\"holder_node_uuid\": \"aaaa-a$v\", \"fencing_epoch\": $e}}"; }
"""


def _driver(tmp_path, commands, two="4", three="4"):
    """The driver's own voter functions over the stubbed voters; what `commands` prints."""
    bash = _bash()
    if bash is None:
        pytest.skip("the driver needs bash 5 (EPOCHREALTIME), as its image has")
    (tmp_path / "two").write_text(two)
    (tmp_path / "three").write_text(three)
    text = _text(os.path.join(KC, "vtop", "failover-driver.sh"))
    functions = text[text.index("now_us()") : text.index("client_config() {")]
    script = f"set -u; OUT={tmp_path}; TOPIC_UUID=t; RANGE_UUID=r; VOTER_SECONDS=0.5; HEAD_START_SECONDS=0.1\n" \
             f"{DRIVER_STUBS}\n{functions}\n{commands}"
    done = subprocess.run([bash, "-c", script], capture_output=True, text=True, timeout=60)
    return done.stdout.split("\n")[:-1]


def _text(path):
    with open(path) as handle:
        return handle.read()


def test_a_voter_that_is_cut_off_costs_the_driver_nothing(tmp_path):
    """Voter 1, which each lookup asks first, never answers: the lookup takes voter 2's answer at once instead of
    waiting for it (2 s, before), and no answer at all is bounded at one request."""
    out = _driver(tmp_path, """
        a=$EPOCHREALTIME; first_answer lease producer 0; b=$EPOCHREALTIME; echo $(( (${b/./} - ${a/./}) / 1000 ))
        first_answer status status-observer 0.1
        : > "$OUT/two"; : > "$OUT/three"
        a=$EPOCHREALTIME; first_answer lease producer 0 || echo none; b=$EPOCHREALTIME
        echo $(( (${b/./} - ${a/./}) / 1000 ))""")
    assert out[0] == "aaaa-a2 4" and int(out[1]) < 450, out
    assert out[2] == "2 4" and out[3] == "none" and int(out[4]) < 1500, out


def test_the_driver_never_goes_back_to_a_leader_it_knows_is_replaced(tmp_path):
    """Voter 2 answers first but lags at epoch 4: once 5 has been seen, voter 3's later answer is the one taken."""
    seen = 'echo 5 > "$OUT/epoch.producer"; first_answer lease producer 0'
    assert _driver(tmp_path, seen, three="5") == ["aaaa-a3 5"]


def test_the_observers_write_changes_and_never_hide_a_failed_reading(tmp_path):
    out = _driver(tmp_path, """
        observe lease lease.log 0.05 & p=$!
        sleep 1.5; : > "$OUT/two"; : > "$OUT/three"; sleep 1.5; echo 5 > "$OUT/two"; sleep 1.5
        touch "$OUT/done"; wait "$p"; cut -d' ' -f2- "$OUT/lease.log" | uniq""")
    assert out == ["aaaa-a2 4", "unreadable", "aaaa-a2 5"]


def test_the_driver_gives_up_on_a_leader_that_does_not_accept_a_connection(tmp_path):
    """The whole driver, with `/dev/tcp` standing for a node whose packets are dropped: the attempt ends at the
    connect bound, is recorded as that, and the leader is looked up again; nothing is produced to it."""
    bash = _bash()
    if bash is None:
        pytest.skip("the driver needs bash 5 (EPOCHREALTIME), as its image has")
    text = _text(os.path.join(KC, "vtop", "failover-driver.sh")).replace("OUT=/out", f"OUT={tmp_path}")
    assert 'CONNECT_SECONDS="${CONNECT_SECONDS:-10}"' in text
    connect = 'bash -c "exec 3<>/dev/tcp/vtop-$node/9400"'
    assert text.count(connect) == 1
    # Node 2 never accepts; node 3 does, and takes every record.
    text = text.replace(connect, 'bash -c "[ $node = 3 ] || exec sleep 20"')
    stubs = DRIVER_STUBS + """
vtop-node() { echo "$*" > "$OUT/produced"; echo 10 > "$OUT/acked"; echo 5 > "$OUT/acks.log"; }
"""
    (tmp_path / "two").write_text("4")
    (tmp_path / "three").write_text("4")
    script = tmp_path / "driver.sh"
    script.write_text(stubs + text)
    env = {**os.environ, "TOTAL": "10", "RATE": "10", "BATCH": "1", "VALUE_BYTES": "8", "ANCHOR_US": "1",
           "CONNECT_SECONDS": "1"}
    run_ = subprocess.Popen([bash, str(script)], env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    try:
        log = tmp_path / "driver.log"
        for _ in range(200):
            if log.exists() and "exit=" in log.read_text():
                break
            time.sleep(0.05)
        (tmp_path / "three").write_text("5")  # node 3 takes over
        (tmp_path / "two").write_text("")
        run_.wait(timeout=60)
    finally:
        run_.kill()
    lines = [line.split(" ", 1)[1] for line in log.read_text().splitlines()]
    assert lines[1] == "attempt=1 produce holder=aaaa-a2 epoch=4 addr=vtop-2:9400 first=0"
    assert lines[2] == "attempt=1 exit=124 acked=0 reason=connection setup timed out after 1 s"
    assert "--addr vtop-3:9400" in (tmp_path / "produced").read_text() and lines[-1].startswith("done acked=10")
    assert fstats.driver_summary(log.read_text())["reasons"]["connection setup timeout"] >= 1
    assert "aaaa-a3 5" in (tmp_path / "lease.log").read_text() and "3 5" in (tmp_path / "meta.log").read_text()


# ------------------------------------------------------------------------- the report


def test_the_page_states_the_host_the_run_was_made_on():
    pytest.importorskip("matplotlib")
    from kafka_compare import failover_report

    assert "Docker Desktop's VM" in failover_report.host_sentence({"docker_platform": "Docker Desktop 4.99"})
    host = failover_report.host_sentence({"docker_platform": "Docker Engine - Community"})
    assert host == "Every node ran on one host, on the host's Docker Engine"
    page = os.path.join(KC, "..", "..", "docs", "benchmarks", "kafka-failover.md")
    with open(page) as handle:
        text = handle.read()
    assert "Laptop, one host" not in text and "on the host's Docker Engine" in text and "own Docker" not in text


def test_a_run_whose_rate_or_partition_is_not_what_its_rows_say_is_refused(tmp_path):
    """The report's checks on what the matrix records beside its cells, through the loader."""
    def load(name, change):
        env = cell_environment()
        change(env)
        rows, timeline = cell_run(env)
        return fschema.load_failover_run(write_cell_run(tmp_path / name, env, rows, timeline))

    source = {**failover_rate.derive(PHASE_1), "rate": 100}
    assert load("as-recorded", lambda env: None).rows
    with pytest.raises(schema.ReportRefused, match="rate_source 'manual', but the matrix records 'run:2026"):
        load("rate", lambda env: env["matrix"].update(rate_from=source))
    with pytest.raises(schema.ReportRefused, match="not a load record"):
        load("load", lambda env: env["matrix"].update(load_step={"asked_rate": 100}))
    with pytest.raises(schema.ReportRefused, match="partition"):
        load("method", lambda env: (env["matrix"].update(partition_method="iptables"),
                                    env["comparable"].update(partition_method="network-disconnect")))
    with pytest.raises(schema.ReportRefused, match="partition"):
        load("unknown", lambda env: (env["matrix"].update(partition_method="magic"),
                                     env["comparable"].update(partition_method="magic")))


def test_a_new_run_on_linux_has_one_clock_and_the_first_runs_say_what_theirs_added(monkeypatch):
    pytest.importorskip("matplotlib")
    from kafka_compare import failover_report

    probed = []
    monkeypatch.setattr(failover, "clock_probe", lambda name: probed.append(name) or (31.0, 2.0))
    ctx = {"env": {"comparable": {"docker_platform": "Docker Engine - Community"}}}
    monkeypatch.setattr(failover.platform, "system", lambda: "Linux")
    assert failover.read_clock(ctx, "x") == (0.0, 0.0) and probed == []
    for name, system in (("Docker Desktop 4.99", "Darwin"), ("Docker Desktop 4.99", "Linux")):
        ctx["env"]["comparable"]["docker_platform"] = name
        monkeypatch.setattr(failover.platform, "system", lambda system=system: system)
        assert failover.read_clock(ctx, "x") == (31.0, 2.0)
    linux = {"docker_platform": "Docker Engine - Community"}
    rows = [{"clock_offset_ms": "26.4", "status": "failed"}, {"clock_offset_ms": "31.0", "status": "failed"}]
    old = " ".join(failover_report.method_text(linux, rows=rows).split())
    assert "(26 to 31 ms) is the probe's own delay: every time to new leader here reads that much too short" in old
    new = " ".join(failover_report.method_text({**linux, "clock": "shared"}, rows=rows).split())
    assert "no correction is applied" in new and "docker exec date" not in new


def test_the_page_draws_the_control_and_metrics_6_and_7(tmp_path):
    pytest.importorskip("matplotlib")
    from kafka_compare import failover_report

    env = cell_environment()
    env["comparable"]["docker_platform"] = "Docker Engine - Community"
    env["matrix"].update(metadata_window_s=60, control_seconds=300, partition_method="iptables", heal_after_s=30)
    rows, _ = cell_run(env)
    for row in rows:
        kafka = row["system"] == "kafka"
        row.update(metadata_refreshes=4, rebootstraps=1 if kafka else "",
                   evidence_flags="transition_record=present:0123456789ab; boundary=unread; quorum_answers="
                                  + ("not-kept" if kafka else "absent"))
    rows = [{key: str(value) for key, value in row.items()} for row in rows]
    cases = fschema.cases(env["matrix"])
    seen = "\n".join(failover_report.metadata_section(env, rows, cases))
    assert "| kill -9 of the leader (F1) | Kafka | 4 (4 - 4) | 1 (1 - 1) |" in seen
    assert "| kill -9 of the leader (F1) | VTOP | 4 (4 - 4) | none exists |" in seen
    left = "\n".join(failover_report.evidence_section(env, rows, cases))
    assert "| Kafka | 10 | 10 of 10 | 0 of 10 (10 unread) | not kept, by design |" in left
    assert "| VTOP | 10 | 10 of 10 | 0 of 10 (10 unread) | 0 of 10 |" in left
    method = failover_report.method_text(env["comparable"], True, env["matrix"])
    assert "dropped by iptables" in method and "network disconnect" not in method
    assert "given on the command line" in method and "well under both" not in method
    assert "every timeout at the client's default" not in " ".join(method.split())
    # An older cell run has none of it, and its page says so.
    old = cell_environment()
    assert failover_report.metadata_section(old, rows, cases) == []
    assert failover_report.evidence_section(old, rows, cases) == []
    assert "**A no-fault control:**" in failover_report.not_measured_cells(old)


# ----------------------------------------------------------------------- --compression


def _args(*extra):
    return run.build_parser().parse_args(["--sizes", "1024", "--sat-records", "1024:1000", *extra])


def test_compression_is_one_axis_value_and_none_changes_nothing():
    plain, packed = _args(), _args("--compression", "zstd")
    assert run.build_matrix(plain, *run.check_args(plain))["compressions"] == ["none"]
    matrix = run.build_matrix(packed, *run.check_args(packed))
    assert matrix["compressions"] == ["zstd"]
    plan.check_matrix(matrix)
    assert {key[5] for key in plan.expected_keys(matrix)} == {"zstd"}
    command = run.producer_command("vtop", 10, 1024, -1, 1)
    assert command[-2:] == ["acks=all", "compression.type=none"] == list(run.PRODUCER_PROPS)
    assert run.producer_command("kafka", 10, 1024, -1, 1, "zstd")[-2:] == ["acks=all", "compression.type=zstd"]
    assert run.codec_args({}) == {} and run.codec_args({"compression": "zstd"}) == {"compression": "zstd"}


def test_a_codec_the_gateway_does_not_serve_is_refused_before_docker(monkeypatch):
    with open(os.path.join(KC, "..", "..", run.GATEWAY_CODECS)) as handle:
        assert run.gateway_codecs(handle.read()) == ["gzip", "zstd"]
    monkeypatch.setattr(run, "read_gateway_codecs", lambda: ["gzip"])
    with pytest.raises(SystemExit, match="gateway at HEAD serves gzip"):
        run.check_args(_args("--compression", "zstd"))
    monkeypatch.setattr(run, "read_gateway_codecs", lambda: [])
    with pytest.raises(SystemExit, match="no codec this harness can read"):
        run.check_args(_args("--compression", "zstd"))


CONFIG_DUMP = """[2026-12-23 04:26:30,000] INFO ProducerConfig values:
\tacks = -1
\tcompression.type = {}
 (org.apache.kafka.common.config.AbstractConfig)
"""


def _compressed_run(tmp_path, monkeypatch, codec, ran):
    """run.main over the stubbed throughput harness with `--compression codec`, its producer dumping `ran`; what
    each producer call and each smoke test was asked for."""
    asked = {"smoke": [], "warm-up": [], "timed": []}
    stub.install(run, str(tmp_path / "root"), set_attr=monkeypatch.setattr)
    produce = run.run_producer

    def run_producer(system, records, size, rate, timeout, info_logging=False, compression="none"):
        asked["warm-up" if info_logging else "timed"].append(compression)
        result, note, wall, output = produce(system, records, size, rate, timeout, info_logging)
        return result, note, wall, (CONFIG_DUMP.format(ran) if info_logging else "") + output

    monkeypatch.setattr(run, "run_producer", run_producer)
    monkeypatch.setattr(run, "smoke", lambda *_a, compression="none", **_k: asked["smoke"].append(compression))
    monkeypatch.setattr(run, "read_gateway_codecs", lambda: ["zstd"])
    args = [*stub.ARGS, "--run-id", "c", "--compression", codec, "--no-e2e", "--no-resources"]
    try:
        return run.main(args), asked
    except run.CompressionNotApplied as exc:
        return exc, asked


def test_every_producer_of_a_compressed_run_uses_the_codec_and_must_say_so(tmp_path, monkeypatch):
    code, asked = _compressed_run(tmp_path, monkeypatch, "zstd", "zstd")
    assert code == 0 and {name: set(codecs) for name, codecs in asked.items()} == {
        "smoke": {"zstd"}, "warm-up": {"zstd"}, "timed": {"zstd"}}
    loaded = schema.load_run(str(tmp_path / "root" / "results" / "c"))
    assert {row["compression"] for row in loaded.rows} == {"zstd"}


def test_a_compressed_run_whose_producer_used_another_codec_times_nothing(tmp_path, monkeypatch):
    stopped, asked = _compressed_run(tmp_path, monkeypatch, "zstd", "none")
    assert isinstance(stopped, run.CompressionNotApplied) and asked["timed"] == []


def test_a_codec_the_producer_did_not_run_with_stops_the_run():
    run.confirm_compression("kafka", "zstd", {"compression.type": "zstd"})
    run.confirm_compression("kafka", "none", None)  # as before: an unread dump is an event, not a stop
    with pytest.raises(run.CompressionNotApplied, match="says compression.type=none"):
        run.confirm_compression("vtop", "zstd", {"compression.type": "none"})
    with pytest.raises(run.CompressionNotApplied, match="could not be read"):
        run.confirm_compression("vtop", "zstd", None)


def test_the_gap_table_states_the_engine_that_ran(tmp_path):
    from kafka_compare import report

    env = copy.deepcopy(schema.load_run(PHASE_1).environment)
    assert report.gateway_gaps(env) == report.GATEWAY_GAPS  # phase 1 is drawn as it was
    env["observed"]["vtop_gateway_codecs"] = ["gzip", "zstd"]
    row = next(gap for gap in report.gateway_gaps(env) if gap[0] == "Compressed batches")
    assert "compression.type=snappy or lz4" in row[1] and "decompresses gzip and zstd" in row[3]
