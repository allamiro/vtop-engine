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


def test_a_source_run_from_another_host_or_engine_is_refused():
    source = failover_rate.derive(PHASE_1)
    failover_rate.check_same(source, dict(source["same_as"]))
    with pytest.raises(failover_rate.RateRefused, match="host_logical_cpus was '18', here '4'"):
        failover_rate.check_same(source, {**source["same_as"], "host_logical_cpus": "4"})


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
    monkeypatch.setattr(failover, "host_facts", lambda _limits: facts)
    assert failover.main(["--rate-from", "20261109T232328Z", "--dry-run"]) == 0
    out = capsys.readouterr().out
    matrix = json.loads(out[out.index("\n{") :])
    assert matrix["offered_rate"] == 1186 and matrix["records_per_repetition"] == 1186 * 95
    assert matrix["rate_from"]["run_id"] == "20261109T232328Z" and matrix["control_seconds"] == 300
    assert matrix["partition_method"] == "iptables"
    assert matrix["vtop_batch"] == 23 and failover.default_vtop_batch(5000) == 100  # 20 ms, as the first runs
    # 12 cells of 10: 60 x 175 s + 60 x 200 s, and both controls.
    assert failover_plan.projected_hours(matrix) == pytest.approx((60 * 375 + 600 + 255) / 3600)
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


def _controlled(tmp_path, name, **values):
    env = cell_environment()
    env["matrix"]["control_seconds"] = 300
    rows, timeline = cell_run(env)
    directory = write_cell_run(tmp_path / name, env, rows, timeline)
    path = os.path.join(directory, control.FILE)
    fschema.write_header(path, control.COLUMNS)
    good = {"run_id": "fo-cells", "env_fingerprint": schema.fingerprint(env), "profile": "matched-timeouts",
            "status": "ok", "seconds": 300.4, "failovers": 0, "leader_epochs": 0, "controller_elections": 0,
            "longest_ack_gap_ms": 21.0, "verify": "passed"}
    fschema.append_rows(path, [{**good, "system": "kafka"}, {**good, "system": "vtop", **values}], control.COLUMNS)
    return directory


def test_a_recorded_run_is_refused_unless_every_control_is_clean(tmp_path):
    assert len(fschema.load_failover_run(_controlled(tmp_path, "clean")).control) == 2
    for name, values, why in (("red", {"status": "red", "failovers": 1, "note": "moved"}, "is red .1 failovers"),
                              ("short", {"seconds": 20}, "watched 20 s of the 300 s"),
                              ("once", {"system": "kafka"}, "one control for each"),
                              ("other", {"run_id": "x"}, "another run")):
        with pytest.raises(schema.ReportRefused, match=why):
            fschema.load_failover_run(_controlled(tmp_path, name, **values))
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


def test_the_driver_keeps_the_voter_that_answers(tmp_path):
    """Voter 1 is cut off (its read runs into the bound); the next reads start at the voter that answered."""
    bash = _bash()
    if bash is None:
        pytest.skip("the driver needs bash 5 (EPOCHREALTIME), as its image has")
    with open(os.path.join(KC, "vtop", "failover-driver.sh")) as handle:
        text = handle.read()
    function = text[text.index("read_lease() {") : text.index("observe_lease() {")]
    script = f"""set -u; OUT={tmp_path}; TOPIC_UUID=t; RANGE_UUID=r
timeout() {{ shift; "$@"; }}
vtopctl() {{ local c="$5"; c="${{c##*admin-}}"; echo "${{c%.yaml}}" >> "$OUT/asked"
  [[ "$c" == 1.yaml ]] && return 124
  echo '{{"lease": {{"holder_node_uuid": "aaaa-a2", "fencing_epoch": 4}}}}'; }}
{function}
read_lease producer; read_lease producer; read_lease observer"""
    done = subprocess.run([bash, "-c", script], capture_output=True, text=True)
    assert done.stdout.splitlines() == ["aaaa-a2 4"] * 3, done.stderr
    assert (tmp_path / "asked").read_text().split() == ["1", "2", "2", "1", "2"]


# ------------------------------------------------------------------------- the report


def test_the_page_states_the_host_the_run_was_made_on():
    pytest.importorskip("matplotlib")
    from kafka_compare import failover_report

    assert "Docker Desktop's VM" in failover_report.host_sentence({"docker_platform": "Docker Desktop 4.99"})
    assert "its own Docker Engine" in failover_report.host_sentence({"docker_platform": "Docker Engine - Community"})
    page = os.path.join(KC, "..", "..", "docs", "benchmarks", "kafka-failover.md")
    with open(page) as handle:
        text = handle.read()
    assert "Laptop, one host" not in text and "on its own Docker Engine" in text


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
