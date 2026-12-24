"""failover.py driven end to end over a simulated cluster (failover_lab.py): what a repetition, the control, the load
step and a whole run do when the lab under them misbehaves (#597).

A repetition whose role moved, whose observer cannot say, whose container survived its kill or whose cut dropped no
packet is never `ok`; nor is one whose producer was behind before the fault. Each case goes through the real
`run_kafka` and `run_vtop`.
"""
import json
import os

import pytest
from failover_lab import Lab
from test_kafka_compare_failover_cells import _csv_rows, _ctx

from kafka_compare import failover, failover_load, failover_plan, profiles, schema
from kafka_compare import failover_control as control
from kafka_compare import failover_evidence as evidence
from kafka_compare import failover_schema as fschema
from kafka_compare import failover_stats as fstats

SYSTEMS = ("kafka", "vtop")


def _rep(tmp_path, monkeypatch, system, fault, method="iptables", idempotence="on", **planted):
    """One repetition over a lab with `planted` in it: (its row, the lab, its context)."""
    lab = Lab(**planted).install(monkeypatch)
    ctx = _ctx(tmp_path, profiles.MATCHED)
    ctx["env"]["comparable"]["docker_platform"] = "Docker Engine - Community"
    ctx["env"]["observed"] = {"kafka_broker_1_config": {}}
    ctx.update(vtop_batch=2, partition_method=method, keep_raw=True)
    return failover.run_rep(ctx, system, fault, 1, idempotence), lab, ctx


# --------------------------------------------------------------- a repetition as it should be


@pytest.mark.parametrize("system", SYSTEMS)
@pytest.mark.parametrize("fault", fstats.FAULTS)
def test_every_fault_is_measured_on_the_node_its_cell_names(tmp_path, monkeypatch, system, fault):
    row, lab, _ctx_ = _rep(tmp_path, monkeypatch, system, fault)
    assert row["status"] == "ok", row.get("note")
    leader, controller = row["leader_node"], row["controller_node"]
    neither = min({1, 2, 3} - {leader, controller})
    target = {"kill9_leader_controller": controller, "kill9_controller": controller,
              "kill9_follower": neither}.get(fault, leader)
    assert row["faulted_node"] == target and [int(word[-1]) for word in lab.faults] == [target]
    # F1, F1c and F2 are steered: the lab's own choice of leader (node 1, controller 2) is not F1c's.
    assert (leader == controller) == (fault == "kill9_leader_controller") == bool(row["leader_was_controller"])
    if target == leader:
        assert row["time_to_leader_ms"] == pytest.approx(3000, abs=1)  # one clock: no correction is applied
        assert 3900 <= row["unavailability_ms"] <= 4100 and row["new_leader_node"] != leader
    assert row["clock_offset_ms"] == 0 and row["verify"] == "passed" and row["acked_lost"] == 0


@pytest.mark.parametrize("system", SYSTEMS)
def test_metrics_6_and_7_are_recorded_for_a_leader_change(tmp_path, monkeypatch, system):
    row, _lab, ctx = _rep(tmp_path, monkeypatch, system, "kill9_leader")
    states = evidence.parse(row["evidence_flags"])
    assert states == {"transition_record": "present", "boundary": "present",
                      "quorum_answers": "present" if system == "vtop" else "not-kept"}
    kept = os.path.join(ctx["run_dir"], "logs", fschema.rep_tag(system, "kill9_leader", 1, "on"))
    assert os.path.getsize(os.path.join(kept, "transition", "record.txt"))
    assert os.path.exists(os.path.join(kept, "quorum.jsonl" if system == "kafka" else "meta.log"))
    # Kafka's log holds one refresh before the fault and two after it; the driver looked the lease up once after it.
    assert (row["metadata_refreshes"], row.get("rebootstraps")) == ((2, 0) if system == "kafka" else (1, None))


# ------------------------------------------------------------------------ a role that moved


@pytest.mark.parametrize("system", SYSTEMS)
@pytest.mark.parametrize("fault, move, said", [
    ("kill9_leader", "leader", "the partition leader was node"),
    ("stop_leader", "leader", "the partition leader was node"),
    ("partition_leader", "leader", "the partition leader was node"),
    ("kill9_leader", "controller", "the controller was node 2 .* is now node 1"),
    ("kill9_controller", "controller", "the controller was node 2"),
    ("kill9_follower", "controller", "the controller was node 2"),
    ("kill9_leader", "unreadable", "the partition leader was node .* could not be read"),
    ("stop_leader", "unreadable", "could not be read"),
    ("kill9_controller", "observer", "could not be read"),
    ("partition_leader", "observer", "could not be read")])
def test_a_role_that_moved_or_cannot_be_read_injects_nothing(tmp_path, monkeypatch, system, fault, move, said):
    # One second before the fault, 14 s after the harness used to read the controller.
    row, lab, _ = _rep(tmp_path, monkeypatch, system, fault, move=move, when=34)
    assert row["status"] == "refused" and lab.faults == [], row
    pytest.raises(AssertionError, _raise, row["selector_note"]).match(said)


def _raise(text):
    raise AssertionError(text)


@pytest.mark.parametrize("system", SYSTEMS)
@pytest.mark.parametrize("fault", ["stop_leader", "partition_leader"])
def test_a_fault_on_the_leader_whatever_the_controller_publishes_the_controller_of_that_moment(
        tmp_path, monkeypatch, system, fault):
    row, _lab, _ = _rep(tmp_path, monkeypatch, system, fault, move="controller")
    assert row["status"] == "ok", row.get("note")
    # Node 2 was the controller when the target was chosen; node 1, the partition leader, is when it is hit.
    assert (row["leader_node"], row["controller_node"], row["leader_was_controller"]) == (1, 1, True)


# ----------------------------------------------------------------- a fault that did not happen


@pytest.mark.parametrize("system", SYSTEMS)
@pytest.mark.parametrize("fault", ["kill9_leader", "kill9_leader_controller", "kill9_controller", "kill9_follower",
                                   "stop_leader"])
def test_a_container_that_survives_its_kill_fails_the_repetition(tmp_path, monkeypatch, system, fault):
    row, _lab, _ = _rep(tmp_path, monkeypatch, system, fault, survives=True)
    assert row["status"] == "failed" and "fault not reached" in row["note"] and "is not stopped" in row["note"]


@pytest.mark.parametrize("system", SYSTEMS)
@pytest.mark.parametrize("dropped, chain", [((0, 0), "INPUT and OUTPUT"), ((9, 0), "OUTPUT"), ((0, 9), "INPUT")])
def test_a_cut_that_dropped_no_packet_fails_the_repetition(tmp_path, monkeypatch, system, dropped, chain):
    row, _lab, _ = _rep(tmp_path, monkeypatch, system, "partition_leader", dropped=dropped)
    assert row["status"] == "failed" and f"the {chain} rule dropped no packet" in row["note"]


@pytest.mark.parametrize("system", SYSTEMS)
def test_the_method_asked_for_is_the_one_that_cuts(tmp_path, monkeypatch, system):
    _row, lab, _ = _rep(tmp_path, monkeypatch, system, "partition_leader")
    assert lab.faults == ["cut 1"]
    pid_read = max(n for n, args in enumerate(lab.commands) if "{{.State.Pid}}" in args)
    cut = next(n for n, args in enumerate(lab.commands) if args[0] == "sudo")
    assert cut == pid_read + 1  # looked up at the cut, not while the load was still warming up


# --------------------------------------------------------------- a load that was not carried


@pytest.mark.parametrize("system", SYSTEMS)
def test_a_repetition_that_did_not_sustain_the_rate_before_the_fault_is_not_ok(tmp_path, monkeypatch, system):
    row, _lab, ctx = _rep(tmp_path, monkeypatch, system, "kill9_leader", acked_share=0.8)
    assert row["status"] == "failed", row
    assert "rate not sustained before the fault: acknowledged 80/s of 100/s" in row["note"]
    assert not row.get("unavailability_ms") and _csv_rows(ctx["timeline"]) == []


# ------------------------------------------------------------------------------ whole runs


def _main(tmp_path, monkeypatch, *args, lab=None, **planted):
    """`failover.main` over a lab: (exit code, its run directory, the lab)."""
    root = tmp_path / "root"
    root.mkdir()
    lab = Lab(**planted).install(monkeypatch, str(root))
    code = failover.main(["--rate", "100", "--run-id", "r", "--control-seconds", "60", "--profile", "matched-timeouts",
                          "--min-ok", "1", "--max-attempts", "1", *args])
    return code, str(root / "results" / "r"), lab


def _environment(run_dir):
    with open(os.path.join(run_dir, "environment.json")) as handle:
        return json.load(handle)


def test_a_whole_run_is_recorded_and_its_report_accepts_it(tmp_path, monkeypatch):
    code, run_dir, lab = _main(tmp_path, monkeypatch, "--faults", "kill9_leader,partition_leader", "--min-ok", "10",
                               "--max-attempts", "20")
    assert code == 0 and lab.preflights == 1
    run = fschema.load_failover_run(run_dir)
    assert [row["status"] for row in run.rows] == ["ok"] * 40
    # What --partition-method says is what every partition did, on both systems.
    assert run.environment["matrix"]["partition_method"] == "iptables"
    assert sorted(set(lab.faults)) == ["cut 1", "kill 1"] and lab.faults.count("cut 1") == 20
    step = run.environment["matrix"]["load_step"]
    assert step["measured"]["vtop"]["ms_per_ack"] == pytest.approx(5.0, rel=0.01) and step["probe_batch"] == 2
    assert run.environment["comparable"]["clock"] == "shared"
    for row in run.control:
        assert (row["status"], row["failovers"]) == ("ok", "0")
        assert float(row["acked_per_sec"]) == pytest.approx(100, abs=2) and row["offered_rate"] == "100"
    from kafka_compare import failover_report
    seen = "\n".join(failover_report.control_section(run))
    assert "100 of 100 records/s" in seen and "under 95% of the offered rate, or stalled for 3 s" in seen


def test_the_run_uses_the_partition_method_it_was_given(tmp_path, monkeypatch):
    code, run_dir, lab = _main(tmp_path, monkeypatch, "--faults", "partition_leader", "--partition-method",
                               "network-disconnect")
    assert code == 0 and lab.preflights == 0 and set(lab.faults) == {"network 1"}
    assert _environment(run_dir)["comparable"]["partition_method"] == "network-disconnect"


def test_a_host_that_cannot_cut_a_node_off_is_refused_before_anything_is_measured(tmp_path, monkeypatch):
    root = tmp_path / "root"
    root.mkdir()
    lab = Lab().install(monkeypatch, str(root))

    def refuse(*_a, **_k):
        raise SystemExit("cannot cut")

    monkeypatch.setattr(failover.partition, "preflight", refuse)
    with pytest.raises(SystemExit, match="cannot cut"):
        failover.main(["--rate", "100", "--faults", "partition_leader"])
    assert not (root / "results").exists() and lab.faults == []
    assert failover.main(["--rate", "100", "--faults", "kill9_leader", "--min-ok", "1", "--control-seconds", "0"]) == 0


# ----------------------------------------------------------------------------- the control


@pytest.mark.parametrize("planted, status, said", [
    ({"acked_share": 0.5}, "failed", "rate not sustained: acknowledged"),
    ({"stall_s": 8.0}, "failed", "acknowledgements stalled for 8.0 s with nothing injected"),
    ({"move": "leader", "when": 60}, "red", "1 failovers with nothing injected"),
    ({"move": "controller", "when": 60}, "red", "1 failovers with nothing injected"),
    ({"move": "both", "when": 60}, "red", "2 failovers with nothing injected"),
    ({"move": "observer", "when": 60, "only": "kafka"}, "failed", "could not read the leader at the end"),
    ({"move": "unreadable", "when": 60, "only": "kafka"}, "failed", "could not read the leader at the end"),
    ({"bad_verify": True}, "failed", "the read-back did not pass")])
@pytest.mark.parametrize("system", SYSTEMS)
def test_a_control_that_shows_a_host_or_a_load_unfit_stops_the_run(tmp_path, monkeypatch, capsys, planted, status,
                                                                   said, system):
    planted = dict(planted)
    if planted.pop("only", system) != system:
        pytest.skip("VTOP's control asks the voters itself, not the observers")
    code, run_dir, lab = _main(tmp_path, monkeypatch, "--systems", system, **planted)
    (row,) = _csv_rows(os.path.join(run_dir, control.FILE))
    assert code == 1 and row["status"] == status and said in row["note"], row
    assert _csv_rows(os.path.join(run_dir, "failover.csv")) == [] and lab.faults == []
    env = _environment(run_dir)
    assert env["run_state"] == "stopped" and said in env["events"][-1]["event"] and said in capsys.readouterr().out
    if planted.get("acked_share"):
        assert float(row["acked_per_sec"]) < 60 and row["offered_rate"] == "100"
    with pytest.raises(schema.ReportRefused, match="run_state='stopped'"):
        fschema.load_failover_run(run_dir)


def test_a_control_shorter_than_a_minute_is_refused(monkeypatch):
    monkeypatch.setattr(failover, "sh", lambda *_a, **_k: pytest.fail("Docker was asked"))
    for seconds in ("1", "59", "-5"):
        with pytest.raises(SystemExit, match="must be 0 .no control. or at least 60"):
            failover.main(["--rate", "100", "--control-seconds", seconds, "--dry-run"])
    assert failover.main(["--rate", "100", "--control-seconds", "60", "--dry-run"]) == 0


# --------------------------------------------------------------------------- the load step


def _measured(kafka_rps, ms_per_ack, vtop_rps=0.0):
    return {"kafka": {"records_per_sec": kafka_rps, "ms_per_ack": 0.1},
            "vtop": {"records_per_sec": vtop_rps, "ms_per_ack": ms_per_ack}}


def test_the_batch_is_spaced_at_twice_a_commit_and_the_rate_is_what_the_slower_path_carries():
    # A 24 ms commit, as gp3 gave in the v0.11.1 round (100 records a batch, 4,200/s of 5,000/s): one batch in 48 ms.
    assert failover_load.settle(5000, _measured(90_000, 24.0), None, lower=True) == {
        "rate": 5000, "vtop_batch": 240, "vtop_interval_ms": 48.0}
    # Commits so slow that full batches cannot carry the rate: it is lowered to half of what they do.
    assert failover_load.settle(50_000, _measured(400_000, 24.0), None, lower=True)["rate"] == 20_833
    assert failover_load.settle(50_000, _measured(400_000, 24.0), None, lower=False)["rate"] == 50_000
    assert failover_load.settle(5000, _measured(6000, 1.0), None, lower=True) == {
        "rate": 3000, "vtop_batch": 60, "vtop_interval_ms": 20.0}
    assert failover_load.settle(5000, _measured(90_000, 24.0), 100, lower=True)["rate"] == 2083
    for rate in (1, 50, 900, 20_000):  # its one batch in flight is busy at most half of the time
        settled = failover_load.settle(rate, _measured(1e9, 24.0), None, lower=True)
        assert settled["vtop_batch"] / settled["rate"] >= 0.048 * 0.99


def test_what_was_carried_is_read_after_the_warm_up():
    slow = [fstats.AckEvent(1000.0 * n, n, 100) for n in range(20)]
    fast = [fstats.AckEvent(19_000.0 + 10 * n, 0, 100) for n in range(1, 81)]
    assert failover_load.carried(slow + fast) == {"records_per_sec": 10_000.0, "ms_per_ack": 10.0}
    with pytest.raises(failover_load.NoLoad, match="40 acknowledgements after the warm-up"):
        failover_load.carried(fast[:50])


def test_a_recorded_rate_must_follow_from_the_load_step():
    matrix = {"systems": ["kafka", "vtop"], "offered_rate": 5000, "vtop_batch": 240, "rate_from": {},
              "load_step": {"asked_rate": 5000, "fixed_batch": None, "probe_batch": 100, "vtop_interval_ms": 48.0,
                            "measured": _measured(90_000, 24.0, 4166.7)}}
    assert failover_load.problem(matrix) is None and failover_load.problem({"systems": ["kafka"]}) is None
    assert "but the load step gives (5000, 240)" in failover_load.problem({**matrix, "vtop_batch": 100})
    assert "but the load step gives (5000, 240)" in failover_load.problem({**matrix, "offered_rate": 9000})
    unmeasured = {**matrix["load_step"], "measured": {"kafka": {"records_per_sec": 1.0, "ms_per_ack": 1.0}}}
    assert "not each of" in failover_load.problem({**matrix, "load_step": unmeasured})
    assert "not a load record" in failover_load.problem({**matrix, "load_step": {"asked_rate": 1}})
    text = failover_load.sentence(matrix)
    assert "which has one batch in flight, at 4,167 records/s in batches of 100 (24.0 ms per commit)" in text
    assert "spaced 48 ms apart" in text and "lowered" not in text
    lowered = failover_load.sentence({**matrix, "offered_rate": 2000})
    assert "lowered from 5,000 to 2,000 records/s, 50 % of what the slower path carried" in lowered


@pytest.mark.parametrize("commit_ms, batch", [(5.0, 2), (40.0, 8)])
def test_the_load_step_sets_what_the_control_and_the_cells_are_given(tmp_path, monkeypatch, commit_ms, batch):
    code, run_dir, lab = _main(tmp_path, monkeypatch, "--faults", "kill9_leader", commit_ms=commit_ms)
    matrix = _environment(run_dir)["matrix"]
    assert code == 0 and matrix["vtop_batch"] == batch and matrix["offered_rate"] == 100
    drivers = [args for args in lab.commands if "/driver.sh" in args]
    batches = [part for args in drivers for part in args if part.startswith("BATCH=")]
    rates = [part for args in drivers for part in args if part.startswith("RATE=")]
    assert rates == ["RATE=0", "RATE=100", "RATE=100"] and batches == ["BATCH=2", *[f"BATCH={batch}"] * 2]
    kafka = [args for args in lab.commands if "/opt/kafka/bin/kafka-verifiable-producer.sh" in args]
    assert len(kafka) == 1 and kafka[0][kafka[0].index("--throughput") + 1] == "-1"
    assert failover_load.problem(matrix) is None
    without = {key: value for key, value in matrix.items() if key != "load_step"}
    assert (failover_plan.projected_hours(matrix) - failover_plan.projected_hours(without)) * 3600 == pytest.approx(210)


@pytest.mark.parametrize("system", SYSTEMS)
def test_a_load_step_without_a_figure_stops_the_run(tmp_path, monkeypatch, capsys, system):
    monkeypatch.setattr(failover_load, "MIN_ACKS", 10**9)
    code, run_dir, lab = _main(tmp_path, monkeypatch, "--systems", system)
    assert code == 1 and _environment(run_dir)["run_state"] == "stopped" and lab.faults == []
    assert f"the load step of {system} gave no result" in capsys.readouterr().out
    assert _csv_rows(os.path.join(run_dir, control.FILE)) == []


# ------------------------------------------------------------------------- the source's disk


def test_a_source_run_from_another_disk_is_refused_once_docker_says_so(tmp_path, monkeypatch):
    from kafka_compare import failover_rate

    root = tmp_path / "root"
    root.mkdir()
    Lab(disk="gp3 150 GiB").install(monkeypatch, str(root))
    source = {"run_id": "src", "rate": 100, "vtop_commit": "a" * 40, "load_pct": 50, "vtop_group_commit": "off",
              "median_records_per_sec": {"kafka": 900.0, "vtop": 200.0}, "cell": failover_rate.CELL_TEXT,
              "same_as": {**failover.host_facts(failover.check_equal_limits()),
                          "volume_filesystem": "/dev/nvme1n1 ext4", "host_disk": "gp3 180 GiB"}}
    monkeypatch.setattr(failover, "resolve_rate", lambda _args: (100, source))
    monkeypatch.setattr(failover_rate, "engine_differs", lambda _commit: None)
    ask = ["--rate-from", "src", "--faults", "kill9_leader", "--min-ok", "1", "--control-seconds", "60", "--run-id",
           "r"]
    with pytest.raises(SystemExit, match="host_disk was 'gp3 180 GiB', here 'gp3 150 GiB'"):
        failover.main(ask)
    assert not (root / "results" / "r").exists()  # nothing that looks like a run is left
    source["same_as"]["host_disk"] = "gp3 150 GiB"
    assert failover.main(ask) == 0
    text = failover_rate.sentence(_environment(str(root / "results" / "r"))["matrix"])
    assert "VTOP's is its Kafka gateway on a cluster with a fixed leader, group commit off, which is not the" in text
