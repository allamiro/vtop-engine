"""The failover cell matrix (#597 plan, harness part H1): profiles, the selector, the ok-row floor, the loss stop.

No Docker: every test drives the parsing, the schema and the runner's own decisions with Docker stubbed out.
"""

from __future__ import annotations

import copy
import csv
import json
import os
import subprocess

import pytest

from kafka_compare import failover, profiles, schema
from kafka_compare import failover_schema as fschema
from kafka_compare import failover_stats as fstats

HERE = os.path.dirname(os.path.abspath(__file__))
KC = os.path.join(HERE, "..", "kafka_compare")
V0111_RUN = os.path.join(KC, "results", "failover-v0111-c6i4x")
NODE_CONFIGS = {n: os.path.join(KC, "vtop", f"ha-node-{n}.yaml") for n in (1, 2, 3)}


def _read(path):
    with open(path, encoding="utf-8") as handle:
        return handle.read()


# ------------------------------------------------------------------------ profiles


def test_defaults_profile_renders_nothing(tmp_path):
    p = profiles.render(profiles.DEFAULTS)
    assert p.settings == () and p.budget_ms is None
    assert profiles.kafka_broker_env(p) == {}
    assert profiles.kafka_client_properties(p) == []
    assert profiles.vtop_lease(p) == {} and profiles.vtop_driver_env(p) == {}
    assert profiles.compose_override("kafka", p) is None and profiles.compose_override("vtop", p) is None
    for path in NODE_CONFIGS.values():
        text = _read(path)
        assert profiles.vtop_node_config(text, p) == text
    # The runner layers nothing over the committed files, and the producer gets only the harness's own lines.
    assert failover.write_profile_overrides(p, str(tmp_path / "profile")) == {}
    assert not (tmp_path / "profile").exists()
    assert failover.compose_files("kafka", {"overrides": {}}) == [
        "-f",
        os.path.join(failover.HERE, "compose.kafka.yml"),
    ]
    assert failover.producer_properties("on", p) == list(failover.KAFKA_PRODUCER_PROPS)
    # The lease the report records for it is the binary's default, with its source.
    assert profiles.effective_vtop_lease(p) == profiles.VTOP_DEFAULT_LEASE


def test_profiles_render_both_systems_from_one_budget():
    for budget in (9_000, 12_000):
        table = {(s.system, s.target, s.key): s.value for s in profiles.matched_table(budget)}
        # The two failure detectors, and each client's request timeout, are B on both systems.
        assert table[("kafka", "broker", "broker.session.timeout.ms")] == budget
        assert table[("kafka", "broker", "replica.lag.time.max.ms")] == budget
        assert table[("vtop", "node", "lease_duration_ms")] == budget
        assert table[("kafka", "client", "request.timeout.ms")] == budget
        assert table[("vtop", "driver", "request_timeout_ms")] == budget
        assert table[("vtop", "node", "renew_interval_ms")] == budget // 3
    p = profiles.render(profiles.MATCHED)
    assert p.budget_ms == profiles.MATCHED_BUDGET_MS == 9_000
    assert profiles.kafka_broker_env(p) == {
        "KAFKA_BROKER_SESSION_TIMEOUT_MS": "9000",
        "KAFKA_REPLICA_LAG_TIME_MAX_MS": "9000",
    }
    assert profiles.kafka_client_properties(p) == [
        "request.timeout.ms=9000",
        "metadata.max.age.ms=5000",
        "delivery.timeout.ms=120000",
    ]
    assert profiles.vtop_lease(p) == {"lease_duration_ms": 9000, "renew_interval_ms": 3000, "poll_interval_ms": 1000}
    assert profiles.vtop_driver_env(p) == {"REQUEST_TIMEOUT_MS": "9000"}
    # The harness's own producer lines come first, then the profile's.
    assert failover.producer_properties("off", p) == [
        *failover.KAFKA_PRODUCER_PROPS_IDEMPOTENCE_OFF,
        *profiles.kafka_client_properties(p),
    ]


def test_matched_profile_passes_the_lease_margin_rule():
    lease = profiles.effective_vtop_lease(profiles.render(profiles.MATCHED))
    assert lease["renew_interval_ms"] * 3 <= lease["lease_duration_ms"]
    assert (
        profiles.lease_margin_problems(
            lease["lease_duration_ms"], lease["renew_interval_ms"], lease["poll_interval_ms"]
        )
        == []
    )
    assert profiles.lease_margin_problems(15_000, 5_000, 2_000) == []  # the binary's defaults
    # renew x 3 over the lease breaks the rule the cluster plane states.
    assert any("x 3" in p for p in profiles.lease_margin_problems(9_000, 3_100, 1_000))
    # Within renew x 3 but over what the node's own validation allows: one lost round (2 x 3000 + 50 + 1300 =
    # 7350 ms) does not fit in 9000 less twice the 900 ms skew bound (7200 ms), so the node would not start.
    problems = profiles.lease_margin_problems(9_000, 3_000, 1_300)
    assert len(problems) == 1 and "7350 ms" in problems[0] and "7200 ms" in problems[0]
    with pytest.raises(profiles.ProfileRefused, match="unknown profile"):
        profiles.render("tuned")


def test_the_matched_lease_lands_under_data_lease_in_each_node_config():
    p = profiles.render(profiles.MATCHED)
    for n, path in NODE_CONFIGS.items():
        text = profiles.vtop_node_config(_read(path), p)
        lines = text.splitlines()
        at = lines.index("  lease:")
        assert lines[at + 1 : at + 4] == [
            "    lease_duration_ms: 9000",
            "    renew_interval_ms: 3000",
            "    poll_interval_ms: 1000",
        ]
        try:
            import yaml
        except ImportError:
            continue  # the CI leg without PyYAML checks the lines only
        lease = yaml.safe_load(text)["data"]["lease"]
        assert (lease["lease_duration_ms"], lease["renew_interval_ms"], lease["poll_interval_ms"]) == (
            9000,
            3000,
            1000,
        ), n
        assert lease["admin_endpoint"] == "127.0.0.1:9200"  # the rest of the block is untouched
    with pytest.raises(profiles.ProfileRefused, match="already sets"):
        profiles.vtop_node_config(profiles.vtop_node_config(_read(NODE_CONFIGS[1]), p), p)


def test_matched_overrides_are_layered_over_the_committed_compose_files(tmp_path):
    p = profiles.render(profiles.MATCHED)
    overrides = failover.write_profile_overrides(p, str(tmp_path / "profile"))
    assert sorted(overrides) == ["kafka", "vtop"]
    kafka = json.loads(_read(overrides["kafka"]))
    assert kafka["services"]["kafka-2"]["environment"]["KAFKA_BROKER_SESSION_TIMEOUT_MS"] == "9000"
    vtop = json.loads(_read(overrides["vtop"]))
    mount = vtop["services"]["vtop-3"]["volumes"][0]
    assert mount.endswith(":/etc/vtop/node.yaml:ro")
    assert "lease_duration_ms: 9000" in _read(mount.split(":")[0])
    assert failover.compose_files("vtop", {"overrides": overrides})[-2:] == ["-f", overrides["vtop"]]


def test_each_row_names_the_table_it_ran():
    defaults, matched = profiles.render(profiles.DEFAULTS), profiles.render(profiles.MATCHED)
    assert profiles.params_hash(defaults) != profiles.params_hash(matched)
    assert profiles.params_hash(matched) == profiles.params_hash(profiles.render(profiles.MATCHED))
    ctx = {
        "run_id": "r",
        "fingerprint": "f",
        "env": {"comparable": {"vtop_commit": "a" * 40}},
        "rate": 100,
        "total": 9500,
        "profile": matched,
    }
    row = failover.base_row(ctx, "kafka", "kill9_controller", 3, "on")
    assert row["profile"] == "matched-timeouts" and row["profile_params_hash"] == profiles.params_hash(matched)
    assert row["rate_source"] == "manual" and row["idempotence"] == "on"


# ------------------------------------------------------------------------- selector


@pytest.mark.parametrize(
    "fault, leader, controller, target",
    [
        ("kill9_leader", 1, 2, 1),
        ("kill9_leader", 1, 1, None),  # the compound case is F1c's
        ("kill9_leader_controller", 2, 2, 2),
        ("kill9_leader_controller", 1, 2, None),
        ("kill9_controller", 1, 3, 3),
        ("kill9_controller", 3, 3, None),  # the compound case is F1c's
        ("kill9_follower", 1, 2, 3),
        ("kill9_follower", 2, 2, 1),  # the lowest-numbered node that is neither
        ("kill9_follower", 1, None, None),
        ("kill9_controller", 1, None, None),
        ("stop_leader", 2, 2, 2),  # F3 and F4 hit the partition leader whatever the controller is
        ("partition_leader", 3, None, 3),
    ],
)
def test_the_selector_kills_only_the_node_its_cell_names(fault, leader, controller, target):
    selection = fstats.select_target(fault, leader, controller)
    assert selection.target == target
    assert (selection.note == "") == (target is not None)


def _stub_cluster(monkeypatch, leader, meta_leader):
    """run_rep over a VTOP repetition with Docker stubbed: the cluster comes up with `leader` holding the range and
    `meta_leader` leading the metadata group. Returns the list `inject` calls land in."""
    injected = []
    monkeypatch.setattr(failover, "sh", lambda args, **_k: subprocess.CompletedProcess(args, 0, "", ""))
    monkeypatch.setattr(failover, "vtop_up", lambda ctx, raw, fault="": (leader, 3))
    monkeypatch.setattr(failover, "roles_at_fault",
                        lambda *_a: failover.control.Roles(leader, 3, meta_leader, 1))
    monkeypatch.setattr(failover, "confirm_fault", lambda *_a: None)
    monkeypatch.setattr(failover, "vtop_meta", lambda *_a, **_k: {"current_leader": meta_leader})
    monkeypatch.setattr(failover, "inject", lambda *a: injected.append(a) or 0.0)
    monkeypatch.setattr(failover, "save_node_logs", lambda *_a, **_k: None)
    monkeypatch.setattr(failover, "cluster_down", lambda *_a: None)
    monkeypatch.setattr(failover, "wait_until", lambda _t: None)
    monkeypatch.setattr(failover, "clock_probe", lambda _name: (0.0, 0.1))
    return injected


def _ctx(tmp_path, profile=profiles.DEFAULTS):
    ctx = {
        "run_id": "r",
        "run_dir": str(tmp_path / "run"),
        "work": str(tmp_path / "work"),
        "fingerprint": "f",
        "env": {"comparable": {"vtop_commit": "a" * 40}},
        "rate": 100,
        "total": 9500,
        "keep_raw": False,
        "certs": str(tmp_path / "certs"),
        "vtop_image": "img",
        "vtop_batch": 100,
        "vtop_value_bytes": 8,
        "csv": str(tmp_path / "f.csv"),
        "timeline": str(tmp_path / "t.csv"),
        "losses": [],
        "profile": profiles.render(profile),
    }
    os.makedirs(os.path.join(ctx["run_dir"], "logs"))
    fschema.write_header(ctx["csv"], fschema.COLUMNS_V2)
    fschema.write_header(ctx["timeline"], fschema.TIMELINE_COLUMNS_V2)
    return ctx


def _csv_rows(path):
    with open(path, newline="") as handle:
        return list(csv.DictReader(handle))


def test_f2_is_refused_when_the_controller_is_also_the_partition_leader_and_the_row_is_kept(tmp_path, monkeypatch):
    injected = _stub_cluster(monkeypatch, leader=2, meta_leader=2)
    ctx = _ctx(tmp_path)
    row = failover.run_rep(ctx, "vtop", "kill9_controller", 1)
    assert injected == []  # nothing was killed
    assert row["status"] == "refused"
    written = _csv_rows(ctx["csv"])
    assert len(written) == 1 and written[0]["status"] == "refused"
    assert written[0]["leader_node"] == "2" and written[0]["controller_node"] == "2"
    assert written[0]["faulted_node"] == ""
    assert "compound case, F1c" in written[0]["selector_note"] and written[0]["note"] == written[0]["selector_note"]


def test_the_compound_case_lands_in_f1c(tmp_path, monkeypatch):
    injected = _stub_cluster(monkeypatch, leader=2, meta_leader=2)
    ctx = _ctx(tmp_path)
    failover.run_rep(ctx, "vtop", "kill9_leader", 1)  # F1 refuses the node that is both
    failover.run_rep(ctx, "vtop", "kill9_leader_controller", 1)  # F1c kills it
    assert [call[:3] for call in injected] == [("vtop", "kill9_leader_controller", 2)]
    rows = _csv_rows(ctx["csv"])
    assert rows[0]["status"] == "refused" and "not an F1 kill" in rows[0]["selector_note"]
    assert rows[1]["faulted_node"] == "2" and rows[1]["selector_note"] == ""


def test_f5_kills_the_node_that_is_neither(tmp_path, monkeypatch):
    injected = _stub_cluster(monkeypatch, leader=3, meta_leader=1)
    failover.run_rep(_ctx(tmp_path), "vtop", "kill9_follower", 1)
    assert [call[:3] for call in injected] == [("vtop", "kill9_follower", 2)]


# ----------------------------------------------------------------------- cell schema

CELL_FAULTS = [
    "kill9_leader",
    "kill9_leader_controller",
    "kill9_controller",
    "partition_leader",
    "stop_leader",
    "kill9_follower",
]
# (leader, controller, faulted) per fault, as the selector would have them.
ROLES = {
    "kill9_leader": (1, 2, 1),
    "kill9_leader_controller": (1, 1, 1),
    "kill9_controller": (1, 2, 2),
    "partition_leader": (1, 2, 1),
    "stop_leader": (1, 2, 1),
    "kill9_follower": (1, 2, 3),
}
PROFILE = profiles.render(profiles.MATCHED)


def cell_environment(ok=10, attempts=20, systems=("kafka", "vtop"), off=()):
    """A cell run's environment. Idempotence-off cells are a Kafka-only plan: the runner refuses them with VTOP."""
    return {
        "kind": "failover",
        "run_id": "fo-cells",
        "run_state": "complete",
        "started_at": "2026-12-08T00:00:00+00:00",
        "comparable": {
            "host_cpu": "Test",
            "vtop_commit": "a" * 40,
            "profile": PROFILE.name,
            "profile_params": profiles.params(PROFILE),
        },
        "matrix": {
            "systems": list(systems),
            "faults": list(CELL_FAULTS),
            "idempotence_off": list(off),
            "min_ok_per_cell": ok,
            "max_attempts_per_cell": attempts,
            "offered_rate": 100,
            "timeline_from_ms": 0,
            "timeline_to_ms": 200,
            "timeline_bin_ms": 100,
        },
    }


def cell_row(env, system, fault, rep, idempotence="on", **values):
    leader, controller, faulted = ROLES[fault]
    row = {
        "run_id": "fo-cells",
        "env_fingerprint": schema.fingerprint(env),
        "vtop_commit": "a" * 40,
        "kafka_image": "k",
        "profile": PROFILE.name,
        "system": system,
        "client_path": fschema.CLIENT_PATHS[system],
        "fault": fault,
        "repetition": rep,
        "status": "ok",
        "offered_rate": 100,
        "records_target": 9500,
        "records_acked": 9500,
        "leader_node": leader,
        "leader_was_controller": leader == controller,
        "controller_node": controller,
        "faulted_node": faulted,
        "unavailability_ms": 5000.0,
        "gap_start_ms": -3.0,
        "baseline_max_gap_ms": 20.0,
        "time_to_leader_ms": 4000.0,
        "p99_before_ms": 3.0,
        "p99_after_ms": 4000.0,
        "p50_after_ms": 10.0,
        "max_latency_ms": 5000.0,
        "send_errors": 0,
        "retries": 2,
        "acked_lost": 0,
        "duplicates": 0,
        "verify": "passed",
        "note": "",
        "idempotence": idempotence,
        "profile_params_hash": profiles.params_hash(PROFILE),
        "rate_source": "manual",
    }
    row.update(values)
    return row


def cell_run(env, ok=10):
    rows = []
    for system in env["matrix"]["systems"]:
        for fault, idempotence in fschema.cases(env["matrix"]):
            for rep in range(1, ok + 1):
                rows.append(cell_row(env, system, fault, rep, idempotence))
    return rows, timeline_for(env, rows)


def timeline_for(env, rows):
    return [
        {
            "run_id": "fo-cells",
            "env_fingerprint": schema.fingerprint(env),
            "system": row["system"],
            "fault": row["fault"],
            "repetition": row["repetition"],
            "t_ms": t,
            "records": 10,
            "idempotence": row["idempotence"],
        }
        for row in rows
        if row["status"] == "ok"
        for t in (0, 100)
    ]


def write_cell_run(directory, env, rows, timeline):
    os.makedirs(directory, exist_ok=True)
    with open(os.path.join(directory, "environment.json"), "w") as handle:
        json.dump(env, handle)
    fschema.write_header(os.path.join(directory, "failover.csv"), fschema.COLUMNS_V2)
    fschema.append_rows(os.path.join(directory, "failover.csv"), rows, fschema.COLUMNS_V2)
    fschema.write_header(os.path.join(directory, "timeline.csv"), fschema.TIMELINE_COLUMNS_V2)
    fschema.append_rows(os.path.join(directory, "timeline.csv"), timeline, fschema.TIMELINE_COLUMNS_V2)
    return str(directory)


def test_expected_keys_cover_f1_f1c_f2_f3_f4_f5_by_system_profile_idempotence_and_10_ok_reps(tmp_path):
    env = cell_environment()
    cells = fschema.expected_cells(env["matrix"], PROFILE.name)
    assert {fstats.SCENARIO_IDS[fault] for _, fault, _, _ in cells} == {"F1", "F1c", "F2", "F3", "F4", "F5"}
    assert {(system, profile) for system, _, profile, _ in cells} == {
        ("kafka", "matched-timeouts"),
        ("vtop", "matched-timeouts"),
    }
    assert len(cells) == 2 * 6 and {idempotence for *_, idempotence in cells} == {"on"}
    assert fschema.MIN_OK_PER_CELL == 10
    rows, timeline = cell_run(env)
    run = fschema.load_failover_run(write_cell_run(tmp_path / "r", env, rows, timeline))
    assert len(run.rows) == 12 * 10
    # Kafka's idempotence-off plan adds an off cell for F1 and F3.
    kafka = cell_environment(systems=("kafka",), off=("kill9_leader", "partition_leader"))
    cells = fschema.expected_cells(kafka["matrix"], PROFILE.name)
    off = sorted((system, fault) for system, fault, _, idempotence in cells if idempotence == "off")
    assert off == [("kafka", "kill9_leader"), ("kafka", "partition_leader")] and len(cells) == 6 + 2
    rows, timeline = cell_run(kafka)
    assert len(fschema.load_failover_run(write_cell_run(tmp_path / "k", kafka, rows, timeline)).rows) == 8 * 10


def test_a_cell_with_9_ok_rows_is_refused_by_name(tmp_path):
    env = cell_environment()
    rows, _ = cell_run(env)
    target = next(r for r in rows if (r["system"], r["fault"], r["repetition"]) == ("vtop", "kill9_controller", 4))
    target.update(
        status="refused",
        selector_note="selector: the controller (node 1) is also the partition leader",
        note="selector: the controller (node 1) is also the partition leader",
        faulted_node="",
    )
    directory = write_cell_run(tmp_path / "r", env, rows, timeline_for(env, rows))
    with pytest.raises(
        schema.ReportRefused,
        match=r"cell vtop kill9_controller \(F2\), profile matched-timeouts, "
        r"idempotence on has 9 ok rows in 10 attempts; the floor is 10",
    ):
        fschema.load_failover_run(directory)
    # An eleventh attempt that is ok brings the cell to the floor; the refused attempt stays a row.
    rows.append(cell_row(env, "vtop", "kill9_controller", 11))
    run = fschema.load_failover_run(write_cell_run(tmp_path / "r2", env, rows, timeline_for(env, rows)))
    assert sum(r["status"] == "refused" for r in run.rows) == 1


def test_a_run_that_records_a_lower_target_is_still_held_to_the_floor(tmp_path):
    env = cell_environment(ok=3)
    rows, timeline = cell_run(env, ok=3)
    with pytest.raises(schema.ReportRefused, match="has 3 ok rows in 3 attempts; the floor is 10"):
        fschema.load_failover_run(write_cell_run(tmp_path / "r", env, rows, timeline))


@pytest.mark.parametrize(
    "mutate, reason",
    [
        # A kill that belongs to another cell: an F1 row whose leader was the controller (F1c's), an F2 row that
        # killed the partition leader, an F5 row that killed the controller.
        (lambda rows: rows[0].update(controller_node=1, leader_was_controller=True), "belongs to another cell"),
        (lambda rows: _first(rows, "kill9_controller").update(faulted_node=1), "belongs to another cell"),
        (lambda rows: _first(rows, "kill9_follower").update(faulted_node=2), "belongs to another cell"),
        (lambda rows: _first(rows, "kill9_controller").update(faulted_node=""), "names no faulted_node"),
        (lambda rows: rows[0].update(idempotence="maybe"), "idempotence is"),
        (lambda rows: rows[0].update(rate_source=""), "rate_source"),
        (lambda rows: rows[0].update(profile_params_hash="0" * 16), "mixes 2 values of profile_params_hash"),
        (lambda rows: rows[0].update(metadata_refreshes="some"), "not a count"),
        (lambda rows: rows.append(dict(rows[0])), "not 1..n each once"),
        (lambda rows: rows[0].update(repetition=12), "not 1..n each once"),
        (
            lambda rows: rows.extend(dict(rows[0], repetition=n, status="failed", note="x") for n in range(11, 22)),
            "21 attempts, over the 20",
        ),
        (lambda rows: rows.append(dict(_first(rows, "kill9_controller"), idempotence="off")), "outside the recorded"),
        # Review of #983: a repetition is a whole attempt number, and the rows' timeout table is the recorded one.
        (lambda rows: rows[0].update(repetition="1.0"), "not an attempt number"),
        (lambda rows: [row.update(profile_params_hash="0" * 16) for row in rows], "environment.json records profile"),
        (lambda rows: [row.update(profile="defaults") for row in rows], "environment.json records profile"),
    ],
)
def test_a_cell_run_refuses_what_it_cannot_honestly_draw(tmp_path, mutate, reason):
    env = cell_environment()
    rows, _ = cell_run(env)
    mutate(rows)
    with pytest.raises(schema.ReportRefused, match=reason):
        fschema.load_failover_run(write_cell_run(tmp_path / "r", env, rows, timeline_for(env, rows)))


def _first(rows, fault):
    return next(r for r in rows if r["fault"] == fault)


def test_the_two_layouts_cannot_be_mixed(tmp_path):
    from test_kafka_compare_failover import environment, rows_for, write_run

    # The first runs' header with a cell plan, and a cell header with the first runs' plan: both refused.
    env = cell_environment()
    rows, _ = rows_for(environment())
    with pytest.raises(schema.ReportRefused, match="has columns"):
        fschema.load_failover_run(write_run(tmp_path / "a", env, rows, []))
    legacy = environment()
    rows, timeline = cell_run(cell_environment())
    with pytest.raises(schema.ReportRefused, match="has columns"):
        fschema.load_failover_run(write_cell_run(tmp_path / "b", legacy, rows, timeline))


def test_a_committed_run_loads_as_before_with_the_cell_columns_empty():
    run = fschema.load_failover_run(V0111_RUN)
    assert not fschema.is_cell_run(run.environment)
    assert all(row[column] == "" for row in run.rows for column in fschema.CELL_COLUMNS)
    assert {row["fault"] for row in run.rows} == {"kill9_leader", "stop_leader", "partition_leader"}
    # Its repetitions keep their names (logs/ and host_noise keys).
    assert fschema.rep_tag("vtop", "kill9_leader", 3, "on") == "vtop-kill9_leader-3"
    assert "vtop-kill9_leader-3" in run.environment["host_noise"]["per_repetition"]


# ---------------------------------------------------------------------- the runner


def test_cells_alternate_until_each_has_its_ok_rows_and_name_the_ones_that_did_not(tmp_path, monkeypatch):
    calls = []

    def fake_rep(ctx, system, fault, rep, idempotence="on"):
        calls.append((system, fault, rep, idempotence))
        if system == "vtop":  # the roles never allow this kill
            return {"status": "refused", "selector_note": "selector: node 1 is both"}
        return {"status": "ok"}

    monkeypatch.setattr(failover, "run_rep", fake_rep)
    matrix = {"faults": ["kill9_controller"], "idempotence_off": [], "min_ok_per_cell": 2, "max_attempts_per_cell": 3}
    saved = []
    incomplete = failover.run_cells({"profile": PROFILE}, ["kafka", "vtop"], matrix, lambda: saved.append(1))
    assert calls == [
        ("kafka", "kill9_controller", 1, "on"),
        ("vtop", "kill9_controller", 1, "on"),
        ("kafka", "kill9_controller", 2, "on"),
        ("vtop", "kill9_controller", 2, "on"),
        ("vtop", "kill9_controller", 3, "on"),
    ]
    assert len(saved) == len(calls)
    assert incomplete == [
        "failover run refused: vtop kill9_controller (F2), profile matched-timeouts, idempotence on has 0 ok rows "
        "after 3 attempts, under the 2 the report needs. 3 of 3 attempts were refused by the selector (first: "
        "selector: node 1 is both). Nothing was dropped: each attempt is a `refused` row. Re-run with more attempts "
        "or restart the cluster to move the leadership."
    ]


class _Sampler:
    def stop(self):
        pass


def test_an_acknowledged_loss_exits_nonzero_and_prints_the_issue_text(tmp_path, monkeypatch, capsys):
    calls = []

    def fake_kafka(ctx, fault, raw, logs, row):
        calls.append(fault)
        row.update(
            leader_node=1,
            controller_node=2,
            faulted_node=1,
            leader_was_controller=False,
            records_acked=9_497,
            acked_lost=3,
            duplicates=0,
            unacked_present=0,
            verify="FAILED: 3 acknowledged records missing (first [5, 6, 7]), 0 duplicates",
        )
        ctx["lost_ids"] = [5, 6, 7]
        return [], {"finished": True, "how": "exit 0", "fault_vm_ms": 0.0, "origin_ms": 0.0}

    monkeypatch.setattr(failover, "run_kafka", fake_kafka)
    monkeypatch.setattr(failover, "save_node_logs", lambda *_a, **_k: None)
    monkeypatch.setattr(failover, "cluster_down", lambda *_a: None)
    monkeypatch.setattr(failover, "record_host_noise", lambda *_a: None)
    ctx = _ctx(tmp_path, profiles.MATCHED)
    ctx["env"].update(events=[], run_id="r")
    saved = []
    monkeypatch.setattr(failover.phase1, "save_environment", lambda _dir, env: saved.append(copy.deepcopy(env)))
    matrix = {
        "faults": ["kill9_leader", "stop_leader"],
        "idempotence_off": [],
        "min_ok_per_cell": 10,
        "max_attempts_per_cell": 20,
    }
    code = failover.run_and_finish(ctx, ["kafka"], matrix, _Sampler(), str(tmp_path / "noise.csv"), False)
    assert code == 1
    assert calls == ["kill9_leader"]  # the run stopped at the loss: no second attempt, no other fault
    printed = capsys.readouterr().out
    logs = os.path.join(ctx["run_dir"], "logs")
    finding = _read(os.path.join(logs, "loss-finding.md"))
    assert finding.startswith(
        "acknowledged records were lost: 3 of 9497 in kafka kill9_leader (F1) repetition 1. "
        "The run was stopped and the ids are in `logs/lost-ids.txt`."
    )
    assert "do not publish this run" in finding and "profile: `matched-timeouts`" in finding
    assert finding.strip() in printed  # printed as written, ready to file
    assert _read(os.path.join(logs, "lost-ids.txt")).splitlines()[1:] == ["5", "6", "7"]
    assert saved[-1]["run_state"] == "stopped"
    # The row is written before the run stops.
    assert [(r["fault"], r["acked_lost"]) for r in _csv_rows(ctx["csv"])] == [("kill9_leader", "3")]


def test_a_complete_run_with_no_loss_exits_zero(tmp_path, monkeypatch):
    monkeypatch.setattr(failover, "run_rep", lambda *a, **k: {"status": "ok"})
    monkeypatch.setattr(failover, "record_host_noise", lambda *_a: None)
    monkeypatch.setattr(failover.phase1, "save_environment", lambda *_a: None)
    ctx = _ctx(tmp_path)
    ctx["env"].update(events=[], run_id="r")
    matrix = {"faults": ["kill9_leader"], "idempotence_off": [], "min_ok_per_cell": 10, "max_attempts_per_cell": 20}
    assert failover.run_and_finish(ctx, ["kafka"], matrix, _Sampler(), str(tmp_path / "n.csv"), False) == 0
    assert ctx["env"]["run_state"] == "complete"


def test_a_duplicate_fails_the_read_back_only_with_idempotence_on():
    duplicated = fstats.kafka_loss_check([0, 1, 2], ["0", "1", "1", "2"])
    lost = fstats.kafka_loss_check([0, 1, 2], ["0", "2"])
    assert lost.lost_ids == (1,) and duplicated.duplicates == 1
    assert failover.kafka_readback_failed(duplicated, "on")
    assert not failover.kafka_readback_failed(duplicated, "off")  # what the off cell measures (#597 metric 5)
    assert failover.kafka_readback_failed(lost, "off")  # a loss fails every cell


def test_vtop_has_no_idempotence_off_cell(tmp_path, monkeypatch):
    _stub_cluster(monkeypatch, leader=1, meta_leader=2)
    row = failover.run_rep(_ctx(tmp_path), "vtop", "kill9_leader", 1, "off")
    assert row["status"] == "refused" and "no idempotence-off mode" in row["note"]


@pytest.mark.parametrize("fault", fstats.FAULTS)
def test_the_real_injector_applies_every_fault(fault, monkeypatch):
    # The selector names the node; the injector must act on every fault name it can hand over (review of #983:
    # F1c, F2 and F5 raised ValueError here, so their cells could never reach the floor).
    commands = []
    monkeypatch.setattr(failover, "sh", lambda args, **_k: commands.append(args))
    failover.inject("vtop", fault, 2)
    assert len(commands) == 1
    verb = {"stop_leader": "stop", "partition_leader": "network"}.get(fault, "kill")
    assert commands[0][:2] == ["docker", verb] and commands[0][-1] == "kc-vtop-ha-vtop-2-1"
    if verb == "kill":
        assert commands[0][2:4] == ["--signal", "KILL"]


def test_a_cell_run_is_held_to_its_own_higher_target_and_to_runnable_cells(tmp_path):
    # Review of #983: the runner calls a cell under its --min-ok incomplete, so the report must not draw it.
    env = cell_environment(ok=12)
    rows, timeline = cell_run(env)
    with pytest.raises(schema.ReportRefused, match="has 10 ok rows in 10 attempts; the floor is 12"):
        fschema.load_failover_run(write_cell_run(tmp_path / "r", env, rows, timeline))
    env = cell_environment(off=("kill9_leader",))
    rows, timeline = cell_run(env)
    with pytest.raises(schema.ReportRefused, match="VTOP idempotence-off cells"):
        fschema.load_failover_run(write_cell_run(tmp_path / "v", env, rows, timeline))


@pytest.mark.parametrize(
    "mutate",
    [
        lambda tl: tl.__setitem__(1, dict(tl[1], t_ms=0)),  # the same bin twice, one missing
        lambda tl: [p.update(t_ms=p["t_ms"] + 50) for p in tl],  # bins that are not the matrix's
    ],
)
def test_a_cell_timeline_holds_each_bin_of_its_matrix_once(tmp_path, mutate):
    env = cell_environment()
    rows, timeline = cell_run(env)
    mutate(timeline)
    with pytest.raises(schema.ReportRefused, match="bins once"):
        fschema.load_failover_run(write_cell_run(tmp_path / "r", env, rows, timeline))


def test_the_delivery_timeout_must_cover_linger_and_the_request_timeout():
    assert profiles.kafka_client_problems({"request.timeout.ms": 9_000}) == []
    assert profiles.kafka_client_problems({"request.timeout.ms": 119_995, "delivery.timeout.ms": 120_000}) == []
    problems = profiles.kafka_client_problems({"request.timeout.ms": 119_996, "delivery.timeout.ms": 120_000})
    assert problems == ["delivery.timeout.ms 120000 is under linger.ms + request.timeout.ms (120001)"]


def test_a_vtop_read_back_that_saw_fewer_records_than_acknowledged_stops_the_run(tmp_path, monkeypatch):
    # Review of #983: VTOP's verifier finished, saw 150 records against 200 acknowledged: a confirmed loss.
    from test_kafka_compare_failover import _archive, _failed_readback_run

    short = subprocess.CompletedProcess(
        [],
        1,
        "verify_done records=150 next_offset=150 gaps=0 high_watermark=150\n",
        "error: only 150 records visible, below the acknowledged floor 200",
    )
    ctx, _downs = _failed_readback_run(tmp_path, monkeypatch, _archive(b"tgz"), verify=lambda *_a, **_k: short)
    os.makedirs(os.path.join(ctx["run_dir"], "logs"), exist_ok=True)
    with pytest.raises(failover.AcknowledgedLoss, match="acknowledged records were lost: 50 of 200 in vtop"):
        failover.run_rep(ctx, "vtop", "kill9_leader", 1)
    ids = _read(os.path.join(ctx["run_dir"], "logs", "lost-ids.txt")).splitlines()[1:]
    assert ids == [str(n) for n in range(150, 200)]
    # A read that stopped early cannot count, and keeps the old path (exit 1 at the end of the run).
    assert failover.confirmed_vtop_loss(fstats.VerifyResult(False, None, None, None, "mismatch"), 200) == []
    assert failover.confirmed_vtop_loss(fstats.VerifyResult(False, 200, 0, 200, "x"), 200) == []
