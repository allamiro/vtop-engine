"""What a live cell measures, and what a run does when it measured nothing (#746, #748): the probe's faults, the
shortfall's window, the exit codes and the resume of a short load; and the files and hours a run is held to. No
Docker."""
from __future__ import annotations

import copy
import gzip
import io
import json
import os
import re
import threading
from types import SimpleNamespace

import pytest

from archive_compare import producer
from archive_compare import run as archive_run
from compare_common import capacity, checker, environment, kinds, lab, runner, schema
from compare_common import plan as plans
from compare_common import report as creport
from spool_compare import generator
from spool_compare import report as spool_report
from spool_compare import run as spool_run
from spool_compare.kind import LIVE_CELLS
from tests.test_compare_capacity import FIXTURES, RUNNERS, _Clock, _live_cell, _path, _plan

SHORT = capacity.short(100.0, 50.0, "lines")
REFUSED = capacity.refusal(100.0, 50.0, "lines")

# --------------------------------------------------------------- the probe


@pytest.mark.parametrize("answer", [{}, {"error": "no space left"}, {"per_second": None}, RuntimeError("no answer")])
def test_a_spool_probe_that_gave_no_rate_never_starts_the_tool(answer, monkeypatch, tmp_path):
    tool, run_cell = _live_cell("spool", monkeypatch, tmp_path, able=1000.0)
    real = tool.gen

    def gen(path, body=None):
        if path != "/probe":
            return real(path, body)
        if isinstance(answer, Exception):
            raise answer
        return answer

    monkeypatch.setattr(tool, "gen", gen)
    with pytest.raises((KeyError, TypeError, RuntimeError)):  # a harness fault: no row, and a resume tries again
        run_cell()
    assert not tool.created and "/live" not in tool.asked


def _archive_lab(tmp_path, monkeypatch, left):
    """The real Lab around a probe that leaves `left` in probe.json; returns it and what it asked the producer for."""
    tool = archive_run.Lab("p", "vtop", "c", cell="live", vtop_image="i", tap=False, logs=str(tmp_path), cpus="1",
                           memory="1g", partitions=3)
    asked = []
    def compose(*args, **kw):
        asked.append(args)
        return SimpleNamespace(stdout="")

    monkeypatch.setattr(tool, "compose", compose)

    def produce(argv, timeout, topic=archive_run.TOPIC):
        asked.append((dict(zip(argv[1::2], argv[2::2])), topic))
        if left is not None:
            (tmp_path / "probe.json").write_text(left)

    monkeypatch.setattr(tool, "produce", produce)
    return tool, asked


@pytest.mark.parametrize("left", [None, "", "{", "{}", '{"per_second": null}'])
def test_an_archive_probe_that_left_no_rate_never_starts_the_tool(left, monkeypatch, tmp_path):
    lab_, _asked = _archive_lab(tmp_path, monkeypatch, left)
    tool, run_cell = _live_cell("archive", monkeypatch, tmp_path, able=1000.0)
    monkeypatch.setattr(tool, "producer_capacity", lab_.producer_capacity)
    with pytest.raises((KeyError, TypeError, ValueError, OSError)):
        run_cell()
    assert not tool.created


def test_the_archive_probe_writes_the_cells_records_to_a_topic_no_tool_reads_and_its_figure_is_taken_as_it_is(
        tmp_path, monkeypatch):
    tool, asked = _archive_lab(tmp_path, monkeypatch, '{"per_second": 1234.5}')
    assert tool.producer_capacity(746, 1024) == 1234.5
    created, (argv, topic) = asked
    assert topic == archive_run.PROBE_TOPIC != archive_run.TOPIC == tool.env["TOPIC"]
    assert created[created.index("--topic") + 1] == archive_run.PROBE_TOPIC
    assert argv["--size"] == "1024" and argv["--partitions"] == "3" and argv["--seed"] == "746"
    for parent, _dirs, files in os.walk(_path("archive", "tools")):
        for name in files:
            with open(os.path.join(parent, name), encoding="utf-8") as handle:
                assert archive_run.PROBE_TOPIC not in handle.read(), name


def test_each_probe_reports_the_lines_it_wrote_over_the_seconds_it_took(tmp_path, monkeypatch):
    clock = _Clock()
    wrote = []

    def write(self, count, **kw):
        clock.now += 0.09
        wrote.append(count)

    monkeypatch.setattr(generator.Spool, "write", write)
    like = generator.Spool(str(tmp_path / "file"), "rename", seed=1, tag="abcd1234")
    got = generator.probe(str(tmp_path), like, settle=1.0, seconds=4.0, clock=clock, sleep=clock.sleep)
    assert got["per_second"] == pytest.approx(generator.PROBE_BURST / 0.1)
    assert set(wrote) == {generator.PROBE_BURST}

    burst = []
    monkeypatch.setattr(producer, "_burst", lambda out, log, seq, count, offsets, **kw: (
        clock.sleep(0.09), burst.append(count), seq + count)[-1])
    got = producer.probe(None, None, seed=1, tag="t", size=100, settle=1.0, seconds=4.0, clock=clock,
                         sleep=clock.sleep)
    assert got["per_second"] == pytest.approx(producer.PROBE_BURST / 0.1) and set(burst) == {producer.PROBE_BURST}


# ----------------------------------------------- the load, and its window


def _log(before, inside, after, start=1000.0, warmup=2.0, measure=10.0):
    """Write times: so many before the measured window, in it, and past its end."""
    at = [start + warmup * i / max(before, 1) for i in range(before)]
    at += [start + warmup + measure * i / max(inside, 1) for i in range(inside)]
    return at + [start + warmup + measure + 1.0 * i / max(after, 1) for i in range(after)]


def _offered(kind, monkeypatch, tmp_path, at):
    p = {"rate": 100.0, "warmup_seconds": 2, "measure_seconds": 10}
    if kind == "spool":
        class Tool:
            def gen(self, path):
                return "".join(f"{seq},{when:.6f}\n" for seq, when in enumerate(at))

        return spool_run.offered_load(Tool(), p, 1000.0)[1]
    driver = archive_run.Runner(None, FIXTURES[kind].environment("r"), str(tmp_path), "")
    (tmp_path / "produced.csv").write_text("".join(f"{seq},0,{seq},{when:.6f}\n" for seq, when in enumerate(at)))

    class Tool:
        produced_path = str(tmp_path / "produced.csv")

        def produce(self, argv, timeout):
            assert dict(zip(argv[1::2], argv[2::2]))["--seconds"] == "12.0"

    return driver._offer_live(Tool(), p, 746, 100, 3)[1]


@pytest.mark.parametrize("kind", ["archive", "spool"])
def test_the_shortfall_is_judged_on_the_measured_window_and_nothing_else(kind, monkeypatch, tmp_path):
    def offered(before, inside, after):
        return _offered(kind, monkeypatch, tmp_path, _log(before, inside, after))

    assert offered(200, 1000, 0) == pytest.approx(100.0)
    assert offered(20, 960, 0) == pytest.approx(96.0)  # a slow warm-up is not the window's shortfall
    # A warm-up at twice the rate, or lines written once the window is over, do not make up for a slow window.
    for before, after in ((400, 0), (200, 100), (400, 400)):
        with pytest.raises(runner.CellRefused, match="it wrote 90.0 of 100.0"):
            offered(before, 900, after)


def test_the_spool_shortfall_is_refused_before_the_wait_for_quiescence(monkeypatch, tmp_path):
    _tool, run_cell = _live_cell("spool", monkeypatch, tmp_path, able=1000.0, slowdown=0.5)
    monkeypatch.setattr(spool_run, "quiesce", lambda *args, **kw: pytest.fail("waited for quiescence"))
    with pytest.raises(runner.CellRefused, match=capacity.SHORT):
        run_cell()


@pytest.mark.parametrize("kind", ["archive", "spool"])
def test_a_live_row_says_what_its_generator_really_wrote_and_was_asked_for_the_whole_time(kind, monkeypatch,
                                                                                         tmp_path):
    tool, run_cell = _live_cell(kind, monkeypatch, tmp_path, able=1000.0, slowdown=0.97)
    seconds = []
    if kind == "spool":
        real = tool.gen

        def gen(path, body=None):
            seconds.extend([body["seconds"]] if path == "/live" else [])
            return real(path, body)

        monkeypatch.setattr(tool, "gen", gen)
    note = run_cell()["note"]
    assert (seconds or [float(tool.args["--seconds"])]) == [12.0]
    wrote = re.search(r"; it wrote ([\d.]+) (lines|records)/s in the measured window$", note)
    assert float(wrote[1]) == pytest.approx(97.0, abs=1.5)


def test_the_live_writers_write_for_all_the_seconds_they_are_given():
    clock = _Clock()

    class Spool:
        next_seq = 0

        def clock(self):
            return clock()

        def write(self, count, record_times=False):
            self.next_seq += count

    log = io.StringIO()
    assert producer.live(io.BytesIO(), log, seed=1, tag="abcd1234", start=0, rate=50.0, seconds=8.0, size=100,
                         clock=clock, sleep=clock.sleep) == pytest.approx(400, abs=2)
    spool = Spool()
    generator.live(spool, 50.0, 8.0, threading.Event(), sleep=clock.sleep)
    assert spool.next_seq == pytest.approx(400, abs=2)


def test_the_spool_latency_leaves_out_the_warmups_lines(monkeypatch, tmp_path):
    tool, run_cell = _live_cell("spool", monkeypatch, tmp_path, able=1000.0)

    def snapshot(prefix, out_dir):
        def stored(lines):
            return gzip.compress("".join(generator.line(748, tool.tag, seq) + "\n" for seq in lines).encode())

        warm = [seq for seq, at in tool.written if at < 1002.0]
        rest = [seq for seq, at in tool.written if at >= 1002.0]
        # The warm-up's object is visible an hour late; the window's at the end of the load.
        return checker.Snapshot({"w.gz": stored(warm), "a.gz": stored(rest)}, {"w.gz": 4600.0, "a.gz": 1012.0}, [])

    monkeypatch.setattr(tool, "snapshot", snapshot)
    out = run_cell()
    assert float(out["visible_p99_ms"]) <= 10_000 and float(out["visible_p50_ms"]) == pytest.approx(5000, abs=100)


# ---------------------------------------------- the exit code and the resume


def _run_with(tmp_path, kind, notes, plan="full"):
    """A complete run whose first `live` rows are refused with `notes`; returns its directory and their keys."""
    spec = kinds.get(kind)
    run_dir = FIXTURES[kind].write_run(str(tmp_path), run_id="r1", plan_name=plan)
    path = os.path.join(run_dir, f"{kind}.csv")
    rows = schema.read_rows(path, spec)
    live = [row for row in rows if row["cell"] == "live"][:len(notes)]
    for row, note in zip(live, notes):
        row.update({column: "" for column in spec.metric_columns}, status="refused", note=note)
    os.remove(path)
    for row in rows:
        schema.append_row(path, spec, row)
    return run_dir, [schema.row_key(row, spec) for row in live]


@pytest.mark.parametrize("notes, code, says", [
    ([], 0, "expected rows present"),
    ([SHORT], runner.LIVE_SHORT, "--resume r1 runs them again"),
    ([REFUSED], runner.LIVE_REFUSED, "a resume would ask for the same"),
    ([REFUSED, SHORT], runner.LIVE_SHORT, "--resume r1 runs them again"),  # first what a resume can still do
    (["vtop exited 1 at start"], 0, "expected rows present"),  # the tool's own result, as before
])
@pytest.mark.parametrize("kind", sorted(RUNNERS))
def test_a_live_round_that_measured_nothing_has_an_exit_code_of_its_own(kind, notes, code, says, tmp_path, capsys):
    run_dir, _keys = _run_with(tmp_path, kind, notes)
    assert RUNNERS[kind].main(["--check", run_dir]) == code
    assert says in capsys.readouterr().out
    assert len({0, 1, 2, runner.LIVE_SHORT, runner.LIVE_REFUSED}) == 5


@pytest.mark.parametrize("kind", sorted(RUNNERS))
def test_an_incomplete_run_is_a_2_whatever_its_live_rows_say_and_a_live_check_row_never_counts(kind, tmp_path):
    spec = kinds.get(kind)
    run_dir, _keys = _run_with(tmp_path, kind, [SHORT, REFUSED])
    path = os.path.join(run_dir, f"{kind}.csv")
    with open(path, encoding="utf-8") as handle:
        lines = handle.readlines()
    with open(path, "w", encoding="utf-8") as handle:
        handle.writelines(lines[:-1])
    assert RUNNERS[kind].check(run_dir) == 2
    rows = [dict(row, cell="live-check") for row in schema.read_rows(path, spec) if row["cell"] == "live"]
    assert runner.live_verdict(rows, spec, "r1", lambda text: None) == 0


@pytest.mark.parametrize("kind", sorted(RUNNERS))
def test_a_resume_runs_the_short_rows_again_and_only_those(kind, monkeypatch, tmp_path):
    module, spec = RUNNERS[kind], kinds.get(kind)
    run_dir, (short, refused) = _run_with(tmp_path, kind, [SHORT, REFUSED])
    before = {schema.row_key(row, spec): row for row in schema.read_rows(os.path.join(run_dir, f"{kind}.csv"), spec)}
    ran = []

    def execute(self, item):
        ran.append(item.key(spec.variant_columns))
        assert schema.read_environment(run_dir)["run_state"] == "running"  # should this resume be cut off too
        return FIXTURES[kind].metrics(item)

    monkeypatch.setattr(module.Runner, "execute", execute)
    monkeypatch.setattr(module.Runner, "describe", lambda self, item: {
        "system_version": "fixture", "image_digest": "sha256:" + "0" * 64,
        "config_sha256": self.env["configs"][item.system][item.profile]["sha256"]})
    monkeypatch.setattr(module, "comparable_block", lambda *args: {})
    monkeypatch.setattr(module.runner, "check_resume", lambda env, now: None)
    monkeypatch.setattr(module.kills, "check_resume", lambda env: None)
    monkeypatch.setattr(module.environment, "engine_ref_refusal", lambda: None)
    monkeypatch.setattr(module.environment, "config_drift", lambda paths: [])
    for name in ("ensure_vtop_image", "ensure_minio_image", "ensure_image"):
        monkeypatch.setattr(module.lab, name, lambda *args: "image")
    if kind == "archive":
        monkeypatch.setattr(module, "ensure_tool_images", lambda *args: None)
    argv = ["--resume", "r1", "--results", str(tmp_path), "--max-hours", "1000"]
    assert module.main(argv) == runner.LIVE_REFUSED  # the short row has its result; the refused one stays
    assert ran == [short]
    after = {schema.row_key(row, spec): row for row in schema.read_rows(os.path.join(run_dir, f"{kind}.csv"), spec)}
    assert after.pop(short)["status"] == "ok" and before.pop(short)
    assert after == before and after[refused]["note"] == REFUSED
    env = schema.read_environment(run_dir)
    assert env["run_state"] == "complete"
    event, = [event for event in env["events"] if event["event"] == "live row run again"]
    assert event["row"] == "/".join(short) and event["note"] == SHORT
    schema.load_run(run_dir, spec)
    assert module.main(argv) == runner.LIVE_REFUSED and ran == [short]


def test_a_failed_row_says_how_the_tools_container_ended(monkeypatch, tmp_path):
    states = {"oom": {"Running": False, "ExitCode": 137, "OOMKilled": True},
              "exit": {"Running": False, "ExitCode": 78, "OOMKilled": False},
              "up": {"Running": True, "ExitCode": 0, "OOMKilled": False}}

    class Done:
        def __init__(self, name):
            self.stdout = json.dumps([{"State": states[name]}])

    monkeypatch.setattr(lab, "sh", lambda argv, **kw: Done(argv[-1]))
    assert lab.exit_note("oom") == "its container exited 137, OOMKilled true"
    assert lab.exit_note("exit") == "its container exited 78, OOMKilled false"
    assert lab.exit_note("up") == "its container is still running"
    assert "could not be read" in lab.exit_note("") and "could not be read" in lab.exit_note("gone")
    for kind, module in RUNNERS.items():
        tool = type("Tool", (), {name: (lambda self, *a, **k: None) for name in (
            "down", "up_base", "gen", "save_logs", "backlog", "end_offsets")})()
        tool.container = lambda: "oom"
        if kind == "archive":
            tool.memory_kills = 0
            tool.end_of_life = module.Lab.end_of_life.__get__(tool)
            tool.exit_note = module.Lab.exit_note.__get__(tool)
            monkeypatch.setattr(module, "Lab", lambda *args, _tool=tool, **kw: _tool)
        else:
            monkeypatch.setattr(module.Runner, "lab_class", lambda self, *args, _tool=tool, **kw: _tool)
        driver = module.Runner(type("Args", (), {"tool_cpus": "2", "tool_memory": "2g"})(),
                               FIXTURES[kind].environment("r"), str(tmp_path), "")

        def failed(*args):
            raise runner.ToolFailed("the tool exited before the run reached quiescence")

        monkeypatch.setattr(driver, "_cell", failed)
        if kind == "archive":
            monkeypatch.setattr(driver, "ensure_images", lambda system: None)
        item = next(item for item in plans.schedule(_plan(kind, "smoke"), kinds.get(kind)) if item.system == "vtop")
        why = (r"quiescence; tool at the end: exit code 137, killed for memory 1x" if kind == "archive"
               else r"quiescence \(its container exited 137, OOMKilled true\)")
        with pytest.raises(runner.ToolFailed, match=why):
            driver.execute(item)


# ------------------------------------------------------ a cell's own file


def _settings(path):
    with open(os.path.join(environment.REPO, path), encoding="utf-8") as handle:
        return [line.split() for line in handle if line.strip() and not line.strip().startswith("#")]


def test_fluent_bit_reads_the_active_file_alone_in_the_live_cells_and_nothing_else_differs():
    main = spool_run.config_path("fluent-bit", "durable", "drain")
    live = {spool_run.config_path("fluent-bit", "durable", cell) for cell in LIVE_CELLS}
    assert main == spool_run.CONFIGS["fluent-bit"]["durable"] and len(live) == 1 and main not in live
    ours, theirs = _settings(main), _settings(live.pop())
    differ = [(a, b) for a, b in zip(ours, theirs) if a != b]
    assert len(ours) == len(theirs) and differ == [
        (["path", "/spool/file/app.log*,/spool/syslog-spool/app.log*"],
         ["path", "/spool/file/app.log,/spool/syslog-spool/app.log"])]


def test_the_settings_that_made_the_published_crash_and_rotation_rows_are_gone():
    for path in (spool_run.config_path("fluent-bit", "durable", cell) for cell in ("drain", "live")):
        said = dict(line for line in _settings(path) if len(line) == 2)
        # `on`: a chunk cut off by a kill is thrown away. `no_limits`: this output caps it to 5.
        assert said["storage.checksum"] == "off" and int(said["retry_limit"]) >= 1000
    for path in spool_run.CONFIGS["vector"].values():
        assert ["strategy:", "checksum"] in _settings(path) and ["strategy:", "device_and_inode"] not in _settings(path)


def test_the_lab_of_a_live_cell_is_given_the_live_file(monkeypatch, tmp_path):
    given = {}

    class Lab:
        def __init__(self, project, system, config, **kw):
            given["config"] = config

        def __getattr__(self, name):
            return lambda *args, **kw: None

    monkeypatch.setattr(spool_run.Runner, "lab_class", Lab)
    monkeypatch.setattr(spool_run.Runner, "_cell", lambda self, item, tool, logs: {"cell": item.cell})
    driver = spool_run.Runner(type("Args", (), {"tool_cpus": "2", "tool_memory": "2g"})(),
                              FIXTURES["spool"].environment("r"), str(tmp_path), "")
    for item in plans.schedule(_plan("spool", "jan-live"), kinds.get("spool")):
        if item.system == "fluent-bit" and item.repetition == 1:
            driver.execute(item)
            want = "durable-live.conf" if item.cell == "live" else "durable.conf"
            assert os.path.basename(given["config"]) == want


def test_a_run_records_the_file_each_cell_ran_with_and_a_row_is_held_to_it():
    for name, own in (("jan-live", ["live"]), ("hosted-live", ["live-check"]), ("jan-drain-spool", [])):
        files, cells = spool_run.configs_of(_plan("spool", name))
        recorded = environment.record_configs(files, cells=cells)
        assert sorted(recorded["fluent-bit"]["durable"].get("cells") or {}) == own, name
        assert "cells" not in recorded["vector"]["acks"]
        hashes = environment.config_hashes(recorded)["fluent-bit"]
        assert sorted(hashes) == ["durable"] + [f"durable in {cell}" for cell in own] + ["durable-active"]
        assert spool_run.record_durability(recorded)["fluent-bit"]["durable"]["storage.checksum"] == "off"
    spec, env = kinds.get("spool"), FIXTURES["spool"].environment("r", plan_name="jan-live")
    env["configs"] = environment.record_configs(*spool_run.configs_of(env["plan"])[:1],
                                                cells=spool_run.configs_of(env["plan"])[1])
    env["comparable"]["images"] = {}
    driver = spool_run.Runner(None, env, "/nowhere", "")
    rows = []
    for item in plans.schedule(env["plan"], spec):
        if item.system == "fluent-bit" and item.repetition == 1:
            row = {column: "" for column in spec.columns}
            row.update({k: str(v) for k, v in runner.base_row(env, item, **driver.describe(item)).items()})
            row.update({k: str(v) for k, v in FIXTURES["spool"].metrics(item).items()}, status="ok")
            rows.append(row)
            want = os.path.basename(spool_run.require_config(item.system, item.profile, item.cell))
            assert want == ("durable-live.conf" if item.cell == "live" else "durable.conf")
    assert not schema.check_rows(rows, spec, env)
    live, smoke = (next(row for row in rows if row["cell"] == cell) for cell in ("live", "smoke"))
    assert live["config_sha256"] != smoke["config_sha256"]
    for row, other in ((live, smoke), (smoke, live)):
        problems = schema.check_rows([dict(row, config_sha256=other["config_sha256"])], spec, env)
        assert any("is not the hash of the configuration" in problem for problem in problems)


# --------------------------------------------- the plan's minutes and hours


def test_a_plan_whose_minutes_do_not_hold_its_own_load_is_refused():
    def refused(kind, name, cell, match, **params):
        plan = copy.deepcopy(_plan(kind, name))
        for key in ("projected_hours", "expected_rows"):
            plan.pop(key, None)
        entry = next(entry for entry in plan["cells"] if entry["cell"] == cell)
        entry.update({key: value for key, value in params.items() if key == "minutes_per_run"})
        entry["params"].update({key: value for key, value in params.items() if key != "minutes_per_run"})
        with pytest.raises(plans.PlanRefused, match=match):
            plans.check_plan(plan, kinds.get(kind))

    refused("spool", "jan-live", "live", "minutes_per_run is 13, but the load alone runs 12", minutes_per_run=13)
    refused("spool", "jan-live", "live", "the load alone runs 32 minutes", measure_seconds=1800)
    refused("archive", "full", "live", "the load alone runs 32 minutes", measure_seconds=1800)
    refused("spool", "jan-drain-spool", "drain", "a backlog of 8.0 GiB takes about", records=2 * 21474836)
    refused("spool", "jan-drain-spool", "drain", "a backlog of 4.0 GiB takes about", minutes_per_run=8)


def test_the_cooldown_a_plan_states_is_slept_by_default_and_the_command_can_change_it(monkeypatch, capsys):
    plan, spec = _plan("spool", "jan-drain-spool"), kinds.get("spool")
    assert plans.projected_hours(plan, spec) * 60 == pytest.approx(8 * 3 + 24 * 9 + 32)
    assert plans.projected_hours(plan, spec, 0.0) * 60 == pytest.approx(8 * 3 + 24 * 9)
    assert plans.cooldown_of(plan, None) == 60.0 and plans.cooldown_of(plan, 0.0) == 0.0
    assert plans.cooldown_of(_plan("spool", "full"), None) == 0.0
    assert spool_run.main(["--plan", "jan-drain-spool", "--dry-run"]) == 0
    assert "with 60 s between runs" in capsys.readouterr().out
    for wrong in (-1, "60", True):
        with pytest.raises(plans.PlanRefused, match="cooldown_seconds"):
            plans.check_plan(dict(plan, cooldown_seconds=wrong), spec)
    for kind in RUNNERS:
        for name in plans.load_plans(_path(kind, "plans.json"))["plans"]:
            assert (_plan(kind, name).get("cooldown_seconds") == 60) == name.startswith("jan-"), name


@pytest.mark.parametrize("kind", sorted(RUNNERS))
def test_a_resume_with_a_plans_file_whose_plan_is_another_one_is_refused(kind, tmp_path):
    module = RUNNERS[kind]
    recorded = {"plan": {key: value for key, value in _plan(kind, "smoke").items() if key != "_comment"}}
    plans.narrow(recorded["plan"], ["vtop"])

    def resume(path):
        args = type("Args", (), {"smoke": False, "plan": None, "tools": None, "host_class": None, "plans": str(path)})
        return module.plan_for(args, recorded)

    assert resume(_path(kind, "plans.json")) == recorded["plan"]
    other = plans.load_plans(_path(kind, "plans.json"))
    other["plans"]["smoke"]["cells"][0]["repetitions"] = 2
    changed, without = tmp_path / "other.json", tmp_path / "without.json"
    changed.write_text(json.dumps(other))
    without.write_text(json.dumps({"kind": kind, "plans": {}}))
    for path, why in ((changed, "is not the plan the run recorded"), (without, "no plan named"),
                      (tmp_path / "absent.json", "No such file")):
        with pytest.raises(plans.PlanRefused, match=why):
            resume(path)


# ------------------------------------------------------------ what the page shows


def test_the_live_chart_shows_the_lines_archived_twice_even_for_a_tool_that_did_not_keep_up():
    chart = next(chart for chart in spool_report.REPORT.charts if chart.name == "spool-live-latency")
    twice = next(metric for metric in chart.metrics if metric.column == "duplicates")
    p99 = next(metric for metric in chart.metrics if metric.column == "visible_p99_ms")
    spec = kinds.get("spool")
    row = {column: "" for column in spec.columns}
    row.update(system="vtop", profile="strong", cell="live", source="file", rotation="rename", status="ok",
               sustained="false", duplicates="50", records_expected="200", visible_p99_ms="9")
    group = ("live", ("file", "rename"))

    def shown(metric, **change):
        return creport.value([dict(row, **change)], spec, metric, group, "vtop", "strong")

    assert twice.ranked and shown(twice).summary.median == 25.0
    assert shown(p99).stub == "not sustained" and shown(p99, sustained="true").summary.median == 9.0
    assert shown(twice, records_expected="0").stub == "not measured"
    assert shown(twice, status="refused", note="x").stub == "refused"


def test_failed_container_inspection_does_not_hide_the_original_failure(monkeypatch):
    def gone(*args, **kwargs):
        raise RuntimeError("inspect failed")

    monkeypatch.setattr(lab, "sh", gone)
    assert "could not be read" in lab.exit_note("gone")


@pytest.mark.parametrize("reply", ["[]", "not json", '[{"State": {"Running": false, "ExitCode": 137}}]'])
def test_partial_container_state_is_not_proof_of_no_memory_kill(monkeypatch, tmp_path, reply):
    monkeypatch.setattr(lab, "sh", lambda *args, **kw: SimpleNamespace(stdout=reply))
    tool, _ = _archive_lab(tmp_path, monkeypatch, None)
    monkeypatch.setattr(tool, "container", lambda: "gone")
    assert "could not be read" in lab.exit_note("gone")
    assert "not known" in archive_run._state_of(tool)
