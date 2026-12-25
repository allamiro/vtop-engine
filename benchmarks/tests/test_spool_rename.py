"""The rename cells of the spool comparison (#748): app.log renamed, with unread lines in it, to a name that no
pattern matches. The generator, the control readers and the runner's cell are the real ones; only Docker is not."""
from __future__ import annotations

import io
import itertools
import json
import os
import re

import pytest
from test_spool_compare import _stub_the_lab

from compare_common import checker, runner, schema
from compare_common import plan as plans
from compare_common import report as creport
from spool_compare import assert_unmatched, control_reader, fixture, generator, run, unmatched, unmatched_proof
from spool_compare.kind import KIND, RENAME_CELLS
from spool_compare.report import REPORT

SPOOL = os.path.dirname(os.path.abspath(run.__file__))
RUNNING, STOPPED = RENAME_CELLS
ACTIVE_PROFILES = [(system, profile) for system, profiles in run.CONFIGS.items() for profile in profiles
                   if profile.endswith("-active")]


def _plan(name):
    return plans.select(plans.load_plans(os.path.join(SPOOL, "plans.json")), name)


def _config(system, profile):
    with open(run.require_config(system, profile), encoding="utf-8") as handle:
        return handle.read()


def _spool(tmp_path, **kw):
    return generator.Spool(str(tmp_path / "s"), "rename-unmatched", seed=748, tag="abcd1234", rotate_bytes=1000, **kw)


# ------------------------------------------------------------- the generator


def test_an_unmatched_rename_happens_when_the_harness_asks_and_never_by_size(tmp_path):
    spool = _spool(tmp_path)
    spool.write(100)  # twenty times rotate_bytes
    assert spool.files() == ["app.log"] and spool.rotations == []
    was = os.stat(spool.path).st_ino
    event = spool.rotate()
    assert spool.files() == ["app.log", "app.log.1"]
    assert (event["first_seq"], event["next_seq"], event["bytes"]) == (0, 100, 100 * 201)
    assert event["inode"] == event["target_inode"] == was != event["active_inode"]
    spool.write(5)
    assert spool.rotate()["first_seq"] == 100
    unmatched.check_rename(event, range(60, 100), 201)


# ------------------------------------------------- holding the tool, and no result


def test_the_lines_are_written_and_the_file_renamed_while_the_tool_is_held():
    log, state, seq = [], {"held": False}, [10]

    def hold(value, name):
        def act():
            state["held"] = value
            log.append(name)
        return act

    def write(count):
        assert state["held"]
        seq[0] += count
        log.append(count)
        return seq[0]

    def rotate():
        assert state["held"]
        log.append("rename")
        return {}

    unread, _event = unmatched.rename_with_unread(hold(True, "hold"), lambda: state["held"], hold(False, "go"), write,
                                                  rotate, 7, 3)
    assert unread == range(10, 17) and log == ["hold", 0, 7, "rename", 3, "go"]
    # A hold that did not take, and one that ended before the rename was over.
    for answers in ([False], [True, False]):
        calls = iter(answers)
        with pytest.raises(runner.CellRefused, match="^NO RESULT: the tool (was not held|ran before)"):
            unmatched.rename_with_unread(lambda: None, lambda: next(calls), lambda: pytest.fail("let go"),  # noqa: B023
                                         lambda count: 0, dict, 7, 3)


@pytest.mark.parametrize("change, unread, match", [
    ({}, range(100, 100), "no unread line"),
    ({"style": "copytruncate"}, range(60, 100), "not by a rename"),
    ({"target_inode": 9}, range(60, 100), "not the file that was app.log"),
    ({"active_inode": 7}, range(60, 100), "not the file that was app.log"),
    ({"bytes": 201 * 60}, range(60, 100), "not the end of app.log.1"),
    ({"first_seq": 70, "bytes": 201 * 30}, range(60, 100), "not the end of app.log.1"),
    ({}, range(60, 99), "not the end of app.log.1"),
])
def test_a_rename_that_took_no_unread_line_away_is_no_result(change, unread, match):
    event = {"style": "rename-unmatched", "file": "app.log.1", "inode": 7, "target_inode": 7, "active_inode": 8,
             "first_seq": 0, "next_seq": 100, "bytes": 201 * 100}
    unmatched.check_rename(event, range(60, 100), 201)
    with pytest.raises(runner.CellRefused, match=f"^NO RESULT: .*{match}"):
        unmatched.check_rename({**event, **change}, unread, 201)


@pytest.mark.parametrize("system, profiles", sorted(run.CONFIGS.items()))
def test_a_pattern_that_matches_the_new_name_is_no_result(system, profiles):
    for profile in profiles:
        for source in ("file", "syslog-spool") if profile != "whole-file-active" else ("file",):
            if profile.endswith("-active"):
                unmatched.check_patterns(_config(system, profile), source, "app.log.1")
            else:
                with pytest.raises(runner.CellRefused, match="^NO RESULT: the configuration watches app.log.1 too"):
                    unmatched.check_patterns(_config(system, profile), source, "app.log.1")
    with pytest.raises(runner.CellRefused, match="^NO RESULT: the configuration does not watch"):
        unmatched.check_patterns(_config("vtop", "whole-file-active"), "syslog-spool", "app.log.1")


# ------------------------------------------------------------ the configurations


@pytest.mark.parametrize("system, profile", ACTIVE_PROFILES)
def test_an_active_profile_is_its_base_with_app_log_as_the_only_pattern(system, profile):
    def settings(name):
        lines = (line.split(" #")[0].rstrip() for line in _config(system, name).splitlines())
        return [line for line in lines if line.strip() and not line.lstrip().startswith("#")]

    base = "strong-active" if profile == "whole-file-active" else profile[:-len("-active")]
    want = [line.replace("app.log*", "app.log") for line in settings(base)]
    got = settings(profile)
    if system == "vector":  # the default, stated
        got.remove("    rotate_wait_secs: 9223372036854775807")
    if profile == "whole-file-active":
        got.remove("    whole_file: true")
        at = want.index("  syslog_spool:")
        del want[at:at + 4]
    assert got == want


def test_each_tools_setting_for_a_renamed_file_is_the_one_its_page_states():
    assert re.search(r"(?m)^\s+rotate_wait\s+30$", _config("fluent-bit", "durable-active"))
    assert "`rotate_wait 30`" in unmatched.FOLLOWS["fluent-bit"]["setting"]
    assert "rotate_wait_secs: 9223372036854775807" in _config("vector", "acks-active")
    plan = _plan("hosted-unmatched")
    said = run.deviations(plan)
    assert sum(text.startswith("Following a renamed file, ") for text in said) == 3
    assert run.ACTIVE_ONLY in said and not any("app.log*" in text for text in said)
    assert run.deviations(_plan("full")) == run.DEVIATIONS and any("app.log*" in text for text in run.DEVIATIONS)


def test_the_rename_cells_take_active_profiles_only_and_those_take_nothing_else():
    plan = _plan("hosted-unmatched")
    plan["profiles"] = dict(plan["profiles"], vtop=["strong"])
    with pytest.raises(plans.PlanRefused, match="needs a profile that watches app.log alone"):
        plans.check_plan(plan, KIND)
    plan = _plan("hosted-rotation")
    plan["profiles"] = dict(plan["profiles"], vtop=["strong-active"])
    with pytest.raises(plans.PlanRefused, match="runs the rename cells and their smoke only"):
        plans.check_plan(plan, KIND)


# ------------------------------------------------------------- what a row says


def test_a_line_left_behind_by_design_is_named_as_that_only_where_the_documentation_rules_the_case_out():
    def say(system, cell, *seen):
        text = unmatched.note(system, cell, unmatched.Seen(*seen))
        assert unmatched.read_note(text) == seen
        return unmatched.verdict("ok", seen[1] + seen[2], text)

    for system in ("fluent-bit", "vector", "vtop"):
        assert say(system, RUNNING, 30, 0, 0) == say(system, STOPPED, 30, 0, 0) == unmatched.KEPT
        assert say(system, RUNNING, 30, 1, 0) == unmatched.LOST
        # One line lost elsewhere is not what the design explains.
        assert say(system, STOPPED, 30, 30, 1) == unmatched.LOST
    assert say("fluent-bit", STOPPED, 30, 30, 0) == say("vector", STOPPED, 30, 30, 0) == unmatched.LEFT
    assert say("vtop", STOPPED, 30, 30, 0) == unmatched.LOST


@pytest.mark.parametrize("status, gaps, seen", [
    ("refused", -1, None), ("failed", -1, None), ("ok", 0, None), ("ok", 0, (0, 0, 0)), ("ok", 5, (30, 0, 0)),
    ("refused", 0, (30, 0, 0))])
def test_a_row_that_measured_no_unread_line_is_never_a_pass(status, gaps, seen):
    text = unmatched.note("vtop", RUNNING, unmatched.Seen(*seen)) if seen else "something else"
    assert unmatched.verdict(status, gaps, text) == unmatched.NONE


# ------------------------------------- the whole cell, on readers with a known answer


class _Tool:
    """The lab of one run without Docker: the real generator, and a control reader that is held as a container is."""

    env: dict

    def __init__(self, tmp_path, reader, tag, source, *, freezes=True, stops=True):
        self.env = {"TOOL_CONFIG": os.path.join(SPOOL, "tools", "control", f"{reader}.json")}
        self.spool = generator.Spool(str(tmp_path / source), "rename-unmatched", seed=748, tag=tag)
        self.follow, self.freezes, self.stops = reader == "follows-rename", freezes, stops
        self.state, self.objects = {}, {}
        self.alive = self.paused = False

    def _reader(self):
        self.reader = control_reader.Reader(self.spool.path, self.follow, self.state, lambda: None,
                                            self.objects.__setitem__)

    def _work(self):
        if self.alive and not self.paused:
            self.reader.step()

    def gen(self, path, body=None):
        out = {}
        if path == "/backlog":
            self.spool.write(body["count"])
        elif path == "/rotate":
            out = self.spool.rotate()
        self._work()
        return {"next_seq": self.spool.next_seq, "rotations": self.spool.rotations, **out}

    def create_tool(self):
        return "container"

    def start_tool(self):
        self.alive = True
        self._reader()
        self._work()
        return 1000.0

    restart_tool = start_tool

    def stop_tool(self):
        self.alive = not self.stops

    def freeze_tool(self):
        self.paused = self.freezes

    def frozen(self):
        return self.paused

    def thaw_tool(self):
        self.paused = False
        self._work()

    def running(self):
        return self.alive

    def request_counts(self):
        return {}

    def listing(self, prefix):
        return [{"key": key, "size": len(body), "lastModified": "2027-01-01T00:00:00Z"}
                for key, body in self.objects.items()]

    polls = 0

    def snapshot(self, prefix, out_dir):
        return checker.Snapshot(dict(self.objects), {key: 1.0 for key in self.objects}, [])


class _Sampler:
    samples, errors, interval = [], [], 0.5

    def __init__(self, *args):
        pass

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        pass


@pytest.fixture
def cell(monkeypatch, tmp_path):
    monkeypatch.setattr(run.cgroup, "Sampler", _Sampler)
    monkeypatch.setattr(run, "quiesce", lambda listing, *a, **kw: listing())
    monkeypatch.setattr(run, "_until", lambda *a, **kw: True)
    monkeypatch.setattr(run.store, "requests_by_method", lambda *a: {})
    driver = run.Runner(None, {"run_id": "r"}, str(tmp_path), "")

    count = itertools.count()

    def go(reader, name, source="file", *, params=None, **kw):
        logs = tmp_path / str(next(count))
        logs.mkdir()
        tool = _Tool(logs, reader, driver.tag, source, **kw)
        item = plans.Planned("control", reader, name, 1, {"source": source, "rotation": "rename-unmatched"},
                             {"records": 900, "seed": 748, **(params or {})}, "correctness")
        return driver._cell(item, tool, str(logs))

    return go


@pytest.mark.parametrize("source", ["file", "syslog-spool"])
@pytest.mark.parametrize("name", RENAME_CELLS)
def test_a_reader_that_stops_at_the_rename_is_a_loss_and_one_that_follows_the_file_is_not(cell, name, source, tmp_path):
    row = cell("follows-rename", name, source)
    assert (row["gaps"], row["duplicates"], row["rotations"], row["records_expected"]) == (0, 0, 1, 900)
    assert unmatched.verdict("ok", row["gaps"], row["note"]) == unmatched.KEPT
    with open(tmp_path / "0" / "rename.json", encoding="utf-8") as handle:
        assert json.load(handle)["unread"] == [300, 600]
    row = cell("stops-at-rename", name, source)
    assert row["gaps"] == 300 and unmatched.read_note(row["note"]) == (300, 300, 0)
    assert unmatched.verdict("ok", row["gaps"], row["note"]) == unmatched.LOST


def test_a_run_without_an_unread_line_or_a_held_tool_is_no_result(cell):
    for name, kw, match in ((RUNNING, {"params": {"unread": 0}}, "no unread line"),
                            (RUNNING, {"freezes": False}, "the tool was not held"),
                            (STOPPED, {"stops": False}, "the tool was not held")):
        with pytest.raises(runner.CellRefused, match=f"^NO RESULT: {match}"):
            cell("follows-rename", name, **kw)


# ------------------------------------------------------------- the proof's own rule


def test_the_proof_wants_a_loss_of_exactly_the_unread_lines_and_the_right_refusal():
    lost = unmatched_proof.Case("stops-at-rename", RUNNING, "file", unmatched.LOST)

    def say(*seen):
        return unmatched.note("control", RUNNING, unmatched.Seen(*seen))

    assert unmatched_proof.as_expected(lost, unmatched.LOST, say(30, 30, 0))
    assert not unmatched_proof.as_expected(lost, unmatched.LOST, say(30, 29, 0))
    assert not unmatched_proof.as_expected(lost, unmatched.LOST, say(30, 30, 1))
    assert not unmatched_proof.as_expected(lost, unmatched.KEPT, say(30, 0, 0))
    broken = unmatched_proof.CASES[-1]
    assert unmatched_proof.as_expected(broken, unmatched.NONE, "NO RESULT: the tool was not held when")
    assert not unmatched_proof.as_expected(broken, unmatched.NONE, "NO RESULT: no unread line")
    expected = [(case.reader, case.cell, case.expect) for case in unmatched_proof.CASES]
    for name in RENAME_CELLS:
        assert ("stops-at-rename", name, unmatched.LOST) in expected
        assert ("follows-rename", name, unmatched.KEPT) in expected
        assert ("follows-rename", name, unmatched.NONE) in expected


# --------------------------------------------------------------- the gate


def _run_with(tmp_path, change=lambda row: None):
    run_dir = fixture.write_run(str(tmp_path), plan_name="hosted-unmatched", host_class="hosted")
    path = os.path.join(run_dir, "spool.csv")
    rows = schema.read_rows(path, KIND)
    os.unlink(path)
    for row in rows:
        change(row)
        schema.append_row(path, KIND, row)
    out = io.StringIO()
    return run_dir, assert_unmatched.check(run_dir, out), out.getvalue()


def _keep(row):
    if row["cell"] in RENAME_CELLS and row["system"] == "vtop":
        row.update(gaps="0", note=unmatched.note("vtop", row["cell"], unmatched.Seen(30, 0, 0)))


def _vtop(unread, missing, elsewhere, marked_only=False):
    """VTOP's rows with this result; `marked_only` leaves the rows without a mark with every line kept."""
    def change(row):
        if row["cell"] in RENAME_CELLS and row["system"] == "vtop":
            key = tuple(row[name] for name in ("system", "profile", "cell", "source"))
            if marked_only and key not in assert_unmatched.KNOWN_LOSSES:
                return _keep(row)
            seen = unmatched.Seen(unread, missing, elsewhere)
            row.update(gaps=str(missing + elsewhere), note=unmatched.note("vtop", row["cell"], seen))
    return change


def test_without_a_mark_the_gate_is_red_for_a_line_vtop_lost_and_green_when_it_kept_them(tmp_path, monkeypatch):
    monkeypatch.setattr(assert_unmatched, "KNOWN_LOSSES", {})
    _dir, code, out = _run_with(tmp_path / "a", _vtop(30, 30, 0))
    assert code == 1 and out.count("FAIL: vtop/") == 4 == out.count("FAIL")
    # Fluent Bit and Vector leave lines behind here, and that is their result.
    run_dir, code, out = _run_with(tmp_path / "b", _keep)
    assert code == 0 and "FAIL" not in out and out.count(unmatched.LEFT) == 4 and out.count("LOST") == 2
    schema.load_run(run_dir, KIND)
    assert run.rename_problems(run_dir) == []


def test_a_marked_row_is_green_only_with_exactly_the_documented_loss(tmp_path):
    _dir, code, out = _run_with(tmp_path / "known", _vtop(30, 30, 0, marked_only=True))
    assert code == 0 and "FAIL" not in out and out.count("KNOWN LOSS (docs/") == 3
    # An engine that does not follow a renamed file (up to v0.12.13): the row without a mark is red.
    _dir, code, out = _run_with(tmp_path / "older", _vtop(30, 30, 0))
    assert code == 1 and out.count("FAIL") == 1 == out.count("FAIL: vtop/strong-active/rename-while-running/1/file")
    # Gone, partly gone, and a loss that nobody documented.
    for name, seen in (("gone", (30, 0, 0)), ("fewer", (30, 29, 0)), ("others", (30, 30, 1))):
        _dir, code, out = _run_with(tmp_path / name, _vtop(*seen, marked_only=True))
        assert code == 1 and out.count("FAIL: vtop/") == 3 == out.count("FAIL"), name
        assert out.count("remove the mark in assert_unmatched.KNOWN_LOSSES") == 3 and "KNOWN LOSS (" not in out


def test_one_mark_covers_one_profile_cell_and_source(tmp_path, monkeypatch):
    marks = assert_unmatched.KNOWN_LOSSES
    assert {key[0] for key in marks} == {"vtop"}
    row = {"status": "ok", "gaps": "30"}
    for key in marks:
        lost = {**row, **dict(zip(("system", "profile", "cell", "source"), key)),
                "note": unmatched.note("vtop", key[2], unmatched.Seen(30, 30, 0))}
        monkeypatch.setattr(assert_unmatched, "KNOWN_LOSSES", {key: marks[key]})
        assert assert_unmatched.judge(lost)[0]
        monkeypatch.setattr(assert_unmatched, "KNOWN_LOSSES", {k: v for k, v in marks.items() if k != key})
        assert assert_unmatched.judge(lost) == (False, unmatched.LOST)


def test_a_known_loss_is_one_that_the_documentation_states():
    root = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
    for known in assert_unmatched.KNOWN_LOSSES.values():
        with open(os.path.join(root, known.path), encoding="utf-8") as text:
            assert known.words in " ".join(text.read().split()), known


def test_a_row_without_a_result_is_red_whoever_it_belongs_to_and_the_run_exits_non_zero(tmp_path, monkeypatch, capsys):
    def none(row):
        _vtop(30, 30, 0, marked_only=True)(row)
        if row["system"] == "vector" and row["cell"] == STOPPED and row["source"] == "file":
            row.update(status="refused", gaps="", note="NO RESULT: no unread line was in the file")

    run_dir, code, out = _run_with(tmp_path, none)
    assert code == 1 and out.count("FAIL: vector/acks-active/rename-while-stopped") == 1 == out.count("FAIL")
    problem, = run.rename_problems(run_dir)
    assert problem.startswith("vector/acks-active/rename-while-stopped/1/file/rename-unmatched: refused, NO RESULT")
    _stub_the_lab(monkeypatch, tmp_path)
    monkeypatch.setattr(run, "rename_problems", lambda _dir: [problem])
    argv = ["--plan", "hosted-unmatched", "--results", str(tmp_path / "r"), "--run-id"]
    assert run.main([*argv, "x"]) == 1
    assert f"no result: {problem}" in capsys.readouterr().out
    monkeypatch.setattr(run, "rename_problems", lambda _dir: [])
    assert run.main([*argv, "y"]) == 0


def test_a_row_of_these_cells_says_how_many_lines_were_unread():
    row = {"source": "file", "rotation": "rename-unmatched", "profile": "strong-active", "cell": RUNNING,
           "status": "ok", "rotations": "1", "note": unmatched.note("vtop", RUNNING, unmatched.Seen(30, 30, 0)),
           **dict.fromkeys(KIND.metric_columns[:7], "0")}
    assert KIND.check_row(row) == []
    assert KIND.check_row({**row, "note": "fine"}) and KIND.check_row({**row, "rotations": "2"})
    assert KIND.check_row({**row, "rotation": "rename"}) and KIND.check_row({**row, "profile": "strong"})


def test_a_chart_names_lines_left_behind_by_design_and_does_not_add_them_up_as_lost(tmp_path):
    run_dir, _code, _out = _run_with(tmp_path)
    rows = schema.read_rows(os.path.join(run_dir, "spool.csv"), KIND)
    gaps = next(metric for chart in REPORT.charts for metric in chart.metrics if metric.id == "gaps")

    def value(system, profile, name):
        return creport.value(rows, KIND, gaps, (name, ("file", "rename-unmatched")), system, profile)

    assert value("vector", "acks-active", STOPPED).stub == "does not follow by design (30000 lines)"
    assert value("fluent-bit", "durable-active", RUNNING).summary.median == 30000
    assert value("vtop", "strong-active", STOPPED).summary.median == 30000
