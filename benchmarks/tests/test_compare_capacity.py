"""The live cells' capacity check, the committed January and December plans of the archive and spool comparisons, and
the command a run records (#746, #748). No Docker: the labs are stubbed, the generators are the real ones."""
from __future__ import annotations

import copy
import csv
import gzip
import io
import json
import os
import re
import statistics

import pytest

from archive_compare import commits, producer
from archive_compare import fixture as archive_fixture
from archive_compare import run as archive_run
from compare_common import assert_live, capacity, checker, environment, kills, kinds, runner, schema
from compare_common import plan as plans
from spool_compare import fixture as spool_fixture
from spool_compare import generator
from spool_compare import run as spool_run

BENCH = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
RUNNERS = {"archive": archive_run, "spool": spool_run}
FIXTURES = {"archive": archive_fixture, "spool": spool_fixture}


def _path(kind, *parts):
    return os.path.join(BENCH, f"{kind}_compare", *parts)


def _plan(kind, name):
    return plans.select(plans.load_plans(_path(kind, "plans.json")), name)


def _cells(plan, *names):
    return [cell for cell in plan["cells"] if cell["cell"] in names]


# ------------------------------------------------------------- the rule


def test_a_rate_is_refused_above_eight_tenths_of_the_measured_capacity_and_the_reason_names_both():
    assert capacity.refusal(800.0, 1000.0, "records") is None
    reason = capacity.refusal(800.1, 1000.0, "records")
    assert reason.startswith(capacity.REFUSED) and "800.1 records/s" in reason and "1000 records/s" in reason
    assert capacity.refusal(1.0, 0.0, "lines")  # a generator that wrote nothing can offer nothing
    assert "0.25 of it" in capacity.note(250.0, 1000.0, "lines")


def test_a_generator_more_than_a_twentieth_under_its_rate_did_not_offer_it():
    assert capacity.short(100.0, 95.0, "lines") is None
    assert "94.0 of 100.0 lines/s" in capacity.short(100.0, 94.0, "lines")


class _Clock:
    def __init__(self):
        self.now = 1000.0

    def __call__(self):
        return self.now

    def sleep(self, seconds):
        self.now += seconds


def test_the_capacity_leaves_out_the_settling_time_and_counts_the_live_writers_own_pause():
    clock = _Clock()
    bursts = []

    def burst():
        clock.now += 3.0 if not bursts else 0.09  # the reader is still starting during the first one
        bursts.append(clock.now)
        return 100

    got = capacity.measure(burst, settle=2.0, seconds=5.0, clock=clock, sleep=clock.sleep)
    assert got["per_second"] == pytest.approx(100 / 0.1)  # 0.09 s of writing and the 0.01 s pause
    assert got["seconds"] >= 5.0 and got["count"] == 100 * (len(bursts) - 1)


def test_the_producers_probe_does_the_live_writers_work_and_a_slow_reader_holds_it_back():
    clock = _Clock()

    class Out(io.BytesIO):
        per_flush = 0.0

        def flush(self):
            clock.now += self.per_flush

    def run_probe(per_flush):
        out, log = Out(), io.StringIO()
        out.per_flush = per_flush
        got = producer.probe(out, log, seed=746, tag="abcd1234", size=100, settle=0.5, seconds=2.0, clock=clock,
                             sleep=clock.sleep)
        return got["per_second"], out.getvalue(), log.getvalue()

    fast, wrote, logged = run_probe(0.09)
    slow, _, _ = run_probe(0.39)
    assert fast == pytest.approx(producer.PROBE_BURST / 0.1) and slow == pytest.approx(producer.PROBE_BURST / 0.4)
    count = wrote.count(b"\n")
    out, log = io.BytesIO(), io.StringIO()
    producer.live(out, log, seed=746, tag="abcd1234", start=0, rate=count, seconds=1.0, size=100, clock=clock,
                  sleep=clock.sleep)
    assert wrote.startswith(out.getvalue()[:5000])  # the same bytes

    def places(text):
        return [line.rsplit(",", 1)[0] for line in text.splitlines()[:50]]

    assert places(logged) == places(log.getvalue())  # and the same log, but for the times


def test_the_producers_probe_command_leaves_its_rate_and_no_log_of_records(tmp_path, monkeypatch):
    monkeypatch.setattr("sys.stdout", io.TextIOWrapper(io.BytesIO()))
    monkeypatch.setattr(producer, "probe", lambda out, log, **kw: {"per_second": 5.0})
    assert producer.main(["probe", "--size", "100", "--log", str(tmp_path / "probe.json")]) == 0
    assert os.listdir(tmp_path) == ["probe.json"]
    assert json.loads((tmp_path / "probe.json").read_text()) == {"per_second": 5.0}


def test_the_generators_probe_writes_where_no_tool_reads_and_leaves_the_spool_as_it_was(tmp_path, monkeypatch):
    spool = generator.Spool(str(tmp_path / "file"), "copytruncate", seed=748, tag="abcd1234", rotate_bytes=100_000)
    spool.write(10)
    before = (spool.next_seq, spool.files(), list(spool.written), list(spool.rotations))
    seen = []
    write = generator.Spool.write

    def watched(self, count, **kw):
        seen.append((self.directory, self.rotation, self.line_bytes, self.rotate_bytes, self.tag, kw))
        return write(self, count, **kw)

    monkeypatch.setattr(generator.Spool, "write", watched)
    got = generator.probe(str(tmp_path), spool, settle=0.0, seconds=0.0)
    assert got["per_second"] > 0
    directory = os.path.join(str(tmp_path), generator.PROBE_DIRECTORY)
    assert seen[0] == (directory, "copytruncate", 200, 100_000, "probe000", {"record_times": True})
    assert (spool.next_seq, spool.files(), spool.written, spool.rotations) == before
    assert os.listdir(tmp_path) == ["file"]
    # Every tool's patterns name a source's own directory, so none reaches the probe's.
    for parent, _dirs, files in os.walk(_path("spool", "tools")):
        for name in files:
            with open(os.path.join(parent, name), encoding="utf-8") as handle:
                for pattern in re.findall(r"/spool/[^\s,\"']+", re.sub(r"(?m)^\s*#.*$", "", handle.read())):
                    assert pattern.split("/")[2] in generator.SOURCES, (name, pattern)


# ------------------------------------------------ the rule in the two runners


class _Sampler:
    samples, errors, interval = [], [], 0.5

    def __init__(self, *args):
        pass

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        pass


class _ArchiveTool:
    """The lab of one live run: the producer is the real one on a fake clock, the tool delivers everything at once."""

    def __init__(self, logs, able, slowdown=1.0):
        self.logs, self.able, self.slowdown, self.created = str(logs), able, slowdown, False
        self.produced_path = os.path.join(self.logs, "produced.csv")

    def producer_capacity(self, seed, size):
        return self.able

    def create_tool(self):
        self.created = True
        return "container"

    def start_tool(self):
        return 1000.0

    def produce(self, argv, timeout):
        args = dict(zip(argv[1::2], argv[2::2]))
        self.args, clock, self.out = args, _Clock(), io.BytesIO()
        with open(self.produced_path, "w") as log:
            producer.live(self.out, log, seed=int(args["--seed"]), tag=args["--tag"], start=0,
                          rate=float(args["--rate"]) * self.slowdown, seconds=float(args["--seconds"]),
                          size=int(args["--size"]), clock=clock, sleep=clock.sleep)

    def listing(self):
        return []

    def running(self):
        return True

    def snapshot(self, out_dir):
        values = b"".join(line.split(b"|", 1)[1] for line in self.out.getvalue().splitlines(keepends=True))
        return checker.Snapshot({"a.gz": gzip.compress(values)}, {"a.gz": 1001.0}, [])

    def timeline(self):
        rows = commits.read_produced(self.produced_path)
        group = archive_run.TOOLS["vtop"]["group"]
        return commits.Timeline([commits.Commit(group, "bench", part, offset + 1, at) for _s, part, offset, at in rows],
                                group)


class _SpoolTool:
    def __init__(self, logs, able, slowdown=1.0):
        self.able, self.slowdown, self.created, self.asked = able, slowdown, False, []
        self.written = []

    def gen(self, path, body=None):
        self.asked.append(path)
        if path == "/probe":
            return {"per_second": self.able}
        if path == "/live":
            count = int(body["rate"] * body["seconds"] * self.slowdown)
            self.written = [(seq, 1000.0 + seq * body["seconds"] / count) for seq in range(count)]
        if path == "/written":
            return "".join(f"{seq},{at:.6f}\n" for seq, at in self.written)
        return {"next_seq": len(self.written), "live_running": False}

    def create_tool(self):
        self.created = True
        return "container"

    def start_tool(self):
        return 1000.0

    def listing(self, prefix):
        return []

    def running(self):
        return True

    def snapshot(self, prefix, out_dir):
        lines = "".join(generator.line(748, self.tag, seq) + "\n" for seq, _at in self.written)
        return checker.Snapshot({"a.gz": gzip.compress(lines.encode())}, {"a.gz": 1001.0}, [])


VARIANT = {"archive": {"record_size": 100}, "spool": {"source": "syslog-spool", "rotation": "rename"}}
TOOL = {"archive": _ArchiveTool, "spool": _SpoolTool}
METRICS = {"live": "performance", "live-check": "correctness"}


def _live_cell(kind, monkeypatch, tmp_path, *, able, cell="live", rate=100.0, slowdown=1.0):
    module = RUNNERS[kind]
    monkeypatch.setattr(module.cgroup, "Sampler", _Sampler)
    monkeypatch.setattr(module, "quiesce", lambda *args, **kwargs: [])
    driver = module.Runner(None, FIXTURES[kind].environment("r"), str(tmp_path), "")
    tool = TOOL[kind](tmp_path, able, slowdown)
    tool.tag = driver.tag
    item = plans.Planned("vtop", "strong", cell, 1, VARIANT[kind],
                         {"rate": rate, "warmup_seconds": 2, "measure_seconds": 10}, METRICS[cell])
    return tool, lambda: driver._cell(item, tool, str(tmp_path))


@pytest.mark.parametrize("cell", ["live", "live-check"])
@pytest.mark.parametrize("kind", ["archive", "spool"])
def test_a_live_cell_above_the_generators_reach_is_refused_before_its_tool_starts(kind, cell, monkeypatch, tmp_path):
    tool, run_cell = _live_cell(kind, monkeypatch, tmp_path, able=124.0, cell=cell)
    reason = "offered rate out of the generator's reach: 100.0 .* above 0.8 of the 124"
    with pytest.raises(runner.CellRefused, match=reason):
        run_cell()
    assert not tool.created


@pytest.mark.parametrize("cell", ["live", "live-check"])
@pytest.mark.parametrize("kind", ["archive", "spool"])
def test_a_live_cell_within_reach_runs_and_its_row_carries_the_measured_capacity(kind, cell, monkeypatch, tmp_path):
    tool, run_cell = _live_cell(kind, monkeypatch, tmp_path, able=1000.0, cell=cell)
    out = run_cell()
    assert tool.created and out["gaps"] == 0 and out["offered_rate"] == 100.0
    assert "generator capacity 1000" in out["note"] and "offered 0.10 of it" in out["note"]
    assert out["sustained"] in ("true", "false")
    # Latency is a performance figure: the correctness cell, which a hosted runner may run, reports none.
    assert bool(out.get("visible_p50_ms")) == (cell == "live")
    assert not (cell == "live-check" and out.get("committed_p50_ms"))


@pytest.mark.parametrize("kind", ["archive", "spool"])
def test_a_generator_that_fell_behind_beside_the_tool_makes_a_refused_row_not_a_result(kind, monkeypatch, tmp_path):
    _tool, run_cell = _live_cell(kind, monkeypatch, tmp_path, able=1000.0, slowdown=0.5)
    with pytest.raises(runner.CellRefused, match="did not offer the rate: it wrote (50|49)"):
        run_cell()


@pytest.mark.parametrize("kind", ["archive", "spool"])
def test_a_live_check_row_is_a_correctness_row_a_hosted_run_may_hold(kind, tmp_path):
    fixture = FIXTURES[kind]
    run_dir = fixture.write_run(str(tmp_path), plan_name="hosted-live", host_class="hosted")
    rows, _env = schema.load_run(run_dir, kinds.get(kind))
    assert {row["cell"] for row in rows} == {"smoke", "live-check"}
    bad = dict(next(row for row in rows if row["cell"] == "live-check"), sustained="perhaps")
    assert any("sustained" in problem for problem in kinds.get(kind).check_row(bad))


# ------------------------------------------------------------- assert_live


def _hosted_live(tmp_path, kind, change=lambda row, expect: None, plan_change=lambda env: None):
    """A hosted-live run whose rows are what their variants expect, then `change`d, and whose recorded plan is
    `plan_change`d; returns (exit code, output)."""
    fixture, spec = FIXTURES[kind], kinds.get(kind)
    run_dir = fixture.write_run(str(tmp_path), plan_name="hosted-live", host_class="hosted")
    path = os.path.join(run_dir, f"{kind}.csv")
    rows = schema.read_rows(path, spec)
    expected = {item.key(spec.variant_columns): item.params["expect"]
                for item in plans.schedule(_plan(kind, "hosted-live"), spec) if item.cell == "live-check"}
    os.remove(path)
    for row in rows:
        expect = expected.get(schema.row_key(row, spec))
        if expect == "ok":
            row["note"] = capacity.note(1000.0, 20000.0, "records")
        elif expect == "refused":
            row.update({"status": "refused", "note": capacity.refusal(2e5, 20000.0, "records"), "gaps": ""})
        if expect and change(row, expect) == "drop":
            continue
        schema.append_row(path, spec, row)
    env = schema.read_environment(run_dir)
    plan_change(env)
    environment.save(run_dir, env)
    out = io.StringIO()
    return assert_live.check(run_dir, out), out.getvalue()


@pytest.mark.parametrize("kind", ["archive", "spool"])
def test_assert_live_passes_a_run_whose_low_rate_ran_and_whose_impossible_rate_was_refused(kind, tmp_path):
    code, out = _hosted_live(tmp_path, kind)
    assert code == 0, out
    assert "refused, as expected" in out and "ok, as expected: 0 duplicates; generator capacity" in out


def _set(expect_is, **columns):
    return lambda row, expect: row.update(columns) if expect == expect_is else None


@pytest.mark.parametrize("name, change", [
    ("the impossible rate ran", _set("refused", status="ok", note="generator capacity 9 records/s", gaps="0")),
    ("the impossible rate was refused for another reason", _set("refused", note="vtop exited 1 at start")),
    ("the generator fell short of the impossible rate instead of refusing it",
     _set("refused", note=capacity.short(2e5, 2e4, "records"))),
    ("the low rate was refused", _set("ok", status="refused", note=capacity.refusal(1000, 10, "records"))),
    ("the tool failed at the low rate", _set("ok", status="failed", note="exited")),
    ("the low rate lost records", _set("ok", gaps="3")),
    ("the low rate's gaps were never counted", _set("ok", gaps="")),
    ("the capacity was never measured", _set("ok", note="")),
    ("a row is missing", lambda row, expect: "drop" if expect == "refused" else None),
])
@pytest.mark.parametrize("kind", ["archive", "spool"])
def test_assert_live_fails_when(kind, name, change, tmp_path):
    code, out = _hosted_live(tmp_path, kind, change)
    assert code == 1 and "FAIL" in out, name


@pytest.mark.parametrize("expect", [None, "", "either"])
def test_assert_live_fails_a_variant_that_does_not_say_what_it_expects(expect, tmp_path):
    def forget(env):
        for cell in _cells(env["plan"], "live-check"):
            for variant in cell["variants"]:
                if variant["expect"] == "ok":
                    variant.update(expect=expect) if expect is not None else variant.pop("expect")

    code, out = _hosted_live(tmp_path, "spool", plan_change=forget)
    assert code == 1 and "its variant's `expect` is" in out


def test_assert_live_fails_a_run_that_showed_only_one_side_and_says_when_it_cannot_judge(tmp_path):
    run_dir = archive_fixture.write_run(str(tmp_path))  # `full`: no live-check at all
    out = io.StringIO()
    assert assert_live.check(run_dir, out) == 1 and "no live-check row was shown to be ok or refused" in out.getvalue()
    assert assert_live.main([str(tmp_path / "nothing")]) == 2


# ------------------------------------------------------------- the January plans

JANUARY = {
    ("archive", "jan-kafka-correct"): 44, ("archive", "jan-store-outage"): 8, ("archive", "jan-recreated-topic"): 21,
    ("archive", "jan-live-age"): 12,
    ("spool", "jan-drain-spool"): 32, ("spool", "jan-drain-spool-vtop"): 4, ("spool", "jan-spool-correct"): 22,
    ("spool", "jan-files-correct-vtop"): 22, ("spool", "jan-files-correct-others"): 66, ("spool", "jan-live"): 24,
}


def test_the_january_plans_are_these():
    found = {(kind, name) for kind in RUNNERS for name in plans.load_plans(_path(kind, "plans.json"))["plans"]
             if name.startswith("jan-")}
    assert found == set(JANUARY)


@pytest.mark.parametrize("kind, name", sorted(JANUARY))
def test_a_january_plan_is_dedicated_states_its_rows_and_hours_and_a_dry_run_prints_them(kind, name, capsys):
    plan = _plan(kind, name)
    assert plan["host_class"] == "dedicated" and plan["expected_rows"] == JANUARY[kind, name]
    assert RUNNERS[kind].main(["--plan", name, "--dry-run"]) == 0
    out = capsys.readouterr().out
    assert f"{JANUARY[kind, name]} rows expected, projected {plan['projected_hours']:.1f} hours" in out
    for item in plans.schedule(plan, kinds.get(kind)):
        assert os.path.isfile(RUNNERS[kind].require_config(item.system, item.profile))
    with open(_path(kind, "README.md"), encoding="utf-8") as handle:
        row = next(line for line in handle if line.startswith(f"| `{name}` |"))
    assert str(plan["expected_rows"]) in row and f"{plan['projected_hours']:g} hours" in row


@pytest.mark.parametrize("kind, name", sorted(JANUARY))
def test_a_january_plan_whose_rows_or_hours_change_alone_is_refused(kind, name):
    spec = kinds.get(kind)

    def refused(change, match):
        plan = copy.deepcopy(_plan(kind, name))
        change(plan)
        with pytest.raises(plans.PlanRefused, match=match):
            plans.check_plan(plan, spec)

    plans.check_plan(_plan(kind, name), spec)
    refused(lambda plan: plan["cells"][-1].update(repetitions=9), "expected_rows says")
    refused(lambda plan: plan["cells"].pop(), "expected_rows says")
    refused(lambda plan: plan["systems"].pop(), "expected_rows says|no systems")
    refused(lambda plan: plan["cells"][-1].update(minutes_per_run=60), "projected_hours says")
    refused(lambda plan: plan.update(cooldown_seconds=0), "projected_hours says")
    for drift in (-1.0, -0.1, 0.1, 1.0):
        refused(lambda plan, by=drift: plan.update(projected_hours=round(plan["projected_hours"] + by, 1)),
                "projected_hours says")


WHO = {
    ("archive", "jan-kafka-correct"): "connect-lenses/exactly-once vector/acks vector/disk-buffer vtop/strong "
                                      "vtop/verify-readback",
    ("archive", "jan-store-outage"): "vector/acks-small vtop/strong-small",
    ("archive", "jan-recreated-topic"): "connect-lenses/exactly-once-small vector/acks-small vtop/strong-small",
    ("archive", "jan-live-age"): "vector/acks vtop/age5 vtop/strong",
    ("spool", "jan-drain-spool"): "fluent-bit/durable vector/acks vector/disk-buffer vtop/strong",
    ("spool", "jan-drain-spool-vtop"): "vtop/strong",
    ("spool", "jan-spool-correct"): "vtop/strong",
    ("spool", "jan-files-correct-vtop"): "vtop/strong",
    ("spool", "jan-files-correct-others"): "fluent-bit/durable vector/acks vector/disk-buffer",
    ("spool", "jan-live"): "fluent-bit/durable vector/acks vtop/strong",
}


@pytest.mark.parametrize("kind, name", sorted(WHO))
def test_a_january_plan_runs_these_tools_and_smokes_each_of_them(kind, name):
    # A tool swapped for another can leave the count as it was.
    items = plans.schedule(_plan(kind, name), kinds.get(kind))
    timed = {f"{item.system}/{item.profile}" for item in items if item.cell != "smoke"}
    assert " ".join(sorted(timed)) == WHO[kind, name]
    assert timed == {f"{item.system}/{item.profile}" for item in items if item.cell == "smoke"}


def test_a_plan_narrowed_by_tools_no_longer_states_the_whole_plans_rows():
    plan = _plan("spool", "jan-live")
    plans.narrow(plan, ["vtop"])
    assert plan["systems"] == ["vtop"] and "expected_rows" not in plan and "projected_hours" not in plan
    plans.check_plan(plan, kinds.get("spool"))
    whole = _plan("spool", "jan-live")
    plans.narrow(whole, ["vector", "vtop", "fluent-bit"])
    assert whole == _plan("spool", "jan-live")


# A published run recorded this plan with a range that K3 does not read, and `reproduce` compares the two.
RECORDED_SO = {("spool", "hosted-crash", "crash-K3"): ["n_range"]}


@pytest.mark.parametrize("kind", ["archive", "spool"])
def test_a_plan_gives_a_cell_no_range_that_its_kind_of_kill_does_not_read(kind):
    """`hosted-spool` gave K3 an `n_range`. It read like a setting, and the seconds were left at their default."""
    found = {(kind, name, cell["cell"]): unread
             for name, plan in plans.load_plans(_path(kind, "plans.json"))["plans"].items() for cell in plan["cells"]
             if (unread := kills.unread(cell["cell"], cell.get("params", {})))}
    assert found == {key: names for key, names in RECORDED_SO.items() if key[0] == kind}


@pytest.mark.parametrize("cell, params, unread", [
    ("crash-K1", {"n_range": [1, 3], "kill_seed": 1}, []), ("crash-K2", {"seconds_range": [1, 2]}, ["seconds_range"]),
    ("crash-K3", {"n_range": [1, 3], "seconds_range": [1, 2]}, ["n_range"]),
    ("crash-K4-rotation", {"seconds_range": [1, 2]}, []), ("crash-K4-rotation", {"n_range": [1, 3]}, ["n_range"]),
    ("drain", {"n_range": [1, 3], "seconds_range": [1, 2]}, ["n_range", "seconds_range"])])
def test_a_range_that_a_kill_does_not_read_is_named(cell, params, unread):
    assert kills.unread(cell, params) == unread


def _shape(cell, *without):
    return {key: value for key, value in cell.items() if key not in ("minutes_per_run", *without)}


def test_the_january_cells_are_the_full_plans_at_the_full_plans_sizes():
    full, spool = _plan("spool", "full"), _plan("spool", "full-spool")
    correct = ("crash-K1", "crash-K2", "crash-K3", "crash-K4-rotation", "down-while-rotating")
    assert _plan("spool", "jan-spool-correct")["cells"] == spool["cells"]
    for name in ("jan-files-correct-vtop", "jan-files-correct-others"):
        assert _cells(_plan("spool", name), *correct) == _cells(full, *correct)
    drain, = _cells(_plan("spool", "jan-drain-spool"), "drain")
    assert _shape(drain) == _shape(_cells(full, "drain")[0])
    for name in ("jan-drain-spool", "dec-drain"):  # the drain that VTOP did not finish in December, as it was
        spools = [{**_shape(cell), "variants": [one for one in cell["variants"] if one["source"] == "syslog-spool"]}
                  for cell in _plan("spool", name)["cells"]]
        alone = copy.deepcopy([_shape(cell) for cell in _plan("spool", "jan-drain-spool-vtop")["cells"]])
        # Only the time after which a drain that hangs is given up is shorter: the stage has 36 minutes for three.
        assert [cell["params"].pop("timeout_minutes", None) for cell in alone] == [None, 12]
        spools = copy.deepcopy(spools)
        assert [cell["params"].pop("timeout_minutes", None) for cell in spools] == [None, 90]
        assert alone == spools, name
    archive = _plan("archive", "full")
    crashes = ("crash-K1", "crash-K2", "crash-K3")
    assert _cells(_plan("archive", "jan-kafka-correct"), *crashes) == _cells(archive, *crashes)
    fault, = _cells(_plan("archive", "jan-kafka-correct"), "verify-fault")
    again, = _cells(_plan("archive", "verify-readback"), "verify-fault")
    assert _shape(fault, "profiles") == _shape(again)


def test_the_live_cell_runs_the_same_tools_on_files_and_on_a_syslog_spool():
    for name in ("full", "jan-live"):
        plan = _plan("spool", name)
        held = {}
        for item in plans.schedule(plan, kinds.get("spool")):
            if item.cell == "live":
                held.setdefault(item.variant["source"], set()).add((item.system, item.profile, item.repetition))
        assert set(held) == {"file", "syslog-spool"} and held["file"] == held["syslog-spool"], name
        assert {system for system, _p, _r in held["file"]} == {"fluent-bit", "vtop", "vector"}
    live, whole = _cells(_plan("spool", "jan-live"), "live")[0], _cells(_plan("spool", "full"), "live")[0]
    for key in ("warmup_seconds", "measure_seconds", "rotate_bytes", "seed"):
        assert live["params"][key] == whole["params"][key]


def test_the_january_live_rates_are_half_the_slowest_december_drain_of_the_same_source():
    with open(_path("spool", "results", "spool-v0127-drain", "spool.csv"), newline="") as handle:
        rows = [row for row in csv.DictReader(handle) if row["cell"] == "drain" and row["status"] == "ok"]
    for variant in _cells(_plan("spool", "jan-live"), "live")[0]["variants"]:
        by_system = {}
        for row in rows:
            if row["source"] == variant["source"]:
                by_system.setdefault(row["system"], []).append(float(row["lines_per_sec"]))
        assert variant["rate"] == round(min(map(statistics.median, by_system.values())) * 0.5, 1)


def test_no_plan_derives_a_live_rate_from_a_drain_it_does_not_run():
    # `full-spool` did: its live rows could only ever be refused.
    for kind in RUNNERS:
        for name in plans.load_plans(_path(kind, "plans.json"))["plans"]:
            plan = _plan(kind, name)
            spec = kinds.get(kind)
            drained = {tuple(variant[column] for column in spec.variant_columns)
                       for cell in _cells(plan, "drain") for variant in cell["variants"]}
            for item in plans.schedule(plan, spec):
                if item.cell in ("live", "live-check") and "rate" not in item.params:
                    assert tuple(item.variant.values()) in drained, (kind, name, item.variant)


# ------------------------------------------------------- the December plans


@pytest.mark.parametrize("kind, run_id", [("archive", "archive-v0127-drain"), ("archive", "archive-v0127-live"),
                                          ("spool", "spool-v0127-drain")])
def test_a_december_plan_is_the_one_its_published_run_recorded(kind, run_id):
    recorded = schema.read_environment(_path(kind, "results", run_id))["plan"]
    assert recorded["name"].startswith("dec-")
    committed = _plan(kind, recorded["name"])
    assert committed.pop("_comment").startswith("December 2026, as it was run: results/" + run_id)
    assert committed == recorded


@pytest.mark.parametrize("kind", sorted(RUNNERS))
def test_every_committed_run_of_a_dedicated_host_names_a_committed_plan(kind):
    results = _path(kind, "results")
    committed = plans.load_plans(_path(kind, "plans.json"))["plans"]
    for run_id in sorted(os.listdir(results)):
        if os.path.isfile(os.path.join(results, run_id, "environment.json")):
            name = schema.read_environment(os.path.join(results, run_id))["plan"]["name"]
            assert name in committed, f"{run_id} ran the plan {name}, which no plans.json holds"


# ------------------------------------------------------- what a run records


def test_a_run_records_the_command_that_repeats_it(monkeypatch):
    for name in environment.COMMAND_VARIABLES:
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("VTOP_ENGINE_REF", "v0.12.7")
    script = "benchmarks/spool_compare/run.py"
    assert environment.command_line(script, ["--plan", "jan live", "--run-id", "r1"]) == (
        f"VTOP_ENGINE_REF=v0.12.7 python3 {script} --plan 'jan live' --run-id r1")
    monkeypatch.setattr("sys.argv", ["run.py", "--smoke"])
    assert environment.command_line(script, None).endswith(f"python3 {script} --smoke")


def test_a_recorded_command_names_no_directory_outside_the_repository(monkeypatch):
    for name in environment.COMMAND_VARIABLES:
        monkeypatch.delenv(name, raising=False)
    home = os.path.expanduser("~")
    inside = os.path.join(environment.REPO, "benchmarks", "spool_compare", "results")
    got = environment.command_line("run.py", ["--results", f"{home}/my runs", "--plans", "../../private/mine.json",
                                              f"--check={home}/x/r1", "--results", inside, "--plan", "full"])
    assert got == ("python3 run.py --results '<outside the repository>/my runs' --plans "
                   "'<outside the repository>/mine.json' '--check=<outside the repository>/r1' --results "
                   "benchmarks/spool_compare/results --plan full")
    assert home not in got


def test_a_recorded_command_repeats_from_the_root_wherever_the_run_was_started(monkeypatch, tmp_path):
    """The script is recorded relative to the repository root, so a relative path must be too: from benchmarks/,
    `--plans spool_compare/plans.json` names no file at the root."""
    for name in environment.COMMAND_VARIABLES:
        monkeypatch.delenv(name, raising=False)

    def recorded(directory, *arguments):
        monkeypatch.chdir(directory)
        return environment.command_line("run.py", list(arguments)).removeprefix("python3 run.py ")

    benchmarks = os.path.join(environment.REPO, "benchmarks")
    kind = os.path.join(benchmarks, "spool_compare")
    assert recorded(benchmarks, "--plans", "spool_compare/plans.json", "--results=spool_compare/results") == (
        "--plans benchmarks/spool_compare/plans.json --results=benchmarks/spool_compare/results")
    # A bare name is a path only after an option that takes one: a plan or a run may have the name of a file.
    assert recorded(kind, "--plans", "plans.json", "--plan", "results", "--run-id", "plans.json", "--smoke") == (
        "--plans benchmarks/spool_compare/plans.json --plan results --run-id plans.json --smoke")
    # From the root, a path stays as it was given.
    assert recorded(environment.REPO, "--results", "benchmarks/spool_compare/results") == (
        "--results benchmarks/spool_compare/results")
    # A relative path that is outside the repository keeps its last part only, as an absolute one does.
    assert recorded(tmp_path, "--results", "out") == "--results '<outside the repository>/out'"


@pytest.mark.parametrize("kind", sorted(RUNNERS))
def test_both_runners_take_a_plans_file_and_record_each_command_of_a_run(kind, monkeypatch, tmp_path):
    module = RUNNERS[kind]
    monkeypatch.delenv("VTOP_ENGINE_REF", raising=False)
    monkeypatch.setattr(module.environment, "host_facts", lambda probe_disk=True: {"host_disk": "x"})
    monkeypatch.setattr(module.environment, "engine_ref_refusal", lambda: None)
    monkeypatch.setattr(module.environment, "engine_commit", lambda: "0" * 40)
    monkeypatch.setattr(module.environment, "harness_commit", lambda: "1" * 40)
    monkeypatch.setattr(module.environment, "config_drift", lambda paths: [])
    monkeypatch.setattr(module.environment.hostmeta, "collect", lambda: {})
    for name, value in (("engine_tree", lambda: "tree"), ("image_id", lambda image: "sha256:1"),
                        ("ensure_vtop_image", lambda rebuild: "vtop-compare:tree"),
                        ("ensure_minio_image", lambda: None), ("ensure_image", lambda image: None)):
        monkeypatch.setattr(module.lab, name, value)
    if kind == "archive":
        monkeypatch.setattr(module, "ensure_tool_images", lambda *args: None)
    monkeypatch.setattr(module, "check", lambda run_dir: 0)
    # Each part is stopped by its budget: the record must hold the command by then.
    monkeypatch.setattr(module.runner, "run_plan", lambda *a, **k: runner.Outcome(0, 0, 1, True))
    shipped = plans.load_plans(_path(kind, "plans.json"))
    mine = tmp_path / "mine.json"
    mine.write_text(json.dumps({"kind": kind, "plan_version": 1, "plans": {"mini": shipped["plans"]["full"]}}))
    common = ["--results", str(tmp_path / "results"), "--max-hours", "1000"]
    first = ["--plans", str(mine), "--plan", "mini", "--tools", "vtop", "--run-id", "r1", *common]
    assert module.main(first) == 0
    assert module.main(["--resume", "r1", *common]) == 0
    env = schema.read_environment(str(tmp_path / "results" / "r1"))
    assert env["plan"]["name"] == "mini"
    script = f"benchmarks/{kind}_compare/run.py"
    assert env["commands"] == [environment.command_line(script, first),
                               environment.command_line(script, ["--resume", "r1", *common])]
