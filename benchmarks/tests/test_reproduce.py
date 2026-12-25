"""reproduce.py: the command behind every published chart, what it refuses, and the redraw check (#737)."""
import copy
import json
import os
import shutil
import subprocess
import sys

import pytest

HERE = os.path.dirname(os.path.abspath(__file__))
BENCH = os.path.dirname(HERE)
if BENCH not in sys.path:
    sys.path.insert(0, BENCH)

import reproduce  # noqa: E402
from reproduce import NotRepeatable, Refused  # noqa: E402

CRASH = "benchmarks/spool_compare/results/spool-v0127-crash"
KILLS = "benchmarks/archive_compare/results/archive-store-kills-v0111"
LINK = "benchmarks/link_compare/results/link-hosted-v0111"
KAFKA = "benchmarks/kafka_compare/results/"
THROUGHPUT, FAILOVER = KAFKA + "20261109T232328Z", KAFKA + "failover-v0111-c6i4x"
GROUP_COMMIT, CRASH_V0111 = KAFKA + "crash-ab-v0120rc3-30-r200", KAFKA + "crash-v0111-c6i4x-30-r200"


def run_of(path, commands=None, **changes):
    """A committed run, with other `commands`, and with "a.b.c" keys of its record changed."""
    run = reproduce.read_run(path)
    env = copy.deepcopy(run.env)
    if commands is not None:
        env["commands"] = commands
    for key, value in changes.items():
        *parents, last = key.split("__")
        target = env
        for name in parents:
            target = target[name]
        target[last] = value
    return run._replace(env=env)


def words(run):
    return " ".join(reproduce.command_of(run).words)


# ------------------------------------------------------------------ a run that recorded no command


@pytest.mark.parametrize("path, command", [
    (CRASH, "python3 benchmarks/spool_compare/run.py --plan hosted-crash --host-class dedicated"),
    (KILLS, "python3 benchmarks/archive_compare/run.py --plan hosted-store-kills --host-class dedicated"),
    (LINK, "python3 benchmarks/link_compare/run.py --plan hosted"),
    (THROUGHPUT, "python3 benchmarks/kafka_compare/run.py --no-e2e --no-resources"),
    (GROUP_COMMIT, "python3 benchmarks/kafka_compare/crash.py --configs "
                   "vtop-group-commit-off,vtop-group-commit-on --rate 200"),
])
def test_a_command_is_rebuilt_from_the_recorded_plan_or_matrix_and_said_to_be(path, command):
    found = reproduce.command_of(run_of(path))
    assert (" ".join(found.words), found.recorded) == (command, False)


@pytest.mark.parametrize("path, reason", [
    (FAILOVER, "a fixed number of attempts per case"),
    (CRASH_V0111, "group commit off; VTOP now ships with it on"),
    (reproduce.EGRESS_DATA, "in words and holds no command"),
    (reproduce.POLICED_DATA, "in words and holds no command"),
])
def test_a_run_whose_command_cannot_be_known_is_refused_with_the_reason(path, reason):
    with pytest.raises(NotRepeatable, match=reason):
        reproduce.command_of(run_of(path))


@pytest.mark.parametrize("path, changes, reason", [
    (CRASH, {"plan__name": "a-plan-of-that-day"}, "is not in benchmarks/spool_compare/plans.json"),
    (CRASH, {"comparable__tool_limits": "4 CPUs, 2g, no swap"}, "another limit on each tool"),
    (KILLS, {"comparable__source_limits": "8 CPUs, 3g, no swap"}, "another limit on the source"),
    (THROUGHPUT, {"matrix__warmup_fraction": 0.5}, "another matrix"),
    (THROUGHPUT, {"matrix__partitions": [1, 6]}, "several partition or producer counts"),
    (GROUP_COMMIT, {"matrix__crash_modes": ["fire"]}, "the runner refuses the command"),
    (GROUP_COMMIT, {"comparable__node_limits__cpus": "8", "matrix__rate": 0}, "the runner refuses the command"),
])
def test_a_record_that_the_command_would_not_repeat_is_refused(path, changes, reason):
    with pytest.raises(NotRepeatable, match=reason):
        reproduce.command_of(run_of(path, **changes))


def test_a_plan_that_was_changed_since_the_run_is_refused(monkeypatch):
    load = reproduce.plans.load_plans

    def edited(path):
        plans = load(path)
        plans["plans"]["hosted-crash"]["cells"][1]["repetitions"] += 1
        return plans

    monkeypatch.setattr(reproduce.plans, "load_plans", edited)
    with pytest.raises(NotRepeatable, match="another plan"):
        reproduce.command_of(run_of(CRASH))
    assert reproduce.command_of(run_of("benchmarks/spool_compare/results/spool-v0127-rotation"))


# ------------------------------------------------------------------ a run that recorded its command


RECORDED = ("VTOP_ENGINE_REF=v0.12.7 VTOP_SOURCE_CPUS=2 python3 benchmarks/spool_compare/run.py --plan hosted-crash "
            "--host-class=dedicated --run-id spool-v0127-crash --budget-minutes 235 --max-hours 20")


def test_the_recorded_command_is_used_without_what_only_that_run_had():
    found = reproduce.command_of(run_of(CRASH, [RECORDED, RECORDED.replace("--run-id", "--resume")]))
    assert found.recorded
    assert " ".join(found.words) == ("VTOP_SOURCE_CPUS=2 python3 benchmarks/spool_compare/run.py --plan hosted-crash "
                                     "--host-class dedicated --max-hours 20")


def test_a_resume_is_not_taken_for_the_command_that_started_the_run():
    found = reproduce.command_of(run_of(CRASH, ["python3 benchmarks/spool_compare/run.py --resume spool-v0127-crash"]))
    assert not found.recorded and "--plan hosted-crash" in " ".join(found.words)


@pytest.mark.parametrize("command, reason", [
    (RECORDED.replace("hosted-crash", "hosted-rotation"), "another plan"),
    (RECORDED.replace("dedicated", "laptop"), "another plan"),
    (RECORDED + " --tools vtop", "another plan"),
    (RECORDED + " --tool-cpus 8", "another limit on each tool"),
    (RECORDED + " --quick", "has --quick"),
    (RECORDED.replace("VTOP_SOURCE_CPUS", "PATH"), "sets PATH"),
    (RECORDED.replace("python3 benchmarks/spool_compare/run.py", "sh -c id"), "does not start"),
    (RECORDED.replace("--max-hours 20", "--max-hours"), "ends after --max-hours"),
])
def test_a_recorded_command_that_does_not_match_its_run_is_refused(command, reason):
    with pytest.raises(NotRepeatable, match=reason):
        reproduce.command_of(run_of(CRASH, [command]))


def test_a_recorded_plans_file_from_outside_the_repository_is_refused(tmp_path):
    (tmp_path / "plans.json").write_text('{"kind": "archive", "plans": {}}')
    command = f"python3 benchmarks/archive_compare/run.py --plan x --plans {tmp_path}/plans.json"
    with pytest.raises(NotRepeatable, match="not in the repository"):
        reproduce.command_of(run_of(KILLS, [command]))


def failover_run(command=None, **matrix):
    """The committed failover run, as failover.py records one now."""
    from kafka_compare import failover

    recorded = {**reproduce.read_run(FAILOVER).env["matrix"], "idempotence_off": [], "min_ok_per_cell": 10,
                "max_attempts_per_cell": 20, "warmup_s": failover.WARMUP_S, **matrix}
    return run_of(FAILOVER, [command] if command else [], matrix=recorded)


def test_a_failover_run_made_today_can_be_repeated_and_a_wrong_command_for_it_cannot():
    faults = "--faults kill9_leader,stop_leader,partition_leader"
    script = "python3 benchmarks/kafka_compare/failover.py"
    assert words(failover_run()) == f"{script} {faults}"
    assert words(failover_run(f"{script} {faults} --min-ok 10 --run-id x")) == f"{script} {faults} --min-ok 10"
    for command in (f"{script} --faults stop_leader", f"{script} {faults} --max-attempts 60",
                    f"{script} {faults} --profile matched-timeouts"):
        with pytest.raises(NotRepeatable, match="another matrix"):
            reproduce.command_of(failover_run(command))
    with pytest.raises(NotRepeatable, match="another timetable"):
        reproduce.command_of(failover_run(post_s=61))


@pytest.mark.parametrize("changes, message", [("--reps 5", "another matrix"), ("--sizes 0", "refuses the command")])
def test_a_kafka_command_goes_through_its_runners_own_checks(changes, message):
    with pytest.raises(NotRepeatable, match=message):
        reproduce.command_of(run_of(THROUGHPUT, [f"python3 benchmarks/kafka_compare/run.py --no-e2e {changes}"]))


def test_the_runners_record_the_command_that_started_them_and_every_resume():
    """Text, since recording it for real takes Docker: each runner writes `commands`, and a resume adds to them."""
    for name, first, more in (
            ("link_compare/run.py", '"commands": [command]', 'env.setdefault("commands", []).append(command)'),
            ("kafka_compare/run.py", '"commands": [cenv.command_line(', 'before.get("commands", []) + env["commands"]'),
            ("kafka_compare/crash.py", "phase1.capture_environment(", 'before.get("commands", []) + env["commands"]')):
        with open(os.path.join(BENCH, name), encoding="utf-8") as handle:
            text = handle.read()
        assert first in text and more in text, name


def test_a_command_line_holds_the_arguments_and_the_variables_that_change_a_run(monkeypatch):
    for name in reproduce.environment.COMMAND_VARIABLES:
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("VTOP_ENGINE_REF", "v1.2.3")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "not this one")
    line = reproduce.environment.command_line("benchmarks/x/run.py", ["--host-disk", "EBS gp3", "--plan", "p"])
    assert line == "VTOP_ENGINE_REF=v1.2.3 python3 benchmarks/x/run.py --host-disk 'EBS gp3' --plan p"


# ------------------------------------------------------------------ the charts and the page


@pytest.fixture(scope="module")
def known():
    return reproduce.charts()


def test_every_published_chart_has_an_entry_and_every_entry_a_chart(known):
    assert reproduce.unmapped(known) == []
    for chart in known:
        found = [ending for ending in (".svg", "-light.svg")
                 if os.path.isfile(f"{reproduce.REPO}/{chart.name}{ending}")]
        assert found, f"{chart.name} is listed and not published"


def test_a_new_chart_that_nothing_accounts_for_is_named(known):
    assert reproduce.unmapped(known[1:]) == [known[0].name]


def test_a_summary_chart_names_every_run_it_is_drawn_from(known):
    chart = reproduce.find("summary-d-spool-crash", known)
    assert [os.path.basename(path) for path in chart.runs] == ["spool-v0127-crash", "spool-v0127-rotation"]


def test_a_name_that_two_charts_share_has_to_be_a_path(known):
    with pytest.raises(Refused, match="2 charts are called 'spool-crash'"):
        reproduce.find("spool-crash", known)
    assert reproduce.find("docs/benchmarks/spool/img/crash/spool-crash.png", known).runs == (CRASH,)
    with pytest.raises(Refused, match="no published chart"):
        reproduce.find("spool-crush", known)


def test_the_page_is_what_the_script_writes_and_holds_every_chart_once_by_outcome(known):
    text = reproduce.page(known)
    with open(os.path.join(reproduce.REPO, reproduce.PAGE), encoding="utf-8") as handle:
        assert handle.read() == text, "run python3 benchmarks/reproduce.py --write"
    good, bad = text.split("## Not repeatable today")
    for chart in known:
        name = f"`{reproduce.label(chart, known)}`"
        assert (name in good) != (name in bad), name
    assert "`card-hero`" in bad                  # one of the four results behind it has a command, three have none
    assert "in words and holds no command" in bad


def test_a_chart_that_cannot_be_repeated_prints_its_reason_and_fails(capsys):
    assert reproduce.main(["policed-uplink"]) == 2
    assert "not repeatable today" in capsys.readouterr().out
    assert reproduce.main(["policed-uplink", "--run"]) == 2
    assert "not repeatable today" in capsys.readouterr().err


# ------------------------------------------------------------------ --run


@pytest.fixture
def started(monkeypatch):
    """The processes that --run would start, none of them started; the status of each comes from `statuses`."""
    calls, statuses = [], []

    def run(argv, **kwargs):
        calls.append((argv[1:], kwargs.get("env", {})))
        return subprocess.CompletedProcess(argv, statuses.pop(0) if statuses else 0)

    monkeypatch.setattr(reproduce.kr, "check_stack", lambda pins: None)
    monkeypatch.setattr(reproduce.kr, "check_font", lambda: None)
    monkeypatch.setattr(reproduce.subprocess, "run", run)
    monkeypatch.setattr(reproduce.os, "makedirs", lambda *args, **kwargs: None)
    return calls, statuses


def test_run_measures_under_a_new_run_id_and_draws_that_run(started, known):
    calls, _ = started
    reproduce.repeat(reproduce.find("summary-d-spool-crash", known), ["--host-disk", "EBS gp3"])
    measured, drawn = calls[0][0], calls[1][0]
    assert len(calls) == 4                                                # two runs behind the chart, each then drawn
    assert measured[:-1] == ["benchmarks/spool_compare/run.py", "--plan", "hosted-crash", "--host-class", "dedicated",
                             "--host-disk", "EBS gp3", "--run-id"]
    assert measured[-1].startswith("repeat-spool-v0127-crash-") and len(measured[-1]) <= 64
    made = os.path.join(BENCH, "spool_compare/results", measured[-1])
    assert drawn[:2] == [os.path.join(BENCH, "spool_compare/report.py"), made]
    assert all(value.startswith(made + "/logs/drawn/") for value in (drawn[3], drawn[5]))


def test_a_run_that_fails_is_not_drawn(started, known):
    calls, statuses = started
    statuses.append(3)
    with pytest.raises(Refused, match="status 3"):
        reproduce.repeat(reproduce.find("link-committed", known))
    assert len(calls) == 1


@pytest.mark.parametrize("text", ["--reps 1", "--plan smoke", "smoke", "--host-disk x --tools vtop"])
def test_host_arguments_cannot_change_what_is_measured(text):
    with pytest.raises(Refused, match="takes only"):
        reproduce.host_arguments(text)
    assert reproduce.host_arguments("--setup-flakey 20000 --host-disk 'EBS gp3'")[-1] == "EBS gp3"


# ------------------------------------------------------------------ --check


@pytest.fixture
def tree(tmp_path):
    """Published files and a generator that draws them again from data."""
    (tmp_path / "docs/img").mkdir(parents=True)
    (tmp_path / "docs/img/chart.svg").write_text("bar of 5\n")
    (tmp_path / "data").write_text("5")
    (tmp_path / "draw.py").write_text("open('docs/img/chart.svg', 'w').write(f\"bar of {open('data').read()}\\n\")\n")
    return tmp_path


def redraw(tree):
    before = {str(path): path.read_bytes() for path in (tree / "docs").rglob("*") if path.is_file()}
    problems = reproduce.redraw(str(tree), ["draw.py"], ["docs"])
    after = {str(path): path.read_bytes() for path in (tree / "docs").rglob("*") if path.is_file()}
    assert after == before, "the check changed the published files"
    return problems


def test_a_chart_that_its_data_draws_passes(tree):
    assert redraw(tree) == []


def test_a_chart_edited_by_hand_and_data_changed_under_a_chart_are_caught(tree):
    (tree / "docs/img/chart.svg").write_text("bar of 9\n")
    assert redraw(tree) == ["docs/img/chart.svg: is not what the committed data draws"]
    (tree / "docs/img/chart.svg").write_text("bar of 5\n")
    (tree / "data").write_text("6")
    assert redraw(tree) == ["docs/img/chart.svg: is not what the committed data draws"]


def test_a_chart_that_was_never_committed_is_caught(tree):
    with open(tree / "draw.py", "a") as handle:
        handle.write("open('docs/img/new.svg', 'w').write('x')\n")
    assert redraw(tree) == ["docs/img/new.svg: is not committed, and a generator writes it"]


def test_a_generator_that_refuses_is_a_failure_and_not_a_pass(tree):
    with open(tree / "draw.py", "a") as handle:
        handle.write("raise SystemExit('refused: the data is not committed')\n")
    assert redraw(tree) == ["draw.py ended with status 1: refused: the data is not committed"]
    with pytest.raises(Refused, match="no published chart"):
        reproduce.redraw(str(tree), [], ["nothing-here"])


def test_the_tcp_sweeps_charts_are_redrawn_and_a_changed_number_is_caught(tmp_path):
    for path in (reproduce.EGRESS_DATA, reproduce.EGRESS_IMAGES):
        shutil.copytree(os.path.join(reproduce.REPO, path), tmp_path / path)
    shutil.copy(os.path.join(BENCH, "egress_baseline.py"), tmp_path / "benchmarks")
    assert reproduce.redraw_egress(str(tmp_path)) == []
    chart = tmp_path / reproduce.EGRESS_IMAGES / "fraction_of_link.svg"
    chart.write_text(chart.read_text().replace("</svg>", "<!-- 1 --></svg>"))
    assert [line.split(":")[0].split("/")[-1] for line in reproduce.redraw_egress(str(tmp_path))] == [
        "fraction_of_link.svg"]


def test_check_fails_on_a_difference_an_unknown_chart_or_a_stale_page(monkeypatch, capsys, tmp_path):
    monkeypatch.setattr(reproduce, "redraw", lambda: [])
    monkeypatch.setattr(reproduce, "redraw_egress", lambda: [])
    assert reproduce.main(["--check"]) == 0, capsys.readouterr().out
    monkeypatch.setattr(reproduce, "redraw", lambda: ["a.svg: is not what the committed data draws"])
    monkeypatch.setattr(reproduce, "unmapped", lambda known: ["docs/new"])
    monkeypatch.setattr(reproduce, "page", lambda known: "another page")
    capsys.readouterr()
    assert reproduce.main(["--check"]) == 1
    out = capsys.readouterr().out
    assert "a.svg" in out and "docs/new" in out and "reproduce.md: is out of date" in out


# ------------------------------------------------------------------ the named plans of the Kafka comparison


def test_the_plans_hours_are_the_runners_own_projection():
    from kafka_compare import failover_stats, plan, planned, run

    timed = 0
    for entry in planned.load("throughput").values():
        args = run.build_parser().parse_args(entry["args"])
        matrix = run.build_matrix(args, *run.check_args(args))
        assert entry["hours"] == {"bound": round(run.check_plan(matrix, args.max_hours), 2),
                                  "on_time": round(plan.on_time_hours(matrix), 2)}
        timed += 1
    assert timed
    for entry in planned.load("failover").values():
        given = reproduce._values(entry["args"], "failover")
        assert set(given["--faults"].split(",")) <= set(failover_stats.FAULTS)


@pytest.mark.parametrize("number", [1, 2])
def test_a_rounds_minutes_hold_the_projection_of_its_plans(number):
    with open(os.path.join(BENCH, f"aws/rounds/737-class{number}.json"), encoding="utf-8") as handle:
        data = json.load(handle)
    from kafka_compare import planned

    for stage in data["stages"]:
        if stage["kind"] == "throughput":
            assert stage["minutes"] >= planned.load("throughput")[stage["plan"]]["hours"]["bound"] * 60
    bound = planned.load("throughput")["smoke"]["hours"]["bound"] * 60
    assert bound < data["gate"]["minutes"] / 2


@pytest.mark.parametrize("name", ["smoke", "defaults", "matched", "more-faults"])
def test_the_failover_runner_takes_every_plans_arguments(name, monkeypatch):
    """All it refuses by itself comes before the look at the Compose limits, which is where this stops."""
    from kafka_compare import failover, planned

    class Accepted(Exception):
        pass

    def accepted():
        raise Accepted

    monkeypatch.setattr(failover, "check_equal_limits", accepted)
    with pytest.raises(Accepted):
        failover.main(planned.load("failover")[name]["args"])


@pytest.mark.parametrize("number", [1, 2])
def test_a_rounds_failover_stages_hold_the_attempts_they_owe(number):
    """At the published run's pace: 30 attempts in 82 minutes. A stage that is cut leaves a run no report takes."""
    from kafka_compare import failover_schema, planned

    with open(os.path.join(BENCH, f"aws/rounds/737-class{number}.json"), encoding="utf-8") as handle:
        stages = [stage for stage in json.load(handle)["stages"] if stage["kind"] == "failover"]
    assert len(stages) == 2
    for stage in stages:
        args = planned.load("failover")[stage["plan"]]["args"]
        faults = args[args.index("--faults") + 1].split(",")
        owed = 2 * len(faults) * failover_schema.MIN_OK_PER_CELL * 82 / 30
        # The kit keeps 15 minutes of a stage back; a quarter more is for attempts the runner refuses.
        assert stage["minutes"] - 15 >= owed * 1.25


def test_a_plan_becomes_the_runners_own_command(monkeypatch, capsys):
    from kafka_compare import planned

    started = []
    monkeypatch.setattr(planned.os, "execv", lambda program, argv: started.append(argv[1:]))
    planned.main(["throughput", "--plan", "matrix", "--host-class", "dedicated", "--tools", "vtop,kafka",
                  "--budget-minutes", "300", "--resume", "r1"])
    assert started[0][0].endswith("kafka_compare/run.py") and started[0][-2:] == ["--resume", "r1"]
    assert "--budget-minutes" not in started[0] and "off,on" in started[0]
    for argv, reason in ((["throughput", "--plan", "nothing", "--run-id", "a"], "no throughput plan"),
                         (["throughput", "--plan", "matrix", "--run-id", "a", "--tools", "vtop"], "both systems"),
                         (["throughput", "--plan", "matrix", "--run-id", "a", "--host-class", "hosted"], "host of its"),
                         (["throughput", "--plan", "matrix"], "give --run-id"),
                         (["failover", "--plan", "defaults", "--resume", "a"], "cannot continue")):
        assert planned.main(argv) == 2 and reason in capsys.readouterr().err
    assert len(started) == 1


def test_a_failover_rehearsal_is_not_a_complete_run(tmp_path, capsys):
    from kafka_compare import planned

    assert planned.main(["failover", "--check", os.path.join(reproduce.REPO, FAILOVER)]) == 0
    shutil.copytree(os.path.join(reproduce.REPO, FAILOVER), tmp_path / "run")
    path = tmp_path / "run/environment.json"
    env = json.loads(path.read_text())
    path.write_text(json.dumps({**env, "matrix": {**env["matrix"], "min_ok_per_cell": 1}}))
    assert planned.main(["failover", "--check", str(tmp_path / "run")]) == 2
    assert "rehearsal" in capsys.readouterr().out
    path.write_text(json.dumps({**env, "run_state": "running"}))
    assert planned.main(["failover", "--check", str(tmp_path / "run")]) == 2
