"""docs/operate/sizing.md is drawn from committed scale runs only (#736).

Each test builds a scratch git repository, so "committed" means what HEAD holds there. The rules under test:
no row without a committed CSV behind it; a committed run that differs on disk from HEAD, or is incomplete, is
refused; an uncommitted run is ignored; every measured row cites its CSV and has "tested up to" and "not
tested"; and with no run the page says what is not measured, with no number. The last tests hold the
committed page to what the committed runs produce (the drift check CI also runs) and check its wiring.
"""

import os
import re
import subprocess
import sys

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from scale import report, schema  # noqa: E402
from scale import run as harness  # noqa: E402

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.dirname(os.path.dirname(HERE))


def git(repo, *args):
    return subprocess.run(
        ["git", "-c", "user.name=t", "-c", "user.email=t@localhost", *args],
        cwd=repo,
        check=True,
        capture_output=True,
        text=True,
    ).stdout


@pytest.fixture
def repo(tmp_path):
    root = tmp_path / "repo"
    (root / "docs" / "operate").mkdir(parents=True)
    git(root, "init", "-q")
    (root / "README.md").write_text("scratch\n")
    git(root, "add", "README.md")
    git(root, "commit", "-q", "-m", "init")
    return str(root)


def commit(repo, message="run"):
    git(repo, "add", "-A")
    git(repo, "commit", "-q", "-m", message)


POINTS = ((1000, 4096), (10000, 4096), (100000, 4096))


def write_run(repo, run_id="scale-files-a", points=POINTS, fail_from=None, complete=True, fail_step="scrub"):
    """A run directory in the harness's own format. Point `fail_from` and later fail at `fail_step`."""
    run_dir = os.path.join(repo, report.RESULTS, run_id)
    os.makedirs(run_dir)
    env = {
        "schema_version": schema.SCHEMA_VERSION,
        "run_id": run_id,
        "profile": "files",
        "points": [{"files": f, "file_bytes": b} for f, b in points],
        "complete": complete,
        "started_utc": "2026-12-01T00:00:00+00:00",
        "finished_utc": "2026-12-01T01:00:00+00:00",
        "host": {
            "host_metadata": {"instance_type": "unknown", "cpu_model": "Test CPU", "kernel": "Linux 6.1"},
            "cpus": 4,
            "memory_bytes": 16 * 1024**3,
            "work_filesystem": "ext4",
        },
        "vtopctl": {"version": "vtopctl 9.9.9", "sha256": "0" * 64, "name": "vtopctl"},
        "engine_config": harness.engine_config("<work>"),
        "conditions": {"files_per_dir": 1000},
    }
    harness.write_json(os.path.join(run_dir, schema.ENVIRONMENT), env)
    for index, (files, size) in enumerate(points):
        failing = fail_from is not None and index >= fail_from
        steps = []
        blocked = False
        for step in schema.STEPS_ORDER:
            if blocked:
                outcome = "skipped"
            elif failing and step == fail_step:
                outcome = "failed"
                blocked = step == "archive"
            else:
                outcome = "ok"
            steps.append(
                {
                    "point": index,
                    "files": files,
                    "file_bytes": size,
                    "step": step,
                    "outcome": outcome,
                    "wall_seconds": "" if outcome == "skipped" else f"{files / 1000 + 0.5:.3f}",
                    "peak_rss_bytes": "" if outcome == "skipped" else 20 * 1024**2 + files * 100,
                    "user_cpu_seconds": "" if outcome == "skipped" else "0.400",
                    "sys_cpu_seconds": "" if outcome == "skipped" else "0.100",
                    "exit_code": "" if outcome == "skipped" else (1 if outcome == "failed" else 0),
                    "timeout_seconds": "100",
                    "detail": f"{outcome} detail",
                }
            )
        harness.append_csv(os.path.join(run_dir, schema.STEPS), schema.STEP_COLUMNS, steps)
        archived = not (failing and fail_step == "archive")
        harness.append_csv(
            os.path.join(run_dir, schema.POINTS),
            schema.POINT_COLUMNS,
            [
                {
                    "point": index,
                    "files": files,
                    "file_bytes": size,
                    "total_bytes": files * size,
                    "files_per_dir": 1000,
                    "outcome": "failed" if failing else "ok",
                    "seed_seconds": "1.000",
                    "ledger_rows": files if archived else "",
                    "committed_rows": files if archived else "",
                    "state_db_bytes": files * 1500 if archived else "",
                    "state_wal_bytes": 4096 if archived else "",
                    "store_files": files * 4 if archived else "",
                    "store_bytes": files * 9000 if archived else "",
                    "detail": f"not ok: {fail_step}" if failing else "every step ok",
                }
            ],
        )
    return run_dir


def page(repo):
    with open(os.path.join(repo, report.PAGE), encoding="utf-8") as handle:
        return handle.read()


def measured_section(text):
    return text.split("## Measured", 1)[1].split("## Not measured yet", 1)[0]


# ------------------------------------------------------------------ no run: say so, with no number


def test_with_no_committed_run_the_page_states_nothing_is_measured(repo):
    report.write_page(repo)
    text = page(repo)
    assert text.startswith(report.GENERATED_MARK)
    section = measured_section(text)
    assert "Nothing is measured yet" in section
    assert "| what |" not in text
    assert not re.search(r"\d", section), "no number may appear where nothing is measured"
    assert "**File count and data volume**" in text


def test_an_uncommitted_run_is_ignored(repo):
    write_run(repo)
    report.write_page(repo)
    assert "Nothing is measured yet" in page(repo)


def test_a_staged_but_uncommitted_run_is_ignored(repo):
    write_run(repo)
    git(repo, "add", "-A")
    report.write_page(repo)
    assert "Nothing is measured yet" in page(repo)


# ------------------------------------------------------------------ refusals: nothing written


@pytest.mark.parametrize("missing", schema.RUN_FILES)
def test_refuses_a_committed_run_without_one_of_its_files(repo, missing):
    run_dir = write_run(repo)
    os.remove(os.path.join(run_dir, missing))
    commit(repo)
    with pytest.raises(report.Refused, match=f"committed without {missing}"):
        report.write_page(repo)
    assert not os.path.exists(os.path.join(repo, report.PAGE))


def test_refuses_a_committed_run_whose_csv_is_present_on_disk_but_not_committed(repo):
    run_dir = write_run(repo)
    git(repo, "add", os.path.join(run_dir, schema.ENVIRONMENT), os.path.join(run_dir, schema.POINTS))
    git(repo, "commit", "-q", "-m", "half a run")
    with pytest.raises(report.Refused, match="committed without steps.csv"):
        report.write_page(repo)


def test_refuses_a_committed_run_edited_on_disk(repo):
    run_dir = write_run(repo)
    commit(repo)
    with open(os.path.join(run_dir, schema.STEPS), "a") as handle:
        handle.write("")
    path = os.path.join(run_dir, schema.POINTS)
    with open(path) as handle:
        text = handle.read()
    with open(path, "w") as handle:
        handle.write(text.replace("every step ok", "edited"))
    with pytest.raises(report.Refused, match="changed from HEAD: .*points.csv"):
        report.write_page(repo)
    git(repo, "add", "-A")  # staged is still not committed
    with pytest.raises(report.Refused, match="changed from HEAD"):
        report.write_page(repo)


def test_refuses_an_untracked_file_in_a_committed_run(repo):
    run_dir = write_run(repo)
    commit(repo)
    with open(os.path.join(run_dir, "extra.csv"), "w") as handle:
        handle.write("x\n")
    with pytest.raises(report.Refused, match="untracked: .*extra.csv"):
        report.write_page(repo)


def test_refuses_a_committed_run_that_did_not_finish(repo):
    write_run(repo, complete=False)
    commit(repo)
    with pytest.raises(report.Refused, match="not complete"):
        report.write_page(repo)


def test_refuses_a_committed_run_missing_a_step_row(repo):
    run_dir = write_run(repo)
    path = os.path.join(run_dir, schema.STEPS)
    with open(path) as handle:
        lines = handle.readlines()
    with open(path, "w") as handle:
        handle.writelines(line for line in lines if ",audit_coverage," not in line)
    commit(repo)
    with pytest.raises(report.Refused, match="has no audit_coverage row"):
        report.write_page(repo)


def test_refuses_a_committed_run_with_a_foreign_header(repo):
    run_dir = write_run(repo)
    path = os.path.join(run_dir, schema.STEPS)
    with open(path) as handle:
        text = handle.read()
    with open(path, "w") as handle:
        handle.write(text.replace("peak_rss_bytes", "rss", 1))
    commit(repo)
    with pytest.raises(report.Refused, match="not this schema's"):
        report.write_page(repo)


def test_render_refuses_a_row_whose_csv_is_not_committed(repo):
    run = schema.load_run(write_run(repo))
    with pytest.raises(report.Refused, match="no committed CSV behind them"):
        report.render([run], committed=set())


def test_main_exits_2_on_a_refusal_and_writes_nothing(repo, capsys):
    write_run(repo, complete=False)
    commit(repo)
    assert report.main(["--repo", repo]) == 2
    assert capsys.readouterr().err.startswith("sizing page refused: ")
    assert not os.path.exists(os.path.join(repo, report.PAGE))


# ------------------------------------------------------------------ the measured rows


def table_rows(text):
    return [
        line
        for line in measured_section(text).split("## Every measured point")[0].splitlines()
        if line.startswith("| ") and not line.startswith("| what |")
    ]


def test_every_row_cites_its_committed_csv_and_states_its_range(repo):
    write_run(repo)
    commit(repo)
    report.write_page(repo)
    rows = table_rows(page(repo))
    assert len(rows) == len(report.STEP_ROWS) + 2
    for row in rows:
        cells = [c.strip() for c in re.split(r"(?<!\\)\|", row)[1:-1]]
        assert len(cells) == 6, row
        what, measured, conditions, tested, not_tested, source = cells
        assert tested == "100,000 files of 4.0 KiB (390.6 MiB)"
        assert not_tested.startswith("more than 100,000 files or 390.6 MiB")
        assert report.NOT_VARIED in not_tested
        assert re.search(
            r"\]\(\.\./\.\./benchmarks/scale/results/scale-files-a/(steps|points)\.csv\), point 2$", source
        ), source
        assert "vtopctl 9.9.9" in conditions and "4 CPUs" in conditions and "ext4" in conditions
    assert "Nothing is measured yet" not in page(repo)


def test_tested_up_to_stops_below_a_failed_point_and_not_tested_names_it(repo):
    write_run(repo, fail_from=2, fail_step="scrub")
    commit(repo)
    rows = report.rows_for(report.load_committed(repo)[0])
    by_what = {row.what: row for row in rows}
    scrub = by_what["Full scrub (`vtopctl scrub`)"]
    assert scrub.tested_up_to.startswith("10,000 files")
    assert scrub.point == 1
    assert "100,000 files of 4.0 KiB (390.6 MiB): failed (failed detail)" in scrub.not_tested
    # The steps that passed at the larger point are tested up to it.
    assert by_what["File discovery (`vtopctl discover`)"].tested_up_to.startswith("100,000 files")
    # The point failed, so its ledger and store sizes are not claimed past 10,000 files.
    assert by_what["Ledger size (SQLite file after the archive)"].tested_up_to.startswith("10,000 files")


def test_a_step_that_never_passed_draws_no_row(repo):
    write_run(repo, points=((1000, 4096),), fail_from=0, fail_step="archive")
    commit(repo)
    rows = report.rows_for(report.load_committed(repo)[0])
    assert [row.what for row in rows] == ["File discovery (`vtopctl discover`)"]


def test_the_archive_row_states_its_throughput_from_the_same_point(repo):
    write_run(repo, points=((1000, 4096),))
    commit(repo)
    archive = report.rows_for(report.load_committed(repo)[0])[1]
    assert archive.what.startswith("Archive")
    assert "1.50 s wall" in archive.measured and "667 files/s" in archive.measured


def test_a_pipe_in_a_cell_cannot_break_the_table():
    assert report.cell("a | b") == "a \\| b"


def test_two_runs_both_appear_in_order(repo):
    write_run(repo, run_id="scale-files-b")
    write_run(repo, run_id="scale-volume-a", points=((16, 1048576),))
    commit(repo)
    report.write_page(repo)
    text = page(repo)
    assert text.index("### scale-files-b") < text.index("### scale-volume-a")
    assert len(table_rows(text)) == 2 * (len(report.STEP_ROWS) + 2)


def test_check_run_reads_an_uncommitted_run_and_writes_nothing(repo, capsys):
    run_dir = write_run(repo)
    assert report.main(["--check-run", run_dir]) == 0
    assert "row(s) would be drawn" in capsys.readouterr().out
    assert not os.path.exists(os.path.join(repo, report.PAGE))


# ------------------------------------------------------------------ the committed page and its wiring


def test_the_committed_page_is_what_the_committed_runs_produce():
    with open(os.path.join(REPO, report.PAGE), encoding="utf-8") as handle:
        committed = handle.read()
    runs = report.load_committed(REPO)
    expected = report.render(runs, set(report.committed_names(REPO)))
    assert committed == expected, "docs/operate/sizing.md is stale: run `python3 benchmarks/scale/report.py`"


def test_the_page_is_in_the_site_nav():
    with open(os.path.join(REPO, "mkdocs.yml"), encoding="utf-8") as handle:
        assert re.search(r"^\s+- .+: operate/sizing\.md$", handle.read(), re.M)


def ci_text():
    with open(os.path.join(REPO, ".github", "workflows", "ci.yml"), encoding="utf-8") as handle:
        return handle.read()


def test_ci_runs_the_smoke_profile_and_checks_what_it_wrote():
    text = ci_text()
    job = re.search(r"^  scale-smoke:\n(.*?)(?=^  [A-Za-z0-9_-]+:\n|\Z)", text, re.S | re.M)
    assert job, "ci.yml has no scale-smoke job"
    body = job.group(1)
    assert "benchmarks/scale/run.py --profile smoke" in body
    assert "benchmarks/scale/run.py --check" in body
    assert "benchmarks/scale/report.py --check-run" in body


def test_ci_fails_on_a_stale_sizing_page():
    text = ci_text()
    job = re.search(r"^  benchmarks:\n(.*?)(?=^  [A-Za-z0-9_-]+:\n|\Z)", text, re.S | re.M).group(1)
    assert "scale/report.py" in job and "git status --porcelain -- ../docs/operate/sizing.md" in job
    filt = re.search(r"^ +benchmarks:\n((?: +- .*\n| +#.*\n)+)", text, re.M).group(1)
    assert "'docs/operate/sizing.md'" in filt, "a hand edit to the page alone must run the drift check"
