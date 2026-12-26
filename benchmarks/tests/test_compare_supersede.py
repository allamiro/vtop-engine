"""`supersedes` in a comparison run's `report.json` (#736): a later run of the same cells replaces an earlier one.

The summary refuses two runs of a kind that measured one cell, so a second round of a comparison could not be
committed beside the first. The rules are the Kafka comparison's (test_kafka_compare_supersede.py) and one more:
the later run must have measured everything the earlier one did. These tests build the results directories in a
temporary git repository from the kinds' fixtures; test_aws_ingest.py draws such a pair for real.
"""
import json
import os
import subprocess

import pytest

from archive_compare import fixture as archive_fixture
from compare_common import regenerate, schema, summary
from spool_compare import fixture as spool_fixture

FIXTURES = {"archive": archive_fixture, "spool": spool_fixture}


def git(repo, *args):
    subprocess.run(["git", "-c", "user.name=t", "-c", "user.email=t@localhost", *args], cwd=repo, check=True,
                   capture_output=True)


@pytest.fixture
def repo(tmp_path):
    git(tmp_path, "init", "-q")
    return tmp_path


def add_run(repo, kind, run_id, started_at, plan_name="full", report=None):
    parent = repo / "benchmarks" / f"{kind}_compare" / "results"
    run = FIXTURES[kind].write_run(str(parent), run_id, plan_name=plan_name)
    path = os.path.join(run, "environment.json")
    with open(path) as handle:
        env = json.load(handle)
    env["started_at"] = started_at
    with open(path, "w") as handle:
        json.dump(env, handle)
    if report is not None:
        with open(os.path.join(run, "report.json"), "w") as handle:
            json.dump(report, handle)


def commit(repo):
    git(repo, "add", "-A")
    git(repo, "commit", "-qm", "c")


def current(repo, kind):
    return [os.path.basename(run) for run in regenerate.current_runs(kind, str(repo))]


@pytest.mark.parametrize("kind", ["archive", "spool"])
def test_a_later_run_of_the_same_cells_replaces_the_earlier_one(repo, kind):
    add_run(repo, kind, "nov", "2026-11-23T00:00:00+00:00")
    add_run(repo, kind, "dec", "2026-12-23T00:00:00+00:00", report={"supersedes": "nov"})
    commit(repo)
    assert current(repo, kind) == ["dec"]
    assert [os.path.basename(run) for run in regenerate.committed_runs(kind, str(repo))] == ["dec", "nov"]
    assert [os.path.basename(run) for run in summary.committed_runs_by_kind(str(repo))[kind]] == ["dec"]


def test_runs_that_replace_nothing_are_all_current(repo):
    add_run(repo, "archive", "a", "2026-11-23T00:00:00+00:00")
    add_run(repo, "archive", "b", "2026-12-23T00:00:00+00:00")
    commit(repo)
    assert current(repo, "archive") == ["a", "b"]


def test_a_later_run_that_measured_less_does_not_replace_the_earlier_one(repo):
    # The crash-K3 and verify-fault results would leave every page with nothing said.
    add_run(repo, "archive", "nov", "2026-11-23T00:00:00+00:00")
    add_run(repo, "archive", "dec", "2026-12-23T00:00:00+00:00", plan_name="hosted-store-kills",
            report={"supersedes": "nov"})
    commit(repo)
    with pytest.raises(regenerate.kr.Refused, match="did not measure all of it.*vtop strong crash-K3"):
        regenerate.current_runs("archive", str(repo))
    with pytest.raises(schema.RunRefused, match="did not measure all of it"):
        summary.committed_runs_by_kind(str(repo))


def test_only_an_earlier_committed_run_can_be_replaced(repo):
    add_run(repo, "spool", "dec", "2026-12-23T00:00:00+00:00", report={"supersedes": "gone"})
    commit(repo)
    with pytest.raises(regenerate.kr.Refused, match="not a committed run in benchmarks/spool_compare/results/"):
        regenerate.current_runs("spool", str(repo))
    add_run(repo, "spool", "gone", "2026-12-24T00:00:00+00:00")
    commit(repo)
    with pytest.raises(regenerate.kr.Refused, match="a run replaces only an earlier one"):
        regenerate.current_runs("spool", str(repo))
