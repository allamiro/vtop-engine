"""The AWS launch kit (benchmarks/aws/README.md), proven without AWS.

The money guard and both failsafes are tested with the fault they exist for. The printed scripts run as they are
printed, against `aws_stub.py`. `queue.sh` runs for real, with a stub `run.py` and a directory as the bucket, and what
it uploads goes through collect, teardown and ingest. What this cannot prove is in the README, "Not proven yet".
"""
from __future__ import annotations

import ast
import contextlib
import csv
import datetime as dt
import glob
import hashlib
import io
import json
import os
import re
import shutil
import signal
import subprocess
import sys
import tarfile
import threading
import time
import urllib.error

import pytest
from aws_stub import READS, Aws, error, execute

from aws import collect, guard, kit, launch, rehearse, teardown, watch
from compare_common import kinds, row_evidence
from compare_common import plan as plans

UTC = dt.timezone.utc
KIT = kit.HERE
TAG_COMMIT = "a" * 40
HARNESS = "b" * 40


def now():
    return dt.datetime.now(UTC)


def stamp(when):
    return f"{when:%Y-%m-%dT%H:%M:%SZ}"


# ---------------------------------------------------------------- the money guard


def decide(**changes):
    asked = {"month": 10.0, "total": 20.0, "unbilled": 0.0, "live": 0.0, "hours": 18, "min_hours": 7, "fit": False,
             "hourly": 0.71, "extras": 1.35, "caps": {"month": 80, "total": 100, "warn": 75}, "approved_month": None}
    return guard.decide(**{**asked, **changes})


def test_a_round_with_room_is_let_through_and_says_what_it_can_cost():
    figures = decide()
    assert figures["hours"] == 18
    assert figures["this_host_worst"] == pytest.approx(18.25 * 0.71 + 1.35, abs=0.01)
    assert figures["month_at_worst"] == pytest.approx(10 + 18.25 * 0.71 + 1.35, abs=0.01)


@pytest.mark.parametrize("changes", [
    {"month": 66.0, "approved_month": 80},                  # the month cap: 14.31 does not fit into 14
    {"total": 86.0},                                        # the total cap, with the month still empty
    {"unbilled": 56.0, "approved_month": 80},               # money that is spent and not on the bill yet
    {"live": 56.0, "approved_month": 80},                   # what a running host can still cost
    {"month": 30.0, "live": 20.0, "unbilled": 16.0, "approved_month": 80},   # together, though none alone
    {"hours": 200, "approved_month": 200},                  # the deadline itself: an approval does not move the cap
])
def test_over_a_cap_is_refused(changes):
    with pytest.raises(guard.Refused, match="over the cap"):
        decide(**changes)


def test_above_75_in_the_month_a_person_decides_up_to_the_amount_they_named():
    with pytest.raises(guard.Refused, match="a person has to decide.*--approved-month-usd 78"):
        decide(month=63.0)
    assert decide(month=63.0, approved_month=78)["month_at_worst"] == pytest.approx(77.31, abs=0.01)
    with pytest.raises(guard.Refused, match="a person has to decide"):
        decide(month=63.0, approved_month=77)


@pytest.mark.parametrize("name, limit", [("month", 80), ("total", 100), ("warn", 75)])
def test_the_owners_limits_can_be_lowered_and_not_raised(name, limit):
    caps = {"month": 80, "total": 100, "warn": 75}
    decide(caps={**caps, name: limit - 25})
    with pytest.raises(guard.Refused, match="can only be lowered"):
        decide(caps={**caps, name: limit + 1})


def test_fit_shortens_to_what_is_left_and_never_below_the_rounds_minimum():
    figures = decide(month=65.0, fit=True)
    assert 7 <= figures["hours"] < 18 and figures["month_at_worst"] <= 75
    # One hour more would not have fitted.
    assert 65.0 + guard.worst_usd(figures["hours"] + 1, 0.71, 1.35) > 75
    with pytest.raises(guard.Refused, match="longest run that fits is"):
        decide(month=72.0, fit=True)


@pytest.mark.parametrize("field", ["month", "total", "unbilled", "as_of"])
@pytest.mark.parametrize("value", [None, "", "unknown", "nan", "inf", "-1"])
def test_an_unknown_figure_refuses_and_never_counts_as_zero(field, value):
    spend = {"month": "10", "total": "20", "unbilled": "0", "as_of": stamp(now()), field: value}
    with pytest.raises(guard.Refused):
        guard.check_spend(spend, now())


@pytest.mark.parametrize("as_of, words", [
    ("2027-01-15T10:45Z", "stale"), ("2027-01-15T13:00Z", "future"), ("2027-01-15T10:00", "zone")])
def test_a_stale_or_undated_figure_refuses(as_of, words):
    at = dt.datetime(2027, 1, 15, 12, tzinfo=UTC)
    with pytest.raises(guard.Refused, match=words):
        guard.check_spend({"month": 1, "total": 1, "unbilled": 0, "as_of": as_of}, at)


def test_last_months_figure_refuses_on_the_first_of_the_month():
    at = dt.datetime(2027, 2, 1, 0, 15, tzinfo=UTC)
    with pytest.raises(guard.Refused, match="another month"):
        guard.check_spend({"month": 1, "total": 1, "unbilled": 0, "as_of": "2027-01-31T23:30Z"}, at)


def host(launched, terminate, hourly="0.20", extras="1.00", **tags):
    values = {"round": "soak", "vtop-hourly-usd": hourly, "vtop-extras-usd": extras,
              "vtop-terminate-at": stamp(terminate), **tags}
    return {"LaunchTime": launched, "State": {"Name": "running"},
            "Tags": [{"Key": key, "Value": value} for key, value in values.items() if value is not None]}


def test_a_live_host_counts_for_every_hour_the_bill_cannot_hold_yet():
    at = dt.datetime(2027, 1, 15, 12, tzinfo=UTC)
    billed_until = at - dt.timedelta(hours=guard.BILLING_LAG_HOURS)
    fresh = host(at - dt.timedelta(hours=1), at + dt.timedelta(hours=9))
    assert guard.live_usd([fresh], billed_until, at) == pytest.approx(10.25 * 0.20 + 1)
    old = host(at - dt.timedelta(hours=100), at + dt.timedelta(hours=9))
    assert guard.live_usd([old], billed_until, at) == pytest.approx((48 + 9.25) * 0.20 + 1)


def test_a_live_host_of_unknown_cost_or_past_its_terminate_time_refuses():
    at = now()
    with pytest.raises(guard.Refused, match="worst cost is unknown"):
        guard.live_usd([host(at, at, **{"vtop-hourly-usd": None})], at, at)
    with pytest.raises(guard.Refused, match="failsafe did not fire"):
        guard.live_usd([host(at - dt.timedelta(hours=9), at - dt.timedelta(hours=1))], at, at)


def test_an_ended_host_counts_up_to_its_end_and_not_at_all_once_the_bill_holds_it():
    at = dt.datetime(2027, 1, 15, 12, tzinfo=UTC)
    billed_until = at - dt.timedelta(hours=guard.BILLING_LAG_HOURS)
    sheet = guard.sheet_of(host(at - dt.timedelta(hours=60), at))
    assert guard.still_to_bill(sheet, billed_until, at - dt.timedelta(hours=40)) == pytest.approx(8 * 0.20 + 1)
    # The extras hold storage, which costs until the buckets are gone, and is on the bill 48 hours after that.
    ended = at - dt.timedelta(hours=49)
    for torn_down, left in ((None, 1), (at - dt.timedelta(hours=2), 1), (at - dt.timedelta(hours=48), 0)):
        assert guard.still_to_bill(sheet, billed_until, ended, torn_down) == left
        assert guard.already_billed(sheet, billed_until, ended, torn_down) == pytest.approx(11 * 0.20 + 1 - left)


def test_what_is_billed_and_what_is_not_yet_make_the_whole_cost():
    at = dt.datetime(2027, 1, 15, 12, tzinfo=UTC)
    billed_until = at - dt.timedelta(hours=guard.BILLING_LAG_HOURS)
    for hours in (1, 48, 60, 200):
        sheet = guard.sheet_of(host(at - dt.timedelta(hours=hours), at + dt.timedelta(hours=3)))
        for end in (None, at):
            whole = (hours + (0 if end else 3.25)) * 0.20 + 1
            parts = guard.still_to_bill(sheet, billed_until, end), guard.already_billed(sheet, billed_until, end)
            assert sum(parts) == pytest.approx(whole)


def test_the_round_files_guide_names_every_cost_that_is_not_the_hosts():
    with open(os.path.join(KIT, "README.md"), encoding="utf-8") as handle:
        row = next(line for line in handle if line.startswith("| `extras_usd` |"))
    assert all(words in row for words in ("storage", "requests", "download", "between regions", "CloudTrail"))


def test_a_type_without_a_written_price_refuses():
    with pytest.raises(guard.Refused, match="no price"):
        guard.hourly_usd("us-east-1", "p5.48xlarge", 10)
    with pytest.raises(guard.Refused, match="no price"):
        guard.hourly_usd("eu-west-1", "c6i.4xlarge", 10)


# ---------------------------------------------------------------- the round files


def committed_rounds():
    return sorted(name[:-5] for name in os.listdir(kit.ROUNDS) if name.endswith(".json"))


@pytest.mark.parametrize("name", committed_rounds())
def test_a_round_can_start_its_last_stage_even_if_the_gate_takes_all_its_time(name):
    data = kit.committed_round(name)
    elapsed = data["gate"]["minutes"] + sum(stage["minutes"] for stage in data["stages"])
    assert elapsed + 20 <= (data["hours"] - 1) * 60


@pytest.mark.parametrize("name", committed_rounds())
def test_a_committed_round_is_valid_and_its_plans_exist_or_are_marked_pending(name):
    data = kit.committed_round(name)
    for stage in data["gate"]["stages"] + data["stages"]:
        if stage["kind"] == "soak":
            path = os.path.join(kit.REPO, "scripts/live-chaos/soak/profiles", stage["plan"] + ".json")
            exists = os.path.isfile(path)
        else:
            with open(os.path.join(kit.BENCH, f"{stage['kind']}_compare", "plans.json"), encoding="utf-8") as handle:
                plan = json.load(handle)["plans"].get(stage["plan"])
            exists = plan is not None
            if exists and "minutes" in stage:                           # a plan that says how long it takes
                assert stage["minutes"] >= plan.get("projected_hours", 0) * 60, f"{name}: {stage['name']}"
        assert exists or stage.get("pending"), f"{name}: no plan {stage['plan']}"


JANUARY = ("january-a1", "january-a2", "january-a3")


def worst(name):
    data = kit.committed_round(name)
    hourly = guard.hourly_usd("us-east-1", data["instance_type"], data["root_gib"] + data["data_gib"])
    return guard.worst_usd(data["hours"], hourly, data["extras_usd"] + guard.evidence_usd(kit.evidence_rows(data)))


def plans_of(kind):
    with open(os.path.join(kit.BENCH, f"{kind}_compare", "plans.json"), encoding="utf-8") as handle:
        return json.load(handle)["plans"]


def test_every_january_plan_is_in_exactly_one_round():
    """A plan that is in no round is never run, and nobody notices before the month is over."""
    asked = [(stage["kind"], stage["plan"]) for name in JANUARY for stage in kit.committed_round(name)["stages"]]
    wanted = [(kind, plan) for kind in ("archive", "spool") for plan in plans_of(kind)
              if plan.startswith("jan-")]
    assert len(wanted) == 10 and sorted(one for one in asked if one[1].startswith("jan-")) == sorted(wanted)


def test_the_readme_says_what_the_january_rounds_cost_and_they_fit_in_a_month():
    with open(os.path.join(KIT, "README.md"), encoding="utf-8") as handle:
        text = handle.read()
    assert sum(worst(name) for name in JANUARY) <= guard.LIMITS["month"]
    for name in JANUARY:
        assert f"`{name}`" in text and re.search(rf"\b{worst(name):.2f}\b", text), f"{name}: {worst(name):.2f}"


def test_the_short_form_of_a1_holds_its_three_most_important_stages():
    """Eight hours with `--stop-after 3`: the gate, the stages and the queue's reserve fit before the deadline. The
    drain comes last: a stage without the time left is skipped, so it cannot take the place of the two before it."""
    data = kit.committed_round("january-a1")
    short = data["stages"][:3]
    assert [stage["plan"] for stage in short] == ["jan-spool-correct", "jan-store-outage", "jan-drain-spool-vtop"]
    assert data["min_hours"] == 8
    for stages, hours in ((short, 8), (data["stages"], data["hours"])):
        assert data["gate"]["minutes"] + sum(stage["minutes"] for stage in stages) + 20 <= (hours - 1) * 60
    # A drain that hangs has to end by itself and leave its row, twice at least, before the queue cuts the stage.
    drain, = [cell for cell in plans_of("spool")["jan-drain-spool-vtop"]["cells"] if cell["cell"] == "drain"]
    assert drain["minutes_per_run"] < drain["params"]["timeout_minutes"] <= short[2]["minutes"] / 3
    assert cost("january-a1", hours=8) < 7.075          # what was approved, with the third stage's evidence in it


@pytest.mark.parametrize("name", JANUARY)
def test_a_stage_names_the_sources_that_its_plan_reads(name):
    """The rows of a file say nothing about a syslog spool: a round names each source, and `verify` holds it to that."""
    for stage in kit.committed_round(name)["stages"]:
        if stage["kind"] == "archive":
            assert stage["sources"] == ["kafka"]
        elif stage["kind"] == "spool":
            read = {variant["source"] for cell in plans_of("spool")[stage["plan"]]["cells"]
                    for variant in cell["variants"]}
            assert set(stage["sources"]) == read, stage["name"]


@pytest.mark.parametrize("cells, judge", [
    ({"store-outage", "recreated-topic"}, "archive_compare.assert_no_loss"),
    ({"verify-fault"}, "archive_compare.assert_readback")])
def test_a_stage_whose_cells_have_a_judge_is_judged(cells, judge):
    """`run.py` exits 0 on any complete run, so a loss or a NO RESULT shows only in the judge's answer."""
    judged = [stage for name in JANUARY for stage in kit.committed_round(name)["stages"]
              if stage["kind"] in ("archive", "spool")
              and cells & {cell["cell"] for cell in plans_of(stage["kind"])[stage["plan"]]["cells"]}]
    assert judged and all(stage.get("assert") == judge for stage in judged)


def test_the_stages_that_kill_vtop_on_a_file_or_a_spool_say_where_the_kills_came():
    alone = [stage for name in JANUARY for stage in kit.committed_round(name)["stages"] if stage["kind"] == "spool"
             and plans_of("spool")[stage["plan"]]["systems"] == ["vtop"]]
    drained = [stage for stage in alone if {cell["cell"] for cell in plans_of("spool")[stage["plan"]]["cells"]} == {
        "smoke", "drain"}]
    judged = [stage for stage in alone if stage not in drained]
    assert {source for stage in judged for source in stage["sources"]} == {"file", "syslog-spool"}
    assert all(stage["assert"] == "spool_compare.assert_kill_points" for stage in judged)
    assert [stage["assert"] for stage in drained] == ["spool_compare.assert_drained"]
    assert not any(stage.get("must_pass") for stage in alone)           # what fails is a result, and the queue goes on


def a_round(**changes):
    data = {"name": "r", "issues": [1], "about": "a test", "instance_type": "c6i.4xlarge", "root_gib": 30,
            "data_gib": 200, "hours": 18, "min_hours": 7, "extras_usd": 1.35,
            "gate": {"minutes": 45, "stages": [{"kind": "archive", "plan": "smoke"}]},
            "stages": [{"name": "one", "kind": "spool", "plan": "p1", "minutes": 60, "sources": ["file"]},
                       {"name": "two", "kind": "archive", "plan": "p2", "minutes": 60, "sources": ["kafka"]}]}
    return {**data, **changes}


def a_stage(**changes):
    return [{**a_round()["stages"][0], **changes}]


@pytest.mark.parametrize("changes, words", [
    ({"name": "other"}, "the file is r.json"), ({"hours": 1, "min_hours": 1}, "min_hours"),
    ({"instance_type": "x9.huge"}, "no price"), ({"surprise": 1}, "unknown key"), ({"hours": "18"}, "hours is '18'"),
    ({"packages": ["gcc; reboot"]}, "not a plain name"), ({"stages": []}, "no stages"),
    ({"gate": {"minutes": 45, "stages": []}}, "the gate needs a stage"),
    ({"stages": a_stage(minutes=2000)}, "on-host deadline is after 1020"),
    ({"stages": a_stage(sources=[])}, "sources names"), ({"stages": a_stage(sources=["disk"])}, "sources names"),
    ({"stages": a_stage(plan="p|1")}, "not a plain name"), ({"stages": a_stage() * 2}, "used twice"),
    ({"stages": a_stage(kind="kafka-throughput")}, "up to its first dash"),
    ({"gate": {"minutes": 45, "stages": [{"kind": "kafka-x", "plan": "smoke"}]}}, "up to its first dash"),
    ({"bucket_regions": ["eu-west-1", "eu-west-1"]}, "each once"), ({"bucket_regions": ["Europe"]}, "region names"),
])
def test_a_bad_round_file_is_refused(changes, words):
    assert kit.round_problems(a_round(), "r") == []
    assert any(words in problem for problem in kit.round_problems(a_round(**changes), "r"))


# ---------------------------------------------------------------- only a published release


@pytest.fixture
def releases(tmp_path, monkeypatch):
    """A real git remote with tags, and GitHub's answer for each."""
    remote = tmp_path / "remote"

    def git(*args):
        subprocess.run(["git", "-C", str(remote), "-c", "user.name=t", "-c", "user.email=t@localhost", *args],
                       check=True, capture_output=True)

    remote.mkdir()
    git("init", "-q")
    git("commit", "-q", "--allow-empty", "-m", "one")
    for tag in ("v1.2.3", "v1.3.0-rc.1", "v1.2.4", "v1.2.5", "v1.2.6", "v1.2.7"):
        git("tag", "-a", tag, "-m", tag)
    git("branch", "v9.9.9-branch")
    answers = {"v1.2.3": {"draft": False, "prerelease": False}, "v1.3.0-rc.1": {"draft": False, "prerelease": True},
               "v1.2.5": {"draft": False, "prerelease": True}, "v1.2.7": {"draft": True, "prerelease": False}}

    def urlopen(url, timeout):
        tag = url.rsplit("/", 1)[1]
        if tag == "v1.2.6":
            raise urllib.error.HTTPError(url, 403, "rate limit", None, None)
        if tag not in answers:
            raise urllib.error.HTTPError(url, 404, "Not Found", None, None)
        return io.BytesIO(json.dumps({"tag_name": tag, **answers[tag]}).encode())

    monkeypatch.setattr(kit, "REMOTE", str(remote))
    monkeypatch.setattr(kit.urllib.request, "urlopen", urlopen)
    head = subprocess.run(["git", "-C", str(remote), "rev-parse", "HEAD"], capture_output=True, text=True)
    return head.stdout.strip()


def test_a_published_release_and_a_published_candidate_give_their_commit(releases):
    assert kit.released_commit("v1.2.3") == releases      # the commit, not the annotated tag's own id
    assert kit.released_commit("v1.3.0-rc.1") == releases


@pytest.mark.parametrize("tag, words", [
    ("main", "not a release tag"), ("v9.9.9-branch", "not a release tag"), (TAG_COMMIT, "not a release tag"),
    (None, "not a release tag"), ("v1.2.3-beta.1", "not a release tag"), ("v7.7.7", "there is no tag"),
    ("v1.2.4", "no published release"), ("v1.2.5", "which its name does not say"),
    ("v1.2.6", "could not find out"), ("v1.2.7", "has no published release")])
def test_a_branch_a_commit_and_an_unpublished_tag_are_refused(releases, tag, words):
    with pytest.raises(guard.Refused, match=words):
        kit.released_commit(tag)


def test_a_remote_that_does_not_answer_is_not_a_missing_tag(releases, monkeypatch, tmp_path):
    monkeypatch.setattr(kit, "REMOTE", str(tmp_path / "nowhere"))
    with pytest.raises(guard.Refused, match="could not find out"):
        kit.released_commit("v1.2.3")


def a_plan(kind, name, repetitions=2):
    cell = {"cell": "drain", "repetitions": repetitions, "minutes_per_run": 1,
            "variants": [{"record_size": 200, "source": "file", "rotation": "none"}]}
    return json.dumps({"kind": kind, "plans": {name: {"systems": ["vtop"], "profiles": {"vtop": ["strong"]},
                                                      "cells": [cell]}}})


@pytest.fixture
def clone(tmp_path, monkeypatch):
    """A checkout with a release that has no kit, a main that has it, and a commit on no branch of the remote."""
    repo = tmp_path / "clone"
    commits = {}

    def git(*args):
        return subprocess.run(["git", "-C", str(repo), "-c", "user.name=t", "-c", "user.email=t@localhost", *args],
                              check=True, capture_output=True, text=True).stdout.strip()

    def commit(name, **files):
        for path, text in files.items():
            target = repo / path.replace("__", "/")
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_text(text)
        git("add", "-A")
        git("commit", "-q", "--allow-empty", "-m", name)
        commits[name] = git("rev-parse", "HEAD")

    repo.mkdir()
    git("init", "-q")
    commit("release")
    commit("main", **{"benchmarks/aws/queue.sh": "", "benchmarks/aws/rounds/r.json": "{}",
                      "benchmarks/spool_compare/plans.json": a_plan("spool", "p1"),
                      "benchmarks/archive_compare/plans.json": a_plan("archive", "smoke")})
    git("update-ref", "refs/remotes/origin/main", "HEAD")
    commit("own work")
    monkeypatch.setattr(kit, "REPO", str(repo))
    return repo, commits


def test_the_harness_is_the_releases_or_a_commit_of_main(clone):
    repo, commits = clone
    release = commits["release"]
    assert kit.harness_commit(commits["main"], "v1.2.3", release) == commits["main"]
    for harness, words in ((None, "does not hold benchmarks/aws"), ("main", "full commit id"),
                           (commits["own work"], "not on origin/main"), (HARNESS, "not in this clone")):
        with pytest.raises(guard.Refused, match=words):
            kit.harness_commit(harness, "v1.2.3", release)
    (repo / "benchmarks/aws/queue.sh").write_text("changed here, not there")
    with pytest.raises(guard.Refused, match="the host runs that commit"):
        kit.harness_commit(commits["main"], "v1.2.3", release)


def test_a_plan_that_is_not_at_the_harness_commit_is_refused(clone):
    commit = clone[1]["main"]
    kit.check_plans(a_round(stages=a_stage()), commit)
    with pytest.raises(guard.Refused, match=r"p2 \(benchmarks/archive_compare/plans.json\)"):
        kit.check_plans(a_round(), commit)
    with pytest.raises(guard.Refused, match="not committed"):
        kit.check_plans(a_round(name="other"), commit)


def test_plans_that_differ_from_the_harness_in_their_rows_are_refused(clone):
    """The evidence of every row is in the round's cost, so the cost has to be that of the rows that run."""
    repo, commits = clone
    data = a_round(stages=a_stage())
    assert kit.evidence_rows(data) == kit.evidence_rows(data, commits["main"]) == 4      # the gate's two are paid too
    (repo / "benchmarks/spool_compare/plans.json").write_text(a_plan("spool", "p1", repetitions=3))
    with pytest.raises(guard.Refused, match="the plans here give 5 rows and those of .* give 4"):
        kit.check_plans(data, commits["main"])


# ---------------------------------------------------------------- the printed scripts


@pytest.fixture
def known_release(monkeypatch):
    monkeypatch.setattr(kit, "released_commit", lambda tag: TAG_COMMIT)
    monkeypatch.setattr(kit, "harness_commit", lambda harness, tag, commit: harness or commit)
    monkeypatch.setattr(kit, "check_plans", lambda data, commit: None)


def money(month="10", total="20", unbilled="0", as_of=None):
    return ["--spent-month", month, "--spent-total", total, "--unbilled", unbilled,
            "--spent-as-of", as_of or stamp(now())]


def printed(capsys, main, *args):
    """The script a command prints."""
    assert kit.command(lambda: main([str(arg) for arg in args])) == 0
    return capsys.readouterr().out


def launch_script(capsys, *extra, name="january-a1", figures=None):
    return printed(capsys, launch.main, "--round", name, "--tag", "v0.12.11", "--harness", HARNESS,
                   "--print-script", *(figures or money()), *extra)


def cost(name, hours=None):
    """What a committed round costs at most: each hour of a c6i.4xlarge with its disks, a quarter more, the extras."""
    data = kit.committed_round(name)
    assert data["instance_type"] == "c6i.4xlarge" and data["root_gib"] + data["data_gib"] == 230
    return ((hours or data["hours"]) + 0.25) * 0.7102 + data["extras_usd"] + guard.evidence_usd(kit.evidence_rows(data))


def launch_id(script):
    return re.search(r"--launch (\d{8}t\d{4}z)", script).group(1)


def test_dry_run_prints_the_money_and_makes_no_aws_call(known_release, capsys):
    out = json.loads(printed(capsys, launch.main, "--round", "january-a1", "--tag", "v0.12.11", "--dry-run", *money()))
    assert out["money"]["this_host_worst"] == pytest.approx(cost("january-a1"), abs=0.01) and cost("january-a1") > 10
    assert out["on_host_deadline_hours"] == 17
    assert "live hosts" in out["not_checked_here"]


@pytest.mark.parametrize("args", [
    money(month="70"), money(total="90"), money(unbilled="70"), [*money(), "--cap-month", "20"],
    [*money(), "--cap-total", "nan"], money(as_of="2026-01-01T00:00Z"), money()[:2]])
def test_dry_run_refuses_a_deadline_the_money_does_not_cover(known_release, capsys, args):
    assert kit.command(lambda: launch.main(["--round", "january-a1", "--tag", "v0.12.11", "--dry-run", *args])) == 2
    assert capsys.readouterr().err.startswith("refused: ")


RAISED = [["--cap-month", "1000", "--cap-total", "1000", "--warn-month", "1000"], ["--warn-month", "80"]]


@pytest.mark.parametrize("flags", RAISED)
@pytest.mark.parametrize("way", ["--dry-run", "--print-script"])
def test_no_flag_raises_the_owners_limits(known_release, capsys, flags, way):
    args = ["--round", "january-a1", "--tag", "v0.12.11", *money(month="64", total="70"), *flags, way]
    assert kit.command(lambda: launch.main(args)) == 2
    out = capsys.readouterr()
    assert out.out == "" and "can only be lowered" in out.err


def test_the_printed_script_holds_to_the_owners_limits_by_itself(known_release, capsys, monkeypatch):
    script = launch_script(capsys)
    edited = script.replace("'caps': {'month': 80.0, 'total': 100.0, 'warn': 75.0}",
                            "'caps': {'month': 1000.0, 'total': 1000.0, 'warn': 1000.0}")
    assert edited != script
    refused(edited, Aws(), monkeypatch, "can only be lowered")


@pytest.mark.parametrize("name", ["{}/january-a1.json", "../rounds/january-a1", "january-a1.json"])
def test_a_round_is_a_name_and_not_a_path(known_release, capsys, tmp_path, name):
    """A changed copy elsewhere would be what the money is judged on, and the host would run the committed one."""
    with open(os.path.join(kit.ROUNDS, "january-a1.json"), encoding="utf-8") as handle:
        cheap = {**json.load(handle), "instance_type": "m6i.xlarge", "extras_usd": 0}
    (tmp_path / "january-a1.json").write_text(json.dumps(cheap))
    args = ["--round", name.format(tmp_path), "--tag", "v0.12.11", "--dry-run", *money()]
    assert kit.command(lambda: launch.main(args)) == 2
    assert "is not a round" in capsys.readouterr().err


def test_a_longer_deadline_than_the_rounds_is_refused(known_release, capsys):
    base = ["--round", "january-a1", "--tag", "v0.12.11", "--dry-run", *money()]
    assert kit.command(lambda: launch.main([*base, "--hours", "19"])) == 2
    assert kit.command(lambda: launch.main([*base, "--hours", "6"])) == 2
    assert kit.command(lambda: launch.main([*base, "--hours", "9"])) == 0


def every_script(capsys, tmp_path):
    one = ["--round", "january-a1", "--launch", "20270105t1200z"]
    (tmp_path / "verified.json").write_text(json.dumps(
        {"round": "january-a1", "launch": "20270105t1200z", "objects": 0, "bytes": 0, "lacking": []}))
    return {"launch": launch_script(capsys), "watch": printed(capsys, watch.main, *one),
            "stop_after": printed(capsys, watch.main, *one, "--stop-after", "2"),
            "stop_now": printed(capsys, watch.main, *one, "--stop-now"),
            "rehearse": printed(capsys, rehearse.main, *money()),
            "rehearsal": printed(capsys, rehearse.main, "--launch", "20270105t1200z"),
            "listing": printed(capsys, collect.main, "list", *one),
            "teardown": printed(capsys, teardown.main, *one, "--from", tmp_path)}


def test_every_script_keeps_to_what_the_script_runner_takes(known_release, capsys, tmp_path):
    """Only boto3 and a few modules, `boto3.client` with a region at most, no files, and `result` as the last line."""
    for name, script in every_script(capsys, tmp_path).items():
        tree = ast.parse(script)
        imported = {alias.name for node in ast.walk(tree) if isinstance(node, ast.Import) for alias in node.names}
        assert imported == {"boto3", "datetime", "json", "math", "re", "uuid"}, name
        assert [node.module for node in ast.walk(tree) if isinstance(node, ast.ImportFrom)] == ["botocore.exceptions"]
        called = [node for node in ast.walk(tree) if isinstance(node, ast.Call)]
        assert not {node.func.id for node in called if isinstance(node.func, ast.Name)} & {
            "open", "exec", "eval", "__import__", "input"}, name
        assert not [node for node in ast.walk(tree) if isinstance(node, ast.ClassDef)], name     # refused by the runner
        assert not [node for node in called if getattr(node.func, "id", "") == "type" and len(node.args) != 1], name
        for node in called:
            if isinstance(node.func, ast.Attribute) and getattr(node.func.value, "id", "") == "boto3":
                assert node.func.attr == "client" and [word.arg for word in node.keywords] == ["region_name"], name
        assert isinstance(tree.body[-1], ast.Expr) and tree.body[-1].value.id == "result", name
        defined = {node.name for node in tree.body if isinstance(node, ast.FunctionDef)}
        assert ("end_host" in defined) == (name in ("launch", "rehearse", "stop_now")), name
        assert "aws.guard" not in script, name


def test_the_read_only_scripts_change_nothing(known_release, capsys, tmp_path, monkeypatch):
    scripts = every_script(capsys, tmp_path)
    aws = Aws()
    execute(scripts["launch"], aws, monkeypatch)
    for name in ("watch", "rehearsal", "listing"):
        aws.calls.clear()
        execute(scripts[name], aws, monkeypatch)
        assert aws.calls and set(aws.calls) <= READS, name


def test_the_launch_script_starts_one_host_with_both_failsafes(known_release, capsys, monkeypatch):
    aws = Aws(billed="9.50")
    result = execute(launch_script(capsys), aws, monkeypatch)
    assert result["launched"] is True and len(aws.live()) == 1
    request = aws.hosts[0]["request"]
    assert request["InstanceInitiatedShutdownBehavior"] == "terminate"
    assert "\nVTOP_DEADLINE_MINUTES=1020\n" in request["UserData"]      # 17 of the 18 hours
    assert "\nVTOP_GATE_MINUTES=60\n" in request["UserData"]            # the round's 45 and a margin
    assert f"SHA={TAG_COMMIT}" in request["UserData"] and f"HARNESS={HARNESS}" in request["UserData"]
    schedule = aws.schedules["vtop-kill-" + aws.hosts[0]["InstanceId"]]
    at = dt.datetime.strptime(schedule["ScheduleExpression"], "at(%Y-%m-%dT%H:%M:%S)").replace(tzinfo=UTC)
    assert abs((at - now()).total_seconds() - 18 * 3600) < 60
    bucket, = aws.results().values()
    assert bucket == {"control/armed-" + aws.hosts[0]["InstanceId"]: schedule["ScheduleExpression"].encode()}
    assert Aws.account not in "".join(aws.buckets)
    tags = guard.tags_of(aws.hosts[0])
    assert float(tags["vtop-hourly-usd"]) == pytest.approx(0.7102, abs=0.0001)


def mock_soak_levels(monkeypatch, level):
    def show(*args):
        sources = {
            TAG_COMMIT + ":crates/vtop-meta/src/command.rs": level,
            HARNESS + ":scripts/live-chaos/soak/cluster_soak.py": "FOLDING_FEATURE_LEVEL = 11",
        }
        assert args[0] == "show"
        return subprocess.CompletedProcess(args, 0 if sources[args[1]] else 1, sources[args[1]])

    monkeypatch.setattr(kit, "git", show)


@pytest.mark.parametrize("level", ["", "broken", "pub const SUPPORTED_FEATURE_LEVEL: u32 = 9;"])
def test_a_soak_requires_the_release_itself_to_support_folding(known_release, capsys, monkeypatch, level):
    mock_soak_levels(monkeypatch, level)
    args = ["--round", "soak-7d", "--tag", "v0.12.12", "--harness", HARNESS, "--print-script", *money()]
    assert kit.command(lambda: launch.main(args)) == 2
    output = capsys.readouterr()
    assert "feature level" in output.err
    assert not output.out


def test_the_week_cannot_be_shortened_or_started_without_its_smoke():
    data = kit.committed_round("soak-7d")
    assert data["gate"]["stages"] == [{"kind": "soak", "plan": "smoke"}]
    assert data["min_hours"] == data["hours"] == 176
    assert data["release_binaries"] and not data["docker"]
    stage, = data["stages"]
    assert stage["must_pass"] and stage["plan"] == "7d" and stage["minutes"] >= 7 * 24 * 60


def test_the_user_data_is_a_shell_script_with_nothing_left_to_fill_in(known_release, capsys, monkeypatch):
    mock_soak_levels(monkeypatch, "pub const SUPPORTED_FEATURE_LEVEL: u32 = 11;")
    for name in committed_rounds():
        # Test each round with an independent budget.
        aws = Aws()
        result = execute(launch_script(capsys, name=name), aws, monkeypatch)
        assert result.get("launched"), result
        text = aws.hosts[0]["request"]["UserData"]
        assert not re.search(r"@[A-Z_]+@", text) and len(text.encode()) < 16384
        assert subprocess.run(["bash", "-n"], input=text, text=True, capture_output=True).stderr == ""


def test_the_dry_script_asks_ec2_and_starts_nothing(known_release, capsys, monkeypatch):
    aws = Aws()
    result = execute(launch_script(capsys, "--dry-run"), aws, monkeypatch)
    assert result["would_launch"] is True and not aws.hosts and not aws.results() and not aws.schedules
    assert not aws.records()
    aws.refused_types = {"c6i.4xlarge"}
    told = execute(launch_script(capsys, "--dry-run"), aws, monkeypatch)
    assert told["would_launch"] is False and "explicit deny" in told["run_instances"]


def answers_nothing(real, **kwargs):
    raise error("RequestLimitExceeded", "RunInstances", "slow down")


@pytest.mark.parametrize("which", ["launch", "rehearse"])
@pytest.mark.parametrize("change, words", [
    ({"refused_types": {"c6i.4xlarge", "t3.micro"}}, "does not let you start a (c6i.4xlarge|t3.micro).*explicit deny"),
    ({"refused_roles": {"vtop-bench-host"}}, "instance profile vtop-bench-host.*may not pass.*iam:PassRole"),
    ({"fail": {"dry_run": answers_nothing}}, "did not say whether.*RequestLimitExceeded"),
    ({"fail": {"dry_run": lambda real, **kwargs: {"Instances": []}}}, "did not say whether.*as one"),
    ({}, None)])
def test_ec2_is_asked_before_anything_is_made(known_release, capsys, monkeypatch, which, change, words):
    """A refusal leaves no bucket, record, group, schedule or host behind, and a success asked first."""
    aws = Aws(ledger=which == "launch")
    before = json.dumps({name: sorted(held) for name, held in aws.buckets.items()})
    vars(aws).update(change)
    script = launch_script(capsys) if which == "launch" else printed(capsys, rehearse.main, *money(), "--new-ledger")
    told = execute(script, aws, monkeypatch)
    writes = [call for call in aws.calls if call not in READS]
    if words is None or (which == "rehearse" and "refused_roles" in change):    # a rehearsal's hosts have no role
        assert aws.live() and writes
        first = next(at for at, call in enumerate(aws.calls) if call not in READS)
        assert aws.calls[:first].count("dry_run") == (1 if which == "launch" else 2) == aws.calls.count("dry_run")
        return
    assert told["refused"].startswith("nothing was made") and re.search(words, told["refused"]), told
    assert not writes and "dry_run" in aws.calls
    assert not aws.hosts and not aws.schedules and not aws.groups
    assert json.dumps({name: sorted(held) for name, held in aws.buckets.items()}) == before


def test_the_readme_names_every_instance_type_the_kit_starts():
    types = {kit.committed_round(name)["instance_type"] for name in committed_rounds()} | {rehearse.INSTANCE_TYPE}
    with open(os.path.join(KIT, "README.md"), encoding="utf-8") as handle:
        row = next(line for line in handle if line.startswith("- Instance types."))
    assert set(re.findall(r"`([a-z]\d\w*\.\w+)`", row)) == types
    assert all(guard.hourly_usd("us-east-1", one, 8) for one in types)


def refused(script, aws, monkeypatch, words):
    before = len(aws.hosts)
    aws.calls.clear()
    result = execute(script, aws, monkeypatch)
    assert set(result) == {"refused"} and re.search(words, result["refused"]), result
    assert len(aws.hosts) == before and not aws.results() and "run_instances" not in aws.calls


def test_the_script_refuses_on_what_aws_says_at_that_moment(known_release, capsys, monkeypatch):
    script = launch_script(capsys)
    # Cost Explorer knows of more than the operator, for the month and so for the round's total.
    refused(script, Aws(billed="70.00"), monkeypatch, "over the cap|a person has to decide")
    behind = launch_script(capsys, figures=money(month="0", total="60"))
    refused(behind, Aws(billed="30.00"), monkeypatch, "over the cap")
    # Cost Explorer has no answer.
    refused(script, Aws(billed=None), monkeypatch, "no figure")
    denied = Aws()
    denied.fail["get_cost_and_usage"] = "AccessDeniedException"
    refused(script, denied, monkeypatch, "did not give the month's spend")
    # A running soak holds money; a host that nobody priced could cost anything.
    soak = Aws()
    soak.add_host({"round": "soak", "vtop-hourly-usd": "0.40", "vtop-extras-usd": "1",
                   "vtop-terminate-at": stamp(now() + dt.timedelta(hours=150))}, now())
    refused(script, soak, monkeypatch, "over the cap|a person has to decide")
    unknown = Aws()
    unknown.add_host({"Name": "somebody's"}, now())
    refused(script, unknown, monkeypatch, "worst cost is unknown")


def ended_unseen(aws, capsys, monkeypatch, hours=17):
    """A round of the kit that ran for `hours` and ended over an hour ago, so that EC2 lists nothing of it."""
    result = execute(launch_script(capsys, name="january-a2", figures=money(month="0", total="0")), aws, monkeypatch)
    assert result["launched"]
    started = now() - dt.timedelta(hours=hours + 2)
    for record in aws.records():
        aws.keep({**record, "started": stamp(started),
                  "vtop-terminate-at": stamp(started + dt.timedelta(hours=hours))})
    aws.end(aws.hosts[0], "Client.InstanceInitiatedShutdown")
    aws.forget(aws.hosts[0])
    aws.calls.clear()


def test_a_host_that_ended_out_of_sight_is_counted_from_the_ledger(known_release, capsys, monkeypatch):
    """The host is not listed, not on the bill, and the operator typed 0: only the ledger knows of it."""
    aws = Aws()
    ended_unseen(aws, capsys, monkeypatch)
    result = execute(launch_script(capsys, "--dry-run"), aws, monkeypatch)
    assert result["money"]["not_yet_billed"] == pytest.approx(cost("january-a2", 17), abs=0.02)
    assert not aws.records()[0]["ended"]                                # a dry run writes nothing
    full = launch_script(capsys, figures=money(month="50"))
    result = execute(full, aws, monkeypatch)
    assert "a person has to decide" in result["refused"] and not aws.hosts
    assert aws.records()[0]["ended"]                                    # from here on its cost no longer grows


def test_what_the_operator_counts_and_what_the_kit_counts_are_added(known_release, capsys, monkeypatch):
    aws = Aws()
    ended_unseen(aws, capsys, monkeypatch)
    result = execute(launch_script(capsys, "--dry-run", figures=money(unbilled="14.31")), aws, monkeypatch)
    assert result["money"]["not_yet_billed"] == pytest.approx(14.31 + cost("january-a2", 17), abs=0.02)


def test_a_ledger_that_is_missing_or_cannot_be_read_or_written_refuses(known_release, capsys, monkeypatch):
    refused(launch_script(capsys), Aws(ledger=False), monkeypatch, "no ledger .* last 48 hours in --unbilled")
    for operation in ("list_objects_v2", "get_object"):
        aws = Aws()
        aws.buckets[aws.ledger]["hosts/x.json"] = b"{}"
        refused(launch_script(capsys), aws, monkeypatch, "not a record of a host")
        aws.fail[operation] = "AccessDenied"
        refused(launch_script(capsys), aws, monkeypatch, "ledger of the kit's hosts could not be read")
    aws = Aws()
    aws.fail["put_object"] = "AccessDenied"
    refused(launch_script(capsys), aws, monkeypatch, "ledger of the kit's hosts could not be written")
    aws = Aws()
    aws.foreign.add(aws.ledger)                                         # a bucket of that name, in another account
    refused(launch_script(capsys), aws, monkeypatch, "could not be read .AccessDenied")


def test_an_emptied_ledger_is_not_one_without_hosts(known_release, capsys, monkeypatch):
    aws = Aws()
    ended_unseen(aws, capsys, monkeypatch)
    kept = aws.records()
    aws.buckets[aws.ledger].clear()
    aws.buckets = {aws.ledger: {}}
    refused(launch_script(capsys), aws, monkeypatch, "lost its marker.* last 48 hours in --unbilled")
    # A rehearsal does not paper over it, unless the operator says that the ledger is a new one.
    refused(printed(capsys, rehearse.main, *money()), aws, monkeypatch, "lost its marker")
    del aws.buckets[aws.ledger]
    refused(printed(capsys, rehearse.main, *money()), aws, monkeypatch, "there is no ledger")
    assert not aws.buckets
    told = execute(printed(capsys, rehearse.main, *money(), "--new-ledger"), aws, monkeypatch)
    assert "has to be in --unbilled" in told["ledger"] and len(aws.records()) == 2
    assert "leave --new-ledger out" in execute(printed(capsys, rehearse.main, *money(), "--new-ledger"), Aws(),
                                               monkeypatch)["refused"]
    # Records that are still there when the marker is not are counted again.
    aws = Aws()
    aws.keep({**kept[0], "instance": "i-gone"})
    del aws.buckets[aws.ledger]["ledger.json"]
    execute(printed(capsys, rehearse.main, *money(), "--new-ledger"), aws, monkeypatch)
    told = execute(launch_script(capsys, "--dry-run"), aws, monkeypatch)
    assert told["money"]["not_yet_billed"] == pytest.approx(cost("january-a2", 17), abs=0.02)


def in_ledger(aws, ended_hours_ago, hours=18, **changes):
    """The record of a round that ran for `hours`. EC2 has forgotten its host."""
    ended = now() - dt.timedelta(hours=ended_hours_ago)
    aws.keep({"token": f"old-{ended_hours_ago}", "run": "x", "round": "old", "launch": f"{ended:%Y%m%dt%H%Mz}",
              "region": "us-east-1", "instance": "i-gone", "started": stamp(ended - dt.timedelta(hours=hours)),
              "vtop-terminate-at": stamp(ended), "vtop-hourly-usd": "0.71", "vtop-extras-usd": "1.00", "ran": True,
              "ended": stamp(ended), "buckets": {}, "torn_down": stamp(ended), **changes})


@pytest.mark.parametrize("amount", ["NaN", "-inf", "inf"])
def test_nonfinite_bill_refuses_even_with_an_operator_figure(known_release, capsys, monkeypatch, amount):
    refused(launch_script(capsys), Aws(billed=amount), monkeypatch, "Cost Explorer")


def test_a_new_ledger_remembers_the_opening_balance(known_release, capsys, monkeypatch):
    aws = Aws(ledger=False)
    execute(printed(capsys, rehearse.main, *money(total="96"), "--new-ledger"), aws, monkeypatch)
    refused(launch_script(capsys, figures=money(total="0")), aws, monkeypatch, "--spent-total 96.00")


def test_opening_costs_and_billed_hosts_count_together(known_release, capsys, monkeypatch):
    aws = Aws(ledger=False)
    execute(printed(capsys, rehearse.main, *money(total="11"), "--new-ledger"), aws, monkeypatch)
    in_ledger(aws, 100)
    refused(launch_script(capsys, figures=money(total="14")), aws, monkeypatch, "--spent-total 24.78")


def test_opening_unbilled_cost_becomes_part_of_the_total(known_release, capsys, monkeypatch):
    aws = Aws(ledger=False)
    execute(printed(capsys, rehearse.main, *money(total="10", unbilled="7"), "--new-ledger"), aws, monkeypatch)
    script = launch_script(capsys, "--dry-run", figures=money(total="10"))
    assert execute(script, aws, monkeypatch)["money"]["not_yet_billed"] == 7
    marker = json.loads(aws.buckets[aws.ledger]["ledger.json"])
    marker["made"] = stamp(now() - dt.timedelta(hours=49))
    aws.buckets[aws.ledger]["ledger.json"] = json.dumps(marker).encode()
    refused(script, aws, monkeypatch, "--spent-total 17.00")
    aws.buckets[aws.ledger]["ledger.json"] = b"{}"
    refused(script, aws, monkeypatch, "opening balance")


def test_lost_schedule_response_is_checked_after_a_conflict(known_release, capsys, monkeypatch):
    aws = Aws()

    def retry(real, **kwargs):
        real(**kwargs)
        return real(**kwargs)

    aws.fail["create_schedule"] = retry
    assert execute(launch_script(capsys), aws, monkeypatch)["launched"]
    assert len(aws.live()) == len(aws.schedules) == 1


def test_preexisting_buckets_never_belong_to_a_failed_launch(known_release, capsys, monkeypatch):
    data = {**kit.committed_round("january-a1"), "bucket_regions": ["eu-west-1"]}
    monkeypatch.setattr(kit, "committed_round", lambda name: data)
    script = launch_script(capsys)
    names = execute(script, Aws(), monkeypatch)
    remove = printed(capsys, teardown.main, "--round", "january-a1", "--launch", launch_id(script), "--empty")
    for bucket in (names["region_buckets"]["eu-west-1"], names["bucket"]):
        aws = Aws()
        aws.buckets[bucket] = {"keep": b"data"}
        result = execute(script, aws, monkeypatch)
        assert "already exists" in result["refused"] and not aws.hosts
        execute(remove, aws, monkeypatch)
        assert aws.results() == {bucket: {"keep": b"data"}}


def test_bucket_replaced_after_launch_is_not_deleted(known_release, capsys, monkeypatch):
    data = {**kit.committed_round("january-a1"), "bucket_regions": ["eu-west-1"]}
    monkeypatch.setattr(kit, "committed_round", lambda name: data)
    aws = Aws()
    aws.fail["run_instances"] = "InsufficientInstanceCapacity"
    script = launch_script(capsys)
    with pytest.raises(Exception, match="InsufficientInstanceCapacity"):
        execute(script, aws, monkeypatch)
    bucket = aws.records()[0]["buckets"]["eu-west-1"]
    aws.buckets[bucket] = {"keep": b"data"}
    aws.bucket_tags[bucket] = [{"Key": "run", "Value": "other"}]
    remove = printed(capsys, teardown.main, "--round", "january-a1", "--launch", launch_id(script), "--empty")
    assert "not this launch" in execute(remove, aws, monkeypatch)["refused"]
    assert len(aws.results()) == 2 and aws.buckets[bucket] == {"keep": b"data"}
    aws.foreign.add(bucket)
    with pytest.raises(Exception, match="AccessDenied"):
        execute(remove, aws, monkeypatch)
    assert len(aws.results()) == 2


def test_a_total_below_what_the_ledger_holds_refuses_and_names_the_ledgers_figure(known_release, capsys, monkeypatch):
    aws = Aws()
    for days in range(4, 10):
        in_ledger(aws, days * 24)
    figure = 6 * (18 * 0.71 + 1)
    script = launch_script(capsys, figures=money(total="0"))
    refused(script, aws, monkeypatch, re.escape(f"--spent-total {figure:.2f}"))
    refused(launch_script(capsys, figures=money(total=f"{figure - 0.02:.2f}")), aws, monkeypatch, "--spent-total")
    told = execute(launch_script(capsys, "--dry-run", figures=money(total=f"{figure:.2f}")), aws, monkeypatch)
    assert "over the cap" not in told.get("refused", "") and told["money"]["round_so_far"] == pytest.approx(figure)
    # Neither a host that never ran nor one of an earlier budget is in this one.
    aws = Aws()
    in_ledger(aws, 100, ran=False)
    in_ledger(aws, 200)
    script = launch_script(capsys, "--dry-run", figures=money(total="0"))
    today = re.sub('BUDGET_FROM = "[^"]+"', f'BUDGET_FROM = "{stamp(now() - dt.timedelta(hours=150))}"', script)
    assert today != script and execute(today, aws, monkeypatch)["would_launch"]


def test_the_extras_of_a_round_count_until_its_buckets_are_torn_down(known_release, capsys, monkeypatch):
    for torn_down, left in ((None, 1.0), (stamp(now()), 1.0), (stamp(now() - dt.timedelta(hours=49)), 0.0)):
        aws = Aws()
        in_ledger(aws, 200, torn_down=torn_down)
        told = execute(launch_script(capsys, "--dry-run"), aws, monkeypatch)
        assert told["money"]["not_yet_billed"] == left, torn_down


def test_a_look_into_the_wrong_region_ends_no_record_and_deletes_nothing(known_release, capsys, monkeypatch, tmp_path):
    """EC2 lists one region, and the ledger holds them all."""
    aws = Aws()
    script = launch_script(capsys)
    execute(script, aws, monkeypatch)
    record, = aws.records()
    aws.keep({**record, "started": stamp(now() - dt.timedelta(hours=1))})
    in_ledger(aws, 60, region="eu-west-1", ended=None, **{"vtop-terminate-at": stamp(now() + dt.timedelta(hours=1))})
    other = next(one for one in aws.records() if one["round"] == "old")
    # Another launch's teardown, in the region that launch is in: this one's host is not listed there.
    execute(printed(capsys, teardown.main, "--round", "old", "--launch", other["launch"], "--region", "eu-west-1",
                    "--empty"), aws, monkeypatch)
    ends = {one["round"]: one["ended"] for one in aws.records()}
    assert ends["old"] and not ends["january-a1"]
    # The launch's own commands, in the wrong region.
    bucket, held = next((name, held) for name, held in aws.results().items() if "january-a1" in name)
    (tmp_path / "verified.json").write_text(json.dumps({
        "round": "january-a1", "launch": launch_id(script), "objects": 1, "bytes": sum(map(len, held.values())),
        "lacking": []}))
    one = ["--round", "january-a1", "--launch", launch_id(script), "--region", "eu-west-1"]
    for main, args in ((teardown.main, [*one, "--from", tmp_path]), (watch.main, one), (collect.main, ["list", *one])):
        assert "again with --region us-east-1" in execute(printed(capsys, main, *args), aws, monkeypatch)["refused"]
    stop = printed(capsys, watch.main, *one, "--stop-now")
    assert "nothing was stopped" in execute(stop, aws, monkeypatch)["refused"]
    assert bucket in aws.buckets and len(aws.live()) == 1


def test_a_host_that_is_listed_live_has_not_ended_whatever_its_record_says(known_release, capsys, monkeypatch):
    aws = Aws()
    execute(launch_script(capsys, name="january-a2"), aws, monkeypatch)
    record, = aws.records()
    for wrong in ({"ended": record["started"]}, {"ended": record["started"], "ran": False}):
        aws.keep({**record, **wrong})
        assert execute(launch_script(capsys, "--dry-run"), aws, monkeypatch)["money"]["live_hosts_can_add"] > 11
        aws.billed = "79"
        assert "over the cap" in execute(launch_script(capsys), aws, monkeypatch)["refused"]    # and it has looked
        aws.billed = "0"
        assert aws.records()[0]["ended"] is None and aws.records()[0]["ran"] is True


def test_a_host_of_another_region_counts_in_full_and_late_it_takes_a_look_there(known_release, capsys, monkeypatch):
    aws = Aws()
    until = now() + dt.timedelta(hours=2)
    in_ledger(aws, 1, region="eu-west-1", ended=None, torn_down=None, **{"vtop-terminate-at": stamp(until)})
    told = execute(launch_script(capsys, "--dry-run"), aws, monkeypatch)
    assert told["money"]["not_yet_billed"] == pytest.approx((18 + 1 + 2.25) * 0.71 + 1, abs=0.02)
    late = now() - dt.timedelta(hours=1)
    in_ledger(aws, 1, region="eu-west-1", ended=None, torn_down=None, **{"vtop-terminate-at": stamp(late)})
    refused(launch_script(capsys), aws, monkeypatch, "see.* the host of old .*--region eu-west-1")


def test_an_ended_host_that_nobody_priced_refuses_until_the_figures_are_younger(known_release, capsys, monkeypatch):
    aws = Aws()
    gone = aws.add_host({"Name": "somebody's"}, now() - dt.timedelta(hours=9))
    aws.end(gone, "Client.UserInitiatedShutdown")               # and AWS has taken its tags away
    before = money(as_of=stamp(now() - dt.timedelta(minutes=30)))
    refused(launch_script(capsys, figures=before), aws, monkeypatch, "i-stub0 ended at .* in --unbilled")
    gone["StateTransitionReason"] = f"User initiated ({now() - dt.timedelta(minutes=40):%Y-%m-%d %H:%M:%S} GMT)"
    assert execute(launch_script(capsys, "--dry-run", figures=before), aws, monkeypatch)["would_launch"]
    gone["StateTransitionReason"] = ""
    refused(launch_script(capsys, figures=before), aws, monkeypatch, "does not tell.*once EC2 no longer lists it")


def test_a_host_that_ec2_does_not_list_yet_counts_in_full(known_release, capsys, monkeypatch):
    aws = Aws()
    execute(launch_script(capsys, name="january-a2"), aws, monkeypatch)
    aws.forget(aws.hosts[0])
    result = execute(launch_script(capsys, "--dry-run"), aws, monkeypatch)
    assert result["money"]["not_yet_billed"] == pytest.approx(cost("january-a2"), abs=0.02)
    assert not aws.records()[0]["ended"]


@pytest.mark.parametrize("refusal", ["InsufficientInstanceCapacity", "VcpuLimitExceeded"])   # a 500, and a 400
def test_a_launch_that_aws_turned_down_costs_nothing_and_can_be_made_again(known_release, capsys, monkeypatch, refusal):
    aws = Aws()
    aws.fail["run_instances"] = refusal
    script = launch_script(capsys)
    with pytest.raises(Exception, match=refusal):
        execute(script, aws, monkeypatch)
    aws.fail.clear()
    assert "print a new script" in execute(script, aws, monkeypatch)["refused"]
    told = execute(launch_script(capsys, "--dry-run", name="january-a2"), aws, monkeypatch)
    assert told["money"]["not_yet_billed"] == 0
    one = ["--round", "january-a1", "--launch", launch_id(script)]
    assert execute(printed(capsys, teardown.main, *one, "--empty"), aws, monkeypatch)["bucket"] == "deleted"
    assert not aws.results()


def test_a_fault_at_aws_that_leaves_open_whether_a_host_started_is_no_zero(known_release, capsys, monkeypatch):
    aws = Aws()
    aws.fail["run_instances"] = "InternalError"
    with pytest.raises(Exception, match="InternalError"):
        execute(launch_script(capsys, name="january-a2"), aws, monkeypatch)
    aws.fail.clear()
    told = execute(launch_script(capsys, "--dry-run"), aws, monkeypatch)
    assert told["money"]["not_yet_billed"] == pytest.approx(cost("january-a2"), abs=0.02)


def test_a_second_host_for_the_same_round_and_an_old_script_are_refused(known_release, capsys, monkeypatch):
    aws = Aws()
    script = launch_script(capsys)
    execute(script, aws, monkeypatch)
    assert "already has a host" in execute(script, aws, monkeypatch)["refused"]
    # Once that host has ended, too: AWS would hand the ended host back as if it had been started.
    aws.end(aws.hosts[0], "Client.InstanceInitiatedShutdown")
    assert "already run" in execute(script, aws, monkeypatch)["refused"] and not aws.live()
    old = re.sub(r"'made_at': '[^']+'", f"'made_at': '{stamp(now() - dt.timedelta(hours=3))}'", script)
    assert old != script
    refused(old, Aws(), monkeypatch, "made 3.0 h ago")


@pytest.mark.parametrize("old, new", [
    ("systemctl enable --now vtop-deadline.service", "true"),
    ("VTOP_DEADLINE_MINUTES=@DEADLINE_MINUTES@", "VTOP_DEADLINE_MINUTES="),
    ('WHY="HARD DEADLINE" IDLE=0', "X\nexit\ncat > /dev/null <<'X'"),
    ("Restart=always", "Restart=no"),
    ("StartLimitIntervalSec=0", ""),
])
def test_a_launch_without_the_on_host_deadline_is_refused(known_release, capsys, monkeypatch, old, new):
    text = kit.template()
    assert text.count(old) == 1
    monkeypatch.setattr(kit, "template", lambda: text.replace(old, new))
    refused(launch_script(capsys), Aws(), monkeypatch, "on-host deadline")


@pytest.mark.parametrize("old, new", [
    ("VTOP_GATE_MINUTES=@GATE_MINUTES@", "VTOP_GATE_MINUTES="), ("G=$(cat /etc/vtop/gate-by)", "G=99999999999")])
def test_a_launch_whose_first_boot_could_hang_unseen_is_refused(known_release, capsys, monkeypatch, old, new):
    text = kit.template()
    assert text.count(old) == 1
    monkeypatch.setattr(kit, "template", lambda: text.replace(old, new))
    refused(launch_script(capsys), Aws(), monkeypatch, "a first boot that hangs")


def test_a_launch_without_the_eventbridge_terminate_is_refused(known_release, capsys, monkeypatch):
    refused(launch_script(capsys, "--terminator-role", ""), Aws(), monkeypatch, "no role for the EventBridge")


def fault_at_aws(real, **kwargs):
    real(**kwargs)
    raise error("InternalError", "RunInstances")


def not_armed(real, **kwargs):
    if kwargs["Key"].startswith("control/armed-"):
        raise RuntimeError("AccessDenied")
    return real(**kwargs)


def lost_answer(real, **kwargs):
    real(**kwargs)
    raise RuntimeError("the connection was closed before the answer came")


@pytest.mark.parametrize("operation, failure", [
    ("create_schedule", "ConflictException"),
    ("get_schedule", lambda real, **kwargs: {**real(**kwargs), "ScheduleExpressionTimezone": "Pacific/Honolulu"}),
    ("get_schedule", lambda real, **kwargs: {**real(**kwargs), "Target": {"Input": '["i-stub0"]'}}),
    ("create_schedule", "AccessDeniedException"), ("get_schedule", "InternalServerException"),
    ("get_schedule", lambda real, **kwargs: {**real(**kwargs), "State": "DISABLED"}),
    ("put_object", not_armed), ("run_instances", lost_answer), ("run_instances", fault_at_aws)])
def test_a_host_whose_schedule_is_not_confirmed_is_terminated_at_once(known_release, capsys, monkeypatch, operation,
                                                                      failure):
    aws = Aws()
    aws.fail[operation] = failure
    script = launch_script(capsys)
    try:
        result = execute(script, aws, monkeypatch)
    except Exception:
        result = {}
    assert not result.get("launched")
    assert len(aws.hosts) == 1 and not aws.live()
    assert not any(aws.results().values()), "the host must not be told that it may start"


def test_a_host_that_cannot_be_terminated_is_named_for_a_person(known_release, capsys, monkeypatch):
    aws = Aws()
    aws.fail.update(create_schedule="AccessDeniedException", terminate_instances="UnauthorizedOperation")
    with pytest.raises(RuntimeError, match="TERMINATE BY HAND NOW.*i-stub0"):
        execute(launch_script(capsys), aws, monkeypatch)


@pytest.mark.parametrize("same_minute", [False, True])
def test_two_launches_that_both_passed_the_check_do_not_both_run(known_release, capsys, monkeypatch, same_minute):
    """The other launch's host appears between this one's check and its start."""
    aws = Aws()
    script = launch_script(capsys)

    def run_instances(real, **request):
        aws.add_host({"round": "other", "launch": launch_id(script) if same_minute else "x",
                      "vtop-hourly-usd": "0.40", "vtop-extras-usd": "1",
                      "vtop-terminate-at": stamp(now() + dt.timedelta(hours=150))}, now())
        return real(**request)

    aws.fail["run_instances"] = run_instances
    result = execute(script, aws, monkeypatch)
    assert re.search("over the cap|a person has to decide", result["refused"])
    assert [guard.tags_of(one)["round"] for one in aws.live()] == ["other"]


@pytest.mark.parametrize("known_to", ["both", "the ledger", "EC2"])
def test_two_scripts_of_one_round_at_once_do_not_leave_two_hosts(known_release, capsys, monkeypatch, known_to):
    """Both pass the first check, and both hosts fit under the caps. EC2 may not list the other one yet, and its record
    may not name its instance yet."""
    aws = Aws()
    script = launch_script(capsys)
    other = script.replace(launch_id(script), "20270105t1159z")

    def run_instances(real, **request):
        aws.fail.pop("run_instances")
        assert execute(other, aws, monkeypatch)["launched"]
        aws.calling_from = "us-east-1"
        told = real(**request)
        if known_to == "EC2":
            record, = [one for one in aws.records() if one["launch"] == "20270105t1159z"]
            aws.keep({**record, "instance": None})
        if known_to == "the ledger":
            aws.fail["describe_instances"] = lambda real, **kwargs: without_the_first(real(**kwargs))
        return told

    def without_the_first(pages):
        for page in pages:
            yield {"Reservations": [one for one in page["Reservations"]
                                    if one["Instances"][0]["InstanceId"] != "i-stub0"]}

    aws.fail["run_instances"] = run_instances
    told = execute(script, aws, monkeypatch)
    assert "another launch of january-a1 started a host at the same time" in told["refused"]
    assert [guard.tags_of(one)["launch"] for one in aws.live()] == ["20270105t1159z"]


def test_the_second_check_sees_a_host_that_only_the_ledger_knows_yet(known_release, capsys, monkeypatch):
    """The other launch has written its record, and EC2 does not list its host yet."""
    aws = Aws()

    def run_instances(real, **request):
        aws.keep({**aws.records()[0], "token": "other-x", "round": "other", "vtop-hourly-usd": "4", "ended": None})
        return real(**request)

    aws.fail["run_instances"] = run_instances
    result = execute(launch_script(capsys), aws, monkeypatch)
    assert re.search("over the cap|a person has to decide", result["refused"]) and not aws.live()


def run_twice(script, aws, monkeypatch, second_at):
    """Run the script. Just before its call of `second_at`, a second run of it goes through from start to end."""
    def first_the_other(real, **request):
        if second_at == "put_object" and not request["Key"].startswith("hosts/january-a1-"):
            return real(**request)
        aws.fail.pop(second_at)
        assert execute(script, aws, monkeypatch)["launched"]
        aws.calling_from = "us-east-1"
        return real(**request)

    aws.fail[second_at] = first_the_other
    return execute(script, aws, monkeypatch)


@pytest.mark.parametrize("bucket_fault", [False, True])
def test_one_record_belongs_to_one_run_of_a_script(known_release, capsys, monkeypatch, bucket_fault):
    """Both runs pass every check before either writes. The later one must not touch the record of the live host."""
    aws = Aws()
    if bucket_fault:                                                    # S3 may refuse a bucket that is there already
        aws.fail["create_bucket"] = lambda real, **request: (
            real(**request) if request["Bucket"] not in aws.buckets else aws.refuse("BucketAlreadyOwnedByYou"))
    assert "already run" in run_twice(launch_script(capsys), aws, monkeypatch, "put_object")["refused"]
    record, = aws.records()
    assert len(aws.live()) == 1 and record["instance"] == aws.live()[0]["InstanceId"]
    assert record["ran"] and not record["ended"] and len(aws.schedules) == 1


def test_a_record_whose_answer_was_lost_is_the_runs_own(known_release, capsys, monkeypatch):
    """The client sends such a request again, and S3 then finds the object there."""
    aws = Aws()

    def sent_twice(real, **request):
        if request.get("IfNoneMatch") == "*":
            real(**request)
        return real(**request)

    aws.fail["put_object"] = sent_twice
    assert execute(launch_script(capsys), aws, monkeypatch)["launched"] and len(aws.live()) == 1


@pytest.mark.parametrize("same_token", ["mismatch", "returns", "terminated"])
def test_a_script_that_is_run_twice_at_once_leaves_the_first_host_alone(known_release, capsys, monkeypatch, same_token):
    """The second run passes every check before the first one starts its host."""
    aws = Aws()
    aws.same_token = same_token
    script = launch_script(capsys)

    def after_the_other(real, **request):
        aws.fail.clear()
        aws.hosts.clear()
        aws.buckets = Aws().buckets                                     # as if S3 had let the second record through
        assert execute(script, aws, monkeypatch)["launched"]
        aws.hosts[0]["request"] = {**request, "UserData": "of the other run"}
        if same_token == "terminated":
            aws.end(aws.hosts[0], "Client.UserInitiatedShutdown")
        aws.calling_from = "us-east-1"
        return real(**request)

    aws.fail["run_instances"] = after_the_other
    assert "already run" in execute(script, aws, monkeypatch)["refused"]
    assert len(aws.live()) == (same_token != "terminated") and len(aws.schedules) == 1


def test_buckets_in_other_regions_are_made_listed_and_torn_down_by_the_launchs_own_name(known_release, capsys,
                                                                                         monkeypatch, tmp_path):
    aws = Aws()
    data = {**kit.committed_round("january-a1"), "bucket_regions": ["us-east-1", "eu-west-1"]}
    monkeypatch.setattr(kit, "committed_round", lambda name: data)
    script = launch_script(capsys)
    told = execute(script, aws, monkeypatch)
    names = told["region_buckets"]
    assert set(names) == {"us-east-1", "eu-west-1"} and aws.regions[names["eu-west-1"]] == "eu-west-1"
    given = re.search(r"^VTOP_REGION_BUCKETS=(\S+)$", aws.hosts[0]["request"]["UserData"], re.M).group(1)
    assert dict(one.split("=") for one in given.split(",")) == names
    aws.buckets[names["eu-west-1"]]["object"] = b"x"
    aws.buckets["vtop-bench-of-somebody-else"] = {"object": b"x"}
    # Another launch's teardown lists them, and leaves them alone. A launch nobody knows is not torn down.
    unknown = printed(capsys, teardown.main, "--round", "january-a2", "--launch", "20270105t1200z", "--empty")
    assert "no record of this launch" in execute(unknown, aws, monkeypatch)["refused"]
    in_ledger(aws, 3)
    launch_of = next(one["launch"] for one in aws.records() if one["round"] == "old")
    other = printed(capsys, teardown.main, "--round", "old", "--launch", launch_of, "--empty")
    left = execute(other, aws, monkeypatch)["left"]["buckets"]
    assert any("january-a1" in one and "eu-west-1: 1 objects" in one for one in left)
    assert set(names.values()) <= set(aws.buckets)
    aws.end(aws.hosts[0], "Client.InstanceInitiatedShutdown")
    held = aws.results()[told["bucket"]]
    (tmp_path / "verified.json").write_text(json.dumps({
        "round": "january-a1", "launch": launch_id(script), "objects": 1, "bytes": sum(map(len, held.values())),
        "lacking": []}))
    own = printed(capsys, teardown.main, "--round", "january-a1", "--launch", launch_id(script), "--from", tmp_path)
    # A ledger that names somebody else's bucket is not followed, and nothing at all is deleted.
    key, kept = next(item for item in aws.buckets[aws.ledger].items() if "january-a1" in item[0])
    wrong = json.loads(kept)
    wrong["buckets"]["eu-west-1"] = "vtop-bench-of-somebody-else"
    aws.buckets[aws.ledger][key] = json.dumps(wrong).encode()
    assert "not this launch's" in execute(own, aws, monkeypatch)["refused"] and len(aws.results()) == 4
    aws.buckets[aws.ledger][key] = kept
    done = execute(own, aws, monkeypatch)
    assert done["region_buckets"] == {"us-east-1": "deleted", "eu-west-1": "deleted"} and done["left"]["buckets"] == []
    assert set(aws.buckets) == {aws.ledger, "vtop-bench-of-somebody-else"}


def test_watch_raises_the_alarm_when_a_failsafe_or_the_gate_is_missing(known_release, capsys, monkeypatch):
    aws = Aws()
    script = launch_script(capsys)
    execute(script, aws, monkeypatch)
    look = printed(capsys, watch.main, "--round", "january-a1", "--launch", launch_id(script))
    assert execute(look, aws, monkeypatch)["alerts"] == []
    # Without the ledger, and with one that lost the record, the host is still seen: EC2 has its tags.
    held = aws.buckets.pop(aws.ledger)
    for ledger, words in ((None, "NO LEDGER"), ({"ledger.json": b"{}"}, "does not know this host")):
        if ledger is not None:
            aws.buckets[aws.ledger] = ledger
        schedules, aws.schedules = aws.schedules, {}
        told = execute(look, aws, monkeypatch)
        aws.schedules = schedules
        assert any(words in alert for alert in told["alerts"]) and told["hosts"][0]["cost_so_far_usd"] > 1
        assert any("NO EventBridge terminate" in alert for alert in told["alerts"])
    aws.buckets[aws.ledger] = held
    aws.hosts[0]["LaunchTime"] -= dt.timedelta(minutes=20)
    told = execute(look, aws, monkeypatch)
    assert "no status after 15 minutes" in told["alerts"][0] and told["console"] == "console text"
    bucket, = aws.results().values()
    bucket.update({"out/status.txt": b"GATE start\n", "spool/run/spool.csv": b"head\none\ntwo\n"})
    aws.hosts[0]["LaunchTime"] -= dt.timedelta(minutes=60)
    aws.schedules.clear()
    told = execute(look, aws, monkeypatch)
    assert any("NO EventBridge terminate" in alert for alert in told["alerts"])
    assert any("no GATE PASS" in alert for alert in told["alerts"]) and told["rows"] == {"spool/run/spool.csv": 2}


def test_stop_now_ends_the_host_and_its_schedule_and_stop_after_leaves_a_number(known_release, capsys, monkeypatch):
    aws = Aws()
    script = launch_script(capsys)
    execute(script, aws, monkeypatch)
    one = ["--round", "january-a1", "--launch", launch_id(script)]
    execute(printed(capsys, watch.main, *one, "--stop-after", "2"), aws, monkeypatch)
    assert next(iter(aws.results().values()))["control/stop-after"] == b"2"
    assert execute(printed(capsys, watch.main, *one, "--stop-now"), aws, monkeypatch) == {"i-stub0": "shutting-down"}
    assert not aws.live() and not aws.schedules


def test_a_stop_can_be_given_with_the_launch_and_is_there_before_the_host_may_start(known_release, capsys,
                                                                                    monkeypatch):
    aws = Aws()
    script = launch_script(capsys, "--stop-after", "2")
    held = []

    def armed(real, **kwargs):
        if kwargs["Key"].startswith("control/armed-"):
            held.append(dict(aws.buckets[kwargs["Bucket"]]))
        return real(**kwargs)

    aws.fail["put_object"] = armed
    told = execute(script, aws, monkeypatch)
    assert told["launched"] and told["stop_after"] == 2 and held == [{"control/stop-after": b"2"}]
    # A stop that could not be written is not a round that runs on: the host goes.
    aws = Aws()
    aws.fail["put_object"] = lambda real, **kwargs: (
        aws.refuse("AccessDenied") if kwargs["Key"] == "control/stop-after" else real(**kwargs))
    with pytest.raises(Exception, match="AccessDenied"):
        execute(script, aws, monkeypatch)
    assert len(aws.hosts) == 1 and not aws.live()
    for stage in ("0", str(len(kit.committed_round("january-a1")["stages"]) + 1)):
        assert kit.command(lambda stage=stage: launch.main([
            "--round", "january-a1", "--tag", "v0.12.14", "--harness", HARNESS, *money(), "--print-script",
            "--stop-after", stage])) == 2
        assert "january-a1 has the stages 1 to" in capsys.readouterr().err


def test_the_rehearsal_boots_the_same_failsafe_lines_and_judges_reason_and_time(known_release, capsys, monkeypatch):
    aws = Aws(ledger=False)
    script = printed(capsys, rehearse.main, *money(), "--new-ledger")
    told = execute(script, aws, monkeypatch)
    assert "new" in told["ledger"] and len(aws.records()) == 2          # the ledger the first launch needs
    onhost, schedule = aws.hosts
    assert set(told["hosts"]) == {"onhost", "schedule"} and len(aws.schedules) == 2
    full = kit.template()
    for one, minutes in ((onhost, 5), (schedule, 119)):
        text = one["request"]["UserData"].replace(f"DEADLINE_MINUTES={minutes}\n",
                                                  "DEADLINE_MINUTES=@DEADLINE_MINUTES@\n")
        text = text.replace("GATE_MINUTES=180\n", "GATE_MINUTES=@GATE_MINUTES@\n")
        assert full.startswith(text) and "systemctl enable --now vtop-deadline.service" in text
    judge = printed(capsys, rehearse.main, "--launch", launch_id(script))
    assert execute(judge, aws, monkeypatch)["passed"] is False      # both still run
    # Looked at 16 minutes after the start. AWS tells no time for the host that ended by itself.
    onhost["LaunchTime"] = schedule["LaunchTime"] = now() - dt.timedelta(minutes=16)
    aws.end(onhost, "Client.InstanceInitiatedShutdown")
    aws.end(schedule, "Client.UserInitiatedShutdown", minutes=9)
    told = execute(judge, aws, monkeypatch)
    assert told["passed"] is True and "no time" in told["onhost"]["note"]
    onhost["StateReason"] = {"Code": "Client.UserInitiatedShutdown"}    # somebody ended it, not the deadline
    assert execute(judge, aws, monkeypatch)["passed"] is False
    aws.end(onhost, "Client.InstanceInitiatedShutdown")
    onhost["StateTransitionReason"] = f"({onhost['LaunchTime'] + dt.timedelta(minutes=1):%Y-%m-%d %H:%M:%S} GMT)"
    assert execute(judge, aws, monkeypatch)["passed"] is False          # a boot that failed, not the deadline
    # Looked at too late: that proves nothing, and the answer says so.
    onhost["LaunchTime"] = now() - dt.timedelta(minutes=40)
    aws.end(onhost, "Client.InstanceInitiatedShutdown")
    told = execute(judge, aws, monkeypatch)
    assert told["passed"] is False and "rehearse again" in told["onhost"]["note"]


# ---------------------------------------------------------------- the queue, for real

RUN_PY = r'''
import argparse, csv, json, os, shutil, sys
parser = argparse.ArgumentParser()
for name in ("--plan", "--host-class", "--tools", "--run-id", "--resume", "--budget-minutes"):
    parser.add_argument(name)
args = parser.parse_args()
here = os.path.dirname(os.path.abspath(__file__))
kind = os.path.basename(here).split("_")[0]
run = args.resume or args.run_id
lab = os.environ["LAB"]
with open(lab + "/calls", "a") as handle:
    handle.write(json.dumps({"kind": kind, "ref": os.environ.get("VTOP_ENGINE_REF"), **vars(args)}) + "\n")
plans = json.load(open(lab + "/behave.json")).get(run, [{}])
seen = sum(1 for line in open(lab + "/calls") if '"%s"' % run in line) - 1
todo = plans[min(seen, len(plans) - 1)]
target = os.path.join(here, "results", run)
rows = [todo.get("status", "ok")] * todo.get("rows", 1) + ["ok"] * todo.get("and_ok", 0)
if kind in ("archive", "spool"):
    sys.path.insert(0, os.environ["REAL_BENCHMARKS"])
    from compare_common import checker, kinds, row_evidence
    names = kinds.get(kind).key
if not todo.get("refuse"):
    os.makedirs(target + "/logs", exist_ok=True)
    open(target + "/logs/tool.log", "w").write("log")
    open(target + "/environment.json", "w").write(json.dumps({"stored_records": 1}))
if rows and not todo.get("refuse"):
    with open("%s/%s.csv" % (target, kind), "w") as handle:
        if kind in ("archive", "spool"):
            table = csv.DictWriter(handle, [*names, "status", "note", "evidence_sha256"], lineterminator="\n")
            table.writeheader()
            for number, status in enumerate(rows, 1):
                row = {name: "smoke" for name in names} | {"repetition": str(number), "status": status}
                where = row_evidence.folder(target, [row[name] for name in names])
                os.makedirs(where + "/snap-1", exist_ok=True)
                open(where + "/snap-1/big", "w").write("a store snapshot")
                if not todo.get("no_evidence"):
                    snapshot = checker.Snapshot({"a.gz": b"t-0"}, {}, [])
                    row["evidence_sha256"], *_ = row_evidence.write_ids(
                        where, snapshot, checker.check(snapshot, [0], "t"), tag="t", is_metadata=lambda key: False)
                table.writerow(row)
        else:
            handle.write("cell,status,note\n" + "".join("smoke,%s,\n" % status for status in rows))
sys.exit(todo.get("exit", 0))
'''

SOAK = r'''#!/usr/bin/env bash
echo "$*" >> "$LAB/soaks"
mkdir -p "$4/work/logs" "$4/work/nodes"
echo log > "$4/work/logs/n1.log"; echo data > "$4/work/nodes/segment"; echo e > "$4/events.jsonl"
[ "$3" = "$SOAK_REFUSES" ] && exit 2
echo "PASS" > "$4/verdict.txt"
[ "$3" != "$SOAK_FAILS" ]
'''


def queue_processes(queue):
    """The pids of a queue's process group and of all it started. `timeout` gives what it runs a group of its own, and
    the queue's uploader outlives a queue that is killed."""
    listed = subprocess.run(["ps", "-ax", "-o", "pid=,ppid=,pgid="], capture_output=True, text=True, check=True).stdout
    table = [tuple(map(int, line.split())) for line in listed.splitlines()]
    found, more = set(), {pid for pid, _, group in table if group == queue}
    while more:
        found |= more
        more = {pid for pid, parent, _ in table if parent in found} - found
    return found


def alive(pid):
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    return True


class Lab:
    """A host in a directory: the checkout, /etc/vtop, /opt/vtop, /data, a bucket, and stubs of systemctl and docker."""

    def __init__(self, path):
        self.path = path
        self.repo, self.bucket, self.root = path / "repo", path / "bucket", path / "opt"
        for name in ("repo/benchmarks", "bucket/control", "opt", "etc", "bin", "data/release/v0.13.0-rc.1", "tmp"):
            (path / name).mkdir(parents=True)
        (self.repo / "benchmarks/aws").symlink_to(KIT)
        for kind in ("archive", "spool"):
            directory = self.repo / f"benchmarks/{kind}_compare"
            (directory / "results/an-earlier-run").mkdir(parents=True)
            (directory / "results/an-earlier-run/x.csv").write_text("committed long ago")
            (directory / "run.py").write_text(RUN_PY)
        soak = self.repo / "scripts/live-chaos/soak/cluster-soak.sh"
        soak.parent.mkdir(parents=True)
        self.script(soak, SOAK)
        self.script(path / "bin/systemctl", '#!/bin/sh\necho "$*" >> "$LAB/systemctl"\n'
                    '[ "$1" != is-active ] || exit "${DEADLINE_SERVICE:-0}"\n')
        self.script(path / "bin/docker", "#!/bin/sh\nexit 0\n")
        shutil.copy(os.path.join(KIT, "sync.py"), self.root / "sync.py")
        (self.bucket / "control/armed-i-1").write_text("at(2027-01-06T06:00:00)")
        self.behave({})
        self.clock(boot=0, left=600)

    @staticmethod
    def script(path, text):
        path.write_text(text)
        path.chmod(0o755)

    def clock(self, boot, left):
        """`boot` minutes since the first boot, `left` minutes to the deadline."""
        (self.path / "etc/boot").write_text(str(int(time.time()) - boot * 60))
        (self.path / "etc/deadline").write_text(str(int(time.time()) + left * 60 + 30))

    def behave(self, runs):
        """{run id: [what each call of run.py does]}; the last one repeats."""
        (self.path / "behave.json").write_text(json.dumps(runs))

    def run(self, data=None, tag="v0.12.11", args=(), seconds=90, cut_at=None, **env):
        """Run the queue to its end. `subprocess.TimeoutExpired` after `seconds`, or once the file `cut_at` is there."""
        (self.root / "r.json").write_text(json.dumps(data or a_round()))
        command = ["bash", os.path.join(KIT, "queue.sh"), *args]
        env = {
            "PATH": f"{self.path}/bin:{os.path.dirname(sys.executable)}:{os.environ['PATH']}", "LAB": str(self.path),
            "REAL_BENCHMARKS": kit.BENCH,
            "HOME": str(self.path), "TAG": tag, "ROUND": "r", "INSTANCE": "i-1", "BUCKET": str(self.bucket),
            "VTOP_KIT_ROOT": str(self.root), "VTOP_KIT_ETC": str(self.path / "etc"), "VTOP_KIT_REPO": str(self.repo),
            "VTOP_KIT_DATA": str(self.path / "data"), "VTOP_KIT_TMP": str(self.path / "tmp"), "VTOP_KIT_TICK": "0.2",
            "COPYFILE_DISABLE": "1", "SOAK_FAILS": "", "SOAK_REFUSES": "-", **env}
        with subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
                              start_new_session=True, env=env) as queue:
            self.queue = queue.pid
            try:
                deadline = time.monotonic() + seconds
                while cut_at and queue.poll() is None and time.monotonic() < deadline:
                    if cut_at.exists():
                        raise subprocess.TimeoutExpired(command, seconds)
                    time.sleep(0.05)
                _, stderr = queue.communicate(timeout=seconds)
            finally:                                  # else what is left of a hung queue runs until its deadline
                for pid in queue_processes(queue.pid):
                    with contextlib.suppress(OSError):
                        os.kill(pid, signal.SIGKILL)
        self.status = (self.root / "out/status.txt").read_text()
        powered_off = "poweroff" in (self.path / "systemctl").read_text().split()
        assert powered_off, f"the host was left running: {self.status}\n{stderr}"
        return queue.returncode

    def calls(self):
        path = self.path / "calls"
        return [json.loads(line) for line in path.read_text().splitlines()] if path.exists() else []

    def stages(self):
        """The runs started, the gate's left out."""
        return [call["run_id"] or f"resume {call['resume']}" for call in self.calls() if call["plan"] != "smoke"]

    def uploaded(self):
        return sorted(str(path.relative_to(self.bucket)) for path in self.bucket.rglob("*") if path.is_file())


@pytest.fixture
def lab(tmp_path):
    return Lab(tmp_path)


def test_a_queue_that_hangs_leaves_no_process_behind(lab):
    """Killing the queue alone left its uploader running, on a developer's machine for hours."""
    (lab.repo / "benchmarks/spool_compare/run.py").write_text(
        "import os, time\nhung = os.environ['LAB'] + '/hung'\nopen(hung + '.new', 'w').write(str(os.getpid()))\n"
        "os.rename(hung + '.new', hung)\ntime.sleep(60)\n")
    with pytest.raises(subprocess.TimeoutExpired):
        lab.run(cut_at=lab.path / "hung")
    hung = int((lab.path / "hung").read_text())
    until = time.monotonic() + 10
    while (left := queue_processes(lab.queue) | {pid for pid in (hung,) if alive(pid)}) and time.monotonic() < until:
        time.sleep(0.1)
    assert not left


def test_the_queue_runs_its_stages_in_order_and_uploads_every_run(lab):
    assert lab.run() == 0
    assert lab.stages() == ["spool-v01211-one", "archive-v01211-two"]
    assert [call["plan"] for call in lab.calls()] == ["smoke", "p1", "p2"]
    assert lab.calls()[0]["tools"] == "vtop" and lab.calls()[1]["host_class"] == "dedicated"
    assert {call["ref"] for call in lab.calls()} == {"v0.12.11"}      # the engine that every run records
    assert "GATE PASS" in lab.status and lab.status.rstrip().endswith("QUEUE END: queue complete")
    uploaded = lab.uploaded()
    for name in ("out/status.txt", "out/spool-v01211-one.tgz", "out/spool-v01211-one.sha256",
                 "spool/spool-v01211-one/spool.csv", "archive/archive-v01211-two/environment.json"):
        assert name in uploaded
    assert not any("snap-" in name or "earlier" in name for name in uploaded)
    assert (lab.bucket / "out/status.txt").read_text() == lab.status      # the last line reached the bucket too


@pytest.mark.parametrize("behaviour", [{"status": "failed"}, {"exit": 2}, {"rows": 0}, {"refuse": True, "exit": 2}])
def test_a_failing_gate_ends_the_queue(lab, behaviour):
    lab.behave({"archive-v01211-gate": [behaviour]})
    assert lab.run() != 0
    assert "GATE FAILED" in lab.status and "GATE PASS" not in lab.status and lab.stages() == []
    assert "GATE FAILED" in (lab.bucket / "out/status.txt").read_text()


@pytest.mark.parametrize("behaviour", [{"rows": 0, "exit": 1}, {"refuse": True, "exit": 2}])
def test_a_gate_whose_set_up_failed_once_is_tried_again(lab, behaviour):
    """A download that failed during the builds would otherwise end a launch that can be made only once."""
    lab.behave({"archive-v01211-gate": [behaviour, {}]})
    assert lab.run() == 0
    assert "GATE archive-v01211-gate ended before its first row: once more" in lab.status and "GATE PASS" in lab.status
    assert [call["run_id"] for call in lab.calls()].count("archive-v01211-gate") == 2


@pytest.mark.parametrize("behaviour", [{"status": "failed"}, {"rows": 1, "exit": 1}])
def test_a_gate_with_a_row_is_not_tried_again(lab, behaviour):
    lab.behave({"archive-v01211-gate": [behaviour, {}]})
    assert lab.run() != 0
    assert "once more" not in lab.status and "GATE FAILED" in lab.status
    assert [call["run_id"] for call in lab.calls()].count("archive-v01211-gate") == 1


def test_a_gate_that_is_not_reached_in_time_ends_the_queue(lab):
    lab.clock(boot=46, left=600)
    assert lab.run() != 0
    assert "GATE FAILED: over 45 minutes" in lab.status and lab.calls() == []


def test_a_passed_deadline_stops_the_queue(lab):
    lab.clock(boot=0, left=-1)
    assert lab.run() != 0
    assert "DEADLINE" in lab.status and lab.stages() == []


def test_a_stage_that_does_not_fit_is_skipped_and_a_shorter_one_still_runs(lab):
    lab.clock(boot=0, left=100)
    stages = [{**a_round()["stages"][0], "minutes": 90}, a_round()["stages"][1]]
    assert lab.run(a_round(stages=stages)) != 0
    assert "SKIP spool-v01211-one" in lab.status and lab.stages() == ["archive-v01211-two"]
    assert lab.status.rstrip().endswith("QUEUE END: queue ended, 1 stages skipped: spool-v01211-one")


@pytest.mark.parametrize("behaviour, again", [
    ({"rows": 0, "exit": 1}, "resume spool-v01211-one"), ({"refuse": True, "exit": 2}, "spool-v01211-one")])
def test_a_stage_whose_first_try_gave_no_row_is_tried_again(lab, behaviour, again):
    """One download that failed before the first row, with the run's directory made or not."""
    lab.behave({"spool-v01211-one": [behaviour, {}]})
    assert lab.run() == 0
    assert lab.stages() == ["spool-v01211-one", again, "archive-v01211-two"]
    assert "NO RESULT" not in lab.status and lab.status.rstrip().endswith("QUEUE END: queue complete")


@pytest.mark.parametrize("behaviour, tries", [
    ({"rows": 0}, 1), ({"rows": 0, "exit": 1}, 2), ({"refuse": True, "exit": 2}, 2),
    ({"status": "failed", "rows": 30}, 1), ({"status": "refused", "rows": 30}, 1)])
def test_a_stage_without_a_result_does_not_cancel_the_next_one_and_is_named(lab, behaviour, tries):
    """The next stage may be another harness on another source."""
    lab.behave({"spool-v01211-one": [behaviour]})
    assert lab.run() != 0
    assert len(lab.stages()) == tries + 1 and lab.stages()[-1] == "archive-v01211-two"
    assert "NO RESULT: spool-v01211-one has" in lab.status
    assert lab.status.rstrip().endswith("QUEUE END: queue ended, without a row that is ok: spool-v01211-one")
    assert ("out/spool-v01211-one.tgz" in lab.uploaded()) == ("refuse" not in behaviour)


def test_a_stop_that_was_asked_for_does_not_hide_a_stage_without_a_result(lab):
    lab.behave({"spool-v01211-one": [{"status": "failed"}]})
    (lab.bucket / "control/stop-after").write_text("1")
    assert lab.run() != 0
    assert lab.status.rstrip().endswith("as asked: stop-after=1, without a row that is ok: spool-v01211-one")


SHORT, LONG = (192, 114, 36), (192, 114, 36, 438, 138)                   # stages, in minutes


@pytest.mark.parametrize("planned, ran, left, stop, limit", [
    (SHORT, 0, 375, None, 231),                                   # 192 and a fifth
    (SHORT, 0, 460, None, 280), (LONG, 0, 460, 3, 280),           # all but 114, 36, 20 to start and 10 to wrap up
    (SHORT, 1, 295, None, 229),                                   # not 137 with 158 left over for a stage of 36
    (SHORT, 1, 205, None, 139), (SHORT, 1, 203, None, 137),       # the next one needs 56 and 10
    (SHORT, 1, 200, None, 185),                                   # 137, 10 and 56 are more than there is
    (SHORT, 1, 183, None, 168), (SHORT, 1, 160, None, 145),
    (SHORT, 1, 295, 2, 280), (SHORT, 2, 295, None, 280),          # the last one wanted, and the last one
    (LONG, 1, 780, None, 138),                                    # not the 714 beside the next one alone: 438 follows
    (LONG, 1, 295, 3, 229), (LONG, 2, 480, None, 44),             # 438 does not fit, but 138 after it does
    (LONG, 2, 480, 4, 465), (LONG, 2, 200, None, 185)])           # 138 is not wanted, or does not fit either
def test_a_stage_gets_all_the_time_that_no_later_one_can_use(lab, planned, ran, left, stop, limit):
    first, second = a_round()["stages"]
    stages = [{**(first if n % 2 else second), "name": f"s{n}", "minutes": m} for n, m in enumerate(planned, 1)]
    for n, stage in enumerate(stages[:ran], 1):                          # what ran before a reboot
        (lab.root / "done").mkdir(exist_ok=True)
        (lab.root / f"done/{stage['kind']}-v01211-s{n}").touch()
    if stop:
        (lab.bucket / "control/stop-after").write_text(str(stop))
    lab.clock(boot=0, left=left)
    lab.run(a_round(stages=stages))
    call = next(call for call in lab.calls() if call["plan"] != "smoke")
    assert call["run_id"].endswith(f"-s{ran + 1}")
    assert limit - 1 <= float(call["budget_minutes"]) + 5 <= limit       # 5 of them are the run's; seconds are cut off


def test_the_time_of_a_stage_covers_both_tries_and_the_last_one_has_all_that_is_left(lab):
    lab.behave({"spool-v01211-one": [{"exit": 2}]})
    lab.clock(boot=0, left=165)
    assert lab.run() == 0
    first, again, last = (float(call["budget_minutes"]) for call in lab.calls() if call["plan"] != "smoke")
    assert 65 < again <= first <= 165 - 10 - 80 - 5                      # 80 for the other one, 5 are the run's
    assert 140 < last <= 165 - 15 - 5


@pytest.mark.parametrize("left, tries", [(100, 1), (75, 2)])
def test_a_stage_that_used_up_its_time_is_not_tried_again_while_the_next_one_fits(lab, left, tries):
    """The time is what was written down when it first started, so a reboot does not give it more."""
    lab.behave({"spool-v01211-one": [{"exit": 2}]})
    (lab.root / "spool-v01211-one.until").write_text(str(int(time.time()) + 60))
    (lab.repo / "benchmarks/spool_compare/results/spool-v01211-one").mkdir()
    lab.clock(boot=0, left=left)
    lab.run()
    told = "TIME: spool-v01211-one has used all the time it may have (planned: 60 minutes)" in lab.status
    assert told is (tries == 1)
    assert lab.stages()[:2] == ["resume spool-v01211-one", ["archive-v01211-two", "resume spool-v01211-one"][tries - 1]]


def test_the_stage_to_stop_after_is_the_last_one_and_has_all_that_is_left(lab):
    (lab.bucket / "control/stop-after").write_text("1")
    assert lab.run() == 0
    assert float(lab.calls()[-1]["budget_minutes"]) > 540


def test_an_incomplete_run_is_resumed_once_with_the_same_arguments(lab):
    lab.behave({"spool-v01211-one": [{"exit": 2}, {"rows": 3}]})
    assert lab.run() == 0
    assert lab.stages() == ["spool-v01211-one", "resume spool-v01211-one", "archive-v01211-two"]
    first, second = (call for call in lab.calls() if call["plan"] == "p1")
    assert (first["host_class"], first["tools"]) == (second["host_class"], second["tools"])


def test_a_tools_failure_is_a_result_and_the_queue_goes_on(lab):
    lab.behave({"spool-v01211-one": [{"status": "failed", "and_ok": 1}]})
    assert lab.run() == 0
    assert lab.stages() == ["spool-v01211-one", "archive-v01211-two"]


def unit(name):
    """A systemd unit or a script as the user-data writes it."""
    return re.search(rf"^cat > \S*/{re.escape(name)} <<'X'\n(.*?)^X$", kit.template(), re.M | re.S).group(1)


def test_the_notes_about_the_host_cannot_end_its_first_boot(tmp_path):
    """`head` stops reading, and under `pipefail` the writer that is cut off by it fails the whole boot."""
    line, = re.findall(r"^\{ echo.*?(lscpu .*?);", kit.template(), re.M)
    Lab.script(tmp_path / "lscpu", "#!/bin/sh\nfor n in 1 2 3 4 5 6 7 8 9; do seq 1 20000; done\n")
    done = subprocess.run(["bash", "-c", f"set -Eeuo pipefail; {line}; echo went on"], capture_output=True, text=True,
                          env={**os.environ, "PATH": f"{tmp_path}:{os.environ['PATH']}"})
    assert done.returncode == 0 and done.stdout.splitlines()[-2:] == ["25", "went on"]


def test_the_queue_outlives_a_child_killed_for_memory_and_its_service_uploads_when_it_dies():
    """systemd's default ends a service when any process in it is killed for memory. In the week-long soak a node that
    is killed is a result, not the end of the round."""
    lines = unit("vtop-queue.service").splitlines()
    assert "OOMPolicy=continue" in lines and "FailureAction=poweroff" in lines
    assert "ExecStopPost=/data/repo/benchmarks/aws/queue.sh ended" in lines
    limit = next(int(line.split("=")[1]) for line in lines if line.startswith("TimeoutStopSec="))
    assert limit > 550                                                   # the upload's own limit is shorter


@pytest.mark.parametrize("service, words", [
    ({"SERVICE_RESULT": "signal", "EXIT_CODE": "killed", "EXIT_STATUS": "KILL"}, "THE QUEUE DIED: signal killed KILL"),
    ({"SERVICE_RESULT": "success"}, "THE QUEUE WAS STOPPED")])
def test_what_a_dead_queue_left_is_uploaded_with_a_line_that_says_so(lab, service, words):
    run = lab.repo / "benchmarks/spool_compare/results/spool-v01211-one"
    run.mkdir()
    (run / "spool.csv").write_text("cell,status\nsmoke,ok\n")
    (lab.root / "runs").write_text(f"spool|{run}\n")
    (lab.root / "out").mkdir()
    (lab.root / "out/status.txt").write_text("START spool-v01211-one\n")
    (lab.path / "systemctl").write_text("poweroff")                       # systemd's doing here, not the script's
    lab.run(args=["ended"], **service)
    assert words in (lab.bucket / "out/status.txt").read_text()
    assert "spool/spool-v01211-one/spool.csv" in lab.uploaded() and lab.calls() == []


def test_a_queue_that_said_why_it_ended_is_not_called_dead(lab):
    assert lab.run() == 0
    lab.run(args=["ended"], SERVICE_RESULT="success")
    assert lab.status.rstrip().endswith("QUEUE END: queue complete")


def deadline_service(tmp_path, deadline, gate_by, passed=False, queue="active", stuck=False, seconds=6):
    """Run the on-host deadline as the user-data writes it, with its waits made short. None when the host stays up."""
    for name in ("etc", "opt/out", "opt/done", "bin"):
        (tmp_path / name).mkdir(parents=True)
    (tmp_path / "etc/deadline").write_text(str(int(time.time()) + deadline))
    (tmp_path / "etc/gate-by").write_text(str(int(time.time()) + gate_by) if gate_by is not None else "")
    if passed:
        (tmp_path / "opt/done/gate").touch()
    text = unit("vtop-deadline.sh").replace("/etc/vtop", str(tmp_path / "etc")).replace(
        "/opt/vtop", str(tmp_path / "opt")).replace("/dev/console", str(tmp_path / "console")).replace(
        "sleep 10", "sleep 0.01")
    if stuck:
        os.mkfifo(tmp_path / "console")                                   # nobody reads: a write never comes back
    Lab.script(tmp_path / "bin/systemctl",
               f'#!/bin/sh\n[ "$1" = poweroff ] && touch {tmp_path}/off\n[ "$1" = is-active ] && echo {queue}\n')
    try:
        subprocess.run(["bash", "-c", text], timeout=seconds, capture_output=True,
                       env={**os.environ, "PATH": f"{tmp_path}/bin:{os.environ['PATH']}"})
    except subprocess.TimeoutExpired:
        return None
    assert (tmp_path / "off").exists()
    told = (tmp_path / "opt/out/status.txt").read_text()
    assert stuck or (tmp_path / "console").read_text() == told
    return told


@pytest.mark.parametrize("state, words", [
    ({"deadline": -1, "gate_by": 900}, "HARD DEADLINE"),
    ({"deadline": -1, "gate_by": 900, "stuck": True}, "HARD DEADLINE"),
    ({"deadline": 900, "gate_by": -1}, "NO GATE PASS in time"),          # whatever hangs in the first boot
    ({"deadline": 900, "gate_by": None}, "NO GATE PASS in time"),
    ({"deadline": 900, "gate_by": -1, "passed": True, "queue": "inactive"}, "THE QUEUE IS NOT RUNNING"),
    ({"deadline": 900, "gate_by": -1, "passed": True}, None), ({"deadline": 900, "gate_by": 900}, None)])
def test_the_on_host_deadline_also_ends_a_hung_boot_and_a_host_without_a_queue(tmp_path, state, words):
    told = deadline_service(tmp_path, **state, seconds=60 if words else 6)      # a busy machine takes longer to end
    assert (words in (told or "")) if words else told is None


def test_a_stage_that_must_pass_stops_the_queue_when_a_row_is_not_ok(lab):
    lab.behave({"spool-v01211-one": [{"status": "failed", "and_ok": 1}]})
    first, second = a_round()["stages"]
    assert lab.run(a_round(stages=[{**first, "must_pass": True}, second])) != 0
    assert "had to pass" in lab.status and lab.stages() == ["spool-v01211-one"]
    assert "out/spool-v01211-one.tgz" in lab.uploaded()                  # what it did produce is kept


@pytest.mark.parametrize("status", [1, 3])
def test_an_assert_that_does_not_pass_is_kept_and_does_not_cancel_the_next_stage(lab, status):
    (lab.repo / "benchmarks/judge.py").write_text(f"import sys; print('judged'); sys.exit({status})")
    first, second = a_round()["stages"]
    assert lab.run(a_round(stages=[{**first, "assert": "judge"}, second])) == 0
    assert f"ASSERT spool-v01211-one judge status={status}" in lab.status
    assert lab.stages() == ["spool-v01211-one", "archive-v01211-two"]
    assert (lab.bucket / "out/spool-v01211-one.assert.txt").read_text() == "judged\n"


def test_an_assert_module_judges_the_run(lab):
    (lab.repo / "benchmarks/judge.py").write_text("import sys; print('judged', sys.argv[1]); sys.exit(1)")
    first, second = a_round()["stages"]
    assert lab.run(a_round(stages=[{**first, "assert": "judge", "must_pass": True}, second])) != 0
    assert "ASSERT spool-v01211-one judge status=1" in lab.status and lab.stages() == ["spool-v01211-one"]
    assert (lab.bucket / "out/spool-v01211-one.assert.txt").read_text().startswith("judged /")


def test_a_host_without_its_on_host_deadline_does_no_work(lab):
    assert lab.run(DEADLINE_SERVICE="3") != 0
    assert "no on-host deadline" in lab.status and lab.calls() == []
    (lab.path / "etc/deadline").unlink()
    assert lab.run() != 0 and lab.calls() == []


def test_a_host_whose_eventbridge_terminate_was_not_confirmed_does_no_work(lab):
    (lab.bucket / "control/armed-i-1").rename(lab.bucket / "control/armed-i-2")      # another host's
    lab.clock(boot=16, left=600)
    assert lab.run() != 0
    assert "no EventBridge terminate was confirmed" in lab.status and lab.calls() == []


def test_stop_after_ends_the_queue_and_an_unreadable_stop_stops(lab):
    (lab.bucket / "control/stop-after").write_text("1\n")
    assert lab.run() == 0
    assert lab.stages() == ["spool-v01211-one"] and "stop-after=1" in lab.status
    (lab.bucket / "control/stop-after").write_text("please")
    assert lab.run() != 0 and lab.stages() == ["spool-v01211-one"]


@pytest.mark.parametrize("read_before", [False, True])
def test_a_stop_that_cannot_be_read_any_more_is_the_last_one_that_was(lab, read_before):
    """The launch wrote it before the host started. `read_before`: in this run of the queue, else before a reboot."""
    (lab.bucket / "control/stop-after").write_text("1")
    if not read_before:
        (lab.root / "stop-after").write_text("1\n")
    sync = lab.root / "sync.py"
    sync.rename(lab.root / "real.py")
    sync.write_text(f"""import os, subprocess, sys
root = os.path.dirname(os.path.abspath(__file__))
if sys.argv[1:] == ["get", "control/stop-after"]:
    with open(root + "/asked", "a") as handle:
        handle.write("x")
    if os.path.getsize(root + "/asked") > {int(read_before)}:
        sys.exit(1)
sys.exit(subprocess.call([sys.executable, root + "/real.py", *sys.argv[1:]]))
""")
    assert lab.run() == 0
    assert lab.stages() == ["spool-v01211-one"] and "the last answer was: stop-after=1" in lab.status
    assert lab.status.rstrip().endswith("as asked: stop-after=1")
    assert float(lab.calls()[-1]["budget_minutes"]) > 540                 # stage 2 is not wanted, so nothing is saved


def test_after_a_reboot_the_queue_goes_on_where_it_was(lab):
    (lab.bucket / "control/stop-after").write_text("1")
    assert lab.run() == 0
    (lab.bucket / "control/stop-after").unlink()
    cut_off = lab.repo / "benchmarks/archive_compare/results/archive-v01211-two"
    cut_off.mkdir()                                                      # the second stage was under way
    lab.clock(boot=300, left=60)                                         # past the gate's time, and less than the
    assert lab.run() == 0                                                # stage's own, which a resume does not need
    assert lab.stages() == ["spool-v01211-one", "resume archive-v01211-two"]
    assert [call["plan"] for call in lab.calls()].count("smoke") == 1


def test_a_bucket_that_takes_no_upload_ends_the_round_before_any_work(lab):
    """The host could read its bucket and not write to it: every stage ran, and nothing of them was saved."""
    (lab.bucket / "out").write_text("in the way, so nothing under out/ can be written")
    assert lab.run() != 0                                                # `run` asserts the power-off
    assert "NOT STARTED: nothing can be saved" in lab.status and lab.calls() == []


def test_a_bucket_that_loses_what_is_uploaded_ends_the_round_too(lab):
    sync = lab.root / "sync.py"
    sync.write_text(sync.read_text().replace("shutil.copyfile(path, target)", "pass"))
    assert lab.run() != 0
    assert "NOT STARTED: nothing can be saved" in lab.status and lab.calls() == []


def uploads_stop(lab, minutes):
    """From the second stage on the bucket takes nothing, with so many minutes to the deadline."""
    script = lab.repo / "benchmarks/archive_compare/run.py"
    script.write_text(script.read_text().replace("target = os.path", f'''if run.endswith("-two"):
    import time
    shutil.rmtree(os.environ["BUCKET"] + "/out")
    open(os.environ["BUCKET"] + "/out", "w").close()
    open(os.environ["VTOP_KIT_ETC"] + "/deadline", "w").write(str(int(time.time()) + {minutes} * 60))
target = os.path''', 1))


def test_a_failed_last_upload_is_given_up_15_minutes_before_the_deadline_and_the_host_powers_off(lab):
    uploads_stop(lab, minutes=15)
    assert lab.run() == 0
    assert lab.status.rstrip().endswith("QUEUE END: queue complete (the last upload failed 5 times)")


def test_a_failed_last_upload_is_tried_for_as_long_as_there_is_time(lab):
    """The bucket takes uploads again after ten tries."""
    uploads_stop(lab, minutes=300)

    def mend():
        status = lab.root / "out/status.txt"
        while not status.exists() or "(try 11)" not in status.read_text():
            time.sleep(0.05)
        (lab.bucket / "out").unlink()

    mending = threading.Thread(target=mend, daemon=True)
    mending.start()
    assert lab.run() == 0
    saved = (lab.bucket / "out/status.txt").read_text()
    assert "(the last upload failed 1" in saved and "out/archive-v01211-two.tgz" in lab.uploaded()


def test_a_store_snapshot_is_not_uploaded_while_the_run_that_made_it_still_goes_on(tmp_path):
    """The queue deletes snapshots after a stage, but rows are uploaded, and a deadline can fall, during one."""
    run = tmp_path / "spool-v01211-one"
    (run / "logs/snap-1").mkdir(parents=True)
    (run / "logs/snap-1/store").write_text("a store")
    (run / "spool.csv").write_text("cell")
    (tmp_path / "runs").write_text(f"spool|{run}\n")
    for mode in ("light", "all"):
        bucket = tmp_path / mode
        env = {**os.environ, "VTOP_KIT_ROOT": str(tmp_path), "BUCKET": str(bucket)}
        (tmp_path / "synced.json").unlink(missing_ok=True)
        subprocess.run([sys.executable, os.path.join(KIT, "sync.py"), mode], env=env, check=True)
        assert [path.name for path in bucket.rglob("*") if path.is_file()] == ["spool.csv"]


def bucket_list(lab):
    return [(name, (lab.bucket / name).stat().st_size) for name in lab.uploaded()]


def full_disk(lab, tool):
    """`tar` or `sha256sum` writes a part of its output for the spool stage, an upload runs, and it fails. The gate's
    run is packed."""
    lab.script(lab.path / "bin" / tool, f"""#!/bin/bash
if ! grep -qs spool-v01211-one "$LAB/opt/files"; then exec {shutil.which(tool)} "$@"; fi
if [ "$1" = -czf ]; then echo half > "$2"; else echo half; fi
python3 "$VTOP_KIT_ROOT/sync.py" all
echo "{tool}: No space left on device" >&2
exit 1
""")


@pytest.mark.parametrize("tool", ["tar", "sha256sum"])
def test_a_run_that_could_not_be_packed_is_collected_file_by_file(lab, tool):
    full_disk(lab, tool)
    (lab.bucket / "control/stop-after").write_text("1")                   # so that no later pack tidies up after it
    assert lab.run() == 0
    assert "WARNING: spool-v01211-one could not be packed" in lab.status
    names = [name for name in lab.uploaded() if name.startswith("out/") and "spool-v01211-one" in name]
    assert names == ["out/spool-v01211-one.log", "out/spool-v01211-one.whole"]
    assert not [name for name in lab.uploaded() if os.path.basename(name).startswith("new")]
    assert not list(lab.root.glob("new*"))
    needed = [key for key, _ in collect.needed(bucket_list(lab))]
    assert "spool/spool-v01211-one/spool.csv" in needed and "out/archive-v01211-gate.tgz" in needed
    assert not [key for key in needed if key.startswith("archive/")]


def again(lab):
    """A reboot after the stage was packed and before it was marked as done: the queue starts it again."""
    (lab.root / "done/spool-v01211-one").unlink()


def test_an_older_archive_is_not_taken_for_a_run_that_went_on(lab):
    """The bucket keeps what was uploaded: the second archive fails, and then a third one is good again."""
    lab.behave({"spool-v01211-one": [{"rows": 1}, {"rows": 7}, {"rows": 9}]})
    archive, own = "out/spool-v01211-one.tgz", "spool/spool-v01211-one/spool.csv"
    assert lab.run() == 0
    before = (lab.bucket / archive).read_bytes()
    assert own not in dict(collect.needed(bucket_list(lab)))

    again(lab)
    full_disk(lab, "tar")
    assert lab.run() == 0
    assert (lab.bucket / archive).read_bytes() == before                  # there still, and one row old
    assert collect.outdated(bucket_list(lab)) == {"spool-v01211-one"}
    assert own in dict(collect.needed(bucket_list(lab))) and len((lab.bucket / own).read_text().splitlines()) == 8

    again(lab)
    (lab.path / "bin/tar").unlink()
    assert lab.run() == 0
    assert collect.outdated(bucket_list(lab)) == set() and own not in dict(collect.needed(bucket_list(lab)))
    assert hashlib.sha256((lab.bucket / archive).read_bytes()).hexdigest() == (
        lab.bucket / "out/spool-v01211-one.whole").read_text().strip()


def test_an_older_archive_is_not_taken_for_a_run_that_its_host_died_in(lab):
    assert lab.run() == 0
    again(lab)
    (lab.repo / "benchmarks/spool_compare/run.py").write_text(
        "import os, time\nopen(os.environ['LAB'] + '/hung', 'w').close()\ntime.sleep(60)\n")
    with pytest.raises(subprocess.TimeoutExpired):
        lab.run(cut_at=lab.path / "hung")
    lab.run(args=["ended"], SERVICE_RESULT="signal")
    assert "out/spool-v01211-one.tgz" in lab.uploaded()
    assert "spool/spool-v01211-one/spool.csv" in dict(collect.needed(bucket_list(lab)))


def snapshots(lab):
    return sorted(str(path.relative_to(lab.repo / "benchmarks")) for path in lab.repo.rglob("snap-*"))


def test_a_store_snapshot_goes_only_after_its_evidence_is_in_the_bucket(lab):
    assert lab.run() == 0
    assert snapshots(lab) == [] and "store snapshot" not in lab.status
    run = lab.repo / "benchmarks/spool_compare/results/spool-v01211-one"
    row, = csv.DictReader((run / "spool.csv").open())
    kept = lab.bucket / "spool/spool-v01211-one" / os.path.relpath(
        row_evidence.folder(str(run), [row[name] for name in kinds.get("spool").key]), run) / row_evidence.STORED
    assert row_evidence.sha256_of(str(kept)) == row["evidence_sha256"]
    assert row_evidence.STORED in (lab.bucket / "out/spool-v01211-one.sha256").read_text()


def test_while_the_evidence_cannot_be_uploaded_no_snapshot_goes(lab):
    (lab.bucket / "spool").write_text("in the way, so nothing of a spool run can be uploaded")
    script = lab.repo / "benchmarks/archive_compare/run.py"  # with much time left the queue would keep trying
    script.write_text(script.read_text().replace("target = os.path", """if run.endswith("-two"):
    import time
    open(os.environ["VTOP_KIT_ETC"] + "/deadline", "w").write(str(int(time.time()) + 900))
target = os.path""", 1))
    lab.run()
    assert "the evidence is not uploaded, so the store snapshots of spool-v01211-one stay" in lab.status
    assert any("spool-v01211-one" in path for path in snapshots(lab))


def test_a_snapshot_that_an_earlier_upload_kept_goes_once_an_upload_worked(lab):
    script = lab.repo / "benchmarks/spool_compare/run.py"
    script.write_text(script.read_text().replace(
        "target = os.path", 'open(os.environ["BUCKET"] + "/spool", "w").close()\ntarget = os.path', 1))
    other = lab.repo / "benchmarks/archive_compare/run.py"
    other.write_text(other.read_text().replace(
        "target = os.path", 'way = os.environ["BUCKET"] + "/spool"\nif os.path.isfile(way): os.remove(way)\n'
        "target = os.path", 1))
    assert lab.run() == 0
    assert "snapshots of spool-v01211-one stay" in lab.status and snapshots(lab) == []


@pytest.mark.parametrize("status", ["ok", "failed"])
def test_a_snapshot_without_evidence_is_named_and_stays(lab, status):
    lab.behave({"spool-v01211-one": [{"status": status, "no_evidence": True}]})
    assert lab.run() != 0
    assert re.search(r"WARNING: spool-v01211-one: \S+/snap-1 stays, since nothing holds what was in it", lab.status)
    assert "NO RESULT: spool-v01211-one has 1 rows and none is ok" in lab.status  # one that says ok without evidence
    assert len(snapshots(lab)) == 1


def test_evidence_larger_than_what_was_paid_for_is_said(lab, monkeypatch):
    lab.run()
    run = lab.repo / "benchmarks/spool_compare/results/spool-v01211-one"
    where = os.path.dirname(next(iter(glob.glob(str(run / "logs/*" / row_evidence.STORED)))))
    os.makedirs(where + "/snap-2")
    monkeypatch.setattr(row_evidence, "SIZE_LIMIT_MIB", 0)
    gone, said = kit.counted_snapshots(str(run / "spool.csv"))
    assert gone == [where + "/snap-2"] and len(said) == 1 and "MiB of evidence, more than the 0 counted" in said[0]


def test_a_gate_row_without_evidence_does_not_pass(lab):
    lab.behave({"archive-v01211-gate": [{"no_evidence": True}]})
    assert lab.run() != 0
    assert "NO EVIDENCE: the row names no evidence" in lab.status and "GATE FAILED" in lab.status


def test_evidence_of_any_size_is_uploaded_after_its_row(tmp_path):
    where = tmp_path / "spool-v01211-one/logs/a-row"
    where.mkdir(parents=True)
    for name in (*row_evidence_files(), "tool.log"):
        (where / name).write_bytes(b"x" * 3_000_000)
    (tmp_path / "runs").write_text(f"spool|{tmp_path / 'spool-v01211-one'}\n")
    env = {**os.environ, "VTOP_KIT_ROOT": str(tmp_path), "BUCKET": str(tmp_path / "bucket")}
    subprocess.run([sys.executable, os.path.join(KIT, "sync.py"), "light"], env=env, check=True)
    assert {path.name for path in (tmp_path / "bucket").rglob("*") if path.is_file()} == set(row_evidence_files())


def row_evidence_files():
    return row_evidence.STORED, row_evidence.LISTS


def test_the_guard_counts_the_evidence_of_every_row(known_release, capsys, monkeypatch):
    assert guard.EVIDENCE_MIB == row_evidence.SIZE_LIMIT_MIB
    assert guard.evidence_usd(1024) == pytest.approx(8 * 2 * 0.113)
    asked = ("--round", "january-a1", "--tag", "v0.12.14", "--dry-run", *money())
    monkeypatch.setattr(kit, "evidence_rows", lambda data, commit=None: 0)
    without = json.loads(printed(capsys, launch.main, *asked))
    monkeypatch.setattr(kit, "evidence_rows", lambda data, commit=None: 10240)
    counted = json.loads(printed(capsys, launch.main, *asked))
    more = counted["money"]["this_host_worst"] - without["money"]["this_host_worst"]
    assert more == pytest.approx(guard.evidence_usd(10240), abs=0.02) and counted["evidence_rows"] == 10240


def test_the_rows_that_are_paid_for_are_the_rows_that_run():
    data = {"name": "r", "gate": {"stages": [{"kind": "spool", "plan": "smoke"}, {"kind": "soak", "plan": "smoke"}]},
            "stages": [{"kind": "archive", "plan": "jan-store-outage"}]}
    asked = 0
    for kind, name in (("spool", "smoke"), ("archive", "jan-store-outage")):
        with open(os.path.join(kit.BENCH, f"{kind}_compare/plans.json")) as handle:
            asked += len(plans.expected_keys(plans.select(json.load(handle), name), kinds.get(kind)))
    assert kit.evidence_rows(data) == asked > 12


def soak_round():
    return a_round(instance_type="m6i.xlarge", docker=False, release_binaries=True,
                   gate={"minutes": 45, "stages": [{"kind": "soak", "plan": "smoke"}]},
                   stages=[{"name": "7d", "kind": "soak", "plan": "7d", "minutes": 300, "sources": ["cluster"]}])


def test_a_soak_runs_the_release_and_keeps_only_the_logs_of_its_work_directory(lab):
    (lab.path / "data/release/v0.13.0-rc.1/SHA256SUMS").write_text("sums")
    assert kit.round_problems(soak_round(), "r") == []
    assert lab.run(soak_round(), tag="v0.13.0-rc.1") == 0
    seven = lab.path / "data/soak/soak-v0130rc1-7d"
    assert (lab.path / "soaks").read_text().splitlines()[1] == f"--release v0.13.0-rc.1 7d {seven}"
    assert (seven / "release/v0.13.0-rc.1/SHA256SUMS").exists()          # found there, so nothing is fetched again
    kept = [name for name in lab.uploaded() if name.startswith("soak/soak-v0130rc1-7d/")]
    assert [name.split("/", 2)[2] for name in kept] == ["events.jsonl", "exit_status", "verdict.txt",
                                                        "work/logs/n1.log"]
    listed = subprocess.run(["tar", "-tzf", str(lab.bucket / "out/soak-v0130rc1-7d.tgz")], capture_output=True,
                            text=True).stdout
    assert "work/logs/n1.log" in listed and "nodes" not in listed and "release" not in listed


@pytest.mark.parametrize("env", [{"SOAK_FAILS": "smoke"}, {"SOAK_REFUSES": "smoke"}])
def test_the_week_does_not_start_after_a_failed_smoke(lab, env):
    assert lab.run(soak_round(), tag="v0.13.0-rc.1", **env) != 0
    assert "GATE FAILED" in lab.status and len((lab.path / "soaks").read_text().splitlines()) == 1


def test_a_soak_cut_off_by_a_reboot_is_not_started_again(lab):
    (lab.root / "done").mkdir()
    (lab.root / "done/gate").touch()
    run = lab.path / "data/soak/soak-v0130rc1-7d"
    run.mkdir(parents=True)
    (run / "events.jsonl").write_text("{}")
    assert lab.run(soak_round(), tag="v0.13.0-rc.1") != 0
    assert "a soak cannot resume" in lab.status and not (lab.path / "soaks").exists()


# ---------------------------------------------------------------- from the bucket to the repository


@pytest.fixture
def download(lab, tmp_path):
    """The committed drain of the December round as this lab's only stage, uploaded and downloaded again."""
    run = "spool-v0127-drain"
    committed = os.path.join(kit.BENCH, "spool_compare/results", run)
    script = RUN_PY.replace('    with open("%s/%s.csv"', f'''    if run == "{run}":
        shutil.copytree("{committed}", target, dirs_exist_ok=True)
        os.remove(target + "/report.json")
        sys.exit(0)
    with open("%s/%s.csv"''')
    (lab.repo / "benchmarks/spool_compare/run.py").write_text(script)
    assert lab.run(a_round(stages=a_stage(name="drain")), tag="v0.12.7") == 0
    objects = [[name, (lab.bucket / name).stat().st_size] for name in lab.uploaded()]
    listing = tmp_path / "listing.json"
    listing.write_text(json.dumps({"round": "r", "launch": "20270105t1200z", "bucket": "b", "objects": objects,
                                   "hosts": [{"state": "terminated", "cost_usd": 9.87}]}))
    home = tmp_path / "home"
    for key, _ in collect.needed([tuple(one) for one in objects]):
        (home / key).parent.mkdir(parents=True, exist_ok=True)
        shutil.copy(lab.bucket / key, home / key)
    return lab, listing, home


def test_a_good_download_is_verified_and_names_the_sources_and_the_cost(download, capsys):
    lab, listing, home = download
    assert collect.main(["verify", str(listing), str(home)]) == 0
    out = capsys.readouterr().out
    assert "sources in its rows: file, syslog-spool" in out and "cost at most $9.87" in out
    assert "spool-v0127-drain: 32 of 32 expected rows present\n" in out
    assert json.loads((home / "verified.json").read_text())["objects"] == len(lab.uploaded())


def damage_archive(home):
    path = home / "out/spool-v0127-drain.sha256"
    text = path.read_text()
    path.write_text(("0" if text[0] != "0" else "1") + text[1:])


def cut_short(home):
    (home / "out/status.txt").write_text("")


@pytest.mark.parametrize("fault, words", [
    (lambda home: (home / "out/spool-v0127-drain.tgz").unlink(), "was not downloaded"),
    (cut_short, "and the bucket holds"), (damage_archive, "is not what the host hashed")])
def test_a_damaged_download_is_not_verified_and_cannot_be_torn_down(download, capsys, fault, words):
    _, listing, home = download
    fault(home)
    assert collect.main(["verify", str(listing), str(home)]) == 1
    assert words in capsys.readouterr().out and not (home / "verified.json").exists()
    assert kit.command(lambda: teardown.main(
        ["--round", "r", "--launch", "20270105t1200z", "--from", str(home)])) == 2


def test_a_run_without_an_archive_is_collected_file_by_file():
    objects = [(key, 1) for key in (
        "control/armed-x", "out/status.txt", "out/spool-v1-a.tgz", "spool/spool-v1-a/spool.csv",
        "spool/spool-v1-b/spool.csv", "spool/spool-v1-b/logs/x/y.log")]
    assert [key for key, _ in collect.needed(objects)] == [
        "out/status.txt", "out/spool-v1-a.tgz", "spool/spool-v1-b/spool.csv", "spool/spool-v1-b/logs/x/y.log"]


DRAIN = "spool-v0127-drain"


def left(tmp_path, runs):
    """(listing, download) of a host that left these files in its runs' directories: {run: {name: bytes}}."""
    home = tmp_path / "left"
    (home / "out").mkdir(parents=True)
    (home / "out/expected.json").write_text(json.dumps([{"run": run, "sources": ["file"]} for run in runs]))
    for run, files in runs.items():
        with tarfile.open(home / f"out/{run}.tgz", "w:gz") as archive:
            for name, body in files.items():
                member = tarfile.TarInfo(f"{run}/{name}")
                member.size = len(body)
                archive.addfile(member, io.BytesIO(body))
        (home / f"out/{run}.sha256").write_text("".join(
            f"{hashlib.sha256(body).hexdigest()}  {run}/{name}\n" for name, body in files.items()))
        whole = hashlib.sha256((home / f"out/{run}.tgz").read_bytes()).hexdigest()
        (home / f"out/{run}.whole").write_text(whole + "\n")
    return as_listed(tmp_path, home), home


def as_listed(tmp_path, home):
    """The listing of a bucket that holds exactly what was downloaded."""
    listing = tmp_path / "left.json"
    listing.write_text(json.dumps({"round": "r", "launch": "20270105t1200z", "hosts": [], "objects": [
        [str(path.relative_to(home)), path.stat().st_size] for path in home.rglob("*") if path.is_file()]}))
    return listing


def drained():
    """The files of the committed drain, which is complete."""
    committed = os.path.join(kit.BENCH, "spool_compare/results", DRAIN)
    files = {}
    for name in ("spool.csv", "environment.json"):
        with open(os.path.join(committed, name), "rb") as handle:
            files[name] = handle.read()
    return files


def cut(files, **bodies):
    """The files with others in their place; None takes one away."""
    names = {"table": "spool.csv", "environment": "environment.json"}
    files = {**files, **{names[name]: body for name, body in bodies.items()}}
    return {name: body for name, body in files.items() if body is not None}


@pytest.mark.parametrize("bodies, words", [
    (lambda table: {"table": None}, "it left no spool.csv"),
    (lambda table: {"table": None, "environment": None}, "environment.json is missing (NOT COMPLETE)"),
    (lambda table: {"environment": None}, "environment.json is missing (NOT COMPLETE)"),
    (lambda table: {"table": b""}, "its spool.csv has no row"),
    (lambda table: {"table": table.split(b"\n")[0] + b"\n"}, "its spool.csv has no row"),
    (lambda table: {"table": table[:len(table) // 2]}, "(NOT COMPLETE)"),
    (lambda table: {"table": table.split(b"\n")[0][:9]}, "its spool.csv has no row"),
    (lambda table: {"table": b"cell,note\nsmoke,x\n"}, "1 without a status"),
    (lambda table: {"table": table[:-40] + b"\xc3\n"}, "its spool.csv cannot be read"),
    (lambda table: {"table": table[:len(table) // 2] + bytes(4096)}, "(NOT COMPLETE)")])
def test_a_run_that_its_host_did_not_finish_is_named_and_the_others_are_still_read(tmp_path, capsys, bodies, words):
    whole = drained()
    files = {"logs/tool.log": b"log", **cut(whole, **bodies(whole["spool.csv"]))}
    listing, home = left(tmp_path, {"spool-v0127-a": files, DRAIN: whole})
    assert collect.main(["verify", str(listing), str(home)]) == 0
    told = capsys.readouterr().out
    first = next(line for line in told.splitlines() if line.startswith("spool-v0127-a: "))
    assert words in told and first.endswith("(NOT COMPLETE)") and "Traceback" not in told
    assert f"{DRAIN}: 32 of 32 expected rows present\n" in told
    assert "spool-v0127-a" in json.loads((home / "verified.json").read_text())["lacking"]


@pytest.mark.parametrize("run, files, words", [
    ("soak-v0130-7d", {"events.jsonl": b"{}"}, "it left no verdict (NOT COMPLETE)"),
    ("soak-v0130-7d", {"events.jsonl": b"{}", "verdict.txt": b""}, "it left no verdict (NOT COMPLETE)"),
    ("spool-v0127-a", {}, "it left no spool.csv")])
def test_a_soak_without_a_verdict_and_a_run_without_a_file_are_lacking(tmp_path, capsys, run, files, words):
    listing, home = left(tmp_path, {run: files, "soak-v0130-smoke": {"verdict.txt": b"PASS\n"}})
    assert collect.main(["verify", str(listing), str(home)]) == 0
    told = capsys.readouterr().out
    assert f"{run}: {words}" in told and "soak-v0130-smoke: PASS\n" in told
    assert json.loads((home / "verified.json").read_text())["lacking"] == [run]


def test_a_check_that_says_nothing_is_no_answer(tmp_path, capsys, monkeypatch):
    listing, home = left(tmp_path, {DRAIN: drained()})
    (tmp_path / "spool_compare").mkdir()
    (tmp_path / "spool_compare/run.py").write_text("")
    monkeypatch.setattr(kit, "BENCH", str(tmp_path))
    assert collect.main(["verify", str(listing), str(home)]) == 0
    assert f"{DRAIN}: its check printed nothing (NOT COMPLETE)" in capsys.readouterr().out


@pytest.mark.parametrize("name, spoil, words", [
    ("tgz", lambda body: b"half", "the archive cannot be read"),
    ("tgz", lambda body: body[:len(body) // 2], "the archive cannot be read"),
    ("tgz", lambda body: body[:200] + bytes(300) + body[500:], "the archive cannot be read"),
    ("sha256", lambda body: b"", "spool.csv is not what the host hashed"),
    ("whole", lambda body: b"0" * 64, "the archive is not the one that the host packed last")])
def test_an_archive_that_is_not_what_the_host_packed_is_no_incomplete_run(tmp_path, capsys, name, spoil, words):
    """All of it with the size that the bucket says, so that nothing else finds it."""
    _, home = left(tmp_path, {DRAIN: drained()})
    path = home / f"out/{DRAIN}.{name}"
    path.write_bytes(spoil(path.read_bytes()))
    if name != "whole":
        (home / f"out/{DRAIN}.whole").unlink()                            # so that the check behind it is the one asked
    assert collect.main(["verify", str(as_listed(tmp_path, home)), str(home)]) == 1
    told = capsys.readouterr().out
    assert words in told and "NOT VERIFIED" in told and not (home / "verified.json").exists()


def test_an_outdated_archive_is_named_and_the_runs_own_files_are_lacking_not_whole(tmp_path, capsys):
    _, home = left(tmp_path, {DRAIN: drained()})
    assert collect.main(["verify", str(as_listed(tmp_path, home)), str(home)]) == 0 and (home / "runs" / DRAIN).exists()
    (home / "verified.json").unlink()
    shutil.rmtree(home / "runs")
    (home / f"out/{DRAIN}.whole").write_text("")
    (home / "spool" / DRAIN).mkdir(parents=True)
    (home / "spool" / DRAIN / "spool.csv").write_text("cell\n")
    listing = as_listed(tmp_path, home)
    (home / "runs" / DRAIN).mkdir(parents=True)                           # unpacked by a check of an earlier download
    capsys.readouterr()
    assert collect.main(["verify", str(listing), str(home)]) == 0
    told = capsys.readouterr().out
    assert f"out/{DRAIN}.tgz is older than the run's own files, and is not used" in told
    assert f"spool/{DRAIN}: no archive, raw files only" in told and not (home / "runs" / DRAIN).exists()
    assert json.loads((home / "verified.json").read_text())["lacking"] == [DRAIN]
    assert f"left out {DRAIN}: raw files only" in ingest(home, tmp_path / "in").stdout


def test_a_key_cannot_leave_the_download_directory(tmp_path):
    with pytest.raises(guard.Refused, match="leaves"):
        collect.place(str(tmp_path / "in"), "out/../../x")


def test_teardown_deletes_exactly_what_was_verified(known_release, capsys, monkeypatch, tmp_path):
    aws = Aws()
    script = launch_script(capsys)
    execute(script, aws, monkeypatch)
    one = ["--round", "january-a1", "--launch", launch_id(script)]
    bucket, = aws.results().values()
    bucket["out/status.txt"] = b"done"
    size = sum(len(body) for body in bucket.values())
    (tmp_path / "verified.json").write_text(json.dumps(
        {"round": "january-a1", "launch": launch_id(script), "objects": len(bucket), "bytes": size, "lacking": []}))
    remove = printed(capsys, teardown.main, *one, "--from", tmp_path)
    assert "not terminated yet" in execute(remove, aws, monkeypatch)["refused"]
    aws.end(aws.hosts[0], "Client.InstanceInitiatedShutdown")
    bucket["out/late.txt"] = b"came after the check"
    assert "collect again" in execute(remove, aws, monkeypatch)["refused"] and aws.results()
    del bucket["out/late.txt"]
    aws.fail["describe_volumes"] = "UnauthorizedOperation"
    told = execute(remove, aws, monkeypatch)
    assert told["bucket"] == "deleted" and not aws.results() and aws.records()[0]["ended"]
    assert guard.utc(aws.records()[0]["torn_down"], "the teardown") <= now()                # its extras end with this
    assert told["left"]["volumes"] == "NOT CHECKED: UnauthorizedOperation"
    with pytest.raises(guard.Refused, match="is the download of"):
        teardown.main(["--round", "january-a2", "--launch", launch_id(script), "--from", str(tmp_path)])


def test_teardown_without_the_right_to_read_tags_knows_the_bucket_by_the_launchs_own_object(
        known_release, capsys, monkeypatch, tmp_path):
    """The operator of December 2026 had every other right. The refusal would have come after the round was paid."""
    aws = Aws()
    script = launch_script(capsys)
    execute(script, aws, monkeypatch)
    bucket, = aws.results().values()
    armed, = [key for key in bucket if key.startswith("control/armed-")]
    aws.end(aws.hosts[0], "Client.InstanceInitiatedShutdown")
    aws.fail["get_bucket_tagging"] = "AccessDenied"

    def remove():
        size = sum(len(body) for body in bucket.values())
        (tmp_path / "verified.json").write_text(json.dumps(
            {"round": "january-a1", "launch": launch_id(script), "objects": len(bucket), "bytes": size, "lacking": []}))
        return printed(capsys, teardown.main, "--round", "january-a1", "--launch", launch_id(script), "--from",
                       tmp_path)

    bucket["control/armed-i-other"] = bucket.pop(armed)
    assert "s3:GetBucketTagging" in execute(remove(), aws, monkeypatch)["refused"] and aws.results()
    bucket[armed] = bucket.pop("control/armed-i-other")
    aws.fail["get_bucket_tagging"] = "InternalError"
    with pytest.raises(Exception, match="InternalError"):
        execute(remove(), aws, monkeypatch)
    aws.fail["get_bucket_tagging"] = "AccessDenied"
    assert execute(remove(), aws, monkeypatch)["bucket"] == "deleted" and not aws.results()


def ingest(home, results, name="january-a1"):
    return subprocess.run(["bash", os.path.join(KIT, "ingest.sh"), str(home), name], capture_output=True, text=True,
                          env={**os.environ, "VTOP_KIT_RESULTS": str(results)})


def test_ingest_places_complete_runs_and_refuses_an_identifier(download, tmp_path):
    _, listing, home = download
    assert "run collect.py verify first" in ingest(home, tmp_path / "in").stderr
    collect.main(["verify", str(listing), str(home)])
    done = ingest(home, tmp_path / "in")
    placed = tmp_path / "in/spool_compare/results/spool-v0127-drain"
    assert done.returncode == 0, done.stdout + done.stderr
    assert sorted(os.listdir(placed)) == ["environment.json", "spool.csv"] and "report.json by hand" in done.stdout
    assert "left out archive-v0127-gate" in done.stdout
    # Again: what is in place stays, with the report that was written by hand. What differs is not replaced.
    (placed / "report.json").write_text("{}")
    again = ingest(home, tmp_path / "in")
    assert again.returncode == 0 and "in place already" in again.stdout and (placed / "report.json").exists()
    (placed / "spool.csv").write_text("something else")
    again = ingest(home, tmp_path / "in")
    assert again.returncode == 2 and (placed / "spool.csv").read_text() == "something else"
    assert os.listdir(placed.parent) == ["spool-v0127-drain"]
    # A run that is cut short is left out, and an identifier in what is placed fails the ingest.
    table = home / "runs/spool-v0127-drain/spool.csv"
    whole = table.read_text()
    table.write_text("\n".join(whole.splitlines()[:-1]) + "\n")
    assert "it is not complete" in ingest(home, tmp_path / "short").stdout
    table.write_text(whole)
    environment = home / "runs/spool-v0127-drain/environment.json"
    environment.write_text(environment.read_text().replace('"run_state"', '"account": "' + "12" * 6 + '", "run_state"'))
    done = ingest(home, tmp_path / "leak")
    assert done.returncode == 1 and "an account number" in done.stdout


def test_ingest_goes_on_past_a_run_that_is_in_place_and_scans_however_it_ends(download, tmp_path):
    """The first run is in place from an ingest that was cut off, the second is not, and the third breaks the ingest."""
    _, listing, home = download
    collect.main(["verify", str(listing), str(home)])
    drain = home / "runs/spool-v0127-drain"
    shutil.copytree(drain, home / "runs/spool-v0127-zdrain")
    results = tmp_path / "in"
    first = results / "spool_compare/results/spool-v0127-drain"
    first.mkdir(parents=True)
    for name in ("spool.csv", "environment.json"):
        shutil.copy(drain / name, first / name)
    done = ingest(home, results)
    assert done.returncode == 0 and (first.parent / "spool-v0127-zdrain/spool.csv").exists(), done.stdout + done.stderr
    # A failure half way must not skip the scan of what is in place by then.
    (first / "environment.json").write_text((drain / "environment.json").read_text().replace(
        '"run_state"', '"account": "' + "12" * 6 + '", "run_state"'))
    shutil.copy(first / "environment.json", drain / "environment.json")
    shutil.rmtree(first.parent / "spool-v0127-zdrain")
    done = ingest(home, results, name="no-such-round")
    assert done.returncode == 1 and "an account number" in done.stdout
    assert os.listdir(first.parent) == ["spool-v0127-drain"]


def test_ingest_names_a_run_that_has_raw_files_only(download, tmp_path):
    _, listing, home = download
    collect.main(["verify", str(listing), str(home)])
    (home / "spool/spool-v0127-other").mkdir(parents=True)
    assert "left out spool-v0127-other: raw files only" in ingest(home, tmp_path / "in").stdout


def test_a_check_that_fails_takes_the_earlier_answer_back(download, tmp_path):
    _, listing, home = download
    assert collect.main(["verify", str(listing), str(home)]) == 0
    damage_archive(home)
    assert collect.main(["verify", str(listing), str(home)]) == 1
    assert "not verified" in ingest(home, tmp_path / "in").stderr and not (tmp_path / "in").exists()


def test_verify_names_missing_stages_wrong_sources_and_an_unknown_cost(download, capsys):
    _, listing, home = download
    asked = home / "out/expected.json"
    whole = asked.read_text()
    assert json.loads(whole) == [{"run": "spool-v0127-drain", "sources": ["file"]}]
    data = json.loads(listing.read_text())

    def check(text, **changes):
        asked.write_text(text)
        changed = {**data, **changes}
        changed["objects"] = [[key, len(text) if key == "out/expected.json" else size] for key, size in data["objects"]]
        listing.write_text(json.dumps(changed))
        assert collect.main(["verify", str(listing), str(home)]) == 0
        return capsys.readouterr().out

    told = check(whole, hosts=[])
    assert "SOURCES of spool-v0127-drain: the round says file, and its rows say file, syslog-spool" in told
    assert "COST UNKNOWN" in told and "MISSING" not in told
    assert "COST UNKNOWN" in check(whole, hosts=[{"state": "running", "cost_usd": None}])
    told = check(json.dumps([{"run": "spool-v0127-drain", "sources": ["file", "syslog-spool"]},
                             {"run": "archive-v0127-correct", "sources": ["kafka"]}]))
    assert "MISSING archive-v0127-correct" in told and "SOURCES" not in told and "COST UNKNOWN" not in told
    assert "MISSING every stage" in check("")


def test_a_round_that_is_not_whole_is_torn_down_only_by_naming_what_it_lacks(download, capsys):
    """A run that is not complete (the stub's gate), one with other sources, and one that is missing."""
    _, listing, home = download
    asked, status = home / "out/expected.json", home / "out/status.txt"
    status.write_text(status.read_text() + "2027-01-05T13:00:00Z ASSERT spool-v0127-drain judge status=3\n")
    asked.write_text(json.dumps([{"run": "spool-v0127-drain", "sources": ["file"]},
                                 {"run": "archive-v0127-correct", "sources": ["kafka"]}]))
    data = json.loads(listing.read_text())
    changed = {"out/expected.json": asked.stat().st_size, "out/status.txt": status.stat().st_size}
    data["objects"] = [[key, changed.get(key, old)] for key, old in data["objects"]]
    listing.write_text(json.dumps(data))
    assert collect.main(["verify", str(listing), str(home)]) == 0
    lacking = ["archive-v0127-correct", "archive-v0127-gate", "spool-v0127-drain"]
    out = capsys.readouterr().out
    assert f"Tear it down only with --without {','.join(lacking)}" in out
    assert "ASSERT spool-v0127-drain judge status=3: read out/spool-v0127-drain.assert.txt" in out
    assert json.loads((home / "verified.json").read_text())["lacking"] == lacking
    remove = ["--round", "r", "--launch", "20270105t1200z", "--from", str(home)]
    for without in ([], ["--without", "archive-v0127-correct"], ["--without", ",".join([*lacking, "one-more"])]):
        with pytest.raises(guard.Refused, match="lacks archive-v0127-correct, archive-v0127-gate, spool-v0127-drain"):
            teardown.main([*remove, *without])
    assert teardown.main([*remove, "--without", ",".join(reversed(lacking))]) == 0
    # An answer from before this was asked says nothing about it.
    old = json.loads((home / "verified.json").read_text())
    del old["lacking"]
    (home / "verified.json").write_text(json.dumps(old))
    with pytest.raises(guard.Refused, match="run collect.py verify again"):
        teardown.main(remove)


def test_verify_says_which_stages_assert_did_not_pass(tmp_path):
    assert collect.judged_badly(str(tmp_path)) == []
    (tmp_path / "out").mkdir()
    (tmp_path / "out/status.txt").write_text(
        "2026-12-28T10:00:00Z END spool-v1-a status=0 rows=22\n2026-12-28T10:00:01Z ASSERT spool-v1-a judge status=3\n"
        "2026-12-28T11:00:01Z ASSERT archive-v1-b judge status=0\n")
    assert collect.judged_badly(str(tmp_path)) == ["ASSERT spool-v1-a judge status=3: read out/spool-v1-a.assert.txt"]


def test_the_listing_knows_the_cost_of_a_host_that_ec2_forgot(known_release, capsys, monkeypatch):
    aws = Aws()
    ended_unseen(aws, capsys, monkeypatch)
    record, = aws.records()
    script = printed(capsys, collect.main, "list", "--round", record["round"], "--launch", record["launch"])
    host, = execute(script, aws, monkeypatch)["hosts"]
    assert host["state"] == "no longer listed" and host["cost_usd"] == pytest.approx(cost("january-a2", 17), abs=0.02)


def test_figures_count_failed_rows_and_leave_them_out_of_the_medians(tmp_path, capsys):
    with open(tmp_path / "spool.csv", "w", newline="") as handle:
        writer = csv.DictWriter(handle, ["cell", "source", "system", "profile", "status", "note", "gaps",
                                         "lines_per_sec", "memory_kills"])
        writer.writeheader()
        for status, rate in (("ok", "10"), ("ok", "30"), ("failed", "999")):
            writer.writerow({"cell": "drain", "source": "file", "system": "vtop", "profile": "strong", "status": status,
                             "note": "" if status == "ok" else "killed", "gaps": "0", "lines_per_sec": rate,
                             "memory_kills": "1"})
    assert collect.main(["figures", str(tmp_path)]) == 0
    out = capsys.readouterr().out
    assert "drain file vtop strong ok 2/3" in out and "lines_per_sec=20.0 (10.0-30.0)" in out
    assert "failed: killed" in out and "memory_kills=1+1;" in out
    # Another table beside the run's own is not read.
    run = tmp_path / "spool-v1-x"
    run.mkdir()
    shutil.copy(tmp_path / "spool.csv", run / "spool.csv")
    (run / "timeline.csv").write_text("second,records\n1,2\n")
    assert collect.main(["figures", str(run)]) == 0
    assert "lines_per_sec=20.0" in capsys.readouterr().out
    shutil.copy(run / "timeline.csv", tmp_path / "timeline.csv")
    with pytest.raises(guard.Refused, match="holds 2 result tables"):
        collect.figures(str(tmp_path))


def test_figures_name_a_cell_that_answers_in_words(tmp_path, capsys):
    """A run whose kills all came before the next object says so in the column of the seconds."""
    with open(tmp_path / "spool.csv", "w", newline="") as handle:
        columns = ["cell", "system", "profile", "status", "seconds_to_first_object_after_restart"]
        writer = csv.DictWriter(handle, columns)
        writer.writeheader()
        for seconds in ("2.0", "none before the next kill", "1.0", "none before the next kill"):
            writer.writerow({"cell": "crash-K1", "system": "vtop", "profile": "strong", "status": "ok",
                             "seconds_to_first_object_after_restart": seconds})
    assert collect.main(["figures", str(tmp_path)]) == 0
    out = capsys.readouterr().out
    assert "seconds_to_first_object_after_restart=1.5 (1.0-2.0)" in out
    assert "seconds_to_first_object_after_restart: none before the next kill in 2" in out


# ---------------------------------------------------------------- nothing private in the kit


def test_the_kit_holds_no_identifier():
    own = [KIT, os.path.abspath(__file__), os.path.join(os.path.dirname(os.path.abspath(__file__)), "aws_stub.py")]
    assert kit.scan_paths(own) == []


@pytest.mark.parametrize("what, planted", [
    ("an account number", "ACCOUNT=" + "1234" * 3), ("an ARN with an account", "arn:aws:iam::" + "9" * 12 + ":role/x"),
    ("a resource id", "i-" + "0a1b2c3d" * 2 + "4"), ("a resource id", "ami-" + "0abc1234"),
    ("a resource id", "subnet-" + "0a1b2c3d" * 2 + "4"), ("a bucket name", "vtop-bench-" + "0f3a9c-dec"),
    ("a bucket name", "s3://" + "some-bucket"), ("an access key", "AKIA" + "ABCDEFGH23456789"),
    ("an email address", "someone@" + "example.com"),
    ("an IP address", "203.0." + "113.7"), ("an IP address", "172.31." + "5.9:22"),
    ("an internal host name", "ip-" + "10-0-1-2"),
    ("a home directory", "/Users/" + "someone/x")])
def test_the_scan_finds_a_planted_identifier(tmp_path, what, planted):
    copy = tmp_path / "aws"
    shutil.copytree(KIT, copy)
    assert kit.scan_paths([str(copy)]) == []
    with open(copy / "README.md", "a", encoding="utf-8") as handle:
        handle.write(f"\nsome text {planted} more text\n")
    found = kit.scan_paths([str(copy)])
    assert found and any(what in hit for hit in found)
    assert kit.main(["scan", str(copy)]) == 1


def test_the_committed_results_pass_the_scan():
    """ingest.sh scans what it places, so a name every lab writes must not stop it."""
    results = [os.path.join(kit.BENCH, f"{kind}_compare", "results") for kind in ("archive", "spool", "link", "kafka")]
    assert any(path.endswith("kills.csv") for path in glob.glob(os.path.join(results[1], "*", "*")))
    assert kit.scan_paths(results) == []


@pytest.mark.parametrize("text", ["s3://" + "bench-of-somebody/x", "s3://" + "vtop-link-notes", "x-" + "1234" * 3,
                                  "/home/" + "vtopadmin/x", "10.0." + "1.2/24", "192.169." + "1.2",
                                  "54.1." + "2.3-x"])
def test_the_exceptions_for_the_labs_cover_nothing_else(text):
    assert kit.scan(text)


def test_loopback_and_the_labs_own_addresses_are_no_identifiers():
    for text in ("127.0.0.1:9000", "0.0.0.0", "169.254.169.254", "172.18.0.4", "192.168.208.2", "1.2.3", "1.2.3.4.5"):
        assert not kit.scan(text), text


def test_the_scan_finds_a_persons_name():
    for name in kit.author_names():
        assert kit.scan(f"run by {name.upper()}, twice")
    assert len(kit.author_names()) >= 2


def test_a_scan_of_nothing_is_not_a_clean_scan(tmp_path):
    with pytest.raises(guard.Refused, match="nothing to scan"):
        kit.scan_paths([str(tmp_path / "missing")])
