"""Tests for scripts/dependabot-merge.py.

Run from the repository root:

    python3 -m unittest discover -s scripts/tests -p 'test_dependabot_merge.py'

The run is driven against FakeGitHub, an in-memory stand-in for the REST
calls the script makes, so each case states the pull requests, checks and
issues as GitHub would report them, and reads back what the run did.
"""

import datetime as dt
import importlib.util
import pathlib
import sys
import unittest

SCRIPT = pathlib.Path(__file__).resolve().parents[1] / "dependabot-merge.py"

_spec = importlib.util.spec_from_file_location("dependabot_merge", SCRIPT)
dm = importlib.util.module_from_spec(_spec)
# Registered first: dataclasses looks its module up while building the class.
sys.modules[_spec.name] = dm
_spec.loader.exec_module(dm)

NOW = dt.datetime(2026, 12, 21, 12, 0, tzinfo=dt.timezone.utc)
MAIN = "m" * 40
PUSHED = "2026-12-21T08:00:00Z"
DONE = "2026-12-21T09:00:00Z"  # three hours before NOW: settled


def check(name, conclusion="success", completed_at=DONE):
    status = "completed" if conclusion is not None else "in_progress"
    return {"name": name, "status": status, "conclusion": conclusion,
            "html_url": f"https://ci.example/{name}",
            "completed_at": completed_at if conclusion is not None else None}


def green(n=36):
    return [check(f"job {i}", "skipped" if i % 2 else "success") for i in range(n)]


class FakeGitHub:
    """The methods of dm.GitHub, over dictionaries; records every write."""

    def __init__(self):
        self.pulls = {}  # number -> pull dict, open and closed
        self.checks_by_sha = {}
        self.behind = {}  # head sha -> commits behind main
        self.commit_dates = {}
        self.pr_comments = {}  # issue or pull number -> [comment]
        self.issues = {}  # number -> issue dict
        self.next_issue = 5000
        self.merged = []
        self.labelled = []
        self.refuse_merge = None
        self.main = MAIN

    # -- set-up helpers ---------------------------------------------------
    def add_pull(self, number, title, ref="dependabot/cargo/cargo-minor-patch-abc", sha=None,
                 checks=None, behind=0, mergeable=True, draft=False, labels=()):
        sha = sha or f"{number:040d}"
        self.pulls[number] = {
            "number": number, "title": title, "state": "open", "merged": False,
            "user": {"login": dm.DEPENDABOT}, "head": {"sha": sha, "ref": ref},
            "draft": draft, "labels": [{"name": n} for n in labels], "mergeable": mergeable,
        }
        self.checks_by_sha[sha] = green() if checks is None else checks
        self.behind[sha] = behind
        self.commit_dates[sha] = PUSHED
        return sha

    def new_head(self, number, sha, checks=None):
        self.pulls[number]["head"]["sha"] = sha
        self.checks_by_sha[sha] = green() if checks is None else checks
        self.behind[sha] = 0
        self.commit_dates[sha] = "2026-12-21T10:00:00Z"

    def open_issues(self):
        return [i for i in self.issues.values() if i["state"] == "open"]

    def comments_on(self, number):
        return [c["body"] for c in self.pr_comments.get(number, [])]

    # -- the interface ----------------------------------------------------
    def default_branch_sha(self, branch):
        return self.main

    def open_dependabot_pulls(self):
        return [p for p in self.pulls.values() if p["state"] == "open"]

    def pull(self, number):
        return self.pulls[number]

    def behind_by(self, base, head):
        assert base == self.main, "compared with a main that has moved since"
        return self.behind[head]

    def checks(self, sha):
        return [dm.Check(r["name"], r["conclusion"], r["html_url"], dm._time(r["completed_at"]))
                for r in self.checks_by_sha[sha]]

    def commit_date(self, sha):
        return dm._time(self.commit_dates[sha])

    def comments(self, number):
        return list(self.pr_comments.get(number, []))

    def comment(self, number, body):
        self.pr_comments.setdefault(number, []).append(
            {"user": {"login": dm.ACTIONS_BOT}, "body": body, "created_at": "2026-12-21T11:00:00Z"})

    def add_label(self, number, label):
        self.labelled.append((number, label))
        self.pulls[number]["labels"].append({"name": label})

    def merge(self, number, sha, title):
        if self.refuse_merge:
            raise dm.ApiError(405, self.refuse_merge)
        assert self.pulls[number]["head"]["sha"] == sha, "merge not pinned to the judged head"
        self.merged.append((number, sha, title))
        self.pulls[number].update(state="closed", merged=True)
        # The squash is a new commit on main that no other head contains.
        self.main = f"{len(self.merged):040x}"
        for other in self.pulls.values():
            if other["state"] == "open":
                self.behind[other["head"]["sha"]] += 1

    def attention_issues(self):
        return [dict(i) for i in self.issues.values()]

    def create_issue(self, title, body):
        number = self.next_issue
        self.next_issue += 1
        self.issues[number] = {"number": number, "title": title, "body": body, "state": "open",
                               "labels": list(dm.ISSUE_LABELS)}
        return number

    def edit_issue(self, number, **fields):
        self.issues[number].update(fields)


def run(gh, now=NOW, dry_run=False):
    lines = []
    status = dm.Run(gh, now, dry_run, log=lines.append)()
    return status, "\n".join(lines)


class Classify(unittest.TestCase):
    def test_minor_and_patch_updates(self):
        for title, ref in [
            ("deps: bump the cargo-minor-patch group across 1 directory with 8 updates",
             "dependabot/cargo/cargo-minor-patch-e070aa672a"),
            ("ci: bump the actions-minor-patch group across 1 directory with 4 updates",
             "dependabot/github_actions/actions-minor-patch-7a7ed8d76d"),
            ("docker-compose: bump nginx from 1.31.10-alpine to 1.31.11-alpine in /benchmarks",
             "dependabot/docker_compose/benchmarks/nginx-1.31.11-alpine"),
            ("docker-compose: bump grafana/grafana from 13.3.1 to 13.4.0",
             "dependabot/docker_compose/grafana/grafana-13.4.0"),
            ("ci: bump actions/checkout from v7.0.0 to v7.0.1", "dependabot/github_actions/x"),
            ("deps: bump rand from 0.9.1 to 0.9.2", "dependabot/cargo/rand-0.9.2"),
            ("ci: bump rust-toolchain from 1.101.0 to 1.102.0 in /.github",
             "dependabot/rust_toolchain/dot-github/rust-toolchain-1.102.0"),
            ("docker: bump rust from `4b1d0c4` to `b5a6170` in /docker", "dependabot/docker/docker/rust"),
        ]:
            with self.subTest(title=title):
                ok, why = dm.classify(title, ref)
                self.assertTrue(ok, why)

    def test_updates_a_person_must_review(self):
        for title, ref, says in [
            ("deps: bump sqlx from 0.8.6 to 0.9.0", "dependabot/cargo/sqlx-0.9.0", "below 1.0"),
            ("ci: bump actions/checkout from 6.0.0 to 7.0.0", "dependabot/github_actions/x", "major"),
            ("docker: bump postgres from 17-alpine to 18-alpine", "dependabot/docker/postgres", "major"),
            ("deps: bump serde from 1.0.200 to 1.0.199", "dependabot/cargo/serde", "downgrade"),
            ("ci: bump dtolnay/rust-toolchain from 683b588c487a69d01f6c6ddf40f036ff682cc2c8 to "
             "d915a31d3cb64096b97269d1c7dd6373c82e7d31",
             "dependabot/github_actions/dtolnay/rust-toolchain-d915a31", "names no version"),
            ("deps: bump tokio and tokio-util", "dependabot/cargo/multi", "does not say"),
            ("deps: bump the cargo-major group with 2 updates", "dependabot/cargo/cargo-major-1",
             "not a minor-patch group"),
            ("docker: bump debian from bookworm-slim to trixie-slim", "dependabot/docker/debian",
             "not a version"),
        ]:
            with self.subTest(title=title):
                ok, why = dm.classify(title, ref)
                self.assertFalse(ok)
                self.assertIn(says, why)


class Runs(unittest.TestCase):
    def test_a_green_minor_update_is_merged_and_a_major_is_labelled_and_left(self):
        gh = FakeGitHub()
        minor = gh.add_pull(1050, "docker-compose: bump grafana/grafana from 13.3.1 to 13.4.0",
                            ref="dependabot/docker_compose/grafana/grafana-13.4.0")
        gh.add_pull(1070, "ci: bump actions/checkout from 6.0.0 to 7.0.0",
                    ref="dependabot/github_actions/actions/checkout-7.0.0")
        status, log = run(gh)
        self.assertEqual(status, 0, log)
        self.assertEqual(
            gh.merged,
            [(1050, minor, "docker-compose: bump grafana/grafana from 13.3.1 to 13.4.0 (#1050)")])
        self.assertEqual(gh.labelled, [(1070, dm.NEEDS_REVIEW)])
        self.assertEqual(gh.pulls[1070]["state"], "open")
        self.assertEqual(gh.open_issues(), [], "a major bump is left for a person, not reported")
        # The label is added once, not on every run.
        run(gh)
        self.assertEqual(gh.labelled, [(1070, dm.NEEDS_REVIEW)])

    def test_one_merge_makes_the_next_pull_request_wait_for_a_rebase(self):
        # Review of #1063: two pull requests green on the same main. Merging
        # the first moves main, so the second no longer contains it, and its
        # CI never ran with the first update in the tree: it is asked to
        # rebase, not merged on the main read before the first merge.
        gh = FakeGitHub()
        gh.add_pull(1, "deps: bump the cargo-minor-patch group with 1 update")
        gh.add_pull(2, "ci: bump the actions-minor-patch group with 1 update",
                    ref="dependabot/github_actions/actions-minor-patch-1")
        run(gh)
        self.assertEqual([m[0] for m in gh.merged], [1])
        self.assertEqual(gh.comments_on(2), [dm.REBASE_COMMAND])
        self.assertEqual(gh.pulls[2]["state"], "open")

    def test_pending_checks_wait(self):
        cases = {
            "a check still running": green(35) + [check("e2e smoke", None)],
            "CI not started yet": [check("cubic", "neutral")],
            "the newest check finished a minute ago": green(35) + [
                check("late", completed_at="2026-12-21T11:59:00Z")],
            "a check awaiting approval": green(35) + [check("deploy", "action_required")],
        }
        for case, checks in cases.items():
            with self.subTest(case):
                gh = FakeGitHub()
                gh.add_pull(1054, "docker-compose: bump nginx from 1.31.10-alpine to 1.31.11-alpine",
                            ref="dependabot/docker_compose/nginx", checks=checks)
                status, log = run(gh)
                self.assertEqual(status, 0)
                self.assertEqual(gh.merged, [], log)
                self.assertEqual(gh.open_issues(), [], log)
                self.assertEqual(gh.comments_on(1054), [], log)
                self.assertIn("waits:", log)

    def test_a_merge_waits_for_mergeability(self):
        gh = FakeGitHub()
        gh.add_pull(1054, "deps: bump the cargo-minor-patch group with 2 updates", mergeable=None)
        status, log = run(gh)
        self.assertEqual(gh.merged, [], log)
        self.assertIn("merges cleanly", log)

    def test_drafts_and_do_not_merge_are_left_alone(self):
        gh = FakeGitHub()
        gh.add_pull(1, "deps: bump the cargo-minor-patch group with 2 updates", draft=True)
        gh.add_pull(2, "deps: bump the cargo-minor-patch group with 2 updates",
                    labels=[dm.DO_NOT_MERGE], checks=[check("clippy", "failure")])
        run(gh)
        self.assertEqual(gh.merged, [])
        self.assertEqual(gh.open_issues(), [])
        self.assertEqual(gh.labelled, [])

    def test_a_failure_opens_one_issue_and_a_second_failure_updates_it(self):
        gh = FakeGitHub()
        gh.add_pull(1055, "deps: bump the cargo-minor-patch group across 1 directory with 8 updates",
                    sha="a" * 40,
                    checks=green(35) + [check("fmt + clippy + test + build", "failure")])
        run(gh)
        issues = gh.open_issues()
        self.assertEqual(len(issues), 1)
        issue = issues[0]
        self.assertEqual(issue["title"], "dependabot: #1055 needs attention")
        self.assertEqual(issue["labels"], ["dependencies", "ci"])
        self.assertIn("[fmt + clippy + test + build](https://ci.example/fmt + clippy + test + build): "
                      "failure", issue["body"])
        self.assertEqual(gh.merged, [])
        self.assertEqual(gh.comments_on(1055), [], "not behind main: no rebase asked")

        # The same failure on the next run: no second issue, no edit.
        _, log = run(gh)
        self.assertEqual(len(gh.issues), 1)
        self.assertIn("already says this", log)

        # A new head with another failure: the same issue, updated.
        gh.new_head(1055, "b" * 40, checks=green(35) + [check("compatibility matrix", "cancelled")])
        run(gh)
        self.assertEqual(len(gh.issues), 1)
        body = gh.issues[issue["number"]]["body"]
        self.assertIn("compatibility matrix", body)
        self.assertNotIn("fmt + clippy", body)
        self.assertIn("b" * 12, body)

    def test_a_failure_behind_main_also_asks_for_a_rebase(self):
        gh = FakeGitHub()
        gh.add_pull(1053, "ci: bump the actions-minor-patch group with 1 update", behind=3,
                    checks=green(35) + [check("mutation (gated) vtop-state", "failure")])
        run(gh)
        self.assertEqual(gh.comments_on(1053), [dm.REBASE_COMMAND])
        self.assertEqual(len(gh.open_issues()), 1)

    def test_a_conflict_asks_for_a_rebase_once_and_opens_an_issue(self):
        gh = FakeGitHub()
        gh.add_pull(1056, "ci: bump the actions-minor-patch group with 4 updates", behind=2,
                    mergeable=False)
        run(gh)
        self.assertEqual(gh.comments_on(1056), [dm.REBASE_COMMAND])
        issues = gh.open_issues()
        self.assertEqual(len(issues), 1)
        self.assertIn("merge conflict", issues[0]["body"])
        self.assertEqual(gh.merged, [])
        # The next run, same head: neither repeated.
        run(gh)
        self.assertEqual(gh.comments_on(1056), [dm.REBASE_COMMAND])
        self.assertEqual(len(gh.issues), 1)

    def test_behind_main_asks_for_a_rebase_once_per_head_and_reports_a_stall(self):
        gh = FakeGitHub()
        gh.add_pull(1054, "docker-compose: bump nginx from 1.31.10-alpine to 1.31.11-alpine",
                    ref="dependabot/docker_compose/nginx", behind=1)
        run(gh)
        self.assertEqual(gh.comments_on(1054), [dm.REBASE_COMMAND])
        self.assertEqual(gh.merged, [], "a head without current main is not merged")
        self.assertEqual(gh.open_issues(), [])
        run(gh)
        self.assertEqual(gh.comments_on(1054), [dm.REBASE_COMMAND], "asked twice for one head")
        # Dependabot has not acted in seven hours: an issue says so.
        run(gh, now=NOW + dt.timedelta(hours=7))
        self.assertEqual(len(gh.open_issues()), 1)
        self.assertIn("has not pushed a new head", gh.open_issues()[0]["body"])

    def test_a_merged_pull_request_closes_its_issue(self):
        gh = FakeGitHub()
        gh.add_pull(1055, "deps: bump the cargo-minor-patch group with 8 updates",
                    checks=green(35) + [check("clippy", "failure")])
        run(gh)
        (issue,) = gh.open_issues()
        # Fixed on a new head, which this run merges and then closes the issue.
        gh.new_head(1055, "c" * 40)
        run(gh)
        self.assertEqual([m[0] for m in gh.merged], [1055])
        self.assertEqual(gh.issues[issue["number"]]["state"], "closed")
        self.assertIn("Closing: #1055 was merged.", gh.comments_on(issue["number"]))

    def test_an_issue_is_closed_when_its_pull_request_was_merged_or_closed_elsewhere(self):
        gh = FakeGitHub()
        gh.add_pull(1050, "deps: bump the cargo-minor-patch group with 1 update",
                    checks=green(35) + [check("clippy", "failure")])
        gh.add_pull(1051, "deps: bump the cargo-minor-patch group with 1 update",
                    checks=green(35) + [check("clippy", "failure")])
        run(gh)
        self.assertEqual(len(gh.open_issues()), 2)
        gh.pulls[1050].update(state="closed", merged=True)  # merged by a person
        gh.pulls[1051].update(state="closed", merged=False)  # superseded, closed by dependabot
        run(gh)
        self.assertEqual(gh.open_issues(), [])
        closing = [c for n in gh.issues for c in gh.comments_on(n)]
        self.assertIn("Closing: #1050 was merged.", closing)
        self.assertIn("Closing: #1051 was closed without merging.", closing)

    def test_an_issue_closed_by_hand_stays_closed_until_a_new_head(self):
        gh = FakeGitHub()
        gh.add_pull(1055, "deps: bump the cargo-minor-patch group with 8 updates",
                    checks=green(35) + [check("clippy", "failure")])
        run(gh)
        (issue,) = gh.open_issues()
        gh.issues[issue["number"]]["state"] = "closed"
        run(gh)
        self.assertEqual(gh.open_issues(), [])
        gh.new_head(1055, "d" * 40, checks=green(35) + [check("clippy", "failure")])
        run(gh)
        self.assertEqual([i["number"] for i in gh.open_issues()], [issue["number"]])
        self.assertEqual(len(gh.issues), 1)

    def test_a_refused_merge_is_reported(self):
        gh = FakeGitHub()
        gh.add_pull(1056, "ci: bump the actions-minor-patch group with 4 updates")
        gh.refuse_merge = "refusing to allow a GitHub App to create or update workflow"
        status, log = run(gh)
        self.assertEqual(status, 0, log)
        (issue,) = gh.open_issues()
        self.assertIn("GitHub refused the squash merge", issue["body"])
        self.assertIn("refusing to allow a GitHub App", issue["body"])

    def test_a_dry_run_writes_nothing(self):
        gh = FakeGitHub()
        gh.add_pull(1, "deps: bump the cargo-minor-patch group with 1 update")
        gh.add_pull(2, "deps: bump the cargo-minor-patch group with 1 update",
                    checks=green(35) + [check("clippy", "failure")])
        gh.add_pull(3, "ci: bump actions/checkout from 6.0.0 to 7.0.0")
        gh.add_pull(4, "deps: bump the cargo-minor-patch group with 1 update", behind=1)
        _, log = run(gh, dry_run=True)
        self.assertEqual((gh.merged, gh.issues, gh.labelled, gh.pr_comments), ([], {}, [], {}))
        for line in ("would squash-merge it", "would open issue", "would label it",
                     "would comment"):
            self.assertIn(line, log)

    def test_an_unreadable_pull_request_fails_the_run_but_not_the_others(self):
        gh = FakeGitHub()
        gh.add_pull(1, "deps: bump the cargo-minor-patch group with 1 update")
        gh.add_pull(2, "deps: bump the cargo-minor-patch group with 1 update")
        original = gh.checks

        def checks(sha):
            if sha == gh.pulls[1]["head"]["sha"]:
                raise dm.ApiError(502, "Bad Gateway")
            return original(sha)

        gh.checks = checks
        status, log = run(gh)
        self.assertEqual(status, 1)
        self.assertIn("#1: could not read or act on it: HTTP 502", log)
        self.assertEqual([m[0] for m in gh.merged], [2])


if __name__ == "__main__":
    unittest.main()
