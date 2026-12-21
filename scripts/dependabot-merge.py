#!/usr/bin/env python3
"""Merge the dependabot pull requests that are safe to merge, and say why the others are not.

Run by .github/workflows/dependabot-merge.yml every two hours. For each open
pull request dependabot opened, in this order:

  1. A draft, or one labelled `do-not-merge`, is left alone.
  2. One that is not a minor or patch update is labelled `needs-review` and
     left for a person: a major bump, a downgrade, or one whose title does
     not say what it moves from and to. Minor or patch means a grouped
     `*-minor-patch` pull request (dependabot.yml puts only minor and patch
     updates in those groups), a Docker image digest bump, or a single
     dependency whose version moves within its major (within its minor below
     1.0, where a minor is a breaking change).
  3. One with a merge conflict: dependabot is asked to rebase it, once per
     head, and an issue says so.
  4. One with a failed check on its current head: an issue lists the checks.
     If it is also behind main, dependabot is asked to rebase it, since the
     failure may be one main has already fixed.
  5. One that does not contain current main: dependabot is asked to rebase
     it, once per head. A rebase asked for and not done in REBASE_STALL_HOURS
     gets an issue too, so a request dependabot ignored does not wait for
     ever without anyone knowing.
  6. One whose checks have not all finished, or have finished fewer than
     MIN_COMPLETED_CHECKS, or finished less than SETTLE_MINUTES ago, waits
     for the next run. The floor is why a pull request whose CI has not
     started yet cannot pass for green: a head with no checks has nothing
     failed and nothing pending.
  7. Otherwise it is squash-merged, pinned to the head SHA it was judged on:
     GitHub refuses the merge if the branch moved since. A merge GitHub
     refuses for any reason gets an issue with the reason.

The issue is one per pull request, titled `dependabot: #N needs attention`,
labelled `dependencies` and `ci`, and found again by that title on every run,
so a second failure edits it rather than opening another. It is closed when
the pull request is merged or closed. An issue a person closed while the pull
request is still open is reopened only when the pull request has a new head.

Why the merge does not dispatch CI on main afterwards: a pull request is
merged only when its head contains current main, and the squash is pinned to
that head, so the tree main gets is the head's tree, the one the pull
request's CI ran on (a merge with an ancestor of the head is the head). No
ci.yml job runs only on a push to main. The scheduled workflows (fuzz,
compat, the matrices) run on main and pick the change up the same night.

Usage:
  scripts/dependabot-merge.py --repo OWNER/NAME [--dry-run]

Reads GH_TOKEN (or GITHUB_TOKEN). Standard library only. Exit status: 0 the
run finished (whatever it decided), 1 a pull request could not be read or
acted on (the run's log names it), 2 bad arguments.
"""

from __future__ import annotations

import argparse
import dataclasses
import datetime as dt
import json
import os
import re
import sys
import urllib.error
import urllib.parse
import urllib.request

DEPENDABOT = "dependabot[bot]"
ACTIONS_BOT = "github-actions[bot]"
REBASE_COMMAND = "@dependabot rebase"
NEEDS_REVIEW = "needs-review"
DO_NOT_MERGE = "do-not-merge"
ISSUE_LABELS = ("dependencies", "ci")
ISSUE_TITLE = "dependabot: #{} needs attention"
ISSUE_TITLE_RE = re.compile(r"^dependabot: #(\d+) needs attention$")

# A pull request has a check for every job of every workflow its paths
# reach, skipped ones included: the fewest any dependabot pull request has
# had is 36 (a docker-compose bump, #1050). Ten is far below that and far
# above what exists in the minute after a push, before CI has started.
MIN_COMPLETED_CHECKS = 10
# A workflow can start a while after the push that triggers it, and a job
# that `needs` another gets its check only when it is queued. Waiting for
# the newest check to be this old keeps a run from judging the gap.
SETTLE_MINUTES = 15
# How long a rebase request may go unanswered before an issue says so.
REBASE_STALL_HOURS = 6

PASSED = {"success", "skipped", "neutral"}
FAILED = {"failure", "cancelled", "timed_out", "startup_failure"}
STATUS_FAILED = {"failure", "error"}


# ---------------------------------------------------------------------------
# What kind of update a pull request is


def _numbers(version: str) -> tuple[int, ...] | None:
    """The leading dotted numbers of a version: `v1.31.10-alpine` is (1, 31, 10)."""
    m = re.match(r"v?(\d+(?:\.\d+)*)", version)
    if not m:
        return None
    return tuple(int(n) for n in m.group(1).split("."))


def _is_digest(text: str) -> bool:
    return re.fullmatch(r"(?:sha256:)?[0-9a-f]{7,64}", text) is not None


def classify(title: str, head_ref: str) -> tuple[bool, str]:
    """(minor or patch, why) for a dependabot pull request's title and branch."""
    group = re.search(r"\bbump the (\S+) group\b", title, re.IGNORECASE)
    if group:
        name = group.group(1)
        if name.endswith("-minor-patch"):
            return True, f"the {name} group holds only minor and patch updates"
        return False, f"the {name} group is not a minor-patch group"
    m = re.search(r"\bbump (\S+) from (\S+) to (\S+)", title, re.IGNORECASE)
    if not m:
        return False, "the title does not say what it moves from and to"
    dep, old, new = m.group(1), m.group(2).strip("`"), m.group(3).strip("`")
    if _is_digest(old) and _is_digest(new):
        docker = head_ref.startswith(("dependabot/docker/", "dependabot/docker_compose/"))
        if docker:
            return True, f"{dep}: an image digest bump"
        return False, f"{dep}: a commit moves, and the title names no version"
    before, after = _numbers(old), _numbers(new)
    if before is None or after is None:
        return False, f"{dep}: {old} -> {new} is not a version this can compare"
    if after < before:
        return False, f"{dep}: {old} -> {new} is a downgrade"
    if before[0] != after[0]:
        return False, f"{dep}: {old} -> {new} is a major update"
    if before[0] == 0 and before[1:2] != after[1:2]:
        return False, f"{dep}: {old} -> {new} moves the minor below 1.0, a breaking change"
    return True, f"{dep}: {old} -> {new} stays within its major"


# ---------------------------------------------------------------------------
# The decision


@dataclasses.dataclass
class Check:
    name: str
    conclusion: str | None  # None while queued or running
    url: str = ""
    completed_at: dt.datetime | None = None


@dataclasses.dataclass
class PullState:
    number: int
    title: str
    head_ref: str
    head_sha: str
    draft: bool
    labels: list[str]
    mergeable: bool | None  # None while GitHub computes it
    behind_by: int  # commits on main the head does not contain
    checks: list[Check]
    # When dependabot was last asked to rebase this head, if it was.
    rebase_asked_at: dt.datetime | None = None


@dataclasses.dataclass
class Decision:
    merge: bool = False
    wait: str = ""  # why it waits, when it does
    skip: str = ""  # why it is left alone, when it is
    needs_review: str = ""
    ask_rebase: bool = False
    problems: list[str] = dataclasses.field(default_factory=list)  # for the issue


def decide(pr: PullState, now: dt.datetime) -> Decision:
    d = Decision()
    if pr.draft:
        d.skip = "a draft"
        return d
    if DO_NOT_MERGE in pr.labels:
        d.skip = f"labelled {DO_NOT_MERGE}"
        return d
    ok, why = classify(pr.title, pr.head_ref)
    if not ok:
        d.needs_review = why
        return d
    if pr.mergeable is False:
        d.ask_rebase = True
        d.problems.append("It has a merge conflict with main. Dependabot was asked to rebase it.")
        return d
    failed = [c for c in pr.checks if c.conclusion in FAILED]
    if failed:
        d.problems.append("These checks failed on its current head:")
        d.problems.extend(f"- [{c.name}]({c.url}): {c.conclusion}" for c in failed)
        if pr.behind_by > 0:
            d.ask_rebase = True
            d.problems.append(
                f"It is {pr.behind_by} commit(s) behind main, so dependabot was asked to "
                "rebase it; a failure main has already fixed clears on the new head."
            )
        return d
    if pr.behind_by > 0:
        d.ask_rebase = True
        d.wait = f"{pr.behind_by} commit(s) behind main"
        stalled = pr.rebase_asked_at and now - pr.rebase_asked_at > dt.timedelta(
            hours=REBASE_STALL_HOURS
        )
        if stalled:
            d.problems.append(
                f"Dependabot was asked to rebase it at {pr.rebase_asked_at:%Y-%m-%d %H:%M} UTC "
                f"and has not pushed a new head in {REBASE_STALL_HOURS} hours. Comment "
                f"`{REBASE_COMMAND}` (or `@dependabot recreate`) by hand."
            )
        return d
    if pr.mergeable is None:
        d.wait = "GitHub has not worked out whether it merges cleanly yet"
        return d
    running = [c for c in pr.checks if c.conclusion is None]
    if running:
        d.wait = f"{len(running)} check(s) still running, e.g. {running[0].name}"
        return d
    unsettled = [c for c in pr.checks if c.conclusion not in PASSED]
    if unsettled:
        c = unsettled[0]
        d.wait = f"{c.name} concluded {c.conclusion}, neither passed nor failed"
        return d
    if len(pr.checks) < MIN_COMPLETED_CHECKS:
        d.wait = f"only {len(pr.checks)} completed check(s); at least {MIN_COMPLETED_CHECKS} are needed"
        return d
    newest = max((c.completed_at for c in pr.checks if c.completed_at), default=None)
    if newest is None or now - newest < dt.timedelta(minutes=SETTLE_MINUTES):
        d.wait = f"its newest check finished less than {SETTLE_MINUTES} minutes ago"
        return d
    d.merge = True
    return d


# ---------------------------------------------------------------------------
# GitHub


class ApiError(Exception):
    def __init__(self, status: int, message: str):
        super().__init__(f"HTTP {status}: {message}")
        self.status = status


def _time(value: str | None) -> dt.datetime | None:
    if not value:
        return None
    return dt.datetime.fromisoformat(value.replace("Z", "+00:00"))


class GitHub:
    """The calls the run makes, over the REST API. Tests replace it."""

    def __init__(self, repo: str, token: str, api: str = "https://api.github.com"):
        self.repo = repo
        self.token = token
        self.api = api

    def _call(self, method: str, path: str, body: dict | None = None):
        url = path if path.startswith("https://") else f"{self.api}/repos/{self.repo}{path}"
        data = json.dumps(body).encode() if body is not None else None
        req = urllib.request.Request(url, data=data, method=method)
        req.add_header("Accept", "application/vnd.github+json")
        req.add_header("Authorization", f"Bearer {self.token}")
        req.add_header("X-GitHub-Api-Version", "2022-11-28")
        if data is not None:
            req.add_header("Content-Type", "application/json")
        try:
            with urllib.request.urlopen(req, timeout=30) as resp:
                raw = resp.read()
                link = resp.headers.get("Link", "")
        except urllib.error.HTTPError as e:
            text = e.read().decode(errors="replace")
            try:
                text = json.loads(text).get("message", text)
            except ValueError:
                pass
            raise ApiError(e.code, text) from None
        nxt = re.search(r'<([^>]+)>;\s*rel="next"', link)
        return (json.loads(raw) if raw else None), (nxt.group(1) if nxt else None)

    def _pages(self, path: str, key: str | None = None):
        sep = "&" if "?" in path else "?"
        url: str | None = f"{path}{sep}per_page=100"
        while url:
            page, url = self._call("GET", url)
            yield from (page[key] if key else page)

    def open_dependabot_pulls(self) -> list[dict]:
        return [p for p in self._pages("/pulls?state=open") if p["user"]["login"] == DEPENDABOT]

    def pull(self, number: int) -> dict:
        return self._call("GET", f"/pulls/{number}")[0]

    def behind_by(self, base: str, head: str) -> int:
        return self._call("GET", f"/compare/{base}...{head}")[0]["behind_by"]

    def default_branch_sha(self, branch: str) -> str:
        return self._call("GET", f"/branches/{branch}")[0]["commit"]["sha"]

    def checks(self, sha: str) -> list[Check]:
        out = [
            Check(r["name"], r["conclusion"] if r["status"] == "completed" else None,
                  r.get("html_url") or "", _time(r.get("completed_at")))
            for r in self._pages(f"/commits/{sha}/check-runs", "check_runs")
        ]
        # Commit statuses (an external CI, say): the newest per context.
        for s in self._pages(f"/commits/{sha}/status", "statuses"):
            state = s["state"]
            conclusion = None if state == "pending" else (
                "failure" if state in STATUS_FAILED else "success")
            out.append(Check(s["context"], conclusion, s.get("target_url") or "",
                             _time(s.get("updated_at"))))
        return out

    def commit_date(self, sha: str) -> dt.datetime:
        return _time(self._call("GET", f"/commits/{sha}")[0]["commit"]["committer"]["date"])

    def comments(self, number: int) -> list[dict]:
        return list(self._pages(f"/issues/{number}/comments"))

    def comment(self, number: int, body: str) -> None:
        self._call("POST", f"/issues/{number}/comments", {"body": body})

    def add_label(self, number: int, label: str) -> None:
        try:
            self._call("GET", f"/labels/{urllib.parse.quote(label)}")
        except ApiError as e:
            if e.status != 404:
                raise
            self._call("POST", "/labels", {"name": label, "color": "fbca04",
                       "description": "A person has to decide before this merges"})
        self._call("POST", f"/issues/{number}/labels", {"labels": [label]})

    def merge(self, number: int, sha: str, title: str) -> None:
        self._call("PUT", f"/pulls/{number}/merge",
                   {"merge_method": "squash", "sha": sha, "commit_title": title})

    def attention_issues(self) -> list[dict]:
        labels = ",".join(ISSUE_LABELS)
        return [i for i in self._pages(f"/issues?state=all&labels={labels}")
                if "pull_request" not in i and ISSUE_TITLE_RE.match(i["title"])]

    def create_issue(self, title: str, body: str) -> int:
        return self._call("POST", "/issues",
                          {"title": title, "body": body, "labels": list(ISSUE_LABELS)})[0]["number"]

    def edit_issue(self, number: int, **fields) -> None:
        self._call("PATCH", f"/issues/{number}", fields)


# ---------------------------------------------------------------------------
# The run


def _marker(pr: int, head: str) -> str:
    return f"<!-- dependabot-merge pr={pr} head={head} -->"


def _issue_head(body: str | None) -> str | None:
    m = re.search(r"<!-- dependabot-merge pr=\d+ head=([0-9a-f]+) -->", body or "")
    return m.group(1) if m else None


def issue_body(pr: PullState, problems: list[str]) -> str:
    lines = [
        _marker(pr.number, pr.head_sha),
        f"#{pr.number} ({pr.title}) cannot be merged automatically. Head: `{pr.head_sha[:12]}`.",
        "",
        *problems,
        "",
        "The scheduled `dependabot-merge` workflow (.github/workflows/dependabot-merge.yml) "
        "opened this issue and updates it on every run. It closes it when the pull request "
        "is merged or closed.",
    ]
    return "\n".join(lines)


class Run:
    def __init__(self, gh, now: dt.datetime, dry_run: bool, log=print):
        self.gh = gh
        self.now = now
        self.dry_run = dry_run
        self.log = log
        self.errors = 0
        self.issues = {int(ISSUE_TITLE_RE.match(i["title"]).group(1)): i
                       for i in gh.attention_issues()}

    def act(self, what: str, fn, *args, **kwargs):
        self.log(f"  {'would ' if self.dry_run else ''}{what}")
        if not self.dry_run:
            return fn(*args, **kwargs)
        return None

    def state(self, raw: dict, main_sha: str) -> PullState:
        full = self.gh.pull(raw["number"])
        head = full["head"]["sha"]
        asked = None
        pushed = self.gh.commit_date(head)
        for c in self.gh.comments(full["number"]):
            created = _time(c["created_at"])
            if (c["user"]["login"] == ACTIONS_BOT and c["body"].strip().startswith(REBASE_COMMAND)
                    and created > pushed):
                asked = created
        return PullState(
            number=full["number"], title=full["title"], head_ref=full["head"]["ref"],
            head_sha=head, draft=bool(full.get("draft")),
            labels=[lb["name"] for lb in full.get("labels", [])],
            mergeable=full.get("mergeable"), behind_by=self.gh.behind_by(main_sha, head),
            checks=self.gh.checks(head), rebase_asked_at=asked,
        )

    def report(self, pr: PullState, problems: list[str]) -> None:
        title = ISSUE_TITLE.format(pr.number)
        body = issue_body(pr, problems)
        issue = self.issues.get(pr.number)
        if issue is None:
            number = self.act(f"open issue {title!r}", self.gh.create_issue, title, body)
            self.issues[pr.number] = {"number": number, "title": title, "state": "open", "body": body}
            return
        if issue["state"] == "closed":
            if _issue_head(issue.get("body")) == pr.head_sha:
                self.log(f"  issue #{issue['number']} was closed by hand for this head; left closed")
                return
            self.act(f"reopen issue #{issue['number']} for the new head", self.gh.edit_issue,
                     issue["number"], state="open", body=body)
        elif issue.get("body") != body:
            self.act(f"update issue #{issue['number']}", self.gh.edit_issue, issue["number"], body=body)
        else:
            self.log(f"  issue #{issue['number']} already says this")
            return
        issue.update(state="open", body=body)

    def close_issue(self, number: int, why: str) -> None:
        issue = self.issues.get(number)
        if issue is None or issue["state"] != "open":
            return
        self.act(f"close issue #{issue['number']}: {why}", self._close, issue["number"], why)
        issue["state"] = "closed"

    def _close(self, issue: int, why: str) -> None:
        self.gh.comment(issue, f"Closing: {why}.")
        self.gh.edit_issue(issue, state="closed")

    def one(self, raw: dict, main_sha: str) -> None:
        pr = self.state(raw, main_sha)
        d = decide(pr, self.now)
        self.log(f"#{pr.number} {pr.title} (head {pr.head_sha[:12]})")
        if d.skip:
            self.log(f"  left alone: {d.skip}")
            return
        if d.needs_review:
            self.log(f"  not merged: {d.needs_review}")
            if NEEDS_REVIEW not in pr.labels:
                self.act(f"label it {NEEDS_REVIEW}", self.gh.add_label, pr.number, NEEDS_REVIEW)
            return
        if d.ask_rebase:
            if pr.rebase_asked_at is None:
                self.act(f"comment {REBASE_COMMAND!r}", self.gh.comment, pr.number, REBASE_COMMAND)
            else:
                self.log(f"  rebase already asked for this head at {pr.rebase_asked_at:%Y-%m-%d %H:%M}")
        if d.problems:
            self.report(pr, d.problems)
        if d.wait:
            self.log(f"  waits: {d.wait}")
        if not d.merge:
            return
        try:
            self.act("squash-merge it", self.gh.merge, pr.number, pr.head_sha,
                     f"{pr.title} (#{pr.number})")
        except ApiError as e:
            self.log(f"  GitHub refused the merge: {e}")
            self.report(pr, [f"GitHub refused the squash merge of this head: {e}"])
            return
        if not self.dry_run:
            self.close_issue(pr.number, f"#{pr.number} was merged")

    def __call__(self, main_branch: str = "main") -> int:
        open_pulls = self.gh.open_dependabot_pulls()
        for raw in open_pulls:
            try:
                # Read main again for each one (review of #1063): a merge
                # earlier in this run moved it, and a head that does not
                # contain the new main was never tested with that merge in
                # its tree. The merge's `sha` pins only the head, not main.
                main_sha = self.gh.default_branch_sha(main_branch)
                self.one(raw, main_sha)
            except ApiError as e:
                self.errors += 1
                self.log(f"#{raw['number']}: could not read or act on it: {e}")
        still_open = {p["number"] for p in open_pulls}
        for number, issue in list(self.issues.items()):
            if issue["state"] != "open" or number in still_open:
                continue
            try:
                pull = self.gh.pull(number)
            except ApiError as e:
                self.errors += 1
                self.log(f"issue #{issue['number']}: could not read #{number}: {e}")
                continue
            if pull["state"] == "closed":
                how = "merged" if pull.get("merged") else "closed without merging"
                self.close_issue(number, f"#{number} was {how}")
        return 1 if self.errors else 0


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n", 1)[0])
    ap.add_argument("--repo", required=True, help="OWNER/NAME")
    ap.add_argument("--base", default="main", help="the branch pull requests merge into")
    ap.add_argument("--dry-run", action="store_true", help="print what it would do; write nothing")
    args = ap.parse_args(argv)
    token = os.environ.get("GH_TOKEN") or os.environ.get("GITHUB_TOKEN")
    if not token:
        print("GH_TOKEN or GITHUB_TOKEN must be set", file=sys.stderr)
        return 2
    now = dt.datetime.now(dt.timezone.utc)
    return Run(GitHub(args.repo, token), now, args.dry_run)(args.base)


if __name__ == "__main__":
    sys.exit(main())
