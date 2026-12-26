"""Checks that every job gets cosign through .github/actions/cosign.

The installer gives up on a download after 30 seconds, and a compat run installs
cosign once per cell, so one short outage at GitHub failed whole runs. The
action tries again. The rules here:

- only the action, release.yml and soak.yml use the installer directly;
- the action's tries are the same installer with the action's version, and there
  is a wait of a minute or more between two tries;
- the last try fails the job: no other step after it, no continue-on-error;
- no job gives its own version or goes on without cosign;
- a change to an action of this repository starts a job of ci.yml that uses it,
  and every job that runs on Rust changes and uses it.

Run with: python3 -m unittest discover -s scripts/tests -p 'test_cosign_action.py'
"""

import copy
import fnmatch
import pathlib
import re
import unittest

import yaml

ROOT = pathlib.Path(__file__).resolve().parents[2]
ACTION = "./.github/actions/cosign"
INSTALLER = "sigstore/cosign-installer@"
DIRECT = {"release.yml", "soak.yml"}


def workflow_problems(found) -> list[str]:
    """What is wrong in (file, job, steps) of the workflows."""
    out = []
    for file, job, steps in found:
        for number, step in enumerate(steps, start=1):
            at, uses = f"{file}, job {job}, step {number}", str(step.get("uses", ""))
            if uses.startswith(INSTALLER) and file not in DIRECT:
                out.append(f"{at}: use {ACTION}, which tries again when a download fails")
            if uses == ACTION and step.get("with"):
                out.append(f"{at}: the version of cosign is in {ACTION}, for every job")
            if uses == ACTION and step.get("continue-on-error"):
                out.append(f"{at}: a job must not go on without cosign")
    return out


def action_problems(action) -> list[str]:
    """What is wrong in the action itself."""
    steps, out = action["runs"]["steps"], []
    tries = [s for s in steps if str(s.get("uses", "")).startswith(INSTALLER)]
    if len(tries) < 2:
        return ["there is no second try"]
    if any((s["uses"], s.get("with")) != (tries[0]["uses"], tries[0].get("with")) for s in tries):
        out.append("the tries differ in the installer or in what it is given")
    version = action["inputs"]["cosign-release"].get("default")
    given = (tries[0].get("with") or {}).get("cosign-release")
    if not re.fullmatch(r"v3\.\d+\.\d+", str(version)) or given != "${{ inputs.cosign-release }}":
        out.append("the tries are not given the action's version, a v3")
    if steps[-1] is not tries[-1] or tries[-1].get("continue-on-error"):
        out.append("the last try must be the last step and fail the job")
    for before, after in zip(tries, tries[1:]):
        if before.get("continue-on-error") is not True:
            out.append(f"`{before['name']}` ends the job before the next try")
        failed = f"steps.{before.get('id')}.outcome == 'failure'"
        if after.get("if") != failed:
            out.append(f"`{after['name']}` does not run exactly when the try before it failed")
        between = steps[steps.index(before) + 1 : steps.index(after)]
        waits = [re.search(r"^sleep (\d+)$", s.get("run", ""), re.M) for s in between if s.get("if") == failed]
        if sum(int(w[1]) for w in waits if w) < 60:
            out.append(f"there is no wait of a minute before `{after['name']}`")
    return out


def unstarted(ci) -> list[str]:
    """The actions of this repository whose change does not start the jobs of ci.yml it should."""
    detect = next(s for s in ci["jobs"]["changes"]["steps"] if s.get("id") == "filter")
    filters = yaml.safe_load(detect["with"]["filters"])
    users, out = {}, []
    for name, job in ci["jobs"].items():
        for uses in {str(s.get("uses", "")) for s in job.get("steps") or []}:
            if uses.startswith("./.github/actions/"):
                gates = re.findall(r"needs\.changes\.outputs\.(\w+)", str(job.get("if")))
                file = uses[2:] + "/action.yml"
                started = [g for g in gates if any(fnmatch.fnmatch(file, p) for p in filters[g])]
                users.setdefault(uses, []).append((name, "rust" in gates, not gates or bool(started)))
    for uses, jobs in sorted(users.items()):
        if not any(starts for _, _, starts in jobs):
            out.append(f"a change to {uses} starts no job of ci.yml that uses it")
        out += [
            f"the `rust` filter has no {uses}, which job {name} uses"
            for name, rust, starts in jobs if rust and not starts
        ]
    return out


def workflows():
    for path in sorted((ROOT / ".github/workflows").glob("*.y*ml")):
        for name, job in (yaml.safe_load(path.read_text()).get("jobs") or {}).items():
            yield path.name, name, job.get("steps") or []


class CosignAction(unittest.TestCase):
    def setUp(self):
        self.action = yaml.safe_load((ROOT / ACTION / "action.yml").read_text())

    def test_the_workflows_keep_the_rules(self):
        found = list(workflows())
        self.assertEqual(workflow_problems(found), [])
        self.assertTrue(any(s.get("uses") == ACTION for _, _, steps in found for s in steps))

    def test_the_action_keeps_the_rules(self):
        self.assertEqual(action_problems(self.action), [])

    def test_a_change_to_an_action_starts_its_jobs(self):
        ci = yaml.safe_load((ROOT / ".github/workflows/ci.yml").read_text())
        self.assertEqual(unstarted(ci), [])
        new = {"uses": "./.github/actions/new"}
        for job, said in (
            ("build-and-test", ["starts no job", "job build-and-test uses"]),
            ("upgrade-compat", ["starts no job"]),
        ):
            with self.subTest(job=job):
                changed = copy.deepcopy(ci)
                changed["jobs"][job]["steps"].append(new)
                found = unstarted(changed)
                self.assertEqual(len(found), len(said), found)
                for part, problem in zip(said, found):
                    self.assertIn(part, problem)

    def test_the_workflow_rules_find_what_they_are_for(self):
        direct = {"uses": INSTALLER + "0" * 40}
        for file, step, said in (
            ("compat.yml", direct, "tries again"),
            ("new.yml", direct, "tries again"),
            ("ci.yml", {"uses": ACTION, "with": {"cosign-release": "v3.0.2"}}, "for every job"),
            ("ci.yml", {"uses": ACTION, "continue-on-error": True}, "without cosign"),
        ):
            with self.subTest(file=file, step=step):
                (problem,) = workflow_problems([(file, "a", [step])])
                self.assertIn(said, problem)
        self.assertEqual(workflow_problems([("soak.yml", "a", [direct]), ("ci.yml", "a", [{"uses": ACTION}])]), [])

    def test_the_action_rules_find_what_they_are_for(self):
        def last_goes_on(steps):
            steps[-1]["continue-on-error"] = True

        def a_step_after_the_last(steps):
            steps.append({"run": "true"})

        def first_ends_the_job(steps):
            del steps[0]["continue-on-error"]

        def another_version(steps):
            steps[-1]["with"] = {"cosign-release": "v2.0.0"}

        def another_installer(steps):
            steps[-1]["uses"] = INSTALLER + "0" * 40

        def last_never_runs(steps):
            steps[-1]["if"] = "steps.first.outcome == 'success'"

        def no_first_wait(steps):
            del steps[1]

        def no_last_wait(steps):
            del steps[3]

        def a_short_wait(steps):
            steps[1]["run"] = steps[1]["run"].replace("sleep 60", "sleep 6")

        def no_version(steps):
            for step in steps:
                step.pop("with", None)

        def one_try(steps):
            del steps[1:]

        for change in (
            last_goes_on, a_step_after_the_last, first_ends_the_job, another_version,
            another_installer, last_never_runs, no_first_wait, no_last_wait,
            a_short_wait, no_version, one_try,
        ):
            with self.subTest(change=change.__name__):
                action = copy.deepcopy(self.action)
                change(action["runs"]["steps"])
                self.assertEqual(len(action_problems(action)), 1)


if __name__ == "__main__":
    unittest.main()
