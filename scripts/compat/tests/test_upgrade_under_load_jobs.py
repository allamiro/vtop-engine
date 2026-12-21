"""Tests for compat.yml's two upgrade-under-load jobs (#743, row C4 of the
1.0 release gate): the rolling upgrade of a cluster (live-chaos scenario 34)
and the engine's binary swap (scripts/live-chaos/engine/run-upgrade.sh).

They are nightly work: they must not run on a pull request, a nightly failure
in them must reach the alert job, and the scenario that reads each release's
feature level from its tag (`git show "$tag:..."`) must have the tag fetched
first, because the checkout is shallow. The engine swap's PostgreSQL leg runs
N-1 only, on a server pinned by digest, with its steps gated on the leg.

Run with: python3 -m unittest discover -s scripts/compat/tests -p 'test_upgrade_under_load_jobs.py'
"""

import pathlib
import re
import unittest

import yaml

ROOT = pathlib.Path(__file__).resolve().parents[3]
COMPAT = ROOT / ".github/workflows/compat.yml"
JOBS = {
    "rolling-upgrade": "scripts/live-chaos/scenarios/34-rolling-upgrade-under-load.sh",
    "engine-upgrade": "scripts/live-chaos/engine/run-upgrade.sh",
}


def workflow() -> dict:
    return yaml.safe_load(COMPAT.read_text())


def runs(step: dict) -> str:
    return step.get("run") or ""


class UpgradeUnderLoadJobs(unittest.TestCase):
    def test_each_job_runs_its_script_and_the_script_exists(self):
        jobs = workflow()["jobs"]
        for name, script in JOBS.items():
            self.assertIn(name, jobs, f"compat.yml has no {name} job")
            self.assertTrue((ROOT / script).is_file(), f"{script} is missing")
            self.assertTrue(
                any(script in runs(step) for step in jobs[name]["steps"]),
                f"no step of {name} runs {script}",
            )

    def test_the_jobs_run_nightly_and_on_demand_only(self):
        jobs = workflow()["jobs"]
        for name in JOBS:
            condition = str(jobs[name].get("if", ""))
            self.assertEqual(
                condition,
                "github.event_name == 'schedule'"
                " || github.event_name == 'workflow_dispatch'",
                f"{name} must run on the schedule and on demand, and on nothing else",
            )

    def test_a_nightly_failure_in_them_reaches_the_alert(self):
        needs = workflow()["jobs"]["alert"]["needs"]
        for name in JOBS:
            self.assertIn(name, needs, f"the alert job does not wait on {name}")

    def test_the_rolling_job_fetches_each_tag_before_the_scenario(self):
        # The scenario's binaries come from the `releases` step, which must
        # fetch the tag of every release it downloads, in the same loop.
        steps = workflow()["jobs"]["rolling-upgrade"]["steps"]
        scenario = next(
            i for i, s in enumerate(steps) if JOBS["rolling-upgrade"] in runs(s)
        )
        self.assertEqual(
            steps[scenario]["env"]["CHAOS_UPGRADE_FROM"],
            "${{ steps.releases.outputs.bins }}",
            "scenario 34 must roll through the binaries the releases step fetched",
        )
        releases = next(i for i, s in enumerate(steps) if s.get("id") == "releases")
        self.assertLess(releases, scenario, "the releases step must come first")
        loop = runs(steps[releases]).split("for tag in $tags; do", 1)
        self.assertEqual(len(loop), 2, "the releases step must loop over $tags")
        body = loop[1].split("done", 1)[0]
        self.assertIn('fetch-release.sh "$tag"', body)
        self.assertIn(
            'git fetch --no-tags --depth=1 origin "+refs/tags/$tag:refs/tags/$tag"',
            body,
            "each release's tag must be fetched where its binaries are",
        )

    def test_a_dispatch_of_the_upgrade_jobs_alone_skips_the_cells(self):
        flow = workflow()
        # PyYAML reads the `on:` key as the boolean True.
        triggers = flow.get("on", flow.get(True))
        options = triggers["workflow_dispatch"]["inputs"]["only"]["options"]
        self.assertEqual(options, ["all", "upgrade"])
        jobs = flow["jobs"]
        for name in ("cell", "report"):
            self.assertIn(
                "inputs.only != 'upgrade'", str(jobs[name].get("if", "")), name
            )
        for name in JOBS:
            self.assertNotIn("inputs.only", str(jobs[name].get("if", "")), name)


class EngineUpgradeOnPostgres(unittest.TestCase):
    """The engine swap's PostgreSQL leg: N-1 only, killed mid-batch, on a
    pinned server, with the harness told which ledger to use."""

    def job(self) -> dict:
        return workflow()["jobs"]["engine-upgrade"]

    def test_a_postgres_leg_swaps_n_minus_1_by_sigkill(self):
        legs = self.job()["strategy"]["matrix"]["include"]
        postgres = [leg for leg in legs if leg.get("backend") == "postgres"]
        self.assertEqual(len(postgres), 1, "one PostgreSQL leg")
        self.assertEqual(postgres[0]["stop"], "kill")
        # Only N-1 shares a PostgreSQL ledger with this build.
        self.assertEqual(postgres[0]["minors"], 1)
        self.assertIn("postgres", postgres[0]["features"])
        for leg in legs:
            self.assertIn(leg.get("backend"), ("sqlite", "postgres"), leg["name"])

    def test_the_timeout_covers_the_sqlite_legs_and_more(self):
        timeout = str(self.job()["timeout-minutes"])
        self.assertIn("matrix.backend == 'postgres'", timeout)
        numbers = [int(n) for n in re.findall(r"\b\d+\b", timeout)]
        self.assertTrue(numbers and min(numbers) >= 60, timeout)

    def steps_gated_on_postgres(self) -> list[dict]:
        return [
            s
            for s in self.job()["steps"]
            if "matrix.backend == 'postgres'" in str(s.get("if", ""))
        ]

    def test_the_postgres_image_is_pinned_by_digest(self):
        starts = [
            s for s in self.steps_gated_on_postgres() if "docker run" in runs(s)
        ]
        self.assertEqual(len(starts), 1, "one step starts PostgreSQL")
        self.assertRegex(runs(starts[0]), r"postgres:\d+@sha256:[0-9a-f]{64}")

    def test_the_postgres_steps_are_gated_on_the_backend(self):
        names = {s.get("id") or s.get("name") for s in self.steps_gated_on_postgres()}
        self.assertIn("build-tag", names, "the release's tag is built with postgres")
        for step in self.job()["steps"]:
            text = runs(step)
            if ("docker run" in text and "postgres" in text) or "--features postgres" in text:
                self.assertIn(
                    "matrix.backend == 'postgres'",
                    str(step.get("if", "")),
                    step.get("name"),
                )

    def test_the_published_archive_is_fetched_for_the_sqlite_legs_only(self):
        # The script takes `fetch || build-tag`: an ungated fetch would hand
        # the PostgreSQL leg the published archive, which lacks the feature.
        steps = {s.get("id"): s for s in self.job()["steps"] if s.get("id")}
        self.assertEqual(steps["fetch"].get("if"), "matrix.backend == 'sqlite'")
        self.assertEqual(steps["build-tag"].get("if"), "matrix.backend == 'postgres'")

    def test_the_script_is_told_the_backend(self):
        steps = self.job()["steps"]
        script = next(s for s in steps if JOBS["engine-upgrade"] in runs(s))
        env = script["env"]
        self.assertEqual(env["ENGINE_UPGRADE_BACKEND"], "${{ matrix.backend }}")
        self.assertIn("ENGINE_UPGRADE_PG_CONTAINER", env)
        self.assertIn("steps.build-tag.outputs.bin", env["ENGINE_UPGRADE_FROM"])
        self.assertIn("steps.fetch.outputs.bin", env["ENGINE_UPGRADE_FROM"])


if __name__ == "__main__":
    unittest.main()
