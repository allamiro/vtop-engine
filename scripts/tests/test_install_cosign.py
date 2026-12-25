"""Tests for .github/actions/install-cosign, the one way a workflow gets cosign.

`curl` and `sleep` are stand-ins on PATH, so the tests need no network and do
not wait. The stand-in curl fails as often as a test asks, then serves a fake
cosign whose SHA-256 the copied script's list names.

What must hold: a download that fails once is tried again; one that always
fails ends after a fixed number of attempts and says the tool is missing, not
that a signature is bad; and no failure leaves a cosign on PATH, so no later
step can take a missing tool for a passed check.

Run with: python3 -m unittest discover -s scripts/tests -p 'test_install_cosign.py' -v
"""

from __future__ import annotations

import hashlib
import os
import pathlib
import re
import shutil
import subprocess
import tempfile
import unittest

import yaml

REPO = pathlib.Path(__file__).resolve().parents[2]
ACTION = REPO / ".github/actions/install-cosign"
WORKFLOWS = REPO / ".github/workflows"
USE = re.compile(r"^\./(?:\.workflow-source/)?\.github/actions/install-cosign$")
ASSETS = ("cosign-darwin-amd64", "cosign-darwin-arm64", "cosign-linux-amd64", "cosign-linux-arm64")

FAKE_COSIGN = "#!/bin/sh\necho 'GitVersion:    v3.1.5'\n"
FAKE_CURL = """#!/usr/bin/env bash
# Fails the first $CURL_FAILS calls with curl's exit code for an HTTP error.
calls=$(($(cat "$WORK/calls" 2>/dev/null || echo 0) + 1))
echo "$calls" > "$WORK/calls"
printf '%s\\n' "$*" >> "$WORK/curl-args"
while [[ $# -gt 0 ]]; do
  if [[ "$1" == -o ]]; then out="$2"; fi
  shift
done
if ((calls <= CURL_FAILS)); then
  echo "curl: (22) The requested URL returned error: 503" >&2
  exit 22
fi
cp "$WORK/served" "$out"
"""


class Install(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.work = pathlib.Path(tmp.name)
        self.action = self.work / "action"
        shutil.copytree(ACTION, self.action)
        self.serve(FAKE_COSIGN)
        self.pin(FAKE_COSIGN)
        bin_dir = self.work / "bin"
        bin_dir.mkdir()
        for name, text in (("curl", FAKE_CURL), ("sleep", '#!/bin/sh\necho "$1" >> "$WORK/slept"\n')):
            (bin_dir / name).write_text(text)
            (bin_dir / name).chmod(0o755)
        self.github_path = self.work / "github-path"
        self.installed = self.work / "home/.cosign/cosign"

    def serve(self, text: str) -> None:
        (self.work / "served").write_text(text)

    def pin(self, text: str) -> None:
        digest = hashlib.sha256(text.encode()).hexdigest()
        (self.action / "cosign.sha256").write_text("".join(f"{digest}  {a}\n" for a in ASSETS))

    def install(self, fails: int = 0) -> subprocess.CompletedProcess:
        env = dict(os.environ, WORK=str(self.work), HOME=str(self.work / "home"), CURL_FAILS=str(fails),
                   GITHUB_PATH=str(self.github_path), PATH=f"{self.work / 'bin'}:{os.environ['PATH']}")
        return subprocess.run(["bash", str(self.action / "install.sh")], env=env,
                              capture_output=True, text=True, timeout=60, check=False)

    def lines(self, name: str) -> list[str]:
        file = self.work / name
        return file.read_text().splitlines() if file.exists() else []

    def assert_not_installed(self, result: subprocess.CompletedProcess, code: int) -> None:
        self.assertEqual(result.returncode, code, result.stderr)
        self.assertFalse(self.installed.exists())
        self.assertFalse(self.github_path.exists())
        self.assertIn("::error title=cosign was not installed::", result.stderr)
        self.assertIn("a tool failure, not a failed verification: no signature was checked", result.stderr)

    def test_the_first_download_is_enough(self):
        result = self.install()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertTrue(os.access(self.installed, os.X_OK))
        self.assertEqual(self.lines("github-path"), [str(self.installed.parent)])
        self.assertEqual(self.lines("calls"), ["1"])
        self.assertEqual(self.lines("slept"), [])

    def test_a_download_that_fails_once_is_tried_again(self):
        result = self.install(fails=1)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertTrue(self.installed.exists())
        self.assertEqual(self.lines("calls"), ["2"])
        self.assertEqual(self.lines("slept"), ["5"])
        self.assertIn("download 1 of 5 failed", result.stderr)
        self.assertNotIn("::error", result.stderr)

    def test_a_download_that_always_fails_ends_and_names_the_tool(self):
        result = self.install(fails=1000)
        self.assert_not_installed(result, 3)
        self.assertEqual(self.lines("calls"), ["5"])
        self.assertIn("5 downloads of https://github.com/sigstore/cosign/releases/download/", result.stderr)

    def test_the_last_attempt_still_counts(self):
        self.assertEqual(self.install(fails=4).returncode, 0)

    def test_the_whole_wait_outlasts_the_outage_and_fits_every_job(self):
        self.install(fails=1000)
        waits = sum(int(s) for s in self.lines("slept"))
        limits = {int(n) for args in self.lines("curl-args") for n in re.findall(r"--max-time (\d+)", args)}
        self.assertEqual(len(limits), 1, "every download has the same time limit")
        self.assertGreater(waits, 60, "the outage of 2026-12-25 lasted at least 30 seconds")
        shortest = min(
            job["timeout-minutes"] for _, _, job in self.jobs() if isinstance(job["timeout-minutes"], int))
        self.assertLess(waits + 5 * limits.pop(), shortest * 60)

    def test_a_file_that_is_not_the_pinned_one_is_refused_at_once(self):
        self.serve("#!/bin/sh\necho swapped\n")
        result = self.install()
        self.assert_not_installed(result, 4)
        self.assertEqual(self.lines("calls"), ["1"])
        self.assertIn("is pinned", result.stderr)

    def test_a_cosign_that_does_not_run_is_not_installed(self):
        broken = "#!/bin/sh\nexit 1\n"
        self.serve(broken)
        self.pin(broken)
        self.assert_not_installed(self.install(), 3)

    def test_a_list_without_this_platform_downloads_nothing(self):
        (self.action / "cosign.sha256").write_text("")
        self.assert_not_installed(self.install(), 3)
        self.assertEqual(self.lines("calls"), [])

    @staticmethod
    def jobs():
        """Every (workflow, job name, job) that installs cosign."""
        for file in sorted(WORKFLOWS.glob("*.yml")):
            for name, job in yaml.safe_load(file.read_text())["jobs"].items():
                if any(USE.match(str(s.get("uses"))) for s in job.get("steps") or []):
                    yield file.name, name, job

    def test_the_real_list_names_each_platform_once(self):
        rows = [line.split() for line in (ACTION / "cosign.sha256").read_text().splitlines()]
        self.assertEqual(sorted(name for _, name in rows), sorted(ASSETS))
        for digest, name in rows:
            self.assertRegex(digest, r"^[0-9a-f]{64}$", name)

    def test_every_workflow_installs_cosign_through_the_shared_step(self):
        self.assertGreaterEqual(len(list(self.jobs())), 10)
        for file in sorted(WORKFLOWS.glob("*.yml")):
            self.assertNotIn("sigstore/cosign-installer", file.read_text(), file.name)

    def test_a_failed_install_stops_the_job(self):
        # Steps after a failed one are skipped unless their own `if` says
        # otherwise, so neither the install nor a step that uses cosign may
        # opt out of that.
        for file, name, job in self.jobs():
            with self.subTest(workflow=file, job=name):
                self.assertFalse(job.get("continue-on-error"))
                installed = False
                for step in job["steps"]:
                    install = bool(USE.match(str(step.get("uses"))))
                    installed = installed or install
                    script = "\n".join(
                        line for line in (step.get("run") or "").splitlines() if not line.lstrip().startswith("#"))
                    if install or re.search(r"\bcosign\b|fetch-release\.sh", script):
                        self.assertTrue(installed, "cosign is used before it is installed")
                        self.assertNotIn("continue-on-error", step)
                        self.assertNotRegex(str(step.get("if", "")), r"always\(\)|failure\(\)|cancelled\(\)")


if __name__ == "__main__":
    unittest.main()
