"""Tests for scripts/check-action-pins.py.

Each case is a workflow line or tree the check must refuse or accept; a final
test runs the check on the real repository. Needs PyYAML
(scripts/compat/requirements.txt). Run from the repository root:

    python3 -m unittest discover -s scripts/tests -p 'test_check_action_pins.py' -v
"""

from __future__ import annotations

import importlib.util
import io
import pathlib
import sys
import tempfile
import unittest
from contextlib import redirect_stdout

SCRIPT = pathlib.Path(__file__).resolve().parent.parent / "check-action-pins.py"
REPO = SCRIPT.parent.parent
SHA = "3d3c42e5aac5ba805825da76410c181273ba90b1"


def load():
    spec = importlib.util.spec_from_file_location("check_action_pins", SCRIPT)
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod
    spec.loader.exec_module(mod)
    return mod


MOD = load()


def step(line: str) -> str:
    """A workflow whose one job's steps hold `line`."""
    return f"jobs:\n  a:\n    steps:\n      - run: echo\n{line}\n"


def job(line: str) -> str:
    """A workflow whose one job holds `line` (a reusable workflow call)."""
    return f"jobs:\n  a:\n{line}\n"


class ActionPins(unittest.TestCase):
    """Each case goes through check_file, the scanner the check runs, so a
    test cannot pass against a copy of the validation the check no longer
    uses (review of #1006)."""

    def file_problems(self, text: str) -> tuple[list[str], int]:
        with tempfile.TemporaryDirectory() as tmp:
            root = pathlib.Path(tmp)
            path = root / ".github/workflows/w.yml"
            path.parent.mkdir(parents=True)
            path.write_text(text)
            problems, _, count = MOD.check_file(root, path)
            return problems, count

    def test_a_tag_a_branch_or_a_short_sha_is_refused(self):
        for value in ("actions/checkout@v7", "actions/checkout@main", "actions/checkout@3d3c42e", f"actions/checkout@{SHA[:39]}",
                      f"actions/checkout@{SHA.upper()}", "actions/checkout"):
            for text in (step(f"      - uses: {value} # v7"), job(f"    uses: {value}"), step(f"      - uses: '{value}'")):
                with self.subTest(text=text):
                    problems, count = self.file_problems(text)
                    self.assertEqual(count, 1)
                    self.assertTrue(problems, f"{text!r} was accepted")

    def test_a_commit_with_its_version_is_accepted(self):
        for text in (step(f"      - uses: actions/checkout@{SHA} # v7"),
                     step(f"      - uses: \"github/codeql-action/upload-sarif@{SHA}\" # v4.1.0"),
                     job(f"    uses: org/repo/.github/workflows/x.yml@{SHA} # v1")):
            with self.subTest(text=text):
                self.assertEqual(self.file_problems(text), ([], 1))

    def test_a_commit_without_its_version_comment_is_refused(self):
        problems, _ = self.file_problems(step(f"      - uses: actions/checkout@{SHA}"))
        self.assertEqual(len(problems), 1)
        self.assertIn("comment", problems[0])

    def test_local_and_digest_pinned_docker_references_are_accepted(self):
        self.assertEqual(self.file_problems(job("    uses: ./.github/workflows/kafka-matrix.yml")), ([], 1))
        self.assertEqual(self.file_problems(step("      - uses: docker://alpine@sha256:" + "a" * 64)), ([], 1))
        problems, _ = self.file_problems(step("      - uses: docker://alpine:3.20"))
        self.assertTrue(problems)

    def test_comments_and_other_keys_are_not_uses(self):
        for text in (step("      # the restore drill uses: actions/cache@v4"),
                     step("      - run: 'echo uses: actions/checkout@v7'"),
                     step("      - run: |\n          echo uses: actions/checkout@v7")):
            with self.subTest(text=text):
                self.assertEqual(self.file_problems(text), ([], 0))

    def run_tree(self, files: dict[str, str]) -> tuple[int, str]:
        """Run the check over a temporary tree holding `files`."""
        with tempfile.TemporaryDirectory() as tmp:
            root = pathlib.Path(tmp)
            for name, text in files.items():
                (root / name).parent.mkdir(parents=True, exist_ok=True)
                (root / name).write_text(text)
            out = io.StringIO()
            with redirect_stdout(out):
                code = MOD.main(["--root", str(root)])
            return code, out.getvalue()

    def test_a_flow_mapping_or_a_quoted_key_is_read_not_skipped(self):
        good = f"      - uses: actions/checkout@{SHA} # v7\n"
        for step in ("      - {uses: actions/setup-python@v6}\n",
                     "      - \"uses\": actions/cache@v4\n",
                     "      - 'uses': actions/cache@v4\n",
                     f"      - {{uses: actions/checkout@{SHA}}}\n"):
            with self.subTest(step=step):
                code, out = self.run_tree({".github/workflows/w.yml": f"jobs:\n  a:\n    steps:\n{good}{step}"})
                self.assertEqual(code, 1, out)

    def test_a_comment_is_read_from_the_value_s_own_line_not_borrowed(self):
        # A flow step with no comment cannot borrow one from a script line
        # that spells the same value with a comment after it.
        borrowed = (
            "jobs:\n  a:\n    steps:\n"
            f"      - {{uses: actions/checkout@{SHA}}}\n"
            "      - run: |\n"
            f"          uses: actions/checkout@{SHA} # v7\n"
        )
        code, out = self.run_tree({".github/workflows/w.yml": borrowed})
        self.assertEqual(code, 1, out)
        self.assertIn("w.yml:4", out)
        # A quoted value with its comment after it is a block line like any other.
        quoted = f"jobs:\n  a:\n    steps:\n      - \"uses\": 'actions/checkout@{SHA}'  # v7\n"
        code, out = self.run_tree({".github/workflows/w.yml": quoted})
        self.assertEqual(code, 0, out)

    def test_a_local_action_is_read_wherever_it_lives(self):
        workflow = f"jobs:\n  a:\n    steps:\n      - uses: actions/checkout@{SHA} # v7\n      - uses: ./tools/setup\n"
        code, out = self.run_tree({
            ".github/workflows/w.yml": workflow,
            "tools/setup/action.yml": "runs:\n  using: composite\n  steps:\n    - uses: actions/cache@v4\n",
        })
        self.assertEqual(code, 1, out)
        self.assertIn("tools/setup/action.yml:4", out)
        code, out = self.run_tree({
            ".github/workflows/w.yml": workflow,
            "tools/setup/action.yml": f"runs:\n  using: composite\n  steps:\n    - uses: actions/cache@{SHA} # v4\n",
        })
        self.assertEqual(code, 0, out)

    def test_a_local_reference_to_nothing_is_refused(self):
        code, out = self.run_tree({
            ".github/workflows/w.yml": f"jobs:\n  a:\n    steps:\n      - uses: actions/checkout@{SHA} # v7\n      - uses: ./missing\n",
        })
        self.assertEqual(code, 1, out)
        self.assertIn("names no workflow or action", out)

    def test_a_step_from_the_workflows_own_commit_needs_that_checkout(self):
        def fetch(ref="${{ github.workflow_sha }}", path=".workflow-source", more=""):
            return (f"      - uses: actions/checkout@{SHA} # v7\n        with:\n"
                    f"          ref: {ref}\n          path: {path}\n{more}")
        use = "      - uses: ./.workflow-source/.github/actions/x\n"
        self.assertEqual(self.file_problems(step(fetch() + use)), ([], 2))
        for text in (step(use), step(use + fetch()), step(fetch(ref="main") + use), step(fetch(path="other") + use),
                     step(fetch(more="          repository: someone/else\n") + use),
                     step(fetch()) + "  b:\n    steps:\n" + use):
            with self.subTest(text=text):
                problems, _ = self.file_problems(text)
                self.assertEqual(len(problems), 1, problems)
                self.assertIn("has no earlier checkout", problems[0])
        # The action it runs is read, and must exist, in this tree.
        root = pathlib.Path(".")
        self.assertIsNone(MOD.resolve_local(root, "./.workflow-source/.github/actions/no-such"))
        self.assertEqual(MOD.resolve_local(REPO, "./.workflow-source/.github/actions/setup-rust"),
                         REPO / ".github/actions/setup-rust/action.yml")

    def test_a_new_workflow_with_a_tag_fails_the_check(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = pathlib.Path(tmp)
            (root / ".github/workflows").mkdir(parents=True)
            (root / ".github/workflows/good.yml").write_text(f"jobs:\n  a:\n    steps:\n      - uses: actions/checkout@{SHA} # v7\n")
            (root / ".github/workflows/new.yaml").write_text("jobs:\n  a:\n    steps:\n      - uses: actions/setup-python@v6\n")
            out = io.StringIO()
            with redirect_stdout(out):
                code = MOD.main(["--root", str(root)])
            self.assertEqual(code, 1, out.getvalue())
            self.assertIn(".github/workflows/new.yaml:4", out.getvalue())

    def test_a_composite_action_is_read_too(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = pathlib.Path(tmp)
            (root / ".github/workflows").mkdir(parents=True)
            (root / ".github/workflows/good.yml").write_text(f"      - uses: actions/checkout@{SHA} # v7\n")
            (root / ".github/actions/setup").mkdir(parents=True)
            (root / ".github/actions/setup/action.yml").write_text("runs:\n  steps:\n    - uses: actions/cache@v4\n")
            out = io.StringIO()
            with redirect_stdout(out):
                code = MOD.main(["--root", str(root)])
            self.assertEqual(code, 1, out.getvalue())
            self.assertIn(".github/actions/setup/action.yml:3", out.getvalue())

    def test_a_tree_with_no_workflows_fails_rather_than_passing_empty(self):
        with tempfile.TemporaryDirectory() as tmp:
            out = io.StringIO()
            with redirect_stdout(out):
                code = MOD.main(["--root", tmp])
            self.assertEqual(code, 1, out.getvalue())

    def test_every_workflow_in_this_repository_is_pinned(self):
        out = io.StringIO()
        with redirect_stdout(out):
            code = MOD.main(["--root", str(REPO)])
        self.assertEqual(code, 0, out.getvalue())


if __name__ == "__main__":
    unittest.main()
