"""Tests for scripts/check-action-pins.py.

Each case is a workflow line the check must refuse or accept; a final test
runs the check on the real repository. Standard library only. Run from the
repository root:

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


class ActionPins(unittest.TestCase):
    def test_a_tag_a_branch_or_a_short_sha_is_refused(self):
        for value in ("actions/checkout@v7", "actions/checkout@main", "actions/checkout@3d3c42e", f"actions/checkout@{SHA[:39]}",
                      f"actions/checkout@{SHA.upper()}", "actions/checkout"):
            for line in (f"      - uses: {value} # v7", f"    uses: {value}", f"      - uses: '{value}'"):
                with self.subTest(line=line):
                    self.assertIsNotNone(MOD.check_line(line), f"{line!r} was accepted")

    def test_a_commit_with_its_version_is_accepted(self):
        for line in (f"      - uses: actions/checkout@{SHA} # v7",
                     f"      - uses: \"github/codeql-action/upload-sarif@{SHA}\" # v4.1.0",
                     f"    uses: org/repo/.github/workflows/x.yml@{SHA} # v1"):
            with self.subTest(line=line):
                self.assertIsNone(MOD.check_line(line))

    def test_a_commit_without_its_version_comment_is_refused(self):
        self.assertIn("comment", MOD.check_line(f"      - uses: actions/checkout@{SHA}"))

    def test_local_and_digest_pinned_docker_references_are_accepted(self):
        self.assertIsNone(MOD.check_line("    uses: ./.github/workflows/kafka-matrix.yml"))
        self.assertIsNone(MOD.check_line("      - uses: docker://alpine@sha256:" + "a" * 64))
        self.assertIsNotNone(MOD.check_line("      - uses: docker://alpine:3.20"))

    def test_comments_and_other_keys_are_not_uses(self):
        self.assertIsNone(MOD.check_line("      # the restore drill uses: actions/cache@v4"))
        self.assertIsNone(MOD.check_line("        run: echo uses: actions/checkout@v7"))

    def test_an_unreadable_uses_line_is_refused_not_skipped(self):
        self.assertIsNotNone(MOD.check_line("      - uses: {a: b}"))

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
