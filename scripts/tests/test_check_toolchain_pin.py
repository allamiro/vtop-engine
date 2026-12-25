"""Tests for scripts/check-toolchain-pin.py and the action that reads the pin.

Each floating toolchain the check exists to catch is put into an otherwise
correct tree, and the check must name it. The version reader that
.github/actions/setup-rust runs is tested against the files it must refuse.

Run with: python3 -m unittest discover -s scripts/tests -p 'test_check_toolchain_pin.py' -v
"""

from __future__ import annotations

import contextlib
import importlib.util
import io
import pathlib
import subprocess
import tempfile
import textwrap
import unittest

import yaml

REPO = pathlib.Path(__file__).resolve().parents[2]
READER = REPO / ".github/actions/setup-rust/read-version.sh"
SHA = "d915a31d3cb64096b97269d1c7dd6373c82e7d31"

spec = importlib.util.spec_from_file_location("check_toolchain_pin", REPO / "scripts/check-toolchain-pin.py")
ctp = importlib.util.module_from_spec(spec)
spec.loader.exec_module(ctp)

GOOD = """\
- uses: actions/checkout@abc # v7
- uses: ./.github/actions/setup-rust
- run: cargo build --locked
"""


class Tree(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = pathlib.Path(tmp.name)
        self.write(".github/rust-toolchain.toml", '[toolchain]\nchannel = "1.101.0"\n')
        self.write(".github/actions/setup-rust/action.yml",
                   (REPO / ".github/actions/setup-rust/action.yml").read_text())
        self.write(".github/workflows/good.yml", self.workflow(GOOD))

    def write(self, name: str, text: str) -> None:
        path = self.root / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text)

    @staticmethod
    def workflow(steps: str, extra: str = "") -> str:
        return f"on: push\n{extra}jobs:\n  build:\n    runs-on: x\n    steps:\n" + textwrap.indent(steps, "      ")

    def problems(self) -> list[str]:
        return ctp.check(self.root)[0]

    def assert_refused(self, steps: str, says: str, extra: str = "") -> None:
        self.write(".github/workflows/bad.yml", self.workflow(steps, extra))
        found = self.problems()
        self.assertEqual(len(found), 1, found)
        self.assertIn("bad.yml", found[0])
        self.assertIn(says, found[0])

    def assert_accepted(self, steps: str, extra: str = "") -> None:
        self.write(".github/workflows/other.yml", self.workflow(steps, extra))
        self.assertEqual(self.problems(), [])


class Refused(Tree):
    def test_an_unpinned_stable(self):
        self.assert_refused(
            f"- uses: dtolnay/rust-toolchain@{SHA} # master\n  with:\n    toolchain: stable\n",
            "installs Rust `stable`")

    def test_other_versions_the_toolchain_action_can_be_given(self):
        for asked in ("beta", "nightly", "'1.101'", "1.101.0", "stable 6 weeks ago", "${{ matrix.rust }}"):
            with self.subTest(asked=asked):
                self.assert_refused(
                    f"- uses: dtolnay/rust-toolchain@{SHA} # master\n  with:\n    toolchain: {asked}\n",
                    "use ./.github/actions/setup-rust")

    def test_a_toolchain_action_with_no_version_and_one_from_another_owner(self):
        self.assert_refused(f"- uses: dtolnay/rust-toolchain@{SHA} # master\n", "installs Rust `None`")
        self.assert_refused(f"- uses: actions-rust-lang/setup-rust-toolchain@{SHA} # v2\n", "actions-rust-lang")

    def test_a_script_that_names_a_moving_channel(self):
        for line in ("cargo +stable build", "cargo +nightly fuzz list", "rustup default stable",
                     "rustup toolchain install --profile minimal nightly", "rustup update stable",
                     "RUSTUP_TOOLCHAIN=stable cargo build"):
            with self.subTest(line=line):
                self.assert_refused(GOOD + f"- run: |\n    {line}\n", "names a channel that moves")

    def test_the_channel_in_a_variable_of_the_workflow(self):
        self.assert_refused(GOOD, "RUSTUP_TOOLCHAIN is `stable`", "env:\n  RUSTUP_TOOLCHAIN: stable\n")

    def test_a_rust_image_by_tag(self):
        for image in ("rust:latest", "rust:1-alpine", "docker.io/library/rust:1.101.0"):
            with self.subTest(image=image):
                self.assert_refused(f"- run: docker pull {image}\n", "no @sha256 digest")

    def test_a_build_with_the_runner_images_own_rust(self):
        self.assert_refused("- run: (cd old && cargo build --locked)\n", "before any step installs a toolchain")
        self.assert_refused("- run: cargo test\n- uses: ./.github/actions/setup-rust\n", "before any step")

    def test_an_msrv_that_does_not_come_from_cargo_toml(self):
        use = f"- uses: dtolnay/rust-toolchain@{SHA} # master\n  with:\n    toolchain: ${{{{ steps.msrv.outputs.version }}}}\n"
        self.assert_refused(use, "no earlier step")
        self.assert_refused("- id: msrv\n  run: echo version=stable >> $GITHUB_OUTPUT\n" + use, "no earlier step")

    def test_a_pin_that_is_not_one_full_release(self):
        for text in ('channel = "stable"', 'channel = "1.101"', "", 'channel = "1.1.0"\nchannel = "1.2.0"'):
            with self.subTest(text=text):
                self.write(".github/rust-toolchain.toml", f"[toolchain]\n{text}\n")
                self.assertIn("full Rust release", self.problems()[0])
        (self.root / ".github/rust-toolchain.toml").unlink()
        self.assertIn("full Rust release", self.problems()[0])

    def test_a_toolchain_file_in_the_root(self):
        for name in ("rust-toolchain", "rust-toolchain.toml"):
            with self.subTest(name=name):
                self.write(name, '[toolchain]\nchannel = "1.101.0"\n')
                self.assertIn("MSRV job", self.problems()[0])
                (self.root / name).unlink()

    def test_setup_rust_itself_with_another_version(self):
        action = self.root / ".github/actions/setup-rust/action.yml"
        action.write_text(action.read_text().replace("${{ steps.pin.outputs.version }}\n        components", "stable\n        components"))
        self.assertIn("installs Rust `stable`", self.problems()[0])

    def test_a_tree_with_nothing_to_check(self):
        (self.root / ".github/workflows/good.yml").unlink()
        with contextlib.redirect_stdout(io.StringIO()) as out:
            self.assertEqual(ctp.main(["--root", str(self.root)]), 1)
        self.assertIn("nothing was checked", out.getvalue())


class Accepted(Tree):
    def test_the_release_workflows_path_to_the_action(self):
        self.assert_accepted("- uses: ./.workflow-source/.github/actions/setup-rust\n- run: cargo build\n")

    def test_a_dated_nightly(self):
        self.assert_accepted(
            f"- uses: dtolnay/rust-toolchain@{SHA} # master\n  with:\n    toolchain: nightly-2026-07-22\n"
            "- run: cargo +nightly-2026-07-22 fuzz list\n")

    def test_the_msrv_read_from_cargo_toml(self):
        self.assert_accepted(
            "- id: msrv\n  run: grep '^rust-version' Cargo.toml\n"
            f"- uses: dtolnay/rust-toolchain@{SHA} # master\n  with:\n"
            "    toolchain: ${{ steps.msrv.outputs.version }}\n- run: cargo check\n")

    def test_what_is_not_a_compiler_or_not_code(self):
        self.assert_accepted(
            "- run: cargo audit\n- run: cargo deny check\n"
            "- run: |\n    # cargo +stable build, as a comment\n    echo ok\n"
            f"- run: docker pull rust:1-alpine@sha256:{'0' * 64}\n"
            '- uses: ./.github/actions/setup-rust\n- run: cargo +"$RUST_VERSION" build\n')


class ThisRepository(unittest.TestCase):
    def test_every_workflow_builds_with_the_pinned_rust(self):
        self.assertEqual(ctp.check(REPO)[0], [])

    def test_dependabot_raises_the_pin_and_updates_the_shared_actions(self):
        updates = yaml.safe_load((REPO / ".github/dependabot.yml").read_text())["updates"]
        by_ecosystem = {u["package-ecosystem"]: u for u in updates}
        self.assertEqual(by_ecosystem["rust-toolchain"]["directory"], "/.github")
        self.assertIn("/.github/actions/*", by_ecosystem["github-actions"]["directories"])
        self.assertIn("/", by_ecosystem["github-actions"]["directories"])

    def test_a_new_pin_runs_the_workflows_that_turned_red(self):
        for name in ("ci.yml", "compat.yml", "engine-crash-sweep.yml"):
            with self.subTest(workflow=name):
                text = (REPO / ".github/workflows" / name).read_text()
                self.assertIn("- '.github/rust-toolchain.toml'", text)


class Reader(unittest.TestCase):
    def read(self, text: str | None) -> subprocess.CompletedProcess:
        with tempfile.TemporaryDirectory() as tmp:
            file = pathlib.Path(tmp) / "rust-toolchain.toml"
            if text is not None:
                file.write_text(text)
            return subprocess.run(["bash", str(READER), str(file)], capture_output=True, text=True, check=False)

    def test_it_prints_the_release(self):
        self.assertEqual(self.read('# a "1.2.3" here\n[toolchain]\nchannel = "1.101.0"\n').stdout, "1.101.0\n")

    def test_it_reads_this_repositorys_pin(self):
        out = subprocess.run(["bash", str(READER), str(REPO / ".github/rust-toolchain.toml")],
                             capture_output=True, text=True, check=True).stdout.strip()
        self.assertEqual(out, ctp.check(REPO)[1])

    def test_it_refuses_a_moving_or_missing_version(self):
        for text in (None, "", 'channel = "stable"', 'channel = "1.101"', 'channel = "1.1.0"\nchannel = "1.2.0"'):
            with self.subTest(text=text):
                result = self.read(text)
                self.assertNotEqual(result.returncode, 0)
                self.assertEqual(result.stdout, "")
                self.assertIn("::error::", result.stderr)


if __name__ == "__main__":
    unittest.main()
