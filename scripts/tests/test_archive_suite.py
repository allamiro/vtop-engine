"""The tests that run on a release archive's binaries, and the guards that they do (#741, B4).

- Every test that names a CARGO_BIN_EXE_* path asks tests/tested_binary.rs for the binary, so that
  VTOP_TEST_BIN_DIR reaches all of them. A new test that starts the source build directly fails here.
- scripts/archive-suite.py picks those test programs, and plants a trap where cargo put its own binaries.
- A test that reaches the archive's binary in a way scripts/archive-suite.py does not see fails here.
- scripts/archive-suite-run.sh fails a program that never asked for the archive's binary, one that
  started the source build all the same, and one with an ignored test.
- scripts/archive-fetch.sh refuses an archive of another commit or another machine.

Standard library only (Python 3.11 or newer). Run from the repository root:

    python3 -m unittest discover -s scripts/tests -p 'test_archive_suite.py' -v
"""
from __future__ import annotations

import hashlib
import importlib.util
import json
import os
import pathlib
import re
import shutil
import subprocess
import tarfile
import tempfile
import unittest
import unittest.mock

REPO = pathlib.Path(__file__).resolve().parent.parent.parent
RUN = REPO / "scripts" / "archive-suite-run.sh"
_spec = importlib.util.spec_from_file_location("archive_suite", REPO / "scripts" / "archive-suite.py")
suite = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(suite)

NAMED = re.compile(r"\bCARGO_BIN_EXE_")


def direct_uses(text: str) -> int:
    """How often a source names cargo's own binary without asking which one to start."""
    return len(NAMED.findall(suite.CALL.sub("", text)))


def script(path: pathlib.Path, text: str) -> pathlib.Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")
    path.chmod(0o755)
    return path


class EveryTestAsks(unittest.TestCase):
    def test_no_test_starts_the_source_build_directly(self):
        found = {}
        for folder in ("crates", "tests"):
            for source in (REPO / folder).rglob("*.rs"):
                if source == REPO / "tests" / "tested_binary.rs":
                    continue
                count = direct_uses(source.read_text(encoding="utf-8"))
                if count:
                    found[str(source.relative_to(REPO))] = count
        self.assertEqual(found, {}, 'start it with tested_binary(env!("CARGO_BIN_EXE_...")), see tests/tested_binary.rs')

    def test_a_direct_use_is_seen(self):
        self.assertEqual(direct_uses('Command::new(env!("CARGO_BIN_EXE_vtopctl"))'), 1)
        self.assertEqual(direct_uses('const V: &str = env!("CARGO_BIN_EXE_vtopctl"); tested_binary(V)'), 1)
        self.assertEqual(direct_uses('Command::new(tested_binary(env!("CARGO_BIN_EXE_vtopctl")))'), 0)

    def test_every_test_that_asks_is_in_a_program_the_suite_knows(self):
        self.assertEqual(suite.not_reached(REPO), [], "include it with #[path] from a file in crates/*/tests")

    def test_a_test_the_suite_would_not_find_is_seen(self):
        asks = 'fn run() { Command::new(tested_binary(env!("CARGO_BIN_EXE_vtopctl"))); }\n'
        for name, files in {
            "a plain module": {"crates/a/tests/one.rs": "mod common;\n", "crates/a/tests/common/mod.rs": asks},
            "a [[test]] path": {"crates/a/tests/one.rs": "", "tests/common.rs": asks},
        }.items():
            with self.subTest(name), tempfile.TemporaryDirectory() as held:
                root = pathlib.Path(held).resolve()
                for path, text in files.items():
                    script(root / path, text)
                script(root / "tests/tested_binary.rs", "pub fn tested_binary(built: &str) {}\n")
                self.assertIn(list(files)[1], suite.not_reached(root))
                script(root / "crates/a/tests/one.rs",
                       f'#[path = "{os.path.relpath(root / list(files)[1], root / "crates/a/tests")}"]\nmod common;\n')
                self.assertEqual(suite.not_reached(root), [])

    def test_a_program_that_shares_a_known_file_through_a_plain_module_is_seen(self):
        asks = 'fn run() { Command::new(tested_binary(env!("CARGO_BIN_EXE_vtopctl"))); }\n'
        with tempfile.TemporaryDirectory() as held:
            root = pathlib.Path(held).resolve()
            for path, text in {"tests/tested_binary.rs": "pub fn tested_binary(built: &str) {}\n",
                               "crates/a/tests/common/mod.rs": asks,
                               "crates/a/tests/known.rs": '#[path = "common/mod.rs"]\nmod common;\n',
                               "crates/a/tests/other.rs": "fn main() {}\n"}.items():
                script(root / path, text)
            self.assertEqual(suite.not_reached(root), [])
            script(root / "crates/a/tests/other.rs", "mod common;\n")
            self.assertEqual(suite.not_reached(root), ["crates/a/tests/other.rs"])

    def test_the_programs_that_run(self):
        linux, left_out = suite.targets(REPO, "linux")
        self.assertEqual(sorted(left_out), ["failpoints", "postgres_migrate_restore"])
        # Through support/ledger.rs, directly, and from the other crate.
        for name in ("ledger_read_memory", "audit_trail", "certificates_end"):
            self.assertIn(name, linux)
        # `collect` holds a program by its name, whichever crate it is of.
        self.assertEqual(len(linux), len(set(linux)), linux)
        # Tests of the library alone.
        self.assertNotIn("integration_scrub", linux)
        darwin, left_out = suite.targets(REPO, "darwin")
        linux_only = {"ledger_read_memory", "segment_compare_memory"}
        self.assertEqual(set(linux) - set(darwin), linux_only)
        self.assertLessEqual(linux_only, set(left_out))

    def test_the_distributions_are_the_ones_the_release_smokes(self):
        def images(path: str, line: str) -> list[str]:
            return sorted(re.findall(line, (REPO / path).read_text(encoding="utf-8"), re.MULTILINE))

        listed = images("scripts/archive-platforms.txt", r"^[a-z0-9.-]+ +(?:gnu|musl) +(\S+)$")
        smoked = images(".github/workflows/release.yml",
                        r"((?:amazonlinux|debian|ubuntu|almalinux|alpine):\S+@sha256:[0-9a-f]{64})")
        self.assertEqual(len(listed), 10)
        self.assertEqual(listed, smoked)

    def test_the_workflow_uses_the_lab_s_kafka_and_the_release_s_build_image(self):
        def one(path: str, line: str) -> str:
            return re.search(line, (REPO / path).read_text(encoding="utf-8")).group(1)

        workflow = ".github/workflows/archive-suite.yml"
        self.assertEqual(one(workflow, r"KAFKA: kafka_2\.13-(\S+)"),
                         one("docker-compose.yml", r"image: apache/kafka:([0-9.]+)"))
        self.assertEqual(one(workflow, r"BUILD_IMAGE: (rust:\S+)"),
                         one(".github/workflows/release.yml", r"build_image: (rust:\S+)"))


class Collect(unittest.TestCase):
    """`collect` on what cargo prints for two programs, built in a container at /src."""

    def setUp(self):
        held = tempfile.TemporaryDirectory()
        self.addCleanup(held.cleanup)
        self.root = pathlib.Path(held.name).resolve()
        self.out = self.root / "target" / "archive-suite"
        self.lines = ["   Compiling vtop-cli"]
        for name, kind, test, path in (
            ("audit_trail", "test", True, "debug/deps/audit_trail-1f"),
            ("certificates_end", "test", True, "debug/deps/certificates_end-2f"),
            ("vtopctl", "bin", False, "debug/vtopctl"),
            ("vtop-node", "bin", False, "debug/vtop-node"),
        ):
            script(self.root / "target" / path, f"built {name}")
            crate = "vtop-node" if name in ("certificates_end", "vtop-node") else "vtop-cli"
            self.lines.append(json.dumps({
                "reason": "compiler-artifact", "manifest_path": f"/src/crates/{crate}/Cargo.toml",
                "target": {"name": name, "kind": [kind]}, "profile": {"test": test},
                "executable": f"/src/target/{path}"}))
        self.lines.append(json.dumps({"reason": "compiler-artifact", "manifest_path": "/src/crates/x/Cargo.toml",
                                      "target": {"name": "x", "kind": ["lib"]}, "profile": {"test": False},
                                      "executable": None}))

    def collect(self, expected=("audit_trail", "certificates_end")):
        messages = self.root / "messages.json"
        messages.write_text("\n".join(self.lines), encoding="utf-8")
        suite.collect(messages, self.out, "/out/source-build-used", pathlib.PurePosixPath("/src"), self.root,
                      list(expected))

    def test_the_programs_are_copied_and_the_source_build_is_trapped(self):
        # Cargo's own copy, the same file under another name, is not touched.
        (self.root / "target/debug/deps/vtopctl-3f").hardlink_to(self.root / "target/debug/vtopctl")
        self.collect()
        self.assertEqual((self.out / "bin/audit_trail").read_text(), "built audit_trail")
        self.assertEqual((self.out / "targets").read_text(),
                         "audit_trail\t/src/crates/vtop-cli\ncertificates_end\t/src/crates/vtop-node\n")
        self.assertEqual((self.out / "traps").read_text(), "/src/target/debug/vtop-node\n/src/target/debug/vtopctl\n")
        trap = (self.root / "target/debug/vtopctl").read_text()
        self.assertIn(suite.TRAP, trap)
        self.assertIn(">>/out/source-build-used\n", trap)
        self.assertEqual((self.root / "target/debug/deps/vtopctl-3f").read_text(), "built vtopctl")

    def test_a_program_that_was_not_built_is_not_passed_over(self):
        with self.assertRaisesRegex(SystemExit, "open_files"):
            self.collect(("audit_trail", "certificates_end", "open_files"))

    def test_a_binary_cargo_did_not_name_has_no_trap(self):
        self.lines = [line for line in self.lines if '"vtop-node", "kind"' not in line]
        with self.assertRaisesRegex(SystemExit, "vtop-node"):
            self.collect()


class Run(unittest.TestCase):
    """archive-suite-run.sh with shell scripts in place of the test programs."""

    ASKS = 'echo "test result: ok. 3 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out"; printf "%s\\t%s\\n" "${0##*/}" x >>"$VTOP_TEST_BIN_LOG"\n'

    def setUp(self):
        held = tempfile.TemporaryDirectory()
        self.addCleanup(held.cleanup)
        self.root = pathlib.Path(held.name).resolve()
        for name in ("vtopctl", "vtop-node"):
            script(self.root / "archive" / name, f"#!/bin/sh\necho {name} 1.2.3\n")
        self.out = self.root / "out"
        self.out.mkdir()
        self.built = script(self.root / "debug/vtopctl", f"#!/bin/sh\n# {suite.TRAP}\necho \"$0 $*\" >>'{self.out}/source-build-used'\nexit 97\n")
        script(self.root / "suite/traps", f"{self.built}\n")

    def run_suite(self, **programs: str) -> subprocess.CompletedProcess:
        for name, text in programs.items():
            script(self.root / "suite/bin" / name, "#!/bin/sh\n" + text)
        (self.root / "suite/targets").write_text("".join(f"{name}\t{self.root}\n" for name in programs))
        return subprocess.run([RUN, self.root / "suite", self.root / "archive", self.out], text=True,
                              stdout=subprocess.PIPE, stderr=subprocess.STDOUT, check=False)

    def test_programs_that_use_the_archive_pass(self):
        done = self.run_suite(one='[ "$VTOP_TEST_BIN_DIR" = "$PWD/archive" ] || exit 1\n' + self.ASKS, two=self.ASKS)
        self.assertEqual(done.returncode, 0, done.stdout)
        self.assertIn("6 tests passed", done.stdout)
        self.assertIn("vtopctl 1.2.3, vtop-node 1.2.3", done.stdout)

    def test_a_program_that_reads_its_stdin_does_not_end_the_list(self):
        done = self.run_suite(one="cat >/dev/null\n" + self.ASKS, two=self.ASKS)
        self.assertIn("6 tests passed", done.stdout)

    def test_a_program_that_never_asked_fails(self):
        done = self.run_suite(one=self.ASKS, two='echo "test result: ok. 3 passed; 0 failed"\n')
        self.assertEqual(done.returncode, 1, done.stdout)
        self.assertIn("FAIL two: it never asked for the archive's binary", done.stdout)

    def test_a_test_that_starts_the_source_build_fails_even_if_it_passes(self):
        done = self.run_suite(one=self.ASKS + f"{self.built} --version || true\n")
        self.assertEqual(done.returncode, 1, done.stdout)
        self.assertIn("ok   one", done.stdout)
        self.assertIn(f"{self.built} --version", done.stdout)

    def test_a_failing_program_fails_and_the_next_still_runs(self):
        done = self.run_suite(one=self.ASKS + "echo why; exit 101\n", two=self.ASKS)
        self.assertEqual(done.returncode, 1, done.stdout)
        self.assertIn("FAIL one: exit status 101", done.stdout)
        self.assertIn("  | why", done.stdout)
        self.assertIn("ok   two", done.stdout)

    def test_a_program_with_no_test_fails(self):
        done = self.run_suite(one=self.ASKS.replace("3 passed", "0 passed"))
        self.assertIn("FAIL one: it ran no test", done.stdout)
        self.assertEqual(done.returncode, 1, done.stdout)

    def test_a_program_with_an_ignored_test_fails(self):
        done = self.run_suite(one=self.ASKS.replace("0 ignored", "2 ignored"), two=self.ASKS)
        self.assertEqual(done.returncode, 1, done.stdout)
        self.assertIn("FAIL one: 2 of its tests are ignored", done.stdout)
        self.assertIn("ok   two", done.stdout)

    def test_it_does_not_run_as_root(self):
        script(self.root / "path/id", "#!/bin/sh\necho 0\n")
        with unittest.mock.patch.dict(os.environ, PATH=f"{self.root / 'path'}:{os.environ['PATH']}"):
            done = self.run_suite(one=self.ASKS)
        self.assertEqual(done.returncode, 2, done.stdout)
        self.assertIn("another user than root", done.stdout)

    def test_it_does_not_run_while_the_source_build_is_in_its_place(self):
        script(self.built, "#!/bin/sh\necho the real one\n")
        done = self.run_suite(one=self.ASKS)
        self.assertEqual(done.returncode, 2, done.stdout)
        self.assertIn("is not the trap", done.stdout)

    def test_an_archive_without_a_binary_is_refused(self):
        (self.root / "archive/vtop-node").unlink()
        done = self.run_suite(one=self.ASKS)
        self.assertEqual(done.returncode, 2, done.stdout)


class Machine(unittest.TestCase):
    """What an executable is for, by its header."""

    ELF = b"\x7fELF" + bytes(14)
    MACH_O = b"\xcf\xfa\xed\xfe"

    def machine(self, head: bytes) -> str:
        with tempfile.TemporaryDirectory() as held:
            program = pathlib.Path(held) / "program"
            program.write_bytes(head.ljust(64, b"\0"))
            return suite.machine(program)

    def test_each_machine_a_release_is_for(self):
        self.assertEqual(self.machine(self.ELF + b"\x3e\x00"), "x86_64-linux")
        self.assertEqual(self.machine(self.ELF + b"\xb7\x00"), "aarch64-linux")
        self.assertEqual(self.machine(self.MACH_O + b"\x07\x00\x00\x01"), "x86_64-darwin")
        self.assertEqual(self.machine(self.MACH_O + b"\x0c\x00\x00\x01"), "aarch64-darwin")

    def test_anything_else_is_refused(self):
        for head in (self.ELF + b"\x28\x00", b"\xca\xfe\xba\xbe", b"#!/bin/sh\n"):
            with self.subTest(head), self.assertRaises(SystemExit):
                self.machine(head)


class Fetch(unittest.TestCase):
    """archive-fetch.sh in a small checkout, with stand-ins for gh and cosign. The archive's binaries are shell
    scripts, so what machine they are for comes from a stand-in too; `Machine` tests the real answer."""

    TARGET = "aarch64-unknown-linux-musl"

    def setUp(self):
        held = tempfile.TemporaryDirectory()
        self.addCleanup(held.cleanup)
        self.root = pathlib.Path(held.name).resolve()
        self.checkout = self.root / "checkout"
        for name in ("archive-fetch.sh", "compat/fetch-release.sh"):
            script(self.checkout / "scripts" / name, (REPO / "scripts" / name).read_text(encoding="utf-8"))
        script(self.checkout / "scripts/archive-suite.py", 'import os\nprint(os.environ["FAKE_MACHINE"])\n')
        script(self.checkout / "Cargo.toml", '[workspace.package]\nversion = "9.8.7"\n')
        script(self.checkout / "docs/page.md", "this commit\n")
        git = ("git", "-C", self.checkout, "-c", "user.name=t", "-c", "user.email=t@example.invalid")
        for command in (("init", "-q"), ("add", "."), ("commit", "-q", "-m", "one")):
            subprocess.run([*git, *command], check=True)
        self.head = subprocess.run([*git, "rev-parse", "HEAD"], check=True, text=True, stdout=subprocess.PIPE).stdout.strip()
        # gh hands out what is in `published`; cosign holds the commit in the certificate, SIGNED.
        self.published = self.root / "published"
        script(self.root / "path/gh", '''#!/bin/sh
case "$1 $2 $*" in
  "release view "*isDraft*) echo "draft=false prerelease=false"; exit ;;
  "release view "*) ls "$PUBLISHED"; exit ;;
esac
while [ "$1" != --dir ]; do shift; done
cp "$PUBLISHED"/* "$2"
''')
        script(self.root / "path/cosign", '''#!/bin/sh
[ "$1" = version ] && { echo "GitVersion: v3.0.2"; exit; }
while [ $# -gt 0 ]; do
  [ "$1" != --certificate-github-workflow-sha ] || [ "$2" = "$SIGNED" ] || exit 1
  shift
done
''')
        self.top = self.root / "build" / f"vtop-engine-9.8.7-{self.TARGET}"
        for name in ("vtopctl", "vtop-node"):
            script(self.top / name, f'#!/bin/sh\n[ -z "$GH_TOKEN$GITHUB_TOKEN" ] || exit 9\necho {name} 9.8.7\n')
        script(self.top / "docs/page.md", "this commit\n")

    def fetch(self, kind: str, name: str, **env: str) -> subprocess.CompletedProcess:
        archive = script(self.published / f"{self.top.name}.tar.gz", "")
        with tarfile.open(archive, "w:gz") as tar:
            tar.add(self.top, self.top.name)
        script(self.published / f"{archive.name}.sigstore.json", "{}")
        script(self.published / "SHA256SUMS", f"{hashlib.sha256(archive.read_bytes()).hexdigest()}  ./{archive.name}\n")
        return subprocess.run(
            [self.checkout / "scripts/archive-fetch.sh", kind, name, self.TARGET, self.root / "to"],
            text=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE, check=False,
            env={**os.environ, "PATH": f"{self.root / 'path'}:{os.environ['PATH']}", "PUBLISHED": str(self.published),
                 "SIGNED": self.head, "FAKE_MACHINE": "aarch64-linux", "GH_TOKEN": "secret", "GITHUB_TOKEN": "secret",
                 **env})

    def test_an_archive_of_this_commit_is_unpacked_and_its_programs_see_no_token(self):
        for kind, name in (("release", "v9.8.7"), ("run", "123")):
            with self.subTest(kind):
                done = self.fetch(kind, name)
                self.assertEqual(done.returncode, 0, done.stderr)
                self.assertTrue((pathlib.Path(done.stdout.strip()) / "vtopctl").is_file(), done.stdout)

    def refused(self, why: str, kind: str = "run", name: str = "123", **env: str):
        done = self.fetch(kind, name, **env)
        self.assertEqual((done.returncode, done.stdout), (1, ""), done.stderr)
        self.assertIn(why, done.stderr)

    def test_a_release_signed_for_another_commit_is_refused(self):
        self.refused(f"at commit {self.head}", "release", "v9.8.7", SIGNED="0" * 40)

    def test_an_archive_with_other_docs_or_none_is_refused(self):
        script(self.top / "docs/page.md", "another commit\n")
        self.refused("was built from another commit")
        shutil.rmtree(self.top / "docs")
        self.refused("has no docs/")

    def test_an_archive_for_another_machine_is_refused(self):
        self.refused("is for x86_64-linux", FAKE_MACHINE="x86_64-linux")


class Smoke(unittest.TestCase):
    def test_an_image_without_an_archive_is_refused(self):
        # A copy, in a directory of its own: the script empties ./data of its checkout.
        with tempfile.TemporaryDirectory() as held:
            root = pathlib.Path(held)
            smoke = script(root / "scripts/e2e-smoke.sh", (REPO / "scripts/e2e-smoke.sh").read_text(encoding="utf-8"))
            script(root / "path/docker", "#!/bin/sh\nexit 1\n")
            done = subprocess.run([smoke], text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, check=False,
                                  env={"PATH": f"{root / 'path'}:{os.environ['PATH']}", "ENGINE_IMAGE": "debian:12"})
        self.assertEqual(done.returncode, 2, done.stdout)
        self.assertIn("ENGINE_ARCHIVE names no archive", done.stdout)


if __name__ == "__main__":
    unittest.main()
