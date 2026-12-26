"""Checks on who writes the Actions caches, and on scripts/build-cache.sh.

GitHub keeps 10 GB of caches for the whole repository and throws the least
recently used out. What a pull request saves only that pull request can read,
so its caches took the room of main's, which every pull request reads. The
rules here keep that from coming back:

- only main saves: every step that writes a cache has main in its condition;
- one job saves each build cache, and every name restored has such a job;
- a build cache is saved by the last step of its job, after a success;
- the jobs of one build cache name the same target directory, which is part of
  what GitHub finds a cache by.

Run with: python3 -m unittest discover -s scripts/tests -p 'test_build_caches.py'
"""

import os
import pathlib
import re
import shutil
import subprocess
import tempfile
import unittest

import yaml

ROOT = pathlib.Path(__file__).resolve().parents[2]
SCRIPT = ROOT / "scripts/build-cache.sh"
MAIN = "github.ref == 'refs/heads/main'"
RESTORE = "./.github/actions/build-cache-restore"
SAVE = "./.github/actions/build-cache-save"


def jobs(root: pathlib.Path):
    """(file, job name, steps) of every job in the workflows."""
    for path in sorted((root / ".github/workflows").glob("*.y*ml")):
        for name, job in (yaml.safe_load(path.read_text()).get("jobs") or {}).items():
            yield path.name, name, job.get("steps") or []


def main_only(condition: object) -> bool:
    """Whether `if:` holds on main alone: main is one of its `&&` terms."""
    text = str(condition or "")
    return "||" not in text and MAIN in [term.strip() for term in text.split("&&")]


def problems(found) -> list[str]:
    out, saves, restores, targets = [], {}, {}, {}
    for file, job, steps in found:
        names = {s["id"]: s["with"]["name"] for s in steps if s.get("uses") == RESTORE and "id" in s}
        for number, step in enumerate(steps):
            uses, given = str(step.get("uses", "")), step.get("with") or {}
            at = f"{file}, job {job}, step {number + 1}"
            if uses.startswith("actions/cache@"):
                out.append(f"{at}: actions/cache saves on every event; use actions/cache/restore, and save on main")
            if re.match(r"actions/setup-|docker/setup-", uses) and given.get("cache"):
                out.append(f"{at}: `cache: {given['cache']}` saves on every event")
            writes = uses.startswith("actions/cache/save@") or uses == SAVE or given.get("cache-to")
            if writes and not main_only(step.get("if")):
                out.append(f"{at}: writes a cache without `{MAIN}` in its condition")
            if uses == RESTORE:
                restores.setdefault(given["name"], at)
                target = given.get("target", "target")
                if targets.setdefault(given["name"], target) != target:
                    out.append(f"{at}: `{given['name']}` is restored with another target elsewhere")
            if uses == SAVE:
                if number != len(steps) - 1:
                    out.append(f"{at}: a build cache is saved by the last step of the job")
                if re.search(r"always\(\)|failure\(\)|cancelled\(\)", str(step.get("if"))):
                    out.append(f"{at}: a job that failed must not save its build cache")
                source = re.search(r"steps\.([\w-]+)\.outputs\.key", str(given.get("key")))
                name = names.get(source[1]) if source else None
                if name and given.get("target", "target") != targets[name]:
                    out.append(f"{at}: `{name}` is saved with another target than it is restored with")
                if name is None:
                    out.append(f"{at}: the key is not that of a build-cache-restore step of this job")
                elif name in saves:
                    out.append(f"{at}: `{name}` is already saved by {saves[name]}")
                else:
                    saves[name] = at
    for name, at in restores.items():
        if name not in saves:
            out.append(f"{at}: no job saves the build cache `{name}`")
    return out


def restore(name="a", id="cache"):
    return {"id": id, "uses": RESTORE, "with": {"name": name}}


def save(condition=f"{MAIN} && steps.cache.outputs.hit != 'true'", id="cache"):
    return {"if": condition, "uses": SAVE, "with": {"key": "${{ steps.%s.outputs.key }}" % id}}


class WhoWrites(unittest.TestCase):
    def test_the_workflows_keep_the_rules(self):
        self.assertEqual(problems(jobs(ROOT)), [])

    def test_the_rules_find_what_they_are_for(self):
        build = {"run": "cargo build"}
        image = {"uses": "docker/build-push-action@abc", "with": {"cache-to": "type=gha"}}
        cases = [
            ("saves on every event", [{"uses": "actions/cache@abc", "with": {}}]),
            ("saves on every event", [{"uses": "actions/setup-python@abc", "with": {"cache": "pip"}}]),
            ("in its condition", [{"uses": "actions/cache/save@abc", "with": {}}]),
            ("in its condition", [image]),
            ("in its condition", [restore(), save("github.event_name != 'pull_request'")]),
            ("in its condition", [restore(), save(f"{MAIN} || steps.cache.outputs.hit != 'true'")]),
            ("the last step", [restore(), save(), build]),
            ("a job that failed", [restore(), save(f"always() && {MAIN}")]),
            ("the key is not that of", [restore(), save(id="other")]),
            ("no job saves", [restore()]),
        ]
        for number, (message, steps) in enumerate(cases):
            with self.subTest(number):
                self.assertIn(message, "\n".join(problems([("w.yml", "j", steps)])))
        twice = [("w.yml", "one", [restore(), save()]), ("w.yml", "two", [restore(), save()])]
        self.assertIn("already saved by w.yml, job one", "\n".join(problems(twice)))
        other = {**restore(), "with": {"name": "a", "target": "fuzz/target"}}
        self.assertIn("another target elsewhere", "\n".join(problems([("w.yml", "one", [restore(), save()]), ("w.yml", "two", [other])])))
        self.assertIn("another target than", "\n".join(problems([("w.yml", "one", [other, save()])])))
        good = [("w.yml", "one", [restore(), build, save()]), ("w.yml", "two", [restore()]),
                ("w.yml", "three", [{**image, "if": MAIN}])]
        self.assertEqual(problems(good), [])


LOCK = """version = 4

[[package]]
name = "ours"
version = "{ours}"
dependencies = [
 "theirs",
]

[[package]]
name = "theirs"
version = "{theirs}"
source = "registry+https://github.com/rust-lang/crates.io-index"
checksum = "00"
"""

MANIFEST = """[workspace.package]
version = "{ours}"

[workspace.dependencies]
# a comment
theirs = {{ version = "2", features = ["{feature}"] }}
ours = {{ path = "crates/ours", version = "{ours}" }}

[[test]]
name = "{test}"

[profile.release]
opt-level = {level}
"""

RUSTC = "#!/bin/sh\necho \"rustc $FAKE_RUSTC\"\n"
# `metadata` answers with one package of ours and one from the registry;
# `clean` writes its arguments down.
CARGO = """#!/bin/sh
case "$1" in
  metadata) echo '{"packages": [{"name": "ours", "source": null}, {"name": "theirs", "source": "registry+x"}]}' ;;
  clean) echo "$*" >> "$FAKE_LOG" ;;
esac
"""


class Script(unittest.TestCase):
    def setUp(self):
        self.dir = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.dir)
        self.log = self.dir / "log"
        (self.dir / "bin").mkdir()
        for name, text in (("rustc", RUSTC), ("cargo", CARGO)):
            (self.dir / "bin" / name).write_text(text)
            (self.dir / "bin" / name).chmod(0o755)

    def run_script(self, *args, rustc="1.0"):
        env = {**os.environ, "PATH": f"{self.dir}/bin:{os.environ['PATH']}", "FAKE_RUSTC": rustc, "FAKE_LOG": str(self.log)}
        return subprocess.run(["bash", str(SCRIPT), *args], env=env, capture_output=True, text=True)

    def key(self, ours="1.0.0", theirs="2.0.0", rustc="1.0", feature="a", test="t", level="3", fuzzer="0.4"):
        (self.dir / "fuzz").mkdir(exist_ok=True)
        (self.dir / "Cargo.lock").write_text(LOCK.format(ours=ours, theirs=theirs))
        (self.dir / "Cargo.toml").write_text(MANIFEST.format(ours=ours, feature=feature, test=test, level=level))
        (self.dir / "fuzz/Cargo.toml").write_text(f'[dependencies]\nlibfuzzer-sys = "{fuzzer}"\n')
        done = self.run_script("key", str(self.dir), rustc=rustc)
        self.assertEqual(done.returncode, 0, done.stderr)
        self.assertRegex(done.stdout, r"\Av[0-9]+-[0-9a-f]{12}-[0-9a-f]{16}\n\Z")
        return done.stdout.strip()

    def test_the_key_follows_the_compiler_and_the_dependencies_only(self):
        key = self.key()
        self.assertEqual(self.key(ours="1.0.1"), key)
        self.assertEqual(self.key(test="another"), key)
        for change in ({"theirs": "2.0.1"}, {"feature": "b"}, {"level": "2"}, {"fuzzer": "0.5"}):
            with self.subTest(change):
                self.assertNotEqual(self.key(**change), key)
        # The part before the last dash is what a pull request falls back to.
        self.assertEqual(self.key(theirs="2.0.1").rsplit("-", 1)[0], key.rsplit("-", 1)[0])
        self.assertNotEqual(self.key(rustc="1.1").rsplit("-", 1)[0], key.rsplit("-", 1)[0])

    def test_a_missing_file_is_an_error(self):
        for name in ("Cargo.lock", "Cargo.toml", "fuzz/Cargo.toml"):
            self.key()
            (self.dir / name).unlink()
            self.assertNotEqual(self.run_script("key", str(self.dir)).returncode, 0, name)

    @unittest.skipUnless(shutil.which("jq"), "needs jq")
    def test_the_trim_names_our_packages_in_both_profiles(self):
        done = self.run_script("trim", str(self.dir), "some-triple")
        self.assertEqual(done.returncode, 0, done.stderr)
        lines = self.log.read_text().splitlines()
        self.assertEqual(len(lines), 4)
        for profile in ("dev", "release"):
            of_it = [line for line in lines if f"--profile {profile}" in line]
            self.assertEqual(["--target some-triple" in line for line in of_it], [False, True])
        for line in lines:
            self.assertTrue(line.endswith("-p ours"), line)


if __name__ == "__main__":
    unittest.main()
