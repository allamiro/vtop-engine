"""Checks that nothing on this release line saves an Actions cache, one workflow aside.

GitHub keeps 10 GB of caches for the whole repository and throws the least
recently used out. main's own caches need most of that, and what a pull request
saves only that pull request can read. So main saves, and this line only reads
what main saved.

Run with: python3 -m unittest discover -s scripts/tests -p 'test_no_cache_saves.py'
"""

import pathlib
import re
import unittest

import yaml

ROOT = pathlib.Path(__file__).resolve().parents[2]
# The only two steps with "cache" in their name that never write one.
READ_ONLY = re.compile(r"actions/cache/restore@|\./\.github/actions/build-cache-restore$")

# The one workflow that still saves. GitHub starts a schedule from main only, so
# on this line it never runs at night: only for a pull request that changes it
# or fuzz/, or by hand. A change to it would start it, and one of its mutation
# legs no longer ends within its time limit on this line.
EXCEPTION = "fuzz-nightly.yml"

# The names main saves under (build-cache-save on main). Another one finds nothing.
NAMES = {
    "cargo", "debug-binaries", "debug-binaries-postgres", "file-source", "fuzz", "kafka-it",
    "loom", "msrv", "pg", "registry", "release-binaries", "s3-compat",
}


def steps(node):
    """Every step anywhere in a workflow or an action."""
    if isinstance(node, dict):
        if "uses" in node or "run" in node:
            yield node
        node = list(node.values())
    if isinstance(node, list):
        for item in node:
            yield from steps(item)


def problems(text: str) -> list[str]:
    """What in a workflow or an action saves a cache, or reads one that main does not save."""
    out = []
    for step in steps(yaml.safe_load(text)):
        uses, given = str(step.get("uses", "")), step.get("with") or {}
        if "cache" in uses.split("@")[0].lower() and not READ_ONLY.match(uses):
            out.append(f"`{uses}` saves a cache; use actions/cache/restore or build-cache-restore")
        if uses.endswith("/build-cache-restore") and given.get("name") not in NAMES:
            out.append(f"main saves no cache named `{given.get('name')}`")
        if re.match(r"[\w-]+/setup-", uses) and str(given.get("cache", "false")).lower() != "false":
            out.append(f"`{uses}` saves a cache with `cache: {given['cache']}`")
        if given.get("cache-to") or "--cache-to" in str(step.get("run", "")):
            out.append("a docker build saves its layers with `cache-to`")
    return out


class NoCacheSaves(unittest.TestCase):
    def test_nothing_on_this_line_saves_a_cache(self):
        files = sorted((ROOT / ".github").glob("workflows/*.y*ml")) + sorted((ROOT / ".github").glob("actions/*/action.y*ml"))
        self.assertGreater(len(files), 20)
        for path in files:
            with self.subTest(file=str(path.relative_to(ROOT))):
                found = problems(path.read_text())
                if path.name == EXCEPTION:
                    self.assertTrue(found, "it saves nothing any more, so it is no exception")
                else:
                    self.assertEqual(found, [])

    def test_the_rule_finds_each_way_to_save_and_a_wrong_name(self):
        for step in (
            "{uses: actions/cache@0123 }",
            "{uses: actions/cache/save@0123 }",
            "{uses: ./.github/actions/build-cache-save }",
            "{uses: ./.github/actions/build-cache-restore, with: {name: cargos}}",
            "{uses: Swatinem/rust-cache@0123 }",
            "{uses: actions/setup-python@0123, with: {cache: pip}}",
            "{uses: docker/build-push-action@0123, with: {cache-to: 'type=gha,mode=max'}}",
            "{run: 'docker buildx build --cache-to type=gha .'}",
        ):
            for text in (f"jobs: {{a: {{steps: [{step}]}}}}", f"runs: {{steps: [{step}]}}"):
                with self.subTest(text=text):
                    self.assertEqual(len(problems(text)), 1)

    def test_the_rule_lets_a_step_read(self):
        for step in (
            "{uses: actions/cache/restore@0123 }",
            "{uses: ./.github/actions/build-cache-restore, with: {name: cargo}}",
            "{uses: actions/setup-python@0123, with: {python-version: '3.12'}}",
            "{uses: docker/build-push-action@0123, with: {cache-from: 'type=gha,scope=ci-image'}}",
        ):
            with self.subTest(step=step):
                self.assertEqual(problems(f"jobs: {{a: {{steps: [{step}]}}}}"), [])


if __name__ == "__main__":
    unittest.main()
