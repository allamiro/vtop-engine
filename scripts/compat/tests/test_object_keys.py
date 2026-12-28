"""Tests for scripts/compat/object_keys.py (#743): the committed golden keys
are what the program computes, and the program is held to what released
binaries recorded.

Run with: python3 -m unittest discover -s scripts/compat/tests
"""

import contextlib
import io
import json
import pathlib
import shutil
import sys
import tempfile
import unittest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))

import object_keys  # noqa: E402


class ObjectKeys(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = pathlib.Path(self.tmp.name)
        for part in ("object-keys", "manifests"):
            shutil.copytree(object_keys.ROOT / object_keys.FIXTURES / part, self.root / object_keys.FIXTURES / part)

    def run_it(self, *args):
        said = io.StringIO()
        with contextlib.redirect_stderr(said), contextlib.redirect_stdout(said):
            code = object_keys.main(list(args), self.root)
        return code, said.getvalue()

    def test_the_committed_keys_are_what_the_program_computes(self):
        code, said = self.run_it()
        self.assertEqual(code, 0, said)
        before = (self.root / object_keys.KEYS).read_bytes()
        self.assertEqual(self.run_it("--write")[0], 0)
        self.assertEqual((self.root / object_keys.KEYS).read_bytes(), before)

    def test_an_edited_key_fails_and_write_computes_it_again(self):
        path = self.root / object_keys.KEYS
        before = path.read_bytes()
        path.write_bytes(before.replace(b".jsonl.zst", b".jsonl.zstd", 1))
        self.assertEqual(self.run_it()[0], 1)
        self.assertEqual(self.run_it("--write")[0], 0)
        self.assertEqual(path.read_bytes(), before)

    def test_rules_that_do_not_give_a_released_manifests_keys_write_nothing(self):
        manifest = next((self.root / object_keys.FIXTURES / "manifests").glob("v*/*.manifest.json"))
        document = json.loads(manifest.read_text())
        document["object"]["uri"] += "x"
        manifest.write_text(json.dumps(document))
        path = self.root / object_keys.KEYS
        path.write_bytes(path.read_bytes().replace(b".jsonl.zst", b".jsonl.zstd", 1))
        edited = path.read_bytes()
        code, said = self.run_it("--write")
        self.assertEqual(code, 1)
        self.assertIn("the release recorded", said)
        self.assertEqual(path.read_bytes(), edited)


if __name__ == "__main__":
    unittest.main()
