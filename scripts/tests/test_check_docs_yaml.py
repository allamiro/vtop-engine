"""Tests for scripts/check-docs-yaml.py.

Run from the repository root (needs PyYAML, which docs/requirements.txt pins):

    python3 -m unittest discover -s scripts/tests -p 'test_check_docs_yaml.py' -v
"""

from __future__ import annotations

import importlib.util
import io
import pathlib
import tempfile
import unittest
from contextlib import redirect_stdout

SCRIPT = pathlib.Path(__file__).resolve().parent.parent / "check-docs-yaml.py"


def load():
    spec = importlib.util.spec_from_file_location("check_docs_yaml", SCRIPT)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


MOD = load()


def run(page: str) -> tuple[int, str]:
    """The check on a repository whose only docs page is `page`."""
    with tempfile.TemporaryDirectory() as root:
        root = pathlib.Path(root)
        (root / "docs" / "operate").mkdir(parents=True)
        (root / "README.md").write_text("# VTOP\n", encoding="utf-8")
        (root / "docs" / "operate" / "page.md").write_text(page, encoding="utf-8")
        out = io.StringIO()
        with redirect_stdout(out):
            code = MOD.main(["check", str(root)])
        return code, out.getvalue()


class DocsYaml(unittest.TestCase):
    def refused(self, page: str, *needles: str) -> None:
        code, out = run(page)
        self.assertEqual(code, 1, out)
        for needle in ("docs/operate/page.md:3: ", *needles):
            self.assertIn(needle, out)

    def test_one_document_per_block_passes(self):
        page = (
            "# Page\n\n```yaml\nkind: A\n```\n\n"
            "1. In a list:\n\n   ```yml\n   ---\n   kind: B\n   items:\n     - !Ref c\n   ```\n\n"
            "```bash\nkey: [not yaml\n```\n"
        )
        code, out = run(page)
        self.assertEqual(code, 0, out)
        self.assertIn("each of the 2 yaml blocks", out)

    def test_two_documents_in_one_block_are_refused(self):
        page = "# Page\n\n```yaml\nkind: A\n---\nkind: B\n```\n"
        self.refused(page, "one YAML document")

    def test_invalid_yaml_is_refused(self):
        self.refused("# Page\n\n```yaml\nkey: [1, 2\n```\n", "one YAML document")

    def test_a_repeated_key_is_refused(self):
        page = "# Page\n\n```yaml\nlist:\n  - name: a\n    name: b\n```\n"
        self.refused(page, "repeats the key `name`", "line 3 of the block")

    def test_an_empty_and_an_unclosed_block_are_refused(self):
        self.refused("# Page\n\n```yaml\n# nothing\n```\n", "is empty")
        self.refused("# Page\n\n```yaml\nkey: 1\n", "is never closed")

    def test_no_block_at_all_is_refused(self):
        code, out = run("# Page\n")
        self.assertEqual(code, 1, out)
        self.assertIn("no yaml block found", out)

    def test_the_repository_passes(self):
        count, problems = MOD.check(SCRIPT.parent.parent)
        self.assertEqual(problems, [])
        self.assertGreater(count, 30)


if __name__ == "__main__":
    unittest.main()
