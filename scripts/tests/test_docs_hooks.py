"""Tests for the on_post_page hook in scripts/docs_hooks.py.

The hook names the phone header's two icon-only labels (menu and search) and
leaves every other label for the same inputs alone. Run from the repository
root:

    python3 -m unittest discover -s scripts/tests -p 'test_docs_hooks.py' -v
"""

from __future__ import annotations

import importlib.util
import pathlib
import sys
import unittest

SCRIPT = pathlib.Path(__file__).resolve().parent.parent / "docs_hooks.py"


def load():
    spec = importlib.util.spec_from_file_location("docs_hooks", SCRIPT)
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod
    spec.loader.exec_module(mod)
    return mod


MOD = load()

# The labels Material writes for the drawer and search inputs, as a built page
# carries them.
PAGE = """<header>
<label class="md-header__button md-icon" for="__drawer"><svg></svg></label>
<label class="md-header__button md-icon" for="__search"><svg></svg></label>
</header>
<label class="md-search__icon md-icon" for="__search"><svg></svg></label>
<label class="md-search__overlay" for="__search"></label>
<label class="md-nav__title" for="__drawer">VTOP Engine</label>
<label class="md-overlay" for="__drawer"></label>
"""

OTHERS = (
    '<label class="md-search__icon md-icon" for="__search">',
    '<label class="md-search__overlay" for="__search">',
    '<label class="md-nav__title" for="__drawer">',
    '<label class="md-overlay" for="__drawer">',
)


def run(html: str) -> str:
    return MOD.on_post_page(html, page=None, config={})


class HeaderLabels(unittest.TestCase):
    def test_both_header_labels_are_named(self):
        out = run(PAGE)
        self.assertIn(
            '<label class="md-header__button md-icon" for="__drawer" role="button" '
            'aria-label="Open menu" title="Open menu">',
            out,
        )
        self.assertIn(
            '<label class="md-header__button md-icon" for="__search" role="button" '
            'aria-label="Search" title="Search">',
            out,
        )

    def test_a_second_run_changes_nothing(self):
        once = run(PAGE)
        self.assertEqual(run(once), once)
        self.assertEqual(once.count("aria-label="), 2)

    def test_other_labels_for_the_same_inputs_are_untouched(self):
        out = run(PAGE)
        for tag in OTHERS:
            self.assertIn(tag, out, tag)

    def test_a_page_without_the_header_is_returned_as_is(self):
        html = "<p>no header here</p>"
        self.assertEqual(run(html), html)

    def test_a_tag_that_is_not_unique_is_left_alone(self):
        tag = '<label class="md-header__button md-icon" for="__search">'
        html = tag + tag
        self.assertEqual(run(html), html)


if __name__ == "__main__":
    unittest.main()
