"""Tests for scripts/ci-test-log.py."""

import importlib.util
import io
import pathlib
import subprocess
import sys
import tempfile
import unittest

SCRIPT = pathlib.Path(__file__).resolve().parents[1] / "ci-test-log.py"
SPEC = importlib.util.spec_from_file_location("ci_test_log", SCRIPT)
LOG = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(LOG)

REPLICA = "replica 00000000-0000-0000-0000-{:012d} of range events.v1: its log is written again, {} s after\n"


def run(lines):
    out = io.StringIO()
    left_out, failures = LOG.follow(lines, out)
    return out.getvalue(), left_out, failures


class Repeats(unittest.TestCase):
    def test_lines_that_differ_in_numbers_and_ids_are_shown_a_few_times(self):
        out, left_out, failures = run([REPLICA.format(n, n) for n in range(1000)])
        self.assertEqual(out.count("written again"), LOG.REPEATS)
        self.assertEqual(sum(left_out.values()), 1000 - LOG.REPEATS)
        self.assertEqual(failures, [])

    def test_every_result_is_shown(self):
        lines = [f"test case_{n} ... ok\n" for n in range(500)]
        out, left_out, _ = run(lines)
        self.assertEqual(out, "".join(lines))
        self.assertEqual(left_out, {})

    def test_the_part_on_the_failures_is_whole(self):
        flood = [REPLICA.format(n, n) for n in range(100)]
        inside = ["failures:\n", "---- a_test stdout ----\n", *flood, "test result: FAILED. 0 passed; 1 failed; 0 ignored\n"]
        out, _, _ = run([*flood, *inside, *flood])
        self.assertIn("".join(inside), out)
        self.assertEqual(out.count("written again"), LOG.REPEATS + 100)

    def test_a_line_of_a_test_that_looks_like_the_result_does_not_end_that_part(self):
        flood = [REPLICA.format(n, n) for n in range(100)]
        out, _, _ = run(["failures:\n", "test result: of the inner run\n", *flood])
        self.assertEqual(out.count("written again"), 100)

    def test_the_message_of_every_panic_is_shown(self):
        lines = []
        for n in range(100):
            lines += [f"thread 't{n}' ({n}) panicked at src/a.rs:{n}:5:\n", f"left: {n}\n"]
        out, _, _ = run(lines)
        self.assertEqual(out, "".join(lines))

    def test_the_code_and_place_of_every_compile_error_are_shown(self):
        lines = [x for n in range(50) for x in ("error[E0308]: mismatched types\n", f"   --> src/a.rs:{n}:5\n")]
        out, _, _ = run(lines)
        self.assertEqual(out, "".join(lines))

    def test_empty_lines_do_not_count(self):
        out, left_out, _ = run(["\n"] * 100)
        self.assertEqual(out, "\n" * 100)
        self.assertEqual(left_out, {})


class Failures(unittest.TestCase):
    def test_a_failed_test_behind_a_flood_is_named(self):
        flood = [REPLICA.format(n, n) for n in range(1000)]
        out, _, failures = run([*flood, "test sweep::a_disk ... FAILED\n", *flood])
        self.assertIn("test sweep::a_disk ... FAILED\n", out)
        self.assertEqual(failures, ["the test sweep::a_disk failed"])

    def test_a_result_that_another_line_cuts_in_two_is_named(self):
        lines = ["test it_fails ... replica 7: injected storage failure\n", "FAILED\n"]
        lines += ["ok\n"] * 50
        lines += ["failures:\n", "\n", "---- it_fails stdout ----\n", "one is not two\n"]
        out, _, failures = run(lines)
        self.assertEqual(out, "".join(lines))
        self.assertEqual(failures, ["the test it_fails failed"])

    def test_a_stack_overflow_is_named_once(self):
        _, _, failures = run([
            "thread 'cli::meta' (4711) has overflowed its stack\n",
            "thread 'cli::meta' (4711) has overflowed its stack\n",
            "fatal runtime error: stack overflow, aborting\n",
        ])
        self.assertEqual(failures, ["the test cli::meta overflowed its stack"])

    def test_what_does_not_compile_and_a_signal_are_named(self):
        _, _, failures = run([
            "error: could not compile `vtop-log` (lib) due to 1 previous error\n",
            "  process didn't exit successfully: `/t/deps/vtop-1` (signal: 6, SIGABRT: process abort signal)\n",
        ])
        self.assertEqual(len(failures), 2)
        self.assertIn("could not compile `vtop-log`", failures[0])
        self.assertIn("SIGABRT", failures[1])

    def test_cargo_writes_in_colour(self):
        line = "\x1b[1m\x1b[91merror\x1b[0m: could not compile `vtop-log` (lib)\n"
        out, _, failures = run([line])
        self.assertEqual(out, line)
        self.assertEqual(failures, ["could not compile `vtop-log` (lib)"])

    def test_a_program_that_ends_by_itself_is_named(self):
        _, _, failures = run([
            "error: test failed, to rerun pass `-p vtop-cli --test a`\n",
            "  process didn't exit successfully: `/t/a` (exit status: 3)\n",
        ])
        self.assertEqual(len(failures), 2)
        self.assertIn("--test a", failures[0])
        self.assertIn("exit status: 3", failures[1])

    def test_a_program_of_which_a_test_failed_is_named_once(self):
        _, _, failures = run([
            "error: test failed, to rerun pass `-p vtop-cli --test a`\n",
            "  process didn't exit successfully: `/t/a` (exit status: 101)\n",
        ])
        self.assertEqual(len(failures), 1)

    def test_an_error_the_code_prints_is_not_a_failure(self):
        _, _, failures = run(["error: replica 1: it cannot write its log\n", "test a ... ok\n"])
        self.assertEqual(failures, [])


class Program(unittest.TestCase):
    def pipe(self, script, full):
        return subprocess.run(
            ["bash", "-c", f'set -o pipefail; {script} | "$0" "$1" --full "$2"', sys.executable, str(SCRIPT), full],
            capture_output=True, timeout=60,
        )

    def test_the_exit_code_is_the_one_of_the_tests_and_the_file_has_every_line(self):
        with tempfile.TemporaryDirectory() as directory:
            full = f"{directory}/full.log"
            loop = 'for n in $(seq 1 300); do echo "replica $n is back"; done'
            done = self.pipe(f'{{ {loop}; echo "test a ... FAILED"; exit 101; }}', full)
            self.assertEqual(done.returncode, 101)
            self.assertIn(b"::error::the test a failed", done.stdout)
            self.assertIn(b"280 repeated lines were left out", done.stdout)
            self.assertEqual(len(pathlib.Path(full).read_text().splitlines()), 301)
            self.assertEqual(self.pipe(f"{{ {loop}; }}", full).returncode, 0)

    def test_bytes_that_are_no_text_do_not_stop_it(self):
        with tempfile.TemporaryDirectory() as directory:
            done = self.pipe(r"printf '\377\376\ntest a ... ok\n'", f"{directory}/full.log")
            self.assertEqual(done.returncode, 0)
            self.assertIn(b"test a ... ok", done.stdout)


if __name__ == "__main__":
    unittest.main()
