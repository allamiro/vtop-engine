"""Tests for scripts/mutants-gate.py (#729).

Run from the repository root:

    python3 -m unittest discover -s scripts/tests -p 'test_mutants_gate.py'

Each case writes a crafted `outcomes.json` in the shape cargo-mutants
writes it (a `Baseline` scenario, then one `{"Mutant": {...}}` scenario per
mutant with its `summary`) and runs the gate on it as CI does.
"""

import importlib.util
import json
import pathlib
import subprocess
import sys
import tempfile
import unittest

SCRIPT = pathlib.Path(__file__).resolve().parents[1] / "mutants-gate.py"

_spec = importlib.util.spec_from_file_location("mutants_gate", SCRIPT)
gate = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(gate)

STATE = "crates/vtop-core/src/state_machine.rs"
REPLAY = "crates/vtop-core/src/replay.rs"


def mutant(file, line, summary, name=None, replacement="true"):
    body = {
        "package": "vtop-core",
        "file": file,
        "function": {"function_name": "transition", "return_type": "-> bool"},
        "span": {"start": {"line": line, "column": 5}, "end": {"line": line, "column": 9}},
        "replacement": replacement,
        "genre": "FnValue",
    }
    if name is not None:
        body["name"] = name
    return {"scenario": {"Mutant": body}, "summary": summary, "log_path": "log", "phase_results": []}


def baseline(summary="Success"):
    return {"scenario": "Baseline", "summary": summary, "log_path": "log", "phase_results": []}


def outcomes(*entries, finished=True):
    # cargo-mutants rewrites outcomes.json as the run goes and sets
    # `end_time` only when the whole campaign has finished.
    return {
        "outcomes": list(entries),
        "cargo_mutants_version": "27.1.0",
        "start_time": "2026-11-14T10:00:00Z",
        "end_time": "2026-11-14T10:09:00Z" if finished else None,
    }


class GateRun:
    """Run the script as CI does and keep its exit code and output."""

    def __init__(self, document, *args):
        with tempfile.TemporaryDirectory() as tmp:
            path = pathlib.Path(tmp) / "outcomes.json"
            if isinstance(document, str):
                path.write_text(document)
            elif document is not None:
                path.write_text(json.dumps(document))
            summary = pathlib.Path(tmp) / "summary.md"
            proc = subprocess.run(
                [sys.executable, str(SCRIPT), "--outcomes", str(path), "--summary", str(summary), *args],
                capture_output=True,
                text=True,
                check=False,
            )
            self.code = proc.returncode
            self.out = proc.stdout + proc.stderr
            self.summary = summary.read_text() if summary.exists() else ""


class ScoreTest(unittest.TestCase):
    def test_all_caught_passes(self):
        run = GateRun(
            outcomes(baseline(), mutant(STATE, 10, "CaughtMutant"), mutant(REPLAY, 20, "CaughtMutant")),
            "--min-score", "0.90",
        )
        self.assertEqual(run.code, 0, run.out)
        self.assertIn("1.000", run.out)

    def test_a_missed_mutant_below_the_threshold_fails_and_is_named(self):
        run = GateRun(
            outcomes(
                baseline(),
                mutant(STATE, 10, "CaughtMutant"),
                mutant(REPLAY, 42, "MissedMutant", name="crates/vtop-core/src/replay.rs:42:5: replace rewind -> bool with true"),
            ),
            "--min-score", "0.90",
        )
        self.assertEqual(run.code, 1, run.out)
        self.assertIn("replace rewind -> bool with true", run.out)
        self.assertIn("0.500", run.out)
        self.assertIn("replace rewind -> bool with true", run.summary)

    def test_a_missed_mutant_without_a_name_is_still_located(self):
        run = GateRun(
            outcomes(baseline(), mutant(REPLAY, 42, "MissedMutant", replacement="false")),
            "--min-score", "0.90",
        )
        self.assertEqual(run.code, 1, run.out)
        self.assertIn(f"{REPLAY}:42", run.out)
        self.assertIn("false", run.out)

    def test_exactly_at_the_threshold_passes(self):
        caught = [mutant(STATE, n, "CaughtMutant") for n in range(9)]
        run = GateRun(outcomes(baseline(), *caught, mutant(STATE, 99, "MissedMutant")), "--min-score", "0.90")
        self.assertEqual(run.code, 0, run.out)

    def test_unviable_mutants_are_excluded_from_the_score(self):
        unviable = [mutant(STATE, n, "Unviable") for n in range(50)]
        run = GateRun(outcomes(baseline(), mutant(STATE, 1, "CaughtMutant"), *unviable), "--min-score", "1.0")
        self.assertEqual(run.code, 0, run.out)
        self.assertIn("50 unviable", run.out)

    def test_timeouts_count_against_the_score(self):
        run = GateRun(
            outcomes(baseline(), mutant(STATE, 1, "CaughtMutant"), mutant(STATE, 2, "Timeout")),
            "--min-score", "0.90",
        )
        self.assertEqual(run.code, 1, run.out)
        self.assertIn("1 timeout", run.out)

    def test_per_file_scores_are_reported(self):
        run = GateRun(
            outcomes(
                baseline(),
                mutant(STATE, 1, "CaughtMutant"),
                mutant(REPLAY, 2, "CaughtMutant"),
                mutant(REPLAY, 3, "MissedMutant"),
            ),
            "--min-score", "0.5",
        )
        self.assertEqual(run.code, 0, run.out)
        self.assertRegex(run.out, r"state_machine\.rs\s+1 caught\s+0 missed\s+0 timeout\s+0 unviable\s+score 1\.000")
        self.assertRegex(run.out, r"replay\.rs\s+1 caught\s+1 missed\s+0 timeout\s+0 unviable\s+score 0\.500")


class RefusalTest(unittest.TestCase):
    def test_no_viable_mutants_is_refused_not_passed(self):
        run = GateRun(outcomes(baseline(), mutant(STATE, 1, "Unviable")), "--min-score", "0.9")
        self.assertEqual(run.code, 2, run.out)
        self.assertIn("no viable mutants", run.out)

    def test_empty_outcomes_are_refused(self):
        run = GateRun(outcomes(), "--min-score", "0.9")
        self.assertEqual(run.code, 2, run.out)

    def test_a_missing_file_is_refused(self):
        run = GateRun(None, "--min-score", "0.9")
        self.assertEqual(run.code, 2, run.out)
        self.assertIn("cannot read", run.out)

    def test_invalid_json_is_refused(self):
        run = GateRun("{not json", "--min-score", "0.9")
        self.assertEqual(run.code, 2, run.out)

    def test_a_failed_baseline_is_refused(self):
        run = GateRun(outcomes(baseline("Failure"), mutant(STATE, 1, "CaughtMutant")), "--min-score", "0.9")
        self.assertEqual(run.code, 2, run.out)
        self.assertIn("baseline", run.out)

    def test_an_unclassified_mutant_outcome_is_refused(self):
        # `Success` for a mutant is what a --check-only run records: nothing
        # was tested, so it is not evidence either way.
        run = GateRun(outcomes(baseline(), mutant(STATE, 1, "Success")), "--min-score", "0.9")
        self.assertEqual(run.code, 2, run.out)
        self.assertIn("Success", run.out)

    def test_an_expected_file_with_no_viable_mutant_is_refused(self):
        # A rename that drops replay.rs out of `--file` must not pass the gate
        # on state_machine.rs alone.
        run = GateRun(
            outcomes(baseline(), mutant(STATE, 1, "CaughtMutant")),
            "--min-score", "0.9", "--expect-file", STATE, "--expect-file", REPLAY,
        )
        self.assertEqual(run.code, 2, run.out)
        self.assertIn(REPLAY, run.out)

    def test_an_unfinished_run_is_refused(self):
        # Review of #766: a run that died after one caught mutant per file
        # leaves a partial outcomes.json with no end_time; scoring it would
        # pass on mutants that were never tested.
        partial = outcomes(
            baseline(), mutant(STATE, 1, "CaughtMutant"), mutant(REPLAY, 2, "CaughtMutant"), finished=False
        )
        run = GateRun(partial, "--min-score", "0.9", "--expect-file", STATE, "--expect-file", REPLAY)
        self.assertEqual(run.code, 2, run.out)
        self.assertIn("did not finish", run.out)
        del partial["end_time"]
        self.assertEqual(GateRun(partial, "--min-score", "0.9").code, 2)

    def test_a_threshold_outside_zero_to_one_is_refused(self):
        run = GateRun(outcomes(baseline(), mutant(STATE, 1, "CaughtMutant")), "--min-score", "90")
        self.assertEqual(run.code, 2, run.out)


class ReportOnlyTest(unittest.TestCase):
    def test_report_only_never_fails_on_the_score(self):
        run = GateRun(
            outcomes(baseline(), mutant(STATE, 1, "MissedMutant")),
            "--report-only",
        )
        self.assertEqual(run.code, 0, run.out)
        self.assertIn("report only", run.out)
        self.assertIn("score 0.000", run.summary)


FENCE = "crates/vtop-state/src/fence.rs"
STORE = "crates/vtop-state/src/store.rs"


class FileThresholdTest(unittest.TestCase):
    """--file-min-score: each file of the recovery path is gated on its own
    measured score (the maintainer's rule on #729), not on the total, so a
    well-tested file cannot carry one that is not."""

    def three_of_four(self, path):
        return [mutant(path, n, "CaughtMutant") for n in range(3)] + [mutant(path, 9, "MissedMutant")]

    def test_a_rounded_score_does_not_appear_to_meet_the_gate(self):
        # The first full run across shards caught 834 of 907 viable mutants.
        entries = [mutant(FENCE, n, "CaughtMutant" if n < 834 else "MissedMutant") for n in range(907)]
        for flag, limit in (("--file-min-score", f"{FENCE}=0.92"), ("--min-score", "0.92")):
            run = GateRun(outcomes(baseline(), *entries), flag, limit)
            self.assertEqual(run.code, 1)
            self.assertIn("0.9195", run.summary)
            self.assertIn("0.9195", run.out.splitlines()[-1])

    def test_every_file_at_or_above_its_threshold_passes(self):
        run = GateRun(
            outcomes(baseline(), *self.three_of_four(FENCE), mutant(STORE, 1, "CaughtMutant")),
            "--file-min-score", f"{FENCE}=0.75",
            "--file-min-score", f"{STORE}=1.0",
        )
        self.assertEqual(run.code, 0, run.out)
        self.assertRegex(run.out, r"fence\.rs\s+3 caught\s+1 missed.*score 0\.750\s+\(threshold 0\.750\)")

    def test_one_file_below_its_threshold_fails_although_the_total_passes(self):
        caught = [mutant(STORE, n, "CaughtMutant") for n in range(20)]
        run = GateRun(
            outcomes(baseline(), *self.three_of_four(FENCE), *caught),
            "--min-score", "0.90",
            "--file-min-score", f"{FENCE}=0.80",
            "--file-min-score", f"{STORE}=0.80",
        )
        self.assertEqual(run.code, 1, run.out)
        self.assertIn(f"{FENCE} scores 0.750, below its threshold 0.800", run.out)
        self.assertNotIn(f"{STORE} scores", run.out)
        self.assertIn("score 0.958", run.out)

    def test_a_timeout_counts_against_the_file(self):
        run = GateRun(
            outcomes(baseline(), mutant(FENCE, 1, "CaughtMutant"), mutant(FENCE, 2, "Timeout")),
            "--file-min-score", f"{FENCE}=0.80",
        )
        self.assertEqual(run.code, 1, run.out)
        self.assertIn("scores 0.500", run.out)

    def test_unviable_mutants_do_not_count_for_the_file(self):
        unviable = [mutant(FENCE, n, "Unviable") for n in range(10)]
        run = GateRun(
            outcomes(baseline(), mutant(FENCE, 1, "CaughtMutant"), *unviable),
            "--file-min-score", f"{FENCE}=1.0",
        )
        self.assertEqual(run.code, 0, run.out)

    def test_a_gated_file_with_no_viable_mutant_is_refused(self):
        run = GateRun(
            outcomes(baseline(), mutant(STORE, 1, "CaughtMutant"), mutant(FENCE, 2, "Unviable")),
            "--file-min-score", f"{FENCE}=0.80",
        )
        self.assertEqual(run.code, 2, run.out)
        self.assertIn(f"{FENCE} has no viable mutant", run.out)

    def test_a_malformed_file_threshold_is_refused(self):
        document = outcomes(baseline(), mutant(FENCE, 1, "CaughtMutant"))
        for bad in [FENCE, f"{FENCE}=", f"{FENCE}=high", f"{FENCE}=80", f"=0.8"]:
            with self.subTest(bad=bad):
                self.assertEqual(GateRun(document, "--file-min-score", bad).code, 2)

    def test_a_file_named_twice_is_refused(self):
        run = GateRun(
            outcomes(baseline(), mutant(FENCE, 1, "CaughtMutant")),
            "--file-min-score", f"{FENCE}=0.80",
            "--file-min-score", f"{FENCE}=0.90",
        )
        self.assertEqual(run.code, 2, run.out)

    def test_no_threshold_at_all_is_refused(self):
        run = GateRun(outcomes(baseline(), mutant(FENCE, 1, "CaughtMutant")))
        self.assertEqual(run.code, 2, run.out)

    def test_report_only_ignores_the_file_thresholds(self):
        run = GateRun(
            outcomes(baseline(), mutant(FENCE, 1, "MissedMutant")),
            "--report-only",
            "--file-min-score", f"{FENCE}=0.80",
        )
        self.assertEqual(run.code, 0, run.out)


SOURCE = "crates/vtop-adapters/src/file_source.rs"


class ShardedRunTest(unittest.TestCase):
    """Several --outcomes: one campaign cut up with cargo-mutants' --shard.
    A file is gated on its score over all the shards, and only when every
    mutant of the unsharded list was tested, once."""

    def shard(self, *numbered, finished=True, base="Success"):
        entries = [mutant(SOURCE, n, summary, name=f"{SOURCE}:{n}:5: m") for n, summary in numbered]
        return outcomes(baseline(base), *entries, finished=finished)

    def gate(self, shards, listed, *args, threshold="0.75"):
        """Run the script on these shards; None is a shard whose file is missing."""
        with tempfile.TemporaryDirectory() as tmp:
            command = [sys.executable, str(SCRIPT), "--file-min-score", f"{SOURCE}={threshold}", *args]
            for index, document in enumerate(shards):
                path = pathlib.Path(tmp) / f"shard-{index}.json"
                if document is not None:
                    path.write_text(json.dumps(document))
                command += ["--outcomes", str(path)]
            if listed is not None:
                names = pathlib.Path(tmp) / "all-mutants.txt"
                names.write_text("".join(f"{SOURCE}:{n}:5: m\n" for n in listed))
                command += ["--all-mutants", str(names)]
            proc = subprocess.run(command, capture_output=True, text=True, check=False)
            return proc.returncode, proc.stdout + proc.stderr

    def weak_and_strong(self):
        # 1 of 2 caught in the first shard, 2 of 2 in the second: 3 of 4.
        return [
            self.shard((1, "CaughtMutant"), (3, "MissedMutant")),
            self.shard((2, "CaughtMutant"), (4, "CaughtMutant")),
        ]

    def test_the_file_is_scored_over_all_the_shards(self):
        code, out = self.gate(self.weak_and_strong(), range(1, 5))
        self.assertEqual(code, 0, out)
        self.assertRegex(out, r"file_source\.rs\s+3 caught\s+1 missed.*score 0\.750\s+\(threshold 0\.750\)")

    def test_a_file_below_its_threshold_over_all_the_shards_fails(self):
        code, out = self.gate(self.weak_and_strong(), range(1, 5), threshold="0.76")
        self.assertEqual(code, 1, out)
        self.assertIn(f"{SOURCE} scores 0.750, below its threshold 0.760", out)
        self.assertIn(f"MissedMutant: {SOURCE}:3:5: m", out)

    def test_a_shard_that_was_not_handed_over_is_refused(self):
        # What is left scores 1.0; the mutants of the absent shard decide.
        code, out = self.gate(self.weak_and_strong()[1:], range(1, 5))
        self.assertEqual(code, 2, out)
        self.assertIn("2 of the 4 listed mutants have no outcome", out)

    def test_a_shard_whose_file_is_missing_is_refused(self):
        code, out = self.gate([self.weak_and_strong()[0], None], range(1, 5))
        self.assertEqual(code, 2, out)
        self.assertIn("cannot read", out)
        self.assertIn("shard-1.json", out)

    def test_an_unfinished_shard_is_refused_and_named(self):
        shards = [self.shard((1, "CaughtMutant")), self.shard((2, "CaughtMutant"), finished=False)]
        code, out = self.gate(shards, [1, 2])
        self.assertEqual(code, 2, out)
        self.assertIn("did not finish", out)
        self.assertIn("shard-1.json", out)

    def test_a_shard_with_a_failed_baseline_is_refused(self):
        shards = [self.shard((1, "CaughtMutant")), self.shard((2, "CaughtMutant"), base="Failure")]
        code, out = self.gate(shards, [1, 2])
        self.assertEqual(code, 2, out)
        self.assertIn("baseline", out)

    def test_the_same_shard_twice_is_refused(self):
        code, out = self.gate([self.shard((1, "CaughtMutant"))] * 2, [1])
        self.assertEqual(code, 2, out)
        self.assertIn("more than once", out)

    def test_a_mutant_that_is_not_listed_is_refused(self):
        code, out = self.gate([self.shard((1, "CaughtMutant")), self.shard((9, "CaughtMutant"))], [1])
        self.assertEqual(code, 2, out)
        self.assertIn("not in the list", out)

    def test_several_outcomes_without_the_list_are_refused(self):
        # Without it nothing shows that a shard is missing.
        code, out = self.gate(self.weak_and_strong(), None)
        self.assertEqual(code, 2, out)
        self.assertIn("--all-mutants", out)

    def test_a_missing_or_empty_list_is_refused(self):
        code, out = self.gate(self.weak_and_strong(), [])
        self.assertEqual(code, 2, out)
        code, out = self.gate(self.weak_and_strong(), None, "--all-mutants", "/nonexistent/all-mutants.txt")
        self.assertEqual(code, 2, out)
        self.assertIn("cannot read", out)


class LibraryTest(unittest.TestCase):
    def test_score_helper(self):
        self.assertEqual(gate.score(9, 1, 0), 0.9)
        self.assertIsNone(gate.score(0, 0, 0))


if __name__ == "__main__":
    unittest.main()
