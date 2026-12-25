#!/usr/bin/env python3
"""Gate a cargo-mutants run on its mutation score (#729).

Reads the `outcomes.json` cargo-mutants writes, counts each mutant by its
summary, and computes

    score = caught / (caught + missed + timeout)

Unviable mutants (ones that do not compile) are left out, as cargo-mutants
itself leaves them out. A timeout counts against the score: a mutant the
tests could not finish on is not a mutant they caught.

Every missed and timed-out mutant is printed with its location, and the
per-file counts go to stdout and, with --summary, to a Markdown file (the
job's step summary).

--file-min-score FILE=SCORE gates one file on its own score, as the
maintainer's rule on #729 sets thresholds per file (its measured score minus
5 points, never below 0.80). A file named there must have viable mutants in
the run, as with --expect-file. --min-score, when also given, gates the
total.

A campaign cut up with cargo-mutants' `--shard k/n` is gated as one run: give
--outcomes once per shard, and with --all-mutants the list `cargo mutants
--list` prints for the same files without --shard. Every shard must be
evidence by itself, and every listed mutant must have been tested exactly
once, so a shard that is missing, repeated or cut with another n is refused
and never read as a better score.

Exit codes:
  0  every threshold given is met (or --report-only)
  1  the total is below --min-score, or a file is below its --file-min-score
  2  the run is not evidence: the file is missing or not JSON, the run did
     not finish (no `end_time`), the baseline failed, a mutant has an outcome this script does not classify, there
     are no viable mutants, a file named by --expect-file or
     --file-min-score has none, or the mutants tested are not the ones
     --all-mutants lists

Usage:
  scripts/mutants-gate.py --outcomes mutants.out/outcomes.json --min-score 0.90 \\
      [--expect-file crates/vtop-core/src/replay.rs ...] [--summary FILE]
  scripts/mutants-gate.py --outcomes mutants.out/outcomes.json \\
      --file-min-score crates/vtop-state/src/fence.rs=0.85 [...] [--summary FILE]
  scripts/mutants-gate.py --outcomes shard-0/outcomes.json --outcomes shard-1/outcomes.json \\
      --all-mutants all-mutants.txt \\
      --file-min-score crates/vtop-adapters/src/file_source.rs=0.92 [...] [--summary FILE]
  scripts/mutants-gate.py --outcomes mutants.out/outcomes.json --report-only
"""

import argparse
import collections
import json
import pathlib
import sys

COUNTED = ("CaughtMutant", "MissedMutant", "Timeout", "Unviable")


class NotEvidence(Exception):
    """The outcomes cannot be scored; the gate refuses rather than passes."""


def score(caught, missed, timeout):
    viable = caught + missed + timeout
    return None if viable == 0 else caught / viable


def describe(mutant):
    """The mutant as cargo-mutants names it, or rebuilt from its parts."""
    name = mutant.get("name")
    if name:
        return name
    line = (mutant.get("span") or {}).get("start", {}).get("line", "?")
    function = (mutant.get("function") or {}).get("function_name", "?")
    return f"{mutant.get('file', '?')}:{line}: replace {function} with {mutant.get('replacement', '?')}"


def tally(document):
    """Per-file counts and the list of missed or timed-out mutants."""
    entries = document.get("outcomes") if isinstance(document, dict) else None
    if not isinstance(entries, list):
        raise NotEvidence("outcomes.json has no `outcomes` list")
    # cargo-mutants rewrites outcomes.json as the run goes and sets end_time
    # only when the campaign finishes: a run that died part-way leaves the
    # mutants it reached, and scoring those would pass on the ones it never
    # tested (review of #766).
    if not document.get("end_time"):
        raise NotEvidence("the cargo-mutants run did not finish (no end_time in outcomes.json)")
    files = collections.OrderedDict()
    survivors = []
    for entry in entries:
        scenario = entry.get("scenario")
        summary = entry.get("summary")
        if scenario == "Baseline":
            if summary != "Success":
                raise NotEvidence(
                    f"the baseline (unmutated) build or tests did not pass (summary {summary!r}); "
                    "no mutant result means anything until it does"
                )
            continue
        mutant = scenario.get("Mutant") if isinstance(scenario, dict) else None
        if mutant is None:
            raise NotEvidence(f"unrecognised scenario {scenario!r}")
        if summary not in COUNTED:
            raise NotEvidence(
                f"mutant {describe(mutant)} has outcome {summary!r}, which is neither caught, "
                "missed, timeout nor unviable (a --check run tests nothing)"
            )
        counts = files.setdefault(mutant.get("file", "?"), collections.Counter())
        counts[summary] += 1
        if summary in ("MissedMutant", "Timeout"):
            survivors.append((summary, describe(mutant)))
    return files, survivors


def load(path):
    """One outcomes.json, parsed."""
    try:
        return json.loads(pathlib.Path(path).read_text())
    except OSError as error:
        raise NotEvidence(f"cannot read {path}: {error}") from error
    except json.JSONDecodeError as error:
        raise NotEvidence(f"{path} is not JSON: {error}") from error


def tally_all(paths):
    """`tally` over every shard, and how often each mutant was tested."""
    files, survivors, tested = collections.OrderedDict(), [], collections.Counter()
    for path in paths:
        document = load(path)
        try:
            shard_files, shard_survivors = tally(document)
        except NotEvidence as refusal:
            raise NotEvidence(f"{path}: {refusal}") from None
        for file, counts in shard_files.items():
            files.setdefault(file, collections.Counter()).update(counts)
        survivors.extend(shard_survivors)
        tested.update(
            describe(entry["scenario"]["Mutant"]) for entry in document["outcomes"] if entry["scenario"] != "Baseline"
        )
    return files, survivors, tested


def check_complete(tested, list_path):
    """Refuse unless each mutant in the list was tested, once, and no other."""
    try:
        lines = pathlib.Path(list_path).read_text().splitlines()
    except OSError as error:
        raise NotEvidence(f"cannot read {list_path}: {error}") from error
    listed = collections.Counter(line for line in lines if line)
    absent = list((listed - tested).elements())
    if absent:
        raise NotEvidence(
            f"{len(absent)} of the {sum(listed.values())} listed mutants have no outcome (is a shard missing?), "
            f"the first: {absent[0]}"
        )
    extra = list((tested - listed).elements())
    if extra:
        why = "were tested more than once" if extra[0] in listed else "are not in the list"
        raise NotEvidence(f"{len(extra)} outcomes {why} of {list_path}, the first: {extra[0]}")


def file_score(counts):
    return score(counts["CaughtMutant"], counts["MissedMutant"], counts["Timeout"])


def parse_file_threshold(text):
    """`FILE=SCORE` from --file-min-score, as (file, fraction in 0..1)."""
    path, sep, value = text.rpartition("=")
    if not sep or not path:
        raise ValueError(f"--file-min-score takes FILE=SCORE, got {text!r}")
    try:
        threshold = float(value)
    except ValueError:
        raise ValueError(f"--file-min-score {text!r}: {value!r} is not a number") from None
    if not 0.0 <= threshold <= 1.0:
        raise ValueError(f"--file-min-score {text!r}: the score must be a fraction in 0..1")
    return path, threshold


def score_text(value, threshold):
    """Show the difference when rounding would make a failed gate look like a tie."""
    if value is None:
        return "n/a"
    rounded = f"{value:.3f}"
    if threshold is not None and value < threshold and rounded == f"{threshold:.3f}":
        return str(value)
    return rounded


def render(files, survivors, total, threshold, report_only, file_thresholds=None):
    file_thresholds = file_thresholds or {}
    lines = []
    for path, counts in files.items():
        s = file_score(counts)
        gate = file_thresholds.get(path)
        lines.append(
            f"{path}  {counts['CaughtMutant']} caught  {counts['MissedMutant']} missed  "
            f"{counts['Timeout']} timeout  {counts['Unviable']} unviable  "
            f"score {score_text(s, gate)}"
            + ("" if gate is None or report_only else f"  (threshold {gate:.3f})")
        )
    caught = sum(c["CaughtMutant"] for c in files.values())
    missed = sum(c["MissedMutant"] for c in files.values())
    timeout = sum(c["Timeout"] for c in files.values())
    unviable = sum(c["Unviable"] for c in files.values())
    if report_only:
        verdict = "report only"
    elif threshold is None:
        verdict = "no total threshold"
    else:
        verdict = f"threshold {threshold:.3f}"
    lines.append(
        f"total  {caught} caught  {missed} missed  {timeout} timeout  {unviable} unviable  "
        f"score {score_text(total, threshold)}  ({verdict})"
    )
    if survivors:
        lines.append("")
        lines.append("Mutants the tests did not catch:")
        lines.extend(f"  {kind}: {name}" for kind, name in survivors)
    return lines


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument(
        "--outcomes", action="append", help="once per shard (default: mutants.out/outcomes.json)"
    )
    parser.add_argument("--all-mutants", metavar="LIST", help="what `cargo mutants --list` prints without --shard")
    parser.add_argument("--min-score", type=float)
    parser.add_argument("--report-only", action="store_true")
    parser.add_argument("--expect-file", action="append", default=[])
    parser.add_argument("--file-min-score", action="append", default=[], metavar="FILE=SCORE")
    parser.add_argument("--summary", help="append a Markdown report to this file")
    parser.add_argument("--title", default="Mutation testing")
    args = parser.parse_args(argv)

    outcomes = args.outcomes or ["mutants.out/outcomes.json"]
    if len(outcomes) > 1 and args.all_mutants is None:
        print("mutants gate: several --outcomes need --all-mutants, or a missing shard would not show")
        return 2

    file_thresholds = collections.OrderedDict()
    for text in args.file_min_score:
        try:
            path, threshold = parse_file_threshold(text)
        except ValueError as error:
            print(f"mutants gate: {error}")
            return 2
        if path in file_thresholds:
            print(f"mutants gate: --file-min-score names {path} twice")
            return 2
        file_thresholds[path] = threshold

    if not args.report_only:
        if args.min_score is None and not file_thresholds:
            print("mutants gate: give --min-score, --file-min-score or --report-only")
            return 2
        if args.min_score is not None and not 0.0 <= args.min_score <= 1.0:
            print(f"mutants gate: --min-score must be a fraction in 0..1, got {args.min_score!r}")
            return 2

    try:
        files, survivors, tested = tally_all(outcomes)
        if args.all_mutants is not None:
            check_complete(tested, args.all_mutants)
        caught = sum(c["CaughtMutant"] for c in files.values())
        missed = sum(c["MissedMutant"] for c in files.values())
        timeout = sum(c["Timeout"] for c in files.values())
        total = score(caught, missed, timeout)
        if total is None:
            raise NotEvidence(
                "no viable mutants: nothing was tested, so there is no score "
                "(did the --file globs match any source?)"
            )
        for expected in [*args.expect_file, *file_thresholds]:
            counts = files.get(expected, collections.Counter())
            if counts["CaughtMutant"] + counts["MissedMutant"] + counts["Timeout"] == 0:
                raise NotEvidence(f"{expected} has no viable mutant in this run (renamed, or left out of --file?)")
    except NotEvidence as refusal:
        print(f"mutants gate: refused: {refusal}")
        if args.summary:
            with open(args.summary, "a", encoding="utf-8") as out:
                out.write(f"## {args.title}\n\nRefused: {refusal}\n")
        return 2

    lines = render(files, survivors, total, args.min_score, args.report_only, file_thresholds)
    print("\n".join(lines))
    if args.summary:
        with open(args.summary, "a", encoding="utf-8") as out:
            out.write(f"## {args.title}\n\n```\n" + "\n".join(lines) + "\n```\n")

    if args.report_only:
        return 0
    failed = False
    if args.min_score is not None and total < args.min_score:
        print(
            f"mutants gate: score {score_text(total, args.min_score)} is below the threshold {args.min_score:.3f}; "
            "add a test that fails on each mutant listed above"
        )
        failed = True
    for path, threshold in file_thresholds.items():
        s = file_score(files[path])
        if s < threshold:
            print(
                f"mutants gate: {path} scores {score_text(s, threshold)}, below its threshold {threshold:.3f}; "
                "add a test that fails on each of its mutants listed above"
            )
            failed = True
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
