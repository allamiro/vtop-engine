"""Unit tests for the cluster soak's profile, recorder and evaluator (#727).

The evaluator is shown a fabricated healthy run, which must pass every
criterion, and then that run with one thing wrong at a time, each of which
must fail the criterion that owns it and nothing else.
"""

import bisect
import contextlib
import copy
import io
import json
import math
import os
import re
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parent))
import cluster_soak as cs  # noqa: E402
import cluster_soak_eval as ce  # noqa: E402

NODES = ("meta-1", "meta-2", "meta-3", "data-1", "data-2", "data-3")


def epoch_times(profile):
    """When a clean run's epoch moves: at each fault that takes the range from its
    leader, by the targets cluster-soak.sh picks in turn. Five of the seven faults
    of a smoke, as every run of a fixed build recorded, and 80 of a week's 167."""
    seen, times = {}, []
    for fault in cs.build_plan(profile):
        turn = seen[fault.kind] = seen.get(fault.kind, -1) + 1
        if {"range_leader_kill": True, "meta_leader_kill": False, "partition": turn % 3 == 0, "pause": turn % 2 == 0,
                "disk_full": turn % 2 == 1, "clock_step": turn % 2 == 0}[fault.kind]:
            times.append(fault.at_s + 2)
    return times


def healthy_run(profile):
    """What a clean run of `profile` records."""
    duration = profile["duration_s"]
    interval = profile["sample_interval_s"]
    samples = []
    # What a fault that stops a node does to it: down for the hold. A clock
    # step stops it twice, for a moment each time.
    stops, node_events = [], [{"elapsed_s": 0.2, "kind": "node_start", "node": name, "lifetime": 1} for name in NODES]
    for fault in cs.build_plan(profile):
        name = "meta-1" if fault.kind == "meta_leader_kill" else "data-1"
        if fault.kind in ("range_leader_kill", "meta_leader_kill"):
            stops.append((name, fault.at_s + 0.5, fault.at_s + fault.hold_s - 0.5))
        elif fault.kind == "clock_step":
            stops += [(name, fault.at_s + 0.5, fault.at_s + 1.5),
                      (name, fault.at_s + fault.hold_s - 1.5, fault.at_s + fault.hold_s - 0.5)]
    lives = {name: [0.2] for name in NODES}
    for name, since, until in stops:
        lives[name].append(until)
        node_events += [{"elapsed_s": since, "kind": "node_exit", "node": name, "planned": True},
                        {"elapsed_s": until, "kind": "node_start", "node": name, "lifetime": len(lives[name])}]
    moved = epoch_times(profile)
    t = 0.0
    while t <= duration:
        nodes = {}
        epoch = 1.0 + sum(at <= t for at in moved)
        for name in NODES:
            kind = name.split("-")[0]
            life = max(bisect.bisect_right(lives[name], t), 1)
            if any(stopped == name and since <= t < until for stopped, since, until in stops):
                nodes[name] = {"kind": kind, "lifetime": life, "up": False, "node_down_since": t}
                continue
            wobble = (int(t) * 7919 % 13) * 4096
            entry = {
                "kind": kind,
                "lifetime": life,
                "up": True,
                "rss_bytes": 50_000_000 + wobble,
                "open_fds": 40 + int(t) % 3,
                "metrics": {},
            }
            if kind == "meta":
                entry["data_dir_bytes"] = 1_000_000 + wobble
                entry["log_bytes"] = 600_000 + wobble
                entry["metrics"] = {"vtop_meta_raft_term": 3.0, "vtop_meta_raft_last_applied_index": 10.0 + t,
                                    "vtop_meta_state_records": 14 + epoch}
                if name == "meta-1":
                    entry["metrics"]["raft_leader"] = True
            else:
                entry["data_dir_bytes"] = 2_000_000 + wobble
                entry["metrics"] = {
                    "vtop_broker_candidate_leading": 1.0 if name == "data-1" else 0.0,
                    "vtop_broker_held_fencing_epoch": epoch,
                    "vtop_broker_local_committed_offset": float(int(t) * profile["rate_records_per_s"]),
                    "vtop_broker_cluster_committed_offset": float(int(t) * profile["rate_records_per_s"]),
                }
            nodes[name] = entry
        # The host's kernel had killed three processes for memory before the run.
        samples.append({"elapsed_s": t, "acked": int(t) * profile["rate_records_per_s"], "oom_kills": 3, "nodes": nodes})
        t += interval
    events = [
        {"elapsed_s": 0.0, "kind": "run_start"},
        {"elapsed_s": 0.9, "kind": "feature_level", "when": "start", "level": cs.FOLDING_FEATURE_LEVEL},
        {"elapsed_s": 1.0, "kind": "load_start"},
        *node_events,
    ]
    for fault in cs.build_plan(profile):
        events += [
            {"elapsed_s": fault.at_s, "kind": "fault_start", "id": fault.id, "fault": fault.kind},
            {"elapsed_s": fault.at_s + fault.hold_s, "kind": "fault_end", "id": fault.id, "ok": True},
            {"elapsed_s": fault.at_s + fault.hold_s + 3, "kind": "recovered", "id": fault.id, "ok": True,
             "recovery_s": 3},
        ]
    t = 0.0
    while t <= duration:
        events.append({"elapsed_s": t + 2, "kind": "read", "ok": True})
        t += profile["read_interval_s"]
    events += [
        *({"elapsed_s": float(at), "kind": "feature_level", "when": "hourly", "level": cs.FOLDING_FEATURE_LEVEL}
          for at in range(cs.level_interval_s(profile), duration, cs.level_interval_s(profile))),
        {"elapsed_s": duration - 5.0, "kind": "producer_stopped", "acked": profile["rate_records_per_s"] * duration,
         "exited": True},
        {"elapsed_s": duration - 4.0, "kind": "final_read", "ok": True},
        {"elapsed_s": duration - 3.0, "kind": "feature_level", "when": "end", "level": cs.FOLDING_FEATURE_LEVEL},
        {"elapsed_s": float(duration), "kind": "run_end"},
    ]
    leaders = [{"node": "data-1", "lifetime": 1, "epoch": epoch, "log": "data-candidate-1-1.log", "line": 9 + epoch}
               for epoch in range(1, len(moved) + 2)]
    finals = {"replicas": {f"data-{n}": {"segments": 5, "active_tails": 1, "failed": []} for n in (1, 2, 3)}}
    history = {
        "valid": True,
        "acknowledged_records": profile["rate_records_per_s"] * duration,
        "reads": sum(e["kind"] == "read" for e in events),
        "batches": {"ok": 100},
        "violations": {},
    }
    return {"samples": samples, "events": events, "leaders": leaders, "finals": finals, "history": history}


BUILD = {"source": "build", "release": None, "feature_level": cs.FOLDING_FEATURE_LEVEL, "harness": {"commit": "c" * 40},
         "vtop_node": {"path": "vtop-node", "sha256": "a" * 64, "version": "vtop-node 9.8.7"},
         "vtopctl": {"path": "vtopctl", "sha256": "b" * 64, "version": "vtopctl 9.8.7"}}


def write_run(run_dir, run, without=(), **files):
    """`run` as the harness leaves it in `run_dir`. `files` replaces or adds what
    goes into a JSON file (binaries, finals, history), `without` leaves one out."""
    for name in ("samples", "events", "leaders"):
        (run_dir / f"{name}.jsonl").write_text("".join(json.dumps(r) + "\n" for r in run[name]))
    whole = {"finals": run["finals"], "history-check": run["history"], "binaries": BUILD,
             "nodes": {name: {"kind": name.split("-")[0]} for name in NODES}, **files}
    for name, content in whole.items():
        (run_dir / f"{name}.json").write_text(json.dumps(content))
    for name in without:
        (run_dir / name).unlink()


def restarted(run, node, *times):
    """`node` stopped on purpose and started again at each of `times`, in the
    events and in the samples' lifetimes, after the restarts it had."""
    for at in times:
        run["events"] += [ev(at - 0.2, "node_exit", node=node, planned=True), ev(at, "node_start", node=node)]
    starts = sorted((e for e in run["events"] if e["kind"] == "node_start" and e["node"] == node),
                    key=lambda e: e["elapsed_s"])
    for life, event in enumerate(starts, 1):
        event["lifetime"] = life
    for sample in run["samples"]:
        sample["nodes"][node]["lifetime"] = max(sum(e["elapsed_s"] <= sample["elapsed_s"] for e in starts), 1)


def verdict(profile, run):
    return ce.evaluate(profile, run["samples"], run["events"], run["leaders"], run["finals"], run["history"])


def failed(result):
    return {c["id"] for c in result["criteria"] if not c["passed"]}


def interpolate(table, x):
    """The value at `x` on straight lines through `table`, sorted by x."""
    for (x0, y0), (x1, y1) in zip(table, table[1:]):
        if x <= x1:
            return y0 + (y1 - y0) * (x - x0) / (x1 - x0)
    return table[-1][1]


# The range's fencing epoch in the first seven-day run, by hour, as recorded in
# its samples (#727, 2026-12-22). Its data node was lost in hour 11.
FIRST_RUN_EPOCHS = [(0, 1), (6, 39), (11, 47), (12, 414), (24, 5_585), (60, 25_924), (108, 53_074), (168, 86_935)]


# Metadata commands a second at the soak's lease settings (run 51463385017).
META_COMMANDS_PER_S = 0.489


def meta_directory(t, epochs, rate=META_COMMANDS_PER_S):
    """A metadata directory's log and the rest of it after `t` seconds, as run 51463385017 showed
    it: a log of 155 bytes a command in chunks of 8 MiB, the full one removed
    once a snapshot replaced it, and two snapshots, taken every 5,000 commands,
    of 30 bytes for each of the last 65,536 commands. An epoch's record that
    nothing folds adds 157 bytes to each."""
    commands, chunk = rate * t, 8 * 2**20
    log = commands * 155
    log = log if log < chunk else log % chunk + 6_000 * 155
    taken = commands // 5_000
    snapshots = 2 * (30 * min(taken * 5_000, 65_536) + 157 * epochs) if taken else 0
    return log, snapshots


class Profiles(unittest.TestCase):
    def test_the_shipped_profiles_validate(self):
        for name in ("7d", "smoke"):
            profile = cs.load(name)
            self.assertEqual(profile["name"], name)

    def test_the_7d_profile_runs_every_fault_kind_hourly_for_a_week(self):
        profile = cs.load("7d")
        plan = cs.build_plan(profile)
        self.assertEqual(profile["duration_s"], 7 * 24 * 3600)
        self.assertEqual(profile["fault_interval_s"], 3600)
        self.assertEqual({f.kind for f in plan}, set(cs.FAULT_KINDS))
        self.assertGreaterEqual(len(plan), 160)

    def test_retention_must_outlast_several_reads(self):
        profile = copy.deepcopy(cs.load("smoke"))
        profile["read_interval_s"] = 600
        with self.assertRaisesRegex(cs.ProfileError, "read intervals"):
            cs.validate(profile)

    def test_an_unknown_fault_is_refused(self):
        profile = copy.deepcopy(cs.load("smoke"))
        profile["fault_cycle"].append("meteor")
        with self.assertRaisesRegex(cs.ProfileError, "meteor"):
            cs.validate(profile)


class Recorder(unittest.TestCase):
    def test_metrics_are_summed_over_labels_and_the_raft_role_is_read(self):
        text = "\n".join(
            [
                "# HELP vtop_meta_raft_term Current Raft term",
                'vtop_meta_raft_state{state="leader"} 1',
                'vtop_meta_raft_state{state="follower"} 0',
                "vtop_meta_raft_term 7",
                'vtop_broker_log_start_offset{topic="t",range="r"} 40',
                'vtop_broker_log_start_offset{topic="t",range="s"} 2',
            ]
        )
        meta = cs.parse_metrics(text, cs.META_METRICS)
        self.assertEqual(meta, {"raft_leader": True, "vtop_meta_raft_term": 7.0})
        self.assertEqual(cs.parse_metrics(text, cs.DATA_METRICS)["vtop_broker_log_start_offset"], 42.0)

    def test_leaderships_are_read_from_every_node_lifetime_log(self):
        with tempfile.TemporaryDirectory() as tmp:
            logs, nodes = Path(tmp) / "work" / "logs", Path(tmp) / "work" / "nodes"
            logs.mkdir(parents=True)
            nodes.mkdir()
            (logs / "data-candidate-2-1.log").write_text(
                "data_node_ready\nINFO data_node_role_changed role=leader range=r epoch=4 from=follower\n"
            )
            (logs / "data-candidate-2-2.log").write_text(
                "data_node_ready\nINFO data_node_role_changed role=follower epoch=5\n")
            (logs / "meta-1-1.log").write_text("data_node_role_changed role=leader epoch=9\n")
            (nodes / "data-2.life").write_text("2\n")
            rows = cs.leaders(logs)
        self.assertEqual(rows, [{"node": "data-2", "lifetime": 1, "epoch": 4,
                                 "log": "data-candidate-2-1.log", "line": 2}])

    def test_events_carry_the_time_since_the_run_started(self):
        with tempfile.TemporaryDirectory() as tmp:
            run = Path(tmp)
            (run / "origin").write_text(repr(cs.time.monotonic() - 12.5))
            cs.main(["event", str(run), "fault_end", "id=3", "ok=true", "detail=cut off"])
            row = json.loads((run / "events.jsonl").read_text())
        self.assertEqual((row["kind"], row["id"], row["ok"], row["detail"]), ("fault_end", 3, True, "cut off"))
        self.assertGreaterEqual(row["elapsed_s"], 12.5)

    def test_a_sample_says_since_when_a_node_is_down_and_what_was_acknowledged(self):
        with tempfile.TemporaryDirectory() as tmp:
            run, work = Path(tmp), Path(tmp) / "work"
            (work / "nodes").mkdir(parents=True)
            (work / "acked-1").write_text("40\n")
            (work / "acked-2").write_text("2\n")
            (work / "acked-2.tmp").write_text("900\n")  # a count being replaced, not another session
            (run / "origin").write_text(repr(cs.time.monotonic() - 100))
            down = {}
            layout = {"data-1": {"kind": "data", "metrics": "127.0.0.1:1"}}
            first = cs.sample_once(run, work, layout, down)
            (run / "origin").write_text(repr(cs.time.monotonic() - 200))
            second = cs.sample_once(run, work, layout, down)
        self.assertEqual(first["acked"], 42)
        self.assertEqual(first["nodes"]["data-1"]["node_down_since"], first["elapsed_s"])
        self.assertEqual(second["nodes"]["data-1"]["node_down_since"], first["elapsed_s"])


class Evaluator(unittest.TestCase):
    def setUp(self):
        self.profile = cs.load("smoke")
        self.run = healthy_run(self.profile)

    def test_a_healthy_run_passes_every_criterion(self):
        result = verdict(self.profile, self.run)
        self.assertTrue(result["passed"], [c for c in result["criteria"] if not c["passed"]])

    def test_metrics_that_stop_answering_fail_the_sampling(self):
        # Review of #881: processes measured, /metrics silent after the start.
        for sample in self.run["samples"][1:]:
            for node in sample["nodes"].values():
                node.pop("metrics", None)
        self.assertIn("samples", failed(verdict(self.profile, self.run)))

    def test_samples_cannot_replace_the_leadership_log(self):
        self.run["leaders"] = []
        self.assertEqual(verdict(self.profile, self.run)["result"], "NO RESULT")
        self.run["samples"][40]["nodes"]["data-2"]["metrics"]["vtop_broker_candidate_leading"] = 1.0
        self.assertEqual(verdict(self.profile, self.run)["result"], "FAIL")

    def test_two_data_nodes_leading_one_epoch_fails(self):
        self.run["leaders"].append({"node": "data-3", "lifetime": 2, "epoch": 1, "log": "x", "line": 1})
        self.assertEqual(failed(verdict(self.profile, self.run)), {"one_range_leader_per_epoch"})

    def test_two_data_nodes_sampled_leading_one_epoch_fails(self):
        self.run["samples"][40]["nodes"]["data-2"]["metrics"]["vtop_broker_candidate_leading"] = 1.0
        self.assertEqual(failed(verdict(self.profile, self.run)), {"one_range_leader_per_epoch"})

    def test_two_metadata_leaders_in_one_term_fails(self):
        self.run["samples"][10]["nodes"]["meta-2"]["metrics"]["raft_leader"] = True
        self.assertEqual(failed(verdict(self.profile, self.run)), {"one_meta_leader_per_term"})

    def test_a_lost_record_fails_the_history(self):
        self.run["history"]["valid"] = False
        self.run["history"]["violations"] = {"lost": {"count": 1, "first": ["acknowledged record 7 ..."]}}
        result = verdict(self.profile, self.run)
        self.assertEqual(failed(result), {"history"})
        history = next(c for c in result["criteria"] if c["id"] == "history")
        self.assertIn("lost: acknowledged record 7", history["detail"])

    def test_no_history_check_fails(self):
        self.run["history"] = None
        # The producer's own count still says that it kept going.
        self.assertEqual(failed(verdict(self.profile, self.run)), {"history"})

    def test_a_memory_leak_fails_the_trend(self):
        for sample in self.run["samples"]:
            sample["nodes"]["data-2"]["rss_bytes"] = 50_000_000 + int(sample["elapsed_s"] * 1_000_000)
        self.assertEqual(failed(verdict(self.profile, self.run)), {"trend_rss_bytes"})

    def test_a_restart_is_not_a_trend(self):
        # Memory drops back at each restart; within each lifetime it is flat.
        restarted(self.run, "data-2", 180, 360, 540, 720)
        for sample in self.run["samples"]:
            node = sample["nodes"]["data-2"]
            node["rss_bytes"] = 20_000_000 * node["lifetime"]
        self.assertTrue(verdict(self.profile, self.run)["passed"])

    def test_a_data_directory_over_its_ceiling_fails(self):
        self.run["samples"][30]["nodes"]["data-3"]["data_dir_bytes"] = cs.data_dir_ceiling(self.profile) + 1
        self.assertEqual(failed(verdict(self.profile, self.run)), {"ceiling_data_dir_bytes"})

    def test_a_segment_that_does_not_verify_fails(self):
        self.run["finals"]["replicas"]["data-2"]["failed"] = ["00000000000000000040.segment"]
        self.assertEqual(failed(verdict(self.profile, self.run)), {"segment_verify"})

    def test_a_replica_with_nothing_verified_fails(self):
        del self.run["finals"]["replicas"]["data-3"]
        self.assertEqual(failed(verdict(self.profile, self.run)), {"segment_verify"})

    def test_an_unplanned_exit_fails(self):
        self.run["events"].append({"elapsed_s": 300.0, "kind": "node_exit", "node": "meta-2", "planned": False})
        self.assertEqual(failed(verdict(self.profile, self.run)), {"no_unplanned_exit"})

    def test_a_fault_that_did_not_land_fails(self):
        for event in self.run["events"]:
            if event["kind"] == "fault_end" and event["id"] == 4:
                event["ok"] = False
                event["detail"] = "disk filled with 9000000 bytes left"
        self.assertEqual(failed(verdict(self.profile, self.run)), {"faults_executed"})

    def test_a_slow_recovery_fails(self):
        for event in self.run["events"]:
            if event["kind"] == "recovered" and event["id"] == 2:
                event["recovery_s"] = 500
        self.assertEqual(failed(verdict(self.profile, self.run)), {"recovery_time"})

    def test_reads_that_stopped_fail(self):
        self.run["events"] = [
            e for e in self.run["events"] if not (e["kind"] == "read" and e["elapsed_s"] > 200)
        ]
        self.assertEqual(failed(verdict(self.profile, self.run)), {"reads"})

    def test_a_read_stopped_by_what_the_leader_served_fails_among_good_reads(self):
        # Review of #881: verify stops before recording such a read, so only
        # the driver's mark carries it.
        self.run["events"].append({"elapsed_s": 301.0, "kind": "read", "ok": False, "integrity": True,
                                   "node": "data-2", "detail": "record 812 was exposed at or above "
                                   "committed high watermark 800"})
        self.assertEqual(failed(verdict(self.profile, self.run)), {"read_integrity"})

    def test_a_read_that_failed_for_want_of_a_leader_is_not_an_integrity_failure(self):
        self.run["events"].append({"elapsed_s": 301.0, "kind": "read", "ok": False, "integrity": False,
                                   "detail": "fetch rejected: Fenced"})
        self.assertTrue(verdict(self.profile, self.run)["passed"])

    def test_a_stalled_producer_fails(self):
        self.run["history"]["acknowledged_records"] = 10
        for row in [*self.run["samples"], *self.run["events"]]:
            if "acked" in row:
                row["acked"] = min(row["acked"], 10)
        self.assertEqual(failed(verdict(self.profile, self.run)), {"progress"})

    def test_a_run_that_ended_early_is_no_result(self):
        self.run["events"] = [e for e in self.run["events"] if e["kind"] != "run_end"]
        result = verdict(self.profile, self.run)
        self.assertEqual((failed(result), result["result"]), ({"run_completed"}, "NO RESULT"))

    def test_a_run_nobody_sampled_is_no_result(self):
        self.run["samples"] = []
        result = verdict(self.profile, self.run)
        self.assertEqual((result["result"], result["passed"]), ("NO RESULT", False))
        self.assertNotIn("FAIL", {c["result"] for c in result["criteria"]})

    def test_a_fault_found_outweighs_what_could_not_be_judged(self):
        self.run["events"] = [e for e in self.run["events"] if e["kind"] != "run_end"]
        self.run["finals"]["replicas"]["data-2"]["failed"] = ["00000000000000000040.segment"]
        self.assertEqual(verdict(self.profile, self.run)["result"], "FAIL")

    def test_a_run_directory_is_judged_from_its_files(self):
        with tempfile.TemporaryDirectory() as tmp:
            run_dir = Path(tmp)
            write_run(run_dir, self.run)
            with contextlib.redirect_stdout(io.StringIO()):
                self.assertEqual(ce.main(["--profile", "smoke", "--run-dir", str(run_dir)]), 0)
            saved = json.loads((run_dir / "verdict.json").read_text())
            self.assertTrue(saved["passed"])
            self.assertEqual(set(saved["inputs"]), {"samples.jsonl", "events.jsonl", "leaders.jsonl",
                                                    "finals.json", "history-check.json", "binaries.json"})
            (run_dir / "events.jsonl").write_text("not json\n")
            out = io.StringIO()
            with contextlib.redirect_stderr(io.StringIO()), contextlib.redirect_stdout(out):
                self.assertEqual(ce.main(["--profile", "smoke", "--run-dir", str(run_dir)]), 2)
            self.assertIn("NO RESULT", out.getvalue())


def result_of(found, criterion):
    return next(c["result"] for c in found["criteria"] if c["id"] == criterion)


def hand_over(run, at, name):
    """data-1 leads until `at`, and `name` from then on."""
    for sample in run["samples"]:
        if sample["elapsed_s"] >= at:
            for node in ("data-1", name):
                metrics = sample["nodes"][node].get("metrics")
                if metrics:
                    metrics["vtop_broker_candidate_leading"] = 1.0 if node == name else 0.0
    # An epoch belongs to one node: the hand-over is where the epoch moves.
    log_leaderships(run)


class LeadershipLog(unittest.TestCase):
    """leaders.jsonl is what shows a leader between two samples, so a part of it is
    no evidence (#727)."""

    def setUp(self):
        self.profile = cs.load("smoke")
        self.run_ = healthy_run(self.profile)
        # Two nodes lead: the epoch moves two seconds into the second fault.
        hand_over(self.run_, cs.build_plan(self.profile)[1].at_s + 2, "data-3")

    def judge(self):
        result = verdict(self.profile, self.run_)
        return failed(result), result["result"], next(
            c for c in result["criteria"] if c["id"] == "one_range_leader_per_epoch")

    def test_the_whole_log_passes(self):
        self.assertGreater(len({row["node"] for row in self.run_["leaders"]}), 1)
        self.assertEqual(self.judge()[:2], (set(), "PASS"))

    def test_a_log_cut_to_one_row_is_no_result(self):
        del self.run_["leaders"][1:]
        found, result, criterion = self.judge()
        self.assertEqual((found, result), ({"one_range_leader_per_epoch"}, "NO RESULT"))
        self.assertIn("leaders.jsonl does not have it", criterion["detail"])

    def test_a_log_without_one_nodes_rows_is_no_result(self):
        for name in ("data-1", "data-3"):
            whole = self.run_["leaders"]
            self.run_["leaders"] = [row for row in whole if row["node"] != name]
            found, result, criterion = self.judge()
            self.assertEqual((found, result), ({"one_range_leader_per_epoch"}, "NO RESULT"), name)
            self.assertIn(f"{name} led epoch", criterion["detail"])
            self.run_["leaders"] = whole

    def test_two_leaders_of_an_epoch_fail_when_the_log_is_cut_too(self):
        self.run_["leaders"] = [*self.run_["leaders"][:1], {**self.run_["leaders"][0], "node": "data-2"}]
        self.assertEqual(self.judge()[:2], ({"one_range_leader_per_epoch"}, "FAIL"))


class LifetimeLogs(unittest.TestCase):
    """`cluster_soak.py leaders` refuses logs that are not all there (#727)."""

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.run_dir = Path(tmp.name)
        self.logs, self.nodes = self.run_dir / "work" / "logs", self.run_dir / "work" / "nodes"
        self.logs.mkdir(parents=True)
        self.nodes.mkdir()
        events = []
        for life, epoch in ((1, 1), (2, 3)):
            text = f"start\ndata_node_ready role=candidate\ndata_node_role_changed role=leader node=x epoch={epoch}\nmore\n"
            self.log(life).write_text(text)
            events += [ev(life * 100, "node_start", node="data-1", pid=life, lifetime=life),
                       ev(life * 100 + 50, "node_exit", node="data-1", pid=life, planned=True, log_bytes=len(text))]
        (self.nodes / "data-1.life").write_text("2\n")
        (self.run_dir / "events.jsonl").write_text("".join(json.dumps(e) + "\n" for e in events))

    def log(self, life):
        return self.logs / f"data-candidate-1-{life}.log"

    def test_whole_logs_give_their_leaderships(self):
        self.assertEqual([(row["lifetime"], row["epoch"]) for row in cs.leaders(self.logs)], [(1, 1), (2, 3)])

    def test_without_the_counters_a_missing_log_would_not_show(self):
        shutil.rmtree(self.nodes)
        with self.assertRaisesRegex(OSError, "lifetimes"):
            cs.leaders(self.logs)

    def test_a_log_of_a_lifetime_nobody_counted_is_refused(self):
        (self.nodes / "data-1.life").write_text("1\n")
        with self.assertRaisesRegex(OSError, "does not count"):
            cs.leaders(self.logs)
        # One that never got ready has a log and is not counted.
        self.log(2).write_text("dead-node drill: data-1 does not start\n")
        events = (self.run_dir / "events.jsonl").read_text().splitlines()[:2]
        (self.run_dir / "events.jsonl").write_text("\n".join(events) + "\n")
        self.assertEqual(len(cs.leaders(self.logs)), 1)

    def test_a_log_that_lost_its_end_is_refused(self):
        text = self.log(1).read_text()
        for cut in (text[: text.index("data_node_role")], text[:-1], text[:8]):
            self.log(1).write_text(cut)
            with self.assertRaisesRegex(OSError, "cut short"):
                cs.leaders(self.logs)

    def test_a_log_that_lost_its_beginning_is_refused(self):
        self.log(2).write_text("data_node_role_changed role=leader node=x epoch=3\n" + "x" * 200)
        with self.assertRaisesRegex(OSError, "ready"):
            cs.leaders(self.logs)

    def test_a_lease_granted_again_to_a_leader_is_a_leadership(self):
        # It leads on at the new epoch and logs no change of role; the samples
        # say it leads that epoch, and the log has to have it.
        with open(self.log(2), "a") as handle:
            handle.write("INFO vtop_node::lease_agent: range lease held range=r fencing_epoch=3\n"
                         "INFO vtop_node::lease_agent: range lease held range=r fencing_epoch=4\n")
        rows = cs.leaders(self.logs)
        self.assertEqual([(row["epoch"], row.get("grant", False)) for row in rows], [(1, False), (3, False), (4, True)])

    @unittest.skipUnless(shutil.which("bash"), "needs bash")
    def test_the_driver_records_how_much_a_node_had_logged(self):
        script = HARNESS.read_text()
        body = "".join(shell_function(script, name) for name in ("log_bytes", "unplanned_exit"))
        done = subprocess.run(
            ["bash", "-c", 'set -euo pipefail\nWORKDIR="$1" OOM=false\nlog() { :; }\nevent() { echo "$*"; }\n' + body
             + "unplanned_exit data-1 7\nlog_bytes meta-1\n", "t", str(self.run_dir / "work")],
            capture_output=True, text=True, timeout=30, check=False)
        self.assertEqual(done.returncode, 0, done.stderr)
        self.assertEqual(done.stdout.splitlines(), [
            f"node_exit node=data-1 pid=7 planned=false oom=false log_bytes={self.log(2).stat().st_size}", "null"])
        self.assertIn('"signal=\\"$signal\\"" "log_bytes=$(log_bytes "$name")"', shell_function(script, "stop_node_named"))


class WhatWasSoaked(unittest.TestCase):
    """A verdict that cannot say what it is about is no evidence (#727)."""

    RELEASE = {**BUILD, "source": "release", "release": {"tag": "v9.8.7", "archive": "x.tar.gz", "archive_sha256": "d" * 64}}

    def judge(self, profile="smoke", run=None, **kwargs):
        with tempfile.TemporaryDirectory() as tmp:
            write_run(Path(tmp), run or healthy_run(cs.load(profile)), **kwargs)
            return ce.evaluate_run_dir(cs.load(profile), Path(tmp))

    def test_a_build_and_a_release_are_named(self):
        for record, name in ((BUILD, "a build, no release's evidence (vtop-node 9.8.7"), (self.RELEASE, "release v9.8.7 (x.tar.gz")):
            result = self.judge(binaries=record)
            self.assertEqual(result["result"], "PASS")
            self.assertIn(f"  soaked:    {name}", ce.render(result))

    def test_a_run_that_does_not_say_is_no_result(self):
        without = {k: v for k, v in BUILD.items() if k != "vtop_node"}
        nameless = {**self.RELEASE, "release": {"tag": "v9.8.7"}}
        untagged = {**self.RELEASE, "release": {"archive_sha256": "d" * 64}}
        lost = {**self.RELEASE, "release": None}
        for record in ({}, None, without, nameless, untagged, lost, {**BUILD, "vtopctl": {"sha256": None}}):
            result = self.judge(binaries=record)
            self.assertEqual(result["result"], "NO RESULT", record)
            self.assertEqual(result_of(result, "records_complete"), "NO RESULT", record)
        result = self.judge(without=("binaries.json",))
        self.assertEqual((failed(result), result["result"]), ({"records_complete"}, "NO RESULT"))
        self.assertIn("binaries.json", next(c for c in result["criteria"] if c["id"] == "records_complete")["observed"])

    def test_the_week_judges_a_release_only(self):
        self.assertTrue(cs.load("7d")["release_required"])
        self.assertFalse(cs.load("smoke")["release_required"])
        self.assertIn("names no release", ce.identity_problem(cs.load("7d"), BUILD))
        self.assertEqual(ce.identity_problem(cs.load("7d"), self.RELEASE), "")

    def test_release_required_is_checked(self):
        with self.assertRaisesRegex(cs.ProfileError, "release_required"):
            cs.validate({**cs.load("smoke"), "release_required": "yes"})


class OneObservation(unittest.TestCase):
    """A criterion is judged on the whole run or not at all (#727): every one of
    these passed on a single sample."""

    def setUp(self):
        self.profile = cs.load("smoke")
        self.run_ = healthy_run(self.profile)

    def forget(self, kind, name, after=0.0, before=math.inf):
        """`name` recorded in the first sample only, or outside (after, before)."""
        for sample in self.run_["samples"]:
            if after < sample["elapsed_s"] < before:
                for node in sample["nodes"].values():
                    if node["kind"] == kind or kind == "any":
                        node.pop(name, None)
                        node.get("metrics", {}).pop(name, None)

    def judge(self):
        result = verdict(self.profile, self.run_)
        return failed(result), result["result"]

    def test_a_series_seen_once_is_no_result(self):
        for kind, name, criterion in (
            ("meta", "vtop_meta_state_records", {"meta_records"}),
            ("meta", "raft_leader", {"one_meta_leader_per_term"}),
            ("meta", "vtop_meta_raft_last_applied_index", {"series_samples"}),
            ("data", "vtop_broker_candidate_leading", {"series_samples", "one_range_leader_per_epoch"}),
        ):
            with self.subTest(name):
                self.run_ = healthy_run(self.profile)
                self.forget(kind, name)
                self.assertEqual(self.judge(), (criterion, "NO RESULT"))

    def test_a_series_measured_only_late_is_no_result(self):
        # Enough of it for the trend and the levels, which look at the end.
        for kind, name in (("data", "data_dir_bytes"), ("any", "open_fds")):
            with self.subTest(name):
                self.run_ = healthy_run(self.profile)
                self.forget(kind, name, after=-1, before=300)
                self.assertEqual(self.judge(), ({"series_samples"}, "NO RESULT"))

    def test_one_node_short_is_enough(self):
        for sample in self.run_["samples"][1:]:
            sample["nodes"]["data-2"].pop("open_fds", None)
        result = verdict(self.profile, self.run_)
        self.assertEqual(result_of(result, "series_samples"), "NO RESULT")
        self.assertIn("data-2, open files", next(c for c in result["criteria"] if c["id"] == "series_samples")["observed"])

    def test_the_kills_for_memory_are_counted_throughout_or_not_at_all(self):
        for sample in self.run_["samples"][1:]:
            sample["oom_kills"] = None
        self.assertEqual(self.judge(), ({"no_memory_kill"}, "NO RESULT"))

    def test_a_fault_that_was_seen_counts_however_little_was_sampled(self):
        self.run_["samples"][0]["nodes"]["meta-2"]["metrics"]["raft_leader"] = True
        self.run_["samples"][1]["nodes"]["meta-2"]["metrics"]["vtop_meta_state_records"] += 1000
        for sample in self.run_["samples"][2:]:
            for node in sample["nodes"].values():
                for name in ("raft_leader", "vtop_meta_state_records"):
                    node.get("metrics", {}).pop(name, None)
        result = verdict(self.profile, self.run_)
        self.assertEqual((result_of(result, "one_meta_leader_per_term"), result_of(result, "meta_records")), ("FAIL", "FAIL"))

    def test_a_week_of_faults_leaves_enough_of_everything(self):
        # Everything a fault of the plan hides, at its worst: a node cut off or
        # stopped does not answer, one that was killed starts for half a
        # minute, neither the range nor metadata has a leader for a minute
        # after each fault, and the sampler loses two minutes at each.
        week = cs.load("7d")
        run = healthy_run(week)
        plan = [(f.at_s, f.at_s + f.hold_s, f.kind) for f in cs.build_plan(week)]
        for sample in run["samples"]:
            at = sample["elapsed_s"]
            since, until, kind = next(((s, u, k) for s, u, k in plan if s <= at < u + 120), (0, 0, None))
            if kind in ("partition", "pause") and at < until:
                for name in ("data-1", "meta-1"):
                    sample["nodes"][name].pop("metrics", None)
            if kind and at < since + 60:
                for node in sample["nodes"].values():
                    metrics = node.get("metrics", {})
                    metrics.pop("raft_leader", None)
                    if "vtop_broker_candidate_leading" in metrics:
                        metrics["vtop_broker_candidate_leading"] = 0.0
            if kind and since + 60 <= at < since + 180:
                sample["elapsed_s"] = None
        run["samples"] = [s for s in run["samples"] if s["elapsed_s"] is not None]
        result = verdict(week, run)
        self.assertEqual((failed(result), result["result"]), (set(), "PASS"),
                         [c for c in result["criteria"] if not c["passed"]])

    def test_the_time_without_a_leader_after_each_fault_is_no_gap_in_the_samples(self):
        # A smoke whose range is without a leader for 30 s after every fault
        # has one in fewer than 90% of its samples.
        for sample in self.run_["samples"]:
            if any(f.at_s <= sample["elapsed_s"] < f.at_s + 30 for f in cs.build_plan(self.profile)):
                for node in sample["nodes"].values():
                    node.get("metrics", {}).pop("raft_leader", None)
                    if "vtop_broker_candidate_leading" in node.get("metrics", {}):
                        node["metrics"]["vtop_broker_candidate_leading"] = 0.0
        self.assertEqual(self.judge(), (set(), "PASS"))

    def test_a_segment_check_of_a_part_of_the_directory_is_no_result(self):
        for sample in self.run_["samples"]:
            for node in sample["nodes"].values():
                if node["kind"] == "data" and node.get("metrics"):
                    node["metrics"][cs.RETAINED_RECORDS] = 5 * self.profile["max_segment_bytes"]
        self.assertEqual(self.judge(), (set(), "PASS"))
        self.run_["finals"]["replicas"]["data-2"]["segments"] = 1
        self.assertEqual(self.judge(), ({"segment_verify"}, "NO RESULT"))


class HistoryIsWhole(unittest.TestCase):
    """The checker's answer is about the history it was given (#727)."""

    def setUp(self):
        self.profile = cs.load("smoke")
        self.run_ = healthy_run(self.profile)
        self.counted = self.run_["history"]["acknowledged_records"]

    def judge(self, **history):
        self.run_["history"].update(history)
        result = verdict(self.profile, self.run_)
        return failed(result), result["result"]

    def test_it_holds_what_the_producer_counted_within_a_batch(self):
        batch = self.profile["batch"]
        for off, expected in ((0, "PASS"), (-batch, "PASS"), (batch, "PASS"), (-batch - 1, "NO RESULT"), (batch + 1, "NO RESULT"),
                              (-self.counted // 2, "NO RESULT")):
            self.assertEqual(self.judge(acknowledged_records=self.counted + off)[1], expected, off)

    def test_the_last_sampled_count_stands_in_for_the_drivers(self):
        for event in self.run_["events"]:
            event.pop("acked", None)
        self.assertEqual(self.judge(), (set(), "PASS"))
        self.assertEqual(self.judge(acknowledged_records=self.counted // 2), ({"history"}, "NO RESULT"))
        for sample in self.run_["samples"]:
            del sample["acked"]
        self.assertEqual(self.judge(acknowledged_records=self.counted), ({"history"}, "NO RESULT"))

    def test_a_batch_that_ended_its_session_may_be_uncounted(self):
        # vtop-node writes it to the history before it counts it, and fails or
        # is killed in between.
        more = {"acknowledged_records": self.counted + 2 * self.profile["batch"]}
        self.assertEqual(self.judge(**more)[1], "NO RESULT")
        for code in (1, 3, 137):
            self.run_ = healthy_run(self.profile)
            self.run_["events"].append(ev(300, "produce_session_end", session=3, exit_code=code, acked=100))
            self.assertEqual(self.judge(**more)[1], "PASS", code)

    def test_fewer_reads_than_succeeded_is_no_result(self):
        self.assertEqual(self.judge(reads=self.run_["history"]["reads"] - 1), ({"history"}, "NO RESULT"))
        self.assertEqual(self.judge(reads=0), ({"history"}, "NO RESULT"))

    def test_what_a_cut_history_makes_of_a_good_run_is_no_fault(self):
        # As the checker answered for the files of a real smoke, cut to a half.
        self.assertEqual(self.judge(valid=False, acknowledged_records=self.counted // 2,
                                    violations={"duplicate": {"count": 1, "first": ["d"]}, "phantom": {"count": 4, "first": ["p"]}}),
                         ({"history"}, "NO RESULT"))
        self.assertEqual(self.judge(valid=False, acknowledged_records=self.counted, reads=11,
                                    violations={"lost": {"count": 6090, "first": ["l"]}}), ({"history"}, "NO RESULT"))

    def test_contradicting_acknowledgements_fail_a_cut_history_too(self):
        half = {"valid": False, "acknowledged_records": self.counted // 2}
        two = {"duplicate": {"count": 2, "first": ["d"]}}
        for proven, expected in ((0, "NO RESULT"), (1, "FAIL"), (2, "FAIL")):
            self.assertEqual(self.judge(**half, violations=two, unproven={"duplicate": 2 - proven, "lost": 0}),
                             ({"history"}, expected), proven)

    def test_what_a_surviving_read_proves_fails_a_history_that_lost_a_read(self):
        # One read is gone. It could have seen the records that were reclaimed,
        # and those acknowledged late. It cannot explain a wrong value.
        reads = self.run_["history"]["reads"] - 1
        lost = {"valid": False, "reads": reads, "violations": {"lost": {"count": 5, "first": ["l"]}}}
        for late, reclaimed, expected in ((5, 0, "NO RESULT"), (0, 5, "NO RESULT"), (2, 3, "NO RESULT"),
                                          (2, 2, "FAIL"), (0, 0, "FAIL")):
            self.assertEqual(self.judge(**lost, unproven={"lost": late, "reclaimed": reclaimed}),
                             ({"history"}, expected), (late, reclaimed))

    def test_a_visible_wrong_value_fails_a_cut_history_too(self):
        half = {"valid": False, "acknowledged_records": self.counted // 2}
        two = {"phantom": {"count": 2, "first": ["p"]}}
        for unproven, expected in ((2, "NO RESULT"), (1, "FAIL")):
            self.assertEqual(self.judge(**half, violations=two, unproven={"phantom": unproven}),
                             ({"history"}, expected), unproven)

    def test_records_no_read_looked_for_are_not_lost(self):
        # The driver was killed between two reads: no producer_stopped, and no
        # read after the last acknowledgements.
        lost = {"valid": False, "violations": {"lost": {"count": 200, "first": ["l"]}}}
        ended = list(self.run_["events"])
        self.run_["events"] = [e for e in ended if e["kind"] != "producer_stopped"]
        for unread, expected in ((200, "NO RESULT"), (199, "FAIL"), (0, "FAIL")):
            result = self.judge(**lost, unproven={"duplicate": 0, "lost": unread})
            self.assertEqual((("history" in result[0]), result[1]), (True, expected), unread)
        # A read after the producer stopped looked for all of them.
        self.run_["events"] = ended
        stopped = max(e["elapsed_s"] for e in ended if e["kind"] == "producer_stopped")
        self.assertTrue(any(e["kind"] == "read" and e["elapsed_s"] >= stopped for e in ended))
        self.assertEqual(self.judge(**lost, unproven={"duplicate": 0, "lost": 200}), ({"history"}, "FAIL"))

    def test_a_violation_the_cut_does_not_explain_fails(self):
        lost = {"lost": {"count": 1, "first": ["acknowledged record 7"]}}
        self.assertEqual(self.judge(valid=False, acknowledged_records=self.counted // 2, violations=lost), ({"history"}, "FAIL"))
        self.assertEqual(self.judge(valid=False, acknowledged_records=self.counted, violations=lost), ({"history"}, "FAIL"))
        self.assertEqual(self.judge(valid=False, reads=3, violations={"phantom": {"count": 1, "first": ["p"]}}),
                         ({"history"}, "FAIL"))


class LostRecords(unittest.TestCase):
    """What is missing without a damaged line to show for it (#727)."""

    def setUp(self):
        self.profile = cs.load("smoke")
        self.run_ = healthy_run(self.profile)

    def judge(self, spoil=lambda run_dir: None, **kwargs):
        with tempfile.TemporaryDirectory() as tmp:
            write_run(Path(tmp), self.run_, **kwargs)
            spoil(Path(tmp))
            result = ce.evaluate_run_dir(self.profile, Path(tmp))
        said = next(c for c in result["criteria"] if c["id"] == "records_complete")
        return result, said

    def test_a_restart_only_the_samples_know_of_is_no_result(self):
        for sample in self.run_["samples"]:
            if sample["elapsed_s"] > 300:
                sample["nodes"]["data-2"]["lifetime"] += 1
        result, said = self.judge()
        self.assertEqual((failed(result), result["result"]), ({"records_complete"}, "NO RESULT"))
        self.assertIn("data-2 was sampled in its lifetime 2", said["observed"])

    def test_a_start_or_an_exit_that_is_missing_is_no_result(self):
        for kind in ("node_start", "node_exit"):
            self.run_ = healthy_run(self.profile)
            gone = next(e for e in self.run_["events"] if e["kind"] == kind and e["elapsed_s"] > 1)
            self.run_["events"].remove(gone)
            result, said = self.judge()
            self.assertEqual(result["result"], "NO RESULT", kind)
            self.assertIn("data-1", said["observed"])

    def test_an_event_the_driver_could_not_record_is_no_result(self):
        result, said = self.judge(lambda d: (d / "events-lost.txt").write_text("node_exit node=data-2 planned=false: no space\n"))
        self.assertEqual((failed(result), result["result"]), ({"records_complete"}, "NO RESULT"))
        self.assertIn("events-lost.txt: 1 event(s)", said["observed"])
        self.assertTrue(self.judge(lambda d: (d / "events-lost.txt").write_text(""))[0]["passed"])

    def test_no_events_are_no_result_and_no_fault(self):
        for spoil in (lambda d: (d / "events.jsonl").write_text(""), lambda d: (d / "events.jsonl").unlink()):
            result, _ = self.judge(spoil)
            self.assertEqual(result["result"], "NO RESULT", [c for c in result["criteria"] if c["result"] == "FAIL"])

    def test_events_cut_at_the_end_of_a_line_are_no_result_and_no_fault(self):
        # What came after the cut is in the samples: the epochs of the faults
        # that are not in the events are no churn.
        self.run_["events"].sort(key=lambda e: e["elapsed_s"])
        for keep in (0.1, 0.25, 0.5, 0.9):
            run = dict(self.run_, events=self.run_["events"][: int(len(self.run_["events"]) * keep)])
            result = verdict(self.profile, run)
            self.assertEqual(result["result"], "NO RESULT", [c for c in result["criteria"] if c["result"] == "FAIL"])

    def test_a_run_whose_driver_was_killed_early_shows_no_slow_producer(self):
        # Nothing says when the load stopped. The records of one minute are not
        # few for the whole planned run; they are a minute's.
        for end in (60.0, 100.0):
            run = {
                "samples": [s for s in self.run_["samples"] if s["elapsed_s"] <= end],
                "events": [e for e in self.run_["events"] if e["elapsed_s"] <= end],
                "leaders": self.run_["leaders"],
                "finals": None,
            }
            run["history"] = dict(self.run_["history"], acknowledged_records=run["samples"][-1]["acked"],
                                  reads=sum(e["kind"] == "read" for e in run["events"]))
            result = verdict(self.profile, run)
            progress = next(c for c in result["criteria"] if c["id"] == "progress")
            self.assertEqual(progress["result"], "NO RESULT", progress)
            self.assertIn("when the load stopped was not recorded", progress["observed"])
            self.assertEqual(result["result"], "NO RESULT", [c for c in result["criteria"] if c["result"] == "FAIL"])

    def cut(self, end, silent=()):
        """The run as recorded up to `end`; `silent` are (node, from, to) in
        which a node was up and gave no metrics."""
        samples = [dict(s, nodes={name: dict(node) for name, node in s["nodes"].items()})
                   for s in self.run_["samples"] if s["elapsed_s"] <= end]
        for name, since, until in silent:
            for sample in samples:
                if since <= sample["elapsed_s"] < until:
                    sample["nodes"][name].pop("metrics", None)
        events = [e for e in self.run_["events"] if e["elapsed_s"] <= end]
        history = dict(self.run_["history"], acknowledged_records=samples[-1]["acked"],
                       reads=sum(e["kind"] == "read" for e in events))
        return verdict(self.profile, dict(self.run_, samples=samples, events=events, finals=None, history=history))

    def test_a_healthy_run_cut_anywhere_shows_no_fault_of_the_cluster(self):
        # Each fault keeps a replica out for as long as it is held and for some
        # seconds more; most cuts below fall into one of those stretches.
        faults = cs.build_plan(self.profile)
        silent = [("data-3", f.at_s, f.at_s + f.hold_s + 20) for f in faults]
        for f in faults:
            for end in (f.at_s + 6, f.at_s + f.hold_s + 1, f.at_s + f.hold_s + 11, f.at_s + f.hold_s + 40):
                result = self.cut(end, silent)
                self.assertEqual(result["result"], "NO RESULT",
                                 (end, [c for c in result["criteria"] if c["result"] == "FAIL"]))

    def test_a_replica_out_for_too_long_fails_a_run_that_was_cut_too(self):
        fault = cs.build_plan(self.profile)[0]
        over = fault.at_s + fault.hold_s + self.profile["recovery_timeout_s"]
        for end, expected in ((over - 10, "NO RESULT"), (over + 20, "FAIL")):
            result = self.cut(end, [("data-3", fault.at_s, math.inf)])
            returned = next(c for c in result["criteria"] if c["id"] == "replicas_return")
            self.assertEqual(returned["result"], expected, returned)

    def test_events_recorded_twice_or_missing_their_ends_are_no_result(self):
        whole = self.run_["events"]
        for events in (whole + whole, *([e for e in whole if e["kind"] != kind] for kind in ("run_start", "load_start", "producer_stopped"))):
            self.run_["events"] = events
            result, said = self.judge()
            self.assertEqual((result["result"], said["result"]), ("NO RESULT", "NO RESULT"), said)
            self.assertRegex(said["observed"], r"(run_start|load_start|producer_stopped)( recorded 2 times|\b)")

    def test_the_samplers_list_of_nodes_is_there(self):
        self.assertEqual(self.judge(without=("nodes.json",))[0]["result"], "NO RESULT")
        self.assertEqual(self.judge(nodes={"meta-1": {}})[0]["result"], "NO RESULT")

    def test_damaged_samples_are_a_gap_and_are_said(self):
        def tear(run_dir):
            path = run_dir / "samples.jsonl"
            lines = path.read_text().splitlines()
            lines[40] = '{"elapsed_s": 200.0, "no'
            path.write_text("\n".join(lines) + "\n")

        result, _ = self.judge(tear)
        self.assertTrue(result["passed"])
        self.assertIn("samples.jsonl: 1 damaged line(s), judged as samples that are missing", ce.render(result))


MiB = 2**20


def one_node_samples(profile, node):
    """Samples of one data node, every `sample_interval_s` over the run, where
    `node(t)` gives (lifetime, rss_bytes, open_fds, data_dir_bytes)."""
    samples = []
    t = 0.0
    while t <= profile["duration_s"]:
        life, rss, fds, data_dir = node(t)
        entry = {
            "kind": "data",
            "lifetime": life,
            "up": True,
            "rss_bytes": rss,
            "open_fds": fds,
            "data_dir_bytes": data_dir,
            "metrics": {},
        }
        samples.append({"elapsed_s": t, "nodes": {"data-2": entry}})
        t += profile["sample_interval_s"]
    return samples


def trends(profile, samples):
    return {c.id: c for c in ce.check_trends(profile, samples)}


class DataDirectorySize(unittest.TestCase):
    """The ceiling comes from the settings, and a directory still growing at
    the end fails under it (#727). The first seven-day soak grew by a whole
    retry window in every segment for each producer session."""

    HOUR = 3600
    V0_12 = {"release": {"tag": "v0.12.1"}}

    def setUp(self):
        self.profile = cs.load("7d")

    def levels(self, size, profile=None, soaked=None):
        profile = profile or self.profile
        samples = one_node_samples(profile, lambda t: (1, 50 * MiB, 40, int(size(t))))
        return ce.check_data_dir_levels(profile, samples), ce.check_ceilings(profile, samples, soaked)[0]

    def test_the_ceiling_is_the_records_the_sidecars_and_the_margin(self):
        # Up to v0.12: 64 MiB of records, and 3 MiB for each of the 16 full
        # segments and the one being written, with a fifth on top.
        self.assertEqual(cs.data_dir_ceiling(self.profile, False), math.ceil((64 + 17 * 3) * MiB * 1.2))
        # The smoke run writes 14,400 records, which do not fill the window.
        smoke = cs.load("smoke")
        self.assertEqual(cs.data_dir_ceiling(smoke, False), math.ceil((2 * MiB + 9 * 14_400 * 48) * 1.2))

    def test_a_bound_that_includes_the_sidecars_gives_a_lower_ceiling(self):
        # Half the bound and one segment in records, ten sidecars beside them,
        # and one more at a roll. That is 2 MiB over the bound before the roll.
        self.assertEqual(cs.data_dir_ceiling(self.profile), math.ceil((32 + 4 + 11 * 3) * MiB * 1.2))
        # Where the sidecars are small, the bound itself and the one sidecar.
        self.profile["max_segment_bytes"] = 16 * MiB
        self.assertEqual(cs.data_dir_ceiling(self.profile), math.ceil((64 + 3) * MiB * 1.2))

    def test_the_ceiling_depends_on_the_version_that_ran(self):
        for tag, counted in (("v0.11.2", False), ("v0.12.0-rc.4", False), ("v0.12.13", False),
                             ("v0.13.0-rc.1", True), ("v0.13.0", True), ("v1.0.0", True)):
            self.assertEqual(cs.counts_sidecars({"release": {"tag": tag}}, []), counted, tag)
        with self.assertRaises(cs.ReleaseError):
            cs.counts_sidecars({"release": {"tag": "main"}}, [])

    def test_a_build_is_judged_by_what_its_nodes_reported(self):
        def samples(*nodes):
            return [{"nodes": {"meta-1": {"metrics": None}, "data-1": {"metrics": dict.fromkeys(names, 1.0)}}}
                    for names in nodes]

        old, new = (cs.RETAINED_RECORDS,), (cs.RETAINED_RECORDS, cs.RETAINED_SIDECARS)
        for soaked in (None, {"source": "build", "release": None}):
            self.assertTrue(cs.counts_sidecars(soaked, samples((), new, old)))
            self.assertFalse(cs.counts_sidecars(soaked, samples((), old)))
            # Nothing said about retention: the lower ceiling.
            self.assertTrue(cs.counts_sidecars(soaked, samples(())))
        # A release's tag decides, whatever was reported.
        self.assertFalse(cs.counts_sidecars({"release": {"tag": "v0.12.1"}}, samples(new)))
        for metric in new:
            self.assertIn(metric, cs.DATA_METRICS)

    def test_the_ceiling_follows_the_settings(self):
        larger = copy.deepcopy(self.profile)
        larger["max_segment_bytes"] *= 4
        self.assertLess(cs.data_dir_ceiling(larger), cs.data_dir_ceiling(self.profile))

    def test_a_tmpfs_that_cannot_hold_the_directory_is_refused(self):
        self.profile["data_tmpfs_mib"] = 138
        with self.assertRaisesRegex(cs.ProfileError, "data_tmpfs_mib"):
            cs.validate(self.profile)
        self.profile["data_tmpfs_mib"] = 139
        cs.validate(self.profile)

    def test_a_directory_under_retention_passes(self):
        # Fills for some hours, then a segment and its sidecar come and go every
        # 23 minutes.
        def held(most):
            return lambda t: min(t / (6.5 * self.HOUR), 1.0) * most * MiB + (t % 1380) / 1380 * 7 * MiB

        for most, soaked in ((60, None), (108, self.V0_12)):
            levels, ceiling = self.levels(held(most), soaked=soaked)
            self.assertTrue(levels.passed, levels.observed)
            self.assertTrue(ceiling.passed, ceiling.observed)
        # What v0.12 may hold is too much for a version that counts sidecars.
        levels, ceiling = self.levels(held(108))
        self.assertTrue(levels.passed, levels.observed)
        self.assertFalse(ceiling.passed, ceiling.observed)

    def test_the_growth_of_the_first_soak_fails(self):
        # 3 MiB more in each of 17 segments with every hourly session.
        levels, ceiling = self.levels(lambda t: 64 * MiB + 15 * MiB * (t / self.HOUR))
        self.assertFalse(levels.passed, levels.observed)
        self.assertFalse(ceiling.passed, ceiling.observed)

    def test_slow_growth_under_the_ceiling_fails(self):
        def size(t):
            return 64 * MiB + 0.36 * MiB * (t / self.HOUR) + (t % 1380) / 1380 * 7 * MiB

        levels, ceiling = self.levels(size, soaked=self.V0_12)
        self.assertTrue(ceiling.passed, ceiling.observed)
        self.assertFalse(levels.passed, levels.observed)

    def test_growth_that_starts_late_fails_where_the_trend_passes(self):
        def size(t):
            return 64 * MiB + max(0, t - 126 * self.HOUR) / self.HOUR * 0.5 * MiB + (t % 1380) / 1380 * 7 * MiB

        samples = one_node_samples(self.profile, lambda t: (1, 50 * MiB, 40, int(size(t))))
        trend = trends(self.profile, samples)["trend_data_dir_bytes"]
        self.assertTrue(trend.passed, trend.observed)
        levels, ceiling = self.levels(size, soaked=self.V0_12)
        self.assertTrue(ceiling.passed, ceiling.observed)
        self.assertFalse(levels.passed, levels.observed)

    def test_a_short_run_may_still_be_filling_its_window(self):
        smoke = cs.load("smoke")

        def filling(t):
            return 2 * MiB + 9 * cs.producer_window_bytes(smoke, t)

        self.assertTrue(self.levels(filling, smoke)[0].passed)
        self.assertFalse(self.levels(lambda t: 3 * filling(t), smoke)[0].passed)

    def test_a_node_not_measured_at_the_end_fails(self):
        samples = one_node_samples(self.profile, lambda t: (1, 50 * MiB, 40, 64 * MiB))
        for sample in samples:
            sample["nodes"]["data-2"]["up"] = sample["elapsed_s"] < 0.8 * self.profile["duration_s"]
        self.assertFalse(ce.check_data_dir_levels(self.profile, samples).passed)
        self.assertFalse(ce.check_data_dir_levels(self.profile, []).passed)


class TrendsAcrossProcesses(unittest.TestCase):
    """Memory and open files are judged per process, the data directory across
    the run (the engine soak's fit, #973). The old fit took the slope inside
    one process and multiplied it by the whole window, so a warm-up repeated
    after every restart read as growth, and growth that only showed from one
    process to the next read as none."""

    LIFETIME_S = 6 * 3600  # a restart every six hours: 22 processes in the 7d window

    def setUp(self):
        self.profile = cs.load("7d")

    def wobble(self, t):
        return (int(t) * 7919 % 13) * 4096

    def test_a_warm_up_repeated_after_every_restart_is_not_a_trend(self):
        # Every process climbs from 75 MiB to the same 230 MiB peak over its
        # first three hours, and its open files from 40 to 70 over five.
        def node(t):
            age = t % self.LIFETIME_S
            rss = 75 * MiB + int(155 * MiB * min(age / 10800, 1.0)) + self.wobble(t)
            return 1 + int(t // self.LIFETIME_S), rss, 40 + min(int(age // 600), 30), 2_000_000 + self.wobble(t)

        result = trends(self.profile, one_node_samples(self.profile, node))
        for series in ("trend_rss_bytes", "trend_open_fds", "trend_data_dir_bytes"):
            self.assertTrue(result[series].passed, result[series].observed)
        self.assertIn("processes compared", result["trend_rss_bytes"].observed)

    def test_growth_from_one_process_to_the_next_fails(self):
        # Flat inside every process, 8 MiB and 2 files more in each new one.
        def node(t):
            life = 1 + int(t // self.LIFETIME_S)
            return life, 100 * MiB + 8 * MiB * life + self.wobble(t), 40 + 2 * life + int(t) % 3, 2_000_000

        result = trends(self.profile, one_node_samples(self.profile, node))
        self.assertFalse(result["trend_rss_bytes"].passed, result["trend_rss_bytes"].observed)
        self.assertFalse(result["trend_open_fds"].passed, result["trend_open_fds"].observed)
        self.assertTrue(result["trend_data_dir_bytes"].passed, result["trend_data_dir_bytes"].observed)

    def test_a_data_directory_that_steps_up_at_each_restart_fails(self):
        # The directory outlives the process: flat inside each one and 2 MiB
        # larger after every restart is growth, which a fit inside one process
        # scores as zero.
        def node(t):
            life = 1 + int(t // self.LIFETIME_S)
            return life, 100 * MiB + self.wobble(t), 40 + int(t) % 3, 2_000_000 + 2 * MiB * life

        result = trends(self.profile, one_node_samples(self.profile, node))
        self.assertFalse(result["trend_data_dir_bytes"].passed, result["trend_data_dir_bytes"].observed)
        self.assertTrue(result["trend_rss_bytes"].passed, result["trend_rss_bytes"].observed)

    def test_a_short_run_projects_a_ramp_over_the_longest_process_not_the_window(self):
        # The smoke run's processes are too short to compare (none lives ten
        # minutes), so memory is fitted inside each, a 200 MiB warm-up over a
        # three minute process. Projected over the 576 s window it read as
        # 640 MiB, over the 256 MiB limit; no process grew for longer than it
        # lived.
        profile = cs.load("smoke")

        def node(t):
            age = t % 180
            return 1 + int(t // 180), 50 * MiB + int(200 * MiB * age / 180), 40, 2_000_000

        result = trends(profile, one_node_samples(profile, node))
        self.assertTrue(result["trend_rss_bytes"].passed, result["trend_rss_bytes"].observed)
        self.assertIn("within each process", result["trend_rss_bytes"].observed)

    def test_a_leak_inside_one_long_process_still_fails_in_a_short_run(self):
        profile = cs.load("smoke")

        def node(t):
            return 1, 50 * MiB + int(t * MiB), 40, 2_000_000

        result = trends(profile, one_node_samples(profile, node))
        self.assertFalse(result["trend_rss_bytes"].passed, result["trend_rss_bytes"].observed)

    def rss(self, kind, node):
        samples = one_node_samples(self.profile, lambda t: (*node(t), 40, 2_000_000))
        for sample in samples:
            sample["nodes"] = {f"{kind}-2": {**sample["nodes"]["data-2"], "kind": kind}}
        return trends(self.profile, samples)["trend_rss_bytes"]

    def test_the_allocators_step_is_no_leak_and_metadata_keeps_the_lower_floor(self):
        # memory-default, data-2: 93.5 to 124.6 MiB between 3 h and 4.3 h with
        # no fault running. A process that takes such a step late in the week,
        # by the peaks of its processes and by the projection inside one.
        def later(growth):
            def by_peaks(t):
                return 1 + int(t // self.LIFETIME_S), int(93.5 * MiB + growth * MiB * t / self.profile["duration_s"]) + self.wobble(t)

            def in_one(t):
                return 1, int(93.5 * MiB + growth * MiB * t / self.profile["duration_s"]) + self.wobble(t)

            return ((by_peaks, "[by the peaks of its processes]"),
                    (in_one, "[only by the in-process projection, the fallback for too few comparable processes]"))

        # Over the window without its warm-up: 45 MiB of 50, and 81 MiB of 90.
        for node, _ in later(50):
            self.assertTrue(self.rss("data", node).passed, self.rss("data", node).observed)
        for (node, basis), (small, _) in zip(later(90), later(50)):
            for found, name in ((self.rss("data", node), "data-2"), (self.rss("meta", small), "meta-2")):
                self.assertFalse(found.passed, found.observed)
                self.assertIn(name, found.detail)
                self.assertIn(basis, found.detail)

    def test_the_floors_are_the_documented_ones(self):
        self.assertEqual(cs.trend_limits(self.profile, "rss_bytes", "data")["min_abs_growth"], 64 * MiB)
        self.assertEqual(cs.trend_limits(self.profile, "rss_bytes", "meta")["min_abs_growth"], 32 * MiB)
        self.assertEqual({cs.trend_limits(self.profile, "rss_bytes", kind)["max_growth_pct"] for kind in ("data", "meta")}, {5})

    def test_a_limit_for_one_kind_of_node_is_checked(self):
        trend = self.profile["criteria"]["trend"]["rss_bytes"]
        for wrong in ({"min_abs_growth": -1}, {"min_abs": 1}, 5, {"max_growth_pct": "5"}):
            trend["data"] = wrong
            with self.assertRaises(cs.ProfileError, msg=wrong):
                cs.validate(self.profile)

    def test_too_few_points_names_the_pairs_it_needed(self):
        # Two samples of one process: nothing to fit, and the failure says
        # what was missing, inside a process for memory, across the window
        # for the data directory.
        profile = cs.load("smoke")
        samples = one_node_samples(profile, lambda t: (1, 50 * MiB, 40, 2_000_000))[-2:]
        result = trends(profile, samples)
        need = profile["criteria"]["trend_min_pairs"]
        self.assertFalse(result["trend_rss_bytes"].passed)
        self.assertIn(f"needs at least {need} pairs of buckets inside one process",
                      result["trend_rss_bytes"].detail)
        self.assertIn(f"needs at least {need} pairs of buckets across the window",
                      result["trend_data_dir_bytes"].detail)

    def test_trend_min_lifetimes_is_optional_and_checked(self):
        profile = copy.deepcopy(cs.load("smoke"))
        profile["criteria"]["trend_min_lifetimes"] = 1
        with self.assertRaisesRegex(cs.ProfileError, "trend_min_lifetimes"):
            cs.validate(profile)
        profile["criteria"]["trend_min_lifetimes"] = 3
        cs.validate(profile)


def shell_function(script, name):
    """The text of `name() { ... }` in the shell script, on one line or to a line that is just `}`."""
    found = re.search(r"^%s\(\) \{(?:[^\n]*\}\n|[^\n]*\n.*?^\}\n)" % re.escape(name), script, re.S | re.M)
    assert found, name
    return found.group(0)


@unittest.skipUnless(shutil.which("bash") and shutil.which("pkill") and shutil.which("pgrep"), "needs bash, pkill, pgrep")
class ProducerShutdown(unittest.TestCase):
    """The end of the soak stops the producer the loop is starting, not only the last one (review of #881)."""

    def test_a_stop_during_the_lease_lookup_launches_no_producer(self):
        script = (Path(__file__).resolve().parent / "cluster-soak.sh").read_text()
        functions = shell_function(script, "producer_loop") + shell_function(script, "stop_producer")
        with tempfile.TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            (tmp / "bin").mkdir()
            fake = tmp / "bin" / "vtop-node"
            fake.write_text("#!/bin/sh\necho launched >> \"$LAUNCHED\"\nwhile :; do sleep 1; done\n")
            fake.chmod(0o755)
            harness = tmp / "harness.sh"
            harness.write_text(
                "RUN_DIR=%(t)s/run; WORKDIR=%(t)s/work; VTOP_NODE=%(t)s/bin/vtop-node\n"
                "LAUNCHED=%(t)s/launched; export LAUNCHED\n"
                "BATCH=1 VALUE_BYTES=1 RATE=1; mkdir -p \"$RUN_DIR\" \"$WORKDIR/logs\"\n"
                "event() { :; }\ncandidate_by_uuid() { echo 1; }\n"
                "emit_client_config_at_epoch() { echo cfg; }\ncandidate_native_addr() { echo addr; }\n"
                # The stop request arrives while the lease is being read.
                "current_lease() { touch \"$RUN_DIR/stop-producer\"; echo 'holder 1'; }\n"
                "%(f)s\nproducer_loop &\nloop=$!\nsleep 0.5\n"
                "stop_producer \"$loop\"; rc=$?\necho \"rc=$rc\"\n"
                "pgrep -f \"%(t)s/bin/vtop-node\" > /dev/null && echo STILL_RUNNING\n"
                "[ -e \"$LAUNCHED\" ] && echo LAUNCHED; exit 0\n" % {"t": tmp, "f": functions}
            )
            try:
                out = subprocess.run(["bash", str(harness)], capture_output=True, text=True, timeout=90).stdout
            finally:
                subprocess.run(["pkill", "-KILL", "-f", str(tmp / "bin" / "vtop-node")], check=False)
            self.assertIn("rc=0", out)
            self.assertNotIn("LAUNCHED", out)
            self.assertNotIn("STILL_RUNNING", out)


# --- what the run runs: a release, or a build (#727) ---------------------------

HARNESS = Path(__file__).resolve().parent / "cluster-soak.sh"
TAG = "v9.8.7-rc.1"
TARGET = "x86_64-unknown-linux-gnu"
ARCHIVE = f"vtop-engine-9.8.7-rc.1-{TARGET}.tar.gz"


def fake_binary(path, version):
    path.write_text(f"#!/bin/sh\necho '{path.name} {version}'\n")
    path.chmod(0o755)
    return path


class ReleaseRecord(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.tmp)
        self.archive = self.tmp / ARCHIVE
        self.archive.write_bytes(b"the release's archive")
        self.sums = self.tmp / "SHA256SUMS"
        self.digest = cs.sha256_file(self.archive)
        self.sums.write_text(f"{self.digest}  ./{ARCHIVE}\n{'0' * 64}  ./{ARCHIVE}.sigstore.json\n")
        self.bundle = self.tmp / f"{ARCHIVE}.sigstore.json"
        self.bundle.write_text("{}")
        self.node = fake_binary(self.tmp / "vtop-node", "9.8.7-rc.1")
        self.ctl = fake_binary(self.tmp / "vtopctl", "9.8.7-rc.1")

    def record(self, **overrides):
        kwargs = {
            "vtop_node": self.node, "vtopctl": self.ctl, "feature_level": 8,
            "feature_level_source": f"{TAG}:crates/vtop-meta/src/command.rs",
            "release": TAG, "target": TARGET, "archive": self.archive, "sums": self.sums,
            "verified_by_fetch_release": True,
        }
        kwargs.update(overrides)
        return cs.binaries_record(**kwargs)

    def test_a_release_records_its_tag_and_the_archive_digest_it_checked(self):
        record = self.record()
        self.assertEqual(record["source"], "release")
        release = record["release"]
        self.assertEqual((release["tag"], release["target"], release["archive"]), (TAG, TARGET, ARCHIVE))
        self.assertEqual(release["archive_sha256"], self.digest)
        self.assertEqual(release["sha256sums_sha256"], cs.sha256_file(self.sums))
        self.assertEqual(release["sigstore_bundle_sha256"], cs.sha256_file(self.bundle))
        self.assertEqual(release["repository"], "allamiro/vtop-engine")
        self.assertTrue(release["sigstore_identity"].endswith(f"release.yml@refs/tags/{TAG}"))
        self.assertEqual(record["vtop_node"]["version"], "vtop-node 9.8.7-rc.1")
        self.assertEqual(record["vtopctl"]["sha256"], cs.sha256_file(self.ctl))
        self.assertEqual(record["feature_level"], 8)
        self.assertEqual(set(record["harness"]), {"commit", "dirty"})

    def test_an_archive_that_is_not_the_one_sha256sums_lists_is_refused(self):
        self.archive.write_bytes(b"swapped after the check")
        with self.assertRaisesRegex(cs.ReleaseError, f"{re.escape(ARCHIVE)} has sha256 [0-9a-f]{{64}}; SHA256SUMS says {self.digest}"):
            self.record()

    def test_an_archive_sha256sums_does_not_list_once_is_refused(self):
        for text, count in (("", 0), (f"{self.digest}  ./{ARCHIVE}\n{self.digest}  {ARCHIVE}\n", 2)):
            self.sums.write_text(text)
            with self.assertRaisesRegex(cs.ReleaseError, f"listed {count} times in SHA256SUMS"):
                self.record()

    def test_a_bare_or_binary_mode_name_in_sha256sums_is_read(self):
        for line in (f"{self.digest}  {ARCHIVE}", f"{self.digest} *{ARCHIVE}"):
            self.sums.write_text(line + "\n")
            self.assertEqual(cs.verify_archive(self.archive, self.sums), self.digest)

    def test_a_binary_that_reports_another_version_is_refused(self):
        fake_binary(self.ctl, "9.8.6")
        with self.assertRaisesRegex(cs.ReleaseError, "reports 'vtopctl 9.8.6', not version 9.8.7-rc.1"):
            self.record()

    def test_a_vtop_node_that_reports_another_version_is_refused(self):
        fake_binary(self.node, "9.8.6")
        with self.assertRaisesRegex(cs.ReleaseError, "reports 'vtop-node 9.8.6', not version 9.8.7-rc.1"):
            self.record()

    def test_a_release_is_recorded_only_after_fetch_release_verified_it(self):
        with self.assertRaisesRegex(cs.ReleaseError, "verified by scripts/compat/fetch-release.sh first"):
            self.record(verified_by_fetch_release=False)
        self.bundle.unlink()
        with self.assertRaisesRegex(cs.ReleaseError, "sigstore.json is not beside"):
            self.record()

    def test_the_repository_verified_against_is_the_one_recorded(self):
        release = self.record(repository="someone/fork")["release"]
        self.assertEqual(release["repository"], "someone/fork")
        self.assertTrue(release["sigstore_identity"].startswith("https://github.com/someone/fork/.github/"))

    def test_a_pre_release_that_is_not_a_candidate_is_refused(self):
        for tag in ("v9.8.7-beta.1", "v9.8.7-rc", "v9.8.7-alpha"):
            with self.assertRaisesRegex(cs.ReleaseError, "is not a release tag"):
                self.record(release=tag)

    def test_another_release_s_archive_is_refused(self):
        other = self.tmp / f"vtop-engine-9.8.6-{TARGET}.tar.gz"
        other.write_bytes(b"x")
        with self.assertRaisesRegex(cs.ReleaseError, "is not v9.8.7-rc.1's archive"):
            self.record(archive=other)

    def test_a_build_records_its_binaries_and_no_release(self):
        record = self.record(release=None, archive=None, sums=None, target=None,
                             feature_level_source="working tree:crates/vtop-meta/src/command.rs")
        self.assertEqual(record["source"], "build")
        self.assertIsNone(record["release"])
        self.assertEqual(record["vtop_node"]["sha256"], cs.sha256_file(self.node))

    def cli(self, *extra):
        out = self.tmp / "binaries.json"
        argv = ["binaries", str(out), "--vtop-node", str(self.node), "--vtopctl", str(self.ctl),
                "--feature-level", "8", "--feature-level-source", "x", *extra]
        err = io.StringIO()
        with contextlib.redirect_stderr(err):
            try:
                code = cs.main(argv)
            except SystemExit as exit_:
                code = exit_.code
        return code, out, err.getvalue()

    def test_the_command_writes_binaries_json_and_refuses_a_mismatch_writing_nothing(self):
        release = ["--release", TAG, "--target", TARGET, "--archive", str(self.archive), "--sums", str(self.sums),
                   "--repository", "someone/fork", "--verified-by-fetch-release"]
        code, out, _ = self.cli(*release)
        self.assertEqual(code, 0)
        written = json.loads(out.read_text())["release"]
        self.assertEqual((written["archive_sha256"], written["repository"]), (self.digest, "someone/fork"))
        out.unlink()
        code, out, err = self.cli(*release[:-1])
        self.assertEqual(code, 2)
        self.assertIn("fetch-release.sh first", err)
        self.assertFalse(out.exists())
        self.archive.write_bytes(b"swapped")
        code, out, err = self.cli(*release)
        self.assertEqual(code, 2)
        self.assertIn("SHA256SUMS says", err)
        self.assertFalse(out.exists())

    def test_release_files_without_a_release_tag_are_a_usage_error(self):
        code, out, err = self.cli("--archive", str(self.archive))
        self.assertEqual(code, 2)
        self.assertIn("give --release TAG", err)
        self.assertFalse(out.exists())

    def test_the_verdict_names_what_was_soaked(self):
        evaluator = Evaluator()
        evaluator.setUp()
        with tempfile.TemporaryDirectory() as tmp:
            run_dir = Path(tmp)
            write_run(run_dir, evaluator.run, binaries=self.record())
            verdict = ce.evaluate_run_dir(evaluator.profile, run_dir)
            self.assertTrue(verdict["passed"])
            self.assertEqual(verdict["soaked"]["release"]["archive_sha256"], self.digest)
            self.assertEqual(verdict["inputs"]["binaries.json"], cs.sha256_file(run_dir / "binaries.json"))


def harness_functions(*names):
    script = HARNESS.read_text()
    found = re.search(r"^SOAK_COMMANDS=\(\n.*?^\)\n", script, re.DOTALL | re.MULTILINE)
    assert found, "SOAK_COMMANDS"
    return found.group(0) + "".join(shell_function(script, name) for name in names)


@unittest.skipUnless(shutil.which("bash"), "needs bash")
class MetadataDirectories(unittest.TestCase):
    """The metadata nodes' data directories are sampled and judged (#727)."""

    def test_the_harness_samples_every_metadata_directory(self):
        script = HARNESS.read_text()
        heredoc = re.search(r'cat > "\$RUN_DIR/nodes\.json" <<EOF\n(.*?)\nEOF\n', script, re.S)
        self.assertIsNotNone(heredoc)
        layout = json.loads(re.sub(r"\$\((\w+) (\d+)\)", r"\1-\2", heredoc[1]))
        self.assertEqual(set(layout), set(NODES))
        # The directory each metadata node is configured with.
        lib = (HARNESS.parent.parent / "lib.sh").read_text()
        self.assertIn('echo "data_dir: $WORKDIR/meta-$id"', lib)
        for n in (1, 2, 3):
            self.assertEqual(layout[f"meta-{n}"]["data_dir"], f"$WORKDIR/meta-{n}")

    def test_compaction_cannot_turn_a_log_chunk_into_snapshot_bytes(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "origin").write_text("0")
            data = root / "meta"
            data.mkdir()
            chunk = data / "old.vmlog"
            chunk.write_bytes(b"x" * 65536)
            layout = {"meta-1": {"kind": "meta", "metrics": "unused", "data_dir": str(data)}}
            stat = os.lstat

            def compact(path):
                result = stat(path)
                if Path(path) == chunk:
                    chunk.unlink()
                return result

            with patch.object(cs.os, "lstat", compact):
                node = cs.sample_once(root, root, layout)["nodes"]["meta-1"]
            self.assertGreater(node["log_bytes"], 0)
            self.assertEqual(node["data_dir_bytes"], node["log_bytes"])

    def test_unreadable_directory_is_a_gap_in_both_sizes(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "origin").write_text("0")
            layout = {"meta-1": {"kind": "meta", "metrics": "unused", "data_dir": str(root)}}
            with patch.object(cs.os, "scandir", side_effect=PermissionError):
                node = cs.sample_once(root, root, layout)["nodes"]["meta-1"]
            self.assertIsNone(node["data_dir_bytes"])
            self.assertIsNone(node["log_bytes"])

    def test_a_sample_records_a_metadata_directory_even_while_the_node_is_down(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            (tmp / "origin").write_text("0")
            data = tmp / "meta-1"
            data.mkdir()
            (data / "log-0000.vmlog").write_bytes(b"x" * 65536)
            (data / "snapshots").mkdir()
            (data / "snapshots" / "snap-1").write_bytes(b"x" * 131072)
            layout = {
                "meta-1": {"kind": "meta", "metrics": "127.0.0.1:1", "data_dir": str(data)},
                "meta-2": {"kind": "meta", "metrics": "127.0.0.1:1", "data_dir": str(tmp / "none")},
            }
            row = cs.sample_once(tmp, tmp, layout)
            # The snapshots count, and the log is known on its own.
            self.assertGreaterEqual(row["nodes"]["meta-1"]["data_dir_bytes"], 65536 + 131072)
            self.assertGreaterEqual(row["nodes"]["meta-1"]["log_bytes"], 65536)
            self.assertLess(row["nodes"]["meta-1"]["log_bytes"], 131072)
            self.assertIsNone(row["nodes"]["meta-2"]["data_dir_bytes"])
            written = json.loads((tmp / "samples.jsonl").read_text())
            self.assertEqual(written["nodes"], row["nodes"])

    @classmethod
    def setUpClass(cls):
        cls.week = healthy_run(cs.load("7d"))

    def judged(self, size_at):
        """The week's verdict with metadata directories of `size_at(t)`: the bytes
        of the log and of the rest."""
        for sample in self.week["samples"]:
            log, rest = size_at(sample["elapsed_s"])
            for name in ("meta-1", "meta-2", "meta-3"):
                sample["nodes"][name].update(log_bytes=int(log), data_dir_bytes=int(log + rest))
        result = verdict(cs.load("7d"), self.week)
        return failed(result), result["result"]

    def test_a_healthy_weeks_directories_pass(self):
        # The epochs of one a fault, at several speeds of the load.
        for rate in (0.4, META_COMMANDS_PER_S, 0.6):
            self.assertEqual(self.judged(lambda t, rate=rate: meta_directory(t, t / 7560, rate)), (set(), "PASS"), rate)

    def test_the_model_is_the_measured_run(self):
        # The fast run: 388,000 commands, a peak of 12.6 MiB, 1.88 MiB a snapshot.
        peak = max(sum(meta_directory(t, 10)) for t in range(0, 7 * 86400, 600)) / 2**20
        self.assertAlmostEqual(peak, 12.6, delta=0.3)
        self.assertGreater(cs.META_DIR_CEILING / 2**20, peak * 1.3)

    def test_the_first_runs_growth_fails_by_its_trend_its_ceiling_and_its_end(self):
        # That run did not measure these directories: its epochs did, each a
        # record that nothing folded.
        found = self.judged(lambda t: meta_directory(t, interpolate(FIRST_RUN_EPOCHS, t / 3600)))
        self.assertEqual(found, ({"trend_meta_dir_bytes", "ceiling_meta_rest_bytes", "level_meta_dir_bytes"}, "FAIL"))

    def test_each_part_of_the_directory_has_its_own_ceiling(self):
        for part, size in (("log", (cs.META_LOG_CEILING + 1, 0)), ("rest", (0, cs.META_REST_CEILING + 1))):
            self.assertEqual(self.judged(lambda t, size=size: size), ({f"ceiling_meta_{part}_bytes"}, "FAIL"))
        self.assertEqual(self.judged(lambda t: (cs.META_LOG_CEILING, cs.META_REST_CEILING)), (set(), "PASS"))
        # Sizes written out, so that a ceiling cannot be moved without this test.
        self.assertEqual((cs.META_LOG_CEILING, cs.META_REST_CEILING), (11_324_621, 7_549_747))

    def test_growth_that_never_reaches_the_old_ceiling_fails(self):
        # Four shapes a trend and one ceiling for the whole directory let through.
        week, day, mib = cs.load("7d")["duration_s"], 86400, 2**20
        late = lambda t: max(t / week - 0.8, 0) / 0.2  # noqa: E731

        def rebuilt(t):  # what two snapshots hold, and the leak since the last rebuild
            log, rest = meta_directory(t, t / 7560)
            return log, rest + 18 * mib * (t % (2 * day)) / week

        shapes = {
            "flat, then up to 17.9 MiB in the last fifth": lambda t: (8 * mib, 1.9 * mib + 8 * mib * late(t)),
            "steady from 4 to 13.5 MiB": lambda t: (2 * mib, 2 * mib + 9.5 * mib * t / week),
            "18 MiB a week, rebuilt small every two days": rebuilt,
        }
        for name, shape in shapes.items():
            found, result = self.judged(shape)
            self.assertEqual(result, "FAIL", name)
            self.assertLessEqual(found, {"trend_meta_dir_bytes", "ceiling_meta_rest_bytes", "level_meta_dir_bytes"}, name)

    def test_directories_nobody_measured_are_no_result(self):
        for profile in (cs.load("7d"), cs.load("smoke")):
            for since in (0, profile["duration_s"] / 2):
                run = healthy_run(profile)
                for sample in run["samples"]:
                    if sample["elapsed_s"] >= since:
                        sample["nodes"]["meta-2"]["data_dir_bytes"] = None
                result = verdict(profile, run)
                self.assertEqual(result["result"], "NO RESULT")
                self.assertIn("meta_dir_samples", failed(result))
                self.assertLessEqual(failed(result), {"meta_dir_samples", "trend_meta_dir_bytes", "level_meta_dir_bytes"})

    def test_a_directory_whose_log_was_not_measured_is_no_result(self):
        run = healthy_run(cs.load("smoke"))
        for sample in run["samples"]:
            sample["nodes"]["meta-2"]["log_bytes"] = None
        result = verdict(cs.load("smoke"), run)
        self.assertEqual((failed(result), result["result"]), ({"meta_dir_samples"}, "NO RESULT"))

    def test_fewer_than_three_metadata_nodes_is_no_result(self):
        run = healthy_run(cs.load("smoke"))
        for sample in run["samples"]:
            del sample["nodes"]["meta-3"]
        self.assertEqual(ce.outcome(ce.check_meta_dir_samples(cs.load("smoke"), run["samples"])), "NO RESULT")
        self.assertEqual(verdict(cs.load("smoke"), run)["result"], "NO RESULT")

    def test_records_that_grow_by_themselves_fail(self):
        # 60,000 records over a week whose range moved 80 times.
        for more, expected in ((cs.META_RECORDS_MARGIN, "PASS"), (cs.META_RECORDS_MARGIN + 1, "FAIL"), (60_000, "FAIL")):
            run = healthy_run(cs.load("smoke"))
            for sample in run["samples"]:
                held = sample["nodes"]["meta-2"].get("metrics")
                if held:
                    held["vtop_meta_state_records"] += more * sample["elapsed_s"] / 720
            result = verdict(cs.load("smoke"), run)
            self.assertEqual((failed(result), result["result"]), (set() if expected == "PASS" else {"meta_records"}, expected))
        for sample in run["samples"]:
            for node in sample["nodes"].values():
                node.get("metrics", {}).pop("vtop_meta_state_records", None)
        result = verdict(cs.load("smoke"), run)
        self.assertEqual((failed(result), result["result"]), ({"meta_records"}, "NO RESULT"))

    def test_memory_that_rises_at_the_end_fails(self):
        # 150 MiB more in the last fifth, in one process that never restarts.
        week = cs.load("7d")
        for sample in self.week["samples"]:
            at = sample["elapsed_s"] / week["duration_s"]
            sample["nodes"]["meta-2"]["rss_bytes"] = int((20 + 750 * max(at - 0.8, 0)) * 2**20)
        try:
            found = ce.check_memory_levels(week, self.week["samples"])
            self.assertEqual(ce.outcome(found), "FAIL")
            self.assertIn("meta-2", found.detail)
            self.assertNotIn("data-1", found.detail)
        finally:
            for sample in self.week["samples"]:
                sample["nodes"]["meta-2"]["rss_bytes"] = 50_000_000
        self.assertEqual(ce.outcome(ce.check_memory_levels(week, self.week["samples"])), "PASS")


class HarnessArguments(unittest.TestCase):
    """cluster-soak.sh's options, read before anything is downloaded or created."""

    def parse(self, *args, env=None):
        script = harness_functions("parse_soak_args") + (
            'parse_soak_args "$@"; rc=$?\n'
            'echo "rc=$rc release=${RELEASE:-} profile=${PROFILE_ARG:-} run_dir=${RUN_DIR:-}"\n'
        )
        done = subprocess.run(["bash", "-c", script, "parse", *args], capture_output=True, text=True,
                              timeout=30, env={"PATH": "/usr/bin:/bin", **(env or {})}, check=False)
        return done.stdout.strip(), done.stderr

    def test_a_release_tag_and_the_two_arguments(self):
        for args in (("--release", "v0.12.0-rc.2", "smoke", "/runs/a"), ("--release=v0.12.0-rc.2", "smoke", "/runs/a")):
            out, _ = self.parse(*args)
            self.assertEqual(out, "rc=0 release=v0.12.0-rc.2 profile=smoke run_dir=/runs/a")

    def test_without_a_release_the_binaries_are_a_build(self):
        out, _ = self.parse("7d", "/runs/b")
        self.assertEqual(out, "rc=0 release= profile=7d run_dir=/runs/b")

    def test_the_environment_names_a_release_and_the_option_overrides_it(self):
        out, _ = self.parse("smoke", "/r", env={"CHAOS_SOAK_RELEASE": "v0.11.2"})
        self.assertIn("release=v0.11.2 ", out)
        out, _ = self.parse("--release", "v0.12.0-rc.2", "smoke", "/r", env={"CHAOS_SOAK_RELEASE": "v0.11.2"})
        self.assertIn("release=v0.12.0-rc.2 ", out)

    def test_what_cannot_be_run_is_refused_with_its_reason(self):
        for args, reason in (
            (("--release",), "--release needs a tag"),
            (("--release=", "smoke", "/r"), "--release needs a tag"),
            (("--release", "v0.12.0-beta.1", "smoke", "/r"), "is not a release tag"),
            (("--release", "0.12.0", "smoke", "/r"), "is not a release tag"),
            (("--release", "v0.12.0-rc.2;reboot", "smoke", "/r"), "is not a release tag"),
            (("--bogus", "smoke", "/r"), "unknown option --bogus"),
            (("smoke",), "usage:"),
            (("smoke", "/r", "extra"), "usage:"),
        ):
            out, err = self.parse(*args)
            self.assertTrue(out.startswith("rc=2 "), (args, out))
            self.assertIn(reason, err, args)


@unittest.skipUnless(shutil.which("bash"), "needs bash")
class HarnessCommands(unittest.TestCase):
    """The binaries must have every command and option the harness passes them;
    a binary that lacks one is refused before the run, naming it."""

    def fake(self, path, helps):
        # helps: subcommand words -> the options its --help lists
        cases = "".join(
            f'  "{words}") echo "Options: {" ".join(f"{flag} <V>" for flag in flags)} --help" ;;\n'
            for words, flags in helps.items()
        )
        path.write_text('#!/bin/bash\nargs="${*%--help}"; args="${args% }"\ncase "$args" in\n'
                        f'{cases}  *) echo "unrecognized subcommand $args" >&2; exit 2 ;;\nesac\n')
        path.chmod(0o755)

    def helps(self):
        node, ctl = {}, {}
        for entry in re.findall(r'^  "([^"]*)"$', harness_functions(), re.MULTILINE):
            words, flags = entry.split(":", 1)
            binary, _, sub = words.partition(" ")
            (node if binary == "VTOP_NODE" else ctl)[sub.strip()] = flags.split()
        return node, ctl

    def check(self, node, ctl):
        with tempfile.TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            self.fake(tmp / "vtop-node", node)
            self.fake(tmp / "vtopctl", ctl)
            script = harness_functions("require_soak_commands") + (
                f'VTOP_NODE={tmp}/vtop-node VTOPCTL={tmp}/vtopctl\nrequire_soak_commands\n'
            )
            done = subprocess.run(["bash", "-c", script], capture_output=True, text=True, timeout=60, check=False)
            return done.returncode, done.stderr

    def test_binaries_with_every_command_pass(self):
        node, ctl = self.helps()
        self.assertIn("produce", node)
        self.assertIn("segment verify", ctl)
        self.assertEqual(self.check(node, ctl), (0, ""))

    def test_a_missing_option_is_named(self):
        node, ctl = self.helps()
        ctl["segment verify"] = [f for f in ctl["segment verify"] if f != "--require"]
        node["produce"] = [f for f in node["produce"] if f != "--history"]
        code, err = self.check(node, ctl)
        self.assertEqual(code, 1)
        self.assertIn("vtopctl segment verify --require", err)
        self.assertIn("vtop-node produce --history", err)

    def test_an_option_that_only_begins_like_one_is_not_taken_for_it(self):
        node, ctl = self.helps()
        node["produce"] = [("--history-file" if f == "--history" else f) for f in node["produce"]]
        code, err = self.check(node, ctl)
        self.assertEqual(code, 1)
        self.assertIn("vtop-node produce --history", err)

    def test_a_missing_subcommand_is_named(self):
        node, ctl = self.helps()
        del ctl["meta range-lease"]
        code, err = self.check(node, ctl)
        self.assertEqual(code, 1)
        self.assertIn("vtopctl meta range-lease (its --help failed)", err)


def ev(at, kind, **fields):
    return {"elapsed_s": float(at), "kind": kind, **fields}


def acked_samples(until, acked_at, step=30, down=()):
    """Samples every `step` s to `until`: what the producer had acknowledged by
    then, and the nodes found down, `down` being (node, from, to or None)."""
    rows = []
    for t in range(0, int(until) + 1, step):
        nodes = {}
        for node, since, to in down:
            if since <= t and (to is None or t < to):
                nodes[node] = {"up": False, "node_down_since": float(-(-since // step) * step)}
        rows.append({"elapsed_s": float(t), "nodes": nodes, "acked": acked_at(t)})
    return rows


class EarlyAbort(unittest.TestCase):
    """When the driver stops a run that can no longer pass (#727): the first
    seven-day soak of v0.12.0-rc.4 ran six and a half days, and 158 of its 167
    faults, after a data node stopped starting."""

    def setUp(self):
        self.profile = cs.load("7d")
        self.up = [ev(5, "node_start", node=name) for name in NODES]
        self.up += [ev(19, "feature_level", when="start", level=11), ev(20, "load_start")]

    def decide(self, events, now, samples=None, profile=None, down=()):
        if samples is None:
            samples = acked_samples(now, lambda t: t * 5, down=down)
        return cs.abort_decision(self.up + events, samples, now, profile or self.profile)

    def test_a_node_down_past_the_limit_aborts(self):
        # Shaped like that run: data-1 exits at 39,608 s and no restart works.
        down = [ev(39608, "node_exit", node="data-1", planned=False)]
        down += [ev(t, "node_restart_failed", node="data-1") for t in range(39609, 43000, 30)]
        sampled = [("data-1", 39608, None)]
        for now in (39609, 40000, 39608 + 1799):
            self.assertIsNone(self.decide([e for e in down if e["elapsed_s"] <= now], now, down=sampled), now)
        # The sample that first found it down came at 39,630 s, and both count.
        found = self.decide([e for e in down if e["elapsed_s"] <= 41430], 39630 + 1800, down=sampled)
        self.assertEqual((found["rule"], found["node"], found["since_s"]), ("node_down", "data-1", 39608.0))
        self.assertIn("data-1", found["reason"])
        self.assertIn("39608", found["reason"])

    def test_a_start_that_was_never_recorded_does_not_end_a_healthy_run(self):
        # Review of #1076: the fault landed and recovered, the load goes on,
        # and only the node_start event is missing.
        events = [ev(3600, "fault_start", id=1), ev(3601, "node_exit", node="data-1", planned=True),
                  ev(3631, "fault_end", id=1, ok=True), ev(3640, "recovered", id=1, ok=True)]
        for now in (5400, 5500, 90000):
            self.assertIsNone(self.decide(events, now, down=[("data-1", 3601, 3630)]), now)
        # A short stop much later, sampled down, is not the old one going on.
        self.assertIsNone(self.decide(events, 90000, down=[("data-1", 3601, 3630), ("data-1", 89970, None)]))

    def test_a_node_that_stays_down_is_found_when_its_exit_was_never_recorded(self):
        # Review of #1076: the samples alone say it is down, and only the
        # start attempts that failed were recorded.
        retries = [ev(39650 + 30 * n, "node_restart_failed", node="data-1") for n in range(60)]
        down = [("data-1", 39608, None)]
        self.assertIsNone(self.decide(retries, 39630 + 1799, down=down))
        found = self.decide(retries, 39630 + 1800, down=down)
        self.assertEqual((found["rule"], found["node"], found["since_s"]), ("node_down", "data-1", 39630))

    def test_a_planned_stop_whose_exit_was_never_recorded_counts_from_its_faults_end(self):
        fault = [ev(3600, "fault_start", id=1)]
        down = [("data-1", 3601, None)]
        self.assertIsNone(self.decide(fault, 3600 + 7200, down=down))
        # Later faults do not start the count anew.
        ended = [*fault, ev(3700, "fault_end", id=1, ok=True), ev(4600, "fault_start", id=2), ev(4700, "fault_end", id=2, ok=True)]
        self.assertIsNone(self.decide(ended, 3700 + 1799, down=down))
        self.assertEqual(self.decide(ended, 3700 + 1800, down=down)["since_s"], 3700)

    def test_a_sampler_that_stopped_ends_the_run_as_a_harness_fault(self):
        samples = acked_samples(40000, lambda t: t * 5)
        last = samples[-1]["elapsed_s"]
        self.assertIsNone(self.decide([], last + 599, samples))
        found = self.decide([], last + 600, samples)
        self.assertEqual((found["rule"], found["node"], found["since_s"]), ("sampler_stopped", None, last))
        self.assertTrue(found["harness_fault"])
        self.assertIn("not of the cluster", found["reason"])
        # One that never took a sample counts from the start of the load.
        self.assertIsNone(self.decide([], 619, []))
        self.assertEqual(self.decide([], 620, [])["rule"], "sampler_stopped")

    def test_a_node_that_came_back_does_not_abort(self):
        events = [ev(1000, "node_exit", node="data-1", planned=False), ev(1040, "node_start", node="data-1")]
        self.assertIsNone(self.decide(events, 90000))

    def test_a_restart_loop_aborts(self):
        # Up for a while each time, so it is never down for long.
        loop = []
        for t in (5000, 5400, 5800):
            loop += [ev(t, "node_exit", node="data-3", planned=False), ev(t + 30, "node_start", node="data-3")]
        self.assertIsNone(self.decide(loop[:4], 5500))
        found = self.decide(loop, 5840)
        self.assertEqual((found["rule"], found["node"], found["since_s"]), ("restart_loop", "data-3", 5000.0))
        # Three exits of three nodes, or three over days, are not a loop.
        apart = [ev(t, "node_exit", node=n, planned=False) for t, n in ((5000, "data-1"), (5010, "data-2"), (5020, "data-3"))]
        self.assertIsNone(self.decide(apart, 5030))
        slow = []
        for t in (5000, 7000, 9000):
            slow += [ev(t, "node_exit", node="data-3", planned=False), ev(t + 30, "node_start", node="data-3")]
        self.assertIsNone(self.decide(slow, 9040))

    def test_three_failed_recoveries_in_a_row_abort_and_a_success_resets_the_count(self):
        def recovered(*outcomes):
            return [ev(3600 * (i + 1), "recovered", id=i + 1, ok=ok) for i, ok in enumerate(outcomes)]

        self.assertIsNone(self.decide(recovered(False, False), 9000))
        found = self.decide(recovered(True, False, False, False), 15000)
        self.assertEqual((found["rule"], found["since_s"]), ("failed_recoveries", 7200.0))
        self.assertIsNone(self.decide(recovered(False, False, True, False, False), 20000))
        self.assertIsNone(self.decide(recovered(False, False, False, True), 15000))

    def test_a_planned_down_node_never_aborts(self):
        fault = [ev(3600, "fault_start", id=1, fault="range_leader_kill"),
                 ev(3601, "node_exit", node="data-1", planned=True)]
        sampled = [("data-1", 3601, None)]
        self.assertIsNone(self.decide(fault, 3601 + 7200, down=sampled))
        # Until the fault ends without bringing it back: down from there on.
        ended = fault + [ev(3700, "fault_end", id=1, ok=False)]
        self.assertIsNone(self.decide(ended, 3700 + 1799, down=sampled))
        found = self.decide(ended, 3700 + 1800, down=sampled)
        self.assertEqual((found["rule"], found["node"], found["since_s"]), ("node_down", "data-1", 3700.0))

    def test_planned_restarts_are_not_a_restart_loop(self):
        events = []
        for i, t in enumerate((3600, 4000, 4400, 4800)):
            events += [ev(t, "fault_start", id=i), ev(t, "node_exit", node="meta-1", planned=True),
                       ev(t + 30, "node_start", node="meta-1"), ev(t + 31, "fault_end", id=i, ok=True)]
        self.assertIsNone(self.decide(events, 4900))

    def test_a_node_already_down_stays_counted_through_another_nodes_fault(self):
        events = [ev(3000, "node_exit", node="data-1", planned=False),
                  ev(3600, "fault_start", id=1, fault="partition")]
        self.assertEqual(self.decide(events, 4800, down=[("data-1", 3000, None)])["node"], "data-1")

    def test_a_producer_that_acknowledges_nothing_aborts(self):
        samples = acked_samples(20000, lambda t: min(t, 6000) * 5)
        for now in (6000, 9570):
            self.assertIsNone(self.decide([], now, [s for s in samples if s["elapsed_s"] <= now]), now)
        found = self.decide([], 9605, [s for s in samples if s["elapsed_s"] <= 9605])
        self.assertEqual((found["rule"], found["node"], found["since_s"]), ("no_acknowledgement", None, 6000.0))

    def test_a_producer_that_never_acknowledged_is_counted_from_the_start_of_the_load(self):
        samples = acked_samples(5000, lambda t: 0)
        self.assertIsNone(self.decide([], 3600, [s for s in samples if s["elapsed_s"] <= 3600]))
        self.assertEqual(self.decide([], 3635, [s for s in samples if s["elapsed_s"] <= 3635])["since_s"], 20.0)

    def test_samples_that_do_not_say_what_was_acknowledged_decide_nothing(self):
        samples = [{"elapsed_s": float(t), "nodes": {}} for t in range(0, 50000, 30)]
        self.assertIsNone(self.decide([], 50000, samples))

    def level(self, now, *said):
        return cs.abort_decision([ev(at, "feature_level", when="x", level=level) for at, level in said], [], now, self.profile)

    def test_a_level_below_the_fix_aborts_at_once_whenever_it_is_said(self):
        for said, rule in (([(1, 10)], "feature_level"), ([(1, 11), (3600, 9)], "feature_level"), ([(1, 11)], None), ([(1, 12)], None)):
            self.assertEqual((self.level(4000, *said) or {}).get("rule"), rule, said)
        found = self.level(2, (1, 9))
        self.assertIn("runs at feature level 9", found["reason"])
        self.assertNotIn("harness_fault", found)

    def test_an_hourly_answer_cannot_replace_the_start_level(self):
        for start in ([], [ev(2, "feature_level", when="start", level=None)]):
            events = start + [ev(3, "load_start")]
            for now in (3, 125):
                if now > 3:
                    events.append(ev(122, "feature_level", when="hourly", level=11))
                found = cs.abort_decision(events, [], now, cs.load("smoke"))
                self.assertIsNotNone(found)
                self.assertEqual((found["rule"], found["harness_fault"]), ("feature_level", True))
                self.assertIn("start", found["reason"])
            events.append(ev(130, "feature_level", when="hourly", level=10))
            self.assertNotIn("harness_fault", cs.abort_decision(events, [], 130, cs.load("smoke")))

    def test_a_level_nobody_said_aborts_once_it_was_asked_for_twice_more(self):
        # The event at the start was lost, or no node answered it: the week does
        # not go on to an end that could only be no result.
        limit = 2 * cs.level_interval_s(self.profile) + 120
        self.assertLess(limit, 3 * 3600)
        for said in ([], [(1, None)], [(1, None), (3600, None)]):
            self.assertIsNone(self.level(limit - 1, *said))
            found = self.level(limit, *said)
            self.assertEqual((found["rule"], found["harness_fault"]), ("feature_level", True))
            self.assertIn("has not said", found["reason"])
        self.assertTrue(self.level(limit, (1, None), (3600, 11))["harness_fault"])

    def test_the_driver_asks_for_the_level_as_often_as_the_check_expects(self):
        found = re.search(r"^LEVEL_INTERVAL=(.*)$", HARNESS.read_text(), re.M)[1]
        for name in ("7d", "smoke"):
            profile = cs.load(name)
            done = subprocess.run(["bash", "-c", f"DURATION={profile['duration_s']}; echo {found}"],
                                  capture_output=True, text=True, check=True)
            self.assertEqual(int(done.stdout), cs.level_interval_s(profile))

    def test_a_healthy_run_is_never_aborted(self):
        # At every check the driver makes: every 30 s for a week, with every
        # planned stop and start, on the samples the command would read.
        for name in ("smoke", "7d"):
            profile = cs.load(name)
            run = healthy_run(profile)
            events = sorted((e for e in run["events"] if e["kind"] != "read"), key=lambda e: e["elapsed_s"])
            self.assertGreater(sum(e["kind"] == "node_exit" for e in events), 2)
            seen, taken, step = [], 0, profile["sample_interval_s"]
            for now in range(0, profile["duration_s"], 30):
                while taken < len(events) and events[taken]["elapsed_s"] <= now:
                    seen.append(events[taken])
                    taken += 1
                upto = now // step + 1
                samples = run["samples"][max(0, upto - 7200 // step):upto]
                self.assertIsNone(cs.abort_decision(seen, samples, now, profile), (name, now))

    def test_the_profiles_validate_with_the_new_keys(self):
        want = {"7d": (1800, 3, 3600), "smoke": (300, 2, 300)}
        for name, limits in want.items():
            profile = cs.load(name)
            self.assertEqual(tuple(profile[k] for k in cs.ABORT_KEYS), limits)

    def test_a_profile_missing_a_key_is_refused(self):
        for key in ("node_down_abort_s", "failed_recoveries_abort", "no_ack_abort_s"):
            profile = copy.deepcopy(self.profile)
            del profile[key]
            with self.assertRaisesRegex(cs.ProfileError, key):
                cs.validate(profile)
            for bad in (0, -1, 1.5, True, "1800"):
                profile[key] = bad
                with self.assertRaisesRegex(cs.ProfileError, key):
                    cs.validate(profile)

    def test_a_limit_that_would_cut_off_an_allowed_recovery_is_refused(self):
        for key in ("node_down_abort_s", "no_ack_abort_s"):
            profile = copy.deepcopy(self.profile)
            profile[key] = 899  # the longest hold, 300 s, and the 600 s to recover
            with self.assertRaisesRegex(cs.ProfileError, key):
                cs.validate(profile)


def stick(run, node, since, until=float("inf")):
    """`node` runs on but takes nothing more from `since`: a replica the leader
    gives no session, as v0.12.1 did after a full disk (#727)."""
    held = None
    for sample in run["samples"]:
        metrics = sample["nodes"][node].get("metrics")
        if metrics and since <= sample["elapsed_s"] < until:
            for name in ("vtop_broker_local_committed_offset", "vtop_broker_cluster_committed_offset"):
                if name in metrics:
                    held = metrics[name] if held is None else held
                    metrics[name] = held


class ReplicaOut(unittest.TestCase):
    """A replica that runs but is out of the set. Every nightly smoke examined
    for #727 passed with one, from the full disk to the end."""

    def setUp(self):
        self.profile = cs.load("smoke")
        self.run_ = healthy_run(self.profile)
        disk = next(f for f in cs.build_plan(self.profile) if f.kind == "disk_full")
        self.start, self.end = disk.at_s, disk.at_s + disk.hold_s

    def decide(self, now, profile=None):
        events = [e for e in sorted(self.run_["events"], key=lambda e: e["elapsed_s"]) if e["elapsed_s"] <= now]
        samples = [s for s in self.run_["samples"] if s["elapsed_s"] <= now]
        return cs.abort_decision(events, samples, now, profile or self.profile)

    def criterion(self):
        found = {c["id"]: c for c in verdict(self.profile, self.run_)["criteria"]}
        return found["replicas_return"]

    def test_a_replica_that_never_comes_back_fails_the_run_and_only_that_criterion(self):
        stick(self.run_, "data-3", self.start + 5)
        self.assertEqual(failed(verdict(self.profile, self.run_)), {"replicas_return"})
        self.assertIn(f"data-3 out from {self.end:.0f} s to the end: it is up but stands at", self.criterion()["detail"])

    def test_it_stops_the_run_at_the_limit_counted_from_the_end_of_its_fault(self):
        # Later faults, each with its own end, do not start the count anew.
        stick(self.run_, "data-3", self.start + 5)
        limit = self.end + self.profile["node_down_abort_s"]
        self.assertIsNone(self.decide(limit - 1))
        found = self.decide(limit)
        self.assertEqual((found["rule"], found["node"], found["since_s"]), ("replica_out", "data-3", self.end))
        self.assertIn("data-3 has been out of the replica set since", found["reason"])

    def test_a_replica_back_in_time_passes_and_one_back_late_fails(self):
        stick(self.run_, "data-3", self.start + 5, self.end + self.profile["recovery_timeout_s"])
        self.assertTrue(self.criterion()["passed"], self.criterion())
        stick(self.run_, "data-2", self.start + 5, self.end + self.profile["recovery_timeout_s"] + 10)
        self.assertFalse(self.criterion()["passed"])
        self.assertIn("data-2 out for", self.criterion()["detail"])

    def test_a_replica_that_stops_answering_or_drops_out_with_no_fault_counts_too(self):
        for sample in self.run_["samples"]:
            if sample["elapsed_s"] >= 200:
                sample["nodes"]["meta-2"].pop("metrics", None)
        self.assertIn("meta-2 out from", self.criterion()["detail"])
        self.assertIn("it is up but does not answer", self.criterion()["detail"])

    def test_a_metadata_node_that_stops_applying_is_out(self):
        for sample in self.run_["samples"]:
            if sample["elapsed_s"] >= 200:
                sample["nodes"]["meta-2"]["metrics"]["vtop_meta_raft_last_applied_index"] = 210.0
        self.assertIn("meta-2 out from", self.criterion()["detail"])

    def test_a_run_sampled_before_the_applied_index_was_recorded_can_be_judged(self):
        for sample in self.run_["samples"]:
            for node in sample["nodes"].values():
                node.get("metrics", {}).pop("vtop_meta_raft_last_applied_index", None)
        self.assertTrue(self.criterion()["passed"])

    def test_a_fault_still_running_never_stops_the_run(self):
        self.run_["events"] = [e for e in self.run_["events"] if e["elapsed_s"] <= self.start]
        stick(self.run_, "data-3", self.start + 5)
        self.assertIsNone(self.decide(self.profile["duration_s"]))

    def test_a_node_met_while_the_run_was_stopping_it_is_not_out(self):
        last = self.run_["samples"][-1]
        last["nodes"]["data-2"] = {"kind": "data", "lifetime": 1, "up": False}
        self.assertTrue(self.criterion()["passed"], self.criterion())

    def test_no_samples_prove_nothing(self):
        self.run_["samples"] = []
        self.assertFalse(self.criterion()["passed"])


class AbortCheckCommand(unittest.TestCase):
    """`cluster_soak.py abort-check`, as the driver calls it."""

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.run_dir = Path(tmp.name)
        (self.run_dir / "origin").write_text(repr(cs.time.monotonic() - 1000))
        self.write([ev(5, "node_start", node="data-1"), ev(19, "feature_level", when="start", level=11), ev(20, "load_start")])
        self.sample([])

    def write(self, events):
        (self.run_dir / "events.jsonl").write_text("".join(json.dumps(e) + "\n" for e in events))

    def sample(self, down):
        rows = acked_samples(1000, lambda t: t * 20, step=5, down=down)
        (self.run_dir / "samples.jsonl").write_text("".join(json.dumps(r) + "\n" for r in rows))

    def kill_data_1(self):
        self.write([ev(5, "node_start", node="data-1"), ev(20, "load_start"),
                    ev(600, "node_exit", node="data-1", planned=False)])
        self.sample([("data-1", 600, None)])

    def check(self):
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            code = cs.main(["abort-check", "smoke", str(self.run_dir)])
        return code, out.getvalue()

    def test_a_run_that_may_go_on_leaves_nothing_behind(self):
        self.assertEqual(self.check(), (0, ""))
        self.assertFalse((self.run_dir / "aborted.json").exists())

    def test_an_abort_is_written_down_and_said_out_loud(self):
        self.kill_data_1()
        code, out = self.check()
        self.assertEqual(code, cs.ABORT_EXIT)
        self.assertRegex(out, r"^=== SOAK ABORTED EARLY: data-1 .* ===\n$")
        saved = json.loads((self.run_dir / "aborted.json").read_text())
        self.assertEqual((saved["rule"], saved["node"], saved["since_s"]), ("node_down", "data-1", 600.0))
        self.assertGreaterEqual(saved["elapsed_s"], 1000)
        last = json.loads((self.run_dir / "events.jsonl").read_text().splitlines()[-1])
        self.assertEqual((last["kind"], last["node"]), ("soak_aborted", "data-1"))

    def test_a_line_being_written_is_not_an_error(self):
        with open(self.run_dir / "events.jsonl", "a") as handle:
            handle.write('{"elapsed_s": 900.0, "kind": "node_ex')
        self.assertEqual(self.check(), (0, ""))


class NoLongerAPass(AbortCheckCommand):
    """What rules a pass out and is no fault of the cluster: the run goes on, for
    what it may still find, and says so once (#727)."""

    def test_an_event_that_was_lost_is_said_once(self):
        (self.run_dir / "events-lost.txt").write_text("node_exit node=data-2: no space\n")
        code, out = self.check()
        self.assertEqual(code, 0)
        self.assertRegex(out, r"^=== THIS RUN CAN NO LONGER PASS: 1 event\(s\) could not be recorded .* ===\n$")
        self.assertEqual(self.check(), (0, ""))
        self.assertFalse((self.run_dir / "aborted.json").exists())
        self.assertIn("could not be recorded", (self.run_dir / "cannot-pass.txt").read_text())

    def test_a_gap_the_samples_cannot_have_is_said_once_for_each(self):
        limit = cs.load("smoke")["criteria"]["max_sample_gap_s"]

        def rows(*gaps):
            measured = {"kind": "data", "up": True, "rss_bytes": 1, "metrics": dict.fromkeys(cs.PROGRESS_METRICS["data"], 1.0)}
            return "".join(json.dumps({**r, "nodes": {"data-1": measured}}) + "\n"
                           for r in acked_samples(1000, lambda t: t * 20, step=5) if not any(since < r["elapsed_s"] < until for since, until in gaps))

        path = self.run_dir / "samples.jsonl"
        path.write_text(rows((300, 300 + limit)))
        self.assertEqual(self.check(), (0, ""))
        path.write_text(rows((300, 305 + limit)))
        code, out = self.check()
        self.assertEqual(code, 0)
        self.assertIn(f"was not sampled for over {limit} s from 300 s", out)
        self.assertEqual(self.check(), (0, ""))
        path.write_text(rows((300, 305 + limit), (600, 605 + limit)))
        out = self.check()[1]
        self.assertIn("from 600 s", out)
        self.assertNotIn("from 300 s", out)
        self.assertFalse((self.run_dir / "aborted.json").exists())

    def test_what_is_warned_of_is_no_pass(self):
        # The warning and the evaluator go by the same limit.
        profile, run = cs.load("smoke"), healthy_run(cs.load("smoke"))
        run["samples"] = [s for s in run["samples"] if not 300 < s["elapsed_s"] < 300 + profile["criteria"]["max_sample_gap_s"] + 10]
        self.assertTrue(cs.sample_gaps(profile, run["samples"]))
        self.assertEqual(verdict(profile, run)["result"], "NO RESULT")
        self.assertEqual(cs.sample_gaps(profile, healthy_run(profile)["samples"]), [])

    @unittest.skipUnless(shutil.which("bash"), "needs bash")
    def test_an_abort_with_nobody_left_to_read_it_still_stops_the_run(self):
        self.kill_data_1()
        read, write = os.pipe()
        os.close(read)
        try:
            done = subprocess.run([sys.executable, str(HARNESS.parent / "cluster_soak.py"), "abort-check", "smoke", str(self.run_dir)],
                                  stdout=write, stderr=subprocess.PIPE, text=True, timeout=60, check=False)
        finally:
            os.close(write)
        self.assertEqual(done.returncode, cs.ABORT_EXIT, done.stderr)
        self.assertTrue((self.run_dir / "aborted.json").exists())


class DamagedRecords(AbortCheckCommand):
    """Neither a record that cannot be written nor one that cannot be read may
    keep a failed run going (review of #1076)."""

    def test_an_abort_that_cannot_be_written_down_still_stops_the_run(self):
        self.kill_data_1()
        (self.run_dir / "aborted.json").mkdir()
        (self.run_dir / "events.jsonl").chmod(0o444)
        code, out = self.check()
        self.assertEqual(code, cs.ABORT_EXIT)
        self.assertTrue(out.startswith("=== SOAK ABORTED EARLY: data-1 "), out)
        self.assertIn("could not write aborted.json", out)

    def test_damaged_lines_are_skipped_counted_and_reported_once(self):
        self.kill_data_1()
        path = self.run_dir / "events.jsonl"
        first, rest = path.read_text().split("\n", 1)
        path.write_text(first + '\n{"elapsed_s": 21.0, "ki\n[]\n{"kind": "node_start"}\n' + rest)
        code, out = self.check()
        self.assertEqual(code, cs.ABORT_EXIT)
        self.assertIn("WARNING: 3 damaged line(s) in events.jsonl", out)
        self.assertNotIn("damaged", self.check()[1])


class Scraping(unittest.TestCase):
    def test_a_node_killed_in_the_middle_of_its_answer_is_a_failed_scrape(self):
        with socket.create_server(("127.0.0.1", 0)) as listener:
            def answer():
                connection, _ = listener.accept()
                with connection:
                    connection.recv(4096)
                    connection.sendall(b"HTTP/1.1 200 OK\r\nContent-Length: 5000\r\n\r\nvtop_x 1\n")

            thread = threading.Thread(target=answer)
            thread.start()
            self.assertIsNone(cs.scrape(f"127.0.0.1:{listener.getsockname()[1]}", ("vtop_x",)))
            thread.join()


def log_leaderships(run):
    """leaders.jsonl as the samples of `run` would have it."""
    led = {(name, int(node["metrics"]["vtop_broker_held_fencing_epoch"])) for sample in run["samples"]
           for name, node in sample["nodes"].items()
           if (node.get("metrics") or {}).get("vtop_broker_candidate_leading") == 1}
    run["leaders"] = [{"node": name, "lifetime": 1, "epoch": epoch, "log": f"data-candidate-{name[5:]}-1.log", "line": 9}
                      for name, epoch in sorted(led)]


def set_epochs(run, epoch_at):
    for sample in run["samples"]:
        for node in sample["nodes"].values():
            if node["kind"] == "data" and node.get("metrics"):
                node["metrics"]["vtop_broker_held_fencing_epoch"] = float(int(epoch_at(sample["elapsed_s"])))
    log_leaderships(run)


class EpochChurn(unittest.TestCase):
    """A range that keeps changing leaders by itself fails (#727)."""

    @classmethod
    def setUpClass(cls):
        cls.week = cs.load("7d")
        cls.healthy = healthy_run(cls.week)

    def setUp(self):
        self.profile = cs.load("smoke")
        self.run_ = healthy_run(self.profile)

    def judge(self, profile=None, run=None):
        run = run or self.run_
        return ce.check_epoch_churn(profile or self.profile, run["samples"], run["events"])

    def test_the_first_runs_epochs_fail_and_only_this_criterion(self):
        run = copy.deepcopy(self.healthy)
        set_epochs(run, lambda t: interpolate(FIRST_RUN_EPOCHS, t / 3600))
        result = verdict(self.week, run)
        self.assertEqual((failed(result), result["result"]), ({"epoch_churn"}, "FAIL"))
        found = next(c for c in result["criteria"] if c["id"] == "epoch_churn")
        self.assertIn("86934 epochs over 167 faults (520.6 a fault)", found["observed"])

    def test_the_loop_fails_from_its_first_hour(self):
        # The first run up to hour 12: 47 epochs in eleven hours, then 367 in one.
        run = copy.deepcopy(self.healthy)
        loop = [(0, 1), (11, 12), (12, 379), (168, 379 + 156)]
        set_epochs(run, lambda t: interpolate(loop, t / 3600))
        found = self.judge(self.week, run)
        self.assertEqual(ce.outcome(found), "FAIL")
        self.assertIn("after fault #11", found.observed)

    def test_an_hour_of_churn_in_a_quiet_week_fails(self):
        # 100 epochs in one hour are 0.6 a fault over the week.
        run = copy.deepcopy(self.healthy)
        faults = [f.at_s + 2 for f in cs.build_plan(self.week)]
        set_epochs(run, lambda t: 1 + sum(at <= t for at in faults) + 100 * min(max(t / 3600 - 90, 0), 1))
        self.assertEqual(ce.outcome(self.judge(self.week, run)), "FAIL")

    def test_the_most_a_fault_may_cost_passes_and_one_more_fails(self):
        limit = self.profile["criteria"]["max_epochs_per_fault"]
        third = cs.build_plan(self.profile)[2].at_s + 2
        for most, expected in ((limit, "PASS"), (limit + 1, "FAIL")):
            set_epochs(self.run_, lambda t, most=most: 1 + most * (t >= third))
            self.assertEqual(ce.outcome(self.judge()), expected, most)

    def test_the_smokes_before_the_fixes_fail_and_those_after_them_pass(self):
        # Epochs over the seven faults of a smoke, 23 recorded runs: always 5
        # since the fixes of #727, 7 to 9 before, 3 or 4 of them after the clock step.
        for epochs, expected in ((5, "PASS"), (6, "PASS"), (7, "FAIL"), (8, "FAIL"), (9, "FAIL")):
            fifth = cs.build_plan(self.profile)[4].at_s + 2
            moved = epoch_times(self.profile)
            set_epochs(self.run_, lambda t, more=epochs - 5: 1 + sum(at <= t for at in moved) + more * (t >= fifth))
            found = self.judge()
            self.assertEqual(ce.outcome(found), expected, found.observed)
            if expected == "FAIL":
                self.assertIn("too many on average", found.detail)

    def test_the_average_is_judged_over_a_whole_plan_only(self):
        # The first faults of the cycle all move the epoch; an aborted run has no more.
        self.run_["events"] = [e for e in self.run_["events"] if not (e["kind"].startswith("fault") and e["elapsed_s"] > 300)]
        self.run_["samples"] = [s for s in self.run_["samples"] if s["elapsed_s"] < 350]
        found = self.judge()
        self.assertEqual(ce.outcome(found), "NO RESULT", found.observed)

    def test_the_newest_epoch_any_node_holds_counts(self):
        # Two nodes are behind: a loop on the third is still a loop.
        for sample in self.run_["samples"]:
            held = sample["nodes"]["data-3"].get("metrics")
            if held:
                held["vtop_broker_held_fencing_epoch"] = 1.0 + sample["elapsed_s"] / 5
        self.assertEqual(ce.outcome(self.judge()), "FAIL")

    def test_churn_before_the_first_fault_and_after_the_last_fails(self):
        for since, where in ((20, "before the first fault"), (660, "after fault #7")):
            set_epochs(self.run_, lambda t, since=since: 1 + min(max(t - since, 0), 30))
            found = self.judge()
            self.assertEqual(ce.outcome(found), "FAIL", found.observed)
            self.assertIn(where, found.detail)

    def test_epochs_nobody_recorded_or_recorded_for_part_of_the_run_are_no_result(self):
        for sample in self.run_["samples"]:
            if sample["elapsed_s"] > 300:
                for node in sample["nodes"].values():
                    node.get("metrics", {}).pop("vtop_broker_held_fencing_epoch", None)
        self.assertEqual(ce.outcome(self.judge()), "NO RESULT")
        self.assertEqual(ce.outcome(self.judge(run={"samples": [], "events": self.run_["events"]})), "NO RESULT")
        # No fault was injected: nothing to hold the epochs against.
        quiet = healthy_run(self.profile)
        set_epochs(quiet, lambda t: 1)
        quiet["events"] = []
        self.assertEqual(ce.outcome(self.judge(run=quiet)), "NO RESULT")

    def test_churn_seen_before_the_records_stop_still_fails(self):
        set_epochs(self.run_, lambda t: 1 + t / 5)
        self.run_["samples"] = [s for s in self.run_["samples"] if s["elapsed_s"] < 300]
        self.assertEqual(ce.outcome(self.judge()), "FAIL")


class MemoryKills(unittest.TestCase):
    """A process the kernel killed for memory is in the verdict (#727)."""

    def setUp(self):
        self.profile = cs.load("smoke")
        self.run_ = healthy_run(self.profile)

    def kill(self, at):
        for sample in self.run_["samples"]:
            if sample["elapsed_s"] >= at:
                sample["oom_kills"] += 1

    def find(self, result):
        return next(c for c in result["criteria"] if c["id"] == "no_memory_kill")

    def test_a_node_killed_for_memory_fails_and_is_named(self):
        self.kill(300)
        self.run_["events"].append(
            {"elapsed_s": 301.0, "kind": "node_exit", "node": "meta-2", "planned": False, "oom": True})
        result = verdict(self.profile, self.run_)
        self.assertEqual((failed(result), result["result"]), ({"no_memory_kill", "no_unplanned_exit"}, "FAIL"))
        self.assertIn("meta-2 at 301 s", self.find(result)["detail"])
        exits = next(c for c in result["criteria"] if c["id"] == "no_unplanned_exit")
        self.assertIn("meta-2 at 301 s, within a minute of a kill for memory", exits["detail"])

    def test_anything_else_killed_for_memory_is_no_result(self):
        self.kill(300)
        result = verdict(self.profile, self.run_)
        self.assertEqual((failed(result), result["result"]), ({"no_memory_kill"}, "NO RESULT"))

    def test_a_count_nobody_recorded_is_no_result(self):
        for sample in self.run_["samples"]:
            sample["oom_kills"] = None
        self.assertEqual(self.find(verdict(self.profile, self.run_))["result"], "NO RESULT")

    def test_a_checker_that_was_killed_does_not_hide_the_fault_that_was_found(self):
        # It leaves an empty history-check.json; the node's exit is still there.
        exit_ = {"elapsed_s": 301.0, "kind": "node_exit", "node": "meta-2", "planned": False, "oom": True}
        for extra, expected in (([exit_], (1, "FAIL")), ([], (2, "NO RESULT"))):
            with tempfile.TemporaryDirectory() as tmp:
                tmp = Path(tmp)
                rows = {**self.run_, "events": self.run_["events"] + extra}
                write_run(tmp, rows)
                (tmp / "history-check.json").write_text("")
                with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
                    code = ce.main(["--profile", "smoke", "--run-dir", str(tmp)])
                saved = json.loads((tmp / "verdict.json").read_text())
                self.assertEqual((code, saved["result"]), expected)
                self.assertEqual(next(c for c in saved["criteria"] if c["id"] == "history")["result"], "NO RESULT")


class FeatureLevel(unittest.TestCase):
    """A run below the level of the fix has not run the fix (#727)."""

    def setUp(self):
        self.profile = cs.load("smoke")
        self.run_ = healthy_run(self.profile)

    def judge(self, soaked=None):
        result = ce.evaluate(self.profile, *(self.run_[k] for k in ("samples", "events", "leaders", "finals", "history")),
                             soaked=soaked)
        return result, next(c for c in result["criteria"] if c["id"] == "feature_level")

    def say(self, **levels):
        self.run_["events"] = [e for e in self.run_["events"] if e["kind"] != "feature_level"]
        self.run_["events"] += [ev(self.profile["duration_s"] if when == "end" else 1,
                                    "feature_level", when=when, level=level) for when, level in levels.items()]

    def test_the_level_and_the_count_are_the_ones_in_the_source(self):
        meta = cs.REPO_ROOT / "crates" / "vtop-meta" / "src"
        for path, name, value in (("command.rs", "TRANSITION_FOLDING_FEATURE_LEVEL: u32", cs.FOLDING_FEATURE_LEVEL),
                                  ("state.rs", "RETAINED_TRANSITION_EPOCHS: u64", cs.RETAINED_TRANSITION_EPOCHS)):
            self.assertIn(f"pub const {name} = {value};", (meta / path).read_text())

    def test_a_run_below_the_level_fails_whatever_else_it_shows(self):
        for levels in ({"start": 10, "end": 10}, {"start": 10}, {"start": None, "end": 9}, {"start": 11, "end": 3}):
            self.say(**levels)
            result, found = self.judge()
            self.assertEqual((failed(result), result["result"]), ({"feature_level"}, "FAIL"), levels)
            self.assertIn("did not have the fix on", found["detail"])

    def test_two_early_answers_do_not_prove_the_level_at_the_end(self):
        self.say(start=11, hourly=11)
        self.assertEqual(self.judge()[0]["result"], "NO RESULT")
        self.run_["events"].append(ev(2, "feature_level", when="end", level=11))
        self.assertEqual(self.judge()[0]["result"], "NO RESULT")

    def test_the_start_answer_is_from_before_the_load(self):
        # Whatever the level was when the load began, it is not known.
        self.say(start=11, end=11)
        for event in self.run_["events"]:
            if event["kind"] == "feature_level" and event["when"] == "start":
                event["elapsed_s"] = 122.0
        self.assertEqual(self.judge()[0]["result"], "NO RESULT")

    def test_a_higher_level_passes(self):
        self.say(start=12, end=12)
        self.assertTrue(self.judge()[0]["passed"])

    def test_a_level_nobody_could_read_is_no_result(self):
        for levels in ({}, {"start": 11}, {"start": 11, "end": None}, {"end": 11}):
            self.say(**levels)
            result, _ = self.judge({"feature_level": 11})
            self.assertEqual((failed(result), result["result"]), ({"feature_level"}, "NO RESULT"), levels)

    def test_the_first_run_is_judged_by_the_level_it_was_raised_to(self):
        self.say()
        _, found = self.judge({"feature_level": 9})
        self.assertEqual(found["result"], "FAIL")
        self.assertIn("raised to 9", found["observed"])

    def test_it_says_whether_the_folding_threshold_was_reached(self):
        said = self.judge()[1]["observed"]
        self.assertIn("folding was not exercised", said)
        self.assertIn("past 1024", said)
        set_epochs(self.run_, lambda t: 1 + 2 * t)
        self.assertIn("the threshold for folding old epochs", self.judge()[1]["observed"])

    @unittest.skipUnless(shutil.which("bash"), "needs bash")
    def test_the_driver_records_what_the_cluster_says(self):
        script = HARNESS.read_text()
        self.assertEqual(re.findall(r"^record_feature_level (\w+)$", script, re.M), ["start", "end"])
        body = shell_function(script, "record_feature_level") + "record_feature_level start\n"
        stubs = ('LEASE_READ_TIMEOUT=5\nVTOPCTL="$1"\nemit_admin_config() { echo "$1"; }\n'
                 'event() { echo "event $*"; }\nsleep() { SECONDS=$((SECONDS + 30)); }\n'
                 'timeout() { shift 2; "$@"; }\n')
        for answer, expected in (
            # The first node does not answer; the second does.
            ('[[ "$*" == *" 2" ]] && echo \'{"feature_level": 11, "nodes": []}\'', 'event feature_level when="start" level=11'),
            ("exit 1", 'event feature_level when="start" level=null'),
            ("echo '{}'", 'event feature_level when="start" level=null'),
        ):
            with tempfile.TemporaryDirectory() as tmp:
                ctl = Path(tmp) / "vtopctl"
                ctl.write_text(f"#!/usr/bin/env bash\n{answer}\n")
                ctl.chmod(0o755)
                done = subprocess.run(["bash", "-c", "set -euo pipefail\n" + stubs + body, "drive", str(ctl)],
                                      capture_output=True, text=True, timeout=60, check=False)
            self.assertEqual((done.returncode, done.stdout.strip()), (0, expected), done.stderr)


class AbortedRunsVerdict(unittest.TestCase):
    """An aborted run is never a pass, whatever else it recorded."""

    ABORTED = {"rule": "node_down", "node": "data-1", "since_s": 300.0, "elapsed_s": 600.0,
               "reason": "data-1 has been down since 300 s (300 s; the limit is 300 s)"}

    def setUp(self):
        self.profile = cs.load("smoke")
        self.run = healthy_run(self.profile)

    def judge(self, aborted=None, events=()):
        with tempfile.TemporaryDirectory() as tmp:
            run_dir = Path(tmp)
            write_run(run_dir, {**self.run, "events": self.run["events"] + list(events)})
            if aborted is not None:
                (run_dir / "aborted.json").write_text(aborted)
            out = io.StringIO()
            with contextlib.redirect_stdout(out):
                code = ce.main(["--profile", "smoke", "--run-dir", str(run_dir)])
            return code, out.getvalue(), json.loads((run_dir / "verdict.json").read_text())

    def test_an_aborted_run_with_no_fault_found_is_no_result(self):
        # Everything else about the run is healthy, to the last sample.
        code, text, saved = self.judge(json.dumps(self.ABORTED))
        self.assertEqual((code, saved["result"], saved["passed"]), (2, "NO RESULT", False))
        self.assertEqual(failed(saved), {"ran_to_completion"})
        criterion = next(c for c in saved["criteria"] if c["id"] == "ran_to_completion")
        self.assertIn("data-1", criterion["observed"])
        self.assertIn("600 s", criterion["observed"])
        self.assertTrue(text.startswith("SOAK ABORTED EARLY at 600 s: data-1 has been down since 300 s"), text)
        self.assertIn("\ncluster soak verdict (smoke): NO RESULT\n", text)
        self.assertEqual(saved["aborted"]["node"], "data-1")
        self.assertIn("aborted.json", saved["inputs"])

    def test_the_event_alone_is_enough(self):
        code, text, saved = self.judge(events=[ev(600, "soak_aborted", **{
            k: v for k, v in self.ABORTED.items() if k != "elapsed_s"})])
        self.assertEqual((code, failed(saved)), (2, {"ran_to_completion"}))
        self.assertTrue(text.startswith("SOAK ABORTED EARLY at 600 s"), text)

    def test_a_damaged_abort_record_is_still_an_abort(self):
        for damaged in ("", "{", "[]", "{}", "null"):
            code, text, saved = self.judge(damaged)
            self.assertEqual((code, failed(saved)), (2, {"ran_to_completion"}), damaged)
            self.assertTrue(text.startswith("SOAK ABORTED EARLY"), text)

    def test_a_run_end_that_says_aborted_is_enough_when_nothing_else_was_written(self):
        for event in self.run["events"]:
            if event["kind"] == "run_end":
                event["aborted"] = "stopped early by the driver"
        code, text, saved = self.judge()
        self.assertEqual((code, failed(saved)), (2, {"run_completed", "ran_to_completion"}))
        self.assertTrue(text.startswith("SOAK ABORTED EARLY"), text)

    def test_the_fault_that_stopped_a_run_fails_it(self):
        # One case for each rule of abort_decision that is about the cluster:
        # the run is stopped, and what stopped it is a fault and not "no result".
        def node_down(run):
            for sample in run["samples"]:
                if sample["elapsed_s"] >= 300:
                    sample["nodes"]["data-1"] = {"kind": "data", "lifetime": 1, "up": False, "node_down_since": 300.0}

        def restart_loop(run):
            run["events"] += [ev(at, "node_exit", node="data-1", planned=False) for at in (310, 340, 370)]

        def failed_recoveries(run):
            for event in run["events"]:
                if event["kind"] == "recovered" and event["id"] in (3, 4):
                    event["ok"] = False

        cases = {
            "node_down": (node_down, "replicas_return"),
            "replica_out": (lambda run: stick(run, "data-3", 300), "replicas_return"),
            "restart_loop": (restart_loop, "no_unplanned_exit"),
            "failed_recoveries": (failed_recoveries, "faults_executed"),
            "no_acknowledgement": (lambda run: None, "progress"),
            "feature_level": (
                lambda run: run["events"].append(ev(1, "feature_level", when="start", level=10)), "feature_level"),
        }
        for rule, (spoil, criterion) in cases.items():
            with self.subTest(rule):
                self.run = healthy_run(self.profile)
                spoil(self.run)
                # Nothing was recorded after the abort but the end stage.
                self.run["samples"] = [s for s in self.run["samples"] if s["elapsed_s"] <= 620]
                self.run["events"] = [e for e in self.run["events"]
                                      if e["elapsed_s"] <= 620 or not e["kind"].startswith(("fault", "recovered", "node"))]
                code, text, saved = self.judge(json.dumps({**self.ABORTED, "rule": rule}))
                results = {c["id"]: c["result"] for c in saved["criteria"]}
                self.assertEqual((code, saved["result"], results[criterion]), (1, "FAIL", "FAIL"), results)
                self.assertEqual(results["ran_to_completion"], "NO RESULT")
                self.assertTrue(text.startswith("SOAK ABORTED EARLY"), text)

    def test_a_sampler_that_stopped_is_no_result(self):
        # The harness stopped the run for a fault of its own.
        self.run["samples"] = [s for s in self.run["samples"] if s["elapsed_s"] <= 300]
        self.run["events"] = [e for e in self.run["events"]
                              if e["elapsed_s"] <= 540 or not e["kind"].startswith(("fault", "recovered", "node"))]
        # The abort ended the wait for the last recovery.
        self.run["events"].append(ev(541, "recovered", id=5, ok=False, aborted=True, recovery_s=3))
        code, text, saved = self.judge(json.dumps({"rule": "sampler_stopped", "node": None, "since_s": 300.0,
                                                   "elapsed_s": 541.0, "harness_fault": True,
                                                   "reason": "the sampler has recorded nothing since 300 s"}))
        self.assertEqual((code, saved["result"]), (2, "NO RESULT"), text)
        results = {c["id"]: c["result"] for c in saved["criteria"]}
        self.assertNotIn("FAIL", results.values())
        for criterion in ("samples", "faults_executed", "epoch_churn", "meta_dir_samples"):
            self.assertEqual(results[criterion], "NO RESULT", criterion)

    def test_a_run_archived_before_the_abort_limits_can_still_be_judged(self):
        old = {k: v for k, v in self.profile.items() if k not in cs.ABORT_KEYS}
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "profile.json"
            path.write_text(json.dumps(old))
            self.assertEqual(cs.load(str(path), judging=True)["name"], "smoke")
            with self.assertRaisesRegex(cs.ProfileError, "node_down_abort_s"):
                cs.load(str(path))
            # Nor one from before the epochs and the metadata directory were judged.
            old["criteria"] = {k: v for k, v in old["criteria"].items() if k != "max_epochs_per_fault"}
            old["criteria"]["trend"] = {k: v for k, v in old["criteria"]["trend"].items() if k != "meta_dir_bytes"}
            path.write_text(json.dumps(old))
            week = cs.load("7d")["criteria"]
            judged = cs.load(str(path), judging=True)["criteria"]
            self.assertEqual(judged["max_epochs_per_fault"], week["max_epochs_per_fault"])
            self.assertEqual(judged["trend"]["meta_dir_bytes"], week["trend"]["meta_dir_bytes"])

    def test_a_run_nobody_aborted_says_so(self):
        code, text, saved = self.judge()
        self.assertEqual(code, 0)
        self.assertIsNone(saved["aborted"])
        self.assertTrue(text.startswith("cluster soak verdict"), text)


@unittest.skipUnless(shutil.which("bash"), "needs bash")
class DriverStopsEarly(unittest.TestCase):
    """The driver's own waits and its fault loop, run with stand-ins for the
    nodes and the cluster: an abort ends the wait it lands in, no later fault
    starts, and the script goes on to the end stage."""

    STUBS = """
set -euo pipefail
RUN_DIR="$1" PROFILE=smoke DURATION=9999 RECOVERY_TIMEOUT=60 STOP_TIMEOUT_SECONDS=5 ABORT_CHECK_INTERVAL=0
ABORT_CHECK_AT=0 SOAK_ABORTED=false EVENTS_LOST=0 OOM_KILLS=3 OOM_SEEN_AT=-60
oom_kills() { cat "$RUN_DIR/oom" 2> /dev/null || echo 3; }
WORKDIR="$RUN_DIR/work"; mkdir -p "$WORKDIR/nodes"
ALL_NODES=(meta-1 data-1)
log() { echo "log $*"; }
event() { echo "event $*"; }
json_string() { echo "\"$1\""; }
elapsed() { echo "${NOW:-0}"; }
node_pid() { [[ "$1" == data-1 && -e "$RUN_DIR/dead" ]] || echo $$; }
start_node_named() { return 1; }
acked_total() { echo 1; }
range_leader() { return 1; }
abort_after() { # stands in for cluster_soak.py: aborts on the N-th check
  local n; n=$(( $(cat "$RUN_DIR/checks" 2> /dev/null || echo 0) + 1 )); echo "$n" > "$RUN_DIR/checks"
  (( n < ABORT_ON )) || { echo "=== SOAK ABORTED EARLY: stand-in ==="; return "${ABORT_CODE:-3}"; }
}
SOAK_PY=(abort_after)
said() { FAULT_TARGET="$1" FAULT_DETAIL="$2"; }
"""

    def drive(self, body, abort_on, **env):
        script = HARNESS.read_text()
        functions = "".join(shell_function(script, n) for n in (
            "node_gone", "note_memory_kills", "unplanned_exit", "stop_node_named",
            "check_abort", "watch_nodes", "soak_sleep", "await_recovery", "run_faults"))
        with tempfile.TemporaryDirectory() as tmp:
            done = subprocess.run(["bash", "-c", self.STUBS + functions + body, "drive", tmp],
                                  capture_output=True, text=True, timeout=60, check=False,
                                  env={"PATH": "/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin", "ABORT_ON": str(abort_on), **env})
        return done

    def test_an_abort_ends_the_wait_and_starts_no_other_fault(self):
        done = self.drive(
            'fault_pause() { echo "fault $2"; soak_sleep 50; echo "undone $2"; said data-1 paused; }\n'
            'PLAN=("1 0 pause 50" "2 0 pause 50")\nrun_faults\necho "end stage, aborted=$SOAK_ABORTED"\n', 3)
        self.assertEqual(done.returncode, 0, done.stderr)
        self.assertEqual(done.stdout.count("fault_start"), 1, done.stdout)
        self.assertIn("undone 0", done.stdout)
        self.assertIn("event recovered id=1 ok=false", done.stdout)
        self.assertEqual(done.stdout.count("=== SOAK ABORTED EARLY"), 1, done.stdout)
        self.assertTrue(done.stdout.rstrip().endswith("end stage, aborted=true"), done.stdout)

    def test_a_node_the_kernel_killed_for_memory_is_recorded_as_that(self):
        # The count moves while the process is still going away.
        gone = 'node_pid() { [[ "$1" == data-1 && -e "$RUN_DIR/dead" ]] && echo 4194999 || echo $$; }\n'
        for before, oom in (('echo 4 > "$RUN_DIR/oom"; watch_nodes;', "true"), ("", "false")):
            done = self.drive(gone + before + 'touch "$RUN_DIR/dead"\nwatch_nodes\n', 99)
            self.assertEqual(done.returncode, 0, done.stderr)
            self.assertIn(f"event node_exit node=data-1 pid=4194999 planned=false oom={oom}", done.stdout)

    def test_the_harness_reads_the_kernels_count(self):
        with tempfile.TemporaryDirectory() as tmp:
            vmstat = Path(tmp) / "vmstat"
            vmstat.write_text("nr_free_pages 12\noom_kill 7\noom_kill_disable 9\n")
            script = shell_function(HARNESS.read_text(), "oom_kills") + 'oom_kills "$1"; oom_kills "$1.none"; echo end\n'
            done = subprocess.run(["bash", "-c", script, "oom", str(vmstat)], capture_output=True, text=True, check=False)
            self.assertEqual((done.stdout, done.stderr), ("7\nend\n", ""))
            self.assertEqual(cs.oom_kills(vmstat), 7)
            self.assertIsNone(cs.oom_kills(Path(tmp) / "none"))

    def test_a_check_that_breaks_is_reported_and_does_not_end_the_run(self):
        done = self.drive('soak_sleep 2\necho "aborted=$SOAK_ABORTED"\n', 1, ABORT_CODE="2")
        self.assertEqual(done.returncode, 0, done.stderr)
        self.assertIn("event abort_check_failed exit_code=2", done.stdout)
        self.assertTrue(done.stdout.rstrip().endswith("aborted=false"), done.stdout)

    def start_of_the_load(self, check_exit, lost=False):
        """The script's own lines from the start of the load to the end of the
        faults, with a check that answers `check_exit` from the start on."""
        text = HARNESS.read_text()
        since = text.index("\nevent load_start\n")
        started = text[since : text.index("\nrun_faults\n", since)]
        loops = "".join(f'{name}_loop() {{ echo "running {name}"; }}\n' for name in ("sampler", "level", "producer", "reader"))
        return self.drive(
            loops + ('echo "node_start node=data-1: no space" > "$RUN_DIR/events-lost.txt"\n' if lost else "") + started
            + '\nwait\nsoak_sleep 1\necho "end stage, aborted=$SOAK_ABORTED"\n',
            1 if check_exit else 10**6, ABORT_CODE=str(check_exit))

    def test_a_start_check_that_does_not_say_go_starts_no_load(self):
        for code, lost in ((1, False), (2, False), (3, False), (127, False), (137, False), (0, True)):
            with self.subTest(code=code, lost=lost):
                done = self.start_of_the_load(code, lost)
                self.assertEqual(done.returncode, 2, done.stdout + done.stderr)
                self.assertIn("event load_start", done.stdout)
                self.assertNotIn("running ", done.stdout)
                self.assertNotIn("end stage", done.stdout)
                self.assertEqual(done.stdout.count("log === SOAK ABORTED EARLY"), int(code != 3), done.stdout)
                if code != 3:  # cluster_soak.py records its own
                    self.assertIn('event soak_aborted rule="start" harness_fault=true reason="', done.stdout)

    def test_a_start_check_that_says_go_starts_the_load(self):
        done = self.start_of_the_load(0)
        self.assertEqual(done.returncode, 0, done.stderr)
        for name in ("sampler", "level", "producer", "reader"):
            self.assertIn(f"running {name}", done.stdout)
        self.assertTrue(done.stdout.rstrip().endswith("end stage, aborted=false"), done.stdout)

    def test_a_node_already_gone_when_a_fault_stops_it_is_no_planned_exit(self):
        gone = 'node_pid() { echo 4194999; }\n'
        for killed, oom in (('echo 4 > "$RUN_DIR/oom";', "true"), ("", "false")):
            done = self.drive(gone + killed + "stop_node_named data-1 KILL\n", 99)
            self.assertEqual(done.returncode, 0, done.stderr)
            self.assertIn(f"event node_exit node=data-1 pid=4194999 planned=false oom={oom}", done.stdout)
            self.assertNotIn("planned=true", done.stdout)
        done = self.drive('sleep 60 & P=$!\nnode_pid() { echo $P; }\nstop_node_named data-1 KILL\n', 99)
        self.assertIn('planned=true signal="KILL"', done.stdout, done.stderr)

    def test_the_sampler_is_started_again_until_the_run_stops_it(self):
        body = shell_function(HARNESS.read_text(), "sampler_loop") + """
mkdir -p "$WORKDIR/logs"
SAMPLE_INTERVAL=1
sleep() { :; }
one_sampler() {  # killed twice, then told to stop
  local n; n=$(( $(cat "$RUN_DIR/samplers" 2> /dev/null || echo 0) + 1 )); echo "$n" > "$RUN_DIR/samplers"
  (( n < 3 )) || touch "$RUN_DIR/stop-sampler"
  return 137
}
SOAK_PY=(one_sampler)
sampler_loop
echo "samplers $(cat "$RUN_DIR/samplers")"
"""
        done = self.drive(body, 99)
        self.assertEqual(done.returncode, 0, done.stderr)
        self.assertEqual(done.stdout.count("event sampler_stopped"), 2, done.stdout)
        self.assertIn("samplers 3", done.stdout)
        # And the harness runs it so.
        self.assertRegex(HARNESS.read_text(), r"(?m)^sampler_loop &$")
        self.assertRegex(HARNESS.read_text(), r"(?m)^level_loop &$")


@unittest.skipUnless(shutil.which("bash"), "needs bash")
class OuterHalf(unittest.TestCase):
    """cluster-soak.sh from its arguments to its exit status, with a stand-in for
    the namespace and for what runs in it. Its status is all that whoever starts
    the soak sees: 0 PASS, 1 FAIL, 2 NO RESULT."""

    @classmethod
    def setUpClass(cls):
        cls.healthy = healthy_run(cs.load("smoke"))

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.tmp = Path(tmp.name).resolve()
        self.run_dir, self.recorded, self.bin = self.tmp / "run", self.tmp / "recorded", self.tmp / "bin"
        self.recorded.mkdir()
        self.bin.mkdir()
        flags = " ".join(sorted(set(re.findall(r"--[a-z-]+", harness_functions()))))
        for name in ("vtop-node", "vtopctl"):
            self.command(name, f"echo '{flags}'")
        for name in ("ip", "iptables", "mount", "gcc", "timeout"):
            self.command(name, "exit 0")
        self.command("dmesg", "exit 1")
        # The probes pass; the run itself is `inner`, given the run directory.
        self.command("unshare", f'[[ "$*" == *VTOP_SOAK_INNER=1* ]] || exit 0\nexec bash "{self.tmp}/inner" "${{@: -1}}"')
        self.inner()

    def command(self, name, body):
        path = self.bin / name
        path.write_text(f"#!/usr/bin/env bash\n{body}\n")
        path.chmod(0o755)

    def inner(self, then="exit 0"):
        (self.tmp / "inner").write_text(f'cp -R "{self.recorded}/." "$1/"\necho 0 > "$1/origin"\ntouch "$1/ready"\n{then}\n')

    def record(self, events=(), without=()):
        run = self.healthy
        rows = {**run, "events": [e for e in run["events"] if e["kind"] not in without] + list(events)}
        write_run(self.recorded, rows, without=("binaries.json",))  # the outer half writes that one
        (self.recorded / "profile.json").write_text(json.dumps(cs.load("smoke")))

    def start(self, profile="smoke", under=(), **env):
        return subprocess.Popen(
            [*under, "bash", str(HARNESS), profile, str(self.run_dir)], stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
            env={"PATH": f"{self.bin}:/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin", "HOME": str(self.tmp),
                 "CHAOS_VTOP_NODE": str(self.bin / "vtop-node"), "CHAOS_VTOPCTL": str(self.bin / "vtopctl"), **env})

    def soak(self, **env):
        process = self.start(**env)
        out, err = process.communicate(timeout=120)
        said = self.run_dir / "verdict.txt"
        return process.returncode, said.read_text() if said.is_file() else "", out + err

    EXIT = ev(300, "node_exit", node="meta-2", planned=False)

    def test_the_status_is_the_verdicts(self):
        for events, without, code, result in (([], (), 0, "PASS"), ([self.EXIT], (), 1, "FAIL"), ([], ("run_end",), 2, "NO RESULT")):
            with self.subTest(result):
                self.record(events, without)
                shutil.rmtree(self.run_dir, ignore_errors=True)
                status, said, log = self.soak()
                self.assertEqual(status, code, log)
                self.assertIn(f"cluster soak verdict (smoke): {result}\n", said)
                self.assertEqual(json.loads((self.run_dir / "verdict.json").read_text())["result"], result)

    def test_a_failed_log_extraction_cannot_pass_on_samples(self):
        self.record()
        logs = self.recorded / "work" / "logs"
        logs.mkdir(parents=True)
        (logs / "data-candidate-2-2.log").mkdir()
        status, said, log = self.soak()
        self.assertEqual(status, 2, log)
        self.assertIn("leaders.jsonl", said)
        self.assertFalse((self.run_dir / "leaders.jsonl").exists())

    def test_a_missing_lifetime_log_cannot_hide_behind_another_leader(self):
        self.record()
        logs = self.recorded / "work" / "logs"
        logs.mkdir(parents=True)
        (logs / "data-candidate-1-1.log").write_text("data_node_role_changed role=leader epoch=1\n")
        nodes = logs.parent / "nodes"
        nodes.mkdir()
        (nodes / "data-1.life").write_text("2")
        status, said, log = self.soak()
        self.assertEqual(status, 2, log)
        self.assertIn("leaders.jsonl", said)

    def test_an_unreadable_input_does_not_hide_a_node_exit(self):
        self.record([self.EXIT])
        path = self.recorded / "history-check.json"
        path.unlink()
        path.mkdir()
        status, said, log = self.soak()
        self.assertEqual(status, 1, log)
        self.assertIn("history-check.json", said)
        self.assertIn("meta-2", said)

    def test_a_driver_that_was_killed_is_judged_by_what_it_recorded(self):
        self.inner("kill -KILL $$")
        for events, code in (([], 2), ([self.EXIT], 1)):
            self.record(events, ("run_end",))
            shutil.rmtree(self.run_dir, ignore_errors=True)
            self.assertEqual(self.soak()[0], code)

    def test_a_harness_told_to_stop_stops_the_run_and_judges_it(self):
        self.inner('trap "touch \\"$1/stopped\\"; exit 143" TERM\nwhile :; do sleep 0.1; done')
        for number, name in ((signal.SIGTERM, "SIGTERM"), (signal.SIGINT, "SIGINT"), (signal.SIGHUP, "SIGHUP")):
            if signal.getsignal(number) == signal.SIG_IGN:
                continue  # these tests run under nohup, and so would the harness
            for events, code in (([], 2), ([self.EXIT], 1)):
                with self.subTest(name, code=code):
                    self.record(events, ("run_end",))
                    shutil.rmtree(self.run_dir, ignore_errors=True)
                    process = self.start()
                    for _ in range(600):
                        if (self.run_dir / "ready").exists():
                            break
                        time.sleep(0.1)
                    time.sleep(0.5)
                    process.send_signal(number)
                    out, err = process.communicate(timeout=60)
                    self.assertEqual(process.returncode, code, out + err)
                    self.assertTrue((self.run_dir / "stopped").exists())
                    self.assertTrue((self.run_dir / "verdict.txt").read_text().startswith("SOAK ABORTED EARLY"))
                    saved = json.loads((self.run_dir / "verdict.json").read_text())
                    self.assertEqual(saved["aborted"]["rule"], "stopped")
                    self.assertIn(name, saved["aborted"]["reason"])

    def test_a_run_under_nohup_outlives_its_terminal(self):
        self.record()
        self.inner(f'until [[ -e "{self.tmp}/go" ]]; do sleep 0.1; done')
        process = self.start(under=("nohup",))
        for _ in range(600):
            if (self.run_dir / "ready").exists():
                break
            time.sleep(0.1)
        process.send_signal(signal.SIGHUP)
        time.sleep(0.5)
        self.assertIsNone(process.poll())
        (self.tmp / "go").touch()
        out, err = process.communicate(timeout=60)
        self.assertEqual(process.returncode, 0, out + err)

    def test_an_output_nobody_reads_any_more_does_not_cost_the_verdict(self):
        # The pipe or the terminal the soak was started from is gone.
        self.inner("trap '' PIPE; echo said || true")
        for events, code in (([], 0), ([self.EXIT], 1)):
            self.record(events)
            shutil.rmtree(self.run_dir, ignore_errors=True)
            process = self.start()
            process.stdout.close()
            process.stderr.close()
            self.assertEqual(process.wait(timeout=60), code)
            self.assertIn("cluster soak verdict (smoke): ", (self.run_dir / "verdict.txt").read_text())

    def test_a_profile_that_judges_a_release_does_not_start_with_a_build(self):
        process = self.start("7d")
        out, err = process.communicate(timeout=60)
        self.assertEqual(process.returncode, 2, out + err)
        self.assertIn("judges a release (release_required): give --release TAG", err)
        self.assertFalse((self.run_dir / "events.jsonl").exists())

    def evaluator(self, body):
        """python3, but `body` for the evaluator."""
        self.command("python3", f'[[ "$1" != *cluster_soak_eval.py ]] || {{ {body}; }}\nexec "{sys.executable}" "$@"')

    def test_an_evaluator_that_does_not_finish_is_no_result(self):
        self.record([self.EXIT])
        for body in ("kill -KILL $$", "exit 1", "exit 0", "echo Traceback; exit 1", "exit 3"):
            with self.subTest(body):
                shutil.rmtree(self.run_dir, ignore_errors=True)
                self.evaluator(body)
                status, said, log = self.soak()
                self.assertEqual(status, 2, log)
                self.assertTrue(said.startswith("cluster soak verdict: NO RESULT: the evaluator did not finish"), said)

    def test_an_evaluator_killed_once_is_asked_again(self):
        self.record([self.EXIT])
        self.evaluator(f'[[ -e "{self.tmp}/killed" ]] || {{ touch "{self.tmp}/killed"; kill -KILL $$; }}')
        self.assertEqual(self.soak()[0], 1)

    def test_a_record_that_cannot_be_written_does_not_change_the_status(self):
        # What the kernel said, and the verdict's text: their names are taken.
        self.command("dmesg", "echo 'Out of memory: Killed process 7 (vtop-node)'")
        self.record([self.EXIT])
        for name in ("kernel-oom.txt", "verdict.txt"):
            (self.recorded / name).mkdir()
            shutil.rmtree(self.run_dir, ignore_errors=True)
            self.assertEqual(self.soak()[0], 1, name)

    def test_what_the_kernel_said_is_kept(self):
        self.command("dmesg", "echo 'Out of memory: Killed process 7 (vtop-node)'")
        self.record()
        self.soak()
        self.assertIn("Killed process 7", (self.run_dir / "kernel-oom.txt").read_text())

    def test_a_run_that_cannot_start_is_no_result(self):
        self.record()
        for name, env in (("no binary", {"CHAOS_VTOP_NODE": str(self.tmp / "none")}), ("no namespaces", {})):
            with self.subTest(name):
                shutil.rmtree(self.run_dir, ignore_errors=True)
                if not env:
                    self.command("unshare", "exit 1")
                status, said, log = self.soak(**env)
                self.assertEqual((status, said), (2, ""), log)
                self.assertFalse((self.run_dir / "events.jsonl").exists())

    @unittest.skipUnless(Path("/proc/self/environ").exists(), "needs /proc")
    def test_what_a_killed_driver_left_running_is_killed_and_nothing_else(self):
        other = subprocess.Popen(["sleep", "60"], env={**os.environ, "VTOP_SOAK_RUN": str(self.run_dir) + "-other"})
        self.addCleanup(other.wait)
        self.addCleanup(other.kill)
        self.inner(f'VTOP_SOAK_RUN="$1" sleep 60 > /dev/null 2>&1 &\necho $! > "{self.tmp}/left"\nkill -KILL $$')
        self.record(without=("run_end",))
        status, _, log = self.soak()
        self.assertEqual(status, 2)
        self.assertIn("left processes of the run behind", log)
        left = Path("/proc", (self.tmp / "left").read_text().strip(), "stat")
        self.assertTrue(not left.exists() or left.read_text().split()[2] == "Z")
        self.assertIsNone(other.poll())


@unittest.skipUnless(shutil.which("bash"), "needs bash")
class DriverHelpers(unittest.TestCase):
    PATHS = "/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin"

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.tmp = Path(tmp.name)

    def bash(self, script, *args):
        return subprocess.run(["bash", "-c", "set -euo pipefail\nlog() { echo \"log $*\"; }\n" + script, "t", *args],
                              capture_output=True, text=True, timeout=60, check=False,
                              env={"PATH": self.PATHS, "T": str(self.tmp)})

    def test_an_event_that_cannot_be_recorded_is_retried_and_then_said_out_loud(self):
        functions = shell_function(HARNESS.read_text(), "event") + shell_function(HARNESS.read_text(), "check_abort")
        done = self.bash(functions + """
RUN_DIR=$T PROFILE=smoke ABORT_CHECK_INTERVAL=30 SOAK_ABORTED=false EVENTS_LOST=0
recorder() { [ "$1" = event ] || return 0; echo try >> "$T/tries"; echo "no space left" >&2; return 1; }
SOAK_PY=(recorder)
event node_start node=data-1
check_abort; check_abort
""")
        self.assertEqual(done.returncode, 0, done.stderr)
        self.assertEqual((self.tmp / "tries").read_text().count("try"), 2)
        self.assertIn("the event 'node_start node=data-1' could not be recorded: no space left", done.stderr)
        self.assertIn("node_start node=data-1", (self.tmp / "events-lost.txt").read_text())
        self.assertEqual(done.stdout.count("could not be recorded"), 1, done.stdout)

    def test_a_node_that_never_got_ready_is_not_left_running(self):
        lib = (HARNESS.parent.parent / "lib.sh").read_text()
        node = self.tmp / "vtop-node"
        node.write_text("#!/bin/bash\nwhile :; do sleep 1; done\n")
        node.chmod(0o755)
        functions = shell_function(lib, "start_command") + shell_function(HARNESS.read_text(), "kill_leftover_nodes")
        done = self.bash("fail() { echo \"$*\" >&2; exit 1; }\n" + functions + """
WORKDIR=$T READY_TIMEOUT_SECONDS=1; mkdir -p "$T/logs"
sleep 60 & other=$!; echo "$other" >> "$T/pids"
pid="$(start_command data-1 never_ready "$T/vtop-node" data --config x)" || kill_leftover_nodes last
hung="$(tail -n 1 "$T/pids")"
kill -0 "$hung" 2> /dev/null && [[ "$(ps -o stat= -p "$hung")" != Z* ]] && echo STILL_RUNNING
kill_leftover_nodes
kill -0 "$other" && echo other_untouched; kill "$other"
""")
        self.assertIn("not ready after 1s", done.stderr)
        self.assertIn("log killed a node", done.stdout)
        self.assertNotIn("STILL_RUNNING", done.stdout)
        self.assertIn("other_untouched", done.stdout)

    @unittest.skipUnless(shutil.which("timeout"), "needs timeout")
    def test_a_segment_command_that_hangs_is_cut_off_and_nothing_starts_after_the_deadline(self):
        step = shell_function(HARNESS.read_text(), "segment_step")
        done = self.bash(step + """
SEGMENT_TIMEOUT=1 VERIFY_DEADLINE=60
segment_step "$T/log" sleep 50 || echo "hung=$?"
segment_step "$T/log" true && echo passed
VERIFY_DEADLINE=0
segment_step "$T/log" true || echo late
""")
        self.assertEqual(done.stdout.split(), ["hung=124", "passed", "late"], done.stderr)
        self.assertIn("no answer within 1 s: sleep 50", (self.tmp / "log").read_text())

    def test_the_drill_refuses_a_used_directory_before_it_kills_anything(self):
        bystander = subprocess.Popen(["sleep", "60"])
        self.addCleanup(bystander.wait)
        self.addCleanup(bystander.kill)
        nodes = self.tmp / "work" / "nodes"
        nodes.mkdir(parents=True)
        (nodes / "data-2.pid").write_text(f"{bystander.pid}\n")
        (self.tmp / "events.jsonl").write_text('{"kind": "recovered"}\n')
        done = subprocess.run(["bash", str(HARNESS.parent / "dead-node-drill.sh"), str(self.tmp)], check=False,
                              capture_output=True, text=True, timeout=60,
                              env={"PATH": self.PATHS, "CHAOS_VTOP_NODE": shutil.which("true")})
        self.assertEqual(done.returncode, 2, done.stderr)
        self.assertIn("already holds a run", done.stderr)
        time.sleep(1.5)
        self.assertIsNone(bystander.poll())


if __name__ == "__main__":
    unittest.main()
