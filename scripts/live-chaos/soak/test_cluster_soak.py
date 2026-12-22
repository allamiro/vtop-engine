"""Unit tests for the cluster soak's profile, recorder and evaluator (#727).

The evaluator is shown a fabricated healthy run, which must pass every
criterion, and then that run with one thing wrong at a time, each of which
must fail the criterion that owns it and nothing else.
"""

import contextlib
import copy
import io
import json
import re
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import cluster_soak as cs  # noqa: E402
import cluster_soak_eval as ce  # noqa: E402

NODES = ("meta-1", "meta-2", "meta-3", "data-1", "data-2", "data-3")


def healthy_run(profile):
    """What a clean run of `profile` records."""
    duration = profile["duration_s"]
    interval = profile["sample_interval_s"]
    samples = []
    t = 0.0
    while t <= duration:
        nodes = {}
        for name in NODES:
            kind = name.split("-")[0]
            wobble = (int(t) * 7919 % 13) * 4096
            entry = {
                "kind": kind,
                "lifetime": 1,
                "up": True,
                "rss_bytes": 50_000_000 + wobble,
                "open_fds": 40 + int(t) % 3,
                "metrics": {},
            }
            if kind == "meta":
                entry["metrics"] = {"vtop_meta_raft_term": 3.0}
                if name == "meta-1":
                    entry["metrics"]["raft_leader"] = True
            else:
                entry["data_dir_bytes"] = 2_000_000 + wobble
                entry["metrics"] = {
                    "vtop_broker_candidate_leading": 1.0 if name == "data-1" else 0.0,
                    "vtop_broker_held_fencing_epoch": 1.0,
                }
            nodes[name] = entry
        samples.append({"elapsed_s": t, "nodes": nodes})
        t += interval
    events = [{"elapsed_s": 0.0, "kind": "run_start"}, {"elapsed_s": 1.0, "kind": "load_start"}]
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
        {"elapsed_s": duration - 5.0, "kind": "producer_stopped"},
        {"elapsed_s": duration - 4.0, "kind": "final_read", "ok": True},
        {"elapsed_s": float(duration), "kind": "run_end"},
    ]
    leaders = [{"node": "data-1", "lifetime": 1, "epoch": 1, "log": "data-candidate-1-1.log", "line": 9}]
    finals = {"replicas": {f"data-{n}": {"segments": 5, "active_tails": 1, "failed": []} for n in (1, 2, 3)}}
    history = {
        "valid": True,
        "acknowledged_records": profile["rate_records_per_s"] * duration,
        "reads": 24,
        "batches": {"ok": 100},
        "violations": {},
    }
    return {"samples": samples, "events": events, "leaders": leaders, "finals": finals, "history": history}


def verdict(profile, run):
    return ce.evaluate(profile, run["samples"], run["events"], run["leaders"], run["finals"], run["history"])


def failed(result):
    return {c["id"] for c in result["criteria"] if not c["passed"]}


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
            logs = Path(tmp)
            (logs / "data-candidate-2-1.log").write_text(
                "x\nINFO data_node_role_changed role=leader range=r epoch=4 from=follower\n"
            )
            (logs / "data-candidate-2-3.log").write_text("INFO data_node_role_changed role=follower epoch=5\n")
            (logs / "meta-1-1.log").write_text("data_node_role_changed role=leader epoch=9\n")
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
        self.assertEqual(failed(verdict(self.profile, self.run)), {"history", "progress"})

    def test_a_memory_leak_fails_the_trend(self):
        for sample in self.run["samples"]:
            sample["nodes"]["data-2"]["rss_bytes"] = 50_000_000 + int(sample["elapsed_s"] * 1_000_000)
        self.assertEqual(failed(verdict(self.profile, self.run)), {"trend_rss_bytes"})

    def test_a_restart_is_not_a_trend(self):
        # Memory drops back at each restart; within each lifetime it is flat.
        for sample in self.run["samples"]:
            life = 1 + int(sample["elapsed_s"] // 180)
            node = sample["nodes"]["data-2"]
            node["lifetime"] = life
            node["rss_bytes"] = 20_000_000 * life
        self.assertTrue(verdict(self.profile, self.run)["passed"])

    def test_a_data_directory_over_its_ceiling_fails(self):
        self.run["samples"][30]["nodes"]["data-3"]["data_dir_bytes"] = 9_000_000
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
        self.assertEqual(failed(verdict(self.profile, self.run)), {"progress"})

    def test_a_run_that_ended_early_fails(self):
        self.run["events"] = [e for e in self.run["events"] if e["kind"] != "run_end"]
        self.assertIn("run_completed", failed(verdict(self.profile, self.run)))

    def test_a_run_directory_is_judged_from_its_files(self):
        with tempfile.TemporaryDirectory() as tmp:
            run_dir = Path(tmp)
            for name, rows in (("samples.jsonl", self.run["samples"]), ("events.jsonl", self.run["events"]),
                               ("leaders.jsonl", self.run["leaders"])):
                (run_dir / name).write_text("".join(json.dumps(r) + "\n" for r in rows))
            (run_dir / "finals.json").write_text(json.dumps(self.run["finals"]))
            (run_dir / "history-check.json").write_text(json.dumps(self.run["history"]))
            with contextlib.redirect_stdout(io.StringIO()):
                self.assertEqual(ce.main(["--profile", "smoke", "--run-dir", str(run_dir)]), 0)
            saved = json.loads((run_dir / "verdict.json").read_text())
            self.assertTrue(saved["passed"])
            self.assertEqual(set(saved["inputs"]), {"samples.jsonl", "events.jsonl", "leaders.jsonl",
                                                    "finals.json", "history-check.json"})
            (run_dir / "events.jsonl").write_text("not json\n")
            with contextlib.redirect_stderr(io.StringIO()):
                self.assertEqual(ce.main(["--profile", "smoke", "--run-dir", str(run_dir)]), 2)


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
    """The text of `name() { ... }` in the shell script (it ends at a line that is just `}`)."""
    found = re.search(r"^%s\(\) \{\n.*?^\}\n" % re.escape(name), script, re.S | re.M)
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
            run = evaluator.run
            for name, rows in (("samples.jsonl", run["samples"]), ("events.jsonl", run["events"]),
                               ("leaders.jsonl", run["leaders"])):
                (run_dir / name).write_text("".join(json.dumps(r) + "\n" for r in rows))
            (run_dir / "finals.json").write_text(json.dumps(run["finals"]))
            (run_dir / "history-check.json").write_text(json.dumps(run["history"]))
            (run_dir / "binaries.json").write_text(json.dumps(self.record()))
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
    """The metadata nodes' data directories are sampled, not judged (#727)."""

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

    def test_a_sample_records_a_metadata_directory_even_while_the_node_is_down(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            (tmp / "origin").write_text("0")
            data = tmp / "meta-1"
            data.mkdir()
            (data / "chunk").write_bytes(b"x" * 65536)
            layout = {
                "meta-1": {"kind": "meta", "metrics": "127.0.0.1:1", "data_dir": str(data)},
                "meta-2": {"kind": "meta", "metrics": "127.0.0.1:1", "data_dir": str(tmp / "none")},
            }
            row = cs.sample_once(tmp, tmp, layout)
            self.assertGreaterEqual(row["nodes"]["meta-1"]["data_dir_bytes"], 65536)
            self.assertIsNone(row["nodes"]["meta-2"]["data_dir_bytes"])
            written = json.loads((tmp / "samples.jsonl").read_text())
            self.assertEqual(written["nodes"], row["nodes"])

    def test_a_metadata_directory_is_not_judged(self):
        profile = cs.load("7d")
        run = healthy_run(profile)
        for n, sample in enumerate(run["samples"]):
            for name in ("meta-1", "meta-2", "meta-3"):
                sample["nodes"][name]["data_dir_bytes"] = 1_000_000 * (n + 1)
        self.assertEqual(failed(verdict(profile, run)), set())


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


if __name__ == "__main__":
    unittest.main()
