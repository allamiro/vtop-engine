"""The sizing rows' harness (#736): what makes a point ok, what makes it a failed row, and what the page draws.

The engine is `scale_rows_stub.py`, the broker a file that a real producer process appends to, and the cluster a
stand-in for its measuring; the real ones run in ci.yml's `scale harness smoke` job (what needs no container) and in
scale-hosted.yml's `rows-smoke` and `rows-planted` profiles. Every planted fault must end as a failed row with its
reason, never as an empty or a passing one, and the page must refuse what a point's own figures contradict.
"""

import json
import os
import re
import sqlite3
import stat
import subprocess
import sys
import time

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from scale import cluster, kafka_lab, report, rows  # noqa: E402
from scale import rows_schema as schema  # noqa: E402
from scale import run as harness  # noqa: E402

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.dirname(os.path.dirname(HERE))
STUB = os.path.join(HERE, "scale_rows_stub.py")
CPU = 7


def shim(path, text):
    path.parent.mkdir(exist_ok=True)
    path.write_text("#!/bin/sh\n" + text)
    path.chmod(path.stat().st_mode | stat.S_IXUSR)
    return str(path)


class FileBroker(kafka_lab.Broker):
    """The broker as a directory: a topic is the file its producer appends to. Keys, shares and checks are the real
    ones."""

    ends_extra = 0

    def start(self):
        self.root = os.environ["ROWS_STUB_KAFKA"]

    def create(self, topic, partitions):
        with open(os.path.join(self.root, f"{topic}.partitions"), "w") as handle:
            handle.write(str(partitions))
        open(os.path.join(self.root, topic), "w").close()

    def producer(self, topic, errors):
        # Appends as it reads, as a broker does; `cat` would hold what it has read.
        code = (
            "import sys\nwith open(sys.argv[1], 'ab', 0) as out:\n"
            "    for got in iter(lambda: sys.stdin.buffer.read1(65536), b''): out.write(got)"
        )
        path = os.path.join(self.root, topic)
        return subprocess.Popen([sys.executable, "-c", code, path], stdin=subprocess.PIPE, stderr=errors)

    def ends(self, topic):
        with open(os.path.join(self.root, f"{topic}.partitions")) as handle:
            partitions = int(handle.read())
        found = dict.fromkeys(range(partitions), 0)
        with open(os.path.join(self.root, topic), "rb") as handle:
            for text in handle:
                key = text.split(b"|", 1)[0]
                found[(kafka_lab.murmur2(key) & 0x7FFFFFFF) % partitions] += 1
        found[0] += self.ends_extra
        return found

    def drop(self, topic):
        os.remove(os.path.join(self.root, topic))

    def remove(self):
        assert not [name for name in os.listdir(self.root) if not name.endswith(".partitions")], "a topic is left"


@pytest.fixture
def lab(tmp_path, monkeypatch):
    """Everything around the engine replaced: (the directory of the topics, monkeypatch)."""
    topics = tmp_path / "topics"
    topics.mkdir()
    monkeypatch.setenv("ROWS_STUB_KAFKA", str(topics))
    shim(tmp_path / "bin" / "vtopctl", f'exec "{sys.executable}" "{STUB}" "$@"\n')
    shim(tmp_path / "bin" / "taskset", '[ "$1" = -c ] || exit 9\nshift 2\nexec "$@"\n')
    monkeypatch.setenv("PATH", f"{tmp_path / 'bin'}{os.pathsep}{os.environ['PATH']}")
    monkeypatch.setattr(rows, "requirements", lambda *_: None)
    monkeypatch.setattr(kafka_lab, "Broker", FileBroker)
    monkeypatch.setattr(rows, "resident_bytes", lambda pid: 50_000_000)
    monkeypatch.setattr(rows, "process_status", lambda pid: {"Cpus_allowed_list": f"\t{CPU}"})

    def hold(self):
        self.cpu, self.others = CPU, {0, 1}

    monkeypatch.setattr(rows.Lab, "hold_cpus", hold)
    monkeypatch.setattr(rows, "thread_siblings", lambda cpu: {3, CPU})
    return monkeypatch


SMALL = {
    "per-core": {"bytes_per_source": 4096, "record_bytes": 256, "batch_records": 100, "timeout_seconds": 30},
    "partitions": {
        "rate": 200,
        "record_bytes": 256,
        "batch_records": 10000,
        "batch_age_seconds": 1,
        "warm_seconds": 1,
        "window_seconds": 7,
        "drift_limit_percent": 5,
        "timeout_seconds": 40,
    },
    "growth": {
        "rounds": 2,
        "batches_per_round": 3,
        "records_per_batch": 5,
        "record_bytes": 256,
        "older_than_days": 0,
        "timeout_seconds": 60,
    },
    "ledger": {"timeout_seconds": 60},
    "cluster": {
        "idle_seconds": 10,
        "records": 640,
        "rate": 64,
        "record_bytes": 512,
        "node_memory": "512m",
        "timeout_seconds": 60,
    },
}


def a_point(kind, variant, scale=3, rep=1, **changed):
    return {"kind": kind, "variant": variant, "scale": scale, "rep": rep, **SMALL[kind], **changed}


def run_points(tmp_path, *points, page=True, run_id="rows-test"):
    work = tmp_path / "work"
    work.mkdir(exist_ok=True)
    the_plan = {"profile": "custom", "for_the_page": page, "points": list(points)}
    assert not [why for point in points for why in schema.point_problems(point)]
    vtopctl = str(tmp_path / "bin" / "vtopctl")
    build = {"released": True, "source": "a stub"}
    code = rows.run(the_plan, vtopctl, vtopctl, str(tmp_path / "results"), run_id, str(work), build)
    assert os.listdir(work) == [], "a point's files are left behind"
    loaded = schema.load_rows(str(tmp_path / "results" / run_id))
    return code, loaded


def one(tmp_path, point):
    code, loaded = run_points(tmp_path, point)
    (row,) = loaded["points"]
    assert code == (0 if row["outcome"] == "ok" else 1), row["detail"]
    return row


# ------------------------------------------------------------------ the plan


def test_the_profiles_are_valid_and_a_hosted_one_fits_its_job():
    with open(schema.PROFILES, encoding="utf-8") as handle:
        names = json.load(handle)["profiles"]
    for name in set(names) - {"per-core"}:
        the_plan = rows.load_profile(name)
        assert rows.worst_seconds(the_plan) <= 350 * 60, f"{name} may outlast a 6 hour job"
    proving = {name for name in names if not rows.load_profile(name)["for_the_page"]}
    assert proving == {"ci", "smoke", "planted", "planted-memory"}
    measured = {p["kind"] for name in set(names) - proving for p in rows.load_profile(name)["points"]}
    assert measured == set(schema.KINDS)
    assert {profile for _, _, profile in report.QUANTITIES} == set(names) - proving


def test_the_smoke_profile_has_every_kind_and_every_variant():
    got = {(p["kind"], p["variant"]) for p in rows.load_profile("smoke")["points"]}
    assert got == {(kind, variant) for kind in schema.KINDS for variant in schema.VARIANTS[kind]}


def test_ci_runs_what_needs_no_container():
    for point in rows.load_profile("ci")["points"]:
        assert point["kind"] not in rows.DOCKER_KINDS and point["variant"] != "kafka"


def test_no_variant_always_goes_first():
    cell = {"variants": ["a", "b", "c"], "scales": [1], "reps": 3, "kind": "x", "_comment": "not a parameter"}
    points = [point for point, _ in schema.expand({"cells": [cell]})]
    assert [p["variant"] for p in points] == ["a", "b", "c", "b", "c", "a", "c", "a", "b"]
    assert "_comment" not in points[0]


@pytest.mark.parametrize(
    "change, why",
    [
        ({"variant": "tail"}, "is not one of"),
        ({"scale": 0}, "scale 0 is not a whole number"),
        ({"rep": True}, "rep True"),
        ({"record_bytes": 1.5}, "record_bytes 1.5"),
        ({"surprise": 1}, "unknown ['surprise']"),
        ({"kind": "speed"}, "is not a point of one of"),
    ],
)
def test_a_plan_with_a_wrong_parameter_is_refused(change, why):
    assert why in "; ".join(schema.point_problems({**a_point("per-core", "file"), **change}))


def test_node_memory_needs_a_unit():
    assert schema.point_problems(a_point("cluster", "replicated", node_memory="512"))


# ------------------------------------------------------------------ records and Kafka's partitions


def test_a_record_is_one_line_of_its_size_and_its_own():
    make = rows.record_maker(256, 3)
    lines = [make(n) for n in range(5000)]
    assert {len(text) for text in lines} == {256}
    assert all(text.count(b"\n") == 1 and text.endswith(b"\n") for text in lines)
    assert len(set(lines)) == 5000 and make(7) == rows.record_maker(256, 3)(7)
    assert b"|" not in lines[0], "the producer's key separator"
    with pytest.raises(harness.Refused, match="no room"):
        rows.record_maker(64)


def test_the_streams_share_one_list_of_texts():
    rows._texts.cache_clear()
    for stream in range(16):
        rows.record_maker(256, stream)
    assert rows._texts.cache_info().misses == 1


def test_appending_adds_whole_records_after_the_last(tmp_path):
    rows.append(str(tmp_path), 2, 0, 3, 256)
    rows.append(str(tmp_path), 2, 3, 2, 256)
    with open(rows.source_path(str(tmp_path), 1), "rb") as handle:
        lines = handle.read().splitlines()
    assert [re.search(rb"seq=001\.(\d+)", text).group(1) for text in lines] == [b"%010d" % n for n in range(5)]


@pytest.mark.parametrize("partitions", [1, 7, 300])
def test_every_partition_has_a_key_that_maps_to_it(partitions):
    keys = kafka_lab.keys_for(partitions)
    assert [(kafka_lab.murmur2(key) & 0x7FFFFFFF) % partitions for key in keys] == list(range(partitions))


def test_the_shares_of_a_round_robin_add_up():
    assert kafka_lab.shares(10, 4) == [3, 3, 2, 2]
    assert kafka_lab.shares(2, 4) == [1, 1, 0, 0]


def test_the_broker_is_the_image_the_other_kafka_benchmarks_use():
    with open(os.path.join(REPO, "benchmarks", "archive_compare", "compose.yml"), encoding="utf-8") as handle:
        assert kafka_lab.IMAGE in handle.read()


def test_the_configs_are_yaml_with_one_source_each(tmp_path):
    yaml = pytest.importorskip("yaml")
    for variant in schema.SOURCES:
        text = rows.engine_config("/w", rows.source_yaml(variant, "/w/src", "topic-1"), {"max_records": 5})
        got = yaml.safe_load(text)
        assert list(got["sources"]) == [rows.SOURCE_TYPES[variant]]
        assert got["sources"][rows.SOURCE_TYPES[variant]].get("whole_file", False) is (variant == "whole-file")
        assert got["batching"] == {"max_records": 5} and got["compression"] == {"type": "gzip", "level": 6}


# ------------------------------------------------------------------ CPUs and memory samples


def test_the_engine_gets_the_last_cpu_and_nobody_its_other_thread():
    pairs = {cpu: {cpu % 4, cpu % 4 + 4} for cpu in range(8)}
    assert rows.choose_cpu(set(range(8)), pairs.get) == (7, {0, 1, 2, 4, 5, 6})
    assert rows.choose_cpu({0, 1}, lambda cpu: {cpu}) == (1, {0})
    with pytest.raises(harness.Refused, match="another core"):
        rows.choose_cpu({3, 7}, pairs.get)
    assert rows.cpu_list("0-2,5\n") == {0, 1, 2, 5}


def test_steady_memory_is_the_median_and_its_drift_the_growth_over_the_window():
    flat = rows.steady([(t, 100) for t in range(9)])
    assert (flat["steady_rss_bytes"], flat["drift_percent"]) == (100, 0)
    grows = rows.steady([(t, 100 + 10 * t) for t in range(9)])
    assert grows["drift_percent"] == pytest.approx(100 * 60 / 110) and grows["steady_rss_max_bytes"] == 180
    with pytest.raises(rows.PointFailed, match="only 5 memory samples"):
        rows.steady([(t, 1) for t in range(5)])


# ------------------------------------------------------------------ a point that is ok


@pytest.mark.parametrize("variant", schema.SOURCES)
def test_per_core_archives_every_record_of_every_source(tmp_path, lab, variant):
    row = one(tmp_path, a_point("per-core", variant))
    assert row["outcome"] == "ok", row["detail"]
    got = row["values"][0]
    assert got["records"] == got["archived_records"] == (3 if variant == "whole-file" else 48)
    assert got["source_bytes"] == 3 * 4096 and got["stored_bytes"] > 0


def test_partitions_stay_level_with_the_producer(tmp_path, lab):
    row = one(tmp_path, a_point("partitions", "kafka", scale=5))
    assert row["outcome"] == "ok", row["detail"]
    got = row["values"][0]
    assert got["records"] == got["archived_records"] > 1000
    assert got["steady_rss_bytes"] == 50_000_000 and got["drift_percent"] == 0
    assert got["offered_rate"] >= 0.95 * 200


@pytest.mark.parametrize("source", ["file", "syslog-spool"])
def test_growth_is_sized_after_every_round(tmp_path, lab, source):
    code, loaded = run_points(
        tmp_path, a_point("growth", f"{source}, pruned"), a_point("growth", f"{source}, kept")
    )
    pruned, kept = loaded["points"]
    assert code == 0, (pruned["detail"], kept["detail"])
    assert [pruned["values"][step]["archived_batches"] for step in (1, 2)] == [9, 18]
    assert [pruned["values"][step]["ledger_rows"] for step in (1, 2)] == [3, 3]
    assert [pruned["values"][step]["deleted"] for step in (1, 2)] == [6, 9]
    assert pruned["values"][2]["digest_bytes"] == 15
    assert [kept["values"][step]["ledger_rows"] for step in (1, 2)] == [9, 18]
    assert kept["values"][2]["deleted"] == 0


def test_the_ledger_is_filled_with_rows_of_their_own(tmp_path, lab):
    kept = {}
    fill = rows.fill_ledger

    def keep(db, count):
        fill(db, count)
        with pytest.raises(sqlite3.IntegrityError, match="inserted as batching"):
            rows.query(db, "INSERT INTO batches SELECT * FROM batches")
        kept["rows"] = rows.query(db, "SELECT batch_id, source_name, progress_end_json, object_uri FROM batches")

    lab.setattr(rows, "fill_ledger", keep)
    row = one(tmp_path, a_point("ledger", "copied rows", scale=500))
    assert row["outcome"] == "ok", row["detail"]
    assert {f"{name}_peak_rss_bytes" for name in ("status", "list_batches", "audit_coverage")} < set(row["values"][0])
    assert "user_cpu_seconds" not in row["values"][0], "the one archive is no figure of this point"
    assert len(kept["rows"]) == 500
    for column in range(4):
        assert len({text[column] for text in kept["rows"]}) == 500
    ends = [json.loads(text[2]) for text in kept["rows"]]
    assert len({end["inode"] for end in ends}) == 500
    assert all(end["path"] == text[1] for end, text in zip(ends, kept["rows"]))


CLUSTER_VALUES = {
    "idle_seconds": 10.0,
    "idle_meta_sent_bytes": 3000,
    "idle_data_sent_bytes": 6000,
    "idle_meta_written_bytes": 4096,
    "idle_data_written_bytes": 0,
    "load_seconds": 12.0,
    "load_meta_sent_bytes": 4000,
    "load_data_sent_bytes": 700_000,
    "load_meta_written_bytes": 8192,
    "load_data_written_bytes": 1_100_000,
    "value_bytes": 640 * 512,
    "least_replica_bytes": 640 * 530,
    "data_disk_bytes": 3 * 640 * 540,
    "meta_disk_bytes": 40_000,
    "verified_records": 640,
}


class FakeCluster:
    values = CLUSTER_VALUES
    problem = None
    removed = 0

    def __init__(self, *_):
        pass

    def start(self, ranges, seconds):
        if self.problem:
            raise cluster.ClusterError(self.problem)

    def meta_config(self, _):
        return "meta"

    def data_config(self, *_):
        return "data"

    def measure(self, plan, left):
        return self.values

    def remove(self):
        FakeCluster.removed += 1


def test_a_cluster_point_is_measured_and_its_nodes_removed(tmp_path, lab):
    lab.setattr(cluster, "Cluster", FakeCluster)
    before = FakeCluster.removed
    row = one(tmp_path, a_point("cluster", "replicated", scale=1))
    assert row["outcome"] == "ok", row["detail"]
    assert FakeCluster.removed == before + 1


# ------------------------------------------------------------------ planted faults: each is a failed row


def failed(tmp_path, point, why):
    row = one(tmp_path, point)
    assert row["outcome"] == "failed" and re.search(why, row["detail"]), row["detail"]
    return row


@pytest.mark.parametrize("variant", schema.SOURCES)
def test_an_engine_killed_for_memory_is_a_failed_row_that_says_so(tmp_path, lab, variant):
    lab.setenv("ROWS_STUB_MODE", "killed")
    row = failed(tmp_path, a_point("per-core", variant), "killed by signal 9, which the harness did not send")
    assert row["exit_code"] == "-9"
    assert os.path.exists(tmp_path / "results" / "rows-test" / "logs" / "point-0.txt")


@pytest.mark.parametrize("kind, variant", [("per-core", "file"), ("growth", "syslog-spool, pruned")])
def test_an_archive_past_its_limit_is_a_failed_row(tmp_path, lab, kind, variant):
    lab.setenv("ROWS_STUB_MODE", "stall")
    failed(tmp_path, a_point(kind, variant, timeout_seconds=1), r"timed out after .* 0 of 3 sources committed")


def test_a_window_longer_than_the_limit_is_a_failed_row(tmp_path, lab):
    failed(tmp_path, a_point("partitions", "kafka", timeout_seconds=3), "timed out")


@pytest.mark.parametrize("source", ["file", "syslog-spool"])
def test_a_prune_that_deletes_nothing_is_a_failed_row(tmp_path, lab, source):
    row = failed(tmp_path, a_point("growth", f"{source}, pruned", older_than_days=1), "round 1 deleted nothing")
    assert row["values"][1]["archived_batches"] == 9, "what was measured before the failure is kept"
    lab.setenv("ROWS_STUB_MODE", "keeps")
    _, loaded = run_points(tmp_path, a_point("growth", f"{source}, pruned"), run_id="rows-keeps")
    assert "round 1 deleted nothing" in loaded["points"][0]["detail"]


@pytest.mark.parametrize(
    "mode, point, why",
    [
        ("silent-prune", ("growth", "file, pruned"), "did not say how many rows"),
        ("audit-short", ("growth", "file, kept"), "the audit found 2 source units, not 3"),
        ("loses", ("per-core", "file"), "45 records in the ledger, 48 in the source"),
        ("list-short", ("ledger", "copied rows"), "list-batches saw 2 of 3 rows"),
        ("audit-short", ("ledger", "copied rows"), "audit-coverage saw 2 of 3 rows"),
    ],
)
def test_a_command_that_did_part_of_its_job_is_a_failed_row(tmp_path, lab, mode, point, why):
    lab.setenv("ROWS_STUB_MODE", mode)
    failed(tmp_path, a_point(*point), why)


def test_memory_that_still_grows_is_a_failed_row(tmp_path, lab):
    began = time.monotonic()
    lab.setattr(rows, "resident_bytes", lambda pid: int(10**7 * (1 + time.monotonic() - began)))
    failed(tmp_path, a_point("partitions", "kafka"), "memory still grew by .* not a steady state")


def test_an_engine_that_falls_behind_is_a_failed_row(tmp_path, lab):
    lab.setattr(schema, "LAG_SLACK_SECONDS", -10)
    failed(tmp_path, a_point("partitions", "kafka"), "the engine was behind")


def test_a_producer_below_its_rate_is_a_failed_row(tmp_path, lab):
    lab.setattr(kafka_lab.Feeder, "achieved", lambda self: 100.0)
    failed(tmp_path, a_point("partitions", "kafka"), "offered 100 records/s, not 200")


@pytest.mark.parametrize("kind", ["per-core", "partitions"])
def test_a_topic_that_does_not_hold_what_was_written_is_a_failed_row(tmp_path, lab, kind):
    lab.setattr(FileBroker, "ends_extra", 1)
    failed(tmp_path, a_point(kind, "kafka"), "1 of 3 partitions do not hold what was written")


def test_a_producer_that_hangs_ends_with_its_limit(tmp_path, lab):
    lab.setattr(kafka_lab, "FILL_SECONDS", 1)
    hangs = [sys.executable, "-c", "import time; time.sleep(60)"]
    lab.setattr(FileBroker, "producer", lambda *_: subprocess.Popen(hangs, stdin=subprocess.PIPE))
    began = time.monotonic()
    failed(tmp_path, a_point("per-core", "kafka"), "producer (exited -9|stopped before)")
    assert time.monotonic() - began < 30


def test_an_engine_on_another_cpu_is_a_failed_row(tmp_path, lab):
    lab.setattr(rows, "process_status", lambda pid: {"Cpus_allowed_list": "\t0-7"})
    failed(tmp_path, a_point("per-core", "file"), "was not held to CPU 7: it was allowed")


def test_a_cluster_that_does_not_start_is_a_failed_row_and_the_run_goes_on(tmp_path, lab):
    lab.setattr(cluster, "Cluster", FakeCluster)
    lab.setattr(FakeCluster, "problem", "vtop-1 exited 137, killed for memory at its limit of 6m: ")
    code, loaded = run_points(tmp_path, a_point("cluster", "replicated"), a_point("per-core", "file"))
    assert code == 1
    assert [p["outcome"] for p in loaded["points"]] == ["failed", "ok"]
    assert "killed for memory at its limit of 6m" in loaded["points"][0]["detail"]


@pytest.mark.parametrize(
    "change, why",
    [
        ({"verified_records": 639}, "639 of 640 records read back"),
        ({"least_replica_bytes": 5}, "a replica holds 5 bytes"),
        ({"value_bytes": 1}, "not the ranges times the records"),
        ({"idle_data_sent_bytes": 0}, "idle_data_sent_bytes is not above 0"),
    ],
)
def test_a_cluster_whose_figures_do_not_add_up_is_a_failed_row(tmp_path, lab, change, why):
    lab.setattr(cluster, "Cluster", FakeCluster)
    lab.setattr(FakeCluster, "values", {**CLUSTER_VALUES, **change})
    failed(tmp_path, a_point("cluster", "replicated", scale=1), why)


# ------------------------------------------------------------------ the cluster's own checks


def nodes(tmp_path):
    return cluster.Cluster("vtopctl", "vtop-node", str(tmp_path), "t", REPO, "512m")


def test_the_nodes_configs_are_yaml_and_a_range_has_three_candidates(tmp_path):
    yaml = pytest.importorskip("yaml")
    made = nodes(tmp_path)
    voter = yaml.safe_load(made.meta_config(2))
    assert voter["node_id"] == 2 and [p["id"] for p in voter["peers"]] == [1, 2, 3]
    data = [yaml.safe_load(made.data_config(2, replica)) for replica in (1, 2, 3)]
    assert len({d["node_uuid"] for d in data}) == len({d["data_dir"] for d in data}) == 3
    assert {d["role"] for d in data} == {"candidate"} and len({json.dumps(d["range"]) for d in data}) == 1
    assert {p["node_uuid"] for p in data[0]["peers"]} == {d["node_uuid"] for d in data}
    assert data[0]["range"] != yaml.safe_load(made.data_config(1, 1))["range"]


def test_only_the_bytes_that_left_the_container_count():
    text = (
        "Inter-|   Receive                                                |  Transmit\n"
        " face |bytes    packets errs drop fifo frame compressed multicast|bytes    packets errs drop fifo colls\n"
        "    lo: 999 1 0 0 0 0 0 0 999 1 0 0 0 0 0 0\n"
        "  eth0: 100 1 0 0 0 0 0 0 250 1 0 0 0 0 0 0\n"
    )
    assert cluster.interface_sent(text) == 250
    with pytest.raises(cluster.ClusterError, match="no interface"):
        cluster.interface_sent(text.replace("eth0", "lo"))


def test_a_lease_that_changed_hands_fails_the_point(tmp_path):
    made = nodes(tmp_path)
    made.leases = {1: ("node-a", 3)}
    made.lease = lambda scope: ("node-a", 3)
    made.check_leases()
    made.lease = lambda scope: ("node-b", 4)
    with pytest.raises(cluster.ClusterError, match=r"changed hands during the point \(epoch 3 to 4\)"):
        made.check_leases()
    made.lease = lambda scope: None
    with pytest.raises(cluster.ClusterError, match="epoch 3 to none"):
        made.check_leases()


def test_a_replica_that_holds_too_little_or_is_missing_is_found(tmp_path):
    made = nodes(tmp_path)
    made.data = ["a", "b"]
    for name, size in (("data-1-1", 1000), ("data-1-2", 900)):
        (tmp_path / name).mkdir()
        (tmp_path / name / "segment").write_bytes(b"x" * size)
    assert made.replicas_hold(900) == 900
    with pytest.raises(cluster.ClusterError, match="the least of 2 replicas holds 900"):
        made.replicas_hold(901)
    made.data.append("c")
    with pytest.raises(cluster.ClusterError, match="the least of 2 replicas"):
        made.replicas_hold(1)


def test_a_node_killed_for_memory_is_named(tmp_path, monkeypatch):
    def docker(*args, **_):
        state = {"Running": False, "ExitCode": 137, "OOMKilled": True}
        text = json.dumps(state) if args[0] == "inspect" else "last words"
        return subprocess.CompletedProcess(args, 0, text, "")

    monkeypatch.setattr(kafka_lab, "docker", docker)
    made = nodes(tmp_path)
    with pytest.raises(cluster.ClusterError, match="exited 137, killed for memory at its limit of 512m: last words"):
        made.check_running()


# ------------------------------------------------------------------ refusals and the loader


def test_a_plan_that_needs_linux_is_refused_elsewhere(monkeypatch):
    monkeypatch.setattr(sys, "platform", "darwin")
    for kind, variant in (("per-core", "file"), ("partitions", "kafka"), ("cluster", "replicated")):
        with pytest.raises(harness.Refused, match="need Linux"):
            rows.requirements({"points": [a_point(kind, variant)]}, "vtop-node")
    rows.requirements({"points": [a_point("growth", "file, kept"), a_point("ledger", "copied rows")]}, "")


def test_a_cluster_without_a_node_binary_is_refused(monkeypatch, tmp_path):
    monkeypatch.setattr(sys, "platform", "linux")
    monkeypatch.setattr(kafka_lab, "docker", lambda *a, **k: None)
    with pytest.raises(harness.Refused, match="not an executable vtop-node"):
        rows.requirements({"points": [a_point("cluster", "replicated")]}, str(tmp_path / "vtop-node"))


def test_main_refuses_what_it_cannot_run(tmp_path, capsys):
    assert rows.main(["--profile", "none"]) == 2 and "no profile 'none'" in capsys.readouterr().err
    assert rows.main([]) == 2
    assert rows.main(["--profile", "smoke", "--dry-run"]) == 0 and "longest:" in capsys.readouterr().out


def edit(run_dir, name, change):
    path = os.path.join(run_dir, name)
    with open(path, encoding="utf-8", newline="") as handle:
        text = handle.read()
    changed = change(text)
    assert changed != text
    with open(path, "w", encoding="utf-8", newline="") as handle:
        handle.write(changed)


@pytest.mark.parametrize(
    "name, change, why",
    [
        (schema.POINTS, lambda t: t.rsplit("\n", 2)[0] + "\n", "planned were 0 to 1"),
        (schema.POINTS, lambda t: t.replace("0,per-core,file", "0,per-core,kafka"), "but the plan says"),
        (schema.POINTS, lambda t: t.replace(",ok,0,every check passed", ",failed,,"), "failed without a reason"),
        (schema.VALUES, lambda t: re.sub(r"0,0,archived_records,.*\n", "", t), "no archived_records"),
        (schema.VALUES, lambda t: re.sub(r"0,0,archived_records,48", "0,0,archived_records,47", t), "47 records in"),
        (schema.VALUES, lambda t: re.sub(r"1,2,deleted,9", "1,2,deleted,0", t), "round 2 deleted nothing"),
        (schema.VALUES, lambda t: re.sub(r"1,2,\w+,.*\n", "", t), "of round 2"),
        (schema.VALUES, lambda t: re.sub(r"(0,0,records),48", r"\1,nan", t), "is not a figure"),
        (schema.VALUES, lambda t: t + "0,0,records,48\n", "appears twice"),
        (schema.ENVIRONMENT, lambda t: t.replace('"complete": true', '"complete": false'), "stopped before every"),
    ],
)
def test_the_loader_refuses_a_run_whose_files_contradict_it(tmp_path, lab, capsys, name, change, why):
    _, loaded = run_points(tmp_path, a_point("per-core", "file"), a_point("growth", "file, pruned"))
    assert rows.check(loaded["dir"], "ok") == 0
    assert rows.check(loaded["dir"], "failed") == 2
    edit(loaded["dir"], name, change)
    with pytest.raises(schema.RowsRefused, match=re.escape(why)):
        schema.load_rows(loaded["dir"])
    assert rows.check(loaded["dir"]) == 2


def judged(point, step=0, **changed):
    """What the loader's rules say of an ok point's figures after a change."""
    assert schema.contradictions(point, figures_for(point)) == []
    values = figures_for(point)
    values[step].update(changed)
    return "; ".join(schema.contradictions(point, values))


CORE_POINT = a_point("per-core", "file", bytes_per_source=2**28, batch_records=100_000)
CLUSTER_POINT = a_point("cluster", "replicated")


@pytest.mark.parametrize(
    "point, changed, why",
    [
        (CORE_POINT, {"user_cpu_seconds": 305}, "more than one CPU"),
        (CORE_POINT, {"user_cpu_seconds": 0, "sys_cpu_seconds": 0}, "no CPU time"),
        (CORE_POINT, {"peak_rss_bytes": 0}, "peak_rss_bytes is not above 0"),
        (CORE_POINT, {"stored_bytes": 0}, "stored_bytes is not above 0"),
        (CORE_POINT, {"batches": 32}, "32 batches, fewer than the 33"),
        (CORE_POINT, {"archived_records": 3 * 2**20 + 1}, "3145729 records in the ledger, 3145728 in the source"),
        (CORE_POINT, {"records": 30 * 2**20, "archived_records": 30 * 2**20}, "but the plan has 3145728"),
        (a_point("per-core", "whole-file"), {"batches": 2}, "2 batches, fewer than the 3"),
        (a_point("partitions", "kafka"), {"lag_seconds": 61.5}, "the engine was behind"),
        (a_point("partitions", "kafka"), {"lag_seconds": 100_000}, "the engine was behind"),
        (a_point("partitions", "kafka"), {"offered_rate": 189}, "offered 189 records/s, not 200"),
        (a_point("partitions", "kafka"), {"steady_rss_bytes": 0}, "steady_rss_bytes is not above 0"),
        (a_point("partitions", "kafka"), {"samples": 5}, "only 5 memory samples"),
        (a_point("partitions", "kafka", window_seconds=360), {"samples": 179}, "only 179 memory samples"),
        (a_point("partitions", "kafka"), {"records": 9, "archived_records": 9}, "9 records, fewer than"),
        (a_point("ledger", "copied rows"), {"audit_coverage_rows": 2}, "audit-coverage saw 2 of 3 rows"),
        (a_point("ledger", "copied rows"), {"db_bytes": 0}, "does not hold 3 rows"),
        (a_point("ledger", "copied rows"), {"status_peak_rss_bytes": 0}, "status_peak_rss_bytes is not above 0"),
        (CLUSTER_POINT, {"load_data_written_bytes": 0}, "load_data_written_bytes is 0, less than 3 copies"),
        (CLUSTER_POINT, {"data_disk_bytes": 640 * 512 * 9 - 1}, "less than 3 copies"),
        (CLUSTER_POINT, {"load_data_sent_bytes": 640 * 512 * 6 - 1}, "less than 2 copies"),
        (CLUSTER_POINT, {"idle_seconds": 9.9}, "idle_seconds is 9.9, less than the planned 10.0"),
        (CLUSTER_POINT, {"load_seconds": 9}, "load_seconds is 9.0, less than the planned 9.5"),
        (CLUSTER_POINT, {"idle_meta_sent_bytes": 0}, "idle_meta_sent_bytes is not above 0"),
    ],
)
def test_an_ok_that_its_figures_contradict_is_refused(point, changed, why):
    assert why in judged(point, **changed)


@pytest.mark.parametrize(
    "variant, changed, why",
    [
        ("file, pruned", {"archived_batches": 1}, "1 batches after round 2, planned were 18"),
        ("file, pruned", {"deleted": 0}, "the prune of round 2 deleted nothing"),
        ("file, pruned", {"digest_bytes": 0}, "left no digest"),
        ("file, kept", {"deleted": 4, "ledger_rows": 14}, "round 2 deleted rows without a prune"),
        ("file, kept", {"ledger_rows": 17}, "not the batches less the deleted rows"),
        ("file, kept", {"db_bytes": 0}, "db_bytes of round 2 is not above 0"),
    ],
)
def test_a_growth_round_that_its_figures_contradict_is_refused(variant, changed, why):
    assert why in judged(a_point("growth", variant), step=2, **changed)


def test_an_engine_may_lag_by_its_batch_age_and_a_minute():
    assert judged(a_point("partitions", "kafka"), lag_seconds=61) == ""
    assert schema.LAG_SLACK_SECONDS == 60


@pytest.mark.parametrize(
    "name, change, why",
    [
        (schema.POINTS, lambda t: t.replace(",ok,0,", ",ok,-9,"), "its exit code is '-9'"),
        (schema.ENVIRONMENT, lambda t: t.replace('_cpu": 7', '_cpu": null'), "names no CPU of the engine"),
        (schema.ENVIRONMENT, lambda t: t.replace('_cpu": 7', '_cpu": 3'), "seen on CPU 7.0, not on CPU 3"),
        (schema.VALUES, lambda t: t.replace("ran_on_cpu,7", "ran_on_cpu,6"), "seen on CPU 6.0, not on CPU 7"),
    ],
)
def test_the_loader_refuses_a_core_point_that_ran_elsewhere_or_did_not_exit_0(tmp_path, lab, name, change, why):
    _, loaded = run_points(tmp_path, a_point("per-core", "file"))
    edit(loaded["dir"], name, change)
    with pytest.raises(schema.RowsRefused, match=re.escape(why)):
        schema.load_rows(loaded["dir"])


def test_a_failed_point_edited_to_ok_is_refused(tmp_path, lab):
    lab.setattr(kafka_lab.Feeder, "achieved", lambda self: 100.0)
    _, loaded = run_points(tmp_path, a_point("partitions", "kafka"))
    lab.setenv("ROWS_STUB_MODE", "audit-short")
    _, short = run_points(tmp_path, a_point("ledger", "copied rows", scale=50), run_id="rows-short")
    for run, why in ((loaded, "offered 100 records/s"), (short, "saw 49 of 50 rows")):
        edit(run["dir"], schema.POINTS, lambda text: re.sub(r",failed,\w*,", ",ok,0,", text))
        with pytest.raises(schema.RowsRefused, match=why):
            schema.load_rows(run["dir"])


def test_a_run_under_another_name_is_refused(tmp_path, lab):
    _, loaded = run_points(tmp_path, a_point("per-core", "file"))
    other = str(tmp_path / "results" / "rows-other")
    os.rename(loaded["dir"], other)
    with pytest.raises(schema.RowsRefused, match="'rows-test' is not the directory's name"):
        schema.load_rows(other)


# ------------------------------------------------------------------ planted profiles fail for the planted reason


def test_every_planted_point_names_the_reason_it_has_to_fail_with():
    with open(schema.PROFILES, encoding="utf-8") as handle:
        names = json.load(handle)["profiles"]
    for name in names:
        reasons = schema.load_profile(name)["fails_with"]
        assert all(reasons) if name.startswith("planted") else not any(reasons), name
        for reason in reasons:
            re.compile(reason)


def test_a_planted_point_that_fails_for_another_reason_does_not_pass(tmp_path, lab, capsys):
    lab.setenv("ROWS_STUB_MODE", "stall")
    point = a_point("per-core", "file", timeout_seconds=1)
    _, loaded = run_points(tmp_path, point, page=False)
    PLANS["custom"] = {"profile": "custom", "for_the_page": False, "points": [point]}
    for reason, code in (("^timed out after .* 0 of 3 sources", 0), ("killed by signal 9", 2)):
        PLANS["custom"]["fails_with"] = [reason]
        assert rows.check(loaded["dir"], "failed") == code
    assert "has to fail with 'killed by signal 9'" in capsys.readouterr().err
    PLANS["custom"]["points"] = [a_point("per-core", "file")]
    assert rows.check(loaded["dir"], "failed") == 2, "the reasons are those of other points"


# ------------------------------------------------------------------ what is recorded


def test_the_batch_size_of_the_plan_is_the_engines(tmp_path, lab):
    row = one(tmp_path, a_point("per-core", "file", batch_records=5))
    assert row["values"][0]["batches"] == 12, "16 records a source in batches of up to 5"


def test_the_size_of_a_ledger_has_its_wal_beside_it(tmp_path, lab):
    lab.setattr(rows.be.SqliteLedger, "sizes", lambda self: (1000, 7))
    row = one(tmp_path, a_point("growth", "file, kept"))
    assert (row["values"][1]["db_bytes"], row["values"][1]["wal_bytes"]) == (1000, 7)


def test_the_sources_are_on_disk_before_anything_is_measured(tmp_path, monkeypatch):
    synced = []
    monkeypatch.setattr(rows.os, "fsync", lambda fd: synced.append(os.fstat(fd).st_size))
    rows.append(str(tmp_path), 3, 0, 4, 256)
    assert synced == [1024] * 3


def test_memory_is_read_only_inside_the_window(tmp_path, monkeypatch):
    now = [0.0]
    monkeypatch.setattr(rows.time, "monotonic", lambda: now[0])
    monkeypatch.setattr(rows, "resident_bytes", lambda pid: 1)

    class Shared:
        plan = a_point("partitions", "kafka", warm_seconds=10, window_seconds=20)
        started = 0.0

    window = rows.Window(Shared, None, "t", Shared)
    for second in range(40):
        now[0] = float(second)
        window.watch(1)
    assert [at for at, _ in window.samples] == [float(second) for second in range(10, 31)]


def test_a_cluster_of_two_builds_is_refused(tmp_path, lab):
    node = shim(tmp_path / "bin" / "vtop-node", "echo vtop-node 9.9.9\n")
    the_plan = {"profile": "custom", "for_the_page": False, "points": [a_point("cluster", "replicated")]}
    with pytest.raises(harness.Refused, match="vtop-node 9.9.9 beside vtopctl 0.0.0-stub"):
        rows.run(the_plan, str(tmp_path / "bin" / "vtopctl"), node, str(tmp_path / "results"), "r", str(tmp_path))
    assert not (tmp_path / "results").exists()


def test_a_run_has_to_say_whose_host_it_is_on(tmp_path, lab, capsys):
    assert rows.main(["--profile", "ci", "--vtopctl", str(tmp_path / "bin" / "vtopctl")]) == 2
    assert "--shared-host TEXT or --dedicated-host" in capsys.readouterr().err


def test_a_node_whose_writes_are_not_counted_fails_the_point(tmp_path, monkeypatch):
    made = nodes(tmp_path)
    made.data = ["r1"]
    monkeypatch.setattr(cluster.time, "sleep", lambda _: None)
    monkeypatch.setattr(made, "check_leases", lambda: None)
    monkeypatch.setattr(made, "counters", lambda name: (10, 0 if name == "r1" else 5))
    monkeypatch.setattr(made, "client", lambda *_: [])
    monkeypatch.setattr(made, "_run_client", lambda *_: "acked_total=640 done")
    monkeypatch.setattr(made, "replicas_hold", lambda wanted: wanted)
    with pytest.raises(cluster.ClusterError, match="io.stat counts no byte written by r1"):
        made.measure(a_point("cluster", "replicated", scale=1), lambda: 60)


def test_a_run_is_never_overwritten(tmp_path, lab):
    run_points(tmp_path, a_point("per-core", "file"))
    with pytest.raises(harness.Refused, match="never overwritten"):
        run_points(tmp_path, a_point("per-core", "file"))


def test_a_run_that_was_stopped_is_refused_by_the_loader(tmp_path, lab):
    def stop(*_):
        raise KeyboardInterrupt

    lab.setattr(rows, "measure_point", stop)
    with pytest.raises(KeyboardInterrupt):
        run_points(tmp_path, a_point("per-core", "file"))
    with pytest.raises(schema.RowsRefused, match="stopped before every planned point"):
        schema.load_rows(str(tmp_path / "results" / "rows-test"))


# ------------------------------------------------------------------ the page


def git(repo, *args):
    who = ("-c", "user.name=t", "-c", "user.email=t@localhost")
    subprocess.run(["git", *who, *args], cwd=repo, check=True, capture_output=True)


GIB = 1024**3
PLANS = {}


@pytest.fixture(autouse=True)
def known_profiles(monkeypatch):
    """A run that `write_rows` made up has the profile that it registered; every other name is looked up."""
    PLANS.clear()
    real = schema.load_profile
    monkeypatch.setattr(schema, "load_profile", lambda name, path=None: PLANS.get(name) or real(name, path))


def figures_for(point):
    """Figures of an ok point that follow from its plan: {step: {name: value}}."""
    kind, scale = point["kind"], point["scale"]
    engine = {"wall_seconds": 100, "user_cpu_seconds": 90, "sys_cpu_seconds": 8, "peak_rss_bytes": 80 * 2**20}
    if kind == "per-core":
        whole, each = point["variant"] == "whole-file", point["bytes_per_source"] // point["record_bytes"]
        records = scale if whole else scale * each
        batches = scale if whole else scale * -(-each // point["batch_records"])
        size = scale * point["bytes_per_source"]
        more = {"records": records, "archived_records": records, "source_bytes": size, "stored_bytes": size // 4}
        return {0: {**engine, "wall_seconds": 100 + point["rep"], **more, "batches": batches, "ran_on_cpu": 3}}
    if kind == "partitions":
        steady = 40 * 2**20 + scale * 2**16
        seconds = point["warm_seconds"] + point["window_seconds"]
        records = point["rate"] * seconds
        more = {"records": records, "archived_records": records, "offered_rate": point["rate"]}
        more.update(steady_rss_bytes=steady, steady_rss_max_bytes=steady, drift_percent=1, batches=scale)
        return {0: {**engine, **more, "lag_seconds": 1, "samples": point["window_seconds"]}}
    if kind == "growth":
        pruned = point["variant"].endswith("pruned")
        each = scale * point["batches_per_round"]
        out = {0: {"audited_units": scale}}
        for step in range(1, point["rounds"] + 1):
            held = scale if pruned else each * step
            gone = (each - (scale if step == 1 else 0)) if pruned else 0
            out[step] = {"archived_batches": each * step, "ledger_rows": held, "db_bytes": (held + step) * 1024}
            out[step].update(wal_bytes=0, deleted=gone, digest_bytes=step * 100 if pruned else 0)
        return out
    if kind == "ledger":
        whole = {name: scale if name.endswith("_rows") else 5 * scale for name in schema.REQUIRED["ledger"]}
        return {0: {**whole, "db_bytes": 1500 * scale}}
    value = point["records"] * point["record_bytes"]
    return {
        0: {
            **{name: total * scale for name, total in CLUSTER_VALUES.items()},
            "idle_seconds": 10,
            "load_seconds": 20,
            "least_replica_bytes": value,
        }
    }


def write_rows(repo, points, run_id="rows-a", page=True, released=True, shared="", fail=(), node="9.9.9", figures=None):
    run_dir = os.path.join(repo, report.ROWS, run_id)
    os.makedirs(run_dir)
    host = {"cpus": 4, "memory_bytes": 16 * GIB, "open_files_limit": 1048576, "work_filesystem": "ext4"}
    host["host_metadata"] = {"instance_type": "unknown", "cpu_model": "Test CPU", "kernel": "Linux 6.1"}
    if shared is not None:
        host["shared"] = shared
    PLANS[run_id] = {"profile": run_id, "for_the_page": page, "points": points, "fails_with": [""] * len(points)}
    env = dict.fromkeys(schema.ENVIRONMENT_KEYS, "x")
    env.update(schema_version=1, kind=schema.KIND, run_id=run_id, for_the_page=page, points=points, complete=True)
    env.update(host=host, configs={}, conditions={"engine_cpu": 3, "engine_cpu_siblings": [1, 3]}, profile=run_id)
    env["vtopctl"] = {"version": "vtopctl 9.9.9", "released": released, "source": "an archive"}
    env["vtopctl"]["vtop_node"] = {"version": f"vtop-node {node}"}
    harness.write_json(os.path.join(run_dir, schema.ENVIRONMENT), env)
    for name, columns in ((schema.POINTS, schema.POINT_COLUMNS), (schema.VALUES, schema.VALUE_COLUMNS)):
        rows.append_rows(os.path.join(run_dir, name), columns, [dict(zip(columns, columns))])
    for index, point in enumerate(points):
        bad = index in fail
        row = {"point": index, **{key: point[key] for key in ("kind", "variant", "scale", "rep")}}
        row.update(outcome="failed" if bad else "ok", exit_code=-9 if bad else 0, detail="planted" if bad else "ok")
        rows.append_rows(os.path.join(run_dir, schema.POINTS), schema.POINT_COLUMNS, [row])
        found = figures_for(point)
        for name, value in (figures or {}).get(index, {}).items():
            found[0][name] = value
        listed = [] if bad else [
            {"point": index, "step": step, "name": name, "value": value}
            for step, named in found.items()
            for name, value in named.items()
        ]  # fmt: skip
        rows.append_rows(os.path.join(run_dir, schema.VALUES), schema.VALUE_COLUMNS, listed)
    return run_dir


@pytest.fixture
def repo(tmp_path):
    root = tmp_path / "repo"
    (root / "docs" / "operate").mkdir(parents=True)
    git(root, "init", "-q")
    (root / "README.md").write_text("scratch\n")
    git(root, "add", "README.md")
    git(root, "commit", "-q", "-m", "init")
    return str(root)


def drawn(repo):
    git(repo, "add", "-A")
    git(repo, "commit", "-q", "-m", "run")
    report.write_page(repo)
    with open(os.path.join(repo, report.PAGE), encoding="utf-8") as handle:
        text = handle.read()
    measured, _, rest = text.partition("## Not measured yet")
    return measured, rest


CORE = {"bytes_per_source": 2**28, "batch_records": 100_000}
ALL = [
    *(a_point("per-core", source, rep=rep, **CORE) for source in schema.SOURCES for rep in (1, 2, 3)),
    a_point("per-core", "kafka", **{**CORE, "batch_records": 10_000}),
    *(a_point("partitions", "kafka", scale=scale) for scale in (1, 1000)),
    *(a_point("growth", variant) for variant in schema.GROWTH_VARIANTS),
    a_point("ledger", "copied rows", scale=1_000_000),
    *(a_point("cluster", "replicated", scale=scale) for scale in (1, 4)),
]


def test_without_a_committed_run_every_quantity_is_not_measured_and_has_no_figure(repo):
    write_rows(repo, ALL)
    report.write_page(repo)  # the run is on disk and not committed
    with open(os.path.join(repo, report.PAGE), encoding="utf-8") as handle:
        text = handle.read()
    assert "Nothing is measured yet" in text and "rows-a" not in text
    for _, what, profile in report.QUANTITIES:
        assert f"- **{what}**: no committed run measures this; `rows.py --profile {profile}` does." in text


def test_a_run_of_every_kind_draws_every_row_and_leaves_none_unmeasured(repo):
    write_rows(repo, ALL)
    measured, rest = drawn(repo)
    for _, what, _ in report.QUANTITIES:
        assert what not in rest
    for source in schema.SOURCES:
        what = f"| Records per second per engine core, `{source}` |"
        (line,) = [text for text in measured.splitlines() if text.startswith(what)]
        assert "`max_records` 100,000, not the default 10,000" in line
        assert "in 3 runs" in line and "rows-a/values.csv" in line and "(CPU 1) left idle" in line
    assert "64.0 KiB a partition from 1 to 1,000" in measured
    (line,) = [text for text in measured.splitlines() if "`kafka`, at the default `max_records` |" in text]
    assert "`max_records` 10,000, the default;" in line and "a single run" in line
    assert report.UNMEASURED[0] in rest, "no profile measures it, so no run takes it off the list"
    assert "3 rows after round 2" in measured and "never pruned" in measured
    assert "Cluster disk per range" in measured and "Cluster network per range" in measured
    assert "peak RSS 4.8 MiB at 1,000,000 rows" in measured


def test_a_source_without_a_run_is_named_as_missing(repo):
    core = a_point("per-core", "file", **CORE)
    write_rows(repo, [core, a_point("growth", "file, pruned"), a_point("growth", "file, kept")])
    _, rest = drawn(repo)
    assert "measured in part. `rows.py --profile per-core` also measures: Records per second per engine core, " in rest
    assert "also measures: Ledger growth with pruning, `syslog-spool`." in rest


def test_a_failed_point_is_on_the_page_and_measures_nothing(repo):
    points = [a_point("partitions", "kafka", scale=scale) for scale in (1, 10, 100)]
    write_rows(repo, points, fail=(2,))
    measured, _ = drawn(repo)
    assert "10 partitions read by one engine" in measured and "100 partitions read by one engine" not in measured
    assert "partitions (kafka), 100 partitions, run 1: failed (planted)" in measured
    assert "**`rows-a`, point 2, partitions (kafka), 100 partitions, run 1**: planted." in measured


def test_a_run_in_which_every_point_failed_leaves_its_quantity_unmeasured(repo):
    write_rows(repo, [a_point("per-core", source) for source in schema.SOURCES], fail=range(4))
    measured, rest = drawn(repo)
    assert "| Records per second per engine core" not in measured and "## Failures" in measured
    assert "**Records per second per engine core**: no committed run measures this" in rest


def test_a_smaller_ledger_does_not_stand_for_a_million_rows(repo):
    write_rows(repo, [a_point("ledger", "copied rows", scale=scale) for scale in (100_000, 1_000_000)], fail=(1,))
    measured, rest = drawn(repo)
    assert "`vtopctl status` on a large ledger" in measured
    assert "on a ledger of 1,000,000 rows**: no committed run measures this" in rest


@pytest.mark.parametrize(
    "how, why",
    [
        ({"page": False}, "proves the harness and measures nothing"),
        ({"released": False}, "its vtopctl is an archive"),
        ({"shared": "a hosted runner"}, "records per second from a shared host"),
        ({"shared": None}, "does not say whether its host was shared"),
    ],
)
def test_the_page_refuses_a_run_that_may_not_be_on_it(repo, capsys, how, why):
    run_dir = write_rows(repo, [a_point("per-core", "file")], **how)
    assert report.check_run(run_dir) == 0 and why in capsys.readouterr().out
    with pytest.raises(report.Refused, match=re.escape(why)):
        drawn(repo)


def test_a_shared_host_may_state_memory_sizes_and_counts_but_no_time(repo):
    write_rows(repo, [p for p in ALL if p["kind"] != "per-core"], shared="a hosted runner")
    measured, _ = drawn(repo)
    table = [text for text in measured.splitlines() if "on a large ledger" in text]
    assert all("shared host (a hosted runner): wall and CPU times are not throughput" in text for text in table)
    assert len(table) == 3 and not any(re.search(r"\d s at ", text) for text in table)


@pytest.mark.parametrize("missing", schema.RUN_FILES)
def test_the_page_refuses_a_committed_run_without_one_of_its_files(repo, missing):
    os.remove(os.path.join(write_rows(repo, [a_point("per-core", "file")]), missing))
    with pytest.raises(report.Refused, match=f"committed without {missing}"):
        drawn(repo)


def test_the_page_refuses_a_run_edited_on_disk(repo):
    run_dir = write_rows(repo, [a_point("per-core", "file")])
    drawn(repo)
    edit(run_dir, schema.VALUES, lambda text: text.replace("wall_seconds,101", "wall_seconds,11"))
    with pytest.raises(report.Refused, match="changed from HEAD"):
        report.write_page(repo)


def test_the_page_refuses_a_run_whose_points_are_not_its_profiles(repo):
    write_rows(repo, [a_point("growth", "file, kept")])
    PLANS["rows-a"]["points"] = [a_point("growth", "file, kept", scale=4)]
    with pytest.raises(report.Refused, match="its points are not those of profile rows-a in rows.json"):
        drawn(repo)


def test_the_page_takes_for_the_page_from_the_profile_and_not_from_the_run(repo):
    write_rows(repo, [a_point("growth", "file, kept")])
    PLANS["rows-a"]["for_the_page"] = False
    with pytest.raises(report.Refused, match="its `for_the_page` is not that of profile rows-a"):
        drawn(repo)


def test_the_page_refuses_a_cluster_of_another_build(repo):
    write_rows(repo, [a_point("cluster", "replicated")], node="9.9.8")
    with pytest.raises(report.Refused, match="its vtop-node is vtop-node 9.9.8, not vtopctl 9.9.9"):
        drawn(repo)


def row_text(measured, what):
    (line,) = [text for text in measured.splitlines() if text.startswith(f"| {what} |")]
    return line


def test_a_core_that_was_not_busy_does_not_lead_with_its_wall_clock_rate(repo):
    points = [a_point("per-core", source, **CORE) for source in ("file", "syslog-spool")]
    write_rows(repo, points, figures={0: {"user_cpu_seconds": 82.8, "wall_seconds": 102}, 1: {"user_cpu_seconds": 84}})
    measured, _ = drawn(repo)
    idle = row_text(measured, "Records per second per engine core, `file`").split(" | ")[1]
    assert re.match(r"[\d,]+ records per CPU second\. The CPU was only 89% busy", idle), idle
    busy = row_text(measured, "Records per second per engine core, `syslog-spool`").split(" | ")[1]
    assert re.match(r"[\d,]+ records/s \(a single run\)", busy) and "the CPU 91% busy" in busy


def test_repeated_runs_give_their_median_and_not_the_best(repo):
    points = [a_point("per-core", "file", rep=rep, **CORE) for rep in (1, 2, 3)]
    slow = {"wall_seconds": 200, "user_cpu_seconds": 190}
    figures = {0: {"wall_seconds": 100}, 1: slow, 2: {"wall_seconds": 400, "user_cpu_seconds": 390}}
    write_rows(repo, points, figures=figures)
    records = 3 * 2**20
    line = row_text(drawn(repo)[0], "Records per second per engine core, `file`")
    assert f"{records / 200:,.0f} records/s ({records / 400:,.0f} to {records / 100:,.0f} in 3 runs)" in line


def test_the_growth_row_shows_the_first_the_middle_and_the_last_round(repo):
    points = [a_point("growth", f"file, {how}", rounds=6) for how in ("pruned", "kept")]
    write_rows(repo, points)
    line = row_text(drawn(repo)[0], "Ledger growth with pruning, `file`")
    assert "4.0 KiB in 3 rows after round 1, 6.0 KiB in 3 rows after round 3, 9.0 KiB in 3 rows after round 6" in line
    assert "never pruned: 10.0 KiB in 9 rows, 30.0 KiB in 27 rows, 60.0 KiB in 54 rows" in line
    assert "files that are rotated or never written to again" in line


def test_pruned_and_kept_ledgers_of_different_shapes_are_not_compared(repo):
    write_rows(repo, [a_point("growth", "file, pruned"), a_point("growth", "file, kept", rounds=3)])
    measured, rest = drawn(repo)
    assert "| Ledger growth with pruning" not in measured and "**Ledger growth with pruning" in rest


def test_the_voters_traffic_is_a_pace_and_not_a_share_of_the_bytes_produced(repo):
    write_rows(repo, [a_point("cluster", "replicated", scale=scale) for scale in (1, 2)])
    line = row_text(drawn(repo)[0], "Cluster network per range (bytes sent, the producers' own not counted)")
    # 3,000 bytes a range in 10 idle seconds, 4,000 in 20 under load; the replicas 6,000 a range in 10.
    assert "a range's replicas send 600 B/s with 1 range and 600 B/s with 2 ranges" in line
    assert "together send 300 B/s with 1 range and 600 B/s with 2 ranges idle, 200 B/s with 1 range and " in line
    assert line.count("for each byte of value") == 1, "only the replicas' traffic follows the bytes produced"


def test_the_slope_starts_where_batches_are_sealed_by_age(repo):
    """At 1 partition a batch fills up before its age: what waits in memory differs, and not only the partitions."""
    points = [a_point("partitions", "kafka", scale=scale, batch_records=100) for scale in (1, 10, 1000)]
    write_rows(repo, points, figures={0: {"steady_rss_bytes": 1}})
    line = row_text(drawn(repo)[0], report.PARTITION_MEMORY)
    assert "64.0 KiB a partition from 10 to 1,000, where every batch is sealed by its age" in line
    assert "(7 samples)" in line and "a batch sealed at 100 records or after 1 s" in line


# ------------------------------------------------------------------ where it runs


def read(*parts):
    with open(os.path.join(REPO, *parts), encoding="utf-8") as handle:
        return handle.read()


def test_ci_runs_the_profile_that_needs_no_container_and_checks_it():
    text = read(".github", "workflows", "ci.yml")
    assert "benchmarks/scale/rows.py --profile ci --vtopctl target/debug/vtopctl" in text
    assert re.search(r"benchmarks/scale/rows\.py --check \S+ --every-point ok", text)


def test_the_hosted_workflow_offers_every_profile_by_its_name():
    text = read(".github", "workflows", "scale-hosted.yml")
    offered = set(re.findall(r"^ +- (rows-\S+)$", text, re.MULTILINE))
    with open(schema.PROFILES, encoding="utf-8") as handle:
        wanted = {f"rows-{name}" for name in json.load(handle)["profiles"]}
    # `ci` is what ci.yml runs; `per-core` states a rate, which a shared runner cannot.
    assert offered == wanted - {"rows-ci", "rows-per-core"}
