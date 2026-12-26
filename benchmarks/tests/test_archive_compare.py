"""The archive comparison (#746): the seeded producer, the checker's counts on a fake bucket, the offset sampler, the
cell and quiescence rules, the configuration rules, and the shared tests of #744 section 8 for the `archive` kind.
No Docker: the drivers take their actions as callables or are stubbed."""
from __future__ import annotations

import contextlib
import gzip
import io
import json
import os
import re
from types import SimpleNamespace

import pytest

from archive_compare import (
    assert_age,
    assert_no_loss,
    check_bucket,
    commits,
    evidence,
    faults,
    fixture,
    outage,
    producer,
    recreated,
    run,
)
from archive_compare.kind import CONTROLS, KIND, LOSS_CELLS, TOOLS
from compare_common import checker, kills, lab, lossy_control, registry, runner, schema
from compare_common import plan as plans
from compare_common import tap as tap_module

HERE = os.path.dirname(os.path.abspath(__file__))
ARCHIVE = os.path.join(os.path.dirname(HERE), "archive_compare")
TAG = "abcd1234"
WORKFLOW_PLANS = ("smoke", "hosted-store-kills", "hosted-time-kills-fault", "hosted-live", "hosted-verify-readback",
                  "hosted-store-outage", "hosted-recreated-topic", "hosted-controls",
                  "hosted-live-age", "hosted-disk-buffer")
PLANS = sorted(plans.load_plans(os.path.join(ARCHIVE, "plans.json"))["plans"])


def _read(rel):
    with open(os.path.join(lab.REPO, rel), encoding="utf-8") as handle:
        return handle.read()


# ------------------------------------------------------------ the producer


@pytest.mark.parametrize("key, signed", [
    (b"21", -973932308), (b"foobar", -790332482), (b"a-little-bit-long-string", -985981536),
    (b"a-little-bit-longer-string", -1486304829), (b"abc", 479470107),
    (b"lkjh234lh9fiuh90y23oiuhsafujhadof229phr9h19h89h8", -58897971)])
def test_murmur2_is_kafkas_hash_so_a_records_partition_is_known_before_it_is_sent(key, signed):
    # The vectors are Kafka's own (clients' UtilsTest): the default partitioner hashes the key with this.
    assert producer.murmur2(key) - (2**32 if producer.murmur2(key) >= 2**31 else 0) == signed


def test_a_record_is_a_pure_function_of_seed_tag_sequence_and_size_and_exactly_that_size():
    for size in (100, 1024):
        values = [producer.record(746, TAG, seq, size) for seq in range(300)]
        assert values == [producer.record(746, TAG, seq, size) for seq in range(300)]
        assert values != [producer.record(747, TAG, seq, size) for seq in range(300)]
        assert all(len(value) == size for value in values)
    one = json.loads(producer.record(746, TAG, 7, 1024))
    assert one["id"] == checker.make_id(TAG, 7) == producer.make_id(TAG, 7)
    assert one["s"] == 7 and one["p"] == producer.partition_of(7)
    with pytest.raises(ValueError, match="cannot hold"):
        producer.record(746, TAG, 7, 40)


def test_every_record_carries_exactly_one_id_token_and_its_sequence_is_unique():
    found = [checker.ID_TOKEN.findall(producer.record(746, TAG, seq, 100)) for seq in range(2000)]
    assert all(len(f) == 1 for f in found)
    assert [int(f[0][1]) for f in found] == list(range(2000))


def test_a_line_is_key_separator_value_and_the_value_never_holds_the_separator():
    data = producer.line(746, TAG, 5, 100)
    key, _, value = data.partition(producer.KEY_SEPARATOR.encode())
    assert key == producer.key_of(5).encode() and data.endswith(b"\n")
    assert producer.KEY_SEPARATOR.encode() not in value


def test_partitions_are_even_and_the_layout_gives_each_records_offset():
    counts = producer.counts(0, 3000)
    assert sum(counts) == 3000 and max(counts) - min(counts) < 150
    layout = producer.layout(3000)
    assert [sum(1 for part, _ in layout if part == p) for p in range(3)] == counts
    for part in range(3):
        offsets = [off for p, off in layout if p == part]
        assert offsets == list(range(len(offsets)))  # in order, from 0


def test_backlog_returns_the_source_bytes_it_wrote():
    out = io.BytesIO()
    assert producer.backlog(out, 746, TAG, 0, 50, 100) == 50 * 100
    assert out.getvalue().count(b"\n") == 50


def test_live_writes_open_loop_at_the_rate_and_logs_every_record_with_its_offset():
    clock = {"now": 1000.0}
    log = io.StringIO()
    out = io.BytesIO()

    def sleep(seconds):
        clock["now"] += seconds

    nxt = producer.live(out, log, seed=746, tag=TAG, start=0, rate=500.0, seconds=2.0, size=100,
                        clock=lambda: clock["now"], sleep=sleep)
    rows = [line.split(",") for line in log.getvalue().splitlines()]
    assert nxt == len(rows) == out.getvalue().count(b"\n")
    assert 990 <= nxt <= 1000  # 500 per second for two seconds, a burst per 10 ms
    assert [int(r[0]) for r in rows] == list(range(nxt))
    assert [(int(r[1]), int(r[2])) for r in rows] == producer.layout(nxt)
    assert all(1000.0 <= float(r[3]) <= 1002.0 for r in rows)


def test_a_rerun_live_producer_logs_only_its_own_records(tmp_path, monkeypatch):
    """A resumed cell reruns the producer on a fresh topic in the same logs directory: the log must hold the
    second attempt's records only, or the cell waits for offsets the new topic never held."""
    path = tmp_path / "produced.csv"
    args = ["live", "--tag", TAG, "--size", "100", "--rate", "400", "--seconds", "0.1", "--log", str(path)]
    runs = []
    for _ in range(2):
        out = io.TextIOWrapper(io.BytesIO())
        monkeypatch.setattr("sys.stdout", out)
        assert producer.main(args) == 0
        out.flush()
        runs.append(out.buffer.getvalue().count(b"\n"))
    rows = commits.read_produced(str(path))
    assert runs[1] > 0, "the second attempt produced nothing"
    assert len(rows) == runs[1], f"the log holds {len(rows)} rows, the second attempt produced {runs[1]} (both {runs})"
    assert [row[0] for row in rows] == list(range(runs[1]))


# ------------------------------------------- 2, 3 the checker on a fake bucket


def _bucket(per_object=40, count=200):
    """A fake S3: an in-memory map of key to bytes, holding records 0..count-1 across gzip objects."""
    objects = {}
    for start in range(0, count, per_object):
        stop = min(start + per_object, count)
        body = b"".join(producer.record(746, TAG, seq, 100) + b"\n" for seq in range(start, stop))
        objects[f"vtop/source=bench/format=jsonl/{start:06d}.jsonl.gz"] = gzip.compress(body, mtime=0)
    return objects


def test_checker_counts_a_gap_a_duplicate_and_a_torn_gzip_member_exactly():
    objects = _bucket()
    clean = check_bucket.check(checker.Snapshot(dict(objects), {}, []), 200, TAG)
    assert (clean.gaps, clean.duplicates, clean.torn_objects, clean.orphan_objects, clean.unexpected) == (0,) * 5
    broken = dict(objects)
    # a gap: record 13 is in no object
    key = sorted(broken)[0]
    lines = gzip.decompress(broken[key]).split(b"\n")
    broken[key] = gzip.compress(b"\n".join(line for line in lines if checker.make_id(TAG, 13).encode() not in line),
                                mtime=0)
    # a duplicate: record 90 appears in a second object
    broken["vector/dup.log.gz"] = gzip.compress(producer.record(746, TAG, 90, 100) + b"\n", mtime=0)
    # a torn gzip member: the object is cut mid-stream
    whole = gzip.compress(b"".join(producer.record(746, TAG, seq, 100) + b"\n" for seq in range(0, 40)), mtime=0)
    broken["vtop/torn.jsonl.gz"] = whole[: len(whole) // 2]
    result = check_bucket.check(checker.Snapshot(broken, {}, []), 200, TAG)
    assert (result.gaps, result.duplicates, result.torn_objects) == (1, 1, 1)
    assert result.gap_sample == [13] and result.torn_keys == ["vtop/torn.jsonl.gz"]


def test_checker_treats_vtop_manifest_and_receipt_objects_as_metadata():
    objects = _bucket()
    objects["vtop/source=bench/format=jsonl/b1.manifest.json"] = json.dumps({"batch": "b1", "records": 40}).encode()
    objects["vtop/source=bench/format=jsonl/b1.receipt.json"] = json.dumps({"verified": True}).encode()
    result = check_bucket.check(checker.Snapshot(objects, {}, []), 200, TAG)
    assert result.metadata_objects == 2 and result.data_objects == 5
    assert (result.gaps, result.duplicates, result.torn_objects, result.orphan_objects) == (0, 0, 0, 0)
    assert check_bucket.is_metadata("vtop/x/b1.manifest.json") and not check_bucket.is_metadata("vtop/x/o.jsonl.gz")


def test_connects_temporary_keys_and_incomplete_uploads_are_orphans_listed_by_name():
    objects = _bucket()
    objects[".temp-upload/bench/0/6f1c/connect/bench/0/000000000039.json"] = b"{}"
    objects[".indexes/bench/0/lock"] = b"x"
    result = check_bucket.check(checker.Snapshot(objects, {}, ["vtop/source=bench/big.jsonl.gz"]), 200, TAG)
    assert result.orphan_objects == 3
    assert sorted(result.orphan_keys) == [".indexes/bench/0/lock",
                                          ".temp-upload/bench/0/6f1c/connect/bench/0/000000000039.json",
                                          "incomplete-upload:vtop/source=bench/big.jsonl.gz"]
    assert result.data_objects == 5 and result.gaps == 0  # orphans hold no record, and are not counted as data


def test_a_tool_that_rewrites_the_value_is_read_back_by_content_and_a_changed_record_is_wrong():
    same = producer.record(746, TAG, 3, 100)
    spaced = json.dumps(json.loads(same), separators=(", ", ": ")).encode()  # same JSON, other bytes
    changed = same.replace(b'"p":', b'"q":')
    objects = {"a.gz": gzip.compress(same + b"\n" + spaced.replace(b"-0000000003", b"-0000000003") + b"\n"),
               "b.gz": gzip.compress(producer.record(746, TAG, 4, 100) + b"\n"
                                     + changed.replace(b"-0000000003", b"-0000000005") + b"\n")}
    exact, same_json, wrong = check_bucket.verify_records(checker.Snapshot(objects, {}, []), 746, TAG, 100)
    assert (exact, same_json, wrong) == (2, 1, [5])


def test_the_checker_cli_prints_counts_and_exits_nonzero_on_a_gap(tmp_path, capsys):
    root = tmp_path / "objects"
    root.mkdir()
    (root / "a.gz").write_bytes(gzip.compress(b"".join(producer.record(746, TAG, s, 100) + b"\n" for s in range(9))))
    assert check_bucket.main(["--objects", str(root), "--tag", TAG, "--expected", "9"]) == 0
    assert json.loads(capsys.readouterr().out)["present_unique"] == 9
    assert check_bucket.main(["--objects", str(root), "--tag", TAG, "--expected", "10"]) == 1
    assert json.loads(capsys.readouterr().out)["gaps"] == 1


# --------------------------------------------------------- the offset sampler


def _commit(group, partition, offset, ms, topic="bench", type_=1):
    return json.dumps({"key": {"type": type_, "data": {"group": group, "topic": topic, "partition": partition}},
                       "value": {"version": 4, "data": {"offset": offset, "leaderEpoch": 0, "metadata": "",
                                                        "commitTimestamp": ms}}})


def test_the_formatters_output_has_no_separator_and_a_partly_written_tail_is_left_for_the_next_read():
    text = (_commit("g", 0, 10, 1_000_000) + _commit("g", 1, 7, 1_500_000) + '{"key":{"type":1,"data":{"gro')
    parsed = commits.parse(text)
    assert parsed == [commits.Commit("g", "bench", 0, 10, 1000.0), commits.Commit("g", "bench", 1, 7, 1500.0)]
    assert commits.parse(_commit("g", 0, 10, 1_000_000, type_=2)) == []  # group metadata, not an offset commit
    assert commits.parse('{"key":{"type":1,"data":{"group":"g","topic":"bench","partition":0}},"value":null}') == []


def test_a_record_is_committed_once_the_group_commits_past_its_offset_and_lag_is_what_is_left():
    stream = commits.parse("".join([
        _commit("tool", 0, 10, 100_000), _commit("tool", 0, 30, 130_000), _commit("tool", 1, 5, 110_000),
        _commit("other", 0, 99, 90_000), _commit("tool", 0, 20, 120_000)]))
    line = commits.Timeline(stream, "tool")
    assert line.committed_at(0, 9) == 100.0       # offset 10 is past the record at offset 9
    assert line.committed_at(0, 10) == 120.0      # not past 10 until the commit of 20
    assert line.committed_at(0, 30) is None       # never committed past
    assert line.committed(0) == 30 and line.committed(0, at=125.0) == 20 and line.committed(2) == 0
    assert line.lag([30, 5, 4]) == 4              # partition 2 has 4 records and no commit
    assert line.lag([30, 9, 0], at=115.0) == 20 + 4   # 30-10 on partition 0, 9-5 on 1, 0 on 2
    assert commits.Timeline(stream, "nobody").lag([3, 3, 3]) == 9
    assert line.last_commit_at() == 130.0


def test_time_to_source_committed_skips_the_warmup_and_a_record_never_committed():
    line = commits.Timeline(commits.parse(_commit("g", 0, 3, 105_000)), "g")
    produced = [(0, 0, 0, 100.0), (1, 0, 1, 104.0), (2, 0, 2, 104.5), (3, 0, 3, 104.9), (4, 1, 0, 104.9)]
    assert commits.source_committed_ms(line, produced) == pytest.approx([5000.0, 1000.0, 500.0])
    assert commits.source_committed_ms(line, produced, after=104.0) == pytest.approx([1000.0, 500.0])


def test_the_producers_log_is_read_back(tmp_path):
    path = tmp_path / "produced.csv"
    path.write_text("0,2,0,100.5\n1,0,0,100.6\nnot a row\n")
    assert commits.read_produced(str(path)) == [(0, 2, 0, 100.5), (1, 0, 0, 100.6)]
    assert commits.read_produced(str(tmp_path / "missing.csv")) == []


# ----------------------------------------------------- quiescence, windows


class _Clock:
    def __init__(self):
        self.now = 0.0

    def __call__(self):
        return self.now

    def sleep(self, seconds):
        self.now += seconds


def test_quiescence_needs_zero_lag_an_object_and_a_quiet_period_and_fails_a_tool_that_exited():
    clock = _Clock()
    objects = {"n": 0}
    lag = {"n": 50}

    def listing():
        if clock.now < 20:
            objects["n"] = int(clock.now // 10) + 1
        return [{"size": 10, "key": str(i)} for i in range(objects["n"])]

    def lag_now():
        if clock.now >= 40:
            lag["n"] = 0
        return lag["n"]

    got = run.quiesce(listing, lambda: True, lag_now, quiet=30, timeout=600, clock=clock, sleep=clock.sleep, poll=5)
    assert len(got) == 2 and clock.now == 40  # the last object at 10, so quiet at 40, and the lag is 0 from 40
    clock2 = _Clock()
    with pytest.raises(runner.ToolFailed, match="exited before the run reached quiescence"):
        run.quiesce(lambda: [], lambda: False, lambda: 5, quiet=30, timeout=600, clock=clock2, sleep=clock2.sleep)
    clock3 = _Clock()
    with pytest.raises(runner.ToolFailed, match=r"the group's lag 7 records"):
        run.quiesce(lambda: [{"size": 1}], lambda: True, lambda: 7, quiet=10, timeout=60, clock=clock3,
                    sleep=clock3.sleep)


def test_the_drain_window_ends_at_the_later_of_the_last_object_and_lag_reaching_zero():
    assert run.drain_window(100.0, 130.0, 150.0) == 50.0   # Connect: offsets flush after the objects land
    assert run.drain_window(100.0, 130.0, 120.0) == 30.0   # Vector's disk buffer: committed before delivered
    assert run.drain_window(100.0, 130.0, None) == 30.0
    assert run.drain_window(100.0, 90.0, None) == pytest.approx(1e-3)


def test_the_resource_window_is_the_throughput_window_not_the_quiescence_wait():
    assert run.usage_end(100.0, 40.0, 400.0, 0.5) == 140.0
    assert run.usage_end(100.0, 0.1, 400.0, 0.5) == 101.0
    assert run.usage_end(100.0, 40.0, 120.0, 0.5) == 120.0


def test_the_harness_polling_is_taken_out_of_the_tools_request_counts():
    counts = {"PUT": 40, "GET": 0, "HEAD": 3, "LIST": 61, "POST": 0, "DELETE": 0, "OTHER": 0}
    harness = {"PUT": 0, "GET": 0, "HEAD": 60, "LIST": 60, "POST": 0, "DELETE": 0, "OTHER": 0}
    assert run.without_harness(counts, harness) == {"PUT": 40, "GET": 0, "HEAD": 0, "LIST": 1, "POST": 0,
                                                    "DELETE": 0, "OTHER": 0}


# -------------------------------------------------- 6 the live cell's rate


def _drain_row(env, tmp_path, system, rate, size="1024", rep=1, status="ok", profile=None):
    item = plans.Planned(system, profile or KIND.profiles[system][0], "drain", rep, {"record_size": size}, {},
                         "performance")
    row = runner.base_row(env, item, system_version="x", image_digest="x",
                          config_sha256=env["configs"][system][item.profile]["sha256"])
    row.update({"status": status, "note": "" if status == "ok" else "why", "started_at": "t", "wall_seconds": "1",
                "records_per_sec": rate})
    schema.append_row(os.path.join(str(tmp_path), "archive.csv"), KIND, row)


def test_live_offered_rate_is_a_fraction_of_the_slowest_tools_drain_rate_and_an_unsustained_tool_is_marked(
        tmp_path):
    env = fixture.environment("r")
    for system, rate in (("vtop", "30000"), ("vtop", "34000"), ("vtop", "32000"), ("vector", "90000"),
                         ("connect-lenses", "50000"), ("connect-lenses", "10000")):
        _drain_row(env, tmp_path, system, rate)
    item = plans.Planned("vtop", "strong", "live", 1, {"record_size": 1024}, {}, "performance")
    # the slowest tool's median: connect-lenses (10000, 50000) -> 30000; vtop's median is 32000
    assert run.live_rate(str(tmp_path), item, 0.5) == 15000.0
    assert run.live_rate(str(tmp_path), item._replace(variant={"record_size": 100}), 0.5, fixed=500) == 500.0
    with pytest.raises(runner.CellRefused, match="no drain result for this record size"):
        run.live_rate(str(tmp_path), item._replace(variant={"record_size": 100}), 0.5)
    # a tool that cannot sustain the offer is not sustained, and a tool that lost records did not either
    kept_up = run.LiveProgress(15000.0, 0, 0)
    assert run.live_sustained(15000.0, kept_up, 600.0, 0)
    assert not run.live_sustained(15000.0, run.LiveProgress(9000.0, 0, 3_600_000), 600.0, 0)
    assert not run.live_sustained(15000.0, kept_up, 600.0, 4)


def _live_run(committed_total, *, rate=100.0, seconds=70, warmup=10.0, measure=60.0, partitions=3, until=None):
    """A producer at `rate` a second for `seconds`, and a group committing `committed_total(s)` records in all
    by second `s` (spread over the partitions, one commit a second, up to second `until`)."""
    produced = [(i, i % partitions, i // partitions, 1000.0 + i / rate) for i in range(int(rate * seconds))]
    stream = []
    for second in range(1, (until or seconds) + 1):
        total = int(committed_total(second))
        for part in range(partitions):
            stream.append(commits.Commit("g", "bench", part, len(range(part, total, partitions)), 1000.0 + second))
    timeline = commits.Timeline(stream, "g")
    return run.live_progress(timeline, produced, warmup, measure)


def test_a_tool_archiving_half_the_offer_is_not_sustained_even_if_it_drains_after_the_window():
    # 100 records/s offered; the tool archives 50/s through the window (seconds 10-70) and then catches up
    # completely: the producer's own count says 100/s, the sink's progress says 50/s.
    half = _live_run(lambda s: 50 * s if s <= 70 else 100 * 70, until=200)
    assert half.committed_rate == pytest.approx(50.0, abs=1.0)
    assert half.lag_end - half.lag_start >= 2900  # the backlog grew by 50/s for 60 s
    assert not run.live_sustained(100.0, half, 60.0, 0)


def test_a_tool_that_keeps_up_through_the_window_is_sustained():
    keeping = _live_run(lambda s: 100 * s)
    assert keeping.committed_rate == pytest.approx(100.0, abs=1.0)
    assert keeping.lag_end - keeping.lag_start <= 3
    assert run.live_sustained(100.0, keeping, 60.0, 0)
    # a commit lag that is steady is not a growing backlog: the tool commits 2 s behind the producer
    behind = _live_run(lambda s: 100 * max(s - 2, 0))
    assert run.live_sustained(100.0, behind, 60.0, 0)
    # keeping up, but a record was lost: still not sustained
    assert not run.live_sustained(100.0, keeping, 60.0, 1)


def test_a_tool_that_lags_in_the_window_and_catches_up_after_it_is_not_sustained():
    # 80/s through the warm-up and window, then a burst that clears the backlog just after the window ends
    lagging = _live_run(lambda s: 80 * s if s < 75 else 100 * 70, seconds=75, until=120)
    assert lagging.committed_rate < 95.0
    assert not run.live_sustained(100.0, lagging, 60.0, 0)


def test_a_tool_that_committed_nothing_in_the_window_has_no_rate_and_is_not_sustained():
    stalled = _live_run(lambda s: 0, until=5)
    assert stalled.committed_rate == 0.0
    assert not run.live_sustained(100.0, stalled, 60.0, 0)


def test_a_failed_drain_row_does_not_set_the_live_rate(tmp_path):
    env = fixture.environment("r")
    _drain_row(env, tmp_path, "vtop", "30000")
    _drain_row(env, tmp_path, "vector", "", status="failed")
    item = plans.Planned("vtop", "strong", "live", 1, {"record_size": 1024}, {}, "performance")
    assert run.live_rate(str(tmp_path), item, 0.5) == 15000.0


# ------------------------------------------- 7 a tool that fails at start


class _StubLab(run.Lab):
    """A Lab with Docker answered by the test."""

    def __init__(self, system="vector"):
        self.system, self.service, self.logs = system, TOOLS[system]["service"], "/nonexistent"
        self.calls = []

    def compose(self, *args, **kw):
        self.calls.append(args)

        class Done:
            stdout = "abc123\n"
            stderr = ""

        return Done()


def test_a_tool_that_exits_nonzero_at_start_is_a_refused_row_with_its_stderr_in_the_note(tmp_path, monkeypatch):
    monkeypatch.setattr(run.time, "sleep", lambda s: None)
    monkeypatch.setattr(lab, "container_exit", lambda name: {"running": False, "exit_code": 78, "error": ""})
    monkeypatch.setattr(lab, "logs_tail", lambda name, n=20: "ERROR vector: invalid sink: unknown codec raw_msg")
    tool = _StubLab()
    with pytest.raises(runner.CellRefused, match=r"vector exited 78 at start: ERROR vector: invalid sink"):
        tool.start_tool()
    # Through the runner: a `refused` row carrying the tool's own error, not a harness fault.
    env = fixture.environment("r")
    env["plan"] = {"kind": "archive", "name": "t", "host_class": "laptop", "systems": ["vector"],
                   "profiles": {"vector": ["acks"]},
                   "cells": [{"cell": "smoke", "repetitions": 1, "minutes_per_run": 1,
                              "variants": [{"record_size": 1024, "records": 10}]}]}
    describe = lambda item: {"system_version": "x", "image_digest": "x",  # noqa: E731
                             "config_sha256": env["configs"]["vector"]["acks"]["sha256"]}
    runner.run_plan(str(tmp_path), KIND, env, describe, lambda item: _StubLab().start_tool(), log=lambda m: None)
    rows = schema.read_rows(os.path.join(str(tmp_path), "archive.csv"), KIND)
    assert [r["status"] for r in rows] == ["refused"] and "unknown codec raw_msg" in rows[0]["note"]


def test_a_sigkill_during_the_first_seconds_is_a_kill_the_tap_fired_not_a_failed_start(monkeypatch):
    monkeypatch.setattr(run.time, "sleep", lambda s: None)
    monkeypatch.setattr(lab, "container_exit", lambda name: {"running": False, "exit_code": 137, "error": ""})
    assert isinstance(_StubLab().start_tool(), float)


# --------------------------------------------- 8 profiles refused in cells


def test_vtop_profile_verify_off_is_refused_in_crash_cells(tmp_path):
    for cell in ("crash-K1", "crash-K2", "crash-K3", "verify-fault"):
        assert "deliberate weakening" in KIND.forbidden("vtop", "verify-off", cell)
    assert KIND.forbidden("vtop", "verify-off", "drain") is None
    assert KIND.forbidden("vtop", "strong", "crash-K2") is None
    plan = plans.select(plans.load_plans(os.path.join(ARCHIVE, "plans.json")), "full")
    plan["cells"] = [dict(c) for c in plan["cells"] if c["cell"] != "smoke"]
    for cell in plan["cells"]:
        if cell["cell"] == "crash-K2":
            cell["profiles"] = {"vtop": ["strong", "verify-off"]}
    with pytest.raises(plans.PlanRefused, match="deliberate weakening"):
        plans.check_plan(plan, KIND)
    # and the runner refuses it as a row, before any Docker work, if a plan were edited into one
    driver = run.Runner(None, fixture.environment("r"), str(tmp_path), "")
    item = plans.Planned("vtop", "verify-off", "crash-K2", 1, {"record_size": 1024}, {"records": 10}, "correctness")
    with pytest.raises(runner.CellRefused, match="deliberate weakening"):
        driver.execute(item)


def test_the_tap_is_refused_in_a_drain_or_live_cell_and_only_k1_k2_and_the_store_fault_cells_use_it(tmp_path):
    for cell in ("drain", "live", "smoke"):
        with pytest.raises(tap_module.TapRefused, match="only in crash and fault cells"):
            run.Lab("p", "vector", "/dev/null", cell=cell, vtop_image="", tap=True, logs=str(tmp_path / cell),
                    cpus="1", memory="2g", partitions=3)
    assert {c for c in KIND.cells if run.uses_tap(c)} == {"crash-K1", "crash-K2", "verify-fault", "store-outage"}
    assert not any(run.uses_tap(c) for c in ("smoke", "drain", "live", "crash-K3"))


# -------------------------------------------------- 9 verify-fault


def test_verify_fault_counts_a_corrupt_object_committed_past_even_when_the_tool_never_read_it():
    keys = [f"vector/2026/11/22/obj-{i}.log.gz" for i in range(400)]
    selected = faults.selected_keys(keys, "bench", 746, 10)
    assert 20 <= len(selected) <= 70 and selected == faults.selected_keys(reversed(keys), "bench", 746, 10)
    # A tool that never reads back: nothing flipped, nothing reacted, everything committed.
    never = faults.classify(selected, set(), set(), set(keys))
    assert never == faults.Outcome(len(selected), 0, 0, len(selected))
    # A tool that read the corrupt objects back, noticed and wrote them again: not committed past.
    noticed = faults.classify(selected, set(selected), set(selected), set(keys))
    assert noticed == faults.Outcome(len(selected), len(selected), len(selected), 0)
    # Read the corrupt bytes and committed anyway: a corrupt read-back committed past, not noticed.
    ignored = faults.classify(selected, set(selected), set(), set(keys))
    assert ignored.corrupted_noticed == 0 and ignored.corrupted_committed_past == len(selected)
    # An object the tool had not committed yet is not committed past.
    assert faults.classify(selected, set(), set(), set()).corrupted_committed_past == 0


# The trace of a VTOP `strong` verify-fault run: HEAD and PUT only, so the tap had nothing to corrupt (#746).
NO_GET_TRACE = ([{"method": "HEAD", "path": f"/bench/vtop/o-{i}"} for i in range(18)]
                + [{"method": "PUT", "path": f"/bench/vtop/o-{i}"} for i in range(12)])


def test_verify_fault_refuses_a_tool_the_tap_saw_issue_no_get():
    reason = faults.not_applicable("vtop", "strong", 0, NO_GET_TRACE)
    assert reason is not None
    for part in ("vtop strong", "0 object GETs", "18 HEAD", "12 PUT", "nothing to corrupt", "committed past"):
        assert part in reason, (part, reason)
    # The tap counts only GETs it answered under 300, so the reason states that count and nothing about how the
    # tool verifies an upload.
    assert "success status" in reason and "does not read the object back" not in reason


def test_verify_fault_scores_a_tool_that_did_issue_gets():
    assert faults.not_applicable("vector", "acks", 7, NO_GET_TRACE) is None


def test_the_fault_cell_reads_the_taps_trace_from_the_runs_logs(tmp_path):
    assert run.read_trace(str(tmp_path)) == []  # no trace, no rows: the reason then says 0 HEAD, 0 PUT
    (tmp_path / "tap.csv").write_text(",".join(tap_module.TRACE_COLUMNS) + "\n"
                                      + "1.0,1.1,1,HEAD,/bench/k,,200,0,0,,,\n1.2,1.3,1,PUT,/bench/k,,200,3,0,1,,\n")
    trace = run.read_trace(str(tmp_path))
    assert [row["method"] for row in trace] == ["HEAD", "PUT"]
    assert "1 HEAD, 1 PUT" in faults.not_applicable("vtop", "strong", 0, trace)
    # The cell refuses before it scores: the check sits in front of _fault_columns in _cell.
    source = open(os.path.join(ARCHIVE, "run.py")).read()
    assert source.index("faults.not_applicable(") < source.index("self._fault_columns(item")


def test_a_refused_verify_fault_row_loads(tmp_path):
    run_dir = fixture.write_run(str(tmp_path))
    fixture.refuse_verify_fault(run_dir, "vtop", faults.not_applicable("vtop", "strong", 0, NO_GET_TRACE))
    rows, _env = schema.load_run(run_dir, KIND)
    refused = [r for r in rows if r["status"] == "refused"]
    assert refused and all(r["system"] == "vtop" and r["cell"] == "verify-fault" for r in refused)
    assert all(r["config_sha256"] and "0 object GETs" in r["note"] for r in refused)


def _fault_row(system, selected, read_back, past):
    return {"cell": "verify-fault", "system": system, "status": "ok", "corrupted_objects": str(selected),
            "corrupted_read_back": str(read_back), "corrupted_noticed": "0", "corrupted_committed_past": str(past)}


def test_a_vtop_fault_row_that_read_back_none_of_its_selected_objects_is_not_scored():
    from archive_compare.kind import unusable

    # The v0.11.1 run: two objects selected for VTOP, none read back (it verified over HEAD), "2 committed past".
    assert unusable(_fault_row("vtop", 2, 0, 2)) == "not exercised"
    # Nothing selected, so nothing read back: that repetition did not test VTOP's verification either.
    assert unusable(_fault_row("vtop", 0, 0, 0)) == "not exercised"
    # Exercised: VTOP read the corrupted objects back, so its count stands.
    assert unusable(_fault_row("vtop", 2, 2, 0)) is None
    # A tool that never reads back is scored as the cell always scored it (faults.py).
    assert unusable(_fault_row("vector", 1, 0, 1)) is None
    assert unusable({**_fault_row("vtop", 2, 0, 2), "cell": "crash-K3"}) is None


def test_the_committed_fault_run_does_not_rank_vtop_on_a_fault_it_never_saw():
    from archive_compare.report import REPORT
    from compare_common import report as creport

    run_dir = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "archive_compare",
                           "results", "archive-time-kills-fault-v0111")
    rows, env = schema.load_run(run_dir, KIND)
    metric = next(m for c in REPORT.charts for m in c.metrics if m.id == "past")
    profiles = {s: creport.primary_profile(env["plan"], s) for s in ("connect-lenses", "vector", "vtop")}
    scores = creport.scoreboard(rows, KIND, [metric], list(profiles), profiles, REPORT.group_label)
    assert [s.standing for s in scores] == ["no comparison"]
    assert scores[0].vtop == "not exercised"
    # The other tools' counts are still drawn.
    assert scores[0].best == "connect-lenses" and scores[0].best_value == 1


def test_the_taps_paths_and_trace_map_back_to_bucket_keys():
    assert faults.flipped_keys(["/bench/vtop/a.gz", "/other/x"], "bench") == {"vtop/a.gz"}
    trace = [{"t_start": "1.0", "method": "GET", "path": "/bench/vtop/a.gz", "flipped": "1"},
             {"t_start": "2.0", "method": "PUT", "path": "/bench/vtop/a.gz"},
             {"t_start": "0.5", "method": "PUT", "path": "/bench/vtop/b.gz"},
             {"t_start": "3.0", "method": "GET", "path": "/bench/vtop/b.gz", "flipped": "1"}]
    assert faults.put_after_flip(trace, "bench") == {"vtop/a.gz"}  # b's PUT came before its flipped read
    selected = faults.selected_keys(["a", "b", "c"], "bench", 3, 1)
    assert selected == {"a", "b", "c"}  # one in one


# ------------------------------------------- 9a verify-fault on VTOP's read-back profile


def _strip_comments(text):
    """The YAML without comment lines, trailing comments or blank lines: the settings alone."""
    lines = (re.sub(r"\s+#.*$", "", line).rstrip() for line in text.splitlines() if not line.lstrip().startswith("#"))
    return [line for line in lines if line]


def test_verify_readback_differs_from_strong_only_in_checksum_and_max_bytes():
    strong = _strip_comments(_read(TOOLS["vtop"]["profiles"]["strong"]))
    readback = _strip_comments(_read(TOOLS["vtop"]["profiles"]["verify-readback"]))
    expected = []
    for line in strong:
        if line == "sources:":
            expected += ["checksum:", "  algorithm: blake3"]
        expected.append("  max_bytes: 4194304" if line == "  max_bytes: 33554432" else line)
    assert readback == expected
    header = _read(TOOLS["vtop"]["profiles"]["verify-readback"]).split("\nengine:")[0]
    # The deviation is stated where the configuration is recorded verbatim with every run.
    assert "4 MiB" in header and "correctness cell, not a performance one" in header and "read_back" in header


def test_verify_readback_is_allowed_in_crash_and_fault_cells():
    for cell in ("crash-K1", "crash-K2", "crash-K3", "verify-fault", "smoke"):
        assert KIND.forbidden("vtop", "verify-readback", cell) is None
    loaded = plans.load_plans(os.path.join(ARCHIVE, "plans.json"))
    for name, repetitions in (("hosted-verify-readback", 1), ("verify-readback", 3)):
        plan = plans.select(loaded, name)
        assert plan["profiles"] == {"connect-lenses": ["exactly-once"], "vtop": ["verify-readback"],
                                    "vector": ["acks"]}
        fault = next(c for c in plan["cells"] if c["cell"] == "verify-fault")
        assert fault["repetitions"] == repetitions and fault["params"]["fault_one_in"] == 5
        assert fault["variants"] == [{"record_size": 1024, "records": 100000}]
    # The other plans keep their one-in-ten rule and VTOP's default profile.
    for name in ("hosted", "hosted-time-kills-fault", "full"):
        plan = plans.select(loaded, name)
        assert plan["profiles"]["vtop"] == ["strong"]
        assert next(c for c in plan["cells"] if c["cell"] == "verify-fault")["params"]["fault_one_in"] == 10


# VTOP's log for a fault run, in tracing's text format and (the last lines) its JSON format. Range p0: the derived key
# D0 is read back flipped, so batch B1 fails; its replay B2 finds D0's bytes differ, writes under its own attempt key
# and is committed. Range p2: D2 is read back flipped (B4 fails on the store's checksum); its replay B6's attempt key
# is selected too and fails (JSON); B7's replay falls back again (JSON) and is committed. Range p1: B8's manifest read
# back fails; B0 passed and was committed throughout.
_ENGINE = "vtop_cli::engine:"
_PASS = "object_check=stored content BLAKE3 verified manifest_check=stored content BLAKE3 verified"
_PREFIX = "vtop/source=bench/format=jsonl/"


def _batch(stamp, part):
    """A batch id as the engine names one: its seal stamp, the source, its range, a random hex suffix."""
    return f"vtop-20261211T1000{stamp}Z-bench-{part}-{stamp * 4}aaaa"


B0, B1, B2 = _batch("00", "p1-0-49"), _batch("01", "p0-0-99"), _batch("02", "p0-0-99")
B4, B5, B6 = _batch("04", "p2-0-99"), _batch("05", "p1-50-99"), _batch("06", "p2-0-99")
B7, B8 = _batch("07", "p2-0-99"), _batch("08", "p1-50-99")
D0 = f"{_PREFIX}vtop-bench-p0-0-99-{'d0' * 16}.jsonl.gz"
D2 = f"{_PREFIX}vtop-bench-p2-0-99-{'d2' * 16}.jsonl.gz"
A6 = f"{_PREFIX}{B6}.jsonl.gz"
A2 = f"{_PREFIX}{B2}.jsonl.gz"
READBACK_FLIPPED = {D0, D2, A6}


def _json_line(message, **fields):
    return json.dumps({"timestamp": "2026-12-11T10:00:09Z", "level": "INFO", "target": "vtop_cli::engine",
                       "fields": {"message": message, **fields}})


def _fallback(batch, derived):
    return (f"object at s3://bench/{derived} exists but its bytes differ from this batch (stored content BLAKE3 "
            f"mismatch); writing range r of bench under s3://bench/{_PREFIX}{batch}.jsonl.gz instead of overwriting it")


READBACK_LOG = "\n".join([
    f'2026-12-11T10:00:00.1Z  INFO {_ENGINE} verification_passed batch_id="{B0}" verification_class="strong" {_PASS}',
    f'2026-12-11T10:00:00.2Z  INFO {_ENGINE} source_committed batch_id="{B0}"',
    f'2026-12-11T10:00:01.0Z ERROR {_ENGINE} batch failed batch_id="{B1}" '
    "error=object verification failed: stored content BLAKE3 mismatch",
    f"2026-12-11T10:00:01.5Z  WARN {_ENGINE} recovery: VERIFIED batch failed storage re-check; replaying instead of "
    'committing batch_id="b-9" error=stored content BLAKE3 mismatch',
    f'2026-12-11T10:00:02.0Z  WARN {_ENGINE} {_fallback(B2, D0)} event="object_key_fallback" batch_id="{B2}" '
    'decision="fallback_differs" suppressed=0',
    f'2026-12-11T10:00:03.0Z ERROR {_ENGINE} batch failed batch_id="{B4}" error=object verification failed: stored '
    "content failed the checksum the store sent with it while it was read back: io error: streaming error",
    f'2026-12-11T10:00:03.5Z ERROR {_ENGINE} batch failed batch_id="{B5}" error=upload failed: connection reset',
    f'2026-12-11T10:00:03.7Z ERROR {_ENGINE} batch failed batch_id="{B8}" error=manifest verification failed: stored '
    "content failed the checksum the store sent with it while it was read back: io error: streaming error",
    f'2026-12-11T10:00:04.0Z  INFO {_ENGINE} verification_passed batch_id="{B2}" verification_class="strong" {_PASS}',
    f'2026-12-11T10:00:04.1Z  INFO {_ENGINE} source_committed batch_id="{B2}"',
    _json_line("batch failed", batch_id=B6, error="object verification failed: stored content BLAKE3 mismatch"),
    _json_line(_fallback(B7, D2), event="object_key_fallback", batch_id=B7, decision="fallback_differs"),
    _json_line("verification_passed", batch_id=B7, object_check="stored content BLAKE3 verified"),
    _json_line("source_committed", batch_id=B7),
]) + "\n"


def test_readback_evidence_counts_a_mismatch_a_pass_and_no_commit_of_the_failed_batch():
    evidence = faults.readback_evidence(READBACK_LOG, READBACK_FLIPPED)
    # B1's BLAKE3 mismatch, B4's store-checksum failure, B6's (JSON) and B8's manifest; not B5 (an upload error) nor
    # the recovery line. Three of them are of the object, one per flipped data key on its range.
    assert evidence["readback_failures"] == 4 and evidence["object_readback_failures"] == 3
    assert evidence["readback_verified"] == 3 and evidence["key_fallbacks"] == 2  # one text, one JSON
    assert evidence["failed_then_committed"] == 0 and evidence["failed_then_committed_ids"] == []
    assert evidence["flipped_data_keys"] == 3 and evidence["ranges_short"] == 0
    assert evidence["flipped_attempts_accepted"] == 0
    # A failed attempt that is later logged committed is the finding the cell exists to catch.
    bad = faults.readback_evidence(READBACK_LOG + f'2026-12-11T10:00:06Z  INFO {_ENGINE} source_committed '
                                                  f'batch_id="{B1}"\n')
    assert bad["failed_then_committed"] == 1 and bad["failed_then_committed_ids"] == [B1]
    # Colour codes, as a terminal-attached log would carry them, do not hide a line.
    ansi = f'\x1b[31mERROR\x1b[0m {_ENGINE} batch failed batch_id="{B1}" error=object verification failed: ' \
           "stored content BLAKE3 mismatch\n"
    assert faults.readback_evidence(ansi)["object_readback_failures"] == 1
    assert faults.readback_evidence("")["readback_failures"] == 0
    # The note carries the counts and gives them back.
    note = faults.evidence_note({"gets": 31, **evidence})
    assert note == ("read-back evidence: gets=31 readback_failures=4 object_readback_failures=3 readback_verified=3 "
                    "key_fallbacks=2 failed_then_committed=0 flipped_data_keys=3 ranges_short=0 "
                    "flipped_attempts_accepted=0")
    assert faults.parse_evidence_note(f"12 duplicates; {note}; other") == {
        "gets": 31, "readback_failures": 4, "object_readback_failures": 3, "readback_verified": 3,
        "key_fallbacks": 2, "failed_then_committed": 0, "flipped_data_keys": 3, "ranges_short": 0,
        "flipped_attempts_accepted": 0}
    assert faults.parse_evidence_note("") == {}
    assert faults.range_of(D0) == faults.range_of(B1) == "p0-0-99" and faults.key_stem(A6) == B6


def _readback_row(read_back=3, noticed=3, past=0):
    return {"cell": "verify-fault", "system": "vtop", "status": "ok", "corrupted_objects": "4",
            "corrupted_read_back": str(read_back), "corrupted_noticed": str(noticed),
            "corrupted_committed_past": str(past)}


def test_a_vtop_readback_row_with_no_get_or_no_notice_is_not_exercised():
    evidence = {"gets": 31, **faults.readback_evidence(READBACK_LOG, READBACK_FLIPPED)}
    assert faults.exercised(_readback_row(), evidence) is None
    assert "no object GET" in faults.exercised(_readback_row(), {**evidence, "gets": 0})
    assert "read back corrupted" in faults.exercised(_readback_row(read_back=0, noticed=0), evidence)
    assert "noticed" in faults.exercised(_readback_row(noticed=0, past=2), evidence)
    assert "2 corrupted objects committed past" in faults.exercised(_readback_row(past=2), evidence)
    assert "read-back failure" in faults.exercised(_readback_row(), {**evidence, "readback_failures": 0})
    assert "BLAKE3 read-back" in faults.exercised(_readback_row(), {**evidence, "readback_verified": 0})
    assert "attempt key" in faults.exercised(_readback_row(), {**evidence, "key_fallbacks": 0})
    assert "2 object read-back failures for 3" in faults.exercised(_readback_row(),
                                                                   {**evidence, "object_readback_failures": 2})
    assert "names 0 flipped data objects" in faults.exercised(_readback_row(), {**evidence, "flipped_data_keys": 0})
    committed = faults.readback_evidence(READBACK_LOG + f'x INFO {_ENGINE} source_committed batch_id="{B1}"\n',
                                         READBACK_FLIPPED)
    assert f"later logged source_committed ({B1})" in faults.exercised(_readback_row(), committed)
    # No log at all is not evidence.
    assert faults.exercised(_readback_row(), {}) is not None


# The review of #1043's scenario: D0 fails and is replayed as B2, whose attempt key A2 is selected too, so its
# verification GET is flipped; the engine wrongly passes A2 and commits it. A2 still counts as "noticed" (D0 holds the
# same records) and nothing is committed past, so only the per-key evidence can see it.
ACCEPTED_FLIP_LOG = "\n".join([
    f'2026-12-11T10:00:01.0Z ERROR {_ENGINE} batch failed batch_id="{B1}" '
    "error=object verification failed: stored content BLAKE3 mismatch",
    f'2026-12-11T10:00:02.0Z  WARN {_ENGINE} {_fallback(B2, D0)} event="object_key_fallback" batch_id="{B2}" '
    'decision="fallback_differs" suppressed=0',
    f'2026-12-11T10:00:04.0Z  INFO {_ENGINE} verification_passed batch_id="{B2}" verification_class="strong" {_PASS}',
    f'2026-12-11T10:00:04.1Z  INFO {_ENGINE} source_committed batch_id="{B2}"',
]) + "\n"


def test_a_flipped_attempt_key_that_passed_verification_is_not_exercised():
    evidence = {"gets": 3, **faults.readback_evidence(ACCEPTED_FLIP_LOG, {D0, A2})}
    assert evidence["ranges_short"] == 1 and evidence["ranges_short_ids"] == ["p0-0-99"]
    assert evidence["flipped_attempts_accepted"] == 1 and evidence["flipped_attempts_accepted_ids"] == [B2]
    missing = faults.exercised(_readback_row(read_back=2, noticed=2), evidence)
    assert "1 ranges have more flipped objects than failed verifications (p0-0-99)" in missing
    assert f"1 flipped attempt keys were logged verification_passed or source_committed ({B2})" in missing
    assert "1 object read-back failures for 2 corrupted read-backs" in missing
    # The same log with only D0 flipped is the chain working: one flip, one failed verification, a replay.
    assert faults.exercised(_readback_row(read_back=1, noticed=1),
                            {"gets": 3, **faults.readback_evidence(ACCEPTED_FLIP_LOG, {D0})}) is None


def test_a_replay_under_a_new_key_counts_as_noticed(tmp_path):
    # The derived key K was read back flipped, so its batch failed; the replay wrote the same records under its
    # attempt key K2 (K is never written over), and the group then committed past them. K is noticed through the
    # second copy of its records, not through a PUT to K.
    candidates = [f"vtop/source=bench/format=jsonl/k-{i}.jsonl.gz" for i in range(64)]
    derived = next(k for k in candidates if tap_module.fault_selected(746, f"/bench/{k}", 2))
    attempt = next(k for k in candidates if not tap_module.fault_selected(746, f"/bench/{k}", 2))
    other = next(k for k in candidates if k not in (derived, attempt))
    driver = run.Runner(None, fixture.environment("r"), str(tmp_path), "")

    def body(seqs):
        return gzip.compress(b"".join(producer.record(746, driver.tag, s, 100, 3) + b"\n" for s in seqs), mtime=0)

    objects = {derived: body(range(0, 50)), attempt: body(range(0, 50)), other: body(range(50, 100))}
    snap = checker.Snapshot(objects, {}, [])

    class Tool:
        def tap_ctl(self, path, body=None):
            return {"corrupted": [f"/bench/{derived}"], "gets": 9}

    class Timeline:
        def committed_at(self, partition, offset):
            return 1.0

    item = plans.Planned("vtop", "verify-readback", "verify-fault", 1, {"record_size": 100},
                         {"fault_seed": 746, "fault_one_in": 2, "partitions": 3}, "correctness")
    columns = driver._fault_columns(item, Tool(), snap, Timeline(), str(tmp_path), 3, 100)
    selected = faults.selected_keys(objects, "bench", 746, 2)
    assert derived in selected and attempt not in selected
    assert columns["corrupted_read_back"] == 1 and columns["corrupted_noticed"] == 1
    assert columns["corrupted_committed_past"] == len(selected) - 1  # only an unread selected object, if any
    # Without the replay's second copy the same flipped key is committed past, not noticed.
    del objects[attempt]
    alone = driver._fault_columns(item, Tool(), checker.Snapshot(objects, {}, []), Timeline(), str(tmp_path), 3, 100)
    assert alone["corrupted_noticed"] == 0 and alone["corrupted_committed_past"] >= 1


def _write_row_logs(run_dir, repetition, log_text, flipped_keys, gets=3):
    """A VTOP verify-readback fault row's logs as run.py keeps them: the tool log and the tap trace."""
    logs = os.path.join(run_dir, "logs", f"vtop-verify-readback-verify-fault-{repetition}-1024")
    os.makedirs(logs, exist_ok=True)
    with open(os.path.join(logs, "vtop.log"), "w", encoding="utf-8") as handle:
        handle.write(log_text)
    rows = [f"1.0,1.1,1,GET,/bench/{key.replace('=', '%3D')},,200,0,9,,1,\n" for key in sorted(flipped_keys)]
    rows += [f"2.0,2.1,1,GET,/bench/{_PREFIX}clean-{i}.jsonl.gz,,200,0,9,,,\n" for i in range(gets - len(rows))]
    with open(os.path.join(logs, "tap.csv"), "w", encoding="utf-8") as handle:
        handle.write(",".join(tap_module.TRACE_COLUMNS) + "\n" + "".join(rows))


def test_assert_readback_cli_exit_codes(tmp_path, capsys):
    from archive_compare import assert_readback

    run_dir = fixture.write_run(str(tmp_path), plan_name="verify-readback")
    # The fixture's VTOP fault rows read back 3 and noticed 3, but carry no log evidence: not proof.
    assert assert_readback.main([run_dir]) == 1
    assert "no read-back evidence" in capsys.readouterr().out
    evidence = {"gets": 40, **faults.readback_evidence(READBACK_LOG, READBACK_FLIPPED)}
    fixture.update_rows(run_dir, "vtop", "verify-fault", note=faults.evidence_note(evidence))
    assert assert_readback.main([run_dir]) == 0
    out = capsys.readouterr().out
    assert "ok: 3 vtop verify-readback verify-fault rows read a corrupted object back, failed its batch on the " \
           "read-back check" in out
    assert "vector acks repetition 1: ok, tap object GETs no trace" in out
    # A tap trace gives the GET count it answered under 300 for the object (not the bucket, not a failed GET).
    logs = os.path.join(run_dir, "logs", "vector-acks-verify-fault-1-1024")
    os.makedirs(logs)
    with open(os.path.join(logs, "tap.csv"), "w", encoding="utf-8") as handle:
        handle.write(",".join(tap_module.TRACE_COLUMNS) + "\n" + "1.0,1.1,1,GET,/bench/v/a.gz,,200,0,9,,,\n"
                     + "1.2,1.3,1,GET,/bench/v/b.gz,,404,0,0,,,\n" + "1.4,1.5,1,GET,/bench,list-type=2,200,0,9,,,\n")
    assert assert_readback.main([run_dir]) == 0
    assert "vector acks repetition 1: ok, tap object GETs 1" in capsys.readouterr().out
    # When the run kept the row's VTOP log and tap trace, the row is judged by them, key by key, whatever its note
    # says: a flipped attempt key that passed fails the run (the review of #1043's scenario) ...
    _write_row_logs(run_dir, 2, ACCEPTED_FLIP_LOG, {D0, A2})
    assert assert_readback.main([run_dir]) == 1
    out = capsys.readouterr().out
    assert "FAIL: vtop verify-readback verify-fault repetition 2" in out and "(evidence from the row's logs)" in out
    assert "flipped attempt keys were logged verification_passed" in out and "repetition 1:" not in out.split("FAIL")[1]
    # ... and the same row's logs with every flip refused pass it.
    _write_row_logs(run_dir, 2, READBACK_LOG, READBACK_FLIPPED)
    assert assert_readback.main([run_dir]) == 0
    assert "vtop verify-readback repetition 2: ok, tap object GETs 3" in capsys.readouterr().out
    # A failed batch later committed, a committed-past object, or a refused row: exit 1, naming the row.
    fixture.update_rows(run_dir, "vtop", "verify-fault", note=faults.evidence_note({**evidence,
                                                                                   "failed_then_committed": 1}))
    assert assert_readback.main([run_dir]) == 1
    assert "FAIL: vtop verify-readback verify-fault repetition 1" in capsys.readouterr().out
    fixture.update_rows(run_dir, "vtop", "verify-fault", note=faults.evidence_note(evidence),
                        corrupted_committed_past="1")
    assert assert_readback.main([run_dir]) == 1
    fixture.refuse_verify_fault(run_dir, "vtop", faults.not_applicable("vtop", "verify-readback", 0, NO_GET_TRACE))
    assert assert_readback.main([run_dir]) == 1
    assert "status refused" in capsys.readouterr().out
    # A run with no VTOP verify-readback row (the plan ran VTOP `strong`) proves nothing.
    other = fixture.write_run(str(tmp_path), run_id="archive-strong", plan_name="hosted-time-kills-fault",
                              host_class="hosted")
    assert assert_readback.main([other]) == 1
    assert "holds no vtop verify-readback verify-fault row" in capsys.readouterr().out
    assert assert_readback.main([str(tmp_path / "missing")]) == 1
    assert assert_readback.PROFILE == faults.READBACK_PROFILE == "verify-readback"


@pytest.mark.parametrize("profile, evidence", [("verify-readback", True), ("strong", False)])
def test_the_fault_cell_writes_the_readback_evidence_only_into_a_vtop_verify_readback_row(tmp_path, monkeypatch,
                                                                                          profile, evidence):
    # _cell end to end with the lab stubbed: the tool's log and the tap's flips reach the row's note for VTOP's
    # verify-readback profile, and only for it (a `strong` row that ever reads back is scored without them).
    driver = run.Runner(None, fixture.environment("r"), str(tmp_path), "")
    records, partitions = 120, 3
    objects = {}
    for start, key in ((0, D0), (0, A2), (40, D2), (80, f"{_PREFIX}{B0}.jsonl.gz")):
        body = b"".join(producer.record(746, driver.tag, s, 100, partitions) + b"\n" for s in range(start, start + 40))
        objects[key] = gzip.compress(body, mtime=0)

    class Timeline:
        def committed_at(self, partition, offset):
            return 1.0

        def lag(self, ends):
            return 0

    class Tool:
        def backlog(self, *args):
            pass

        def end_offsets(self):
            return producer.counts(0, records, partitions)

        def create_tool(self):
            return "container"

        def start_tool(self):
            return 0.0

        def listing(self):
            return [{"key": key} for key in objects]

        def running(self):
            return True

        def snapshot(self, out_dir):
            return checker.Snapshot(dict(objects), {}, [])

        def timeline(self):
            return Timeline()

        def tap_ctl(self, path, body=None):
            return {"gets": 9, "corrupted": [f"/bench/{D0}", f"/bench/{D2}"]}

        def log_text(self):
            return READBACK_LOG

    class Sampler:
        samples, errors, interval = [], [], 0.5

        def __init__(self, *args):
            pass

        def __enter__(self):
            return self

        def __exit__(self, *exc):
            pass

    monkeypatch.setattr(run.cgroup, "Sampler", Sampler)
    monkeypatch.setattr(run, "quiesce", lambda *args, **kwargs: [])
    item = plans.Planned("vtop", profile, "verify-fault", 1, {"record_size": 100},
                         {"records": records, "partitions": partitions, "fault_seed": 746, "fault_one_in": 5},
                         "correctness")
    out = driver._cell(item, Tool(), str(tmp_path))
    assert out["duplicates"] == 40
    note = faults.parse_evidence_note(out.get("note", ""))
    if evidence:
        assert note["gets"] == 9 and note["flipped_data_keys"] == 2 and note["object_readback_failures"] == 3
        assert "40 duplicates: a failed batch's object and its replay" in out["note"]
    else:
        assert note == {} and "duplicates:" not in out.get("note", "")


# --------------------------------------------------- store-outage


def _back(second, partition, start):
    return (f"2026-12-23T19:53:{second:09.6f}Z  WARN vtop_cli::engine: batch did not reach VERIFIED; its range was "
            f'handed back to the source and will be re-read source_type=kafka start=Kafka {{ topic: "bench", '
            f"partition: {partition}, start_offset: {start}, end_offset: {start + 999}, topic_id: None }}")


OUTAGE_START = checker.parse_time("2026-12-23T19:53:10Z")


def _outages(*met):
    return [{"started_at": OUTAGE_START + 10 * i, "ends_at": OUTAGE_START + 10 * i + 5, "refused": refused, "cut": cut}
            for i, (refused, cut) in enumerate(met)]


def test_an_outage_counts_when_a_range_was_handed_back_after_a_higher_one_of_its_partition():
    log = "\n".join([
        _back(5, 0, 1000), _back(6, 0, 2000),          # before the first outage: no outage's
        _back(11, 0, 3000), _back(12, 0, 3000),        # one range, tried twice
        _back(12.5, 1, 7000),                          # another partition's
        "\x1b[2m" + _back(21, 2, 5000) + "\x1b[0m", _back(29.9, 2, 4000),  # the lower one last, and late
        "2026-12-23T19:53:22Z  WARN vtop_cli::engine: something else partition: 2, start_offset: 9"])
    entries = outage.rounds(_outages((4, 1), (7, 0), (0, 0)), outage.handed_back(log))
    assert [entry["handed_back"] for entry in entries] == [{"0": [3000], "1": [7000]}, {"2": [5000, 4000]}, {}]
    assert outage.reached(entries) == 2 and outage.descents(entries) == 1
    assert outage.note("vtop", entries, 5, 2) == (
        "2 of 3 outages met (connections reset 5/7/0); a range handed back after a higher one of its partition in 1 "
        "(most ranges of one partition per outage 1/2/0); 5 missing records lie in 2 objects no finished batch names")
    assert "handed back" not in outage.note("vector", entries, 0, 0)


@pytest.mark.parametrize("starts, met", [
    ((1000, 2000), 0), ((1000, 1000), 0), ((2000, 1000), 1),
    ((1000, 2000, 1000), 1),  # the lower one was tried again after the higher one failed
    ((1000, 3000, 2000), 1)])
def test_the_order_of_the_ranges_decides_not_their_number(starts, met):
    log = "\n".join(_back(11 + i, 0, start) for i, start in enumerate(starts))
    entries = outage.rounds(_outages((4, 0)), outage.handed_back(log))
    assert outage.descents(entries) == met
    assert (outage.not_reached("vtop", entries, 0) is None) == bool(met)


def test_a_row_without_the_fault_is_no_result_and_a_vtop_pass_needs_the_losss_shape():
    idle = outage.rounds(_outages((0, 0), (0, 0)))
    for system in ("vtop", "vector", "lossy-control"):
        assert outage.not_reached(system, idle, 0).startswith("NO RESULT: fault not reached")
    for system in ("vector", "lossy-control"):  # a gap that no outage explains is not what the cell measures
        assert "; 9 records or objects are missing" in outage.not_reached(system, idle, 9)
    assert outage.not_reached("vtop", idle, 9) is None  # VTOP had committed them: a loss, with a fault or without
    single = outage.rounds(_outages((3, 0)), [(OUTAGE_START + 1, 0, 1000), (OUTAGE_START + 2, 1, 1000)])
    assert "in none was a range handed back after a higher one" in outage.not_reached("vtop", single, 0)
    assert outage.not_reached("vtop", single, 1) is None  # records missing after a fault: a loss, whatever its shape
    assert outage.not_reached("vector", single, 0) is None
    double = outage.rounds(_outages((3, 0)), [(OUTAGE_START + 1, 0, 1000), (OUTAGE_START + 2, 0, 0)])
    assert outage.not_reached("vtop", double, 0) is None


def _manifest(key):
    return json.dumps({"object": {"uri": f"s3://bench/{key}"}}).encode()


def test_a_record_is_archived_when_a_manifest_names_its_object_not_when_it_lies_in_the_bucket():
    objects = _bucket(per_object=40, count=200)
    keys = sorted(objects)
    for key in keys[1:]:
        objects[key.replace(".jsonl.gz", ".manifest.json")] = _manifest(key)
    named, loose = check_bucket.finished(checker.Snapshot(objects, {}, []), manifests=True)
    result = check_bucket.check(named, 200, TAG)
    assert set(loose) == {keys[0]} and result.gaps == 40 and result.missing == set(range(40))
    assert check_bucket.only_in(loose, result.missing, TAG) == 40
    assert check_bucket.only_in(loose, set(range(30, 60)), TAG) == 10
    # a second copy in an object nothing names is not a duplicate, and hides nothing
    objects["vtop/again.jsonl.gz"] = objects[keys[1]]
    named, loose = check_bucket.finished(checker.Snapshot(objects, {}, []), manifests=True)
    assert check_bucket.check(named, 200, TAG).duplicates == 0 and len(loose) == 2
    with pytest.raises(RuntimeError, match="no manifest in the bucket"):
        check_bucket.finished(checker.Snapshot(_bucket(), {}, []), manifests=True)


def test_a_tool_without_manifests_has_finished_what_is_at_its_final_key_and_a_staged_object_is_not():
    objects = _bucket(per_object=40, count=200)
    keys = sorted(objects)
    objects["connect/.temp-upload/x"] = objects.pop(keys[0])
    named, loose = check_bucket.finished(checker.Snapshot(objects, {}, []), manifests=False)
    result = check_bucket.check(named, 200, TAG)
    assert result.gaps == 40 and result.orphan_objects == 1 and check_bucket.only_in(loose, result.missing, TAG) == 40


class _OutageTool:
    """The lab of a store-outage run, answered by the test: `lost` records are in no object."""

    def __init__(self, tag, logs, system="vtop", lost=(), log="", refused=3, loose=()):
        self.tag, self.logs, self.system, self.log, self.refused = tag, logs, system, log, refused
        self.produced_path = os.path.join(logs, "produced.csv")
        self.lost, self.loose, self.total, self.outages, self.fed = set(lost), set(loose), 60, [], []

    def backlog(self, seed, tag, start, count, size):
        self.count = count

    def end_offsets(self):
        return producer.counts(0, self.total if self.fed else self.count, 3)

    def create_tool(self):
        return "container"

    def start_tool(self):
        return 0.0

    def produce(self, args, timeout):
        """Writes on until the runner says stop, as the real one does: records 60 to 119."""
        self.fed = args
        stop = os.path.join(self.logs, args[args.index("--stop-file") + 1].rsplit("/", 1)[1])
        for _ in range(500):
            if os.path.exists(stop):
                break
            REAL_SLEEP(0.01)
        with open(self.produced_path, "w", encoding="utf-8") as handle:
            handle.writelines(f"{seq},0,0,1.0\n" for seq in range(60, 120))
        self.total = 120

    def tap_ctl(self, path, body=None):
        if path == "/outage":
            self.outages.append({"started_at": OUTAGE_START, "ends_at": OUTAGE_START + body["seconds"],
                                 "refused": self.refused, "cut": 0})
        return {"put_count": 12, "last_put_ok_at": OUTAGE_START + 100, "outages": self.outages}

    def listing(self):
        return [{"key": "one", "size": 1}]

    def running(self):
        return True

    def timeline(self):
        class Timeline:
            @staticmethod
            def lag(ends):
                return 0
        return Timeline()

    def log_text(self):
        return self.log

    def snapshot(self, out_dir):
        objects = {}
        for start in range(0, 120, 20):
            for name, keep in (("o", lambda seq: seq not in self.lost), ("loose", lambda seq: seq in self.loose)):
                body = b"".join(producer.record(746, self.tag, seq, 100) + b"\n" for seq in range(start, start + 20)
                                if keep(seq))
                if body:
                    objects[f"vtop/{name}{start}.jsonl.gz"] = gzip.compress(body, mtime=0)
                    if name == "o":
                        objects[f"vtop/{name}{start}.manifest.json"] = _manifest(f"vtop/{name}{start}.jsonl.gz")
        return checker.Snapshot(objects, {}, [])


class _NoSampler:
    samples, errors, interval = [], [], 0.5

    def __init__(self, *args):
        pass

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        pass


REAL_SLEEP = run.time.sleep
DOUBLE = "\n".join([_back(11, 0, 1000), _back(12, 0, 0)])


def _outage_cell(tmp_path, monkeypatch, quiesce=None, system="vtop", profile="strong-small", **tool):
    monkeypatch.setattr(run.cgroup, "Sampler", _NoSampler)
    monkeypatch.setattr(run.time, "sleep", lambda seconds: None)
    monkeypatch.setattr(run, "quiesce", quiesce or (lambda *args, **kwargs: []))
    driver = run.Runner(None, fixture.environment("r"), str(tmp_path), "")
    stub = _OutageTool(driver.tag, str(tmp_path), system=system, **tool)
    item = plans.Planned(system, profile, "store-outage", 1, {"record_size": 100},
                         {"records": 60, "rate": 1500, "stops": 2, "outage_seconds": 20}, "correctness")
    return driver._cell(item, stub, str(tmp_path)), stub


def test_the_outage_cell_scores_the_backlog_and_what_was_written_during_the_outages(tmp_path, monkeypatch):
    open(tmp_path / run.STOP_FILE, "w").close()  # of an earlier try: it must not stop this one's producer
    out, stub = _outage_cell(tmp_path, monkeypatch, log=DOUBLE)
    assert (out["records_expected"], out["gaps"], out["duplicates"]) == (120, 0, 0)
    assert len(stub.outages) == 2 and stub.fed[stub.fed.index("--start") + 1] == "60"
    assert stub.fed[stub.fed.index("--base-offsets") + 1] == ",".join(map(str, producer.counts(0, 60, 3)))
    assert json_load(tmp_path / "outage.json")[1]["handed_back"] == {"0": [1000, 0]}
    row = {**dict.fromkeys(KIND.columns, ""), **{k: str(v) for k, v in out.items()}, "status": "ok",
           "cell": "store-outage"}
    assert KIND.check_row(row) == []


def test_the_outage_cell_counts_a_loss_and_what_of_it_lies_in_the_bucket(tmp_path, monkeypatch):
    out, _ = _outage_cell(tmp_path, monkeypatch, lost=range(20, 30), loose=range(25, 35), log=DOUBLE)
    assert out["gaps"] == 10 and out["records_present"] == 110
    assert "5 missing records lie in 1 objects no finished batch names" in out["note"]


@pytest.mark.parametrize("tool", [{"refused": 0}, {"log": _back(11, 0, 1000)}])
@pytest.mark.parametrize("harm, column", [
    ("lost", "gaps"), ("torn", "torn_objects"), ("foreign", "unexpected"), ("changed", "altered_lines")])
def test_harm_to_vtops_records_is_never_refused_with_the_row(tmp_path, monkeypatch, tool, harm, column):
    """Such a row was refused for its outages, and the refusal said that no record is missing."""
    real = _OutageTool.snapshot

    def spoiled(self, out_dir):
        snap = real(self, out_dir)
        key = "vtop/o0.jsonl.gz"
        body = gzip.decompress(snap.objects[key])
        if harm == "torn":
            snap.objects["vtop/o1.jsonl.gz"] = snap.objects[key][:-9]
            snap.objects["vtop/o1.manifest.json"] = _manifest("vtop/o1.jsonl.gz")
        elif harm == "foreign":
            snap.objects[key] = gzip.compress(body + producer.record(746, self.tag, 500, 100) + b"\n", mtime=0)
        elif harm == "changed":
            snap.objects[key] = gzip.compress(body[:-9] + bytes([body[-9] ^ 1]) + body[-8:], mtime=0)
        return snap

    monkeypatch.setattr(_OutageTool, "snapshot", spoiled)
    out, _ = _outage_cell(tmp_path, monkeypatch, lost=range(5) if harm == "lost" else (), **tool)
    assert int(out[column]) > 0
    row = {**dict.fromkeys(KIND.columns, ""), **{k: str(v) for k, v in out.items()}, "status": "ok"}
    assert assert_no_loss.judge("vtop", None, row)[0] == assert_no_loss.WRONG


@pytest.mark.parametrize("tool, reason", [
    ({"refused": 0, "log": DOUBLE}, "NO RESULT: fault not reached: no connection of vtop was reset in 2 outages"),
    ({"refused": 0, "lost": range(5), "system": "vector", "profile": "acks-small"}, "of vector .*; 5 records or"),
    ({"log": _back(11, 0, 1000)}, "in none was a range handed back after a higher one"),
    ({"log": "\n".join([_back(11, 0, 0), _back(12, 0, 1000)])}, "in none was a range handed back after a higher one"),
    ({"quiesce": "late"}, "NO RESULT: not caught up: no quiescence")])
def test_the_outage_cell_never_scores_a_run_without_the_fault_or_one_that_did_not_catch_up(tmp_path, monkeypatch, tool,
                                                                                          reason):
    def late(*args, **kwargs):
        raise runner.ToolFailed("no quiescence within 45 minutes (3 objects, the group's lag 9 records)")

    with pytest.raises(runner.CellRefused, match=reason):
        _outage_cell(tmp_path, monkeypatch, **{**tool, **({"quiesce": late} if "quiesce" in tool else {})})
    assert os.path.exists(tmp_path / "outage.json")


def test_the_catch_up_limit_is_the_plans(tmp_path, monkeypatch):
    seen = []

    def quiesce(*args, quiet, timeout):
        seen.append(timeout)
        raise runner.ToolFailed("late")

    with pytest.raises(runner.CellRefused, match="late"):
        _outage_cell(tmp_path, monkeypatch, quiesce=quiesce)
    assert seen.pop() == 15 * 60  # six rows that hang must fit into a hosted job
    monkeypatch.setattr(run, "LOSS_CELLS", ())  # then the quiesce error is the tool's own failure, as in other cells
    with pytest.raises(runner.ToolFailed, match="late"):
        _outage_cell(tmp_path, monkeypatch, quiesce=quiesce)
    assert seen == [45 * 60]


# --------------------------------------------------- recreated-topic


def _seen(**change):
    base = recreated.Recreated("longer", "old-id", "new-id", [49, 57, 44], [900, 910, 905], [125, 125, 125], 6.0, 5.0,
                               2715)
    return base._replace(**change)


@pytest.mark.parametrize("change, reason", [
    ({}, None),
    ({"new_id": "old-id"}, "the topic is still the one it was"),
    ({"new_id": ""}, "the broker gave no topic id"),
    ({"shown_ends": [125, 57, 125]}, "the tool could ask while the new log was short"),
    ({"shown_ends": []}, "the tool could ask"),
    ({"new_log": "shorter"}, "the new log ends at 900/910/905, the old one at 49/57/44"),
    ({"new_log": "shorter", "old_ends": [901, 911, 905]}, "the new log ends at"),
    ({"new_log": "shorter", "old_ends": [901, 911, 906], "shown_ends": []}, None)])
def test_a_recreated_topic_is_judged_only_when_its_id_changed_and_the_new_log_has_the_plans_length(change, reason):
    said = recreated.not_reached(_seen(**change), "vtop")
    assert said is None if reason is None else said.startswith(outage.NOT_REACHED) and reason in said


@pytest.mark.parametrize("system, still, met", [
    ("vector", 6.9, True), ("vector", 7.0, False),
    ("connect-lenses", 41.9, True), ("connect-lenses", 42.0, False),
    ("vtop", 60.0, True), ("lossy-control", 60.0, True)])
def test_a_tool_that_stood_still_for_its_group_session_may_have_lost_its_position(system, still, met):
    said = recreated.not_reached(_seen(still_seconds=still), system)
    assert said is None if met else said.startswith(outage.NOT_REACHED) and "group session" in said
    shorter = _seen(still_seconds=still, new_log="shorter", old_ends=[901, 911, 906])
    assert recreated.not_reached(shorter, system) is None


def test_every_tool_of_the_cell_that_is_a_group_member_has_its_session_on_record():
    plan = plans.load_plans(os.path.join(ARCHIVE, "plans.json"))["plans"]["full"]
    cell, = [cell for cell in plan["cells"] if cell["cell"] == "recreated-topic"]
    assert set(cell["profiles"]) - {"vtop"} == set(recreated.SESSION_SECONDS)


def test_the_lag_of_a_topic_made_again_counts_only_commits_made_since_and_inside_the_new_log():
    def at(when, offset, partition=0):
        return commits.Commit("g", "bench", partition, offset, when)

    line = commits.Timeline([at(1, 100), at(9, 100), at(1, 7, 1)], "g")
    assert line.lag([40, 7]) == 0  # by the highest offset ever committed the group is done
    assert line.lag_since([40, 7], 5.0) == 47  # 100 is no offset of a log of 40, and 7 was committed before it
    line = commits.Timeline([at(1, 100), at(6, 40), at(7, 30)], "g")
    assert line.lag_since([40], 5.0) == 10  # the last commit is where a restart reads on, not the highest


def test_a_partition_is_silent_when_the_group_committed_nothing_inside_the_new_log():
    def at(when, offset, partition):
        return commits.Commit("g", "bench", partition, offset, when)

    # 0: the old end, committed again after the deletion; 1: inside the new log, but before it; 2: a commit of the new
    # topic; 3: never a commit; 4: no record, so nothing to commit.
    line = commits.Timeline([at(1, 100, 0), at(9, 100, 0), at(1, 7, 1), at(9, 5, 2)], "g")
    ends = [40, 7, 9, 6, 0]
    assert line.silent_since(ends, 5.0) == [0, 1, 3]
    assert line.lag_since(ends, 5.0) == 40 + 7 + 4 + 6 and line.lag_since(ends, 5.0, [0, 1, 3]) == 4


def test_the_old_topics_records_are_not_unexpected_and_are_checked_apart():
    body = b"".join(producer.record(746, tag, seq, 100) + b"\n" for tag, seq in
                    [("0ld00000", 0), ("0ld00000", 0), ("0ld00000", 1), (TAG, 0), (TAG, 2), (TAG, 9), ("f0re1gn0", 0)])
    snap = checker.Snapshot({"vtop/o.jsonl.gz": gzip.compress(body, mtime=0)}, {}, [])
    new, old = check_bucket.check_again(snap, 3, TAG, 4, "0ld00000")
    assert (new.gaps, new.duplicates, new.unexpected) == (1, 0, 2)  # sequence 9 and the foreign record
    assert (old.gaps, old.duplicates) == (2, 1)


class _TopicTool(_OutageTool):
    """The lab of a recreated-topic run: the old topic holds records 0 to 59, the new one 0 to 119."""

    def __init__(self, tag, logs, new_tag="", ids=("one", "two"), shown=None, old_lost=(), lag=0,
                 silent=(), **kw):
        super().__init__(tag, logs, **kw)
        self.silent = silent
        self.new_tag, self.ids, self.shown, self.old_lost, self.old_lag = new_tag, list(ids), shown, old_lost, lag
        self.still = False
        self.did = []

    def topic_id(self):
        return self.ids.pop(0)

    def topics(self, *args):
        self.did.append(args[0])

    def make_topic(self, topic):
        for _ in range(500):  # the producer is asking for the topic before it is there
            if self.fed:
                break
            REAL_SLEEP(0.01)
        self.did.append("--create" if self.fed else "--create, and no producer waits")

    @contextlib.contextmanager
    def standing_still(self):
        self.did.append("pause")
        self.still = True
        yield
        self.still = False
        self.did.append("unpause")

    def end_offsets(self):
        if self.still:
            self.did.append("ends")
        return list(self.shown) if self.still and self.shown else super().end_offsets()

    def produce(self, args, timeout):
        self.total = 120
        self.fed = args
        with open(self.produced_path, "w", encoding="utf-8") as handle:
            handle.writelines(f"{seq},0,0,1.0\n" for seq in range(120))

    def timeline(self):
        lag, silent = self.old_lag, self.silent

        class Timeline:
            @staticmethod
            def lag(ends):
                return lag

            @staticmethod
            def lag_since(ends, since, without=()):
                return ("since", sum(ends), since > 0, *without)

            @staticmethod
            def silent_since(ends, since):
                return list(silent)
        return Timeline()

    def snapshot(self, out_dir):
        lines = [producer.record(746, self.new_tag, seq, 100) for seq in range(120) if seq not in self.lost]
        lines += [producer.record(746, self.tag, seq, 100) for seq in range(60) if seq not in self.old_lost]
        body = gzip.compress(b"\n".join(lines) + b"\n", mtime=0)
        return checker.Snapshot({"vtop/o.jsonl.gz": body, "vtop/o.manifest.json": _manifest("vtop/o.jsonl.gz")}, {}, [])


def _topic_cell(tmp_path, monkeypatch, quiesce=None, recreate=True, sleep=lambda seconds: None, **tool):
    monkeypatch.setattr(run.cgroup, "Sampler", _NoSampler)
    monkeypatch.setattr(run.time, "sleep", sleep)
    monkeypatch.setattr(run, "_until", lambda predicate, seconds, interval=0.5: predicate())
    monkeypatch.setattr(run, "quiesce", quiesce or (lambda *args, **kwargs: []))
    driver = run.Runner(None, fixture.environment("r"), str(tmp_path), "")
    stub = _TopicTool(driver.tag, str(tmp_path), new_tag=driver.new_tag, **tool)
    item = plans.Planned("vtop", "strong-small", "recreated-topic", 1, {"record_size": 100},
                         {"records": 60, "rate": 1500, "new_seconds": 30, "new_log": "longer", "recreate": recreate},
                         "correctness")
    return driver._cell(item, stub, str(tmp_path)), stub


def test_the_recreated_cell_scores_the_new_topic_and_names_the_shape_of_a_loss(tmp_path, monkeypatch):
    lags = []
    out, stub = _topic_cell(tmp_path, monkeypatch, quiesce=lambda listing, running, lag, **kw: lags.append(lag()) or [])
    assert (out["records_expected"], out["gaps"], out["duplicates"], out["unexpected"]) == (120, 0, 0, 0)
    # The tool sees the new topic only once every partition is longer than the old one was.
    assert stub.did == ["--delete", "pause", "--create", "ends", "unpause"]
    facts = json_load(tmp_path / "recreated.json")
    assert facts["shown_ends"] == producer.counts(0, 120) and 0 < facts["still_seconds"] < 5
    assert lags == [("since", 120, True)]
    assert "--start" not in stub.fed and stub.fed[stub.fed.index("--tag") + 1] == stub.new_tag != stub.tag
    # The first records of each partition are gone, as they are when a position outlives its topic; one more is not of
    # that shape, and two of the old topic are reported apart.
    layout, ends = producer.layout(120), producer.counts(0, 60)
    first = {seq for seq, (part, offset) in enumerate(layout) if offset < ends[part]}
    out, _ = _topic_cell(tmp_path, monkeypatch, lost=first | {119}, old_lost=(3, 4))
    assert out["gaps"] == 61 and "60 missing records lie below the old end" in out["note"]
    assert "of the old topic 2 of 60 committed records are missing" in out["note"]
    assert json_load(tmp_path / "recreated.json")["new_id"] == "two"


def test_a_tool_that_goes_back_for_the_new_topics_first_records_has_lost_none(tmp_path, monkeypatch):
    """Clients may take 5 minutes to ask for the topic's id, longer than the quiet period: a loss is looked at twice."""
    looks, slept = [], []

    class Slow(_TopicTool):
        def snapshot(self, out_dir):
            looks.append(out_dir)
            self.lost = self.first_lost if len(looks) == 1 else self.then_lost
            return super().snapshot(out_dir)

    settled = []
    for first, then, gaps, times in ((range(9), (), 0, 2), (range(9), range(9), 9, 2), ((), range(9), 0, 1)):
        looks.clear(), slept.clear(), settled.clear()
        Slow.first_lost, Slow.then_lost = set(first), set(then)
        monkeypatch.setitem(globals(), "_TopicTool", Slow)
        out, _ = _topic_cell(tmp_path, monkeypatch, sleep=slept.append,
                             quiesce=lambda *args, **kwargs: settled.append(1) or [])
        assert (out["gaps"], len(looks), len(settled)) == (gaps, times, times)
        waited = [seconds for seconds in slept if seconds > 60]
        assert len(waited) == times - 1 and all(300 < seconds <= run.NOTICE_SECONDS for seconds in waited)


def test_a_group_that_commits_nothing_in_the_new_topic_is_counted_in_the_store(tmp_path, monkeypatch):
    """Vector and Connect read a shorter new log and commit no offset below their last one. 45 minutes of waiting for
    that commit said `not caught up` about a tool that had stored everything."""
    clock, lags = {"now": 1000.0}, []
    monkeypatch.setattr(run.time, "time", lambda: clock["now"])

    def quiesce(listing, running, lag, **kwargs):
        lags.append(lag())
        clock["now"] += run.NOTICE_SECONDS
        lags.append(lag())
        return []

    out, _ = _topic_cell(tmp_path, monkeypatch, quiesce=quiesce, silent=(0, 2))
    assert lags == [("since", 120, True), ("since", 120, True, 0, 2)]  # it has its 330 s first
    assert out["gaps"] == 0 and out["note"].startswith(
        "the group committed no offset of the new topic on partition 0, 2: counted in the store alone; topic made")
    # A tool that is at rest, with its tasks up, and has not stored a record: that is measured, not `not caught up`.
    out, _ = _topic_cell(tmp_path, monkeypatch, quiesce=quiesce, silent=(0, 2), lost={5})
    assert out["gaps"] == 1 and out["note"].startswith(recreated.SILENT)
    with pytest.raises(runner.CellRefused, match=r"^NO RESULT: not caught up: a task .* holds 119 of the 120"):
        _topic_cell(tmp_path, monkeypatch, quiesce=quiesce, silent=(0, 2), lost={5},
                    log="ERROR Task threw an uncaught exception. Task is being killed and will not recover until "
                        "manually restarted (org.apache.kafka.connect.runtime.WorkerTask)")


@pytest.mark.parametrize("tool, reason", [
    ({"ids": ("one", "one"), "recreate": False}, "NO RESULT: fault not reached: the topic is still the one it was"),
    ({"shown": (40, 3, 40), "lost": range(9)}, "NO RESULT: fault not reached: the new topic ended at 40/3/40 when"),
    ({"lag": 4}, "NO RESULT: fault not reached: the group had not committed the whole of the first topic"),
    ({"quiesce": "late"}, "NO RESULT: not caught up: no quiescence")])
def test_the_recreated_cell_never_scores_a_run_without_the_fault_or_one_that_did_not_catch_up(tmp_path, monkeypatch,
                                                                                              tool, reason):
    def late(*args, **kwargs):
        raise runner.ToolFailed("no quiescence within 45 minutes (3 objects, the group's lag 9 records)")

    with pytest.raises(runner.CellRefused, match=reason):
        _topic_cell(tmp_path, monkeypatch, **{**tool, **({"quiesce": late} if "quiesce" in tool else {})})


def test_the_lab_reads_the_topic_id_from_the_broker_and_freezes_the_tool_while_a_block_runs(tmp_path, monkeypatch):
    tool = run.Lab("p", "vtop", "c", cell="recreated-topic", vtop_image="", tap=False, logs=str(tmp_path / "l"),
                   cpus="1", memory="2g", partitions=2)
    said, asked = {"text": "Topic: bench\tTopicId: 6ouMi62ESRas_pxoRX3swg\tPartitionCount: 2\n"}, []

    def compose(*args, **kwargs):
        asked.append(args)
        return SimpleNamespace(stdout=said["text"])

    monkeypatch.setattr(tool, "compose", compose)
    assert tool.topic_id() == "6ouMi62ESRas_pxoRX3swg"
    said["text"] = "Topic: bench\n"
    assert tool.topic_id() == ""
    asked.clear()
    with pytest.raises(ValueError), tool.standing_still():
        asked.append("meanwhile")
        raise ValueError  # a tool must not stay frozen because the harness failed
    assert asked == [("pause", tool.service), "meanwhile", ("unpause", tool.service)]


def test_a_longer_variants_old_topic_is_smaller_than_one_batch_and_a_shorter_ones_new_topic_than_the_old():
    for name in ("hosted-recreated-topic", "hosted-controls", "jan-recreated-topic", "full"):
        plan = plans.load_plans(os.path.join(ARCHIVE, "plans.json"))["plans"][name]
        cell, = [cell for cell in plan["cells"] if cell["cell"] == "recreated-topic"]
        for variant in cell["variants"]:
            p = {**cell["params"], **variant}
            old = producer.counts(0, p["records"], p["partitions"])
            line = len(producer.line(746, TAG, 0, p["record_size"])) + 20  # and what a record costs in a batch
            if p["new_log"] == "longer":
                assert max(old) < 131072 // line, name
            else:
                assert p["new_log"] == "shorter" and p["rate"] * p["new_seconds"] < p["records"], name


def test_a_loss_verdict_takes_the_old_topics_records_and_names_what_a_tool_never_claimed():
    def row(gaps, old, silent=()):
        return {**dict.fromkeys(KIND.columns, "0"), "status": "ok", "gaps": str(gaps), "records_expected": "2715",
                "note": recreated.note(_seen(), 0, old, 0, silent)}

    assert recreated.old_missing(recreated.note(_seen(), 0, 31, 0)) == 31
    assert recreated.old_missing("no such words") == 0
    assert assert_no_loss.judge("vtop", None, row(0, 0))[0] == 0
    code, said = assert_no_loss.judge("vtop", None, row(0, 31))
    assert code == 1 and said.startswith("LOSS: 0 of 2715") and "of the old topic 31 of 150" in said
    assert assert_no_loss.judge("vtop", None, row(9, 0, (0, 1)))[0] == 1  # VTOP is not excused for committing nothing
    for gaps, old, silent, word in ((0, 0, (0,), "no loss"), (9, 0, (0,), "NOT ARCHIVED (measured)"),
                                    (9, 0, (), "LOSS (measured)"), (0, 31, (), "LOSS (measured)")):
        code, said = assert_no_loss.judge("vector", None, row(gaps, old, silent))
        assert code == 0 and said.startswith(word + ": ")


def _loss_run(parent, name, run_id):
    return fixture.write_run(str(parent), run_id=run_id, plan_name=name,
                             host_class="dedicated" if name.startswith("jan") else "hosted")


def test_assert_no_loss_fails_on_vtops_loss_and_on_no_result_and_prints_another_tools_loss(tmp_path, capsys):
    run_dir = _loss_run(tmp_path, "hosted-store-outage", "r1")
    assert assert_no_loss.main([run_dir]) == 0
    fixture.update_rows(run_dir, "vector", "store-outage", gaps="7")
    assert assert_no_loss.main([run_dir]) == 0
    assert "vector/acks-small/store-outage/1/1024: LOSS (measured): 7 of" in capsys.readouterr().out
    fixture.update_rows(run_dir, "vector", "store-outage", status="refused", gaps="",
                        note="NO RESULT: not caught up: lag 3")
    assert assert_no_loss.main([run_dir]) == 3
    assert "FAIL: vector/acks-small/store-outage/1/1024: NO RESULT: not caught up" in \
        capsys.readouterr().out
    fixture.update_rows(run_dir, "vtop", "store-outage", gaps="1")
    assert assert_no_loss.main([run_dir]) == 1  # a loss wins over a row with no result
    assert "FAIL: vtop/strong-small/store-outage/2/1024: LOSS: 1 of" in capsys.readouterr().out


@pytest.mark.parametrize("column", ["altered_lines", "torn_objects", "unexpected"])
def test_assert_no_loss_never_calls_a_spoilt_record_no_loss(tmp_path, capsys, column):
    run_dir = _loss_run(tmp_path, "hosted-store-outage", "r1")
    fixture.update_rows(run_dir, "vector", "store-outage", **{column: "7"})
    assert assert_no_loss.main([run_dir]) == 0
    out = capsys.readouterr().out
    assert "vector/acks-small/store-outage/1/1024: NOT WHOLE (measured): 0 of" in out
    fixture.update_rows(run_dir, "vtop", "store-outage", **{column: "3"})
    assert assert_no_loss.main([run_dir]) == 1
    out = capsys.readouterr().out
    assert "FAIL: vtop/strong-small/store-outage/1/1024: NOT WHOLE: 0 of" in out
    assert not [line for line in out.splitlines() if ": no loss:" in line and "/vtop" in line]


def test_a_vtop_row_whose_lines_were_not_compared_has_no_result(tmp_path, capsys):
    run_dir = _loss_run(tmp_path, "hosted-store-outage", "r1")
    fixture.update_rows(run_dir, "vtop", "store-outage", altered_lines="")
    assert assert_no_loss.main([run_dir]) == 3
    assert "NO RESULT: 0 of" in (said := capsys.readouterr().out) and "not counted how many altered" in said


@pytest.mark.parametrize("status, note", [("failed", "the tool died"), ("refused", "did not pass its smoke")])
def test_assert_no_loss_takes_no_failed_or_refused_row_for_a_pass(tmp_path, capsys, status, note):
    run_dir = _loss_run(tmp_path, "hosted-store-outage", "r1")
    fixture.update_rows(run_dir, "vtop", "store-outage", status=status, note=note)
    assert assert_no_loss.main([run_dir]) == 3
    assert f"NO RESULT: {status}: {note}" in capsys.readouterr().out


def test_assert_no_loss_needs_the_control_to_lose_and_the_faultless_variants_to_be_no_result(tmp_path, capsys):
    run_dir = _loss_run(tmp_path, "hosted-controls", "r1")
    assert assert_no_loss.main([run_dir]) == 1
    out = capsys.readouterr().out
    assert "the control lost nothing" in out and out.count("it had to be 'NO RESULT") == 4
    path = os.path.join(run_dir, "archive.csv")
    rows = schema.read_rows(path, KIND)
    os.remove(path)
    says = {"1024": {"gaps": "9"}, "512": {"status": "refused", "note": outage.NOT_REACHED + ": x"},
            "256": {"status": "refused", "note": outage.NOT_CAUGHT_UP + ": x"}}
    for row in rows:
        schema.append_row(path, KIND, {**row, **(says[row["record_size"]] if row["cell"] in LOSS_CELLS else {})})
    assert assert_no_loss.main([run_dir]) == 0
    # the wrong reason is not the one the variant is there for
    with open(path, encoding="utf-8") as handle:
        text = handle.read()
    with open(path, "w", encoding="utf-8") as handle:
        handle.write(text.replace(outage.NOT_CAUGHT_UP, outage.NOT_REACHED))
    assert assert_no_loss.main([run_dir]) == 1


def test_assert_no_loss_says_when_a_run_holds_nothing_to_judge(tmp_path, capsys):
    assert assert_no_loss.main([_loss_run(tmp_path, "hosted-live", "r1")]) == 3
    assert assert_no_loss.main([str(tmp_path / "missing")]) == 2
    run_dir = _loss_run(tmp_path, "hosted-store-outage", "r2")
    path = os.path.join(run_dir, "archive.csv")
    with open(path, encoding="utf-8") as handle:
        lines = handle.readlines()
    with open(path, "w", encoding="utf-8") as handle:
        handle.writelines(line for line in lines if "vtop,strong-small,store-outage,3" not in line)
    assert assert_no_loss.main([run_dir]) == 3
    assert "the run holds no such row" in capsys.readouterr().out


def test_a_controls_run_is_checked_like_any_and_never_charted(tmp_path):
    run_dir = _loss_run(tmp_path, "hosted-controls", "r1")
    assert run.check(run_dir) == 0
    with pytest.raises(schema.RunRefused, match="lossy-control, built to fail: a proof of a cell, never charted"):
        schema.load_run(run_dir, KIND)
    reg = registry.load()
    assert not set(CONTROLS) & set(reg["products"]) and not set(CONTROLS) & set(registry.family_order(reg, "archive"))


@pytest.mark.parametrize("system, base, small, changed", [
    ("vtop", "strong", "strong-small", {"  max_records: 100000000": ["  max_records: 1000",
                                                                     "  idle_poll_interval_ms: 100"]}),
    ("vtop", "strong", "age5", {"  max_batch_age_seconds: 60": ["  max_batch_age_seconds: 5"]}),
    ("vector", "acks", "acks-small", {"    batch:": ["    batch:", "      max_events: 1000"]})])
def test_a_labelled_profile_differs_from_its_base_only_in_what_its_header_says(system, base, small, changed):
    lines = _strip_comments(_read(TOOLS[system]["profiles"][base]))
    want = [new for line in lines for new in changed.get(line, [line])]
    assert _strip_comments(_read(TOOLS[system]["profiles"][small])) == want


@pytest.mark.parametrize("name, rows", [("hosted-live-age", 2), ("jan-live-age", 9)])
def test_assert_age_passes_a_run_whose_shorter_age_wrote_more_objects(tmp_path, capsys, name, rows):
    assert assert_age.main([_loss_run(tmp_path, name, "r1")]) == 0
    out = capsys.readouterr().out
    assert "ok: live" in out and out.count("sustained") == rows and "age5 wrote 90 objects, strong 9" in out


@pytest.mark.parametrize("change, reason", [
    ({"objects": "11"}, "FAIL: live-check/1/1024: age5 wrote 11 objects, strong 9"),  # it did not apply
    ({"gaps": "2"}, "2 records lost"),
    ({"objects": ""}, "it counts no objects"),
    ({"status": "refused", "note": "out of the generator's reach"}, "refused: out of the generator's reach")])
def test_assert_age_fails_when(tmp_path, capsys, change, reason):
    run_dir = _loss_run(tmp_path, "hosted-live-age", "r1")
    path = os.path.join(run_dir, "archive.csv")
    rows = schema.read_rows(path, KIND)
    os.remove(path)
    for row in rows:
        schema.append_row(path, KIND, {**row, **(change if row["profile"] == "age5" else {})})
    assert assert_age.main([run_dir]) == 1
    assert reason in capsys.readouterr().out


def test_assert_age_needs_a_pair_to_compare_and_a_run_to_read(tmp_path, capsys):
    assert assert_age.main([_loss_run(tmp_path, "hosted-live", "r2")]) == 1
    assert "no live row of vtop strong and age5 to compare" in capsys.readouterr().out
    assert assert_age.main([str(tmp_path / "missing")]) == 2


def test_the_january_age_plan_is_decembers_live_cell_with_the_shorter_age_beside_it():
    held = plans.load_plans(os.path.join(ARCHIVE, "plans.json"))["plans"]
    (_, live), (_, december) = held["jan-live-age"]["cells"], held["dec-live"]["cells"]
    assert live["params"] == {k: v for k, v in december["params"].items() if k != "live_fraction"}
    assert live["variants"] == december["variants"] and live["repetitions"] == december["repetitions"]


def test_connects_small_profile_retries_an_outage_and_writes_an_object_per_1000_records():
    base, small = (_strip_comments(_read(TOOLS["connect-lenses"]["profiles"][name]))
                   for name in ("exactly-once", "exactly-once-small"))
    assert [line.replace("'flush.count'=1000)", "'flush.count'=100000000)") for line in small
            if not re.match(r"connect\.s3\.(error\.policy|max\.retries|retry\.interval)=", line)] == base
    assert "connect.s3.error.policy=RETRY" in small and "connect.s3.max.retries=20" in small


def test_the_live_producer_goes_on_from_the_backlog_and_stops_when_it_is_told_to():
    clock = {"now": 1000.0}
    log = io.StringIO()

    def sleep(seconds):
        clock["now"] += seconds

    base = producer.counts(0, 200)
    nxt = producer.live(io.BytesIO(), log, seed=746, tag=TAG, start=200, rate=500.0, seconds=3600.0, size=100,
                        base_offsets=base, clock=lambda: clock["now"], sleep=sleep,
                        stopped=lambda: clock["now"] >= 1001.0)
    rows = [[int(field) for field in line.split(",")[:3]] for line in log.getvalue().splitlines()]
    assert 690 <= nxt <= 701 and [row[0] for row in rows] == list(range(200, nxt))
    assert [(part, offset) for _seq, part, offset in rows] == producer.layout(nxt)[200:]


# ------------------------------------------------------- the lossy control


def _varint(value):
    value = (value << 1) ^ (value >> 63)
    out = bytearray()
    while value > 0x7F:
        out.append(value & 0x7F | 0x80)
        value >>= 7
    return bytes(out + bytes([value]))


def _record_batch(base, values, attributes=0):
    body = b""
    for index, value in enumerate(values):
        key = _varint(2) + b"k1"
        record = b"\x00" + _varint(index * 7) + _varint(index) + key + _varint(len(value)) + value + b"\x00"
        body += _varint(len(record)) + record
    length = len(body) + lossy_control.BATCH_HEAD.size - 12
    head = (base, length, 0, 2, 0, attributes, len(values) - 1, 0, 0, -1, -1, -1,
            len(values))
    return lossy_control.BATCH_HEAD.pack(*head) + body


def test_the_control_reads_every_record_of_a_fetch_and_leaves_a_batch_that_is_cut_off():
    long = b"x" * 1024
    data = _record_batch(40, [b"a", long]) + _record_batch(42, [b"c"])
    assert lossy_control.records_in(data) == [(40, b"a"), (41, long), (42, b"c")]
    assert lossy_control.records_in(data[:-1]) == [(40, b"a"), (41, long)]
    with pytest.raises(lossy_control.ProtocolError, match="only uncompressed"):
        lossy_control.records_in(_record_batch(0, [b"a"], attributes=1))


def test_the_control_commits_before_it_uploads_and_does_not_try_a_failed_upload_again():
    done = []

    def upload(key, body):
        done.append(("put", key, gzip.decompress(body)))
        if len(done) > 2:
            raise ConnectionResetError("gone")
        return 200

    control = lossy_control.Control(1, 2, 5.0, lambda offsets: done.append(("commit", offsets)), upload,
                                    lambda text: None)
    control.take({0: (0, [(0, b"a"), (1, b"b"), (2, b"c")])}, now=10.0)
    assert done == [("commit", {0: 2}), ("put", "control/p0/000000000000-000000000002.jsonl.gz", b"a\nb\n")]
    control.take({0: (0, [(2, b"c"), (3, b"d")])}, now=11.0)  # offset 2 again: a batch is served from its first record
    assert done[2:] == [("commit", {0: 4}), ("put", "control/p0/000000000002-000000000004.jsonl.gz", b"c\nd\n")]
    assert control.lost == 2
    control.take({0: (0, [])}, now=99.0)
    assert len(done) == 4  # the lost records are not tried again
    control.take({0: (0, [(4, b"e")])}, now=100.0)
    control.take({0: (0, [])}, now=105.0)  # an idle tail goes after the linger
    assert done[4] == ("commit", {0: 5})


# ----------------------------------------------------------- kill points


def test_every_tool_meets_the_same_kill_schedule_for_a_cell_and_repetition():
    for cell in ("crash-K1", "crash-K2", "crash-K3"):
        runs = [plans.Planned(system, profile, cell, 2, {"record_size": 1024},
                              {"kill_seed": 746, "kills_per_run": 3}, "correctness")
                for system in KIND.profiles for profile in KIND.profiles[system]
                if not KIND.forbidden(system, profile, cell)]
        schedules = {tuple(run.kill_points(item)) for item in runs}
        assert len(schedules) == 1 and len(next(iter(schedules))) == 3
    assert run.kill_points(plans.Planned("vtop", "strong", "drain", 1, {"record_size": 1024}, {}, "performance")) == []


# ------------------------------------ configuration rules and the lab files


def test_tools_json_is_the_one_list_of_tools_and_every_profile_has_a_committed_config():
    assert {s: tuple(v["profiles"]) for s, v in {**TOOLS, **CONTROLS}.items()} == KIND.profiles == {
        "connect-lenses": ("exactly-once", "exactly-once-small"),
        "vtop": ("strong", "verify-off", "verify-readback", "strong-small", "age5"),
        "vector": ("acks", "disk-buffer", "acks-small"), "lossy-control": ("commit-first",)}
    assert KIND.controls == tuple(CONTROLS) == ("lossy-control",)
    for spec in {**TOOLS, **CONTROLS}.values():
        compose_service = spec["service"]
        assert re.search(rf"(?m)^  {re.escape(compose_service)}:\s*$", _read("benchmarks/archive_compare/compose.yml"))
        for rel in list(spec["profiles"].values()) + list((spec.get("extra_configs") or {}).values()):
            assert os.path.isfile(os.path.join(lab.REPO, rel)), rel
        assert spec["telemetry"] and spec["group"]


def test_a_profile_added_to_tools_json_is_run_without_a_change_to_run_py(tmp_path):
    path = tmp_path / "tools.json"
    data = json.load(open(os.path.join(ARCHIVE, "tools.json"), encoding="utf-8"))  # noqa: SIM115
    data["systems"]["vector"]["profiles"]["acks-small-batch"] = data["systems"]["vector"]["profiles"]["acks"]
    path.write_text(json.dumps(data))
    from archive_compare import kind as kind_module

    assert tuple(kind_module.load_tools(str(path))["vector"]["profiles"])[-1] == "acks-small-batch"


def test_every_tool_config_states_its_telemetry_setting_and_turns_it_off():
    for system in TOOLS:
        for rel in run.CONFIGS[system].values():
            assert re.search(r"(?m)^#\s*telemetry:", _read(rel)), f"{rel} does not state its telemetry setting"
    for rel in run.CONFIGS["vector"].values():
        assert re.search(r"(?m)^api:\s*\n\s+enabled:\s*false", _read(rel))
    assert 'OTEL_SDK_DISABLED: "true"' in _read("benchmarks/archive_compare/compose.yml")


def test_compose_limits_are_identical_within_a_limit_class():
    limits = lab.compose_limits(_read("benchmarks/archive_compare/compose.yml"))
    tools = {spec["service"]: limits.get(spec["service"]) for spec in {**TOOLS, **CONTROLS}.values()}
    assert all(tools.values()), f"every tool declares limits: {tools}"
    assert len({tuple(sorted(v.items())) for v in tools.values()}) == 1, tools
    one = next(iter(tools.values()))
    assert set(one) == {"cpus", "mem_limit", "memswap_limit"} and one["mem_limit"] == one["memswap_limit"]
    assert "${TOOL_CPUS:-2}" == one["cpus"] and "${TOOL_MEMORY:-2g}" == one["mem_limit"]  # the class of #746
    assert "-Xmx1g" in _read("benchmarks/archive_compare/compose.yml")  # Connect's JVM heap, recorded in the CSV


def test_pins_match_products_toml():
    reg = registry.load()
    text = _read("benchmarks/archive_compare/compose.yml")
    assert f"image: {registry.product(reg, 'vector')['image']}\n" in text
    kafka = registry.product(reg, "kafka")["image"]
    assert run.KAFKA_IMAGE == kafka and kafka in text
    assert lab.MINIO_IMAGE in text and lab.HARNESS_IMAGE in text
    for image in re.findall(r"(?m)^\s+image:\s*(\S+)", text):
        assert "@sha256:" in image or image.startswith(
            ("${VTOP_IMAGE", "${KAFKA_IMAGE", "vtop-minio:", "${HARNESS_IMAGE", "vtop-connect-lenses:")), image
    # The Connect runtime is the source's image, and the connector is the registry's release, by hash.
    docker = _read(TOOLS["connect-lenses"]["dockerfile"])
    lenses = registry.product(reg, "connect-lenses")
    assert f"FROM {lenses['image']}" in docker
    assert all("@sha256:" in line for line in docker.splitlines() if line.startswith("FROM "))  # every base by digest
    assert f"--checksum=sha256:{lenses['archive_sha256']}" in docker and lenses["archive_url"] in docker
    assert TOOLS["connect-lenses"]["image_tag"] == f"vtop-connect-lenses:{lenses['version']}"


def test_the_three_tools_are_given_the_same_object_normalisation():
    vtop = _read(TOOLS["vtop"]["profiles"]["strong"])
    connect = _read(TOOLS["connect-lenses"]["profiles"]["exactly-once"])
    for rel in TOOLS["vector"]["profiles"].values():
        vector = _read(rel)
        assert "max_bytes: 33554432" in vector and "timeout_secs: 60" in vector and "compression: gzip" in vector
        assert "codec: raw_message" in vector and "method: newline_delimited" in vector
        assert "concurrency: adaptive" in vector and "group_id: vector-bench" in vector
    assert "max_bytes: 33554432" in vtop and "max_batch_age_seconds: 60" in vtop and "max_concurrent_batches: 8" in vtop
    assert re.search(r"type: gzip\s*\n\s*level: 6", vtop)
    assert "'flush.size'=33554432,'flush.interval'=60" in connect and "compression.codec=GZIP" in connect
    assert "tasks.max=3" in connect and "STOREAS `JSON`" in connect


def test_each_tools_commit_rule_setting_is_the_one_the_profile_names():
    vtop = _read(TOOLS["vtop"]["profiles"]["strong"])
    off = _read(TOOLS["vtop"]["profiles"]["verify-off"])
    assert "enable_auto_commit: false" in vtop and "require_strong_verification: true" in vtop
    assert "consumer_group: vtop-bench" in vtop and 'topic_include_regex: "^bench$"' in vtop
    assert "require_strong_verification: false" in off and "algorithm: none" in off
    assert "enable_auto_commit: false" in off
    readback = _read(TOOLS["vtop"]["profiles"]["verify-readback"])
    assert re.search(r"(?m)^checksum:\s*\n\s+algorithm: blake3\s*$", readback)
    assert re.search(r"(?m)^\s+require_strong_verification: true\s*$", readback)
    assert re.search(r"(?m)^\s+enable_auto_commit: false\s*$", readback)
    acks = _read(TOOLS["vector"]["profiles"]["acks"])
    disk = _read(TOOLS["vector"]["profiles"]["disk-buffer"])
    assert re.search(r"acknowledgements:\s*\n\s+enabled: true", acks) and "when_full: block" in acks
    assert re.search(r"buffer:\s*\n\s+type: memory", acks) and re.search(r"buffer:\s*\n\s+type: disk", disk)
    connect = _read(TOOLS["connect-lenses"]["profiles"]["exactly-once"])
    assert "connect.s3.exactly.once.enable=true" in connect
    worker = _read(TOOLS["connect-lenses"]["extra_configs"]["worker"])
    assert "schemas.enable=false" in worker and "plugin.path=/opt/connectors" in worker


def test_the_licence_recorded_for_vtop_is_agpl():
    reg = registry.load()
    # AGPL from v0.12.0-rc.2; the v0.11.x commits the committed runs measured are MIT (review of #958).
    assert registry.product(reg, "vtop")["licence"] == "AGPL-3.0-only (MIT through v0.12.0-rc.1)"
    for rel in ("benchmarks/archive_compare/README.md",):
        assert "Apache-2.0" not in re.findall(r"(?m)^.*VTOP.*Apache-2\.0.*$", _read(rel)), rel
    assert re.search(r"VTOP[^\n]*\bAGPL-3\.0-only\b", _read("benchmarks/archive_compare/README.md"))


def test_the_archive_package_names_no_tooling_that_wrote_it():
    for directory, _dirs, files in os.walk(ARCHIVE):
        if "results" in directory:
            continue
        for name in files:
            if name.endswith((".py", ".md", ".yml", ".yaml", ".json", ".properties", "Dockerfile")):
                with open(os.path.join(directory, name), encoding="utf-8") as handle:
                    text = handle.read()
                assert not re.search(r"(?i)claude|codex|co-authored|generated with", text), name
    assert not re.search(r"(?i)claude|codex|co-authored|generated with", _read(".github/workflows/archive-compare.yml"))


# ---------------------------------------------- plans and durations


@pytest.mark.parametrize("name", PLANS)
def test_every_shipped_plan_is_one_the_kind_can_run_and_names_committed_configs(name):
    plan = plans.select(plans.load_plans(os.path.join(ARCHIVE, "plans.json")), name)
    plans.check_plan(plan, KIND)
    run.check_hosted(plan)
    for item in plans.schedule(plan, KIND):
        assert os.path.isfile(run.require_config(item.system, item.profile))


def test_hosted_plans_hold_correctness_cells_only_and_a_hosted_plan_with_a_performance_cell_is_refused():
    for name in ("hosted", *WORKFLOW_PLANS):
        plan = plans.select(plans.load_plans(os.path.join(ARCHIVE, "plans.json")), name)
        assert {KIND.cells[c["cell"]] for c in plan["cells"]} == {"correctness"}
    plan = plans.select(plans.load_plans(os.path.join(ARCHIVE, "plans.json")), "full")
    plan["host_class"] = "hosted"
    with pytest.raises(plans.PlanRefused, match="drain, live on a hosted host class"):
        run.check_hosted(plan)


def test_durations_are_plan_settings_a_smoke_is_minutes_and_the_full_live_cell_names_its_seconds():
    loaded = plans.load_plans(os.path.join(ARCHIVE, "plans.json"))
    smoke, full = (plans.select(loaded, n) for n in ("smoke", "full"))
    assert plans.projected_hours(smoke, KIND) < 1.0
    # every plan the workflow offers fits one hosted job (6 hours is GitHub's limit) with the image builds
    for name in WORKFLOW_PLANS:
        assert plans.projected_hours(plans.select(loaded, name), KIND) < 4.5, name
    live = next(c for c in full["cells"] if c["cell"] == "live")
    assert live["params"]["warmup_seconds"] == 120 and live["params"]["measure_seconds"] == 600
    assert live["params"]["live_fraction"] == 0.5
    # a plan states how long each run is expected to take; the live run's own seconds are inside that estimate
    assert live["minutes_per_run"] * 60 >= live["params"]["warmup_seconds"] + live["params"]["measure_seconds"]


def test_the_smoke_cell_checks_every_record_and_the_crash_cell_of_the_smoke_plan_fires_its_trigger():
    smoke = plans.select(plans.load_plans(os.path.join(ARCHIVE, "plans.json")), "smoke")
    by_cell = {c["cell"]: c for c in smoke["cells"]}
    assert by_cell["smoke"]["variants"][0]["records"] >= 1000
    crash = by_cell["crash-K2"]
    assert crash["params"]["kills_per_run"] == 1 and crash["params"]["n_range"][1] <= 3


# ------------------------------------ shared #744 tests, archive kind


def test_a_partial_or_truncated_archive_run_is_refused(tmp_path):
    run_dir = fixture.write_run(str(tmp_path))
    rows, env = schema.load_run(run_dir, KIND)
    assert len(rows) == len(plans.expected_keys(env["plan"], KIND))
    path = os.path.join(run_dir, "archive.csv")
    with open(path) as handle:
        lines = handle.readlines()
    with open(path, "w") as handle:
        handle.writelines(lines[:-3])
    with pytest.raises(schema.RunRefused, match="expected rows are missing"):
        schema.load_run(run_dir, KIND)


def test_a_smoke_row_with_a_gap_is_not_ok():
    row = {c: "" for c in KIND.columns}
    row.update({"status": "ok", "cell": "smoke", "records_expected": "10", "records_present": "9", "gaps": "1",
                "duplicates": "0", "torn_objects": "0", "orphan_objects": "0", "unexpected": "0"})
    assert any("not ok" in problem for problem in KIND.check_row(row))
    row["gaps"] = "0"
    assert KIND.check_row(row) == []


def test_nothing_is_timed_or_crashed_for_a_system_whose_smoke_did_not_pass(tmp_path):
    env = fixture.environment("r")
    driver = run.Runner(None, env, str(tmp_path), "")
    item = plans.Planned("vector", "acks", "drain", 1, {"record_size": 1024}, {"records": 10}, "performance")
    assert driver.smoke_failed(item) is None  # no smoke yet in this run
    row = runner.base_row(env, item._replace(cell="smoke", metric_class="correctness"), system_version="x",
                          image_digest="x", config_sha256="x")
    row.update({"status": "failed", "note": "smoke: 3 gaps", "started_at": "t", "wall_seconds": "1"})
    schema.append_row(os.path.join(str(tmp_path), "archive.csv"), KIND, row)
    assert "did not pass its smoke" in driver.smoke_failed(item)
    assert driver.smoke_failed(item._replace(system="vtop", profile="strong")) is None
    assert driver.smoke_failed(item._replace(cell="smoke")) is None
    with pytest.raises(runner.CellRefused, match="did not pass its smoke"):
        driver.execute(item)


def test_a_tool_whose_documented_best_config_cannot_be_written_is_a_refused_row_not_a_weaker_one(monkeypatch):
    monkeypatch.setitem(run.CONFIGS, "vector", {"acks": TOOLS["vector"]["profiles"]["acks"]})
    with pytest.raises(runner.CellRefused, match="no weaker configuration is substituted"):
        run.require_config("vector", "disk-buffer")


def test_every_archive_system_is_registered_for_use_case_a():
    reg = registry.load()
    for system in TOOLS:
        registry.require_runnable(reg, system, private=False, use_case="a")
    assert registry.family_order(reg, "archive")[:3] == ["connect-lenses", "vtop", "vector"]


def test_the_environment_block_records_the_extra_configs_and_deviations():
    hashes = run.extra_config_hashes(["connect-lenses", "vtop"])
    assert set(hashes) == {"connect-lenses"} and set(hashes["connect-lenses"]) == {"worker"}
    assert hashes["connect-lenses"]["worker"] == schema.sha256_text(
        _read(TOOLS["connect-lenses"]["extra_configs"]["worker"]))
    paths = run.config_paths(["connect-lenses"])
    assert TOOLS["connect-lenses"]["dockerfile"] in paths and "benchmarks/archive_compare/compose.yml" in paths
    assert any("Connect" in d and "orphan" in d for d in run.DEVIATIONS)


# --------------------------------------------- the disk buffer's evidence, and how a tool ended


def _buffer(target, writer_next, reader_last):
    folder = os.path.join(target, "v2", "s3")
    os.makedirs(folder)
    with open(os.path.join(folder, "buffer.db"), "wb") as handle:
        handle.write(evidence.LEDGER.pack(writer_next, 0, 0, reader_last))
    with open(os.path.join(folder, "buffer-data-0.dat"), "wb") as handle:
        handle.write(b"events" * 100)


def _kept(logs, lost, reader_last=60, known=True):
    keeper = evidence.Keeper(str(logs))
    keeper.at_kill(lambda target: _buffer(target, 101, 20), ["vector/a.log.gz"])
    keeper.at_kill(lambda target: _buffer(target, 101, reader_last),
                   ["vector/a.log.gz", "vector/b.log.gz" if known else "vector/gone.log.gz"])
    objects = {f"vector/{name}.log.gz": gzip.compress(b"\n".join(
        producer.record(746, TAG, seq, 100) for seq in seqs) + b"\n", mtime=0)
        for name, seqs in (("a", range(20)), ("b", range(20, 50)), ("c", range(60, 100)))}
    kills_seen = keeper.finish(checker.Snapshot(objects, {}, []), TAG, lost)
    evidence.write_missing(str(logs), TAG, frozenset(range(50, 60)) if lost else frozenset())
    return kills_seen


def test_a_ledger_ahead_of_the_store_is_named_and_only_a_losing_run_keeps_the_buffer(tmp_path):
    logs = tmp_path / "logs" / "vector-disk-buffer-crash-K2-1-1024"
    logs.mkdir(parents=True)
    first, second = _kept(logs, lost=True)
    assert (first["lines"], first["beyond"]) == (20, 0)
    assert (second["lines"], second["beyond"], second["ledger"]["writer_next_record"]) == (50, 10, 101)
    held = sorted(os.path.basename(path) for path in (str(p) for p in logs.rglob("*")) if os.path.isfile(path))
    assert held == ["buffer-data-0.dat.gz"] * 2 + ["buffer.db"] * 2 + ["buffer.json", "missing.json"]
    assert json_load(logs / "missing.json")["missing"] == list(range(50, 60))
    out = io.StringIO()
    assert evidence.show(str(tmp_path), out) == 0
    assert "10 records lost; the ledger was ahead of the store at kill 2" in out.getvalue()
    # The same directory again, now a run that lost nothing: the files of the attempt before it are gone.
    assert _kept(logs, lost=False, reader_last=50)[1]["beyond"] == 0
    held = sorted(os.path.basename(path) for path in (str(p) for p in logs.rglob("*")) if os.path.isfile(path))
    assert held == ["buffer.db"] * 2 + ["buffer.json"]
    out = io.StringIO()
    evidence.show(str(tmp_path), out)
    assert "0 records lost; at no kill was the ledger seen ahead" in out.getvalue()


def test_an_object_the_snapshot_lacks_or_a_missing_ledger_gives_no_verdict(tmp_path):
    assert _kept(tmp_path, lost=True, known=False)[1]["beyond"] is None
    assert evidence.read_ledger(str(tmp_path / "nothing")) is None
    assert evidence.show(str(tmp_path / "nothing"), io.StringIO()) == 1


def test_only_a_kill_run_with_the_disk_buffer_logs_and_keeps_it():
    kept = evidence.buffer_of("vector", "disk-buffer", "crash-K2")
    config = _read(TOOLS["vector"]["profiles"]["disk-buffer"])
    assert kept.path == re.search(r"^data_dir: (\S+)$", config, re.M)[1] + "/buffer"
    assert kept.env == {"VECTOR_LOG": "info,vector_buffers=debug"}
    for other in (("vector", "acks", "crash-K2"), ("vector", "disk-buffer", "drain"), ("vtop", "strong", "crash-K2")):
        assert evidence.buffer_of(*other) is None
    assert "VECTOR_LOG: ${VECTOR_LOG:-info}" in _read("benchmarks/archive_compare/compose.yml")
    plan = plans.load_plans(os.path.join(ARCHIVE, "plans.json"))["plans"]
    def k2(name):
        return next(cell for cell in plan[name]["cells"] if cell["cell"] == "crash-K2")
    assert k2("hosted-disk-buffer")["repetitions"] == 10
    for part in ("params", "variants"):  # the kills of the run that lost
        assert k2("hosted-disk-buffer")[part] == k2("hosted-store-kills")[part]


@pytest.mark.parametrize("fails", [None, runner.ToolFailed, runner.CellRefused])
def test_every_row_says_how_the_tool_ended_and_whether_memory_killed_it(tmp_path, monkeypatch, fails):
    states = [{"running": False, "exit_code": 137, "error": "", "oom_killed": True},
              {"running": fails is None, "exit_code": 137 if fails else 0, "error": "", "oom_killed": False}]
    monkeypatch.setattr(lab, "container_exit", lambda name: states.pop(0))
    monkeypatch.setattr(run.Lab, "container", lambda self: "c")
    for name in ("down", "up_base"):
        monkeypatch.setattr(run.Lab, name, lambda self: None)
    monkeypatch.setattr(run.Lab, "save_logs", lambda self, out_dir: None)
    driver = run.Runner(SimpleNamespace(tool_cpus="1", tool_memory="2g"), fixture.environment("r"), str(tmp_path), "")
    monkeypatch.setattr(driver, "ensure_images", lambda system: None)
    monkeypatch.setattr(driver, "smoke_failed", lambda item: None)

    def cell(item, tool, logs):
        assert tool.env["VECTOR_LOG"] == "info,vector_buffers=debug"
        tool.end_of_life()  # what a kill cell asks before it restarts the tool
        if fails:
            raise fails("no quiescence")
        return {"note": "2 of 3 planned kills"}

    monkeypatch.setattr(driver, "_cell", cell)
    item = plans.Planned("vector", "disk-buffer", "crash-K2", 1, {"record_size": 1024}, {}, "correctness")
    if fails:
        with pytest.raises(fails, match="no quiescence; tool at the end: exit code 137, killed for memory 1x"):
            driver.execute(item)
    else:
        assert driver.execute(item)["note"] == ("2 of 3 planned kills; tool at the end: running, killed for memory 1x")


# --------------------------------------------------- resume (review of #906-#908)


def _args(**kw):
    import argparse

    base = dict(plan=None, smoke=False, tools=None, host_class=None)
    base.update(kw)
    return argparse.Namespace(**base)


def test_a_resume_continues_the_recorded_plan_and_a_disagreeing_argument_is_refused():
    plan = plans.select(plans.load_plans(os.path.join(ARCHIVE, "plans.json")), "hosted")
    plan["systems"] = ["vtop"]
    recorded = {"plan": plan}
    assert run.plan_for(_args(), recorded)["systems"] == ["vtop"]
    assert run.plan_for(_args(plan="hosted", tools="vtop"), recorded)["name"] == "hosted"
    with pytest.raises(plans.PlanRefused, match="cannot resume with --plan full"):
        run.plan_for(_args(plan="full"), recorded)
    with pytest.raises(plans.PlanRefused, match="--tools vector"):
        run.plan_for(_args(tools="vector"), recorded)
    fresh = run.plan_for(_args(smoke=True, tools="vtop,vector", host_class="hosted"), None)
    assert fresh["systems"] == ["vector", "vtop"] or set(fresh["systems"]) == {"vtop", "vector"}
    assert fresh["host_class"] == "hosted" and fresh["name"] == "smoke"


def test_the_run_directory_and_cli_shape_match_the_sibling_harnesses():
    # the same flags as spool_compare and link_compare: one muscle memory for the three harnesses
    import inspect

    source = inspect.getsource(run.main)
    for flag in ("--plan", "--smoke", "--tools", "--host-class", "--run-id", "--resume", "--budget-minutes",
                 "--cooldown-seconds", "--max-hours", "--tool-cpus", "--tool-memory", "--private", "--dry-run",
                 "--check", "--results", "--no-disk-probe", "--rebuild", "--plans"):
        assert f'"{flag}"' in source, flag


def test_the_checker_reads_the_whole_bucket_a_runs_one_tool_in_a_fresh_one():
    assert "store.snapshot_commands(\"\", BUCKET, \"\", inner)" in open(os.path.join(ARCHIVE, "run.py")).read()
    assert kills.KILLS_COLUMNS[0] == "run_id"


@pytest.mark.parametrize("name", ["smoke", "hosted", "hosted-store-kills", "full", "jan-kafka-correct"])
def test_every_put_trigger_is_reachable_by_the_tool_that_makes_the_fewest_puts(name):
    # Vector writes one object per 32 MiB, or per 60 s of an idle tail, from all three partitions together: the
    # fewest PUTs of the three tools. A life holding `remaining` bytes makes at most remaining/32 MiB + 1 PUTs, and a
    # kill at the Nth PUT (K1: before it, K2: after it) uses up N-1 (N) whole objects. If the Nth PUT cannot happen the
    # trigger never fires, and the first one failing makes the whole run a failed row (review of #908 found this
    # for the spool comparison).
    object_bytes = 32 * 2**20
    plan = plans.select(plans.load_plans(os.path.join(ARCHIVE, "plans.json")), name)
    for cell in plan["cells"]:
        if cell["cell"] not in ("crash-K1", "crash-K2"):
            continue
        params, kind = cell["params"], cell["cell"].split("-")[1]
        for variant in cell["variants"]:
            for repetition in range(1, cell["repetitions"] + 1):
                remaining = variant["records"] * variant["record_size"]
                for point in kills.schedule(params["kill_seed"], kind, repetition, params["kills_per_run"],
                                            n_range=tuple(params["n_range"])):
                    assert remaining // object_bytes + 1 >= point.n, (name, cell["cell"], repetition, point)
                    remaining = max(remaining - (point.n - 1 if kind == "K1" else point.n) * object_bytes, 0)


def test_every_run_checks_its_images_first_so_a_pruned_image_is_rebuilt_not_a_failed_run(monkeypatch, tmp_path):
    seen = []
    monkeypatch.setattr(run.lab, "ensure_vtop_image", lambda rebuild: seen.append("vtop") or "vtop-compare:x")
    monkeypatch.setattr(run.lab, "ensure_minio_image", lambda: seen.append("minio"))
    monkeypatch.setattr(run.lab, "ensure_image", lambda ref: seen.append(ref.split("@")[0]))
    built = []
    monkeypatch.setattr(run.lab, "sh", lambda args, **kw: built.append(args[:3]) or type(
        "R", (), {"returncode": 1, "stdout": "", "stderr": ""})())
    driver = run.Runner(None, fixture.environment("r"), str(tmp_path), "")
    driver.ensure_images("connect-lenses")
    assert "minio" in seen and any(ref.startswith("apache/kafka") for ref in seen)
    assert any(args[:2] == ["docker", "build"] for args in built)  # the inspect said it is gone, so it is built
    seen.clear()
    driver.ensure_images("vtop")
    assert seen[0] == "vtop"


def test_no_tool_makes_a_bucket_put_the_tap_would_count_as_the_first_put():
    # VTOP's `create_bucket: true` sent `PUT /bench/` (answered 409) as PUT number 1, so a K2 trigger at N=1
    # never saw a successful Nth PUT. The lab makes the bucket; the tools are told not to. The tap now counts object
    # PUTs only (#748, test_compare_common), so this is belt and braces.
    for rel in TOOLS["vtop"]["profiles"].values():
        assert re.search(r"(?m)^  create_bucket: false\s*$", _read(rel)), rel
    assert "mc mb --ignore-existing" in open(os.path.join(ARCHIVE, "run.py")).read()


def test_a_scaled_down_plan_file_can_be_named_and_is_checked_like_a_shipped_one(tmp_path):
    shipped = json_load(os.path.join(ARCHIVE, "plans.json"))
    small = {"kind": "archive", "plan_version": 1, "plans": {"mini": dict(shipped["plans"]["smoke"])}}
    path = tmp_path / "mini.json"
    path.write_text(json.dumps(small))
    plan = run.plan_for(_args(plan="mini", plans=str(path)), None)
    assert plan["name"] == "mini"
    plans.check_plan(plan, KIND)


def json_load(path):
    with open(path, encoding="utf-8") as handle:
        return json.load(handle)


def test_the_measured_window_starts_after_the_warmup_of_the_producers_first_record_and_lasts_the_measure_time():
    produced = [(i, i % 3, i // 3, 1000.0 + i * 0.1) for i in range(500)]  # 10 records a second for 50 s
    window = run.measured_window(produced, warmup=10.0, measure=30.0)
    assert window[0][3] >= 1010.0 and window[-1][3] < 1040.0
    assert len(window) == 300 and len(window) / 30.0 == 10.0  # the achieved rate is the offered one, not inflated
    assert run.measured_window([], 10.0, 30.0) == []
