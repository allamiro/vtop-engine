"""What is kept of a row once its bucket is deleted (`compare_common.row_evidence`): enough to count it again, the ids
that are missing or repeated, and what each kill came after. No Docker."""
from __future__ import annotations

import csv
import gzip
import hashlib
import itertools
import json
import os
import random
from types import SimpleNamespace

import pytest

from archive_compare import check_bucket, producer
from archive_compare import run as archive_run
from compare_common import checker, docker_api, environment, kills, kinds, lab, row_evidence, runner, schema
from compare_common import plan as plans
from link_compare import run as link_run
from link_compare.kind import judge_readback
from spool_compare import generator
from spool_compare import run as spool_run
from tests.test_compare_capacity import FIXTURES, RUNNERS

TAG, OLD = "abcd1234", "ffff0000"
COUNTED = ("records_expected", "records_present", "gaps", "duplicates", "torn_objects", "orphan_objects", "unexpected")


def _body(numbers, tag=TAG, compress=True):
    text = b"".join(b'{"id":"%s"}\n' % checker.make_id(tag, number).encode() for number in numbers)
    return gzip.compress(text, mtime=0) if compress else text


def _manifest(key, source="kafka"):
    return json.dumps({"source_type": source, "object": {"uri": f"s3://bench/{key}"}}).encode()


def _columns(result):
    return dict(zip(COUNTED, (result.expected, result.present_unique, result.gaps, result.duplicates,
                              result.torn_objects, result.orphan_objects, result.unexpected)))


def _keep(where, snapshot, result, **kw):
    kw = {"tag": TAG, "is_metadata": check_bucket.is_metadata, "is_orphan": check_bucket.is_orphan, **kw}
    return row_evidence.write_ids(str(where), snapshot, result, **kw)


def _bucket(rng, expected):
    """A bucket with everything that can be wrong in one."""
    objects, modified = {}, {}
    for index in range(rng.randint(0, 8)):
        kind = rng.choice(["whole", "whole", "loose", "plain", "torn", "cut", "orphan", "other", "old"])
        numbers = [rng.randrange(expected + 3) for _ in range(rng.randint(1, 12))] if rng.random() < 0.5 else \
            list(range(index, min(index + 9, expected)))
        key, body = f"v/{index}.gz", _body(numbers)
        if kind == "plain":
            body = _body(numbers, compress=False)
        elif kind == "torn":
            body = body[:-4]
        elif kind == "cut":
            body = _body(numbers, compress=False)[:-6]
        elif kind == "orphan":
            key = f"v/.temp-upload/{index}"
        elif kind in ("other", "old"):
            body = _body(numbers, tag=OLD if kind == "old" else "eeee0000")
        objects[key], modified[key] = body, float(index)
        if kind == "whole" or (kind in ("torn", "other", "old") and index % 2):
            objects[key + ".manifest.json"], modified[key + ".manifest.json"] = _manifest(key), index + 0.5
    return checker.Snapshot(objects, modified, ["v/x"] * rng.randint(0, 1))


def _finished(snapshot):
    """(the objects that a manifest names and those that hold no records, the rest)."""
    named = check_bucket.manifest_names(snapshot)
    loose = {key: body for key, body in snapshot.objects.items() if key not in named
             and not check_bucket.is_metadata(key) and not check_bucket.is_orphan(key)}
    return snapshot._replace(objects={k: v for k, v in snapshot.objects.items() if k not in loose}), loose


@pytest.mark.parametrize("manifests, named_only", [(False, False), (True, False), (True, True)])
def test_a_row_counted_again_from_its_evidence_gives_the_harnesss_own_counts(tmp_path, manifests, named_only):
    rng = random.Random(746)
    some_unnamed = 0
    seen = {name: 0 for name in COUNTED}
    for turn in range(300):
        expected = rng.randint(1, 40)
        snapshot = _bucket(rng, expected)
        judged = _finished(snapshot)[0] if named_only else snapshot
        result, old = check_bucket.check_again(judged, expected, TAG, 60, OLD)
        kept = _keep(tmp_path / str(turn), snapshot, result, manifests=manifests, named_only=named_only,
                          ignore=(OLD,))
        path = tmp_path / str(turn) / row_evidence.STORED
        assert kept.sha256 == hashlib.sha256(path.read_bytes()).hexdigest()
        unnamed = None
        if manifests:
            named, loose = _finished(snapshot)
            unnamed = check_bucket.only_in(loose, check_bucket.check(named, expected, TAG).missing, TAG)
            some_unnamed += unnamed
        assert kept.unnamed_only == unnamed
        assert row_evidence.recount(str(path)) == {**_columns(result), "unnamed_only": unnamed,
                                                           "altered_lines": None}, turn
        for name, value in _columns(result).items():
            seen[name] += value
    assert all(seen.values()) and bool(some_unnamed) == manifests, seen  # each kind of finding was there


def test_the_evidence_names_every_object_and_what_vouches_for_it(tmp_path):
    objects = {"a.gz": _body([0, 1, 2, 9, 1]), "b.gz": _body([3]), "a.manifest.json": _manifest("vtop/a.gz", "file"),
               "bad.manifest.json": b"{", "a.receipt.json": b"{}"}
    snapshot = checker.Snapshot(objects, {"a.gz": 5.0}, ["c.gz"])
    result = check_bucket.check(snapshot, 10, TAG)
    _keep(tmp_path, snapshot, result, manifests=True, prefix="vtop")
    head, *lines = row_evidence.read(str(tmp_path / row_evidence.STORED))
    assert (head["tag"], head["expected"], head["objects"], head["of"]) == (TAG, 10, 6, "ids")
    by_key = {line["key"]: line for line in lines}
    assert set(by_key) == {*objects, "c.gz"}
    a = by_key["a.gz"]
    assert (a["named"], a["torn"], a["modified"], a["bytes"]) == (True, False, 5.0, len(objects["a.gz"]))
    assert a["sha256"] == hashlib.sha256(objects["a.gz"]).hexdigest()
    assert list(row_evidence.numbers(a["ids"][TAG])) == [0, 1, 2, 9, 1]  # in the order they are stored
    assert by_key["b.gz"]["named"] is False and by_key["c.gz"]["what"] == "incomplete"
    assert (by_key["a.manifest.json"]["names"], by_key["a.manifest.json"]["source_type"]) == ("a.gz", "file")
    assert by_key["bad.manifest.json"]["unreadable"] is True
    _keep(tmp_path, snapshot, result)  # a tool without manifests: nothing could name an object
    assert {line["named"] for line in row_evidence.read(str(tmp_path / row_evidence.STORED))
            if line.get("what") == "data"} == {None}


def test_a_full_size_row_is_far_below_what_the_money_guard_counts(tmp_path):
    rng = random.Random(1)
    shuffled = list(range(300_000))  # as many as a Kafka crash run has, in the worst order
    rng.shuffle(shuffled)
    snapshot = checker.Snapshot({"a.gz": _body(shuffled), "b.gz": _body(range(300_000))}, {}, [])
    _keep(tmp_path, snapshot, check_bucket.check(snapshot, 300_000, TAG))
    assert os.path.getsize(tmp_path / row_evidence.STORED) < 0.25 * row_evidence.SIZE_LIMIT_MIB * 2**20
    assert row_evidence.why_large(str(tmp_path), ["none"]) is None
    folder = tmp_path / "logs" / "row"
    folder.mkdir(parents=True)
    (folder / row_evidence.STORED).write_bytes(b"x" * (row_evidence.SIZE_LIMIT_MIB * 2**20 + 1))
    assert "more than the 8 counted" in row_evidence.why_large(str(tmp_path), ["row"])


# ------------------------------------------------------------- whole files


def _files():
    sent = {name: (len(body), hashlib.sha256(body).hexdigest()) for name, body in
            {"one.bin": b"1", "two.bin": b"22", "three.bin": b"333"}.items()}
    objects = [("p/one.bin", *sent["one.bin"], b""), ("p/copy-one.bin", *sent["one.bin"], b""),
               ("p/two.bin", 2, "0" * 64, b""), ("p/strange", 9, "1" * 64, b""),
               ("p/one.bin.manifest.json", 5, "2" * 64, _manifest("p/one.bin", "file"))]
    return sent, objects


def test_whole_files_are_counted_again_as_each_kind_counts_them(tmp_path):
    sent, objects = _files()
    row_evidence.write_files(str(tmp_path / "link"), sent, objects, by_key=True)
    judged = judge_readback(sent, [one[:3] for one in objects])
    assert row_evidence.recount(str(tmp_path / "link" / row_evidence.STORED)) == {
        name: getattr(judged, name) for name in row_evidence.FILE_COUNTS}
    assert (judged.objects_mismatched, judged.objects_extra) == (1, 2)
    row_evidence.write_files(str(tmp_path / "whole"), sent, objects)
    counted = row_evidence.recount(str(tmp_path / "whole" / row_evidence.STORED))
    assert (counted["objects_mismatched"], counted["objects_extra"]) == (2, 1)
    lines = {line.get("key"): line for line in row_evidence.read(str(tmp_path / "whole" / row_evidence.STORED))}
    assert lines["p/one.bin"]["named"] is True and lines["p/copy-one.bin"]["named"] is False
    assert "bench" not in json.dumps(lines["p/one.bin.manifest.json"])  # a run directory is published


def test_a_link_run_keeps_what_the_store_held_and_reads_the_manifests_that_name_it(tmp_path, monkeypatch):
    sent, objects = _files()
    texts = {f"lab/{{}}/{one[0]}": one[3].decode() for one in objects}
    asked = []

    def mc(*args):
        asked.append(args)
        bucket = args[-1].split("/")[1]
        return texts[args[1].replace(bucket, "{}", 1)] if args[0] == "cat" else ""

    the_lab = SimpleNamespace(run_dir=str(tmp_path), prefix="vtop-link", manifest=sent, mc=mc,
                              ensure_dataset=lambda *args: None, rx_bytes=dict,
                              readback=lambda bucket: ([one[:3] for one in objects], {}))
    the_lab.manifests = link_run.Lab.manifests.__get__(the_lab)
    tool = SimpleNamespace(run=lambda: None, started=0.0, ended=1.0, done_at=None, code=0, output="", command=["x"],
                           cpu_seconds=lambda: None)

    def made(_lab, _system, _settings, _bucket, _files, _bytes, folder, timeout):
        os.makedirs(folder)
        return tool

    monkeypatch.setattr(link_run, "ToolRun", made)
    monkeypatch.setattr(link_run, "calibrate", lambda *args: 100.0)
    monkeypatch.setattr(link_run, "settings_for", lambda *args: ({}, None))
    monkeypatch.setattr(link_run.link, "wire_bytes", lambda *args: 1)
    plan = plans.select(plans.load_plans(link_run.PLANS), "smoke")
    item = plans.schedule(plan, link_run.KIND)[0]._replace(system="vtop", profile="strong")
    row = link_run.execute(the_lab, {"plan": plan, "comparable": {"host_class": "laptop"}}, item, [0])
    assert (row["objects_mismatched"], row["objects_extra"]) == (1, 2)
    key = item.key(link_run.KIND.variant_columns)
    assert row_evidence.why_not(str(tmp_path), key, row) is None
    assert [args[0] for args in asked] == ["mb", "cat", "rb"]  # the bucket goes last
    kept = {line.get("key"): line for line in row_evidence.read(
        os.path.join(row_evidence.folder(str(tmp_path), key), row_evidence.STORED))}
    assert kept["p/one.bin"]["named"] and not kept["p/two.bin"]["named"]


# ------------------------------------------------------------- the row's status


def _one_run(tmp_path, kind="spool"):
    env = FIXTURES[kind].environment("r1", plan_name="hosted-crash" if kind == "spool" else "hosted")
    env.update(row_evidence.RECORDED)
    env["comparable"]["vtop_release"] = "v0.12.13"
    env["plan"]["cells"] = [dict(env["plan"]["cells"][0], repetitions=1)]
    env["plan"]["systems"] = ["vtop"]
    run_dir = tmp_path / "r1"
    run_dir.mkdir()
    environment.save(str(run_dir), env)
    return env, str(run_dir), kinds.get(kind)


def _run(run_dir, spec, env, execute):
    return runner.run_plan(run_dir, spec, env, lambda item: {
        "system_version": "x", "image_digest": "x",
        "config_sha256": env["configs"][item.system][item.profile]["sha256"]}, execute, log=lambda text: None)


@pytest.mark.parametrize("kind", ["archive", "spool"])
@pytest.mark.parametrize("harm, why", [
    (None, None),
    ("nothing written", "the row names no evidence"),
    ("removed", "is missing"),
    ("altered", "has another SHA-256 than the row says"),
    ("other counts", "the row says records_present 10, and the evidence gives 9; gaps 0, "),
])
def test_a_row_without_good_evidence_is_not_ok(tmp_path, kind, harm, why):
    env, run_dir, spec = _one_run(tmp_path, kind)

    def execute(item):
        out = {**FIXTURES[kind].metrics(item), "records_expected": 10, "records_present": 10, "gaps": 0,
               "duplicates": 0, "note": "as measured"}
        if harm == "nothing written":
            return out
        where = row_evidence.folder(run_dir, item.key(spec.variant_columns))
        snapshot = checker.Snapshot({"a.gz": _body(range(9 if harm == "other counts" else 10))}, {}, [])
        out.update(_keep(where, snapshot, check_bucket.check(snapshot, 10, TAG)).columns)
        path = os.path.join(where, row_evidence.STORED)
        if harm == "removed":
            os.remove(path)
        elif harm == "altered":
            with open(path, "ab") as handle:
                handle.write(b"\0")
        return out

    _run(run_dir, spec, env, execute)
    rows = schema.read_rows(os.path.join(run_dir, f"{kind}.csv"), spec)
    assert rows
    for row in rows:
        assert row["vtop_release"] == "v0.12.13" and row["vtop_commit"]
        if why is None:
            assert row["status"] == "ok" and row["note"] == "as measured"
        else:
            assert row["status"] == "failed" and row["note"].startswith("no evidence: ") and why in row["note"]
            assert row["note"].endswith("as measured")
    if harm:
        return
    assert schema.check_rows(rows, spec, env) == [] and RUNNERS[kind].check(run_dir) == 0
    # Lost or altered later: the same run no longer passes its own check.
    where = row_evidence.folder(run_dir, schema.row_key(rows[0], spec))
    empty = checker.Snapshot({}, {}, [])
    assert _keep(where, empty, check_bucket.check(empty, 10, TAG)) and RUNNERS[kind].check(run_dir) == 2
    os.remove(os.path.join(where, row_evidence.STORED))
    assert RUNNERS[kind].check(run_dir) == 2
    os.rename(os.path.join(run_dir, "logs"), os.path.join(run_dir, "elsewhere"))
    assert RUNNERS[kind].check(run_dir) == 0  # a published copy: the tables without the logs
    assert any("evidence_sha256" in one for one in schema.check_rows([dict(rows[0], evidence_sha256="")], spec, env))
    assert any("vtop_release" in one for one in schema.check_rows([dict(rows[0], vtop_release="v9.9.9")], spec, env))


@pytest.mark.parametrize("name, check", [("archive", archive_run.check), ("spool", spool_run.check),
                                         ("link", link_run.check_run)])
def test_the_check_of_every_kind_looks_for_the_evidence(tmp_path, monkeypatch, capsys, name, check):
    """Whatever else a kind checks: a row whose file is gone is a problem."""
    kind = kinds.get(name)
    row = {**dict.fromkeys(kind.columns, ""), "cell": sorted(kind.cells)[0], "status": "ok",
           "evidence_sha256": "0" * 64}
    monkeypatch.setattr(schema, "read_environment", lambda path: {**row_evidence.RECORDED, "plan": {},
                                                                    "run_id": "r1"})
    monkeypatch.setattr(schema, "read_rows", lambda path, kind: [row])
    monkeypatch.setattr(schema, "check_rows", lambda *args, **kw: [])
    monkeypatch.setattr(schema, "check_completeness", lambda *args: ([], []))
    monkeypatch.setattr(plans, "expected_keys", lambda *args: [()])
    (tmp_path / "logs").mkdir()
    assert check(str(tmp_path)) == 2 and "is missing" in capsys.readouterr().out


def test_a_crash_run_with_fewer_kills_than_planned_is_not_scored():
    kind = kinds.get("archive")
    row = {"cell": "crash-K1", "system": "vtop", "status": "ok"}
    assert "crash-K1" in kind.cells
    assert kind.unusable({**row, "kills": "4", "kills_planned": "5"}) == "incomplete kill schedule: 4 of 5 kills"
    assert kind.unusable({**row, "kills": "5", "kills_planned": "5"}) is None
    assert kind.unusable({**row, "kills": "4", "kills_planned": ""}) is None      # a run from before the column


@pytest.mark.parametrize("change, why", [
    (lambda lines: lines[:-1], "it holds 1 objects of 2"),
    (lambda lines: [], "not evidence of format 1"),
    (lambda lines: [b'{"format":2}'], "not evidence of format 1"),
    (lambda lines: [lines[0], b"{}", lines[2]], "cannot be read"),
])
def test_evidence_that_was_cut_or_is_of_another_kind_is_refused(tmp_path, change, why):
    snapshot = checker.Snapshot({"a.gz": _body([0]), "b.gz": _body([1])}, {}, [])
    where = row_evidence.folder(str(tmp_path), ["row"])
    _keep(where, snapshot, check_bucket.check(snapshot, 2, TAG))
    path = os.path.join(where, row_evidence.STORED)
    with gzip.open(path) as handle:
        lines = handle.read().splitlines()
    with gzip.open(path, "wb") as handle:
        handle.write(b"\n".join(change(lines)))
    row = {"evidence_sha256": row_evidence.sha256_of(path)}
    said = row_evidence.why_not(str(tmp_path), ["row"], row)
    assert why in said and said.startswith("its evidence cannot be read")
    assert row_evidence.why_not(str(tmp_path), ["row"], row, count=False) is None


# ------------------------------------------------------------- the lists


def test_the_missing_and_the_repeated_ids_are_listed_and_a_cut_is_said(tmp_path):
    snapshot = checker.Snapshot({"a.gz": _body([0, 1, 2, 2, 3, 3, 7, 7, 7])}, {}, [])
    result = check_bucket.check(snapshot, 12, TAG)
    assert row_evidence.write_lists(str(tmp_path), TAG, result) == ""
    said = row_evidence.read_lists(str(tmp_path))
    assert said["missing"] == {"ids": 7, "ranges": [[4, 6], [8, 11]], "listed": 7, "cut": False}
    assert said["repeated"] == {"ids": 3, "ranges": [[2, 3, 2], [7, 7, 3]], "listed": 3, "cut": False,
                                "extra_copies": 4}
    note = row_evidence.write_lists(str(tmp_path), TAG, result, limit=1)
    assert note == ("the list of missing ids was cut after 3 of 7; the list of repeated ids was cut after 2 of 3")
    cut = row_evidence.read_lists(str(tmp_path))
    assert cut["missing"] == {"ids": 7, "ranges": [[4, 6]], "listed": 3, "cut": True} and cut["repeated"]["cut"]
    clean = check_bucket.check(checker.Snapshot({"a": _body([0])}, {}, []), 1, TAG)
    row_evidence.write_lists(str(tmp_path), TAG, clean)
    assert row_evidence.read_lists(str(tmp_path))["missing"]["ids"] == 0  # a run that lost nothing says so too


# ------------------------------------------------------------- the kills


def test_what_was_archived_before_a_kill_counts_only_finished_and_named_objects(tmp_path):
    objects = {"a.gz": _body([0, 1, 2]), "b.gz": _body([2, 3]), "c.gz": _body([4, 99]),
               "a.manifest.json": _manifest("a.gz"), "b.manifest.json": _manifest("b.gz")}
    modified = {"a.gz": 10.0, "b.gz": 20.0, "c.gz": 11.0, "a.manifest.json": 12.0, "b.manifest.json": 22.0}
    snapshot = checker.Snapshot(objects, modified, [])
    result = check_bucket.check(snapshot, 6, TAG)
    moments = [9.0, 11.0, 12.0, 21.0, 23.0]
    # The object of VTOP counts from its manifest; one that no manifest names never does.
    assert _keep(tmp_path, snapshot, result, manifests=True, moments=moments).archived == [0, 0, 3, 3, 4]
    assert _keep(tmp_path, snapshot, result, moments=moments).archived == [0, 4, 4, 5, 5]
    assert _keep(tmp_path, snapshot, result).archived == []


@pytest.mark.parametrize("order", [("a", "z"), ("z", "a")])
def test_an_object_with_two_manifests_is_archived_since_the_first(tmp_path, order):
    """A restart that finds its object already stored writes a second manifest."""
    modified = {"o.gz": 10.0, "a.manifest.json": 12.0, "z.manifest.json": 30.0}
    for late in (False, True):
        if late:
            modified.update({"a.manifest.json": 30.0, "z.manifest.json": 12.0})
        objects = {"o.gz": _body([0, 1, 2]), **{f"{name}.manifest.json": _manifest("o.gz") for name in order}}
        snapshot = checker.Snapshot(objects, modified, [])
        result = check_bucket.check(snapshot, 3, TAG)
        assert _keep(tmp_path, snapshot, result, manifests=True, moments=[11.0, 13.0, 31.0]).archived == [0, 3, 3]


class _NoSampler:
    samples, errors, interval = [], [], 0.5

    def __init__(self, *args):
        pass

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        pass


class _KilledTool(lab.ToolLives):
    """The lab of a K3 run: one object before the second kill, one after it, and a life that memory ended."""

    polls, spoiled = 0, False

    def __init__(self, tag, spool):
        self.tag, self.spool, self.killed = tag, spool, []

    def container(self):
        return "c"

    create_tool = container

    def request_counts(self):
        return {}

    def start_tool(self):
        return run_clock.now

    restart_tool = start_tool

    def kill(self):
        self.killed.append(run_clock.now)
        return run_clock.now

    def running(self):
        return True

    # Kafka
    def backlog(self, *args):
        pass

    def end_offsets(self):
        return producer.counts(0, 60, 3)

    def tap_ctl(self, path, body=None):
        return {}

    def timeline(self):
        first, second = self.killed[0], self.killed[1]
        return SimpleNamespace(committed=lambda part, at=None: (10**9 if at is None or at > second else
                                                                4 if at > first else 0))

    # files
    def gen(self, path, body=None):
        return {"next_seq": 60, "rotations": []}

    def listing(self, *args):
        return []

    def text(self, numbers):
        if not self.spool:
            return b"".join(producer.record(746, self.tag, n, 100) + b"\n" for n in numbers)
        return "".join(generator.line(748, self.tag, n) + "\n" for n in numbers).encode()

    def stored(self, numbers):
        """One byte of the last line is another one, when the store is to have changed it."""
        whole = self.text(numbers)
        return gzip.compress(whole[:-5] + b"~" + whole[-4:] if self.spoiled else whole)

    def snapshot(self, *args):
        objects = {"a.gz": self.stored(range(20)), "b.gz": self.stored(range(10, 55))}
        between = (self.killed[0] + self.killed[1]) / 2
        stamps = {"a.gz": between, "b.gz": self.killed[-1] + 5}
        for key, name in (("a.gz", "vtop/a.gz" if self.spool else "a.gz"),
                          ("b.gz", "vtop/b.gz" if self.spool else "b.gz")):
            objects[key + ".manifest.json"] = _manifest(name, "syslog_spool")
            stamps[key + ".manifest.json"] = stamps[key] + 0.001
        return checker.Snapshot(objects, stamps, [])


class _Clock:
    now = 1000.0

    def __call__(self):
        return self.now

    def sleep(self, seconds):
        self.now += seconds


run_clock = _Clock()


def _driver(module, kind, tmp_path, monkeypatch, made=_KilledTool):
    """The kind's runner, with a tool in place of Docker."""
    monkeypatch.setattr(module.cgroup, "Sampler", _NoSampler)
    monkeypatch.setattr(module.time, "time", run_clock)
    monkeypatch.setattr(module.time, "sleep", run_clock.sleep)
    monkeypatch.setattr(module, "quiesce", lambda *args, **kw: [])
    monkeypatch.setattr(module.lab, "last_log_line", lambda name: "last")
    monkeypatch.setattr(module.store, "requests_by_method", lambda *args: {})
    states = itertools.chain([True], itertools.repeat(False))  # memory ended the first life
    monkeypatch.setattr(lab, "container_exit", lambda name: {"running": True, "exit_code": 0, "error": "",
                                                             "oom_killed": next(states)})
    driver = module.Runner(SimpleNamespace(tool_cpus="1", tool_memory="1g"), FIXTURES[kind].environment("r"),
                           str(tmp_path), "")
    tool = made(driver.tag, kind == "spool")
    for name in ("down", "up_base", "save_logs"):
        setattr(tool, name, lambda *args: None)
    if kind == "archive":
        monkeypatch.setattr(driver, "ensure_images", lambda system: None)
    monkeypatch.setattr(module, "Lab", lambda *args, **kw: tool)
    return driver


class _UnnamedTool(_KilledTool):
    """Every record is in the bucket, and the last five are in an object that no manifest names."""

    once = ()  # for a smoke: the records that are stored once each, in an object that is named

    def snapshot(self, *args):
        self.killed = self.killed or [run_clock.now] * 3
        snapshot = super().snapshot()
        objects = {**snapshot.objects, "c.gz": gzip.compress(self.text(range(50, 60)))}
        if self.once:
            name, loose = "a.gz.manifest.json", range(len(self.once), 60)
            objects = {"a.gz": self.stored(self.once), name: snapshot.objects[name],
                       **({"b.gz": gzip.compress(self.text(loose))} if loose else {})}
        return snapshot._replace(objects=objects,
                                 last_modified={**snapshot.last_modified, "c.gz": self.killed[-1] + 6})


@pytest.mark.parametrize("module, kind, variant", [
    (archive_run, "archive", {"record_size": 100}),
    (spool_run, "spool", {"source": "syslog-spool", "rotation": "rename"})])
def test_a_record_that_only_an_unnamed_object_holds_is_counted_and_fails_the_smoke(module, kind, variant, tmp_path,
                                                                                 monkeypatch):
    driver = _driver(module, kind, tmp_path, monkeypatch, _UnnamedTool)
    item = plans.Planned("vtop", "strong", "crash-K3", 1, variant, {"records": 60}, "correctness")
    row = driver.execute(item)
    assert (row["gaps"], row["duplicates"], row["unnamed_only"]) == (0, 15, 5)
    assert "5 records are only in objects that no manifest names" in row["note"]
    key = item.key(kinds.get(kind).variant_columns)
    assert row_evidence.why_not(str(tmp_path), key, row) is None
    assert "the evidence gives 5" in row_evidence.why_not(str(tmp_path), key, {**row, "unnamed_only": 0})
    assert row_evidence.why_not(str(tmp_path), key, {**row, "unnamed_only": ""}) is None  # from before the column
    # A tool without manifests names nothing, so there is nothing to say of it.
    assert driver.execute(item._replace(system="vector", profile="acks"))["unnamed_only"] == ""
    monkeypatch.setattr(_UnnamedTool, "once", range(55))
    with pytest.raises(runner.ToolFailed, match="0 gaps, 0 duplicates, 0 torn, 0 unexpected, 5 only in unnamed"):
        driver.execute(item._replace(cell="smoke"))
    monkeypatch.setattr(_UnnamedTool, "once", range(60))
    monkeypatch.setattr(_UnnamedTool, "spoiled", True)
    with pytest.raises(runner.ToolFailed, match="0 gaps, 0 duplicates, 0 torn, 0 unexpected, 0 only in unnamed "
                       "objects, 1 altered"):
        driver.execute(item._replace(cell="smoke"))
    fault = {"cell": "smoke", "status": "ok", **dict.fromkeys(kinds.get(kind).columns, "0"), **variant}
    fault.update(cell="smoke", status="ok")
    assert kinds.get(kind).check_row(fault) == []
    for column in ("unnamed_only", "altered_lines"):
        assert f"'{column}': '5'" in kinds.get(kind).check_row({**fault, column: "5"})[0]


@pytest.mark.parametrize("module, kind, variant, source", [
    (archive_run, "archive", {"record_size": 100}, "kafka"),
    (spool_run, "spool", {"source": "file", "rotation": "rename"}, "file"),
    (spool_run, "spool", {"source": "syslog-spool", "rotation": "copytruncate"}, "syslog-spool"),
])
@pytest.mark.parametrize("how", ["whole", "spoiled", "timed"])
def test_a_kill_cell_keeps_what_it_was_counted_from_and_says_what_each_kill_came_after(
        module, kind, variant, source, how, tmp_path, monkeypatch):
    monkeypatch.setattr(_KilledTool, "spoiled", how != "whole")
    driver, spec = _driver(module, kind, tmp_path, monkeypatch), kinds.get(kind)
    item = plans.Planned("vtop", "strong", "crash-K3", 1, variant, {"records": 60},
                         "performance" if how == "timed" else "correctness")
    row = driver.execute(item)
    path = os.path.join(row_evidence.folder(str(tmp_path), item.key(spec.variant_columns)), row_evidence.STORED)
    counted = [line["altered"] for line in row_evidence.read(path) if line.get("what") == "data"]
    assert counted == {"whole": [0, 0], "spoiled": [1, 1], "timed": [None, None]}[how]
    says = f"2 stored lines are not byte for byte what was written, the first vtb-{driver.tag}-0000000019 in "
    assert (says in row["note"]) == (how == "spoiled")
    assert row["altered_lines"] == {"whole": 0, "spoiled": 2, "timed": ""}[how]
    assert (row["gaps"], row["duplicates"], row["kills"], row["kills_planned"]) == (5, 10, 3, 3)
    assert row["memory_kills"] == 1
    assert "tool at the end: running, killed for memory 1x" in row["note"]
    key = item.key(spec.variant_columns)
    assert row_evidence.why_not(str(tmp_path), key, row) is None
    lists = row_evidence.read_lists(row_evidence.folder(str(tmp_path), key))
    assert lists["missing"]["ranges"] == [[55, 59]] and lists["repeated"]["ranges"] == [[10, 19, 2]]
    with open(tmp_path / "kills.csv", newline="") as handle:
        rows = list(csv.DictReader(handle))
    assert [one["records_archived_before"] for one in rows] == ["0", "20", "20"]  # 0 is an answer
    assert [one["records_committed_before"] for one in rows] == (
        ["0", "12", "60"] if kind == "archive" else [""] * 3)
    assert {(one["source"], one["rotation"], one["record_size"]) for one in rows} == {
        (source, variant.get("rotation", ""), str(variant.get("record_size", "")))}


@pytest.mark.parametrize("module, kind, variant, cell", [
    (archive_run, "archive", {"record_size": 100}, "crash-K3"),
    (spool_run, "spool", {"source": "file", "rotation": "rename"}, "crash-K3"),
    (spool_run, "spool", {"source": "syslog-spool", "rotation": "rename"}, "crash-K4-rotation")])
def test_a_kill_of_a_tool_that_is_gone_already_is_a_failed_row_and_the_next_row_runs(module, kind, variant, cell,
                                                                                   tmp_path, monkeypatch):
    class Gone(_KilledTool):
        kill = lab.ToolLives.kill

    driver = _driver(module, kind, tmp_path, monkeypatch, Gone)

    def refuse(name):
        raise docker_api.DockerError(f"POST /containers/{name}/kill: HTTP 409: container is not running")

    monkeypatch.setattr(docker_api, "kill", refuse)
    alive = {"exit_code": 0, "error": "", "oom_killed": False, "running": True}
    monkeypatch.setattr(lab, "container_exit", lambda name: alive)
    item = plans.Planned("vtop", "strong", cell, 1, variant, {"records": 60}, "correctness")
    with pytest.raises(docker_api.DockerError):  # Docker's own trouble is not the tool's result
        driver.execute(item)
    killed = []
    with monkeypatch.context() as patch:
        patch.setattr(docker_api, "kill", killed.append)
        assert Gone(driver.tag, False).kill() == lab.time.time() and killed == ["c"]
    monkeypatch.setattr(lab, "container_exit", lambda name: {**alive, "running": False, "exit_code": 78})
    env, spec = driver.env, kinds.get(kind)
    plan = plans.select(plans.load_plans(os.path.join(os.path.dirname(module.__file__), "plans.json")), "smoke")
    env["plan"] = {**plan, "systems": ["vtop"], "cells": [
        {"cell": cell, "repetitions": 2, "minutes_per_run": 1, "variants": [{**variant, "records": 60}],
         "params": {"kill_seed": 1}}]}
    outcome = _run(str(tmp_path), spec, env, driver.execute)
    rows = schema.read_rows(str(tmp_path / f"{kind}.csv"), spec)
    assert outcome.done == 2 and [row["status"] for row in rows] == ["failed", "failed"]
    assert all("the tool had exited by itself when the harness came to kill it" in row["note"]
               and "78" in row["note"] for row in rows)


def _spool_line(tag, number):
    return generator.line(748, tag, number).encode()


def _kafka_value(tag, number):
    return producer.record(746, tag, number, 100)


@pytest.mark.parametrize("written", [_spool_line, _kafka_value])
def test_a_changed_byte_in_a_stored_line_is_counted_and_named(tmp_path, written):
    lines = [written(TAG, number) for number in range(6)]

    def altered(lines, end=b"\n"):
        return row_evidence.altered_lines(b"\n".join(lines) + end, written, (TAG, OLD))

    assert altered(lines) == altered(lines, b"") == altered(lines + [written(OLD, 3)]) == (0, "")
    assert altered([]) == (1, "line 1") and row_evidence.altered_lines(b"", written, (TAG,)) == (0, "")
    for at in range(len(lines[3])):  # any byte of it, the id included
        spoiled = lines[3][:at] + bytes([lines[3][at] ^ 1]) + lines[3][at + 1:]
        count, first = altered(lines[:3] + [spoiled] + lines[4:])
        assert count == 1 and (first == "line 4" or first.startswith("vtb-")), at
    assert altered(lines[:2] + [lines[2][:-1], lines[3] + b" ", b"", *lines[4:]]) == (3, f"vtb-{TAG}-0000000002")
    assert altered(lines + [written("eeee0000", 1)])[0] == 1

    objects = {"a.gz": gzip.compress(b"\n".join(lines) + b"\n"),
               "b.gz": gzip.compress(b"\n".join([*lines[:5], lines[5][:-1] + b"~"]) + b"\n")}
    snapshot = checker.Snapshot(objects, {"a.gz": 1.0, "b.gz": 2.0}, [])
    result = check_bucket.check(snapshot, 6, TAG)
    kept = _keep(tmp_path / "logs" / "k", snapshot, result, written=written)
    path = tmp_path / "logs" / "k" / row_evidence.STORED
    assert [line["altered"] for line in list(row_evidence.read(str(path)))[1:]] == [0, 1]
    assert kept.altered_lines == 1 == kept.columns["altered_lines"]
    assert kept.note.startswith("1 stored lines are not byte for byte what was written, the first vtb-")
    assert kept.note.endswith(" in b.gz")
    row = {**_columns(result), **kept.columns, "note": ""}
    assert row_evidence.why_not(str(tmp_path), ["k"], row) is None
    assert "altered_lines 0, and the evidence gives 1" in row_evidence.why_not(str(tmp_path), ["k"],
                                                                               {**row, "altered_lines": 0})
    del row["altered_lines"]  # a table from before the column: its note has to name them
    assert "nothing of the 1 altered lines" in row_evidence.why_not(str(tmp_path), ["k"], row)
    assert row_evidence.why_not(str(tmp_path), ["k"], {**row, "note": f"kills: 3; {kept.note}"}) is None
    # a topic that was made again still holds the lines of the first one: they are no finding when `ignore` names them
    again = checker.Snapshot({"c.gz": gzip.compress(written(OLD, 1) + b"\n")}, {"c.gz": 1.0}, [])
    for ignore, count in (((OLD,), 0), ((), 1)):
        kept = _keep(tmp_path / str(count), again, check_bucket.check(again, 6, TAG), written=written, ignore=ignore)
        counted = row_evidence.recount(str(tmp_path / str(count) / row_evidence.STORED))
        assert kept.altered_lines == count == counted["altered_lines"]


def test_evidence_from_before_altered_lines_were_counted_is_still_read(tmp_path):
    snapshot = checker.Snapshot({"a.gz": _body(range(4))}, {"a.gz": 1.0}, [])
    result = check_bucket.check(snapshot, 4, TAG)
    kept = _keep(tmp_path / "logs" / "k", snapshot, result)
    path = str(tmp_path / "logs" / "k" / row_evidence.STORED)
    lines = list(row_evidence.read(path))
    assert (kept.note, kept.altered_lines, kept.columns["altered_lines"]) == ("", None, "")  # not compared is not 0
    assert row_evidence.recount(path)["altered_lines"] is None
    assert lines[1].pop("altered") is None and lines[0].pop("compared") is False
    row = {**_columns(result), "evidence_sha256": row_evidence._write(path, lines), "note": ""}
    assert row_evidence.recount(path)["altered_lines"] is None
    assert row_evidence.why_not(str(tmp_path), ["k"], row) is None


def test_kills_are_never_added_to_a_table_with_other_columns(tmp_path):
    path = tmp_path / "kills.csv"
    path.write_text("run_id,system\n")
    log = kills.KillLog(str(path), "r", source="kafka")
    item = plans.Planned("vtop", "strong", "crash-K3", 1, {"record_size": 100}, {}, "correctness")
    log.add(item, kills.schedule(1, "K3", 1)[0], "K3", 1.0, "", 1.0, 2.0, "")
    with pytest.raises(schema.RunRefused, match="other columns"):
        log.write()


# ------------------------------------------------------------- older results, and the release


def test_a_table_from_before_a_column_is_read_and_any_other_header_is_refused(tmp_path):
    spec = kinds.get("archive")
    path = tmp_path / "archive.csv"

    def write(columns):
        path.write_text(",".join(columns) + "\n" + ",".join(f"v{i}" for i in range(len(columns))) + "\n")
        return schema.read_rows(str(path), spec)[0]

    added = (*spec.added_columns, *schema.ADDED)
    assert set(added) == {"kills_planned", "memory_kills", "unnamed_only", "altered_lines", "vtop_release",
                          "evidence_sha256"}
    old = [column for column in spec.columns if column not in added]
    row = write(old)
    assert set(row) == set(spec.columns) and {row[column] for column in added} == {""}
    assert write([*old, "kills_planned"])["kills_planned"] == f"v{len(old)}"  # from between two additions
    for wrong in (old[:-1], [*old, "surprise"], old[::-1], [*old, "vtop_release", "kills_planned"]):
        with pytest.raises(schema.RunRefused, match="header is not"):
            write(wrong)
    write(old)
    with pytest.raises(schema.RunRefused, match="a run is resumed only into the layout it was started with"):
        schema.append_row(str(path), spec, {})


def test_the_release_is_the_tag_the_engine_was_built_from_or_said_to_be_none(monkeypatch):
    for ref in ("v0.12.13", "v0.13.0-rc.2"):
        monkeypatch.setenv("VTOP_ENGINE_REF", ref)
        assert environment.engine_release() == ref
    for ref in ("", "main", "0" * 40, "v0.12"):
        monkeypatch.setenv("VTOP_ENGINE_REF", ref)
        assert environment.engine_release() == "unreleased"
