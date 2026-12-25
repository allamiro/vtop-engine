"""The cross-region cell (#747): what must be refused, what must fail, and what a handshake says."""
from __future__ import annotations

import contextlib
import hashlib
import json
import os
import re
import sqlite3
import struct
import subprocess
import sys
import types

import pytest

from compare_common import plan as plans
from compare_common import row_evidence, schema
from region_compare import capture, check, cloudtrail, cost, kind, rig, run

HERE = os.path.dirname(os.path.realpath(run.__file__))
REAL = ("smoke", "jan-regions", "jan-limited", "jan-loss1")


def every_plan():
    loaded = plans.load_plans(run.PLANS)
    return {name: plans.select(loaded, name) for name in loaded["plans"]}


# ------------------------------------------------------------------ plans


@pytest.mark.parametrize("name", sorted(every_plan()))
def test_every_plan_is_one_the_runner_takes(name):
    plan = every_plan()[name]
    plans.check_plan(plan, kind.KIND)
    run.check_variants(plan)
    regions = {item.variant["region"] for item in plans.schedule(plan, kind.KIND)}
    assert regions == (set(cost.PRICES) if name in REAL else {"lab"})
    if name not in REAL:
        assert plan["host_class"] == "hosted"
        assert not [c for c in plan["cells"] if kind.CELLS[c["cell"]] == "performance"]


def test_the_january_plans_hold_every_link_workload_and_kill():
    items = [item for name in REAL[1:] for item in plans.schedule(every_plan()[name], kind.KIND)]
    timed = [item.variant for item in items if item.cell == "transfer"]
    for region in cost.PRICES:
        for workload in ("large", "small"):
            rounds = [v["round"] for v in timed if v["region"] == region and v["link"] == "full"
                      and v["workload"] == workload]
            assert sorted(rounds) == ([1, 2, 3] if workload == "large" else [1])
        for link in ("limited", "limited-loss1", "limited-policed"):
            assert [v for v in timed if v["region"] == region and v["link"] == link]
    kills = [item.variant for item in items if item.cell == "kill"]
    assert {v["region"] for v in kills if v["link"] == "full"} == set(cost.PRICES)
    assert {v["link"] for v in kills} == set(kind.LINKS)


def test_what_the_plans_leave_out_is_what_the_scope_and_the_readme_say():
    timed = [item for name in REAL[1:] for item in plans.schedule(every_plan()[name], kind.KIND)
             if item.cell == "transfer"]
    kills = [item for name in REAL[1:] for item in plans.schedule(every_plan()[name], kind.KIND)
             if item.cell == "kill"]
    assert len(kills) == 7
    for item in timed:
        link, large = item.variant["link"], item.variant["workload"] == "large"
        assert item.params.get("scrub", True) is (item.variant["round"] == 1)
        if large:
            assert run.workload(item)[0] == {"full": 48, "limited-policed": 12}.get(link, 24)
        if link != "full" and item.variant["region"] == "us-east-1":
            assert item.variant["round"] == 1
    with open(os.path.join(HERE, "README.md"), encoding="utf-8") as handle:
        text = handle.read()
    assert set(run.scope(every_plan()["lab"])) == set(run.SCOPE)
    assert set(run.scope(every_plan()["jan-loss1"])) == {*run.SCOPE, *run.JANUARY_SCOPE}
    for source in ("file", "syslog_spool", "kafka"):
        assert source in run.SCOPE["sources"].split("NOT CHECKED: ")[1].split(", ")
        assert f"| `{source}` | NOT CHECKED |" in text


def test_the_regions_take_turns_to_go_first():
    items = plans.schedule(every_plan()["jan-regions"], kind.KIND)
    first = {}
    for item in items:
        if item.cell == "transfer":
            first.setdefault(item.variant["round"], item.variant["region"])
    assert len(set(first.values())) == 3


@pytest.mark.parametrize("change, words", [
    (lambda p: p["cells"].pop(0), "the first cell must be `untrusted`"),
    (lambda p: p["cells"][0]["variants"].pop(), "for every region"),
    (lambda p: p["cells"][1]["variants"][0].update(link="limted"), "unknown link"),
    (lambda p: p["cells"][1]["variants"][0].update(source="file"), "the only source here is whole-file"),
    (lambda p: p["cells"][-1]["variants"][0].update(workload="small"), "only an upload in parts"),
    (lambda p: p.update(plant="nothing"), "no such plant"),
])
def test_a_plan_that_could_not_prove_what_it_says_is_refused(change, words):
    plan = json.loads(json.dumps(every_plan()["smoke"]))
    change(plan)
    with pytest.raises(plans.PlanRefused, match=re.escape(words)):
        run.check_variants(plan)


def test_buckets_come_from_the_prefix_and_only_the_lab_does_without():
    assert run.bucket_names(["lab"], None, "") == {"lab": "region-lab"}
    assert run.bucket_names(["eu-west-1"], "some-name", "eu-west-1=other") == {"eu-west-1": "some-name-eu-west-1"}
    made = "us-east-1=one-bucket,eu-west-1=two-bucket"
    assert run.bucket_names(["eu-west-1"], None, made) == {"eu-west-1": "two-bucket"}
    for prefix, given in ((None, ""), (None, "us-east-1=one-bucket"), (None, "eu-west-1="), ("Upper", ""),
                          ("a" * 60, "")):
        with pytest.raises(plans.PlanRefused):
            run.bucket_names(["eu-west-1"], prefix, given)


def test_only_buckets_this_run_named_itself_are_removed(capsys, monkeypatch):
    monkeypatch.setenv("VTOP_REGION_BUCKETS", ",".join(f"{name}=bucket-of-{name}" for name in cost.PRICES))
    assert run.main(["--plan", "smoke", "--remove-buckets"]) == 2
    assert "only what --bucket-prefix names" in capsys.readouterr().err


def test_a_run_is_resumed_only_with_its_own_plan(tmp_path, capsys, monkeypatch):
    monkeypatch.setattr(run, "RESULTS", str(tmp_path))
    (tmp_path / "r").mkdir()
    (tmp_path / "r" / "environment.json").write_text(json.dumps(
        {"schema_version": schema.SCHEMA_VERSION, "plan": {"name": "jan-limited"}}))
    assert run.main(["--plan", "jan-loss1", "--resume", "r"]) == 2
    assert "is a run of plan jan-limited" in capsys.readouterr().err
    assert run.main(["--plan", "jan-loss1", "--resume", "absent"]) == 2


def test_objects_that_cannot_be_deleted_after_a_run_do_not_end_the_round(capsys):
    class Denied:
        def empty(self, prefix):
            raise PermissionError("denied")

    run.Harness.clear(Denied(), "r/slug")
    assert "left in the bucket" in "".join(capsys.readouterr())


def test_the_round_file_names_plans_and_regions_that_are_here():
    with open(os.path.join(os.path.dirname(HERE), "aws", "rounds", "regions.json"), encoding="utf-8") as handle:
        planned = json.load(handle)
    stages = planned["gate"]["stages"] + planned["stages"]
    assert [stage["plan"] for stage in stages] == list(REAL)
    for stage in planned["stages"]:
        assert stage["minutes"] >= 60 * plans.projected_hours(every_plan()[stage["plan"]], kind.KIND)
        assert stage["sources"] == [kind.SOURCE]  # what the kit compares with the rows' `source`
    assert set(planned["bucket_regions"]) == set(cost.PRICES)


# ------------------------------------------------------- certificate checks


def rendered(target):
    return run.config_text(target, "run/slug")


def test_the_configuration_the_engine_reads_checks_certificates():
    for target in (rig.target("lab", "region-lab"), rig.target("eu-west-1", "some-bucket")):
        text = rendered(target)
        assert not re.search("@[A-Z]+@", text)
        block = run.upload_block(text)
        assert block["verify_tls"] is True and block["bucket"] == target.bucket
        assert kind.tls_problems(block, {}) == []
    assert "endpoint_url" not in run.upload_block(rendered(rig.target("eu-west-1", "some-bucket")))
    assert run.upload_block(rendered(rig.target("lab", "b")))["endpoint_url"].startswith("https://")


@pytest.mark.parametrize("old, new, environment", [
    ("verify_tls: true", "verify_tls: false", {}),
    ("  verify_tls: true\n", "", {}),
    ("endpoint_url: https://", "endpoint_url: http://", {}),
    ("", "", {"VTOP_S3_VERIFY_TLS": "false"}),
    ("", "", {"AWS_ENDPOINT_URL_S3": "http://elsewhere"}),
])
def test_a_configuration_that_would_not_check_certificates_is_refused(old, new, environment):
    text = rendered(rig.target("lab", "region-lab"))
    assert old in text
    assert kind.tls_problems(run.upload_block(text.replace(old, new)), environment)


def test_nothing_is_sent_to_a_region_whose_certificate_check_was_not_shown(tmp_path):
    harness = run.Harness(None, {"lab": rig.target("lab", "b"), "eu-west-1": rig.target("eu-west-1", "c")},
                          str(tmp_path), {"plan": {}, "run_id": "r"})
    path = str(tmp_path / "region.csv")
    schema.ensure_header(path, kind.KIND)
    assert not harness.proven("lab")
    schema.append_row(path, kind.KIND, {"cell": "untrusted", "region": "eu-west-1", "status": "ok"})
    schema.append_row(path, kind.KIND, {"cell": "untrusted", "region": "lab", "status": "failed", "note": "off"})
    assert harness.proven("eu-west-1") and not harness.proven("lab")
    item = next(i for i in plans.schedule(every_plan()["lab"], kind.KIND) if i.cell == "smoke")
    with pytest.raises(run.runner.CellRefused, match="not shown to be on"):
        harness.execute(item)


# ----------------------------------------------------------- links and rows


def test_the_links_are_the_issues_and_add_no_delay():
    assert kind.LINKS["full"] is None
    assert {name: tuple(link) for name, link in kind.LINKS.items() if link} == {
        "limited": (10_000, 0.0, False), "limited-loss1": (10_000, 1.0, False), "limited-policed": (10_000, 0.0, True)}
    assert kind.queue_bytes(kind.LINKS["limited"], 80) == 100_000
    assert kind.queue_bytes(kind.LINKS["limited"], 1) == kind.MIN_QUEUE_BYTES
    assert kind.queue_bytes(kind.LINKS["limited-policed"], 80) == 0
    assert kind.shape_arguments(kind.LINKS["limited"], 100_000) == ["10000", "5000", "100000", "0", "0"]
    assert float(kind.shape_arguments(kind.LINKS["limited-loss1"], 100_000)[3]) > 0


def test_calibrations_must_agree_with_each_other_and_with_the_link():
    assert kind.check_calibrations("limited-policed", 9.7, 9.6) == 9.65
    for before, after in ((9.7, 8.7), (9.7, 4.85), (5.0, 5.0), (0.0, 9.7), (float("nan"), 9.7)):
        with pytest.raises(kind.CalibrationRefused):
            kind.check_calibrations("limited", before, after)


def good_row(cell="smoke", link="full", **changes):
    row = dict.fromkeys(kind.METRIC_COLUMNS, "")
    row.update(cell=cell, link=link, status="ok", note="", files_expected="6", objects_committed="6",
               objects_mismatched="0", objects_extra="0", manifests="6", manifests_bad="0", payload_bytes="6",
               strong_verified="6", failed_batches="0", audit_coverage="clean", scrub="clean",
               seconds_to_complete="1", tls_verify="on", engine_sent_bytes="1", engine_received_bytes="1")
    row.update({name: row[name] or "1" for name in kind.TLS}, handshakes_unread="0", capture_dropped="0")
    if kind.LINKS[link]:
        row.update({name: "1" for name in kind.SHAPED_COLUMNS}, calib_before_mbps="9.7", calib_after_mbps="9.7",
                   archived_share_of_link="" if cell == "kill" else "0.9")
    if cell == "kill":
        row.update(committed_at_kill="2", uploads_in_flight_at_kill="1", seconds_to_recover="3",
                   uploads_left_after_recovery="1")
    if cell == "tamper":
        row.update(dict.fromkeys(kind.TAMPER, "found: mismatched=1"))
    if cell == "untrusted":
        row["objects_committed"] = "0"
    return {**row, **changes}


@pytest.mark.parametrize("cell, link", [("untrusted", "full"), ("tamper", "full"), ("smoke", "limited"),
                                        ("kill", "limited-policed")])
def test_a_good_row_has_no_problem(cell, link):
    assert kind.check_row(good_row(cell, link)) == []


@pytest.mark.parametrize("cell, link, changes", [
    ("smoke", "full", {"objects_committed": "5"}),
    ("smoke", "full", {"objects_mismatched": "1"}),
    ("smoke", "full", {"objects_extra": "1"}),
    ("smoke", "full", {"manifests_bad": "1"}),
    ("smoke", "full", {"strong_verified": "5"}),
    ("smoke", "full", {"audit_coverage": "exit 3: one is missing"}),
    ("smoke", "full", {"scrub": "exit 1: it differs"}),
    ("smoke", "full", {"tls_verify": "off"}),
    ("smoke", "full", {"tls_version": ""}),
    ("smoke", "limited", {"calib_after_mbps": "4.8"}),
    ("smoke", "limited", {"calib_after_mbps": ""}),
    ("untrusted", "full", {"objects_committed": "1"}),
    ("tamper", "full", {"altered_manifest": "missed by scrub"}),
    ("kill", "full", {"uploads_in_flight_at_kill": "0"}),
    ("kill", "full", {"committed_at_kill": "6"}),
    ("kill", "full", {"uploads_left_after_recovery": ""}),
    ("smoke", "full", {"scrub": "could not look: unreadable=6"}),
    ("tamper", "full", {"wrong_key": "could not look: unreadable=6"}),
    ("smoke", "full", {"connections": "0", "handshakes": "0"}),
    ("smoke", "full", {"handshakes_per_batch": "not measured"}),
    ("smoke", "full", {"tls_group": "not measured"}),
    ("smoke", "full", {"capture_dropped": "4"}),
    ("smoke", "full", {"handshakes_unread": "2"}),
    ("smoke", "limited", {"archived_share_of_link": ""}),
    ("smoke", "full", {"engine_sent_bytes": ""}),
])
def test_a_row_that_could_not_be_ok_is_not_let_through(cell, link, changes):
    assert kind.check_row(good_row(cell, link, **changes))


def judged(problems, void, finished, out=None, cell="smoke"):
    out = {"objects_committed": 3, **(out or {})}
    item = next(i for i in plans.schedule(every_plan()["lab"], kind.KIND) if i.cell == cell)
    run.Harness.judge(out, problems, void, finished, 6, item)
    return out.get("status", "ok"), out.get("note", "")


def test_wrong_data_fails_even_when_the_condition_was_not_reached():
    status, note = judged(["1 objects do not hold what was sent"], ["the kill came late"], True)
    assert status == "failed" and "also: the kill came late" in note


def test_a_condition_that_was_not_reached_is_no_result():
    assert judged([], ["the shaper changed during the run"], True) == (
        "refused", "NO RESULT: the shaper changed during the run")
    status, note = judged(["3 of 6 files are in the bucket"], ["the shaper changed"], False)
    assert status == "refused" and note.startswith(kind.NO_RESULT)


def test_a_run_that_did_not_finish_and_one_that_was_not_measured_fail():
    assert judged(["3 of 6 files are in the bucket"], [], False)[0] == "failed"
    status, note = judged([], [], True)
    assert status == "failed" and "could not measure" in note
    assert judged([], [], True, dict.fromkeys(kind.REQUIRED["smoke"], "1")) == ("ok", "")


@pytest.mark.parametrize("statuses, remaining, code", [
    (["ok"], 0, 0), (["ok"], 1, 3), ([], 0, 3), (["ok", "refused"], 0, 5), (["refused", "failed"], 0, 4)])
def test_only_a_complete_run_with_every_row_ok_ends_with_zero(statuses, remaining, code):
    assert run.outcome_code([{"status": status} for status in statuses], remaining) == code


@pytest.mark.parametrize("rows, code", [
    ([("untrusted", "ok", ""), ("smoke", "refused", "NO RESULT: the shaper changed during the run")], 0),
    ([("untrusted", "ok", ""), ("smoke", "ok", "")], 1),
    ([("untrusted", "ok", ""), ("smoke", "refused", "something else")], 1),
    ([("untrusted", "failed", "x"), ("smoke", "refused", "NO RESULT: the shaper changed")], 1),
    ([("untrusted", "ok", "")], 1)])
def test_a_planted_fault_counts_as_caught_only_for_its_own_reason(tmp_path, rows, code):
    path = str(tmp_path / "region.csv")
    schema.ensure_header(path, kind.KIND)
    for cell, status, note in rows:
        schema.append_row(path, kind.KIND, {"cell": cell, "status": status, "note": note})
    (tmp_path / "environment.json").write_text(json.dumps(
        {"schema_version": schema.SCHEMA_VERSION, "plan": {"plant": "shaper-changed"}}))
    assert run.assert_planted(str(tmp_path)) == code


# ------------------------------------------------------- the bucket's check


def archive(files=3):
    sent, objects = {}, []
    for number in range(files):
        body = b"%d" % number * 9
        digest = hashlib.sha256(body).hexdigest()
        sent[f"f{number}.bin"] = (len(body), digest)
        objects.append(check.Object(f"p/{number}.bin", len(body), digest, b""))
        text = json.dumps({"object": {"uri": f"s3://bench/p/{number}.bin", "size_bytes": len(body), "checksum": digest,
                                      "checksum_algorithm": "sha256"},
                           "source_progress": {"path": f"/data/files/f{number}.bin"}}).encode()
        objects.append(check.Object(f"p/{number}.manifest.json", len(text), "", text))
    return sent, objects


def test_a_whole_archive_is_judged_whole():
    sent, objects = archive()
    verdict = check.judge(sent, "bench", objects)
    assert verdict[:7] == (3, 3, 0, 0, 3, 0, 27) and verdict.problems == []


def test_every_way_an_archive_can_be_wrong_is_counted():
    sent, objects = archive()
    changed = [objects[0]._replace(sha256="0" * 64), *objects[1:]]
    verdict = check.judge(sent, "bench", changed)
    assert (verdict.objects_committed, verdict.objects_mismatched) == (2, 1) and verdict.manifests_bad
    assert check.judge(sent, "bench", objects[2:]).objects_committed == 2
    assert check.judge(sent, "bench", [*objects, objects[0]._replace(key="p/again.bin")]).objects_extra == 1
    assert check.judge(sent, "bench", [objects[0], *objects[2:]]).manifests_bad == 1
    assert check.judge(sent, "other", objects).manifests_bad == 6
    assert check.judge(sent, "bench", [objects[0], objects[1]._replace(body=b"{"), *objects[2:]]).manifests_bad == 2


def test_the_tampering_changes_one_thing_and_keeps_the_size():
    assert run.altered(b"abc") == b"acc"
    sent, objects = archive(1)
    body = run.altered_manifest(objects[1].body)
    assert len(body) == len(objects[1].body)
    assert check.judge(sent, "bench", [objects[0], objects[1]._replace(body=body)]).manifests_bad


# --------------------------------------------------------------- handshakes

CLIENT, SERVER = "192.168.0.3", "192.168.0.10"


def server_hello(group=0x11EC, cipher=0x1301, version=0x0304, random=b"r" * 32, resumed=False):
    extensions = b""
    if version == 0x0304:
        extensions += struct.pack("!HHH", 43, 2, version) + struct.pack("!HHHH", 51, 4, group, 0)
    if resumed:
        extensions += struct.pack("!HHH", 41, 2, 0)
    body = (b"\x03\x03" + random + b"\x00" + struct.pack("!HB", cipher, 0) + struct.pack("!H", len(extensions))
            + extensions)
    message = b"\x02" + len(body).to_bytes(3, "big") + body
    return b"\x16\x03\x03" + struct.pack("!H", len(message)) + message


def packet(when, source, source_port, target, target_port, sequence, acknowledged, flags, payload=b""):
    tcp = struct.pack("!HHIIBBHHH", source_port, target_port, sequence, acknowledged, 5 << 4, flags, 0, 0, 0) + payload
    ip = struct.pack("!BBHHHBBH", 0x45, 0, 20 + len(tcp), 0, 0, 64, 6, 0) + bytes(
        int(part) for address in (source, target) for part in address.split(".")) + tcp
    frame = b"\0" * 12 + b"\x08\x00" + ip
    return struct.pack("<IIII", int(when), round(when % 1 * 1e6), len(frame), len(frame)) + frame


def handshake(port, hellos, began=100.0, syns=1, pieces=1):
    out = [packet(began + 0.001 * n, CLIENT, port, SERVER, 443, 7, 0, 2) for n in range(syns)]
    out.append(packet(began + 0.080, SERVER, 443, CLIENT, port, 2**32 - 3, 8, 18))
    out.append(packet(began + 0.081, CLIENT, port, SERVER, 443, 8, 2**32 - 2, 24, b"\x16client"))
    at = 2**32 - 2
    for number, hello in enumerate(hellos):
        size = -(-len(hello) // pieces)
        for start in range(0, len(hello), size):
            piece = hello[start:start + size]
            out.append(packet(began + 0.181 + number, SERVER, 443, CLIENT, port, at % 2**32, 9, 24, piece))
            at += len(piece)
    return b"".join(out)


HEADER = b"\xd4\xc3\xb2\xa1" + struct.pack("<HHiIII", 2, 4, 0, 0, 65535, 1)


def test_a_handshake_says_version_group_cipher_and_times():
    found, fault = capture.columns(HEADER + handshake(5000, [server_hello()]), 443, 0, 4)
    assert not fault
    assert (found["tls_version"], found["tls_group"], found["tls_cipher"]) == (
        "TLSv1.3=1", "X25519MLKEM768=1", "TLS_AES_128_GCM_SHA256=1")
    assert (found["rtt_engine_ms"], found["tls_first_reply_ms"]) == ("80.00", "100.00")
    assert (found["connections"], found["handshakes"], found["handshakes_per_batch"]) == (1, 1, "0.2500")


def test_what_a_capture_does_not_show_is_said_and_not_guessed():
    data = HEADER + handshake(5000, []) + handshake(5001, [server_hello(version=0x0303)], syns=2)
    found, fault = capture.columns(data, 443, 0, 0)
    assert not fault and (found["connections"], found["handshakes"], found["handshakes_unread"]) == (2, 1, 1)
    assert found["tls_version"] == "TLSv1.2=1; unread=1" and found["tls_group"] == "not measured=1; unread=1"
    assert found["tls_cipher"] == "TLS_AES_128_GCM_SHA256=1; unread=1"
    assert found["handshakes_per_batch"] == kind.NOT_MEASURED
    assert capture.connections(data, 443)[1].rtt_ms is None


WHOLE = HEADER + handshake(5000, [server_hello()])


@pytest.mark.parametrize("captured, received, dropped, lost", [
    (12, 12, 0, 0), (0, 31, 0, 31), (30, 31, 0, 1), (9, 12, 3, 3), (12, 12, 2, 2)])
def test_a_packet_that_tcpdump_saw_and_did_not_write_is_lost(captured, received, dropped, lost):
    said = (f"tcpdump: listening on eth0\n{captured} packets captured\n{received} packets received by filter\n"
            f"{dropped} packets dropped by kernel\n")
    assert rig.packets_lost(said) == lost
    assert rig.packets_lost(said.partition("received")[0]) is None


@pytest.mark.parametrize("data, dropped, words", [
    (HEADER, 0, "read no handshake"), (HEADER + handshake(5000, []), 0, "read no handshake (1 connections"),
    (WHOLE, 3, "lost 3 packets"), (WHOLE, None, "did not say"), (WHOLE[:-5], 0, "ends inside a packet"),
    (WHOLE + b"\0" * 9, 0, "ends inside a packet"), (b"", 0, "not a capture")])
def test_a_capture_that_cannot_be_trusted_measures_nothing(data, dropped, words):
    found, fault = capture.columns(data, 443, dropped, 4)
    assert words in fault
    assert {found[name] for name in capture.COLUMNS} == {kind.NOT_MEASURED}
    assert found["capture_dropped"] == (kind.NOT_MEASURED if dropped is None else dropped)


def test_a_retry_a_split_reply_a_resumption_and_a_port_used_again():
    data = (HEADER + handshake(5000, [server_hello(random=capture.RETRY, group=0x001D), server_hello()])
            + handshake(5001, [server_hello(group=0x001D, resumed=True)], pieces=3))
    first, second = capture.connections(data, 443)
    assert first.hello.group == "X25519MLKEM768" and not first.hello.retry
    assert second.hello.group == "x25519" and second.hello.resumed
    with pytest.raises(ValueError):
        capture.connections(b"no capture at all, but long enough", 443)


# ------------------------------------------------------------- the engine


def test_the_log_gives_commits_verifications_and_errors():
    log = rig.Log()
    for message, batch, level in (("verification_passed", "a", "INFO"), ("source_committed", "a", "INFO"),
                                  ("source_committed", "bench", "INFO"), ("recovered: source_committed", "c", "INFO"),
                                  ("batch failed", "d", "ERROR")):
        log.line(json.dumps({"timestamp": "2027-01-02T03:04:05.250Z", "level": level,
                             "fields": {"message": message, "batch_id": batch}}))
    log.line("invalid peer certificate: UnknownIssuer")
    assert set(log.committed) == {"a", "bench", "c"} and log.committed["a"] % 1 == 0.25
    assert log.unverified_commits == 1 and log.failed == 1
    assert log.mentions("certificate|UnknownIssuer") and not log.mentions("timeout")


def test_the_ledger_copy_gives_files_classes_and_open_uploads(tmp_path):
    connection = sqlite3.connect(str(tmp_path / "vtop.db"))
    connection.execute("CREATE TABLE batches (source_name, state, verification_class)")
    connection.executemany("INSERT INTO batches VALUES (?, ?, ?)", [
        ("/data/files/f1.bin", "source_committed", "strong"), ("/data/files/f2.bin", "source_committed", "weak"),
        ("/data/files/f3.bin", "uploaded", "strong")])
    connection.commit()
    connection.close()
    (tmp_path / "work" / "x").mkdir(parents=True)
    (tmp_path / "work" / "x" / "s.json").write_text('{"object_uri": "s3://bench/p/1", "upload_id": "u"}')
    (tmp_path / "work" / "x" / "torn.json").write_text('{"object_uri": "s3')
    found = rig.read_ledger(str(tmp_path), "bench")
    assert found == ({"f1.bin", "f2.bin"}, {"f1.bin"}, [("p/1", "u")])


def test_a_calibration_that_received_nothing_is_an_error_and_not_a_rate():
    assert rig.delivered_mbps({"end": {"sum_received": {"bytes": 7_500_000, "seconds": 6.0}}}) == 10.0
    for end in ({}, {"sum_received": {"bytes": 0, "seconds": 6.0}}):
        with pytest.raises(RuntimeError):
            rig.delivered_mbps({"end": end})


# -------------------------------------------------------------- money, S3's side


def test_the_estimate_counts_requests_and_bytes_per_region():
    size = 20 * 1024**2
    large = cost.run_traffic(48, size, scrub=True)
    assert large.puts == 48 * (3 + 2 + 1) + 6 and large.bytes_out == 48 * size
    assert large.bytes_back == 3 * large.bytes_out  # the engine, the harness, and scrub
    assert large.deleted == 96 and large.engine == 48 * (6 + 5 + 2 + 3)
    assert large.gets == 48 * 12  # as the lab's store counted for each file
    small = cost.run_traffic(10_000, 4096, scrub=True)
    assert small.gets == 10_000 * 10
    assert small.puts == 20_000 + 4 + 2 * 21 and small.bytes_back == 10_000 * 4096
    killed, plain = (cost.run_traffic(48, size, False, killed=cut) for cut in (True, False))
    assert killed.bytes_out - plain.bytes_out == 8 * size
    tampered, plain = (cost.run_traffic(6, size, True, tampered=changed) for changed in (True, False))
    assert tampered.bytes_back - plain.bytes_back == 6 * size * (4 + 2)  # four scrubs, two readings
    traffic = cost.Traffic(1000, 1000, 1000, 0, 10**9, 10**9)
    assert cost.region_usd("us-east-1", traffic) == pytest.approx(0.005 + 0.0004 + 0.003)
    assert cost.region_usd("ap-southeast-2", traffic) == pytest.approx(0.02 + 0.098 + 0.0055 + 0.00044 + 0.003)


def test_the_rounds_extras_cover_the_most_the_limits_let_it_cost():
    likely = sum(cost.region_usd(region, traffic) for name in REAL
                 for region, traffic in cost.plan_traffic(every_plan()[name]).items())
    most = sum(cost.worst_usd(every_plan()[name]) for name in REAL)
    with open(os.path.join(os.path.dirname(HERE), "aws", "rounds", "regions.json"), encoding="utf-8") as handle:
        assert 0 < likely < most <= json.load(handle)["extras_usd"]


def test_a_price_nobody_has_read_is_said_to_be_so(capsys):
    assert cost.main(["smoke"]) == 0
    lines = capsys.readouterr().out.splitlines()
    for region in cost.PRICES:
        line = next(text for text in lines if text.strip().startswith(region))
        assert ("price not confirmed" in line) is (region in cost.UNCONFIRMED), region
    assert set(cost.UNCONFIRMED) == {"eu-west-1", "ap-southeast-2"}
    with open(os.path.join(HERE, "README.md"), encoding="utf-8") as handle:
        assert "price not confirmed" in handle.read()
    assert re.search(r"--expected \d+,\d+,\d+,\d+$", lines[-1])


def event(number, **changes):
    return {"eventID": str(number), "eventName": "PutObject", "eventTime": f"2027-01-02T03:04:{number:02}Z",
            "userAgent": "[aws-sdk-rust/1.3 ua/2.1]",
            "requestParameters": {"bucketName": "b"},
            "tlsDetails": {"tlsVersion": "TLSv1.3", "cipherSuite": "TLS_AES_128_GCM_SHA256",
                           "keyExchange": "X25519MLKEM768"}, **changes}


def test_the_tally_counts_the_engines_requests_once():
    found = cloudtrail.tally([event(1), event(1), event(2), event(3, userAgent="Boto3/1.34")], ["b"], [2])
    said = found["buckets"]["bucket 1"]
    assert found["verdict"] == "ok" and (said["requests"], said["expected"]) == (2, 2)
    assert (said["first"], said["last"]) == ("2027-01-02T03:04:01Z", "2027-01-02T03:04:02Z")


def test_a_log_that_has_not_arrived_in_full_is_no_result(capsys):
    events = [event(number) for number in range(9)]
    assert cloudtrail.tally(events, ["b"], [10])["verdict"] == "ok"
    assert cloudtrail.tally(events, ["b"], [11])["verdict"] == "NO RESULT"
    for given in ("", "5", "5,0"):
        assert cloudtrail.main(["tally", "--log-bucket", "logs", "--buckets", "a,b", "--expected", given]) == 2
    assert "--expected needs one number for each bucket" in capsys.readouterr().err


@pytest.mark.parametrize("events, buckets, verdict", [
    ([], ["b"], "NO RESULT"), ([event(1)], [], "NO RESULT"), ([event(1)], ["b", "c"], "NO RESULT"),
    ([event(1), event(2, tlsDetails=None)], ["b"], "NO RESULT"),
    ([event(1), event(2, tlsDetails={"tlsVersion": "TLSv1.3", "keyExchange": "x25519"})], ["b"], "CLASSICAL"),
    ([event(1, tlsDetails={"tlsVersion": "TLSv1.2", "keyExchange": "X25519MLKEM768"})], ["b"], "CLASSICAL")])
def test_a_tally_that_shows_less_than_hybrid_everywhere_is_not_ok(events, buckets, verdict):
    assert cloudtrail.tally(events, buckets, [1] * len(buckets))["verdict"] == verdict


@pytest.mark.parametrize("action", ["start", "tally", "stop"])
def test_the_printed_script_is_whole(action, capsys):
    assert cloudtrail.main([action, "--log-bucket", "logs", "--buckets", "a,b", "--expected", "1,2",
                            "--print-script"]) == 0
    text = capsys.readouterr().out
    compile(text, "printed", "exec")
    assert f"result = {action}(" in text and "argparse" not in text


# ------------------------------------------------------- buckets, and whose


class Answer(Exception):
    """What boto3 raises, without boto3."""

    def __init__(self, status, code):
        super().__init__(code)
        self.response = {"ResponseMetadata": {"HTTPStatusCode": status}, "Error": {"Code": code}}


class Buckets:
    """An S3 client that knows buckets, their tags and their keys, and writes down what changes them."""

    exceptions = types.SimpleNamespace(ClientError=Answer)

    def __init__(self, buckets=None, foreign=()):
        self.buckets, self.foreign, self.changed = buckets or {}, foreign, []

    def head_bucket(self, Bucket):
        if Bucket in self.foreign:
            raise Answer(403, "403")
        if Bucket not in self.buckets:
            raise Answer(404, "404")

    def get_bucket_tagging(self, Bucket):
        if not self.buckets[Bucket].get("tags"):
            raise Answer(404, "NoSuchTagSet")
        return {"TagSet": self.buckets[Bucket]["tags"]}

    def create_bucket(self, Bucket, **_place):
        self.changed.append("create")
        self.buckets.setdefault(Bucket, {})  # as us-east-1 answers for a bucket you own

    def put_bucket_tagging(self, Bucket, Tagging):
        self.changed.append("tag")
        self.buckets[Bucket]["tags"] = Tagging["TagSet"]

    def put_bucket_lifecycle_configuration(self, Bucket, LifecycleConfiguration):
        self.changed.append("lifecycle")
        self.buckets[Bucket]["rules"] = LifecycleConfiguration["Rules"]

    def get_paginator(self, call):
        def paginate(Bucket, Prefix=""):
            keys = self.buckets[Bucket].get("keys", []) if call == "list_objects_v2" else []
            yield {"Contents": [{"Key": key} for key in keys if key.startswith(Prefix)]}
        return types.SimpleNamespace(paginate=paginate)

    def delete_objects(self, Bucket, Delete):
        self.changed.append("delete objects")
        self.buckets[Bucket]["keys"] = []
        return {}

    def delete_bucket(self, Bucket):
        self.changed.append("delete bucket")
        del self.buckets[Bucket]

    def __getattr__(self, name):
        if name.startswith("put_"):
            return lambda **_given: self.changed.append(name)
        raise AttributeError(name)


@pytest.fixture
def no_boto(monkeypatch):
    """The names that check.py imports from botocore, on a machine without it."""
    monkeypatch.setitem(sys.modules, "botocore", types.ModuleType("botocore"))
    errors = types.ModuleType("botocore.exceptions")
    errors.ClientError, errors.BotoCoreError = Answer, type("BotoCoreError", (Exception,), {})
    monkeypatch.setitem(sys.modules, "botocore.exceptions", errors)


def store_of(client, bucket="b"):
    store = object.__new__(check.Store)
    store.region, store.bucket, store.client = "us-east-1", bucket, client
    return store


def test_a_bucket_is_made_only_when_it_is_not_there_and_is_tagged_at_once(no_boto):
    client = Buckets()
    run.prepare_bucket(store_of(client), by_prefix=True)
    assert client.changed[:2] == ["create", "tag"] and "lifecycle" in client.changed
    rule = client.buckets["b"]["rules"][0]
    assert rule["Expiration"] == {"Days": 3} and rule["Filter"] == {"Prefix": ""}
    assert rule["AbortIncompleteMultipartUpload"] == {"DaysAfterInitiation": 1} and rule["Status"] == "Enabled"
    client.changed.clear()
    run.prepare_bucket(store_of(client), by_prefix=True)  # the second time it is ours
    assert "create" not in client.changed and "lifecycle" in client.changed
    foreign = Buckets(foreign=("b",))
    with pytest.raises(Answer):
        run.prepare_bucket(store_of(foreign), by_prefix=True)
    assert not foreign.changed


def test_a_bucket_that_no_run_made_is_not_touched(no_boto, capsys):
    for tags in ([], [{"Key": "owner", "Value": "finance"}]):
        client = Buckets({"b": {"tags": tags, "keys": ["payroll"]}})
        with pytest.raises(plans.PlanRefused, match="no tag"):
            run.prepare_bucket(store_of(client), by_prefix=True)
        assert run.remove_buckets([store_of(client)]) == 1
        assert client.changed == [] and client.buckets["b"]["keys"] == ["payroll"]
    assert "NOT removed" in capsys.readouterr().err
    kit = Buckets({"b": {}})
    run.prepare_bucket(store_of(kit), by_prefix=False)
    assert kit.changed == []
    with pytest.raises(plans.PlanRefused, match="not there"):
        run.prepare_bucket(store_of(Buckets()), by_prefix=False)
    ours = Buckets({"b": {"tags": [check.TAG], "keys": ["x"]}})
    assert run.remove_buckets([store_of(ours), store_of(Buckets())]) == 0 and not ours.buckets


class Trail:
    def __init__(self, bucket="logs"):
        self.bucket, self.calls = bucket, []

    def get_trail(self, Name):
        return {"Trail": {"S3BucketName": self.bucket}}

    def get_trail_status(self, Name):
        return {"IsLogging": True}

    def __getattr__(self, name):
        return lambda **_given: self.calls.append(name)


def aws_with(client, trail=None):
    account = types.SimpleNamespace(get_caller_identity=lambda: {"Account": "1" * 4})
    return {"s3": client, "cloudtrail": trail or Trail(), "sts": account}


def test_the_trail_takes_no_bucket_that_exists_and_deletes_none_it_did_not_make():
    owned = Buckets({"logs": {"keys": ["payroll"]}})
    with pytest.raises(RuntimeError, match="exists"):
        cloudtrail.start(aws_with(owned), "t", "logs", ["a"])
    with pytest.raises(Answer):
        cloudtrail.start(aws_with(Buckets(foreign=("logs",))), "t", "logs", ["a"])
    assert owned.changed == []
    client = Buckets()
    assert cloudtrail.start(aws_with(client), "t", "logs", ["a"]) == {"logging": True, "buckets": 1}
    assert client.changed[:2] == ["create", "tag"]
    client.buckets["logs"]["keys"] = ["AWSLogs/1", "AWSLogs/2"]
    client.changed.clear()
    kept = {"logs": {**client.buckets["logs"], "keys": ["AWSLogs/1", "report.txt"]}}
    for buckets, words in ((kept, "outside AWSLogs/"), ({"logs": {"tags": [check.TAG], "keys": []}}, "did not make")):
        other = Buckets(buckets)
        assert words in cloudtrail.stop(aws_with(other), "t", "logs")["left"]["log bucket"]
        assert other.changed == []
    elsewhere = Trail("another")
    assert "another bucket" in cloudtrail.stop(aws_with(Buckets(kept), elsewhere), "t", "logs")["left"]["trail"]
    assert elsewhere.calls == []
    assert cloudtrail.stop(aws_with(client), "t", "logs") == {"left": {}} and not client.buckets


# ------------------------------------------------- scrub's and the audit's words


def scrub_report(**changes):
    results = dict.fromkeys(("ok", "limited", "missing", "mismatched", "unauthenticated", "unreadable"), 0)
    results.update(changes.pop("results", {"ok": 4}))
    return json.dumps({"committed_rows": 4, "checked": 4, "results": results, "findings": [], "passed": True,
                       **changes})


@pytest.mark.parametrize("code, printed, text", [
    (0, scrub_report(), "clean"),
    (3, scrub_report(results={"ok": 3, "mismatched": 1}, passed=False), "mismatched=1"),
    (3, scrub_report(results={"unreadable": 4}, passed=False), "could not look: unreadable=4"),
    (3, scrub_report(results={"missing": 1, "unreadable": 3}, passed=False), "missing=1, unreadable=3"),
    (0, scrub_report(results={"limited": 4}), "could not look: limited=4"),
    (3, scrub_report(checked=2, results={"ok": 2}, passed=False, incomplete={"checked": 2}),
     "could not look: 2 of 4 batches checked, exit 3; it stopped early"),
    (0, scrub_report(checked=0, committed_rows=0, results={}), "could not look: 0 of 0 batches checked, exit 0"),
    (1, "", "could not look: exit 1: no such ledger"),
    (0, "[]", "could not look: exit 0: no such ledger")])
def test_a_scrub_that_could_not_look_found_nothing(code, printed, text):
    assert run.read_scrub(code, printed, "x\nno such ledger\n").text == text


def audit_report(storage=(), holes=(), **changes):
    return json.dumps({"units": [{"failed_holes": list(holes), "unexplained_holes": []}], "storage": list(storage),
                       **changes})


@pytest.mark.parametrize("code, printed, begins", [
    (0, audit_report(), "clean"),
    (3, audit_report([{"problem": "not readable: timed out"}]), "could not look: 1 not checked: not readable: timed"),
    (3, audit_report([{"problem": "gone", "kind": "not_checked"}]), "could not look: "),
    (3, audit_report([{"problem": "not readable: x"}, {"problem": "5 bytes stored, the ledger recorded 6"}]),
     "exit 3: 1 objects or manifests, 0 holes: 5 bytes stored"),
    (3, audit_report(holes=[{}]), "exit 3: 0 objects or manifests, 1 holes"),
    (3, audit_report(storage_incomplete={"error": "locked"}), "could not look: "),
    (1, "", "could not look: exit 1: no such ledger")])
def test_an_audit_that_could_not_look_found_nothing(code, printed, begins):
    assert run.read_audit(code, printed, "no such ledger").startswith(begins)


@pytest.mark.parametrize("text, found, uris, harness, begins", [
    ("mismatched=1", {"mismatched": 1}, {"s3://b/k"}, True, "found: mismatched=1"),
    ("clean", {}, set(), True, "missed by scrub"), ("clean", {}, set(), False, "missed by scrub and the harness"),
    ("mismatched=1", {"mismatched": 1}, {"s3://b/k"}, False, "missed by the harness"),
    ("mismatched=1", {"mismatched": 1}, {"s3://b/other"}, True, "could not look: scrub says mismatched=1"),
    ("missing=1", {"missing": 1}, {"s3://b/k"}, True, "could not look: scrub says missing=1"),
    ("could not look: unreadable=4", {"unreadable": 4}, {"s3://b/k"}, True, "could not look: unreadable=4")])
def test_only_the_right_class_at_the_right_place_is_a_find(text, found, uris, harness, begins):
    said = run.found_or_not(run.Scrubbed(text, found, uris), {"mismatched": 1}, "s3://b/k", harness)
    assert said.startswith(begins)


# ------------------------------------------- whole runs, with a rig that is none


class Memory:
    """A bucket in memory. `faults` maps a method to what it raises."""

    bucket = "region-lab"

    def __init__(self, objects=None, faults=None):
        self.objects, self.faults, self.uploads, self.aborted = dict(objects or {}), faults or {}, set(), []

    def _try(self, name):
        if name in self.faults:
            raise self.faults[name]

    def keys(self, prefix):
        return sorted(key for key in self.objects if key.startswith(prefix))

    def get(self, key):
        return self.objects[key]

    def put(self, key, body):
        self.objects[key] = body

    def read_all(self, prefix):
        self._try("read_all")
        return [check.Object(key, len(self.objects[key]), hashlib.sha256(self.objects[key]).hexdigest(),
                             self.objects[key]) for key in self.keys(prefix)]

    def empty(self, prefix):
        self._try("empty")
        for key in self.keys(prefix):
            del self.objects[key]

    def in_progress(self, sessions):
        return len(set(sessions) & self.uploads)

    def unfinished(self, prefix, sessions=()):
        return set(self.uploads)

    def abort(self, uploads):
        self.aborted += uploads
        self.uploads -= set(uploads)


class NoRig:
    """The rig's calls, answered by an engine that archives every file at once and is honest unless told otherwise."""

    def __init__(self, work, store):
        self.work, self.store, self.calls = str(work), store, []
        self.capture, self.dropped, self.unverified, self.moved, self.failed = WHOLE, 0, False, 1000, 0
        self.rate, self.shown, self.refuses = [9.7], ["as installed"], False
        self.faults, self.lives, self.stops_at, self.harness, self.scrubs = {}, 0, None, None, []
        os.makedirs(self.path("files"))

    def path(self, *parts):
        return os.path.join(self.work, *parts)

    def _call(self, name):
        self.calls.append(name)
        if self.faults.get(name):
            raise self.faults[name].pop(0)

    def __getattr__(self, name):
        def call(*_arguments):
            self._call(name)
            return self.path("generated") if name == "path" else None
        if name in ("write_config", "fresh_state", "discard", "kill", "stop", "offload"):
            return call
        raise AttributeError(name)

    def write_config(self, text):
        self.prefix = re.search(r'prefix: "(.*)"', text)[1]

    def round_trip_ms(self, _target):
        self._call("round_trip_ms")
        return 80.0

    def shape(self, action, *_arguments):
        self._call("shape " + action)
        if action == "show":
            return self.shown.pop() if len(self.shown) > 1 else self.shown[0]
        return "0"

    def calibrate(self):
        self._call("calibrate")
        return self.rate.pop() if len(self.rate) > 1 else self.rate[0]

    def retransmitted(self):
        return 0

    def traffic(self):
        return (self.moved * self.calls.count("start"), 0)

    @contextlib.contextmanager
    def captured(self, _port, into):
        yield
        into.update(data=self.capture, dropped=self.dropped)

    def start(self, _environment):
        self._call("start")
        self.left_before = self.store.keys(self.prefix)
        return 0.0

    def restart(self):
        self.stops_at = None
        self.lives += 1
        return 0.0

    def follow(self, log, since=None):
        self.committed = set()
        if self.refuses:
            log.line("invalid peer certificate: UnknownIssuer")
            return types.SimpleNamespace(join=lambda _seconds: None)
        files = sorted(self.harness.sent)
        done = files[:self.stops_at] if since is None else files[1:]
        for number in range(self.failed):
            log.line(json.dumps({"level": "ERROR", "fields": {"message": "batch failed", "batch_id": f"x{number}"}}))
        for name in done:
            with open(self.path("files", name), "rb") as handle:
                body = handle.read()
            key = f"{self.prefix}/{name}"
            self.store.objects[key] = body
            self.store.objects[key + check.MANIFEST] = json.dumps({
                "object": {"uri": f"s3://region-lab/{key}", "size_bytes": len(body), "checksum_algorithm": "sha256",
                           "checksum": hashlib.sha256(body).hexdigest()},
                "source_progress": {"path": f"/data/files/{name}"}}).encode()
            for message in ("verification_passed",) * (not self.unverified) + ("source_committed",):
                log.line(json.dumps({"timestamp": "1970-01-01T00:00:08Z", "level": "INFO",
                                     "fields": {"message": message, "batch_id": name}}))
        self.committed = {os.path.basename(key) for key in self.store.keys(self.prefix) if key.endswith(".bin")}
        return types.SimpleNamespace(join=lambda _seconds: None)

    def running(self):
        return True

    def ledger(self, _bucket):
        return rig.Ledger(self.committed, self.committed, sorted(self.store.uploads))

    def command(self, _settings, name, *_arguments):
        if name == "scrub" and self.scrubs:
            return self.scrubs.pop(0)
        rows = len(self.committed)
        return 0, audit_report() if name != "scrub" else scrub_report(committed_rows=rows, checked=rows,
                                                                     results={"ok": rows}), ""


@pytest.fixture
def lab_run(tmp_path, monkeypatch):
    """run(cell, link) -> the row's columns, of a harness whose rig and store are in memory."""
    monkeypatch.setattr(run, "WORKLOADS", {"large": (3, 4096), "small": (3, 4096)})
    monkeypatch.setattr(run.time, "sleep", lambda _seconds: None)
    plan = json.loads(json.dumps(every_plan()["lab"]))
    for cell in plan["cells"]:
        for variant in [cell["params"], *cell["variants"]]:
            variant.update(files=3, timeout_minutes=0.02)
    (tmp_path / "run").mkdir()
    schema.ensure_header(str(tmp_path / "run" / "region.csv"), kind.KIND)
    store = Memory()
    the_rig = NoRig(tmp_path / "work", store)
    harness = run.Harness(the_rig, {"lab": rig.target("lab", "region-lab")._replace(port=443)}, str(tmp_path / "run"),
                          {"plan": plan, "run_id": "r"})
    the_rig.harness, harness.stores["lab"] = harness, store
    monkeypatch.setattr(harness, "proven", lambda _region: True)

    def go(cell="smoke", link="full"):
        item = next(i for i in plans.schedule(plan, kind.KIND) if (i.cell, i.variant["link"]) == (cell, link))
        out = harness.execute(item)
        row = {**dict.fromkeys(kind.METRIC_COLUMNS, ""), **item.variant, "cell": cell, "status": "ok", "note": "",
               **out}
        return {name: str(value) for name, value in row.items()}

    go.rig, go.store, go.harness, go.plan = the_rig, store, harness, plan
    return go


@pytest.mark.parametrize("link", ["full", "limited", "limited-policed"])
def test_a_clean_run_is_ok_and_its_row_passes_its_own_check(lab_run, link):
    row = lab_run(link=link)
    assert row["status"] == "ok", row["note"]
    assert kind.check_row(row) == []
    assert row["archived_mbps"] == f"{3 * 4096 * 8 / 1e6 / 8:.3f}"
    assert bool(row["archived_share_of_link"]) is (link != "full")
    assert lab_run.store.objects == {}
    # The objects are gone, and the row can still be counted again.
    key = schema.row_key({"system": "vtop", "profile": "strong", "repetition": "1", **row}, kind.KIND)
    assert row_evidence.why_not(lab_run.harness.run_dir, key, row) is None
    kept = list(row_evidence.read(os.path.join(row_evidence.folder(lab_run.harness.run_dir, key), row_evidence.STORED)))
    assert [line["named"] for line in kept[1:] if line["what"] == "data"] == [True] * 3
    assert "region-lab" not in json.dumps(kept)


def test_a_capture_that_saw_nothing_makes_the_row_no_result(lab_run):
    for data, dropped in ((HEADER, 0), (WHOLE, 2), (WHOLE[:-3], 0)):
        lab_run.rig.capture, lab_run.rig.dropped = data, dropped
        row = lab_run()
        assert row["status"] == "refused" and row["note"].startswith(kind.NO_RESULT + "the handshakes were not")
        assert row["handshakes_per_batch"] == row["tls_group"] == kind.NOT_MEASURED
        assert kind.check_row({**row, "status": "ok"})


def test_a_link_that_was_not_one_link_makes_the_row_no_result(lab_run):
    lab_run.rig.shown = ["another", "as installed"]
    row = lab_run(link="limited")
    assert row["status"] == "refused" and "NO RESULT: the shaper changed during the run" in row["note"]
    assert row["shaper_drops"] == ""
    lab_run.rig.shown, lab_run.rig.rate = ["as installed"], [4.8, 9.7]
    row = lab_run(link="limited")
    assert row["status"] == "refused" and "more than 10% apart: not one link" in row["note"]


@pytest.mark.parametrize("uploads, committed, words", [
    (set(), 1, "and 0 uploads were in progress"), ({("k", "upload")}, 3, "when 3 of 3 files were committed")])
def test_a_kill_that_did_not_come_during_an_upload_is_no_result(lab_run, uploads, committed, words):
    lab_run.rig.stops_at, lab_run.store.uploads = committed, uploads
    row = lab_run("kill")
    assert row["status"] == "refused" and row["note"].startswith("NO RESULT: the kill came") and words in row["note"]


def test_only_an_engine_that_stores_nothing_and_says_why_has_certificate_checks(lab_run):
    row = lab_run("untrusted")
    assert row["status"] == "failed" and row["tls_verify"] == "off" and "certificate checks are off" in row["note"]
    lab_run.rig.refuses = True
    row = lab_run("untrusted")
    assert (row["status"], row["tls_verify"], row["objects_committed"]) == ("ok", "on", "0")
    key = schema.row_key({"system": "vtop", "profile": "strong", "repetition": "1", **row}, kind.KIND)
    assert row_evidence.why_not(lab_run.harness.run_dir, key, row) is None
    assert kind.check_row(row) == []
    lab_run.rig.faults["round_trip_ms"] = [OSError("timed out")] * 2
    assert lab_run("untrusted")["status"] == "ok"  # it sends nothing, so it is tried again


def test_a_commit_before_its_verification_fails_the_row(lab_run):
    lab_run.rig.unverified = True
    row = lab_run()
    assert row["status"] == "failed" and "3 sources were committed before their batch was verified" in row["note"]


def test_the_shape_is_cleared_whatever_happens(lab_run):
    lab_run(link="limited")
    assert lab_run.rig.calls[-2:] == ["shape clear", "discard"]
    lab_run.rig.faults["start"] = [OSError("no engine")]
    lab_run.rig.calls.clear()
    assert lab_run(link="limited")["status"] == "refused"
    assert lab_run.rig.calls[-2:] == ["shape clear", "discard"]


def test_what_a_cut_off_attempt_left_is_gone_before_the_engine_starts(lab_run):
    prefix = "r/smoke-whole-file-lab-full-large-1"
    lab_run.store.objects[prefix + "/old.bin"] = b"of the run that was cut off"
    row = lab_run()
    assert lab_run.rig.left_before == [] and row["status"] == "ok", row["note"]
    lab_run.store.faults["empty"] = PermissionError("denied")
    lab_run.rig.calls.clear()
    with pytest.raises(run.CannotClear, match="could not be removed"):
        lab_run()
    assert "start" not in lab_run.rig.calls


def test_a_kill_counts_and_aborts_the_uploads_that_recovery_left(lab_run):
    lab_run.rig.stops_at = 1
    lab_run.store.uploads = {("k", "upload")}
    row = lab_run("kill", "limited")
    assert row["status"] == "ok", row["note"]
    assert kind.check_row(row) == []
    assert row["uploads_left_after_recovery"] == "1" and lab_run.store.aborted == [("k", "upload")]
    assert row["archived_mbps"] == row["archived_share_of_link"] == ""


def test_an_engine_that_goes_past_its_limits_is_stopped(lab_run):
    lab_run.rig.stops_at, lab_run.rig.failed = 1, cost.MAX_FAILED_BATCHES + 1
    row = lab_run()
    assert row["status"] == "failed" and f"when {cost.MAX_FAILED_BATCHES + 1} batches failed" in row["note"]
    lab_run.rig.failed, lab_run.rig.moved = 0, 10**10
    row = lab_run()
    assert row["status"] == "failed" and "bytes, more than the" in row["note"]
    assert int(row["engine_sent_bytes"]) >= 10**10


def test_what_earlier_runs_repeated_is_taken_from_the_later_ones(lab_run):
    path = os.path.join(lab_run.harness.run_dir, "region.csv")
    whole = lab_run.harness.spare("lab")
    assert whole == cost.spare_bytes(lab_run.plan, "lab") > cost.SPARE_BYTES
    item = next(i for i in plans.schedule(lab_run.plan, kind.KIND) if i.cell == "tamper")
    row = {**item.variant, "cell": "tamper", "system": "vtop", "profile": "strong", "repetition": "1",
           "status": "failed", "note": "x", "engine_sent_bytes": whole, "engine_received_bytes": run.expected(item)}
    schema.append_row(path, kind.KIND, row)
    assert lab_run.harness.spare("lab") == 0
    with pytest.raises(run.runner.CellRefused, match="NO RESULT: earlier runs used up"):
        lab_run()


def test_one_lost_probe_costs_a_row_and_a_dead_network_the_stage(lab_run):
    lab_run.rig.faults["round_trip_ms"] = [OSError("timed out")]
    row = lab_run()
    assert row["status"] == "refused" and "NO RESULT: the harness could not do its part: OSError" in row["note"]
    lab_run.store.faults["read_all"] = RuntimeError("the store went away")
    assert lab_run()["status"] == "refused"
    del lab_run.store.faults["read_all"]
    lab_run.rig.faults["calibrate"] = [RuntimeError("no answer")]
    with pytest.raises(RuntimeError):  # the third in a row
        lab_run(link="limited")
    assert lab_run()["status"] == "ok"
    lab_run.rig.faults["round_trip_ms"] = [OSError("timed out")]
    assert lab_run()["status"] == "refused"  # the count began again


def tampered(lab_run, *scrubs):
    """The tamper cell with these answers for: clean, wrong key, altered object, altered manifest, clean."""
    lab_run.rig.scrubs = [(0 if passed else 3, scrub_report(
        committed_rows=3, checked=3, passed=passed, results=results,
        findings=[{"object_uri": "s3://region-lab/r/tamper-whole-file-lab-full-large-1/" + name,
                   "manifest_uri": "s3://region-lab/r/tamper-whole-file-lab-full-large-1/" + name + check.MANIFEST}
                  for name in sorted(lab_run.harness.sent or {"f": 0})[:1]]), "") for passed, results in scrubs]
    return lab_run("tamper")


CLEAN = (True, {"ok": 3})
KEY, OBJECT, BOOK = ((False, results) for results in (
    {"unauthenticated": 3}, {"ok": 2, "mismatched": 1}, {"ok": 2, "unauthenticated": 1}))


def test_a_tampered_archive_is_found_by_class_or_it_is_no_find(lab_run):
    lab_run()  # makes the files
    blind = (False, {"unreadable": 3})
    row = tampered(lab_run, CLEAN, KEY, OBJECT, BOOK, CLEAN)
    assert row["status"] == "ok", row["note"]
    assert (row["wrong_key"], row["altered_object"], row["altered_manifest"]) == (
        "found: unauthenticated=3", "found: mismatched=1", "found: unauthenticated=1")
    assert kind.check_row(row) == []
    for number, name in enumerate(("wrong_key", "altered_object", "altered_manifest"), 1):
        answers = [CLEAN, KEY, OBJECT, BOOK, CLEAN]
        row = tampered(lab_run, *answers[:number], blind, *answers[number + 1:])
        assert row["status"] == "refused" and f"NO RESULT: {name.replace('_', ' ')} could not look" in row["note"]
        row = tampered(lab_run, *answers[:number], CLEAN, *answers[number + 1:])
        assert row["status"] == "failed" and f"{name} was missed by scrub" in row["note"]
    row = tampered(lab_run, CLEAN, KEY, OBJECT, BOOK, OBJECT)
    assert row["status"] == "failed" and "scrub says: mismatched=1" in row["note"]


def test_the_planted_tamper_faults_come_out_as_planted(lab_run):
    lab_run()
    lab_run.harness.plant = "tamper-unseen"
    row = tampered(lab_run, CLEAN, KEY, CLEAN, CLEAN, CLEAN)
    status, words = run.PLANTED["tamper-unseen"]["tamper"]
    assert row["status"] == status and words in row["note"]


def test_the_gateway_forwards_only_what_is_named():
    lines = rig.forwarding("eth0", [443]).splitlines()
    assert "iptables -P FORWARD DROP" in lines
    accepts = [line for line in lines if line.startswith("iptables -A FORWARD") and "ESTABLISHED" not in line]
    assert lines.index("iptables -P FORWARD DROP") < lines.index(accepts[0])
    assert all(f"-s {rig.INNER}" in line and ("--dport" in line or f"-d {rig.PEER} " in line) for line in accepts)
    assert {line.split("--dport ")[1].split()[0] for line in accepts if "--dport" in line} == {"53", "443"}


# -------------------------------------------------------------- the files


def test_nothing_here_names_an_account_a_host_or_a_bucket():
    listed = subprocess.run(["git", "ls-files", "-co", "--exclude-standard", "--", "."], cwd=HERE, check=True,
                            capture_output=True, text=True).stdout.split()
    assert "run.py" in listed
    for name in listed:
        if name.startswith("results/"):
            continue
        with open(os.path.join(HERE, name), encoding="utf-8") as handle:
            text = handle.read()
        assert not re.search(r"(?<![\w.])\d{12}(?![\w.])|\b(i|ami|vpc|subnet|sg)-[0-9a-f]{8,}|AKIA|ASIA", text), name
        assert not re.search(r"vtop-bench-[0-9a-f]", text), name


def test_a_run_directory_keeps_no_bucket_and_no_account(tmp_path):
    harness = run.Harness(None, {"eu-west-1": rig.target("eu-west-1", "secret-eu-west-1")}, str(tmp_path),
                          {"plan": {}, "run_id": "r"})
    said = rig.Log()
    said.line("PUT https://secret-eu-west-1.s3.eu-west-1.amazonaws.com denied for " + "1234" * 3)
    harness.keep_log("x", said, ["secret-eu-west-1/p is wrong"])
    text = (tmp_path / "logs" / "x.txt").read_text()
    assert "secret" not in text and "1234" not in text and "BUCKET-eu-west-1" in text
