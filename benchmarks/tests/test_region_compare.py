"""The cross-region cell (#747): what must be refused, what must fail, and what a handshake says."""
from __future__ import annotations

import hashlib
import json
import os
import re
import sqlite3
import struct
import subprocess

import pytest

from compare_common import plan as plans
from compare_common import schema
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


def test_objects_that_cannot_be_deleted_do_not_end_the_round(capsys):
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
               seconds_to_complete="1", tls_verify="on")
    row.update({name: row[name] or "1" for name in kind.TLS})
    if kind.LINKS[link]:
        row.update({name: "1" for name in kind.SHAPED_COLUMNS}, calib_before_mbps="9.7", calib_after_mbps="9.7")
    if cell == "kill":
        row.update(committed_at_kill="2", uploads_in_flight_at_kill="1", seconds_to_recover="3")
    if cell == "tamper":
        row.update(dict.fromkeys(kind.TAMPER, "found"))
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
    found = capture.columns(HEADER + handshake(5000, [server_hello()]), 443, 0, 4)
    assert (found["tls_version"], found["tls_group"], found["tls_cipher"]) == (
        "TLSv1.3=1", "X25519MLKEM768=1", "TLS_AES_128_GCM_SHA256=1")
    assert (found["rtt_engine_ms"], found["tls_first_reply_ms"]) == ("80.00", "100.00")
    assert (found["connections"], found["handshakes"], found["handshakes_per_batch"]) == (1, 1, "0.2500")


def test_what_a_capture_does_not_show_is_said_and_not_guessed():
    data = HEADER + handshake(5000, []) + handshake(5001, [server_hello(version=0x0303)], syns=2)
    found = capture.columns(data, 443, 3, 0)
    assert (found["connections"], found["handshakes"], found["handshakes_unread"]) == (2, 1, 1)
    assert found["tls_version"] == "TLSv1.2=1" and found["tls_group"] == "not measured=1"
    assert found["handshakes_per_batch"] == kind.NOT_MEASURED and found["capture_dropped"] == 3
    assert capture.connections(data, 443)[1].rtt_ms is None
    assert capture.columns(HEADER, 443, 0, 1)["tls_version"] == kind.NOT_MEASURED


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
    large = cost.run_traffic(48, 20 * 1024**2, scrub=True)
    assert large.puts == 48 * (3 + 2 + 1) + 4 and large.bytes_out == 48 * 20 * 1024**2
    assert large.bytes_back == 3 * large.bytes_out  # the engine, the harness, and scrub
    small = cost.run_traffic(10_000, 4096, scrub=True)
    assert small.puts == 20_000 + 2 * 22 and small.bytes_back == 10_000 * 4096
    traffic = cost.Traffic(1000, 1000, 10**9, 10**9)
    assert cost.region_usd("us-east-1", traffic) == pytest.approx(0.005 + 0.0004 + 0.002)
    assert cost.region_usd("ap-southeast-2", traffic) == pytest.approx(0.02 + 0.098 + 0.0055 + 0.00044 + 0.002)


def test_the_rounds_extras_cover_the_transfer_and_the_requests():
    total = sum(cost.region_usd(region, traffic) for name in REAL
                for region, traffic in cost.plan_traffic(every_plan()[name]).items())
    with open(os.path.join(os.path.dirname(HERE), "aws", "rounds", "regions.json"), encoding="utf-8") as handle:
        assert 0 < total < json.load(handle)["extras_usd"]


def event(number, **changes):
    return {"eventID": str(number), "eventName": "PutObject", "userAgent": "[aws-sdk-rust/1.3 ua/2.1]",
            "requestParameters": {"bucketName": "b"},
            "tlsDetails": {"tlsVersion": "TLSv1.3", "cipherSuite": "TLS_AES_128_GCM_SHA256",
                           "keyExchange": "X25519MLKEM768"}, **changes}


def test_the_tally_counts_the_engines_requests_once():
    found = cloudtrail.tally([event(1), event(1), event(2), event(3, userAgent="Boto3/1.34")], ["b"])
    assert found["verdict"] == "ok" and found["buckets"]["bucket 1"]["requests"] == 2


@pytest.mark.parametrize("events, buckets, verdict", [
    ([], ["b"], "NO RESULT"), ([event(1)], [], "NO RESULT"), ([event(1)], ["b", "c"], "NO RESULT"),
    ([event(1), event(2, tlsDetails=None)], ["b"], "NO RESULT"),
    ([event(1), event(2, tlsDetails={"tlsVersion": "TLSv1.3", "keyExchange": "x25519"})], ["b"], "CLASSICAL"),
    ([event(1, tlsDetails={"tlsVersion": "TLSv1.2", "keyExchange": "X25519MLKEM768"})], ["b"], "CLASSICAL")])
def test_a_tally_that_shows_less_than_hybrid_everywhere_is_not_ok(events, buckets, verdict):
    assert cloudtrail.tally(events, buckets)["verdict"] == verdict


@pytest.mark.parametrize("action", ["start", "tally", "stop"])
def test_the_printed_script_is_whole(action, capsys):
    assert cloudtrail.main([action, "--log-bucket", "logs", "--buckets", "a,b", "--print-script"]) == 0
    text = capsys.readouterr().out
    compile(text, "printed", "exec")
    assert f"result = {action}(" in text and "argparse" not in text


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
