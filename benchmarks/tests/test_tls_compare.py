"""The TLS cost cell (#747): an arm that did not get its protocol, and a meter that cannot be trusted, are refused."""
from __future__ import annotations

import contextlib
import hashlib
import itertools
import json
import os
import re
import struct
import threading
import time

import pytest

from compare_common import environment, kinds, regenerate, runner, schema
from compare_common import plan as plans
from region_compare import capture, check
from region_compare import rig as base
from tls_compare import audit, figures, kind, proof, rig, run

HERE = os.path.dirname(os.path.realpath(run.__file__))
REPO = os.path.dirname(os.path.dirname(HERE))
HYBRID, CLASSICAL, PLAIN = kind.ARMS
ENGINE = "10.0.0.2"
GROUP_IDS = {name: number for number, name in capture.GROUPS.items()}
CIPHER_IDS = {name: number for number, name in capture.CIPHERS.items()}


def every_plan():
    loaded = plans.load_plans(run.PLANS)
    return {name: plans.select(loaded, name) for name in loaded["plans"]}


# ------------------------------------------------------------- made-up packets


def packet(source, target, sequence, acknowledged, flags, payload=b"", when=100.0):
    tcp = struct.pack("!HHIIBBHHH", source[1], target[1], sequence, acknowledged, 5 << 4, flags, 0, 0, 0) + payload
    ip = struct.pack("!BBHHHBBH", 0x45, 0, 20 + len(tcp), 0, 0, 64, 6, 0) + bytes(
        int(part) for address in (source[0], target[0]) for part in address.split(".")) + tcp
    frame = b"\0" * 12 + b"\x08\x00" + ip
    return struct.pack("<IIII", int(when), round(when % 1 * 1e6), len(frame), len(frame)) + frame


def pcap(*conversations):
    return b"\xd4\xc3\xb2\xa1" + struct.pack("<HHiIII", 2, 4, 0, 0, 65535, 1) + b"".join(conversations)


def record(kind_of, body):
    return b"\x16\x03\x01" + struct.pack("!H", len(body) + 4) + bytes([kind_of]) + len(body).to_bytes(3, "big") + body


def extension(number, value):
    return struct.pack("!HH", number, len(value)) + value


def client_hello(shares):
    entries = b"".join(struct.pack("!HH", GROUP_IDS[name], 32) + b"k" * 32 for name in shares)
    extensions = extension(0, b"name") + extension(51, struct.pack("!H", len(entries)) + entries)
    return record(1, b"\x03\x03" + b"r" * 32 + b"\x20" + b"s" * 32 + b"\x00\x04\x13\x01\x13\x02" + b"\x01\x00"
                  + struct.pack("!H", len(extensions)) + extensions)


def server_hello(group, version=0x0304, cipher=kind.CIPHER, resumed=False, retry=False):
    extensions = extension(43, struct.pack("!H", version)) + extension(51, struct.pack("!H", GROUP_IDS[group]))
    extensions += extension(41, b"\0\0") if resumed else b""
    return record(2, b"\x03\x03" + (capture.RETRY if retry else b"r" * 32) + b"\0"
                  + struct.pack("!H", CIPHER_IDS[cipher]) + b"\0" + struct.pack("!H", len(extensions)) + extensions)


def conversation(port, first=b"", answers=(), to=rig.ENDPOINT, closed=False, rtt=0.0004):
    client, isn, server_isn = (ENGINE, port), 7000, 9000
    out = [packet(client, to, isn, 0, 2), packet(to, client, server_isn, isn + 1, 18, when=100.0 + rtt)]
    if first:
        out.append(packet(client, to, isn + 1, server_isn + 1, 24, first))
    at = server_isn + 1
    for answer in answers:
        out.append(packet(to, client, at, isn + 1 + len(first), 24, answer))
        at += len(answer)
    if closed:
        out.append(packet(client, to, isn + 1 + len(first), at, 17))
    return b"".join(out)


def tls(port, group="X25519MLKEM768", shares=("X25519MLKEM768",), retried=False, rtt=0.0004, **hello):
    again = [server_hello(group, retry=True)] if retried else []
    return conversation(port, client_hello(shares), [*again, server_hello(group, **hello)], rtt=rtt)


def clear(port, rtt=0.0004, line=b"PUT /tls-lab/x?partNumber=1 HTTP/1.1\r\nhost: a\r\n\r\nbody"):
    return conversation(port, line, rtt=rtt)


def arm_wire(arm, rtt=0.0004):
    return pcap(*{HYBRID: (tls(1, rtt=rtt), tls(2, rtt=rtt)),
                  CLASSICAL: (tls(1, "x25519", ("X25519MLKEM768", "secp384r1"), retried=True, rtt=rtt),
                              tls(2, "x25519", ("x25519",), rtt=rtt)),
                  PLAIN: (clear(1, rtt), clear(2, rtt, b"HEAD /tls-lab/y HTTP/1.1\r\n\r\n"))}[arm])


def request(arm, connection=1, **change):
    # nginx gives a number for the hybrid group and the name for the other.
    group = {HYBRID: "0x11ec", CLASSICAL: "X25519", PLAIN: ""}[arm]
    secure = arm != PLAIN
    return {"connection": connection, "scheme": "https" if secure else "http", "tls": "TLSv1.3" if secure else "",
            "group": group, "cipher": kind.CIPHER if secure else "", "resumed": "." if secure else "",
            "http": "HTTP/1.1", "method": "PUT", "status": "200", "signing": "a" * 64, **change}


def lines(*requests):
    return "".join(json.dumps(one) + "\n" for one in requests)


def read(arm, data=None, log=None, dropped=0):
    return proof.read(arm, {"data": arm_wire(arm) if data is None else data, "dropped": dropped},
                      lines(request(arm), request(arm, 2)) if log is None else log, rig.ENDPOINT)


# ---------------------------------------------------- the arm got its protocol


@pytest.mark.parametrize("arm", kind.ARMS)
def test_an_arm_that_got_its_protocol_is_shown_by_both_witnesses(arm):
    columns, faults = read(arm)
    assert not faults
    assert columns["protocol"] == ("HTTP in clear=2" if arm == PLAIN else "TLSv1.3=2")
    assert columns["key_exchange"] == {HYBRID: "X25519MLKEM768=2", CLASSICAL: "x25519=2", PLAIN: ""}[arm]
    assert (columns["requests"], columns["payload_signing"], columns["rtt_ms"]) == (2, "sha256=2", "0.40")


def test_the_connections_that_still_offered_the_hybrid_group_are_told_apart():
    columns = read(CLASSICAL).columns
    assert columns["client_key_shares"] == "X25519MLKEM768+secp384r1=1; x25519=1"
    assert columns["handshakes_retried"] == 1
    assert read(HYBRID).columns["handshakes_retried"] == 0
    assert proof.key_shares(client_hello(["x25519"])[:-1]) is None  # cut off: not read, never guessed


@pytest.mark.parametrize("arm, data, words", [
    (HYBRID, pcap(tls(1), tls(2, "x25519")), "key exchange was X25519MLKEM768=1; x25519=1"),
    (CLASSICAL, pcap(tls(1)), "key exchange was X25519MLKEM768=1, not x25519"),
    (HYBRID, pcap(tls(1, version=0x0303)), "protocol was TLSv1.2=1"),
    (HYBRID, pcap(tls(1, cipher="TLS_AES_256_GCM_SHA384")), "cipher was TLS_AES_256_GCM_SHA384=1"),
    (HYBRID, pcap(tls(1), tls(2, resumed=True)), "1 handshakes were resumed"),
    (HYBRID, pcap(tls(1), clear(2)), "protocol was HTTP in clear=1; TLSv1.3=1"),
    (PLAIN, pcap(clear(1), tls(2)), "protocol was HTTP in clear=1; TLSv1.3=1, not HTTP in clear"),
    (PLAIN, pcap(tls(1)), "protocol was TLSv1.3=1"),
    (PLAIN, pcap(clear(1), conversation(2, closed=True), conversation(3, b"\x01what is this")), "unexplained=1"),
    (PLAIN, pcap(clear(1), conversation(2)), "unexplained=1"),
    (HYBRID, pcap(conversation(1, client_hello(["x25519"]))), "unexplained=1"),
    (HYBRID, pcap(tls(1), conversation(2, client_hello(["x25519"]), to=("10.9.9.9", 443))), "10.9.9.9:443"),
    (PLAIN, pcap(conversation(1, closed=True)), "no connection in use"),
    (PLAIN, pcap(), "no connection in use"),
    (PLAIN, pcap(clear(1))[:-3], "ends inside a packet"),
    (PLAIN, b"", "cannot be read"),
])
def test_an_arm_that_did_not_get_its_protocol_is_refused(arm, data, words):
    assert words in "; ".join(read(arm, data).faults)


@pytest.mark.parametrize("dropped, words", [(3, "lost 3 packets"), (None, "did not say how many")])
def test_a_capture_that_may_have_missed_a_connection_shows_nothing(dropped, words):
    assert words in "; ".join(read(HYBRID, dropped=dropped).faults)


@pytest.mark.parametrize("arm, log, words", [
    (HYBRID, lines(request(HYBRID), request(CLASSICAL, 2)), "came over https TLSv1.3 x25519"),
    (PLAIN, lines(request(PLAIN), request(HYBRID, 2)), "came over https"),
    (HYBRID, lines(request(PLAIN)), "came over http"),
    (HYBRID, lines(request(HYBRID, cipher="TLS_AES_256_GCM_SHA384")), "TLS_AES_256_GCM_SHA384"),
    (HYBRID, lines(request(HYBRID, resumed="r")), "resumed"),
    (PLAIN, lines(request(PLAIN, http="HTTP/2.0")), "HTTP/2.0, not HTTP/1.1"),
    (PLAIN, lines(*(request(PLAIN, number) for number in range(3))), "3 connections and the capture saw 2"),
    (PLAIN, "", "holds no request"),
    (PLAIN, '{"connection": 1', "cannot be read"),
    (PLAIN, '{"connection": 1}\n', "cannot be read"),
])
def test_an_endpoint_that_says_otherwise_refuses_the_run(arm, log, words):
    assert words in "; ".join(read(arm, log=log).faults)


def test_a_connection_that_was_closed_without_a_byte_is_counted_and_allowed():
    columns, faults = read(PLAIN, pcap(clear(1), clear(2), conversation(3, closed=True)))
    assert not faults and (columns["connections"], columns["connections_unused"]) == (3, 1)


def test_the_capture_holds_the_first_bytes_of_every_request_the_engine_makes():
    for word in ("PUT ", "GET ", "HEAD", "POST", "DELE"):
        assert f"= 0x{word.encode().hex()}" in proof.FILTER
    assert "port" not in proof.FILTER  # a connection to anywhere else is seen too


def test_what_could_not_be_answered_is_counted_as_repeated_work():
    log = lines(request(PLAIN), request(PLAIN, 2, status="503"), request(PLAIN, 2, status="404", method="HEAD"),
                request(PLAIN, status="000"))
    assert read(PLAIN, log=log).columns["request_errors"] == "PUT 000=1; PUT 503=1"
    assert read(PLAIN).columns["request_errors"] == "none"


@pytest.mark.parametrize("said, name", [("0x11ec", "X25519MLKEM768"), ("X25519MLKEM768", "X25519MLKEM768"),
                                        ("X25519", "x25519"), ("0x001d", "x25519"), ("0xzz", "0xzz"), ("", "")])
def test_the_two_witnesses_name_groups_alike(said, name):
    assert proof.group_name(said) == name


def test_signatures_are_told_apart_by_kind_and_not_by_digest():
    assert [proof.signing(said) for said in ("ab" * 32, "UNSIGNED-PAYLOAD", "")] == [
        "sha256", "UNSIGNED-PAYLOAD", "none"]


# ------------------------------------------------------------- the archive


@pytest.fixture
def source(tmp_path):
    (tmp_path / "a.log").write_bytes(b"one\ntwo\nthree\n")
    (tmp_path / "b.log").write_bytes(b"four\n")
    return audit.Source(str(tmp_path))


def stored(source, *ranges, body=None):
    out = []
    for number, (name, start, end) in enumerate(ranges):
        with open(os.path.join(source.directory, name), "rb") as handle:
            held = handle.read()[start:end] if body is None else body
        digest = hashlib.sha256(held).hexdigest()
        manifest = {"object": {"uri": f"s3://{run.BUCKET}/p/{number}.raw", "checksum": digest},
                    "source_progress": {"path": f"/data/files/lines/{name}", "start_byte": start, "end_byte": end}}
        out += [check.Object(f"p/{number}.raw", len(held), digest, b""),
                check.Object(f"p/{number}{check.MANIFEST}", 1, "", json.dumps(manifest).encode())]
    return out


WHOLE = (("a.log", 0, 8), ("a.log", 8, 14), ("b.log", 0, 5))


def test_objects_that_hold_every_byte_once_are_good(source):
    verdict = audit.judge(source, run.BUCKET, stored(source, *WHOLE))
    assert not verdict.problems
    assert (verdict.files_expected, verdict.source_bytes, verdict.payload_bytes, verdict.objects) == (2, 19, 19, 3)


@pytest.mark.parametrize("change, column", [
    (lambda s: stored(s, *WHOLE[:2]), "ranges_wrong"),  # a file is missing
    (lambda s: stored(s, WHOLE[0], WHOLE[2]), "ranges_wrong"),  # the end of a file is missing
    (lambda s: stored(s, ("a.log", 0, 4), *WHOLE[1:]), "ranges_wrong"),  # a gap
    (lambda s: stored(s, WHOLE[0], *WHOLE), "ranges_wrong"),  # archived twice
    (lambda s: [one._replace(sha256="0" * 64) if one.key == "p/1.raw" else one for one in stored(s, *WHOLE)],
     "objects_mismatched"),
    # The manifest and the object agree with each other, and not with the source.
    (lambda s: stored(s, *WHOLE[:2]) + [one._replace(key="q" + one.key, body=one.body.replace(b"p/0.raw", b"qp/0.raw"))
                                        for one in stored(s, WHOLE[2], body=b"fuor\n")], "objects_mismatched"),
    (lambda s: [one for one in stored(s, *WHOLE) if one.key != "p/1.raw"], "objects_unexplained"),
    (lambda s: stored(s, *WHOLE) + [check.Object("p/x.raw", 1, "0", b"")], "objects_unexplained"),
    (lambda s: stored(s, *WHOLE) + [check.Object("p/x" + check.MANIFEST, 1, "0", b"{")], "objects_unexplained"),
])
def test_an_archive_that_is_not_the_source_is_found(source, change, column):
    verdict = audit.judge(source, run.BUCKET, change(source))
    assert verdict.columns()[column] >= 1 and verdict.problems


def test_line_files_hold_whole_lines_and_the_count_the_engine_must_reach(tmp_path):
    assert run.make_lines(str(tmp_path / "lines"), 2, 1000) == 8
    for name in ("app-00.log", "app-01.log"):
        text = (tmp_path / "lines" / name).read_bytes()
        assert len(text) == 4 * 201 and text.endswith(b"\n") and text.count(b"\n") == 4
    assert (tmp_path / "lines" / "app-00.log").read_bytes() != (tmp_path / "lines" / "app-01.log").read_bytes()


# --------------------------------------------------------------- the meters


def stats(total, user=0, kernel=0, throttled=0):
    return {"cpu_stats": {"cpu_usage": {"total_usage": total, "usage_in_usermode": user,
                                        "usage_in_kernelmode": kernel},
                          "throttling_data": {"throttled_time": throttled}}, "memory_stats": {}}


def test_cpu_time_is_the_first_reading_after_the_last_commit():
    readings = [rig.parse_cpu(stats(total, total - 1, 1, 2), at) for at, total in ((1, 10), (2, 20), (3, 30))]
    used, count = rig.cpu_until(readings, 1.5)
    assert (used.total, used.user, used.kernel, used.throttled, count) == (20, 19, 1, 2, 2)
    with pytest.raises(ValueError, match="no CPU reading after"):
        rig.cpu_until(readings, 3.5)
    with pytest.raises(ValueError, match="started again"):
        rig.cpu_until([readings[0], readings[2], readings[1]._replace(at=4)], 4)


def test_the_meter_reads_until_it_is_past_the_moment_asked_for():
    count = itertools.count(1)
    with rig.CpuMeter("engine", lambda name: stats(next(count))) as meter:
        assert base.wait_for(lambda: meter.reached(time.time() - 0.001), 5, 0.01)
    assert not meter.reached(time.time() + 60) and not meter.errors


def test_frames_are_read_from_both_sides_of_the_gateway():
    said = ("filter protocol all pref 1 matchall chain 0 handle 0x1\n  not_in_hw\n\taction order 1: gact action pass\n"
            "\tAction statistics:\n\tSent 1514000 bytes 1000 pkt (dropped 0, overlimits 0 requeues 0)\n")
    assert rig.frames(said + said.replace("1514000 bytes 1000", "66 bytes 1")) == [(1514000, 1000), (66, 1)]


def test_host_shares_and_cpu_features():
    assert rig.host_shares([0] * 8, [50, 0, 10, 30, 0, 0, 0, 10]) == (0.7, 0.1)
    assert rig.cpu_features("flags\t\t: fpu aes sha_ni vaes sse\n") == "aes sha_ni vaes"
    assert rig.cpu_features("model name: x\n") == ""


# ----------------------------------------------------------------- the rows


def good_row(arm=HYBRID, **change):
    seconds = {HYBRID: 4.2, CLASSICAL: 4.1, PLAIN: 4.0}[arm]
    row = {column: "" for column in kind.KIND.columns}
    row.update({"status": "ok", "source": "whole-file", "workload": "large", "delay_ms": "0", "arm": arm,
                "round": "1", "verification": "strong=2", **dict.fromkeys(kind.CPU + kind.TIMES, "1.0"),
                "cpu_seconds": str(seconds), "cpu_user_seconds": str(seconds - 1),
                "source_bytes": "2000", "payload_bytes": "2000", "files_expected": "2", "objects": "2",
                "wire_sent_bytes": "2200", "wire_sent_packets": "2", "wire_received_bytes": "2100",
                "wire_received_packets": "2", "interface_sent_bytes": "2100", "interface_received_bytes": "2100"})
    row.update(dict.fromkeys(("objects_mismatched", "objects_unexplained", "ranges_wrong", "failed_batches",
                              "retransmitted_segments"), "0"))
    row.update({name: str(value) for name, value in read(arm).columns.items()})
    row.update(change)
    return row


@pytest.mark.parametrize("arm", kind.ARMS)
def test_a_good_row_is_taken(arm):
    assert kind.check_row(good_row(arm)) == []


@pytest.mark.parametrize("change, words", [
    ({"key_exchange": "x25519=2"}, "key exchange was x25519=2, not X25519MLKEM768"),
    ({"arm": CLASSICAL}, "not x25519"),
    ({"arm": PLAIN}, "not HTTP in clear"),
    ({"protocol": "TLSv1.3=2; unexplained=1"}, "protocol was"),
    ({"handshakes_resumed": "1"}, "resumed"),
    ({"connections_unused": "2"}, "no connection in use"),
    ({"rtt_ms": "80.1"}, "with a delay of 0 ms"),
    ({"delay_ms": "80"}, "with a delay of 80 ms"),
    ({"failed_batches": "1"}, "batches failed"),
    ({"request_errors": "PUT 503=2"}, "work was repeated: PUT 503=2"),
    ({"wire_sent_packets": "1"}, "did not count single frames"),  # merged segments
    ({"wire_received_packets": "0"}, "did not count single frames"),
    ({"wire_sent_bytes": "1999"}, "less than was archived"),
    ({"cpu_seconds": "0.000"}, "no CPU time"),
    ({"cpu_seconds": ""}, "lacks cpu_seconds"),
    ({"objects_mismatched": "1"}, "do not hold what was sent"),
    ({"objects_unexplained": "1"}, "have no manifest"),
    ({"ranges_wrong": "1"}, "not covered exactly once"),
    ({"payload_bytes": "1000"}, "1000 bytes are archived of 2000"),
    ({"verification": "strong=1; size_only=1"}, "not all strongly"),
    ({"workload": "lines"}, "unknown arm, source or workload"),
])
def test_an_ok_row_that_could_not_have_been_one_is_found(change, words):
    assert words in "; ".join(kind.check_row({**good_row(), **change}))


def judged(void=(), finished=True, **change):
    out = {**good_row(), "objects_mismatched": 0, **change}
    run.judge(out, list(void), finished, 0)
    return out["status"], out["note"]


def test_the_status_says_whose_fault_it_was():
    assert judged() == ("ok", "")
    status, note = judged(void=["the arm did not get its protocol: x"])
    assert status == "refused" and note.startswith(kind.NO_RESULT + "the arm did not get")
    assert judged(rtt_ms="30")[0] == judged(wire_sent_packets="1")[0] == "refused"
    # Wrong data is a failure whatever else happened.
    status, note = judged(void=["y"], objects_mismatched=1)
    assert status == "failed" and "do not hold" in note and "also: y" in note
    assert judged(finished=False, payload_bytes=5)[0] == "failed"
    # An upload that is still under way is not a wrong object.
    assert "do not hold" not in judged(finished=False, objects_unexplained=1)[1]


# ------------------------------------------------------ configuration, plans


@pytest.mark.parametrize("source, workload", sorted(kind.WORKLOADS))
def test_the_arms_differ_in_the_endpoint_and_in_nothing_else(source, workload):
    hybrid, classical, plain = (run.config_text(arm, source, workload, "p") for arm in kind.ARMS)
    assert hybrid == classical and not re.search(r"@[A-Z_]+@", hybrid)
    assert [pair for pair in zip(hybrid.splitlines(), plain.splitlines()) if pair[0] != pair[1]] == [
        (f"  endpoint_url: https://{base.STORE}:9443", f"  endpoint_url: http://{base.STORE}:9443"),
        ("  verify_tls: true", "  verify_tls: false")]
    assert ("  syslog_spool:" if source == "syslog-spool" else "  file:") in hybrid
    assert ("whole_file: true" in hybrid) is (source == "whole-file")
    for arm, text in zip(kind.ARMS, (hybrid, classical, plain)):
        assert run.config_problems(arm, text, {}) == []


def test_a_configuration_that_is_not_the_arms_is_refused():
    secure, plain = (run.config_text(arm, "file", "lines", "p") for arm in (HYBRID, PLAIN))
    assert run.config_problems(PLAIN, secure, {}) == ["the endpoint is not http://"]
    assert len(run.config_problems(HYBRID, plain, {})) == 2
    for arm, text in ((HYBRID, secure), (PLAIN, plain)):
        assert "overrides" in run.config_problems(arm, text, {"VTOP_S3_VERIFY_TLS": "1"})[0]


def test_the_endpoint_takes_one_group_and_no_resumption():
    assert "ssl_ecdh_curve X25519MLKEM768;" in rig.listen_lines(HYBRID)
    assert "ssl_ecdh_curve X25519;" in rig.listen_lines(CLASSICAL)
    for arm in (HYBRID, CLASSICAL):
        text = rig.listen_lines(arm)
        assert "ssl_protocols TLSv1.3;" in text and "session_tickets off" in text and "session_cache off" in text
    assert rig.listen_lines(PLAIN).split() == ["listen", "9443;"]
    with open(os.path.join(HERE, "tools", "nginx.conf.in"), encoding="utf-8") as handle:
        text = handle.read()
    assert text.count("@LISTEN@") == 1 and "ssl_" not in re.sub(r"\$ssl_\w+", "", text)
    assert re.search(r"@sha256:[0-9a-f]{64}$", rig.ENDPOINT_IMAGE)


@pytest.mark.parametrize("name", sorted(every_plan()))
def test_every_plan_is_one_the_runner_takes(name):
    plan = every_plan()[name]
    plans.check_plan(plan, kinds.get("tls"))
    run.check_variants(plan)
    cells = {kind.CELLS[cell["cell"]] for cell in plan["cells"]}
    assert cells == ({"performance"} if name == "dedicated" else {"correctness"})
    assert (plan["host_class"] == "hosted") is (name != "dedicated")
    assert run.main(["--plan", name, "--dry-run"]) == 0


def test_the_arms_take_every_order_and_each_goes_first_as_often():
    items = plans.schedule(every_plan()["hosted"], kind.KIND)
    assert len(items) == 144
    for source, workload in kind.WORKLOADS:
        for delay in kind.DELAYS_MS:
            here = [i.variant for i in items if (i.variant["source"], i.variant["workload"], i.variant["delay_ms"])
                    == (source, workload, delay)]
            orders = {tuple(v["arm"] for v in here if v["round"] == number) for number in range(1, 7)}
            assert orders == set(itertools.permutations(kind.ARMS))
    # The arms of a round run next to each other.
    for start in range(0, len(items), 3):
        three = [{k: v for k, v in item.variant.items() if k != "arm"} for item in items[start:start + 3]]
        assert three[0] == three[1] == three[2]


@pytest.mark.parametrize("change, words", [
    (lambda p: p["cells"][0]["variants"].pop(), "not each arm once"),
    (lambda p: p["cells"][0]["variants"][0].update(arm="tls"), "not each arm once"),
    (lambda p: p["cells"][0]["variants"][0].update(source="kafka"), "unknown source"),
    (lambda p: p["cells"][0]["variants"][0].update(delay_ms=40), "unknown source, workload or delay"),
    (lambda p: p.update(plant="nothing"), "no such plant"),
])
def test_a_plan_whose_arms_could_not_be_compared_is_refused(change, words):
    plan = json.loads(json.dumps(every_plan()["smoke"]))
    change(plan)
    with pytest.raises(plans.PlanRefused, match=words):
        run.check_variants(plan)


def test_performance_rows_are_not_made_on_a_hosted_runner(capsys):
    assert run.main(["--plan", "dedicated", "--host-class", "hosted", "--dry-run"]) == 2
    assert "`hosted` cell only" in capsys.readouterr().err


def test_every_source_is_named_as_run_or_not_checked():
    ran = {item.variant["source"] for item in plans.schedule(every_plan()["hosted"], kind.KIND)}
    assert ran == {"whole-file", "file", "syslog-spool"}
    listed, unchecked = run.SCOPE["sources"].split(". NOT CHECKED: ")
    assert set(listed.split(", ")) == ran and unchecked.startswith("kafka")
    with open(os.path.join(HERE, "README.md"), encoding="utf-8") as handle:
        text = handle.read()
    assert "| Kafka | NOT CHECKED |" in text
    for plant in run.PLANTED:
        assert f"`plant-{plant}`" in text and f"plant-{plant}" in every_plan()


def test_the_workflow_runs_every_plan_and_stores_no_cache():
    with open(os.path.join(REPO, ".github", "workflows", "tls-compare.yml"), encoding="utf-8") as handle:
        text = handle.read()
    assert "workflow_dispatch:" in text and "schedule:" not in text and "contents: read" in text
    assert "cache-to" not in text and "actions/cache" not in text and "rust-cache" not in text
    assert "for plant in " + " ".join(run.PLANTED) + ";" in text
    assert "smoke|hosted)" in text


# ------------------------------------------------- a whole run, without docker


class FakeRig:
    """Answers as the containers would, for an engine that archives everything at the endpoint it is given."""

    def __init__(self, tmp_path, bucket):
        self.root, self.bucket, self.served, self.now, self.log = str(tmp_path), bucket, "", 0, None
        self.sent = 0
        os.makedirs(self.path("files"), exist_ok=True)

    def path(self, *parts):
        return os.path.join(self.root, *parts)

    def name(self, service):
        return service

    def serve(self, arm):
        self.served = arm

    def write_config(self, text):
        self.text = text

    def delay(self, milliseconds):
        self.now = milliseconds or self.now

    def fresh_state(self):
        self.now = 0

    discard = stop = lambda self: None

    def frames(self):
        return (self.sent * 1100 // 1000, self.sent // 1000 + 1), (self.sent, self.sent // 1000 + 1)

    def traffic(self):
        return self.sent, self.sent

    def retransmitted(self):
        return 0

    def endpoint_cpu(self):
        return self.sent

    def running(self):
        return True

    def verification(self):
        return "strong=2"

    def requests(self):
        return lines(request(self.served), request(self.served, 2))

    @contextlib.contextmanager
    def captured(self, port, into, expression):
        assert (port, expression) == (9443, proof.FILTER)
        yield
        into.update(data=arm_wire(self.served, self.now / 1000 + 0.0004), dropped=0)

    def start(self, settings):
        assert settings["SSL_CERT_FILE"] == "/tls/authority.pem" and "VTOP_MANIFEST_MAC" not in settings
        directory = self.path("files", re.search(r"/data/files/(\w+)/", self.text)[1])
        source = audit.Source(directory)
        self.names = [(name, 0, size) for name, size in source.sizes.items()]
        prefix = re.search(r'prefix: "(.*)"', self.text)[1]
        self.bucket.held = {
            one.key.replace("p/", prefix + "/", 1): open(os.path.join(directory, self.names[int(one.key[2])][0]),
                                                         "rb").read() if one.key.endswith(".raw")
            else one.body.replace(b"/p/", f"/{prefix}/".encode()) for one in stored(source, *self.names)}
        self.sent += sum(source.sizes.values())
        self.records = [size // 201 if "lines" in directory else 1 for size in source.sizes.values()]
        return time.time() - 2  # the commits are stamped in whole seconds: at least one lies in between

    def follow(self, log):
        stamp = time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime()) + ".000Z"
        for number, records in enumerate(self.records):
            for message, more in (("verification_passed", {}), ("source_committed", {}), (
                    "batch_metrics", {"records": records, "total_ms": 5, "object_upload_ms": 2, "verify_ms": 1})):
                log.line(json.dumps({"timestamp": stamp, "level": "INFO", "fields": {
                    "message": message, "batch_id": f"b{number}", **more}}))
        thread = threading.Thread(target=lambda: None)
        thread.start()
        return thread


class FakeBucket:
    def __init__(self):
        self.held = {}

    def empty(self, prefix):
        self.held = {}

    def keys(self, prefix):
        return sorted(self.held)

    def get(self, key):
        return self.held[key]

    def put(self, key, body):
        self.held[key] = body

    def read_all(self, prefix):
        return [check.Object(key, len(body), hashlib.sha256(body).hexdigest(), body) for key, body in self.held.items()]


def whole_run(tmp_path, monkeypatch, plan, change=None):
    bucket = FakeBucket()
    monkeypatch.setattr(run.check, "Store", lambda *a: bucket)
    monkeypatch.setattr(rig, "host_ticks", lambda: [1] * 8)
    count, meter = itertools.count(1), rig.CpuMeter
    monkeypatch.setattr(rig, "CpuMeter", lambda name: meter(name, lambda _name: stats(next(count) * 10**8)))
    monkeypatch.setattr(environment, "harness_commit", lambda: "c" * 40)
    monkeypatch.setattr(environment.hostmeta, "collect", lambda: {})
    monkeypatch.setattr(run, "make_lines", lambda directory, files, size, real=run.make_lines: real(directory, files,
                                                                                                    3000))
    monkeypatch.setitem(kind.WORKLOADS, ("whole-file", "large"), (2, 3 * 2**20))
    text = "x"
    configs = {"vtop": {"strong": {"path": "p", "sha256": schema.sha256_text(text), "text": text}}}
    comparable = {"host_class": "hosted", "vtop_commit": "c" * 40, "vtop_release": "", "host_cpu": "a CPU",
                  "host_cpu_features": "aes", "host_logical_cpus": "4"}
    env = environment.new_environment("tls", "r", plan, comparable, configs, telemetry={},
                                      private=bool(plan.get("plant")), extra={"scope": run.SCOPE})
    run_dir = str(tmp_path / "run")
    os.makedirs(run_dir)
    environment.save(run_dir, env)
    fake = FakeRig(tmp_path / "work", bucket)
    if change:
        change(fake)
    harness = run.Harness(fake, run_dir, env)
    runner.run_plan(run_dir, kind.KIND, env, lambda _item: {"system_version": "v", "image_digest": "d",
                                                            "config_sha256": schema.sha256_text(text)},
                    harness.execute, log=lambda _text: None)
    return run_dir


def small(plan):
    plan = json.loads(json.dumps(plan))
    for variant in plan["cells"][0]["variants"]:
        variant["files"] = 2
    return plan


def test_a_run_of_every_source_and_arm_is_ok_and_one_round_gives_no_figure(tmp_path, monkeypatch, capsys):
    run_dir = whole_run(tmp_path, monkeypatch, small(every_plan()["smoke"]))
    rows = schema.read_rows(os.path.join(run_dir, "tls.csv"), kind.KIND)
    assert [(row["status"], row["note"]) for row in rows] == [("ok", "")] * 12
    assert run.check_run(run_dir) == 0
    assert "NOT CHECKED: kafka" in capsys.readouterr().out
    text = figures.report(run_dir)
    assert text.count("NOT REPORTED: 1 rounds") == 4 and "| Median |" not in text


@pytest.mark.parametrize("plant", sorted(run.PLANTED))
def test_a_planted_fault_is_caught_and_its_run_has_no_figures(tmp_path, monkeypatch, plant):
    run_dir = whole_run(tmp_path, monkeypatch, every_plan()[f"plant-{plant}"])
    assert run.check_run(run_dir) in (4, 5)
    assert run.assert_planted(run_dir) == 0
    with pytest.raises(schema.RunRefused, match="planted"):
        figures.report(run_dir)


def test_a_plant_that_changed_nothing_is_not_called_caught(tmp_path, monkeypatch):
    plan = every_plan()["plant-wrong-group"]
    run_dir = whole_run(tmp_path, monkeypatch, {**plan, "plant": None})
    env = schema.read_environment(run_dir)
    environment.save(run_dir, {**env, "plan": plan})
    assert run.assert_planted(run_dir) == 1


def test_a_run_whose_link_had_no_delay_is_no_result(tmp_path, monkeypatch):
    run_dir = whole_run(tmp_path, monkeypatch, small(every_plan()["smoke"]),
                        lambda fake: setattr(fake, "delay", lambda milliseconds: None))
    rows = schema.read_rows(os.path.join(run_dir, "tls.csv"), kind.KIND)
    assert {(row["delay_ms"], row["status"]) for row in rows} == {("0", "ok"), ("80", "refused")}
    assert run.check_run(run_dir) == 5


def test_an_engine_that_ends_by_itself_is_a_failure(tmp_path, monkeypatch):
    def dies(fake):
        fake.running = lambda: False
        fake.follow = lambda log: threading.Thread(target=lambda: None)

    run_dir = whole_run(tmp_path, monkeypatch, every_plan()["plant-wrong-group"], dies)
    rows = schema.read_rows(os.path.join(run_dir, "tls.csv"), kind.KIND)
    assert {row["status"] for row in rows} == {"failed"} and "ended by itself with 0 of 2" in rows[0]["note"]


# --------------------------------------------------------------- the report


def three_rounds(**change):
    """Three good rounds; `change` is {(round, arm): columns}."""
    return [good_row(arm, round=str(number), **change.get(f"{arm} {number}", {}))
            for number in (1, 2, 3) for arm in kind.ARMS]


def only(rows):
    (group,) = figures.groups(rows).values()
    return group


def test_differences_are_taken_inside_each_round():
    rows = three_rounds(**{f"{arm} 2": {"cpu_seconds": str(value)} for arm, value in (
        (HYBRID, 8.8), (CLASSICAL, 8.4), (PLAIN, 8.0))})  # a slow host in round 2 moves all three
    group = only(rows)
    assert not group.left_out
    assert figures.difference(group.rounds, "cpu_seconds", HYBRID, PLAIN) == "+5.00% [+5.00, +10.00]"
    assert "| engine CPU, s | 4.200 | 4.100 | 4.000 | +2.50% [+2.50, +5.00] |" in "\n".join(
        figures.section(("whole-file", "large", "0"), group))


def test_a_difference_the_rounds_do_not_agree_on_is_not_resolved():
    rows = three_rounds(**{f"{HYBRID} 3": {"cpu_seconds": "3.9"}})
    assert figures.difference(only(rows).rounds, "cpu_seconds", HYBRID, PLAIN).startswith("not resolved: ")


@pytest.mark.parametrize("change, words", [
    ({"status": "refused"}, "tls-x25519 is refused"),
    ({"status": "failed"}, "tls-x25519 is failed"),
    ({"payload_signing": "STREAMING-AWS4-HMAC-SHA256-PAYLOAD=2"}, "signed their requests differently"),
    ({"payload_bytes": "1"}, "archived different bytes"),
])
def test_a_round_whose_arms_cannot_be_compared_is_left_out_and_named(change, words):
    group = only(three_rounds(**{f"{CLASSICAL} 2": change}))
    assert len(group.rounds) == 2 and words in group.left_out[0]
    text = "\n".join(figures.section(("whole-file", "large", "0"), group))
    assert "NOT REPORTED: 2 rounds" in text and "| Median |" not in text


def test_a_round_that_lacks_an_arm_is_left_out():
    rows = [row for row in three_rounds() if (row["arm"], row["round"]) != (PLAIN, "3")]
    assert only(rows).left_out == ["round 3: plain is missing"]


def test_the_cell_is_no_source_of_the_published_pages():
    """regenerate.py takes every kind with a report.py, and hosted rows are only indicative."""
    assert "tls" not in regenerate.kinds()
