"""The failover benchmark's arithmetic, parsers and refusals (#597).

Every number the failover report shows comes through these functions, so each
definition is pinned here: what an unavailability window is, which latency a
record is charged, when a read-back counts a record as lost or duplicated, and
when the report refuses to draw at all.
"""
import copy
import json
import os
import struct

import pytest

from kafka_compare import failover_schema as fschema
from kafka_compare import failover_stats as fstats
from kafka_compare import metadata_probe, schema

# --------------------------------------------------------------------- Kafka parsing


def vp_lines(acks, errors=(), startup=1000):
    lines = [json.dumps({"timestamp": startup, "name": "startup_complete"}), "[2026] WARN some log line"]
    for t, value in acks:
        lines.append(json.dumps({"timestamp": t, "name": "producer_send_success", "key": None, "value": str(value),
                                 "offset": value, "partition": 0, "topic": "bench"}))
    for t, value in errors:
        lines.append(json.dumps({"timestamp": t, "name": "producer_send_error", "exception": "TimeoutException",
                                 "message": "Expiring", "value": str(value)}))
    lines.append(json.dumps({"timestamp": 9999, "name": "tool_data", "sent": 3, "acked": len(acks)}))
    return lines


def test_verifiable_producer_lines_become_one_ack_per_record():
    run = fstats.parse_verifiable_producer(vp_lines([(1003, 1), (1002, 0)], errors=[(1500, 2)]))
    assert run.startup_ms == 1000
    assert run.acks == [fstats.AckEvent(1002, 0, 1), fstats.AckEvent(1003, 1, 1)]
    assert run.errors == [(1500, "TimeoutException", "Expiring")]
    assert run.non_json_lines == 1
    assert run.tool_data["acked"] == 2


def test_a_producer_that_never_started_is_refused():
    with pytest.raises(fstats.ParseError, match="startup_complete"):
        fstats.parse_verifiable_producer([json.dumps({"timestamp": 1, "name": "tool_data"})])


def test_an_ack_whose_value_is_not_a_sequence_is_refused():
    line = json.dumps({"timestamp": 1, "name": "producer_send_success", "value": "x7"})
    with pytest.raises(fstats.ParseError, match="not a sequence"):
        fstats.parse_verifiable_producer([json.dumps({"timestamp": 0, "name": "startup_complete"}), line])


def test_client_warnings_count_retries_codes_and_connection_failures():
    stderr = "\n".join([
        "[2026] WARN [Producer clientId=p] Got error produce response with correlation id 9 on topic-partition "
        "bench-0, retrying (2147483646 attempts left). Error: NOT_LEADER_OR_FOLLOWER (Sender)",
        "[2026] WARN [Producer clientId=p] Got error produce response with correlation id 10 on topic-partition "
        "bench-0, retrying (2147483645 attempts left). Error: NOT_LEADER_OR_FOLLOWER (Sender)",
        "[2026] WARN [Producer clientId=p] Connection to node 1 (kafka-1/172.18.0.2:9092) could not be established.",
        # The trial run's exact lines when the leader was killed:
        "[2026-11-10 18:38:14,625] WARN [Producer clientId=producer-1] Received invalid metadata error in produce "
        "request on partition bench-0 due to org.apache.kafka.common.errors.NetworkException: Disconnected from node "
        "3 Going to request metadata update now (org.apache.kafka.clients.producer.internals.Sender)",
        "[2026-11-10 18:38:14,681] WARN [Producer clientId=producer-1] Error connecting to node kafka-3:9092 (id: 3 "
        "rack: null isFenced: false) (org.apache.kafka.clients.NetworkClient)",
        "java.net.UnknownHostException: kafka-3: Name does not resolve",
    ])
    assert fstats.kafka_client_warnings(stderr) == {
        "retries": 3, "connect_failures": 2, "code:NOT_LEADER_OR_FOLLOWER": 2}


def test_console_consumer_lines_parse_and_odd_ones_are_refused():
    assert fstats.parse_console_consumer("Offset:0\t0\nOffset:1\t1\nProcessed a total of 2 messages\n") == [
        (0, "0"), (1, "1")]
    with pytest.raises(fstats.ParseError):
        fstats.parse_console_consumer("Offset:x\t0\n")


def test_the_loss_check_is_byte_exact_and_counts_duplicates_and_unacked_records():
    check = fstats.kafka_loss_check([0, 1, 2, 3], ["0", "1", "1", "3", "4", "007", "abc"])
    assert check.acked == 4
    assert check.acked_lost == 1 and check.first_lost == [2]
    assert check.duplicates == 1
    assert check.unacked_present == 1  # "4" was written, never acknowledged: not a loss
    assert check.unexpected == 2  # "007" is not the text of record 7, "abc" was never sent


def test_a_clean_read_back_has_nothing_lost_or_doubled():
    check = fstats.kafka_loss_check(range(5), [str(n) for n in range(6)])
    assert (check.acked_lost, check.duplicates, check.unacked_present, check.unexpected) == (0, 0, 1, 0)


def probe_line(t_ms, broker, ok=True, leader=1, isr=(1, 2, 3)):
    return json.dumps({"t_us": int(t_ms * 1000), "broker": broker, "ok": ok, "leader": leader,
                       "isr": list(isr) if ok else None, "error": None if ok else "TimeoutError"})


def test_kafka_time_to_leader_is_the_first_answer_naming_another_leader():
    lines = [probe_line(900, "kafka-2"), probe_line(1100, "kafka-1", ok=False), probe_line(1500, "kafka-2", leader=-1),
             probe_line(9200, "kafka-3", leader=2, isr=(2, 3)), probe_line(9300, "kafka-2", leader=2)]
    assert fstats.kafka_time_to_leader(lines, 1000, old_leader=1) == (8200, 2)
    assert fstats.kafka_time_to_leader(lines[:3], 1000, old_leader=1) is None


def test_an_observation_inside_the_clock_tolerance_counts():
    lines = [probe_line(990, "kafka-2", leader=3)]
    assert fstats.kafka_time_to_leader(lines, 1000, old_leader=1) is None
    assert fstats.kafka_time_to_leader(lines, 1000, old_leader=1, tolerance_ms=20) == (-10, 3)


# ---------------------------------------------------------------------- VTOP parsing


def test_an_ack_log_across_restarts_is_one_sequence_space():
    text = "1000000 100 900\n1020000 200 800\n9000000 300 30000000\n9010000 400 700\n"
    assert fstats.parse_ack_log(text) == [fstats.AckEvent(1000, 0, 100), fstats.AckEvent(1020, 100, 100),
                                          fstats.AckEvent(9000, 200, 100), fstats.AckEvent(9010, 300, 100)]


def test_an_ack_log_that_goes_backwards_or_is_malformed_is_refused():
    with pytest.raises(fstats.ParseError, match="after 200"):
        fstats.parse_ack_log("1000 200 1\n2000 150 1\n")
    with pytest.raises(fstats.ParseError, match="line 1"):
        fstats.parse_ack_log("1000 200\n")


A1, A2, A3 = (f"aaaaaaaa-0000-0000-0000-0000000000a{n}" for n in (1, 2, 3))


def leads_line(node: str, epoch: int) -> str:
    return f"2026-11-23T07:44:02.809059100Z data_node_role_changed role=leader node={node} epoch={epoch}"


def test_vtop_time_to_leader_reads_the_lease_log():
    lines = [f"500000 {A1} 1", "1200000 unreadable", f"16800000 {A2} 2"]
    led = fstats.vtop_leaders([leads_line(A1, 1), leads_line(A2, 2)])
    assert led == {(A1, 1), (A2, 2)}
    assert fstats.vtop_time_to_leader(lines, 1000, A1, led) == (15800, A2, 2, [])
    assert fstats.vtop_time_to_leader(lines[:2], 1000, A1, led) == (None, None, None, [])
    assert fstats.lease_holder_at(lines, 10_000) == (A1, 1)
    assert fstats.lease_holder_at(lines, 20_000) == (A2, 2)


def test_vtop_time_to_leader_counts_to_the_node_that_leads_after_a_hand_on():
    # Node 3 is behind: it holds epoch 2, refuses, and node 2 leads at epoch 3. Node 3 led before, at another epoch.
    lines = [f"500000 {A1} 1", f"8000000 {A3} 2", "9000000 unreadable", f"9100000 {A3} 2", f"15000000 {A2} 3"]
    led = fstats.vtop_leaders([leads_line(A1, 1), leads_line(A2, 3), leads_line(A3, 0),
                               f"WARN refusing promotion: fewer than a majority ... node={A3} fencing_epoch=2"])
    assert fstats.vtop_time_to_leader(lines, 1000, A1, led) == (14000, A2, 3, [(A3, 2)])
    # Nobody led: there is no number, and the holders are named.
    assert fstats.vtop_time_to_leader(lines[:4], 1000, A1, led) == (None, None, None, [(A3, 2)])


@pytest.mark.parametrize("lease, logs, ms, node, note", [
    ([(A2, 4)], {2: [leads_line(A2, 4)]}, "3000.0", "2", ""),
    ([(A3, 4), (A2, 5)], {2: [leads_line(A2, 5)]}, "4000.0", "2",
     "the lease was held without leading before the new leader took it: node 3 at epoch 4"),
    ([(A3, 4)], {}, "", "", "no time to leader: the lease named node 3 at epoch 4, and no log says that it led"),
    ([], {}, "", "", "the lease never named a new holder during the run"),
    # A log that could not be read says nothing: not that the node led, and not that it did not.
    ([(A3, 4)], {3: 1}, "", "", "no time to leader: the lease named node 3 at epoch 4, and the log that says who led "
     "could not be read: node 3 (docker logs exit 1)"),
    ([(A3, 4), (A2, 5)], {2: [leads_line(A2, 5)], 3: 1}, "", "", "no time to leader: the lease named node 3 at epoch "
     "4, and the log that says who led could not be read: node 3 (docker logs exit 1)"),
    # The log of a node that never held the lease does not matter.
    ([(A2, 4)], {2: [leads_line(A2, 4)], 3: 1}, "3000.0", "2", ""),
])
def test_run_vtop_writes_the_time_to_the_node_that_leads_or_says_why_not(tmp_path, monkeypatch, lease, logs, ms,
                                                                         node, note):
    import csv
    import subprocess

    from kafka_compare import failover

    ctx, _downs = _failed_readback_run(tmp_path, monkeypatch, _archive(b"tgz"), verify=lambda *_a, **_k:
                                       subprocess.CompletedProcess([], 0, "verify_done records=200 next_offset=200 "
                                                                   "gaps=0 high_watermark=200\n", ""))
    up, fake_sh = failover.vtop_up, failover.sh

    def lease_moves(ctx, raw):
        leader = up(ctx, raw)
        path = os.path.join(raw, "lease.log")
        with open(path) as handle:
            first = handle.readline()
        t0 = int(first.split()[0])
        with open(path, "w") as handle:  # t0 is 2 s before the fault
            handle.write(first + "".join(f"{t0 + (5 + n) * 1_000_000} {holder} {epoch}\n"
                                         for n, (holder, epoch) in enumerate(lease)))
        with open(os.path.join(raw, "acks.log"), "w") as handle:
            handle.write(f"{t0} 50 5000\n{t0 + 1_000_000} 100 5000\n{t0 + 7_000_000} 200 5000\n")
        return leader

    def node_logs(args, **kwargs):
        if args[:2] == ["docker", "logs"]:
            n = next(n for n in (1, 2, 3) if failover.container("vtop", n) == args[-1])
            said = logs.get(n, [])
            if isinstance(said, int):
                return subprocess.CompletedProcess(args, said, "", "Error response from daemon")
            return subprocess.CompletedProcess(args, 0, "\n".join(said), "")
        return fake_sh(args, **kwargs)

    monkeypatch.setattr(failover, "vtop_up", lease_moves)
    monkeypatch.setattr(failover, "sh", node_logs)
    failover.run_rep(ctx, "vtop", "kill9_leader", 1)
    with open(ctx["csv"], newline="") as handle:
        row = next(csv.DictReader(handle))
    assert (row["status"], row["time_to_leader_ms"], row["new_leader_node"]) == ("ok", ms, node)
    assert "; ".join(part for part in row["note"].split("; ") if "producer behind" not in part) == note


@pytest.mark.parametrize("run", ["failover-20261111T032549Z", "failover-v0111-c6i4x"])
def test_no_committed_vtop_repetition_had_a_hand_on(run):
    """Each committed time to leader is the one to the node whose log says that it led."""
    import csv
    import datetime

    directory = os.path.join(os.path.dirname(fstats.__file__), "results", run)
    with open(os.path.join(directory, "failover.csv"), newline="") as handle:
        rows = [row for row in csv.DictReader(handle) if row["system"] == "vtop"]
    assert len(rows) == 15
    for row in rows:
        logs = os.path.join(directory, "logs", f"vtop-{row['fault']}-{row['repetition']}")
        led = set()
        for n in (1, 2, 3):
            with open(os.path.join(logs, f"node-{n}.log")) as handle:
                led |= fstats.vtop_leaders(handle)
        fault_ms = datetime.datetime.fromisoformat(row["fault_at"]).timestamp() * 1000 + float(row["clock_offset_ms"])
        with open(os.path.join(logs, "lease.log")) as handle:
            seen = fstats.vtop_time_to_leader(handle, fault_ms, f"{A1[:-1]}{row['leader_node']}", led,
                                              float(row["clock_uncertainty_ms"]))
        assert seen.passed_over == []
        assert seen.ms == pytest.approx(float(row["time_to_leader_ms"]), abs=0.2)
        assert seen.holder[-1] == row["new_leader_node"]


def test_driver_log_summary_counts_attempts_failures_and_leaders():
    log = "\n".join([
        "1 start total=10 rate=1",
        "2 attempt=1 produce holder=aaa1 epoch=1 addr=vtop-1:9400 first=0",
        "3 attempt=1 exit=3 acked=500 reason=produce interrupted: connection reset by peer",
        "4 attempt=2 produce holder=aaa1 epoch=1 addr=vtop-1:9400 first=500",
        "5 attempt=2 exit=1 acked=500 reason=error: connect vtop-1:9400: failed to lookup address information",
        "6 attempt=3 produce holder=aaa2 epoch=2 addr=vtop-2:9400 first=500",
        "7 attempt=3 exit=0 acked=10 reason=",
    ])
    assert fstats.driver_summary(log) == {
        "attempts": 3, "failed_attempts": 2, "leaders_used": 2,
        "reasons": {"connection lost": 1, "name not resolvable": 1}}


def test_refusals_from_the_run_are_classed_by_their_reason():
    # The exact texts the full run's driver logs carry.
    assert fstats.classify_vtop_reason(
        "error: tls vtop-3:9400: tls handshake eof (the peer closed the handshake unanswered, as a plaintext "
        "plane does to a TLS client)") == "node not serving (handshake closed)"
    assert fstats.classify_vtop_reason(
        "error: produce rejected: Overloaded quorum not reached: 0 follower ack(s), need majority of 3") == \
        "quorum not reached (Overloaded)"
    assert fstats.classify_vtop_reason("produce interrupted: no answer to a 100-record batch within 30000 ms") == \
        "request timeout"
    assert fstats.classify_vtop_reason("something new") == "other: something new"


def test_the_report_merges_the_same_refusal_from_different_nodes():
    from kafka_compare import failover_report

    cell = ("connection lost=1; name not resolvable=98; other: error: tls vtop-1:9400: tls handshake eof (the peer "
            "closed t=8; other: error: tls vtop-3:9400: tls handshake eof (the peer closed t=124")
    assert failover_report.error_classes(cell) == {
        "connection lost": 1, "name not resolvable": 98, "node not serving (handshake closed)": 132}
    assert failover_report.fmt_classes("") == "-"


def test_verify_output_passes_only_with_its_done_line_and_exit_zero():
    done = "verify_done records=1000 next_offset=1001 gaps=1 high_watermark=1001\n"
    assert fstats.parse_vtop_verify(done, "", 0) == fstats.VerifyResult(True, 1000, 1, 1001, "")
    failed = fstats.parse_vtop_verify("", "error: record at offset 7 content mismatch\n", 1)
    assert not failed.passed and "content mismatch" in failed.error
    assert not fstats.parse_vtop_verify(done, "error: only 1000 records visible", 1).passed


# ------------------------------------------------------------------------- arithmetic


def test_unavailability_is_the_gap_spanning_the_fault_for_a_crash():
    acks = [0, 10, 20, 30, 5030, 5040]
    gap = fstats.unavailability(acks, fault_ms=25, post_ms=60_000)
    assert gap == fstats.Gap(5000, 5, 5005)


def test_unavailability_catches_an_outage_that_starts_after_the_signal():
    # An orderly stop: acknowledgements continue for 2 s, then leadership moves.
    acks = [0, 10, 20, 1000, 2000, 2300, 2310]
    gap = fstats.unavailability(acks, fault_ms=15, post_ms=60_000)
    assert gap == fstats.Gap(1000, 985, 1985)


def test_no_acknowledgement_after_the_fault_is_no_recovery_and_none_before_is_refused():
    assert fstats.unavailability([0, 10, 20], fault_ms=25, post_ms=1000) is None
    # A recovery after the window is still a recovery: the gap is long, not missing.
    assert fstats.unavailability([0, 10, 5000], fault_ms=25, post_ms=1000) == fstats.Gap(4990, -15, 4975)
    with pytest.raises(ValueError, match="before the fault"):
        fstats.unavailability([30, 40], fault_ms=25, post_ms=1000)


def test_max_gap_is_taken_inside_the_window_only():
    assert fstats.max_gap([0, 5, 100, 101, 400], 1, 200) == 95
    with pytest.raises(ValueError):
        fstats.max_gap([0, 500], 1, 200)


def test_latency_is_charged_from_the_schedule_not_the_actual_send():
    # 1,000 records/s from t=0: record s is due at s ms. A batch of 3 acked at 10 ms,
    # then an outage: the next batch (3..5) acknowledged at 2,000 ms.
    events = [fstats.AckEvent(10, 0, 3), fstats.AckEvent(2000, 3, 3)]
    lat = fstats.record_latencies(events, origin_ms=0, rate=1000)
    assert lat == [(0, 10), (1, 9), (2, 8), (3, 1997), (4, 1996), (5, 1995)]
    assert fstats.window_percentile(lat, 3, 6, 50) == 1996
    assert fstats.window_percentile(lat, 100, 200, 99) is None


def _behind_then_outage(rate=5000, capacity=4000, batch=100, fault=35_000, outage=19_000, until=400_000):
    """#597's VTOP shape: offered `rate`/s, acknowledged at `capacity`/s in batches until the fault (so it falls
    behind its schedule), nothing for `outage` ms, then the backlog in a fast burst (a batch every 5 ms)."""
    events, k, t = [], 0, 0.0
    while True:
        t = (k + 1) * batch * 1000 / capacity
        if t >= fault:
            break
        events.append(fstats.AckEvent(t, k * batch, batch))
        k += 1
    resumed = fault + outage
    j = 0
    while k * batch < until:
        events.append(fstats.AckEvent(resumed + 5 * j, k * batch, batch))
        k, j = k + 1, j + 1
    return fstats.record_latencies(events, origin_ms=0, rate=rate), fault


def test_before_window_excludes_records_acknowledged_after_the_fault():
    latencies, fault = _behind_then_outage()
    # The old selection, by intended send time, takes in the ~23% of the window that was due before the fault and
    # acknowledged after the 19 s outage: its p99 is the outage plus the ~7 s lag (the v0.11.1 VTOP column).
    old = fstats.window_percentile(latencies, fault - 30_000, fault, 99)
    assert old > 19_000 + 5_000, old
    # By acknowledgement time: what VTOP delivered before the fault, behind schedule by up to the lag only.
    new = fstats.acked_window_percentile(latencies, fault - 30_000, fault, 99)
    assert 5_000 < new < 8_000, new


def test_acked_window_percentile_keeps_the_kafka_case():
    # Every record acknowledged 15 ms after it was due: both selections agree.
    events = [fstats.AckEvent(seq + 15, seq, 1) for seq in range(60_000)]
    latencies = fstats.record_latencies(events, origin_ms=0, rate=1000)
    assert fstats.window_percentile(latencies, 5_000, 35_000, 99) == 15
    assert fstats.acked_window_percentile(latencies, 5_000, 35_000, 99) == 15
    assert fstats.affected_percentile(latencies, 35_000, 30_000, 99) == 15


def test_affected_percentile_holds_the_in_flight_and_backlog_records():
    latencies, fault = _behind_then_outage()
    pre, post = 30_000, 30_000
    before = {i for i, (intended, latency) in enumerate(latencies) if fault - pre <= intended + latency < fault}
    after = {i for i, (intended, latency) in enumerate(latencies)
             if intended < fault + post and intended + latency >= fault}
    late = next(i for i, (intended, latency) in enumerate(latencies) if intended < fault <= intended + latency)
    assert late in after and late not in before  # due before the fault, acknowledged after it
    window = {i for i, (intended, _latency) in enumerate(latencies) if fault - pre <= intended < fault + post}
    assert window <= before | after and not before & after  # exactly one of the two
    # The functions select those same records: the p99 after is the outage plus the lag, not lost.
    assert fstats.affected_percentile(latencies, fault, post, 99) > 19_000
    assert fstats.affected_percentile(latencies, fault, post, 99) == pytest.approx(
        sorted(latencies[i][1] for i in after)[int(0.99 * (len(after) - 1))], rel=0.01)
    assert fstats.affected_percentile(latencies, 10**9, post, 99) is None


def test_a_producer_behind_schedule_before_the_fault_is_named_in_the_rows_note():
    from kafka_compare import failover

    events = [fstats.AckEvent(t, 0, 400) for t in range(5_000, 35_000, 100)]  # 4,000/s
    note = failover.behind_schedule_note(events, 35_000, 5000)
    assert note == "producer behind schedule: acked 4,000/s of 5,000/s in the 30 s before the fault"
    assert failover.behind_schedule_note(events, 35_000, 4100) == ""  # 97.6% of the offer is on schedule


def test_a_record_acknowledged_twice_counts_once_at_its_first_ack():
    events = [fstats.AckEvent(10, 0, 2), fstats.AckEvent(50, 1, 2)]
    assert fstats.record_latencies(events, 0, 1000) == [(0, 10), (1, 9), (2, 48)]
    with pytest.raises(ValueError):
        fstats.record_latencies(events, 0, 0)


def test_ack_rate_bins_cover_every_bin_and_drop_what_is_outside():
    events = [fstats.AckEvent(900, 0, 5), fstats.AckEvent(1000, 5, 1), fstats.AckEvent(1150, 6, 2),
              fstats.AckEvent(5000, 8, 9)]
    assert fstats.ack_rate_bins(events, fault_ms=1000, start_rel_ms=-100, end_rel_ms=200, bin_ms=100) == [
        (-100, 5), (0, 1), (100, 2)]
    with pytest.raises(ValueError):
        fstats.ack_rate_bins(events, 0, 0, 0, 100)


def test_clock_offset_uses_the_tightest_probe():
    samples = [(0, 40_000_000, 100_000_000), (1_000_000_000, 1_022_000_000, 1_020_000_000)]
    assert fstats.clock_offset(samples) == (12.0, 10.0)
    with pytest.raises(ValueError):
        fstats.clock_offset([])
    with pytest.raises(ValueError):
        fstats.clock_offset([(10, 5, 9)])


# --------------------------------------------------------------------- metadata probe


def metadata_response(correlation, leader, isr, partition_error=0):
    def string(text):
        return struct.pack(">h", len(text)) + text.encode()

    body = struct.pack(">i", correlation) + struct.pack(">i", 0)
    body += struct.pack(">i", 2)
    for node in (1, 2):
        body += struct.pack(">i", node) + string(f"kafka-{node}") + struct.pack(">i", 9092) + struct.pack(">h", -1)
    body += string("cluster") + struct.pack(">i", 2)
    body += struct.pack(">i", 1) + struct.pack(">h", 0) + string("bench") + struct.pack(">b", 0)
    body += struct.pack(">i", 1) + struct.pack(">h", partition_error) + struct.pack(">i", 0) + struct.pack(">i", leader)
    body += struct.pack(">i", 3) + b"".join(struct.pack(">i", n) for n in (1, 2, 3))
    body += struct.pack(">i", len(isr)) + b"".join(struct.pack(">i", n) for n in isr)
    return body


def test_metadata_v4_request_is_framed_for_one_topic():
    frame = metadata_probe.encode_request(7, "bench", client_id="c")
    size, api_key, version, correlation = struct.unpack_from(">ihhi", frame)
    assert (size, api_key, version, correlation) == (len(frame) - 4, 3, 4, 7)
    assert frame.endswith(struct.pack(">i", 1) + struct.pack(">h", 5) + b"bench" + b"\x00")


def test_metadata_v4_response_names_the_leader_and_isr():
    answer = metadata_probe.decode_response(metadata_response(7, leader=2, isr=(3, 2)), "bench")
    assert answer["correlation_id"] == 7 and answer["leader"] == 2 and answer["isr"] == [2, 3]
    assert answer["brokers"] == {1: "kafka-1:9092", 2: "kafka-2:9092"} and answer["error"] is None
    errored = metadata_probe.decode_response(metadata_response(8, leader=-1, isr=(), partition_error=5), "bench")
    assert errored["leader"] == -1 and errored["error"] == "partition error 5"
    assert metadata_probe.decode_response(metadata_response(9, 1, (1,)), "other")["error"] == \
        "partition not in response"


def test_a_truncated_metadata_response_is_a_protocol_error():
    with pytest.raises(metadata_probe.ProtocolError):
        metadata_probe.decode_response(metadata_response(7, 2, (2,))[:-3], "bench")


# --------------------------------------------------------------------- CSV refusals

# The first runs' layout: the three faults they measured, a fixed count of repetitions (the cell layout is in
# test_kafka_compare_failover_cells.py).
MATRIX = {"systems": ["kafka", "vtop"], "faults": ["kill9_leader", "stop_leader", "partition_leader"],
          "repetitions": 2, "offered_rate": 100}


def environment():
    return {"kind": "failover", "run_id": "fo-test", "run_state": "complete", "started_at": "2026-11-10T00:00:00+00:00",
            "comparable": {"host_cpu": "Test", "vtop_commit": "a" * 40, "profile": "defaults"},
            "matrix": copy.deepcopy(MATRIX)}


def rows_for(env):
    fp = schema.fingerprint(env)
    rows, timeline = [], []
    for system in MATRIX["systems"]:
        for fault in MATRIX["faults"]:
            for rep in (1, 2):
                rows.append({
                    "run_id": "fo-test", "env_fingerprint": fp, "vtop_commit": "a" * 40, "kafka_image": "k",
                    "profile": "defaults", "system": system, "client_path": fschema.CLIENT_PATHS[system],
                    "fault": fault, "repetition": rep, "status": "ok", "offered_rate": 100, "records_target": 9500,
                    "records_acked": 9500, "unavailability_ms": 5000.0, "gap_start_ms": -3.0,
                    "baseline_max_gap_ms": 20.0, "time_to_leader_ms": 4000.0, "p99_before_ms": 3.0,
                    "p99_after_ms": 4000.0, "p50_after_ms": 10.0, "max_latency_ms": 5000.0, "send_errors": 0,
                    "retries": 2, "acked_lost": 0, "duplicates": 0, "verify": "passed", "note": ""})
                for t in (0, 100):
                    timeline.append({"run_id": "fo-test", "env_fingerprint": fp, "system": system, "fault": fault,
                                     "repetition": rep, "t_ms": t, "records": 10})
    return rows, timeline


def write_run(directory, env, rows, timeline):
    os.makedirs(directory, exist_ok=True)
    with open(os.path.join(directory, "environment.json"), "w") as handle:
        json.dump(env, handle)
    fschema.write_header(os.path.join(directory, "failover.csv"))
    fschema.append_rows(os.path.join(directory, "failover.csv"), rows)
    fschema.write_header(os.path.join(directory, "timeline.csv"), fschema.TIMELINE_COLUMNS)
    fschema.append_rows(os.path.join(directory, "timeline.csv"), timeline, fschema.TIMELINE_COLUMNS)
    return str(directory)


def test_a_complete_run_loads(tmp_path):
    env = environment()
    rows, timeline = rows_for(env)
    run = fschema.load_failover_run(write_run(tmp_path / "r", env, rows, timeline))
    assert len(run.rows) == 12 and len(run.timeline) == 24


@pytest.mark.parametrize("mutate, reason", [
    (lambda env, rows, tl: rows.pop(), "partial"),
    (lambda env, rows, tl: rows.append(dict(rows[0])), "duplicate rows"),
    (lambda env, rows, tl: rows[0].update(vtop_commit="b" * 40), "mixes 2 values of vtop_commit"),
    (lambda env, rows, tl: rows[0].update(status="failed", note=""), "must say why"),
    (lambda env, rows, tl: rows[0].update(unavailability_ms=""), "unavailability_ms"),
    (lambda env, rows, tl: rows[0].update(verify="maybe"), "verify is"),
    (lambda env, rows, tl: rows[0].update(acked_lost=""), "acked_lost"),
    (lambda env, rows, tl: rows[0].update(client_path="kafka-jvm", system="vtop"), "measured through"),
    (lambda env, rows, tl: rows[0].update(fault="kill_controller"), "unknown fault"),
    (lambda env, rows, tl: rows[0].update(time_to_leader_ms=""), "no time to leader"),
    (lambda env, rows, tl: env.update(run_state="interrupted"), "did not finish"),
    (lambda env, rows, tl: env.update(kind="throughput"), "not a failover run"),
    (lambda env, rows, tl: env["comparable"].update(host_cpu="Other"), "fingerprints to"),
    (lambda env, rows, tl: tl.pop(), "different numbers of bins"),
    (lambda env, rows, tl: [tl.remove(p) for p in list(tl) if p["repetition"] == 1 and p["system"] == "vtop"
                            and p["fault"] == "stop_leader"], "no points for the ok repetitions"),
    (lambda env, rows, tl: tl[0].update(run_id="other"), "another run"),
])
def test_the_report_refuses_what_it_cannot_honestly_draw(tmp_path, mutate, reason):
    env = environment()
    rows, timeline = rows_for(env)
    mutate(env, rows, timeline)
    directory = write_run(tmp_path / "r", env, rows, timeline)
    with pytest.raises(schema.ReportRefused, match=reason):
        fschema.load_failover_run(directory)


def test_a_failed_read_back_may_leave_the_counts_empty_but_must_say_failed(tmp_path):
    env = environment()
    rows, timeline = rows_for(env)
    rows[0].update(verify="FAILED: record at offset 7 content mismatch", acked_lost="", duplicates="")
    run = fschema.load_failover_run(write_run(tmp_path / "r", env, rows, timeline))
    assert run.rows[0]["verify"].startswith("FAILED")


def test_a_failed_repetition_is_a_row_not_a_hole(tmp_path):
    env = environment()
    rows, timeline = rows_for(env)
    rows[0].update(status="failed", note="nothing acknowledged after the fault: no recovery", unavailability_ms="")
    timeline = [p for p in timeline if not (p["system"] == rows[0]["system"] and p["fault"] == rows[0]["fault"]
                                            and p["repetition"] == rows[0]["repetition"])]
    run = fschema.load_failover_run(write_run(tmp_path / "r", env, rows, timeline))
    assert run.rows[0]["status"] == "failed"


def test_missing_files_are_refused(tmp_path):
    with pytest.raises(schema.ReportRefused, match="no environment.json"):
        fschema.load_failover_run(str(tmp_path))
    env = environment()
    rows, timeline = rows_for(env)
    directory = write_run(tmp_path / "r", env, rows, timeline)
    os.remove(os.path.join(directory, "timeline.csv"))
    with pytest.raises(schema.ReportRefused, match="no timeline.csv"):
        fschema.load_failover_run(directory)


def test_unknown_columns_are_refused_at_write_time(tmp_path):
    path = str(tmp_path / "f.csv")
    fschema.write_header(path)
    with pytest.raises(ValueError, match="unknown columns"):
        fschema.append_rows(path, [{"bogus": 1}])


# ------------------------------------------------------------------ rendering (#600)

COMMITTED_RUN = os.path.join(os.path.dirname(__file__), "..", "kafka_compare", "results", "failover-20261111T032549Z")


def test_the_committed_run_renders_byte_identically_twice(tmp_path):
    pytest.importorskip("matplotlib")
    from kafka_compare import report

    outputs = []
    for attempt in ("a", "b"):
        img, doc = tmp_path / attempt / "img", tmp_path / attempt / "kafka-failover.md"
        assert report.main([COMMITTED_RUN, "--img-dir", str(img), "--doc", str(doc)]) == 0
        outputs.append({name: (img / name).read_bytes() for name in sorted(os.listdir(img))})
        outputs[-1]["doc"] = doc.read_bytes().replace(str(tmp_path / attempt).encode(), b"")
    assert sorted(outputs[0]) == ["doc", "kafka-failover-timeline.png", "kafka-failover-timeline.svg",
                                  "kafka-failover-unavailability.png", "kafka-failover-unavailability.svg"]
    assert outputs[0] == outputs[1]


# ------------------------------------------------------------ review follow-ups (#613)


def test_kafka_time_to_leader_is_the_earliest_answer_whatever_the_file_order():
    lines = [probe_line(1300, "kafka-2:9092", leader=3), probe_line(1200, "kafka-1:9092", leader=3),
             probe_line(1250, "kafka-3:9092", leader=3)]
    assert fstats.kafka_time_to_leader(lines, 1000, old_leader=1) == (200.0, 3)


def test_a_run_with_no_ok_repetition_loads_with_a_header_only_timeline(tmp_path):
    env = environment()
    rows, _ = rows_for(env)
    for row in rows:
        row.update(status="failed", note="producer incomplete (exit 1): 10 of 9500 records acknowledged")
    run = fschema.load_failover_run(write_run(tmp_path / "r", env, rows, []))
    assert run.timeline == [] and all(row["status"] == "failed" for row in run.rows)


def test_a_header_only_timeline_is_still_refused_when_a_repetition_is_ok(tmp_path):
    env = environment()
    rows, _ = rows_for(env)
    with pytest.raises(schema.ReportRefused, match="header and no rows"):
        fschema.load_failover_run(write_run(tmp_path / "r", env, rows, []))


def test_kafka_send_errors_are_counted_in_the_form_the_report_reads():
    from kafka_compare import failover, failover_report

    errors = [(1.0, "org.apache.kafka.common.errors.TimeoutException", "x"),
              (2.0, "org.apache.kafka.common.errors.TimeoutException", "y"),
              (3.0, "org.apache.kafka.common.errors.NotLeaderOrFollowerException", "z")]
    cell = failover.kafka_error_classes({"retries": 4, "connect_failures": 0}, errors)
    assert cell == ("retries=4; send_error:org.apache.kafka.common.errors.NotLeaderOrFollowerException=1; "
                    "send_error:org.apache.kafka.common.errors.TimeoutException=2")
    parsed = failover_report.error_classes(cell)
    assert parsed["send_error:org.apache.kafka.common.errors.TimeoutException"] == 2
    assert parsed["retries"] == 4


@pytest.mark.parametrize("finished, acked, ok", [(True, 9500, True), (False, 9500, False), (True, 9400, False)])
def test_a_repetition_is_summarised_only_when_the_producer_finished_every_record(finished, acked, ok):
    from kafka_compare import failover

    row = {"records_acked": acked, "records_target": 9500}
    if ok:
        failover.check_complete(row, finished, "exit 0")
    else:
        with pytest.raises(failover.Incomplete, match=f"{acked} of 9500"):
            failover.check_complete(row, finished, "stopped at the drain deadline")


def test_minted_private_keys_are_owner_only_and_the_ca_key_is_gone(tmp_path, monkeypatch):
    from kafka_compare import failover

    def fake_gen_certs(args, **_kwargs):
        directory = args[2]
        os.makedirs(directory, exist_ok=True)
        for base in ("ca", "meta-1", "data-1", "admin"):
            for suffix in (".pem", "-key.pem"):
                with open(os.path.join(directory, base + suffix), "w") as handle:
                    handle.write(base)

    monkeypatch.setattr(failover, "sh", fake_gen_certs)
    monkeypatch.setattr(failover.platform, "system", lambda: "Darwin")
    directory = str(tmp_path / "certs")
    failover.mint_certs(directory, "vtop-bench:test")
    modes = {name: os.stat(os.path.join(directory, name)).st_mode & 0o777 for name in os.listdir(directory)}
    assert "ca-key.pem" not in modes
    assert {name: mode for name, mode in modes.items() if name.endswith("-key.pem")} == \
        {"meta-1-key.pem": 0o600, "data-1-key.pem": 0o600, "admin-key.pem": 0o600}
    assert all(mode == 0o644 for name, mode in modes.items() if not name.endswith("-key.pem"))


def test_the_native_client_certificate_is_minted_for_the_principal_the_nodes_serve(tmp_path, monkeypatch):
    """A node admits a native session only on the certificate issued to its principal, so the
    benchmark's clients present `client.pem` (CN = the principal), never a node's own certificate."""
    from kafka_compare import failover

    seen = {}

    def fake_gen_certs(args, **kwargs):
        seen.update(kwargs.get("env") or {})
        os.makedirs(args[2], exist_ok=True)
        for base in ("ca-key",):
            open(os.path.join(args[2], base + ".pem"), "w").close()

    monkeypatch.setattr(failover, "sh", fake_gen_certs)
    monkeypatch.setattr(failover.platform, "system", lambda: "Darwin")
    failover.mint_certs(str(tmp_path / "certs"), "vtop-bench:test")
    assert seen == {"NATIVE_CLIENT_CN": failover.PRINCIPAL_UUID}
    node_config = open(os.path.join(failover.REPO, "benchmarks", "kafka_compare", "vtop", "ha-node-1.yaml")).read()
    assert f"principal_id: {failover.PRINCIPAL_UUID}" in node_config
    driver = open(os.path.join(failover.REPO, "benchmarks", "kafka_compare", "vtop", "failover-driver.sh")).read()
    assert "cert: /etc/vtop/tls/client.pem" in driver and "data-1.pem" not in driver


def test_a_native_linux_daemon_gets_keys_owner_only_for_the_container_user(tmp_path, monkeypatch):
    """vtop-node refuses a key other users can read (#732): on a native Linux
    daemon the keys stay owner-only and are handed to the container user
    (uid 10001) by a root container, never made world-readable."""
    from kafka_compare import failover

    calls = []

    def fake_sh(args, **_kwargs):
        if args[:2] == ["bash", os.path.join(failover.REPO, "scripts", "live-chaos", "gen-certs.sh")]:
            directory = args[2]
            os.makedirs(directory, exist_ok=True)
            for base in ("ca", "meta-1", "data-1", "admin"):
                for suffix in (".pem", "-key.pem"):
                    with open(os.path.join(directory, base + suffix), "w") as handle:
                        handle.write(base)
        else:
            calls.append(args)

    monkeypatch.setattr(failover, "sh", fake_sh)
    monkeypatch.setattr(failover.platform, "system", lambda: "Linux")
    assert failover.key_mode() == 0o600
    directory = str(tmp_path / "certs")
    failover.mint_certs(directory, "vtop-bench:test")
    modes = {name: os.stat(os.path.join(directory, name)).st_mode & 0o777 for name in os.listdir(directory)}
    assert all(mode == 0o600 for name, mode in modes.items() if name.endswith("-key.pem"))
    assert len(calls) == 1
    chown = calls[0]
    assert chown[:4] == ["docker", "run", "--rm", "--user"] and "vtop-bench:test" in chown
    assert f"{directory}:/certs" in chown
    script = chown[-1]
    assert "chown 10001:10001 admin-key.pem data-1-key.pem meta-1-key.pem" in script
    assert "chmod 0400 admin-key.pem data-1-key.pem meta-1-key.pem" in script
    assert "ca-key.pem" not in script and "meta-1.pem" not in script.replace("meta-1-key.pem", "")


def test_docker_desktop_needs_no_chown(tmp_path, monkeypatch):
    from kafka_compare import failover

    calls = []
    monkeypatch.setattr(failover, "sh", lambda args, **_kwargs: calls.append(args))
    monkeypatch.setattr(failover.platform, "system", lambda: "Darwin")
    (tmp_path / "admin-key.pem").write_text("k")
    failover.give_keys_to_container_user(str(tmp_path), "vtop-bench:test")
    assert calls == []


def test_ha_nodes_mount_only_their_own_keys_and_never_the_ca_key():
    path = os.path.join(os.path.dirname(__file__), "..", "kafka_compare", "compose.vtop-ha.yml")
    with open(path) as handle:
        text = handle.read()
    assert "ca-key.pem" not in text
    assert ":/etc/vtop/tls:ro" not in text  # no whole-directory mount
    for n in (1, 2, 3):
        block = text.split(f"  vtop-{n}:\n", 1)[1].split("\n  vtop-", 1)[0]
        others = [m for m in (1, 2, 3) if m != n]
        assert f"meta-{n}-key.pem" in block and f"data-{n}-key.pem" in block
        assert not any(f"-{m}-key.pem" in block for m in others)


def test_readback_sentence_comes_from_the_rows():
    from kafka_compare import failover_report

    passed = {"verify": "passed", "acked_lost": "0", "duplicates": "0"}
    assert failover_report.readback_sentence([passed]) == \
        "The read-back of it passed: 0 acknowledged records lost, 0 duplicated."
    failed = {"verify": "FAILED: record at offset 7 content mismatch", "acked_lost": "", "duplicates": ""}
    assert "FAILED in 1 of them" in failover_report.readback_sentence([passed, failed])
    assert "nothing lost" not in failover_report.readback_sentence([passed, failed])


def test_footer_renders_unknown_host_memory():
    from kafka_compare import footer

    env = json.load(open(os.path.join(COMMITTED_RUN, "environment.json")))
    env["comparable"]["host_memory_bytes"] = ""
    assert footer.parse(footer.footer_text(env))["RAM"] == "unknown"


def test_the_latency_caveat_is_derived_and_absent_for_a_run_with_the_fixed_producer():
    from kafka_compare import failover_report

    env = json.load(open(os.path.join(COMMITTED_RUN, "environment.json")))
    rows = fschema.load_failover_run(COMMITTED_RUN).rows
    # The committed run was taken with the fixed producer, so it carries no caveat.
    assert failover_report.vtop_batch_pacing_note(env, rows) == ""
    # A run that records neither fix (as failover-20261110T185855Z did) gets both caveats.
    env["comparable"].pop("vtop_pacing")
    env["comparable"].pop("vtop_ack_stamp")
    note = failover_report.vtop_batch_pacing_note(env, rows)
    assert "up to 19.8 ms before their scheduled send time" in note  # (100 - 1) / 5000 s
    assert "after fsyncing its acked-floor file" in note
    assert "FIRST record" in note  # case kept inside the sentence
    env["comparable"]["vtop_pacing"] = "last-record-due"
    note = failover_report.vtop_batch_pacing_note(env, rows)
    assert "19.8 ms" not in note and note.startswith("**VTOP's latency") and "It stamped" in note
    # With only the unmeasured fsync left, the note claims no size for it.
    assert "not small" not in note and "cannot be quantified" in note
    env["comparable"]["vtop_ack_stamp"] = "on-answer"
    assert failover_report.vtop_batch_pacing_note(env, rows) == ""


def _copy_committed(tmp_path):
    import shutil

    target = tmp_path / "run"
    os.makedirs(target)
    for name in ("environment.json", "failover.csv", "timeline.csv"):
        shutil.copy2(os.path.join(COMMITTED_RUN, name), target / name)
    return target


def test_the_box_chart_labels_the_unclamped_median(tmp_path, monkeypatch):
    pytest.importorskip("matplotlib")
    import csv

    from kafka_compare import failover_report, report

    run = _copy_committed(tmp_path)
    with open(run / "failover.csv", newline="") as handle:
        rows = list(csv.DictReader(handle))
    target = next(r for r in rows if r["system"] == "kafka" and r["fault"] == "stop_leader")
    target["time_to_leader_ms"] = "0.4"  # under the old 1.0 ms clamp
    with open(run / "failover.csv", "w", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fschema.COLUMNS)
        writer.writeheader()
        writer.writerows(rows)
    seen = []
    real_median = failover_report.stats.median
    monkeypatch.setattr(failover_report.stats, "median", lambda values: seen.append(list(values)) or
                        real_median(values))
    assert report.main([str(run), "--img-dir", str(tmp_path / "img"), "--doc", str(tmp_path / "d.md")]) == 0
    assert any(0.4 in values for values in seen)
    assert not any(1.0 in values for values in seen)


def test_the_report_names_a_repetition_whose_gap_is_steady_state_jitter(tmp_path):
    pytest.importorskip("matplotlib")
    import csv

    from kafka_compare import report

    # The shape failover-20261110T185855Z had in Kafka stop_leader repetition 2: a 35 ms
    # longest gap, starting 615 ms after the fault, against a 30 ms steady-state gap.
    run = _copy_committed(tmp_path)
    with open(run / "failover.csv", newline="") as handle:
        rows = list(csv.DictReader(handle))
    target = next(r for r in rows if r["system"] == "kafka" and r["fault"] == "stop_leader"
                  and r["repetition"] == "2")
    target.update(unavailability_ms="35.0", gap_start_ms="615.3", baseline_max_gap_ms="30.0")
    with open(run / "failover.csv", "w", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fschema.COLUMNS)
        writer.writeheader()
        writer.writerows(rows)
    doc = tmp_path / "d.md"
    assert report.main([str(run), "--img-dir", str(tmp_path / "img"), "--doc", str(doc)]) == 0
    text = doc.read_text()
    assert "Kafka stop_leader repetition 2 (35 ms, starting 615 ms after the fault, against a 30 ms " \
           "steady-state longest gap)" in text
    assert "Kafka kill9_leader repetition" not in text.split("the producer saw no outage")[0]


def test_the_failover_report_writes_a_doc_given_as_a_bare_file_name(tmp_path, monkeypatch):
    pytest.importorskip("matplotlib")
    from kafka_compare import report

    monkeypatch.chdir(tmp_path)
    assert report.main([COMMITTED_RUN, "--img-dir", str(tmp_path / "img"), "--doc", "failover.md"]) == 0
    assert (tmp_path / "failover.md").is_file()


def _fake_archiver(write_for, returncode=0):
    """A `docker run ... tar czf /e/vtop-N-volume.tgz` stand-in that writes the archive for nodes in
    `write_for`, into the host directory bound at /e."""
    import subprocess

    def fake_sh(args, **_kwargs):
        host_dir = next(a.split(":")[0] for a in args if a.endswith(":/e"))
        target = next(a for a in args if a.startswith("/e/vtop-"))
        node = int(target.split("-")[1])
        if node in write_for:
            with open(os.path.join(host_dir, os.path.basename(target)), "wb") as handle:
                handle.write(b"tgz")
        return subprocess.CompletedProcess(args, returncode if node not in write_for else 0, "", "denied")

    return fake_sh


def test_the_evidence_directory_is_writable_by_the_container_user_and_archives_are_checked(tmp_path, monkeypatch):
    from kafka_compare import failover

    raw, evidence = tmp_path / "raw", tmp_path / "logs" / "evidence"
    raw.mkdir()
    (raw / "acks.log").write_text("1 100 5\n")
    monkeypatch.setattr(failover, "sh", _fake_archiver({1, 2, 3}))
    assert failover.save_vtop_evidence({"vtop_image": "img"}, str(raw), str(evidence)) == []
    assert evidence.stat().st_mode & 0o777 == 0o777  # uid 10001 on a native Linux daemon can write
    assert (evidence / "acks.log").is_file()


def test_an_archive_that_was_not_written_is_reported_not_ignored(tmp_path, monkeypatch):
    from kafka_compare import failover

    raw = tmp_path / "raw"
    raw.mkdir()
    monkeypatch.setattr(failover, "sh", _fake_archiver({1}, returncode=2))
    failed = failover.save_vtop_evidence({"vtop_image": "img"}, str(raw), str(tmp_path / "evidence"))
    assert [entry.split(" ")[0] for entry in failed] == ["kc-vtop-ha_vtop-2-data", "kc-vtop-ha_vtop-3-data"]
    assert "tar exit 2" in failed[0]


def _failed_readback_run(tmp_path, monkeypatch, archiver, verify=None):
    """The real run_vtop and run_rep over a repetition whose read-back FAILS, with Docker
    stubbed out: `archiver(node, host_dir)` plays the evidence tar for node 1-3 and returns
    its exit code (or raises). Returns (ctx, the systems `cluster_down` was called for)."""
    import subprocess
    import time as _time

    from kafka_compare import failover

    downs = []
    fault_ms = _time.time() * 1000

    def fake_sh(args, **_kwargs):
        if "tar" in args:
            host_dir = next(a.split(":")[0] for a in args if a.endswith(":/e"))
            node = int(next(a for a in args if a.startswith("/e/vtop-")).split("-")[1])
            return subprocess.CompletedProcess(args, archiver(node, host_dir), "", "tar: denied")
        return subprocess.CompletedProcess(args, 0, "", "")

    def fake_up(ctx, raw):
        # What the driver container leaves in /out for a finished repetition.
        t0 = int((fault_ms - 2000) * 1000)
        with open(os.path.join(raw, "acks.log"), "w") as handle:
            handle.write(f"{t0} 100 5000\n{t0 + 4_000_000} 200 5000\n")
        with open(os.path.join(raw, "lease.log"), "w") as handle:
            handle.write(f"{t0} {failover.NODE_UUID[1]} 3\n{t0 + 3_000_000} {failover.NODE_UUID[2]} 4\n")
        with open(os.path.join(raw, "driver.log"), "w") as handle:
            handle.write(f"{t0} attempt=1 produce holder={failover.NODE_UUID[1]} epoch=3 addr=vtop-1:9400 first=0\n")
        open(os.path.join(raw, "done"), "w").close()
        return 1, 3

    monkeypatch.setattr(failover, "sh", fake_sh)
    monkeypatch.setattr(failover, "vtop_up", fake_up)
    # The metadata leader is not the partition leader (node 1): an F1 kill under the selector (#597 plan D4).
    monkeypatch.setattr(failover, "vtop_meta", lambda *_a, **_k: {"current_leader": 2})
    monkeypatch.setattr(failover, "vtop_lease", lambda *_a: (failover.NODE_UUID[2], 4))
    monkeypatch.setattr(failover, "vtop_tool", verify or (lambda *_a, **_k: subprocess.CompletedProcess(
        [], 1, "", "record at offset 7 content mismatch")))
    monkeypatch.setattr(failover, "wait_until", lambda _t: None)
    monkeypatch.setattr(failover, "clock_probe", lambda _name: (0.0, 0.1))
    monkeypatch.setattr(failover, "inject", lambda *_a: fault_ms)
    monkeypatch.setattr(failover, "save_node_logs", lambda *_a, **_k: None)
    monkeypatch.setattr(failover, "cluster_down", lambda system, ctx: downs.append(system))
    ctx = {"run_id": "r", "run_dir": str(tmp_path / "run"), "work": str(tmp_path / "work"), "fingerprint": "f",
           "env": {"comparable": {"vtop_commit": "a" * 40}}, "rate": 100, "total": 200, "keep_raw": True,
           "certs": str(tmp_path / "certs"), "vtop_image": "img", "vtop_batch": 100, "vtop_value_bytes": 8,
           "csv": str(tmp_path / "f.csv"), "timeline": str(tmp_path / "t.csv"), "losses": []}
    fschema.write_header(ctx["csv"], fschema.COLUMNS_V2)
    fschema.write_header(ctx["timeline"], fschema.TIMELINE_COLUMNS_V2)
    return ctx, downs


def _archive(write: bytes | None, code: int = 0):
    def archiver(node, host_dir):
        if write is not None:
            with open(os.path.join(host_dir, f"vtop-{node}-volume.tgz"), "wb") as handle:
                handle.write(write)
        return code
    return archiver


def _csv_text(ctx):
    with open(ctx["csv"]) as handle:
        return handle.read()


def test_an_empty_archive_keeps_the_volumes_and_run_vtop_says_so_in_verify(tmp_path, monkeypatch):
    from kafka_compare import failover

    def archiver(node, host_dir):  # node 2's tar "succeeds" but leaves an empty file
        return _archive(b"" if node == 2 else b"tgz")(node, host_dir)

    ctx, downs = _failed_readback_run(tmp_path, monkeypatch, archiver)
    with pytest.raises(failover.EvidenceKept, match="kc-vtop-ha_vtop-2-data"):
        failover.run_rep(ctx, "vtop", "kill9_leader", 1)
    assert downs == []
    text = _csv_text(ctx)
    assert "FAILED: record at offset 7 content mismatch" in text  # written by run_vtop itself
    assert "volumes NOT archived, left in place: kc-vtop-ha_vtop-2-data" in text
    assert "vtop-1-data" not in text.split("left in place:")[1].split("\n")[0]


@pytest.mark.parametrize("raised", [__import__("subprocess").TimeoutExpired(["tar"], 600), OSError("disk full")])
def test_an_archiver_that_raises_keeps_every_volume(tmp_path, monkeypatch, raised):
    from kafka_compare import failover

    def archiver(node, host_dir):
        raise raised

    ctx, downs = _failed_readback_run(tmp_path, monkeypatch, archiver)
    with pytest.raises(failover.EvidenceKept, match="left in place"):
        failover.run_rep(ctx, "vtop", "kill9_leader", 1)
    assert downs == []  # no `down -v` over volumes nobody archived
    assert len(ctx["kept_volumes"]) == 3 and all("not archived yet" in v for v in ctx["kept_volumes"])
    # The row is still written: the header the helper wrote, plus run_rep's one row.
    with open(ctx["csv"], newline="") as handle:
        rows = list(__import__("csv").DictReader(handle))
    assert [(r["system"], r["fault"], r["repetition"], r["status"]) for r in rows] == \
        [("vtop", "kill9_leader", "1", "failed")]


def test_an_interrupt_while_archiving_keeps_every_volume(tmp_path, monkeypatch):
    from kafka_compare import failover

    def archiver(node, host_dir):
        raise KeyboardInterrupt

    ctx, downs = _failed_readback_run(tmp_path, monkeypatch, archiver)
    with pytest.raises(KeyboardInterrupt):
        failover.run_rep(ctx, "vtop", "kill9_leader", 1)
    assert downs == [] and len(ctx["kept_volumes"]) == 3


def test_verified_archives_release_the_volumes_for_teardown(tmp_path, monkeypatch):
    from kafka_compare import failover

    ctx, downs = _failed_readback_run(tmp_path, monkeypatch, _archive(b"tgz"))
    failover.run_rep(ctx, "vtop", "kill9_leader", 1)
    assert ctx["kept_volumes"] == [] and downs == ["vtop"]
    assert ctx["losses"] == ["vtop-kill9_leader-1"]
    assert "volumes NOT archived" not in _csv_text(ctx)


def _verify_raises(exc):
    def verify(*_args, **_kwargs):
        raise exc
    return verify


def test_a_read_back_that_times_out_is_a_failed_one_and_its_volumes_are_archived(tmp_path, monkeypatch):
    import subprocess

    from kafka_compare import failover

    archived = []

    def archiver(node, host_dir):
        archived.append(node)
        return _archive(b"tgz")(node, host_dir)

    ctx, downs = _failed_readback_run(tmp_path, monkeypatch, archiver,
                                      verify=_verify_raises(subprocess.TimeoutExpired(["vtop-node"], 600)))
    failover.run_rep(ctx, "vtop", "kill9_leader", 1)
    assert archived == [1, 2, 3]  # the evidence was taken before any teardown
    assert ctx["kept_volumes"] == [] and downs == ["vtop"]
    assert "FAILED: the read-back did not finish (TimeoutExpired" in _csv_text(ctx)
    assert ctx["losses"] == ["vtop-kill9_leader-1"]


def test_an_interrupted_read_back_keeps_every_volume(tmp_path, monkeypatch):
    from kafka_compare import failover

    ctx, downs = _failed_readback_run(tmp_path, monkeypatch, _archive(b"tgz"),
                                      verify=_verify_raises(KeyboardInterrupt()))
    with pytest.raises(KeyboardInterrupt):
        failover.run_rep(ctx, "vtop", "kill9_leader", 1)
    assert downs == [] and all("read-back unfinished" in v for v in ctx["kept_volumes"])


def test_a_passed_read_back_releases_the_volumes(tmp_path, monkeypatch):
    import subprocess

    from kafka_compare import failover

    passed = subprocess.CompletedProcess(
        [], 0, "verify_done records=200 next_offset=200 gaps=0 high_watermark=200\n", "")
    ctx, downs = _failed_readback_run(tmp_path, monkeypatch, _archive(None, code=1),
                                      verify=lambda *_a, **_k: passed)
    failover.run_rep(ctx, "vtop", "kill9_leader", 1)
    assert ctx["kept_volumes"] == [] and downs == ["vtop"] and ctx["losses"] == []



def _fo_row(**values):
    row = {"system": "vtop", "fault": "kill9_leader", "repetition": "2", "status": "ok",
           "unavailability_ms": "25000.0", "baseline_max_gap_ms": "40.0", "gap_start_ms": "1.0",
           "time_to_leader_ms": "12000.0", "p99_before_ms": "28.0"}
    row.update(values)
    return row


def test_a_gap_that_begins_after_the_new_leader_was_named_is_not_an_outage():
    from kafka_compare import failover_report

    # Kafka stop, rep 2 of failover-20261111T032549Z: leadership moved in 88 ms, longest gap 48 s later.
    assert failover_report.no_outage(_fo_row(system="kafka", fault="stop_leader", unavailability_ms="61.0",
                                             baseline_max_gap_ms="28.0", gap_start_ms="48404.6",
                                             time_to_leader_ms="87.6"))
    assert not failover_report.no_outage(_fo_row())  # a real 25 s window from the fault
    assert not failover_report.no_outage(_fo_row(time_to_leader_ms=""))


def test_the_contention_note_names_repetitions_behind_schedule_or_on_an_oversubscribed_host():
    from kafka_compare import failover_report

    env = {"comparable": {"host_logical_cpus": "18"}, "host_noise": {"per_repetition": {
        "vtop-kill9_leader-2": {"samples": 5, "load1_max": 19.66, "cpu_idle_pct_min": 22.11,
                                "docker_rust_builds_max": 5},
        "vtop-kill9_leader-5": {"samples": 5, "load1_max": 7.85, "cpu_idle_pct_min": 32.28,
                                "docker_rust_builds_max": 4}}}}
    behind = _fo_row(p99_before_ms="26327.1", baseline_max_gap_ms="609.3")
    quiet = _fo_row(repetition="5", p99_before_ms="30.0")
    note = failover_report.contention_note(env, [behind, quiet])
    assert "VTOP kill9_leader repetition 2 (30 s-before p99 26.3 s" in note and "more than a second behind" in note
    assert "above its 18 logical CPUs) during VTOP kill9_leader repetition 2:" in note
    assert "repetition 5" not in note  # a quiet repetition is not named
    assert failover_report.contention_note(env, [quiet]) == ""


def test_the_method_and_contention_text_name_the_windows_a_new_run_used():
    from kafka_compare import failover, failover_report

    # A committed run records no latency_windows: its page keeps the old sentence (regenerate.py's drift check
    # holds it byte for byte).
    env = json.load(open(os.path.join(V0111_RUN, "environment.json")))
    assert "latency_windows" not in env["comparable"]
    assert failover_report.method_text(env["comparable"]) == failover_report.METHOD
    old_note = failover_report.contention_note({"comparable": {}}, [_fo_row(p99_before_ms="7000.0")])
    assert "(30 s-before p99 7.00 s" in old_note
    # A new run records the windows; the method says acknowledged-before and due-after, the note likewise.
    new = {"latency_windows": failover.LATENCY_WINDOWS}
    text = failover_report.method_text(new)
    assert failover_report.METHOD_WINDOWS_BY_SCHEDULE not in text
    assert "p99 before: the records acknowledged in the {pre} s before the fault" in text
    assert "counts after,\n  not before." in text
    note = failover_report.contention_note({"comparable": new}, [_fo_row(p99_before_ms="7000.0")])
    assert "(p99 of the records acknowledged in the 30 s before 7.00 s" in note


V0111_RUN = os.path.join(os.path.dirname(__file__), "..", "kafka_compare", "results", "failover-v0111-c6i4x")


# ------------------------------------------------------------- a cell run's page (#597 H1)


def _render_cell_run(tmp_path, name, **plan):
    """Render a cell run built on the committed v0.11.1 environment, with `plan` passed to cell_environment."""
    from test_kafka_compare_failover_cells import (
        PROFILE,
        cell_environment,
        cell_row,
        cell_run,
        timeline_for,
        write_cell_run,
    )

    from kafka_compare import profiles, report

    env = json.load(open(os.path.join(V0111_RUN, "environment.json")))
    cells = cell_environment(**plan)
    env.update(run_id="fo-cells", matrix={**env["matrix"], **cells["matrix"]})
    env["matrix"].pop("repetitions")
    env["comparable"].update(profile=PROFILE.name, profile_params=profiles.params(PROFILE))
    env["timeouts"]["vtop_lease"] = {**profiles.effective_vtop_lease(PROFILE), "source": "profile matched-timeouts"}
    env.pop("host_noise", None)
    same = {"vtop_commit": env["comparable"]["vtop_commit"], "kafka_image": env["comparable"]["kafka_image"]}
    rows, _ = cell_run(env)
    for row in rows:
        row.update(same)
    rows.append(cell_row(env, "kafka", "kill9_controller", 11, status="refused", faulted_node="",
                         selector_note="selector: the controller (node 1) is also the partition leader",
                         note="selector: the controller (node 1) is also the partition leader", **same))
    directory = write_cell_run(tmp_path / name, env, rows, timeline_for(env, rows))
    doc = tmp_path / f"{name}.md"
    assert report.main([directory, "--img-dir", str(tmp_path / f"{name}-img"), "--doc", str(doc)]) == 0
    return env, doc.read_text()


def test_a_cell_run_renders_its_cells_profile_and_selector(tmp_path):
    # Here rather than beside the cell tests: the chart job, which installs matplotlib, runs this file.
    pytest.importorskip("matplotlib")
    from kafka_compare import footer

    env, text = _render_cell_run(tmp_path, "both")
    assert "| kill -9 of the controller (F2) | VTOP |" in text
    assert "**Cells (rule 7).**" in text and "Repetition (rule 7)" not in text
    assert "| Kafka broker | `broker.session.timeout.ms` | 9,000 ms | B |" in text
    assert "No `matched-timeouts` profile was run" not in text
    assert "Kafka kill9_controller: 1 of 11 attempts (first: selector: the controller (node 1)" in text
    assert "Both systems at profile matched-timeouts (one detection budget, 9 s" in text
    assert "10 s later" not in text  # the first runs' reading is about their logs, not this run's
    assert footer.fields(env)[1][-3] == ("repetitions", "10+ ok per cell, at most 20 attempts")
    # Kafka's idempotence-off plan runs alone: its page has its off cells and no VTOP row (review of #983).
    _env, text = _render_cell_run(tmp_path, "kafka", systems=("kafka",), off=("kill9_leader", "partition_leader"))
    assert "| kill -9 of the leader (F1), idempotence off | Kafka |" in text
    assert "| VTOP |" not in text and "| VTOP (native client" not in text
