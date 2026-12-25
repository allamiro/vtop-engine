"""The `tls` kind (#747): one engine and one store, over TLS with a hybrid key exchange, a classical one, and none.

Arms (`arm`):

- `tls-hybrid`: TLS 1.3 with X25519MLKEM768, what VTOP offers first;
- `tls-x25519`: TLS 1.3 at an endpoint that accepts X25519 only. The engine's S3 client cannot be limited to a group,
  so it still offers the hybrid group on its first connections, beside X25519 (`client_key_shares`);
- `plain`: HTTP.

Cells: `hosted`, a correctness cell, is the one a hosted runner may run: the schema refuses performance rows from a
shared runner, and the figures of these rows are indicative. `cost`, a performance cell, is the same run on a
dedicated host.

`failed`: the archive is wrong, or the engine did not finish. `refused` with `NO RESULT`: the arm did not get its
protocol, the link was not the one asked for, or a meter cannot be trusted. Neither is reported, and `run.py` ends
non-zero for both.
"""
from __future__ import annotations

from typing import Any

from compare_common import schema
from region_compare import kind as region

NO_RESULT = region.NO_RESULT
ARMS = ("tls-hybrid", "tls-x25519", "plain")
GROUPS = {"tls-hybrid": "X25519MLKEM768", "tls-x25519": "x25519"}
VERSION, CIPHER = "TLSv1.3", "TLS_AES_128_GCM_SHA256"
CLEAR = "HTTP in clear"
# (source, workload): (files, bytes each). A line file is as many whole lines as fit.
WORKLOADS = {
    ("whole-file", "large"): (48, 20 * 1024 * 1024),
    ("whole-file", "small"): (1000, 4096),
    ("file", "lines"): (8, 32 * 1024 * 1024),
    ("syslog-spool", "lines"): (8, 32 * 1024 * 1024),
}
DELAYS_MS = (0, 80)
# The largest frame on a 1500-byte link. A mean above it means that merged segments were counted as one packet, and
# the headers of all but the first left out.
FRAME_BYTES = 1514

CELLS = {"hosted": "correctness", "cost": "performance"}
DATA = ("files_expected", "source_bytes", "payload_bytes", "objects", "objects_mismatched", "objects_unexplained",
        "ranges_wrong", "verification", "failed_batches")
TIMES = ("seconds_to_complete", "archived_mbps", "batch_ms_p50", "upload_ms_p50", "verify_ms_p50")
CPU = ("cpu_seconds", "cpu_user_seconds", "cpu_kernel_seconds", "cpu_throttled_seconds", "cpu_samples",
       "terminator_cpu_seconds", "host_busy_share", "host_steal_share")
WIRE = ("wire_sent_bytes", "wire_sent_packets", "wire_received_bytes", "wire_received_packets",
        "interface_sent_bytes", "interface_received_bytes", "retransmitted_segments")
PROOF = ("protocol", "key_exchange", "cipher", "connections", "connections_unused", "handshakes_resumed",
         "handshakes_retried", "client_key_shares", "client_hello_bytes", "capture_dropped", "rtt_ms", "requests",
         "request_errors", "payload_signing")
METRIC_COLUMNS = DATA + TIMES + CPU + WIRE + PROOF


def data_problems(out: dict[str, Any]) -> list[str]:
    """What is wrong with the archive."""
    problems = []
    if int(out["objects_mismatched"]):
        problems.append(f"{out['objects_mismatched']} objects do not hold what was sent")
    if int(out["objects_unexplained"]):
        problems.append(f"{out['objects_unexplained']} objects have no manifest, or manifests no object")
    if int(out["ranges_wrong"]):
        problems.append(f"{out['ranges_wrong']} source files are not covered exactly once")
    if int(out["payload_bytes"]) != int(out["source_bytes"]):
        problems.append(f"{out['payload_bytes']} bytes are archived of {out['source_bytes']}")
    if set(names(out["verification"])) != {"strong"}:
        problems.append(f"batches were verified as {out['verification'] or 'nothing'}, not all strongly")
    return problems


def names(tally: Any) -> list[str]:
    """The values in a `region.tally` text."""
    return [part.rpartition("=")[0] for part in str(tally).split("; ") if part]


def arm_problems(arm: str, out: dict[str, Any]) -> list[str]:
    """Why these columns do not show that every connection was the arm's. `proof.py` fills them from the packets."""
    group = GROUPS.get(arm)
    wanted = {"protocol": VERSION if group else CLEAR, "key_exchange": group or "", "cipher": CIPHER if group else ""}
    problems = [f"{column.replace('_', ' ')} was {out[column] or 'none'}, not {value or 'none'}"
                for column, value in wanted.items() if names(out[column]) != ([value] if value else [])]
    if int(out["connections"]) - int(out["connections_unused"]) < 1:
        problems.append("the capture saw no connection in use")
    if int(out["handshakes_resumed"]):
        problems.append(f"{out['handshakes_resumed']} handshakes were resumed, so they cost less than a full one")
    return problems


def condition_problems(delay_ms: int, out: dict[str, Any]) -> list[str]:
    """Why the run was not the one asked for, or repeated work that then counts twice."""
    problems, rtt = [], float(out["rtt_ms"])
    if not (delay_ms * 0.9 <= rtt <= delay_ms * 1.1 + 5):
        problems.append(f"the median round trip was {rtt:.2f} ms with a delay of {delay_ms} ms")
    if int(out["failed_batches"]):
        problems.append(f"{out['failed_batches']} batches failed, and what they used counts too")
    if out["request_errors"] != "none":
        problems.append(f"requests were answered with an error, so work was repeated: {out['request_errors']}")
    return problems


def meter_problems(out: dict[str, Any]) -> list[str]:
    """Why the CPU or the wire figures are no measurement."""
    problems = []
    for way in ("sent", "received"):
        size, packets = int(out[f"wire_{way}_bytes"]), int(out[f"wire_{way}_packets"])
        if not packets or size / packets > FRAME_BYTES:
            problems.append(f"the wire counter ({way}) says {size} bytes in {packets} packets: it did not count "
                            "single frames")
    if int(out["wire_sent_bytes"]) < int(out["payload_bytes"]):
        problems.append(f"the wire counter says {out['wire_sent_bytes']} bytes were sent, less than was archived")
    if float(out["cpu_seconds"]) <= 0:
        problems.append("the engine is said to have used no CPU time")
    return problems


def check_row(row: dict[str, str]) -> list[str]:
    """An ok row that could not have been one."""
    if row["status"] != "ok":
        return []
    missing = [column for column in METRIC_COLUMNS if row.get(column, "") == ""
               and not (row["arm"] == "plain" and column in ("key_exchange", "cipher", "client_key_shares",
                                                             "client_hello_bytes"))]
    if missing:
        return [f"an ok row lacks {', '.join(missing)}"]
    if row["arm"] not in ARMS or (row["source"], row["workload"]) not in WORKLOADS:
        return ["an unknown arm, source or workload"]
    problems = data_problems(row) + arm_problems(row["arm"], row) + meter_problems(row)
    return problems + condition_problems(int(row["delay_ms"]), row)


KIND = schema.Kind(
    name="tls",
    family="link",
    use_cases=("c",),
    # `round` is the repetition: the plan lists its runs in order, so that the arms' order can change with the round.
    # The shared `repetition` column is always 1.
    variant_columns=("source", "workload", "delay_ms", "arm", "round"),
    metric_columns=METRIC_COLUMNS,
    cells=CELLS,
    profiles={"vtop": ("strong",)},
    check_row=check_row,
)
