"""The `region` kind (#747): VTOP alone, whole files, over TLS to buckets in other regions.

Cells:

- `untrusted` (correctness): the engine with a trust store that does not hold the endpoint's issuer must refuse the
  connection and store nothing. This is the proof that certificate checks are on, taken from the engine itself. No
  other run against a region counts until it has passed there;
- `tamper` (correctness): after a clean upload, an altered object, an altered manifest and a wrong manifest key must
  each be found, by scrub with the result class that names it. The proof that the checks of the other cells can fail;
- `smoke` (correctness): a transfer, judged by what is in the bucket. The one a hosted runner may run on any link;
- `transfer` (performance): the same, with its times;
- `kill` (correctness): `kill -9` while an upload is in progress, a restart, no gap and no duplicate.

Three outcomes besides `ok`. `failed`: the engine or the archive is wrong. `refused` with a note that starts
`NO RESULT`: the run did not reach the condition it is there to test (the kill came after the upload, the shaper
changed, the calibrations disagree), or the harness could not look (the capture lost packets, scrub could not read the
store, a probe had no answer), so it says nothing about the engine. `refused` otherwise: the run was not
allowed to start or to count (certificate checks not proven). None of them is a pass, and `run.py` ends non-zero for
each.
"""
from __future__ import annotations

import math
from collections.abc import Iterable, Sequence
from typing import Any, NamedTuple

import egress_baseline
from compare_common import schema
from lib import netem

NO_RESULT = "NO RESULT: "
CALIBRATION_TOLERANCE = 0.10
NOT_MEASURED = "not measured"
# How a check's column begins when the check itself did not get through: neither clean nor a finding.
COULD_NOT_LOOK = "could not look: "
FOUND = "found: "
SOURCE = "whole-file"  # the only source here, in the launch kit's spelling

# ------------------------------------------------------------------ links

# Bytes a full-size segment takes on the interface (1500 and the Ethernet header).
FRAME_BYTES = 1514
# A queue of one bandwidth-delay product is 1.5 kB in the engine's own region (about 1 ms), less than two packets: a
# queue that cannot hold a burst is a policer, and there is a link for that. So never under ten packets.
MIN_QUEUE_BYTES = 10 * FRAME_BYTES
# The issue's "10 Mbit/s token bucket of 5000 bytes"; the same burst lib/netem.py uses at this rate.
BURST_BYTES = 5000
# The calibration's datagram, and what it takes on the interface: 1400 and the UDP, IP and Ethernet headers.
CALIBRATION_PAYLOAD = 1400
CALIBRATION_FRAME = CALIBRATION_PAYLOAD + 8 + 20 + 14


class Link(NamedTuple):
    """What is added to the real path, in the upload direction only. The delay is never added: it is the region's."""

    rate_kbit: int
    loss_pct: float
    policed: bool


def _link(profile: str) -> Link:
    """The counterpart in egress_baseline.PROFILES, without its emulated delay."""
    values = egress_baseline.PROFILES[profile]
    policer = int(values.get("shaping_policer_kbps", 0))
    return Link(policer or int(values["shaping_bottleneck_kbps"]), float(values.get("shaping_loss_pct", 0)),
                bool(policer))


LINKS: dict[str, Link | None] = {
    "full": None,
    "limited": _link("wan100"),
    "limited-loss1": _link("wan100-loss1"),
    "limited-policed": _link("wan100-policed"),
}


def queue_bytes(link: Link, rtt_ms: float) -> int:
    """One bandwidth-delay product at the measured round trip, and never under ten packets. 0: a policer has none."""
    if link.policed:
        return 0
    return max(MIN_QUEUE_BYTES, math.ceil(link.rate_kbit * rtt_ms / 8))


def shape_arguments(link: Link, queue: int) -> list[str]:
    """shape.sh's arguments after the interface: rate, burst, queue (0 polices), and gemodel's p and r in percent."""
    p, r = netem.gemodel_params(link.loss_pct) if link.loss_pct else (0, 0)
    return [str(link.rate_kbit), str(BURST_BYTES), str(queue), str(p), str(r)]


def check_calibrations(link_name: str, before_mbps: float, after_mbps: float) -> float:
    """The link's reference rate, or CalibrationRefused naming both figures.

    A flood of UDP through the installed shape, so its delivered rate is the shape's own: neither 1% of loss nor a
    policer slows it down, and every shaped link is held to the rule (link_compare measures with TCP and cannot hold
    the policed link to it). Two figures more than 10% apart, or a mean more than 10% off the configured rate, mean
    the link was not the one the row names."""
    link = LINKS[link_name]
    assert link is not None
    for value in (before_mbps, after_mbps):
        if not (math.isfinite(value) and value > 0):
            raise CalibrationRefused(f"a calibration of {value!r} Mbit/s measured nothing")
    mean = (before_mbps + after_mbps) / 2
    if abs(before_mbps - after_mbps) / mean > CALIBRATION_TOLERANCE:
        raise CalibrationRefused(f"the calibrations before ({before_mbps:.3f} Mbit/s) and after ({after_mbps:.3f} "
                                 f"Mbit/s) the run are more than {CALIBRATION_TOLERANCE:.0%} apart: not one link")
    configured = link.rate_kbit / 1000 * CALIBRATION_PAYLOAD / CALIBRATION_FRAME
    if abs(mean - configured) / configured > CALIBRATION_TOLERANCE:
        raise CalibrationRefused(f"the link delivered {mean:.3f} Mbit/s where its shape gives {configured:.3f}")
    return round(mean, 3)


class CalibrationRefused(Exception):
    """The link was not one link, or not the one asked for."""


# ------------------------------------------------------- certificate checks


def tls_problems(config: dict[str, Any], environment: dict[str, str]) -> list[str]:
    """Everything in an engine's upload settings and environment that would let data leave without a checked
    certificate. `config` is the `upload` block; a missing endpoint is AWS's own, which is https."""
    problems = []
    if config.get("verify_tls") is not True:
        problems.append(f"upload.verify_tls is {config.get('verify_tls')!r}, not true")
    if not str(config.get("endpoint_url", "https://")).startswith("https://"):
        problems.append(f"upload.endpoint_url is {config['endpoint_url']!r}, not https://")
    for name in ("VTOP_S3_VERIFY_TLS", "VTOP_S3_ENDPOINT_URL", "AWS_ENDPOINT_URL", "AWS_ENDPOINT_URL_S3"):
        if name in environment:
            problems.append(f"{name} is set in the engine's environment and overrides the configuration")
    return problems


# ----------------------------------------------------------------- rows

CELLS = {"untrusted": "correctness", "tamper": "correctness", "smoke": "correctness", "transfer": "performance",
         "kill": "correctness"}
ARCHIVE = ("files_expected", "objects_committed", "objects_mismatched", "objects_extra", "manifests",
           "manifests_bad", "payload_bytes", "strong_verified", "failed_batches", "audit_coverage", "scrub")
TRAFFIC = ("engine_sent_bytes", "engine_received_bytes")
TIMES = ("seconds_to_complete", "archived_mbps", "batch_ms_p50", "upload_ms_p50", "verify_ms_p50", "verify_share")
LINK = ("queue_bytes", "calib_before_mbps", "calib_after_mbps", "link_reference_mbps", "archived_share_of_link",
        "shaper_drops", "retransmitted_segments")
TLS = ("tls_verify", "tls_version", "tls_group", "tls_cipher", "rtt_connect_ms", "rtt_engine_ms", "tls_first_reply_ms",
       "connections", "handshakes", "handshakes_resumed", "handshakes_unread", "handshakes_per_batch",
       "capture_dropped")
KILL = ("committed_at_kill", "uploads_in_flight_at_kill", "seconds_to_recover", "uploads_left_after_recovery")
TAMPER = ("altered_object", "altered_manifest", "wrong_key")
METRIC_COLUMNS = ARCHIVE + TRAFFIC + TIMES + LINK + TLS + KILL + TAMPER

_TRANSFER = ARCHIVE + TRAFFIC + ("seconds_to_complete",) + TLS
REQUIRED = {
    "untrusted": ("tls_verify", "objects_committed", "rtt_connect_ms"),
    "tamper": _TRANSFER + TAMPER,
    "smoke": _TRANSFER,
    "transfer": _TRANSFER + TIMES,
    "kill": _TRANSFER + KILL,
}
SHAPED_COLUMNS = ("calib_before_mbps", "calib_after_mbps", "link_reference_mbps", "shaper_drops")


def transfer_problems(out: dict[str, Any]) -> list[str]:
    """What is wrong with an archive after a transfer; empty when every file is there once and everything agrees."""
    number = {name: int(out[name]) for name in ("files_expected", "objects_committed", "objects_mismatched",
                                                "objects_extra", "manifests_bad", "strong_verified")}
    problems = []
    if number["objects_committed"] != number["files_expected"]:
        problems.append(f"{number['objects_committed']} of {number['files_expected']} files are in the bucket")
    if number["objects_mismatched"]:
        problems.append(f"{number['objects_mismatched']} objects do not hold what was sent")
    if number["objects_extra"]:
        problems.append(f"{number['objects_extra']} objects are stored twice")
    if number["manifests_bad"]:
        problems.append(f"{number['manifests_bad']} manifests are missing or do not match their object")
    if number["strong_verified"] < number["files_expected"]:
        problems.append(f"{number['strong_verified']} of {number['files_expected']} batches were verified strongly "
                        "before their source was committed")
    for check in ("audit_coverage", "scrub"):
        if out[check] not in ("clean", "not run") and not str(out[check]).startswith(COULD_NOT_LOOK):
            problems.append(f"{check.replace('_', ' ')} says: {out[check]}")
    return problems


def undecided(out: dict[str, Any]) -> list[str]:
    """The checks of a transfer that did not get through, so that nobody knows what they would have found."""
    return [f"{check.replace('_', ' ')} {out[check]}" for check in ("audit_coverage", "scrub", *TAMPER)
            if str(out.get(check, "")).startswith(COULD_NOT_LOOK)]


def capture_problems(row: dict[str, Any]) -> list[str]:
    """Why the handshake columns of this row are no measurement."""
    problems = [f"{name} is not measured" for name in (
        "tls_version", "tls_group", "tls_cipher", "connections", "handshakes", "handshakes_per_batch",
        "capture_dropped") if str(row[name]) == NOT_MEASURED]
    if problems:
        return problems
    if int(row["capture_dropped"]):
        problems.append(f"the capture lost {row['capture_dropped']} packets")
    if not int(row["handshakes"]):
        problems.append("the capture read no handshake")
    if int(row["handshakes_unread"]) and f"unread={row['handshakes_unread']}" not in str(row["tls_group"]):
        problems.append("connections without a readable handshake are not in the tallies")
    return problems


def needed_columns(cell: str, link: str) -> tuple[str, ...]:
    shaped = SHAPED_COLUMNS if LINKS.get(link) and cell != "untrusted" else ()
    # After a kill the time holds the pause in which the harness looks at the stopped engine: no share of a link.
    return REQUIRED.get(cell, ()) + shaped + (("archived_share_of_link",) if shaped and cell != "kill" else ())


def check_row(row: dict[str, str]) -> list[str]:
    """An ok row that could not have been one."""
    if row["status"] != "ok":
        return []
    cell, problems = row["cell"], []
    needed = needed_columns(cell, row["link"])
    missing = [column for column in needed if row.get(column, "") == ""]
    if missing:
        return [f"an ok {cell} row lacks {', '.join(missing)}"]
    if row["tls_verify"] != "on":
        problems.append(f"certificate checks were {row['tls_verify']!r}, not proven on")
    if cell == "untrusted":
        if row["objects_committed"] != "0":
            problems.append("the engine stored objects over a certificate it could not have trusted")
        return problems
    problems += transfer_problems(row) + undecided(row) + capture_problems(row)
    if LINKS.get(row["link"]):
        try:
            check_calibrations(row["link"], float(row["calib_before_mbps"]), float(row["calib_after_mbps"]))
        except CalibrationRefused as exc:
            problems.append(str(exc))
    if cell == "kill" and (int(row["uploads_in_flight_at_kill"]) < 1
                           or int(row["committed_at_kill"]) >= int(row["files_expected"])):
        problems.append("the kill did not come during an upload")
    if cell == "tamper" and any(not row[column].startswith(FOUND) for column in TAMPER):
        problems.append("a planted change was not found")
    return problems


KIND = schema.Kind(
    name="region",
    family="link",
    use_cases=("c",),
    # `round` is the repetition: the plan's variants are in run order, so that the regions' order can turn by one
    # from round to round. The shared `repetition` column is always 1.
    # `source` is in every row because the launch kit compares it with what the round asked for.
    variant_columns=("source", "region", "link", "workload", "round"),
    metric_columns=METRIC_COLUMNS,
    cells=CELLS,
    profiles={"vtop": ("strong",)},
    check_row=check_row,
)


def median(values: Iterable[float]) -> float | None:
    ordered = sorted(values)
    if not ordered:
        return None
    middle = len(ordered) // 2
    return ordered[middle] if len(ordered) % 2 else (ordered[middle - 1] + ordered[middle]) / 2


def tally(values: Sequence[str]) -> str:
    """`X25519MLKEM768=412; x25519=3`: every value seen and how often, the most frequent first."""
    counts = {value: values.count(value) for value in set(values)}
    return "; ".join(f"{name}={count}" for name, count in sorted(counts.items(), key=lambda kv: (-kv[1], kv[0])))
