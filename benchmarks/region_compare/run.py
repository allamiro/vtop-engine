#!/usr/bin/env python3
"""VTOP to object storage in other regions: real TLS, full and limited links, a kill during upload (#747).

    python3 benchmarks/region_compare/run.py --plan jan-regions --dry-run      # the rows and projected hours
    python3 benchmarks/region_compare/run.py --plan lab --release v0.12.13     # a hosted runner, no AWS
    python3 benchmarks/region_compare/run.py --plan smoke --bucket-prefix NAME # real regions, minutes
    python3 benchmarks/region_compare/run.py --check benchmarks/region_compare/results/<run-id>
    python3 benchmarks/region_compare/run.py --plan jan-regions --bucket-prefix NAME --remove-buckets

A run uploads seeded files with one engine to one region's bucket, over one link, and then the harness reads every
object back with its own client and compares SHA-256 (`check.py`). rig.py builds the containers, shape.sh the limited
links, capture.py reads the TLS handshakes, kind.py says what a row must hold. README.md says what is measured.

Ends 0 only when every planned row is there and `ok`; 3 when rows remain, 4 when a row failed, 5 when a row is
`refused` (a run that did not reach its condition says NO RESULT), 2 when nothing was started, 1 when the harness
itself could not go on (the rows are kept, and `--resume` goes on from there).
"""
from __future__ import annotations

import argparse
import csv
import json
import os
import re
import shutil
import signal
import subprocess
import sys
import tempfile
import time
from typing import Any, NamedTuple

HERE = os.path.dirname(os.path.realpath(__file__))
BENCH = os.path.dirname(HERE)
REPO = os.path.dirname(BENCH)
if BENCH not in sys.path:
    sys.path.insert(0, BENCH)

from compare_common import environment, lab, registry, row_evidence, runner, schema  # noqa: E402
from compare_common import plan as plans  # noqa: E402
from link_compare import gen  # noqa: E402
from region_compare import capture, check, cost, rig  # noqa: E402
from region_compare import kind as region  # noqa: E402
from region_compare.kind import COULD_NOT_LOOK, FOUND, KIND, NO_RESULT  # noqa: E402

PLANS = os.path.join(HERE, "plans.json")
RESULTS = os.path.join(HERE, "results")
CONFIG = "benchmarks/region_compare/tools/vtop.yaml.in"
TRACKED = [f"benchmarks/region_compare/{name}" for name in (
    "tools/vtop.yaml.in", "shape.sh", "run.py", "rig.py", "check.py", "capture.py", "kind.py", "cost.py")]
RELEASE = re.compile(r"^v(\d+\.\d+\.\d+(-rc\.\d+)?)$")
IMAGE = "ghcr.io/allamiro/vtop-engine"
SEED = 747
WORKLOADS = {"large": (48, 20 * 1024 * 1024), "small": (10_000, 4096)}
LAB_DELAY_MS = 80
MAX_HARNESS_FAULTS = 3  # in a row; one lost probe costs a row, a network that is gone ends the stage
# scrub's results that are neither good nor a finding: it could not read, or could not compare.
SCRUB_BLIND = {"limited", "unreadable", "unsupported_version"}
# What each planted plan must come to: per cell, the status and words of the note. `--assert-planted` holds a run
# to it, and every other row to `ok`.
PLANTED = {
    "altered-object": {"smoke": ("failed", "do not hold what was sent")},
    "tamper-unseen": {"tamper": ("failed", "altered_object was missed by scrub and the harness")},
    "scrub-blind": {"tamper": ("refused", NO_RESULT + "scrub could not look")},
    "checks-off": {"untrusted": ("failed", "certificate checks are off"),
                   "smoke": ("refused", "certificate checks were not shown to be on")},
    "shaper-changed": {"smoke": ("refused", NO_RESULT + "the shaper changed")},
    "late-kill": {"kill": ("refused", NO_RESULT + "the kill came")},
}
# What a page that shows a result has to say with it (`scope`). Recorded in the run and printed by --check.
SCOPE = {
    "sources": "whole-file. NOT CHECKED: file, syslog_spool, kafka",
    "calibration": "the shaper on this host, not the path to the region",
}
JANUARY_SCOPE = {
    "repetitions": "three rounds of the large files on the full link; the 10,000 small files ran once per region, so "
                   "their figures have no spread",
    "limited links": "24 files of 20 MiB, and 12 where the link polices, instead of 48; three rounds in the three far "
                     "regions and one in the engine's own region",
    "kills": "one per region on the full link and one on each limited link, not one for every pair of the two",
    "scrub": "in round 1 of the large files only; every object of every run was read back and compared",
}
MEASURED = {
    "tls_version, tls_group, tls_cipher": "the ServerHello of each of the engine's connections, captured at its own "
                                          "interface; `not measured` where it could not be read",
    "tls_verify": "the engine refused this region's endpoint when its trust store lacked the issuer (`untrusted`)",
    "rtt_connect_ms": "the median of nine TCP connects from the host, before the run, past the shape",
    "rtt_engine_ms": "the median SYN to SYN-ACK of the engine's connections, the shape's queue included",
    "tls_first_reply_ms": "the median ClientHello to ServerHello of the engine's connections",
    "handshakes_per_batch": "captured handshakes over committed batches",
    "engine_sent_bytes, engine_received_bytes": "the engine's interface, from its start to its stop, headers and "
                                                "repeated segments included",
    "archived_mbps": "payload_bytes in bits over seconds_to_complete, which runs from the engine's start to its last "
                     "commit: start-up, hashing, the upload, the read-back that verifies it, and the commit. Empty "
                     "after a kill",
    "archived_share_of_link": "archived_mbps over link_reference_mbps. Not how full the link was during the upload",
    "uploads_left_after_recovery": "unfinished uploads in the store when the restarted engine had committed every file",
    "link_reference_mbps": "a UDP flood through the same shape to a peer on this host: the shape, not the long path",
}


def log(message: str) -> None:
    lab.log("region-compare", message)


def workload(item: plans.Planned) -> tuple[int, int]:
    """(files, bytes each) of a planned run."""
    files, size = WORKLOADS[item.variant["workload"]]
    return int(item.params.get("files", files)), size


def slug(item: plans.Planned) -> str:
    return "-".join([item.cell, *(str(item.variant[column]) for column in KIND.variant_columns)])


def config_text(target: rig.Target, prefix: str) -> str:
    with open(os.path.join(REPO, CONFIG), encoding="utf-8") as handle:
        text = handle.read()
    endpoint = f"  endpoint_url: {target.endpoint}\n  force_path_style: true\n" if target.lab else ""
    for name, value in (("BUCKET", target.bucket), ("PREFIX", prefix), ("REGION", _region(target)),
                        ("ENDPOINT", endpoint)):
        text = text.replace(f"@{name}@", value)
    return text


def _region(target: rig.Target) -> str:
    return "us-east-1" if target.lab else target.region


def upload_block(text: str) -> dict[str, Any]:
    """The scalar keys of the rendered `upload:` block: what `tls_problems` judges is the text the engine reads."""
    out: dict[str, Any] = {}
    for line in text.split("\nupload:\n", 1)[1].splitlines():
        match = re.match(r"  ([a-z_]+): *(.*?) *$", line)
        if match:
            value = match[2].strip('"')
            out[match[1]] = {"true": True, "false": False}.get(value, value)
    return out


class CannotClear(Exception):
    """What an earlier attempt left cannot be removed, so the next run would be judged with it. It ends the stage."""


def harness_faults() -> tuple[type[Exception], ...]:
    """What a probe, a container command or a request to the store raises when it does not get through."""
    try:
        from botocore.exceptions import BotoCoreError, ClientError
    except ImportError:
        return OSError, RuntimeError, subprocess.SubprocessError
    return OSError, RuntimeError, subprocess.SubprocessError, BotoCoreError, ClientError


class Limits:
    """What one engine may use before it is stopped: bytes on its interface, and failed batches. The most a round can
    cost rests on this (`cost.worst_usd`)."""

    def __init__(self, the_rig: Any, said: rig.Log, allowed_bytes: int):
        self.rig, self.said, self.allowed = the_rig, said, allowed_bytes
        self.began, self.next, self.reason = the_rig.traffic(), 0.0, ""

    def used(self) -> tuple[int, int]:
        sent, received = self.rig.traffic()
        return sent - self.began[0], received - self.began[1]

    def reached(self) -> bool:
        if not self.reason and self.said.failed > cost.MAX_FAILED_BATCHES:
            self.reason = f"{self.said.failed} batches failed, more than the {cost.MAX_FAILED_BATCHES} a run may have"
        if not self.reason and time.monotonic() >= self.next:
            self.next = time.monotonic() + 1
            used = sum(self.used())
            if used > self.allowed:
                self.reason = f"the engine moved {used} bytes, more than the {self.allowed} this run may use"
        return bool(self.reason)


class Scrubbed(NamedTuple):
    text: str  # "clean", "could not look: ...", or what was found and how often
    found: dict[str, int]  # by result class, the good ones left out
    uris: set[str]  # the objects and manifests of the findings


def read_scrub(code: int, printed: str, logged: str) -> Scrubbed:
    """What `vtopctl --json scrub` found. Its exit code alone does not say: it is not 0 for a batch it could not read
    either, and that is no finding."""
    try:
        report = json.loads(printed)
        results = {name: count for name, count in report["results"].items() if count and name != "ok"}
        uris = {finding[name] for finding in report["findings"] for name in ("object_uri", "manifest_uri")}
        whole = report["passed"] and code == 0 and 0 < report["checked"] == report["committed_rows"]
        stopped = report.get("incomplete")
    except (ValueError, KeyError, TypeError, AttributeError):
        return Scrubbed(f"{COULD_NOT_LOOK}exit {code}: {last_line(logged or printed)}", {}, set())
    said = ", ".join(f"{name}={count}" for name, count in sorted(results.items()))
    if set(results) - SCRUB_BLIND:
        return Scrubbed(said, results, uris)
    if whole and not results:
        return Scrubbed("clean", {}, uris)
    why = said or f"{report['checked']} of {report['committed_rows']} batches checked, exit {code}"
    return Scrubbed(COULD_NOT_LOOK + (f"{why}; it stopped early" if stopped else why), results, uris)


def read_audit(code: int, printed: str, logged: str) -> str:
    """The same of `vtopctl --json audit-coverage --check-storage`: "clean", "could not look: ...", or the finding."""
    try:
        report = json.loads(printed)
        units, storage, stopped = report["units"], report["storage"], report.get("storage_incomplete")
        holes = sum(len(unit["failed_holes"]) + len(unit["unexplained_holes"]) for unit in units)
        # An object that is gone is "not readable" too. The harness's own reading decides that.
        unread = [one["problem"] for one in storage if one.get("kind") or one["problem"].startswith("not readable")]
        wrong = [one["problem"] for one in storage if one["problem"] not in unread]
    except (ValueError, KeyError, TypeError, AttributeError):
        return f"{COULD_NOT_LOOK}exit {code}: {last_line(logged or printed)}"
    if code and (wrong or holes):
        return f"exit {code}: {len(wrong)} objects or manifests, {holes} holes: {(wrong or ['a hole'])[0][:200]}"
    if unread or stopped:
        return f"{COULD_NOT_LOOK}{len(unread)} not checked: {(unread or ['the ledger could not be read'])[0][:200]}"
    return "clean" if code == 0 else f"exit {code}: {last_line(logged)}"


def last_line(text: str) -> str:
    return text.strip().splitlines()[-1][:300] if text.strip() else "it said nothing"


class Harness:
    def __init__(self, the_rig: rig.Rig, targets: dict[str, rig.Target], run_dir: str, env: dict[str, Any]):
        self.rig, self.targets, self.run_dir, self.env = the_rig, targets, run_dir, env
        self.plant = env["plan"].get("plant")
        self.sent: dict[str, tuple[int, str]] = {}
        self.dataset: tuple[int, int] | None = None
        self.stores: dict[str, check.Store] = {}
        self.credentials: rig.Credentials | None = None
        self.faults = 0  # in a row

    # -------------------------------------------------------------- set-up

    def store(self, name: str) -> check.Store:
        if name not in self.stores:
            target = self.targets[name]
            static = lab_credentials() if target.lab else None
            self.stores[name] = check.Store(_region(target), target.bucket, target.endpoint,
                                            self.rig.path("tls", "authority.pem") if target.lab else None, static)
        return self.stores[name]

    def files(self, count: int, size: int) -> None:
        if self.dataset == (count, size):
            return
        base = self.rig.path("generated")
        made = gen.generate(base, count, size / gen.CHUNK, SEED)
        # The bind mount is of the directory itself, so its entries are replaced and it is not.
        held = self.rig.path("files")
        for name in os.listdir(held):
            os.remove(os.path.join(held, name))
        for name in os.listdir(os.path.join(base, "files")):
            os.replace(os.path.join(base, "files", name), os.path.join(held, name))
        self.sent = {name: (int(facts[0]), facts[1]) for name, facts in made.items()}
        self.dataset = (count, size)

    def environment(self, target: rig.Target, key: str, trust: str | None = None) -> dict[str, str]:
        """The engine's. `trust` is the authority it trusts; None: the system's store, or the lab's authority."""
        out = {"AWS_CONFIG_FILE": "/aws/config", "AWS_SHARED_CREDENTIALS_FILE": "/aws/none",
               "AWS_EC2_METADATA_DISABLED": "true", "VTOP_MANIFEST_MAC": key}
        trust = trust or ("authority" if target.lab else None)
        return {**out, "SSL_CERT_FILE": f"/tls/{trust}.pem"} if trust else out

    def proven(self, name: str) -> bool:
        """Whether this run has a row that shows certificate checks on for the region."""
        rows = schema.read_rows(os.path.join(self.run_dir, "region.csv"), KIND)
        return any(row["cell"] == "untrusted" and row["region"] == name and row["status"] == "ok" for row in rows)

    # --------------------------------------------------------------- a run

    def execute(self, item: plans.Planned) -> dict[str, Any]:
        """The row of one run. What the harness could not do is NO RESULT and the stage goes on, unless it could not
        do anything several times in a row."""
        # `untrusted` sends nothing, and without it the region is lost for the whole plan: it is tried again.
        tries = 3 if item.cell == "untrusted" else 1
        while True:
            out: dict[str, Any] = {}
            tries -= 1
            try:
                self.attempt(item, out)
            except runner.ToolFailed as exc:
                out.update(status="failed", note=str(exc))
            except harness_faults() as exc:
                why = self.redacted(f"{type(exc).__name__}: {exc}")[:400]
                if tries:
                    log(f"{slug(item)} is tried again: {why}")
                    continue
                self.faults += 1
                if self.faults >= MAX_HARNESS_FAULTS:
                    raise
                wrong = int(out.get("objects_mismatched") or 0)
                out.update(status="failed", note=f"{wrong} objects do not hold what was sent; also: {why}") if wrong \
                    else out.update(status="refused", note=f"{NO_RESULT}the harness could not do its part: {why}")
                return out
            self.faults = 0
            return out

    def spare(self, region_name: str) -> int:
        """The bytes that the runs of this plan may still use in a region over what they should."""
        due = {item.key(KIND.variant_columns): item for item in plans.schedule(self.env["plan"], KIND)}
        left = cost.spare_bytes(self.env["plan"], region_name)
        for row in schema.read_rows(os.path.join(self.run_dir, "region.csv"), KIND):
            if row["region"] == region_name and row["engine_sent_bytes"]:
                item = due[schema.row_key(row, KIND)]
                left -= max(0, int(row["engine_sent_bytes"]) + int(row["engine_received_bytes"]) - expected(item))
        return left

    def attempt(self, item: plans.Planned, out: dict[str, Any]) -> None:
        target = self.targets[item.variant["region"]]
        link = region.LINKS[item.variant["link"]]
        if item.cell != "untrusted" and not self.proven(target.region):
            raise runner.CellRefused("certificate checks were not shown to be on for this region in this run "
                                     "(its `untrusted` row is not ok), so nothing sent to it counts")
        self.files(*workload(item))
        prefix = f"{self.env['run_id']}/{slug(item)}"
        store, key = self.store(target.region), rig.new_key()
        text, settings = config_text(target, prefix), self.environment(target, key)
        problems = region.tls_problems(upload_block(text), settings)
        if problems:
            raise runner.CellRefused("certificate checks are off: " + "; ".join(problems))
        self.rig.write_config(text)
        self.rig.fresh_state()
        # A run that was cut off hard is run again under the same prefix. What it left would be the engine's fault.
        try:
            store.empty(prefix)
        except Exception as exc:
            raise CannotClear(f"what an earlier attempt left of {slug(item)} could not be removed: "
                              f"{self.redacted(str(exc))}") from exc
        out["rtt_connect_ms"] = f"{self.rig.round_trip_ms(target):.2f}"
        try:
            if item.cell == "untrusted":
                out.update(self.untrusted(item, target, store, key, prefix))
            else:
                out["tls_verify"] = "on"
                self.transfer(item, target, store, settings, prefix, link, out)
        finally:
            self.rig.discard()  # first, or it could go on storing
            self.clear(store, prefix)
        if self.credentials and self.credentials.failure:
            log(f"the engine's credentials could not be renewed: {self.credentials.failure}")

    @staticmethod
    def clear(store: check.Store, prefix: str) -> None:
        """Delete a judged run's objects. When that fails they cost a little until the bucket goes, and no other run
        reads them, so it is said and the round goes on."""
        try:
            store.empty(prefix)
        except Exception as exc:  # noqa: BLE001 - see above
            log(f"WARNING: the objects of {prefix} were left in the bucket: {type(exc).__name__}")

    def keep(self, item: plans.Planned, sent: dict[str, tuple[int, str]], objects: list[check.Object]) -> str:
        """What the row can be counted again from: the objects are deleted after it (`compare_common.row_evidence`)."""
        return row_evidence.write_files(row_evidence.folder(self.run_dir, item.key(KIND.variant_columns)), sent,
                                        [(one.key, one.size, one.sha256, one.body) for one in objects])

    def untrusted(self, item: plans.Planned, target: rig.Target, store: check.Store, key: str,
                  prefix: str) -> dict[str, Any]:
        """The engine with a trust store that lacks the endpoint's issuer. It must refuse, and say why."""
        trust = "authority" if self.plant == "checks-off" else "stranger"
        said = rig.Log()
        self.rig.start(self.environment(target, key, trust))
        reader = self.rig.follow(said)
        refused = r"certificate|UnknownIssuer"
        rig.wait_for(lambda: said.mentions(refused) or bool(said.committed), 120, 0.5)
        self.rig.stop()
        reader.join(30)
        self.keep_log("untrusted-" + target.region, said, [])
        objects = store.read_all(prefix)
        stored = len(objects)
        out: dict[str, Any] = {"objects_committed": stored, "evidence_sha256": self.keep(item, {}, objects)}
        if stored or said.committed:
            return {**out, "tls_verify": "off", "status": "failed",
                    "note": f"certificate checks are off: the engine stored {stored} objects at an endpoint whose "
                            "issuer it had no reason to trust"}
        if not said.mentions(refused):
            return {**out, "tls_verify": "not shown", "status": "refused",
                    "note": NO_RESULT + "the engine stored nothing, but did not say that it was for the certificate: "
                            + self.last_words(said)}
        return {**out, "tls_verify": "on"}

    def transfer(self, item: plans.Planned, target: rig.Target, store: check.Store, settings: dict[str, str],
                 prefix: str, link: region.Link | None, out: dict[str, Any]) -> None:
        """Upload, check, and fill `out`, its status included."""
        files, _size = workload(item)
        void: list[str] = []  # why the run did not reach its condition
        said, held, wire = rig.Log(), "", {}
        spare, due = self.spare(target.region), expected(item)
        if spare < due / 10:
            raise runner.CellRefused(f"{NO_RESULT}earlier runs used up the bytes this plan may spend on repeats in "
                                     "this region (cost.py)")
        self.rig.offload(link is None)
        try:
            if link:
                queue = region.queue_bytes(link, float(out["rtt_connect_ms"]))
                self.rig.shape("apply", *region.shape_arguments(link, queue))
                held = self.rig.shape("show")
                before = self.rig.calibrate()
                out.update(queue_bytes=queue, calib_before_mbps=f"{before:.3f}")
                dropped = int(self.rig.shape("drops"))
            resent = self.rig.retransmitted()
            limits = Limits(self.rig, said, due + spare)
            with self.rig.captured(target.port, wire):
                try:
                    started, finished = self.upload(item, store, settings, prefix, said, limits, out, void)
                finally:
                    out.update(zip(region.TRAFFIC, limits.used()))
            out["retransmitted_segments"] = self.rig.retransmitted() - resent
            if link:
                if self.rig.shape("show") == held:
                    out["shaper_drops"] = int(self.rig.shape("drops")) - dropped
                else:
                    void.append("the shaper changed during the run")
                after = self.rig.calibrate()
                out["calib_after_mbps"] = f"{after:.3f}"
                try:
                    out["link_reference_mbps"] = region.check_calibrations(item.variant["link"], before, after)
                except region.CalibrationRefused as exc:
                    void.append(str(exc))
        finally:
            if link:
                self.rig.shape("clear")
        ledger = self.rig.ledger(target.bucket)
        self.times(said, started, out)
        reading = capture.columns(wire["data"], target.port, wire["dropped"], len(ledger.committed))
        out.update(reading.columns)
        void += [reading.fault] if reading.fault else []
        verdict = self.audit(item, store, settings, prefix, ledger, said, out)
        if item.cell == "tamper" and not region.transfer_problems(out) and not region.undecided(out):
            self.tamper(store, settings, prefix, out)
        self.keep_log(slug(item), said, verdict.problems)
        self.judge(out, wrongs(out, said), void + region.undecided(out), finished, files, item, limits.reason)

    @staticmethod
    def judge(out: dict[str, Any], problems: list[str], void: list[str], finished: bool, files: int,
              item: plans.Planned, stopped: str = "") -> None:
        """The row's status. Wrong data is a failure whatever else happened. A run that did not reach its condition
        is no result, and one that did not finish on a link that held is a failure: `stopped` says which of its
        limits it reached, when that was not the time."""
        wrong = [p for p in problems if finished or not p.endswith(("files are in the bucket", "was committed"))]
        if not finished:
            wrong = [p for p in wrong if "manifests are missing" not in p]
        if wrong:
            out.update(status="failed", note="; ".join(wrong + [f"also: {reason}" for reason in void]))
        elif void:
            out.update(status="refused", note=NO_RESULT + "; ".join(void))
        elif not finished:
            why = stopped or f"the time for the run was up ({timeout_seconds(item) / 60:.0f} minutes)"
            out.update(status="failed", note=f"{out['objects_committed']} of {files} files were archived when {why}")
        else:
            needed = region.needed_columns(item.cell, item.variant["link"])
            missing = [name for name in needed if out.get(name) in (None, "")]
            if missing:
                out.update(status="failed", note=f"could not measure {', '.join(missing)}")

    def upload(self, item: plans.Planned, store: check.Store, settings: dict[str, str], prefix: str, said: rig.Log,
               limits: Limits, out: dict[str, Any], void: list[str]) -> tuple[float, bool]:
        """Run the engine until every file is committed or a limit is reached. (when it started, whether it
        finished)."""
        files, _size = workload(item)
        started = self.rig.start(settings)
        reader = self.rig.follow(said)
        limit = timeout_seconds(item)
        if item.cell == "kill":
            due = files if self.plant == "late-kill" else max(1, files // 4)
            rig.wait_for(lambda: len(said.committed) >= due or not self.rig.running() or limits.reached(), limit, 0.02)
            if not self.rig.running():
                raise runner.ToolFailed(f"the engine ended by itself before the kill: {self.last_words(said)}")
            self.rig.kill()
            killed = time.time()
            reader.join(60)
            cut = self.rig.ledger(store.bucket)
            uploads = store.in_progress(cut.sessions)
            out.update(committed_at_kill=len(cut.committed), uploads_in_flight_at_kill=uploads)
            if len(cut.committed) >= files or not uploads:
                void.append(f"the kill came when {len(cut.committed)} of {files} files were committed and {uploads} "
                            "uploads were in progress, not during an upload")
            # What the second life owes. The ledger decides it: the kill can swallow the log line of a commit.
            before, owed = set(said.committed), files - len(cut.committed)
            restarted = self.rig.restart()
            reader = self.rig.follow(said, since=restarted)
        else:
            before, owed = set(), files
            if self.plant == "shaper-changed":
                rig.wait_for(lambda: bool(said.committed), limit)
                self.rig.shape("apply", "5000", str(region.BURST_BYTES), str(region.MIN_QUEUE_BYTES), "0", "0")

        def done() -> bool:
            return len(set(said.committed) - before) >= owed

        rig.wait_for(lambda: done() or not self.rig.running() or limits.reached(), limit)
        if self.rig.running():
            self.rig.stop()
        elif not done():
            raise runner.ToolFailed(f"the engine ended by itself with {len(said.committed)} of {files} files "
                                    f"committed: {self.last_words(said)}")
        reader.join(60)
        if item.cell == "kill" and set(said.committed) - before:
            out["seconds_to_recover"] = f"{max(said.committed.values()) - killed:.2f}"
        if item.cell == "kill":
            # Recovery goes on with a cut upload where its saved session allows it. What it did not finish would stay
            # until the engine gives it up after a day.
            left = store.unfinished(prefix, cut.sessions)
            out["uploads_left_after_recovery"] = len(left)
            try:
                store.abort(left)
            except harness_faults() as exc:
                log(f"WARNING: {len(left)} unfinished uploads were not aborted: {type(exc).__name__}")
        return started, done()

    def times(self, said: rig.Log, started: float, out: dict[str, Any]) -> None:
        out["failed_batches"] = said.failed
        if not said.committed:
            return
        seconds = max(max(said.committed.values()) - started, 1e-3)
        out["seconds_to_complete"] = f"{seconds:.2f}"
        rows = list(said.batches.values())
        for column, field in (("batch_ms_p50", "total_ms"), ("upload_ms_p50", "object_upload_ms"),
                              ("verify_ms_p50", "verify_ms")):
            middle = region.median(float(row[field]) for row in rows)
            if middle is not None:
                out[column] = f"{middle:.0f}"
        total = sum(float(row["total_ms"]) for row in rows)
        if total:
            out["verify_share"] = f"{sum(float(row['verify_ms']) for row in rows) / total:.4f}"

    def audit(self, item: plans.Planned, store: check.Store, settings: dict[str, str], prefix: str,
              ledger: rig.Ledger, said: rig.Log, out: dict[str, Any]) -> check.Verdict:
        """Everything that is checked after the upload, on the unshaped link and outside the timed window."""
        if self.plant == "altered-object":
            key = next(k for k in store.keys(prefix) if not k.endswith(check.MANIFEST))
            store.put(key, altered(store.get(key)))
        objects = store.read_all(prefix)
        verdict = check.judge(self.sent, store.bucket, objects)
        out.update(verdict.columns(), evidence_sha256=self.keep(item, self.sent, objects))
        out["strong_verified"] = len(ledger.strong & set(self.sent))
        out["audit_coverage"] = self.redacted(read_audit(*self.rig.command(
            settings, "audit-coverage", "--config", "/cfg/config.yaml", "--check-storage")))
        out["scrub"] = self.scrub(settings).text if item.params.get("scrub", True) else "not run"
        if "seconds_to_complete" in out and item.cell != "kill":
            out.update(rates(verdict.payload_bytes, float(out["seconds_to_complete"]), out.get("link_reference_mbps")))
        with open(self.kept("batches", slug(item) + ".csv"), "w", newline="", encoding="utf-8") as handle:
            fields = ("uncompressed_bytes", "total_ms", "object_upload_ms", "manifest_upload_ms", "verify_ms",
                      "commit_ms", "state_write_ms")
            writer = csv.writer(handle)
            writer.writerow(("committed_at", *fields))
            for batch, row in said.batches.items():
                writer.writerow((f"{said.committed.get(batch, 0):.3f}", *(row.get(field, "") for field in fields)))
        return verdict

    def scrub(self, settings: dict[str, str]) -> Scrubbed:
        said = read_scrub(*self.rig.command(settings, "scrub", "--config", "/cfg/config.yaml", "--concurrency", "32"))
        return said._replace(text=self.redacted(said.text))

    def tamper(self, store: check.Store, settings: dict[str, str], prefix: str, out: dict[str, Any]) -> None:
        """Alter what was stored, one thing at a time, and put it back. Scrub must find each, by the result class that
        names it and at the place that was altered, and the harness must see it too. Clean again afterwards, or the
        finding was something else."""
        if self.plant == "scrub-blind":
            settings = {**settings, "SSL_CERT_FILE": "/tls/stranger.pem"}
        wrong = self.scrub({**settings, "VTOP_MANIFEST_MAC": rig.new_key()})
        out["wrong_key"] = found_or_not(wrong, {"unauthenticated": len(self.sent)}, None, True)
        keys = store.keys(prefix)
        for column, manifest in (("altered_object", False), ("altered_manifest", True)):
            key = next(k for k in keys if k.endswith(check.MANIFEST) is manifest)
            original = store.get(key)
            if self.plant != "tamper-unseen":
                store.put(key, altered_manifest(original) if manifest else altered(original))
            scrubbed = self.scrub(settings)
            verdict = check.judge(self.sent, store.bucket, store.read_all(prefix))
            store.put(key, original)
            out[column] = found_or_not(scrubbed, {"unauthenticated" if manifest else "mismatched": 1},
                                       f"s3://{store.bucket}/{key}",
                                       bool(verdict.manifests_bad if manifest else verdict.objects_mismatched))
        out["scrub"] = self.scrub(settings).text

    # ------------------------------------------------------------ what is kept

    def kept(self, folder: str, name: str) -> str:
        os.makedirs(os.path.join(self.run_dir, folder), exist_ok=True)
        return os.path.join(self.run_dir, folder, name)

    def redacted(self, text: str) -> str:
        """Without bucket names and account numbers: a run directory is published."""
        for target in self.targets.values():
            text = text.replace(target.bucket, f"BUCKET-{target.region}")
        return re.sub(r"(?<![0-9a-fA-F])\d{12}(?![0-9a-fA-F])", "ACCOUNT", text)

    def last_words(self, said: rig.Log) -> str:
        return self.redacted(said.notes[-1][:300]) if said.notes else "it said nothing"

    def keep_log(self, name: str, said: rig.Log, problems: list[str]) -> None:
        with open(self.kept("logs", name + ".txt"), "w", encoding="utf-8") as handle:
            for title, lines in (("what the checks found", problems[:200]), ("the engine's warnings and errors",
                                                                             said.notes)):
                handle.write(f"# {title}: {len(lines)}\n" + "".join(self.redacted(line) + "\n" for line in lines))


def found_or_not(scrubbed: Scrubbed, classes: dict[str, int], uri: str | None, harness: bool) -> str:
    """The tamper cell's column. Only the expected classes, for the altered `uri`, are a find. An exit code that is not
    0 for another reason is neither a find nor a miss."""
    missed = [name for name, seen in (("scrub", scrubbed.text != "clean"), ("the harness", harness)) if not seen]
    if missed:
        return f"missed by {' and '.join(missed)}"
    if scrubbed.found == classes and (uri is None or uri in scrubbed.uris):
        return FOUND + scrubbed.text
    if scrubbed.text.startswith(COULD_NOT_LOOK):
        return scrubbed.text
    wanted = ", ".join(f"{name}={count}" for name, count in classes.items())
    return f"{COULD_NOT_LOOK}scrub says {scrubbed.text}, not {wanted} at what was altered"


def wrongs(out: dict[str, Any], said: rig.Log) -> list[str]:
    """Everything that is the engine's or the archive's fault."""
    problems = region.transfer_problems(out)
    if said.unverified_commits:
        problems.append(f"{said.unverified_commits} sources were committed before their batch was verified")
    return problems + [f"{name} was {out[name]}" for name in region.TAMPER
                       if str(out.get(name, "")).startswith("missed by")]


def rates(payload_bytes: int, seconds: float, link_mbps: Any) -> dict[str, str]:
    """`archived_mbps` and `archived_share_of_link`, as `MEASURED` defines them."""
    archived = payload_bytes * 8 / 1e6 / seconds
    share = {"archived_share_of_link": f"{archived / float(link_mbps):.4f}"} if link_mbps else {}
    return {"archived_mbps": f"{archived:.3f}", **share}


def expected(item: plans.Planned) -> int:
    """The bytes a run's engine moves across its interface when it repeats nothing."""
    return cost.engine_bytes(*workload(item), item.cell == "kill")


def altered(body: bytes) -> bytes:
    """The same length, one bit different."""
    middle = len(body) // 2
    return body[:middle] + bytes([body[middle] ^ 1]) + body[middle + 1:]


def altered_manifest(body: bytes) -> bytes:
    """A manifest that is still well formed, and states another digest for its object."""
    said = json.loads(body)
    digest = said["object"]["checksum"]
    return body.replace(digest.encode(), (("1" if digest[0] != "1" else "2") + digest[1:]).encode())


def timeout_seconds(item: plans.Planned) -> float:
    return 60 * float(item.params.get("timeout_minutes", 30))


def bucket_of(target: rig.Target) -> check.Store:
    return check.Store(target.region, target.bucket, None, None, None)


def lab_credentials() -> dict[str, str]:
    return {"aws_access_key_id": lab.LAB_ACCESS_KEY, "aws_secret_access_key": lab.LAB_SECRET_KEY}


# --------------------------------------------------------------------- main


def scope(plan: dict[str, Any]) -> dict[str, str]:
    """What this plan's results do not cover."""
    return {**SCOPE, **(JANUARY_SCOPE if plan["name"].startswith("jan-") else {})}


def regions_of(plan: dict[str, Any]) -> list[str]:
    return sorted({variant["region"] for cell in plan["cells"] for variant in cell["variants"]})


def check_variants(plan: dict[str, Any]) -> None:
    """What the shared plan check cannot know."""
    problems = []
    if plan["name"] and plan.get("plant") and plan["plant"] not in PLANTED:
        problems.append(f"no such plant: {plan['plant']}")
    for item in plans.schedule(plan, KIND):
        variant = item.variant
        if variant["source"] != region.SOURCE:
            problems.append(f"{slug(item)}: the only source here is {region.SOURCE}")
        if variant["link"] not in region.LINKS or variant["workload"] not in WORKLOADS:
            problems.append(f"{slug(item)}: an unknown link or workload")
        elif item.cell == "kill" and variant["workload"] != "large":
            problems.append(f"{slug(item)}: only an upload in parts can be shown to have been cut")
        elif item.cell == "untrusted" and variant["link"] != "full":
            problems.append(f"{slug(item)}: certificate checks are shown on the full link")
    shown = [name for cell in plan["cells"] if cell["cell"] == "untrusted" for name in
             (variant["region"] for variant in cell["variants"])]
    if plan["cells"][0]["cell"] != "untrusted" or set(shown) != set(regions_of(plan)):
        problems.append("the first cell must be `untrusted`, for every region of the plan")
    if len(set(regions_of(plan)) & {"lab"}) and len(regions_of(plan)) > 1:
        problems.append("the lab and real regions in one plan")
    if problems:
        raise plans.PlanRefused("; ".join(problems))


def bucket_names(names: list[str], prefix: str | None, given: str) -> dict[str, str]:
    """{region: bucket}: PREFIX-REGION, or what the launch kit made and names in VTOP_REGION_BUCKETS (`given`)."""
    if names == ["lab"]:
        return {"lab": "region-lab"}
    if prefix:
        out = {name: f"{prefix}-{name}" for name in names}
    else:
        made = dict(part.partition("=")[::2] for part in given.split(",") if part)
        missing = [name for name in names if not made.get(name)]
        if missing:
            raise plans.PlanRefused(f"no bucket for {', '.join(missing)}: give --bucket-prefix, or name one for each "
                                    "region in VTOP_REGION_BUCKETS (region=name,region=name), as the launch kit does")
        out = {name: made[name] for name in names}
    for bucket in out.values():
        if not re.match(r"^[a-z0-9][a-z0-9-]{1,61}[a-z0-9]$", bucket):
            raise plans.PlanRefused(f"{bucket!r} is not a bucket name (3 to 63 lower-case letters, digits, dashes)")
    return out


def engine(release: str | None) -> tuple[str, str]:
    """(image, commit): a published release's own image, or one built from this checkout."""
    if not release:
        return lab.ensure_vtop_image(), environment.engine_commit()
    match = RELEASE.match(release)
    if not match:
        raise plans.PlanRefused(f"--release {release!r} is not a release tag (vX.Y.Z or vX.Y.Z-rc.N)")
    commit = lab.sh(["git", "-C", REPO, "rev-parse", "--verify", "--quiet", f"refs/tags/{release}^{{commit}}"],
                    check=False).stdout.strip()
    if not commit:
        raise plans.PlanRefused(f"this checkout has no tag {release}; run: git fetch origin tag {release}")
    image = f"{IMAGE}:{match[1]}"
    lab.sh(["docker", "pull", "-q", image], timeout=1800)
    said = lab.sh(["docker", "run", "--rm", "--entrypoint", "vtopctl", image, "--version"]).stdout.strip()
    if said.split()[-1:] != [match[1]]:
        raise plans.PlanRefused(f"{image} says it is {said!r}, not {match[1]}")
    return image, commit


def outcome_code(rows: list[dict[str, str]], remaining: int) -> int:
    """0 only for a complete run with every row ok."""
    statuses = {row["status"] for row in rows}
    if "failed" in statuses:
        return 4
    if "refused" in statuses:
        return 5
    return 3 if remaining or not rows else 0


def check_run(run_dir: str) -> int:
    try:
        env = schema.read_environment(run_dir)
        rows = schema.read_rows(os.path.join(run_dir, "region.csv"), KIND)
        problems = schema.check_rows(rows, KIND, env)
        problems += row_evidence.problems(run_dir, rows, KIND.key, env)
        extra, missing = schema.check_completeness(rows, KIND, env["plan"])
    except schema.RunRefused as exc:
        print(f"check refused: {exc}", file=sys.stderr)
        return 2
    for text in problems + extra:
        print(f"problem: {text}")
    for text in missing:
        print(f"missing: {text}")
    for row in rows:
        print(" ".join((row["cell"], *(row[c] for c in KIND.variant_columns), row["status"], row["note"])).rstrip())
    for name, text in scope(env["plan"]).items():
        print(f"{name}: {text}")
    return 2 if problems or extra else outcome_code(rows, len(missing))


def assert_planted(run_dir: str) -> int:
    """0 when this run's planted fault was caught as it must be in every row it reaches, and nothing else was not ok."""
    env = schema.read_environment(run_dir)
    plant = env["plan"].get("plant")
    if plant not in PLANTED:
        print(f"check refused: {run_dir} is not a planted run", file=sys.stderr)
        return 2
    rows = schema.read_rows(os.path.join(run_dir, "region.csv"), KIND)
    wrong = [f"no {cell} row" for cell in PLANTED[plant] if cell not in {row["cell"] for row in rows}]
    for row in rows:
        status, words = PLANTED[plant].get(row["cell"], ("ok", ""))
        good = row["status"] == status and words in row["note"]
        verdict = "as it must be" if good else f"NOT {status}"
        print(f"{plant}: {row['cell']} is {row['status']}, {verdict}: {row['note']}")
        wrong += [] if good else [row["cell"]]
    print(f"{plant}: {'caught' if not wrong else 'NOT CAUGHT: ' + ', '.join(wrong)}")
    return 1 if wrong else 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--plan", default="lab")
    parser.add_argument("--tools", default="vtop", help="vtop, the only system here")
    parser.add_argument("--host-class", default=None, choices=plans.HOST_CLASSES)
    parser.add_argument("--run-id", default=None)
    parser.add_argument("--resume", default=None, metavar="RUN_ID")
    parser.add_argument("--budget-minutes", type=float, default=None)
    parser.add_argument("--max-hours", type=float, default=24.0)
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--release", default=None, metavar="TAG", help="run this release's published image; by "
                        "default VTOP_ENGINE_REF when that is a release tag, else an image built from the checkout")
    parser.add_argument("--bucket-prefix", default=None, help="buckets are PREFIX-REGION, made when they are absent; "
                        "by default the buckets VTOP_REGION_BUCKETS names, which must exist")
    parser.add_argument("--remove-buckets", action="store_true", help="delete the plan's buckets and what is in them")
    parser.add_argument("--lab-prefix", default="vtop-region", help="container and network prefix")
    parser.add_argument("--no-disk-probe", action="store_true")
    parser.add_argument("--check", default=None, metavar="RUN_DIR")
    parser.add_argument("--assert-planted", default=None, metavar="RUN_DIR")
    args = parser.parse_args(argv)
    if args.check:
        return check_run(args.check)
    if args.assert_planted:
        return assert_planted(args.assert_planted)
    try:
        if args.resume and not args.dry_run:
            recorded = schema.read_environment(os.path.join(RESULTS, lab.check_run_id(args.resume)))
            if (recorded.get("comparable") or {}).get("host_disk") == "not probed":
                args.no_disk_probe = True  # the run recorded no disk probe; its resume must not add one
            if recorded["plan"]["name"] != args.plan:
                raise plans.PlanRefused(f"{args.resume} is a run of plan {recorded['plan']['name']}, not {args.plan}")
        if args.tools != "vtop":
            raise plans.PlanRefused(f"--tools {args.tools!r}: this cell runs vtop alone")
        plan = plans.select(plans.load_plans(PLANS), args.plan)
        environment.check_host_class(plan, args.host_class)
        plan["host_class"] = args.host_class or plan["host_class"]
        plans.check_plan(plan, KIND)
        check_variants(plan)
        hours = plans.check_budget(plan, KIND, args.max_hours)
        print(plans.describe(plan, KIND))
        if args.dry_run:
            return 0
        buckets = bucket_names(regions_of(plan), args.bucket_prefix, os.environ.get("VTOP_REGION_BUCKETS", ""))
        targets = {name: rig.target(name, bucket) for name, bucket in buckets.items()}
        if args.remove_buckets:
            if not args.bucket_prefix:
                raise plans.PlanRefused("--remove-buckets removes only what --bucket-prefix names")
            return remove_buckets([bucket_of(target) for target in targets.values()])
        registry.check(registry.load())
        drift = environment.config_drift(TRACKED)
        if drift:
            raise plans.PlanRefused(f"differs from HEAD ({', '.join(drift)}); a run records the commit it ran")
        tagged = os.environ.get("VTOP_ENGINE_REF", "")
        release = args.release or (tagged if RELEASE.match(tagged) else None)
        if not release and environment.engine_ref_refusal():
            raise plans.PlanRefused(str(environment.engine_ref_refusal()).removeprefix("refused: "))
        image, commit = engine(release)
        for target in targets.values():
            if not target.lab:
                prepare_bucket(bucket_of(target), bool(args.bucket_prefix))
    except (plans.PlanRefused, registry.RegistryError, schema.RunRefused) as exc:
        print(f"refused: {exc}", file=sys.stderr)
        return 2
    in_lab = "lab" in targets
    if in_lab:
        lab.ensure_minio_image()
    lab.ensure_image(rig.TOOLS_IMAGE)
    comparable = environment.host_facts(probe_disk=not args.no_disk_probe)
    comparable.update({
        "host_class": plan["host_class"], "vtop_commit": commit,
        "vtop_release": release or environment.engine_release(),
        "vtop_image": image, "vtop_image_id": lab.image_id(image), "tools_image": rig.TOOLS_IMAGE,
        "tool_limits": f"{rig.ENGINE_CPUS} CPUs, {rig.ENGINE_MEMORY}, no swap",
        "links": {name: link and link._asdict() for name, link in region.LINKS.items()},
        "store": f"MinIO in the lab behind TLS, {LAB_DELAY_MS} ms added" if in_lab else "Amazon S3",
        "trust": "a private authority made for the run" if in_lab else "the certificate store of the engine's image",
    })
    configs = environment.record_configs({"vtop": {"strong": CONFIG}})
    run_id = lab.check_run_id(args.resume or args.run_id or lab.new_run_id("region"))
    run_dir = os.path.join(RESULTS, run_id)
    if args.resume:
        try:
            env = schema.read_environment(run_dir)
            runner.check_resume(env, comparable)
        except schema.RunRefused as exc:
            print(f"refused: {exc}", file=sys.stderr)
            return 2
    else:
        if os.path.exists(run_dir):
            print(f"refused: {run_dir} exists; a run never overwrites another", file=sys.stderr)
            return 2
        os.makedirs(run_dir)
        env = environment.new_environment("region", run_id, plan, comparable, configs,
                                          telemetry={"vtop": "none to turn off"}, private=bool(plan.get("plant")),
                                          extra={"projected_hours": round(hours, 2), "seed": SEED,
                                                 "store": comparable["store"], "sources": ["whole-file"],
                                                 "scope": scope(plan),
                                                 "measured": MEASURED, **row_evidence.RECORDED})
    environment.save(run_dir, env)
    # A caller's time limit ends in SIGTERM; the containers and a gigabyte of files are cleared away then too.
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(143))
    work = tempfile.mkdtemp(prefix="vtop-region-")
    the_rig = rig.Rig(args.lab_prefix, image, work, in_lab, LAB_DELAY_MS)
    harness = Harness(the_rig, targets, run_dir, env)
    row = {"system_version": release or commit[:12], "image_digest": comparable["vtop_image_id"],
           "config_sha256": configs["vtop"]["strong"]["sha256"]}
    try:
        the_rig.down()
        the_rig.up()
        with rig.Credentials(the_rig.path("aws"), lab_credentials() if in_lab else None) as harness.credentials:
            if in_lab:
                harness.store("lab").create()
            outcome = runner.run_plan(run_dir, KIND, env, lambda _item: row, harness.execute,
                                      budget_minutes=args.budget_minutes, log=lambda text: log(harness.redacted(text)))
    except (CannotClear, *harness_faults()) as exc:
        log(harness.redacted(f"STOPPED, and --resume {run_id} goes on from here: {type(exc).__name__}: {exc}"))
        return 1
    finally:
        the_rig.down()
        shutil.rmtree(work, ignore_errors=True)
    if outcome.remaining == 0:
        env.update(run_state="complete", finished_at=environment.utc_now())
        environment.save(run_dir, env)
    rows = schema.read_rows(os.path.join(run_dir, "region.csv"), KIND)
    log(f"{outcome.done} runs done, {outcome.skipped} already there, {outcome.remaining} remaining; "
        f"results in {os.path.relpath(run_dir, REPO)}")
    return outcome_code(rows, outcome.remaining)


def prepare_bucket(store: check.Store, by_prefix: bool) -> None:
    """A bucket the launch kit made is used as it is. One that `--bucket-prefix` names is made here when it is absent,
    and otherwise it must have the tag of one that was: the name may be that of a bucket with data in it, and a run
    would give it a three-day expiry."""
    if not store.there():
        if not by_prefix:
            raise plans.PlanRefused(f"the bucket for {store.region} is not there")
        store.create()
        store.tag()
    elif not by_prefix:
        return
    elif not store.made_here():
        raise plans.PlanRefused(f"the bucket {store.bucket} exists and has no tag that says a run made it, so it is "
                                "not used, changed or removed. If a run was cut off just after it made this bucket, "
                                "it is empty: delete it by hand")
    store.protect()  # also on a bucket that is there: a run may have been cut off between the two


def remove_buckets(stores: list[check.Store]) -> int:
    """Every bucket is tried; the exit status says whether all are gone."""
    left = 0
    for store in stores:
        try:
            if store.there():
                if not store.made_here():
                    raise RuntimeError("it has no tag that says a run made it")
                store.remove()
            print(f"{store.region}: removed")
        except Exception as exc:  # noqa: BLE001 - the next one still has to be tried
            left += 1
            print(f"{store.region}: NOT removed: {exc}", file=sys.stderr)
    return 1 if left else 0


if __name__ == "__main__":
    sys.exit(main())
