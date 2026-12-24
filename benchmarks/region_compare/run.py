#!/usr/bin/env python3
"""VTOP to object storage in other regions: real TLS, full and limited links, a kill during upload (#747).

    python3 benchmarks/region_compare/run.py --plan jan-regions --dry-run      # the rows and projected hours
    python3 benchmarks/region_compare/run.py --plan lab --release v0.12.11     # a hosted runner, no AWS
    python3 benchmarks/region_compare/run.py --plan smoke --bucket-prefix NAME # real regions, minutes
    python3 benchmarks/region_compare/run.py --check benchmarks/region_compare/results/<run-id>
    python3 benchmarks/region_compare/run.py --plan jan-regions --bucket-prefix NAME --remove-buckets

A run uploads seeded files with one engine to one region's bucket, over one link, and then the harness reads every
object back with its own client and compares SHA-256 (`check.py`). rig.py builds the containers, shape.sh the limited
links, capture.py reads the TLS handshakes, kind.py says what a row must hold. README.md says what is measured.

Ends 0 only when every planned row is there and `ok`; 3 when rows remain, 4 when a row failed, 5 when a row is
`refused` (a run that did not reach its condition says NO RESULT), 2 when nothing was started.
"""
from __future__ import annotations

import argparse
import csv
import json
import os
import re
import shutil
import signal
import sys
import tempfile
import time
from typing import Any

HERE = os.path.dirname(os.path.realpath(__file__))
BENCH = os.path.dirname(HERE)
REPO = os.path.dirname(BENCH)
if BENCH not in sys.path:
    sys.path.insert(0, BENCH)

from compare_common import environment, lab, registry, runner, schema  # noqa: E402
from compare_common import plan as plans  # noqa: E402
from link_compare import gen  # noqa: E402
from region_compare import capture, check, rig  # noqa: E402
from region_compare import kind as region  # noqa: E402
from region_compare.kind import KIND, NO_RESULT  # noqa: E402

PLANS = os.path.join(HERE, "plans.json")
RESULTS = os.path.join(HERE, "results")
CONFIG = "benchmarks/region_compare/tools/vtop.yaml.in"
TRACKED = [f"benchmarks/region_compare/{name}" for name in (
    "tools/vtop.yaml.in", "shape.sh", "run.py", "rig.py", "check.py", "capture.py", "kind.py")]
RELEASE = re.compile(r"^v(\d+\.\d+\.\d+(-rc\.\d+)?)$")
IMAGE = "ghcr.io/allamiro/vtop-engine"
SEED = 747
WORKLOADS = {"large": (48, 20 * 1024 * 1024), "small": (10_000, 4096)}
LAB_DELAY_MS = 80
# What each planted plan must come to: per cell, the status and words of the note. `--assert-planted` holds a run
# to it, and every other row to `ok`.
PLANTED = {
    "altered-object": {"smoke": ("failed", "do not hold what was sent")},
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


class Harness:
    def __init__(self, the_rig: rig.Rig, targets: dict[str, rig.Target], run_dir: str, env: dict[str, Any]):
        self.rig, self.targets, self.run_dir, self.env = the_rig, targets, run_dir, env
        self.plant = env["plan"].get("plant")
        self.sent: dict[str, tuple[int, str]] = {}
        self.dataset: tuple[int, int] | None = None
        self.stores: dict[str, check.Store] = {}
        self.credentials: rig.Credentials | None = None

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
        out: dict[str, Any] = {"rtt_connect_ms": f"{self.rig.round_trip_ms(target):.2f}"}
        try:
            if item.cell == "untrusted":
                out.update(self.untrusted(target, store, key, prefix))
            else:
                out["tls_verify"] = "on"
                self.transfer(item, target, store, settings, prefix, link, out)
        finally:
            self.clear(store, prefix)
        if self.credentials and self.credentials.failure:
            log(f"the engine's credentials could not be renewed: {self.credentials.failure}")
        return out

    @staticmethod
    def clear(store: check.Store, prefix: str) -> None:
        """Delete a judged run's objects. When that fails they cost a little until the bucket goes, and no other run
        reads them, so it is said and the round goes on."""
        try:
            store.empty(prefix)
        except Exception as exc:  # noqa: BLE001 - see above
            log(f"WARNING: the objects of {prefix} were left in the bucket: {type(exc).__name__}")

    def untrusted(self, target: rig.Target, store: check.Store, key: str, prefix: str) -> dict[str, Any]:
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
        stored = len(store.keys(prefix))
        out: dict[str, Any] = {"objects_committed": stored}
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
            with self.rig.captured(target.port, wire):
                started, finished = self.upload(item, store, settings, said, files, out, void)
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
        out.update(capture.columns(wire["data"], target.port, wire["dropped"], len(ledger.committed)))
        verdict = self.audit(item, store, settings, prefix, ledger, said, out)
        problems = region.transfer_problems(out)
        if said.unverified_commits:
            problems.append(f"{said.unverified_commits} sources were committed before their batch was verified")
        if item.cell == "tamper" and not problems:
            self.tamper(store, settings, prefix, out)
            problems += [f"{name} was {out[name]}" for name in region.TAMPER if out[name] != "found"]
        self.keep_log(slug(item), said, verdict.problems)
        self.judge(out, problems, void, finished, files, item)

    @staticmethod
    def judge(out: dict[str, Any], problems: list[str], void: list[str], finished: bool, files: int,
              item: plans.Planned) -> None:
        """The row's status. Wrong data is a failure whatever else happened. A run that did not reach its condition
        is no result, and one that did not finish on a link that held is a failure."""
        wrong = [p for p in problems if finished or not p.endswith(("files are in the bucket", "was committed"))]
        if not finished:
            wrong = [p for p in wrong if "manifests are missing" not in p]
        if wrong:
            out.update(status="failed", note="; ".join(wrong + [f"also: {reason}" for reason in void]))
        elif void:
            out.update(status="refused", note=NO_RESULT + "; ".join(void))
        elif not finished:
            out.update(status="failed", note=f"{out['objects_committed']} of {files} files were archived when the "
                                             f"time for the run was up ({timeout_seconds(item) / 60:.0f} minutes)")
        else:
            needed = region.REQUIRED[item.cell]
            missing = [name for name in needed if out.get(name) in (None, "")]
            if missing:
                out.update(status="failed", note=f"could not measure {', '.join(missing)}")

    def upload(self, item: plans.Planned, store: check.Store, settings: dict[str, str], said: rig.Log, files: int,
               out: dict[str, Any], void: list[str]) -> tuple[float, bool]:
        """Run the engine until every file is committed. (when it started, whether it finished)."""
        started = self.rig.start(settings)
        reader = self.rig.follow(said)
        limit = timeout_seconds(item)
        if item.cell == "kill":
            due = files if self.plant == "late-kill" else max(1, files // 4)
            rig.wait_for(lambda: len(said.committed) >= due or not self.rig.running(), limit, 0.02)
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

        rig.wait_for(lambda: done() or not self.rig.running(), limit)
        if self.rig.running():
            self.rig.stop()
        elif not done():
            raise runner.ToolFailed(f"the engine ended by itself with {len(said.committed)} of {files} files "
                                    f"committed: {self.last_words(said)}")
        reader.join(60)
        if item.cell == "kill" and set(said.committed) - before:
            out["seconds_to_recover"] = f"{max(said.committed.values()) - killed:.2f}"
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
        verdict = check.judge(self.sent, store.bucket, store.read_all(prefix))
        out.update(verdict.columns())
        out["strong_verified"] = len(ledger.strong & set(self.sent))
        out["audit_coverage"] = self.command(settings, "audit-coverage", "--config", "/cfg/config.yaml",
                                             "--check-storage")
        out["scrub"] = self.scrub(settings) if item.params.get("scrub", True) else "not run"
        if "seconds_to_complete" in out:
            goodput = verdict.payload_bytes * 8 / 1e6 / float(out["seconds_to_complete"])
            out["goodput_mbps"] = f"{goodput:.3f}"
            if out.get("link_reference_mbps"):
                out["goodput_fraction"] = f"{goodput / float(out['link_reference_mbps']):.4f}"
        with open(self.kept("batches", slug(item) + ".csv"), "w", newline="", encoding="utf-8") as handle:
            fields = ("uncompressed_bytes", "total_ms", "object_upload_ms", "manifest_upload_ms", "verify_ms",
                      "commit_ms", "state_write_ms")
            writer = csv.writer(handle)
            writer.writerow(("committed_at", *fields))
            for batch, row in said.batches.items():
                writer.writerow((f"{said.committed.get(batch, 0):.3f}", *(row.get(field, "") for field in fields)))
        return verdict

    def command(self, settings: dict[str, str], *arguments: str) -> str:
        code, printed = self.rig.command(settings, *arguments)
        if code == 0:
            return "clean"
        last = printed.strip().splitlines()[-1] if printed.strip() else "nothing"
        return self.redacted(f"exit {code}: {last[:300]}")

    def scrub(self, settings: dict[str, str]) -> str:
        return self.command(settings, "scrub", "--config", "/cfg/config.yaml", "--concurrency", "32")

    def tamper(self, store: check.Store, settings: dict[str, str], prefix: str, out: dict[str, Any]) -> None:
        """Alter what was stored, one thing at a time, and put it back. Each must be found by scrub, and what the
        harness reads must fail its own check too. Clean again afterwards, or the finding was something else."""
        wrong = self.scrub({**settings, "VTOP_MANIFEST_MAC": rig.new_key()})
        out["wrong_key"] = "found" if wrong != "clean" else "missed by scrub"
        keys = store.keys(prefix)
        for column, manifest in (("altered_object", False), ("altered_manifest", True)):
            key = next(k for k in keys if k.endswith(check.MANIFEST) is manifest)
            original = store.get(key)
            store.put(key, altered_manifest(original) if manifest else altered(original))
            scrubbed = self.scrub(settings)
            verdict = check.judge(self.sent, store.bucket, store.read_all(prefix))
            store.put(key, original)
            caught = verdict.manifests_bad if manifest else verdict.objects_mismatched
            missed = [name for name, found in (("scrub", scrubbed != "clean"), ("the harness", caught)) if not found]
            out[column] = f"missed by {' and '.join(missed)}" if missed else "found"
        out["scrub"] = self.scrub(settings)
        if out["scrub"] != "clean":
            out["wrong_key"] = f"undecided: scrub is not clean with everything put back ({out['scrub']})"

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
            return remove_buckets(targets)
        registry.check(registry.load())
        drift = environment.config_drift(TRACKED)
        if drift:
            raise plans.PlanRefused(f"differs from HEAD ({', '.join(drift)}); a run records the commit it ran")
        tagged = os.environ.get("VTOP_ENGINE_REF", "")
        release = args.release or (tagged if RELEASE.match(tagged) else None)
        if not release and environment.engine_ref_refusal():
            raise plans.PlanRefused(str(environment.engine_ref_refusal()).removeprefix("refused: "))
        image, commit = engine(release)
    except (plans.PlanRefused, registry.RegistryError, schema.RunRefused) as exc:
        print(f"refused: {exc}", file=sys.stderr)
        return 2
    in_lab = "lab" in targets
    if in_lab:
        lab.ensure_minio_image()
    lab.ensure_image(rig.TOOLS_IMAGE)
    comparable = environment.host_facts(probe_disk=not args.no_disk_probe)
    comparable.update({
        "host_class": plan["host_class"], "vtop_commit": commit, "vtop_release": release or "",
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
                                                 "measured": MEASURED})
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
            for name in targets:
                ensure_bucket(harness.store(name), in_lab, may_make=in_lab or bool(args.bucket_prefix))
            outcome = runner.run_plan(run_dir, KIND, env, lambda _item: row, harness.execute,
                                      budget_minutes=args.budget_minutes, log=lambda text: log(harness.redacted(text)))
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


def ensure_bucket(store: check.Store, lab_store: bool, may_make: bool) -> None:
    from botocore.exceptions import ClientError

    try:
        store.client.head_bucket(Bucket=store.bucket)
    except ClientError as exc:
        # Only "it is not there" makes a bucket. A refusal may mean it is somebody else's.
        if exc.response["ResponseMetadata"]["HTTPStatusCode"] != 404 or not may_make:
            raise
        store.create()
    if may_make and not lab_store:
        store.protect()  # also on a bucket that is there: a run may have been cut off between the two


def remove_buckets(targets: dict[str, rig.Target]) -> int:
    """Every bucket is tried; the exit status says whether all are gone."""
    left = 0
    for name, target in targets.items():
        try:
            check.Store(name, target.bucket, None, None, None).remove()
            print(f"{name}: removed")
        except Exception as exc:  # noqa: BLE001 - the next one still has to be tried
            left += 1
            print(f"{name}: NOT removed: {exc}", file=sys.stderr)
    return 1 if left else 0


if __name__ == "__main__":
    sys.exit(main())
