#!/usr/bin/env python3
"""What TLS costs an archive upload: the same files over hybrid TLS, classical TLS and plain HTTP (#747).

    python3 benchmarks/tls_compare/run.py --plan hosted --dry-run              # the rows and projected hours
    python3 benchmarks/tls_compare/run.py --plan smoke --release v0.12.13      # Linux with Docker, minutes
    python3 benchmarks/tls_compare/run.py --check benchmarks/tls_compare/results/<run-id>
    python3 benchmarks/tls_compare/figures.py benchmarks/tls_compare/results/<run-id>

One engine uploads the same seeded files to one store, once per arm, with the arms of a round next to each other.
rig.py builds the containers, proof.py shows what each connection was, audit.py compares every object with its
source, kind.py says what a row must hold. README.md says what is measured and what a hosted runner cannot show.

Ends 0 only when every planned row is there and `ok`; 3 when rows remain, 4 when a row failed, 5 when a row is
`refused`, 2 when nothing was started, 1 when the harness itself could not go on (`--resume` goes on from there).
"""
from __future__ import annotations

import argparse
import os
import shutil
import signal
import sys
import tempfile
from typing import Any

HERE = os.path.dirname(os.path.realpath(__file__))
BENCH = os.path.dirname(HERE)
REPO = os.path.dirname(BENCH)
if BENCH not in sys.path:
    sys.path.insert(0, BENCH)

from compare_common import environment, lab, registry, runner, schema  # noqa: E402
from compare_common import plan as plans  # noqa: E402
from link_compare import gen  # noqa: E402
from region_compare import check  # noqa: E402
from region_compare import kind as region  # noqa: E402
from region_compare import rig as base  # noqa: E402
from region_compare import run as cell  # noqa: E402
from spool_compare import generator  # noqa: E402
from tls_compare import audit, kind, proof, rig  # noqa: E402
from tls_compare.kind import KIND, NO_RESULT  # noqa: E402

PLANS = os.path.join(HERE, "plans.json")
RESULTS = os.path.join(HERE, "results")
CONFIG = "benchmarks/tls_compare/tools/vtop.yaml.in"
TRACKED = [f"benchmarks/{name}" for name in (
    "region_compare/rig.py", "region_compare/capture.py", "region_compare/check.py", "region_compare/run.py",
    "link_compare/gen.py", "spool_compare/generator.py",
    *(f"tls_compare/{name}" for name in ("tools/vtop.yaml.in", "tools/nginx.conf.in", "run.py", "rig.py", "kind.py",
                                         "proof.py", "audit.py")))]
BUCKET = "tls-lab"
SEED = 747
LINE_BYTES = 200
TIMEOUT_SECONDS = 600
# What the engine gets instead of the arm's endpoint, and what each row of the plan must then come to: per arm, the
# status and words of the note. Every other row must be `ok`.
NOT_THE_ARM = NO_RESULT + "the arm did not get its protocol"
PLANTED = {
    "wrong-group": {"tls-x25519": ("refused", NOT_THE_ARM)},
    "tls-in-plain": {"plain": ("refused", NOT_THE_ARM)},
    "altered-object": {arm: ("failed", "do not hold what was sent") for arm in kind.ARMS},
}
SCOPE = {
    "sources": "whole-file, file, syslog-spool. NOT CHECKED: kafka (from the staged batch on its upload is the same "
               "code, and a broker on the same host would disturb the CPU figure)",
    "tls-x25519": "the endpoint takes X25519 only. The engine cannot be told to, so its first connections still offer "
                  "the hybrid group, beside X25519: see client_key_shares and handshakes_retried",
    "endpoint": "nginx with OpenSSL in front of the lab's store, on the engine's host. Not Amazon's TLS",
    "delay": "added to the endpoint's answers. It does not lose, reorder or limit, so it is no long path",
    "hosted": "a shared runner: rates are of that host at that hour. Read differences between arms, not the figures",
}
MEASURED = {
    "seconds_to_complete, archived_mbps": "from the engine's start to its last commit: start-up, hashing, upload, the "
                                          "read-back that verifies each object, and the commits",
    "cpu_seconds": "the engine container's CPU time from its start to the first reading after the last commit. The "
                   "kernel's part holds some of the delivery to the other containers, which is on this host",
    "wire_sent_bytes, wire_received_bytes": "frames of the engine at the gateway, the headers of each and what was "
                                            "sent again included",
    "interface_sent_bytes, interface_received_bytes": "the interface's own counters, which leave out the headers of "
                                                      "segments the kernel merged. Kept to compare with older runs",
    "protocol, key_exchange, cipher": "each connection in use, from its first bytes and the ServerHello, captured at "
                                      "the engine; the endpoint's log of every request must agree",
    "client_key_shares": "the key shares in each connection's first ClientHello",
    "payload_signing": "how the body of each PUT was signed. Arms that differ in it did not do the same work",
}


def log(message: str) -> None:
    lab.log("tls-compare", message)


def slug(item: plans.Planned) -> str:
    return "-".join(str(item.variant[column]) for column in KIND.variant_columns)


def config_text(arm: str, source: str, workload: str, prefix: str) -> str:
    with open(os.path.join(REPO, CONFIG), encoding="utf-8") as handle:
        text = handle.read()
    whole = "    whole_file: true\n" if source == "whole-file" else ""
    block = f"  {'syslog_spool' if source == 'syslog-spool' else 'file'}:\n    enabled: true\n{whole}" \
            f"    paths:\n      - \"/data/files/{workload}/*\""
    for name, value in (("BUCKET", BUCKET), ("PREFIX", prefix), ("ENDPOINT", rig.endpoint_url(arm)),
                        ("VERIFY_TLS", "false" if arm == "plain" else "true"), ("SOURCE", block),
                        ("MAX_RECORDS", "1" if whole else "100000000")):
        text = text.replace(f"@{name}@", value)
    return text


def config_problems(arm: str, text: str, settings: dict[str, str]) -> list[str]:
    """What in the engine's configuration and environment is not the arm's."""
    upload = cell.upload_block(text)
    found = region.tls_problems(upload, settings)
    if arm != "plain":
        return found
    # Plain HTTP is what these two settings ask for, and nothing in the environment may overrule them.
    wanted = [upload.get("verify_tls") is False, str(upload.get("endpoint_url")).startswith("http://")]
    return [p for p in found if not p.startswith("upload.")] + ([] if all(wanted) else ["the endpoint is not http://"])


class Harness(cell.Harness):
    """`execute` is the cross-region cell's: a harness fault is NO RESULT, and three in a row end the stage."""

    def __init__(self, the_rig: rig.Rig, run_dir: str, env: dict[str, Any]):
        super().__init__(the_rig, {"lab": base.Target("lab", BUCKET, rig.endpoint_url("plain"), *rig.ENDPOINT)},
                         run_dir, env)
        self.sources: dict[tuple[str, int], tuple[audit.Source, int]] = {}
        # Past the endpoint and the gateway, and never delayed: what it reads is not what is measured.
        self.bucket = check.Store("us-east-1", BUCKET, f"http://{base.STORE}:{rig.STORE_PORT}", None,
                                  cell.lab_credentials())

    def data(self, item: plans.Planned) -> tuple[audit.Source, int]:
        """The files of a run, made once per plan, and the records the engine will count in them. The engine sees one
        workload's directory only."""
        workload = item.variant["workload"]
        files, size = kind.WORKLOADS[(item.variant["source"], workload)]
        files = int(item.params.get("files", files))
        if (workload, files) not in self.sources:
            made = self.rig.path("files", workload)
            shutil.rmtree(made, ignore_errors=True)
            if workload == "lines":
                records = make_lines(made, files, size)
            else:
                gen.generate(self.rig.path("generated"), files, size / gen.CHUNK, SEED)
                os.rename(self.rig.path("generated", "files"), made)
                records = files
            # A directory holds one shape at a time.
            self.sources = {key: held for key, held in self.sources.items() if key[0] != workload}
            self.sources[(workload, files)] = (audit.Source(made), records)
        return self.sources[(workload, files)]

    def attempt(self, item: plans.Planned, out: dict[str, Any]) -> None:
        arm, workload, source_type = (item.variant[name] for name in ("arm", "workload", "source"))
        prefix = f"{self.env['run_id']}/{slug(item)}"
        source, records = self.data(item)
        settings = self.environment(self.targets["lab"], "")
        del settings["VTOP_MANIFEST_MAC"]  # nothing here signs a manifest
        text = config_text(arm, source_type, workload, prefix)
        problems = config_problems(arm, text, settings)
        if problems:
            raise runner.CellRefused("the configuration is not the arm's: " + "; ".join(problems))
        served = {"wrong-group": {"tls-x25519": "tls-hybrid"}, "tls-in-plain": {"plain": "tls-hybrid"}}.get(
            self.plant, {}).get(arm, arm)
        self.rig.serve(served)
        self.rig.write_config(config_text(served, source_type, workload, prefix))
        self.rig.fresh_state()
        try:
            self.bucket.empty(prefix)
        except Exception as exc:
            raise cell.CannotClear(f"what an earlier attempt left of {slug(item)} could not be removed: {exc}") from exc
        try:
            self.measure(item, settings, prefix, source, records, out)
        finally:
            self.rig.discard()
            self.rig.delay(0)
            self.clear(self.bucket, prefix)

    def measure(self, item: plans.Planned, settings: dict[str, str], prefix: str, source: audit.Source, records: int,
                out: dict[str, Any]) -> None:
        delay, said, wire = int(item.variant["delay_ms"]), base.Log(), {}
        self.rig.delay(delay)
        frames, interface = self.rig.frames(), self.rig.traffic()
        resent, endpoint_cpu = self.rig.retransmitted(), self.rig.endpoint_cpu()
        meter = rig.CpuMeter(self.rig.name("engine"))

        def archived() -> int:
            with said.lock:
                return sum(int(row.get("records", 0)) for batch, row in said.batches.items()
                           if batch in said.committed)

        with self.rig.captured(rig.PORT, wire, proof.FILTER):
            ticks = rig.host_ticks()
            started = self.rig.start(settings)
            reader = self.rig.follow(said)
            with meter:
                base.wait_for(lambda: archived() >= records or not self.rig.running(), TIMEOUT_SECONDS, 0.5)
                finished = archived() >= records
                last = max(said.committed.values()) if finished else 0.0
                if finished:
                    base.wait_for(lambda: meter.reached(last), 10, 0.1)
            busy, steal = rig.host_shares(ticks, rig.host_ticks())
            if self.rig.running():
                self.rig.stop()
            elif not finished:
                raise runner.ToolFailed(f"the engine ended by itself with {archived()} of {records} records "
                                        f"archived: {self.last_words(said)}")
            reader.join(60)
        self.count(frames, interface, out)
        out.update(retransmitted_segments=self.rig.retransmitted() - resent, failed_batches=said.failed,
                   terminator_cpu_seconds=f"{(self.rig.endpoint_cpu() - endpoint_cpu) / 1e9:.3f}",
                   host_busy_share=f"{busy:.4f}", host_steal_share=f"{steal:.4f}")
        shown = proof.read(item.variant["arm"], wire, self.rig.requests(), rig.ENDPOINT)
        out.update(shown.columns)
        self.rig.delay(0)
        if self.plant == "altered-object":
            key = next(k for k in self.bucket.keys(prefix) if not k.endswith(check.MANIFEST))
            self.bucket.put(key, cell.altered(self.bucket.get(key)))
        verdict = audit.judge(source, BUCKET, self.bucket.read_all(prefix))
        out.update(verdict.columns(), verification=self.rig.verification())
        self.keep_log(slug(item), said, verdict.problems + shown.faults)
        void = [f"the arm did not get its protocol: {'; '.join(shown.faults)}"] if shown.faults else []
        if finished:
            self.times(said, started, out)
            out["archived_mbps"] = cell.rates(verdict.payload_bytes, float(out["seconds_to_complete"]),
                                              None)["archived_mbps"]
            try:
                out.update(cpu_columns(meter, last))
            except ValueError as exc:
                void.append(f"{exc} ({(meter.errors or ['no reading failed'])[-1]})")
        judge(out, void, finished, delay)

    def count(self, frames: Any, interface: tuple[int, int], out: dict[str, Any]) -> None:
        for way, before, after in zip(("sent", "received"), frames, self.rig.frames()):
            out[f"wire_{way}_bytes"], out[f"wire_{way}_packets"] = after[0] - before[0], after[1] - before[1]
        for way, was, now in zip(("sent", "received"), interface, self.rig.traffic()):
            out[f"interface_{way}_bytes"] = now - was

    def times(self, said: base.Log, started: float, out: dict[str, Any]) -> None:
        super().times(said, started, out)
        out.pop("verify_share", None)


def cpu_columns(meter: rig.CpuMeter, last_commit: float) -> dict[str, Any]:
    used, readings = rig.cpu_until(meter.readings, last_commit)
    return {"cpu_seconds": f"{used.total / 1e9:.3f}", "cpu_user_seconds": f"{used.user / 1e9:.3f}",
            "cpu_kernel_seconds": f"{used.kernel / 1e9:.3f}", "cpu_throttled_seconds": f"{used.throttled / 1e9:.3f}",
            "cpu_samples": readings}


def judge(out: dict[str, Any], void: list[str], finished: bool, delay_ms: int) -> None:
    """The row's status. Wrong data is a failure whatever else happened; then a run that shows nothing is no result."""
    if finished:
        wrong = kind.data_problems(out)
        void = void or kind.condition_problems(delay_ms, out) + kind.meter_problems(out)
    else:  # what is not there yet is not wrong, and what is there already must be right
        wrong = [f"{out['objects_mismatched']} objects do not hold what was sent"] if out["objects_mismatched"] else []
    if wrong:
        out.update(status="failed", note="; ".join(wrong + [f"also: {reason}" for reason in void]))
    elif void:
        out.update(status="refused", note=NO_RESULT + "; ".join(void))
    elif not finished:
        out.update(status="failed", note=f"{out['payload_bytes']} of {out['source_bytes']} bytes were archived when "
                                         f"the time for the run was up ({TIMEOUT_SECONDS} s)")


def make_lines(directory: str, files: int, size: int) -> int:
    """`files` files of syslog lines, each as many whole lines as fit `size`. Returns how many lines there are."""
    os.makedirs(directory)
    each = size // (LINE_BYTES + 1)
    for index in range(files):
        with open(os.path.join(directory, f"app-{index:02d}.log"), "w", encoding="ascii") as handle:
            handle.writelines(generator.line(SEED, "tlscost0", number, LINE_BYTES) + "\n"
                              for number in range(index * each, (index + 1) * each))
    return files * each


# --------------------------------------------------------------------- main


def check_variants(plan: dict[str, Any]) -> None:
    """What the shared plan check cannot know."""
    problems = []
    if plan.get("plant") and plan["plant"] not in PLANTED:
        problems.append(f"no such plant: {plan['plant']}")
    rounds: dict[tuple[Any, ...], list[str]] = {}
    for item in plans.schedule(plan, KIND):
        variant = item.variant
        if (variant["source"], variant["workload"]) not in kind.WORKLOADS or variant["delay_ms"] not in kind.DELAYS_MS:
            problems.append(f"{slug(item)}: an unknown source, workload or delay")
        rounds.setdefault((item.cell, *(variant[n] for n in ("source", "workload", "delay_ms", "round"))), []).append(
            variant["arm"])
    problems += [f"{'/'.join(map(str, key))} runs {', '.join(arms)}, not each arm once"
                 for key, arms in rounds.items() if sorted(arms) != sorted(kind.ARMS)]
    if problems:
        raise plans.PlanRefused("; ".join(problems))


def load(run_dir: str) -> tuple[dict[str, Any], list[dict[str, str]], list[str], list[str]]:
    """(environment, rows, problems, missing keys) of a run."""
    env = schema.read_environment(run_dir)
    rows = schema.read_rows(os.path.join(run_dir, f"{KIND.name}.csv"), KIND)
    extra, missing = schema.check_completeness(rows, KIND, env["plan"])
    return env, rows, schema.check_rows(rows, KIND, env) + extra, missing


def check_run(run_dir: str) -> int:
    try:
        env, rows, problems, missing = load(run_dir)
    except schema.RunRefused as exc:
        print(f"check refused: {exc}", file=sys.stderr)
        return 2
    for title, lines in (("problem", problems), ("missing", missing)):
        for text in lines:
            print(f"{title}: {text}")
    for row in rows:
        print(" ".join((*(row[c] for c in KIND.variant_columns), row["status"], row["note"])).rstrip())
    for name, text in env["scope"].items():
        print(f"{name}: {text}")
    return 2 if problems else cell.outcome_code(rows, len(missing))


def assert_planted(run_dir: str) -> int:
    """0 when this run's planted fault was caught as it must be in every row it reaches, and every other row is ok."""
    env, rows, _problems, missing = load(run_dir)
    plant = env["plan"].get("plant")
    if plant not in PLANTED:
        print(f"check refused: {run_dir} is not a planted run", file=sys.stderr)
        return 2
    wrong = [f"missing {text}" for text in missing]
    for row in rows:
        status, words = PLANTED[plant].get(row["arm"], ("ok", ""))
        good = row["status"] == status and words in row["note"]
        verdict = "as it must be" if good else f"NOT {status}"
        print(f"{plant}: {row['arm']} is {row['status']}, {verdict}: {row['note']}")
        wrong += [] if good else [row["arm"]]
    print(f"{plant}: {'caught' if not wrong else 'NOT CAUGHT: ' + ', '.join(wrong)}")
    return 1 if wrong else 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--plan", default="smoke")
    parser.add_argument("--host-class", default=None, choices=plans.HOST_CLASSES)
    parser.add_argument("--run-id", default=None)
    parser.add_argument("--resume", default=None, metavar="RUN_ID")
    parser.add_argument("--budget-minutes", type=float, default=None)
    parser.add_argument("--max-hours", type=float, default=6.0)
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--release", default=None, metavar="TAG", help="run this release's published image; by "
                        "default one built from the checkout")
    parser.add_argument("--lab-prefix", default="vtop-tls", help="container and network prefix")
    parser.add_argument("--check", default=None, metavar="RUN_DIR")
    parser.add_argument("--assert-planted", default=None, metavar="RUN_DIR")
    args = parser.parse_args(argv)
    if args.check:
        return check_run(args.check)
    if args.assert_planted:
        return assert_planted(args.assert_planted)
    try:
        plan = plans.select(plans.load_plans(PLANS), args.plan)
        environment.check_host_class(plan, args.host_class)
        plan["host_class"] = args.host_class or plan["host_class"]
        plans.check_plan(plan, KIND)
        check_variants(plan)
        if plan["host_class"] == "hosted" and any(kind.CELLS[c["cell"]] == "performance" for c in plan["cells"]):
            raise plans.PlanRefused("a hosted runner runs the `hosted` cell only")
        hours = plans.check_budget(plan, KIND, args.max_hours)
        print(plans.describe(plan, KIND))
        if args.dry_run:
            return 0
        registry.check(registry.load())
        drift = environment.config_drift(TRACKED)
        if drift:
            raise plans.PlanRefused(f"differs from HEAD ({', '.join(drift)}); a run records the commit it ran")
        if args.resume:
            recorded = schema.read_environment(os.path.join(RESULTS, lab.check_run_id(args.resume)))["plan"]["name"]
            if recorded != args.plan:
                raise plans.PlanRefused(f"{args.resume} is a run of plan {recorded}, not {args.plan}")
        if not args.release and environment.engine_ref_refusal():
            raise plans.PlanRefused(str(environment.engine_ref_refusal()).removeprefix("refused: "))
        image, commit = cell.engine(args.release)
    except (plans.PlanRefused, registry.RegistryError, schema.RunRefused) as exc:
        print(f"refused: {exc}", file=sys.stderr)
        return 2
    lab.ensure_minio_image()
    for name in (base.TOOLS_IMAGE, rig.ENDPOINT_IMAGE):
        lab.ensure_image(name)
    comparable = environment.host_facts(probe_disk=False)
    comparable.update({
        "host_class": plan["host_class"], "host_cpu_features": rig.cpu_features(), "vtop_commit": commit,
        "vtop_release": args.release or "", "vtop_image": image, "vtop_image_id": lab.image_id(image),
        "tools_image": base.TOOLS_IMAGE, "endpoint_image": rig.ENDPOINT_IMAGE,
        "tool_limits": f"{base.ENGINE_CPUS} CPUs, {base.ENGINE_MEMORY}, no swap",
        "store": "MinIO in the lab behind one TLS endpoint"})
    configs = environment.record_configs({"vtop": {"strong": CONFIG}})
    run_id = lab.check_run_id(args.resume or args.run_id or lab.new_run_id("tls"))
    run_dir = os.path.join(RESULTS, run_id)
    if args.resume:
        env = schema.read_environment(run_dir)
        try:
            runner.check_resume(env, comparable)
        except schema.RunRefused as exc:
            print(f"refused: {exc}", file=sys.stderr)
            return 2
    else:
        if os.path.exists(run_dir):
            print(f"refused: {run_dir} exists; a run never overwrites another", file=sys.stderr)
            return 2
        os.makedirs(run_dir)
        env = environment.new_environment("tls", run_id, plan, comparable, configs,
                                          telemetry={"vtop": "none to turn off"}, private=bool(plan.get("plant")),
                                          extra={"projected_hours": round(hours, 2), "seed": SEED, "scope": SCOPE,
                                                 "store": comparable["store"], "measured": MEASURED})
    environment.save(run_dir, env)
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(143))
    work = tempfile.mkdtemp(prefix="vtop-tls-")
    the_rig = rig.Rig(args.lab_prefix, image, work)
    row = {"system_version": args.release or commit[:12], "image_digest": comparable["vtop_image_id"],
           "config_sha256": configs["vtop"]["strong"]["sha256"]}
    try:
        the_rig.down()
        the_rig.up()
        harness = Harness(the_rig, run_dir, env)
        harness.bucket.create()
        with base.Credentials(the_rig.path("aws"), cell.lab_credentials()):
            outcome = runner.run_plan(run_dir, KIND, env, lambda _item: row, harness.execute,
                                      budget_minutes=args.budget_minutes, log=log)
    except (cell.CannotClear, *cell.harness_faults()) as exc:
        log(f"STOPPED, and --resume {run_id} goes on from here: {type(exc).__name__}: {exc}")
        return 1
    finally:
        the_rig.down()
        shutil.rmtree(work, ignore_errors=True)
    if outcome.remaining == 0:
        env.update(run_state="complete", finished_at=environment.utc_now())
        environment.save(run_dir, env)
    log(f"{outcome.done} runs done, {outcome.skipped} already there, {outcome.remaining} remaining; "
        f"results in {os.path.relpath(run_dir, REPO)}")
    return cell.outcome_code(schema.read_rows(os.path.join(run_dir, f"{KIND.name}.csv"), KIND), outcome.remaining)


if __name__ == "__main__":
    sys.exit(main())
