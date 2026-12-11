"""The driver's pure parts and the lab's compose file (#726)."""

import hashlib
import json
import re
import sys
import tarfile
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

import soak_driver  # noqa: E402
import soak_lab  # noqa: E402
import soak_profile  # noqa: E402
from soak_record import Recorder, RunState  # noqa: E402

try:  # PyYAML is optional in this harness; the compose tests need it
    import yaml
except ImportError:  # pragma: no cover
    yaml = None

EXPOSITION = """# HELP vtop_commits_total commits
# TYPE vtop_commits_total counter
vtop_commits_total{tenant="soak",source_type="kafka",format="raw"} 7
vtop_commits_total{tenant="soak",source_type="kafka",format="json"} 3
# TYPE vtop_verified_total counter
vtop_verified_total{tenant="soak",source_type="kafka",format="raw"} 10
# TYPE vtop_batch_duration_seconds histogram
vtop_batch_duration_seconds_bucket{tenant="soak",source_type="kafka",format="raw",le="1"} 2
vtop_batch_duration_seconds_sum{tenant="soak",source_type="kafka",format="raw"} 33.5
vtop_batch_duration_seconds_count{tenant="soak",source_type="kafka",format="raw"} 10
# TYPE vtop_something_else_total counter
vtop_something_else_total 99
"""


def test_sampled_families_are_summed_over_labels_and_others_are_left_out():
    totals = soak_driver.summed_families(EXPOSITION)
    assert totals["vtop_commits_total"] == 10
    assert totals["vtop_verified_total"] == 10
    assert totals["vtop_batch_duration_seconds_sum"] == 33.5
    assert totals["vtop_batch_duration_seconds_count"] == 10
    assert "vtop_something_else_total" not in totals
    assert "vtop_failed_total" not in totals  # not emitted yet: absent, not zero


def test_the_evaluator_reads_the_names_the_driver_samples():
    import soak_eval

    for name in (
        soak_eval.M_COMMITS,
        soak_eval.M_VERIFIED,
        soak_eval.M_VERIFY_FAILURES,
        soak_eval.M_BATCH_SUM,
        soak_eval.M_BATCH_COUNT,
    ):
        assert name in soak_driver.SAMPLED_FAMILIES


def test_the_engine_config_follows_the_profile():
    p = soak_profile.load("72h")
    text = soak_driver.render_engine_config(p)
    assert "max_records: 20000" in text and f'consumer_group: "{soak_lab.GROUP}"' in text
    assert "toxiproxy:19094" in text and "http://toxiproxy:19000" in text
    assert "require_strong_verification: true" in text  # the commit rule's strongest form
    if yaml:
        cfg = yaml.safe_load(text)
        assert cfg["batching"]["max_batch_age_seconds"] == 30
        assert cfg["sources"]["kafka"]["topic_include_regex"] == f"^{soak_lab.TOPIC}$"


def test_the_engine_reaches_kafka_and_the_store_only_through_the_proxy():
    text = soak_driver.render_engine_config(soak_profile.load("ci-smoke"))
    hosts = set(re.findall(r"(?:kafka|minio):\d+", text))
    assert not hosts, f"the engine config names a backend directly: {hosts}"


def make_driver(tmp_path, profile):
    rec = Recorder(tmp_path)
    lab = soak_lab.Lab("vtop-t", tmp_path, "img", toxiproxy_port=1)
    return soak_driver.Driver(profile, lab, tmp_path, rec, RunState(), tmp_path), rec


def test_the_schedule_holds_every_planned_fault_and_every_periodic_run(tmp_path):
    p = soak_profile.load("ci-smoke")
    driver, rec = make_driver(tmp_path, p)
    items = driver.schedule()
    rec.close()
    faults = [i for i in items if i[2] == "fault"]
    assert [f[3][0].id for f in faults] == list(range(1, len(faults) + 1))
    assert len(faults) == len(soak_profile.build_plan(p))
    assert sum(1 for i in items if i[2] == "prune") == (p["duration_s"] - 1) // p["prune_interval_s"]
    assert [i[0] for i in items] == sorted(i[0] for i in items)


def test_a_fault_comes_before_periodic_work_due_at_the_same_second(tmp_path):
    p = soak_profile.load("ci-smoke")
    driver, rec = make_driver(tmp_path, p)
    items = driver.schedule()
    rec.close()
    at_60 = [i[2] for i in items if i[0] == 60.0]
    assert at_60 == ["fault", "prune"]


def test_occurrences_count_per_kind_so_the_clock_alternates(tmp_path):
    p = soak_profile.load("72h")
    driver, rec = make_driver(tmp_path, p)
    clock = [i[3] for i in driver.schedule() if i[2] == "fault" and i[3][0].kind == "clock_step"]
    rec.close()
    steps = [soak_profile.clock_step_for(p, occurrence) for _, occurrence in clock]
    assert steps[:4] == [3600, -3600, 3600, -3600]


def test_a_commands_detail_keeps_what_it_said_and_drops_routine_log_lines():
    text = (
        "pruned 3 committed ledger row(s)\n"
        '{"timestamp":"2026-01-01T00:00:00Z","level":"INFO","fields":{"message":"otel disabled"}}\n'
        '{"timestamp":"2026-01-01T00:00:00Z","level":"WARN","fields":{"message":"plaintext endpoint"}}\n'
        '{"timestamp":"2026-01-01T00:00:01Z","level":"ERROR","fields":{"message":"store refused the request"}}\n'
        "error: scrub FAILED: 2 finding(s)"
    )
    kept = soak_driver.tail(text).splitlines()
    assert kept[0] == "pruned 3 committed ledger row(s)" and kept[-1] == "error: scrub FAILED: 2 finding(s)"
    assert len(kept) == 3 and "store refused the request" in kept[1]


def test_the_evidence_tarball_lists_a_checksum_for_every_file(tmp_path):
    run = tmp_path / "soak-x"
    (run / "raw").mkdir(parents=True)
    (run / "samples.jsonl").write_text('{"elapsed_s": 1}\n')
    (run / "raw" / "metrics.txt.gz").write_bytes(b"\x1f\x8b abc")
    out = soak_driver.write_evidence(run, tmp_path / "soak-x.tar.gz")
    with tarfile.open(out) as tar:
        names = tar.getnames()
        sums = tar.extractfile("soak-x/SHA256SUMS").read().decode().splitlines()
    assert "soak-x/samples.jsonl" in names and "soak-x/raw/metrics.txt.gz" in names
    listed = {line.split("  ", 1)[1]: line.split("  ", 1)[0] for line in sums}
    assert set(listed) == {"samples.jsonl", "raw/metrics.txt.gz"}
    assert listed["samples.jsonl"] == hashlib.sha256(b'{"elapsed_s": 1}\n').hexdigest()


def test_the_evidence_leaves_out_the_engines_unreadable_control_files(tmp_path):
    # Review of #838: a run interrupted during a clock step leaves the shim's
    # marker, mode 0600 and owned by the engine's user, and the entrypoint's
    # wrapper in ctl/; packaging must not need to read them.
    run = tmp_path / "soak-x"
    (run / "ctl" / "bin").mkdir(parents=True)
    (run / "samples.jsonl").write_text("{}\n")
    (run / "ctl" / "ld_preload").write_text("/opt/soak/shims/skew+3600.so\n")
    marker = run / "ctl" / "skew-loaded"
    marker.write_text("1795290470\n")
    marker.chmod(0)
    (run / "ctl" / "bin" / "vtopctl").write_text("#!/bin/sh\n")
    try:
        out = soak_driver.write_evidence(run, tmp_path / "soak-x.tar.gz")
    finally:
        marker.chmod(0o600)
    with tarfile.open(out) as tar:
        names = tar.getnames()
        sums = tar.extractfile("soak-x/SHA256SUMS").read().decode()
    assert "soak-x/ctl/ld_preload" in names and "soak-x/samples.jsonl" in names
    assert not any(n.startswith("soak-x/ctl/bin") or n == "soak-x/ctl/skew-loaded" for n in names)
    assert "skew-loaded" not in sums and "ctl/bin" not in sums


def test_preflight_refuses_a_disk_without_the_profiles_free_space(tmp_path, monkeypatch):
    import collections

    usage = collections.namedtuple("usage", "total used free")
    monkeypatch.setattr(soak_driver.shutil, "disk_usage", lambda path: usage(500 * 2**30, 400 * 2**30, 100 * 2**30))
    p = soak_profile.load("72h")
    lab = soak_lab.Lab("vtop-t", tmp_path, "img", toxiproxy_port=1, runner=lambda argv, t: soak_lab.Result(0, "x", ""))
    with pytest.raises(soak_lab.LabError, match="needs at least 180 GiB"):
        soak_driver.preflight(p, lab, tmp_path)


def test_preflight_passes_with_the_space_and_the_image(tmp_path, monkeypatch):
    import collections

    usage = collections.namedtuple("usage", "total used free")
    monkeypatch.setattr(soak_driver.shutil, "disk_usage", lambda path: usage(500 * 2**30, 100 * 2**30, 400 * 2**30))
    lab = soak_lab.Lab("vtop-t", tmp_path, "img", toxiproxy_port=1, runner=lambda argv, t: soak_lab.Result(0, "x", ""))
    soak_driver.preflight(soak_profile.load("72h"), lab, tmp_path)


def test_preflight_names_the_missing_engine_image(tmp_path):
    p = soak_profile.load("ci-smoke")

    def runner(argv, timeout):
        return soak_lab.Result(1 if "inspect" in argv else 0, "", "no such image")

    lab = soak_lab.Lab("vtop-t", tmp_path, "vtop-engine:soak", toxiproxy_port=1, runner=runner)
    with pytest.raises(soak_lab.LabError, match="vtop-engine:soak does not exist"):
        soak_driver.preflight(p, lab, tmp_path)


@pytest.fixture(scope="module")
def compose():
    if yaml is None:
        pytest.skip("PyYAML is optional in the benchmark harness")
    return yaml.safe_load(soak_lab.COMPOSE_FILE.read_text())


@pytest.mark.skipif(yaml is None, reason="PyYAML is optional in the benchmark harness")
class TestCompose:
    def test_nothing_is_published_except_toxiproxys_admin_port_on_loopback(self, compose):
        published = {name: s["ports"] for name, s in compose["services"].items() if "ports" in s}
        assert list(published) == ["toxiproxy"]
        assert all(p.startswith("127.0.0.1:") for p in published["toxiproxy"])

    def test_the_engine_is_not_restarted_by_docker(self, compose):
        assert compose["services"]["engine"]["restart"] == "no"

    def test_container_names_derive_from_the_project(self, compose):
        for name, service in compose["services"].items():
            assert service["container_name"] == f"${{SOAK_PROJECT:-vtop-soak}}-{name}"

    def test_the_container_names_match_what_the_lab_calls_them(self):
        lab = soak_lab.Lab("p", Path("."), "i", toxiproxy_port=1)
        assert lab.container("engine") == "p-engine"

    def test_the_engine_is_told_the_broker_by_its_proxied_address(self, compose):
        env = compose["services"]["kafka"]["environment"]
        assert "PROXIED://toxiproxy:19094" in env["KAFKA_ADVERTISED_LISTENERS"]

    def test_the_proxy_ports_agree_with_toxiproxy_json_and_the_lab(self):
        import json

        proxies = json.loads((soak_lab.SOAK_DIR / "toxiproxy.json").read_text())
        ports = {p["name"]: int(p["listen"].rsplit(":", 1)[1]) for p in proxies}
        assert ports == soak_lab.PROXY_PORTS

    def test_the_engine_mounts_its_config_and_the_shim_control_directory(self, compose):
        mounts = " ".join(compose["services"]["engine"]["volumes"])
        assert "/soak/config:ro" in mounts and ":/soak/ctl" in mounts

    def test_every_soak_variable_the_compose_file_reads_is_one_the_lab_sets(self):
        text = soak_lab.COMPOSE_FILE.read_text()
        # SOAK_CPUS_* are the operator's own knobs: read from the environment
        # the driver inherits, never set by it.
        used = {v for v in re.findall(r"\$\{(SOAK_[A-Z_]+)", text) if not v.startswith("SOAK_CPUS_")}
        lab = soak_lab.Lab(
            "p",
            Path("/r"),
            "i",
            toxiproxy_port=1,
            data_dir=Path("/d"),
            load={"SOAK_RATE": 1, "SOAK_RECORD_BYTES": 1, "SOAK_ENGINE_MEM": "1g"},
        )
        assert used <= set(lab.compose_env), used - set(lab.compose_env)


# -- the scheduled prune ----------------------------------------------------------


def prune_with(tmp_path, counts, pass_s=0.0, **profile_keys):
    """Run one scheduled prune against a fake lab whose passes delete `counts`
    rows in turn (None: the pass fails) and take `pass_s` seconds each on the
    run's clock; return the lab and the prune event."""
    import json

    from soak_fakelab import FakeLab

    p = soak_profile.load("ci-smoke")
    p.update(profile_keys)
    lab = FakeLab()
    lab.prune_counts = list(counts)
    now = [0.0]
    vtopctl = lab.vtopctl

    def timed(*args, **kwargs):
        now[0] += pass_s
        return vtopctl(*args, **kwargs)

    lab.vtopctl = timed
    rec = Recorder(tmp_path, clock=lambda: now[0])
    soak_driver.Driver(p, lab, tmp_path, rec, RunState(), tmp_path).prune()
    rec.close()
    events = [json.loads(line) for line in (tmp_path / "events.jsonl").read_text().splitlines()]
    prunes = [e for e in events if e["kind"] == "prune"]
    assert len(prunes) == 1, prunes
    return lab, prunes[0]


def test_a_prune_that_hits_its_cap_runs_again_until_it_drains(tmp_path):
    lab, event = prune_with(tmp_path, [500, 500, 120])
    passes = [c for c in lab.calls if c[0] == "prune-ledger"]
    assert len(passes) == 3
    assert all(c[c.index("--limit") + 1] == "500" for c in passes)
    assert event["ok"] is True and event["deleted"] == 1120
    assert event["passes"] == 3 and event["limit"] == 500 and event["drained"] is True


def test_a_prune_that_never_drains_stops_at_the_pass_cap_and_says_so(tmp_path):
    lab, event = prune_with(tmp_path, [50] * 10, prune_limit=50, prune_max_passes=4)
    assert sum(1 for c in lab.calls if c[0] == "prune-ledger") == 4
    assert event["ok"] is True and event["deleted"] == 200
    assert event["passes"] == 4 and event["limit"] == 50 and event["drained"] is False


def test_a_failed_pass_stops_the_prune_and_is_recorded_as_failed(tmp_path):
    lab, event = prune_with(tmp_path, [500, None, 500])
    assert sum(1 for c in lab.calls if c[0] == "prune-ledger") == 2
    assert event["ok"] is False and event["deleted"] == 500 and event["passes"] == 2
    assert event["drained"] is None and "database is locked" in event["detail"]


def test_a_prune_that_found_little_to_delete_is_one_pass(tmp_path):
    lab, event = prune_with(tmp_path, [7])
    assert sum(1 for c in lab.calls if c[0] == "prune-ledger") == 1
    assert event["deleted"] == 7 and event["passes"] == 1 and event["drained"] is True


def test_slow_passes_stop_at_the_time_budget_and_say_the_prune_did_not_drain(tmp_path):
    # ci-smoke prunes every 60 s, so its budget is the one-minute floor: a pass
    # of 25 s each starts the third pass at 50 s and no fourth at 75 s.
    assert soak_driver.prune_budget_s(soak_profile.load("ci-smoke")) == 60
    assert soak_driver.prune_budget_s(soak_profile.load("72h")) == 600
    lab, event = prune_with(tmp_path, [500] * 10, pass_s=25.0)
    assert sum(1 for c in lab.calls if c[0] == "prune-ledger") == 3
    assert event["ok"] is True and event["deleted"] == 1500 and event["passes"] == 3
    assert event["drained"] is False and "budget was spent" in event["detail"]


# --- soaking a published release (#726) -------------------------------------

RELEASE_DIGEST = "sha256:" + "ab" * 32


def release_runner(
    *,
    repo_digests=None,
    labels=None,
    cosign_ok=True,
    pull_ok=True,
    reports="vtopctl 0.12.0-rc.2",
):
    """A runner that plays docker and cosign for resolve_release, recording each call."""
    calls = []
    if repo_digests is None:
        repo_digests = [f"{soak_driver.RELEASE_IMAGE}@{RELEASE_DIGEST}"]
    if labels is None:
        labels = {
            "org.opencontainers.image.version": "v0.12.0-rc.2",
            "org.opencontainers.image.revision": "c0ffee",
        }

    def runner(argv, timeout):
        calls.append(argv)
        if argv[:2] == ["docker", "pull"]:
            return soak_lab.Result(0 if pull_ok else 1, "", "" if pull_ok else "manifest unknown")
        if argv[:3] == ["docker", "image", "inspect"]:
            template = argv[argv.index("--format") + 1]
            if template == "{{json .RepoDigests}}":
                return soak_lab.Result(0, json.dumps(repo_digests), "")
            if template == "{{json .Config.Labels}}":
                return soak_lab.Result(0, json.dumps(labels), "")
            if template == "{{.Id}}":
                return soak_lab.Result(0, "sha256:" + "cd" * 32, "")
        if argv[:2] == ["docker", "run"]:
            if reports is None:
                return soak_lab.Result(127, "", "exec: vtopctl: not found")
            return soak_lab.Result(0, reports + "\n", "")
        if argv[1:2] == ["verify"]:
            return soak_lab.Result(0 if cosign_ok else 1, "", "" if cosign_ok else "no matching signatures")
        return soak_lab.Result(0, "", "")

    return runner, calls


def release_lab(tmp_path, **kwargs):
    runner, calls = release_runner(**kwargs)
    return soak_lab.Lab("vtop-t", tmp_path, "vtop-engine:soak", toxiproxy_port=1, runner=runner), calls


@pytest.mark.parametrize(
    "tag, image",
    [
        ("v0.12.0-rc.2", "ghcr.io/allamiro/vtop-engine:0.12.0-rc.2"),
        ("v0.11.2", "ghcr.io/allamiro/vtop-engine:0.11.2"),
    ],
)
def test_a_release_tag_names_the_image_the_release_workflow_publishes(tag, image):
    # release.yml's metadata-action semver pattern drops the `v`.
    assert soak_driver.release_image(tag) == image


@pytest.mark.parametrize(
    "tag", ["0.12.0", "v0.12", "latest", "v0.12.0-rc.2;rm", "v0.12.0-", "main", "v0.12.0-beta.1", "v0.12.0-rc"]
)
def test_what_is_not_a_release_tag_is_refused(tag):
    with pytest.raises(soak_lab.LabError, match="not a release tag"):
        soak_driver.release_image(tag)


def test_a_release_is_pinned_by_the_digest_the_pull_resolved_and_its_signature_checked(tmp_path):
    lab, calls = release_lab(tmp_path)
    record = soak_driver.resolve_release(lab, "v0.12.0-rc.2", cosign="cosign")
    assert record["pinned"] == f"ghcr.io/allamiro/vtop-engine@{RELEASE_DIGEST}"
    assert record["digest"] == RELEASE_DIGEST and record["tag"] == "v0.12.0-rc.2"
    assert record["source"] == "release" and record["revision"] == "c0ffee"
    assert ["docker", "pull", "ghcr.io/allamiro/vtop-engine:0.12.0-rc.2"] in calls
    cosign = next(c for c in calls if c[0] == "cosign")
    # The signature is checked on the digest, against release.yml at THIS tag.
    assert cosign[2] == record["pinned"]
    identity = cosign[cosign.index("--certificate-identity") + 1]
    assert identity == "https://github.com/allamiro/vtop-engine/.github/workflows/release.yml@refs/tags/v0.12.0-rc.2"
    assert record["signature"] == f"verified: {identity}"
    assert record["version_label"] == "v0.12.0-rc.2" and record["binary_version"] == "vtopctl 0.12.0-rc.2"
    # The binary is asked on the pinned digest, offline.
    run = next(c for c in calls if c[:2] == ["docker", "run"])
    assert run[-2:] == [record["pinned"], "--version"] and "none" in run


def test_without_cosign_a_release_is_refused_before_anything_is_pulled(tmp_path):
    lab, calls = release_lab(tmp_path)
    for cosign in (None, ""):
        with pytest.raises(soak_lab.LabError, match="needs cosign"):
            soak_driver.resolve_release(lab, "v0.12.0-rc.2", cosign)
    assert calls == []


def test_a_signature_that_does_not_verify_refuses_the_run(tmp_path):
    lab, calls = release_lab(tmp_path, cosign_ok=False)
    with pytest.raises(soak_lab.LabError, match="does not verify against .*refs/tags/v0.12.0-rc.2"):
        soak_driver.resolve_release(lab, "v0.12.0-rc.2", cosign="cosign")
    # Nothing in an image whose signature does not verify is executed, not even its vtopctl --version.
    assert not [c for c in calls if c[:2] == ["docker", "run"]]


def test_the_signature_is_verified_before_the_image_s_binary_is_run(tmp_path):
    lab, calls = release_lab(tmp_path)
    soak_driver.resolve_release(lab, "v0.12.0-rc.2", cosign="cosign")
    verify = next(i for i, c in enumerate(calls) if c[0] == "cosign")
    run = next(i for i, c in enumerate(calls) if c[:2] == ["docker", "run"])
    assert verify < run


@pytest.mark.parametrize(
    "repo_digests",
    [
        [],
        ["docker.io/someone/vtop-engine@" + RELEASE_DIGEST],
        [f"{soak_driver.RELEASE_IMAGE}@{RELEASE_DIGEST}", f"{soak_driver.RELEASE_IMAGE}@sha256:" + "ef" * 32],
    ],
)
def test_a_release_with_no_single_digest_to_pin_is_refused(tmp_path, repo_digests):
    lab, _ = release_lab(tmp_path, repo_digests=repo_digests)
    with pytest.raises(soak_lab.LabError, match="expected exactly one to pin the run to"):
        soak_driver.resolve_release(lab, "v0.12.0-rc.2", "cosign")


@pytest.mark.parametrize("labelled", ["v0.12.0-rc.1", "0.12.0-rc.1", "v0.12.0-rc.22", ""])
def test_an_image_labelled_another_version_is_refused(tmp_path, labelled):
    lab, _ = release_lab(tmp_path, labels={"org.opencontainers.image.version": labelled})
    with pytest.raises(soak_lab.LabError, match=f"labelled version '{labelled}', not v0.12.0-rc.2"):
        soak_driver.resolve_release(lab, "v0.12.0-rc.2", "cosign")


@pytest.mark.parametrize("labels", [{}, {"org.opencontainers.image.revision": "c0ffee"}])
def test_an_image_without_a_version_label_is_refused(tmp_path, labels):
    lab, calls = release_lab(tmp_path, labels=labels)
    with pytest.raises(soak_lab.LabError, match="has no org.opencontainers.image.version label"):
        soak_driver.resolve_release(lab, "v0.12.0-rc.2", "cosign")
    assert not [c for c in calls if c[0] == "cosign"]


def test_the_bare_version_as_the_label_is_accepted(tmp_path):
    lab, _ = release_lab(tmp_path, labels={"org.opencontainers.image.version": "0.12.0-rc.2"})
    assert soak_driver.resolve_release(lab, "v0.12.0-rc.2", "cosign")["version_label"] == "0.12.0-rc.2"


@pytest.mark.parametrize(
    "reports, shown",
    [("vtopctl 0.12.0-rc.1", "'vtopctl 0.12.0-rc.1'"), ("", "None"), (None, "nothing (exit 127)")],
)
def test_an_image_whose_vtopctl_reports_another_version_is_refused(tmp_path, reports, shown):
    lab, calls = release_lab(tmp_path, reports=reports)
    with pytest.raises(soak_lab.LabError, match=re.escape(f"reports {shown}") + ".*not 'vtopctl 0.12.0-rc.2'"):
        soak_driver.resolve_release(lab, "v0.12.0-rc.2", "cosign")
    # The signature was checked first; the binary is run only from a verified image.
    assert [c for c in calls if c[0] == "cosign"]


def test_a_pull_that_fails_refuses_the_run(tmp_path):
    lab, _ = release_lab(tmp_path, pull_ok=False)
    with pytest.raises(soak_lab.LabError, match="pulling ghcr.io/allamiro/vtop-engine:0.12.0-rc.2"):
        soak_driver.resolve_release(lab, "v0.12.0-rc.2", "cosign")


def test_a_local_image_is_recorded_by_its_id(tmp_path):
    lab, _ = release_lab(tmp_path)
    record = soak_driver.describe_image(lab, "vtop-engine:local")
    assert record == {
        "source": "image",
        "image": "vtop-engine:local",
        "image_id": "sha256:" + "cd" * 32,
        "revision": "c0ffee",
    }


def test_the_release_and_a_local_build_are_exclusive_and_cosign_needs_a_release(tmp_path, capsys):
    base = ["--profile", "ci-smoke", "--out", str(tmp_path)]
    args = soak_driver.parse_args([*base, "--engine-release", "v0.12.0-rc.2", "--cosign", "/usr/bin/cosign"])
    assert args.engine_release == "v0.12.0-rc.2" and args.cosign == "/usr/bin/cosign"
    assert args.build_engine_from is None
    for bad in (
        ["--engine-release", "v0.12.0-rc.2", "--build-engine-from", "vtop-engine:local"],
        ["--build-engine-from", "vtop-engine:local", "--cosign", "cosign"],
        ["--engine-release", "0.12.0-rc.2", "--cosign", "cosign"],
        ["--engine-release", "v0.12.0-rc.2"],
    ):
        with pytest.raises(SystemExit) as exit_:
            soak_driver.parse_args([*base, *bad])
        assert exit_.value.code == 2, bad
    err = capsys.readouterr().err
    assert "not allowed with argument" in err
    assert "--cosign verifies a release's image" in err
    assert "is not a release tag" in err
    assert "--engine-release needs --cosign PATH" in err
