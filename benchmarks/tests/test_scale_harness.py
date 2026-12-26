"""The scale harness (#736): what it refuses before writing anything, and what a run writes.

The engine is replaced by `scale_vtopctl_stub.py`, which prints the lines the harness reads; the real binary
runs in CI's `scale smoke` job. A refusal must exit 2 and leave no run directory, and a run must be complete
and schema-valid (`schema.load_run`) whether its points passed or failed.
"""

import csv
import json
import math
import os
import re
import sqlite3
import stat
import subprocess
import sys
import time
from types import SimpleNamespace

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from scale import backends, report, schema  # noqa: E402
from scale import run as harness  # noqa: E402

HERE = os.path.dirname(os.path.abspath(__file__))
STUB = os.path.join(HERE, "scale_vtopctl_stub.py")


@pytest.fixture
def vtopctl(tmp_path):
    shim = tmp_path / "bin" / "vtopctl"
    shim.parent.mkdir()
    shim.write_text(f'#!/bin/sh\nexec "{sys.executable}" "{STUB}" "$@"\n')
    shim.chmod(shim.stat().st_mode | stat.S_IXUSR)
    return str(shim)


def tiny_plan(points=((3, 256), (5, 512)), archive_timeout=30, step_timeout=30, files_per_dir=2):
    return {
        "profile": "custom",
        "points": [{"files": f, "file_bytes": b} for f, b in points],
        "files_per_dir": files_per_dir,
        "archive_timeout_seconds": archive_timeout,
        "step_timeout_seconds": step_timeout,
    }


def run_it(tmp_path, vtopctl, the_plan, run_id="scale-test"):
    results = tmp_path / "results"
    work = tmp_path / "work"
    work.mkdir(exist_ok=True)
    code = harness.run(the_plan, vtopctl, str(results), run_id, str(work))
    return code, str(results / run_id)


# ------------------------------------------------------------------ refusals: exit 2, nothing written


def refused(argv, capsys):
    code = harness.main(argv)
    err = capsys.readouterr().err
    assert code == 2, err
    assert err.startswith("scale refused: ")
    return err


def test_refuses_a_missing_binary(tmp_path, capsys):
    err = refused(
        ["--files", "2", "--file-bytes", "256", "--vtopctl", str(tmp_path / "nope"), "--results", str(tmp_path / "r")],
        capsys,
    )
    assert "is not an executable vtopctl" in err and "never builds one" in err
    assert not (tmp_path / "r").exists()


def test_refuses_a_binary_whose_version_fails(tmp_path, vtopctl, capsys, monkeypatch):
    monkeypatch.setenv("SCALE_STUB_MODE", "version-fails")
    err = refused(
        [
            "--files",
            "2",
            "--file-bytes",
            "256",
            "--vtopctl",
            vtopctl,
            "--results",
            str(tmp_path / "r"),
            "--work-root",
            str(tmp_path),
        ],
        capsys,
    )
    assert "--version exited 1" in err
    assert not (tmp_path / "r").exists()


@pytest.mark.parametrize(
    "argv, why",
    [
        (["--profile", "nope"], "no profile 'nope'"),
        (["--files", "1000001", "--file-bytes", "128"], "a point has 1 to 1,000,000 files"),
        (["--files", "0", "--file-bytes", "128"], "a point has 1 to 1,000,000 files"),
        (["--files", "10", "--file-bytes", "100"], "a file holds 128 bytes"),
        (["--files", "10", "--file-bytes", "200"], "not a whole number of 128-byte lines"),
        (["--files", "10", "--file-bytes", str(8 * 1024**3)], "a file holds 128 bytes"),
        (["--profile", "smoke", "--files", "10"], "not both"),
        (["--files", "10"], "both --files and --file-bytes"),
        (["--files", "10", "--file-bytes", "128", "--files-per-dir", "0"], "at least 1"),
    ],
)
def test_refuses_a_plan_it_cannot_measure(argv, why, capsys):
    assert why in refused(argv, capsys)


def test_a_million_files_is_the_largest_point_it_takes():
    harness.check_point(schema.MAX_FILES, schema.LINE_BYTES)
    with pytest.raises(harness.Refused):
        harness.check_point(schema.MAX_FILES + 1, schema.LINE_BYTES)


def test_refuses_to_overwrite_a_run(tmp_path, vtopctl):
    (tmp_path / "results" / "scale-test").mkdir(parents=True)
    (tmp_path / "results" / "scale-test" / "keep.txt").write_text("earlier run")
    with pytest.raises(harness.Refused, match="never overwritten"):
        run_it(tmp_path, vtopctl, tiny_plan())
    assert os.listdir(tmp_path / "results" / "scale-test") == ["keep.txt"]


def test_refuses_a_bad_run_id(tmp_path, vtopctl, capsys):
    err = refused(
        [
            "--files",
            "2",
            "--file-bytes",
            "256",
            "--vtopctl",
            vtopctl,
            "--run-id",
            "../escape",
            "--results",
            str(tmp_path / "r"),
        ],
        capsys,
    )
    assert "run id" in err


def fake_disk(free, files=10**9, favail=10**9):
    return (lambda _p: SimpleNamespace(free=free)), (lambda _p: SimpleNamespace(f_files=files, f_favail=favail))


def test_refuses_when_the_largest_point_does_not_fit_on_disk(tmp_path):
    the_plan = tiny_plan(points=((1000, 4096), (1_000_000, 4096)))
    need, _ = harness.space_needed(1_000_000, 4096, the_plan["files_per_dir"])
    usage, vfs = fake_disk(need - 1)
    with pytest.raises(harness.Refused, match="too small for the largest point"):
        harness.check_space(str(tmp_path), the_plan, usage, vfs)
    usage, vfs = fake_disk(need)
    assert harness.check_space(str(tmp_path), the_plan, usage, vfs)["needed_bytes"] == need


def test_kept_points_need_room_for_all_of_them(tmp_path, capsys):
    # --keep-work leaves every point's files in place, so the largest alone is not what the run needs.
    the_plan = tiny_plan(points=((1000, 4096), (2000, 4096)))
    first, last = (harness.space_needed(n, 4096, the_plan["files_per_dir"]) for n in (1000, 2000))
    both = first[0] + last[0], first[1] + last[1]
    usage, vfs = fake_disk(both[0] - 1, favail=both[1])
    harness.check_space(str(tmp_path), the_plan, usage, vfs)
    with pytest.raises(harness.Refused, match="too small for every point, kept"):
        harness.check_space(str(tmp_path), the_plan, usage, vfs, keep_work=True)
    usage, vfs = fake_disk(both[0], favail=both[1] - 1)
    with pytest.raises(harness.Refused, match="inodes free"):
        harness.check_space(str(tmp_path), the_plan, usage, vfs, keep_work=True)
    assert harness.main(["--profile", "smoke", "--dry-run", "--keep-work"]) == 0
    assert "every point, kept: up to " in capsys.readouterr().out


def test_refuses_when_inodes_run_out_but_not_on_a_filesystem_without_an_inode_table(tmp_path):
    the_plan = tiny_plan(points=((1_000_000, 4096),))
    _, inodes = harness.space_needed(1_000_000, 4096, the_plan["files_per_dir"])
    usage, vfs = fake_disk(10**15, favail=inodes - 1)
    with pytest.raises(harness.Refused, match="inodes free"):
        harness.check_space(str(tmp_path), the_plan, usage, vfs)
    usage, vfs = fake_disk(10**15, files=0, favail=0)  # btrfs reports no inode table
    assert harness.check_space(str(tmp_path), the_plan, usage, vfs)["free_inodes"] is None


def test_space_needed_covers_sources_store_and_sidecars():
    need_bytes, need_inodes = harness.space_needed(1000, 4096, 100)
    assert need_bytes >= 2 * 1000 * 4096 + 1000 * 4 * 4096
    assert need_inodes >= 1000 * 5 + 10


def test_space_needed_counts_each_sources_partition_directories():
    # Every file is its own source, and the default partition template gives each its own
    # source=/format=/year=/month=/day=/hour= chain in the store: six directories a file, each an inode and a
    # block. Five files' worth of inodes (source, object, manifest, two sidecars) plus six directories.
    files = 1_000_000
    need_bytes, need_inodes = harness.space_needed(files, 4096, 1000)
    assert (
        "source={source}/format={format}/year={yyyy}/month={mm}/day={dd}/hour={hh}/"
        in open(os.path.join(harness.REPO, "crates", "vtop-core", "src", "partitioning.rs"), encoding="utf-8").read()
    ), "the default template changed: recount the per-source directories"
    assert "partitioning: {}" in harness.engine_config("/w"), "the harness no longer runs the default template"
    assert need_inodes >= files * (5 + 6)
    assert need_bytes >= 2 * files * 4096 + files * 4 * 4096 + files * 6 * 4096


def test_measured_processes_get_no_vtop_or_otel_switches():
    env = harness._child_env(
        {
            "PATH": "/bin",
            "HOME": "/h",
            "RUST_LOG": "debug",
            "VTOP_LOG_FORMAT": "json",
            "VTOP_METRICS_ADDR": "127.0.0.1:9100",
            "VTOP_STATE_STORE": "postgres://elsewhere",
            "VTOP_FAILPOINT": "x",
            "OTEL_EXPORTER_OTLP_ENDPOINT": "http://collector:4317",
            "SCALE_STUB_MODE": "ok",
        }
    )
    assert env == {"PATH": "/bin", "HOME": "/h", "SCALE_STUB_MODE": "ok"}


def test_the_poll_interval_is_fine_for_small_points_and_bounded_for_large():
    assert harness.poll_seconds(20) == 0.1
    assert harness.poll_seconds(10_000) == 0.1
    assert harness.poll_seconds(50_000) == 0.5
    assert harness.poll_seconds(100_000) == 1.0
    assert harness.poll_seconds(1_000_000) == 10.0


def test_refuses_a_python_whose_sqlite_has_no_json_functions():
    def connect(_):
        class Conn:
            def execute(self, _sql):
                raise sqlite3.OperationalError("no such function: json_extract")

        return Conn()

    with pytest.raises(harness.Refused, match="no JSON functions"):
        harness.check_sqlite_json(connect)


def test_the_profiles_are_valid_plans_and_smoke_is_small():
    profiles = harness.load_profiles()
    for name in profiles:
        harness.plan(name, None, None, None, profiles)
    smoke = harness.plan("smoke", None, None, None, profiles)
    assert sum(p["files"] * p["file_bytes"] for p in smoke["points"]) < 1024**2
    # scale-hosted.yml: a hosted job ends at 6 hours, so every step running to its limit (the archive, its SIGTERM
    # and the other five steps, at every point) must leave the harness time to write the run.
    hosted = [name for name in profiles if name.startswith("hosted-")]
    assert hosted
    for name in hosted:
        spec = profiles[name]
        worst = len(spec["points"]) * (spec["archive_timeout_seconds"] + 6 * spec["step_timeout_seconds"])
        assert worst <= 350 * 60, name
    files = harness.plan("files", None, None, None, profiles)
    assert max(p["files"] for p in files["points"]) == schema.MAX_FILES


def test_the_million_file_profile_leaves_a_slower_runner_room():
    # Measured at 1,000,000 files on a hosted runner (run 51464576566, main at 2aceed01, SQLite and localfs): the
    # archive took 7,661 s, and the scrub, the longest of the other steps, 581 s. The committed hosted runs of 100,000
    # files on localfs differ by 1.65 times in the archive and 1.93 times in the scrub, so each limit is above its
    # measurement by more than that. The harness took 1,365 s more, which no limit covers.
    archive_seconds, scrub_seconds, own_seconds = 7661, 581, 1365
    spec = harness.load_profiles()["hosted-million"]
    assert spec["points"] == [{"files": 1_000_000, "file_bytes": 4096}]
    assert spec["step_timeout_seconds"] >= 2 * scrub_seconds
    assert spec["archive_timeout_seconds"] >= 1.65 * archive_seconds
    limits = spec["archive_timeout_seconds"] + 6 * spec["step_timeout_seconds"]
    assert 6 * 3600 - limits >= 1.2 * own_seconds
    # The rate the archive's limit asks for is stated in two places.
    needs = f"{math.ceil(1_000_000 / spec['archive_timeout_seconds'])} files a second"
    assert needs in spec["_comment"]
    with open(os.path.join(harness.REPO, ".github", "workflows", "scale-hosted.yml"), encoding="utf-8") as handle:
        workflow = re.sub(r"\n#\s*", " ", handle.read())
    assert f"1,000,000 files must archive at {needs}" in workflow


def test_dry_run_needs_no_binary(capsys):
    assert harness.main(["--profile", "files", "--dry-run", "--vtopctl", "/nonexistent"]) == 0
    assert "1,000,000 files" in capsys.readouterr().out


# ------------------------------------------------------------------ the pieces


def test_seed_writes_exact_sizes_of_unique_fixed_length_lines(tmp_path):
    harness.seed(str(tmp_path / "src"), 5, 3 * schema.LINE_BYTES, 2)
    found = sorted(
        os.path.relpath(p, tmp_path / "src")
        for p in __import__("glob").glob(harness.source_glob(str(tmp_path / "src")))
    )
    assert found == [
        "d000000/f0000000.log",
        "d000000/f0000001.log",
        "d000001/f0000002.log",
        "d000001/f0000003.log",
        "d000002/f0000004.log",
    ]
    seen = set()
    for rel in found:
        data = (tmp_path / "src" / rel).read_bytes()
        assert len(data) == 3 * schema.LINE_BYTES
        lines = data.splitlines(keepends=True)
        assert all(len(text) == schema.LINE_BYTES and text.endswith(b"\n") for text in lines)
        seen.update(lines)
    assert len(seen) == 15


def test_engine_config_names_the_glob_ledger_and_store(tmp_path):
    text = harness.engine_config(str(tmp_path))
    assert f'"sqlite://{tmp_path}/state.db"' in text
    assert harness.source_glob(str(tmp_path / "src")) in text
    assert "backend: localfs" in text


def test_engine_config_is_yaml():
    yaml = pytest.importorskip("yaml")
    cfg = yaml.safe_load(harness.engine_config("/w/a b"))
    assert cfg["upload"]["local_path"] == "/w/a b/store"
    assert cfg["sources"]["file"]["paths"] == ["/w/a b/src/d*/f*.log"]


def test_peak_rss_unit_is_bytes_on_macos_and_kib_elsewhere():
    assert harness.rss_bytes(1000, "darwin") == 1000
    assert harness.rss_bytes(1000, "linux") == 1024000


def test_a_commands_peak_does_not_begin_at_the_harness(tmp_path):
    """In a process of its own that has held 200 MiB: a command that needs nothing still reads small."""
    code = """if True:
        import json, sys
        from scale import run
        held = bytearray(200 << 20)
        held[::1024] = b"x" * len(held[::1024])
        small = run.measure(["true"], 60, sys.argv[1], sys.argv[1])
        big = run.measure([sys.executable, "-c", "b = b'x' * (100 << 20)"], 60, sys.argv[1], sys.argv[1])
        print(json.dumps([small, big]))
    """
    done = subprocess.run(
        [sys.executable, "-c", code, str(tmp_path / "out")],
        capture_output=True,
        text=True,
        check=True,
        cwd=os.path.dirname(HERE),
    )
    small, big = (harness.Measured(*m) for m in json.loads(done.stdout))
    assert small.exit_code == big.exit_code == 0
    assert 0 < small.peak_rss_bytes < 40 << 20
    assert big.peak_rss_bytes > 100 << 20 and schema.own_peak(big._asdict(), {})


def test_a_command_that_cannot_start_is_a_failed_step_that_says_so(tmp_path):
    out, err = tmp_path / "out", tmp_path / "err"
    assert harness.measure([str(tmp_path / "none")], 60, str(out), str(err)).exit_code == 127
    assert "did not start: [Errno 2]" in err.read_text()


def test_a_command_past_its_deadline_is_killed(tmp_path):
    out = str(tmp_path / "out")
    late = harness.measure(["sleep", "30"], 0.2, out, out)
    assert late.timed_out and late.exit_code == -9 and 0.2 <= late.wall_seconds < 20


def test_the_stores_size_is_read_without_listing_it(tmp_path):
    (tmp_path / "a" / "b").mkdir(parents=True)
    (tmp_path / "a" / "one").write_bytes(b"12345")
    (tmp_path / "a" / "b" / "two").write_bytes(b"123")
    (tmp_path / "a" / "link").symlink_to(tmp_path / "a" / "one")
    (tmp_path / "a" / "loop").symlink_to(tmp_path / "a")
    assert backends.tree_size(str(tmp_path)) == (2, 8)


def test_output_parsers_read_the_engine_lines(tmp_path):
    out = tmp_path / "out"
    out.write_text(
        '{"level":"WARN","msg":"file x"}\nTYPE FORMAT SOURCE\nfile           log      /a/b.log\nfile log /a/c.log\n'
    )
    assert harness.discovered(str(out)) == 2
    out.write_text(
        "2026 WARN something\naudited 7 ledger row(s) and 2 digested row(s) from 1 digest file(s); "
        "3 source unit(s)\nok   x\nstorage: every committed object and manifest is present\n"
    )
    assert harness.audit_summary(str(out)) == {"ledger_rows": 7, "digest_rows": 2, "units": 3, "storage_ok": True}
    out.write_text(
        "scrubbed 4 of 5 committed batch(es) (5 ledger row(s), 0 digested row(s) from 0 digest file(s)); mode all\n"
    )
    assert harness.scrub_summary(str(out)) == {"checked": 4, "committed": 5}
    out.write_text("nothing\n")
    assert harness.audit_summary(str(out)) is None and harness.scrub_summary(str(out)) is None


def m(code=0, timed_out=False):
    return harness.Measured(code, 1.0, 1024, 0.5, 0.1, timed_out)


def test_judge_needs_an_idle_pass_to_find_nothing(tmp_path):
    out = tmp_path / "out"
    out.write_text("no records available for source type File\n")
    assert harness.judge("idle_pass", m(), str(out), 10, 10) == (True, "nothing new to archive")
    out.write_text("b1  state=source_committed  committed=true  records=3\n")
    ok, detail = harness.judge("idle_pass", m(), str(out), 10, 10)
    assert not ok and "found work after the archive" in detail
    out.write_text("")
    assert not harness.judge("idle_pass", m(), str(out), 10, 10)[0]


def test_judge_needs_every_file_accounted_for(tmp_path):
    out = tmp_path / "out"
    out.write_text("scrubbed 10 of 10 committed batch(es) (10 ...); mode all\n")
    assert harness.judge("scrub", m(), str(out), 10, 10)[0]
    assert not harness.judge("scrub", m(), str(out), 10, 11)[0]  # the ledger holds a row the scrub did not see
    assert not harness.judge("scrub", m(), str(out), 11, 10)[0]  # fewer batches than files
    assert harness.judge("scrub", m(code=1), str(out), 10, 10) == (False, "exit 1")
    assert not harness.judge("scrub", m(code=-9, timed_out=True), str(out), 10, 10)[0]


# ------------------------------------------------------------------ whole runs, against the stub


def test_a_clean_run_is_complete_and_draws_rows(tmp_path, vtopctl, monkeypatch):
    monkeypatch.setenv("SCALE_STUB_MODE", "ok")
    code, run_dir = run_it(tmp_path, vtopctl, tiny_plan())
    assert code == 0
    loaded = schema.load_run(run_dir)
    assert loaded["environment"]["complete"] is True
    assert loaded["environment"]["vtopctl"]["version"] == "vtopctl 0.0.0-stub"
    assert "<work>" in loaded["environment"]["engine_config"]
    assert [p["outcome"] for p in loaded["points"]] == ["ok", "ok"]
    assert [p["ledger_rows"] for p in loaded["points"]] == [3, 5]
    assert [p["store_files"] for p in loaded["points"]] == [12, 20]
    assert {(s["point"], s["step"]) for s in loaded["steps"]} == {
        (i, step) for i in (0, 1) for step in schema.STEPS_ORDER
    }
    assert all(s["outcome"] == "ok" and s["peak_rss_bytes"] > 0 for s in loaded["steps"])
    assert all(s["floor_rss_bytes"] > 0 for s in loaded["steps"])
    assert harness.check(run_dir) == 0
    assert not os.listdir(tmp_path / "work"), "the work directories are removed after the run"
    rows = report.rows_for(loaded)
    assert len(rows) == len(report.STEP_ROWS) + 2
    assert all(row.tested_up_to.startswith("5 files") for row in rows)


def test_an_engine_that_exits_early_fails_its_point_and_the_run_goes_on(tmp_path, vtopctl, monkeypatch):
    monkeypatch.setenv("SCALE_STUB_MODE", "exit-early")
    code, run_dir = run_it(tmp_path, vtopctl, tiny_plan())
    assert code == 1
    loaded = schema.load_run(run_dir)  # a failed point is still a complete run
    assert [p["outcome"] for p in loaded["points"]] == ["failed", "failed"]
    archive = [s for s in loaded["steps"] if s["step"] == "archive"]
    assert all("exited 3 before every file was committed" in s["detail"] for s in archive)
    after_archive = schema.STEPS_ORDER.index("archive")
    later = [s for s in loaded["steps"] if schema.STEPS_ORDER.index(s["step"]) > after_archive]
    assert later and all(s["outcome"] == "skipped" for s in later)
    assert os.path.isfile(os.path.join(run_dir, "logs", "point-0-archive.txt"))
    assert harness.check(run_dir) == 0


def test_an_archive_that_never_finishes_times_out(tmp_path, vtopctl, monkeypatch):
    monkeypatch.setenv("SCALE_STUB_MODE", "stall")
    code, run_dir = run_it(tmp_path, vtopctl, tiny_plan(points=((4, 256),), archive_timeout=2))
    assert code == 1
    archive = [s for s in schema.load_run(run_dir)["steps"] if s["step"] == "archive"][0]
    assert archive["outcome"] == "failed"
    assert "timed out after 2 s with 2 of 4 files committed" in archive["detail"]


@pytest.mark.parametrize(
    "mode, step",
    [
        ("scrub-short", "scrub"),
        ("audit-short", "audit_coverage"),
        ("no-storage", "audit_coverage_storage"),
        ("idle-work", "idle_pass"),
    ],
)
def test_a_check_that_misses_a_file_fails_its_step(tmp_path, vtopctl, monkeypatch, mode, step):
    monkeypatch.setenv("SCALE_STUB_MODE", mode)
    code, run_dir = run_it(tmp_path, vtopctl, tiny_plan(points=((3, 256),)))
    assert code == 1
    by_step = {s["step"]: s for s in schema.load_run(run_dir)["steps"]}
    assert by_step[step]["outcome"] == "failed"
    assert by_step["archive"]["outcome"] == "ok"
    # Only a failed archive skips the point's later steps; any other failure leaves them to run.
    assert all(s["outcome"] != "skipped" and s["wall_seconds"] is not None for s in by_step.values())


def test_a_step_that_left_a_file_unread_fails_though_it_exits_0(tmp_path, vtopctl, monkeypatch):
    # Past the limit on open files the engine logs the files it could not open and goes on: every file is committed
    # in the end, and an idle pass that read a part of them still prints `no records available`.
    monkeypatch.setenv("SCALE_STUB_MODE", "unread")
    code, run_dir = run_it(tmp_path, vtopctl, tiny_plan(points=((3, 256),)))
    assert code == 1
    loaded = schema.load_run(run_dir)
    by_step = {s["step"]: s for s in loaded["steps"]}
    assert {name for name, s in by_step.items() if s["outcome"] != "ok"} == {"archive", "idle_pass"}
    assert by_step["idle_pass"]["detail"].startswith("nothing new to archive; 1 line(s) of its stderr report a failed")
    assert "Too many open files" in by_step["archive"]["detail"]
    # The archive did commit every file, so what follows has something to measure and the sizes are known.
    assert loaded["points"][0]["ledger_rows"] == 3
    with open(os.path.join(run_dir, "logs", "point-0-idle_pass.stderr"), encoding="utf-8") as handle:
        assert "source read failed" in handle.read()


def test_the_engine_still_says_what_the_harness_looks_for():
    # Reworded in the engine, the line would no longer be found, and every step would pass again.
    with open(os.path.join(harness.REPO, "crates", "vtop-cli", "src", "engine.rs"), encoding="utf-8") as handle:
        assert f'"{harness._READ_FAILED[0].decode()}; skipping this cycle"' in handle.read()


def test_a_long_stderr_keeps_its_start_and_its_end(tmp_path):
    src, dest = tmp_path / "in", tmp_path / "logs" / "out"
    kept = harness.STDERR_KEPT_BYTES
    src.write_bytes(b"a" * kept + b"b" * 10 + b"c" * kept)
    harness.keep_stderr(str(src), str(dest))
    assert dest.read_bytes() == b"a" * kept + b"\n--- 10 bytes left out by the harness ---\n" + b"c" * kept
    src.write_bytes(b"a" * 2 * kept)
    harness.keep_stderr(str(src), str(dest))
    assert dest.read_bytes() == b"a" * 2 * kept
    # An empty one leaves no file: nothing was said.
    src.write_bytes(b"")
    harness.keep_stderr(str(src), str(tmp_path / "none"))
    assert not (tmp_path / "none").exists()


class FakeLimits:
    RLIMIT_NOFILE, RLIM_INFINITY = 7, -1

    def __init__(self, hard, ceiling=None):
        self.hard, self.ceiling, self.soft = hard, ceiling, 1024

    def getrlimit(self, _):
        return self.soft, self.hard

    def setrlimit(self, _, pair):
        if self.ceiling is not None and pair[0] > self.ceiling:
            raise ValueError("over the system's ceiling")
        self.soft, hard = pair
        assert hard == self.hard, "the hard limit is left as it is"


@pytest.mark.parametrize(
    "files, hard, ceiling, wanted, set_to",
    [
        (1_000_000, 1_048_576, None, None, 1_048_576),
        (100_000, 524_288, None, None, 524_288),  # as near as the hard limit allows
        (100_000, -1, None, None, 1_048_576),
        (5_000, -1, 10_240, None, 6_024),  # macOS: unlimited, and yet refused
        (100_000, 1_048_576, None, 1_024, 1_024),  # a low limit on purpose
        (100_000, 65_536, None, None, None),  # above the soft limit's default and still below the file count
        (100_000, 1_048_576, None, 2_000_000, None),
        (100_000, -1, 10_240, None, None),
    ],
)
def test_the_limit_on_open_files_is_above_the_file_count_or_the_run_is_refused(files, hard, ceiling, wanted, set_to):
    limits = FakeLimits(hard, ceiling)
    the_plan = tiny_plan(points=((10, 256), (files, 256)))
    if set_to is None:
        with pytest.raises(harness.Refused, match="limit on open files cannot be set to"):
            harness.set_open_files(the_plan, wanted, limits)
        assert limits.soft == 1024
    else:
        assert harness.set_open_files(the_plan, wanted, limits) == limits.soft == set_to


@pytest.mark.parametrize("wanted", [-1, 0, 63])
def test_a_limit_the_engine_cannot_start_under_is_refused(wanted):
    # -1 is also setrlimit's "unlimited".
    limits = FakeLimits(-1)
    with pytest.raises(harness.Refused, match=f"--open-files {wanted}: at least 64"):
        harness.set_open_files(tiny_plan(), wanted, limits)
    assert limits.soft == 1024


def test_the_measured_process_runs_under_the_recorded_limit(tmp_path):
    # Read by the child itself, not by the harness that set it.
    shim = tmp_path / "vtopctl"
    shim.write_text(f'#!/bin/sh\nulimit -n >> "{tmp_path}/seen"\nexec "{sys.executable}" "{STUB}" "$@"\n')
    shim.chmod(shim.stat().st_mode | stat.S_IXUSR)
    results, work = tmp_path / "results", tmp_path / "work"
    work.mkdir()
    code = harness.run(tiny_plan(points=((3, 256),)), str(shim), str(results), "scale-x", str(work), open_files=2_000)
    assert code == 0
    assert set((tmp_path / "seen").read_text().split()) == {"2000"}
    env = schema.load_run(str(results / "scale-x"))["environment"]
    assert env["host"]["open_files_limit"] == 2_000 and "low_open_files" not in env["conditions"]
    assert report.unread(env) is None


def test_a_low_limit_on_purpose_is_marked_and_the_page_would_refuse_it(tmp_path, vtopctl):
    # 1,000 is above the 3 files, and yet within what the engine needs beside them.
    results, work = tmp_path / "results", tmp_path / "work"
    work.mkdir()
    code = harness.run(tiny_plan(points=((3, 256),)), vtopctl, str(results), "scale-x", str(work), open_files=1_000)
    assert code == 0
    env = schema.load_run(str(results / "scale-x"))["environment"]
    said = "measured on purpose under 1000 open files, fewer than the 1027 the largest point may need"
    assert env["conditions"]["low_open_files"].startswith(said)
    assert report.unread(env).startswith(f"it was {said}")


def stalled_archive(tmp_path, vtopctl, timeout, files=4):
    work = tmp_path / "work"
    harness.seed(str(work / "src"), files, 256, 2)
    cfg = work / "config.yaml"
    cfg.write_text(harness.engine_config(str(work)))
    return harness.archive(
        vtopctl,
        str(cfg),
        backends.SqliteLedger(str(work / "state.db")),
        files,
        256,
        timeout,
        10,
        str(work / "run.stdout"),
        str(work / "run.stderr"),
    )


def test_the_archive_poll_never_sleeps_past_its_deadline(tmp_path, vtopctl, monkeypatch):
    monkeypatch.setenv("SCALE_STUB_MODE", "stall")
    monkeypatch.setattr(harness, "poll_seconds", lambda _files: 30.0)
    started = time.monotonic()
    measured, detail, ok = stalled_archive(tmp_path, vtopctl, timeout=1)
    assert time.monotonic() - started < 15, "slept a whole 30 s interval past a 1 s deadline"
    assert not ok and measured.timed_out
    assert "timed out after 1 s with 2 of 4 files committed" in detail


def test_a_completion_first_seen_after_the_deadline_is_a_timeout(tmp_path, vtopctl, monkeypatch):
    monkeypatch.setenv("SCALE_STUB_MODE", "ok")

    def slow_poll(_db, _file_bytes):
        time.sleep(1.5)  # a GROUP BY over a large ledger that runs past the deadline
        return 4

    monkeypatch.setattr(backends, "covered_files", slow_poll)
    measured, detail, ok = stalled_archive(tmp_path, vtopctl, timeout=1)
    assert not ok and measured.timed_out
    assert "every file committed, but first seen after the deadline" in detail


def test_check_refuses_an_incomplete_run(tmp_path, vtopctl, monkeypatch, capsys):
    monkeypatch.setenv("SCALE_STUB_MODE", "ok")
    _code, run_dir = run_it(tmp_path, vtopctl, tiny_plan())
    with open(os.path.join(run_dir, schema.STEPS)) as handle:
        kept = handle.readlines()[:-1]
    with open(os.path.join(run_dir, schema.STEPS), "w") as handle:
        handle.writelines(kept)
    assert harness.check(run_dir) == 2
    assert "has no scrub row" in capsys.readouterr().err


# ------------------------------------------------------------------ two releases on one machine (pair.py)


def test_a_pair_runs_both_releases_in_turn_and_records_every_run(tmp_path, vtopctl):
    (tmp_path / "work").mkdir()
    out = tmp_path / "out"
    argv = ["--bin", f"v1={vtopctl}", "--bin", f"v2={vtopctl}", "--work", str(tmp_path / "work"), "--out", str(out)]
    sizes = ["--files", "4", "--large", "6", "--warm-up", "2", "--keep-cache"]
    done = subprocess.run(
        [sys.executable, os.path.join(os.path.dirname(HERE), "scale", "pair.py"), *argv, *sizes],
        capture_output=True,
        text=True,
        timeout=300,
    )
    assert done.returncode == 0, done.stdout + done.stderr
    with open(out / "runs.csv", newline="") as handle:
        rows = list(csv.DictReader(handle))
    assert {row["outcome"] for row in rows} == {"ok"}
    archives = [(row["phase"], row["version"], row["files"]) for row in rows if row["step"] == "archive"]
    assert archives == [
        ("warm-up", "v1", "2"),
        ("warm-up", "v2", "2"),
        *[("pair", version, "4") for version in ("v1", "v2", "v2", "v1", "v1", "v2")],
        ("passes", "v2", "4"),
        ("large", "v1", "6"),
        ("large", "v2", "6"),
    ]
    assert len([row for row in rows if row["step"] == "idle_pass"]) == 6 * 3 + 2 * 8
    machine = json.loads((out / "machine.json").read_text())
    assert machine["order"][:2] == ["v1", "v2"]
    assert len(machine["sha256"]["v1"]) == 64
