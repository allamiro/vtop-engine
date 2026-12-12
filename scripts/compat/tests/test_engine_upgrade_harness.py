"""Tests for the engine swap's harness, scripts/live-chaos/engine/run-upgrade.sh
(#743, row C4 of the 1.0 release gate), that need no engine, broker or store.

- The PostgreSQL in-flight poller, the Python the script runs, is run against
  a stand-in for `docker exec ... psql`. It kills only a frozen engine whose
  ledger still shows a sealed batch once no other session is mid-statement.
  It fails closed (exit 2) when sessions stay active, the answer is not a
  count, or psql goes away. Each other outcome has its own exit code: 1 no
  batch in flight, 3 the engine already gone, 4 any other fault. The SQLite
  poller uses the same codes.
- The read after the kill counts a sealed batch only. A BATCHING row is the
  next window, read while the killed batch was in flight, not the batch the
  kill left.
- A PostgreSQL run refuses more than one release (only N-1 shares a
  PostgreSQL ledger with this build) and a run with no container.

Run with: python3 -m unittest discover -s scripts/compat/tests -p 'test_engine_upgrade_harness.py'
"""

import json
import os
import pathlib
import re
import signal
import subprocess
import sys
import tempfile
import textwrap
import time
import unittest

ROOT = pathlib.Path(__file__).resolve().parents[3]
SCRIPT = ROOT / "scripts/live-chaos/engine/run-upgrade.sh"
CHECKS = ROOT / "scripts/live-chaos/engine"


def heredoc(name: str) -> str:
    """The Python the script assigns to NAME with $(cat <<'PY' ... PY)."""
    text = SCRIPT.read_text()
    match = re.search(
        rf'^{name}="\$\(cat <<\'PY\'\n(.*?)\nPY\n\)"$', text, re.S | re.M
    )
    if not match:
        raise AssertionError(f"run-upgrade.sh assigns no {name} heredoc")
    return match.group(1)


# The stand-in for `docker exec -i ... psql`: one line in, one line out. Its
# answers come from FAKE_MODE; in-flight queries count from 1.
FAKE_DOCKER = textwrap.dedent(
    """\
    #!/usr/bin/env python3
    import os, sys
    mode = os.environ["FAKE_MODE"]
    if mode == "dies":
        sys.exit(3)
    n = 0
    for line in sys.stdin:
        if "pg_stat_activity" in line:
            print({"busy": "1", "garbage": "x"}.get(mode, "0"), flush=True)
            continue
        n += 1
        if mode == "never":
            print("", flush=True)
        elif mode == "commits-meanwhile":
            print("verified" if n == 1 else "", flush=True)
        else:
            print("sealed", flush=True)
    """
)


def process_state(pid: int) -> str:
    out = subprocess.run(
        ["ps", "-o", "stat=", "-p", str(pid)], capture_output=True, text=True
    )
    return out.stdout.strip()


class Poller(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        bin_dir = pathlib.Path(self.tmp.name) / "bin"
        bin_dir.mkdir()
        docker = bin_dir / "docker"
        docker.write_text(FAKE_DOCKER)
        docker.chmod(0o755)
        self.path = f"{bin_dir}{os.pathsep}{os.environ.get('PATH', '')}"
        self.target = subprocess.Popen(["sleep", "60"])
        self.addCleanup(self.reap)

    def reap(self):
        if self.target.poll() is None:
            self.target.kill()
        self.target.wait()

    def run_pg(self, mode: str, timeout: float = 2, pid=None, checks=CHECKS):
        pid = self.target.pid if pid is None else pid
        env = dict(os.environ, PATH=self.path, FAKE_MODE=mode)
        return subprocess.run(
            [sys.executable, "-c", heredoc("KILL_IN_FLIGHT_PG_PY"),
             str(pid), "container", "vtop", "db", str(timeout), str(checks)],
            env=env, capture_output=True, text=True, timeout=60,
        )

    def assert_running(self):
        time.sleep(0.05)
        self.assertIsNone(self.target.poll(), "the target was killed")
        self.assertNotIn("T", process_state(self.target.pid), "the target was left stopped")

    def test_a_sealed_batch_on_a_settled_ledger_is_killed(self):
        out = self.run_pg("ok")
        self.assertEqual(out.returncode, 0, out.stderr)
        self.assertEqual(out.stdout.strip(), "sealed")
        self.assertEqual(self.target.wait(timeout=10), -signal.SIGKILL)

    def test_sessions_still_active_fail_closed_and_release_the_engine(self):
        started = time.monotonic()
        out = self.run_pg("busy")
        self.assertEqual(out.returncode, 2, out.stderr)
        self.assertIn("still active", out.stderr)
        self.assertGreaterEqual(time.monotonic() - started, 2, "the settle wait is about 2 s")
        self.assert_running()

    def test_an_unreadable_activity_count_fails_closed(self):
        out = self.run_pg("garbage")
        self.assertEqual(out.returncode, 2, out.stderr)
        self.assertIn("not a count", out.stderr)
        self.assert_running()

    def test_a_batch_that_commits_before_the_re_read_is_not_killed(self):
        out = self.run_pg("commits-meanwhile", timeout=1)
        self.assertEqual(out.returncode, 1, out.stderr)
        self.assertIn("no batch was in flight", out.stderr)
        self.assert_running()

    def test_no_batch_in_flight_is_exit_1(self):
        out = self.run_pg("never", timeout=1)
        self.assertEqual(out.returncode, 1, out.stderr)
        self.assert_running()

    def test_psql_going_away_is_exit_2(self):
        out = self.run_pg("dies")
        self.assertEqual(out.returncode, 2, out.stderr)
        self.assertIn("psql exited with status 3", out.stderr)

    def test_an_engine_already_gone_is_exit_3(self):
        gone = subprocess.Popen(["true"])
        gone.wait()
        out = self.run_pg("ok", pid=gone.pid)
        self.assertEqual(out.returncode, 3, out.stderr)
        self.assertIn("had already exited", out.stderr)

    def test_a_fault_of_the_poller_is_exit_4_not_no_batch(self):
        out = self.run_pg("ok", checks="/nonexistent")
        self.assertEqual(out.returncode, 4, out.stderr)
        self.assertIn("ModuleNotFoundError", out.stderr)

    def test_the_sqlite_poller_uses_the_same_codes(self):
        db = pathlib.Path(self.tmp.name) / "state.db"
        import sqlite3

        conn = sqlite3.connect(db)
        conn.execute("CREATE TABLE batches (state TEXT)")
        conn.execute("INSERT INTO batches VALUES ('sealed')")
        conn.commit()
        conn.close()
        code = heredoc("KILL_IN_FLIGHT_PY")

        def run(pid, checks=CHECKS):
            return subprocess.run(
                [sys.executable, "-c", code, str(pid), str(db), "2", str(checks)],
                capture_output=True, text=True, timeout=60,
            )

        gone = subprocess.Popen(["true"])
        gone.wait()
        self.assertEqual(run(gone.pid).returncode, 3)
        self.assertEqual(run(self.target.pid, checks="/nonexistent").returncode, 4)
        out = run(self.target.pid)
        self.assertEqual(out.returncode, 0, out.stderr)
        self.assertEqual(self.target.wait(timeout=10), -signal.SIGKILL)


class ReadAfterTheKill(unittest.TestCase):
    """The pipeline stage that names the batch the kill left in flight."""

    def sealed_states(self, rows: list[dict]) -> str:
        text = SCRIPT.read_text()
        match = re.search(
            r"""in_flight="\$\(ledger_json 2> "\$DIR/ledger-query\.err" \\\n\s*\| python3 -c '([^']*)' "\$SCRIPT_DIR/engine"\)""",
            text,
        )
        self.assertIsNotNone(match, "the read after the kill is not where the test expects it")
        summary = subprocess.run(
            [sys.executable, str(CHECKS / "sweep_checks.py"), "ledger", "--rows-json",
             "kafka", "t", "0", "g"],
            input=json.dumps(rows), capture_output=True, text=True, check=True,
        ).stdout
        return subprocess.run(
            [sys.executable, "-c", match.group(1), str(CHECKS)],
            input=summary, capture_output=True, text=True, check=True,
        ).stdout.strip()

    @staticmethod
    def row(batch: str, state: str, end: int) -> dict:
        return {
            "batch_id": batch,
            "state": state,
            "progress_end_json": json.dumps(
                {"source_type": "kafka", "topic": "t", "partition": 0,
                 "consumer_group": "g", "end_offset": end}
            ),
            "verification_class": None,
            "object_uri": None,
            "manifest_uri": None,
            "created_at": f"2026-12-11T00:00:0{end % 10}Z",
        }

    def test_a_batching_row_alone_is_not_a_batch_in_flight(self):
        rows = [self.row("a", "source_committed", 49), self.row("b", "batching", 99)]
        self.assertEqual(self.sealed_states(rows), "")

    def test_a_sealed_row_is(self):
        rows = [self.row("a", "checksummed", 49), self.row("b", "batching", 99)]
        self.assertEqual(self.sealed_states(rows), "CHECKSUMMED")


class PostgresRunRefusals(unittest.TestCase):
    def run_script(self, **env) -> subprocess.CompletedProcess:
        full = dict(os.environ, ENGINE_UPGRADE_BACKEND="postgres", **env)
        return subprocess.run(
            ["bash", str(SCRIPT)], env=full, capture_output=True, text=True, timeout=60
        )

    def test_more_than_one_release_is_refused(self):
        out = self.run_script(
            ENGINE_UPGRADE_PG_CONTAINER="pg", ENGINE_UPGRADE_FROM="/bin/a /bin/b"
        )
        self.assertNotEqual(out.returncode, 0)
        self.assertIn("swaps from one release", out.stderr)

    def test_no_container_is_refused(self):
        out = self.run_script(ENGINE_UPGRADE_FROM="/bin/a")
        self.assertNotEqual(out.returncode, 0)
        self.assertIn("needs ENGINE_UPGRADE_PG_CONTAINER", out.stderr)


if __name__ == "__main__":
    unittest.main()
