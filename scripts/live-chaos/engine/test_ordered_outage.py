"""Unit tests for the engine sweep's ordered outage (#725): the proxy that
decides which upload fails first, and the check that the round got there.

Run: python3 -m unittest discover -s scripts/live-chaos/engine -p 'test_*.py'
"""

import http.client
import importlib.util
import json
import re
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import sweep_checks as sc

HERE = Path(__file__).resolve().parent
_spec = importlib.util.spec_from_file_location("outage_proxy", HERE / "outage-proxy.py")
proxy = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(proxy)

DIGEST = "0123456789abcdef" * 2
LOWER = f"/b/p/after_manifest_put/vtop-t-p0-20-39-{DIGEST}.raw.gz"
UPPER = f"/b/p/after_manifest_put/vtop-t-p0-40-59-{DIGEST}.raw.gz"


def failed(rng, kind="p0-"):
    return (
        "2026-12-24T00:00:00Z ERROR batch{batch_id=\"other\"}: vtop_cli::engine: batch failed "
        f"batch_id=\"vtop-20261224T000000Z-topic-9-{kind}{rng}-0a1b2c3d\" error=put_object: dispatch failure\n"
    )


def handed_back(start, field="start_offset"):
    return (
        " WARN vtop_cli::engine: batch did not reach VERIFIED; its range was handed back to the "
        f"source and will be re-read source_type=kafka start=Kafka {{ topic: \"t\", {field}: {start}, end: 9 }}\n"
    )


UPPER_FIRST_EVENTS = "passed 0-19\nheld 20-39\nheld 40-59\nrefused 40-59\nrefused 40-59\nheld 40-59\nrefused 20-39\n"
UPPER_FIRST_LOG = failed("40-59") + handed_back(40) + failed("20-39") + handed_back(20)
LOWER_FIRST_EVENTS = "held 20-39\nheld 40-59\nrefused 20-39\nheld 20-39\nrefused 40-59\n"
LOWER_FIRST_LOG = failed("20-39") + handed_back(20) + failed("40-59")


class KillPositionTest(unittest.TestCase):
    """The lower failed range is 20 to 39, and the batch before it 0 to 19."""

    def test_a_kill_after_the_lower_range_or_a_higher_one_was_committed(self):
        for end in (39, 59):
            ok, message = sc.kill_position(39, {"committed_end": end})
            self.assertTrue(ok, message)
            self.assertIn(f"through {end};", message)

    def test_a_kill_before_any_commit_from_after_the_outage(self):
        for end in (None, 19):
            ok, message = sc.kill_position(39, {"committed_end": end})
            self.assertFalse(ok, message)
            self.assertIn(f"through {end}, below 39", message)

    def test_the_command_exits_3_when_it_is_too_early_or_unread(self):
        for ledger, code in (('{"committed_end": 39}', 0), ('{"committed_end": 19}', 3), ("", 3)):
            run = subprocess.run(
                [sys.executable, str(HERE / "sweep_checks.py"), "kill-position", "39", ledger],
                capture_output=True, text=True,
            )
            self.assertEqual(run.returncode, code, run.stderr)


class OrderedFailuresTest(unittest.TestCase):
    def no(self, order, events, log, says):
        ok, message = sc.ordered_failures(order, events, log)
        self.assertFalse(ok, message)
        self.assertIn(says, message)

    def test_both_orders_are_recognised(self):
        for order, events, log in (
            ("upper_first", UPPER_FIRST_EVENTS, UPPER_FIRST_LOG),
            ("lower_first", LOWER_FIRST_EVENTS, LOWER_FIRST_LOG),
        ):
            ok, message = sc.ordered_failures(order, events, log)
            self.assertTrue(ok, message)

    def test_byte_ranges_that_touch_are_two_batches(self):
        events = "held 100-200\nheld 200-300\nrefused 200-300\nrefused 100-200\n"
        log = failed("200-300", "b") + handed_back(200, "start_byte") + failed("100-200", "b")
        ok, message = sc.ordered_failures("upper_first", events, log)
        self.assertTrue(ok, message)

    def test_one_order_is_not_taken_for_the_other(self):
        self.no("lower_first", UPPER_FIRST_EVENTS, UPPER_FIRST_LOG, "the store refused")
        self.no("upper_first", LOWER_FIRST_EVENTS, LOWER_FIRST_LOG, "the store refused")
        self.no("upper_first", UPPER_FIRST_EVENTS, LOWER_FIRST_LOG, "no 'handed back' for 40")

    def test_one_batch_in_flight_is_not_the_shape(self):
        # What a width of 1 gives: the second upload comes after the refusal.
        self.no("upper_first", "held 20-39\nrefused 20-39\nheld 40-59\nrefused 40-59\n", UPPER_FIRST_LOG, "not two")

    def test_a_second_failure_before_the_first_was_handed_back_is_not_the_shape(self):
        # Both failures settled in one pass: the bug of #891, not this one.
        log = failed("40-59") + failed("20-39") + handed_back(40)
        self.no("upper_first", UPPER_FIRST_EVENTS, log, "in that order")

    def test_nothing_refused_or_logged_is_not_the_shape(self):
        self.no("upper_first", "", UPPER_FIRST_LOG, "refused no upload")
        self.no("upper_first", UPPER_FIRST_EVENTS, "", "the engine logged no 'failed'")
        self.no("upper_first", UPPER_FIRST_EVENTS, failed("40-59") + handed_back(40), "(20, 39)")

    def test_a_start_that_only_begins_with_the_digits_is_another_one(self):
        log = failed("40-59") + handed_back(400) + failed("20-39")
        self.no("upper_first", UPPER_FIRST_EVENTS, log, "handed back")

    def test_the_cli_exits_3_without_the_shape(self):
        with tempfile.TemporaryDirectory() as d:
            events, log = Path(d) / "events", Path(d) / "log"
            log.write_text(UPPER_FIRST_LOG)
            for text, code in ((UPPER_FIRST_EVENTS, 0), ("held 20-39\n", 3), (None, 3)):
                events.unlink(missing_ok=True)
                if text is not None:
                    events.write_text(text)
                got = subprocess.run(
                    [sys.executable, HERE / "sweep_checks.py", "ordered-failures", "upper_first", events, log],
                    capture_output=True,
                    text=True,
                )
                self.assertEqual(got.returncode, code, got.stderr)


class DataRangeTest(unittest.TestCase):
    def test_reads_the_range_of_each_kind_of_object(self):
        self.assertEqual(proxy.data_range(LOWER), "20-39")
        spool = f"/b/p/vtop-host-9-_tmp_a-b3-4_log-b100-220-i77-{DIGEST}.log.gz"
        self.assertEqual(proxy.data_range(spool + "?x-id=PutObject"), "100-220")

    def test_nothing_else_is_a_data_object(self):
        for path in (
            "/b",
            "/b/?list-type=2",
            "/b/p/vtop-20261224T000000Z-t-p0-20-39-0a1b2c3d.manifest.json",
            "/b/p/vtop-20261224T000000Z-t-p0-20-39-0a1b2c3d.receipt.json",
        ):
            self.assertIsNone(proxy.data_range(path), path)

    def test_a_control_line_nobody_defined_is_an_error(self):
        self.assertEqual(proxy.decide("hold refuse=20-39", "20-39"), "refuse")
        self.assertEqual(proxy.decide("hold refuse=20-39", "120-39"), "hold")
        for line in ("", "stop", "hold refuse", "hold refuse=1-2 now"):
            with self.assertRaises(ValueError):
                proxy.decide(line, "20-39")


class OutageProxyTest(unittest.TestCase):
    """The proxy in front of a small store that keeps what it is sent."""

    def setUp(self):
        self.dir = tempfile.TemporaryDirectory()
        self.addCleanup(self.dir.cleanup)
        self.control = Path(self.dir.name) / "control"
        self.events = Path(self.dir.name) / "events"
        self.say("pass\n")
        self.events.write_text("")
        self.stored = stored = {}

        class Store(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, *_args):
                pass

            def do_PUT(self):
                stored[self.path] = self.rfile.read(int(self.headers["Content-Length"]))
                self.send_response(200)
                self.send_header("Content-Length", "0")
                self.end_headers()

        store = self.serve(Store)
        self.port = self.serve(
            proxy.make_handler(("127.0.0.1", store), str(self.control), str(self.events))
        )

    def say(self, line):
        """Replace the control line whole, as the sweep does: the proxy reads it all the time, and must not find a file
        that is emptied and not yet written."""
        new = self.control.with_suffix(".new")
        new.write_text(line)
        new.replace(self.control)

    def serve(self, handler):
        server = ThreadingHTTPServer(("127.0.0.1", 0), handler)
        server.daemon_threads = True
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        return server.server_address[1]

    def put(self, path, body=b"x" * 2000):
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=10)
        self.addCleanup(conn.close)
        conn.request("PUT", path, body)
        return conn

    def until(self, events):
        deadline = time.monotonic() + 5
        while self.events.read_text().split("\n")[:-1] != events:
            self.assertLess(time.monotonic(), deadline, self.events.read_text())
            time.sleep(0.01)

    def test_the_harness_chooses_which_upload_fails(self):
        self.say("hold\n")
        lower, upper = self.put(LOWER), None
        self.until(["held 20-39"])
        upper = self.put(UPPER)
        self.until(["held 20-39", "held 40-59"])
        self.say("hold refuse=40-59\n")
        with self.assertRaises((http.client.HTTPException, OSError)):
            upper.getresponse()
        self.until(["held 20-39", "held 40-59", "refused 40-59"])
        self.assertEqual(self.stored, {})
        self.say("pass\n")
        self.assertEqual(lower.getresponse().status, 200)
        self.assertEqual(self.stored, {LOWER: b"x" * 2000})

    def test_a_manifest_and_a_bucket_pass_during_the_outage(self):
        self.say("hold\n")
        for path in ("/b", "/b/p/vtop-t-p0-20-39-0a1b2c3d.manifest.json"):
            self.assertEqual(self.put(path).getresponse().status, 200)
        self.assertEqual(self.events.read_text(), "")

    def test_the_upload_of_a_killed_engine_is_not_sent_later(self):
        self.say("hold\n")
        self.put(LOWER).close()
        self.until(["held 20-39"])
        time.sleep(0.3)
        self.say("pass\n")
        time.sleep(0.3)
        self.assertEqual(self.stored, {})


class ChoosePointsTest(unittest.TestCase):
    """A manual run's names go to the legs that have them, and none is dropped unsaid."""

    OLD = {"name": "sqlite-kafka", "fault": "none"}
    OUTAGE = {"name": "sqlite-kafka-store-outage", "fault": "store_outage"}
    NEW = {"name": "sqlite-kafka-ordered-outage", "fault": "ordered_outage"}
    ALL = [OLD, OUTAGE, NEW]

    def choose(self, text, legs, asked=False):
        chosen, notes = sc.choose_points(text, legs, asked)
        return {leg["name"]: leg["points"] for leg in chosen}, notes

    def test_the_rounds_are_the_harness_own(self):
        kills = re.search(r"^ORDERED_KILLS=\((.*?)\)", (HERE / "run-sweep.sh").read_text(), re.S | re.M)
        self.assertEqual(kills.group(1).split(), list(sc.ROUND_KILLS))
        self.assertLessEqual(set(sc.ROUND_KILLS) - {"none", "in_outage"}, set(sc.KILL_STATE))

    def test_all_is_every_point_of_every_leg(self):
        for text in ("all", " all "):
            self.assertEqual(self.choose(text, self.ALL), ({leg["name"]: "all" for leg in self.ALL}, []))

    def test_each_leg_gets_its_own_names(self):
        chosen, notes = self.choose("upper_first-none,before_source_commit", self.ALL)
        self.assertEqual(
            chosen,
            {
                "sqlite-kafka": "before_source_commit",
                "sqlite-kafka-store-outage": "before_source_commit",
                "sqlite-kafka-ordered-outage": "upper_first-none",
            },
        )
        self.assertEqual(len(notes), 3)

    def test_a_name_an_asked_leg_leaves_out_is_said(self):
        chosen, notes = self.choose("upper_first-none,before_source_commit", [self.NEW], asked=True)
        self.assertEqual(chosen, {"sqlite-kafka-ordered-outage": "upper_first-none"})
        self.assertEqual(
            notes,
            ["sqlite-kafka-ordered-outage leaves out before_source_commit: not a point of this leg"],
        )

    def test_a_space_after_the_comma_changes_nothing(self):
        chosen, notes = self.choose("upper_first-none, lower_first-none", self.ALL)
        self.assertEqual(
            chosen, {"sqlite-kafka-ordered-outage": "upper_first-none,lower_first-none"}
        )
        self.assertEqual(
            notes,
            ["left out, for they have none of the named points: sqlite-kafka, sqlite-kafka-store-outage"],
        )

    def test_a_name_no_leg_has_is_an_error_on_every_leg(self):
        for legs in (self.ALL, [self.OLD], [self.NEW]):
            for asked in (False, True):
                for bad in ("before_sorce_commit", "upper_first-non", "upper_first-before_insert", "all", ""):
                    with self.assertRaisesRegex(ValueError, f"no leg has a point named '{bad}';"):
                        self.choose(f"upper_first-none,before_source_commit,{bad}", legs, asked)

    def test_an_asked_leg_with_nothing_to_run_is_an_error(self):
        with self.assertRaisesRegex(ValueError, "nothing to run on: sqlite-kafka$"):
            self.choose("upper_first-none", [self.OLD, self.NEW], asked=True)

    def test_the_command_prints_the_matrix_and_says_the_rest_on_stderr(self):
        def run(text, *flags):
            return subprocess.run(
                [sys.executable, HERE / "sweep_checks.py", "choose-points", text, json.dumps([self.OLD, self.NEW]), *flags],
                capture_output=True,
                text=True,
            )

        out = run("upper_first-none")
        self.assertEqual((out.returncode, json.loads(out.stdout)), (0, [{**self.NEW, "points": "upper_first-none"}]))
        self.assertTrue(out.stderr.startswith("::notice::left out"), out.stderr)
        out = run("upper_first-none", "--asked")
        self.assertEqual((out.returncode, out.stdout), (1, ""))
        self.assertTrue(out.stderr.startswith("::error::"), out.stderr)


if __name__ == "__main__":
    unittest.main()
