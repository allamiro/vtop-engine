"""The teardown between two clusters of one scenario (teardown_cluster in lib.sh).

Scenarios 28, 31 and 33 run one cluster after another on the same ports. Their
nodes are not children of the scenario's shell, so `wait` does not wait for
them, and the next cluster once met a port the last one still held. Here plain
processes stand in for the nodes: one that takes a while to go after SIGKILL,
one that never goes, and a listener the pids file does not name.
"""

import os
import re
import signal
import socket
import subprocess
import tempfile
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))

PRELUDE = r"""
export CHAOS_STOP_TIMEOUT_SECONDS=3
SCENARIO=teardown-test
source "$LIB"
trap - EXIT
NODE='
import socket, sys, time
s = socket.socket()
s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
s.bind(("127.0.0.1", int(sys.argv[1])))
s.listen(1)
open(sys.argv[2], "w").close()
time.sleep(60)'
spawn() { # <port>
  python3 -c "$NODE" "$1" "$DIR/listening" > /dev/null 2> "$DIR/node.err" &
  echo $!
}
# Started inside $(...), as start_node is: not a child of this shell, so its
# `wait` does not wait for it.
node() { # <port> <pids-file>
  local pid
  pid="$(spawn "$1")"
  echo "$pid" > "$2"
}
# The stand-in says itself when it listens. addresses_in_use cannot be asked:
# it binds the port to find out, and a stand-in that binds in that moment is
# the one that fails.
await_bound() { # <address>
  local deadline=$((SECONDS + 20))
  until [[ -e "$DIR/listening" ]]; do
    if [[ $SECONDS -ge $deadline ]]; then
      echo "the stand-in does not listen on $1 after 20s: $(tail -n 1 "$DIR/node.err")" >&2
      exit 1
    fi
    sleep 0.05
  done
}
"""

# SIGKILL cannot be ignored or delayed by the process that gets it, so the
# signal itself is late: what the caller sees is a node still exiting.
LATE_KILL = r"""
kill() {
  [[ "$1" == -9 ]] || { builtin kill "$@"; return; }
  : "$( (sleep 1; builtin kill -9 "$2") > /dev/null 2>&1 & )"
}
"""


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class Teardown(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.TemporaryDirectory()
        self.addCleanup(self.dir.cleanup)
        self.pids = os.path.join(self.dir.name, "pids")
        self.port = free_port()
        self.address = f"127.0.0.1:{self.port}"
        self.addCleanup(self.kill_leftovers)

    def kill_leftovers(self):
        for name in ("pids", "other-pid"):
            path = os.path.join(self.dir.name, name)
            if os.path.exists(path):
                with open(path) as f:
                    for pid in f.read().split():
                        try:
                            os.kill(int(pid), signal.SIGKILL)
                        except ProcessLookupError:
                            pass

    def bash(self, script, **env):
        return subprocess.run(
            ["bash", "-c", PRELUDE + script],
            env={
                **os.environ,
                "LIB": os.path.join(HERE, "lib.sh"),
                "DIR": self.dir.name,
                "PIDS": self.pids,
                "PORT": str(self.port),
                "ADDRESS": self.address,
                **env,
            },
            capture_output=True,
            text=True,
            timeout=60,
        )

    def test_it_waits_for_a_node_that_is_still_exiting(self):
        out = self.bash(
            LATE_KILL
            + r"""
node "$PORT" "$PIDS"
await_bound "$ADDRESS"
teardown_cluster "$PIDS" "$ADDRESS"
# The next cluster's first node.
[[ -z "$(addresses_in_use "$ADDRESS")" ]] || { echo "Address already in use"; exit 1; }
"""
        )
        self.assertEqual(out.returncode, 0, out.stdout + out.stderr)
        with open(self.pids) as f:
            pid = f.read().strip()
        self.assertRegex(out.stdout, rf"gone \d+ ms after SIGKILL; still there at first: pid {pid} \(")
        self.assertIn(f"{self.address} is in use", out.stdout)

    def test_a_node_that_outlives_sigkill_fails_the_scenario_by_name(self):
        out = self.bash(
            r"""
node "$PORT" "$PIDS"
await_bound "$ADDRESS"
kill() { [[ "$1" == -9 ]] || builtin kill "$@"; }
teardown_cluster "$PIDS" "$ADDRESS"
echo "went on"
"""
        )
        self.assertNotEqual(out.returncode, 0)
        self.assertNotIn("went on", out.stdout)
        with open(self.pids) as f:
            pid = f.read().strip()
        self.assertRegex(out.stderr, rf"FAIL: the cluster is not gone 3s after SIGKILL.*pid {pid} \(")

    def test_a_port_something_else_holds_fails_the_scenario(self):
        out = self.bash(
            r"""
: > "$PIDS"
node "$PORT" "$DIR/other-pid"
await_bound "$ADDRESS"
teardown_cluster "$PIDS" "$ADDRESS"
echo "went on"
"""
        )
        self.assertNotEqual(out.returncode, 0)
        self.assertNotIn("went on", out.stdout)
        self.assertIn(f"{self.address} is in use", out.stderr)

    def test_a_check_that_cannot_run_is_not_a_free_port(self):
        out = self.bash(': > "$PIDS"; teardown_cluster "$PIDS" "127.0.0.1:none"; echo "went on"')
        self.assertNotEqual(out.returncode, 0)
        self.assertNotIn("went on", out.stdout)

    def test_the_addresses_are_the_ones_the_nodes_configs_listen_on(self):
        for shape, emit in (
            ("split", 'emit_meta_config "$n" 1 2 3; emit_candidate_config "$n" 1'),
            ("colocated", 'emit_colocated_candidate_config "$n"'),
        ):
            with self.subTest(shape=shape):
                out = self.bash(
                    r"""
WORKDIR="$DIR/$CHAOS_KAFKA_SHAPE"; CERTS="$WORKDIR/certs"; mkdir -p "$WORKDIR"
export CHAOS_CANDIDATE_KAFKA=1
for n in 1 2 3; do for f in $("""
                    + emit
                    + r"""); do cat "$f"; done; done > "$DIR/configs"
kafka_candidate_addrs
""",
                    CHAOS_KAFKA_SHAPE=shape,
                )
                self.assertEqual(out.returncode, 0, out.stderr)
                with open(os.path.join(self.dir.name, "configs")) as f:
                    listens = re.findall(r'listen: "([^"]+)"', f.read())
                self.assertGreater(len(listens), 0)
                self.assertEqual(sorted(out.stdout.split()), sorted(listens))


if __name__ == "__main__":
    unittest.main()
