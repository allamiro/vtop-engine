#!/usr/bin/env python3
"""The object store during an outage, for the engine sweep's `ordered_outage` legs (#725).

  outage-proxy.py <listen-port> <upstream-host:port> <control-file> <events-file>

It stands between the engine and MinIO. A stopped MinIO fails every upload at
once, so chance decides which of two failed batches the engine hears of first.
That order is what the legs are about, so here the harness decides it.

Only the PUT of a data object is touched; everything else is passed on. The
control file holds one line:

  pass                 every request reaches the store
  hold                 a data object's PUT gets no answer until the line changes
  hold refuse=A-B      the same, but the PUT of the object that holds range A-B
                       (as its name says it) has its connection cut, as a store
                       that went away does

Each decision appends one line to the events file:

  held A-B       a PUT arrived and waits
  refused A-B    its connection was cut
  passed A-B     it was sent on to the store

A held PUT whose engine is gone (the harness killed it) is dropped, not sent.
"""
import importlib.util
import os
import re
import select
import socket
import sys
import threading
import time
from http.server import ThreadingHTTPServer

# The forwarding itself is the disaster-recovery drills' proxy (#735).
_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", "dr-drill", "fault-proxy.py")
_spec = importlib.util.spec_from_file_location("fault_proxy", _path)
forward = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(forward)

# vtop_core::batch::build_object_name: the range token (`p<partition>-` or `b`,
# then start and end), the inode for a file, and the digest.
DATA_OBJECT = re.compile(r"-(?:p\d+-|b)(\d+)-(\d+)(?:-i\d+)?-[0-9a-f]{16,}\.[^/]*$")
POLL_SECONDS = 0.05


def data_range(path):
    """`A-B`, the range a data object's name carries, or None for any other request."""
    key = path.split("?", 1)[0]
    if key.endswith((".manifest.json", ".receipt.json")):
        return None
    found = DATA_OBJECT.search(key)
    return f"{found.group(1)}-{found.group(2)}" if found else None


def decide(line, rng):
    """What the control line says of a data object's PUT: pass, hold or refuse."""
    words = line.split()
    if words == ["pass"]:
        return "pass"
    if words and words[0] == "hold" and len(words) <= 2:
        if len(words) == 1:
            return "hold"
        if words[1].startswith("refuse="):
            return "refuse" if words[1] == f"refuse={rng}" else "hold"
    raise ValueError(f"the control line is not one this proxy knows: {line!r}")


def client_gone(connection):
    """Whether the engine closed its end (the whole request has been read)."""
    readable, _, _ = select.select([connection], [], [], 0)
    if not readable:
        return False
    try:
        return connection.recv(1, socket.MSG_PEEK) == b""
    except OSError:
        return True


def make_handler(upstream, control, events):
    lock = threading.Lock()

    def note(what, rng):
        with lock, open(events, "a") as f:
            f.write(f"{what} {rng}\n")

    def decision(rng):
        with open(control) as f:
            return decide(f.read().strip(), rng)

    # No control file for the drill's own fault: that proxy only forwards here.
    class Handler(forward.make_handler(upstream, os.devnull + "/none", os.devnull)):
        def read_body(self):
            return self.body

        def forward(self):
            self.body = super().read_body()
            return self.handle_any()

        do_GET = do_POST = do_DELETE = do_HEAD = forward

        def do_PUT(self):
            self.body = super().read_body()
            rng = data_range(self.path)
            if rng is None:
                self.handle_any()
                return
            said = decision(rng)
            if said == "hold":
                note("held", rng)
            while said == "hold":
                time.sleep(POLL_SECONDS)
                if client_gone(self.connection):
                    self.close_connection = True
                    return
                said = decision(rng)
            if said == "refuse":
                note("refused", rng)
                self.close_connection = True
                self.connection.shutdown(socket.SHUT_RDWR)
                return
            note("passed", rng)
            self.handle_any()

    return Handler


def main(argv):
    if len(argv) != 5:
        sys.stderr.write(__doc__)
        return 2
    host, _, port = argv[2].rpartition(":")
    handler = make_handler((host, int(port)), argv[3], argv[4])
    server = ThreadingHTTPServer(("127.0.0.1", int(argv[1])), handler)
    server.daemon_threads = True
    server.serve_forever()
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
