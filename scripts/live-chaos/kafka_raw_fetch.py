#!/usr/bin/env python3
"""One Kafka Fetch v4 at offset 0 of partition 0, and what came back: `served
code=0 bytes=<n>`, `refused code=<n>`, `closed` or `no-reply`. As
kafka_raw_produce.py: `sent` on stderr once the request is in the socket."""
import socket, struct, sys, time
port, topic, wait = int(sys.argv[1]), sys.argv[2].encode(), float(sys.argv[3])
name = struct.pack(">h", len(topic)) + topic
client = b"vtop-raw-fetch"
req = struct.pack(">hhi", 1, 4, 99) + struct.pack(">h", len(client)) + client
req += struct.pack(">iiiib", -1, 100, 1, 1 << 20, 0)
req += struct.pack(">i", 1) + name + struct.pack(">iiqi", 1, 0, 0, 1 << 20)
sock = socket.create_connection(("127.0.0.1", port), timeout=wait)
sock.sendall(struct.pack(">i", len(req)) + req)
print("sent", file=sys.stderr, flush=True)
end = time.monotonic() + wait
def need(n):
    out = b""
    while len(out) < n:
        sock.settimeout(max(0.01, end - time.monotonic()))
        part = sock.recv(n - len(out))
        if not part: raise ConnectionError
        out += part
    return out
try:
    reply = need(struct.unpack(">i", need(4))[0])
except TimeoutError: print("no-reply"); sys.exit()
except OSError: print("closed"); sys.exit()
at = 4 + 4 + 4
at += 2 + struct.unpack_from(">h", reply, at)[0]
parts, index, code, hwm, stable, aborted = struct.unpack_from(">iihqqi", reply, at)
at += 30 + max(aborted, 0) * 16
size = struct.unpack_from(">i", reply, at)[0]
print(("served" if code == 0 else "refused") + " code=%d hwm=%d bytes=%d" % (code, hwm, size))
