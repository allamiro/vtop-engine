"""What goes over the wire between a client and the broker: for each fetch
request, when it reached the broker, how long the broker held it, how long the
answer took to leave, and how long until the next request came. The delay is put
on the way to the broker, and the capture sees the packets behind it, so the
times are those at the broker. A second process parses what tcpdump wrote."""
import statistics, struct, subprocess, sys, time
name, after, length = sys.argv[1], float(sys.argv[2]), float(sys.argv[3])
path = f"/tmp/{name}.pcap"
time.sleep(after)
subprocess.run(["sudo", "timeout", str(length), "tcpdump", "-i", "docker0", "-s", "128", "-B", "65536", "-w", path, "tcp", "port", "9092"], stderr=subprocess.PIPE)
subprocess.run(["sudo", "chmod", "644", path])
data = open(path, "rb").read()
magic = struct.unpack("<I", data[:4])[0]
assert magic in (0xa1b2c3d4, 0xa1b23c4d), hex(magic)
unit = 1e-6 if magic == 0xa1b2c3d4 else 1e-9
at, flows = 24, {}
while at + 16 <= len(data):
    sec, sub, kept, full = struct.unpack("<IIII", data[at:at + 16]); p = data[at + 16:at + 16 + kept]; at += 16 + kept
    if len(p) < 54 or p[12:14] != b"\x08\x00" or p[23] != 6: continue
    head = (p[14] & 15) * 4; tcp = 14 + head
    sport, dport = struct.unpack(">HH", p[tcp:tcp + 4]); body = tcp + (p[tcp + 12] >> 4) * 4; size = full - body
    total = struct.unpack(">H", p[16:18])[0]
    if total: size = min(size, total + 14 - body)
    if size <= 0: continue
    to_broker = dport == 9092
    flows.setdefault(sport if to_broker else dport, []).append((sec + sub * unit, to_broker, size, p[body:]))
def cycles(packets):
    """Requests and answers that follow each other: one of each at a time."""
    out = []; now = None
    for t, to_broker, size, body in packets:
        if to_broker:
            if now is None or now["back"]:
                if len(body) < 6: now = None; continue
                want, key = struct.unpack(">Ih", body[:6])
                if not 0 < want < 10_000_000 or not 0 <= key < 100: now = None; continue
                now = {"key": key, "sent": t, "sent_all": t, "out": 0, "back": 0}; out.append(now)
            now["out"] += size; now["sent_all"] = t
        elif now is not None:
            if not now["back"]: now["first"] = t
            now["back"] += size; now["last"] = t
    return [c for c in out if c["back"]]
found = {f: cycles(p) for f, p in flows.items()}
fetching = {f: c for f, c in found.items() if sum(1 for x in c if x["key"] == 1) >= 10}
print(f"WIRE {name}: {len(flows)} connections, {len(fetching)} with fetches, in {length:.0f} s")
for flow, c in fetching.items():
    for x, y in zip(c, c[1:]): x["next"] = y["sent"] - x["last"]
    c = c[:-1]
    keys = {}
    for x in c: keys[x["key"]] = keys.get(x["key"], 0) + 1
    print(f"  connection {flow}: requests by kind {keys}, {sum(x['back'] for x in c) / 2**20:.1f} MiB back")
    ms = lambda v: f"{statistics.median(v) * 1000:.0f}" if v else "-"
    for what, some in (("with records", [x for x in c if x["key"] == 1 and x["back"] >= 400_000]), ("without", [x for x in c if x["key"] == 1 and x["back"] < 400_000]), ("of another kind", [x for x in c if x["key"] != 1])):
        print(f"    {what}: {len(some)}; ms, median: request came in {ms([x['sent_all'] - x['sent'] for x in some])}, held by the broker {ms([x['first'] - x['sent_all'] for x in some])}, answer left in {ms([x['last'] - x['first'] for x in some])}, next request after {ms([x['next'] for x in some])}; KiB, median: request {statistics.median([x['out'] for x in some]) / 1024 if some else 0:.0f}, answer {statistics.median([x['back'] for x in some]) / 1024 if some else 0:.0f}; together {sum(x['sent_all'] - x['sent'] + x['first'] - x['sent_all'] + x['last'] - x['first'] + x['next'] for x in some):.1f} s")
    began = c[0]["sent"]
    for x in c[:45]: print(f"      {x['sent'] - began:7.3f} kind {x['key']:2} request {x['out'] / 1024:5.0f} KiB in {(x['sent_all'] - x['sent']) * 1000:4.0f} ms, held {(x['first'] - x['sent_all']) * 1000:4.0f}, answer {x['back'] / 1024:6.0f} KiB in {(x['last'] - x['first']) * 1000:4.0f}, next after {x['next'] * 1000:4.0f}")
