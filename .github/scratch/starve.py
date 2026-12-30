"""One backlog that never ends for any partition: who is served, and how long does
the one that waits longest wait? The limit is in the design page, fixed before."""
import argparse, datetime, json, os, random, re, shutil, sqlite3, statistics, string, subprocess, time
from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic
a = argparse.ArgumentParser()
a.add_argument("--name"); a.add_argument("--engine"); a.add_argument("--kind", choices=["topics", "one-topic", "busy-quiet", "two-busy", "inflow"])
a.add_argument("--answer-mib", type=int); a.add_argument("--no-stall-check", action="store_true"); a.add_argument("--most", type=int, default=900)
a.add_argument("--record", type=int, default=1024); a.add_argument("--keep", type=int, default=32 * 1024); a.add_argument("--max-bytes", type=int, default=32 << 20); a.add_argument("--n", type=int, default=60); a.add_argument("--least", type=int, default=330); a.add_argument("--age", type=int, default=30)
a = a.parse_args()
N, AGE, KEEP, RECORD, STORE_MS, LEAST, MOST, READ_BY = a.n, a.age, a.keep, a.record, 500, a.least, a.most, 300
if a.kind == "topics":
    parts = [(f"{a.name}-{i:03}", 0) for i in range(N)]; quiet = [parts[0], parts[N // 2], parts[-1]]
elif a.kind == "one-topic":
    parts = [(a.name, i) for i in range(N)]; quiet = []
else:
    small = 1 if a.kind == "busy-quiet" else 3
    parts = [(f"{a.name}-000", i) for i in range(N - small)] + [(f"{a.name}-001", i) for i in range(small)]
    quiet = parts[-1:] if a.kind == "busy-quiet" else []
small = parts[-3:] if a.kind == "inflow" else []
STEPS, STEP = [1, 2, 4, 8, 16], 80
if small: LEAST = MOST = len(STEPS) * STEP
chunks = {p: [] for p in small}
place = {p: i for i, p in enumerate(parts)}
SERVER = {"bootstrap.servers": "localhost:9092"}
admin = AdminClient(SERVER)
made = admin.create_topics([NewTopic(t, num_partitions=sum(1 for p in parts if p[0] == t), replication_factor=1) for t in sorted({t for t, _ in parts})])
for f in made.values(): f.result(60)
time.sleep(2)
random.seed(1)
pool = ["".join(random.choices(string.ascii_uppercase, k=RECORD)).encode() for _ in range(2000)]
lost = []
producer = Producer({**SERVER, "batch.size": 65536, "linger.ms": 5, "queue.buffering.max.kbytes": 262144, "queue.buffering.max.messages": 1000000})
written, asked = dict.fromkeys(parts, 0), {p: [] for p in quiet}
def write(p, n):
    for _ in range(n):
        while True:
            try: producer.produce(p[0], pool[written[p] % len(pool)], partition=p[1], on_delivery=lambda e, m: lost.append(str(e)) if e else None); break
            except BufferError: producer.poll(0.05)
        written[p] += 1
    producer.poll(0)
for p in parts:
    if p not in quiet and p not in small: write(p, KEEP)
producer.flush(120)
assert not lost, lost[:3]
root = f"/mnt/{a.name}"
subprocess.run(["sudo", "rm", "-rf", root]); subprocess.run(["sudo", "install", "-d", "-o", os.environ["USER"], root], check=True)
open(f"{root}/config.yaml", "w").write(f"""engine:
  name: {a.name}
  state_store: 'sqlite://{root}/state.db'
  work_dir: '{root}/work'
batching: {{max_bytes: {a.max_bytes}, max_concurrent_batches: 4, max_batch_age_seconds: {AGE}}}
compression: {{type: zstd, level: 3}}
checksum: {{algorithm: sha256}}
sources:
  kafka:
    enabled: true
    bootstrap_servers: ['localhost:9092']
    consumer_group: {a.name}
    topic_include_regex: '^{a.name}(-[0-9]+)?$'
    topic_exclude_regex: '^__.*'
    auto_offset_reset: earliest
    enable_auto_commit: false
upload:
  backend: localfs
  bucket: telemetry-data
  local_path: '{root}/store'
partitioning: {{}}
""")
unit = f"vtop-{a.name}"
more = ["-E", "VTOP_SCRATCH_NO_STALL=1"] if a.no_stall_check else []
subprocess.run(["sudo", "systemd-run", f"--unit={unit}", "--slice=system.slice", f"--uid={os.getuid()}", "-p", "MemoryMax=8000M", "-p", "MemorySwapMax=0", "-p", "CPUAccounting=yes",
  "-p", f"StandardOutput=file:{root}/engine.log", "-p", f"StandardError=file:{root}/engine.log", "-E", "RUST_LOG=info",
  "-E", f"VTOP_SCRATCH_KAFKA=fetch.max.bytes={a.answer_mib << 20}", "-E", f"VTOP_SCRATCH_STORE_MS={STORE_MS}", *more, a.engine, "run", "--config", f"{root}/config.yaml"], check=True)
began = time.time(); hwm = 0; result = "ran to its end"; archived = {}
show = lambda prop: subprocess.run(["systemctl", "show", "-p", prop, "--value", unit], capture_output=True, text=True).stdout.strip()
when = lambda s: datetime.datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp()
def ledger():
    db = sqlite3.connect(f"file:{root}/state.db?mode=ro", uri=True, timeout=30)
    try: return [((s["topic"], s["partition"]), when(at), n, s["start_offset"], size) for s, at, n, size in
                 ((json.loads(s), at, n, size) for s, at, n, size in db.execute("select progress_start_json, updated_at, record_count, object_size_bytes from batches where state='source_committed'"))]
    finally: db.close()
def sent():
    """Bytes the broker's container has sent so far, to any client."""
    out = subprocess.run(["docker", "exec", os.environ["KAFKA_BROKER_NAME"], "cat", "/sys/class/net/eth0/statistics/tx_bytes"], capture_output=True, text=True).stdout
    return int(out.strip() or 0) / 2**20
def limit(rate): return 2 * N * a.answer_mib / rate + AGE if rate else float("inf")
sent_before = sent()
while True:
    t = time.time() - began
    pid = show("MainPID")
    if pid in ("0", ""): result = "ENDED: " + show("Result"); break
    try: hwm = max(hwm, int(re.search(r"VmHWM:\s+(\d+)", open(f"/proc/{pid}/status").read()).group(1)))
    except Exception: pass
    try: rows = ledger()
    except sqlite3.Error as e: print("ledger:", e); rows = []
    if rows:
        archived = {}
        for p, _, n, _, _ in rows: archived[p] = archived.get(p, 0) + n
    rate = sum(archived.values()) * RECORD / 2**20 / t if t > 5 else 0
    if t >= MOST or (t >= LEAST and t >= 1.3 * limit(rate)): break
    for p in parts:
        if p in chunks:
            # The inflow so far, in records: whole steps, and the part of this one.
            due = sum(rate * max(0, min(STEP, t - i * STEP)) for i, rate in enumerate(STEPS)) * 2**20 / RECORD / len(small)
            if due > written[p]: write(p, int(due) - written[p]); chunks[p].append((written[p], time.time()))
        elif p in asked: asked[p].append(time.time()); write(p, 1)
        else: write(p, max(0, KEEP - written[p] + archived.get(p, 0)))
    time.sleep(max(0, 1 - (time.time() - began - t)))
ended = time.time(); took = ended - began
fetched = sent() - sent_before
cpu = int(show("CPUUsageNSec")) / 1e9
producer.flush(60)
rows = [r for r in ledger() if r[1] <= ended]
subprocess.run(["sudo", "systemctl", "stop", unit]); subprocess.run(["sudo", "systemctl", "reset-failed", unit], stderr=subprocess.DEVNULL)
log = open(f"{root}/engine.log").read().splitlines()
mib = sum(r[2] for r in rows) * RECORD / 2**20; rate = mib / took; most = limit(rate)
def longest(times): at = [began] + sorted(times) + [ended]; return max(y - x for x, y in zip(at, at[1:]))
taken = sum(int(l.split()[3][5:]) for l in log if l.startswith("SCRATCH served")) * RECORD / 2**20
commits, turns, order = {p: [] for p in parts}, {p: [] for p in parts}, []
for p, at, *_ in rows: commits[p].append(at)
for l in log:
    if l.startswith("SCRATCH served"):
        _, _, at, _, *served = l.split()
        for s in served:
            t, p = s.rsplit("/", 1); turns[t, int(p)].append(int(at[6:]) / 1000); order.append(place[t, int(p)])
gap = {p: longest(commits[p]) for p in parts}; read_gap = {p: longest(turns[p]) for p in parts}
over = [place[p] for p in parts if gap[p] > most]; never = [place[p] for p in parts if not commits[p]]; unread = [place[p] for p in parts if not turns[p]]
stalls = [l for l in log if "re-assigned after stall" in l]
sizes = [r[4] or 0 for r in rows]
verdict = "engine ended" if result != "ran to its end" else "BREAKS the limit" if over else "undecided, it ended before its limit" if took < most else "keeps the limit"
print(f"RESULT {a.name}: {verdict}; {result} after {took:.0f} s; {mib:.0f} MiB archived, {rate:.1f} MiB/s; a round {N * a.answer_mib} MiB or {N * a.answer_mib / rate if rate else 0:.0f} s; limit {most:.0f} s")
print(f"  over the limit {len(over)}: {over}\n  never committed {len(never)}: {never}\n  never read {len(unread)}: {unread}")
print(f"  longest time without a commit: median {statistics.median(gap.values()):.0f} s, worst {max(gap.values()):.0f} s; without a turn in the client: median {statistics.median(read_gap.values()):.0f} s, worst {max(read_gap.values()):.0f} s")
print(f"  the broker sent {fetched:.0f} MiB, the engine took in {taken:.0f} MiB: {fetched - taken:.0f} MiB more were sent, {(fetched / taken - 1) * 100 if taken else 0:.0f} %")
print(f"  lines of the stall check {len(stalls)}; peak RSS {hwm / 1024:.0f} MiB; {len(rows)} objects, median {statistics.median(sizes) / 1024 if sizes else 0:.0f} KiB as stored; not delivered by the producer {len(lost)}")
print("  place:first commit s/longest gap s/turns/MiB  " + " ".join(f"{place[p]}:{min(commits[p]) - began if commits[p] else -1:.0f}/{gap[p]:.0f}/{len(turns[p])}/{sum(r[2] for r in rows if r[0] == p) / 1024:.0f}" for p in parts))
first_read = {p: min(turns[p]) - began if turns[p] else float("inf") for p in parts}
late = [place[p] for p in parts if first_read[p] > READ_BY]
listed = [int(l.split("us=")[1]) / 1000 for l in log if l.startswith("SCRATCH listed")]
passes = sum(1 for l in log if l.startswith("SCRATCH served"))
print(f"  LINES: over the limit {len(over)}{' (undecided)' if took < most else ''}; not read in the first {READ_BY} s {len(late)}: {late}, the last first read after {max(first_read.values()):.0f} s; sent / archived {fetched / mib if mib else 0:.2f}")
print(f"  COST: {cpu:.1f} s of CPU, {cpu / mib * 1024 if mib else 0:.2f} s per GiB archived; {passes} passes with records; {len(listed)} listings, median {statistics.median(listed) if listed else 0:.1f} ms, together {sum(listed) / 1000:.1f} s of {took:.0f} s")
for t in sorted({t for t, _ in parts}) if a.kind in ("busy-quiet", "two-busy", "inflow") else []:
    of = sum(r[2] for r in rows if r[0][0] == t) * RECORD / 2**20
    print(f"  TOPIC {t}: {sum(1 for p in parts if p[0] == t)} partitions, {of:.0f} MiB, {of / took:.2f} MiB/s")
positions = {p: [] for p in small}
for l in log:
    if small and l.startswith("SCRATCH read"):
        _, _, at, *read = l.split()
        for one in read:
            where, end = one.rsplit(":", 1); t, p = where.rsplit("/", 1)
            if (t, int(p)) in positions: positions[t, int(p)].append((int(at[6:]) / 1000, int(end)))
def unread(p, at):
    """Records written and not read at that time, and the age of the oldest."""
    there = max((end for end, when_ in chunks[p] if when_ <= at), default=0)
    read = max((end for when_, end in positions[p] if when_ <= at), default=0)
    first = next((when_ for end, when_ in chunks[p] if end > read), at)
    return max(0, there - read), max(0, at - first) if there > read else 0
for i, rate_ in enumerate(STEPS if small else []):
    middle, end = began + (i + 0.5) * STEP, min(ended, began + (i + 1) * STEP)
    half, last = max(unread(p, middle)[1] for p in small), max(unread(p, end)[1] for p in small)
    behind = sum(unread(p, end)[0] for p in small) * RECORD / 2**20
    print(f"  INFLOW {rate_} MiB/s: {'FALLS BEHIND' if last - half > 10 else 'keeps up'}; oldest unread record {half:.0f} s old in the middle, {last:.0f} s at the end; {behind:.0f} MiB unread at the end")
print("  first 300 turns: " + " ".join(map(str, order[:300])))
print("  last 200 turns: " + " ".join(map(str, order[-200:])))
for p in quiet:
    done = {}
    for q, at, n, first, _ in rows:
        if q == p:
            for o in range(first, min(first + n, len(asked[p]))): done[o] = at - asked[p][o]
    waiting = [ended - w for o, w in enumerate(asked[p]) if o not in done]
    print(f"  quiet {place[p]}: {len(asked[p])} written, write to commit longest {max(done.values(), default=0):.0f} s, still waiting {len(waiting)}, the oldest for {max(waiting, default=0):.0f} s")
for l in stalls[:3]: print("  " + l[:400])
os.makedirs("/tmp/figures", exist_ok=True)
open(f"/tmp/figures/{a.name}.log", "w").write("\n".join(l for l in log if l.startswith("SCRATCH") or " WARN " in l or " ERROR " in l))
for f in admin.delete_topics(sorted({t for t, _ in parts})).values(): f.result(60)
shutil.rmtree(root, ignore_errors=True)
subprocess.run(["df", "-h", "/", "/mnt"])
