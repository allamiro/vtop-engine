"""A backlog on a few partitions: how fast is it archived, and who waits (#1370)?"""
import argparse, datetime, json, os, re, shutil, sqlite3, statistics, subprocess, threading, time
from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic
a = argparse.ArgumentParser()
a.add_argument("--name"); a.add_argument("--engine"); a.add_argument("--partitions", type=int, default=3)
a.add_argument("--max-bytes", type=int, default=32 << 20); a.add_argument("--quiet", type=int, default=0); a.add_argument("--trickle", type=int, default=0, help="records a second to one more topic"); a.add_argument("--topics", type=int, default=1); a.add_argument("--records", type=int, default=60000, help="in each partition")
a.add_argument("--max-records", type=int, default=1000); a.add_argument("--idle-ms", type=int, default=100)
a.add_argument("--outages", default=""); a.add_argument("--most", type=int, default=150); a.add_argument("--debug", action="store_true")
a = a.parse_args()
TOPICS = [f"{a.name}-{i}" for i in range(a.topics)]
QUIET = [f"{a.name}-{100 + i}" for i in range(a.quiet)]
SMALL = [f"{a.name}-200"] if a.trickle else []
KEYS = [f"{i}/{p}" for i in range(a.topics) for p in range(a.partitions)]
SERVER = {"bootstrap.servers": "localhost:9092"}
admin = AdminClient(SERVER)
for f in admin.create_topics([NewTopic(t, num_partitions=a.partitions, replication_factor=1) for t in TOPICS + QUIET + SMALL]).values(): f.result(60)
time.sleep(2)
lost, pool = [], [os.urandom(382).hex().encode() + b"x" * 260 for _ in range(1000)]
producer = Producer({**SERVER, "batch.size": 65536, "linger.ms": 5, "queue.buffering.max.messages": 1000000})
for i in range(a.records):
    for topic, p in ((t, p) for t in TOPICS for p in range(a.partitions)):
        while True:
            try: producer.produce(topic, pool[i % 1000], partition=p, on_delivery=lambda e, m: lost.append(str(e)) if e else None); break
            except BufferError: producer.poll(0.05)
    if i % 1000 == 0: producer.poll(0)
producer.flush(120); assert not lost, lost[:3]
root = f"/mnt/{a.name}"
subprocess.run(["sudo", "rm", "-rf", root]); subprocess.run(["sudo", "install", "-d", "-o", os.environ["USER"], root], check=True)
open(f"{root}/config.yaml", "w").write(f"""engine:
  name: {a.name}
  state_store: 'sqlite://{root}/state.db'
  work_dir: '{root}/work'
batching: {{max_records: {a.max_records}, idle_poll_interval_ms: {a.idle_ms}, max_bytes: {a.max_bytes}, max_concurrent_batches: 8, max_batch_age_seconds: 60}}
compression: {{type: gzip, level: 6}}
checksum: {{algorithm: sha256}}
sources:
  kafka:
    enabled: true
    bootstrap_servers: ['localhost:9092']
    consumer_group: {a.name}
    topic_include_regex: '^{a.name}-[0-9]+$'
    topic_exclude_regex: '^__.*'
    auto_offset_reset: earliest
    enable_auto_commit: false
upload:
  backend: localfs
  bucket: telemetry-data
  local_path: '{root}/store'
partitioning: {{}}
""")
def sent():
    out = subprocess.run(["docker", "exec", os.environ["KAFKA_BROKER_NAME"], "cat", "/sys/class/net/eth0/statistics/tx_bytes"], capture_output=True, text=True).stdout
    return int(out.strip() or 0) / 2**20
env = {**os.environ, "RUST_LOG": "info", "VTOP_SCRATCH_STORE_FAILS": a.outages}
if a.debug: env.update(RUST_LOG="info,librdkafka=debug,rdkafka=debug", VTOP_SCRATCH_KAFKA="debug=fetch;topic;queue")
before = sent(); began = time.time()
stop, wrote = threading.Event(), []
def trickle():
    small = Producer(SERVER)
    while not stop.wait(1 / a.trickle):
        small.produce(SMALL[0], b"y" * 1024, partition=0); small.poll(0); wrote.append(time.time())
    small.flush(30)
if a.trickle: threading.Thread(target=trickle, daemon=True).start()
log = open(f"{root}/engine.log", "w")
engine = subprocess.Popen([a.engine, "run", "--config", f"{root}/config.yaml"], stdout=log, stderr=log, env=env)
def ledger():
    try: db = sqlite3.connect(f"file:{root}/state.db?mode=ro", uri=True, timeout=30)
    except sqlite3.Error: return []
    try: return [(json.loads(s), json.loads(e), n, datetime.datetime.fromisoformat(at.replace("Z", "+00:00")).timestamp()) for s, e, n, at in db.execute("select progress_start_json, progress_end_json, record_count, updated_at from batches where state='source_committed'")]
    except sqlite3.Error: return []
    finally: db.close()
def read():
    """(time, took, {partition: records}) for each pass."""
    out = []
    for l in open(f"{root}/engine.log", errors="replace"):
        if l.startswith("SCRATCH pass "):
            _, _, at, took, *gave = l.split()
            out.append((int(at[6:]) / 1000, int(took[8:]), {g.rsplit(":", 1)[0].rsplit("-", 1)[1]: int(g.rsplit(":", 1)[1]) for g in gave}))
    return out
while time.time() - began < a.most:
    time.sleep(1)
    assert engine.poll() is None, open(f"{root}/engine.log").read()[-3000:]
    if sum(r[2] for r in ledger()) >= a.records * len(KEYS) * 0.98: break
ended = time.time(); stop.set(); used = sent() - before
hwm = int(re.search(r"VmHWM:\s+(\d+)", open(f"/proc/{engine.pid}/status").read()).group(1)) / 1024
engine.terminate(); engine.wait(60); log.close()
rows, passes = [r for r in ledger() if r[3] <= ended and r[0]["topic"] not in SMALL], [p for p in read() if p[0] <= ended]
key = lambda m: f'{m["topic"].rsplit("-", 1)[1]}/{m["partition"]}'
archived = {k: sum(r[2] for r in rows if key(r[0]) == k) for k in KEYS}
# Up to the last pass that gave something: nothing is written meanwhile.
some = [i for i, p in enumerate(passes) if p[2]]
busy = passes[some[0]:some[-1] + 1]
if a.outages:
    # The time after the last outage only: the catching up.
    last = began + max(int(o.split("-")[1]) for o in a.outages.split(","))
    busy = [p for p in busy if p[0] >= last] or busy
length = busy[-1][0] - busy[0][0] or 1
gave = [p for p in busy if p[2]]
gaps = [y[0] - x[0] for x, y in zip(gave, gave[1:])] or [0]
waits = {}
for q in KEYS:
    mine = [p[0] for p in busy if p[2].get(q)]
    # Up to its last record, if it was read to its end.
    done = sum(p[2].get(q, 0) for p in passes) >= a.records
    at = [busy[0][0]] + mine + ([] if done and mine else [busy[-1][0]])
    waits[q] = max((y - x for x, y in zip(at, at[1:])), default=0)
objects = [r for r in rows if busy[0][0] <= r[3] <= busy[-1][0]]
mib = sum(r[2] for r in rows) / 1024
print(f"RESULT {a.name}: {length:.0f} s of backlog; {len(objects) / length:.2f} objects/s, {sum(r[2] for r in objects) / length:.0f} records/s; passes {len(busy)}, empty {sum(not p[2] for p in busy) / len(busy):.0%}; between productive passes median {statistics.median(gaps):.2f} s, longest {max(gaps):.2f} s; longest wait of each partition {({p: round(w, 1) for p, w in waits.items()})} s; archived of each {archived} of {a.records}; broker sent {used:.0f} MiB for {mib:.0f} MiB; peak RSS {hwm:.0f} MiB")
# What each topic had when the first of them was read to its end, and each 5 s before.
total = {str(i): 0 for i in range(a.topics)}; shares, step = [], 5
for p in busy:
    while a.topics > 1 and p[0] - busy[0][0] >= step: shares.append(f"{step}s " + "/".join(str(n) for n in total.values())); step += 5
    for q, n in p[2].items():
        if q.split("/")[0] in total: total[q.split("/")[0]] += n
    if max(total.values()) >= a.records * a.partitions * 0.98: break
if a.topics > 1: print(f"  SHARES {a.name}: when the first was through, after {p[0] - busy[0][0]:.0f} s: " + "/".join(str(n) for n in total.values()) + "; before: " + ", ".join(shares))
if a.trickle:
    # The nth record waited from when it was written until the pass that gave it.
    waited, n = [], 0
    for p in passes:
        for _ in range(p[2].get("200/0", 0)):
            if n < len(wrote): waited.append(p[0] - wrote[n])
            n += 1
    waited = waited or [0]
    print(f"  TRICKLE {a.name}: {n} of {len(wrote)} read; a record waited {statistics.median(waited):.1f} s in the middle, {max(waited):.1f} s at most; oldest unread at the end {ended - wrote[n] if n < len(wrote) else 0:.1f} s")
last, missing, twice = {}, 0, 0
for s, e, *_ in sorted(rows, key=lambda r: (key(r[0]), r[0]["start_offset"])):
    p = key(s); at = last.get(p, 0)
    missing += max(0, s["start_offset"] - at); twice += max(0, at - s["start_offset"]); last[p] = max(at, e["end_offset"] + 1)
print(f"  CHECK {a.name}: missing below the last archived record {missing}, archived twice {twice}; stall lines {sum('after stall' in l for l in open(f'{root}/engine.log', errors='replace'))}")
print("  passes (s after the start, partition:records) " + " ".join(f"{p[0] - began:.1f}[" + ",".join(f"{q}:{n}" for q, n in sorted(p[2].items())) + "]" for p in passes[20:60]))
if a.debug:
    lines = open(f"{root}/engine.log", errors="replace").read().splitlines()
    print(f"  {sum('librdkafka' in l for l in lines)} lines of the client")
    at = [i for i, l in enumerate(lines) if l.startswith("SCRATCH pass")]
    for l in lines[at[30]:at[38]] if len(at) > 38 else lines[-200:]: print("   ", l[:260])
os.makedirs("/tmp/figures", exist_ok=True); shutil.copy(f"{root}/engine.log", f"/tmp/figures/{a.name}.log")
subprocess.run(["gzip", "-f", f"/tmp/figures/{a.name}.log"])
for f in admin.delete_topics(TOPICS + QUIET + SMALL).values(): f.result(60)
shutil.rmtree(root, ignore_errors=True)
assert not missing
