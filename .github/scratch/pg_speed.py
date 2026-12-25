"""Scratch: the two cursor queries on PostgreSQL at its default settings, with
100,000 files and 200,000 superseded ranges. usage: pg_speed.py IMAGE"""
import json, subprocess, sys, time
sys.path.insert(0, ".github/scratch")
from cursor_sql import queries
image = sys.argv[1]
name = "speed" + str(int(time.time()))
def sh(*a, **k): return subprocess.run(a, check=True, text=True, capture_output=True, **k).stdout
sh("docker", "run", "-d", "--rm", "--shm-size=1g", "--name", name, "-e", "POSTGRES_PASSWORD=x", image)
def psql(sql, check=True):
    r = subprocess.run(["docker", "exec", "-i", name, "psql", "-U", "postgres", "-h", "127.0.0.1", "-XAt", "-v", "ON_ERROR_STOP=1"],
                       input=sql, text=True, capture_output=True)
    if check and r.returncode: sys.exit(r.stderr[-3000:])
    return r
for _ in range(60):
    if psql("select 1", False).returncode == 0: break
    time.sleep(1)
print(psql("select version(); show work_mem; show hash_mem_multiplier;").stdout, flush=True)
psql(open("crates/vtop-state/migrations/postgres/0001_state_store.sql").read())
FILES, FAILED, bad = 100_000, 200_000, []
def fill(state, tag, inode, end, count):
    psql(f"""INSERT INTO batches (batch_id, tenant, source_type, source_name, format, state,
      progress_start_json, progress_end_json, record_count, created_at, updated_at)
      SELECT '{tag}' || i, 'd', 'file', p, 'raw', 'batching', m, m, 1, '2030-01-01T00:00:00.000000Z', '2030-01-01T00:00:00.000000Z'
      FROM (SELECT i, p, json_build_object('source_type', 'file', 'path', p, 'inode', i + {inode}, 'start_byte', 0,
             'end_byte', {end}, 'file_size', 100, 'mtime', '2030-01-01T00:00:00Z')::text AS m
            FROM (SELECT i, '/var/log/' || lpad((i % {FILES})::text, 6, '0') || '.log' AS p
                  FROM generate_series(0, {count} - 1) AS i) AS paths) AS markers;
      UPDATE batches SET state = 'verified' WHERE state = 'batching' AND '{state}' = 'source_committed';
      UPDATE batches SET state = '{state}' WHERE state = 'batching' OR state = 'verified';""")
psql("ALTER TABLE batches SET (autovacuum_enabled = off);")
fill("source_committed", "c", 0, 100, FILES)
fill("superseded", "s", 1_000_000, 50, FAILED)
fill("failed", "f", 0, 100, 7)
def literal(q):
    for n, v in enumerate(["source_committed", "file", "failed", "replay_required", "superseded"], 1):
        q = q.replace(f"${n}", f"'{v}'")
    assert "$" not in q
    return q
sets = json.load(open(".github/scratch/pg_before.json"))
sets["joined"] = queries(open("crates/vtop-state/src/pg_store.rs").read())
for analyzed in (False, True):
    if analyzed: psql("VACUUM ANALYZE batches;")
    for which in (0, 1):
        took = {}
        for kind, both in sets.items():
            q = literal(both[which])
            at = f"analyzed: {analyzed} | query {which} | {kind}"
            r = psql(f"SET statement_timeout = '60s'; EXPLAIN (ANALYZE, BUFFERS) {q};", False)
            if r.returncode:
                print(f"### {at} | {r.stderr.strip()[-200:]}\n" + psql(f"EXPLAIN {q};").stdout, flush=True)
                took[kind] = 60_000.0; continue
            ms = float(r.stdout.split("Execution Time: ")[1].split()[0]); took[kind] = ms
            print(f"### {at} | {ms:.0f} ms\n{r.stdout}", flush=True)
            if kind != "without the field":
                got = psql(f"SELECT count(*), count(*) FILTER (WHERE beside_failed) FROM ({q}) AS x;").stdout.strip()
                print("rows | beside a failed range:", got, flush=True)
                if got != f"{FILES}|7": bad.append((at, got))
        print("SUMMARY", image.split("@")[0], f"analyzed: {analyzed} | query {which} |", took, flush=True)
        if took["joined"] > 10 * took["without the field"]: bad.append((analyzed, which, took))
sh("docker", "rm", "-f", name)
print("bad:", bad); sys.exit(bool(bad))
