"""One pass of a prune, as released and now: time and what is read."""
import json, re, subprocess, sys, time
SRC = open("crates/vtop-state/src/pg_store.rs").read()
unq = lambda t: re.sub(r"\\\n\s*", "", t)
sq = lambda t: re.sub(r"\s+", " ", t)
OLD = sq(unq(re.search(r'macro_rules! pg_prune_predicate_sql \{\s*\(\) => \{\s*"(.*?)"\s*\};', SRC, re.S).group(1)))
NEW = OLD
OLD = sq(re.sub(r"(?m)^--.*$", "", open("crates/vtop-state/tests/data/prune_predicate_before.sql").read())).strip()
def psql(sql, check=True):
    p = subprocess.run(["psql", "-h", "localhost", "-U", "vtop", "-d", "vtop", "-qAtX", "-v", "ON_ERROR_STOP=1"], input=sql, capture_output=True, text=True)
    if p.returncode and check: sys.exit("psql: " + p.stderr[-3000:] + sql[:500])
    return p
SCHEMA = open("crates/vtop-state/migrations/postgres/0001_state_store.sql").read()
def fill(what, name, rows, updated, state="source_committed"):
    w = "to_char(timestamp '2020-01-01' + i * interval '1 second','YYYY-MM-DD\"T\"HH24:MI:SS')||'.000000000+00:00'"
    if what == "file":
        src, mark = "file", f"json_build_object('source_type','file','path','{name}','inode',1,'start_byte',(i-1)*10,'end_byte',i*10,'file_size',i*10,'mtime','')"
    else:
        tid = "'topic_id','abcdefghijklmnopqrstuv'," if what == "kafka" else ""
        src, mark = "kafka", f"json_build_object('source_type','kafka','topic','{name}','partition',0,'consumer_group','g',{tid}'start_offset',(i-1)*10,'end_offset',i*10)"
    return f"""INSERT INTO batches (batch_id, tenant, source_type, source_name, format, state, progress_start_json, progress_end_json, created_at, updated_at)
      SELECT '{name}-'||i,'default','{src}','{name}','raw','{state}',{mark}::text,{mark}::text,{w},'{updated}' FROM generate_series(1,{rows}) AS i;\n"""
def loops(node, seen):
    if node.get("Relation Name") == "batches":
        n = node["Actual Loops"] * (node["Actual Rows"] + node.get("Rows Removed by Filter", 0) + node.get("Rows Removed by Index Recheck", 0))
        name = node["Node Type"].replace(" Scan", "") + (":" + node["Index Name"].replace("idx_batches_", "") if "Index Name" in node else "")
        if node["Actual Loops"]: seen.append(f"{node.get('Alias', '?')} {name} x{node['Actual Loops']} {int(n)}")
    for c in node.get("Plans", []): loops(c, seen)
def run(sql, args, setting):
    kinds = "text,text,text[],text" if "ARRAY[" in args else "text,text,bigint,text"
    p = psql(f"PREPARE q({kinds}) AS {sql};\nSET statement_timeout='400s';\nBEGIN; {setting}\nEXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) EXECUTE q('source_committed','2030-01-01',{args},'superseded');\nROLLBACK;", False)
    if p.returncode:
        return "more than 400 s" if "timeout" in p.stderr else sys.exit(p.stderr[-2500:])
    plan = json.loads(p.stdout)[0]; seen = []; loops(plan["Plan"], seen)
    return f"{plan['Execution Time']:.0f} ms; " + "; ".join(seen)
SORT = "SET LOCAL enable_sort=off;"
RELEASED = (f"SELECT * FROM batches WHERE batch_id IN (SELECT b.batch_id FROM batches b WHERE {OLD} LIMIT $3) ORDER BY created_at, batch_id",
            f"DELETE FROM batches WHERE batch_id IN (SELECT b.batch_id FROM batches b WHERE b.batch_id = ANY($3) AND {OLD})", "")
NOW = (f"SELECT * FROM (SELECT b.* FROM batches b WHERE {NEW} LIMIT $3) AS listed ORDER BY created_at, batch_id",
       f"DELETE FROM batches b WHERE b.batch_id = ANY($3) AND {NEW}", SORT)
assert "ORDER BY n.created_at, n.batch_id LIMIT 1" in NEW and "MAX(" in OLD
print("server", psql("SHOW server_version").stdout.strip(), flush=True)
for rows in (100_000, 1_000_000, 2_000_000):
    for what in ("file", "kafka", "kafka without id"):
        t = time.time()
        psql("DROP SCHEMA public CASCADE; CREATE SCHEMA public;"); psql(SCHEMA)
        psql("ALTER TABLE batches SET (autovacuum_enabled=off); ALTER TABLE batches DISABLE TRIGGER USER;")
        psql(fill("file", "/other.log", 1000, "2031") + fill("kafka", "other", 1000, "2031") + fill("file", "/failed.log", 1000, "2031", "failed") + "ANALYZE batches;")
        name = "/p.log" if what == "file" else "p"
        psql(fill(what, name, rows, "2020"))
        print(f"# {rows} {what}: filled in {time.time() - t:.0f} s", flush=True)
        for stats in ("old", "fresh"):
            if stats == "fresh": psql("VACUUM ANALYZE batches;")
            for form, (listing, delete, setting) in (("released", RELEASED), ("now", NOW)):
                if form == "released" and rows > 1_000_000: continue
                for limit in (50, 500):
                    ids = "ARRAY[" + ",".join(f"'{name}-{i}'" for i in range(1, limit + 1)) + "]"
                    print("|".join((str(rows), what, stats, form, f"list {limit}", run(listing, str(limit), setting))), flush=True)
                    print("|".join((str(rows), what, stats, form, f"delete {limit}", run(delete, ids, setting))), flush=True)
