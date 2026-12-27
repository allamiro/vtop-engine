"""The worst cases on one version of PostgreSQL, and what the prune predicate reads for one page of candidates."""
import itertools, re, subprocess, sys
exec(open(".github/scratch/plans.py").read().split('print("shape|layout')[0])
if "--print" in sys.argv: sys.exit()
print("server", psql("SHOW server_version").strip())
pred = unq(re.search(r'macro_rules! pg_prune_predicate_sql \{\s*\(\) => \{\s*"(.*?)"\s*\};', SRC, re.S).group(1))
PRUNE = "SELECT b.batch_id FROM batches b WHERE " + pred + " LIMIT $3"
def fresh_schema():
    psql("DROP SCHEMA public CASCADE; CREATE SCHEMA public;"); psql(SCHEMA)
    psql("ALTER TABLE batches SET (autovacuum_enabled=off);")
def kafka(rows):
    mark = "json_build_object('source_type','kafka','topic','t','partition',0,'consumer_group','g','topic_id','%s','start_offset',(i-1)*10,'end_offset',i*10)::text" % "abcdefghijklmnopqrstuv"
    return f"""INSERT INTO batches (batch_id, tenant, source_type, source_name, format, state, progress_start_json, progress_end_json, created_at, updated_at)
      SELECT 'k-'||i,'default','kafka','t','raw','batching',{mark},{mark},w,w FROM (SELECT i, to_char(timestamp '2020-01-01' + i * interval '1 second','YYYY-MM-DD"T"HH24:MI:SS')||'.000000000+00:00' AS w FROM generate_series(1,{rows}) AS i) AS r;
      UPDATE batches SET state='verified' WHERE source_name='t'; UPDATE batches SET state='source_committed' WHERE source_name='t';\n"""
def loops(node, seen):
    if node.get("Relation Name") == "batches":
        n = node["Actual Loops"] * (node["Actual Rows"] + node.get("Rows Removed by Filter", 0) + node.get("Rows Removed by Index Recheck", 0))
        seen.append((node.get("Alias", "?"), node["Node Type"].replace(" Scan", "") + (":" + node["Index Name"].replace("idx_batches_", "") if "Index Name" in node else ""), int(n)))
    for c in node.get("Plans", []): loops(c, seen)
def prune(mode, limit):
    sql = f"PREPARE q(text,text,bigint,text) AS {PRUNE};\nSET plan_cache_mode={mode}; SET statement_timeout='100s';\nEXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) EXECUTE q('source_committed','2030-01-01',{limit},'superseded');"
    p = subprocess.run(["psql", "-h", "localhost", "-U", "vtop", "-d", "vtop", "-qAtX", "-v", "ON_ERROR_STOP=1"], input=sql, capture_output=True, text=True)
    if p.returncode: return "more than 100 s" if "timeout" in p.stderr else sys.exit(p.stderr[-2000:])
    plan = json.loads(p.stdout)[0]; seen = []; loops(plan["Plan"], seen)
    return f"{plan['Execution Time']:.0f} ms, buffers {plan['Plan']['Shared Hit Blocks'] + plan['Plan']['Shared Read Blocks']}, " + ", ".join(f"{a} {b} {n}" for a, b, n in seen)
for what, rows, stats in itertools.product(("file", "kafka"), (20_000, 100_000), ("none", "stale", "fresh")):
    fresh_schema()
    psql(fill("/other.log", 1000, False) + ("ANALYZE batches;" if stats == "stale" else "") + (fill("/p.log", rows, False) if what == "file" else kafka(rows)) + ("ANALYZE batches;" if stats == "fresh" else ""))
    for mode, limit in itertools.product(("force_custom_plan", "force_generic_plan"), (100, 1000)):
        print("PRUNE", what, rows, stats, mode[6:-5], "limit", limit, "::", prune(mode, limit), flush=True)
for (layout, rows, others, same), stats in itertools.product(LAYOUTS, ("none", "stale", "fresh")):
    fresh_schema()
    psql(fill("/other.log", others or 1000, False) + ("ANALYZE batches;" if stats == "stale" else "") + fill("/p.log", rows, False, same) + ("ANALYZE batches;" if stats == "fresh" else ""))
    for steer, mode, since in itertools.product(STEER, ("force_custom_plan", "force_generic_plan"), (10, rows - 100)):
        for name in NAMES:
            if since != 10 and name in ("NEWEST_OF_FILE", "MORE_AT_THE_END", "IS_COMMITTED_FROM", "BATCHES_OF_PATH"): continue
            by, n, buf, ms = ask(name, rows, since, mode, steer, same)
            print("|".join(map(str, ("thin", layout, stats, mode[6:-5], steer, "all" if since == 10 else "last 100", name, by, int(n), buf, f"{ms:.1f}"))), flush=True)
