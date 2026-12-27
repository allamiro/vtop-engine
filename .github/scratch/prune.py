"""What each form of the prune predicate reads on PostgreSQL for one pass of 500 rows."""
import json, re, subprocess, sys, time
SRC = open("crates/vtop-state/src/pg_store.rs").read()
unq = lambda t: re.sub(r"\\\n\s*", "", t)
sq = lambda t: re.sub(r"\s+", " ", t)
OLD = sq(unq(re.search(r'macro_rules! pg_prune_predicate_sql \{\s*\(\) => \{\s*"(.*?)"\s*\};', SRC, re.S).group(1)))
def rep(s, a, b, n=1):
    assert s.count(a) == n, (s.count(a), a); return s.replace(a, b)
ROW = rep(OLD, "AND (n.created_at > b.created_at OR (n.created_at = b.created_at AND n.batch_id > b.batch_id))", "AND (n.created_at, n.batch_id) > (b.created_at, b.batch_id)")
END = lambda t: f"({t}.progress_end_json::jsonb ->> 'end_offset')::bigint"
def ordered(s):
    # the highest end of the id, twice: MAX -> the first row from the top
    for t in "nm":
        i = s.index(f"SELECT MAX({END(t)}) FROM batches {t}"); depth, j = 0, i
        while depth >= 0:
            depth += {"(": 1, ")": -1}.get(s[j], 0); j += 1
        body = s[i:j - 1].rstrip()
        s = s[:i] + rep(body, f"MAX({END(t)})", END(t)) + f" AND {END(t)} IS NOT NULL ORDER BY {END(t)} DESC LIMIT 1 " + s[j - 1:]
    # each EXISTS over n: one ordered row
    out, at = "", 0
    for m in list(re.finditer(r"(?<!NOT )EXISTS \( SELECT 1 FROM batches n ", s)):
        i = m.start(); depth, j = 0, m.start() + len("EXISTS (")
        while depth >= 0:
            depth += {"(": 1, ")": -1}.get(s[j], 0); j += 1
        body = s[i + len("EXISTS ("):j - 1].rstrip()
        if f"= (({'b'}.progress_end_json::jsonb ->> 'end_offset')::bigint)" in body:
            body = rep(body, f"({END('n')}) = ({END('b')})", f"{END('n')} >= {END('b')} AND {END('n')} <= {END('b')}")
            order = f"{END('n')}, n.created_at, n.batch_id"
        elif "->> 'topic_id') IS NULL" in body:
            order = "(n.progress_end_json::jsonb ->> 'topic_id'), n.created_at, n.batch_id"
        else:
            order = "n.created_at, n.batch_id"
        out += s[at:i] + "(" + body + f" ORDER BY {order} LIMIT 1) IS NOT NULL"; at = j
    return out + s[at:]
NEW = ordered(ROW)
if "--print" in sys.argv: print(NEW); sys.exit()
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
def run(pred, setting, mode, limit, listed=None, direct=False):
    if listed is None and direct:
        q = f"PREPARE q(text,text,bigint,text) AS SELECT * FROM (SELECT b.* FROM batches b WHERE {pred} LIMIT $3) AS listed ORDER BY created_at, batch_id;"
        arg = str(limit)
    elif listed is None:
        q = f"PREPARE q(text,text,bigint,text) AS SELECT * FROM batches WHERE batch_id IN (SELECT b.batch_id FROM batches b WHERE {pred} LIMIT $3) ORDER BY created_at, batch_id;"
        arg = str(limit)
    else:
        q = f"PREPARE q(text,text,text[],text) AS DELETE FROM batches WHERE batch_id IN (SELECT b.batch_id FROM batches b WHERE b.batch_id = ANY($3) AND {pred});"
        arg = "ARRAY[" + ",".join(f"'{i}'" for i in listed) + "]"
    sql = f"{q}\nSET plan_cache_mode={mode}; SET statement_timeout='20s';\nBEGIN; {setting}\nEXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) EXECUTE q('source_committed','2030-01-01',{arg},'superseded');\nROLLBACK;"
    p = psql(sql, False)
    if p.returncode:
        return "more than 20 s" if "timeout" in p.stderr else sys.exit(p.stderr[-2500:])
    plan = json.loads(p.stdout)[0]; seen = []; loops(plan["Plan"], seen)
    top = plan["Plan"]
    return f"{plan['Execution Time']:.0f} ms, buffers {top['Shared Hit Blocks'] + top['Shared Read Blocks']}, returns {top['Actual Rows']:.0f}; " + "; ".join(seen)
SORT = "SET LOCAL enable_sort=off;"
FORMS = [("released", OLD, "", False), ("direct, released", OLD, SORT, True), ("direct, row+sort off", ROW, SORT, True), ("direct, ordered", NEW, "", True), ("direct, ordered+sort off", NEW, SORT, True)]
print("server", psql("SHOW server_version").stdout.strip(), flush=True)
for rows in (100_000, 1_000_000):
    for what in ("file", "kafka", "kafka without id"):
        for start in ("none", "stale"):
            t = time.time()
            psql("DROP SCHEMA public CASCADE; CREATE SCHEMA public;"); psql(SCHEMA)
            psql("ALTER TABLE batches SET (autovacuum_enabled=off); ALTER TABLE batches DISABLE TRIGGER USER;")
            # Rows of another path and of another partition, too new to go, and failed ones.
            psql(fill("file", "/other.log", 1000, "2031") + fill("kafka", "other", 1000, "2031") + fill("file", "/failed.log", 1000, "2031", "failed") + ("ANALYZE batches;" if start == "stale" else ""))
            psql(fill(what, "/p.log" if what == "file" else "p", rows, "2020"))
            print(f"# {rows} {what} {start}: filled in {time.time() - t:.0f} s", flush=True)
            for stats in ([start, "fresh"] if start == "stale" else [start]):
                if stats == "fresh": psql("ANALYZE batches;")
                name = "/p.log" if what == "file" else "p"
                ids = [f"{name}-{i}" for i in range(1, 501)]
                for form, pred, setting, direct in FORMS:
                    modes = ("force_custom_plan", "force_generic_plan") if form == "direct, ordered+sort off" else ("force_custom_plan",)
                    for mode in modes:
                        print("|".join((str(rows), what, stats, form, mode[6:-5], "500", run(pred, setting, mode, 500, None, direct))), flush=True)
                    if form == "direct, ordered+sort off":
                        print("|".join((str(rows), what, stats, form, "custom", "50", run(pred, setting, "force_custom_plan", 50, None, direct))), flush=True)
                        print("|".join((str(rows), what, stats, form, "custom", "delete 500", run(pred, setting, "force_custom_plan", 500, ids))), flush=True)
