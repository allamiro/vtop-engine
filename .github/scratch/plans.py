"""How PostgreSQL reads for each question of committed_over: rows and buffers, by size, statistics and kind of plan.
The statements are taken from the source, not copied."""
import json, re, subprocess, sys, itertools
SRC = open("crates/vtop-state/src/pg_store.rs").read()
COLS = re.search(r'macro_rules! batch_columns \{\s*\(\) => \{\s*"(.*?)"\s*\};', open("crates/vtop-state/src/lib.rs").read(), re.S).group(1)
unq = lambda t: re.sub(r"\\\n\s*", "", t)
def macro(name):
    return unq(re.search(r"macro_rules! %s \{\s*\(\) => \{\s*\"(.*?)\"\s*\};" % name, SRC, re.S).group(1))
M = {"batch_columns!()": unq(COLS), "committed_of_path!()": macro("committed_of_path"), "end_of_row!()": macro("end_of_row")}
def concat(body, which=""):
    out = ""
    for tok in re.finditer(r'"((?:[^"\\]|\\.|\\\n)*)"|(\w+!\(\))|(\$which)', body, re.S):
        out += unq(tok.group(1)) if tok.group(1) is not None else M[tok.group(2)] if tok.group(2) else which
    return out
FRAME = re.search(r"macro_rules! over_of_the_first \{\s*\(\$which:expr\) => \{\s*concat!\((.*?)\)\s*\};\s*\}", SRC, re.S).group(1)
def const(name):
    body = re.search(r"const %s: &str =\s*(.*?);\n" % name, SRC, re.S).group(1)
    if "over_of_the_first!" in body:
        return concat(FRAME, concat(body.split("over_of_the_first!", 1)[1]))
    return concat(body)
NAMES = ["NEWEST_OF_FILE", "MORE_SINCE", "MORE_AT_THE_END", "OVER_FIRST", "OVER_LAST", "OVER_ENDING_IN", "OVER_ENDING_ABOVE"]
SQL = {n: const(n + "_SQL") for n in NAMES}
SQL["IS_COMMITTED_FROM"] = const("IS_COMMITTED_FROM_SQL"); SQL["BATCHES_OF_PATH"] = const("BATCHES_OF_PATH")
NAMES += ["IS_COMMITTED_FROM", "BATCHES_OF_PATH"]
T4 = "text,text,text,text,bigint"; TO = "text,text,text,text,bigint,bigint,text,bigint"
TYPES = {"IS_COMMITTED_FROM": "text,text,text,text,bigint,bigint", "BATCHES_OF_PATH": "text,text,text,text,text,bigint", "NEWEST_OF_FILE": T4, "MORE_SINCE": T4, "MORE_AT_THE_END": "text,text,text,bigint,bigint"}
if "--print" in sys.argv:
    for n in NAMES: print(n, "::", SQL[n], "\n")
    sys.exit()
def psql(sql, db="vtop"):
    p = subprocess.run(["psql", "-h", "localhost", "-U", "vtop", "-d", db, "-qAtX", "-v", "ON_ERROR_STOP=1"], input=sql, capture_output=True, text=True)
    if p.returncode: sys.exit("psql: " + p.stderr[-3000:] + sql[:600])
    return p.stdout
def fill(path, rows, real, same=False):
    h = lambda k: "(md5('%s'||i)||md5('%sx'||i))" % (k, k)
    pages = "".join(", '%s', json_build_object('len', 4096, 'block', 65536, 'chain', %s, 'sha256', %s)" % (n, h(n), h(n + "s")) for n in ("content_fingerprint", "tail_fingerprint", "prefix_digest")) if real else ""
    mark = f"json_build_object('source_type','file','path','{path}','inode',1,'start_byte',{0 if same else '(i-1)*10'},'end_byte',{10 if same else 'i*10'},'file_size',{10 if same else 'i*10'},'mtime','2026-01-01T00:00:00.000000000+00:00'{pages})::text"
    more = "'s3://bucket/some/prefix/'||md5('u'||i)||'.zst'" if real else "NULL"
    return f"""INSERT INTO batches (batch_id, tenant, source_type, source_name, format, state, progress_start_json, progress_end_json, object_uri, manifest_uri, created_at, updated_at)
      SELECT '{path}-'||i,'default','file','{path}','raw','batching',{mark},{mark},{more},{more},w,w FROM (SELECT i, to_char(timestamp '2020-01-01' + i * interval '1 second','YYYY-MM-DD"T"HH24:MI:SS')||'.000000000+00:00' AS w FROM generate_series(1,{rows}) AS i) AS r;
      UPDATE batches SET state='verified' WHERE source_name='{path}'; UPDATE batches SET state='source_committed' WHERE source_name='{path}';\n"""
def walk(node, seen):
    if node.get("Relation Name") == "batches" or (node["Node Type"] == "Bitmap Index Scan"):
        loops = node["Actual Loops"]
        rows = 0 if node["Node Type"] == "Bitmap Index Scan" else loops * (node["Actual Rows"] + node.get("Rows Removed by Filter", 0) + node.get("Rows Removed by Index Recheck", 0))
        name = node["Node Type"].replace(" Scan", "") + (":" + node["Index Name"].replace("idx_batches_", "") if "Index Name" in node else "")
        seen.append((name, rows))
    if node["Node Type"] in ("Sort", "Incremental Sort"): seen.append(("SORT", 0))
    for c in node.get("Plans", []): walk(c, seen)
stamp = lambda s: "to_char(timestamp '2020-01-01' + %d * interval '1 second','YYYY-MM-DD\"T\"HH24:MI:SS')" % s
STEER = {"no": "", "sort": "SET enable_sort=off;", "sort,seq": "SET enable_sort=off; SET enable_seqscan=off;", "all three": "SET enable_sort=off; SET enable_seqscan=off; SET enable_bitmapscan=off;"}
def ask(name, rows, since, mode, steer, same):
    at = 0 if same else rows - 100 if since > 100 else rows // 2
    lit = lambda t: "'" + psql("SELECT " + stamp(t)).strip() + "'"
    head = "'source_committed','file','/p.log'"
    s = lit(since)
    args = {"NEWEST_OF_FILE": f"{head},'3',10000", "MORE_SINCE": f"{head},{s},10000", "MORE_AT_THE_END": f"{head},{at*10+10},1000", "IS_COMMITTED_FROM": f"{head},'3',{at*10+5},1000", "BATCHES_OF_PATH": f"{head},{lit(rows)},'',500"}.get(name) or f"{head},'1',{at*10},{at*10+10},{s},{10000 if name == 'OVER_FIRST' else 1000}"
    q = f"PREPARE q({TYPES.get(name, TO)}) AS {SQL[name]};\n"
    run = f"EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) EXECUTE q({args});\n"
    out = psql(q + f"SET plan_cache_mode={mode};\n" + STEER[steer] + run + "SELECT '=====';\n" + run)
    plan = json.loads(out.split("=====")[1])[0]
    seen = []; walk(plan["Plan"], seen)
    return "+".join(dict.fromkeys(n for n, _ in seen)), sum(r for _, r in seen), plan["Plan"]["Shared Hit Blocks"] + plan["Plan"]["Shared Read Blocks"], plan["Execution Time"]
SCHEMA = open("crates/vtop-state/migrations/postgres/0001_state_store.sql").read()
LAYOUTS = [  # name, rows of the path, [(sql before), analyze?]
    ("20k alone", 20_000, 0, False), ("300k alone", 300_000, 0, False), ("20k among 300k others", 20_000, 300_000, False), ("300k, one end", 300_000, 0, True), ("20k, one end, among 300k others", 20_000, 300_000, True)]
print("shape|layout|statistics|plan|steered|since|question|read by|rows|buffers|ms")
for real, (layout, rows, others, same), stats in itertools.product((False,), LAYOUTS, ("none", "stale", "fresh")):
    psql("DROP SCHEMA public CASCADE; CREATE SCHEMA public;"); psql(SCHEMA)
    psql("ALTER TABLE batches SET (autovacuum_enabled=off);")
    first = fill("/other.log", others or 1000, real)
    psql(first + ("ANALYZE batches;" if stats == "stale" else "") + fill("/p.log", rows, real, same) + ("ANALYZE batches;" if stats == "fresh" else ""))
    print("#", "real" if real else "thin", layout, stats, "pages:", psql("SELECT pg_relation_size('batches')/8192").strip(), flush=True)
    for steer, mode, since in itertools.product(STEER, ("force_custom_plan", "force_generic_plan"), (10, rows - 100)):
        for name in NAMES:
            if since != 10 and name in ("NEWEST_OF_FILE", "MORE_AT_THE_END", "IS_COMMITTED_FROM", "BATCHES_OF_PATH"): continue
            by, n, buf, ms = ask(name, rows, since, mode, steer, same)
            print("|".join(map(str, ("real" if real else "thin", layout, stats, mode[6:-5], steer, "all" if since == 10 else "last 100", name, by, int(n), buf, f"{ms:.1f}"))), flush=True)
