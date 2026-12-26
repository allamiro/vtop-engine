"""Take out each part of the change alone and check that its tests fail, for the reason given."""
import subprocess, sys
T = ["cargo", "test", "-p", "vtop-state", "--features", "postgres,test-support", "--locked", "--no-fail-fast"]
L = T + ["--lib", "--", "committed_over"]
P = T + ["--test", "pg_battery"]
S, G, D = ("crates/vtop-state/src/" + f for f in ("sqlite_store.rs", "pg_store.rs", "store.rs"))
PLAN = "sqlite_reads_what_is_committed_over_a_range_from_a_part_of_its_path"
SAME = "sqlite_answers_what_is_committed_over_a_range_as_the_whole_path_does"
DEFAULT = "the_default_committed_over_answers_like_the_sql_stores"
BATTERY = "postgres_backend_passes_battery_and_enforces_invariant_at_db"
OVER = '    " AND created_at >= ?5 \\\n      AND CAST(json_extract(progress_end_json'
CASES = [
 ("nothing", L, [], {}),
 ("nothing, PostgreSQL", P, [], {}),
 ("nothing, PostgreSQL again on the same server", P, [], {}),
 ("the time of the rows over a range", L, [(S, OVER, OVER.replace("created_at >= ?5", "created_at || '' >= ?5"))],
  {PLAN: ["created_at || '' >= ?5", "SEARCH batches USING INDEX idx_batches_commit_newest (state=? AND source_type=? AND <expr>=?)"]}),
 ("the time of the row written last", L, [(S, "AND created_at <= ?5 AND +rowid > ?6", "AND created_at || '' <= ?5 AND +rowid > ?6")],
  {PLAN: ["created_at || '' <= ?5", "SEARCH batches USING INDEX idx_batches_commit_newest (state=? AND source_type=? AND <expr>=?)"]}),
 ("the sign before the rowid", L, [(S, "AND created_at <= ?5 AND +rowid > ?6", "AND +created_at <= ?5 AND rowid > ?6")],
  {PLAN: "idx_batches_state (state=? AND rowid>?)"}),
 ("the row written last", L, [(S, "                answer.newest.push(row_to_record(last)?);\n", "                row_to_record(last)?;\n")],
  {SAME: "newest, "}),
 ("what comes after the row, on SQLite", L, [(S, "            answer.over.retain(|row| crate::store::is_after(row, after));\n", "")],
  {SAME: "over, "}),
 ("what comes after the row, by default", L, [(D, "\n                && is_after(row, after)", "")],
  {DEFAULT: "after ov-"}),
 ("the time on PostgreSQL", P, [(G, " AND created_at >= $5 ", " AND created_at || '' >= $5 ")],
  {BATTERY: "Rows Removed by Filter"}),
 ("what comes after the row, on PostgreSQL", P, [(G, "            } else if crate::store::is_after(&row, after) {\n", "            } else {\n")],
  {BATTERY: "ov-"}),
]
def apply(edits):
    for path, old, new in edits:
        with open(path) as f: text = f.read()
        if text.count(old) != 1: sys.exit(f"{path}: {text.count(old)} times: {old}")
        with open(path, "w") as f: f.write(text.replace(old, new))
def reset(): subprocess.run(["git", "checkout", "-q", "--", "crates"], check=True)
if subprocess.run(["git", "diff", "--quiet", "--", "crates"]).returncode: sys.exit("unstaged changes in crates")
dry, bad = "--dry" in sys.argv, []
for name, command, edits, tests in CASES:
    apply(edits)
    if dry: reset(); continue
    print(f"\n===== without: {name}", flush=True)
    run = subprocess.run(command, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    reset()
    failed = [l.split()[1] for l in run.stdout.splitlines() if l.startswith("test ") and l.endswith("... FAILED")]
    print(f"exit {run.returncode}; failed:", *failed, sep="\n    ", flush=True)
    ok = run.returncode == (101 if edits else 0) and "could not compile" not in run.stdout
    for test, why in tests.items():
        full_name = next((f for f in failed if f == test or f.endswith("::" + test)), None)
        if not full_name: ok = False; print("NOT FAILED:", test); continue
        out = run.stdout.split(f"---- {full_name} stdout ----", 1)[-1].split("\n---- ", 1)[0].split("\nfailures:", 1)[0]
        print(out.strip()[:1200], flush=True)
        for part in (why,) if isinstance(why, str) else why:
            if part not in out: ok = False; print("ANOTHER REASON THAN:", part)
    if not ok: bad.append(name); print("##### NOT AS EXPECTED"); print(run.stdout[-3000:] if not failed else "")
if not dry:
    print("\nsummary:", len(CASES) - len(bad), "of", len(CASES), "as expected;", bad)
    sys.exit(bool(bad))
