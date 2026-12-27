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
FOUR = "sqlite_reads_what_is_committed_over_a_range_in_four_parts"
ENGINE = "a_range_among_too_many_batches_is_not_known_to_be_archived"
E = ["cargo", "test", "-p", "vtop-cli", "--no-default-features", "--lib", "--locked", "--", ENGINE]
O = "crates/vtop-cli/src/engine/owed.rs"
FOUR_PARTS = "const OVER_PARTS: [&str; 4] = ["
CASES = [
 ("nothing", L, [], {}),
 ("nothing, PostgreSQL", P, [], {}),
 ("nothing, PostgreSQL again on the same server", P, [], {}),
 ("nothing, the engine", E, [], {}),
 ("the index for the first rows since", L, [(S, 'over_of_the_first!("created_at >= ?7 ORDER BY created_at, batch_id")', 'over_of_the_first!("created_at || \'\' >= ?7 ORDER BY created_at, batch_id")')],
  {PLAN: "created_at || '' >= ?7"}),
 ("the index for the row written last", L, [(S, " AND created_at <= ?7 ORDER BY", " AND created_at || '' <= ?7 ORDER BY")],
  {PLAN: "created_at || '' <= ?7"}),
 ("the row written last", L, [(S, "newest.extend(last.map(row_to_record).transpose()?);", "last.map(row_to_record).transpose()?;")],
  {SAME: "newest, "}),
 ("what comes after the row", L, [(D, "    over.retain(|row| is_after(row, after));\n", "")], {SAME: "not after it"}),
 ("what comes after the row, on PostgreSQL", P, [(D, "    over.retain(|row| is_after(row, after));\n", "")], {BATTERY: "ov-"}),
 ("what comes after the row, by default", L, [(D, "\n                && is_after(row, after)", "")], {DEFAULT: "after ov-"}),
 ("each row once", L, [(D, "    over.dedup_by(|a, b| a.batch_id == b.batch_id);\n", "")], {SAME: "is missing"}),
 ("the newest of the rows over the range", L, [(D, "    if answer.newest.is_empty() {", "    if false {")], {FOUR: "newest of 5"}),
 ("the index for the first rows since, on PostgreSQL", P, [(G, 'over_of_the_first!("created_at >= $7 ORDER BY created_at, batch_id")', 'over_of_the_first!("created_at || \'\' >= $7 ORDER BY created_at, batch_id")')],
  {BATTERY: "rows, not 1000"}),
 ("what keeps the reads in the order of an index, on PostgreSQL", P, [(G, 'READ ONLY; SET LOCAL enable_sort = off";', 'READ ONLY";')], {BATTERY: "rows, not 1000"}),
 ("both of what ends the setting with the read, on PostgreSQL", P, [(G, "SET LOCAL enable_sort", "SET enable_sort"), (G, "read.rollback().await.map_err(map_sqlx)?;\n        Ok(committed_over_of(", "read.commit().await.map_err(map_sqlx)?;\n        Ok(committed_over_of(")], {BATTERY: "after a read"}),
 ("the order of the rows that end with the range, on PostgreSQL", P, [(G, """    " >= $4 AND ",
    end_of_row!(),
    " <= $4 ORDER BY ",
    end_of_row!(),
    " LIMIT 1 OFFSET $5)\"""", """    " = $4 LIMIT 1 OFFSET $5)\"""")], {BATTERY: "rows, not 1001"}),
 ("that an answer is a part, in the engine", E, [(O, "        } else if committed.is_part {\n", "        } else if false {\n")], {ENGINE: "part: true"}),
 ("that a part is not called missing", E, [(O, "        if judged.is_part {\n", "        if false {\n")], {ENGINE: "part: true"}),
]
for F, C, TEST, ON in ((S, L, FOUR, ""), (G, P, BATTERY, ", on PostgreSQL")):
    for part in ("FIRST", "LAST", "ENDING_IN", "ENDING_ABOVE"):
        CASES.append((f"the read OVER_{part}{ON}", C, [(F, FOUR_PARTS, FOUR_PARTS.replace("4", "3")), (F, f"    OVER_{part}_SQL,\n", "")], {TEST: "a row that ends with the range is missing" if (F, part) == (G, "ENDING_IN") else "over 100..200 of 3"}))
    CASES += [
     (f"the look at the rows that end with the range{ON}", C, [(F, "            if ends.get(0) {\n", "            if ends.get::<bool, _>(0) && false {\n")], {TEST: "over 400..500 of 4"} if F == S else {TEST: "a row that ends with the range is missing"}),
     (f"that the answer says it is a part{ON}", C, [(F, "Ok(committed_over_of(newest, over, after, is_part))", "Ok(committed_over_of(newest, over, after, false))")], {TEST: "inode 3, 100..200"} if F == S else {TEST: "missing, "}),
     (f"the limit of each read{ON}", C, [(F, "OVER_PARTS.map(|sql| (sql, limits.nearest)).to_vec()", "OVER_PARTS.map(|sql| (sql, limits.since)).to_vec()")], {TEST: "over 100..200 of 3"}),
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
