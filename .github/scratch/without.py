"""Take out each part of the change alone and check that its tests fail, for the reason given."""
import subprocess, sys
T = ["cargo", "test", "-p", "vtop-state", "--features", "postgres,test-support", "--locked", "--no-fail-fast"]
L = T + ["--lib", "--", "state_store_battery", "sqlite_prune"]
P = T + ["--test", "pg_battery"]
E = ["cargo", "test", "-p", "vtop-cli", "--no-default-features", "--lib", "--locked", "--", "a_late_part_does_not_let"]
S, G = ("crates/vtop-state/src/" + f for f in ("sqlite_store.rs", "pg_store.rs"))
RS = """                  AND (n.progress_end_json -> '$.resume' IS NULL \\
                       OR (n.progress_end_json -> '$.inode') \\
                          IS (b.progress_end_json -> '$.inode')) \\
"""
RG = """              AND ((n.progress_end_json::jsonb -> 'resume') IS NULL \\
                   OR (n.progress_end_json::jsonb ->> 'inode') \\
                      IS NOT DISTINCT FROM (b.progress_end_json::jsonb ->> 'inode')) \\
"""
ENGINE = "a_late_part_does_not_let_the_rows_of_the_file_at_the_path_go"
BATTERY = "postgres_backend_passes_battery_and_enforces_invariant_at_db"
CASES = [
 ("nothing, SQLite", L, [], {}), ("nothing, PostgreSQL", P, [], {}), ("nothing, the engine", E, [], {}),
 ("the rule, SQLite", L, [(S, RS, "")], {"sqlite_passes_the_state_store_battery": 'left: ["late-1"]'}),
 ("the rule, PostgreSQL", P, [(G, RG, "")], {BATTERY: 'left: ["late-1"]'}),
 ("the rule, the engine", E, [(S, RS, "")], {ENGINE: "start 1 read"}),
 ("that the next row of a path is asked for in order, PostgreSQL", P, [(G, """              AND (n.created_at, n.batch_id) > (b.created_at, b.batch_id) \\
            ORDER BY n.created_at, n.batch_id \\
""", """              AND (n.created_at, n.batch_id) > (b.created_at, b.batch_id) \\
""")], {BATTERY: " Scan"}),
 ("the id where the time is the same, PostgreSQL", P, [(G, """              AND (n.created_at, n.batch_id) > (b.created_at, b.batch_id) \\
            ORDER BY n.created_at, n.batch_id \\
""", """              AND n.created_at > b.created_at \\
            ORDER BY n.created_at, n.batch_id \\
""")], {BATTERY: "pass 0"}),
 ("that a prune is one transaction, PostgreSQL", P, [(G, "delete().execute(&mut *pass)", "delete().execute(&self.pool)")], {BATTERY: "a prune that was given up deleted rows"}),
 ("the same file, SQLite", L, [(S, RS, "                  AND n.progress_end_json -> '$.resume' IS NULL \\\n")], {"sqlite_passes_the_state_store_battery": "above stayed"}),
 ("the same file, PostgreSQL", P, [(G, RG, "              AND (n.progress_end_json::jsonb -> 'resume') IS NULL \\\n")], {BATTERY: "above stayed"}),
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
