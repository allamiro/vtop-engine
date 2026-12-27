"""Take out each part of the change alone and check that its tests fail, for the reason given."""
import subprocess, sys
C = ["cargo", "test", "-p", "vtop-cli", "--no-default-features", "--lib", "--locked", "--no-fail-fast", "--", "source_matrix::"]
S = ["cargo", "test", "-p", "vtop-state", "--lib", "--locked", "--no-fail-fast", "--", "made_before", "two_rows_that"]
A = "crates/vtop-cli/src/engine.rs"
L = "crates/vtop-state/src/sqlite_store.rs"
LOWER = "a_batch_not_recorded_as_committed_below_one_that_is"
SILENT = "a_rewritten_file_when_the_ledger_does_not_answer_at_the_start"
BOTH = "a_rewritten_file_with_a_batch_of_each_content_not_recorded"
KEPT = "the_position_stays_only_at_the_end_of_the_newest_row_of_that_file"
O = C[:-1] + ["owed::tests"]
K = C[:-1] + ["kept_position"]
CASES = [
 ("nothing", C, [], {}),
 ("a range put back that is owed anew", O, [("crates/vtop-cli/src/engine/owed.rs", "let Some(known) = self.rows.get_mut(&owed.window) else {", "let Some(known) = self.rows.get_mut(&owed.window).filter(|_| false) else {")],
  {"a_range_that_is_owed_anew_during_its_own_try_is_owed_once": "a row is forgotten"}),
 ("a range with rows that is not listed", O, [("crates/vtop-cli/src/engine/owed.rs", "            self.ranges.push(Owed {\n", "            let _ = std::convert::identity(Owed {\n")],
  {"a_range_with_rows_that_is_not_listed_is_listed_again": "the range is forgotten"}),
 ("the position that stays at a start", C, [(A, "None if !stays => adapter.commit_progress(&range).await", "None => adapter.commit_progress(&range).await")],
  {LOWER: ['twice: ["second"]', "/ File:", "/ WholeFile:"]}),
 ("a spool that is always set back", C, [(A, "        ProgressMarker::SyslogSpool { .. } | ProgressMarker::Kafka { .. } => None,\n    };\n    let (Some(through)", "        ProgressMarker::SyslogSpool { path, inode, .. } => Some((path.clone(), (*inode)?)),\n        ProgressMarker::Kafka { .. } => None,\n    };\n    let (Some(through)")],
  {LOWER: "/ SyslogSpool:"}),
 ("each batch of a spool that sets the position", C, [(A, "                    spools.forget_confirmed(path);\n", "                    let _ = (spools, path);\n")],
  {BOTH: ["/ SyslogSpool:", 'lost_after_restart: ["later']}),
 ("the source that is committed when the ledger does not answer", C, [(A, "        let stays = matches!(looked, Ok((_, true)));\n", "        if looked.is_err() {\n            summary.still_pending += 1;\n            self.unsettled\n                .push(Unsettled::recovered_commit_failed(rec, recheck));\n            return Ok(());\n        }\n        let stays = matches!(looked, Ok((_, true)));\n")],
  {SILENT: ["/ SyslogSpool:", 'lost_after_restart: ["later']}),
 ("only below a row that was made later", K, [
   (A, "            if row.created_at <= rec.created_at {\n                return Ok(false);\n            }\n", ""),
   (A, "                    && store.was_made_before(&rec.batch_id, &row.batch_id).await?);", "                    && store.was_made_before(&row.batch_id, &row.batch_id).await.is_ok());")],
  {KEPT: "no newer row of it is committed"}),
 ("only at the end of that row", K, [(A, "return Ok(end_position(&row.progress_end) == through\n                    && store", "return Ok(store")],
  {KEPT: "the position is not from that row"}),
 ("only rows of that file", K, [(A, "is_some_and(|(_, of)| of == inode)", "is_some_and(|(_, of)| of == inode || of != inode)")],
  {KEPT: "rows of another file hide those of this one"}),
 ("more than one page of rows", K, [(A, "    let mut below: Option<(String, String)> = None;\n    for _ in 0..100 {", "    let mut below: Option<(String, String)> = None;\n    for _ in 0..1 {")],
  {KEPT: "rows of another file hide those of this one"}),
 ("the order the rows were written in", S, [(L, " AND older.rowid < newer.rowid)", ")")],
  {"two_rows_that_the_ledgers_orders_disagree_on_have_no_order": "assertion"}),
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
