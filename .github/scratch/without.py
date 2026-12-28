"""Take out each part of the change alone and check that its tests fail, for the reason given."""
import os, subprocess, sys
T = ["cargo", "test", "-p", "vtop-state", "--features", "postgres,test-support", "--locked", "--no-fail-fast"]
L = T + ["--lib", "--", "committed_over"]
B = T + ["--lib", "--", "row_written_last"]
BOTH = "sqlite_finds_the_row_written_last_in_both_ways"
SWITCH = "sqlite_finds_the_row_written_last_by_how_many_were_written_since"
LONG_LAST = "sqlite_finds_the_row_written_last_on_a_long_path"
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
LONG_AGO = "a_range_whose_file_was_rotated_long_ago_is_archived_once"
WAITS = "a_range_waits_for_the_last_batch_of_its_file_to_be_found"
R = E[:-1] + ["a_range_wh", "a_range_waits", "a_batch_that_another_engine", "a_batch_recorded_late", "a_range_below_a_commit"]
N = "crates/vtop-cli/src/engine.rs"
M = "crates/vtop-cli/src/engine/tests/source_matrix/owed.rs"
SECOND = "a_batch_that_another_engine_commits_during_a_start_hides_no_range"
LATE = "a_batch_recorded_late_begins_the_search_again"
PRUNED = "a_range_below_a_commit_whose_row_was_pruned_stays_owed"
NOT_JSON = "a_position_that_is_not_json_is_named"
GAPS = "a_file_is_deleted_when_a_range_above_a_committed_one_was_read_again"
ASKS = "every_read_in_the_order_of_an_index_asks_for_an_order"
W = "crates/vtop-state/src/path_walk.rs"
WALK = "sqlite_passes_the_state_store_battery"
A = T + ["--lib"]
FOUR_PARTS = "const OVER_PARTS: [&str; 5] = ["
CASES = [
 ("nothing", L, [], {}),
 ("nothing, PostgreSQL", P, [], {}),
 ("nothing, PostgreSQL again on the same server", P, [], {}),
 ("nothing, the engine", E, [], {}),
 ("the index for the first rows since", L, [(S, 'over_of_the_first!("created_at >= ?7 ORDER BY created_at, batch_id")', 'over_of_the_first!("created_at || \'\' >= ?7 ORDER BY created_at, batch_id")')],
  {PLAN: "created_at || '' >= ?7"}),
 ("the index for the row written last", L, [(S, " AND created_at <= ?6 \\\n       ) WHERE", " AND created_at || '' <= ?6 \\\n       ) WHERE")],
  {PLAN: "created_at || '' <= ?6"}),
 ("the rows written since, among few", B, [(S, "NOT INDEXED WHERE rowid > ?5 AND", "NOT INDEXED WHERE rowid <> ?5 AND")], {BOTH: "SCAN batches"}),
 ("the table's own order, among few", B, [(S, "batches NOT INDEXED WHERE", "batches WHERE")], {BOTH: "idx_batches"}),
 ("the limit of the rows written since", B, [(S, "        if since > self.most {\n", "        if false {\n")], {SWITCH: "10001"}),
 ("the length of the path at the switch", B, [(S, ".bind(since * self.entries_for_a_row)", ".bind(0)")], {SWITCH: "667"}),
 ("the switch, always the one way", B, [(S, "false => WRITTEN_LAST_SQL,", "false => WRITTEN_LAST_OF_FEW_SQL,"), (S, "        if since > self.most {\n", "        if true {\n")], {SWITCH: "history.log: 1", BOTH: "few, "}),
 ("the row written last on a long path", B, [(S, "true => WRITTEN_LAST_OF_FEW_SQL,", "true => MORE_OF_PATH_SQL,")], {LONG_LAST: ""}),
 ("the row written last", L, [(S, "newest.extend(last.map(row_to_record).transpose()?);", "last.map(row_to_record).transpose()?;")],
  {SAME: "shared: "}),
 ("the second question, without the starts, on PostgreSQL", P, [(G, "if is_of_a_wrong_value(&e) => ask(false).await,", "if is_of_a_wrong_value(&e) => ask(true).await,")], {BATTERY: "is asked for"}),
 ("that a row begins below the end of the range, without the starts, on PostgreSQL", P, [(G, "if reads_starts || begins_below(&row, range.end) {", "if reads_starts || begins_below(&row, u64::MAX) {")], {BATTERY: "is asked for"}),
 ("the name of a row that is not JSON, on PostgreSQL", P, [(G, "            if let Some(unreadable) = self.first_that_is_not_json(source_type).await? {", "            if let Some(unreadable) = self.first_that_is_not_json(source_type).await?.filter(|_| false) {")], {BATTERY: "SQLSTATE"}),
 ("the name of a row that is not JSON", T + ["--lib", "--", NOT_JSON], [(S, "            self.positions_of(source_type).await?;\n        }\n        Err(map_sqlx(error))", "        }\n        Err(map_sqlx(error))")], {NOT_JSON: "malformed JSON"}),
 ("what comes after the row", L, [(D, "    over.retain(|row| is_after(row, after));\n", "")], {SAME: "not after it"}),
 ("what comes after the row, on PostgreSQL", P, [(D, "    over.retain(|row| is_after(row, after));\n", "")], {BATTERY: "ov-"}),
 ("what comes after the row, by default", L, [(D, "Ok(committed_over_of(rows, after, false))", "Ok(committed_over_of(rows, (\"\", \"\"), false))")], {DEFAULT: "after ov-"}),
 ("each row once", L, [(D, "    over.dedup_by(|a, b| a.batch_id == b.batch_id);\n", "")], {SAME: "is missing"}),
 ("the index for the first rows since, on PostgreSQL", P, [(G, 'over_of_the_first!("created_at >= $7 ORDER BY created_at, batch_id")', 'over_of_the_first!("created_at || \'\' >= $7 ORDER BY created_at, batch_id")')],
  {BATTERY: "rows, not 1000"}),
 ("what keeps the reads in the order of an index, on PostgreSQL", P, [(G, 'READ ONLY; SET LOCAL enable_sort = off";', 'READ ONLY";')], {BATTERY: "rows, not 1000"}),
 ("both of what ends the setting with the read, on PostgreSQL", P, [(G, "SET LOCAL enable_sort", "SET enable_sort"), (G, "read.rollback().await?;\n        Ok(committed_over_of(", "read.commit().await?;\n        Ok(committed_over_of(")], {BATTERY: "after a read"}),
 ("the order of the rows that end with the range, on PostgreSQL", T + ["--lib", "--", ASKS], [(G, """    " >= $4 AND ",
    end_of_row!(),
    " <= $4 ORDER BY ",
    end_of_row!(),
    " LIMIT 1 OFFSET $5)\"""", """    " = $4 LIMIT 1 OFFSET $5)\"""")], {ASKS: "MORE_AT_THE_END_SQL"}),
 ("that no such statement is missed, on PostgreSQL", T + ["--lib", "--", ASKS], [(G, '            ("MORE_SINCE_SQL", MORE_SINCE_SQL),\n', "")], {ASKS: "MORE_SINCE_SQL is not looked at"}),
 ("that an answer is a part, in the engine", E, [(O, "            None if matches!(committed, CommittedOver::Part(_)) => Archived::NotKnown,\n", "")], {ENGINE: "part: true"}),
 ("that a part is not called missing", E, [(O, "        if judged.is_part {\n", "        if false {\n")], {ENGINE: "part: true"}),
]
CASES += [
 ("nothing, with the page that the engine has", R, [(M, "const PAGE: u32 = 100;", "const PAGE: u32 = 10_000;"), (M, "const CROWD: usize = 101;", "const CROWD: usize = 10_001;"), (M, "crowd_the_path(450)", "crowd_the_path(45_000)"), (M, "rig.engine().owed.rows_of_a_page = 100;", "rig.engine().owed.rows_of_a_page = 10_000;")], {}),
 ("the second look at a start", R, [(N, "            if !refused.iter().any(is_refused) {\n                Box::pin(self.owe_what", "            if false && !refused.iter().any(is_refused) {\n                Box::pin(self.owe_what")], {SECOND: "lost"}),
 ("the look where the source reads on", R, [(O, "owed.is_passed = reads_on.is_some_and(|at| at > first);", "owed.is_passed = reads_on.is_some_and(|at| at > first) && false;"), (O, "is_reached = reads_on.is_some_and(|at| at <= first);", "is_reached = true;")], {PRUNED: "rotates: false, starts: false"}),
 ("the same, of a rotated file that the source holds open", R, [(O, "owed.is_passed = reads_on.is_some_and(|at| at > first);", "owed.is_passed = reads_on.is_some_and(|at| at > first) && false;"), (O, "is_reached = reads_on.is_some_and(|at| at <= first);", "is_reached = true;"), (M, "            (false, false, false),\n            (false, false, true),\n            (false, true, false),\n            (true, false, false),\n", "            (true, false, false),\n")], {PRUNED: "rotates: true, starts: false"}),
 ("that a place that is not said is not known, in a pass", R, [(O, "is_reached = reads_on.is_some_and(|at| at <= first);", "is_reached = reads_on.is_none_or(|at| at <= first);")], {PRUNED: "silent: true"}),
 ("that a place that is not said is not known, at a start", R, [(O, "            // The first pass looks again.\n            None => {}\n", "            None => return Ok(()),\n")], {SECOND: ("silent: true", "lost")}),
 ("the new search after a batch that was recorded late", R, [(N, "                self.owed.forget_the_walks_of(source_type, &row.source_name);\n", "")], {LATE: "lost"}),
 ("the new search after a batch that waited for the object store", R, [("crates/vtop-cli/src/engine/late.rs", "            self.owed\n                .forget_the_walks_of(&row.window.start.source_type(), row.window.source());\n", "")], {LATE: "waits for the store"}),
 ("the rows from before the failure, for the digest below a gap", E[:-1] + [GAPS], [(O, 'end - 1..end, ("", ""))', "end - 1..end, failed)")], {GAPS: "the file is kept"}),
 ("that not known is not none, in the engine", R, [(O, "            Newest::NotKnown => {\n                judged.unplaced = missing;\n                return Ok(Ok(judged));\n            }\n", "            Newest::NotKnown => Vec::new(),\n")], {WAITS: "another reason"}),
 ("the walk, in the engine", R, [(O, "            _ => self.newest_of_file(start, placing).await?,\n", "            _ => Newest::Absent,\n")], {LONG_AGO: "starts: true"}),
 ("the look at the rows that were added", A, [(W, "        self.look_at_new_rows(store, source_type, path, inode)\n            .await?;\n", "")], {WALK: "walk.log-015"}),
 ("that a file without a place is not known", A, [(W, "        if was_left_out && !self.files.contains_key(&inode) {", "        if false {")], {WALK: "one place, inode 5"}),
 ("the new beginning after a prune", A, [(W, "                *self = Self::with(self.page, self.most_files, self.only);\n", "                return Ok(Newest::NotKnown);\n")], {WALK: "pruned"}),
 ("that a page without time ends the question", A, [(W, "            if is_over && !self.is_done", "            if false && !self.is_done")], {WALK: "not known"}),
 ("that more rows are not looked at, SQLite", A, [(S, "            match from.is_some() || more {", "            match from.is_some() || more && false {")], {WALK: "of more rows"}),
 ("that more rows are not looked at, on PostgreSQL", P, [(G, "            match from.is_some() || more {", "            match from.is_some() || more && false {")], {BATTERY: "of more rows"}),
]
for F, C, TEST, ON in ((S, L, FOUR, ""), (G, P, BATTERY, ", on PostgreSQL")):
    for part in ("FIRST", "LAST", "ENDING_IN", "ENDING_ABOVE"):
        CASES.append((f"the read OVER_{part}{ON}", C, [(F, FOUR_PARTS, FOUR_PARTS.replace("5", "4")), (F, f"    OVER_{part}_SQL,\n", "")], {TEST: "a row that ends with the range is missing" if (F, part) == (G, "ENDING_IN") else "over 100..200 of 3"}))
    CASES += [
     (f"the look at the rows that end with the range{ON}", C, [(F, "            if !ends.fetch_one(&mut *read).await? {\n", "            if !ends.fetch_one(&mut *read).await? || true {\n")], {TEST: "over 400..500 of 4"}),
     (f"that the answer says it is a part{ON}", C, [(F, "Ok(committed_over_of(over, after, is_part))", "Ok(committed_over_of(over, after, false))")], {TEST: "inode 3, 100..200"} if F == S else {TEST: "missing, "}),
     (f"the limit of each read{ON}", C, [(F, "parts.extend(OVER_PARTS.map(|sql| (sql, limits.nearest)));", "parts.extend(OVER_PARTS.map(|sql| (sql, limits.since)));")], {TEST: "over 100..200 of 3"}),
    ]
    # Rows that do not say what they hold, where not every row is read.
    B = T + ["--lib", "--", "a_long_file", "a_damaged_position"]
    LONG, ODD = "sqlite_reads_where_a_long_file_is_committed_from_by_its_ends", "a_damaged_position_ends_every_read_of_its_source"
    D1, D2, HOW = (LONG, ODD, B) if F == S else (BATTERY, BATTERY, P)
    CASES += [
     (f"the read of the rows without an end{ON}", HOW, [(F, FOUR_PARTS, FOUR_PARTS.replace("5", "4")), (F, "    OVER_WITHOUT_AN_END_SQL,\n", "")], {D1: "end_byte = None"}),
     (f"the read of the rows without a time{ON}", HOW, [(F, "vec![(OVER_WITHOUT_A_TIME_SQL, limits.nearest)]", "Vec::new()")], {D2: "unwrap_err"}),
     (f"that a row of no known file is an error{ON}", HOW, [(F, "over.push(columns::over_of_file(row_to_record(row)?, inode)?);", "over.push(row_to_record(row)?);") if F == S else (F, "let row = columns::over_of_file(row_to_record(row)?, inode)?;", "let row = row_to_record(row)?;")], {D1: "inode = None"}),
     (f"that a row without an end may be over the range{ON}", HOW, [(F, "(json_type(progress_end_json, '$.end_byte') IS NOT 'integer' \\\n", "(0 \\\n") if F == S else (F, "                 ELSE TRUE END \\\n               AND CASE jsonb_typeof(started -> 'start_byte')", "                 ELSE FALSE END \\\n               AND CASE jsonb_typeof(started -> 'start_byte')")], {D1: "end_byte = None"}),
    ]
# What the answers of a part mean beside the rules for the bytes and the birth of a file.
Z = "crates/vtop-cli/src/engine/late.rs"
OLDER = "an_older_committed_batch_does_not_count_beside_one_that_waits"
BELOW = "nothing_is_committed_past_a_failed_range_below"
BAD = "an_object_that_turns_out_to_be_bad_fails_its_batch_then"
CASES += [
 ("nothing, the waiting batches", E[:-1] + [OLDER, BELOW, BAD], [], {}),
 ("that rows that were not read can be of other bytes", E[:-1] + [OLDER], [(O, "        let is_rewritten = none_was_read(&committed)\n            || self", "        let is_rewritten = self")], {OLDER: "a part, the pages"}),
 ("that not known stays so beside a waiting batch", E[:-1] + [OLDER], [(O, "            (None, alone) => alone,\n", "            (None, _) => Archived::No,\n")], {OLDER: "a part, beside one"}),
 ("that not known keeps what is above it waiting", E[:-1] + [BELOW], [(Z, "Ok(archived) => archived.is_yes(),", "Ok(archived) => archived != Archived::No,")], {BELOW: "part: true"}),
 ("that a bad batch of a range that is not known is owed", E[:-1] + [BAD], [(Z, "        if archived.is_yes() {\n", "        if archived != Archived::No {\n")], {BAD: "part: true"}),
 ("the guard for an older committed batch", E[:-1] + [OLDER], [(O, "let rows = rows.filter(|(row, by)| by.at > of.at || row.state == BatchState::Verified);", "let rows = rows.filter(|(row, by)| by.at > of.at || row.state != BatchState::Failed);")], {OLDER: "beside one that waits"}),
]
# What an answer of which rows were left out means to the callers.
BESIDE = "a_batch_that_waits_counts_beside_rows_that_are_a_part"
NO_PROOF = "the_pages_of_a_batch_that_waits_are_no_proof_when_no_row_was_read"
UNSAID = "a_range_that_a_waiting_batch_holds_is_not_said_to_be_read_again"
ONLY_WHERE = "a_range_is_said_to_be_read_again_only_where_it_is"
DIGEST = "the_digest_below_a_gap_is_what_all_rows_there_say"
X = E[:-1]
TOO_SOON = (O, "            Archived::NotKnown => return Ok(Settled::NotKnown),\n", "            Archived::NotKnown => {\n                say_not_known(rec, IS_READ_AGAIN);\n                return Ok(Settled::NotKnown);\n            }\n")
CASES += [
 ("nothing, what a part means", X + [BESIDE, NO_PROOF, UNSAID, ONLY_WHERE, DIGEST], [], {}),
 ("that the pages prove nothing against the file when no row was read", X + [NO_PROOF], [(O, "judged.is_rewritten || none_was_read(&committed);", "judged.is_rewritten;")], {NO_PROOF: "no row read, the pages"}),
 ("that a waiting batch holds a range that is not known, at a start", X + [BESIDE], [(Z, "if !alone.is_yes() || proof == Proof::Shown", "if alone == Archived::No || proof == Proof::Shown")], {BESIDE: "part: true: at a start"}),
 ("the same, in the running engine", X + [BESIDE], [(O, "            (Archived::Yes(proof), _) => Held::By(Holds::Verified, proof),\n", "            (Archived::Yes(proof), Archived::No) => Held::By(Holds::Verified, proof),\n")], {BESIDE: "the pages, a part"}),
 ("the line for a try that stays open", X + [BESIDE], [(O, "                    say_not_known(row, STAYS_OPEN);\n", "")], {BESIDE: "part: true: said"}),
 ("that the line waits for a waiting batch", X + [UNSAID], [TOO_SOON], {UNSAID: "File"}),
 ("that the line waits for the file", X + [ONLY_WHERE], [TOO_SOON], {ONLY_WHERE: "File, archived"}),
 ("that the line is not for a range that was written again", X + [ONLY_WHERE], [(O, "Settled::NotKnown) && !is_rewritten {", "Settled::NotKnown) && (!is_rewritten || true) {")], {ONLY_WHERE: "File, written again"}),
 ("the line for a range that is handed back", X + [ONLY_WHERE], [(N, "                        owed::say_not_known(&rec, owed::IS_READ_AGAIN);\n", "")], {ONLY_WHERE: "File, handed back"}),
 ("the line for a range that is owed", E, [(O, "            say_not_known(rec, IS_READ_AGAIN);\n", "")], {ENGINE: "part: true, gone: false"}),
 ("that there is no digest when no row was read", X + [DIGEST], [(O, "        if none_was_read(&committed) {\n            return Ok(None);\n        }\n", "")], {DIGEST: "one before: no committed row was read"}),
 ("that a part with rows has the digest", X + [DIGEST], [(O, "        if none_was_read(&committed) {\n", "        if matches!(committed, CommittedOver::Part(_)) {\n")], {DIGEST: "a part with the row"}),
]
def apply(edits):
    for path, old, new in edits:
        with open(path) as f: text = f.read()
        if text.count(old) != 1: sys.exit(f"{path}: {text.count(old)} times: {old}")
        with open(path, "w") as f: f.write(text.replace(old, new))
def reset(): subprocess.run(["git", "checkout", "-q", "--", "crates"], check=True)
if subprocess.run(["git", "diff", "--quiet", "--", "crates"]).returncode: sys.exit("unstaged changes in crates")
dry, bad = "--dry" in sys.argv, []
import os, re
CASES = [case for case in CASES if re.search(os.environ.get("ONLY", ""), case[0])]
KIND = os.environ.get("KIND", "")
CASES = [case for case in CASES if not KIND or (KIND == "engine") == ("vtop-cli" in case[1])]
part, parts = map(int, os.environ.get("PART", "0/1").split("/"))
CASES = CASES[part::parts]
assert CASES
for name, command, edits, tests in CASES:
    apply(edits)
    if dry: reset(); continue
    print(f"\n===== without: {name}", flush=True)
    if command == P:
        # A case can leave a row there that the next one trips over.
        psql = os.environ["VTOP_TEST_PG_EXEC"].split() + ["psql", "-q", "-U", "vtop", "-d", "vtop", "-c", "DROP TABLE IF EXISTS batches, audit_events CASCADE"]
        subprocess.run(psql, check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    run = subprocess.run(command, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    reset()
    failed = [l.split()[1] for l in run.stdout.splitlines() if l.startswith("test ") and l.endswith("... FAILED")]
    print(f"exit {run.returncode}; failed:", *failed, sep="\n    ", flush=True)
    ok = run.returncode == (101 if tests else 0) and "could not compile" not in run.stdout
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
