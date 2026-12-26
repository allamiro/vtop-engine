"""Take out each part of the change alone and check that its tests fail, for the reason given."""
import subprocess, sys
C = ["cargo", "test", "-p", "vtop-cli", "--no-default-features", "--lib", "--locked", "--no-fail-fast", "--", "archive_check::"]
A = "crates/vtop-cli/src/archive_check.rs"
ONCE = "the_ledger_is_read_once_for_a_copy_and_once_more_for_each_copy_of_one"
LONG = "a_long_history_is_read_a_page_at_a_time"
SAME = "the_answers_are_those_of_every_row_on_sqlite"
KEPT = "a_file_is_kept_while_a_range_that_was_read_is_not_archived"
OTHERS = "what_becomes_of_the_batches_of_other_files_changes_no_answer"
PRUNED = "a_row_pruned_while_it_is_looked_for_leaves_no_answer_on_sqlite"
INSTANT = "no_row_of_one_instant_is_passed_over_on_sqlite"
CASES = [
 ("nothing", C, [], {}),
 ("the most names", C, [(A, "None if self.names.len() == MOST_NAMES => {", "None if self.names.len() == usize::MAX => {")],
  {"a_file_archived_under_too_many_names_is_kept": "left: There"}),
 ("the rows that were not held", C, [(A, "            self.more_endings = true;\n", "")],
  {"a_copy_is_found_among_many_texts_of_the_same_length": "33 later ones"}),
 ("the next page", C, [(A, "            self.has_more = rows.len() == page as usize;\n", "            self.has_more = rows.len() > page as usize;\n")],
  # The sum of the rows that the scan saw shows it.
  {LONG: "left: Unknown"}),
 ("the end at the oldest row", C, [(A, "                if row.created_at < self.oldest.0 {\n", "                if row.created_at < self.path {\n")],
  {"the_rows_before_a_file_are_not_read": "left: (1, true)"}),
 ("where the rows end", C, [(A, "!self.asked.contains(&to) && seen.ends.has(to)", "!self.asked.contains(&to) && (seen.ends.has(to) || to > 0)")],
  {ONCE: "renamed, the first pruned"}),
 ("the names of an original in the same scan", C, [(A, "        range.inode.filter(|inode| self.inodes.insert(*inode))\n", "        None\n")],
  {ONCE: "a copy of a renamed file"}),
 # Finding 1 of the review: rows of one instant.
 ("the rest of the newest instant", C, [(A, "below: (format!(\"{first}~\"), String::new()),", "below: (first.to_owned(), String::new()),")],
  {INSTANT: "[0, 1, 2]"}),
 ("the rest of the oldest instant", C, [(A, "                if row.created_at < self.oldest.0 {\n", "                if row.created_at <= self.oldest.0 {\n")],
  {INSTANT: "[0, 1, 2]"}),
 ("the rows of one instant in one order", C, [(A, "            instant.push(row);\n", "            instant.push(row);\n            noted.offer(&mut instant);\n")],
  {INSTANT: "[0, 1, 2]"}),
 ("the rows of an original of the same instant", C, [
   (A, "        for row in &*instant {\n            let Some(range) = Range::of(row).filter(", "        let mut later = Vec::new();\n        for row in &*instant {\n            let Some(range) = Range::of(row).filter("),
   (A, "                    self.inodes.entry(inode).or_default().push(n);\n", "                    later.push((inode, n));\n"),
   (A, "                self.searches[n].offer_name(&row, &range);\n            }\n        }\n", "                self.searches[n].offer_name(&row, &range);\n            }\n        }\n        for (inode, n) in later {\n            self.inodes.entry(inode).or_default().push(n);\n        }\n")],
  {INSTANT: '("/a", (0, 150))'}),
 ("the ids of the endings that were looked at", C, [(A, "row.created_at > *at || row.created_at == *at && ids.contains(&row.batch_id)", "row.created_at >= *at || ids.contains(&row.batch_id)")],
  {INSTANT: "assertion"}),
 # Finding 2: a row pruned while it was looked for.
 ("no answer when the row is gone", C, [(A, "                return Err(Err(changed()));\n            };\n", "                continue;\n            };\n")],
  {PRUNED: ("left: There", "a copy, and the row it was read on from")}),
 ("the rows that the pages gave", C, [(A, "any(|name| name.missing != 0)", "any(|name| name.missing != 0 && name.path.is_empty())")],
  {PRUNED: ("left: There", "a copy, and rows of its original under an earlier name")}),
 ("the rows above an ending", C, [(A, "above.unwrap_or_default()", "above.map_or(0, |_| 0)")],
  {PRUNED: ("left: Unknown", "a copy, whose original held something else later")}),
 ("the rows that a later scan sees again", C, [(A, "ends.any(|to| differs(&first.ends, &now.ends, *to))", "ends.any(|to| differs(&first.ends, &now.ends, *to) && *to == 0)")],
  {PRUNED: ("left: There", "a copy of a copy")}),
 ("the other rows of an original that a later scan finds", C, [(A, "if ending.has_changed && !held.file.open.is_empty() {", "if ending.has_changed && held.file.open.len() > 9 {")],
  {PRUNED: ("left: There", "a copy of a copy, and the rows overlap")}),
 ("the retired rows that a later scan sees again", C, [(A, "            self.originals.iter().any(is_other)\n", "            self.originals.iter().any(is_other) && self.asked.is_empty()\n")],
  {PRUNED: "renamed, and a batch was retired"}),
 ("rows that are newer than the first scan", C, [(A, "if row.created_at <= *newest {", "if row.created_at <= *newest || !newest.is_empty() {")],
  {PRUNED: ("left: Unknown", "a copy of a copy")}),
 ("the rows of every state", C, [(A, "                noted.now.add(&row);\n", "                if row.state == BatchState::SourceCommitted {\n                    noted.now.add(&row);\n                }\n")],
  {PRUNED: ("left: Unknown", "a copy of a copy")}),
 ("the first page of the rows", C, [(A, "page.filter(|page| page.len == ContentFingerprint::MAX_LEN as u64)", "page.filter(|page| page.len == 0)")],
  {OTHERS: "left: Unknown"}),
 ("the rows of its own path", C, [(A, "seen.is_some_and(|(_, sum)| sum != 0)", "seen.is_some_and(|(_, sum)| sum != 0 && file.batches == 0)")],
  {PRUNED: ("left: There", "its own path")}),
 # Finding 5: names that cannot count.
 ("only names that are shown", C, [(A, "None if !has_page && !self.endings.iter().any(is_shown) => {", "None if !has_page && !covers => {")],
  {"names_that_nothing_shows_to_be_of_the_file_are_not_noted": "64 other names"}),
 # Finding 8, and the other limits: what is left out leaves no answer.
 ("the name that was left out", C, [(A, "                self.left_out |= has_page;\n", "")],
  {"a_name_that_was_left_out_can_be_that_of_a_row_without_a_page": "left: There"}),
 ("more rows of one instant than are looked at together", C, [(A, "if instant.len() == MOST_OF_ONE_INSTANT {", "if instant.len() == usize::MAX {")],
  {"too_many_rows_of_one_instant_leave_no_answer": "left: There"}),
 ("the limit of scans", C, [(A, "self.send(search.file, Err(why.clone())).await;\n        }\n        MOST_SCANS", "self.send(search.file, if why.to_string().is_empty() { Err(why.clone()) } else { Ok(None) }).await;\n        }\n        MOST_SCANS")],
  {"a_copy_is_found_among_many_texts_of_the_same_length": "left: There"}),
 # With the change that keeps a file for a batch that is not archived.
 ("the unfinished batches of an original", C, [(A, "                    held.file.waits_for(other, &theirs, &open);\n", "                    let _ = (other, &theirs, &open);\n")],
  {KEPT: "a copy, whose original failed"}),
 ("a later batch of another name", C, [(A, "            held.file.archived(&row, &range);\n", "            take_out(&mut held.file.open, range.start, range.end);\n"), (A, "if self.file.archived(&row, &range) {\n                taken", "if take_out(&mut self.file.open, range.start, range.end) {\n                taken")],
  {KEPT: "renamed, and read again before that"}),
 ("rows that only a waiting batch needs", C, [(A, "        if self.file.needs(range) {\n            let name", "        if covers {\n            let name")],
  {KEPT: "read again under another name, and the first rows are gone"}),
 ("the scan for retired batches", C, [(A, "let has_retired = originals.any(|inode| seen.retired.has(*inode));", "let has_retired = originals.any(|inode| seen.retired.has(*inode)) && self.more_names;")],
  {KEPT: "retired by the position"}),
 ("the retired batches of an original", C, [(A, "            search.originals.extend(original);\n", "")],
  {KEPT: "a copy, whose original was retired by the position"}),
 ("the limit of retired batches", C, [(A, "            self.more_retired = true;\n", "")],
  {"too_many_retired_batches_leave_no_answer": "left: There"}),
 ("no scan where nothing was retired", C, [(A, "        self.seen.retired.add(inode);\n", ""), (A, "seen.retired.has(*inode)", "!seen.retired.has(*inode)")],
  {ONCE: "renamed, the first pruned"}),
 ("the first page", C, [(A, "(same_page != Some(false)).then_some(same_page.is_some())", "Some(same_page.is_some())")],
  {"rows_of_what_the_original_held_at_other_times_are_not_kept": "log-00049"}),
 ("the bytes of the file", C, [(A, "            if !is_of_file {\n                continue;\n            }\n            self.shown", "            if !is_of_file && self.file.open.is_empty() {\n                continue;\n            }\n            self.shown")],
  {SAME: "history "}),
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
