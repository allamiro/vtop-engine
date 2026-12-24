"""Plant one fault in the bounded spool pass: faults.py NAME. Without a name, list them."""
import sys
A = "crates/vtop-adapters/src/syslog_spool_source.rs"
E = "crates/vtop-cli/src/engine.rs"
F = "crates/vtop-adapters/src/file_source.rs"
FAULTS = {
    "budget-ignored": (A, "let budget = limit.map(PassBudget::new);", "let budget = limit.filter(|_| false).map(PassBudget::new);"),
    "engine-sets-no-limit": (E, "files.limit_next_pass(Some(file_room), continuing);",
        "files.limit_next_pass(Some(file_room).filter(|_| *source_type != SourceType::SyslogSpool), continuing);"),
    "left-behind-not-filled": (E, "                left.deferred\n                    .extend(deferred.filter_map(|&i| sources.get(i).cloned()));",
        "                if *source_type != SourceType::SyslogSpool {\n                left.deferred\n                    .extend(deferred.filter_map(|&i| sources.get(i).cloned())); }"),
    "one-queue": (A, "jobs.into_iter().partition(SpoolJob::begun)", "jobs.into_iter().partition(|_| false)"),
    "heads-do-not-alternate": (A, "if std::mem::take(&mut self.fresh_first) {", "if std::mem::take(&mut self.fresh_first) && false {"),
    "begun-queue-starts-over": (A, "self.resume_begun = first(true);", "self.resume_begun = first(true).filter(|_| false);"),
    "fresh-queue-starts-over": (A, "self.resume_fresh = first(false);", "self.resume_fresh = first(false).filter(|_| false);"),
    "cuts-ignore-the-room": (A, "let mut room = budget.map_or(usize::MAX, PassBudget::bytes_left);", "let _ = budget.map(PassBudget::bytes_left); let mut room = usize::MAX;"),
    "late-reads-not-charged": (A, "Some(got) if !turn.keep(got).await => JobOutcome::Deferred,", "Some(got) if !turn.keep(got).await && false => JobOutcome::Deferred,"),
    "every-spool-takes-a-turn": (A, "want: (want > 0).then(||", "want: true.then(||"),
    "replaced-charged-above-cursor": (A, "if same && current.file_size >= start {", "if (same || true) && current.file_size >= start {"),
    "loss-not-noted": (A, "if !self.waiting.is_empty() {", "if !self.waiting.is_empty() && false {"),
    "held-buffers-count-as-new": (A, "file: !continuing.contains(&job.path),", "file: !continuing.contains(&job.path) || true,"),
    "more-not-noted": (A, "        if at_end {\n            self.read_in_part.remove", "        if at_end || true {\n            self.read_in_part.remove"),
    "more-not-noted-files": (F, "if at_end || verbatim {", "if at_end || verbatim || true {"),
    "refused-first-batch-not-begun": (A, "self.start > 0 || self.last_seen.is_some()", "self.start > 0"),
    "refused-first-batch-in-the-fresh-queue": (A, "begun: job.begun(),", "begun: job.start > 0,"),
    "gone-kept-in-part": (A, "self.read_in_part.iter().filter(there).count()", "{ let _ = there; self.read_in_part.len() }"),
    "gone-kept-in-part-files": (F, "self.read_in_part.iter().filter(there).count()", "{ let _ = there; self.read_in_part.len() }"),
    "more-noted-for-unfinished-line": (A, "at_end: no_more_lines || pos", "at_end: pos"),
    "more-noted-for-unfinished-line-files": (F, "at_end: no_more_lines || pos", "at_end: pos"),
}
if "fn take_at_end" in open(E, encoding="utf-8").read():  # main only: a read without records is "at its end" (#1162)
    FAULTS["deferred-is-an-empty-read"] = (A, "JobOutcome::Deferred => Ok(Vec::new()),", """JobOutcome::Deferred => {
                    let seen = Self::seen_of(&std::fs::metadata(&path).unwrap());
                    let at = Self::marker(&path, &seen, 0, 0);
                    Ok(vec![ReadResult { progress_start: at.clone(), progress_end: at, records: Vec::new(), first_timestamp: None, last_timestamp: None, verbatim: false }])
                }""")
if len(sys.argv) < 2:
    print("\n".join(FAULTS)); sys.exit()
path, old, new = FAULTS[sys.argv[1]]
text = open(path, encoding="utf-8").read()
assert text.count(old) == 1, (sys.argv[1], text.count(old))
open(path, "w", encoding="utf-8").write(text.replace(old, new))
