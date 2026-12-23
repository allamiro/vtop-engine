"""Plant one fault in the check of a changed spool: guard_faults.py NAME. Without a name, list them."""
import sys
A = "crates/vtop-adapters/src/syslog_spool_source.rs"
E = "crates/vtop-cli/src/engine.rs"
C = "crates/vtop-core/src/compression.rs"
P = "crates/vtop-state/src/pg_store.rs"
S = "crates/vtop-state/src/sqlite_store.rs"
FAULTS = {
    "never-changed": (A, "self.size != Some(md.len()) || ctime.is_some_and(|ctime| ctime > self.created_at)", "{ let _ = ctime; false }"),
    "size-not-looked-at": (A, "self.size != Some(md.len()) || ctime", "ctime"),
    "ctime-not-looked-at": (A, " || ctime.is_some_and(|ctime| ctime > self.created_at)", " || ctime.is_some_and(|_| false)"),
    "always-holds": (A, "Ok((!holds).then_some(", "Ok((!holds && false).then_some("),
    "never-holds": (A, "Ok((!holds).then_some(", "Ok((!holds || true).then_some("),
    "checks-not-charged": (A, "        let checked = job.checked;\n", "        let checked = 0 * job.checked;\n"),
    "unreadable-is-settled": (A, "                SeedState::Undecided\n", "                SeedState::Settled\n"),
    "gone-is-settled": (A, "std::io::ErrorKind::NotFound => SeedState::Gone", "std::io::ErrorKind::NotFound => SeedState::Settled"),
    "verified-not-checked-itself": (E, ") = (to_commit, digest, &rec.progress_end)", ") = (to_commit && false, digest, &rec.progress_end)"),
    "unrecorded-goes-on": (E, "            return Err(error);\n        }\n        summary.still_pending += 1;\n        self.count_refused", "            return Ok(());\n        }\n        summary.still_pending += 1;\n        self.count_refused"),
    "first-read-does-not-check": (A, "(None, Some(proof)) => {", "(None, Some(proof)) if false => {"),
    "answers-while-unproven": (A, "if c.unproven.is_some() {\n            return None;", "if c.unproven.is_some() && false {\n            return None;"),
    "reason-not-looked-at": (E, "rec.error_message.as_deref() == Some(RANGE_NOT_IN_ITS_SPOOL)", "rec.error_message.as_deref() == Some(\"\")"),
    "reason-worded-anew": (E, "\"the spool is not known to hold this range any more\"", "\"the spool may not hold this range\""),
    "refused-is-handed-back": (E, "if !to_commit && (spool != SeedState::Settled || left) {", "if !to_commit && left {"),
    "verified-moves-the-source": (E, "verified.push((rec, recheck, spool != SeedState::Refused));", "verified.push((rec, recheck, true));"),
}
if len(sys.argv) < 2:
    print("\n".join(FAULTS)); sys.exit()
path, old, new = FAULTS[sys.argv[1]]
text = open(path, encoding="utf-8").read()
assert text.count(old) == 1, (sys.argv[1], text.count(old))
open(path, "w", encoding="utf-8").write(text.replace(old, new))
