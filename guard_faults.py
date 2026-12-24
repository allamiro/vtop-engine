"""Plant one fault in the check of a changed spool: guard_faults.py NAME. Without a name, list them."""
import sys
A = "crates/vtop-adapters/src/syslog_spool_source.rs"
E = "crates/vtop-cli/src/engine.rs"
C = "crates/vtop-core/src/compression.rs"
P = "crates/vtop-state/src/pg_store.rs"
S = "crates/vtop-state/src/sqlite_store.rs"
M = "crates/vtop-state/src/models.rs"
FAULTS = {
    "never-changed": (A, "    fn changed(&self, md: &std::fs::Metadata) -> bool {\n", "    fn changed(&self, md: &std::fs::Metadata) -> bool {\n        if true {\n            return false;\n        }\n"),
    "size-not-looked-at": (A, "        self.size != Some(md.len())\n            || ctime", "        ctime"),
    "ctime-not-looked-at": (A, "            || ctime.is_some_and(|ctime| ctime > self.created_at)\n", "            || ctime.is_some_and(|_| false)\n"),
    "row-ahead-of-the-clock-is-trusted": (A, "            || self.created_at > Utc::now()\n", ""),
    "always-holds": (A, "Ok(Some(holds && still))", "Ok(Some(true || holds && still))"),
    "never-holds": (A, "Ok(Some(holds && still))", "Ok(Some(false && holds && still))"),
    "not-looked-at-again": (A, "let still = untouched ||", "let still = true || untouched ||"),
    "cut-short-is-settled": (A, "Some(why @ Discontinuity::Truncated { .. }) => return Ok(Checked::Not(why)),\n                ", ""),
    "unread-holds-nothing": (E, "                rewinds.hold(&rec.progress_start);\n                summary.still_pending += 1;\n                spans::decide(&row, \"held_spool_unread\");\n", "                summary.still_pending += 1;\n                spans::decide(&row, \"held_spool_unread\");\n"),
    "any-change-refuses": (A, "let still = untouched || (now.len()", "let still = untouched || (false && now.len()"),
    "last-reads-start": (M, "Some(ProgressMarker::spanning(&first, &last))", "Some({ let _ = &first; last })"),
    "start-of-another-spool": (M, "Some(ProgressMarker::spanning(&first, &last))", "Some({ let _ = &last; first })"),
    "left-holds-nothing": (E, "                if !passed {\n", "                if false && !passed {\n"),
    "left-holds-for-good": (E, "                if !passed {\n", "                if true || !passed {\n"),
    "left-in-a-missing-spool-is-passed": (E, "let passed = spool == SeedState::Settled && ", "let passed = "),
    "verified-and-gone-holds-nothing": (E, "                        self.leave_unarchived(&rec, &mut summary).await?;\n                        rewinds.hold(&rec.progress_start);\n", "                        self.leave_unarchived(&rec, &mut summary).await?;\n"),
    "older-row-passes": (E, "        if range.created_at <= rec.created_at {\n", "        if false {\n"),
    "same-time-is-later": (E, "        if range.created_at <= rec.created_at {\n", "        if range.created_at < rec.created_at {\n"),
    "order-of-writing-not-asked": (E, "            Ok(before) => before.then_some(newest),\n", "            Ok(_) => Some(newest),\n"),
    "refused-is-recorded": (E, "if held && !move_source && self.archived_since(&newest, &rec).await.is_none() {", "if false && held {"),
    "refused-waits-for-good": (E, "if held && !move_source && self.archived_since(&newest, &rec).await.is_none() {", "if held && !move_source {"),
    "checks-not-charged": (A, "        let checked = job.checked;\n", "        let checked = 0 * job.checked;\n"),
    "unreadable-is-settled": (A, "                SeedState::Undecided\n", "                SeedState::Settled\n"),
    "gone-is-settled": (A, "std::io::ErrorKind::NotFound => SeedState::Gone", "std::io::ErrorKind::NotFound => SeedState::Settled"),
    "verified-not-checked-itself": (E, "if next_recovery_action(rec.state) != RecoveryAction::RetrySourceCommit {\n            return None;", "if true {\n            return None;"),
    "unrecorded-goes-on": (E, "            return Err(error);\n        }\n        summary.still_pending += 1;\n        self.count_refused", "            return Ok(());\n        }\n        summary.still_pending += 1;\n        self.count_refused"),
    "first-read-does-not-check": (A, "(None, Some((proof, stop))) => match", "(None, Some((proof, stop))) if false => match"),
    "answers-while-unproven": (A, "if c.unproven.is_some() {\n            return None;", "if c.unproven.is_some() && false {\n            return None;"),
    "reason-not-looked-at": (E, "rec.error_message.as_deref() == Some(RANGE_NOT_IN_ITS_SPOOL)", "rec.error_message.as_deref() == Some(\"\")"),
    "reason-worded-anew": (E, "\"the spool is not known to hold this range any more\"", "\"the spool may not hold this range\""),
    "refused-is-handed-back": (E, "if !to_commit && (spool != SeedState::Settled || marked(&rec)) {", "if !to_commit && marked(&rec) {"),
    "verified-moves-the-source": (E, "let move_source = spool != SeedState::Refused;", "let move_source = true;"),
    "checks-not-said": (A, "if !to_check.is_empty() && self.checking_since.is_none() && !stopping() {", "if false && !to_check.is_empty() {"),
    "stop-ignored-in-pass": (E, "                                stop.store(true, Ordering::Relaxed);\n", "                                let _ = stop;\n"),
    "stop-in-pass-forgotten": (E, "                            asked = Some(cause);\n", "                            let _: &str = cause;\n"),
    "stop-forgotten-in-the-flush": (E, "        self.shutting_down = true;\n", "        self.shutting_down = true;\n        if let Some(stop) = self.spool_checks_stop(&SourceType::SyslogSpool) {\n            stop.store(false, Ordering::Relaxed);\n        }\n"),
    "stopped-is-holds": (A, "None => Checked::Stopped,", "None => Checked::Holds,"),
    "stopped-is-another": (A, "None => Checked::Stopped,", "None => Checked::Not(Discontinuity::NotTheArchived { start: self.start_byte, end: self.end_byte }),"),
    "stopped-is-an-error": (A, "            Err(_) if stop.load(Ordering::Relaxed) => Ok(None),\n", ""),
    "stop-seen-only-before-the-range": (A, "        let range = std::io::Read::take(UntilStopped { spool, stop }, self.length());\n", "        if stop.load(Ordering::Relaxed) {\n            return Ok(None);\n        }\n        let go_on = AtomicBool::new(false);\n        let range = std::io::Read::take(UntilStopped { spool, stop: &go_on }, self.length());\n"),
    "stopped-keeps-its-room": (A, "            budget.settle(want, file, None);\n", "            budget.settle(want, file, Some(checked));\n"),
    "stop-ignored-in-checks": (E, "                summary.stopped_by = stop();\n", "                let _ = &mut stop;\n"),
    "stop-seen-after-a-decision": (E, "            let to_commit = action == RecoveryAction::RetrySourceCommit;\n", "            let to_commit = action == RecoveryAction::RetrySourceCommit;\n            if checking && summary.still_pending + summary.replay_required > 0 {\n                summary.stopped_by = stop();\n                if summary.stopped_by.is_some() {\n                    return Ok(summary);\n                }\n            }\n"),
    "stop-looked-at-without-a-check": (E, "            if checking {\n                summary.stopped_by", "            if true {\n                summary.stopped_by"),
}
# Only where the engine knows a recreated topic.
if "fn source_replaced(" in open(E, encoding="utf-8").read():
    FAULTS["replaced-topic-is-held"] = (E, "holds_back(&rec.progress_start) && !self.source_replaced(&rec);", "holds_back(&rec.progress_start);")
if len(sys.argv) < 2:
    print("\n".join(FAULTS)); sys.exit()
path, old, new = FAULTS[sys.argv[1]]
text = open(path, encoding="utf-8").read()
assert text.count(old) == 1, (sys.argv[1], text.count(old))
open(path, "w", encoding="utf-8").write(text.replace(old, new))
