//! VERIFIED batches whose objects could not be read when the engine started
//! ([`crate::engine::late`]): committed once the store shows that they are good,
//! in the order of their ranges, and called lost only when they are.
//!
//! The scenarios of the table that are named after the store ask all four
//! sources. Here are the cases that a file or a spool alone can have, or that
//! need no broker to be shown.

use super::*;
use crate::engine::late::Holders;
use crate::engine::owed::{keep_file, Archived, LetGo, Lost, Proof};
use std::sync::atomic::Ordering::Relaxed;

const FILES: [Source; 3] = [Source::File, Source::WholeFile, Source::SyslogSpool];

/// A batch is two lines, or one read of a whole file.
pub(super) fn in_pairs(source: Source) -> impl Fn(&mut VtopConfig) {
    move |cfg| {
        cfg.batching.max_records = if source == Source::WholeFile { 1 } else { 2 };
        cfg.batching.max_concurrent_batches = 8;
    }
}

/// The scenarios of the table that are named after the store.
pub(super) async fn observe(source: Source, scenario: Scenario, tag: &str, fault: bool) -> Outcome {
    let mut rig = Rig::new(source, tag, &[APP], in_pairs(source)).await;
    Box::pin(rig.end_before_the_commit(&["first", "second"], None)).await;
    let gone = scenario != Scenario::StoreUnreadableAtStart;
    if fault {
        rig.store.silence(Silence::Forbidden, "");
        if gone {
            rig.take_away(APP).await;
        }
    }
    if gone && source == Source::Kafka {
        rig.write(APP, "new", 2).await;
    }
    for start in 1..=2 {
        rig.start().await;
        if fault {
            if !gone || source == Source::Kafka {
                // What is read meanwhile is refused at its read-back.
                rig.passes_until_logged("instead of overwriting it").await;
            }
            for _ in 0..3 {
                let _ = rig.pass(true).await;
            }
            let rows = rig.rows().await;
            let waiting = rows.iter().filter(|r| r.state == BatchState::Verified);
            assert_eq!(waiting.count(), 2, "start {start}: {rows:#?}");
        }
        if start == 1 {
            rig.stop();
        }
    }
    if fault && scenario == Scenario::ObjectMissingAfterTheStart {
        let row = rig.verified(1).await;
        let uri = row.object_uri.unwrap();
        rig.store.inner.delete_object(&uri).await.unwrap();
        rig.store.speak();
        rig.ask_until("the batch failed", |rows| {
            let of = rows.iter().find(|r| r.batch_id == row.batch_id);
            of.is_some_and(|r| r.state == BatchState::ReplayRequired)
        })
        .await;
    } else {
        rig.store.speak();
        Box::pin(rig.ask_until_archived()).await;
        rig.ask_until("no batch waits", |rows| {
            rows.iter().all(|r| r.state != BatchState::Verified)
        })
        .await;
    }
    rig.outcome().await
}

/// [`Scenario::StoreAwayThenSourceGone`]. Every row is closed after the restart.
pub(super) async fn store_away(source: Source, tag: &str, fault: bool) -> Outcome {
    let mut rig = Rig::new(source, tag, &[APP], in_pairs(source)).await;
    Box::pin(rig.end_before_the_commit(&["first", "second"], None)).await;
    if fault {
        rig.store.shut(Silence::Forbidden);
    }
    rig.start().await;
    if fault {
        Box::pin(rig.re_reads_fail()).await;
        rig.take_away(APP).await;
    }
    if source == Source::Kafka {
        rig.write(APP, "new", 2).await;
    }
    if fault {
        for _ in 0..3 {
            let _ = rig.pass(true).await;
        }
    }
    rig.store.speak();
    Box::pin(rig.ask_until_archived()).await;
    let outcome = Box::pin(rig.over_a_restart()).await;
    for row in rig.rows().await {
        assert!(row.state.is_terminal(), "{} is {}", row.batch_id, row.state);
    }
    outcome
}

impl Rig {
    /// Passes until a batch failed that ends where the last VERIFIED one does.
    pub(super) async fn re_reads_fail(&mut self) {
        self.passes_until("the re-reads failed", |rows| {
            let ends = |state: fn(BatchState) -> bool| {
                let of = rows.iter().filter(move |r| state(r.state));
                of.map(|r| end_position(&r.progress_end)).max()
            };
            let failed = ends(|s| matches!(s, BatchState::Failed | BatchState::ReplayRequired));
            failed.is_some() && failed >= ends(|s| s == BatchState::Verified)
        })
        .await;
    }

    /// From now on the ledger has too many rows at the path to read them all for
    /// what is committed over a range, and those it reads hold nothing of it.
    async fn reads_a_part(&mut self) {
        let ledger = FaultyLedger::install(self.engine(), &[]).await;
        ledger.only_part.store(true, Relaxed);
    }

    /// The ledger has `rec` as the open row of a batch that failed.
    pub(super) async fn leave_a_failed_row(&mut self, rec: &BatchRecord) {
        let rec = BatchRecord {
            state: BatchState::Batching,
            object_uri: None,
            resume: None,
            ..rec.clone()
        };
        let store = self.engine().store.clone();
        store.save_batch_state(&rec).await.unwrap();
        for to in [BatchState::Sealed, BatchState::Failed] {
            let patch = BatchPatch::default();
            let written = store.update_batch_state(&rec.batch_id, to, &patch).await;
            written.unwrap();
        }
    }

    /// From now on the file of a range that was given up is not waited for: a pass
    /// that finds it gone owes nothing of it.
    fn waits_for_no_file(&mut self) {
        self.engine().owed.gone_for = Duration::ZERO;
    }

    /// Wait until every batch under way has ended, and make no pass: the next one
    /// would begin another re-read, as long as they fail.
    async fn until_none_is_running(&mut self) {
        let deadline = Instant::now() + Duration::from_secs(60);
        let runs = |entry: &InFlight| entry.task.as_ref().is_some_and(|t| !t.is_finished());
        while self.engine().inflight.values().flatten().any(runs) {
            assert!(Instant::now() < deadline, "a batch still runs after 60 s");
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    }

    /// The store that was shut answers reads again and still takes no write, so a
    /// re-read goes on failing: also one that could name the object it had.
    fn only_reads(&self) {
        *self.store.silent.lock().unwrap() = None;
        for _ in 0..1_000 {
            self.store.refuse_head_once("");
        }
    }

    /// It takes writes again too.
    fn reads_and_writes(&self) {
        self.store.refused_heads.lock().unwrap().clear();
        self.store.speak();
    }

    /// Each of `groups` is a batch of two lines whose object is stored and
    /// VERIFIED, but for `failed`, which the store refuses. The engine ends
    /// before it commits any. The VERIFIED rows, by range.
    pub(super) async fn end_before_the_commit(
        &mut self,
        groups: &[&'static str],
        failed: Option<&str>,
    ) -> Vec<BatchRecord> {
        self.end_before_the_commit_of(groups, failed, 20).await
    }

    async fn end_before_the_commit_of(
        &mut self,
        groups: &[&'static str],
        failed: Option<&str>,
        len: usize,
    ) -> Vec<BatchRecord> {
        let gate = self.store.gate("");
        for (n, group) in groups.iter().enumerate() {
            if failed == Some(*group) {
                let start = match self.source {
                    Source::File | Source::WholeFile | Source::SyslogSpool => {
                        format!("-b{}-", n * 2 * len)
                    }
                    Source::Kafka => format!("-p0-{}-", n * 2),
                };
                self.store.refuse_once(&start);
            }
            self.write_lines(APP, group, 2, len).await;
            self.passes_until("a batch is sealed", |rows| rows.len() == n + 1)
                .await;
        }
        self.verify_and_stop(gate, usize::from(failed.is_some()))
            .await
    }

    /// Let the batches through that wait at `gate`, and end the engine once each
    /// is VERIFIED, or is one of the `failed`. It has committed none.
    async fn verify_and_stop(
        &mut self,
        gate: Arc<tokio::sync::Semaphore>,
        failed: usize,
    ) -> Vec<BatchRecord> {
        gate.add_permits(1_000_000);
        let deadline = Instant::now() + Duration::from_secs(60);
        let is_done = |row: &BatchRecord| {
            matches!(
                row.state,
                BatchState::Verified | BatchState::Failed | BatchState::ReplayRequired
            )
        };
        while !self.rows().await.iter().all(is_done) {
            assert!(Instant::now() < deadline, "the batches are not VERIFIED");
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        let failures = self.failed_rows().await;
        assert_eq!(failures, failed);
        let verified = self.verified_rows().await;
        self.stop();
        self.store.gates.lock().unwrap().clear();
        verified
    }

    /// The source has nothing any more of what was written so far.
    pub(super) async fn take_away(&mut self, name: &str) {
        if self.source == Source::Kafka {
            #[cfg(feature = "kafka")]
            self.topics
                .remove_below(name, self.written.len() as i64)
                .await;
        } else {
            std::fs::remove_file(self.path(name)).unwrap();
        }
    }

    /// The same, and the bytes too: the engine can have the file open.
    async fn take_away_for_good(&mut self, name: &str) {
        let path = self.path(name);
        let file = std::fs::OpenOptions::new().write(true).open(path).unwrap();
        self.take_away(name).await;
        file.set_len(0).unwrap();
    }

    /// Close what failed, as the engine does once a batch that waits holds it.
    async fn close_failed_rows(&mut self) {
        let rows = self.rows().await;
        let failed =
            |r: &&BatchRecord| matches!(r.state, BatchState::Failed | BatchState::ReplayRequired);
        let store = self.engine().store.clone();
        for row in rows.iter().filter(failed) {
            let patch = BatchPatch::default();
            let closed = store.update_batch_state(&row.batch_id, BatchState::Superseded, &patch);
            closed.await.unwrap();
        }
    }

    /// The source is refused the file `name`, which it was to read again.
    async fn refuse_a_re_read(&mut self, name: &str) {
        let path = self.path(name).to_string_lossy().into_owned();
        let source_type = self.source.source_type();
        let engine = self.engine();
        let mut adapter = engine.adapters.remove(&source_type).unwrap();
        Box::pin(engine.owe_refused_reread(adapter.as_mut(), &path)).await;
        engine.adapters.insert(source_type, adapter);
    }

    /// The VERIFIED rows, by range.
    async fn verified_rows(&self) -> Vec<BatchRecord> {
        let mut rows = self.rows().await;
        rows.retain(|r| r.state == BatchState::Verified);
        rows.sort_by_key(|r| start_position(&r.progress_start));
        rows
    }

    /// The `n`th of them.
    pub(super) async fn verified(&self, n: usize) -> BatchRecord {
        self.verified_rows().await.swap_remove(n)
    }

    /// Passes as the run loop makes them, each free to ask the store at once.
    /// What a consumer group has committed never goes back meanwhile.
    pub(super) async fn ask_until(&mut self, what: &str, done: impl Fn(&[BatchRecord]) -> bool) {
        let deadline = Instant::now() + Duration::from_secs(60);
        #[cfg(feature = "kafka")]
        let mut committed = None;
        loop {
            let rows = self.rows().await;
            if done(&rows) {
                return;
            }
            let states: Vec<_> = rows
                .iter()
                .map(|r| (r.batch_id.as_str(), r.state))
                .collect();
            assert!(
                Instant::now() < deadline,
                "{what}: not in a minute, the rows are {states:?}; logged:\n{}",
                self.logs.lines().join("\n")
            );
            self.ask_once().await;
            #[cfg(feature = "kafka")]
            if self.source == Source::Kafka {
                let now = self.topics.committed(APP);
                assert!(now >= committed, "from {committed:?} back to {now:?}");
                committed = now;
            }
        }
    }

    async fn ask_once(&mut self) {
        self.engine().late.ask_now();
        let _ = self.pass(false).await;
        tokio::time::sleep(Duration::from_millis(2)).await;
    }

    /// The same until every line is in a committed object.
    pub(super) async fn ask_until_archived(&mut self) {
        let deadline = Instant::now() + Duration::from_secs(60);
        while !self.lines_lost().await.is_empty() {
            let rows = self.rows().await.len();
            assert!(
                Instant::now() < deadline,
                "{:?} are not archived after a minute; {rows} rows; logged:\n{}",
                self.lines_lost().await,
                self.logs.lines().join("\n")
            );
            // One pass at least, whatever the rows are.
            let first = std::cell::Cell::new(true);
            self.ask_until("a pass", |_| !first.replace(false)).await;
        }
    }

    /// The same until no batch waits for the store. A batch whose range was read
    /// again waits until the engine looks at it the next time.
    async fn ask_until_none_waits(&mut self) {
        let deadline = Instant::now() + Duration::from_secs(60);
        while self.waiting() > 0 {
            let rows = self.rows().await;
            assert!(Instant::now() < deadline, "still waiting: {rows:#?}");
            self.ask_once().await;
        }
    }

    /// `engine` starts while the store refuses every read, and tries for some
    /// passes. Then the store is back, and every batch that waits is settled.
    pub(super) async fn recover_unread(&mut self, engine: Box<Engine>) {
        self.store.silence(Silence::Forbidden, "");
        self.recover(engine).await;
        assert!(self.waiting() > 0, "no batch waits for the store");
        for _ in 0..3 {
            let _ = self.pass(true).await;
        }
        self.store.speak();
        self.settle().await;
        self.ask_until_none_waits().await;
    }

    /// Nothing was given up, and the engine did not say that anything was.
    fn assert_nothing_lost(&mut self, at: &str) {
        let logged = self.logs.lines().join("\n");
        assert_eq!(self.refused(), 0, "{at}: counted as given up:\n{logged}");
        let heard = self.heard();
        assert!(!heard.names_a_loss(), "{at}: {heard:?}");
        assert_eq!(heard.other, Vec::<String>::new(), "{at}");
    }

    /// Every line is archived, once, and no row is open. A whole file that was
    /// read again in one piece is there twice, if it was in two batches:
    /// nothing proves that it starts with the bytes of the lower one. The table
    /// says so too.
    async fn assert_closed_after_a_re_read(&mut self, at: &str, batches: usize) {
        if self.source == Source::WholeFile && batches > 1 {
            assert_eq!(self.lines_lost().await, Vec::<String>::new(), "{at}");
            self.assert_no_open_row(at).await;
        } else {
            self.assert_closed(at).await;
        }
    }

    async fn assert_closed(&mut self, at: &str) {
        self.assert_once(at).await;
        self.assert_no_open_row(at).await;
    }

    async fn assert_no_open_row(&mut self, at: &str) {
        for row in self.rows().await {
            assert!(row.state.is_terminal(), "{at}: {} is open", row.batch_id);
        }
    }

    fn waiting(&mut self) -> usize {
        let source_type = self.source.source_type();
        self.engine().batches_waiting(&source_type)
    }
}

fn state_at(rows: &[BatchRecord], start: i128) -> BatchState {
    let row = rows
        .iter()
        .find(|r| start_position(&r.progress_start) == start);
    row.unwrap_or_else(|| panic!("no row at {start}: {rows:#?}"))
        .state
}

/// Two batches VERIFIED, the file deleted, and the store away at the start.
async fn gone(source: Source, tag: &str, how: Silence, part: &str) -> Rig {
    let mut rig = Rig::new(source, tag, &[APP], in_pairs(source)).await;
    Box::pin(rig.end_before_the_commit(&["first", "second"], None)).await;
    rig.store.silence(how, part);
    rig.take_away(APP).await;
    rig.start().await;
    rig
}

#[tokio::test]
async fn batches_that_cannot_be_read_back_are_committed_once_they_can_be() {
    for source in FILES {
        for how in [Silence::Forbidden, Silence::Busy, Silence::TimesOut] {
            let at = format!("{source:?}, {how:?}");
            let mut rig = Box::pin(gone(source, &format!("late-{how:?}"), how, "")).await;
            for _ in 0..5 {
                Box::pin(rig.ask_once()).await;
            }
            let _ = rig.pass(true).await;
            let rows = rig.rows().await;
            assert_eq!(rows.len(), 2, "{at}");
            assert!(
                rows.iter().all(|r| r.state == BatchState::Verified),
                "{at}: {rows:#?}"
            );
            assert_eq!(rig.waiting(), 2, "{at}");
            let held = counter_value(
                "vtop_recovery_held_total",
                &[
                    ("tenant", rig.cfg.engine.tenant.as_str()),
                    ("reason", "store_unreadable"),
                ],
            );
            assert_eq!(held, 2, "{at}");
            assert!(rig.heard().told.contains(&Told::WaitsForTheStore), "{at}");

            rig.store.speak();
            Box::pin(rig.ask_until_archived()).await;
            let rows = rig.rows().await;
            let when = |start| {
                let row = rows
                    .iter()
                    .find(|r| start_position(&r.progress_start) == start);
                row.unwrap().updated_at.clone()
            };
            assert!(when(0) <= when(40), "{at}: committed out of order");
            assert_eq!(rig.waiting(), 0, "{at}");
            rig.assert_nothing_lost(&at);
            rig.stop();
            rig.start().await;
            rig.settle().await;
            assert_eq!(rig.rows().await.len(), 2, "{at}: read again");
            rig.assert_closed(&at).await;
            rig.assert_nothing_lost(&at);
        }
    }
}

/// The range below was given up: what is above it stays VERIFIED, as it does
/// where the store can be read.
#[tokio::test]
async fn nothing_is_committed_past_a_failed_range_below() {
    for source in FILES {
        // `part`: whether the range below is archived is not known.
        for (is_gone, part) in [(true, false), (true, true), (false, false)] {
            let at = format!("{source:?}, gone: {is_gone}, part: {part}");
            let tag = format!("late-below-{is_gone}-{part}");
            let mut rig = Rig::new(source, &tag, &[APP], in_pairs(source)).await;
            Box::pin(rig.end_before_the_commit(&["failed", "first", "second"], Some("failed")))
                .await;
            rig.store.silence(Silence::Forbidden, "");
            if is_gone {
                rig.take_away(APP).await;
            }
            rig.start().await;
            if part {
                rig.reads_a_part().await;
                rig.waits_for_no_file();
            }
            let _ = rig.pass(false).await;
            rig.store.speak();
            if !is_gone {
                Box::pin(rig.ask_until_archived()).await;
                rig.assert_nothing_lost(&at);
                rig.settle().await;
                assert_eq!(rig.lines_lost().await, Vec::<String>::new(), "{at}");
                continue;
            }
            for start in 1..=2 {
                for _ in 0..20 {
                    Box::pin(rig.ask_once()).await;
                }
                let rows = rig.rows().await;
                for from in [40, 80] {
                    let state = state_at(&rows, from);
                    assert_eq!(state, BatchState::Verified, "{at}, start {start}: {from}");
                }
                assert_eq!(rig.refused(), start, "{at}: the failed range is given up");
                // While it is owed that alone keeps them waiting, and nobody asks the
                // ledger about it.
                let owed = rig.engine().ranges_owed(&source.source_type());
                assert!(!part || owed == 0, "{at}, start {start}: still owed");
                if start == 1 {
                    say_what_they_wait_for(&mut rig, &at).await;
                }
                rig.stop();
                rig.start().await;
                if part {
                    rig.reads_a_part().await;
                    rig.waits_for_no_file();
                }
            }
        }
    }
}

/// Once it has gone on for long, the log says what they wait for.
async fn say_what_they_wait_for(rig: &mut Rig, at: &str) {
    let what = "is still not committed: ";
    let why = "below it in the same source failed and is not archived";
    for is_long in [false, true] {
        if is_long {
            rig.engine().late.say_now();
        }
        for _ in 0..3 {
            Box::pin(rig.ask_once()).await;
        }
        let lines = rig.logs.lines();
        let said: Vec<_> = lines.iter().filter(|l| l.contains(what)).collect();
        assert_eq!(said.len(), usize::from(is_long), "{at}: {said:#?}");
        assert!(said.iter().all(|l| l.contains(why)), "{at}: {said:#?}");
    }
}

/// Once the store answers, a bad object is what it would have been at the
/// start: a loss that is named, or a range that is read again.
#[tokio::test]
async fn an_object_that_turns_out_to_be_bad_fails_its_batch_then() {
    for source in FILES {
        for is_missing in [true, false] {
            // `part`: whether the range is archived is not known.
            for (is_gone, part) in [(true, false), (true, true), (false, false)] {
                let at =
                    format!("{source:?}, missing: {is_missing}, gone: {is_gone}, part: {part}");
                let tag = format!("late-bad-{is_missing}-{is_gone}-{part}");
                let mut rig = Rig::new(source, &tag, &[APP], in_pairs(source)).await;
                Box::pin(rig.end_before_the_commit(&["first", "second"], None)).await;
                rig.store.silence(Silence::Forbidden, "");
                if is_gone {
                    rig.take_away(APP).await;
                }
                rig.start().await;
                if part {
                    rig.reads_a_part().await;
                }
                let row = rig.verified(1).await;
                let uri = row.object_uri.clone().unwrap();
                if is_missing {
                    rig.store.inner.delete_object(&uri).await.unwrap();
                } else {
                    rig.store.inner.corrupt(&uri);
                }
                rig.store.speak();
                if !is_gone {
                    Box::pin(rig.ask_until_archived()).await;
                    rig.assert_nothing_lost(&at);
                    continue;
                }
                rig.ask_until("the batch failed", |rows| {
                    state_at(rows, 40) == BatchState::ReplayRequired
                })
                .await;
                assert_eq!(rig.lines_lost().await, ["second"], "{at}");
                assert_eq!(rig.refused(), 1, "{at}");
                assert!(rig.heard().told.contains(&Told::GivenUp), "{at}");
            }
        }
    }
}

#[tokio::test]
async fn a_store_that_answers_for_some_keys_only() {
    for source in FILES {
        // The upper one waits for itself alone.
        let mut rig = Box::pin(gone(source, "late-upper", Silence::Forbidden, "-b40-")).await;
        for _ in 0..20 {
            Box::pin(rig.ask_once()).await;
        }
        let rows = rig.rows().await;
        assert_eq!(state_at(&rows, 0), BatchState::SourceCommitted);
        assert_eq!(state_at(&rows, 40), BatchState::Verified, "{source:?}");
        rig.store.speak();
        Box::pin(rig.ask_until_archived()).await;
        rig.assert_nothing_lost(&format!("{source:?}, the upper one"));

        // The lower one holds the other back.
        let mut rig = Box::pin(gone(source, "late-lower", Silence::Forbidden, "-b0-")).await;
        for _ in 0..20 {
            Box::pin(rig.ask_once()).await;
        }
        let rows = rig.rows().await;
        assert_eq!(state_at(&rows, 0), BatchState::Verified);
        assert_eq!(state_at(&rows, 40), BatchState::Verified, "{source:?}");
        rig.store.speak();
        Box::pin(rig.ask_until_archived()).await;
        rig.assert_nothing_lost(&format!("{source:?}, the lower one"));
    }
}

/// Every re-read fails while the store is away. When the file is deleted then,
/// the rows of those tries are no losses either: VERIFIED ones hold the ranges.
#[tokio::test]
async fn a_file_deleted_after_its_re_reads_failed() {
    for source in FILES {
        let mut rig = Rig::new(source, "late-tries", &[APP], in_pairs(source)).await;
        // Over the page a fingerprint covers.
        rig.end_before_the_commit_of(&["first", "second"], None, 2_100)
            .await;
        rig.store.silence(Silence::Forbidden, "");
        for start in 1..=2 {
            rig.start().await;
            for _ in 0..3 {
                let _ = rig.pass(true).await;
            }
            let rows = rig.rows().await;
            let is_left = |r: &&BatchRecord| r.state != BatchState::Verified;
            let left = rows.iter().filter(is_left).count();
            let logged = rig.logs.lines().join("\n");
            assert!(left > 0, "{source:?}, start {start}: {rows:#?}\n{logged}");
            if start == 1 {
                rig.stop();
            }
        }
        rig.take_away(APP).await;
        for _ in 0..3 {
            let _ = rig.pass(true).await;
        }
        rig.assert_nothing_lost(&format!("{source:?}, running"));
        rig.stop();
        rig.start().await;
        rig.assert_nothing_lost(&format!("{source:?}, started without the file"));
        rig.store.speak();
        Box::pin(rig.ask_until_archived()).await;
        rig.stop();
        rig.start().await;
        let at = format!("{source:?}, tries that failed");
        rig.assert_closed(&at).await;
        rig.assert_nothing_lost(&at);
    }
}

/// The store takes no writes either, so the re-reads fail at their upload. The
/// file is deleted, and the store comes back while the engine runs. The batches
/// that waited close the rows of those re-reads.
#[tokio::test]
async fn a_file_deleted_after_its_re_reads_failed_at_the_upload() {
    for source in FILES {
        for how in [Silence::Forbidden, Silence::Busy, Silence::TimesOut] {
            for groups in [&["first"][..], &["first", "second"]] {
                let at = format!("{source:?}, {how:?}, {} batches", groups.len());
                let tag = format!("late-away-{how:?}-{}", groups.len());
                let mut rig = Rig::new(source, &tag, &[APP], in_pairs(source)).await;
                Box::pin(rig.end_before_the_commit(groups, None)).await;
                rig.store.shut(how);
                rig.start().await;
                Box::pin(rig.re_reads_fail()).await;
                rig.take_away(APP).await;
                for _ in 0..3 {
                    let _ = rig.pass(true).await;
                }
                rig.store.speak();
                Box::pin(rig.ask_until_archived()).await;
                // Not known to be read again: such a batch waits until the engine
                // closes the file, a minute later, or is started again.
                if source != Source::WholeFile || groups.len() == 1 {
                    Box::pin(rig.ask_until_none_waits()).await;
                }
                if groups.len() == 1 {
                    let rows = rig.rows().await;
                    let committed = rows
                        .iter()
                        .filter(|r| r.state == BatchState::SourceCommitted);
                    assert_eq!(committed.count(), 1, "{at}: {rows:#?}");
                }
                // A file is kept open, so it is read again even now, and what
                // failed before is closed by the next start. A spool is not:
                // its batches are committed themselves, and close those rows.
                if source == Source::SyslogSpool {
                    let open = rig.failed_rows().await;
                    assert_eq!(open, 0, "{at}: {:#?}", rig.rows().await);
                }
                rig.assert_nothing_lost(&at);
                rig.stop();
                rig.start().await;
                rig.settle().await;
                rig.assert_closed_after_a_re_read(&at, groups.len()).await;
                rig.assert_nothing_lost(&at);
            }
        }
    }
}

/// The ledger does not take the end of a re-read that failed. The batch that
/// waited is older than that row, and once it is committed nothing shows that it
/// holds the range. So it waits until the row is closed.
#[tokio::test]
async fn a_failed_row_is_closed_before_the_batch_is_committed() {
    const NOT_CLOSED: &str = "could not close the failed later tries";
    for source in FILES {
        let at = format!("{source:?}");
        let mut rig = Rig::new(source, "late-first", &[APP], in_pairs(source)).await;
        // Over the page a fingerprint covers.
        rig.end_before_the_commit_of(&["first"], None, 2_100).await;
        rig.store.shut(Silence::Forbidden);
        rig.start().await;
        let close = LedgerWrite::To(BatchState::Superseded);
        let ledger = FaultyLedger::install(rig.engine(), &[close; 1_000]).await;
        Box::pin(rig.re_reads_fail()).await;
        rig.until_none_is_running().await;
        rig.take_away_for_good(APP).await;
        rig.only_reads();
        let deadline = Instant::now() + Duration::from_secs(60);
        while !rig.logs.lines().iter().any(|l| l.contains(NOT_CLOSED)) {
            assert!(Instant::now() < deadline, "{at}: {:#?}", rig.rows().await);
            Box::pin(rig.ask_once()).await;
        }
        assert_eq!(rig.waiting(), 1, "{at}: committed above an open row");
        assert!(rig.failed_rows().await > 0, "{at}: the control");
        ledger.armed.lock().unwrap().clear();
        Box::pin(rig.ask_until_archived()).await;
        assert_eq!(rig.failed_rows().await, 0, "{at}: left open");
        let heard = rig.heard();
        let is_said = |line: &String| line.contains(NOT_CLOSED) || line.contains("not be closed: ");
        assert!(heard.other.iter().all(is_said), "{at}: {heard:?}");
        rig.stop();
        rig.reads_and_writes();
        rig.start().await;
        rig.settle().await;
        rig.assert_closed(&at).await;
        rig.assert_nothing_lost(&at);
    }
}

/// The ledger has let go of the row of a re-read that failed, so the engine
/// cannot close it before the batch that waited is committed. After that the
/// batch is an older row like any other: the file can have been written anew
/// with the same lines. The next start names the range, though it is archived.
#[tokio::test]
async fn a_failed_row_that_was_let_go_of_is_named() {
    for source in FILES {
        let at = format!("{source:?}");
        let mut rig = Rig::new(source, "late-let-go", &[APP], in_pairs(source)).await;
        // Over the page a fingerprint covers.
        rig.end_before_the_commit_of(&["first"], None, 2_100).await;
        rig.store.shut(Silence::Forbidden);
        rig.start().await;
        // The engine knows of the row, and has not closed it yet.
        let close = LedgerWrite::To(BatchState::Superseded);
        let ledger = FaultyLedger::install(rig.engine(), &[close; 1_000]).await;
        Box::pin(rig.re_reads_fail()).await;
        rig.until_none_is_running().await;
        rig.pass_unforced().await;
        rig.until_none_is_running().await;
        rig.take_away_for_good(APP).await;
        ledger.armed.lock().unwrap().clear();
        let store = rig.engine().store.clone();
        for row in rig.rows().await {
            if row.state == BatchState::Failed {
                let (to, patch) = (BatchState::ReplayRequired, BatchPatch::default());
                store
                    .update_batch_state(&row.batch_id, to, &patch)
                    .await
                    .unwrap();
            }
        }
        rig.only_reads();
        Box::pin(rig.ask_until_archived()).await;
        assert!(rig.failed_rows().await > 0, "{at}: nothing was let go of");
        // It says that it cannot close the row, and nothing else.
        assert_eq!(rig.refused(), 0, "{at}");
        let heard = rig.heard();
        // Of a file, the source says that it cannot read the range again: it does
        // not know of the batch.
        let is_named = heard.names_a_loss() && source == Source::SyslogSpool;
        assert!(!is_named, "{at}: {heard:?}");
        let is_left = |line: &&String| line.contains("is left open: ");
        let mut others = heard.other.iter().filter(|line| !is_left(line));
        assert!(heard.other.iter().any(|line| is_left(&line)), "{at}");
        let is_known = others.all(|line| line.contains("not be closed: "));
        assert!(is_known, "{at}: {heard:?}");
        rig.stop();
        rig.reads_and_writes();
        rig.start().await;
        rig.settle().await;
        rig.assert_once(&at).await;
        assert_eq!(rig.refused(), 1, "{at}: not named once");
    }
}

/// Another batch of the file waits for the store. That does not make a committed
/// batch count that is older than the failed row: the file can have been written
/// anew with the lines it had, and those are not archived. An older batch counts
/// only while it waits itself.
#[tokio::test]
async fn an_older_committed_batch_does_not_count_beside_one_that_waits() {
    const LEN: u64 = 4_200;
    for source in FILES {
        let at = format!("{source:?}");
        let mut rig = Rig::new(source, "late-older", &[APP], in_pairs(source)).await;
        // Over the page a fingerprint covers.
        rig.write_lines(APP, "first", 2, 2_100).await;
        rig.settle().await;
        let committed = rig.row_of(0, BatchState::SourceCommitted).await;
        assert_eq!(end_position(&committed.progress_end), i128::from(LEN));
        let failed = BatchRecord {
            batch_id: "failed-later".to_owned(),
            state: BatchState::ReplayRequired,
            created_at: "9999-01-01T00:00:00.000000000+00:00".to_owned(),
            ..committed.clone()
        };
        let waiting = BatchRecord {
            batch_id: "waiting".to_owned(),
            state: BatchState::Verified,
            ..committed.clone()
        };
        let mut above = waiting.clone();
        for marker in [&mut above.progress_start, &mut above.progress_end] {
            let (ProgressMarker::File {
                start_byte,
                end_byte,
                ..
            }
            | ProgressMarker::SyslogSpool {
                start_byte,
                end_byte,
                ..
            }) = marker
            else {
                panic!("{at}: not a file");
            };
            *start_byte += LEN;
            *end_byte += LEN;
        }
        // The ledger leaves out what is older than the failed row. Here it does not,
        // so that this is about what the engine makes of such a row.
        let ledger = FaultyLedger::install(rig.engine(), &[]).await;
        ledger.of_any_time.store(true, Relaxed);
        let engine = rig.engine();
        let alone = engine.archived_with(&failed, &[]).await.unwrap();
        assert_eq!(alone, Archived::No, "{at}: with no batch that waits");
        let beside = engine.archived_with(&failed, std::slice::from_ref(&above));
        let beside = beside.await.unwrap();
        assert_eq!(beside, Archived::No, "{at}: beside one that waits");
        let held = engine.archived_with(&failed, std::slice::from_ref(&waiting));
        let held = held.await.unwrap();
        assert_eq!(held, Archived::Yes(Proof::Shown), "{at}: the control");
        assert!(
            ledger.rows_over.load(Relaxed) > 0,
            "{at}: the older row was read"
        );
        // Too many committed rows to read them all: that is not known then, with no
        // batch that waits, and beside one. One that has the same object holds it.
        let mut newer = waiting.clone();
        newer.created_at = "9999-01-02T00:00:00.000000000+00:00".to_owned();
        newer.object_sha256 = None;
        newer.progress_end = newer.progress_end.with_prefix_digest(None);
        let newer = [newer];
        let by_pages = engine.archived_with(&failed, &newer).await.unwrap();
        assert!(by_pages.is_yes(), "{at}: the pages, all rows read");
        rig.reads_a_part().await;
        let engine = rig.engine();
        let alone = engine.archived_with(&failed, &[]).await.unwrap();
        assert_eq!(alone, Archived::NotKnown, "{at}: a part, alone");
        let beside = engine.archived_with(&failed, &[above]).await.unwrap();
        assert_eq!(beside, Archived::NotKnown, "{at}: a part, beside one");
        // A row that was not read can show that the file was written again.
        let by_pages = engine.archived_with(&failed, &newer).await.unwrap();
        assert_eq!(by_pages, Archived::NotKnown, "{at}: a part, the pages");
        let held = engine.archived_with(&failed, &[waiting]).await.unwrap();
        assert_eq!(
            held,
            Archived::Yes(Proof::Shown),
            "{at}: a part, the object"
        );
    }
}

/// What `row` read up to byte `to`, as far as the pages tell: it says nothing of the
/// bytes in between, nor when the file was made.
fn by_its_pages(row: &BatchRecord, id: &str, created_at: &str, to: u64) -> BatchRecord {
    let mut row = BatchRecord {
        batch_id: id.to_owned(),
        created_at: created_at.to_owned(),
        object_sha256: None,
        ..row.clone()
    };
    let end = row.progress_end.with_prefix_digest(None).with_born(None);
    row.progress_end = end;
    let (ProgressMarker::File { end_byte, .. } | ProgressMarker::SyslogSpool { end_byte, .. }) =
        &mut row.progress_end
    else {
        panic!("not a file: {row:?}");
    };
    *end_byte = to;
    row
}

const LONG_AGO: &str = "2020-01-01T00:00:00.000000000+00:00";
const LATEST: &str = "9999-01-01T00:00:00.000000000+00:00";
const NOT_KNOWN: &str = "is archived is not known";

/// Not all committed rows were read, and those that were have the first half of a
/// failed range. A batch that waits for the object store has all of it, as far as
/// its pages tell: that counts as it does beside committed rows that do not have the
/// range. If no batch that waits has it, the row stays open, and the log says so
/// when the one that waited is committed.
#[tokio::test]
async fn a_batch_that_waits_counts_beside_rows_that_are_a_part() {
    const LEN: u64 = 4_200;
    for source in FILES {
        let at = format!("{source:?}");
        let mut rig = Rig::new(source, "late-part", &[APP], in_pairs(source)).await;
        // Over the page a fingerprint covers.
        rig.write_lines(APP, "first", 2, 2_100).await;
        rig.settle().await;
        let committed = rig.row_of(0, BatchState::SourceCommitted).await;
        assert_eq!(end_position(&committed.progress_end), i128::from(LEN));
        let half = by_its_pages(&committed, &committed.batch_id, "", LEN / 2);
        let sql = super::owed::with_end(&committed, &half.progress_end);
        let sql = sql + &super::owed::without_object(&committed);
        change_ledger(&rig.cfg, sql).await;
        let failed = by_its_pages(&committed, "failed", LONG_AGO, LEN);
        rig.leave_a_failed_row(&failed).await;
        let mut waiting = by_its_pages(&committed, "waiting", LATEST, LEN);
        let mut short = by_its_pages(&committed, "short", LATEST, LEN / 2);
        for row in [&mut waiting, &mut short] {
            row.state = BatchState::Verified;
        }
        let ledger = FaultyLedger::install(rig.engine(), &[]).await;

        // As a start asks.
        let mut holders = Holders::default();
        holders.add(&waiting, Recheck::Unreadable);
        let by_pages = Some(Proof::Pages("waiting".to_owned()));
        let engine = rig.engine();
        for (part, alone) in [(false, Archived::No), (true, Archived::NotKnown)] {
            ledger.as_part.store(part, Relaxed);
            let archived = engine.archived_since(&failed).await.unwrap();
            assert_eq!(archived, alone, "{at}, part: {part}");
            let held = engine.is_held(&failed, &holders).await.unwrap();
            assert_eq!(held, by_pages, "{at}, part: {part}: at a start");
        }
        ledger.only_part.store(true, Relaxed);
        let held = engine.is_held(&failed, &holders).await.unwrap();
        assert_eq!(held, None, "{at}: no row read, and no proof");
        ledger.only_part.store(false, Relaxed);

        // As the running engine asks before it commits the one that waited.
        engine.hold_for_the_store(&short, None);
        let window = RecordedWindow::from_row(&failed);
        engine.note_late_try(&window, Some("failed")).await;
        for part in [false, true] {
            ledger.as_part.store(part, Relaxed);
            let closed = rig.engine().close_tries_held_by(&short).await.unwrap();
            assert!(closed.is_empty(), "{at}, part: {part}: {closed:?}");
            assert_eq!(rig.failed_rows().await, 1, "{at}, part: {part}");
            let said = super::owed::times(&rig, NOT_KNOWN);
            assert_eq!(said, usize::from(part), "{at}, part: {part}: said");
        }
        rig.engine().hold_for_the_store(&waiting, None);
        let closed = rig.engine().close_tries_held_by(&waiting).await.unwrap();
        assert_eq!(closed.len(), 1, "{at}: the pages, a part");
        let row = rig.row_of(0, BatchState::Superseded).await;
        assert_eq!(row.batch_id, "failed", "{at}");
        let is_marked = crate::same_bytes::is_closed_without_proof(&row);
        assert!(is_marked, "{at}: {row:#?}");
        assert_eq!(super::owed::times(&rig, NOT_KNOWN), 1, "{at}: said again");
    }
}

/// A failed range is compared with its file. Where no committed row was read at all,
/// the pages of a batch that waits do not show that the range is archived: a row that
/// was left out can be of other bytes. The digest of all bytes below its end does.
#[tokio::test]
async fn the_pages_of_a_batch_that_waits_are_no_proof_when_no_row_was_read() {
    const LEN: u64 = 4_200;
    for source in FILES {
        let at = format!("{source:?}");
        let mut rig = Rig::new(source, "late-judged", &[APP], in_pairs(source)).await;
        // Over the page a fingerprint covers.
        rig.write_lines(APP, "first", 2, 2_100).await;
        rig.settle().await;
        let committed = rig.row_of(0, BatchState::SourceCommitted).await;
        assert_eq!(end_position(&committed.progress_end), i128::from(LEN));
        let failed = BatchRecord {
            batch_id: "failed".to_owned(),
            created_at: LONG_AGO.to_owned(),
            ..committed.clone()
        };
        rig.leave_a_failed_row(&failed).await;
        let id = committed.batch_id.replace('\'', "''");
        let sql = format!("UPDATE batches SET state = 'superseded' WHERE batch_id = '{id}';");
        change_ledger(&rig.cfg, sql).await;
        let with_digest = BatchRecord {
            batch_id: "waiting".to_owned(),
            state: BatchState::Verified,
            created_at: LATEST.to_owned(),
            object_sha256: None,
            ..committed
        };
        let mut waiting = with_digest.clone();
        waiting.progress_end = waiting.progress_end.with_prefix_digest(None);
        let waiting = [waiting];
        let window = RecordedWindow::from_row(&failed);
        let engine = rig.engine();
        let missing = engine.owe_missing_below(&window, &waiting).await.unwrap();
        assert_eq!(missing, None, "{at}: all rows read");
        rig.reads_a_part().await;
        let engine = rig.engine();
        let missing = engine.owe_missing_below(&window, &waiting).await.unwrap();
        assert_eq!(missing, Some(0), "{at}: no row read, the pages");
        // A spool records no such digest.
        if source != Source::SyslogSpool {
            let missing = engine.owe_missing_below(&window, &[with_digest]).await;
            assert_eq!(missing.unwrap(), None, "{at}: no row read, the digest");
        }
        assert_eq!(engine.ranges_owed(&source.source_type()), 0, "{at}");
    }
}

/// The committed rows do not tell a start whether a failed range is archived, and a
/// batch that waited for the object store does. The range is not read again then, and
/// the log does not say that it is.
#[tokio::test]
async fn a_range_that_a_waiting_batch_holds_is_not_said_to_be_read_again() {
    for source in FILES {
        let at = format!("{source:?}");
        let mut rig = Rig::new(source, "late-unsaid", &[APP], in_pairs(source)).await;
        // Over the page a fingerprint covers.
        rig.end_before_the_commit_of(&["first"], None, 2_100).await;
        rig.store.shut(Silence::Forbidden);
        rig.start().await;
        Box::pin(rig.re_reads_fail()).await;
        // One that is stopped before its object is hashed leaves no proof.
        rig.until_none_is_running().await;
        let mut tries = rig.rows().await;
        tries.retain(|row| row.state != BatchState::Verified);
        assert!(!tries.is_empty(), "{at}: the control");
        rig.stop();
        rig.take_away(APP).await;
        rig.store.speak();
        let mut engine = rig.new_engine().await;
        let ledger = FaultyLedger::install(&mut engine, &[]).await;
        ledger.only_part.store(true, Relaxed);
        rig.recover(engine).await;
        let alone = rig.engine().archived_since(&tries[0]).await.unwrap();
        assert_eq!(alone, Archived::NotKnown, "{at}: the control");
        rig.settle().await;
        assert_eq!(rig.failed_rows().await, 0, "{at}: left open");
        assert_eq!(super::owed::times(&rig, NOT_KNOWN), 0, "{at}");
        rig.assert_nothing_lost(&at);
    }
}

/// The rows of re-reads that failed before the batch was made that waits now, and
/// that do not say when their file was made, as in a ledger of an older release.
/// The batch has the range as far as the pages tell. The row is closed for it, by
/// the next start or by the engine that runs, and says that this is not proven.
async fn a_try_that_only_the_pages_tell_of(source: Source, by_a_start: bool) {
    let at = format!("{source:?}, by a start: {by_a_start}");
    let tag = format!("late-pages-{by_a_start}");
    let mut rig = Rig::new(source, &tag, &[APP], in_pairs(source)).await;
    // Over the page a fingerprint covers.
    rig.end_before_the_commit_of(&["first"], None, 2_100).await;
    rig.store.shut(Silence::Forbidden);
    rig.start().await;
    let close = LedgerWrite::To(BatchState::Superseded);
    let ledger = FaultyLedger::install(rig.engine(), &[close; 1_000]).await;
    Box::pin(rig.re_reads_fail()).await;
    rig.until_none_is_running().await;
    rig.take_away_for_good(APP).await;
    let mut tries = rig.rows().await;
    tries.retain(|row| row.state != BatchState::Verified);
    assert!(!tries.is_empty(), "{at}: the control");
    if by_a_start {
        rig.stop();
    }
    let mut sql = String::new();
    for row in &tries {
        let end = row.progress_end.clone().with_prefix_digest(None);
        sql += &super::owed::with_end(row, &end.with_born(None));
        sql += &super::owed::without_object(row);
        sql += &format!(
            "UPDATE batches SET created_at = '2020-01-01T00:00:00.000000000+00:00' \
             WHERE batch_id = '{}';",
            row.batch_id.replace('\'', "''")
        );
    }
    change_ledger(&rig.cfg, sql).await;
    if by_a_start {
        rig.start().await;
        assert_eq!(rig.waiting(), 1, "{at}");
        assert_eq!(rig.failed_rows().await, 0, "{at}: left open");
    } else {
        ledger.armed.lock().unwrap().clear();
    }
    rig.only_reads();
    Box::pin(rig.ask_until_archived()).await;
    let rows = rig.rows().await;
    for row in rows
        .iter()
        .filter(|r| tries.iter().any(|t| t.batch_id == r.batch_id))
    {
        assert_eq!(row.state, BatchState::Superseded, "{at}: {row:#?}");
        let is_marked = crate::same_bytes::is_closed_without_proof(row);
        assert!(is_marked, "{at}: {row:#?}");
    }
    let says = "is taken as archived, without proof";
    let is_said = rig.logs.lines().iter().any(|l| l.contains(says));
    assert!(is_said, "{at}: {}", rig.logs.lines().join("\n"));
    assert_eq!(rig.lines_lost().await, Vec::<String>::new(), "{at}");
    assert_eq!(rig.refused(), 0, "{at}");
}

#[tokio::test]
async fn a_start_marks_a_try_that_only_the_pages_tell_of() {
    for source in FILES {
        Box::pin(a_try_that_only_the_pages_tell_of(source, true)).await;
    }
}

#[tokio::test]
async fn a_running_engine_marks_a_try_that_only_the_pages_tell_of() {
    for source in FILES {
        Box::pin(a_try_that_only_the_pages_tell_of(source, false)).await;
    }
}

/// The re-reads are on their way to the store when the file is deleted, and fail
/// after that. A spool cannot take their ranges back: the batches have them.
#[tokio::test]
async fn a_file_deleted_while_its_re_reads_are_on_their_way() {
    for source in FILES {
        let at = format!("{source:?}");
        let mut rig = Rig::new(source, "late-on-the-way", &[APP], in_pairs(source)).await;
        Box::pin(rig.end_before_the_commit(&["first", "second"], None)).await;
        rig.store.silence(Silence::Forbidden, "");
        let gate = rig.store.gate("");
        rig.start().await;
        rig.passes_until("a re-read is on its way", |rows| {
            rows.iter().any(|r| r.state != BatchState::Verified)
        })
        .await;
        assert_eq!(rig.failed_rows().await, 0, "{at}: it failed already");
        rig.take_away(APP).await;
        rig.store.shut(Silence::Forbidden);
        gate.add_permits(1_000_000);
        rig.passes_until("the re-read failed", |rows| {
            let is_failed = |r: &BatchRecord| {
                matches!(r.state, BatchState::Failed | BatchState::ReplayRequired)
            };
            rows.iter().any(is_failed)
        })
        .await;
        for _ in 0..3 {
            let _ = rig.pass(true).await;
        }
        rig.assert_nothing_lost(&at);
        rig.store.speak();
        Box::pin(rig.ask_until_archived()).await;
        // See the test above.
        if source != Source::WholeFile {
            Box::pin(rig.ask_until_none_waits()).await;
        }
        rig.stop();
        rig.start().await;
        rig.settle().await;
        rig.assert_closed_after_a_re_read(&at, 2).await;
        rig.assert_nothing_lost(&at);
    }
}

/// The deleted file is truncated too, so the engine that has it open refuses to
/// read it again. The batches have its ranges, so none is counted as given up.
#[tokio::test]
async fn a_deleted_file_is_truncated_while_its_batches_wait() {
    Box::pin(a_file_cut_while_its_batches_wait(false)).await;
}

/// The same, and the failed rows are closed before the engine is refused the file
/// once more. By hand, as the engine does it before or after that.
#[tokio::test]
async fn a_file_is_refused_again_when_no_failed_range_is_open() {
    Box::pin(a_file_cut_while_its_batches_wait(true)).await;
}

async fn a_file_cut_while_its_batches_wait(by_hand: bool) {
    for source in [Source::File, Source::WholeFile] {
        for groups in [&["first"][..], &["first", "second"]] {
            let at = format!("{source:?}, {} batches", groups.len());
            let tag = format!("late-cut-{}-{by_hand}", groups.len());
            let mut rig = Rig::new(source, &tag, &[APP], in_pairs(source)).await;
            // Over the page a fingerprint covers.
            rig.end_before_the_commit_of(groups, None, 2_100).await;
            rig.store.shut(Silence::Forbidden);
            rig.start().await;
            Box::pin(rig.re_reads_fail()).await;
            rig.take_away_for_good(APP).await;
            for _ in 0..3 {
                let _ = rig.pass(true).await;
            }
            assert_eq!(rig.refused(), 0, "{at}: {}", rig.logs.lines().join("\n"));
            if by_hand {
                rig.close_failed_rows().await;
                rig.refuse_a_re_read(APP).await;
                let path = rig.path(APP).to_string_lossy().into_owned();
                let engine = rig.engine();
                let open = engine.failed_ranges_of(&source.source_type(), &path).await;
                assert!(open.missing.is_empty(), "{at}: {:#?}", open.missing);
                rig.refuse_a_re_read(APP).await;
                assert_eq!(rig.refused(), 0, "{at}, with no failed range open");
            }
            rig.store.speak();
            Box::pin(rig.ask_until_archived()).await;
            Box::pin(rig.ask_until_none_waits()).await;
            assert_eq!(rig.refused(), 0, "{at}, once the store answers");
            rig.stop();
            rig.start().await;
            rig.settle().await;
            rig.assert_closed(&at).await;
            assert_eq!(rig.refused(), 0, "{at}, after a restart");
        }
    }
}

/// A new file is put at the path when the re-reads of what the batches hold have failed
/// and are handed back. The batches have those ranges: none is named or counted as lost.
#[tokio::test]
async fn a_file_is_replaced_while_its_batches_wait() {
    for source in FILES {
        let at = format!("{source:?}");
        let mut rig = Rig::new(source, "late-replaced", &[APP], in_pairs(source)).await;
        // Over the page a fingerprint covers.
        rig.end_before_the_commit_of(&["first", "second"], None, 2_100)
            .await;
        rig.store.shut(Silence::Forbidden);
        rig.start().await;
        rig.hold_no_file();
        Box::pin(rig.re_reads_fail()).await;
        let path = rig.path(APP).to_string_lossy().into_owned();
        let until = Instant::now() + Duration::from_secs(60);
        let of = source.source_type();
        while rig.engine().recorded.failed_of(&of, &path).is_empty() {
            assert!(Instant::now() < until, "{at}: nothing is handed back");
            let _ = Box::pin(rig.pass(false)).await;
        }
        rig.take_away(APP).await;
        rig.write_lines(APP, "fresh", 2, 2_100).await;
        for _ in 0..3 {
            let _ = rig.pass(true).await;
        }
        let logged = rig.logs.lines().join("\n");
        let given_up = |rig: &mut Rig| rig.engine().ranges_given_up(&source.source_type());
        assert_eq!(
            (rig.refused(), given_up(&mut rig)),
            (0, 0),
            "{at}: {logged}"
        );
        rig.store.speak();
        Box::pin(rig.ask_until_archived()).await;
        Box::pin(rig.ask_until_none_waits()).await;
        let counted = (rig.refused(), given_up(&mut rig));
        assert_eq!(counted, (0, 0), "{at}, once the store answers");
        rig.stop();
        rig.start().await;
        rig.settle().await;
        assert_eq!(rig.refused(), 0, "{at}, after a restart");
    }
}

/// The store is back at the next start, and the file is gone. The start commits
/// the batches, and the rows of the re-reads that failed are no losses.
///
/// Those of a spool can be of what it held after it was written over, and it can be back
/// with its disk. So the second batch waits until another spool is at the path.
#[tokio::test]
async fn a_start_commits_batches_whose_re_reads_failed() {
    for source in FILES {
        let at = format!("{source:?}");
        let mut rig = Rig::new(source, "late-next", &[APP], in_pairs(source)).await;
        // Over the page a fingerprint covers.
        rig.end_before_the_commit_of(&["first", "second"], None, 2_100)
            .await;
        rig.store.shut(Silence::Forbidden);
        rig.start().await;
        Box::pin(rig.re_reads_fail()).await;
        // One that is stopped before its object is hashed leaves no proof.
        rig.until_none_is_running().await;
        rig.stop();
        rig.take_away(APP).await;
        rig.store.speak();
        rig.start().await;
        rig.settle().await;
        if source == Source::SyslogSpool {
            let rows = rig.rows().await;
            let mut waiting = rows.iter().filter(|r| r.state == BatchState::Verified);
            let starts = waiting.next().map(|r| start_position(&r.progress_start));
            assert_eq!(starts, Some(2 * 2_100), "{at}");
            assert_eq!(waiting.count(), 0, "{at}: only that one");
            let logged = rig.logs.lines().join("\n");
            assert!(logged.contains("only its row waits"), "{at}: {logged}");
            let _ = rig.pass(true).await;
            let logged = rig.logs.lines().join("\n");
            let waits_for = "waiting for the source to commit past it";
            assert!(!logged.contains(waits_for), "{at}: {logged}");
            rig.stop();
            rig.write(APP, "fresh", 2).await;
            rig.start().await;
            rig.settle().await;
        }
        assert_eq!(rig.lines_lost().await, Vec::<String>::new(), "{at}");
        rig.assert_nothing_lost(&at);
        rig.stop();
        rig.start().await;
        rig.assert_closed(&at).await;
        rig.assert_nothing_lost(&at);
    }
}

/// The file is there and cannot be opened: its batches wait, and the log says
/// for what. Nothing is counted as owed or given up, then or when the file is
/// deleted.
#[tokio::test]
async fn a_file_that_cannot_be_opened_while_its_batches_wait() {
    if no_mode_stops_us() {
        return;
    }
    for source in FILES {
        let at = format!("{source:?}");
        let mut rig = Rig::new(source, "late-locked", &[APP], in_pairs(source)).await;
        Box::pin(rig.end_before_the_commit(&["first", "second"], None)).await;
        rig.store.shut(Silence::Forbidden);
        lock_out(&rig.path(APP));
        rig.start().await;
        rig.engine().owed.report_after = Duration::ZERO;
        rig.engine().late.say_now();
        for _ in 0..5 {
            Box::pin(rig.ask_once()).await;
            let _ = rig.pass(true).await;
        }
        assert_eq!(rig.waiting(), 2, "{at}");
        let owed = rig.engine().ranges_owed(&source.source_type());
        assert_eq!(owed, 0, "{at}: the batches have the ranges");
        let lines = rig.logs.lines();
        let says = "is still not committed: its file is there and cannot be opened or read";
        assert!(
            lines.iter().any(|l| l.contains(says)),
            "{at}: {}",
            lines.join("\n")
        );
        rig.assert_nothing_lost(&at);

        rig.take_away(APP).await;
        for _ in 0..3 {
            let _ = rig.pass(true).await;
        }
        rig.store.speak();
        Box::pin(rig.ask_until_archived()).await;
        rig.stop();
        rig.start().await;
        rig.settle().await;
        rig.assert_closed(&at).await;
        rig.assert_nothing_lost(&at);
    }
}

/// The file was written again, over the same first and last page, before the
/// start. What its re-read has is not what the VERIFIED batch holds: when it is
/// gone, that is said, before that batch is committed and after.
#[tokio::test]
async fn other_bytes_between_the_same_pages_are_not_held() {
    for source in FILES {
        let at = format!("{source:?}");
        let mut rig = Rig::new(source, "late-other", &[APP], in_pairs(source)).await;
        rig.end_before_the_commit_of(&["first"], None, 10_000).await;
        let mut body = std::fs::read(rig.path(APP)).unwrap();
        body[6_000..6_010].fill(b'y');
        std::fs::write(rig.path(APP), &body).unwrap();
        let line = String::from_utf8(body[..9_999].to_vec()).unwrap();
        rig.written.push(("other", line));
        rig.store.shut(Silence::Forbidden);
        rig.start().await;
        Box::pin(rig.re_reads_fail()).await;
        // A running engine has the file open.
        rig.stop();
        rig.take_away(APP).await;
        rig.start().await;
        for _ in 0..3 {
            Box::pin(rig.ask_once()).await;
        }
        let open = rig.failed_rows().await;
        assert_eq!(open, 1, "{at}, waiting: {:#?}", rig.rows().await);
        assert!(
            rig.refused() > 0,
            "{at}, waiting: nobody says that it is lost"
        );
        rig.store.speak();
        // The other row there is of the failed re-read.
        rig.ask_until("the batch is committed", |rows| {
            rows.iter().any(|r| r.state == BatchState::SourceCommitted)
        })
        .await;
        rig.stop();
        rig.start().await;
        rig.settle().await;
        assert_eq!(rig.lines_lost().await, ["other"], "{at}");
        assert!(rig.refused() > 0, "{at}: nobody says that it is lost");
        let open = rig.failed_rows().await;
        assert_eq!(open, 1, "{at}: {:#?}", rig.rows().await);
    }
}

/// A `localfs` archive whose disk is not mounted has none of its objects. That
/// is no answer either, at a start and while a batch waits.
#[tokio::test]
async fn a_disk_that_is_not_mounted_is_no_answer() {
    for source in FILES {
        let cases = [
            (Silence::NotMounted, None),
            (Silence::Forbidden, Some(Silence::NotMounted)),
            (Silence::Forbidden, Some(Silence::Unmounted)),
        ];
        for (n, (first, then)) in cases.into_iter().enumerate() {
            let at = format!("{source:?}, {first:?}, then {then:?}");
            let tag = format!("late-disk-{n}");
            let mut rig = Rig::new(source, &tag, &[APP], in_pairs(source)).await;
            Box::pin(rig.end_before_the_commit(&["first", "second"], None)).await;
            rig.store.shut(first);
            rig.take_away(APP).await;
            rig.start().await;
            if let Some(then) = then {
                rig.store.shut(then);
            }
            for _ in 0..20 {
                Box::pin(rig.ask_once()).await;
            }
            assert_eq!(rig.waiting(), 2, "{at}");
            let rows = rig.rows().await;
            assert!(
                rows.iter().all(|r| r.state == BatchState::Verified),
                "{at}: {rows:#?}"
            );
            rig.store.speak();
            Box::pin(rig.ask_until_archived()).await;
            rig.stop();
            rig.start().await;
            rig.settle().await;
            rig.assert_closed(&at).await;
            rig.assert_nothing_lost(&at);
        }
    }
}

/// A disk that has not answered the last questions is not asked another one: each
/// would keep a thread. The batches wait until it has.
#[tokio::test]
async fn a_disk_that_hangs_is_not_asked_again() {
    let mut rig = Box::pin(gone(Source::File, "late-hung", Silence::Forbidden, "")).await;
    let hung = rig.engine().late.hang();
    rig.store.speak();
    let before = rig.store.reads.load(std::sync::atomic::Ordering::SeqCst);
    for _ in 0..20 {
        Box::pin(rig.ask_once()).await;
    }
    let after = rig.store.reads.load(std::sync::atomic::Ordering::SeqCst);
    assert_eq!((rig.waiting(), after), (2, before));
    drop(hung);
    Box::pin(rig.ask_until_archived()).await;
    rig.assert_nothing_lost("a disk that hung");
}

/// A start does not wait for a store that never answers, however many batches
/// there are: one is asked about, and the others wait with it.
#[tokio::test]
async fn a_start_against_a_store_that_never_answers() {
    use std::sync::atomic::Ordering;
    for source in FILES {
        let at = format!("{source:?}");
        let mut rig = Rig::new(source, "late-never", &[APP], in_pairs(source)).await;
        Box::pin(rig.end_before_the_commit(&["first", "second"], None)).await;
        rig.take_away(APP).await;
        rig.store.shut(Silence::NeverAnswers);
        rig.patience = Some(Duration::from_secs(1));
        let asked = rig.store.reads.load(Ordering::SeqCst);
        tokio::time::timeout(Duration::from_secs(30), rig.start())
            .await
            .expect("the start waits for the store");
        let asked = rig.store.reads.load(Ordering::SeqCst) - asked;
        assert_eq!(asked, 1, "{at}: asked again after no answer");
        assert_eq!(rig.waiting(), 2, "{at}");
        rig.store.speak();
        Box::pin(rig.ask_until_archived()).await;
        rig.assert_closed(&at).await;
        rig.assert_nothing_lost(&at);
    }
}

/// A second process of the engine starts while batches wait in the first, as
/// in a deployment that overlaps. It takes the rows over, and each is committed
/// once.
#[tokio::test]
async fn two_engines_while_batches_wait() {
    for source in FILES {
        let at = format!("{source:?}");
        let mut rig = Box::pin(gone(source, "late-two", Silence::Forbidden, "")).await;
        let mut second = rig.another().await;
        let source_type = source.source_type();
        assert_eq!(second.batches_waiting(&source_type), 2, "{at}");
        rig.store.speak();
        let deadline = Instant::now() + Duration::from_secs(60);
        while rig.waiting() + second.batches_waiting(&source_type) > 0 {
            assert!(
                Instant::now() < deadline,
                "{at}: {:#?}\n{}",
                rig.rows().await,
                rig.logs.lines().join("\n")
            );
            Box::pin(rig.ask_once()).await;
            second.late.ask_now();
            let _ = Box::pin(second.run_source(source_type.clone(), false)).await;
        }
        assert_eq!(rig.rows().await.len(), 2, "{at}");
        rig.assert_closed(&at).await;
        assert_eq!(rig.refused(), 0, "{at}");
        assert!(!rig.heard().names_a_loss(), "{at}");
    }
}

/// A re-read finds the object of the VERIFIED batch in the store, good, and
/// commits it as its own. Then the object is lost. The range is committed, so
/// nothing reads it again: that is an ERROR, and the file is not deleted.
#[tokio::test]
async fn a_committed_batch_that_shares_the_bad_object() {
    for source in [Source::File, Source::WholeFile] {
        for is_missing in [true, false] {
            let at = format!("{source:?}, missing: {is_missing}");
            let tag = format!("late-twin-{is_missing}");
            let mut rig = Rig::new(source, &tag, &[APP], |cfg| {
                in_pairs(source)(cfg);
                let file = cfg.sources.file.as_mut().unwrap();
                file.delete_after_commit = true;
                file.delete_quiet_seconds = 0;
                file.delete_without_open_check = true;
            })
            .await;
            Box::pin(rig.end_before_the_commit(&["first"], None)).await;
            rig.store.silence(Silence::Forbidden, "");
            rig.start().await;
            let row = rig.verified(0).await;
            let (uri, manifest) = (row.object_uri.unwrap(), row.manifest_uri.unwrap());
            // Its manifest stays unreadable, and its object does not.
            rig.store.silence(Silence::Forbidden, &manifest);
            Box::pin(rig.ask_until_archived()).await;
            let rows = rig.rows().await;
            let of = |state| rows.iter().find(|r| r.state == state);
            let twin = of(BatchState::SourceCommitted).unwrap();
            assert_eq!(twin.object_uri.as_deref(), Some(uri.as_str()), "{at}");
            assert!(of(BatchState::Verified).is_some(), "{at}: {rows:#?}");

            if is_missing {
                rig.store.inner.delete_object(&uri).await.unwrap();
            } else {
                rig.store.inner.corrupt(&uri);
            }
            rig.store.speak();
            rig.ask_until("no batch waits", |rows| {
                rows.iter().all(|r| r.state != BatchState::Verified)
            })
            .await;
            for _ in 0..5 {
                let _ = rig.pass(true).await;
            }
            assert!(rig.path(APP).exists(), "{at}: the only copy is deleted");
            let says = format!("the object of committed batch {} does not", twin.batch_id);
            let lines = rig.logs.lines();
            let error = lines.iter().find(|l| l.contains(&says));
            let error = error.unwrap_or_else(|| panic!("{at}: {}", lines.join("\n")));
            assert!(error.contains("ERROR"), "{at}: {error}");
        }
    }
}

/// The engine ends while the store is being asked: nothing is written before
/// it has answered.
#[tokio::test]
async fn an_engine_that_ends_while_it_asks_the_store() {
    use std::sync::atomic::Ordering;
    for source in FILES {
        let mut rig = Box::pin(gone(source, "late-kill", Silence::Forbidden, "")).await;
        let before = rig.rows().await;
        rig.store.silence(Silence::NeverAnswers, "");
        let asked = rig.store.reads.load(Ordering::SeqCst);
        for _ in 0..20 {
            Box::pin(rig.ask_once()).await;
        }
        let asked = rig.store.reads.load(Ordering::SeqCst) - asked;
        assert_eq!(asked, 1, "{source:?}: one read at a time");
        rig.stop();
        rig.store.silence(Silence::Forbidden, "");
        rig.start().await;
        let states = |rows: &[BatchRecord]| rows.iter().map(|r| r.state).collect::<Vec<_>>();
        assert_eq!(states(&before), states(&rig.rows().await), "{source:?}");
        rig.stop();
        // The next start commits them itself.
        rig.store.speak();
        rig.start().await;
        rig.assert_closed(&format!("{source:?}, killed")).await;
        assert_eq!(rig.refused(), 0, "{source:?}");
    }
}

/// `delete_after_commit` leaves the file until the store has answered: it can
/// be all that has the lines.
#[tokio::test]
async fn a_file_is_not_deleted_while_its_batches_wait() {
    for source in [Source::File, Source::WholeFile] {
        let mut rig = Rig::new(source, "late-delete", &[APP], |cfg| {
            in_pairs(source)(cfg);
            let file = cfg.sources.file.as_mut().unwrap();
            file.delete_after_commit = true;
            file.delete_quiet_seconds = 0;
            file.delete_without_open_check = true;
        })
        .await;
        Box::pin(rig.end_before_the_commit(&["first", "second"], None)).await;
        rig.store.silence(Silence::Forbidden, "");
        for start in 1..=2 {
            rig.start().await;
            for _ in 0..5 {
                Box::pin(rig.ask_once()).await;
                let _ = rig.pass(true).await;
            }
            assert!(rig.path(APP).exists(), "{source:?}: start {start}");
            rig.stop();
        }
        rig.start().await;
        // One of them is gone, and the file has it.
        let uri = rig.verified(1).await.object_uri.unwrap();
        rig.store.inner.delete_object(&uri).await.unwrap();
        rig.store.speak();
        Box::pin(rig.ask_until_archived()).await;
        let deadline = Instant::now() + Duration::from_secs(60);
        while rig.path(APP).exists() {
            assert!(Instant::now() < deadline, "{source:?}: never deleted");
            Box::pin(rig.ask_once()).await;
            let _ = rig.pass(true).await;
        }
        assert_eq!(rig.lines_lost().await, Vec::<String>::new());
        assert_eq!(rig.refused(), 0, "{source:?}");
    }
}

#[tokio::test]
async fn retention_leaves_the_rows_that_wait() {
    for source in FILES {
        let mut rig = Box::pin(gone(source, "late-prune", Silence::Forbidden, "")).await;
        let store = rig.engine().store.clone();
        let later = (Utc::now() + chrono::Duration::days(400)).to_rfc3339();
        store.prune_committed_history(&later, 100).await.unwrap();
        rig.verified(1).await;
        rig.store.speak();
        Box::pin(rig.ask_until_archived()).await;
        rig.assert_nothing_lost(&format!("{source:?}, pruned"));
    }
}

/// A batch of two lines of each of `count` files is VERIFIED. The engine ends
/// before it commits any, and the files are gone.
async fn many_gone(source: Source, tag: &str, count: usize) -> Rig {
    let mut rig = Rig::new(source, tag, &["app-*.log"], in_pairs(source)).await;
    let refused = [LedgerWrite::To(BatchState::SourceCommitted); 20 * CROWD];
    FaultyLedger::install(rig.engine(), &refused).await;
    for n in 0..count {
        rig.write(&nth(n), "many", 2).await;
    }
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let rows = rig.rows().await;
        let verified = rows.iter().filter(|r| r.state == BatchState::Verified);
        if verified.count() == count {
            break;
        }
        assert!(Instant::now() < deadline, "{source:?}: {} rows", rows.len());
        let _ = rig.pass(true).await;
    }
    rig.stop();
    for n in 0..count {
        std::fs::remove_file(rig.path(&nth(n))).unwrap();
    }
    rig
}

/// More files than a round asks about: each pass commits a bounded number.
#[tokio::test]
async fn many_batches_are_asked_about_a_round_at_a_time() {
    for source in FILES {
        let mut rig = Box::pin(many_gone(source, "late-many", CROWD)).await;
        rig.store.silence(Silence::Forbidden, "");
        rig.start().await;
        assert_eq!(rig.waiting(), CROWD, "{source:?}");
        rig.store.speak();
        let deadline = Instant::now() + Duration::from_secs(60);
        let mut left = CROWD;
        while left > 0 {
            assert!(Instant::now() < deadline, "{source:?}: {left} left");
            Box::pin(rig.ask_once()).await;
            let now = rig.waiting();
            assert!(left - now <= 64, "{source:?}: from {left} to {now}");
            left = now;
        }
        rig.assert_closed(&format!("{source:?}, many")).await;
        assert_eq!(rig.refused(), 0, "{source:?}");
    }
}

/// The store never answers about the object of one file. The batches of the
/// others are committed long before that question has run out of time.
#[tokio::test]
async fn a_question_that_hangs_keeps_no_other_source_waiting() {
    const FILES_THERE: usize = 9;
    for source in FILES {
        let mut rig = Box::pin(many_gone(source, "late-hangs", FILES_THERE)).await;
        rig.store.silence(Silence::Forbidden, "");
        rig.start().await;
        assert_eq!(rig.waiting(), FILES_THERE, "{source:?}");
        // The one that is asked about first.
        let mut rows = rig.rows().await;
        rows.sort_by(|a, b| (&a.created_at, &a.batch_id).cmp(&(&b.created_at, &b.batch_id)));
        let hangs = rows.swap_remove(0);
        let uri = hangs.object_uri.as_deref().unwrap();
        rig.store.silence(Silence::NeverAnswers, uri);
        // A question may take a minute.
        let deadline = Instant::now() + Duration::from_secs(40);
        while rig.waiting() > 1 {
            let left = rig.waiting();
            assert!(Instant::now() < deadline, "{source:?}: {left} wait");
            Box::pin(rig.ask_once()).await;
        }
        for row in rig.rows().await {
            let is_hanging = row.batch_id == hangs.batch_id;
            assert_eq!(row.state == BatchState::Verified, is_hanging, "{source:?}");
        }
        rig.stop();
        rig.store.speak();
        rig.start().await;
        rig.assert_closed(&format!("{source:?}, one hangs")).await;
        assert_eq!(rig.refused(), 0, "{source:?}");
    }
}

/// A range was archived late, below what its file is committed to, and only its
/// object cannot be read at the start. The position is at the end of the file,
/// and everything above is committed: `delete_after_commit` leaves the file all
/// the same, until the store has answered.
#[tokio::test]
async fn a_file_is_not_deleted_while_a_batch_below_its_position_waits() {
    if no_mode_stops_us() {
        return;
    }
    for source in [Source::File, Source::WholeFile] {
        for is_missing in [false, true] {
            let at = format!("{source:?}, missing: {is_missing}");
            let tag = format!("late-delete-below-{is_missing}");
            let mut rig = Rig::new(source, &tag, &[APP], owed::deleting).await;
            // As in the test of a range that is left behind.
            let src = rig.path(APP).parent().unwrap().to_owned();
            rig.hold_no_file();
            let gate = rig.fail_next();
            for _ in 0..2 {
                rig.write(APP, "failed", 1).await;
                rig.pass_unforced().await;
            }
            rig.commit_past(APP, "above", 0, gate, Some(src.clone()))
                .await;
            rig.stop();
            let_in(&src);
            rig.start().await;
            let commit = LedgerWrite::To(BatchState::SourceCommitted);
            // The pass tries once more at its end.
            FaultyLedger::install(rig.engine(), &[commit, commit]).await;
            let _ = rig.pass(true).await;
            let row = rig.row_of(0, BatchState::Verified).await;
            assert!(row.resume.is_some(), "{at}: {row:#?}");
            let uri = row.object_uri.unwrap();
            let counted = rig.refused();
            rig.stop();

            rig.store.silence(Silence::Forbidden, &uri);
            for start in 1..=2 {
                rig.start().await;
                for _ in 0..5 {
                    Box::pin(rig.ask_once()).await;
                    let _ = rig.pass(true).await;
                }
                assert_eq!(rig.waiting(), 1, "{at}: start {start}");
                assert!(rig.path(APP).exists(), "{at}: start {start}");
                rig.stop();
            }
            rig.start().await;
            if is_missing {
                rig.store.inner.delete_object(&uri).await.unwrap();
            }
            rig.store.speak();
            Box::pin(rig.ask_until_archived()).await;
            let deadline = Instant::now() + Duration::from_secs(60);
            while rig.path(APP).exists() {
                assert!(Instant::now() < deadline, "{at}: never deleted");
                Box::pin(rig.ask_once()).await;
                let _ = rig.pass(true).await;
            }
            rig.assert_once(&at).await;
            assert_eq!(rig.refused(), counted, "{at}");
        }
    }
}

/// A range fails, and its file has other bytes, between the same pages, when it is
/// read again below the position. That batch is VERIFIED, and its object cannot be
/// read at the next start. It does not hold what failed. So the failed range stays
/// open and is given up by name, and its file is kept, also when the first bytes are
/// put back: they are in the file only.
#[tokio::test]
async fn a_batch_that_waits_does_not_hold_a_range_that_had_other_bytes() {
    const NAMED: &str = "its file was written again";
    if no_mode_stops_us() {
        return;
    }
    for source in [Source::File, Source::WholeFile] {
        let at = format!("{source:?}");
        let mut rig = Rig::new(source, "late-re-read-other", &[APP], owed::deleting).await;
        let path = rig.path(APP);
        let src = path.parent().unwrap().to_owned();
        rig.hold_no_file();
        let gate = rig.fail_next();
        for group in ["beside", "failed"] {
            rig.write_lines(APP, group, 1, 5_000).await;
            rig.pass_unforced().await;
        }
        rig.commit_past(APP, "above", 0, gate, Some(src.clone()))
            .await;
        rig.stop();
        let_in(&src);
        let first = std::fs::read(&path).unwrap();
        let mut second = first.clone();
        second[5_100..5_800].fill(b'y');
        std::fs::write(&path, &second).unwrap();
        let line = String::from_utf8(second[5_000..9_999].to_vec()).unwrap();
        rig.written.push(("fresh", line));

        rig.start().await;
        let commit = LedgerWrite::To(BatchState::SourceCommitted);
        // The pass tries once more at its end.
        FaultyLedger::install(rig.engine(), &[commit, commit]).await;
        let _ = rig.pass(true).await;
        let waits = rig.row_of(0, BatchState::Verified).await;
        assert!(waits.resume.is_some(), "{at}: {waits:#?}");
        rig.stop();

        rig.store
            .silence(Silence::Forbidden, waits.object_uri.as_deref().unwrap());
        rig.start().await;
        for _ in 0..5 {
            Box::pin(rig.ask_once()).await;
            let _ = rig.pass(true).await;
        }
        assert_eq!(rig.waiting(), 1, "{at}");
        assert!(rig.failed_rows().await > 0, "{at}: the range is closed");
        assert!(path.exists(), "{at}: deleted while the batch waits");
        rig.store.speak();
        rig.ask_until_none_waits().await;
        rig.settle().await;
        let mut said = 0;
        for run in ["this one", "the next one"] {
            assert_eq!(rig.lines_lost().await, ["failed"], "{at}: {run}");
            assert!(rig.failed_rows().await > 0, "{at}: {run}: it is closed");
            let now = owed::times(&rig, NAMED);
            assert!(now > said, "{at}: {run}: nobody says so");
            said = now;
            assert!(path.exists(), "{at}: {run}: deleted");
            if run == "this one" {
                rig.stop();
                std::fs::write(&path, &first).unwrap();
                rig.start().await;
                rig.write(APP, "more", 2).await;
                rig.settle().await;
                rig.settle().await;
            }
        }
    }
}

/// How a file cannot be read again for a while.
#[derive(Debug, Clone, Copy)]
enum Unreachable {
    /// Its directory is closed: the failed range is owed.
    Closed,
    /// Its directory is not there, as with a mount that is away: the VERIFIED
    /// batch has the range, and nothing is owed.
    Away,
}

/// The first lines of a file are in a VERIFIED batch whose object cannot be
/// read, and nothing of the file is committed. They are read again, which
/// fails, and the lines after them are committed to the end of the file.
async fn commit_above_what_waits(source: Source, how: Unreachable, tag: &str) -> (Rig, String) {
    let at = format!("{source:?}, {how:?}");
    let mut rig = Rig::new(source, tag, &[APP], |cfg| {
        owed::deleting(cfg);
        in_pairs(source)(cfg);
    })
    .await;
    let first = Box::pin(rig.end_before_the_commit(&["first"], None)).await;
    let uri = first[0].object_uri.clone().unwrap();
    rig.store.silence(Silence::Forbidden, &uri);
    let again = format!("{at}: it is read again");
    if matches!(how, Unreachable::Away) {
        // The row of a try from before the start has the same range. The start
        // closes it, and what it kept the file for is over.
        rig.start().await;
        rig.store.refuse_once("-b0-");
        rig.passes_until(&again, |rows| rows.len() == 2).await;
        rig.until_none_is_running().await;
        assert_eq!(rig.failed_rows().await, 1, "{at}: the control");
        rig.stop();
    }
    rig.start().await;
    assert_eq!(rig.failed_rows().await, 0, "{at}: the start closes it");
    rig.hold_no_file();
    let rows = rig.rows().await.len();
    rig.store.refuse_once("-b0-");
    let gate = rig.store.gate("-b0-");
    rig.passes_until(&again, |now| now.len() == rows + 1).await;
    // One read of a whole file is one record, and was a batch by itself until
    // here. The next line waits in its buffer for another one.
    rig.engine().config.batching.max_records = 2;
    rig.write(APP, "above", 1).await;
    rig.pass_unforced().await;
    assert_eq!(rig.rows().await.len(), rows + 1, "{at}: buffered");

    // Not the file itself: one whose ctime changed is not deleted at all.
    let src = rig.path(APP).parent().unwrap().to_owned();
    let elsewhere = rig.dir.path().join("elsewhere");
    match how {
        Unreachable::Closed => lock_out(&src),
        Unreachable::Away => {
            std::fs::rename(&src, &elsewhere).unwrap();
            std::fs::create_dir(&src).unwrap();
        }
    }
    gate.add_permits(1_000_000);
    rig.until_none_is_running().await;
    rig.pass_until_none_is_under_way().await;
    let _ = rig.pass(true).await;
    match how {
        Unreachable::Closed => let_in(&src),
        Unreachable::Away => {
            std::fs::remove_dir(&src).unwrap();
            std::fs::rename(&elsewhere, &src).unwrap();
        }
    }
    (rig, uri)
}

/// What a running engine archived itself is deleted without a question to the
/// ledger. It has to know by itself that a batch below its position waits, also
/// after a later try at that range failed and its row was closed.
#[tokio::test]
async fn a_running_engine_does_not_delete_the_file_of_a_batch_that_waits() {
    for source in [Source::File, Source::WholeFile] {
        for how in [Unreachable::Closed, Unreachable::Away] {
            if matches!(how, Unreachable::Closed) && no_mode_stops_us() {
                continue;
            }
            for is_missing in [false, true] {
                let at = format!("{source:?}, {how:?}, missing: {is_missing}");
                let tag = format!("late-delete-running-{how:?}-{is_missing}");
                let above = commit_above_what_waits(source, how, &tag);
                let (mut rig, uri) = Box::pin(above).await;
                rig.write(APP, "more", 1).await;
                for _ in 0..5 {
                    let _ = rig.pass(true).await;
                    Box::pin(rig.ask_once()).await;
                }
                // It is archived to its end, and nothing is owed or open.
                assert_eq!(rig.lines_lost().await, ["first"], "{at}");
                assert_eq!(rig.waiting(), 1, "{at}");
                let owed = rig.engine().ranges_owed(&source.source_type());
                assert_eq!((owed, rig.failed_rows().await), (0, 0), "{at}");
                assert!(rig.path(APP).exists(), "{at}: the only copy was deleted");

                if is_missing {
                    rig.store.inner.delete_object(&uri).await.unwrap();
                }
                rig.store.speak();
                Box::pin(rig.ask_until_archived()).await;
                let deadline = Instant::now() + Duration::from_secs(60);
                while rig.path(APP).exists() {
                    assert!(Instant::now() < deadline, "{at}: never deleted");
                    Box::pin(rig.ask_once()).await;
                    let _ = rig.pass(true).await;
                }
                rig.assert_once(&at).await;
                assert_eq!(rig.refused(), 0, "{at}");
            }
        }
    }
}

/// A part of what a waiting batch holds was handed back, and its file is gone
/// from its path when it is read again. The file is kept for the batch, and not
/// for that part as well, which nothing would let go of later.
#[tokio::test]
async fn a_file_is_kept_for_the_batch_that_waits_alone() {
    for source in [Source::File, Source::WholeFile] {
        for how in ["refused", "stops", "replaced"] {
            let at = format!("{source:?}, {how}");
            let tag = format!("late-kept-{how}");
            let mut rig = Rig::new(source, &tag, &[APP], |cfg| {
                owed::deleting(cfg);
                in_pairs(source)(cfg);
            })
            .await;
            let first = Box::pin(rig.end_before_the_commit(&["first"], None)).await;
            let uri = first[0].object_uri.clone().unwrap();
            rig.store.silence(Silence::Forbidden, &uri);
            rig.start().await;
            assert_eq!(rig.waiting(), 1, "{at}");
            // It is read again, so its source has nothing of it left to read.
            let gate = rig.store.gate("");
            rig.passes_until(&at, |rows| rows.len() == 2).await;
            let mut part = RecordedWindow::from_row(&first[0]);
            if let ProgressMarker::File { end_byte, .. } = &mut part.end {
                *end_byte -= 1;
            }
            let path = rig.path(APP);
            std::fs::rename(&path, rig.dir.path().join("elsewhere")).unwrap();
            let engine = rig.engine();
            let mut adapter = engine.adapters.remove(&SourceType::File).unwrap();
            let kept = |adapter: &mut dyn SourceAdapter| {
                let files = adapter.as_any_mut().downcast_mut::<FileSource>();
                files.unwrap().ranges_kept_for()
            };
            let before = kept(adapter.as_mut());
            keep_file(adapter.as_mut(), &part, false);
            engine.owed.await_reread(part.clone(), Vec::new());
            assert_eq!(kept(adapter.as_mut()), before + 1, "{at}: the control");
            match how {
                "refused" => {
                    let owed = engine.owe(adapter.as_mut(), &part, Vec::new(), &how, false);
                    assert!(owed.await, "{at}: the batch holds it");
                }
                "stops" => {
                    let name = path.display().to_string();
                    engine.owe_refused_reread(adapter.as_mut(), &name).await;
                }
                _ => {
                    let lost = Lost {
                        window: part.clone(),
                        is_gone: true,
                    };
                    let left = engine.let_go_of(adapter.as_mut(), &lost).await;
                    assert!(left == LetGo::Held, "{at}: the batch holds it");
                }
            }
            assert_eq!(kept(adapter.as_mut()), before, "{at}");
            engine.adapters.insert(SourceType::File, adapter);
            gate.add_permits(1_000_000);
        }
    }
}

/// The first batches of a file are not checked when it is gone. No committed row
/// names it, and what it held above them is archived nowhere. The start says so,
/// as one that commits them does.
#[tokio::test]
async fn what_a_file_that_is_gone_held_above_what_waits_is_named() {
    const NAMED: &str = "to byte 80) cannot be found. Anything written to it after byte 80 is not \
                         in the archive. It held at least 100 bytes when last read";
    for silent in [None, Some("-b0-"), Some("")] {
        let at = format!("silent: {silent:?}");
        let tag = format!("late-rest-{}", silent.map_or(0, |part| part.len() + 1));
        let mut rig = Rig::new(Source::File, &tag, &[APP], in_pairs(Source::File)).await;
        let gate = rig.store.gate("");
        for (group, lines) in [("first", 2), ("second", 2), ("rest", 1)] {
            rig.write(APP, group, lines).await;
        }
        rig.passes_until("the batches are sealed", |rows| rows.len() == 2)
            .await;
        rig.verify_and_stop(gate, 0).await;
        if let Some(part) = silent {
            rig.store.silence(Silence::Forbidden, part);
        }
        // Kept, or the new file could get its inode number.
        std::fs::rename(rig.path(APP), rig.dir.path().join("elsewhere")).unwrap();
        rig.write(APP, "fresh", 2).await;
        rig.start().await;
        let lines = rig.logs.lines();
        let named = lines.iter().filter(|line| line.contains(NAMED)).count();
        assert_eq!(named, 1, "{at}: {}", lines.join("\n"));

        rig.store.speak();
        let deadline = Instant::now() + Duration::from_secs(60);
        while rig.lines_lost().await != ["rest"] {
            assert!(Instant::now() < deadline, "{at}: {:#?}", rig.rows().await);
            Box::pin(rig.ask_once()).await;
        }
        assert_eq!(rig.refused(), 0, "{at}");
    }
}

/// The file was renamed to a name no pattern matches, and no descriptor is free
/// to read it again when the engine starts. Its batch is not committed for that:
/// the re-read is owed, and goes on to the lines above it.
#[tokio::test]
async fn a_renamed_file_that_could_not_be_opened_is_read_to_its_end() {
    let source = Source::File;
    let mut rig = Rig::new(source, "late-no-room", &[APP], in_pairs(source)).await;
    Box::pin(rig.end_before_the_commit(&["first"], None)).await;
    rig.write(APP, "rest", 2).await;
    rotate(&rig.path(APP));
    rig.write(APP, "fresh", 2).await;
    rig.store.silence(Silence::Forbidden, "");
    let mut engine = rig.new_engine().await;
    let files = engine.adapters.get_mut(&SourceType::File).unwrap();
    let files = files.as_any_mut().downcast_mut::<FileSource>().unwrap();
    files.hold_at_most(0);
    rig.recover(engine).await;
    rig.store.speak();
    rig.engine().late.say_now();
    for _ in 0..5 {
        Box::pin(rig.ask_once()).await;
    }
    let lines = rig.logs.lines();
    let says = "is still not committed: its file was renamed and could not be opened yet";
    let is_said = lines.iter().any(|l| l.contains(says));
    assert!(is_said, "{}", lines.join("\n"));
    assert_eq!(rig.waiting(), 1, "{:#?}", rig.rows().await);
    rig.make_room();
    let _ = rig.pass(true).await;
    Box::pin(rig.ask_until_archived()).await;
    Box::pin(rig.ask_until_none_waits()).await;
    rig.assert_once("read to its end").await;
    assert_eq!(rig.refused(), 0);
}

/// The file is written again while its batch waits: over the same first page, and
/// in a spool nothing else is recorded. What is read of it now is committed. The
/// batch has bytes that are nowhere else, and is committed too.
#[tokio::test]
async fn a_good_batch_is_not_given_up_for_other_bytes_behind_the_same_page() {
    for source in FILES {
        let at = format!("{source:?}");
        let mut rig = Rig::new(source, "late-both", &[APP], in_pairs(source)).await;
        let first = rig.end_before_the_commit_of(&["first"], None, 10_000).await;
        let mut body = std::fs::read(rig.path(APP)).unwrap();
        body[6_000..6_010].fill(b'y');
        std::fs::write(rig.path(APP), &body).unwrap();
        let line = String::from_utf8(body[..9_999].to_vec()).unwrap();
        rig.written.push(("other", line));
        rig.store
            .silence(Silence::Forbidden, first[0].object_uri.as_deref().unwrap());
        rig.start().await;
        rig.ask_until("the new bytes are committed", |rows| {
            rows.iter().any(|r| r.state == BatchState::SourceCommitted)
        })
        .await;
        assert_eq!(rig.waiting(), 1, "{at}");
        assert_eq!(rig.lines_lost().await, ["first (1 of 2)"], "{at}");
        rig.store.speak();
        Box::pin(rig.ask_until_none_waits()).await;
        assert_eq!(rig.lines_lost().await, Vec::<String>::new(), "{at}");
        rig.assert_no_open_row(&at).await;
        assert_eq!(rig.refused(), 0, "{at}");
    }
}

/// The same, and the object of the batch that waited is lost. Its row says neither
/// when the file was made nor what was below its end, so its range counts as
/// archived, by the pages. The row names that this is not proven.
#[tokio::test]
async fn a_bad_batch_is_marked_when_only_the_pages_say_that_it_is_archived() {
    for source in FILES {
        let at = format!("{source:?}");
        let mut rig = Rig::new(source, "late-marked", &[APP], in_pairs(source)).await;
        // The rig's own log begins at WARN, and one of the lines is an INFO line.
        let (logs, _capturing) = CapturedLogs::start_at(tracing::Level::INFO);
        let first = rig.end_before_the_commit_of(&["first"], None, 10_000).await;
        rig.only_pages_in_open_rows().await;
        let mut body = std::fs::read(rig.path(APP)).unwrap();
        body[6_000..6_010].fill(b'y');
        std::fs::write(rig.path(APP), &body).unwrap();
        let line = String::from_utf8(body[..9_999].to_vec()).unwrap();
        rig.written.push(("other", line));
        let uri = first[0].object_uri.clone().unwrap();
        rig.store.silence(Silence::Forbidden, &uri);
        rig.start().await;
        rig.ask_until("the new bytes are committed", |rows| {
            rows.iter().any(|r| r.state == BatchState::SourceCommitted)
        })
        .await;
        assert_eq!(rig.waiting(), 1, "{at}");
        rig.store.inner.delete_object(&uri).await.unwrap();
        rig.store.speak();
        Box::pin(rig.ask_until_none_waits()).await;
        let rows = rig.rows().await;
        let row = rows.iter().find(|r| r.batch_id == first[0].batch_id);
        let row = row.unwrap();
        assert_eq!(row.state, BatchState::Superseded, "{at}: {row:#?}");
        let is_marked = crate::same_bytes::is_closed_without_proof(row);
        assert!(is_marked, "{at}: {row:#?}");
        let says = "is taken as archived, without proof";
        let lines = logs.lines();
        let is_said = lines.iter().any(|l| l.contains(says));
        assert!(is_said, "{at}: {}", lines.join("\n"));
        // One line says "Nothing to do", and that is not so here.
        let is_done = |l: &String| l.contains("other batches have committed it");
        assert!(!lines.iter().any(is_done), "{at}: {}", lines.join("\n"));
    }
}

/// While a batch waits, its range is read again and committed in an object of its
/// own, and that object is lost or damaged. It is no reason to give up the batch
/// that waits, whose object is good: that one is committed too.
async fn a_bad_copy_does_not_count(source: Source, is_missing: bool) {
    let at = format!("{source:?}, missing: {is_missing}");
    let tag = format!("late-bad-copy-{is_missing}");
    let mut rig = Rig::new(source, &tag, &[APP], in_pairs(source)).await;
    let mut verified = Box::pin(rig.end_before_the_commit(&["first"], None)).await;
    let first = verified.remove(0);
    let object = first.object_uri.clone().unwrap();
    rig.store.silence(Silence::Forbidden, &object);
    rig.start().await;
    rig.ask_until("the range is committed again", |rows| {
        rows.iter().any(|r| r.state == BatchState::SourceCommitted)
    })
    .await;
    let rows = rig.rows().await;
    let copy = rows.iter().find(|r| r.state == BatchState::SourceCommitted);
    let copy = copy.unwrap().clone();
    assert_eq!(copy.object_sha256, first.object_sha256, "{at}");
    assert_ne!(copy.object_uri, first.object_uri, "{at}");
    let state = |rows: Vec<BatchRecord>| {
        let row = rows.into_iter().find(|r| r.batch_id == first.batch_id);
        row.unwrap().state
    };

    // The store was asked before the copy was committed. So nobody has looked at
    // its object, and the batch goes on waiting.
    let of = source.source_type();
    Box::pin(rig.engine().act_on_an_early_answer(&of)).await;
    assert_eq!(state(rig.rows().await), BatchState::Verified, "{at}");
    assert_eq!(rig.waiting(), 1, "{at}");

    let uri = copy.object_uri.as_deref().unwrap();
    if is_missing {
        rig.store.inner.delete_object(uri).await.unwrap();
    } else {
        rig.store.inner.corrupt(uri);
    }
    rig.store.speak();
    Box::pin(rig.ask_until_none_waits()).await;
    assert_eq!(state(rig.rows().await), BatchState::SourceCommitted, "{at}");
    let says = format!(
        "batch {} committed the same range as VERIFIED batch {} with the same bytes, but its \
         stored batch no longer checks out",
        copy.batch_id, first.batch_id
    );
    let lines = rig.logs.lines();
    let line = lines.iter().find(|l| l.contains(&says));
    let line = line.unwrap_or_else(|| panic!("{at}: {}", lines.join("\n")));
    let then = format!("{} is committed as before", first.batch_id);
    assert!(line.contains(&then), "{at}: {line}");
    assert_eq!(rig.refused(), 0, "{at}");
}

#[tokio::test]
async fn a_good_batch_is_not_given_up_for_a_bad_copy() {
    for source in FILES {
        for is_missing in [true, false] {
            Box::pin(a_bad_copy_does_not_count(source, is_missing)).await;
        }
    }
}

#[cfg(feature = "kafka")]
#[tokio::test]
#[ignore = "requires a running Kafka broker"]
async fn a_good_batch_of_a_topic_is_not_given_up_for_a_bad_copy() {
    live::require_broker();
    for is_missing in [true, false] {
        Box::pin(a_bad_copy_does_not_count(Source::Kafka, is_missing)).await;
    }
}

/// A store that confirms the size alone, and a configuration that takes that for
/// a commit. It is enough for the copy too, so the range is archived once. But a
/// batch whose content the store had confirmed (`was_strong`) does not give way to
/// such a copy: it is committed as well.
async fn a_copy_is_checked_as_a_commit_is(source: Source, was_strong: bool) {
    use vtop_state::VerificationClass::{SizeOnly, Strong};
    let at = format!("{source:?}, strong: {was_strong}");
    let tag = format!("late-size-only-{was_strong}");
    let mut rig = Rig::new(source, &tag, &[APP], |cfg| {
        in_pairs(source)(cfg);
        cfg.upload.require_strong_verification = false;
    })
    .await;
    let order = std::sync::atomic::Ordering::SeqCst;
    rig.store.size_only.store(!was_strong, order);
    let mut verified = Box::pin(rig.end_before_the_commit(&["first"], None)).await;
    let first = verified.remove(0);
    let class = if was_strong { Strong } else { SizeOnly };
    assert_eq!(first.verification_class, Some(class), "{at}");
    rig.store.size_only.store(true, order);
    let object = first.object_uri.as_deref().unwrap();
    rig.store.silence(Silence::Forbidden, object);
    rig.start().await;
    rig.ask_until("the range is committed again", |rows| {
        rows.iter().any(|r| r.state == BatchState::SourceCommitted)
    })
    .await;
    // In an object of its own: two rows of one object would count as one.
    let rows = rig.rows().await;
    let copy = rows.iter().find(|r| r.state == BatchState::SourceCommitted);
    let copy = copy.unwrap();
    assert_ne!(copy.object_uri, first.object_uri, "{at}");
    assert_eq!(copy.verification_class, Some(SizeOnly), "{at}");
    assert_eq!(rig.waiting(), 1, "{at}");
    rig.store.speak();
    Box::pin(rig.ask_until_none_waits()).await;
    let rows = rig.rows().await;
    let row = rows.iter().find(|r| r.batch_id == first.batch_id);
    let ends = if was_strong {
        rig.assert_no_open_row(&at).await;
        BatchState::SourceCommitted
    } else {
        rig.assert_closed(&at).await;
        BatchState::Superseded
    };
    assert_eq!(row.unwrap().state, ends, "{at}");
    let lines = rig.logs.lines().join("\n");
    let is_refused = lines.contains("no longer checks out");
    assert_eq!(is_refused, was_strong, "{at}: {lines}");
}

#[tokio::test]
async fn a_copy_in_a_store_that_confirms_the_size_alone() {
    for source in FILES {
        Box::pin(a_copy_is_checked_as_a_commit_is(source, false)).await;
    }
}

#[tokio::test]
async fn a_batch_whose_content_was_confirmed_is_not_given_up_for_a_size() {
    for source in FILES {
        Box::pin(a_copy_is_checked_as_a_commit_is(source, true)).await;
    }
}

#[cfg(feature = "kafka")]
#[tokio::test]
#[ignore = "requires a running Kafka broker"]
async fn a_copy_of_a_topic_in_a_store_that_confirms_the_size_alone() {
    live::require_broker();
    for was_strong in [false, true] {
        Box::pin(a_copy_is_checked_as_a_commit_is(Source::Kafka, was_strong)).await;
    }
}

/// The same, and the object of the batch that waits is bad too. Then the archive
/// has the range in name only, and nothing reads it again: that is an ERROR.
async fn both_objects_are_bad(source: Source) {
    let at = format!("{source:?}");
    let mut rig = Rig::new(source, "late-both-bad", &[APP], in_pairs(source)).await;
    let first = Box::pin(rig.end_before_the_commit(&["first"], None)).await;
    let object = first[0].object_uri.clone().unwrap();
    rig.store.silence(Silence::Forbidden, &object);
    rig.start().await;
    rig.ask_until("the range is committed again", |rows| {
        rows.iter().any(|r| r.state == BatchState::SourceCommitted)
    })
    .await;
    let mut rows = rig.rows().await;
    rows.retain(|r| r.state == BatchState::SourceCommitted);
    let copy = rows.remove(0);
    let uri = copy.object_uri.unwrap();
    assert_ne!(uri, object, "{at}");
    rig.store.inner.corrupt(&uri);
    rig.store.inner.delete_object(&object).await.unwrap();
    rig.store.speak();
    Box::pin(rig.ask_until_none_waits()).await;
    let says = format!("the object of committed batch {} does not", copy.batch_id);
    let lines = rig.logs.lines();
    let error = lines.iter().find(|l| l.contains(&says));
    let error = error.unwrap_or_else(|| panic!("{at}: {}", lines.join("\n")));
    assert!(
        error.contains("ERROR") && error.contains(&uri),
        "{at}: {error}"
    );
}

#[tokio::test]
async fn a_range_whose_two_objects_are_bad_is_named() {
    for source in FILES {
        Box::pin(both_objects_are_bad(source)).await;
    }
}

#[cfg(feature = "kafka")]
#[tokio::test]
#[ignore = "requires a running Kafka broker"]
async fn a_range_of_a_topic_whose_two_objects_are_bad_is_named() {
    live::require_broker();
    Box::pin(both_objects_are_bad(Source::Kafka)).await;
}

/// The row of a batch has no topic id, and the topic is made again while it waits.
/// The new records have its offsets, and that shows nothing of the old ones.
#[cfg(feature = "kafka")]
#[tokio::test]
#[ignore = "requires a running Kafka broker"]
async fn a_batch_without_a_topic_id_is_not_given_up_for_a_topic_made_again() {
    live::require_broker();
    let source = Source::Kafka;
    let mut rig = Rig::new(source, "late-no-id", &[APP], in_pairs(source)).await;
    let mut verified = Box::pin(rig.end_before_the_commit(&["first"], None)).await;
    let first = verified.remove(0);
    rig.store
        .silence(Silence::Forbidden, first.object_uri.as_deref().unwrap());
    rig.delete(APP).await;
    rig.write(APP, "fresh", 2).await;
    let mut engine = rig.new_engine().await;
    let ledger = FaultyLedger::install(&mut engine, &[]).await;
    let id = first.batch_id.clone();
    ledger.without_topic_id.lock().unwrap().push(id);
    rig.recover(engine).await;
    rig.ask_until("the new records are committed", |rows| {
        rows.iter().any(|r| r.state == BatchState::SourceCommitted)
    })
    .await;
    assert_eq!(rig.waiting(), 1, "{:#?}", rig.rows().await);
    rig.store.speak();
    Box::pin(rig.ask_until_none_waits()).await;
    rig.assert_once("a topic made again").await;
}
