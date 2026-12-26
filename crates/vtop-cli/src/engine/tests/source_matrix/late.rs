//! VERIFIED batches whose objects could not be read when the engine started
//! ([`crate::engine::late`]): committed once the store shows that they are good,
//! in the order of their ranges, and called lost only when they are.
//!
//! The scenarios of the table that are named after the store ask all four
//! sources. Here are the cases that a file or a spool alone can have, or that
//! need no broker to be shown.

use super::*;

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
    /// before it commits any.
    pub(super) async fn end_before_the_commit(
        &mut self,
        groups: &[&'static str],
        failed: Option<&str>,
    ) {
        self.end_before_the_commit_of(groups, failed, 20).await;
    }

    async fn end_before_the_commit_of(
        &mut self,
        groups: &[&'static str],
        failed: Option<&str>,
        len: usize,
    ) {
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
        assert_eq!(failures, usize::from(failed.is_some()));
        self.stop();
        self.store.gates.lock().unwrap().clear();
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

    /// The VERIFIED rows by range; the `n`th.
    pub(super) async fn verified(&self, n: usize) -> BatchRecord {
        let mut rows = self.rows().await;
        rows.retain(|r| r.state == BatchState::Verified);
        rows.sort_by_key(|r| start_position(&r.progress_start));
        rows.swap_remove(n)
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
        for is_gone in [true, false] {
            let at = format!("{source:?}, gone: {is_gone}");
            let tag = format!("late-below-{is_gone}");
            let mut rig = Rig::new(source, &tag, &[APP], in_pairs(source)).await;
            Box::pin(rig.end_before_the_commit(&["failed", "first", "second"], Some("failed")))
                .await;
            rig.store.silence(Silence::Forbidden, "");
            if is_gone {
                rig.take_away(APP).await;
            }
            rig.start().await;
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
                if start == 1 {
                    say_what_they_wait_for(&mut rig, &at).await;
                }
                rig.stop();
                rig.start().await;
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
            for is_gone in [true, false] {
                let at = format!("{source:?}, missing: {is_missing}, gone: {is_gone}");
                let tag = format!("late-bad-{is_missing}-{is_gone}");
                let mut rig = Rig::new(source, &tag, &[APP], in_pairs(source)).await;
                Box::pin(rig.end_before_the_commit(&["first", "second"], None)).await;
                rig.store.silence(Silence::Forbidden, "");
                if is_gone {
                    rig.take_away(APP).await;
                }
                rig.start().await;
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
    for source in [Source::File, Source::WholeFile] {
        for groups in [&["first"][..], &["first", "second"]] {
            let at = format!("{source:?}, {} batches", groups.len());
            let tag = format!("late-cut-{}", groups.len());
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

/// The store is back at the next start, and the file is gone. The start commits
/// the batches, and the rows of the re-reads that failed are no losses.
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
