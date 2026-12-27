//! A start whose newest committed row of a path is of the file that was there
//! before. The file now at the path has none yet: its first range was under way
//! or had failed when the engine was killed, and the range above it is VERIFIED.
//! What is committed of the old file says nothing about the first range of the
//! new one, which is read again.
//!
//! For Kafka the table asks it ([`Scenario::FirstRangeOpenAtStart`]): a
//! partition's rows carry the id of their topic, and those of a topic that was
//! made again do not position it.

use super::*;

/// What was at the path before the file whose ranges are open.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Before {
    /// Nothing: what a start makes of the open ranges by themselves.
    Nothing,
    /// The same file, whose first lines are committed.
    ItsFirstLines,
    /// A file that was renamed, or deleted once it was archived. The one now
    /// there is shorter than that was.
    Renamed,
    /// The same, and it has grown past the old end when the engine starts.
    RenamedAndShorter,
    /// Longer content of the same file. It was truncated in place, which keeps
    /// the inode, and is shorter than that was when the engine starts.
    Longer,
    /// The same, and it has grown past the old end by then.
    Shorter,
}

/// An engine that was killed with the lines of `lower` under way, or failed,
/// and those of `upper` VERIFIED. The store works again.
async fn killed(source: Source, tag: &str, before: Before, failed: bool, delete: bool) -> Rig {
    let mut rig = Rig::new(source, tag, &[APP], |cfg| {
        cfg.batching.max_records = 2;
        if let Some(file) = cfg.sources.file.as_mut().filter(|_| delete) {
            file.delete_after_commit = true;
            file.delete_quiet_seconds = 0;
            file.delete_without_open_check = true;
        }
    })
    .await;
    let path = rig.path(APP);
    if before != Before::Nothing {
        rig.write(APP, "archived", 5).await;
        rig.settle().await;
        assert_eq!(rig.lines_lost().await, Vec::<String>::new());
    }
    match before {
        Before::Nothing | Before::ItsFirstLines => {}
        Before::Renamed if delete => assert!(!path.exists(), "it is archived"),
        Before::Renamed | Before::RenamedAndShorter => rotate(&path),
        Before::Longer | Before::Shorter => std::fs::write(&path, "").unwrap(),
    }
    let start = match before {
        Before::ItsFirstLines => 100,
        _ => 0,
    };
    let is_lower = move |row: &BatchRecord| {
        start_position(&row.progress_start) == start && row.state != BatchState::SourceCommitted
    };
    let gate = rig.store.gate(&format!("-b{start}-"));
    for group in ["lower", "upper"] {
        for _ in 0..2 {
            rig.write(APP, group, 1).await;
            rig.pass_unforced().await;
        }
    }
    let is_verified = |row: &BatchRecord| {
        start_position(&row.progress_start) == start + 40 && row.state == BatchState::Verified
    };
    rig.passes_until("the upper range is verified", |rows| {
        rows.iter().any(is_verified) && rows.iter().any(is_lower)
    })
    .await;
    if failed {
        for _ in 0..200 {
            rig.store.refuse_once(&format!("-b{start}-"));
        }
        gate.add_permits(1_000_000);
        rig.passes_until("the lower range failed", |rows| {
            let failed = [BatchState::Failed, BatchState::ReplayRequired];
            rows.iter()
                .any(|row| is_lower(row) && failed.contains(&row.state))
        })
        .await;
    }
    let rows = rig.rows().await;
    assert!(rows.iter().any(is_verified), "still: {rows:#?}");
    rig.stop();
    rig.store.gates.lock().unwrap().clear();
    rig.store.refused.lock().unwrap().clear();
    if matches!(before, Before::Shorter | Before::RenamedAndShorter) {
        rig.write(APP, "later", 2).await;
    }
    rig
}

/// What two starts leave beside an archive with every line.
#[derive(Debug, Default, PartialEq)]
struct Left {
    /// The groups that are in more than one object.
    twice: Vec<String>,
    /// How many ranges were counted as not to be read again.
    refused: u64,
    /// How many lines of the log name a loss.
    named: usize,
    /// How many rows are open. The start after the one that archived a range
    /// closes its failed row.
    open: usize,
}

/// Start the engine twice. No line is missing after either start, and the audit
/// finds no hole.
async fn two_starts(rig: &mut Rig, case: &str) -> Left {
    let mut left = Left::default();
    for start in 1..=2 {
        let heard = rig.logs.lines().len();
        rig.start().await;
        rig.settle().await;
        let at_path = rig.path(APP).exists();
        let lost = rig.lines_lost().await;
        let rows = rig.rows().await;
        let holes = holes(&rows);
        left.open = rows.iter().filter(|row| !row.state.is_terminal()).count();
        let rows: Vec<_> = rows
            .iter()
            .map(|row| {
                let start = start_position(&row.progress_start);
                (start, end_position(&row.progress_end), row.state)
            })
            .collect();
        let of = format!(
            "{case}, start {start}, the file is there: {at_path}, holes: {holes:?}, rows: {rows:?}"
        );
        assert_eq!(lost, Vec::<String>::new(), "lost: {of}");
        assert!(holes.is_empty(), "{of}");
        let mut lines = rig.logs.lines().split_off(heard);
        let losses = Told::ALL.iter().filter(|told| told.names_a_loss());
        let losses: Vec<&str> = losses.flat_map(|told| told.phrases()).copied().collect();
        lines.retain(|line| losses.iter().any(|loss| line.contains(loss)));
        left.named += lines.len();
        eprintln!("{of}, named: {lines:?}");
        left.refused = rig.refused();
        left.twice = rig.groups(|copies| copies > 1).await;
        rig.stop();
    }
    left
}

/// The stretches that `vtopctl audit-coverage` reports for these rows.
fn holes(rows: &[BatchRecord]) -> Vec<(u64, u64)> {
    let units = crate::coverage::audit(rows.iter().cloned()).into_iter();
    let holes = units.flat_map(|unit| [unit.failed_holes, unit.unexplained_holes]);
    holes.flatten().map(|hole| (hole.start, hole.end)).collect()
}

/// What was at the path before changes nothing: neither what is archived, nor
/// what is said of it.
async fn is_read_as_if_nothing_was_there(source: Source, before: Before, delete: bool) {
    let mut wrong = Vec::new();
    for failed in [false, true] {
        let mut left = Vec::new();
        for was in [Before::Nothing, before] {
            let case = format!("{source:?}, before it {was:?}, failed {failed}, delete {delete}");
            let tag = format!("old-seed-{before:?}-{was:?}-{failed}-{delete}");
            let mut rig = killed(source, &tag, was, failed, delete).await;
            assert!(rig.path(APP).exists(), "{case}: it has open ranges");
            left.push(two_starts(&mut rig, &case).await);
            assert_eq!(rig.path(APP).exists(), !delete, "{case}: it is archived");
        }
        eprintln!("LEFT {source:?}, {before:?}, failed {failed}, delete {delete}: {left:?}");
        let is_quiet = left
            .iter()
            .all(|l| (l.refused, l.named, l.open) == (0, 0, 0));
        if left[0] != left[1] || !(is_quiet || delete) {
            wrong.push((failed, left));
        }
    }
    assert!(wrong.is_empty(), "{source:?}, {before:?}: {wrong:?}");
}

macro_rules! starts {
    ($($name:ident: $before:ident,)*) => {
        $(mod $name {
            use super::*;

            #[tokio::test]
            async fn file() {
                is_read_as_if_nothing_was_there(Source::File, Before::$before, false).await;
            }

            #[tokio::test]
            async fn whole_file() {
                is_read_as_if_nothing_was_there(Source::WholeFile, Before::$before, false).await;
            }

            #[tokio::test]
            async fn spool() {
                is_read_as_if_nothing_was_there(Source::SyslogSpool, Before::$before, false).await;
            }
        })*
    };
}

starts! {
    its_own_first_lines_are_committed: ItsFirstLines,
    the_file_before_it_was_renamed: Renamed,
    the_file_before_it_was_renamed_and_shorter: RenamedAndShorter,
    truncated_and_shorter_than_before: Longer,
    truncated_and_longer_than_before: Shorter,
}

/// With `delete_after_commit` each new file follows one that is gone, and it is
/// deleted itself once all of it is archived, not before.
#[tokio::test]
async fn a_file_is_not_deleted_before_its_first_range_is_archived() {
    for source in [Source::File, Source::WholeFile] {
        is_read_as_if_nothing_was_there(source, Before::Renamed, true).await;
    }
}

/// How far the first batch of the new content got before the engine was stopped.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Got {
    /// Its object was refused.
    Failed,
    /// Its object was on the way to the store.
    UnderWay,
    /// Its object was stored, and its manifest was not.
    Uploaded,
    /// VERIFIED. The next start finds other bytes in its object.
    VerifiedAndBad,
    /// VERIFIED. The next start does not find its object.
    VerifiedAndGone,
    /// VERIFIED, and its object is good.
    Verified,
}

const GOT: [Got; 5] = [
    Got::Failed,
    Got::UnderWay,
    Got::Uploaded,
    Got::VerifiedAndBad,
    Got::VerifiedAndGone,
];

/// What there is beside that batch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Beside {
    Nothing,
    /// A batch of the new content below it, VERIFIED and not recorded as
    /// committed.
    ABatchBelow,
    /// A batch of the new content above it, VERIFIED.
    ABatchAbove,
    /// Both: it is a batch in the middle of the new content.
    ABatchBelowAndOneAbove,
    /// A batch above it, and the row of the batch below that is closed.
    ABatchAboveAndItIsClosed,
    /// A batch above it, committed.
    ACommittedBatchAbove,
    /// The last batch of the old content, VERIFIED and not recorded as committed.
    /// What is committed of that content is shorter than the new one.
    ABatchOfTheOldContent,
    /// A start that closed the row, as the releases before v0.13.0 do.
    AStartThatClosedIt,
    /// A start whose own attempt failed as well.
    AStartThatFailed,
    /// A start that could not open the spool.
    AStartThatCannotOpenIt,
    /// The engine found the spool empty, and it was longer than before when the
    /// batch was read.
    AnEmptySpool,
    /// The batch began at the end of the last one of the old content. That one was
    /// archived a second time, and closed as a copy of the first.
    ACopyOfAnOldBatch,
    /// The spool was written over once more before. The batch of what it held in
    /// between is VERIFIED and not recorded as committed.
    ABatchInBetween,
    /// The same, and the row is closed.
    ABatchInBetweenAndItIsClosed,
}

/// A file was archived, and written over in place with the same first page and
/// less after it. The first batch of that is not archived when the engine stops,
/// and the file grows past its old length. All of the new content is read.
async fn reads_a_batch_that_is_not_archived_again(source: Source, got: Got, beside: Beside) {
    let case = format!("{source:?}, the first batch of the new content: {got:?}, {beside:?}");
    let middle = beside == Beside::ABatchBelowAndOneAbove;
    let below = beside == Beside::ABatchBelow || middle;
    let waits = beside == Beside::ABatchOfTheOldContent;
    let is_copy = beside == Beside::ACopyOfAnOldBatch;
    let between = [
        Beside::ABatchInBetween,
        Beside::ABatchInBetweenAndItIsClosed,
    ];
    let between = between.contains(&beside);
    let (from, end): (i128, i128) = match beside {
        Beside::ABatchBelow => (4_220, 4_240),
        // It fills a batch.
        Beside::ABatchBelowAndOneAbove => (4_220, 4_220 + 20 * 44),
        Beside::ACopyOfAnOldBatch => (4_200, 4_240),
        Beside::ABatchInBetween | Beside::ABatchInBetweenAndItIsClosed => (0, 4_120),
        _ => (0, 4_240),
    };
    let batch = format!("-b{from}-{end}");
    let batch = batch.as_str();
    let tag = format!("rewritten-{got:?}-{beside:?}");
    let mut rig = Rig::new(source, &tag, &[APP], |cfg| {
        // The first batch of the new content. A whole file is one record.
        cfg.batching.max_records = match source {
            Source::WholeFile => 1,
            _ if waits => 48,
            _ => 44,
        };
    })
    .await;
    // 4,200 bytes, over the page a fingerprint covers.
    rig.write_lines(APP, "page", 42, 100).await;
    let mut page = std::fs::read(rig.path(APP)).unwrap();
    rig.settle().await;
    let refused = [LedgerWrite::To(BatchState::SourceCommitted); 1_000];
    if waits {
        FaultyLedger::install(rig.engine(), &refused).await;
    }
    rig.write(APP, "old", 4).await;
    rig.settle().await;
    let lost: &[&str] = if waits { &["old"] } else { &[] };
    assert_eq!(rig.lines_lost().await, lost, "{case}");

    if beside == Beside::AnEmptySpool {
        std::fs::write(rig.path(APP), "").unwrap();
        rig.pass_unforced().await;
    }
    if between || is_copy {
        // Its commit is not recorded either.
        FaultyLedger::install(rig.engine(), &refused).await;
        std::fs::write(rig.path(APP), &page).unwrap();
        if is_copy {
            // One read of the first object fails, so the same bytes get another.
            rig.store.fail_reads("-b0-4200", 1);
        }
        if between {
            rig.write(APP, "between", 2).await;
        }
        rig.settle().await;
    }
    if is_copy {
        // The engine has closed it, and goes on. A start in between would read
        // the page once more, commit that, and so end the evidence.
        let is_closed = |row: &BatchRecord| {
            start_position(&row.progress_start) == 0 && row.state == BatchState::Superseded
        };
        let rows = rig.rows().await;
        assert!(rows.iter().any(is_closed), "{case}: {rows:#?}");
    }
    if waits || between {
        page.truncate(4_100);
    }
    if !is_copy {
        std::fs::write(rig.path(APP), page).unwrap();
    }
    if waits {
        rig.write(APP, "fresh", 5).await;
    }
    if below {
        FaultyLedger::install(rig.engine(), &refused).await;
        rig.write(APP, "fresh", 1).await;
        rig.settle().await;
        rig.write(APP, "fresh", if middle { 44 } else { 1 }).await;
    } else {
        rig.write(APP, "fresh", if between { 1 } else { 2 }).await;
    }
    if beside == Beside::AnEmptySpool {
        rig.write(APP, "more", 10).await;
    }
    let above = [
        Beside::ABatchAbove,
        Beside::ABatchBelowAndOneAbove,
        Beside::ABatchAboveAndItIsClosed,
        Beside::ACommittedBatchAbove,
    ];
    let above = above.contains(&beside);
    let gate = above.then(|| rig.store.gate(batch));
    if above {
        // Read while the first batch is under way. It fills a batch.
        rig.pass_unforced().await;
        rig.write(APP, "above", 44).await;
        rig.passes_until("the batch above it is verified", |rows| {
            rows.iter().any(|row| {
                start_position(&row.progress_start) == end && row.state == BatchState::Verified
            })
        })
        .await;
    }
    let states: &[BatchState] = match got {
        Got::Failed => {
            for _ in 0..200 {
                rig.store.refuse_once(batch);
            }
            if let Some(gate) = gate {
                gate.add_permits(1_000_000);
            }
            &[BatchState::Failed, BatchState::ReplayRequired]
        }
        Got::UnderWay => {
            rig.store.gate(batch);
            &[BatchState::Checksummed]
        }
        Got::Uploaded => {
            rig.store.gate_manifest(batch);
            &[BatchState::ObjectUploaded]
        }
        Got::VerifiedAndBad | Got::VerifiedAndGone | Got::Verified => {
            FaultyLedger::install(rig.engine(), &refused).await;
            &[BatchState::Verified]
        }
    };
    let is_there =
        |row: &BatchRecord| end_position(&row.progress_end) == end && states.contains(&row.state);
    if (below && !middle) || between || is_copy {
        // Its lines do not fill a batch.
        rig.settle().await;
    }
    rig.passes_until(&case, |rows| rows.iter().any(is_there))
        .await;
    let rows = rig.rows().await;
    rig.stop();
    if beside == Beside::AStartThatFailed {
        rig.start().await;
        rig.settle().await;
        rig.stop();
    }
    rig.store.gates.lock().unwrap().clear();
    rig.store.manifest_gates.lock().unwrap().clear();
    rig.store.refused.lock().unwrap().clear();
    match got {
        Got::VerifiedAndBad => rig.store.fail_reads(batch, 1),
        Got::VerifiedAndGone => {
            let row = rows.iter().find(|row| is_there(row));
            let uri = row.and_then(|row| row.object_uri.as_deref()).unwrap();
            rig.store.inner.delete_object(uri).await.unwrap();
        }
        _ => {}
    }
    let is_closed = [
        Beside::AStartThatClosedIt,
        Beside::ABatchAboveAndItIsClosed,
        Beside::ABatchInBetweenAndItIsClosed,
    ];
    if is_closed.contains(&beside) {
        close_open_rows(&*rig.new_engine().await).await;
    }
    if beside == Beside::ACommittedBatchAbove {
        let engine = rig.new_engine().await;
        let mut rows = claimed_rows(&engine).await;
        rows.retain(|row| row.state == BatchState::Verified);
        assert_eq!(rows.len(), 1, "{case}: {rows:?}");
        let committed = engine.store.mark_source_committed(&rows[0].batch_id);
        committed.await.unwrap();
    }

    // Past the 4,280 that were archived before.
    rig.write(APP, "later", 10).await;
    if beside == Beside::AStartThatCannotOpenIt {
        lock_out(&rig.path(APP));
        rig.start().await;
        let_in(&rig.path(APP));
        rig.settle().await;
        rig.stop();
    }
    let left = two_starts(&mut rig, &case).await;
    eprintln!("LEFT {case}: {left:?}");
    // The page is in both contents.
    let page = if waits { "page (41 of 42)" } else { "page" };
    let want = Left {
        twice: vec![page.to_owned()],
        ..Left::default()
    };
    assert_eq!(left, want, "{case}");
}

/// The open rows of a ledger, claimed for `engine`.
async fn claimed_rows(engine: &Engine) -> Vec<BatchRecord> {
    let (now, lease) = (Utc::now(), chrono::Duration::seconds(60));
    let (from, to) = (now.to_rfc3339(), (now + lease).to_rfc3339());
    let name = &engine.config.engine.name;
    let rows = engine.store.claim_incomplete_batches(name, &from, &to);
    rows.await.unwrap()
}

/// Close every failed row of a ledger, as a start of an earlier release does with
/// one that ends below what is committed.
async fn close_open_rows(engine: &Engine) {
    let mut rows = claimed_rows(engine).await;
    rows.retain(|row| row.state != BatchState::Verified);
    assert!(!rows.is_empty(), "no row failed");
    for row in rows {
        let id = &row.batch_id;
        engine.store.mark_failed(id, "a test").await.unwrap();
        let patch = BatchPatch::default();
        let closed = engine
            .store
            .update_batch_state(id, BatchState::Superseded, &patch);
        closed.await.unwrap();
    }
}

macro_rules! not_archived {
    ($($name:ident: $got:ident, $beside:ident,)*) => {
        $(#[tokio::test]
        async fn $name() {
            let (got, beside) = (Got::$got, Beside::$beside);
            reads_a_batch_that_is_not_archived_again(Source::SyslogSpool, got, beside).await;
        })*
    };
}

not_archived! {
    rewritten_spool_failed: Failed, Nothing,
    rewritten_spool_under_way: UnderWay, Nothing,
    rewritten_spool_uploaded: Uploaded, Nothing,
    rewritten_spool_verified_and_bad: VerifiedAndBad, Nothing,
    rewritten_spool_verified_and_gone: VerifiedAndGone, Nothing,
    rewritten_spool_failed_above_a_verified_batch: Failed, ABatchBelow,
    rewritten_spool_failed_below_a_verified_batch: Failed, ABatchAbove,
    rewritten_spool_failed_between_two_verified_batches: Failed, ABatchBelowAndOneAbove,
    rewritten_spool_closed_below_a_verified_batch: Failed, ABatchAboveAndItIsClosed,
    rewritten_spool_failed_below_a_committed_batch: Failed, ACommittedBatchAbove,
    rewritten_spool_failed_and_an_old_batch_waits: Failed, ABatchOfTheOldContent,
    rewritten_spool_failed_above_a_copy: Failed, ACopyOfAnOldBatch,
    rewritten_spool_twice_and_failed: Failed, ABatchInBetween,
    rewritten_spool_twice_and_verified: Verified, ABatchInBetween,
    rewritten_spool_twice_and_closed: Failed, ABatchInBetweenAndItIsClosed,
    rewritten_spool_failed_and_closed: Failed, AStartThatClosedIt,
    rewritten_spool_failed_twice: Failed, AStartThatFailed,
    rewritten_spool_failed_after_it_was_empty: Failed, AnEmptySpool,
    rewritten_spool_failed_and_cannot_be_opened: Failed, AStartThatCannotOpenIt,
    rewritten_spool_verified_and_cannot_be_opened: Verified, AStartThatCannotOpenIt,
}

#[tokio::test]
async fn a_rewritten_file_reads_its_first_batch_again() {
    for source in [Source::File, Source::WholeFile] {
        for got in GOT {
            reads_a_batch_that_is_not_archived_again(source, got, Beside::Nothing).await;
        }
    }
}

/// The first batch of a new spool fails, or is under way again when the engine is
/// stopped, and the one above it is archived. The spool was not written over, and
/// no start may take it for that: all above the batch would be archived twice.
///
/// `committed`: the spool cannot be opened when the batch fails, so it is not
/// handed back, and the one above it is committed. The batch is tried again after
/// that, and fails again. Without it the one above waits.
async fn the_first_batch_fails_again(committed: bool, under_way: bool) {
    let case = format!("the first batch fails, above committed {committed}, under way {under_way}");
    let tag = format!("fails-again-{committed}-{under_way}");
    let mut rig = Rig::new(Source::SyslogSpool, &tag, &[APP], |cfg| {
        cfg.batching.max_records = 2;
    })
    .await;
    let is_above = |rows: &[BatchRecord], state| {
        let mut above = rows
            .iter()
            .filter(|row| start_position(&row.progress_start) == 40);
        above.any(|row| row.state == state)
    };
    let refuse = |rig: &Rig| (0..1_000).for_each(|_| rig.store.refuse_once("-b0-40"));
    if committed {
        rig.leave_behind(APP, "lower", 2, "upper", true).await;
        refuse(&rig);
        let_in(&rig.path(APP));
    } else {
        let gate = rig.store.gate("-b0-40");
        for group in ["lower", "upper"] {
            rig.write(APP, group, 2).await;
            rig.pass_unforced().await;
        }
        rig.passes_until("the batch above it is verified", |rows| {
            is_above(rows, BatchState::Verified)
        })
        .await;
        refuse(&rig);
        gate.add_permits(1_000_000);
    }
    rig.settle().await;
    rig.stop();

    if under_way {
        rig.store.refused.lock().unwrap().clear();
        rig.store.gates.lock().unwrap().clear();
        rig.store.gate("-b0-40");
    }
    rig.start().await;
    // A pass waits for a batch that is under way.
    let _ = tokio::time::timeout(Duration::from_secs(3), rig.settle()).await;
    let rows = rig.rows().await;
    let of = SourceType::SyslogSpool;
    let begun = rig.engine().store.begun_again_since_the_last_commit(of);
    assert!(begun.await.unwrap().is_empty(), "{case}: {rows:#?}");
    let is_first = |row: &&BatchRecord| start_position(&row.progress_start) == 0;
    let tried = rows.iter().filter(is_first).count();
    assert!(tried > 1, "{case}: it was not tried again: {rows:#?}");
    assert_eq!(
        is_above(&rows, BatchState::SourceCommitted),
        committed,
        "{case}"
    );
    rig.stop();
    rig.store.refused.lock().unwrap().clear();
    rig.store.gates.lock().unwrap().clear();
    rig.write(APP, "later", 2).await;
    let left = two_starts(&mut rig, &case).await;
    assert_eq!(left, Left::default(), "{case}");
}

#[tokio::test]
async fn a_spool_whose_first_batch_fails_again_was_not_written_over() {
    for committed in [false, true] {
        for under_way in [false, true] {
            the_first_batch_fails_again(committed, under_way).await;
        }
    }
}
