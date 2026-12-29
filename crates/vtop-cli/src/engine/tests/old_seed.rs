//! A start whose newest committed row of a path is of the file that was there
//! before. The file now at the path has none yet: its first range was under way
//! or had failed when the engine was killed, and the range above it is VERIFIED.
//! What is committed of the old file says nothing about the first range of the
//! new one, which is read again.
//!
//! Kafka has no such start: a partition's rows carry the id of their topic, and
//! those of a topic that was made again do not position it.

use super::*;
use std::collections::{BTreeMap, BTreeSet};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Source {
    File,
    WholeFile,
    SyslogSpool,
}

/// What was at the path before the file whose ranges are open.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Before {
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

/// An engine on one file, and every line that was written to it.
struct Rig {
    dir: tempfile::TempDir,
    cfg: VtopConfig,
    of: SourceType,
    store: Arc<GatedObjects>,
    engine: Option<Box<Engine>>,
    written: Vec<String>,
}

impl Rig {
    fn new(source: Source, delete: bool) -> Self {
        telemetry::init().unwrap();
        let dir = tempfile::tempdir().unwrap();
        let paths = vec![dir.path().join("in.log").to_string_lossy().into_owned()];
        let mut cfg = file_config(
            dir.path().join("work").to_str().unwrap(),
            &format!("sqlite://{}", dir.path().join("state.db").display()),
            paths.clone(),
            "mock",
        );
        // The counters are of the process.
        cfg.engine.tenant = format!("old-seed-{}", uuid::Uuid::new_v4());
        // The objects are read back as text.
        cfg.compression.kind = vtop_core::types::CompressionType::None;
        cfg.batching.max_records = 2;
        cfg.batching.max_batch_age_seconds = 3_600;
        let file = cfg.sources.file.as_mut().unwrap();
        file.whole_file = source == Source::WholeFile;
        if delete {
            file.delete_after_commit = true;
            file.delete_quiet_seconds = 0;
            file.delete_without_open_check = true;
        }
        let mut of = SourceType::File;
        if source == Source::SyslogSpool {
            of = SourceType::SyslogSpool;
            cfg.sources.file = None;
            cfg.sources.syslog_spool = Some(vtop_core::config::SyslogSpoolConfig {
                enabled: true,
                paths,
            });
        }
        Self {
            dir,
            cfg,
            of,
            store: GatedObjects::new(),
            engine: None,
            written: Vec::new(),
        }
    }

    fn path(&self) -> std::path::PathBuf {
        self.dir.path().join("in.log")
    }

    async fn start(&mut self) {
        self.start_with(&[]).await;
    }

    /// Start with a ledger that refuses `refused`, each once.
    async fn start_with(&mut self, refused: &[LedgerWrite]) {
        self.start_and(refused, || ()).await;
    }

    /// The same, and run `and` when it refuses one.
    async fn start_and(&mut self, refused: &[LedgerWrite], and: impl Fn() + Send + Sync + 'static) {
        let streams = StreamsConfig { streams: vec![] };
        let mut engine = Box::pin(Engine::new(self.cfg.clone(), streams))
            .await
            .unwrap();
        engine.backend = self.store.clone();
        FaultyLedger::install_and(&mut engine, refused, and).await;
        Box::pin(engine.recover()).await.unwrap();
        self.engine = Some(Box::new(engine));
    }

    /// Append `lines` new lines of 20 bytes each.
    fn write(&mut self, group: &str, lines: usize) {
        let mut file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(self.path())
            .unwrap();
        for _ in 0..lines {
            let line = format!("{group} {:02} ", self.written.len());
            let line = format!("{line:x<19}");
            writeln!(file, "{line}").unwrap();
            self.written.push(line);
        }
    }

    async fn pass(&mut self, force: bool) {
        let engine = self.engine.as_mut().unwrap();
        let _ = Box::pin(engine.run_source(self.of.clone(), force)).await;
    }

    async fn settle(&mut self) {
        for _ in 0..8 {
            self.pass(true).await;
        }
    }

    async fn rows(&self) -> Vec<BatchRecord> {
        let engine = self.engine.as_ref().unwrap();
        engine.store.list_batches().await.unwrap()
    }

    /// Passes until a range that begins at `start` is in one of `states`.
    async fn until(&mut self, start: i128, states: &[BatchState]) {
        for _ in 0..500 {
            if self.has(start, states).await {
                return;
            }
            self.pass(false).await;
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        panic!("no range at {start} in {states:?}: {:?}", self.rows().await);
    }

    async fn has(&self, start: i128, states: &[BatchState]) -> bool {
        let is = |row: &BatchRecord| {
            start_position(&row.progress_start) == start && states.contains(&row.state)
        };
        self.rows().await.iter().any(is)
    }

    /// The lines that are in no object of a committed row, and those that are in
    /// more than one.
    async fn missing_and_twice(&self) -> [Vec<String>; 2] {
        let rows = self.rows().await.into_iter();
        let objects: BTreeSet<String> = rows
            .filter(|row| row.state == BatchState::SourceCommitted)
            .map(|row| row.object_uri.expect("a committed row names its object"))
            .collect();
        let mut copies: BTreeMap<String, usize> = BTreeMap::new();
        for uri in objects {
            let body = self.store.get_object(&uri).await.unwrap();
            for line in String::from_utf8(body).unwrap().lines() {
                *copies.entry(line.to_owned()).or_default() += 1;
            }
        }
        let of = |line: &String| copies.get(line).copied().unwrap_or(0);
        let lines = |is: &dyn Fn(usize) -> bool| {
            let lines = self.written.iter().filter(|line| is(of(line)));
            lines.cloned().collect::<Vec<_>>()
        };
        [lines(&|copies| copies == 0), lines(&|copies| copies > 1)]
    }
}

/// The stretches that `vtopctl audit-coverage` reports for these rows.
fn holes(rows: &[BatchRecord]) -> Vec<(u64, u64)> {
    let units = crate::coverage::audit(rows.iter().cloned()).into_iter();
    let holes = units.flat_map(|unit| [unit.failed_holes, unit.unexplained_holes]);
    holes.flatten().map(|hole| (hole.start, hole.end)).collect()
}

/// The lower range of the file at the path is under way, or failed, and the
/// upper one is VERIFIED. The engine is killed, and started twice.
async fn is_archived_once(source: Source, before: Before, failed: bool, delete: bool) {
    let case = format!("{source:?}, before it {before:?}, failed {failed}, delete {delete}");
    let none = [Vec::<String>::new(), Vec::new()];
    let mut rig = Rig::new(source, delete);
    rig.start().await;
    rig.write("archived", 5);
    rig.settle().await;
    assert_eq!(rig.missing_and_twice().await, none, "{case}: the control");
    match before {
        Before::ItsFirstLines => {}
        Before::Renamed if delete => assert!(!rig.path().exists(), "{case}: it is archived"),
        Before::Renamed | Before::RenamedAndShorter => {
            std::fs::rename(rig.path(), rig.dir.path().join("in.log.1")).unwrap();
        }
        Before::Longer | Before::Shorter => std::fs::write(rig.path(), "").unwrap(),
    }
    let start = match before {
        Before::ItsFirstLines => 100,
        _ => 0,
    };
    let lower = format!("-b{start}-");
    let gate = rig.store.gate(&lower);
    for group in ["lower", "upper"] {
        for _ in 0..2 {
            rig.write(group, 1);
            rig.pass(false).await;
        }
    }
    rig.until(start + 40, &[BatchState::Verified]).await;
    if failed {
        for _ in 0..200 {
            rig.store.refuse_once(&lower);
        }
        gate.add_permits(1_000_000);
        let failed = [BatchState::Failed, BatchState::ReplayRequired];
        rig.until(start, &failed).await;
    }
    let is_verified = rig.has(start + 40, &[BatchState::Verified]).await;
    assert!(is_verified, "{case}: {:?}", rig.rows().await);
    // The kill: dropping the engine aborts its batch tasks.
    rig.engine = None;
    rig.store.gates.lock().unwrap().clear();
    rig.store.refused.lock().unwrap().clear();
    if matches!(before, Before::Shorter | Before::RenamedAndShorter) {
        rig.write("later", 2);
    }

    for start in 1..=2 {
        rig.start().await;
        rig.settle().await;
        let rows = rig.rows().await;
        let holes = holes(&rows);
        let rows: Vec<_> = rows
            .iter()
            .map(|row| {
                let start = start_position(&row.progress_start);
                (start, end_position(&row.progress_end), row.state)
            })
            .collect();
        let at_path = rig.path().exists();
        let [missing, mut twice] = rig.missing_and_twice().await;
        // A whole file is read again in one piece, with what the upper range has.
        // So it is without a file before it.
        twice.retain(|line| source != Source::WholeFile || !line.starts_with("upper"));
        let of = format!(
            "{case}, start {start}, the file is there: {at_path}, holes: {holes:?}, rows: {rows:?}"
        );
        assert_eq!(missing, none[0], "missing: {of}");
        assert_eq!(twice, none[1], "twice: {of}");
        assert!(holes.is_empty(), "{of}");
        assert_eq!(at_path, !delete, "{of}");
        let tenant = [("tenant", rig.cfg.engine.tenant.as_str())];
        let refused = counter_value("vtop_source_replay_refused_total", &tenant);
        // Not of a whole file that is gone: it was archived in one piece, and the
        // failed row of its first part is reported all the same.
        assert!(refused == 0 || delete, "refused {refused}: {of}");
        rig.engine = None;
    }
}

macro_rules! starts {
    ($($name:ident: $before:ident,)*) => {
        $(mod $name {
            use super::*;

            #[tokio::test]
            async fn file() {
                is_archived_once(Source::File, Before::$before, false, false).await;
                is_archived_once(Source::File, Before::$before, true, false).await;
            }

            #[tokio::test]
            async fn whole_file() {
                is_archived_once(Source::WholeFile, Before::$before, false, false).await;
                is_archived_once(Source::WholeFile, Before::$before, true, false).await;
            }

            #[tokio::test]
            async fn spool() {
                is_archived_once(Source::SyslogSpool, Before::$before, false, false).await;
                is_archived_once(Source::SyslogSpool, Before::$before, true, false).await;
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
        for failed in [false, true] {
            is_archived_once(source, Before::Renamed, failed, true).await;
        }
    }
}

/// A file was archived, and written over in place with the same first page and
/// less after it. The first batch of that is VERIFIED and not recorded as
/// committed when the engine stops, and the file grows past its old length. The
/// position that the next start takes is of the old content.
///
/// `two`: the last batch of the old content is not recorded either. `silent`: the
/// ledger does not answer when the start asks about the batch.
async fn goes_on_after_its_verified_batch(source: Source, two: bool, silent: bool) {
    let case = format!("{source:?}, two batches wait: {two}, no answer: {silent}");
    let none = Vec::<String>::new();
    let refused = [LedgerWrite::To(BatchState::SourceCommitted); 1_000];
    let mut rig = Rig::new(source, false);
    rig.cfg.batching.max_records = 1_000;
    rig.start().await;
    // 4,200 bytes, over the page a fingerprint covers.
    rig.write("page", 210);
    let page = std::fs::read(rig.path()).unwrap();
    rig.settle().await;
    if two {
        FaultyLedger::install(rig.engine.as_mut().unwrap(), &refused).await;
    }
    rig.write("old", 4);
    rig.settle().await;
    if !two {
        let control = [none.clone(), none.clone()];
        assert_eq!(
            rig.missing_and_twice().await,
            control,
            "{case}: the control"
        );
        FaultyLedger::install(rig.engine.as_mut().unwrap(), &refused).await;
    }

    std::fs::write(rig.path(), page).unwrap();
    rig.write("fresh", 2);
    rig.settle().await;
    let rows = rig.rows().await;
    let mut waiting: Vec<i128> = rows
        .iter()
        .filter(|row| row.state == BatchState::Verified)
        .map(|row| end_position(&row.progress_end))
        .collect();
    waiting.sort_unstable();
    let want: &[i128] = if two { &[4_240, 4_280] } else { &[4_240] };
    assert_eq!(waiting, want, "{case}: {rows:?}");
    rig.engine = None;

    // From 4,240 to 4,440, over the 4,280 that were archived before.
    rig.write("later", 10);
    let refused: &[LedgerWrite] = if silent { &[LedgerWrite::Copies] } else { &[] };
    for refused in [refused, &[]] {
        rig.start_with(refused).await;
        if two && !refused.is_empty() {
            // The old batch is settled while the next one of the new content fails.
            for _ in 0..1_000 {
                rig.store.refuse_once("-b4240-");
            }
            rig.settle().await;
            rig.store.refused.lock().unwrap().clear();
        }
        rig.settle().await;
        let [missing, twice] = rig.missing_and_twice().await;
        let rows = rig.rows().await;
        assert_eq!(missing, none, "missing: {case}: {rows:?}");
        // The page is in both contents.
        let twice: Vec<_> = twice.iter().filter(|l| !l.starts_with("page")).collect();
        assert!(twice.is_empty(), "twice: {case}: {twice:?}: {rows:?}");
        rig.engine = None;
    }
}

/// The spool first: it is the one that can lose lines here.
const SOURCES: [Source; 3] = [Source::SyslogSpool, Source::File, Source::WholeFile];

#[tokio::test]
async fn a_rewritten_file_goes_on_after_its_verified_batch() {
    for source in SOURCES {
        goes_on_after_its_verified_batch(source, false, false).await;
    }
}

#[tokio::test]
async fn a_rewritten_file_goes_on_there_when_the_ledger_does_not_answer() {
    for source in SOURCES {
        goes_on_after_its_verified_batch(source, false, true).await;
    }
}

#[tokio::test]
async fn a_rewritten_file_goes_on_there_when_a_batch_of_the_old_content_waits_too() {
    for source in SOURCES {
        goes_on_after_its_verified_batch(source, true, false).await;
    }
}

/// The ledger does not answer for the batch of the old content, so a pass settles it
/// after the start. It moves the position no more than the start does.
#[tokio::test]
async fn a_rewritten_file_goes_on_there_when_the_ledger_does_not_answer_for_the_old_batch() {
    for source in SOURCES {
        goes_on_after_its_verified_batch(source, true, true).await;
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
    /// The same, and a start that finds no spool at the path. It is back at the next.
    ABatchAboveAndNoSpool,
    /// The last batch of the old content, VERIFIED and not recorded as committed.
    /// What is committed of that content is shorter than the new one.
    ABatchOfTheOldContent,
    /// A start that closed the row, as the releases before v0.12.17 do.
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
    /// The rows of the new content are older than the last commit by their time. The
    /// clock was set back, under a release before v0.12.7.
    AClockSetBack,
}

/// The same as [`goes_on_after_its_verified_batch`], but the first batch of the new
/// content is not archived when the engine stops. All of it is read again.
async fn reads_a_batch_that_is_not_archived_again(source: Source, got: Got, beside: Beside) {
    let case = format!("{source:?}, the first batch of the new content: {got:?}, {beside:?}");
    let none = Vec::<String>::new();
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
        Beside::ABatchBelowAndOneAbove => (4_220, 4_220 + 20 * 212),
        Beside::ACopyOfAnOldBatch => (4_200, 4_240),
        Beside::ABatchInBetween | Beside::ABatchInBetweenAndItIsClosed => (0, 4_120),
        _ => (0, 4_240),
    };
    let batch = format!("-b{from}-{end}");
    let batch = batch.as_str();
    let mut rig = Rig::new(source, false);
    // The page and two lines. A whole file is one record.
    rig.cfg.batching.max_records = if source == Source::WholeFile { 1 } else { 212 };
    rig.start().await;
    // 4,200 bytes, over the page a fingerprint covers.
    rig.write("page", 210);
    let mut page = std::fs::read(rig.path()).unwrap();
    rig.settle().await;
    let refused = [LedgerWrite::To(BatchState::SourceCommitted); 1_000];
    if waits {
        FaultyLedger::install(rig.engine.as_mut().unwrap(), &refused).await;
    }
    rig.write("old", 4);
    rig.settle().await;
    let [missing, _] = rig.missing_and_twice().await;
    assert_eq!(
        missing.len(),
        if waits { 4 } else { 0 },
        "{case}: {missing:?}"
    );

    if beside == Beside::AnEmptySpool {
        std::fs::write(rig.path(), "").unwrap();
        rig.pass(false).await;
    }
    if between || is_copy {
        // Its commit is not recorded either.
        FaultyLedger::install(rig.engine.as_mut().unwrap(), &refused).await;
        std::fs::write(rig.path(), &page).unwrap();
        if is_copy {
            // One read of the first object fails, so the same bytes get another.
            rig.store.fail_reads("-b0-4200", 1);
        }
        if between {
            rig.write("between", 2);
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
        std::fs::write(rig.path(), page).unwrap();
    }
    if waits {
        rig.write("fresh", 5);
    }
    if below {
        FaultyLedger::install(rig.engine.as_mut().unwrap(), &refused).await;
        rig.write("fresh", 1);
        rig.settle().await;
        rig.write("fresh", if middle { 212 } else { 1 });
    } else {
        rig.write("fresh", if between { 1 } else { 2 });
    }
    if beside == Beside::AnEmptySpool {
        rig.write("more", 10);
    }
    let above = [
        Beside::ABatchAbove,
        Beside::ABatchBelowAndOneAbove,
        Beside::ABatchAboveAndItIsClosed,
        Beside::ABatchAboveAndNoSpool,
    ]
    .contains(&beside);
    let gate = above.then(|| rig.store.gate(batch));
    if above {
        // Read while the first batch is under way. It fills a batch.
        rig.pass(false).await;
        rig.write("above", 212);
        rig.until(end, &[BatchState::Verified]).await;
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
            FaultyLedger::install(rig.engine.as_mut().unwrap(), &refused).await;
            &[BatchState::Verified]
        }
    };
    if (below && !middle) || between || is_copy {
        // Its lines do not fill a batch.
        rig.settle().await;
    }
    rig.until(from, states).await;
    let rows = rig.rows().await;
    // The kill: dropping the engine aborts its batch tasks.
    rig.engine = None;
    if beside == Beside::AStartThatFailed {
        rig.start().await;
        rig.settle().await;
        rig.engine = None;
    }
    rig.store.gates.lock().unwrap().clear();
    rig.store.manifest_gates.lock().unwrap().clear();
    rig.store.refused.lock().unwrap().clear();
    match got {
        Got::VerifiedAndBad => rig.store.fail_reads(batch, 1),
        Got::VerifiedAndGone => {
            let row = rows.iter().find(|row| row.state == BatchState::Verified);
            let uri = row.and_then(|row| row.object_uri.as_deref()).unwrap();
            rig.store.inner.delete_object(uri).await.unwrap();
        }
        _ => {}
    }
    let is_closed = [
        Beside::AStartThatClosedIt,
        Beside::ABatchAboveAndItIsClosed,
        Beside::ABatchAboveAndNoSpool,
        Beside::ABatchInBetweenAndItIsClosed,
    ];
    if is_closed.contains(&beside) {
        let streams = StreamsConfig { streams: vec![] };
        let engine = Box::pin(Engine::new(rig.cfg.clone(), streams)).await;
        close_open_rows(&engine.unwrap()).await;
    }
    if beside == Beside::AClockSetBack {
        let ledger = format!("sqlite://{}", rig.dir.path().join("state.db").display());
        let ledger = vtop_state::SqliteStateStore::connect(&ledger);
        let set_back = "UPDATE batches SET created_at = '2020-01-01T00:00:00.000000000+00:00' \
                        WHERE state <> 'source_committed'";
        ledger.await.unwrap().execute_raw(set_back).await.unwrap();
    }

    // Past the 4,280 that were archived before.
    rig.write("later", 10);
    if beside == Beside::AStartThatCannotOpenIt {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(rig.path(), std::fs::Permissions::from_mode(0o000)).unwrap();
        let error = std::fs::File::open(rig.path()).expect_err("it is closed to this user");
        assert_eq!(error.kind(), std::io::ErrorKind::PermissionDenied);
        rig.start().await;
        std::fs::set_permissions(rig.path(), std::fs::Permissions::from_mode(0o644)).unwrap();
        rig.settle().await;
        rig.engine = None;
    }
    if beside == Beside::ABatchAboveAndNoSpool {
        // As if its disk were not mounted.
        let away = rig.dir.path().join("away");
        std::fs::rename(rig.path(), &away).unwrap();
        rig.start().await;
        let waits = rig.has(end, &[BatchState::Verified]).await;
        assert!(waits, "{case}: {:?}", rig.rows().await);
        rig.engine = None;
        std::fs::rename(&away, rig.path()).unwrap();
    }
    for start in 1..=2 {
        rig.start().await;
        rig.settle().await;
        let [missing, twice] = rig.missing_and_twice().await;
        let rows = rig.rows().await;
        let rows: Vec<_> = rows
            .iter()
            .map(|row| {
                let start = start_position(&row.progress_start);
                (start, end_position(&row.progress_end), row.state)
            })
            .collect();
        let of = format!("{case}, start {start}: {rows:?}");
        assert_eq!(missing, none, "missing: {of}");
        // The page is in both contents.
        let twice: Vec<_> = twice.iter().filter(|l| !l.starts_with("page")).collect();
        assert!(twice.is_empty(), "twice: {twice:?}: {of}");
        rig.engine = None;
    }
}

/// Close every failed row of a ledger, as a start of an earlier release does with
/// one that ends below what is committed.
async fn close_open_rows(engine: &Engine) {
    let (now, lease) = (Utc::now(), chrono::Duration::seconds(60));
    let (from, to) = (now.to_rfc3339(), (now + lease).to_rfc3339());
    let name = &engine.config.engine.name;
    let rows = engine.store.claim_incomplete_batches(name, &from, &to);
    let mut rows = rows.await.unwrap();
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
    rewritten_spool_closed_below_a_verified_batch_and_not_there: Failed, ABatchAboveAndNoSpool,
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
    rewritten_spool_failed_and_the_clock_was_set_back: Failed, AClockSetBack,
    rewritten_spool_verified_and_the_clock_was_set_back: Verified, AClockSetBack,
}

#[tokio::test]
async fn a_rewritten_file_reads_its_first_batch_again() {
    for source in [Source::File, Source::WholeFile] {
        for got in GOT {
            reads_a_batch_that_is_not_archived_again(source, got, Beside::Nothing).await;
        }
    }
}

/// A spool is written over and is shorter. Of the old content one batch had failed once,
/// and all are archived and none is recorded as committed. The new content ends within
/// the range of that batch, and grows no more: its last line does not wait for the end of
/// that range.
#[tokio::test]
async fn the_last_line_does_not_wait_for_a_range_that_the_spool_does_not_hold() {
    let mut rig = Rig::new(Source::SyslogSpool, false);
    let refused = [LedgerWrite::To(BatchState::SourceCommitted); 1_000];
    rig.start_with(&refused).await;
    let page = format!("{:x<4099}\n", "page ");
    std::fs::write(rig.path(), &page).unwrap();
    rig.write("old", 11);
    rig.store.refuse_once("-b4160-");
    let failed = [BatchState::Failed, BatchState::ReplayRequired];
    rig.until(4_160, &failed).await;
    for start in [0, 4_120, 4_160, 4_200] {
        rig.until(start, &[BatchState::Verified]).await;
    }
    rig.engine = None;

    std::fs::write(rig.path(), &page).unwrap();
    rig.write("new", 4);
    for start in 1..=2 {
        rig.start().await;
        rig.settle().await;
        let [missing, _] = rig.missing_and_twice().await;
        let missing: Vec<_> = missing.iter().filter(|l| l.starts_with("new")).collect();
        assert!(
            missing.is_empty(),
            "start {start}: {missing:?}: {:?}",
            rig.rows().await
        );
        rig.engine = None;
    }
}

/// When the engine finds that the spool was written over.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Seen {
    /// It cannot be opened at the start, and can be opened after it.
    OnceItCanBeOpened,
    /// It was moved away before the start, and is moved back after it.
    OnceItIsThere,
    /// The engine runs.
    WhileItRuns,
}

/// The same, but no start can tell that the spool does not hold the range: only the first
/// read of the new content can. Two batches of the old content failed, and one before
/// them is committed. The new content ends within the range of the first, or within that
/// of the second. No line of it is skipped, and none waits.
async fn the_new_lines_are_archived_when(source: Source, seen: Seen) {
    use std::os::unix::fs::PermissionsExt;
    for lines in [2, 4] {
        let mut rig = Rig::new(source, false);
        rig.start().await;
        let page = format!("{:x<4099}\n", "page ");
        std::fs::write(rig.path(), &page).unwrap();
        rig.write("first", 1);
        rig.settle().await;
        assert!(rig.has(0, &[BatchState::SourceCommitted]).await);
        for _ in 0..1_000 {
            rig.store.refuse_once("-b4120-");
            rig.store.refuse_once("-b4160-");
        }
        rig.write("old", 6);
        for start in [4_120, 4_160] {
            let failed = [BatchState::Failed, BatchState::ReplayRequired];
            rig.until(start, &failed).await;
        }
        let mode = |rig: &Rig, mode| {
            let mode = std::fs::Permissions::from_mode(mode);
            std::fs::set_permissions(rig.path(), mode).unwrap();
        };
        if seen != Seen::WhileItRuns {
            rig.engine = None;
        }
        if seen == Seen::OnceItIsThere {
            let away = tempfile::tempdir().unwrap();
            let aside = away.path().join("aside");
            std::fs::rename(rig.path(), &aside).unwrap();
            rig.start().await;
            rig.settle().await;
            std::fs::rename(&aside, rig.path()).unwrap();
        }
        std::fs::write(rig.path(), &page).unwrap();
        rig.write("new", lines);
        if seen == Seen::OnceItCanBeOpened {
            mode(&rig, 0o000);
            rig.start().await;
            rig.settle().await;
            mode(&rig, 0o644);
        }
        rig.store.refused.lock().unwrap().clear();
        rig.settle().await;
        let [missing, _] = rig.missing_and_twice().await;
        let missing: Vec<_> = missing.iter().filter(|l| l.starts_with("new")).collect();
        assert!(
            missing.is_empty(),
            "{source:?}, {seen:?}, {lines} lines: {missing:?}: {:?}",
            rig.rows().await
        );
    }
}

#[tokio::test]
async fn the_new_lines_are_archived_when_the_spool_cannot_be_opened_at_the_start() {
    the_new_lines_are_archived_when(Source::SyslogSpool, Seen::OnceItCanBeOpened).await;
}

#[tokio::test]
async fn the_new_lines_are_archived_when_there_is_no_spool_at_the_start() {
    the_new_lines_are_archived_when(Source::SyslogSpool, Seen::OnceItIsThere).await;
}

#[tokio::test]
async fn the_new_lines_are_archived_when_a_spool_is_written_over_while_the_engine_runs() {
    the_new_lines_are_archived_when(Source::SyslogSpool, Seen::WhileItRuns).await;
}

/// A file goes on from its last lines, which tell it apart at a start.
#[tokio::test]
async fn the_new_lines_are_archived_when_a_file_is_written_over() {
    for seen in [
        Seen::OnceItCanBeOpened,
        Seen::OnceItIsThere,
        Seen::WhileItRuns,
    ] {
        the_new_lines_are_archived_when(Source::File, seen).await;
    }
}

/// A batch of the old content is on its way to the store when the file is written over, and
/// one of the new content follows it, which begins at the same byte or below. Both fail.
/// The new one is not read again with the old one, so it is handed back by itself. The range
/// of the old one is named.
///
/// `paged`: both contents begin with the same first page. Otherwise both are shorter than
/// that, and what a marker says of the first bytes cannot be compared. `committed`: the
/// batch of the old content has a commit below it, or is the first of the file.
/// `together`: the engine hears of both in one pass, or of the old one first.
#[tokio::test]
async fn the_first_batch_of_the_new_content_is_read_again_beside_a_failed_old_one() {
    for source in [Source::SyslogSpool, Source::File, Source::WholeFile] {
        for (paged, committed, together) in cases_of_eight() {
            // Each read of a whole file is one record. The first is from its first byte.
            let is_whole = source == Source::WholeFile;
            if is_whole && committed {
                continue;
            }
            let case = format!(
                "{source:?}, the same page: {paged}, a commit below: {committed}, \
                 together: {together}"
            );
            let mut rig = Rig::new(source, false);
            rig.cfg.batching.max_records = if is_whole { 1 } else { 2 };
            rig.start().await;
            let page = if paged {
                format!("{:x<4099}\n", "page ")
            } else {
                String::new()
            };
            // The page is a record too.
            let two = 2 - usize::from(paged);
            std::fs::write(rig.path(), &page).unwrap();
            if committed {
                rig.write("first", two);
                rig.settle().await;
                assert!(rig.has(0, &[BatchState::SourceCommitted]).await, "{case}");
            }
            let from = if committed {
                std::fs::metadata(rig.path()).unwrap().len()
            } else {
                0
            };
            let part = format!("-b{from}-");
            let old = rig.store.gate(&part);
            // One line more than a batch if it is the first: the new content is shorter.
            rig.write("old", if committed { 2 } else { two + 1 });
            rig.until(i128::from(from), &[BatchState::Checksummed])
                .await;
            until_held(&old).await;
            rig.store.gates.lock().unwrap().clear();
            let new = rig.store.gate("-b0-");

            std::fs::write(rig.path(), &page).unwrap();
            rig.write("new", two);
            // Not all rows: the last line of the old content can get one now.
            let known = begin_at_zero(&rig.rows().await);
            for _ in 0..500 {
                if begin_at_zero(&rig.rows().await) > known {
                    break;
                }
                rig.pass(false).await;
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
            let rows = rig.rows().await;
            assert_eq!(begin_at_zero(&rows), known + 1, "{case}: {rows:?}");
            until_held(&new).await;

            let failed = |rows: &[BatchRecord]| {
                let is = [BatchState::Failed, BatchState::ReplayRequired];
                rows.iter().filter(|row| is.contains(&row.state)).count()
            };
            rig.store.refuse_once(&part);
            old.add_permits(1_000);
            for _ in 0..500 {
                if failed(&rig.rows().await) == 1 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
            assert_eq!(failed(&rig.rows().await), 1, "{case}");
            if !together {
                for _ in 0..3 {
                    rig.pass(false).await;
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            }
            rig.store.refuse_once("-b0-");
            new.add_permits(1_000);
            for _ in 0..500 {
                if failed(&rig.rows().await) >= 2 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
            assert!(failed(&rig.rows().await) >= 2, "{case}");
            until_all_ended(rig.engine.as_ref().unwrap()).await;
            rig.settle().await;
            let [missing, twice] = rig.missing_and_twice().await;
            let of_new = |lines: Vec<String>| {
                let new = lines.into_iter().filter(|line| line.starts_with("new"));
                new.collect::<Vec<_>>()
            };
            let rows = rig.rows().await;
            assert_eq!(of_new(missing), Vec::<String>::new(), "{case}: {rows:?}");
            assert_eq!(
                of_new(twice),
                Vec::<String>::new(),
                "{case}, twice: {rows:?}"
            );
            // A spool with the same first page takes the position: it cannot tell.
            if source != Source::SyslogSpool || !paged {
                let tenant = [("tenant", rig.cfg.engine.tenant.as_str())];
                let refused = counter_value("vtop_source_replay_refused_total", &tenant);
                assert_eq!(refused, 1, "{case}: the old range is named: {rows:?}");
            }
        }
    }
}

/// Both contents begin with the same lines, and the source reads the range of the failed old
/// batch again. The batch of the new content that begins at the same byte is read again
/// with it then. If it fails as well, the source must not go back a second time: while the
/// store refuses each upload, nothing above that range would be read.
#[tokio::test]
async fn a_second_batch_from_the_same_byte_does_not_send_the_source_back_again() {
    let none = Vec::<String>::new();
    for source in [Source::File, Source::SyslogSpool] {
        let at = format!("{source:?}");
        let mut rig = Rig::new(source, false);
        rig.cfg.batching.max_records = 2;
        rig.start().await;
        // The page is a record too.
        std::fs::write(rig.path(), format!("{:x<4099}\n", "page ")).unwrap();
        rig.write("both", 1);
        let both = std::fs::read(rig.path()).unwrap();
        let old = rig.store.gate("-b0-");
        rig.write("old", 1);
        passes_until(&mut rig, "the old batch", |rows| begin_at_zero(rows) == 1).await;
        until_held(&old).await;

        rig.store.gates.lock().unwrap().clear();
        let new = rig.store.gate("-b0-");
        std::fs::write(rig.path(), &both).unwrap();
        passes_until(&mut rig, "the new batch", |rows| begin_at_zero(rows) == 2).await;
        until_held(&new).await;
        // As long as the old content was: a file refuses the old range before that.
        rig.write("new", 1);

        rig.store.gates.lock().unwrap().clear();
        let again = rig.store.gate("-b0-");
        fail_and_pass(&mut rig, "-b0-", &old, 1).await;
        passes_until(&mut rig, "it is read again", |rows| {
            begin_at_zero(rows) == 3
        })
        .await;
        until_held(&again).await;
        let queue = rig.engine.as_ref().unwrap().inflight.values().flatten();
        let from_zero = queue.filter(|batch| start_position(&batch.window.start) == 0);
        let marks: Vec<_> = from_zero.map(|batch| batch.superseded).collect();
        assert_eq!(marks, [true, false], "{at}: {:?}", rig.rows().await);

        let read = begin_at_zero(&rig.rows().await);
        fail_and_pass(&mut rig, "-b0-", &new, 2).await;
        // What is above is read while that range is still on its way.
        let rows = rig.rows().await.len();
        rig.write("new", 2);
        passes_until(&mut rig, "the next batch", |now| now.len() > rows).await;
        let rows = rig.rows().await;
        assert_eq!(begin_at_zero(&rows), read, "{at}: {rows:?}");

        again.add_permits(1_000);
        rig.settle().await;
        let rows = rig.rows().await;
        let [missing, twice] = rig.missing_and_twice().await;
        let is_old = |line: &String| line.starts_with("old");
        assert!(missing.iter().all(is_old), "{at}: {missing:?}: {rows:?}");
        assert_eq!(twice, none, "{at}, twice: {rows:?}");
    }
}

/// The failed old batch and those of the new content have the same range, and nothing follows
/// them. The source must take the one that is read again for what the file holds now: else
/// its position stays below that range, and the batch above the rewind is held for ever.
#[tokio::test]
async fn a_batch_with_the_range_of_a_failed_one_moves_the_position() {
    for (source, delete) in [
        (Source::File, false),
        (Source::File, true),
        (Source::WholeFile, false),
        (Source::WholeFile, true),
    ] {
        let at = format!("{source:?}, delete_after_commit: {delete}");
        let mut rig = Rig::new(source, delete);
        rig.cfg.batching.max_records = if source == Source::WholeFile { 1 } else { 2 };
        rig.start().await;
        std::fs::write(rig.path(), format!("{:x<4099}\n", "page ")).unwrap();
        rig.write("both", 1);
        let both = std::fs::read(rig.path()).unwrap();
        let old = rig.store.gate("-b0-");
        passes_until(&mut rig, "the old batch", |rows| begin_at_zero(rows) == 1).await;
        until_held(&old).await;
        // Read too, so that the file is seen to be shorter after it.
        rig.write("old", 1);
        for _ in 0..5 {
            rig.pass(false).await;
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        rig.store.gates.lock().unwrap().clear();
        let new = rig.store.gate("-b0-");
        std::fs::write(rig.path(), &both).unwrap();
        passes_until(&mut rig, "the new batch", |rows| begin_at_zero(rows) == 2).await;
        until_held(&new).await;

        rig.store.gates.lock().unwrap().clear();
        let again = rig.store.gate("-b0-");
        fail_and_pass(&mut rig, "-b0-", &old, 1).await;
        passes_until(&mut rig, "it is read again", |rows| {
            begin_at_zero(rows) == 3
        })
        .await;
        new.add_permits(1_000);
        again.add_permits(1_000);
        rig.settle().await;
        let [missing, _] = rig.missing_and_twice().await;
        let is_old = |line: &String| line.starts_with("old");
        assert!(missing.iter().all(is_old), "{at}: {missing:?}");
        let rows = rig.rows().await;
        let from_zero = rows
            .iter()
            .filter(|r| start_position(&r.progress_start) == 0);
        let states: Vec<_> = from_zero.map(|row| row.state).collect();
        assert!(
            states.contains(&BatchState::SourceCommitted),
            "{at}: {rows:?}"
        );
        assert_eq!(rig.path().exists(), !delete, "{at}: {rows:?}");
        // With the file gone nothing shows that the held one is of it, until a start.
        let is_held = states.contains(&BatchState::Verified);
        assert!(delete || !is_held, "{at}: {rows:?}");
    }
}

/// Passes until the rows are as `done` wants them.
async fn passes_until(rig: &mut Rig, what: &str, done: impl Fn(&[BatchRecord]) -> bool) {
    for _ in 0..500 {
        if done(&rig.rows().await) {
            return;
        }
        rig.pass(false).await;
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    panic!("{what}: not after 500 passes: {:?}", rig.rows().await);
}

fn begin_at_zero(rows: &[BatchRecord]) -> usize {
    let starts = rows.iter().map(|row| start_position(&row.progress_start));
    starts.filter(|start| *start == 0).count()
}

/// All answers to three questions.
fn cases_of_eight() -> impl Iterator<Item = (bool, bool, bool)> {
    (0..8).map(|n| (n & 1 == 1, n & 2 == 2, n & 4 == 4))
}

/// The source refuses to read the old batch again. A batch of the new content begins above
/// it, and was taken for one that is not read again either. It is, if it fails: by itself,
/// or with the one below it if that fails first (`both`).
#[tokio::test]
async fn a_batch_above_a_refused_range_is_read_again_when_it_fails() {
    for both in [true, false] {
        let mut rig = Rig::new(Source::File, false);
        rig.start().await;
        rig.write("first", 2);
        rig.settle().await;
        assert!(rig.has(0, &[BatchState::SourceCommitted]).await);
        let hold = |rig: &Rig, part| {
            rig.store.gates.lock().unwrap().clear();
            rig.store.gate(part)
        };
        let old = hold(&rig, "-b40-");
        rig.write("old", 2);
        rig.until(40, &[BatchState::Checksummed]).await;
        until_held(&old).await;

        let new = hold(&rig, "-b40-");
        let last = rig.store.gate("-b80-");
        std::fs::write(rig.path(), "").unwrap();
        rig.write("new", 2);
        let rows = rig.rows().await.len();
        passes_until_rows(&mut rig, rows + 1).await;
        // Only now is the file as long as the old batch says.
        rig.write("new", 4);
        passes_until_rows(&mut rig, rows + 3).await;
        until_held(&new).await;
        until_held(&last).await;

        let marks = |rig: &Rig| {
            let queue = rig.engine.as_ref().unwrap().inflight.values().flatten();
            let mut marks: Vec<_> = queue
                .map(|e| {
                    (
                        start_position(&e.window.start),
                        e.superseded,
                        e.not_read_again,
                    )
                })
                .collect();
            marks.dedup();
            marks
        };
        fail_and_pass(&mut rig, "-b40-", &old, 1).await;
        assert_eq!(marks(&rig), [(40, false, false), (80, false, false)]);
        if both {
            fail_and_pass(&mut rig, "-b40-", &new, 2).await;
            let left = marks(&rig);
            assert_eq!(left.first(), Some(&(80, true, false)), "{left:?}");
        } else {
            new.add_permits(1_000);
        }
        fail_and_pass(&mut rig, "-b80-", &last, 2 + usize::from(both)).await;
        rig.settle().await;
        let [missing, twice] = rig.missing_and_twice().await;
        let of_new = |lines: Vec<String>| {
            let new = lines.into_iter().filter(|line| line.starts_with("new"));
            new.collect::<Vec<_>>()
        };
        let rows = rig.rows().await;
        assert_eq!(
            of_new(missing),
            Vec::<String>::new(),
            "both: {both}: {rows:?}"
        );
        assert_eq!(
            of_new(twice),
            Vec::<String>::new(),
            "both: {both}, twice: {rows:?}"
        );
    }
}

/// Two batches of the old content are on their way when a spool is written over with the
/// same first page. The lower one is archived. Another batch fails, and the position goes
/// back. The archived batch must not count for the new content then: the position would go
/// to its end, past lines that nobody has read.
#[tokio::test]
async fn an_archived_batch_of_the_old_content_does_not_count_after_the_position_went_back() {
    // The one that fails, and whether the engine hears of both in one pass.
    for (part, together) in [("-b4160-", true), ("-b4160-", false), ("-b0-", false)] {
        let case = format!("{part} fails, in one pass: {together}");
        let mut rig = Rig::new(Source::SyslogSpool, false);
        rig.start().await;
        let page = format!("{:x<4099}\n", "page ");
        std::fs::write(rig.path(), &page).unwrap();
        rig.write("first", 1);
        rig.settle().await;
        assert!(rig.has(0, &[BatchState::SourceCommitted]).await, "{case}");
        let lower = rig.store.gate("-b4120-");
        let upper = rig.store.gate("-b4160-");
        rig.write("old", 4);
        rig.until(4_160, &[BatchState::Checksummed]).await;
        until_held(&lower).await;
        until_held(&upper).await;

        let first = rig.store.gate("-b0-");
        std::fs::write(rig.path(), &page).unwrap();
        rig.write("new", 1);
        let rows = rig.rows().await.len();
        passes_until_rows(&mut rig, rows + 1).await;
        until_held(&first).await;

        let fails = if part == "-b0-" { &first } else { &upper };
        if together {
            rig.store.refuse_once(part);
            fails.add_permits(1_000);
        } else {
            fail_and_pass(&mut rig, part, fails, 1).await;
        }
        // Longer than the old content was. No pass reads it before the lower batch ends.
        rig.write("new", 6);
        lower.add_permits(1_000);
        for _ in 0..5_000 {
            if rig.has(4_120, &[BatchState::Verified]).await {
                break;
            }
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        first.add_permits(1_000);
        upper.add_permits(1_000);
        until_all_ended(rig.engine.as_ref().unwrap()).await;
        let rows = rig.rows().await;
        let is = [BatchState::Failed, BatchState::ReplayRequired];
        let failed = rows.iter().any(|row| is.contains(&row.state));
        assert!(failed, "{case}: the control: {rows:?}");
        rig.settle().await;
        let [missing, _] = rig.missing_and_twice().await;
        let missing: Vec<_> = missing.iter().filter(|l| l.starts_with("new")).collect();
        let rows = rig.rows().await;
        assert!(missing.is_empty(), "{case}: {missing:?}: {rows:?}");
    }
}

/// Until an upload waits for `gate`: it holds the gate then, beside the test and the store.
async fn until_held(gate: &Arc<tokio::sync::Semaphore>) {
    for _ in 0..5_000 {
        if Arc::strong_count(gate) > 2 {
            return;
        }
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    panic!("no upload waits for the gate");
}

/// Until all batches under way have ended, before the engine looks at any.
async fn until_all_ended(engine: &Engine) {
    let has_ended = |batch: &InFlight| batch.task.as_ref().is_none_or(|task| task.is_finished());
    for _ in 0..5_000 {
        if engine.inflight.values().flatten().all(has_ended) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    panic!("a batch did not end");
}

/// A batch of the old content is archived after a spool was written over with the same first
/// page, and the ledger does not take it as committed at first. It takes it later, when the
/// spool has grown past the end of that batch. The position stays with the new content.
#[tokio::test]
async fn a_batch_of_the_old_content_that_the_ledger_takes_late_does_not_move_the_position() {
    let mut rig = Rig::new(Source::SyslogSpool, false);
    rig.start().await;
    let page = format!("{:x<4099}\n", "page ");
    std::fs::write(rig.path(), &page).unwrap();
    rig.write("first", 1);
    rig.settle().await;
    assert!(rig.has(0, &[BatchState::SourceCommitted]).await);
    let old = rig.store.gate("-b4120-");
    rig.write("old", 2);
    rig.until(4_120, &[BatchState::Checksummed]).await;
    until_held(&old).await;
    std::fs::write(rig.path(), &page).unwrap();
    rig.write("new", 1);
    let rows = rig.rows().await.len();
    passes_until_rows(&mut rig, rows + 1).await;

    let engine = rig.engine.as_mut().unwrap();
    let refused = [LedgerWrite::To(BatchState::SourceCommitted); 2];
    FaultyLedger::install(engine, &refused).await;
    old.add_permits(1_000);
    until_all_ended(engine).await;
    rig.pass(false).await;
    let engine = rig.engine.as_ref().unwrap();
    let left = engine.unsettled.len();
    assert_eq!(left, 2, "the control: {:?}", rig.rows().await);

    // It grows after the pass has read it, and the pass goes on to what the ledger refused.
    rig.write("new", 4);
    let of = rig.of.clone();
    let engine = rig.engine.as_mut().unwrap();
    let mut adapter = engine.adapters.remove(&of).unwrap();
    Box::pin(engine.settle_verified(adapter.as_mut(), &of, left)).await;
    engine.adapters.insert(of, adapter);
    assert!(engine.unsettled.is_empty(), "{:?}", engine.unsettled);
    rig.settle().await;
    let [missing, _] = rig.missing_and_twice().await;
    let missing: Vec<_> = missing.iter().filter(|l| l.starts_with("new")).collect();
    assert!(missing.is_empty(), "{missing:?}: {:?}", rig.rows().await);
}

async fn passes_until_rows(rig: &mut Rig, rows: usize) {
    for _ in 0..500 {
        if rig.rows().await.len() >= rows {
            return;
        }
        rig.pass(false).await;
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    panic!("not {rows} rows: {:?}", rig.rows().await);
}

/// Let the batch at `gate` fail, `failed` with it, and give the engine three passes.
async fn fail_and_pass(rig: &mut Rig, part: &str, gate: &tokio::sync::Semaphore, failed: usize) {
    rig.store.refuse_once(part);
    gate.add_permits(1_000);
    let is = [BatchState::Failed, BatchState::ReplayRequired];
    for _ in 0..500 {
        let rows = rig.rows().await;
        if rows.iter().filter(|row| is.contains(&row.state)).count() >= failed {
            for _ in 0..3 {
                rig.pass(false).await;
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            return;
        }
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    panic!("no {failed} failed batches: {:?}", rig.rows().await);
}

/// The first batch of the spool is archived and not recorded as committed, and the one after
/// it failed. The spool is written over and still holds the ranges of both. It is shorter
/// than it was when the second was read, and only that shows it. The start commits the
/// first, and does not go on from its end. With no commit before, or one of what the spool
/// held before both.
#[tokio::test]
async fn a_spool_shorter_than_at_its_last_batch_is_read_from_its_start() {
    for committed in [false, true] {
        let mut rig = Rig::new(Source::SyslogSpool, false);
        let page = format!("{:x<4099}\n", "page ");
        std::fs::write(rig.path(), &page).unwrap();
        if committed {
            rig.start().await;
            rig.write("before", 5);
            rig.settle().await;
            assert!(rig.has(0, &[BatchState::SourceCommitted]).await);
            std::fs::write(rig.path(), &page).unwrap();
        }
        rig.write("first", 1);
        let refused = [LedgerWrite::To(BatchState::SourceCommitted); 1_000];
        rig.start_with(&refused).await;
        for _ in 0..1_000 {
            rig.store.refuse_once("-b4120-");
        }
        rig.until(0, &[BatchState::Verified]).await;
        // The third of them is in no batch.
        rig.write("old", 3);
        let failed = [BatchState::Failed, BatchState::ReplayRequired];
        rig.until(4_120, &failed).await;
        rig.engine = None;
        rig.store.refused.lock().unwrap().clear();

        std::fs::write(rig.path(), &page).unwrap();
        rig.write("new", 3);
        rig.start().await;
        rig.settle().await;
        let [missing, _] = rig.missing_and_twice().await;
        let missing: Vec<_> = missing.iter().filter(|l| l.starts_with("new")).collect();
        assert!(
            missing.is_empty(),
            "a commit before: {committed}: {missing:?}: {:?}",
            rig.rows().await
        );
    }
}

/// What a start finds at the path of a spool whose last batch is VERIFIED.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Finds {
    /// It cannot open the spool.
    Closed,
    /// The same, and the spool is written over and longer than before when it can be
    /// opened.
    ClosedAndRewritten,
    /// The spool was written over and is shorter. It is longer than before when the
    /// engine reads it first.
    Shorter,
    /// The same, but the spool is written over after the start has looked at it, and
    /// before the start commits the batch.
    ShorterAtTheCommit,
    /// The spool was written over and is shorter, and its last batch was not archived.
    /// The one below that was, and is committed or not.
    ShorterAndFailed,
    /// The spool was renamed, and there is none in its place.
    Gone,
}

/// The last batch of a spool is archived and not recorded as committed when the engine
/// is killed. The start after that is killed too, with the next batch under way.
/// `committed`: there is a commit before that batch.
async fn a_start_finds(finds: Finds, committed: bool) {
    use std::os::unix::fs::PermissionsExt;
    let case = format!("{finds:?}, a commit before: {committed}");
    let none = Vec::<String>::new();
    let failed = finds == Finds::ShorterAndFailed;
    let is_shorter = matches!(finds, Finds::Shorter | Finds::ShorterAtTheCommit) || failed;
    let mode = |rig: &Rig, mode| {
        std::fs::set_permissions(rig.path(), std::fs::Permissions::from_mode(mode)).unwrap();
    };
    let refused = [LedgerWrite::To(BatchState::SourceCommitted); 1_000];
    let mut rig = Rig::new(Source::SyslogSpool, false);
    rig.cfg.batching.max_records = 1_000;
    rig.start().await;
    // 4,200 bytes, over the page a fingerprint covers.
    rig.write("page", 210);
    let page = std::fs::read(rig.path()).unwrap();
    // The one that fails has a batch below it, committed or not.
    let is_sent = committed || failed;
    let from = match is_sent {
        // More than what is the same in the new content.
        true if is_shorter => {
            rig.write("before", 4);
            4_280
        }
        true => 4_200,
        false => 0,
    };
    if is_sent && !committed {
        FaultyLedger::install(rig.engine.as_mut().unwrap(), &refused).await;
    }
    if is_sent {
        rig.settle().await;
    }
    FaultyLedger::install(rig.engine.as_mut().unwrap(), &refused).await;
    rig.write("verified", 20);
    if failed {
        for _ in 0..200 {
            rig.store.refuse_once(&format!("-b{from}-"));
        }
    }
    rig.pass(true).await;
    let states: &[BatchState] = match failed {
        true => &[BatchState::Failed, BatchState::ReplayRequired],
        false => &[BatchState::Verified],
    };
    rig.until(from, states).await;
    rig.engine = None;
    rig.store.refused.lock().unwrap().clear();

    let is_closed = matches!(finds, Finds::Closed | Finds::ClosedAndRewritten);
    let is_rewritten = finds == Finds::ClosedAndRewritten || is_shorter;
    if is_closed {
        mode(&rig, 0o000);
        std::fs::File::open(rig.path()).expect_err("it is closed to this user");
    }
    match finds {
        Finds::Shorter => std::fs::write(rig.path(), &page).unwrap(),
        Finds::ShorterAndFailed => {
            std::fs::write(rig.path(), &page).unwrap();
            // Longer than the batch below that one.
            rig.write("fresh", 10);
        }
        Finds::Gone => {
            std::fs::rename(rig.path(), rig.dir.path().join("in.log.1")).unwrap();
        }
        _ => {}
    }
    if finds == Finds::ShorterAtTheCommit {
        // The ledger is asked for copies of the batch between the two.
        let (path, page) = (rig.path(), page.clone());
        let write_over = move || std::fs::write(&path, &page).unwrap();
        rig.start_and(&[LedgerWrite::Copies], write_over).await;
        let len = std::fs::metadata(rig.path()).unwrap().len();
        assert_eq!(len, 4_200, "{case}: it was not written over");
    } else {
        rig.start().await;
    }
    // A spool that cannot be opened can hold the batch. One that is there and does not
    // is not waited for. A batch whose copies are not known is settled later.
    let state = match is_closed || finds == Finds::ShorterAtTheCommit {
        true => BatchState::Verified,
        false => BatchState::SourceCommitted,
    };
    assert!(
        failed || rig.has(from, &[state]).await,
        "{case}: {:?}",
        rig.rows().await
    );
    if is_closed {
        mode(&rig, 0o644);
    }
    if finds == Finds::ClosedAndRewritten {
        std::fs::write(rig.path(), &page).unwrap();
    }
    if is_rewritten {
        // Past the end of the old content.
        rig.write("fresh", 40);
        rig.settle().await;
    } else if finds == Finds::Closed {
        rig.store.gate("-b4600-");
        rig.write("under way", 2);
        for _ in 0..3 {
            let _ = tokio::time::timeout(Duration::from_secs(1), rig.pass(true)).await;
        }
        assert!(rig.has(4_600, &[BatchState::Checksummed]).await, "{case}");
    }
    rig.engine = None;
    rig.store.gates.lock().unwrap().clear();

    // Read again from its start, the spool is cut into other batches than before.
    rig.cfg.batching.max_records = 7;
    rig.write("later", 2);
    for start in 1..=2 {
        rig.start().await;
        for _ in 0..8 {
            rig.settle().await;
        }
        let [missing, twice] = rig.missing_and_twice().await;
        let of = format!("{case}, start {start}: {:?}", rig.rows().await);
        // Nothing has the lines of a batch that was not archived.
        let is_left = |line: &&String| !failed || !line.starts_with("verified");
        let missing: Vec<_> = missing.iter().filter(is_left).cloned().collect();
        assert_eq!(missing, none, "missing: {of}");
        // The page is in both contents.
        let twice: Vec<_> = twice.iter().filter(|l| !l.starts_with("page")).collect();
        assert!(twice.is_empty(), "twice: {twice:?}: {of}");
        rig.engine = None;
    }
}

macro_rules! a_start_finds {
    ($($name:ident: $finds:ident,)*) => {
        $(#[tokio::test]
        async fn $name() {
            for committed in [true, false] {
                a_start_finds(Finds::$finds, committed).await;
            }
        })*
    };
}

a_start_finds! {
    a_spool_that_a_start_cannot_open_is_read_on: Closed,
    a_spool_that_a_start_cannot_open_and_that_was_written_over_loses_no_line: ClosedAndRewritten,
    a_spool_that_a_start_finds_shorter_loses_no_line: Shorter,
    a_spool_that_is_cut_while_a_start_commits_its_batch_loses_no_line: ShorterAtTheCommit,
    a_spool_that_a_start_finds_shorter_after_a_failed_batch_loses_no_line: ShorterAndFailed,
    a_batch_of_a_spool_that_is_gone_does_not_wait: Gone,
}

/// The first batch of a new spool fails, or is under way again when the engine is
/// stopped, and the one above it is archived. The spool was not written over, and
/// no start may take it for that: all above the batch would be archived twice.
///
/// `committed`: the spool cannot be opened when the batch fails, so it is not
/// handed back, and the one above it is committed. This release does not read the
/// batch again then. Without it the one above waits.
async fn the_first_batch_fails_again(committed: bool, under_way: bool) {
    use std::os::unix::fs::PermissionsExt;
    let case = format!("the first batch fails, above committed {committed}, under way {under_way}");
    let mode = |rig: &Rig, mode| {
        std::fs::set_permissions(rig.path(), std::fs::Permissions::from_mode(mode)).unwrap();
    };
    let mut rig = Rig::new(Source::SyslogSpool, false);
    rig.start().await;
    let gate = rig.store.gate("-b0-40");
    rig.write("lower", 2);
    rig.pass(false).await;
    // One line does not fill a batch: it waits until the one below has failed.
    rig.write("upper", if committed { 1 } else { 2 });
    rig.pass(false).await;
    if committed {
        mode(&rig, 0o000);
        std::fs::File::open(rig.path()).expect_err("it is closed to this user");
    } else {
        rig.until(40, &[BatchState::Verified]).await;
    }
    for _ in 0..1_000 {
        rig.store.refuse_once("-b0-40");
    }
    gate.add_permits(1_000_000);
    rig.until(0, &[BatchState::Failed, BatchState::ReplayRequired])
        .await;
    if committed {
        rig.settle().await;
        mode(&rig, 0o644);
    }
    rig.settle().await;
    rig.engine = None;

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
    let engine = rig.engine.as_ref().unwrap();
    let since = engine.store.rows_since_the_last_commit(of).await.unwrap();
    assert!(since.unclear.is_empty(), "{case}: {rows:#?}");
    let mut since = since.newer;
    // With no commit it is every row.
    since.retain(|_| committed);
    assert!(since.is_empty(), "{case}: {rows:#?}");
    let is_first = |row: &&BatchRecord| start_position(&row.progress_start) == 0;
    let tried = rows.iter().filter(is_first).count();
    assert!(committed || tried > 1, "{case}: {rows:#?}");
    let above = rig.has(40, &[BatchState::SourceCommitted]).await;
    assert_eq!(above, committed, "{case}");
    rig.engine = None;
    rig.store.refused.lock().unwrap().clear();
    rig.store.gates.lock().unwrap().clear();
    rig.write("later", 2);
    for start in 1..=2 {
        rig.start().await;
        rig.settle().await;
        let [mut missing, twice] = rig.missing_and_twice().await;
        // A batch that was not handed back is not read again.
        missing.retain(|line| !committed || !line.starts_with("lower"));
        let of = format!("{case}, start {start}: {:?}", rig.rows().await);
        assert_eq!([missing, twice], [Vec::<String>::new(), Vec::new()], "{of}");
        rig.engine = None;
    }
}

#[tokio::test]
async fn a_spool_whose_first_batch_fails_again_was_not_written_over() {
    for committed in [false, true] {
        for under_way in [false, true] {
            the_first_batch_fails_again(committed, under_way).await;
        }
    }
}
