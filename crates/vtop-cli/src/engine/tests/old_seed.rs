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
        let streams = StreamsConfig { streams: vec![] };
        let mut engine = Box::pin(Engine::new(self.cfg.clone(), streams))
            .await
            .unwrap();
        engine.backend = self.store.clone();
        FaultyLedger::install(&mut engine, refused).await;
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
