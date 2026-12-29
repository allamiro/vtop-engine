#![allow(dead_code, unused_imports)]
use super::*;
use std::collections::{BTreeMap, BTreeSet};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Source {
    File,
    WholeFile,
    SyslogSpool,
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

#[tokio::test]
async fn released_upper_in_one_pass() {
    // The one that fails, and whether the engine hears of both in one pass.
    for (part, together) in [("-b4160-", true)] {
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

#[tokio::test]
async fn released_upper_first() {
    // The one that fails, and whether the engine hears of both in one pass.
    for (part, together) in [("-b4160-", false)] {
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

#[tokio::test]
async fn released_first_new_first() {
    // The one that fails, and whether the engine hears of both in one pass.
    for (part, together) in [("-b0-", false)] {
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

#[tokio::test]
async fn released_a_batch_of_the_old_content_that_the_ledger_takes_late_does_not_move_the_position() {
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

async fn until_held(gate: &Arc<tokio::sync::Semaphore>) {
    for _ in 0..5_000 {
        if Arc::strong_count(gate) > 2 {
            return;
        }
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    panic!("no upload waits for the gate");
}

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

