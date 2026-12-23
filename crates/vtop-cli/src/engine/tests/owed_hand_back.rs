//! A failed range whose hand-back could not be decided.
//!
//! A batch fails, and at the moment its range is handed back to the source
//! the file cannot be opened: its mode, too many open files, a network mount
//! that is away. That says nothing about whether the bytes are still there,
//! so the range must still be archived once the file can be read again, and
//! until then no row may say that it is covered.
//!
//! Safety, read back from the objects that COMMITTED rows name: no line of
//! the source is missing from the archive once the source can be read and the
//! store takes puts. System model: one engine, a local filesystem, an honest
//! store that refuses a put.

use super::*;
use std::collections::BTreeSet;
use std::path::{Path, PathBuf};

fn set_mode(path: &Path, mode: u32) {
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).unwrap();
    assert_eq!(
        std::fs::File::open(path).is_ok(),
        mode != 0,
        "mode {mode:o} decides whether {} opens (root ignores it: do not run this as root)",
        path.display()
    );
}

/// An engine on files or spools in a directory of its own, and its store.
struct Case {
    dir: tempfile::TempDir,
    cfg: VtopConfig,
    source: SourceType,
    store: Arc<GatedObjects>,
}

impl Case {
    fn new(source: SourceType, pattern: &str) -> Self {
        telemetry::init().unwrap();
        let dir = tempfile::tempdir().unwrap();
        let paths = vec![dir.path().join(pattern).to_string_lossy().into_owned()];
        let mut cfg = file_config(
            dir.path().join("work").to_str().unwrap(),
            &format!("sqlite://{}", dir.path().join("state.db").display()),
            paths.clone(),
            "mock",
        );
        if source == SourceType::SyslogSpool {
            cfg.sources.file = None;
            cfg.sources.syslog_spool = Some(vtop_core::config::SyslogSpoolConfig {
                enabled: true,
                paths,
            });
        }
        // Read back as text, and sealed only when a pass is forced.
        cfg.compression.kind = vtop_core::types::CompressionType::None;
        cfg.batching.max_batch_age_seconds = 3_600;
        Self {
            dir,
            cfg,
            source,
            store: GatedObjects::new(),
        }
    }

    fn path(&self, name: &str) -> PathBuf {
        self.dir.path().join(name)
    }

    fn append(&self, name: &str, lines: &[&str]) {
        let mut file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(self.path(name))
            .unwrap();
        for line in lines {
            writeln!(file, "{line}").unwrap();
        }
    }

    async fn start(&self) -> Engine {
        let mut engine = Engine::new(self.cfg.clone(), StreamsConfig { streams: vec![] })
            .await
            .unwrap();
        engine.backend = self.store.clone();
        Box::pin(engine.recover()).await.unwrap();
        engine
    }

    /// A forced pass seals `batches` batches and the store refuses each;
    /// `change` is made after they were read and before they fail.
    async fn fail(&self, engine: &mut Engine, batches: usize, change: impl FnOnce()) {
        let gate = self.store.gate("");
        for _ in 0..batches {
            self.store.refuse_once("");
        }
        let ledger = engine.store.clone();
        let changing = async {
            while ledger.list_batches().await.unwrap().len() < batches {
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
            change();
            gate.add_permits(1_000_000);
        };
        let _ = tokio::time::timeout(Duration::from_secs(60), async {
            tokio::join!(
                Box::pin(engine.run_source(self.source.clone(), true)),
                changing
            )
        })
        .await
        .expect("the batches were not sealed and settled");
        let failed = engine.store.list_batches().await.unwrap();
        assert_eq!(failed.len(), batches);
        assert!(
            failed
                .iter()
                .all(|r| matches!(r.state, BatchState::Failed | BatchState::ReplayRequired)),
            "every batch failed: {failed:?}"
        );
    }

    /// Passes until the engine has nothing more to do. An owed range is tried
    /// again after a pause, so passes go on for a while.
    async fn passes(&self, engine: &mut Engine) {
        let deadline = Instant::now() + Duration::from_secs(8);
        loop {
            for _ in 0..4 {
                let _ = Box::pin(engine.run_source(self.source.clone(), true)).await;
            }
            if self.missing(engine).await.is_empty() || Instant::now() > deadline {
                return;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    /// The lines of every file in the directory that no object of a committed
    /// row holds.
    async fn missing(&self, engine: &Engine) -> Vec<String> {
        let mut archived = BTreeSet::new();
        for row in engine.store.list_batches().await.unwrap() {
            if row.state == BatchState::SourceCommitted {
                let uri = row.object_uri.expect("a committed row names its object");
                let body = self.store.get_object(&uri).await.unwrap();
                archived.extend(String::from_utf8(body).unwrap().lines().map(str::to_owned));
            }
        }
        let mut missing = Vec::new();
        for entry in std::fs::read_dir(self.dir.path()).unwrap() {
            let path = entry.unwrap().path();
            if path.file_name().unwrap().to_string_lossy().contains(".log") {
                let body = std::fs::read_to_string(&path).unwrap();
                missing.extend(
                    body.lines()
                        .filter(|line| !archived.contains(*line))
                        .map(str::to_owned),
                );
            }
        }
        missing.sort();
        missing
    }
}

const FIRST: [&str; 4] = ["first 1", "first 2", "first 3", "first 4"];
const LATER: [&str; 4] = ["later 1", "later 2", "later 3", "later 4"];

/// The file opens again before anything else is written to it: no line of the
/// failed batch may be missing after the later lines are archived.
async fn unreadable_while_its_batch_fails(source: SourceType) -> (Case, Engine) {
    let case = Case::new(source, "app.log");
    case.append("app.log", &FIRST);
    let mut engine = case.start().await;
    let path = case.path("app.log");
    case.fail(&mut engine, 1, || set_mode(&path, 0)).await;
    set_mode(&path, 0o644);
    case.append("app.log", &LATER);
    case.passes(&mut engine).await;
    (case, engine)
}

#[tokio::test]
async fn a_spool_that_did_not_open_at_the_hand_back_loses_no_line() {
    let (case, engine) = unreadable_while_its_batch_fails(SourceType::SyslogSpool).await;
    assert_eq!(case.missing(&engine).await, Vec::<String>::new());
}

/// The same for a file, whose held descriptor is what saves it.
#[tokio::test]
async fn a_file_that_did_not_open_at_the_hand_back_loses_no_line() {
    let (case, engine) = unreadable_while_its_batch_fails(SourceType::File).await;
    assert_eq!(case.missing(&engine).await, Vec::<String>::new());
}

/// After a restart no row may say that a range is superseded while a line of
/// it is in no committed object: `SUPERSEDED` ends the engine's own search.
#[tokio::test]
async fn a_restart_does_not_retire_a_range_nothing_covers() {
    let (case, engine) = unreadable_while_its_batch_fails(SourceType::SyslogSpool).await;
    drop(engine);
    let engine = case.start().await;
    let superseded = engine
        .store
        .list_batches()
        .await
        .unwrap()
        .iter()
        .filter(|row| row.state == BatchState::Superseded)
        .count();
    let missing = case.missing(&engine).await;
    assert!(
        superseded == 0 || missing.is_empty(),
        "{superseded} row(s) are SUPERSEDED, and in no committed object: {missing:?}"
    );
}

/// The hand-back that recovery makes, of a file rotated while the engine was
/// stopped and not readable at the start: archived in the same run once it is.
#[tokio::test]
async fn a_rotated_file_that_did_not_open_at_the_start_is_archived_in_that_run() {
    let case = Case::new(SourceType::File, "app.log");
    case.append("app.log", &FIRST);
    let mut engine = case.start().await;
    case.fail(&mut engine, 1, || {}).await;
    drop(engine);
    let rotated = case.path("app.log.1");
    std::fs::rename(case.path("app.log"), &rotated).unwrap();
    set_mode(&rotated, 0);
    let mut engine = case.start().await;
    set_mode(&rotated, 0o644);
    case.passes(&mut engine).await;
    assert_eq!(case.missing(&engine).await, Vec::<String>::new());
}

/// More files than the adapter keeps descriptors on (128): those it does not
/// hold are handed back through their paths, and none of those opens.
#[tokio::test]
async fn more_files_than_are_held_that_did_not_open_lose_no_line() {
    const FILES: usize = 130;
    let case = Case::new(SourceType::File, "app-*.log");
    let names: Vec<String> = (0..FILES).map(|n| format!("app-{n:03}.log")).collect();
    for name in &names {
        case.append(name, &[&format!("first of {name}")]);
    }
    let mut engine = case.start().await;
    case.fail(&mut engine, FILES, || {
        for name in &names {
            set_mode(&case.path(name), 0);
        }
    })
    .await;
    for name in &names {
        set_mode(&case.path(name), 0o644);
        case.append(name, &[&format!("later of {name}")]);
    }
    case.passes(&mut engine).await;
    assert_eq!(case.missing(&engine).await, Vec::<String>::new());
}
