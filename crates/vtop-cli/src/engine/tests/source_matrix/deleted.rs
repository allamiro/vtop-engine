//! `delete_after_commit` and a failed range below the end of the archive. File
//! source only: nothing deletes a spool or a topic.

use super::*;

const NAMED: &str = "no committed batch that was made after it holds that part";

fn deleting(cfg: &mut VtopConfig) {
    let file = cfg.sources.file.as_mut().unwrap();
    file.delete_after_commit = true;
    file.delete_quiet_seconds = 0;
    file.delete_without_open_check = true;
}

/// Engine `a` fails on the first lines of a file it then cannot open, archives
/// the line after them, and dies. Engine `b`, under another name, starts while
/// the claim of `a` still runs: it goes on behind the line `a` archived. A file
/// whose lines are all archived is deleted, and this one is not. Later `a` is
/// started again and takes its row over.
///
/// A file whose mode was changed meanwhile is never deleted. It holds the bytes
/// that were read, but as long as the range is open no line may say that they
/// are archived: the operator would remove the only copy.
#[tokio::test]
async fn a_file_with_a_range_that_another_engine_name_holds_is_not_deleted() {
    if no_mode_stops_us() {
        return;
    }
    let sources = [Source::File, Source::WholeFile];
    for (source, touched) in sources.into_iter().flat_map(|s| [(s, false), (s, true)]) {
        let mut rig = Rig::new(source, "deleted-held", &[APP, "app-*.log"], |cfg| {
            cfg.batching.max_records = 2;
        })
        .await;
        rig.write(&nth(0), "archived", 2).await;
        rig.settle().await;
        assert_eq!(rig.lines_lost().await, Vec::<String>::new());
        // The directory is closed, not the file: a file whose ctime changed
        // since its last batch is not deleted at all.
        let src = rig.path(APP).parent().unwrap().to_owned();
        rig.hold_no_file();
        let gate = rig.fail_next();
        for _ in 0..2 {
            rig.write(APP, "failed", 1).await;
            rig.pass_unforced().await;
        }
        rig.commit_past(APP, "above", 0, gate, Some(src.clone()))
            .await;
        assert_eq!(rig.lines_lost().await, ["failed"], "{source:?}");
        rig.stop();
        let_in(&src);
        if touched {
            use std::os::unix::fs::PermissionsExt;
            std::thread::sleep(Duration::from_millis(30));
            let mode = std::fs::Permissions::from_mode(0o600);
            std::fs::set_permissions(rig.path(APP), mode).unwrap();
        }

        deleting(&mut rig.cfg);
        let name = std::mem::replace(&mut rig.cfg.engine.name, "b".to_owned());
        for start in 1..=2 {
            let at = format!("{source:?}, touched {touched}, start {start} as b");
            rig.start().await;
            let deadline = Instant::now() + Duration::from_secs(60);
            loop {
                let _ = Box::pin(rig.engine().run_source(SourceType::File, true)).await;
                assert!(rig.path(APP).exists(), "{at}: the only copy was deleted");
                let lines = rig.logs.lines();
                let said = lines.iter().filter(|line| line.contains(NAMED));
                if said.count() >= start && !rig.path(&nth(0)).exists() {
                    break;
                }
                assert!(Instant::now() < deadline, "{at}: {}", lines.join("\n"));
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            rig.settle().await;
            assert!(rig.path(APP).exists(), "{at}: the only copy was deleted");
            rig.stop();
        }
        let lines = rig.logs.lines();
        let said = lines.iter().find(|line| line.contains(NAMED)).unwrap();
        assert!(said.contains(&format!("of engine {name}")), "{said}");
        let app = format!("not deleting {}:", rig.path(APP).display());
        let claimed = |lines: &[String]| lines.iter().any(|line| line.contains(&app));
        assert!(!claimed(&lines), "{source:?}: {}", lines.join("\n"));

        rig.cfg.engine.name = name;
        rig.start().await;
        let deadline = Instant::now() + Duration::from_secs(60);
        while rig.path(APP).exists() {
            let lines = rig.logs.lines();
            let same = "was compared just now with what was archived and is the same";
            let said = |line: &String| line.contains(&app) && line.contains(same);
            if touched && lines.iter().any(said) {
                break;
            }
            let lines = lines.join("\n");
            assert!(Instant::now() < deadline, "{source:?}: it stays: {lines}");
            let _ = Box::pin(rig.engine().run_source(SourceType::File, true)).await;
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let lost = rig.lines_lost().await;
        assert_eq!(lost, Vec::<String>::new(), "{source:?}: deleted");
        assert_eq!(rig.path(APP).exists(), touched, "{source:?}");
    }
}

/// The same in one run. What a running engine archived itself is deleted
/// without a question to the store, so it has to know of the range by itself.
#[tokio::test]
async fn a_running_engine_does_not_delete_a_file_with_a_range_it_left_behind() {
    if no_mode_stops_us() {
        return;
    }
    for source in [Source::File, Source::WholeFile] {
        let mut rig = Rig::new(source, "deleted-running", &[APP], |cfg| {
            cfg.batching.max_records = 2;
            deleting(cfg);
        })
        .await;
        let src = rig.path(APP).parent().unwrap().to_owned();
        rig.hold_no_file();
        let gate = rig.fail_next();
        for _ in 0..2 {
            rig.write(APP, "failed", 1).await;
            rig.pass_unforced().await;
        }
        lock_out(&src);
        gate.add_permits(1_000_000);
        rig.passes_until("the batch failed", |rows| {
            let states = [BatchState::Failed, BatchState::ReplayRequired];
            rows.iter().any(|row| states.contains(&row.state))
        })
        .await;
        rig.pass_unforced().await;
        let_in(&src);
        rig.engine().owed.put_off();
        for _ in 0..2 {
            rig.write(APP, "above", 1).await;
            rig.pass_unforced().await;
        }
        rig.passes_until("the rest is archived", |rows| {
            rows.iter()
                .any(|row| row.state == BatchState::SourceCommitted)
        })
        .await;
        for _ in 0..5 {
            rig.pass_unforced().await;
            assert!(
                rig.path(APP).exists(),
                "{source:?}: the only copy was deleted"
            );
        }
        assert_eq!(rig.lines_lost().await, ["failed"], "{source:?}");
        rig.settle().await;
        assert_eq!(rig.lines_lost().await, Vec::<String>::new(), "{source:?}");
        assert!(!rig.path(APP).exists(), "{source:?}: archived, and deleted");
    }
}

/// Three files of three reads each, archived and deleted in one run of
/// `process-once`, although a pass has the time to compare one read of one of
/// them only.
#[tokio::test]
async fn process_once_goes_on_until_long_files_are_compared_and_deleted() {
    for whole_file in [false, true] {
        let (mut engine, dir) = comparing_little(whole_file).await;
        let paths = ["a", "b", "c"].map(|name| dir.path().join(format!("{name}.log")));
        for path in &paths {
            std::fs::write(path, long_text()).unwrap();
        }
        let run = Box::pin(engine.process_once(SourceType::File));
        let outcomes = tokio::time::timeout(Duration::from_secs(120), run).await;
        assert!(outcomes.unwrap().unwrap().iter().all(|o| o.committed));
        let there: Vec<_> = paths.iter().filter(|path| path.exists()).collect();
        assert!(there.is_empty(), "whole files {whole_file}: {there:?}");
        assert_eq!(engine.sources_not_read(), 0);
    }
}

/// Changes `path` while `process-once` runs.
struct ChangesIt {
    inner: Box<dyn SourceAdapter>,
    path: PathBuf,
    how: Change,
    /// How often it did.
    times: Arc<std::sync::atomic::AtomicUsize>,
}

#[derive(Clone, Copy, PartialEq)]
enum Change {
    /// Adds a line after each commit, and leaves the file alone until the next
    /// one: at each commit the delete is due, and the file is compared a bit.
    LineAfterCommits,
    /// Sets its mtime before each pass.
    TimesBeforePasses,
}

impl ChangesIt {
    fn count(&self) -> u64 {
        let before = self
            .times
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        before as u64
    }
}

#[async_trait::async_trait]
impl SourceAdapter for ChangesIt {
    async fn discover_sources(&self) -> Result<Vec<DiscoveredSource>, VtopError> {
        self.inner.discover_sources().await
    }
    async fn read_batch_candidates(
        &mut self,
        source: &DiscoveredSource,
        max_records: usize,
        max_bytes: usize,
        max_wait: Duration,
    ) -> Result<Vec<ReadResult>, VtopError> {
        self.inner
            .read_batch_candidates(source, max_records, max_bytes, max_wait)
            .await
    }
    async fn read_all_batch_candidates(
        &mut self,
        sources: &[DiscoveredSource],
        max_records: usize,
        max_bytes: usize,
        max_wait: Duration,
    ) -> Result<vtop_adapters::base::AdapterReadReport, VtopError> {
        if self.how == Change::TimesBeforePasses {
            let at = Duration::from_secs(1_000 + self.count());
            let file = std::fs::File::options().write(true).open(&self.path);
            let at = std::time::SystemTime::UNIX_EPOCH + at;
            file.unwrap().set_modified(at).unwrap();
        }
        self.inner
            .read_all_batch_candidates(sources, max_records, max_bytes, max_wait)
            .await
    }
    async fn commit_progress(&mut self, marker: &ProgressMarker) -> Result<(), VtopError> {
        self.inner.commit_progress(marker).await?;
        if self.how != Change::LineAfterCommits {
            return Ok(());
        }
        self.count();
        let mut file = std::fs::File::options()
            .append(true)
            .open(&self.path)
            .unwrap();
        std::io::Write::write_all(&mut file, b"more\n").unwrap();
        Ok(())
    }
    async fn replay_from_marker(&mut self, marker: &ProgressMarker) -> Result<(), VtopError> {
        self.inner.replay_from_marker(marker).await
    }
    fn read_position(&self, marker: &ProgressMarker) -> Option<i128> {
        self.inner.read_position(marker)
    }
    fn committed_through(&self, marker: &ProgressMarker) -> Option<i128> {
        self.inner.committed_through(marker)
    }
    fn source_type(&self) -> SourceType {
        self.inner.source_type()
    }
    fn as_any_mut(&mut self) -> &mut dyn std::any::Any {
        self.inner.as_any_mut()
    }
}

/// A file that is written to all the time does not keep `process-once` going:
/// each time more of it is archived it would have to be compared anew. Nor does
/// one whose times move before each pass: what was compared of it is not
/// compared anew in this run.
#[tokio::test]
async fn process_once_ends_while_a_long_file_is_written_to_or_touched() {
    for how in [Change::LineAfterCommits, Change::TimesBeforePasses] {
        let (mut engine, dir) = comparing_little(false).await;
        let path = dir.path().join("a.log");
        std::fs::write(&path, long_text()).unwrap();
        let times = Arc::<std::sync::atomic::AtomicUsize>::default();
        let inner = engine.adapters.remove(&SourceType::File).unwrap();
        let changes = ChangesIt {
            inner,
            path: path.clone(),
            how,
            times: times.clone(),
        };
        engine.adapters.insert(SourceType::File, Box::new(changes));
        let run = Box::pin(engine.process_once(SourceType::File));
        let ended = tokio::time::timeout(Duration::from_secs(60), run).await;
        ended
            .expect("it goes on for as long as the file changes")
            .unwrap();
        // The control: a second pass went on with the comparison.
        let times = times.load(std::sync::atomic::Ordering::Relaxed);
        assert!(times >= 2, "{times}");
        assert!(path.exists());
    }
}

/// More than a commit and a pass compare.
fn long_text() -> String {
    "a line of some length, to be archived and compared\n".repeat((3 << 20) / 51 + 1)
}

/// An engine that deletes the files `*.log` of a directory, and has no time to
/// compare them.
async fn comparing_little(whole_file: bool) -> (Engine, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = file_config(
        dir.path().join("work").to_str().unwrap(),
        "sqlite::memory:",
        vec![dir.path().join("*.log").to_string_lossy().into_owned()],
        "mock",
    );
    deleting(&mut cfg);
    cfg.sources.file.as_mut().unwrap().whole_file = whole_file;
    cfg.batching.max_records = 1_000_000;
    cfg.batching.max_bytes = 64 << 20;
    let streams = StreamsConfig { streams: vec![] };
    let mut engine = Engine::new(cfg, streams).await.unwrap();
    let adapter = engine.adapters.get_mut(&SourceType::File).unwrap();
    let files = adapter.as_any_mut().downcast_mut::<FileSource>().unwrap();
    files.compare_for(Duration::ZERO);
    (engine, dir)
}
