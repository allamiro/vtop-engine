//! `backend: localfs` with its archive on a disk that is not mounted. The path
//! is then an empty directory on another disk. The engine used to archive into
//! it, commit, and with `delete_after_commit` delete the source file, whose
//! only copy was gone or hidden once the disk was back.
#![cfg(unix)]

use std::io::Write;
use std::path::{Path, PathBuf};

use vtop_cli::scrub::{self, CommittedBatches, ReceiptResult, ScrubOptions, ScrubResult};
use vtop_cli::testkit::file_config;
use vtop_cli::Engine;
use vtop_core::config::{StreamsConfig, VtopConfig};
use vtop_core::state_machine::BatchState;
use vtop_core::telemetry;
use vtop_core::types::SourceType;
use vtop_state::{SqliteStateStore, StateStore};

struct Lab {
    dir: tempfile::TempDir,
    input: PathBuf,
}

impl Lab {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("app.log");
        Self { dir, input }
    }

    fn config(&self, bucket: &str) -> VtopConfig {
        let dir = self.dir.path();
        let mut cfg = file_config(
            dir.join("work").to_str().unwrap(),
            &format!("sqlite://{}", dir.join("state.db").display()),
            vec![dir.join("*.log").to_string_lossy().into_owned()],
            "localfs",
        );
        cfg.upload.local_path = Some(self.disk().to_string_lossy().into_owned());
        cfg.upload.bucket = bucket.into();
        let file = cfg.sources.file.as_mut().unwrap();
        file.delete_after_commit = true;
        file.delete_quiet_seconds = 0;
        file.delete_without_open_check = !cfg!(target_os = "linux");
        cfg
    }

    async fn engine(&self, bucket: &str) -> Engine {
        Engine::new(self.config(bucket), StreamsConfig { streams: vec![] })
            .await
            .unwrap()
    }

    fn disk(&self) -> PathBuf {
        self.dir.path().join("archive")
    }

    fn unmount(&self) {
        std::fs::rename(self.disk(), self.dir.path().join("away")).unwrap();
        std::fs::create_dir(self.disk()).unwrap();
    }

    /// Fails if anything was written into the mount point meanwhile.
    fn mount(&self) {
        std::fs::remove_dir(self.disk()).unwrap();
        std::fs::rename(self.dir.path().join("away"), self.disk()).unwrap();
    }

    fn write(&self, line: &str) {
        self.write_to(&self.input, line);
    }

    fn write_to(&self, path: &Path, line: &str) {
        let mut file = std::fs::File::create(path).unwrap();
        writeln!(file, "{line}").unwrap();
    }
}

fn markers(under: &Path) -> Vec<PathBuf> {
    let buckets = std::fs::read_dir(under).unwrap();
    buckets
        .map(|bucket| bucket.unwrap().path().join(".vtop-archive"))
        .filter(|marker| marker.exists())
        .collect()
}

async fn committed(engine: &Engine) -> usize {
    let rows = engine.store.list_batches().await.unwrap();
    rows.iter()
        .filter(|row| row.state == BatchState::SourceCommitted)
        .count()
}

/// A failed range waits before it is tried again.
async fn pass_until_two_committed(engine: &mut Engine) {
    for _ in 0..100 {
        engine.process_once(SourceType::File).await.unwrap();
        if committed(engine).await == 2 {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    }
}

/// The disk goes away while the engine runs. Nothing commits, the file stays,
/// and it is archived when the disk is back.
#[tokio::test]
async fn a_batch_does_not_commit_into_an_empty_mount_point() {
    for bucket in ["archive-one", "archive-{format}"] {
        let lab = Lab::new();
        let mut engine = lab.engine(bucket).await;
        engine.preflight_buckets().await.unwrap();
        lab.write("first");
        assert!(engine.process_once(SourceType::File).await.unwrap()[0].committed);
        assert!(!lab.input.exists(), "archived, and deleted");

        lab.unmount();
        lab.write("second");
        for _ in 0..2 {
            let done = engine.process_once(SourceType::File).await.unwrap();
            assert!(done.iter().all(|batch| !batch.committed), "{done:?}");
        }
        assert!(lab.input.exists(), "the only copy");
        lab.mount();

        pass_until_two_committed(&mut engine).await;
        assert_eq!(committed(&engine).await, 2);
        assert!(!lab.input.exists());
    }
}

/// The disk is absent at a start: the engine does not start, on an archive
/// with a marker and on one from a release that wrote none. Such an archive
/// gets its marker when it is found.
#[tokio::test]
async fn an_engine_does_not_start_on_an_empty_mount_point() {
    for from_an_older_release in [false, true] {
        let lab = Lab::new();
        lab.write("first");
        let mut engine = lab.engine("archive-one").await;
        assert!(engine.process_once(SourceType::File).await.unwrap()[0].committed);
        drop(engine);
        let marker = markers(&lab.disk()).pop().expect("a marker");
        if from_an_older_release {
            std::fs::remove_file(&marker).unwrap();
        }

        lab.unmount();
        let engine = lab.engine("archive-one").await;
        let refused = engine.preflight_buckets().await.unwrap_err();
        assert!(refused.to_string().contains("not mounted"), "{refused}");
        drop(engine);
        lab.mount();

        let engine = lab.engine("archive-one").await;
        engine.preflight_buckets().await.unwrap();
        assert!(marker.exists());
    }
}

/// The first batch of a bucket that is new while the disk is away: the ledger
/// has nothing in it, but it has objects under the same root. With a template
/// such as one bucket per day this is every midnight; with a literal name, a
/// change of the configuration.
#[tokio::test]
async fn a_bucket_that_is_new_while_the_disk_is_away_is_refused() {
    let lab = Lab::new();
    lab.write("first");
    let mut engine = lab.engine("archive-{source}").await;
    assert!(engine.process_once(SourceType::File).await.unwrap()[0].committed);

    lab.unmount();
    let new = lab.dir.path().join("new.log");
    lab.write_to(&new, "second");
    for _ in 0..2 {
        let done = engine.process_once(SourceType::File).await.unwrap();
        assert!(done.iter().all(|batch| !batch.committed), "{done:?}");
    }
    assert!(new.exists(), "the only copy");
    drop(engine);

    let engine = lab.engine("archive-renamed").await;
    let refused = engine.preflight_buckets().await.unwrap_err();
    assert!(refused.to_string().contains("not mounted"), "{refused}");
    drop(engine);
    lab.mount();

    let mut engine = lab.engine("archive-{source}").await;
    engine.recover().await.unwrap();
    pass_until_two_committed(&mut engine).await;
    assert_eq!(committed(&engine).await, 2);
    assert!(!new.exists());
    assert_eq!(markers(&lab.disk()).len(), 2);
}

/// The disk is absent at a start that finds a VERIFIED batch, whose file is
/// gone. The bucket is a template, so the start is not refused. That the object
/// is not there says nothing while the disk is away: the batch waits, and is
/// committed when the disk is back.
#[tokio::test]
async fn a_verified_batch_waits_for_the_disk() {
    telemetry::init().unwrap();
    let waiting = || {
        let metrics = telemetry::metrics().unwrap();
        let of = &metrics.verified_batches_waiting;
        of.with_label_values(&["file"]).get()
    };
    for from_an_older_release in [false, true] {
        let lab = Lab::new();
        lab.write("first");
        let mut engine = lab.engine("archive-{format}").await;
        assert!(engine.process_once(SourceType::File).await.unwrap()[0].committed);
        assert!(!lab.input.exists(), "archived, and deleted");
        drop(engine);
        // As a crash before the commit leaves it.
        let url = format!("sqlite://{}", lab.dir.path().join("state.db").display());
        let ledger = SqliteStateStore::connect(&url).await.unwrap();
        ledger
            .execute_raw("UPDATE batches SET state = 'verified'")
            .await
            .unwrap();
        if from_an_older_release {
            std::fs::remove_file(markers(&lab.disk()).pop().unwrap()).unwrap();
        }

        lab.unmount();
        for _ in 0..2 {
            let mut engine = lab.engine("archive-{format}").await;
            engine.preflight_buckets().await.unwrap();
            engine.recover().await.unwrap();
            assert_eq!(waiting(), 1);
            engine.process_once(SourceType::File).await.unwrap();
            let rows = engine.store.list_batches().await.unwrap();
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].state, BatchState::Verified);
        }
        // The disk comes back while an engine runs.
        let gauge = &telemetry::metrics().unwrap().verified_batches_waiting;
        gauge.with_label_values(&["file"]).set(0);
        let mut engine = lab.engine("archive-{format}").await;
        let until = |is: fn(&BatchState) -> bool, waits: i64| {
            let ledger = &ledger;
            async move {
                for _ in 0..600 {
                    let rows = ledger.list_batches().await.unwrap();
                    if is(&rows[0].state) && waiting() == waits {
                        return;
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                }
                panic!("not within a minute");
            }
        };
        tokio::select! {
            ended = Box::pin(engine.run()) => panic!("the engine ended: {ended:?}"),
            () = async {
                until(|state| *state == BatchState::Verified, 1).await;
                lab.mount();
                until(|state| *state == BatchState::SourceCommitted, 0).await;
            } => {}
        }
        assert_eq!(committed(&engine).await, 1);
        assert_eq!(waiting(), 0);
    }
}

/// `vtopctl scrub` with the disk away finds nothing it can read. It does not
/// say that the objects are missing.
#[tokio::test]
async fn a_scrub_of_a_disk_that_is_away_finds_nothing_missing() {
    let lab = Lab::new();
    lab.write("first");
    let mut engine = lab.engine("archive-one").await;
    assert!(engine.process_once(SourceType::File).await.unwrap()[0].committed);
    drop(engine);

    let digests = lab.dir.path().join("digests");
    let scrub = || async {
        let engine = lab.engine("archive-one").await;
        let batches = CommittedBatches::read(engine.store.as_ref(), &digests)
            .await
            .unwrap();
        let opts = ScrubOptions {
            require_receipts: true,
            ..ScrubOptions::default()
        };
        let keys = Default::default();
        Box::pin(scrub::scrub(engine.backend.as_ref(), &keys, batches, &opts))
            .await
            .unwrap()
            .findings
    };
    lab.unmount();
    let findings = scrub().await;
    assert!(!findings.is_empty());
    for finding in findings {
        assert_eq!(finding.result, ScrubResult::Unreadable, "{finding:?}");
        assert_ne!(finding.receipt, Some(ReceiptResult::Missing), "{finding:?}");
        assert!(finding.detail.contains("not mounted"), "{finding:?}");
    }
    lab.mount();
    let findings = scrub().await;
    let receipts = findings.iter().map(|f| f.receipt).collect::<Vec<_>>();
    assert_eq!(receipts, [Some(ReceiptResult::Missing)], "{findings:?}");
}
