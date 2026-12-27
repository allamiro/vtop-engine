//! #619: after a restart, the engine re-arms a deferred `delete_after_commit`
//! only for a file that still has the mtime AND the ctime the committed
//! batch read (`CommittedCursor::observed_ctime`, passed by the engine's
//! seed to `FileSource::arm_delete_from_seed`).
//!
//! The adapter's own tests call `arm_delete_from_seed` directly, and the
//! state battery checks only the column. This test goes through the ledger
//! and the engine's recovery, so the seed dropping the ctime on the way -
//! which reverts the fix with every other test still green - fails here.

use std::io::{Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use vtop_cli::testkit::file_config;
use vtop_cli::Engine;
use vtop_core::checksum::PrefixChain;
use vtop_core::config::{StreamsConfig, VtopConfig};
use vtop_core::types::{ProgressMarker, SourceType};
use vtop_upload::{HeadFault, MockBackend};

/// Three pages of lines, so a rewrite in the middle touches neither the
/// first page nor the page below the end, which the fingerprints cover.
fn write_input(dir: &Path) -> PathBuf {
    let path = dir.join("app.log");
    let mut f = std::fs::File::create(&path).unwrap();
    for i in 0..130 {
        writeln!(f, "{:0>99}", i).unwrap();
    }
    path
}

fn config(dir: &Path, input: &Path, quiet: u64) -> VtopConfig {
    let mut cfg = file_config(
        dir.join("work").to_str().unwrap(),
        &format!("sqlite://{}", dir.join("state.db").display()),
        vec![input.to_string_lossy().into_owned()],
        "localfs",
    );
    cfg.upload.local_path = Some(dir.join("store").to_string_lossy().into_owned());
    let file = cfg.sources.file.as_mut().unwrap();
    file.delete_after_commit = true;
    file.delete_quiet_seconds = quiet;
    // Off Linux there is no open-file check, so the opt-in is the only way
    // a delete happens; this test is about the seed, not the lease.
    file.delete_without_open_check = !cfg!(target_os = "linux");
    cfg
}

#[tokio::test]
async fn a_rewrite_that_sets_the_mtime_back_while_the_engine_is_down_is_kept_after_recovery() {
    let dir = tempfile::tempdir().unwrap();
    let input = write_input(dir.path());
    {
        // Archived and committed; the quiet period is far off, so the
        // delete waits in memory, and the engine stops.
        let mut engine = Engine::new(
            config(dir.path(), &input, 3600),
            StreamsConfig { streams: vec![] },
        )
        .await
        .unwrap();
        assert!(engine.process_once(SourceType::File).await.unwrap()[0].committed);
    }
    assert!(input.exists());

    // While the engine is down: a same-length rewrite between the two
    // pages, with the mtime set back to the one the batch read.
    let mtime = std::fs::metadata(&input).unwrap().modified().unwrap();
    {
        let mut f = std::fs::OpenOptions::new()
            .write(true)
            .open(&input)
            .unwrap();
        f.seek(SeekFrom::Start(6000)).unwrap();
        f.write_all(b"REWRITTEN").unwrap();
        f.set_modified(mtime).unwrap();
    }
    let rewritten = std::fs::read(&input).unwrap();

    // Restarted with no quiet period: a delete armed by the seed runs on
    // the first read pass.
    let mut engine = Engine::new(
        config(dir.path(), &input, 0),
        StreamsConfig { streams: vec![] },
    )
    .await
    .unwrap();
    engine.recover().await.unwrap();
    engine.process_once(SourceType::File).await.unwrap();
    assert_eq!(
        std::fs::read(&input).ok(),
        Some(rewritten),
        "rewritten between the pages while the engine was down, mtime set back, and deleted \
         after recovery: the seed did not hold the file to the ctime the batch read"
    );
}

/// An engine over `input` in one file mode, batches of 50 lines unless a file
/// is one batch.
async fn engine(dir: &Path, input: &Path, whole_file: bool, delete: bool) -> Engine {
    let mut cfg = config(dir, input, 0);
    cfg.batching.max_records = if whole_file { 1000 } else { 50 };
    let file = cfg.sources.file.as_mut().unwrap();
    file.whole_file = whole_file;
    file.delete_after_commit = delete;
    let mut engine = Engine::new(cfg, StreamsConfig { streams: vec![] })
        .await
        .unwrap();
    engine.recover().await.unwrap();
    engine
}

/// Read passes enough for a delete that is due.
async fn passes(engine: &mut Engine) {
    for _ in 0..3 {
        engine.process_once(SourceType::File).await.unwrap();
    }
}

/// The object and the manifest of every committed batch, in the order the
/// file was read.
async fn archived(engine: &Engine, dir: &Path) -> Vec<(PathBuf, PathBuf)> {
    let mut rows = engine.store.list_batches().await.unwrap();
    rows.sort_by(|a, b| a.created_at.cmp(&b.created_at));
    let store = dir.join("store");
    let at = |uri: &Option<String>| store.join(uri.as_deref().unwrap().replace("s3://", ""));
    rows.iter()
        .map(|row| (at(&row.object_uri), at(&row.manifest_uri)))
        .collect()
}

/// A file archived with the delete off, and the delete turned on at a later
/// start: it is deleted when the store still has every object and manifest of
/// it, and kept when one is gone.
#[tokio::test]
async fn a_file_whose_archive_is_gone_is_kept_when_the_delete_is_turned_on() {
    let mut wrong = Vec::new();
    for whole_file in [false, true] {
        for gone in ["nothing", "the store", "a manifest", "the first object"] {
            let dir = tempfile::tempdir().unwrap();
            let input = write_input(dir.path());
            let content = std::fs::read(&input).unwrap();
            let mut first = engine(dir.path(), &input, whole_file, false).await;
            passes(&mut first).await;
            let batches = archived(&first, dir.path()).await;
            assert_eq!(batches.len(), if whole_file { 1 } else { 3 }, "archived");
            drop(first);
            let (object, manifest) = &batches[0];
            assert!(object.exists() && manifest.exists(), "{batches:?}");
            match gone {
                "the store" => std::fs::remove_dir_all(dir.path().join("store")).unwrap(),
                "a manifest" => std::fs::remove_file(manifest).unwrap(),
                "the first object" => std::fs::remove_file(object).unwrap(),
                _ => {}
            }

            let mut second = engine(dir.path(), &input, whole_file, true).await;
            passes(&mut second).await;
            let left = std::fs::read(&input).ok();
            let expected = (gone != "nothing").then_some(content);
            if left != expected {
                let left = left.map(|bytes| bytes.len());
                wrong.push(format!(
                    "whole_file={whole_file}, {gone} gone: left is {left:?}"
                ));
            }
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// A store that does not answer, or refuses to: the file is kept, and deleted
/// once the store says that it has everything.
#[tokio::test]
async fn a_file_is_kept_while_the_store_does_not_say_whether_it_has_its_archive() {
    for whole_file in [false, true] {
        for fault in [HeadFault::Throttled, HeadFault::Refused] {
            let dir = tempfile::tempdir().unwrap();
            let input = write_input(dir.path());
            let mut first = engine(dir.path(), &input, whole_file, false).await;
            passes(&mut first).await;
            drop(first);

            let mut second = engine(dir.path(), &input, whole_file, true).await;
            let silent = Arc::new(MockBackend::new().with_head_fault(fault));
            let store = std::mem::replace(&mut second.backend, silent);
            passes(&mut second).await;
            assert!(input.exists(), "{fault:?}, whole_file={whole_file}");

            second.backend = store;
            tokio::time::sleep(Duration::from_millis(1_100)).await;
            passes(&mut second).await;
            assert!(!input.exists(), "{fault:?}, whole_file={whole_file}");
        }
    }
}

/// A file that grew while the engine was stopped, with the delete on from the
/// start: the part archived before the stop is asked for as well.
#[tokio::test]
async fn a_file_continued_after_a_restart_is_kept_when_its_first_part_is_gone() {
    for gone in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let input = write_input(dir.path());
        let mut first = engine(dir.path(), &input, false, false).await;
        passes(&mut first).await;
        let batches = archived(&first, dir.path()).await;
        drop(first);
        let mut file = std::fs::File::options().append(true).open(&input).unwrap();
        writeln!(file, "one more").unwrap();
        drop(file);
        if gone {
            std::fs::remove_file(&batches[0].0).unwrap();
        }
        let mut second = engine(dir.path(), &input, false, true).await;
        passes(&mut second).await;
        let all = archived(&second, dir.path()).await;
        assert_eq!(all.len(), batches.len() + 1, "the new line is archived");
        assert_eq!(input.exists(), gone);
    }
}

/// What was pruned of the ledger before the delete is turned on.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Pruned {
    Nothing,
    /// One of three rows, neither the first nor the last.
    TheMiddle,
    /// As `engine.ledger_retention_days` does it: all but the newest of the path.
    ByAge,
}

/// The ledger has no row any more of a part of a file: nothing shows that it is
/// archived, and the file is kept, at every start. A file of one batch has
/// its row for as long as it is the newest of its path, and is deleted as before.
#[tokio::test]
async fn a_file_with_a_part_whose_row_was_pruned_is_kept() {
    for (whole_file, pruned, is_kept) in [
        (false, Pruned::Nothing, false),
        (false, Pruned::TheMiddle, true),
        (false, Pruned::ByAge, true),
        (true, Pruned::ByAge, false),
    ] {
        let case = format!("whole_file={whole_file}, {pruned:?}");
        let dir = tempfile::tempdir().unwrap();
        let input = write_input(dir.path());
        let mut first = engine(dir.path(), &input, whole_file, false).await;
        passes(&mut first).await;
        let mut rows = first.store.list_batches().await.unwrap();
        rows.sort_by(|a, b| a.created_at.cmp(&b.created_at));
        assert_eq!(rows.len(), if whole_file { 1 } else { 3 }, "{case}");
        let later = "9999-01-01T00:00:00Z";
        let gone = match pruned {
            Pruned::Nothing => Ok(0),
            Pruned::TheMiddle => {
                let middle = [rows[1].batch_id.clone()];
                first.store.prune_listed(later, &middle).await
            }
            Pruned::ByAge => first.store.prune_committed_history(later, 100).await,
        };
        let expected = match pruned {
            Pruned::TheMiddle => 1,
            Pruned::ByAge if !whole_file => 2,
            _ => 0,
        };
        assert_eq!(gone.unwrap(), expected, "{case}");
        drop(first);
        for start in 1..=2 {
            let mut next = engine(dir.path(), &input, whole_file, true).await;
            passes(&mut next).await;
            assert_eq!(input.exists(), is_kept, "{case}, start {start}");
        }
    }
}

/// A file was archived by an earlier release, whose rows do not say when it was made.
/// It was written over in place after its first part was read, between two pages that
/// stayed the same; the batch of the new first part failed, and that release retired it
/// once later lines were archived. The row of the old part covers the range, and the
/// row at the end has the digest of what the file holds now. The new first part is in
/// the file only.
#[tokio::test]
async fn a_file_written_over_after_an_earlier_release_archived_its_first_part_is_kept() {
    for whole_file in [false, true] {
        for is_as_read in [true, false] {
            let case = format!("whole_file={whole_file}, as read: {is_as_read}");
            let dir = tempfile::tempdir().unwrap();
            let input = write_input(dir.path());
            let content = std::fs::read(&input).unwrap();
            let first_part = 10_000;
            if whole_file {
                std::fs::write(&input, &content[..first_part]).unwrap();
            }
            let mut first = engine(dir.path(), &input, whole_file, false).await;
            passes(&mut first).await;
            if whole_file {
                let mut file = std::fs::OpenOptions::new().append(true).open(&input);
                let file = file.as_mut().unwrap();
                file.write_all(&content[first_part..]).unwrap();
                passes(&mut first).await;
            }
            drop(first);

            // What the ledger of that release had after all this.
            let mut before = content[..first_part].to_vec();
            if !is_as_read {
                before[5_000..5_099].fill(b'y');
            }
            let mut chain = PrefixChain::new();
            chain.update(&before);
            let url = format!("sqlite://{}", dir.path().join("state.db").display());
            let ledger = sqlx::SqlitePool::connect(&url).await.unwrap();
            let edit = "UPDATE batches SET progress_end_json = json_set(\
                        json_remove(progress_end_json, '$.born'), \
                        '$.prefix_digest.sha256', ?) \
                        WHERE json_extract(progress_end_json, '$.end_byte') = ?";
            let edited = sqlx::query(edit)
                .bind(chain.digest().sha256)
                .bind(first_part as i64)
                .execute(&ledger)
                .await
                .unwrap();
            assert_eq!(edited.rows_affected(), 1, "{case}: two batches");
            ledger.close().await;

            for start in 1..=2 {
                let mut next = engine(dir.path(), &input, whole_file, true).await;
                passes(&mut next).await;
                assert_eq!(input.exists(), !is_as_read, "{case}, start {start}");
            }
        }
    }
}

/// How a file came to its name.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Moved {
    RenamedWhileStopped,
    RenamedWhileRunning,
    CopiedWhileStopped,
    /// The same, and nothing shows that the second batch was archived: the copy
    /// is read on from the end of the first one.
    CopiedOverAGap,
}

/// A file that was archived in part under another name, and read on from there
/// after it was renamed or copied (`copytruncate`), with the delete off. When
/// the delete is turned on, the part under the other name is asked for as well.
#[tokio::test]
async fn a_renamed_or_copied_file_is_kept_when_what_was_archived_before_that_is_gone() {
    let mut wrong = Vec::new();
    for whole_file in [false, true] {
        for moved in [
            Moved::RenamedWhileStopped,
            Moved::RenamedWhileRunning,
            Moved::CopiedWhileStopped,
            Moved::CopiedOverAGap,
        ] {
            if whole_file && moved == Moved::CopiedOverAGap {
                continue; // the file is one batch
            }
            for gone in [false, true] {
                let case = format!("whole_file={whole_file}, {moved:?}, first object gone: {gone}");
                let dir = tempfile::tempdir().unwrap();
                let log = write_input(dir.path());
                let mut archived_first = std::fs::metadata(&log).unwrap().len();
                let pattern = dir.path().join("app.log*");
                let mut first = engine(dir.path(), &pattern, whole_file, false).await;
                passes(&mut first).await;
                let (object, _) = archived(&first, dir.path()).await.remove(0);
                if moved == Moved::CopiedOverAGap {
                    let mut rows = first.store.list_batches().await.unwrap();
                    rows.sort_by(|a, b| a.created_at.cmp(&b.created_at));
                    let second = [rows[1].batch_id.clone()];
                    let pruned = first.store.prune_listed("9999-01-01T00:00:00Z", &second);
                    assert_eq!(pruned.await.unwrap(), 1, "{case}");
                    archived_first = 50 * 100;
                }

                let to = dir.path().join("app.log.1");
                let running = if moved == Moved::RenamedWhileRunning {
                    Some(first)
                } else {
                    drop(first);
                    None
                };
                if matches!(moved, Moved::CopiedWhileStopped | Moved::CopiedOverAGap) {
                    std::fs::copy(&log, &to).unwrap();
                    std::fs::write(&log, "new lines\n").unwrap();
                } else {
                    std::fs::rename(&log, &to).unwrap();
                }
                let mut file = std::fs::File::options().append(true).open(&to).unwrap();
                writeln!(file, "one more").unwrap();
                drop(file);
                let mut second = match running {
                    Some(first) => first,
                    None => engine(dir.path(), &pattern, whole_file, false).await,
                };
                passes(&mut second).await;
                let rows = second.store.list_batches().await.unwrap();
                let own = rows
                    .iter()
                    .filter(|row| row.source_name == to.to_string_lossy());
                let starts = own.map(|row| match row.progress_start {
                    ProgressMarker::File { start_byte, .. } => start_byte,
                    _ => panic!("{case}: a file marker"),
                });
                assert_eq!(starts.min(), Some(archived_first), "{case}: read on");
                drop(second);

                if gone {
                    std::fs::remove_file(&object).unwrap();
                }
                let mut third = engine(dir.path(), &pattern, whole_file, true).await;
                passes(&mut third).await;
                if to.exists() != gone {
                    wrong.push(case);
                }
            }
        }
    }
    assert!(wrong.is_empty(), "deleted or kept wrongly: {wrong:#?}");
}
