//! #748: a file rotated by rename while the engine is stopped is resumed at
//! the end of what was archived of it, not archived again from byte 0.
//!
//! The adapter's own tests call `FileSource::recognise_rotated` directly.
//! This test goes through the ledger and the engine's recovery, as the
//! benchmark's `down-while-rotating` cell does: archive, stop, rotate twice
//! with lines written after each rotation, start, archive to quiescence.
//! Then every file's committed ranges, read back from the ledger, must tile
//! it from byte 0 to its end: no hole, and for a rename rotation no
//! overlap. A `copytruncate` twin holds the copies to the same tiling: a copy
//! has a new inode, but every byte of it below the end of what was archived
//! of the original hashes to the digest the original's committed row
//! recorded, so it resumes there (`FileSource::recognise_copies`); a copy
//! nothing proves is read from byte 0 - a duplicate, never a loss.
//!
//! The same two rotations while ONE engine runs, archived to quiescence
//! between them, are held to the same tiling: a renamed file resumes under
//! its new name at the end of what its old path archived
//! (`FileSource::adopt_renamed`), and the copies of a `copytruncate` made
//! while the engine runs are still archived again from byte 0.
#![cfg(unix)]

use std::collections::BTreeMap;
use std::io::Write;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};

use vtop_cli::testkit::file_config;
use vtop_cli::Engine;
use vtop_core::config::{StreamsConfig, VtopConfig};
use vtop_core::state_machine::BatchState;
use vtop_core::types::{ProgressMarker, SourceType};

fn config(dir: &Path) -> VtopConfig {
    let pattern = dir.join("spool").join("app.log*");
    let mut cfg = file_config(
        dir.join("work").to_str().unwrap(),
        &format!("sqlite://{}", dir.join("state.db").display()),
        vec![pattern.to_string_lossy().into_owned()],
        "localfs",
    );
    cfg.upload.local_path = Some(dir.join("store").to_string_lossy().into_owned());
    cfg
}

/// Append `count` lines, numbered from `first`, to `path`.
fn write_lines(path: &Path, first: usize, count: usize) {
    let mut f = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .unwrap();
    for i in first..first + count {
        writeln!(f, "line-{i:06}").unwrap();
    }
}

/// Process the file source until a pass seals nothing, each batch
/// committed.
async fn archive_all(engine: &mut Engine) {
    for _ in 0..20 {
        let outcomes = engine.process_once(SourceType::File).await.unwrap();
        if outcomes.is_empty() {
            return;
        }
        for outcome in &outcomes {
            assert!(
                outcome.committed,
                "batch {} ended {:?}",
                outcome.batch_id, outcome.final_state
            );
        }
    }
    panic!("the file source did not go quiet in 20 passes");
}

/// Committed ranges per path: (inode, start, end).
type Ranges = BTreeMap<String, Vec<(Option<u64>, u64, u64)>>;

/// The committed ranges in the ledger, per path: (inode, start, end).
async fn committed_ranges(engine: &Engine) -> Ranges {
    let mut out: Ranges = BTreeMap::new();
    for row in engine.store.list_batches().await.unwrap() {
        if row.state != BatchState::SourceCommitted {
            continue;
        }
        let (
            ProgressMarker::File {
                path,
                inode,
                start_byte,
                ..
            },
            ProgressMarker::File { end_byte, .. },
        ) = (&row.progress_start, &row.progress_end)
        else {
            panic!("a file batch carries file markers: {row:?}");
        };
        out.entry(path.clone())
            .or_default()
            .push((*inode, *start_byte, *end_byte));
    }
    for ranges in out.values_mut() {
        ranges.sort_by_key(|&(_, start, end)| (start, end));
    }
    out
}

/// Whether `ranges` (sorted) cover `[0, len)` with no gap and nothing past
/// `len`; with `exact`, also with no overlap.
fn covers(ranges: &[(u64, u64)], len: u64, exact: bool) -> Result<(), String> {
    let mut at = 0;
    for &(start, end) in ranges {
        if start > at {
            return Err(format!("a hole [{at}, {start}) in {ranges:?}"));
        }
        if exact && start < at {
            return Err(format!("[{start}, {at}) archived twice in {ranges:?}"));
        }
        if end > len {
            return Err(format!(
                "[{start}, {end}) extends past the file's length {len} in {ranges:?}"
            ));
        }
        at = at.max(end);
    }
    if at < len {
        return Err(format!("[{at}, {len}) never archived in {ranges:?}"));
    }
    Ok(())
}

fn inode(path: &Path) -> u64 {
    std::fs::metadata(path).unwrap().ino()
}

fn name(path: &Path) -> String {
    path.to_string_lossy().into_owned()
}

#[tokio::test]
async fn a_file_rotated_by_rename_while_the_engine_is_stopped_is_not_archived_again() {
    let dir = tempfile::tempdir().unwrap();
    let spool = dir.path().join("spool");
    std::fs::create_dir(&spool).unwrap();
    let log: PathBuf = spool.join("app.log");
    let (log1, log2) = (spool.join("app.log.1"), spool.join("app.log.2"));
    write_lines(&log, 0, 50);
    {
        let mut engine = Engine::new(config(dir.path()), StreamsConfig { streams: vec![] })
            .await
            .unwrap();
        archive_all(&mut engine).await;
    }
    let archived = std::fs::metadata(&log).unwrap().len();

    // While the engine is stopped: lines after the last commit, then two
    // rename rotations with lines written after each.
    write_lines(&log, 50, 10);
    std::fs::rename(&log, &log1).unwrap();
    write_lines(&log, 60, 20);
    std::fs::rename(&log, &log2).unwrap();
    write_lines(&log, 80, 5);

    let mut engine = Engine::new(config(dir.path()), StreamsConfig { streams: vec![] })
        .await
        .unwrap();
    engine.recover().await.unwrap();
    archive_all(&mut engine).await;

    let ranges = committed_ranges(&engine).await;
    // Each file, by inode, over every path it was archived under.
    for file in [&log, &log1, &log2] {
        let ino = inode(file);
        let of_file: Vec<(u64, u64)> = {
            let mut all: Vec<(u64, u64)> = ranges
                .values()
                .flatten()
                .filter(|&&(inode, _, _)| inode == Some(ino))
                .map(|&(_, start, end)| (start, end))
                .collect();
            all.sort();
            all
        };
        let len = std::fs::metadata(file).unwrap().len();
        if let Err(why) = covers(&of_file, len, true) {
            panic!("{}: {why}; ledger: {ranges:?}", file.display());
        }
    }
    let starts: Vec<u64> = ranges[&name(&log1)]
        .iter()
        .map(|&(_, start, _)| start)
        .collect();
    assert_eq!(
        starts.first(),
        Some(&archived),
        "app.log.1 resumes where app.log's archive ended ({archived}), not at byte 0: {ranges:?}"
    );
}

/// The ranges in `ranges` under `path` of the file `of`, sorted.
fn ranges_of(ranges: &Ranges, path: &Path, of: u64) -> Vec<(u64, u64)> {
    let mut out: Vec<(u64, u64)> = ranges
        .get(&name(path))
        .into_iter()
        .flatten()
        .filter(|&&(inode, _, _)| inode == Some(of))
        .map(|&(_, start, end)| (start, end))
        .collect();
    out.sort();
    out
}

#[tokio::test]
async fn a_file_copied_and_truncated_while_the_engine_is_stopped_is_not_archived_again() {
    let dir = tempfile::tempdir().unwrap();
    let spool = dir.path().join("spool");
    std::fs::create_dir(&spool).unwrap();
    let log: PathBuf = spool.join("app.log");
    let (log1, log2) = (spool.join("app.log.1"), spool.join("app.log.2"));
    write_lines(&log, 0, 50);
    let first = inode(&log);
    let before = {
        let mut engine = Engine::new(config(dir.path()), StreamsConfig { streams: vec![] })
            .await
            .unwrap();
        archive_all(&mut engine).await;
        committed_ranges(&engine).await
    };
    let archived = std::fs::metadata(&log).unwrap().len();

    let truncate = |path: &Path| {
        std::fs::OpenOptions::new()
            .write(true)
            .open(path)
            .unwrap()
            .set_len(0)
            .unwrap();
    };
    // While the engine is stopped: lines after the last commit, then two
    // `copytruncate` rotations with lines written after each.
    write_lines(&log, 50, 10);
    std::fs::copy(&log, &log1).unwrap();
    truncate(&log);
    write_lines(&log, 60, 20);
    std::fs::copy(&log, &log2).unwrap();
    truncate(&log);
    write_lines(&log, 80, 5);

    let mut engine = Engine::new(config(dir.path()), StreamsConfig { streams: vec![] })
        .await
        .unwrap();
    engine.recover().await.unwrap();
    archive_all(&mut engine).await;
    let after = committed_ranges(&engine).await;

    // `app.log.1` is a copy of the first content: its first `archived`
    // bytes were archived under `app.log` before the stop, and every byte
    // below that hashes to the digest that row recorded, so it resumes
    // there. Together the two tile it with no overlap: each line once.
    let copy = ranges_of(&after, &log1, inode(&log1));
    assert_eq!(
        copy.first().map(|&(start, _)| start),
        Some(archived),
        "app.log.1 resumes where app.log's archive of the same bytes ended ({archived}), \
         not at byte 0: {after:?}"
    );
    let mut whole = ranges_of(&before, &log, first);
    whole.extend(&copy);
    whole.sort();
    if let Err(why) = covers(&whole, std::fs::metadata(&log1).unwrap().len(), true) {
        panic!("app.log.1: {why}; before the stop: {before:?}; after: {after:?}");
    }
    // `app.log.2` holds only lines written after the stop, shorter than
    // anything archived: nothing proves it, and it is read from byte 0.
    let second = ranges_of(&after, &log2, inode(&log2));
    if let Err(why) = covers(&second, std::fs::metadata(&log2).unwrap().len(), true) {
        panic!("app.log.2: {why}; ledger: {after:?}");
    }
    // The truncated original, at the same inode, is read from byte 0: the
    // ranges committed since the stop tile its third content.
    let mut third: Vec<(u64, u64)> = ranges_of(&after, &log, first)
        .into_iter()
        .filter(|range| !ranges_of(&before, &log, first).contains(range))
        .collect();
    third.sort();
    if let Err(why) = covers(&third, std::fs::metadata(&log).unwrap().len(), true) {
        panic!("app.log: {why}; before the stop: {before:?}; after: {after:?}");
    }
}

/// The bytes in committed batches, a range once for each batch.
async fn bytes_archived(dir: &Path, whole_file: bool) -> u64 {
    let mut cfg = config(dir);
    cfg.sources.file.as_mut().unwrap().whole_file = whole_file;
    let mut engine = Engine::new(cfg, StreamsConfig { streams: vec![] })
        .await
        .unwrap();
    engine.recover().await.unwrap();
    archive_all(&mut engine).await;
    let ranges = committed_ranges(&engine).await;
    let lengths = ranges.values().flatten().map(|(_, start, end)| end - start);
    lengths.sum()
}

/// Copies with nothing left to read get no row of their own. Two rotations by
/// `copytruncate`, the first copy renamed at the second, and three starts
/// after each: every line is archived once. The second start archived the
/// copies again, once the original had a row of its new content.
#[tokio::test]
async fn a_copy_with_nothing_unread_is_archived_once_over_several_starts() {
    for whole_file in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let spool = dir.path().join("spool");
        std::fs::create_dir(&spool).unwrap();
        let log = |suffix: &str| spool.join(format!("app.log{suffix}"));
        let mut written = 0;
        // Longer than a page, shorter, and longer again.
        for (rotation, lines) in [600, 30, 700].into_iter().enumerate() {
            if rotation > 0 {
                let _ = std::fs::rename(log(".1"), log(".2"));
                std::fs::copy(log(""), log(".1")).unwrap();
                let original = std::fs::OpenOptions::new().write(true).open(log(""));
                original.unwrap().set_len(0).unwrap();
            }
            write_lines(&log(""), rotation * 1_000, lines);
            written += std::fs::metadata(log("")).unwrap().len();
            for start in 1..=3 {
                assert_eq!(
                    bytes_archived(dir.path(), whole_file).await,
                    written,
                    "whole files: {whole_file}, {rotation} rotation(s), start {start}"
                );
            }
        }
        assert!(log(".2").exists(), "two copies are left");
    }
}

/// Every file's committed ranges, matched by inode across every path it was
/// archived under, tile it from byte 0 to its end, with no overlap when
/// `exact`.
fn assert_tiled(files: &[&PathBuf], ranges: &Ranges) {
    for file in files {
        let ino = inode(file);
        let mut of_file: Vec<(u64, u64)> = ranges
            .values()
            .flatten()
            .filter(|&&(inode, _, _)| inode == Some(ino))
            .map(|&(_, start, end)| (start, end))
            .collect();
        of_file.sort();
        let len = std::fs::metadata(file).unwrap().len();
        if let Err(why) = covers(&of_file, len, true) {
            panic!("{}: {why}; ledger: {ranges:?}", file.display());
        }
    }
}

/// The first committed range of the file `of` under `path`.
fn first_start(ranges: &Ranges, path: &Path, of: u64) -> Option<u64> {
    ranges
        .get(&name(path))
        .into_iter()
        .flatten()
        .filter(|&&(inode, _, _)| inode == Some(of))
        .map(|&(_, start, _)| start)
        .min()
}

#[tokio::test]
async fn a_file_rotated_by_rename_while_the_engine_runs_is_not_archived_again() {
    let dir = tempfile::tempdir().unwrap();
    let spool = dir.path().join("spool");
    std::fs::create_dir(&spool).unwrap();
    let log: PathBuf = spool.join("app.log");
    let (log1, log2) = (spool.join("app.log.1"), spool.join("app.log.2"));
    let mut engine = Engine::new(config(dir.path()), StreamsConfig { streams: vec![] })
        .await
        .unwrap();
    write_lines(&log, 0, 50);
    archive_all(&mut engine).await;
    let first = inode(&log);
    let archived_first = std::fs::metadata(&log).unwrap().len();

    // While the engine runs: lines after the last commit, a rename with
    // lines written after it, archived; then the same again as a
    // logrotate shift, where `app.log.1` already has a cursor.
    write_lines(&log, 50, 10);
    std::fs::rename(&log, &log1).unwrap();
    write_lines(&log, 60, 20);
    archive_all(&mut engine).await;
    let second = inode(&log);
    let archived_second = std::fs::metadata(&log).unwrap().len();
    write_lines(&log, 80, 7);
    std::fs::rename(&log1, &log2).unwrap();
    std::fs::rename(&log, &log1).unwrap();
    write_lines(&log, 87, 5);
    archive_all(&mut engine).await;

    let ranges = committed_ranges(&engine).await;
    assert_tiled(&[&log, &log1, &log2], &ranges);
    assert_eq!(
        first_start(&ranges, &log1, first),
        Some(archived_first),
        "the first file resumed as app.log.1 where app.log's archive of it ended \
         ({archived_first}), not at byte 0: {ranges:?}"
    );
    assert_eq!(
        first_start(&ranges, &log1, second),
        Some(archived_second),
        "the second file resumed as app.log.1 where app.log's archive of it ended \
         ({archived_second}), not at byte 0: {ranges:?}"
    );
}

#[tokio::test]
async fn a_file_copied_and_truncated_while_the_engine_runs_is_archived_again_never_lost() {
    let dir = tempfile::tempdir().unwrap();
    let spool = dir.path().join("spool");
    std::fs::create_dir(&spool).unwrap();
    let log: PathBuf = spool.join("app.log");
    let (log1, log2) = (spool.join("app.log.1"), spool.join("app.log.2"));
    let mut engine = Engine::new(config(dir.path()), StreamsConfig { streams: vec![] })
        .await
        .unwrap();
    write_lines(&log, 0, 50);
    archive_all(&mut engine).await;

    let truncate = |path: &Path| {
        std::fs::OpenOptions::new()
            .write(true)
            .open(path)
            .unwrap()
            .set_len(0)
            .unwrap();
    };
    write_lines(&log, 50, 10);
    std::fs::copy(&log, &log1).unwrap();
    truncate(&log);
    write_lines(&log, 60, 20);
    archive_all(&mut engine).await;
    write_lines(&log, 80, 7);
    std::fs::copy(&log, &log2).unwrap();
    truncate(&log);
    write_lines(&log, 87, 5);
    archive_all(&mut engine).await;

    let ranges = committed_ranges(&engine).await;
    // The copies: nothing proves them, so each is archived from byte 0 to
    // its end - what app.log had archived of it, a second time.
    for copy in [&log1, &log2] {
        let ino = inode(copy);
        let of_copy: Vec<(u64, u64)> = ranges
            .get(&name(copy))
            .into_iter()
            .flatten()
            .filter(|&&(inode, _, _)| inode == Some(ino))
            .map(|&(_, start, end)| (start, end))
            .collect();
        if let Err(why) = covers(&of_copy, std::fs::metadata(copy).unwrap().len(), false) {
            panic!("{}: {why}; ledger: {ranges:?}", copy.display());
        }
        assert_eq!(of_copy.first().map(|&(start, _)| start), Some(0));
    }
    // The file at the path holds its third content, read from byte 0.
    let len = std::fs::metadata(&log).unwrap().len();
    assert!(
        ranges[&name(&log)]
            .iter()
            .any(|&(_, start, end)| start == 0 && end == len),
        "app.log's new content [0, {len}) is archived: {ranges:?}"
    );
}
