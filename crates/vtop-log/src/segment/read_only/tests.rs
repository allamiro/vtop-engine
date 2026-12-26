//! Safety: what is reported of a log is what its files hold. An offset is
//! either a record, proved by its checksum, or named as not read; and nothing
//! is written.

use super::*;
use crate::retention_intent::RetainedSegment;
use crate::segment::write_atomic;
use crate::truncate_intent::ReplacementTail;
use crate::{
    Durability, KeyRange, RangeLineage, SegmentConfig, SegmentConfigV2, SegmentDescriptor,
    SegmentDescriptorV2, SegmentSet,
};
use std::fs;
use std::io::Write;
use tempfile::TempDir;

const RANGE: Uuid = Uuid::from_u128(0xC1);
/// Records in each sealed segment.
const PER_SEGMENT: u64 = 4;

/// Each of a producer of its own, so that a log can start at any of them.
fn record(offset: u64) -> LogRecord {
    LogRecord {
        producer_id: Uuid::from_u128(0xB100 + u128::from(offset)),
        producer_epoch: 0,
        sequence: 0,
        timestamp_millis: 1_000 + offset as i64,
        attributes: 0,
        key: b"key".to_vec(),
        value: format!("value-{offset}").into_bytes(),
    }
}

fn lineage(range_id: Uuid) -> RangeLineage {
    RangeLineage {
        range_id,
        generation: 0,
        key_range: KeyRange::full(),
        parents: Vec::new(),
    }
}

fn descriptor(range_id: Uuid, segment: u128, base_offset: u64) -> SegmentDescriptor {
    SegmentDescriptor {
        segment_id: Uuid::from_u128(segment),
        topic: "events.v1".to_owned(),
        topic_epoch: 1,
        lineage: lineage(range_id),
        base_offset,
    }
}

fn config() -> SegmentConfig {
    SegmentConfig {
        max_segment_records: PER_SEGMENT,
        index_stride: 2,
        ..SegmentConfig::default()
    }
}

/// A log of the records `base..end`, in segments of [`PER_SEGMENT`].
fn a_log(v2: bool, base: u64, end: u64) -> TempDir {
    let dir = tempfile::tempdir().unwrap();
    let env = Env::real();
    let mut log = if v2 {
        let v2 = SegmentDescriptorV2 {
            segment_id: Uuid::from_u128(0xE1),
            topic: "events.v1".to_owned(),
            topic_epoch: 1,
            lineage: lineage(RANGE),
            base_offset: base,
            segment_generation: 0,
            creation_node_id: Uuid::from_u128(0xA1),
            creation_fencing_epoch: 1,
        };
        let config = SegmentConfigV2 {
            max_segment_records: PER_SEGMENT,
            index_stride: 2,
            ..SegmentConfigV2::default()
        };
        SegmentSet::create_v2_in(&env, dir.path(), v2, config).unwrap()
    } else {
        let v1 = descriptor(RANGE, 0xE1, base);
        SegmentSet::create_in(&env, dir.path(), v1, config()).unwrap()
    };
    for offset in base..end {
        log.append_group_minting(&[record(offset)], Durability::Fsync)
            .unwrap();
    }
    dir
}

fn in_both_formats(check: impl Fn(bool)) {
    check(false);
    check(true);
}

/// What one reading gave.
#[derive(Debug, Default, PartialEq, Eq)]
struct Read {
    records: Vec<u64>,
    not_read: Vec<(u64, Option<u64>)>,
    problems: Vec<String>,
    behind: Option<BehindTheCommit>,
    end: u64,
}

fn read_from(dir: &TempDir, from: u64) -> Read {
    let before = contents(dir);
    let log = LogOnDisk::find(&Env::real().read_only(), dir.path()).unwrap();
    let mut read = Read {
        problems: log.problems().iter().map(|p| p.what.clone()).collect(),
        ..Read::default()
    };
    let mut reader = log.read(from);
    let mut at = from.max(log.start());
    for item in reader.by_ref() {
        match item {
            LogItem::Record {
                offset, record: r, ..
            } => {
                assert_eq!(offset, at, "an offset was passed over in silence");
                assert_eq!(r, record(offset));
                read.records.push(offset);
                at += 1;
            }
            LogItem::NotRead { from, to } => {
                assert_eq!(from, at, "an offset was passed over in silence");
                read.not_read.push((from, to));
                at = to.unwrap_or(at);
            }
        }
    }
    read.problems
        .extend(reader.take_problems().into_iter().map(|p| p.what));
    read.behind = reader.behind_the_commit();
    read.end = reader.at();
    assert_eq!(contents(dir), before, "something was written");
    read
}

fn read(dir: &TempDir) -> Read {
    read_from(dir, 0)
}

fn contents(dir: &TempDir) -> Vec<(PathBuf, Vec<u8>)> {
    let mut files: Vec<_> = fs::read_dir(dir.path())
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .map(|path| (path.clone(), fs::read(&path).unwrap()))
        .collect();
    files.sort();
    files
}

fn whole(records: std::ops::Range<u64>) -> Read {
    Read {
        end: records.end,
        records: records.collect(),
        ..Read::default()
    }
}

fn file(dir: &TempDir, base: u64, extension: &str) -> PathBuf {
    let stem = crate::segment_stem(base);
    dir.path().join(format!("{stem}.{extension}"))
}

/// Where the frame of `offset` starts in the segment that begins at `base`.
fn frame_start(path: &Path, offset_in_file: u64) -> usize {
    let mut file = Env::real().storage.open(path, OpenMode::Read).unwrap();
    let (header, header_len) = read_header_with_path(file.as_mut(), path).unwrap();
    let mut position = header_len;
    file.seek(SeekFrom::Start(position)).unwrap();
    for _ in 0..offset_in_file {
        let mut reader = &mut file;
        let Ok(FrameRead::Complete(frame)) = read_frame_any(
            header.format_version(),
            &mut reader,
            position,
            u32::MAX >> 8,
        ) else {
            panic!("no frame at {position}");
        };
        position += frame.encoded_len as u64;
    }
    position as usize
}

fn flip(path: &Path, at: usize) {
    let mut bytes = fs::read(path).unwrap();
    bytes[at] ^= 0xFF;
    fs::write(path, bytes).unwrap();
}

#[test]
fn a_whole_log_is_read_from_any_offset() {
    in_both_formats(|v2| {
        let dir = a_log(v2, 0, 10);
        assert_eq!(read(&dir), whole(0..10));
        for from in 0..10 {
            assert_eq!(
                read_from(&dir, from).records,
                (from..10).collect::<Vec<_>>()
            );
        }
        let later = a_log(v2, 7, 10);
        assert_eq!(read(&later), whole(7..10));
        let empty = a_log(v2, 5, 5);
        assert_eq!(read(&empty), whole(5..5));
    });
}

/// A torn tail and whole records behind the commit boundary are not part of
/// the log, and are named.
#[test]
fn what_is_behind_the_commit_boundary_is_counted_apart() {
    in_both_formats(|v2| {
        let dir = a_log(v2, 0, 7);
        let active = file(&dir, PER_SEGMENT, "active");
        let committed = file(&dir, PER_SEGMENT, "commit");
        let boundary = fs::read(&committed).unwrap();
        let env = Env::real();
        let mut log = SegmentSet::open_in(&env, dir.path()).unwrap().unwrap();
        log.append_group_minting(&[record(7)], Durability::Fsync)
            .unwrap();
        drop(log);
        fs::write(&committed, boundary).unwrap();
        fs::OpenOptions::new()
            .append(true)
            .open(&active)
            .unwrap()
            .write_all(b"VTOPREC")
            .unwrap();
        let expected = Read {
            behind: Some(BehindTheCommit {
                from: 7,
                records: 1,
                torn_bytes: 7,
            }),
            ..whole(0..7)
        };
        assert_eq!(read(&dir), expected);
    });
}

/// One damaged record costs one record, wherever its length still leads to
/// the next one.
#[test]
fn a_damaged_record_is_named_and_the_next_ones_are_read() {
    in_both_formats(|v2| {
        for (base, extension) in [(0, "segment"), (PER_SEGMENT, "active")] {
            let dir = a_log(v2, 0, 7);
            let path = file(&dir, base, extension);
            flip(&path, frame_start(&path, 2) - 40);
            let read = read(&dir);
            let bad = base + 1;
            assert_eq!(read.not_read, [(bad, Some(bad + 1))], "{extension}");
            assert_eq!(read.records.len(), 6, "{extension}");
            assert_eq!(read.end, 7);
            assert_eq!(read.problems.len(), 1, "{:?}", read.problems);
        }
    });
}

/// The last record of a sealed segment is damaged: the next segment is read.
#[test]
fn a_damaged_last_record_of_a_segment_does_not_hide_the_next_segment() {
    in_both_formats(|v2| {
        let dir = a_log(v2, 0, 7);
        let path = file(&dir, 0, "segment");
        flip(&path, fs::read(&path).unwrap().len() - 1);
        let read = read(&dir);
        assert_eq!(read.not_read, [(3, Some(4))]);
        assert_eq!(read.records, [0, 1, 2, 4, 5, 6]);
    });
}

/// The length of a frame is damaged, so it does not lead on. A sealed segment
/// has an index that does; in an unsealed one the rest is not read.
#[test]
fn a_damaged_length_costs_what_the_index_does_not_name() {
    in_both_formats(|v2| {
        let dir = a_log(v2, 0, 7);
        let path = file(&dir, 0, "segment");
        flip(&path, frame_start(&path, 1) + 9);
        let sealed = read(&dir);
        assert_eq!(sealed.not_read, [(1, Some(2))]);
        assert_eq!(sealed.records, [0, 2, 3, 4, 5, 6]);

        fs::remove_file(file(&dir, 0, "index")).unwrap();
        let without_index = read(&dir);
        assert_eq!(without_index.not_read, [(1, Some(4))]);
        assert_eq!(without_index.records, [0, 4, 5, 6]);

        let dir = a_log(v2, 0, 7);
        let path = file(&dir, PER_SEGMENT, "active");
        flip(&path, frame_start(&path, 1) + 9);
        let unsealed = read(&dir);
        assert_eq!(unsealed.not_read, [(5, Some(7))]);
        assert_eq!(unsealed.records, [0, 1, 2, 3, 4]);
        assert_eq!(unsealed.end, 7);
    });
}

/// Without its commit boundary nothing says how far a log went.
#[test]
fn a_log_without_its_commit_boundary_has_no_known_end() {
    in_both_formats(|v2| {
        let dir = a_log(v2, 0, 7);
        fs::remove_file(file(&dir, PER_SEGMENT, "commit")).unwrap();
        let read = read(&dir);
        assert_eq!(read.records, (0..7).collect::<Vec<_>>());
        assert_eq!(read.not_read, [(7, None)]);
        assert_eq!(read.problems.len(), 1, "{:?}", read.problems);
    });
}

/// The file is shorter than its commit boundary says: committed records are
/// gone from it.
#[test]
fn records_missing_below_the_commit_boundary_are_named() {
    in_both_formats(|v2| {
        let dir = a_log(v2, 0, 7);
        let path = file(&dir, PER_SEGMENT, "active");
        let bytes = fs::read(&path).unwrap();
        fs::write(&path, &bytes[..frame_start(&path, 1)]).unwrap();
        let read = read(&dir);
        assert_eq!(read.records, [0, 1, 2, 3, 4]);
        assert_eq!(read.not_read, [(5, Some(7))]);
    });
}

#[test]
fn a_missing_file_is_a_hole_and_not_the_end() {
    in_both_formats(|v2| {
        let dir = a_log(v2, 0, 11);
        fs::remove_file(file(&dir, PER_SEGMENT, "segment")).unwrap();
        let hole = read(&dir);
        assert_eq!(hole.not_read, [(4, Some(8))]);
        assert_eq!(hole.records, [0, 1, 2, 3, 8, 9, 10]);
        assert_eq!(hole.problems.len(), 1, "{:?}", hole.problems);

        // The newest file is the one that is gone, or its header cannot be
        // read.
        for gone in [true, false] {
            let dir = a_log(v2, 0, 7);
            let newest = file(&dir, PER_SEGMENT, "active");
            if gone {
                fs::remove_file(newest).unwrap();
            } else {
                flip(&newest, 20);
            }
            let read = read(&dir);
            assert_eq!(read.records, [0, 1, 2, 3]);
            assert_eq!(read.not_read, [(4, None)], "{:?}", read.problems);
            assert!(!read.problems.is_empty());
        }
    });
}

/// Each record is whole, and they are not the ones that were sealed.
#[test]
fn a_segment_that_is_not_the_one_its_manifest_describes_is_said() {
    in_both_formats(|v2| {
        let dir = a_log(v2, 0, 7);
        let path = file(&dir, 0, "segment");
        let bytes = fs::read(&path).unwrap();
        fs::write(&path, &bytes[..frame_start(&path, 3)]).unwrap();
        let read = read(&dir);
        assert_eq!(read.not_read, [(3, Some(4))]);
        assert_eq!(read.problems.len(), 1, "{:?}", read.problems);

        let dir = a_log(v2, 0, 7);
        let manifest = file(&dir, 0, "manifest.json");
        let text = fs::read_to_string(&manifest).unwrap();
        let root = if v2 { "chunk_tree_root" } else { "blake3_root" };
        let at = text.find(root).unwrap() + root.len() + 3;
        let other = if &text[at..=at] == "0" { "1" } else { "0" };
        fs::write(
            &manifest,
            format!("{}{other}{}", &text[..at], &text[at + 1..]),
        )
        .unwrap();
        let read = self::read(&dir);
        assert_eq!(read.records.len(), 7);
        assert_eq!(read.problems.len(), 1, "{:?}", read.problems);
    });
}

/// Two files for the same offsets: one is read, and the other is named.
#[test]
fn an_offset_is_given_once() {
    let dir = a_log(false, 0, 7);
    let other = a_log(false, 2, 5);
    for extension in ["active", "commit"] {
        fs::copy(file(&other, 2, extension), file(&dir, 2, extension)).unwrap();
    }
    let read = read(&dir);
    assert_eq!(read.records, (0..7).collect::<Vec<_>>());
    assert!(
        read.problems.iter().any(|what| what.contains("again")),
        "{:?}",
        read.problems
    );
}

#[test]
fn a_file_of_another_range_is_not_read() {
    let dir = a_log(false, 0, 7);
    let env = Env::real();
    let path = dir.path().join("range-copy.active");
    let other = descriptor(Uuid::from_u128(0xC2), 0xE9, 0);
    drop(crate::ActiveSegment::create_in(&env, &path, other, config()).unwrap());
    let read = read(&dir);
    assert_eq!(read.records, (0..7).collect::<Vec<_>>());
    assert!(
        read.problems[0].contains("another range"),
        "{:?}",
        read.problems
    );
}

/// What a crash in the middle of a cut or of retention leaves is shown, and
/// not finished.
#[test]
fn unfinished_work_is_shown_and_left() {
    let dir = a_log(false, 0, 11);
    let env = Env::real();
    let cut = TruncateIntent {
        target_offset: 8,
        replacement: ReplacementTail::V1 {
            descriptor: descriptor(RANGE, 0xEA, 8),
            config: config(),
        },
        doomed: vec![crate::truncate_intent::DoomedSegment {
            segment_id: Uuid::from_u128(0xE2),
            base_offset: 8,
        }],
        inherited: crate::producer_snapshot::ProducerSnapshot::default(),
    };
    let marker = dir.path().join(TRUNCATE_INTENT_FILE);
    write_atomic(&env, &marker, &cut.encode().unwrap()).unwrap();
    let log = LogOnDisk::find(&env.read_only(), dir.path()).unwrap();
    assert_eq!(log.unfinished_cut(), Some(8));
    assert_eq!(read(&dir).records, (0..11).collect::<Vec<_>>());
    fs::write(&marker, b"torn").unwrap();
    assert_eq!(read(&dir).problems.len(), 1);
    fs::remove_file(&marker).unwrap();

    let retention = RetentionIntent {
        new_base: 4,
        doomed: vec![RetainedSegment {
            segment_id: Uuid::from_u128(0xE1),
            base_offset: 0,
        }],
    };
    let marker = dir.path().join(RETENTION_INTENT_FILE);
    write_atomic(&env, &marker, &retention.encode().unwrap()).unwrap();
    fs::remove_file(file(&dir, 0, "manifest.json")).unwrap();
    let log = LogOnDisk::find(&env.read_only(), dir.path()).unwrap();
    assert_eq!((log.unfinished_retention(), log.start()), (Some(4), 4));
    assert_eq!(read(&dir), whole(4..11));
}

/// A storage for reading refuses all that would change a file, and does not
/// ask the one behind it.
#[test]
fn a_storage_for_reading_refuses_every_change() {
    let dir = a_log(false, 0, 3);
    let before = contents(&dir);
    let env = Env::real().read_only();
    let active = file(&dir, 0, "active");
    let other = dir.path().join("other");
    for mode in [
        OpenMode::ReadWrite,
        OpenMode::CreateNew,
        OpenMode::CreateAppend,
    ] {
        assert!(env.storage.open(&active, mode).is_err(), "{mode:?}");
        assert!(env.storage.open(&other, mode).is_err(), "{mode:?}");
    }
    assert!(env.storage.rename(&active, &other).is_err());
    assert!(env.storage.remove_file(&active).is_err());
    assert!(env.storage.sync_dir(dir.path()).is_err());
    let mut file = env.storage.open(&active, OpenMode::Read).unwrap();
    assert!(file.write(b"x").is_err());
    assert!(file.set_len(0).is_err());
    assert!(file.sync_data().is_err());
    drop(file);
    // An open that would mend something fails instead.
    let _ = SegmentSet::open_in(&env, dir.path());
    assert_eq!(contents(&dir), before);
}
