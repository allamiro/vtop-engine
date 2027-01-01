//! Scratch review tests, not for main.
#![allow(dead_code)]
use std::collections::BTreeSet;
use std::io::{ErrorKind, Write as _};
use std::path::Path;
use uuid::Uuid;
use vtop_log::env::{Env, OpenMode};
use vtop_log::sim::{FaultPlan, SimDiskState, SimStorage};
use vtop_log::{
    ActiveSegment, Durability, LogRecord, RangeLineage, RetentionPolicy, SegmentConfig,
    SegmentConfigV2, SegmentDescriptor, SegmentDescriptorV2, SegmentSet, StartupCatalog,
    VtopLogResult,
};

const SEED: u64 = 0x5eed_0270;
const ROOT: &str = "/log";
/// Three sealed segments of three records, and a tail with one.
const RECORDS: u64 = 10;
const A_SEGMENT: u64 = 3;
const RETENTION_MARKER: &str = "/log/range.retention-intent";

#[derive(Clone, Copy, Debug)]
enum Format {
    V1,
    V2,
}

const FORMATS: [Format; 2] = [Format::V1, Format::V2];

fn record(sequence: u64) -> LogRecord {
    LogRecord {
        producer_id: Uuid::from_u128(400),
        producer_epoch: 0,
        sequence,
        timestamp_millis: 1_700_000_000_000 + sequence as i64,
        attributes: 0,
        key: b"key".to_vec(),
        value: format!("value-{sequence:04}").into_bytes(),
    }
}

fn append(set: &mut SegmentSet, sequence: u64) -> VtopLogResult<()> {
    let successor = Uuid::from_u128(1_000 + u128::from(sequence));
    set.append_group(&[record(sequence)], Durability::Fsync, successor)
        .map(drop)
}

/// A disk with a range whose first segment has the old name.
fn old_range(format: Format) -> (SimStorage, Env, SimDiskState) {
    let sim = SimStorage::new();
    sim.create_dir_all(Path::new(ROOT));
    let env = sim.env(SEED);
    let path = Path::new(ROOT).join("range.active");
    let lineage = RangeLineage::root(Uuid::from_u128(100));
    let first = match format {
        Format::V1 => ActiveSegment::create_in(
            &env,
            path,
            SegmentDescriptor {
                segment_id: Uuid::from_u128(1),
                topic: "events.v1".to_owned(),
                topic_epoch: 7,
                lineage,
                base_offset: 0,
            },
            SegmentConfig {
                max_segment_records: A_SEGMENT,
                ..SegmentConfig::default()
            },
        ),
        Format::V2 => ActiveSegment::create_v2_in(
            &env,
            path,
            SegmentDescriptorV2 {
                segment_id: Uuid::from_u128(1),
                topic: "events.v1".to_owned(),
                topic_epoch: 7,
                lineage,
                base_offset: 0,
                segment_generation: 3,
                creation_node_id: Uuid::from_u128(500),
                creation_fencing_epoch: 5,
            },
            SegmentConfigV2 {
                max_segment_records: A_SEGMENT,
                ..SegmentConfigV2::default()
            },
        ),
    };
    let mut set = SegmentSet::from(first.unwrap());
    for sequence in 0..RECORDS {
        append(&mut set, sequence).unwrap();
    }
    assert_eq!(set.sealed().len() as u64, RECORDS / A_SEGMENT, "{format:?}");
    drop(set);
    assert!(old_names(&env).contains("range.segment"), "{format:?}");
    let disk = sim.snapshot();
    (sim, env, disk)
}

fn open(env: &Env) -> VtopLogResult<SegmentSet> {
    SegmentSet::open_in(env, ROOT).map(|set| set.expect("the range disappeared"))
}

/// The files of a segment with the old name. The markers begin like them.
fn old_names(env: &Env) -> BTreeSet<String> {
    let entries = env.storage.read_dir(Path::new(ROOT)).unwrap();
    entries
        .iter()
        .map(|entry| entry.path.file_name().unwrap().to_str().unwrap().to_owned())
        .filter(|name| name.starts_with("range.") && !name.ends_with("-intent"))
        .collect()
}

/// Reclaim the sealed segments that end at `floor` or below.
fn retain(set: &mut SegmentSet, floor: u64) -> VtopLogResult<usize> {
    let policy = RetentionPolicy { max_total_bytes: 1 };
    set.retain(&policy, floor)
        .map(|outcome| outcome.segments_removed)
}

/// The range opens as one of `expected` (its first offset and its next one),
/// takes a record, and opens again with all of them. Which one it was.
fn assert_goes_on(env: &Env, expected: &[(u64, u64)], context: &str) -> (u64, u64) {
    let mut set =
        open(env).unwrap_or_else(|error| panic!("the range must open ({context}): {error}"));
    let found = (set.base_offset(), set.next_offset());
    assert!(expected.contains(&found), "{found:?} ({context})");
    let (base, next) = found;
    append(&mut set, next).unwrap_or_else(|error| panic!("{error} ({context})"));
    drop(set);
    let mut set = open(env).unwrap_or_else(|error| panic!("{error} ({context})"));
    let batch = set
        .fetch_through(base, usize::MAX, usize::MAX, next + 1)
        .unwrap();
    let read: Vec<_> = batch.records.into_iter().map(|read| read.record).collect();
    let wanted: Vec<_> = (base..=next).map(record).collect();
    assert_eq!(read, wanted, "{context}");
    let catalog = StartupCatalog::discover_in(env, ROOT).unwrap();
    assert!(catalog.quarantined.is_empty(), "{context}");
    if base > 0 || next == 0 {
        assert_eq!(old_names(env), BTreeSet::new(), "{context}");
    }
    found
}


/// Another history for the same offsets: what a new leader sends after a cut.
fn other(sequence: u64) -> LogRecord {
    LogRecord {
        producer_id: Uuid::from_u128(401),
        value: format!("other-{sequence:04}").into_bytes(),
        ..record(sequence)
    }
}

fn append_other(set: &mut SegmentSet, sequence: u64) {
    let successor = Uuid::from_u128(5_000 + u128::from(sequence));
    set.append_group(&[other(sequence)], Durability::Fsync, successor)
        .unwrap();
}

fn read_all(set: &mut SegmentSet) -> Vec<(u64, String)> {
    let (base, next) = (set.base_offset(), set.next_offset());
    let batch = set.fetch_through(base, usize::MAX, usize::MAX, next).unwrap();
    (base..next)
        .zip(batch.records)
        .map(|(at, read)| (at, String::from_utf8(read.record.value).unwrap()))
        .collect()
}

fn listing(env: &Env) -> Vec<String> {
    let entries = env.storage.read_dir(Path::new(ROOT)).unwrap();
    let mut names: Vec<_> = entries
        .iter()
        .map(|entry| entry.path.file_name().unwrap().to_str().unwrap().to_owned())
        .collect();
    names.sort();
    names
}

/// With the sources of v0.13.1 and nothing put in by hand.
#[test]
fn release_cut_and_retention_bring_cut_records_back() {
    for format in FORMATS {
        let (_sim, env, _) = old_range(format);
        let mut set = open(&env).unwrap();
        set.truncate_to(0).unwrap();
        for sequence in 0..RECORDS {
            append_other(&mut set, sequence);
        }
        retain(&mut set, 3).unwrap();
        println!("RELEASE {format:?} before the restart {:?}", read_all(&mut set));
        drop(set);
        let mut set = open(&env).unwrap();
        println!("RELEASE {format:?} after the restart {:?}", read_all(&mut set));
        assert_eq!(read_all(&mut set)[0], (0, "value-0000".to_owned()));
    }
}

/// A cut without any retention: the range is refused.
#[test]
fn release_cut_alone_is_refused() {
    for format in FORMATS {
        let (_sim, env, _) = old_range(format);
        let mut set = open(&env).unwrap();
        set.truncate_to(0).unwrap();
        append_other(&mut set, 0);
        drop(set);
        println!("RELEASE {format:?} cut alone: {}", open(&env).err().unwrap());
    }
}

/// Back to v0.13.1 after the new code was stopped in the middle of a retention
/// of the first segment: part of the old files is gone, the marker is there.
#[test]
fn release_finishes_a_half_done_retention_of_the_new_code() {
    for format in FORMATS {
        let (sim, env, disk) = old_range(format);
        let marked = (0..)
            .find_map(|op| {
                sim.restore(&disk);
                sim.set_fault(FaultPlan::None);
                let mut set = open(&env).unwrap();
                sim.set_fault(FaultPlan::CrashBefore(sim.op_count() + op));
                retain(&mut set, 3).unwrap_err();
                drop(set);
                let state = sim.snapshot();
                state.files.contains_key(Path::new(RETENTION_MARKER)).then_some(state)
            })
            .unwrap();
        sim.set_fault(FaultPlan::None);
        sim.restore(&marked);
        println!("DOWNGRADE {format:?} nothing deleted: {:?}", open(&env).map(|s| s.base_offset()).map_err(|e| e.to_string()));
        let mut state = marked.clone();
        state.files.remove(Path::new("/log/range.segment")).unwrap();
        sim.restore(&state);
        let text = open(&env).err().unwrap().to_string();
        println!("DOWNGRADE {format:?} range.segment deleted: {text}");
        println!("DOWNGRADE {format:?} left: {:?}", listing(&env));
        assert!(!listing(&env).contains(&"range.retention-intent".to_owned()));
    }
}
