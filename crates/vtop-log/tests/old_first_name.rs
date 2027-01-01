//! A range that v0.1.0 or v0.2.0 created keeps the old file name of its first
//! segment, `range.active` and later `range.segment`, when newer releases go on
//! with it. What removes that segment has to remove those files. Up to v0.13.1
//! they stayed, and the range did not open again once a segment behind them was
//! gone too (#727).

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

/// What takes the first segment away.
#[derive(Clone, Copy, Debug)]
enum Change {
    /// A retention of that one alone. What it leaves follows on without a gap,
    /// so the range opens in any case, but it gives no space back.
    First,
    /// A retention of every sealed segment.
    Sealed,
    /// A follower gives its whole log up.
    Cut,
}

const CHANGES: [Change; 3] = [Change::First, Change::Sealed, Change::Cut];

impl Change {
    fn run(self, set: &mut SegmentSet) -> VtopLogResult<()> {
        match self {
            Self::First => retain(set, A_SEGMENT).map(drop),
            Self::Sealed => retain(set, RECORDS).map(drop),
            Self::Cut => set.truncate_to(0).map(drop),
        }
    }

    /// The first offset and the next one, when it is done.
    fn done(self) -> (u64, u64) {
        match self {
            Self::First => (A_SEGMENT, RECORDS),
            Self::Sealed => (RECORDS - RECORDS % A_SEGMENT, RECORDS),
            Self::Cut => (0, 0),
        }
    }
}

/// Red while only the files named after the offset are removed.
#[test]
fn a_range_opens_again_without_its_old_first_segment() {
    for format in FORMATS {
        for change in CHANGES {
            let context = format!("{format:?} {change:?}");
            let (_sim, env, _) = old_range(format);
            let mut set = open(&env).unwrap();
            change.run(&mut set).unwrap();
            assert_eq!((set.base_offset(), set.next_offset()), change.done());
            drop(set);
            assert_goes_on(&env, &[change.done()], &context);
            assert_eq!(old_names(&env), BTreeSet::new(), "{context}");
        }
    }
}

/// The same, interrupted before every operation, by a power loss or by the end
/// of the process, and for a power loss the next start is interrupted before
/// every operation as well. The range opens each time, with the whole change or
/// with none of it.
///
/// Red while only the files named after the offset are removed.
#[test]
fn a_range_opens_wherever_the_removal_of_its_old_first_segment_stops() {
    for format in FORMATS {
        for change in CHANGES {
            let (sim, env, disk) = old_range(format);
            let whole = (0, RECORDS);
            let interrupted = |fault: &dyn Fn(u64) -> FaultPlan, op: Option<u64>| {
                sim.restore(&disk);
                sim.set_fault(FaultPlan::None);
                let mut set = open(&env).unwrap();
                let first = sim.op_count();
                if let Some(op) = op {
                    sim.set_fault(fault(first + op));
                }
                let result = change.run(&mut set);
                let ran = sim.op_count() - first;
                drop(set);
                assert_eq!(
                    result.is_err(),
                    op.is_some(),
                    "{format:?} {change:?} {op:?}"
                );
                sim.set_fault(FaultPlan::None);
                sim.reboot();
                ran
            };
            let steps = interrupted(&|_| FaultPlan::None, None);
            let mut done = BTreeSet::new();
            let mut left: Vec<SimDiskState> = Vec::new();
            for op in 0..steps {
                let context = format!("{format:?} {change:?} killed at {op} seed={SEED:#x}");
                let killed = |op| FaultPlan::FailOpsFrom {
                    op,
                    kind: ErrorKind::Other,
                };
                interrupted(&killed, Some(op));
                done.insert(assert_goes_on(&env, &[whole, change.done()], &context));

                interrupted(&FaultPlan::CrashBefore, Some(op));
                let state = sim.snapshot();
                if !left.contains(&state) {
                    left.push(state);
                }
            }
            assert_eq!(done, BTreeSet::from([whole, change.done()]));
            assert!(left.len() > 1, "{format:?} {change:?}: {}", left.len());
            for (which, state) in left.iter().enumerate() {
                let context = format!("{format:?} {change:?} power loss {which} seed={SEED:#x}");
                sim.restore(state);
                drop(open(&env).unwrap_or_else(|error| panic!("{error} ({context})")));
                let steps = sim.op_count();
                for op in 0..steps {
                    let context = format!("{context}, again at {op}");
                    sim.restore(state);
                    sim.set_fault(FaultPlan::CrashBefore(op));
                    drop(SegmentSet::open_in(&env, ROOT));
                    assert!(sim.has_crashed(), "{context}");
                    sim.set_fault(FaultPlan::None);
                    sim.reboot();
                    assert_goes_on(&env, &[whole, change.done()], &context);
                }
            }
        }
    }
}

/// The names a retention takes can reach the disk in any order, so after a power
/// loss any of them can be there still, beside its marker.
///
/// Red while only the files named after the offset are removed.
#[test]
fn a_range_opens_with_any_of_the_old_files_left_and_the_marker() {
    for format in FORMATS {
        let (sim, env, disk) = old_range(format);
        let marked = (0..)
            .find_map(|op| {
                sim.restore(&disk);
                let mut set = open(&env).unwrap();
                sim.set_fault(FaultPlan::CrashBefore(sim.op_count() + op));
                retain(&mut set, RECORDS).unwrap_err();
                drop(set);
                let state = sim.snapshot();
                let there = state.files.contains_key(Path::new(RETENTION_MARKER));
                there.then_some(state)
            })
            .unwrap();
        sim.restore(&marked);
        sim.set_fault(FaultPlan::None);
        let names: Vec<String> = old_names(&env).into_iter().collect();
        assert!(names.len() >= 4, "{format:?}: {names:?}");
        for gone in 0..1_u32 << names.len() {
            let mut state = marked.clone();
            for (bit, name) in names.iter().enumerate() {
                if gone & (1 << bit) != 0 {
                    state.files.remove(&Path::new(ROOT).join(name)).unwrap();
                }
            }
            sim.restore(&state);
            let context = format!("{format:?} {names:?} without {gone:b}");
            assert_goes_on(&env, &[Change::Sealed.done()], &context);
        }
    }
}

/// What v0.13.1 and earlier leave: the retention is done, and the files with the
/// old name are still there. `floor` as for [`retain`].
fn left_by_an_older_release(format: Format, floor: u64) -> (SimStorage, Env, SegmentSet) {
    let (sim, env, disk) = old_range(format);
    let mut set = open(&env).unwrap();
    assert!(retain(&mut set, floor).unwrap() > 0);
    for (path, bytes) in &disk.files {
        let name = path.file_name().unwrap().to_str().unwrap();
        if name.starts_with("range.") {
            let mut file = env.storage.open(path, OpenMode::CreateNew).unwrap();
            file.write_all(bytes).unwrap();
            file.sync_data().unwrap();
        }
    }
    env.storage.sync_dir(Path::new(ROOT)).unwrap();
    (sim, env, set)
}

/// A range that is in that state already, and one that really lost a segment,
/// look the same. Both are refused, nothing on the disk is changed, and the
/// refusal says what it can be. With the old files moved away, as the runbook
/// says, the first one opens with all its records.
#[test]
fn a_gap_behind_an_old_first_segment_is_refused_and_explained() {
    for format in FORMATS {
        let (sim, env, set) = left_by_an_older_release(format, RECORDS);
        drop(set);
        let refused = |what: &str| {
            let before = sim.snapshot();
            for _ in 0..2 {
                let Err(error) = open(&env) else {
                    panic!("{format:?}, {what}: it opened");
                };
                let error = error.to_string();
                assert!(error.contains("but the "), "{format:?}, {what}: {error}");
                assert!(error.contains("range.segment has"), "{error}");
                assert!(error.contains("docs/PRODUCTION_HA.md"), "{error}");
            }
            assert_eq!(sim.snapshot(), before, "{format:?}, {what}");
        };
        refused("left by a retention");
        for name in old_names(&env) {
            let path = Path::new(ROOT).join(name);
            env.storage.remove_file(&path).unwrap();
        }
        assert_goes_on(&env, &[Change::Sealed.done()], "moved away");

        let (sim, env, disk) = old_range(format);
        let mut state = disk.clone();
        let second = format!("range-{A_SEGMENT:020}.");
        state.files.retain(|path, _| {
            let name = path.file_name().unwrap().to_str().unwrap();
            !name.starts_with(&second)
        });
        assert!(state.files.len() < disk.files.len());
        sim.restore(&state);
        let Err(error) = open(&env) else {
            panic!("{format:?}: a range that lost a segment opened");
        };
        assert!(error.to_string().contains("range.segment has"), "{error}");
        assert_eq!(sim.snapshot(), state, "{format:?}");
    }
}

/// An older release stopped in the middle of a later retention. That one begins
/// at the range's first segment, which is not the one with the old name. So its
/// marker proves that an earlier retention removed that one, and the range opens.
///
/// Red while the old name is removed only with a segment at offset 0.
#[test]
fn the_marker_of_a_later_retention_settles_what_an_older_release_left() {
    for format in FORMATS {
        let mut proven = 0;
        for op in 0.. {
            let context = format!("{format:?} at {op} seed={SEED:#x}");
            let (sim, env, mut set) = left_by_an_older_release(format, 2 * A_SEGMENT);
            sim.set_fault(FaultPlan::CrashBefore(sim.op_count() + op));
            let stopped = retain(&mut set, 3 * A_SEGMENT).is_err();
            drop(set);
            sim.set_fault(FaultPlan::None);
            sim.reboot();
            if !stopped {
                break;
            }
            // Before the marker is on the disk, nothing tells.
            if !sim
                .snapshot()
                .files
                .contains_key(Path::new(RETENTION_MARKER))
            {
                continue;
            }
            assert_goes_on(&env, &[(3 * A_SEGMENT, RECORDS)], &context);
            proven += 1;
        }
        assert!(proven > 1, "{format:?}");
    }
}
