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

/// Put the files with the old name back, as v0.13.1 and earlier leave them.
fn put_back(env: &Env, disk: &SimDiskState) {
    for (path, bytes) in &disk.files {
        let name = path.file_name().unwrap().to_str().unwrap();
        if name.starts_with("range.") {
            let mut file = env.storage.open(path, OpenMode::CreateNew).unwrap();
            file.write_all(bytes).unwrap();
            file.sync_data().unwrap();
        }
    }
    env.storage.sync_dir(Path::new(ROOT)).unwrap();
}

/// Q1: any subset of ALL doomed files can be gone beside the marker, for a
/// retention and for a cut; then a second retention, also crashed at each step.
#[test]
fn q1_any_subset_of_every_doomed_file() {
    for format in FORMATS {
        for (change, floor) in [("first", 3), ("sealed", 9), ("cut", 0)] {
            let (sim, env, disk) = old_range(format);
            let marker = if change == "cut" { "range.truncate-intent" } else { "range.retention-intent" };
            let marked = (0..)
                .find_map(|op| {
                    sim.restore(&disk);
                    sim.set_fault(FaultPlan::None);
                    let mut set = open(&env).unwrap();
                    sim.set_fault(FaultPlan::CrashBefore(sim.op_count() + op));
                    if change == "cut" {
                        set.truncate_to(0).map(drop).unwrap_err();
                    } else {
                        retain(&mut set, floor).unwrap_err();
                    }
                    drop(set);
                    let state = sim.snapshot();
                    state.files.contains_key(&Path::new(ROOT).join(marker)).then_some(state)
                })
                .unwrap();
            let doomed: Vec<_> = marked
                .files
                .keys()
                .filter(|path| {
                    let name = path.file_name().unwrap().to_str().unwrap();
                    if name.ends_with("-intent") {
                        return false;
                    }
                    let base: u64 = name
                        .strip_prefix("range-")
                        .map_or(0, |rest| rest[..20].parse().unwrap());
                    change == "cut" || base < floor
                })
                .cloned()
                .collect();
            let full = 1_u64 << doomed.len();
            let mut pick = 0x9e37_79b9_7f4a_7c15_u64;
            let tries = full.min(1500);
            for turn in 0..tries {
                pick = pick.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
                let gone = if full <= 1500 { turn } else { (pick >> 20) % full };
                let mut state = marked.clone();
                for (bit, path) in doomed.iter().enumerate() {
                    if gone & (1 << bit) != 0 {
                        state.files.remove(path).unwrap();
                    }
                }
                sim.restore(&state);
                sim.set_fault(FaultPlan::None);
                let expected = if change == "cut" { (0, 0) } else { (floor, RECORDS) };
                let context = format!("{format:?} {change} gone={gone:b}");
                assert_goes_on(&env, &[expected], &context);
                if turn % 50 == 0 && change == "first" {
                    // A second retention after the crash, stopped at every step.
                    let after = sim.snapshot();
                    for op in 0.. {
                        sim.restore(&after);
                        sim.set_fault(FaultPlan::None);
                        let mut set = open(&env).unwrap();
                        sim.set_fault(FaultPlan::CrashBefore(sim.op_count() + op));
                        let stopped = retain(&mut set, 9).is_err();
                        drop(set);
                        sim.set_fault(FaultPlan::None);
                        sim.reboot();
                        let set = open(&env).unwrap_or_else(|e| panic!("{context} second {op}: {e}"));
                        assert!([3, 9].contains(&set.base_offset()));
                        assert_eq!(set.next_offset(), RECORDS + 1);
                        drop(set);
                        if !stopped {
                            break;
                        }
                    }
                }
            }
            println!("Q1 {format:?} {change}: {} doomed files, {tries} subsets open", doomed.len());
        }
    }
}

/// Q4: what the node says for the other states an older release leaves.
#[test]
fn q4_what_the_refusals_say() {
    for format in FORMATS {
        // All sealed segments gone: the tail is what follows the gap.
        let (_sim, env, disk) = old_range(format);
        let mut set = open(&env).unwrap();
        retain(&mut set, RECORDS).unwrap();
        put_back(&env, &disk);
        drop(set);
        let text = open(&env).err().unwrap().to_string();
        println!("Q4 {format:?} gap before the tail: {text}");
        assert!(!text.contains("but the previous one ended at"), "{text}");

        // A cut to 0.
        let (_sim, env, disk) = old_range(format);
        let mut set = open(&env).unwrap();
        set.truncate_to(0).unwrap();
        append_other(&mut set, 0);
        put_back(&env, &disk);
        drop(set);
        let text = open(&env).err().unwrap().to_string();
        println!("Q4 {format:?} after a cut: {text}");
        assert!(!text.contains("PRODUCTION_HA"), "{text}");

        // A gap, and a roll that a crash interrupted.
        let mut seen = false;
        for op in 0.. {
            let (sim, env, disk) = old_range(format);
            let mut set = open(&env).unwrap();
            retain(&mut set, 6).unwrap();
            put_back(&env, &disk);
            append(&mut set, 10).unwrap();
            append(&mut set, 11).unwrap();
            sim.set_fault(FaultPlan::CrashBefore(sim.op_count() + op));
            let stopped = append(&mut set, 12).is_err();
            drop(set);
            sim.set_fault(FaultPlan::None);
            sim.reboot();
            if !stopped {
                break;
            }
            if let Err(vtop_log::LogError::TailSealedWithoutSuccessor { .. }) = open(&env) {
                let found = SegmentSet::finish_interrupted_roll_in(&env, ROOT);
                let text = match found {
                    Err(error) => error.to_string(),
                    Ok(Err(why)) => format!("{why:?}"),
                    Ok(Ok(_)) => "opened".to_owned(),
                };
                if !seen {
                    println!("Q4 {format:?} gap and interrupted roll: {text}");
                }
                assert!(!text.contains("PRODUCTION_HA"), "{text}");
                seen = true;
            }
        }
        assert!(seen);
    }
}

/// Q4: "Do this on each replica", on one that still holds its first segment.
#[test]
fn q4_the_move_on_a_replica_that_is_not_refused() {
    for format in FORMATS {
        let (_sim, env, _) = old_range(format);
        let mut set = open(&env).unwrap();
        assert_eq!(read_all(&mut set).len() as u64, RECORDS);
        drop(set);
        for name in old_names(&env) {
            env.storage.remove_file(&Path::new(ROOT).join(name)).unwrap();
        }
        let mut set = open(&env).unwrap();
        let read = read_all(&mut set);
        println!("Q4 {format:?} moved on a whole replica: {}..{}", read[0].0, set.next_offset());
        assert_eq!(read[0].0, 3, "records 0..3 are not served any more, with no error");
    }
}

/// Q4: a segment really lost, in a range close to its bound: the check of the
/// runbook passes. And a sharper sum that tells the two apart.
#[test]
fn q4_the_size_check_with_a_real_loss() {
    for format in FORMATS {
        let (sim, env, _) = old_range(format);
        let mut set = open(&env).unwrap();
        for sequence in RECORDS..120 {
            append(&mut set, sequence).unwrap();
        }
        let size = |env: &Env, old: bool| -> u64 {
            let entries = env.storage.read_dir(Path::new(ROOT)).unwrap();
            entries
                .iter()
                .filter(|entry| {
                    let name = entry.path.file_name().unwrap().to_str().unwrap();
                    (name.starts_with("range-") != old)
                        && [".segment", ".active", ".producers"].iter().any(|end| name.ends_with(end))
                })
                .map(|entry| env.storage.open(&entry.path, OpenMode::Read).unwrap().len().unwrap())
                .sum()
        };
        let bound = size(&env, true) + size(&env, false);
        let whole = sim.snapshot();
        let kept = set.retain(&RetentionPolicy { max_total_bytes: bound }, 120).unwrap();
        assert_eq!(kept.segments_removed, 0);
        drop(set);
        // Lost: the third segment.
        let mut state = whole.clone();
        state.files.retain(|path, _| !path.to_str().unwrap().contains("range-00000000000000000003."));
        sim.restore(&state);
        let text = open(&env).err().unwrap().to_string();
        assert!(text.contains("no record is missing"), "{text}");
        let (range, first) = (size(&env, false), size(&env, true));
        println!(
            "Q4 {format:?} real loss: range-* is {} percent of the bound; with range.segment over the bound: {}",
            range * 100 / bound, range + first > bound
        );
        assert!(range * 100 / bound >= 90);
        assert!(range + first <= bound);
        for name in old_names(&env) {
            env.storage.remove_file(&Path::new(ROOT).join(name)).unwrap();
        }
        let set = open(&env).unwrap();
        println!("Q4 {format:?} real loss, files moved: opens at {}", set.base_offset());
        drop(set);

        // Left by a retention, with the same bound.
        sim.restore(&whole);
        let mut set = open(&env).unwrap();
        let old = whole.clone();
        let mut sequence = 120;
        while set.base_offset() < 9 {
            append(&mut set, sequence).unwrap();
            sequence += 1;
            set.retain(&RetentionPolicy { max_total_bytes: bound }, sequence).unwrap();
        }
        put_back(&env, &old);
        drop(set);
        assert!(open(&env).is_err());
        let (range, first) = (size(&env, false), size(&env, true));
        println!(
            "Q4 {format:?} retention: range-* is {} percent of the bound; with range.segment over the bound: {}",
            range * 100 / bound, range + first > bound
        );
        assert!(range + first > bound);
    }
}

/// The state that `review3_release` shows v0.13.1 to leave, on this tree.
#[test]
fn q3_records_of_a_cut_history_come_back() {
    for format in FORMATS {
        let (_sim, env, disk) = old_range(format);
        let mut set = open(&env).unwrap();
        set.truncate_to(0).unwrap();
        for sequence in 0..RECORDS {
            append_other(&mut set, sequence);
        }
        retain(&mut set, 3).unwrap();
        assert!(read_all(&mut set).iter().all(|(_, value)| value.starts_with("other")));
        put_back(&env, &disk);
        drop(set);
        let mut set = open(&env).unwrap();
        println!("Q3 {format:?} this tree: {:?}", read_all(&mut set));
        assert_eq!(read_all(&mut set)[0], (0, "value-0000".to_owned()));
    }
}

/// A range file that v0.2.0 itself wrote, on a real disk.
#[test]
#[ignore]
fn v020_range() {
    let dir = std::path::PathBuf::from(std::env::var("V020_DIR").unwrap());
    let names = || {
        let mut names: Vec<String> = std::fs::read_dir(&dir)
            .unwrap()
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .collect();
        names.sort();
        names
    };
    println!("V020 before {:?}", names());
    assert!(names().contains(&"range.active".to_owned()));
    let env = Env::real();
    let mut set = SegmentSet::open_in(&env, &dir).unwrap().unwrap();
    assert_eq!(set.next_offset(), 2);
    for sequence in 2..RECORDS {
        append(&mut set, sequence).unwrap();
    }
    println!("V020 rolled {:?}", names());
    assert!(names().contains(&"range.segment".to_owned()));
    retain(&mut set, RECORDS).unwrap();
    println!("V020 retained {:?}", names());
    drop(set);
    let set = SegmentSet::open_in(&env, &dir).map(Option::unwrap);
    println!("V020 opens: {:?}", set.as_ref().map(|s| s.base_offset()).map_err(|e| e.to_string()));
    if std::env::var("V020_RELEASE").is_ok() {
        assert!(set.is_err());
    } else {
        assert_eq!(set.unwrap().base_offset(), 9);
        assert!(!names().iter().any(|name| name.starts_with("range.")));
    }
}
