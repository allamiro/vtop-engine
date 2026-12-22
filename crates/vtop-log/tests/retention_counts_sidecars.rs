//! The producer sidecars count toward a range's retention bound (#727), and
//! counting them never costs more history than half the bound.

use std::path::{Path, PathBuf};
use uuid::Uuid;
use vtop_log::env::Env;
use vtop_log::sim::{FaultPlan, SimStorage};
use vtop_log::{
    Durability, LogRecord, RangeLineage, RetentionBlocked, RetentionOutcome, RetentionPolicy,
    SegmentConfig, SegmentConfigV2, SegmentDescriptor, SegmentDescriptorV2, SegmentSet,
};

const ROOT: &str = "/log";

fn record(producer: u128, epoch: u64, sequence: u64, value_bytes: usize) -> LogRecord {
    LogRecord {
        producer_id: Uuid::from_u128(producer),
        producer_epoch: epoch,
        sequence,
        timestamp_millis: 0,
        attributes: 0,
        key: Vec::new(),
        value: vec![b'v'; value_bytes],
    }
}

fn create(env: &Env, v2: bool, max_segment_records: u64) -> SegmentSet {
    let (segment_id, topic) = (Uuid::from_u128(2), "events.v1".to_owned());
    let lineage = RangeLineage::root(Uuid::from_u128(3));
    if v2 {
        let descriptor = SegmentDescriptorV2 {
            segment_id,
            topic,
            topic_epoch: 1,
            lineage,
            base_offset: 0,
            segment_generation: 0,
            creation_node_id: Uuid::from_u128(4),
            creation_fencing_epoch: 1,
        };
        let config = SegmentConfigV2 {
            max_segment_records,
            ..SegmentConfigV2::default()
        };
        SegmentSet::create_v2_in(env, ROOT, descriptor, config).unwrap()
    } else {
        let descriptor = SegmentDescriptor {
            segment_id,
            topic,
            topic_epoch: 1,
            lineage,
            base_offset: 0,
        };
        let config = SegmentConfig {
            max_segment_records,
            ..SegmentConfig::default()
        };
        SegmentSet::create_in(env, ROOT, descriptor, config).unwrap()
    }
}

/// What the directory holds, as `(record files, producer sidecars)`. A record
/// file is its segment's records and a header.
fn measure(sim: &SimStorage) -> (u64, u64) {
    let disk = sim.snapshot();
    let total = |kinds: &[&str]| -> u64 {
        let of_kind = |path: &PathBuf| {
            let kind = path.extension().and_then(|kind| kind.to_str());
            kind.is_some_and(|kind| kinds.contains(&kind))
        };
        let files = disk.files.iter().filter(|(path, _)| of_kind(path));
        files.map(|(_, bytes)| bytes.len() as u64).sum()
    };
    (total(&["active", "segment"]), total(&["producers"]))
}

/// A range's load: `groups` groups of ten records, each group from the next of
/// `producers` in turn.
struct Load {
    bound: u64,
    segment_records: u64,
    producers: u64,
    groups: u64,
    value_bytes: usize,
}

/// Run `load` with a retention pass after every group, as a broker does, and
/// return why the passes stopped short, one entry per reason. Every pass must
/// leave the range under its bound or say why not, and must never take the
/// records below half the bound to make room for sidecars.
fn run(load: &Load, v2: bool) -> Vec<RetentionBlocked> {
    let sim = SimStorage::new();
    sim.create_dir_all(Path::new(ROOT));
    let mut set = create(&sim.env(7), v2, load.segment_records);
    let policy = RetentionPolicy {
        max_total_bytes: load.bound,
    };
    let mut reasons = Vec::new();
    let mut most = 0;
    for group in 0..load.groups {
        let producer = 100 + u128::from(group % load.producers);
        let first = (group / load.producers) * 10;
        let records: Vec<_> = (first..first + 10)
            .map(|sequence| record(producer, u64::from(v2), sequence, load.value_bytes))
            .collect();
        set.append_group_minting(&records, Durability::Fsync)
            .unwrap();
        let floor = set.next_offset();
        let outcome = set.retain(&policy, floor).unwrap();
        let (record_files, sidecars) = measure(&sim);
        let when = format!("group {group}, v2 {v2}: {outcome:?}");
        assert_eq!(outcome.producer_state_bytes, sidecars, "{when}");
        assert!(outcome.retained_bytes <= record_files, "{when}");
        most = most.max(outcome.retained_bytes);
        assert!(
            outcome.retained_bytes >= most.min(load.bound.div_ceil(2)),
            "history was given up for sidecars: {when}"
        );
        let within = outcome.retained_bytes + sidecars <= load.bound;
        assert_eq!(outcome.blocked.is_none(), within, "{when}");
        reasons.extend(outcome.blocked.filter(|reason| !reasons.contains(reason)));
    }
    assert!(set.base_offset() > 0, "nothing was reclaimed, v2 {v2}");
    reasons
}

/// Where the sidecars fit in half the bound, the range is held to all of it,
/// sidecars included.
#[test]
fn a_range_is_held_to_its_bound_with_its_sidecars() {
    let load = Load {
        bound: 6_000_000,
        segment_records: 1_000,
        producers: 1,
        groups: 500,
        value_bytes: 2_000,
    };
    for v2 in [false, true] {
        let reasons = run(&load, v2);
        assert!(reasons.is_empty(), "v2 {v2}: {reasons:?}");
    }
}

/// Where the sidecars alone would fill the bound, half of it stays in records
/// and the range says what keeps it over: in v1 and in v2, with many
/// producers, and with segments of a few records.
#[test]
fn sidecars_never_push_the_records_below_half_the_bound() {
    // 300 producers send one group each. That is what an idempotent client
    // that takes a new producer id at every restart leaves behind, and in a v1
    // range every new epoch too.
    for (producers, segment_records) in [(200, 100), (1, 20), (50, 20), (300, 100)] {
        let load = Load {
            bound: 100_000,
            segment_records,
            producers,
            groups: 300,
            value_bytes: 100,
        };
        for v2 in [false, true] {
            let reasons = run(&load, v2);
            assert_eq!(
                reasons,
                [RetentionBlocked::ProducerState],
                "{producers} producers, segments of {segment_records}, v2 {v2}"
            );
        }
    }
}

/// The sizes are remembered between passes, so they must follow the segments:
/// through a restart, a cut that replaces the tail, and a roll after it.
#[test]
fn the_sidecar_sizes_follow_the_segments() {
    let sim = SimStorage::new();
    sim.create_dir_all(Path::new(ROOT));
    let env = sim.env(7);
    let mut set = create(&env, true, 100);
    let unbounded = 1 << 40;
    let check = |set: &mut SegmentSet, when: &str| {
        let policy = RetentionPolicy {
            max_total_bytes: unbounded,
        };
        let outcome = set.retain(&policy, set.next_offset()).unwrap();
        assert_eq!(outcome.producer_state_bytes, measure(&sim).1, "{when}");
        assert_eq!(outcome.blocked, None);
    };
    check(&mut set, "before any roll");
    let append = |set: &mut SegmentSet, from: u64, to: u64| {
        for sequence in from..to {
            set.append_group_minting(&[record(1, 1, sequence, 100)], Durability::Fsync)
                .unwrap();
        }
    };
    append(&mut set, 0, 450);
    check(&mut set, "after rolls");
    set.truncate_to(200).unwrap();
    check(&mut set, "after a cut across segments");
    append(&mut set, 200, 350);
    check(&mut set, "after more rolls");
    drop(set);
    let mut set = SegmentSet::open_in(&env, ROOT).unwrap().unwrap();
    check(&mut set, "after a restart");
}

/// Ten sealed segments of 100 records and a tail of five, from one producer.
/// The ten sidecars take about 270 kB.
fn filled(v2: bool, value_bytes: usize) -> (SimStorage, Env, SegmentSet) {
    let sim = SimStorage::new();
    sim.create_dir_all(Path::new(ROOT));
    let env = sim.env(7);
    let mut set = create(&env, v2, 100);
    for first in (0..1_005).step_by(5) {
        let records: Vec<_> = (first..first + 5)
            .map(|sequence| record(1, u64::from(v2), sequence, value_bytes))
            .collect();
        set.append_group_minting(&records, Durability::Fsync)
            .unwrap();
    }
    assert_eq!(set.sealed().len(), 10);
    (sim, env, set)
}

fn pass(set: &mut SegmentSet, max_total_bytes: u64, floor: u64) -> RetentionOutcome {
    set.retain(&RetentionPolicy { max_total_bytes }, floor)
        .unwrap()
}

/// The records fit the bound, the sidecars take the range over it, and the
/// oldest segment is above the committed floor. Nothing may go, and the reason
/// is the floor only if the segment would go without it.
#[test]
fn nothing_above_the_floor_is_reclaimed_for_sidecars() {
    for v2 in [false, true] {
        for (value_bytes, reason, goes_below_the_floor) in [
            // Far more than half the bound in records.
            (1_000, RetentionBlocked::CommittedFloor, true),
            // Less than half of it, so the segment stays whatever the floor is.
            (1, RetentionBlocked::ProducerState, false),
        ] {
            let (_sim, _env, mut set) = filled(v2, value_bytes);
            let end = set.next_offset();
            let all = pass(&mut set, u64::MAX, end);
            assert!(all.producer_state_bytes > 200_000, "{all:?}");
            let bound = all.retained_bytes + all.producer_state_bytes - 1;
            for floor in [0, 99] {
                let outcome = pass(&mut set, bound, floor);
                assert_eq!(outcome.blocked, Some(reason), "v2 {v2}, {value_bytes}");
                assert_eq!(outcome.segments_removed, 0, "v2 {v2}, {value_bytes}");
            }
            // The records alone are over: the floor is the reason in both.
            let outcome = pass(&mut set, all.retained_bytes - 1, 99);
            assert_eq!(outcome.blocked, Some(RetentionBlocked::CommittedFloor));
            assert_eq!(set.sealed().len(), 10);

            let outcome = pass(&mut set, bound, 100);
            assert_eq!(outcome.segments_removed > 0, goes_below_the_floor);
        }
    }
}

/// With only the tail left, its records can fit the bound where its sidecar
/// does not. The bound is then not "smaller than one segment".
#[test]
fn a_tail_whose_sidecar_takes_it_over_the_bound_is_not_blocked_by_its_records() {
    for v2 in [false, true] {
        let (_sim, _env, mut set) = filled(v2, 100);
        let end = set.next_offset();
        let tail = pass(&mut set, 1, end);
        assert_eq!(tail.segments_removed, 10);
        assert_eq!(tail.blocked, Some(RetentionBlocked::ActiveSegment));
        let over = tail.retained_bytes + tail.producer_state_bytes;
        for (bound, blocked) in [
            (
                tail.retained_bytes - 1,
                Some(RetentionBlocked::ActiveSegment),
            ),
            (tail.retained_bytes, Some(RetentionBlocked::ProducerState)),
            (over - 1, Some(RetentionBlocked::ProducerState)),
            (over, None),
        ] {
            assert_eq!(pass(&mut set, bound, end).blocked, blocked, "v2 {v2}");
        }
    }
}

/// A sidecar whose size cannot be read counts as nothing in that pass, which
/// reclaims as it would without sidecars, and is read again by the next one.
#[test]
fn a_sidecar_that_cannot_be_read_does_not_stop_retention() {
    let (sim, env, mut set) = filled(true, 100);
    let end = set.next_offset();
    let all = pass(&mut set, u64::MAX, end).producer_state_bytes;
    // What a pass does on a range that was just opened.
    let mut set = SegmentSet::open_in(&env, ROOT).unwrap().unwrap();
    let start = sim.op_count();
    pass(&mut set, u64::MAX, end);
    let reads: Vec<_> = sim
        .trace()
        .into_iter()
        .filter(|entry| entry.index >= start)
        .filter(|entry| {
            entry
                .path
                .extension()
                .is_some_and(|kind| kind == "producers")
        })
        .map(|entry| (entry.index - start, entry.path))
        .collect();
    assert!(
        reads.len() >= 30,
        "each of ten is found, opened and measured"
    );

    for (step, sidecar) in &reads {
        let size = sim.snapshot().files.get(sidecar).map_or(0, Vec::len) as u64;
        let mut set = SegmentSet::open_in(&env, ROOT).unwrap().unwrap();
        sim.set_fault(FaultPlan::FailOp {
            op: sim.op_count() + step,
            kind: std::io::ErrorKind::PermissionDenied,
        });
        let outcome = pass(&mut set, u64::MAX, end);
        assert_eq!(outcome.producer_state_bytes, all - size, "step {step}");
        let outcome = pass(&mut set, u64::MAX, end);
        assert_eq!(outcome.producer_state_bytes, all, "step {step}");
    }

    let mut set = SegmentSet::open_in(&env, ROOT).unwrap().unwrap();
    sim.set_fault(FaultPlan::FailOp {
        op: sim.op_count() + reads[reads.len() - 1].0,
        kind: std::io::ErrorKind::PermissionDenied,
    });
    assert_eq!(pass(&mut set, 1, end).segments_removed, 10);
}
