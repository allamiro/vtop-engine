//! What a range says it holds after a restart, a power loss does not take.
//!
//! A commit syncs the segment's file, renames the new commit boundary into
//! place and syncs the directory. When that last step failed, the commit was an
//! error. A process that started again read the new boundary back, counted the
//! records below it as committed and answered so, although a power loss could
//! still bring back the older boundary, and the next open cut them.
//!
//! System model: an error at every storage operation of one group, once or from
//! there on, then a restart without a power loss, then a power loss. A failed
//! fsync keeps its pages for the next one or loses them.

use std::io::ErrorKind;
use std::path::Path;
use uuid::Uuid;
use vtop_log::env::Env;
use vtop_log::sim::{FaultPlan, SimStorage, TraceKind};
use vtop_log::{
    Durability, KeyRange, LogError, LogRecord, RangeLineage, SegmentConfig, SegmentConfigV2,
    SegmentDescriptor, SegmentDescriptorV2, SegmentSet,
};

const ROOT: &str = "/range";
/// Records held before the group.
const BASE: u64 = 4;
const END: u64 = 7;

fn record(sequence: u64) -> LogRecord {
    LogRecord {
        producer_id: Uuid::from_u128(0xB1),
        producer_epoch: 0,
        sequence,
        timestamp_millis: 1_000,
        attributes: 0,
        key: b"k".to_vec(),
        value: format!("v{sequence}").into_bytes(),
    }
}

#[derive(Clone, Copy, Debug)]
struct Shape {
    v2: bool,
    max_segment_records: u64,
    loses_writes: bool,
}

fn create(env: &Env, shape: Shape) -> SegmentSet {
    let (segment_id, topic) = (Uuid::from_u128(0xE1), "events.v1".to_owned());
    let lineage = RangeLineage {
        range_id: Uuid::from_u128(0xC1),
        generation: 0,
        key_range: KeyRange::full(),
        parents: Vec::new(),
    };
    if shape.v2 {
        let descriptor = SegmentDescriptorV2 {
            segment_id,
            topic,
            topic_epoch: 1,
            lineage,
            base_offset: 0,
            segment_generation: 0,
            creation_node_id: Uuid::from_u128(1),
            creation_fencing_epoch: 1,
        };
        let config = SegmentConfigV2 {
            max_segment_records: shape.max_segment_records,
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
            max_segment_records: shape.max_segment_records,
            ..SegmentConfig::default()
        };
        SegmentSet::create_in(env, ROOT, descriptor, config).unwrap()
    }
}

/// Open the range as a data node does at its start.
fn start(env: &Env, context: &str) -> SegmentSet {
    match SegmentSet::open_in(env, ROOT) {
        Ok(Some(set)) => set,
        Ok(None) => panic!("the range is gone ({context})"),
        Err(LogError::TailSealedWithoutSuccessor { .. }) => {
            SegmentSet::finish_interrupted_roll_in(env, ROOT)
                .unwrap()
                .unwrap_or_else(|unproven| panic!("{unproven:?} ({context})"))
        }
        Err(error) => panic!("the range does not open ({context}): {error}"),
    }
}

/// The records the range answers with.
fn held(set: &mut SegmentSet) -> Vec<LogRecord> {
    let end = set.committed_offset();
    let batch = set.fetch_through(0, usize::MAX, usize::MAX, end).unwrap();
    batch.records.into_iter().map(|held| held.record).collect()
}

/// Returns whether the restarted process found records of the refused group.
fn restart_then_power_loss(shape: Shape, fault: FaultPlan, first_op: u64) -> bool {
    let context = format!("{shape:?} {fault:?}");
    let sim = SimStorage::new();
    sim.create_dir_all(Path::new(ROOT));
    sim.set_failed_sync_loses_writes(shape.loses_writes);
    let env = sim.env(1);
    let mut set = create(&env, shape);
    for sequence in 0..BASE {
        set.append_group_minting(&[record(sequence)], Durability::Fsync)
            .unwrap();
    }
    assert_eq!(sim.op_count(), first_op, "{context}");
    sim.set_fault(fault);
    let group: Vec<_> = (BASE..END).map(record).collect();
    let answer = set.append_group_minting(&group, Durability::Fsync);
    drop(set);
    sim.set_fault(FaultPlan::None);

    let mut restarted = start(&env, &context);
    let said = held(&mut restarted);
    let expected: Vec<_> = (0..said.len() as u64).map(record).collect();
    assert_eq!(said, expected, "{context}");
    drop(restarted);
    sim.crash();
    sim.reboot();
    let after = held(&mut start(&env, &context));
    assert_eq!(after, said, "LOST: {context}");
    answer.is_err() && said.len() as u64 > BASE
}

#[test]
fn what_a_restarted_process_holds_survives_a_power_loss() {
    let kind = ErrorKind::StorageFull;
    let mut read_back = 0;
    for v2 in [false, true] {
        // Within one segment, and with a roll at three places of the group.
        for max_segment_records in [1_000, 4, 5, 6] {
            for loses_writes in [false, true] {
                let shape = Shape {
                    v2,
                    max_segment_records,
                    loses_writes,
                };
                let sim = SimStorage::new();
                sim.create_dir_all(Path::new(ROOT));
                let mut set = create(&sim.env(1), shape);
                for sequence in 0..BASE {
                    set.append_group_minting(&[record(sequence)], Durability::Fsync)
                        .unwrap();
                }
                let first_op = sim.op_count();
                let group: Vec<_> = (BASE..END).map(record).collect();
                set.append_group_minting(&group, Durability::Fsync).unwrap();
                let commit = sim.trace().last().unwrap().kind;
                assert_eq!(commit, TraceKind::SyncDir, "the last step of a commit");
                for op in first_op..sim.op_count() {
                    for fault in [
                        FaultPlan::FailOp { op, kind },
                        FaultPlan::FailOpsFrom { op, kind },
                    ] {
                        read_back += u32::from(restart_then_power_loss(shape, fault, first_op));
                    }
                }
            }
        }
    }
    assert!(
        read_back > 0,
        "no fault left records of a refused group that read back"
    );
}
