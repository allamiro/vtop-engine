//! A follower that starts again after a commit failed at its last step.
//!
//! The records and the name of the new commit boundary were written, and the
//! sync of the directory failed, so the leader got an error. The next process
//! read the boundary back and reported the records as committed. The leader sent
//! the append again and got the answer "held", without a commit, because the log
//! had the records already. It counted that for the majority. A power loss on
//! the follower then brought back the older boundary, and the next open cut
//! acknowledged records.

use std::io::ErrorKind;
use std::path::Path;
use uuid::Uuid;
use vtop_broker::replication::{ClusterCommittedOffset, InProcessFollower};
use vtop_broker::{MetaFencingEpoch, ProducerEpochJournal};
use vtop_log::env::Env;
use vtop_log::sim::{FaultPlan, SimStorage, TraceKind};
use vtop_log::{
    RangeLineage, SegmentConfig, SegmentConfigV2, SegmentDescriptor, SegmentDescriptorV2,
    SegmentSet,
};
use vtop_protocol::{ProduceRecord, RangeIdentity, ReplicaAppendRequest};

const LOG: &str = "/range";
const JOURNALS: &str = "/journals";
const LEADER: Uuid = Uuid::from_u128(0xA1);
const EPOCH: u64 = 7;

fn range() -> RangeIdentity {
    RangeIdentity {
        topic: "events.v1".to_owned(),
        topic_epoch: 1,
        range_id: Uuid::from_u128(0xC1),
        range_generation: 0,
    }
}

fn create(env: &Env, v2: bool) -> SegmentSet {
    let (segment_id, topic) = (Uuid::from_u128(0xE1), range().topic);
    let lineage = RangeLineage::root(range().range_id);
    if v2 {
        let descriptor = SegmentDescriptorV2 {
            segment_id,
            topic,
            topic_epoch: 1,
            lineage,
            base_offset: 0,
            segment_generation: 0,
            creation_node_id: LEADER,
            creation_fencing_epoch: EPOCH,
        };
        SegmentSet::create_v2_in(env, LOG, descriptor, SegmentConfigV2::default()).unwrap()
    } else {
        let descriptor = SegmentDescriptor {
            segment_id,
            topic,
            topic_epoch: 1,
            lineage,
            base_offset: 0,
        };
        SegmentSet::create_in(env, LOG, descriptor, SegmentConfig::default()).unwrap()
    }
}

fn follower(env: &Env, log: SegmentSet) -> InProcessFollower {
    InProcessFollower::new(
        Uuid::from_u128(0xA2),
        log,
        ProducerEpochJournal::open_in(env, Path::new(JOURNALS).join("epochs")).unwrap(),
        range(),
        EPOCH,
        MetaFencingEpoch::new(EPOCH),
        ClusterCommittedOffset::new(0),
    )
    .unwrap()
}

fn append(base: u64, count: u64) -> ReplicaAppendRequest {
    ReplicaAppendRequest {
        range: range(),
        fencing_epoch: EPOCH,
        leader_node_id: LEADER,
        expected_base_offset: base,
        producer_id: Uuid::from_u128(0xB1),
        producer_epoch: 1,
        first_sequence: base,
        records: (base..base + count)
            .map(|sequence| ProduceRecord {
                timestamp_millis: 1_000,
                key: b"k".to_vec(),
                value: format!("v{sequence}").into_bytes(),
            })
            .collect(),
    }
}

#[test]
fn a_restarted_follower_acknowledges_only_what_a_power_loss_leaves() {
    for v2 in [false, true] {
        let sim = SimStorage::new();
        sim.create_dir_all(Path::new(LOG));
        sim.create_dir_all(Path::new(JOURNALS));
        sim.set_failed_sync_loses_writes(true);
        let env = sim.env(1);
        let node = follower(&env, create(&env, v2));
        node.apply_append(&append(0, 2)).unwrap();
        let before = sim.op_count();
        node.apply_append(&append(2, 2)).unwrap();
        let trace = sim.trace().split_off(before as usize);
        assert_eq!(trace.last().unwrap().kind, TraceKind::SyncDir);
        // The same operations again, and the last one fails.
        sim.set_fault(FaultPlan::FailOp {
            op: sim.op_count() + trace.len() as u64 - 1,
            kind: ErrorKind::StorageFull,
        });
        node.apply_append(&append(4, 2)).unwrap_err();
        assert_eq!(node.replication_status(), (4, 4), "v2={v2}");
        drop(node);
        sim.set_fault(FaultPlan::None);

        let restarted = follower(&env, SegmentSet::open_in(&env, LOG).unwrap().unwrap());
        assert_eq!(restarted.replication_status(), (6, 6), "read back, v2={v2}");
        let first_op = sim.op_count();
        let answer = restarted.apply_append(&append(4, 2)).unwrap();
        assert_eq!(answer.local_committed_offset, 6, "v2={v2}");
        let commits = sim.trace().split_off(first_op as usize);
        assert!(commits.is_empty(), "answered without a commit: {commits:?}");
        drop(restarted);
        sim.crash();
        sim.reboot();
        let log = SegmentSet::open_in(&env, LOG).unwrap().unwrap();
        assert_eq!(log.committed_offset(), 6, "LOST: v2={v2}");
    }
}
