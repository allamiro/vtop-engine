//! A leader and a follower whose log syncs the commit marker beside the records
//! (#596), under a power loss at every operation.
//!
//! System model: the machine can lose its power at any instant, and the file
//! system writes back what nobody synced in any order, in part, or not at all.
//! Safety: what either of them answered is on its disk, and a follower's floor
//! is the one that answer promised.

#[path = "../../vtop-log/tests/sync_gate/mod.rs"]
mod sync_gate;

use std::collections::HashSet;
use std::path::Path;
use sync_gate::{gated, what_to_keep, Order};
use uuid::Uuid;
use vtop_broker::committed_floor::CommittedFloorFile;
use vtop_broker::fencing_epochs::FencingEpochJournal;
use vtop_broker::replication::{ClusterCommittedOffset, InProcessFollower};
use vtop_broker::{LocalBroker, MetaFencingEpoch, ProducerEpochJournal};
use vtop_log::env::Env;
use vtop_log::sim::{FaultPlan, SimStorage};
use vtop_log::{LogError, RangeLineage, SegmentConfig, SegmentDescriptor, SegmentSet};
use vtop_protocol::{
    CommittedHwmUpdate, Durability, Message, ProduceRecord, ProduceRequest, RangeIdentity,
    ReplicaAppendRequest, Role, WireFrame,
};

const SEED: u64 = 0x5eed_0598;
const DIR: &str = "/range";
const EPOCH: u64 = 18;
const NODE: Uuid = Uuid::from_u128(0xA2);
const LEADER: Uuid = Uuid::from_u128(0xA1);
const PRODUCER: Uuid = Uuid::from_u128(0xB1);

fn range() -> RangeIdentity {
    RangeIdentity {
        topic: "events.v1".to_owned(),
        topic_epoch: 1,
        range_id: Uuid::from_u128(0xC1),
        range_generation: 0,
    }
}

fn path(name: &str) -> String {
    format!("{DIR}/{name}")
}

fn record(offset: u64) -> Vec<ProduceRecord> {
    vec![ProduceRecord {
        timestamp_millis: 1_000,
        key: b"k".to_vec(),
        value: format!("value-{offset}").into_bytes(),
    }]
}

fn log(env: &Env) -> Result<SegmentSet, LogError> {
    match SegmentSet::open_in(env, DIR) {
        Err(LogError::TailSealedWithoutSuccessor { .. }) => {
            SegmentSet::adopt_in(env, DIR, Uuid::from_u128(0xE2))
        }
        opened => opened.map(|log| log.expect("the range is there")),
    }
}

/// What the outside world was told before the crash.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
struct Told {
    /// Where the last answered write ends.
    acknowledged: u64,
    /// The mark the follower had when that write began.
    mark_before_it: u64,
}

fn floor(env: &Env) -> CommittedFloorFile {
    CommittedFloorFile::open_in(env, path("committed-floor")).expect("the floor can be read")
}

/// Writes of one and of two records to a follower, each followed by the mark
/// over it, through one roll. Without the floor's thread, so that a run is the
/// same every time; its own tests have it.
fn follow(disk: &SimStorage, env: &Env) -> Told {
    let mut told = Told::default();
    let Some(node) = a_follower(env) else {
        return told;
    };
    for count in [1, 2, 1, 2] {
        let mark_before_it = node.cluster_committed().get();
        let requests: Vec<_> = (told.acknowledged..told.acknowledged + count)
            .map(|offset| ReplicaAppendRequest {
                range: range(),
                fencing_epoch: EPOCH,
                leader_node_id: LEADER,
                expected_base_offset: offset,
                producer_id: PRODUCER,
                producer_epoch: 1,
                first_sequence: offset,
                records: record(offset),
            })
            .collect();
        let answer = match requests.as_slice() {
            [one] => node.apply_append(one),
            group => node.apply_append_batch(group),
        };
        let Ok(answer) = answer else {
            break;
        };
        // An answer after the power loss never left the machine.
        if disk.has_crashed() {
            break;
        }
        told = Told {
            acknowledged: answer.local_committed_offset,
            mark_before_it,
        };
        let _ = node.observe_hwm(&CommittedHwmUpdate {
            range: range(),
            fencing_epoch: EPOCH,
            committed_high_watermark: told.acknowledged,
        });
    }
    told
}

fn a_follower(env: &Env) -> Option<InProcessFollower> {
    let mut log = log(env).ok()?;
    log.sync_marker_beside_records();
    let producers = ProducerEpochJournal::open_in(env, path("epochs")).ok()?;
    let floor = CommittedFloorFile::open_in(env, path("committed-floor")).ok()?;
    let (meta, mark) = (
        MetaFencingEpoch::new(EPOCH),
        ClusterCommittedOffset::new(floor.floor()),
    );
    let node = InProcessFollower::new(NODE, log, producers, range(), EPOCH, meta, mark).ok()?;
    node.set_fencing_epoch_journal(FencingEpochJournal::open_in(env, path("fencing-epochs")).ok()?);
    node.set_committed_floor(floor);
    Some(node)
}

/// Six produces to a leader that is the only replica, through one roll, so each
/// answer rests on its own disk alone.
fn lead(disk: &SimStorage, env: &Env) -> Told {
    let mut told = Told::default();
    let Some(node) = a_leader(env) else {
        return told;
    };
    for offset in 0..6 {
        let frame = WireFrame {
            request_id: 1,
            stream_id: 1,
            message: Message::ProduceRequest(ProduceRequest {
                range: range(),
                fencing_epoch: EPOCH,
                producer_id: PRODUCER,
                producer_epoch: 1,
                first_sequence: offset,
                durability: Durability::LocalFsync,
                records: record(offset),
            }),
        };
        let answer = node.handle(Role::Producer, frame).message;
        if !matches!(answer, Message::ProduceResponse(_)) || disk.has_crashed() {
            break;
        }
        told.acknowledged = offset + 1;
    }
    told
}

fn a_leader(env: &Env) -> Option<LocalBroker> {
    let mut log = log(env).ok()?;
    log.sync_marker_beside_records();
    let producers = ProducerEpochJournal::open_in(env, path("epochs")).ok()?;
    let meta = MetaFencingEpoch::new(EPOCH);
    let node = LocalBroker::with_meta_fencing_epoch(log, producers, range(), EPOCH, meta).ok()?;
    node.set_fencing_epoch_journal(FencingEpochJournal::open_in(env, path("fencing-epochs")).ok()?);
    Some(node)
}

fn sweep(role: fn(&SimStorage, &Env) -> Told, order: Order) {
    let disk = SimStorage::new();
    disk.create_dir_all(Path::new(DIR));
    let descriptor = SegmentDescriptor {
        segment_id: Uuid::from_u128(0xE1),
        topic: range().topic,
        topic_epoch: 1,
        lineage: RangeLineage::root(range().range_id),
        base_offset: 0,
    };
    let config = SegmentConfig {
        max_segment_records: 4,
        ..SegmentConfig::default()
    };
    SegmentSet::create_in(&disk.env(SEED), DIR, descriptor, config).expect("a new range");
    let empty = disk.snapshot();
    let run = |plan: FaultPlan| {
        disk.restore(&empty);
        disk.set_fault(plan);
        let (env, gate) = gated(&disk, SEED, order);
        let told = role(&disk, &env);
        gate.change(|seen| assert!(!seen.gave_up, "{plan:?} {order:?}"));
        (told, gate.change(|seen| seen.threads.len()))
    };
    let (told, threads) = run(FaultPlan::None);
    assert_eq!(told.acknowledged, 6, "the workload runs to its end");
    let total = disk.op_count();

    let mut judged = HashSet::new();
    for op in 0..total {
        let mut choices = vec![0];
        let mut next = 0;
        while next < choices.len() {
            let kept = choices[next];
            let plan = FaultPlan::CrashKeeping { op, kept };
            let (told, _) = run(plan);
            assert!(disk.has_crashed(), "{plan:?}");
            if next == 0 {
                choices = what_to_keep(disk.unsynced_at_crash(), 81);
            }
            next += 1;
            disk.reboot();
            if judged.insert((disk.snapshot().to_bundle(), told)) {
                judge(&disk, told, &format!("{plan:?} {order:?} seed={SEED:#x}"));
            }
        }
    }
    // Last, so that a lost record is reported as one.
    assert_eq!(threads, 1, "its markers were synced beside the records");
    println!(
        "{order:?}: {total} operations, {} disks judged",
        judged.len()
    );
}

fn judge(disk: &SimStorage, told: Told, context: &str) {
    let env = disk.env(SEED + 1);
    let mut log = log(&env).unwrap_or_else(|error| {
        panic!("the range does not open: {error} ({context})");
    });
    let end = log.next_offset();
    assert!(
        end >= told.acknowledged,
        "LOST: {told:?}, and the log ends at {end} ({context})"
    );
    let records = log.fetch_through(0, usize::MAX, usize::MAX, end).unwrap();
    assert_eq!(records.records.len() as u64, end, "{context}");
    for held in records.records {
        let wrote = format!("value-{}", held.offset).into_bytes();
        assert_eq!(held.record.value, wrote, "{context}");
    }
    let floor = floor(&env).floor();
    assert!(
        (told.mark_before_it..=end).contains(&floor),
        "{told:?}, the log ends at {end} and the floor is {floor} ({context})"
    );
}

#[test]
fn a_follower_keeps_what_it_answered_when_its_records_are_synced_first() {
    sweep(follow, Order::RecordsFirst);
}

#[test]
fn a_follower_keeps_what_it_answered_when_its_marker_is_synced_first() {
    sweep(follow, Order::MarkerFirst);
}

#[test]
fn a_leader_keeps_what_it_answered_when_its_records_are_synced_first() {
    sweep(lead, Order::RecordsFirst);
}

#[test]
fn a_leader_keeps_what_it_answered_when_its_marker_is_synced_first() {
    sweep(lead, Order::MarkerFirst);
}
