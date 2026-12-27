//! A replica that cannot write or read its own log says so (#727).
//!
//! A leader with a full or failing disk used to answer every request with an
//! error and look healthy otherwise: it kept its lease, and no metric and no
//! log line named the range. These tests refuse writes and damage bytes on a
//! simulated disk, and require what the node exports to follow: set by a
//! storage error and by nothing a client can cause, and cleared by proof that
//! the same operation works again, not by just any request that does.

use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};
use uuid::Uuid;
use vtop_broker::log_health::LogFailing;
use vtop_broker::replication::{
    CatchUpRead, ClusterCommittedOffset, InProcessFollower, InProcessReplicaSet, LeaderLineage,
};
use vtop_broker::{BrokerError, LocalBroker, MetaFencingEpoch, ProducerEpochJournal};
use vtop_log::env::Env;
use vtop_log::sim::{FaultPlan, SimStorage};
use vtop_log::{
    KeyRange, RangeLineage, SegmentConfig, SegmentConfigV2, SegmentDescriptor, SegmentDescriptorV2,
    SegmentSet,
};
use vtop_protocol::{
    Durability, ErrorCode, FetchRequest, Message, ProduceRecord, ProduceRequest, RangeIdentity,
    ReplicaAppendRequest, Role, WireFrame,
};

const EPOCH: u64 = 7;
const NODE: Uuid = Uuid::from_u128(0xA1);
const PRODUCER: Uuid = Uuid::from_u128(0xB1);
const OTHER: Uuid = Uuid::from_u128(0xB2);
const LOG: &str = "/range";
const JOURNAL: &str = "/journal/epochs";

const LEADER_OK: LogFailing = LogFailing {
    append: false,
    read: Some(false),
    producer_epoch: false,
    leader_history: false,
};
const FOLLOWER_OK: LogFailing = LogFailing {
    append: false,
    read: None,
    producer_epoch: false,
    leader_history: false,
};

fn range() -> RangeIdentity {
    RangeIdentity {
        topic: "events.v1".to_owned(),
        topic_epoch: 1,
        range_id: Uuid::from_u128(0xC1),
        range_generation: 0,
    }
}

fn lineage() -> RangeLineage {
    RangeLineage {
        range_id: range().range_id,
        generation: 0,
        key_range: KeyRange::full(),
        parents: Vec::new(),
    }
}

/// The log and the producer epoch journal on disks of their own, so that a
/// test refuses one of them.
struct Disks {
    log: SimStorage,
    journal: SimStorage,
}

impl Disks {
    fn new() -> Self {
        let (log, journal) = (SimStorage::new(), SimStorage::new());
        log.create_dir_all(Path::new(LOG));
        journal.create_dir_all(Path::new("/journal"));
        Self { log, journal }
    }

    fn log_env(&self) -> Env {
        self.log.env(0x5eed_0c04)
    }

    /// Segments so small that a handful of records seals one.
    fn segments(&self) -> SegmentSet {
        SegmentSet::create_in(
            &self.log_env(),
            LOG,
            SegmentDescriptor {
                segment_id: Uuid::from_u128(0xD1),
                topic: range().topic,
                topic_epoch: 1,
                lineage: lineage(),
                base_offset: 0,
            },
            SegmentConfig {
                max_record_bytes: 256,
                max_group_bytes: 512,
                max_segment_bytes: 512,
                max_segment_records: 100,
                index_stride: 2,
            },
        )
        .unwrap()
    }

    fn epochs(&self) -> ProducerEpochJournal {
        ProducerEpochJournal::open_in(&self.journal.env(0x5eed_0c05), JOURNAL).unwrap()
    }

    fn leader(&self) -> LocalBroker {
        LocalBroker::new(self.segments(), self.epochs(), range(), EPOCH).unwrap()
    }

    fn follower(&self) -> InProcessFollower {
        InProcessFollower::new(
            NODE,
            self.segments(),
            self.epochs(),
            range(),
            EPOCH,
            MetaFencingEpoch::new(EPOCH),
            ClusterCommittedOffset::new(0),
        )
        .unwrap()
    }
}

fn fill(disk: &SimStorage) {
    disk.set_fault(FaultPlan::FailOpsFrom {
        op: disk.op_count(),
        kind: std::io::ErrorKind::StorageFull,
    });
}

fn give_space(disk: &SimStorage) {
    disk.set_fault(FaultPlan::None);
}

fn value(sequence: u64) -> Vec<u8> {
    format!("value-{sequence:04}").into_bytes()
}

fn record(value: Vec<u8>) -> ProduceRecord {
    ProduceRecord {
        timestamp_millis: 42,
        key: b"key".to_vec(),
        value,
    }
}

fn produce_value(
    leader: &LocalBroker,
    producer: Uuid,
    sequence: u64,
    value: Vec<u8>,
) -> Result<u64, ErrorCode> {
    let frame = WireFrame {
        request_id: 1,
        stream_id: 1,
        message: Message::ProduceRequest(ProduceRequest {
            range: range(),
            fencing_epoch: EPOCH,
            producer_id: producer,
            producer_epoch: 1,
            first_sequence: sequence,
            durability: Durability::LocalFsync,
            records: vec![record(value)],
        }),
    };
    match leader.handle(Role::Producer, frame).message {
        Message::ProduceResponse(ack) => Ok(ack.outcomes[0].offset),
        Message::Error(problem) => Err(problem.code),
        other => panic!("unexpected answer: {other:?}"),
    }
}

fn produce(leader: &LocalBroker, producer: Uuid, sequence: u64) -> Result<u64, ErrorCode> {
    produce_value(leader, producer, sequence, value(sequence))
}

fn fetch(leader: &LocalBroker, from: u64) -> Result<Vec<Vec<u8>>, ErrorCode> {
    let frame = WireFrame {
        request_id: 1,
        stream_id: 1,
        message: Message::FetchRequest(FetchRequest {
            range: range(),
            fencing_epoch: EPOCH,
            start_offset: from,
            max_bytes: 1 << 20,
            max_records: 1_000,
        }),
    };
    match leader.handle(Role::Consumer, frame).message {
        Message::FetchResponse(batch) => Ok(batch
            .records
            .into_iter()
            .map(|record| record.value)
            .collect()),
        Message::Error(problem) => Err(problem.code),
        other => panic!("unexpected answer: {other:?}"),
    }
}

/// The finding itself. The leader still holds its lease and refuses every
/// write; that has to show, and to end with the first record that lands.
#[test]
fn a_leader_with_a_full_disk_says_so_until_it_writes_a_record_again() {
    let disks = Disks::new();
    let leader = disks.leader();
    for sequence in 0..3 {
        produce(&leader, PRODUCER, sequence).unwrap();
    }
    assert_eq!(leader.log_failing(), LEADER_OK);

    fill(&disks.log);
    for _ in 0..3 {
        assert_eq!(produce(&leader, PRODUCER, 3), Err(ErrorCode::Storage));
        assert!(leader.log_failing().append);
    }
    assert!(leader.meta_fencing_epoch().published().1, "the lease stays");

    // A retry of a record the log holds is acknowledged without a write, and
    // the timer has nothing to try for an append: neither proves anything.
    give_space(&disks.log);
    assert_eq!(produce(&leader, PRODUCER, 2), Ok(2));
    leader.recheck_log();
    assert!(leader.log_failing().append);

    assert_eq!(produce(&leader, PRODUCER, 3), Ok(3));
    assert_eq!(leader.log_failing(), LEADER_OK);
    let held: Vec<_> = (0..4).map(value).collect();
    assert_eq!(fetch(&leader, 0).unwrap(), held, "a record was lost");
}

/// The answer to a record over the limit is a storage error too, and that is
/// the client's to fix.
#[test]
fn a_record_that_is_too_large_does_not_make_the_log_look_broken() {
    let disks = Disks::new();
    let leader = disks.leader();
    let refused = produce_value(&leader, PRODUCER, 0, vec![0; 1_000]);
    assert_eq!(refused, Err(ErrorCode::Storage));
    // A sequence gap, and an offset past the end.
    assert!(produce(&leader, PRODUCER, 5).is_err());
    assert_eq!(fetch(&leader, 400), Ok(Vec::new()));
    assert_eq!(leader.log_failing(), LEADER_OK);
}

/// Flip a byte of `value(sequence)` where it lies on `disk`; again, and it is
/// repaired.
fn damage(disk: &SimStorage, sequence: u64) {
    let wanted = value(sequence);
    let (path, at): (PathBuf, usize) = disk
        .snapshot()
        .files
        .iter()
        .filter(|(path, _)| path.extension().is_some_and(|kind| kind == "segment"))
        .find_map(|(path, bytes)| {
            let at = bytes
                .windows(wanted.len())
                .position(|part| part[1..] == wanted[1..])?;
            Some((path.clone(), at))
        })
        .expect("the record is in a sealed segment");
    disk.corrupt(&path, at, 0x01);
}

/// A leader over a log of several sealed segments, and where its tail begins.
fn leader_with_sealed_segments(disks: &Disks) -> (LocalBroker, u64) {
    let leader = disks.leader();
    for sequence in 0..20 {
        produce(&leader, PRODUCER, sequence).unwrap();
    }
    let sealed = leader.sealed_segment_handles();
    assert!(sealed.len() >= 2, "{} sealed segments", sealed.len());
    let tail = sealed.iter().map(|segment| segment.next_offset).max();
    (leader, tail.unwrap())
}

/// Damage in one place does not end because another place reads: the
/// consumers behind it are still stopped.
#[test]
fn a_failed_read_stands_until_that_read_works_again() {
    let disks = Disks::new();
    let (leader, tail) = leader_with_sealed_segments(&disks);
    let failing = || leader.log_failing().read == Some(true);

    damage(&disks.log, 1);
    assert_eq!(fetch(&leader, 0), Err(ErrorCode::Storage));
    assert!(failing());
    assert!(!leader.log_failing().append, "writes are not affected");

    assert_eq!(fetch(&leader, tail).unwrap().len() as u64, 20 - tail);
    assert!(failing(), "a read elsewhere ended it");
    leader.recheck_log();
    assert!(failing(), "the damage is still there");

    damage(&disks.log, 1);
    assert_eq!(fetch(&leader, 0).unwrap().len(), 20);
    assert_eq!(leader.log_failing(), LEADER_OK);
}

/// The consumer that found the damage may never come back.
#[test]
fn a_failed_read_ends_without_the_consumer_that_found_it() {
    let disks = Disks::new();
    let (leader, _) = leader_with_sealed_segments(&disks);
    damage(&disks.log, 1);
    assert_eq!(fetch(&leader, 0), Err(ErrorCode::Storage));
    damage(&disks.log, 1);
    assert_eq!(leader.log_failing().read, Some(true));
    leader.recheck_log();
    assert_eq!(leader.log_failing(), LEADER_OK);
}

/// No consumer asks for the damaged records, but a follower that is behind
/// needs them and never catches up.
#[test]
fn a_catch_up_that_cannot_read_the_log_is_a_failed_read() {
    let disks = Disks::new();
    let (leader, _) = leader_with_sealed_segments(&disks);
    damage(&disks.log, 1);
    let read = LeaderLineage::read_catch_up(&leader, 0, 1 << 20);
    assert!(matches!(read, CatchUpRead::Unavailable(_)), "{read:?}");
    assert_eq!(leader.log_failing().read, Some(true));
    damage(&disks.log, 1);
    let read = LeaderLineage::read_catch_up(&leader, 0, 1 << 20);
    assert!(matches!(read, CatchUpRead::Appends(_)), "{read:?}");
    assert_eq!(leader.log_failing(), LEADER_OK);
}

/// On a full disk a new producer is refused before the log is asked, so no
/// failed append would ever show it. The producer may give up, too.
#[test]
fn a_refused_producer_epoch_shows_and_ends_without_the_producer() {
    let disks = Disks::new();
    let leader = disks.leader();
    produce(&leader, PRODUCER, 0).unwrap();

    fill(&disks.journal);
    assert_eq!(produce(&leader, OTHER, 0), Err(ErrorCode::Storage));
    let refused = LogFailing {
        producer_epoch: true,
        ..LEADER_OK
    };
    assert_eq!(leader.log_failing(), refused);
    // A producer whose epoch is on disk goes on, and says nothing about it.
    assert_eq!(produce(&leader, PRODUCER, 1), Ok(1));
    assert_eq!(leader.log_failing(), refused);

    give_space(&disks.journal);
    leader.recheck_log();
    assert_eq!(leader.log_failing(), LEADER_OK);
    assert_eq!(produce(&leader, OTHER, 0), Ok(2));

    // The try wrote the journal: a restart reads back what was admitted, and
    // nothing else.
    disks.journal.crash();
    disks.journal.reboot();
    let reopened = disks.epochs();
    assert_eq!(reopened.current(PRODUCER), Some(1));
    assert_eq!(reopened.current(OTHER), Some(1));
}

/// The try writes the journal to a new file and renames it into place. After
/// an error behind the rename the broker still held the old file, which no
/// name leads to: it took the next epoch there, acknowledged it, and the next
/// open did not find it.
#[test]
fn a_recheck_that_fails_at_any_step_loses_no_epoch_taken_after_it() {
    let refused = || {
        let disks = Disks::new();
        let leader = disks.leader();
        produce(&leader, PRODUCER, 0).unwrap();
        // The journal asks for its length, then writes. The entry is cut out
        // again, so the open file is still good.
        disks.journal.set_fault(FaultPlan::FailOp {
            op: disks.journal.op_count() + 1,
            kind: std::io::ErrorKind::StorageFull,
        });
        assert_eq!(produce(&leader, OTHER, 0), Err(ErrorCode::Storage));
        give_space(&disks.journal);
        let next = disks.journal.op_count();
        (disks, leader, next)
    };
    let (disks, leader, first) = refused();
    leader.recheck_log();
    assert_eq!(leader.log_failing(), LEADER_OK);
    let steps = disks.journal.op_count() - first;
    assert!(steps >= 6, "the try took {steps} steps");

    let fail_at = |step, crash| {
        let (disks, leader, first) = refused();
        disks.journal.set_fault(FaultPlan::FailOp {
            op: first + step,
            kind: std::io::ErrorKind::Other,
        });
        leader.recheck_log();
        give_space(&disks.journal);
        // One try a second.
        let started = Instant::now();
        while let Err(code) = produce(&leader, OTHER, 0) {
            assert!(started.elapsed() < Duration::from_secs(10), "{code:?}");
            std::thread::sleep(Duration::from_millis(100));
        }
        assert_eq!(leader.log_failing(), LEADER_OK, "step {step}");
        // A crash also undoes a rename whose directory was never synced.
        if crash {
            disks.journal.crash();
            disks.journal.reboot();
        }
        let reopened = disks.epochs();
        let context = format!("step {step}, crash {crash}");
        assert_eq!(reopened.current(PRODUCER), Some(1), "{context}");
        assert_eq!(reopened.current(OTHER), Some(1), "{context}");
    };
    std::thread::scope(|scope| {
        for step in 0..steps {
            scope.spawn(move || fail_at(step, true));
            scope.spawn(move || fail_at(step, false));
        }
    });
}

/// A try on a disk that is still full changes nothing.
#[test]
fn a_recheck_on_a_disk_that_is_still_full_leaves_the_epoch_refused() {
    let disks = Disks::new();
    let leader = disks.leader();
    produce(&leader, PRODUCER, 0).unwrap();
    fill(&disks.journal);
    assert_eq!(produce(&leader, OTHER, 0), Err(ErrorCode::Storage));
    leader.recheck_log();
    assert!(leader.log_failing().producer_epoch);
    give_space(&disks.journal);
    disks.journal.crash();
    disks.journal.reboot();
    let reopened = disks.epochs();
    assert_eq!(reopened.current(PRODUCER), Some(1));
    assert_eq!(reopened.current(OTHER), None);
}

/// The marker of a promotion is a record too: a new leader on a full disk
/// refuses reads until it is written.
#[test]
fn a_boundary_marker_the_disk_refuses_is_a_failed_append() {
    let disks = Disks::new();
    let log = SegmentSet::create_v2_in(
        &disks.log_env(),
        LOG,
        SegmentDescriptorV2 {
            segment_id: Uuid::from_u128(0xD2),
            topic: range().topic,
            topic_epoch: 1,
            lineage: lineage(),
            base_offset: 0,
            segment_generation: 0,
            creation_node_id: NODE,
            creation_fencing_epoch: EPOCH,
        },
        SegmentConfigV2::default(),
    )
    .unwrap();
    let leader = LocalBroker::with_replication(
        log,
        disks.epochs(),
        range(),
        EPOCH,
        MetaFencingEpoch::new(EPOCH),
        NODE,
        Some(ClusterCommittedOffset::new(0)),
        Some(std::sync::Arc::new(InProcessReplicaSet::new(Vec::new()))),
    )
    .unwrap();
    fill(&disks.log);
    let refused = leader.publish_boundary_marker(EPOCH);
    assert!(
        matches!(refused, Err(BrokerError::Segment(_))),
        "{refused:?}"
    );
    assert!(leader.log_failing().append);
    give_space(&disks.log);
    assert_eq!(leader.publish_boundary_marker(EPOCH).unwrap(), 1);
    assert_eq!(leader.log_failing(), LEADER_OK);
}

fn replicated(base: u64, producer: Uuid, sequence: u64) -> ReplicaAppendRequest {
    ReplicaAppendRequest {
        range: range(),
        fencing_epoch: EPOCH,
        leader_node_id: Uuid::from_u128(0xA9),
        expected_base_offset: base,
        producer_id: producer,
        producer_epoch: 1,
        first_sequence: sequence,
        records: vec![record(value(sequence))],
    }
}

/// A follower whose disk is full holds the range at one copy less. One append
/// and a group of them take different paths to the disk.
#[test]
fn a_follower_with_a_full_disk_says_so_until_it_takes_a_record_again() {
    for group in [1, 2] {
        let disks = Disks::new();
        let follower = disks.follower();
        follower.apply_append(&replicated(0, PRODUCER, 0)).unwrap();
        assert_eq!(follower.log_failing(), FOLLOWER_OK);

        let appends: Vec<_> = (1..=group)
            .map(|sequence| replicated(sequence, PRODUCER, sequence))
            .collect();
        fill(&disks.log);
        let (code, _) = follower.apply_append_batch(&appends).unwrap_err();
        assert_eq!(code, ErrorCode::Storage);
        let failing = LogFailing {
            append: true,
            ..FOLLOWER_OK
        };
        assert_eq!(follower.log_failing(), failing, "a group of {group}");

        // The leader sends what the follower has already: no write.
        give_space(&disks.log);
        let again = [replicated(0, PRODUCER, 0), replicated(0, PRODUCER, 0)];
        follower.apply_append_batch(&again).unwrap();
        assert_eq!(follower.log_failing(), failing, "a group of {group}");

        follower.apply_append_batch(&appends).unwrap();
        assert_eq!(follower.log_failing(), FOLLOWER_OK, "a group of {group}");
        assert_eq!(follower.next_offset(), group + 1);
    }
}

/// The new leader may never send the record whose producer epoch the disk
/// refused, so the next append of anybody tries the journal again.
#[test]
fn a_followers_refused_producer_epoch_ends_with_the_next_append() {
    for group in [1, 2] {
        let disks = Disks::new();
        let follower = disks.follower();
        follower.apply_append(&replicated(0, PRODUCER, 0)).unwrap();
        fill(&disks.journal);
        assert!(follower.apply_append(&replicated(1, OTHER, 0)).is_err());
        assert!(follower.log_failing().producer_epoch);
        give_space(&disks.journal);
        let appends: Vec<_> = (1..=group)
            .map(|sequence| replicated(sequence, PRODUCER, sequence))
            .collect();
        follower.apply_append_batch(&appends).unwrap();
        assert_eq!(follower.log_failing(), FOLLOWER_OK, "a group of {group}");
    }
}
