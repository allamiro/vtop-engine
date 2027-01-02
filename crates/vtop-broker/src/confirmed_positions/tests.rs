use super::*;
use crate::fencing_epochs::FencingEpochJournal;
use crate::replication::{ClusterCommittedOffset, ReplicaQuorumResult};
use crate::{MetaFencingEpoch, ProducerEpochJournal};
use std::sync::Arc;
use uuid::Uuid;
use vtop_log::{ActiveSegment, KeyRange, RangeLineage, SegmentConfigV2, SegmentDescriptorV2};
use vtop_protocol::{
    CommittedHwmUpdate, Durability, Message, ProduceRecord, ProduceRequest, RangeIdentity,
    ReplicaAppendRequest, Role, WireFrame,
};

const EPOCH: u64 = 7;
const LEADER: Uuid = Uuid::from_u128(0xA1);
const NEAR: Uuid = Uuid::from_u128(0xF1);
const FAR: Uuid = Uuid::from_u128(0xF2);

/// Followers that store everything, and confirmed what the test says.
struct Followers {
    confirmed: Mutex<Vec<(Uuid, u64)>>,
    recorded: Mutex<Vec<(u64, Option<Vec<FollowerPosition>>)>>,
    asked: Mutex<u32>,
}

impl ReplicaSet for Followers {
    fn replication_factor(&self) -> usize {
        1 + self.confirmed.lock().unwrap().len()
    }

    fn replicate_append_batch(
        &self,
        _requests: &[ReplicaAppendRequest],
        _leader_committed_offset: u64,
    ) -> ReplicaQuorumResult {
        ReplicaQuorumResult {
            follower_acks: self.replication_factor() - 1,
            replication_factor: self.replication_factor(),
        }
    }

    fn propagate_committed_hwm(&self, _update: &CommittedHwmUpdate) {}

    fn confirmed_under(&self, _epoch: u64) -> Option<Vec<(Uuid, u64)>> {
        *self.asked.lock().unwrap() += 1;
        Some(self.confirmed.lock().unwrap().clone())
    }

    fn confirmed_recorded(&self, epoch: u64, positions: Option<&[FollowerPosition]>) {
        let positions = positions.map(<[FollowerPosition]>::to_vec);
        self.recorded.lock().unwrap().push((epoch, positions));
    }
}

struct Leading {
    broker: LocalBroker,
    followers: Arc<Followers>,
    mark: ClusterCommittedOffset,
    lease: MetaFencingEpoch,
    dir: tempfile::TempDir,
}

fn range() -> RangeIdentity {
    RangeIdentity {
        topic: "events.v1".to_owned(),
        topic_epoch: 1,
        range_id: Uuid::from_u128(0xC1),
        range_generation: 0,
    }
}

fn leading(confirmed: &[(Uuid, u64)]) -> Leading {
    let dir = tempfile::tempdir().unwrap();
    let range = range();
    let log = ActiveSegment::create_v2(
        dir.path().join("range.active"),
        SegmentDescriptorV2 {
            segment_id: Uuid::from_u128(0xD1),
            topic: range.topic.clone(),
            topic_epoch: range.topic_epoch,
            lineage: RangeLineage {
                range_id: range.range_id,
                generation: range.range_generation,
                key_range: KeyRange::full(),
                parents: Vec::new(),
            },
            base_offset: 0,
            segment_generation: 0,
            creation_node_id: LEADER,
            creation_fencing_epoch: EPOCH,
        },
        SegmentConfigV2::default(),
    )
    .unwrap();
    let followers = Arc::new(Followers {
        confirmed: Mutex::new(confirmed.to_vec()),
        recorded: Mutex::default(),
        asked: Mutex::default(),
    });
    let mark = ClusterCommittedOffset::new(0);
    let lease = MetaFencingEpoch::new(EPOCH);
    let broker = LocalBroker::with_replication(
        log,
        ProducerEpochJournal::open(dir.path().join("epochs")).unwrap(),
        range,
        EPOCH,
        lease.clone(),
        LEADER,
        Some(mark.clone()),
        Some(Arc::clone(&followers) as Arc<dyn ReplicaSet>),
    )
    .unwrap();
    Leading {
        broker,
        followers,
        mark,
        lease,
        dir,
    }
}

impl Leading {
    /// One acknowledged record.
    fn write(&self, epoch: u64, sequence: u64) {
        let request = ProduceRequest {
            range: range(),
            fencing_epoch: epoch,
            producer_id: Uuid::from_u128(1),
            producer_epoch: 1,
            first_sequence: sequence,
            durability: Durability::Quorum,
            records: vec![ProduceRecord {
                timestamp_millis: 1_000,
                key: b"k".to_vec(),
                value: b"v".to_vec(),
            }],
        };
        let frame = WireFrame {
            request_id: 1,
            stream_id: 1,
            message: Message::ProduceRequest(request),
        };
        let answer = self.broker.handle(Role::Producer, frame).message;
        assert!(matches!(answer, Message::ProduceResponse(_)), "{answer:?}");
    }
}

fn at(offset: u64, epoch: u64) -> ConfirmedOffset {
    ConfirmedOffset { offset, epoch }
}

fn position(node_uuid: Uuid, confirmed: ConfirmedOffset) -> FollowerPosition {
    FollowerPosition {
        node_uuid,
        confirmed,
    }
}

#[test]
fn a_report_names_every_follower_and_none_above_the_mark() {
    let leading = leading(&[(NEAR, 3), (FAR, 0)]);
    let history = FencingEpochJournal::open(leading.dir.path().join("fencing-epochs")).unwrap();
    leading.broker.set_fencing_epoch_journal(history);
    let of = |epoch| leading.broker.confirmed_positions(epoch);
    // Nothing was written yet.
    assert_eq!(
        of(EPOCH),
        Some(PositionsReport {
            log_end: 0,
            mark: at(0, 0),
            followers: vec![position(NEAR, at(0, 0)), position(FAR, at(0, 0))],
        })
    );

    leading.write(EPOCH, 0);
    leading.write(EPOCH, 1);
    let report = of(EPOCH).unwrap();
    assert_eq!((report.log_end, report.mark), (2, at(2, EPOCH)));
    assert_eq!(report.followers[0], position(NEAR, at(2, EPOCH)));
    assert_eq!(report.followers[1], position(FAR, at(0, 0)));
    assert_eq!(of(EPOCH + 1), None);

    // The epoch is that of the record, not that of the grant.
    leading.lease.set(EPOCH + 1);
    leading.broker.adopt_fencing_epoch(EPOCH + 1);
    *leading.followers.confirmed.lock().unwrap() = vec![(NEAR, 2), (FAR, 3)];
    leading.write(EPOCH + 1, 2);
    let report = of(EPOCH + 1).unwrap();
    assert_eq!((report.log_end, report.mark), (3, at(3, EPOCH + 1)));
    assert_eq!(report.followers[0], position(NEAR, at(2, EPOCH)));
    assert_eq!(report.followers[1], position(FAR, at(3, EPOCH + 1)));
    assert_eq!(of(EPOCH), None);

    // Followers can have a record before this leader has it on its own disk.
    leading.mark.advance_to(9);
    let report = of(EPOCH + 1).unwrap();
    assert_eq!((report.log_end, report.mark), (3, at(3, EPOCH + 1)));

    leading.broker.stop_acknowledging();
    assert_eq!(of(EPOCH + 1), None);
}

/// Metadata takes the lease from a leader whose log ends below the mark. So one
/// that cannot read where its log ends, because an append holds it, must not guess.
#[test]
fn a_report_waits_for_no_append_and_does_not_make_up_where_the_log_ends() {
    let leading = leading(&[(NEAR, 9), (FAR, 9)]);
    leading.write(EPOCH, 0);
    let log_ends = |epoch| {
        let report = leading.broker.confirmed_positions(epoch)?;
        Some((report.log_end, report.mark.offset))
    };
    let held = leading.broker.state.lock().unwrap();
    assert_eq!(log_ends(EPOCH), None);
    drop(held);
    // A follower that went back waits for a report once it was asked for one, and
    // there is none.
    assert_eq!(*leading.followers.asked.lock().unwrap(), 0);
    assert_eq!(log_ends(EPOCH), Some((1, 1)));
    assert_eq!(*leading.followers.asked.lock().unwrap(), 1);

    leading.write(EPOCH, 1);
    let held = leading.broker.state.lock().unwrap();
    // As it was seen last, and the mark no higher.
    assert_eq!(log_ends(EPOCH), Some((1, 1)));
    // Nor is a history that cannot be read now.
    let history = leading.broker.fencing_epoch_journal.lock().unwrap();
    assert_eq!(log_ends(EPOCH), Some((1, 1)));
    drop((held, history));
    assert_eq!(log_ends(EPOCH), Some((2, 2)));

    // What was seen under one grant says nothing under the next.
    leading.broker.adopt_fencing_epoch(EPOCH + 1);
    let held = leading.broker.state.lock().unwrap();
    assert_eq!(log_ends(EPOCH + 1), None);
    drop(held);
}

#[test]
fn a_range_without_followers_has_nothing_to_report() {
    let leading = leading(&[]);
    leading.write(EPOCH, 0);
    assert_eq!(leading.broker.confirmed_positions(EPOCH), None);
}

#[test]
fn what_metadata_took_reaches_the_followers() {
    let leading = leading(&[(NEAR, 1), (FAR, 0)]);
    leading.write(EPOCH, 0);
    let report = leading.broker.confirmed_positions(EPOCH).unwrap();
    let broker = &leading.broker;
    broker.confirmed_positions_recorded(EPOCH, Some(&report));
    broker.confirmed_positions_recorded(EPOCH, None);
    assert_eq!(
        *leading.followers.recorded.lock().unwrap(),
        [(EPOCH, Some(report.followers)), (EPOCH, None)]
    );
}
