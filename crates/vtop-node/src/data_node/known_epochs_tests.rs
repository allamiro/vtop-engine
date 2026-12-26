//! In both roles a node tells the highest epoch it knows, or that it cannot
//! tell. A node between two roles cannot.

use super::stream_wait_tests::{creation, range, roll, EPOCH, SELF};
use super::*;
use crate::lease_agent::CandidateLocalView;
use vtop_broker::fencing_epochs::{EpochStart, FencingEpochJournal};
use vtop_broker::replication::HighestEpoch;

/// The epoch of a leader that fenced this node and never caught it up.
const FENCED_AT: u64 = 8;

/// A new range of a node that was fenced at [`FENCED_AT`].
fn fenced() -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    // A directory with a history and no segment does not open.
    drop(opened(dir.path()));
    let entry = |epoch, start_offset| EpochStart {
        epoch,
        start_offset,
    };
    let mut journal = history(dir.path());
    journal.record(1, 0).unwrap();
    let leader = [entry(1, 0), entry(FENCED_AT, 10)];
    assert!(journal
        .take_leader_lineage(FENCED_AT, &leader, 0, 0)
        .unwrap());
    dir
}

/// The same, with the mark that its history broke.
fn broken() -> tempfile::TempDir {
    let dir = fenced();
    let mark = history(dir.path()).break_marker();
    std::fs::write(mark.path(), "its epoch history is broken").unwrap();
    dir
}

/// A node that holds a record and lost the history of who wrote it.
fn without_its_history() -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    let (_, follower) = follows(dir.path());
    follower
        .apply_append(&vtop_protocol::ReplicaAppendRequest {
            range: range(),
            fencing_epoch: EPOCH,
            leader_node_id: Uuid::from_u128(0xA0),
            expected_base_offset: 0,
            producer_id: Uuid::from_u128(0xB0),
            producer_epoch: 1,
            first_sequence: 0,
            records: vec![vtop_protocol::ProduceRecord {
                timestamp_millis: 1,
                key: b"k".to_vec(),
                value: b"v".to_vec(),
            }],
        })
        .unwrap();
    drop(follower);
    std::fs::remove_file(dir.path().join("fencing-epochs")).unwrap();
    dir
}

fn history(dir: &Path) -> FencingEpochJournal {
    FencingEpochJournal::open(dir.join("fencing-epochs")).unwrap()
}

fn opened(dir: &Path) -> (SegmentSet, ProducerEpochJournal) {
    let segment = Uuid::from_u128(0xE0);
    let (log, _) = open_range(dir, segment, &range(), roll(), creation(SELF)).unwrap();
    let producers = ProducerEpochJournal::open(dir.join("epochs")).unwrap();
    (log, producers)
}

fn leads(dir: &Path) -> (Arc<dyn ReplicaPeerHandler>, Arc<dyn CandidateSurface>) {
    let (log, producers) = opened(dir);
    let broker = Arc::new(LocalBroker::new(log, producers, range(), EPOCH).unwrap());
    broker.set_fencing_epoch_journal(history(dir));
    let handler = Arc::new(LeaderStatusReplica {
        broker: Arc::clone(&broker),
        node_id: SELF,
        transfer: LeaderSegmentTransferHandler::new(Arc::clone(&broker)),
        transfer_allowed: Default::default(),
        peer_verified: false,
    });
    (handler, broker)
}

fn follows(dir: &Path) -> (Arc<dyn ReplicaPeerHandler>, Arc<InProcessFollower>) {
    let (log, producers) = opened(dir);
    let follower = InProcessFollower::new(
        SELF,
        log,
        producers,
        range(),
        EPOCH,
        MetaFencingEpoch::new(EPOCH),
        ClusterCommittedOffset::new(0),
    )
    .unwrap();
    follower.set_fencing_epoch_journal(history(dir));
    let follower = Arc::new(follower);
    (
        Arc::clone(&follower) as Arc<dyn ReplicaPeerHandler>,
        follower,
    )
}

/// What the node says to others, which is what it says to itself, before and
/// in the role that `handler` and `surface` are.
fn in_the_role(
    handler: Arc<dyn ReplicaPeerHandler>,
    surface: Arc<dyn CandidateSurface>,
) -> vtop_broker::replication::ReplicaEpochs {
    let node = SwitchingReplicaHandler::new(SELF);
    let view = SwitchingLocalView::empty();
    let between = node.known_epochs(&range()).unwrap();
    assert_eq!(between.highest_epoch, HighestEpoch::Unknown);
    assert_eq!(view.highest_epoch(), None);

    node.install(handler);
    view.install(surface);
    let known = node.known_epochs(&range()).unwrap();
    assert_eq!(known.epoch_starts, node.epoch_history(&range()).unwrap());
    let own = view.highest_epoch();
    let own = own.map_or(HighestEpoch::Unknown, HighestEpoch::AtLeast);
    assert_eq!(own, known.highest_epoch, "to itself, and to others");

    let elsewhere = RangeIdentity {
        topic: "other.v1".to_owned(),
        ..range()
    };
    assert!(node.known_epochs(&elsewhere).is_err());
    known
}

fn tells_the_epoch(known: vtop_broker::replication::ReplicaEpochs) {
    assert_eq!(known.highest_epoch, HighestEpoch::AtLeast(FENCED_AT));
    let last = known.epoch_starts.last().map(|last| last.epoch);
    assert!(last < Some(FENCED_AT), "its history names it: {last:?}");
}

fn cannot_tell(known: vtop_broker::replication::ReplicaEpochs) {
    assert_eq!(known.highest_epoch, HighestEpoch::Unknown);
    assert!(known.epoch_starts.is_empty(), "{known:?}");
}

#[test]
fn a_leader_tells_an_epoch_that_its_history_does_not_name() {
    let dir = fenced();
    let (handler, surface) = leads(dir.path());
    tells_the_epoch(in_the_role(handler, surface));
}

#[test]
fn a_follower_tells_an_epoch_that_its_history_does_not_name() {
    let dir = fenced();
    let (handler, surface) = follows(dir.path());
    tells_the_epoch(in_the_role(handler, surface));
}

#[test]
fn a_leader_without_a_usable_history_cannot_tell() {
    for dir in [broken(), without_its_history()] {
        let (handler, surface) = leads(dir.path());
        cannot_tell(in_the_role(handler, surface));
    }
}

#[test]
fn a_follower_without_a_usable_history_cannot_tell() {
    for dir in [broken(), without_its_history()] {
        let (handler, surface) = follows(dir.path());
        cannot_tell(in_the_role(handler, surface));
    }
}
