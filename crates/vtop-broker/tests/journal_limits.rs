//! The two journals of a replica that nothing shortens: how full they are, and
//! what a full producer epoch journal refuses (#727). What a full epoch
//! history does to a range is in vtop-node, `wedged_range/full_history.rs`.

use std::path::Path;
use std::sync::Arc;
use uuid::Uuid;
use vtop_broker::fencing_epochs::FencingEpochJournal;
use vtop_broker::journal_fill::MAX_PRODUCER_EPOCH_ENTRIES;
use vtop_broker::replication::{ClusterCommittedOffset, InProcessFollower, InProcessReplicaSet};
use vtop_broker::{LocalBroker, MetaFencingEpoch, ProducerEpochJournal};
use vtop_log::{ActiveSegment, KeyRange, RangeLineage, SegmentConfigV2, SegmentDescriptorV2};
use vtop_protocol::{
    Durability, Message, ProduceRecord, ProduceRequest, RangeIdentity, ReplicaAppendRequest, Role,
    WireFrame, MAX_REPLICA_EPOCH_STARTS,
};

const LEADER: Uuid = Uuid::from_u128(0xA1);
const EPOCH: u64 = 18;
/// A producer the full journal does not know.
const NEW: u128 = u128::MAX;

fn range() -> RangeIdentity {
    RangeIdentity {
        topic: "events.v1".to_owned(),
        topic_epoch: 1,
        range_id: Uuid::from_u128(0xC1),
        range_generation: 0,
    }
}

fn segment(dir: &Path) -> ActiveSegment {
    let range = range();
    let path = dir.join("range.active");
    if path.exists() {
        return ActiveSegment::recover(path).unwrap();
    }
    let descriptor = SegmentDescriptorV2 {
        segment_id: Uuid::from_u128(0xD1),
        topic: range.topic,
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
    };
    ActiveSegment::create_v2(path, descriptor, SegmentConfigV2::default()).unwrap()
}

fn follower(dir: &Path, node: u128) -> InProcessFollower {
    let follower = InProcessFollower::new(
        Uuid::from_u128(node),
        segment(dir),
        ProducerEpochJournal::open(dir.join("epochs")).unwrap(),
        range(),
        EPOCH,
        MetaFencingEpoch::new(EPOCH),
        ClusterCommittedOffset::new(0),
    )
    .unwrap();
    follower
        .set_fencing_epoch_journal(FencingEpochJournal::open(dir.join("fencing-epochs")).unwrap());
    follower
}

fn leader(dir: &Path, followers: Vec<Arc<InProcessFollower>>) -> LocalBroker {
    LocalBroker::with_replication(
        segment(dir),
        ProducerEpochJournal::open(dir.join("epochs")).unwrap(),
        range(),
        EPOCH,
        MetaFencingEpoch::new(EPOCH),
        LEADER,
        Some(ClusterCommittedOffset::new(0)),
        Some(Arc::new(InProcessReplicaSet::new(followers))),
    )
    .unwrap()
}

fn record() -> Vec<ProduceRecord> {
    vec![ProduceRecord {
        timestamp_millis: 1_000,
        key: b"k".to_vec(),
        value: b"v".to_vec(),
    }]
}

fn append(epoch: u64, producer: u128, producer_epoch: u64, offset: u64) -> ReplicaAppendRequest {
    ReplicaAppendRequest {
        range: range(),
        fencing_epoch: epoch,
        leader_node_id: LEADER,
        expected_base_offset: offset,
        producer_id: Uuid::from_u128(producer),
        producer_epoch,
        first_sequence: 0,
        records: record(),
    }
}

/// The first record of `producer`, acknowledged at a quorum, or why not.
fn produce(leader: &LocalBroker, producer: u128) -> Result<(), String> {
    let request = ProduceRequest {
        range: range(),
        fencing_epoch: EPOCH,
        producer_id: Uuid::from_u128(producer),
        producer_epoch: 1,
        first_sequence: 0,
        durability: Durability::Quorum,
        records: record(),
    };
    let frame = WireFrame {
        request_id: 1,
        stream_id: 1,
        message: Message::ProduceRequest(request),
    };
    match leader.handle(Role::Producer, frame).message {
        Message::ProduceResponse(_) => Ok(()),
        Message::Error(error) => Err(error.message),
        other => panic!("{other:?}"),
    }
}

/// A producer epoch journal with no room: producers 0, 1, 2 and so on, each at
/// epoch 1.
fn fill_the_producer_journal(path: &Path) {
    let mut bytes = b"VTOPEPC1\x00\x01".to_vec();
    for producer in 0..u128::from(MAX_PRODUCER_EPOCH_ENTRIES) {
        let entry = [&producer.to_be_bytes()[..], &1_u64.to_be_bytes()].concat();
        let mut hasher = blake3::Hasher::new();
        hasher.update(b"vtop-producer-epoch-v1\0").update(&entry);
        bytes.extend_from_slice(&entry);
        bytes.extend_from_slice(hasher.finalize().as_bytes());
    }
    assert!(bytes.len() <= 64 << 20 && bytes.len() + 56 > 64 << 20);
    std::fs::write(path, bytes).unwrap();
}

/// Each entry counts once, whoever wrote it: the epoch history grows with each
/// leader and shrinks with a cut of the log, the producer journal grows with
/// each producer and each epoch of one, and a restart reads the same.
#[test]
fn the_fill_is_what_the_journals_hold() {
    let dir = tempfile::tempdir().unwrap();
    let fill = |epochs: u64, producers: u64| {
        (
            epochs as f64 / MAX_REPLICA_EPOCH_STARTS as f64,
            producers as f64 / MAX_PRODUCER_EPOCH_ENTRIES as f64,
        )
    };
    let of = |replica: &InProcessFollower| {
        let fill = replica.journal_fill();
        (fill.epoch_history, fill.producer_epochs)
    };
    let replica = follower(dir.path(), 0xA2);
    assert_eq!(of(&replica), fill(1, 0));
    replica.apply_append(&append(EPOCH, 1, 1, 0)).unwrap();
    replica.apply_append(&append(EPOCH, 2, 1, 1)).unwrap();
    replica.apply_append(&append(EPOCH, 2, 2, 2)).unwrap();
    assert_eq!(of(&replica), fill(1, 3));
    replica.meta_fencing_epoch().set(EPOCH + 1);
    replica.adopt_fencing_epoch(EPOCH + 1);
    replica.adopt_fencing_epoch(EPOCH + 1);
    assert_eq!(of(&replica), fill(2, 3));
    replica.meta_fencing_epoch().set(EPOCH + 2);
    replica.adopt_fencing_epoch(EPOCH + 2);
    assert_eq!(of(&replica), fill(3, 3));
    // The two epochs that wrote nothing go; the one held is filed again.
    replica.truncate_to(2).unwrap();
    assert_eq!(of(&replica), fill(2, 3));
    assert_eq!(replica.epoch_starts().len(), 2);
    drop(replica);
    assert_eq!(of(&follower(dir.path(), 0xA2)), fill(2, 3));
}

/// At the limit the producers the journal knows go on and every new one is
/// refused. So is the marker with which the next leader begins its epoch, and
/// a follower whose journal is full takes no new producer from its leader.
/// The way out is a replica without the old journal, which is what `vtopctl
/// node repair` builds: it copies the log and not this file.
#[test]
fn a_full_producer_journal_refuses_the_next_producer_and_the_next_leader() {
    let dirs: [_; 3] = std::array::from_fn(|_| tempfile::tempdir().unwrap());
    let [led, one, two] = [&dirs[0], &dirs[1], &dirs[2]].map(|dir| dir.path());
    fill_the_producer_journal(&led.join("epochs"));
    std::fs::copy(led.join("epochs"), one.join("epochs")).unwrap();

    let full = Arc::new(follower(one, 0xA2));
    let roomy = Arc::new(follower(two, 0xA3));
    let broker = leader(led, vec![Arc::clone(&full), Arc::clone(&roomy)]);
    assert_eq!(broker.journal_fill().producer_epochs, 1.0);
    assert_eq!(full.journal_fill().producer_epochs, 1.0);

    assert_eq!(produce(&broker, 7), Ok(()));
    let refused = produce(&broker, NEW).unwrap_err();
    assert!(refused.contains("size ceiling"), "{refused}");
    let refused = broker.publish_boundary_marker(EPOCH).unwrap_err();
    assert!(refused.to_string().contains("size ceiling"), "{refused}");
    let (_, refused) = full.apply_append(&append(EPOCH, NEW, 1, 1)).unwrap_err();
    assert!(refused.contains("size ceiling"), "{refused}");
    assert_eq!(broker.journal_fill().producer_epochs, 1.0);

    // The leader is a rebuilt replica; the follower that is still full does
    // not count, and the other one is enough.
    drop(broker);
    std::fs::remove_file(led.join("epochs")).unwrap();
    let broker = leader(led, vec![Arc::clone(&full), Arc::clone(&roomy)]);
    broker.publish_boundary_marker(EPOCH).unwrap();
    assert_eq!(produce(&broker, NEW), Ok(()));
    assert_eq!(full.next_offset(), 1, "it took neither");
    assert_eq!(roomy.next_offset(), 3);
    assert!(broker.journal_fill().producer_epochs < 0.001);
}
