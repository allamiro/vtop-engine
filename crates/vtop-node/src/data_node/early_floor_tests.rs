//! A node asks for what makes an acknowledgement wait for fewer disk syncs in a
//! row (#596). The tests of the log and of the broker say that each is safe.
//!
//! One that only follows and a candidate build their follower in the same place,
//! and every role opens its log in the same one.

use super::stream_wait_tests::{candidate_config_with, creation, range, roll, EPOCH, SELF};
use super::*;
use vtop_protocol::{CommittedHwmUpdate, ProduceRecord, ReplicaAppendRequest};

#[test]
fn the_log_of_a_node_syncs_its_marker_beside_the_records() {
    let dir = tempfile::tempdir().unwrap();
    for start in ["the range is created", "the range is opened again"] {
        let creation = creation(SELF);
        let (set, _) = open_range(dir.path(), SELF, &range(), roll(), creation).expect(start);
        assert!(set.syncs_marker_beside_records(), "{start}");
    }
}

#[tokio::test]
async fn the_follower_of_a_node_stores_a_later_mark_without_another_append() {
    let dir = tempfile::tempdir().unwrap();
    let config = candidate_config_with(dir.path(), "");
    let meta = MetaFencingEpoch::new(EPOCH);
    let follower = open_to_follow(&config, &range(), roll(), &meta).expect("the range opens");
    follower
        .apply_append(&ReplicaAppendRequest {
            range: range(),
            fencing_epoch: EPOCH,
            leader_node_id: Uuid::from_u128(0xA9),
            expected_base_offset: 0,
            producer_id: Uuid::from_u128(0xB0),
            producer_epoch: 1,
            first_sequence: 0,
            records: [1, 2, 3]
                .map(|n| ProduceRecord {
                    timestamp_millis: 1_000,
                    key: b"k".to_vec(),
                    value: vec![n],
                })
                .to_vec(),
        })
        .expect("three records");
    // The first mark is stored at once, with or without the thread.
    for mark in [1, 3] {
        follower
            .observe_hwm(&CommittedHwmUpdate {
                range: range(),
                fencing_epoch: EPOCH,
                committed_high_watermark: mark,
            })
            .expect("the mark is taken");
    }
    let stored = || {
        vtop_broker::committed_floor::CommittedFloorFile::open(dir.path().join("committed-floor"))
            .expect("the floor can be read")
            .floor()
    };
    let began = std::time::Instant::now();
    while stored() != 3 {
        assert!(
            began.elapsed() < Duration::from_secs(20),
            "node {SELF}: the mark 3 arrived, no append followed, and the floor is still {}",
            stored()
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}
