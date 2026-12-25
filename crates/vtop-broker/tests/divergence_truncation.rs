//! Repairing a replica that diverged from the range's current leadership
//! (#240).
//!
//! The failure being fixed: a follower fsyncs the leader's appends before that
//! leader has a quorum. Depose the leader mid-flight and the follower is left
//! holding records no quorum ever agreed to. The new leader's appends then
//! collide with them at every offset, the follower refuses each one, and
//! retrying cannot help — the mismatch is on disk. Before this, that replica
//! was stranded until an operator restored its data directory from a peer.
//!
//! Repair is a truncation to the point where the two replicas provably agree,
//! which comes from comparing epoch vectors rather than offsets. These tests
//! drive that end to end and pin the two bounds that keep it from becoming a
//! data-loss tool: never below the acknowledged high-water mark, and never on
//! a broker with no replication at all.

use std::sync::Arc;
use tempfile::TempDir;
use uuid::Uuid;
use vtop_broker::fencing_epochs::{EpochStart, FencingEpochJournal};
use vtop_broker::replication::{ClusterCommittedOffset, InProcessFollower, ReplicaPeerHandler};
use vtop_broker::{BrokerError, MetaFencingEpoch, ProducerEpochJournal};
use vtop_log::sim::{FaultPlan, SimStorage};
use vtop_log::{
    ActiveSegment, KeyRange, RangeLineage, RetentionPolicy, SegmentConfig, SegmentDescriptor,
    SegmentSet,
};
use vtop_protocol::{ErrorCode, ProduceRecord, RangeIdentity, ReplicaAppendRequest};

const FOLLOWER: Uuid = Uuid::from_u128(0xA2);
const OLD_LEADER: Uuid = Uuid::from_u128(0xA1);
const NEW_LEADER: Uuid = Uuid::from_u128(0xA9);
const PRODUCER: Uuid = Uuid::from_u128(0xB1);
const OLD_EPOCH: u64 = 18;
const NEW_EPOCH: u64 = 19;

fn range_identity() -> RangeIdentity {
    RangeIdentity {
        topic: "events.v1".to_owned(),
        topic_epoch: 1,
        range_id: Uuid::from_u128(0xC1),
        range_generation: 0,
    }
}

fn open_segment(dir: &TempDir, range: &RangeIdentity) -> ActiveSegment {
    ActiveSegment::create(
        dir.path().join("range.active"),
        descriptor(range),
        SegmentConfig::default(),
    )
    .unwrap()
}

fn descriptor(range: &RangeIdentity) -> SegmentDescriptor {
    SegmentDescriptor {
        segment_id: Uuid::from_u128(0xE1),
        topic: range.topic.clone(),
        topic_epoch: range.topic_epoch,
        lineage: RangeLineage {
            range_id: range.range_id,
            generation: range.range_generation,
            key_range: KeyRange::full(),
            parents: Vec::new(),
        },
        base_offset: 0,
    }
}

struct Follower {
    _dir: TempDir,
    range: RangeIdentity,
    node: Arc<InProcessFollower>,
    cluster_committed: ClusterCommittedOffset,
    meta: MetaFencingEpoch,
}

impl Follower {
    /// Metadata mints a new epoch and the follower observes it — in that
    /// order, which is the order the real system uses. A follower that adopted
    /// an epoch metadata had not granted would be serving on its own authority.
    fn grant(&self, epoch: u64) {
        self.meta.set(epoch);
        self.node.adopt_fencing_epoch(epoch);
    }
}

fn follower() -> Follower {
    let dir = tempfile::tempdir().unwrap();
    let segment = open_segment(&dir, &range_identity());
    follower_over(dir, segment.into())
}

fn follower_over(dir: TempDir, segment: SegmentSet) -> Follower {
    let range = range_identity();
    let epochs = ProducerEpochJournal::open(dir.path().join("epochs")).unwrap();
    let cluster_committed = ClusterCommittedOffset::new(0);
    let meta = MetaFencingEpoch::new(OLD_EPOCH);
    let node = Arc::new(
        InProcessFollower::new(
            FOLLOWER,
            segment,
            epochs,
            range.clone(),
            OLD_EPOCH,
            meta.clone(),
            cluster_committed.clone(),
        )
        .unwrap(),
    );
    node.set_fencing_epoch_journal(
        FencingEpochJournal::open(dir.path().join("fencing-epochs")).unwrap(),
    );
    Follower {
        _dir: dir,
        range,
        node,
        cluster_committed,
        meta,
    }
}

/// Append `count` records at `base` under `epoch`, as a leader would.
fn replicate(f: &Follower, epoch: u64, leader: Uuid, base: u64, count: u64) {
    for index in 0..count {
        let sequence = base + index;
        let request = ReplicaAppendRequest {
            range: f.range.clone(),
            fencing_epoch: epoch,
            leader_node_id: leader,
            expected_base_offset: sequence,
            producer_id: PRODUCER,
            producer_epoch: 1,
            first_sequence: sequence,
            records: vec![ProduceRecord {
                timestamp_millis: 1_000,
                key: b"k".to_vec(),
                value: format!("v{sequence}").into_bytes(),
            }],
        };
        f.node
            .apply_append(&request)
            .unwrap_or_else(|error| panic!("replicate {sequence}: {error:?}"));
    }
}

/// The whole arc: a follower takes records from a leader that is then deposed,
/// the new leader's history disagrees, and the follower truncates to the
/// divergence point and accepts the new leader's appends. Since #599 the new
/// leader's first append over the diverged tail does the truncation itself.
#[test]
fn a_diverged_follower_truncates_and_rejoins_the_new_leader() {
    let f = follower();

    // Epoch 18 writes ten records; the first five reached a quorum.
    replicate(&f, OLD_EPOCH, OLD_LEADER, 0, 10);
    f.cluster_committed.advance_to(5);
    assert_eq!(f.node.next_offset(), 10);
    assert_eq!(
        f.node.epoch_starts(),
        vec![EpochStart {
            epoch: OLD_EPOCH,
            start_offset: 0
        }],
        "the follower recorded where epoch 18 began on its disk"
    );

    // The new leader also holds epoch 18 from 0, but its epoch 19 begins at 5 —
    // it never saw the five records this follower took after the quorum stopped
    // following. Everything below 5 was written under identical leadership.
    let new_leader_history = [
        EpochStart {
            epoch: OLD_EPOCH,
            start_offset: 0,
        },
        EpochStart {
            epoch: NEW_EPOCH,
            start_offset: 5,
        },
    ];

    // The follower's own vector stops at epoch 18, so it is a prefix of the
    // leader's: they agree as far as the follower can vouch for, and the tail
    // above that is what has to go.
    let divergence = f
        .node
        .epoch_starts()
        .first()
        .map(|_| new_leader_history[1].start_offset)
        .expect("history known");
    assert_eq!(divergence, 5);

    f.grant(NEW_EPOCH);
    let collision = ReplicaAppendRequest {
        range: f.range.clone(),
        fencing_epoch: NEW_EPOCH,
        leader_node_id: NEW_LEADER,
        expected_base_offset: 5,
        producer_id: PRODUCER,
        producer_epoch: 1,
        first_sequence: 5,
        records: vec![ProduceRecord {
            timestamp_millis: 2_000,
            key: b"k".to_vec(),
            value: b"from-new-leader".to_vec(),
        }],
    };

    // Once #261's gap, asserted here so it could not change unnoticed: the
    // follower ACKED this append as an idempotent retry, because it was
    // durable through the batch end, while it held a DIFFERENT record at
    // offset 5, and the leader counted it toward a quorum. The follower now
    // compares the record it holds at 5 with the leader's (#599): other bytes
    // at an offset at its high-water mark, where nothing was acknowledged, is
    // a conflict, so it discards its records from 5 and takes the leader's.
    // That is the truncation to the divergence point, done by the append.
    let ack = f
        .node
        .apply_append(&collision)
        .expect("the follower should discard its diverged tail and take the new leader's record");
    assert_eq!(ack.local_committed_offset, 6);
    assert_eq!(f.node.next_offset(), 6);
}

/// The bound that keeps this from being a data-loss tool.
///
/// Records below the cluster high-water mark were acknowledged to producers.
/// Discarding them is not repair, and a caller that computes a target below it
/// has made an error that must surface rather than be executed.
#[test]
fn truncation_below_the_acknowledged_high_water_mark_is_refused() {
    let f = follower();
    replicate(&f, OLD_EPOCH, OLD_LEADER, 0, 10);
    f.cluster_committed.advance_to(7);

    let error = f.node.truncate_to(4).expect_err("must refuse");
    assert!(
        matches!(
            error,
            BrokerError::TruncationBelowAcknowledged {
                requested: 4,
                high_watermark: 7
            }
        ),
        "unexpected error: {error:?}"
    );
    assert_eq!(
        f.node.next_offset(),
        10,
        "a refused truncation must not have moved the log"
    );

    // At the high-water mark exactly is allowed: nothing acknowledged is lost.
    assert_eq!(f.node.truncate_to(7).unwrap().records_removed, 3);
}

/// Truncation drops the epoch entries whose records are gone, so the follower
/// stops claiming a history it no longer has.
#[test]
fn truncation_drops_the_epoch_entries_it_invalidated() {
    let f = follower();
    replicate(&f, OLD_EPOCH, OLD_LEADER, 0, 4);
    f.grant(NEW_EPOCH);
    replicate(&f, NEW_EPOCH, NEW_LEADER, 4, 4);

    assert_eq!(
        f.node.epoch_starts(),
        vec![
            EpochStart {
                epoch: OLD_EPOCH,
                start_offset: 0
            },
            EpochStart {
                epoch: NEW_EPOCH,
                start_offset: 4
            },
        ]
    );

    f.node.truncate_to(2).unwrap();

    assert_eq!(
        f.node.epoch_starts(),
        vec![
            EpochStart {
                epoch: OLD_EPOCH,
                start_offset: 0
            },
            EpochStart {
                epoch: NEW_EPOCH,
                start_offset: 2
            },
        ],
        "epoch 19's records are gone, but the replica still HOLDS epoch 19 and will write \
         under it at the new tail — so its entry must be re-anchored there rather than \
         dropped. Without this the next records would be attributed to epoch 18."
    );
    assert_eq!(
        f.node.epoch_starts().len(),
        2,
        "re-anchoring must not leave the stale start_offset 4 behind"
    );
}

/// A disk that fails in the middle of a cut across segments, and comes back
/// later. The follower used to panic at every request from then on, a fence, a
/// status, an append, until its process was restarted. Now it refuses them
/// while the disk fails, and then finishes the cut by itself, the epoch history
/// included: reopening the range alone would leave the history naming epochs
/// at offsets that are gone.
#[test]
fn a_follower_finishes_a_cut_that_its_disk_refused() {
    const CUT: u64 = 2;
    let root = std::path::Path::new("/range");
    let starts = |second: u64| {
        [(OLD_EPOCH, 0), (NEW_EPOCH, second)].map(|(epoch, start_offset)| EpochStart {
            epoch,
            start_offset,
        })
    };
    let started = |fault: Option<u64>| {
        let sim = SimStorage::new();
        sim.create_dir_all(root);
        let config = SegmentConfig {
            max_segment_records: CUT,
            ..SegmentConfig::default()
        };
        let env = sim.env(0x5eed_0240);
        let set = SegmentSet::create_in(&env, root, descriptor(&range_identity()), config);
        let f = follower_over(tempfile::tempdir().unwrap(), set.unwrap());
        replicate(&f, OLD_EPOCH, OLD_LEADER, 0, 4);
        f.grant(NEW_EPOCH);
        replicate(&f, NEW_EPOCH, NEW_LEADER, 4, 3);
        let first = sim.op_count();
        if let Some(op) = fault {
            let kind = std::io::ErrorKind::Other;
            sim.set_fault(FaultPlan::FailOpsFrom { op, kind });
        }
        let outcome = f.node.truncate_to(CUT);
        (sim, env, f, first, outcome)
    };
    let (sim, _, _, first, clean) = started(None);
    clean.unwrap();
    let mut refused = 0;
    // Who comes first once the disk is back.
    for first_call in ["status", "fence", "watcher", "append"] {
        for op in first..sim.op_count() {
            let context = format!("{first_call} op={op}");
            let (sim, env, f, _, outcome) = started(Some(op));
            assert!(outcome.is_err(), "{context}");
            let status = || f.node.status(&f.range);
            // The metrics, which are not refused.
            f.node.try_local_offsets().unwrap();
            f.node.try_log_start_offset().unwrap();
            if let Err((code, _)) = status() {
                assert_eq!(code, ErrorCode::Storage, "{context}");
                assert_eq!(f.node.fence_locally(NEW_EPOCH).unwrap_err().0, code);
                assert!(f.node.epoch_starts().is_empty(), "{context}");
                refused += 1;
            } else {
                // Refused before anything was touched: all of it is there.
                assert_eq!(f.node.next_offset(), 7, "{context}");
                assert_eq!(f.node.epoch_starts(), starts(4), "{context}");
                continue;
            }

            sim.set_fault(FaultPlan::None);
            match first_call {
                "status" => assert_eq!(status().unwrap().next_offset, CUT, "{context}"),
                "fence" => assert_eq!(f.node.fence_locally(NEW_EPOCH).unwrap(), CUT, "{context}"),
                "watcher" => assert!(!f.node.adopt_fencing_epoch(NEW_EPOCH), "{context}"),
                _ => {}
            }
            if first_call != "append" {
                assert_eq!(f.node.epoch_starts(), starts(CUT), "{context}");
            }
            replicate(&f, NEW_EPOCH, NEW_LEADER, CUT, 3);
            assert_eq!(f.node.epoch_starts(), starts(CUT), "{context}");
            drop(f);
            let reopened = SegmentSet::open_in(&env, root).unwrap().unwrap();
            assert_eq!(reopened.next_offset(), CUT + 3, "{context}");
        }
    }
    assert!(refused > 0, "the disk failed in the middle of a cut");
}

/// The leader restarts inside its epoch without its last records and writes
/// others at their offsets (#599). The follower cuts its own there, and its
/// disk fails in the middle. The file could then be shorter than the follower
/// believed, and it acknowledged the leader's records on the offsets alone:
/// they counted towards the quorum, and it did not hold them. An answer that
/// acknowledges the record must mean that a power loss leaves it there.
#[test]
fn a_cut_that_fails_never_acknowledges_what_the_follower_does_not_hold() {
    const CUT: u64 = 4;
    let root = std::path::Path::new("/range");
    let sent = |range: &RangeIdentity| ReplicaAppendRequest {
        range: range.clone(),
        fencing_epoch: OLD_EPOCH,
        leader_node_id: OLD_LEADER,
        expected_base_offset: CUT,
        producer_id: PRODUCER,
        producer_epoch: 1,
        first_sequence: CUT,
        records: vec![ProduceRecord {
            timestamp_millis: 1_000,
            key: b"k".to_vec(),
            value: b"written after the restart".to_vec(),
        }],
    };
    let started = |fault: FaultPlan| {
        let sim = SimStorage::new();
        sim.create_dir_all(root);
        let env = sim.env(0x5eed_0599);
        let (range, config) = (range_identity(), SegmentConfig::default());
        let set = SegmentSet::create_in(&env, root, descriptor(&range), config).unwrap();
        let f = follower_over(tempfile::tempdir().unwrap(), set);
        replicate(&f, OLD_EPOCH, OLD_LEADER, 0, 8);
        let first = sim.op_count();
        sim.set_fault(fault);
        let answer = f.node.apply_append(&sent(&f.range));
        (sim, env, f, first, answer)
    };
    let (sim, _, _, first, clean) = started(FaultPlan::None);
    assert_eq!(clean.unwrap().local_committed_offset, CUT + 1);
    let (kind, last) = (std::io::ErrorKind::Other, sim.op_count());
    let mut refused = 0;
    for op in first..last {
        for fault in [
            FaultPlan::FailOp { op, kind },
            FaultPlan::FailOpsFrom { op, kind },
        ] {
            // The leader sends it again and again. The disk is back for the
            // third time.
            for times in 1..=3 {
                let context = format!("{fault:?}, sent {times} time(s)");
                let (sim, env, f, _, mut answer) = started(fault);
                for time in 2..=times {
                    if time == 3 {
                        sim.set_fault(FaultPlan::None);
                    }
                    answer = f.node.apply_append(&sent(&f.range));
                }
                if let Err(error) = answer {
                    assert!(times < 3, "it has to recover ({context}): {error:?}");
                    refused += 1;
                    continue;
                }
                drop(f);
                sim.crash();
                sim.reboot();
                sim.set_fault(FaultPlan::None);
                let mut log = SegmentSet::open_in(&env, root).unwrap().unwrap();
                let end = log.next_offset();
                let held = log.fetch_through(0, usize::MAX, usize::MAX, end).unwrap();
                let values: Vec<_> = held.records.iter().map(|r| &r.record.value[..]).collect();
                let expected: [&[u8]; 5] =
                    [b"v0", b"v1", b"v2", b"v3", b"written after the restart"];
                assert_eq!(values, expected, "{context}");
            }
        }
    }
    assert!(refused > 0, "the disk failed in the middle of a cut");
}

/// The leader comes back with an old log and writes new records at offsets that
/// the follower's retention has already taken. The follower has nothing to
/// compare them with, and it used to acknowledge each one without holding it.
/// A retry of a record that retention took is still acknowledged.
#[test]
fn a_new_record_below_the_followers_log_start_is_not_acknowledged() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("range");
    std::fs::create_dir(&root).unwrap();
    let config = SegmentConfig {
        max_segment_records: 2,
        ..SegmentConfig::default()
    };
    let env = vtop_log::env::Env::real();
    let set = SegmentSet::create_in(&env, &root, descriptor(&range_identity()), config).unwrap();
    let f = follower_over(dir, set);
    replicate(&f, OLD_EPOCH, OLD_LEADER, 0, 8);
    f.cluster_committed.advance_to(8);
    f.node
        .set_retention(Some(RetentionPolicy { max_total_bytes: 1 }));
    replicate(&f, OLD_EPOCH, OLD_LEADER, 8, 1);
    let start = f.node.try_log_start_offset().unwrap();
    assert!(
        start > 1,
        "retention took nothing: the log starts at {start}"
    );

    replicate(&f, OLD_EPOCH, OLD_LEADER, 1, 1);
    let new = ReplicaAppendRequest {
        range: f.range.clone(),
        fencing_epoch: OLD_EPOCH,
        leader_node_id: OLD_LEADER,
        expected_base_offset: 1,
        producer_id: Uuid::from_u128(0xB2),
        producer_epoch: 1,
        first_sequence: 0,
        records: vec![ProduceRecord {
            timestamp_millis: 1_000,
            key: b"k".to_vec(),
            value: b"new".to_vec(),
        }],
    };
    let (code, why) = f.node.apply_append(&new).expect_err("it does not hold it");
    assert_eq!(code, ErrorCode::InvalidRequest, "{why}");
    assert!(why.contains("missing acknowledged records"), "{why}");
    assert_eq!(f.node.next_offset(), 9);
}

/// Re-anchoring is skipped for the "no grant yet" sentinel: a replica holding
/// epoch 0 has never been granted anything and must not claim to own the tail.
#[test]
fn truncation_does_not_anchor_the_never_granted_sentinel() {
    let range = range_identity();
    let dir = tempfile::tempdir().unwrap();
    let cluster_committed = ClusterCommittedOffset::new(0);
    let meta = MetaFencingEpoch::new(0);
    let node = Arc::new(
        InProcessFollower::new(
            FOLLOWER,
            open_segment(&dir, &range),
            ProducerEpochJournal::open(dir.path().join("epochs")).unwrap(),
            range.clone(),
            0,
            meta.clone(),
            cluster_committed.clone(),
        )
        .unwrap(),
    );
    node.set_fencing_epoch_journal(
        FencingEpochJournal::open(dir.path().join("fencing-epochs")).unwrap(),
    );

    node.truncate_to(0).unwrap();

    assert!(
        node.epoch_starts().is_empty(),
        "epoch 0 never wrote a record and must not appear in the vector"
    );
}

/// A truncation interrupted by a crash finishes on the next open.
///
/// The log is truncated before the vector, so the window leaves entries whose
/// start offset sits past the log's tail. Reconstructed here by truncating the
/// segment alone and then reattaching the untouched journal — which is the
/// state a crash between the two steps leaves on disk.
#[test]
fn an_interrupted_truncation_is_completed_when_the_journal_is_reattached() {
    let range = range_identity();
    let dir = tempfile::tempdir().unwrap();
    let journal_path = dir.path().join("fencing-epochs");
    let cluster_committed = ClusterCommittedOffset::new(0);

    {
        let meta = MetaFencingEpoch::new(OLD_EPOCH);
        let node = Arc::new(
            InProcessFollower::new(
                FOLLOWER,
                open_segment(&dir, &range),
                ProducerEpochJournal::open(dir.path().join("epochs")).unwrap(),
                range.clone(),
                OLD_EPOCH,
                meta.clone(),
                cluster_committed.clone(),
            )
            .unwrap(),
        );
        node.set_fencing_epoch_journal(FencingEpochJournal::open(&journal_path).unwrap());
        let f = Follower {
            _dir: tempfile::tempdir().unwrap(),
            range: range.clone(),
            node: node.clone(),
            cluster_committed: cluster_committed.clone(),
            meta,
        };
        replicate(&f, OLD_EPOCH, OLD_LEADER, 0, 4);
        f.grant(NEW_EPOCH);
        replicate(&f, NEW_EPOCH, NEW_LEADER, 4, 4);
    }

    // The journal on disk claims epoch 19 starts at 4. Reopen against a log
    // that was truncated to 2 — the crash window.
    let mut segment = ActiveSegment::recover(dir.path().join("range.active")).unwrap();
    segment.truncate_to(2).unwrap();
    drop(segment);

    let node = Arc::new(
        InProcessFollower::new(
            FOLLOWER,
            ActiveSegment::recover(dir.path().join("range.active")).unwrap(),
            ProducerEpochJournal::open(dir.path().join("epochs")).unwrap(),
            range,
            OLD_EPOCH,
            MetaFencingEpoch::new(OLD_EPOCH),
            cluster_committed,
        )
        .unwrap(),
    );
    node.set_fencing_epoch_journal(FencingEpochJournal::open(&journal_path).unwrap());

    assert_eq!(
        node.epoch_starts(),
        vec![EpochStart {
            epoch: OLD_EPOCH,
            start_offset: 0
        }],
        "an entry starting past the log's tail cannot be true and must be dropped on open"
    );
    // The repair must be durable, not just applied in memory.
    assert_eq!(
        FencingEpochJournal::open(&journal_path).unwrap().entries(),
        &[EpochStart {
            epoch: OLD_EPOCH,
            start_offset: 0
        }]
    );
}

/// An entry AT the tail is the normal state of a replica granted an epoch it
/// has not yet written under, and must survive reattachment.
#[test]
fn an_epoch_recorded_at_the_tail_is_not_mistaken_for_an_interrupted_truncation() {
    let f = follower();
    replicate(&f, OLD_EPOCH, OLD_LEADER, 0, 4);
    // Granted, recorded at the tail, nothing written under it yet.
    f.grant(NEW_EPOCH);

    assert_eq!(
        f.node.epoch_starts().last().copied(),
        Some(EpochStart {
            epoch: NEW_EPOCH,
            start_offset: 4
        }),
        "a start at the tail is a grant not yet used, not a claim past the end"
    );
}

/// #656 review: a follower holding records with no epoch history - the
/// replica an attested promotion recovers - is seeded with the attested
/// epoch from offset 0, durably; a second call finds the history and leaves
/// it alone.
#[test]
fn an_attested_history_is_seeded_on_a_follower_with_records_and_no_history() {
    let range = range_identity();
    let dir = tempfile::tempdir().unwrap();
    let segment = open_segment(&dir, &range);
    let epochs = ProducerEpochJournal::open(dir.path().join("epochs")).unwrap();
    let meta = MetaFencingEpoch::new(OLD_EPOCH);
    let node = Arc::new(
        InProcessFollower::new(
            FOLLOWER,
            segment,
            epochs,
            range.clone(),
            OLD_EPOCH,
            meta.clone(),
            ClusterCommittedOffset::new(0),
        )
        .unwrap(),
    );
    let f = Follower {
        _dir: dir,
        range,
        node,
        cluster_committed: ClusterCommittedOffset::new(0),
        meta,
    };
    // Records first, the journal after: a log whose records predate its
    // epoch history.
    replicate(&f, OLD_EPOCH, OLD_LEADER, 0, 5);
    f.node.set_fencing_epoch_journal(
        FencingEpochJournal::open(f._dir.path().join("fencing-epochs")).unwrap(),
    );
    assert!(f.node.epoch_starts().is_empty(), "precondition: no history");
    f.grant(NEW_EPOCH);
    assert!(
        f.node.epoch_starts().is_empty(),
        "adoption at the tail writes none"
    );

    assert!(f.node.adopt_attested_history(NEW_EPOCH).unwrap());
    let seeded = vec![EpochStart {
        epoch: NEW_EPOCH,
        start_offset: 0,
    }];
    assert_eq!(f.node.epoch_starts(), seeded);
    assert!(!f.node.adopt_attested_history(NEW_EPOCH).unwrap());
    assert_eq!(f.node.epoch_starts(), seeded);
    assert_eq!(
        FencingEpochJournal::open(f._dir.path().join("fencing-epochs"))
            .unwrap()
            .entries(),
        seeded.as_slice(),
        "the seed did not survive a reopen"
    );
}
