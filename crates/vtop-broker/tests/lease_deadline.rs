//! What a leader does once its lease was not renewed in time (#727).
//!
//! Safety: past its deadline it serves nothing, whoever calls it, because
//! another node may hold the range. Liveness: it goes on at the same epoch as
//! soon as a renewal is told.
//!
//! The broker is the real one, over real files, with its followers in this
//! process. Its lease view reads a clock that the test sets. The deadline can
//! pass between two looks at that clock, which is where a disk or a network
//! that hangs would let it pass.

use std::collections::VecDeque;
use std::path::Path;
use std::sync::{mpsc, Arc, Mutex};
use std::time::Duration;
use tempfile::TempDir;
use uuid::Uuid;
use vtop_broker::fencing_epochs::FencingEpochJournal;
use vtop_broker::lease_term::{LeaseClock, LeaseExpiry, LeaseStanding, LeaseTerm, Moment};
use vtop_broker::replication::{
    CatchUpRead, ClusterCommittedOffset, InProcessFollower, InProcessReplicaSet, LeaderLineage,
    LeaderSegmentTransferHandler, ReplicaPeerHandler, ReplicaQuorumResult, ReplicaSet,
};
use vtop_broker::{LocalBroker, MetaFencingEpoch, ProducerEpochJournal};
use vtop_log::env::Env;
use vtop_log::{
    KeyRange, RangeLineage, RetentionPolicy, SegmentConfig, SegmentConfigV2, SegmentDescriptor,
    SegmentDescriptorV2, SegmentSet,
};
use vtop_protocol::{
    CommittedHwmUpdate, Durability, ErrorCode, ErrorResponse, FetchRequest,
    FetchSegmentChunkRequest, Message, ProduceRecord, ProduceRequest, RangeIdentity,
    ReplicaAppendRequest, Role, SegmentArtifact, WireFrame,
};

const EPOCH: u64 = 7;
const LEASE: Duration = Duration::from_secs(15);
/// The first millisecond at which the leader refuses, counted from the request
/// for the lease, and the first at which it no longer says "try again".
const REFUSES: u64 = 13_000;
const OVER: u64 = 17_000;
const LEADER: Uuid = Uuid::from_u128(0xA1);
const PRODUCER: Uuid = Uuid::from_u128(0xB1);

/// The clock of the lease view, in milliseconds since the test began.
#[derive(Clone)]
struct Clock {
    start: Moment,
    /// Now, and what the clock shows from the second next look on.
    now: Arc<Mutex<(u64, Option<u64>)>>,
}

impl Clock {
    fn new() -> Self {
        Self {
            start: Moment::now(),
            now: Arc::default(),
        }
    }

    fn set(&self, ms: u64) {
        *self.now.lock().unwrap() = (ms, None);
    }

    /// The next look still sees the time as it is, every later one sees `ms`.
    fn passes_after_the_next_look(&self, ms: u64) {
        self.now.lock().unwrap().1 = Some(ms);
    }

    fn at(&self, ms: u64) -> Moment {
        Moment {
            monotonic: self.start.monotonic + Duration::from_millis(ms),
            wall_ms: self.start.wall_ms + ms as i64,
        }
    }

    fn of_the_lease(&self) -> LeaseClock {
        let clock = self.clone();
        LeaseClock::from_fn(move || {
            let mut now = clock.now.lock().unwrap();
            let seen = clock.at(now.0);
            if let Some(next) = now.1.take() {
                now.0 = next;
            }
            seen
        })
    }
}

type DuringARound = Box<dyn FnOnce() + Send>;

/// The followers by call, and what happens before the leader has their answer.
struct Rounds {
    followers: InProcessReplicaSet,
    next: Mutex<VecDeque<DuringARound>>,
}

impl ReplicaSet for Rounds {
    fn replication_factor(&self) -> usize {
        self.followers.replication_factor()
    }

    fn replicate_append_batch(
        &self,
        requests: &[ReplicaAppendRequest],
        leader_committed_offset: u64,
    ) -> ReplicaQuorumResult {
        let result = self
            .followers
            .replicate_append_batch(requests, leader_committed_offset);
        let during = self.next.lock().unwrap().pop_front();
        if let Some(during) = during {
            during();
        }
        result
    }

    fn propagate_committed_hwm(&self, update: &CommittedHwmUpdate) {
        self.followers.propagate_committed_hwm(update);
    }
}

fn range() -> RangeIdentity {
    RangeIdentity {
        topic: "events.v1".to_owned(),
        topic_epoch: 1,
        range_id: Uuid::from_u128(0xC1),
        range_generation: 0,
    }
}

/// A log whose segments hold two of the records here.
fn log(dir: &Path, v2: bool) -> SegmentSet {
    let range = range();
    let lineage = RangeLineage {
        range_id: range.range_id,
        generation: range.range_generation,
        key_range: KeyRange::full(),
        parents: Vec::new(),
    };
    let segment_id = Uuid::from_u128(0xD1);
    if v2 {
        SegmentSet::create_v2_in(
            &Env::real(),
            dir,
            SegmentDescriptorV2 {
                segment_id,
                topic: range.topic,
                topic_epoch: range.topic_epoch,
                lineage,
                base_offset: 0,
                segment_generation: 0,
                creation_node_id: LEADER,
                creation_fencing_epoch: EPOCH,
            },
            SegmentConfigV2 {
                max_segment_records: 2,
                ..SegmentConfigV2::default()
            },
        )
    } else {
        SegmentSet::create_in(
            &Env::real(),
            dir,
            SegmentDescriptor {
                segment_id,
                topic: range.topic,
                topic_epoch: range.topic_epoch,
                lineage,
                base_offset: 0,
            },
            SegmentConfig {
                max_segment_records: 2,
                ..SegmentConfig::default()
            },
        )
    }
    .unwrap()
}

fn epochs(dir: &Path) -> ProducerEpochJournal {
    ProducerEpochJournal::open(dir.join("epochs")).unwrap()
}

fn history(dir: &Path) -> FencingEpochJournal {
    FencingEpochJournal::open(dir.join("fencing-epochs")).unwrap()
}

/// A leader at [`EPOCH`] whose lease was asked for at 0 ms.
struct Range {
    _dirs: Vec<TempDir>,
    clock: Clock,
    view: MetaFencingEpoch,
    broker: Arc<LocalBroker>,
    followers: Vec<Arc<InProcessFollower>>,
    rounds: Option<Arc<Rounds>>,
}

impl Range {
    fn alone() -> Self {
        Self::led_by(false, None)
    }

    fn of_three(v2: bool) -> Self {
        let mut dirs = Vec::new();
        let followers: Vec<_> = [0xA2, 0xA3]
            .into_iter()
            .map(|node| {
                let dir = tempfile::tempdir().unwrap();
                // Nobody tells a follower how long its leader may serve.
                let view = MetaFencingEpoch::new_inactive(0);
                let follower = InProcessFollower::new(
                    Uuid::from_u128(node),
                    log(dir.path(), v2),
                    epochs(dir.path()),
                    range(),
                    0,
                    view.clone(),
                    ClusterCommittedOffset::new(0),
                )
                .unwrap();
                follower.set_fencing_epoch_journal(history(dir.path()));
                follower.adopt_fencing_epoch(EPOCH);
                view.observe_holder(EPOCH, LEADER);
                view.set(EPOCH);
                dirs.push(dir);
                Arc::new(follower)
            })
            .collect();
        let mut led = Self::led_by(v2, Some(followers));
        led._dirs.extend(dirs);
        led
    }

    fn led_by(v2: bool, followers: Option<Vec<Arc<InProcessFollower>>>) -> Self {
        let clock = Clock::new();
        let view = MetaFencingEpoch::new_inactive(0).on_clock(clock.of_the_lease());
        let rounds = followers.as_ref().map(|followers| {
            Arc::new(Rounds {
                followers: InProcessReplicaSet::new(followers.clone()),
                next: Mutex::default(),
            })
        });
        let dir = tempfile::tempdir().unwrap();
        let broker = LocalBroker::with_replication(
            log(dir.path(), v2),
            epochs(dir.path()),
            range(),
            0,
            view.clone(),
            LEADER,
            rounds.is_some().then(|| ClusterCommittedOffset::new(0)),
            rounds.clone().map(|rounds| rounds as Arc<dyn ReplicaSet>),
        )
        .unwrap();
        broker.set_fencing_epoch_journal(history(dir.path()));
        broker.adopt_fencing_epoch(EPOCH);
        broker.begin_tenure(EPOCH, &[]);
        let led = Self {
            _dirs: vec![dir],
            clock,
            view,
            broker: Arc::new(broker),
            followers: followers.unwrap_or_default(),
            rounds,
        };
        led.renewed_at(0);
        led.view.observe_holder(EPOCH, LEADER);
        led.view.set(EPOCH);
        led
    }

    /// Metadata granted a request of this moment, and it is this moment.
    fn renewed_at(&self, ms: u64) {
        self.clock.set(ms);
        let expiry = LeaseExpiry::of_request(self.clock.at(ms), LEASE);
        self.view.observe_term(EPOCH, LeaseTerm::Until(expiry));
    }

    fn during_the_next_round(&self, this: impl FnOnce() + Send + 'static) {
        let rounds = self.rounds.as_ref().unwrap();
        rounds.next.lock().unwrap().push_back(Box::new(this));
    }

    fn produce(&self, sequence: u64) -> Result<u64, ErrorResponse> {
        let frame = WireFrame {
            request_id: sequence + 1,
            stream_id: 1,
            message: Message::ProduceRequest(ProduceRequest {
                range: range(),
                fencing_epoch: EPOCH,
                producer_id: PRODUCER,
                producer_epoch: 1,
                first_sequence: sequence,
                durability: if self.rounds.is_some() {
                    Durability::Quorum
                } else {
                    Durability::LocalFsync
                },
                records: vec![record(sequence)],
            }),
        };
        match self.broker.handle(Role::Producer, frame).message {
            Message::ProduceResponse(response) => Ok(response.outcomes[0].offset),
            Message::Error(refused) => Err(refused),
            other => panic!("a produce was answered with {other:?}"),
        }
    }

    /// How many records a consumer is given from the start of the log.
    fn fetch(&self) -> Result<usize, ErrorResponse> {
        let frame = WireFrame {
            request_id: 1,
            stream_id: 2,
            message: Message::FetchRequest(FetchRequest {
                range: range(),
                fencing_epoch: EPOCH,
                start_offset: self.broker.earliest_offset(),
                max_bytes: 1 << 20,
                max_records: 1_000,
            }),
        };
        match self.broker.handle(Role::Consumer, frame).message {
            Message::FetchResponse(response) => Ok(response.records.len()),
            Message::Error(refused) => Err(refused),
            other => panic!("a fetch was answered with {other:?}"),
        }
    }

    fn records(&self) -> u64 {
        self.broker.local_offsets().1
    }

    fn mark(&self) -> u64 {
        self.broker.cluster_committed().unwrap().get()
    }
}

fn record(sequence: u64) -> ProduceRecord {
    ProduceRecord {
        timestamp_millis: 1_000,
        key: b"k".to_vec(),
        value: format!("value-{sequence}").into_bytes(),
    }
}

/// Refused for the deadline and nothing else, and to be tried again here.
fn is_paused<T: std::fmt::Debug>(answer: Result<T, ErrorResponse>) {
    let refused = answer.expect_err("served past the deadline");
    assert_eq!(refused.code, ErrorCode::Fenced, "{refused:?}");
    assert!(
        refused.message.contains("not renewed in time"),
        "{refused:?}"
    );
    assert!(refused.retryable, "{refused:?}");
}

/// [`is_paused`], for an answer that has no such field.
fn is_late<T: std::fmt::Debug>(answer: Result<T, (ErrorCode, String)>) {
    let (code, message) = answer.expect_err("served past the deadline");
    assert_eq!(code, ErrorCode::Fenced, "{message}");
    assert!(message.contains("not renewed in time"), "{message}");
}

#[test]
fn a_leader_past_its_deadline_writes_nothing() {
    for range in [
        Range::alone(),
        Range::of_three(false),
        Range::of_three(true),
    ] {
        assert_eq!(range.produce(0), Ok(0));
        range.clock.set(REFUSES - 1);
        assert_eq!(range.produce(1), Ok(1));
        range.clock.set(REFUSES);
        is_paused(range.produce(2));
        assert_eq!(range.records(), 2);
        range.renewed_at(REFUSES + 500);
        assert_eq!(range.produce(2), Ok(2), "the same epoch goes on");
    }
}

#[test]
fn a_quorum_that_answers_after_the_deadline_is_not_acknowledged() {
    for v2 in [false, true] {
        let range = Range::of_three(v2);
        assert_eq!(range.produce(0), Ok(0));
        let clock = range.clock.clone();
        range.during_the_next_round(move || clock.set(REFUSES));
        is_paused(range.produce(1));
        assert_eq!(range.records(), 2, "it is in the log");
        for follower in &range.followers {
            assert_eq!(follower.next_offset(), 2, "and on a quorum");
        }
        assert_eq!(range.mark(), 1, "but nobody may see it");
        range.renewed_at(REFUSES + 500);
        assert_eq!(range.produce(1), Ok(1), "the retry finds the same record");
        assert_eq!((range.records(), range.mark()), (2, 2));
    }
}

/// The deadline passes in the fsync, so the round still goes out. No renewal
/// lands, and another node takes the lease: once the followers have answered,
/// or before they were asked.
#[test]
fn an_append_that_a_new_leader_overtakes_is_not_acknowledged() {
    for asked_in_time in [true, false] {
        let range = Range::of_three(false);
        assert_eq!(range.produce(0), Ok(0));
        let (clock, followers) = (range.clock.clone(), range.followers.clone());
        let is_overtaken = move || {
            for follower in &followers {
                follower.fence_locally(EPOCH + 1).expect("the new leader");
            }
        };
        range.clock.passes_after_the_next_look(REFUSES);
        if asked_in_time {
            range.during_the_next_round(move || {
                is_overtaken();
                clock.set(OVER);
            });
            let refused = range.produce(1).unwrap_err();
            assert_eq!(refused.code, ErrorCode::Fenced, "{refused:?}");
            assert!(!refused.retryable, "{refused:?}");
        } else {
            is_overtaken();
            range
                .produce(1)
                .expect_err("the followers have a new leader");
        }
        for follower in &range.followers {
            let expected = 1 + u64::from(asked_in_time);
            assert_eq!(follower.next_offset(), expected);
        }
        assert_eq!((range.records(), range.mark()), (2, 1));
    }
}

#[test]
fn a_disk_that_answers_after_the_deadline_is_not_acknowledged() {
    for range in [
        Range::alone(),
        Range::of_three(false),
        Range::of_three(true),
    ] {
        range.clock.passes_after_the_next_look(REFUSES);
        is_paused(range.produce(0));
        assert_eq!(range.records(), 1, "it is in the log");
        for follower in &range.followers {
            assert_eq!(follower.next_offset(), 1, "a follower has a gap");
        }
        range.renewed_at(REFUSES + 500);
        assert_eq!(range.produce(0), Ok(0));
        assert_eq!(range.records(), 1, "the retry finds the same record");
    }
}

/// A node that hands its range back, in any order with the deadline: the answer
/// is that of the stop, and nothing counts as late.
#[test]
fn a_stop_is_for_good_whatever_becomes_of_the_lease() {
    let is_stopped = |answer: Result<(), ErrorResponse>| {
        let refused = answer.expect_err("answered after the stop");
        assert_eq!(refused.code, ErrorCode::Fenced, "{refused:?}");
        assert!(refused.message.contains("hands its range"), "{refused:?}");
        assert!(!refused.retryable, "{refused:?}");
    };
    for range in [Range::alone(), Range::of_three(false)] {
        assert_eq!(range.produce(0), Ok(0));
        // It comes while the leader is late, and the renewal lands after it.
        range.clock.set(REFUSES);
        range.broker.stop_acknowledging();
        for then in ["late", "over", "renewed"] {
            match then {
                "over" => range.clock.set(OVER),
                "renewed" => range.renewed_at(OVER + 500),
                _ => {}
            }
            is_stopped(range.produce(0).map(drop));
            is_stopped(range.produce(1).map(drop));
            is_stopped(range.fetch().map(drop));
        }
        assert_eq!(range.view.refused_past_the_deadline(), 0);
        assert_eq!(range.records(), 1);
    }
}

/// The append is on its way when the stop comes and the deadline passes.
#[test]
fn an_append_that_meets_a_stop_and_the_deadline_gets_the_answer_of_the_stop() {
    let range = Range::of_three(false);
    let (clock, broker) = (range.clock.clone(), Arc::clone(&range.broker));
    range.during_the_next_round(move || {
        clock.set(REFUSES);
        broker.stop_acknowledging();
    });
    let refused = range.produce(0).unwrap_err();
    assert!(refused.message.contains("hands its range"), "{refused:?}");
    assert!(!refused.retryable, "{refused:?}");
    assert_eq!(range.view.refused_past_the_deadline(), 0);
    assert_eq!(range.mark(), 0);
}

/// The mark says that a majority holds them, and nothing can cut them.
#[test]
fn a_record_below_the_mark_is_acknowledged_without_a_second_look() {
    let range = Range::of_three(false);
    assert_eq!(range.produce(0), Ok(0));
    range.clock.passes_after_the_next_look(REFUSES);
    assert_eq!(range.produce(0), Ok(0));

    // Also when the log goes on above the mark, and there it needs one.
    range.renewed_at(REFUSES + 500);
    for follower in &range.followers {
        follower.set_online(false);
    }
    range.produce(1).expect_err("no quorum");
    assert_eq!((range.records(), range.mark()), (2, 1));
    range
        .clock
        .passes_after_the_next_look(REFUSES + 500 + REFUSES);
    assert_eq!(range.produce(0), Ok(0));
    range.renewed_at(2 * REFUSES + 1_000);
    range.produce(1).expect_err("no quorum");
}

#[test]
fn a_leader_past_its_deadline_reads_nothing() {
    for range in [
        Range::alone(),
        Range::of_three(false),
        Range::of_three(true),
    ] {
        range.produce(0).unwrap();
        assert_eq!(range.fetch(), Ok(1));
        range.clock.passes_after_the_next_look(REFUSES);
        is_paused(range.fetch());
        is_paused(range.fetch());
        range.renewed_at(REFUSES + 500);
        assert_eq!(range.fetch(), Ok(1));
    }
}

#[test]
fn a_leader_past_its_deadline_sends_no_segments() {
    let range = Range::of_three(false);
    range.produce(0).unwrap();
    let peer = Uuid::from_u128(0xA2);
    let handler = LeaderSegmentTransferHandler::new(Arc::clone(&range.broker));
    let id = self::range();
    assert_eq!(handler.seal_tail(peer, &id, EPOCH).unwrap().sealed_end, 1);
    range.produce(1).unwrap();
    let listed = handler.list_sealed_segments(peer, &id, EPOCH).unwrap();
    let [segment] = listed.as_slice() else {
        panic!("one segment is sealed: {listed:?}");
    };
    let chunk = |offset| FetchSegmentChunkRequest {
        range: self::range(),
        fencing_epoch: EPOCH,
        segment_id: segment.segment_id,
        artifact: SegmentArtifact::Segment,
        offset,
        length: 8,
    };
    handler.fetch_segment_chunk(peer, &chunk(0)).unwrap();
    range.clock.set(REFUSES);
    is_late(handler.fetch_segment_chunk(peer, &chunk(8)));
    is_late(handler.list_sealed_segments(peer, &id, EPOCH));
    is_late(handler.seal_tail(peer, &id, EPOCH));
    assert_eq!(range.broker.sealed_segment_handles().len(), 1);
    range.renewed_at(REFUSES + 500);
    handler.fetch_segment_chunk(peer, &chunk(8)).unwrap();
}

#[test]
fn a_leader_past_its_deadline_says_nothing_to_its_followers() {
    let range = Range::of_three(true);
    range.produce(0).unwrap();
    let read = |from| range.broker.read_catch_up(from, 1 << 20);
    let compared = || range.broker.read_to_compare(0, 1 << 20);
    assert!(matches!(read(0), CatchUpRead::Appends(_)));
    assert!(range.broker.leader_lineage().is_some());
    range.clock.set(REFUSES);
    for refused in [read(0), compared()] {
        assert!(
            matches!(&refused, CatchUpRead::Unavailable(why) if why.contains("in time")),
            "{refused:?}"
        );
    }
    assert!(range.broker.leader_lineage().is_none());
    range.renewed_at(REFUSES + 500);
    assert!(matches!(read(0), CatchUpRead::Appends(_)));
    assert!(range.broker.leader_lineage().is_some());
}

/// Before its append, and between its append and the quorum's answer.
#[test]
fn a_leader_past_its_deadline_publishes_no_marker() {
    let range = Range::of_three(true);
    range.clock.set(REFUSES);
    let refused = range.broker.publish_boundary_marker(EPOCH).unwrap_err();
    assert!(refused.to_string().contains("in time"), "{refused}");
    assert_eq!(range.records(), 0);

    range.renewed_at(REFUSES);
    let clock = range.clock.clone();
    range.during_the_next_round(move || clock.set(2 * REFUSES));
    range.broker.publish_boundary_marker(EPOCH).unwrap_err();
    assert_eq!((range.records(), range.mark()), (1, 0));

    range.renewed_at(2 * REFUSES);
    assert_eq!(range.broker.publish_boundary_marker(EPOCH).unwrap(), 1);
    assert_eq!((range.records(), range.mark()), (1, 1));
}

/// The append of a produce, and the one of a marker, whose fsync ends after the
/// deadline: another leader may be reading what would go.
#[test]
fn a_leader_past_its_deadline_deletes_nothing() {
    type Append = fn(&Range);
    let produce: Append = |range| drop(range.produce(6));
    let marker: Append = |range| drop(range.broker.publish_boundary_marker(EPOCH));
    for (what, range, append) in [
        ("alone", Range::alone(), produce),
        ("v1", Range::of_three(false), produce),
        ("v2", Range::of_three(true), produce),
        ("a marker", Range::of_three(true), marker),
    ] {
        for sequence in 0..6 {
            range.produce(sequence).unwrap();
        }
        let policy = RetentionPolicy { max_total_bytes: 1 };
        range.broker.set_retention(Some(policy));
        range.clock.passes_after_the_next_look(REFUSES);
        append(&range);
        assert_eq!(range.records(), 7, "{what}: the append is done");
        assert_eq!(range.broker.earliest_offset(), 0, "{what}");
        range.renewed_at(REFUSES + 500);
        append(&range);
        assert!(range.broker.earliest_offset() > 0, "{what}: it can go now");
    }
}

/// A follower goes by its leader's epoch, also one that is in the same process
/// as the view of a leader that is late: a deadline of its own would only cost
/// the leader acknowledgements.
#[test]
fn a_follower_has_no_deadline() {
    let range = Range::of_three(false);
    range.produce(0).unwrap();
    let dir = tempfile::tempdir().unwrap();
    let follower = InProcessFollower::new(
        Uuid::from_u128(0xA4),
        log(dir.path(), false),
        epochs(dir.path()),
        self::range(),
        EPOCH,
        range.view.clone(),
        ClusterCommittedOffset::new(0),
    )
    .unwrap();
    follower.set_fencing_epoch_journal(history(dir.path()));
    range.clock.set(OVER);
    assert_eq!(range.view.standing(EPOCH), LeaseStanding::Over);

    let starts = range.broker.epoch_starts();
    follower.fence(EPOCH, &starts).expect("a fence");
    let append = |sequence| ReplicaAppendRequest {
        range: self::range(),
        fencing_epoch: EPOCH,
        leader_node_id: LEADER,
        expected_base_offset: sequence,
        producer_id: PRODUCER,
        producer_epoch: 1,
        first_sequence: sequence,
        records: vec![record(sequence)],
    };
    follower.apply_append(&append(0)).expect("an append");
    follower
        .apply_append_batch(&[append(1)])
        .expect("a group of appends");
    follower
        .observe_hwm(&CommittedHwmUpdate {
            range: self::range(),
            fencing_epoch: EPOCH,
            committed_high_watermark: 2,
        })
        .expect("a mark");
    assert_eq!(follower.next_offset(), 2);
}

/// "Try again" ends: a client that is told so stays with this node, and its
/// agent may never run again.
#[test]
fn a_client_is_told_to_try_again_only_while_a_renewal_can_land() {
    let range = Range::alone();
    range.produce(0).unwrap();
    assert_eq!(range.view.refused_past_the_deadline(), 0);
    let mut refused = 0;
    for (at, retryable) in [(REFUSES, true), (OVER - 1, true), (OVER, false)] {
        range.clock.set(at);
        for answer in [range.produce(1).map(drop), range.fetch().map(drop)] {
            let answer = answer.unwrap_err();
            assert_eq!(answer.code, ErrorCode::Fenced, "{at}: {answer:?}");
            assert_eq!(answer.retryable, retryable, "{at}: {answer:?}");
            assert!(answer.message.contains("not renewed in time"), "{answer:?}");
            refused += 1;
        }
        assert_eq!(range.view.refused_past_the_deadline(), refused);
        assert_eq!(range.broker.published_lease(), (EPOCH, false));
    }
    // A lease that is gone is refused as before, and not counted here.
    range.view.clear_lease(EPOCH);
    let answer = range.produce(1).unwrap_err();
    assert!(answer.message.contains("inactive or fenced"), "{answer:?}");
    assert!(!answer.retryable);
    assert_eq!(range.view.refused_past_the_deadline(), refused);
}

/// A node that was restarted before it led has read that it holds the lease, and
/// has not renewed it. How long it runs is not known then: the clock that wrote
/// it down may have been another one.
#[test]
fn a_lease_that_was_only_read_is_not_served() {
    let range = Range::alone();
    range.produce(0).unwrap();
    range.broker.adopt_fencing_epoch(EPOCH + 1);
    range.view.set(EPOCH + 1);
    let fetch = || {
        let frame = WireFrame {
            request_id: 1,
            stream_id: 2,
            message: Message::FetchRequest(FetchRequest {
                range: self::range(),
                fencing_epoch: EPOCH + 1,
                start_offset: 0,
                max_bytes: 1 << 20,
                max_records: 1,
            }),
        };
        range.broker.handle(Role::Consumer, frame).message
    };
    let Message::Error(refused) = fetch() else {
        panic!("served without a term");
    };
    assert_eq!(refused.code, ErrorCode::Fenced);
    assert!(!refused.retryable && refused.message.contains("not renewed its lease"));
    assert_eq!(range.broker.published_lease(), (EPOCH + 1, false));
    assert_eq!(range.view.refused_past_the_deadline(), 0, "it is not late");
    range.view.observe_term(EPOCH + 1, LeaseTerm::NeverLapses);
    assert!(matches!(fetch(), Message::FetchResponse(_)));
    assert_eq!(range.broker.published_lease(), (EPOCH + 1, true));
}

/// An append holds the lease view for as long as its disk takes, and the
/// renewal must not wait for that.
#[test]
fn a_renewal_does_not_wait_for_a_disk_that_hangs() {
    let range = Range::alone();
    range.clock.set(REFUSES);
    let append = range.view.hold_for_test();
    let (told, heard) = mpsc::channel();
    let expiry = LeaseExpiry::of_request(range.clock.at(REFUSES), LEASE);
    let view = range.view.clone();
    std::thread::spawn(move || {
        view.observe_term(EPOCH, LeaseTerm::Until(expiry));
        told.send(view.standing(EPOCH)).unwrap();
    });
    let standing = heard
        .recv_timeout(Duration::from_secs(30))
        .expect("the renewal waits for the append");
    assert_eq!(standing, LeaseStanding::InTime);
    assert_eq!(range.broker.published_lease(), (EPOCH, true));
    drop(append);
}
