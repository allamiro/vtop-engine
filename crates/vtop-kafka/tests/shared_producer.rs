//! Producers without idempotence share one native producer and one sequence.
//! A refusal that comes after the append (no quorum, an ended lease) leaves
//! the records of one client in the log, and the clients after it must not pay
//! for that.
//!
//! The broker is the real one, with two followers in this process.

use std::collections::VecDeque;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::{mpsc, Arc, Mutex};
use std::time::Duration;
use tempfile::TempDir;
use uuid::Uuid;
use vtop_broker::inherited::Rival;
use vtop_broker::lease_term::{LeaseExpiry, LeaseTerm, Moment};
use vtop_broker::replication::{
    ClusterCommittedOffset, InProcessFollower, InProcessReplicaSet, ReplicaQuorumResult, ReplicaSet,
};
use vtop_broker::{LocalBroker, MetaFencingEpoch, ProducerEpochJournal};
use vtop_kafka::{
    Appended, Bridge, ErrorCode, NativeBridge, NativeBridgeConfig, Record, RecordBatch, Sequenced,
};
use vtop_log::{
    ActiveSegment, KeyRange, RangeLineage, SegmentConfig, SegmentConfigV2, SegmentDescriptor,
    SegmentDescriptorV2,
};
use vtop_protocol::{
    CommittedHwmUpdate, Durability, FetchRequest, Message, RangeIdentity, ReplicaAppendRequest,
    Role, WireFrame,
};

const TOPIC: &str = "events";
const EPOCH: u64 = 18;
const LEADER: Uuid = Uuid::from_u128(0xA1);
const PRODUCER: Uuid = Uuid::from_u128(0xB1);

/// What happens to one round of replication. The leader has the records in its
/// log by then.
enum Round {
    Reached,
    /// No follower gets it.
    Lost,
    /// The followers get it, and this happens before the leader answers.
    Then(Box<dyn FnOnce() + Send>),
    /// It says that it began, waits for the word to go on, and is then lost.
    Waits(mpsc::Sender<()>, mpsc::Receiver<()>),
}

struct Rounds {
    followers: InProcessReplicaSet,
    /// The next ones; every round after them is reached.
    next: Mutex<VecDeque<Round>>,
    count: Mutex<usize>,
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
        *self.count.lock().unwrap() += 1;
        let round = self.next.lock().unwrap().pop_front();
        let lost = ReplicaQuorumResult {
            follower_acks: 0,
            replication_factor: self.replication_factor(),
        };
        match &round {
            Some(Round::Lost) => return lost,
            Some(Round::Waits(began, go_on)) => {
                began.send(()).unwrap();
                go_on.recv().unwrap();
                return lost;
            }
            _ => {}
        }
        let result = self
            .followers
            .replicate_append_batch(requests, leader_committed_offset);
        if let Some(Round::Then(this)) = round {
            this();
        }
        result
    }

    fn propagate_committed_hwm(&self, update: &CommittedHwmUpdate) {
        self.followers.propagate_committed_hwm(update);
    }
}

struct Cluster {
    _dirs: Vec<TempDir>,
    range: RangeIdentity,
    meta: MetaFencingEpoch,
    broker: Arc<LocalBroker>,
    followers: Vec<Arc<InProcessFollower>>,
    rounds: Arc<Rounds>,
    bridge: NativeBridge,
}

#[derive(Clone, Copy, Debug)]
enum Format {
    V1,
    V2,
}

fn segment(dir: &TempDir, id: u128, range: &RangeIdentity, format: Format) -> ActiveSegment {
    let path = dir.path().join("range.active");
    let segment_id = Uuid::from_u128(id);
    let lineage = RangeLineage {
        range_id: range.range_id,
        generation: range.range_generation,
        key_range: KeyRange::full(),
        parents: Vec::new(),
    };
    match format {
        Format::V1 => ActiveSegment::create(
            path,
            SegmentDescriptor {
                segment_id,
                topic: range.topic.clone(),
                topic_epoch: range.topic_epoch,
                lineage,
                base_offset: 0,
            },
            SegmentConfig::default(),
        ),
        Format::V2 => ActiveSegment::create_v2(
            path,
            SegmentDescriptorV2 {
                segment_id,
                topic: range.topic.clone(),
                topic_epoch: range.topic_epoch,
                lineage,
                base_offset: 0,
                segment_generation: 0,
                creation_node_id: LEADER,
                creation_fencing_epoch: EPOCH,
            },
            SegmentConfigV2::default(),
        ),
    }
    .unwrap()
}

fn cluster(format: Format, max_append_records: usize) -> Cluster {
    let range = RangeIdentity {
        topic: "events.v1".to_owned(),
        topic_epoch: 1,
        range_id: Uuid::from_u128(0xC1),
        range_generation: 0,
    };
    let meta = MetaFencingEpoch::new(EPOCH);
    let mut dirs = Vec::new();
    let mut replica = |id: u128| {
        let dir = tempfile::tempdir().unwrap();
        let segment = segment(&dir, id, &range, format);
        let epochs = ProducerEpochJournal::open(dir.path().join("epochs")).unwrap();
        dirs.push(dir);
        (segment, epochs)
    };
    let (log, epochs) = replica(0xD1);
    let followers: Vec<_> = [0xA2, 0xA3]
        .into_iter()
        .map(|node| {
            let (log, epochs) = replica(0xE0 + node);
            Arc::new(
                InProcessFollower::new(
                    Uuid::from_u128(node),
                    log,
                    epochs,
                    range.clone(),
                    EPOCH,
                    meta.clone(),
                    ClusterCommittedOffset::new(0),
                )
                .unwrap(),
            )
        })
        .collect();
    let rounds = Arc::new(Rounds {
        followers: InProcessReplicaSet::new(followers.clone()),
        next: Mutex::default(),
        count: Mutex::default(),
    });
    let broker = Arc::new(
        LocalBroker::with_replication(
            log,
            epochs,
            range.clone(),
            EPOCH,
            meta.clone(),
            LEADER,
            Some(ClusterCommittedOffset::new(0)),
            Some(Arc::clone(&rounds) as Arc<dyn ReplicaSet>),
        )
        .unwrap(),
    );
    let bridge = NativeBridge::new(
        Arc::clone(&broker),
        NativeBridgeConfig {
            topic: TOPIC.to_owned(),
            producer_id: PRODUCER,
            durability: Durability::Quorum,
            fetch_max_records: 1024,
            max_append_records,
            max_append_bytes: 4 << 20,
        },
    )
    .unwrap();
    Cluster {
        _dirs: dirs,
        range,
        meta,
        broker,
        followers,
        rounds,
        bridge,
    }
}

impl Cluster {
    fn online(&self, online: bool) {
        for follower in &self.followers {
            follower.set_online(online);
        }
    }

    fn next_rounds(&self, rounds: impl IntoIterator<Item = Round>) {
        self.rounds.next.lock().unwrap().extend(rounds);
    }

    /// The offset a client without idempotence is given for `values`.
    fn produce(&self, values: &[&str]) -> Result<i64, ErrorCode> {
        self.produce_as(values, None)
    }

    fn produce_as(&self, values: &[&str], who: Option<Sequenced>) -> Result<i64, ErrorCode> {
        self.bridge
            .produce(TOPIC, &[batch(values)], who)
            .map(|appended: Appended| appended.base_offset)
    }

    /// The end of the leader's log, acknowledged or not.
    fn log_end(&self) -> u64 {
        self.broker.local_offsets().1
    }

    /// What a consumer reads, from the start.
    fn read(&self) -> Vec<String> {
        let answer = self.broker.handle(
            Role::Consumer,
            WireFrame {
                request_id: 1,
                stream_id: 1,
                message: Message::FetchRequest(FetchRequest {
                    range: self.range.clone(),
                    fencing_epoch: self.broker.held_fencing_epoch(),
                    start_offset: 0,
                    max_bytes: 1 << 20,
                    max_records: 1024,
                }),
            },
        );
        match answer.message {
            Message::FetchResponse(batch) => batch
                .records
                .into_iter()
                .map(|record| String::from_utf8(record.value).unwrap())
                .collect(),
            other => panic!("expected records, got {other:?}"),
        }
    }
}

fn batch(values: &[&str]) -> RecordBatch {
    RecordBatch {
        base_offset: 0,
        producer_id: -1,
        producer_epoch: -1,
        base_sequence: -1,
        records: values
            .iter()
            .enumerate()
            .map(|(index, value)| Record {
                offset: index as i64,
                timestamp_millis: 1_700_000_000_000,
                key: None,
                value: Some(value.as_bytes().to_vec()),
                headers: Vec::new(),
            })
            .collect(),
    }
}

/// The quorum is lost for one client and comes back. The records of the next
/// one are taken, whatever they are, in both formats of the log.
#[test]
fn a_lost_quorum_refuses_no_other_client() {
    for format in [Format::V1, Format::V2] {
        let c = cluster(format, 4096);
        assert_eq!(c.produce(&["before"]), Ok(0));
        c.online(false);
        assert_eq!(c.produce(&["a"]), Err(ErrorCode::RequestTimedOut));
        assert_eq!(
            c.log_end(),
            2,
            "{format:?}: the refusal came after the append"
        );
        assert_eq!(
            c.read(),
            ["before"],
            "and nobody is told that it is written"
        );
        c.online(true);
        assert_eq!(c.produce(&["b", "b2"]), Ok(2), "{format:?}");
        assert_eq!(c.read(), ["before", "a", "b", "b2"], "{format:?}");
        // The first client's retry finds another set after its own. It is
        // written again, as after any time-out without idempotence.
        assert_eq!(c.produce(&["a"]), Ok(4), "{format:?}");
        assert_eq!(c.read(), ["before", "a", "b", "b2", "a"], "{format:?}");
    }
}

/// A quorum that stays away: every client is told to retry, and the log grows
/// by the one set that was appended first, not by each try. No producer epoch
/// is spent. Then every retry is taken.
#[test]
fn a_long_loss_leaves_one_set_in_the_log() {
    let c = cluster(Format::V2, 4096);
    c.online(false);
    for _ in 0..50 {
        for client in ["a", "b", "c"] {
            assert_eq!(c.produce(&[client]), Err(ErrorCode::RequestTimedOut));
        }
    }
    assert_eq!(c.log_end(), 1);
    c.online(true);
    // The same set once more: this is the retry of what is in the log, and it
    // is not written twice.
    assert_eq!(c.produce(&["a"]), Ok(0));
    assert_eq!(c.log_end(), 1);
    assert_eq!(c.produce(&["b"]), Ok(1));
    assert_eq!(c.produce(&["c"]), Ok(2));
    // It was answered once. The same records again are another set.
    assert_eq!(c.produce(&["a"]), Ok(3));
    assert_eq!(c.read(), ["a", "b", "c", "a"]);
    assert_eq!(
        c.broker.producer_epoch_of(PRODUCER),
        Some(c.bridge.producer_epoch())
    );
}

/// The lease ends between the append and its answer, and the same leader has
/// it again afterwards.
#[test]
fn a_lease_that_ends_during_the_append_refuses_no_other_client() {
    let c = cluster(Format::V2, 4096);
    let meta = c.meta.clone();
    c.next_rounds([Round::Then(Box::new(move || meta.suspend(EPOCH)))]);
    assert_eq!(c.produce(&["a"]), Err(ErrorCode::NotLeaderOrFollower));
    assert_eq!(c.log_end(), 1);
    c.meta.set(EPOCH);
    assert_eq!(c.produce(&["b"]), Ok(1));
    assert_eq!(c.read(), ["a", "b"]);
}

/// The leader's last granted request for its lease of 15 s was made so long ago.
fn asked_for_the_lease(meta: &MetaFencingEpoch, seconds_ago: i64) {
    let mut made = Moment::now();
    made.wall_ms -= seconds_ago * 1_000;
    let expiry = LeaseExpiry::of_request(made, Duration::from_secs(15));
    meta.observe_term(EPOCH, LeaseTerm::Until(expiry));
}

/// The renewal is late, and the deadline passes between the append and its
/// answer. The lease is not lost: the bridge stays, and goes on with it.
#[test]
fn a_renewal_that_is_late_during_the_append_refuses_no_other_client() {
    for format in [Format::V1, Format::V2] {
        let c = cluster(format, 4096);
        asked_for_the_lease(&c.meta, 0);
        let meta = c.meta.clone();
        c.next_rounds([Round::Then(Box::new(move || {
            asked_for_the_lease(&meta, 14)
        }))]);
        assert_eq!(c.produce(&["a"]), Err(ErrorCode::NotLeaderOrFollower));
        assert_eq!(c.log_end(), 1, "{format:?}: it is in the log");
        assert_eq!(c.produce(&["b"]), Err(ErrorCode::NotLeaderOrFollower));
        assert_eq!(c.log_end(), 1, "{format:?}: nothing is written after it");
        asked_for_the_lease(&c.meta, 0);
        assert_eq!(c.produce(&["b"]), Ok(1), "{format:?}");
        assert_eq!(c.read(), ["a", "b"], "{format:?}");
    }
}

/// Two sets of an idempotent producer are under way. The first is refused while
/// the renewal is late, the second arrives after it. The second waits for the
/// retry of the first, and is not called out of order.
#[test]
fn a_late_renewal_keeps_the_order_of_an_idempotent_producer() {
    let c = cluster(Format::V2, 4096);
    let at = |first_sequence| {
        Some(Sequenced {
            producer_id: 7,
            producer_epoch: 0,
            first_sequence,
        })
    };
    asked_for_the_lease(&c.meta, 0);
    assert_eq!(c.produce_as(&["1"], at(0)), Ok(0));
    asked_for_the_lease(&c.meta, 14);
    let late = c.produce_as(&["2"], at(1));
    assert_eq!(late, Err(ErrorCode::NotLeaderOrFollower));
    asked_for_the_lease(&c.meta, 0);
    let early = c.produce_as(&["3"], at(2));
    assert_eq!(early, Err(ErrorCode::RequestTimedOut), "it waits its turn");
    assert_eq!(c.produce_as(&["2"], at(1)), Ok(1));
    assert_eq!(c.produce_as(&["3"], at(2)), Ok(2));
    assert_eq!(c.read(), ["1", "2", "3"]);
}

/// The leader is granted epoch 20 after another node had 19, and that node may
/// hold another record where the open set is. The broker acknowledges no record
/// of an older epoch then until a new one is on a quorum too. The bridge has to
/// write that one: on a topic with plain producers only, nobody else does. The
/// grant comes after the refusal, or while the append still waits for its answer.
#[test]
fn a_newer_lease_does_not_hold_back_every_client() {
    for during_the_append in [false, true] {
        for format in [Format::V1, Format::V2] {
            let c = cluster(format, 4096);
            let (broker, followers) = (Arc::clone(&c.broker), c.followers.clone());
            let grant = move || {
                let rival = Rival {
                    epoch: EPOCH + 1,
                    holder: Some(followers[0].node_id()),
                    history_rules_out: true,
                };
                broker.adopt_fencing_epoch(EPOCH + 2);
                broker.begin_tenure(EPOCH + 2, &[rival]);
                for follower in &followers {
                    follower.adopt_fencing_epoch(EPOCH + 2);
                }
                broker.meta_fencing_epoch().set(EPOCH + 2);
            };
            if during_the_append {
                c.next_rounds([Round::Then(Box::new(grant))]);
                assert_eq!(c.produce(&["a"]), Err(ErrorCode::NotLeaderOrFollower));
            } else {
                c.next_rounds([Round::Lost]);
                assert_eq!(c.produce(&["a"]), Err(ErrorCode::RequestTimedOut));
                grant();
            }
            let case = format!("{format:?}, during the append: {during_the_append}");
            assert_eq!(c.log_end(), 1, "{case}");
            assert_eq!(c.produce(&["b"]), Ok(1), "{case}");
            assert_eq!(c.read(), ["a", "b"], "{case}");
            // A loss under the new epoch holds the others back again.
            c.next_rounds([Round::Lost, Round::Lost]);
            assert_eq!(c.produce(&["c"]), Err(ErrorCode::RequestTimedOut), "{case}");
            assert_eq!(c.produce(&["d"]), Err(ErrorCode::RequestTimedOut), "{case}");
            assert_eq!(c.log_end(), 3, "{case}");
            assert_eq!(c.produce(&["d"]), Ok(3), "{case}");
        }
    }
}

/// A set that needs several appends loses the quorum at the second. Its own
/// retry starts with the first records again, which are others than those the
/// log ends with.
#[test]
fn a_split_set_can_be_retried() {
    let c = cluster(Format::V2, 2);
    c.next_rounds([Round::Reached, Round::Lost]);
    let set = ["1", "2", "3", "4", "5"];
    assert_eq!(c.produce(&set), Err(ErrorCode::RequestTimedOut));
    assert_eq!(c.log_end(), 4, "the last append of the set was not tried");
    assert_eq!(c.produce(&set), Ok(4));
    assert_eq!(c.read(), ["1", "2", "3", "4", "1", "2", "3", "4", "5"]);
}

/// A refusal before the append leaves nothing in the log, and so nothing that
/// the bridge writes later by itself.
#[test]
fn a_set_refused_before_its_append_is_not_written_later() {
    let c = cluster(Format::V2, 4096);
    c.meta.suspend(EPOCH);
    assert_eq!(c.produce(&["a"]), Err(ErrorCode::NotLeaderOrFollower));
    assert_eq!(c.log_end(), 0);
    c.meta.set(EPOCH);
    assert_eq!(c.produce(&["b"]), Ok(0));
    assert_eq!(c.read(), ["b"]);
}

/// An append that ends in a panic gives no answer at all. The log is asked.
#[test]
fn a_panic_after_the_append_refuses_no_other_client() {
    let c = cluster(Format::V2, 4096);
    assert_eq!(c.produce(&["before"]), Ok(0));
    let panics = || panic!("a panic after the append, as the test asked");
    c.next_rounds([Round::Then(Box::new(panics))]);
    assert!(catch_unwind(AssertUnwindSafe(|| c.produce(&["a"]))).is_err());
    assert_eq!(c.log_end(), 2);
    assert_eq!(c.produce(&["b"]), Ok(2));
    assert_eq!(c.read(), ["before", "a", "b"]);
}

/// Clients that wait while a round of another one times out take its answer.
/// With a time-out for each, a line of them would hold a thread each for
/// minutes.
#[test]
fn a_line_of_clients_waits_for_one_time_out() {
    let c = cluster(Format::V2, 4096);
    let (began, has_begun) = mpsc::channel();
    let (go_on, may_go_on) = mpsc::channel();
    c.next_rounds([Round::Waits(began, may_go_on)]);
    c.online(false);
    std::thread::scope(|scope| {
        let first = scope.spawn(|| c.produce(&["a"]));
        has_begun.recv().unwrap();
        let line: Vec<_> = ["b", "c", "d", "e"]
            .into_iter()
            .map(|client| {
                let c = &c;
                scope.spawn(move || c.produce(&[client]))
            })
            .collect();
        // Nothing shows from outside that they stand in line.
        std::thread::sleep(Duration::from_secs(2));
        go_on.send(()).unwrap();
        assert_eq!(first.join().unwrap(), Err(ErrorCode::RequestTimedOut));
        for client in line {
            assert_eq!(client.join().unwrap(), Err(ErrorCode::RequestTimedOut));
        }
    });
    assert_eq!(*c.rounds.count.lock().unwrap(), 1);
    // Who comes later tries again.
    c.online(true);
    assert_eq!(c.produce(&["b"]), Ok(1));
    assert_eq!(c.read(), ["a", "b"]);
}

/// An idempotent producer has a sequence of its own, which its client counts:
/// a lost quorum leaves it able to retry, and the retry is not written twice.
#[test]
fn an_idempotent_retry_after_a_lost_quorum_is_not_written_twice() {
    let c = cluster(Format::V2, 4096);
    let at = |first_sequence| {
        Some(Sequenced {
            producer_id: 7,
            producer_epoch: 0,
            first_sequence,
        })
    };
    c.online(false);
    let first = c.produce_as(&["1", "2"], at(0));
    assert_eq!(first, Err(ErrorCode::RequestTimedOut));
    assert_eq!(c.log_end(), 2);
    c.online(true);
    let early = c.produce_as(&["3"], at(2));
    assert_eq!(early, Err(ErrorCode::RequestTimedOut), "it waits its turn");
    assert_eq!(c.produce_as(&["1", "2"], at(0)), Ok(0));
    assert_eq!(c.produce_as(&["3"], at(2)), Ok(2));
    assert_eq!(c.read(), ["1", "2", "3"]);
}
