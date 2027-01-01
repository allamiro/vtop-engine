//! Producers without idempotence share one native producer and one sequence.
//! A refusal that comes after the append (no quorum, an ended lease) leaves
//! the records of one client in the log, and the clients after it must not pay
//! for that.
//!
//! The broker is the real one, with two followers in this process. The tests from
//! `a_leader_whose_mark_waits` on ask a gateway over it where the log ends, while
//! the leader may not say. The tests from `outstanding_records_never_exceed_the_retry_window`
//! on have several sets of one idempotent producer in the broker at once (#596).

mod common;

use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::producer::{BaseProducer, BaseRecord, DeliveryResult, Producer as _, ProducerContext};
use rdkafka::{ClientConfig, ClientContext, Message as _};
use std::collections::VecDeque;
use std::net::SocketAddr;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{mpsc, Arc, Mutex};
use std::time::{Duration, Instant};
use tempfile::TempDir;
use uuid::Uuid;
use vtop_adapters::{DiscoveredSource, KafkaSource, SourceAdapter as _};
use vtop_broker::group_commit::GroupCommitConfig;
use vtop_broker::inherited::Rival;
use vtop_broker::lease_term::{LeaseExpiry, LeaseTerm, Moment};
use vtop_broker::replication::{
    ClusterCommittedOffset, InProcessFollower, InProcessReplicaSet, ReplicaQuorumResult, ReplicaSet,
};
use vtop_broker::{LocalBroker, MetaFencingEpoch, ProducerEpochJournal, PRODUCER_SEQUENCE_WINDOW};
use vtop_core::config::KafkaSourceConfig;
use vtop_core::types::{SourceType, TelemetryFormat};
use vtop_kafka::{
    Appended, Bridge, ErrorCode, Gateway, GatewayConfig, GroupConfig, LeaseState, LeaseView,
    MemoryOffsetStore, NativeBridge, NativeBridgeConfig, Record, RecordBatch, RemoteBridge,
    RemoteConfig, Sequenced,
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
    /// What no quorum has taken yet, in the order of the log.
    missed: Mutex<Vec<ReplicaAppendRequest>>,
    /// A round brings the followers what they missed before it, as the replica
    /// plane does between nodes. The followers in this process do not ask for it.
    resends: AtomicBool,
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
        let missed = {
            let mut missed = self.missed.lock().unwrap();
            let before = missed.clone();
            missed.extend_from_slice(requests);
            before
        };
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
        if self.resends.load(Ordering::SeqCst) {
            for request in &missed {
                let end = request.expected_base_offset + request.records.len() as u64;
                let request = std::slice::from_ref(request);
                self.followers.replicate_append_batch(request, end);
            }
        }
        let result = self
            .followers
            .replicate_append_batch(requests, leader_committed_offset);
        if result.has_quorum() {
            self.missed.lock().unwrap().clear();
        }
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
    bridge: Arc<NativeBridge>,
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
    cluster_with(format, max_append_records, None)
}

/// A cluster whose leader gathers produce requests into groups, as a data node
/// does, and has two of them under way.
fn cluster_with_groups() -> Cluster {
    let groups = GroupCommitConfig {
        max_delay: Duration::ZERO,
        max_records: 4096,
        max_bytes: 4 << 20,
        max_pending_requests: 256,
    };
    cluster_with(Format::V2, 4096, Some(groups))
}

fn cluster_with(
    format: Format,
    max_append_records: usize,
    groups: Option<GroupCommitConfig>,
) -> Cluster {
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
        missed: Mutex::default(),
        resends: AtomicBool::new(false),
    });
    let broker = LocalBroker::with_replication(
        log,
        epochs,
        range.clone(),
        EPOCH,
        meta.clone(),
        LEADER,
        Some(ClusterCommittedOffset::new(0)),
        Some(Arc::clone(&rounds) as Arc<dyn ReplicaSet>),
    )
    .unwrap();
    let broker = Arc::new(match groups {
        Some(groups) => broker.with_group_commit(groups).unwrap(),
        None => broker,
    });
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
        bridge: Arc::new(bridge),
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

/// A leader of a v1 range whose mark waits (#727). "first" is acknowledged. "a" is
/// in the log above the mark, where another leader may have written another
/// record, and nobody has written anything since.
fn a_leader_whose_mark_waits() -> Cluster {
    let c = cluster(Format::V1, 4096);
    assert_eq!(c.produce(&["first"]), Ok(0));
    c.next_rounds([Round::Lost]);
    assert_eq!(c.produce(&["a"]), Err(ErrorCode::RequestTimedOut));
    for follower in &c.followers {
        follower.adopt_fencing_epoch(EPOCH + 2);
    }
    promote_over_a_rival(&c.broker, c.followers[0].node_id());
    assert!(c.broker.mark_waits());
    c
}

/// What the lease agent of the node does with a grant of `EPOCH + 2`, also when
/// it comes a second time. `rival` led in between.
fn promote_over_a_rival(broker: &LocalBroker, rival: Uuid) {
    let rival = Rival {
        epoch: EPOCH + 1,
        holder: Some(rival),
        history_rules_out: true,
    };
    broker.adopt_fencing_epoch(EPOCH + 2);
    broker.begin_tenure(EPOCH + 2, &[rival]);
    broker.offer_boundary(2);
    broker.meta_fencing_epoch().set(EPOCH + 2);
}

/// A gateway over the broker of `c`, for as long as the runtime is kept.
fn gateway_over(c: &Cluster) -> (SocketAddr, tokio::runtime::Runtime) {
    serve(Arc::clone(&c.bridge) as Arc<dyn Bridge>, None)
}

fn serve(
    bridge: Arc<dyn Bridge>,
    lease: Option<Arc<dyn LeaseView>>,
) -> (SocketAddr, tokio::runtime::Runtime) {
    gateway_with(bridge, lease, 1)
}

fn gateway_with(
    bridge: Arc<dyn Bridge>,
    lease: Option<Arc<dyn LeaseView>>,
    max_in_flight_produce: usize,
) -> (SocketAddr, tokio::runtime::Runtime) {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let listener = runtime
        .block_on(tokio::net::TcpListener::bind("127.0.0.1:0"))
        .unwrap();
    let addr = listener.local_addr().unwrap();
    let mut gateway = Gateway::new(
        bridge,
        GatewayConfig {
            advertised_port: i32::from(addr.port()),
            max_fetch_wait: Duration::from_millis(500),
            groups: GroupConfig {
                initial_rebalance_delay: Duration::from_millis(50),
                ..GroupConfig::default()
            },
            max_in_flight_produce,
            ..GatewayConfig::default()
        },
    )
    .with_offsets(Arc::new(MemoryOffsetStore::default()));
    if let Some(lease) = lease {
        gateway = gateway.with_lease(lease);
    }
    runtime.spawn(async move {
        let (_keep, shutdown) = tokio::sync::watch::channel(false);
        let _ = gateway.serve(listener, shutdown).await;
    });
    (addr, runtime)
}

/// While the mark waits, the latest offset is refused as a fetch at the mark is,
/// for as long as nobody writes. What is below the mark is served, and the
/// earliest offset is told. One new record ends it, and the latest offset is then
/// the end of the log.
#[test]
fn the_latest_offset_is_refused_until_a_new_record_proves_the_ones_below_it() {
    const LATEST: i64 = -1;
    const EARLIEST: i64 = -2;
    let c = a_leader_whose_mark_waits();
    let (addr, _runtime) = gateway_over(&c);
    let ask = |version, timestamp| common::list_offset(addr, TOPIC, version, -1, timestamp);
    let refused = ErrorCode::OffsetNotAvailable.as_i16();
    // The timer of the node that leads.
    c.broker.tend_inherited(Instant::now());
    for version in 1..=5 {
        let code = if version < 5 {
            ErrorCode::LeaderNotAvailable.as_i16()
        } else {
            refused
        };
        assert_eq!(ask(version, LATEST), (code, -1), "v{version}");
        assert_eq!(ask(version, EARLIEST), (0, 0), "v{version}");
    }
    let (error, records) = common::fetch(addr, TOPIC, 0, -1);
    assert_eq!((error, common::values(&records)), (0, vec!["first".into()]));
    assert_eq!(common::fetch(addr, TOPIC, 1, -1).0, refused, "at the mark");

    assert_eq!(c.produce(&["b"]), Ok(2));
    for version in 1..=5 {
        assert_eq!(ask(version, LATEST), (0, 3), "v{version}");
        assert_eq!(ask(version, EARLIEST), (0, 0), "v{version}");
    }
    let (error, records) = common::fetch(addr, TOPIC, 1, -1);
    let above_the_mark = vec!["a".to_owned(), "b".to_owned()];
    assert_eq!((error, common::values(&records)), (0, above_the_mark));
}

/// The same with librdkafka. Asked for the end of the log, it reports an error and
/// not an end that is too low. A new consumer group with
/// `auto.offset.reset=latest` gets no error and no record while the mark waits,
/// and needs no restart: once it is over, the group reads what is written.
#[test]
fn a_stock_consumer_of_the_latest_offset_goes_on_when_the_mark_no_longer_waits() {
    let c = a_leader_whose_mark_waits();
    let (addr, _runtime) = gateway_over(&c);
    let consumer: BaseConsumer = ClientConfig::new()
        .set("bootstrap.servers", addr.to_string())
        .set("group.id", "new")
        .set("auto.offset.reset", "latest")
        .set("enable.auto.commit", "false")
        .set("broker.address.family", "v4")
        .create()
        .expect("a librdkafka consumer");
    let patience = Duration::from_secs(5);
    let end = consumer.fetch_watermarks(TOPIC, 0, patience);
    assert!(end.is_err(), "the log is said to end at {end:?}");

    consumer.subscribe(&[TOPIC]).unwrap();
    let started = Instant::now();
    while started.elapsed() < patience {
        if let Some(polled) = consumer.poll(Duration::from_millis(100)) {
            panic!("polled while the mark waits: {polled:?}");
        }
    }
    assert_eq!(consumer.assignment().unwrap().count(), 1, "it is a member");

    assert_eq!(c.produce(&["b"]), Ok(2));
    let end = consumer.fetch_watermarks(TOPIC, 0, patience);
    assert_eq!(end.expect("the end is known"), (0, 3));
    let started = Instant::now();
    let read = loop {
        assert!(started.elapsed() < Duration::from_secs(30), "no record");
        c.produce(&["later"]).unwrap();
        if let Some(polled) = consumer.poll(Duration::from_millis(100)) {
            let message = polled.expect("no error");
            break String::from_utf8(message.payload().unwrap().to_vec()).unwrap();
        }
    };
    assert_eq!(read, "later", "older than the latest offset it was told");
}

/// The lease of `EPOCH + 2` as the gateway reads it. Something happens to it right
/// after the first look, and the gateway goes on with what it saw.
struct LostAfterALook(Mutex<Option<Box<dyn FnOnce() + Send>>>);

impl LeaseView for LostAfterALook {
    fn lease(&self) -> LeaseState {
        if let Some(happens) = self.0.lock().unwrap().take() {
            happens();
        }
        LeaseState::Held(EPOCH + 2)
    }
}

/// The lease agent suspends or demotes the leader between the gateway's look at
/// the lease and its question for the end of the log. That takes the reason for
/// the wait away, and the mark is as low as it was: the leader has to refuse. A
/// commit below the mark is taken, and one above it is to be repeated. When the
/// leader is promoted again at the same epoch, its mark waits as before.
#[test]
fn a_leader_that_loses_its_lease_does_not_tell_its_low_mark_as_the_end() {
    for suspended in [true, false] {
        let c = a_leader_whose_mark_waits();
        let broker = Arc::clone(&c.broker);
        let lose = move || {
            let lease = broker.meta_fencing_epoch();
            if suspended {
                lease.suspend(EPOCH + 2);
            } else {
                lease.clear_lease(EPOCH + 2);
            }
            broker.retire_inherited_wait();
        };
        let view = LostAfterALook(Mutex::new(Some(Box::new(lose))));
        let bridge = Arc::clone(&c.bridge) as Arc<dyn Bridge>;
        let (addr, _runtime) = serve(bridge, Some(Arc::new(view)));
        let latest = || common::list_offset(addr, TOPIC, 5, -1, -1);
        let code = |code: ErrorCode| code.as_i16();
        assert_eq!(latest(), (code(ErrorCode::NotLeaderOrFollower), -1));
        assert!(!c.broker.mark_waits() && c.broker.retained_bounds().1 == 1);
        let above = common::commit_offset(addr, "g", TOPIC, 2);
        assert_eq!(above, code(ErrorCode::RequestTimedOut));
        assert_eq!(common::commit_offset(addr, "g", TOPIC, 1), 0);

        if suspended {
            promote_over_a_rival(&c.broker, c.followers[0].node_id());
            assert_eq!(latest(), (code(ErrorCode::OffsetNotAvailable), -1));
            let above = common::commit_offset(addr, "g", TOPIC, 2);
            assert_eq!(above, code(ErrorCode::RequestTimedOut));
        }
    }
}

/// The same at any moment of the change, over and over: the leader never says
/// that its log ends at the low mark.
#[test]
fn a_mark_that_waits_is_never_told_as_the_end_while_the_lease_comes_and_goes() {
    let c = a_leader_whose_mark_waits();
    let (broker, rival) = (Arc::clone(&c.broker), c.followers[0].node_id());
    let done = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let stop = Arc::clone(&done);
    let agent = std::thread::spawn(move || {
        while !stop.load(std::sync::atomic::Ordering::SeqCst) {
            broker.meta_fencing_epoch().suspend(EPOCH + 2);
            broker.retire_inherited_wait();
            std::thread::yield_now();
            promote_over_a_rival(&broker, rival);
            std::thread::yield_now();
        }
    });
    let (mut waited, mut refused, mut told) = (0, 0, None);
    let started = Instant::now();
    while told.is_none() && started.elapsed() < Duration::from_secs(30) {
        match c.bridge.end(TOPIC) {
            Ok(end) if end.mark_waits => waited += 1,
            Err(ErrorCode::NotLeaderOrFollower) => refused += 1,
            other => told = Some(other),
        }
        if waited > 1_000 && refused > 1_000 {
            break;
        }
    }
    done.store(true, std::sync::atomic::Ordering::SeqCst);
    agent.join().unwrap();
    assert_eq!(told, None, "after {waited} waits and {refused} refusals");
    assert!(waited > 0 && refused > 0, "{waited} and {refused}");
}

/// A gateway whose log is that of another gateway, where the mark waits. It has
/// the topic, or producers would keep away from the only thing that ends the
/// wait: a new record. The end of the log is refused to its clients as well.
#[test]
fn a_gateway_in_front_of_one_whose_mark_waits_still_takes_records() {
    let c = a_leader_whose_mark_waits();
    let (inner, _inner_runtime) = gateway_over(&c);
    let remote = RemoteBridge::new(RemoteConfig {
        bootstrap: vec![inner.to_string()],
        topics: vec![TOPIC.to_owned()],
        timeout: Duration::from_secs(2),
    });
    let (addr, _runtime) = serve(Arc::new(remote.unwrap()), None);
    let named = common::metadata(addr, TOPIC);
    assert_eq!(named.topic_error, 0, "the topic is there");
    assert_eq!(named.partitions[0].0, 0, "and has a leader");
    let ask = |version, timestamp| common::list_offset(addr, TOPIC, version, -1, timestamp);
    assert_eq!(ask(5, -1), (ErrorCode::OffsetNotAvailable.as_i16(), -1));
    assert_eq!(ask(1, -1), (ErrorCode::LeaderNotAvailable.as_i16(), -1));
    assert_eq!(ask(5, -2), (0, 0), "the earliest offset is known");
    assert_eq!(common::commit_offset(addr, "g", TOPIC, 1), 0);

    assert_eq!(common::produce(addr, TOPIC, &["b"]), (0, 2));
    assert_eq!(ask(5, -1), (0, 3));
}

/// The engine's own Kafka source, as a new group under `latest`, starts while the
/// mark waits. Once a new record has ended the wait it reads what is written, in
/// the same process. The gateway looks no offsets up by time, which the source
/// asks for after a start that had to wait.
#[test]
fn an_engine_that_starts_while_the_mark_waits_reads_on_afterwards() {
    let c = a_leader_whose_mark_waits();
    let (addr, _runtime) = gateway_over(&c);
    let config = KafkaSourceConfig {
        enabled: true,
        bootstrap_servers: vec![addr.to_string()],
        consumer_group: "engine".into(),
        topic_include_regex: ".*".into(),
        topic_exclude_regex: "^__.*".into(),
        auto_offset_reset: "latest".into(),
        enable_auto_commit: false,
        security_protocol: None,
        sasl_mechanism: None,
        sasl_username: None,
        sasl_password_env: None,
        ssl_ca_location: None,
        ssl_certificate_location: None,
        ssl_key_location: None,
        ssl_key_password_env: None,
    };
    let mut source = KafkaSource::new(config, TelemetryFormat::Raw).unwrap();
    let topic = DiscoveredSource {
        source_type: SourceType::Kafka,
        source_name: TOPIC.into(),
        format: TelemetryFormat::Raw,
    };
    let reads = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let mut pass = || -> Vec<String> {
        let wait = Duration::from_millis(200);
        let topics = std::slice::from_ref(&topic);
        let pass = source.read_all_batch_candidates(topics, 1_000, 1 << 20, wait);
        let report = reads.block_on(pass).expect("the pass goes on");
        let read = report
            .outcomes
            .into_iter()
            .flat_map(|of| of.result.unwrap());
        read.flat_map(|batch| batch.records)
            .map(|record| String::from_utf8(record).unwrap())
            .collect()
    };
    let started = Instant::now();
    while started.elapsed() < Duration::from_secs(3) {
        assert_eq!(pass(), [""; 0], "read while the mark waits");
    }

    assert_eq!(c.produce(&["b"]), Ok(2));
    let started = Instant::now();
    loop {
        assert!(started.elapsed() < Duration::from_secs(60), "never read");
        c.produce(&["later"]).unwrap();
        let read = pass();
        if !read.is_empty() {
            assert!(read.iter().all(|value| value == "later"), "{read:?}");
            break;
        }
        std::thread::sleep(Duration::from_millis(200));
    }
}

/// One set of `count` records of producer 7 from `first` on, appended by a
/// thread of its own. The channel says when it has its place in the log's order.
fn append_beside(
    c: &Cluster,
    first: u64,
    count: u64,
) -> (
    std::thread::JoinHandle<Result<i64, ErrorCode>>,
    mpsc::Receiver<()>,
) {
    let (place, placed) = mpsc::channel();
    let bridge = Arc::clone(&c.bridge);
    let who = Sequenced {
        producer_id: 7,
        producer_epoch: 0,
        first_sequence: i32::try_from(first).unwrap(),
    };
    let set = batch(&vec!["x"; usize::try_from(count).unwrap()]);
    let append = std::thread::spawn(move || {
        bridge
            .produce_ordered(TOPIC, &[set], Some(who), &mut || place.send(()).unwrap())
            .map(|appended| appended.base_offset)
    });
    (append, placed)
}

/// The first of many sets misses its quorum while the ones behind it are
/// in the log already. The client sends it again, and the log must still know
/// it then: a record older than the retry window is refused, and the client
/// reads that as delivered. So no set goes to the broker that would push the
/// oldest one under way out of the window. It waits, and is told to retry once
/// the oldest has failed.
///
/// System model: one leader with group commit, two followers, one lost round.
/// Checked by the length of the leader's log and the offsets of the retries.
#[test]
fn outstanding_records_never_exceed_the_retry_window() {
    const SOON: Duration = Duration::from_secs(30);
    let c = cluster_with_groups();
    let (began, has_begun) = mpsc::channel();
    let (go_on, may_go_on) = mpsc::channel();
    c.next_rounds([Round::Waits(began, may_go_on)]);
    let (oldest, placed) = append_beside(&c, 0, 1);
    placed.recv_timeout(SOON).expect("the first set is queued");
    has_begun.recv_timeout(SOON).expect("its round has begun");

    const SET: u64 = 4_000;
    let fit = (PRODUCER_SEQUENCE_WINDOW - 1) / SET;
    let behind: Vec<_> = (0..fit)
        .map(|i| {
            let (append, placed) = append_beside(&c, 1 + i * SET, SET);
            placed.recv_timeout(SOON).expect("the set is queued");
            append
        })
        .collect();
    let end = 1 + fit * SET;
    let (one_too_many, placed) = append_beside(&c, end, SET);
    assert_eq!(
        placed.recv_timeout(Duration::from_millis(500)),
        Err(mpsc::RecvTimeoutError::Timeout),
        "the oldest set would be out of the window"
    );

    go_on.send(()).unwrap();
    assert_eq!(oldest.join().unwrap(), Err(ErrorCode::RequestTimedOut));
    for append in behind {
        assert_eq!(append.join().unwrap(), Err(ErrorCode::RequestTimedOut));
    }
    assert_eq!(
        one_too_many.join().unwrap(),
        Err(ErrorCode::RequestTimedOut),
        "held behind the first one, and not called out of order"
    );
    assert_eq!(c.log_end(), end, "and it was not appended");

    c.rounds.resends.store(true, Ordering::SeqCst);
    let (retry, _placed) = append_beside(&c, 0, 1);
    assert_eq!(retry.join().unwrap(), Ok(0), "the log still knows it");
    let (retry, _placed) = append_beside(&c, end, SET);
    assert_eq!(retry.join().unwrap(), Ok(end as i64));
    assert_eq!(c.log_end(), end + SET);
}

#[derive(Default)]
struct Reports {
    delivered: Mutex<Vec<(usize, i64)>>,
    failed: Mutex<Vec<(usize, String)>>,
}

impl Reports {
    fn count(&self) -> usize {
        self.delivered.lock().unwrap().len() + self.failed.lock().unwrap().len()
    }
}

struct Reporter(Arc<Reports>);

impl ClientContext for Reporter {}

impl ProducerContext for Reporter {
    type DeliveryOpaque = Box<usize>;

    fn delivery(&self, result: &DeliveryResult<'_>, index: Box<usize>) {
        match result {
            Ok(message) => {
                let mut delivered = self.0.delivered.lock().unwrap();
                delivered.push((*index, message.offset()));
            }
            Err((error, _)) => {
                let mut failed = self.0.failed.lock().unwrap();
                failed.push((*index, error.to_string()));
            }
        }
    }
}

/// A stock idempotent producer with five requests on the wire, through a gateway
/// that lets five in, against a leader that loses a quorum round every now and
/// then and whose lease is renewed late again and again. Every record is
/// delivered, is in the log once, and in the order it was sent; an offset it
/// was acknowledged at is its own; and the client sees no fatal error.
///
/// The last check is that there was something to get wrong: requests of this one
/// connection shared a group, or overlapped the round of the one before.
#[test]
fn a_stock_idempotent_producer_keeps_its_order_through_lost_rounds() {
    const RECORDS: usize = 900;
    /// `RD_KAFKA_OFFSET_INVALID`.
    const UNKNOWN: i64 = -1001;
    let c = cluster_with_groups();
    c.rounds.resends.store(true, Ordering::SeqCst);
    c.next_rounds((0..400).map(|round| match round % 9 {
        8 => Round::Lost,
        _ => Round::Then(Box::new(|| std::thread::sleep(Duration::from_millis(4)))),
    }));
    let (addr, _runtime) = gateway_with(c.bridge.clone(), None, 5);
    let reports = Arc::new(Reports::default());
    let producer: BaseProducer<Reporter> = ClientConfig::new()
        .set("bootstrap.servers", addr.to_string())
        .set("broker.address.family", "v4")
        .set("acks", "all")
        .set("enable.idempotence", "true")
        .set("max.in.flight.requests.per.connection", "5")
        .set("batch.num.messages", "3")
        .set("linger.ms", "1")
        .set("retry.backoff.ms", "10")
        .set("retry.backoff.max.ms", "50")
        .set("message.timeout.ms", "60000")
        .create_with_context(Reporter(Arc::clone(&reports)))
        .unwrap();
    let values: Vec<String> = (0..RECORDS).map(|i| format!("record-{i:05}")).collect();
    for (index, value) in values.iter().enumerate() {
        let record: BaseRecord<'_, (), String, Box<usize>> =
            BaseRecord::with_opaque_to(TOPIC, Box::new(index))
                .payload(value)
                .partition(0);
        producer.send(record).map_err(|(error, _)| error).unwrap();
    }
    let started = Instant::now();
    let mut late = false;
    while reports.count() < RECORDS {
        assert!(
            started.elapsed() < Duration::from_secs(90),
            "{} of {RECORDS} records have a report; failed: {:?}",
            reports.count(),
            reports.failed.lock().unwrap()
        );
        // Late for 20 ms of every 120.
        let now_late = started.elapsed().as_millis() % 120 >= 100;
        if now_late != late {
            late = now_late;
            asked_for_the_lease(&c.meta, if late { 14 } else { 0 });
        }
        producer.poll(Duration::from_millis(2));
    }
    asked_for_the_lease(&c.meta, 0);

    let failed = reports.failed.lock().unwrap().clone();
    assert!(failed.is_empty(), "{failed:?}");
    assert_eq!(producer.client().fatal_error(), None);
    assert_eq!(c.read(), values, "each once, in the order they were sent");
    let delivered = reports.delivered.lock().unwrap().clone();
    for (index, offset) in delivered {
        // A set that timed out is delivered when one behind it is: librdkafka
        // knows that a log without holes has both, and not at which offset.
        let known = offset == index as i64 || offset == UNKNOWN;
        assert!(known, "record {index} was acknowledged at {offset}");
    }
    let groups = c.broker.group_commit().unwrap().metrics();
    assert!(
        groups.requests_total() > groups.commits_total() || groups.overlapped_total() > 0,
        "one request at a time: {} requests, {} groups",
        groups.requests_total(),
        groups.commits_total()
    );
}

// ---------------------------------------------------------------------------
// Review of #596.
// ---------------------------------------------------------------------------

/// REVIEW C. One set at a time, each acknowledged by a quorum, and more of them
/// than the retry window holds. The answer to the first is lost, and the leader
/// is killed: it comes back with the mark it last stored, which is an old one.
/// The client sends the first set again. It was delivered, and there is nothing
/// else the client can send before it is told so.
#[test]
fn review_a_retry_below_the_window_ends_after_a_leader_restart() {
    const SET: usize = 4_000;
    let c = cluster_with_groups();
    let who = |first: usize| {
        Some(Sequenced {
            producer_id: 7,
            producer_epoch: 0,
            first_sequence: i32::try_from(first).unwrap(),
        })
    };
    let many = vec!["x"; SET];
    assert_eq!(c.produce_as(&["first"], who(0)), Ok(0));
    for i in 0..17 {
        let first = 1 + i * SET;
        assert_eq!(c.produce_as(&many, who(first)), Ok(first as i64));
    }
    let Cluster {
        _dirs: dirs,
        range,
        meta,
        broker,
        followers: _followers,
        rounds,
        bridge,
    } = c;
    drop((bridge, broker));
    let log = vtop_log::SegmentSet::open_in(&vtop_log::env::Env::real(), dirs[0].path())
        .unwrap()
        .expect("the leader's log");
    let epochs = ProducerEpochJournal::open(dirs[0].path().join("epochs")).unwrap();
    let broker = LocalBroker::with_replication(
        log,
        epochs,
        range,
        EPOCH,
        meta,
        LEADER,
        Some(ClusterCommittedOffset::new(0)),
        Some(rounds as Arc<dyn ReplicaSet>),
    )
    .unwrap();
    let bridge = NativeBridge::new(
        Arc::new(broker),
        NativeBridgeConfig {
            topic: TOPIC.to_owned(),
            producer_id: PRODUCER,
            durability: Durability::Quorum,
            fetch_max_records: 1024,
            max_append_records: 4096,
            max_append_bytes: 4 << 20,
        },
    )
    .unwrap();
    let retry = |values: &[&str], first| {
        bridge
            .produce(TOPIC, &[batch(values)], who(first))
            .map(|appended| appended.base_offset)
    };
    let tries: Vec<_> = (0..20).map(|_| retry(&["first"], 0)).collect();
    println!("the first set, sent again: {tries:?}");
    let last = 1 + 16 * SET;
    println!("the last set, sent again: {:?}", retry(&many, last));
    println!("the next set: {:?}", retry(&["next"], last + SET));
    assert!(
        tries.contains(&Err(ErrorCode::DuplicateSequenceNumber)),
        "every retry of a delivered set is told to retry: {tries:?}"
    );
}

/// Storage whose next sync fails when asked to.
struct Flaky {
    inner: vtop_log::env::RealStorage,
    fail: Arc<AtomicBool>,
}

struct FlakyFile {
    inner: Box<dyn vtop_log::env::StorageFile>,
    fail: Arc<AtomicBool>,
}

fn sync_may_pass(fail: &AtomicBool) -> std::io::Result<()> {
    match fail.swap(false, Ordering::SeqCst) {
        true => Err(std::io::Error::other("injected fsync failure")),
        false => Ok(()),
    }
}

impl std::io::Read for FlakyFile {
    fn read(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> {
        self.inner.read(buffer)
    }
}

impl std::io::Write for FlakyFile {
    fn write(&mut self, buffer: &[u8]) -> std::io::Result<usize> {
        self.inner.write(buffer)
    }
    fn flush(&mut self) -> std::io::Result<()> {
        self.inner.flush()
    }
}

impl std::io::Seek for FlakyFile {
    fn seek(&mut self, position: std::io::SeekFrom) -> std::io::Result<u64> {
        self.inner.seek(position)
    }
}

impl vtop_log::env::StorageFile for FlakyFile {
    fn sync_data(&mut self) -> std::io::Result<()> {
        sync_may_pass(&self.fail)?;
        self.inner.sync_data()
    }
    fn set_len(&mut self, len: u64) -> std::io::Result<()> {
        self.inner.set_len(len)
    }
    fn len(&self) -> std::io::Result<u64> {
        self.inner.len()
    }
}

impl vtop_log::env::Storage for Flaky {
    fn open(
        &self,
        path: &std::path::Path,
        mode: vtop_log::env::OpenMode,
    ) -> std::io::Result<Box<dyn vtop_log::env::StorageFile>> {
        Ok(Box::new(FlakyFile {
            inner: self.inner.open(path, mode)?,
            fail: Arc::clone(&self.fail),
        }))
    }
    fn read(&self, path: &std::path::Path) -> std::io::Result<Vec<u8>> {
        self.inner.read(path)
    }
    fn rename(&self, from: &std::path::Path, to: &std::path::Path) -> std::io::Result<()> {
        self.inner.rename(from, to)
    }
    fn remove_file(&self, path: &std::path::Path) -> std::io::Result<()> {
        self.inner.remove_file(path)
    }
    fn exists(&self, path: &std::path::Path) -> std::io::Result<bool> {
        self.inner.exists(path)
    }
    fn read_dir(
        &self,
        path: &std::path::Path,
    ) -> std::io::Result<Vec<vtop_log::env::DirEntryInfo>> {
        self.inner.read_dir(path)
    }
    fn sync_dir(&self, path: &std::path::Path) -> std::io::Result<()> {
        sync_may_pass(&self.fail)?;
        self.inner.sync_dir(path)
    }
}

/// [`cluster_with_groups`] with the leader's log on `storage`.
fn cluster_on(format: Format, fail: Arc<AtomicBool>) -> Cluster {
    let c = cluster_with_groups();
    let Cluster {
        _dirs: mut dirs,
        range,
        meta,
        broker,
        followers,
        rounds,
        bridge,
    } = c;
    drop((bridge, broker));
    let env = vtop_log::env::Env {
        storage: Arc::new(Flaky {
            inner: vtop_log::env::RealStorage,
            fail,
        }),
        ..vtop_log::env::Env::real()
    };
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("range.active");
    let lineage = RangeLineage {
        range_id: range.range_id,
        generation: range.range_generation,
        key_range: KeyRange::full(),
        parents: Vec::new(),
    };
    let log = match format {
        Format::V1 => ActiveSegment::create_in(
            &env,
            path,
            SegmentDescriptor {
                segment_id: Uuid::from_u128(0xD7),
                topic: range.topic.clone(),
                topic_epoch: range.topic_epoch,
                lineage,
                base_offset: 0,
            },
            SegmentConfig::default(),
        ),
        Format::V2 => ActiveSegment::create_v2_in(
            &env,
            path,
            SegmentDescriptorV2 {
                segment_id: Uuid::from_u128(0xD7),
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
    .unwrap();
    let epochs = ProducerEpochJournal::open(dir.path().join("epochs")).unwrap();
    dirs.push(dir);
    let broker = LocalBroker::with_replication(
        log,
        epochs,
        range.clone(),
        EPOCH,
        meta.clone(),
        LEADER,
        Some(ClusterCommittedOffset::new(0)),
        Some(Arc::clone(&rounds) as Arc<dyn ReplicaSet>),
    )
    .unwrap()
    .with_group_commit(GroupCommitConfig {
        max_delay: Duration::ZERO,
        max_records: 8,
        max_bytes: 4 << 20,
        max_pending_requests: 7,
    })
    .unwrap();
    let broker = Arc::new(broker);
    let bridge = NativeBridge::new(
        Arc::clone(&broker),
        NativeBridgeConfig {
            topic: TOPIC.to_owned(),
            producer_id: PRODUCER,
            durability: Durability::Quorum,
            fetch_max_records: 1024,
            max_append_records: 4,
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
        bridge: Arc::new(bridge),
    }
}

struct Dice(u64);

impl Dice {
    fn new(seed: u64) -> Self {
        Self(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1)
    }
    fn roll(&mut self, sides: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 >> 11) % sides
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Style {
    /// After a failure, one request at a time until the failed ones are done.
    Java,
    /// After a failure nothing is sent until every answer is there ("drain
    /// before retrying"), then all of it again in order. A set that lands
    /// stands for the ones before it that wait to be sent again.
    Librdkafka,
    /// Like the one above without the drain. No client known does this.
    Eager,
}

struct Strict {
    addr: SocketAddr,
    id: i64,
    style: Style,
    dice: Dice,
    sets: std::collections::BTreeMap<i32, Vec<String>>,
    /// Next to be sent for the first time.
    fresh: VecDeque<i32>,
    again: std::collections::BTreeSet<i32>,
    under_way: VecDeque<(i32, i32)>,
    draining: bool,
    bridge: Arc<NativeBridge>,
    correlation: i32,
    out_of_order: Vec<String>,
    history: VecDeque<String>,
    since: usize,
}

impl Strict {
    fn note(&mut self, line: String) {
        // What led to the last progress, and what came right after it.
        if self.since < 60 {
            self.history.push_back(line);
            self.since += 1;
        }
        if self.history.len() > 120 {
            self.history.pop_front();
        }
    }

    fn next_to_send(&self) -> Option<i32> {
        if self.under_way.len() >= 5 || (self.draining && !self.under_way.is_empty()) {
            return None;
        }
        if let Some(again) = self.again.first().copied() {
            let first_under_way = self.under_way.iter().map(|(_, first)| *first).min();
            let waits = self.style == Style::Java && first_under_way.is_some_and(|f| f < again);
            return (!waits).then_some(again);
        }
        self.fresh.front().copied()
    }

    fn request(&mut self, first: i32) -> Vec<u8> {
        let records: Vec<Record> = self.sets[&first]
            .iter()
            .enumerate()
            .map(|(index, value)| Record {
                offset: index as i64,
                timestamp_millis: 1_700_000_000_000,
                key: None,
                value: Some(value.as_bytes().to_vec()),
                headers: Vec::new(),
            })
            .collect();
        let records = RecordBatch::encode(0, self.id, 0, first, &records);
        let timeout_ms = [30, 200, 5_000, 5_000][self.dice.roll(4) as usize];
        self.correlation += 1;
        let mut e = vtop_kafka::Encoder::new();
        e.i16(0);
        e.i16(8);
        e.i32(self.correlation);
        e.string("strict");
        e.nullable_string(None);
        e.i16(-1);
        e.i32(timeout_ms);
        e.array_len(1);
        e.string(TOPIC);
        e.array_len(1);
        e.i32(0);
        e.nullable_bytes(Some(&records));
        let body = e.into_vec();
        let mut frame = (body.len() as i32).to_be_bytes().to_vec();
        frame.extend(body);
        frame
    }

    /// Send everything, until every set is acknowledged.
    fn run(mut self, drops: bool) -> Vec<String> {
        use std::io::{Read as _, Write as _};
        let mut progress = Instant::now();
        'connection: loop {
            let moved: Vec<i32> = self.under_way.drain(..).map(|(_, first)| first).collect();
            self.again.extend(moved);
            self.note("connects".to_owned());
            let mut socket = std::net::TcpStream::connect(self.addr).unwrap();
            socket.set_nodelay(true).unwrap();
            socket
                .set_read_timeout(Some(Duration::from_millis(1)))
                .unwrap();
            let mut heard: Vec<u8> = Vec::new();
            loop {
                if self.fresh.is_empty() && self.again.is_empty() && self.under_way.is_empty() {
                    return self.out_of_order;
                }
                assert!(
                    progress.elapsed() < Duration::from_secs(40),
                    "{:?} producer {} is told to retry for ever: {}; again {:?}, under way {:?}, \
                     history {:#?}",
                    self.style,
                    self.id,
                    self.bridge.review_state(Sequenced {
                        producer_id: self.id,
                        producer_epoch: 0,
                        first_sequence: 0,
                    }),
                    self.again,
                    self.under_way,
                    self.history
                );
                while let Some(first) = self.next_to_send() {
                    self.draining = false;
                    if !self.again.remove(&first) {
                        self.fresh.pop_front();
                    }
                    let frame = self.request(first);
                    self.note(format!("sends {first} as {}", self.correlation));
                    self.under_way.push_back((self.correlation, first));
                    let cut = drops && self.dice.roll(60) == 0;
                    if cut {
                        let some = self.dice.roll(frame.len() as u64 + 1) as usize;
                        let _ = socket.write_all(&frame[..some]);
                        self.note("drops the connection".to_owned());
                        continue 'connection;
                    }
                    if socket.write_all(&frame).is_err() {
                        continue 'connection;
                    }
                    if self.dice.roll(6) == 0 {
                        break;
                    }
                }
                let mut buffer = [0_u8; 4096];
                match socket.read(&mut buffer) {
                    Ok(0) => continue 'connection,
                    Ok(read) => heard.extend_from_slice(&buffer[..read]),
                    Err(error)
                        if matches!(
                            error.kind(),
                            std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                        ) => {}
                    Err(_) => continue 'connection,
                }
                while heard.len() >= 4 {
                    let len = i32::from_be_bytes(heard[..4].try_into().unwrap()) as usize;
                    if heard.len() < 4 + len {
                        break;
                    }
                    let frame: Vec<u8> = heard.drain(..4 + len).skip(4).collect();
                    let correlation = i32::from_be_bytes(frame[..4].try_into().unwrap());
                    let (expected, first) = self.under_way.pop_front().unwrap();
                    assert_eq!(correlation, expected, "answers out of order");
                    // topics, name, partitions, index, error.
                    let at = 4 + 4 + 2 + TOPIC.len() + 4 + 4;
                    let code = i16::from_be_bytes(frame[at..at + 2].try_into().unwrap());
                    self.note(format!("{first} ({correlation}) is answered {code}"));
                    match code {
                        0 | 46 => {
                            progress = Instant::now();
                            self.since = 0;
                            if self.style != Style::Java {
                                self.again.retain(|waiting| *waiting > first);
                            }
                        }
                        45 => {
                            let told = format!(
                                "set {first} of {} told out of order; again {:?}, under way {:?}, \
                                 history {:#?}",
                                self.id, self.again, self.under_way, self.history
                            );
                            let lower = |other: &i32| *other < first;
                            let head = !self.again.iter().any(lower)
                                && !self.under_way.iter().any(|(_, other)| lower(other));
                            self.out_of_order.push(format!("head {head}: {told}"));
                            self.again.insert(first);
                            self.draining = self.style == Style::Librdkafka;
                        }
                        3 | 6 | 7 | 56 => {
                            self.again.insert(first);
                            self.draining = self.style == Style::Librdkafka;
                            std::thread::sleep(Duration::from_millis(self.dice.roll(4)));
                        }
                        other => panic!("set {first}: code {other}; {:#?}", self.history),
                    }
                }
            }
        }
    }
}

fn storm(seed: u64, max_in_flight: usize) {
    const PRODUCERS: i64 = 3;
    const RECORDS: usize = 300;
    let mut dice = Dice::new(seed);
    let style = match std::env::var("REVIEW_STYLE").as_deref() {
        Ok("java") => Style::Java,
        Ok("librdkafka") => Style::Librdkafka,
        Ok("eager") => Style::Eager,
        _ => [Style::Java, Style::Librdkafka][(seed % 2) as usize],
    };
    let format = [Format::V1, Format::V2][(seed / 2 % 2) as usize];
    let drops = seed / 4 % 2 == 0;
    let fail = Arc::new(AtomicBool::new(false));
    let c = cluster_on(format, Arc::clone(&fail));
    c.rounds.resends.store(true, Ordering::SeqCst);
    c.next_rounds((0..20_000).map(|_| match dice.roll(12) {
        0 => Round::Lost,
        1..=5 => {
            let pause = Duration::from_millis(dice.roll(6));
            Round::Then(Box::new(move || std::thread::sleep(pause)))
        }
        _ => Round::Reached,
    }));
    let (addr, _runtime) = gateway_with(c.bridge.clone(), None, max_in_flight);
    let done = Arc::new(AtomicBool::new(false));
    let trouble = {
        let (meta, done, fail) = (c.meta.clone(), Arc::clone(&done), Arc::clone(&fail));
        let mut dice = Dice::new(seed + 1_000_003);
        std::thread::spawn(move || {
            while !done.load(Ordering::SeqCst) {
                std::thread::sleep(Duration::from_millis(20 + dice.roll(60)));
                match dice.roll(3) {
                    0 => fail.store(true, Ordering::SeqCst),
                    _ => {
                        asked_for_the_lease(&meta, 14);
                        std::thread::sleep(Duration::from_millis(1 + dice.roll(15)));
                        asked_for_the_lease(&meta, 0);
                    }
                }
            }
            fail.store(false, Ordering::SeqCst);
        })
    };
    let producers: Vec<_> = (0..PRODUCERS)
        .map(|index| {
            let mut dice = Dice::new(seed * 31 + index as u64 + 7);
            let mut sets = std::collections::BTreeMap::new();
            let mut first = 0;
            while first < RECORDS {
                // Up to 6 records, and an append takes 4: some sets are split.
                let count = (1 + dice.roll(6) as usize).min(RECORDS - first);
                let values = (first..first + count)
                    .map(|i| format!("{index}-{i:05}"))
                    .collect();
                sets.insert(first as i32, values);
                first += count;
            }
            let client = Strict {
                addr,
                id: 100 + index,
                style,
                dice,
                fresh: sets.keys().copied().collect(),
                sets,
                again: Default::default(),
                under_way: VecDeque::new(),
                draining: false,
                bridge: Arc::clone(&c.bridge),
                correlation: 0,
                out_of_order: Vec::new(),
                history: VecDeque::new(),
                since: 0,
            };
            std::thread::spawn(move || client.run(drops))
        })
        .collect();
    let ended: Vec<_> = producers.into_iter().map(|p| p.join()).collect();
    done.store(true, Ordering::SeqCst);
    trouble.join().unwrap();
    asked_for_the_lease(&c.meta, 0);
    let what = format!("seed {seed} {style:?} {format:?} drops {drops}");
    let mut out_of_order = Vec::new();
    for end in ended {
        out_of_order.extend(end.unwrap_or_else(|_| panic!("{what}: a producer ended badly")));
    }
    let log = c.read();
    for index in 0..PRODUCERS {
        let prefix = format!("{index}-");
        let its: Vec<&String> = log.iter().filter(|v| v.starts_with(&prefix)).collect();
        let sent: Vec<String> = (0..RECORDS).map(|i| format!("{index}-{i:05}")).collect();
        assert!(
            its.iter().copied().eq(sent.iter()),
            "{what}: producer {index} has {} records in the log: {its:?}",
            its.len()
        );
    }
    let groups = c.broker.group_commit().unwrap().metrics();
    println!(
        "{what}: in flight {max_in_flight}, {} requests in {} groups, {} overlapped, {} told out \
         of order, {} of them head of line",
        groups.requests_total(),
        groups.commits_total(),
        groups.overlapped_total(),
        out_of_order.len(),
        out_of_order
            .iter()
            .filter(|told| told.starts_with("head true"))
            .count()
    );
    if max_in_flight > 1 {
        assert!(out_of_order.is_empty(), "{what}: {}", out_of_order[0]);
    }
}

/// REVIEW E. Strict clients of both kinds against lost rounds, late leases,
/// failed syncs of the leader, short deadlines, a small queue and dropped
/// connections, all at once.
#[test]
fn review_storm() {
    let number = |name: &str, or: u64| {
        std::env::var(name).map_or(or, |value| value.parse().expect("a number"))
    };
    let (from, count) = (number("REVIEW_FROM", 0), number("REVIEW_SEEDS", 8));
    let max_in_flight = number("REVIEW_IN_FLIGHT", 5) as usize;
    let mut bad = Vec::new();
    let step = number("REVIEW_STEP", 1);
    for seed in (0..count).map(|i| from + i * step) {
        let ran = catch_unwind(AssertUnwindSafe(|| storm(seed, max_in_flight)));
        if let Err(problem) = ran {
            let said = problem
                .downcast_ref::<String>()
                .cloned()
                .unwrap_or_else(|| "?".to_owned());
            println!("BAD seed {seed}: {said}");
            bad.push(seed);
        }
    }
    assert!(bad.is_empty(), "bad seeds: {bad:?}");
}
