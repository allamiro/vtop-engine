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
#[path = "shared_producer/sequence_limit.rs"]
mod sequence_limit;
#[path = "shared_producer/storm.rs"]
mod storm;

use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::producer::{BaseProducer, BaseRecord, DeliveryResult, Producer as _, ProducerContext};
use rdkafka::{ClientConfig, ClientContext, Message as _};
use std::collections::VecDeque;
use std::io::{Read as _, Write as _};
use std::net::{SocketAddr, TcpStream};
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
use vtop_broker::{LocalBroker, MetaFencingEpoch, ProducerEpochJournal};
use vtop_core::config::KafkaSourceConfig;
use vtop_core::types::{SourceType, TelemetryFormat};
use vtop_kafka::{
    Appended, Bridge, ErrorCode, Gateway, GatewayConfig, GroupConfig, LeaseState, LeaseView,
    MemoryOffsetStore, NativeBridge, NativeBridgeConfig, Record, RecordBatch, RemoteBridge,
    RemoteConfig, Sequenced,
};
use vtop_log::env::Env;
use vtop_log::{
    sealed_artifact_path, ActiveSegment, KeyRange, RangeLineage, SegmentConfig, SegmentConfigV2,
    SegmentDescriptor, SegmentDescriptorV2, SegmentReceiver, SegmentSet, TransferArtifact,
    PRODUCER_SEQUENCE_WINDOW,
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

/// For a leader that gathers produce requests into groups, as a data node does,
/// and has two of them under way.
fn groups() -> GroupCommitConfig {
    GroupCommitConfig {
        max_delay: Duration::ZERO,
        max_records: 4096,
        max_bytes: 4 << 20,
        max_pending_requests: 256,
    }
}

/// A cluster with such a leader.
fn cluster_with_groups() -> Cluster {
    cluster_with(Format::V2, 4096, Some(groups()))
}

fn cluster_with(
    format: Format,
    max_append_records: usize,
    groups: Option<GroupCommitConfig>,
) -> Cluster {
    cluster_over(format, max_append_records, groups, |_, _, log| log.into())
}

/// The same, and `before` makes of the empty log of each replica, in its
/// directory, the one it starts with.
fn cluster_over(
    format: Format,
    max_append_records: usize,
    groups: Option<GroupCommitConfig>,
    before: impl Fn(&TempDir, &RangeIdentity, ActiveSegment) -> SegmentSet,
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
        let log = before(&dir, &range, segment(&dir, id, &range, format));
        let epochs = ProducerEpochJournal::open(dir.path().join("epochs")).unwrap();
        dirs.push(dir);
        (log, epochs)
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
    let replicas = Arc::clone(&rounds) as Arc<dyn ReplicaSet>;
    let (broker, bridge) = leader_over(log, epochs, &range, &meta, replicas, groups);
    let bridge = NativeBridgeConfig {
        max_append_records,
        ..bridge
    };
    Cluster {
        _dirs: dirs,
        range,
        meta,
        bridge: Arc::new(NativeBridge::new(Arc::clone(&broker), bridge).unwrap()),
        broker,
        followers,
        rounds,
    }
}

/// A leader over a log, which knows of no committed mark yet, and what its
/// bridge is built with.
fn leader_over(
    log: impl Into<SegmentSet>,
    epochs: ProducerEpochJournal,
    range: &RangeIdentity,
    meta: &MetaFencingEpoch,
    replicas: Arc<dyn ReplicaSet>,
    groups: Option<GroupCommitConfig>,
) -> (Arc<LocalBroker>, NativeBridgeConfig) {
    let broker = LocalBroker::with_replication(
        log,
        epochs,
        range.clone(),
        EPOCH,
        meta.clone(),
        LEADER,
        Some(ClusterCommittedOffset::new(0)),
        Some(replicas),
    )
    .unwrap();
    let broker = match groups {
        Some(groups) => broker.with_group_commit(groups).unwrap(),
        None => broker,
    };
    let bridge = NativeBridgeConfig {
        topic: TOPIC.to_owned(),
        producer_id: PRODUCER,
        durability: Durability::Quorum,
        fetch_max_records: 1024,
        max_append_records: 4096,
        max_append_bytes: 4 << 20,
    };
    (Arc::new(broker), bridge)
}

impl Cluster {
    /// The leader is killed and started again, within its lease. Its log is on
    /// its disk, and the last mark it stored is an old one.
    fn killed_and_started(self, groups: Option<GroupCommitConfig>) -> Self {
        self.killed_changed_and_started(|_| (), groups)
    }

    /// The same, and `change` is done to its directory while it is down.
    fn killed_changed_and_started(
        self,
        change: impl FnOnce(&mut TempDir),
        groups: Option<GroupCommitConfig>,
    ) -> Self {
        self.changed_and_started_on(change, &Env::real(), groups, 4096)
    }

    /// The leader is started again, with its log on `disk`.
    fn started_on(
        self,
        disk: &Env,
        groups: Option<GroupCommitConfig>,
        max_append_records: usize,
    ) -> Self {
        self.changed_and_started_on(|_| (), disk, groups, max_append_records)
    }

    fn changed_and_started_on(
        self,
        change: impl FnOnce(&mut TempDir),
        disk: &Env,
        groups: Option<GroupCommitConfig>,
        max_append_records: usize,
    ) -> Self {
        let Self {
            _dirs: mut dirs,
            range,
            meta,
            broker,
            followers,
            rounds,
            bridge,
        } = self;
        drop((bridge, broker));
        change(&mut dirs[0]);
        let mut log = SegmentSet::open_in(disk, dirs[0].path())
            .unwrap()
            .expect("the leader's log");
        // As a data node has it: a commit syncs its records and its marker at once.
        log.sync_marker_beside_records();
        let epochs = ProducerEpochJournal::open(dirs[0].path().join("epochs")).unwrap();
        let replicas = Arc::clone(&rounds) as Arc<dyn ReplicaSet>;
        let (broker, bridge) = leader_over(log, epochs, &range, &meta, replicas, groups);
        let bridge = NativeBridgeConfig {
            max_append_records,
            ..bridge
        };
        Self {
            _dirs: dirs,
            range,
            meta,
            bridge: Arc::new(NativeBridge::new(Arc::clone(&broker), bridge).unwrap()),
            broker,
            followers,
            rounds,
        }
    }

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

/// A Produce request as it goes on the wire: version 8, `acks=all`, one set of an
/// idempotent producer for the one partition.
fn produce_frame(correlation: i32, who: Sequenced, set: &RecordBatch, timeout_ms: i32) -> Vec<u8> {
    let records = RecordBatch::encode(
        0,
        who.producer_id,
        who.producer_epoch,
        who.first_sequence,
        &set.records,
    );
    let mut e = vtop_kafka::Encoder::new();
    e.i16(0);
    e.i16(8);
    e.i32(correlation);
    e.string("a client");
    e.nullable_string(None);
    e.i16(-1);
    e.i32(timeout_ms);
    e.array_len(1);
    e.string(TOPIC);
    e.array_len(1);
    e.i32(0);
    e.nullable_bytes(Some(&records));
    let body = e.into_vec();
    let mut frame = i32::try_from(body.len()).unwrap().to_be_bytes().to_vec();
    frame.extend(body);
    frame
}

/// Which of those requests `answer` is for, its code, and its offset.
fn produce_answer(answer: &[u8]) -> (i32, i16, i64) {
    let correlation = i32::from_be_bytes(answer[..4].try_into().unwrap());
    // Topics, a name, partitions, and an index come before the code.
    let at = 4 + 4 + 2 + TOPIC.len() + 4 + 4;
    let code = i16::from_be_bytes(answer[at..at + 2].try_into().unwrap());
    let offset = i64::from_be_bytes(answer[at + 2..at + 10].try_into().unwrap());
    (correlation, code, offset)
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

/// Producer 7 of a Kafka client, with the next set at `first_sequence`.
fn producer_7(first_sequence: u64) -> Option<Sequenced> {
    Some(Sequenced {
        producer_id: 7,
        producer_epoch: 0,
        first_sequence: i32::try_from(first_sequence).unwrap(),
    })
}

/// A cluster with more records of producer 7 in the log than its retry window
/// holds, the first of them alone. Every set was acknowledged. The next one is
/// at the returned sequence.
fn a_producer_past_its_window(c: Cluster) -> (Cluster, u64) {
    const SET: u64 = 4_096;
    assert_eq!(c.produce_as(&["first"], producer_7(0)), Ok(0));
    let set = vec!["x"; SET as usize];
    let mut next = 1;
    while next <= PRODUCER_SEQUENCE_WINDOW {
        assert_eq!(c.produce_as(&set, producer_7(next)), Ok(next as i64));
        next += SET;
    }
    (c, next)
}

/// More sets than the log's retry window holds were acknowledged, one at a
/// time. The answer to the first was lost, and the leader is killed: it comes
/// back with an old mark. The client sends the first set again, and nothing
/// else before it is told that it was delivered. Nobody else writes, so that
/// answer depends on this set alone.
///
/// Red while nothing brings the mark to records that no resend names: the
/// client is told to retry for ever.
#[test]
fn a_retry_below_the_window_ends_after_a_leader_restart() {
    for (format, groups) in [(Format::V1, None), (Format::V2, Some(groups()))] {
        let what = format!("{format:?}, groups {}", groups.is_some());
        let (c, next) = a_producer_past_its_window(cluster_with(format, 4096, groups.clone()));
        let c = c.killed_and_started(groups);
        let tries: Vec<_> = (0..20)
            .map(|_| c.produce_as(&["first"], producer_7(0)))
            .collect();
        assert!(
            tries.contains(&Err(ErrorCode::DuplicateSequenceNumber)),
            "{what}: a delivered set is never called delivered: {tries:?}"
        );
        assert_eq!(c.log_end(), next, "{what}: it was not written again");
        let after = c.produce_as(&["next"], producer_7(next));
        assert_eq!(after, Ok(next as i64), "{what}");
    }
}

/// The same, and no follower answers when the set is sent again. This leader
/// cannot know that it was delivered: for all it knows, no quorum has the
/// record. So the client has to ask again.
///
/// Red when the leader's own log is enough for "delivered".
#[test]
fn a_retry_below_the_window_is_not_called_delivered_without_a_quorum() {
    for (format, groups) in [(Format::V1, None), (Format::V2, Some(groups()))] {
        let what = format!("{format:?}, groups {}", groups.is_some());
        let (c, next) = a_producer_past_its_window(cluster_with(format, 4096, groups.clone()));
        let c = c.killed_and_started(groups);
        c.next_rounds([Round::Lost, Round::Lost]);
        for _ in 0..2 {
            let told = c.produce_as(&["first"], producer_7(0));
            assert_eq!(told, Err(ErrorCode::RequestTimedOut), "{what}");
            assert_eq!(c.read(), [""; 0], "{what}: no quorum is known to hold any");
        }
        let told = c.produce_as(&["first"], producer_7(0));
        assert_eq!(told, Err(ErrorCode::DuplicateSequenceNumber), "{what}");
        assert_eq!(c.log_end(), next, "{what}: it was not written again");
    }
}

/// The same with a set that begins below the window and ends inside it, and a
/// stored mark that ends inside the set. What is below the window has a quorum.
/// The rest of the set has none that the leader knows of, and the client gets
/// one answer for all of it.
///
/// Red when the mark only has to cover what is below the window.
#[test]
fn a_retry_that_ends_past_the_mark_is_not_called_delivered_without_a_quorum() {
    for (format, groups) in [(Format::V1, None), (Format::V2, Some(groups()))] {
        let what = format!("{format:?}, groups {}", groups.is_some());
        let (c, next) = a_producer_past_its_window(cluster_with(format, 4096, groups.clone()));
        // Now the first two records are too old, and the second is the first of
        // a set.
        assert_eq!(
            c.produce_as(&["more"], producer_7(next)),
            Ok(next as i64),
            "{what}"
        );
        let c = c.killed_and_started(groups);
        c.broker.cluster_committed().unwrap().advance_to(2);
        let set = vec!["x"; 4096];
        c.next_rounds([Round::Lost]);
        let told = c.produce_as(&set, producer_7(1));
        assert_eq!(told, Err(ErrorCode::RequestTimedOut), "{what}");
        let told = c.produce_as(&set, producer_7(1));
        assert_eq!(told, Err(ErrorCode::DuplicateSequenceNumber), "{what}");
        assert_eq!(c.log_end(), next + 1, "{what}: it was not written again");
    }
}

/// What a repair does to a replica: a new directory gets the sealed segments of
/// another log and a new tail. The journal of producer names is not copied.
fn rebuilt_by_a_repair(dir: &mut TempDir) {
    let env = Env::real();
    let mut from = SegmentSet::open_in(&env, dir.path()).unwrap().unwrap();
    from.roll_minting().unwrap();
    let to = tempfile::tempdir().unwrap();
    std::fs::write(to.path().join(vtop_log::REPAIR_OWNER_MARKER), "a repair\n").unwrap();
    let receiver = SegmentReceiver::open(&env, to.path()).unwrap();
    for segment in from.sealed() {
        let mut staged = receiver.begin(segment.base_offset()).unwrap();
        for artifact in [
            TransferArtifact::Segment,
            TransferArtifact::Manifest,
            TransferArtifact::Producers,
        ] {
            let path = sealed_artifact_path(segment.path(), artifact).unwrap();
            let Ok(bytes) = std::fs::read(path) else {
                continue;
            };
            staged.append_artifact(artifact, &bytes).unwrap();
            staged.finish_artifact(artifact).unwrap();
        }
        staged.install().unwrap();
    }
    drop(SegmentSet::adopt_in(&env, to.path(), Uuid::from_u128(0xEA)).unwrap());
    *dir = to;
}

/// The last record of the log is of a client that has gone, and the leader's
/// journal of producer names is new: it was lost, or the replica was rebuilt. A
/// v1 log does not name the writer of that record, so the record cannot be sent
/// to a follower. The retry ends all the same: it names its own producer, and a
/// quorum that holds that one's newest record holds the older ones. The mark
/// moves that far and no further.
///
/// Red while the round has to begin with the last record of the log: the client
/// is told to retry for ever.
#[test]
fn a_retry_below_the_window_ends_on_a_leader_that_cannot_name_the_last_producer() {
    for (format, groups) in [(Format::V1, None), (Format::V2, Some(groups()))] {
        for rebuilt in [false, true] {
            let what = format!("{format:?}, groups {}, rebuilt {rebuilt}", groups.is_some());
            let c = cluster_with(format, 4096, groups.clone());
            let (c, next) = a_producer_past_its_window(c);
            assert_eq!(c.produce(&["another"]), Ok(next as i64), "{what}");
            let change = |dir: &mut TempDir| {
                if rebuilt {
                    rebuilt_by_a_repair(dir);
                } else {
                    std::fs::remove_file(dir.path().join("epochs")).unwrap();
                }
            };
            let c = c.killed_changed_and_started(change, groups.clone());
            assert_eq!(c.log_end(), next + 1, "{what}");
            c.next_rounds([Round::Lost]);
            let told = c.produce_as(&["first"], producer_7(0));
            assert_eq!(told, Err(ErrorCode::RequestTimedOut), "{what}");
            let told = c.produce_as(&["first"], producer_7(0));
            assert_eq!(told, Err(ErrorCode::DuplicateSequenceNumber), "{what}");
            let mark = c.broker.cluster_committed().unwrap().get();
            let to = match format {
                Format::V1 => next,
                // It names every writer, so the whole log is sent.
                Format::V2 => next + 1,
            };
            assert_eq!(mark, to, "{what}");
            let after = c.produce_as(&["next"], producer_7(next));
            assert_eq!(after, Ok(next as i64 + 1), "{what}");
        }
    }
}

/// Both sets of a producer were acknowledged, and nothing of it is under way. A
/// copy of the first, left behind on a connection the client gave up, comes now
/// and meets a late lease. The client never sends that set again, so its next
/// one must be taken.
///
/// Red when the copy's failure is remembered like one whose retry is coming:
/// every later set of the producer is told to retry, for ever.
#[test]
fn a_late_copy_of_a_delivered_set_holds_nothing_back() {
    for format in [Format::V1, Format::V2] {
        let c = cluster(format, 4096);
        assert_eq!(c.produce_as(&["0"], producer_7(0)), Ok(0));
        assert_eq!(c.produce_as(&["1"], producer_7(1)), Ok(1));
        asked_for_the_lease(&c.meta, 14);
        let copy = c.produce_as(&["0"], producer_7(0));
        assert_eq!(copy, Err(ErrorCode::NotLeaderOrFollower));
        asked_for_the_lease(&c.meta, 0);
        assert_eq!(c.produce_as(&["2"], producer_7(2)), Ok(2), "{format:?}");
        assert_eq!(c.read(), ["0", "1", "2"]);
    }
}

/// The same, where the leader was killed in between and comes back with an old
/// mark. So the copy's record is in the log, and nothing says that a quorum has
/// it. The copy finds no quorum either, and is not told that it was delivered.
/// Then another client's record moves the mark, or nobody writes: the next set
/// of the producer is taken either way, at the latest when it comes again.
///
/// Red when records in the log hold a later set back until the mark covers them
/// and nothing moves it.
#[test]
fn a_late_copy_after_a_restart_holds_nothing_back() {
    for (format, another_writes) in [
        (Format::V1, false),
        (Format::V1, true),
        (Format::V2, false),
        (Format::V2, true),
    ] {
        let what = format!("{format:?}, another writes: {another_writes}");
        let c = cluster(format, 4096);
        assert_eq!(c.produce_as(&["0"], producer_7(0)), Ok(0));
        assert_eq!(c.produce_as(&["1"], producer_7(1)), Ok(1));
        let c = c.killed_and_started(None);
        c.next_rounds([Round::Lost, Round::Lost]);
        for _ in 0..2 {
            let copy = c.produce_as(&["0"], producer_7(0));
            assert_eq!(copy, Err(ErrorCode::RequestTimedOut), "{what}");
        }
        if another_writes {
            assert_eq!(c.produce(&["another"]), Ok(2), "{what}");
        } else {
            let held = c.produce_as(&["2"], producer_7(2));
            assert_eq!(held, Err(ErrorCode::RequestTimedOut), "{what}: once");
            assert_eq!(c.log_end(), 2, "{what}: not in the log yet");
        }
        let end = c.log_end();
        let taken = c.produce_as(&["2"], producer_7(2));
        assert_eq!(taken, Ok(end as i64), "{what}");
        assert_eq!(c.log_end(), end + 1, "{what}");
    }
}

/// The same with the copies of two sets, as a connection that was given up can
/// have had five requests in it. The first copy finds no quorum and the second is
/// held behind it. Neither comes again, so the producer's next set is taken when
/// it comes a second time.
///
/// Red when only the lowest set held back is remembered: that is the second copy,
/// and the next set looks new each time it comes.
#[test]
fn two_late_copies_after_a_restart_hold_nothing_back() {
    for format in [Format::V1, Format::V2] {
        let c = cluster(format, 4096);
        for (at, value) in ["0", "1", "2"].into_iter().enumerate() {
            assert_eq!(c.produce_as(&[value], producer_7(at as u64)), Ok(at as i64));
        }
        let c = c.killed_and_started(None);
        c.next_rounds([Round::Lost]);
        let wait = Err(ErrorCode::RequestTimedOut);
        assert_eq!(c.produce_as(&["0"], producer_7(0)), wait, "{format:?}");
        assert_eq!(c.produce_as(&["1"], producer_7(1)), wait, "{format:?}");
        // The next two, as a client with both under way sends them.
        assert_eq!(c.produce_as(&["3"], producer_7(3)), wait, "{format:?}");
        assert_eq!(c.produce_as(&["4"], producer_7(4)), wait, "{format:?}");
        assert_eq!(c.produce_as(&["3"], producer_7(3)), Ok(3), "{format:?}");
        assert_eq!(c.produce_as(&["4"], producer_7(4)), Ok(4), "{format:?}");
        assert_eq!(c.read(), ["0", "1", "2", "3", "4"]);
    }
}

/// A set is told to come again, comes again, and then fails for good. Nobody
/// sends it a third time, so the sets after it are out of order, and have to
/// hear that: "retry" would be a hang. First the log refuses it, then the
/// bridge, before the log is asked.
///
/// Red when a failure for good leaves the earlier one remembered.
#[test]
fn a_retry_that_fails_for_good_is_not_waited_for() {
    let out_of_order = Err(ErrorCode::OutOfOrderSequenceNumber);
    let c = cluster(Format::V2, 4096);
    asked_for_the_lease(&c.meta, 14);
    let first = c.produce_as(&["5"], producer_7(5));
    assert_eq!(first, Err(ErrorCode::NotLeaderOrFollower));
    asked_for_the_lease(&c.meta, 0);
    assert_eq!(c.produce_as(&["5"], producer_7(5)), out_of_order);
    assert_eq!(c.produce_as(&["6"], producer_7(6)), out_of_order);

    asked_for_the_lease(&c.meta, 14);
    let first = c.produce_as(&["0"], producer_7(0));
    assert_eq!(first, Err(ErrorCode::NotLeaderOrFollower));
    asked_for_the_lease(&c.meta, 0);
    let mut unstorable = batch(&["0"]);
    unstorable.records[0].value = None;
    let refused = c.bridge.produce(TOPIC, &[unstorable], producer_7(0));
    assert_eq!(refused.err(), Some(ErrorCode::InvalidRecord));
    assert_eq!(c.produce_as(&["1"], producer_7(1)), out_of_order);
    assert_eq!(c.log_end(), 0);
}

/// Set 0 fails, and set 1 behind it is told to come again as well. The client
/// sends 0 again, and its new set 2 reaches the leader before 1 does. 2 is only
/// behind 1, which is still to come, and a client may take "out of order" for
/// the end.
///
/// Red when only the lowest set is remembered: it has landed, and 2 goes to the
/// log.
#[test]
fn a_set_waits_for_each_failed_one_before_it() {
    let c = cluster(Format::V2, 4096);
    asked_for_the_lease(&c.meta, 14);
    let first = c.produce_as(&["0"], producer_7(0));
    assert_eq!(first, Err(ErrorCode::NotLeaderOrFollower));
    asked_for_the_lease(&c.meta, 0);
    let wait = Err(ErrorCode::RequestTimedOut);
    assert_eq!(c.produce_as(&["1"], producer_7(1)), wait, "behind 0");
    assert_eq!(c.produce_as(&["0"], producer_7(0)), Ok(0));
    assert_eq!(c.produce_as(&["2"], producer_7(2)), wait, "behind 1");
    assert_eq!(c.produce_as(&["1"], producer_7(1)), Ok(1));
    assert_eq!(c.produce_as(&["2"], producer_7(2)), Ok(2));
    assert_eq!(c.read(), ["0", "1", "2"]);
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

/// What a test waits for at most, where a fault would be a hang.
const SOON: Duration = Duration::from_secs(30);

/// A set that a thread of its own appends. The channel says when it has its
/// place in the log's order.
type Beside = (
    std::thread::JoinHandle<Result<i64, ErrorCode>>,
    mpsc::Receiver<()>,
);

/// One set of `count` records of producer 7 from `first` on.
fn append_beside(c: &Cluster, first: u64, count: u64) -> Beside {
    append_beside_as(c, producer_7(first), count)
}

fn append_beside_as(c: &Cluster, who: Option<Sequenced>, count: u64) -> Beside {
    let (place, placed) = mpsc::channel();
    let bridge = Arc::clone(&c.bridge);
    let set = batch(&vec!["x"; usize::try_from(count).unwrap()]);
    let append = std::thread::spawn(move || {
        bridge
            .produce_ordered(TOPIC, &[set], who, &mut || place.send(()).unwrap())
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

/// The sets of one record at `firsts`, each sent once the one before has its
/// place or is refused, as a gateway session does. Their answers, in order.
fn all_at_once(c: &Cluster, firsts: &[u64]) -> Vec<Result<i64, ErrorCode>> {
    let sent: Vec<_> = firsts
        .iter()
        .map(|first| {
            let (append, placed) = append_beside(c, *first, 1);
            let placed = placed.recv_timeout(SOON);
            assert_ne!(placed, Err(mpsc::RecvTimeoutError::Timeout), "{first}");
            append
        })
        .collect();
    sent.into_iter().map(|set| set.join().unwrap()).collect()
}

/// A producer's five sets fail before the log has any of them. Its client sends
/// all five again at once, as librdkafka does, while the range is busy with
/// others, so that the first is queued and not appended. The rest take their
/// places behind it, and none is told to come once more.
///
/// Red when a failed set holds the later ones back until it has landed. Each of
/// them is told to retry then, whenever it comes, for as long as the first is
/// queued.
#[test]
fn sets_sent_again_together_take_their_places_together() {
    let firsts = [0, 1, 2, 3, 4];
    let c = cluster_with_groups();
    c.rounds.resends.store(true, Ordering::SeqCst);
    asked_for_the_lease(&c.meta, 14);
    for told in all_at_once(&c, &firsts) {
        assert!(
            matches!(
                told,
                Err(ErrorCode::NotLeaderOrFollower | ErrorCode::RequestTimedOut)
            ),
            "{told:?}"
        );
    }
    asked_for_the_lease(&c.meta, 0);
    assert_eq!(c.log_end(), 0);

    // Two other producers: the round of one, and behind it the group of the
    // other, which has the lead until that round is over.
    let other = |producer_id| {
        let who = Sequenced {
            producer_id,
            producer_epoch: 0,
            first_sequence: 0,
        };
        append_beside_as(&c, Some(who), 1)
    };
    let (began, has_begun) = mpsc::channel();
    let (go_on, may_go_on) = mpsc::channel();
    c.next_rounds([Round::Waits(began, may_go_on)]);
    let (replicating, _placed) = other(8);
    has_begun.recv_timeout(SOON).expect("its round has begun");
    let (leading, _also_placed) = other(9);
    let started = Instant::now();
    while c.log_end() < 2 {
        assert!(started.elapsed() < SOON, "the second is not appended");
        std::thread::sleep(Duration::from_millis(1));
    }

    let again: Vec<_> = firsts
        .iter()
        .map(|first| {
            let (append, placed) = append_beside(&c, *first, 1);
            let placed = placed.recv_timeout(SOON);
            assert_eq!(placed, Ok(()), "{first} is behind sets in the broker");
            append
        })
        .collect();
    assert_eq!(c.log_end(), 2, "none of them is appended yet");
    go_on.send(()).unwrap();
    let lost = replicating.join().unwrap();
    assert_eq!(lost, Err(ErrorCode::RequestTimedOut));
    assert_eq!(leading.join().unwrap(), Ok(1));
    for (append, first) in again.into_iter().zip(firsts) {
        assert_eq!(append.join().unwrap(), Ok(2 + first as i64));
    }
    assert_eq!(c.log_end(), 7);
}

/// Copies of sets that were delivered come late to a leader that was killed and
/// has an old mark. No follower answers, and no copy comes again. Then the
/// client sends its next five sets at once, and again those that it is told to:
/// three times at most, and the log has them in order.
///
/// Red when only one of the sets that are held back is remembered.
#[test]
fn five_sets_at_once_go_on_behind_late_copies() {
    for (format, copies) in [(Format::V1, 1), (Format::V1, 5), (Format::V2, 2)] {
        let what = format!("{format:?}, {copies} copies");
        let c = cluster_with(format, 4096, Some(groups()));
        for first in 0..5 {
            assert_eq!(c.produce_as(&["x"], producer_7(first)), Ok(first as i64));
        }
        let c = c.killed_and_started(Some(groups()));
        c.online(false);
        for copy in 0..copies {
            let told = c.produce_as(&["x"], producer_7(copy));
            assert_eq!(told, Err(ErrorCode::RequestTimedOut), "{what}");
        }
        c.online(true);

        let mut left: Vec<u64> = (5..10).collect();
        let mut history = Vec::new();
        for _ in 0..3 {
            let told = all_at_once(&c, &left);
            history.push((left.clone(), told.clone()));
            let mut again = Vec::new();
            for (first, told) in left.into_iter().zip(told) {
                match told {
                    Ok(offset) => assert_eq!(offset, first as i64, "{what}: {history:?}"),
                    Err(code) => {
                        assert_eq!(code, ErrorCode::RequestTimedOut, "{what}: {history:?}");
                        again.push(first);
                    }
                }
            }
            left = again;
        }
        assert!(left.is_empty(), "{what}: {left:?} are left, {history:?}");
        assert_eq!(c.log_end(), 10, "{what}");
        assert_eq!(c.read().len(), 10, "{what}");
    }
}

/// Five sets were acknowledged and are too old for the retry window. Their
/// answers were lost, the leader is killed and has an old mark, and the client
/// sends all five again at once, with its next set behind them. The next set
/// waits until they are out of the way: it would push the first of them out of
/// the window. The five ask the followers once between them. Without a quorum
/// none is called delivered, and with one all of them are.
///
/// In some cases the leader cannot name the writer of the log's last record
/// either, which is of another client.
///
/// Red when the leader's own log is enough for "delivered", when nothing starts
/// a round, and when each of them starts one.
#[test]
fn several_retries_below_the_window_ask_for_a_quorum_once() {
    const SET: u64 = 4_096;
    for (format, nameless) in [
        (Format::V1, false),
        (Format::V1, true),
        (Format::V2, false),
        (Format::V2, true),
    ] {
        let what = format!("{format:?}, last writer unknown: {nameless}");
        let c = cluster_with(format, 4096, Some(groups()));
        let old = [0, 1, 2, 3, 4];
        for first in old {
            assert_eq!(c.produce_as(&["x"], producer_7(first)), Ok(first as i64));
        }
        let set = vec!["x"; SET as usize];
        let next = 5 + PRODUCER_SEQUENCE_WINDOW;
        for first in (5..next).step_by(SET as usize) {
            assert_eq!(c.produce_as(&set, producer_7(first)), Ok(first as i64));
        }
        let c = if nameless {
            assert_eq!(c.produce(&["another"]), Ok(next as i64), "{what}");
            let forget = |dir: &mut TempDir| {
                std::fs::remove_file(dir.path().join("epochs")).unwrap();
            };
            c.killed_changed_and_started(forget, Some(groups()))
        } else {
            c.killed_and_started(Some(groups()))
        };
        let end = c.log_end();
        let rounds = || *c.rounds.count.lock().unwrap();
        let before = rounds();
        let all_again = || {
            let old = old.map(|first| {
                let (append, placed) = append_beside(&c, first, 1);
                placed.recv_timeout(SOON).expect("the retry is queued");
                append
            });
            (old, append_beside(&c, next, 1))
        };

        let (began, has_begun) = mpsc::channel();
        let (go_on, may_go_on) = mpsc::channel();
        c.next_rounds([Round::Waits(began, may_go_on)]);
        let (retries, (behind, placed)) = all_again();
        has_begun.recv_timeout(SOON).expect("its round has begun");
        assert_eq!(
            placed.recv_timeout(Duration::from_millis(200)),
            Err(mpsc::RecvTimeoutError::Timeout),
            "{what}: the first retry would be out of the window"
        );
        go_on.send(()).unwrap();
        let wait = Err(ErrorCode::RequestTimedOut);
        for retry in retries {
            assert_eq!(retry.join().unwrap(), wait, "{what}");
        }
        assert_eq!(behind.join().unwrap(), wait, "{what}");
        assert_eq!(rounds(), before + 1, "{what}: one for all of them");
        assert_eq!(c.read(), [""; 0], "{what}: no quorum is known to hold any");
        assert_eq!(c.log_end(), end, "{what}");

        let (retries, (behind, _placed)) = all_again();
        for retry in retries {
            let told = retry.join().unwrap();
            assert_eq!(told, Err(ErrorCode::DuplicateSequenceNumber), "{what}");
        }
        assert_eq!(behind.join().unwrap(), Ok(end as i64), "{what}");
        assert_eq!(rounds(), before + 3, "{what}: and one for the next set");
        assert_eq!(c.log_end(), end + 1, "{what}: none was written again");
    }
}

/// A client's connection to a gateway. It writes its requests without waiting
/// for an answer, and reads the answers later.
struct Wire {
    socket: TcpStream,
    sent: i32,
    heard: i32,
}

/// The offset a set was acknowledged at, or the code it was refused with.
type Heard = Result<i64, i16>;

impl Wire {
    fn to(addr: SocketAddr) -> Self {
        let socket = TcpStream::connect(addr).unwrap();
        socket.set_nodelay(true).unwrap();
        socket.set_read_timeout(Some(SOON)).unwrap();
        Self {
            socket,
            sent: 0,
            heard: 0,
        }
    }

    fn send(&mut self, who: Sequenced, set: &RecordBatch) {
        self.sent += 1;
        let frame = produce_frame(self.sent, who, set, 20_000);
        self.socket.write_all(&frame).unwrap();
    }

    /// The answers to everything that was sent, in that order.
    fn hear(&mut self) -> Vec<Heard> {
        let mut heard = Vec::new();
        while self.heard < self.sent {
            let mut len = [0_u8; 4];
            self.socket.read_exact(&mut len).expect("an answer");
            let mut answer = vec![0_u8; i32::from_be_bytes(len) as usize];
            self.socket.read_exact(&mut answer).expect("all of it");
            self.heard += 1;
            let (correlation, code, offset) = produce_answer(&answer);
            assert_eq!(correlation, self.heard, "the answers changed their order");
            heard.push(if code == ErrorCode::None.as_i16() {
                Ok(offset)
            } else {
                Err(code)
            });
        }
        heard
    }
}

/// Producer 7 under one of its epochs.
fn producer_7_in(producer_epoch: i16, first_sequence: u64) -> Sequenced {
    Sequenced {
        producer_epoch,
        ..producer_7(first_sequence).unwrap()
    }
}

/// Waits until `count` records that were sent after the log ended at `start` are
/// in the broker: in the log, or in line behind a round that is held.
fn until_in_the_broker(c: &Cluster, start: u64, count: u64) {
    let started = Instant::now();
    loop {
        let in_line = c.broker.group_commit().unwrap().queued_requests() as u64;
        let there = c.log_end() - start + in_line;
        if there == count {
            return;
        }
        assert!(started.elapsed() < SOON, "{there} of {count} are there");
        std::thread::sleep(Duration::from_millis(1));
    }
}

/// A client starts a new epoch while five sets of its old one are in the broker,
/// and sends five more on a new connection, numbered from 0. To the log that is
/// another producer. Nothing refuses the old sets for it, whatever the setting, and
/// when the first of them misses its quorum, no new one is held back or told that
/// it is out of order. The log has the records of both, each once and in the order
/// they were sent.
///
/// Red when the epoch is not a part of the producer's name: the new sets then
/// have the numbers of the old ones, and other records.
#[test]
fn a_new_epoch_goes_on_while_five_sets_of_the_old_one_are_under_way() {
    for format in [Format::V1, Format::V2] {
        let c = cluster_with(format, 4096, Some(groups()));
        c.rounds.resends.store(true, Ordering::SeqCst);
        let (addr, _runtime) = gateway_with(c.bridge.clone(), None, 5);
        let (began, has_begun) = mpsc::channel();
        let (go_on, may_go_on) = mpsc::channel();
        c.next_rounds([Round::Waits(began, may_go_on)]);

        let (mut old, mut new) = (Wire::to(addr), Wire::to(addr));
        old.send(producer_7_in(0, 0), &batch(&["old 0"]));
        has_begun.recv_timeout(SOON).expect("its round has begun");
        for first in 1..5 {
            old.send(producer_7_in(0, first), &batch(&[&format!("old {first}")]));
        }
        until_in_the_broker(&c, 0, 5);
        for first in 0..5 {
            new.send(producer_7_in(1, first), &batch(&[&format!("new {first}")]));
        }
        until_in_the_broker(&c, 0, 10);
        go_on.send(()).unwrap();

        let timed_out: Heard = Err(ErrorCode::RequestTimedOut.as_i16());
        assert_eq!(
            new.hear(),
            [Ok(5), Ok(6), Ok(7), Ok(8), Ok(9)],
            "{format:?}"
        );
        assert_eq!(
            old.hear(),
            [timed_out, Ok(1), Ok(2), Ok(3), Ok(4)],
            "{format:?}"
        );
        let sent = ["old", "new"].map(|epoch| (0..5).map(move |i| format!("{epoch} {i}")));
        let sent: Vec<String> = sent.into_iter().flatten().collect();
        assert_eq!(c.read(), sent, "{format:?}");
    }
}

/// A set fails before the log has it, and the client gives it up and goes on with
/// the sets behind it. The log cannot take them: nobody says that the missing one
/// will never come. So they are told to retry each time, and not that they are out
/// of order, and nothing of them is written, with one request at a time as with
/// five. That ends with the client's own time-out, or as here with a new epoch: it
/// numbers them from 0, and all are taken the first time.
///
/// Red when the epoch is not a part of the producer's name, and when the bridge
/// does not remember the set that failed.
#[test]
fn sets_behind_one_that_was_given_up_go_on_under_a_new_epoch() {
    for (format, at_once) in [
        (Format::V1, 1),
        (Format::V1, 5),
        (Format::V2, 1),
        (Format::V2, 5),
    ] {
        let what = format!("{format:?}, {at_once} at once");
        let c = cluster_with(format, 4096, Some(groups()));
        let (addr, _runtime) = gateway_with(c.bridge.clone(), None, at_once);
        let mut wire = Wire::to(addr);
        wire.send(producer_7_in(0, 0), &batch(&["0"]));
        assert_eq!(wire.hear(), [Ok(0)], "{what}");
        asked_for_the_lease(&c.meta, 14);
        wire.send(producer_7_in(0, 1), &batch(&["given up"]));
        let refused: Heard = Err(ErrorCode::NotLeaderOrFollower.as_i16());
        assert_eq!(wire.hear(), [refused], "{what}");
        asked_for_the_lease(&c.meta, 0);

        let behind = ["2", "3", "4", "5", "6"];
        for _ in 0..3 {
            for (first, value) in (2..).zip(behind) {
                wire.send(producer_7_in(0, first), &batch(&[value]));
            }
            let again: Heard = Err(ErrorCode::RequestTimedOut.as_i16());
            assert_eq!(wire.hear(), [again; 5], "{what}");
            assert_eq!(c.log_end(), 1, "{what}: nothing of them is written");
        }

        let (began, has_begun) = mpsc::channel();
        let (go_on, may_go_on) = mpsc::channel::<()>();
        c.next_rounds([Round::Then(Box::new(move || {
            began.send(()).unwrap();
            may_go_on.recv().unwrap();
        }))]);
        for (first, value) in (0..).zip(behind) {
            wire.send(producer_7_in(1, first), &batch(&[value]));
        }
        has_begun.recv_timeout(SOON).expect("its round has begun");
        until_in_the_broker(&c, 1, at_once as u64);
        go_on.send(()).unwrap();
        assert_eq!(wire.hear(), [Ok(1), Ok(2), Ok(3), Ok(4), Ok(5)], "{what}");
        assert_eq!(c.read(), ["0", "2", "3", "4", "5", "6"], "{what}");
    }
}

/// The first of five sets fails for good, because the log cannot hold a record
/// without a value, and the others fail in a way the client retries. The client
/// takes the first out and counts again: each of the others comes back under the
/// numbers that are free now, with a new one behind them. The bridge remembers the
/// failed sets under their old numbers, and these sets are of other sizes, so no
/// old number fits a new one. It may hold a set back for that. But each time the
/// client sends what is left, one more lands at least, none is called out of order,
/// and the log has all of them once and in order.
///
/// Red when a failed set is waited for until it comes again under its old number.
#[test]
fn sets_numbered_again_after_a_failure_for_good_are_all_taken() {
    for (format, at_once) in [
        (Format::V1, 1),
        (Format::V1, 5),
        (Format::V2, 1),
        (Format::V2, 5),
    ] {
        let what = format!("{format:?}, {at_once} at once");
        let c = cluster_with(format, 4096, Some(groups()));
        let (addr, _runtime) = gateway_with(c.bridge.clone(), None, at_once);
        let mut wire = Wire::to(addr);
        let mut unstorable = batch(&["a1", "a2"]);
        unstorable.records[0].value = None;
        let good = [&["b1", "b2", "b3"][..], &["c"], &["d"], &["e"], &["f"]];

        asked_for_the_lease(&c.meta, 14);
        wire.send(producer_7_in(0, 0), &unstorable);
        let mut next = 2;
        for set in &good[..4] {
            wire.send(producer_7_in(0, next), &batch(set));
            next += set.len() as u64;
        }
        let told = wire.hear();
        assert_eq!(told[0], Err(ErrorCode::InvalidRecord.as_i16()), "{what}");
        let retried: [Heard; 2] = [ErrorCode::NotLeaderOrFollower, ErrorCode::RequestTimedOut]
            .map(|code| Err(code.as_i16()));
        assert!(
            told[1..].iter().all(|told| retried.contains(told)),
            "{what}: {told:?}"
        );
        asked_for_the_lease(&c.meta, 0);
        assert_eq!(c.log_end(), 0, "{what}");

        let mut left = Vec::new();
        let mut next = 0;
        for set in good {
            left.push((next, set));
            next += set.len() as u64;
        }
        let mut history = Vec::new();
        for _ in 0..good.len() {
            for (first, set) in &left {
                wire.send(producer_7_in(0, *first), &batch(set));
            }
            let told = wire.hear();
            history.push((left.clone(), told.clone()));
            let mut again = Vec::new();
            for ((first, set), told) in left.into_iter().zip(told) {
                match told {
                    Ok(offset) => assert_eq!(offset, first as i64, "{what}: {history:?}"),
                    Err(code) => {
                        let retry = ErrorCode::RequestTimedOut.as_i16();
                        assert_eq!(code, retry, "{what}: {history:?}");
                        again.push((first, set));
                    }
                }
            }
            left = again;
        }
        assert!(left.is_empty(), "{what}: {left:?} are left, {history:?}");
        history.retain(|(sent, _)| !sent.is_empty());
        println!("{what}: what was left was sent {} times", history.len());
        assert_eq!(c.read(), good.concat(), "{what}");
    }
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
