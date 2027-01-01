//! What a leader may acknowledge and show of the records it inherited (#727).
//!
//! Safety: a record a leader acknowledged, or let a consumer read, is on every
//! later leader. `vtop_broker::inherited` has the history that broke it: a
//! leader acknowledged the resend of an older epoch's record, and the leader
//! of an epoch in between later won with another record at the same offset.
//! Liveness: the producer's next record ends every wait; so does the return of
//! the node that led in between, if it wrote nothing there and the set is small
//! and unchanged.
//!
//! System model: three replicas over real files, each with its own epoch
//! history and its own view of the lease. A replica that is down takes and
//! answers nothing, and keeps its disk. Elections are made by hand and name
//! the epochs in between themselves; which epochs a real promotion names is
//! tested in vtop-node (`rivals.rs`, `inherited_records.rs`).
//!
//! The first half replicates by call (`Plane`). The second half runs the real
//! driver and server over mTLS, for what a session's fence tells the leader
//! and what a mark without a round may tell a follower.

use rcgen::{CertificateParams, DistinguishedName, DnType, KeyPair};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio::runtime::Runtime;
use uuid::Uuid;
use vtop_broker::committed_floor::CommittedFloorFile;
use vtop_broker::fencing_epochs::{EpochStart, FencingEpochJournal};
use vtop_broker::group_commit::GroupCommitConfig;
use vtop_broker::inherited::{FencedHistory, InheritedNews, Rival, INHERITED_WAIT_REPORT_EVERY};
use vtop_broker::lease_term::{LeaseClock, LeaseExpiry, LeaseTerm, Moment};
use vtop_broker::replication::{
    CatchUpRead, ClusterCommittedOffset, FlowControlConfig, InProcessFollower, LeaderLineage,
    LeaderLineageSnapshot, NetworkFollowerConfig, NetworkedReplicaSet, ReplicaPeerHandler,
    ReplicaPeerServer, ReplicaQuorumResult, ReplicaSet, ReplicaTlsMaterial,
};
use vtop_broker::{LocalBroker, MetaFencingEpoch, ProducerEpochJournal};
use vtop_log::env::Env;
use vtop_log::{
    KeyRange, RangeLineage, SegmentConfig, SegmentConfigV2, SegmentDescriptor, SegmentDescriptorV2,
    SegmentSet, PRODUCER_SEQUENCE_WINDOW,
};
use vtop_protocol::{
    CommittedHwmUpdate, Durability, ErrorCode, FetchRequest, Message, ProduceRecord,
    ProduceRequest, RangeIdentity, ReplicaAppendRequest, ReplicaAppendResponse,
    ReplicaFenceResponse, ReplicaStatusResponse, Role, WireFrame,
};

const A: usize = 0;
const B: usize = 1;
const C: usize = 2;
const PRODUCER: Uuid = Uuid::from_u128(0xC0);
const OTHER_PRODUCER: Uuid = Uuid::from_u128(0xC1);
const PATIENCE: Duration = Duration::from_secs(30);

fn node_id(node: usize) -> Uuid {
    Uuid::from_u128(0xA1 + node as u128)
}

fn range() -> RangeIdentity {
    RangeIdentity {
        topic: "events.v1".to_owned(),
        topic_epoch: 1,
        range_id: Uuid::from_u128(0xC1),
        range_generation: 0,
    }
}

/// The epoch `t` was granted to `node`, and that node's history could rule it
/// out: the rule of a replica set of three.
fn rival(epoch: u64, node: usize) -> Rival {
    Rival {
        epoch,
        holder: Some(node_id(node)),
        history_rules_out: true,
    }
}

type Refusal = (ErrorCode, String);

fn produce(
    broker: &LocalBroker,
    epoch: u64,
    producer: Uuid,
    sequence: u64,
    value: &str,
) -> Result<u64, Refusal> {
    produce_many(broker, epoch, producer, sequence, value, 1)
}

/// `count` records with the same value, in one request.
fn produce_many(
    broker: &LocalBroker,
    epoch: u64,
    producer: Uuid,
    sequence: u64,
    value: &str,
    count: usize,
) -> Result<u64, Refusal> {
    let frame = WireFrame {
        request_id: sequence + 1,
        stream_id: 1,
        message: Message::ProduceRequest(ProduceRequest {
            range: range(),
            fencing_epoch: epoch,
            producer_id: producer,
            producer_epoch: 1,
            first_sequence: sequence,
            durability: Durability::Quorum,
            records: vec![
                ProduceRecord {
                    timestamp_millis: 1_000,
                    key: b"k".to_vec(),
                    value: value.as_bytes().to_vec(),
                };
                count
            ],
        }),
    };
    match broker.handle(Role::Producer, frame).message {
        Message::ProduceResponse(response) => Ok(response.outcomes[0].offset),
        Message::Error(refused) => Err((refused.code, refused.message)),
        other => panic!("a produce was answered with {other:?}"),
    }
}

/// The records a consumer is given from `from` on, or the refusal.
fn fetch(broker: &LocalBroker, epoch: u64, from: u64) -> Result<Vec<String>, Refusal> {
    let frame = WireFrame {
        request_id: 1,
        stream_id: 2,
        message: Message::FetchRequest(FetchRequest {
            range: range(),
            fencing_epoch: epoch,
            start_offset: from,
            max_bytes: 1 << 20,
            max_records: 1_000,
        }),
    };
    match broker.handle(Role::Consumer, frame).message {
        Message::FetchResponse(response) => Ok(response
            .records
            .into_iter()
            .map(|record| String::from_utf8(record.value).unwrap())
            .collect()),
        Message::Error(refused) => Err((refused.code, refused.message)),
        other => panic!("a fetch was answered with {other:?}"),
    }
}

/// One replica's disk and its view of the lease.
struct Node {
    index: usize,
    dir: TempDir,
    v2: bool,
    meta: MetaFencingEpoch,
}

impl Node {
    fn new(index: usize, v2: bool, clock: LeaseClock) -> Self {
        Self {
            index,
            dir: tempfile::tempdir().unwrap(),
            v2,
            meta: MetaFencingEpoch::new_inactive(0).on_clock(clock),
        }
    }

    fn open_log(&self) -> SegmentSet {
        let env = Env::real();
        if let Some(set) = SegmentSet::open_in(&env, self.dir.path()).unwrap() {
            return set;
        }
        let range = range();
        let lineage = RangeLineage {
            range_id: range.range_id,
            generation: range.range_generation,
            key_range: KeyRange::full(),
            parents: Vec::new(),
        };
        let segment_id = Uuid::from_u128(0xD0);
        if self.v2 {
            SegmentSet::create_v2_in(
                &env,
                self.dir.path(),
                SegmentDescriptorV2 {
                    segment_id,
                    topic: range.topic,
                    topic_epoch: range.topic_epoch,
                    lineage,
                    base_offset: 0,
                    segment_generation: 0,
                    creation_node_id: node_id(A),
                    creation_fencing_epoch: 1,
                },
                SegmentConfigV2::default(),
            )
            .unwrap()
        } else {
            SegmentSet::create_in(
                &env,
                self.dir.path(),
                SegmentDescriptor {
                    segment_id,
                    topic: range.topic,
                    topic_epoch: range.topic_epoch,
                    lineage,
                    base_offset: 0,
                },
                SegmentConfig::default(),
            )
            .unwrap()
        }
    }

    fn epochs(&self) -> ProducerEpochJournal {
        ProducerEpochJournal::open(self.dir.path().join("epochs")).unwrap()
    }

    fn history(&self) -> FencingEpochJournal {
        FencingEpochJournal::open(self.dir.path().join("fencing-epochs")).unwrap()
    }

    fn floor(&self) -> CommittedFloorFile {
        CommittedFloorFile::open(self.dir.path().join("committed-floor")).unwrap()
    }

    fn follower(&self) -> Arc<InProcessFollower> {
        let floor = self.floor();
        let follower = InProcessFollower::new(
            node_id(self.index),
            self.open_log(),
            self.epochs(),
            range(),
            0,
            self.meta.clone(),
            ClusterCommittedOffset::new(floor.floor()),
        )
        .unwrap();
        follower.set_committed_floor(floor);
        follower.set_fencing_epoch_journal(self.history());
        Arc::new(follower)
    }

    /// A broker over this disk, as a data node builds it for a grant it has
    /// verified. It leads nothing yet.
    fn broker(&self, replicas: Arc<dyn ReplicaSet>) -> LocalBroker {
        let broker = LocalBroker::with_replication(
            self.open_log(),
            self.epochs(),
            range(),
            0,
            self.meta.clone(),
            node_id(self.index),
            Some(ClusterCommittedOffset::new(self.floor().floor())),
            Some(replicas),
        )
        .unwrap();
        broker.set_committed_floor(self.floor());
        broker.set_fencing_epoch_journal(self.history());
        broker
    }

    /// As its lease watcher does: metadata granted `epoch` to `holder`.
    fn observes(&self, epoch: u64, holder: usize) {
        self.meta.observe_holder(epoch, node_id(holder));
        self.meta.set(epoch);
    }
}

/// What the node's lease publisher does with a v1 grant, in its order.
fn promote_v1(broker: &LocalBroker, epoch: u64, boundary: u64, rivals: &[Rival]) {
    broker.adopt_fencing_epoch(epoch);
    broker.begin_tenure(epoch, rivals);
    broker.offer_boundary(boundary);
    let view = broker.meta_fencing_epoch();
    view.observe_term(epoch, LeaseTerm::NeverLapses);
    view.set(epoch);
    broker.announce_mark();
}

/// And with a v2 grant, up to the marker, which it publishes in a task.
fn promote_v2(broker: &LocalBroker, epoch: u64, rivals: &[Rival]) {
    broker.set_boundary_pending(true);
    broker.adopt_fencing_epoch(epoch);
    broker.begin_tenure(epoch, rivals);
    let view = broker.meta_fencing_epoch();
    view.observe_term(epoch, LeaseTerm::NeverLapses);
    view.set(epoch);
}

type AfterRound = Box<dyn Fn() + Send>;
/// `None` where the node leads, or is down.
type Followers = Arc<Mutex<Vec<Option<Arc<InProcessFollower>>>>>;

/// The replicas by call.
struct Plane {
    followers: Followers,
    /// Whether marks reach the followers. A mark has no answer, so a leader
    /// can die before any arrives.
    marks: AtomicBool,
    histories: Mutex<Vec<FencedHistory>>,
    /// Where the leader said its epoch starts, when it last told its mark.
    told_start: Mutex<Option<u64>>,
    /// Runs once, after the next round is answered.
    after_round: Mutex<Option<AfterRound>>,
}

impl Plane {
    fn up(&self) -> Vec<Arc<InProcessFollower>> {
        let followers = self.followers.lock().unwrap();
        followers.iter().flatten().cloned().collect()
    }
}

impl ReplicaSet for Plane {
    fn replication_factor(&self) -> usize {
        self.followers.lock().unwrap().len()
    }

    fn replicate_append_batch(
        &self,
        requests: &[ReplicaAppendRequest],
        leader_committed_offset: u64,
    ) -> ReplicaQuorumResult {
        let follower_acks = self
            .up()
            .iter()
            .filter(|follower| {
                follower
                    .apply_append_batch(requests)
                    .is_ok_and(|answer| answer.local_committed_offset >= leader_committed_offset)
            })
            .count();
        if let Some(hook) = self.after_round.lock().unwrap().take() {
            hook();
        }
        ReplicaQuorumResult {
            follower_acks,
            replication_factor: self.replication_factor(),
        }
    }

    fn propagate_committed_hwm(&self, update: &CommittedHwmUpdate) {
        if self.marks.load(Ordering::SeqCst) {
            for follower in self.up() {
                let _ = follower.observe_hwm(update);
            }
        }
    }

    fn announce_mark(&self, _update: &CommittedHwmUpdate, start: u64) {
        *self.told_start.lock().unwrap() = Some(start);
    }

    fn follower_histories(&self) -> Vec<FencedHistory> {
        self.histories.lock().unwrap().clone()
    }
}

struct Cluster {
    v2: bool,
    nodes: Vec<Node>,
    followers: Followers,
}

/// A node that won an epoch. It leads nothing before it is promoted.
struct Leader {
    epoch: u64,
    broker: LocalBroker,
    plane: Arc<Plane>,
    /// Through which offset a majority was shown to hold its log.
    boundary: u64,
    /// How many records the fence cut from the voter.
    cut: u64,
}

impl Leader {
    fn mark(&self) -> u64 {
        self.broker.cluster_committed().unwrap().get()
    }

    fn produce(&self, sequence: u64, value: &str) -> Result<u64, Refusal> {
        produce(&self.broker, self.epoch, PRODUCER, sequence, value)
    }

    fn fetch(&self, from: u64) -> Result<Vec<String>, Refusal> {
        fetch(&self.broker, self.epoch, from)
    }

    /// Promoted, and on v2 its marker not yet on a quorum.
    fn promote(&self, rivals: &[Rival]) {
        if self.broker.segment_format() == vtop_broker::SegmentFormat::V2 {
            promote_v2(&self.broker, self.epoch, rivals);
        } else {
            promote_v1(&self.broker, self.epoch, self.boundary, rivals);
        }
    }

    fn publish_the_marker(&self) -> Result<u64, String> {
        let published = self.broker.publish_boundary_marker(self.epoch);
        if published.is_ok() {
            self.broker.set_boundary_pending(false);
        }
        published.map_err(|refused| refused.to_string())
    }

    /// An orderly stop.
    fn stop(self) {
        self.broker.meta_fencing_epoch().clear_lease(self.epoch);
        self.broker.quiesce().unwrap();
    }
}

impl Cluster {
    fn new(v2: bool) -> Self {
        Self::on_clock(v2, LeaseClock::default())
    }

    fn on_clock(v2: bool, clock: LeaseClock) -> Self {
        let nodes: Vec<Node> = (0..3)
            .map(|index| Node::new(index, v2, clock.clone()))
            .collect();
        let followers = nodes.iter().map(|node| Some(node.follower())).collect();
        Self {
            v2,
            nodes,
            followers: Arc::new(Mutex::new(followers)),
        }
    }

    fn follower(&self, node: usize) -> Arc<InProcessFollower> {
        let followers = self.followers.lock().unwrap();
        followers[node].clone().expect("the node follows")
    }

    fn down(&self, node: usize) {
        self.followers.lock().unwrap()[node] = None;
    }

    fn up(&self, node: usize) {
        let mut followers = self.followers.lock().unwrap();
        if followers[node].is_none() {
            followers[node] = Some(self.nodes[node].follower());
        }
    }

    /// `node` learns from metadata that `holder` leads at `epoch`.
    fn follows(&self, node: usize, epoch: u64, holder: usize) {
        self.follower(node).adopt_fencing_epoch(epoch);
        self.nodes[node].observes(epoch, holder);
    }

    /// `node` wins `epoch` with the vote of `voter`; the third is not asked.
    fn elect(&self, node: usize, voter: usize, epoch: u64) -> Leader {
        self.up(node);
        self.up(voter);
        self.nodes[node].meta.observe_holder(epoch, node_id(node));
        self.nodes[voter].observes(epoch, node);
        let candidate = self.followers.lock().unwrap()[node].take().unwrap();
        let own = candidate.fence_locally(epoch).expect("its own grant");
        let vote = self
            .follower(voter)
            .fence_sent_by(Some(node_id(node)), epoch, &candidate.epoch_starts())
            .expect("the voter is fenced");
        candidate.quiesce().unwrap();
        drop(candidate);
        let plane = Arc::new(Plane {
            followers: Arc::clone(&self.followers),
            marks: AtomicBool::new(true),
            histories: Mutex::new(vec![FencedHistory {
                node_id: node_id(voter),
                fencing_epoch: epoch,
                epoch_starts: vote.epoch_starts,
                next_offset: vote.next_offset,
            }]),
            told_start: Mutex::default(),
            after_round: Mutex::new(None),
        });
        Leader {
            epoch,
            broker: self.nodes[node].broker(plane.clone()),
            plane,
            boundary: own.min(vote.local_committed_offset),
            cut: vote.truncated_records,
        }
    }

    /// The first two epochs of the history in `vtop_broker::inherited`, and
    /// the election of the third. The leader is A at epoch 3, not promoted
    /// yet; C voted; B is down and holds another record at the returned offset,
    /// where A has `r`: the producer's record 1, never acknowledged.
    fn contested(&self, a_stops: AStops) -> (Leader, u64) {
        let first = self.elect(A, C, 1);
        self.follows(B, 1, A);
        first.promote(&[]);
        if self.v2 {
            first.publish_the_marker().unwrap();
        }
        first.produce(0, "first").unwrap();
        self.down(B);
        self.down(C);
        let at = first.broker.local_offsets().1;
        let refused = first.produce(1, "r").unwrap_err();
        assert_eq!(refused.0, ErrorCode::Overloaded, "{refused:?}");
        assert_eq!(first.broker.local_offsets().1, at + 1, "r is on A");
        match a_stops {
            AStops::Orderly => first.stop(),
            AStops::Killed => drop(first),
        }

        let second = self.elect(B, C, 2);
        self.down(C);
        second.promote(&[rival(1, A)]);
        if self.v2 {
            second.publish_the_marker().unwrap_err();
        }
        produce(&second.broker, 2, OTHER_PRODUCER, 0, "x").unwrap_err();
        assert!(second.broker.local_offsets().1 > at, "B has its own record");
        second.stop();

        let third = self.elect(A, C, 3);
        assert_eq!((third.boundary, third.cut), (at, 0));
        assert_eq!(self.follower(C).next_offset(), at, "C has neither");
        (third, at)
    }
}

enum AStops {
    Orderly,
    /// `kill -9`: what it knew of the mark is lost with it.
    Killed,
}

fn assert_waits_for_a_new_record(answer: Result<u64, Refusal>, inherited: &str, rival: &str) {
    let (code, message) =
        answer.expect_err("a record another leader can still cut was acknowledged");
    assert_eq!(code, ErrorCode::Overloaded, "not retryable: {message}");
    for part in [inherited, rival] {
        assert!(
            message.contains(part),
            "the refusal does not say {part:?}: {message}"
        );
    }
}

/// Safety, the whole history: whatever the leader of epoch 3 acknowledged is
/// not cut when the leader of epoch 2 comes back and wins.
fn what_was_acknowledged_survives_the_rival(v2: bool) {
    let cluster = Cluster::new(v2);
    let (leader, at) = cluster.contested(AStops::Orderly);
    // C's copy of the mark would refuse the cut; the leader dies before any.
    leader.plane.marks.store(false, Ordering::SeqCst);
    leader.promote(&[rival(2, B)]);
    let answer = leader.produce(1, "r");
    assert_eq!(
        cluster.follower(C).next_offset(),
        at + 1,
        "r is on a quorum"
    );
    drop(leader);

    let later = cluster.elect(B, C, 4);
    let left = cluster.follower(C).next_offset();
    assert!(
        answer.is_err() || (later.cut == 0 && left > at),
        "the leader of epoch 3 acknowledged r ({answer:?}); the leader of epoch 4 then cut {} \
         record(s) from the only other replica that held it, which now ends at {left}",
        later.cut
    );
}

#[test]
fn v1_what_was_acknowledged_survives_the_rival() {
    what_was_acknowledged_survives_the_rival(false);
}

#[test]
fn v2_what_was_acknowledged_survives_the_rival() {
    what_was_acknowledged_survives_the_rival(true);
}

/// Safety and liveness: the resend is refused, retryably, and moves no mark.
/// The producer's next record ends the wait, for both, and then the rival cuts
/// nothing.
fn a_resend_waits_for_the_next_new_record(v2: bool) {
    let cluster = Cluster::new(v2);
    let (leader, at) = cluster.contested(AStops::Orderly);
    leader.plane.marks.store(false, Ordering::SeqCst);
    leader.promote(&[rival(2, B)]);
    let mark = leader.mark();
    for _ in 0..2 {
        assert_waits_for_a_new_record(leader.produce(1, "r"), "epoch 1", "epoch 2");
        assert_eq!(leader.mark(), mark, "a refused resend moved the mark");
    }

    assert_eq!(leader.produce(2, "next"), Ok(at + 1));
    assert_eq!(leader.produce(1, "r"), Ok(at));
    assert_eq!(leader.mark(), at + 2);
    drop(leader);
    let later = cluster.elect(B, C, 4);
    assert_eq!((later.cut, cluster.follower(C).next_offset()), (0, at + 2));
}

#[test]
fn v1_a_resend_waits_for_the_next_new_record() {
    a_resend_waits_for_the_next_new_record(false);
}

#[test]
fn v2_a_resend_waits_for_the_next_new_record() {
    a_resend_waits_for_the_next_new_record(true);
}

/// Liveness: a v2 leader writes the record of its own epoch itself.
#[test]
fn v2_a_resend_waits_for_the_marker() {
    let cluster = Cluster::new(true);
    let (leader, at) = cluster.contested(AStops::Orderly);
    leader.promote(&[rival(2, B)]);
    assert_waits_for_a_new_record(leader.produce(1, "r"), "epoch 1", "epoch 2");
    assert_eq!(leader.publish_the_marker(), Ok(at + 2));
    assert_eq!(leader.produce(1, "r"), Ok(at));
    assert_eq!(leader.fetch(at), Ok(vec!["r".to_owned()]));
}

/// Cost: an ordinary failover waits for nothing. First the leader itself comes
/// back, then the replica that took its unacknowledged record.
#[test]
fn an_ordinary_failover_acknowledges_a_resend_at_once() {
    let cluster = Cluster::new(false);
    let first = cluster.elect(A, C, 1);
    first.promote(&[]);
    cluster.down(C);
    first.produce(0, "r").unwrap_err();
    first.stop();
    let second = cluster.elect(A, C, 2);
    second.promote(&[]);
    assert_eq!(second.produce(0, "r"), Ok(0), "no other epoch in between");

    let cluster = Cluster::new(false);
    let first = cluster.elect(A, C, 1);
    first.promote(&[]);
    let lease = cluster.nodes[A].meta.clone();
    *first.plane.after_round.lock().unwrap() = Some(Box::new(move || lease.clear_lease(1)));
    first.produce(0, "r").unwrap_err();
    drop(first);
    let second = cluster.elect(C, B, 2);
    // A is away, so its epoch is a rival; the record it could have is this one.
    second.promote(&[rival(1, A)]);
    assert_eq!(
        second.produce(0, "r"),
        Ok(0),
        "its own epoch is no rival to it"
    );
}

/// Safety, with no resend at all: the boundary a v1 promotion counted is not
/// shown while the rival may exist. Reads below the mark go on, and stop there
/// with an answer a consumer retries. The node must stay ready, so this is not
/// the marker's gate.
#[test]
fn v1_a_promotion_does_not_show_an_unproven_boundary() {
    let cluster = Cluster::new(false);
    let (leader, at) = cluster.contested(AStops::Orderly);
    leader.promote(&[rival(2, B)]);
    // C stores r, and the leader dies before it could answer.
    let lease = cluster.nodes[A].meta.clone();
    *leader.plane.after_round.lock().unwrap() = Some(Box::new(move || lease.clear_lease(3)));
    leader.produce(1, "r").unwrap_err();
    assert_eq!(cluster.follower(C).next_offset(), at + 1);
    leader.stop();

    let leader = cluster.elect(A, C, 4);
    assert_eq!(leader.boundary, at + 1, "a majority holds r");
    leader.promote(&[rival(2, B)]);
    assert_eq!(leader.mark(), at, "r was shown, and B can still cut it");
    assert_eq!(leader.fetch(0), Ok(vec!["first".to_owned()]));
    let (code, message) = leader.fetch(at).expect_err("reads stop at the mark");
    assert_eq!(code, ErrorCode::Overloaded, "{message}");
    assert!(leader.broker.inherited_unproven() && leader.broker.mark_waits());
    assert!(
        !leader.broker.boundary_pending(),
        "this gate makes the node unready, and the write that ends the wait could not arrive"
    );

    assert_eq!(leader.produce(2, "next"), Ok(at + 1));
    assert!(!leader.broker.mark_waits(), "the wait is over");
    assert_eq!(
        leader.fetch(at),
        Ok(vec!["r".to_owned(), "next".to_owned()])
    );
}

/// The flag belongs to the epoch: a leader that is demoted or suspended waits
/// for nothing any more, and a late call about an older epoch changes nothing.
#[test]
fn v1_a_demotion_ends_the_wait_and_a_late_one_does_not() {
    let cluster = Cluster::new(false);
    let (leader, _) = cluster.contested(AStops::Killed);
    leader.promote(&[rival(2, B)]);
    assert!(leader.broker.inherited_unproven());
    leader.broker.meta_fencing_epoch().clear_lease(1);
    leader.broker.retire_inherited_wait();
    assert!(leader.broker.inherited_unproven(), "epoch 3 is still led");
    leader.broker.meta_fencing_epoch().suspend(3);
    leader.broker.retire_inherited_wait();
    assert!(!leader.broker.inherited_unproven());
    leader.promote(&[rival(2, B)]);
    assert!(leader.broker.inherited_unproven(), "led again, as before");
}

/// Safety: the boundary is published under a live lease only. A leader whose
/// lease is suspended may have a successor, which may cut what it would show.
#[test]
fn v1_a_suspended_leader_publishes_no_boundary() {
    let cluster = Cluster::new(false);
    let (leader, at) = cluster.contested(AStops::Killed);
    leader.promote(&[rival(2, B)]);
    assert!(leader.broker.inherited_unproven());
    let before = leader.mark();
    assert!(before < at);
    leader.broker.meta_fencing_epoch().suspend(3);
    // B comes back, and wrote nothing.
    leader.plane.histories.lock().unwrap().push(FencedHistory {
        node_id: node_id(B),
        fencing_epoch: 3,
        epoch_starts: vec![EpochStart {
            epoch: 1,
            start_offset: 0,
        }],
        next_offset: at,
    });
    leader.broker.tend_inherited(Instant::now());
    assert_eq!(leader.mark(), before, "published without a lease");
    assert!(leader.broker.inherited_unproven());
    leader.broker.meta_fencing_epoch().set(3);
    leader.broker.tend_inherited(Instant::now());
    assert_eq!(leader.mark(), at);
}

/// Safety, for a leader whose lease was not renewed in time: it shows no
/// boundary, and it does not forget what it waits for. It goes on at the same
/// epoch after the renewal, and the rival is still there then.
#[test]
fn v1_a_leader_past_its_deadline_publishes_no_boundary_and_still_waits() {
    let start = Moment::now();
    let late = Arc::new(AtomicBool::new(false));
    let after = move |seconds: u64| Moment {
        monotonic: start.monotonic + Duration::from_secs(seconds),
        wall_ms: start.wall_ms + seconds as i64 * 1_000,
    };
    let is_late = Arc::clone(&late);
    let clock = LeaseClock::from_fn(move || {
        after(if is_late.load(Ordering::SeqCst) {
            13
        } else {
            0
        })
    });
    let cluster = Cluster::on_clock(false, clock);
    let (leader, at) = cluster.contested(AStops::Killed);
    leader.promote(&[rival(2, B)]);
    let renewed = |seconds| {
        let expiry = LeaseExpiry::of_request(after(seconds), Duration::from_secs(15));
        let view = leader.broker.meta_fencing_epoch();
        view.observe_term(3, LeaseTerm::Until(expiry));
    };
    renewed(0);
    let before = leader.mark();
    assert!(before < at && leader.broker.inherited_unproven());

    late.store(true, Ordering::SeqCst);
    // The agent's late word about an older epoch.
    leader.broker.retire_inherited_wait();
    assert!(leader.broker.inherited_unproven(), "the wait is forgotten");
    // B comes back, and wrote nothing.
    leader.plane.histories.lock().unwrap().push(FencedHistory {
        node_id: node_id(B),
        fencing_epoch: 3,
        epoch_starts: vec![EpochStart {
            epoch: 1,
            start_offset: 0,
        }],
        next_offset: at,
    });
    leader.broker.tend_inherited(Instant::now());
    assert_eq!(leader.mark(), before, "published past the deadline");
    renewed(13);
    leader.broker.tend_inherited(Instant::now());
    assert_eq!(leader.mark(), at);
}

/// A group is acknowledged whole if one of its records is new.
#[test]
fn a_group_of_a_resend_and_a_new_record_is_acknowledged_whole() {
    let cluster = Cluster::new(false);
    let (leader, at) = cluster.contested(AStops::Orderly);
    leader.promote(&[rival(2, B)]);
    // Alone first, so that C has r whichever of the two leads the group.
    leader.produce(1, "r").unwrap_err();
    let broker = leader
        .broker
        .with_group_commit(GroupCommitConfig {
            max_delay: PATIENCE,
            max_records: 2,
            max_bytes: 64 * 1024,
            max_pending_requests: 8,
        })
        .unwrap();
    let (resent, new) = std::thread::scope(|scope| {
        let resent = scope.spawn(|| produce(&broker, 3, PRODUCER, 1, "r"));
        let new = scope.spawn(|| produce(&broker, 3, OTHER_PRODUCER, 0, "new"));
        (resent.join().unwrap(), new.join().unwrap())
    });
    assert_eq!((resent, new), (Ok(at), Ok(at + 1)));
}

/// What the mark covers was acknowledged before: it needs no proof, also when
/// the log goes on above it with records that do.
#[test]
fn a_resend_at_or_below_the_mark_needs_no_proof() {
    let cluster = Cluster::new(false);
    let (leader, at) = cluster.contested(AStops::Orderly);
    leader.promote(&[rival(2, B)]);
    leader.produce(1, "r").unwrap_err();
    assert_eq!(leader.mark(), at);
    assert_eq!(leader.produce(0, "first"), Ok(at - 1));
    assert_eq!(leader.mark(), at, "and it proves nothing above");
}

/// Liveness: nor does it need a quorum, which the records above the mark do not
/// have. Safety: those are still refused.
fn a_resend_below_the_mark_needs_no_quorum(v2: bool) {
    let cluster = Cluster::new(v2);
    let (leader, at) = cluster.contested(AStops::Orderly);
    leader.promote(&[rival(2, B)]);
    cluster.down(C);
    assert_eq!(
        (leader.mark(), leader.broker.local_offsets().1),
        (at, at + 1)
    );
    assert_eq!(leader.produce(0, "first"), Ok(at - 1));
    let refused = leader.produce(1, "r").unwrap_err();
    assert!(refused.1.contains("quorum not reached"), "{refused:?}");
    assert_eq!(leader.mark(), at);
}

#[test]
fn v1_a_resend_below_the_mark_needs_no_quorum() {
    a_resend_below_the_mark_needs_no_quorum(false);
}

#[test]
fn v2_a_resend_below_the_mark_needs_no_quorum() {
    a_resend_below_the_mark_needs_no_quorum(true);
}

/// Safety: a history counts only from a fence at this leader's epoch. An older
/// one was taken before the replica stopped, and may lack what it wrote since.
#[test]
fn a_history_from_an_older_fence_rules_nothing_out() {
    let cluster = Cluster::new(false);
    let (leader, at) = cluster.contested(AStops::Orderly);
    leader.promote(&[rival(2, B)]);
    let of_b = |fencing_epoch: u64| FencedHistory {
        node_id: node_id(B),
        fencing_epoch,
        epoch_starts: vec![EpochStart {
            epoch: 1,
            start_offset: 0,
        }],
        next_offset: at,
    };
    leader.plane.histories.lock().unwrap().push(of_b(2));
    assert_waits_for_a_new_record(leader.produce(1, "r"), "epoch 1", "epoch 2");
    leader.plane.histories.lock().unwrap().push(of_b(3));
    assert_eq!(leader.produce(1, "r"), Ok(at));
}

/// Safety: in a larger set the holder's history cannot rule its epoch out,
/// whatever it shows.
#[test]
fn a_history_rules_nothing_out_where_the_rule_does_not_allow_it() {
    let cluster = Cluster::new(false);
    let (leader, at) = cluster.contested(AStops::Orderly);
    leader.promote(&[Rival {
        history_rules_out: false,
        ..rival(2, B)
    }]);
    leader.plane.histories.lock().unwrap().push(FencedHistory {
        node_id: node_id(B),
        fencing_epoch: 3,
        epoch_starts: vec![EpochStart {
            epoch: 1,
            start_offset: 0,
        }],
        next_offset: at,
    });
    assert_waits_for_a_new_record(leader.produce(1, "r"), "epoch 1", "epoch 2");
    assert_eq!(leader.produce(2, "next"), Ok(at + 1));
}

/// Safety: a leader that cannot say who wrote a record does not vouch for it.
#[test]
fn an_unknown_owner_needs_a_new_record() {
    let cluster = Cluster::new(false);
    let (leader, at) = cluster.contested(AStops::Orderly);
    leader.stop();
    std::fs::remove_file(cluster.nodes[A].dir.path().join("fencing-epochs")).unwrap();
    let leader = cluster.elect(A, C, 4);
    leader.promote(&[rival(2, B)]);
    assert_waits_for_a_new_record(leader.produce(1, "r"), "does not name", "epoch 2");
    assert_eq!(leader.produce(2, "next"), Ok(at + 1));
    assert_eq!(leader.produce(1, "r"), Ok(at));
}

/// Liveness: a record of the leader's own epoch stays its own through a
/// suspension and through a restart within the epoch. Safety: so does the place
/// where the epoch starts, which is how far a mark goes to a follower that has
/// acknowledged nothing yet.
#[test]
fn an_epochs_own_records_stay_its_own_when_it_is_promoted_again() {
    let cluster = Cluster::new(false);
    let (leader, at) = cluster.contested(AStops::Orderly);
    leader.promote(&[rival(2, B)]);
    cluster.down(C);
    leader.produce(2, "own").unwrap_err();
    leader.broker.meta_fencing_epoch().suspend(3);
    leader.broker.retire_inherited_wait();
    leader.promote(&[rival(2, B)]);
    assert_eq!(*leader.plane.told_start.lock().unwrap(), Some(at + 1));
    drop(leader);
    let plane = Arc::new(Plane {
        followers: Arc::clone(&cluster.followers),
        marks: AtomicBool::new(true),
        histories: Mutex::default(),
        told_start: Mutex::default(),
        after_round: Mutex::default(),
    });
    let broker = cluster.nodes[A].broker(plane.clone());
    promote_v1(&broker, 3, at, &[rival(2, B)]);
    assert_eq!(*plane.told_start.lock().unwrap(), Some(at + 1));
    cluster.up(C);
    cluster.follows(C, 3, A);
    // C lacks r, which the first resend brings it.
    produce(&broker, 3, PRODUCER, 1, "r").unwrap_err();
    assert_eq!(produce(&broker, 3, PRODUCER, 2, "own"), Ok(at + 1));
}

/// A lease lost during the round is said to be lost: the producer must find the
/// new leader, not wait for a record here.
#[test]
fn a_lease_lost_during_the_round_answers_fenced() {
    let cluster = Cluster::new(false);
    let (leader, _) = cluster.contested(AStops::Orderly);
    leader.promote(&[rival(2, B)]);
    let lease = cluster.nodes[A].meta.clone();
    *leader.plane.after_round.lock().unwrap() = Some(Box::new(move || lease.clear_lease(3)));
    let (code, message) = leader.produce(1, "r").unwrap_err();
    assert_eq!(code, ErrorCode::Fenced, "{message}");
}

/// A resend that is older than the log's retry window starts a round for the
/// whole log (#596), and that round is under the rule as well. A was killed
/// with the producer's records on its disk alone, and B led and wrote another
/// record where the first of them is. C now takes all of A's, so a quorum holds
/// them, and B could still cut them: the resend is not told that it was
/// delivered, and the mark stays. Nor does it move when the lease ends during
/// the round. The producer's next record ends the wait.
///
/// Red when that round moves the mark without the rule, or without a second
/// look at the lease.
fn a_resend_below_the_window_is_under_the_rule(v2: bool) {
    const A_REQUEST: usize = 4_096;
    let cluster = Cluster::new(v2);
    let first = cluster.elect(A, C, 1);
    cluster.follows(B, 1, A);
    first.promote(&[]);
    if v2 {
        first.publish_the_marker().unwrap();
    }
    cluster.down(B);
    cluster.down(C);
    let at = first.broker.local_offsets().1;
    first.produce(0, "r").unwrap_err();
    let mut next = 1;
    while next <= PRODUCER_SEQUENCE_WINDOW {
        produce_many(&first.broker, 1, PRODUCER, next, "r", A_REQUEST).unwrap_err();
        next += A_REQUEST as u64;
    }
    first.stop();

    let second = cluster.elect(B, C, 2);
    cluster.down(C);
    second.promote(&[rival(1, A)]);
    if v2 {
        second.publish_the_marker().unwrap_err();
    }
    produce(&second.broker, 2, OTHER_PRODUCER, 0, "x").unwrap_err();
    second.stop();

    let leader = cluster.elect(A, C, 3);
    leader.promote(&[rival(2, B)]);
    let mark = leader.mark();
    assert_eq!(mark, at);
    let end = leader.broker.local_offsets().1;
    let (code, message) = leader.produce(0, "r").unwrap_err();
    assert_eq!(code, ErrorCode::Overloaded, "C holds none of it: {message}");
    let follower = cluster.follower(C);
    while follower.next_offset() < end {
        match leader.broker.read_catch_up(follower.next_offset(), 1 << 20) {
            CatchUpRead::Appends(appends) => follower.apply_append_batch(&appends).unwrap(),
            other => panic!("A cannot read its own log: {other:?}"),
        };
    }

    for _ in 0..2 {
        assert_waits_for_a_new_record(leader.produce(0, "r"), "epoch 1", "epoch 2");
        assert_eq!(leader.mark(), mark, "a refused resend moved the mark");
    }
    let lease = cluster.nodes[A].meta.clone();
    *leader.plane.after_round.lock().unwrap() = Some(Box::new(move || lease.suspend(3)));
    let (code, message) = leader.produce(0, "r").unwrap_err();
    assert_eq!(code, ErrorCode::Fenced, "{message}");
    assert_eq!(leader.mark(), mark);
    cluster.nodes[A].meta.set(3);

    assert_eq!(leader.produce(next, "next"), Ok(end));
    assert_eq!(leader.mark(), end + 1);
    let (code, message) = leader.produce(0, "r").unwrap_err();
    assert_eq!(code, ErrorCode::SequenceConflict, "{message}");
}

#[test]
fn v1_a_resend_below_the_window_is_under_the_rule() {
    a_resend_below_the_window_is_under_the_rule(false);
}

#[test]
fn v2_a_resend_below_the_window_is_under_the_rule() {
    a_resend_below_the_window_is_under_the_rule(true);
}

/// The report of a wait: at once, then once every two minutes however often it
/// is asked for, with what an operator needs; and one more when it ends.
#[test]
fn a_wait_is_reported_at_once_and_then_every_two_minutes() {
    let cluster = Cluster::new(false);
    let (leader, at) = cluster.contested(AStops::Killed);
    leader.promote(&[rival(2, B)]);
    let start = Instant::now();
    let mut reported = Vec::new();
    for second in 0..=600 {
        let now = start + Duration::from_secs(second);
        if let Some(news) = leader.broker.tend_inherited(now) {
            reported.push((second, news));
        }
    }
    let every = INHERITED_WAIT_REPORT_EVERY.as_secs();
    let at_seconds: Vec<u64> = reported.iter().map(|(second, _)| *second).collect();
    let expected: Vec<u64> = (0..=600 / every).map(|count| count * every).collect();
    assert_eq!(at_seconds, expected);
    let InheritedNews::Waiting(wait) = reported[0].1 else {
        panic!("{reported:?}");
    };
    assert_eq!(
        (
            wait.fencing_epoch,
            wait.offset,
            wait.inherited_epoch,
            wait.rival,
            wait.reads_wait,
            wait.a_return_can_end_it
        ),
        (3, at, Some(1), Some(rival(2, B)), true, true)
    );

    // r is not on C, so the first new record brings both.
    leader.produce(1, "r").unwrap_err();
    leader.produce(2, "next").unwrap();
    let after = start + Duration::from_secs(601);
    assert_eq!(
        leader.broker.tend_inherited(after),
        Some(InheritedNews::Settled {
            fencing_epoch: 3,
            mark: at + 2
        })
    );
    assert_eq!(leader.broker.tend_inherited(after), None);
}

/// The report promises that a node's return ends the wait only where it can: not
/// if one epoch in the way needs more than its holder's history, though another
/// is the newest, and not if this leader cannot say who wrote the record.
#[test]
fn a_report_promises_a_return_only_where_it_can_end_the_wait() {
    let never = |epoch, node| Rival {
        history_rules_out: false,
        ..rival(epoch, node)
    };
    for (case, rivals, history, promised) in [
        ("a small set", vec![rival(3, B)], true, true),
        ("two that can", vec![rival(3, B), rival(2, C)], true, true),
        ("a set that changed", vec![never(3, B)], true, false),
        ("an older one", vec![rival(3, B), never(2, C)], true, false),
        ("no history of its own", vec![rival(3, B)], false, false),
    ] {
        let cluster = Cluster::new(false);
        let (leader, _) = cluster.contested(AStops::Killed);
        leader.stop();
        if !history {
            std::fs::remove_file(cluster.nodes[A].dir.path().join("fencing-epochs")).unwrap();
        }
        let leader = cluster.elect(A, C, 4);
        leader.promote(&rivals);
        let Some(InheritedNews::Waiting(wait)) = leader.broker.tend_inherited(Instant::now())
        else {
            panic!("{case}: no wait is reported");
        };
        assert_eq!(wait.a_return_can_end_it, promised, "{case}: {wait:?}");
        assert_eq!(wait.rival, Some(rivals[0]), "{case}: the newest is named");
    }
}

/// A safeguard: metadata takes one established promotion for an epoch, so a
/// second one at the epoch a leader serves is not expected. Should it come, a
/// boundary that waits goes on waiting meanwhile: a read in between would be
/// told that the log ends at the mark. The new promotion can also end the wait,
/// and that is reported.
#[test]
fn v1_a_second_promotion_at_the_same_epoch_does_not_hide_the_wait() {
    let cluster = Cluster::new(false);
    let (leader, at) = cluster.contested(AStops::Killed);
    leader.promote(&[rival(2, B)]);
    let start = Instant::now();
    assert!(leader.broker.tend_inherited(start).is_some());
    let mark = leader.mark();
    assert!(mark < at);

    leader.broker.begin_tenure(3, &[rival(2, B)]);
    assert!(leader.broker.inherited_unproven());
    let (code, message) = leader.fetch(mark).expect_err("reads stop at the mark");
    assert_eq!(code, ErrorCode::Overloaded, "{message}");
    leader.broker.offer_boundary(at);
    assert!(leader.broker.inherited_unproven());
    assert_eq!(leader.broker.tend_inherited(start), None, "reported again");

    leader.broker.begin_tenure(3, &[]);
    assert!(leader.broker.inherited_unproven());
    leader.broker.offer_boundary(at);
    assert!(!leader.broker.inherited_unproven());
    assert_eq!(leader.mark(), at);
    assert_eq!(
        leader.broker.tend_inherited(start),
        Some(InheritedNews::Settled {
            fencing_epoch: 3,
            mark: at
        })
    );
}

/// A resend that is refused is reported too, though reads wait for nothing; no
/// longer once the mark is past it.
#[test]
fn a_refused_resend_is_reported_until_the_mark_is_past_it() {
    let cluster = Cluster::new(false);
    let (leader, at) = cluster.contested(AStops::Orderly);
    leader.promote(&[rival(2, B)]);
    let start = Instant::now();
    assert_eq!(leader.broker.tend_inherited(start), None);
    leader.produce(1, "r").unwrap_err();
    assert!(
        !leader.broker.mark_waits(),
        "reads reach what was shown before"
    );
    let Some(InheritedNews::Waiting(wait)) = leader.broker.tend_inherited(start) else {
        panic!("a refused resend is not reported");
    };
    assert_eq!((wait.offset, wait.reads_wait), (at + 1, false));
    leader.produce(1, "r").unwrap_err();
    leader.produce(2, "next").unwrap();
    assert_eq!(
        leader
            .broker
            .tend_inherited(start + 2 * INHERITED_WAIT_REPORT_EVERY),
        None
    );
}

/// A leader that stops leaves its mark for the role that opens the directory
/// next. One that is killed cannot, unless it did so while it led, and one whose
/// disk refuses it stops all the same.
#[test]
fn a_leader_that_stops_stores_its_mark() {
    for (case, stored) in [
        ("stops", 1),
        ("is killed", 0),
        ("stored it and is killed", 1),
        ("cannot store", 0),
    ] {
        let cluster = Cluster::new(false);
        let floor = cluster.nodes[A].dir.path().join("committed-floor");
        let leader = cluster.elect(A, C, 1);
        leader.promote(&[]);
        if case == "cannot store" {
            std::fs::create_dir(&floor).unwrap();
        }
        leader.produce(0, "first").unwrap();
        assert_eq!(leader.mark(), 1);
        if case.ends_with("is killed") {
            if stored == 1 {
                leader.broker.store_mark_now();
            }
            drop(leader);
        } else {
            assert_eq!(leader.broker.quiesce().unwrap(), 1, "a leader that {case}");
            drop(leader);
        }
        if case == "cannot store" {
            // A mark that cannot be read is an error, not an absent one.
            assert!(CommittedFloorFile::open(&floor).is_err());
            std::fs::remove_dir(&floor).unwrap();
        }
        assert_eq!(
            cluster.nodes[A].floor().floor(),
            stored,
            "a leader that {case}"
        );
    }
}

/// "Latest" is never below "earliest", also for a leader that does not know the
/// mark of a log whose beginning retention has removed. A consumer that starts
/// at "latest" would be refused there, and sent back to it for ever.
#[test]
fn a_mark_is_never_below_the_start_of_the_log() {
    let node = Node::new(A, false, LeaseClock::default());
    let range_identity = range();
    SegmentSet::create_in(
        &Env::real(),
        node.dir.path(),
        SegmentDescriptor {
            segment_id: Uuid::from_u128(0xD0),
            topic: range_identity.topic,
            topic_epoch: 1,
            lineage: RangeLineage {
                range_id: range_identity.range_id,
                generation: 0,
                key_range: KeyRange::full(),
                parents: Vec::new(),
            },
            base_offset: 5,
        },
        SegmentConfig::default(),
    )
    .unwrap();
    let plane = Arc::new(Plane {
        followers: Arc::new(Mutex::new(vec![None, None, None])),
        marks: AtomicBool::new(true),
        histories: Mutex::default(),
        told_start: Mutex::default(),
        after_round: Mutex::default(),
    });
    let broker = node.broker(plane);
    promote_v1(&broker, 1, 5, &[]);
    let (earliest, latest) = broker.retained_bounds();
    assert_eq!((earliest, latest), (5, 5));
    assert_eq!(fetch(&broker, 1, latest), Ok(Vec::new()));
}

// The real driver and server.

struct Identity {
    cert: CertificateDer<'static>,
    key: Vec<u8>,
}

impl Identity {
    fn new(node: usize) -> Self {
        let key = KeyPair::generate().unwrap();
        let mut params = CertificateParams::new(vec!["localhost".to_owned()]).unwrap();
        params.distinguished_name = DistinguishedName::new();
        params
            .distinguished_name
            .push(DnType::CommonName, node_id(node).to_string());
        let cert = params.self_signed(&key).unwrap();
        Self {
            cert: cert.der().clone(),
            key: key.serialize_der(),
        }
    }

    fn material(&self, trusted: &[Identity]) -> ReplicaTlsMaterial {
        let mut trust_roots = rustls::RootCertStore::empty();
        for peer in trusted {
            trust_roots.add(peer.cert.clone()).unwrap();
        }
        ReplicaTlsMaterial {
            certificate_chain: vec![self.cert.clone()],
            private_key: PrivateKeyDer::from(PrivatePkcs8KeyDer::from(self.key.clone())),
            trust_roots,
        }
    }
}

/// What reached a follower and was accepted.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Accepted {
    Fence { epoch: u64 },
    Mark { epoch: u64, mark: u64 },
}

/// A served follower that can be cut off (`down`), take no record
/// (`no_records`), or miss every mark (`no_marks`).
struct Gate {
    inner: Arc<InProcessFollower>,
    down: AtomicBool,
    /// Requests refused because of `down`, but for marks: a refused mark is
    /// not answered, so it ends no session. And records because of `fenced`.
    turned_away: AtomicUsize,
    no_records: AtomicBool,
    /// Refuse records as a follower that has lost sight of metadata does.
    fenced: AtomicBool,
    no_marks: AtomicBool,
    /// Records that came in, and what they wait for while a test holds it.
    reached: AtomicUsize,
    held: Mutex<()>,
    accepted: Mutex<Vec<Accepted>>,
    log: Mutex<Vec<String>>,
    started: Instant,
}

impl Gate {
    fn open(&self) -> Result<(), Refusal> {
        let open = self.open_to_marks();
        if open.is_err() {
            self.turned_away.fetch_add(1, Ordering::SeqCst);
        }
        open
    }

    fn open_to_marks(&self) -> Result<(), Refusal> {
        if self.down.load(Ordering::SeqCst) {
            return Err((ErrorCode::Overloaded, "down".to_owned()));
        }
        Ok(())
    }

    /// Refuse one of the requests that `send` makes, which ends the session.
    /// One `send` may not do: the leader answers it as soon as the other
    /// follower has it, and this one can get to it only after that.
    fn turn_one_away(&self, mut send: impl FnMut()) {
        let before = self.turned_away.load(Ordering::SeqCst);
        self.down.store(true, Ordering::SeqCst);
        let refused = within(PATIENCE, || {
            send();
            self.turned_away.load(Ordering::SeqCst) > before
        });
        self.down.store(false, Ordering::SeqCst);
        assert!(refused, "nothing reached the follower while it was down");
    }

    fn note(&self, what: String) {
        let line = format!("{:?} {what}", self.started.elapsed());
        self.log.lock().unwrap().push(line);
    }

    fn log(&self) -> String {
        self.log.lock().unwrap().join("\n")
    }

    fn takes_records(&self) -> Result<(), Refusal> {
        self.reached.fetch_add(1, Ordering::SeqCst);
        drop(self.held.lock().unwrap());
        self.open()?;
        if self.no_records.load(Ordering::SeqCst) {
            return Err((ErrorCode::Overloaded, "takes no record".to_owned()));
        }
        if self.fenced.load(Ordering::SeqCst) {
            self.turned_away.fetch_add(1, Ordering::SeqCst);
            return Err((ErrorCode::Fenced, "takes no record now".to_owned()));
        }
        Ok(())
    }

    fn accepted(&self) -> Vec<Accepted> {
        self.accepted.lock().unwrap().clone()
    }

    fn fences_at(&self, epoch: u64) -> usize {
        let accepted = self.accepted();
        let fence = Accepted::Fence { epoch };
        accepted.iter().filter(|event| **event == fence).count()
    }

    fn marks_at(&self, at: u64) -> usize {
        self.accepted()
            .iter()
            .filter(|event| matches!(event, Accepted::Mark { epoch, .. } if *epoch == at))
            .count()
    }
}

impl ReplicaPeerHandler for Gate {
    fn node_id(&self) -> Uuid {
        self.inner.node_id()
    }

    fn apply_append(
        &self,
        peer: Option<Uuid>,
        request: &ReplicaAppendRequest,
    ) -> Result<ReplicaAppendResponse, Refusal> {
        self.takes_records()?;
        self.inner.apply_append_sent_by(peer, request)
    }

    fn apply_append_batch(
        &self,
        peer: Option<Uuid>,
        requests: &[ReplicaAppendRequest],
    ) -> Result<ReplicaAppendResponse, Refusal> {
        self.takes_records()?;
        self.inner.apply_append_batch_sent_by(peer, requests)
    }

    fn observe_hwm(&self, peer: Option<Uuid>, update: &CommittedHwmUpdate) -> Result<(), Refusal> {
        self.open_to_marks()?;
        if self.no_marks.load(Ordering::SeqCst) {
            return Ok(());
        }
        let answer = self.inner.observe_hwm_sent_by(peer, update);
        self.note(format!(
            "mark {} at {}: {answer:?}",
            update.committed_high_watermark, update.fencing_epoch
        ));
        answer?;
        self.accepted.lock().unwrap().push(Accepted::Mark {
            epoch: update.fencing_epoch,
            mark: update.committed_high_watermark,
        });
        Ok(())
    }

    fn status(&self, range: &RangeIdentity) -> Result<ReplicaStatusResponse, Refusal> {
        let answer = self.inner.status(range);
        self.note(format!("status: {answer:?}"));
        self.open()?;
        answer
    }

    fn fence(
        &self,
        peer: Option<Uuid>,
        range: &RangeIdentity,
        epoch: u64,
        leader_epoch_starts: &[EpochStart],
    ) -> Result<ReplicaFenceResponse, Refusal> {
        self.open()?;
        let inner = self.inner.as_ref();
        let answer = ReplicaPeerHandler::fence(inner, peer, range, epoch, leader_epoch_starts);
        self.note(format!("fence at {epoch}: {answer:?}"));
        let answer = answer?;
        self.accepted
            .lock()
            .unwrap()
            .push(Accepted::Fence { epoch });
        Ok(answer)
    }
}

/// A leads over the real plane; B and C are served for the whole test.
struct Network {
    runtime: Runtime,
    identities: Vec<Identity>,
    nodes: Vec<Node>,
    /// B, then C.
    gates: Vec<Arc<Gate>>,
    addrs: Vec<SocketAddr>,
}

struct Served {
    broker: Arc<LocalBroker>,
    replicas: Arc<NetworkedReplicaSet>,
    /// The replica set holds it weakly.
    _reads: Arc<Reads>,
}

/// Asked before the leader's log is read for a follower, from the offset it is
/// read from. What it returns goes in place of the read.
type OnRead = Box<dyn FnMut(&LocalBroker, u64) -> Option<CatchUpRead> + Send>;

/// A leader as its replica set reaches it. Its log is read one record at a time.
struct Reads {
    broker: std::sync::Weak<LocalBroker>,
    on_read: Mutex<OnRead>,
}

impl LeaderLineage for Reads {
    fn leader_lineage(&self) -> Option<LeaderLineageSnapshot> {
        self.broker.upgrade()?.leader_lineage()
    }

    fn read_catch_up(&self, from: u64, _max_bytes: usize) -> CatchUpRead {
        let Some(broker) = self.broker.upgrade() else {
            return CatchUpRead::Unavailable("the leader is gone".to_owned());
        };
        let instead = (self.on_read.lock().unwrap())(&broker, from);
        instead.unwrap_or_else(|| broker.read_catch_up(from, 1))
    }

    fn read_to_compare(&self, from: u64, max_bytes: usize) -> CatchUpRead {
        match self.broker.upgrade() {
            Some(broker) => broker.read_to_compare(from, max_bytes),
            None => CatchUpRead::Unavailable("the leader is gone".to_owned()),
        }
    }
}

impl Served {
    fn await_session(&self, node: usize) {
        assert!(
            within(PATIENCE, || {
                self.replicas.follower_connected(node_id(node)) == Some(true)
            }),
            "node {node} has no session"
        );
    }
}

impl Network {
    fn new() -> Self {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .enable_all()
            .build()
            .unwrap();
        let identities: Vec<Identity> = (0..3).map(Identity::new).collect();
        let nodes: Vec<Node> = (0..3)
            .map(|index| Node::new(index, false, LeaseClock::default()))
            .collect();
        let mut gates = Vec::new();
        let mut addrs = Vec::new();
        for node in [B, C] {
            let gate = Arc::new(Gate {
                inner: nodes[node].follower(),
                down: AtomicBool::new(false),
                turned_away: AtomicUsize::new(0),
                no_records: AtomicBool::new(false),
                fenced: AtomicBool::new(false),
                no_marks: AtomicBool::new(false),
                reached: AtomicUsize::new(0),
                held: Mutex::default(),
                accepted: Mutex::default(),
                log: Mutex::default(),
                started: Instant::now(),
            });
            let server = ReplicaPeerServer::new(
                identities[node].material(&identities),
                node_id(node),
                Arc::clone(&gate) as Arc<dyn ReplicaPeerHandler>,
            )
            .unwrap();
            addrs.push(runtime.block_on(async {
                let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let addr = listener.local_addr().unwrap();
                let (stop, stopped) = tokio::sync::oneshot::channel();
                tokio::spawn(async move {
                    // Dropping the sender would stop the server.
                    let _stop = stop;
                    let _ = server.serve(listener, stopped).await;
                });
                addr
            }));
            gates.push(gate);
        }
        Self {
            runtime,
            identities,
            nodes,
            gates,
            addrs,
        }
    }

    fn gate(&self, node: usize) -> &Gate {
        &self.gates[node - 1]
    }

    /// Both followers learn from metadata who leads.
    fn all_follow(&self, epoch: u64, holder: usize) {
        for node in [B, C] {
            self.follows(node, epoch, holder);
        }
    }

    fn follows(&self, node: usize, epoch: u64, holder: usize) {
        self.gate(node).inner.adopt_fencing_epoch(epoch);
        self.nodes[node].observes(epoch, holder);
    }

    /// Build A's leader over its disk. It is not promoted.
    fn leader(&self) -> Served {
        self.leader_read_through(Box::new(|_, _| None))
    }

    fn leader_read_through(&self, on_read: OnRead) -> Served {
        let replicas = Arc::new(
            NetworkedReplicaSet::start_on_handle(
                self.runtime.handle().clone(),
                [B, C]
                    .iter()
                    .zip(&self.addrs)
                    .map(|(node, addr)| NetworkFollowerConfig {
                        node_id: node_id(*node),
                        addr: *addr,
                        host: None,
                        server_name: "localhost".to_owned(),
                    })
                    .collect(),
                self.identities[A].material(&self.identities),
                FlowControlConfig {
                    ack_timeout: Duration::from_secs(5),
                    reconnect_backoff: Duration::from_millis(20),
                    ..FlowControlConfig::default()
                },
            )
            .unwrap(),
        );
        let broker = Arc::new(self.nodes[A].broker(replicas.clone()));
        let reads = Arc::new(Reads {
            broker: Arc::downgrade(&broker),
            on_read: Mutex::new(on_read),
        });
        assert!(replicas.reconcile_followers_against(
            Arc::downgrade(&reads) as std::sync::Weak<dyn LeaderLineage>
        ));
        Served {
            broker,
            replicas,
            _reads: reads,
        }
    }

    /// A leads at epoch 1 and both followers hold its first record.
    fn led_by_a(&self) -> Served {
        self.led_by(self.leader())
    }

    fn led_by(&self, leader: Served) -> Served {
        self.all_follow(1, A);
        promote_v1(&leader.broker, 1, 0, &[]);
        leader.await_session(B);
        leader.await_session(C);
        produce(&leader.broker, 1, PRODUCER, 0, "first").unwrap();
        assert!(within(PATIENCE, || {
            self.gates.iter().all(|gate| gate.inner.next_offset() == 1)
        }));
        leader
    }

    /// C holds one record of three, and A leads again, at epoch 2, as a new
    /// process: it has sent nothing yet.
    fn a_starts_again_and_c_lacks_two(&self, on_read: OnRead) -> Served {
        let before = self.led_by_a();
        self.gate(C).down.store(true, Ordering::SeqCst);
        for sequence in 1..3 {
            produce(&before.broker, 1, PRODUCER, sequence, "missed").unwrap();
        }
        let old = Arc::downgrade(&before.broker);
        drop(before);
        assert!(within(PATIENCE, || old.strong_count() == 0));
        assert_eq!(self.gate(C).inner.next_offset(), 1);
        self.all_follow(2, A);
        let leader = self.leader_read_through(on_read);
        promote_v1(&leader.broker, 2, 3, &[]);
        self.gate(C).down.store(false, Ordering::SeqCst);
        leader
    }

    /// `r` at offset 1 on A alone, by `leader` at epoch 1, and both sessions
    /// open again.
    fn r_on_a_alone(&self, leader: &Served) {
        for gate in &self.gates {
            gate.down.store(true, Ordering::SeqCst);
        }
        produce(&leader.broker, 1, PRODUCER, 1, "r").unwrap_err();
        assert_eq!(leader.broker.local_offsets(), (2, 2));
        for gate in &self.gates {
            assert_eq!(gate.inner.next_offset(), 1);
        }
    }

    fn b_holds_x(&self) -> bool {
        let starts = self.gate(B).inner.epoch_starts();
        starts.iter().any(|entry| entry.epoch == 2)
    }

    /// B's own record at offset 1, written at epoch 2.
    fn x_on_b_alone(&self) {
        self.gate(B)
            .inner
            .apply_append(&ReplicaAppendRequest {
                range: range(),
                fencing_epoch: 2,
                leader_node_id: node_id(B),
                expected_base_offset: 1,
                producer_id: OTHER_PRODUCER,
                producer_epoch: 1,
                first_sequence: 0,
                records: vec![ProduceRecord {
                    timestamp_millis: 1_000,
                    key: b"k".to_vec(),
                    value: b"x".to_vec(),
                }],
            })
            .unwrap();
    }

    /// B misses `r`, which A and C commit at epoch 1, and has a record of its own
    /// at epoch 2 instead. Its session of epoch 1 is open.
    fn r_on_a_and_c_and_x_on_b(&self, leader: &Served) {
        let holder = self.gate(B);
        holder.down.store(true, Ordering::SeqCst);
        assert_eq!(resend_until_judged(&leader.broker, 1), Ok(1));
        holder.down.store(false, Ordering::SeqCst);
        holder.no_marks.store(true, Ordering::SeqCst);
        leader.await_session(B);
        assert!(within(PATIENCE, || holder.inner.next_offset() == 2));
        holder.inner.truncate_to(1).unwrap();
        self.follows(B, 2, B);
        self.x_on_b_alone();
        holder.no_marks.store(false, Ordering::SeqCst);
    }
}

fn within(deadline: Duration, mut condition: impl FnMut() -> bool) -> bool {
    let end = Instant::now() + deadline;
    loop {
        if condition() {
            return true;
        }
        if Instant::now() >= end {
            return false;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
}

/// Resend `r` at `epoch` until the answer is not about a missing quorum.
fn resend_until_judged(broker: &LocalBroker, epoch: u64) -> Result<u64, Refusal> {
    let mut answer = Err((ErrorCode::Storage, "never sent".to_owned()));
    assert!(
        within(PATIENCE, || {
            answer = produce(broker, epoch, PRODUCER, 1, "r");
            !matches!(&answer, Err((_, message)) if message.contains("quorum not reached"))
        }),
        "r never reached a quorum: {answer:?}"
    );
    answer
}

/// The node that led in between comes back while the leader waits for it: the
/// fence that opens its session brings its history.
fn the_rivals_holder_returns(holds_x: bool) -> (Network, Served) {
    let network = Network::new();
    let leader = network.led_by_a();
    network.r_on_a_alone(&leader);
    leader.broker.meta_fencing_epoch().clear_lease(1);
    leader.broker.quiesce().unwrap();
    drop(leader);
    network.all_follow(2, B);
    if holds_x {
        network.x_on_b_alone();
        // Or the leader's log would replace x as soon as the session is open.
        network.gate(B).no_records.store(true, Ordering::SeqCst);
    }

    network.follows(C, 3, A);
    network.gate(C).down.store(false, Ordering::SeqCst);
    let leader = network.leader();
    promote_v1(&leader.broker, 3, 1, &[rival(2, B)]);
    leader.await_session(C);
    assert_waits_for_a_new_record(resend_until_judged(&leader.broker, 3), "epoch 1", "epoch 2");

    network.follows(B, 3, A);
    network.gate(B).down.store(false, Ordering::SeqCst);
    if holds_x {
        // It takes no record, so its sessions end after the fence, one by one.
        assert!(within(PATIENCE, || network.gate(B).fences_at(3) > 1));
    } else {
        leader.await_session(B);
    }
    (network, leader)
}

/// Liveness: it wrote nothing, so the resend is acknowledged with no new record.
#[test]
fn a_returning_leader_without_a_rival_record_ends_the_wait() {
    let (_network, leader) = the_rivals_holder_returns(false);
    assert_eq!(produce(&leader.broker, 3, PRODUCER, 1, "r"), Ok(1));
    assert_eq!(
        leader.broker.local_offsets(),
        (2, 2),
        "nothing new was written"
    );
}

/// Safety: while it holds the rival record, nothing but a new record will do,
/// however often it is fenced again.
#[test]
fn a_returning_leader_with_a_rival_record_does_not_end_the_wait() {
    let (network, leader) = the_rivals_holder_returns(true);
    for _ in 0..20 {
        assert_waits_for_a_new_record(resend_until_judged(&leader.broker, 3), "epoch 1", "epoch 2");
    }
    assert!(within(PATIENCE, || {
        produce(&leader.broker, 3, PRODUCER, 2, "next").is_ok()
    }));
    assert_eq!(produce(&leader.broker, 3, PRODUCER, 1, "r"), Ok(1));
    assert!(network.b_holds_x(), "the case is gone: B gave x up");
}

/// Liveness: the resend itself replaces the rival record. Once the node that
/// held it was fenced again and shows it no more, no new record is needed.
/// Safety: not before.
#[test]
fn a_rival_record_the_resend_replaced_ends_the_wait_at_the_next_fence() {
    let (network, leader) = the_rivals_holder_returns(true);
    let holder = network.gate(B);
    holder.no_records.store(false, Ordering::SeqCst);
    let resend = || {
        let held = network.b_holds_x();
        let answer = produce(&leader.broker, 3, PRODUCER, 1, "r");
        assert!(
            answer.is_err() || !network.b_holds_x(),
            "acknowledged over a rival record: {answer:?}, held before the resend: {held}"
        );
        answer
    };
    assert!(
        within(PATIENCE, || {
            let _ = resend();
            !network.b_holds_x()
        }),
        "B never took r in place of x"
    );
    // A session that ends is followed by one that is fenced.
    holder.turn_one_away(|| {
        let _ = resend();
    });
    let mut answer = Ok(0);
    assert!(
        within(PATIENCE, || {
            answer = resend();
            answer == Ok(1)
        }),
        "no other leader can hold a record there: {answer:?}"
    );
    assert_eq!(
        leader.broker.local_offsets(),
        (2, 2),
        "nothing new was written"
    );
}

/// Liveness: a follower learns the mark of a range nobody writes to when a
/// leader is promoted, also when the promotion moved no mark. Otherwise it
/// keeps the old one for as long as nobody writes, and reads stop there once it
/// leads.
#[test]
fn a_promotion_tells_a_quiet_follower_the_mark() {
    let network = Network::new();
    network.gate(C).no_marks.store(true, Ordering::SeqCst);
    let leader = network.led_by_a();
    leader.broker.meta_fencing_epoch().clear_lease(1);
    leader.broker.quiesce().unwrap();
    drop(leader);
    let quiet = network.gate(C);
    assert_eq!(quiet.inner.cluster_committed().get(), 0);

    quiet.no_marks.store(false, Ordering::SeqCst);
    network.all_follow(2, A);
    let leader = network.leader();
    assert_eq!(leader.broker.cluster_committed().unwrap().get(), 1);
    promote_v1(&leader.broker, 2, 1, &[]);
    assert!(
        within(PATIENCE, || quiet.inner.cluster_committed().get() == 1),
        "the follower still has mark {} on a range whose mark is 1",
        quiet.inner.cluster_committed().get()
    );
}

/// Safety: a mark told without a round ends where the epoch starts. A follower
/// takes it without looking at the bytes below, and only those before the start
/// were compared when its session opened.
#[test]
fn a_mark_told_without_a_round_ends_where_the_epoch_starts() {
    let network = Network::new();
    let leader = network.led_by_a();
    leader.broker.meta_fencing_epoch().clear_lease(1);
    leader.broker.quiesce().unwrap();
    drop(leader);
    network.all_follow(2, A);
    let leader = network.leader();
    promote_v1(&leader.broker, 2, 1, &[]);
    let quiet = network.gate(C);
    assert!(
        within(PATIENCE, || quiet.marks_at(2) > 0),
        "the new leader told no mark: {}",
        quiet.log()
    );
    let told = CommittedHwmUpdate {
        range: range(),
        fencing_epoch: 2,
        committed_high_watermark: 2,
    };
    // One that was already on its way does not count.
    let before = quiet.marks_at(2);
    assert!(within(PATIENCE, || {
        leader.replicas.announce_mark(&told, 1);
        quiet.marks_at(2) >= before + 3
    }));
    let above = Accepted::Mark { epoch: 2, mark: 2 };
    assert!(!quiet.accepted().contains(&above), "{}", quiet.log());
}

/// Liveness: a mark has no answer. A follower that had lost sight of metadata
/// at that moment refused it, and is told again, over the session it has.
#[test]
fn a_mark_a_quiet_follower_refused_is_sent_again() {
    let network = Network::new();
    network.gate(C).no_marks.store(true, Ordering::SeqCst);
    let leader = network.led_by_a();
    leader.broker.meta_fencing_epoch().clear_lease(1);
    leader.broker.quiesce().unwrap();
    drop(leader);
    let quiet = network.gate(C);
    network.all_follow(2, A);
    let leader = network.leader();
    promote_v1(&leader.broker, 2, 1, &[]);
    // A replica set that is given its leader drops the first session once.
    let mut sessions = 0;
    assert!(
        within(PATIENCE, || {
            let before = std::mem::replace(&mut sessions, quiet.fences_at(2));
            std::thread::sleep(Duration::from_millis(500));
            before > 0 && before == quiet.fences_at(2)
        }),
        "the sessions never settled: {}",
        quiet.log()
    );

    quiet.inner.meta_fencing_epoch().suspend(2);
    quiet.no_marks.store(false, Ordering::SeqCst);
    assert!(
        within(PATIENCE, || quiet.log().contains("mark 1 at 2: Err")),
        "the case is gone, no mark was refused: {}",
        quiet.log()
    );
    // The watcher's next read succeeds.
    network.nodes[C].observes(2, A);
    assert!(
        within(PATIENCE, || quiet.inner.cluster_committed().get() == 1),
        "the mark was refused and never sent again: {}",
        quiet.log()
    );
    assert_eq!(quiet.fences_at(2), sessions, "{}", quiet.log());
}

/// A leader granted a new epoch over its open sessions, on a range nobody
/// writes to. Safety: a session fenced at the older epoch carries no mark of
/// the new one, since the follower may hold another record below it. Liveness:
/// it ends once, and the next one is fenced and brings the mark.
#[test]
fn a_session_older_than_the_epoch_is_fenced_again_before_it_brings_the_mark() {
    let network = Network::new();
    let leader = network.led_by_a();
    let holder = network.gate(B);
    network.r_on_a_and_c_and_x_on_b(&leader);

    network.all_follow(3, A);
    promote_v1(&leader.broker, 3, 2, &[]);
    // The old session ends at the driver's second look, 10 to 20 s from here.
    assert!(
        within(PATIENCE, || holder.marks_at(3) >= 1),
        "no mark of epoch 3 reached the follower: {:?}",
        holder.accepted()
    );
    // One repeat later the new session is still the same one.
    assert!(
        within(PATIENCE, || holder.marks_at(3) >= 2),
        "the mark of epoch 3 was not sent again: {:?}",
        holder.accepted()
    );
    let accepted = holder.accepted();
    let fence = accepted
        .iter()
        .position(|event| *event == Accepted::Fence { epoch: 3 });
    let mark = accepted
        .iter()
        .position(|event| matches!(event, Accepted::Mark { epoch: 3, .. }));
    assert!(fence.is_some() && fence < mark, "{accepted:?}");
    assert_eq!(holder.fences_at(3), 1, "the session ended more than once");
    // The mark reached x, so x was given up first. The follower then got r, from
    // the leader's log: the one the leader still had buffered was sent at epoch
    // 1, which the follower no longer takes.
    assert!(
        within(PATIENCE, || holder.inner.cluster_committed().get() == 2),
        "the follower did not get r: {}",
        holder.log()
    );
    assert!(!network.b_holds_x(), "{:?}", holder.inner.epoch_starts());
    let shown = holder.inner.fetch(0, usize::MAX, 8).unwrap().records;
    assert_eq!(shown.len(), 2);
    assert_eq!(
        shown[1].record.value, b"r",
        "a record of another leader is below the mark"
    );
    assert_eq!(holder.inner.epoch_starts(), leader.broker.epoch_starts());
}

/// Liveness: the same for a rival's holder, whose history the leader waits for.
#[test]
fn a_rivals_holder_with_an_older_session_is_asked_again() {
    let network = Network::new();
    let leader = network.led_by_a();
    network.r_on_a_alone(&leader);
    for gate in &network.gates {
        gate.down.store(false, Ordering::SeqCst);
    }
    leader.await_session(B);
    leader.await_session(C);
    network.all_follow(2, B);
    network.all_follow(3, A);
    promote_v1(&leader.broker, 3, 1, &[rival(2, B)]);
    assert!(
        within(PATIENCE, || produce(&leader.broker, 3, PRODUCER, 1, "r")
            == Ok(1)),
        "the node that led in between is connected and wrote nothing, and the resend still waits"
    );
    assert!(
        network.gate(B).fences_at(3) > 0,
        "r is acknowledged, and nobody has asked the node that led in between"
    );
    assert_eq!(
        leader.broker.local_offsets(),
        (2, 2),
        "nothing new was written"
    );
}

/// Safety: B led in between and holds a record of its own where the others have
/// `r`. A leads again over its sessions of epoch 1, and B has had no fence since.
/// A's next record begins where B's log ends. B does not take it on top of its
/// own: a replica that counts for a record has the ones below it too.
#[test]
fn a_new_record_does_not_go_on_top_of_another_leaders() {
    let network = Network::new();
    let leader = network.led_by_a();
    let holder = network.gate(B);
    network.r_on_a_and_c_and_x_on_b(&leader);
    // B decides about the new record.
    network.gate(C).no_records.store(true, Ordering::SeqCst);
    network.all_follow(3, A);
    promote_v1(&leader.broker, 3, 2, &[]);
    let new = Uuid::from_u128(0xC2);
    let acknowledged = within(PATIENCE, || {
        produce(&leader.broker, 3, new, 0, "new") == Ok(2)
    });
    assert!(acknowledged, "B did not take it: {}", holder.log());
    assert_eq!(
        (holder.inner.next_offset(), holder.inner.epoch_starts()),
        (3, leader.broker.epoch_starts()),
        "the new record is acknowledged on B, over a log that is not the leader's: {}",
        holder.log()
    );
}

/// Cost: with traffic, a new grant ends no session. A session is looked at
/// every ten seconds and ends only for a mark that is ten seconds old, so the
/// traffic goes on for longer than both.
#[test]
fn a_range_with_traffic_keeps_its_sessions_through_a_new_grant() {
    let network = Network::new();
    let leader = network.led_by_a();
    // Attaching a leader ends the first session of each. The next one can take the
    // first record from the log while it opens, and it ends if the grant comes
    // before it is done with the log: it was not fenced for that epoch.
    leader.await_session(B);
    leader.await_session(C);
    network.all_follow(2, A);
    promote_v1(&leader.broker, 2, 1, &[]);
    let end = Instant::now() + Duration::from_secs(22);
    let mut sequence = 1;
    while Instant::now() < end {
        produce(&leader.broker, 2, PRODUCER, sequence, "traffic").unwrap();
        sequence += 1;
        std::thread::sleep(Duration::from_millis(50));
    }
    for gate in &network.gates {
        assert_eq!(gate.fences_at(2), 0, "a session was opened again");
        assert!(within(PATIENCE, || {
            gate.inner.cluster_committed().get() == sequence
        }));
    }
}

/// A follower refused a record as `Fenced`, and before it was sent again its
/// leader was granted a new epoch over the same sessions. Safety: the record is
/// not sent at the new epoch before the follower was fenced at it, or it would
/// file the record there. Liveness: it gets the record, on a quiet range, and
/// with traffic.
fn a_refused_record_after_a_new_grant(traffic: bool) {
    let network = Network::new();
    let leader = network.led_by_a();
    let behind = network.gate(C);
    behind.fenced.store(true, Ordering::SeqCst);
    produce(&leader.broker, 1, PRODUCER, 1, "refused").unwrap();
    assert_eq!(behind.inner.next_offset(), 1);
    network.all_follow(2, A);
    promote_v1(&leader.broker, 2, 2, &[]);
    behind.fenced.store(false, Ordering::SeqCst);
    let mut records = 2;
    let caught_up = within(PATIENCE, || {
        if traffic {
            produce(&leader.broker, 2, PRODUCER, records, "traffic").unwrap();
            records += 1;
            std::thread::sleep(Duration::from_millis(50));
        }
        behind.inner.next_offset() + 1 >= records
    });
    assert!(
        caught_up,
        "the follower holds {} of {records} records: {}",
        behind.inner.next_offset(),
        behind.log()
    );
    assert!(within(PATIENCE, || {
        behind.inner.next_offset() == records && behind.inner.cluster_committed().get() == records
    }));
    assert_eq!(behind.inner.epoch_starts(), leader.broker.epoch_starts());
}

#[test]
fn a_refused_record_reaches_a_quiet_follower_after_a_new_grant() {
    a_refused_record_after_a_new_grant(false);
}

#[test]
fn a_refused_record_reaches_a_busy_follower_after_a_new_grant() {
    a_refused_record_after_a_new_grant(true);
}

/// One record as a leader at epoch 2 sends it to its followers.
fn sent_at_epoch_2(base: u64, producer: Uuid, sequence: u64, value: &str) -> ReplicaAppendRequest {
    ReplicaAppendRequest {
        range: range(),
        fencing_epoch: 2,
        leader_node_id: node_id(A),
        expected_base_offset: base,
        producer_id: producer,
        producer_epoch: 1,
        first_sequence: sequence,
        records: vec![ProduceRecord {
            timestamp_millis: 1_000,
            key: b"k".to_vec(),
            value: value.as_bytes().to_vec(),
        }],
    }
}

/// Safety: no follower has `r`, which A wrote at epoch 1. A is granted epoch 2
/// over the same sessions, and the producer sends `r` again. It goes out at
/// epoch 2, and the followers file it under epoch 1 all the same: that takes the
/// history a fence brings. With a new record in the same round too.
fn a_resend_after_a_new_grant(with_a_new_record: bool) {
    let network = Network::new();
    let leader = network.led_by_a();
    let refuse = |fenced| {
        for gate in &network.gates {
            gate.fenced.store(fenced, Ordering::SeqCst);
        }
    };
    refuse(true);
    produce(&leader.broker, 1, PRODUCER, 1, "r").unwrap_err();
    network.all_follow(2, A);
    promote_v1(&leader.broker, 2, 1, &[]);
    let mut round = vec![sent_at_epoch_2(1, PRODUCER, 1, "r")];
    if with_a_new_record {
        produce(&leader.broker, 2, OTHER_PRODUCER, 0, "new").unwrap_err();
        round.push(sent_at_epoch_2(2, OTHER_PRODUCER, 0, "new"));
    }
    let end = leader.broker.local_offsets().1;
    assert_eq!(end, 1 + round.len() as u64);
    refuse(false);
    let answer = leader.replicas.replicate_append_batch(&round, end);
    assert!(answer.has_quorum(), "the round waited for a quorum in vain");
    for gate in &network.gates {
        assert!(within(PATIENCE, || gate.inner.next_offset() == end));
        let starts = gate.inner.epoch_starts();
        let wrote_r = starts.iter().rfind(|entry| entry.start_offset <= 1);
        assert_eq!(
            wrote_r.map(|entry| entry.epoch),
            Some(1),
            "{starts:?}, and the leader has {:?}: {}",
            leader.broker.epoch_starts(),
            gate.log()
        );
    }
}

#[test]
fn a_resend_after_a_new_grant_is_filed_under_the_epoch_that_wrote_it() {
    a_resend_after_a_new_grant(false);
}

#[test]
fn a_resend_in_a_round_with_a_new_record_is_filed_under_the_epoch_that_wrote_it() {
    a_resend_after_a_new_grant(true);
}

/// Liveness: while the followers write a record of epoch 2 over the sessions of
/// epoch 1, `r` of epoch 1 is sent again, which needs new sessions. Both
/// producers are answered, neither has to ask twice.
#[test]
fn a_resend_that_needs_a_new_session_costs_a_record_in_flight_nothing() {
    let network = Network::new();
    let leader = network.led_by_a();
    let broker = &leader.broker;
    let hold = || network.gates.iter().map(|gate| gate.held.lock().unwrap());
    let reached = || -> Vec<usize> {
        let gates = network.gates.iter();
        gates
            .map(|gate| gate.reached.load(Ordering::SeqCst))
            .collect()
    };
    let comes_in_after = |before: &[usize]| {
        assert!(within(PATIENCE, || {
            reached()
                .iter()
                .zip(before)
                .all(|(now, before)| now > before)
        }));
    };
    std::thread::scope(|scope| {
        // Everybody writes r, but A loses its lease during the round.
        let (held, before) = (hold().collect::<Vec<_>>(), reached());
        let r = scope.spawn(|| produce(broker, 1, PRODUCER, 1, "r"));
        comes_in_after(&before);
        broker.meta_fencing_epoch().suspend(1);
        drop(held);
        assert_eq!(r.join().unwrap().unwrap_err().0, ErrorCode::Fenced);
        for gate in &network.gates {
            assert!(within(PATIENCE, || gate.inner.next_offset() == 2));
        }
        network.all_follow(2, A);
        promote_v1(broker, 2, 1, &[]);

        let (held, before) = (hold().collect::<Vec<_>>(), reached());
        let new = scope.spawn(|| produce(broker, 2, OTHER_PRODUCER, 0, "new"));
        comes_in_after(&before);
        let resent = scope.spawn(|| produce(broker, 2, PRODUCER, 1, "r"));
        // Time for the resend to reach the sessions.
        std::thread::sleep(Duration::from_millis(200));
        drop(held);
        assert_eq!(new.join().unwrap(), Ok(2));
        assert_eq!(resent.join().unwrap(), Ok(1));
    });
    for gate in &network.gates {
        assert!(within(PATIENCE, || gate.inner.next_offset() == 3));
        assert_eq!(gate.inner.epoch_starts(), broker.epoch_starts());
    }
}

/// Safety: A is granted a new epoch after it read one missed record for C and
/// before it reads the next. That one is read at the new epoch, at which C was
/// not fenced, so C would file it there: under an epoch that did not write it.
/// The rule on inherited records relies on what a replica files where.
fn a_grant_between_two_reads(at_the_start_of_a_session: bool) {
    let network = Network::new();
    let epoch = if at_the_start_of_a_session { 3 } else { 2 };
    let granted = Arc::new(AtomicBool::new(false));
    // Not before C lacks both records: a session of B that opens while they are
    // written can read from there too.
    let armed = Arc::new(AtomicBool::new(at_the_start_of_a_session));
    let on_read: OnRead = {
        let (granted, armed) = (Arc::clone(&granted), Arc::clone(&armed));
        let followers = [B, C].map(|node| {
            let inner = Arc::clone(&network.gate(node).inner);
            (inner, network.nodes[node].meta.clone())
        });
        Box::new(move |broker, from| {
            if from == 2 && armed.load(Ordering::SeqCst) && !granted.swap(true, Ordering::SeqCst) {
                for (follower, view) in &followers {
                    follower.adopt_fencing_epoch(epoch);
                    view.observe_holder(epoch, node_id(A));
                    view.set(epoch);
                }
                promote_v1(broker, epoch, 3, &[]);
            }
            None
        })
    };
    let behind = network.gate(C);
    let leader = if at_the_start_of_a_session {
        network.a_starts_again_and_c_lacks_two(on_read)
    } else {
        let leader = network.led_by(network.leader_read_through(on_read));
        behind.fenced.store(true, Ordering::SeqCst);
        let before = behind.turned_away.load(Ordering::SeqCst);
        for sequence in 1..3 {
            produce(&leader.broker, 1, PRODUCER, sequence, "missed").unwrap();
        }
        assert!(within(PATIENCE, || {
            behind.turned_away.load(Ordering::SeqCst) >= before + 2
        }));
        armed.store(true, Ordering::SeqCst);
        behind.fenced.store(false, Ordering::SeqCst);
        leader
    };
    assert!(
        within(PATIENCE, || behind.inner.next_offset() == 3),
        "the follower holds {} of 3 records: {}",
        behind.inner.next_offset(),
        behind.log()
    );
    assert!(granted.load(Ordering::SeqCst), "there was no such read");
    assert_eq!(leader.broker.held_fencing_epoch(), epoch);
    assert_epoch_1_wrote_offset_2(behind);
}

fn assert_epoch_1_wrote_offset_2(follower: &Gate) {
    let starts = follower.inner.epoch_starts();
    let filed = starts.iter().rfind(|entry| entry.start_offset <= 2);
    assert_eq!(
        filed.map(|entry| entry.epoch),
        Some(1),
        "{starts:?}, {}",
        follower.log()
    );
}

#[test]
fn a_grant_between_two_reads_at_the_start_of_a_session() {
    a_grant_between_two_reads(true);
}

#[test]
fn a_grant_between_two_reads_for_a_quiet_follower() {
    a_grant_between_two_reads(false);
}

/// Liveness: a new leader's log cannot be read for a moment when a follower that
/// lacks records connects. The leader has sent no round that would say so, and
/// nobody writes.
#[test]
fn a_log_that_could_not_be_read_when_the_session_opened_is_read_again() {
    let network = Network::new();
    // The first session of a new leader ends as soon as it is open
    // (`reconcile_followers_against`), so the second meets the same.
    let mut fails = 2;
    let _leader = network.a_starts_again_and_c_lacks_two(Box::new(move |_, from| {
        if from != 1 || fails == 0 {
            return None;
        }
        fails -= 1;
        Some(CatchUpRead::Unavailable(
            "the disk refuses the read".to_owned(),
        ))
    }));
    let behind = network.gate(C);
    assert!(
        within(PATIENCE, || behind.inner.next_offset() == 3),
        "the follower holds {} of 3 records: {}",
        behind.inner.next_offset(),
        behind.log()
    );
    let sessions = behind.fences_at(2);
    assert!(sessions <= 2, "{sessions} sessions: {}", behind.log());
    assert_epoch_1_wrote_offset_2(behind);
}
