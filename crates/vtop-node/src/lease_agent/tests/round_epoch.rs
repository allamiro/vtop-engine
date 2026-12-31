//! A leader that is granted its range again, while its sessions stay open, and a
//! producer that sends a record of the older epoch once more (#727).
//!
//! Safety: a record whose producer was answered is on every later leader.
//! Liveness: with one replica of three lost, one of the other two is promoted.
//!
//! Both rest on what each replica files a record under. A session is fenced once,
//! when it opens, and the fence brings the history the follower files by. A
//! follower that got the record over a session from before the grant, without that
//! history, files it under the epoch it has adopted meanwhile.
//!
//! What is real: the replicas on their disks, the replica plane and its sessions
//! over TLS, the probe and the verdict of every promotion, and the publishers of
//! both roles. What is not: metadata. The test makes the grants and says when a
//! node reads one, and at most one node is down at a time.

use super::*;
use crate::lease_watcher::FollowerLeasePublisher;
use crate::promotion::{establish, Promotion};
use tokio::runtime::Runtime;
use vtop_broker::committed_floor::CommittedFloorFile;
use vtop_broker::fencing_epochs::{EpochStart, FencingEpochJournal};
use vtop_broker::replication::{
    ClusterCommittedOffset, FlowControlConfig, InProcessFollower, LeaderLineage,
    NetworkFollowerConfig, NetworkedReplicaSet, ReplicaPeerHandler, ReplicaSet,
    ReplicaStatusClient, ReplicaTlsMaterial, SessionStatus,
};
use vtop_broker::{MetaFencingEpoch, ProducerEpochJournal};
use vtop_log::{
    KeyRange, RangeLineage, SegmentConfig, SegmentConfigV2, SegmentDescriptor, SegmentDescriptorV2,
    SegmentSet,
};
use vtop_protocol::{
    CommittedHwmUpdate, Durability, ErrorCode, FetchRequest, Message, ProduceRecord,
    ProduceRequest, RangeIdentity, ReplicaAppendRequest, ReplicaAppendResponse, ReplicaEpochStart,
    ReplicaFenceResponse, ReplicaStatusResponse, Role, WireFrame,
};

const A: usize = 0;
const B: usize = 1;
const C: usize = 2;
const PRODUCER: Uuid = Uuid::from_u128(0xC0);
const OTHER_PRODUCER: Uuid = Uuid::from_u128(0xC1);
const PATIENCE: Duration = Duration::from_secs(30);

type Refusal = (ErrorCode, String);

fn node_id(node: usize) -> Uuid {
    Uuid::from_u128(0xA1 + node as u128)
}

fn within(limit: Duration, mut holds: impl FnMut() -> bool) -> bool {
    let end = std::time::Instant::now() + limit;
    loop {
        if holds() {
            return true;
        }
        if std::time::Instant::now() >= end {
            return false;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
}

/// A node's replica plane: it serves the replica while the node follows.
struct Seat {
    node: usize,
    replica: std::sync::Mutex<Option<Arc<InProcessFollower>>>,
}

impl Seat {
    fn up(&self) -> Option<Arc<InProcessFollower>> {
        self.replica.lock().unwrap().clone()
    }

    fn serve<T>(
        &self,
        answer: impl FnOnce(&InProcessFollower) -> Result<T, Refusal>,
    ) -> Result<T, Refusal> {
        match self.up() {
            Some(replica) => answer(&replica),
            None => Err((ErrorCode::Overloaded, "no replica here".to_owned())),
        }
    }
}

impl ReplicaPeerHandler for Seat {
    fn node_id(&self) -> Uuid {
        node_id(self.node)
    }
    fn apply_append(
        &self,
        peer: Option<Uuid>,
        request: &ReplicaAppendRequest,
    ) -> Result<ReplicaAppendResponse, Refusal> {
        self.serve(|replica| ReplicaPeerHandler::apply_append(replica, peer, request))
    }
    fn apply_append_batch(
        &self,
        peer: Option<Uuid>,
        requests: &[ReplicaAppendRequest],
    ) -> Result<ReplicaAppendResponse, Refusal> {
        self.serve(|replica| ReplicaPeerHandler::apply_append_batch(replica, peer, requests))
    }
    fn observe_hwm(&self, peer: Option<Uuid>, update: &CommittedHwmUpdate) -> Result<(), Refusal> {
        self.serve(|replica| ReplicaPeerHandler::observe_hwm(replica, peer, update))
    }
    fn status(&self, range: &RangeIdentity) -> Result<ReplicaStatusResponse, Refusal> {
        self.serve(|replica| ReplicaPeerHandler::status(replica, range))
    }
    fn session_status(&self, range: &RangeIdentity) -> Result<SessionStatus, Refusal> {
        self.serve(|replica| ReplicaPeerHandler::session_status(replica, range))
    }
    fn compare(
        &self,
        peer: Option<Uuid>,
        requests: &[ReplicaAppendRequest],
    ) -> Result<ReplicaAppendResponse, Refusal> {
        self.serve(|replica| ReplicaPeerHandler::compare(replica, peer, requests))
    }
    fn epoch_history(&self, range: &RangeIdentity) -> Result<Vec<ReplicaEpochStart>, Refusal> {
        self.serve(|replica| ReplicaPeerHandler::epoch_history(replica, range))
    }
    fn fence(
        &self,
        peer: Option<Uuid>,
        range: &RangeIdentity,
        epoch: u64,
        leader: &[EpochStart],
    ) -> Result<ReplicaFenceResponse, Refusal> {
        self.serve(|replica| ReplicaPeerHandler::fence(replica, peer, range, epoch, leader))
    }
}

type Identity = (rustls::pki_types::CertificateDer<'static>, Vec<u8>);

fn material(identities: &[Identity], node: usize) -> ReplicaTlsMaterial {
    let mut trust_roots = rustls::RootCertStore::empty();
    for (trusted, _) in identities {
        trust_roots.add(trusted.clone()).unwrap();
    }
    let (cert, key) = &identities[node];
    ReplicaTlsMaterial {
        certificate_chain: vec![cert.clone()],
        private_key: rustls::pki_types::PrivatePkcs8KeyDer::from(key.clone()).into(),
        trust_roots,
    }
}

struct Node {
    dir: tempfile::TempDir,
    seat: Arc<Seat>,
    addr: std::net::SocketAddr,
    _serving: tokio::sync::oneshot::Sender<()>,
}

struct Leader {
    epoch: u64,
    broker: Arc<LocalBroker>,
    publisher: BrokerLeasePublisher,
    _replicas: Arc<NetworkedReplicaSet>,
}

impl Leader {
    fn produce(&self, producer: Uuid, sequence: u64, value: &str) -> Result<u64, Refusal> {
        let frame = WireFrame {
            request_id: sequence + 1,
            stream_id: 1,
            message: Message::ProduceRequest(ProduceRequest {
                range: lineage_range(),
                fencing_epoch: self.epoch,
                producer_id: producer,
                producer_epoch: 1,
                first_sequence: sequence,
                durability: Durability::Quorum,
                records: vec![ProduceRecord {
                    timestamp_millis: 1_000,
                    key: b"k".to_vec(),
                    value: value.as_bytes().to_vec(),
                }],
            }),
        };
        match self.broker.handle(Role::Producer, frame).message {
            Message::ProduceResponse(response) => Ok(response.outcomes[0].offset),
            Message::Error(refused) => Err((refused.code, refused.message)),
            other => panic!("a produce was answered with {other:?}"),
        }
    }

    /// As a producer does, until it is answered.
    fn produce_until_acknowledged(&self, producer: Uuid, sequence: u64, value: &str) -> u64 {
        let mut answer = Err((ErrorCode::Storage, "never sent".to_owned()));
        assert!(
            within(PATIENCE, || {
                answer = self.produce(producer, sequence, value);
                answer.is_ok()
            }),
            "{value} was never acknowledged: {answer:?}"
        );
        answer.unwrap()
    }

    /// The value a consumer is given at `offset`.
    fn shown_at(&self, offset: u64) -> Option<String> {
        let frame = WireFrame {
            request_id: 1,
            stream_id: 2,
            message: Message::FetchRequest(FetchRequest {
                range: lineage_range(),
                fencing_epoch: self.epoch,
                start_offset: offset,
                max_bytes: 1 << 20,
                max_records: 1,
            }),
        };
        match self.broker.handle(Role::Consumer, frame).message {
            Message::FetchResponse(response) => {
                let first = response.records.into_iter().next()?;
                (first.offset == offset).then(|| String::from_utf8(first.value).unwrap())
            }
            _ => None,
        }
    }

    /// On v2, this epoch's marker. The node's driver tries until it is out.
    fn publish_the_marker(&self) {
        assert!(
            within(PATIENCE, || {
                self.publisher.pending_marker_epoch().is_none()
                    || self.publisher.publish_pending_boundary().is_ok()
            }),
            "no quorum took the marker of epoch {}",
            self.epoch
        );
    }
}

struct Range {
    v2: bool,
    runtime: Runtime,
    identities: Vec<Identity>,
    nodes: Vec<Node>,
    /// Who was granted each epoch, from 1 on.
    granted: Vec<usize>,
    /// The highest boundary a promotion published.
    published: u64,
    log: Vec<String>,
}

impl Range {
    fn new(v2: bool) -> Self {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .enable_all()
            .build()
            .unwrap();
        let identities: Vec<Identity> = (0..3)
            .map(|node| {
                let key = rcgen::KeyPair::generate().unwrap();
                let mut params = rcgen::CertificateParams::new(vec!["replica".to_owned()]).unwrap();
                params.distinguished_name = rcgen::DistinguishedName::new();
                params
                    .distinguished_name
                    .push(rcgen::DnType::CommonName, node_id(node).to_string());
                let cert = params.self_signed(&key).unwrap();
                (cert.der().clone(), key.serialize_der())
            })
            .collect();
        let nodes = (0..3)
            .map(|node| {
                let seat = Arc::new(Seat {
                    node,
                    replica: std::sync::Mutex::new(None),
                });
                let plane = Arc::clone(&seat) as Arc<dyn ReplicaPeerHandler>;
                let (addr, serving) =
                    runtime.block_on(serve_replica(material(&identities, node), plane));
                Node {
                    dir: tempfile::tempdir().unwrap(),
                    seat,
                    addr,
                    _serving: serving,
                }
            })
            .collect();
        let mut range = Self {
            v2,
            runtime,
            identities,
            nodes,
            granted: Vec::new(),
            published: 0,
            log: Vec::new(),
        };
        for node in [A, B, C] {
            range.start(node);
        }
        range
    }

    fn open_log(&self, node: usize) -> SegmentSet {
        let env = vtop_log::env::Env::real();
        let dir = self.nodes[node].dir.path();
        if let Some(set) = SegmentSet::open_in(&env, dir).unwrap() {
            return set;
        }
        let range = lineage_range();
        let lineage = RangeLineage {
            range_id: range.range_id,
            generation: range.range_generation,
            key_range: KeyRange::full(),
            parents: Vec::new(),
        };
        let segment_id = Uuid::from_u128(0xE1);
        if self.v2 {
            let descriptor = SegmentDescriptorV2 {
                segment_id,
                topic: range.topic,
                topic_epoch: range.topic_epoch,
                lineage,
                base_offset: 0,
                segment_generation: 0,
                creation_node_id: node_id(A),
                creation_fencing_epoch: 1,
            };
            SegmentSet::create_v2_in(&env, dir, descriptor, SegmentConfigV2::default()).unwrap()
        } else {
            let descriptor = SegmentDescriptor {
                segment_id,
                topic: range.topic,
                topic_epoch: range.topic_epoch,
                lineage,
                base_offset: 0,
            };
            SegmentSet::create_in(&env, dir, descriptor, SegmentConfig::default()).unwrap()
        }
    }

    fn epochs(&self, node: usize) -> ProducerEpochJournal {
        ProducerEpochJournal::open(self.nodes[node].dir.path().join("epochs")).unwrap()
    }

    fn history(&self, node: usize) -> FencingEpochJournal {
        FencingEpochJournal::open(self.nodes[node].dir.path().join("fencing-epochs")).unwrap()
    }

    fn mark(&self, node: usize) -> CommittedFloorFile {
        CommittedFloorFile::open(self.nodes[node].dir.path().join("committed-floor")).unwrap()
    }

    /// Start `node` as a follower that has not read metadata yet.
    fn start(&mut self, node: usize) {
        let mark = self.mark(node);
        let follower = InProcessFollower::new(
            node_id(node),
            self.open_log(node),
            self.epochs(node),
            lineage_range(),
            0,
            MetaFencingEpoch::new_inactive(0),
            ClusterCommittedOffset::new(mark.floor()),
        )
        .unwrap();
        follower.set_committed_floor(mark);
        follower.set_fencing_epoch_journal(self.history(node));
        self.log.push(format!(
            "{node} starts: log ends at {}, mark {}, history {:?}",
            follower.next_offset(),
            follower.cluster_committed().get(),
            follower.epoch_starts()
        ));
        *self.nodes[node].seat.replica.lock().unwrap() = Some(Arc::new(follower));
    }

    fn follower(&self, node: usize) -> Arc<InProcessFollower> {
        self.nodes[node].seat.up().expect("the node follows")
    }

    /// `kill -9` of a follower.
    fn kill(&mut self, node: usize) {
        let gone = self.nodes[node].seat.replica.lock().unwrap().take();
        let gone = Arc::downgrade(&gone.expect("the node follows"));
        assert!(within(PATIENCE, || gone.strong_count() == 0));
        self.log.push(format!("{node} dies"));
    }

    /// `kill -9` of a leader.
    fn kill_the_leader(&mut self, leader: Leader) {
        let broker = Arc::downgrade(&leader.broker);
        drop(leader);
        assert!(within(PATIENCE, || broker.strong_count() == 0));
        self.log.push("the leader dies".to_owned());
    }

    /// Metadata grants the next epoch. Nobody has read it yet.
    fn grant(&mut self, holder: usize) -> u64 {
        self.granted.push(holder);
        self.granted.len() as u64
    }

    /// The follower on `node` reads the newest grant.
    fn reads_the_grant(&self, node: usize) {
        let epoch = self.granted.len() as u64;
        let watcher = FollowerLeasePublisher::new(self.follower(node));
        watcher.observe_holder(epoch, node_id(self.granted[self.granted.len() - 1]));
        watcher.promote(epoch, None, &[]);
    }

    /// Its watcher gets no answer from metadata.
    fn loses_sight_of_metadata(&self, node: usize) {
        let follower = self.follower(node);
        FollowerLeasePublisher::new(Arc::clone(&follower))
            .suspend(follower.meta_fencing_epoch().get());
    }

    fn peers(node: usize) -> impl Iterator<Item = usize> {
        [A, B, C].into_iter().filter(move |peer| *peer != node)
    }

    /// Ask the replicas as a candidate, or a leader that was granted its range
    /// again, does before it leads: the boundary, and which epochs of others it
    /// has to name. `None` if it may not lead.
    fn ask(
        &mut self,
        node: usize,
        epoch: u64,
        view: Arc<dyn CandidateLocalView>,
    ) -> Option<(u64, Vec<Rival>)> {
        let probe = ReplicaPlaneProbe::new(
            view,
            node_id(node),
            ReplicaStatusClient::new(material(&self.identities, node))
                .unwrap()
                .with_timeout(Duration::from_secs(5)),
            Self::peers(node)
                .map(|peer| FollowerEndpoint {
                    node_uuid: node_id(peer),
                    addr: self.nodes[peer].addr,
                    host: None,
                    server_name: "replica".to_owned(),
                })
                .collect(),
            lineage_range(),
        );
        let answers = self.runtime.block_on(probe.probe(epoch));
        let verdict = establish(&answers, 3, node_id(node), Some(self.published));
        self.log
            .push(format!("{node} asks at {epoch}: {answers:?}: {verdict:?}"));
        let Promotion::Established {
            committed_offset, ..
        } = verdict
        else {
            return None;
        };
        self.published = self.published.max(committed_offset);
        let rivals = (1..epoch)
            .zip(&self.granted)
            .filter(|(_, holder)| **holder != node)
            .map(|(epoch, holder)| Rival {
                epoch,
                holder: Some(node_id(*holder)),
                history_rules_out: true,
            })
            .collect();
        Some((committed_offset, rivals))
    }

    /// `node` is granted the range, everybody up has read it, and it asks.
    fn campaign(&mut self, node: usize) -> Option<(u64, Vec<Rival>)> {
        let epoch = self.grant(node);
        for up in [A, B, C] {
            if self.nodes[up].seat.up().is_some() {
                self.reads_the_grant(up);
            }
        }
        let own = self.follower(node);
        self.ask(node, epoch, own)
    }

    /// The candidate that `campaign` let through takes over.
    fn lead(&mut self, node: usize, (boundary, rivals): (u64, Vec<Rival>)) -> Leader {
        let epoch = self.granted.len() as u64;
        self.follower(node).quiesce().unwrap();
        self.kill(node);
        let replicas = Arc::new(
            NetworkedReplicaSet::start_on_handle(
                self.runtime.handle().clone(),
                Self::peers(node)
                    .map(|peer| NetworkFollowerConfig {
                        node_id: node_id(peer),
                        addr: self.nodes[peer].addr,
                        host: None,
                        server_name: "replica".to_owned(),
                    })
                    .collect(),
                material(&self.identities, node),
                FlowControlConfig {
                    reconnect_backoff: Duration::from_millis(20),
                    ..FlowControlConfig::default()
                },
            )
            .unwrap(),
        );
        let mark = self.mark(node);
        let broker = Arc::new(
            LocalBroker::with_replication(
                self.open_log(node),
                self.epochs(node),
                lineage_range(),
                0,
                MetaFencingEpoch::new_inactive(0),
                node_id(node),
                Some(ClusterCommittedOffset::new(mark.floor())),
                Some(Arc::clone(&replicas) as Arc<dyn ReplicaSet>),
            )
            .unwrap(),
        );
        broker.set_committed_floor(mark);
        broker.set_fencing_epoch_journal(self.history(node));
        assert!(replicas.reconcile_followers_against(
            Arc::downgrade(&broker) as std::sync::Weak<dyn LeaderLineage>
        ));
        let publisher = BrokerLeasePublisher::new(Arc::clone(&broker));
        publisher.observe_term(epoch, LeaseTerm::NeverLapses);
        publisher.promote(epoch, Some(boundary), &rivals);
        self.log.push(format!("{node} leads at {epoch}"));
        Leader {
            epoch,
            broker,
            publisher,
            _replicas: replicas,
        }
    }

    /// A leads at epoch 1. Its record `r` reaches nobody, because both followers
    /// have lost sight of metadata. A is suspended, and granted the range again
    /// at epoch 2 over the same sessions. C answers its probe. B reads the grant
    /// only after it, and has refused. The producer sends `r` again, B takes it
    /// and C, which has lost sight of metadata once more, does not.
    ///
    /// A leads at epoch 2 then, and `r` is acknowledged at the returned offset.
    fn r_is_acknowledged_after_a_second_grant(&mut self) -> (Leader, u64) {
        let boundary = self.campaign(A).expect("a fresh range");
        let mut leader = self.lead(A, boundary);
        leader.publish_the_marker();
        leader.produce_until_acknowledged(PRODUCER, 0, "first");
        let at = leader.broker.local_offsets().1;
        for node in [B, C] {
            let follower = self.follower(node);
            assert!(within(PATIENCE, || follower.next_offset() == at));
        }
        assert!(within(PATIENCE, || {
            leader.broker.cluster_committed().unwrap().get() == at
        }));
        leader.broker.store_mark_now();

        self.loses_sight_of_metadata(B);
        self.loses_sight_of_metadata(C);
        let refused = leader.produce(PRODUCER, 1, "r").unwrap_err();
        assert_eq!(refused.0, ErrorCode::Overloaded, "{refused:?}");
        assert_eq!(leader.broker.local_offsets().1, at + 1, "r is on A");

        leader.publisher.suspend(1);
        let epoch = self.grant(A);
        self.reads_the_grant(C);
        let (boundary, rivals) = self
            .ask(A, epoch, Arc::clone(&leader.broker) as _)
            .expect("A and C are a majority");
        leader.epoch = epoch;
        let publisher = &leader.publisher;
        publisher.observe_term(epoch, LeaseTerm::NeverLapses);
        publisher.promote(epoch, Some(boundary), &rivals);
        self.reads_the_grant(B);
        self.loses_sight_of_metadata(C);
        for node in [B, C] {
            assert_eq!(self.follower(node).next_offset(), at, "it has no r yet");
        }

        assert_eq!(leader.produce_until_acknowledged(PRODUCER, 1, "r"), at);
        assert_eq!(self.follower(B).next_offset(), at + 1);
        assert_eq!(self.follower(C).next_offset(), at, "C has taken r");
        self.log.push(format!(
            "r is acknowledged at {at}: A {:?}, B {:?}, C {:?}",
            leader.broker.epoch_starts(),
            self.follower(B).epoch_starts(),
            self.follower(C).epoch_starts()
        ));
        (leader, at)
    }
}

/// A dies before it stores its mark and is back. B is granted the range, asks the
/// others, and dies before it leads. One of the two that never lost it for good
/// leads next, whoever asks first, and takes a new record.
fn an_acknowledged_record_survives_a_second_grant(v2: bool, asks_first: usize) {
    let mut range = Range::new(v2);
    let (leader, at) = range.r_is_acknowledged_after_a_second_grant();
    range.kill_the_leader(leader);
    assert_eq!(range.mark(A).floor(), at, "A stored its mark");
    range.start(A);

    let b_may_lead = range.campaign(B).is_some();
    range.log.push(format!(
        "after B asked: A ends at {}, B may lead: {b_may_lead}",
        range.follower(A).next_offset()
    ));
    range.kill(B);

    let mut leader = None;
    for node in [asks_first, A + C - asks_first] {
        if let Some(boundary) = range.campaign(node) {
            leader = Some(range.lead(node, boundary));
            break;
        }
    }
    let leader = leader.unwrap_or_else(|| panic!("nobody leads:\n{}", range.log.join("\n")));
    leader.publish_the_marker();
    let new = leader.produce_until_acknowledged(OTHER_PRODUCER, 0, "new");
    let mut shown = None;
    assert!(within(PATIENCE, || {
        shown = leader.shown_at(at);
        shown.is_some() || leader.shown_at(new).is_some()
    }));
    assert_eq!(
        shown.as_deref(),
        Some("r"),
        "r was acknowledged at {at} and is gone, and the new record is at {new}:\n{}",
        range.log.join("\n")
    );
}

#[test]
fn v1_an_acknowledged_record_survives_a_second_grant_if_the_old_leader_asks_first() {
    an_acknowledged_record_survives_a_second_grant(false, A);
}

#[test]
fn v1_an_acknowledged_record_survives_a_second_grant_if_the_other_replica_asks_first() {
    an_acknowledged_record_survives_a_second_grant(false, C);
}

#[test]
fn v2_an_acknowledged_record_survives_a_second_grant_if_the_old_leader_asks_first() {
    an_acknowledged_record_survives_a_second_grant(true, A);
}

#[test]
fn v2_an_acknowledged_record_survives_a_second_grant_if_the_other_replica_asks_first() {
    an_acknowledged_record_survives_a_second_grant(true, C);
}

/// The same record, everybody has it and the mark above it, and C is lost for
/// good. A is started again. A and B are a majority, so one of them leads.
fn one_of_two_leads_after_a_second_grant(v2: bool) {
    let mut range = Range::new(v2);
    let (leader, at) = range.r_is_acknowledged_after_a_second_grant();
    range.reads_the_grant(C);
    leader.publish_the_marker();
    for node in [B, C] {
        let follower = range.follower(node);
        assert!(
            within(PATIENCE, || follower.cluster_committed().get() > at),
            "{node} has mark {}",
            follower.cluster_committed().get()
        );
    }
    leader.broker.store_mark_now();
    range.log.push(format!(
        "everybody has r: A {:?}, B {:?}, C {:?}",
        leader.broker.epoch_starts(),
        range.follower(B).epoch_starts(),
        range.follower(C).epoch_starts()
    ));
    range.kill(C);
    range.kill_the_leader(leader);
    range.start(A);
    let led = [A, B, A, B]
        .into_iter()
        .any(|node| range.campaign(node).is_some());
    assert!(
        led,
        "two of three replicas are up, both have every acknowledged record, and neither may \
         lead:\n{}",
        range.log.join("\n")
    );
}

#[test]
fn v1_one_of_two_leads_after_a_second_grant() {
    one_of_two_leads_after_a_second_grant(false);
}

#[test]
fn v2_one_of_two_leads_after_a_second_grant() {
    one_of_two_leads_after_a_second_grant(true);
}
