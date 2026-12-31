//! A follower that lacks acknowledged records on a range nobody writes to (#727).
//!
//! A follower that loses sight of metadata for a moment answers an append with
//! `Fenced`, and the session stays open. One whose window is full is not sent
//! the append at all. The next append ends either: it does not begin where the
//! follower's log ends, so the session opens again and brings what is missing.
//! Without a next append nothing did. The other follower gave the quorum, and
//! the acknowledged records had one copy too few for as long as the range was
//! quiet.
//!
//! If both followers refused, the leader's log ends above the cluster mark. A
//! producer that starts over resends its first batch, which was acknowledged
//! long ago, and was refused every time: a round counts a follower only once it
//! holds the leader's whole log.
//!
//! Every case runs on a TLS plane and a plaintext one, and in both segment
//! formats. They differ in how a session opens, and in where the producer of a
//! record comes from when it is read from the log.

use rcgen::{CertificateParams, DistinguishedName, DnType, KeyPair};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio::runtime::Runtime;
use uuid::Uuid;
use vtop_broker::fencing_epochs::EpochStart;
use vtop_broker::group_commit::GroupCommitConfig;
use vtop_broker::memory_budget::{FollowerReservation, MemoryBudgetConfig, MemoryBudgetPool};
use vtop_broker::replication::{
    ClusterCommittedOffset, FlowControlConfig, InProcessFollower, LeaderLineage,
    NetworkFollowerConfig, NetworkedReplicaSet, ReplicaPeerHandler, ReplicaPeerServer, ReplicaSet,
    ReplicaTlsMaterial, SessionStatus,
};
use vtop_broker::{LocalBroker, MetaFencingEpoch, ProducerEpochJournal};
use vtop_log::{
    ActiveSegment, KeyRange, RangeLineage, SegmentConfig, SegmentConfigV2, SegmentDescriptor,
    SegmentDescriptorV2,
};
use vtop_protocol::{
    CommittedHwmUpdate, Durability, ErrorCode, ErrorResponse, Message, ProduceRecord,
    ProduceRequest, ProduceResponse, RangeIdentity, ReplicaAppendRequest, ReplicaAppendResponse,
    ReplicaFenceResponse, ReplicaStatusResponse, Role, WireFrame,
};

const LEADER: Uuid = Uuid::from_u128(0xA1);
const FOLLOWERS: [Uuid; 2] = [Uuid::from_u128(0xA2), Uuid::from_u128(0xA3)];
const PRODUCER: Uuid = Uuid::from_u128(0xB1);
const OTHER_PRODUCER: Uuid = Uuid::from_u128(0xB2);
const EPOCH: u64 = 18;
/// Generous against a loaded machine. Nothing that is stuck gets better.
const PATIENCE: Duration = Duration::from_secs(20);

type Refusal = (ErrorCode, String);

/// Each case, given `(tls, v2)`, as four tests.
macro_rules! on_every_plane {
    ($($case:ident),* $(,)?) => {$(
        mod $case {
            #[test]
            fn tls_v1() {
                super::$case((true, false));
            }

            #[test]
            fn tls_v2() {
                super::$case((true, true));
            }

            #[test]
            fn plaintext_v1() {
                super::$case((false, false));
            }

            #[test]
            fn plaintext_v2() {
                super::$case((false, true));
            }
        }
    )*};
}

on_every_plane!(
    a_follower_that_refused_the_last_writes_gets_them_on_a_quiet_range,
    both_followers_that_refused_a_write_get_it_on_a_quiet_range,
    a_producer_that_starts_over_is_answered_while_a_later_write_has_no_quorum,
    a_new_record_is_not_acknowledged_with_a_resend_from_below_the_mark,
    a_follower_that_goes_on_refusing_is_not_asked_all_the_time,
    a_follower_whose_window_was_full_gets_the_end_of_a_burst,
    a_write_that_no_budget_had_room_for_reaches_both_followers,
    a_dropped_write_reaches_a_follower_whose_longer_log_is_not_compared_yet,
    another_record_at_the_offset_gives_way_to_the_acknowledged_one,
);

fn range() -> RangeIdentity {
    RangeIdentity {
        topic: "events.v1".to_owned(),
        topic_epoch: 1,
        range_id: Uuid::from_u128(0xC1),
        range_generation: 0,
    }
}

fn create_segment(dir: &TempDir, segment_id: u128, v2: bool) -> ActiveSegment {
    let range = range();
    let lineage = RangeLineage {
        range_id: range.range_id,
        generation: range.range_generation,
        key_range: KeyRange::full(),
        parents: Vec::new(),
    };
    let segment_id = Uuid::from_u128(segment_id);
    let path = dir.path().join("range.active");
    if v2 {
        let descriptor = SegmentDescriptorV2 {
            segment_id,
            topic: range.topic,
            topic_epoch: range.topic_epoch,
            lineage,
            base_offset: 0,
            segment_generation: 0,
            creation_node_id: LEADER,
            creation_fencing_epoch: EPOCH,
        };
        ActiveSegment::create_v2(path, descriptor, SegmentConfigV2::default()).unwrap()
    } else {
        let descriptor = SegmentDescriptor {
            segment_id,
            topic: range.topic,
            topic_epoch: range.topic_epoch,
            lineage,
            base_offset: 0,
        };
        ActiveSegment::create(path, descriptor, SegmentConfig::default()).unwrap()
    }
}

fn record(sequence: u64) -> ProduceRecord {
    ProduceRecord {
        timestamp_millis: 1_000,
        key: b"k".to_vec(),
        value: format!("v{sequence}").into_bytes(),
    }
}

struct Identity {
    cert: CertificateDer<'static>,
    key: PrivatePkcs8KeyDer<'static>,
}

impl Identity {
    fn of(node: Uuid) -> Self {
        let key = KeyPair::generate().unwrap();
        let mut params = CertificateParams::new(vec!["localhost".to_owned()]).unwrap();
        params.distinguished_name = DistinguishedName::new();
        params
            .distinguished_name
            .push(DnType::CommonName, node.to_string());
        Self {
            cert: params.self_signed(&key).unwrap().der().clone(),
            key: PrivatePkcs8KeyDer::from(key.serialize_der()),
        }
    }

    fn material(&self, trust: &[&Identity]) -> ReplicaTlsMaterial {
        let mut trust_roots = rustls::RootCertStore::empty();
        for peer in trust {
            trust_roots.add(peer.cert.clone()).unwrap();
        }
        ReplicaTlsMaterial {
            certificate_chain: vec![self.cert.clone()],
            private_key: PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(
                self.key.secret_pkcs8_der().to_vec(),
            )),
            trust_roots,
        }
    }
}

/// A follower as the leader reaches it.
struct Gate {
    inner: Arc<InProcessFollower>,
    /// Every append is answered `Fenced`, as by a view of the lease that is not
    /// active. The view itself stays as it is, so a test can write to `inner`.
    refuses: AtomicBool,
    /// An append is not answered for as long as this is set.
    hangs: AtomicBool,
    /// Requests with records that came in, and sessions that were opened.
    appends: AtomicU64,
    sessions: AtomicU64,
}

impl Gate {
    fn records_come_in(&self) -> Result<(), Refusal> {
        self.appends.fetch_add(1, Ordering::SeqCst);
        while self.hangs.load(Ordering::SeqCst) {
            std::thread::sleep(Duration::from_millis(5));
        }
        if self.refuses.load(Ordering::SeqCst) {
            return Err((ErrorCode::Fenced, "follower lease is inactive".to_owned()));
        }
        Ok(())
    }

    fn sessions(&self) -> u64 {
        self.sessions.load(Ordering::SeqCst)
    }

    fn appends(&self) -> u64 {
        self.appends.load(Ordering::SeqCst)
    }

    fn values(&self) -> Vec<String> {
        // As far as the mark it was told.
        let read = self.inner.fetch(0, usize::MAX, 64);
        read.map(|batch| {
            let values = batch.records.iter().map(|fetched| &fetched.record.value);
            values
                .map(|value| String::from_utf8_lossy(value).into_owned())
                .collect()
        })
        .unwrap_or_default()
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
        self.records_come_in()?;
        self.inner.apply_append_sent_by(peer, request)
    }

    fn apply_append_batch(
        &self,
        peer: Option<Uuid>,
        requests: &[ReplicaAppendRequest],
    ) -> Result<ReplicaAppendResponse, Refusal> {
        self.records_come_in()?;
        self.inner.apply_append_batch_sent_by(peer, requests)
    }

    fn compare(
        &self,
        peer: Option<Uuid>,
        requests: &[ReplicaAppendRequest],
    ) -> Result<ReplicaAppendResponse, Refusal> {
        self.inner.compare_sent_by(peer, requests)
    }

    fn observe_hwm(&self, peer: Option<Uuid>, update: &CommittedHwmUpdate) -> Result<(), Refusal> {
        self.inner.observe_hwm_sent_by(peer, update)
    }

    fn status(&self, range: &RangeIdentity) -> Result<ReplicaStatusResponse, Refusal> {
        self.inner.status(range)
    }

    /// Asked once at the start of every session.
    fn session_status(&self, range: &RangeIdentity) -> Result<SessionStatus, Refusal> {
        self.sessions.fetch_add(1, Ordering::SeqCst);
        ReplicaPeerHandler::session_status(self.inner.as_ref(), range)
    }

    fn fence(
        &self,
        peer: Option<Uuid>,
        range: &RangeIdentity,
        epoch: u64,
        leader_epoch_starts: &[EpochStart],
    ) -> Result<ReplicaFenceResponse, Refusal> {
        let inner = self.inner.as_ref();
        ReplicaPeerHandler::fence(inner, peer, range, epoch, leader_epoch_starts)
    }
}

/// A leader of three replicas.
struct Cluster {
    leader: Arc<LocalBroker>,
    gates: Vec<Arc<Gate>>,
    /// Each follower's own view of the lease.
    views: Vec<MetaFencingEpoch>,
    replicas: Arc<NetworkedReplicaSet>,
    memory: Arc<MemoryBudgetPool>,
    plane: String,
    _runtime: Runtime,
    /// Dropped last: the followers write to them until the runtime has ended.
    _dirs: Vec<TempDir>,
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
        std::thread::sleep(Duration::from_millis(10));
    }
}

impl Cluster {
    fn new((tls, v2): (bool, bool)) -> Self {
        Self::with(tls, v2, FlowControlConfig::default(), None)
    }

    fn with(
        tls: bool,
        v2: bool,
        flow: FlowControlConfig,
        group: Option<GroupCommitConfig>,
    ) -> Self {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .enable_all()
            .build()
            .unwrap();
        let leader_identity = Identity::of(LEADER);
        let identities = FOLLOWERS.map(Identity::of);
        let (mut dirs, mut gates, mut views, mut configs) = (vec![], vec![], vec![], vec![]);
        for (index, node) in FOLLOWERS.into_iter().enumerate() {
            let dir = tempfile::tempdir().unwrap();
            let view = MetaFencingEpoch::new(EPOCH);
            let follower = InProcessFollower::new(
                node,
                create_segment(&dir, 0xE1 + index as u128, v2),
                ProducerEpochJournal::open(dir.path().join("epochs")).unwrap(),
                range(),
                EPOCH,
                view.clone(),
                ClusterCommittedOffset::new(0),
            )
            .unwrap();
            let gate = Arc::new(Gate {
                inner: Arc::new(follower),
                refuses: AtomicBool::new(false),
                hangs: AtomicBool::new(false),
                appends: AtomicU64::new(0),
                sessions: AtomicU64::new(0),
            });
            let handler = Arc::clone(&gate) as Arc<dyn ReplicaPeerHandler>;
            let server = if tls {
                let material = identities[index].material(&[&leader_identity]);
                ReplicaPeerServer::new(material, node, handler).unwrap()
            } else {
                ReplicaPeerServer::plaintext(node, handler)
            };
            let addr = runtime.block_on(async {
                let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let addr = listener.local_addr().unwrap();
                let (stop, stopped) = tokio::sync::oneshot::channel();
                tokio::spawn(async move {
                    // Dropping the sender would stop the server.
                    let _stop = stop;
                    let _ = server.serve(listener, stopped).await;
                });
                addr
            });
            configs.push(NetworkFollowerConfig {
                node_id: node,
                addr,
                host: None,
                server_name: "localhost".to_owned(),
            });
            dirs.push(dir);
            gates.push(gate);
            views.push(view);
        }
        let memory = MemoryBudgetPool::new(MemoryBudgetConfig::default()).unwrap();
        let handle = runtime.handle().clone();
        let pool = Some(Arc::clone(&memory));
        let replicas = Arc::new(
            if tls {
                let material = leader_identity.material(&[&identities[0], &identities[1]]);
                NetworkedReplicaSet::start_on_handle_with_memory(
                    handle, configs, material, flow, pool,
                )
            } else {
                NetworkedReplicaSet::start_plaintext_on_handle(handle, configs, flow, pool)
            }
            .unwrap(),
        );
        let dir = tempfile::tempdir().unwrap();
        let mut leader = LocalBroker::with_replication(
            create_segment(&dir, 0xD1, v2),
            ProducerEpochJournal::open(dir.path().join("epochs")).unwrap(),
            range(),
            EPOCH,
            MetaFencingEpoch::new(EPOCH),
            LEADER,
            Some(ClusterCommittedOffset::new(0)),
            Some(replicas.clone() as Arc<dyn ReplicaSet>),
        )
        .unwrap();
        if let Some(group) = group {
            leader = leader.with_group_commit(group).unwrap();
        }
        dirs.push(dir);
        let leader = Arc::new(leader);
        // As `data_node` wires a leader.
        assert!(replicas.reconcile_followers_against(
            Arc::downgrade(&leader) as std::sync::Weak<dyn LeaderLineage>
        ));
        let cluster = Self {
            leader,
            gates,
            views,
            replicas,
            memory,
            plane: format!("tls {tls}, v2 {v2}"),
            _runtime: runtime,
            _dirs: dirs,
        };
        // The sessions of before the leader was attached are over.
        assert!(
            within(PATIENCE, || {
                FOLLOWERS
                    .iter()
                    .all(|node| cluster.replicas.follower_connected(*node) == Some(true))
                    && cluster.gates.iter().all(|gate| gate.sessions() > 0)
            }),
            "{}: no sessions",
            cluster.plane
        );
        cluster
    }

    /// `count` records of `producer` from `sequence` on, in one request.
    fn send(
        &self,
        producer: Uuid,
        sequence: u64,
        count: u64,
    ) -> Result<ProduceResponse, ErrorResponse> {
        let frame = WireFrame {
            request_id: sequence + 1,
            stream_id: 1,
            message: Message::ProduceRequest(ProduceRequest {
                range: range(),
                fencing_epoch: EPOCH,
                producer_id: producer,
                producer_epoch: 1,
                first_sequence: sequence,
                durability: Durability::Quorum,
                records: (sequence..sequence + count).map(record).collect(),
            }),
        };
        match self.leader.handle(Role::Producer, frame).message {
            Message::ProduceResponse(response) => Ok(response),
            Message::Error(refused) => Err(refused),
            other => panic!("a produce was answered with {other:?}"),
        }
    }

    fn produce(&self, sequence: u64, count: u64) -> Result<ProduceResponse, ErrorResponse> {
        self.send(PRODUCER, sequence, count)
    }

    /// Acknowledged, and on every replica.
    fn write_everywhere(&self, sequence: u64) {
        self.produce(sequence, 1).unwrap();
        self.all_hold(sequence + 1, "before the test's fault");
    }

    fn mark(&self) -> u64 {
        self.leader.cluster_committed().unwrap().get()
    }

    /// Every follower holds and shows the leader's `records` records.
    fn all_hold(&self, records: u64, when: &str) {
        let expected: Vec<String> = (0..records)
            .map(|sequence| format!("v{sequence}"))
            .collect();
        let hold = || self.gates.iter().all(|gate| gate.values() == expected);
        assert!(
            within(PATIENCE, hold),
            "{}: {when}, the followers hold {} and {} of {records} records, and show {:?} and {:?}",
            self.plane,
            self.gates[0].inner.next_offset(),
            self.gates[1].inner.next_offset(),
            self.gates[0].values(),
            self.gates[1].values(),
        );
    }

    /// Each follower's retransmission buffer holds `batches` batches of one
    /// record, and nothing else is charged.
    fn only_the_buffers_are_charged(&self, batches: u64) {
        // A key of one byte, a value of two, and 64 for the rest.
        let expected = FOLLOWERS.len() as u64 * batches * 67;
        let charged = || self.memory.metrics().replica_used_bytes();
        assert!(
            within(PATIENCE, || charged() == expected),
            "{}: {} bytes are charged, not {expected}",
            self.plane,
            charged()
        );
    }

    /// Leave no byte of the process's memory budget free.
    fn fill_the_memory(&self) -> Vec<FollowerReservation> {
        let config = self.memory.config();
        let mut held = Vec::new();
        loop {
            let used = self.memory.metrics().process_used_bytes();
            let bytes = (config.process_ceiling_bytes - used).min(config.per_follower_bytes);
            if bytes == 0 {
                return held;
            }
            let budget = Arc::new(self.memory.open_follower());
            held.push(budget.try_reserve_inflight(bytes).unwrap());
        }
    }

    fn both_reach(&self, records: u64) {
        let reached = || {
            self.gates
                .iter()
                .all(|gate| gate.inner.next_offset() == records)
        };
        assert!(
            within(PATIENCE, reached),
            "{}: the followers hold {} and {} of {records} records",
            self.plane,
            self.gates[0].inner.next_offset(),
            self.gates[1].inner.next_offset(),
        );
    }

    /// No majority took it, and the client may try again.
    fn no_quorum(&self, answer: Result<ProduceResponse, ErrorResponse>) {
        let refused = answer.expect_err("acknowledged without a quorum");
        assert_eq!(refused.code, ErrorCode::Overloaded, "{refused:?}");
        assert!(
            refused.message.contains("quorum not reached"),
            "{}: {refused:?}",
            self.plane
        );
    }
}

/// One follower refuses the last writes of a burst, the other acknowledges
/// them, and nobody writes again.
fn a_follower_that_refused_the_last_writes_gets_them_on_a_quiet_range(plane: (bool, bool)) {
    let cluster = Cluster::new(plane);
    cluster.write_everywhere(0);
    let sessions = cluster.gates[0].sessions();
    cluster.views[0].suspend(EPOCH);
    for sequence in 1..4 {
        cluster.produce(sequence, 1).unwrap();
    }
    assert!(within(PATIENCE, || cluster.gates[0].appends() >= 4));
    assert_eq!(cluster.gates[0].inner.next_offset(), 1, "it refused them");
    cluster.views[0].set(EPOCH);

    cluster.all_hold(4, "on a quiet range");
    assert_eq!(
        cluster.gates[0].sessions(),
        sessions,
        "{}: over the session there is",
        cluster.plane
    );
    // What was read from the log is given back.
    cluster.only_the_buffers_are_charged(4);
    // And it takes part again.
    cluster.write_everywhere(4);
    assert_eq!(cluster.gates[0].sessions(), sessions);
}

/// Both refuse, so nothing is acknowledged, and the producer does not try
/// again.
fn both_followers_that_refused_a_write_get_it_on_a_quiet_range(plane: (bool, bool)) {
    let cluster = Cluster::new(plane);
    cluster.write_everywhere(0);
    cluster.views.iter().for_each(|view| view.suspend(EPOCH));
    cluster.no_quorum(cluster.produce(1, 1));
    cluster.views.iter().for_each(|view| view.set(EPOCH));
    cluster.both_reach(2);
    // Nobody was told that the record is committed, so nobody sees it.
    assert_eq!(cluster.mark(), 1);
    for gate in &cluster.gates {
        assert_eq!(gate.values(), ["v0"], "{}", cluster.plane);
    }
    let resent = cluster.produce(1, 1).unwrap();
    assert!(resent.outcomes[0].duplicate);
    assert_eq!(resent.committed_next_offset, 2);
}

/// A producer starts over while the end of the leader's log has no quorum, and
/// for as long as that lasts. What lies below the mark was acknowledged before.
fn a_producer_that_starts_over_is_answered_while_a_later_write_has_no_quorum(plane: (bool, bool)) {
    let cluster = Cluster::new(plane);
    for sequence in 0..4 {
        cluster.write_everywhere(sequence);
    }
    cluster.views.iter().for_each(|view| view.suspend(EPOCH));
    cluster.no_quorum(cluster.produce(4, 2));
    assert_eq!((cluster.leader.local_offsets().1, cluster.mark()), (6, 4));

    for (sequence, count) in [(0, 2), (2, 2), (0, 4)] {
        let resent = cluster.produce(sequence, count).unwrap_or_else(|refused| {
            panic!("{}: {sequence} was refused: {refused:?}", cluster.plane)
        });
        // Not where the log ends: what lies above the mark is not promised.
        assert_eq!(resent.committed_next_offset, 4);
        for (outcome, offset) in resent.outcomes.iter().zip(sequence..) {
            assert!(outcome.duplicate);
            assert_eq!(outcome.offset, offset);
        }
    }
    // One that is only partly below the mark, and one wholly above it.
    cluster.no_quorum(cluster.produce(3, 2));
    cluster.no_quorum(cluster.produce(4, 2));
    assert_eq!((cluster.leader.local_offsets().1, cluster.mark()), (6, 4));

    cluster.views.iter().for_each(|view| view.set(EPOCH));
    let mut answer = cluster.produce(3, 2);
    assert!(
        within(PATIENCE, || {
            answer = cluster.produce(3, 2);
            answer.is_ok()
        }),
        "{}: {answer:?}",
        cluster.plane
    );
    assert_eq!(answer.unwrap().committed_next_offset, 6);
    cluster.all_hold(6, "after the resend");
}

/// Safety: in one group with a new record, a resend from below the mark waits
/// for the group's quorum, and the new record is not acknowledged with it.
fn a_new_record_is_not_acknowledged_with_a_resend_from_below_the_mark(plane: (bool, bool)) {
    let group = GroupCommitConfig {
        max_delay: PATIENCE,
        max_records: 2,
        max_bytes: 64 * 1024,
        max_pending_requests: 8,
    };
    let cluster = Cluster::with(plane.0, plane.1, FlowControlConfig::default(), Some(group));
    cluster.produce(0, 2).unwrap();
    cluster.all_hold(2, "before the test's fault");
    cluster.views.iter().for_each(|view| view.suspend(EPOCH));
    let (resent, new) = std::thread::scope(|scope| {
        let resent = scope.spawn(|| cluster.produce(0, 1));
        let new = scope.spawn(|| cluster.send(OTHER_PRODUCER, 0, 1));
        (resent.join().unwrap(), new.join().unwrap())
    });
    cluster.no_quorum(resent);
    cluster.no_quorum(new);
    assert_eq!((cluster.leader.local_offsets().1, cluster.mark()), (3, 2));
}

/// A follower that goes on refusing is asked again, at a growing pause and over
/// the session it has.
fn a_follower_that_goes_on_refusing_is_not_asked_all_the_time(plane: (bool, bool)) {
    let cluster = Cluster::new(plane);
    cluster.write_everywhere(0);
    let gate = &cluster.gates[0];
    let (appends, sessions) = (gate.appends(), gate.sessions());
    gate.refuses.store(true, Ordering::SeqCst);
    let start = Instant::now();
    cluster.produce(1, 1).unwrap();
    assert!(
        within(PATIENCE, || gate.appends() >= appends + 3),
        "{}: it was asked {} times",
        cluster.plane,
        gate.appends() - appends
    );
    // The write itself, a second later, and two seconds after that.
    let took = start.elapsed();
    assert!(
        took >= Duration::from_secs(3),
        "{}: {took:?}",
        cluster.plane
    );
    assert_eq!(gate.sessions(), sessions, "{}", cluster.plane);
    assert_eq!(
        cluster.replicas.follower_connected(FOLLOWERS[0]),
        Some(true)
    );
    // The other follower was written to all the same. This one has refused it
    // too: taken after the last refusal it would end the session.
    let appends = gate.appends();
    cluster.produce(2, 1).unwrap();
    assert!(within(PATIENCE, || gate.appends() > appends));
    gate.refuses.store(false, Ordering::SeqCst);
    cluster.all_hold(3, "once it no longer refuses");
    cluster.only_the_buffers_are_charged(3);
    drop(cluster.replicas);
    drop(cluster.leader);
    let memory = &cluster.memory;
    assert!(
        within(PATIENCE, || memory.metrics().process_used_bytes() == 0),
        "{}: {} bytes stay charged",
        cluster.plane,
        memory.metrics().process_used_bytes()
    );
}

/// A follower is slow for a moment, and its full window and queue drop the end
/// of a burst. Nothing was refused.
fn a_follower_whose_window_was_full_gets_the_end_of_a_burst(plane: (bool, bool)) {
    const BURST: u64 = 12;
    let flow = FlowControlConfig {
        max_inflight_batches: 1,
        ack_timeout: Duration::from_secs(10),
        ..FlowControlConfig::default()
    };
    let cluster = Cluster::with(plane.0, plane.1, flow, None);
    cluster.write_everywhere(0);
    let slow = &cluster.gates[0];
    slow.hangs.store(true, Ordering::SeqCst);
    for sequence in 1..BURST {
        cluster.produce(sequence, 1).unwrap();
    }
    assert_eq!(slow.inner.next_offset(), 1);
    // The driver has looked at the last one too, and dropped it.
    std::thread::sleep(Duration::from_millis(300));
    slow.hangs.store(false, Ordering::SeqCst);
    cluster.all_hold(BURST, "after a burst that was too fast for one");
}

/// The memory budget of the process is full, so the write is queued for neither
/// follower, and nothing else tells their drivers of it.
fn a_write_that_no_budget_had_room_for_reaches_both_followers(plane: (bool, bool)) {
    let cluster = Cluster::new(plane);
    cluster.write_everywhere(0);
    cluster.only_the_buffers_are_charged(1);
    let full = cluster.fill_the_memory();
    cluster.no_quorum(cluster.produce(1, 1));
    // One record goes beside a budget that stays full.
    cluster.both_reach(2);
    assert_eq!(cluster.mark(), 1, "nobody was told that it is committed");
    drop(full);
    assert!(cluster.produce(1, 1).unwrap().outcomes[0].duplicate);
    cluster.all_hold(2, "after the resend");
}

/// The same with a follower whose log is longer than the leader's: what it holds
/// there is compared once the leader has written that far, and until then the
/// session has not compared all of it.
fn a_dropped_write_reaches_a_follower_whose_longer_log_is_not_compared_yet(plane: (bool, bool)) {
    let cluster = Cluster::new(plane);
    cluster.write_everywhere(0);
    let gate = &cluster.gates[0];
    for sequence in 0..3 {
        gate.inner
            .apply_append(&another_record(1 + sequence, sequence))
            .unwrap();
    }
    let sessions = gate.sessions();
    assert!(cluster.replicas.force_reconnect(FOLLOWERS[0]));
    assert!(within(PATIENCE, || gate.sessions() > sessions
        && cluster.replicas.follower_connected(FOLLOWERS[0])
            == Some(true)));
    assert_eq!(
        gate.inner.next_offset(),
        4,
        "nothing to compare it with yet"
    );
    let full = cluster.fill_the_memory();
    cluster.no_quorum(cluster.produce(1, 1));
    cluster.both_reach(2);
    drop(full);
    assert!(cluster.produce(1, 1).unwrap().outcomes[0].duplicate);
    cluster.all_hold(2, "after the resend");
}

/// A record the leader does not have, as from a leader before it.
fn another_record(offset: u64, sequence: u64) -> ReplicaAppendRequest {
    ReplicaAppendRequest {
        range: range(),
        fencing_epoch: EPOCH,
        leader_node_id: LEADER,
        expected_base_offset: offset,
        producer_id: OTHER_PRODUCER,
        producer_epoch: 1,
        first_sequence: sequence,
        records: vec![record(77)],
    }
}

/// Safety: while the follower refused, its log took another record at the
/// offset. That one is not counted as the leader's: it gives way, as it would
/// to any append of the leader, and the follower holds what was acknowledged.
fn another_record_at_the_offset_gives_way_to_the_acknowledged_one(plane: (bool, bool)) {
    let cluster = Cluster::new(plane);
    cluster.write_everywhere(0);
    let gate = &cluster.gates[0];
    let appends = gate.appends();
    gate.refuses.store(true, Ordering::SeqCst);
    cluster.produce(1, 1).unwrap();
    assert!(within(PATIENCE, || gate.appends() > appends));
    gate.inner.apply_append(&another_record(1, 0)).unwrap();
    assert_eq!(gate.inner.next_offset(), 2, "as long as the leader's log");
    assert_eq!(
        cluster.replicas.follower_durable_offset(FOLLOWERS[0]),
        Some(1),
        "{}: nothing the leader sent put it there",
        cluster.plane
    );
    gate.refuses.store(false, Ordering::SeqCst);
    cluster.all_hold(2, "on a quiet range");
}
