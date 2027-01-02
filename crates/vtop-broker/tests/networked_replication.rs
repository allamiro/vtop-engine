//! Networked pipelined quorum replication (#186).
//!
//! Covers persistent mTLS leader→follower streams, quorum acks with a slow
//! non-quorum replica, reconnect catch-up from the retransmission buffer,
//! and fencing still rejecting stale epochs under group commit.

use rcgen::{CertificateParams, DistinguishedName, DnType, KeyPair};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio::runtime::Runtime;
use uuid::Uuid;
use vtop_broker::fencing_epochs::{EpochStart, FencingEpochJournal};
use vtop_broker::group_commit::GroupCommitConfig;
use vtop_broker::memory_budget::{MemoryBudgetConfig, MemoryBudgetPool};
use vtop_broker::replication::{
    ClusterCommittedOffset, FlowControlConfig, InProcessFollower, LeaderLineage,
    NetworkFollowerConfig, NetworkedReplicaSet, ReplicaPeerHandler, ReplicaPeerServer, ReplicaSet,
    ReplicaTlsMaterial,
};
use vtop_broker::{LocalBroker, MetaFencingEpoch, ProducerEpochJournal};
use vtop_log::{
    ActiveSegment, KeyRange, RangeLineage, SegmentConfig, SegmentConfigV2, SegmentDescriptor,
    SegmentDescriptorV2,
};
use vtop_protocol::{
    CommittedHwmUpdate, Durability as WireDurability, ErrorCode, ErrorResponse, FetchRequest,
    Message, ProduceRecord, ProduceRequest, ProduceResponse, RangeIdentity, ReplicaAppendRequest,
    ReplicaAppendResponse, ReplicaStatusResponse, Role, WireFrame,
};

const LEADER: Uuid = Uuid::from_u128(0xA1);
const FOLLOWER_1: Uuid = Uuid::from_u128(0xA2);
const FOLLOWER_2: Uuid = Uuid::from_u128(0xA3);
const PRODUCER: Uuid = Uuid::from_u128(0xB1);
const FENCING_EPOCH: u64 = 18;

struct CertBundle {
    cert: CertificateDer<'static>,
    key: PrivateKeyDer<'static>,
}

fn cert_for_cn(cn: &str) -> CertBundle {
    let key = KeyPair::generate().unwrap();
    let mut params = CertificateParams::new(vec!["localhost".to_owned()]).unwrap();
    params.distinguished_name = DistinguishedName::new();
    params.distinguished_name.push(DnType::CommonName, cn);
    let cert = params.self_signed(&key).unwrap();
    CertBundle {
        cert: cert.der().clone(),
        key: PrivatePkcs8KeyDer::from(key.serialize_der()).into(),
    }
}

fn clone_private_key(key: &PrivateKeyDer<'static>) -> PrivateKeyDer<'static> {
    match key {
        PrivateKeyDer::Pkcs8(key) => {
            PrivatePkcs8KeyDer::from(key.secret_pkcs8_der().to_vec()).into()
        }
        PrivateKeyDer::Pkcs1(key) => {
            rustls::pki_types::PrivatePkcs1KeyDer::from(key.secret_pkcs1_der().to_vec()).into()
        }
        PrivateKeyDer::Sec1(key) => {
            rustls::pki_types::PrivateSec1KeyDer::from(key.secret_sec1_der().to_vec()).into()
        }
        _ => panic!("unsupported private key type"),
    }
}

fn material(identity: &CertBundle, peer_trust: &[&CertBundle]) -> ReplicaTlsMaterial {
    let mut trust_roots = rustls::RootCertStore::empty();
    for peer in peer_trust {
        trust_roots.add(peer.cert.clone()).unwrap();
    }
    ReplicaTlsMaterial {
        certificate_chain: vec![identity.cert.clone()],
        private_key: clone_private_key(&identity.key),
        trust_roots,
    }
}

fn range_identity() -> RangeIdentity {
    RangeIdentity {
        topic: "events.v1".to_owned(),
        topic_epoch: 1,
        range_id: Uuid::from_u128(0xC1),
        range_generation: 0,
    }
}

fn open_segment(dir: &TempDir, segment_id: u128, range: &RangeIdentity) -> ActiveSegment {
    let descriptor = SegmentDescriptor {
        segment_id: Uuid::from_u128(segment_id),
        topic: range.topic.clone(),
        topic_epoch: range.topic_epoch,
        lineage: RangeLineage {
            range_id: range.range_id,
            generation: range.range_generation,
            key_range: KeyRange::full(),
            parents: Vec::new(),
        },
        base_offset: 0,
    };
    ActiveSegment::create(
        dir.path().join("range.active"),
        descriptor,
        SegmentConfig::default(),
    )
    .unwrap()
}

/// The same range in the proof-carrying v2 format a data node creates: only
/// a v2 log keeps each record's producer identity, which re-sending it as a
/// replica append needs (#881).
fn open_segment_v2(dir: &TempDir, segment_id: u128, range: &RangeIdentity) -> ActiveSegment {
    let descriptor = SegmentDescriptorV2 {
        segment_id: Uuid::from_u128(segment_id),
        topic: range.topic.clone(),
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
        creation_fencing_epoch: FENCING_EPOCH,
    };
    ActiveSegment::create_v2(
        dir.path().join("range.active"),
        descriptor,
        SegmentConfigV2::default(),
    )
    .unwrap()
}

struct SlowFollower {
    inner: Arc<InProcessFollower>,
    delay: Duration,
    hold: Arc<AtomicBool>,
}

impl ReplicaPeerHandler for SlowFollower {
    fn node_id(&self) -> Uuid {
        self.inner.node_id()
    }

    fn apply_append(
        &self,
        peer: Option<Uuid>,
        request: &ReplicaAppendRequest,
    ) -> Result<ReplicaAppendResponse, (ErrorCode, String)> {
        self.block();
        self.inner.apply_append_sent_by(peer, request)
    }

    fn apply_append_batch(
        &self,
        peer: Option<Uuid>,
        requests: &[ReplicaAppendRequest],
    ) -> Result<ReplicaAppendResponse, (ErrorCode, String)> {
        self.block();
        self.inner.apply_append_batch_sent_by(peer, requests)
    }

    fn observe_hwm(
        &self,
        peer: Option<Uuid>,
        update: &CommittedHwmUpdate,
    ) -> Result<(), (ErrorCode, String)> {
        self.inner.observe_hwm_sent_by(peer, update)
    }

    fn status(&self, range: &RangeIdentity) -> Result<ReplicaStatusResponse, (ErrorCode, String)> {
        self.inner.status(range)
    }

    fn fence(
        &self,
        peer: Option<Uuid>,
        range: &RangeIdentity,
        fencing_epoch: u64,
        leader_epoch_starts: &[EpochStart],
    ) -> Result<vtop_protocol::ReplicaFenceResponse, (ErrorCode, String)> {
        ReplicaPeerHandler::fence(
            self.inner.as_ref(),
            peer,
            range,
            fencing_epoch,
            leader_epoch_starts,
        )
    }
}

/// A follower that stores nothing: `Fenced` is its answer to every append.
#[derive(Default)]
struct Fencing {
    on: AtomicBool,
    /// Appends that have come in.
    appends: AtomicU64,
    /// The answer waits for as long as this is set.
    no_answer: AtomicBool,
    /// Requests refused because the follower is `down`, but for marks: a
    /// refused mark is not answered, so it ends no session.
    turned_away: AtomicU64,
}

/// Follower 1 behind a gate: while `down`, it refuses appends and
/// high-water marks as an overloaded replica would, but still answers the
/// reconnect status probe (#616 review). That pins the order a real
/// reconnect produces: the status probe prunes the leader's buffer BEFORE
/// the replica sees the new leader's mark. It refuses the session fence
/// while down too (#641): a replica that is down is fenced by nobody.
///
/// `lose_ack`, when set, makes the next append that follower 1 applies
/// answer with a refusal instead of its ack, once: the follower holds the
/// records durably and the leader never hears so, as when a connection drops
/// between the append and its response (review of #957).
///
/// `fencing`, while its flag is set, answers every append `Fenced` and counts
/// it, with fences and status probes still answered: a follower whose producer
/// epochs are ahead of the records it is missing.
struct GatedFollower {
    inner: Arc<InProcessFollower>,
    down: Arc<AtomicBool>,
    lose_ack: Arc<AtomicBool>,
    fencing: Arc<Fencing>,
}

impl GatedFollower {
    fn refuse(&self) -> Result<(), (ErrorCode, String)> {
        if self.down.load(Ordering::SeqCst) {
            return Err((ErrorCode::Overloaded, "gated down by the test".to_owned()));
        }
        Ok(())
    }

    /// [`Self::refuse`] for a request whose refusal ends the session.
    fn turn_away(&self) -> Result<(), (ErrorCode, String)> {
        let refused = self.refuse();
        if refused.is_err() {
            self.fencing.turned_away.fetch_add(1, Ordering::SeqCst);
        }
        refused
    }

    fn refuse_append(&self) -> Result<(), (ErrorCode, String)> {
        self.turn_away()?;
        if self.fencing.on.load(Ordering::SeqCst) {
            self.fencing.appends.fetch_add(1, Ordering::SeqCst);
            while self.fencing.no_answer.load(Ordering::SeqCst) {
                std::thread::sleep(Duration::from_millis(5));
            }
            return Err((ErrorCode::Fenced, "fenced by the test".to_owned()));
        }
        Ok(())
    }

    fn answer(
        &self,
        applied: Result<ReplicaAppendResponse, (ErrorCode, String)>,
    ) -> Result<ReplicaAppendResponse, (ErrorCode, String)> {
        if applied.is_ok() && self.lose_ack.swap(false, Ordering::SeqCst) {
            return Err((
                ErrorCode::Overloaded,
                "applied, and the ack lost by the test".to_owned(),
            ));
        }
        applied
    }
}

impl ReplicaPeerHandler for GatedFollower {
    fn node_id(&self) -> Uuid {
        self.inner.node_id()
    }

    fn apply_append(
        &self,
        peer: Option<Uuid>,
        request: &ReplicaAppendRequest,
    ) -> Result<ReplicaAppendResponse, (ErrorCode, String)> {
        self.refuse_append()?;
        self.answer(self.inner.apply_append_sent_by(peer, request))
    }

    fn apply_append_batch(
        &self,
        peer: Option<Uuid>,
        requests: &[ReplicaAppendRequest],
    ) -> Result<ReplicaAppendResponse, (ErrorCode, String)> {
        self.refuse_append()?;
        self.answer(self.inner.apply_append_batch_sent_by(peer, requests))
    }

    fn observe_hwm(
        &self,
        peer: Option<Uuid>,
        update: &CommittedHwmUpdate,
    ) -> Result<(), (ErrorCode, String)> {
        self.refuse()?;
        self.inner.observe_hwm_sent_by(peer, update)
    }

    fn status(&self, range: &RangeIdentity) -> Result<ReplicaStatusResponse, (ErrorCode, String)> {
        self.inner.status(range)
    }

    fn fence(
        &self,
        peer: Option<Uuid>,
        range: &RangeIdentity,
        fencing_epoch: u64,
        leader_epoch_starts: &[EpochStart],
    ) -> Result<vtop_protocol::ReplicaFenceResponse, (ErrorCode, String)> {
        self.turn_away()?;
        ReplicaPeerHandler::fence(
            self.inner.as_ref(),
            peer,
            range,
            fencing_epoch,
            leader_epoch_starts,
        )
    }
}

impl SlowFollower {
    fn block(&self) {
        if self.hold.load(Ordering::SeqCst) {
            // Apply runs on the replica peer server's Tokio worker. A plain
            // thread::sleep would pin that worker and can starve the fast
            // follower on small test runtimes (CI).
            tokio::task::block_in_place(|| std::thread::sleep(self.delay));
        }
    }
}

struct NetworkHarness {
    _runtime: Runtime,
    /// Keep peer accept loops alive for the harness lifetime.
    _server_abort: Vec<tokio::task::AbortHandle>,
    range: RangeIdentity,
    meta: MetaFencingEpoch,
    leader: Arc<LocalBroker>,
    followers: Vec<Arc<InProcessFollower>>,
    replica_set: Arc<NetworkedReplicaSet>,
    cluster_committed: ClusterCommittedOffset,
    /// Kept so a test can stand up another leader against the same
    /// followers.
    follower_configs: Vec<NetworkFollowerConfig>,
    leader_cert: CertBundle,
    follower_certs: Vec<CertBundle>,
    /// Follower 1's [`GatedFollower::lose_ack`]; only a gated harness reads it.
    follower1_lose_ack: Arc<AtomicBool>,
    /// Follower 1's [`GatedFollower::fencing`]; only a gated harness reads it.
    follower1_fencing: Arc<Fencing>,
    /// Dropped last: a follower writes to its directory until the runtime has
    /// ended, and reports the write that fails.
    _dirs: Vec<TempDir>,
}

fn spawn_follower_server(
    runtime: &Runtime,
    material: ReplicaTlsMaterial,
    node_id: Uuid,
    handler: Arc<dyn ReplicaPeerHandler>,
) -> (SocketAddr, tokio::task::AbortHandle) {
    runtime.block_on(async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = ReplicaPeerServer::new(material, node_id, handler).unwrap();
        // Held for the runtime's lifetime: dropping the sender would stop
        // the server mid-test (#280).
        let (_shutdown, shutdown_rx) = tokio::sync::oneshot::channel();
        let handle = tokio::spawn(async move {
            let _shutdown = _shutdown;
            let _ = server.serve(listener, shutdown_rx).await;
        });
        (addr, handle.abort_handle())
    })
}

/// A follower whose disk can be put in place of another one.
struct Replaceable(std::sync::Mutex<Arc<InProcessFollower>>);

impl Replaceable {
    fn now(&self) -> Arc<InProcessFollower> {
        Arc::clone(&self.0.lock().unwrap())
    }
}

impl ReplicaPeerHandler for Replaceable {
    fn node_id(&self) -> Uuid {
        self.now().node_id()
    }

    fn apply_append(
        &self,
        peer: Option<Uuid>,
        request: &ReplicaAppendRequest,
    ) -> Result<ReplicaAppendResponse, (ErrorCode, String)> {
        self.now().apply_append_sent_by(peer, request)
    }

    fn apply_append_batch(
        &self,
        peer: Option<Uuid>,
        requests: &[ReplicaAppendRequest],
    ) -> Result<ReplicaAppendResponse, (ErrorCode, String)> {
        self.now().apply_append_batch_sent_by(peer, requests)
    }

    fn observe_hwm(
        &self,
        peer: Option<Uuid>,
        update: &CommittedHwmUpdate,
    ) -> Result<(), (ErrorCode, String)> {
        self.now().observe_hwm_sent_by(peer, update)
    }

    fn status(&self, range: &RangeIdentity) -> Result<ReplicaStatusResponse, (ErrorCode, String)> {
        self.now().status(range)
    }

    fn fence(
        &self,
        peer: Option<Uuid>,
        range: &RangeIdentity,
        fencing_epoch: u64,
        leader_epoch_starts: &[EpochStart],
    ) -> Result<vtop_protocol::ReplicaFenceResponse, (ErrorCode, String)> {
        ReplicaPeerHandler::fence(
            self.now().as_ref(),
            peer,
            range,
            fencing_epoch,
            leader_epoch_starts,
        )
    }
}

/// How the leader is told where its followers are.
///
/// The difference is the whole of #367. `Resolved` hands it the address the
/// harness just bound — the shape every test used before, and the shape a
/// static deployment has. `ByName` hands it a NAME plus a deliberately wrong
/// cached address, which is what a leader holds after a follower's pod has
/// been replaced: the name still points somewhere real, the address it was
/// resolved to once does not.
#[derive(Clone, Copy, PartialEq)]
enum FollowerAddressing {
    Resolved,
    ByName,
}

fn harness_with(
    flow: FlowControlConfig,
    group_commit: Option<GroupCommitConfig>,
    slow_follower2: Option<(Duration, Arc<AtomicBool>)>,
    memory: Option<Arc<MemoryBudgetPool>>,
    followers_by_name: FollowerAddressing,
) -> NetworkHarness {
    harness_with_gate(
        flow,
        group_commit,
        slow_follower2,
        memory,
        followers_by_name,
        None,
    )
}

fn harness_with_gate(
    flow: FlowControlConfig,
    group_commit: Option<GroupCommitConfig>,
    slow_follower2: Option<(Duration, Arc<AtomicBool>)>,
    memory: Option<Arc<MemoryBudgetPool>>,
    followers_by_name: FollowerAddressing,
    gate_follower1: Option<Arc<AtomicBool>>,
) -> NetworkHarness {
    harness_at(
        FENCING_EPOCH,
        flow,
        group_commit,
        slow_follower2,
        memory,
        followers_by_name,
        gate_follower1,
    )
}

/// The harness with every replica statically at `epoch`.
fn harness_at(
    epoch: u64,
    flow: FlowControlConfig,
    group_commit: Option<GroupCommitConfig>,
    slow_follower2: Option<(Duration, Arc<AtomicBool>)>,
    memory: Option<Arc<MemoryBudgetPool>>,
    followers_by_name: FollowerAddressing,
    gate_follower1: Option<Arc<AtomicBool>>,
) -> NetworkHarness {
    harness_in_format(
        epoch,
        flow,
        group_commit,
        slow_follower2,
        memory,
        followers_by_name,
        gate_follower1,
        false,
        None,
    )
}

/// [`harness_at`], with every replica's log in the v2 format when `v2`, and
/// with `followers_view` as the followers' view of the lease, where the other
/// harnesses give them the leader's.
#[allow(clippy::too_many_arguments)]
fn harness_in_format(
    epoch: u64,
    flow: FlowControlConfig,
    group_commit: Option<GroupCommitConfig>,
    slow_follower2: Option<(Duration, Arc<AtomicBool>)>,
    memory: Option<Arc<MemoryBudgetPool>>,
    followers_by_name: FollowerAddressing,
    gate_follower1: Option<Arc<AtomicBool>>,
    v2: bool,
    followers_view: Option<MetaFencingEpoch>,
) -> NetworkHarness {
    harness_below(
        &std::env::temp_dir(),
        epoch,
        flow,
        group_commit,
        slow_follower2,
        memory,
        followers_by_name,
        gate_follower1,
        v2,
        followers_view,
    )
}

/// [`harness_in_format`], with every replica's files below `root`.
#[allow(clippy::too_many_arguments)]
fn harness_below(
    root: &std::path::Path,
    epoch: u64,
    flow: FlowControlConfig,
    group_commit: Option<GroupCommitConfig>,
    slow_follower2: Option<(Duration, Arc<AtomicBool>)>,
    memory: Option<Arc<MemoryBudgetPool>>,
    followers_by_name: FollowerAddressing,
    gate_follower1: Option<Arc<AtomicBool>>,
    v2: bool,
    followers_view: Option<MetaFencingEpoch>,
) -> NetworkHarness {
    let open = if v2 { open_segment_v2 } else { open_segment };
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .unwrap();

    let range = range_identity();
    let meta = MetaFencingEpoch::new(epoch);
    let followers_view = followers_view.unwrap_or_else(|| meta.clone());
    let cluster_committed = ClusterCommittedOffset::new(0);

    let leader_cert = cert_for_cn(&LEADER.to_string());
    let f1_cert = cert_for_cn(&FOLLOWER_1.to_string());
    let f2_cert = cert_for_cn(&FOLLOWER_2.to_string());

    let leader_dir = tempfile::tempdir_in(root).unwrap();
    let leader_segment = open(&leader_dir, 0xD1, &range);
    let leader_epochs = ProducerEpochJournal::open(leader_dir.path().join("epochs")).unwrap();

    let mut dirs = vec![leader_dir];
    let mut followers = Vec::new();
    let mut server_abort = Vec::new();
    let mut follower_configs = Vec::new();
    let follower1_lose_ack = Arc::new(AtomicBool::new(false));
    let follower1_fencing = Arc::new(Fencing::default());

    for (index, (node_id, cert)) in [(FOLLOWER_1, &f1_cert), (FOLLOWER_2, &f2_cert)]
        .into_iter()
        .enumerate()
    {
        let dir = tempfile::tempdir_in(root).unwrap();
        let segment = open(&dir, 0xE1 + index as u128, &range);
        let epochs = ProducerEpochJournal::open(dir.path().join("epochs")).unwrap();
        let follower = Arc::new(
            InProcessFollower::new(
                node_id,
                segment,
                epochs,
                range.clone(),
                epoch,
                followers_view.clone(),
                ClusterCommittedOffset::new(0),
            )
            .unwrap(),
        );
        let handler: Arc<dyn ReplicaPeerHandler> = if index == 1 {
            if let Some((delay, hold)) = slow_follower2.clone() {
                Arc::new(SlowFollower {
                    inner: Arc::clone(&follower),
                    delay,
                    hold,
                })
            } else {
                Arc::clone(&follower) as Arc<dyn ReplicaPeerHandler>
            }
        } else if let Some(down) = gate_follower1.clone() {
            Arc::new(GatedFollower {
                inner: Arc::clone(&follower),
                down,
                lose_ack: Arc::clone(&follower1_lose_ack),
                fencing: Arc::clone(&follower1_fencing),
            })
        } else {
            Arc::clone(&follower) as Arc<dyn ReplicaPeerHandler>
        };
        let server_material = material(cert, &[&leader_cert]);
        let (addr, abort) = spawn_follower_server(&runtime, server_material, node_id, handler);
        follower_configs.push(match followers_by_name {
            // The harness knows the address it just bound; there is no name to
            // look up again, and pinning it here keeps these tests measuring
            // replication rather than the host's resolver.
            FollowerAddressing::Resolved => NetworkFollowerConfig {
                node_id,
                addr,
                host: None,
                server_name: "localhost".to_owned(),
            },
            // A name that is right and a cached address that is wrong. The
            // address is the unroutable placeholder a node carries for a peer
            // whose name had not resolved at startup, so nothing here can
            // succeed by accident: connecting to it fails immediately, and the
            // only way to the follower is through the name.
            FollowerAddressing::ByName => NetworkFollowerConfig {
                node_id,
                addr: SocketAddr::from(([0, 0, 0, 0], 0)),
                host: Some(format!("127.0.0.1:{}", addr.port())),
                server_name: "localhost".to_owned(),
            },
        });
        server_abort.push(abort);
        followers.push(follower);
        dirs.push(dir);
    }

    let leader_tls = material(&leader_cert, &[&f1_cert, &f2_cert]);
    let replica_set = Arc::new(
        NetworkedReplicaSet::start_on_handle_with_memory(
            runtime.handle().clone(),
            follower_configs.clone(),
            leader_tls,
            flow,
            memory,
        )
        .unwrap(),
    );

    // Wait until both follower streams are live before producing.
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while std::time::Instant::now() < deadline {
        let ready = [FOLLOWER_1, FOLLOWER_2]
            .iter()
            .all(|node| replica_set.follower_connected(*node) == Some(true));
        if ready {
            break;
        }
        std::thread::sleep(Duration::from_millis(20));
    }

    let mut leader = LocalBroker::with_replication(
        leader_segment,
        leader_epochs,
        range.clone(),
        epoch,
        meta.clone(),
        LEADER,
        Some(cluster_committed.clone()),
        Some(replica_set.clone() as Arc<dyn ReplicaSet>),
    )
    .unwrap();
    if let Some(config) = group_commit {
        leader = leader.with_group_commit(config).unwrap();
    }
    // As `data_node` wires a leader (#641): every follower session opens
    // with this leader's fence. The sessions opened above carried none, so
    // they are dropped and come back fenced before anything is produced.
    let leader = Arc::new(leader);
    assert!(
        replica_set.reconcile_followers_against(
            Arc::downgrade(&leader) as std::sync::Weak<dyn LeaderLineage>
        )
    );
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while std::time::Instant::now() < deadline {
        let ready = [FOLLOWER_1, FOLLOWER_2]
            .iter()
            .all(|node| replica_set.follower_connected(*node) == Some(true));
        if ready {
            break;
        }
        std::thread::sleep(Duration::from_millis(20));
    }

    NetworkHarness {
        _dirs: dirs,
        _runtime: runtime,
        _server_abort: server_abort,
        range,
        meta,
        leader,
        followers,
        replica_set,
        cluster_committed,
        follower_configs,
        leader_cert,
        follower_certs: vec![f1_cert, f2_cert],
        follower1_lose_ack,
        follower1_fencing,
    }
}

fn harness() -> NetworkHarness {
    harness_with(
        FlowControlConfig::default(),
        None,
        None,
        None,
        FollowerAddressing::Resolved,
    )
}

fn produce_frame(
    range: RangeIdentity,
    sequence: u64,
    request_id: u64,
    durability: WireDurability,
) -> WireFrame {
    WireFrame {
        request_id,
        stream_id: 1,
        message: Message::ProduceRequest(ProduceRequest {
            range,
            fencing_epoch: FENCING_EPOCH,
            producer_id: PRODUCER,
            producer_epoch: 1,
            first_sequence: sequence,
            durability,
            records: vec![ProduceRecord {
                timestamp_millis: 1_000,
                key: b"k".to_vec(),
                value: format!("v{sequence}").into_bytes(),
            }],
        }),
    }
}

fn produce_ok(broker: &LocalBroker, range: RangeIdentity, sequence: u64) -> ProduceResponse {
    let response = broker.handle(
        Role::Producer,
        produce_frame(range, sequence, sequence + 1, WireDurability::Quorum),
    );
    match response.message {
        Message::ProduceResponse(value) => value,
        Message::Error(ErrorResponse { code, message, .. }) => {
            panic!("produce failed: {code:?}: {message}")
        }
        other => panic!("unexpected response: {other:?}"),
    }
}

/// Poll until `condition` holds or `deadline` elapses.
///
/// The alternative — a fixed settling sleep — is what flaked once under a
/// full-workspace parallel run (#273): a pause that is generous when this
/// file runs alone is a race when every test binary competes for CPU. A
/// deadline turns scheduler jitter into waiting; the caller's assert still
/// fails loudly, with current state, if the condition never holds.
fn await_within(deadline: Duration, mut condition: impl FnMut() -> bool) -> bool {
    let end = std::time::Instant::now() + deadline;
    loop {
        if condition() {
            return true;
        }
        if std::time::Instant::now() >= end {
            return false;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}

#[test]
fn networked_quorum_acks_and_propagates_hwm() {
    // This test asserts the happy-path PROPAGATION property, not timing, so
    // it owns a generous ack timeout: the 2s default was the other half of
    // the #273 flake surface — under full-workspace load a quorum ack that
    // normally lands in milliseconds can graze a tight deadline. Tests that
    // assert timing behaviour set their own budgets.
    let h = harness_with(
        FlowControlConfig {
            ack_timeout: Duration::from_secs(10),
            ..FlowControlConfig::default()
        },
        None,
        None,
        None,
        FollowerAddressing::Resolved,
    );
    let first = produce_ok(&h.leader, h.range.clone(), 0);
    assert_eq!(first.outcomes[0].offset, 0);
    assert_eq!(first.committed_next_offset, 1);
    assert_eq!(h.cluster_committed.get(), 1);

    // HWM propagation rides the async streams; wait for it with a deadline
    // rather than assuming a settling time (#273).
    assert!(
        await_within(Duration::from_secs(5), || {
            h.followers[0].cluster_committed().get() == 1
                && h.followers[1].cluster_committed().get() == 1
                && h.replica_set.follower_durable_offset(FOLLOWER_1) == Some(1)
                && h.replica_set.follower_durable_offset(FOLLOWER_2) == Some(1)
        }),
        "HWM did not propagate to both followers within 5s: \
         follower0_hwm={} follower1_hwm={} durable1={:?} durable2={:?}",
        h.followers[0].cluster_committed().get(),
        h.followers[1].cluster_committed().get(),
        h.replica_set.follower_durable_offset(FOLLOWER_1),
        h.replica_set.follower_durable_offset(FOLLOWER_2),
    );
}

/// One batch after another, as one producer sends them. The leader writes the
/// committed mark, which no follower answers, right before the next batch;
/// without TCP_NODELAY the kernel held the batch until the follower's delayed
/// acknowledgement of the mark, 40 ms on Linux, so most batches took that
/// long. With it a batch takes a few milliseconds.
///
/// Every batch also waits for fsyncs, and one other program that keeps the
/// disk busy made those alone take longer than the limit. So the replicas'
/// files are in memory here, and without a place for them there the test is
/// skipped. A machine can be busy otherwise, so one attempt under the limit
/// is enough. A machine short of CPU can also hide the wait, and the test then
/// passes without the option; every_stream_sends_at_once.rs reads the source
/// and does not depend on the time.
#[cfg(target_os = "linux")]
#[test]
fn a_batch_after_a_committed_mark_does_not_wait_for_a_delayed_ack() {
    const LIMIT: Duration = Duration::from_millis(30);
    let in_memory = std::path::Path::new("/dev/shm");
    if let Err(error) = tempfile::tempdir_in(in_memory) {
        // Not `eprintln!`, which a passing test's captured output swallows.
        let _ = std::io::Write::write_all(
            &mut std::io::stderr(),
            format!(
                "SKIPPED a_batch_after_a_committed_mark_does_not_wait_for_a_delayed_ack: it needs \
                 {} for its files, and cannot write there: {error}\n",
                in_memory.display()
            )
            .as_bytes(),
        );
        return;
    }
    let mut medians = Vec::new();
    for _ in 0..3 {
        let h = harness_below(
            in_memory,
            FENCING_EPOCH,
            FlowControlConfig {
                ack_timeout: Duration::from_secs(10),
                ..FlowControlConfig::default()
            },
            None,
            None,
            None,
            FollowerAddressing::Resolved,
            None,
            false,
            None,
        );
        let mut took: Vec<Duration> = (0..60)
            .map(|sequence| {
                let sent = std::time::Instant::now();
                produce_ok(&h.leader, h.range.clone(), sequence);
                sent.elapsed()
            })
            .collect();
        took.sort();
        medians.push(took[took.len() / 2]);
        println!("60 quorum produces one at a time, medians so far: {medians:?}");
        if medians.last().is_some_and(|median| *median < LIMIT) {
            return;
        }
    }
    panic!(
        "the median of 60 quorum produces is {medians:?} in three attempts, never under {LIMIT:?}. \
         Around 40 ms each time: the batches wait for a delayed acknowledgement, because a stream \
         of the replica plane lacks TCP_NODELAY. Otherwise this machine may be too busy; its disk \
         is not the cause, the replicas' files are in memory"
    );
}

/// Review of #957: follower 1 applies an append durably and its ack never
/// reaches the leader. The session resyncs, and the reconnect status probe
/// finds the round covered by the follower's durable offset. It used to
/// prune the round there, and the log catch-up, starting at that offset,
/// found nothing to send, so nothing ever acked the round as this leader's:
/// the follower's mark stayed capped below it (#599) for as long as the
/// range stayed quiet. The round is resent instead, acked as a retry, and
/// the mark follows with no further write.
#[test]
fn a_follower_whose_ack_was_lost_gets_the_mark_on_a_quiet_range() {
    let flow = FlowControlConfig {
        reconnect_backoff: Duration::from_millis(20),
        ack_timeout: Duration::from_secs(10),
        ..FlowControlConfig::default()
    };
    let down = Arc::new(AtomicBool::new(false));
    let h = harness_with_gate(
        flow,
        None,
        None,
        None,
        FollowerAddressing::Resolved,
        Some(down),
    );
    let _ = produce_ok(&h.leader, h.range.clone(), 0);
    assert!(
        await_within(Duration::from_secs(5), || {
            h.followers[0].cluster_committed().get() == 1
        }),
        "follower 1 never took the first mark: {}",
        h.followers[0].cluster_committed().get()
    );

    h.follower1_lose_ack.store(true, Ordering::SeqCst);
    let second = produce_ok(&h.leader, h.range.clone(), 1);
    assert_eq!(second.committed_next_offset, 2);
    assert!(
        await_within(Duration::from_secs(5), || {
            !h.follower1_lose_ack.load(Ordering::SeqCst)
        }),
        "follower 1 never applied the second append"
    );
    // No further write: the range is quiet from here.
    assert!(
        await_within(Duration::from_secs(10), || {
            h.followers[0].cluster_committed().get() == 2
        }),
        "follower 1 holds the second record durably but its mark stayed at {} on a quiet \
         range: the round whose ack was lost was pruned on reconnect, never acked as this \
         leader's, and the mark stayed capped below it (leader mark {})",
        h.followers[0].cluster_committed().get(),
        h.cluster_committed.get()
    );
}

#[test]
fn slow_non_quorum_follower_does_not_block_producer() {
    let hold = Arc::new(AtomicBool::new(true));
    let flow = FlowControlConfig {
        // Generous enough for CI TLS/setup jitter on the fast follower, but
        // far below the slow follower's artificial delay.
        ack_timeout: Duration::from_millis(750),
        ..FlowControlConfig::default()
    };
    let h = harness_with(
        flow,
        None,
        Some((Duration::from_secs(5), Arc::clone(&hold))),
        None,
        FollowerAddressing::Resolved,
    );

    let started = std::time::Instant::now();
    let first = produce_ok(&h.leader, h.range.clone(), 0);
    let elapsed = started.elapsed();
    assert_eq!(first.committed_next_offset, 1);
    // Quorum is leader + follower1; follower2 is held. Must not wait for the
    // full artificial delay.
    assert!(
        elapsed < Duration::from_secs(3),
        "slow follower blocked produce for {elapsed:?}"
    );
    hold.store(false, Ordering::SeqCst);
}

/// A follower that hangs with its stream open is not counted as connected for
/// ever: the session is closed after a silence, and the next one brings the
/// follower what it missed once it answers again.
#[test]
fn a_stream_that_no_longer_answers_is_closed_and_opened_again() {
    let hold = Arc::new(AtomicBool::new(true));
    let flow = FlowControlConfig {
        ack_timeout: Duration::from_millis(500),
        reconnect_backoff: Duration::from_millis(500),
        ..FlowControlConfig::default()
    };
    let hangs = Duration::from_secs(8);
    let h = harness_with(
        flow,
        None,
        Some((hangs, Arc::clone(&hold))),
        None,
        FollowerAddressing::Resolved,
    );
    let connected = || h.replica_set.follower_connected(FOLLOWER_2) == Some(true);
    assert!(await_within(Duration::from_secs(10), connected));
    let first = produce_ok(&h.leader, h.range.clone(), 0);
    assert_eq!(first.committed_next_offset, 1);
    assert!(
        await_within(hangs * 3 / 4, || {
            h.replica_set.follower_connected(FOLLOWER_2) == Some(false)
        }),
        "a follower that has answered nothing still counts as connected"
    );
    // The healthy one kept its stream, and the range its quorum.
    assert_eq!(h.replica_set.follower_connected(FOLLOWER_1), Some(true));
    hold.store(false, Ordering::SeqCst);
    let second = produce_ok(&h.leader, h.range.clone(), 1);
    assert_eq!(second.committed_next_offset, 2);
    assert!(
        await_within(hangs * 2, || h.followers[1].local_committed_offset() == 2),
        "the follower has {} of 2 records",
        h.followers[1].local_committed_offset()
    );
}

#[test]
fn quorum_loss_stops_durable_acknowledgements() {
    let h = harness();
    let _ = produce_ok(&h.leader, h.range.clone(), 0);

    h.followers[0].set_online(false);
    h.followers[1].set_online(false);

    let response = h.leader.handle(
        Role::Producer,
        produce_frame(h.range.clone(), 1, 2, WireDurability::Quorum),
    );
    match response.message {
        Message::Error(ErrorResponse {
            code: ErrorCode::Overloaded,
            ..
        }) => {}
        other => panic!("expected Overloaded on quorum loss, got {other:?}"),
    }
    assert_eq!(h.cluster_committed.get(), 1);
}

#[test]
fn reconnect_catch_up_from_retransmission_buffer() {
    let flow = FlowControlConfig {
        reconnect_backoff: Duration::from_millis(20),
        ack_timeout: Duration::from_millis(500),
        ..FlowControlConfig::default()
    };
    let h = harness_with(flow, None, None, None, FollowerAddressing::Resolved);
    let _ = produce_ok(&h.leader, h.range.clone(), 0);
    assert_eq!(h.cluster_committed.get(), 1);

    assert!(h.replica_set.force_reconnect(FOLLOWER_1));

    let deadline = std::time::Instant::now() + Duration::from_secs(3);
    while std::time::Instant::now() < deadline
        && h.replica_set.follower_connected(FOLLOWER_1) != Some(false)
    {
        std::thread::sleep(Duration::from_millis(10));
    }
    while std::time::Instant::now() < deadline
        && h.replica_set.follower_connected(FOLLOWER_1) != Some(true)
    {
        std::thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(h.replica_set.follower_connected(FOLLOWER_1), Some(true));
    std::thread::sleep(Duration::from_millis(50));

    let second = produce_ok(&h.leader, h.range.clone(), 1);
    assert_eq!(second.committed_next_offset, 2);

    // Follower1 may ack after the quorum wait returns (reconnect/catch-up).
    let deadline = std::time::Instant::now() + Duration::from_secs(3);
    while std::time::Instant::now() < deadline && h.followers[0].local_committed_offset() < 2 {
        std::thread::sleep(Duration::from_millis(20));
    }
    assert_eq!(
        h.followers[0].local_committed_offset(),
        2,
        "follower1 should catch up after reconnect"
    );
}

#[test]
fn fencing_still_works_with_networked_group_commit() {
    let h = harness_with(
        FlowControlConfig::default(),
        Some(GroupCommitConfig {
            max_delay: Duration::from_millis(20),
            max_records: 8,
            max_bytes: 64 * 1024,
            max_pending_requests: 8,
        }),
        None,
        None,
        FollowerAddressing::Resolved,
    );

    let _ = produce_ok(&h.leader, h.range.clone(), 0);
    h.meta.set(FENCING_EPOCH + 1);

    let response = h.leader.handle(
        Role::Producer,
        produce_frame(h.range.clone(), 1, 2, WireDurability::Quorum),
    );
    match response.message {
        Message::Error(ErrorResponse {
            code: ErrorCode::Fenced,
            ..
        }) => {}
        other => panic!("expected Fenced after lease steal, got {other:?}"),
    }
    assert_eq!(h.cluster_committed.get(), 1);
}

/// #752, E3, over the real replica plane: concurrent producers on one range
/// with group commit on. A group's local append runs while the previous
/// group replicates, and the replica rounds still reach each follower's
/// driver one at a time, in offset order. Had two rounds reached a follower
/// out of order, its base-offset check would refuse the later one and the
/// session would resynchronise, and with both followers refusing, the
/// produce would come back `Overloaded`: every request here must be
/// acknowledged, the mark must cover them all, and both followers must end
/// with the leader's whole log.
#[test]
fn concurrent_producers_with_overlapped_groups_replicate_in_order() {
    const PRODUCERS: u128 = 6;
    const REQUESTS: u64 = 5;
    let h = harness_with(
        FlowControlConfig {
            ack_timeout: Duration::from_secs(10),
            ..FlowControlConfig::default()
        },
        Some(GroupCommitConfig {
            max_delay: Duration::ZERO,
            max_records: 4,
            max_bytes: 64 * 1024,
            max_pending_requests: 64,
        }),
        None,
        None,
        FollowerAddressing::Resolved,
    );
    // The harness waits for both follower sessions but does not insist on
    // them. A request sent before a session is up misses its quorum for that
    // reason alone, which this test would mistake for a pair of rounds
    // reaching a follower out of order, so it starts only once both are up.
    // No produce is retried: a quorum miss from then on fails the test.
    for node in [FOLLOWER_1, FOLLOWER_2] {
        assert!(
            await_within(Duration::from_secs(10), || {
                h.replica_set.follower_connected(node) == Some(true)
            }),
            "follower {node} had no live session 10 s after the harness started"
        );
    }
    let threads: Vec<_> = (0..PRODUCERS)
        .map(|producer| {
            let leader = Arc::clone(&h.leader);
            let range = h.range.clone();
            std::thread::spawn(move || {
                for sequence in 0..REQUESTS {
                    let frame = WireFrame {
                        request_id: sequence + 1,
                        stream_id: 1,
                        message: Message::ProduceRequest(ProduceRequest {
                            range: range.clone(),
                            fencing_epoch: FENCING_EPOCH,
                            producer_id: Uuid::from_u128(0xC0 + producer),
                            producer_epoch: 1,
                            first_sequence: sequence,
                            durability: WireDurability::Quorum,
                            records: vec![ProduceRecord {
                                timestamp_millis: 1_000,
                                key: b"k".to_vec(),
                                value: format!("p{producer}-v{sequence}").into_bytes(),
                            }],
                        }),
                    };
                    match leader.handle(Role::Producer, frame).message {
                        Message::ProduceResponse(_) => {}
                        other => panic!(
                            "producer {producer}, request {sequence}, was not acknowledged: \
                             {other:?}"
                        ),
                    }
                }
            })
        })
        .collect();
    for thread in threads {
        thread.join().unwrap();
    }
    let total = PRODUCERS as u64 * REQUESTS;
    assert_eq!(h.cluster_committed.get(), total);
    assert_eq!(h.leader.local_offsets(), (total, total));
    for follower in &h.followers {
        assert!(
            await_within(Duration::from_secs(10), || {
                follower.local_committed_offset() == total
            }),
            "a follower ended at {} of the leader's {total} records",
            follower.local_committed_offset()
        );
    }
}

/// One producer's first record, and more behind it than the log's retry window
/// holds, went into the leader's log while the followers were away (#596). The
/// log does not know the first one any more, so its resend carries nothing to
/// the followers. The round it starts is for the end of the log: the followers
/// fetch what they missed, and only then does the client hear that its record
/// was delivered.
///
/// System model: one leader, two followers over the real replica plane, which
/// refuse everything for a while and then answer again. Checked by the
/// committed mark and the followers' logs. In both formats: a v1 log does not
/// name its producers, and the resent record has to.
///
/// Red when such a resend starts no round: nobody else writes here, and it is
/// told to retry for ever.
#[test]
fn a_resend_below_the_window_brings_a_quorum_all_it_missed() {
    const A_REQUEST: u64 = 4_096;
    for v2 in [false, true] {
        let h = harness_in_format(
            FENCING_EPOCH,
            FlowControlConfig {
                reconnect_backoff: Duration::from_millis(20),
                ack_timeout: Duration::from_millis(500),
                ..FlowControlConfig::default()
            },
            Some(GroupCommitConfig {
                max_delay: Duration::ZERO,
                max_records: A_REQUEST as usize,
                max_bytes: 1 << 20,
                max_pending_requests: 16,
            }),
            None,
            None,
            FollowerAddressing::Resolved,
            None,
            v2,
            None,
        );
        for follower in &h.followers {
            follower.set_online(false);
        }
        let first = || produce_frame(h.range.clone(), 0, 1, WireDurability::Quorum);
        let refusal = |frame: WireFrame| match h.leader.handle(Role::Producer, frame).message {
            Message::Error(refused) => (refused.code, refused.message),
            other => panic!("answered {other:?}"),
        };
        let mut end = 1;
        assert_eq!(refusal(first()).0, ErrorCode::Overloaded);
        while end <= vtop_log::PRODUCER_SEQUENCE_WINDOW {
            let mut frame = produce_frame(h.range.clone(), end, end, WireDurability::Quorum);
            if let Message::ProduceRequest(request) = &mut frame.message {
                request.records = vec![request.records[0].clone(); A_REQUEST as usize];
            }
            assert_eq!(refusal(frame).0, ErrorCode::Overloaded);
            end += A_REQUEST;
        }
        assert_eq!(h.leader.local_offsets(), (end, end));
        assert_eq!(h.cluster_committed.get(), 0, "v2 {v2}: no quorum holds any");
        let (code, message) = refusal(first());
        assert_eq!(code, ErrorCode::Overloaded, "v2 {v2}: {message}");

        for follower in &h.followers {
            follower.set_online(true);
        }
        let mut last = String::new();
        assert!(
            await_within(Duration::from_secs(60), || {
                let marked_before = h.cluster_committed.get();
                let (code, message) = refusal(first());
                last = message;
                match code {
                    ErrorCode::SequenceConflict => true,
                    ErrorCode::Overloaded => {
                        assert_eq!(marked_before, 0, "v2 {v2}: covered, and refused: {last}");
                        false
                    }
                    other => panic!("v2 {v2}: {other:?}: {last}"),
                }
            }),
            "v2 {v2}: told to retry for ever: {last}"
        );
        assert!(last.contains("retry window"), "v2 {v2}: {last}");
        assert_eq!(h.cluster_committed.get(), end, "v2 {v2}");
        assert_eq!(h.leader.local_offsets(), (end, end), "v2 {v2}");
        let held = h
            .followers
            .iter()
            .filter(|follower| follower.local_committed_offset() == end);
        assert!(held.count() >= 1, "v2 {v2}: no quorum holds it all");
    }
}

/// One producer with several requests in the broker while the followers are
/// away (#596): each request goes into the leader's log behind one that has no
/// quorum yet, which never happened while a producer sent one at a time.
///
/// System model: one leader, two followers over the real replica plane, which
/// refuse everything for a while and then answer again. Checked by the log's
/// offsets and the committed mark, not by what the client was told alone.
///
/// Nothing is acknowledged while no quorum holds it. When the followers are
/// back, the first request sent again ALONE, as a client that lowers its
/// in-flight count to one after a failure does, commits every record behind
/// it: the followers fetch what they missed. Every retry is a duplicate at its
/// own offset and the log never grows.
fn one_producer_behind_a_quorum_miss(v2: bool) {
    let h = harness_in_format(
        FENCING_EPOCH,
        FlowControlConfig {
            reconnect_backoff: Duration::from_millis(20),
            ack_timeout: Duration::from_millis(500),
            ..FlowControlConfig::default()
        },
        Some(GroupCommitConfig {
            max_delay: Duration::ZERO,
            max_records: 4,
            max_bytes: 64 * 1024,
            max_pending_requests: 16,
        }),
        None,
        None,
        FollowerAddressing::Resolved,
        None,
        v2,
        None,
    );
    let connected = |h: &NetworkHarness| {
        for node in [FOLLOWER_1, FOLLOWER_2] {
            assert!(
                await_within(Duration::from_secs(10), || {
                    h.replica_set.follower_connected(node) == Some(true)
                }),
                "follower {node} had no live session within 10 s"
            );
        }
    };
    connected(&h);
    produce_ok(&h.leader, h.range.clone(), 0);

    for follower in &h.followers {
        follower.set_online(false);
    }
    let in_flight = (1..=5u64)
        .map(|sequence| {
            let (queued, is_queued) = std::sync::mpsc::channel();
            let leader = Arc::clone(&h.leader);
            let frame = produce_frame(
                h.range.clone(),
                sequence,
                sequence + 1,
                WireDurability::Quorum,
            );
            let request = std::thread::spawn(move || {
                leader.handle_ordered(Role::Producer, frame, || queued.send(()).unwrap())
            });
            is_queued
                .recv_timeout(Duration::from_secs(10))
                .expect("the request was not queued within 10 s");
            request
        })
        .collect::<Vec<_>>();
    for (index, request) in in_flight.into_iter().enumerate() {
        let answer = request.join().unwrap().message;
        assert!(
            matches!(
                &answer,
                Message::Error(ErrorResponse {
                    code: ErrorCode::Overloaded,
                    retryable: true,
                    ..
                })
            ),
            "request {} was sent while no follower took anything: {answer:?}",
            index + 1
        );
    }
    assert_eq!(h.leader.local_offsets(), (6, 6));
    assert_eq!(h.cluster_committed.get(), 1, "no quorum holds the five");

    for follower in &h.followers {
        follower.set_online(true);
    }
    connected(&h);
    let retry = |sequence: u64| {
        let deadline = std::time::Instant::now() + Duration::from_secs(20);
        loop {
            let frame = produce_frame(h.range.clone(), sequence, 9, WireDurability::Quorum);
            match h.leader.handle(Role::Producer, frame).message {
                Message::ProduceResponse(response) => return response,
                Message::Error(ErrorResponse {
                    retryable: true, ..
                }) if std::time::Instant::now() < deadline => {
                    std::thread::sleep(Duration::from_millis(50));
                }
                other => panic!("request {sequence}, sent again, was refused: {other:?}"),
            }
        }
    };
    let first = retry(1);
    assert_eq!(
        (first.outcomes[0].offset, first.outcomes[0].duplicate),
        (1, true)
    );
    assert_eq!(
        h.cluster_committed.get(),
        6,
        "the first retry commits every record behind it"
    );
    for sequence in 2..=5 {
        let again = retry(sequence);
        assert_eq!(
            (again.outcomes[0].offset, again.outcomes[0].duplicate),
            (sequence, true)
        );
    }
    let next = produce_ok(&h.leader, h.range.clone(), 6);
    assert_eq!(
        (next.outcomes[0].offset, next.outcomes[0].duplicate),
        (6, false)
    );
    assert_eq!(h.leader.local_offsets(), (7, 7));
    for follower in &h.followers {
        assert!(
            await_within(Duration::from_secs(10), || {
                follower.local_committed_offset() == 7
            }),
            "a follower ended at {} of the leader's 7 records",
            follower.local_committed_offset()
        );
    }
}

/// A data node creates its log in this format unless it is told otherwise.
#[test]
fn v1_one_producer_behind_a_quorum_miss_commits_in_order_and_the_retry_dedups() {
    one_producer_behind_a_quorum_miss(false);
}

#[test]
fn v2_one_producer_behind_a_quorum_miss_commits_in_order_and_the_retry_dedups() {
    one_producer_behind_a_quorum_miss(true);
}

/// Wait for a follower stream to drop and come back after `force_reconnect`.
fn wait_reconnect(replica_set: &NetworkedReplicaSet, node_id: Uuid) {
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while std::time::Instant::now() < deadline
        && replica_set.follower_connected(node_id) != Some(false)
    {
        std::thread::sleep(Duration::from_millis(10));
    }
    while std::time::Instant::now() < deadline
        && replica_set.follower_connected(node_id) != Some(true)
    {
        std::thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(replica_set.follower_connected(node_id), Some(true));
}

#[test]
fn catch_up_charges_return_to_zero_after_replica_set_shutdown() {
    let pool = MemoryBudgetPool::new(MemoryBudgetConfig::default()).unwrap();
    let h = harness_with(
        FlowControlConfig::default(),
        None,
        None,
        Some(Arc::clone(&pool)),
        FollowerAddressing::Resolved,
    );
    let _ = produce_ok(&h.leader, h.range.clone(), 0);

    // Fan-out charges each follower's retransmission buffer; the charges stay
    // until a reconnect drains them.
    let deadline = std::time::Instant::now() + Duration::from_secs(3);
    while pool.metrics().replica_used_bytes() == 0 && std::time::Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(
        pool.metrics().replica_used_bytes() > 0,
        "retransmission buffers must charge catch-up bytes"
    );

    // Tearing the replica set down shuts the follower drivers down with
    // undrained buffers; their budgets must return the outstanding catch-up
    // charges to the shared pool instead of leaking them.
    drop(h.leader);
    drop(h.replica_set);
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while pool.metrics().replica_used_bytes() > 0 && std::time::Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(pool.metrics().replica_used_bytes(), 0);
    assert_eq!(pool.metrics().process_used_bytes(), 0);
}

#[test]
fn reconnect_catch_up_charges_each_byte_once() {
    let pool = MemoryBudgetPool::new(MemoryBudgetConfig::default()).unwrap();
    let flow = FlowControlConfig {
        reconnect_backoff: Duration::from_millis(20),
        ack_timeout: Duration::from_millis(500),
        ..FlowControlConfig::default()
    };
    let h = harness_with_gate(
        flow,
        None,
        None,
        Some(Arc::clone(&pool)),
        FollowerAddressing::Resolved,
        Some(Arc::new(AtomicBool::new(false))),
    );
    // Follower1 takes the batch and does not answer, so that it is on its way
    // when the stream is closed. When it does answer, it has stored nothing.
    let follower1 = Arc::clone(&h.follower1_fencing);
    follower1.no_answer.store(true, Ordering::SeqCst);
    follower1.on.store(true, Ordering::SeqCst);
    let _ = produce_ok(&h.leader, h.range.clone(), 0);

    // Follower2 committed the batch, so reconnecting it drains its covered
    // buffer entry and releases that charge.
    assert!(h.replica_set.force_reconnect(FOLLOWER_2));
    wait_reconnect(&h.replica_set, FOLLOWER_2);

    // What remains charged is follower1's single buffered batch: it has not
    // committed it, so the entry is not covered.
    assert!(
        await_within(Duration::from_secs(3), || {
            follower1.appends.load(Ordering::SeqCst) == 1 && pool.metrics().replica_used_bytes() > 0
        }),
        "follower1 must leave one buffered batch"
    );
    let baseline = pool.metrics().replica_used_bytes();

    // Reconnect follower1: the un-covered batch is re-queued and re-sent. It
    // must be charged exactly once — the same total as before the reconnect,
    // not once per buffered copy.
    assert!(h.replica_set.force_reconnect(FOLLOWER_1));
    // The next session's fence waits for the append that has no answer yet.
    assert!(
        await_within(Duration::from_secs(5), || {
            h.replica_set.follower_connected(FOLLOWER_1) == Some(false)
        }),
        "the stream is closed with the batch on its way"
    );
    follower1.no_answer.store(false, Ordering::SeqCst);
    assert!(
        await_within(Duration::from_secs(5), || {
            follower1.appends.load(Ordering::SeqCst) > 1
        }),
        "the batch is sent again"
    );
    // Give the driver room to complete the catch-up re-send.
    std::thread::sleep(Duration::from_millis(500));
    assert_eq!(
        pool.metrics().replica_used_bytes(),
        baseline,
        "reconnect catch-up must not charge the same bytes twice"
    );
}

/// A leader finds a follower through its NAME, not through the address that
/// name resolved to once (#367).
///
/// The address a peer was at when somebody last looked is not where it is. An
/// orchestrator that replaces a follower's pod gives it a new one, and a
/// leader holding the old address reconnects to it for the rest of its life —
/// with a bounded connect timeout and a reconnect backoff, so it presents as
/// a follower that is merely down, indefinitely, and the range's quorum
/// silently shrinks by one with nothing in the logs that says why.
///
/// The harness makes the cached address unusable on purpose: it is the
/// unroutable placeholder a node carries for a peer whose name had not
/// resolved yet, so no part of this can succeed by accident. Every ack below
/// travelled to an address that was found, not remembered.
#[test]
fn a_follower_configured_by_name_is_reached_at_the_address_the_name_holds_now() {
    let h = harness_with(
        FlowControlConfig::default(),
        None,
        None,
        None,
        FollowerAddressing::ByName,
    );

    let response = produce_ok(&h.leader, h.range.clone(), 0);
    assert_eq!(
        response.committed_next_offset, 1,
        "a produce that reached quorum through a re-resolved follower must be \
         acknowledged exactly like any other"
    );
    assert_eq!(
        h.cluster_committed.get(),
        1,
        "the committed offset must advance, which it can only do if a MAJORITY \
         acknowledged — and with one leader and two followers behind stale \
         addresses, a majority is not reachable without the lookup"
    );

    // A reconnect too — but this half proves LESS than it looks like it does,
    // and saying so is cheaper than someone later trusting it (review). By
    // now the name has resolved to the follower's real port and been cached,
    // and the harness cannot move a bound listener, so the reconnect re-dials
    // an address that is already correct. What it pins is that name-sourced
    // followers survive a reconnect at all — not that the reconnect re-asks.
    // The claim about re-resolution rests entirely on the first produce
    // above, where the cached address could not have worked.
    assert!(h.replica_set.force_reconnect(FOLLOWER_1));
    let _ = produce_ok(&h.leader, h.range.clone(), 1);
    assert!(
        await_within(Duration::from_secs(5), || h.cluster_committed.get() == 2),
        "a follower configured by name must keep acknowledging across a reconnect"
    );
}

/// Produce under `fencing_epoch` (the helpers above pin the harness's
/// original epoch). A retryable refusal is retried within a deadline: the
/// quorum wait is short and every test in this file shares the CPU, and a
/// retry of the same producer sequence is idempotent. Returns the offset the
/// broker acknowledged the record at.
fn produce_at(broker: &LocalBroker, range: RangeIdentity, epoch: u64, sequence: u64) -> u64 {
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    let mut attempts = 0;
    loop {
        attempts += 1;
        let mut frame = produce_frame(
            range.clone(),
            sequence,
            sequence + 1,
            WireDurability::Quorum,
        );
        if let Message::ProduceRequest(request) = &mut frame.message {
            request.fencing_epoch = epoch;
        }
        match broker.handle(Role::Producer, frame).message {
            Message::ProduceResponse(response) => return acknowledged_offset(&response),
            Message::Error(ErrorResponse {
                retryable: true, ..
            }) if std::time::Instant::now() < deadline => {
                std::thread::sleep(Duration::from_millis(50));
            }
            other => panic!(
                "produce at epoch {epoch}, sequence {sequence}, attempt {attempts}: {other:?}"
            ),
        }
    }
}

/// #616 review (codex P1). An outvoted follower keeps a disputed suffix
/// through the fence (#611), then reconnects. The reconnect status probe
/// prunes the leader's retransmission buffer by the offset the follower
/// reports, and that happens BEFORE the follower sees the new leader's
/// high-water mark. Reported including the kept suffix, the new leader's
/// record at the suffix's start counted as already covered and was
/// dropped. The mark then discarded the suffix, nothing re-sent the
/// dropped record, and every later append failed its base-offset check:
/// the follower was stranded at the dispute's start.
///
/// Invariant (liveness, after the fault clears): the follower catches up to
/// the leader's log through the ordinary retransmission path.
#[test]
fn a_follower_reconnecting_with_a_kept_suffix_still_receives_the_new_leaders_records() {
    let flow = FlowControlConfig {
        reconnect_backoff: Duration::from_millis(20),
        ack_timeout: Duration::from_millis(500),
        ..FlowControlConfig::default()
    };
    let down = Arc::new(AtomicBool::new(false));
    let h = harness_with_gate(
        flow,
        None,
        None,
        None,
        FollowerAddressing::Resolved,
        Some(Arc::clone(&down)),
    );
    let disputed = Arc::clone(&h.followers[0]);
    let journal_dir = tempfile::tempdir().unwrap();
    let mut journal = FencingEpochJournal::open(journal_dir.path().join("fencing-epochs")).unwrap();
    journal.record(FENCING_EPOCH, 0).unwrap();
    disputed.set_fencing_epoch_journal(journal);

    for sequence in 0..5 {
        let _ = produce_ok(&h.leader, h.range.clone(), sequence);
    }
    // BOTH followers, not just the quorum's: the epoch changes next, and a
    // record still owed to follower 2 would be retransmitted under the old
    // epoch, which it refuses once it has adopted the new one. The
    // new leader's records would then never line up with its log.
    assert!(
        await_within(Duration::from_secs(5), || {
            disputed.local_committed_offset() == 5 && h.followers[1].local_committed_offset() == 5
        }),
        "precondition: both followers hold the committed prefix (follower 1 at {}, \
         follower 2 at {})",
        disputed.local_committed_offset(),
        h.followers[1].local_committed_offset()
    );
    // The deposed leadership wrote 5..10 to follower 1 alone.
    for offset in 5..10 {
        disputed
            .apply_append(&ReplicaAppendRequest {
                range: h.range.clone(),
                fencing_epoch: FENCING_EPOCH,
                leader_node_id: Uuid::from_u128(0xA0),
                expected_base_offset: offset,
                producer_id: Uuid::from_u128(0xB2),
                producer_epoch: 1,
                first_sequence: offset - 5,
                records: vec![ProduceRecord {
                    timestamp_millis: 1_000,
                    key: b"k".to_vec(),
                    value: format!("deposed-{offset}").into_bytes(),
                }],
            })
            .unwrap();
    }

    // The leader wins the next epoch with its tail at 5; follower 1 keeps
    // 5..10 through the fence, and follower 2 is the majority's other vote.
    let epoch = FENCING_EPOCH + 1;
    h.meta.set(epoch);
    h.leader.adopt_fencing_epoch(epoch);
    h.followers[1].adopt_fencing_epoch(epoch);
    let fenced = disputed
        .fence(
            epoch,
            &[
                EpochStart {
                    epoch: FENCING_EPOCH,
                    start_offset: 0,
                },
                EpochStart {
                    epoch,
                    start_offset: 5,
                },
            ],
        )
        .unwrap();
    assert_eq!((fenced.truncated_records, fenced.next_offset), (0, 10));

    // Follower 1 drops off while the new leader commits its record at 5 on
    // the leader and follower 2. The refused batch sends follower 1's
    // session through the reconnect status probe.
    down.store(true, Ordering::SeqCst);
    produce_at(&h.leader, h.range.clone(), epoch, 5);
    assert!(
        await_within(Duration::from_secs(5), || h.cluster_committed.get() == 6),
        "the leader committed its record at 5 on the majority"
    );
    assert!(
        await_within(Duration::from_secs(5), || {
            h.follower1_fencing.turned_away.load(Ordering::SeqCst) > 0
        }),
        "precondition: follower 1 refused a request while it was down"
    );
    std::thread::sleep(Duration::from_millis(200));
    down.store(false, Ordering::SeqCst);
    produce_at(&h.leader, h.range.clone(), epoch, 6);

    let caught_up = await_within(Duration::from_secs(5), || {
        disputed.local_committed_offset() == 7
    });
    assert!(
        caught_up,
        "follower 1 never caught up after reconnecting with its kept suffix: it holds \
         {} record(s) (committed {}), the leader 7",
        disputed.next_offset(),
        disputed.local_committed_offset()
    );
}

/// The offset a one-record produce was acknowledged at.
fn acknowledged_offset(response: &ProduceResponse) -> u64 {
    match response.outcomes.as_slice() {
        [outcome] => outcome.offset,
        other => panic!(
            "a one-record produce was answered with {} outcomes",
            other.len()
        ),
    }
}

/// The records `leader` serves to a consumer from offset 0 at `epoch`, as
/// (offset, value): only what its committed high-water mark admits.
fn leader_records(leader: &LocalBroker, range: RangeIdentity, epoch: u64) -> Vec<(u64, String)> {
    let response = leader.handle(
        Role::Consumer,
        WireFrame {
            request_id: 9_000,
            stream_id: 1,
            message: Message::FetchRequest(FetchRequest {
                range,
                fencing_epoch: epoch,
                start_offset: 0,
                max_bytes: 1 << 20,
                max_records: 64,
            }),
        },
    );
    match response.message {
        Message::FetchResponse(fetched) => fetched
            .records
            .iter()
            .map(|record| {
                (
                    record.offset,
                    String::from_utf8_lossy(&record.value).into_owned(),
                )
            })
            .collect(),
        other => panic!("the leader refused a consumer fetch at epoch {epoch}: {other:?}"),
    }
}

/// With `VTOP_SWEEP_HISTORY_DIR` set, write what a client saw of a run as
/// `<dir>/<name>.jsonl`, in the format
/// `scripts/live-chaos/history/check_history.py` reads (#728); nothing when it
/// is unset. `reintroduce/run.sh --sweep` runs the tests that call this on a
/// build with a fixed bug re-introduced and requires the checker to flag
/// what they wrote. A record's value names its producer sequence: `v<n>` is
/// sequence n, and the deposed leadership's `deposed-<offset>` is 1000 plus
/// the offset (no other record has those sequences). `acks` are the
/// acknowledgements in order, as (sequence, offset); `unacknowledged` the
/// sequences sent and never acknowledged; `reads` each replica's records as
/// (offset, value), read to `mark`, the leader's last.
fn write_client_history(
    name: &str,
    acks: &[(u64, u64)],
    unacknowledged: &[u64],
    reads: &[(&str, Vec<(u64, String)>)],
    mark: u64,
) {
    let Some(dir) = std::env::var_os("VTOP_SWEEP_HISTORY_DIR").map(std::path::PathBuf::from) else {
        return;
    };
    let sequence_of = |value: &str| -> Option<u64> {
        if let Some(sequence) = value.strip_prefix('v') {
            return sequence.parse().ok();
        }
        value
            .strip_prefix("deposed-")
            .and_then(|offset| offset.parse::<u64>().ok())
            .map(|offset| 1_000 + offset)
    };
    let mut lines = Vec::new();
    let mut time = 0_u64;
    let mut event = |fields: String| {
        time += 1;
        lines.push(format!("{{{fields},\"time_us\":{time}}}"));
    };
    let producer = r#""process":"producer""#;
    for (batch, (sequence, offset)) in (1_u64..).zip(acks) {
        event(format!(
            r#""op":"produce","type":"invoke",{producer},"batch":{batch},"first_sequence":{sequence},"count":1"#
        ));
        event(format!(
            r#""op":"produce","type":"ok",{producer},"batch":{batch},"first_offset":{offset},"committed_next_offset":{}"#,
            offset + 1
        ));
    }
    let first_unacknowledged = acks.len() as u64 + 1;
    for (batch, sequence) in (first_unacknowledged..).zip(unacknowledged) {
        event(format!(
            r#""op":"produce","type":"invoke",{producer},"batch":{batch},"first_sequence":{sequence},"count":1"#
        ));
        event(format!(
            r#""op":"produce","type":"info",{producer},"batch":{batch}"#
        ));
    }
    for (replica, records) in reads {
        let process = format!(r#""process":"read-{replica}""#);
        for (offset, value) in records.iter().filter(|(offset, _)| *offset < mark) {
            match sequence_of(value.as_str()) {
                Some(sequence) => event(format!(
                    r#""op":"read","type":"records",{process},"offset":{offset},"first_sequence":{sequence},"count":1,"values_match":true"#
                )),
                None => event(format!(
                    r#""op":"read","type":"unkeyed",{process},"offset":{offset}"#
                )),
            }
        }
        event(format!(
            r#""op":"read","type":"end",{process},"high_watermark":{mark},"start_offset":0"#
        ));
    }
    let path = dir.join(format!("{name}.jsonl"));
    if let Err(error) =
        std::fs::create_dir_all(&dir).and_then(|()| std::fs::write(&path, lines.join("\n") + "\n"))
    {
        panic!(
            "could not write the client history {}: {error}",
            path.display()
        );
    }
}

/// The records `follower` serves from offset 0, as (offset, value): only
/// what its own high-water mark admits.
fn served_records(follower: &InProcessFollower) -> Vec<(u64, String)> {
    follower
        .fetch(0, usize::MAX, 64)
        .map(|batch| {
            batch
                .records
                .iter()
                .map(|fetched| {
                    (
                        fetched.offset,
                        String::from_utf8_lossy(&fetched.record.value).into_owned(),
                    )
                })
                .collect()
        })
        .unwrap_or_default()
}

/// The records `follower` serves from `from`, as values: only what its own
/// high-water mark admits.
fn served_values(follower: &InProcessFollower, from: u64) -> Vec<String> {
    follower
        .fetch(from, usize::MAX, 64)
        .map(|batch| {
            batch
                .records
                .iter()
                .map(|fetched| String::from_utf8_lossy(&fetched.record.value).into_owned())
                .collect()
        })
        .unwrap_or_default()
}

/// #641. A deposed leader that was absent from the election that replaced
/// it was never fenced by it. Follower 1 plays it: it holds epoch-18 records
/// at 5..10 that no other replica has, so none was acknowledged. It is down
/// while the leader takes epoch 19 and commits its own records at 5 and 6 on
/// itself and follower 2, then it comes back having adopted epoch 19 from
/// metadata, as a lease watcher does, and nothing else.
///
/// Before the fix, its reconnect status reported its whole tail (10), so
/// the leader dropped the records it had buffered for it, the leader's mark
/// put its own epoch-18 records under the committed mark, and the leader's
/// appends at those offsets were acked as duplicates over different bytes
/// (#261). It served "deposed-5.." where every other replica had "v5..".
///
/// Invariant: once back, the follower serves exactly the leader's bytes
/// below the mark. Its session opens with the leader's fence, which keeps
/// 5..10 in dispute (the leader's history alone cannot prove the suffix
/// unacknowledged), caps its status at 5, and discards the suffix on the
/// leader's first mark or record over it. The ordinary retransmission path
/// then catches it up.
#[test]
fn a_deposed_leader_absent_from_the_election_discards_its_unacknowledged_suffix_and_catches_up() {
    deposed_leader_returns(false);
}

/// #787. The same return, with the leader's last record committed BEFORE
/// the deposed replica comes back, so the range is quiet when its session
/// opens. The session sends the current mark first, before the records the
/// replica lacks; the replica, holding only the agreed prefix once the mark
/// has discarded its suffix, can show none of it (a mark is never shown
/// above local durability). The records then arrive, and no later mark
/// does: the range is quiet. Before the fix the replica held the leader's
/// records durably and served none of them, its mark stuck at the prefix
/// until the next write, which on a quiet range may never come. This is the
/// interleaving behind the CI failure of the test above (#787): there the
/// return and the last produce race, and the mark sometimes won.
///
/// Invariant: a replica that applies records below the last mark its leader
/// sent shows that mark over them, without waiting for another one.
#[test]
fn a_deposed_leader_returning_to_a_quiet_range_shows_the_mark_over_the_records_it_catches_up() {
    deposed_leader_returns(true);
}

/// The deposed leadership's own suffix, 5..10: on `deposed` alone, durable,
/// never acknowledged.
fn append_deposed_suffix(deposed: &InProcessFollower, range: &RangeIdentity) {
    for offset in 5..10 {
        deposed
            .apply_append(&ReplicaAppendRequest {
                range: range.clone(),
                fencing_epoch: FENCING_EPOCH,
                leader_node_id: FOLLOWER_1,
                expected_base_offset: offset,
                producer_id: Uuid::from_u128(0xB2),
                producer_epoch: 1,
                first_sequence: offset - 5,
                records: vec![ProduceRecord {
                    timestamp_millis: 1_000,
                    key: b"k".to_vec(),
                    value: format!("deposed-{offset}").into_bytes(),
                }],
            })
            .unwrap();
    }
}

/// The scenario of the two tests above. `quiet`: the leader's last record is
/// committed while the deposed replica is still down.
fn deposed_leader_returns(quiet: bool) {
    let flow = FlowControlConfig {
        reconnect_backoff: Duration::from_millis(20),
        ack_timeout: Duration::from_millis(500),
        ..FlowControlConfig::default()
    };
    let down = Arc::new(AtomicBool::new(false));
    let h = harness_with_gate(
        flow,
        None,
        None,
        None,
        FollowerAddressing::Resolved,
        Some(Arc::clone(&down)),
    );
    // Every replica keeps its epoch history, as a data node does; each
    // journal is seeded at epoch 18 from offset 0 over an empty log.
    let journals = tempfile::tempdir().unwrap();
    h.leader.set_fencing_epoch_journal(
        FencingEpochJournal::open(journals.path().join("leader")).unwrap(),
    );
    for (index, follower) in h.followers.iter().enumerate() {
        follower.set_fencing_epoch_journal(
            FencingEpochJournal::open(journals.path().join(format!("follower-{index}"))).unwrap(),
        );
    }
    let deposed = Arc::clone(&h.followers[0]);
    // Every acknowledgement, as (sequence, offset), for the client history.
    let mut acks = Vec::new();

    for sequence in 0..5 {
        let response = produce_ok(&h.leader, h.range.clone(), sequence);
        acks.push((sequence, acknowledged_offset(&response)));
    }
    // BOTH followers, not just the quorum's: the epoch changes next, and a
    // record still owed to follower 2 would be retransmitted under the old
    // epoch, which it refuses once it has adopted the new one. The
    // new leader's records would then never line up with its log.
    assert!(
        await_within(Duration::from_secs(5), || {
            deposed.local_committed_offset() == 5 && h.followers[1].local_committed_offset() == 5
        }),
        "precondition: both followers hold the committed prefix (follower 1 at {}, \
         follower 2 at {})",
        deposed.local_committed_offset(),
        h.followers[1].local_committed_offset()
    );
    append_deposed_suffix(&deposed, &h.range);

    // Follower 1 is down for the election. The leader and follower 2 take
    // epoch 19 with the leader's tail at 5; follower 1 is never fenced.
    down.store(true, Ordering::SeqCst);
    let epoch = FENCING_EPOCH + 1;
    h.meta.set(epoch);
    h.leader.adopt_fencing_epoch(epoch);
    h.followers[1].adopt_fencing_epoch(epoch);
    acks.push((5, produce_at(&h.leader, h.range.clone(), epoch, 5)));
    acks.push((6, produce_at(&h.leader, h.range.clone(), epoch, 6)));
    assert!(
        await_within(Duration::from_secs(5), || h.cluster_committed.get() == 7),
        "the leader committed 5 and 6 on the majority without follower 1"
    );
    assert!(
        await_within(Duration::from_secs(5), || {
            h.follower1_fencing.turned_away.load(Ordering::SeqCst) > 0
        }),
        "precondition: follower 1 refused a request while it was down"
    );
    assert!(
        await_within(Duration::from_secs(5), || {
            served_values(&h.followers[1], 5) == ["v5", "v6"]
        }),
        "precondition: follower 2 serves the leader's records"
    );

    if quiet {
        acks.push((7, produce_at(&h.leader, h.range.clone(), epoch, 7)));
        assert!(
            await_within(Duration::from_secs(5), || h.cluster_committed.get() == 8),
            "precondition: the leader committed 7 without follower 1"
        );
    }

    // It returns: its watcher adopts the granted epoch, and that is all.
    deposed.adopt_fencing_epoch(epoch);
    assert_eq!(
        deposed.next_offset(),
        10,
        "precondition: the suffix is still held"
    );
    down.store(false, Ordering::SeqCst);
    if !quiet {
        acks.push((7, produce_at(&h.leader, h.range.clone(), epoch, 7)));
    }

    let expected = ["v5", "v6", "v7"];
    let caught_up = await_within(Duration::from_secs(10), || {
        deposed.local_committed_offset() == 8 && served_values(&deposed, 5) == expected
    });
    // The client history (#728), written before the assertion below so a
    // build with #641 re-introduced still leaves it: what each replica
    // serves, read to the leader's mark, the leader's read last. Follower 2
    // is given the same bounded wait to reach the mark the leader published.
    let mark = h.cluster_committed.get();
    let _ = await_within(Duration::from_secs(5), || {
        h.followers[1].local_committed_offset() >= mark
    });
    write_client_history(
        if quiet {
            "networked-deposed-leader-returns-quiet"
        } else {
            "networked-deposed-leader-returns"
        },
        &acks,
        // The deposed leadership's suffix, sent and never acknowledged.
        &(1_005..1_010).collect::<Vec<u64>>(),
        &[
            ("follower-2", served_records(&h.followers[1])),
            ("deposed", served_records(&deposed)),
            ("leader", leader_records(&h.leader, h.range.clone(), epoch)),
        ],
        mark,
    );
    assert!(
        caught_up,
        "the returning replica must discard its unacknowledged epoch-18 suffix and hold the \
         leader's records: it serves {:?} from offset 5 (holds {} record(s), committed {}, \
         mark {}), the leader {expected:?}",
        served_values(&deposed, 5),
        deposed.next_offset(),
        deposed.local_committed_offset(),
        deposed.cluster_committed().get()
    );
}

/// #641 where only the session fence protects. The deposed leader is down
/// for two changes of leader: the first successor commits 5 and 6 and dies,
/// and the second one starts with nothing buffered for anybody.
///
/// The two tests above have one successor, which still holds every record it
/// owes the returning replica. Since #937 (a conflicting append replaces the
/// follower's tail) and #957 (a record not acked as this leader's stays
/// queued, and caps the mark) that alone repairs the replica, so they pass
/// without the fence. The second successor never sent 5 and 6 to anybody:
/// unfenced, it appends at 7, the replica discards its tail from 7 on, acks,
/// and keeps its own 5 and 6 under the mark. That ack makes the quorum, and
/// the replica now ends in the newest epoch, so the next election may choose
/// it: 5 and 6, acknowledged, are then gone.
///
/// Invariant: the replica holds every acknowledged record before its ack
/// counts, so it can lead next. The election itself is not run: its rule
/// (the last epoch, then the length) is asserted, and the replica's log is
/// then served as the next leader would.
#[test]
fn a_deposed_leader_returning_to_a_later_successor_holds_what_was_acknowledged_meanwhile() {
    let flow = FlowControlConfig {
        reconnect_backoff: Duration::from_millis(20),
        ack_timeout: Duration::from_millis(500),
        ..FlowControlConfig::default()
    };
    let down = Arc::new(AtomicBool::new(false));
    let h = harness_in_format(
        FENCING_EPOCH,
        flow.clone(),
        None,
        None,
        None,
        FollowerAddressing::Resolved,
        Some(Arc::clone(&down)),
        true,
        None,
    );
    let journals = tempfile::tempdir().unwrap();
    let journal = |name: &str| FencingEpochJournal::open(journals.path().join(name)).unwrap();
    h.leader.set_fencing_epoch_journal(journal("leader"));
    h.followers[0].set_fencing_epoch_journal(journal("deposed"));
    h.followers[1].set_fencing_epoch_journal(journal("successor-2"));
    let deposed = Arc::clone(&h.followers[0]);
    let promoted = Arc::clone(&h.followers[1]);
    let mut acks = Vec::new();

    for sequence in 0..5 {
        let response = produce_ok(&h.leader, h.range.clone(), sequence);
        acks.push((sequence, acknowledged_offset(&response)));
    }
    assert!(
        await_within(Duration::from_secs(5), || {
            deposed.local_committed_offset() == 5 && promoted.local_committed_offset() == 5
        }),
        "precondition: both followers hold the committed prefix"
    );
    append_deposed_suffix(&deposed, &h.range);

    // The first successor commits 5 and 6 with follower 2, and dies.
    down.store(true, Ordering::SeqCst);
    let first = FENCING_EPOCH + 1;
    h.meta.set(first);
    h.leader.adopt_fencing_epoch(first);
    promoted.adopt_fencing_epoch(first);
    for sequence in 5..7 {
        acks.push((
            sequence,
            produce_at(&h.leader, h.range.clone(), first, sequence),
        ));
    }
    assert!(
        await_within(Duration::from_secs(5), || promoted.local_committed_offset()
            == 7),
        "precondition: follower 2 holds the first successor's records"
    );
    let first_successors_epochs = h.leader.epoch_starts();
    let NetworkHarness {
        _dirs,
        _runtime: runtime,
        _server_abort,
        range,
        meta,
        leader,
        followers: _followers,
        replica_set,
        cluster_committed,
        follower_configs,
        leader_cert,
        follower_certs,
        ..
    } = h;
    drop(leader);
    drop(replica_set);

    // Follower 2 is the second successor. An address nothing listens on
    // stands for the first, so its quorum needs the deposed replica.
    let second = first + 1;
    meta.set(second);
    let placeholder = tempfile::tempdir().unwrap();
    let (log, producer_epochs) = promoted
        .swap_storage(
            open_segment_v2(&placeholder, 0xF2, &range),
            ProducerEpochJournal::open(placeholder.path().join("epochs")).unwrap(),
        )
        .unwrap();
    let new_set = Arc::new(
        NetworkedReplicaSet::start_on_handle_with_memory(
            runtime.handle().clone(),
            vec![
                follower_configs[0].clone(),
                NetworkFollowerConfig {
                    node_id: LEADER,
                    addr: "127.0.0.1:1".parse().unwrap(),
                    host: None,
                    server_name: "localhost".to_owned(),
                },
            ],
            material(&leader_cert, &[&follower_certs[0], &follower_certs[1]]),
            flow,
            None,
        )
        .unwrap(),
    );
    let successor = Arc::new(
        LocalBroker::with_replication(
            log,
            producer_epochs,
            range.clone(),
            first,
            meta.clone(),
            LEADER,
            Some(cluster_committed.clone()),
            Some(new_set.clone() as Arc<dyn ReplicaSet>),
        )
        .unwrap(),
    );
    successor.set_fencing_epoch_journal(journal("successor-2"));
    assert!(successor.adopt_fencing_epoch(second));
    assert!(new_set.reconcile_followers_against(
        Arc::downgrade(&successor) as std::sync::Weak<dyn LeaderLineage>
    ));

    // The deposed replica returns, having adopted the grant and nothing else.
    deposed.adopt_fencing_epoch(second);
    assert_eq!(
        deposed.next_offset(),
        10,
        "precondition: the suffix is still held"
    );
    down.store(false, Ordering::SeqCst);
    // A producer that starts now, as a promoted leader's own marker does: a
    // follower that lacks 5 and 6 would refuse the old producer's 7 as a gap.
    let mut frame = produce_frame(range.clone(), 7, 8, WireDurability::Quorum);
    if let Message::ProduceRequest(request) = &mut frame.message {
        request.fencing_epoch = second;
        request.producer_id = Uuid::from_u128(0xB3);
        request.first_sequence = 0;
    }
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    let offset = loop {
        match successor.handle(Role::Producer, frame.clone()).message {
            Message::ProduceResponse(response) => break acknowledged_offset(&response),
            Message::Error(ErrorResponse {
                retryable: true, ..
            }) if std::time::Instant::now() < deadline => {
                std::thread::sleep(Duration::from_millis(50));
            }
            other => panic!("produce at epoch {second}: {other:?}"),
        }
    };
    acks.push((7, offset));

    let expected: Vec<String> = (0..8).map(|sequence| format!("v{sequence}")).collect();
    let caught_up = await_within(Duration::from_secs(5), || {
        deposed.local_committed_offset() == 8 && served_values(&deposed, 0) == expected
    });
    let mark = cluster_committed.get();
    let successors_records = leader_records(&successor, range.clone(), second);
    let deposeds_records = served_records(&deposed);
    let deposeds_epochs = deposed.epoch_starts();

    // The second successor dies too, and the replica whose ack it counted
    // leads next.
    drop(successor);
    drop(new_set);
    let third = second + 1;
    meta.set(third);
    let placeholder = tempfile::tempdir().unwrap();
    let (log, producer_epochs) = deposed
        .swap_storage(
            open_segment_v2(&placeholder, 0xF4, &range),
            ProducerEpochJournal::open(placeholder.path().join("epochs")).unwrap(),
        )
        .unwrap();
    let next = LocalBroker::with_replication(
        log,
        producer_epochs,
        range.clone(),
        second,
        meta.clone(),
        FOLLOWER_1,
        Some(cluster_committed.clone()),
        None,
    )
    .unwrap();
    assert!(next.adopt_fencing_epoch(third));
    // Written before the assertions, as in `deposed_leader_returns`.
    write_client_history(
        "networked-deposed-leader-returns-to-a-later-successor",
        &acks,
        &(1_005..1_010).collect::<Vec<u64>>(),
        &[
            ("successor", successors_records),
            ("deposed", deposeds_records.clone()),
            ("next-leader", leader_records(&next, range.clone(), third)),
        ],
        mark,
    );
    let last_epoch = |starts: &[EpochStart]| starts.last().map(|start| start.epoch);
    assert!(
        last_epoch(&deposeds_epochs) > last_epoch(&first_successors_epochs),
        "the deposed replica ({deposeds_epochs:?}) must win an election against the first \
         successor ({first_successors_epochs:?})"
    );
    assert!(
        caught_up,
        "the returning replica must hold every acknowledged record before its ack counts: it \
         serves {deposeds_records:?}, not {expected:?}"
    );
}

/// #649 review (cubic P1). Epoch 0 is a valid static configuration: a
/// leader and followers configured with `fencing_epoch: 0` and no lease
/// serve at it. The session fence used to treat a held epoch of 0 as "no
/// grant yet" and refuse to open any session, so such a range never
/// connected a follower and no produce reached a quorum.
///
/// Invariant: a static range at epoch 0 opens its (fenced) sessions and
/// commits on a quorum.
#[test]
fn a_static_range_at_epoch_zero_still_replicates() {
    let h = harness_at(
        0,
        FlowControlConfig {
            ack_timeout: Duration::from_millis(500),
            ..FlowControlConfig::default()
        },
        None,
        None,
        None,
        FollowerAddressing::Resolved,
        None,
    );
    assert!(
        await_within(Duration::from_secs(5), || {
            [FOLLOWER_1, FOLLOWER_2]
                .iter()
                .all(|node| h.replica_set.follower_connected(*node) == Some(true))
        }),
        "the follower sessions of a static epoch-0 range never opened: connected {:?}",
        [FOLLOWER_1, FOLLOWER_2].map(|node| h.replica_set.follower_connected(node))
    );
    produce_at(&h.leader, h.range.clone(), 0, 0);
    assert!(
        await_within(Duration::from_secs(5), || h.cluster_committed.get() == 1),
        "the epoch-0 record never committed: mark {}",
        h.cluster_committed.get()
    );
}

/// #649 review (cubic 4532766446, codex 4533115499). A follower that holds
/// records but has no epoch history the leader can compare (no journal, or
/// a broken one) cannot be reconciled: nothing can tell which of its records
/// match the leader's. Given a session it reported all of them as held, so
/// the leader pruned what it had to send, and its mark and appends landed
/// over records that may differ (#261). Keeping a dispute from its mark
/// instead discarded records it may hold validly, and the leader can re-send
/// them only while its bounded buffer still has them.
///
/// Invariant: such a follower gets no session. It takes no record and no
/// mark, so its log is left as it is, and the range commits on the rest.
#[test]
fn a_follower_holding_records_without_a_history_gets_no_session() {
    let flow = FlowControlConfig {
        reconnect_backoff: Duration::from_millis(20),
        ack_timeout: Duration::from_millis(500),
        ..FlowControlConfig::default()
    };
    let h = harness_with(flow, None, None, None, FollowerAddressing::Resolved);
    // The leader and follower 2 keep a history; follower 1 has none.
    let journals = tempfile::tempdir().unwrap();
    h.leader.set_fencing_epoch_journal(
        FencingEpochJournal::open(journals.path().join("leader")).unwrap(),
    );
    h.followers[1].set_fencing_epoch_journal(
        FencingEpochJournal::open(journals.path().join("follower-2")).unwrap(),
    );
    let blind = Arc::clone(&h.followers[0]);
    for sequence in 0..5 {
        let _ = produce_ok(&h.leader, h.range.clone(), sequence);
    }
    assert!(
        await_within(Duration::from_secs(5), || {
            blind.local_committed_offset() == 5 && h.followers[1].local_committed_offset() == 5
        }),
        "precondition: both followers hold the committed prefix"
    );
    assert!(blind.epoch_starts().is_empty(), "precondition: no history");

    // A follower with a usable history still gets its session, through the
    // same fence and the lineage it hands over (#640).
    assert!(h.replica_set.force_reconnect(FOLLOWER_2));
    assert!(
        await_within(Duration::from_secs(5), || {
            h.replica_set.follower_connected(FOLLOWER_2) == Some(true)
        }),
        "a follower with a history was refused its session"
    );
    // The one without a history is fenced against the leader's next.
    assert!(h.replica_set.force_reconnect(FOLLOWER_1));
    assert!(
        !await_within(Duration::from_secs(2), || {
            h.replica_set.follower_connected(FOLLOWER_1) == Some(true)
        }),
        "a follower with records and no history got a session"
    );
    // Its old session may have delivered a mark before it closed; nothing
    // may reach it from here on.
    let before = (blind.next_offset(), blind.cluster_committed().get());
    produce_at(&h.leader, h.range.clone(), FENCING_EPOCH, 5);
    assert!(
        await_within(Duration::from_secs(5), || {
            h.followers[1].local_committed_offset() == 6
        }),
        "the range commits on the leader and follower 2"
    );
    std::thread::sleep(Duration::from_millis(200));
    assert_eq!(
        (blind.next_offset(), blind.cluster_committed().get()),
        before,
        "the follower without a history took a record or a mark"
    );
}

/// #881, finding 2 of the cluster soak. A replica is down while the range's
/// leader commits records on itself and a second follower. That leader then
/// dies, and the follower that received those records AS A FOLLOWER is
/// promoted. The returning replica lacks records its new leader never
/// streamed to it, so they are in no retransmission buffer anywhere: the new
/// leader's driver was born empty.
///
/// Before log catch-up, its appends all failed the returning replica's
/// base-offset check, the session re-synchronised, the status probe found
/// nothing buffered to resend, and the replica stayed where it was for good
/// — in the soak, until retention put it below every peer's log start and
/// the range ran on two replicas. With only it and the new leader up, the
/// range could not commit at all.
///
/// Invariant: after the new leader's fence (#641), the returning replica is
/// caught up from the new leader's own log, holds exactly the leader's
/// records, files them under the epochs that wrote them (#640), and counts
/// toward the new epoch's quorum.
#[test]
fn a_follower_missing_records_its_new_leader_received_as_a_follower_catches_up_from_the_log() {
    let flow = FlowControlConfig {
        reconnect_backoff: Duration::from_millis(20),
        ack_timeout: Duration::from_millis(500),
        ..FlowControlConfig::default()
    };
    let down = Arc::new(AtomicBool::new(false));
    let h = harness_in_format(
        FENCING_EPOCH,
        flow.clone(),
        None,
        None,
        None,
        FollowerAddressing::Resolved,
        Some(Arc::clone(&down)),
        true,
        None,
    );
    // Every replica keeps its epoch history, as a data node does.
    let journals = tempfile::tempdir().unwrap();
    h.leader.set_fencing_epoch_journal(
        FencingEpochJournal::open(journals.path().join("leader")).unwrap(),
    );
    for (index, follower) in h.followers.iter().enumerate() {
        follower.set_fencing_epoch_journal(
            FencingEpochJournal::open(journals.path().join(format!("follower-{index}"))).unwrap(),
        );
    }
    let returning = Arc::clone(&h.followers[0]);
    let promoted = Arc::clone(&h.followers[1]);

    for sequence in 0..5 {
        let _ = produce_ok(&h.leader, h.range.clone(), sequence);
    }
    assert!(
        await_within(Duration::from_secs(5), || {
            returning.local_committed_offset() == 5 && promoted.local_committed_offset() == 5
        }),
        "precondition: both followers hold the first five records"
    );

    // Follower 1 is down while the leader commits 5..10 on itself and
    // follower 2.
    down.store(true, Ordering::SeqCst);
    for sequence in 5..10 {
        produce_at(&h.leader, h.range.clone(), FENCING_EPOCH, sequence);
    }
    assert!(
        await_within(Duration::from_secs(5), || promoted.local_committed_offset()
            == 10),
        "precondition: follower 2 received 5..10 as a follower"
    );
    assert_eq!(returning.local_committed_offset(), 5);

    // The leader dies. Its driver and its buffer die with it.
    let NetworkHarness {
        _dirs,
        _runtime: runtime,
        _server_abort,
        range,
        meta,
        leader,
        followers: _followers,
        replica_set,
        cluster_committed,
        follower_configs,
        leader_cert,
        follower_certs,
        follower1_lose_ack: _,
        follower1_fencing: fencing,
    } = h;
    drop(leader);
    drop(replica_set);

    // Follower 2 is promoted at the next epoch: its log, and the epoch
    // history it kept as a follower, become the new leader's. It dials
    // follower 1, and an address nothing listens on stands for the dead
    // leader, so the new epoch's quorum needs follower 1.
    let epoch = FENCING_EPOCH + 1;
    meta.set(epoch);
    let placeholder = tempfile::tempdir().unwrap();
    let (log, producer_epochs) = promoted
        .swap_storage(
            open_segment_v2(&placeholder, 0xF2, &range),
            ProducerEpochJournal::open(placeholder.path().join("epochs")).unwrap(),
        )
        .unwrap();
    let new_set = Arc::new(
        NetworkedReplicaSet::start_on_handle_with_memory(
            runtime.handle().clone(),
            vec![
                follower_configs[0].clone(),
                NetworkFollowerConfig {
                    node_id: LEADER,
                    addr: "127.0.0.1:1".parse().unwrap(),
                    host: None,
                    server_name: "localhost".to_owned(),
                },
            ],
            // Follower 1's server trusts the harness's leader identity; the
            // test lends it to the promoted replica.
            material(&leader_cert, &[&follower_certs[0], &follower_certs[1]]),
            flow,
            None,
        )
        .unwrap(),
    );
    let new_leader = Arc::new(
        LocalBroker::with_replication(
            log,
            producer_epochs,
            range.clone(),
            // The epoch it served as a follower; the grant is adopted below,
            // once its history is attached, as a promotion does.
            FENCING_EPOCH,
            meta.clone(),
            LEADER,
            Some(cluster_committed.clone()),
            Some(new_set.clone() as Arc<dyn ReplicaSet>),
        )
        .unwrap(),
    );
    new_leader.set_fencing_epoch_journal(
        FencingEpochJournal::open(journals.path().join("follower-1")).unwrap(),
    );
    assert!(new_leader.adopt_fencing_epoch(epoch));
    assert!(new_set.reconcile_followers_against(
        Arc::downgrade(&new_leader) as std::sync::Weak<dyn LeaderLineage>
    ));

    // Follower 1 returns, having adopted the new grant as a watcher would. At
    // first it takes the leader's fence and refuses every record it is
    // missing: however often the session is retried, it is never reported
    // connected, not even between two attempts, so the alert on
    // `vtop_broker_follower_connected` can hold (#727).
    fencing.on.store(true, Ordering::SeqCst);
    returning.adopt_fencing_epoch(epoch);
    down.store(false, Ordering::SeqCst);
    let mut seen_connected = false;
    assert!(
        await_within(Duration::from_secs(10), || {
            seen_connected |= new_set.follower_connected(FOLLOWER_1) != Some(false);
            fencing.appends.load(Ordering::SeqCst) >= 5
        }),
        "the leader must keep retrying the catch-up"
    );
    assert!(
        !seen_connected,
        "a follower that refuses its catch-up must not be reported connected"
    );
    assert_eq!(returning.local_committed_offset(), 5);
    fencing.on.store(false, Ordering::SeqCst);

    produce_at(&new_leader, range.clone(), epoch, 10);
    let expected: Vec<String> = (0..11).map(|sequence| format!("v{sequence}")).collect();
    let caught_up = await_within(Duration::from_secs(10), || {
        returning.local_committed_offset() == 11 && served_values(&returning, 0) == expected
    });
    assert!(
        caught_up,
        "the returning replica must be caught up from the new leader's log: it holds {} \
         record(s) (committed {}) and serves {:?}; the leader holds {:?}",
        returning.next_offset(),
        returning.local_committed_offset(),
        served_values(&returning, 0),
        expected
    );
    assert_eq!(
        returning.epoch_starts(),
        new_leader.epoch_starts(),
        "the caught-up records must be filed under the epochs that wrote them (#640)"
    );
    assert_eq!(
        new_set.follower_below_catch_up_horizon(FOLLOWER_1),
        Some(false)
    );
}

/// A follower comes back with an empty disk. What it confirmed was not with
/// metadata yet, so it gets nothing until it is: with its records back in part, it
/// would look like one that never had more. Where metadata takes no positions, it
/// gets them at once.
#[test]
fn a_follower_whose_disk_went_back_is_filled_once_metadata_has_its_position() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .unwrap();
    let range = range_identity();
    let lease = MetaFencingEpoch::new(FENCING_EPOCH);
    let leader_cert = cert_for_cn(&LEADER.to_string());
    let follower_cert = cert_for_cn(&FOLLOWER_1.to_string());
    let on_a_new_disk = |dir: &TempDir| {
        let follower = InProcessFollower::new(
            FOLLOWER_1,
            open_segment_v2(dir, 0xE1, &range),
            ProducerEpochJournal::open(dir.path().join("epochs")).unwrap(),
            range.clone(),
            FENCING_EPOCH,
            MetaFencingEpoch::new(FENCING_EPOCH),
            ClusterCommittedOffset::new(0),
        );
        Arc::new(follower.unwrap())
    };
    let disks: Vec<TempDir> = (0..4).map(|_| tempfile::tempdir().unwrap()).collect();
    let follower = Arc::new(Replaceable(std::sync::Mutex::new(on_a_new_disk(&disks[1]))));
    let (addr, _serves) = spawn_follower_server(
        &runtime,
        material(&follower_cert, &[&leader_cert]),
        FOLLOWER_1,
        Arc::clone(&follower) as Arc<dyn ReplicaPeerHandler>,
    );
    let replica_set = Arc::new(
        NetworkedReplicaSet::start_on_handle_with_memory(
            runtime.handle().clone(),
            vec![NetworkFollowerConfig {
                node_id: FOLLOWER_1,
                addr,
                host: None,
                server_name: "localhost".to_owned(),
            }],
            material(&leader_cert, &[&follower_cert]),
            FlowControlConfig {
                reconnect_backoff: Duration::from_millis(20),
                ..FlowControlConfig::default()
            },
            None,
        )
        .unwrap(),
    );
    let leader = Arc::new(
        LocalBroker::with_replication(
            open_segment_v2(&disks[0], 0xD1, &range),
            ProducerEpochJournal::open(disks[0].path().join("epochs")).unwrap(),
            range.clone(),
            FENCING_EPOCH,
            lease.clone(),
            LEADER,
            Some(ClusterCommittedOffset::new(0)),
            Some(Arc::clone(&replica_set) as Arc<dyn ReplicaSet>),
        )
        .unwrap(),
    );
    assert!(
        replica_set.reconcile_followers_against(
            Arc::downgrade(&leader) as std::sync::Weak<dyn LeaderLineage>
        )
    );
    let soon = Duration::from_secs(10);
    let link = || replica_set.follower_links()[0];
    assert!(await_within(soon, || link().connected));

    for sequence in 0..3 {
        produce_ok(&leader, range.clone(), sequence);
    }
    let report = || leader.confirmed_positions(FENCING_EPOCH).unwrap();
    let offsets = |report: &vtop_broker::confirmed_positions::PositionsReport| {
        let followers = report.followers.iter();
        let followers: Vec<(Uuid, u64)> = followers
            .map(|follower| (follower.node_uuid, follower.confirmed.offset))
            .collect();
        (report.log_end, report.mark.offset, followers)
    };
    let first = report();
    assert_eq!(offsets(&first), (3, 3, vec![(FOLLOWER_1, 3)]));
    leader.confirmed_positions_recorded(FENCING_EPOCH, Some(&first));
    for sequence in 3..5 {
        produce_ok(&leader, range.clone(), sequence);
    }
    assert!(!link().behind_confirmed);

    *follower.0.lock().unwrap() = on_a_new_disk(&disks[2]);
    assert!(replica_set.force_reconnect(FOLLOWER_1));
    assert!(await_within(soon, || link().behind_confirmed));
    // The leader asks for the renewal that brings the position to metadata.
    let asked = async { tokio::time::timeout(soon, lease.renewal_asked_for()).await };
    assert!(runtime.block_on(asked).is_ok());
    std::thread::sleep(Duration::from_millis(300));
    assert_eq!(follower.now().next_offset(), 0);
    assert!(!link().connected);

    let second = report();
    assert_eq!(offsets(&second), (5, 5, vec![(FOLLOWER_1, 5)]));
    leader.confirmed_positions_recorded(FENCING_EPOCH, Some(&second));
    assert!(await_within(soon, || {
        follower.now().local_committed_offset() == 5 && !link().behind_confirmed
    }));

    // Metadata takes none any more, and has none of the newest record.
    produce_ok(&leader, range.clone(), 5);
    leader.confirmed_positions_recorded(FENCING_EPOCH, None);
    *follower.0.lock().unwrap() = on_a_new_disk(&disks[3]);
    assert!(replica_set.force_reconnect(FOLLOWER_1));
    assert!(await_within(soon, || {
        follower.now().local_committed_offset() == 6 && !link().behind_confirmed
    }));
}

/// #881, the other half: a follower durable only BELOW its leader's log
/// start. Retention reclaimed the records it lacks, so no append can reach
/// it, and log catch-up must say so rather than spin. The leader here stands
/// for one whose retention moved its log start to 10 while follower 1, down,
/// stayed at 5.
///
/// Invariant: the leader flags the follower as behind its catch-up horizon
/// (`vtop_broker_follower_below_catch_up_horizon`), sends it nothing it
/// cannot apply, and the follower's log is untouched.
#[test]
fn a_follower_below_the_leaders_log_start_is_flagged_behind_the_catch_up_horizon() {
    let flow = FlowControlConfig {
        reconnect_backoff: Duration::from_millis(20),
        ack_timeout: Duration::from_millis(500),
        ..FlowControlConfig::default()
    };
    let h = harness_in_format(
        FENCING_EPOCH,
        flow.clone(),
        None,
        None,
        None,
        FollowerAddressing::Resolved,
        None,
        true,
        None,
    );
    let behind = Arc::clone(&h.followers[0]);
    for sequence in 0..5 {
        let _ = produce_ok(&h.leader, h.range.clone(), sequence);
    }
    assert!(
        await_within(Duration::from_secs(5), || behind.local_committed_offset()
            == 5),
        "precondition: follower 1 holds the first five records"
    );
    let NetworkHarness {
        _dirs,
        _runtime: runtime,
        _server_abort,
        range,
        meta,
        leader,
        followers: _followers,
        replica_set,
        cluster_committed,
        follower_configs,
        leader_cert,
        follower_certs,
        follower1_lose_ack: _,
        follower1_fencing: _,
    } = h;
    drop(leader);
    drop(replica_set);

    // A leader whose log starts at 10: everything below was reclaimed.
    let epoch = FENCING_EPOCH + 1;
    meta.set(epoch);
    let dir = tempfile::tempdir().unwrap();
    let log = ActiveSegment::create_v2(
        dir.path().join("range.active"),
        SegmentDescriptorV2 {
            segment_id: Uuid::from_u128(0xF3),
            topic: range.topic.clone(),
            topic_epoch: range.topic_epoch,
            lineage: RangeLineage {
                range_id: range.range_id,
                generation: range.range_generation,
                key_range: KeyRange::full(),
                parents: Vec::new(),
            },
            base_offset: 10,
            segment_generation: 0,
            creation_node_id: LEADER,
            creation_fencing_epoch: epoch,
        },
        SegmentConfigV2::default(),
    )
    .unwrap();
    let new_set = Arc::new(
        NetworkedReplicaSet::start_on_handle_with_memory(
            runtime.handle().clone(),
            vec![follower_configs[0].clone()],
            material(&leader_cert, &[&follower_certs[0], &follower_certs[1]]),
            flow,
            None,
        )
        .unwrap(),
    );
    let new_leader = Arc::new(
        LocalBroker::with_replication(
            log,
            ProducerEpochJournal::open(dir.path().join("epochs")).unwrap(),
            range.clone(),
            epoch,
            meta.clone(),
            LEADER,
            Some(cluster_committed.clone()),
            Some(new_set.clone() as Arc<dyn ReplicaSet>),
        )
        .unwrap(),
    );
    behind.adopt_fencing_epoch(epoch);
    assert!(new_set.reconcile_followers_against(
        Arc::downgrade(&new_leader) as std::sync::Weak<dyn LeaderLineage>
    ));

    assert!(
        await_within(Duration::from_secs(5), || {
            new_set.follower_below_catch_up_horizon(FOLLOWER_1) == Some(true)
        }),
        "a follower durable through 5 under a leader whose log starts at 10 must be flagged \
         behind the catch-up horizon"
    );
    assert_eq!(
        (behind.next_offset(), behind.local_committed_offset()),
        (5, 5),
        "nothing may be appended to a follower the leader cannot catch up"
    );
}

/// #881 soak: a follower refused one member of a replica append batch after
/// appending the members before it, and returned the refusal without
/// committing them. Its tail then ran past its durable offset, and every
/// later append at that offset was refused as "ahead but not durable": the
/// replica was stranded for the rest of the run.
///
/// Invariant: a refused batch leaves the follower consistent - what it
/// appended is durable, and it reports exactly where its log ends.
#[test]
fn a_batch_refused_part_way_leaves_the_follower_durable_through_its_tail() {
    let h = harness();
    let follower = Arc::clone(&h.followers[0]);
    let append = |base: u64, first_sequence: u64| ReplicaAppendRequest {
        range: h.range.clone(),
        fencing_epoch: FENCING_EPOCH,
        leader_node_id: LEADER,
        expected_base_offset: base,
        producer_id: Uuid::from_u128(0xB7),
        producer_epoch: 1,
        first_sequence,
        records: vec![ProduceRecord {
            timestamp_millis: 1_000,
            key: b"k".to_vec(),
            value: format!("r{base}").into_bytes(),
        }],
    };
    // The second member skips a sequence, so the follower refuses it after
    // appending the first.
    let refused = follower.apply_append_batch(&[append(0, 0), append(1, 5)]);
    assert!(refused.is_err(), "the gapped member must be refused");
    assert_eq!(
        (follower.next_offset(), follower.local_committed_offset()),
        (1, 1),
        "the member appended before the refusal must be durable, not left past the durable \
         offset"
    );
    // And the replica takes the next record where it really ends.
    follower.apply_append(&append(1, 1)).unwrap();
    assert_eq!(follower.local_committed_offset(), 2);
}

/// Names the scenario [`child_process_with_refusals`] runs.
const CHILD_SCENARIO: &str = "VTOP_TEST_REFUSAL_SCENARIO";

/// What a leader logs is judged from a process of its own, because every test
/// of this one shares its stderr.
fn leaders_lines_about_refused_appends(scenario: &str) -> Vec<String> {
    lines_with("refused an append", scenario)
}

fn lines_with(text: &str, scenario: &str) -> Vec<String> {
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "child_process_with_refusals", "--nocapture"])
        .env(CHILD_SCENARIO, scenario)
        .output()
        .unwrap();
    let stderr = String::from_utf8_lossy(&output.stderr).into_owned();
    assert!(output.status.success(), "{scenario}: {stderr}");
    stderr
        .lines()
        .filter(|line| line.contains(text))
        .map(str::to_owned)
        .collect()
}

#[test]
fn child_process_with_refusals() {
    match std::env::var(CHILD_SCENARIO).as_deref() {
        Ok("stale producer") => a_leader_admits_a_stale_producer(),
        Ok("takeover") => followers_adopt_an_epoch_late(),
        Ok("without the lease") => followers_know_another_holder(),
        Ok("session without the lease") => sessions_open_without_the_lease(),
        Ok("blind followers") => followers_lose_sight_of_metadata(),
        _ => {}
    }
}

/// One record of `epoch` of the producer, written at `fencing_epoch`.
fn produce_as(
    broker: &LocalBroker,
    range: &RangeIdentity,
    fencing_epoch: u64,
    epoch: u64,
    sequence: u64,
) -> Message {
    let mut frame = produce_frame(range.clone(), sequence, 1, WireDurability::Quorum);
    if let Message::ProduceRequest(request) = &mut frame.message {
        request.fencing_epoch = fencing_epoch;
        request.producer_epoch = epoch;
    }
    broker.handle(Role::Producer, frame).message
}

/// Follower 2 takes over a v1 range without its producer epoch journal, as a
/// replica rebuilt by `vtopctl node repair` does, and admits a session that
/// was already replaced. Follower 1 refuses its record each time it comes.
fn a_leader_admits_a_stale_producer() {
    let h = harness();
    for epoch in [1, 2] {
        let answer = produce_as(&h.leader, &h.range, FENCING_EPOCH, epoch, 0);
        assert!(
            matches!(answer, Message::ProduceResponse(_)),
            "epoch {epoch}: {answer:?}"
        );
    }
    let refusing = Arc::clone(&h.followers[0]);
    let promoted = Arc::clone(&h.followers[1]);
    assert!(
        await_within(Duration::from_secs(5), || {
            refusing.local_committed_offset() == 2 && promoted.local_committed_offset() == 2
        }),
        "precondition: both followers hold both epochs"
    );
    let NetworkHarness {
        _dirs,
        _runtime: runtime,
        _server_abort,
        range,
        meta,
        leader,
        replica_set,
        cluster_committed,
        follower_configs,
        leader_cert,
        follower_certs,
        ..
    } = h;
    drop(leader);
    drop(replica_set);

    let placeholder = tempfile::tempdir().unwrap();
    let (log, _forgotten) = promoted
        .swap_storage(
            open_segment(&placeholder, 0xF2, &range),
            ProducerEpochJournal::open(placeholder.path().join("placeholder")).unwrap(),
        )
        .unwrap();
    let new_set = Arc::new(
        NetworkedReplicaSet::start_on_handle_with_memory(
            runtime.handle().clone(),
            vec![
                follower_configs[0].clone(),
                NetworkFollowerConfig {
                    node_id: LEADER,
                    addr: "127.0.0.1:1".parse().unwrap(),
                    host: None,
                    server_name: "localhost".to_owned(),
                },
            ],
            material(&leader_cert, &[&follower_certs[0], &follower_certs[1]]),
            FlowControlConfig::default(),
            None,
        )
        .unwrap(),
    );
    let new_leader = Arc::new(
        LocalBroker::with_replication(
            log,
            ProducerEpochJournal::open(placeholder.path().join("epochs")).unwrap(),
            range.clone(),
            FENCING_EPOCH,
            meta,
            LEADER,
            Some(cluster_committed),
            Some(new_set.clone() as Arc<dyn ReplicaSet>),
        )
        .unwrap(),
    );
    assert!(new_set.reconcile_followers_against(
        Arc::downgrade(&new_leader) as std::sync::Weak<dyn LeaderLineage>
    ));
    assert!(await_within(Duration::from_secs(5), || {
        new_set.follower_connected(FOLLOWER_1) == Some(true)
    }));

    for attempt in 0..3 {
        let answer = produce_as(&new_leader, &range, FENCING_EPOCH, 1, 1);
        assert!(
            matches!(answer, Message::Error(_)),
            "attempt {attempt}: no majority holds it: {answer:?}"
        );
    }
    assert_eq!(refusing.next_offset(), 2, "the stale record was refused");
}

/// An ordinary epoch change: the leader serves at the new epoch before its
/// followers have adopted it, and they refuse its appends until they do.
fn followers_adopt_an_epoch_late() {
    let h = harness();
    let _ = produce_ok(&h.leader, h.range.clone(), 0);
    // One follower was enough for the quorum; the other must hold it too, or
    // it refuses the record for the epoch below.
    assert!(await_within(Duration::from_secs(5), || {
        h.followers.iter().all(|f| f.next_offset() == 1)
    }));
    let epoch = FENCING_EPOCH + 1;
    h.meta.set(epoch);
    assert!(h.leader.adopt_fencing_epoch(epoch));
    let answer = produce_as(&h.leader, &h.range, epoch, 1, 1);
    assert!(
        matches!(answer, Message::Error(_)),
        "no follower has adopted the epoch: {answer:?}"
    );
    for follower in &h.followers {
        assert_eq!(follower.next_offset(), 1, "the append was refused");
        follower.adopt_fencing_epoch(epoch);
    }
    assert_eq!(produce_at(&h.leader, h.range.clone(), epoch, 1), 1);
}

/// The node metadata names as the lease holder in the two scenarios below.
const HOLDER: Uuid = Uuid::from_u128(0xA8);

/// A leader whose open sessions meet followers that learn, at its own epoch,
/// of another holder: what a certificate that does not name it amounts to.
fn followers_know_another_holder() {
    let h = harness();
    let _ = produce_ok(&h.leader, h.range.clone(), 0);
    assert!(await_within(Duration::from_secs(5), || {
        h.followers.iter().all(|f| f.next_offset() == 1)
    }));
    h.meta.observe_holder(FENCING_EPOCH, HOLDER);
    for attempt in 0..3 {
        let answer = produce_as(&h.leader, &h.range, FENCING_EPOCH, 1, 1);
        assert!(
            matches!(answer, Message::Error(_)),
            "attempt {attempt}: no follower takes it: {answer:?}"
        );
    }
    for follower in &h.followers {
        assert_eq!(follower.next_offset(), 1, "nothing was written");
    }
}

/// The same leader, opening its sessions: the fence that starts one is
/// refused, so none opens.
fn sessions_open_without_the_lease() {
    let h = harness();
    h.meta.observe_holder(FENCING_EPOCH, HOLDER);
    let before = h.meta.writes_refused_not_holder();
    let new_set = NetworkedReplicaSet::start_on_handle_with_memory(
        h._runtime.handle().clone(),
        h.follower_configs.clone(),
        material(
            &h.leader_cert,
            &[&h.follower_certs[0], &h.follower_certs[1]],
        ),
        FlowControlConfig::default(),
        None,
    )
    .unwrap();
    assert!(new_set.reconcile_followers_against(
        Arc::downgrade(&h.leader) as std::sync::Weak<dyn LeaderLineage>
    ));
    // Three refusals from two followers: one of them was asked again, so the
    // leader has read, and logged, that one's first answer.
    assert!(
        await_within(Duration::from_secs(10), || {
            h.meta.writes_refused_not_holder() >= before + 3
        }),
        "the sessions' fences are refused"
    );
    assert_eq!(new_set.follower_connected(FOLLOWER_1), Some(false));
}

/// R8: a leader that its followers do not take for the lease holder gets
/// `Fenced`, which it is silent about in an epoch change. This does not pass,
/// so its own log says why, and what to check.
#[test]
fn a_leader_says_that_a_follower_does_not_take_it_for_the_lease_holder() {
    let lines = leaders_lines_about_refused_appends("without the lease");
    assert_eq!(lines.len(), 2, "one line per follower: {lines:?}");
    for follower in [FOLLOWER_1, FOLLOWER_2] {
        assert!(
            lines
                .iter()
                .any(|line| line.contains(&format!("replica {follower}: it refused an append"))),
            "{follower}: {lines:?}"
        );
    }
    let opening = lines_with("the session fence at epoch", "session without the lease");
    assert!(!opening.is_empty(), "no line about the refused sessions");
    for line in lines.iter().chain(&opening) {
        for part in [
            format!("{LEADER} may not send a"),
            format!("metadata names {HOLDER}"),
            "the CN of its replica certificate is not its node UUID".to_owned(),
        ] {
            assert!(line.contains(&part), "{part}: {line}");
        }
    }
}

/// A write that gets no majority because a follower knows a newer epoch of
/// its producer left no reason in any log: the follower logs no refusal, and
/// the leader took every `Fenced` for an epoch change (#727).
#[test]
fn a_leader_says_why_a_follower_refuses_a_stale_producer() {
    // The first refusal can be of the round or of the leader's log: the session
    // that was open when the leader was attached ends at any time after that
    // (`reconcile_followers_against`), and the next one sends the record from
    // the log. The two lines share a rate limit.
    let lines = lines_with("it refused a", "stale producer");
    assert_eq!(lines.len(), 1, "one line for three refusals: {lines:?}");
    for part in [
        FOLLOWER_1.to_string(),
        format!("events.v1/{}", range_identity().range_id),
        format!("producer {PRODUCER} epoch 1 is fenced"),
        "epoch 2".to_owned(),
    ] {
        assert!(lines[0].contains(&part), "{part}: {lines:?}");
    }
}

/// Both followers fail a read of the lease under a healthy leader, and refuse
/// its write; then they read it again.
fn followers_lose_sight_of_metadata() {
    let view = MetaFencingEpoch::new(FENCING_EPOCH);
    let h = harness_in_format(
        FENCING_EPOCH,
        FlowControlConfig::default(),
        None,
        None,
        None,
        FollowerAddressing::Resolved,
        None,
        false,
        Some(view.clone()),
    );
    let _ = produce_ok(&h.leader, h.range.clone(), 0);
    let all_hold = |records: u64| {
        await_within(Duration::from_secs(10), || {
            h.followers.iter().all(|f| f.next_offset() == records)
        })
    };
    assert!(all_hold(1));
    view.suspend(FENCING_EPOCH);
    let answer = produce_as(&h.leader, &h.range, FENCING_EPOCH, 1, 1);
    assert!(
        matches!(answer, Message::Error(_)),
        "no follower takes it: {answer:?}"
    );
    assert!(all_hold(1), "the append was refused");
    assert!(
        view.writes_refused_view_inactive() >= 2,
        "one or more from each follower: {}",
        view.writes_refused_view_inactive()
    );
    view.set(FENCING_EPOCH);
    // The next write does not continue where the followers' logs end, so it is
    // refused too, and that brings them what they missed.
    let _ = produce_as(&h.leader, &h.range, FENCING_EPOCH, 1, 2);
    assert!(all_hold(3), "the followers get both records");
}

/// A write that found no quorum, because the followers could not read the lease
/// from metadata, left no trace of the reason: not at the leader, not at the
/// followers (#727).
#[test]
fn a_refusal_for_an_inactive_lease_view_is_logged_on_both_sides_and_so_is_its_end() {
    let lines = lines_with("replica ", "blind followers");
    let said = |parts: &[&str]| {
        lines
            .iter()
            .filter(|line| parts.iter().all(|part| line.contains(part)))
            .count()
    };
    for follower in [FOLLOWER_1, FOLLOWER_2] {
        let at_the_leader = format!("replica {follower}: it refused an append");
        assert_eq!(
            said(&[&at_the_leader, "follower lease is inactive"]),
            1,
            "{lines:?}"
        );
        assert!(
            said(&[&at_the_leader, "The session is opened again"]) >= 1,
            "{lines:?}"
        );
        let at_the_follower = format!("replica {follower} of range events.v1/");
        assert_eq!(
            said(&[&at_the_follower, "refused a", "has been inactive for"]),
            1,
            "{lines:?}"
        );
    }
    assert_eq!(said(&["is active again", "It refused"]), 1, "{lines:?}");
}

#[test]
fn a_leader_logs_no_refusal_while_followers_adopt_a_new_epoch() {
    assert_eq!(
        leaders_lines_about_refused_appends("takeover"),
        Vec::<String>::new()
    );
}
