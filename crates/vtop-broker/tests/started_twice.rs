//! A leader that is started again twice, and a follower that was away and
//! kept two records the leader lost.
//!
//! 1. The leader wrote A and B at the two offsets after the shared records.
//!    They reached one follower only and the leader's own copy did not survive.
//! 2. The leader starts again, without that follower. S and T go to the same
//!    two offsets and are acknowledged by the leader and the other follower.
//! 3. The leader starts again, so it has nothing queued, and the first follower
//!    is the only one there.
//!
//! Safety: whatever is acknowledged from then on counts that follower only once
//! it holds S and T. `epochs` is the fencing epoch the leader has in each of
//! its three runs. With a configured epoch all three are the same, and a fence
//! cannot tell A from S: the leader has to compare the records.
//!
//! The other tests are about that comparison: what it may not miss, whom it may
//! not keep out, what it may not count, and how much it sends again.

use rcgen::{CertificateParams, DistinguishedName, DnType, KeyPair};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};
use std::net::SocketAddr;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::sync::Mutex;
use std::time::{Duration, Instant};
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::runtime::Runtime;
use uuid::Uuid;
use vtop_broker::committed_floor::CommittedFloorFile;
use vtop_broker::compare_replicas::{compare, Found, Mark, Options, Outcome};
use vtop_broker::fencing_epochs::{EpochStart, FencingEpochJournal};
use vtop_broker::inherited::FencedHistory;
use vtop_broker::lease_term::{LeaseExpiry, LeaseTerm, Moment};
use vtop_broker::replication::{
    CatchUpRead, ClusterCommittedOffset, FlowControlConfig, InProcessFollower, LeaderLineage,
    LeaderLineageSnapshot, NetworkFollowerConfig, NetworkedReplicaSet, ReplicaPeerHandler,
    ReplicaPeerServer, ReplicaSet, ReplicaStatusClient, ReplicaTlsMaterial, SessionStatus,
};
use vtop_broker::{LocalBroker, MetaFencingEpoch, ProducerEpochJournal};
use vtop_log::{
    ActiveSegment, KeyRange, RangeLineage, SegmentConfig, SegmentConfigV2, SegmentDescriptor,
    SegmentDescriptorV2,
};
use vtop_protocol::{
    read_frame, write_frame, CommittedHwmUpdate, Durability as WireDurability, ErrorCode, Message,
    ProduceRecord, ProduceRequest, ProtocolLimits, RangeIdentity, ReplicaAppendRequest,
    ReplicaAppendResponse, ReplicaFenceResponse, ReplicaStatusResponse, Role, WireFrame,
    REPLICA_COMPARE_STREAM,
};

const LEADER: Uuid = Uuid::from_u128(0xA1);
const FOLLOWERS: [Uuid; 2] = [Uuid::from_u128(0xA2), Uuid::from_u128(0xA3)];
/// The follower that was away, and the one that was there.
const AWAY: usize = 0;
const THERE: usize = 1;
const PRODUCER: Uuid = Uuid::from_u128(0xB1);
/// The one that writes after the second restart: no sequence ties it to S and T.
const OTHER_PRODUCER: Uuid = Uuid::from_u128(0xB3);
const LOST_PRODUCER: Uuid = Uuid::from_u128(0xB2);
const EPOCH: u64 = 18;
/// Records every replica holds before the leader first stops.
const SHARED: u64 = 5;

fn range_identity() -> RangeIdentity {
    RangeIdentity {
        topic: "events.v1".to_owned(),
        topic_epoch: 1,
        range_id: Uuid::from_u128(0xC1),
        range_generation: 0,
    }
}

/// A log in the v2 format, or in v1, the default writer: a v1 frame stores
/// the producer identity merged with its epoch, so it is the harder case for
/// re-sending a record.
fn create_segment(
    dir: &TempDir,
    segment_id: u128,
    range: &RangeIdentity,
    v2: bool,
    base_offset: u64,
) -> ActiveSegment {
    let lineage = RangeLineage {
        range_id: range.range_id,
        generation: range.range_generation,
        key_range: KeyRange::full(),
        parents: Vec::new(),
    };
    let path = dir.path().join("range.active");
    if v2 {
        ActiveSegment::create_v2(
            path,
            SegmentDescriptorV2 {
                segment_id: Uuid::from_u128(segment_id),
                topic: range.topic.clone(),
                topic_epoch: range.topic_epoch,
                lineage,
                base_offset,
                segment_generation: 0,
                creation_node_id: LEADER,
                creation_fencing_epoch: EPOCH,
            },
            SegmentConfigV2::default(),
        )
        .unwrap()
    } else {
        ActiveSegment::create(
            path,
            SegmentDescriptor {
                segment_id: Uuid::from_u128(segment_id),
                topic: range.topic.clone(),
                topic_epoch: range.topic_epoch,
                lineage,
                base_offset,
            },
            SegmentConfig::default(),
        )
        .unwrap()
    }
}

struct Cert {
    cert: CertificateDer<'static>,
    key: PrivatePkcs8KeyDer<'static>,
}

fn cert_for(node: Uuid) -> Cert {
    let key = KeyPair::generate().unwrap();
    let mut params = CertificateParams::new(vec!["localhost".to_owned()]).unwrap();
    params.distinguished_name = DistinguishedName::new();
    params
        .distinguished_name
        .push(DnType::CommonName, node.to_string());
    let cert = params.self_signed(&key).unwrap();
    Cert {
        cert: cert.der().clone(),
        key: PrivatePkcs8KeyDer::from(key.serialize_der()),
    }
}

fn material(identity: &Cert, trust: &[&Cert]) -> ReplicaTlsMaterial {
    let mut trust_roots = rustls::RootCertStore::empty();
    for peer in trust {
        trust_roots.add(peer.cert.clone()).unwrap();
    }
    ReplicaTlsMaterial {
        certificate_chain: vec![identity.cert.clone()],
        private_key: PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(
            identity.key.secret_pkcs8_der().to_vec(),
        )),
        trust_roots,
    }
}

fn await_within(deadline: Duration, mut condition: impl FnMut() -> bool) -> bool {
    let end = std::time::Instant::now() + deadline;
    loop {
        if condition() {
            return true;
        }
        if std::time::Instant::now() >= end {
            return false;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// Drop `shared` once nothing else uses it.
fn await_unshared<T>(mut shared: Arc<T>, what: &str) {
    let end = Instant::now() + Duration::from_secs(10);
    loop {
        match Arc::try_unwrap(shared) {
            Ok(last) => return drop(last),
            Err(still) => shared = still,
        }
        assert!(Instant::now() < end, "{what} is still in use");
        std::thread::sleep(Duration::from_millis(10));
    }
}

fn history(dir: &Path) -> FencingEpochJournal {
    FencingEpochJournal::open(dir.join("fencing-epochs")).unwrap()
}

fn values(follower: &InProcessFollower) -> Vec<String> {
    follower
        .fetch(0, usize::MAX, 64)
        .map(|batch| {
            let records = batch.records.iter();
            records
                .map(|held| String::from_utf8_lossy(&held.record.value).into_owned())
                .collect()
        })
        .unwrap_or_default()
}

fn record(value: &str) -> ProduceRecord {
    ProduceRecord {
        timestamp_millis: 1_000,
        key: b"k".to_vec(),
        value: value.as_bytes().to_vec(),
    }
}

type Refusal = (ErrorCode, String);

/// A follower as the leader sees it over the network. It notes the records it
/// is sent, to append or to compare, as (first offset, end, bytes of the
/// values).
struct Peer {
    inner: Arc<InProcessFollower>,
    sent: Mutex<Vec<(u64, u64, usize)>>,
    /// How many sessions it told where a comparison begins.
    compared_from: AtomicUsize,
    /// A release that answers every status request the same way.
    predates_the_session_status: bool,
    /// How long a comparison takes for each byte it is sent, as over a slow
    /// link.
    per_byte: Duration,
}

impl Peer {
    fn new(inner: &Arc<InProcessFollower>, predates_the_session_status: bool) -> Arc<Self> {
        Arc::new(Self {
            inner: Arc::clone(inner),
            sent: Mutex::new(Vec::new()),
            compared_from: AtomicUsize::new(0),
            predates_the_session_status,
            per_byte: Duration::ZERO,
        })
    }

    fn slow(inner: &Arc<InProcessFollower>, per_byte: Duration) -> Arc<Self> {
        let mut peer = Self::new(inner, false);
        Arc::get_mut(&mut peer).unwrap().per_byte = per_byte;
        peer
    }

    fn note(&self, requests: &[ReplicaAppendRequest]) {
        let mut sent = self.sent.lock().unwrap();
        sent.extend(requests.iter().map(|request| {
            let base = request.expected_base_offset;
            let bytes = request.records.iter().map(|record| record.value.len());
            (base, base + request.records.len() as u64, bytes.sum())
        }));
    }

    /// (records, bytes) sent since the last call.
    fn take_sent(&self) -> (u64, usize) {
        let sent = std::mem::take(&mut *self.sent.lock().unwrap());
        (
            sent.iter().map(|(base, end, _)| end - base).sum(),
            sent.iter().map(|(_, _, bytes)| bytes).sum(),
        )
    }
}

impl ReplicaPeerHandler for Peer {
    fn node_id(&self) -> Uuid {
        self.inner.node_id()
    }

    fn apply_append(
        &self,
        peer: Option<Uuid>,
        request: &ReplicaAppendRequest,
    ) -> Result<ReplicaAppendResponse, Refusal> {
        self.note(std::slice::from_ref(request));
        self.inner.apply_append_sent_by(peer, request)
    }

    fn apply_append_batch(
        &self,
        peer: Option<Uuid>,
        requests: &[ReplicaAppendRequest],
    ) -> Result<ReplicaAppendResponse, Refusal> {
        self.note(requests);
        self.inner.apply_append_batch_sent_by(peer, requests)
    }

    fn observe_hwm(&self, peer: Option<Uuid>, update: &CommittedHwmUpdate) -> Result<(), Refusal> {
        self.inner.observe_hwm_sent_by(peer, update)
    }

    fn status(&self, range: &RangeIdentity) -> Result<ReplicaStatusResponse, Refusal> {
        self.inner.status(range)
    }

    fn session_status(&self, range: &RangeIdentity) -> Result<SessionStatus, Refusal> {
        if self.predates_the_session_status {
            let status = self.inner.status(range)?;
            return Ok(SessionStatus {
                compare_from: status.local_committed_offset,
                durable: status.next_offset,
                acknowledged_there: false,
            });
        }
        let status = ReplicaPeerHandler::session_status(self.inner.as_ref(), range);
        self.compared_from.fetch_add(1, Ordering::SeqCst);
        status
    }

    fn compare(
        &self,
        peer: Option<Uuid>,
        requests: &[ReplicaAppendRequest],
    ) -> Result<ReplicaAppendResponse, Refusal> {
        assert!(!self.predates_the_session_status, "it cannot answer this");
        self.note(requests);
        let records = requests.iter().flat_map(|request| &request.records);
        let bytes: usize = records.map(|record| record.value.len()).sum();
        std::thread::sleep(self.per_byte * bytes as u32);
        self.inner.compare_sent_by(peer, requests)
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

/// What a follower's session asks in place of the leader itself.
type Stand = fn(std::sync::Weak<LocalBroker>) -> Arc<dyn LeaderLineage>;

/// A leader that cannot read its log back for a follower.
struct Unreadable(std::sync::Weak<LocalBroker>);

impl LeaderLineage for Unreadable {
    fn leader_lineage(&self) -> Option<LeaderLineageSnapshot> {
        self.0.upgrade()?.leader_lineage()
    }

    fn read_catch_up(&self, _from: u64, _max_bytes: usize) -> CatchUpRead {
        CatchUpRead::Unavailable("the disk refuses the read".to_owned())
    }

    fn read_to_compare(&self, from: u64, max_bytes: usize) -> CatchUpRead {
        self.read_catch_up(from, max_bytes)
    }
}

/// A follower on what `dir` holds, wired as `data_node` wires it.
fn follower_on(
    dir: &Path,
    node: Uuid,
    log: ActiveSegment,
    range: &RangeIdentity,
    meta: &MetaFencingEpoch,
) -> Arc<InProcessFollower> {
    let follower = follower_at(EPOCH, dir, node, log, range, meta);
    follower.adopt_fencing_epoch(EPOCH);
    follower
}

/// [`follower_on`], with `epoch` in its configuration, that nothing adopts.
fn follower_at(
    epoch: u64,
    dir: &Path,
    node: Uuid,
    log: ActiveSegment,
    range: &RangeIdentity,
    meta: &MetaFencingEpoch,
) -> Arc<InProcessFollower> {
    let mark = CommittedFloorFile::open(dir.join("committed-floor")).unwrap();
    let follower = InProcessFollower::new(
        node,
        log,
        ProducerEpochJournal::open(dir.join("epochs")).unwrap(),
        range.clone(),
        epoch,
        meta.clone(),
        ClusterCommittedOffset::new(mark.floor()),
    )
    .unwrap();
    follower.set_fencing_epoch_journal(history(dir));
    follower.set_committed_floor(mark);
    Arc::new(follower)
}

/// One connection of [`Cluster::serve_through`] that carries no answer for as
/// long as `loses` is set, and drops after that.
async fn carry(leader: TcpStream, follower: TcpStream, loses: Arc<AtomicBool>) {
    let (mut from_leader, mut to_leader) = leader.into_split();
    let (mut from_follower, mut to_follower) = follower.into_split();
    let answers = async {
        let mut answer = vec![0; 4096];
        let mut lost = false;
        loop {
            tokio::select! {
                read = from_follower.read(&mut answer) => match read {
                    Ok(bytes) if bytes > 0 && loses.load(Ordering::SeqCst) => lost = true,
                    Ok(bytes) if bytes > 0 && !lost => {
                        if to_leader.write_all(&answer[..bytes]).await.is_err() {
                            return;
                        }
                    }
                    _ => return,
                },
                _ = tokio::time::sleep(Duration::from_millis(10)), if lost => {
                    if !loses.load(Ordering::SeqCst) {
                        return;
                    }
                }
            }
        }
    };
    tokio::select! {
        _ = tokio::io::copy(&mut from_leader, &mut to_follower) => {}
        _ = answers => {}
    }
}

/// One connection of [`Cluster::serve_through`] to a follower of an older
/// release. It repeats the stream id of the status request, and it can say that
/// its log ends above what it committed, as while a group waits for its fsync.
async fn carry_as_older(leader: TcpStream, follower: TcpStream) {
    let (mut from_leader, mut to_leader) = leader.into_split();
    let (mut from_follower, mut to_follower) = follower.into_split();
    let limits = ProtocolLimits::default();
    let answers = async {
        while let Ok(Some(mut answer)) = read_frame(&mut from_follower, limits).await {
            if let Message::ReplicaStatusResponse(status) = &mut answer.message {
                status.next_offset += 1;
                answer.stream_id = REPLICA_COMPARE_STREAM;
            }
            if write_frame(&mut to_leader, &answer, limits).await.is_err() {
                return;
            }
        }
    };
    tokio::select! {
        _ = tokio::io::copy(&mut from_leader, &mut to_follower) => {}
        _ = answers => {}
    }
}

struct Cluster {
    runtime: Runtime,
    range: RangeIdentity,
    v2: bool,
    plaintext: bool,
    /// The followers connect before the leader is attached to its replica set,
    /// as they do in `data_node`, which waits for them first.
    connect_first: bool,
    /// The range has no lease: the epoch of a run is in the configuration of
    /// its nodes, which start at it and never adopt it.
    without_a_lease: bool,
    /// The leader has its epoch from a lease of this term, which the view reads.
    term: Option<LeaseTerm>,
    /// The leader's role follows that lease.
    candidate: bool,
    leader_dir: TempDir,
    dirs: Vec<TempDir>,
    followers: Vec<Arc<InProcessFollower>>,
    metas: Vec<MetaFencingEpoch>,
    certs: [Cert; 3],
}

/// One run of the leader process, wired as `data_node` wires it.
struct Run {
    leader: Arc<LocalBroker>,
    /// What the follower sessions reconcile against, where it is not `leader`.
    _lineage: Option<Arc<dyn LeaderLineage>>,
    replicas: Arc<NetworkedReplicaSet>,
    /// The followers' addresses, kept for one that is served later.
    listeners: Vec<std::net::TcpListener>,
    servers: Vec<Option<tokio::task::AbortHandle>>,
    epoch: u64,
}

impl Cluster {
    fn new(v2: bool) -> Self {
        let range = range_identity();
        let mut dirs = Vec::new();
        let mut followers = Vec::new();
        let mut metas = Vec::new();
        for (index, node) in FOLLOWERS.into_iter().enumerate() {
            let dir = tempfile::tempdir().unwrap();
            let meta = MetaFencingEpoch::new(EPOCH);
            let log = create_segment(&dir, 0xE1 + index as u128, &range, v2, 0);
            followers.push(follower_on(dir.path(), node, log, &range, &meta));
            metas.push(meta);
            dirs.push(dir);
        }
        let leader_dir = tempfile::tempdir().unwrap();
        drop(create_segment(&leader_dir, 0xD1, &range, v2, 0));
        Self {
            runtime: tokio::runtime::Builder::new_multi_thread()
                .worker_threads(4)
                .enable_all()
                .build()
                .unwrap(),
            range,
            v2,
            plaintext: false,
            connect_first: false,
            without_a_lease: false,
            term: None,
            candidate: false,
            leader_dir,
            dirs,
            followers,
            metas,
            certs: [
                cert_for(LEADER),
                cert_for(FOLLOWERS[0]),
                cert_for(FOLLOWERS[1]),
            ],
        }
    }

    /// Start the leader on what its disk holds, at `epoch`, with the followers
    /// named in `up` there. They know the epoch, as their lease watcher sees it.
    fn start(&self, epoch: u64, up: &[usize]) -> Run {
        self.start_behind(epoch, up, None)
    }

    /// [`Self::start`], with `stand` between the leader and its sessions.
    fn start_behind(&self, epoch: u64, up: &[usize], stand: Option<Stand>) -> Run {
        let mut configs = Vec::new();
        let mut listeners = Vec::new();
        for node_id in FOLLOWERS {
            let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            listener.set_nonblocking(true).unwrap();
            let addr: SocketAddr = listener.local_addr().unwrap();
            listeners.push(listener);
            configs.push(NetworkFollowerConfig {
                node_id,
                addr,
                host: None,
                server_name: "localhost".to_owned(),
            });
        }
        let handle = self.runtime.handle().clone();
        let flow = FlowControlConfig {
            reconnect_backoff: Duration::from_millis(50),
            ack_timeout: Duration::from_millis(500),
            ..FlowControlConfig::default()
        };
        let replicas = if self.plaintext {
            NetworkedReplicaSet::start_plaintext_on_handle(handle, configs, flow, None)
        } else {
            let tls = material(&self.certs[0], &[&self.certs[1], &self.certs[2]]);
            NetworkedReplicaSet::start_on_handle(handle, configs, tls, flow)
        };
        let replicas = Arc::new(replicas.unwrap());
        let dir = self.leader_dir.path();
        let leader = Arc::new(
            LocalBroker::with_replication(
                ActiveSegment::recover(dir.join("range.active")).unwrap(),
                ProducerEpochJournal::open(dir.join("epochs")).unwrap(),
                self.range.clone(),
                if self.without_a_lease { epoch } else { EPOCH },
                self.leader_view(epoch),
                LEADER,
                Some(ClusterCommittedOffset::new(0)),
                Some(replicas.clone() as Arc<dyn ReplicaSet>),
            )
            .unwrap(),
        );
        leader.set_fencing_epoch_journal(history(dir));
        if !self.without_a_lease {
            leader.adopt_fencing_epoch(epoch);
        }
        let stand = stand.map(|stand| stand(Arc::downgrade(&leader)));
        let lineage = match &stand {
            Some(lineage) => Arc::downgrade(lineage),
            None => Arc::downgrade(&leader) as std::sync::Weak<dyn LeaderLineage>,
        };
        let mut run = Run {
            leader,
            _lineage: stand,
            replicas,
            listeners,
            servers: vec![None, None],
            epoch,
        };
        let attach = |run: &Run| {
            assert!(run.replicas.reconcile_followers_against(lineage));
        };
        if self.connect_first {
            self.serve_all(&mut run, up);
            let connected = || up.iter().all(|index| run.connected(*index));
            assert!(await_within(Duration::from_secs(10), connected));
            attach(&run);
        } else {
            attach(&run);
            self.serve_all(&mut run, up);
        }
        // The leader says so once a majority holds its marker, on a v2 range.
        if self.v2 && up.contains(&THERE) {
            run.marker();
        }
        run
    }

    fn leader_view(&self, epoch: u64) -> MetaFencingEpoch {
        let Some(term) = self.term else {
            return MetaFencingEpoch::new(epoch);
        };
        let view = MetaFencingEpoch::new_inactive(0);
        if self.candidate {
            view.another_node_can_lead();
        }
        view.observe_holder(epoch, LEADER);
        view.observe_term(epoch, term);
        view.set(epoch);
        view
    }

    fn serve_all(&self, run: &mut Run, up: &[usize]) {
        for index in up {
            self.serve(run, *index, Peer::new(&self.followers[*index], false));
        }
    }

    /// Bring follower `index` up, answering as `peer` does.
    fn serve(&self, run: &mut Run, index: usize, peer: Arc<Peer>) {
        if !self.without_a_lease {
            self.followers[index].adopt_fencing_epoch(run.epoch);
            self.metas[index].set(run.epoch);
        }
        let tls = material(&self.certs[index + 1], &[&self.certs[0]]);
        let server = if self.plaintext {
            ReplicaPeerServer::plaintext(FOLLOWERS[index], peer)
        } else {
            ReplicaPeerServer::new(tls, FOLLOWERS[index], peer).unwrap()
        };
        let listener = run.listeners[index].try_clone().unwrap();
        let task = self.runtime.spawn(async move {
            let listener = TcpListener::from_std(listener).unwrap();
            let (_shutdown, shutdown_rx) = tokio::sync::oneshot::channel();
            let _ = server.serve(listener, shutdown_rx).await;
        });
        run.servers[index] = Some(task.abort_handle());
    }

    /// [`Self::serve`], over a network that carries each connection as `carry`
    /// does, from the leader's end to the follower's.
    fn serve_through<F>(
        &self,
        run: &mut Run,
        index: usize,
        peer: Arc<Peer>,
        carry: impl Fn(TcpStream, TcpStream) -> F + Send + 'static,
    ) where
        F: std::future::Future<Output = ()> + Send + 'static,
    {
        let inner = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        inner.set_nonblocking(true).unwrap();
        let follower = inner.local_addr().unwrap();
        let outer = std::mem::replace(&mut run.listeners[index], inner);
        self.serve(run, index, peer);
        self.runtime.spawn(async move {
            let outer = TcpListener::from_std(outer).unwrap();
            while let Ok((leader, _)) = outer.accept().await {
                let follower = TcpStream::connect(follower).await.unwrap();
                tokio::spawn(carry(leader, follower));
            }
        });
    }

    /// `kill -9` of follower `index`, and the process that starts on its disk.
    fn restart_follower(&mut self, run: &mut Run, index: usize) {
        if let Some(server) = run.servers[index].take() {
            server.abort();
        }
        let old = self.followers.remove(index);
        await_unshared(old, "the follower");
        let dir = self.dirs[index].path();
        let log = ActiveSegment::recover(dir.join("range.active")).unwrap();
        let node = FOLLOWERS[index];
        let new = follower_on(dir, node, log, &self.range, &self.metas[index]);
        self.followers.insert(index, new);
    }

    /// Stop follower `index`, and start it with `epoch` in its configuration.
    fn configure(&mut self, index: usize, epoch: u64) {
        await_unshared(self.followers.remove(index), "the follower");
        self.metas[index] = MetaFencingEpoch::new(epoch);
        let dir = self.dirs[index].path();
        let log = ActiveSegment::recover(dir.join("range.active")).unwrap();
        let (node, meta) = (FOLLOWERS[index], &self.metas[index]);
        let new = follower_at(epoch, dir, node, log, &self.range, meta);
        self.followers.insert(index, new);
    }

    /// `kill -9`: nothing of the process is left but its disk.
    fn stop(&self, run: Run) {
        let Run {
            leader,
            replicas,
            servers,
            ..
        } = run;
        servers.iter().flatten().for_each(|server| server.abort());
        await_unshared(leader, "the leader");
        drop(replicas);
    }
}

impl Run {
    /// Ask the leader once to write one record.
    fn produce(
        &self,
        range: &RangeIdentity,
        producer_id: Uuid,
        sequence: u64,
        value: &str,
    ) -> Message {
        self.produce_all(range, producer_id, sequence, &[value])
    }

    /// Ask the leader once to write `values` in one request.
    fn produce_all(
        &self,
        range: &RangeIdentity,
        producer_id: Uuid,
        sequence: u64,
        values: &[&str],
    ) -> Message {
        let frame = WireFrame {
            request_id: sequence + 1,
            stream_id: 1,
            message: Message::ProduceRequest(ProduceRequest {
                range: range.clone(),
                fencing_epoch: self.epoch,
                producer_id,
                producer_epoch: 1,
                first_sequence: sequence,
                durability: WireDurability::Quorum,
                records: values.iter().map(|value| record(value)).collect(),
            }),
        };
        self.leader.handle(Role::Producer, frame).message
    }

    /// Write one record until a majority has it.
    fn write(&self, range: &RangeIdentity, producer_id: Uuid, sequence: u64, value: &str) {
        self.write_all(range, producer_id, sequence, &[value]);
    }

    /// Write `values` in one request until a majority has it.
    fn write_all(&self, range: &RangeIdentity, producer_id: Uuid, sequence: u64, values: &[&str]) {
        let end = Instant::now() + Duration::from_secs(20);
        loop {
            match self.produce_all(range, producer_id, sequence, values) {
                Message::ProduceResponse(_) => return,
                Message::Error(error) if error.retryable && Instant::now() < end => {
                    std::thread::sleep(Duration::from_millis(50));
                }
                other => panic!("{values:?} was not acknowledged: {other:?}"),
            }
        }
    }

    /// For three seconds nothing is acknowledged on the word of the follower
    /// that was away, and it has no session at the end.
    fn assert_it_counts_for_nothing(&self, range: &RangeIdentity) {
        let end = Instant::now() + Duration::from_secs(3);
        while Instant::now() < end {
            let answer = self.produce(range, OTHER_PRODUCER, 0, "U");
            assert!(
                matches!(&answer, Message::Error(error) if error.retryable),
                "acknowledged on the word of a follower that was not compared: {answer:?}"
            );
        }
        let gone = await_within(Duration::from_secs(5), || !self.connected(AWAY));
        assert!(gone, "it has a session");
    }

    fn connected(&self, index: usize) -> bool {
        self.replicas.follower_connected(FOLLOWERS[index]) == Some(true)
    }

    fn marker(&self) {
        let end = Instant::now() + Duration::from_secs(20);
        while let Err(error) = self.leader.publish_boundary_marker(self.epoch) {
            assert!(Instant::now() < end, "no majority for the marker: {error}");
            std::thread::sleep(Duration::from_millis(50));
        }
    }
}

fn shared() -> Vec<String> {
    (0..SHARED).map(|s| format!("shared-{s}")).collect()
}

/// A first run of the leader at `epoch`, that every replica has [`SHARED`]
/// records of. Returns where they end.
fn first_run(cluster: &Cluster, epoch: u64) -> u64 {
    let first = cluster.start(epoch, &[AWAY, THERE]);
    for (sequence, value) in (0..).zip(shared()) {
        first.write(&cluster.range, PRODUCER, sequence, &value);
    }
    let base = first.leader.local_offsets().0;
    assert!(
        await_within(Duration::from_secs(10), || {
            cluster
                .followers
                .iter()
                .all(|follower| follower.local_committed_offset() == base)
        }),
        "precondition: every replica holds the shared records"
    );
    cluster.stop(first);
    base
}

/// The follower that was away gets a record of `producer` at `offset`, from the
/// first run, that the leader's own disk does not have.
fn lost_by_the_leader(
    cluster: &Cluster,
    epoch: u64,
    offset: u64,
    producer: Uuid,
    sequence: u64,
    value: &str,
) {
    cluster.followers[AWAY]
        .apply_append(&ReplicaAppendRequest {
            range: cluster.range.clone(),
            fencing_epoch: epoch,
            leader_node_id: LEADER,
            expected_base_offset: offset,
            producer_id: producer,
            producer_epoch: 1,
            first_sequence: sequence,
            records: vec![record(value)],
        })
        .unwrap();
}

/// Something was acknowledged on the word of the follower that was away: it has
/// to hold every record acknowledged so far.
fn assert_it_holds(cluster: &Cluster, acknowledged: &[String]) {
    let away = &cluster.followers[AWAY];
    let holds = await_within(Duration::from_secs(5), || values(away) == acknowledged);
    assert!(
        holds,
        "LOST: the follower that made the majority serves {:?} (log end {}), and acknowledged \
         were {acknowledged:?}",
        values(away),
        away.next_offset(),
    );
}

/// The sequence at the top of this file, up to where the leader starts a third
/// time. Returns what is acknowledged by then.
fn until_the_third_start(cluster: &Cluster, epochs: [u64; 2]) -> Vec<String> {
    first_run_and_two_lost_records(cluster, epochs[0]);

    let second = cluster.start(epochs[1], &[THERE]);
    second.write(&cluster.range, PRODUCER, SHARED, "S");
    second.write(&cluster.range, PRODUCER, SHARED + 1, "T");
    cluster.stop(second);

    let mut acknowledged = shared();
    acknowledged.extend(["S".to_owned(), "T".to_owned()]);
    acknowledged
}

/// Returns where the leader's log ends.
fn first_run_and_two_lost_records(cluster: &Cluster, epoch: u64) -> u64 {
    let base = first_run(cluster, epoch);
    lost_by_the_leader(cluster, epoch, base, LOST_PRODUCER, 0, "A");
    lost_by_the_leader(cluster, epoch, base + 1, LOST_PRODUCER, 1, "B");
    base
}

/// A follower knows that records up to `mark` were acknowledged.
fn it_knows_the_mark(cluster: &Cluster, epoch: u64, mark: u64) {
    let follower = &cluster.followers[AWAY];
    follower
        .observe_hwm(&CommittedHwmUpdate {
            range: cluster.range.clone(),
            fencing_epoch: epoch,
            committed_high_watermark: mark,
        })
        .unwrap();
    assert_eq!(follower.cluster_committed().get(), mark);
}

/// What an operator can see of it from the two directories, before anything
/// is started or rebuilt: each side has two records that the other lacks. The
/// follower knew its own two to be acknowledged.
#[test]
fn the_directories_show_which_records_only_one_side_has() {
    for v2 in [false, true] {
        let cluster = Cluster::new(v2);
        let base = first_run_and_two_lost_records(&cluster, EPOCH);
        // The follower stores it itself. Its session from the first run may
        // still have a write of an older mark under way, and that would replace
        // one that is put in the file beside it.
        it_knows_the_mark(&cluster, EPOCH, base + 2);
        cluster.followers[AWAY].quiesce().unwrap();
        let second = cluster.start(EPOCH, &[THERE]);
        second.write(&cluster.range, PRODUCER, SHARED, "S");
        second.write(&cluster.range, PRODUCER, SHARED + 1, "T");
        cluster.stop(second);

        let directories = [cluster.leader_dir.path(), cluster.dirs[AWAY].path()];
        let env = vtop_log::env::Env::real();
        let comparison = compare(&env, directories, Options::default()).unwrap();
        assert_eq!(comparison.outcome(), Outcome::BothHaveMore, "v2: {v2}");
        assert_eq!(comparison.first_difference, Some(base));
        let [leader, away] = &comparison.sides;
        assert_eq!(away.mark, Mark::Stored(base + 2));
        assert_eq!(leader.counts.missing_there(), 2);
        assert_eq!(away.counts.missing_there(), 2);
        assert_eq!(away.counts.missing_below_a_mark, 2);
        let lost: Vec<_> = comparison
            .differences
            .iter()
            .filter(|record| record.side == 1)
            .map(|record| {
                (
                    record.offset,
                    record.producer,
                    record.sequence,
                    record.found,
                )
            })
            .collect();
        let producer = Some((LOST_PRODUCER, 1));
        assert_eq!(
            lost,
            [
                (base, producer, 0, Found::OnlyHere),
                (base + 1, producer, 1, Found::OnlyHere)
            ]
        );
    }
}

/// `quiet`: nothing is written after the second restart, and the leader only
/// sends its marker.
fn started_twice(epochs: [u64; 3], v2: bool, quiet: bool) {
    started_twice_on(Cluster::new(v2), epochs, quiet);
}

fn started_twice_on(cluster: Cluster, epochs: [u64; 3], quiet: bool) {
    let mut acknowledged = until_the_third_start(&cluster, [epochs[0], epochs[1]]);
    let third = cluster.start(epochs[2], &[AWAY]);
    if quiet {
        third.marker();
    } else {
        third.write(&cluster.range, OTHER_PRODUCER, 0, "U");
        acknowledged.push("U".to_owned());
    }
    assert_it_holds(&cluster, &acknowledged);
}

#[test]
fn one_epoch_v1_with_a_write() {
    started_twice([EPOCH; 3], false, false);
}

/// A plaintext plane sends no fence at all.
#[test]
fn one_epoch_plaintext_with_a_write() {
    let mut cluster = Cluster::new(false);
    cluster.plaintext = true;
    started_twice_on(cluster, [EPOCH; 3], false);
}

/// The follower's session is there before the leader is attached. That drops it,
/// and the next one is compared.
#[test]
fn one_epoch_with_a_follower_that_connects_first() {
    for plaintext in [true, false] {
        let mut cluster = Cluster::new(false);
        cluster.plaintext = plaintext;
        cluster.connect_first = true;
        started_twice_on(cluster, [EPOCH; 3], false);
    }
}

#[test]
fn one_epoch_v2_with_a_write() {
    started_twice([EPOCH; 3], true, false);
}

#[test]
fn one_epoch_v2_quiet() {
    started_twice([EPOCH; 3], true, true);
}

#[test]
fn a_new_epoch_at_the_second_start_only_v2_quiet() {
    started_twice([EPOCH, EPOCH, EPOCH + 1], true, true);
}

/// The range got a lease after the damage was done: the third epoch is new, and
/// both histories name the first one for the records that differ.
#[test]
fn a_new_epoch_at_the_second_start_only_v1_with_a_write() {
    started_twice([EPOCH, EPOCH, EPOCH + 1], false, false);
}

#[test]
fn a_new_epoch_at_the_first_start_only_v2_quiet() {
    started_twice([EPOCH, EPOCH + 1, EPOCH + 1], true, true);
}

#[test]
fn a_new_epoch_at_every_start_v1_with_a_write() {
    started_twice([EPOCH, EPOCH + 1, EPOCH + 2], false, false);
}

#[test]
fn a_new_epoch_at_every_start_v2_with_a_write() {
    started_twice([EPOCH, EPOCH + 1, EPOCH + 2], true, false);
}

#[test]
fn a_new_epoch_at_every_start_v2_quiet() {
    started_twice([EPOCH, EPOCH + 1, EPOCH + 2], true, true);
}

/// With a new epoch at every start the fence finds the difference, without the
/// comparison: the follower is of a release that has none.
#[test]
fn a_new_epoch_at_every_start_needs_no_comparison() {
    for v2 in [false, true] {
        let cluster = Cluster::new(v2);
        let mut acknowledged = until_the_third_start(&cluster, [EPOCH, EPOCH + 1]);
        let mut third = cluster.start(EPOCH + 2, &[]);
        cluster.serve(&mut third, AWAY, Peer::new(&cluster.followers[AWAY], true));
        third.write(&cluster.range, OTHER_PRODUCER, 0, "U");
        acknowledged.push("U".to_owned());
        assert_it_holds(&cluster, &acknowledged);
    }
}

/// The same without a lease: the operator raises the epoch in the
/// configuration of each node before it starts again.
#[test]
fn an_epoch_raised_in_the_configuration_needs_no_comparison() {
    for v2 in [false, true] {
        let mut cluster = Cluster::new(v2);
        cluster.without_a_lease = true;
        first_run_and_two_lost_records(&cluster, EPOCH);
        cluster.configure(THERE, EPOCH + 1);
        let second = cluster.start(EPOCH + 1, &[THERE]);
        second.write(&cluster.range, PRODUCER, SHARED, "S");
        second.write(&cluster.range, PRODUCER, SHARED + 1, "T");
        cluster.stop(second);

        cluster.configure(AWAY, EPOCH + 2);
        let mut third = cluster.start(EPOCH + 2, &[]);
        cluster.serve(&mut third, AWAY, Peer::new(&cluster.followers[AWAY], true));
        third.write(&cluster.range, OTHER_PRODUCER, 0, "U");
        let mut acknowledged = shared();
        acknowledged.extend(["S", "T", "U"].map(str::to_owned));
        assert_it_holds(&cluster, &acknowledged);
    }
}

/// The producer wrote S again after the leader lost it, and it got the offset
/// that X has on the follower. The follower holds S too, one further up. Sent
/// again as an append, together with the record before it, which is where it
/// should be, S would pass for a retry.
fn a_lost_record_that_was_written_again(v2: bool) {
    let cluster = Cluster::new(v2);
    let base = first_run(&cluster, EPOCH);
    lost_by_the_leader(&cluster, EPOCH, base, PRODUCER, SHARED, "R");
    lost_by_the_leader(&cluster, EPOCH, base + 1, LOST_PRODUCER, 0, "X");
    lost_by_the_leader(&cluster, EPOCH, base + 2, PRODUCER, SHARED + 1, "S");

    let second = cluster.start(EPOCH, &[THERE]);
    second.write(&cluster.range, PRODUCER, SHARED, "R");
    second.write(&cluster.range, PRODUCER, SHARED + 1, "S");
    cluster.stop(second);

    let third = cluster.start(EPOCH, &[AWAY]);
    third.write(&cluster.range, OTHER_PRODUCER, 0, "U");
    let mut acknowledged = shared();
    acknowledged.extend(["R", "S", "U"].map(str::to_owned));
    assert_it_holds(&cluster, &acknowledged);
}

#[test]
fn a_lost_record_that_was_written_again_v1() {
    a_lost_record_that_was_written_again(false);
}

#[test]
fn a_lost_record_that_was_written_again_v2() {
    a_lost_record_that_was_written_again(true);
}

/// The follower is there again when the leader has nothing yet at the offsets it
/// lost. The producer then writes again what was never acknowledged, in one
/// request, before the follower comes (`queued`) or after.
fn a_leader_that_is_shorter(v2: bool, queued: bool, held: &[(Uuid, u64, &str)], again: &[&str]) {
    let cluster = Cluster::new(v2);
    let base = first_run(&cluster, EPOCH);
    for (offset, (producer, sequence, value)) in (base..).zip(held) {
        lost_by_the_leader(&cluster, EPOCH, offset, *producer, *sequence, value);
    }
    let mut second = cluster.start(EPOCH, &[]);
    if queued {
        let answer = second.produce_all(&cluster.range, PRODUCER, SHARED, again);
        assert!(matches!(answer, Message::Error(_)), "nobody is there");
    }
    let peer = Peer::new(&cluster.followers[AWAY], false);
    cluster.serve(&mut second, AWAY, peer);
    if !queued {
        assert!(await_within(Duration::from_secs(10), || second.connected(AWAY)));
    }
    second.write_all(&cluster.range, PRODUCER, SHARED, again);
    let mut acknowledged = shared();
    acknowledged.extend(again.iter().map(|value| (*value).to_owned()));
    assert_it_holds(&cluster, &acknowledged);
    second.write(&cluster.range, OTHER_PRODUCER, 0, "U");
    acknowledged.push("U".to_owned());
    assert_it_holds(&cluster, &acknowledged);
}

/// S is on the follower, one further up, after a record the leader lost.
#[test]
fn a_shorter_leader_compares_what_it_writes_next() {
    let held = [
        (PRODUCER, SHARED, "R"),
        (LOST_PRODUCER, 0, "X"),
        (PRODUCER, SHARED + 1, "S"),
    ];
    for v2 in [false, true] {
        for queued in [false, true] {
            a_leader_that_is_shorter(v2, queued, &held, &["R", "S"]);
        }
    }
}

/// The request begins below the follower's tail and ends above it. The follower
/// refuses such an append, so it has to come from the leader's log.
#[test]
fn a_shorter_leader_gets_past_the_followers_tail() {
    let held = [(PRODUCER, SHARED, "R")];
    for queued in [false, true] {
        a_leader_that_is_shorter(false, queued, &held, &["R", "S", "T"]);
    }
}

/// The follower holds just what the producer writes again.
#[test]
fn a_shorter_leader_keeps_what_the_follower_has() {
    let held = [(PRODUCER, SHARED, "R"), (PRODUCER, SHARED + 1, "S")];
    a_leader_that_is_shorter(false, false, &held, &["R", "S"]);
}

/// The leader lost A, which was acknowledged, and the follower knows it was by
/// its mark. The follower keeps A, and counts for nothing.
///
/// S is in its place, acknowledged by the leader and the other follower. The
/// mark ends just there, so above it is nothing to compare, and the next record
/// lands on top of A.
#[test]
fn a_leader_with_another_acknowledged_record_gets_no_session() {
    let cluster = Cluster::new(false);
    let base = first_run(&cluster, EPOCH);
    lost_by_the_leader(&cluster, EPOCH, base, LOST_PRODUCER, 0, "A");
    it_knows_the_mark(&cluster, EPOCH, base + 1);
    let second = cluster.start(EPOCH, &[THERE]);
    second.write(&cluster.range, PRODUCER, SHARED, "S");
    cluster.stop(second);

    let third = cluster.start(EPOCH, &[AWAY]);
    third.assert_it_counts_for_nothing(&cluster.range);
    let away = &cluster.followers[AWAY];
    assert_eq!(away.next_offset(), base + 1);
    assert_eq!(values(away).last().unwrap(), "A");
}

/// The leader's log ends below the follower's mark, by one record or by two.
#[test]
fn a_leader_that_ends_below_the_mark_gets_no_session() {
    for lost in [["A"].as_slice(), &["A", "B"]] {
        let cluster = Cluster::new(false);
        let base = first_run(&cluster, EPOCH);
        for (sequence, value) in (0..).zip(lost) {
            let offset = base + sequence;
            lost_by_the_leader(&cluster, EPOCH, offset, LOST_PRODUCER, sequence, value);
        }
        let mark = base + lost.len() as u64;
        it_knows_the_mark(&cluster, EPOCH, mark);
        let second = cluster.start(EPOCH, &[AWAY]);
        let had = await_within(Duration::from_secs(2), || second.connected(AWAY));
        assert!(!had, "it has a session, and the leader lost {lost:?}");
        second.assert_it_counts_for_nothing(&cluster.range);
        let away = &cluster.followers[AWAY];
        assert_eq!(away.next_offset(), mark);
        assert_eq!(
            values(away).last(),
            lost.last().map(ToString::to_string).as_ref()
        );
    }
}

/// Liveness: both logs begin at the follower's mark, so no acknowledged record
/// is left to compare. The leader's log ends just there, and it lost nothing.
#[test]
fn a_leader_that_ends_at_the_mark_gets_its_session() {
    let mut cluster = Cluster::new(false);
    std::fs::remove_file(cluster.leader_dir.path().join("range.active")).unwrap();
    let log = create_segment(&cluster.leader_dir, 0xD2, &cluster.range, false, SHARED);
    drop(log);
    let dir = tempfile::tempdir().unwrap();
    let log = create_segment(&dir, 0xF1, &cluster.range, false, SHARED);
    let meta = &cluster.metas[AWAY];
    let away = follower_on(dir.path(), FOLLOWERS[AWAY], log, &cluster.range, meta);
    cluster.followers[AWAY] = away;
    cluster.dirs[AWAY] = dir;
    it_knows_the_mark(&cluster, EPOCH, SHARED);
    lost_by_the_leader(&cluster, EPOCH, SHARED, LOST_PRODUCER, 0, "A");
    let run = cluster.start(EPOCH, &[AWAY]);
    // Before anything is written: a write would end this leader's log further up.
    let connected = await_within(Duration::from_secs(5), || run.connected(AWAY));
    assert!(connected, "it has no session");
    run.write(&cluster.range, OTHER_PRODUCER, 0, "S");
    let away = &cluster.followers[AWAY];
    let held = || {
        let batch = away.fetch(SHARED, usize::MAX, 64).unwrap();
        let mut values = batch.records.iter().map(|held| held.record.value.clone());
        values.next() == Some(b"S".to_vec())
    };
    assert!(await_within(Duration::from_secs(5), held));
}

/// `vtopctl node repair` copies the leader's sealed segments. They can hold
/// records that were never acknowledged, and a leader that loses those writes
/// others. The replica it made has no mark, so all it holds is compared.
#[test]
fn a_replica_without_a_mark_is_compared_from_its_first_record() {
    let mut cluster = Cluster::new(false);
    let mut acknowledged = until_the_third_start(&cluster, [EPOCH; 2]);
    let mut third = cluster.start(EPOCH, &[]);
    std::fs::remove_file(cluster.dirs[AWAY].path().join("committed-floor")).unwrap();
    cluster.restart_follower(&mut third, AWAY);
    let tail = cluster.followers[AWAY].next_offset();
    let status = cluster.followers[AWAY].session_status();
    assert_eq!((status.compare_from, status.durable), (0, tail));
    let peer = Peer::new(&cluster.followers[AWAY], false);
    cluster.serve(&mut third, AWAY, peer);
    third.write(&cluster.range, OTHER_PRODUCER, 0, "U");
    acknowledged.push("U".to_owned());
    assert_it_holds(&cluster, &acknowledged);
}

/// Liveness: `vtopctl node repair` copies no producer epochs, and a v1 log holds
/// a hash of the producer. A leader that starts on such a copy cannot name who
/// wrote its records, and compares them all the same.
#[test]
fn a_v1_leader_that_knows_no_producer_compares_its_records() {
    let cluster = Cluster::new(false);
    let mut acknowledged = until_the_third_start(&cluster, [EPOCH; 2]);
    // The follower holds what the leader has, and one record it lacks.
    let second = cluster.start(EPOCH, &[AWAY]);
    second.write(&cluster.range, OTHER_PRODUCER, 0, "U");
    acknowledged.push("U".to_owned());
    assert_it_holds(&cluster, &acknowledged);
    cluster.stop(second);
    let tail = cluster.followers[AWAY].next_offset();
    lost_by_the_leader(&cluster, EPOCH, tail, LOST_PRODUCER, 0, "A");

    std::fs::remove_file(cluster.leader_dir.path().join("epochs")).unwrap();
    let third = cluster.start(EPOCH, &[AWAY]);
    // Not from the producer of U, which this would make known.
    third.write(&cluster.range, PRODUCER, SHARED + 2, "V");
    acknowledged.push("V".to_owned());
    assert_it_holds(&cluster, &acknowledged);
}

/// A replica set can hold both formats for a while. A v1 log has a hash of the
/// producer and its epoch where a v2 log has both.
#[test]
fn a_record_is_the_same_in_both_formats() {
    for (leader_v2, follower_v2) in [(false, true), (true, false)] {
        let mut cluster = Cluster::new(leader_v2);
        // Only the plain records: a v1 follower refuses the leader's marker.
        cluster.v2 = false;
        let index = AWAY;
        let dir = tempfile::tempdir().unwrap();
        let log = create_segment(&dir, 0xF1, &cluster.range, follower_v2, 0);
        let meta = &cluster.metas[index];
        let follower = follower_on(dir.path(), FOLLOWERS[index], log, &cluster.range, meta);
        cluster.followers[index] = follower;
        cluster.dirs[index] = dir;
        let first = cluster.start(EPOCH, &[AWAY]);
        for (sequence, value) in (0..).zip(shared()) {
            first.write(&cluster.range, PRODUCER, sequence, &value);
        }
        // Its mark is there, so a false difference below it is refused.
        assert_it_holds(&cluster, &shared());
        cluster.stop(first);
        lost_by_the_leader(&cluster, EPOCH, SHARED, LOST_PRODUCER, 0, "A");
        let second = cluster.start(EPOCH, &[AWAY]);
        second.write(&cluster.range, PRODUCER, SHARED, "S");
        let mut acknowledged = shared();
        acknowledged.push("S".to_owned());
        assert_it_holds(&cluster, &acknowledged);
    }
}

/// A producer repeats an old record before the follower is back, so the first
/// thing queued for it belongs below its mark. That is not where the comparison
/// ends.
#[test]
fn a_queued_retry_of_an_old_record_does_not_end_the_comparison() {
    let cluster = Cluster::new(false);
    let mut acknowledged = until_the_third_start(&cluster, [EPOCH; 2]);
    let mut third = cluster.start(EPOCH, &[]);
    let old = SHARED - 1;
    let answer = third.produce(&cluster.range, PRODUCER, old, &format!("shared-{old}"));
    assert!(
        matches!(answer, Message::Error(_)),
        "precondition: nobody was there to acknowledge it: {answer:?}"
    );
    let peer = Peer::new(&cluster.followers[AWAY], false);
    cluster.serve(&mut third, AWAY, peer);
    third.write(&cluster.range, OTHER_PRODUCER, 0, "U");
    acknowledged.push("U".to_owned());
    assert_it_holds(&cluster, &acknowledged);
}

/// Safety: while the leader cannot read the records to compare, the follower
/// has no session, and nothing is acknowledged on its word.
#[test]
fn a_follower_that_was_not_compared_counts_for_nothing() {
    let cluster = Cluster::new(false);
    until_the_third_start(&cluster, [EPOCH; 2]);
    let tail = cluster.followers[AWAY].next_offset();
    let unreadable: Stand = |leader| Arc::new(Unreadable(leader));
    let third = cluster.start_behind(EPOCH, &[AWAY], Some(unreadable));
    third.assert_it_counts_for_nothing(&cluster.range);
    assert_eq!(cluster.followers[AWAY].next_offset(), tail);

    // Only a leader that opens a session is told the mark. An operator who asks
    // still sees how far the disk is.
    let status = cluster.followers[AWAY].session_status();
    assert!(
        status.compare_from < tail && status.durable == tail,
        "{status:?}"
    );
    let tls = material(&cluster.certs[0], &[&cluster.certs[AWAY + 1]]);
    let addr = third.listeners[AWAY].local_addr().unwrap();
    let client = ReplicaStatusClient::new(tls).unwrap();
    let asked = client.status(addr, "localhost", FOLLOWERS[AWAY], &cluster.range);
    let answer = cluster.runtime.block_on(asked).unwrap();
    assert_eq!(
        (answer.local_committed_offset, answer.next_offset),
        (tail, tail)
    );
}

/// How much is sent again. A follower that starts again under the same leader
/// acknowledged all of it to that leader, so nothing is. When the leader starts
/// again too, it is what the follower took after the mark on its disk.
#[test]
fn a_quiet_restart_sends_little_again() {
    const WRITTEN: u64 = 50;
    let mut cluster = Cluster::new(true);
    let range = cluster.range.clone();
    let value = |sequence: u64| format!("{sequence:0>1000}");
    let mut run = cluster.start(EPOCH, &[AWAY, THERE]);
    for sequence in 0..WRITTEN {
        run.write(&range, PRODUCER, sequence, &value(sequence));
        let end = run.leader.local_offsets().0;
        let away = &cluster.followers[AWAY];
        assert!(await_within(Duration::from_secs(10), || {
            away.cluster_committed().get() == end
        }));
    }
    let tail = cluster.followers[AWAY].next_offset();

    cluster.restart_follower(&mut run, AWAY);
    run.replicas.force_reconnect(FOLLOWERS[AWAY]);
    assert!(await_within(Duration::from_secs(5), || !run.connected(AWAY)));
    let peer = Peer::new(&cluster.followers[AWAY], false);
    cluster.serve(&mut run, AWAY, Arc::clone(&peer));
    assert!(await_within(Duration::from_secs(10), || run.connected(AWAY)));
    let (records, bytes) = peer.take_sent();
    println!("the follower alone: {records} record(s), {bytes} bytes of {tail} sent again");
    assert_eq!((records, bytes), (0, 0));

    cluster.stop(run);
    let mut run = cluster.start(EPOCH, &[]);
    drop(peer);
    cluster.restart_follower(&mut run, AWAY);
    let status = cluster.followers[AWAY].session_status();
    assert_eq!(status.durable, tail);
    let mark = status.compare_from;
    let peer = Peer::new(&cluster.followers[AWAY], false);
    cluster.serve(&mut run, AWAY, Arc::clone(&peer));
    assert!(await_within(Duration::from_secs(10), || run.connected(AWAY)));
    let (records, bytes) = peer.take_sent();
    println!("both: {records} record(s), {bytes} bytes of {tail} sent again, mark {mark}");
    assert_eq!(records, tail - mark);
    assert!(records <= 3, "{records} of {tail} records were sent again");
}

/// The leader's retention took records that the follower has above its mark.
/// Its tail reaches the leader's log, so it gets a session, and the comparison
/// starts where the leader's log does.
#[test]
fn a_retained_prefix_does_not_keep_the_follower_out() {
    let cluster = Cluster::new(false);
    let base = first_run(&cluster, EPOCH);
    lost_by_the_leader(&cluster, EPOCH, base, LOST_PRODUCER, 0, "A");
    lost_by_the_leader(&cluster, EPOCH, base + 1, LOST_PRODUCER, 1, "B");
    std::fs::remove_file(cluster.leader_dir.path().join("range.active")).unwrap();
    drop(create_segment(
        &cluster.leader_dir,
        0xD2,
        &cluster.range,
        false,
        base + 1,
    ));

    let run = cluster.start(EPOCH, &[AWAY]);
    run.write(&cluster.range, OTHER_PRODUCER, 0, "U");
    let below = run
        .replicas
        .follower_below_catch_up_horizon(FOLLOWERS[AWAY]);
    assert_eq!(below, Some(false), "it does not need a rebuild");
    let mut held = shared();
    held.extend(["A".to_owned(), "U".to_owned()]);
    assert_it_holds(&cluster, &held);
}

/// A follower of an older release answers with its tail, as it always did, on
/// the stream it was asked on. It is sent no comparison, and gets its session.
#[test]
fn a_follower_of_an_older_release_gets_its_session() {
    let mut cluster = Cluster::new(false);
    // So that the network can be read.
    cluster.plaintext = true;
    let base = first_run(&cluster, EPOCH);
    lost_by_the_leader(&cluster, EPOCH, base, LOST_PRODUCER, 0, "A");
    let mut run = cluster.start(EPOCH, &[]);
    let peer = Peer::new(&cluster.followers[AWAY], true);
    cluster.serve_through(&mut run, AWAY, peer, carry_as_older);
    assert!(await_within(Duration::from_secs(10), || run.connected(AWAY)));
}

const KIB: usize = 1024;

/// `bytes` bytes that tell one record from another.
fn large(sequence: u64, bytes: usize) -> String {
    format!("{sequence} {}", "x".repeat(bytes))
}

/// The follower stored records of these `sizes`, and the connection drops
/// before the leader hears so. What it did not hear about fills its memory
/// budget for the follower, 4 MiB, and the comparison has to get past that.
fn answers_lost_for(sizes: &[usize]) {
    let cluster = Cluster::new(false);
    let mut run = cluster.start(EPOCH, &[]);
    let peer = Peer::new(&cluster.followers[AWAY], false);
    let loses = Arc::new(AtomicBool::new(false));
    let network = Arc::clone(&loses);
    cluster.serve_through(&mut run, AWAY, peer, move |leader, follower| {
        carry(leader, follower, Arc::clone(&network))
    });
    run.write(&cluster.range, OTHER_PRODUCER, 0, "first");
    let mut values_written = vec!["first".to_owned()];
    loses.store(true, Ordering::SeqCst);
    for (sequence, bytes) in (0..).zip(sizes) {
        let value = large(sequence, *bytes);
        let answer = run.produce(&cluster.range, PRODUCER, sequence, &value);
        assert!(matches!(answer, Message::Error(_)), "nobody answered");
        values_written.push(value);
    }
    let away = &cluster.followers[AWAY];
    let end = values_written.len() as u64;
    let stored = await_within(Duration::from_secs(10), || away.next_offset() == end);
    assert!(stored, "precondition: it ends at {}", away.next_offset());
    loses.store(false, Ordering::SeqCst);

    run.write(&cluster.range, OTHER_PRODUCER, 1, "U");
    values_written.push("U".to_owned());
    let holds = await_within(Duration::from_secs(10), || values(away) == values_written);
    assert!(holds, "it ends at {}", away.next_offset());
}

#[test]
fn a_large_record_whose_answer_was_lost_does_not_keep_the_follower_out() {
    answers_lost_for(&[2560 * KIB]);
}

/// Several records of one producer are one append in the comparison.
#[test]
fn a_full_window_whose_answers_were_lost_does_not_keep_the_follower_out() {
    answers_lost_for(&[1000 * KIB; 4]);
}

/// A record over the leader's whole memory budget for a follower. The replica
/// has no mark, so all it holds is compared.
#[test]
fn a_record_larger_than_the_budget_is_compared() {
    let cluster = Cluster::new(false);
    let mut run = cluster.start(EPOCH, &[]);
    let value = large(0, 5 * KIB * KIB);
    let answer = run.produce(&cluster.range, PRODUCER, 0, &value);
    assert!(matches!(answer, Message::Error(_)), "nobody is there");
    lost_by_the_leader(&cluster, EPOCH, 0, PRODUCER, 0, &value);
    let peer = Peer::new(&cluster.followers[AWAY], false);
    cluster.serve(&mut run, AWAY, Arc::clone(&peer));
    run.write(&cluster.range, OTHER_PRODUCER, 0, "U");
    let away = &cluster.followers[AWAY];
    let expected = [value, "U".to_owned()];
    let holds = await_within(Duration::from_secs(10), || values(away) == expected);
    assert!(holds, "it ends at {}", away.next_offset());
}

/// The follower is behind by such a record. It gets it from the leader's log.
#[test]
fn a_record_larger_than_the_budget_is_caught_up() {
    let cluster = Cluster::new(false);
    let run = cluster.start(EPOCH, &[]);
    let value = large(0, 5 * KIB * KIB);
    let answer = run.produce(&cluster.range, PRODUCER, 0, &value);
    assert!(matches!(answer, Message::Error(_)), "nobody is there");
    cluster.stop(run);
    let run = cluster.start(EPOCH, &[AWAY]);
    run.write(&cluster.range, OTHER_PRODUCER, 0, "U");
    let away = &cluster.followers[AWAY];
    let expected = [value, "U".to_owned()];
    let holds = await_within(Duration::from_secs(10), || values(away) == expected);
    assert!(holds, "it ends at {}", away.next_offset());
}

/// The answer to a comparison takes as long as the link needs for the bytes:
/// 1 MiB here in 5 s, twice what a session with nothing on the way may be
/// silent for.
#[test]
fn a_slow_link_does_not_keep_the_follower_out() {
    let cluster = Cluster::new(false);
    let mut run = cluster.start(EPOCH, &[]);
    let value = large(0, KIB * KIB);
    let answer = run.produce(&cluster.range, PRODUCER, 0, &value);
    assert!(matches!(answer, Message::Error(_)), "nobody is there");
    lost_by_the_leader(&cluster, EPOCH, 0, PRODUCER, 0, &value);
    let peer = Peer::slow(&cluster.followers[AWAY], Duration::from_nanos(4_800));
    cluster.serve(&mut run, AWAY, Arc::clone(&peer));
    let connected = await_within(Duration::from_secs(15), || run.connected(AWAY));
    assert!(connected, "no session in 15 s");
    run.write(&cluster.range, OTHER_PRODUCER, 0, "U");
}

/// The term of a lease that does not run out during a test.
fn an_hour() -> LeaseTerm {
    let lease = Duration::from_secs(3_600);
    LeaseTerm::Until(LeaseExpiry::of_request(Moment::now(), lease))
}

/// What the leader had acknowledged in its second run, before the follower that was
/// away came back: nothing, as it had nobody to ask, or what it always writes, which
/// is a marker on a new epoch of a v2 range and S otherwise.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Wrote {
    Nothing,
    Something,
    /// A once more, as its producer sends it again: the record it lost, in its place.
    TheLostRecord,
}

/// A and B were acknowledged by the leader and the follower that was away, and the
/// other follower never got them. The leader runs again at `epoch` on a copy of its
/// disk from before them: at the epoch it had, as a machine does that went back to a
/// snapshot with its memory, or elected anew. The follower that has the records is
/// then compared. `decided` is what an operator does before that.
///
/// Returns where the shared records end, and the run.
fn a_leader_that_lost_what_was_acknowledged(
    cluster: &Cluster,
    epoch: u64,
    wrote: Wrote,
    decided: impl Fn(&LocalBroker),
) -> (u64, Run) {
    let base = first_run(cluster, EPOCH);
    lost_by_the_leader(cluster, EPOCH, base, LOST_PRODUCER, 0, "A");
    lost_by_the_leader(cluster, EPOCH, base + 1, LOST_PRODUCER, 1, "B");
    it_knows_the_mark(cluster, EPOCH, base + 2);

    let up: &[usize] = match wrote {
        Wrote::Nothing => &[],
        Wrote::Something | Wrote::TheLostRecord => &[THERE],
    };
    let mut run = cluster.start(epoch, up);
    decided(&run.leader);
    match wrote {
        Wrote::Something if !cluster.v2 || epoch == EPOCH => {
            run.write(&cluster.range, PRODUCER, SHARED, "S");
        }
        Wrote::TheLostRecord => run.write(&cluster.range, LOST_PRODUCER, 0, "A"),
        _ => {}
    }
    let end = run.leader.local_offsets().1;
    assert_eq!(end - base, u64::from(wrote != Wrote::Nothing));
    let peer = Peer::new(&cluster.followers[AWAY], false);
    cluster.serve(&mut run, AWAY, Arc::clone(&peer));
    // One session at a time: the second one asks after the first one ended.
    let compared = await_within(Duration::from_secs(20), || {
        run.leader.leader_lineage().is_none() || peer.compared_from.load(Ordering::SeqCst) >= 2
    });
    assert!(compared, "the follower that was away was not compared");
    if wrote == Wrote::Nothing {
        cluster.serve_all(&mut run, &[THERE]);
    }
    (base, run)
}

impl Run {
    /// What the leader answers to a write, once it has a majority or none any more.
    fn answer(&self, cluster: &Cluster, producer: Uuid, sequence: u64, value: &str) -> Message {
        let end = Instant::now() + Duration::from_secs(20);
        loop {
            match self.produce(&cluster.range, producer, sequence, value) {
                Message::Error(error) if error.retryable && Instant::now() < end => {
                    std::thread::sleep(Duration::from_millis(50));
                }
                answer => return answer,
            }
        }
    }
}

/// Safety: nothing is acknowledged over records that were. The leader learns from
/// the first session that it lacks them, and stops. Before, it went on with the
/// other follower, and S was acknowledged at the offset of A.
///
/// Then the node follows again, as its supervisor has it. It gives its vote to the
/// replica that holds the records and to no other, until it has them itself.
#[test]
fn a_candidate_that_lost_acknowledged_records_stops_leading() {
    for (v2, led_at) in [(false, EPOCH), (true, EPOCH), (false, EPOCH + 1)] {
        let mut cluster = Cluster::new(v2);
        cluster.term = Some(an_hour());
        cluster.candidate = true;
        let (base, run) =
            a_leader_that_lost_what_was_acknowledged(&cluster, led_at, Wrote::Nothing, |_| {});
        let answer = run.answer(&cluster, PRODUCER, SHARED, "S");
        assert!(
            matches!(&answer, Message::Error(error) if error.code == ErrorCode::Fenced),
            "LOST: S was acknowledged at the offset of an acknowledged record: {answer:?}"
        );
        let held: Vec<_> = cluster.followers.iter().map(|f| f.next_offset()).collect();
        assert_eq!(held, [base + 2, base], "v2: {v2}");

        let view = run.leader.meta_fencing_epoch().clone();
        cluster.stop(run);
        let dir = cluster.leader_dir.path();
        let log = ActiveSegment::recover(dir.join("range.active")).unwrap();
        let node = follower_at(led_at, dir, LEADER, log, &cluster.range, &view);
        let fence = |epoch: u64, caller: usize, tail: u64| {
            view.observe_holder(epoch, FOLLOWERS[caller]);
            view.set(epoch);
            let history = [(EPOCH, 0), (epoch, tail)].map(|(epoch, start_offset)| EpochStart {
                epoch,
                start_offset,
            });
            node.fence_sent_by(Some(FOLLOWERS[caller]), epoch, &history)
        };
        let (code, why) = fence(led_at + 1, THERE, base).expect_err("it has to refuse this vote");
        assert_eq!(code, ErrorCode::Fenced, "{why}");
        assert!(why.contains("gives no vote"), "{why}");
        let vote = fence(led_at + 2, AWAY, base + 2).expect("the one with the records");
        assert_eq!(vote.next_offset, base);
        for (sequence, value) in (0..).zip(["A", "B"]) {
            let offset = base + sequence;
            node.apply_append(&ReplicaAppendRequest {
                range: cluster.range.clone(),
                fencing_epoch: led_at + 2,
                leader_node_id: FOLLOWERS[AWAY],
                expected_base_offset: offset,
                producer_id: LOST_PRODUCER,
                producer_epoch: 1,
                first_sequence: sequence,
                records: vec![record(value)],
            })
            .unwrap();
        }
        // A majority refuses this candidate by what it holds, as always.
        let vote = fence(led_at + 3, THERE, base).expect("it votes as usual again");
        assert_eq!(vote.next_offset, base + 2);
    }
}

/// Liveness: where nobody can take over, or an operator has decided, the leader
/// goes on and says so. The follower with the records counts for nothing.
#[test]
fn a_leader_that_nobody_can_follow_goes_on_without_the_records() {
    let accepted = |leader: &LocalBroker| {
        leader.adopt_attested_history(EPOCH).unwrap();
    };
    // A node that is promoted is still a follower when it learns of it.
    let accepted_before = |leader: &LocalBroker| {
        let dir = TempDir::new().unwrap();
        let (range, view) = (leader.range(), leader.meta_fencing_epoch());
        let log = create_segment(&dir, 0xE9, range, false, 0);
        follower_at(EPOCH, dir.path(), LEADER, log, range, view)
            .adopt_attested_history(EPOCH)
            .unwrap();
    };
    type Decided<'a> = &'a dyn Fn(&LocalBroker);
    let cases: [(&str, Option<LeaseTerm>, bool, Decided); 5] = [
        ("a fixed role", None, false, &|_| {}),
        ("a fixed role with a lease", Some(an_hour()), false, &|_| {}),
        (
            "an operator's grant",
            Some(LeaseTerm::NeverLapses),
            true,
            &|_| {},
        ),
        ("an accepted loss", Some(an_hour()), true, &accepted),
        (
            "a loss accepted at the promotion",
            Some(an_hour()),
            true,
            &accepted_before,
        ),
    ];
    for (case, term, candidate, decided) in cases {
        let mut cluster = Cluster::new(false);
        cluster.term = term;
        cluster.candidate = candidate;
        let (base, run) =
            a_leader_that_lost_what_was_acknowledged(&cluster, EPOCH, Wrote::Nothing, decided);
        let answer = run.answer(&cluster, PRODUCER, SHARED, "S");
        assert!(
            matches!(&answer, Message::ProduceResponse(_)),
            "{case}: {answer:?}"
        );
        assert_eq!(run.leader.local_offsets().0, base + 1, "{case}");
        let away = &cluster.followers[AWAY];
        assert_eq!(away.next_offset(), base + 2, "{case}: it keeps its records");
        assert_eq!(values(away).last().unwrap(), "B", "{case}");
    }
}

/// Liveness: the leader has records of its own where it lacks the acknowledged ones,
/// and a majority holds them. If a newer epoch wrote them, the follower with the
/// acknowledged ones gets no majority. If the same epoch did, it could lead, and
/// nobody could follow it. So the range goes on, as it is.
///
/// The leader and the other follower serve it. The follower that was away keeps its
/// records for the operator who chooses.
#[test]
fn a_leader_that_the_other_replica_could_not_replace_goes_on() {
    for (v2, epoch, wrote) in [
        (false, EPOCH + 1, Wrote::Something),
        (true, EPOCH + 1, Wrote::Something),
        (false, EPOCH + 1, Wrote::TheLostRecord),
        (false, EPOCH, Wrote::Something),
    ] {
        let mut cluster = Cluster::new(v2);
        cluster.term = Some(an_hour());
        cluster.candidate = true;
        let (base, run) = a_leader_that_lost_what_was_acknowledged(&cluster, epoch, wrote, |_| {});
        let case = format!("v2: {v2}, epoch {epoch}, {wrote:?}");
        for (sequence, value) in (0..).zip(["T", "U", "V"]) {
            let answer = run.answer(&cluster, OTHER_PRODUCER, sequence, value);
            assert!(
                matches!(&answer, Message::ProduceResponse(_)),
                "{case}: the range is down: {answer:?}"
            );
        }
        assert_eq!(run.leader.local_offsets().0, base + 4, "{case}");
        let there = &cluster.followers[THERE];
        let served = || values(there).last().is_some_and(|last| last == "V");
        assert!(await_within(Duration::from_secs(5), served), "{case}");
        let away = &cluster.followers[AWAY];
        assert_eq!(away.next_offset(), base + 2, "{case}: it keeps its records");
        assert_eq!(values(away).last().unwrap(), "B", "{case}");

        assert!(!run.connected(AWAY), "{case}: it counts for a majority");
    }
}

/// An append is on a majority between the comparison and the stop. The leader looks
/// at its log again under the lock that the append took, and goes on.
#[test]
fn an_append_before_the_stop_keeps_the_leader() {
    for epoch in [EPOCH, EPOCH + 1] {
        for append in [false, true] {
            let mut cluster = Cluster::new(false);
            cluster.term = Some(an_hour());
            cluster.candidate = true;
            let base = first_run(&cluster, EPOCH);
            let run = cluster.start(epoch, &[THERE]);
            let holder = FencedHistory {
                node_id: FOLLOWERS[AWAY],
                fencing_epoch: epoch,
                epoch_starts: [(EPOCH, 0), (epoch, base + 2)][..1 + usize::from(epoch != EPOCH)]
                    .iter()
                    .map(|(epoch, start_offset)| EpochStart {
                        epoch: *epoch,
                        start_offset: *start_offset,
                    })
                    .collect(),
                next_offset: base + 2,
            };
            let lacks = |same: Option<u64>| {
                let leader = &run.leader;
                leader.lacks_acknowledged_records(&holder, base + 2, same)
            };
            assert!(lacks(None), "the end of its log is compared first");
            if append {
                run.write(&cluster.range, PRODUCER, SHARED, "S");
            }
            assert!(!lacks(Some(base)));
            let answer = run.answer(&cluster, OTHER_PRODUCER, 0, "T");
            let goes_on = matches!(&answer, Message::ProduceResponse(_));
            assert_eq!(goes_on, append, "epoch {epoch}: {answer:?}");
        }
    }
}

/// The leader wrote up to the follower's mark between the comparison and the
/// finding. What is at those offsets is for the next comparison to say.
#[test]
fn a_leader_that_reached_the_mark_meanwhile_does_not_stop() {
    let mut cluster = Cluster::new(false);
    cluster.term = Some(an_hour());
    cluster.candidate = true;
    let base = first_run(&cluster, EPOCH);
    let run = cluster.start(EPOCH, &[AWAY, THERE]);
    let holder = FencedHistory {
        node_id: FOLLOWERS[AWAY],
        fencing_epoch: EPOCH,
        epoch_starts: cluster.followers[AWAY].epoch_starts(),
        next_offset: base,
    };
    assert!(!run
        .leader
        .lacks_acknowledged_records(&holder, base, Some(base)));
    run.write(&cluster.range, PRODUCER, SHARED, "S");
}

/// The follower that was away holds all through `end`, and as far as its history
/// tells, the leader of [`EPOCH`] wrote that.
fn it_holds_through(end: u64) -> FencedHistory {
    FencedHistory {
        node_id: FOLLOWERS[AWAY],
        fencing_epoch: EPOCH,
        epoch_starts: vec![EpochStart {
            epoch: EPOCH,
            start_offset: 0,
        }],
        next_offset: end,
    }
}

/// The leader was stopped, or its lease ended, before the follower's answer came. It
/// leads no more, so there is nothing to give up, and this node neither hands a lease
/// back nor keeps its vote for 5 minutes.
#[test]
fn a_leader_that_leads_no_more_gives_nothing_up() {
    type Ends = fn(&LocalBroker);
    let cases: [(&str, Ends); 2] = [
        ("stopped", |leader| leader.stop_acknowledging()),
        ("suspended", |leader| {
            leader.meta_fencing_epoch().suspend(EPOCH);
        }),
    ];
    for (case, ends) in cases {
        let mut cluster = Cluster::new(false);
        cluster.term = Some(an_hour());
        cluster.candidate = true;
        let base = first_run(&cluster, EPOCH);
        let run = cluster.start(EPOCH, &[]);
        ends(&run.leader);
        let holder = it_holds_through(base + 2);
        for same in [None, Some(base)] {
            let asks = run
                .leader
                .lacks_acknowledged_records(&holder, base + 2, same);
            assert!(!asks, "{case}: there is nothing to compare for");
        }
        let view = run.leader.meta_fencing_epoch().clone();
        let gave_way = cluster.runtime.block_on(async {
            tokio::time::timeout(Duration::from_millis(100), view.gave_way()).await
        });
        assert!(gave_way.is_err(), "{case}: it gave the range up");
    }
}

/// The follower that was away is compared, and the leader goes on: it and the other
/// follower serve the range.
fn assert_it_goes_on(cluster: &Cluster, mut run: Run, case: &str) {
    let end = run.leader.local_offsets().1;
    let held = |away: &InProcessFollower| (values(away), away.next_offset());
    let kept = held(&cluster.followers[AWAY]);
    let peer = Peer::new(&cluster.followers[AWAY], false);
    cluster.serve(&mut run, AWAY, Arc::clone(&peer));
    let compared = await_within(Duration::from_secs(20), || {
        run.leader.leader_lineage().is_none() || peer.compared_from.load(Ordering::SeqCst) >= 2
    });
    assert!(compared, "{case}: it was not compared");
    cluster.serve_all(&mut run, &[THERE]);
    let answer = run.answer(cluster, OTHER_PRODUCER, 0, "T");
    assert!(
        matches!(&answer, Message::ProduceResponse(_)),
        "{case}: the range is down: {answer:?}"
    );
    assert_eq!(run.leader.local_offsets().0, end + 1, "{case}");
    let away = &cluster.followers[AWAY];
    assert_eq!(held(away), kept, "{case}: it keeps its records");
    assert!(!run.connected(AWAY), "{case}: it counts for a majority");
}

/// Liveness: the leader and the other follower lost everything, and elected each
/// other. The vote of an empty replica does not count for one that has records, so
/// the follower with the records has no majority, and the leader goes on.
#[test]
fn a_leader_with_an_empty_log_goes_on() {
    for epoch in [EPOCH, EPOCH + 1] {
        let mut cluster = Cluster::new(false);
        cluster.term = Some(an_hour());
        cluster.candidate = true;
        let first = cluster.start(EPOCH, &[AWAY, THERE]);
        let connected = || first.connected(AWAY) && first.connected(THERE);
        assert!(await_within(Duration::from_secs(10), connected));
        cluster.stop(first);
        lost_by_the_leader(&cluster, EPOCH, 0, LOST_PRODUCER, 0, "A");
        lost_by_the_leader(&cluster, EPOCH, 1, LOST_PRODUCER, 1, "B");
        it_knows_the_mark(&cluster, EPOCH, 2);
        let run = cluster.start(epoch, &[]);
        assert_it_goes_on(&cluster, run, &format!("epoch {epoch}"));
    }
}

/// Retention removed everything below `offset` from the log in `dir`, and nothing is
/// written since.
fn begins_at(dir: &TempDir, range: &RangeIdentity, offset: u64) -> ActiveSegment {
    std::fs::remove_file(dir.path().join("range.active")).unwrap();
    create_segment(dir, 0xF1, range, false, offset)
}

/// [`begins_at`], for the follower that was away. It has forgotten its mark as well.
fn the_follower_begins_at(cluster: &mut Cluster, offset: u64) {
    await_unshared(cluster.followers.remove(AWAY), "the follower");
    let dir = &cluster.dirs[AWAY];
    let _ = std::fs::remove_file(dir.path().join("committed-floor"));
    let log = begins_at(dir, &cluster.range, offset);
    let (node, view) = (FOLLOWERS[AWAY], &cluster.metas[AWAY]);
    let node = follower_on(dir.path(), node, log, &cluster.range, view);
    cluster.followers.insert(AWAY, node);
}

/// The follower's log begins inside the leader's, so it cannot compare all that the
/// leader asks for first. It can compare the last record. If that is the same, the
/// leader wrote nothing since it lost the others, and stops. If it is another one, the
/// leader goes on.
#[test]
fn a_leader_that_is_compared_by_its_last_record() {
    // A log that begins anew takes a producer from its first record on only.
    const KEPT_PRODUCER: Uuid = Uuid::from_u128(0xB4);
    let kept = ["K", "L"];
    for wrote in [false, true] {
        let mut cluster = Cluster::new(false);
        cluster.term = Some(an_hour());
        cluster.candidate = true;
        let begin = first_run(&cluster, EPOCH);
        let run = cluster.start(EPOCH, &[AWAY, THERE]);
        for (sequence, value) in (0..).zip(kept) {
            run.write(&cluster.range, KEPT_PRODUCER, sequence, value);
        }
        let base = run.leader.local_offsets().0;
        let held = || {
            let mut followers = cluster.followers.iter();
            followers.all(|follower| follower.local_committed_offset() == base)
        };
        assert!(await_within(Duration::from_secs(10), held));
        cluster.stop(run);
        the_follower_begins_at(&mut cluster, begin);
        for (sequence, value) in (0..).zip(kept) {
            let offset = begin + sequence;
            lost_by_the_leader(&cluster, EPOCH, offset, KEPT_PRODUCER, sequence, value);
        }
        lost_by_the_leader(&cluster, EPOCH, base, LOST_PRODUCER, 0, "A");
        lost_by_the_leader(&cluster, EPOCH, base + 1, LOST_PRODUCER, 1, "B");
        it_knows_the_mark(&cluster, EPOCH, base + 2);
        if wrote {
            let run = cluster.start(EPOCH, &[THERE]);
            run.write(&cluster.range, PRODUCER, SHARED, "S");
            cluster.stop(run);
            let run = cluster.start(EPOCH, &[]);
            assert_eq!(run.leader.local_offsets().1, base + 1);
            assert_it_goes_on(&cluster, run, "another last record");
            continue;
        }
        let mut run = cluster.start(EPOCH, &[]);
        assert_eq!(run.leader.local_offsets().1, base);
        cluster.serve_all(&mut run, &[AWAY]);
        let stopped = await_within(Duration::from_secs(20), || {
            run.leader.leader_lineage().is_none()
        });
        assert!(stopped, "the last record is the same, and it goes on");
        cluster.serve_all(&mut run, &[THERE]);
        let answer = run.answer(&cluster, PRODUCER, SHARED, "S");
        assert!(
            matches!(&answer, Message::Error(error) if error.code == ErrorCode::Fenced),
            "LOST: S was acknowledged at the offset of an acknowledged record: {answer:?}"
        );
    }
}

/// Retention took the end of the leader's log from one side, so nobody can say
/// whether the two have the same records there. Then the leader goes on.
///
/// The follower's log begins above the end of the leader's. Or the leader's is empty,
/// and begins where it ends.
#[test]
fn a_leader_that_cannot_be_compared_goes_on() {
    for of_the_follower in [true, false] {
        let mut cluster = Cluster::new(false);
        cluster.term = Some(an_hour());
        cluster.candidate = true;
        let base = first_run(&cluster, EPOCH);
        let mut lost_from = base;
        if of_the_follower {
            lost_from = base + 2;
            the_follower_begins_at(&mut cluster, lost_from);
        } else {
            drop(begins_at(&cluster.leader_dir, &cluster.range, base));
        }
        lost_by_the_leader(&cluster, EPOCH, lost_from, LOST_PRODUCER, 0, "A");
        lost_by_the_leader(&cluster, EPOCH, lost_from + 1, LOST_PRODUCER, 1, "B");
        it_knows_the_mark(&cluster, EPOCH, lost_from + 2);
        let run = cluster.start(EPOCH, &[]);
        assert_eq!(run.leader.local_offsets().1, base);
        let case = format!("retention of the follower: {of_the_follower}");
        assert_it_goes_on(&cluster, run, &case);
    }
}

/// A leader whose locks are held for longer than a session waits.
struct SlowToDecide(std::sync::Weak<LocalBroker>);

impl LeaderLineage for SlowToDecide {
    fn leader_lineage(&self) -> Option<LeaderLineageSnapshot> {
        self.0.upgrade()?.leader_lineage()
    }

    fn read_catch_up(&self, from: u64, max_bytes: usize) -> CatchUpRead {
        self.0.upgrade().unwrap().read_catch_up(from, max_bytes)
    }

    fn read_to_compare(&self, from: u64, max_bytes: usize) -> CatchUpRead {
        self.0.upgrade().unwrap().read_to_compare(from, max_bytes)
    }

    fn lacks_acknowledged_records(&self, _: &FencedHistory, _: u64, _: Option<u64>) -> bool {
        std::thread::sleep(Duration::from_secs(4));
        false
    }
}

/// The leader does not answer in time whether it stops. Then the session says what it
/// found, as it did when it asked nobody. Judged from a process of its own, because
/// every test of this one shares its stderr.
#[test]
fn what_is_missing_is_logged_if_the_leader_does_not_answer() {
    const CHILD: &str = "VTOP_TEST_SLOW_TO_DECIDE";
    if std::env::var_os(CHILD).is_none() {
        let name = "what_is_missing_is_logged_if_the_leader_does_not_answer";
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", name, "--nocapture"])
            .env(CHILD, "1")
            .output()
            .unwrap();
        let log = String::from_utf8_lossy(&output.stderr);
        assert!(output.status.success(), "{log}");
        let said = log.lines().any(|line| {
            line.contains("This leader is missing acknowledged records. It goes on for now")
        });
        assert!(said, "it says nothing of them: {log}");
        return;
    }
    let mut cluster = Cluster::new(false);
    cluster.term = Some(an_hour());
    cluster.candidate = true;
    let base = first_run(&cluster, EPOCH);
    lost_by_the_leader(&cluster, EPOCH, base, LOST_PRODUCER, 0, "A");
    it_knows_the_mark(&cluster, EPOCH, base + 1);
    let slow: Stand = |leader| Arc::new(SlowToDecide(leader));
    let mut run = cluster.start_behind(EPOCH, &[], Some(slow));
    let peer = Peer::new(&cluster.followers[AWAY], false);
    cluster.serve(&mut run, AWAY, Arc::clone(&peer));
    let again = || peer.compared_from.load(Ordering::SeqCst) >= 2;
    assert!(await_within(Duration::from_secs(20), again));
}
