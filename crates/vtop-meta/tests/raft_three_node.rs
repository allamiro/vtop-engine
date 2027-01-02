//! Three-node deterministic openraft harness over the vtop-meta adapter.
//!
//! Disk: each node owns a [`SimStorage`] + seeded [`Env`].
//! Network: in-process router; partitions drop RPCs as `Unreachable`. What gets
//! through goes in at the door of a running node (`RaftPeerHandler`), and the
//! vote in each answer is judged, as `TlsRaftNetwork` does it. A message given
//! to openraft directly would not be judged at all.
//! Time: paused-clock tokio (`start_paused`) + `enable_tick/elect/heartbeat =
//! false` so elections and commits advance only via explicit triggers.
//! In-process RPCs are `tokio::spawn`'d so the current-thread runtime can
//! interleave leader and follower cores. Network backoff is zero-duration so
//! paused time does not strand replication after Unreachable. Seeds are
//! printed on every assertion failure.

#![allow(clippy::result_large_err)] // openraft RPCError is large by value

use openraft::error::{RPCError, RaftError, Unreachable};
use openraft::network::{Backoff, RPCOption, RaftNetwork, RaftNetworkFactory};
use openraft::raft::{
    AppendEntriesRequest, AppendEntriesResponse, InstallSnapshotRequest, InstallSnapshotResponse,
    VoteRequest, VoteResponse,
};
use openraft::storage::RaftStateMachine;
use openraft::{Config, EmptyNode, LogId, Raft, ServerState, SnapshotPolicy, Vote};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::io;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use uuid::Uuid;
use vtop_log::sim::SimStorage;
use vtop_meta::raft::network::{
    append_from_wire, append_to_wire, install_from_wire, install_to_wire, vote_req_to_wire,
    vote_resp_from_wire,
};
use vtop_meta::raft::{
    MetaRaftLogStore, MetaRaftStateMachine, MetaRaftStore, MetaRaftTypeConfig, NodeId,
    RaftPeerHandler,
};
use vtop_meta::storage::hardstate::HardState;
use vtop_meta::transport::{PeerAppendResponse, PeerRpcHandler};
use vtop_meta::{
    CommandEnvelope, MetaKey, MetaLogConfig, MetaNodeId, MetaStorage, MetaStorageConfig, MetaValue,
    MetadataCommand, MetadataResponse, NodeState,
};

const SEED: u64 = 0x5eed_0093;
const CLUSTER: Uuid = Uuid::from_u128(0xc1a5_7e15);

type MemRaft = Raft<MetaRaftTypeConfig>;

// ---------------------------------------------------------------------------
// In-memory network
// ---------------------------------------------------------------------------

#[derive(Clone)]
struct Router {
    inner: Arc<Mutex<RouterInner>>,
}

struct RouterInner {
    nodes: BTreeMap<NodeId, Arc<RaftPeerHandler>>,
    /// Directed blocks: (from, to) means `from` cannot send to `to`.
    blocked: HashSet<(NodeId, NodeId)>,
    /// Seeded counter for deterministic delivery sequencing.
    delivery_seq: u64,
    seed: u64,
    /// Voters that still run the previous release, each with the highest
    /// command kind its decoder knows (#706). An AppendEntries carrying a
    /// higher kind fails to decode on such a voter, so it is answered as an
    /// unreachable peer and recorded in `undecodable`.
    old_voters: HashMap<NodeId, u16>,
    /// Voters on a level-9 release (#706): they decode kind 40, but not one
    /// whose subject is a membership intent (subject tag 2, level 10). Such
    /// an entry is recorded in `undecodable` as kind 40.
    pre_intent_voters: HashSet<NodeId>,
    undecodable: Vec<(NodeId, u16)>,
    /// While set, no append tells its receiver that anything above this is
    /// committed: the entries arrive, and are not applied there.
    commit_ceiling: Option<LogId<NodeId>>,
    /// Nodes whose appends are lost while their votes get through: such a
    /// node can win an election and commit nothing.
    muted_leaders: HashSet<NodeId>,
}

impl Router {
    fn new(seed: u64) -> Self {
        Self {
            inner: Arc::new(Mutex::new(RouterInner {
                nodes: BTreeMap::new(),
                blocked: HashSet::new(),
                delivery_seq: 0,
                seed,
                old_voters: HashMap::new(),
                pre_intent_voters: HashSet::new(),
                undecodable: Vec::new(),
                commit_ceiling: None,
                muted_leaders: HashSet::new(),
            })),
        }
    }

    fn register(&self, id: NodeId, raft: MemRaft, store: &MetaRaftStore) {
        let door = Arc::new(RaftPeerHandler::new(id, raft, store));
        let mut guard = self.inner.lock().unwrap();
        guard.nodes.insert(id, door);
    }

    fn unregister(&self, id: NodeId) {
        let mut guard = self.inner.lock().unwrap();
        guard.nodes.remove(&id);
        guard.blocked.retain(|&(a, b)| a != id && b != id);
    }

    fn isolate(&self, id: NodeId) {
        let mut guard = self.inner.lock().unwrap();
        let peers: Vec<NodeId> = guard.nodes.keys().copied().filter(|n| *n != id).collect();
        for peer in peers {
            guard.blocked.insert((id, peer));
            guard.blocked.insert((peer, id));
        }
    }

    fn heal(&self, id: NodeId) {
        let mut guard = self.inner.lock().unwrap();
        guard.blocked.retain(|&(a, b)| a != id && b != id);
    }

    fn hold_commits_at(&self, ceiling: Option<LogId<NodeId>>) {
        self.inner.lock().unwrap().commit_ceiling = ceiling;
    }

    fn mute_appends_from(&self, id: NodeId) {
        self.inner.lock().unwrap().muted_leaders.insert(id);
    }

    fn unmute_appends_from(&self, id: NodeId) {
        self.inner.lock().unwrap().muted_leaders.remove(&id);
    }

    fn door(&self, id: NodeId) -> Option<Arc<RaftPeerHandler>> {
        self.inner.lock().unwrap().nodes.get(&id).cloned()
    }

    fn note_delivery(&self) -> u64 {
        let mut guard = self.inner.lock().unwrap();
        let seq = guard.delivery_seq;
        guard.delivery_seq = guard.delivery_seq.wrapping_add(1).wrapping_add(guard.seed);
        seq
    }

    /// Make `id` a voter that runs the release whose decoder knows command
    /// kinds up to `highest_kind`.
    fn make_old_voter(&self, id: NodeId, highest_kind: u16) {
        self.inner
            .lock()
            .unwrap()
            .old_voters
            .insert(id, highest_kind);
    }

    /// Make `id` a voter on a level-9 release: kind 40 decodes, a
    /// membership intent as its subject does not (#706).
    fn make_pre_intent_voter(&self, id: NodeId) {
        self.inner.lock().unwrap().pre_intent_voters.insert(id);
    }

    /// The voter is upgraded: it decodes every kind this build writes.
    fn upgrade_voter(&self, id: NodeId) {
        let mut guard = self.inner.lock().unwrap();
        guard.old_voters.remove(&id);
        guard.pre_intent_voters.remove(&id);
    }

    /// Every (voter, kind) an old voter could not decode so far.
    fn undecodable(&self) -> Vec<(NodeId, u16)> {
        self.inner.lock().unwrap().undecodable.clone()
    }

    /// The first command kind in `entries` that `target` cannot decode, if it
    /// is an old voter; the failure is recorded.
    fn undecodable_for(
        &self,
        target: NodeId,
        entries: &[openraft::Entry<MetaRaftTypeConfig>],
    ) -> Option<u16> {
        let mut guard = self.inner.lock().unwrap();
        let highest = guard.old_voters.get(&target).copied();
        let pre_intent = guard.pre_intent_voters.contains(&target);
        if highest.is_none() && !pre_intent {
            return None;
        }
        for entry in entries {
            if let openraft::EntryPayload::Normal(command) = &entry.payload {
                let bytes = command.encode().expect("a logged command encodes");
                let kind = u16::from_be_bytes([bytes[0], bytes[1]]);
                let intent = matches!(
                    command,
                    MetadataCommand::Attributed { subject, .. }
                        if matches!(**subject, MetadataCommand::MembershipIntent { .. })
                );
                if highest.is_some_and(|highest| kind > highest) || (pre_intent && intent) {
                    guard.undecodable.push((target, kind));
                    return Some(kind);
                }
            }
        }
        None
    }

    fn is_blocked(&self, from: NodeId, to: NodeId) -> bool {
        self.inner.lock().unwrap().blocked.contains(&(from, to))
    }
}

#[derive(Clone)]
struct NetworkFactory {
    router: Router,
    source: NodeId,
}

impl RaftNetworkFactory<MetaRaftTypeConfig> for NetworkFactory {
    type Network = NetworkClient;

    async fn new_client(&mut self, target: NodeId, _node: &EmptyNode) -> Self::Network {
        NetworkClient {
            router: self.router.clone(),
            source: self.source,
            target,
        }
    }
}

struct NetworkClient {
    router: Router,
    source: NodeId,
    target: NodeId,
}

impl NetworkClient {
    fn unreachable(&self) -> RPCError<NodeId, EmptyNode, RaftError<NodeId>> {
        RPCError::Unreachable(Unreachable::new(&io::Error::new(
            io::ErrorKind::ConnectionRefused,
            format!(
                "partition: {} -> {} (seed={:#x})",
                self.source,
                self.target,
                self.router.inner.lock().unwrap().seed
            ),
        )))
    }

    fn target_door(
        &self,
    ) -> Result<Arc<RaftPeerHandler>, RPCError<NodeId, EmptyNode, RaftError<NodeId>>> {
        let _ = self.router.note_delivery();
        if self.router.is_blocked(self.source, self.target) {
            return Err(self.unreachable());
        }
        self.router
            .door(self.target)
            .ok_or_else(|| self.unreachable())
    }

    /// The vote in an answer, as the node that asked judges it.
    fn judge_answer(&self, asked: &HardState, vote: &HardState) -> Result<(), String> {
        let own = self
            .router
            .door(self.source)
            .ok_or("the node that asked is gone")?;
        own.judge_answer(asked, vote)
            .map_err(|refusal| refusal.to_string())
    }
}

/// No answer that can be used.
fn failed(error: impl std::fmt::Display) -> Unreachable {
    Unreachable::new(&io::Error::other(error.to_string()))
}

impl RaftNetwork<MetaRaftTypeConfig> for NetworkClient {
    /// Zero backoff: under `start_paused`, a non-zero sleep never fires, so a
    /// single `Unreachable` during partition/restart would stall replication
    /// forever. Retries wait on the next RaftCore notify (heartbeat / write).
    fn backoff(&self) -> Backoff {
        Backoff::new(std::iter::repeat(Duration::from_millis(0)))
    }

    async fn append_entries(
        &mut self,
        mut rpc: AppendEntriesRequest<MetaRaftTypeConfig>,
        _option: RPCOption,
    ) -> Result<AppendEntriesResponse<NodeId>, RPCError<NodeId, EmptyNode, RaftError<NodeId>>> {
        let door = self.target_door()?;
        let target = self.target;
        {
            let inner = self.router.inner.lock().unwrap();
            if inner.muted_leaders.contains(&self.source) {
                drop(inner);
                return Err(self.unreachable());
            }
            if inner.commit_ceiling.is_some() && rpc.leader_commit > inner.commit_ceiling {
                rpc.leader_commit = inner.commit_ceiling;
            }
        }
        // An old voter fails to decode a kind it does not know, and with it
        // the whole batch carrying it (#554): the leader sees a peer that
        // cannot be reached.
        if self.router.undecodable_for(target, &rpc.entries).is_some() {
            return Err(self.unreachable());
        }
        let request = append_to_wire(&rpc).map_err(failed)?;
        let asked = request.vote;
        // Spawn so the caller (leader raft core) can yield on current_thread;
        // otherwise in-process RPC deadlocks waiting for the follower core.
        let response = tokio::spawn(async move { door.handle_append(request).await })
            .await
            .map_err(failed)?
            .map_err(failed)?;
        if let PeerAppendResponse::HigherVote(vote) = &response {
            self.judge_answer(&asked, vote).map_err(failed)?;
        }
        Ok(append_from_wire(response).map_err(failed)?)
    }

    async fn vote(
        &mut self,
        rpc: VoteRequest<NodeId>,
        _option: RPCOption,
    ) -> Result<VoteResponse<NodeId>, RPCError<NodeId, EmptyNode, RaftError<NodeId>>> {
        let door = self.target_door()?;
        let request = vote_req_to_wire(&rpc).map_err(failed)?;
        let asked = request.vote;
        let response = tokio::spawn(async move { door.handle_vote(request).await })
            .await
            .map_err(failed)?
            .map_err(failed)?;
        self.judge_answer(&asked, &response.vote).map_err(failed)?;
        Ok(vote_resp_from_wire(response).map_err(failed)?)
    }

    async fn install_snapshot(
        &mut self,
        rpc: InstallSnapshotRequest<MetaRaftTypeConfig>,
        _option: RPCOption,
    ) -> Result<
        InstallSnapshotResponse<NodeId>,
        RPCError<NodeId, EmptyNode, RaftError<NodeId, openraft::error::InstallSnapshotError>>,
    > {
        let _ = self.router.note_delivery();
        if self.router.is_blocked(self.source, self.target) {
            return Err(RPCError::Unreachable(Unreachable::new(&io::Error::new(
                io::ErrorKind::ConnectionRefused,
                format!(
                    "partition during snapshot {} -> {}",
                    self.source, self.target
                ),
            ))));
        }
        let door = self.router.door(self.target).ok_or_else(|| {
            RPCError::Unreachable(Unreachable::new(&io::Error::new(
                io::ErrorKind::NotFound,
                "target gone",
            )))
        })?;
        let request = install_to_wire(&rpc).map_err(failed)?;
        let asked = request.vote;
        let response = tokio::spawn(async move { door.handle_install(request).await })
            .await
            .map_err(failed)?
            .map_err(failed)?;
        self.judge_answer(&asked, &response.vote).map_err(failed)?;
        Ok(install_from_wire(response).map_err(failed)?)
    }
}

// ---------------------------------------------------------------------------
// Cluster fixture
// ---------------------------------------------------------------------------

struct NodeHandle {
    raft: MemRaft,
    store: MetaRaftStore,
    sim: SimStorage,
    root: String,
}

struct Cluster {
    seed: u64,
    router: Router,
    nodes: BTreeMap<NodeId, NodeHandle>,
    next_request: u128,
}

impl Cluster {
    async fn boot(seed: u64) -> Self {
        Self::boot_with_audit_sink(seed, None).await
    }

    /// Boot with every replica delivering its applied audit records to
    /// `sink` instead of the process-wide auditor, from before the bootstrap
    /// entry is applied. The process-wide recorder holds the records of every
    /// cluster the tests in this binary boot concurrently, all with node ids
    /// 1 to 3, so it cannot tell this cluster's records from theirs (review
    /// of #998).
    async fn boot_with_audit_sink(
        seed: u64,
        sink: Option<Arc<dyn vtop_meta::audit::Auditor>>,
    ) -> Self {
        let router = Router::new(seed);
        let config = Arc::new(
            Config {
                cluster_name: "vtop-meta-raft".into(),
                election_timeout_min: 10_000,
                election_timeout_max: 20_000,
                heartbeat_interval: 1_000,
                // Explicit triggers only — no wall-clock elections.
                enable_tick: false,
                enable_heartbeat: false,
                enable_elect: false,
                snapshot_policy: SnapshotPolicy::Never,
                max_in_snapshot_log_to_keep: 1,
                purge_batch_size: 1,
                ..Default::default()
            }
            .validate()
            .expect("raft config"),
        );

        let mut nodes = BTreeMap::new();
        for id in [1u64, 2, 3] {
            let handle = spawn_node(id, seed, router.clone(), config.clone())
                .await
                .unwrap_or_else(|e| panic!("spawn node {id} seed={seed:#x}: {e}"));
            if let Some(sink) = &sink {
                handle.store.set_audit_sink(sink.clone());
            }
            nodes.insert(id, handle);
        }

        let cluster = Self {
            seed,
            router,
            nodes,
            next_request: 1,
        };
        let members: BTreeSet<NodeId> = [1, 2, 3].into_iter().collect();
        // `initialize` already appends membership at index 0 and starts an
        // election on this node — do not call `trigger().elect()` again or the
        // term advances while a term-1 client write may still be in flight.
        cluster.nodes[&1]
            .raft
            .initialize(members)
            .await
            .unwrap_or_else(|e| panic!("initialize seed={seed:#x}: {e}"));
        cluster.wait_leader().await;
        cluster
    }

    fn leader_id(&self) -> NodeId {
        for (id, node) in &self.nodes {
            let metrics = node.raft.metrics().borrow().clone();
            if metrics.state == ServerState::Leader {
                return *id;
            }
        }
        panic!("no leader seed={:#x}", self.seed);
    }

    fn leader(&self) -> &NodeHandle {
        &self.nodes[&self.leader_id()]
    }

    /// Poll metrics with yields, capped paused-time advances, and heartbeats.
    ///
    /// Advances are capped well below `election_timeout_max` (leader lease) so
    /// the leader does not step down, but are enough to fire openraft's 1ms
    /// chunked-snapshot sleeps under `start_paused`.
    async fn wait_until(&self, label: &str, mut pred: impl FnMut(&Self) -> bool) {
        // Cap paused-time advances well below leader_lease (= election_timeout_max
        // = 20s). openraft's chunked snapshot transport sleeps 1ms between chunks;
        // under start_paused those sleeps never complete without advance().
        let mut advanced_ms = 0u64;
        for step in 0..500_000u32 {
            if pred(self) {
                return;
            }
            tokio::task::yield_now().await;
            if advanced_ms < 5_000 {
                tokio::time::advance(Duration::from_millis(1)).await;
                advanced_ms += 1;
            }
            if step % 1_000 == 999 {
                if let Some((_, node)) = self
                    .nodes
                    .iter()
                    .find(|(_, n)| n.raft.metrics().borrow().state == ServerState::Leader)
                {
                    let _ = node.raft.trigger().heartbeat().await;
                }
            }
        }
        panic!("{label} timed out seed={:#x}", self.seed);
    }

    async fn wait_leader(&self) {
        self.wait_until("leader election", |cluster| {
            cluster
                .nodes
                .values()
                .filter(|n| n.raft.metrics().borrow().state == ServerState::Leader)
                .count()
                == 1
        })
        .await;
        let leaders: Vec<_> = self
            .nodes
            .iter()
            .filter(|(_, n)| n.raft.metrics().borrow().state == ServerState::Leader)
            .map(|(id, _)| *id)
            .collect();
        assert_eq!(
            leaders.len(),
            1,
            "expected exactly one leader, got {leaders:?} seed={:#x}",
            self.seed
        );
        let term = self.nodes[&leaders[0]].raft.metrics().borrow().current_term;
        // Give followers a moment to learn the leader id.
        self.wait_until("followers see leader", |cluster| {
            cluster.nodes.values().all(|n| {
                let m = n.raft.metrics().borrow().clone();
                m.state == ServerState::Leader || m.current_leader == Some(leaders[0])
            })
        })
        .await;
        for (id, node) in &self.nodes {
            let m = node.raft.metrics().borrow().clone();
            if m.state == ServerState::Leader {
                assert_eq!(m.current_term, term);
            } else {
                assert_eq!(
                    m.current_leader,
                    Some(leaders[0]),
                    "node {id} disagrees on leader seed={:#x}",
                    self.seed
                );
            }
        }
    }

    async fn write(&mut self, command: MetadataCommand) -> MetadataResponse {
        let leader = self.leader_id();
        let resp = self.nodes[&leader]
            .raft
            .client_write(command)
            .await
            .unwrap_or_else(|e| panic!("client_write seed={:#x}: {e}", self.seed));
        let _ = self.nodes[&leader].raft.trigger().heartbeat().await;
        let applied = resp.log_id.index;
        self.wait_applied_at_least(applied).await;
        MetadataResponse::decode(&resp.data)
            .unwrap_or_else(|e| panic!("decode response seed={:#x}: {e}", self.seed))
    }

    async fn wait_applied_at_least(&self, index: u64) {
        self.wait_until(&format!("applied>={index}"), |cluster| {
            cluster.nodes.values().all(|n| {
                n.raft
                    .metrics()
                    .borrow()
                    .last_applied
                    .map(|id| id.index >= index)
                    .unwrap_or(false)
            })
        })
        .await;
    }

    fn envelope(&mut self) -> CommandEnvelope {
        let request_id = Uuid::from_u128(self.next_request);
        self.next_request += 1;
        CommandEnvelope {
            request_id,
            issued_at_ms: 1_750_000_000_000,
        }
    }

    fn assert_converged_snapshots(&self) {
        let mut encoded: Option<Vec<u8>> = None;
        for (id, node) in &self.nodes {
            let bytes = node.store.with_storage(|storage| {
                storage
                    .state()
                    .encode_snapshot()
                    .unwrap_or_else(|e| panic!("encode snapshot node {id}: {e}"))
            });
            match &encoded {
                None => encoded = Some(bytes),
                Some(prev) => assert_eq!(
                    prev, &bytes,
                    "node {id} snapshot diverged seed={:#x}",
                    self.seed
                ),
            }
        }
    }

    async fn take_and_shutdown(&mut self, id: NodeId) -> (SimStorage, String) {
        let node = self.nodes.remove(&id).expect("node present");
        self.router.unregister(id);
        let sim = node.sim.clone();
        let root = node.root.clone();
        node.raft
            .shutdown()
            .await
            .unwrap_or_else(|e| panic!("shutdown {id} seed={:#x}: {e}", self.seed));
        (sim, root)
    }

    async fn restart_node(&mut self, id: NodeId, sim: SimStorage, root: String) {
        self.start_again(id, sim, root).await;
        // Nudge the leader so replication resumes toward the restarted node.
        let leader = self.leader_id();
        let _ = self.nodes[&leader].raft.trigger().heartbeat().await;
    }

    /// The same for a group that can be without a leader.
    async fn start_again(&mut self, id: NodeId, sim: SimStorage, root: String) {
        let handle = spawn_node_on(id, self.seed, self.router.clone(), explicit(), sim, root)
            .await
            .unwrap_or_else(|e| panic!("restart {id} seed={:#x}: {e}", self.seed));
        self.nodes.insert(id, handle);
    }

    fn state_of(&self, id: NodeId) -> ServerState {
        self.nodes[&id].raft.metrics().borrow().state
    }

    /// Let everything happen that waits for nothing but its turn.
    async fn settle(&self) {
        for _ in 0..2_000 {
            tokio::task::yield_now().await;
        }
    }

    /// Longer than a leader's lease and any election timeout.
    async fn leases_end(&self) {
        tokio::time::advance(Duration::from_secs(21)).await;
    }
}

/// Nothing happens without a trigger.
fn explicit() -> Arc<Config> {
    Arc::new(
        Config {
            cluster_name: "vtop-meta-raft".into(),
            election_timeout_min: 10_000,
            election_timeout_max: 20_000,
            heartbeat_interval: 1_000,
            enable_tick: false,
            enable_heartbeat: false,
            enable_elect: false,
            snapshot_policy: SnapshotPolicy::Never,
            max_in_snapshot_log_to_keep: 1,
            purge_batch_size: 1,
            ..Default::default()
        }
        .validate()
        .expect("raft config"),
    )
}

async fn spawn_node(
    id: NodeId,
    seed: u64,
    router: Router,
    config: Arc<Config>,
) -> Result<NodeHandle, String> {
    let sim = SimStorage::new();
    let root = format!("/meta/{id}");
    sim.create_dir_all(std::path::Path::new(&root));
    spawn_node_on(id, seed, router, config, sim, root).await
}

/// Tiny chunks, so that a purge removes files.
fn tiny() -> MetaStorageConfig {
    MetaStorageConfig {
        log: MetaLogConfig {
            max_chunk_bytes: 256,
        },
    }
}

async fn spawn_node_on(
    id: NodeId,
    seed: u64,
    router: Router,
    config: Arc<Config>,
    sim: SimStorage,
    root: String,
) -> Result<NodeHandle, String> {
    let env = sim.env(seed ^ id);
    let store = MetaRaftStore::open_tiny(&env, &root, CLUSTER).map_err(|e| e.to_string())?;
    let log_store = MetaRaftLogStore::new(store.clone());
    let state_machine = MetaRaftStateMachine::new(store.clone()).with_node_id(id);
    let network = NetworkFactory {
        router: router.clone(),
        source: id,
    };
    let raft = Raft::new(id, config, network, log_store, state_machine)
        .await
        .map_err(|e| e.to_string())?;
    router.register(id, raft.clone(), &store);
    Ok(NodeHandle {
        raft,
        store,
        sim,
        root,
    })
}

fn register_cmd(env: CommandEnvelope, node_uuid: Uuid) -> MetadataCommand {
    MetadataCommand::RegisterNode {
        env,
        node_uuid,
        addr: format!("10.0.0.{}:9200", node_uuid.as_u128() & 0xff),
        expected_generation: None,
    }
}

// ---------------------------------------------------------------------------
// Scenarios
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn three_node_bootstrap_converges_to_byte_identical_snapshots() {
    let seed = SEED;
    let mut cluster = Cluster::boot(seed).await;
    let leader = cluster.leader_id();
    assert!(
        (1..=3).contains(&leader),
        "leader out of range seed={seed:#x}"
    );

    for i in 0..10u128 {
        let env = cluster.envelope();
        let cmd = register_cmd(env, Uuid::from_u128(0x100 + i));
        let resp = cluster.write(cmd).await;
        assert!(
            matches!(resp, MetadataResponse::Ack { .. }),
            "write {i} seed={seed:#x}: {resp:?}"
        );
    }
    cluster.assert_converged_snapshots();
}

/// #694: every replica writes one applied audit record per audited
/// command, with the same request id and log index, from the state-machine
/// wrapper; a node-initiated command writes none; and a restarted replica
/// replaying its log at open writes nothing again.
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn every_replica_writes_one_applied_audit_record_per_audited_command() {
    use vtop_meta::audit::{AuditAction, AuditActor, AuditOutcome, AuditStage, Recording};
    let audit = Recording::installed();
    let seed = SEED ^ 0x694;
    let mut cluster = Cluster::boot(seed).await;
    // Request ids of this test only: the recording auditor is process-wide.
    let envelope = || CommandEnvelope {
        request_id: Uuid::new_v4(),
        issued_at_ms: 1_750_000_000_000,
    };
    let audited = envelope();
    cluster
        .write(register_cmd(audited, Uuid::from_u128(0x694)))
        .await;
    let records = audit.for_request(audited.request_id);
    assert_eq!(
        records.len(),
        3,
        "one applied record per replica: {records:?}"
    );
    let mut replicas: Vec<_> = records
        .iter()
        .map(|r| match r.actor {
            AuditActor::Replica(Some(id)) => id,
            ref other => panic!("an applied record names its replica, not {other:?}"),
        })
        .collect();
    replicas.sort_unstable();
    assert_eq!(replicas, vec![1, 2, 3]);
    let index = records[0]
        .log_index
        .expect("an applied record has its index");
    for record in &records {
        assert_eq!(record.stage, AuditStage::Applied);
        assert_eq!(record.action, AuditAction::ClusterPropose);
        assert_eq!(record.outcome, AuditOutcome::Success);
        assert_eq!(
            record.log_index,
            Some(index),
            "the same index on every replica"
        );
        assert!(record
            .params
            .contains(&("command", "RegisterNode".to_owned())));
    }

    // Rejected by the state machine (a generation that does not match): a
    // failure on every replica, with the reason.
    let rejected = envelope();
    cluster
        .write(MetadataCommand::RegisterNode {
            env: rejected,
            node_uuid: Uuid::from_u128(0x694),
            addr: "10.0.0.94:9200".to_owned(),
            expected_generation: Some(999),
        })
        .await;
    let records = audit.for_request(rejected.request_id);
    assert_eq!(records.len(), 3, "{records:?}");
    assert!(records.iter().all(|r| r.outcome == AuditOutcome::Failure
        && r.reason.as_deref().unwrap_or_default().contains("rejected")));

    // A replica restarted from its disk replays its log at open and writes
    // no record for what it had applied before.
    let follower = [1u64, 2, 3]
        .into_iter()
        .find(|id| *id != cluster.leader_id())
        .unwrap();
    let (sim, root) = cluster.take_and_shutdown(follower).await;
    cluster.restart_node(follower, sim, root).await;
    let after = envelope();
    cluster
        .write(register_cmd(after, Uuid::from_u128(0x695)))
        .await;
    assert_eq!(
        audit.for_request(audited.request_id).len(),
        3,
        "a restart must not write the applied records again"
    );
    assert_eq!(audit.for_request(after.request_id).len(), 3);
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn leader_isolation_elects_new_leader_and_heals_without_losing_committed_writes() {
    let seed = SEED ^ 0x11;
    let mut cluster = Cluster::boot(seed).await;

    // Baseline committed prefix.
    for i in 0..3u128 {
        let env = cluster.envelope();
        cluster
            .write(register_cmd(env, Uuid::from_u128(0x200 + i)))
            .await;
    }
    let old_leader = cluster.leader_id();
    let baseline = cluster
        .leader()
        .store
        .with_storage(|s| s.state().encode_snapshot().expect("baseline snapshot"));

    // Partition the leader; elect among the remaining majority.
    cluster.router.isolate(old_leader);
    // A write it can no longer commit.
    let env = cluster.envelope();
    let waiting = tokio::spawn({
        let raft = cluster.nodes[&old_leader].raft.clone();
        let command = register_cmd(env, Uuid::from_u128(0x400));
        async move { raft.client_write(command).await }
    });
    let candidate = [1u64, 2, 3]
        .into_iter()
        .find(|id| *id != old_leader)
        .unwrap();
    cluster.nodes[&candidate]
        .raft
        .trigger()
        .elect()
        .await
        .unwrap_or_else(|e| panic!("elect after isolation seed={seed:#x}: {e}"));

    // Wait until a *different* node is leader.
    for _ in 0..50 {
        tokio::task::yield_now().await;
        let leaders: Vec<_> = cluster
            .nodes
            .iter()
            .filter(|(id, n)| {
                **id != old_leader && n.raft.metrics().borrow().state == ServerState::Leader
            })
            .map(|(id, _)| *id)
            .collect();
        if leaders.len() == 1 {
            break;
        }
        // Nudge election on the other survivor too.
        let other = [1u64, 2, 3]
            .into_iter()
            .find(|id| *id != old_leader && *id != candidate)
            .unwrap();
        let _ = cluster.nodes[&other].raft.trigger().elect().await;
        tokio::task::yield_now().await;
    }
    let new_leader = cluster
        .nodes
        .iter()
        .find(|(id, n)| {
            **id != old_leader && n.raft.metrics().borrow().state == ServerState::Leader
        })
        .map(|(id, _)| *id)
        .unwrap_or_else(|| panic!("no new leader after isolation seed={seed:#x}"));
    assert_ne!(new_leader, old_leader);

    // New leader commits additional writes (majority of {survivors}).
    for i in 0..3u128 {
        let env = cluster.envelope();
        let cmd = register_cmd(env, Uuid::from_u128(0x300 + i));
        let resp = cluster.nodes[&new_leader]
            .raft
            .client_write(cmd)
            .await
            .unwrap_or_else(|e| panic!("write on new leader seed={seed:#x}: {e}"));
        let _ = cluster.nodes[&new_leader].raft.trigger().heartbeat().await;
        // Only wait on the majority (exclude isolated old leader).
        let need = resp.log_id.index;
        for _ in 0..200_000u32 {
            let ready = cluster.nodes.iter().all(|(id, n)| {
                *id == old_leader
                    || n.raft
                        .metrics()
                        .borrow()
                        .last_applied
                        .map(|id| id.index >= need)
                        .unwrap_or(false)
            });
            if ready {
                break;
            }
            tokio::task::yield_now().await;
            let _ = cluster.nodes[&new_leader].raft.trigger().heartbeat().await;
        }
        let majority_ok = cluster.nodes.iter().all(|(id, n)| {
            *id == old_leader
                || n.raft
                    .metrics()
                    .borrow()
                    .last_applied
                    .map(|id| id.index >= need)
                    .unwrap_or(false)
        });
        assert!(majority_ok, "majority did not apply {need} seed={seed:#x}");
    }

    // Heal; old leader must catch up. Baseline committed writes must remain.
    cluster.router.heal(old_leader);
    let _ = cluster.nodes[&new_leader].raft.trigger().heartbeat().await;
    let target = cluster.nodes[&new_leader]
        .raft
        .metrics()
        .borrow()
        .last_applied
        .map(|id| id.index)
        .unwrap_or(0);
    cluster.wait_applied_at_least(target).await;
    cluster.assert_converged_snapshots();

    // The write that waited is answered with a redirect to the new leader once
    // that one's log replaces it. `AdminClient` counts on it (#727): it follows
    // such a late redirect even to a voter that did not lead when it was asked.
    let refused = tokio::time::timeout(Duration::from_secs(60), waiting)
        .await
        .expect("the write that waited is answered")
        .unwrap()
        .expect_err("the old leader committed alone");
    assert!(
        matches!(
            &refused,
            RaftError::APIError(openraft::error::ClientWriteError::ForwardToLeader(to))
                if to.leader_id == Some(new_leader)
        ),
        "{refused:?} seed={seed:#x}"
    );

    // Committed prefix from before the partition is still present.
    let final_snap = cluster
        .leader()
        .store
        .with_storage(|s| s.state().encode_snapshot().expect("final snapshot"));
    assert!(
        final_snap.len() >= baseline.len(),
        "final state shrank after heal seed={seed:#x}"
    );
    for i in 0..3u128 {
        let key = MetaKey::Node {
            node_uuid: Uuid::from_u128(0x200 + i),
        };
        for (id, node) in &cluster.nodes {
            let present = node
                .store
                .with_storage(|s| s.state().record(&key).is_some());
            assert!(
                present,
                "node {id} lost baseline node 0x{:x} seed={seed:#x}",
                0x200 + i
            );
        }
    }
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn follower_restart_recovers_from_sim_disk_and_catches_up() {
    let seed = SEED ^ 0x22;
    let mut cluster = Cluster::boot(seed).await;
    for i in 0..4u128 {
        let env = cluster.envelope();
        cluster
            .write(register_cmd(env, Uuid::from_u128(0x400 + i)))
            .await;
    }

    let follower = [1u64, 2, 3]
        .into_iter()
        .find(|id| *id != cluster.leader_id())
        .unwrap();
    let (sim, root) = cluster.take_and_shutdown(follower).await;

    for i in 0..4u128 {
        let env = cluster.envelope();
        cluster
            .write(register_cmd(env, Uuid::from_u128(0x500 + i)))
            .await;
    }

    cluster.restart_node(follower, sim, root).await;
    let target = cluster
        .leader()
        .raft
        .metrics()
        .borrow()
        .last_applied
        .map(|id| id.index)
        .unwrap_or(0);
    // Leader heartbeat so the restarted follower is driven.
    for _ in 0..20 {
        let _ = cluster.leader().raft.trigger().heartbeat().await;
        tokio::task::yield_now().await;
        let applied = cluster.nodes[&follower]
            .raft
            .metrics()
            .borrow()
            .last_applied
            .map(|id| id.index)
            .unwrap_or(0);
        if applied >= target {
            break;
        }
        tokio::task::yield_now().await;
    }
    cluster.wait_applied_at_least(target).await;
    cluster.assert_converged_snapshots();
}

/// The directory of a follower in which an older release left a purged frontier
/// above everything the follower holds. It joins the group again.
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn a_follower_with_a_purged_frontier_it_never_reached_catches_up() {
    let seed = SEED ^ 0x5b;
    let mut cluster = Cluster::boot(seed).await;
    let follower = [1u64, 2, 3]
        .into_iter()
        .find(|id| *id != cluster.leader_id())
        .unwrap();
    let (sim, root) = cluster.take_and_shutdown(follower).await;
    for i in 0..6u128 {
        let env = cluster.envelope();
        cluster
            .write(register_cmd(env, Uuid::from_u128(0x5b00 + i)))
            .await;
    }
    let last = cluster.leader().raft.metrics().borrow().last_applied;
    let last = last.expect("the leader has applied its writes");
    let mut storage = MetaStorage::open_with(&sim.env(seed), &root, CLUSTER, tiny()).unwrap();
    assert!(storage.last_applied() < last.index + 1);
    storage
        .save_purged(last.leader_id.term, last.index + 1)
        .unwrap();
    drop(storage);

    cluster.restart_node(follower, sim, root).await;
    let env = cluster.envelope();
    cluster
        .write(register_cmd(env, Uuid::from_u128(0x5bff)))
        .await;
    cluster.assert_converged_snapshots();
}

/// An earlier release was killed while it installed a snapshot. When it started
/// again it took the end of that snapshot for the end of its log, was elected
/// with that, and stopped at its first own entry, because the entries before it
/// were not there. Now this release starts with its directory. An entry that a
/// client was told of is not in it, and must stay in the group.
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn a_node_elected_with_a_log_it_does_not_have_takes_no_committed_entry_away() {
    let seed = SEED ^ 0x5b1;
    let mut cluster = Cluster::boot(seed).await;
    for i in 0..3u128 {
        let env = cluster.envelope();
        cluster
            .write(register_cmd(env, Uuid::from_u128(0x5b10 + i)))
            .await;
    }
    let leader = cluster.leader_id();
    let mut followers = [1u64, 2, 3].into_iter().filter(|id| *id != leader);
    let (behind, other) = (followers.next().unwrap(), followers.next().unwrap());
    let (sim, root) = cluster.take_and_shutdown(behind).await;

    // `other` has the entry. Only the leader and the client know that it is
    // committed when the leader goes away for good.
    let applied = |c: &Cluster, id: NodeId| c.nodes[&id].raft.metrics().borrow().last_applied;
    cluster.router.hold_commits_at(applied(&cluster, other));
    let told = Uuid::from_u128(0x5b20);
    let env = cluster.envelope();
    let written = cluster.nodes[&leader]
        .raft
        .client_write(register_cmd(env, told))
        .await
        .unwrap()
        .log_id;
    let _ = cluster.take_and_shutdown(leader).await;
    cluster.router.hold_commits_at(None);
    assert!(applied(&cluster, other) < Some(written));

    // `other` votes for a log that ends with it.
    cluster.leases_end().await;
    let term = written.leader_id.term;
    let vote = Vote::new(term + 1, behind);
    let answer = cluster.nodes[&other]
        .raft
        .vote(VoteRequest::new(vote, Some(written)))
        .await
        .unwrap();
    assert!(answer.vote_granted, "{answer:?}");

    // What the earlier release leaves. A debug build of openraft does not start
    // with that, so it is not done by running it.
    let mut storage = MetaStorage::open_with(&sim.env(seed), &root, CLUSTER, tiny()).unwrap();
    assert!(storage.log().last_index() < Some(written.index + 1));
    storage.save_purged(term, written.index + 1).unwrap();
    for vote_committed in [false, true] {
        storage
            .save_hard_state(HardState {
                term: term + 1,
                voted_for: Some(MetaNodeId(behind)),
                vote_committed,
            })
            .unwrap();
    }
    drop(storage);

    cluster.start_again(behind, sim, root).await;
    cluster.settle().await;
    let leads = |c: &Cluster| {
        [behind, other]
            .into_iter()
            .any(|id| c.state_of(id) == ServerState::Leader)
    };
    if !leads(&cluster) {
        // With the log it has, it does not win.
        cluster.nodes[&behind].raft.trigger().elect().await.unwrap();
        cluster.settle().await;
        assert!(!leads(&cluster), "it won with a shorter log");
    }
    for _ in 0..4 {
        if leads(&cluster) {
            break;
        }
        cluster.nodes[&other].raft.trigger().elect().await.unwrap();
        cluster.settle().await;
    }
    cluster.wait_leader().await;
    let env = cluster.envelope();
    cluster
        .write(register_cmd(env, Uuid::from_u128(0x5b30)))
        .await;
    for (id, node) in &cluster.nodes {
        let key = MetaKey::Node { node_uuid: told };
        let there = node
            .store
            .with_storage(|s| s.state().record(&key).is_some());
        assert!(there, "the confirmed entry is gone from node {id}");
    }
    cluster.assert_converged_snapshots();
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn snapshot_install_brings_blank_follower_to_byte_identical_state() {
    let seed = SEED ^ 0x33;
    let mut cluster = Cluster::boot(seed).await;

    // Enough entries that a snapshot is meaningful.
    for i in 0..20u128 {
        let env = cluster.envelope();
        cluster
            .write(register_cmd(env, Uuid::from_u128(0x600 + i)))
            .await;
    }

    let leader = cluster.leader_id();
    cluster.nodes[&leader]
        .raft
        .trigger()
        .snapshot()
        .await
        .unwrap_or_else(|e| panic!("snapshot seed={seed:#x}: {e}"));
    cluster
        .wait_until("leader snapshot", |c| {
            c.nodes[&leader].raft.metrics().borrow().snapshot.is_some()
        })
        .await;

    let snap_index = cluster.nodes[&leader]
        .raft
        .metrics()
        .borrow()
        .snapshot
        .map(|id| id.index)
        .unwrap_or(0);
    cluster.nodes[&leader]
        .raft
        .trigger()
        .purge_log(snap_index)
        .await
        .unwrap_or_else(|e| panic!("purge seed={seed:#x}: {e}"));

    // Replace a follower with a blank disk. openraft's chunked snapshot RPC
    // path sleeps 1ms between chunks (and hard-TTLs the install), which is
    // awkward under start_paused; install the leader snapshot directly through
    // the adapter's RaftStateMachine::install_snapshot via install_full_snapshot.
    let follower = [1u64, 2, 3].into_iter().find(|id| *id != leader).unwrap();
    let _ = cluster.take_and_shutdown(follower).await;
    let blank = SimStorage::new();
    let root = format!("/meta/{follower}");
    blank.create_dir_all(std::path::Path::new(&root));
    cluster.restart_node(follower, blank, root).await;

    let mut leader_sm = MetaRaftStateMachine::new(cluster.nodes[&leader].store.clone());
    let snapshot = leader_sm
        .get_current_snapshot()
        .await
        .unwrap_or_else(|e| panic!("leader get_current_snapshot seed={seed:#x}: {e}"))
        .unwrap_or_else(|| panic!("leader has no snapshot on disk seed={seed:#x}"));
    let vote = cluster.nodes[&leader].raft.metrics().borrow().vote;
    cluster.nodes[&follower]
        .raft
        .install_full_snapshot(vote, snapshot)
        .await
        .unwrap_or_else(|e| panic!("install_full_snapshot seed={seed:#x}: {e}"));

    // One more committed write forces log replication of the post-snapshot
    // suffix; wait_until advances paused time so any residual chunk sleeps fire.
    let env = cluster.envelope();
    cluster
        .write(register_cmd(env, Uuid::from_u128(0x6ff)))
        .await;
    cluster.assert_converged_snapshots();
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn lease_fencing_epochs_are_strictly_monotonic_across_the_cluster() {
    let seed = SEED ^ 0x44;
    let mut cluster = Cluster::boot(seed).await;

    let node_uuid = Uuid::from_u128(0x10);
    let topic_uuid = Uuid::from_u128(0x20);
    let range_uuid = Uuid::from_u128(0x21);

    let env = cluster.envelope();
    let resp = cluster.write(register_cmd(env, node_uuid)).await;
    assert!(matches!(resp, MetadataResponse::Ack { .. }), "{resp:?}");

    // Nodes must be Active to hold leases — RegisterNode already inserts Active.
    let _ = NodeState::Active;

    let env = cluster.envelope();
    let resp = cluster
        .write(MetadataCommand::CreateTopic {
            env,
            name: "events.v1".into(),
            topic_uuid,
            root_range_uuid: range_uuid,
        })
        .await;
    assert!(
        matches!(resp, MetadataResponse::TopicCreated { .. }),
        "CreateTopic seed={seed:#x}: {resp:?}"
    );

    // CreateTopic inserts the root range at generation 0. Grant and Release
    // each bump generation, so every subsequent command must CAS the latest.
    let mut expected_generation = 0u64;
    let mut expected_epoch = 0u64;
    for round in 0..3u64 {
        let env = cluster.envelope();
        let resp = cluster
            .write(MetadataCommand::GrantRangeLease {
                env,
                topic_uuid,
                range_uuid,
                holder_node_uuid: node_uuid,
                expected_range_generation: expected_generation,
            })
            .await;
        match resp {
            MetadataResponse::LeaseGranted { fencing_epoch } => {
                expected_epoch += 1;
                assert_eq!(
                    fencing_epoch, expected_epoch,
                    "grant round {round} seed={seed:#x}"
                );
            }
            other => panic!("grant round {round} seed={seed:#x}: {other:?}"),
        }
        let env = cluster.envelope();
        let resp = cluster
            .write(MetadataCommand::ReleaseRangeLease {
                env,
                topic_uuid,
                range_uuid,
                expected_fencing_epoch: expected_epoch,
            })
            .await;
        match resp {
            MetadataResponse::Ack { generation } => {
                // Grant bumped generation too; release's Ack is authoritative.
                expected_generation = generation;
            }
            other => panic!("release round {round} seed={seed:#x}: {other:?}"),
        }
    }

    // Final grant so a lease is held at the terminal epoch.
    let env = cluster.envelope();
    let resp = cluster
        .write(MetadataCommand::GrantRangeLease {
            env,
            topic_uuid,
            range_uuid,
            holder_node_uuid: node_uuid,
            expected_range_generation: expected_generation,
        })
        .await;
    let MetadataResponse::LeaseGranted { fencing_epoch } = resp else {
        panic!("final grant seed={seed:#x}: {resp:?}");
    };
    assert_eq!(fencing_epoch, expected_epoch + 1);

    let range_key = MetaKey::Range {
        topic_uuid,
        range_uuid,
    };
    for (id, node) in &cluster.nodes {
        let epoch = node
            .store
            .with_storage(|s| match s.state().record(&range_key) {
                Some(MetaValue::Range(range)) => range.fencing_epoch,
                other => panic!("node {id} missing range seed={seed:#x}: {other:?}"),
            });
        assert_eq!(
            epoch,
            expected_epoch + 1,
            "node {id} fencing epoch seed={seed:#x}"
        );
    }
    cluster.assert_converged_snapshots();
}

/// #555: a lease deadline used to be the PROPOSER's wall clock plus the lease
/// length, trusted without limit. A data node with a fast clock then saw every
/// incumbent's lease as expired and stole it, and one holding a lease stamped
/// its own deadline an hour into the future, so after it died nobody could take
/// over until that hour passed. The leader now refuses a lease request whose
/// clock is further from its own than a quarter of the lease, before it is
/// replicated; within the bound the proposer's value is kept (the lease agent
/// compares the recorded deadline with its own clock, so silently moving it
/// into the leader's clock domain would make a skewed holder re-acquire its
/// own fresh lease every round).
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn the_leader_refuses_a_skewed_lease_proposer_so_it_cannot_steal_or_poison_a_lease() {
    use std::sync::atomic::{AtomicI64, Ordering};
    use vtop_meta::{Consensus, ConsensusError, MetadataError, OpenraftConsensus};

    const LEADER_NOW: i64 = 1_750_000_100_000;
    const HOUR_MS: i64 = 3_600_000;
    const LEASE_MS: u64 = 15_000; // tolerance: the 1 000 ms floor (a twentieth is 750)

    let seed = SEED ^ 0x555;
    let mut cluster = Cluster::boot(seed).await;
    let (holder, rival) = (Uuid::from_u128(0x10), Uuid::from_u128(0x11));
    let (topic_uuid, range_uuid) = (Uuid::from_u128(0x20), Uuid::from_u128(0x21));
    for node in [holder, rival] {
        let env = cluster.envelope();
        let resp = cluster.write(register_cmd(env, node)).await;
        assert!(matches!(resp, MetadataResponse::Ack { .. }), "{resp:?}");
    }
    let env = cluster.envelope();
    let resp = cluster
        .write(MetadataCommand::CreateTopic {
            env,
            name: "events.v1".into(),
            topic_uuid,
            root_range_uuid: range_uuid,
        })
        .await;
    assert!(
        matches!(resp, MetadataResponse::TopicCreated { .. }),
        "{resp:?}"
    );

    // The consensus façade over the LEADER's raft, with a clock we control and
    // the applied state attached (the dedup check reads it).
    let leader_clock = std::sync::Arc::new(AtomicI64::new(LEADER_NOW));
    let consensus = OpenraftConsensus::new(cluster.leader().raft.clone())
        .with_store(cluster.leader().store.clone());
    {
        let clock = leader_clock.clone();
        consensus.set_leader_clock(move || clock.load(Ordering::SeqCst));
    }
    let read_range = |cluster: &Cluster| {
        let range_key = MetaKey::Range {
            topic_uuid,
            range_uuid,
        };
        cluster
            .leader()
            .store
            .with_storage(|s| match s.state().record(&range_key) {
                Some(MetaValue::Range(range)) => range.clone(),
                other => panic!("missing range seed={seed:#x}: {other:?}"),
            })
    };
    let envelope = |cluster: &mut Cluster, issued_at_ms: i64| CommandEnvelope {
        issued_at_ms,
        ..cluster.envelope()
    };
    let acquire =
        |env, holder_node_uuid, expected_range_generation| MetadataCommand::AcquireRangeLease {
            env,
            topic_uuid,
            range_uuid,
            holder_node_uuid,
            expected_range_generation,
            lease_duration_ms: LEASE_MS,
        };
    let renew = |env, holder_node_uuid, expected_fencing_epoch| MetadataCommand::RenewRangeLease {
        env,
        topic_uuid,
        range_uuid,
        holder_node_uuid,
        expected_fencing_epoch,
        lease_duration_ms: LEASE_MS,
    };

    // 1. A candidate an hour FAST is refused outright: nothing is replicated,
    //    the range keeps no lease. (Before, it won, with a deadline an hour out.)
    let generation = read_range(&cluster).generation;
    let env = envelope(&mut cluster, LEADER_NOW + HOUR_MS);
    match consensus.propose(acquire(env, holder, generation)).await {
        Err(ConsensusError::ClockSkew { skew_ms, bound_ms }) => {
            assert_eq!((skew_ms, bound_ms), (HOUR_MS, 1_000), "seed={seed:#x}");
        }
        other => panic!("a fast-clocked candidate was not refused (seed={seed:#x}): {other:?}"),
    }
    assert!(
        read_range(&cluster).lease.is_none(),
        "nothing was replicated"
    );

    // 2. So is one an hour SLOW — the bound is symmetric.
    let env = envelope(&mut cluster, LEADER_NOW - HOUR_MS);
    assert!(matches!(
        consensus.propose(acquire(env, holder, generation)).await,
        Err(ConsensusError::ClockSkew { skew_ms, .. }) if skew_ms == -HOUR_MS
    ));

    // 3. A candidate whose clock is merely a little off (500 ms) wins, and its
    //    value is KEPT: the deadline is the proposer's time plus the lease, so
    //    the agent that holds it compares like with like.
    let env = envelope(&mut cluster, LEADER_NOW + 500);
    let granted = acquire(env, holder, generation);
    let receipt = consensus.propose(granted.clone()).await.unwrap();
    assert!(
        matches!(receipt.response, MetadataResponse::LeaseGranted { .. }),
        "seed={seed:#x}: {:?}",
        receipt.response
    );
    let _ = cluster.leader().raft.trigger().heartbeat().await;
    cluster
        .wait_applied_at_least(receipt.log_id.index - 1)
        .await; // meta index is 1-based
    let epoch = read_range(&cluster).fencing_epoch;
    let deadline = LEADER_NOW + 500 + LEASE_MS as i64;
    assert_eq!(
        read_range(&cluster).lease.expect("a lease").expires_at_ms,
        Some(deadline),
        "within the bound the proposer's clock is kept (seed={seed:#x})"
    );

    // 4. A retry of a request that already COMMITTED is answered from the dedup
    //    table even when its timestamp has aged past the bound since: a skew
    //    error about a request that succeeded would tell the caller it failed.
    leader_clock.store(LEADER_NOW + HOUR_MS, Ordering::SeqCst);
    let log_before = cluster.leader().raft.metrics().borrow().last_log_index;
    let retried = consensus.propose(granted).await;
    assert!(
        matches!(
            retried,
            Ok(ref r) if matches!(r.response, MetadataResponse::LeaseGranted { fencing_epoch } if fencing_epoch == epoch)
        ),
        "a committed request must be answered from the dedup table (seed={seed:#x}): {retried:?}"
    );
    // The receipt names a position at or after the entry that produced the
    // response - read with it, not from a metrics snapshot that can lag
    // (review of #566).
    let retried_index = retried.as_ref().unwrap().log_id.index;
    assert!(
        retried_index >= receipt.log_id.index,
        "the aged retry's receipt ({retried_index}) predates the original commit ({}) \
         (seed={seed:#x})",
        receipt.log_id.index
    );
    // ...answered, not re-proposed (review of #566): a stale command that
    // reached the log could be applied as new if the table evicted it first.
    assert_eq!(
        cluster.leader().raft.metrics().borrow().last_log_index,
        log_before,
        "the aged retry reached the log (seed={seed:#x})"
    );
    leader_clock.store(LEADER_NOW, Ordering::SeqCst);

    // 5. A FOLLOWER does not judge: its clock may differ from the proposer's
    //    by more than the bound while the leader's does not, and a skew error
    //    is not a redirect. It answers NotLeader, as it always has.
    let leader = cluster.leader_id();
    let follower = *cluster
        .nodes
        .keys()
        .find(|id| **id != leader)
        .expect("a follower");
    let on_follower = OpenraftConsensus::new(cluster.nodes[&follower].raft.clone())
        .with_store(cluster.nodes[&follower].store.clone());
    on_follower.set_leader_clock(|| LEADER_NOW);
    let env = envelope(&mut cluster, LEADER_NOW + HOUR_MS);
    let generation = read_range(&cluster).generation;
    assert!(
        matches!(
            on_follower.propose(acquire(env, rival, generation)).await,
            Err(ConsensusError::NotLeader { .. })
        ),
        "a follower must redirect, not report skew (seed={seed:#x})"
    );

    // 6. A fast-clocked rival is refused before it can try to take the live
    //    lease. (Before: it took the range.)
    let env = envelope(&mut cluster, LEADER_NOW + HOUR_MS);
    assert!(matches!(
        consensus.propose(acquire(env, rival, generation)).await,
        Err(ConsensusError::ClockSkew { .. })
    ));

    // 7. Renewals are held to the same bound, in both directions, and a
    //    refused renewal leaves the deadline alone.
    for skew in [HOUR_MS, -HOUR_MS] {
        let env = envelope(&mut cluster, LEADER_NOW + skew);
        assert!(
            matches!(
                consensus.propose(renew(env, holder, epoch)).await,
                Err(ConsensusError::ClockSkew { .. })
            ),
            "renewal {skew} ms off (seed={seed:#x})"
        );
    }
    assert_eq!(
        read_range(&cluster).lease.expect("a lease").expires_at_ms,
        Some(deadline)
    );

    // 8. Takeover timing follows the replicated deadline. One millisecond
    //    before it a rival with a good clock is turned away because the
    //    incumbent is live; at the deadline it wins.
    leader_clock.store(deadline - 1, Ordering::SeqCst);
    let env = envelope(&mut cluster, deadline - 1);
    let receipt = consensus
        .propose(acquire(env, rival, generation))
        .await
        .unwrap();
    match receipt.response {
        MetadataResponse::Rejected(MetadataError::InvalidTransition(why)) => {
            assert!(why.contains("still live"), "seed={seed:#x}: {why}")
        }
        other => panic!("a live lease was taken (seed={seed:#x}): {other:?}"),
    }
    let _ = cluster.leader().raft.trigger().heartbeat().await;
    cluster
        .wait_applied_at_least(receipt.log_id.index - 1)
        .await;
    let generation = read_range(&cluster).generation;
    leader_clock.store(deadline, Ordering::SeqCst);
    let env = envelope(&mut cluster, deadline);
    let receipt = consensus
        .propose(acquire(env, rival, generation))
        .await
        .unwrap();
    assert!(
        matches!(receipt.response, MetadataResponse::LeaseGranted { fencing_epoch } if fencing_epoch == epoch + 1),
        "at the replicated deadline the lease is up for election (seed={seed:#x}): {:?}",
        receipt.response
    );
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn single_node_client_write_commits() {
    let seed = SEED ^ 0x99;
    let router = Router::new(seed);
    let config = Arc::new(
        Config {
            cluster_name: "vtop-meta-raft-1".into(),
            election_timeout_min: 10_000,
            election_timeout_max: 20_000,
            heartbeat_interval: 1_000,
            enable_tick: false,
            enable_heartbeat: false,
            enable_elect: false,
            snapshot_policy: SnapshotPolicy::Never,
            max_in_snapshot_log_to_keep: 1,
            purge_batch_size: 1,
            ..Default::default()
        }
        .validate()
        .unwrap(),
    );
    let handle = spawn_node(1, seed, router.clone(), config).await.unwrap();
    let members: BTreeSet<NodeId> = [1].into_iter().collect();
    // initialize() already elects on a single-node membership.
    handle.raft.initialize(members).await.unwrap();
    for _ in 0..100_000u32 {
        if handle.raft.metrics().borrow().state == ServerState::Leader {
            break;
        }
        tokio::task::yield_now().await;
    }
    assert_eq!(handle.raft.metrics().borrow().state, ServerState::Leader);
    let cmd = register_cmd(
        CommandEnvelope {
            request_id: Uuid::from_u128(1),
            issued_at_ms: 1,
        },
        Uuid::from_u128(0x42),
    );
    let resp = handle.raft.client_write(cmd).await.expect("write");
    assert!(resp.log_id.index >= 1);
}

/// #727: the size of the applied state, as the metrics endpoint reads it.
/// Every node answers for its own copy, and a façade without applied state
/// answers nothing rather than zero.
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn a_node_reports_how_many_records_its_applied_state_holds() {
    use vtop_meta::{MetaStateSize, OpenraftConsensus};

    let seed = SEED ^ 0x727;
    let mut cluster = Cluster::boot(seed).await;
    let raft = cluster.leader().raft.clone();
    assert_eq!(OpenraftConsensus::new(raft.clone()).state_size(), None);
    let consensus = OpenraftConsensus::new(raft).with_store(cluster.leader().store.clone());
    let before = consensus.state_size().expect("nothing holds the store");

    let env = cluster.envelope();
    let resp = cluster
        .write(register_cmd(env, Uuid::from_u128(0x727)))
        .await;
    assert!(matches!(resp, MetadataResponse::Ack { .. }), "{resp:?}");

    assert_eq!(
        consensus.state_size(),
        Some(MetaStateSize {
            records: before.records + 1,
            newest_snapshot_bytes: None,
            groups_refused: 0,
            positions_refused: 0,
        }),
        "one node registered is one record; no snapshot was written"
    );
}

/// #743: a raise above the leader's own level never reaches the log. Applied
/// there it would stop this leader's Raft engine, and every voter on its
/// release with it, so the leader refuses it, names both levels, and leaves
/// the log and the level as they were.
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn a_raise_above_this_builds_level_is_refused_before_the_log() {
    use vtop_meta::{Consensus, ConsensusError, OpenraftConsensus};
    use vtop_meta::{BASELINE_FEATURE_LEVEL, SUPPORTED_FEATURE_LEVEL};

    let seed = SEED ^ 0x743;
    let mut cluster = Cluster::boot(seed).await;
    let consensus = OpenraftConsensus::new(cluster.leader().raft.clone())
        .with_store(cluster.leader().store.clone())
        .with_member_probe(this_build());
    let before = cluster
        .leader()
        .raft
        .metrics()
        .borrow()
        .last_log_index
        .unwrap_or(0);
    let above = SUPPORTED_FEATURE_LEVEL + 1;
    let env = cluster.envelope();
    match consensus
        .propose(MetadataCommand::SetFeatureLevel {
            env,
            feature_level: above,
        })
        .await
    {
        Err(ConsensusError::Refused(message)) => {
            assert!(
                message.contains(&format!("feature level {above}")),
                "{message}"
            );
            assert!(
                message.contains(&format!("({SUPPORTED_FEATURE_LEVEL})")),
                "{message}"
            );
            assert!(
                message.contains("Run the metadata tier on a release"),
                "{message}"
            );
            assert!(
                message.len() <= 256,
                "over the admin error bound: {message}"
            );
        }
        other => {
            panic!("a raise above this build's level was not refused (seed={seed:#x}): {other:?}")
        }
    }
    assert_eq!(
        cluster
            .leader()
            .raft
            .metrics()
            .borrow()
            .last_log_index
            .unwrap_or(0),
        before,
        "the refused raise reached the log"
    );
    assert_eq!(
        cluster
            .leader()
            .store
            .with_storage(|s| s.state().feature_level()),
        BASELINE_FEATURE_LEVEL
    );
}

/// #554: during a rolling upgrade an upgraded leader must not put a command
/// kind into the log that a voter still on the previous release cannot decode
/// - the old voter would fail the whole AppendEntries batch and append nothing
/// more. A command above the cluster's feature level is refused by the leader
/// before replication; once an operator raises the level (every voter
/// upgraded), the same command reaches the state machine on every node.
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn a_command_newer_than_the_clusters_feature_level_never_reaches_the_log() {
    use vtop_meta::{Consensus, ConsensusError, MetaNodeId, OpenraftConsensus};
    use vtop_meta::{BASELINE_FEATURE_LEVEL, SUPPORTED_FEATURE_LEVEL};

    let seed = SEED ^ 0x554;
    let mut cluster = Cluster::boot(seed).await;
    let consensus = OpenraftConsensus::new(cluster.leader().raft.clone())
        .with_store(cluster.leader().store.clone())
        .with_member_probe(this_build());
    let split = |env: CommandEnvelope| MetadataCommand::SplitRange {
        env,
        topic_uuid: Uuid::from_u128(0x20),
        parent_range_uuid: Uuid::from_u128(0x21),
        left_range_uuid: Uuid::from_u128(0x22),
        right_range_uuid: Uuid::from_u128(0x23),
        transition_id: Uuid::from_u128(0x24),
        barrier_offset: 0,
        expected_range_generation: 0,
        holder_node_uuid: Uuid::from_u128(0x10),
        fencing_epoch: 1,
    };
    let last_log = |cluster: &Cluster| {
        cluster
            .leader()
            .raft
            .metrics()
            .borrow()
            .last_log_index
            .unwrap_or(0)
    };

    let before = last_log(&cluster);
    let env = cluster.envelope();
    match consensus.propose(split(env)).await {
        Err(ConsensusError::FeatureNotEnabled { needed, enabled }) => {
            assert_eq!((needed, enabled), (4, BASELINE_FEATURE_LEVEL));
        }
        other => panic!("a gated command was not refused (seed={seed:#x}): {other:?}"),
    }
    assert_eq!(
        last_log(&cluster),
        before,
        "the refused command reached the log"
    );

    // A follower does not let it through on the strength of its role (a
    // role read before the write is a race: review) - it sends the caller
    // to the leader, which judges it.
    let leader_id = cluster.leader_id();
    let (follower_id, through_follower) = cluster
        .nodes
        .iter()
        .find(|(id, _)| **id != leader_id)
        .map(|(id, follower)| {
            (
                *id,
                OpenraftConsensus::new(follower.raft.clone()).with_store(follower.store.clone()),
            )
        })
        .unwrap();
    let env = cluster.envelope();
    match through_follower.propose(split(env)).await {
        Err(ConsensusError::NotLeader { leader }) => {
            assert_eq!(
                leader,
                Some(MetaNodeId(leader_id)),
                "follower {follower_id}"
            );
        }
        other => panic!("a follower let a gated command through (seed={seed:#x}): {other:?}"),
    }
    // Nor does a façade with no applied state to judge the level from.
    let storeless = OpenraftConsensus::new(cluster.leader().raft.clone());
    let env = cluster.envelope();
    assert!(
        matches!(
            storeless.propose(split(env)).await,
            Err(ConsensusError::Message(_))
        ),
        "a façade that cannot see the level must refuse (seed={seed:#x})"
    );
    assert_eq!(
        last_log(&cluster),
        before,
        "a refused command reached the log"
    );

    let env = cluster.envelope();
    let raised = consensus
        .propose(MetadataCommand::SetFeatureLevel {
            env,
            feature_level: SUPPORTED_FEATURE_LEVEL,
        })
        .await
        .unwrap();
    assert_eq!(
        raised.response,
        MetadataResponse::Ack {
            generation: u64::from(SUPPORTED_FEATURE_LEVEL)
        }
    );
    let _ = cluster.leader().raft.trigger().heartbeat().await;
    cluster.wait_applied_at_least(raised.log_id.index - 1).await; // meta index is 1-based
    for (id, node) in &cluster.nodes {
        assert_eq!(
            node.store.with_storage(|s| s.state().feature_level()),
            SUPPORTED_FEATURE_LEVEL,
            "node {id} (seed={seed:#x})"
        );
    }

    // Past the gate, the state machine judges it (no such topic here).
    let env = cluster.envelope();
    let judged = consensus.propose(split(env)).await.unwrap();
    assert!(
        matches!(judged.response, MetadataResponse::Rejected(_)),
        "{:?}",
        judged.response
    );
}

/// #577: a promotion report that carries a lineage verdict on each quorum
/// answer is the SAME command kind as v0.5.0's report with a payload v0.6.0
/// cannot decode (a new outcome tag). A cluster below the verdicts' level
/// must not get it into its log, while the verdict-less report the data node
/// falls back to keeps working - promotion must not stall on an old tier.
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn a_lineage_carrying_report_never_reaches_an_old_level_log() {
    use vtop_meta::{
        AnswerLineage, Consensus, ConsensusError, OpenraftConsensus, PromotionOutcome,
        QuorumAnswer, LINEAGE_VERDICTS_FEATURE_LEVEL,
    };

    let seed = SEED ^ 0x577;
    let mut cluster = Cluster::boot(seed).await;
    let consensus = OpenraftConsensus::new(cluster.leader().raft.clone())
        .with_store(cluster.leader().store.clone());
    let report =
        |env: CommandEnvelope, outcome: PromotionOutcome| MetadataCommand::ReportPromotionOutcome {
            env,
            topic_uuid: Uuid::from_u128(0x20),
            range_uuid: Uuid::from_u128(0x21),
            holder_node_uuid: Uuid::from_u128(0x10),
            fencing_epoch: 1,
            outcome,
        };
    let with_verdicts = PromotionOutcome::Established {
        boundary_offset: Some(5),
        sealed_prefix_end: None,
        quorum: vec![
            QuorumAnswer {
                node_uuid: Uuid::from_u128(0x10),
                offset: 5,
                lineage: Some(AnswerLineage::Agreed),
            },
            QuorumAnswer {
                node_uuid: Uuid::from_u128(0x11),
                offset: 5,
                lineage: Some(AnswerLineage::Unknown),
            },
        ],
        votes: 1,
        required: 2,
        attestation: None,
    };
    let last_log = |cluster: &Cluster| {
        cluster
            .leader()
            .raft
            .metrics()
            .borrow()
            .last_log_index
            .unwrap_or(0)
    };

    // The level just below the verdicts': everything else this release adds
    // is enabled, so the refusal is about the payload and nothing else.
    let below = LINEAGE_VERDICTS_FEATURE_LEVEL - 1;
    let env = cluster.envelope();
    let raised = consensus
        .propose(MetadataCommand::SetFeatureLevel {
            env,
            feature_level: below,
        })
        .await
        .unwrap();
    assert_eq!(
        raised.response,
        MetadataResponse::Ack {
            generation: u64::from(below)
        }
    );

    let before = last_log(&cluster);
    let env = cluster.envelope();
    match consensus.propose(report(env, with_verdicts.clone())).await {
        Err(ConsensusError::FeatureNotEnabled { needed, enabled }) => {
            assert_eq!((needed, enabled), (LINEAGE_VERDICTS_FEATURE_LEVEL, below));
        }
        other => panic!(
            "a lineage-carrying report was not refused at level {below} (seed={seed:#x}): \
             {other:?}"
        ),
    }
    assert_eq!(
        last_log(&cluster),
        before,
        "the refused lineage-carrying report reached the log"
    );

    // The legacy form passes the gate (the state machine then judges it: no
    // such range here).
    let env = cluster.envelope();
    let legacy = consensus
        .propose(report(env, with_verdicts.without_lineage()))
        .await
        .unwrap();
    assert!(
        matches!(legacy.response, MetadataResponse::Rejected(_)),
        "{:?}",
        legacy.response
    );

    // Raised, the verdicts pass the gate too.
    let env = cluster.envelope();
    consensus
        .propose(MetadataCommand::SetFeatureLevel {
            env,
            feature_level: LINEAGE_VERDICTS_FEATURE_LEVEL,
        })
        .await
        .unwrap();
    let env = cluster.envelope();
    let judged = consensus.propose(report(env, with_verdicts)).await.unwrap();
    assert!(
        matches!(judged.response, MetadataResponse::Rejected(_)),
        "{:?}",
        judged.response
    );
}

/// #634: a data node's version report is a command kind no release before
/// it can decode, so a tier at the previous release's level - every voter
/// may still be on it - must never get one into its log, while a data node
/// upgraded ahead of the tier keeps asking. Once the level is raised, the
/// report is recorded on every voter, and the cluster-versions read serves
/// it back with the level in force.
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn a_version_report_never_reaches_a_log_below_its_level() {
    use vtop_meta::transport::AdminReadClusterVersionsRequest;
    use vtop_meta::{
        Consensus, ConsensusError, OpenraftConsensus, LINEAGE_VERDICTS_FEATURE_LEVEL,
        NODE_VERSION_REPORTS_FEATURE_LEVEL,
    };

    let seed = SEED ^ 0x634;
    let mut cluster = Cluster::boot(seed).await;
    let consensus = OpenraftConsensus::new(cluster.leader().raft.clone())
        .with_store(cluster.leader().store.clone());
    let data_node = Uuid::from_u128(0x10);
    let report = |env: CommandEnvelope| MetadataCommand::ReportNodeVersion {
        env,
        node_uuid: data_node,
        release: "0.8.0".to_owned(),
        max_replica_protocol: 2,
        supported_feature_level: NODE_VERSION_REPORTS_FEATURE_LEVEL,
    };
    let last_log = |cluster: &Cluster| {
        cluster
            .leader()
            .raft
            .metrics()
            .borrow()
            .last_log_index
            .unwrap_or(0)
    };
    let env = cluster.envelope();
    consensus
        .propose(register_cmd(env, data_node))
        .await
        .unwrap();

    // The highest level a tier of the previous release can be at.
    let previous = LINEAGE_VERDICTS_FEATURE_LEVEL;
    assert!(previous < NODE_VERSION_REPORTS_FEATURE_LEVEL);
    let env = cluster.envelope();
    consensus
        .propose(MetadataCommand::SetFeatureLevel {
            env,
            feature_level: previous,
        })
        .await
        .unwrap();

    let before = last_log(&cluster);
    for _ in 0..3 {
        let env = cluster.envelope();
        match consensus.propose(report(env)).await {
            Err(ConsensusError::FeatureNotEnabled { needed, enabled }) => {
                assert_eq!(
                    (needed, enabled),
                    (NODE_VERSION_REPORTS_FEATURE_LEVEL, previous)
                );
            }
            other => panic!(
                "a version report was not refused at level {previous} (seed={seed:#x}): {other:?}"
            ),
        }
    }
    assert_eq!(
        last_log(&cluster),
        before,
        "a refused version report reached the log an older voter must decode"
    );

    let env = cluster.envelope();
    consensus
        .propose(MetadataCommand::SetFeatureLevel {
            env,
            feature_level: NODE_VERSION_REPORTS_FEATURE_LEVEL,
        })
        .await
        .unwrap();
    let env = cluster.envelope();
    let recorded = consensus.propose(report(env)).await.unwrap();
    assert_eq!(
        recorded.response,
        MetadataResponse::Ack {
            generation: u64::from(NODE_VERSION_REPORTS_FEATURE_LEVEL)
        },
        "the report answers with the level in force"
    );
    let _ = cluster.leader().raft.trigger().heartbeat().await;
    cluster
        .wait_applied_at_least(recorded.log_id.index - 1)
        .await;
    for (id, node) in &cluster.nodes {
        let versions = node.store.with_storage(|s| s.state().cluster_versions());
        let entry = versions
            .nodes
            .iter()
            .find(|entry| entry.node_uuid == data_node)
            .unwrap_or_else(|| panic!("node {id} lost the data node (seed={seed:#x})"));
        assert_eq!(
            entry.report.as_ref().map(|r| r.release.as_str()),
            Some("0.8.0"),
            "node {id} (seed={seed:#x})"
        );
    }

    let read = vtop_meta::transport::AdminHandler::read_cluster_versions(
        &consensus,
        AdminReadClusterVersionsRequest {
            include_nodes: true,
        },
    )
    .await
    .unwrap();
    assert_eq!(
        read.versions.feature_level,
        NODE_VERSION_REPORTS_FEATURE_LEVEL
    );
    assert!(!read.truncated);
    assert!(read
        .versions
        .nodes
        .iter()
        .any(|entry| entry.node_uuid == data_node && entry.report.is_some()));
    let level_only = vtop_meta::transport::AdminHandler::read_cluster_versions(
        &consensus,
        AdminReadClusterVersionsRequest {
            include_nodes: false,
        },
    )
    .await
    .unwrap();
    assert!(level_only.versions.nodes.is_empty());
    assert_eq!(
        level_only.versions.feature_level,
        NODE_VERSION_REPORTS_FEATURE_LEVEL
    );
}

/// #636: below feature level 8 the operator's override cannot enter the log
/// - neither the attestation nor a report that used one - and the
/// lineage-unproven refusal reason is held back with them. An older voter
/// could decode none of the three. At level 8 all three pass the gate.
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn the_promotion_override_never_reaches_a_log_below_level_8() {
    use vtop_meta::{
        AnswerLineage, Consensus, ConsensusError, OpenraftConsensus, PromotionAttestation,
        PromotionOutcome, PromotionRefusal, QuorumAnswer, PROMOTE_UNPROVEN_FEATURE_LEVEL,
    };

    let seed = SEED ^ 0x636;
    let mut cluster = Cluster::boot(seed).await;
    let consensus = OpenraftConsensus::new(cluster.leader().raft.clone())
        .with_store(cluster.leader().store.clone())
        .with_member_probe(this_build());
    let topic_uuid = Uuid::from_u128(0x20);
    let range_uuid = Uuid::from_u128(0x21);
    let attest = |env: CommandEnvelope| MetadataCommand::AttestUnprovenPromotion {
        env,
        topic_uuid,
        range_uuid,
        replica_node_uuid: Uuid::from_u128(0x10),
        operator: "oncall".to_owned(),
    };
    let report =
        |env: CommandEnvelope, outcome: PromotionOutcome| MetadataCommand::ReportPromotionOutcome {
            env,
            topic_uuid,
            range_uuid,
            holder_node_uuid: Uuid::from_u128(0x10),
            fencing_epoch: 1,
            outcome,
        };
    let attested = PromotionOutcome::Established {
        boundary_offset: Some(5),
        sealed_prefix_end: None,
        quorum: vec![
            QuorumAnswer {
                node_uuid: Uuid::from_u128(0x10),
                offset: 5,
                lineage: Some(AnswerLineage::Unknown),
            },
            QuorumAnswer {
                node_uuid: Uuid::from_u128(0x11),
                offset: 5,
                lineage: Some(AnswerLineage::Unknown),
            },
        ],
        votes: 2,
        required: 2,
        attestation: Some(PromotionAttestation {
            attestation_id: Uuid::from_u128(0x636),
            replica_node_uuid: Uuid::from_u128(0x10),
            operator: "oncall".to_owned(),
            attested_at_ms: 0,
            accepted_mark: None,
        }),
    };
    let unproven_refusal = PromotionOutcome::Refused {
        reason: PromotionRefusal::LineageUnproven,
    };
    let last_log = |cluster: &Cluster| {
        cluster
            .leader()
            .raft
            .metrics()
            .borrow()
            .last_log_index
            .unwrap_or(0)
    };

    // Everything below the override's level is enabled, so each refusal is
    // about the override and nothing else.
    let below = PROMOTE_UNPROVEN_FEATURE_LEVEL - 1;
    let env = cluster.envelope();
    consensus
        .propose(MetadataCommand::SetFeatureLevel {
            env,
            feature_level: below,
        })
        .await
        .unwrap();

    let commands = |cluster: &mut Cluster| {
        vec![
            ("the attestation", attest(cluster.envelope())),
            (
                "an attested report",
                report(cluster.envelope(), attested.clone()),
            ),
            (
                "the lineage-unproven refusal",
                report(cluster.envelope(), unproven_refusal.clone()),
            ),
        ]
    };
    for (what, command) in commands(&mut cluster) {
        let before = last_log(&cluster);
        match consensus.propose(command).await {
            Err(error @ ConsensusError::FeatureNotEnabled { needed, enabled }) => {
                assert_eq!((needed, enabled), (PROMOTE_UNPROVEN_FEATURE_LEVEL, below));
                // The refusal tells the operator what to do.
                assert!(
                    error.to_string().contains("enable-features --level 8"),
                    "{error}"
                );
            }
            other => panic!("{what} was not refused at level {below} (seed={seed:#x}): {other:?}"),
        }
        assert_eq!(last_log(&cluster), before, "{what} reached the log");
    }
    // Below the level the refusal goes as it always did.
    let env = cluster.envelope();
    let legacy = consensus
        .propose(report(env, unproven_refusal.without_unproven_refusal()))
        .await
        .unwrap();
    assert!(
        matches!(legacy.response, MetadataResponse::Rejected(_)),
        "no such range here, so the state machine judges it: {:?}",
        legacy.response
    );

    let env = cluster.envelope();
    consensus
        .propose(MetadataCommand::SetFeatureLevel {
            env,
            feature_level: PROMOTE_UNPROVEN_FEATURE_LEVEL,
        })
        .await
        .unwrap();
    for (what, command) in commands(&mut cluster) {
        let judged = consensus.propose(command).await.unwrap_or_else(|error| {
            panic!("{what} was refused at level 8 (seed={seed:#x}): {error}")
        });
        // No such range here: each is judged by the state machine, which
        // is what passing the gate means.
        assert!(
            matches!(judged.response, MetadataResponse::Rejected(_)),
            "{what}: {:?}",
            judged.response
        );
    }
}

// ---------------------------------------------------------------------------
// #706: the actor of a cluster command, in the replicated log
// ---------------------------------------------------------------------------

/// Every command kind in `node`'s log, in order (`Normal` entries only).
fn logged_kinds(node: &NodeHandle) -> Vec<(u64, u16)> {
    use vtop_meta::MetaLogPayload;
    node.store.with_storage(|storage| {
        let log = storage.log();
        let (Some(first), Some(last)) = (log.first_index(), log.last_index()) else {
            return Vec::new();
        };
        log.read_range(first, last + 1)
            .expect("read the log")
            .into_iter()
            .filter_map(|entry| match entry.payload {
                MetaLogPayload::Normal(command) => {
                    let bytes = command.encode().expect("a logged command encodes");
                    Some((entry.index, u16::from_be_bytes([bytes[0], bytes[1]])))
                }
                _ => None,
            })
            .collect()
    })
}

/// The tail of attributed commands in `node`'s applied state.
fn audit_tail_of(node: &NodeHandle) -> Vec<(u64, vtop_meta::AuditEntryRecord)> {
    node.store.with_storage(|storage| {
        storage
            .state()
            .audit_tail()
            .map(|(index, entry)| (index, entry.clone()))
            .collect()
    })
}

/// #706: below feature level 9 an operator's command goes into the log bare,
/// exactly as the previous release wrote it - on every node, with a voter that
/// cannot decode kind 40 in the group, and that voter is never sent one. After
/// `SetFeatureLevel(9)` (itself bare) the same proposal commits as ONE
/// kind-40 entry, on every replica, carrying the verified actor, the address
/// the leader saw and the leader's own id; every replica's state holds the
/// same tail, and a replica that restarts rebuilds it from its log.
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn the_actor_is_in_the_log_only_from_level_9_and_survives_a_restart() {
    use vtop_meta::transport::admin::ProposalCaller;
    use vtop_meta::transport::authz::AdminIdentity;
    use vtop_meta::{
        AdminHandler, AttributedOutcome, CommandActor, OpenraftConsensus,
        ATTRIBUTED_COMMANDS_FEATURE_LEVEL,
    };

    const PREVIOUS_RELEASE_HIGHEST_KIND: u16 = 39;
    const KIND_SET_FEATURE_LEVEL: u16 = 36;
    const KIND_ATTRIBUTED: u16 = 40;
    let seed = SEED ^ 0x7060;
    let mut cluster = Cluster::boot(seed).await;
    let leader_id = cluster.leader_id();
    let old_voter = [1u64, 2, 3]
        .into_iter()
        .find(|id| *id != leader_id)
        .unwrap();
    cluster
        .router
        .make_old_voter(old_voter, PREVIOUS_RELEASE_HIGHEST_KIND);
    let consensus = OpenraftConsensus::new(cluster.leader().raft.clone())
        .with_store(cluster.leader().store.clone())
        .with_member_probe(this_build());
    consensus.set_leader_clock(|| 1_750_000_000_777);
    let alice = ProposalCaller {
        identity: AdminIdentity::Named("ops-alice".to_owned()),
        peer: Some("192.0.2.44".parse().unwrap()),
    };
    let operator_command = |cluster: &mut Cluster, node: u128| {
        let env = cluster.envelope();
        register_cmd(env, Uuid::from_u128(node))
    };

    // Level 8: everything the previous release knows is enabled.
    let env = cluster.envelope();
    consensus
        .propose(MetadataCommand::SetFeatureLevel {
            env,
            feature_level: ATTRIBUTED_COMMANDS_FEATURE_LEVEL - 1,
        })
        .await
        .unwrap();

    // Below level 9 the proposal is the bare command: no kind 40 anywhere,
    // and the old voter was never sent anything it cannot decode.
    let command = operator_command(&mut cluster, 0x7001);
    let bare = AdminHandler::propose_as(&consensus, command, &alice)
        .await
        .unwrap_or_else(|e| panic!("propose_as seed={seed:#x}: {e}"));
    assert!(matches!(bare.response, MetadataResponse::Ack { .. }));
    let _ = cluster.leader().raft.trigger().heartbeat().await;
    cluster.wait_applied_at_least(bare.log_id.index - 1).await;
    for (id, node) in &cluster.nodes {
        let kinds = logged_kinds(node);
        assert!(
            kinds
                .iter()
                .all(|(_, kind)| *kind <= PREVIOUS_RELEASE_HIGHEST_KIND),
            "node {id} holds a kind the previous release cannot decode: {kinds:?} (seed={seed:#x})"
        );
        assert!(
            audit_tail_of(node).is_empty(),
            "node {id} recorded an actor below level 9 (seed={seed:#x})"
        );
    }
    assert_eq!(
        cluster.router.undecodable(),
        Vec::new(),
        "the old voter was sent a kind it cannot decode (seed={seed:#x})"
    );

    // The raise is bare, and then the voter is upgraded - the contract the
    // raise rests on (#758): every voter runs the release before the level
    // is raised.
    let env = cluster.envelope();
    let raised = consensus
        .propose(MetadataCommand::SetFeatureLevel {
            env,
            feature_level: ATTRIBUTED_COMMANDS_FEATURE_LEVEL,
        })
        .await
        .unwrap();
    cluster.router.upgrade_voter(old_voter);
    let _ = cluster.leader().raft.trigger().heartbeat().await;
    cluster.wait_applied_at_least(raised.log_id.index - 1).await;
    let leader_kinds = logged_kinds(cluster.leader());
    assert_eq!(
        leader_kinds.last().map(|(_, kind)| *kind),
        Some(KIND_SET_FEATURE_LEVEL),
        "the raise to level 9 is the last entry and is bare: {leader_kinds:?}"
    );
    assert!(
        leader_kinds
            .iter()
            .all(|(_, kind)| *kind != KIND_ATTRIBUTED),
        "no kind 40 may precede the raise to level 9, and the raise is bare: {leader_kinds:?}"
    );

    // At level 9 the same proposal commits as one kind-40 entry. Its request
    // id is its own, since the recording auditor is process-wide.
    let audit = vtop_meta::audit::Recording::installed();
    let command = register_cmd(
        CommandEnvelope {
            request_id: Uuid::new_v4(),
            issued_at_ms: 1_750_000_000_000,
        },
        Uuid::from_u128(0x7002),
    );
    let request_id = command.envelope().request_id;
    let wrapped = AdminHandler::propose_as(&consensus, command, &alice)
        .await
        .unwrap_or_else(|e| panic!("propose_as seed={seed:#x}: {e}"));
    assert!(
        matches!(wrapped.response, MetadataResponse::Ack { .. }),
        "the response is the command's own: {:?}",
        wrapped.response
    );
    let _ = cluster.leader().raft.trigger().heartbeat().await;
    cluster
        .wait_applied_at_least(wrapped.log_id.index - 1)
        .await;
    for (id, node) in &cluster.nodes {
        let attributed: Vec<_> = logged_kinds(node)
            .into_iter()
            .filter(|(_, kind)| *kind == KIND_ATTRIBUTED)
            .collect();
        assert_eq!(
            attributed.len(),
            1,
            "node {id} holds one attributed entry (seed={seed:#x})"
        );
        let tail = audit_tail_of(node);
        assert_eq!(tail.len(), 1, "node {id} (seed={seed:#x})");
        let (_, entry) = &tail[0];
        assert_eq!(entry.request_id, request_id);
        assert_eq!(
            entry.attribution.actor,
            CommandActor::Named("ops-alice".to_owned())
        );
        assert_eq!(entry.attribution.peer, Some("192.0.2.44".parse().unwrap()));
        assert_eq!(
            entry.attribution.vouched_by, leader_id,
            "the leader checked the certificate"
        );
        assert_eq!(entry.attribution.recorded_at_ms, 1_750_000_000_777);
        assert_eq!(entry.outcome, AttributedOutcome::Applied);
    }
    // Every replica still writes its applied record for the command, as it
    // did when the command was bare: the wrapper is audited as its subject.
    let records = audit.for_request(request_id);
    assert_eq!(
        records.len(),
        3,
        "one applied record per replica (seed={seed:#x}): {records:?}"
    );
    assert!(records
        .iter()
        .all(|record| record.stage == vtop_meta::audit::AuditStage::Applied));
    // And each names the actor from the log: the same three values on every
    // replica, none of them taken from what this node saw.
    let param = |record: &vtop_meta::audit::AuditRecord, name: &str| -> Option<String> {
        record
            .params
            .iter()
            .find(|(key, _)| *key == name)
            .map(|(_, value)| value.clone())
    };
    for record in &records {
        assert_eq!(
            param(record, "requested_by").as_deref(),
            Some("certificate:ops-alice"),
            "the applied record names the actor (seed={seed:#x}): {record:?}"
        );
        assert_eq!(
            param(record, "requested_from").as_deref(),
            Some("192.0.2.44"),
            "(seed={seed:#x}): {record:?}"
        );
        assert_eq!(
            param(record, "vouched_by"),
            Some(format!("meta-{leader_id}")),
            "(seed={seed:#x}): {record:?}"
        );
    }
    // The node the command registered exists on every replica, as bare.
    cluster.assert_converged_snapshots();

    // A node's own report is machine traffic and a follower never wraps:
    // neither adds an entry.
    let env = cluster.envelope();
    let release = MetadataCommand::ReleaseRangeLease {
        env,
        topic_uuid: Uuid::from_u128(0x20),
        range_uuid: Uuid::from_u128(0x21),
        expected_fencing_epoch: 1,
    };
    let node_caller = ProposalCaller {
        identity: AdminIdentity::Node(Uuid::from_u128(0x10)),
        peer: None,
    };
    let released = AdminHandler::propose_as(&consensus, release, &node_caller)
        .await
        .unwrap();
    let _ = cluster.leader().raft.trigger().heartbeat().await;
    cluster
        .wait_applied_at_least(released.log_id.index - 1)
        .await;
    assert_eq!(
        audit_tail_of(cluster.leader()).len(),
        1,
        "a node handing a range back is not attributed"
    );

    // The record survives a restart: a replica that stops and reopens its
    // disk rebuilds the tail from its log.
    let before = audit_tail_of(&cluster.nodes[&old_voter]);
    let (sim, root) = cluster.take_and_shutdown(old_voter).await;
    cluster.restart_node(old_voter, sim, root).await;
    let applied = cluster
        .leader()
        .raft
        .metrics()
        .borrow()
        .last_applied
        .map(|id| id.index)
        .unwrap_or(0);
    cluster.wait_applied_at_least(applied).await;
    assert_eq!(
        audit_tail_of(&cluster.nodes[&old_voter]),
        before,
        "the restarted replica lost the actor (seed={seed:#x})"
    );
    assert_eq!(before.len(), 1);
    cluster.assert_converged_snapshots();
}

/// #706: a voter still on the previous release is never sent kind 40 below
/// the level, and when the level is raised over it anyway (the contract
/// violation the raise is checked against, #758), it is the one that stalls:
/// it cannot decode the entry, the two upgraded voters keep committing, and
/// the entry never reaches its log.
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn an_old_voter_cannot_decode_kind_40_and_only_it_stalls() {
    use vtop_meta::transport::admin::ProposalCaller;
    use vtop_meta::transport::authz::AdminIdentity;
    use vtop_meta::{AdminHandler, OpenraftConsensus, ATTRIBUTED_COMMANDS_FEATURE_LEVEL};

    let seed = SEED ^ 0x7061;
    let mut cluster = Cluster::boot(seed).await;
    let leader_id = cluster.leader_id();
    let old_voter = [1u64, 2, 3]
        .into_iter()
        .find(|id| *id != leader_id)
        .unwrap();
    cluster.router.make_old_voter(old_voter, 39);
    let consensus = OpenraftConsensus::new(cluster.leader().raft.clone())
        .with_store(cluster.leader().store.clone())
        .with_member_probe(this_build());
    let env = cluster.envelope();
    consensus
        .propose(MetadataCommand::SetFeatureLevel {
            env,
            feature_level: ATTRIBUTED_COMMANDS_FEATURE_LEVEL,
        })
        .await
        .unwrap();
    let caller = ProposalCaller {
        identity: AdminIdentity::Named("ops".to_owned()),
        peer: None,
    };
    let env = cluster.envelope();
    let committed = AdminHandler::propose_as(
        &consensus,
        register_cmd(env, Uuid::from_u128(0x7101)),
        &caller,
    )
    .await
    .unwrap();
    assert!(matches!(committed.response, MetadataResponse::Ack { .. }));
    assert!(
        cluster
            .router
            .undecodable()
            .iter()
            .all(|(id, kind)| *id == old_voter && *kind == 40),
        "only the old voter, and only kind 40 (seed={seed:#x})"
    );
    assert!(!cluster.router.undecodable().is_empty());
    assert!(
        logged_kinds(&cluster.nodes[&old_voter])
            .iter()
            .all(|(_, kind)| *kind != 40),
        "kind 40 reached the old voter's log (seed={seed:#x})"
    );
    let upgraded = [1u64, 2, 3]
        .into_iter()
        .find(|id| *id != leader_id && *id != old_voter)
        .unwrap();
    assert_eq!(
        audit_tail_of(&cluster.nodes[&upgraded]).len(),
        1,
        "the upgraded voters committed it (seed={seed:#x})"
    );
}

/// #706: a follower never wraps, and a leader whose applied level is below 9
/// never does (it proposes bare): the wrap needs the leader's own word and the
/// level in force.
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn a_follower_and_a_leader_below_the_level_never_wrap() {
    use vtop_meta::transport::admin::ProposalCaller;
    use vtop_meta::transport::authz::AdminIdentity;
    use vtop_meta::{
        AdminHandler, OpenraftConsensus, TransportError, ATTRIBUTED_COMMANDS_FEATURE_LEVEL,
    };

    let seed = SEED ^ 0x7062;
    let mut cluster = Cluster::boot(seed).await;
    let leader_id = cluster.leader_id();
    let leader_side = OpenraftConsensus::new(cluster.leader().raft.clone())
        .with_store(cluster.leader().store.clone())
        .with_member_probe(this_build());
    let env = cluster.envelope();
    leader_side
        .propose(MetadataCommand::SetFeatureLevel {
            env,
            feature_level: ATTRIBUTED_COMMANDS_FEATURE_LEVEL,
        })
        .await
        .unwrap();
    let _ = cluster.leader().raft.trigger().heartbeat().await;
    cluster.wait_applied_at_least(2).await;
    let follower_id = [1u64, 2, 3]
        .into_iter()
        .find(|id| *id != leader_id)
        .unwrap();
    let through_follower = OpenraftConsensus::new(cluster.nodes[&follower_id].raft.clone())
        .with_store(cluster.nodes[&follower_id].store.clone());
    let caller = ProposalCaller {
        identity: AdminIdentity::Named("ops".to_owned()),
        peer: None,
    };
    let before = logged_kinds(cluster.leader()).len();
    let env = cluster.envelope();
    let redirected = AdminHandler::propose_as(
        &through_follower,
        register_cmd(env, Uuid::from_u128(0x7201)),
        &caller,
    )
    .await;
    assert!(
        matches!(redirected, Err(TransportError::NotLeader { .. })),
        "a follower redirects, it does not write (seed={seed:#x}): {redirected:?}"
    );
    assert_eq!(logged_kinds(cluster.leader()).len(), before);

    // A certificate name over the record's bound is refused before anything
    // is proposed, and the log is unchanged.
    let long = ProposalCaller {
        identity: AdminIdentity::Named("c".repeat(129)),
        peer: None,
    };
    let env = cluster.envelope();
    let refused = AdminHandler::propose_as(
        &leader_side,
        register_cmd(env, Uuid::from_u128(0x7202)),
        &long,
    )
    .await;
    match refused {
        Err(TransportError::Refused(reason)) => {
            assert!(
                reason.contains("129 bytes") && reason.contains("Nothing was proposed"),
                "{reason}"
            )
        }
        other => panic!("an oversized name was not refused (seed={seed:#x}): {other:?}"),
    }
    assert_eq!(logged_kinds(cluster.leader()).len(), before);
}

/// #706: the tail is read back through the leader (frames 34 and 35). Below
/// level 9 the read answers an empty tail and names the level; from level 9
/// it returns exactly what the leader's state holds, oldest first, in pages
/// that join to the whole, and a follower redirects rather than answer from
/// its own copy.
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn the_tail_is_read_back_through_the_leader_in_pages() {
    use vtop_meta::transport::admin::ProposalCaller;
    use vtop_meta::transport::authz::AdminIdentity;
    use vtop_meta::transport::wire::{AdminAuditTailEntry, AdminReadAuditTailRequest};
    use vtop_meta::{AdminHandler, OpenraftConsensus, ATTRIBUTED_COMMANDS_FEATURE_LEVEL};

    let seed = SEED ^ 0x7061;
    let mut cluster = Cluster::boot(seed).await;
    let leader_id = cluster.leader_id();
    let consensus = OpenraftConsensus::new(cluster.leader().raft.clone())
        .with_store(cluster.leader().store.clone())
        .with_member_probe(this_build());
    consensus.set_leader_clock(|| 1_750_000_000_777);
    async fn read(
        consensus: &OpenraftConsensus,
        after_index: u64,
        limit: u32,
    ) -> vtop_meta::TransportResult<vtop_meta::transport::wire::AdminReadAuditTailResponse> {
        AdminHandler::read_audit_tail(consensus, AdminReadAuditTailRequest { after_index, limit })
            .await
    }

    // Below level 9: nothing is recorded, and the read says at which level
    // the cluster runs.
    let below = read(&consensus, 0, 256)
        .await
        .unwrap_or_else(|e| panic!("read below level 9 (seed={seed:#x}): {e}"));
    assert!(below.feature_level < ATTRIBUTED_COMMANDS_FEATURE_LEVEL);
    assert_eq!(below.served_by, leader_id);
    assert_eq!((below.held, below.oldest_index), (0, None));
    assert!(below.entries.is_empty() && !below.truncated);

    let env = cluster.envelope();
    let raised = consensus
        .propose(MetadataCommand::SetFeatureLevel {
            env,
            feature_level: ATTRIBUTED_COMMANDS_FEATURE_LEVEL,
        })
        .await
        .unwrap_or_else(|e| panic!("raise to level 9 (seed={seed:#x}): {e}"));
    let mut last = raised.log_id.index;
    let alice = ProposalCaller {
        identity: AdminIdentity::Named("ops-alice".to_owned()),
        peer: Some("192.0.2.44".parse().unwrap()),
    };
    for node in 0x7101..=0x7103u128 {
        let env = cluster.envelope();
        let committed =
            AdminHandler::propose_as(&consensus, register_cmd(env, Uuid::from_u128(node)), &alice)
                .await
                .unwrap_or_else(|e| panic!("propose_as seed={seed:#x}: {e}"));
        last = committed.log_id.index;
    }
    let _ = cluster.leader().raft.trigger().heartbeat().await;
    cluster.wait_applied_at_least(last - 1).await;

    let held = audit_tail_of(cluster.leader());
    assert_eq!(held.len(), 3, "seed={seed:#x}");
    let whole = read(&consensus, 0, 256).await.unwrap();
    assert_eq!(whole.feature_level, ATTRIBUTED_COMMANDS_FEATURE_LEVEL);
    assert_eq!(whole.served_by, leader_id);
    assert_eq!(whole.held, 3);
    assert_eq!(whole.oldest_index, Some(held[0].0));
    assert!(!whole.truncated);
    assert!(whole.read_at_applied_index >= held[2].0);
    let as_read: Vec<_> = whole
        .entries
        .iter()
        .map(|entry| match entry {
            AdminAuditTailEntry::Known {
                apply_index,
                record,
            } => (*apply_index, record.clone()),
            other => panic!("this build wrote an entry it cannot read: {other:?}"),
        })
        .collect();
    assert_eq!(
        as_read, held,
        "the read is the leader's tail (seed={seed:#x})"
    );

    // Pages of two join to the whole; the last says nothing is left.
    let first = read(&consensus, 0, 2).await.unwrap();
    assert_eq!(first.entries.len(), 2);
    assert!(first.truncated);
    let next = read(&consensus, first.entries[1].apply_index(), 2)
        .await
        .unwrap();
    assert_eq!(next.entries.len(), 1);
    assert!(!next.truncated);
    let joined: Vec<_> = first.entries.into_iter().chain(next.entries).collect();
    assert_eq!(joined, whole.entries);
    // A limit of zero reads nothing and says more is there; a limit above
    // the page bound is clamped, not refused.
    let none = read(&consensus, 0, 0).await.unwrap();
    assert!(none.entries.is_empty() && none.truncated);
    assert_eq!(
        read(&consensus, 0, u32::MAX).await.unwrap().entries,
        whole.entries
    );
    assert!(read(&consensus, held[2].0, 256)
        .await
        .unwrap()
        .entries
        .is_empty());

    // A follower does not answer from its own copy: it names the leader.
    let follower_id = [1u64, 2, 3]
        .into_iter()
        .find(|id| *id != leader_id)
        .unwrap();
    let follower = OpenraftConsensus::new(cluster.nodes[&follower_id].raft.clone())
        .with_store(cluster.nodes[&follower_id].store.clone());
    let refused = AdminHandler::read_audit_tail(
        &follower,
        AdminReadAuditTailRequest {
            after_index: 0,
            limit: 256,
        },
    )
    .await;
    assert!(
        matches!(refused, Err(vtop_meta::TransportError::NotLeader { .. })),
        "a follower answered the tail read (seed={seed:#x}): {refused:?}"
    );
}

/// #706: from level 9 an operator's raise of the level is attributed like any
/// audited command, and the wrapper must not carry it past the check of the
/// metadata members that a bare raise gets.
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn an_attributed_raise_is_judged_on_the_members_like_a_bare_one() {
    use vtop_meta::transport::admin::ProposalCaller;
    use vtop_meta::transport::authz::AdminIdentity;
    use vtop_meta::{
        AdminHandler, MemberVersion, MemberVersionProbe, MetaNodeId, OpenraftConsensus,
        TransportError, ATTRIBUTED_COMMANDS_FEATURE_LEVEL,
    };

    /// A member that answers as v0.9.0 does: it closes the connection.
    struct Silent;
    #[async_trait::async_trait]
    impl MemberVersionProbe for Silent {
        async fn ask(&self, _: MetaNodeId) -> MemberVersion {
            MemberVersion::NoAnswer
        }
    }

    let seed = SEED ^ 0x7063;
    let mut cluster = Cluster::boot(seed).await;
    let consensus = OpenraftConsensus::new(cluster.leader().raft.clone())
        .with_store(cluster.leader().store.clone())
        .with_member_probe(this_build());
    let env = cluster.envelope();
    consensus
        .propose(MetadataCommand::SetFeatureLevel {
            env,
            feature_level: ATTRIBUTED_COMMANDS_FEATURE_LEVEL,
        })
        .await
        .unwrap();
    // The same leader, now asking members that cannot answer.
    let doubtful = OpenraftConsensus::new(cluster.leader().raft.clone())
        .with_store(cluster.leader().store.clone())
        .with_member_probe(std::sync::Arc::new(Silent));
    let caller = ProposalCaller {
        identity: AdminIdentity::Named("ops".to_owned()),
        peer: None,
    };
    let last_log = |cluster: &Cluster| {
        cluster
            .leader()
            .raft
            .metrics()
            .borrow()
            .last_log_index
            .unwrap_or(0)
    };
    let before = last_log(&cluster);
    let env = cluster.envelope();
    let refused = AdminHandler::propose_as(
        &doubtful,
        // A level above the one in force, as a later release's raise is.
        MetadataCommand::SetFeatureLevel {
            env,
            feature_level: ATTRIBUTED_COMMANDS_FEATURE_LEVEL + 1,
        },
        &caller,
    )
    .await;
    assert!(
        matches!(refused, Err(TransportError::Refused(_))),
        "a raise wrapped in its actor skipped the members' check (seed={seed:#x}): {refused:?}"
    );
    assert_eq!(
        last_log(&cluster),
        before,
        "the refused raise reached the log"
    );
}

/// Every metadata member answers as this build (#706): what a raise judged
/// on the members' own word sees once every voter is upgraded.
struct ThisBuild;

#[async_trait::async_trait]
impl vtop_meta::MemberVersionProbe for ThisBuild {
    async fn ask(&self, member: vtop_meta::MetaNodeId) -> vtop_meta::MemberVersion {
        let mine = vtop_meta::transport::local_version(member);
        vtop_meta::MemberVersion::Reported {
            node_id: mine.node_id,
            release: mine.release,
            supported_feature_level: mine.supported_feature_level,
        }
    }
}

fn this_build() -> Arc<dyn vtop_meta::MemberVersionProbe> {
    Arc::new(ThisBuild)
}

/// #706: a raise to 8 or above waits for every metadata member to show it
/// implements the level. Data nodes are judged from their replicated
/// reports (#634); members are asked by the leader before it proposes,
/// because a v0.9.0 voter (which implements 7) cannot report, and its state
/// machine would reject the level deterministically - a diverged view and,
/// at the first command of that level, a voter that appends nothing more.
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn a_raise_to_level_8_waits_for_every_metadata_member() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use vtop_meta::{
        Consensus, ConsensusError, MemberVersion, MemberVersionProbe, MetaNodeId,
        OpenraftConsensus, FIRST_MEMBER_CHECKED_FEATURE_LEVEL, NODE_VERSION_REPORTS_FEATURE_LEVEL,
    };

    /// Answers for each member as the test says, counting the questions. A
    /// member with no answer listed never answers at all.
    struct Members {
        answers: BTreeMap<u64, MemberVersion>,
        asked: AtomicUsize,
    }
    #[async_trait::async_trait]
    impl MemberVersionProbe for Members {
        async fn ask(&self, member: MetaNodeId) -> MemberVersion {
            self.asked.fetch_add(1, Ordering::SeqCst);
            match self.answers.get(&member.0) {
                Some(answer) => answer.clone(),
                None => std::future::pending().await,
            }
        }
    }
    let reported = |id: u64, level: u32| MemberVersion::Reported {
        node_id: MetaNodeId(id),
        release: "0.10.0".to_owned(),
        supported_feature_level: level,
    };
    let level = FIRST_MEMBER_CHECKED_FEATURE_LEVEL;
    assert_eq!(level, 8);

    let seed = SEED ^ 0x706;
    let mut cluster = Cluster::boot(seed).await;
    let leader = cluster.leader_id();
    let others: Vec<u64> = cluster
        .nodes
        .keys()
        .copied()
        .filter(|id| *id != leader)
        .collect();
    let (upgraded, old) = (others[0], others[1]);
    let last_log = |cluster: &Cluster| {
        cluster
            .leader()
            .raft
            .metrics()
            .borrow()
            .last_log_index
            .unwrap_or(0)
    };
    let level_on = |cluster: &Cluster| {
        cluster
            .leader()
            .store
            .with_storage(|s| s.state().feature_level())
    };
    let raise = |env: CommandEnvelope, level: u32| MetadataCommand::SetFeatureLevel {
        env,
        feature_level: level,
    };

    // One member upgraded, one still on v0.9.0: it closes the connection on
    // a question it has no arm for.
    let mixed = Arc::new(Members {
        answers: BTreeMap::from([
            (upgraded, reported(upgraded, level)),
            (old, MemberVersion::NoAnswer),
        ]),
        asked: AtomicUsize::new(0),
    });
    let consensus = OpenraftConsensus::new(cluster.leader().raft.clone())
        .with_store(cluster.leader().store.clone())
        .with_member_probe(mixed.clone());

    // Up to 7 the members are not asked: v0.8.0 and v0.9.0 implement 7 and
    // cannot answer, so asking would refuse a raise they can apply.
    let env = cluster.envelope();
    consensus
        .propose(raise(env, NODE_VERSION_REPORTS_FEATURE_LEVEL))
        .await
        .unwrap();
    assert_eq!(mixed.asked.load(Ordering::SeqCst), 0, "seed={seed:#x}");
    assert_eq!(level_on(&cluster), NODE_VERSION_REPORTS_FEATURE_LEVEL);

    // 8 is refused while the old member is there, naming it, and nothing
    // reaches the log.
    let before = last_log(&cluster);
    let env = cluster.envelope();
    match consensus.propose(raise(env, level)).await {
        Err(error @ ConsensusError::MembersNotReady { .. }) => {
            let text = error.to_string();
            assert!(text.contains("feature level 8 not raised"), "{text}");
            assert!(text.contains("the level stays 7"), "{text}");
            assert!(
                text.contains(&format!("{old} (closed without answering")),
                "{text}"
            );
            assert!(
                !text.contains(&format!("{upgraded} (")),
                "the upgraded member is not a blocker: {text}"
            );
            assert!(
                !text.contains(&format!("{leader} (")),
                "the leader implements 8 and is not a blocker: {text}"
            );
        }
        other => panic!("a raise past an old member was not refused (seed={seed:#x}): {other:?}"),
    }
    assert_eq!(mixed.asked.load(Ordering::SeqCst), 2, "both others asked");
    assert_eq!(
        last_log(&cluster),
        before,
        "the refused raise reached the log"
    );
    assert_eq!(level_on(&cluster), NODE_VERSION_REPORTS_FEATURE_LEVEL);

    // The admin plane carries it as a refusal, not an unknown outcome.
    match vtop_meta::transport::AdminHandler::propose(&consensus, raise(cluster.envelope(), level))
        .await
    {
        Err(vtop_meta::TransportError::Refused(text)) => {
            assert!(text.contains("Upgrade them, then raise again"), "{text}")
        }
        other => panic!("not carried as a refusal (seed={seed:#x}): {other:?}"),
    }

    // A member that never answers is named once the deadline passes, and
    // the raise does not hang.
    let silent = Arc::new(Members {
        answers: BTreeMap::from([(upgraded, reported(upgraded, level))]),
        asked: AtomicUsize::new(0),
    });
    let waiting = OpenraftConsensus::new(cluster.leader().raft.clone())
        .with_store(cluster.leader().store.clone())
        .with_member_probe(silent);
    let env = cluster.envelope();
    match waiting.propose(raise(env, level)).await {
        Err(error @ ConsensusError::MembersNotReady { .. }) => {
            let text = error.to_string();
            assert!(
                text.contains(&format!("{old} (unreachable: no answer within 2s)")),
                "{text}"
            );
        }
        other => panic!("a silent member did not block (seed={seed:#x}): {other:?}"),
    }

    // A node that cannot ask refuses rather than trusting.
    let blind = OpenraftConsensus::new(cluster.leader().raft.clone())
        .with_store(cluster.leader().store.clone());
    let env = cluster.envelope();
    let unasked = blind.propose(raise(env, level)).await;
    assert!(
        matches!(
            unasked,
            Err(ConsensusError::MembersNotReady { ref blockers, .. })
                if others.iter().all(|other| blockers.iter().any(|blocker| {
                    blocker.member == MetaNodeId(*other)
                        && matches!(blocker.answer, MemberVersion::Unreachable(_))
                }))
        ),
        "seed={seed:#x}: {unasked:?}"
    );

    // A follower does not judge or write: it sends the caller to the leader.
    let on_follower = OpenraftConsensus::new(cluster.nodes[&upgraded].raft.clone())
        .with_store(cluster.nodes[&upgraded].store.clone())
        .with_member_probe(mixed.clone());
    let asked = mixed.asked.load(Ordering::SeqCst);
    let env = cluster.envelope();
    assert!(
        matches!(
            on_follower.propose(raise(env, level)).await,
            Err(ConsensusError::NotLeader { leader: Some(id) }) if id == MetaNodeId(leader)
        ),
        "seed={seed:#x}"
    );
    assert_eq!(mixed.asked.load(Ordering::SeqCst), asked);
    assert_eq!(last_log(&cluster), before);

    // Every member upgraded: the leader judges itself too, and the raise is
    // proposed and applied.
    let ready = Arc::new(Members {
        answers: BTreeMap::from([
            (upgraded, reported(upgraded, level)),
            (old, reported(old, level)),
        ]),
        asked: AtomicUsize::new(0),
    });
    let consensus = OpenraftConsensus::new(cluster.leader().raft.clone())
        .with_store(cluster.leader().store.clone())
        .with_member_probe(ready.clone());
    let env = cluster.envelope();
    let raised = consensus.propose(raise(env, level)).await.unwrap();
    assert_eq!(
        raised.response,
        MetadataResponse::Ack {
            generation: u64::from(level)
        }
    );
    assert_eq!(ready.asked.load(Ordering::SeqCst), 2);

    // Once in force, a raise to it again asks nobody: it is the no-op Ack.
    let env = cluster.envelope();
    let again = blind.propose(raise(env, level)).await.unwrap();
    assert_eq!(
        again.response,
        MetadataResponse::Ack {
            generation: u64::from(level)
        }
    );
}

/// Review of #758: the members' answers hold only for the membership they
/// were asked under. A member added while they were asked is not judged by
/// them, so the raise is refused and nothing is proposed.
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn a_membership_change_during_the_check_refuses_the_raise() {
    use vtop_meta::{
        Consensus, ConsensusError, MemberVersion, MemberVersionProbe, MetaNodeId,
        OpenraftConsensus, FIRST_MEMBER_CHECKED_FEATURE_LEVEL,
    };

    /// Answers as this build, after adding a learner the first time.
    struct AddsALearner {
        raft: MemRaft,
        added: std::sync::atomic::AtomicBool,
    }
    #[async_trait::async_trait]
    impl MemberVersionProbe for AddsALearner {
        async fn ask(&self, member: MetaNodeId) -> MemberVersion {
            if !self.added.swap(true, std::sync::atomic::Ordering::SeqCst) {
                self.raft
                    .add_learner(4, EmptyNode {}, false)
                    .await
                    .expect("add learner");
            }
            ThisBuild.ask(member).await
        }
    }

    let seed = SEED ^ 0x758;
    let mut cluster = Cluster::boot(seed).await;
    let probe = Arc::new(AddsALearner {
        raft: cluster.leader().raft.clone(),
        added: std::sync::atomic::AtomicBool::new(false),
    });
    let consensus = OpenraftConsensus::new(cluster.leader().raft.clone())
        .with_store(cluster.leader().store.clone())
        .with_member_probe(probe);
    let env = cluster.envelope();
    match consensus
        .propose(MetadataCommand::SetFeatureLevel {
            env,
            feature_level: FIRST_MEMBER_CHECKED_FEATURE_LEVEL,
        })
        .await
    {
        Err(ConsensusError::Refused(text)) => {
            assert!(text.contains("membership changed"), "{text}");
            assert!(text.contains("Nothing was proposed"), "{text}");
        }
        other => panic!("a raise judged on a stale membership went on (seed={seed:#x}): {other:?}"),
    }
    assert_ne!(
        cluster
            .leader()
            .store
            .with_storage(|s| s.state().feature_level()),
        FIRST_MEMBER_CHECKED_FEATURE_LEVEL
    );
}

// ---------------------------------------------------------------------------
// openraft's own election timers: the split vote that never resolved
// ---------------------------------------------------------------------------
//
// Chaos campaign run 48055993244, scenario 06, run 430: the metadata leader
// was cut off from both peers and the two survivors campaigned 58 times in 31
// seconds, always within 4 ms of each other, each voting for itself, and
// never elected anyone. openraft 0.9.26 draws a node's election timeout once,
// when the node starts, and checks it on a tick of one and a half heartbeat
// intervals, so two members that drew the same number of ticks and lost the
// leader together stay in step for ever. The harness below reproduces that
// exactly: every node runs openraft's real tick, heartbeat and election
// timers, and the timeout range is pinned so every node draws the same one.

/// Advance paused time by `ms`, a millisecond at a time, letting the tasks a
/// timer or a message woke run in between.
async fn run_for(ms: u64) {
    for _ in 0..ms {
        tokio::time::advance(Duration::from_millis(1)).await;
        for _ in 0..16 {
            tokio::task::yield_now().await;
        }
    }
}

/// Three nodes on openraft's own timers with identical election timeouts;
/// node 1 leads, then is cut off from both peers. Returns the survivor that
/// leads within `limit_ms` of paused time, if any, and the highest term the
/// survivors reached.
async fn survivors_of_an_isolated_leader(
    seed: u64,
    jitter: bool,
    limit_ms: u64,
) -> (Option<NodeId>, u64) {
    use vtop_meta::raft::{spawn_election_jitter, OpenraftConsensus};
    let router = Router::new(seed);
    let config = Arc::new(
        Config {
            cluster_name: "vtop-meta-raft".into(),
            // openraft draws from `min..max` once per node: 300..301 makes
            // every node draw exactly 300 ms, the collision a quarter of real
            // three-node groups draw with the default 300..600.
            election_timeout_min: 300,
            election_timeout_max: 301,
            heartbeat_interval: 60,
            snapshot_policy: SnapshotPolicy::Never,
            ..Default::default()
        }
        .validate()
        .expect("raft config"),
    );
    let mut nodes = BTreeMap::new();
    // Held for the whole run: the jitter holds each façade weakly and stops
    // when it is dropped.
    let mut facades = Vec::new();
    for id in [1u64, 2, 3] {
        let handle = spawn_node(id, seed, router.clone(), config.clone())
            .await
            .unwrap_or_else(|e| panic!("spawn node {id} seed={seed:#x}: {e}"));
        if jitter {
            let consensus = Arc::new(OpenraftConsensus::new(handle.raft.clone()));
            spawn_election_jitter(&consensus, vtop_meta::MetaNodeTimers::default(), seed ^ id);
            facades.push(consensus);
        }
        nodes.insert(id, handle);
    }
    let members: BTreeSet<NodeId> = [1, 2, 3].into_iter().collect();
    nodes[&1]
        .raft
        .initialize(members)
        .await
        .unwrap_or_else(|e| panic!("initialize seed={seed:#x}: {e}"));

    let mut waited_ms = 0u64;
    loop {
        let led = nodes[&1].raft.metrics().borrow().state == ServerState::Leader
            && [2u64, 3]
                .iter()
                .all(|id| nodes[id].raft.metrics().borrow().current_leader == Some(1));
        if led {
            break;
        }
        assert!(
            waited_ms < 10_000,
            "node 1 did not lead with both followers knowing it within 10 s seed={seed:#x}"
        );
        run_for(1).await;
        waited_ms += 1;
    }
    // A few heartbeats, so both followers last heard from the leader on the
    // same tick, as followers of a crashed or partitioned leader do.
    run_for(300).await;
    router.isolate(1);

    let mut leader = None;
    for _ in 0..limit_ms {
        run_for(1).await;
        leader = [2u64, 3]
            .into_iter()
            .find(|id| nodes[id].raft.metrics().borrow().state == ServerState::Leader);
        if leader.is_some() {
            break;
        }
    }
    let term = [2u64, 3]
        .iter()
        .map(|id| nodes[id].raft.metrics().borrow().current_term)
        .max()
        .unwrap_or(0);
    drop(facades);
    (leader, term)
}

/// The defect, on openraft alone: two survivors with the same election
/// timeout split the vote in every term and nobody leads.
///
/// This asserts openraft 0.9.26's behaviour, not ours. If it starts electing
/// a leader, openraft draws a fresh timeout per election now and the jitter in
/// `vtop_meta::raft::election_jitter` can be reconsidered.
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn without_the_jitter_two_survivors_in_step_split_every_vote() {
    let seed = SEED ^ 0x430;
    let (leader, term) = survivors_of_an_isolated_leader(seed, false, 20_000).await;
    assert_eq!(
        leader, None,
        "survivor {leader:?} was elected in term {term}: openraft no longer keeps two \
         members with one election timeout in step seed={seed:#x}"
    );
    assert!(
        term > 10,
        "the survivors reached only term {term} in 20 s: they were not campaigning, so \
         this did not reproduce the split vote seed={seed:#x}"
    );
}

/// The fix: with a fresh hold drawn for every campaign, the survivors that
/// collided once separate on a later round and one of them leads.
///
/// Before the jitter this is the test above: no leader in 20 s of paused time
/// (the chaos scenario allows 30 s). The bound here is a few campaigns: the
/// first, which collides, starts 630 ms after the last heartbeat; each later
/// one waits a hold of 600 to 900 ms plus at most one 90 ms tick.
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn with_the_jitter_two_survivors_in_step_elect_a_leader() {
    let seed = SEED ^ 0x430;
    let (leader, term) = survivors_of_an_isolated_leader(seed, true, 10_000).await;
    assert!(
        leader.is_some(),
        "no survivor led within 10 s of paused time; the survivors reached term {term} \
         seed={seed:#x}"
    );
    assert!(
        term > 1,
        "the new leader must lead a term after the isolated leader's seed={seed:#x}"
    );
}

/// #706: a membership change through the admin handler says which log entry
/// it committed, and that is the entry every replica's applied membership
/// record names: the endpoint's record, which carries the client's request
/// id, joins the replicas' records on it.
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn a_membership_change_names_the_entry_the_replicas_record() {
    use vtop_meta::audit::{AuditAction, AuditActor, AuditStage, Recording};
    use vtop_meta::transport::wire::{AdminChangeMembershipRequest, AdminClusterChange};
    use vtop_meta::{AdminHandler, OpenraftConsensus};

    // This cluster's own recorder: the process-wide one also holds the
    // records of the clusters other tests boot at the same time, with the
    // same node ids and the same bootstrap entry (review of #998).
    let audit = Arc::new(Recording::default());
    let seed = SEED ^ 0x7033;
    let cluster = Cluster::boot_with_audit_sink(seed, Some(audit.clone())).await;
    let leader = cluster.leader_id();
    let removed = [1u64, 2, 3].into_iter().find(|id| *id != leader).unwrap();
    let voters: Vec<u64> = [1u64, 2, 3]
        .into_iter()
        .filter(|id| *id != removed)
        .collect();
    let consensus = OpenraftConsensus::new(cluster.leader().raft.clone())
        .with_store(cluster.leader().store.clone());
    let done = AdminHandler::cluster_change(
        &consensus,
        AdminClusterChange::ChangeMembership(AdminChangeMembershipRequest {
            voters: voters.clone(),
            retain_removed_as_learners: true,
        }),
    )
    .await
    .unwrap_or_else(|e| panic!("change membership (seed={seed:#x}): {e}"));
    let log_id = done
        .log_id
        .unwrap_or_else(|| panic!("the change names no entry (seed={seed:#x})"));
    let listed = voters
        .iter()
        .map(u64::to_string)
        .collect::<Vec<_>>()
        .join(",");
    // Look for this change's record on every replica (the removed one stays
    // as a learner and applies it too).
    let recorded_by = |replica: u64| {
        audit.all().into_iter().any(|r| {
            r.action == AuditAction::ClusterMembership
                && r.stage == AuditStage::Applied
                && r.actor == AuditActor::Replica(Some(replica))
                && r.log_index == Some(log_id.index)
                && r.log_term == Some(log_id.term)
                && r.params.contains(&("voters", listed.clone()))
        })
    };
    let mut waited = 0;
    while ![1u64, 2, 3].into_iter().all(recorded_by) && waited < 100 {
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        waited += 1;
    }
    for replica in [1u64, 2, 3] {
        assert!(
            recorded_by(replica),
            "meta-{replica} has no applied record of entry {log_id:?} with voters {listed} \
             (seed={seed:#x})"
        );
    }
    // A bootstrap's entry is always openraft's default log id, which the
    // endpoint's record names for an init: every replica applied it at
    // metadata index 1, term 0. Only this cluster's replicas write to
    // `audit`, so another cluster's bootstrap cannot satisfy this.
    assert!(
        audit
            .all()
            .into_iter()
            .any(|r| r.action == AuditAction::ClusterMembership
                && r.stage == AuditStage::Applied
                && r.actor == AuditActor::Replica(Some(leader))
                && (r.log_index, r.log_term) == (Some(1), Some(0))),
        "no applied record of the bootstrap entry at index 1, term 0 (seed={seed:#x})"
    );
}

/// Raise the cluster's feature level through `consensus` and wait until every
/// replica has applied the raise.
async fn raise_level(cluster: &mut Cluster, consensus: &vtop_meta::OpenraftConsensus, level: u32) {
    use vtop_meta::Consensus;
    let env = cluster.envelope();
    let raised = consensus
        .propose(MetadataCommand::SetFeatureLevel {
            env,
            feature_level: level,
        })
        .await
        .unwrap_or_else(|e| panic!("raise to {level}: {e}"));
    assert_eq!(
        raised.response,
        MetadataResponse::Ack {
            generation: u64::from(level)
        }
    );
    let _ = cluster.leader().raft.trigger().heartbeat().await;
    cluster.wait_applied_at_least(raised.log_id.index - 1).await;
}

/// The applied records of `request_id` that `replica` wrote, as the
/// process-wide recording auditor holds them.
fn applied_by(
    audit: &vtop_meta::audit::Recording,
    request_id: Uuid,
    replica: u64,
) -> Vec<vtop_meta::audit::AuditRecord> {
    audit
        .for_request(request_id)
        .into_iter()
        .filter(|r| {
            r.stage == vtop_meta::audit::AuditStage::Applied
                && r.actor == vtop_meta::audit::AuditActor::Replica(Some(replica))
        })
        .collect()
}

/// #706, feature level 10: who asked for a membership change is committed
/// BEFORE the change, as an attributed membership intent carrying the
/// client's request id. Every replica then holds the same tail entry
/// (outcome recorded) and writes an applied `cluster.membership` record that
/// names the actor; the intent's entry precedes the membership entry, and
/// the endpoint's record joins the two through their log indexes. Below the
/// level the same request writes no intent (the actor stays in the
/// endpoint's record), and a bootstrap never writes one.
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn from_level_10_who_asked_for_a_membership_change_is_committed_before_it() {
    use vtop_meta::transport::admin::ProposalCaller;
    use vtop_meta::transport::authz::AdminIdentity;
    use vtop_meta::transport::wire::{
        AdminChangeMembershipRequest, AdminClusterChange, AdminInitRequest,
    };
    use vtop_meta::{
        AdminHandler, AttributedOutcome, AuditSubject, CommandActor, OpenraftConsensus,
        ATTRIBUTED_COMMANDS_FEATURE_LEVEL, MEMBERSHIP_INTENT_FEATURE_LEVEL,
    };

    let audit = vtop_meta::audit::Recording::installed();
    let seed = SEED ^ 0x7064;
    let mut cluster = Cluster::boot(seed).await;
    let leader_id = cluster.leader_id();
    let consensus = OpenraftConsensus::new(cluster.leader().raft.clone())
        .with_store(cluster.leader().store.clone())
        .with_member_probe(this_build());
    consensus.set_leader_clock(|| 1_750_000_000_777);
    let alice = ProposalCaller {
        identity: AdminIdentity::Named("ops-alice".to_owned()),
        peer: Some("192.0.2.44".parse().unwrap()),
    };
    let same_voters = || {
        AdminClusterChange::ChangeMembership(AdminChangeMembershipRequest {
            voters: vec![1, 2, 3],
            retain_removed_as_learners: false,
        })
    };
    let intents = |node: &NodeHandle| {
        audit_tail_of(node)
            .into_iter()
            .filter(|(_, entry)| matches!(entry.subject, AuditSubject::MembershipIntent { .. }))
            .count()
    };

    // Level 9: the change runs as before, with no intent anywhere.
    raise_level(&mut cluster, &consensus, ATTRIBUTED_COMMANDS_FEATURE_LEVEL).await;
    let below = Uuid::new_v4();
    let done = AdminHandler::cluster_change_as(&consensus, same_voters(), Some(below), &alice)
        .await
        .unwrap_or_else(|e| panic!("change at level 9 (seed={seed:#x}): {e}"));
    assert_eq!(
        done.intent_log_index, None,
        "an intent below level 10 (seed={seed:#x})"
    );
    assert!(done.log_id.is_some());
    for (id, node) in &cluster.nodes {
        assert_eq!(intents(node), 0, "node {id} (seed={seed:#x})");
    }

    // Level 10: the intent commits first, then the change.
    raise_level(&mut cluster, &consensus, MEMBERSHIP_INTENT_FEATURE_LEVEL).await;
    let request_id = Uuid::new_v4();
    let done = AdminHandler::cluster_change_as(&consensus, same_voters(), Some(request_id), &alice)
        .await
        .unwrap_or_else(|e| panic!("change at level 10 (seed={seed:#x}): {e}"));
    let intent = done
        .intent_log_index
        .unwrap_or_else(|| panic!("no intent at level 10 (seed={seed:#x})"));
    let change = done.log_id.expect("the change names its entry");
    assert!(
        intent < change.index,
        "the intent (index {intent}) is committed before the change ({change:?})"
    );
    let _ = cluster.leader().raft.trigger().heartbeat().await;
    cluster.wait_applied_at_least(change.index - 1).await;
    for (id, node) in &cluster.nodes {
        let tail: Vec<_> = audit_tail_of(node)
            .into_iter()
            .filter(|(_, entry)| matches!(entry.subject, AuditSubject::MembershipIntent { .. }))
            .collect();
        assert_eq!(tail.len(), 1, "node {id} (seed={seed:#x}): {tail:?}");
        let (index, entry) = &tail[0];
        assert_eq!(*index, intent, "node {id}");
        assert_eq!(entry.request_id, request_id, "the client's request id");
        assert_eq!(
            entry.subject,
            AuditSubject::MembershipIntent { operation: 2 }
        );
        assert_eq!(entry.outcome, AttributedOutcome::Recorded);
        assert_eq!(
            entry.attribution.actor,
            CommandActor::Named("ops-alice".to_owned())
        );
        assert_eq!(entry.attribution.peer, Some("192.0.2.44".parse().unwrap()));
        assert_eq!(entry.attribution.vouched_by, leader_id);
        assert_eq!(entry.attribution.recorded_at_ms, 1_750_000_000_777);
    }
    // Every replica's applied record of the intent names the actor, under
    // the action and operation the endpoint's record carries.
    let param = |record: &vtop_meta::audit::AuditRecord, name: &str| -> Option<String> {
        record
            .params
            .iter()
            .find(|(key, _)| *key == name)
            .map(|(_, value)| value.clone())
    };
    let mut waited = 0;
    while [1u64, 2, 3]
        .into_iter()
        .any(|replica| applied_by(&audit, request_id, replica).is_empty())
        && waited < 100
    {
        tokio::time::sleep(Duration::from_millis(50)).await;
        waited += 1;
    }
    for replica in [1u64, 2, 3] {
        let records = applied_by(&audit, request_id, replica);
        assert_eq!(
            records.len(),
            1,
            "meta-{replica} wrote one applied record of the intent (seed={seed:#x}): {records:?}"
        );
        let record = &records[0];
        assert_eq!(
            record.action,
            vtop_meta::audit::AuditAction::ClusterMembership
        );
        assert_eq!(record.log_index, Some(intent));
        assert_eq!(
            param(record, "command").as_deref(),
            Some("MembershipIntent")
        );
        assert_eq!(
            param(record, "operation").as_deref(),
            Some("change_membership")
        );
        assert_eq!(param(record, "voters").as_deref(), Some("1,2,3"));
        assert_eq!(
            param(record, "requested_by").as_deref(),
            Some("certificate:ops-alice"),
            "meta-{replica}: {record:?}"
        );
        assert_eq!(
            param(record, "vouched_by"),
            Some(format!("meta-{leader_id}"))
        );
    }

    // A retry with the same request id runs the change again under the
    // intent already recorded, and the endpoint's record names that one
    // (review of #1014).
    let retried =
        AdminHandler::cluster_change_as(&consensus, same_voters(), Some(request_id), &alice)
            .await
            .unwrap_or_else(|e| panic!("retry (seed={seed:#x}): {e}"));
    assert_eq!(
        retried.intent_log_index,
        Some(intent),
        "a retry named an index no replica's record of the intent carries (seed={seed:#x})"
    );
    let _ = cluster.leader().raft.trigger().heartbeat().await;
    cluster
        .wait_applied_at_least(retried.log_id.unwrap().index - 1)
        .await;
    for (id, node) in &cluster.nodes {
        assert_eq!(
            intents(node),
            1,
            "node {id}: a retry recorded a second intent (seed={seed:#x})"
        );
    }

    // The same request id with a DIFFERENT change is refused before the
    // change starts: the first intent names other voters, and the change runs
    // outside the state machine, so it would have run with no intent naming
    // it (review of #1014).
    let voters_of = |node: &NodeHandle| -> Vec<u64> {
        let metrics = node.raft.metrics().borrow().clone();
        let mut voters: Vec<u64> = metrics.membership_config.membership().voter_ids().collect();
        voters.sort_unstable();
        voters
    };
    let reused = AdminHandler::cluster_change_as(
        &consensus,
        AdminClusterChange::ChangeMembership(AdminChangeMembershipRequest {
            voters: vec![1, 2],
            retain_removed_as_learners: false,
        }),
        Some(request_id),
        &alice,
    )
    .await;
    match reused {
        Err(error) => {
            let text = error.to_string();
            assert!(
                text.contains("already recorded a different membership change"),
                "seed={seed:#x}: {text}"
            );
            assert!(text.contains("Membership is unchanged"), "{text}");
        }
        Ok(done) => panic!(
            "a reused request id started a change its intent does not name \
             (seed={seed:#x}): {done:?}"
        ),
    }
    assert_eq!(
        voters_of(cluster.leader()),
        vec![1, 2, 3],
        "the voters changed (seed={seed:#x})"
    );
    for (id, node) in &cluster.nodes {
        assert_eq!(
            intents(node),
            1,
            "node {id}: a reused request id recorded an intent (seed={seed:#x})"
        );
    }

    // A bootstrap writes none, at any level: it runs before a level exists.
    // (This cluster is bootstrapped already, so it is refused as well.)
    let before = logged_kinds(cluster.leader()).len();
    let _ = AdminHandler::cluster_change_as(
        &consensus,
        AdminClusterChange::Init(AdminInitRequest {
            members: vec![1, 2, 3],
        }),
        Some(Uuid::new_v4()),
        &alice,
    )
    .await;
    assert_eq!(
        logged_kinds(cluster.leader()).len(),
        before,
        "a bootstrap wrote a command (seed={seed:#x})"
    );
    cluster.assert_converged_snapshots();
}

/// Review of #1014: a request the metadata log cannot encode is refused, and
/// the leader keeps committing. The encoder runs inside the append, where its
/// error reaches Raft as a failed disk write and stops the leader's engine:
/// an empty voter list, which the admin frame decodes, did that at level 10.
/// Each case is followed by a write the same leader must commit.
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn a_request_the_log_cannot_encode_is_refused_and_the_leader_keeps_committing() {
    use vtop_meta::transport::admin::{ClusterChangeFailed, ProposalCaller};
    use vtop_meta::transport::authz::AdminIdentity;
    use vtop_meta::transport::wire::{AdminChangeMembershipRequest, AdminClusterChange};
    use vtop_meta::{
        AdminHandler, Consensus, OpenraftConsensus, TransportError, MAX_ACTOR_NAME_BYTES,
        MAX_INTENT_VOTERS, MAX_NODE_ADDR_BYTES, MEMBERSHIP_INTENT_FEATURE_LEVEL,
    };

    let seed = SEED ^ 0x7066;
    let mut cluster = Cluster::boot(seed).await;
    let leader_id = cluster.leader_id();
    let consensus = OpenraftConsensus::new(cluster.leader().raft.clone())
        .with_store(cluster.leader().store.clone())
        .with_member_probe(this_build());
    let named = |name: &str| ProposalCaller {
        identity: AdminIdentity::Named(name.to_owned()),
        peer: None,
    };
    let voters = |voters: Vec<u64>| {
        AdminClusterChange::ChangeMembership(AdminChangeMembershipRequest {
            voters,
            retain_removed_as_learners: false,
        })
    };
    let last_index = |cluster: &Cluster| {
        cluster.nodes[&leader_id]
            .raft
            .metrics()
            .borrow()
            .last_log_index
    };
    raise_level(&mut cluster, &consensus, MEMBERSHIP_INTENT_FEATURE_LEVEL).await;

    // The empty list is one a client can send: its own frame carries it.
    let empty = AdminChangeMembershipRequest {
        voters: Vec::new(),
        retain_removed_as_learners: false,
    };
    assert_eq!(
        AdminChangeMembershipRequest::decode(&empty.encode().unwrap()).unwrap(),
        empty
    );

    let too_many: Vec<u64> = (1..=MAX_INTENT_VOTERS as u64 + 1).collect();
    let long_name = "x".repeat(MAX_ACTOR_NAME_BYTES + 1);
    let mut node = 0x1014_0000u128;
    for (label, change, request_id, caller) in [
        (
            "no voters",
            voters(vec![]),
            Some(Uuid::new_v4()),
            named("ops"),
        ),
        ("no voters, older frame", voters(vec![]), None, named("ops")),
        (
            "too many voters",
            voters(too_many),
            Some(Uuid::new_v4()),
            named("ops"),
        ),
        (
            "a principal the record cannot hold",
            voters(vec![1, 2, 3]),
            Some(Uuid::new_v4()),
            named(&long_name),
        ),
    ] {
        let before = last_index(&cluster);
        let refused =
            AdminHandler::cluster_change_as(&consensus, change, request_id, &caller).await;
        let after = last_index(&cluster);
        // Writes through the leader's own Raft handle: a stopped engine
        // fails here whatever the request was answered with.
        node += 1;
        let env = cluster.envelope();
        let written = cluster
            .write(register_cmd(env, Uuid::from_u128(node)))
            .await;
        assert!(
            matches!(written, MetadataResponse::Ack { .. }),
            "{label}: {written:?} (seed={seed:#x})"
        );
        assert_eq!(
            cluster.leader_id(),
            leader_id,
            "{label}: the leader changed"
        );
        assert_eq!(after, before, "{label}: the log moved (seed={seed:#x})");
        match refused {
            Err(ClusterChangeFailed {
                error: TransportError::Refused(why),
                intent_log_index: None,
            }) => {
                assert!(!why.contains("Retry once"), "{label}: {why}");
            }
            other => panic!("{label}: not refused (seed={seed:#x}): {other:?}"),
        }
    }

    // The check is on the proposal, not on membership requests alone.
    let before = last_index(&cluster);
    let env = cluster.envelope();
    let refused = Consensus::propose(
        &consensus,
        MetadataCommand::RegisterNode {
            env,
            node_uuid: Uuid::from_u128(0x1014_1000),
            addr: "a".repeat(MAX_NODE_ADDR_BYTES + 1),
            expected_generation: None,
        },
    )
    .await
    .expect_err("an address over the bound");
    assert!(
        refused.to_string().contains("nothing was proposed"),
        "{refused}"
    );
    assert_eq!(last_index(&cluster), before);

    // Repeated voters encode, and Raft reads them as a set; a voter that is
    // no member is Raft's to refuse. Neither stops the leader.
    AdminHandler::cluster_change_as(
        &consensus,
        voters(vec![1, 1, 2, 3]),
        Some(Uuid::new_v4()),
        &named("ops"),
    )
    .await
    .unwrap_or_else(|e| panic!("repeated voters (seed={seed:#x}): {e}"));
    AdminHandler::cluster_change_as(
        &consensus,
        voters(vec![1, 2, 3, 9]),
        Some(Uuid::new_v4()),
        &named("ops"),
    )
    .await
    .expect_err("node 9 is no learner");
    let env = cluster.envelope();
    let written = cluster
        .write(register_cmd(env, Uuid::from_u128(0x1014_2000)))
        .await;
    assert!(
        matches!(written, MetadataResponse::Ack { .. }),
        "{written:?}"
    );
    assert_eq!(cluster.leader_id(), leader_id);
    cluster.assert_converged_snapshots();
}

/// A caller whose certificate names `name`.
fn operator(name: &str) -> vtop_meta::transport::admin::ProposalCaller {
    vtop_meta::transport::admin::ProposalCaller {
        identity: vtop_meta::transport::authz::AdminIdentity::Named(name.to_owned()),
        peer: Some("192.0.2.44".parse().unwrap()),
    }
}

fn change_voters(voters: &[u64]) -> vtop_meta::transport::wire::AdminClusterChange {
    vtop_meta::transport::wire::AdminClusterChange::ChangeMembership(
        vtop_meta::transport::wire::AdminChangeMembershipRequest {
            voters: voters.to_vec(),
            retain_removed_as_learners: false,
        },
    )
}

/// The membership intents in `node`'s tail: index, request id, operation
/// and actor.
fn intents_of(node: &NodeHandle) -> Vec<(u64, Uuid, u8, vtop_meta::CommandActor)> {
    audit_tail_of(node)
        .into_iter()
        .filter_map(|(index, entry)| match entry.subject {
            vtop_meta::AuditSubject::MembershipIntent { operation } => {
                Some((index, entry.request_id, operation, entry.attribution.actor))
            }
            _ => None,
        })
        .collect()
}

/// The last index in `node`'s own log: not from the metrics, which are
/// published after the answer to a request.
fn log_end(node: &NodeHandle) -> Option<u64> {
    node.store
        .with_storage(|storage| storage.log().last_index())
}

/// How many turns [`settled`] gives a change, each of them 1 ms of the paused
/// clock. The slowest one here is refused when the leader's 5 s of patience
/// for a quorum are over, which takes 4,950 turns, the same on every run: the
/// clock counts them, not the machine. The others take 1. This is twice the
/// slowest. A turn without a quorum costs a few real milliseconds, so a change
/// that is never answered fails within a minute.
const SETTLED_TURNS: u32 = 10_000;

/// `work`'s output, with `leader` sending a heartbeat now and then, or a
/// panic when it is still waiting after [`SETTLED_TURNS`]: a change with no
/// quorum waits for one forever. The paused clock does not move on its own
/// while a replication stream retries, so it is moved here.
async fn settled<F: std::future::Future>(label: &str, leader: &MemRaft, work: F) -> F::Output {
    tokio::pin!(work);
    for turn in 0..SETTLED_TURNS {
        if turn % 1_000 == 999 {
            let _ = leader.trigger().heartbeat().await;
        }
        tokio::time::advance(Duration::from_millis(1)).await;
        tokio::select! {
            biased;
            output = &mut work => return output,
            () = tokio::task::yield_now() => {}
        }
    }
    panic!("{label}: no answer in {SETTLED_TURNS} turns");
}

/// Review of #1014: a used request id starts a membership change only when
/// the same caller repeats the same change (however it orders the voters)
/// and no other change was asked for since. Any other use is refused by the
/// leader before anything reaches the log, so no replica records it.
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn a_used_request_id_starts_only_the_change_its_own_caller_recorded() {
    use vtop_meta::transport::admin::ClusterChangeFailed;
    use vtop_meta::{
        AdminHandler, Attribution, CommandActor, OpenraftConsensus, TransportError,
        AUDIT_TAIL_ENTRIES, MEMBERSHIP_INTENT_FEATURE_LEVEL,
    };

    let audit = vtop_meta::audit::Recording::installed();
    let seed = SEED ^ 0x7067;
    let mut cluster = Cluster::boot(seed).await;
    let consensus = OpenraftConsensus::new(cluster.leader().raft.clone())
        .with_store(cluster.leader().store.clone())
        .with_member_probe(this_build());
    raise_level(&mut cluster, &consensus, MEMBERSHIP_INTENT_FEATURE_LEVEL).await;
    let alice = operator("ops-alice");
    let bob = operator("ops-bob");
    let first = Uuid::new_v4();

    // Recorded as Raft applies it: sorted, each voter once.
    let done = AdminHandler::cluster_change_as(
        &consensus,
        change_voters(&[2, 1, 3, 1]),
        Some(first),
        &alice,
    )
    .await
    .unwrap_or_else(|e| panic!("first change (seed={seed:#x}): {e}"));
    let intent = done.intent_log_index.expect("an intent at level 10");
    cluster.wait_applied_at_least(intent - 1).await;
    let leader_id = cluster.leader_id();
    let applied = applied_by(&audit, first, leader_id);
    assert_eq!(applied.len(), 1, "{applied:?}");
    assert!(
        applied[0].params.contains(&("voters", "1,2,3".to_owned())),
        "{applied:?}"
    );

    // The same change in another order is the same change, and a retry
    // writes no command: only Raft's own entries follow.
    let commands = logged_kinds(cluster.leader()).len();
    let again =
        AdminHandler::cluster_change_as(&consensus, change_voters(&[3, 2, 1]), Some(first), &alice)
            .await
            .unwrap_or_else(|e| panic!("retry (seed={seed:#x}): {e}"));
    assert_eq!(again.intent_log_index, Some(intent));
    assert_eq!(
        logged_kinds(cluster.leader()).len(),
        commands,
        "a retry wrote a command (seed={seed:#x})"
    );

    async fn refused(
        cluster: &Cluster,
        consensus: &OpenraftConsensus,
        voters: &[u64],
        request_id: Uuid,
        caller: &vtop_meta::transport::admin::ProposalCaller,
        because: &str,
    ) {
        let last = || log_end(cluster.leader());
        let before = last();
        match AdminHandler::cluster_change_as(
            consensus,
            change_voters(voters),
            Some(request_id),
            caller,
        )
        .await
        {
            Err(ClusterChangeFailed {
                error: TransportError::Refused(why),
                intent_log_index: None,
            }) => {
                assert!(why.contains(because), "{why}");
                assert!(why.contains("Send a new request id"), "{why}");
                assert!(why.contains("Membership is unchanged"), "{why}");
            }
            other => panic!("{because}: not refused: {other:?}"),
        }
        assert_eq!(last(), before, "{because}: the log moved");
    }
    let another = "another caller's membership change";
    refused(&cluster, &consensus, &[1, 2, 3], first, &bob, another).await;
    let different = "a different membership change";
    refused(&cluster, &consensus, &[1, 2], first, &alice, different).await;

    // Bob's own change replaces alice's: hers is no longer the newest.
    let second = Uuid::new_v4();
    AdminHandler::cluster_change_as(&consensus, change_voters(&[1, 2, 3]), Some(second), &bob)
        .await
        .unwrap_or_else(|e| panic!("bob's change (seed={seed:#x}): {e}"));
    let after = "asked for after it";
    refused(&cluster, &consensus, &[1, 2, 3], first, &alice, after).await;

    // Once the tail has let the entry go, what it recorded cannot be
    // compared, so its id starts nothing either.
    for n in 0..AUDIT_TAIL_ENTRIES as u128 {
        let env = cluster.envelope();
        let command = MetadataCommand::Attributed {
            attribution: Attribution {
                actor: CommandActor::Named("ops-alice".to_owned()),
                peer: None,
                vouched_by: leader_id,
                recorded_at_ms: 1_750_000_000_000,
            },
            subject: Box::new(register_cmd(env, Uuid::from_u128(0x1014_3000 + n))),
        };
        cluster
            .leader()
            .raft
            .client_write(command)
            .await
            .unwrap_or_else(|e| panic!("write {n} (seed={seed:#x}): {e}"));
    }
    assert_eq!(
        intents_of(cluster.leader()),
        Vec::new(),
        "still in the tail"
    );
    let gone = "holds no membership change under it";
    refused(&cluster, &consensus, &[1, 2, 3], second, &bob, gone).await;

    let _ = cluster.leader().raft.trigger().heartbeat().await;
    let end = log_end(cluster.leader()).expect("a log");
    cluster.wait_applied_at_least(end - 1).await;
    cluster.assert_converged_snapshots();
}

/// Review of #1014: adding a learner through the endpoint's path at level 10
/// commits its intent first, on every replica. When Raft then refuses a
/// change, the failure carries the intent that is in the log all the same.
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn a_learner_has_an_intent_and_a_change_raft_refuses_names_its_own() {
    use vtop_meta::transport::wire::{AdminAddLearnerRequest, AdminClusterChange};
    use vtop_meta::{
        AdminHandler, CommandActor, OpenraftConsensus, MEMBERSHIP_INTENT_FEATURE_LEVEL,
    };

    let seed = SEED ^ 0x7068;
    let mut cluster = Cluster::boot(seed).await;
    let consensus = OpenraftConsensus::new(cluster.leader().raft.clone())
        .with_store(cluster.leader().store.clone())
        .with_member_probe(this_build());
    raise_level(&mut cluster, &consensus, MEMBERSHIP_INTENT_FEATURE_LEVEL).await;
    let alice = operator("ops-alice");
    let actor = CommandActor::Named("ops-alice".to_owned());

    let config = Arc::new(
        Config {
            cluster_name: "vtop-meta-raft".into(),
            election_timeout_min: 10_000,
            election_timeout_max: 20_000,
            heartbeat_interval: 1_000,
            enable_tick: false,
            enable_heartbeat: false,
            enable_elect: false,
            snapshot_policy: SnapshotPolicy::Never,
            ..Default::default()
        }
        .validate()
        .expect("raft config"),
    );
    let learner = spawn_node(4, seed, cluster.router.clone(), config)
        .await
        .unwrap_or_else(|e| panic!("spawn node 4 seed={seed:#x}: {e}"));
    cluster.nodes.insert(4, learner);
    let request_id = Uuid::new_v4();
    let done = settled(
        "add learner 4",
        &cluster.leader().raft,
        AdminHandler::cluster_change_as(
            &consensus,
            AdminClusterChange::AddLearner(AdminAddLearnerRequest { node_id: 4 }),
            Some(request_id),
            &alice,
        ),
    )
    .await
    .unwrap_or_else(|e| panic!("add learner (seed={seed:#x}): {e}"));
    let intent = done.intent_log_index.expect("an intent at level 10");
    let change = done.log_id.expect("the change names its entry");
    assert!(intent < change.index, "{intent} is before {change:?}");
    let _ = cluster.leader().raft.trigger().heartbeat().await;
    cluster.wait_applied_at_least(change.index - 1).await;
    for (id, node) in &cluster.nodes {
        assert_eq!(
            intents_of(node),
            vec![(intent, request_id, 1, actor.clone())],
            "node {id} (seed={seed:#x})"
        );
    }
    let membership = |cluster: &Cluster| {
        cluster
            .leader()
            .raft
            .metrics()
            .borrow()
            .membership_config
            .clone()
    };
    let before = membership(&cluster);
    assert_eq!(
        before.membership().learner_ids().collect::<Vec<_>>(),
        vec![4]
    );

    // Node 9 is no learner: Raft refuses it once the intent is committed.
    let request_id = Uuid::new_v4();
    let failed = AdminHandler::cluster_change_as(
        &consensus,
        change_voters(&[1, 2, 3, 9]),
        Some(request_id),
        &alice,
    )
    .await
    .expect_err("node 9 is no learner");
    let named = failed
        .intent_log_index
        .unwrap_or_else(|| panic!("the failure names no intent (seed={seed:#x}): {failed}"));
    let _ = cluster.leader().raft.trigger().heartbeat().await;
    cluster.wait_applied_at_least(named - 1).await;
    for (id, node) in &cluster.nodes {
        assert_eq!(
            intents_of(node).last(),
            Some(&(named, request_id, 2, actor.clone())),
            "node {id} (seed={seed:#x})"
        );
    }
    assert_eq!(membership(&cluster), before, "the membership changed");
    cluster.assert_converged_snapshots();
}

/// Review of #1014: the leader confirms it is current before a membership
/// change, and one missed round of heartbeats is not an answer. A healthy
/// cluster under load misses one now and then (live chaos scenario 01), so
/// the change waits for a round that gets through instead of being refused.
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn a_membership_change_outlasts_missed_heartbeats() {
    use vtop_meta::{AdminHandler, OpenraftConsensus, MEMBERSHIP_INTENT_FEATURE_LEVEL};

    let seed = SEED ^ 0x706b;
    let mut cluster = Cluster::boot(seed).await;
    let leader_id = cluster.leader_id();
    let consensus = OpenraftConsensus::new(cluster.leader().raft.clone())
        .with_store(cluster.leader().store.clone())
        .with_member_probe(this_build());
    raise_level(&mut cluster, &consensus, MEMBERSHIP_INTENT_FEATURE_LEVEL).await;
    let alice = operator("ops-alice");

    cluster.router.mute_appends_from(leader_id);
    let work = AdminHandler::cluster_change_as(
        &consensus,
        change_voters(&[1, 2, 3]),
        Some(Uuid::new_v4()),
        &alice,
    );
    tokio::pin!(work);
    for _ in 0..500 {
        tokio::time::advance(Duration::from_millis(1)).await;
        tokio::select! {
            biased;
            answer = &mut work => panic!("answered while no heartbeat got through: {answer:?}"),
            () = tokio::task::yield_now() => {}
        }
    }
    cluster.router.unmute_appends_from(leader_id);
    let done = settled("the change", &cluster.leader().raft, work.as_mut())
        .await
        .unwrap_or_else(|e| panic!("refused over missed heartbeats (seed={seed:#x}): {e}"));
    assert!(done.intent_log_index.is_some(), "{done:?}");
}

/// Review of #1014: a follower at level 10 sends the client to the leader
/// and writes nothing, whichever change it is asked for.
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn a_follower_at_level_10_redirects_a_membership_change_and_writes_nothing() {
    use vtop_meta::transport::admin::ClusterChangeFailed;
    use vtop_meta::transport::wire::{AdminAddLearnerRequest, AdminClusterChange};
    use vtop_meta::{
        AdminHandler, MetaNodeId, OpenraftConsensus, TransportError,
        MEMBERSHIP_INTENT_FEATURE_LEVEL,
    };

    let seed = SEED ^ 0x7069;
    let mut cluster = Cluster::boot(seed).await;
    let consensus = OpenraftConsensus::new(cluster.leader().raft.clone())
        .with_store(cluster.leader().store.clone())
        .with_member_probe(this_build());
    raise_level(&mut cluster, &consensus, MEMBERSHIP_INTENT_FEATURE_LEVEL).await;
    let leader_id = cluster.leader_id();
    let follower = cluster
        .nodes
        .iter()
        .find(|(id, _)| **id != leader_id)
        .map(|(_, node)| node)
        .unwrap();
    let asked = OpenraftConsensus::new(follower.raft.clone()).with_store(follower.store.clone());
    let before = log_end(cluster.leader());
    for change in [
        change_voters(&[1, 2, 3]),
        AdminClusterChange::AddLearner(AdminAddLearnerRequest { node_id: 4 }),
    ] {
        match AdminHandler::cluster_change_as(
            &asked,
            change,
            Some(Uuid::new_v4()),
            &operator("ops-alice"),
        )
        .await
        {
            Err(ClusterChangeFailed {
                error: TransportError::NotLeader { leader, .. },
                intent_log_index: None,
            }) => assert_eq!(leader, Some(MetaNodeId(leader_id))),
            other => panic!("a follower did not redirect (seed={seed:#x}): {other:?}"),
        }
    }
    assert_eq!(
        log_end(cluster.leader()),
        before,
        "a follower wrote an entry (seed={seed:#x})"
    );
    for (id, node) in &cluster.nodes {
        assert_eq!(intents_of(node), Vec::new(), "node {id}");
    }
}

/// Review of #1014: the raise to 10 is committed and its leader is lost
/// before the next one learns it. The new leader has the raise in its log and
/// still reads level 9, so it must not start a change as if no intent were
/// due: with no quorum to confirm what is committed it refuses, and once it
/// has one it applies the raise first and records who asked.
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn a_new_leader_that_has_not_applied_the_raise_never_skips_the_intent() {
    use vtop_meta::transport::admin::ClusterChangeFailed;
    use vtop_meta::{
        AdminHandler, CommandActor, Consensus, OpenraftConsensus, TransportError,
        ATTRIBUTED_COMMANDS_FEATURE_LEVEL, MEMBERSHIP_INTENT_FEATURE_LEVEL,
    };

    let seed = SEED ^ 0x706a;
    let mut cluster = Cluster::boot(seed).await;
    let old_leader = cluster.leader_id();
    let consensus = OpenraftConsensus::new(cluster.leader().raft.clone())
        .with_store(cluster.leader().store.clone())
        .with_member_probe(this_build());
    raise_level(&mut cluster, &consensus, ATTRIBUTED_COMMANDS_FEATURE_LEVEL).await;

    // The raise to 10 reaches every log; that it is committed reaches nobody
    // but the leader.
    let applied = cluster.leader().raft.metrics().borrow().last_applied;
    cluster.router.hold_commits_at(applied);
    let env = cluster.envelope();
    let raise = Consensus::propose(
        &consensus,
        MetadataCommand::SetFeatureLevel {
            env,
            feature_level: MEMBERSHIP_INTENT_FEATURE_LEVEL,
        },
    )
    .await
    .unwrap_or_else(|e| panic!("raise to 10 (seed={seed:#x}): {e}"));
    let raised_at = raise.log_id.index;
    cluster
        .wait_until("the raise is in every log", |cluster| {
            cluster
                .nodes
                .values()
                .all(|node| node.raft.metrics().borrow().last_log_index >= Some(raised_at - 1))
        })
        .await;

    // The leader is lost, and its successor wins with no append of its own
    // arriving anywhere: it commits nothing in its term yet.
    cluster.router.isolate(old_leader);
    let new_leader = [1u64, 2, 3]
        .into_iter()
        .find(|id| *id != old_leader)
        .unwrap();
    cluster.router.mute_appends_from(new_leader);
    // Past the lease the other survivor still grants the old leader.
    tokio::time::advance(Duration::from_millis(20_001)).await;
    let node = &cluster.nodes[&new_leader];
    node.raft
        .trigger()
        .elect()
        .await
        .unwrap_or_else(|e| panic!("elect (seed={seed:#x}): {e}"));
    cluster
        .wait_until("the survivor leads", |cluster| {
            cluster.nodes[&new_leader].raft.metrics().borrow().state == ServerState::Leader
        })
        .await;
    let level = || node.store.with_storage(|s| s.state().feature_level());
    assert_eq!(
        level(),
        ATTRIBUTED_COMMANDS_FEATURE_LEVEL,
        "the new leader applied the raise already: this test shows nothing (seed={seed:#x})"
    );
    let successor = OpenraftConsensus::new(node.raft.clone()).with_store(node.store.clone());
    let alice = operator("ops-alice");
    let request_id = Uuid::new_v4();
    let before = log_end(node);
    match settled(
        "a change on a leader with no quorum",
        &node.raft,
        AdminHandler::cluster_change_as(
            &successor,
            change_voters(&[1, 2, 3]),
            Some(request_id),
            &alice,
        ),
    )
    .await
    {
        Err(ClusterChangeFailed {
            error: TransportError::Refused(why),
            intent_log_index: None,
        }) => {
            assert!(why.contains("was not started"), "{why}");
            assert!(why.contains("Membership is unchanged"), "{why}");
            assert!(why.contains("Retry once a majority"), "{why}");
        }
        other => panic!("a change started unrecorded (seed={seed:#x}): {other:?}"),
    }
    assert_eq!(
        log_end(node),
        before,
        "the refused change wrote an entry (seed={seed:#x})"
    );
    assert_eq!(level(), ATTRIBUTED_COMMANDS_FEATURE_LEVEL);

    // The other survivor hears it again. The level still reads 9 when the
    // same request comes back.
    cluster.router.hold_commits_at(None);
    cluster.router.unmute_appends_from(new_leader);
    let done = settled(
        "the change once a majority is back",
        &node.raft,
        AdminHandler::cluster_change_as(
            &successor,
            change_voters(&[1, 2, 3]),
            Some(request_id),
            &alice,
        ),
    )
    .await
    .unwrap_or_else(|e| panic!("change on the new leader (seed={seed:#x}): {e}"));
    let intent = done
        .intent_log_index
        .unwrap_or_else(|| panic!("a change with no intent after the raise (seed={seed:#x})"));
    assert!(intent > raised_at, "{intent} is after the raise");
    assert_eq!(
        intents_of(node),
        vec![(
            intent,
            request_id,
            2,
            CommandActor::Named("ops-alice".to_owned())
        )]
    );
}

/// #706, level 10, mixed versions: a voter on a level-9 release (it decodes
/// kind 40 with a command subject, not with a membership intent) is never
/// sent an intent while the level is 9; the raise to 10 is refused while a
/// metadata member reports 9 (#758); and when the level is raised over it
/// anyway (the contract violation that check guards), it is the one that
/// stalls: the two upgraded voters commit the intent and the change, and the
/// intent never reaches its log.
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn a_level_9_voter_is_never_sent_an_intent_and_only_it_stalls_when_forced() {
    use vtop_meta::transport::admin::ProposalCaller;
    use vtop_meta::transport::authz::AdminIdentity;
    use vtop_meta::transport::wire::{AdminChangeMembershipRequest, AdminClusterChange};
    use vtop_meta::{
        AdminHandler, AuditSubject, Consensus, ConsensusError, MemberVersion, MemberVersionProbe,
        MetaNodeId, OpenraftConsensus, ATTRIBUTED_COMMANDS_FEATURE_LEVEL,
        MEMBERSHIP_INTENT_FEATURE_LEVEL,
    };

    /// One member answers as a level-9 release; the others as this build.
    struct OneAtNine(u64);
    #[async_trait::async_trait]
    impl MemberVersionProbe for OneAtNine {
        async fn ask(&self, member: MetaNodeId) -> MemberVersion {
            let mine = vtop_meta::transport::local_version(member);
            MemberVersion::Reported {
                node_id: mine.node_id,
                release: if member.0 == self.0 {
                    "0.12.0".to_owned()
                } else {
                    mine.release
                },
                supported_feature_level: if member.0 == self.0 {
                    ATTRIBUTED_COMMANDS_FEATURE_LEVEL
                } else {
                    mine.supported_feature_level
                },
            }
        }
    }

    let seed = SEED ^ 0x7065;
    let mut cluster = Cluster::boot(seed).await;
    let leader_id = cluster.leader_id();
    let old_voter = [1u64, 2, 3]
        .into_iter()
        .find(|id| *id != leader_id)
        .unwrap();
    let upgraded = [1u64, 2, 3]
        .into_iter()
        .find(|id| *id != leader_id && *id != old_voter)
        .unwrap();
    cluster.router.make_pre_intent_voter(old_voter);
    let consensus = OpenraftConsensus::new(cluster.leader().raft.clone())
        .with_store(cluster.leader().store.clone())
        .with_member_probe(this_build());
    let caller = ProposalCaller {
        identity: AdminIdentity::Named("ops".to_owned()),
        peer: None,
    };
    let same_voters = || {
        AdminClusterChange::ChangeMembership(AdminChangeMembershipRequest {
            voters: vec![1, 2, 3],
            retain_removed_as_learners: false,
        })
    };
    let intents = |node: &NodeHandle| {
        audit_tail_of(node)
            .into_iter()
            .filter(|(_, entry)| matches!(entry.subject, AuditSubject::MembershipIntent { .. }))
            .count()
    };

    // Level 9 with the level-9 voter in the group: a change writes no
    // intent, and nothing it cannot decode is sent to it.
    raise_level(&mut cluster, &consensus, ATTRIBUTED_COMMANDS_FEATURE_LEVEL).await;
    let done =
        AdminHandler::cluster_change_as(&consensus, same_voters(), Some(Uuid::new_v4()), &caller)
            .await
            .unwrap_or_else(|e| panic!("change at level 9 (seed={seed:#x}): {e}"));
    assert_eq!(done.intent_log_index, None);
    assert_eq!(
        cluster.router.undecodable(),
        Vec::new(),
        "the level-9 voter was sent an intent below level 10 (seed={seed:#x})"
    );

    // The raise to 10 is refused while a member reports 9, naming it, and
    // nothing reaches the log.
    let checking = OpenraftConsensus::new(cluster.leader().raft.clone())
        .with_store(cluster.leader().store.clone())
        .with_member_probe(Arc::new(OneAtNine(old_voter)));
    let before = cluster
        .leader()
        .raft
        .metrics()
        .borrow()
        .last_log_index
        .unwrap_or(0);
    let env = cluster.envelope();
    match Consensus::propose(
        &checking,
        MetadataCommand::SetFeatureLevel {
            env,
            feature_level: MEMBERSHIP_INTENT_FEATURE_LEVEL,
        },
    )
    .await
    {
        Err(error @ ConsensusError::MembersNotReady { .. }) => {
            let text = error.to_string();
            assert!(text.contains("feature level 10 not raised"), "{text}");
            assert!(text.contains(&format!("{old_voter} (")), "{text}");
            assert!(!text.contains(&format!("{upgraded} (")), "{text}");
        }
        other => {
            panic!("a raise past a level-9 member was not refused (seed={seed:#x}): {other:?}")
        }
    }
    assert_eq!(
        cluster
            .leader()
            .raft
            .metrics()
            .borrow()
            .last_log_index
            .unwrap_or(0),
        before,
        "the refused raise reached the log"
    );

    // Forced past the check: only the level-9 voter fails to decode the
    // intent; the upgraded two commit it and the change.
    raise_level(&mut cluster, &consensus, MEMBERSHIP_INTENT_FEATURE_LEVEL).await;
    let done =
        AdminHandler::cluster_change_as(&consensus, same_voters(), Some(Uuid::new_v4()), &caller)
            .await
            .unwrap_or_else(|e| panic!("change at level 10 (seed={seed:#x}): {e}"));
    assert!(done.intent_log_index.is_some());
    let _ = cluster.leader().raft.trigger().heartbeat().await;
    cluster
        .wait_until("the upgraded follower applied the intent", |cluster| {
            intents(&cluster.nodes[&upgraded]) == 1
        })
        .await;
    let undecodable = cluster.router.undecodable();
    assert!(!undecodable.is_empty(), "seed={seed:#x}");
    assert!(
        undecodable
            .iter()
            .all(|(id, kind)| *id == old_voter && *kind == 40),
        "only the level-9 voter, and only the attributed intent (seed={seed:#x}): {undecodable:?}"
    );
    assert_eq!(
        intents(&cluster.nodes[&old_voter]),
        0,
        "the intent reached the level-9 voter's state (seed={seed:#x})"
    );
    assert_eq!(intents(&cluster.nodes[&upgraded]), 1, "seed={seed:#x}");
    assert_eq!(intents(cluster.leader()), 1, "seed={seed:#x}");
}

/// #727, feature level 11: the raise folds a range's old epochs on every
/// voter as it applies there. A voter that was down for it folds them when it
/// catches up, one restarted afterwards when it replays its log, and the state
/// stays byte for byte the same on all three.
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn the_raise_to_11_folds_old_epochs_on_every_voter() {
    use vtop_meta::{
        NODE_VERSION_REPORTS_FEATURE_LEVEL, RETAINED_TRANSITION_EPOCHS,
        TRANSITION_FOLDING_FEATURE_LEVEL,
    };

    let seed = SEED ^ 0x727b;
    let (node_uuid, topic_uuid, range_uuid) = (
        Uuid::from_u128(0x10),
        Uuid::from_u128(0x20),
        Uuid::from_u128(0x21),
    );
    let raise = |env: CommandEnvelope, feature_level: u32| MetadataCommand::SetFeatureLevel {
        env,
        feature_level,
    };
    let grant = |env: CommandEnvelope, epoch: u64| MetadataCommand::GrantRangeLease {
        env,
        topic_uuid,
        range_uuid,
        holder_node_uuid: node_uuid,
        // The grant before it is all that moved the range.
        expected_range_generation: epoch - 1,
    };
    let covered = |cluster: &Cluster| -> Vec<Vec<(u64, u64)>> {
        let chain = |node: &NodeHandle| {
            node.store.with_storage(|s| {
                s.state()
                    .range_transitions(topic_uuid, range_uuid, 0, usize::MAX)
                    .iter()
                    .map(|transition| (transition.epoch_from, transition.epoch_to))
                    .collect()
            })
        };
        cluster.nodes.values().map(chain).collect()
    };
    let folded_at = |current: u64| -> Vec<(u64, u64)> {
        let old = current - RETAINED_TRANSITION_EPOCHS;
        std::iter::once((0, old))
            .chain((old..current).map(|epoch| (epoch, epoch + 1)))
            .collect()
    };

    let mut cluster = Cluster::boot(seed).await;
    let env = cluster.envelope();
    cluster.write(register_cmd(env, node_uuid)).await;
    let env = cluster.envelope();
    cluster
        .write(MetadataCommand::CreateTopic {
            env,
            name: "events.v1".into(),
            topic_uuid,
            root_range_uuid: range_uuid,
        })
        .await;
    let env = cluster.envelope();
    cluster
        .write(raise(env, NODE_VERSION_REPORTS_FEATURE_LEVEL))
        .await;
    let env = cluster.envelope();
    cluster
        .write(MetadataCommand::ReportNodeVersion {
            env,
            node_uuid,
            release: "0.13.0".to_owned(),
            max_replica_protocol: 2,
            supported_feature_level: TRANSITION_FOLDING_FEATURE_LEVEL,
        })
        .await;
    let env = cluster.envelope();
    cluster
        .write(raise(env, TRANSITION_FOLDING_FEATURE_LEVEL - 1))
        .await;

    let mut epoch = RETAINED_TRANSITION_EPOCHS + 200;
    for taken in 1..epoch {
        let env = cluster.envelope();
        let written = cluster
            .leader()
            .raft
            .client_write(grant(env, taken))
            .await
            .unwrap_or_else(|e| panic!("grant {taken} (seed={seed:#x}): {e}"));
        assert_eq!(
            MetadataResponse::decode(&written.data).unwrap(),
            MetadataResponse::LeaseGranted {
                fencing_epoch: taken
            }
        );
    }
    let env = cluster.envelope();
    cluster.write(grant(env, epoch)).await;
    for chain in covered(&cluster) {
        assert_eq!(chain.len() as u64, epoch, "seed={seed:#x}");
    }

    // One follower is down when the level is raised.
    let leader = cluster.leader_id();
    let mut followers = [1u64, 2, 3].into_iter().filter(|id| *id != leader);
    let (behind, other) = (followers.next().unwrap(), followers.next().unwrap());
    let (sim, root) = cluster.take_and_shutdown(behind).await;
    let env = cluster.envelope();
    let raised = cluster
        .write(raise(env, TRANSITION_FOLDING_FEATURE_LEVEL))
        .await;
    assert_eq!(
        raised,
        MetadataResponse::Ack {
            generation: u64::from(TRANSITION_FOLDING_FEATURE_LEVEL)
        }
    );
    assert_eq!(covered(&cluster), vec![folded_at(epoch); 2]);
    epoch += 1;
    let env = cluster.envelope();
    cluster.write(grant(env, epoch)).await;
    cluster.restart_node(behind, sim, root).await;

    // The other is restarted on a log that holds the raise.
    epoch += 1;
    let env = cluster.envelope();
    cluster.write(grant(env, epoch)).await;
    let (sim, root) = cluster.take_and_shutdown(other).await;
    cluster.restart_node(other, sim, root).await;
    epoch += 1;
    let env = cluster.envelope();
    cluster.write(grant(env, epoch)).await;

    assert_eq!(covered(&cluster), vec![folded_at(epoch); 3]);
    cluster.assert_converged_snapshots();
}

/// A membership entry holds 1,024 learners. The group here has that many, as one
/// that an earlier release filled can have. A new one is refused, and a write
/// after it is applied.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_new_learner_is_refused_when_the_entry_is_full() {
    use vtop_meta::raft::{start_meta_node, MetaNodeTimers, PeerDirectory};
    use vtop_meta::transport::TransportError;
    use vtop_meta::AdminHandler;

    let sim = SimStorage::new();
    sim.create_dir_all(std::path::Path::new("/meta"));
    let node = start_meta_node(
        &sim.env(SEED),
        "/meta",
        CLUSTER,
        1,
        PeerDirectory::new(),
        None,
        MetaNodeTimers::default(),
    )
    .await
    .unwrap();
    let raft = node.consensus.raft();
    raft.initialize(BTreeSet::from([1])).await.unwrap();
    raft.wait(Some(Duration::from_secs(20)))
        .metrics(|m| m.current_leader == Some(1), "the only voter leads")
        .await
        .unwrap();
    let learners: BTreeMap<NodeId, EmptyNode> = (2..=1_025).map(|id| (id, EmptyNode {})).collect();
    raft.change_membership(openraft::ChangeMembers::AddNodes(learners), true)
        .await
        .expect("a membership entry holds 1,024 learners");

    let answer = tokio::time::timeout(
        Duration::from_secs(20),
        AdminHandler::add_learner(&*node.consensus, 1_026),
    )
    .await
    .expect("an answer");
    assert!(
        matches!(&answer, Err(TransportError::Refused(why)) if why.contains("1025 members")),
        "{answer:?}"
    );
    let env = CommandEnvelope {
        request_id: Uuid::from_u128(1),
        issued_at_ms: 1_750_000_000_000,
    };
    raft.client_write(register_cmd(env, Uuid::from_u128(0x42)))
        .await
        .expect("the leader still writes");
    raft.shutdown().await.unwrap();
}

/// The same group with three voters. A change that leaves one of them out and
/// keeps it as a learner is refused, and so is a new learner. No replica records
/// who asked for either. Without keeping the voter the change is made, and a
/// write after it is applied.
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn a_removed_voter_is_not_kept_when_the_entry_is_full() {
    use vtop_meta::transport::wire::{
        AdminAddLearnerRequest, AdminChangeMembershipRequest, AdminClusterChange,
    };
    use vtop_meta::{
        AdminHandler, OpenraftConsensus, TransportError, MEMBERSHIP_INTENT_FEATURE_LEVEL,
    };

    let mut cluster = Cluster::boot(SEED ^ 0x7034).await;
    let leader = cluster.leader_id();
    let raft = cluster.leader().raft.clone();
    let consensus = OpenraftConsensus::new(raft.clone())
        .with_store(cluster.leader().store.clone())
        .with_member_probe(this_build());
    raise_level(&mut cluster, &consensus, MEMBERSHIP_INTENT_FEATURE_LEVEL).await;
    let learners: BTreeMap<NodeId, EmptyNode> = (4..=1_027).map(|id| (id, EmptyNode {})).collect();
    raft.change_membership(openraft::ChangeMembers::AddNodes(learners), true)
        .await
        .expect("a membership entry holds 1,024 learners");
    let voters = vec![leader, leader % 3 + 1];
    let alice = operator("ops-alice");
    let before = log_end(cluster.leader());

    let keep = AdminClusterChange::ChangeMembership(AdminChangeMembershipRequest {
        voters: voters.clone(),
        retain_removed_as_learners: true,
    });
    let add = AdminClusterChange::AddLearner(AdminAddLearnerRequest { node_id: 1_028 });
    for (change, named) in [(keep, "1025 learners"), (add, "1027 members")] {
        let answer =
            AdminHandler::cluster_change_as(&consensus, change, Some(Uuid::new_v4()), &alice).await;
        let refused = answer.expect_err("the entry has no room").error;
        assert!(
            matches!(&refused, TransportError::Refused(why) if why.contains(named)),
            "{refused:?}"
        );
        assert_eq!(log_end(cluster.leader()), before, "{named}: an entry");
    }
    // The older request, without a request id, is judged too.
    let answer = AdminHandler::change_membership(&consensus, voters.clone(), true).await;
    assert!(
        matches!(&answer, Err(TransportError::Refused(why)) if why.contains("1025 learners")),
        "{answer:?}"
    );

    AdminHandler::cluster_change_as(
        &consensus,
        change_voters(&voters),
        Some(Uuid::new_v4()),
        &alice,
    )
    .await
    .expect("the removed voter leaves the group");
    let env = cluster.envelope();
    raft.client_write(register_cmd(env, Uuid::from_u128(0x42)))
        .await
        .expect("the leader still writes");
}

/// A leader whose newest snapshot is over the first mark takes no new group, and
/// over the second no new partition of a known one. A group that exists goes on
/// committing, and a refusal writes nothing.
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn a_large_state_takes_no_new_group_and_known_groups_go_on() {
    use vtop_meta::{Consensus, ConsensusError, MetadataError, OpenraftConsensus};

    const NO_MARK: u64 = u64::MAX;
    let seed = SEED ^ 0x736;
    let mut cluster = Cluster::boot(seed).await;
    let holder = Uuid::from_u128(0x10);
    let own = (Uuid::from_u128(0x20), Uuid::from_u128(0x21));
    let peers = (Uuid::from_u128(0x22), Uuid::from_u128(0x23));
    let env = cluster.envelope();
    cluster.write(register_cmd(env, holder)).await;
    for (name, (topic_uuid, root_range_uuid)) in [("own", own), ("peers", peers)] {
        let env = cluster.envelope();
        let made = cluster
            .write(MetadataCommand::CreateTopic {
                env,
                name: name.into(),
                topic_uuid,
                root_range_uuid,
            })
            .await;
        assert!(matches!(made, MetadataResponse::TopicCreated { .. }));
    }
    let expected_range_generation = cluster.leader().store.with_storage(|storage| {
        match storage.state().record(&MetaKey::Range {
            topic_uuid: own.0,
            range_uuid: own.1,
        }) {
            Some(MetaValue::Range(range)) => range.generation,
            other => panic!("no range seed={seed:#x}: {other:?}"),
        }
    });
    let env = cluster.envelope();
    let granted = cluster
        .write(MetadataCommand::AcquireRangeLease {
            env,
            topic_uuid: own.0,
            range_uuid: own.1,
            holder_node_uuid: holder,
            expected_range_generation,
            lease_duration_ms: 60_000,
        })
        .await;
    let MetadataResponse::LeaseGranted { fencing_epoch } = granted else {
        panic!("no lease seed={seed:#x}: {granted:?}");
    };

    // As a gateway asks: the group by its name, and the position on `range`.
    let ensure = |env, group: u128, range: (Uuid, Uuid)| {
        let group_uuid = Uuid::from_u128(group);
        MetadataCommand::EnsureGroupMemberCoordinated {
            env,
            name: format!("group-{group}"),
            group_uuid,
            member_uuid: Uuid::new_v5(&group_uuid, range.1.as_bytes()),
            topic_uuid: range.0,
            range_uuid: range.1,
            coordinator_topic_uuid: own.0,
            coordinator_range_uuid: own.1,
            holder_node_uuid: holder,
            fencing_epoch,
        }
    };
    let commit = |env, group: u128, range: (Uuid, Uuid), offset, expected| {
        let group_uuid = Uuid::from_u128(group);
        MetadataCommand::CommitGroupCursorCoordinated {
            env,
            group_uuid,
            member_uuid: Uuid::new_v5(&group_uuid, range.1.as_bytes()),
            topic_uuid: range.0,
            range_uuid: range.1,
            coordinator_topic_uuid: own.0,
            coordinator_range_uuid: own.1,
            topic_epoch: 1,
            range_generation: 0,
            segment_uuid: Uuid::nil(),
            segment_generation: 0,
            segment_root: [0; 32],
            record_offset: offset,
            record_index: 0,
            lineage_transition_id: None,
            expected_checkpoint_generation: expected,
            holder_node_uuid: holder,
            fencing_epoch,
        }
    };
    let leader = cluster.leader_id();
    let consensus = OpenraftConsensus::new(cluster.leader().raft.clone())
        .with_store(cluster.leader().store.clone());
    consensus.set_leader_clock(|| 1_750_000_000_000);
    // What the leader has written and holds.
    let written = |cluster: &Cluster| {
        let leader = cluster.leader();
        let log = leader.raft.metrics().borrow().last_log_index;
        let records = leader.store.with_storage(|s| s.state().record_count());
        (log, records)
    };
    let refused = |answer: Result<vtop_meta::CommitReceipt, ConsensusError>| match answer {
        Ok(receipt) => match receipt.response {
            MetadataResponse::Rejected(MetadataError::Limit(why)) => why,
            other => panic!("not refused seed={seed:#x}: {other:?}"),
        },
        Err(error) => panic!("not refused seed={seed:#x}: {error}"),
    };

    // No snapshot yet: nothing is large, whatever the marks say.
    consensus.set_group_marks(0, 0);
    let env = cluster.envelope();
    let first_ask = ensure(env, 1, own);
    let answer = consensus.propose(first_ask.clone()).await.unwrap();
    assert!(matches!(answer.response, MetadataResponse::Ack { .. }));
    let env = cluster.envelope();
    let answer = consensus.propose(commit(env, 1, own, 5, None)).await;
    let MetadataResponse::CursorCommitted {
        checkpoint_generation,
    } = answer.unwrap().response
    else {
        panic!("not committed seed={seed:#x}");
    };

    let follower = *cluster.nodes.keys().find(|id| **id != leader).unwrap();
    for id in [leader, follower] {
        let raft = &cluster.nodes[&id].raft;
        raft.trigger().snapshot().await.unwrap();
    }
    cluster
        .wait_until("both snapshots", |c| {
            [leader, follower].iter().all(|id| {
                let store = &c.nodes[id].store;
                store.with_storage(|s| s.snapshots().newest().is_some())
            })
        })
        .await;

    // Above the first mark: no new group, by either way of making one.
    consensus.set_group_marks(0, NO_MARK);
    let before = written(&cluster);
    let env = cluster.envelope();
    let why = refused(consensus.propose(ensure(env, 2, own)).await);
    assert!(why.contains("new consumer group"), "{why}");
    let create = MetadataCommand::CreateConsumerGroup {
        env: cluster.envelope(),
        name: "by-hand".into(),
        group_uuid: Uuid::from_u128(3),
    };
    refused(consensus.propose(create).await);
    assert_eq!(written(&cluster), before, "a refusal wrote something");

    // The group that exists: the same request again, the next position, and one
    // more partition.
    let again = consensus.propose(first_ask).await.unwrap();
    assert!(matches!(again.response, MetadataResponse::Ack { .. }));
    let env = cluster.envelope();
    let next = commit(env, 1, own, 6, Some(checkpoint_generation));
    let answer = consensus.propose(next).await.unwrap();
    let MetadataResponse::CursorCommitted {
        checkpoint_generation,
    } = answer.response
    else {
        panic!("not committed seed={seed:#x}: {answer:?}");
    };
    let env = cluster.envelope();
    let answer = consensus.propose(ensure(env, 1, peers)).await.unwrap();
    assert!(matches!(answer.response, MetadataResponse::Ack { .. }));

    // Above the second: no first position, no further member. What exists is
    // still replaced.
    consensus.set_group_marks(0, 0);
    let before = written(&cluster);
    let env = cluster.envelope();
    let why = refused(consensus.propose(commit(env, 1, peers, 1, None)).await);
    assert!(why.contains("new partition of a consumer group"), "{why}");
    let join = MetadataCommand::JoinConsumerGroup {
        env: cluster.envelope(),
        group_uuid: Uuid::from_u128(1),
        member_uuid: Uuid::from_u128(0x99),
        expected_group_generation: 2,
    };
    refused(consensus.propose(join).await);
    // Nor another member where a position is stored: it did not store that.
    let env = cluster.envelope();
    let mut another = ensure(env, 1, own);
    if let MetadataCommand::EnsureGroupMemberCoordinated { member_uuid, .. } = &mut another {
        *member_uuid = Uuid::from_u128(0x99);
    }
    refused(consensus.propose(another).await);
    assert_eq!(written(&cluster), before, "a refusal wrote something");
    let env = cluster.envelope();
    let next = commit(env, 1, own, 7, Some(checkpoint_generation));
    let answer = consensus.propose(next).await.unwrap();
    assert!(matches!(
        answer.response,
        MetadataResponse::CursorCommitted { .. }
    ));
    let size = consensus.state_size().unwrap();
    assert_eq!((size.groups_refused, size.positions_refused), (2, 3));

    // Also when the member behind a stored position left: it comes back.
    let (group_uuid, member_uuid) = {
        let group_uuid = Uuid::from_u128(1);
        (group_uuid, Uuid::new_v5(&group_uuid, own.1.as_bytes()))
    };
    let member = MetaKey::GroupMember {
        group_uuid,
        member_uuid,
    };
    let generation =
        cluster
            .leader()
            .store
            .with_storage(|storage| match storage.state().record(&member) {
                Some(MetaValue::GroupMember(member)) => member.generation,
                other => panic!("no member seed={seed:#x}: {other:?}"),
            });
    let leave = MetadataCommand::LeaveConsumerGroup {
        env: cluster.envelope(),
        group_uuid,
        member_uuid,
        expected_member_generation: generation,
    };
    let answer = consensus.propose(leave).await.unwrap();
    assert!(matches!(answer.response, MetadataResponse::Ack { .. }));
    let env = cluster.envelope();
    let answer = consensus.propose(ensure(env, 1, own)).await.unwrap();
    assert!(
        matches!(answer.response, MetadataResponse::Ack { .. }),
        "{answer:?}"
    );

    // A follower sends the caller to the leader, and counts nothing.
    let on_follower = OpenraftConsensus::new(cluster.nodes[&follower].raft.clone())
        .with_store(cluster.nodes[&follower].store.clone());
    on_follower.set_group_marks(0, 0);
    let env = cluster.envelope();
    assert!(matches!(
        on_follower.propose(ensure(env, 4, own)).await,
        Err(ConsensusError::NotLeader { .. })
    ));
    assert_eq!(on_follower.state_size().unwrap().groups_refused, 0);
}

/// A command that would add a member to a group nobody made.
fn join_unknown_group(env: CommandEnvelope) -> MetadataCommand {
    MetadataCommand::JoinConsumerGroup {
        env,
        group_uuid: Uuid::from_u128(1),
        member_uuid: Uuid::from_u128(2),
        expected_group_generation: 0,
    }
}

/// Have node `id` write a snapshot, and wait until its Raft core is done with
/// it: the core uses the store once more, for the log that is covered now.
async fn snapshot_on(cluster: &mut Cluster, id: NodeId) {
    let env = cluster.envelope();
    cluster
        .write(register_cmd(env, Uuid::from_u128(0x10)))
        .await;
    cluster.nodes[&id].raft.trigger().snapshot().await.unwrap();
    cluster
        .wait_until("the snapshot", |c| {
            c.nodes[&id].raft.metrics().borrow().snapshot.is_some()
        })
        .await;
}

/// A snapshot holds the storage lock while the state is encoded, and an install
/// for all of its work. A group command does not wait for it below the marks,
/// and above them it waits without keeping a thread of the runtime. On a
/// follower, whose answer needs nothing else from the store.
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn a_group_command_holds_no_thread_while_a_snapshot_is_written() {
    use std::sync::mpsc;
    use vtop_meta::{Consensus, ConsensusError, OpenraftConsensus};

    let seed = SEED ^ 0x7361;
    let mut cluster = Cluster::boot(seed).await;
    let leader = cluster.leader_id();
    let follower = *cluster.nodes.keys().find(|id| **id != leader).unwrap();
    snapshot_on(&mut cluster, follower).await;
    let node = &cluster.nodes[&follower];
    let consensus = OpenraftConsensus::new(node.raft.clone()).with_store(node.store.clone());

    // Holds the lock as a snapshot does, until told, or for ten seconds. Then
    // it says so: somebody waited for it.
    let store = node.store.clone();
    let (held, holds) = mpsc::channel();
    let (finish, finished) = mpsc::channel::<()>();
    let writer = std::thread::spawn(move || {
        store.with_storage(|_| {
            held.send(()).unwrap();
            finished.recv_timeout(Duration::from_secs(10)).is_ok()
        })
    });
    holds.recv().unwrap();

    let command = join_unknown_group(cluster.envelope());
    let below = consensus.propose(command.clone()).await;
    assert!(
        matches!(below, Err(ConsensusError::NotLeader { .. })),
        "{below:?}"
    );
    consensus.set_group_marks(0, 0);
    let above = consensus.propose(command);
    tokio::pin!(above);
    let waits = tokio::time::timeout(Duration::from_secs(1), &mut above).await;
    assert!(waits.is_err(), "judged without the state: {waits:?}");
    let _ = finish.send(());
    assert!(writer.join().unwrap(), "a thread waited for the lock");
    let above = above.await;
    assert!(
        matches!(above, Err(ConsensusError::NotLeader { .. })),
        "{above:?}"
    );
}

/// The wait for the state has an end: then the caller is told to try again, and
/// not that the group is refused.
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn a_group_command_does_not_wait_for_the_state_without_end() {
    use std::sync::mpsc;
    use vtop_meta::{Consensus, ConsensusError, OpenraftConsensus};

    let seed = SEED ^ 0x7363;
    let mut cluster = Cluster::boot(seed).await;
    let leader = cluster.leader_id();
    snapshot_on(&mut cluster, leader).await;
    // Until then the leader reads its log for the others, and needs the lock.
    cluster
        .wait_until("every node has it all", |c| {
            let last = c.nodes[&leader].raft.metrics().borrow().last_log_index;
            c.nodes.values().all(|node| {
                let applied = node.raft.metrics().borrow().last_applied;
                applied.map(|id| id.index) == last
            })
        })
        .await;
    let node = &cluster.nodes[&leader];
    let consensus = OpenraftConsensus::new(node.raft.clone()).with_store(node.store.clone());
    consensus.set_group_marks(0, 0);

    // Holds the lock until told, or for ten seconds of real time.
    let store = node.store.clone();
    let (held, holds) = mpsc::channel();
    let (finish, finished) = mpsc::channel::<()>();
    let writer = std::thread::spawn(move || {
        store.with_storage(|_| {
            held.send(()).unwrap();
            finished.recv_timeout(Duration::from_secs(10)).is_ok()
        })
    });
    holds.recv().unwrap();

    let command = join_unknown_group(cluster.envelope());
    let answer = tokio::time::timeout(Duration::from_secs(30), consensus.propose(command)).await;
    let _ = finish.send(());
    assert!(writer.join().unwrap(), "a thread waited for the lock");
    match answer {
        Ok(Err(ConsensusError::Refused(why))) => assert!(why.contains("Try again"), "{why}"),
        other => panic!("not told to try again seed={seed:#x}: {other:?}"),
    }
    assert_eq!(consensus.state_size().unwrap().positions_refused, 0);
}

/// A leader that does not reach the others may have been replaced, and the group
/// may exist by now. It says "try again" as well.
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn a_leader_that_is_cut_off_refuses_no_group_for_good() {
    use vtop_meta::{Consensus, ConsensusError, MetadataError, OpenraftConsensus};

    let seed = SEED ^ 0x7364;
    let mut cluster = Cluster::boot(seed).await;
    let leader = cluster.leader_id();
    snapshot_on(&mut cluster, leader).await;
    let command = MetadataCommand::CreateConsumerGroup {
        env: cluster.envelope(),
        name: "new".into(),
        group_uuid: Uuid::from_u128(1),
    };
    let node = &cluster.nodes[&leader];
    let consensus = OpenraftConsensus::new(node.raft.clone()).with_store(node.store.clone());
    consensus.set_group_marks(0, 0);

    cluster.router.isolate(leader);
    match consensus.propose(command.clone()).await {
        Err(ConsensusError::Refused(why)) => assert!(why.contains("Try again"), "{why}"),
        other => panic!("not to be tried again seed={seed:#x}: {other:?}"),
    }
    assert_eq!(consensus.state_size().unwrap().groups_refused, 0);

    cluster.router.heal(leader);
    let answer = consensus.propose(command).await.unwrap();
    assert!(
        matches!(
            answer.response,
            MetadataResponse::Rejected(MetadataError::Limit(_))
        ),
        "{answer:?}"
    );
    assert_eq!(consensus.state_size().unwrap().groups_refused, 1);
}

/// What a backup file holds, and the state in it as a voter would read it.
fn backed_up(
    node: &NodeHandle,
    path: &str,
) -> (vtop_meta::storage::backup::BackupContents, MetaStorage) {
    let env = node.sim.env(0);
    let held = vtop_meta::storage::backup::read_backup(&env, std::path::Path::new(path))
        .unwrap_or_else(|e| panic!("{path}: {e}"));
    let dir = std::path::Path::new("/as-a-voter-reads-it");
    node.sim.create_dir_all(dir);
    vtop_meta::MetaSnapshots::open_in(&env, dir, CLUSTER)
        .unwrap()
        .install(&env.storage.read(std::path::Path::new(path)).unwrap())
        .unwrap();
    (held, MetaStorage::open_in(&env, dir, CLUSTER).unwrap())
}

/// Node `id`, with a directory for backups.
fn with_backups(node: &NodeHandle, dir: &str) -> vtop_meta::OpenraftConsensus {
    let consensus =
        vtop_meta::OpenraftConsensus::new(node.raft.clone()).with_store(node.store.clone());
    node.sim.create_dir_all(std::path::Path::new(dir));
    consensus.set_backup_dir(vtop_meta::storage::backup::BackupDir {
        path: dir.into(),
        max_files: 16,
    });
    consensus
}

/// The node that leads writes the backup, with everything in it that was
/// acknowledged before. Every other node names the leader, also one that has a
/// directory, and one that has none.
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn a_backup_is_written_by_the_leader_and_holds_what_was_acknowledged() {
    use vtop_meta::{AdminHandler, OpenraftConsensus, TransportError};

    let seed = SEED ^ 0xbac1;
    let mut cluster = Cluster::boot(seed).await;
    for number in 1..=3u128 {
        let command = MetadataCommand::CreateTopic {
            env: cluster.envelope(),
            name: format!("topic-{number}"),
            topic_uuid: Uuid::from_u128(0x100 + number),
            root_range_uuid: Uuid::from_u128(0x200 + number),
        };
        cluster.write(command).await;
    }
    let leader = cluster.leader_id();
    for (id, node) in &cluster.nodes {
        let bare = OpenraftConsensus::new(node.raft.clone()).with_store(node.store.clone());
        let answer = bare.backup().await;
        if *id == leader {
            match answer {
                Err(TransportError::Refused(why)) => {
                    assert!(why.contains("backup_dir"), "{why}");
                }
                other => panic!("no directory is configured (seed={seed:#x}): {other:?}"),
            }
            continue;
        }
        for answer in [answer, with_backups(node, "/backup").backup().await] {
            match answer {
                Err(TransportError::NotLeader { leader: named, .. }) => {
                    assert_eq!(named, Some(MetaNodeId(leader)), "node {id}");
                }
                other => panic!("node {id} does not lead (seed={seed:#x}): {other:?}"),
            }
        }
        let env = node.sim.env(0);
        let files = env.storage.read_dir(std::path::Path::new("/backup"));
        assert!(files.unwrap().is_empty(), "node {id} wrote a file");
    }

    let node = &cluster.nodes[&leader];
    let done = with_backups(node, "/backup").backup().await.unwrap();
    assert_eq!(done.node_id, MetaNodeId(leader));
    assert!(
        done.path.starts_with("/backup/meta-backup-"),
        "{}",
        done.path
    );
    let (held, read) = backed_up(node, &done.path);
    assert_eq!(held.last_index, done.last_index);
    node.store.with_storage(|storage| {
        assert_eq!(held.last_index, storage.last_applied());
        assert_eq!(
            read.state().encode_snapshot().unwrap(),
            storage.state().encode_snapshot().unwrap(),
            "another state (seed={seed:#x})"
        );
    });
    assert_eq!(held.cluster_id, CLUSTER);
    assert_eq!(held.blake3, done.blake3);
    for number in 1..=3u128 {
        let topic_uuid = Uuid::from_u128(0x100 + number);
        assert!(
            read.state()
                .record(&MetaKey::Topic { topic_uuid })
                .is_some(),
            "topic {number}"
        );
    }
    assert_eq!((held.summary.ranges, done.ranges), (3, 3));
    assert_eq!(held.membership.voters, [1, 2, 3].map(MetaNodeId));
}

/// A change of the voters has two steps, and until the second one is done the old
/// voters count too. A backup in between says so: who reads it must know that
/// this group needed a majority of both.
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn a_backup_in_the_middle_of_a_membership_change_has_both_sets_of_voters() {
    use vtop_meta::AdminHandler;

    let seed = SEED ^ 0xbac3;
    let cluster = Cluster::boot(seed).await;
    let leader = cluster.leader_id();
    let node = &cluster.nodes[&leader];
    let gone = leader % 3 + 1;
    let stay: BTreeSet<NodeId> = (1..=3).filter(|id| *id != gone).collect();
    let in_between = async {
        while node
            .store
            .with_storage(|storage| storage.membership().joint_outgoing.is_none())
        {
            tokio::task::yield_now().await;
        }
    };
    // Whoever asked for the change is gone before the second step.
    let first_step = async {
        tokio::select! {
            biased;
            () = in_between => {}
            done = node.raft.change_membership(stay.clone(), false) => {
                panic!("it was not seen in between (seed={seed:#x}): {done:?}")
            }
        }
    };
    settled("the first step", &node.raft, first_step).await;

    let consensus = with_backups(node, "/backup");
    let done = settled("the backup", &node.raft, consensus.backup())
        .await
        .unwrap();
    let (held, read) = backed_up(node, &done.path);
    let stay: Vec<_> = stay.into_iter().map(MetaNodeId).collect();
    assert_eq!(held.membership.voters, stay);
    assert_eq!(
        held.membership.joint_outgoing,
        Some([1, 2, 3].map(MetaNodeId).to_vec())
    );
    assert_eq!(read.membership(), &held.membership);
}

/// A leader that was cut off may have been replaced. It does not call what it
/// has the state of now, and writes nothing.
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn a_leader_that_is_cut_off_writes_no_backup() {
    use vtop_meta::{AdminHandler, TransportError};

    let seed = SEED ^ 0xbac2;
    let cluster = Cluster::boot(seed).await;
    let leader = cluster.leader_id();
    let node = &cluster.nodes[&leader];
    let consensus = with_backups(node, "/backup");
    cluster.router.isolate(leader);
    assert_eq!(cluster.state_of(leader), ServerState::Leader);
    match settled("the backup", &node.raft, consensus.backup()).await {
        Err(TransportError::Refused(why)) => {
            assert!(why.contains("no backup was written"), "{why}");
        }
        other => panic!("a backup without a majority (seed={seed:#x}): {other:?}"),
    }
    let env = node.sim.env(0);
    let files = env.storage.read_dir(std::path::Path::new("/backup"));
    assert!(files.unwrap().is_empty());

    cluster.router.heal(leader);
    consensus.backup().await.unwrap();
}

/// A leader that has not applied the entries of the term before cannot tell a
/// new group from one that is in them. It says "try again" instead of an answer
/// that is final for the client.
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn a_leader_behind_its_log_refuses_no_group_for_good() {
    use vtop_meta::{Consensus, ConsensusError, MetadataError, OpenraftConsensus};

    let seed = SEED ^ 0x7362;
    let mut cluster = Cluster::boot(seed).await;
    let old_leader = cluster.leader_id();
    let new_leader = *cluster.nodes.keys().find(|id| **id != old_leader).unwrap();
    snapshot_on(&mut cluster, new_leader).await;
    let node = &cluster.nodes[&new_leader];
    let consensus = OpenraftConsensus::new(node.raft.clone()).with_store(node.store.clone());
    consensus.set_group_marks(0, 0);

    // It wins, and no append of its own arrives anywhere: it commits nothing.
    cluster.router.isolate(old_leader);
    cluster.router.mute_appends_from(new_leader);
    // Past the lease the other survivor still grants the old leader.
    tokio::time::advance(Duration::from_millis(20_001)).await;
    node.raft.trigger().elect().await.unwrap();
    cluster
        .wait_until("the survivor leads", |c| {
            c.nodes[&new_leader].raft.metrics().borrow().state == ServerState::Leader
        })
        .await;
    let command = MetadataCommand::CreateConsumerGroup {
        env: CommandEnvelope {
            request_id: Uuid::from_u128(0x7362),
            issued_at_ms: 1_750_000_000_000,
        },
        name: "new".into(),
        group_uuid: Uuid::from_u128(1),
    };
    match consensus.propose(command.clone()).await {
        Err(ConsensusError::Refused(why)) => {
            assert!(why.contains("Try again"), "{why}");
            // It says so by itself, without asking the others first.
            assert!(why.contains("has not applied the log"), "{why}");
        }
        other => panic!("not to be tried again seed={seed:#x}: {other:?}"),
    }
    assert_eq!(consensus.state_size().unwrap().groups_refused, 0);

    // The other survivor hears it, and its first entry is applied.
    cluster.router.unmute_appends_from(new_leader);
    let raft = &cluster.nodes[&new_leader].raft;
    for turn in 0.. {
        let metrics = raft.metrics().borrow().clone();
        if metrics.last_applied.map(|id| id.leader_id.term) == Some(metrics.current_term) {
            break;
        }
        assert!(
            turn < 10_000,
            "its first entry is not applied seed={seed:#x}"
        );
        if turn % 100 == 0 {
            let _ = raft.trigger().heartbeat().await;
        }
        tokio::time::advance(Duration::from_millis(1)).await;
        tokio::task::yield_now().await;
    }
    let answer = consensus.propose(command).await.unwrap();
    assert!(
        matches!(
            answer.response,
            MetadataResponse::Rejected(MetadataError::Limit(_))
        ),
        "{answer:?}"
    );
}
