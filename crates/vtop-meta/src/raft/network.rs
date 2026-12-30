//! Openraft network adapter over the VTPM mTLS peer transport.
//!
//! Converts openraft RPC types ↔ VTOP peer wire messages field-by-field, then
//! exchanges them over short-lived mTLS connections. Peer addresses come from
//! an explicit directory because [`openraft::EmptyNode`] carries no address.
//!
//! The directory holds the NAME a peer was configured under, not only the
//! address that name resolved to. A `SocketAddr` is where a peer was the one
//! time anybody looked; under an orchestrator that rebuilds a member with a
//! new address — which is every orchestrator — that snapshot is wrong from the
//! first replacement onward, and a directory written once at startup never
//! finds out. So a failed RPC re-resolves the name (#367).
//!
//! The cost of NOT doing that is not a slow peer, it is a permanently
//! disrupted group. The break is one-way — the returning member resolved its
//! neighbours after they existed, so it can reach them and they cannot reach
//! it — and openraft 0.9 implements no pre-vote, so the isolated member burns
//! a real term on every election timeout while the leader-lease check keeps
//! the healthy majority from ever adopting those terms. The group stays up
//! and the member stays out, indefinitely, until something restarts it.

#![allow(clippy::result_large_err)]

use crate::keys::MetaNodeId;
use crate::raft::convert::{
    entry_to_meta, hard_state_to_vote, membership_to_meta, meta_to_entry, meta_to_membership,
    not_after, to_meta_index, to_raft_index, vote_to_hard_state,
};
use crate::raft::snapshot_receiver::{self, check_snapshot, may_send, SnapshotReceiver};
use crate::raft::store::MetaRaftStore;
use crate::raft::type_config::{MetaRaftTypeConfig, NodeId};
use crate::raft::vote_guard::{judge_append_answer, judge_committed, judge_entries, VoteGuard};
use crate::storage::hardstate::HardState;
use crate::storage::snapshot::last_snapshot_index;
use crate::transport::peer::{PeerClient, PeerRpcHandler};
use crate::transport::tls::TlsMaterial;
use crate::transport::wire::{
    PeerAppendRequest, PeerAppendResponse, PeerInstallRequest, PeerInstallResponse,
    PeerVoteRequest, PeerVoteResponse, TransportError, TransportResult, WireLogId,
};
use crate::transport::PeerRefusal;
use async_trait::async_trait;
use openraft::error::{RPCError, RaftError, Timeout, Unreachable};
use openraft::network::{Backoff, RPCOption, RPCTypes, RaftNetwork, RaftNetworkFactory};
use openraft::raft::{
    AppendEntriesRequest, AppendEntriesResponse, InstallSnapshotRequest, InstallSnapshotResponse,
    VoteRequest, VoteResponse,
};
use openraft::{EmptyNode, LogId, Raft, Snapshot, SnapshotMeta, StoredMembership, Vote};
use std::collections::BTreeMap;
use std::io::{self, Cursor};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;
use tokio::sync::Semaphore;
use uuid::Uuid;

type MemRaft = Raft<MetaRaftTypeConfig>;

/// How often one peer's name may be re-resolved.
///
/// Replication heartbeats fire every `heartbeat_interval` (60 ms by default),
/// and a peer that is genuinely down fails every one of them. Re-resolving on
/// each would put a name lookup on that same cadence for no benefit, so the
/// floor is a fraction of the shortest election timeout (300 ms): a peer that
/// really did move is found well inside one election, and a peer that is
/// simply down is asked about five times a second rather than seventeen.
const RERESOLVE_INTERVAL: std::time::Duration = std::time::Duration::from_millis(200);

/// How long one name lookup may take before it is abandoned.
///
/// A resolver that stalls must not become a stall in the RPC that asked
/// (review): replication's hard deadline is the heartbeat interval, 60 ms, and
/// this runs on its failure path. Generous next to that and still finite —
/// the point is that it ends, not that it is fast.
const RESOLVE_TIMEOUT: std::time::Duration = std::time::Duration::from_millis(500);

/// How long replication to a peer pauses after the peer could not be reached
/// (refused, reset, a failed handshake), when the node does not set it.
///
/// openraft's own default is 500 ms, and nothing is sent to the peer during
/// it. Add the failed exchange's 60 ms deadline and up to one 90 ms tick
/// before the next heartbeat leaves, and the follower hears nothing for up to
/// 650 ms, past the longest election timeout it can have drawn (300 to
/// 600 ms), so a single transient failure on one heartbeat made the follower
/// campaign and, with no pre-vote in openraft 0.9, depose a healthy leader:
/// the "knows of no leader" and "0 simultaneous leaders" failures of the
/// chaos campaign (run 48055993244, scenario 07).
/// A node sets this to its heartbeat interval (see `start_meta_node`); this
/// default is the default heartbeat interval.
pub const DEFAULT_UNREACHABLE_BACKOFF: std::time::Duration = std::time::Duration::from_millis(60);

/// How long the leader waits for a member to install a snapshot, which is what
/// the answer to the last piece says.
///
/// openraft's default is 200 ms. A member that took longer finished its install,
/// but the leader did not hear of it: it sent the whole snapshot again, and once
/// more after that if it had taken a new one meanwhile. An install writes the
/// file once, and reads, hashes and decodes it several times. For the largest
/// snapshot (512 MiB) that is estimated, not measured, at 10 to 35 seconds on a
/// disk of 125 MB/s.
pub(crate) const SNAPSHOT_INSTALL_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(60);

/// How long one piece that is not the last may take, 3 MiB and a new connection.
///
/// With openraft's 200 ms a link below about 15 MiB/s could not carry one, so a
/// member behind it never got a snapshot of more than one piece. The member
/// closes a connection whose first request takes longer than this.
const SNAPSHOT_PIECE_TIMEOUT: std::time::Duration =
    crate::transport::limit::DEFAULT_HANDSHAKE_DEADLINE;

/// How long to wait for the answer to one snapshot request.
///
/// openraft ends a request after `hard_ttl` too. For the last piece its limit
/// has to be the one that ends it: then it starts a new transfer. A timeout
/// reported from here makes it send the same piece again, up to five times in
/// all, to a member that no longer has the pieces before it.
fn snapshot_deadline(last: bool, hard_ttl: std::time::Duration) -> std::time::Duration {
    if last {
        hard_ttl + std::time::Duration::from_secs(1)
    } else {
        hard_ttl.min(SNAPSHOT_PIECE_TIMEOUT)
    }
}

/// Peer address directory keyed by Raft node id.
#[derive(Clone, Debug, Default)]
pub struct PeerDirectory {
    peers: Arc<Mutex<BTreeMap<NodeId, Peer>>>,
}

/// Clears a peer's in-flight lookup flag however the lookup ends.
///
/// Same reasoning as the admin client's: the flag is set before an await, and
/// a dropped future would otherwise leave it set forever, excluding the peer
/// from re-resolution for the life of the process. These lookups are spawned
/// rather than awaited in-line today, so cancellation is unlikely — but
/// "unlikely" is not the property to rely on for a flag whose stuck state is
/// permanent, and having this on one plane and not the other is the shape of
/// mistake that produced the race itself (review).
struct ResolvingGuard {
    peers: Arc<Mutex<BTreeMap<NodeId, Peer>>>,
    id: NodeId,
}

impl Drop for ResolvingGuard {
    fn drop(&mut self) {
        if let Ok(mut peers) = self.peers.lock() {
            if let Some(peer) = peers.get_mut(&self.id) {
                peer.resolving = false;
            }
        }
    }
}

/// One directory entry: where a peer is, and how to find out again.
#[derive(Clone, Debug)]
struct Peer {
    /// The `host:port` this peer was configured under, when it was a name
    /// rather than a literal address. `None` for peers inserted as an
    /// already-resolved address — a test harness, or a static deployment —
    /// which are therefore never re-resolved, because there is nothing to
    /// re-resolve them from.
    host: Option<String>,
    server_name: String,
    /// Where the peer was, last time anybody looked. `None` when the name has
    /// never resolved: a member configured before its pod exists is not a
    /// configuration error, it is a peer that is not there YET, and a node
    /// that refuses to start over one cannot be part of a group that starts
    /// together (#367).
    addr: Option<SocketAddr>,
    resolved_at: Option<std::time::Instant>,
    /// A lookup for this peer is running right now.
    ///
    /// The throttle alone does not bound concurrency: it is 200 ms and a
    /// lookup may take up to `RESOLVE_TIMEOUT`, so a second call can start
    /// while the first is still out — and if the name changed between them,
    /// the SLOWER one lands last and overwrites the newer answer (review).
    /// One at a time removes the race rather than ordering it.
    resolving: bool,
}

#[derive(Clone, Debug)]
pub struct PeerEndpoint {
    pub addr: SocketAddr,
    /// rustls server name (SNI / cert name check), usually `localhost` in tests.
    pub server_name: String,
}

impl PeerDirectory {
    pub fn new() -> Self {
        Self::default()
    }

    /// Insert a peer at a known address, with no name to re-resolve from.
    pub fn insert(&self, id: NodeId, endpoint: PeerEndpoint) {
        self.peers.lock().expect("peer directory").insert(
            id,
            Peer {
                host: None,
                server_name: endpoint.server_name,
                addr: Some(endpoint.addr),
                resolved_at: None,
                resolving: false,
            },
        );
    }

    /// Insert a peer by NAME, to be resolved now and again whenever an RPC to
    /// it fails.
    ///
    /// Resolution failure here is not an error. The name of a member that has
    /// not been created yet does not resolve, and every member of a group that
    /// boots together is in that position for some of its neighbours; the peer
    /// simply reads as unreachable until the name answers.
    pub async fn insert_by_name(&self, id: NodeId, host: String, server_name: String) {
        self.peers.lock().expect("peer directory").insert(
            id,
            Peer {
                host: Some(host),
                server_name,
                addr: None,
                resolved_at: None,
                resolving: false,
            },
        );
        self.re_resolve(id).await;
    }

    pub fn get(&self, id: NodeId) -> Option<PeerEndpoint> {
        let peers = self.peers.lock().expect("peer directory");
        let peer = peers.get(&id)?;
        Some(PeerEndpoint {
            addr: peer.addr?,
            server_name: peer.server_name.clone(),
        })
    }

    /// Look this peer's name up again, throttled by [`RERESOLVE_INTERVAL`].
    ///
    /// Called after a failed RPC, never on the success path: the address that
    /// just worked does not need checking, and this must not sit on the
    /// heartbeat path.
    pub async fn re_resolve(&self, id: NodeId) {
        // The lock is taken twice on purpose and is never held across the
        // lookup: a name that does not answer takes as long as the resolver
        // takes, and every other peer's RPCs would queue behind it.
        //
        // THE STAMP IS CLAIMED BEFORE THE AWAIT, not written after it
        // (review). Replication drives one of these per failing RPC and they
        // run concurrently, so a throttle that only takes effect once a lookup
        // RETURNS is no throttle at all against exactly the case it is for: a
        // resolver that has stopped answering, where every caller would start
        // its own query and none would finish.
        let host = {
            let mut peers = self.peers.lock().expect("peer directory");
            let Some(peer) = peers.get_mut(&id) else {
                return;
            };
            // Nothing to re-resolve from: this peer was given as a literal
            // address, which is exactly as current as it ever was.
            let Some(host) = peer.host.clone() else {
                return;
            };
            if peer.resolving
                || peer
                    .resolved_at
                    .is_some_and(|at| at.elapsed() < RERESOLVE_INTERVAL)
            {
                return;
            }
            peer.resolved_at = Some(std::time::Instant::now());
            peer.resolving = true;
            host
        };
        // Armed BEFORE the await that can be cancelled.
        let _resolving = ResolvingGuard {
            peers: Arc::clone(&self.peers),
            id,
        };
        // BOUNDED, because a resolver can stall and this is on the path of an
        // RPC that has its own hard deadline — 60 ms for replication (review).
        // A lookup that outlives the bound is abandoned, not waited for; the
        // next failure will ask again.
        let resolved = match tokio::time::timeout(RESOLVE_TIMEOUT, tokio::net::lookup_host(&host))
            .await
        {
            Ok(Ok(mut addrs)) => addrs.next(),
            Ok(Err(error)) => {
                // SAID, because a misspelt peer and a transient DNS race look
                // identical from the outside and only one of them is worth
                // paging someone about (review).
                crate::stderr_line!("could not resolve metadata peer {id} at {host:?}: {error}");
                None
            }
            Err(_) => {
                crate::stderr_line!(
                    "resolving metadata peer {id} at {host:?} exceeded {RESOLVE_TIMEOUT:?}"
                );
                None
            }
        };
        let mut peers = self.peers.lock().expect("peer directory");
        let Some(peer) = peers.get_mut(&id) else {
            return;
        };
        // A lookup that failed leaves the last known address standing. It may
        // still be right — a resolver hiccup is not evidence a peer moved —
        // and replacing it with nothing would turn a transient DNS failure
        // into an unreachable member.
        if let Some(addr) = resolved {
            peer.addr = Some(addr);
        }
    }
}

/// Factory that builds one [`TlsRaftNetwork`] client per target.
pub struct TlsRaftNetworkFactory {
    directory: PeerDirectory,
    /// Template material; each client clones trust roots + presents this
    /// identity. `None` is a PLAINTEXT peer plane (#294): clients dial
    /// without TLS, and the peer server on every member must be plaintext
    /// too — a plane is one transport in both directions.
    material: Option<Arc<TlsMaterialOwned>>,
    source: NodeId,
    /// Pause after an `Unreachable` peer before replication tries it again.
    unreachable_backoff: std::time::Duration,
    /// What the votes in the answers are measured against.
    votes: Arc<VoteGuard>,
    /// What this node receives, for [`snapshot_receiver::free_old`].
    snapshots: Arc<Mutex<SnapshotReceiver>>,
}

/// Cloneable TLS material (rustls private keys use `clone_key`).
struct TlsMaterialOwned {
    certificate_chain: Vec<rustls::pki_types::CertificateDer<'static>>,
    private_key: rustls::pki_types::PrivateKeyDer<'static>,
    trust_roots: rustls::RootCertStore,
}

impl TlsMaterialOwned {
    fn from_material(material: TlsMaterial) -> Self {
        Self {
            certificate_chain: material.certificate_chain,
            private_key: material.private_key,
            trust_roots: material.trust_roots,
        }
    }

    fn to_material(&self) -> TlsMaterial {
        TlsMaterial {
            certificate_chain: self.certificate_chain.clone(),
            private_key: self.private_key.clone_key(),
            trust_roots: self.trust_roots.clone(),
        }
    }
}

impl TlsRaftNetworkFactory {
    /// The votes in the answers are measured against the one `store` has saved.
    pub fn new(
        source: NodeId,
        directory: PeerDirectory,
        material: Option<TlsMaterial>,
        store: &MetaRaftStore,
    ) -> Self {
        Self {
            directory,
            material: material.map(|material| Arc::new(TlsMaterialOwned::from_material(material))),
            source,
            unreachable_backoff: DEFAULT_UNREACHABLE_BACKOFF,
            votes: Arc::clone(&store.votes),
            snapshots: Arc::clone(&store.snapshots),
        }
    }

    /// Pause replication to an unreachable peer for `backoff` before trying
    /// it again, instead of [`DEFAULT_UNREACHABLE_BACKOFF`].
    ///
    /// Keep it well below the election timeout: a follower hears nothing
    /// from the leader for the failed RPC's deadline plus this pause plus up
    /// to one tick, and if that passes its election timeout it campaigns.
    pub fn with_unreachable_backoff(mut self, backoff: std::time::Duration) -> Self {
        self.unreachable_backoff = backoff;
        self
    }
}

impl TlsRaftNetworkFactory {
    /// How this node asks the other metadata members what they run (#706):
    /// over the same peer plane, with the same identity and directory, as
    /// its Raft RPCs.
    pub fn member_probe(&self) -> Arc<dyn crate::raft::consensus::MemberVersionProbe> {
        Arc::new(PeerMemberProbe {
            directory: self.directory.clone(),
            material: self.material.clone(),
            source: self.source,
        })
    }
}

/// [`crate::raft::consensus::MemberVersionProbe`] over the peer plane.
struct PeerMemberProbe {
    directory: PeerDirectory,
    material: Option<Arc<TlsMaterialOwned>>,
    source: NodeId,
}

#[async_trait]
impl crate::raft::consensus::MemberVersionProbe for PeerMemberProbe {
    async fn ask(&self, member: MetaNodeId) -> crate::versions::MemberVersion {
        use crate::transport::peer::VersionAskError;
        use crate::transport::wire::PeerVersionRequest;
        use crate::versions::MemberVersion;
        let Some(endpoint) = self.directory.get(member.0) else {
            // A name that has not resolved yet: look again for next time,
            // and say so now.
            let directory = self.directory.clone();
            tokio::spawn(async move { directory.re_resolve(member.0).await });
            return MemberVersion::Unreachable("no peer address in the directory".to_owned());
        };
        let client = match &self.material {
            Some(material) => {
                match PeerClient::new(material.to_material(), endpoint.server_name, member) {
                    Ok(client) => client,
                    Err(error) => return MemberVersion::Unreachable(error.to_string()),
                }
            }
            None => PeerClient::plaintext(endpoint.server_name, member),
        };
        let request = PeerVersionRequest {
            from: MetaNodeId(self.source),
        };
        match client.version(endpoint.addr, &request).await {
            Ok(answer) => MemberVersion::Reported {
                node_id: answer.node_id,
                release: answer.release,
                supported_feature_level: answer.supported_feature_level,
            },
            Err(VersionAskError::NoAnswer) => MemberVersion::NoAnswer,
            Err(VersionAskError::Unreachable(error)) => {
                let directory = self.directory.clone();
                tokio::spawn(async move { directory.re_resolve(member.0).await });
                MemberVersion::Unreachable(error.to_string())
            }
        }
    }
}

impl RaftNetworkFactory<MetaRaftTypeConfig> for TlsRaftNetworkFactory {
    type Network = TlsRaftNetwork;

    async fn new_client(&mut self, target: NodeId, _node: &EmptyNode) -> Self::Network {
        TlsRaftNetwork {
            directory: self.directory.clone(),
            material: self.material.clone(),
            source: self.source,
            target,
            unreachable_backoff: self.unreachable_backoff,
            votes: Arc::clone(&self.votes),
            snapshots: Arc::clone(&self.snapshots),
        }
    }
}

pub struct TlsRaftNetwork {
    directory: PeerDirectory,
    material: Option<Arc<TlsMaterialOwned>>,
    source: NodeId,
    target: NodeId,
    unreachable_backoff: std::time::Duration,
    votes: Arc<VoteGuard>,
    snapshots: Arc<Mutex<SnapshotReceiver>>,
}

impl TlsRaftNetwork {
    fn unreachable(
        &self,
        reason: impl std::fmt::Display,
    ) -> RPCError<NodeId, EmptyNode, RaftError<NodeId>> {
        RPCError::Unreachable(Unreachable::new(&io::Error::other(format!(
            "meta peer {} -> {}: {reason}",
            self.source, self.target
        ))))
    }

    /// A client for this target, re-resolving first if we have no address.
    ///
    /// The no-address case is a peer whose name had not resolved when the
    /// directory was built — a member configured before its pod existed. It
    /// is not a permanent condition and must not read as one (#367).
    async fn client_or_re_resolve(
        &self,
    ) -> Result<(PeerClient, SocketAddr), RPCError<NodeId, EmptyNode, RaftError<NodeId>>> {
        // SCHEDULED, NOT AWAITED (review). A peer with no cached address is
        // one whose name had not resolved yet, and waiting for the resolver
        // here puts the whole lookup in front of an RPC whose hard deadline is
        // 60 ms — so a stalled resolver would occupy the heartbeat path for
        // longer than the deadline it is supposed to honour, which is how a
        // live peer gets pushed into campaigning.
        //
        // This attempt therefore fails fast as unreachable, which is true: we
        // do not know where the peer is. The next one, some milliseconds
        // later, has the answer if there is one.
        if self.directory.get(self.target).is_none() {
            let directory = self.directory.clone();
            let target = self.target;
            tokio::spawn(async move { directory.re_resolve(target).await });
        }
        self.client()
    }

    /// Report a failed RPC and SCHEDULE a fresh lookup of the peer's name.
    ///
    /// The two belong together. Every transport failure is a candidate for
    /// "this peer is no longer where we think it is", and the address is only
    /// ever wrong on this path — the success path proves it right.
    ///
    /// The lookup does NOT complete before this returns, and callers must not
    /// assume it has (review). It is spawned; the error comes back at once,
    /// and openraft's next attempt uses whatever the directory holds by then.
    fn unreachable_and_re_resolve(
        &self,
        error: impl std::fmt::Display,
    ) -> RPCError<NodeId, EmptyNode, RaftError<NodeId>> {
        // DETACHED, because this RPC has a hard deadline and the lookup does
        // not belong inside it (review). Awaiting here added the resolver's
        // latency AFTER the deadline had already expired, delaying the
        // failure's return — and with a 60 ms heartbeat against a 300 ms
        // minimum election timeout, delaying a heartbeat is how a live peer
        // is pushed into campaigning. The refresh is maintenance; the RPC's
        // job is to return.
        //
        // Safe to detach: `re_resolve` throttles itself, so a burst of
        // failures cannot become a burst of queries, and the next attempt
        // uses whatever it has by then.
        let directory = self.directory.clone();
        let target = self.target;
        tokio::spawn(async move { directory.re_resolve(target).await });
        self.unreachable(error)
    }

    /// The vote in every answer is judged here first, against the vote this node
    /// `asked` with. A refused answer counts as no answer, so openraft asks again
    /// later, and the other peers are not affected.
    fn judge_answer(
        &self,
        addr: SocketAddr,
        asked: &HardState,
        vote: &HardState,
    ) -> TransportResult<()> {
        let own = MetaNodeId(self.source);
        self.judged(addr, self.votes.judge_answer(own, asked, vote))
    }

    /// Any other part of an answer that was judged, with the same outcome.
    fn judged(&self, addr: SocketAddr, judged: Result<(), PeerRefusal>) -> TransportResult<()> {
        snapshot_receiver::free_old(&self.snapshots);
        judged.map_err(|refusal| {
            let target = self.target;
            // Not for an answer that can be only late: nobody has to look at the
            // node it came from.
            if !matches!(refusal, PeerRefusal::AnswerAboveRequest { .. }) {
                crate::transport::warn_rate_limited(
                    &format!("peer-answer-refused:{target}"),
                    &format!(
                        "metadata node {}: an answer of node {target} at {addr} is not used: \
                         {refusal}",
                        self.source
                    ),
                );
            }
            refusal.into()
        })
    }

    /// The error openraft is given for an exchange that did not answer.
    ///
    /// A deadline that ran out is a TIMEOUT, not an unreachable peer. The two
    /// are handled differently: openraft retries a timed-out append on the
    /// next heartbeat, but it stops sending to an unreachable peer for a whole
    /// backoff. This adapter's own deadline equals openraft's (the heartbeat
    /// interval, 60 ms) and is polled first, so it usually won the race and a
    /// slow heartbeat on a loaded host was reported as unreachable: 500 ms of
    /// silence to that follower, past its election timeout (chaos campaign
    /// run 48055993244, scenario 07, runs 865 and 1383). The peer's name is
    /// still looked up again, as for any failure.
    fn failed(
        &self,
        action: RPCTypes,
        failure: RpcFailure,
    ) -> RPCError<NodeId, EmptyNode, RaftError<NodeId>> {
        match failure {
            RpcFailure::Deadline(timeout) => {
                let directory = self.directory.clone();
                let target = self.target;
                tokio::spawn(async move { directory.re_resolve(target).await });
                RPCError::Timeout(Timeout {
                    action,
                    id: self.source,
                    target: self.target,
                    timeout,
                })
            }
            RpcFailure::Transport(error) => self.unreachable_and_re_resolve(error),
        }
    }

    fn client(
        &self,
    ) -> Result<(PeerClient, SocketAddr), RPCError<NodeId, EmptyNode, RaftError<NodeId>>> {
        let endpoint = self
            .directory
            .get(self.target)
            .ok_or_else(|| self.unreachable("no peer address in directory"))?;
        let client = match &self.material {
            Some(material) => PeerClient::new(
                material.to_material(),
                endpoint.server_name.clone(),
                MetaNodeId(self.target),
            )
            .map_err(|error| self.unreachable(error))?,
            None => PeerClient::plaintext(endpoint.server_name.clone(), MetaNodeId(self.target)),
        };
        Ok((client, endpoint.addr))
    }
}

impl RaftNetwork<MetaRaftTypeConfig> for TlsRaftNetwork {
    /// A short, constant pause after an unreachable peer, set from the
    /// heartbeat interval; see [`DEFAULT_UNREACHABLE_BACKOFF`] for why
    /// openraft's 500 ms default cost a healthy leader its term.
    fn backoff(&self) -> Backoff {
        Backoff::new(std::iter::repeat(self.unreachable_backoff))
    }

    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<MetaRaftTypeConfig>,
        option: RPCOption,
    ) -> Result<AppendEntriesResponse<NodeId>, RPCError<NodeId, EmptyNode, RaftError<NodeId>>> {
        let (client, addr) = self.client_or_re_resolve().await?;
        let request = append_to_wire(&rpc).map_err(|e| self.unreachable(e))?;
        let response =
            match with_rpc_deadline(option.hard_ttl(), client.append(addr, &request)).await {
                Ok(response) => response,
                Err(failure) => return Err(self.failed(RPCTypes::AppendEntries, failure)),
            };
        self.judged(addr, judge_append_answer(&request, &response))
            .map_err(|e| self.unreachable(e))?;
        if let PeerAppendResponse::HigherVote(vote) = &response {
            self.judge_answer(addr, &request.vote, vote)
                .map_err(|e| self.unreachable(e))?;
        }
        append_from_wire(response).map_err(|e| self.unreachable(e))
    }

    async fn vote(
        &mut self,
        rpc: VoteRequest<NodeId>,
        option: RPCOption,
    ) -> Result<VoteResponse<NodeId>, RPCError<NodeId, EmptyNode, RaftError<NodeId>>> {
        let (client, addr) = self.client_or_re_resolve().await?;
        let request = vote_req_to_wire(&rpc).map_err(|e| self.unreachable(e))?;
        let response = match with_rpc_deadline(option.hard_ttl(), client.vote(addr, &request)).await
        {
            Ok(response) => response,
            Err(failure) => return Err(self.failed(RPCTypes::Vote, failure)),
        };
        self.judge_answer(addr, &request.vote, &response.vote)
            .map_err(|e| self.unreachable(e))?;
        vote_resp_from_wire(response).map_err(|e| self.unreachable(e))
    }

    async fn install_snapshot(
        &mut self,
        rpc: InstallSnapshotRequest<MetaRaftTypeConfig>,
        option: RPCOption,
    ) -> Result<
        InstallSnapshotResponse<NodeId>,
        RPCError<NodeId, EmptyNode, RaftError<NodeId, openraft::error::InstallSnapshotError>>,
    > {
        let (client, addr) = self.client_or_re_resolve().await.map_err(|e| match e {
            RPCError::Unreachable(u) => RPCError::Unreachable(u),
            other => install_unreachable(other),
        })?;
        let request = install_to_wire(&rpc).map_err(install_unreachable)?;
        let option = RPCOption::new(snapshot_deadline(rpc.done, option.hard_ttl()));
        let response =
            match with_rpc_deadline(option.hard_ttl(), client.install(addr, &request)).await {
                Ok(response) => response,
                Err(failure) => {
                    // Detached for the same reason as append and vote: this
                    // exchange has a hard deadline and a stalled resolver must
                    // not extend it, postponing the snapshot retry that is how
                    // a lagging peer catches up at all (review).
                    let directory = self.directory.clone();
                    let target = self.target;
                    tokio::spawn(async move { directory.re_resolve(target).await });
                    // A chunk that ran out its deadline is a timeout here too,
                    // retried on openraft's chunk schedule rather than after
                    // the unreachable backoff (review of #991).
                    return Err(match failure {
                        RpcFailure::Deadline(timeout) => RPCError::Timeout(Timeout {
                            action: RPCTypes::InstallSnapshot,
                            id: self.source,
                            target: self.target,
                            timeout,
                        }),
                        RpcFailure::Transport(error) => install_unreachable(error),
                    });
                }
            };
        self.judge_answer(addr, &request.vote, &response.vote)
            .map_err(install_unreachable)?;
        install_from_wire(response).map_err(install_unreachable)
    }
}

fn install_unreachable(
    error: impl std::fmt::Display,
) -> RPCError<NodeId, EmptyNode, RaftError<NodeId, openraft::error::InstallSnapshotError>> {
    RPCError::Unreachable(Unreachable::new(&io::Error::other(error.to_string())))
}

/// Why a peer exchange produced no answer.
#[derive(Debug)]
enum RpcFailure {
    /// The deadline openraft gave the exchange ran out first.
    Deadline(std::time::Duration),
    /// The transport failed: refused, reset, TLS, a frame that would not
    /// decode.
    Transport(TransportError),
}

impl std::fmt::Display for RpcFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Deadline(deadline) => {
                write!(f, "peer RPC exceeded hard deadline ({deadline:?})")
            }
            Self::Transport(error) => write!(f, "{error}"),
        }
    }
}

async fn with_rpc_deadline<T, E, F>(deadline: std::time::Duration, fut: F) -> Result<T, RpcFailure>
where
    F: std::future::Future<Output = Result<T, E>>,
    E: Into<TransportError>,
{
    match tokio::time::timeout(deadline, fut).await {
        Ok(Ok(value)) => Ok(value),
        Ok(Err(error)) => Err(RpcFailure::Transport(error.into())),
        Err(_) => Err(RpcFailure::Deadline(deadline)),
    }
}

/// PeerRpcHandler that forwards into a live [`Raft`] handle.
///
/// Every message is judged here first (see [`crate::raft::vote_guard`] and
/// [`crate::raft::snapshot_receiver`]).
pub struct RaftPeerHandler {
    /// This node.
    own: MetaNodeId,
    raft: MemRaft,
    votes: Arc<VoteGuard>,
    cluster_id: Uuid,
    snapshots: Arc<Mutex<SnapshotReceiver>>,
    /// One whole snapshot is checked and installed at a time. The check reads it
    /// into a state of its own, which can need several times the memory of the
    /// file, and drops that.
    checks: Arc<Semaphore>,
    /// The highest term of a committed entry that openraft has named here, 0
    /// before the first. The committed entry can have a later one by now, and
    /// never an earlier one.
    committed_term: AtomicU64,
}

impl RaftPeerHandler {
    /// `raft` is node `node_id`, and `store` is the one it runs on.
    pub fn new(node_id: NodeId, raft: MemRaft, store: &MetaRaftStore) -> Self {
        let cluster_id = store.lock().cluster_id;
        Self {
            own: MetaNodeId(node_id),
            raft,
            votes: Arc::clone(&store.votes),
            cluster_id,
            snapshots: Arc::clone(&store.snapshots),
            checks: Arc::new(Semaphore::new(1)),
            committed_term: AtomicU64::new(0),
        }
    }

    /// Judge the vote in an answer that this node got from another one. `asked`
    /// is the vote in the request. [`TlsRaftNetwork`] does it by itself. A
    /// network that is not that one has to ask here before it gives the answer to
    /// openraft.
    pub fn judge_answer(&self, asked: &HardState, vote: &HardState) -> Result<(), PeerRefusal> {
        self.votes.judge_answer(self.own, asked, vote)
    }

    /// The vote this node has.
    async fn held_vote(&self) -> TransportResult<Vote<NodeId>> {
        self.raft
            .with_raft_state(|state| *state.vote_ref())
            .await
            .map_err(|error| TransportError::Protocol(error.to_string()))
    }

    /// The vote this node has and the last entry it has committed, both of the
    /// same moment. openraft has them in memory, so this does not wait for a lock
    /// of the storage.
    ///
    /// Both only go up. So a vote that is too old now stays so, and what
    /// contradicts the committed entry now does so later, too. An entry that is
    /// committed between this and the message that is judged by it is not seen:
    /// openraft has no place for a check of its own.
    async fn vote_and_committed(&self) -> TransportResult<(Vote<NodeId>, Option<LogId<NodeId>>)> {
        let (held, committed) = self
            .raft
            .with_raft_state(|state| (*state.vote_ref(), state.committed))
            .await
            .map_err(|error| TransportError::Protocol(error.to_string()))?;
        if let Some(committed) = committed {
            let term = committed.leader_id.term;
            self.committed_term.fetch_max(term, Ordering::Relaxed);
        }
        Ok((held, committed))
    }

    /// Whether a log id in a message with `vote` can contradict the committed
    /// entry. If not, openraft gets the message at once, without a question to it
    /// first. After a slow write the core handles what waits for it before it
    /// looks at the election timer. A heartbeat that waits there itself keeps the
    /// node from an election, and one behind a question does not.
    ///
    /// None can when the committed entry and all the log ids are of the term of
    /// the vote, as with every leader that has committed an entry of its own.
    /// When the committed entry is of a later term by now, this node has a later
    /// vote as well, and openraft refuses the message for that.
    fn can_contradict<'a>(
        &self,
        vote: &Vote<NodeId>,
        mut log_ids: impl Iterator<Item = &'a LogId<NodeId>>,
    ) -> bool {
        let settled = self.committed_term.load(Ordering::Relaxed) == vote.leader_id().term;
        log_ids.any(|log_id| !settled || log_id.leader_id.term != vote.leader_id().term)
    }

    /// Give openraft a snapshot that was checked.
    ///
    /// The check takes seconds for a large one, and it runs without a lock. The
    /// bytes are its own meanwhile, so nothing changes them. But this node can
    /// have taken a newer vote since, or another snapshot. So the vote is judged
    /// again here. Then openraft, which does one thing at a time, compares it
    /// with the one it has, and does not install a snapshot whose last log id is
    /// not above the committed one. It compares the terms first. No leader has
    /// an earlier entry of a later term, so a snapshot that ends at one is refused
    /// here.
    async fn install_checked(
        &self,
        vote: &HardState,
        log_term: Option<u64>,
        rpc_vote: Vote<NodeId>,
        meta: SnapshotMeta<NodeId, EmptyNode>,
        bytes: Vec<u8>,
    ) -> TransportResult<PeerInstallResponse> {
        let (held, committed) = self.vote_and_committed().await?;
        // openraft tells an older leader of the newer one.
        if may_send(&rpc_vote, &held) {
            let log_ids = meta.last_log_id.iter().chain(meta.last_membership.log_id());
            judge_committed(committed, log_ids)?;
        }
        self.votes.take_leader(self.own, vote, log_term)?;
        let snapshot = Snapshot {
            meta,
            snapshot: Box::new(Cursor::new(bytes)),
        };
        let response = self
            .raft
            .install_full_snapshot(rpc_vote, snapshot)
            .await
            .map_err(|error| TransportError::Protocol(error.to_string()))?;
        install_to_peer(InstallSnapshotResponse {
            vote: response.vote,
        })
    }
}

#[async_trait]
impl PeerRpcHandler for RaftPeerHandler {
    async fn handle_vote(&self, request: PeerVoteRequest) -> TransportResult<PeerVoteResponse> {
        snapshot_receiver::free_old(&self.snapshots);
        let vote = request.vote;
        let rpc = vote_req_from_wire(request)?;
        self.votes.judge_candidate(self.own, &vote)?;
        let response = self
            .raft
            .vote(rpc)
            .await
            .map_err(|error| TransportError::Protocol(error.to_string()))?;
        vote_resp_to_wire(response)
    }

    async fn handle_append(
        &self,
        request: PeerAppendRequest,
    ) -> TransportResult<PeerAppendResponse> {
        snapshot_receiver::free_old(&self.snapshots);
        let vote = request.vote;
        let log_ids = [request.prev_log_id, request.leader_commit];
        let log_terms = log_ids.iter().flatten().map(|id| id.term);
        let entry_terms = request.entries.iter().map(|entry| entry.term);
        let log_term = log_terms.chain(entry_terms).max();
        judge_entries(&request)?;
        let rpc = append_from_peer(request)?;
        // Before the vote is judged: that remembers the leader, and nothing of a
        // refused message is remembered.
        if self.can_contradict(&rpc.vote, log_ids_in(&rpc)) {
            let (held, committed) = self.vote_and_committed().await?;
            // openraft tells an older leader of the newer one.
            if may_send(&rpc.vote, &held) {
                judge_committed(committed, log_ids_in(&rpc))?;
            }
        }
        self.votes.take_leader(self.own, &vote, log_term)?;
        let response = self
            .raft
            .append_entries(rpc)
            .await
            .map_err(|error| TransportError::Protocol(error.to_string()))?;
        append_to_peer(response)
    }

    async fn handle_install(
        &self,
        request: PeerInstallRequest,
    ) -> TransportResult<PeerInstallResponse> {
        snapshot_receiver::free_old(&self.snapshots);
        let vote = request.vote;
        let log_ids = [request.last_log_id, request.membership_log_id];
        let log_term = log_ids.iter().flatten().map(|id| id.term).max();
        let rpc = install_from_peer(request)?;
        self.votes.judge_leader(self.own, &vote, log_term)?;
        let mut held = self.held_vote().await?;
        let mut permit = None;
        if rpc.done && may_send(&rpc.vote, &held) {
            // Taken before the last part takes the snapshot out of the receiver,
            // so a request that waits holds only its own part. Only the leader
            // this node follows waits.
            let checks = Arc::clone(&self.checks);
            permit = Some(if rpc.vote == held {
                let waited = checks.acquire_owned().await;
                waited.map_err(|error| TransportError::Protocol(error.to_string()))?
            } else {
                let free = checks.try_acquire_owned();
                free.map_err(|_| PeerRefusal::SnapshotLater)?
            });
            held = self.held_vote().await?;
        }
        // An older leader is told so before it sends the rest.
        if !may_send(&rpc.vote, &held) {
            return install_to_peer(InstallSnapshotResponse { vote: held });
        }
        let received =
            snapshot_receiver::lock(&self.snapshots).receive(&held, Instant::now(), &rpc)?;
        let Some(bytes) = received else {
            return install_to_peer(InstallSnapshotResponse { vote: held });
        };
        let (cluster_id, named) = (self.cluster_id, rpc.meta.last_log_id);
        let bound = last_snapshot_index(self.votes.clock_millis());
        let checked = tokio::task::spawn_blocking(move || {
            // With the permit, because the check goes on when its request is
            // dropped.
            check_snapshot(cluster_id, named, bound, &bytes).map(|()| (bytes, permit))
        });
        let (bytes, _permit) = checked.await.map_err(|error| {
            TransportError::Protocol(format!("the check of a snapshot did not end: {error}"))
        })??;
        self.install_checked(&vote, log_term, rpc.vote, rpc.meta, bytes)
            .await
    }
}

// ---------------------------------------------------------------------------
// Field-by-field converts (openraft ↔ wire)
// ---------------------------------------------------------------------------

/// Every log id that a request with entries names.
fn log_ids_in(
    rpc: &AppendEntriesRequest<MetaRaftTypeConfig>,
) -> impl Iterator<Item = &LogId<NodeId>> {
    let entries = rpc.entries.iter().map(|entry| &entry.log_id);
    rpc.prev_log_id
        .iter()
        .chain(&rpc.leader_commit)
        .chain(entries)
}

fn wire_log_id(log_id: Option<openraft::LogId<NodeId>>) -> Option<WireLogId> {
    log_id.map(|id| WireLogId {
        term: id.leader_id.term,
        index: to_meta_index(id.index),
    })
}

fn raft_log_id(id: Option<WireLogId>) -> TransportResult<Option<openraft::LogId<NodeId>>> {
    match id {
        None => Ok(None),
        Some(WireLogId { term, index }) => {
            let raft_index = to_raft_index(index).ok_or_else(|| {
                TransportError::Protocol(format!("wire log index {index} is below openraft offset"))
            })?;
            Ok(Some(crate::raft::convert::raft_log_id(term, raft_index)))
        }
    }
}

fn vote_to_wire(vote: &Vote<NodeId>) -> HardState {
    vote_to_hard_state(vote)
}

fn vote_from_wire(state: HardState) -> TransportResult<Vote<NodeId>> {
    hard_state_to_vote(&state).ok_or_else(|| {
        TransportError::Protocol("empty hard state cannot form an openraft Vote".to_owned())
    })
}

/// The request as it goes to the other node.
pub fn vote_req_to_wire(rpc: &VoteRequest<NodeId>) -> TransportResult<PeerVoteRequest> {
    Ok(PeerVoteRequest {
        vote: vote_to_wire(&rpc.vote),
        last_log_id: wire_log_id(rpc.last_log_id),
    })
}

fn vote_req_from_wire(request: PeerVoteRequest) -> TransportResult<VoteRequest<NodeId>> {
    Ok(VoteRequest {
        vote: vote_from_wire(request.vote)?,
        last_log_id: raft_log_id(request.last_log_id)?,
    })
}

fn vote_resp_to_wire(response: VoteResponse<NodeId>) -> TransportResult<PeerVoteResponse> {
    Ok(PeerVoteResponse {
        vote: vote_to_wire(&response.vote),
        vote_granted: response.vote_granted,
        last_log_id: wire_log_id(response.last_log_id),
    })
}

/// The answer as openraft takes it. The vote in it is judged before.
pub fn vote_resp_from_wire(response: PeerVoteResponse) -> TransportResult<VoteResponse<NodeId>> {
    Ok(VoteResponse {
        vote: vote_from_wire(response.vote)?,
        vote_granted: response.vote_granted,
        last_log_id: raft_log_id(response.last_log_id)?,
    })
}

/// The request as it goes to the other node.
pub fn append_to_wire(
    rpc: &AppendEntriesRequest<MetaRaftTypeConfig>,
) -> TransportResult<PeerAppendRequest> {
    let mut entries = Vec::with_capacity(rpc.entries.len());
    for entry in &rpc.entries {
        entries.push(entry_to_meta(entry).map_err(|e| TransportError::Protocol(e.to_string()))?);
    }
    Ok(PeerAppendRequest {
        vote: vote_to_wire(&rpc.vote),
        prev_log_id: wire_log_id(rpc.prev_log_id),
        entries,
        leader_commit: wire_log_id(rpc.leader_commit),
    })
}

fn append_from_peer(
    request: PeerAppendRequest,
) -> TransportResult<AppendEntriesRequest<MetaRaftTypeConfig>> {
    let mut entries = Vec::with_capacity(request.entries.len());
    for entry in request.entries {
        entries.push(meta_to_entry(entry).map_err(|e| TransportError::Protocol(e.to_string()))?);
    }
    Ok(AppendEntriesRequest {
        vote: vote_from_wire(request.vote)?,
        prev_log_id: raft_log_id(request.prev_log_id)?,
        entries,
        leader_commit: raft_log_id(request.leader_commit)?,
    })
}

fn append_to_peer(response: AppendEntriesResponse<NodeId>) -> TransportResult<PeerAppendResponse> {
    Ok(match response {
        AppendEntriesResponse::Success => PeerAppendResponse::Success,
        AppendEntriesResponse::PartialSuccess(id) => {
            PeerAppendResponse::PartialSuccess(wire_log_id(id))
        }
        AppendEntriesResponse::Conflict => PeerAppendResponse::Conflict,
        AppendEntriesResponse::HigherVote(vote) => {
            PeerAppendResponse::HigherVote(vote_to_wire(&vote))
        }
    })
}

/// The answer as openraft takes it. A vote in it is judged before.
pub fn append_from_wire(
    response: PeerAppendResponse,
) -> TransportResult<AppendEntriesResponse<NodeId>> {
    Ok(match response {
        PeerAppendResponse::Success => AppendEntriesResponse::Success,
        PeerAppendResponse::PartialSuccess(id) => {
            AppendEntriesResponse::PartialSuccess(raft_log_id(id)?)
        }
        PeerAppendResponse::Conflict => AppendEntriesResponse::Conflict,
        PeerAppendResponse::HigherVote(vote) => {
            AppendEntriesResponse::HigherVote(vote_from_wire(vote)?)
        }
    })
}

/// The request as it goes to the other node.
pub fn install_to_wire(
    rpc: &InstallSnapshotRequest<MetaRaftTypeConfig>,
) -> TransportResult<PeerInstallRequest> {
    let last_membership = membership_to_meta(rpc.meta.last_membership.membership())
        .map_err(|e| TransportError::Protocol(e.to_string()))?;
    Ok(PeerInstallRequest {
        vote: vote_to_wire(&rpc.vote),
        last_log_id: wire_log_id(rpc.meta.last_log_id),
        membership_log_id: wire_log_id(*rpc.meta.last_membership.log_id()),
        last_membership,
        snapshot_id: rpc.meta.snapshot_id.clone(),
        offset: rpc.offset,
        data: rpc.data.clone(),
        done: rpc.done,
    })
}

fn install_from_peer(
    request: PeerInstallRequest,
) -> TransportResult<InstallSnapshotRequest<MetaRaftTypeConfig>> {
    let membership = meta_to_membership(&request.last_membership)
        .map_err(|e| TransportError::Protocol(e.to_string()))?;
    let last_log_id = raft_log_id(request.last_log_id)?;
    let membership_log_id = not_after(raft_log_id(request.membership_log_id)?, last_log_id);
    Ok(InstallSnapshotRequest {
        vote: vote_from_wire(request.vote)?,
        meta: SnapshotMeta {
            last_log_id,
            last_membership: StoredMembership::new(membership_log_id, membership),
            snapshot_id: request.snapshot_id,
        },
        offset: request.offset,
        data: request.data,
        done: request.done,
    })
}

fn install_to_peer(
    response: InstallSnapshotResponse<NodeId>,
) -> TransportResult<PeerInstallResponse> {
    Ok(PeerInstallResponse {
        vote: vote_to_wire(&response.vote),
    })
}

/// The answer as openraft takes it. The vote in it is judged before.
pub fn install_from_wire(
    response: PeerInstallResponse,
) -> TransportResult<InstallSnapshotResponse<NodeId>> {
    Ok(InstallSnapshotResponse {
        vote: vote_from_wire(response.vote)?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn endpoint(port: u16) -> SocketAddr {
        SocketAddr::from(([127, 0, 0, 1], port))
    }

    /// The store of a node that has never voted.
    fn new_store() -> MetaRaftStore {
        let sim = vtop_log::sim::SimStorage::new();
        sim.create_dir_all(std::path::Path::new("/meta"));
        MetaRaftStore::open_in(&sim.env(0x7e12), "/meta", uuid::Uuid::from_u128(0x7e12)).unwrap()
    }

    const CLUSTER: Uuid = Uuid::from_u128(0x7e12);

    /// Node 5, which has never voted.
    async fn new_node() -> crate::raft::MetaNode {
        let sim = vtop_log::sim::SimStorage::new();
        sim.create_dir_all(std::path::Path::new("/meta"));
        crate::raft::start_meta_node(
            &sim.env(0x7e12),
            "/meta",
            CLUSTER,
            5,
            PeerDirectory::new(),
            None,
            crate::raft::MetaNodeTimers::default(),
        )
        .await
        .unwrap()
    }

    fn heartbeat(vote: HardState) -> PeerAppendRequest {
        PeerAppendRequest {
            vote,
            prev_log_id: None,
            entries: Vec::new(),
            leader_commit: None,
        }
    }

    /// The request with a whole snapshot that ends at entry `last` of term 6,
    /// from node `leader` in `term`.
    fn whole_snapshot(term: u64, leader: u64, last: u64) -> PeerInstallRequest {
        snapshot_of_term(6, term, leader, last)
    }

    /// The same, but its last entry is of `last_term`.
    fn snapshot_of_term(last_term: u64, term: u64, leader: u64, last: u64) -> PeerInstallRequest {
        use crate::storage::log::{MetaLogEntry, MetaLogPayload, MetaMembership};
        let sim = vtop_log::sim::SimStorage::new();
        sim.create_dir_all(std::path::Path::new("/leader"));
        let env = sim.env(0x7e13);
        let mut storage = crate::storage::MetaStorage::open_in(&env, "/leader", CLUSTER).unwrap();
        let membership = MetaMembership {
            voters: vec![MetaNodeId(1), MetaNodeId(2)],
            learners: Vec::new(),
            joint_outgoing: None,
        };
        let entries: Vec<_> = (1..=last)
            .map(|index| MetaLogEntry {
                term: if index == last { last_term } else { 6 },
                index,
                payload: match index {
                    1 => MetaLogPayload::Membership(membership.clone()),
                    _ => MetaLogPayload::Blank,
                },
            })
            .collect();
        storage.append(&entries).unwrap();
        storage.apply_through(last).unwrap();
        let snapshot = storage.write_snapshot().unwrap();
        PeerInstallRequest {
            vote: HardState {
                term,
                voted_for: Some(MetaNodeId(leader)),
                vote_committed: true,
            },
            last_log_id: Some(WireLogId {
                term: last_term,
                index: last,
            }),
            membership_log_id: Some(WireLogId { term: 6, index: 1 }),
            last_membership: membership,
            snapshot_id: snapshot.snapshot_id,
            offset: 0,
            data: env.storage.read(&snapshot.path).unwrap(),
            done: true,
        }
    }

    /// What `handle_install` does once the check of `request` is done.
    async fn after_the_check(
        node: &RaftPeerHandler,
        request: &PeerInstallRequest,
    ) -> TransportResult<PeerInstallResponse> {
        let vote = request.vote;
        let rpc = install_from_peer(request.clone()).unwrap();
        node.install_checked(&vote, Some(6), rpc.vote, rpc.meta, rpc.data)
            .await
    }

    /// The leader of a snapshot is an older one when the check is done, and what
    /// it has contradicts what is committed here. It is told of the newer leader,
    /// as openraft does it, and its snapshot is not taken for that of a faulty
    /// node.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_older_leader_is_told_of_the_newer_one_after_the_check() {
        let node = new_node().await;
        let handler = node.peer_handler.as_ref();
        let twenty = whole_snapshot(7, 2, 20);
        handler.handle_install(twenty).await.unwrap();
        applies(&node, 20).await;
        let newer = heartbeat(HardState {
            term: 9,
            voted_for: Some(MetaNodeId(3)),
            vote_committed: true,
        });
        handler.handle_append(newer.clone()).await.unwrap();

        // Entry 10 of term 8 cannot come before the committed entry 20 of term 6.
        let older = snapshot_of_term(8, 8, 1, 10);
        let answer = after_the_check(handler, &older).await;
        assert!(
            matches!(&answer, Ok(answer) if answer.vote == newer.vote),
            "{answer:?}"
        );
        let applied = node.consensus.observe().last_applied_index;
        assert_eq!(applied, Some(20), "it is not installed");
    }

    /// A snapshot is checked without a lock. What this node took over meanwhile
    /// counts afterwards.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_vote_or_a_snapshot_that_came_during_the_check_counts() {
        let node = new_node().await;
        let handler = node.peer_handler.as_ref();
        let applied = || node.consensus.observe().last_applied_index;
        let newer = heartbeat(HardState {
            term: 7,
            voted_for: Some(MetaNodeId(2)),
            vote_committed: true,
        });
        handler.handle_append(newer.clone()).await.unwrap();

        // The sender is an older leader now: it is told so.
        let answer = after_the_check(handler, &whole_snapshot(6, 1, 10)).await;
        assert_eq!(answer.unwrap().vote, newer.vote);
        // Or a second one of the same term.
        let answer = after_the_check(handler, &whole_snapshot(7, 1, 10)).await;
        assert!(
            matches!(answer, Err(TransportError::PeerRefused(_))),
            "{answer:?}"
        );
        assert_eq!(applied(), None, "neither is installed");

        // A newer snapshot was installed meanwhile. It stays.
        for last in [20, 10, 20] {
            let answer = after_the_check(handler, &whole_snapshot(7, 2, last)).await;
            assert_eq!(answer.unwrap().vote, newer.vote);
            let mut metrics = node.consensus.raft().metrics();
            let twenty = metrics.wait_for(|now| now.last_applied.is_some_and(|id| id.index == 19));
            let twenty = tokio::time::timeout(std::time::Duration::from_secs(30), twenty).await;
            assert!(
                matches!(twenty, Ok(Ok(_))),
                "entry 20 is number 19 in the library"
            );
        }
    }

    /// A state that this build cannot read does not get to the storage, and the
    /// next snapshot is installed.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_node_goes_on_after_a_snapshot_it_cannot_read() {
        use crate::command::SUPPORTED_FEATURE_LEVEL;
        use crate::state::MetaStateMachine;
        use crate::storage::snapshot::{decode_snapshot_file, encode_snapshot_file};
        let node = new_node().await;
        let handler = node.peer_handler.as_ref();
        let whole = whole_snapshot(6, 1, 10);
        let (file, _) =
            decode_snapshot_file(std::path::Path::new("whole"), CLUSTER, &whole.data).unwrap();
        let above = MetaStateMachine::at_feature_level_for_test(SUPPORTED_FEATURE_LEVEL + 1)
            .encode_snapshot()
            .unwrap();
        for state in [vec![7; 200], above] {
            let data = encode_snapshot_file(
                CLUSTER,
                file.last_index,
                file.last_term,
                &file.membership,
                &file.snapshot_id,
                &state,
                file.membership_log_id,
            )
            .unwrap();
            let request = PeerInstallRequest {
                data,
                ..whole.clone()
            };
            let answer = handler.handle_install(request).await;
            assert!(
                matches!(
                    answer,
                    Err(TransportError::PeerRefused(PeerRefusal::Snapshot(_)))
                ),
                "{answer:?}"
            );
        }
        let answer = handler.handle_install(whole.clone()).await;
        assert_eq!(answer.unwrap().vote, whole.vote);
        let mut metrics = node.consensus.raft().metrics();
        let ten = metrics.wait_for(|now| now.last_applied.is_some_and(|id| id.index == 9));
        let ten = tokio::time::timeout(std::time::Duration::from_secs(30), ten).await;
        assert!(
            matches!(ten, Ok(Ok(_))),
            "entry 10 is number 9 in the library"
        );
    }

    /// Wait until `node` has applied entry `index`, which is one lower in the
    /// library.
    async fn applies(node: &crate::raft::MetaNode, index: u64) {
        let mut metrics = node.consensus.raft().metrics();
        let there =
            metrics.wait_for(|now| now.last_applied.is_some_and(|id| id.index + 1 == index));
        let there = tokio::time::timeout(std::time::Duration::from_secs(30), there).await;
        assert!(matches!(there, Ok(Ok(_))), "entry {index} is not applied");
    }

    /// Entries that this node has already, or has instead of others, are
    /// ordinary. Entries and log ids that contradict what it has committed are
    /// not, and nothing of their message is kept.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn entries_do_not_contradict_what_is_committed() {
        use crate::storage::log::{MetaLogEntry, MetaLogPayload, MetaMembership};
        let node = new_node().await;
        let handler = node.peer_handler.as_ref();
        let at = |term, index| Some(WireLogId { term, index });
        let entry = |term, index| MetaLogEntry {
            term,
            index,
            payload: match index {
                1 => MetaLogPayload::Membership(MetaMembership {
                    voters: vec![MetaNodeId(1), MetaNodeId(2)],
                    learners: Vec::new(),
                    joint_outgoing: None,
                }),
                _ => MetaLogPayload::Blank,
            },
        };
        let append = |leader: (u64, u64), prev_log_id, entries, leader_commit| PeerAppendRequest {
            vote: HardState {
                term: leader.0,
                voted_for: Some(MetaNodeId(leader.1)),
                vote_committed: true,
            },
            prev_log_id,
            entries,
            leader_commit,
        };
        let of_six = |indexes: std::ops::RangeInclusive<u64>| -> Vec<_> {
            indexes.map(|index| entry(6, index)).collect()
        };
        let first = append((6, 1), None, of_six(1..=10), at(6, 10));
        let answer = handler.handle_append(first.clone()).await;
        assert_eq!(answer.unwrap(), PeerAppendResponse::Success);
        applies(&node, 10).await;

        for ordinary in [
            // The answer was lost, or the leader looks for the last entry that
            // both have.
            first,
            append((6, 1), at(6, 4), of_six(5..=12), at(6, 10)),
            append((6, 1), at(6, 3), Vec::new(), at(6, 3)),
            // A new leader does not have the two that are not committed.
            append((7, 2), at(6, 8), of_six(9..=10), at(6, 9)),
            append((7, 2), at(6, 10), vec![entry(7, 11)], at(6, 10)),
        ] {
            let answer = handler.handle_append(ordinary.clone()).await;
            assert!(
                matches!(answer, Ok(PeerAppendResponse::Success)),
                "{ordinary:?}: {answer:?}"
            );
        }
        // An older leader does not know the new one yet.
        let older = append((6, 1), at(6, 12), of_six(13..=13), at(6, 10));
        let answer = handler.handle_append(older).await;
        assert!(
            matches!(&answer, Ok(PeerAppendResponse::HigherVote(vote)) if vote.term == 7),
            "{answer:?}"
        );

        for contradicts in [
            append((9, 3), at(8, 3), Vec::new(), at(8, 3)),
            append((9, 3), at(8, 10), Vec::new(), None),
            append((9, 3), None, Vec::new(), at(8, 3)),
            append((9, 3), at(6, 9), vec![entry(8, 10)], None),
            // Entry 11 would come after entry 10 of a later term.
            append((9, 3), at(5, 10), vec![entry(5, 11)], None),
            append(
                (9, 3),
                None,
                (1..=11).map(|index| entry(5, index)).collect(),
                None,
            ),
            append((9, 3), at(6, 9), Vec::new(), at(5, 10)),
        ] {
            let answer = handler.handle_append(contradicts.clone()).await;
            assert!(
                matches!(
                    answer,
                    Err(TransportError::PeerRefused(
                        PeerRefusal::LogAgainstCommitted { .. }
                    ))
                ),
                "{contradicts:?}: {answer:?}"
            );
        }
        for apart in [
            append((9, 3), None, vec![entry(8, 1_000)], None),
            append((9, 3), at(6, 10), vec![entry(9, 12)], None),
        ] {
            let answer = handler.handle_append(apart.clone()).await;
            assert!(
                matches!(
                    answer,
                    Err(TransportError::PeerRefused(
                        PeerRefusal::EntriesDoNotFollow { .. }
                    ))
                ),
                "{apart:?}: {answer:?}"
            );
        }
        // The leader of term 7 goes on, so the vote of term 9 was not taken.
        let next = append((7, 2), at(7, 11), vec![entry(7, 12)], at(7, 12));
        let answer = handler.handle_append(next).await;
        assert_eq!(answer.unwrap(), PeerAppendResponse::Success);
        applies(&node, 12).await;

        // The leader of term 9 is there now, and the one of term 8 does not know
        // it. What it has instead of entries 11 and 12 was never committed. It is
        // told of the newer one.
        let newer = append((9, 3), None, Vec::new(), None);
        let answer = handler.handle_append(newer).await;
        assert_eq!(answer.unwrap(), PeerAppendResponse::Success);
        let older = append((8, 1), at(6, 10), vec![entry(8, 11)], at(6, 10));
        let answer = handler.handle_append(older).await;
        assert!(
            matches!(&answer, Ok(PeerAppendResponse::HigherVote(vote)) if vote.term == 9),
            "{answer:?}"
        );
    }

    /// A heartbeat of a settled leader is in the queue of openraft at once, and
    /// not a question before it. The question of the test comes to that queue
    /// right behind, so its answer shows what was in front of it.
    ///
    /// On one thread: with more, the core can answer a question while the append
    /// that asks it is still being polled, and then the order is another one.
    #[tokio::test]
    async fn openraft_gets_what_a_settled_leader_sends_without_a_question_first() {
        use crate::storage::log::{MetaLogEntry, MetaLogPayload};
        let node = new_node().await;
        let handler = node.peer_handler.as_ref();
        let whole = whole_snapshot(6, 1, 10);
        handler.handle_install(whole.clone()).await.unwrap();
        let mut before = 6;
        for (term, index, settled) in [
            // Nothing is known of the committed entry yet.
            (6, 11, false),
            (6, 12, true),
            (6, 13, true),
            // The next leader has not committed an entry of its own.
            (7, 14, false),
            (7, 15, false),
            (7, 16, true),
        ] {
            let request = PeerAppendRequest {
                vote: HardState { term, ..whole.vote },
                prev_log_id: Some(WireLogId {
                    term: before,
                    index: index - 1,
                }),
                entries: vec![MetaLogEntry {
                    term,
                    index,
                    payload: MetaLogPayload::Blank,
                }],
                leader_commit: Some(WireLogId { term, index }),
            };
            before = term;
            let (answer, seen) = tokio::join!(
                handler.handle_append(request),
                handler.raft.with_raft_state(|state| state.committed),
            );
            assert_eq!(answer.unwrap(), PeerAppendResponse::Success);
            let seen = to_meta_index(seen.unwrap().unwrap().index);
            let expected = if settled { index } else { index - 1 };
            assert_eq!(seen, expected, "entry {index} of term {term}");
        }
    }

    /// The library compares log ids by their terms first. So a snapshot of a
    /// later term that ends at an earlier entry is a newer one for it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_snapshot_does_not_go_back_behind_what_is_committed() {
        let node = new_node().await;
        let handler = node.peer_handler.as_ref();
        let twenty = whole_snapshot(7, 2, 20);
        handler.handle_install(twenty.clone()).await.unwrap();
        applies(&node, 20).await;
        for last in [10, 20] {
            let answer = handler
                .handle_install(snapshot_of_term(8, 9, 3, last))
                .await;
            assert!(
                matches!(
                    answer,
                    Err(TransportError::PeerRefused(
                        PeerRefusal::LogAgainstCommitted { .. }
                    ))
                ),
                "entry {last}: {answer:?}"
            );
        }
        // The leader sends the same one again, or an older one: both are
        // answered, and the state stays.
        for again in [twenty.clone(), whole_snapshot(7, 2, 10)] {
            let answer = handler.handle_install(again).await;
            assert_eq!(answer.unwrap().vote, twenty.vote);
        }
        applies(&node, 20).await;
        // A newer one is installed, unless the members in it are of an entry that
        // cannot be.
        let newer = snapshot_of_term(8, 9, 3, 30);
        let members = PeerInstallRequest {
            membership_log_id: Some(WireLogId { term: 8, index: 1 }),
            ..newer.clone()
        };
        let answer = handler.handle_install(members).await;
        assert!(
            matches!(
                answer,
                Err(TransportError::PeerRefused(
                    PeerRefusal::LogAgainstCommitted { .. }
                ))
            ),
            "{answer:?}"
        );
        let answer = handler.handle_install(newer.clone()).await;
        assert_eq!(answer.unwrap().vote, newer.vote);
        applies(&node, 30).await;
    }

    /// The last entry a snapshot may end at goes by the clock of the node.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_node_takes_no_snapshot_that_ends_above_its_bound() {
        use crate::storage::snapshot::{decode_snapshot_file, encode_snapshot_file};
        const HOUR: u64 = 60 * 60 * 1_000;
        let node = new_node().await;
        let handler = node.peer_handler.as_ref();
        let whole = whole_snapshot(6, 1, 10);
        let (file, state) =
            decode_snapshot_file(std::path::Path::new("whole"), CLUSTER, &whole.data).unwrap();
        let last = last_snapshot_index(handler.votes.clock_millis() + HOUR);
        let data = encode_snapshot_file(
            CLUSTER,
            last,
            file.last_term,
            &file.membership,
            &file.snapshot_id,
            &state,
            file.membership_log_id,
        )
        .unwrap();
        let far = PeerInstallRequest {
            last_log_id: Some(WireLogId {
                term: file.last_term,
                index: last,
            }),
            data,
            ..whole.clone()
        };
        let answer = handler.handle_install(far).await;
        assert!(
            matches!(
                &answer,
                Err(TransportError::PeerRefused(PeerRefusal::Snapshot(why)))
                    if why.contains("a node takes one up to")
            ),
            "{answer:?}"
        );
        handler.handle_install(whole).await.unwrap();
        applies(&node, 10).await;
    }

    /// The next snapshot is not checked before this one is installed: both would
    /// be in memory. The storage is held here, so the install does not end.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_snapshot_keeps_its_place_until_it_is_installed() {
        use crate::raft::{MetaRaftLogStore, MetaRaftStateMachine};
        use std::sync::mpsc;
        let step = std::time::Duration::from_millis(200);
        let store = new_store();
        let raft = Raft::new(
            5,
            Arc::new(openraft::Config::default().validate().unwrap()),
            TlsRaftNetworkFactory::new(5, PeerDirectory::new(), None, &store),
            MetaRaftLogStore::new(store.clone()),
            MetaRaftStateMachine::new(store.clone()),
        )
        .await
        .unwrap();
        let handler = Arc::new(RaftPeerHandler::new(5, raft, &store));
        let whole = whole_snapshot(6, 1, 10);
        // The vote is saved before the storage is held.
        handler.handle_append(heartbeat(whole.vote)).await.unwrap();

        let (held, holds) = mpsc::channel();
        let (finish, finished) = mpsc::channel::<()>();
        let holder = std::thread::spawn(move || {
            store.with_storage(|_| {
                held.send(()).unwrap();
                finished
                    .recv_timeout(std::time::Duration::from_secs(60))
                    .is_ok()
            })
        });
        holds.recv().unwrap();
        let install = tokio::spawn({
            let (handler, whole) = (Arc::clone(&handler), whole.clone());
            async move { handler.handle_install(whole).await }
        });
        while handler.checks.available_permits() > 0 {
            assert!(!install.is_finished(), "it was not checked");
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        }
        // The raft core answers until it has the snapshot. Then it waits for the
        // storage as well.
        while tokio::time::timeout(step, handler.held_vote())
            .await
            .is_ok()
        {
            assert!(!install.is_finished(), "it did not wait for the storage");
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        }
        let free = handler.checks.available_permits();
        let _ = finish.send(());
        assert!(holder.join().unwrap(), "the storage was held to the end");
        assert_eq!(free, 0, "another snapshot could be checked");
        assert_eq!(install.await.unwrap().unwrap().vote, whole.vote);
        assert_eq!(handler.checks.available_permits(), 1);
    }

    /// `request` with this part of its data.
    fn part_of(
        request: &PeerInstallRequest,
        range: std::ops::Range<usize>,
        done: bool,
    ) -> PeerInstallRequest {
        PeerInstallRequest {
            offset: range.start as u64,
            data: request.data[range].to_vec(),
            done,
            ..request.clone()
        }
    }

    /// A last part that waits for its check has not taken the snapshot out of
    /// the receiver yet. Only the leader waits.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn one_snapshot_is_checked_at_a_time() {
        let node = new_node().await;
        let handler = node.peer_handler.as_ref();
        let whole = whole_snapshot(6, 1, 10);
        handler.handle_append(heartbeat(whole.vote)).await.unwrap();
        let running = Arc::clone(&handler.checks).acquire_owned().await.unwrap();
        // Parts that are not the last one do not wait.
        let first = part_of(&whole, 0..50, false);
        handler.handle_install(first).await.unwrap();
        let end = whole.data.len();
        let mut last = handler.handle_install(part_of(&whole, 50..end, true));
        // The raft core answers in order. So `last` has its answers before these,
        // and has come as far as it can.
        for _ in 0..4 {
            tokio::select! {
                biased;
                answer = &mut last => panic!("it did not wait: {answer:?}"),
                held = handler.held_vote() => assert!(held.is_ok()),
            }
        }
        // The first part is still here: this one goes on after it.
        let next = part_of(&whole, 50..60, false);
        handler.handle_install(next).await.unwrap();
        // The leader of a later term does not wait. It comes again.
        let later = whole_snapshot(7, 2, 10);
        let answer = handler.handle_install(later.clone()).await;
        assert!(
            matches!(
                answer,
                Err(TransportError::PeerRefused(PeerRefusal::SnapshotLater))
            ),
            "{answer:?}"
        );
        drop(running);
        assert_eq!(last.await.unwrap().vote, whole.vote);
        assert_eq!(handler.checks.available_permits(), 1);
        let answer = handler.handle_install(later.clone()).await;
        assert_eq!(answer.unwrap().vote, later.vote);
    }

    /// A transfer that nobody finishes is freed by the next message, whatever it
    /// is. The leader gets answers only.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn every_message_frees_an_old_transfer() {
        let node = new_node().await;
        let handler = node.peer_handler.as_ref();
        let whole = whole_snapshot(6, 1, 10);
        let old = install_from_peer(part_of(&whole, 0..50, false)).unwrap();
        let long_ago = Instant::now() - snapshot_receiver::PATIENCE;
        let begin = |snapshots: &Mutex<SnapshotReceiver>| {
            let mut snapshots = snapshot_receiver::lock(snapshots);
            assert_eq!(snapshots.receive(&old.vote, long_ago, &old), Ok(None));
            assert_eq!(snapshots.count(), 1);
        };
        let count =
            |snapshots: &Mutex<SnapshotReceiver>| snapshot_receiver::lock(snapshots).count();

        begin(&handler.snapshots);
        let vote = PeerVoteRequest {
            vote: HardState {
                term: 5,
                voted_for: Some(MetaNodeId(1)),
                vote_committed: false,
            },
            last_log_id: None,
        };
        handler.handle_vote(vote).await.unwrap();
        assert_eq!(count(&handler.snapshots), 0, "a vote");

        begin(&handler.snapshots);
        handler.handle_append(heartbeat(whole.vote)).await.unwrap();
        assert_eq!(count(&handler.snapshots), 0, "a heartbeat");

        begin(&handler.snapshots);
        let second = part_of(&whole, 50..60, false);
        assert!(handler.handle_install(second).await.is_err(), "too late");
        assert_eq!(count(&handler.snapshots), 0, "a part");

        let store = new_store();
        let mut network = TlsRaftNetworkFactory::new(5, PeerDirectory::new(), None, &store);
        let client = network.new_client(1, &EmptyNode {}).await;
        begin(&store.snapshots);
        let asked = HardState {
            term: 1,
            voted_for: Some(MetaNodeId(5)),
            vote_committed: false,
        };
        client
            .judge_answer(endpoint(1), &asked, &whole.vote)
            .unwrap();
        assert_eq!(count(&store.snapshots), 0, "an answer");
    }

    /// A member configured before it exists is a member that is not there
    /// YET, and must not stop this node from starting (#367).
    ///
    /// Resolution used to happen once, at boot, and a failure was fatal. In a
    /// group whose members are created in parallel that is a startup race:
    /// whoever wins it resolves nobody and exits, and the orchestrator
    /// restarts it until its neighbours happen to have addresses. The pod
    /// events read as a crash-looping node; the cause was a name that had not
    /// been published yet.
    #[tokio::test]
    async fn a_peer_whose_name_does_not_resolve_yet_is_absent_rather_than_fatal() {
        let directory = PeerDirectory::new();
        // A lookup that yields no address, expressed so it yields none
        // ANYWHERE: the name is missing its port, which fails before a
        // resolver is consulted. A name chosen to be absent from DNS is not
        // portable — plenty of resolvers answer for everything, including one
        // this was first written on — and a test that depends on the host's
        // search domains is a test that reports the host.
        directory
            .insert_by_name(
                2,
                "vtop-1.vtop-headless.absent.svc".to_owned(),
                "vtop-1".to_owned(),
            )
            .await;
        assert!(
            directory.get(2).is_none(),
            "a name that does not answer must read as a peer we cannot reach, which \
             the RPC path already knows how to say"
        );
        // And the entry is still THERE, so the next failed RPC re-resolves it
        // rather than finding nothing to look up.
        assert!(
            directory.peers.lock().expect("peers").contains_key(&2),
            "the peer must stay in the directory, or it can never be found later"
        );
    }

    /// A stale address is replaced by whatever the name says now.
    ///
    /// This is the failure itself: a member's pod is replaced, it returns at a
    /// new address, and every surviving member keeps dialling the old one for
    /// the life of its process.
    ///
    /// The "name" here is a literal so the test asserts the re-resolution
    /// machinery rather than the host's resolver — using a real DNS name would
    /// pin this test to the machine it runs on.
    #[tokio::test]
    async fn a_failed_rpc_re_resolves_a_peer_that_moved() {
        let directory = PeerDirectory::new();
        directory
            .insert_by_name(2, "127.0.0.1:9300".to_owned(), "vtop-1".to_owned())
            .await;
        assert_eq!(directory.get(2).expect("resolved").addr, endpoint(9300));

        // The address the peer used to be at, and the throttle wound back so
        // this stands for a lookup a moment later rather than the same one.
        {
            let mut peers = directory.peers.lock().expect("peers");
            let peer = peers.get_mut(&2).expect("peer");
            peer.addr = Some(endpoint(1));
            peer.resolved_at = None;
        }
        directory.re_resolve(2).await;
        assert_eq!(
            directory.get(2).expect("resolved").addr,
            endpoint(9300),
            "the address must come back from the NAME; a directory that trusts what \
             it resolved once can never find a peer that moved"
        );
    }

    /// Re-resolution is throttled, because the thing that triggers it fires
    /// every heartbeat.
    ///
    /// A peer that is genuinely down fails every replication RPC, and each
    /// failure asks for a lookup. Without a floor that is a name query on the
    /// heartbeat interval, forever, for a peer that has not moved.
    #[tokio::test]
    async fn re_resolution_is_throttled_so_a_down_peer_is_not_a_name_query_storm() {
        let directory = PeerDirectory::new();
        directory
            .insert_by_name(2, "127.0.0.1:9300".to_owned(), "vtop-1".to_owned())
            .await;
        {
            let mut peers = directory.peers.lock().expect("peers");
            let peer = peers.get_mut(&2).expect("peer");
            peer.addr = Some(endpoint(1));
            // Resolved just now: inside the floor.
            peer.resolved_at = Some(std::time::Instant::now());
        }
        directory.re_resolve(2).await;
        assert_eq!(
            directory.get(2).expect("resolved").addr,
            endpoint(1),
            "a lookup inside the floor must not have happened at all"
        );

        {
            let mut peers = directory.peers.lock().expect("peers");
            peers.get_mut(&2).expect("peer").resolved_at =
                Some(std::time::Instant::now() - RERESOLVE_INTERVAL * 2);
        }
        directory.re_resolve(2).await;
        assert_eq!(
            directory.get(2).expect("resolved").addr,
            endpoint(9300),
            "and once the floor has passed the peer must be looked up again"
        );
    }

    /// A peer given as an address has no name to be looked up from, and asking
    /// must be a no-op rather than an erasure.
    ///
    /// The deterministic harnesses insert peers this way. Treating a missing
    /// name as "resolve to nothing" would empty their directory on the first
    /// RPC that failed for any other reason.
    #[tokio::test]
    async fn a_peer_given_as_a_literal_address_is_left_exactly_as_it_was() {
        let directory = PeerDirectory::new();
        directory.insert(
            2,
            PeerEndpoint {
                addr: endpoint(9300),
                server_name: "vtop-1".to_owned(),
            },
        );
        directory.re_resolve(2).await;
        assert_eq!(
            directory.get(2).expect("still there").addr,
            endpoint(9300),
            "there is nothing to re-resolve from, so there is nothing to change"
        );
    }

    /// A resolver that fails leaves the last known address standing.
    ///
    /// A hiccup in name resolution is not evidence that a peer moved, and
    /// replacing a working address with nothing would turn it into an
    /// unreachable member for as long as the hiccup lasted.
    #[tokio::test]
    async fn a_failed_lookup_does_not_erase_the_address_that_was_working() {
        let directory = PeerDirectory::new();
        directory
            .insert_by_name(2, "127.0.0.1:9300".to_owned(), "vtop-1".to_owned())
            .await;
        {
            let mut peers = directory.peers.lock().expect("peers");
            let peer = peers.get_mut(&2).expect("peer");
            // Port-less again, for the same portability reason as above.
            peer.host = Some("vtop-1.absent.svc".to_owned());
            peer.resolved_at = None;
        }
        directory.re_resolve(2).await;
        assert_eq!(
            directory.get(2).expect("still there").addr,
            endpoint(9300),
            "a name that stopped answering must not cost us the address that did"
        );
    }

    /// A handler for a peer server whose Raft RPCs this test never sends.
    struct Unused;

    #[async_trait]
    impl PeerRpcHandler for Unused {
        async fn handle_vote(&self, _: PeerVoteRequest) -> TransportResult<PeerVoteResponse> {
            Err(TransportError::Protocol("unused".into()))
        }
        async fn handle_append(&self, _: PeerAppendRequest) -> TransportResult<PeerAppendResponse> {
            Err(TransportError::Protocol("unused".into()))
        }
        async fn handle_install(
            &self,
            _: PeerInstallRequest,
        ) -> TransportResult<PeerInstallResponse> {
            Err(TransportError::Protocol("unused".into()))
        }
    }

    /// Review of #758: the live probe asks a real peer server over the peer
    /// plane, through the directory, and maps every outcome: an answer, a
    /// member with no address, and a member whose port answers nothing.
    #[tokio::test]
    async fn the_member_probe_asks_over_the_peer_plane() {
        use crate::versions::MemberVersion;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = crate::transport::peer::PeerServer::plaintext(MetaNodeId(2), Arc::new(Unused));
        let task = tokio::spawn(async move {
            let _ = server.serve(listener).await;
        });
        let closed = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let closed_addr = closed.local_addr().unwrap();
        drop(closed);

        let directory = PeerDirectory::new();
        for (id, addr) in [(2, addr), (4, closed_addr)] {
            directory.insert(
                id,
                PeerEndpoint {
                    addr,
                    server_name: "localhost".to_owned(),
                },
            );
        }
        let probe = TlsRaftNetworkFactory::new(1, directory, None, &new_store()).member_probe();
        assert_eq!(
            probe.ask(MetaNodeId(2)).await,
            MemberVersion::Reported {
                node_id: MetaNodeId(2),
                release: env!("CARGO_PKG_VERSION").to_owned(),
                supported_feature_level: crate::command::SUPPORTED_FEATURE_LEVEL,
            }
        );
        assert!(matches!(
            probe.ask(MetaNodeId(3)).await,
            MemberVersion::Unreachable(reason) if reason.contains("no peer address")
        ));
        assert!(matches!(
            probe.ask(MetaNodeId(4)).await,
            MemberVersion::Unreachable(_)
        ));
        task.abort();
    }

    /// A peer server that takes every request and never answers it: a peer on
    /// a host too loaded to reply inside the heartbeat deadline.
    struct Silent;

    #[async_trait]
    impl PeerRpcHandler for Silent {
        async fn handle_vote(&self, _: PeerVoteRequest) -> TransportResult<PeerVoteResponse> {
            std::future::pending().await
        }
        async fn handle_append(&self, _: PeerAppendRequest) -> TransportResult<PeerAppendResponse> {
            std::future::pending().await
        }
        async fn handle_install(
            &self,
            _: PeerInstallRequest,
        ) -> TransportResult<PeerInstallResponse> {
            std::future::pending().await
        }
    }

    /// A peer that answers with what the test says.
    struct Answers(Mutex<PeerAppendResponse>);

    impl Answers {
        fn set(&self, answer: &PeerAppendResponse) {
            *self.0.lock().unwrap() = answer.clone();
        }

        fn vote(&self) -> HardState {
            match &*self.0.lock().unwrap() {
                PeerAppendResponse::HigherVote(vote) => *vote,
                other => panic!("no vote in {other:?}"),
            }
        }
    }

    #[async_trait]
    impl PeerRpcHandler for Answers {
        async fn handle_vote(&self, _: PeerVoteRequest) -> TransportResult<PeerVoteResponse> {
            Ok(PeerVoteResponse {
                vote: self.vote(),
                vote_granted: false,
                last_log_id: None,
            })
        }
        async fn handle_append(&self, _: PeerAppendRequest) -> TransportResult<PeerAppendResponse> {
            Ok(self.0.lock().unwrap().clone())
        }
        async fn handle_install(
            &self,
            _: PeerInstallRequest,
        ) -> TransportResult<PeerInstallResponse> {
            Ok(PeerInstallResponse { vote: self.vote() })
        }
    }

    /// Node 1 leads term 5 and gets answers of node 2. One that cannot be right
    /// counts as no answer, to each of the three requests. openraft then asks
    /// again after a short pause.
    #[tokio::test]
    async fn an_answer_that_cannot_be_right_is_no_answer() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let directory = PeerDirectory::new();
        directory.insert(
            2,
            PeerEndpoint {
                addr: listener.local_addr().unwrap(),
                server_name: "localhost".to_owned(),
            },
        );
        let node = Arc::new(Answers(Mutex::new(PeerAppendResponse::Success)));
        let server = crate::transport::peer::PeerServer::plaintext(MetaNodeId(2), node.clone());
        let task = tokio::spawn(async move {
            let _ = server.serve(listener).await;
        });
        let store = new_store();
        store.votes.saved(&HardState {
            term: 5,
            voted_for: Some(MetaNodeId(1)),
            vote_committed: true,
        });
        let mut network = TlsRaftNetworkFactory::new(1, directory, None, &store)
            .new_client(2, &EmptyNode {})
            .await;
        let option = || RPCOption::new(std::time::Duration::from_secs(10));
        let partly =
            |term, index| PeerAppendResponse::PartialSuccess(Some(WireLogId { term, index }));
        let has = |term, node, vote_committed| {
            PeerAppendResponse::HigherVote(HardState {
                term,
                voted_for: Some(MetaNodeId(node)),
                vote_committed,
            })
        };

        // The entry before is number 4 in the files.
        let entries = || -> AppendEntriesRequest<MetaRaftTypeConfig> {
            AppendEntriesRequest {
                vote: Vote::new_committed(5, 1),
                prev_log_id: Some(crate::raft::convert::raft_log_id(4, 3)),
                entries: Vec::new(),
                leader_commit: None,
            }
        };
        let candidate = || -> VoteRequest<NodeId> {
            VoteRequest {
                vote: Vote::new(5, 1),
                last_log_id: None,
            }
        };
        let snapshot = || -> InstallSnapshotRequest<MetaRaftTypeConfig> {
            InstallSnapshotRequest {
                vote: Vote::new_committed(5, 1),
                meta: SnapshotMeta::default(),
                offset: 0,
                data: Vec::new(),
                done: true,
            }
        };

        for (answer, fits) in [
            (PeerAppendResponse::Success, true),
            (PeerAppendResponse::Conflict, true),
            (partly(4, 4), true),
            (has(6, 3, false), true),
            (partly(5, 3), false),
            (has(5, 3, false), false),
            (has(6, 1, false), false),
            (has(6, 1, true), false),
            (has(u64::MAX, 3, false), false),
        ] {
            node.set(&answer);
            let outcome = network.append_entries(entries(), option()).await;
            match (&outcome, fits) {
                (Ok(_), true) | (Err(RPCError::Unreachable(_)), false) => {}
                _ => panic!("entries, {answer:?}: {outcome:?}"),
            }
        }

        // The vote of the request is not refused, and neither is a later one of
        // another node. As a leader this node has no use for an answer to the
        // candidate it was.
        for (answer, fits_candidate, fits) in [
            (has(5, 1, false), true, true),
            (has(5, 1, true), false, true),
            (has(6, 3, false), true, true),
            (has(6, 1, false), false, false),
            (has(6, 1, true), false, false),
            (has(u64::MAX, 3, false), false, false),
        ] {
            node.set(&answer);
            let outcome = network.vote(candidate(), option()).await;
            match (&outcome, fits_candidate) {
                (Ok(_), true) | (Err(RPCError::Unreachable(_)), false) => {}
                _ => panic!("a vote, {answer:?}: {outcome:?}"),
            }
            let outcome = network.install_snapshot(snapshot(), option()).await;
            match (&outcome, fits) {
                (Ok(_), true) | (Err(RPCError::Unreachable(_)), false) => {}
                _ => panic!("a snapshot, {answer:?}: {outcome:?}"),
            }
        }

        // The election is over, so openraft ignores this one and stays at term 5.
        // But the vote of term 7 is remembered now, and term 6 is below it.
        node.set(&has(7, 3, true));
        network.vote(candidate(), option()).await.unwrap();
        for vote_committed in [false, true] {
            node.set(&has(6, 1, vote_committed));
            let outcome = network.append_entries(entries(), option()).await;
            assert!(
                matches!(outcome, Err(RPCError::Unreachable(_))),
                "entries: {outcome:?}"
            );
            let outcome = network.vote(candidate(), option()).await;
            assert!(
                matches!(outcome, Err(RPCError::Unreachable(_))),
                "a vote: {outcome:?}"
            );
            let outcome = network.install_snapshot(snapshot(), option()).await;
            assert!(
                matches!(outcome, Err(RPCError::Unreachable(_))),
                "a snapshot: {outcome:?}"
            );
        }
        task.abort();
    }

    /// A warning has its own key for each node, and is written once in ten seconds
    /// for one. So a second one right after it shows whether there was a first.
    /// The numbers of the nodes here are in no other test.
    #[tokio::test]
    async fn only_an_answer_that_is_not_late_is_warned_about() {
        let store = new_store();
        let vote = |term| HardState {
            term,
            voted_for: Some(MetaNodeId(1)),
            vote_committed: false,
        };
        // This node asked in term 5, and has voted for itself again since.
        store.votes.saved(&vote(6));
        let mut network = TlsRaftNetworkFactory::new(1, PeerDirectory::new(), None, &store);
        for (target, answer, is_late) in [(7_601, vote(6), true), (7_602, vote(7), false)] {
            let client = network.new_client(target, &EmptyNode {}).await;
            let judged = client.judge_answer(endpoint(1), &vote(5), &answer);
            let unwarned = crate::transport::warn_rate_limited(
                &format!("peer-answer-refused:{target}"),
                "a test asks whether there was a warning",
            );
            match (&judged, is_late) {
                (
                    Err(TransportError::PeerRefused(PeerRefusal::AnswerAboveRequest { .. })),
                    true,
                )
                | (Err(TransportError::PeerRefused(PeerRefusal::NamesThisNode { .. })), false) => {}
                _ => panic!("node {target}: {judged:?}"),
            }
            assert_eq!(
                unwarned, is_late,
                "whether nothing warned about node {target}"
            );
        }
    }

    fn empty_append() -> AppendEntriesRequest<MetaRaftTypeConfig> {
        AppendEntriesRequest {
            vote: Vote::new_committed(1, 1),
            prev_log_id: None,
            entries: Vec::new(),
            leader_commit: None,
        }
    }

    /// A heartbeat that runs out its deadline is a timeout; only a peer that
    /// cannot be reached at all is unreachable.
    ///
    /// openraft retries a timed-out append on the next heartbeat but sends
    /// nothing to an unreachable peer for a whole backoff. Reporting every
    /// slow heartbeat as unreachable silenced a live follower past its
    /// election timeout, and its campaign deposed the leader (chaos campaign
    /// run 48055993244, scenario 07, runs 865 and 1383). Before the fix the
    /// first assertion failed: the slow peer came back `Unreachable`.
    #[tokio::test]
    async fn a_heartbeat_past_its_deadline_is_a_timeout_and_a_refused_one_is_unreachable() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = crate::transport::peer::PeerServer::plaintext(MetaNodeId(2), Arc::new(Silent));
        let task = tokio::spawn(async move {
            let _ = server.serve(listener).await;
        });
        let closed = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let closed_addr = closed.local_addr().unwrap();
        drop(closed);

        let directory = PeerDirectory::new();
        for (id, addr) in [(2, addr), (3, closed_addr)] {
            directory.insert(
                id,
                PeerEndpoint {
                    addr,
                    server_name: "localhost".to_owned(),
                },
            );
        }
        let mut factory = TlsRaftNetworkFactory::new(1, directory, None, &new_store());
        let deadline = std::time::Duration::from_millis(60);

        let mut slow = factory.new_client(2, &EmptyNode {}).await;
        match slow
            .append_entries(empty_append(), RPCOption::new(deadline))
            .await
        {
            Err(RPCError::Timeout(timeout)) => assert_eq!(
                (timeout.action, timeout.id, timeout.target, timeout.timeout),
                (RPCTypes::AppendEntries, 1, 2, deadline),
                "the timeout must name the exchange, both ends and the deadline"
            ),
            other => panic!(
                "a heartbeat with no answer inside its {deadline:?} deadline must be a \
                 Timeout, which openraft retries on the next heartbeat, not a reason to \
                 stop sending to a live follower; got {other:?}"
            ),
        }

        let snapshot_chunk: InstallSnapshotRequest<MetaRaftTypeConfig> = InstallSnapshotRequest {
            vote: Vote::new_committed(1, 1),
            meta: SnapshotMeta::default(),
            offset: 0,
            data: Vec::new(),
            done: true,
        };
        let snapshot_outcome = slow
            .install_snapshot(snapshot_chunk, RPCOption::new(deadline))
            .await;
        match snapshot_outcome {
            Err(RPCError::Timeout(timeout)) => assert_eq!(
                (timeout.action, timeout.target),
                (RPCTypes::InstallSnapshot, 2),
                "the timeout must name the snapshot exchange and its target"
            ),
            other => panic!(
                "a snapshot chunk with no answer inside its {deadline:?} deadline must be a \
                 Timeout too (review of #991); got {other:?}"
            ),
        }

        let mut refused = factory.new_client(3, &EmptyNode {}).await;
        let outcome = refused
            .append_entries(empty_append(), RPCOption::new(deadline))
            .await;
        assert!(
            matches!(outcome, Err(RPCError::Unreachable(_))),
            "a refused connection is a peer that cannot be reached; got {outcome:?}"
        );
        task.abort();
    }

    /// Only the last piece waits for the install. Another one is given up while
    /// the member would still take it.
    #[test]
    fn a_piece_is_given_up_sooner_than_an_install() {
        let install = SNAPSHOT_INSTALL_TIMEOUT;
        assert!(
            snapshot_deadline(true, install) > install,
            "openraft's own limit has to end the wait for an install"
        );
        assert_eq!(
            snapshot_deadline(false, install),
            crate::transport::limit::DEFAULT_HANDSHAKE_DEADLINE
        );
        let short = std::time::Duration::from_millis(60);
        assert_eq!(snapshot_deadline(false, short), short);
    }

    /// After an unreachable peer, replication tries again well inside the
    /// follower's election timeout.
    ///
    /// The follower hears nothing for the failed exchange's deadline (the
    /// heartbeat interval), then the backoff, then up to one openraft tick
    /// (one and a half heartbeat intervals) before the next heartbeat leaves.
    /// openraft's default backoff is 500 ms, so with the default timers that
    /// silence was up to 650 ms, past even the longest election timeout a
    /// follower can draw (600 ms): one failed heartbeat was enough for it to
    /// campaign. Before the fix the pause was that 500 ms and failed the sum
    /// below.
    #[tokio::test]
    async fn an_unreachable_peer_is_retried_inside_one_election_timeout() {
        let timers = crate::raft::node::MetaNodeTimers::default();
        let heartbeat = std::time::Duration::from_millis(timers.heartbeat_interval_ms);
        let election_min = std::time::Duration::from_millis(timers.election_timeout_min_ms);

        let default_pause = TlsRaftNetworkFactory::new(1, PeerDirectory::new(), None, &new_store())
            .new_client(2, &EmptyNode {})
            .await
            .backoff()
            .next()
            .expect("the backoff never runs out");
        assert_eq!(
            default_pause, DEFAULT_UNREACHABLE_BACKOFF,
            "a factory nobody configured must use the documented default"
        );
        // A value distinct from the default, so this proves the setting is
        // what the network hands openraft (review of #991).
        let chosen = std::time::Duration::from_millis(25);
        let chosen_pause = TlsRaftNetworkFactory::new(1, PeerDirectory::new(), None, &new_store())
            .with_unreachable_backoff(chosen)
            .new_client(2, &EmptyNode {})
            .await
            .backoff()
            .next()
            .expect("the backoff never runs out");
        assert_eq!(
            chosen_pause, chosen,
            "the backoff a node sets must be the one openraft is given"
        );

        // The default, and what `start_meta_node` sets (the heartbeat
        // interval), both leave a follower less than one election timeout
        // without a heartbeat.
        for (which, pause) in [("the default", default_pause), ("a node's", heartbeat)] {
            let silence = heartbeat + pause + heartbeat * 3 / 2;
            assert!(
                silence < election_min,
                "{which} backoff of {pause:?} leaves a follower {silence:?} without a \
                 heartbeat after one failed exchange, not less than the {election_min:?} \
                 shortest election timeout"
            );
        }
    }
}
