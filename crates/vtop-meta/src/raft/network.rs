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
use crate::raft::type_config::{MetaRaftTypeConfig, NodeId};
use crate::storage::hardstate::HardState;
use crate::transport::peer::{PeerClient, PeerRpcHandler};
use crate::transport::tls::TlsMaterial;
use crate::transport::wire::{
    PeerAppendRequest, PeerAppendResponse, PeerInstallRequest, PeerInstallResponse,
    PeerVoteRequest, PeerVoteResponse, TransportError, TransportResult, WireLogId,
};
use async_trait::async_trait;
use openraft::error::{RPCError, RaftError, Timeout, Unreachable};
use openraft::network::{Backoff, RPCOption, RPCTypes, RaftNetwork, RaftNetworkFactory};
use openraft::raft::{
    AppendEntriesRequest, AppendEntriesResponse, InstallSnapshotRequest, InstallSnapshotResponse,
    VoteRequest, VoteResponse,
};
use openraft::{EmptyNode, Raft, SnapshotMeta, StoredMembership, Vote};
use std::collections::BTreeMap;
use std::io;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};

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
    pub fn new(source: NodeId, directory: PeerDirectory, material: Option<TlsMaterial>) -> Self {
        Self {
            directory,
            material: material.map(|material| Arc::new(TlsMaterialOwned::from_material(material))),
            source,
            unreachable_backoff: DEFAULT_UNREACHABLE_BACKOFF,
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
        }
    }
}

pub struct TlsRaftNetwork {
    directory: PeerDirectory,
    material: Option<Arc<TlsMaterialOwned>>,
    source: NodeId,
    target: NodeId,
    unreachable_backoff: std::time::Duration,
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
pub struct RaftPeerHandler {
    raft: MemRaft,
}

impl RaftPeerHandler {
    pub fn new(raft: MemRaft) -> Self {
        Self { raft }
    }
}

#[async_trait]
impl PeerRpcHandler for RaftPeerHandler {
    async fn handle_vote(&self, request: PeerVoteRequest) -> TransportResult<PeerVoteResponse> {
        let rpc = vote_req_from_wire(request)?;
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
        let rpc = append_from_peer(request)?;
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
        let rpc = install_from_peer(request)?;
        let response = self
            .raft
            .install_snapshot(rpc)
            .await
            .map_err(|error| TransportError::Protocol(error.to_string()))?;
        install_to_peer(response)
    }
}

// ---------------------------------------------------------------------------
// Field-by-field converts (openraft ↔ wire)
// ---------------------------------------------------------------------------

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

fn vote_req_to_wire(rpc: &VoteRequest<NodeId>) -> TransportResult<PeerVoteRequest> {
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

fn vote_resp_from_wire(response: PeerVoteResponse) -> TransportResult<VoteResponse<NodeId>> {
    Ok(VoteResponse {
        vote: vote_from_wire(response.vote)?,
        vote_granted: response.vote_granted,
        last_log_id: raft_log_id(response.last_log_id)?,
    })
}

fn append_to_wire(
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

fn append_from_wire(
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

fn install_to_wire(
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

fn install_from_wire(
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
        let probe = TlsRaftNetworkFactory::new(1, directory, None).member_probe();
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
        let mut factory = TlsRaftNetworkFactory::new(1, directory, None);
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

        let default_pause = TlsRaftNetworkFactory::new(1, PeerDirectory::new(), None)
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
        let chosen_pause = TlsRaftNetworkFactory::new(1, PeerDirectory::new(), None)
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
