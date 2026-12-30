//! Framed mTLS peer connection and request/response exchange.
//!
//! A connection is one TCP+TLS session that carries VTPM request/response
//! pairs. The [`crate::raft::network`] adapter opens a short-lived
//! connection per RPC in this slice (no connection pool yet).

use super::limit::{ConnectionLimit, DEFAULT_MAX_PEER_CONNECTIONS};
use super::maybe_tls::{
    judge_dialect, tls_handshake_hint, warn_rate_limited, DialectVerdict, MaybeTls,
};
use super::refusal::PeerRefusal;
use super::tls::{assert_peer_identity, server_name, TlsMaterial};
use super::wire::{
    read_frame, write_frame, PeerAppendRequest, PeerAppendResponse, PeerInstallRequest,
    PeerInstallResponse, PeerVersionRequest, PeerVersionResponse, PeerVoteRequest,
    PeerVoteResponse, TransportError, TransportResult, VtpmFrame, KIND_APPEND_REQ,
    KIND_APPEND_RESP, KIND_INSTALL_REQ, KIND_INSTALL_RESP, KIND_PEER_VERSION_REQ,
    KIND_PEER_VERSION_RESP, KIND_VOTE_REQ, KIND_VOTE_RESP,
};
use crate::keys::MetaNodeId;
use crate::storage::hardstate::HardState;
use async_trait::async_trait;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use tokio::net::{TcpListener, TcpStream};
use tokio_rustls::{TlsAcceptor, TlsConnector};

/// Application handler for peer RPCs (implemented by the raft adapter).
#[async_trait]
pub trait PeerRpcHandler: Send + Sync {
    async fn handle_vote(&self, request: PeerVoteRequest) -> TransportResult<PeerVoteResponse>;
    async fn handle_append(
        &self,
        request: PeerAppendRequest,
    ) -> TransportResult<PeerAppendResponse>;
    async fn handle_install(
        &self,
        request: PeerInstallRequest,
    ) -> TransportResult<PeerInstallResponse>;
}

/// How far a PLAINTEXT peer endpoint may be reachable.
///
/// Same shape as the admin plane's (#294 slice 1), deliberately: two planes
/// that make the same decision should not make it two different ways.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum PlaintextExposure {
    /// The default, and a refusal rather than a warning: loopback or nothing.
    LoopbackOnly,
    /// Explicitly acknowledged at the call site.
    AnyInterface,
}

/// Accept peer connections and dispatch VTPM RPCs to `handler`.
///
/// mTLS by default. Plaintext is possible (#294 slice 2) and costs something
/// specific that the admin plane's plaintext did not: see
/// [`PeerServer::plaintext`].
pub struct PeerServer {
    /// `None` means plaintext. Not "TLS we failed to build" — the two want
    /// opposite defaults, so the absence is constructed deliberately or not
    /// at all.
    acceptor: Option<TlsAcceptor>,
    local_id: MetaNodeId,
    handler: Arc<dyn PeerRpcHandler>,
    exposure: PlaintextExposure,
    /// How many connections are served at once (#732, M6).
    limit: Arc<ConnectionLimit>,
}

impl PeerServer {
    pub fn new(
        material: TlsMaterial,
        local_id: MetaNodeId,
        handler: Arc<dyn PeerRpcHandler>,
    ) -> TransportResult<Self> {
        Ok(Self {
            acceptor: Some(super::tls::build_server_acceptor(material)?),
            local_id,
            handler,
            exposure: PlaintextExposure::LoopbackOnly,
            limit: Arc::new(ConnectionLimit::meta_peer(DEFAULT_MAX_PEER_CONNECTIONS)),
        })
    }

    /// A peer endpoint with NO TLS, on loopback only (#294 slice 2).
    ///
    /// # What this gives up, which is more than confidentiality
    ///
    /// On this plane the certificate CN is a Raft SAFETY input, not merely an
    /// authorization one. Every peer RPC carries a claimed sender in
    /// `HardState.voted_for`, and [`assert_sender_identity`] cross-checks it
    /// against the CN the connection authenticated. That check is what makes
    /// membership mean anything: without it a peer can assert it is node 1,
    /// vote as node 1, and append entries as node 1.
    ///
    /// With no TLS there is no certificate, so there is no CN, so there is
    /// nothing to cross-check against. The sender becomes SELF-ASSERTED and
    /// the group's integrity rests entirely on network isolation. That is what
    /// a plaintext etcd or Kafka development cluster does, and it is defensible
    /// — but only when it is stated rather than discovered, which is why this
    /// is a separate constructor, why the default is loopback, and why the
    /// skipped check below says UNVERIFIED out loud instead of quietly
    /// returning `Ok`.
    ///
    /// Loopback bounds the blast radius to the machine. For a routable address
    /// you must say so with [`PeerServer::plaintext_on_any_interface`].
    pub fn plaintext(local_id: MetaNodeId, handler: Arc<dyn PeerRpcHandler>) -> Self {
        Self {
            acceptor: None,
            local_id,
            handler,
            exposure: PlaintextExposure::LoopbackOnly,
            limit: Arc::new(ConnectionLimit::meta_peer(DEFAULT_MAX_PEER_CONNECTIONS)),
        }
    }

    /// Plaintext peer traffic on a NON-LOOPBACK address, acknowledged
    /// explicitly.
    ///
    /// Separate constructor rather than a boolean, because the risk deserves a
    /// name at the call site. This is the certificate-free multi-node cluster
    /// — the shape the compose lab wants — and it means any host that can
    /// reach this port can join the Raft group as any node id, vote in
    /// elections, and append entries. There is no check left that would
    /// notice.
    ///
    /// Legitimate on a trusted segment or inside a sidecar mesh that provides
    /// the authentication this plane is giving up. Nothing about the
    /// configuration would otherwise say so, which is why the default refuses.
    pub fn plaintext_on_any_interface(
        local_id: MetaNodeId,
        handler: Arc<dyn PeerRpcHandler>,
    ) -> Self {
        let mut server = Self::plaintext(local_id, handler);
        server.exposure = PlaintextExposure::AnyInterface;
        server
    }

    /// Serve at most `max` connections at once (#732, M6); the default is
    /// [`DEFAULT_MAX_PEER_CONNECTIONS`]. A connection over the cap is closed
    /// at accept and counted on [`PeerServer::connection_limit`].
    pub fn with_max_connections(mut self, max: usize) -> Self {
        self.limit = Arc::new(
            ConnectionLimit::meta_peer(max)
                .with_handshake_deadline(self.limit.handshake_deadline())
                .with_idle_limit(self.limit.idle_limit()),
        );
        self
    }

    /// Close a connection that has not sent its first request within
    /// `deadline` of accept (default
    /// [`super::limit::DEFAULT_HANDSHAKE_DEADLINE`]), so a silent socket
    /// cannot hold a slot.
    pub fn with_handshake_deadline(mut self, deadline: Duration) -> Self {
        self.limit = Arc::new(
            ConnectionLimit::meta_peer(self.limit.max())
                .with_handshake_deadline(deadline)
                .with_idle_limit(self.limit.idle_limit()),
        );
        self
    }

    /// Close a served connection after `limit` without a request (default
    /// [`super::limit::DEFAULT_IDLE_LIMIT`]), so an idle client cannot hold a
    /// slot.
    pub fn with_idle_limit(mut self, limit: Duration) -> Self {
        self.limit = Arc::new(
            ConnectionLimit::meta_peer(self.limit.max())
                .with_handshake_deadline(self.limit.handshake_deadline())
                .with_idle_limit(limit),
        );
        self
    }

    /// The cap and its refusal count, for the node's metrics.
    pub fn connection_limit(&self) -> Arc<ConnectionLimit> {
        Arc::clone(&self.limit)
    }

    /// Serve until the listener is closed. Spawns one task per accepted
    /// connection, up to the connection cap. Not deterministic under
    /// wall-clock scheduling.
    pub async fn serve(self, listener: TcpListener) -> TransportResult<()> {
        // CHECKED AT BIND TIME, not per connection: the question is about the
        // address this endpoint is reachable on, and answering it once means a
        // misconfigured deployment fails to start rather than serving until
        // the first unwanted peer arrives (#294 slice 1 set this pattern).
        if self.acceptor.is_none() {
            let bound = listener.local_addr()?;
            if self.exposure == PlaintextExposure::LoopbackOnly && !bound.ip().is_loopback() {
                return Err(TransportError::Identity(format!(
                    "refusing to serve a plaintext peer endpoint on {bound}: it is not a \
                     loopback address, and a plaintext peer endpoint has no certificate and \
                     therefore no verified sender — any host that can reach this port could \
                     join the Raft group as any node id, vote in elections, and append \
                     entries. Bind to 127.0.0.1 for local use, enable TLS to expose it, or \
                     construct the server with `plaintext_on_any_interface` if that is \
                     genuinely intended."
                )));
            }
            // Every time, not once per process: silence makes "no policy"
            // indistinguishable from a policy that happens to permit what is
            // being observed.
            crate::stderr_line!(
                "warning: metadata peer endpoint {bound} is PLAINTEXT: peer requests carry no \
                 certificate, so the Raft sender in each request is SELF-ASSERTED and cannot be \
                 verified. Group membership rests entirely on network isolation."
            );
        }
        loop {
            let (tcp, peer_addr) = super::accept::accept_retrying(
                "metadata peer listener",
                super::accept::ACCEPT_RETRY_DELAY,
                || listener.accept(),
            )
            .await;
            super::no_delay("metadata peer listener", tcp.set_nodelay(true));
            // Over the cap: closed now, before the handshake, and counted.
            let Some(slot) = self.limit.admit(peer_addr) else {
                drop(tcp);
                continue;
            };
            let acceptor = self.acceptor.clone();
            let handler = Arc::clone(&self.handler);
            let local_id = self.local_id;
            let limit = Arc::clone(&self.limit);
            tokio::spawn(async move {
                let _slot = slot;
                if let Err(error) =
                    serve_connection(acceptor, tcp, handler, local_id, &limit, peer_addr).await
                {
                    tracing_peer_error(peer_addr, error);
                }
            });
        }
    }
}

fn tracing_peer_error(peer: SocketAddr, error: TransportError) {
    // Avoid a tracing dependency in this crate; operators wire structured
    // logs at the process boundary. Most connection errors are transient and
    // stay quiet. One is not (#554): a frame this build cannot decode
    // because a NEWER leader sent a command kind it does not know. That is a
    // voter that can append nothing more until it is upgraded, and it used to
    // fail without a word while the leader saw only an unreachable peer. It
    // is said on stderr, at most once per interval - the leader retries
    // continuously.
    if from_newer_release(&error) && peer_newer_warning_due() {
        crate::stderr_line!(
            "metadata peer {peer} sent a frame this build cannot decode ({error}): it runs a \
             newer release. This voter can append nothing more until it is upgraded too; \
             finish the rollout of the metadata tier"
        );
    }
}

/// Whether a peer error is the signature of a NEWER release: a checksum-valid
/// frame of a kind or tag this build does not know, or a higher frame
/// version. Only a higher version qualifies - a lower or garbage one is not
/// something an upgrade fixes (review).
pub(super) fn from_newer_release(error: &TransportError) -> bool {
    match error {
        TransportError::Codec(codec) => crate::storage::is_newer_format(codec),
        TransportError::BadVersion(version) => *version > super::wire::VTPM_VERSION,
        _ => false,
    }
}

/// At most one newer-release warning per interval, process-wide.
fn peer_newer_warning_due() -> bool {
    use std::sync::atomic::{AtomicU64, Ordering};
    const INTERVAL_SECS: u64 = 30;
    static LAST: AtomicU64 = AtomicU64::new(0);
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_secs());
    let last = LAST.load(Ordering::Relaxed);
    if last != 0 && now.saturating_sub(last) < INTERVAL_SECS {
        return false;
    }
    LAST.compare_exchange(last, now.max(1), Ordering::Relaxed, Ordering::Relaxed)
        .is_ok()
}

async fn serve_connection(
    acceptor: Option<TlsAcceptor>,
    tcp: TcpStream,
    handler: Arc<dyn PeerRpcHandler>,
    local_id: MetaNodeId,
    limit: &ConnectionLimit,
    peer_addr: SocketAddr,
) -> TransportResult<()> {
    // One deadline from accept to the first request (#732): the connection
    // holds a slot, and one that never speaks must not hold it forever.
    let deadline = tokio::time::Instant::now() + limit.handshake_deadline();
    let established = tokio::time::timeout_at(deadline, async {
        // Judged before the handshake or the first frame (#294 slice 6): a
        // peer speaking the other transport is refused by name instead of
        // failing as a bad magic here and a reset there.
        if let DialectVerdict::Refused(message) =
            judge_dialect(&tcp, "peer", "peer_transport", acceptor.is_some()).await?
        {
            return Err(TransportError::CrossMode(message));
        }
        Ok(match acceptor {
            Some(acceptor) => MaybeTls::Tls(Box::new(
                acceptor
                    .accept(tcp)
                    .await
                    .map_err(|error| {
                        TransportError::Tls(format!("peer accept handshake: {error}"))
                    })?
                    .into(),
            )),
            None => MaybeTls::Plain(tcp),
        })
    })
    .await;
    let Ok(established) = established else {
        limit.handshake_expired(peer_addr);
        return Ok(());
    };
    let mut stream = established?;
    // Under mTLS: the chain is authenticated, and the CN→MetaNodeId binding
    // must also match the Raft sender claimed in each request's
    // HardState.voted_for.
    //
    // Under plaintext: there is NO identity. `None` here does not mean the
    // check passed, it means there was nothing to check — see
    // `dispatch_peer_rpc`, which is where that distinction is spent.
    let peer_id = peer_id_from_server_stream(&stream)?;
    let mut first = true;
    loop {
        let read = if std::mem::take(&mut first) {
            match tokio::time::timeout_at(deadline, read_frame(&mut stream)).await {
                Ok(read) => read,
                Err(_) => {
                    limit.handshake_expired(peer_addr);
                    return Ok(());
                }
            }
        } else {
            match tokio::time::timeout(limit.idle_limit(), read_frame(&mut stream)).await {
                Ok(read) => read,
                Err(_) => {
                    limit.idle_expired(peer_addr);
                    return Ok(());
                }
            }
        };
        let frame = match read {
            Ok(frame) => frame,
            Err(TransportError::Closed) => return Ok(()),
            Err(error) => return Err(error),
        };
        let response = match dispatch_peer_rpc(handler.as_ref(), peer_id, local_id, frame).await {
            Ok(response) => response,
            Err(error) => {
                if let TransportError::PeerRefused(refusal) = &error {
                    let (key, message) =
                        refused_message_warning(local_id, peer_id, peer_addr, refusal);
                    warn_rate_limited(&key, &message);
                }
                return Err(error);
            }
        };
        // A client that does not take its answer holds its slot too.
        let written = write_frame(&mut stream, &response);
        let Ok(written) = tokio::time::timeout(limit.idle_limit(), written).await else {
            limit.idle_expired(peer_addr);
            return Ok(());
        };
        written?;
    }
}

/// The warning for a request that this node refused, and the key its rate is
/// limited by.
///
/// The sender is named by its certificate. A plaintext plane has none, and any
/// peer can claim any node id there, so the address is all that is known: the
/// key is then one for the whole plane, or a peer could fill the table of keys
/// with made-up ids.
///
/// A leader sends the last part of a refused snapshot a few times more, and each
/// of them is refused as well. These have a key of their own, so that they do not
/// take the place of the first reason. So has a snapshot that comes too early.
fn refused_message_warning(
    local_id: MetaNodeId,
    peer_id: Option<MetaNodeId>,
    peer_addr: SocketAddr,
    refusal: &PeerRefusal,
) -> (String, String) {
    let (mut key, sender) = match peer_id {
        Some(id) => (
            format!("peer-request-refused:{id}"),
            format!("the node with the certificate of node {id}, at {peer_addr}"),
        ),
        None => (
            "peer-request-refused".to_owned(),
            format!("an unverified node at {peer_addr} (the peer plane is plaintext)"),
        ),
    };
    if matches!(
        refusal,
        PeerRefusal::SnapshotPart(_) | PeerRefusal::SnapshotLater
    ) {
        key.push_str(":part");
    }
    (
        key,
        format!(
            "metadata node {local_id}: a request from {sender} is refused, and nothing of it is \
             saved: {refusal}"
        ),
    )
}

/// The authenticated peer id, or `None` when the connection carries no TLS.
///
/// `None` is not "the certificate was unreadable" — that is an error, and it
/// stays one. It is "this plane is running plaintext, so no identity exists",
/// which callers must treat as an unverified peer rather than as an
/// authenticated one whose name they failed to read. The two want opposite
/// defaults, which is exactly the distinction `MaybeTls::peer_certificates`
/// documents for the admin plane.
fn peer_id_from_server_stream(stream: &MaybeTls<TcpStream>) -> TransportResult<Option<MetaNodeId>> {
    match stream {
        MaybeTls::Plain(_) => Ok(None),
        MaybeTls::Tls(_) => {
            let leaf = stream
                .peer_certificates()
                .and_then(|c| c.first())
                .ok_or_else(|| {
                    TransportError::Identity("peer presented no certificate".to_owned())
                })?;
            super::tls::meta_node_id_from_cert(leaf).map(Some)
        }
    }
}

/// Cross-check the Raft sender a request claims against the identity the
/// connection authenticated.
///
/// `peer_id` is `None` only on a plaintext plane, and the skip is EXPLICIT
/// rather than a `match` arm that quietly returns `Ok`. The difference matters
/// to a reader more than to the compiler: "the check ran and agreed" and
/// "there was nothing to check against" are opposite facts, and code that
/// renders them identically is how the second gets mistaken for the first.
///
/// On a plaintext plane the sender is UNVERIFIED. Any peer may claim any node
/// id; nothing here can tell. That is the cost recorded on #294 and accepted
/// deliberately (option 2), bounded by loopback unless the operator typed
/// `plaintext_on_any_interface`.
fn assert_sender_identity(
    peer_id: Option<MetaNodeId>,
    local_id: MetaNodeId,
    vote: &HardState,
) -> TransportResult<()> {
    let Some(peer_id) = peer_id else {
        // UNVERIFIED SENDER. No certificate, so no CN, so nothing binds this
        // request's claimed sender to the connection it arrived on.
        return Ok(());
    };
    // A node does not send to itself.
    if peer_id == local_id {
        return Err(TransportError::Identity(format!(
            "the certificate of the sender is one for node {local_id}, and that is this node"
        )));
    }
    match vote.voted_for {
        Some(claimed) if claimed == peer_id => Ok(()),
        Some(claimed) => Err(TransportError::Identity(format!(
            "certificate CN maps to node {peer_id}, but request claims sender {claimed}"
        ))),
        None => Err(TransportError::Identity(
            "peer request HardState is missing voted_for (sender id)".to_owned(),
        )),
    }
}

/// What this build answers when a leader asks what it runs (#706).
pub fn local_version(node_id: MetaNodeId) -> PeerVersionResponse {
    PeerVersionResponse {
        node_id,
        release: env!("CARGO_PKG_VERSION").to_owned(),
        supported_feature_level: crate::command::SUPPORTED_FEATURE_LEVEL,
    }
}

async fn dispatch_peer_rpc(
    handler: &dyn PeerRpcHandler,
    peer_id: Option<MetaNodeId>,
    local_id: MetaNodeId,
    frame: VtpmFrame,
) -> TransportResult<VtpmFrame> {
    match frame.kind {
        KIND_PEER_VERSION_REQ => {
            let request = PeerVersionRequest::decode(&frame.payload)?;
            // The asker must be the node its certificate names, as every
            // other peer request's sender must. Plaintext has no
            // certificate, and the answer is no secret, so it is answered.
            if let Some(peer_id) = peer_id {
                if peer_id != request.from {
                    return Err(TransportError::Identity(format!(
                        "certificate CN maps to node {peer_id}, but the version request \
                         claims sender {}",
                        request.from
                    )));
                }
            }
            Ok(VtpmFrame {
                kind: KIND_PEER_VERSION_RESP,
                payload: local_version(local_id).encode()?,
            })
        }
        KIND_VOTE_REQ => {
            let request = PeerVoteRequest::decode(&frame.payload)?;
            assert_sender_identity(peer_id, local_id, &request.vote)?;
            let response = handler.handle_vote(request).await?;
            Ok(VtpmFrame {
                kind: KIND_VOTE_RESP,
                payload: response.encode()?,
            })
        }
        KIND_APPEND_REQ => {
            let request = PeerAppendRequest::decode(&frame.payload)?;
            assert_sender_identity(peer_id, local_id, &request.vote)?;
            let response = handler.handle_append(request).await?;
            Ok(VtpmFrame {
                kind: KIND_APPEND_RESP,
                payload: response.encode()?,
            })
        }
        KIND_INSTALL_REQ => {
            let request = PeerInstallRequest::decode(&frame.payload)?;
            assert_sender_identity(peer_id, local_id, &request.vote)?;
            let response = handler.handle_install(request).await?;
            Ok(VtpmFrame {
                kind: KIND_INSTALL_RESP,
                payload: response.encode()?,
            })
        }
        other => Err(TransportError::UnexpectedKind(other)),
    }
}

/// Why a member's version could not be read (#706).
#[derive(Debug)]
pub enum VersionAskError {
    /// The member accepted the connection and the request, then closed it
    /// without an answer: a release that predates the question (v0.9.0 and
    /// earlier have no arm for the kind), or one that stopped mid-request.
    NoAnswer,
    /// It could not be reached, or answered with something unreadable.
    Unreachable(TransportError),
}

/// How long a snapshot request may take to connect, handshake included.
///
/// The request itself may take much longer (see `SNAPSHOT_INSTALL_TIMEOUT` in
/// [`crate::raft::network`]). A member that is cut off must not hold the leader
/// for that long, or it would wait for its snapshot after it is back.
const SNAPSHOT_CONNECT_TIMEOUT: Duration = Duration::from_secs(2);

/// Client-side peer RPC helper: connect, exchange one request/response, close.
pub struct PeerClient {
    /// `None` means plaintext, constructed deliberately — never a TLS setup
    /// that failed.
    connector: Option<TlsConnector>,
    server_name: String,
    /// Expected peer MetaNodeId (must match peer leaf CN).
    expected_peer: MetaNodeId,
}

impl PeerClient {
    pub fn new(
        material: TlsMaterial,
        server_name: impl Into<String>,
        expected_peer: MetaNodeId,
    ) -> TransportResult<Self> {
        Ok(Self {
            connector: Some(super::tls::build_client_connector(material)?),
            server_name: server_name.into(),
            expected_peer,
        })
    }

    /// A peer client that speaks to PLAINTEXT peers (#294 slice 2).
    ///
    /// The counterpart to [`PeerServer::plaintext`], and it exists for the
    /// reason slice 1 recorded: a transport that can only be *served* without
    /// TLS is the "looks configurable, isn't" failure this work is meant to
    /// remove. A plaintext group needs both ends.
    ///
    /// `expected_peer` is still taken, and still meaningful — it is who this
    /// client BELIEVES it is dialling, and it is what the address book says.
    /// What changes is that nothing can confirm it: there is no certificate to
    /// compare against, so the belief is unchecked. It is kept rather than
    /// dropped so the two constructors have the same shape and a later slice
    /// can tighten this without changing every call site.
    pub fn plaintext(server_name: impl Into<String>, expected_peer: MetaNodeId) -> Self {
        Self {
            connector: None,
            server_name: server_name.into(),
            expected_peer,
        }
    }

    pub async fn vote(
        &self,
        addr: SocketAddr,
        request: &PeerVoteRequest,
    ) -> TransportResult<PeerVoteResponse> {
        let frame = self
            .round_trip(
                addr,
                VtpmFrame {
                    kind: KIND_VOTE_REQ,
                    payload: request.encode()?,
                },
                KIND_VOTE_RESP,
            )
            .await?;
        Ok(PeerVoteResponse::decode(&frame.payload)?)
    }

    pub async fn append(
        &self,
        addr: SocketAddr,
        request: &PeerAppendRequest,
    ) -> TransportResult<PeerAppendResponse> {
        let frame = self
            .round_trip(
                addr,
                VtpmFrame {
                    kind: KIND_APPEND_REQ,
                    payload: request.encode()?,
                },
                KIND_APPEND_RESP,
            )
            .await?;
        Ok(PeerAppendResponse::decode(&frame.payload)?)
    }

    pub async fn install(
        &self,
        addr: SocketAddr,
        request: &PeerInstallRequest,
    ) -> TransportResult<PeerInstallResponse> {
        let request = VtpmFrame {
            kind: KIND_INSTALL_REQ,
            payload: request.encode()?,
        };
        let mut stream = tokio::time::timeout(SNAPSHOT_CONNECT_TIMEOUT, self.connect(addr))
            .await
            .map_err(|_| {
                TransportError::Io(std::io::Error::new(
                    std::io::ErrorKind::TimedOut,
                    format!("no connection within {SNAPSHOT_CONNECT_TIMEOUT:?}"),
                ))
            })??;
        let frame = exchange(&mut stream, &request, KIND_INSTALL_RESP).await?;
        Ok(PeerInstallResponse::decode(&frame.payload)?)
    }

    /// Ask a member what it runs (#706). A release that predates the
    /// question closes the connection without answering: that surfaces here
    /// as [`TransportError::Closed`] (or a reset), AFTER the connection and
    /// the request were accepted, which is what tells it apart from a member
    /// that could not be reached at all.
    pub async fn version(
        &self,
        addr: SocketAddr,
        request: &PeerVersionRequest,
    ) -> Result<PeerVersionResponse, VersionAskError> {
        let mut stream = self
            .connect(addr)
            .await
            .map_err(VersionAskError::Unreachable)?;
        write_frame(
            &mut stream,
            &VtpmFrame {
                kind: KIND_PEER_VERSION_REQ,
                payload: request.encode(),
            },
        )
        .await
        .map_err(VersionAskError::Unreachable)?;
        let response = match read_frame(&mut stream).await {
            Ok(frame) => frame,
            Err(TransportError::Closed) => return Err(VersionAskError::NoAnswer),
            Err(TransportError::Io(error))
                if matches!(
                    error.kind(),
                    std::io::ErrorKind::ConnectionReset
                        | std::io::ErrorKind::ConnectionAborted
                        | std::io::ErrorKind::BrokenPipe
                        | std::io::ErrorKind::UnexpectedEof
                ) =>
            {
                return Err(VersionAskError::NoAnswer)
            }
            Err(error) => return Err(VersionAskError::Unreachable(error)),
        };
        if response.kind != KIND_PEER_VERSION_RESP {
            return Err(VersionAskError::Unreachable(
                TransportError::UnexpectedKind(response.kind),
            ));
        }
        PeerVersionResponse::decode(&response.payload)
            .map_err(|error| VersionAskError::Unreachable(error.into()))
    }

    async fn connect(&self, addr: SocketAddr) -> TransportResult<MaybeTls<TcpStream>> {
        let tcp = TcpStream::connect(addr).await?;
        super::no_delay("metadata peer client", tcp.set_nodelay(true));
        let stream = match self.connector.as_ref() {
            Some(connector) => {
                let name = server_name(&self.server_name)?;
                let stream = connector.connect(name, tcp).await.map_err(|error| {
                    TransportError::Tls(format!(
                        "peer connect: {error}{}",
                        tls_handshake_hint(&error)
                    ))
                })?;
                MaybeTls::Tls(Box::new(stream.into()))
            }
            None => MaybeTls::Plain(tcp),
        };
        // Skipped EXPLICITLY under plaintext, for the same reason the server
        // side skips its sender check out loud: there is no certificate, so
        // this is not a verification that passed, it is one that could not be
        // performed. The peer this client reached is whatever answered the
        // address.
        if stream.is_encrypted() {
            assert_peer_identity(stream.peer_certificates(), self.expected_peer)?;
        }
        Ok(stream)
    }

    async fn round_trip(
        &self,
        addr: SocketAddr,
        request: VtpmFrame,
        expected_kind: u16,
    ) -> TransportResult<VtpmFrame> {
        let mut stream = self.connect(addr).await?;
        exchange(&mut stream, &request, expected_kind).await
    }
}

/// Send one request on a connection and read its answer.
async fn exchange(
    stream: &mut MaybeTls<TcpStream>,
    request: &VtpmFrame,
    expected_kind: u16,
) -> TransportResult<VtpmFrame> {
    write_frame(stream, request).await?;
    let response = read_frame(stream).await?;
    if response.kind != expected_kind {
        return Err(TransportError::UnexpectedKind(response.kind));
    }
    Ok(response)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::hardstate::HardState;
    use crate::transport::tls::{
        assert_peer_identity, build_client_connector, build_server_acceptor,
    };
    use crate::transport::wire::WireLogId;
    use rcgen::{CertificateParams, DistinguishedName, DnType, KeyPair};
    use rustls::pki_types::PrivatePkcs8KeyDer;
    use rustls::RootCertStore;
    use std::time::Duration;

    struct EchoHandler;

    /// #554: what the newer-release warning fires on. An unknown log
    /// entry kind and a higher frame version are a newer peer; a lower
    /// version, or an unknown tag that is not a kind a newer release adds,
    /// is not (review).
    #[test]
    fn only_a_newer_peers_frames_are_called_newer() {
        use crate::wire::CodecError;
        let unknown = |what| TransportError::Codec(CodecError::UnknownTag { what, tag: 99 });
        assert!(from_newer_release(&unknown("log entry kind")));
        assert!(from_newer_release(&unknown("command kind")));
        // Inside a command in an AppendEntries request (#743).
        assert!(from_newer_release(&unknown("node state")));
        assert!(from_newer_release(&unknown("verification method")));
        assert!(!from_newer_release(&unknown("append response kind")));
        assert!(from_newer_release(&TransportError::BadVersion(
            super::super::wire::VTPM_VERSION + 1
        )));
        assert!(!from_newer_release(&TransportError::BadVersion(0)));
        assert!(!from_newer_release(&TransportError::ChecksumMismatch));
    }

    /// #732 (M6): the peer plane serves at most `max_peer_connections`; the
    /// connection over the cap is closed at accept and counted.
    #[tokio::test]
    async fn a_peer_connection_over_the_cap_is_closed_and_counted() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server =
            PeerServer::plaintext(MetaNodeId(1), Arc::new(EchoHandler)).with_max_connections(1);
        let limit = server.connection_limit();
        assert_eq!(limit.label(), "meta_peer");
        let task = tokio::spawn(server.serve(listener));
        crate::transport::limit::probe::the_second_of_a_cap_of_one_is_closed(addr, &limit).await;
        task.abort();
    }

    /// Review of #732: a connection that sends nothing loses its slot at
    /// the handshake deadline, so silent sockets cannot lock the plane out.
    #[tokio::test]
    async fn a_silent_peer_connection_is_closed_at_the_handshake_deadline() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = PeerServer::plaintext(MetaNodeId(1), Arc::new(EchoHandler))
            .with_max_connections(1)
            .with_handshake_deadline(Duration::from_millis(200));
        let limit = server.connection_limit();
        assert_eq!(limit.max(), 1);
        let task = tokio::spawn(server.serve(listener));
        crate::transport::limit::probe::a_silent_connection_loses_its_slot_at_the_deadline(
            addr, &limit,
        )
        .await;
        task.abort();
    }

    #[tokio::test]
    async fn an_idle_peer_connection_gives_its_slot_back() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = PeerServer::plaintext(MetaNodeId(1), Arc::new(EchoHandler))
            .with_idle_limit(Duration::from_secs(1))
            .with_max_connections(1);
        let limit = server.connection_limit();
        let task = tokio::spawn(server.serve(listener));
        let request = VtpmFrame {
            kind: KIND_PEER_VERSION_REQ,
            payload: PeerVersionRequest {
                from: MetaNodeId(2),
            }
            .encode(),
        };
        crate::transport::limit::probe::an_idle_connection_loses_its_slot(addr, &limit, &request)
            .await;
        task.abort();
    }

    #[tokio::test]
    async fn a_peer_that_takes_no_answer_loses_its_slot() {
        let listener = crate::transport::limit::probe::small_buffer_listener();
        let addr = listener.local_addr().unwrap();
        let server = PeerServer::plaintext(MetaNodeId(1), Arc::new(EchoHandler))
            .with_idle_limit(Duration::from_secs(1))
            .with_max_connections(1);
        let limit = server.connection_limit();
        let task = tokio::spawn(server.serve(listener));
        let request = VtpmFrame {
            kind: KIND_PEER_VERSION_REQ,
            payload: PeerVersionRequest {
                from: MetaNodeId(2),
            }
            .encode(),
        };
        crate::transport::limit::probe::a_client_that_takes_no_answer_loses_its_slot(
            addr, &limit, &request,
        )
        .await;
        task.abort();
    }

    /// A panic in one request closes its connection only: it is counted, and
    /// the next connection gets the slot and its answer.
    #[tokio::test]
    async fn a_peer_connection_that_panics_is_counted_and_the_next_is_served() {
        struct FailsOnce(std::sync::atomic::AtomicBool);
        #[async_trait]
        impl PeerRpcHandler for FailsOnce {
            async fn handle_vote(
                &self,
                request: PeerVoteRequest,
            ) -> TransportResult<PeerVoteResponse> {
                let failed = self.0.swap(true, std::sync::atomic::Ordering::SeqCst);
                assert!(failed, "the first vote");
                EchoHandler.handle_vote(request).await
            }
            async fn handle_append(
                &self,
                request: PeerAppendRequest,
            ) -> TransportResult<PeerAppendResponse> {
                EchoHandler.handle_append(request).await
            }
            async fn handle_install(
                &self,
                request: PeerInstallRequest,
            ) -> TransportResult<PeerInstallResponse> {
                EchoHandler.handle_install(request).await
            }
        }
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = PeerServer::plaintext(MetaNodeId(1), Arc::new(FailsOnce(false.into())))
            .with_max_connections(1);
        let limit = server.connection_limit();
        let task = tokio::spawn(server.serve(listener));
        let vote = PeerVoteRequest {
            vote: HardState {
                term: 3,
                voted_for: Some(MetaNodeId(2)),
                vote_committed: false,
            },
            last_log_id: None,
        };
        let client = PeerClient::plaintext("localhost", MetaNodeId(1));
        assert!(client.vote(addr, &vote).await.is_err());
        crate::transport::limit::probe::eventually("the slot is freed", || limit.open() == 0).await;
        assert_eq!(limit.failed_total(), 1);
        assert!(client.vote(addr, &vote).await.unwrap().vote_granted);
        assert_eq!(limit.failed_total(), 1);
        task.abort();
    }

    #[async_trait]
    impl PeerRpcHandler for EchoHandler {
        async fn handle_vote(&self, request: PeerVoteRequest) -> TransportResult<PeerVoteResponse> {
            Ok(PeerVoteResponse {
                vote: request.vote,
                vote_granted: true,
                last_log_id: request.last_log_id,
            })
        }

        async fn handle_append(
            &self,
            _request: PeerAppendRequest,
        ) -> TransportResult<PeerAppendResponse> {
            Ok(PeerAppendResponse::Success)
        }

        async fn handle_install(
            &self,
            request: PeerInstallRequest,
        ) -> TransportResult<PeerInstallResponse> {
            Ok(PeerInstallResponse { vote: request.vote })
        }
    }

    /// Self-signed leaf with decimal CN.
    fn mint_leaf(
        cn: &str,
    ) -> (
        rustls::pki_types::CertificateDer<'static>,
        PrivatePkcs8KeyDer<'static>,
    ) {
        let key = KeyPair::generate().unwrap();
        let mut params = CertificateParams::new(vec!["localhost".to_owned()]).unwrap();
        params.distinguished_name = DistinguishedName::new();
        params.distinguished_name.push(DnType::CommonName, cn);
        let cert = params.self_signed(&key).unwrap();
        (
            cert.der().clone(),
            PrivatePkcs8KeyDer::from(key.serialize_der()),
        )
    }

    #[tokio::test]
    async fn loopback_mtls_vote_round_trip() {
        // Mint both leaves first so each side can trust the other.
        let (server_leaf, server_key) = mint_leaf("1");
        let (client_leaf, client_key) = mint_leaf("2");

        let mut server_roots = RootCertStore::empty();
        server_roots.add(client_leaf.clone()).unwrap();
        let server_material = TlsMaterial {
            certificate_chain: vec![server_leaf.clone()],
            private_key: server_key.into(),
            trust_roots: server_roots,
        };

        let mut client_roots = RootCertStore::empty();
        client_roots.add(server_leaf).unwrap();
        let client_material = TlsMaterial {
            certificate_chain: vec![client_leaf],
            private_key: client_key.into(),
            trust_roots: client_roots,
        };

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server =
            PeerServer::new(server_material, MetaNodeId(1), Arc::new(EchoHandler)).unwrap();
        let server_task = tokio::spawn(async move {
            let _ = server.serve(listener).await;
        });

        // Wall-clock settle; this live test is not seed-deterministic.
        tokio::time::sleep(Duration::from_millis(20)).await;

        let client = PeerClient::new(client_material, "localhost", MetaNodeId(1)).unwrap();
        let response = client
            .vote(
                addr,
                &PeerVoteRequest {
                    vote: HardState {
                        term: 3,
                        voted_for: Some(MetaNodeId(2)),
                        vote_committed: false,
                    },
                    last_log_id: Some(WireLogId { term: 2, index: 5 }),
                },
            )
            .await
            .unwrap();
        assert!(response.vote_granted);
        assert_eq!(response.vote.term, 3);
        assert_eq!(response.last_log_id, Some(WireLogId { term: 2, index: 5 }));

        server_task.abort();
    }

    /// A member that takes the connection and never answers the handshake
    /// is given up long before the time an install may take.
    #[tokio::test]
    async fn a_snapshot_request_does_not_wait_long_for_a_connection() {
        let (leaf, key) = mint_leaf("2");
        let mut trust_roots = RootCertStore::empty();
        trust_roots.add(leaf.clone()).unwrap();
        let material = TlsMaterial {
            certificate_chain: vec![leaf],
            private_key: key.into(),
            trust_roots,
        };
        // Bound and never accepted from: the kernel takes the connection.
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let client = PeerClient::new(material, "localhost", MetaNodeId(1)).unwrap();
        let request = PeerInstallRequest {
            vote: HardState {
                term: 3,
                voted_for: Some(MetaNodeId(2)),
                vote_committed: true,
            },
            last_log_id: None,
            membership_log_id: None,
            last_membership: Default::default(),
            snapshot_id: "snapshot".to_owned(),
            offset: 0,
            data: Vec::new(),
            done: true,
        };
        let answer = tokio::time::timeout(Duration::from_secs(20), client.install(addr, &request))
            .await
            .expect("the connection has a limit of its own");
        assert!(
            matches!(&answer, Err(TransportError::Io(error))
                if error.kind() == std::io::ErrorKind::TimedOut),
            "{answer:?}"
        );
    }

    /// #706: a member answers what it runs - who it is, its release and the
    /// highest feature level this build implements.
    #[tokio::test]
    async fn a_member_answers_what_it_runs() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = PeerServer::plaintext(MetaNodeId(3), Arc::new(EchoHandler));
        let server_task = tokio::spawn(async move {
            let _ = server.serve(listener).await;
        });
        tokio::time::sleep(Duration::from_millis(20)).await;

        let client = PeerClient::plaintext("localhost", MetaNodeId(3));
        let answer = client
            .version(
                addr,
                &PeerVersionRequest {
                    from: MetaNodeId(1),
                },
            )
            .await
            .unwrap();
        assert_eq!(answer, local_version(MetaNodeId(3)));
        assert_eq!(answer.release, env!("CARGO_PKG_VERSION"));
        assert_eq!(
            answer.supported_feature_level,
            crate::command::SUPPORTED_FEATURE_LEVEL
        );
        server_task.abort();
    }

    /// #706: a release before the question reads the frame, has no arm for
    /// its kind and drops the connection (v0.9.0's `dispatch_peer_rpc`
    /// returns `UnexpectedKind` and `serve_connection` ends). That must read
    /// as "no answer", which the leader counts as not supporting the level,
    /// and never as an error that could be retried into a pass.
    #[tokio::test]
    async fn a_member_that_predates_the_question_gives_no_answer() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let old_member = tokio::spawn(async move {
            let (mut tcp, _) = listener.accept().await.unwrap();
            let frame = read_frame(&mut tcp).await.unwrap();
            assert_eq!(frame.kind, KIND_PEER_VERSION_REQ);
            // The old dispatch's `other => Err(UnexpectedKind(other))`.
            drop(tcp);
        });
        let client = PeerClient::plaintext("localhost", MetaNodeId(2));
        let answer = client
            .version(
                addr,
                &PeerVersionRequest {
                    from: MetaNodeId(1),
                },
            )
            .await;
        assert!(
            matches!(answer, Err(VersionAskError::NoAnswer)),
            "{answer:?}"
        );
        old_member.await.unwrap();
    }

    /// A member nobody can reach is told apart from one that predates the
    /// question, so the refusal says which.
    #[tokio::test]
    async fn an_unreachable_member_is_not_mistaken_for_an_old_one() {
        // Nothing listens on port 1, and the system never gives it out.
        let addr = "127.0.0.1:1".parse().unwrap();
        let client = PeerClient::plaintext("localhost", MetaNodeId(2));
        let answer = client
            .version(
                addr,
                &PeerVersionRequest {
                    from: MetaNodeId(1),
                },
            )
            .await;
        assert!(
            matches!(answer, Err(VersionAskError::Unreachable(_))),
            "{answer:?}"
        );
    }

    /// Under mTLS the asker is the node its certificate names; a request
    /// that claims another sender is not answered.
    #[tokio::test]
    async fn mtls_refuses_a_version_request_from_a_spoofed_sender() {
        let (server_leaf, server_key) = mint_leaf("1");
        let (client_leaf, client_key) = mint_leaf("2");
        let mut server_roots = RootCertStore::empty();
        server_roots.add(client_leaf.clone()).unwrap();
        let server_material = TlsMaterial {
            certificate_chain: vec![server_leaf.clone()],
            private_key: server_key.into(),
            trust_roots: server_roots,
        };
        let mut client_roots = RootCertStore::empty();
        client_roots.add(server_leaf).unwrap();
        let client_material = TlsMaterial {
            certificate_chain: vec![client_leaf],
            private_key: client_key.into(),
            trust_roots: client_roots,
        };
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server =
            PeerServer::new(server_material, MetaNodeId(1), Arc::new(EchoHandler)).unwrap();
        let server_task = tokio::spawn(async move {
            let _ = server.serve(listener).await;
        });
        tokio::time::sleep(Duration::from_millis(20)).await;

        let client = PeerClient::new(client_material, "localhost", MetaNodeId(1)).unwrap();
        let spoofed = client
            .version(
                addr,
                &PeerVersionRequest {
                    from: MetaNodeId(99),
                },
            )
            .await;
        assert!(
            matches!(spoofed, Err(VersionAskError::NoAnswer)),
            "{spoofed:?}"
        );
        let honest = client
            .version(
                addr,
                &PeerVersionRequest {
                    from: MetaNodeId(2),
                },
            )
            .await
            .unwrap();
        assert_eq!(honest.node_id, MetaNodeId(1));
        server_task.abort();
    }

    /// A plaintext Raft group forms and exchanges votes with no PKI at all
    /// (#294 slice 2). This is the shape the compose lab wants and the reason
    /// option (2) was chosen over refusing plaintext on this plane entirely.
    #[tokio::test]
    async fn loopback_plaintext_vote_round_trip() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = PeerServer::plaintext(MetaNodeId(1), Arc::new(EchoHandler));
        let server_task = tokio::spawn(async move {
            let _ = server.serve(listener).await;
        });
        tokio::time::sleep(Duration::from_millis(20)).await;

        let client = PeerClient::plaintext("localhost", MetaNodeId(1));
        let response = client
            .vote(
                addr,
                &PeerVoteRequest {
                    vote: HardState {
                        term: 3,
                        voted_for: Some(MetaNodeId(2)),
                        vote_committed: false,
                    },
                    last_log_id: Some(WireLogId { term: 2, index: 5 }),
                },
            )
            .await
            .unwrap();
        assert!(response.vote_granted);
        assert_eq!(response.vote.term, 3);
        server_task.abort();
    }

    /// #294 slice 6: a TLS hello on a plaintext peer plane is refused by
    /// name, before any frame is read.
    #[tokio::test]
    async fn a_tls_hello_on_a_plaintext_peer_plane_is_refused_naming_both_sides() {
        use tokio::io::AsyncWriteExt;
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let mut client = TcpStream::connect(addr).await.unwrap();
        let (tcp, _) = listener.accept().await.unwrap();
        client
            .write_all(&[0x16, 0x03, 0x01, 0x00, 0x40])
            .await
            .unwrap();
        let refused = serve_connection(
            None,
            tcp,
            Arc::new(EchoHandler),
            MetaNodeId(1),
            &ConnectionLimit::meta_peer(1),
            client.local_addr().unwrap(),
        )
        .await
        .unwrap_err();
        let TransportError::CrossMode(message) = refused else {
            panic!("expected a cross-mode refusal, got {refused}")
        };
        assert!(
            message.contains("opened a TLS handshake")
                && message.contains("`peer_transport: plaintext`")
                && message.contains("`transport: plaintext`"),
            "{message}"
        );
        drop(client);
    }

    /// THE COST, executed rather than described. On a plaintext plane a peer
    /// may claim to be ANY node id and nothing can contradict it — the CN that
    /// would have been cross-checked does not exist.
    ///
    /// The mTLS twin of this test (`mtls_rejects_vote_sender_spoof`) requires
    /// the same request to be REFUSED. Both are correct, and keeping them side
    /// by side is the point: the difference between them is exactly what
    /// enabling plaintext on this plane gives up, and #294 chose that
    /// deliberately (option 2) rather than discovering it later.
    #[tokio::test]
    async fn plaintext_cannot_detect_a_spoofed_vote_sender() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = PeerServer::plaintext(MetaNodeId(1), Arc::new(EchoHandler));
        let server_task = tokio::spawn(async move {
            let _ = server.serve(listener).await;
        });
        tokio::time::sleep(Duration::from_millis(20)).await;

        // The client believes it is node 2; the request claims node 7.
        let client = PeerClient::plaintext("localhost", MetaNodeId(1));
        let response = client
            .vote(
                addr,
                &PeerVoteRequest {
                    vote: HardState {
                        term: 9,
                        voted_for: Some(MetaNodeId(7)),
                        vote_committed: false,
                    },
                    last_log_id: None,
                },
            )
            .await;
        assert!(
            response.is_ok(),
            "a plaintext peer plane has no certificate to contradict a claimed \
             sender: this request is SERVED, and that is the documented cost of \
             the mode, not a bug to be fixed here"
        );
        server_task.abort();
    }

    /// Plaintext on a routable address is refused AT BIND TIME, so a
    /// misconfigured deployment fails to start instead of serving until the
    /// first unwanted peer arrives.
    #[tokio::test]
    async fn plaintext_refuses_a_non_loopback_bind() {
        let listener = TcpListener::bind("0.0.0.0:0").await.unwrap();
        let server = PeerServer::plaintext(MetaNodeId(1), Arc::new(EchoHandler));
        let error = server.serve(listener).await.unwrap_err();
        let message = error.to_string();
        assert!(
            message.contains("plaintext peer endpoint") && message.contains("loopback"),
            "the refusal must name the plane and the reason: {message}"
        );
        assert!(
            message.contains("plaintext_on_any_interface"),
            "and it must name the way to say yes on purpose, or an operator's \
             only route past it is to abandon the mode: {message}"
        );
    }

    /// The same bind, acknowledged explicitly, is allowed — otherwise the
    /// certificate-free multi-node cluster that motivated option (2) is
    /// impossible and the mode is useful only where it is least needed.
    #[tokio::test]
    async fn plaintext_on_any_interface_accepts_a_routable_bind() {
        let listener = TcpListener::bind("0.0.0.0:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = PeerServer::plaintext_on_any_interface(MetaNodeId(1), Arc::new(EchoHandler));
        let server_task = tokio::spawn(async move {
            let _ = server.serve(listener).await;
        });
        tokio::time::sleep(Duration::from_millis(20)).await;

        let client = PeerClient::plaintext("localhost", MetaNodeId(1));
        let response = client
            .vote(
                addr,
                &PeerVoteRequest {
                    vote: HardState {
                        term: 1,
                        voted_for: Some(MetaNodeId(2)),
                        vote_committed: false,
                    },
                    last_log_id: None,
                },
            )
            .await;
        assert!(
            response.is_ok(),
            "an explicitly acknowledged routable plaintext endpoint must serve"
        );
        server_task.abort();
    }

    #[tokio::test]
    async fn mtls_rejects_wrong_peer_cn() {
        let (server_leaf, server_key) = mint_leaf("1");
        let (client_leaf, client_key) = mint_leaf("2");

        let mut server_roots = RootCertStore::empty();
        server_roots.add(client_leaf.clone()).unwrap();
        let server_material = TlsMaterial {
            certificate_chain: vec![server_leaf.clone()],
            private_key: server_key.into(),
            trust_roots: server_roots,
        };

        let mut client_roots = RootCertStore::empty();
        client_roots.add(server_leaf).unwrap();
        let client_material = TlsMaterial {
            certificate_chain: vec![client_leaf],
            private_key: client_key.into(),
            trust_roots: client_roots,
        };

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let acceptor = build_server_acceptor(server_material).unwrap();
        let server_task = tokio::spawn(async move {
            let (tcp, _) = listener.accept().await.unwrap();
            let _ = acceptor.accept(tcp).await;
        });

        let connector = build_client_connector(client_material).unwrap();
        let tcp = TcpStream::connect(addr).await.unwrap();
        let name = server_name("localhost").unwrap();
        let stream = connector.connect(name, tcp).await.unwrap();
        let (_, conn) = stream.get_ref();
        let err = assert_peer_identity(conn.peer_certificates(), MetaNodeId(9)).unwrap_err();
        assert!(matches!(err, TransportError::Identity(_)));
        server_task.abort();
    }

    /// A refused message is reported with the certificate's node id under TLS.
    /// Without TLS there is only an address, and one key for the whole plane.
    #[test]
    fn a_refused_message_is_reported_with_its_sender() {
        let refusal = PeerRefusal::AboveLimit {
            term: 1 << 40,
            limit: 3,
        };
        let from: SocketAddr = "192.0.2.7:41000".parse().unwrap();
        let (key, text) =
            refused_message_warning(MetaNodeId(1), Some(MetaNodeId(3)), from, &refusal);
        assert_eq!(key, "peer-request-refused:3");
        for needed in [
            "metadata node 1",
            "certificate of node 3",
            "192.0.2.7:41000",
            "1099511627776",
        ] {
            assert!(text.contains(needed), "{needed:?} is not in: {text}");
        }

        let (key, text) = refused_message_warning(MetaNodeId(1), None, from, &refusal);
        assert_eq!(key, "peer-request-refused");
        assert!(
            text.contains("unverified") && text.contains("192.0.2.7:41000"),
            "{text}"
        );
        assert!(!text.contains("certificate"), "{text}");

        // The parts sent again after a refused snapshot do not hide its reason.
        let part = PeerRefusal::SnapshotPart("no first part".to_owned());
        for (peer_id, expected) in [
            (Some(MetaNodeId(3)), "peer-request-refused:3:part"),
            (None, "peer-request-refused:part"),
        ] {
            let (key, text) = refused_message_warning(MetaNodeId(1), peer_id, from, &part);
            assert_eq!(key, expected);
            assert!(text.contains("no first part"), "{text}");
        }
    }

    /// Refuses every request, as a node does with one that cannot be right.
    struct RefusingHandler;

    impl RefusingHandler {
        fn refused<T>(vote: HardState) -> TransportResult<T> {
            let term = vote.term;
            Err(TransportError::PeerRefused(PeerRefusal::AboveLimit {
                term,
                limit: 3,
            }))
        }
    }

    #[async_trait]
    impl PeerRpcHandler for RefusingHandler {
        async fn handle_vote(&self, request: PeerVoteRequest) -> TransportResult<PeerVoteResponse> {
            Self::refused(request.vote)
        }

        async fn handle_append(
            &self,
            request: PeerAppendRequest,
        ) -> TransportResult<PeerAppendResponse> {
            Self::refused(request.vote)
        }

        async fn handle_install(
            &self,
            request: PeerInstallRequest,
        ) -> TransportResult<PeerInstallResponse> {
            Self::refused(request.vote)
        }
    }

    /// The sender gets no answer to a refused request, so the warning of the node
    /// that refused it is all there is to see. It is written once in ten seconds
    /// for each sender. So a second one right after it shows that there was a
    /// first. Node 7603 is in no other test.
    #[tokio::test]
    async fn a_refused_request_is_warned_about() {
        let (server_leaf, server_key) = mint_leaf("1");
        let (client_leaf, client_key) = mint_leaf("7603");
        let mut server_roots = RootCertStore::empty();
        server_roots.add(client_leaf.clone()).unwrap();
        let server_material = TlsMaterial {
            certificate_chain: vec![server_leaf.clone()],
            private_key: server_key.into(),
            trust_roots: server_roots,
        };
        let mut client_roots = RootCertStore::empty();
        client_roots.add(server_leaf).unwrap();
        let client_material = TlsMaterial {
            certificate_chain: vec![client_leaf],
            private_key: client_key.into(),
            trust_roots: client_roots,
        };
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let acceptor = build_server_acceptor(server_material).unwrap();
        let limit = ConnectionLimit::meta_peer(1);
        let serve = async {
            let (tcp, from) = listener.accept().await.unwrap();
            let handler = Arc::new(RefusingHandler);
            let own = MetaNodeId(1);
            serve_connection(Some(acceptor), tcp, handler, own, &limit, from).await
        };
        let client = PeerClient::new(client_material, "localhost", MetaNodeId(1)).unwrap();
        let request = PeerVoteRequest {
            vote: HardState {
                term: 9,
                voted_for: Some(MetaNodeId(7_603)),
                vote_committed: false,
            },
            last_log_id: None,
        };
        let (served, answer) = tokio::join!(serve, client.vote(addr, &request));
        let unwarned = warn_rate_limited(
            "peer-request-refused:7603",
            "a test asks whether there was a warning",
        );
        assert!(
            matches!(&served, Err(TransportError::PeerRefused(_))),
            "{served:?}"
        );
        assert!(answer.is_err(), "{answer:?}");
        assert!(!unwarned, "nothing says that the request was refused");
    }

    /// A certificate for the number of the node that is asked, and a vote that
    /// fits it: a node does not send to itself.
    #[tokio::test]
    async fn mtls_refuses_a_sender_with_the_number_of_the_receiver() {
        let (server_leaf, server_key) = mint_leaf("1");
        let (client_leaf, client_key) = mint_leaf("1");
        let mut server_roots = RootCertStore::empty();
        server_roots.add(client_leaf.clone()).unwrap();
        let server_material = TlsMaterial {
            certificate_chain: vec![server_leaf.clone()],
            private_key: server_key.into(),
            trust_roots: server_roots,
        };
        let mut client_roots = RootCertStore::empty();
        client_roots.add(server_leaf).unwrap();
        let client_material = TlsMaterial {
            certificate_chain: vec![client_leaf],
            private_key: client_key.into(),
            trust_roots: client_roots,
        };
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server =
            PeerServer::new(server_material, MetaNodeId(1), Arc::new(EchoHandler)).unwrap();
        let server_task = tokio::spawn(async move {
            let _ = server.serve(listener).await;
        });
        let client = PeerClient::new(client_material, "localhost", MetaNodeId(1)).unwrap();
        let request = PeerVoteRequest {
            vote: HardState {
                term: 3,
                voted_for: Some(MetaNodeId(1)),
                vote_committed: false,
            },
            last_log_id: None,
        };
        let refused = client.vote(addr, &request).await;
        assert!(refused.is_err(), "{refused:?}");
        // The connection is good: a question that names no vote is answered.
        let version = PeerVersionRequest {
            from: MetaNodeId(1),
        };
        assert!(client.version(addr, &version).await.is_ok());
        server_task.abort();
    }

    #[tokio::test]
    async fn mtls_rejects_vote_sender_spoof() {
        // Client cert CN=2, but the Vote claims sender 99.
        let (server_leaf, server_key) = mint_leaf("1");
        let (client_leaf, client_key) = mint_leaf("2");

        let mut server_roots = RootCertStore::empty();
        server_roots.add(client_leaf.clone()).unwrap();
        let server_material = TlsMaterial {
            certificate_chain: vec![server_leaf.clone()],
            private_key: server_key.into(),
            trust_roots: server_roots,
        };

        let mut client_roots = RootCertStore::empty();
        client_roots.add(server_leaf).unwrap();
        let client_material = TlsMaterial {
            certificate_chain: vec![client_leaf],
            private_key: client_key.into(),
            trust_roots: client_roots,
        };

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server =
            PeerServer::new(server_material, MetaNodeId(1), Arc::new(EchoHandler)).unwrap();
        let server_task = tokio::spawn(async move {
            let _ = server.serve(listener).await;
        });
        tokio::time::sleep(Duration::from_millis(20)).await;

        let client = PeerClient::new(client_material, "localhost", MetaNodeId(1)).unwrap();
        let err = client
            .vote(
                addr,
                &PeerVoteRequest {
                    vote: HardState {
                        term: 3,
                        voted_for: Some(MetaNodeId(99)),
                        vote_committed: false,
                    },
                    last_log_id: None,
                },
            )
            .await
            .unwrap_err();
        // Server closes after identity reject; client sees closed/io/protocol.
        assert!(matches!(
            err,
            TransportError::Closed | TransportError::Io(_) | TransportError::Protocol(_)
        ));
        server_task.abort();
    }

    /// Counts the votes that reach the backend, and answers like `EchoHandler`.
    #[derive(Default)]
    struct CountingVotes(std::sync::atomic::AtomicUsize);

    #[async_trait]
    impl PeerRpcHandler for CountingVotes {
        async fn handle_vote(&self, request: PeerVoteRequest) -> TransportResult<PeerVoteResponse> {
            self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            EchoHandler.handle_vote(request).await
        }

        async fn handle_append(
            &self,
            request: PeerAppendRequest,
        ) -> TransportResult<PeerAppendResponse> {
            EchoHandler.handle_append(request).await
        }

        async fn handle_install(
            &self,
            request: PeerInstallRequest,
        ) -> TransportResult<PeerInstallResponse> {
            EchoHandler.handle_install(request).await
        }
    }

    /// One vote on a new connection through `connector`, as raw frames so a
    /// client with no certificate can send one too: the reply's frame, or
    /// where the attempt died.
    async fn raw_vote(
        connector: &TlsConnector,
        addr: SocketAddr,
        vote: &PeerVoteRequest,
    ) -> Result<VtpmFrame, String> {
        let tcp = TcpStream::connect(addr)
            .await
            .map_err(|error| format!("connect: {error}"))?;
        let mut stream = connector
            .connect(server_name("localhost").unwrap(), tcp)
            .await
            .map_err(|error| format!("tls: {error}"))?;
        // Under TLS 1.3 a refused client certificate surfaces here, on the
        // first write or read, not in the client's own handshake.
        write_frame(
            &mut stream,
            &VtpmFrame {
                kind: KIND_VOTE_REQ,
                payload: vote.encode().unwrap(),
            },
        )
        .await
        .map_err(|error| format!("write: {error}"))?;
        tokio::time::timeout(Duration::from_secs(5), read_frame(&mut stream))
            .await
            .map_err(|_| "no reply within 5 s".to_owned())?
            .map_err(|error| format!("read: {error}"))
    }

    /// Threat T1 (#730), on the Raft peer plane: a peer with no certificate,
    /// and one whose certificate the node's trust roots did not issue (node
    /// 2's Common Name, another key and issuer), gets no vote counted. Node
    /// 2's own certificate is served over the same raw path, so a refusal is
    /// the certificate and not the test's client.
    #[tokio::test]
    async fn mtls_refuses_a_peer_with_no_certificate_or_one_from_another_ca() {
        let (server_leaf, server_key) = mint_leaf("1");
        let (client_leaf, client_key) = mint_leaf("2");
        let (stranger_leaf, stranger_key) = mint_leaf("2");
        let mut server_roots = RootCertStore::empty();
        server_roots.add(client_leaf.clone()).unwrap();
        let mut trusts_server = RootCertStore::empty();
        trusts_server.add(server_leaf.clone()).unwrap();

        let votes = Arc::new(CountingVotes::default());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = PeerServer::new(
            TlsMaterial {
                certificate_chain: vec![server_leaf],
                private_key: server_key.into(),
                trust_roots: server_roots,
            },
            MetaNodeId(1),
            Arc::clone(&votes) as Arc<dyn PeerRpcHandler>,
        )
        .unwrap();
        let server_task = tokio::spawn(async move {
            let _ = server.serve(listener).await;
        });
        tokio::time::sleep(Duration::from_millis(20)).await;

        let vote = PeerVoteRequest {
            vote: HardState {
                term: 3,
                voted_for: Some(MetaNodeId(2)),
                vote_committed: false,
            },
            last_log_id: None,
        };
        let trusted = build_client_connector(TlsMaterial {
            certificate_chain: vec![client_leaf],
            private_key: client_key.into(),
            trust_roots: trusts_server.clone(),
        })
        .unwrap();
        match raw_vote(&trusted, addr, &vote).await {
            Ok(frame) => assert_eq!(frame.kind, KIND_VOTE_RESP, "node 2's reply"),
            Err(error) => panic!("node 2's own certificate must be served: {error}"),
        }
        assert_eq!(votes.0.load(std::sync::atomic::Ordering::SeqCst), 1);

        let bare =
            rustls::ClientConfig::builder_with_provider(crate::transport::tls::crypto_provider())
                .with_protocol_versions(&[&rustls::version::TLS13])
                .unwrap()
                .with_root_certificates(trusts_server.clone())
                .with_no_client_auth();
        let refused = raw_vote(&TlsConnector::from(Arc::new(bare)), addr, &vote).await;
        assert!(
            refused.is_err(),
            "a peer with no certificate was answered: {refused:?}"
        );

        let stranger = build_client_connector(TlsMaterial {
            certificate_chain: vec![stranger_leaf],
            private_key: stranger_key.into(),
            trust_roots: trusts_server,
        })
        .unwrap();
        let refused = raw_vote(&stranger, addr, &vote).await;
        assert!(
            refused.is_err(),
            "a peer certificate from another CA was answered: {refused:?}"
        );
        assert_eq!(
            votes.0.load(std::sync::atomic::Ordering::SeqCst),
            1,
            "no vote from an untrusted peer reached the backend"
        );
        server_task.abort();
    }
}
