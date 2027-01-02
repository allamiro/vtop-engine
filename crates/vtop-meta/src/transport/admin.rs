//! Admin/control surface over VTPM mTLS.
//!
//! Operators (and `vtopctl meta`) talk to a single admin endpoint that forwards
//! status and propose requests through the [`crate::raft::consensus::Consensus`]
//! façade. Openraft types never cross this boundary.

use super::authz::{AdminAuthorizer, AdminIdentity, Refusal};
use super::limit::{ConnectionLimit, DEFAULT_MAX_ADMIN_CONNECTIONS};
use super::maybe_tls::{
    judge_dialect, tls_handshake_hint, warn_rate_limited, DialectVerdict, MaybeTls,
};
use super::tls::{server_name, TlsMaterial};
use super::voters::{
    self, voter_cannot_serve, PassedOver, Repeat, VoterChange, VoterChangeHook, VoterPace, Voters,
    ANSWER_DEADLINE,
};
use super::wire::{
    read_frame, write_frame, AdminAddLearnerRequest, AdminBackupRequest, AdminBackupResponse,
    AdminChangeMembershipRequest, AdminClusterChange, AdminClusterChangeRequest, AdminError,
    AdminInitRequest, AdminMembershipResponse, AdminProposeRequest, AdminProposeResponse,
    AdminReadGroupCursorRequest, AdminReadGroupCursorResponse,
    AdminReadPromotionAttestationRequest, AdminReadPromotionAttestationResponse,
    AdminReadRangeLeaseRequest, AdminReadRangeLeaseResponse, AdminReadRangeReplicaPositionsRequest,
    AdminReadRangeReplicaPositionsResponse, AdminReadRangeReplicaSetRequest,
    AdminReadRangeReplicaSetResponse, AdminReadRangeTransitionsRequest,
    AdminReadRangeTransitionsResponse, AdminReadSegmentPlacementRequest,
    AdminReadSegmentPlacementResponse, AdminStatusRequest, AdminStatusResponse, NotLeaderHint,
    TransportError, TransportResult, VtpmFrame, WireLogId, KIND_ADMIN_ADD_LEARNER_REQ,
    KIND_ADMIN_BACKUP_REQ, KIND_ADMIN_BACKUP_RESP, KIND_ADMIN_CHANGE_MEMBERSHIP_REQ,
    KIND_ADMIN_CLUSTER_CHANGE_REQ, KIND_ADMIN_ERROR, KIND_ADMIN_INIT_REQ,
    KIND_ADMIN_MEMBERSHIP_RESP, KIND_ADMIN_PROPOSE_REQ, KIND_ADMIN_PROPOSE_RESP,
    KIND_ADMIN_READ_GROUP_CURSOR_REQ, KIND_ADMIN_READ_GROUP_CURSOR_RESP,
    KIND_ADMIN_READ_PROMOTION_ATTESTATION_REQ, KIND_ADMIN_READ_PROMOTION_ATTESTATION_RESP,
    KIND_ADMIN_READ_RANGE_LEASE_REQ, KIND_ADMIN_READ_RANGE_LEASE_RESP,
    KIND_ADMIN_READ_RANGE_REPLICA_POSITIONS_REQ, KIND_ADMIN_READ_RANGE_REPLICA_POSITIONS_RESP,
    KIND_ADMIN_READ_RANGE_REPLICA_SET_REQ, KIND_ADMIN_READ_RANGE_REPLICA_SET_RESP,
    KIND_ADMIN_READ_RANGE_TRANSITIONS_REQ, KIND_ADMIN_READ_RANGE_TRANSITIONS_RESP,
    KIND_ADMIN_READ_SEGMENT_PLACEMENT_REQ, KIND_ADMIN_READ_SEGMENT_PLACEMENT_RESP,
    KIND_ADMIN_STATUS_REQ, KIND_ADMIN_STATUS_RESP,
};
use crate::command::{MetadataCommand, MetadataResponse};
use crate::keys::MetaNodeId;
use async_trait::async_trait;
use std::net::{IpAddr, SocketAddr, ToSocketAddrs};
use std::sync::{Arc, Mutex};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio_rustls::{TlsAcceptor, TlsConnector};

/// Who is asking, as the serving node verified it (#706): the identity the
/// connection's certificate fixed, and the address the connection came from.
/// Built by the admin endpoint from the connection, never from a frame, so a
/// client cannot choose either.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProposalCaller {
    pub identity: AdminIdentity,
    /// The peer address of the connection, canonical (an IPv4-mapped IPv6
    /// address is read as the IPv4 address); `None` when the socket cannot
    /// say.
    pub peer: Option<std::net::IpAddr>,
}

/// Backend for admin RPCs — typically [`crate::raft::consensus::OpenraftConsensus`].
#[async_trait]
pub trait AdminHandler: Send + Sync {
    async fn status(&self) -> TransportResult<AdminStatusResponse>;
    async fn propose(&self, command: MetadataCommand) -> TransportResult<AdminProposeResponse>;
    /// Propose `command` on behalf of `caller` (#706). A handler that records
    /// who asked (the replicated log's attributed commands, from feature
    /// level 9) wraps it; the default proposes it as it is, which is every
    /// handler's behaviour below that level.
    async fn propose_as(
        &self,
        command: MetadataCommand,
        caller: &ProposalCaller,
    ) -> TransportResult<AdminProposeResponse> {
        let _ = caller;
        self.propose(command).await
    }
    /// Bootstrap a fresh group (#215 live-cluster surface).
    async fn init(&self, members: Vec<u64>) -> TransportResult<AdminMembershipResponse>;
    async fn add_learner(&self, node_id: u64) -> TransportResult<AdminMembershipResponse>;
    async fn change_membership(
        &self,
        voters: Vec<u64>,
        retain_removed_as_learners: bool,
    ) -> TransportResult<AdminMembershipResponse>;
    /// Run one bootstrap or membership operation, and say which log entry
    /// it committed when the handler knows (#706): what the endpoint's
    /// record names, so it joins the replicas' applied records of that
    /// entry. Defaulted to the three methods above, with no log id.
    async fn cluster_change(
        &self,
        change: AdminClusterChange,
    ) -> TransportResult<ClusterChangeDone> {
        let response = match change {
            AdminClusterChange::Init(request) => self.init(request.members).await?,
            AdminClusterChange::AddLearner(request) => self.add_learner(request.node_id).await?,
            AdminClusterChange::ChangeMembership(request) => {
                self.change_membership(request.voters, request.retain_removed_as_learners)
                    .await?
            }
        };
        Ok(ClusterChangeDone {
            response,
            log_id: None,
            intent_log_index: None,
        })
    }
    /// [`AdminHandler::cluster_change`] on behalf of `caller`, with the
    /// client's request id when it sent one (#706). A handler that records
    /// who asked for a membership change (the replicated log's membership
    /// intent, from feature level 10) commits that first; the default runs
    /// the change as it is, which is every handler's behaviour below that
    /// level.
    async fn cluster_change_as(
        &self,
        change: AdminClusterChange,
        request_id: Option<uuid::Uuid>,
        caller: &ProposalCaller,
    ) -> Result<ClusterChangeDone, ClusterChangeFailed> {
        let _ = (request_id, caller);
        Ok(self.cluster_change(change).await?)
    }
    /// Linearizable read of a range's lease (#223).
    ///
    /// Linearizable, not best-effort: a candidate deciding whether to take a
    /// range must not act on a stale view. A follower serving its own lagging
    /// copy could report an expired lease that the leader has already renewed,
    /// and the candidate would then fence a perfectly healthy leader.
    async fn read_range_lease(
        &self,
        request: AdminReadRangeLeaseRequest,
    ) -> TransportResult<AdminReadRangeLeaseResponse>;

    async fn read_segment_placement(
        &self,
        request: AdminReadSegmentPlacementRequest,
    ) -> TransportResult<AdminReadSegmentPlacementResponse>;

    /// Linearizable read of a range's transition chain (#240 item 5).
    ///
    /// Defaulted to a refusal rather than required (review): the trait is
    /// public, and a handler that serves no transitions must keep
    /// compiling — and must answer "not served here", never nothing.
    async fn read_range_transitions(
        &self,
        _request: AdminReadRangeTransitionsRequest,
    ) -> TransportResult<AdminReadRangeTransitionsResponse> {
        Err(TransportError::Protocol(
            "this admin handler does not serve transition reads".to_owned(),
        ))
    }
    /// Linearizable read of a group's committed cursor on a range (#457 slice
    /// 2b): what a Kafka gateway answers OffsetFetch with. Defaulted to a
    /// refusal, as the transition read is.
    async fn read_group_cursor(
        &self,
        _request: AdminReadGroupCursorRequest,
    ) -> TransportResult<AdminReadGroupCursorResponse> {
        Err(TransportError::Protocol(
            "this admin handler does not serve group cursor reads".to_owned(),
        ))
    }
    /// Linearizable read of a range's recorded replica set (#553). Defaulted
    /// to a refusal, as the transition read is.
    async fn read_range_replica_set(
        &self,
        _request: AdminReadRangeReplicaSetRequest,
    ) -> TransportResult<AdminReadRangeReplicaSetResponse> {
        Err(TransportError::Protocol(
            "this admin handler does not serve replica set reads".to_owned(),
        ))
    }
    /// Linearizable read of a range's live promotion attestation (#636).
    /// Defaulted to a refusal, as the transition read is - and a refusal
    /// is read by every caller as "no attestation", which is the safe
    /// answer: Unknown answers stay uncounted.
    async fn read_promotion_attestation(
        &self,
        _request: AdminReadPromotionAttestationRequest,
    ) -> TransportResult<AdminReadPromotionAttestationResponse> {
        Err(TransportError::Protocol(
            "this admin handler does not serve promotion attestation reads".to_owned(),
        ))
    }
    /// Linearizable read of what a range's replicas confirmed. Defaulted to a
    /// refusal, as the others are.
    async fn read_range_replica_positions(
        &self,
        _request: AdminReadRangeReplicaPositionsRequest,
    ) -> TransportResult<AdminReadRangeReplicaPositionsResponse> {
        Err(TransportError::Protocol(
            "this admin handler does not serve replica position reads".to_owned(),
        ))
    }
    /// Linearizable read of the cluster's feature level and what each node
    /// reported it runs (#634). Defaulted to a refusal, as the others are.
    async fn read_cluster_versions(
        &self,
        _request: crate::transport::wire::AdminReadClusterVersionsRequest,
    ) -> TransportResult<crate::transport::wire::AdminReadClusterVersionsResponse> {
        Err(TransportError::Protocol(
            "this admin handler does not serve cluster version reads".to_owned(),
        ))
    }
    /// Linearizable read of the tail of attributed commands (#706): who asked
    /// for each of the last audited operator commands. Defaulted to a
    /// refusal, as the others are.
    async fn read_audit_tail(
        &self,
        _request: crate::transport::wire::AdminReadAuditTailRequest,
    ) -> TransportResult<crate::transport::wire::AdminReadAuditTailResponse> {
        Err(TransportError::Protocol(
            "this admin handler does not serve audit tail reads".to_owned(),
        ))
    }
    /// Write a backup of the state where this node is configured to, if it
    /// leads. Defaulted to a refusal, as the others are.
    async fn backup(&self) -> TransportResult<AdminBackupResponse> {
        Err(TransportError::Protocol(
            "this admin handler does not write backups".to_owned(),
        ))
    }
}

/// A bootstrap or membership operation that succeeded (#706): the reply the
/// client gets, and the log id of the membership entry it committed, which
/// only the endpoint's record carries.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ClusterChangeDone {
    pub response: AdminMembershipResponse,
    /// The membership entry this operation committed; `None` when the
    /// handler cannot say.
    pub log_id: Option<WireLogId>,
    /// The log index of the membership intent the leader committed before
    /// the change, naming who asked (#706, feature level 10): for a retry
    /// under the same request id, the index the first attempt recorded it
    /// at, which is the one the replicas' records carry. An index and no
    /// term: a retry's leader knows the first index from the dedup table,
    /// not its term. `None` below the level, for a bootstrap, and when the
    /// handler records none.
    pub intent_log_index: Option<u64>,
}

/// A bootstrap or membership operation that did not succeed (#706): the error
/// the client gets, and the membership intent that is in the log all the
/// same, which only the endpoint's record names.
#[derive(Debug, thiserror::Error)]
#[error("{error}")]
pub struct ClusterChangeFailed {
    pub error: TransportError,
    /// The log index of the intent committed before the change failed, as in
    /// [`ClusterChangeDone::intent_log_index`]; `None` when none was.
    pub intent_log_index: Option<u64>,
}

impl From<TransportError> for ClusterChangeFailed {
    fn from(error: TransportError) -> Self {
        Self {
            error,
            intent_log_index: None,
        }
    }
}

/// What [`AdminClient::cluster_change_or_older`] sent and got back.
#[derive(Debug)]
pub struct ClusterChangeSent {
    /// The membership as the answering node sees it, or why it failed.
    pub result: TransportResult<AdminMembershipResponse>,
    /// `false` when the metadata node predates kind 33 and the operation went
    /// in its older form, whether that then succeeded or not: the endpoint's
    /// record has no request id to join the client's on.
    pub request_id_carried: bool,
}

/// Admin server, with or without TLS.
pub struct AdminServer {
    /// `None` means PLAINTEXT. Not a missing acceptor to be filled in later —
    /// the absence is the configuration, decided before any connection exists.
    acceptor: Option<TlsAcceptor>,
    handler: Arc<dyn AdminHandler>,
    authorizer: Arc<AdminAuthorizer>,
    /// Only consulted when `acceptor` is `None`; TLS endpoints carry identity
    /// and are bound wherever the operator chooses.
    exposure: PlaintextExposure,
    /// How many connections are served at once (#732, M6).
    limit: Arc<ConnectionLimit>,
    requests: AdminRequests,
}

/// The requests an admin server is working on, for an orderly stop. Only the
/// endpoint can write who asked for what and how it ended (#694), so a node
/// that ends in between leaves a change without that record.
#[derive(Clone)]
pub struct AdminRequests(Arc<Semaphore>);

impl AdminRequests {
    /// More than the connections of a server, each of which has one request.
    const ALL: u32 = 1 << 24;

    fn new() -> Self {
        Self(Arc::new(Semaphore::new(Self::ALL as usize)))
    }

    /// Held while a request is worked on and answered; `None` once the server
    /// is stopping.
    fn begin(&self) -> Option<OwnedSemaphorePermit> {
        Arc::clone(&self.0).try_acquire_owned().ok()
    }

    /// Take no new request, and wait until those that have begun are answered.
    /// `Err` is how many were not when `within` had passed.
    pub async fn finish(&self, within: std::time::Duration) -> Result<(), usize> {
        // Waiting for all permits takes each one that becomes free, so none is
        // left for a new request.
        let all = tokio::time::timeout(within, self.0.acquire_many(Self::ALL)).await;
        self.0.close();
        match &all {
            Ok(Ok(_)) => Ok(()),
            _ => Err(Self::ALL as usize - self.0.available_permits()),
        }
    }
}

/// How far a PLAINTEXT admin endpoint may be reachable.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum PlaintextExposure {
    /// The default, and a refusal rather than a warning: loopback or nothing.
    LoopbackOnly,
    /// Explicitly acknowledged at the call site.
    AnyInterface,
}

impl AdminServer {
    /// Build a server that authenticates but does not authorize (#238).
    ///
    /// Equivalent to [`AdminServer::with_authorization`] with
    /// [`AdminAuthorizer::permissive`]. Kept so existing call sites and tests
    /// that predate the policy compile unchanged.
    pub fn new(material: TlsMaterial, handler: Arc<dyn AdminHandler>) -> TransportResult<Self> {
        Self::with_authorization(material, handler, AdminAuthorizer::permissive())
    }

    pub fn with_authorization(
        material: TlsMaterial,
        handler: Arc<dyn AdminHandler>,
        authorizer: AdminAuthorizer,
    ) -> TransportResult<Self> {
        Ok(Self {
            acceptor: Some(super::tls::build_server_acceptor(material)?),
            handler,
            authorizer: Arc::new(authorizer),
            // Unused for a TLS endpoint, which carries caller identity.
            exposure: PlaintextExposure::LoopbackOnly,
            limit: Arc::new(ConnectionLimit::meta_admin(DEFAULT_MAX_ADMIN_CONNECTIONS)),
            requests: AdminRequests::new(),
        })
    }

    /// Serve the admin plane WITHOUT TLS, on the loopback interface only (#294).
    ///
    /// For local development, CI, and single-node evaluation, where requiring a
    /// minted PKI to start the engine at all is a real barrier and encrypting a
    /// loopback socket buys nothing.
    ///
    /// REFUSES AN ENFORCING AUTHORIZER, and this is the load-bearing part.
    /// Admin authorization identifies callers by the Common Name of their
    /// client certificate; with no TLS there is no certificate, so there is no
    /// CN, so there is no identity to match a policy against. Accepting the
    /// combination would mean an operator who had configured
    /// `admin_authorization` — deliberately, to restrict cluster commands —
    /// would silently get an endpoint where every caller is permitted. A policy
    /// that cannot be enforced must not be accepted quietly; #81 exists because
    /// something defaulted a credential, and this is the same class of mistake
    /// wearing different clothes.
    pub fn plaintext(
        handler: Arc<dyn AdminHandler>,
        authorizer: AdminAuthorizer,
    ) -> TransportResult<Self> {
        if authorizer.is_enforcing() {
            return Err(TransportError::Identity(
                "admin_authorization names operator CNs, but a plaintext admin endpoint has no \
                 client certificate and therefore no CN to match: the policy could not be \
                 enforced and every caller would be permitted. Either enable TLS on this plane \
                 or remove the authorization policy."
                    .to_owned(),
            ));
        }
        Ok(Self {
            acceptor: None,
            handler,
            authorizer: Arc::new(authorizer),
            exposure: PlaintextExposure::LoopbackOnly,
            limit: Arc::new(ConnectionLimit::meta_admin(DEFAULT_MAX_ADMIN_CONNECTIONS)),
            requests: AdminRequests::new(),
        })
    }

    /// Plaintext admin on a NON-LOOPBACK address, acknowledged explicitly.
    ///
    /// Separate constructor rather than a boolean, because the risk deserves a
    /// name at the call site. A plaintext admin endpoint has no client
    /// certificate, so no caller identity, so no authorization is possible —
    /// `authorize_cluster` permits everyone when no operators are configured,
    /// which is correct for an unconfigured endpoint and catastrophic for an
    /// exposed one. Anything that reaches this port can run `meta init`,
    /// change membership, and propose arbitrary commands.
    ///
    /// On loopback that is a development convenience and the blast radius is
    /// the machine. Bound to a routable address it is an unauthenticated
    /// control plane, and nothing about the config would have said so — which
    /// is why the default refuses and this exists to be typed deliberately.
    pub fn plaintext_on_any_interface(
        handler: Arc<dyn AdminHandler>,
        authorizer: AdminAuthorizer,
    ) -> TransportResult<Self> {
        let mut server = Self::plaintext(handler, authorizer)?;
        server.exposure = PlaintextExposure::AnyInterface;
        Ok(server)
    }

    /// Serve at most `max` connections at once (#732, M6); the default is
    /// [`DEFAULT_MAX_ADMIN_CONNECTIONS`]. A connection over the cap is closed
    /// at accept and counted on [`AdminServer::connection_limit`].
    pub fn with_max_connections(mut self, max: usize) -> Self {
        self.limit = Arc::new(
            ConnectionLimit::meta_admin(max)
                .with_handshake_deadline(self.limit.handshake_deadline())
                .with_idle_limit(self.limit.idle_limit()),
        );
        self
    }

    /// Close a connection that has not sent its first request within
    /// `deadline` of accept (default
    /// [`super::limit::DEFAULT_HANDSHAKE_DEADLINE`]), so a silent socket
    /// cannot hold a slot.
    pub fn with_handshake_deadline(mut self, deadline: std::time::Duration) -> Self {
        self.limit = Arc::new(
            ConnectionLimit::meta_admin(self.limit.max())
                .with_handshake_deadline(deadline)
                .with_idle_limit(self.limit.idle_limit()),
        );
        self
    }

    /// Close a served connection after `limit` without a request (default
    /// [`super::limit::DEFAULT_IDLE_LIMIT`]), so an idle client cannot hold a
    /// slot.
    pub fn with_idle_limit(mut self, limit: std::time::Duration) -> Self {
        self.limit = Arc::new(
            ConnectionLimit::meta_admin(self.limit.max())
                .with_handshake_deadline(self.limit.handshake_deadline())
                .with_idle_limit(limit),
        );
        self
    }

    /// The cap and its refusal count, for the node's metrics.
    pub fn connection_limit(&self) -> Arc<ConnectionLimit> {
        Arc::clone(&self.limit)
    }

    /// What the server is working on, for the node's stop.
    pub fn requests(&self) -> AdminRequests {
        self.requests.clone()
    }

    pub async fn serve(self, listener: TcpListener) -> TransportResult<()> {
        // CHECKED AT BIND TIME, not per connection: the question is about the
        // address this endpoint is reachable on, and answering it once means a
        // misconfigured deployment fails to start rather than serving until the
        // first unwanted caller arrives.
        if self.acceptor.is_none() {
            let bound = listener.local_addr()?;
            if self.exposure == PlaintextExposure::LoopbackOnly && !bound.ip().is_loopback() {
                return Err(TransportError::Identity(format!(
                    "refusing to serve a plaintext admin endpoint on {bound}: it is not a \
                     loopback address, and a plaintext endpoint has no client certificate and \
                     therefore no caller identity — every peer that can reach this port could \
                     run `meta init`, change membership, and propose arbitrary commands. Bind \
                     to 127.0.0.1 for local use, enable TLS to expose it, or construct the \
                     server with `plaintext_on_any_interface` if that is genuinely intended."
                )));
            }
            crate::stderr_line!(
                "warning: admin endpoint {bound} is PLAINTEXT and UNAUTHENTICATED: it carries no \
                 client certificate, so no caller identity exists and admin authorization cannot \
                 apply. Every reachable peer may change cluster membership and grant range leases."
            );
        }
        loop {
            let (tcp, peer) = super::accept::accept_retrying(
                "metadata admin listener",
                super::accept::ACCEPT_RETRY_DELAY,
                || listener.accept(),
            )
            .await;
            super::no_delay("metadata admin listener", tcp.set_nodelay(true));
            // Over the cap: closed now, before the handshake, and counted.
            let Some(slot) = self.limit.admit(peer) else {
                drop(tcp);
                continue;
            };
            let acceptor = self.acceptor.clone();
            let handler = Arc::clone(&self.handler);
            let authorizer = Arc::clone(&self.authorizer);
            let limit = Arc::clone(&self.limit);
            let requests = self.requests.clone();
            tokio::spawn(async move {
                let _slot = slot;
                let _ = serve_admin_connection(
                    acceptor, tcp, handler, authorizer, &limit, &requests, peer,
                )
                .await;
            });
        }
    }
}

/// Say (rate-limited) that a request was not run because it, or the name in
/// the certificate behind it, could not be read. There is no audit record of
/// one: who asked, or for what, is not known. Called where they are read, not
/// for what an answer fails with: that request ran.
fn warn_unread(peer: IpAddr, error: &TransportError) {
    // A connection that broke or was closed: an ordinary end.
    if matches!(error, TransportError::Closed | TransportError::Io(_)) {
        return;
    }
    let newer = super::peer::from_newer_release(error);
    let message = unread_message(peer, error, newer);
    #[cfg(test)]
    UNREAD.with_borrow_mut(|said| said.push(message.clone()));
    let key = if newer { "admin-newer" } else { "admin-unread" };
    warn_rate_limited(key, &message);
}

#[cfg(test)]
thread_local! {
    /// What [`warn_unread`] said on this thread, also when it was not printed.
    static UNREAD: std::cell::RefCell<Vec<String>> = const { std::cell::RefCell::new(Vec::new()) };
}

fn unread_message(peer: IpAddr, error: &TransportError, newer: bool) -> String {
    let advice = if newer {
        "It is of a newer release than this node, which is expected while a rollout goes on and \
         ends when this node is upgraded too"
            .to_owned()
    } else {
        format!(
            "If this is a client of yours, check that its certificate has a Common Name; if not, \
             find what at {peer} connects"
        )
    };
    format!(
        "the admin endpoint did not run a request from {peer}, because it could not read the \
         request or the certificate: {error}. There is no audit record of it. {advice}"
    )
}

/// The request in `decoded`. One that cannot be decoded is said.
fn read_request<T, E: Into<TransportError>>(
    caller: &ProposalCaller,
    decoded: Result<T, E>,
) -> TransportResult<T> {
    decoded.map_err(|error| {
        let error: TransportError = error.into();
        if let Some(peer) = caller.peer {
            warn_unread(peer, &error);
        }
        error
    })
}

async fn serve_admin_connection(
    acceptor: Option<TlsAcceptor>,
    tcp: TcpStream,
    handler: Arc<dyn AdminHandler>,
    authorizer: Arc<AdminAuthorizer>,
    limit: &ConnectionLimit,
    requests: &AdminRequests,
    peer: SocketAddr,
) -> TransportResult<()> {
    // One deadline from accept to the first request (#732): the connection
    // holds a slot, and one that never speaks must not hold it forever.
    let deadline = tokio::time::Instant::now() + limit.handshake_deadline();
    let established = tokio::time::timeout_at(deadline, async {
        // Judged before the handshake or the first frame (#294 slice 6): a
        // peer speaking the other transport is refused by name instead of
        // failing as a bad magic here and a reset there.
        if let DialectVerdict::Refused(message) =
            judge_dialect(&tcp, "admin", "admin_transport", acceptor.is_some()).await?
        {
            return Err(TransportError::CrossMode(message));
        }
        Ok(match acceptor {
            Some(acceptor) => MaybeTls::Tls(Box::new(
                acceptor
                    .accept(tcp)
                    .await
                    .map_err(|error| TransportError::Tls(format!("admin accept: {error}")))?
                    .into(),
            )),
            None => MaybeTls::Plain(tcp),
        })
    })
    .await;
    let Ok(established) = established else {
        limit.handshake_expired(peer);
        return Ok(());
    };
    let mut stream = established?;
    // Identity is established once, from the certificate the handshake already
    // verified, and is fixed for the connection's lifetime. Deriving it
    // per-frame would invite a caller to influence it through frame content;
    // here the only input is the chain the CA signed.
    let address = peer.ip().to_canonical();
    let identity = match stream.peer_certificates().and_then(|certs| certs.first()) {
        Some(leaf) => {
            let name = super::tls::common_name_from_cert(leaf)
                .inspect_err(|error| warn_unread(address, error))?;
            AdminIdentity::from_common_name(&name)
        }
        // No TLS, therefore no certificate, therefore NO IDENTITY. Reached only
        // on a plaintext endpoint, which `AdminServer::plaintext` has already
        // refused to build with an enforcing authorizer — so the permissive
        // authorizer is the only one that can see this, and it treats every
        // caller alike anyway. The identity is still explicit rather than
        // invented, because it is what a log line or a refusal will name.
        //
        // Under TLS this branch is unreachable: the acceptor carries a WebPki
        // client verifier, so a certificate-less handshake never completes.
        None if !stream.is_encrypted() => AdminIdentity::Anonymous,
        None => {
            return Err(TransportError::Identity(
                "admin client completed a TLS handshake without presenting a certificate"
                    .to_owned(),
            ))
        }
    };
    // Warned once per connection (#694): the audit records of its writes
    // name no actor, and the operator should know why.
    let mut warned_anonymous = false;
    // Observed from the socket at accept, once: it is what the leader records
    // beside the certificate's identity (#706).
    let caller = ProposalCaller {
        identity: identity.clone(),
        peer: Some(address),
    };
    let mut first = true;
    loop {
        let read = if std::mem::take(&mut first) {
            match tokio::time::timeout_at(deadline, read_frame(&mut stream)).await {
                Ok(read) => read,
                Err(_) => {
                    limit.handshake_expired(peer);
                    return Ok(());
                }
            }
        } else {
            match tokio::time::timeout(limit.idle_limit(), read_frame(&mut stream)).await {
                Ok(read) => read,
                Err(_) => {
                    limit.idle_expired(peer);
                    return Ok(());
                }
            }
        };
        let frame = match read {
            Ok(frame) => frame,
            Err(TransportError::Closed) => return Ok(()),
            Err(error) => {
                warn_unread(address, &error);
                return Err(error);
            }
        };
        // The node stops: nothing was done with this request, and the client
        // asks another node.
        let Some(_answered) = requests.begin() else {
            return Ok(());
        };
        if identity == AdminIdentity::Anonymous && !warned_anonymous && is_write(frame.kind) {
            warned_anonymous = true;
            crate::stderr_line!(
                "warning: a write on the plaintext admin endpoint: the caller presented no \
                 certificate, so its audit records name no actor (anonymous). The request is \
                 handled as before. To attribute admin commands, serve the admin endpoint over \
                 mTLS (admin_transport: tls) with one certificate per operator"
            );
        }
        let response = match dispatch_admin(handler.as_ref(), &authorizer, &caller, frame).await {
            Ok(frame) => frame,
            // The redirect survives the trip to the wire. Building the frame
            // from `to_string()` alone is where it used to be lost: the server
            // knew which node to name and sent only prose about it.
            Err(error) => VtpmFrame {
                kind: KIND_ADMIN_ERROR,
                payload: AdminError {
                    message: truncate_error(&error.to_string()),
                    not_leader: match &error {
                        TransportError::NotLeader { leader, .. } => {
                            Some(NotLeaderHint { leader: *leader })
                        }
                        _ => None,
                    },
                }
                .encode()?,
            },
        };
        // A client that does not take its answer holds its slot too.
        let written = write_frame(&mut stream, &response);
        let Ok(written) = tokio::time::timeout(limit.idle_limit(), written).await else {
            limit.idle_expired(peer);
            return Ok(());
        };
        written?;
    }
}

/// Whether `error` is a metadata node refusing a bootstrap or membership
/// request with a request id because it predates it (#706): its
/// dispatcher's unknown-kind refusal, which is all an older node can say
/// about kind 33. It ran nothing.
pub fn predates_cluster_change_request(error: &TransportError) -> bool {
    matches!(error, TransportError::Protocol(message)
        if *message == TransportError::UnexpectedKind(KIND_ADMIN_CLUSTER_CHANGE_REQ).to_string())
}

/// What a metadata node that predates the replica-set read answers it with:
/// its dispatcher's unknown-kind refusal, from the same Display.
fn predates_replica_set_read() -> String {
    TransportError::UnexpectedKind(KIND_ADMIN_READ_RANGE_REPLICA_SET_REQ).to_string()
}

/// Whether `error` is a metadata node refusing the cluster-versions read
/// because it predates it (#634): its dispatcher's unknown-kind refusal.
pub fn predates_cluster_versions_read(error: &TransportError) -> bool {
    matches!(error, TransportError::Protocol(message)
        if *message == TransportError::UnexpectedKind(
            crate::transport::wire::KIND_ADMIN_READ_CLUSTER_VERSIONS_REQ
        )
        .to_string())
}

/// Whether `error` is a metadata node refusing the audit-tail read because
/// it predates it (#706): its dispatcher's unknown-kind refusal, which is all
/// an older node can say about kind 34.
pub fn predates_audit_tail_read(error: &TransportError) -> bool {
    matches!(error, TransportError::Protocol(message)
        if *message == TransportError::UnexpectedKind(
            crate::transport::wire::KIND_ADMIN_READ_AUDIT_TAIL_REQ
        )
        .to_string())
}

/// Whether `error` is a metadata node refusing a backup because it predates the
/// request: its dispatcher's unknown-kind refusal. It wrote nothing.
pub fn predates_backup_request(error: &TransportError) -> bool {
    matches!(error, TransportError::Protocol(message)
        if *message == TransportError::UnexpectedKind(KIND_ADMIN_BACKUP_REQ).to_string())
}

/// Whether `error` is a metadata node refusing the read of replica positions
/// because it predates it: its dispatcher's unknown-kind refusal.
pub fn predates_replica_positions_read(error: &TransportError) -> bool {
    matches!(error, TransportError::Protocol(message)
        if *message == TransportError::UnexpectedKind(
            KIND_ADMIN_READ_RANGE_REPLICA_POSITIONS_REQ
        )
        .to_string())
}

/// Whether metadata refused a promotion report BECAUSE it carries lineage
/// verdicts (#577), so the same report without them is the one to send.
///
/// Two releases refuse it, each in its own words, both before anything is
/// replicated:
///
/// * one with feature levels, below [`crate::LINEAGE_VERDICTS_FEATURE_LEVEL`]:
///   the gate's `FeatureNotEnabled`, from its Display;
/// * v0.6.0 and older, which cannot decode the outcome tag at all: the
///   codec's unknown-tag Display, which v0.6.0 renders identically (its
///   `CodecError::UnknownTag` is `"unknown {what} tag {tag}"` with `what =
///   "promotion outcome"`, unchanged since v0.5.0).
///
/// Recognized by TEXT because that is all the admin wire carries for either;
/// both strings are pinned by tests, so a rewording fails a test instead of
/// leaving every promotion on an older tier unreportable - and an
/// unreportable promotion is one that never serves (persist before expose).
/// Anything else (a timeout, a lost connection, a redirect) is NOT this: the
/// report is retried as it was, not downgraded.
pub fn refuses_lineage_verdicts(error: &TransportError) -> bool {
    let TransportError::Protocol(message) = error else {
        return false;
    };
    let gate = crate::raft::ConsensusError::FeatureNotEnabled {
        needed: crate::command::LINEAGE_VERDICTS_FEATURE_LEVEL,
        enabled: 0,
    }
    .to_string();
    // The gate's text up to the level it needs, so the cluster's current
    // level (which follows) does not have to match.
    let gate_prefix = gate
        .split(" and the cluster runs at")
        .next()
        .unwrap_or(&gate);
    let undecodable = crate::wire::CodecError::UnknownTag {
        what: "promotion outcome",
        tag: 3,
    }
    .to_string();
    message.starts_with(gate_prefix) || message.contains(&undecodable)
}

/// Whether metadata refused a data node's version report (#634) because the
/// tier is not yet at the level that records it, so the node should simply
/// ask again later.
///
/// Two releases refuse it, each in its own words, both before anything is
/// replicated: one with feature levels below
/// [`crate::command::NODE_VERSION_REPORTS_FEATURE_LEVEL`], with the gate's
/// `FeatureNotEnabled`; and one that cannot decode the command kind at all.
pub fn refuses_version_report(error: &TransportError) -> bool {
    let TransportError::Protocol(message) = error else {
        return false;
    };
    let gate = crate::raft::ConsensusError::FeatureNotEnabled {
        needed: crate::command::NODE_VERSION_REPORTS_FEATURE_LEVEL,
        enabled: 0,
    }
    .to_string();
    let gate_prefix = gate
        .split(" and the cluster runs at")
        .next()
        .unwrap_or(&gate);
    let undecodable = crate::wire::CodecError::UnknownTag {
        what: "command kind",
        tag: 38,
    }
    .to_string();
    message.starts_with(gate_prefix) || message.contains(&undecodable)
}

/// Whether metadata refused a holder's own lease release (#732) because the
/// tier cannot record it yet, so the holder-less release is the one to send.
///
/// Two releases refuse it, each in its own words, both before anything is
/// replicated: one with feature levels below
/// [`crate::command::HOLDER_RELEASE_FEATURE_LEVEL`], with the gate's
/// `FeatureNotEnabled`; and one that cannot decode the command kind at all
/// (kind 41). Anything else - an authorization refusal, a lost connection -
/// is not this, and the release is not retried in the older form.
pub fn refuses_holder_release(error: &TransportError) -> bool {
    let TransportError::Protocol(message) = error else {
        return false;
    };
    let gate = crate::raft::ConsensusError::FeatureNotEnabled {
        needed: crate::command::HOLDER_RELEASE_FEATURE_LEVEL,
        enabled: 0,
    }
    .to_string();
    let gate_prefix = gate
        .split(" and the cluster runs at")
        .next()
        .unwrap_or(&gate);
    let undecodable = crate::wire::CodecError::UnknownTag {
        what: "command kind",
        tag: 41,
    }
    .to_string();
    message.starts_with(gate_prefix) || message.contains(&undecodable)
}

/// Whether metadata refused a renewal because it cannot record the replicas'
/// positions in it yet, so the renewal without them is the one to send. As
/// [`refuses_holder_release`], for
/// [`crate::command::REPLICA_POSITIONS_FEATURE_LEVEL`] and command kind 42.
pub fn refuses_replica_positions(error: &TransportError) -> bool {
    let TransportError::Protocol(message) = error else {
        return false;
    };
    let gate = crate::raft::ConsensusError::FeatureNotEnabled {
        needed: crate::command::REPLICA_POSITIONS_FEATURE_LEVEL,
        enabled: 0,
    }
    .to_string();
    let gate_prefix = gate
        .split(" and the cluster runs at")
        .next()
        .unwrap_or(&gate);
    let undecodable = crate::wire::CodecError::UnknownTag {
        what: "command kind",
        tag: 42,
    }
    .to_string();
    message.starts_with(gate_prefix) || message.contains(&undecodable)
}

/// Whether metadata refused a promotion report BECAUSE it carries a payload
/// of the override's level (#636): the lineage-unproven refusal reason, or
/// an attestation. Recognized as [`refuses_lineage_verdicts`] recognizes its
/// own payload, by the gate's text below
/// [`crate::PROMOTE_UNPROVEN_FEATURE_LEVEL`] or by an older codec's
/// unknown-tag text, and nothing else.
///
/// The two payloads need opposite responses. A refusal reason has an older
/// form (`QuorumUnavailable`, which it was recorded as before), so the
/// report goes again in that form; an attested promotion has none, and is
/// simply not recorded - and so never exposed.
pub fn refuses_promote_unproven(error: &TransportError) -> bool {
    let TransportError::Protocol(message) = error else {
        return false;
    };
    let gate = crate::raft::ConsensusError::FeatureNotEnabled {
        needed: crate::command::PROMOTE_UNPROVEN_FEATURE_LEVEL,
        enabled: 0,
    }
    .to_string();
    let gate_prefix = gate
        .split(" and the cluster runs at")
        .next()
        .unwrap_or(&gate);
    let undecodable = [
        crate::wire::CodecError::UnknownTag {
            what: "promotion refusal",
            tag: 5,
        },
        crate::wire::CodecError::UnknownTag {
            what: "promotion outcome",
            tag: 4,
        },
    ]
    .map(|error| error.to_string());
    message.starts_with(gate_prefix) || undecodable.iter().any(|text| message.contains(text))
}

fn truncate_error(message: &str) -> String {
    let max = crate::command::MAX_ERROR_DETAIL_BYTES;
    if message.len() <= max {
        return message.to_owned();
    }
    let mut end = max;
    while end > 0 && !message.is_char_boundary(end) {
        end -= 1;
    }
    message[..end].to_owned()
}

/// Resolve `host:port` (DNS name or literal) to a socket address.
pub fn resolve_endpoint(endpoint: &str) -> TransportResult<SocketAddr> {
    endpoint.to_socket_addrs()?.next().ok_or_else(|| {
        TransportError::Protocol(format!("endpoint {endpoint:?} resolved to no addresses"))
    })
}

/// Whether an admin frame asks for a change: a proposal, bootstrap or a
/// membership change, in the legacy form (kinds 15 to 17) or the one that
/// carries a request id (kind 33, which `vtopctl meta` sends first since
/// #706; leaving it out silenced the anonymous-write warning for those
/// commands). A backup counts as one: it changes no record of the cluster, and
/// puts a file on the disk of a node. Everything else is a read.
fn is_write(kind: u16) -> bool {
    matches!(
        kind,
        KIND_ADMIN_PROPOSE_REQ
            | KIND_ADMIN_INIT_REQ
            | KIND_ADMIN_ADD_LEARNER_REQ
            | KIND_ADMIN_CHANGE_MEMBERSHIP_REQ
            | KIND_ADMIN_CLUSTER_CHANGE_REQ
            | KIND_ADMIN_BACKUP_REQ
    )
}

/// Dispatch one admin frame, authorizing it first.
///
/// Every arm authorizes **before** calling the handler, and the authorization
/// is what the arm's own frame kind implies — reads are open, membership RPCs
/// are operator-only, and a proposal is classified by the command it carries.
/// A refusal returns [`TransportError::Unauthorized`], which the caller turns
/// into an admin error frame; the connection stays open so a client that
/// overreached once can continue with requests it is entitled to make.
async fn dispatch_admin(
    handler: &dyn AdminHandler,
    authorizer: &AdminAuthorizer,
    caller: &ProposalCaller,
    frame: VtpmFrame,
) -> TransportResult<VtpmFrame> {
    let identity = &caller.identity;
    match frame.kind {
        KIND_ADMIN_STATUS_REQ => {
            read_request(caller, AdminStatusRequest::decode(&frame.payload))?;
            authorize(authorizer.authorize_read(identity))?;
            let response = handler.status().await?;
            Ok(VtpmFrame {
                kind: KIND_ADMIN_STATUS_RESP,
                payload: response.encode()?,
            })
        }
        KIND_ADMIN_READ_RANGE_LEASE_REQ => {
            let request = read_request(caller, AdminReadRangeLeaseRequest::decode(&frame.payload))?;
            authorize(authorizer.authorize_read(identity))?;
            let response = handler.read_range_lease(request).await?;
            Ok(VtpmFrame {
                kind: KIND_ADMIN_READ_RANGE_LEASE_RESP,
                payload: response.encode(),
            })
        }
        KIND_ADMIN_READ_SEGMENT_PLACEMENT_REQ => {
            let request = read_request(
                caller,
                AdminReadSegmentPlacementRequest::decode(&frame.payload),
            )?;
            // A READ, not a command. The placement it returns is the input to
            // commands the caller may well not be allowed to issue, and
            // requiring command authority to look would push operators toward
            // holding a stronger certificate than the task needs.
            authorize(authorizer.authorize_read(identity))?;
            let response = handler.read_segment_placement(request).await?;
            Ok(VtpmFrame {
                kind: KIND_ADMIN_READ_SEGMENT_PLACEMENT_RESP,
                payload: response.encode(),
            })
        }
        KIND_ADMIN_READ_RANGE_TRANSITIONS_REQ => {
            let request = read_request(
                caller,
                AdminReadRangeTransitionsRequest::decode(&frame.payload),
            )?;
            // A read: the chain is evidence anybody entitled to look at the
            // cluster may check, and requiring command authority to read it
            // would defeat the point of keeping it.
            authorize(authorizer.authorize_read(identity))?;
            let response = handler.read_range_transitions(request).await?;
            Ok(VtpmFrame {
                kind: KIND_ADMIN_READ_RANGE_TRANSITIONS_RESP,
                payload: response.encode()?,
            })
        }
        KIND_ADMIN_READ_GROUP_CURSOR_REQ => {
            let request =
                read_request(caller, AdminReadGroupCursorRequest::decode(&frame.payload))?;
            // A read, like the others: what a group committed is evidence
            // anybody entitled to look at the cluster may check.
            authorize(authorizer.authorize_read(identity))?;
            let response = handler.read_group_cursor(request).await?;
            Ok(VtpmFrame {
                kind: KIND_ADMIN_READ_GROUP_CURSOR_RESP,
                payload: response.encode()?,
            })
        }
        KIND_ADMIN_READ_RANGE_REPLICA_SET_REQ => {
            let request = read_request(
                caller,
                AdminReadRangeReplicaSetRequest::decode(&frame.payload),
            )?;
            // A read, like the others: which nodes a range's quorum is
            // counted over is for anybody entitled to look at the cluster.
            authorize(authorizer.authorize_read(identity))?;
            let response = handler.read_range_replica_set(request).await?;
            Ok(VtpmFrame {
                kind: KIND_ADMIN_READ_RANGE_REPLICA_SET_RESP,
                payload: response.encode()?,
            })
        }
        KIND_ADMIN_READ_PROMOTION_ATTESTATION_REQ => {
            let request = read_request(
                caller,
                AdminReadPromotionAttestationRequest::decode(&frame.payload),
            )?;
            // A read, like the others: an operator's override on a range is
            // for anybody entitled to look at the cluster - the audit needs
            // it most.
            authorize(authorizer.authorize_read(identity))?;
            let response = handler.read_promotion_attestation(request).await?;
            Ok(VtpmFrame {
                kind: KIND_ADMIN_READ_PROMOTION_ATTESTATION_RESP,
                payload: response.encode()?,
            })
        }
        KIND_ADMIN_READ_RANGE_REPLICA_POSITIONS_REQ => {
            let request = read_request(
                caller,
                AdminReadRangeReplicaPositionsRequest::decode(&frame.payload),
            )?;
            // A read, like the others: node ids and offsets, which a data node
            // needs when it is a candidate.
            authorize(authorizer.authorize_read(identity))?;
            let response = handler.read_range_replica_positions(request).await?;
            Ok(VtpmFrame {
                kind: KIND_ADMIN_READ_RANGE_REPLICA_POSITIONS_RESP,
                payload: response.encode()?,
            })
        }
        crate::transport::wire::KIND_ADMIN_READ_CLUSTER_VERSIONS_REQ => {
            let request = read_request(
                caller,
                crate::transport::wire::AdminReadClusterVersionsRequest::decode(&frame.payload),
            )?;
            // A read, like the others: what each node runs is for anybody
            // entitled to look at the cluster, and a data node polls the
            // level with its own identity.
            authorize(authorizer.authorize_read(identity))?;
            let response = handler.read_cluster_versions(request).await?;
            Ok(VtpmFrame {
                kind: crate::transport::wire::KIND_ADMIN_READ_CLUSTER_VERSIONS_RESP,
                payload: response.encode()?,
            })
        }
        crate::transport::wire::KIND_ADMIN_READ_AUDIT_TAIL_REQ => {
            let request = read_request(
                caller,
                crate::transport::wire::AdminReadAuditTailRequest::decode(&frame.payload),
            )?;
            // Operator-only, unlike the other reads (#706): the tail names
            // operators and the addresses they came from, and no node needs
            // it. A refused read changes nothing and is not replicated; the
            // caller is told why, and the refusal is audited like every other
            // one of the policy.
            if let Err(refusal) = authorizer.authorize_cluster(identity) {
                crate::audit::emit(&crate::audit::read_refusal(
                    identity,
                    "ReadAuditTail",
                    format!("{}; nothing was read", refusal.message()),
                ));
                return Err(TransportError::Unauthorized(refusal.message()));
            }
            let response = handler.read_audit_tail(request).await?;
            Ok(VtpmFrame {
                kind: crate::transport::wire::KIND_ADMIN_READ_AUDIT_TAIL_RESP,
                payload: response.encode()?,
            })
        }
        KIND_ADMIN_PROPOSE_REQ => {
            let request = read_request(caller, AdminProposeRequest::decode(&frame.payload))?;
            // The actor of a command is assigned by the serving leader from
            // the connection's certificate (#706), never by the client. A
            // command that arrives already attributed would let a caller
            // choose who the log says asked, so it is refused before
            // authorization, and the refusal is audited like any other.
            if matches!(request.command, MetadataCommand::Attributed { .. }) {
                let reason = "refused: the command arrived already attributed (kind 40). The \
                              serving leader assigns the actor from the certificate of the \
                              connection, and a client cannot choose it. Nothing was proposed";
                crate::audit::emit(&crate::audit::refusal(
                    identity,
                    &request.command,
                    reason.to_owned(),
                ));
                return Err(TransportError::Refused(reason.to_owned()));
            }
            // Every refusal is audited, whatever the command (#694): a
            // refused write is the record an auditor most needs.
            if let Err(refusal) = authorizer.authorize_command(identity, &request.command) {
                crate::audit::emit(&crate::audit::refusal(
                    identity,
                    &request.command,
                    format!("{}; nothing was proposed", refusal.message()),
                ));
                return Err(TransportError::Unauthorized(refusal.message()));
            }
            // An audited command's edge record: the caller's identity, the
            // outcome and the index it committed at. Taken before the
            // command moves into the handler.
            let audited = crate::audit::command_audit(&request.command).map(|audit| {
                crate::audit::AuditRecord::for_command(
                    crate::audit::AuditStage::Edge,
                    crate::audit::AuditActor::Caller(identity.clone()),
                    &request.command,
                    audit,
                    crate::audit::AuditOutcome::Success,
                )
            });
            let result = handler.propose_as(request.command, caller).await;
            // A follower's redirect is not an outcome: the client asks the
            // leader next, which writes the record that counts (review of
            // #705).
            let redirected = matches!(result, Err(TransportError::NotLeader { .. }));
            if let Some(mut record) = audited.filter(|_| !redirected) {
                match &result {
                    Ok(response) => {
                        record.log_index = Some(response.log_id.index);
                        if let MetadataResponse::Rejected(error) = &response.response {
                            record.outcome = crate::audit::AuditOutcome::Failure;
                            record.reason = Some(format!(
                                "the state machine rejected it at index {}: {error}",
                                response.log_id.index
                            ));
                        }
                    }
                    // Refused before anything was proposed (#706).
                    Err(TransportError::Refused(reason)) => {
                        record.outcome = crate::audit::AuditOutcome::Refused;
                        record.reason = Some(reason.clone());
                    }
                    // A transport error, a timeout above all, leaves the
                    // outcome unknown: the entry may still commit.
                    Err(error) => {
                        record.outcome = crate::audit::AuditOutcome::Failure;
                        record.reason = Some(format!(
                            "outcome unknown (it may still commit; the applied records say): \
                             {error}"
                        ));
                    }
                }
                crate::audit::emit(&record);
            }
            let response = result?;
            Ok(VtpmFrame {
                kind: KIND_ADMIN_PROPOSE_RESP,
                payload: response.encode()?,
            })
        }
        KIND_ADMIN_INIT_REQ => {
            let request = read_request(caller, AdminInitRequest::decode(&frame.payload))?;
            audited_cluster_change(
                handler,
                authorizer,
                identity,
                caller,
                AdminClusterChange::Init(request),
                None,
            )
            .await
        }
        KIND_ADMIN_ADD_LEARNER_REQ => {
            let request = read_request(caller, AdminAddLearnerRequest::decode(&frame.payload))?;
            audited_cluster_change(
                handler,
                authorizer,
                identity,
                caller,
                AdminClusterChange::AddLearner(request),
                None,
            )
            .await
        }
        KIND_ADMIN_CHANGE_MEMBERSHIP_REQ => {
            let request =
                read_request(caller, AdminChangeMembershipRequest::decode(&frame.payload))?;
            audited_cluster_change(
                handler,
                authorizer,
                identity,
                caller,
                AdminClusterChange::ChangeMembership(request),
                None,
            )
            .await
        }
        // The same three operations with the client's request id (#706): the
        // endpoint's record carries it, so it joins the client's record.
        KIND_ADMIN_CLUSTER_CHANGE_REQ => {
            let request = read_request(caller, AdminClusterChangeRequest::decode(&frame.payload))?;
            audited_cluster_change(
                handler,
                authorizer,
                identity,
                caller,
                request.change,
                Some(request.request_id),
            )
            .await
        }
        KIND_ADMIN_BACKUP_REQ => {
            let request = read_request(caller, AdminBackupRequest::decode(&frame.payload))?;
            audited_backup(handler, authorizer, identity, request.request_id).await
        }
        other => Err(TransportError::UnexpectedKind(other)),
    }
}

fn authorize(outcome: Result<(), Refusal>) -> TransportResult<()> {
    outcome.map_err(|refusal| TransportError::Unauthorized(refusal.message()))
}

/// The edge record of a bootstrap or membership request (#694): its action
/// and parameters, and the client's request id when it sent one (kind 33,
/// #706). Its outcome, and the log id of the membership entry, are filled in
/// by [`audited_cluster_change`].
fn cluster_change_record(
    identity: &AdminIdentity,
    change: &AdminClusterChange,
    request_id: Option<uuid::Uuid>,
) -> crate::audit::AuditRecord {
    let join = |ids: &[u64]| ids.iter().map(u64::to_string).collect::<Vec<_>>().join(",");
    let (action, params) = match change {
        AdminClusterChange::Init(request) => (
            crate::audit::AuditAction::ClusterInit,
            vec![("members", join(&request.members))],
        ),
        AdminClusterChange::AddLearner(request) => (
            crate::audit::AuditAction::ClusterMembership,
            vec![
                ("operation", "add_learner".to_owned()),
                ("node_id", request.node_id.to_string()),
            ],
        ),
        AdminClusterChange::ChangeMembership(request) => (
            crate::audit::AuditAction::ClusterMembership,
            vec![
                ("operation", "change_membership".to_owned()),
                ("voters", join(&request.voters)),
                (
                    "retain_removed_as_learners",
                    request.retain_removed_as_learners.to_string(),
                ),
            ],
        ),
    };
    crate::audit::AuditRecord {
        stage: crate::audit::AuditStage::Edge,
        action,
        actor: crate::audit::AuditActor::Caller(identity.clone()),
        target_kind: "cluster",
        target_id: None,
        params,
        outcome: crate::audit::AuditOutcome::Success,
        reason: None,
        request_id,
        log_index: None,
        log_term: None,
        issued_at_ms: None,
        replayed: false,
    }
}

/// Authorize a backup, have it written, and audit what happened. For operators
/// only: the file holds every name and address the metadata has, and takes room
/// on the disk of a voter.
async fn audited_backup(
    handler: &dyn AdminHandler,
    authorizer: &AdminAuthorizer,
    identity: &AdminIdentity,
    request_id: uuid::Uuid,
) -> TransportResult<VtpmFrame> {
    let mut record = crate::audit::AuditRecord {
        stage: crate::audit::AuditStage::Edge,
        action: crate::audit::AuditAction::ClusterBackup,
        actor: crate::audit::AuditActor::Caller(identity.clone()),
        target_kind: "cluster",
        target_id: None,
        params: Vec::new(),
        outcome: crate::audit::AuditOutcome::Success,
        reason: None,
        request_id: Some(request_id),
        log_index: None,
        log_term: None,
        issued_at_ms: None,
        replayed: false,
    };
    if let Err(refusal) = authorizer.authorize_cluster(identity) {
        record.outcome = crate::audit::AuditOutcome::Refused;
        record.reason = Some(format!("{}; no backup was written", refusal.message()));
        crate::audit::emit(&record);
        return Err(TransportError::Unauthorized(refusal.message()));
    }
    let result = handler.backup().await;
    match &result {
        // The leader the client is sent to writes the record.
        Err(TransportError::NotLeader { .. }) => {}
        Err(error) => {
            record.outcome = match error {
                TransportError::Refused(_) => crate::audit::AuditOutcome::Refused,
                _ => crate::audit::AuditOutcome::Failure,
            };
            record.reason = Some(error.to_string());
            crate::audit::emit(&record);
        }
        Ok(done) => {
            record.params = vec![
                ("node_id", done.node_id.0.to_string()),
                ("file", done.path.clone()),
                ("state_index", done.last_index.to_string()),
                ("state_term", done.last_term.to_string()),
                ("bytes", done.bytes.to_string()),
            ];
            crate::audit::emit(&record);
        }
    }
    Ok(VtpmFrame {
        kind: KIND_ADMIN_BACKUP_RESP,
        payload: result?.encode()?,
    })
}

/// Authorize a bootstrap or membership request, run it, and audit what
/// happened: refused, failed, or done. A done record names the log id of
/// the membership entry the change committed, when the handler knows it
/// (#706), so it joins every replica's applied record of that entry.
async fn audited_cluster_change(
    handler: &dyn AdminHandler,
    authorizer: &AdminAuthorizer,
    identity: &AdminIdentity,
    caller: &ProposalCaller,
    change: AdminClusterChange,
    request_id: Option<uuid::Uuid>,
) -> TransportResult<VtpmFrame> {
    let mut record = cluster_change_record(identity, &change, request_id);
    if let Err(refusal) = authorizer.authorize_cluster(identity) {
        record.outcome = crate::audit::AuditOutcome::Refused;
        record.reason = Some(format!("{}; nothing was changed", refusal.message()));
        crate::audit::emit(&record);
        return Err(TransportError::Unauthorized(refusal.message()));
    }
    let result = handler.cluster_change_as(change, request_id, caller).await;
    match &result {
        // The leader the client is sent to writes the record (review of #705).
        Err(ClusterChangeFailed {
            error: TransportError::NotLeader { .. },
            intent_log_index: None,
        }) => {}
        Err(failed) => {
            record.outcome = crate::audit::AuditOutcome::Failure;
            record.reason = Some(match &failed.error {
                // This node led when the intent committed and not when the
                // change was answered: the next leader's record is of
                // another attempt, so this one is written here.
                error @ TransportError::NotLeader { .. } => format!(
                    "this node stopped leading before the change was confirmed ({error}); the \
                     membership entry after the intent, if there is one, says it was made"
                ),
                error => error.to_string(),
            });
            // Who asked is in the log although the change failed, and with
            // the older frames nothing else joins the two (review of #1014).
            if let Some(intent_index) = failed.intent_log_index {
                record
                    .params
                    .push(("intent_log_index", intent_index.to_string()));
            }
            crate::audit::emit(&record);
        }
        Ok(done) => {
            if let Some(log_id) = done.log_id {
                record.log_index = Some(log_id.index);
                record.log_term = Some(log_id.term);
            }
            // The intent that named who asked (#706, level 10): the record
            // joins the replicas' applied records of it on this index, and
            // their membership records on `log_index`.
            if let Some(intent_index) = done.intent_log_index {
                record
                    .params
                    .push(("intent_log_index", intent_index.to_string()));
            }
            crate::audit::emit(&record);
        }
    }
    let done = result.map_err(|failed| failed.error)?;
    Ok(VtpmFrame {
        kind: KIND_ADMIN_MEMBERSHIP_RESP,
        payload: done.response.encode()?,
    })
}

/// One metadata node this client may talk to.
#[derive(Clone, Debug)]
pub struct AdminCandidate {
    /// Known when the candidate came from a configured peer list, which is
    /// what lets a redirect be followed to a SPECIFIC node rather than by
    /// rotating hopefully through all of them.
    pub node_id: Option<MetaNodeId>,
    /// Where this candidate was, last time its name was looked up.
    pub endpoint: SocketAddr,
    /// The `host:port` it was configured under, when it was a name (#367).
    ///
    /// A candidate that was absent from DNS at startup, or that has since
    /// moved, is otherwise dialled at a dead address for the life of the
    /// client — and this list is where redirects LAND. If the unreachable one
    /// becomes the metadata leader, every other candidate names it, the walk
    /// visits an address that answers nothing, and the request fails with two
    /// healthy members in the list who both know exactly where the leader is
    /// (review). Re-resolved before each attempt, and only when the previous
    /// one to this candidate failed.
    ///
    /// `None` for a candidate given as a literal address.
    pub host: Option<String>,
    pub server_name: String,
    /// Speak to this endpoint WITHOUT TLS (#294).
    ///
    /// Per candidate rather than per client because a cluster can legitimately
    /// be mid-migration, with some nodes converted and some not. A single flag
    /// would force the whole group to move at once, which is exactly the
    /// pressure that produces a big-bang change nobody can roll back.
    pub plaintext: bool,
}

/// Client for the admin endpoint.
///
/// Holds every metadata node it may ask, not one. Reads and writes on this
/// plane must reach the Raft LEADER; a non-leader refuses, and with a single
/// fixed endpoint that refusal was terminal — which is why a co-located
/// deployment only worked on whichever pod happened to co-locate the leader,
/// and which pod that is depends on an election (#292).
pub struct AdminClient {
    /// `None` when every candidate is plaintext: a client that never speaks
    /// TLS should not require the material to build a connector it will not
    /// use, or plaintext would still need a certificate to start.
    connector: Option<TlsConnector>,
    candidates: Vec<AdminCandidate>,
    /// Which candidate is asked first, and what is known about the others.
    /// Steady state is one round trip, not a scan: leadership changes rarely,
    /// so remembering who answered is what keeps this from taxing every
    /// request.
    voters: Mutex<Voters>,
    /// Told when another candidate becomes the one asked first (#727).
    on_voter_change: Option<VoterChangeHook>,
    /// How many redirects this client has actually followed.
    ///
    /// Observable on purpose. A caller that wants to know its configured
    /// endpoint is not the leader can only learn it by watching what happened —
    /// inferring it from a role snapshot taken beforehand is a guess that
    /// leadership can invalidate between the snapshot and the request. A test
    /// asserting redirect support needs the same thing, for the same reason.
    redirects: std::sync::atomic::AtomicUsize,
    /// Whether the first candidate, the configured endpoint, itself said that
    /// it does not lead.
    first_redirected: std::sync::atomic::AtomicBool,
    /// The metadata leader as the last request was told of it, when no
    /// candidate is that node: then no request is served before another voter
    /// leads or the entry is added.
    leader_without_address: Mutex<Option<MetaNodeId>>,
    /// Where each candidate is now, and whether that is still believed.
    ///
    /// Index-aligned with `candidates`, and it is where a refreshed address
    /// LIVES (#367). Resolving into a local copy would find the peer once and
    /// forget it — the next request would dial the configured address again
    /// and pay the connect timeout to rediscover the same thing (review).
    resolutions: Mutex<Vec<Resolution>>,
    /// Answers in place of the network, in the test that needs a clock of its
    /// own.
    #[cfg(test)]
    answers: Option<Answers>,
}

/// What [`AdminClient::attempt`] comes to for a candidate and a request.
#[cfg(test)]
type Answers = Box<
    dyn Fn(
            usize,
            &VtpmFrame,
        ) -> std::pin::Pin<
            Box<dyn std::future::Future<Output = Result<VtpmFrame, NoFrame>> + Send>,
        > + Send
        + Sync,
>;

/// An attempt at one candidate that brought no frame.
struct NoFrame {
    /// Whether the request had been handed to the connection by then, so that
    /// the candidate may have acted on it.
    sent: bool,
    error: TransportError,
}

/// Whether a connection ended, which says nothing about what became of the
/// request that was on it.
fn is_broken(error: &TransportError) -> bool {
    matches!(error, TransportError::Io(_) | TransportError::Closed)
}

/// The connection broke with a request on it that no second voter may get.
fn broke_with(request: &VtpmFrame, endpoint: SocketAddr, error: &TransportError) -> TransportError {
    let then = if request.kind == KIND_ADMIN_BACKUP_REQ {
        "the backup may have been written. Look in the backup_dir of that node"
    } else {
        "the change may have started. Look at `vtopctl meta status` before you ask for it again"
    };
    TransportError::Protocol(format!(
        "the connection to {endpoint} broke after the request was sent ({error}); {then}"
    ))
}

/// What asking one candidate comes to; `None` when [`ANSWER_DEADLINE`]
/// passed first.
type Answer = Option<Result<VtpmFrame, NoFrame>>;

/// One candidate that was sent the request and has not answered yet.
///
/// Dropping it before it answered - the caller's deadline cancelled the
/// request, or another candidate was faster - tells the client how long it
/// was waited for. Only a drop sees a cancellation: code after the await does
/// not run (#727).
struct Asked<'a> {
    client: &'a AdminClient,
    index: usize,
    since: tokio::time::Instant,
    /// Whether another candidate, or a pause, came before this one, so that
    /// the request is older than it would otherwise be.
    late: bool,
    answered: bool,
    answer: std::pin::Pin<Box<dyn std::future::Future<Output = Answer> + Send + 'a>>,
}

impl Drop for Asked<'_> {
    fn drop(&mut self) {
        if self.answered {
            return;
        }
        if let Ok(mut voters) = self.client.voters.lock() {
            voters.went_unanswered(self.index, self.since.elapsed());
        }
    }
}

/// The first of `asked` to finish, taken out of the list: which candidate it
/// is, whether it was asked late, and what it said. Waits forever on an empty
/// list.
async fn first_answer(asked: &mut Vec<Asked<'_>>) -> (usize, bool, Answer) {
    std::future::poll_fn(|cx| {
        for slot in 0..asked.len() {
            let polled = std::future::Future::poll(asked[slot].answer.as_mut(), cx);
            if let std::task::Poll::Ready(answer) = polled {
                let mut done = asked.remove(slot);
                done.answered = answer.is_some();
                return std::task::Poll::Ready((done.index, done.late, answer));
            }
        }
        std::task::Poll::Pending
    })
    .await
}

/// Which candidates one request was put to, by index into the candidate list.
///
/// A record of WHO, not a counter. Counting attempts bounds the work but does
/// not guarantee coverage, and the difference is a real failure: during an
/// election two followers can hold stale views of each other, so A names B and
/// B names A, and a counted walk spends its whole budget bouncing between them
/// — never asking the third candidate that IS the leader and configured in the
/// same list. The request then fails for want of trying, which is the very
/// outage this exists to prevent.
struct Walk {
    /// Was asked itself.
    asked: Vec<bool>,
    /// Another entry that seems to be the same voter was asked, and no redirect
    /// has named this one since. An address is no proof of who is there, so an
    /// entry that is named is asked after all.
    covered: Vec<bool>,
    /// Has redirected, so its first answer is in.
    redirected: Vec<bool>,
    /// Has redirected, and was not put up to be asked again since.
    waits: Vec<bool>,
    /// Is to be asked again.
    again: Vec<bool>,
    /// Was named by a redirect after it had redirected itself, and not asked
    /// since. An election can end between the two answers: then the voter that
    /// said it does not lead does by now.
    named_late: Option<usize>,
}

impl Walk {
    fn over(candidates: usize) -> Self {
        Self {
            asked: vec![false; candidates],
            covered: vec![false; candidates],
            redirected: vec![false; candidates],
            waits: vec![false; candidates],
            again: vec![false; candidates],
            named_late: None,
        }
    }

    /// `index` redirected, to `named` if that is a candidate. `pending` are the
    /// others that still have the request. Once every first answer is in, a
    /// redirect sends the request nowhere any more, or it might not end.
    fn note_redirect(&mut self, index: usize, named: Option<usize>, pending: &[Asked<'_>]) {
        if !self.redirected[index] || self.may_ask_again(pending) {
            let late = named.filter(|named| self.waits[*named] || self.again[*named]);
            self.named_late = late.or(self.named_late);
        }
        self.redirected[index] = true;
        self.waits[index] = true;
        if let Some(named) = named {
            self.covered[named] = false;
        }
    }

    fn ask_all_again(&mut self) {
        for (again, waits) in self.again.iter_mut().zip(&mut self.waits) {
            *again |= std::mem::take(waits);
        }
    }

    /// Whether anybody may be asked again: only while a first answer is
    /// pending. It is what ends a request.
    fn may_ask_again(&self, pending: &[Asked<'_>]) -> bool {
        pending.iter().any(|asked| !self.redirected[asked.index])
    }
}

/// What a request that no candidate served is answered with: the failure that
/// says most, and the later one of two that say as much.
#[derive(Default)]
struct Failure(Option<(u8, TransportResult<(usize, VtpmFrame)>)>);

impl Failure {
    const UNREACHABLE: u8 = 0;
    const NOT_LEADER: u8 = 1;
    const ERROR_ANSWER: u8 = 2;
    /// A proposal that may have been applied: the one thing its caller must
    /// not be told otherwise.
    const FATE_UNKNOWN: u8 = 3;

    fn fate_is_known(&self) -> bool {
        !matches!(&self.0, Some((Self::FATE_UNKNOWN, _)))
    }

    fn note(&mut self, says: u8, result: TransportResult<(usize, VtpmFrame)>) {
        if self.0.as_ref().is_none_or(|(said, _)| *said <= says) {
            self.0 = Some((says, result));
        }
    }

    /// `endpoint` refused a proposal: every voter would, and nothing was
    /// proposed there. That is the answer, unless another candidate had the
    /// same proposal and its fate is unknown: then both are said.
    fn refused(&mut self, endpoint: SocketAddr, message: &str, answer: (usize, VtpmFrame)) {
        match &mut self.0 {
            Some((Self::FATE_UNKNOWN, Err(TransportError::Protocol(unknown)))) => {
                unknown.push_str(&format!("; {endpoint} refused it: {message}"));
            }
            _ => self.note(Self::ERROR_ANSWER, Ok(answer)),
        }
    }
}

/// Counts a request that ended without having been served, however it ended:
/// a caller's deadline cancels it, and only a drop sees that.
struct Unserved<'a> {
    client: &'a AdminClient,
    counts: bool,
    served: bool,
}

impl Drop for Unserved<'_> {
    fn drop(&mut self) {
        if self.served || !self.counts {
            return;
        }
        if let Ok(mut voters) = self.client.voters.lock() {
            voters.went_unserved();
        }
    }
}

/// Clears a candidate's in-flight lookup flag however the lookup ends.
///
/// The flag is set before an await, and the callers put deadlines over whole
/// rounds — `LeaseAgent::bounded` does exactly this — so the future CAN be
/// dropped mid-lookup (review). A flag cleared only on the paths that RETURN
/// would then stay set forever, excluding the candidate from re-resolution for
/// the life of the client: the fix for a race turning into a worse bug than
/// the race. Drop runs on cancellation, which is the only thing that does.
struct ResolvingGuard<'a> {
    resolutions: &'a Mutex<Vec<Resolution>>,
    index: usize,
}

impl Drop for ResolvingGuard<'_> {
    fn drop(&mut self) {
        // A poisoned lock is not worth a panic inside a Drop; the flag simply
        // stays set on a client that has already failed harder than this.
        if let Ok(mut resolutions) = self.resolutions.lock() {
            if let Some(resolution) = resolutions.get_mut(self.index) {
                resolution.resolving = false;
            }
        }
    }
}

/// One candidate's live address, and what is known about it.
struct Resolution {
    /// The address in use: configured at first, whatever the name last
    /// resolved to afterwards.
    endpoint: SocketAddr,
    /// Set when the last attempt to this candidate failed, for any reason —
    /// including a stale address that accepts TCP and then is not the service
    /// we wanted (review). Cleared by a success, which is the only thing that
    /// proves an address.
    stale: bool,
    /// When the name was last looked up, so a candidate that is simply down
    /// is not a name query per request.
    resolved_at: Option<std::time::Instant>,
    /// A lookup for this candidate is running right now.
    ///
    /// The throttle alone does not bound concurrency: it is 200 ms and a
    /// lookup may take up to `RESOLVE_TIMEOUT`, so a second request can start
    /// one while the first is still out — and if the name changed between
    /// them, the SLOWER lookup lands last and reverts the candidate to the
    /// older address (review). One at a time removes the race rather than
    /// ordering it. The same guard is on the Raft peer directory, and having
    /// fixed one and not the other is how this was found.
    resolving: bool,
}

/// How long one candidate may take to become a usable connection before the
/// walk moves on.
///
/// UNBOUNDED BEFORE, AND THAT WAS THE WHOLE FAILURE (#367). `attempt` awaited
/// `TcpStream::connect` and the TLS handshake with no deadline of its own, so
/// a candidate whose address no longer belongs to anything hung in the
/// kernel's SYN retry — roughly two minutes on Linux — while the caller's
/// entire budget (the lease agent's is 5 s) drained against it. Two healthy
/// members sat in the same list, unasked, and every metadata call from that
/// node failed with "no answer within 5s".
///
/// Two seconds against a five-second budget: a three-member cluster can lose
/// its first two candidates to this and still reach the third inside the
/// caller's deadline, and it matches the replication plane's own connect
/// timeout so the two planes fail over on comparable timescales.
///
/// ESTABLISHMENT ONLY, and the boundary is load-bearing (review). A first
/// draft bounded the whole exchange, which would have made this deadline a
/// limit on how long a legitimate operation may take on the SERVER — and
/// `init` alone can spend `MEMBERSHIP_PUBLISH_MS` waiting for membership to
/// publish, which is also two seconds. The client would have reported failure
/// for a mutation that succeeded, which is a worse answer than a slow one.
/// Once a connection exists, the operation is bounded by the caller's own
/// budget, which is the thing that knows how long it is willing to wait.
const CANDIDATE_CONNECT_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(2);

/// How often one candidate's name may be looked up again.
///
/// A candidate that is down fails every request, and each failure asks for a
/// lookup; without a floor that is a name query per metadata call (review).
const RERESOLVE_INTERVAL: std::time::Duration = std::time::Duration::from_millis(200);

/// How long one name lookup may take before it is abandoned.
///
/// This runs inside the caller's own budget — five seconds for a lease round —
/// so a resolver that stalls must not be able to consume it (review).
const RESOLVE_TIMEOUT: std::time::Duration = std::time::Duration::from_millis(500);

/// How long one candidate may take to answer a question put to it alone: the
/// walks past a node that predates a request, which only a tier of mixed
/// releases needs.
const SIDE_QUESTION_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(2);

/// How long a client waits for a backup. Far longer than one takes: 512 MiB, the
/// largest state there can be, to a disk that writes and reads one MiB in a
/// second. Without an end, a job that asks every day would hang for ever on a
/// disk that does not answer.
const BACKUP_LIMIT: std::time::Duration = std::time::Duration::from_secs(30 * 60);

impl AdminClient {
    pub fn new(
        material: TlsMaterial,
        endpoint: SocketAddr,
        server_name: impl Into<String>,
    ) -> TransportResult<Self> {
        Self::with_candidates(
            material,
            vec![AdminCandidate {
                node_id: None,
                endpoint,
                host: None,
                server_name: server_name.into(),
                plaintext: false,
            }],
        )
    }

    /// Build a client that can follow a redirect to any of `candidates`.
    ///
    /// Refuses an empty list rather than constructing a client that can reach
    /// nothing: the failure would otherwise surface on first use as an
    /// unhelpful "no candidates" at a point far from the configuration that
    /// caused it.
    pub fn with_candidates(
        material: TlsMaterial,
        candidates: Vec<AdminCandidate>,
    ) -> TransportResult<Self> {
        Self::build(Some(material), candidates)
    }

    /// A client that speaks to plaintext endpoints only (#294).
    ///
    /// Takes no TLS material, deliberately: requiring a certificate to talk to
    /// an endpoint that will never ask for one would leave plaintext needing a
    /// PKI anyway, which defeats the point of having the mode.
    pub fn plaintext(candidates: Vec<AdminCandidate>) -> TransportResult<Self> {
        if let Some(needs_tls) = candidates.iter().find(|candidate| !candidate.plaintext) {
            return Err(TransportError::Tls(format!(
                "endpoint {} expects TLS but this client was built without any material; \
                 build it with `with_candidates` instead, or mark the endpoint plaintext",
                needs_tls.endpoint
            )));
        }
        Self::build(None, candidates)
    }

    fn build(
        material: Option<TlsMaterial>,
        candidates: Vec<AdminCandidate>,
    ) -> TransportResult<Self> {
        if candidates.is_empty() {
            return Err(TransportError::Protocol(
                "an admin client needs at least one metadata endpoint".to_owned(),
            ));
        }
        // Built only when something will use it. A TLS candidate with no
        // material is refused HERE rather than at first use, so a
        // misconfiguration surfaces at construction instead of as a connection
        // failure at an unrelated moment.
        let connector = match material {
            Some(material) => Some(super::tls::build_client_connector(material)?),
            None => None,
        };
        if connector.is_none() && candidates.iter().any(|candidate| !candidate.plaintext) {
            return Err(TransportError::Tls(
                "a TLS endpoint was configured without any TLS material".to_owned(),
            ));
        }
        // A CANDIDATE WHOSE NAME HAD NOT RESOLVED CARRIES A PLACEHOLDER, NOT AN
        // ADDRESS (#367). Seeding it as already-unreachable makes the very
        // first attempt look the name up rather than dial nothing — otherwise
        // the peer would have to fail once before it could ever be found, and
        // for a peer that later becomes the leader that is one failed request
        // per lease round, forever, since a redirect always lands back on it.
        let resolutions = candidates
            .iter()
            .map(|candidate| Resolution {
                endpoint: candidate.endpoint,
                // A candidate whose name had not resolved carries a
                // placeholder, not an address, so the first attempt must look
                // it up rather than dial nothing.
                stale: candidate.host.is_some() && candidate.endpoint.port() == 0,
                resolved_at: None,
                resolving: false,
            })
            .collect();
        Ok(Self {
            connector,
            voters: Mutex::new(Voters::new(
                candidates.len(),
                VoterPace::default(),
                tokio::time::Instant::now(),
            )),
            on_voter_change: None,
            candidates,
            redirects: std::sync::atomic::AtomicUsize::new(0),
            first_redirected: std::sync::atomic::AtomicBool::new(false),
            leader_without_address: Mutex::new(None),
            resolutions: Mutex::new(resolutions),
            #[cfg(test)]
            answers: None,
        })
    }

    /// Call `hook` each time this client starts asking another voter first,
    /// with the reason it left the one before (#727).
    pub fn on_voter_change(mut self, hook: VoterChangeHook) -> Self {
        self.on_voter_change = Some(hook);
        self
    }

    /// Be as patient as `pace` says instead of [`VoterPace::default`].
    pub fn paced(self, pace: VoterPace) -> Self {
        self.voters.lock().expect("voters").set_pace(pace);
        self
    }

    pub async fn status(&self) -> TransportResult<AdminStatusResponse> {
        let frame = self
            .round_trip(VtpmFrame {
                kind: KIND_ADMIN_STATUS_REQ,
                payload: AdminStatusRequest.encode(),
            })
            .await?;
        match frame.kind {
            KIND_ADMIN_STATUS_RESP => Ok(AdminStatusResponse::decode(&frame.payload)?),
            KIND_ADMIN_ERROR => {
                let error = AdminError::decode(&frame.payload)?;
                Err(TransportError::Protocol(error.message))
            }
            other => Err(TransportError::UnexpectedKind(other)),
        }
    }

    /// Read a range's lease through a linearizable fence.
    pub async fn read_range_lease(
        &self,
        topic_uuid: uuid::Uuid,
        range_uuid: uuid::Uuid,
    ) -> TransportResult<AdminReadRangeLeaseResponse> {
        self.lease_read(topic_uuid, range_uuid, true).await
    }

    /// [`Self::read_range_lease`], for a read that a caller makes besides its
    /// regular requests. If nobody serves it, it does not count among the
    /// requests that were not served, and so it neither slows down the caller's
    /// next one nor puts off when that one asks a voter again (#727).
    pub async fn look_at_range_lease(
        &self,
        topic_uuid: uuid::Uuid,
        range_uuid: uuid::Uuid,
    ) -> TransportResult<AdminReadRangeLeaseResponse> {
        self.lease_read(topic_uuid, range_uuid, false).await
    }

    async fn lease_read(
        &self,
        topic_uuid: uuid::Uuid,
        range_uuid: uuid::Uuid,
        counts: bool,
    ) -> TransportResult<AdminReadRangeLeaseResponse> {
        let request = VtpmFrame {
            kind: KIND_ADMIN_READ_RANGE_LEASE_REQ,
            payload: AdminReadRangeLeaseRequest {
                topic_uuid,
                range_uuid,
            }
            .encode(),
        };
        let (_, frame) = self.round_trip_counted(request, counts).await?;
        match frame.kind {
            KIND_ADMIN_READ_RANGE_LEASE_RESP => {
                Ok(AdminReadRangeLeaseResponse::decode(&frame.payload)?)
            }
            KIND_ADMIN_ERROR => {
                let error = AdminError::decode(&frame.payload)?;
                Err(TransportError::Protocol(error.message))
            }
            other => Err(TransportError::UnexpectedKind(other)),
        }
    }

    /// Linearizable read of a range's live promotion attestation (#636).
    ///
    /// Unlike the replica-set read, a metadata node that predates the read
    /// needs no special handling: it refuses the kind, the caller gets an
    /// error, and every caller reads an error as "no attestation" - the
    /// safe answer, since an Unknown answer then stays uncounted. A tier too
    /// old to serve the read is too old to hold an attestation anyway (the
    /// command that records one is gated at feature level 8).
    pub async fn read_promotion_attestation(
        &self,
        topic_uuid: uuid::Uuid,
        range_uuid: uuid::Uuid,
    ) -> TransportResult<AdminReadPromotionAttestationResponse> {
        let frame = self
            .round_trip(VtpmFrame {
                kind: KIND_ADMIN_READ_PROMOTION_ATTESTATION_REQ,
                payload: AdminReadPromotionAttestationRequest {
                    topic_uuid,
                    range_uuid,
                }
                .encode(),
            })
            .await?;
        match frame.kind {
            KIND_ADMIN_READ_PROMOTION_ATTESTATION_RESP => Ok(
                AdminReadPromotionAttestationResponse::decode(&frame.payload)?,
            ),
            KIND_ADMIN_ERROR => {
                let error = AdminError::decode(&frame.payload)?;
                Err(TransportError::Protocol(error.message))
            }
            other => Err(TransportError::UnexpectedKind(other)),
        }
    }

    /// Linearizable read of what a range's replicas confirmed, as its leaders
    /// reported it.
    ///
    /// A metadata node that predates the read refuses its kind; every other
    /// member is asked before that is believed, or the one that leads is enough, and
    /// then it arrives as an error [`predates_replica_positions_read`] recognizes.
    pub async fn read_range_replica_positions(
        &self,
        topic_uuid: uuid::Uuid,
        range_uuid: uuid::Uuid,
    ) -> TransportResult<AdminReadRangeReplicaPositionsResponse> {
        let request = VtpmFrame {
            kind: KIND_ADMIN_READ_RANGE_REPLICA_POSITIONS_REQ,
            payload: AdminReadRangeReplicaPositionsRequest {
                topic_uuid,
                range_uuid,
            }
            .encode(),
        };
        let decode = |frame: VtpmFrame| match frame.kind {
            KIND_ADMIN_READ_RANGE_REPLICA_POSITIONS_RESP => Ok(
                AdminReadRangeReplicaPositionsResponse::decode(&frame.payload)?,
            ),
            KIND_ADMIN_ERROR => Err(TransportError::Protocol(
                AdminError::decode(&frame.payload)?.message,
            )),
            other => Err(TransportError::UnexpectedKind(other)),
        };
        self.round_trip_past_older(request, decode, predates_replica_positions_read)
            .await
    }

    /// Read a range's transition chain through a linearizable fence
    /// (#240 item 5).
    pub async fn read_range_transitions(
        &self,
        topic_uuid: uuid::Uuid,
        range_uuid: uuid::Uuid,
        from_epoch: u64,
        limit: u16,
    ) -> TransportResult<AdminReadRangeTransitionsResponse> {
        self.transitions_read(topic_uuid, range_uuid, from_epoch, limit, true)
            .await
    }

    /// [`Self::read_range_transitions`], for a read besides the regular requests, as
    /// [`Self::look_at_range_lease`] is for the lease.
    pub async fn look_at_range_transitions(
        &self,
        topic_uuid: uuid::Uuid,
        range_uuid: uuid::Uuid,
        from_epoch: u64,
        limit: u16,
    ) -> TransportResult<AdminReadRangeTransitionsResponse> {
        self.transitions_read(topic_uuid, range_uuid, from_epoch, limit, false)
            .await
    }

    async fn transitions_read(
        &self,
        topic_uuid: uuid::Uuid,
        range_uuid: uuid::Uuid,
        from_epoch: u64,
        limit: u16,
        counts: bool,
    ) -> TransportResult<AdminReadRangeTransitionsResponse> {
        let request = VtpmFrame {
            kind: KIND_ADMIN_READ_RANGE_TRANSITIONS_REQ,
            payload: AdminReadRangeTransitionsRequest {
                topic_uuid,
                range_uuid,
                from_epoch,
                limit,
            }
            .encode(),
        };
        let (_, frame) = self.round_trip_counted(request, counts).await?;
        match frame.kind {
            KIND_ADMIN_READ_RANGE_TRANSITIONS_RESP => {
                Ok(AdminReadRangeTransitionsResponse::decode(&frame.payload)?)
            }
            KIND_ADMIN_ERROR => {
                let error = AdminError::decode(&frame.payload)?;
                Err(TransportError::Protocol(error.message))
            }
            other => Err(TransportError::UnexpectedKind(other)),
        }
    }

    /// Linearizable read of what `group_uuid` committed on `range_uuid`
    /// (#457 slice 2b).
    pub async fn read_group_cursor(
        &self,
        group_uuid: uuid::Uuid,
        topic_uuid: uuid::Uuid,
        range_uuid: uuid::Uuid,
    ) -> TransportResult<AdminReadGroupCursorResponse> {
        let frame = self
            .round_trip(VtpmFrame {
                kind: KIND_ADMIN_READ_GROUP_CURSOR_REQ,
                payload: AdminReadGroupCursorRequest {
                    group_uuid,
                    topic_uuid,
                    range_uuid,
                }
                .encode(),
            })
            .await?;
        match frame.kind {
            KIND_ADMIN_READ_GROUP_CURSOR_RESP => {
                Ok(AdminReadGroupCursorResponse::decode(&frame.payload)?)
            }
            KIND_ADMIN_ERROR => {
                let error = AdminError::decode(&frame.payload)?;
                Err(TransportError::Protocol(error.message))
            }
            other => Err(TransportError::UnexpectedKind(other)),
        }
    }

    /// Start the next request at the candidate after the one that served last,
    /// unless this client has left that one already, because it was silent.
    ///
    /// For a caller whose request was CANCELLED at its own deadline (#634
    /// review), which can be too short for this client to call the candidate
    /// silent, and for one that got an answer it cannot use, as from a node
    /// that predates the request.
    pub fn prefer_next_candidate(&self) {
        self.voters.lock().expect("voters").prefer_next();
    }

    /// Linearizable read of the cluster's feature level and, with
    /// `include_nodes`, every registered node and what it reported it runs
    /// (#634).
    ///
    /// A metadata node that predates the read refuses its kind; that arrives
    /// as an error [`predates_cluster_versions_read`] recognizes. Nothing
    /// here reads it as "no reports": a caller that judges a raise on this
    /// must refuse to judge, and one that only wants the level keeps the one
    /// it had.
    pub async fn read_cluster_versions(
        &self,
        include_nodes: bool,
    ) -> TransportResult<crate::transport::wire::AdminReadClusterVersionsResponse> {
        let request = VtpmFrame {
            kind: crate::transport::wire::KIND_ADMIN_READ_CLUSTER_VERSIONS_REQ,
            payload: crate::transport::wire::AdminReadClusterVersionsRequest { include_nodes }
                .encode(),
        };
        let decode = |frame: VtpmFrame| match frame.kind {
            crate::transport::wire::KIND_ADMIN_READ_CLUSTER_VERSIONS_RESP => Ok(
                crate::transport::wire::AdminReadClusterVersionsResponse::decode(&frame.payload)?,
            ),
            KIND_ADMIN_ERROR => Err(TransportError::Protocol(
                AdminError::decode(&frame.payload)?.message,
            )),
            other => Err(TransportError::UnexpectedKind(other)),
        };
        self.round_trip_past_older(request, decode, predates_cluster_versions_read)
            .await
    }

    /// Linearizable read of the tail of attributed commands above
    /// `after_index` (#706), at most `limit` entries (the server clamps it to
    /// [`crate::transport::wire::MAX_AUDIT_TAIL_PER_READ`]). Operator
    /// certificates only.
    ///
    /// A metadata node that predates the read refuses its kind; every other
    /// member is asked before that is believed, as for the cluster-versions
    /// read, and then it arrives as an error [`predates_audit_tail_read`]
    /// recognizes.
    pub async fn read_audit_tail(
        &self,
        after_index: u64,
        limit: u32,
    ) -> TransportResult<crate::transport::wire::AdminReadAuditTailResponse> {
        let request = VtpmFrame {
            kind: crate::transport::wire::KIND_ADMIN_READ_AUDIT_TAIL_REQ,
            payload: crate::transport::wire::AdminReadAuditTailRequest { after_index, limit }
                .encode(),
        };
        let decode = |frame: VtpmFrame| match frame.kind {
            crate::transport::wire::KIND_ADMIN_READ_AUDIT_TAIL_RESP => Ok(
                crate::transport::wire::AdminReadAuditTailResponse::decode(&frame.payload)?,
            ),
            KIND_ADMIN_ERROR => Err(TransportError::Protocol(
                AdminError::decode(&frame.payload)?.message,
            )),
            other => Err(TransportError::UnexpectedKind(other)),
        };
        self.round_trip_past_older(request, decode, predates_audit_tail_read)
            .await
    }

    /// Have the node that leads write a backup of its state into the directory
    /// that is configured there. Operator certificates only. It takes seconds for
    /// a large state, and after [`BACKUP_LIMIT`] nobody waits for it any more.
    ///
    /// A node that predates the request refuses it before it looks at who
    /// leads, so every other member is asked before that is believed, as for
    /// the cluster-versions read. Then it arrives as an error
    /// [`predates_backup_request`] recognizes.
    pub async fn backup(&self, request_id: uuid::Uuid) -> TransportResult<AdminBackupResponse> {
        self.backup_within(BACKUP_LIMIT, request_id).await
    }

    async fn backup_within(
        &self,
        limit: std::time::Duration,
        request_id: uuid::Uuid,
    ) -> TransportResult<AdminBackupResponse> {
        let request = VtpmFrame {
            kind: KIND_ADMIN_BACKUP_REQ,
            payload: AdminBackupRequest { request_id }.encode(),
        };
        let decode = |frame: VtpmFrame| match frame.kind {
            KIND_ADMIN_BACKUP_RESP => Ok(AdminBackupResponse::decode(&frame.payload)?),
            KIND_ADMIN_ERROR => Err(TransportError::Protocol(
                AdminError::decode(&frame.payload)?.message,
            )),
            other => Err(TransportError::UnexpectedKind(other)),
        };
        let answer = self.round_trip_past_older(request, decode, predates_backup_request);
        match tokio::time::timeout(limit, answer).await {
            Ok(answer) => answer,
            Err(_) => Err(TransportError::Protocol(format!(
                "no answer about the backup within {limit:?}. It may have been written, or the \
                 node that leads is still at it, for example because its backup_dir is on a disk \
                 that does not answer. Look there"
            ))),
        }
    }

    /// Send `request` as [`Self::round_trip`] does, and when the node that
    /// answers refuses it because it predates the request (`predates`), ask
    /// every other member before believing that.
    ///
    /// A node that predates a read refuses it with a plain error, not a
    /// redirect, so the walk in `round_trip` stops at it: an older learner
    /// or a stale endpoint listed first would fail a read the leader can
    /// serve (review of #634). The refusal is returned only when every other
    /// member was asked and predated it too; when one could not be asked
    /// (unreachable, or mid-election with no leader to name), the tier was
    /// not fully checked and the error says so instead, so it is never
    /// taken for "the tier predates the request" (review of #996).
    ///
    /// Unless one that refused it leads. Then the request is the leader's to
    /// serve, and asking further finds nobody who can: what a read is about needs
    /// a feature level that an older leader cannot have, so it is not in the
    /// state, and a backup is written by the node that leads. That is where an
    /// upgrade stands whose followers went first: they name a leader that was
    /// asked already. What they say is not enough, for another one may lead since
    /// then. The refusing member has to serve a linearizable read afterwards.
    async fn round_trip_past_older<T>(
        &self,
        request: VtpmFrame,
        decode: impl Fn(VtpmFrame) -> TransportResult<T>,
        predates: fn(&TransportError) -> bool,
    ) -> TransportResult<T> {
        use std::sync::atomic::Ordering;
        let (first, frame) = self.round_trip_indexed(request.clone()).await?;
        let refusal = decode(frame);
        if !matches!(&refusal, Err(error) if predates(error)) {
            return refusal;
        }
        if let Err(error) = &refusal {
            // Not the voter for this request, if another one serves it.
            self.pass_over(first, PassedOver::Error, error.to_string());
        }
        let candidates = self.candidates.len();
        let mut asked = vec![false; candidates];
        asked[first] = true;
        let mut refused = vec![first];
        let mut next = (0..candidates).find(|index| !asked[*index]);
        let mut unanswered: Option<TransportError> = None;
        while let Some(index) = next {
            asked[index] = true;
            match self.ask_past_older(index, &request).await {
                Ok(frame) => match redirect_of(&frame) {
                    Some(hint) => {
                        let named = hint
                            .leader
                            .and_then(|leader| self.index_of(leader))
                            .filter(|named| !asked[*named]);
                        if named.is_some() {
                            self.redirects.fetch_add(1, Ordering::Relaxed);
                            next = named;
                            continue;
                        }
                        unanswered = decode(frame).err().or(unanswered);
                    }
                    None => {
                        let answer = decode(frame);
                        if !matches!(&answer, Err(error) if predates(error)) {
                            if answer.is_ok() {
                                // Prefer the member that could answer, not
                                // the one that refused.
                                self.served(index);
                                self.answered(index);
                            }
                            return answer;
                        }
                        refused.push(index);
                    }
                },
                // Another member could lead by now, and write a second one.
                Err(NoFrame { sent: true, error })
                    if request.kind == KIND_ADMIN_BACKUP_REQ && is_broken(&error) =>
                {
                    return Err(broke_with(&request, self.endpoint_of(index), &error));
                }
                Err(none) => unanswered = Some(none.error),
            }
            next = (0..candidates).find(|index| !asked[*index]);
        }
        if unanswered.is_some() {
            // Any range will do, and there does not have to be one.
            let none = uuid::Uuid::nil();
            for index in refused {
                if self.leadership_proven(index, none, none).await.is_ok() {
                    return refusal;
                }
            }
        }
        match (refusal, unanswered) {
            // A member that could not be asked may not predate it.
            (Err(refused), Some(error)) => Err(TransportError::Protocol(format!(
                "{refused}; another metadata member could not be asked ({error}), so whether \
                 the tier predates this request is not known"
            ))),
            // Every member predates the request.
            (refusal, _) => refusal,
        }
    }

    /// [`Self::ask_alone`] for [`Self::round_trip_past_older`]. A backup is no
    /// question: it takes its time, and it matters whether it was sent.
    async fn ask_past_older(
        &self,
        index: usize,
        request: &VtpmFrame,
    ) -> Result<VtpmFrame, NoFrame> {
        if request.kind == KIND_ADMIN_BACKUP_REQ {
            return self.attempt(index, request).await;
        }
        self.ask_alone(index, request)
            .await
            .map_err(|error| NoFrame { sent: true, error })
    }

    /// Linearizable read of a range's recorded replica set (#553).
    ///
    /// `Ok(None)` when the metadata LEADER predates the read - and only then
    /// (review). A node that predates it refuses the request kind itself,
    /// before any leadership check, so the refusal alone says nothing about
    /// the tier: an old learner, a removed voter still in the endpoint list,
    /// or an old follower would answer it too, while the leader has a set
    /// recorded. So the refusal is confirmed with the SAME node's status: a
    /// leader that predates the read cannot hold a recorded set - a set is
    /// recorded only at feature level 5, an older node cannot apply it, and
    /// once it is committed an older node cannot be elected (it could not
    /// append it, so its log is behind every voter that did). A refusing
    /// node that is not the leader sends the read on to the leader it names;
    /// one that names none, or a leader already asked, is an error - unknown
    /// is not "none recorded". That keeps a data node upgraded ahead of its
    /// metadata tier leadable, without letting one stale endpoint switch the
    /// check off.
    pub async fn read_range_replica_set(
        &self,
        topic_uuid: uuid::Uuid,
        range_uuid: uuid::Uuid,
    ) -> TransportResult<Option<AdminReadRangeReplicaSetResponse>> {
        let request = VtpmFrame {
            kind: KIND_ADMIN_READ_RANGE_REPLICA_SET_REQ,
            payload: AdminReadRangeReplicaSetRequest {
                topic_uuid,
                range_uuid,
            }
            .encode(),
        };
        let candidates = self.candidates.len();
        let mut asked = vec![false; candidates];
        let mut next = Some(self.round_trip_indexed(request.clone()).await?);
        let mut unresolved: Option<TransportError> = None;
        loop {
            let (index, frame) = match next.take() {
                Some(answer) => answer,
                // Nothing to follow: ask a member nobody has asked yet. A
                // named leader that cannot be reached, or a node that names
                // none, is not the end while another member may answer
                // (review).
                None => {
                    let Some(index) = (0..candidates).find(|index| !asked[*index]) else {
                        return Err(unresolved.unwrap_or_else(|| {
                            TransportError::Protocol(
                                "no metadata node answered the replica-set read; whether a \
                                 set is recorded is unknown"
                                    .to_owned(),
                            )
                        }));
                    };
                    asked[index] = true;
                    match self.ask_alone(index, &request).await {
                        Ok(frame) => (index, frame),
                        Err(error) => {
                            unresolved = Some(error);
                            continue;
                        }
                    }
                }
            };
            asked[index] = true;
            self.answered(index);
            let follow = |leader: Option<MetaNodeId>, asked: &[bool]| {
                leader
                    .and_then(|leader| self.index_of(leader))
                    .filter(|leader| !asked[*leader])
            };
            if let Some(hint) = redirect_of(&frame) {
                if let Some(leader) = follow(hint.leader, &asked) {
                    self.redirects
                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    asked[leader] = true;
                    match self.ask_alone(leader, &request).await {
                        Ok(frame) => next = Some((leader, frame)),
                        Err(error) => unresolved = Some(error),
                    }
                }
                continue;
            }
            match frame.kind {
                KIND_ADMIN_READ_RANGE_REPLICA_SET_RESP => {
                    return Ok(Some(AdminReadRangeReplicaSetResponse::decode(
                        &frame.payload,
                    )?))
                }
                KIND_ADMIN_ERROR => {
                    let error = AdminError::decode(&frame.payload)?;
                    if error.message != predates_replica_set_read() {
                        return Err(TransportError::Protocol(error.message));
                    }
                    match self.status_of(index).await {
                        // Its own word that it leads is local metrics, not
                        // proof (review): a former leader cut off from its
                        // quorum still says so. A linearizable read on the
                        // SAME node - one an older release serves too -
                        // completes only on a leader that still has its
                        // quorum; only then does "predates" mean "none".
                        Ok(status) if status.server_state == "Leader" => {
                            match self.leadership_proven(index, topic_uuid, range_uuid).await {
                                Ok(()) => return Ok(None),
                                Err(error) => unresolved = Some(error),
                            }
                        }
                        Ok(status) => {
                            unresolved = Some(TransportError::Protocol(format!(
                                "metadata node {} predates recorded replica sets and is not the \
                                 leader (it names {:?}); whether a set is recorded is unknown",
                                self.candidates[index].endpoint, status.current_leader
                            )));
                            if let Some(leader) = follow(status.current_leader, &asked) {
                                asked[leader] = true;
                                match self.ask_alone(leader, &request).await {
                                    Ok(frame) => next = Some((leader, frame)),
                                    Err(error) => unresolved = Some(error),
                                }
                            }
                        }
                        Err(error) => unresolved = Some(error),
                    }
                }
                other => return Err(TransportError::UnexpectedKind(other)),
            }
        }
    }

    /// A candidate answered: whatever presumed it failed (see `attempt`) no
    /// longer holds, so it is not looked up again on that account (review).
    fn answered(&self, index: usize) {
        if let Some(resolution) = self.resolutions.lock().expect("resolutions").get_mut(index) {
            resolution.stale = false;
        }
    }

    /// Whether candidate `index` is the leader WITH its quorum: a linearizable
    /// lease read on that node (an older release serves it too) completes
    /// only then.
    async fn leadership_proven(
        &self,
        index: usize,
        topic_uuid: uuid::Uuid,
        range_uuid: uuid::Uuid,
    ) -> TransportResult<()> {
        let frame = self
            .ask_alone(
                index,
                &VtpmFrame {
                    kind: KIND_ADMIN_READ_RANGE_LEASE_REQ,
                    payload: AdminReadRangeLeaseRequest {
                        topic_uuid,
                        range_uuid,
                    }
                    .encode(),
                },
            )
            .await?;
        self.answered(index);
        match frame.kind {
            KIND_ADMIN_READ_RANGE_LEASE_RESP => Ok(()),
            KIND_ADMIN_ERROR => Err(TransportError::Protocol(format!(
                "metadata node {} says it leads but could not serve a linearizable read: {}",
                self.candidates[index].endpoint,
                AdminError::decode(&frame.payload)?.message
            ))),
            other => Err(TransportError::UnexpectedKind(other)),
        }
    }

    /// The status of ONE candidate, not whichever answers first.
    async fn status_of(&self, index: usize) -> TransportResult<AdminStatusResponse> {
        let frame = self
            .ask_alone(
                index,
                &VtpmFrame {
                    kind: KIND_ADMIN_STATUS_REQ,
                    payload: AdminStatusRequest.encode(),
                },
            )
            .await?;
        self.answered(index);
        match frame.kind {
            KIND_ADMIN_STATUS_RESP => Ok(AdminStatusResponse::decode(&frame.payload)?),
            KIND_ADMIN_ERROR => Err(TransportError::Protocol(
                AdminError::decode(&frame.payload)?.message,
            )),
            other => Err(TransportError::UnexpectedKind(other)),
        }
    }

    /// Read a segment's placement through a linearizable fence.
    pub async fn read_segment_placement(
        &self,
        topic_uuid: uuid::Uuid,
        range_uuid: uuid::Uuid,
        segment_uuid: uuid::Uuid,
        for_replication_factor: u8,
    ) -> TransportResult<AdminReadSegmentPlacementResponse> {
        let frame = self
            .round_trip(VtpmFrame {
                kind: KIND_ADMIN_READ_SEGMENT_PLACEMENT_REQ,
                payload: AdminReadSegmentPlacementRequest {
                    topic_uuid,
                    range_uuid,
                    segment_uuid,
                    for_replication_factor,
                }
                .encode(),
            })
            .await?;
        match frame.kind {
            KIND_ADMIN_READ_SEGMENT_PLACEMENT_RESP => {
                Ok(AdminReadSegmentPlacementResponse::decode(&frame.payload)?)
            }
            KIND_ADMIN_ERROR => {
                let error = AdminError::decode(&frame.payload)?;
                Err(TransportError::Protocol(error.message))
            }
            other => Err(TransportError::UnexpectedKind(other)),
        }
    }

    pub async fn propose(&self, command: MetadataCommand) -> TransportResult<AdminProposeResponse> {
        let frame = self
            .round_trip(VtpmFrame {
                kind: KIND_ADMIN_PROPOSE_REQ,
                payload: AdminProposeRequest { command }.encode()?,
            })
            .await?;
        match frame.kind {
            KIND_ADMIN_PROPOSE_RESP => Ok(AdminProposeResponse::decode(&frame.payload)?),
            KIND_ADMIN_ERROR => {
                let error = AdminError::decode(&frame.payload)?;
                Err(TransportError::Protocol(error.message))
            }
            other => Err(TransportError::UnexpectedKind(other)),
        }
    }

    pub async fn init(&self, members: Vec<u64>) -> TransportResult<AdminMembershipResponse> {
        self.membership_round_trip(VtpmFrame {
            kind: KIND_ADMIN_INIT_REQ,
            payload: AdminInitRequest { members }.encode()?,
        })
        .await
    }

    pub async fn add_learner(&self, node_id: u64) -> TransportResult<AdminMembershipResponse> {
        self.membership_round_trip(VtpmFrame {
            kind: KIND_ADMIN_ADD_LEARNER_REQ,
            payload: AdminAddLearnerRequest { node_id }.encode()?,
        })
        .await
    }

    pub async fn change_membership(
        &self,
        voters: Vec<u64>,
        retain_removed_as_learners: bool,
    ) -> TransportResult<AdminMembershipResponse> {
        self.membership_round_trip(VtpmFrame {
            kind: KIND_ADMIN_CHANGE_MEMBERSHIP_REQ,
            payload: AdminChangeMembershipRequest {
                voters,
                retain_removed_as_learners,
            }
            .encode()?,
        })
        .await
    }

    /// Send a bootstrap or membership operation with the client's request id
    /// (kind 33, #706), so the endpoint's record carries it.
    pub async fn cluster_change(
        &self,
        request_id: uuid::Uuid,
        change: AdminClusterChange,
    ) -> TransportResult<AdminMembershipResponse> {
        self.membership_round_trip(VtpmFrame {
            kind: KIND_ADMIN_CLUSTER_CHANGE_REQ,
            payload: AdminClusterChangeRequest { request_id, change }.encode()?,
        })
        .await
    }

    /// [`Self::cluster_change`], and when the metadata node that answers
    /// predates kind 33, the same operation in its older form (kinds 15 to
    /// 17), which carries no request id. The older node refused kind 33
    /// before running anything, so the operation runs at most once.
    pub async fn cluster_change_or_older(
        &self,
        request_id: uuid::Uuid,
        change: AdminClusterChange,
    ) -> ClusterChangeSent {
        match self.cluster_change(request_id, change.clone()).await {
            Err(error) if predates_cluster_change_request(&error) => {
                let result = match change {
                    AdminClusterChange::Init(request) => self.init(request.members).await,
                    AdminClusterChange::AddLearner(request) => {
                        self.add_learner(request.node_id).await
                    }
                    AdminClusterChange::ChangeMembership(request) => {
                        self.change_membership(request.voters, request.retain_removed_as_learners)
                            .await
                    }
                };
                ClusterChangeSent {
                    result,
                    request_id_carried: false,
                }
            }
            result => ClusterChangeSent {
                result,
                request_id_carried: true,
            },
        }
    }

    async fn membership_round_trip(
        &self,
        request: VtpmFrame,
    ) -> TransportResult<AdminMembershipResponse> {
        let frame = self.round_trip(request).await?;
        match frame.kind {
            KIND_ADMIN_MEMBERSHIP_RESP => Ok(AdminMembershipResponse::decode(&frame.payload)?),
            KIND_ADMIN_ERROR => {
                let error = AdminError::decode(&frame.payload)?;
                Err(TransportError::Protocol(error.message))
            }
            other => Err(TransportError::UnexpectedKind(other)),
        }
    }

    /// Send `request`, following a leader redirect if the answer is one.
    ///
    /// A redirect names a node id, not an address — Raft has no address to give
    /// (`EmptyNode`) — so it is resolved against the configured candidates. When
    /// the named node is not among them, or the answering node knows of no
    /// leader at all, this falls back to trying the remaining candidates in
    /// order: an election gap is a "come back shortly", not a routing decision,
    /// and chasing a leader that does not exist yet would be worse than asking
    /// around.
    ///
    /// The same goes for a candidate that cannot be reached, one that answers
    /// that it cannot serve (its Raft core stopped, or it leads without a
    /// quorum), and one that says nothing for [`VoterPace::silent_after`]: that
    /// one is still listened to, and the next is asked beside it (#727). Until then
    /// any answer that was not a redirect was final and made its sender the
    /// first to be asked next time, so a client stayed with a leader whose
    /// core had stopped; and one that never answered took the whole budget of
    /// every request. [`Repeat`] says which requests may be sent twice.
    ///
    /// Neither a cluster mid-election nor voters that name each other can turn
    /// one request into an unbounded chase: every candidate is asked once, and
    /// those that redirected are asked again only while another one's first
    /// answer is pending, at intervals of `silent_after` or more, and then one
    /// of them if another named it since. The loop says what that comes to.
    /// After a long time in which nobody could serve, the next request waits a
    /// little first ([`super::voters`]).
    ///
    /// When nobody serves it, the failure that says most is returned: "none of
    /// these is the leader" rather than a connection error from whichever one
    /// happened to be tried last.
    async fn round_trip(&self, request: VtpmFrame) -> TransportResult<VtpmFrame> {
        self.round_trip_indexed(request)
            .await
            .map(|(_, frame)| frame)
    }

    /// [`Self::round_trip`], also naming WHICH candidate gave the answer.
    async fn round_trip_indexed(&self, request: VtpmFrame) -> TransportResult<(usize, VtpmFrame)> {
        self.round_trip_counted(request, true).await
    }

    /// [`Self::round_trip_indexed`]. Unless it `counts`, a request that nobody
    /// serves leaves the counts of [`voters::Voters`] as they were. What it
    /// learns about the voters it keeps, and one that is served ends the counts
    /// like any other.
    async fn round_trip_counted(
        &self,
        request: VtpmFrame,
        counts: bool,
    ) -> TransportResult<(usize, VtpmFrame)> {
        let repeat = if request.kind == KIND_ADMIN_PROPOSE_REQ {
            Repeat::Proposal
        } else if is_write(request.kind) {
            Repeat::Once
        } else {
            Repeat::Read
        };
        let pace = self.voters.lock().expect("voters").pace();
        let (mut current, failed_before, mut late) = self.wait_out_pause().await;
        let mut unserved = Unserved {
            client: self,
            counts,
            served: false,
        };
        let mut walk = Walk::over(self.candidates.len());
        let mut asked: Vec<Asked<'_>> = Vec::new();
        let mut failure = Failure::default();
        self.note_leader_without_address(None);
        // Who named which leader in this request.
        let mut named_leaders = Vec::new();
        let mut next = Some(current);
        // Who refused a proposal: then no further voter gets it, and only
        // those that already have it are waited for.
        let mut refused_by: Option<usize> = None;
        let mut ask_beside_at = tokio::time::Instant::now();
        let mut ask_again_at = ask_beside_at;

        // WHAT ENDS THIS LOOP. Every entry is asked for the first time once.
        // One that redirected is asked again only while the first answer of
        // another is pending ([`Self::next_to_ask`]), and when all of those are
        // in, the one that was named late, and no answer is waited for longer
        // than ANSWER_DEADLINE. Two voters that are slow to redirect
        // could otherwise keep each other's request going for ever, for a
        // caller that has no deadline of its own.
        //
        // The longest it takes, with n entries: the first answers are over
        // after (n - 1) * silent_after + ANSWER_DEADLINE, and what was asked
        // again until then within another ANSWER_DEADLINE: 22 s for three
        // voters at the default pace. A voter that is listed twice can be in
        // the way of its second entry for all of that time, and that one's
        // answer and what is asked beside it come on top: at most
        // (n - 1) * silent_after + 4 * ANSWER_DEADLINE, 43 s for three voters
        // and the second entry. [`Repeat::Once`] has no such bound: it is sent
        // to no voter twice, and waits for its answer.
        loop {
            if next.is_none() && repeat != Repeat::Once && !walk.may_ask_again(&asked) {
                let late = walk.named_late.take();
                next = late.filter(|late| self.has_no_copy(&asked, *late));
            }
            if refused_by.is_some() {
                next = None;
            }
            if let Some(index) = next.take() {
                current = index;
                self.note_asked(&mut walk, index);
                asked.push(self.ask(index, &request, repeat, late));
                late = true;
                let now = tokio::time::Instant::now();
                let voters = self.voters.lock().expect("voters");
                ask_beside_at = now + pace.silent_after;
                ask_again_at = now + voters.ask_again_after(voters::random());
            }
            if asked.is_empty() {
                break;
            }
            let ask_more = if refused_by.is_some() || repeat == Repeat::Once {
                None
            } else if self.next_to_ask(&walk, &asked, current, None).is_some() {
                Some(ask_beside_at)
            } else if walk.may_ask_again(&asked) && walk.waits.contains(&true) {
                Some(ask_again_at)
            } else {
                None
            };
            let answered = tokio::select! {
                biased;
                answered = first_answer(&mut asked) => Some(answered),
                () = tokio::time::sleep_until(ask_more.unwrap_or(ask_beside_at)),
                    if ask_more.is_some() => None,
            };
            let Some((index, was_late, answer)) = answered else {
                for silent in &asked {
                    let detail = format!("no answer in {:.1?}", silent.since.elapsed());
                    self.pass_over(silent.index, PassedOver::NoAnswer, detail);
                }
                next = self.next_to_ask(&walk, &asked, current, None).or_else(|| {
                    // Everybody else redirected: one may lead by now.
                    walk.ask_all_again();
                    self.next_to_ask(&walk, &asked, current, None)
                });
                continue;
            };
            let endpoint = self.endpoint_of(index);
            let frame = match answer {
                Some(Ok(frame)) => frame,
                // An unreachable candidate is worth moving past for the same
                // reason as a redirect: one node being down must not make the
                // cluster unusable when the others can answer.
                Some(Err(NoFrame { sent, error })) => {
                    self.heard_from(index);
                    self.pass_over(index, PassedOver::Unreachable, error.to_string());
                    // A connection that broke with the request on it says
                    // nothing about what became of the request.
                    let broke = sent && is_broken(&error);
                    match repeat {
                        // No second voter could tell that it has it already.
                        Repeat::Once if broke => {
                            return Err(broke_with(&request, endpoint, &error));
                        }
                        Repeat::Proposal if broke => {
                            let broke = format!("the connection to {endpoint} broke ({error})");
                            failure.note(Failure::FATE_UNKNOWN, Err(fate_unknown(&broke)));
                        }
                        _ => failure.note(Failure::UNREACHABLE, Err(error)),
                    }
                    next = self.next_to_ask(&walk, &asked, current, None);
                    continue;
                }
                None => {
                    let silent = format!("{endpoint} gave no answer within {ANSWER_DEADLINE:?}");
                    self.pass_over(index, PassedOver::NoAnswer, silent.clone());
                    if repeat == Repeat::Proposal {
                        failure.note(Failure::FATE_UNKNOWN, Err(fate_unknown(&silent)));
                    } else {
                        let error = TransportError::Protocol(silent);
                        failure.note(Failure::UNREACHABLE, Err(error));
                    }
                    next = self.next_to_ask(&walk, &asked, current, None);
                    continue;
                }
            };
            self.heard_from(index);
            // A frame is not automatically success: a non-leader answers with
            // KIND_ADMIN_ERROR, and the redirect inside it is the whole point
            // of this loop.
            if let Some(hint) = redirect_of(&frame) {
                // Remember nothing on a redirect — this candidate just told us
                // it is the wrong one. Steer to the node it named if that one
                // may be asked; otherwise go on to the next one that may, so a
                // bouncing pair cannot trap the walk.
                let named = hint.leader.and_then(|leader| self.index_of(leader));
                named_leaders.extend(hint.leader.map(|leader| (index, leader)));
                walk.note_redirect(index, named, &asked);
                next = self.next_to_ask(&walk, &asked, current, named);
                if index == 0 {
                    self.first_redirected
                        .store(true, std::sync::atomic::Ordering::Relaxed);
                }
                let message = format!(
                    "{endpoint} is not the metadata leader{}",
                    match hint.leader {
                        Some(id) => format!("; it named node {id}"),
                        None => "; and knows of no leader".to_owned(),
                    }
                );
                self.pass_over(index, PassedOver::NotLeader, message.clone());
                failure.note(
                    Failure::NOT_LEADER,
                    Err(TransportError::NotLeader {
                        message,
                        leader: hint.leader,
                    }),
                );
                self.redirects
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                continue;
            }
            // A NON-REDIRECT ANSWER CLEARS THE STALENESS; A REDIRECT DOES NOT.
            // Review has moved this line three times, so here is the invariant
            // rather than another preference.
            //
            // A redirect is structurally the one response that carries no
            // information about WHO answered: it names the leader, not the
            // responder. So an address that has been reassigned to a different
            // member — plaintext, or a shared SAN — answers a redirect
            // perfectly well, and treating that as proof freezes the wrong
            // address in place forever. Every other answer came back from the
            // endpoint we selected, for the operation we asked it.
            //
            // The cost is real and bounded: a candidate that keeps redirecting
            // is looked up again once per throttle interval. In steady state
            // the first one asked is the leader and answers directly, so this
            // is paid during a leadership change, which is when being right
            // about addresses matters most.
            self.answered(index);
            if let Some(message) = error_of(&frame) {
                if voter_cannot_serve(repeat, &message) {
                    self.pass_over(index, PassedOver::Error, message.clone());
                    if repeat == Repeat::Proposal {
                        // It may have been written before the core stopped or
                        // the quorum was lost.
                        let said = format!("{endpoint} answered \"{message}\"");
                        failure.note(Failure::FATE_UNKNOWN, Err(fate_unknown(&said)));
                    } else {
                        failure.note(Failure::ERROR_ANSWER, Ok((index, frame)));
                    }
                    next = self.next_to_ask(&walk, &asked, current, None);
                    continue;
                }
                // The leader refused a lease request for its age, and the age
                // comes from waiting for somebody else. The caller can make a
                // new one now; the silent voter's answer is not worth the rest
                // of the caller's time. This voter judged it as the leader.
                if was_late
                    && repeat == Repeat::Proposal
                    && crate::raft::consensus::refused_as_behind(&message)
                {
                    unserved.served = true;
                    self.served(index);
                    return Err(TransportError::TooLate(format!(
                        "another metadata voter was asked first, and {endpoint} refused the \
                         request for its age; it has to be made again ({message})"
                    )));
                }
                // A refusal says "nothing was proposed", and that is not so
                // while a slower voter, the leader perhaps, still has the same
                // proposal, or had it and never answered. The slower voter's
                // answer decides, or that its fate is unknown.
                if repeat == Repeat::Proposal && !(asked.is_empty() && failure.fate_is_known()) {
                    failure.refused(endpoint, &message, (index, frame));
                    refused_by = Some(index);
                    continue;
                }
            }
            unserved.served = true;
            self.served(index);
            return Ok((index, frame));
        }
        if let Some(index) = refused_by {
            // It judged the proposal, as the leader does, so it is the one to
            // ask next, also when what is said here is that a voter before it
            // may have applied the proposal: asked by itself it says no more
            // than its refusal, which some callers act on.
            unserved.served = true;
            self.served(index);
            return failure.0.expect("a refusal was noted").1;
        }
        if counts {
            self.voters.lock().expect("voters").nobody_served(
                failed_before,
                tokio::time::Instant::now(),
                voters::random(),
            );
        }
        let result = failure.0.map_or_else(
            || {
                Err(TransportError::Protocol(
                    "no metadata endpoint could be reached".to_owned(),
                ))
            },
            |(_, result)| result,
        );
        if matches!(result, Err(TransportError::NotLeader { .. })) {
            self.note_leader_without_address(self.without_address(&named_leaders));
        }
        result
    }

    /// Wait until a request may go out: at once, unless no candidate could
    /// serve the last one. Returns who is asked first, the count
    /// [`Voters::nobody_served`] wants back, and whether there was a wait.
    async fn wait_out_pause(&self) -> (usize, u32, bool) {
        let mut waited = false;
        loop {
            let begun = self
                .voters
                .lock()
                .expect("voters")
                .begin(tokio::time::Instant::now());
            match begun {
                Ok((start, failed)) => return (start, failed, waited),
                Err(wait) => {
                    waited = true;
                    tokio::time::sleep(wait).await;
                }
            }
        }
    }

    /// Send candidate `index` the request, without waiting for the answer.
    fn ask<'a>(
        &'a self,
        index: usize,
        request: &'a VtpmFrame,
        repeat: Repeat,
        late: bool,
    ) -> Asked<'a> {
        Asked {
            client: self,
            index,
            since: tokio::time::Instant::now(),
            late,
            answered: false,
            answer: Box::pin(async move {
                let attempt = self.attempt(index, request);
                if repeat == Repeat::Once {
                    return Some(attempt.await);
                }
                tokio::time::timeout(ANSWER_DEADLINE, attempt).await.ok()
            }),
        }
    }

    /// `index` is asked now. Every other entry that seems to be the same voter
    /// is covered by it: the configured endpoint has no node id and is usually
    /// listed again among the peers. Asked under both names, one voter that
    /// hangs would cost the wait for it twice.
    fn note_asked(&self, walk: &mut Walk, index: usize) {
        if !walk.asked[index] {
            for (other, covered) in walk.covered.iter_mut().enumerate() {
                *covered |= other != index && self.seems_the_same_voter(index, other);
            }
        }
        walk.asked[index] = true;
        walk.again[index] = false;
        walk.named_late = walk.named_late.filter(|late| *late != index);
    }

    /// Who is asked next, if anybody may be: `named` by a redirect, else the
    /// next entry in ring order from `from` that was not asked yet, else one
    /// that is asked again.
    ///
    /// Never an entry that seems to be a voter which still has the request: a
    /// slow leader that is also listed without its id would get it twice.
    fn next_to_ask(
        &self,
        walk: &Walk,
        pending: &[Asked<'_>],
        from: usize,
        named: Option<usize>,
    ) -> Option<usize> {
        let count = self.candidates.len();
        let ring = || (0..count).map(move |offset| (from + offset) % count);
        let free = |index: &usize| self.has_no_copy(pending, *index);
        let may_ask_again = walk.may_ask_again(pending);
        let again = |index: &usize| walk.again[*index] && may_ask_again;
        named
            .filter(|index| free(index) && (!walk.asked[*index] || again(index)))
            .or_else(|| {
                ring().find(|index| !walk.asked[*index] && !walk.covered[*index] && free(index))
            })
            .or_else(|| ring().find(|index| again(index) && free(index)))
    }

    /// Whether nothing is pending at a voter that `index` seems to be.
    fn has_no_copy(&self, pending: &[Asked<'_>], index: usize) -> bool {
        !pending
            .iter()
            .any(|asked| asked.index == index || self.seems_the_same_voter(asked.index, index))
    }

    /// Two entries with node ids are told apart by them, whatever their
    /// addresses: a restarted voter can have the address another one had, and
    /// under one server name the certificate does not tell. Only where an id
    /// is not known does the address have to do.
    fn seems_the_same_voter(&self, one: usize, other: usize) -> bool {
        let endpoint = self.endpoint_of(one);
        let (one, other_entry) = (&self.candidates[one], &self.candidates[other]);
        if let (Some(id), Some(other_id)) = (one.node_id, other_entry.node_id) {
            return id == other_id;
        }
        // Port 0 stands for a name that has not resolved yet.
        endpoint.port() != 0
            && endpoint == self.endpoint_of(other)
            && one.plaintext == other_entry.plaintext
            && one.server_name == other_entry.server_name
    }

    /// Where candidate `index` is, as far as this client knows by now.
    fn endpoint_of(&self, index: usize) -> SocketAddr {
        self.resolutions.lock().expect("resolutions")[index].endpoint
    }

    fn heard_from(&self, index: usize) {
        self.voters.lock().expect("voters").heard_from(index);
    }

    fn pass_over(&self, index: usize, reason: PassedOver, detail: String) {
        self.voters
            .lock()
            .expect("voters")
            .pass_over(index, reason, detail);
    }

    /// Candidate `index` served a request: it is asked first from now on, and
    /// if another one was, the change is reported.
    fn served(&self, index: usize) {
        let now = tokio::time::Instant::now();
        let change = self.voters.lock().expect("voters").served(index, now);
        let (Some((left, reason, detail)), Some(hook)) = (change, &self.on_voter_change) else {
            return;
        };
        if !self.seems_the_same_voter(left, index) {
            hook(&VoterChange {
                from: self.endpoint_of(left),
                to: self.endpoint_of(index),
                reason,
                detail,
            });
        }
    }

    /// How many redirects this client has followed since it was built.
    ///
    /// Zero means every request reached a leader on its first hop — which is
    /// the normal case, and is exactly why a test that only checks the request
    /// SUCCEEDED cannot tell whether redirect support is present at all.
    pub fn redirects_followed(&self) -> usize {
        self.redirects.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Whether the first candidate, the endpoint this client was configured
    /// with, itself said that it does not lead. A redirect from another voter,
    /// asked because the first was slow, says nothing about it.
    pub fn configured_endpoint_redirected(&self) -> bool {
        self.first_redirected
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// The leader the last request was pointed to, if nobody served it and no
    /// candidate is that node.
    pub fn leader_without_address(&self) -> Option<MetaNodeId> {
        *self
            .leader_without_address
            .lock()
            .expect("leader without address")
    }

    fn note_leader_without_address(&self, leader: Option<MetaNodeId>) {
        *self
            .leader_without_address
            .lock()
            .expect("leader without address") = leader;
    }

    /// The leader that has no address here, after the redirects in `named`: who
    /// named which node, in their order.
    ///
    /// The last one named counts. If the configured endpoint can be that node,
    /// the one named before it does: it may be the endpoint itself that named
    /// another leader.
    fn without_address(&self, named: &[(usize, MetaNodeId)]) -> Option<MetaNodeId> {
        for (_, leader) in named.iter().rev() {
            if self.index_of(*leader).is_some() {
                return None;
            }
            if self.is_no_candidate(*leader, named) {
                return Some(*leader);
            }
        }
        None
    }

    /// Whether no candidate can be `leader`, which none has as its id.
    ///
    /// The configured endpoint has no node id, so it can be the one that was
    /// named. It is not if it named that leader itself in this request, or if
    /// it is listed a second time with its id.
    fn is_no_candidate(&self, leader: MetaNodeId, named: &[(usize, MetaNodeId)]) -> bool {
        (0..self.candidates.len()).all(|entry| {
            let same = |other: usize| entry == other || self.seems_the_same_voter(entry, other);
            let named_it = named.iter().any(|(by, node)| *node == leader && same(*by));
            let has_an_id = |other: usize| self.candidates[other].node_id.is_some() && same(other);
            named_it || (0..self.candidates.len()).any(has_an_id)
        })
    }

    fn index_of(&self, leader: MetaNodeId) -> Option<usize> {
        self.candidates
            .iter()
            .position(|candidate| candidate.node_id == Some(leader))
    }

    /// [`Self::attempt`] under [`SIDE_QUESTION_TIMEOUT`], for a question to
    /// this candidate and no other.
    async fn ask_alone(&self, index: usize, request: &VtpmFrame) -> TransportResult<VtpmFrame> {
        match tokio::time::timeout(SIDE_QUESTION_TIMEOUT, self.attempt(index, request)).await {
            Ok(answer) => answer.map_err(|none| none.error),
            Err(_) => Err(TransportError::Protocol(format!(
                "{} gave no answer within {SIDE_QUESTION_TIMEOUT:?}",
                self.endpoint_of(index)
            ))),
        }
    }

    /// `attempt`, but it gives up on one candidate instead of on the request.
    ///
    /// The timeout is per candidate rather than over the whole walk on
    /// purpose: the walk's job is to find a member that answers, and spending
    /// the whole budget proving that the first one does not is the opposite of
    /// that job.
    /// Attempt this candidate, giving ESTABLISHMENT its own deadline.
    ///
    /// The address is looked up again first when the candidate carries a name
    /// and its last attempt failed (#367): this list is where redirects land,
    /// so a candidate stuck at a dead address is not merely one member fewer —
    /// if it becomes the leader, every other candidate names it and the walk
    /// visits an address that answers nothing, with two healthy members in the
    /// list who both know exactly where the leader is.
    async fn attempt(&self, index: usize, request: &VtpmFrame) -> Result<VtpmFrame, NoFrame> {
        #[cfg(test)]
        if let Some(answers) = &self.answers {
            return answers(index, request).await;
        }
        let unsent = |error| NoFrame { sent: false, error };
        // ONE BUDGET PER CANDIDATE, COVERING THE LOOKUP TOO (review). Bounding
        // only the connection let a stalled resolver add its own half second
        // on top, so a candidate could cost 2.5 s of the caller's 5 s and two
        // of them could spend the lot before the third — healthy — member was
        // ever asked. Finding out where a candidate is, is part of reaching
        // it, and the documented arithmetic below depends on that being true.
        // PRESUMED FAILED UNTIL A FRAME COMES BACK (review). Marking staleness
        // in the error arms could not survive cancellation: `LeaseAgent::bounded`
        // cancels this future at its round deadline, so an endpoint that
        // accepted a connection and then hung was left marked GOOD and every
        // later request reconnected to it — never re-resolving the name that
        // would have found the peer. Presuming failure is cancellation-safe by
        // construction, and `round_trip` clears it on the only evidence that
        // counts, which is an answer. See the mark's placement below, which is
        // as load-bearing as the inversion itself.
        let reached = tokio::time::timeout(CANDIDATE_CONNECT_TIMEOUT, async {
            let candidate = self.resolved_candidate(index).await;
            // MARKED HERE: after the lookup decision has read the old value,
            // and before the exchange that can be cancelled. Marking earlier
            // was cancellation-safe but made every request past the 200 ms
            // throttle re-resolve a candidate that had just answered — a name
            // query on the lease agent's hot path, and up to half a second of
            // stalled resolver in front of a cached endpoint that was
            // perfectly reachable (review).
            //
            // Nothing is lost by moving it: cancellation DURING the lookup can
            // only happen when the candidate was already stale, which is why
            // the lookup was running.
            self.mark_stale(index);
            let endpoint = candidate.endpoint;
            self.establish(&candidate)
                .await
                .map(|stream| (stream, endpoint))
        })
        .await;
        // THE ADDRESS ACTUALLY TRIED, not the one this client was built with
        // (review). A timeout that names the configured endpoint — or worse,
        // the `0.0.0.0:0` placeholder — sends an operator looking at the wrong
        // machine.
        let attempted = self
            .resolutions
            .lock()
            .expect("resolutions")
            .get(index)
            .map(|resolution| resolution.endpoint)
            .unwrap_or(self.candidates[index].endpoint);
        let mut stream = match reached {
            Ok(Ok((stream, _))) => stream,
            Ok(Err(error)) => return Err(unsent(error)),
            Err(_) => {
                return Err(unsent(TransportError::Protocol(format!(
                    "{attempted} could not be reached within {CANDIDATE_CONNECT_TIMEOUT:?}"
                ))));
            }
        };
        // Beyond the connection the caller of this function sets the bound
        // ([`Self::ask`]): what to do about a slow answer depends on whether
        // the request may be sent to somebody else as well.
        //
        // A FAILURE HERE IS ALSO A REASON TO DOUBT THE ADDRESS (review). An
        // address something else has taken over accepts the connection and
        // then is not the service we wanted, so keying the refresh on connect
        // failures alone would leave that candidate believed and wrong.
        match async {
            write_frame(&mut stream, request).await?;
            read_frame(&mut stream).await
        }
        .await
        {
            Ok(frame) => Ok(frame),
            Err(error) => Err(NoFrame { sent: true, error }),
        }
    }

    /// This candidate, with its address re-resolved if the last attempt failed
    /// and the throttle has passed — and the answer KEPT.
    async fn resolved_candidate(&self, index: usize) -> AdminCandidate {
        let mut candidate = self.candidates[index].clone();
        let Some(host) = candidate.host.clone() else {
            return candidate;
        };
        {
            // The stamp is claimed before the await, so concurrent requests to
            // a candidate whose resolver has stopped answering do not each
            // start their own query (review).
            let mut resolutions = self.resolutions.lock().expect("resolutions");
            let Some(resolution) = resolutions.get_mut(index) else {
                return candidate;
            };
            candidate.endpoint = resolution.endpoint;
            let due = resolution.stale
                && !resolution.resolving
                && !resolution
                    .resolved_at
                    .is_some_and(|at| at.elapsed() < RERESOLVE_INTERVAL);
            if !due {
                return candidate;
            }
            resolution.resolved_at = Some(std::time::Instant::now());
            resolution.resolving = true;
        }
        // Armed BEFORE the await that can be cancelled.
        let _resolving = ResolvingGuard {
            resolutions: &self.resolutions,
            index,
        };
        let resolved =
            match tokio::time::timeout(RESOLVE_TIMEOUT, tokio::net::lookup_host(&host)).await {
                Ok(Ok(mut addrs)) => addrs.next(),
                Ok(Err(error)) => {
                    crate::stderr_line!("could not resolve metadata endpoint {host:?}: {error}");
                    None
                }
                Err(_) => {
                    crate::stderr_line!(
                        "resolving metadata endpoint {host:?} exceeded {RESOLVE_TIMEOUT:?}"
                    );
                    None
                }
            };
        // A lookup that fails leaves the last known address standing: a
        // resolver hiccup is not evidence that a member moved.
        if let Some(addr) = resolved {
            // PERSISTED, not used and forgotten. An address that lived only in
            // this clone would be rediscovered — at the cost of a connect
            // timeout — on every request after the next success cleared the
            // staleness flag (review).
            if let Some(resolution) = self.resolutions.lock().expect("resolutions").get_mut(index) {
                resolution.endpoint = addr;
            }
            candidate.endpoint = addr;
        }
        candidate
    }

    fn mark_stale(&self, index: usize) {
        if let Some(resolution) = self.resolutions.lock().expect("resolutions").get_mut(index) {
            resolution.stale = true;
        }
    }

    async fn establish(&self, candidate: &AdminCandidate) -> TransportResult<MaybeTls<TcpStream>> {
        let tcp = TcpStream::connect(candidate.endpoint).await?;
        super::no_delay("metadata admin client", tcp.set_nodelay(true));
        if candidate.plaintext {
            return Ok(MaybeTls::Plain(tcp));
        }
        let connector = self.connector.as_ref().ok_or_else(|| {
            // Unreachable: `build` refuses this combination. Written as a
            // refusal anyway, because the alternative is an unwrap that
            // turns a configuration mistake into a panic in a server.
            TransportError::Tls("no TLS material for a TLS endpoint".to_owned())
        })?;
        let name = server_name(&candidate.server_name)?;
        Ok(MaybeTls::Tls(Box::new(
            connector
                .connect(name, tcp)
                .await
                .map_err(|error| {
                    TransportError::Tls(format!(
                        "admin connect: {error}{}",
                        tls_handshake_hint(&error)
                    ))
                })?
                .into(),
        )))
    }
}

/// The redirect an error frame carries, if it is one.
///
/// A frame that fails to decode is deliberately NOT treated as a redirect: the
/// callers decode it again and report the real parse failure, which is more
/// useful than silently trying the next node on a malformed reply.
fn redirect_of(frame: &VtpmFrame) -> Option<NotLeaderHint> {
    if frame.kind != KIND_ADMIN_ERROR {
        return None;
    }
    AdminError::decode(&frame.payload).ok()?.not_leader
}

/// What a caller is told about a proposal that reached a voter and brought no
/// result: "could not find out", which is not "no".
fn fate_unknown(what_happened: &str) -> TransportError {
    TransportError::Protocol(format!(
        "{what_happened}; the command may or may not have been applied"
    ))
}

/// The text of an error frame; `None` for any other frame, and for one that
/// does not decode, which the callers report themselves.
fn error_of(frame: &VtpmFrame) -> Option<String> {
    if frame.kind != KIND_ADMIN_ERROR {
        return None;
    }
    Some(AdminError::decode(&frame.payload).ok()?.message)
}

/// Convenience: build a static status response for tests / stubs.
pub fn stub_status(node_id: MetaNodeId) -> AdminStatusResponse {
    use crate::storage::hardstate::HardState;
    use crate::storage::log::MetaMembership;
    AdminStatusResponse {
        node_id,
        current_term: 0,
        vote: HardState::default(),
        current_leader: None,
        server_state: "Learner".to_owned(),
        last_applied: None,
        membership: MetaMembership::default(),
    }
}

#[cfg(test)]
mod walk_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use super::{resolve_endpoint, truncate_error};
    use crate::command::{CommandEnvelope, MAX_ERROR_DETAIL_BYTES};
    use crate::keys::MetaNodeId;
    use rcgen::{CertificateParams, DistinguishedName, DnType, KeyPair};
    use rustls::pki_types::PrivatePkcs8KeyDer;
    use rustls::RootCertStore;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;
    use uuid::Uuid;

    const NODE_A: Uuid = Uuid::from_u128(0xa1);
    const NODE_B: Uuid = Uuid::from_u128(0xb2);

    /// Review of #998: the request-id form of bootstrap and membership
    /// changes (kind 33) is a write, so a plaintext caller sending it gets
    /// the anonymous-write warning the legacy kinds get.
    #[test]
    fn every_change_frame_is_a_write_and_reads_are_not() {
        for kind in [
            KIND_ADMIN_PROPOSE_REQ,
            KIND_ADMIN_INIT_REQ,
            KIND_ADMIN_ADD_LEARNER_REQ,
            KIND_ADMIN_CHANGE_MEMBERSHIP_REQ,
            KIND_ADMIN_CLUSTER_CHANGE_REQ,
            KIND_ADMIN_BACKUP_REQ,
        ] {
            assert!(is_write(kind), "kind {kind} changes the cluster, or a disk");
        }
        for kind in [
            KIND_ADMIN_STATUS_REQ,
            KIND_ADMIN_READ_RANGE_LEASE_REQ,
            crate::transport::wire::KIND_ADMIN_READ_AUDIT_TAIL_REQ,
        ] {
            assert!(!is_write(kind), "kind {kind} is a read");
        }
    }

    /// Counts what actually reached the backend.
    ///
    /// The point of the live tests below is not that a refused client sees an
    /// error — an error could equally come from a handler that ran and then
    /// failed. It is that the handler is never entered at all, which is the
    /// difference between a gate and a warning.
    /// The refusal a metadata node that predates the replica-set read sends
    /// for it (#553), pinned to the bytes released servers emit: their
    /// dispatcher answers an unknown request kind with this Display, and a
    /// client that stopped recognizing it would read an older tier as an
    /// error and leave every range unleadable mid-upgrade.
    #[test]
    fn an_older_servers_refusal_of_the_replica_set_read_is_recognized() {
        assert!(predates_cluster_versions_read(&TransportError::Protocol(
            "unexpected response kind 29".to_owned()
        )));
        assert!(!predates_cluster_versions_read(&TransportError::Protocol(
            "unexpected response kind 27".to_owned()
        )));
        assert_eq!(predates_replica_set_read(), "unexpected response kind 27");
    }

    /// The refusal a metadata node that predates the audit-tail read sends
    /// for it (#706), pinned to the text released servers emit for an
    /// unknown request kind, so `vtopctl meta audit-tail` can say the tier
    /// is older instead of printing a bare protocol error.
    #[test]
    fn an_older_servers_refusal_of_the_audit_tail_read_is_recognized() {
        assert!(predates_audit_tail_read(&TransportError::Protocol(
            "unexpected response kind 34".to_owned()
        )));
        assert!(!predates_audit_tail_read(&TransportError::Protocol(
            "unexpected response kind 29".to_owned()
        )));
        assert!(!predates_audit_tail_read(&TransportError::Unauthorized(
            "unexpected response kind 34".to_owned()
        )));
    }

    /// #706: the tail names operators and the addresses they came from, so
    /// it is read with an operator certificate only. A node's certificate
    /// and a named non-operator are refused before the handler is entered,
    /// and each refusal leaves a record of who asked; a configured operator
    /// reads it, which leaves none.
    #[tokio::test]
    async fn the_audit_tail_is_read_by_operators_only() {
        let recording = crate::audit::Recording::installed();
        let refusals = || {
            let mut all = recording.all();
            all.retain(|r| r.params == [("command", "ReadAuditTail".to_owned())]);
            all
        };
        let (node, name) = (NODE_A.to_string(), "ops-mallory".to_owned());
        for (nth, (refused, identity)) in [
            (node, AdminIdentity::Node(NODE_A)),
            (name.clone(), AdminIdentity::Named(name)),
        ]
        .into_iter()
        .enumerate()
        {
            let (client, handler, task) = live_endpoint(
                AdminAuthorizer::with_operators(["ops-alice".to_owned()]),
                &refused,
            )
            .await;
            let message = client
                .read_audit_tail(0, 256)
                .await
                .unwrap_err()
                .to_string();
            assert!(message.contains("unauthorized"), "{refused}: {message}");
            assert_eq!(handler.tail_reads.load(Ordering::SeqCst), 0, "{refused}");
            let records = refusals();
            assert_eq!(records.len(), nth + 1, "one for each: {records:?}");
            let record = &records[nth];
            assert_eq!(record.actor, crate::audit::AuditActor::Caller(identity));
            assert_eq!(record.outcome, crate::audit::AuditOutcome::Refused);
            assert_eq!(record.stage, crate::audit::AuditStage::Edge);
            let reason = record.reason.as_deref().unwrap_or_default();
            assert!(reason.contains("nothing was read"), "{reason}");
            // An ordinary read on the same connection is still served.
            client.status().await.unwrap();
            task.abort();
        }

        let (client, handler, task) = live_endpoint(
            AdminAuthorizer::with_operators(["ops-alice".to_owned()]),
            "ops-alice",
        )
        .await;
        let read = client.read_audit_tail(7, 256).await.unwrap();
        assert_eq!(
            read.read_at_applied_index, 7,
            "the request reached the handler"
        );
        assert_eq!(handler.tail_reads.load(Ordering::SeqCst), 1);
        assert_eq!(refusals().len(), 2, "a read that is served leaves none");
        task.abort();
    }

    /// #706: like the cluster-versions read, an audit-tail read moves past a
    /// node that predates it to one that serves it, and reports the tier as
    /// older only when every node refuses.
    #[tokio::test]
    async fn an_audit_tail_read_walks_past_a_node_that_predates_it() {
        let predating = answering(VtpmFrame {
            kind: KIND_ADMIN_ERROR,
            payload: AdminError {
                message: TransportError::UnexpectedKind(
                    crate::transport::wire::KIND_ADMIN_READ_AUDIT_TAIL_REQ,
                )
                .to_string(),
                not_leader: None,
            }
            .encode()
            .unwrap(),
        })
        .await;
        let current = answering(VtpmFrame {
            kind: crate::transport::wire::KIND_ADMIN_READ_AUDIT_TAIL_RESP,
            payload: crate::transport::wire::AdminReadAuditTailResponse {
                feature_level: 9,
                served_by: 2,
                held: 0,
                oldest_index: None,
                truncated: false,
                read_at_applied_index: 3,
                entries: Vec::new(),
            }
            .encode()
            .unwrap(),
        })
        .await;

        let client = candidates(&[(1, predating), (2, current)]);
        let read = client.read_audit_tail(0, 256).await.unwrap();
        assert_eq!(read.served_by, 2);

        let only_old = candidates(&[(1, predating)]);
        let error = only_old.read_audit_tail(0, 256).await.unwrap_err();
        assert!(predates_audit_tail_read(&error), "{error}");
    }

    /// As the audit-tail read does, the read of replica positions moves past a
    /// node that predates it, and says that the tier is older only when every
    /// node refuses.
    #[tokio::test]
    async fn a_replica_positions_read_walks_past_a_node_that_predates_it() {
        // Released servers answer an unknown request kind with this text.
        let refusal = "unexpected response kind 38";
        assert!(predates_replica_positions_read(&TransportError::Protocol(
            refusal.to_owned()
        )));
        let predating = answering(VtpmFrame {
            kind: KIND_ADMIN_ERROR,
            payload: AdminError {
                message: refusal.to_owned(),
                not_leader: None,
            }
            .encode()
            .unwrap(),
        })
        .await;
        let current = answering(VtpmFrame {
            kind: KIND_ADMIN_READ_RANGE_REPLICA_POSITIONS_RESP,
            payload: AdminReadRangeReplicaPositionsResponse {
                range_found: true,
                feature_level: 11,
                positions: None,
                read_at_applied_index: 3,
            }
            .encode()
            .unwrap(),
        })
        .await;
        let (topic, range) = (Uuid::from_u128(1), Uuid::from_u128(2));

        let client = candidates(&[(1, predating), (2, current)]);
        let read = client
            .read_range_replica_positions(topic, range)
            .await
            .unwrap();
        assert!(read.range_found && read.positions.is_none());

        let only_old = candidates(&[(1, predating)]);
        let error = only_old
            .read_range_replica_positions(topic, range)
            .await
            .unwrap_err();
        assert!(predates_replica_positions_read(&error), "{error}");
        assert!(!predates_audit_tail_read(&error), "{error}");
    }

    /// Followers are upgraded first, as the documentation says, and they name a leader
    /// that predates the read. So there are no positions, and a data node that is
    /// upgraded too has to hear just that, or it is not promoted until the last
    /// metadata node is upgraded. It is known while a third one is down, and not while
    /// the one that was the leader cannot show that it still is.
    #[tokio::test]
    async fn a_leader_that_predates_a_read_speaks_for_the_tier() {
        let follower = answering(VtpmFrame {
            kind: KIND_ADMIN_ERROR,
            payload: AdminError {
                message: "not the metadata leader".to_owned(),
                not_leader: Some(NotLeaderHint {
                    leader: Some(MetaNodeId(1)),
                }),
            }
            .encode()
            .unwrap(),
        })
        .await;
        let leading = older_node("Leader", Some(1), true).await;
        let cut_off = older_node("Leader", Some(1), false).await;
        let down = {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            listener.local_addr().unwrap()
        };
        let (topic, range) = (Uuid::from_u128(1), Uuid::from_u128(2));
        for (case, members, is_known) in [
            (
                "a follower names it",
                vec![(1, leading), (2, follower)],
                true,
            ),
            (
                "the follower is asked first",
                vec![(2, follower), (1, leading)],
                true,
            ),
            (
                "and the third is down",
                vec![(1, leading), (2, follower), (3, down)],
                true,
            ),
            ("it leads no more", vec![(1, cut_off), (2, follower)], false),
            (
                "only followers predate it, and the leader is down",
                vec![(2, cut_off), (3, cut_off), (1, down)],
                false,
            ),
        ] {
            let client = candidates(&members);
            let positions = client.read_range_replica_positions(topic, range).await;
            let error = positions.expect_err(case);
            assert_eq!(
                predates_replica_positions_read(&error),
                is_known,
                "{case}: {error}"
            );
            let client = candidates(&members);
            let error = client.read_cluster_versions(false).await.expect_err(case);
            assert_eq!(
                predates_cluster_versions_read(&error),
                is_known,
                "{case}: {error}"
            );
            let client = candidates(&members);
            let error = client.backup(Uuid::from_u128(3)).await.expect_err(case);
            assert_eq!(predates_backup_request(&error), is_known, "{case}: {error}");
        }
    }

    /// A backup holds every name in the metadata and takes room on a voter's
    /// disk. Nobody but an operator gets one, and each answer but a redirect
    /// leaves a record with the request id of the client.
    #[tokio::test]
    async fn a_backup_is_for_operators_and_every_outcome_is_recorded() {
        use crate::audit::{AuditAction, AuditOutcome};
        let recording = crate::audit::Recording::installed();
        let ask = |client: AdminClient, nth: u128| async move {
            let id = Uuid::from_u128(0xbacc_0000 + nth);
            (client.backup(id).await, id)
        };
        let record_of = |id: Uuid| {
            let mut records = recording.for_request(id);
            assert!(records.len() < 2, "{records:?}");
            records.pop()
        };
        for (nth, name) in [(1, NODE_A.to_string()), (2, "ops-mallory".to_owned())] {
            let (client, handler, task) = live_endpoint(
                AdminAuthorizer::with_operators(["ops-alice".to_owned()]),
                &name,
            )
            .await;
            let (answer, id) = ask(client, nth).await;
            let message = answer.unwrap_err().to_string();
            assert!(message.contains("unauthorized"), "{name}: {message}");
            assert_eq!(handler.backups.load(Ordering::SeqCst), 0, "{name}");
            let record = record_of(id).unwrap();
            assert_eq!(record.action, AuditAction::ClusterBackup);
            assert_eq!(record.outcome, AuditOutcome::Refused);
            let reason = record.reason.unwrap();
            assert!(reason.contains("no backup was written"), "{reason}");
            task.abort();
        }

        let (client, handler, task) = live_endpoint(
            AdminAuthorizer::with_operators(["ops-alice".to_owned()]),
            "ops-alice",
        )
        .await;
        let id = |nth: u128| Uuid::from_u128(0xbacc_0000 + nth);
        assert_eq!(client.backup(id(3)).await.unwrap(), a_backup());
        let record = record_of(id(3)).unwrap();
        assert_eq!(record.outcome, AuditOutcome::Success);
        assert_eq!(
            record.params,
            [
                ("node_id", "2".to_owned()),
                ("file", "/b/x.vmsnap".to_owned()),
                ("state_index", "9".to_owned()),
                ("state_term", "3".to_owned()),
                ("bytes", "900".to_owned()),
            ]
        );
        assert_eq!(record.log_index, None, "a backup commits no entry");

        let refused = client.backup(id(4)).await.unwrap_err().to_string();
        assert!(refused.contains("the directory is full"), "{refused}");
        let record = record_of(id(4)).unwrap();
        assert_eq!(record.outcome, AuditOutcome::Refused);
        assert!(record.params.is_empty(), "{record:?}");

        let unsure = client.backup(id(6)).await.unwrap_err().to_string();
        assert!(unsure.contains("may be there all the same"), "{unsure}");
        let record = record_of(id(6)).unwrap();
        assert_eq!(record.outcome, AuditOutcome::Failure);
        let reason = record.reason.unwrap();
        assert!(
            reason.contains("/b/x.vmsnap may be there all the same"),
            "{reason}"
        );

        let redirected = client.backup(id(5)).await.unwrap_err();
        assert!(
            matches!(redirected, TransportError::NotLeader { .. }),
            "{redirected}"
        );
        assert_eq!(record_of(id(5)), None, "the leader writes the record");
        assert_eq!(handler.backups.load(Ordering::SeqCst), 4);
        task.abort();
    }

    /// Every node refuses a kind it does not know before it looks at who leads.
    /// So a node of an older release does not stand in the way of the leader,
    /// which gets all the time a large state needs.
    #[tokio::test]
    async fn a_backup_walks_past_a_node_that_predates_it_and_waits() {
        struct Slow;
        #[async_trait]
        impl AdminHandler for Slow {
            async fn status(&self) -> TransportResult<AdminStatusResponse> {
                Ok(stub_status(MetaNodeId(2)))
            }
            async fn propose(&self, _: MetadataCommand) -> TransportResult<AdminProposeResponse> {
                unreachable!()
            }
            async fn init(&self, _: Vec<u64>) -> TransportResult<AdminMembershipResponse> {
                unreachable!()
            }
            async fn add_learner(&self, _: u64) -> TransportResult<AdminMembershipResponse> {
                unreachable!()
            }
            async fn change_membership(
                &self,
                _: Vec<u64>,
                _: bool,
            ) -> TransportResult<AdminMembershipResponse> {
                unreachable!()
            }
            async fn read_range_lease(
                &self,
                _: AdminReadRangeLeaseRequest,
            ) -> TransportResult<AdminReadRangeLeaseResponse> {
                unreachable!()
            }
            async fn read_segment_placement(
                &self,
                _: AdminReadSegmentPlacementRequest,
            ) -> TransportResult<AdminReadSegmentPlacementResponse> {
                unreachable!()
            }
            async fn backup(&self) -> TransportResult<AdminBackupResponse> {
                tokio::time::sleep(SIDE_QUESTION_TIMEOUT + Duration::from_secs(1)).await;
                Ok(a_backup())
            }
        }
        let predating = answering(admin_error("unexpected response kind 36".to_owned())).await;
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let current = listener.local_addr().unwrap();
        let server = AdminServer::plaintext(Arc::new(Slow), AdminAuthorizer::permissive()).unwrap();
        let serving = tokio::spawn(server.serve(listener));

        let client = candidates(&[(1, predating), (2, current)]);
        let written = client.backup(Uuid::from_u128(1)).await.unwrap();
        assert_eq!(written, a_backup());

        let only_old = candidates(&[(1, predating)]);
        let error = only_old.backup(Uuid::from_u128(2)).await.unwrap_err();
        assert!(predates_backup_request(&error), "{error}");
        assert!(!predates_audit_tail_read(&error), "{error}");
        serving.abort();
    }

    /// The client cannot know whether the file is there, and says where to look.
    #[tokio::test]
    async fn a_backup_whose_connection_breaks_may_have_been_written() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let asked = Arc::new(AtomicUsize::new(0));
        let counted = Arc::clone(&asked);
        tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                if read_frame(&mut stream).await.is_ok() {
                    counted.fetch_add(1, Ordering::SeqCst);
                }
            }
        });
        // Also when a node that predates the request was asked before it.
        let predating = answering(admin_error("unexpected response kind 36".to_owned())).await;
        for (nth, members) in [
            vec![(1, addr), (2, addr)],
            vec![(3, predating), (1, addr), (2, addr)],
        ]
        .into_iter()
        .enumerate()
        {
            let client = candidates(&members);
            let error = client.backup(Uuid::from_u128(3)).await.unwrap_err();
            assert!(
                error.to_string().contains("Look in the backup_dir"),
                "{members:?}: {error}"
            );
            assert_eq!(asked.load(Ordering::SeqCst), nth + 1, "{members:?}: once");
        }
    }

    /// A job that asks every day does not hang for ever.
    #[tokio::test]
    async fn a_backup_that_is_never_answered_ends_the_wait() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let mut silent = Vec::new();
            while let Ok((mut stream, _)) = listener.accept().await {
                let _ = read_frame(&mut stream).await;
                silent.push(stream);
            }
        });
        let client = candidates(&[(1, addr)]);
        let waited = client.backup_within(Duration::from_millis(200), Uuid::from_u128(4));
        let error = tokio::time::timeout(Duration::from_secs(20), waited)
            .await
            .expect("the wait has an end")
            .unwrap_err();
        assert!(
            error.to_string().contains("It may have been written"),
            "{error}"
        );
    }

    /// Every request that cannot be decoded, and a frame that cannot be read, is
    /// said, because no audit record says it. What a healthy cluster has is not:
    /// a client that goes away, a request that ran, a kind of a newer release.
    #[tokio::test]
    async fn what_the_admin_endpoint_cannot_read_is_said() {
        use tokio::io::AsyncWriteExt;
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = AdminServer::plaintext(
            Arc::new(CountingHandler::default()) as Arc<dyn AdminHandler>,
            AdminAuthorizer::permissive(),
        )
        .expect("a permissive plaintext endpoint is allowed");
        let limit = server.connection_limit();
        let task = tokio::spawn(server.serve(listener));

        let mut stream = TcpStream::connect(addr).await.unwrap();
        for kind in [
            KIND_ADMIN_STATUS_REQ,
            KIND_ADMIN_PROPOSE_REQ,
            KIND_ADMIN_INIT_REQ,
            KIND_ADMIN_ADD_LEARNER_REQ,
            KIND_ADMIN_CHANGE_MEMBERSHIP_REQ,
            KIND_ADMIN_READ_RANGE_LEASE_REQ,
            KIND_ADMIN_READ_SEGMENT_PLACEMENT_REQ,
            KIND_ADMIN_READ_RANGE_TRANSITIONS_REQ,
            KIND_ADMIN_READ_GROUP_CURSOR_REQ,
            KIND_ADMIN_READ_RANGE_REPLICA_SET_REQ,
            crate::transport::wire::KIND_ADMIN_READ_CLUSTER_VERSIONS_REQ,
            KIND_ADMIN_READ_PROMOTION_ATTESTATION_REQ,
            KIND_ADMIN_CLUSTER_CHANGE_REQ,
            crate::transport::wire::KIND_ADMIN_READ_AUDIT_TAIL_REQ,
            KIND_ADMIN_READ_RANGE_REPLICA_POSITIONS_REQ,
        ] {
            let payload = vec![0xff; 65];
            write_frame(&mut stream, &VtpmFrame { kind, payload })
                .await
                .unwrap();
            let answer = read_frame(&mut stream).await.unwrap();
            assert_eq!(answer.kind, KIND_ADMIN_ERROR, "kind {kind}");
            let said = UNREAD.take();
            assert_eq!(said.len(), 1, "kind {kind}: {said:?}");
            assert!(said[0].contains("a request from 127.0.0.1,"), "{said:?}");
        }

        for (kind, payload) in [
            (KIND_ADMIN_STATUS_REQ, AdminStatusRequest.encode()),
            (
                KIND_ADMIN_PROPOSE_REQ,
                AdminProposeRequest {
                    command: acquire(NODE_A),
                }
                .encode()
                .unwrap(),
            ),
            (9999, Vec::new()),
        ] {
            write_frame(&mut stream, &VtpmFrame { kind, payload })
                .await
                .unwrap();
            read_frame(&mut stream).await.unwrap();
        }
        let mut frame = Vec::new();
        let status = VtpmFrame {
            kind: KIND_ADMIN_STATUS_REQ,
            payload: AdminStatusRequest.encode(),
        };
        write_frame(&mut frame, &status).await.unwrap();
        // The client goes away in the middle of a frame.
        stream.write_all(&frame[..frame.len() - 1]).await.unwrap();
        drop(stream);
        crate::transport::limit::probe::eventually("it is closed", || limit.open() == 0).await;
        assert!(UNREAD.take().is_empty());

        *frame.last_mut().unwrap() ^= 1;
        let mut stream = TcpStream::connect(addr).await.unwrap();
        stream.write_all(&frame).await.unwrap();
        assert!(read_frame(&mut stream).await.is_err());
        let said = UNREAD.take();
        assert_eq!(said.len(), 1, "{said:?}");
        task.abort();
    }

    #[tokio::test]
    async fn a_certificate_without_a_common_name_is_said() {
        let key = KeyPair::generate().unwrap();
        let mut params = CertificateParams::new(vec!["localhost".to_owned()]).unwrap();
        params.distinguished_name = DistinguishedName::new();
        params
            .distinguished_name
            .push(DnType::OrganizationName, "vtop");
        let mut pki = SharedPki::new();
        pki.client_leaf = params.self_signed(&key).unwrap().der().clone();
        pki.client_key = key.serialize_der();
        let (addr, task) = live_handler(&pki, Arc::new(CountingHandler::default())).await;
        let connector =
            crate::transport::tls::build_client_connector(pki.client_material()).unwrap();
        assert!(raw_status(&connector, addr).await.is_err());
        let said = UNREAD.take();
        assert!(
            said.len() == 1 && said[0].contains("no Common Name"),
            "{said:?}"
        );
        task.abort();
    }

    /// A node that is not upgraded yet gets commands it does not know: that is
    /// said as what it is, not as a foreign client.
    #[test]
    fn a_request_of_a_newer_release_is_said_to_be_expected() {
        let peer = "192.0.2.7".parse().unwrap();
        for (error, newer) in [
            (
                TransportError::BadVersion(crate::transport::wire::VTPM_VERSION + 1),
                true,
            ),
            (TransportError::BadVersion(0), false),
            (TransportError::ChecksumMismatch, false),
        ] {
            warn_unread(peer, &error);
            let said = UNREAD.take().remove(0);
            assert!(said.contains(&error.to_string()), "{said}");
            assert_eq!(said.contains("of a newer release"), newer, "{said}");
            assert_eq!(said.contains("find what at 192.0.2.7"), !newer, "{said}");
        }
    }

    /// #732 (M6): the admin plane serves at most `max_admin_connections`;
    /// the connection over the cap is closed at accept and counted.
    #[tokio::test]
    async fn an_admin_connection_over_the_cap_is_closed_and_counted() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = AdminServer::plaintext(
            Arc::new(CountingHandler::default()) as Arc<dyn AdminHandler>,
            AdminAuthorizer::permissive(),
        )
        .expect("a permissive plaintext endpoint is allowed")
        .with_max_connections(1);
        let limit = server.connection_limit();
        assert_eq!(limit.label(), "meta_admin");
        let task = tokio::spawn(server.serve(listener));
        crate::transport::limit::probe::the_second_of_a_cap_of_one_is_closed(addr, &limit).await;
        task.abort();
    }

    /// A node that stops answers the requests it has begun, because only it can
    /// record who asked, and takes no new one, on an open connection either.
    #[tokio::test]
    async fn a_stop_waits_for_the_requests_that_have_begun_and_takes_no_new_one() {
        let hold = Arc::new(Semaphore::new(0));
        let handler = Arc::new(CountingHandler {
            hold: Some(Arc::clone(&hold)),
            ..CountingHandler::default()
        });
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = AdminServer::plaintext(
            Arc::clone(&handler) as Arc<dyn AdminHandler>,
            AdminAuthorizer::permissive(),
        )
        .expect("a permissive plaintext endpoint is allowed");
        let requests = server.requests();
        let task = tokio::spawn(server.serve(listener));

        let status = VtpmFrame {
            kind: KIND_ADMIN_STATUS_REQ,
            payload: AdminStatusRequest.encode(),
        };
        let mut open = TcpStream::connect(addr).await.unwrap();
        write_frame(&mut open, &status).await.unwrap();
        read_frame(&mut open).await.expect("it serves");

        let asked = tokio::spawn(async move {
            let command = acquire(NODE_A);
            let request = VtpmFrame {
                kind: KIND_ADMIN_PROPOSE_REQ,
                payload: AdminProposeRequest { command }.encode().unwrap(),
            };
            let mut stream = TcpStream::connect(addr).await.unwrap();
            write_frame(&mut stream, &request).await.unwrap();
            read_frame(&mut stream).await
        });
        crate::transport::limit::probe::eventually("the proposal has begun", || {
            handler.proposals.load(Ordering::SeqCst) == 1
        })
        .await;

        let stopping = {
            let requests = requests.clone();
            tokio::spawn(async move { requests.finish(Duration::from_secs(60)).await })
        };
        crate::transport::limit::probe::eventually("no new request begins", || {
            requests.begin().is_none()
        })
        .await;
        write_frame(&mut open, &status).await.unwrap();
        assert!(
            read_frame(&mut open).await.is_err(),
            "a new request is not answered"
        );
        assert!(!stopping.is_finished(), "one request is still worked on");

        hold.add_permits(1);
        let answer = asked.await.unwrap().expect("the request is answered");
        assert_eq!(answer.kind, KIND_ADMIN_ERROR, "with the handler's answer");
        assert_eq!(stopping.await.unwrap(), Ok(()));
        task.abort();
    }

    /// And a request that takes too long does not keep the node from ending.
    #[tokio::test]
    async fn a_stop_does_not_wait_for_a_request_without_an_end() {
        let requests = AdminRequests::new();
        assert!(requests.begin().is_some(), "done at once");
        let _worked_on = requests.begin().unwrap();
        assert_eq!(requests.finish(Duration::from_millis(20)).await, Err(1));
        assert!(requests.begin().is_none());
    }

    /// Review of #732: a connection that sends nothing loses its slot at
    /// the handshake deadline, so silent sockets cannot lock the plane out.
    #[tokio::test]
    async fn a_silent_admin_connection_is_closed_at_the_handshake_deadline() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = AdminServer::plaintext(
            Arc::new(CountingHandler::default()) as Arc<dyn AdminHandler>,
            AdminAuthorizer::permissive(),
        )
        .expect("a permissive plaintext endpoint is allowed")
        .with_max_connections(1)
        .with_handshake_deadline(Duration::from_millis(200));
        let limit = server.connection_limit();
        let task = tokio::spawn(server.serve(listener));
        crate::transport::limit::probe::a_silent_connection_loses_its_slot_at_the_deadline(
            addr, &limit,
        )
        .await;
        task.abort();
    }

    #[tokio::test]
    async fn an_idle_admin_connection_gives_its_slot_back() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = AdminServer::plaintext(
            Arc::new(CountingHandler::default()) as Arc<dyn AdminHandler>,
            AdminAuthorizer::permissive(),
        )
        .expect("a permissive plaintext endpoint is allowed")
        .with_idle_limit(Duration::from_secs(1))
        .with_max_connections(1);
        let limit = server.connection_limit();
        let task = tokio::spawn(server.serve(listener));
        let request = VtpmFrame {
            kind: KIND_ADMIN_STATUS_REQ,
            payload: AdminStatusRequest.encode(),
        };
        crate::transport::limit::probe::an_idle_connection_loses_its_slot(addr, &limit, &request)
            .await;
        task.abort();
    }

    #[tokio::test]
    async fn an_admin_client_that_takes_no_answer_loses_its_slot() {
        let listener = crate::transport::limit::probe::small_buffer_listener();
        let addr = listener.local_addr().unwrap();
        let server = AdminServer::plaintext(
            Arc::new(CountingHandler::default()) as Arc<dyn AdminHandler>,
            AdminAuthorizer::permissive(),
        )
        .expect("a permissive plaintext endpoint is allowed")
        .with_idle_limit(Duration::from_secs(1))
        .with_max_connections(1);
        let limit = server.connection_limit();
        let task = tokio::spawn(server.serve(listener));
        let request = VtpmFrame {
            kind: KIND_ADMIN_STATUS_REQ,
            payload: AdminStatusRequest.encode(),
        };
        crate::transport::limit::probe::a_client_that_takes_no_answer_loses_its_slot(
            addr, &limit, &request,
        )
        .await;
        task.abort();
    }

    #[derive(Default)]
    struct CountingHandler {
        proposals: AtomicUsize,
        membership_changes: AtomicUsize,
        tail_reads: AtomicUsize,
        backups: AtomicUsize,
        /// A proposal is answered once this has a permit.
        hold: Option<Arc<Semaphore>>,
    }

    #[async_trait]
    impl AdminHandler for CountingHandler {
        async fn status(&self) -> TransportResult<AdminStatusResponse> {
            Ok(stub_status(MetaNodeId(1)))
        }

        async fn read_range_transitions(
            &self,
            _request: AdminReadRangeTransitionsRequest,
        ) -> TransportResult<AdminReadRangeTransitionsResponse> {
            Ok(AdminReadRangeTransitionsResponse {
                found: false,
                transitions: Vec::new(),
                read_at_applied_index: 0,
            })
        }

        async fn read_segment_placement(
            &self,
            _request: AdminReadSegmentPlacementRequest,
        ) -> TransportResult<AdminReadSegmentPlacementResponse> {
            Ok(AdminReadSegmentPlacementResponse {
                found: false,
                generation: 0,
                declared_replication_factor: 0,
                replica_nodes: Vec::new(),
                rebalance_intent: None,
                segment: None,
                proposal: None,
                read_at_applied_index: 0,
            })
        }

        async fn propose(
            &self,
            _command: MetadataCommand,
        ) -> TransportResult<AdminProposeResponse> {
            self.proposals.fetch_add(1, Ordering::SeqCst);
            if let Some(hold) = &self.hold {
                let _ = hold.acquire().await;
            }
            // The backend is irrelevant here; refuse so a test can never mistake
            // "the handler ran" for "the request succeeded".
            Err(TransportError::Protocol("handler reached".to_owned()))
        }

        async fn init(&self, _members: Vec<u64>) -> TransportResult<AdminMembershipResponse> {
            self.membership_changes.fetch_add(1, Ordering::SeqCst);
            Err(TransportError::Protocol("handler reached".to_owned()))
        }

        async fn add_learner(&self, _node_id: u64) -> TransportResult<AdminMembershipResponse> {
            self.membership_changes.fetch_add(1, Ordering::SeqCst);
            Err(TransportError::Protocol("handler reached".to_owned()))
        }

        async fn change_membership(
            &self,
            _voters: Vec<u64>,
            _retain: bool,
        ) -> TransportResult<AdminMembershipResponse> {
            self.membership_changes.fetch_add(1, Ordering::SeqCst);
            Err(TransportError::Protocol("handler reached".to_owned()))
        }

        async fn read_range_lease(
            &self,
            _request: AdminReadRangeLeaseRequest,
        ) -> TransportResult<AdminReadRangeLeaseResponse> {
            Ok(AdminReadRangeLeaseResponse {
                found: false,
                range_generation: 0,
                fencing_epoch: 0,
                lease: None,
                read_at_applied_index: 0,
            })
        }

        async fn read_audit_tail(
            &self,
            request: crate::transport::wire::AdminReadAuditTailRequest,
        ) -> TransportResult<crate::transport::wire::AdminReadAuditTailResponse> {
            self.tail_reads.fetch_add(1, Ordering::SeqCst);
            Ok(crate::transport::wire::AdminReadAuditTailResponse {
                feature_level: 8,
                served_by: 1,
                held: 0,
                oldest_index: None,
                truncated: false,
                read_at_applied_index: request.after_index,
                entries: Vec::new(),
            })
        }

        /// The first one is written, the second one refused, of the third one the
        /// node is not sure, and the fourth one is another node's to write.
        async fn backup(&self) -> TransportResult<AdminBackupResponse> {
            match self.backups.fetch_add(1, Ordering::SeqCst) {
                0 => Ok(a_backup()),
                1 => Err(TransportError::Refused("the directory is full".to_owned())),
                2 => Err(TransportError::Protocol(
                    "/b/x.vmsnap may be there all the same".to_owned(),
                )),
                _ => Err(TransportError::NotLeader {
                    message: "not the metadata leader".to_owned(),
                    leader: None,
                }),
            }
        }
    }

    fn a_backup() -> AdminBackupResponse {
        AdminBackupResponse {
            node_id: MetaNodeId(2),
            path: "/b/x.vmsnap".to_owned(),
            last_index: 9,
            last_term: 3,
            feature_level: 11,
            ranges: 1,
            bytes: 900,
            blake3: [1; 32],
            taken_at_ms: 0,
            held: 1,
            unfinished: 0,
            max_files: 16,
        }
    }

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

    fn acquire(holder: Uuid) -> MetadataCommand {
        MetadataCommand::AcquireRangeLease {
            env: CommandEnvelope {
                request_id: Uuid::from_u128(1),
                issued_at_ms: 0,
            },
            topic_uuid: Uuid::from_u128(7),
            range_uuid: Uuid::from_u128(8),
            holder_node_uuid: holder,
            expected_range_generation: 0,
            lease_duration_ms: 5_000,
        }
    }

    /// The admin plane over a bare TCP socket: no certificates anywhere (#294).
    ///
    /// This is the first plane made optional, and the one an operator meets
    /// first through `vtopctl`. Until now the engine could not be started at
    /// all without minting a PKI, which is a real barrier for local
    /// development, CI, and evaluation — and encrypting a loopback socket buys
    /// nothing.
    ///
    /// The assertion is a real REQUEST AND RESPONSE, not a successful connect.
    /// A handshake-free socket that then failed to frame would look like
    /// success to anything weaker.
    #[tokio::test]
    async fn the_admin_plane_serves_a_request_over_plaintext() {
        let handler = Arc::new(CountingHandler::default());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = AdminServer::plaintext(
            Arc::clone(&handler) as Arc<dyn AdminHandler>,
            AdminAuthorizer::permissive(),
        )
        .expect("a permissive plaintext endpoint is allowed");
        let task = tokio::spawn(async move {
            let _ = server.serve(listener).await;
        });
        tokio::time::sleep(Duration::from_millis(20)).await;

        // NO TLS MATERIAL on the client either. Requiring a certificate to talk
        // to an endpoint that never asks for one would leave plaintext needing
        // a PKI anyway, which is the whole thing being removed.
        let client = AdminClient::plaintext(vec![AdminCandidate {
            node_id: Some(MetaNodeId(1)),
            endpoint: addr,
            host: None,
            server_name: String::new(),
            plaintext: true,
        }])
        .unwrap();

        let status = client
            .status()
            .await
            .expect("a plaintext admin endpoint must answer a status request");
        assert_eq!(status.node_id, MetaNodeId(1));

        // A write too, so this covers the propose path and not only the read
        // one — they take different routes through dispatch.
        client.propose(acquire(NODE_A)).await.unwrap_err();
        assert_eq!(handler.proposals.load(Ordering::SeqCst), 1);

        task.abort();
    }

    /// A metadata node that predates the replica-set read (#553): it refuses
    /// kind 27 the way a released server does, and answers status as
    /// `server_state` with `current_leader`.
    async fn older_node(
        server_state: &'static str,
        current_leader: Option<u64>,
        quorum: bool,
    ) -> SocketAddr {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                tokio::spawn(async move {
                    while let Ok(request) = read_frame(&mut stream).await {
                        let reply = if request.kind == KIND_ADMIN_READ_RANGE_LEASE_REQ && quorum {
                            VtpmFrame {
                                kind: KIND_ADMIN_READ_RANGE_LEASE_RESP,
                                payload: AdminReadRangeLeaseResponse {
                                    found: false,
                                    range_generation: 0,
                                    fencing_epoch: 0,
                                    lease: None,
                                    read_at_applied_index: 1,
                                }
                                .encode(),
                            }
                        } else if request.kind == KIND_ADMIN_READ_RANGE_LEASE_REQ {
                            // Cut off from its quorum: a linearizable read
                            // cannot complete.
                            VtpmFrame {
                                kind: KIND_ADMIN_ERROR,
                                payload: AdminError {
                                    message: "has to forward request to leader".to_owned(),
                                    not_leader: None,
                                }
                                .encode()
                                .unwrap(),
                            }
                        } else if request.kind == KIND_ADMIN_STATUS_REQ {
                            let mut status = stub_status(MetaNodeId(9));
                            status.server_state = server_state.to_owned();
                            status.current_leader = current_leader.map(MetaNodeId);
                            VtpmFrame {
                                kind: KIND_ADMIN_STATUS_RESP,
                                payload: status.encode().unwrap(),
                            }
                        } else {
                            VtpmFrame {
                                kind: KIND_ADMIN_ERROR,
                                payload: AdminError {
                                    message: TransportError::UnexpectedKind(request.kind)
                                        .to_string(),
                                    not_leader: None,
                                }
                                .encode()
                                .unwrap(),
                            }
                        };
                        if write_frame(&mut stream, &reply).await.is_err() {
                            return;
                        }
                    }
                });
            }
        });
        addr
    }

    /// #636: the refusals of a report carrying the override's payloads,
    /// pinned to the texts a gate below level 8 and an older codec emit, and
    /// nothing else read as one - in particular not the lineage verdicts'
    /// own refusal, which has a different remedy.
    #[test]
    fn a_refusal_of_the_override_payloads_is_recognized_and_nothing_else_is() {
        let gate = crate::raft::ConsensusError::FeatureNotEnabled {
            needed: crate::command::PROMOTE_UNPROVEN_FEATURE_LEVEL,
            enabled: 6,
        }
        .to_string();
        assert_eq!(
            gate,
            "this command needs metadata feature level 8 and the cluster runs at 6; finish \
             upgrading every metadata voter, then raise the level (vtopctl meta enable-features \
             --level 8)"
        );
        assert!(refuses_promote_unproven(&TransportError::Protocol(gate)));
        assert!(refuses_promote_unproven(&TransportError::Protocol(
            "unknown promotion refusal tag 5".to_owned()
        )));
        assert!(refuses_promote_unproven(&TransportError::Protocol(
            "unknown promotion outcome tag 4".to_owned()
        )));
        for other in [
            TransportError::Protocol(
                crate::raft::ConsensusError::FeatureNotEnabled {
                    needed: crate::command::LINEAGE_VERDICTS_FEATURE_LEVEL,
                    enabled: 5,
                }
                .to_string(),
            ),
            TransportError::Protocol("unknown promotion outcome tag 3".to_owned()),
            TransportError::Protocol("not the metadata leader; no leader is known yet".to_owned()),
            TransportError::Closed,
        ] {
            assert!(!refuses_promote_unproven(&other), "{other}");
        }
    }

    /// #577: the two refusals of a lineage-carrying promotion report, pinned
    /// to the texts the releases that send them emit - a data node that
    /// stopped recognizing either would leave every promotion on that tier
    /// unreportable, and so unserved - and nothing else read as one.
    #[test]
    fn a_refusal_of_lineage_verdicts_is_recognized_and_nothing_else_is() {
        let gate = crate::raft::ConsensusError::FeatureNotEnabled {
            needed: crate::command::LINEAGE_VERDICTS_FEATURE_LEVEL,
            enabled: 5,
        }
        .to_string();
        assert_eq!(
            gate,
            "this command needs metadata feature level 6 and the cluster runs at 5; finish \
             upgrading every metadata voter, then raise the level (vtopctl meta enable-features \
             --level 6)"
        );
        assert!(refuses_lineage_verdicts(&TransportError::Protocol(gate)));
        // v0.6.0's codec, decoding outcome tag 3 inside kind 30: its
        // `CodecError::UnknownTag` Display, `what = "promotion outcome"`.
        assert!(refuses_lineage_verdicts(&TransportError::Protocol(
            "unknown promotion outcome tag 3".to_owned()
        )));

        for other in [
            TransportError::Protocol("not the metadata leader; no leader is known yet".to_owned()),
            TransportError::Protocol(
                crate::raft::ConsensusError::FeatureNotEnabled {
                    needed: 5,
                    enabled: 4,
                }
                .to_string(),
            ),
            TransportError::Protocol("unknown command kind tag 37".to_owned()),
            TransportError::Closed,
            TransportError::UnexpectedKind(99),
        ] {
            assert!(!refuses_lineage_verdicts(&other), "{other}");
        }
    }

    /// #634: a data node upgraded ahead of its metadata tier keeps asking to
    /// report, and recognizes both ways a tier says "not yet" - the gate on
    /// a tier with levels, the codec on one that cannot decode the kind -
    /// and nothing else.
    #[test]
    fn a_refusal_of_a_version_report_is_recognized_and_nothing_else_is() {
        let gate = crate::raft::ConsensusError::FeatureNotEnabled {
            needed: crate::command::NODE_VERSION_REPORTS_FEATURE_LEVEL,
            enabled: 6,
        }
        .to_string();
        assert!(refuses_version_report(&TransportError::Protocol(gate)));
        assert!(refuses_version_report(&TransportError::Protocol(
            "unknown command kind tag 38".to_owned()
        )));
        for other in [
            TransportError::Protocol(
                crate::raft::ConsensusError::FeatureNotEnabled {
                    needed: crate::command::LINEAGE_VERDICTS_FEATURE_LEVEL,
                    enabled: 5,
                }
                .to_string(),
            ),
            TransportError::Protocol("unknown command kind tag 37".to_owned()),
            TransportError::Protocol("record not found".to_owned()),
            TransportError::Closed,
        ] {
            assert!(!refuses_version_report(&other), "{other}");
        }
    }

    /// #577, live: a metadata node that predates verdicts refuses the
    /// report's PROPOSE frame with its codec error, and the client surfaces
    /// exactly what the data node recognizes.
    #[tokio::test]
    async fn an_older_nodes_refusal_of_lineage_verdicts_reaches_the_client_recognizably() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                tokio::spawn(async move {
                    while let Ok(_request) = read_frame(&mut stream).await {
                        let reply = VtpmFrame {
                            kind: KIND_ADMIN_ERROR,
                            payload: AdminError {
                                message: "unknown promotion outcome tag 3".to_owned(),
                                not_leader: None,
                            }
                            .encode()
                            .unwrap(),
                        };
                        if write_frame(&mut stream, &reply).await.is_err() {
                            return;
                        }
                    }
                });
            }
        });
        let client = candidates(&[(1, addr)]);
        let error = client.propose(acquire(NODE_A)).await.unwrap_err();
        assert!(refuses_lineage_verdicts(&error), "{error}");
    }

    /// A current leader with a set recorded, answering kind 27 directly.
    async fn recording_leader() -> SocketAddr {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                tokio::spawn(async move {
                    while let Ok(_request) = read_frame(&mut stream).await {
                        let reply = VtpmFrame {
                            kind: KIND_ADMIN_READ_RANGE_REPLICA_SET_RESP,
                            payload: AdminReadRangeReplicaSetResponse {
                                range_found: true,
                                replica_set: Some(crate::transport::AdminRangeReplicaSetView {
                                    generation: 1,
                                    members: vec![Uuid::from_u128(1), Uuid::from_u128(2)],
                                    recorded_at_epoch: 3,
                                }),
                                read_at_applied_index: 7,
                            }
                            .encode()
                            .unwrap(),
                        };
                        if write_frame(&mut stream, &reply).await.is_err() {
                            return;
                        }
                    }
                });
            }
        });
        addr
    }

    /// A node answering every frame with one fixed reply.
    async fn answering(reply: VtpmFrame) -> SocketAddr {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                let reply = reply.clone();
                tokio::spawn(async move {
                    while let Ok(_request) = read_frame(&mut stream).await {
                        if write_frame(&mut stream, &reply).await.is_err() {
                            return;
                        }
                    }
                });
            }
        });
        addr
    }

    /// #634 review: a node that predates the cluster-versions read refuses
    /// its kind with an ordinary error frame, not a redirect, and the read
    /// used to take that as the answer - so an older learner or stale
    /// endpoint listed first failed the read while the leader could serve
    /// it, and became the preferred endpoint besides. The read now moves
    /// past such a refusal; only when every node refuses is it reported as
    /// predating.
    #[tokio::test]
    async fn a_cluster_versions_read_walks_past_a_node_that_predates_it() {
        let predating = answering(VtpmFrame {
            kind: KIND_ADMIN_ERROR,
            payload: AdminError {
                message: TransportError::UnexpectedKind(
                    crate::transport::wire::KIND_ADMIN_READ_CLUSTER_VERSIONS_REQ,
                )
                .to_string(),
                not_leader: None,
            }
            .encode()
            .unwrap(),
        })
        .await;
        let current = answering(VtpmFrame {
            kind: crate::transport::wire::KIND_ADMIN_READ_CLUSTER_VERSIONS_RESP,
            payload: crate::transport::wire::AdminReadClusterVersionsResponse {
                versions: crate::versions::ClusterVersions {
                    feature_level: 7,
                    nodes: Vec::new(),
                },
                truncated: false,
                read_at_applied_index: 3,
            }
            .encode()
            .unwrap(),
        })
        .await;

        let client = candidates(&[(1, predating), (2, current)]);
        let read = client.read_cluster_versions(false).await.unwrap();
        assert_eq!(read.versions.feature_level, 7);
        // Asked again, it still reaches the node that can answer.
        let again = client.read_cluster_versions(false).await.unwrap();
        assert_eq!(again.read_at_applied_index, 3);

        let only_old = candidates(&[(1, predating)]);
        let error = only_old.read_cluster_versions(false).await.unwrap_err();
        assert!(predates_cluster_versions_read(&error), "{error}");
    }

    /// #706: an older metadata node refuses kind 33 the way its dispatcher
    /// refuses every kind it does not know, and only that text is taken
    /// for "predates the request"; any other refusal is the answer.
    #[test]
    fn an_older_servers_refusal_of_the_cluster_change_request_is_recognized() {
        assert!(predates_cluster_change_request(&TransportError::Protocol(
            "unexpected response kind 33".to_owned()
        )));
        assert!(!predates_cluster_change_request(&TransportError::Protocol(
            "unexpected response kind 29".to_owned()
        )));
        assert!(!predates_cluster_change_request(
            &TransportError::Unauthorized("unexpected response kind 33".to_owned())
        ));
    }

    /// A membership endpoint that answers each request kind as `answer`
    /// says, and keeps the kinds it was sent.
    async fn membership_endpoint(
        answer: fn(u16) -> VtpmFrame,
    ) -> (SocketAddr, Arc<Mutex<Vec<u16>>>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let seen = Arc::new(Mutex::new(Vec::new()));
        let kinds = Arc::clone(&seen);
        tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                let kinds = Arc::clone(&kinds);
                tokio::spawn(async move {
                    while let Ok(request) = read_frame(&mut stream).await {
                        kinds.lock().unwrap().push(request.kind);
                        if write_frame(&mut stream, &answer(request.kind))
                            .await
                            .is_err()
                        {
                            return;
                        }
                    }
                });
            }
        });
        (addr, seen)
    }

    fn admin_error(message: String) -> VtpmFrame {
        VtpmFrame {
            kind: KIND_ADMIN_ERROR,
            payload: AdminError {
                message,
                not_leader: None,
            }
            .encode()
            .unwrap(),
        }
    }

    /// #706: a metadata node that predates kind 33 refuses it before it runs
    /// anything, and the client sends the same operation in its older form,
    /// once, and says the request id did not travel. A node that refuses
    /// the request for any other reason is not asked again.
    #[tokio::test]
    async fn a_membership_request_an_older_node_refuses_goes_again_in_the_older_form() {
        let (older, seen) = membership_endpoint(|kind| {
            if kind == KIND_ADMIN_ADD_LEARNER_REQ {
                VtpmFrame {
                    kind: KIND_ADMIN_MEMBERSHIP_RESP,
                    payload: AdminMembershipResponse {
                        membership: crate::storage::log::MetaMembership::default(),
                    }
                    .encode()
                    .unwrap(),
                }
            } else {
                admin_error(TransportError::UnexpectedKind(kind).to_string())
            }
        })
        .await;
        let sent = candidates(&[(1, older)])
            .cluster_change_or_older(
                Uuid::from_u128(0x706),
                AdminClusterChange::AddLearner(AdminAddLearnerRequest { node_id: 4 }),
            )
            .await;
        assert!(!sent.request_id_carried);
        sent.result.unwrap();
        assert_eq!(
            *seen.lock().unwrap(),
            vec![KIND_ADMIN_CLUSTER_CHANGE_REQ, KIND_ADMIN_ADD_LEARNER_REQ]
        );

        let (refusing, seen) = membership_endpoint(|_| {
            admin_error("unauthorized: ops-mallory is not a configured operator".to_owned())
        })
        .await;
        let sent = candidates(&[(1, refusing)])
            .cluster_change_or_older(
                Uuid::from_u128(0x707),
                AdminClusterChange::AddLearner(AdminAddLearnerRequest { node_id: 4 }),
            )
            .await;
        assert!(sent.request_id_carried);
        let error = sent.result.unwrap_err();
        assert!(error.to_string().contains("ops-mallory"), "{error}");
        assert_eq!(*seen.lock().unwrap(), vec![KIND_ADMIN_CLUSTER_CHANGE_REQ]);
    }

    /// A handler that commits every membership operation at log index 57,
    /// term 3, as the Raft handler reports the entry it wrote.
    #[derive(Default)]
    struct LoggedMembership;

    #[async_trait]
    impl AdminHandler for LoggedMembership {
        async fn status(&self) -> TransportResult<AdminStatusResponse> {
            Ok(stub_status(MetaNodeId(1)))
        }
        async fn propose(&self, _: MetadataCommand) -> TransportResult<AdminProposeResponse> {
            Err(TransportError::Protocol("unused".to_owned()))
        }
        async fn init(&self, _: Vec<u64>) -> TransportResult<AdminMembershipResponse> {
            Err(TransportError::Protocol("unused".to_owned()))
        }
        async fn add_learner(&self, _: u64) -> TransportResult<AdminMembershipResponse> {
            Err(TransportError::Protocol("unused".to_owned()))
        }
        async fn change_membership(
            &self,
            _: Vec<u64>,
            _: bool,
        ) -> TransportResult<AdminMembershipResponse> {
            Err(TransportError::Protocol("unused".to_owned()))
        }
        async fn cluster_change(
            &self,
            _: AdminClusterChange,
        ) -> TransportResult<ClusterChangeDone> {
            Ok(ClusterChangeDone {
                response: AdminMembershipResponse {
                    membership: crate::storage::log::MetaMembership::default(),
                },
                log_id: Some(WireLogId { term: 3, index: 57 }),
                intent_log_index: None,
            })
        }
        async fn read_range_lease(
            &self,
            _: AdminReadRangeLeaseRequest,
        ) -> TransportResult<AdminReadRangeLeaseResponse> {
            Err(TransportError::Protocol("unused".to_owned()))
        }
        async fn read_segment_placement(
            &self,
            _: AdminReadSegmentPlacementRequest,
        ) -> TransportResult<AdminReadSegmentPlacementResponse> {
            Err(TransportError::Protocol("unused".to_owned()))
        }
    }

    /// #706: the endpoint's record of a membership request names the
    /// client's request id when kind 33 carried one, and the log id of the
    /// membership entry the change committed, which every replica's applied
    /// record of that entry carries; the older form still records the
    /// entry. A refused request keeps its request id too.
    #[tokio::test]
    async fn the_edge_record_of_a_membership_change_carries_its_request_id_and_entry() {
        let audit = crate::audit::Recording::installed();
        let (client, _handler, task) = live_endpoint_with(
            AdminAuthorizer::with_operators(["ops-alice".to_owned()]),
            "ops-alice",
            Arc::new(LoggedMembership),
        )
        .await;
        let request_id = Uuid::new_v4();
        client
            .cluster_change(
                request_id,
                AdminClusterChange::AddLearner(AdminAddLearnerRequest { node_id: 9_706_033 }),
            )
            .await
            .unwrap();
        let records = audit.for_request(request_id);
        assert_eq!(records.len(), 1, "{records:?}");
        assert_eq!(
            records[0].action,
            crate::audit::AuditAction::ClusterMembership
        );
        assert_eq!(records[0].outcome, crate::audit::AuditOutcome::Success);
        assert_eq!(
            (records[0].log_index, records[0].log_term),
            (Some(57), Some(3))
        );
        assert!(records[0]
            .params
            .contains(&("node_id", "9706033".to_owned())));

        client.add_learner(9_706_034).await.unwrap();
        let older: Vec<_> = audit
            .all()
            .into_iter()
            .filter(|r| r.params.contains(&("node_id", "9706034".to_owned())))
            .collect();
        assert_eq!(older.len(), 1, "{older:?}");
        assert_eq!(older[0].request_id, None);
        assert_eq!(older[0].log_index, Some(57));
        task.abort();

        let (client, _handler, task) =
            live_endpoint(AdminAuthorizer::with_operators([]), "ops-alice").await;
        let refused = Uuid::new_v4();
        client
            .cluster_change(
                refused,
                AdminClusterChange::ChangeMembership(AdminChangeMembershipRequest {
                    voters: vec![1, 2],
                    retain_removed_as_learners: false,
                }),
            )
            .await
            .unwrap_err();
        let records = audit.for_request(refused);
        assert_eq!(records.len(), 1, "{records:?}");
        assert_eq!(records[0].outcome, crate::audit::AuditOutcome::Refused);
        assert_eq!(records[0].log_index, None);
        assert!(records[0].params.contains(&("voters", "1,2".to_owned())));
        task.abort();
    }

    /// Makes the error a stubbed change answers with.
    type Fault = fn() -> TransportError;

    /// A handler that records a membership intent at log index 56 before
    /// the change at 57 (#706, level 10), and remembers who it was told
    /// asked, with which request id.
    #[derive(Default)]
    struct IntentMembership {
        asked: Mutex<Vec<(Option<Uuid>, ProposalCaller)>>,
        /// What the change answers once the intent is committed; `None`
        /// makes it.
        fails: Option<Fault>,
    }

    #[async_trait]
    impl AdminHandler for IntentMembership {
        async fn status(&self) -> TransportResult<AdminStatusResponse> {
            Ok(stub_status(MetaNodeId(1)))
        }
        async fn propose(&self, _: MetadataCommand) -> TransportResult<AdminProposeResponse> {
            Err(TransportError::Protocol("unused".to_owned()))
        }
        async fn init(&self, _: Vec<u64>) -> TransportResult<AdminMembershipResponse> {
            Err(TransportError::Protocol("unused".to_owned()))
        }
        async fn add_learner(&self, _: u64) -> TransportResult<AdminMembershipResponse> {
            Err(TransportError::Protocol("unused".to_owned()))
        }
        async fn change_membership(
            &self,
            _: Vec<u64>,
            _: bool,
        ) -> TransportResult<AdminMembershipResponse> {
            Err(TransportError::Protocol("unused".to_owned()))
        }
        async fn cluster_change_as(
            &self,
            _: AdminClusterChange,
            request_id: Option<Uuid>,
            caller: &ProposalCaller,
        ) -> Result<ClusterChangeDone, ClusterChangeFailed> {
            self.asked
                .lock()
                .unwrap()
                .push((request_id, caller.clone()));
            if let Some(error) = self.fails {
                return Err(ClusterChangeFailed {
                    error: error(),
                    intent_log_index: Some(56),
                });
            }
            Ok(ClusterChangeDone {
                response: AdminMembershipResponse {
                    membership: crate::storage::log::MetaMembership::default(),
                },
                log_id: Some(WireLogId { term: 3, index: 57 }),
                intent_log_index: Some(56),
            })
        }
        async fn read_range_lease(
            &self,
            _: AdminReadRangeLeaseRequest,
        ) -> TransportResult<AdminReadRangeLeaseResponse> {
            Err(TransportError::Protocol("unused".to_owned()))
        }
        async fn read_segment_placement(
            &self,
            _: AdminReadSegmentPlacementRequest,
        ) -> TransportResult<AdminReadSegmentPlacementResponse> {
            Err(TransportError::Protocol("unused".to_owned()))
        }
    }

    /// #706, level 10: the endpoint hands the handler who asked (the
    /// certificate's identity and the connection's address, never anything
    /// from the frame) and the client's request id, so the leader can commit
    /// the intent under them; and its record names the intent's log index
    /// beside the membership entry's, so it joins both of the replicas'
    /// applied records. The older form hands no request id.
    #[tokio::test]
    async fn a_membership_change_is_run_on_behalf_of_the_caller_and_names_its_intent() {
        let audit = crate::audit::Recording::installed();
        let (client, handler, task) = live_endpoint_with(
            AdminAuthorizer::with_operators(["ops-alice".to_owned()]),
            "ops-alice",
            Arc::new(IntentMembership::default()),
        )
        .await;
        let request_id = Uuid::new_v4();
        client
            .cluster_change(
                request_id,
                AdminClusterChange::ChangeMembership(AdminChangeMembershipRequest {
                    voters: vec![1, 2, 3],
                    retain_removed_as_learners: false,
                }),
            )
            .await
            .unwrap();
        client.add_learner(9_706_035).await.unwrap();
        let asked = handler.asked.lock().unwrap().clone();
        assert_eq!(asked.len(), 2, "{asked:?}");
        assert_eq!(asked[0].0, Some(request_id));
        assert_eq!(asked[1].0, None, "the older form carries no request id");
        for (_, caller) in &asked {
            assert_eq!(
                caller.identity,
                AdminIdentity::Named("ops-alice".to_owned())
            );
            assert_eq!(caller.peer, Some("127.0.0.1".parse().unwrap()));
        }
        let records = audit.for_request(request_id);
        assert_eq!(records.len(), 1, "{records:?}");
        assert_eq!(
            (records[0].log_index, records[0].log_term),
            (Some(57), Some(3))
        );
        assert!(
            records[0]
                .params
                .contains(&("intent_log_index", "56".to_owned())),
            "{records:?}"
        );
        task.abort();
    }

    /// Review of #1014: when the intent commits and the change then fails,
    /// the endpoint's record of the failure names the intent, for the older
    /// form too, where no request id joins the two. A leader that lost office
    /// in between writes it as well: the leader the client is sent to records
    /// its own attempt, not this one.
    #[tokio::test]
    async fn a_membership_change_that_fails_after_its_intent_names_the_intent() {
        let audit = crate::audit::Recording::installed();
        let cases: [(Fault, &str); 2] = [
            (
                || TransportError::Protocol("node 9 is no learner".to_owned()),
                "node 9 is no learner",
            ),
            (
                || TransportError::NotLeader {
                    message: "not the leader".to_owned(),
                    leader: None,
                },
                "stopped leading before the change was confirmed",
            ),
        ];
        for (fails, reason) in cases {
            let (client, _handler, task) = live_endpoint_with(
                AdminAuthorizer::with_operators(["ops-alice".to_owned()]),
                "ops-alice",
                Arc::new(IntentMembership {
                    fails: Some(fails),
                    ..IntentMembership::default()
                }),
            )
            .await;
            let request_id = Uuid::new_v4();
            client
                .cluster_change(
                    request_id,
                    AdminClusterChange::ChangeMembership(AdminChangeMembershipRequest {
                        voters: vec![1, 2, 9],
                        retain_removed_as_learners: false,
                    }),
                )
                .await
                .unwrap_err();
            let records = audit.for_request(request_id);
            assert!(!records.is_empty(), "{reason}: no record");
            for record in &records {
                assert_eq!(record.outcome, crate::audit::AuditOutcome::Failure);
                assert!(
                    record.reason.as_deref().unwrap_or("").contains(reason),
                    "{record:?}"
                );
                assert!(
                    record
                        .params
                        .contains(&("intent_log_index", "56".to_owned())),
                    "{record:?}"
                );
                assert_eq!(record.log_index, None, "no membership entry");
            }
            task.abort();
        }
    }

    /// Review of #996: a predating answer is taken for the tier's only when
    /// every other member was asked; one that cannot be reached may serve
    /// the read, so the error then says the tier was not fully checked.
    #[tokio::test]
    async fn a_predating_answer_with_a_member_unreached_is_not_the_tiers() {
        let predating = answering(VtpmFrame {
            kind: KIND_ADMIN_ERROR,
            payload: AdminError {
                message: TransportError::UnexpectedKind(
                    crate::transport::wire::KIND_ADMIN_READ_AUDIT_TAIL_REQ,
                )
                .to_string(),
                not_leader: None,
            }
            .encode()
            .unwrap(),
        })
        .await;
        // Nothing listens on port 1, and the system never gives it out.
        let gone = "127.0.0.1:1".parse().unwrap();
        let error = candidates(&[(1, predating), (2, gone)])
            .read_audit_tail(0, 256)
            .await
            .unwrap_err();
        assert!(!predates_audit_tail_read(&error), "{error}");
        assert!(error.to_string().contains("could not be asked"), "{error}");
    }

    fn candidates(endpoints: &[(u64, SocketAddr)]) -> AdminClient {
        AdminClient::plaintext(
            endpoints
                .iter()
                .map(|(id, endpoint)| AdminCandidate {
                    node_id: Some(MetaNodeId(*id)),
                    endpoint: *endpoint,
                    host: None,
                    server_name: String::new(),
                    plaintext: true,
                })
                .collect(),
        )
        .unwrap()
    }

    /// #553 across a mixed upgrade, and the review that followed: an older
    /// node's refusal of the replica-set read means "none recorded" ONLY when
    /// that node is the leader. An older LEADER cannot hold a recorded set,
    /// so a data node upgraded ahead of its tier still promotes. An older
    /// follower (or learner, or removed voter still listed) proves nothing:
    /// the read goes on to the leader it names, which here has a set
    /// recorded - and one that names no leader is an error, never "none".
    #[tokio::test]
    async fn an_older_nodes_refusal_reads_as_no_set_only_from_the_leader() {
        let range = (Uuid::from_u128(1), Uuid::from_u128(2));

        let old_leader = older_node("Leader", Some(1), true).await;
        let read = candidates(&[(1, old_leader)])
            .read_range_replica_set(range.0, range.1)
            .await
            .expect("an older leader's refusal is an answer");
        assert_eq!(read, None);

        let new_leader = recording_leader().await;
        let old_follower = older_node("Follower", Some(2), true).await;
        let read = candidates(&[(1, old_follower), (2, new_leader)])
            .read_range_replica_set(range.0, range.1)
            .await
            .expect("the leader the old follower names answers");
        let set = read
            .and_then(|response| response.replica_set)
            .expect("the leader's recorded set, not \"none\"");
        assert_eq!(set.members, vec![Uuid::from_u128(1), Uuid::from_u128(2)]);

        // The leader the old follower names (node 3) cannot be reached: the
        // read goes on to the members nobody has asked, and the current
        // leader among them answers (review).
        let old_follower = older_node("Follower", Some(3), true).await;
        let new_leader = recording_leader().await;
        let unreachable: SocketAddr = "127.0.0.1:1".parse().unwrap();
        let read = candidates(&[(1, old_follower), (2, new_leader), (3, unreachable)])
            .read_range_replica_set(range.0, range.1)
            .await
            .expect("another member answers when the named leader cannot");
        assert!(read.and_then(|response| response.replica_set).is_some());

        // A former leader cut off from its quorum still SAYS it leads, but
        // cannot serve a linearizable read: unknown, never "none" (review).
        let isolated = older_node("Leader", Some(1), false).await;
        let refused = candidates(&[(1, isolated)])
            .read_range_replica_set(range.0, range.1)
            .await;
        assert!(
            matches!(&refused, Err(TransportError::Protocol(message)) if message.contains("could not serve a linearizable read")),
            "{refused:?}"
        );

        let lost = older_node("Learner", None, true).await;
        let refused = candidates(&[(1, lost)])
            .read_range_replica_set(range.0, range.1)
            .await;
        assert!(
            matches!(&refused, Err(TransportError::Protocol(message)) if message.contains("is unknown")),
            "{refused:?}"
        );
    }

    /// A CURRENT server that does not serve the read is an error, never
    /// "none": only an older leader's refusal means a set cannot be recorded.
    #[tokio::test]
    async fn a_current_handler_that_does_not_serve_the_read_is_an_error() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let current = listener.local_addr().unwrap();
        let server = AdminServer::plaintext(
            Arc::new(CountingHandler::default()) as Arc<dyn AdminHandler>,
            AdminAuthorizer::permissive(),
        )
        .unwrap();
        let task = tokio::spawn(async move {
            let _ = server.serve(listener).await;
        });
        tokio::time::sleep(Duration::from_millis(20)).await;
        let refused = candidates(&[(1, current)])
            .read_range_replica_set(Uuid::from_u128(1), Uuid::from_u128(2))
            .await;
        assert!(
            matches!(&refused, Err(TransportError::Protocol(message)) if message.contains("does not serve replica set reads")),
            "{refused:?}"
        );
        task.abort();
    }

    /// A candidate that was not in DNS at startup is found once it appears
    /// (#367).
    ///
    /// The address in the list is where a member was, and a candidate whose
    /// name had not resolved yet has no address at all — only a placeholder.
    /// This list is also where every redirect LANDS, so a candidate frozen at
    /// an address that answers nothing is not merely one member fewer: if it
    /// becomes the leader, the other members all name it, the walk visits
    /// nothing, and the request fails with two healthy nodes in the list who
    /// both know exactly where the leader is.
    ///
    /// The client here has ONE candidate and no fallback, so the request can
    /// only succeed through the name.
    #[tokio::test]
    async fn a_candidate_that_was_not_resolvable_at_startup_is_found_once_it_answers() {
        let handler = Arc::new(CountingHandler::default());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = AdminServer::plaintext(
            Arc::clone(&handler) as Arc<dyn AdminHandler>,
            AdminAuthorizer::permissive(),
        )
        .expect("a permissive plaintext endpoint is allowed");
        let task = tokio::spawn(async move {
            let _ = server.serve(listener).await;
        });
        tokio::time::sleep(Duration::from_millis(20)).await;

        let client = AdminClient::plaintext(vec![AdminCandidate {
            node_id: Some(MetaNodeId(1)),
            // The placeholder a node carries for a peer whose name did not
            // resolve when the client was built. Nothing listens here.
            endpoint: "0.0.0.0:0".parse().unwrap(),
            host: Some(format!("127.0.0.1:{}", addr.port())),
            server_name: String::new(),
            plaintext: true,
        }])
        .unwrap();

        let status = client.status().await.expect(
            "the only candidate is reachable through its NAME, so a client that dials \
             the placeholder it was built with can never answer this",
        );
        assert_eq!(status.node_id, MetaNodeId(1));

        task.abort();
    }

    /// A plaintext endpoint REFUSES an enforcing authorization policy.
    ///
    /// This is the load-bearing refusal of the whole slice. Admin authorization
    /// identifies callers by the Common Name of their client certificate; with
    /// no TLS there is no certificate, so no CN, so nothing for the policy to
    /// match. Accepting the pair would hand an operator who had deliberately
    /// restricted cluster commands an endpoint where every caller is permitted
    /// — a policy that silently does not apply, which is worse than no policy
    /// because it reads as protection in the config.
    #[tokio::test]
    async fn a_plaintext_admin_endpoint_refuses_a_policy_it_could_not_enforce() {
        let refused = AdminServer::plaintext(
            Arc::new(CountingHandler::default()) as Arc<dyn AdminHandler>,
            AdminAuthorizer::with_operators(["ops-alice".to_owned()]),
        )
        .map(|_| ())
        .expect_err("an unenforceable policy must not be accepted quietly");

        let text = refused.to_string();
        assert!(
            text.contains("no client certificate"),
            "the refusal must name the cause: {text}"
        );
        assert!(
            text.contains("enable TLS") && text.contains("remove the authorization policy"),
            "and both ways out, since either is a legitimate choice: {text}"
        );
    }

    /// An anonymous caller is never an operator.
    ///
    /// Unreachable today — a plaintext endpoint refuses to be built with an
    /// enforcing policy, so the two never meet — but asserted rather than left
    /// to that argument. The day those facts drift apart, this is what decides
    /// whether a policy holds, and a `match` arm that returned `true` would be
    /// an identity invented in order to authorize it.
    #[test]
    fn an_anonymous_caller_is_never_an_operator() {
        let authorizer = AdminAuthorizer::with_operators(["ops-alice".to_owned()]);
        assert!(
            authorizer
                .authorize_cluster(&AdminIdentity::Anonymous)
                .is_err(),
            "a caller that presented no claim must not pass an operator check"
        );
        // And it describes itself as what it is, since this string lands in
        // refusals an operator has to interpret.
        assert!(AdminIdentity::Anonymous
            .describe()
            .contains("unauthenticated"));
    }

    /// A plaintext admin endpoint REFUSES a non-loopback address by default.
    ///
    /// The refusal above covers a policy that could not be enforced. This
    /// covers the other half, which is worse: NO policy at all. A plaintext
    /// endpoint has no client certificate, so no caller identity, so
    /// `authorize_cluster` permits everyone — correct for an unconfigured
    /// endpoint and catastrophic for an exposed one. Anything that reaches the
    /// port could run `meta init`, change membership, and propose arbitrary
    /// commands, and nothing in the configuration would have said so.
    ///
    /// Checked at BIND time rather than per connection: a misconfigured
    /// deployment should fail to start, not serve until the first unwanted
    /// caller arrives.
    #[tokio::test]
    async fn a_plaintext_admin_endpoint_refuses_a_routable_address() {
        let listener = TcpListener::bind("0.0.0.0:0").await.unwrap();
        let server = AdminServer::plaintext(
            Arc::new(CountingHandler::default()) as Arc<dyn AdminHandler>,
            AdminAuthorizer::permissive(),
        )
        .unwrap();

        let refused = server
            .serve(listener)
            .await
            .expect_err("an unauthenticated admin port must not bind to a routable address");
        let text = refused.to_string();
        assert!(
            text.contains("not a loopback address"),
            "the refusal must name the cause: {text}"
        );
        assert!(
            text.contains("meta init") && text.contains("membership"),
            "and what a reachable caller could do, since that is the reason: {text}"
        );
        assert!(
            text.contains("127.0.0.1")
                && text.contains("enable TLS")
                && text.contains("plaintext_on_any_interface"),
            "and all three ways out, since each is legitimate in a different \
             situation: {text}"
        );
    }

    /// Loopback is allowed, which is the case the mode exists for.
    ///
    /// Paired with the refusal above deliberately: a guard that refused
    /// everything would pass that test while making the feature useless, and
    /// only asserting both pins the boundary rather than the direction.
    #[tokio::test]
    async fn a_plaintext_admin_endpoint_serves_on_loopback() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = AdminServer::plaintext(
            Arc::new(CountingHandler::default()) as Arc<dyn AdminHandler>,
            AdminAuthorizer::permissive(),
        )
        .unwrap();
        let task = tokio::spawn(async move { server.serve(listener).await });
        tokio::time::sleep(Duration::from_millis(20)).await;

        let client = AdminClient::plaintext(vec![AdminCandidate {
            node_id: Some(MetaNodeId(1)),
            endpoint: addr,
            host: None,
            server_name: String::new(),
            plaintext: true,
        }])
        .unwrap();
        assert_eq!(client.status().await.unwrap().node_id, MetaNodeId(1));

        task.abort();
    }

    /// #294 slice 6: the admin plane refuses a peer speaking the other
    /// transport by name, in both directions, before any frame or handshake.
    #[tokio::test]
    async fn the_admin_plane_refuses_a_cross_mode_peer_naming_both_sides() {
        use tokio::io::AsyncWriteExt;
        async fn accepted_with(first_bytes: &[u8]) -> TcpStream {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let mut client = TcpStream::connect(addr).await.unwrap();
            let (server, _) = listener.accept().await.unwrap();
            client.write_all(first_bytes).await.unwrap();
            // Held open: the judgment must not depend on a hang-up.
            std::mem::forget(client);
            server
        }
        let handler = Arc::new(CountingHandler::default()) as Arc<dyn AdminHandler>;

        // A TLS hello on a plaintext plane.
        let tcp = accepted_with(&[0x16, 0x03, 0x01, 0x00, 0x40]).await;
        let refused = serve_admin_connection(
            None,
            tcp,
            Arc::clone(&handler),
            Arc::new(AdminAuthorizer::permissive()),
            &ConnectionLimit::meta_admin(1),
            &AdminRequests::new(),
            "127.0.0.1:9".parse().unwrap(),
        )
        .await
        .unwrap_err();
        let TransportError::CrossMode(message) = refused else {
            panic!("expected a cross-mode refusal, got {refused}")
        };
        assert!(
            message.contains("opened a TLS handshake")
                && message.contains("`admin_transport: plaintext`"),
            "{message}"
        );

        // A plaintext frame on a TLS plane.
        let pki = SharedPki::new();
        let acceptor = crate::transport::tls::build_server_acceptor(pki.server_material()).unwrap();
        let tcp = accepted_with(b"VTPM\0\x01").await;
        let refused = serve_admin_connection(
            Some(acceptor),
            tcp,
            handler,
            Arc::new(AdminAuthorizer::permissive()),
            &ConnectionLimit::meta_admin(1),
            &AdminRequests::new(),
            "127.0.0.1:9".parse().unwrap(),
        )
        .await
        .unwrap_err();
        let TransportError::CrossMode(message) = refused else {
            panic!("expected a cross-mode refusal, got {refused}")
        };
        assert!(
            message.contains("sent a plaintext frame")
                && message.contains("`admin_transport: tls`"),
            "{message}"
        );
    }

    /// The escape hatch works, and has to be typed to get it.
    ///
    /// Some deployments genuinely want this — a trusted network segment, a
    /// sidecar-terminated mesh. The point is not to forbid it but to make it
    /// impossible to arrive at by accident.
    #[tokio::test]
    async fn a_routable_plaintext_endpoint_is_available_when_asked_for_explicitly() {
        let listener = TcpListener::bind("0.0.0.0:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = AdminServer::plaintext_on_any_interface(
            Arc::new(CountingHandler::default()) as Arc<dyn AdminHandler>,
            AdminAuthorizer::permissive(),
        )
        .unwrap();
        let task = tokio::spawn(async move { server.serve(listener).await });
        tokio::time::sleep(Duration::from_millis(20)).await;

        let client = AdminClient::plaintext(vec![AdminCandidate {
            node_id: Some(MetaNodeId(1)),
            endpoint: format!("127.0.0.1:{port}").parse().unwrap(),
            host: None,
            server_name: String::new(),
            plaintext: true,
        }])
        .unwrap();
        assert_eq!(client.status().await.unwrap().node_id, MetaNodeId(1));

        task.abort();
    }

    /// A non-leader redirects, and the client goes to the node it names.
    ///
    /// This is #292 end to end. Reads and writes on this plane must reach the
    /// Raft leader, and a non-leader has always refused them — but the refusal
    /// arrived as the consensus engine's Display text folded into a generic
    /// protocol error,
    /// so no caller could act on it. In Kubernetes every pod pointed its lease
    /// client at its own co-located metadata node, and only the one that
    /// happened to co-locate the leader ever worked: two of three replicas
    /// failed closed permanently, and which one survived depended on an
    /// election.
    ///
    /// Two live endpoints, because the bug only exists between nodes: one
    /// answers as a follower naming node 2, the other serves. The assertion is
    /// that the request SUCCEEDS after being pointed elsewhere, and that the
    /// follower is not asked twice.
    #[tokio::test]
    async fn a_client_follows_a_redirect_to_the_node_the_follower_names() {
        let pki = SharedPki::new();
        let leader_id = MetaNodeId(2);
        let follower = Arc::new(NotLeaderHandler {
            leader: Some(leader_id),
            asked: AtomicUsize::new(0),
        });
        let (follower_addr, follower_task) = live_handler(&pki, Arc::clone(&follower)).await;
        let (leader_addr, leader_task) =
            live_handler(&pki, Arc::new(CountingHandler::default())).await;

        let client = AdminClient::with_candidates(
            pki.client_material(),
            vec![
                AdminCandidate {
                    node_id: Some(MetaNodeId(1)),
                    endpoint: follower_addr,
                    host: None,
                    server_name: "localhost".to_owned(),
                    plaintext: false,
                },
                AdminCandidate {
                    node_id: Some(leader_id),
                    endpoint: leader_addr,
                    host: None,
                    server_name: "localhost".to_owned(),
                    plaintext: false,
                },
            ],
        )
        .unwrap();

        // The follower is FIRST in the list, so this only succeeds by being
        // redirected. Before the fix it returned the follower's refusal.
        let status = client
            .status()
            .await
            .expect("a redirect must be followed, not reported as a failure");
        assert_eq!(status.node_id, MetaNodeId(1));
        assert_eq!(
            follower.asked.load(Ordering::SeqCst),
            1,
            "the follower must be asked exactly once, then abandoned"
        );

        // And the leader is remembered: a second request must not pay for the
        // redirect again, or every call would scan the cluster.
        client.status().await.expect("the second request works too");
        assert_eq!(
            follower.asked.load(Ordering::SeqCst),
            1,
            "the client must remember which node answered as leader"
        );

        follower_task.abort();
        leader_task.abort();
    }

    /// A leader that no candidate is gets reported, and one that the configured
    /// endpoint can be is not: that entry has no node id.
    #[tokio::test]
    async fn a_leader_that_no_candidate_is_gets_reported() {
        let pki = SharedPki::new();
        let names = |leader| {
            Arc::new(NotLeaderHandler {
                leader: Some(MetaNodeId(leader)),
                asked: AtomicUsize::new(0),
            })
        };
        let (names_3, names_3_task) = live_handler(&pki, names(3)).await;
        let (also_names_3, also_names_3_task) = live_handler(&pki, names(3)).await;
        let (names_1, names_1_task) = live_handler(&pki, names(1)).await;
        // Nothing listens on port 1, and the system never gives it out.
        let closed = "127.0.0.1:1".parse().unwrap();
        let entry = |node_id: Option<u64>, endpoint| AdminCandidate {
            node_id: node_id.map(MetaNodeId),
            endpoint,
            host: None,
            server_name: "localhost".to_owned(),
            plaintext: false,
        };
        let client =
            |entries| AdminClient::with_candidates(pki.client_material(), entries).unwrap();
        let reported = |entries| {
            let client = client(entries);
            async move {
                assert_eq!(client.leader_without_address(), None);
                client.status().await.expect_err("nobody leads");
                client.leader_without_address()
            }
        };

        let only = vec![entry(None, names_3)];
        assert_eq!(reported(only).await, Some(MetaNodeId(3)));
        let listed = vec![entry(None, names_3), entry(Some(3), closed)];
        assert_eq!(reported(listed).await, None, "it has an address");
        let may_be_the_first = vec![entry(None, closed), entry(Some(2), names_1)];
        assert_eq!(reported(may_be_the_first).await, None);
        let first_is_known = vec![
            entry(None, closed),
            entry(Some(1), closed),
            entry(Some(2), names_3),
        ];
        assert_eq!(reported(first_is_known).await, Some(MetaNodeId(3)));
        // The first one said itself that node 3 leads, so it is not node 3.
        let both_name_it = vec![entry(None, names_3), entry(Some(2), also_names_3)];
        assert_eq!(reported(both_name_it).await, Some(MetaNodeId(3)));
        // The first one can be node 1, and then it is node 3 that leads.
        let two_leaders = vec![entry(None, names_3), entry(Some(2), names_1)];
        assert_eq!(reported(two_leaders).await, Some(MetaNodeId(3)));
        // The request ends in "not the leader", also with a voter that is down.
        let one_is_down = vec![entry(None, names_3), entry(Some(2), closed)];
        assert_eq!(reported(one_is_down).await, Some(MetaNodeId(3)));

        // Only what the last request was told counts.
        let client = client(vec![entry(None, names_3)]);
        client.status().await.expect_err("it does not lead");
        assert_eq!(client.leader_without_address(), Some(MetaNodeId(3)));
        names_3_task.abort();
        let _ = names_3_task.await;
        client.status().await.expect_err("nobody is there");
        assert_eq!(client.leader_without_address(), None);
        names_1_task.abort();
        also_names_3_task.abort();
    }

    /// Two followers naming each other must not trap the walk before the real
    /// leader is tried.
    ///
    /// During an election, peer views go stale in both directions: A believes B
    /// leads and B believes A does. Following those hints alternates A→B→A, and
    /// a loop that merely COUNTS attempts spends its whole budget on the pair
    /// while C — configured in the same list, and actually the leader — is never
    /// contacted. The request then fails for want of trying, which is the outage
    /// this whole mechanism exists to prevent.
    ///
    /// So coverage is tracked, not attempts: every candidate is asked at most
    /// once and at least once before giving up.
    #[tokio::test]
    async fn two_followers_naming_each_other_do_not_starve_the_third_candidate() {
        let pki = SharedPki::new();
        let a = Arc::new(NotLeaderHandler {
            leader: Some(MetaNodeId(2)),
            asked: AtomicUsize::new(0),
        });
        let b = Arc::new(NotLeaderHandler {
            leader: Some(MetaNodeId(1)),
            asked: AtomicUsize::new(0),
        });
        let (a_addr, a_task) = live_handler(&pki, Arc::clone(&a)).await;
        let (b_addr, b_task) = live_handler(&pki, Arc::clone(&b)).await;
        let (c_addr, c_task) = live_handler(&pki, Arc::new(CountingHandler::default())).await;

        let client = AdminClient::with_candidates(
            pki.client_material(),
            vec![
                AdminCandidate {
                    node_id: Some(MetaNodeId(1)),
                    endpoint: a_addr,
                    host: None,
                    server_name: "localhost".to_owned(),
                    plaintext: false,
                },
                AdminCandidate {
                    node_id: Some(MetaNodeId(2)),
                    endpoint: b_addr,
                    host: None,
                    server_name: "localhost".to_owned(),
                    plaintext: false,
                },
                AdminCandidate {
                    node_id: Some(MetaNodeId(3)),
                    endpoint: c_addr,
                    host: None,
                    server_name: "localhost".to_owned(),
                    plaintext: false,
                },
            ],
        )
        .unwrap();

        client
            .status()
            .await
            .expect("the third candidate must be reached despite the bouncing pair");

        // Each of the bouncing pair asked exactly once: bounded, and not
        // re-asked just because it was named again.
        assert_eq!(a.asked.load(Ordering::SeqCst), 1, "A must be asked once");
        assert_eq!(b.asked.load(Ordering::SeqCst), 1, "B must be asked once");

        a_task.abort();
        b_task.abort();
        c_task.abort();
    }

    /// A MEMBERSHIP CHANGE through a follower is redirected too.
    ///
    /// `propose` and the linearizable read were classified as redirectable when
    /// the client learned to follow them; `add_learner` and `change_membership`
    /// were not, and still flattened every engine error to a generic protocol
    /// failure. So `vtopctl meta add-learner` against a follower failed outright
    /// while `propose` against the same node was quietly redirected — an
    /// inconsistency invisible from outside, because both look like "the command
    /// failed".
    ///
    /// Membership changes are exactly the commands an operator runs while
    /// something is already wrong, which is the worst time for the endpoint they
    /// happened to name to matter.
    #[tokio::test]
    async fn a_membership_change_is_redirected_like_any_other_write() {
        let pki = SharedPki::new();
        let leader_id = MetaNodeId(2);
        let follower = Arc::new(NotLeaderHandler {
            leader: Some(leader_id),
            asked: AtomicUsize::new(0),
        });
        let (follower_addr, follower_task) = live_handler(&pki, Arc::clone(&follower)).await;
        let leader = Arc::new(CountingHandler::default());
        let (leader_addr, leader_task) = live_handler(&pki, Arc::clone(&leader)).await;

        let client = AdminClient::with_candidates(
            pki.client_material(),
            vec![
                AdminCandidate {
                    node_id: Some(MetaNodeId(1)),
                    endpoint: follower_addr,
                    host: None,
                    server_name: "localhost".to_owned(),
                    plaintext: false,
                },
                AdminCandidate {
                    node_id: Some(leader_id),
                    endpoint: leader_addr,
                    host: None,
                    server_name: "localhost".to_owned(),
                    plaintext: false,
                },
            ],
        )
        .unwrap();

        // The follower is first, so reaching the backend at all means the
        // redirect was followed. `CountingHandler` answers membership RPCs with
        // "handler reached", which is the marker that the request arrived.
        let error = client
            .change_membership(vec![1, 2], false)
            .await
            .expect_err("CountingHandler reports reaching the backend as an error");
        assert!(
            error.to_string().contains("handler reached"),
            "a membership change must reach the leader after a redirect: {error}"
        );
        assert_eq!(leader.membership_changes.load(Ordering::SeqCst), 1);
        assert_eq!(follower.asked.load(Ordering::SeqCst), 1);
        assert_eq!(
            client.redirects_followed(),
            1,
            "and the client must report the redirect it followed"
        );

        follower_task.abort();
        leader_task.abort();
    }

    /// A redirect naming nobody is an ELECTION GAP, not a routing decision.
    ///
    /// `leader: None` means the answering node has no leader either. Treating
    /// it as a redirect to a specific node would send the client chasing one
    /// that does not exist, so it falls back to the others — one of which may
    /// have a newer view.
    #[tokio::test]
    async fn a_redirect_with_no_known_leader_still_tries_the_other_nodes() {
        let pki = SharedPki::new();
        let blind = Arc::new(NotLeaderHandler {
            leader: None,
            asked: AtomicUsize::new(0),
        });
        let (blind_addr, blind_task) = live_handler(&pki, Arc::clone(&blind)).await;
        let (leader_addr, leader_task) =
            live_handler(&pki, Arc::new(CountingHandler::default())).await;

        let client = AdminClient::with_candidates(
            pki.client_material(),
            vec![
                AdminCandidate {
                    node_id: Some(MetaNodeId(1)),
                    endpoint: blind_addr,
                    host: None,
                    server_name: "localhost".to_owned(),
                    plaintext: false,
                },
                AdminCandidate {
                    node_id: Some(MetaNodeId(2)),
                    endpoint: leader_addr,
                    host: None,
                    server_name: "localhost".to_owned(),
                    plaintext: false,
                },
            ],
        )
        .unwrap();

        client
            .status()
            .await
            .expect("an unknown leader must not stop the client trying the rest");
        assert_eq!(blind.asked.load(Ordering::SeqCst), 1);

        blind_task.abort();
        leader_task.abort();
    }

    /// When NO node leads, the client reports THAT — not a connection error
    /// from whichever one it happened to try last.
    #[tokio::test]
    async fn all_nodes_refusing_reports_the_redirect_rather_than_the_last_hop() {
        let pki = SharedPki::new();
        let first = Arc::new(NotLeaderHandler {
            leader: None,
            asked: AtomicUsize::new(0),
        });
        let second = Arc::new(NotLeaderHandler {
            leader: None,
            asked: AtomicUsize::new(0),
        });
        let (first_addr, t1) = live_handler(&pki, Arc::clone(&first)).await;
        let (second_addr, t2) = live_handler(&pki, Arc::clone(&second)).await;

        let client = AdminClient::with_candidates(
            pki.client_material(),
            vec![
                AdminCandidate {
                    node_id: Some(MetaNodeId(1)),
                    endpoint: first_addr,
                    host: None,
                    server_name: "localhost".to_owned(),
                    plaintext: false,
                },
                AdminCandidate {
                    node_id: Some(MetaNodeId(2)),
                    endpoint: second_addr,
                    host: None,
                    server_name: "localhost".to_owned(),
                    plaintext: false,
                },
            ],
        )
        .unwrap();

        let error = client.status().await.expect_err("nobody leads");
        assert!(
            matches!(error, TransportError::NotLeader { .. }),
            "a cluster with no leader must say so: {error}"
        );
        assert!(
            error.to_string().contains("knows of no leader"),
            "and say it in a way an operator can act on: {error}"
        );
        // Every candidate tried exactly once: bounded, so a cluster
        // mid-election cannot turn one request into an unbounded chase.
        assert_eq!(first.asked.load(Ordering::SeqCst), 1);
        assert_eq!(second.asked.load(Ordering::SeqCst), 1);

        t1.abort();
        t2.abort();
    }

    /// A metadata node that does not lead: every request is refused with a
    /// redirect, exactly as the consensus façade now does when the engine
    /// reports a forward-to-leader.
    struct NotLeaderHandler {
        leader: Option<MetaNodeId>,
        asked: AtomicUsize,
    }

    impl NotLeaderHandler {
        fn refuse<T>(&self) -> TransportResult<T> {
            self.asked.fetch_add(1, Ordering::SeqCst);
            Err(TransportError::NotLeader {
                message: match self.leader {
                    Some(id) => format!("not the metadata leader; ask node {id}"),
                    None => "not the metadata leader; no leader is known yet".to_owned(),
                },
                leader: self.leader,
            })
        }
    }

    #[async_trait]
    impl AdminHandler for NotLeaderHandler {
        async fn status(&self) -> TransportResult<AdminStatusResponse> {
            self.refuse()
        }
        async fn read_range_transitions(
            &self,
            _: AdminReadRangeTransitionsRequest,
        ) -> TransportResult<AdminReadRangeTransitionsResponse> {
            self.refuse()
        }
        async fn read_segment_placement(
            &self,
            _: AdminReadSegmentPlacementRequest,
        ) -> TransportResult<AdminReadSegmentPlacementResponse> {
            self.refuse()
        }
        async fn propose(&self, _: MetadataCommand) -> TransportResult<AdminProposeResponse> {
            self.refuse()
        }
        async fn init(&self, _: Vec<u64>) -> TransportResult<AdminMembershipResponse> {
            self.refuse()
        }
        async fn add_learner(&self, _: u64) -> TransportResult<AdminMembershipResponse> {
            self.refuse()
        }
        async fn change_membership(
            &self,
            _: Vec<u64>,
            _: bool,
        ) -> TransportResult<AdminMembershipResponse> {
            self.refuse()
        }
        async fn read_range_lease(
            &self,
            _: AdminReadRangeLeaseRequest,
        ) -> TransportResult<AdminReadRangeLeaseResponse> {
            self.refuse()
        }
    }

    /// One CA-less PKI shared by every endpoint in a test.
    ///
    /// `mint_leaf` generates a fresh self-signed leaf per call, so two
    /// endpoints minted separately present different certificates and one
    /// client cannot trust both. The redirect tests need exactly that — two
    /// endpoints, one client — so the DER is minted once and materials are
    /// rebuilt from it per endpoint (`PrivateKeyDer` is not `Clone`).
    struct SharedPki {
        server_leaf: rustls::pki_types::CertificateDer<'static>,
        server_key: Vec<u8>,
        client_leaf: rustls::pki_types::CertificateDer<'static>,
        client_key: Vec<u8>,
    }

    impl SharedPki {
        fn new() -> Self {
            let (server_leaf, server_key) = mint_leaf("localhost");
            let (client_leaf, client_key) = mint_leaf("operator");
            Self {
                server_leaf,
                server_key: server_key.secret_pkcs8_der().to_vec(),
                client_leaf,
                client_key: client_key.secret_pkcs8_der().to_vec(),
            }
        }

        fn server_material(&self) -> TlsMaterial {
            let mut roots = RootCertStore::empty();
            roots.add(self.client_leaf.clone()).unwrap();
            TlsMaterial {
                certificate_chain: vec![self.server_leaf.clone()],
                private_key: PrivatePkcs8KeyDer::from(self.server_key.clone()).into(),
                trust_roots: roots,
            }
        }

        fn client_material(&self) -> TlsMaterial {
            let mut roots = RootCertStore::empty();
            roots.add(self.server_leaf.clone()).unwrap();
            TlsMaterial {
                certificate_chain: vec![self.client_leaf.clone()],
                private_key: PrivatePkcs8KeyDer::from(self.client_key.clone()).into(),
                trust_roots: roots,
            }
        }
    }

    /// Stand up an admin endpoint over a caller-supplied handler, returning the
    /// CONCRETE handler so a test can read its counters.
    async fn live_handler<H>(
        pki: &SharedPki,
        handler: Arc<H>,
    ) -> (SocketAddr, tokio::task::JoinHandle<()>)
    where
        H: AdminHandler + 'static,
    {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = AdminServer::new(
            pki.server_material(),
            Arc::clone(&handler) as Arc<dyn AdminHandler>,
        )
        .unwrap();
        let task = tokio::spawn(async move {
            let _ = server.serve(listener).await;
        });
        tokio::time::sleep(Duration::from_millis(20)).await;
        (addr, task)
    }

    /// Stand up a real mTLS admin endpoint and return a client speaking as `cn`.
    async fn live_endpoint(
        authorizer: AdminAuthorizer,
        client_cn: &str,
    ) -> (
        AdminClient,
        Arc<CountingHandler>,
        tokio::task::JoinHandle<()>,
    ) {
        live_endpoint_with(authorizer, client_cn, Arc::new(CountingHandler::default())).await
    }

    /// [`live_endpoint`] over a caller-supplied handler.
    async fn live_endpoint_with<H>(
        authorizer: AdminAuthorizer,
        client_cn: &str,
        handler: Arc<H>,
    ) -> (AdminClient, Arc<H>, tokio::task::JoinHandle<()>)
    where
        H: AdminHandler + 'static,
    {
        let (server_leaf, server_key) = mint_leaf("localhost");
        let (client_leaf, client_key) = mint_leaf(client_cn);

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
        let server = AdminServer::with_authorization(
            server_material,
            Arc::clone(&handler) as Arc<dyn AdminHandler>,
            authorizer,
        )
        .unwrap();
        let task = tokio::spawn(async move {
            let _ = server.serve(listener).await;
        });
        // Wall-clock settle; this live test is not seed-deterministic.
        tokio::time::sleep(Duration::from_millis(20)).await;

        let client = AdminClient::new(client_material, addr, "localhost").unwrap();
        (client, handler, task)
    }

    /// A status request on a new connection through `connector`, written and
    /// read as raw frames so a client with no certificate can send one too:
    /// the reply's frame, or where the attempt died.
    async fn raw_status(connector: &TlsConnector, addr: SocketAddr) -> Result<VtpmFrame, String> {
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
                kind: KIND_ADMIN_STATUS_REQ,
                payload: AdminStatusRequest.encode(),
            },
        )
        .await
        .map_err(|error| format!("write: {error}"))?;
        tokio::time::timeout(Duration::from_secs(5), read_frame(&mut stream))
            .await
            .map_err(|_| "no reply within 5 s".to_owned())?
            .map_err(|error| format!("read: {error}"))
    }

    /// Threat T1 (#730), on the admin plane: a client with no certificate,
    /// and one whose certificate the endpoint's trust roots did not issue
    /// (the trusted client's own Common Name, another key and issuer), is
    /// served nothing, and no command reaches the backend. The trusted
    /// client is served over the same raw path, so a refusal is the
    /// certificate and not the test's client.
    #[tokio::test]
    async fn an_admin_client_with_no_certificate_or_one_from_another_ca_is_refused() {
        let pki = SharedPki::new();
        let handler = Arc::new(CountingHandler::default());
        let (addr, task) = live_handler(&pki, Arc::clone(&handler)).await;
        let mut trusts_server = RootCertStore::empty();
        trusts_server.add(pki.server_leaf.clone()).unwrap();

        let trusted = crate::transport::tls::build_client_connector(pki.client_material()).unwrap();
        match raw_status(&trusted, addr).await {
            Ok(frame) => assert_eq!(
                frame.kind, KIND_ADMIN_STATUS_RESP,
                "the trusted client's reply"
            ),
            Err(error) => panic!("the trusted client must be served: {error}"),
        }

        let bare =
            rustls::ClientConfig::builder_with_provider(crate::transport::tls::crypto_provider())
                .with_protocol_versions(&[&rustls::version::TLS13])
                .unwrap()
                .with_root_certificates(trusts_server.clone())
                .with_no_client_auth();
        let refused = raw_status(&TlsConnector::from(Arc::new(bare)), addr).await;
        assert!(
            refused.is_err(),
            "a client with no certificate was answered: {refused:?}"
        );

        let (stranger_leaf, stranger_key) = mint_leaf("operator");
        let stranger = || TlsMaterial {
            certificate_chain: vec![stranger_leaf.clone()],
            private_key: PrivatePkcs8KeyDer::from(stranger_key.secret_pkcs8_der().to_vec()).into(),
            trust_roots: trusts_server.clone(),
        };
        let refused = raw_status(
            &crate::transport::tls::build_client_connector(stranger()).unwrap(),
            addr,
        )
        .await;
        assert!(
            refused.is_err(),
            "a client certificate from another CA was answered: {refused:?}"
        );
        let proposed = AdminClient::new(stranger(), addr, "localhost")
            .unwrap()
            .propose(acquire(NODE_A))
            .await;
        assert!(
            matches!(&proposed, Err(error) if !error.to_string().contains("handler reached")),
            "a command from a certificate of another CA must not reach the backend: {proposed:?}"
        );
        assert_eq!(
            handler.proposals.load(Ordering::SeqCst),
            0,
            "no command from an untrusted client reached the backend"
        );

        task.abort();
    }

    /// The rule that makes failover work: a data node drives its own lease
    /// without holding an operator credential.
    #[tokio::test]
    async fn a_node_may_drive_its_own_lease_over_the_wire() {
        let (client, handler, task) =
            live_endpoint(AdminAuthorizer::with_operators([]), &NODE_A.to_string()).await;

        let error = client.propose(acquire(NODE_A)).await.unwrap_err();
        // Reaching the handler IS the pass condition — the stub then refuses,
        // so a bare `is_err()` would prove nothing on its own.
        assert!(
            error.to_string().contains("handler reached"),
            "an authorized proposal must reach the backend: {error}"
        );
        assert_eq!(handler.proposals.load(Ordering::SeqCst), 1);

        task.abort();
    }

    fn release(as_holder: Option<Uuid>) -> MetadataCommand {
        let env = CommandEnvelope {
            request_id: Uuid::from_u128(2),
            issued_at_ms: 0,
        };
        match as_holder {
            Some(holder) => MetadataCommand::ReleaseRangeLeaseAsHolder {
                env,
                topic_uuid: Uuid::from_u128(7),
                range_uuid: Uuid::from_u128(8),
                holder_node_uuid: holder,
                expected_fencing_epoch: 3,
            },
            None => MetadataCommand::ReleaseRangeLease {
                env,
                topic_uuid: Uuid::from_u128(7),
                range_uuid: Uuid::from_u128(8),
                expected_fencing_epoch: 3,
            },
        }
    }

    /// #732: under an enforcing policy a data node hands its own range back
    /// at once, with the release that names it as the holder; another node's
    /// certificate is refused that release, and the holder-less release,
    /// which names no one, stays an operator's. Before this, a node's only
    /// release was the holder-less one, so its shutdown release was refused
    /// and its lease lapsed on its deadline.
    #[tokio::test]
    async fn a_node_may_release_its_own_lease_and_no_one_elses_over_the_wire() {
        let (client, handler, task) =
            live_endpoint(AdminAuthorizer::with_operators([]), &NODE_A.to_string()).await;

        let own = client.propose(release(Some(NODE_A))).await.unwrap_err();
        assert!(
            own.to_string().contains("handler reached"),
            "a node's release of its own lease must reach the backend: {own}"
        );
        assert_eq!(handler.proposals.load(Ordering::SeqCst), 1);

        let theirs = client.propose(release(Some(NODE_B))).await.unwrap_err();
        let message = theirs.to_string();
        assert!(message.contains("unauthorized"), "{message}");
        assert!(message.contains(&NODE_A.to_string()), "{message}");
        assert!(message.contains(&NODE_B.to_string()), "{message}");

        let anyones = client.propose(release(None)).await.unwrap_err();
        assert!(anyones.to_string().contains("unauthorized"), "{anyones}");
        assert_eq!(
            handler.proposals.load(Ordering::SeqCst),
            1,
            "a refused release must never reach the state machine"
        );

        task.abort();
    }

    /// #732: a node upgraded ahead of its metadata tier recognizes both ways
    /// the tier says it cannot record a holder's release yet - the gate below
    /// level 9, the codec of a tier that predates kind 41 - and nothing else,
    /// so an authorization refusal is never retried in the older form.
    #[test]
    fn a_refusal_of_a_holder_release_is_recognized_and_nothing_else_is() {
        let gate = crate::raft::ConsensusError::FeatureNotEnabled {
            needed: crate::command::HOLDER_RELEASE_FEATURE_LEVEL,
            enabled: 8,
        }
        .to_string();
        assert!(refuses_holder_release(&TransportError::Protocol(gate)));
        assert!(refuses_holder_release(&TransportError::Protocol(
            "unknown command kind tag 41".to_owned()
        )));
        for other in [
            TransportError::Protocol(
                crate::raft::ConsensusError::FeatureNotEnabled {
                    needed: crate::command::PROMOTE_UNPROVEN_FEATURE_LEVEL,
                    enabled: 7,
                }
                .to_string(),
            ),
            TransportError::Protocol("unknown command kind tag 40".to_owned()),
            TransportError::Protocol(
                "unauthorized: node aaaaaaaa may not act for bbbbbbbb".to_owned(),
            ),
            TransportError::Closed,
        ] {
            assert!(!refuses_holder_release(&other), "{other}");
        }
    }

    #[test]
    fn a_refusal_of_positions_is_recognized_and_nothing_else_is() {
        let gate = |needed, enabled| {
            let error = crate::raft::ConsensusError::FeatureNotEnabled { needed, enabled };
            TransportError::Protocol(error.to_string())
        };
        let level = crate::command::REPLICA_POSITIONS_FEATURE_LEVEL;
        assert!(refuses_replica_positions(&gate(level, level - 1)));
        assert!(refuses_replica_positions(&TransportError::Protocol(
            "unknown command kind tag 42".to_owned()
        )));
        for other in [
            gate(crate::command::HOLDER_RELEASE_FEATURE_LEVEL, 8),
            TransportError::Protocol("unknown command kind tag 41".to_owned()),
            TransportError::Protocol(
                "unauthorized: node aaaaaaaa may not act for bbbbbbbb".to_owned(),
            ),
            TransportError::TooLate("it waited for a voter".to_owned()),
            TransportError::Closed,
        ] {
            assert!(!refuses_replica_positions(&other), "{other}");
        }
    }

    /// The rule that makes it safe. One compromised node must not be able to
    /// fence every range in the cluster — and the proposal must not reach the
    /// state machine at all.
    #[tokio::test]
    async fn a_node_may_not_drive_another_nodes_lease_over_the_wire() {
        let (client, handler, task) =
            live_endpoint(AdminAuthorizer::with_operators([]), &NODE_A.to_string()).await;

        let error = client.propose(acquire(NODE_B)).await.unwrap_err();
        let message = error.to_string();
        assert!(message.contains("unauthorized"), "{message}");
        // Both node UUIDs, so a misconfigured node UUID — the likeliest cause —
        // is diagnosable from the error alone.
        assert!(message.contains(&NODE_A.to_string()), "{message}");
        assert!(message.contains(&NODE_B.to_string()), "{message}");
        assert_eq!(
            handler.proposals.load(Ordering::SeqCst),
            0,
            "a refused proposal must never reach the state machine"
        );

        task.abort();
    }

    /// Membership RPCs carry no command to classify, so they are gated by
    /// frame kind. A node certificate must not rewrite the cluster.
    #[tokio::test]
    async fn a_node_may_not_change_membership_over_the_wire() {
        let (client, handler, task) =
            live_endpoint(AdminAuthorizer::with_operators([]), &NODE_A.to_string()).await;

        for outcome in [
            client.init(vec![1, 2, 3]).await,
            client.add_learner(4).await,
            client.change_membership(vec![1, 2], false).await,
        ] {
            let message = outcome.unwrap_err().to_string();
            assert!(message.contains("unauthorized"), "{message}");
        }
        assert_eq!(
            handler.membership_changes.load(Ordering::SeqCst),
            0,
            "no membership RPC may reach the backend"
        );

        task.abort();
    }

    /// The connection survives a refusal: a client that overreaches once can
    /// continue with requests it is entitled to make, rather than being forced
    /// to re-handshake.
    #[tokio::test]
    async fn a_refusal_does_not_close_the_connection() {
        let (client, handler, task) =
            live_endpoint(AdminAuthorizer::with_operators([]), &NODE_A.to_string()).await;

        client.propose(acquire(NODE_B)).await.unwrap_err();
        let status = client
            .status()
            .await
            .expect("reads stay open after a refusal");
        assert_eq!(status.node_id, MetaNodeId(1));
        assert_eq!(handler.proposals.load(Ordering::SeqCst), 0);

        task.abort();
    }

    /// A configured operator retains the full surface.
    #[tokio::test]
    async fn a_configured_operator_may_change_membership_over_the_wire() {
        let (client, handler, task) = live_endpoint(
            AdminAuthorizer::with_operators(["ops-alice".to_owned()]),
            "ops-alice",
        )
        .await;

        let error = client
            .change_membership(vec![1, 2], false)
            .await
            .unwrap_err();
        assert!(
            error.to_string().contains("handler reached"),
            "an operator's membership change must reach the backend: {error}"
        );
        assert_eq!(handler.membership_changes.load(Ordering::SeqCst), 1);

        task.abort();
    }

    /// An unconfigured endpoint must behave exactly as it did before #238,
    /// over the real transport and not just in the policy unit tests.
    #[tokio::test]
    async fn an_unconfigured_endpoint_still_permits_everything() {
        let (client, handler, task) =
            live_endpoint(AdminAuthorizer::permissive(), &NODE_A.to_string()).await;

        // Acting for another node, and changing membership — both refused
        // under any policy, both permitted with none.
        client.propose(acquire(NODE_B)).await.unwrap_err();
        client
            .change_membership(vec![1, 2], false)
            .await
            .unwrap_err();
        assert_eq!(handler.proposals.load(Ordering::SeqCst), 1);
        assert_eq!(handler.membership_changes.load(Ordering::SeqCst), 1);

        task.abort();
    }

    /// A backend that commits every proposal at index 41 with `reply`, and
    /// accepts membership changes. Reads as [`CountingHandler`].
    struct CommittingHandler {
        reads: CountingHandler,
        reply: MetadataResponse,
    }

    impl CommittingHandler {
        fn replying(reply: MetadataResponse) -> Arc<Self> {
            Arc::new(Self {
                reads: CountingHandler::default(),
                reply,
            })
        }
    }

    #[async_trait]
    impl AdminHandler for CommittingHandler {
        async fn status(&self) -> TransportResult<AdminStatusResponse> {
            self.reads.status().await
        }
        async fn read_segment_placement(
            &self,
            request: AdminReadSegmentPlacementRequest,
        ) -> TransportResult<AdminReadSegmentPlacementResponse> {
            self.reads.read_segment_placement(request).await
        }
        async fn propose(&self, _: MetadataCommand) -> TransportResult<AdminProposeResponse> {
            Ok(AdminProposeResponse {
                log_id: super::super::wire::WireLogId { term: 3, index: 41 },
                response: self.reply.clone(),
            })
        }
        async fn init(&self, _: Vec<u64>) -> TransportResult<AdminMembershipResponse> {
            self.reads.init(Vec::new()).await
        }
        async fn add_learner(&self, node_id: u64) -> TransportResult<AdminMembershipResponse> {
            self.reads.add_learner(node_id).await
        }
        async fn change_membership(
            &self,
            voters: Vec<u64>,
            retain: bool,
        ) -> TransportResult<AdminMembershipResponse> {
            self.reads.change_membership(voters, retain).await
        }
        async fn read_range_lease(
            &self,
            request: AdminReadRangeLeaseRequest,
        ) -> TransportResult<AdminReadRangeLeaseResponse> {
            self.reads.read_range_lease(request).await
        }
    }

    fn create_topic(request_id: Uuid) -> MetadataCommand {
        MetadataCommand::CreateTopic {
            env: CommandEnvelope {
                request_id,
                issued_at_ms: 0,
            },
            name: "events.v1".to_owned(),
            topic_uuid: Uuid::from_u128(0x694),
            root_range_uuid: Uuid::from_u128(0x695),
        }
    }

    fn with_request_id(mut command: MetadataCommand, request_id: Uuid) -> MetadataCommand {
        if let MetadataCommand::AcquireRangeLease { env, .. } = &mut command {
            env.request_id = request_id;
        }
        command
    }

    /// #694: an operator's write is recorded at the edge with the identity
    /// its certificate carries, the outcome and the index it committed at.
    #[tokio::test]
    async fn an_operators_write_is_audited_at_the_edge_with_its_certificate_identity() {
        let audit = crate::audit::Recording::installed();
        let (client, _handler, task) = live_endpoint_with(
            AdminAuthorizer::with_operators(["ops-alice".to_owned()]),
            "ops-alice",
            CommittingHandler::replying(MetadataResponse::TopicCreated {
                topic_uuid: Uuid::from_u128(0x694),
                topic_epoch: 1,
                root_range_uuid: Uuid::from_u128(0x695),
            }),
        )
        .await;
        let request_id = Uuid::new_v4();
        client.propose(create_topic(request_id)).await.unwrap();
        let records = audit.for_request(request_id);
        assert_eq!(records.len(), 1, "exactly one edge record: {records:?}");
        let record = &records[0];
        assert_eq!(record.stage, crate::audit::AuditStage::Edge);
        assert_eq!(record.action, crate::audit::AuditAction::ClusterCreateTopic);
        assert_eq!(
            record.actor,
            crate::audit::AuditActor::Caller(AdminIdentity::Named("ops-alice".to_owned()))
        );
        assert_eq!(record.outcome, crate::audit::AuditOutcome::Success);
        assert_eq!(record.log_index, Some(41));
        assert!(record.params.contains(&("name", "events.v1".to_owned())));

        // Rejected by the state machine: a failure, with the reason.
        let (client, _handler, task2) = live_endpoint_with(
            AdminAuthorizer::with_operators(["ops-alice".to_owned()]),
            "ops-alice",
            CommittingHandler::replying(MetadataResponse::Rejected(
                crate::command::MetadataError::GenerationMismatch {
                    expected: 1,
                    actual: 2,
                },
            )),
        )
        .await;
        let request_id = Uuid::new_v4();
        client.propose(create_topic(request_id)).await.unwrap();
        let records = audit.for_request(request_id);
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].outcome, crate::audit::AuditOutcome::Failure);
        let reason = records[0].reason.as_deref().unwrap_or_default();
        assert!(
            reason.contains("rejected") && reason.contains("generation mismatch"),
            "{reason}"
        );
        task.abort();
        task2.abort();
    }

    /// A backend that remembers who each proposal was made for (#706).
    struct CallerRecordingHandler {
        inner: Arc<CommittingHandler>,
        callers: Mutex<Vec<ProposalCaller>>,
    }

    #[async_trait]
    impl AdminHandler for CallerRecordingHandler {
        async fn status(&self) -> TransportResult<AdminStatusResponse> {
            self.inner.status().await
        }
        async fn read_segment_placement(
            &self,
            request: AdminReadSegmentPlacementRequest,
        ) -> TransportResult<AdminReadSegmentPlacementResponse> {
            self.inner.read_segment_placement(request).await
        }
        async fn propose(&self, command: MetadataCommand) -> TransportResult<AdminProposeResponse> {
            self.inner.propose(command).await
        }
        async fn propose_as(
            &self,
            command: MetadataCommand,
            caller: &ProposalCaller,
        ) -> TransportResult<AdminProposeResponse> {
            self.callers.lock().unwrap().push(caller.clone());
            self.inner.propose(command).await
        }
        async fn init(&self, _: Vec<u64>) -> TransportResult<AdminMembershipResponse> {
            self.inner.init(Vec::new()).await
        }
        async fn add_learner(&self, node_id: u64) -> TransportResult<AdminMembershipResponse> {
            self.inner.add_learner(node_id).await
        }
        async fn change_membership(
            &self,
            voters: Vec<u64>,
            retain: bool,
        ) -> TransportResult<AdminMembershipResponse> {
            self.inner.change_membership(voters, retain).await
        }
        async fn read_range_lease(
            &self,
            request: AdminReadRangeLeaseRequest,
        ) -> TransportResult<AdminReadRangeLeaseResponse> {
            self.inner.read_range_lease(request).await
        }
    }

    /// #706: the identity and the address a proposal is made for come from
    /// the connection - the certificate the handshake verified and the socket
    /// - and a command that arrives already attributed is refused before
    /// authorization, with an audited refusal, and never reaches the handler.
    #[tokio::test]
    async fn the_actor_comes_from_the_connection_and_a_client_cannot_send_one() {
        let audit = crate::audit::Recording::installed();
        let handler = Arc::new(CallerRecordingHandler {
            inner: CommittingHandler::replying(MetadataResponse::TopicCreated {
                topic_uuid: Uuid::from_u128(0x694),
                topic_epoch: 1,
                root_range_uuid: Uuid::from_u128(0x695),
            }),
            callers: Mutex::new(Vec::new()),
        });
        let (client, handler, task) = live_endpoint_with(
            AdminAuthorizer::with_operators(["ops-alice".to_owned()]),
            "ops-alice",
            handler,
        )
        .await;
        client.propose(create_topic(Uuid::new_v4())).await.unwrap();
        assert_eq!(
            *handler.callers.lock().unwrap(),
            vec![ProposalCaller {
                identity: AdminIdentity::Named("ops-alice".to_owned()),
                peer: Some("127.0.0.1".parse().unwrap()),
            }]
        );

        // The same command, already attributed by the client to someone else.
        let request_id = Uuid::new_v4();
        let forged = MetadataCommand::Attributed {
            attribution: crate::command::Attribution {
                actor: crate::command::CommandActor::Named("ops-bob".to_owned()),
                peer: None,
                vouched_by: 1,
                recorded_at_ms: 0,
            },
            subject: Box::new(create_topic(request_id)),
        };
        let error = client.propose(forged).await.unwrap_err();
        assert!(
            error.to_string().contains("already attributed")
                && error.to_string().contains("Nothing was proposed"),
            "{error}"
        );
        assert_eq!(
            handler.callers.lock().unwrap().len(),
            1,
            "the forged command reached the handler"
        );
        let records = audit.for_request(request_id);
        assert_eq!(records.len(), 1, "{records:?}");
        assert_eq!(records[0].outcome, crate::audit::AuditOutcome::Refused);
        assert_eq!(
            records[0].actor,
            crate::audit::AuditActor::Caller(AdminIdentity::Named("ops-alice".to_owned())),
            "the refusal names the certificate, not the claimed actor"
        );
        task.abort();
    }

    /// #694: a refused write is audited whatever the command, naming the
    /// caller and the refusal, and saying nothing was proposed.
    #[tokio::test]
    async fn a_refused_write_is_audited_with_the_refusal_reason() {
        let audit = crate::audit::Recording::installed();
        let (client, _handler, task) =
            live_endpoint(AdminAuthorizer::with_operators([]), &NODE_A.to_string()).await;
        let request_id = Uuid::new_v4();
        client
            .propose(with_request_id(acquire(NODE_B), request_id))
            .await
            .unwrap_err();
        let records = audit.for_request(request_id);
        assert_eq!(records.len(), 1, "{records:?}");
        let record = &records[0];
        assert_eq!(record.outcome, crate::audit::AuditOutcome::Refused);
        assert_eq!(
            record.actor,
            crate::audit::AuditActor::Caller(AdminIdentity::Node(NODE_A))
        );
        assert!(record
            .params
            .contains(&("command", "AcquireRangeLease".to_owned())));
        let reason = record.reason.as_deref().unwrap_or_default();
        assert!(
            reason.contains(&NODE_A.to_string())
                && reason.contains(&NODE_B.to_string())
                && reason.contains("nothing was proposed"),
            "{reason}"
        );

        // A refused membership change too.
        client.add_learner(9_694_001).await.unwrap_err();
        let refused: Vec<_> = audit
            .all()
            .into_iter()
            .filter(|r| r.params.contains(&("node_id", "9694001".to_owned())))
            .collect();
        assert_eq!(refused.len(), 1, "{refused:?}");
        assert_eq!(
            refused[0].action,
            crate::audit::AuditAction::ClusterMembership
        );
        assert_eq!(refused[0].outcome, crate::audit::AuditOutcome::Refused);
        assert!(refused[0]
            .reason
            .as_deref()
            .unwrap_or_default()
            .contains("nothing was changed"));
        task.abort();
    }

    /// Review of #705: a follower that redirects a proposal to the leader
    /// writes no edge record (the leader writes the one that counts); a
    /// failure that leaves the outcome unknown says so.
    #[tokio::test]
    async fn a_redirect_writes_no_edge_record() {
        let audit = crate::audit::Recording::installed();
        let (client, _handler, task) = live_endpoint_with(
            AdminAuthorizer::permissive(),
            "ops-alice",
            Arc::new(NotLeaderHandler {
                leader: None,
                asked: AtomicUsize::new(0),
            }),
        )
        .await;
        let request_id = Uuid::new_v4();
        client.propose(create_topic(request_id)).await.unwrap_err();
        assert!(
            audit.for_request(request_id).is_empty(),
            "{:?}",
            audit.for_request(request_id)
        );
        task.abort();

        let (client, _handler, task) = live_endpoint_with(
            AdminAuthorizer::permissive(),
            "ops-alice",
            Arc::new(CountingHandler::default()),
        )
        .await;
        let request_id = Uuid::new_v4();
        client.propose(create_topic(request_id)).await.unwrap_err();
        let records = audit.for_request(request_id);
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].outcome, crate::audit::AuditOutcome::Failure);
        assert!(
            records[0]
                .reason
                .as_deref()
                .unwrap_or_default()
                .contains("outcome unknown"),
            "{:?}",
            records[0].reason
        );
        task.abort();
    }

    /// #694: a node's own lease command is authorized and NOT audited: it
    /// runs continuously and is recorded as a transition already.
    #[tokio::test]
    async fn a_nodes_own_lease_command_writes_no_audit_record() {
        let audit = crate::audit::Recording::installed();
        let (client, _handler, task) = live_endpoint_with(
            AdminAuthorizer::with_operators([]),
            &NODE_A.to_string(),
            CommittingHandler::replying(MetadataResponse::LeaseGranted { fencing_epoch: 3 }),
        )
        .await;
        let request_id = Uuid::new_v4();
        client
            .propose(with_request_id(acquire(NODE_A), request_id))
            .await
            .unwrap();
        assert!(audit.for_request(request_id).is_empty());
        task.abort();
    }

    /// #694: a write on a plaintext endpoint is recorded as anonymous: that
    /// nobody can be identified is the fact an auditor needs.
    #[tokio::test]
    async fn a_plaintext_write_is_audited_as_anonymous() {
        let audit = crate::audit::Recording::installed();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = AdminServer::plaintext(
            CommittingHandler::replying(MetadataResponse::Ack { generation: 1 })
                as Arc<dyn AdminHandler>,
            AdminAuthorizer::permissive(),
        )
        .unwrap();
        let task = tokio::spawn(async move {
            let _ = server.serve(listener).await;
        });
        tokio::time::sleep(Duration::from_millis(20)).await;
        let client = AdminClient::plaintext(vec![AdminCandidate {
            node_id: Some(MetaNodeId(1)),
            endpoint: addr,
            host: None,
            server_name: String::new(),
            plaintext: true,
        }])
        .unwrap();
        let request_id = Uuid::new_v4();
        client.propose(create_topic(request_id)).await.unwrap();
        let records = audit.for_request(request_id);
        assert_eq!(records.len(), 1);
        assert_eq!(
            records[0].actor,
            crate::audit::AuditActor::Caller(AdminIdentity::Anonymous)
        );
        task.abort();
    }

    #[test]
    fn truncate_error_respects_utf8_byte_bound() {
        // 'é' is two UTF-8 bytes; taking `max` chars would exceed the byte bound.
        let message = "é".repeat(MAX_ERROR_DETAIL_BYTES);
        let truncated = truncate_error(&message);
        assert!(truncated.len() <= MAX_ERROR_DETAIL_BYTES);
        assert!(truncated.is_char_boundary(truncated.len()));
    }

    #[test]
    fn resolve_endpoint_accepts_localhost_name() {
        let addr = resolve_endpoint("localhost:0").expect("localhost resolves");
        assert_eq!(addr.port(), 0);
    }

    // --- voters that do not serve (#727) -----------------------------------

    /// How one stub voter treats every request it is sent.
    enum Treats {
        /// Serves it.
        Serves,
        /// Serves it, but only after this long.
        ServesAfter(Duration),
        /// Answers with this error, which is not a redirect.
        Fails(&'static str),
        /// Refuses it for good, as a node does before it proposes anything.
        Refuses,
        /// Says it does not lead, and names this node.
        Names(Option<u64>),
        /// The same, but only after this long.
        NamesAfter(Duration, Option<u64>),
        /// Takes it and never answers.
        Hangs,
        /// Leads, and judges the age of a lease request as a metadata leader
        /// does: with the same function and the same words.
        JudgesAge,
        /// Wins an election at that time. Until then it redirects to node 1.
        LeadsFrom(tokio::time::Instant),
    }

    struct StubVoter {
        treats: Treats,
        reads: AtomicUsize,
        memberships: AtomicUsize,
        proposed: std::sync::Mutex<Vec<Uuid>>,
    }

    impl StubVoter {
        async fn treat<T>(&self, served: T) -> TransportResult<T> {
            match &self.treats {
                Treats::Serves => Ok(served),
                Treats::ServesAfter(wait) => {
                    tokio::time::sleep(*wait).await;
                    Ok(served)
                }
                Treats::Fails(why) => Err(TransportError::Protocol((*why).to_owned())),
                Treats::Refuses => Err(TransportError::Refused(
                    "refused; nothing was proposed".to_owned(),
                )),
                Treats::Names(leader) => Err(TransportError::NotLeader {
                    message: "not the metadata leader".to_owned(),
                    leader: leader.map(MetaNodeId),
                }),
                Treats::NamesAfter(wait, leader) => {
                    tokio::time::sleep(*wait).await;
                    Err(TransportError::NotLeader {
                        message: "not the metadata leader".to_owned(),
                        leader: leader.map(MetaNodeId),
                    })
                }
                Treats::Hangs => std::future::pending().await,
                Treats::JudgesAge => Ok(served),
                Treats::LeadsFrom(at) if tokio::time::Instant::now() >= *at => Ok(served),
                Treats::LeadsFrom(_) => Err(TransportError::NotLeader {
                    message: "not the metadata leader".to_owned(),
                    leader: Some(MetaNodeId(1)),
                }),
            }
        }

        fn proposed(&self) -> Vec<Uuid> {
            self.proposed.lock().unwrap().clone()
        }

        fn reads(&self) -> usize {
            self.reads.load(Ordering::SeqCst)
        }

        async fn membership(&self) -> TransportResult<AdminMembershipResponse> {
            self.memberships.fetch_add(1, Ordering::SeqCst);
            self.treat(AdminMembershipResponse {
                membership: Default::default(),
            })
            .await
        }
    }

    #[async_trait]
    impl AdminHandler for StubVoter {
        async fn status(&self) -> TransportResult<AdminStatusResponse> {
            self.reads.fetch_add(1, Ordering::SeqCst);
            self.treat(stub_status(MetaNodeId(1))).await
        }
        async fn propose(&self, command: MetadataCommand) -> TransportResult<AdminProposeResponse> {
            self.proposed
                .lock()
                .unwrap()
                .push(command.envelope().request_id);
            if matches!(self.treats, Treats::JudgesAge) {
                let skew = command
                    .lease_clock_skew(wall_ms())
                    .expect("a lease request");
                if !skew.is_within_bound() {
                    let refusal = crate::raft::ConsensusError::ClockSkew {
                        skew_ms: skew.skew_ms,
                        bound_ms: skew.bound_ms,
                    };
                    return Err(TransportError::Protocol(refusal.to_string()));
                }
            }
            self.treat(AdminProposeResponse {
                log_id: WireLogId { term: 1, index: 1 },
                response: MetadataResponse::LeaseGranted { fencing_epoch: 7 },
            })
            .await
        }
        async fn init(&self, _: Vec<u64>) -> TransportResult<AdminMembershipResponse> {
            self.membership().await
        }
        async fn add_learner(&self, _: u64) -> TransportResult<AdminMembershipResponse> {
            self.membership().await
        }
        async fn change_membership(
            &self,
            _: Vec<u64>,
            _: bool,
        ) -> TransportResult<AdminMembershipResponse> {
            self.membership().await
        }
        async fn read_range_lease(
            &self,
            _: AdminReadRangeLeaseRequest,
        ) -> TransportResult<AdminReadRangeLeaseResponse> {
            self.reads.fetch_add(1, Ordering::SeqCst);
            self.treat(AdminReadRangeLeaseResponse {
                found: true,
                range_generation: 0,
                fencing_epoch: 7,
                lease: None,
                read_at_applied_index: 1,
            })
            .await
        }
        async fn read_segment_placement(
            &self,
            _: AdminReadSegmentPlacementRequest,
        ) -> TransportResult<AdminReadSegmentPlacementResponse> {
            unreachable!("no test here reads a placement")
        }
    }

    /// Plaintext stub voters with node ids 1, 2, ..., and a client that lists
    /// them in that order.
    struct StubTier {
        voters: Vec<Arc<StubVoter>>,
        addresses: Vec<(u64, SocketAddr)>,
        tasks: Vec<tokio::task::JoinHandle<()>>,
    }

    impl StubTier {
        async fn of(treatments: Vec<Treats>) -> Self {
            let mut tier = Self {
                voters: Vec::new(),
                addresses: Vec::new(),
                tasks: Vec::new(),
            };
            for (id, treats) in (1..).zip(treatments) {
                let voter = Arc::new(StubVoter {
                    treats,
                    reads: AtomicUsize::new(0),
                    memberships: AtomicUsize::new(0),
                    proposed: Default::default(),
                });
                let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                tier.addresses.push((id, listener.local_addr().unwrap()));
                let server = AdminServer::plaintext(
                    Arc::clone(&voter) as Arc<dyn AdminHandler>,
                    AdminAuthorizer::permissive(),
                )
                .unwrap();
                tier.tasks.push(tokio::spawn(async move {
                    let _ = server.serve(listener).await;
                }));
                tier.voters.push(voter);
            }
            tier
        }

        fn client(&self) -> AdminClient {
            candidates(&self.addresses)
        }

        fn reads(&self) -> Vec<usize> {
            self.voters.iter().map(|voter| voter.reads()).collect()
        }
    }

    impl Drop for StubTier {
        fn drop(&mut self) {
            for task in &self.tasks {
                task.abort();
            }
        }
    }

    /// An address where nobody answers for as long as the socket is held: it is
    /// bound, so nobody else gets the port, and does not listen. Linux refuses a
    /// connection to it. On macOS the connection runs into its timeout.
    fn closed_address() -> (SocketAddr, tokio::net::TcpSocket) {
        let socket = tokio::net::TcpSocket::new_v4().unwrap();
        socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
        (socket.local_addr().unwrap(), socket)
    }

    /// An address where every connection breaks once a request is on it.
    async fn breaking_address() -> (SocketAddr, tokio::task::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let task = tokio::spawn(async move {
            while let Ok((mut taken, _)) = listener.accept().await {
                let _ = read_frame(&mut taken).await;
            }
        });
        (address, task)
    }

    /// How long a client with the default pace waits before it asks another
    /// voter beside a silent one.
    const S: Duration = Duration::from_secs(1);

    /// Far more than any request here needs, so that only a client that never
    /// gets there reaches it.
    const PATIENCE: Duration = Duration::from_secs(30);

    async fn lease_read(client: &AdminClient) -> TransportResult<AdminReadRangeLeaseResponse> {
        tokio::time::timeout(
            PATIENCE,
            client.read_range_lease(Uuid::from_u128(7), Uuid::from_u128(8)),
        )
        .await
        .expect("the client stayed with a voter that does not serve it")
    }

    async fn lease_proposal(client: &AdminClient) -> TransportResult<AdminProposeResponse> {
        tokio::time::timeout(PATIENCE, client.propose(acquire(NODE_A)))
            .await
            .expect("the client stayed with a voter that does not serve it")
    }

    /// The voter a client asks first accepts the connection and never
    /// answers, and the follower asked next names that very voter. The leader
    /// is reached all the same, and the next request goes straight to it.
    #[tokio::test]
    async fn a_voter_that_never_answers_is_passed_over_although_a_hint_names_it() {
        let tier = StubTier::of(vec![Treats::Hangs, Treats::Names(Some(1)), Treats::Serves]).await;
        let client = tier.client();
        assert_eq!(lease_read(&client).await.unwrap().fencing_epoch, 7);
        assert_eq!(tier.reads(), [1, 1, 1]);
        lease_proposal(&client).await.unwrap();
        lease_read(&client).await.unwrap();
        assert_eq!(tier.reads(), [1, 1, 2], "the leader is asked first now");
    }

    /// The voter answers, but only with what a stopped Raft core or a leader
    /// without a quorum says. That is not an answer to stay with.
    #[tokio::test]
    async fn a_voter_that_answers_only_errors_is_passed_over() {
        for error in [
            "raft stopped",
            "panicked",
            "when Write Logs: no space left on device",
            "not enough for a quorum, cluster: voters:[{1,2,3}], got: {1}",
        ] {
            let tier = StubTier::of(vec![
                Treats::Fails(error),
                Treats::Names(Some(1)),
                Treats::Serves,
            ])
            .await;
            let client = tier.client();
            lease_proposal(&client).await.unwrap();
            lease_read(&client).await.unwrap();
            assert_eq!(tier.reads(), [0, 0, 1], "{error}: the leader is known");
            let client = tier.client();
            lease_read(&client).await.unwrap();
            assert_eq!(tier.reads(), [1, 1, 2], "{error}");
        }
    }

    /// Nobody leads and the hints go round in circles: each voter is asked
    /// once per request, and the one that the last answer names once more. The
    /// request ends, and the error is the one that says something, not the last
    /// redirect.
    #[tokio::test]
    async fn a_hint_loop_ends_with_one_voter_asked_once_more() {
        let tier = StubTier::of(vec![
            Treats::Fails("raft stopped"),
            Treats::Names(Some(3)),
            Treats::Names(Some(2)),
        ])
        .await;
        let error = lease_read(&tier.client()).await.unwrap_err();
        assert!(error.to_string().contains("raft stopped"), "{error}");
        assert_eq!(tier.reads(), [1, 2, 1]);
        // And with nobody else to ask, one that names itself.
        let tier = StubTier::of(vec![Treats::Names(Some(1))]).await;
        let error = lease_read(&tier.client()).await.unwrap_err();
        assert!(matches!(error, TransportError::NotLeader { .. }), "{error}");
        assert_eq!(tier.reads(), [1]);
    }

    /// The endpoint a node is configured with has no id and is listed again
    /// among the peers. A voter that hangs is asked once, not under each name.
    #[tokio::test]
    async fn a_voter_listed_twice_is_asked_once() {
        let tier = StubTier::of(vec![Treats::Hangs, Treats::Serves]).await;
        let mut listed = vec![(1, tier.addresses[0].1)];
        listed.extend(&tier.addresses);
        let mut client = candidates(&listed);
        client.candidates[0].node_id = None;
        lease_read(&client).await.unwrap();
        assert_eq!(tier.reads(), [1, 1]);
    }

    /// A leader that is slow is still the leader. The voters asked beside it
    /// only redirect or refuse, and its answer is the one that counts: it may
    /// have committed what another voter says was never proposed.
    #[tokio::test]
    async fn a_slow_leader_keeps_its_request() {
        let slow = || Treats::ServesAfter(S * 2 + S / 2);
        for beside in [Treats::Names(Some(1)), Treats::Refuses] {
            let tier = StubTier::of(vec![slow(), beside]).await;
            let changes = Arc::new(std::sync::Mutex::new(Vec::new()));
            let seen = Arc::clone(&changes);
            let client = tier.client().on_voter_change(Arc::new(move |change| {
                seen.lock().unwrap().push(change.clone());
            }));
            let granted = lease_proposal(&client).await.unwrap();
            assert_eq!(
                granted.response,
                MetadataResponse::LeaseGranted { fencing_epoch: 7 }
            );
            assert_eq!(tier.voters[0].proposed().len(), 1);
            // A second time only to see whether it leads by now.
            let beside = tier.voters[1].proposed().len();
            assert!((1..=2).contains(&beside), "asked {beside} times");
            let changes = changes.lock().unwrap();
            assert!(changes.is_empty(), "the leader did not change: {changes:?}");
        }
    }

    /// A proposal that is sent to a second voter carries the request id it
    /// had at the first, which is what keeps it from being applied twice.
    #[tokio::test]
    async fn a_proposal_goes_to_the_next_voter_under_the_same_request_id() {
        let tier = StubTier::of(vec![Treats::Hangs, Treats::Serves]).await;
        lease_proposal(&tier.client()).await.unwrap();
        let first = tier.voters[0].proposed.lock().unwrap().clone();
        assert_eq!(first, [Uuid::from_u128(1)]);
        assert_eq!(first, *tier.voters[1].proposed.lock().unwrap());
    }

    /// Bootstrap and membership changes are outside the request-id table: an
    /// error, or a long wait, does not send them to a second voter.
    #[tokio::test]
    async fn a_membership_change_is_not_sent_to_a_second_voter() {
        let tier = StubTier::of(vec![Treats::Fails("raft stopped"), Treats::Serves]).await;
        let client = tier.client();
        client.init(vec![1, 2]).await.unwrap_err();
        client.add_learner(3).await.unwrap_err();
        client
            .change_membership(vec![1, 2], false)
            .await
            .unwrap_err();
        assert_eq!(tier.voters[0].memberships.load(Ordering::SeqCst), 3);
        assert_eq!(tier.voters[1].memberships.load(Ordering::SeqCst), 0);

        let slow = Treats::ServesAfter(S * 2);
        let tier = StubTier::of(vec![slow, Treats::Serves]).await;
        tier.client().add_learner(3).await.unwrap();
        assert_eq!(tier.voters[1].memberships.load(Ordering::SeqCst), 0);

        // Voters that name each other each get it once. A read goes to the
        // first of them again.
        let tier = StubTier::of(vec![Treats::Names(Some(2)), Treats::Names(Some(1))]).await;
        tier.client().add_learner(3).await.unwrap_err();
        for voter in &tier.voters {
            assert_eq!(voter.memberships.load(Ordering::SeqCst), 1);
        }
    }

    /// A caller whose own deadline is shorter than the client's patience
    /// cancels every request. It still gets past the voter that hangs.
    #[tokio::test]
    async fn requests_cancelled_early_still_get_past_a_silent_voter() {
        let tier = StubTier::of(vec![Treats::Hangs, Treats::Serves]).await;
        let client = tier.client();
        let budget = S * 2 / 5;
        let mut rounds = 0;
        while tokio::time::timeout(
            budget,
            client.read_range_lease(Uuid::from_u128(7), Uuid::from_u128(8)),
        )
        .await
        .is_err()
        {
            rounds += 1;
            assert!(rounds < 50, "every round asked the silent voter again");
        }
        assert!(tier.voters[1].reads() > 0);
    }

    /// Each change of voter is told once, with the reason and both addresses.
    #[tokio::test]
    async fn a_change_of_voter_is_reported_once_with_its_reason() {
        for (treats, reason) in [
            (Treats::Hangs, PassedOver::NoAnswer),
            (Treats::Fails("raft stopped"), PassedOver::Error),
            (Treats::Names(Some(2)), PassedOver::NotLeader),
        ] {
            let tier = StubTier::of(vec![treats, Treats::Serves]).await;
            let changes = Arc::new(std::sync::Mutex::new(Vec::new()));
            let seen = Arc::clone(&changes);
            let client = tier.client().on_voter_change(Arc::new(move |change| {
                seen.lock().unwrap().push(change.clone());
            }));
            for _ in 0..3 {
                lease_read(&client).await.unwrap();
            }
            let changes = changes.lock().unwrap();
            assert_eq!(changes.len(), 1, "{changes:?}");
            assert_eq!(changes[0].reason, reason);
            assert_eq!(changes[0].from, tier.addresses[0].1);
            assert_eq!(changes[0].to, tier.addresses[1].1);
            assert!(!changes[0].detail.is_empty());
        }
    }

    /// Without a leader, a caller that asks again at once is slowed down. The
    /// bound holds however slow the machine is: the pauses are lower bounds.
    #[tokio::test]
    async fn a_cluster_without_a_leader_is_not_hammered() {
        let tier = StubTier::of(vec![
            Treats::Names(None),
            Treats::Names(None),
            Treats::Names(None),
        ])
        .await;
        let client = tier.client();
        let began = tokio::time::Instant::now();
        for _ in 0..4 {
            lease_read(&client).await.unwrap_err();
        }
        // 125 + 250 + 500 ms, the shortest first three pauses.
        assert!(began.elapsed() >= Duration::from_millis(875));
        assert_eq!(tier.reads(), [4, 4, 4]);
    }

    fn wall_ms() -> i64 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as i64
    }

    /// A request for the default lease, made `ahead_ms` from now.
    fn lease_request(ahead_ms: i64) -> MetadataCommand {
        MetadataCommand::RenewRangeLease {
            env: CommandEnvelope {
                request_id: Uuid::new_v4(),
                issued_at_ms: wall_ms() + ahead_ms,
            },
            topic_uuid: Uuid::from_u128(7),
            range_uuid: Uuid::from_u128(8),
            holder_node_uuid: NODE_A,
            expected_fencing_epoch: 7,
            lease_duration_ms: 15_000,
        }
    }

    async fn proposal(
        client: &AdminClient,
        command: MetadataCommand,
    ) -> TransportResult<AdminProposeResponse> {
        tokio::time::timeout(PATIENCE, client.propose(command))
            .await
            .expect("the client stayed with a voter that does not serve it")
    }

    /// The copy of a lease request that goes to the next voter is as old as the
    /// wait for the first one, which at the default lease is all the age the
    /// leader takes. The client says so at once instead of waiting on for the
    /// silent voter, and a new request is granted by the first voter asked.
    #[tokio::test]
    async fn a_lease_request_that_got_too_old_on_the_way_is_handed_back_to_be_made_again() {
        let tier = StubTier::of(vec![Treats::Hangs, Treats::JudgesAge]).await;
        let client = tier.client();
        let began = tokio::time::Instant::now();
        let error = proposal(&client, lease_request(0)).await.unwrap_err();
        assert!(matches!(error, TransportError::TooLate(_)), "{error:?}");
        assert!(
            began.elapsed() < ANSWER_DEADLINE / 2,
            "it waited for the silent voter: {:?}",
            began.elapsed()
        );
        proposal(&client, lease_request(0)).await.unwrap();
        assert_eq!(tier.voters[0].proposed().len(), 1, "the silent one is left");
        assert_eq!(tier.voters[1].proposed().len(), 2);
    }

    /// Only age that the client caused is handed back. A clock that is wrong,
    /// a request too far ahead, and a server that words its refusal another
    /// way are what the caller hears about, in the server's words.
    #[tokio::test]
    async fn no_other_refusal_of_a_lease_request_is_taken_for_its_age() {
        const HOUR_MS: i64 = 3_600_000;
        let other_words = "lease request refused: it is 1200 ms old";
        let tier = |leader| StubTier::of(vec![Treats::Names(Some(2)), leader]);
        // Asked late, after the redirect of the first voter.
        for (tier, request, says) in [
            (
                tier(Treats::JudgesAge).await,
                lease_request(HOUR_MS),
                "ahead of",
            ),
            (
                tier(Treats::Fails(other_words)).await,
                lease_request(0),
                other_words,
            ),
        ] {
            let error = proposal(&tier.client(), request).await.unwrap_err();
            let TransportError::Protocol(message) = error else {
                panic!("{error:?}");
            };
            assert!(message.contains(says), "{message}");
            assert!(message.starts_with("lease request refused"), "{message}");
        }
        // Asked first: this age is the clock's, and making it again is no help.
        let tier = StubTier::of(vec![Treats::JudgesAge]).await;
        let error = proposal(&tier.client(), lease_request(-HOUR_MS))
            .await
            .unwrap_err();
        assert!(matches!(error, TransportError::Protocol(_)), "{error:?}");
        assert!(
            error.to_string().contains("fix the node's clock"),
            "{error}"
        );
    }

    /// Node 2 was restarted at the address node 1 had, and the client has not
    /// looked node 1 up since. Node 2 answers there and names node 1: that
    /// entry must not count as asked, or nobody ever looks it up again.
    #[tokio::test]
    async fn a_leader_whose_old_address_another_voter_has_is_found_again() {
        for first_id in [Some(MetaNodeId(2)), None] {
            let tier = StubTier::of(vec![Treats::Serves, Treats::Names(Some(1))]).await;
            let (leader_at, other_at) = (tier.addresses[0].1, tier.addresses[1].1);
            let mut client = candidates(&[(2, other_at), (1, other_at)]);
            client.candidates[0].node_id = first_id;
            client.candidates[1].host = Some(leader_at.to_string());
            let mut requests = 0;
            while lease_read(&client).await.is_err() {
                requests += 1;
                assert!(
                    requests < 5,
                    "node 1 leads and was never looked up again (first entry: {first_id:?})"
                );
            }
        }
    }

    /// The leader hangs, and the others still name it when they are first
    /// asked: they notice a little later. The request that is waiting finds the
    /// new leader, without the caller having to start again. `leader` and
    /// `hangs` are places in the client's list.
    async fn elected_while_a_request_waits(leader: usize, hangs: usize) {
        for (elected_after, most) in [(S * 3 / 2, 3), (S * 4, 6)] {
            let elected = tokio::time::Instant::now() + elected_after;
            let treats = (0..3).map(|voter| match voter {
                _ if voter == leader => Treats::LeadsFrom(elected),
                _ if voter == hangs => Treats::Hangs,
                _ => Treats::Names(Some(1)),
            });
            let tier = StubTier::of(treats.collect()).await;
            lease_read(&tier.client()).await.unwrap();
            // One at a time, and not over and over.
            let mut reads = tier.reads();
            assert_eq!(reads.remove(hangs), 1);
            assert!(reads.iter().all(|reads| *reads <= most), "{reads:?}");
        }
    }

    /// Voter 1 redirects and then wins the election, and another one names it.
    /// The third is down. Whichever of the two answers last, the request goes to
    /// voter 1 once more: the caller was told that nobody leads after an answer
    /// that said who does.
    #[tokio::test]
    async fn a_voter_that_is_named_after_it_redirected_is_asked_once_more() {
        for down in [1, 2] {
            let elected = tokio::time::Instant::now() + S / 4;
            let names_it = || Treats::NamesAfter(S / 2, Some(1));
            let mut tier =
                StubTier::of(vec![Treats::LeadsFrom(elected), names_it(), names_it()]).await;
            let (closed, _held) = closed_address();
            tier.addresses[down].1 = closed;
            lease_read(&tier.client()).await.unwrap();
            let mut reads = tier.reads();
            assert_eq!(reads.remove(down), 0);
            assert_eq!(reads, [2, 1], "voter {} is down", down + 1);
        }

        // Once: if it still does not lead, the caller hears that nobody does.
        let tier = StubTier::of(vec![
            Treats::Names(Some(2)),
            Treats::NamesAfter(S / 2, Some(1)),
        ])
        .await;
        let error = lease_read(&tier.client()).await.unwrap_err();
        assert!(matches!(error, TransportError::NotLeader { .. }), "{error}");
        assert_eq!(tier.reads(), [2, 1]);
    }

    #[tokio::test]
    async fn an_election_that_ends_while_a_request_waits_serves_that_request() {
        elected_while_a_request_waits(1, 0).await;
    }

    /// After a request that was lost, the next one starts at a follower, and
    /// that one can be the next leader.
    #[tokio::test]
    async fn an_election_won_by_the_voter_asked_first_serves_that_request() {
        tokio::join!(
            elected_while_a_request_waits(0, 1),
            elected_while_a_request_waits(0, 2)
        );
    }

    /// Nobody leads, the first voter is down, and the others are slow to say
    /// that they do not lead. Each answers while another is being asked again,
    /// so they could go on for ever; a caller without a deadline must hear that
    /// nobody leads. The bound is the one the loop states.
    async fn slow_redirects_end(voters: u32) {
        let slow = |id: u32| {
            let next = u64::from(id % voters + 1);
            Treats::NamesAfter(S * 8 / 5, Some(next))
        };
        let mut tier = StubTier::of((1..=voters).map(slow).collect()).await;
        let (closed, _held) = closed_address();
        tier.addresses[0].1 = closed;
        let began = tokio::time::Instant::now();
        let error = lease_read(&tier.client()).await.unwrap_err();
        assert!(matches!(error, TransportError::NotLeader { .. }), "{error}");
        let (took, longest) = (began.elapsed(), walk_tests::longest(voters as usize, false));
        assert!(took < longest, "{took:?}, and {longest:?} is the longest");
        let reads = tier.reads();
        assert!(reads.iter().all(|reads| *reads <= 3), "{reads:?}");
    }

    #[tokio::test]
    async fn slow_redirects_of_three_voters_end() {
        slow_redirects_end(3).await;
    }

    #[tokio::test]
    async fn slow_redirects_of_five_voters_end() {
        slow_redirects_end(5).await;
    }

    /// One voter never answers and nobody leads: the others are asked again
    /// while there is hope for its answer, and then the request ends.
    #[tokio::test]
    async fn a_request_ends_when_the_silent_voter_is_given_up() {
        let tier = StubTier::of(vec![
            Treats::Hangs,
            Treats::Names(Some(3)),
            Treats::Names(Some(2)),
        ])
        .await;
        let began = tokio::time::Instant::now();
        let error = lease_read(&tier.client()).await.unwrap_err();
        assert!(matches!(error, TransportError::NotLeader { .. }), "{error}");
        let took = began.elapsed();
        assert!(took >= ANSWER_DEADLINE && took < walk_tests::longest(3, false));
        let reads = tier.reads();
        assert_eq!(reads[0], 1, "{reads:?}");
        assert!(reads[1] <= 11 && reads[2] <= 11, "{reads:?}");
    }

    /// The configured endpoint has no id and is listed again among the peers,
    /// as the chart does it, and that voter leads but is slow. The follower
    /// asked beside it names it by its id: it has the request already. The same
    /// when it hangs and the third voter leads by now.
    #[tokio::test]
    async fn a_slow_leader_that_is_listed_twice_gets_one_copy() {
        for (first, third) in [
            (Treats::ServesAfter(S * 5 / 2), Treats::Names(Some(1))),
            (Treats::Hangs, Treats::Serves),
        ] {
            let tier = StubTier::of(vec![first, Treats::Names(Some(1)), third]).await;
            let mut listed = vec![(1, tier.addresses[0].1)];
            listed.extend(&tier.addresses);
            let mut client = candidates(&listed);
            client.candidates[0].node_id = None;
            lease_proposal(&client).await.unwrap();
            assert_eq!(tier.voters[0].proposed().len(), 1);
        }
    }

    /// The entry a follower names seems to be the voter that is still pending,
    /// and is held back. The pending one fails, so that was a guess: the named
    /// one is asked after all, in the same request.
    #[tokio::test]
    async fn a_named_voter_is_asked_when_the_one_it_was_taken_for_fails() {
        let tier = StubTier::of(vec![Treats::Serves, Treats::Names(Some(1))]).await;
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let shared = listener.local_addr().unwrap();
        let leader = tier.addresses[0].1;
        let first_breaks = tokio::spawn(async move {
            let (mut taken, _) = listener.accept().await.unwrap();
            let _ = read_frame(&mut taken).await;
            tokio::time::sleep(S * 3 / 2).await;
            drop(taken);
            while let Ok((mut client, _)) = listener.accept().await {
                let mut leader = tokio::net::TcpStream::connect(leader).await.unwrap();
                let _ = tokio::io::copy_bidirectional(&mut client, &mut leader).await;
            }
        });
        let mut client = candidates(&[(1, shared), (1, shared), (2, tier.addresses[1].1)]);
        client.candidates[0].node_id = None;
        lease_read(&client).await.unwrap();
        assert_eq!(tier.voters[0].reads(), 1);
        first_breaks.abort();
    }

    /// A membership change whose connection broke may have started, and a second
    /// voter could not tell. One whose voter was never reached goes on.
    #[tokio::test]
    async fn a_membership_change_stops_at_a_broken_connection() {
        let mut tier = StubTier::of(vec![Treats::Serves, Treats::Serves]).await;
        let (breaks, task) = breaking_address().await;
        tier.tasks.push(task);
        tier.addresses[0].1 = breaks;
        let changed = tier.client().change_membership(vec![1, 2], false).await;
        let error = changed.unwrap_err().to_string();
        assert!(error.contains("the change may have started"), "{error}");
        assert_eq!(tier.voters[1].memberships.load(Ordering::SeqCst), 0);

        let (closed, _held) = closed_address();
        tier.addresses[0].1 = closed;
        let changed = tier.client().change_membership(vec![1, 2], false).await;
        changed.unwrap();
        assert_eq!(tier.voters[1].memberships.load(Ordering::SeqCst), 1);
    }

    /// One attempt to report a promotion has a quarter of the renew interval,
    /// and the first voter hangs. The attempt reaches the next one.
    #[tokio::test]
    async fn a_quarter_of_a_round_reaches_the_second_voter() {
        let tier = StubTier::of(vec![Treats::Hangs, Treats::Serves]).await;
        let renew = Duration::from_secs(4);
        let pace = VoterPace::of_lease(renew * 3, renew, renew / 4);
        let client = tier.client().paced(pace);
        tokio::time::timeout(renew / 4, client.propose(acquire(NODE_A)))
            .await
            .expect("the attempt ended just as the next voter was asked")
            .unwrap();
    }

    /// The first voter may have applied the proposal: its connection broke
    /// with the request on it, or its core stopped. A second voter's refusal is
    /// then not the whole answer, and "nothing was done" would be wrong. The
    /// next proposal goes to the voter that judged this one.
    #[tokio::test]
    async fn a_refusal_after_a_lost_answer_says_that_the_outcome_is_unknown() {
        for breaks in [true, false] {
            let mut tier = StubTier::of(vec![Treats::Fails("raft stopped"), Treats::Refuses]).await;
            if breaks {
                let (breaking, task) = breaking_address().await;
                tier.addresses[0].1 = breaking;
                tier.tasks.push(task);
            }
            let client = tier.client();
            let error = lease_proposal(&client).await.unwrap_err().to_string();
            for said in [
                "may or may not have been applied",
                "refused; nothing was proposed",
            ] {
                assert!(error.contains(said), "breaks: {breaks}: {error}");
            }
            let error = lease_proposal(&client).await.unwrap_err().to_string();
            assert_eq!(error, "refused; nothing was proposed");
        }
        // A voter that only redirected applied nothing.
        let tier = StubTier::of(vec![Treats::Names(Some(2)), Treats::Refuses]).await;
        let error = lease_proposal(&tier.client())
            .await
            .unwrap_err()
            .to_string();
        assert_eq!(error, "refused; nothing was proposed");
    }

    /// A healthy leader on a link slower than the client's patience: every
    /// answer is late, and every one is taken. It stays the first to be asked,
    /// nothing calls it silent, nothing waits, and the other voter is asked
    /// no more than the waiting explains.
    #[tokio::test]
    async fn a_leader_on_a_slow_link_costs_only_redirects() {
        const REQUESTS: usize = 6;
        let ms = Duration::from_millis;
        let pace = VoterPace::of_lease(ms(1_000), ms(300), ms(50));
        let tier = StubTier::of(vec![
            Treats::ServesAfter(pace.silent_after * 2),
            Treats::Names(Some(1)),
        ])
        .await;
        let changes = Arc::new(AtomicUsize::new(0));
        let seen = Arc::clone(&changes);
        let client = tier
            .client()
            .paced(pace)
            .on_voter_change(Arc::new(move |_| {
                seen.fetch_add(1, Ordering::SeqCst);
            }));
        for request in 0..REQUESTS {
            lease_read(&client).await.unwrap();
            assert_eq!(
                client
                    .voters
                    .lock()
                    .unwrap()
                    .begin(tokio::time::Instant::now()),
                Ok((0, 0)),
                "after request {request} the leader is asked first, and at once"
            );
        }
        assert_eq!(changes.load(Ordering::SeqCst), 0);
        assert_eq!(tier.voters[0].reads(), REQUESTS);
        assert!(
            tier.voters[1].reads() >= REQUESTS / 2,
            "it was asked beside"
        );
    }
}
