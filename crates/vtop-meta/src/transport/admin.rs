//! Admin/control surface over VTPM mTLS.
//!
//! Operators (and `vtopctl meta`) talk to a single admin endpoint that forwards
//! status and propose requests through the [`crate::raft::consensus::Consensus`]
//! façade. Openraft types never cross this boundary.

use super::authz::{AdminAuthorizer, AdminIdentity, Refusal};
use super::limit::{ConnectionLimit, DEFAULT_MAX_ADMIN_CONNECTIONS};
use super::maybe_tls::{judge_dialect, tls_handshake_hint, DialectVerdict, MaybeTls};
use super::tls::{server_name, TlsMaterial};
use super::wire::{
    read_frame, write_frame, AdminAddLearnerRequest, AdminChangeMembershipRequest,
    AdminClusterChange, AdminClusterChangeRequest, AdminError, AdminInitRequest,
    AdminMembershipResponse, AdminProposeRequest, AdminProposeResponse,
    AdminReadGroupCursorRequest, AdminReadGroupCursorResponse,
    AdminReadPromotionAttestationRequest, AdminReadPromotionAttestationResponse,
    AdminReadRangeLeaseRequest, AdminReadRangeLeaseResponse, AdminReadRangeReplicaSetRequest,
    AdminReadRangeReplicaSetResponse, AdminReadRangeTransitionsRequest,
    AdminReadRangeTransitionsResponse, AdminReadSegmentPlacementRequest,
    AdminReadSegmentPlacementResponse, AdminStatusRequest, AdminStatusResponse, NotLeaderHint,
    TransportError, TransportResult, VtpmFrame, WireLogId, KIND_ADMIN_ADD_LEARNER_REQ,
    KIND_ADMIN_CHANGE_MEMBERSHIP_REQ, KIND_ADMIN_CLUSTER_CHANGE_REQ, KIND_ADMIN_ERROR,
    KIND_ADMIN_INIT_REQ, KIND_ADMIN_MEMBERSHIP_RESP, KIND_ADMIN_PROPOSE_REQ,
    KIND_ADMIN_PROPOSE_RESP, KIND_ADMIN_READ_GROUP_CURSOR_REQ, KIND_ADMIN_READ_GROUP_CURSOR_RESP,
    KIND_ADMIN_READ_PROMOTION_ATTESTATION_REQ, KIND_ADMIN_READ_PROMOTION_ATTESTATION_RESP,
    KIND_ADMIN_READ_RANGE_LEASE_REQ, KIND_ADMIN_READ_RANGE_LEASE_RESP,
    KIND_ADMIN_READ_RANGE_REPLICA_SET_REQ, KIND_ADMIN_READ_RANGE_REPLICA_SET_RESP,
    KIND_ADMIN_READ_RANGE_TRANSITIONS_REQ, KIND_ADMIN_READ_RANGE_TRANSITIONS_RESP,
    KIND_ADMIN_READ_SEGMENT_PLACEMENT_REQ, KIND_ADMIN_READ_SEGMENT_PLACEMENT_RESP,
    KIND_ADMIN_STATUS_REQ, KIND_ADMIN_STATUS_RESP,
};
use crate::command::{MetadataCommand, MetadataResponse};
use crate::keys::MetaNodeId;
use async_trait::async_trait;
use std::net::{SocketAddr, ToSocketAddrs};
use std::sync::{Arc, Mutex};
use tokio::net::{TcpListener, TcpStream};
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
                .with_handshake_deadline(self.limit.handshake_deadline()),
        );
        self
    }

    /// Close a connection that has not sent its first request within
    /// `deadline` of accept (default
    /// [`super::limit::DEFAULT_HANDSHAKE_DEADLINE`]), so a silent socket
    /// cannot hold a slot.
    pub fn with_handshake_deadline(mut self, deadline: std::time::Duration) -> Self {
        self.limit = Arc::new(
            ConnectionLimit::meta_admin(self.limit.max()).with_handshake_deadline(deadline),
        );
        self
    }

    /// The cap and its refusal count, for the node's metrics.
    pub fn connection_limit(&self) -> Arc<ConnectionLimit> {
        Arc::clone(&self.limit)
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
            eprintln!(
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
            // Over the cap: closed now, before the handshake, and counted.
            let Some(slot) = self.limit.admit(peer) else {
                drop(tcp);
                continue;
            };
            let acceptor = self.acceptor.clone();
            let handler = Arc::clone(&self.handler);
            let authorizer = Arc::clone(&self.authorizer);
            let limit = Arc::clone(&self.limit);
            tokio::spawn(async move {
                let _slot = slot;
                let _ =
                    serve_admin_connection(acceptor, tcp, handler, authorizer, &limit, peer).await;
            });
        }
    }
}

async fn serve_admin_connection(
    acceptor: Option<TlsAcceptor>,
    tcp: TcpStream,
    handler: Arc<dyn AdminHandler>,
    authorizer: Arc<AdminAuthorizer>,
    limit: &ConnectionLimit,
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
    let identity = match stream.peer_certificates().and_then(|certs| certs.first()) {
        Some(leaf) => AdminIdentity::from_common_name(&super::tls::common_name_from_cert(leaf)?),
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
        peer: Some(peer.ip().to_canonical()),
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
            read_frame(&mut stream).await
        };
        let frame = match read {
            Ok(frame) => frame,
            Err(TransportError::Closed) => return Ok(()),
            Err(error) => return Err(error),
        };
        if identity == AdminIdentity::Anonymous && !warned_anonymous && is_write(frame.kind) {
            warned_anonymous = true;
            eprintln!(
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
        write_frame(&mut stream, &response).await?;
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
/// commands). Everything else is a read.
fn is_write(kind: u16) -> bool {
    matches!(
        kind,
        KIND_ADMIN_PROPOSE_REQ
            | KIND_ADMIN_INIT_REQ
            | KIND_ADMIN_ADD_LEARNER_REQ
            | KIND_ADMIN_CHANGE_MEMBERSHIP_REQ
            | KIND_ADMIN_CLUSTER_CHANGE_REQ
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
            AdminStatusRequest::decode(&frame.payload)?;
            authorize(authorizer.authorize_read(identity))?;
            let response = handler.status().await?;
            Ok(VtpmFrame {
                kind: KIND_ADMIN_STATUS_RESP,
                payload: response.encode()?,
            })
        }
        KIND_ADMIN_READ_RANGE_LEASE_REQ => {
            let request = AdminReadRangeLeaseRequest::decode(&frame.payload)?;
            authorize(authorizer.authorize_read(identity))?;
            let response = handler.read_range_lease(request).await?;
            Ok(VtpmFrame {
                kind: KIND_ADMIN_READ_RANGE_LEASE_RESP,
                payload: response.encode(),
            })
        }
        KIND_ADMIN_READ_SEGMENT_PLACEMENT_REQ => {
            let request = AdminReadSegmentPlacementRequest::decode(&frame.payload)?;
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
            let request = AdminReadRangeTransitionsRequest::decode(&frame.payload)?;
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
            let request = AdminReadGroupCursorRequest::decode(&frame.payload)?;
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
            let request = AdminReadRangeReplicaSetRequest::decode(&frame.payload)?;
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
            let request = AdminReadPromotionAttestationRequest::decode(&frame.payload)?;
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
        crate::transport::wire::KIND_ADMIN_READ_CLUSTER_VERSIONS_REQ => {
            let request =
                crate::transport::wire::AdminReadClusterVersionsRequest::decode(&frame.payload)?;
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
            let request =
                crate::transport::wire::AdminReadAuditTailRequest::decode(&frame.payload)?;
            // Operator-only, unlike the other reads (#706): the tail names
            // operators and the addresses they came from, and no node needs
            // it. A refused read changes nothing and is not replicated; the
            // caller is told why.
            authorize(authorizer.authorize_cluster(identity))?;
            let response = handler.read_audit_tail(request).await?;
            Ok(VtpmFrame {
                kind: crate::transport::wire::KIND_ADMIN_READ_AUDIT_TAIL_RESP,
                payload: response.encode()?,
            })
        }
        KIND_ADMIN_PROPOSE_REQ => {
            let request = AdminProposeRequest::decode(&frame.payload)?;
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
            let request = AdminInitRequest::decode(&frame.payload)?;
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
            let request = AdminAddLearnerRequest::decode(&frame.payload)?;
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
            let request = AdminChangeMembershipRequest::decode(&frame.payload)?;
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
            let request = AdminClusterChangeRequest::decode(&frame.payload)?;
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
    /// Index of the candidate that last answered as leader. Steady state is
    /// therefore one round trip, not a scan: leadership changes rarely, so
    /// remembering the answer is what keeps this from taxing every request.
    preferred: std::sync::atomic::AtomicUsize,
    /// How many redirects this client has actually followed.
    ///
    /// Observable on purpose. A caller that wants to know its configured
    /// endpoint is not the leader can only learn it by watching what happened —
    /// inferring it from a role snapshot taken beforehand is a guess that
    /// leadership can invalidate between the snapshot and the request. A test
    /// asserting redirect support needs the same thing, for the same reason.
    redirects: std::sync::atomic::AtomicUsize,
    /// Where each candidate is now, and whether that is still believed.
    ///
    /// Index-aligned with `candidates`, and it is where a refreshed address
    /// LIVES (#367). Resolving into a local copy would find the peer once and
    /// forget it — the next request would dial the configured address again
    /// and pay the connect timeout to rediscover the same thing (review).
    resolutions: Mutex<Vec<Resolution>>,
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
            candidates,
            preferred: std::sync::atomic::AtomicUsize::new(0),
            redirects: std::sync::atomic::AtomicUsize::new(0),
            resolutions: Mutex::new(resolutions),
        })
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
        let frame = self
            .round_trip(VtpmFrame {
                kind: KIND_ADMIN_READ_RANGE_LEASE_REQ,
                payload: AdminReadRangeLeaseRequest {
                    topic_uuid,
                    range_uuid,
                }
                .encode(),
            })
            .await?;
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

    /// Read a range's transition chain through a linearizable fence
    /// (#240 item 5).
    pub async fn read_range_transitions(
        &self,
        topic_uuid: uuid::Uuid,
        range_uuid: uuid::Uuid,
        from_epoch: u64,
        limit: u16,
    ) -> TransportResult<AdminReadRangeTransitionsResponse> {
        let frame = self
            .round_trip(VtpmFrame {
                kind: KIND_ADMIN_READ_RANGE_TRANSITIONS_REQ,
                payload: AdminReadRangeTransitionsRequest {
                    topic_uuid,
                    range_uuid,
                    from_epoch,
                    limit,
                }
                .encode(),
            })
            .await?;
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

    /// Start the next request at the candidate after the preferred one.
    ///
    /// For a caller whose request was CANCELLED at its own deadline (#634
    /// review): the preferred candidate moves only on an answer, so an
    /// endpoint that accepts and then never answers would be asked first by
    /// every later request, and a caller that always times out there would
    /// never reach the healthy members listed after it.
    pub fn prefer_next_candidate(&self) {
        use std::sync::atomic::Ordering;
        let candidates = self.candidates.len();
        let current = self.preferred.load(Ordering::Relaxed);
        self.preferred
            .store((current % candidates + 1) % candidates, Ordering::Relaxed);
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
        let candidates = self.candidates.len();
        let mut asked = vec![false; candidates];
        asked[first] = true;
        let mut next = (0..candidates).find(|index| !asked[*index]);
        let mut unanswered: Option<TransportError> = None;
        while let Some(index) = next {
            asked[index] = true;
            match self.attempt(index, &request).await {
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
                                self.preferred.store(index, Ordering::Relaxed);
                                self.answered(index);
                            }
                            return answer;
                        }
                    }
                },
                Err(error) => unanswered = Some(error),
            }
            next = (0..candidates).find(|index| !asked[*index]);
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
                    match self.attempt(index, &request).await {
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
                    match self.attempt(leader, &request).await {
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
                                match self.attempt(leader, &request).await {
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
            .attempt(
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
            .attempt(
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
    /// Bounded by the number of candidates, so a cluster mid-election cannot
    /// turn one request into an unbounded chase. The last redirect is what gets
    /// returned if they all refuse, because "none of these is the leader" is the
    /// useful message — not a connection error from whichever one happened to
    /// be tried last.
    async fn round_trip(&self, request: VtpmFrame) -> TransportResult<VtpmFrame> {
        self.round_trip_indexed(request)
            .await
            .map(|(_, frame)| frame)
    }

    /// [`Self::round_trip`], also naming WHICH candidate gave the answer.
    async fn round_trip_indexed(&self, request: VtpmFrame) -> TransportResult<(usize, VtpmFrame)> {
        use std::sync::atomic::Ordering;

        let mut index = self.preferred.load(Ordering::Relaxed) % self.candidates.len();
        // VISITED, not a counter. Counting attempts bounds the work but does not
        // guarantee coverage, and the difference is a real failure: during an
        // election two followers can hold stale views of each other, so A names
        // B and B names A. Following those hints alternates A→B→A and burns the
        // whole budget without ever contacting C — which may be the leader,
        // configured in the same list. The request then fails for want of
        // trying, which is the very outage this exists to prevent.
        let mut visited = vec![false; self.candidates.len()];
        let mut last_error: Option<TransportError> = None;

        while let Some(current) = self.next_unvisited(index, &visited) {
            index = current;
            visited[index] = true;
            let candidate = &self.candidates[index];
            match self.attempt(index, &request).await {
                Ok(frame) => {
                    // A frame is not automatically success: a non-leader
                    // answers with KIND_ADMIN_ERROR, and the redirect inside it
                    // is the whole point of this loop.
                    if let Some(hint) = redirect_of(&frame) {
                        // Remember nothing on a redirect — this candidate just
                        // told us it is the wrong one. Steer to the node it
                        // named only if that node is still unvisited; otherwise
                        // fall through to the next one that is, so a bouncing
                        // pair cannot trap the walk.
                        let named = hint
                            .leader
                            .and_then(|leader| self.index_of(leader))
                            .filter(|found| !visited[*found]);
                        last_error = Some(TransportError::NotLeader {
                            message: format!(
                                "{} is not the metadata leader{}",
                                candidate.endpoint,
                                match hint.leader {
                                    Some(id) => format!("; it named node {id}"),
                                    None => "; and knows of no leader".to_owned(),
                                }
                            ),
                            leader: hint.leader,
                        });
                        self.redirects.fetch_add(1, Ordering::Relaxed);
                        index = named.unwrap_or(index);
                        continue;
                    }
                    self.preferred.store(index, Ordering::Relaxed);
                    // A NON-REDIRECT ANSWER CLEARS THE STALENESS; A REDIRECT
                    // DOES NOT. Review has moved this line three times, so
                    // here is the invariant rather than another preference.
                    //
                    // A redirect is structurally the one response that carries
                    // no information about WHO answered: it names the leader,
                    // not the responder. So an address that has been reassigned
                    // to a different member — plaintext, or a shared SAN —
                    // answers a redirect perfectly well, and treating that as
                    // proof freezes the wrong address in place forever. Every
                    // other answer came back from the endpoint we selected, for
                    // the operation we asked it.
                    //
                    // The cost is real and bounded: a candidate that keeps
                    // redirecting is looked up again once per throttle
                    // interval. In steady state `preferred` is the leader and
                    // answers directly, so this is paid during a leadership
                    // change, which is when being right about addresses
                    // matters most.
                    if let Some(resolution) =
                        self.resolutions.lock().expect("resolutions").get_mut(index)
                    {
                        resolution.stale = false;
                    }
                    return Ok((index, frame));
                }
                // An unreachable candidate is worth moving past for the same
                // reason as a redirect: one node being down must not make the
                // cluster unusable when the others can answer.
                Err(error) => last_error = Some(error),
            }
        }
        Err(last_error.unwrap_or_else(|| {
            TransportError::Protocol("no metadata endpoint could be reached".to_owned())
        }))
    }

    /// `from` if it has not been tried, else the next unvisited candidate in
    /// ring order, else `None` once every candidate has been asked exactly once.
    fn next_unvisited(&self, from: usize, visited: &[bool]) -> Option<usize> {
        (0..self.candidates.len())
            .map(|offset| (from + offset) % self.candidates.len())
            .find(|index| !visited[*index])
    }

    /// How many redirects this client has followed since it was built.
    ///
    /// Zero means every request reached a leader on its first hop — which is
    /// the normal case, and is exactly why a test that only checks the request
    /// SUCCEEDED cannot tell whether redirect support is present at all.
    pub fn redirects_followed(&self) -> usize {
        self.redirects.load(std::sync::atomic::Ordering::Relaxed)
    }

    fn index_of(&self, leader: MetaNodeId) -> Option<usize> {
        self.candidates
            .iter()
            .position(|candidate| candidate.node_id == Some(leader))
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
    async fn attempt(&self, index: usize, request: &VtpmFrame) -> TransportResult<VtpmFrame> {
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
            Ok(Err(error)) => return Err(error),
            Err(_) => {
                return Err(TransportError::Protocol(format!(
                    "{attempted} could not be reached within {CANDIDATE_CONNECT_TIMEOUT:?}"
                )));
            }
        };
        // Beyond the connection the caller's budget is the bound, because it
        // is the thing that knows how long this operation is worth waiting
        // for. A server-side deadline imposed here would report a completed
        // mutation as a failure.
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
            Err(error) => Err(error),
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
                    eprintln!("could not resolve metadata endpoint {host:?}: {error}");
                    None
                }
                Err(_) => {
                    eprintln!("resolving metadata endpoint {host:?} exceeded {RESOLVE_TIMEOUT:?}");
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
        ] {
            assert!(is_write(kind), "kind {kind} changes the cluster");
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
    /// and a named non-operator are refused before the handler is entered;
    /// a configured operator reads it.
    #[tokio::test]
    async fn the_audit_tail_is_read_by_operators_only() {
        for refused in [NODE_A.to_string(), "ops-mallory".to_owned()] {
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

    #[derive(Default)]
    struct CountingHandler {
        proposals: AtomicUsize,
        membership_changes: AtomicUsize,
        tail_reads: AtomicUsize,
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
        let gone = {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            listener.local_addr().unwrap()
        };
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
}
