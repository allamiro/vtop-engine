//! Peer/admin mTLS transport for the metadata control plane — stage-5 PR 3.
//!
//! # Containment
//!
//! This module tree has **no** consensus-crate imports. Wire codecs speak VTOP
//! types ([`crate::HardState`], [`crate::MetaLogEntry`], [`crate::MetaMembership`],
//! [`crate::MetadataCommand`]). The [`crate::raft::network`] adapter translates
//! at the boundary so consensus crate types never cross the VTPM wire or leave
//! `raft/`.
//!
//! # VTOP encoding
//!
//! Frames use magic `VTPM`, version 1, bounded payloads, and a BLAKE3 checksum
//! over the header prefix plus payload. Log indexes are meta indexes
//! (`raft_index + 1`), matching durable store coordinates.
//!
//! # Determinism
//!
//! Codecs and identity parsing are deterministic. Live TCP/TLS I/O is not:
//! accept scheduling, record boundaries, and timeouts depend on the OS and
//! wall clock. Loopback tests exercise the path but do not claim seed-level
//! reproducibility.

mod accept;
pub mod admin;
pub mod authz;
pub mod limit;
mod maybe_tls;
mod no_delay;
pub mod peer;
mod refusal;
pub mod tls;
pub mod voters;
pub mod wire;

pub use admin::{
    predates_audit_tail_read, predates_backup_request, predates_cluster_change_request,
    predates_cluster_versions_read, predates_replica_positions_read, refuses_holder_release,
    refuses_lineage_verdicts, refuses_promote_unproven, refuses_replica_positions,
    refuses_version_report, resolve_endpoint, stub_status, AdminCandidate, AdminClient,
    AdminHandler, AdminServer, ClusterChangeDone, ClusterChangeFailed, ClusterChangeSent,
    ProposalCaller,
};
pub use authz::{AdminAuthorizer, AdminIdentity, CommandClass, Refusal};
pub use limit::{
    ConnectionLimit, ConnectionSlot, DEFAULT_MAX_ADMIN_CONNECTIONS, DEFAULT_MAX_PEER_CONNECTIONS,
    DEFAULT_MAX_REPLICA_CONNECTIONS,
};
pub use maybe_tls::{
    cross_mode_refusal, judge_dialect, sniff_dialect, tls_handshake_hint, warn_rate_limited,
    with_tls_handshake_hint, DialectVerdict, MaybeTls, WireDialect,
};
pub use no_delay::no_delay;
pub use peer::{local_version, PeerClient, PeerRpcHandler, PeerServer, VersionAskError};
pub use refusal::PeerRefusal;
pub use tls::{
    assert_peer_identity, build_client_connector, build_server_acceptor, common_name_from_cert,
    meta_node_id_from_cert, server_name, TlsMaterial,
};
pub use voters::{PassedOver, VoterChange, VoterChangeHook, VoterPace};
pub use wire::{
    read_frame, write_frame, AdminAddLearnerRequest, AdminAuditTailEntry, AdminBackupRequest,
    AdminBackupResponse, AdminChangeMembershipRequest, AdminClusterChange,
    AdminClusterChangeRequest, AdminError, AdminGroupCursorView, AdminInitRequest, AdminLeaseView,
    AdminMembershipResponse, AdminProposeRequest, AdminProposeResponse, AdminRangeReplicaSetView,
    AdminReadAuditTailRequest, AdminReadAuditTailResponse, AdminReadClusterVersionsRequest,
    AdminReadClusterVersionsResponse, AdminReadGroupCursorRequest, AdminReadGroupCursorResponse,
    AdminReadPromotionAttestationRequest, AdminReadPromotionAttestationResponse,
    AdminReadRangeLeaseRequest, AdminReadRangeLeaseResponse, AdminReadRangeReplicaPositionsRequest,
    AdminReadRangeReplicaPositionsResponse, AdminReadRangeReplicaSetRequest,
    AdminReadRangeReplicaSetResponse, AdminReadRangeTransitionsRequest,
    AdminReadRangeTransitionsResponse, AdminReadSegmentPlacementRequest,
    AdminReadSegmentPlacementResponse, AdminRebalanceIntentView, AdminSegmentView,
    AdminStatusRequest, AdminStatusResponse, AdminTransitionView, PeerAppendRequest,
    PeerAppendResponse, PeerInstallRequest, PeerInstallResponse, PeerVersionRequest,
    PeerVersionResponse, PeerVoteRequest, PeerVoteResponse, TransportError, TransportResult,
    VtpmFrame, WireLogId, KIND_ADMIN_ADD_LEARNER_REQ, KIND_ADMIN_BACKUP_REQ,
    KIND_ADMIN_BACKUP_RESP, KIND_ADMIN_CHANGE_MEMBERSHIP_REQ, KIND_ADMIN_CLUSTER_CHANGE_REQ,
    KIND_ADMIN_ERROR, KIND_ADMIN_INIT_REQ, KIND_ADMIN_MEMBERSHIP_RESP, KIND_ADMIN_PROPOSE_REQ,
    KIND_ADMIN_PROPOSE_RESP, KIND_ADMIN_READ_AUDIT_TAIL_REQ, KIND_ADMIN_READ_AUDIT_TAIL_RESP,
    KIND_ADMIN_READ_CLUSTER_VERSIONS_REQ, KIND_ADMIN_READ_CLUSTER_VERSIONS_RESP,
    KIND_ADMIN_READ_GROUP_CURSOR_REQ, KIND_ADMIN_READ_GROUP_CURSOR_RESP,
    KIND_ADMIN_READ_PROMOTION_ATTESTATION_REQ, KIND_ADMIN_READ_PROMOTION_ATTESTATION_RESP,
    KIND_ADMIN_READ_RANGE_LEASE_REQ, KIND_ADMIN_READ_RANGE_LEASE_RESP,
    KIND_ADMIN_READ_RANGE_REPLICA_POSITIONS_REQ, KIND_ADMIN_READ_RANGE_REPLICA_POSITIONS_RESP,
    KIND_ADMIN_READ_RANGE_REPLICA_SET_REQ, KIND_ADMIN_READ_RANGE_REPLICA_SET_RESP,
    KIND_ADMIN_READ_RANGE_TRANSITIONS_REQ, KIND_ADMIN_READ_RANGE_TRANSITIONS_RESP,
    KIND_ADMIN_READ_SEGMENT_PLACEMENT_REQ, KIND_ADMIN_READ_SEGMENT_PLACEMENT_RESP,
    KIND_ADMIN_STATUS_REQ, KIND_ADMIN_STATUS_RESP, KIND_APPEND_REQ, KIND_APPEND_RESP,
    KIND_INSTALL_REQ, KIND_INSTALL_RESP, KIND_PEER_VERSION_REQ, KIND_PEER_VERSION_RESP,
    KIND_VOTE_REQ, KIND_VOTE_RESP, MAX_ADMIN_MEMBERSHIP_NODES, MAX_AUDIT_TAIL_PER_READ,
    MAX_CLUSTER_VERSION_NODES, MAX_FRAME_BYTES, VTPM_MAGIC, VTPM_VERSION,
};
