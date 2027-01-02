//! Deterministic metadata state machine, durable store, Raft adapter, and
//! mTLS peer/admin transport — stage-5 through stage-8 placement foundation.
//!
//! This crate provides the storage half of the replicated metadata control
//! plane, the contained consensus adapter, and the VTPM mTLS transport:
//!
//! - typed, canonically encoded metadata keys ([`keys`]);
//! - hand-coded, bounded, checksummed codecs for commands and responses
//!   ([`command`]) — no serde anywhere in this crate;
//! - a pure, deterministic state machine with CAS generations, strictly
//!   monotonic fencing epochs, and an exactly-once request dedup table that
//!   travels inside snapshots ([`state`]);
//! - deterministic weighted-rendezvous placement over failure-domain
//!   constraints ([`placement`]), committed as durable segment replica sets;
//! - durable hard state, a chunked checksummed raft log, atomic snapshots,
//!   and a deterministic recovery orchestrator ([`storage`]), all running
//!   through the [`vtop_log::env::Env`] seam so crash sweeps drive the exact
//!   production byte paths;
//! - a Raft storage adapter ([`raft`]) that translates consensus engine types
//!   field-by-field into the durable codecs above — every consensus-crate
//!   import is confined to that module tree;
//! - a peer/admin mTLS transport ([`transport`]) speaking VTPM frames with
//!   VTOP-encoded payloads; consensus-crate types never appear here.
//!
//! [`storage::MetaStorage`] flushes a durable `meta.applied` frontier on apply;
//! reopen replays only through that cursor so uncommitted log tails stay out
//! of the state machine. Disks without the file keep the legacy single-node
//! full-log replay behaviour. The adapter also persists `meta.purged` and
//! `meta.membership_log_id` so reopen does not invent LogIds after purge or
//! blank-follower snapshot install.

// A line that cannot be written must not panic: see `print`.
#![cfg_attr(not(test), deny(clippy::print_stderr, clippy::print_stdout))]

pub mod audit;
pub mod command;
pub mod directory_lock;
pub mod keys;
pub mod placement;
pub mod positions;
pub mod raft;
pub mod state;
pub mod storage;
pub mod transport;
pub mod versions;
mod wire;

#[cfg(test)]
mod fuzz_seeds;

pub use command::{
    lease_skew_bound_ms, AnswerLineage, Attribution, CommandActor, CommandEnvelope,
    MembershipChange, MetadataCommand, MetadataError, MetadataResponse, NodeState,
    PromotionAttestation, PromotionOutcome, PromotionRefusal, QuorumAnswer, RangeAssignment,
    VerificationMethod, ATTRIBUTED_COMMANDS_FEATURE_LEVEL, BASELINE_FEATURE_LEVEL,
    HOLDER_RELEASE_FEATURE_LEVEL, LINEAGE_VERDICTS_FEATURE_LEVEL, MAX_ACTOR_NAME_BYTES,
    MAX_ASSIGNED_RANGES, MAX_ATTESTATION_OPERATOR_BYTES, MAX_ERROR_DETAIL_BYTES, MAX_INTENT_VOTERS,
    MAX_LEASE_DURATION_MS, MAX_NODE_ADDR_BYTES, MAX_RELEASE_BYTES, MAX_TIER_BACKEND_ID_BYTES,
    MAX_TIER_OBJECT_URI_BYTES, MAX_TIER_VERSION_ID_BYTES, MAX_TRANSITION_QUORUM,
    MEMBERSHIP_INTENT_FEATURE_LEVEL, NODE_VERSION_REPORTS_FEATURE_LEVEL,
    PROMOTE_UNPROVEN_FEATURE_LEVEL, REPLICA_POSITIONS_FEATURE_LEVEL, SUPPORTED_FEATURE_LEVEL,
    TRANSITION_FOLDING_FEATURE_LEVEL,
};
pub use keys::{
    validate_group_name, validate_topic_name, MetaKey, MetaNodeId, MAX_GROUP_NAME_BYTES,
    MAX_TOPIC_NAME_BYTES, META_SHARD_ID,
};
pub use placement::{
    rendezvous_score, select_replicas, PlacementCandidate, PlacementError,
    DEFAULT_PLACEMENT_WEIGHT, MAX_FAILURE_DOMAIN_BYTES, MAX_REPLICAS, MIN_PLACEMENT_WEIGHT,
};
pub use positions::{
    acknowledged_through, published_boundaries, published_through, ConfirmedOffset, Disagreement,
    EpochOf, FollowerPosition, PositionReport, RangeReplicaPositionsRecord, RecordedOffset,
    RecordedPosition, Standing, MAX_RECORDED_POSITIONS, MAX_REPORTED_FOLLOWERS,
};
pub use raft::{
    start_meta_node, CommitReceipt, Consensus, ConsensusError, ConsensusResult, MemberVersionProbe,
    MetaNode, MetaNodeTimers, MetaRaftLogStore, MetaRaftStateMachine, MetaRaftStore,
    MetaRaftTypeConfig, MetaStateSize, OpenraftConsensus, PeerDirectory, PeerEndpoint,
    RaftObservation, RaftPeerHandler, RaftServerState, ReadFence, TlsRaftNetworkFactory,
};
pub use state::{
    AttributedOutcome, AuditEntryRecord, AuditSubject, ClusterConfigRecord, ConsumerGroupRecord,
    CursorCheckpointRecord, GrantKind, GroupCursorPosition, GroupMemberRecord, GroupNameRecord,
    KeyRecord, KeyState, LeaseRecord, MetaStateMachine, MetaValue, NodeRecord, RangeRecord,
    RangeReplicaSetRecord, RangeTransitionRecord, RebalanceIntentRecord, ReplacementProofRecord,
    SegmentPlacementRecord, SegmentRecord, SegmentState, TierCopyRecord, TopicNameRecord,
    TopicRecord, TopicRetentionPolicyRecord, TransitionOutcome, AUDIT_TAIL_ENTRIES, DEDUP_CAPACITY,
    RETAINED_TRANSITION_EPOCHS,
};
pub use storage::hardstate::{HardState, HardStateFile};
pub use storage::log::{
    MetaLog, MetaLogConfig, MetaLogEntry, MetaLogPayload, MetaMembership, DEFAULT_MAX_CHUNK_BYTES,
    MIN_MAX_CHUNK_BYTES,
};
pub use storage::membership_log_id::MembershipLogId;
pub use storage::snapshot::{MetaSnapshots, SnapshotMeta};
pub use storage::{MetaStorage, MetaStorageConfig, MetaStoreError, MetaStoreResult};
pub use transport::{
    resolve_endpoint, AdminCandidate, AdminClient, AdminHandler, AdminLeaseView,
    AdminProposeResponse, AdminReadRangeLeaseRequest, AdminReadRangeLeaseResponse,
    AdminReadRangeTransitionsRequest, AdminReadRangeTransitionsResponse, AdminServer,
    AdminStatusResponse, AdminTransitionView, PeerClient, PeerRpcHandler, PeerServer,
    ProposalCaller, TlsMaterial, TransportError, TransportResult, VtpmFrame, WireLogId,
};
pub use versions::{
    describe_blockers, describe_member_blockers, member_blockers, ClusterVersions, FeatureBlocker,
    MemberBlocker, MemberVersion, NodeVersionEntry, NodeVersionRecord,
    FIRST_MEMBER_CHECKED_FEATURE_LEVEL,
};
pub use vtop_log::{print, stderr_line, stdout_line};
/// For the crates that build on this one.
pub use vtop_surface::task_ended;
pub use wire::CodecError;
