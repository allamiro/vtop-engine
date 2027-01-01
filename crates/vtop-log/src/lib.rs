//! Kafka-independent storage kernel for the native VTOP broker.
//!
//! The crate deliberately owns only the single-node durability boundary. It
//! has no Kafka, database, object-store, networking, or consensus dependency.
//! Replication and the control plane can therefore build on a small, stable
//! segment contract without leaking an external platform into that contract.

// A line that cannot be written must not panic: see `print`.
#![cfg_attr(not(test), deny(clippy::print_stderr, clippy::print_stdout))]

mod catalog;
mod codec;
mod codec_v2;
pub mod env;
mod marker_sync;
pub mod print;
mod producer_snapshot;
pub mod proof;
mod retention_intent;
mod roll_intent;
mod segment;
mod segment_set;
pub mod sim;
mod transfer;
mod truncate_intent;
mod types;
pub mod verify;

pub use catalog::{
    CatalogEntry, CatalogSegmentState, QuarantineReason, QuarantinedArtifacts, StartupCatalog,
};
pub use codec_v2::RECORD_FRAME_OVERHEAD_BYTES_V2;
pub use segment::read_only;
pub use segment::{
    rebuild_chunk_index, rebuild_chunk_index_in, rebuild_index, rebuild_index_in, roll_in,
    segment_stem, ActiveSegment, SegmentReader, UnfinishedCreation,
};
pub use segment_set::{
    ReconfigureOutcome, RetentionBlocked, RetentionOutcome, RetentionPolicy, SegmentSet,
    UnprovenRoll, CONDEMNED_MARKER, REPAIR_LOCK_FILE, REPAIR_OWNER_MARKER,
};
pub use transfer::{
    sealed_artifact_path, SegmentPresence, SegmentReceiver, StagedSegment, TransferArtifact,
};
pub use types::{
    AppendOutcome, CommitStatementV1, Durability, FetchBatch, FetchedRecord, KeyRange, LogError,
    LogRecord, ParentRange, ProducerSummaryEntry, RangeLineage, RecoveryReport, RollThresholds,
    SegmentCommitKey, SegmentConfig, SegmentConfigV2, SegmentCursor, SegmentDescriptor,
    SegmentDescriptorV2, SegmentEvidence, SegmentId, SegmentManifest, SegmentManifestV2,
    TruncateOutcome, VtopLogResult, CHUNK_SIDECAR_MAGIC, CHUNK_TREE_SCHEME_V1, COMMIT_SCHEME_KEYED,
    COMMIT_SCHEME_UNKEYED, FORMAT_VERSION_V2, PRODUCER_SEQUENCE_WINDOW, RECORD_SCHEMA_VERSION_V2,
};
