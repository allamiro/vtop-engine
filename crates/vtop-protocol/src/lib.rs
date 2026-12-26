//! Versioned, allocation-bounded wire contract for the native VTOP broker.
//!
//! This crate owns message identity and framing only. TLS authentication,
//! authorization, storage, and request scheduling belong to `vtop-broker`.

// A line that cannot be written must not panic: see `vtop_log::print`.
#![cfg_attr(not(test), deny(clippy::print_stderr, clippy::print_stdout))]

use std::io;
use thiserror::Error;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use uuid::Uuid;

pub const PROTOCOL_MAJOR: u16 = 1;
/// New request families remain additive under 1.0. In particular, kind 74
/// carries the explicit cursor-commit operation ID while legacy kind 70
/// decodes without authority to commit.
pub const PROTOCOL_MINOR: u16 = 0;
pub const HEADER_LEN: usize = 64;
pub const MIN_FRAME_BYTES: u32 = HEADER_LEN as u32;
pub const DEFAULT_MAX_FRAME_BYTES: u32 = 8 * 1024 * 1024;
pub const ABSOLUTE_MAX_FRAME_BYTES: u32 = 64 * 1024 * 1024;
pub const DEFAULT_MAX_RECORDS: u32 = 4096;
pub const ABSOLUTE_MAX_RECORDS: u32 = 65_536;
pub const MAX_WINDOW_BYTES: u32 = ABSOLUTE_MAX_FRAME_BYTES;
pub const MAX_TOPIC_BYTES: usize = 249;
pub const MAX_ERROR_BYTES: usize = 4096;

const MAGIC: &[u8; 4] = b"VTPW";
const CHECKSUM_OFFSET: usize = 32;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ProtocolLimits {
    pub max_frame_bytes: u32,
    pub max_records: u32,
}

impl Default for ProtocolLimits {
    fn default() -> Self {
        Self {
            max_frame_bytes: DEFAULT_MAX_FRAME_BYTES,
            max_records: DEFAULT_MAX_RECORDS,
        }
    }
}

impl ProtocolLimits {
    pub fn validate(self) -> Result<Self, ProtocolError> {
        if !(MIN_FRAME_BYTES..=ABSOLUTE_MAX_FRAME_BYTES).contains(&self.max_frame_bytes) {
            return Err(ProtocolError::Limit(format!(
                "max_frame_bytes must be in {MIN_FRAME_BYTES}..={ABSOLUTE_MAX_FRAME_BYTES}"
            )));
        }
        if self.max_records == 0 || self.max_records > ABSOLUTE_MAX_RECORDS {
            return Err(ProtocolError::Limit(format!(
                "max_records must be in 1..={ABSOLUTE_MAX_RECORDS}"
            )));
        }
        Ok(self)
    }

    fn max_payload_bytes(self) -> usize {
        self.max_frame_bytes as usize - HEADER_LEN
    }
}

#[derive(Debug, Error)]
pub enum ProtocolError {
    #[error("wire I/O: {0}")]
    Io(#[from] io::Error),
    #[error("unsupported protocol version {major}.{minor}")]
    UnsupportedVersion { major: u16, minor: u16 },
    #[error("unknown message kind {0}")]
    UnknownKind(u16),
    #[error("invalid wire frame: {0}")]
    InvalidFrame(String),
    #[error("protocol limit exceeded: {0}")]
    Limit(String),
    #[error("wire frame checksum mismatch")]
    ChecksumMismatch,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum Role {
    Producer = 1,
    Consumer = 2,
    Peer = 3,
    Administrator = 4,
}

impl Role {
    fn decode(value: u8) -> Result<Self, ProtocolError> {
        match value {
            1 => Ok(Self::Producer),
            2 => Ok(Self::Consumer),
            3 => Ok(Self::Peer),
            4 => Ok(Self::Administrator),
            _ => Err(ProtocolError::InvalidFrame(format!(
                "unknown client role {value}"
            ))),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum Durability {
    Buffered = 1,
    LocalFsync = 2,
    /// Acknowledge only after a quorum of replicas has made the append locally
    /// durable and the leader has advanced the cluster committed high-water mark.
    Quorum = 3,
}

impl Durability {
    fn decode(value: u8) -> Result<Self, ProtocolError> {
        match value {
            1 => Ok(Self::Buffered),
            2 => Ok(Self::LocalFsync),
            3 => Ok(Self::Quorum),
            _ => Err(ProtocolError::InvalidFrame(format!(
                "unknown durability {value}"
            ))),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u16)]
pub enum ErrorCode {
    InvalidRequest = 1,
    UnsupportedVersion = 2,
    Unauthorized = 3,
    WrongCluster = 4,
    WrongRange = 5,
    Fenced = 6,
    SequenceConflict = 7,
    Overloaded = 8,
    Storage = 9,
    ProtocolViolation = 10,
    /// Cursor/checkpoint CAS lost to a newer durable generation.
    CheckpointConflict = 11,
    /// Topic epoch, range generation, or segment lineage did not match.
    WrongLineage = 12,
    /// The requested offset is below the range's earliest: the records were
    /// reclaimed by retention (#290). Distinct from `Storage` because the
    /// remedy is a consumer decision (reset to earliest, or alert on the data
    /// loss), not an operator investigating a fault.
    OffsetRetained = 13,
}

impl ErrorCode {
    fn decode(value: u16) -> Result<Self, ProtocolError> {
        match value {
            1 => Ok(Self::InvalidRequest),
            2 => Ok(Self::UnsupportedVersion),
            3 => Ok(Self::Unauthorized),
            4 => Ok(Self::WrongCluster),
            5 => Ok(Self::WrongRange),
            6 => Ok(Self::Fenced),
            7 => Ok(Self::SequenceConflict),
            8 => Ok(Self::Overloaded),
            9 => Ok(Self::Storage),
            10 => Ok(Self::ProtocolViolation),
            11 => Ok(Self::CheckpointConflict),
            12 => Ok(Self::WrongLineage),
            13 => Ok(Self::OffsetRetained),
            _ => Err(ProtocolError::InvalidFrame(format!(
                "unknown error code {value}"
            ))),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ClientHello {
    pub cluster_id: Uuid,
    pub principal_id: Uuid,
    pub role: Role,
    pub minimum_major: u16,
    pub maximum_major: u16,
    pub requested_max_frame_bytes: u32,
    pub requested_max_records: u32,
    pub requested_max_inflight_requests: u32,
    pub initial_window_bytes: u64,
    pub session_nonce: [u8; 32],
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ServerHello {
    pub cluster_id: Uuid,
    pub node_id: Uuid,
    pub selected_major: u16,
    pub selected_minor: u16,
    pub max_frame_bytes: u32,
    pub max_records: u32,
    pub max_inflight_requests: u32,
    pub initial_window_bytes: u64,
    pub session_nonce: [u8; 32],
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RangeIdentity {
    pub topic: String,
    pub topic_epoch: u64,
    pub range_id: Uuid,
    pub range_generation: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProduceRecord {
    pub timestamp_millis: i64,
    pub key: Vec<u8>,
    pub value: Vec<u8>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProduceRequest {
    pub range: RangeIdentity,
    /// Range-leader fencing epoch. A broker rejects any value other than its
    /// current grant before touching producer or segment state.
    pub fencing_epoch: u64,
    pub producer_id: Uuid,
    pub producer_epoch: u64,
    pub first_sequence: u64,
    pub durability: Durability,
    pub records: Vec<ProduceRecord>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProduceOutcome {
    pub offset: u64,
    pub duplicate: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProduceResponse {
    pub outcomes: Vec<ProduceOutcome>,
    pub committed_next_offset: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FetchRequest {
    pub range: RangeIdentity,
    pub fencing_epoch: u64,
    pub start_offset: u64,
    pub max_bytes: u32,
    pub max_records: u32,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FetchedRecord {
    pub offset: u64,
    pub timestamp_millis: i64,
    pub key: Vec<u8>,
    pub value: Vec<u8>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FetchResponse {
    pub records: Vec<FetchedRecord>,
    pub next_offset: u64,
    pub committed_high_watermark: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WindowUpdate {
    pub additional_bytes: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ErrorResponse {
    pub code: ErrorCode,
    pub retryable: bool,
    pub message: String,
}

/// Leader → follower append of records that are already locally durable on the leader.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReplicaAppendRequest {
    pub range: RangeIdentity,
    /// Range-leader fencing epoch. Followers reject any other value.
    pub fencing_epoch: u64,
    pub leader_node_id: Uuid,
    /// Follower `next_offset` required before applying this batch.
    pub expected_base_offset: u64,
    pub producer_id: Uuid,
    pub producer_epoch: u64,
    pub first_sequence: u64,
    pub records: Vec<ProduceRecord>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReplicaAppendResponse {
    /// Follower local durable frontier after applying the append.
    pub local_committed_offset: u64,
}

/// Leader → follower publication of the quorum-committed high-water mark.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CommittedHwmUpdate {
    pub range: RangeIdentity,
    pub fencing_epoch: u64,
    pub committed_high_watermark: u64,
}

/// Ordered multi-append group sharing one follower durability barrier.
///
/// Used by pipelined networked replication so a sealed leader commit group
/// is applied with a single follower fsync (see broker group commit).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReplicaAppendBatchRequest {
    pub requests: Vec<ReplicaAppendRequest>,
}

/// The [`WireFrame::stream_id`] of the requests with which a leader compares a
/// replica's log with its own. They carry 0 otherwise. Not a small number, which
/// some other client may count up to.
///
/// - A [`ReplicaStatusRequest`]: the replica answers with where the comparison
///   begins as its `local_committed_offset` and where it ends as its
///   `next_offset`. It answers on stream 1 if the record where it begins was
///   acknowledged, so that a leader whose log ends there has lost it, and on
///   stream 0 if not. A replica that predates this answers as it does to every
///   status request, on the stream it was asked on. It is never sent the next
///   one, which it would append.
/// - A [`ReplicaAppendRequest`], or a batch: the replica appends nothing. The
///   records are at consecutive offsets, with the producer as the leader's log
///   stores it. The answer's `local_committed_offset` is where the two logs
///   first differ, or where the records end.
pub const REPLICA_COMPARE_STREAM: u64 = u64::from_be_bytes(*b"compare1");

/// The [`WireFrame::stream_id`] of a [`ReplicaEpochHistoryRequest`] that also
/// asks for the highest fencing epoch the replica knows. That can be higher than
/// the last one in its history: the history names an epoch only where the
/// replica holds records up to its start.
///
/// The replica answers on the stream with the number of that epoch, or on
/// stream 0 if it knows none. It answers on [`REPLICA_HIGHEST_EPOCH_UNKNOWN`]
/// if it cannot tell. The number means "at least this one": what a replica has
/// lost it does not know of.
///
/// An answer on this same stream does not say anything about it. So answers a
/// replica that predates this, on the stream it was asked on, and so is every
/// refusal sent. No epoch has either number: metadata grants them one by one. A
/// request on any other stream is answered on that one.
pub const REPLICA_HIGHEST_EPOCH_STREAM: u64 = u64::from_be_bytes(*b"hiepoch1");

/// The answer to [`REPLICA_HIGHEST_EPOCH_STREAM`] of a replica that cannot tell:
/// it knows that there may be a higher epoch than its history names.
pub const REPLICA_HIGHEST_EPOCH_UNKNOWN: u64 = u64::MAX;

/// Leader → follower probe of local durability / tip after reconnect.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReplicaStatusRequest {
    pub range: RangeIdentity,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReplicaStatusResponse {
    pub local_committed_offset: u64,
    pub next_offset: u64,
}

/// One epoch's first offset on a replica (#240).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReplicaEpochStart {
    pub epoch: u64,
    pub start_offset: u64,
}

/// Ask a replica which fencing epoch wrote each stretch of its log (#240).
///
/// Separate from [`ReplicaStatusRequest`] rather than a wider status response:
/// the decoder rejects trailing bytes, so growing kind 66 would make a new
/// leader and an old replica unable to talk at all. As its own kind, a replica
/// that does not know the message refuses it, and the caller reads that as
/// "history unknown" — which is already how an absent or broken vector is
/// treated, so the degraded path is one that must work anyway.
///
/// Sent on [`REPLICA_HIGHEST_EPOCH_STREAM`] it asks for the highest epoch too.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReplicaEpochHistoryRequest {
    pub range: RangeIdentity,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReplicaEpochHistoryResponse {
    /// Ascending by epoch. Empty means UNKNOWN, never "no leadership changes":
    /// a replica that cannot vouch for its own history must not have its
    /// offsets reconciled by epoch.
    pub epoch_starts: Vec<ReplicaEpochStart>,
}

/// Bound on a replica's epoch history on the wire.
///
/// A range needs this many leadership changes to reach it; past that the
/// cluster has a flapping problem an operator must see, and the reader must
/// not allocate on a peer's say-so regardless.
pub const MAX_REPLICA_EPOCH_STARTS: usize = 4096;

/// Fence a replica at `fencing_epoch` and read it in the same breath (#240).
///
/// A promotion probe reads where each replica's disk is. Without fencing that
/// is a snapshot of a moving target: the deposed leader may still be appending
/// to a follower while the new leader reads it, so the boundary a quorum
/// "proves" can be stale before it is published. BookKeeper fences the ensemble
/// before ledger recovery for exactly this reason.
///
/// Fencing and reading are ONE message rather than two on purpose. Two would
/// leave the offset and the epoch history describing different moments, and the
/// pair is what truncation is computed from — a divergence point derived from
/// an offset taken at one instant and a history taken at another is arithmetic
/// over two different logs.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReplicaFenceRequest {
    pub range: RangeIdentity,
    /// The epoch the caller claims metadata granted it.
    ///
    /// The replica does NOT take this on trust. It adopts the epoch only if its
    /// own metadata view already covers it — see the handler. A replica that
    /// believed a peer's bare claim could be fenced to an arbitrary epoch by
    /// any node that can reach its port, and would then refuse every append
    /// until metadata caught up to a number that may never arrive.
    pub fencing_epoch: u64,
    /// The CALLER's own epoch history, so the replica can reconcile against it
    /// while it is stopped (#240).
    ///
    /// Sent with the fence rather than fetched afterwards because reconciling
    /// is only sound against a log that cannot move. A replica compares this
    /// with its own vector and discards the records at and above the offset
    /// where the two stop agreeing, but only when this history PROVES those records
    /// were never acknowledged (#611). The caller must hold a record there,
    /// written under an epoch newer than every record discarded. A caller
    /// that merely lacks records, including through its own adoption of the
    /// new epoch at its tail, proves nothing. The replica keeps them and
    /// answers with its full offset.
    ///
    /// A replica whose retained history agrees with this one below its tail
    /// (compared on `[base, tail)`) also keeps it as the caller's lineage
    /// (#640), unless it keeps a dispute at this epoch: then it takes the
    /// lineage only once that dispute settles. Should the caller be
    /// established, the records it catches the replica up on are filed under
    /// the caller's entries, the epochs that wrote them, not under this
    /// fence's epoch.
    ///
    /// Empty means the caller cannot vouch for its own history, and the replica
    /// must then truncate NOTHING. That is the same "unknown" this project uses
    /// everywhere else, and it fails closed: a replica that discarded records on
    /// the strength of an unknown history would be deleting data to satisfy a
    /// claim nobody made.
    pub leader_epoch_starts: Vec<ReplicaEpochStart>,
}

/// What a replica looked like at the instant it was fenced, after reconciling.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReplicaFenceResponse {
    /// The epoch the replica now holds. Equal to the requested epoch on
    /// success; never lower, since fencing only ever moves forward.
    pub fencing_epoch: u64,
    pub local_committed_offset: u64,
    pub next_offset: u64,
    /// This replica's epoch history as of the fence, ascending by epoch. Empty
    /// means UNKNOWN, exactly as in [`ReplicaEpochHistoryResponse`].
    pub epoch_starts: Vec<ReplicaEpochStart>,
    /// How many records the replica discarded to agree with the caller, if any.
    ///
    /// Reported rather than silent because it is the one thing here that
    /// destroys data. An operator reading a failover ought to be able to see
    /// that it happened and how much, without inferring it from two offsets.
    pub truncated_records: u64,
}

/// Bound on how many sealed segments one listing reply may carry.
///
/// A range needs this many rolls for its sealed prefix to reach the bound, at
/// which point retention is overdue and an operator should be looking at it —
/// and the reader must not allocate on a peer's say-so regardless, exactly as
/// with [`MAX_REPLICA_EPOCH_STARTS`].
pub const MAX_SEALED_SEGMENT_LISTING: usize = 4096;

/// Bound on one sealed-artifact chunk on the wire.
///
/// Well under the default frame cap so a chunk response never needs a larger
/// negotiated frame than the replica plane already uses, and small enough
/// that a repairing follower's memory per in-flight chunk stays boring.
pub const MAX_SEGMENT_CHUNK_BYTES: u32 = 1024 * 1024;

/// Which file of a sealed segment a transfer request names.
///
/// Only the three artifacts that cannot be rebuilt from each other cross the
/// wire: the segment bytes, the manifest that pins them, and the inherited
/// producer frontier. `.index` and `.chunks` are deliberately NOT listed —
/// they are receiver-rebuildable caches, and shipping them would hand the
/// receiver bytes it has no way to distrust.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum SegmentArtifact {
    /// The immutable `.segment` record file.
    Segment = 1,
    /// The canonical `.manifest.json` sealed beside it.
    Manifest = 2,
    /// The `.producers` frontier the segment inherited, when it has one.
    Producers = 3,
}

impl SegmentArtifact {
    fn decode(value: u8) -> Result<Self, ProtocolError> {
        match value {
            1 => Ok(Self::Segment),
            2 => Ok(Self::Manifest),
            3 => Ok(Self::Producers),
            _ => Err(ProtocolError::InvalidFrame(format!(
                "unknown segment artifact {value}"
            ))),
        }
    }
}

/// One sealed segment a leader offers for transfer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SealedSegmentEntry {
    pub segment_id: Uuid,
    pub base_offset: u64,
    /// First offset the segment does NOT hold; with `base_offset` this is the
    /// half-open interval a receiver slots it into.
    pub next_offset: u64,
    pub segment_bytes: u64,
    pub manifest_bytes: u64,
    /// Zero means ABSENT, not empty: a range's first segment inherits no
    /// frontier and has no `.producers` file, and an empty snapshot is never
    /// written (`roll_in` skips it). The receiver must not fetch this
    /// artifact when the size is zero.
    pub producers_bytes: u64,
}

/// Ask a leader which sealed segments of `range` it can serve (#270).
///
/// Sealed prefix ONLY, by contract: the active tail is still being appended
/// to, and bytes read from it can be superseded by a truncation before the
/// transfer finishes. The leader refuses a fetch that names its tail rather
/// than serving a snapshot that may already be a lie.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ListSealedSegmentsRequest {
    pub range: RangeIdentity,
    /// Range-leader fencing epoch, checked exactly as the append plane checks
    /// it: a transfer from a deposed leader would repair a follower onto a
    /// history the cluster has already moved past.
    pub fencing_epoch: u64,
}

/// Ask a leader to SEAL its active tail, so the sealed prefix reaches its
/// actual position (#306).
///
/// Only sealed segments transfer, and a leader may be gigabytes past the
/// sealed prefix inside a tail catch-up cannot replay — so a repair without
/// this stops short by exactly that tail. Sealing is a WRITE: it carries the
/// same fencing discipline as the append plane, or a deposed leader could
/// seal a tail the cluster has moved past.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SealTailRequest {
    pub range: RangeIdentity,
    /// Range-leader fencing epoch, checked exactly as the append plane checks
    /// it.
    pub fencing_epoch: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SealTailResponse {
    /// The end of the sealed prefix AFTER the seal — the offset a transfer
    /// taken now can reach.
    pub sealed_end: u64,
    /// How many records the seal moved out of the tail. Zero means the tail
    /// was already empty and the call was an idempotent no-op — the sealed
    /// prefix already reached the leader's position — which a retrying
    /// repair must be able to distinguish from progress.
    pub records_sealed: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ListSealedSegmentsResponse {
    /// A CONTIGUOUS ascending run: each entry begins exactly where the
    /// previous one ended, and none is empty. The decoder refuses anything
    /// else, because this is not a list the receiver reads — it is the map it
    /// routes offsets by, and a gap or an overlap in it is a range that cannot
    /// be read across even though every file in it verifies.
    pub segments: Vec<SealedSegmentEntry>,
}

/// Read `length` bytes of one artifact of one sealed segment at `offset`.
///
/// Bounded offset/length reads rather than whole files, so one frame cap
/// serves segments of any size and a slow transfer never holds a
/// segment-sized buffer on either side.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FetchSegmentChunkRequest {
    pub range: RangeIdentity,
    pub fencing_epoch: u64,
    pub segment_id: Uuid,
    pub artifact: SegmentArtifact,
    pub offset: u64,
    /// In `1..=`[`MAX_SEGMENT_CHUNK_BYTES`]; the wire refuses the rest.
    pub length: u32,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FetchSegmentChunkResponse {
    /// Total artifact size. Constant across a transfer because sealed
    /// artifacts are immutable — a receiver that sees it change mid-transfer
    /// is talking to a directory being rewritten and must abandon the copy.
    pub total_bytes: u64,
    /// May be shorter than requested only at end of file.
    pub bytes: Vec<u8>,
}

/// Lineage-aware durable consumer progress. Bound to topic epoch, range
/// generation, segment identity/root, and record position — never a bare
/// integer offset.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LineageCursor {
    pub group_id: Uuid,
    pub topic_id: Uuid,
    pub topic_epoch: u64,
    pub range_id: Uuid,
    pub range_generation: u64,
    pub segment_id: Uuid,
    pub segment_generation: u64,
    pub segment_root: [u8; 32],
    pub record_offset: u64,
    pub record_index: u64,
    pub lineage_transition_id: Option<Uuid>,
    pub checkpoint_generation: u64,
}

/// Consumer → broker request to durably CAS-commit a lineage-aware cursor.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CommitCursorRequest {
    /// Stable idempotency identity chosen by the consumer. Retry an ambiguous
    /// operation with the same value; choose a new value after a definitive
    /// rejection once its prerequisite has changed.
    pub operation_id: Uuid,
    pub member_id: Uuid,
    pub cursor: LineageCursor,
    /// `None` creates the first checkpoint; `Some(g)` is a CAS against `g`.
    pub expected_checkpoint_generation: Option<u64>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CommitCursorResponse {
    pub checkpoint_generation: u64,
}

/// Consumer → broker request to read the durable checkpoint for a group range.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FetchCursorRequest {
    pub group_id: Uuid,
    pub topic_id: Uuid,
    pub range_id: Uuid,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FetchCursorResponse {
    pub cursor: Option<LineageCursor>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Message {
    ClientHello(ClientHello),
    ServerHello(ServerHello),
    ProduceRequest(ProduceRequest),
    ProduceResponse(ProduceResponse),
    FetchRequest(FetchRequest),
    FetchResponse(FetchResponse),
    WindowUpdate(WindowUpdate),
    Error(ErrorResponse),
    Ping,
    Pong,
    ReplicaAppendRequest(ReplicaAppendRequest),
    ReplicaAppendResponse(ReplicaAppendResponse),
    CommittedHwmUpdate(CommittedHwmUpdate),
    ReplicaAppendBatchRequest(ReplicaAppendBatchRequest),
    ReplicaStatusRequest(ReplicaStatusRequest),
    ReplicaStatusResponse(ReplicaStatusResponse),
    ReplicaEpochHistoryRequest(ReplicaEpochHistoryRequest),
    ReplicaEpochHistoryResponse(ReplicaEpochHistoryResponse),
    ReplicaFenceRequest(ReplicaFenceRequest),
    ReplicaFenceResponse(ReplicaFenceResponse),
    CommitCursorRequest(CommitCursorRequest),
    CommitCursorResponse(CommitCursorResponse),
    FetchCursorRequest(FetchCursorRequest),
    FetchCursorResponse(FetchCursorResponse),
    ListSealedSegmentsRequest(ListSealedSegmentsRequest),
    ListSealedSegmentsResponse(ListSealedSegmentsResponse),
    FetchSegmentChunkRequest(FetchSegmentChunkRequest),
    FetchSegmentChunkResponse(FetchSegmentChunkResponse),
    SealTailRequest(SealTailRequest),
    SealTailResponse(SealTailResponse),
}

impl Message {
    fn kind(&self) -> u16 {
        match self {
            Self::ClientHello(_) => 1,
            Self::ServerHello(_) => 2,
            Self::ProduceRequest(_) => 10,
            Self::ProduceResponse(_) => 11,
            Self::FetchRequest(_) => 20,
            Self::FetchResponse(_) => 21,
            Self::WindowUpdate(_) => 30,
            Self::Error(_) => 40,
            Self::Ping => 50,
            Self::Pong => 51,
            Self::ReplicaAppendRequest(_) => 60,
            Self::ReplicaAppendResponse(_) => 61,
            Self::CommittedHwmUpdate(_) => 62,
            Self::ReplicaAppendBatchRequest(_) => 63,
            Self::ReplicaStatusRequest(_) => 65,
            Self::ReplicaStatusResponse(_) => 66,
            Self::ReplicaEpochHistoryRequest(_) => 67,
            Self::ReplicaEpochHistoryResponse(_) => 68,
            // 75/76, NOT the free-looking 69/70. Kind 70 is a live legacy
            // alias that still decodes as `CommitCursorRequest` (the form
            // before it carried an operation identity), so taking it would make
            // an old client's commit request decode as a fence response —
            // silently, since both are well-formed. Allocated above every kind
            // in use instead. 69 is left unused rather than split across the
            // cursor block; a contiguous pair is worth one wasted number.
            Self::ReplicaFenceRequest(_) => 75,
            Self::ReplicaFenceResponse(_) => 76,
            Self::CommitCursorRequest(_) => 74,
            Self::CommitCursorResponse(_) => 71,
            Self::FetchCursorRequest(_) => 72,
            Self::FetchCursorResponse(_) => 73,
            // Contiguous above the fence pair, continuing the replica-plane
            // block. Nothing below 77 is free: 70 is the live legacy cursor
            // alias and 69 stays unused beside it on purpose (see above).
            Self::ListSealedSegmentsRequest(_) => 77,
            Self::ListSealedSegmentsResponse(_) => 78,
            Self::FetchSegmentChunkRequest(_) => 79,
            Self::FetchSegmentChunkResponse(_) => 80,
            Self::SealTailRequest(_) => 81,
            Self::SealTailResponse(_) => 82,
        }
    }
}

/// The replica plane's protocol versions (#634).
///
/// The replica plane had no negotiation: a session opened with its first
/// request, and every peer spoke the same frames. That is version 1, what
/// every release before the handshake speaks. Version 2 opens the session
/// with a [`ReplicaHello`] and is otherwise the same frames; it exists so a
/// LATER wire change (a field in the fence reply, say) can ship as version
/// 3 and be sent only to a peer that negotiated it.
pub const REPLICA_PROTOCOL_LEGACY: u16 = 1;
/// The first replica protocol that opens with a version exchange (#634).
pub const REPLICA_PROTOCOL_HANDSHAKE: u16 = 2;
/// The highest replica protocol this build speaks.
pub const REPLICA_PROTOCOL_MAX: u16 = REPLICA_PROTOCOL_HANDSHAKE;

/// Marks the replica fields inside a hello's nonce (#634).
const REPLICA_HELLO_MARKER: [u8; 4] = *b"VTRP";

/// A replica session's opening version exchange (#634), sent by the side
/// that dials.
///
/// # Why it rides kind 1
///
/// Every replica peer since the plane existed DECODES a [`ClientHello`]
/// (kind 1) - the frame decoder knows the kind - and its replica dispatcher
/// answers it with an `InvalidRequest` error and keeps the session open. A
/// NEW kind would instead fail an older peer's frame decoder and drop the
/// connection, and the frame header has no field an older peer ignores: it
/// refuses a higher minor and any flag. So the hello is a well-formed
/// `ClientHello` with role [`Role::Peer`], and the replica fields sit in its
/// 32-byte `session_nonce` behind a marker (the replica plane has no other
/// use for the nonce). An older peer's typed refusal is how a newer one
/// learns to speak version 1 to it.
///
/// Nonce layout: marker `VTRP` (4), `min_protocol` u16, `max_protocol` u16,
/// `supported_feature_level` u32, then 20 bytes a reader ignores, so a later
/// release can add a field without a new frame.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReplicaHello {
    pub node_id: Uuid,
    pub min_protocol: u16,
    pub max_protocol: u16,
    /// The highest metadata feature level the sender implements.
    pub supported_feature_level: u32,
}

/// The answer to a [`ReplicaHello`] from a peer that speaks the handshake,
/// carried in a [`ServerHello`] the same way.
///
/// Nonce layout: marker `VTRP` (4), `selected_protocol` u16, `max_protocol`
/// u16, `supported_feature_level` u32, then 20 ignored bytes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReplicaHelloAccept {
    pub node_id: Uuid,
    /// The version both sides speak for the rest of the session: the lower
    /// of the two maxima.
    pub selected_protocol: u16,
    pub max_protocol: u16,
    pub supported_feature_level: u32,
}

fn replica_nonce(first: u16, second: u16, level: u32) -> [u8; 32] {
    let mut nonce = [0_u8; 32];
    nonce[..4].copy_from_slice(&REPLICA_HELLO_MARKER);
    nonce[4..6].copy_from_slice(&first.to_be_bytes());
    nonce[6..8].copy_from_slice(&second.to_be_bytes());
    nonce[8..12].copy_from_slice(&level.to_be_bytes());
    nonce
}

fn replica_fields(nonce: &[u8; 32]) -> Option<(u16, u16, u32)> {
    if nonce[..4] != REPLICA_HELLO_MARKER {
        return None;
    }
    Some((
        u16::from_be_bytes([nonce[4], nonce[5]]),
        u16::from_be_bytes([nonce[6], nonce[7]]),
        u32::from_be_bytes([nonce[8], nonce[9], nonce[10], nonce[11]]),
    ))
}

impl ReplicaHello {
    /// The hello as the wire carries it: a [`ClientHello`] an older replica
    /// peer decodes and refuses by type.
    pub fn to_message(self) -> Message {
        Message::ClientHello(ClientHello {
            cluster_id: Uuid::nil(),
            principal_id: self.node_id,
            role: Role::Peer,
            minimum_major: PROTOCOL_MAJOR,
            maximum_major: PROTOCOL_MAJOR,
            requested_max_frame_bytes: 0,
            requested_max_records: 0,
            requested_max_inflight_requests: 0,
            initial_window_bytes: 0,
            session_nonce: replica_nonce(
                self.min_protocol,
                self.max_protocol,
                self.supported_feature_level,
            ),
        })
    }

    /// `None` unless `message` is a replica hello.
    pub fn from_message(message: &Message) -> Option<Self> {
        let Message::ClientHello(hello) = message else {
            return None;
        };
        if hello.role != Role::Peer {
            return None;
        }
        let (min_protocol, max_protocol, supported_feature_level) =
            replica_fields(&hello.session_nonce)?;
        Some(Self {
            node_id: hello.principal_id,
            min_protocol,
            max_protocol,
            supported_feature_level,
        })
    }
}

impl ReplicaHelloAccept {
    pub fn to_message(self) -> Message {
        Message::ServerHello(ServerHello {
            cluster_id: Uuid::nil(),
            node_id: self.node_id,
            selected_major: PROTOCOL_MAJOR,
            selected_minor: PROTOCOL_MINOR,
            max_frame_bytes: 0,
            max_records: 0,
            max_inflight_requests: 0,
            initial_window_bytes: 0,
            session_nonce: replica_nonce(
                self.selected_protocol,
                self.max_protocol,
                self.supported_feature_level,
            ),
        })
    }

    /// `None` unless `message` is an answer to a replica hello.
    pub fn from_message(message: &Message) -> Option<Self> {
        let Message::ServerHello(hello) = message else {
            return None;
        };
        let (selected_protocol, max_protocol, supported_feature_level) =
            replica_fields(&hello.session_nonce)?;
        Some(Self {
            node_id: hello.node_id,
            selected_protocol,
            max_protocol,
            supported_feature_level,
        })
    }
}

/// The replica protocol two peers share: the lower of their maxima, if it
/// is one both speak. `None` when their ranges do not overlap.
pub fn negotiate_replica_protocol(
    local_min: u16,
    local_max: u16,
    peer_min: u16,
    peer_max: u16,
) -> Option<u16> {
    let selected = local_max.min(peer_max);
    (selected >= local_min.max(peer_min) && local_min <= local_max && peer_min <= peer_max)
        .then_some(selected)
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WireFrame {
    pub request_id: u64,
    pub stream_id: u64,
    pub message: Message,
}

pub fn encode_frame(frame: &WireFrame, limits: ProtocolLimits) -> Result<Vec<u8>, ProtocolError> {
    let limits = limits.validate()?;
    let payload_size = encoded_payload_size(&frame.message, limits)?;
    let frame_size = HEADER_LEN
        .checked_add(payload_size)
        .ok_or_else(|| ProtocolError::Limit("frame length overflow".to_owned()))?;
    if frame_size > limits.max_frame_bytes as usize {
        return Err(ProtocolError::Limit(format!(
            "frame is {frame_size} bytes; negotiated maximum is {}",
            limits.max_frame_bytes
        )));
    }
    // Size the exact output before copying caller-owned record bodies. This
    // prevents an oversized outbound value from being materialized and only
    // rejected after the allocation has already crossed the negotiated cap.
    let mut encoded = Vec::with_capacity(frame_size);
    encoded.resize(HEADER_LEN, 0);
    encode_message(&frame.message, &mut encoded)?;
    let payload_len = u32::try_from(encoded.len() - HEADER_LEN)
        .map_err(|_| ProtocolError::Limit("payload length exceeds u32".to_owned()))?;
    encoded[0..4].copy_from_slice(MAGIC);
    encoded[4..6].copy_from_slice(&PROTOCOL_MAJOR.to_be_bytes());
    encoded[6..8].copy_from_slice(&PROTOCOL_MINOR.to_be_bytes());
    encoded[8..10].copy_from_slice(&frame.message.kind().to_be_bytes());
    encoded[10..12].copy_from_slice(&0_u16.to_be_bytes());
    encoded[12..20].copy_from_slice(&frame.request_id.to_be_bytes());
    encoded[20..28].copy_from_slice(&frame.stream_id.to_be_bytes());
    encoded[28..32].copy_from_slice(&payload_len.to_be_bytes());
    let mut hasher = blake3::Hasher::new();
    hasher.update(&encoded[..CHECKSUM_OFFSET]);
    hasher.update(&encoded[HEADER_LEN..]);
    encoded[CHECKSUM_OFFSET..HEADER_LEN].copy_from_slice(hasher.finalize().as_bytes());
    Ok(encoded)
}

/// The payload a `ReplicaAppendRequest` of `records` under `range` encodes
/// to, byte-exact: the encoder's own arithmetic, factored out so admission
/// judges the frame the wire will see and cannot drift from it (#453).
fn replica_append_payload_size(
    range: &RangeIdentity,
    records: &[ProduceRecord],
) -> Result<usize, ProtocolError> {
    fn add(total: &mut usize, value: usize) -> Result<(), ProtocolError> {
        *total = total
            .checked_add(value)
            .ok_or_else(|| ProtocolError::Limit("payload length overflow".to_owned()))?;
        Ok(())
    }
    fn bytes_size(value: &[u8]) -> Result<usize, ProtocolError> {
        let _ = u32::try_from(value.len())
            .map_err(|_| ProtocolError::Limit("byte string exceeds u32".to_owned()))?;
        4_usize
            .checked_add(value.len())
            .ok_or_else(|| ProtocolError::Limit("byte string length overflow".to_owned()))
    }
    validate_topic(&range.topic)?;
    let mut size = bytes_size(range.topic.as_bytes())?
        .checked_add(8 + 16 + 8)
        .ok_or_else(|| ProtocolError::Limit("range length overflow".to_owned()))?;
    // fencing_epoch, leader_node_id, expected_base_offset, producer_id,
    // producer_epoch, first_sequence, record count.
    add(&mut size, 8 + 16 + 8 + 16 + 8 + 8 + 4)?;
    for record in records {
        add(&mut size, 8)?; // timestamp
        add(&mut size, bytes_size(&record.key)?)?;
        add(&mut size, bytes_size(&record.value)?)?;
    }
    Ok(size)
}

/// The frame a `ReplicaAppendRequest` of `records` under `range` would be on
/// the wire, byte-exact, header included (#453): what a leader must judge
/// against a replica plane's `max_frame_bytes` BEFORE appending, so a request
/// the plane could never carry is refused by name instead of failing a
/// quorum forever. The record-count bound is judged separately by the caller.
pub fn replica_append_frame_size(
    range: &RangeIdentity,
    records: &[ProduceRecord],
) -> Result<usize, ProtocolError> {
    HEADER_LEN
        .checked_add(replica_append_payload_size(range, records)?)
        .ok_or_else(|| ProtocolError::Limit("frame length overflow".to_owned()))
}

fn encoded_payload_size(message: &Message, limits: ProtocolLimits) -> Result<usize, ProtocolError> {
    fn add(total: &mut usize, value: usize) -> Result<(), ProtocolError> {
        *total = total
            .checked_add(value)
            .ok_or_else(|| ProtocolError::Limit("payload length overflow".to_owned()))?;
        Ok(())
    }
    fn bytes_size(value: &[u8]) -> Result<usize, ProtocolError> {
        let _ = u32::try_from(value.len())
            .map_err(|_| ProtocolError::Limit("byte string exceeds u32".to_owned()))?;
        4_usize
            .checked_add(value.len())
            .ok_or_else(|| ProtocolError::Limit("byte string length overflow".to_owned()))
    }
    fn range_size(range: &RangeIdentity) -> Result<usize, ProtocolError> {
        validate_topic(&range.topic)?;
        bytes_size(range.topic.as_bytes())?
            .checked_add(8 + 16 + 8)
            .ok_or_else(|| ProtocolError::Limit("range length overflow".to_owned()))
    }
    fn record_count(count: usize, limits: ProtocolLimits) -> Result<(), ProtocolError> {
        let count = u32::try_from(count)
            .map_err(|_| ProtocolError::Limit("record count exceeds u32".to_owned()))?;
        if count > limits.max_records {
            return Err(ProtocolError::Limit(format!(
                "record count is {count}; negotiated maximum is {}",
                limits.max_records
            )));
        }
        Ok(())
    }

    let total =
        match message {
            Message::ClientHello(_) => 16 + 16 + 1 + 2 + 2 + 4 + 4 + 4 + 8 + 32,
            Message::ServerHello(_) => 16 + 16 + 2 + 2 + 4 + 4 + 4 + 8 + 32,
            Message::WindowUpdate(_) => 8,
            Message::Ping | Message::Pong => 0,
            Message::Error(value) => {
                if value.message.len() > MAX_ERROR_BYTES {
                    return Err(ProtocolError::Limit(format!(
                        "error message exceeds {MAX_ERROR_BYTES} bytes"
                    )));
                }
                2 + 1 + bytes_size(value.message.as_bytes())?
            }
            Message::ProduceRequest(value) => {
                if value.records.is_empty() {
                    return Err(ProtocolError::InvalidFrame(
                        "produce request has no records".to_owned(),
                    ));
                }
                record_count(value.records.len(), limits)?;
                let mut size = range_size(&value.range)? + 8 + 16 + 8 + 8 + 1 + 4;
                for record in &value.records {
                    add(&mut size, 8)?;
                    add(&mut size, bytes_size(&record.key)?)?;
                    add(&mut size, bytes_size(&record.value)?)?;
                }
                size
            }
            Message::ProduceResponse(value) => {
                record_count(value.outcomes.len(), limits)?;
                4_usize
                    .checked_add(value.outcomes.len().checked_mul(9).ok_or_else(|| {
                        ProtocolError::Limit("produce response overflow".to_owned())
                    })?)
                    .and_then(|size| size.checked_add(8))
                    .ok_or_else(|| ProtocolError::Limit("produce response overflow".to_owned()))?
            }
            Message::FetchRequest(value) => {
                if value.max_bytes == 0
                    || value.max_records == 0
                    || value.max_records > limits.max_records
                {
                    return Err(ProtocolError::Limit(format!(
                        "fetch limits must be non-zero and max_records must not exceed {}",
                        limits.max_records
                    )));
                }
                range_size(&value.range)? + 8 + 8 + 4 + 4
            }
            Message::FetchResponse(value) => {
                record_count(value.records.len(), limits)?;
                let mut size = 4 + 8 + 8;
                for record in &value.records {
                    add(&mut size, 8 + 8)?;
                    add(&mut size, bytes_size(&record.key)?)?;
                    add(&mut size, bytes_size(&record.value)?)?;
                }
                size
            }
            Message::ReplicaAppendRequest(value) => {
                if value.records.is_empty() {
                    return Err(ProtocolError::InvalidFrame(
                        "replica append request has no records".to_owned(),
                    ));
                }
                record_count(value.records.len(), limits)?;
                replica_append_payload_size(&value.range, &value.records)?
            }
            Message::ReplicaAppendResponse(_) => 8,
            Message::CommittedHwmUpdate(value) => range_size(&value.range)? + 8 + 8,
            Message::ReplicaAppendBatchRequest(value) => {
                let mut size = 4usize;
                for request in &value.requests {
                    if request.records.is_empty() {
                        return Err(ProtocolError::InvalidFrame(
                            "replica append batch member has no records".to_owned(),
                        ));
                    }
                    record_count(request.records.len(), limits)?;
                    add(
                        &mut size,
                        range_size(&request.range)? + 8 + 16 + 8 + 16 + 8 + 8 + 4,
                    )?;
                    for record in &request.records {
                        add(&mut size, 8)?;
                        add(&mut size, bytes_size(&record.key)?)?;
                        add(&mut size, bytes_size(&record.value)?)?;
                    }
                }
                size
            }
            Message::ReplicaStatusRequest(value) => range_size(&value.range)?,
            Message::ReplicaStatusResponse(_) => 8 + 8,
            Message::ReplicaEpochHistoryRequest(value) => range_size(&value.range)?,
            Message::ReplicaEpochHistoryResponse(value) => {
                // Bounded HERE, not only in the writer below: this branch is
                // what `encode_frame` reserves from, so checking downstream
                // means an over-long history allocates before it is refused.
                if value.epoch_starts.len() > MAX_REPLICA_EPOCH_STARTS {
                    return Err(ProtocolError::Limit("epoch history too long".to_owned()));
                }
                4 + value.epoch_starts.len() * 16
            }
            Message::ReplicaFenceRequest(value) => {
                if value.leader_epoch_starts.len() > MAX_REPLICA_EPOCH_STARTS {
                    return Err(ProtocolError::Limit("epoch history too long".to_owned()));
                }
                range_size(&value.range)? + 8 + 4 + value.leader_epoch_starts.len() * 16
            }
            Message::ReplicaFenceResponse(value) => {
                if value.epoch_starts.len() > MAX_REPLICA_EPOCH_STARTS {
                    return Err(ProtocolError::Limit("epoch history too long".to_owned()));
                }
                8 + 8 + 8 + 8 + 4 + value.epoch_starts.len() * 16
            }
            Message::CommitCursorRequest(value) => {
                lineage_cursor_size(&value.cursor)?
                    + 16
                    + 16
                    + optional_u64_size(value.expected_checkpoint_generation)
            }
            Message::CommitCursorResponse(_) => 8,
            Message::FetchCursorRequest(_) => 16 + 16 + 16,
            Message::FetchCursorResponse(value) => match &value.cursor {
                None => 1,
                Some(cursor) => 1 + lineage_cursor_size(cursor)?,
            },
            Message::ListSealedSegmentsRequest(value) => range_size(&value.range)? + 8,
            Message::ListSealedSegmentsResponse(value) => {
                // Bounded HERE, not only in the writer: this branch is what
                // `encode_frame` reserves from, exactly as with the epoch
                // history above.
                if value.segments.len() > MAX_SEALED_SEGMENT_LISTING {
                    return Err(ProtocolError::Limit(
                        "sealed segment listing too long".to_owned(),
                    ));
                }
                4 + value.segments.len() * (16 + 8 + 8 + 8 + 8 + 8)
            }
            Message::FetchSegmentChunkRequest(value) => {
                validate_chunk_length(value.length)?;
                range_size(&value.range)? + 8 + 16 + 1 + 8 + 4
            }
            Message::FetchSegmentChunkResponse(value) => {
                if value.bytes.len() > MAX_SEGMENT_CHUNK_BYTES as usize {
                    return Err(ProtocolError::Limit(format!(
                        "segment chunk exceeds {MAX_SEGMENT_CHUNK_BYTES} bytes"
                    )));
                }
                8 + bytes_size(&value.bytes)?
            }
            Message::SealTailRequest(value) => range_size(&value.range)? + 8,
            Message::SealTailResponse(_) => 8 + 8,
        };
    if total > limits.max_payload_bytes() {
        return Err(ProtocolError::Limit(format!(
            "payload is {total} bytes; negotiated maximum is {}",
            limits.max_payload_bytes()
        )));
    }
    Ok(total)
}

pub fn decode_frame(encoded: &[u8], limits: ProtocolLimits) -> Result<WireFrame, ProtocolError> {
    let limits = limits.validate()?;
    if encoded.len() < HEADER_LEN {
        return Err(ProtocolError::InvalidFrame(
            "truncated frame header".to_owned(),
        ));
    }
    if encoded.len() > limits.max_frame_bytes as usize {
        return Err(ProtocolError::Limit(format!(
            "frame is {} bytes; negotiated maximum is {}",
            encoded.len(),
            limits.max_frame_bytes
        )));
    }
    let header = decode_header(&encoded[..HEADER_LEN], limits)?;
    if encoded.len() != HEADER_LEN + header.payload_len {
        return Err(ProtocolError::InvalidFrame(format!(
            "declared payload is {} bytes but frame contains {}",
            header.payload_len,
            encoded.len() - HEADER_LEN
        )));
    }
    verify_checksum(&encoded[..HEADER_LEN], &encoded[HEADER_LEN..])?;
    let mut decoder = Decoder::new(&encoded[HEADER_LEN..]);
    let message = decode_message(header.kind, &mut decoder, limits)?;
    decoder.finish()?;
    Ok(WireFrame {
        request_id: header.request_id,
        stream_id: header.stream_id,
        message,
    })
}

pub async fn read_frame<R: AsyncRead + Unpin>(
    reader: &mut R,
    limits: ProtocolLimits,
) -> Result<Option<WireFrame>, ProtocolError> {
    let limits = limits.validate()?;
    let mut header = [0_u8; HEADER_LEN];
    let mut first = [0_u8; 1];
    match reader.read(&mut first).await? {
        0 => return Ok(None),
        1 => header[0] = first[0],
        _ => unreachable!(),
    }
    reader.read_exact(&mut header[1..]).await?;
    let decoded = decode_header(&header, limits)?;
    let mut payload = vec![0_u8; decoded.payload_len];
    reader.read_exact(&mut payload).await?;
    verify_checksum(&header, &payload)?;
    let mut decoder = Decoder::new(&payload);
    let message = decode_message(decoded.kind, &mut decoder, limits)?;
    decoder.finish()?;
    Ok(Some(WireFrame {
        request_id: decoded.request_id,
        stream_id: decoded.stream_id,
        message,
    }))
}

pub async fn write_frame<W: AsyncWrite + Unpin>(
    writer: &mut W,
    frame: &WireFrame,
    limits: ProtocolLimits,
) -> Result<(), ProtocolError> {
    let encoded = encode_frame(frame, limits)?;
    writer.write_all(&encoded).await?;
    writer.flush().await?;
    Ok(())
}

struct Header {
    kind: u16,
    request_id: u64,
    stream_id: u64,
    payload_len: usize,
}

fn decode_header(header: &[u8], limits: ProtocolLimits) -> Result<Header, ProtocolError> {
    if header.len() != HEADER_LEN || &header[0..4] != MAGIC {
        return Err(ProtocolError::InvalidFrame(
            "invalid frame magic".to_owned(),
        ));
    }
    let major = u16::from_be_bytes(header[4..6].try_into().expect("fixed slice"));
    let minor = u16::from_be_bytes(header[6..8].try_into().expect("fixed slice"));
    if major != PROTOCOL_MAJOR || minor > PROTOCOL_MINOR {
        return Err(ProtocolError::UnsupportedVersion { major, minor });
    }
    let kind = u16::from_be_bytes(header[8..10].try_into().expect("fixed slice"));
    if !matches!(
        kind,
        1 | 2
            | 10
            | 11
            | 20
            | 21
            | 30
            | 40
            | 50
            | 51
            | 60
            | 61
            | 62
            | 63
            | 65
            | 66
            | 67
            | 68
            | 70
            | 71
            | 72
            | 73
            | 74
            | 75
            | 76
            | 77
            | 78
            | 79
            | 80
            | 81
            | 82
    ) {
        return Err(ProtocolError::UnknownKind(kind));
    }
    let flags = u16::from_be_bytes(header[10..12].try_into().expect("fixed slice"));
    if flags != 0 {
        return Err(ProtocolError::InvalidFrame(format!(
            "unsupported frame flags {flags:#06x}"
        )));
    }
    let payload_len = u32::from_be_bytes(header[28..32].try_into().expect("fixed slice")) as usize;
    if payload_len > limits.max_payload_bytes() {
        return Err(ProtocolError::Limit(format!(
            "payload is {payload_len} bytes; negotiated maximum is {}",
            limits.max_payload_bytes()
        )));
    }
    Ok(Header {
        kind,
        request_id: u64::from_be_bytes(header[12..20].try_into().expect("fixed slice")),
        stream_id: u64::from_be_bytes(header[20..28].try_into().expect("fixed slice")),
        payload_len,
    })
}

fn verify_checksum(header: &[u8], payload: &[u8]) -> Result<(), ProtocolError> {
    let mut hasher = blake3::Hasher::new();
    hasher.update(&header[..CHECKSUM_OFFSET]);
    hasher.update(payload);
    if header[CHECKSUM_OFFSET..HEADER_LEN] != *hasher.finalize().as_bytes() {
        return Err(ProtocolError::ChecksumMismatch);
    }
    Ok(())
}

fn encode_message(message: &Message, out: &mut Vec<u8>) -> Result<(), ProtocolError> {
    match message {
        Message::ClientHello(value) => {
            put_uuid(out, value.cluster_id);
            put_uuid(out, value.principal_id);
            put_u8(out, value.role as u8);
            put_u16(out, value.minimum_major);
            put_u16(out, value.maximum_major);
            put_u32(out, value.requested_max_frame_bytes);
            put_u32(out, value.requested_max_records);
            put_u32(out, value.requested_max_inflight_requests);
            put_u64(out, value.initial_window_bytes);
            out.extend_from_slice(&value.session_nonce);
        }
        Message::ServerHello(value) => {
            put_uuid(out, value.cluster_id);
            put_uuid(out, value.node_id);
            put_u16(out, value.selected_major);
            put_u16(out, value.selected_minor);
            put_u32(out, value.max_frame_bytes);
            put_u32(out, value.max_records);
            put_u32(out, value.max_inflight_requests);
            put_u64(out, value.initial_window_bytes);
            out.extend_from_slice(&value.session_nonce);
        }
        Message::ProduceRequest(value) => {
            put_range(out, &value.range)?;
            put_u64(out, value.fencing_epoch);
            put_uuid(out, value.producer_id);
            put_u64(out, value.producer_epoch);
            put_u64(out, value.first_sequence);
            put_u8(out, value.durability as u8);
            put_u32(out, checked_count(value.records.len())?);
            for record in &value.records {
                put_i64(out, record.timestamp_millis);
                put_bytes(out, &record.key)?;
                put_bytes(out, &record.value)?;
            }
        }
        Message::ProduceResponse(value) => {
            put_u32(out, checked_count(value.outcomes.len())?);
            for outcome in &value.outcomes {
                put_u64(out, outcome.offset);
                put_u8(out, u8::from(outcome.duplicate));
            }
            put_u64(out, value.committed_next_offset);
        }
        Message::FetchRequest(value) => {
            put_range(out, &value.range)?;
            put_u64(out, value.fencing_epoch);
            put_u64(out, value.start_offset);
            put_u32(out, value.max_bytes);
            put_u32(out, value.max_records);
        }
        Message::FetchResponse(value) => {
            put_u32(out, checked_count(value.records.len())?);
            for record in &value.records {
                put_u64(out, record.offset);
                put_i64(out, record.timestamp_millis);
                put_bytes(out, &record.key)?;
                put_bytes(out, &record.value)?;
            }
            put_u64(out, value.next_offset);
            put_u64(out, value.committed_high_watermark);
        }
        Message::WindowUpdate(value) => put_u64(out, value.additional_bytes),
        Message::Error(value) => {
            put_u16(out, value.code as u16);
            put_u8(out, u8::from(value.retryable));
            if value.message.len() > MAX_ERROR_BYTES {
                return Err(ProtocolError::Limit(format!(
                    "error message exceeds {MAX_ERROR_BYTES} bytes"
                )));
            }
            put_string(out, &value.message)?;
        }
        Message::Ping | Message::Pong => {}
        Message::ReplicaAppendRequest(value) => {
            put_range(out, &value.range)?;
            put_u64(out, value.fencing_epoch);
            put_uuid(out, value.leader_node_id);
            put_u64(out, value.expected_base_offset);
            put_uuid(out, value.producer_id);
            put_u64(out, value.producer_epoch);
            put_u64(out, value.first_sequence);
            put_u32(out, checked_count(value.records.len())?);
            for record in &value.records {
                put_i64(out, record.timestamp_millis);
                put_bytes(out, &record.key)?;
                put_bytes(out, &record.value)?;
            }
        }
        Message::ReplicaAppendResponse(value) => {
            put_u64(out, value.local_committed_offset);
        }
        Message::CommittedHwmUpdate(value) => {
            put_range(out, &value.range)?;
            put_u64(out, value.fencing_epoch);
            put_u64(out, value.committed_high_watermark);
        }
        Message::ReplicaAppendBatchRequest(value) => {
            put_u32(out, checked_count(value.requests.len())?);
            for request in &value.requests {
                if request.records.is_empty() {
                    return Err(ProtocolError::InvalidFrame(
                        "replica append batch member has no records".to_owned(),
                    ));
                }
                put_range(out, &request.range)?;
                put_u64(out, request.fencing_epoch);
                put_uuid(out, request.leader_node_id);
                put_u64(out, request.expected_base_offset);
                put_uuid(out, request.producer_id);
                put_u64(out, request.producer_epoch);
                put_u64(out, request.first_sequence);
                put_u32(out, checked_count(request.records.len())?);
                for record in &request.records {
                    put_i64(out, record.timestamp_millis);
                    put_bytes(out, &record.key)?;
                    put_bytes(out, &record.value)?;
                }
            }
        }
        Message::ReplicaStatusRequest(value) => put_range(out, &value.range)?,
        Message::ReplicaStatusResponse(value) => {
            put_u64(out, value.local_committed_offset);
            put_u64(out, value.next_offset);
        }
        Message::ReplicaEpochHistoryRequest(value) => put_range(out, &value.range)?,
        Message::ReplicaEpochHistoryResponse(value) => {
            if value.epoch_starts.len() > MAX_REPLICA_EPOCH_STARTS {
                return Err(ProtocolError::Limit("epoch history too long".to_owned()));
            }
            put_u32(out, value.epoch_starts.len() as u32);
            for entry in &value.epoch_starts {
                put_u64(out, entry.epoch);
                put_u64(out, entry.start_offset);
            }
        }
        Message::ReplicaFenceRequest(value) => {
            put_range(out, &value.range)?;
            put_u64(out, value.fencing_epoch);
            if value.leader_epoch_starts.len() > MAX_REPLICA_EPOCH_STARTS {
                return Err(ProtocolError::Limit("epoch history too long".to_owned()));
            }
            put_u32(out, value.leader_epoch_starts.len() as u32);
            for entry in &value.leader_epoch_starts {
                put_u64(out, entry.epoch);
                put_u64(out, entry.start_offset);
            }
        }
        Message::ReplicaFenceResponse(value) => {
            if value.epoch_starts.len() > MAX_REPLICA_EPOCH_STARTS {
                return Err(ProtocolError::Limit("epoch history too long".to_owned()));
            }
            put_u64(out, value.fencing_epoch);
            put_u64(out, value.local_committed_offset);
            put_u64(out, value.next_offset);
            put_u64(out, value.truncated_records);
            put_u32(out, value.epoch_starts.len() as u32);
            for entry in &value.epoch_starts {
                put_u64(out, entry.epoch);
                put_u64(out, entry.start_offset);
            }
        }
        Message::CommitCursorRequest(value) => {
            put_uuid(out, value.operation_id);
            put_uuid(out, value.member_id);
            put_lineage_cursor(out, &value.cursor);
            put_optional_u64(out, value.expected_checkpoint_generation);
        }
        Message::CommitCursorResponse(value) => {
            put_u64(out, value.checkpoint_generation);
        }
        Message::FetchCursorRequest(value) => {
            put_uuid(out, value.group_id);
            put_uuid(out, value.topic_id);
            put_uuid(out, value.range_id);
        }
        Message::FetchCursorResponse(value) => match &value.cursor {
            None => put_u8(out, 0),
            Some(cursor) => {
                put_u8(out, 1);
                put_lineage_cursor(out, cursor);
            }
        },
        Message::ListSealedSegmentsRequest(value) => {
            put_range(out, &value.range)?;
            put_u64(out, value.fencing_epoch);
        }
        Message::ListSealedSegmentsResponse(value) => {
            if value.segments.len() > MAX_SEALED_SEGMENT_LISTING {
                return Err(ProtocolError::Limit(
                    "sealed segment listing too long".to_owned(),
                ));
            }
            put_u32(out, value.segments.len() as u32);
            for entry in &value.segments {
                put_uuid(out, entry.segment_id);
                put_u64(out, entry.base_offset);
                put_u64(out, entry.next_offset);
                put_u64(out, entry.segment_bytes);
                put_u64(out, entry.manifest_bytes);
                put_u64(out, entry.producers_bytes);
            }
        }
        Message::FetchSegmentChunkRequest(value) => {
            validate_chunk_length(value.length)?;
            put_range(out, &value.range)?;
            put_u64(out, value.fencing_epoch);
            put_uuid(out, value.segment_id);
            put_u8(out, value.artifact as u8);
            put_u64(out, value.offset);
            put_u32(out, value.length);
        }
        Message::FetchSegmentChunkResponse(value) => {
            if value.bytes.len() > MAX_SEGMENT_CHUNK_BYTES as usize {
                return Err(ProtocolError::Limit(format!(
                    "segment chunk exceeds {MAX_SEGMENT_CHUNK_BYTES} bytes"
                )));
            }
            put_u64(out, value.total_bytes);
            put_bytes(out, &value.bytes)?;
        }
        Message::SealTailRequest(value) => {
            put_range(out, &value.range)?;
            put_u64(out, value.fencing_epoch);
        }
        Message::SealTailResponse(value) => {
            put_u64(out, value.sealed_end);
            put_u64(out, value.records_sealed);
        }
    }
    Ok(())
}

fn decode_message(
    kind: u16,
    decoder: &mut Decoder<'_>,
    limits: ProtocolLimits,
) -> Result<Message, ProtocolError> {
    Ok(match kind {
        1 => Message::ClientHello(ClientHello {
            cluster_id: decoder.uuid()?,
            principal_id: decoder.uuid()?,
            role: Role::decode(decoder.u8()?)?,
            minimum_major: decoder.u16()?,
            maximum_major: decoder.u16()?,
            requested_max_frame_bytes: decoder.u32()?,
            requested_max_records: decoder.u32()?,
            requested_max_inflight_requests: decoder.u32()?,
            initial_window_bytes: decoder.u64()?,
            session_nonce: decoder.array()?,
        }),
        2 => Message::ServerHello(ServerHello {
            cluster_id: decoder.uuid()?,
            node_id: decoder.uuid()?,
            selected_major: decoder.u16()?,
            selected_minor: decoder.u16()?,
            max_frame_bytes: decoder.u32()?,
            max_records: decoder.u32()?,
            max_inflight_requests: decoder.u32()?,
            initial_window_bytes: decoder.u64()?,
            session_nonce: decoder.array()?,
        }),
        10 => {
            let range = decoder.range()?;
            let fencing_epoch = decoder.u64()?;
            let producer_id = decoder.uuid()?;
            let producer_epoch = decoder.u64()?;
            let first_sequence = decoder.u64()?;
            let durability = Durability::decode(decoder.u8()?)?;
            let count = decoder.count(limits.max_records)?;
            if count == 0 {
                return Err(ProtocolError::InvalidFrame(
                    "produce request has no records".to_owned(),
                ));
            }
            let mut records = Vec::with_capacity(count);
            for _ in 0..count {
                records.push(ProduceRecord {
                    timestamp_millis: decoder.i64()?,
                    key: decoder.bytes()?,
                    value: decoder.bytes()?,
                });
            }
            Message::ProduceRequest(ProduceRequest {
                range,
                fencing_epoch,
                producer_id,
                producer_epoch,
                first_sequence,
                durability,
                records,
            })
        }
        11 => {
            let count = decoder.count(limits.max_records)?;
            let mut outcomes = Vec::with_capacity(count);
            for _ in 0..count {
                outcomes.push(ProduceOutcome {
                    offset: decoder.u64()?,
                    duplicate: decoder.boolean()?,
                });
            }
            Message::ProduceResponse(ProduceResponse {
                outcomes,
                committed_next_offset: decoder.u64()?,
            })
        }
        20 => {
            let range = decoder.range()?;
            let fencing_epoch = decoder.u64()?;
            let start_offset = decoder.u64()?;
            let max_bytes = decoder.u32()?;
            let max_records = decoder.u32()?;
            if max_bytes == 0 || max_records == 0 || max_records > limits.max_records {
                return Err(ProtocolError::Limit(format!(
                    "fetch limits must be non-zero and max_records must not exceed {}",
                    limits.max_records
                )));
            }
            Message::FetchRequest(FetchRequest {
                range,
                fencing_epoch,
                start_offset,
                max_bytes,
                max_records,
            })
        }
        21 => {
            let count = decoder.count(limits.max_records)?;
            let mut records = Vec::with_capacity(count);
            for _ in 0..count {
                records.push(FetchedRecord {
                    offset: decoder.u64()?,
                    timestamp_millis: decoder.i64()?,
                    key: decoder.bytes()?,
                    value: decoder.bytes()?,
                });
            }
            Message::FetchResponse(FetchResponse {
                records,
                next_offset: decoder.u64()?,
                committed_high_watermark: decoder.u64()?,
            })
        }
        30 => Message::WindowUpdate(WindowUpdate {
            additional_bytes: decoder.u64()?,
        }),
        40 => {
            let code = ErrorCode::decode(decoder.u16()?)?;
            let retryable = decoder.boolean()?;
            let message = decoder.string(MAX_ERROR_BYTES)?;
            Message::Error(ErrorResponse {
                code,
                retryable,
                message,
            })
        }
        50 => Message::Ping,
        51 => Message::Pong,
        60 => {
            let range = decoder.range()?;
            let fencing_epoch = decoder.u64()?;
            let leader_node_id = decoder.uuid()?;
            let expected_base_offset = decoder.u64()?;
            let producer_id = decoder.uuid()?;
            let producer_epoch = decoder.u64()?;
            let first_sequence = decoder.u64()?;
            let count = decoder.count(limits.max_records)?;
            if count == 0 {
                return Err(ProtocolError::InvalidFrame(
                    "replica append request has no records".to_owned(),
                ));
            }
            let mut records = Vec::with_capacity(count);
            for _ in 0..count {
                records.push(ProduceRecord {
                    timestamp_millis: decoder.i64()?,
                    key: decoder.bytes()?,
                    value: decoder.bytes()?,
                });
            }
            Message::ReplicaAppendRequest(ReplicaAppendRequest {
                range,
                fencing_epoch,
                leader_node_id,
                expected_base_offset,
                producer_id,
                producer_epoch,
                first_sequence,
                records,
            })
        }
        61 => Message::ReplicaAppendResponse(ReplicaAppendResponse {
            local_committed_offset: decoder.u64()?,
        }),
        62 => Message::CommittedHwmUpdate(CommittedHwmUpdate {
            range: decoder.range()?,
            fencing_epoch: decoder.u64()?,
            committed_high_watermark: decoder.u64()?,
        }),
        63 => {
            let count = decoder.count(limits.max_records)?;
            let mut requests = Vec::with_capacity(count);
            for _ in 0..count {
                let range = decoder.range()?;
                let fencing_epoch = decoder.u64()?;
                let leader_node_id = decoder.uuid()?;
                let expected_base_offset = decoder.u64()?;
                let producer_id = decoder.uuid()?;
                let producer_epoch = decoder.u64()?;
                let first_sequence = decoder.u64()?;
                let record_count = decoder.count(limits.max_records)?;
                if record_count == 0 {
                    return Err(ProtocolError::InvalidFrame(
                        "replica append batch member has no records".to_owned(),
                    ));
                }
                let mut records = Vec::with_capacity(record_count);
                for _ in 0..record_count {
                    records.push(ProduceRecord {
                        timestamp_millis: decoder.i64()?,
                        key: decoder.bytes()?,
                        value: decoder.bytes()?,
                    });
                }
                requests.push(ReplicaAppendRequest {
                    range,
                    fencing_epoch,
                    leader_node_id,
                    expected_base_offset,
                    producer_id,
                    producer_epoch,
                    first_sequence,
                    records,
                });
            }
            Message::ReplicaAppendBatchRequest(ReplicaAppendBatchRequest { requests })
        }
        65 => Message::ReplicaStatusRequest(ReplicaStatusRequest {
            range: decoder.range()?,
        }),
        66 => Message::ReplicaStatusResponse(ReplicaStatusResponse {
            local_committed_offset: decoder.u64()?,
            next_offset: decoder.u64()?,
        }),
        67 => Message::ReplicaEpochHistoryRequest(ReplicaEpochHistoryRequest {
            range: decoder.range()?,
        }),
        68 => Message::ReplicaEpochHistoryResponse(ReplicaEpochHistoryResponse {
            epoch_starts: decode_epoch_starts(decoder)?,
        }),
        75 => Message::ReplicaFenceRequest(ReplicaFenceRequest {
            range: decoder.range()?,
            fencing_epoch: decoder.u64()?,
            leader_epoch_starts: decode_epoch_starts(decoder)?,
        }),
        76 => {
            let fencing_epoch = decoder.u64()?;
            let local_committed_offset = decoder.u64()?;
            let next_offset = decoder.u64()?;
            let truncated_records = decoder.u64()?;
            Message::ReplicaFenceResponse(ReplicaFenceResponse {
                fencing_epoch,
                local_committed_offset,
                next_offset,
                epoch_starts: decode_epoch_starts(decoder)?,
                truncated_records,
            })
        }
        70 => Message::CommitCursorRequest(CommitCursorRequest {
            // Legacy kind 70 did not carry an operation identity. Decode it
            // as nil so the broker rejects it explicitly instead of caching
            // content-derived failures. Kind 74 is the retry-safe form.
            operation_id: Uuid::nil(),
            member_id: decoder.uuid()?,
            cursor: decode_lineage_cursor(decoder)?,
            expected_checkpoint_generation: decode_optional_u64(decoder)?,
        }),
        74 => Message::CommitCursorRequest(CommitCursorRequest {
            operation_id: decoder.uuid()?,
            member_id: decoder.uuid()?,
            cursor: decode_lineage_cursor(decoder)?,
            expected_checkpoint_generation: decode_optional_u64(decoder)?,
        }),
        71 => Message::CommitCursorResponse(CommitCursorResponse {
            checkpoint_generation: decoder.u64()?,
        }),
        72 => Message::FetchCursorRequest(FetchCursorRequest {
            group_id: decoder.uuid()?,
            topic_id: decoder.uuid()?,
            range_id: decoder.uuid()?,
        }),
        73 => {
            let cursor = if decoder.boolean()? {
                Some(decode_lineage_cursor(decoder)?)
            } else {
                None
            };
            Message::FetchCursorResponse(FetchCursorResponse { cursor })
        }
        77 => Message::ListSealedSegmentsRequest(ListSealedSegmentsRequest {
            range: decoder.range()?,
            fencing_epoch: decoder.u64()?,
        }),
        78 => {
            let count = decoder.u32()? as usize;
            if count > MAX_SEALED_SEGMENT_LISTING {
                return Err(ProtocolError::Limit(
                    "sealed segment listing too long".to_owned(),
                ));
            }
            let mut segments = Vec::with_capacity(count);
            let mut previous_next: Option<u64> = None;
            for _ in 0..count {
                let entry = SealedSegmentEntry {
                    segment_id: decoder.uuid()?,
                    base_offset: decoder.u64()?,
                    next_offset: decoder.u64()?,
                    segment_bytes: decoder.u64()?,
                    manifest_bytes: decoder.u64()?,
                    producers_bytes: decoder.u64()?,
                };
                // The listing is a peer's claim and the receiver routes
                // offsets by it, so its shape is enforced on the way IN, like
                // the epoch history: primaries that exist, a non-empty
                // interval, and a prefix that is genuinely CONTIGUOUS.
                //
                // A zero-byte `.segment` or manifest cannot have been sealed
                // by this code, and neither can a segment holding no offsets:
                // a roll only happens because records were written, so
                // `next_offset == base_offset` describes a file this system
                // does not produce.
                if entry.next_offset <= entry.base_offset
                    || entry.segment_bytes == 0
                    || entry.manifest_bytes == 0
                {
                    return Err(ProtocolError::InvalidFrame(
                        "sealed segment entry is malformed".to_owned(),
                    ));
                }
                // Ascending was not enough. Segments roll, so the sealed
                // prefix a leader serves is contiguous by construction: each
                // interval begins exactly where its predecessor ended. Merely
                // requiring the base offsets to increase accepted listings
                // with GAPS (offsets no listed segment holds) and OVERLAPS
                // (offsets two of them claim), and every file in such a
                // listing verifies individually — the damage is only visible
                // in how they fit together, which is to say only here.
                //
                // A receiver that installed one would hold a range it cannot
                // read across: a fetch walking the prefix either falls into a
                // hole or reads the same offsets twice.
                if let Some(previous) = previous_next {
                    if entry.base_offset != previous {
                        return Err(ProtocolError::InvalidFrame(format!(
                            "sealed segment listing is not contiguous: an entry begins at \
                             {} where the previous one ended at {previous}",
                            entry.base_offset
                        )));
                    }
                }
                previous_next = Some(entry.next_offset);
                segments.push(entry);
            }
            Message::ListSealedSegmentsResponse(ListSealedSegmentsResponse { segments })
        }
        79 => {
            let range = decoder.range()?;
            let fencing_epoch = decoder.u64()?;
            let segment_id = decoder.uuid()?;
            let artifact = SegmentArtifact::decode(decoder.u8()?)?;
            let offset = decoder.u64()?;
            let length = decoder.u32()?;
            validate_chunk_length(length)?;
            Message::FetchSegmentChunkRequest(FetchSegmentChunkRequest {
                range,
                fencing_epoch,
                segment_id,
                artifact,
                offset,
                length,
            })
        }
        80 => {
            let total_bytes = decoder.u64()?;
            // Bounded on the LENGTH PREFIX, before the copy. Decoding first
            // and measuring afterwards enforced the limit on what was kept,
            // not on what was allocated: a peer could name any size the
            // negotiated frame cap allows — 8 MiB by default, 64 MiB at the
            // ceiling — and the receiver would allocate all of it, then refuse
            // it. The per-chunk memory bound this constant advertises has to
            // hold against a hostile sender, which is the only sender it
            // matters for.
            let bytes = decoder.bounded_bytes(MAX_SEGMENT_CHUNK_BYTES as usize, "segment chunk")?;
            Message::FetchSegmentChunkResponse(FetchSegmentChunkResponse { total_bytes, bytes })
        }
        81 => Message::SealTailRequest(SealTailRequest {
            range: decoder.range()?,
            fencing_epoch: decoder.u64()?,
        }),
        82 => Message::SealTailResponse(SealTailResponse {
            sealed_end: decoder.u64()?,
            records_sealed: decoder.u64()?,
        }),
        other => return Err(ProtocolError::UnknownKind(other)),
    })
}

/// A chunk read must ask for something and must fit one frame; both bounds
/// hold on encode AND decode because either end of the socket may be the
/// hostile one.
fn validate_chunk_length(length: u32) -> Result<(), ProtocolError> {
    if length == 0 || length > MAX_SEGMENT_CHUNK_BYTES {
        return Err(ProtocolError::Limit(format!(
            "segment chunk length must be in 1..={MAX_SEGMENT_CHUNK_BYTES}"
        )));
    }
    Ok(())
}

/// Decode a bounded, strictly advancing epoch history.
///
/// Shared by every message that carries one (kinds 68 and 76). Written once on
/// purpose: the first version had a copy per kind, and they had already drifted
/// — one rejected a non-advancing history as `InvalidFrame`, the other as
/// `Limit`, so the same malformed payload was indistinguishable to a caller
/// depending on which message carried it.
///
/// Advancement is enforced on the way IN, not only where the vector is written.
/// A peer's history is a claim, and this value decides truncation targets: a
/// non-advancing one would hand the reader an instruction to discard
/// acknowledged records. The length is bounded before allocating for the same
/// reason — it is a number chosen by whoever is on the other end of the socket.
fn decode_epoch_starts(decoder: &mut Decoder<'_>) -> Result<Vec<ReplicaEpochStart>, ProtocolError> {
    let count = decoder.u32()? as usize;
    if count > MAX_REPLICA_EPOCH_STARTS {
        return Err(ProtocolError::Limit("epoch history too long".to_owned()));
    }
    let mut epoch_starts = Vec::with_capacity(count);
    let mut previous: Option<ReplicaEpochStart> = None;
    for _ in 0..count {
        let entry = ReplicaEpochStart {
            epoch: decoder.u64()?,
            start_offset: decoder.u64()?,
        };
        if let Some(previous) = previous {
            if entry.epoch <= previous.epoch || entry.start_offset < previous.start_offset {
                return Err(ProtocolError::InvalidFrame(
                    "epoch history does not advance".to_owned(),
                ));
            }
        }
        previous = Some(entry);
        epoch_starts.push(entry);
    }
    Ok(epoch_starts)
}

fn checked_count(count: usize) -> Result<u32, ProtocolError> {
    u32::try_from(count).map_err(|_| ProtocolError::Limit("record count exceeds u32".to_owned()))
}

fn optional_u64_size(value: Option<u64>) -> usize {
    match value {
        None => 1,
        Some(_) => 1 + 8,
    }
}

fn lineage_cursor_size(cursor: &LineageCursor) -> Result<usize, ProtocolError> {
    let mut size: usize = 16 + 16 + 8 + 16 + 8 + 16 + 8 + 32 + 8 + 8;
    size = size
        .checked_add(match cursor.lineage_transition_id {
            None => 1,
            Some(_) => 1 + 16,
        })
        .ok_or_else(|| ProtocolError::Limit("lineage cursor overflow".to_owned()))?;
    size = size
        .checked_add(8)
        .ok_or_else(|| ProtocolError::Limit("lineage cursor overflow".to_owned()))?;
    Ok(size)
}

fn put_lineage_cursor(out: &mut Vec<u8>, cursor: &LineageCursor) {
    put_uuid(out, cursor.group_id);
    put_uuid(out, cursor.topic_id);
    put_u64(out, cursor.topic_epoch);
    put_uuid(out, cursor.range_id);
    put_u64(out, cursor.range_generation);
    put_uuid(out, cursor.segment_id);
    put_u64(out, cursor.segment_generation);
    out.extend_from_slice(&cursor.segment_root);
    put_u64(out, cursor.record_offset);
    put_u64(out, cursor.record_index);
    match cursor.lineage_transition_id {
        None => put_u8(out, 0),
        Some(id) => {
            put_u8(out, 1);
            put_uuid(out, id);
        }
    }
    put_u64(out, cursor.checkpoint_generation);
}

fn decode_lineage_cursor(decoder: &mut Decoder<'_>) -> Result<LineageCursor, ProtocolError> {
    Ok(LineageCursor {
        group_id: decoder.uuid()?,
        topic_id: decoder.uuid()?,
        topic_epoch: decoder.u64()?,
        range_id: decoder.uuid()?,
        range_generation: decoder.u64()?,
        segment_id: decoder.uuid()?,
        segment_generation: decoder.u64()?,
        segment_root: decoder.array()?,
        record_offset: decoder.u64()?,
        record_index: decoder.u64()?,
        lineage_transition_id: if decoder.boolean()? {
            Some(decoder.uuid()?)
        } else {
            None
        },
        checkpoint_generation: decoder.u64()?,
    })
}

fn put_optional_u64(out: &mut Vec<u8>, value: Option<u64>) {
    match value {
        None => put_u8(out, 0),
        Some(value) => {
            put_u8(out, 1);
            put_u64(out, value);
        }
    }
}

fn decode_optional_u64(decoder: &mut Decoder<'_>) -> Result<Option<u64>, ProtocolError> {
    if decoder.boolean()? {
        Ok(Some(decoder.u64()?))
    } else {
        Ok(None)
    }
}

fn put_range(out: &mut Vec<u8>, range: &RangeIdentity) -> Result<(), ProtocolError> {
    put_topic(out, &range.topic)?;
    put_u64(out, range.topic_epoch);
    put_uuid(out, range.range_id);
    put_u64(out, range.range_generation);
    Ok(())
}

fn validate_topic(topic: &str) -> Result<(), ProtocolError> {
    if topic.is_empty() || topic.len() > MAX_TOPIC_BYTES {
        return Err(ProtocolError::Limit(format!(
            "topic length must be in 1..={MAX_TOPIC_BYTES} bytes"
        )));
    }
    if topic
        .bytes()
        .any(|byte| !(byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-')))
    {
        return Err(ProtocolError::InvalidFrame(
            "topic contains unsupported characters".to_owned(),
        ));
    }
    Ok(())
}

fn put_topic(out: &mut Vec<u8>, topic: &str) -> Result<(), ProtocolError> {
    validate_topic(topic)?;
    put_string(out, topic)
}

fn put_string(out: &mut Vec<u8>, value: &str) -> Result<(), ProtocolError> {
    put_bytes(out, value.as_bytes())
}

fn put_bytes(out: &mut Vec<u8>, value: &[u8]) -> Result<(), ProtocolError> {
    let length = u32::try_from(value.len())
        .map_err(|_| ProtocolError::Limit("byte string exceeds u32".to_owned()))?;
    put_u32(out, length);
    out.extend_from_slice(value);
    Ok(())
}

fn put_uuid(out: &mut Vec<u8>, value: Uuid) {
    out.extend_from_slice(value.as_bytes());
}
fn put_u8(out: &mut Vec<u8>, value: u8) {
    out.push(value);
}
fn put_u16(out: &mut Vec<u8>, value: u16) {
    out.extend_from_slice(&value.to_be_bytes());
}
fn put_u32(out: &mut Vec<u8>, value: u32) {
    out.extend_from_slice(&value.to_be_bytes());
}
fn put_u64(out: &mut Vec<u8>, value: u64) {
    out.extend_from_slice(&value.to_be_bytes());
}
fn put_i64(out: &mut Vec<u8>, value: i64) {
    out.extend_from_slice(&value.to_be_bytes());
}

struct Decoder<'a> {
    bytes: &'a [u8],
    position: usize,
}

impl<'a> Decoder<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, position: 0 }
    }

    fn take(&mut self, length: usize) -> Result<&'a [u8], ProtocolError> {
        let end = self
            .position
            .checked_add(length)
            .ok_or_else(|| ProtocolError::InvalidFrame("field length overflow".to_owned()))?;
        let value = self.bytes.get(self.position..end).ok_or_else(|| {
            ProtocolError::InvalidFrame(format!("truncated field at byte {}", self.position))
        })?;
        self.position = end;
        Ok(value)
    }

    fn u8(&mut self) -> Result<u8, ProtocolError> {
        Ok(self.take(1)?[0])
    }
    fn u16(&mut self) -> Result<u16, ProtocolError> {
        Ok(u16::from_be_bytes(
            self.take(2)?.try_into().expect("fixed slice"),
        ))
    }
    fn u32(&mut self) -> Result<u32, ProtocolError> {
        Ok(u32::from_be_bytes(
            self.take(4)?.try_into().expect("fixed slice"),
        ))
    }
    fn u64(&mut self) -> Result<u64, ProtocolError> {
        Ok(u64::from_be_bytes(
            self.take(8)?.try_into().expect("fixed slice"),
        ))
    }
    fn i64(&mut self) -> Result<i64, ProtocolError> {
        Ok(i64::from_be_bytes(
            self.take(8)?.try_into().expect("fixed slice"),
        ))
    }
    fn uuid(&mut self) -> Result<Uuid, ProtocolError> {
        Uuid::from_slice(self.take(16)?)
            .map_err(|error| ProtocolError::InvalidFrame(format!("invalid UUID: {error}")))
    }
    fn array<const N: usize>(&mut self) -> Result<[u8; N], ProtocolError> {
        Ok(self.take(N)?.try_into().expect("validated fixed slice"))
    }
    fn boolean(&mut self) -> Result<bool, ProtocolError> {
        match self.u8()? {
            0 => Ok(false),
            1 => Ok(true),
            other => Err(ProtocolError::InvalidFrame(format!(
                "invalid boolean {other}"
            ))),
        }
    }
    fn bytes(&mut self) -> Result<Vec<u8>, ProtocolError> {
        let length = self.u32()? as usize;
        Ok(self.take(length)?.to_vec())
    }
    /// [`Self::bytes`] with the limit applied to the length prefix rather than
    /// to the result, so an oversized field is refused before it is copied.
    fn bounded_bytes(&mut self, maximum: usize, what: &str) -> Result<Vec<u8>, ProtocolError> {
        let length = self.u32()? as usize;
        if length > maximum {
            return Err(ProtocolError::Limit(format!(
                "{what} is {length} bytes; maximum is {maximum}"
            )));
        }
        Ok(self.take(length)?.to_vec())
    }
    fn string(&mut self, maximum: usize) -> Result<String, ProtocolError> {
        let length = self.u32()? as usize;
        if length > maximum {
            return Err(ProtocolError::Limit(format!(
                "string is {length} bytes; maximum is {maximum}"
            )));
        }
        String::from_utf8(self.take(length)?.to_vec())
            .map_err(|error| ProtocolError::InvalidFrame(format!("invalid UTF-8: {error}")))
    }
    fn topic(&mut self) -> Result<String, ProtocolError> {
        let topic = self.string(MAX_TOPIC_BYTES)?;
        if topic.is_empty()
            || topic
                .bytes()
                .any(|byte| !(byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-')))
        {
            return Err(ProtocolError::InvalidFrame("invalid topic name".to_owned()));
        }
        Ok(topic)
    }
    fn range(&mut self) -> Result<RangeIdentity, ProtocolError> {
        Ok(RangeIdentity {
            topic: self.topic()?,
            topic_epoch: self.u64()?,
            range_id: self.uuid()?,
            range_generation: self.u64()?,
        })
    }
    fn count(&mut self, maximum: u32) -> Result<usize, ProtocolError> {
        let count = self.u32()?;
        if count > maximum {
            return Err(ProtocolError::Limit(format!(
                "record count is {count}; negotiated maximum is {maximum}"
            )));
        }
        Ok(count as usize)
    }
    fn finish(self) -> Result<(), ProtocolError> {
        if self.position == self.bytes.len() {
            Ok(())
        } else {
            Err(ProtocolError::InvalidFrame(format!(
                "{} trailing payload bytes",
                self.bytes.len() - self.position
            )))
        }
    }
}

#[cfg(test)]
mod tests {
    /// Two releases have to agree on the numbers that a request is marked with.
    #[test]
    fn the_marked_streams_keep_their_numbers() {
        use super::{
            REPLICA_COMPARE_STREAM, REPLICA_HIGHEST_EPOCH_STREAM, REPLICA_HIGHEST_EPOCH_UNKNOWN,
        };
        assert_eq!(REPLICA_COMPARE_STREAM, 0x636f_6d70_6172_6531);
        assert_eq!(REPLICA_HIGHEST_EPOCH_STREAM, 0x6869_6570_6f63_6831);
        assert_eq!(REPLICA_HIGHEST_EPOCH_UNKNOWN, 0xffff_ffff_ffff_ffff);
    }

    /// #634: the replica hello is a kind-1 frame that today's decoder - the
    /// one every replica peer before the handshake runs, unchanged - reads
    /// as an ordinary `ClientHello`, and its answer a kind-2 `ServerHello`.
    /// Both carry the replica fields back out, and a client-plane hello
    /// (another role, or no marker) is not mistaken for one.
    #[test]
    fn a_replica_hello_is_a_hello_frame_an_older_peer_decodes() {
        use super::*;
        let hello = ReplicaHello {
            node_id: uuid::Uuid::from_u128(0x634),
            min_protocol: REPLICA_PROTOCOL_HANDSHAKE,
            max_protocol: 9,
            supported_feature_level: 7,
        };
        let frame = WireFrame {
            request_id: 0,
            stream_id: 0,
            message: hello.to_message(),
        };
        let encoded = encode_frame(&frame, ProtocolLimits::default()).unwrap();
        assert_eq!(u16::from_be_bytes([encoded[8], encoded[9]]), 1, "kind 1");
        assert_eq!(&encoded[4..8], &[0, 1, 0, 0], "frame protocol 1.0");
        let decoded = decode_frame(&encoded, ProtocolLimits::default()).unwrap();
        assert!(matches!(decoded.message, Message::ClientHello(_)));
        assert_eq!(ReplicaHello::from_message(&decoded.message), Some(hello));

        let accept = ReplicaHelloAccept {
            node_id: uuid::Uuid::from_u128(0x635),
            selected_protocol: REPLICA_PROTOCOL_HANDSHAKE,
            max_protocol: REPLICA_PROTOCOL_MAX,
            supported_feature_level: 8,
        };
        let encoded = encode_frame(
            &WireFrame {
                request_id: 0,
                stream_id: 0,
                message: accept.to_message(),
            },
            ProtocolLimits::default(),
        )
        .unwrap();
        let decoded = decode_frame(&encoded, ProtocolLimits::default()).unwrap();
        assert_eq!(
            ReplicaHelloAccept::from_message(&decoded.message),
            Some(accept)
        );

        let Message::ClientHello(mut client) = hello.to_message() else {
            unreachable!()
        };
        client.role = Role::Producer;
        assert_eq!(
            ReplicaHello::from_message(&Message::ClientHello(client.clone())),
            None
        );
        client.role = Role::Peer;
        client.session_nonce = [7; 32];
        assert_eq!(
            ReplicaHello::from_message(&Message::ClientHello(client)),
            None
        );
        assert_eq!(ReplicaHello::from_message(&Message::Ping), None);
    }

    /// #634: both sides speak the lower version, and two ranges that do not
    /// meet share none.
    #[test]
    fn replica_protocols_negotiate_down_to_the_lower_maximum() {
        use super::negotiate_replica_protocol as negotiate;
        assert_eq!(negotiate(2, 2, 2, 2), Some(2));
        assert_eq!(
            negotiate(2, 2, 2, 5),
            Some(2),
            "a newer peer is met at ours"
        );
        assert_eq!(negotiate(2, 5, 2, 3), Some(3), "an older peer at its own");
        assert_eq!(negotiate(4, 5, 2, 3), None, "no version in common");
        assert_eq!(negotiate(2, 2, 3, 1), None, "an inverted range is no range");
    }

    /// The admission sizer and the encoder agree to the byte (#453): a
    /// leader refusing on the sizer refuses exactly the frames the wire
    /// would refuse to encode.
    #[test]
    fn the_replica_append_sizer_matches_the_encoder_to_the_byte() {
        let range = super::RangeIdentity {
            topic: "sized.v1".to_owned(),
            topic_epoch: 3,
            range_id: uuid::Uuid::from_u128(0x51),
            range_generation: 1,
        };
        for (count, key, value) in [(1, 0, 0), (7, 3, 100), (4096, 16, 1_900)] {
            let records: Vec<super::ProduceRecord> = (0..count)
                .map(|i| super::ProduceRecord {
                    timestamp_millis: i as i64,
                    key: vec![b'k'; key],
                    value: vec![b'v'; value],
                })
                .collect();
            let frame = super::WireFrame {
                request_id: 9,
                stream_id: 0,
                message: super::Message::ReplicaAppendRequest(super::ReplicaAppendRequest {
                    range: range.clone(),
                    fencing_epoch: 4,
                    leader_node_id: uuid::Uuid::from_u128(0x52),
                    expected_base_offset: 77,
                    producer_id: uuid::Uuid::from_u128(0x53),
                    producer_epoch: 2,
                    first_sequence: 5,
                    records: records.clone(),
                }),
            };
            let limits = super::ProtocolLimits {
                max_frame_bytes: super::ABSOLUTE_MAX_FRAME_BYTES,
                max_records: super::ABSOLUTE_MAX_RECORDS,
            };
            let encoded = super::encode_frame(&frame, limits).unwrap();
            assert_eq!(
                super::replica_append_frame_size(&range, &records).unwrap(),
                encoded.len(),
                "{count} records, key {key}, value {value}"
            );
        }
    }

    use super::*;

    fn limits() -> ProtocolLimits {
        ProtocolLimits {
            max_frame_bytes: 4096,
            max_records: 8,
        }
    }

    fn produce() -> WireFrame {
        WireFrame {
            request_id: 7,
            stream_id: 9,
            message: Message::ProduceRequest(ProduceRequest {
                range: range(),
                fencing_epoch: 11,
                producer_id: Uuid::from_u128(6),
                producer_epoch: 7,
                first_sequence: 8,
                durability: Durability::LocalFsync,
                records: vec![ProduceRecord {
                    timestamp_millis: -9,
                    key: b"key".to_vec(),
                    value: b"value".to_vec(),
                }],
            }),
        }
    }

    fn range() -> RangeIdentity {
        RangeIdentity {
            topic: "audit.events".to_owned(),
            topic_epoch: 3,
            range_id: Uuid::from_u128(4),
            range_generation: 5,
        }
    }

    #[test]
    fn produce_frame_round_trips_deterministically() {
        let first = encode_frame(&produce(), limits()).unwrap();
        let second = encode_frame(&produce(), limits()).unwrap();
        assert_eq!(first, second);
        assert_eq!(decode_frame(&first, limits()).unwrap(), produce());
    }

    /// One message of every family; also the fuzz seeds (#729).
    fn every_message_family() -> Vec<Message> {
        vec![
            Message::ClientHello(ClientHello {
                cluster_id: Uuid::from_u128(1),
                principal_id: Uuid::from_u128(9),
                role: Role::Producer,
                minimum_major: 1,
                maximum_major: 1,
                requested_max_frame_bytes: 4096,
                requested_max_records: 8,
                requested_max_inflight_requests: 4,
                initial_window_bytes: 1024,
                session_nonce: [1; 32],
            }),
            Message::ServerHello(ServerHello {
                cluster_id: Uuid::from_u128(1),
                node_id: Uuid::from_u128(2),
                selected_major: 1,
                selected_minor: 0,
                max_frame_bytes: 4096,
                max_records: 8,
                max_inflight_requests: 4,
                initial_window_bytes: 1024,
                session_nonce: [2; 32],
            }),
            produce().message,
            Message::ProduceResponse(ProduceResponse {
                outcomes: vec![ProduceOutcome {
                    offset: 11,
                    duplicate: false,
                }],
                committed_next_offset: 12,
            }),
            Message::FetchRequest(FetchRequest {
                range: range(),
                fencing_epoch: 11,
                start_offset: 10,
                max_bytes: 1000,
                max_records: 2,
            }),
            Message::FetchResponse(FetchResponse {
                records: vec![FetchedRecord {
                    offset: 10,
                    timestamp_millis: 20,
                    key: b"k".to_vec(),
                    value: b"v".to_vec(),
                }],
                next_offset: 11,
                committed_high_watermark: 11,
            }),
            Message::WindowUpdate(WindowUpdate {
                additional_bytes: 2048,
            }),
            Message::Error(ErrorResponse {
                code: ErrorCode::Overloaded,
                retryable: true,
                message: "retry later".to_owned(),
            }),
            Message::Ping,
            Message::Pong,
            Message::ReplicaAppendRequest(ReplicaAppendRequest {
                range: range(),
                fencing_epoch: 11,
                leader_node_id: Uuid::from_u128(3),
                expected_base_offset: 10,
                producer_id: Uuid::from_u128(6),
                producer_epoch: 7,
                first_sequence: 8,
                records: vec![ProduceRecord {
                    timestamp_millis: -9,
                    key: b"key".to_vec(),
                    value: b"value".to_vec(),
                }],
            }),
            Message::ReplicaAppendResponse(ReplicaAppendResponse {
                local_committed_offset: 11,
            }),
            Message::CommittedHwmUpdate(CommittedHwmUpdate {
                range: range(),
                fencing_epoch: 11,
                committed_high_watermark: 11,
            }),
            Message::ReplicaAppendBatchRequest(ReplicaAppendBatchRequest {
                requests: vec![ReplicaAppendRequest {
                    range: range(),
                    fencing_epoch: 11,
                    leader_node_id: Uuid::from_u128(3),
                    expected_base_offset: 10,
                    producer_id: Uuid::from_u128(6),
                    producer_epoch: 7,
                    first_sequence: 8,
                    records: vec![ProduceRecord {
                        timestamp_millis: -9,
                        key: b"key".to_vec(),
                        value: b"value".to_vec(),
                    }],
                }],
            }),
            Message::ReplicaStatusRequest(ReplicaStatusRequest { range: range() }),
            Message::ReplicaStatusResponse(ReplicaStatusResponse {
                local_committed_offset: 11,
                next_offset: 12,
            }),
            Message::ReplicaEpochHistoryRequest(ReplicaEpochHistoryRequest { range: range() }),
            Message::ReplicaEpochHistoryResponse(ReplicaEpochHistoryResponse {
                epoch_starts: vec![
                    ReplicaEpochStart {
                        epoch: 1,
                        start_offset: 0,
                    },
                    ReplicaEpochStart {
                        epoch: 4,
                        start_offset: 300,
                    },
                ],
            }),
            // Empty is a legal and meaningful value on this wire: it says
            // "history unknown". Round-tripping it matters as much as a
            // populated vector, because it is what an older or broken replica
            // reports and what promotion must handle.
            Message::ReplicaEpochHistoryResponse(ReplicaEpochHistoryResponse {
                epoch_starts: Vec::new(),
            }),
            Message::ReplicaFenceRequest(ReplicaFenceRequest {
                range: range(),
                fencing_epoch: 19,
                leader_epoch_starts: vec![
                    ReplicaEpochStart {
                        epoch: 18,
                        start_offset: 0,
                    },
                    ReplicaEpochStart {
                        epoch: 19,
                        start_offset: 400,
                    },
                ],
            }),
            // A candidate that cannot vouch for its own history. Legal, and the
            // case in which a replica must truncate nothing.
            Message::ReplicaFenceRequest(ReplicaFenceRequest {
                range: range(),
                fencing_epoch: 19,
                leader_epoch_starts: Vec::new(),
            }),
            Message::ReplicaFenceResponse(ReplicaFenceResponse {
                fencing_epoch: 19,
                local_committed_offset: 400,
                next_offset: 450,
                truncated_records: 50,
                epoch_starts: vec![
                    ReplicaEpochStart {
                        epoch: 18,
                        start_offset: 0,
                    },
                    ReplicaEpochStart {
                        epoch: 19,
                        start_offset: 400,
                    },
                ],
            }),
            // A fenced replica with an unknown history: legal, and the case
            // promotion must refuse to reconcile rather than misread.
            Message::ReplicaFenceResponse(ReplicaFenceResponse {
                fencing_epoch: 19,
                local_committed_offset: 0,
                next_offset: 0,
                truncated_records: 0,
                epoch_starts: Vec::new(),
            }),
            Message::CommitCursorRequest(CommitCursorRequest {
                operation_id: Uuid::from_u128(52),
                member_id: Uuid::from_u128(51),
                cursor: LineageCursor {
                    group_id: Uuid::from_u128(50),
                    topic_id: Uuid::from_u128(20),
                    topic_epoch: 1,
                    range_id: Uuid::from_u128(21),
                    range_generation: 0,
                    segment_id: Uuid::from_u128(30),
                    segment_generation: 0,
                    segment_root: [3; 32],
                    record_offset: 42,
                    record_index: 7,
                    lineage_transition_id: Some(Uuid::from_u128(60)),
                    checkpoint_generation: 0,
                },
                expected_checkpoint_generation: None,
            }),
            Message::CommitCursorResponse(CommitCursorResponse {
                checkpoint_generation: 0,
            }),
            Message::FetchCursorRequest(FetchCursorRequest {
                group_id: Uuid::from_u128(50),
                topic_id: Uuid::from_u128(20),
                range_id: Uuid::from_u128(21),
            }),
            Message::FetchCursorResponse(FetchCursorResponse {
                cursor: Some(LineageCursor {
                    group_id: Uuid::from_u128(50),
                    topic_id: Uuid::from_u128(20),
                    topic_epoch: 1,
                    range_id: Uuid::from_u128(21),
                    range_generation: 0,
                    segment_id: Uuid::from_u128(30),
                    segment_generation: 0,
                    segment_root: [3; 32],
                    record_offset: 42,
                    record_index: 7,
                    lineage_transition_id: None,
                    checkpoint_generation: 1,
                }),
            }),
            Message::FetchCursorResponse(FetchCursorResponse { cursor: None }),
            Message::ListSealedSegmentsRequest(ListSealedSegmentsRequest {
                range: range(),
                fencing_epoch: 11,
            }),
            Message::ListSealedSegmentsResponse(ListSealedSegmentsResponse {
                segments: vec![
                    SealedSegmentEntry {
                        segment_id: Uuid::from_u128(0x71),
                        base_offset: 0,
                        next_offset: 100,
                        segment_bytes: 4096,
                        manifest_bytes: 512,
                        // Absent: a range's FIRST sealed segment inherited no
                        // frontier. Round-tripping this matters because it is
                        // what every pre-rolling range reports.
                        producers_bytes: 0,
                    },
                    SealedSegmentEntry {
                        segment_id: Uuid::from_u128(0x72),
                        base_offset: 100,
                        next_offset: 250,
                        segment_bytes: 8192,
                        manifest_bytes: 600,
                        producers_bytes: 96,
                    },
                ],
            }),
            // Empty is legal: a range that has never rolled has nothing
            // sealed, and the receiver must read that as "nothing to
            // transfer", not as a broken reply.
            Message::ListSealedSegmentsResponse(ListSealedSegmentsResponse {
                segments: Vec::new(),
            }),
            Message::FetchSegmentChunkRequest(FetchSegmentChunkRequest {
                range: range(),
                fencing_epoch: 11,
                segment_id: Uuid::from_u128(0x71),
                artifact: SegmentArtifact::Producers,
                offset: 64,
                length: 32,
            }),
            Message::FetchSegmentChunkResponse(FetchSegmentChunkResponse {
                total_bytes: 96,
                bytes: vec![7; 32],
            }),
            Message::SealTailRequest(SealTailRequest {
                range: range(),
                fencing_epoch: 12,
            }),
            Message::SealTailResponse(SealTailResponse {
                sealed_end: 4096,
                records_sealed: 640,
            }),
        ]
    }

    #[test]
    fn every_message_family_round_trips() {
        let messages = every_message_family();
        for (request_id, message) in messages.into_iter().enumerate() {
            let frame = WireFrame {
                request_id: request_id as u64,
                stream_id: 0,
                message,
            };
            let encoded = encode_frame(&frame, limits()).unwrap();
            if matches!(&frame.message, Message::CommitCursorRequest(_)) {
                assert_eq!(u16::from_be_bytes(encoded[8..10].try_into().unwrap()), 74);
                assert_eq!(
                    u16::from_be_bytes(encoded[6..8].try_into().unwrap()),
                    PROTOCOL_MINOR
                );
            }
            assert_eq!(decode_frame(&encoded, limits()).unwrap(), frame);
        }
    }

    #[test]
    fn legacy_kind_70_cursor_commit_decodes_with_no_operation_authority() {
        let member_id = Uuid::from_u128(51);
        let cursor = LineageCursor {
            group_id: Uuid::from_u128(50),
            topic_id: Uuid::from_u128(20),
            topic_epoch: 1,
            range_id: Uuid::from_u128(21),
            range_generation: 0,
            segment_id: Uuid::from_u128(30),
            segment_generation: 0,
            segment_root: [3; 32],
            record_offset: 42,
            record_index: 7,
            lineage_transition_id: None,
            checkpoint_generation: 0,
        };
        let mut payload = Vec::new();
        put_uuid(&mut payload, member_id);
        put_lineage_cursor(&mut payload, &cursor);
        put_optional_u64(&mut payload, Some(0));

        let mut decoder = Decoder::new(&payload);
        let decoded = decode_message(70, &mut decoder, limits()).unwrap();
        decoder.finish().unwrap();
        assert_eq!(
            decoded,
            Message::CommitCursorRequest(CommitCursorRequest {
                operation_id: Uuid::nil(),
                member_id,
                cursor,
                expected_checkpoint_generation: Some(0),
            })
        );
    }

    /// A peer's history is a claim, and a non-advancing one would hand this
    /// replica a truncation target that discards acknowledged records. The
    /// wire must refuse it, not merely the writer.
    #[test]
    fn rejects_an_epoch_history_that_does_not_advance() {
        let good = Message::ReplicaEpochHistoryResponse(ReplicaEpochHistoryResponse {
            epoch_starts: vec![
                ReplicaEpochStart {
                    epoch: 1,
                    start_offset: 0,
                },
                ReplicaEpochStart {
                    epoch: 2,
                    start_offset: 100,
                },
            ],
        });
        let frame = WireFrame {
            request_id: 1,
            stream_id: 0,
            message: good,
        };
        let encoded = encode_frame(&frame, limits()).expect("encode");
        assert!(decode_frame(&encoded, limits()).is_ok());

        // Same frame with the second entry's epoch walked backwards.
        let bad = Message::ReplicaEpochHistoryResponse(ReplicaEpochHistoryResponse {
            epoch_starts: vec![
                ReplicaEpochStart {
                    epoch: 5,
                    start_offset: 0,
                },
                ReplicaEpochStart {
                    epoch: 2,
                    start_offset: 100,
                },
            ],
        });
        let encoded = encode_frame(
            &WireFrame {
                request_id: 1,
                stream_id: 0,
                message: bad,
            },
            limits(),
        )
        .expect("encode");
        let error = decode_frame(&encoded, limits()).expect_err("must refuse");
        assert!(error.to_string().contains("does not advance"), "{error}");
    }

    #[test]
    fn rejects_corruption_trailing_bytes_and_oversized_lengths_before_allocation() {
        let encoded = encode_frame(&produce(), limits()).unwrap();
        for index in [0, 10, HEADER_LEN, encoded.len() - 1] {
            let mut corrupt = encoded.clone();
            corrupt[index] ^= 1;
            assert!(decode_frame(&corrupt, limits()).is_err(), "index {index}");
        }

        let mut trailing = encoded.clone();
        trailing.push(0);
        assert!(matches!(
            decode_frame(&trailing, limits()),
            Err(ProtocolError::InvalidFrame(_))
        ));

        let mut oversized = [0_u8; HEADER_LEN];
        oversized[..4].copy_from_slice(MAGIC);
        oversized[4..6].copy_from_slice(&PROTOCOL_MAJOR.to_be_bytes());
        oversized[8..10].copy_from_slice(&50_u16.to_be_bytes());
        oversized[28..32].copy_from_slice(&u32::MAX.to_be_bytes());
        assert!(matches!(
            decode_header(&oversized, limits()),
            Err(ProtocolError::Limit(_))
        ));
    }

    #[test]
    fn rejects_oversized_outbound_payload_before_encoding_it() {
        let mut frame = produce();
        let Message::ProduceRequest(request) = &mut frame.message else {
            unreachable!()
        };
        request.records[0].value = vec![0_u8; limits().max_frame_bytes as usize];
        assert!(matches!(
            encode_frame(&frame, limits()),
            Err(ProtocolError::Limit(_))
        ));
    }

    #[tokio::test]
    async fn async_reader_handles_eof_and_fragmented_input() {
        let encoded = encode_frame(&produce(), limits()).unwrap();
        let (mut writer, mut reader) = tokio::io::duplex(32);
        let expected = produce();
        let task = tokio::spawn(async move {
            for chunk in encoded.chunks(3) {
                writer.write_all(chunk).await.unwrap();
            }
        });
        assert_eq!(
            read_frame(&mut reader, limits()).await.unwrap(),
            Some(expected)
        );
        task.await.unwrap();
        assert_eq!(read_frame(&mut reader, limits()).await.unwrap(), None);
    }

    /// Kind 70 still decodes as the legacy `CommitCursorRequest`, so the fence
    /// messages must not have taken it. This pins the collision: a new kind
    /// allocated at 70 would make an old client's commit request decode as a
    /// fence response — both well-formed, so nothing would notice.
    #[test]
    fn the_fence_kinds_did_not_steal_the_legacy_cursor_kind() {
        assert_eq!(
            Message::ReplicaFenceRequest(ReplicaFenceRequest {
                range: range(),
                fencing_epoch: 1,
                leader_epoch_starts: Vec::new(),
            })
            .kind(),
            75
        );
        assert_eq!(
            Message::ReplicaFenceResponse(ReplicaFenceResponse {
                fencing_epoch: 1,
                local_committed_offset: 0,
                next_offset: 0,
                epoch_starts: Vec::new(),
                truncated_records: 0,
            })
            .kind(),
            76
        );

        // And 70 still decodes as the legacy cursor commit. Decoding kind 70
        // DIRECTLY is the whole point: the first version of this test encoded a
        // kind-74 frame and asserted it round-tripped, which stays true no
        // matter what kind 70 is reassigned to — it would have passed through
        // exactly the collision it claimed to prevent.
        let mut payload = Vec::new();
        put_uuid(&mut payload, Uuid::from_u128(51));
        put_lineage_cursor(
            &mut payload,
            &LineageCursor {
                group_id: Uuid::from_u128(50),
                topic_id: Uuid::from_u128(20),
                topic_epoch: 1,
                range_id: Uuid::from_u128(21),
                range_generation: 0,
                segment_id: Uuid::from_u128(30),
                segment_generation: 0,
                segment_root: [3; 32],
                record_offset: 42,
                record_index: 7,
                lineage_transition_id: None,
                checkpoint_generation: 0,
            },
        );
        put_optional_u64(&mut payload, Some(0));

        let decoded = decode_message(70, &mut Decoder::new(&payload), limits())
            .expect("kind 70 must still decode as the legacy cursor commit");
        assert!(
            matches!(decoded, Message::CommitCursorRequest(_)),
            "kind 70 belongs to the legacy cursor commit; a fence message must \
             never be allocated there"
        );
    }

    /// The listing is what a receiver routes offsets by, so its shape is a
    /// wire invariant, not a server courtesy: out-of-order entries, an
    /// interval running backwards or holding nothing, zero-byte primaries,
    /// and — the ones a per-file check can never catch — GAPS and OVERLAPS
    /// between entries are all refused on the way IN.
    #[test]
    fn a_malformed_sealed_segment_listing_is_refused_on_decode() {
        let entry = |base: u64, next: u64| SealedSegmentEntry {
            segment_id: Uuid::from_u128(base as u128 + 1),
            base_offset: base,
            next_offset: next,
            segment_bytes: 100,
            manifest_bytes: 100,
            producers_bytes: 0,
        };
        let cases: Vec<(Vec<SealedSegmentEntry>, &str)> = vec![
            (vec![entry(100, 200), entry(0, 100)], "not contiguous"),
            (vec![entry(0, 100), entry(0, 100)], "not contiguous"),
            // A GAP: offsets 100..150 belong to no listed segment.
            (vec![entry(0, 100), entry(150, 200)], "not contiguous"),
            // An OVERLAP: offsets 50..100 are claimed twice.
            (vec![entry(0, 100), entry(50, 200)], "not contiguous"),
            // An EMPTY interval — a segment that rolled holding nothing.
            (vec![entry(0, 0)], "malformed"),
            (vec![entry(0, 100), entry(100, 100)], "malformed"),
            (vec![entry(100, 50)], "malformed"),
            (
                vec![SealedSegmentEntry {
                    segment_bytes: 0,
                    ..entry(0, 100)
                }],
                "malformed",
            ),
            (
                vec![SealedSegmentEntry {
                    manifest_bytes: 0,
                    ..entry(0, 100)
                }],
                "malformed",
            ),
        ];
        for (segments, expected) in cases {
            // Encode by hand: the encoder does not police shape (the sizes
            // above are the leader's own stat calls), the DECODER does.
            let mut payload = Vec::new();
            put_u32(&mut payload, segments.len() as u32);
            for entry in &segments {
                put_uuid(&mut payload, entry.segment_id);
                put_u64(&mut payload, entry.base_offset);
                put_u64(&mut payload, entry.next_offset);
                put_u64(&mut payload, entry.segment_bytes);
                put_u64(&mut payload, entry.manifest_bytes);
                put_u64(&mut payload, entry.producers_bytes);
            }
            let error = decode_message(78, &mut Decoder::new(&payload), limits())
                .expect_err("malformed listing must refuse");
            assert!(error.to_string().contains(expected), "{error}");
        }
    }

    /// Chunk length bounds hold on BOTH ends of the socket: a zero-length
    /// read is a request for nothing, and an over-length one is an allocation
    /// instruction from a peer.
    #[test]
    fn chunk_length_and_size_bounds_are_enforced_both_ways() {
        let request = |length: u32| {
            Message::FetchSegmentChunkRequest(FetchSegmentChunkRequest {
                range: range(),
                fencing_epoch: 1,
                segment_id: Uuid::from_u128(9),
                artifact: SegmentArtifact::Segment,
                offset: 0,
                length,
            })
        };
        let frame = |message| WireFrame {
            request_id: 1,
            stream_id: 0,
            message,
        };
        assert!(matches!(
            encode_frame(&frame(request(0)), limits()),
            Err(ProtocolError::Limit(_))
        ));
        assert!(matches!(
            encode_frame(&frame(request(MAX_SEGMENT_CHUNK_BYTES + 1)), limits()),
            Err(ProtocolError::Limit(_))
        ));

        // A decoded over-length request is refused even though the encoder
        // would never produce one: hand-build the payload.
        let mut payload = Vec::new();
        put_range(&mut payload, &range()).unwrap();
        put_u64(&mut payload, 1);
        put_uuid(&mut payload, Uuid::from_u128(9));
        put_u8(&mut payload, SegmentArtifact::Segment as u8);
        put_u64(&mut payload, 0);
        put_u32(&mut payload, MAX_SEGMENT_CHUNK_BYTES + 1);
        assert!(matches!(
            decode_message(79, &mut Decoder::new(&payload), limits()),
            Err(ProtocolError::Limit(_))
        ));

        // An unknown artifact code is malformed, not a limit.
        let mut payload = Vec::new();
        put_range(&mut payload, &range()).unwrap();
        put_u64(&mut payload, 1);
        put_uuid(&mut payload, Uuid::from_u128(9));
        put_u8(&mut payload, 9);
        put_u64(&mut payload, 0);
        put_u32(&mut payload, 16);
        assert!(matches!(
            decode_message(79, &mut Decoder::new(&payload), limits()),
            Err(ProtocolError::InvalidFrame(_))
        ));

        // Oversized outbound chunk bytes are refused before the frame is
        // materialized, same as an oversized produce payload.
        let oversized = Message::FetchSegmentChunkResponse(FetchSegmentChunkResponse {
            total_bytes: MAX_SEGMENT_CHUNK_BYTES as u64 + 1,
            bytes: vec![0; MAX_SEGMENT_CHUNK_BYTES as usize + 1],
        });
        assert!(matches!(
            encode_frame(&frame(oversized), limits()),
            Err(ProtocolError::Limit(_))
        ));

        // And refused on DECODE from the length prefix alone, without the
        // bytes ever being present. The payload here carries a header that
        // CLAIMS an oversized chunk and no body at all: if the limit were
        // still applied after the copy, this would fail as a truncated frame
        // (having tried to take the bytes) rather than as a limit.
        let mut payload = Vec::new();
        put_u64(&mut payload, MAX_SEGMENT_CHUNK_BYTES as u64 + 1);
        put_u32(&mut payload, MAX_SEGMENT_CHUNK_BYTES + 1);
        let refused = decode_message(80, &mut Decoder::new(&payload), limits())
            .expect_err("an oversized chunk must be refused before it is allocated");
        assert!(
            matches!(refused, ProtocolError::Limit(_)),
            "the bound must be read off the length prefix, not off the decoded \
             bytes: {refused}"
        );

        // An over-long listing is refused at encode time too — this is the
        // branch `encode_frame` reserves memory from.
        let listing = Message::ListSealedSegmentsResponse(ListSealedSegmentsResponse {
            segments: (0..=MAX_SEALED_SEGMENT_LISTING as u64)
                .map(|index| SealedSegmentEntry {
                    segment_id: Uuid::from_u128(index as u128 + 1),
                    base_offset: index,
                    next_offset: index + 1,
                    segment_bytes: 1,
                    manifest_bytes: 1,
                    producers_bytes: 0,
                })
                .collect(),
        });
        assert!(matches!(
            encode_frame(
                &frame(listing),
                ProtocolLimits {
                    max_frame_bytes: ABSOLUTE_MAX_FRAME_BYTES,
                    max_records: 8,
                }
            ),
            Err(ProtocolError::Limit(_))
        ));
    }

    /// A truncated transfer frame is refused at the field where it runs out,
    /// like every other message family.
    #[test]
    fn truncated_transfer_frames_are_refused() {
        let frame = WireFrame {
            request_id: 1,
            stream_id: 0,
            message: Message::FetchSegmentChunkResponse(FetchSegmentChunkResponse {
                total_bytes: 96,
                bytes: vec![7; 32],
            }),
        };
        let encoded = encode_frame(&frame, limits()).unwrap();
        // Cut the payload short; the header's declared length no longer
        // matches, and a re-declared shorter length still fails inside the
        // byte-string field.
        for cut in [encoded.len() - 1, encoded.len() - 16, HEADER_LEN + 9] {
            assert!(decode_frame(&encoded[..cut], limits()).is_err(), "{cut}");
        }
    }

    /// A fence response claiming a non-advancing history is refused on the way
    /// in. The value decides a truncation target, so trusting the sender to
    /// have validated it would let a peer hand this replica an instruction to
    /// discard acknowledged records.
    #[test]
    fn a_fence_response_with_a_non_advancing_history_is_refused() {
        let bad = Message::ReplicaFenceResponse(ReplicaFenceResponse {
            fencing_epoch: 3,
            local_committed_offset: 10,
            next_offset: 10,
            truncated_records: 0,
            epoch_starts: vec![
                ReplicaEpochStart {
                    epoch: 5,
                    start_offset: 100,
                },
                ReplicaEpochStart {
                    epoch: 2,
                    start_offset: 50,
                },
            ],
        });
        let frame = WireFrame {
            request_id: 1,
            stream_id: 0,
            message: bad,
        };
        let encoded = encode_frame(&frame, limits()).expect("encodes");
        // InvalidFrame, not Limit: the payload is malformed, not oversized.
        // Kind 68 already said so, and the two arms disagreed until they were
        // made to share one decoder.
        assert!(
            matches!(
                decode_frame(&encoded, limits()),
                Err(ProtocolError::InvalidFrame(_))
            ),
            "a non-advancing history is malformed, and must report the same \
             way whichever message carried it"
        );
    }
    /// `fuzz/corpus/protocol_frame`, where the fuzz target's committed seeds
    /// live (#729).
    fn fuzz_seed_dir() -> std::path::PathBuf {
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../fuzz/corpus/protocol_frame")
    }

    /// The seeds: one valid frame per message family, under the default
    /// limits the fuzz target decodes with.
    fn fuzz_seeds() -> Vec<(String, Vec<u8>)> {
        every_message_family()
            .into_iter()
            .enumerate()
            .map(|(index, message)| {
                let kind = message.kind();
                let frame = WireFrame {
                    request_id: index as u64,
                    stream_id: 1,
                    message,
                };
                let encoded = encode_frame(&frame, ProtocolLimits::default()).unwrap();
                (format!("kind-{kind:03}"), encoded)
            })
            .collect()
    }

    /// Rewrites the committed seeds. Run on purpose after a format change:
    /// `cargo test -p vtop-protocol -- --ignored write_fuzz_seeds`.
    #[test]
    #[ignore = "writes fuzz/corpus/protocol_frame; run on purpose"]
    fn write_fuzz_seeds() {
        let dir = fuzz_seed_dir();
        std::fs::create_dir_all(&dir).unwrap();
        for (name, bytes) in fuzz_seeds() {
            std::fs::write(dir.join(format!("{name}.seed")), bytes).unwrap();
        }
    }

    /// #743: the byte lock. The committed frames are what the encoder writes
    /// today, byte for byte, so a change to a frame's bytes (a field, an
    /// order, a width, a version in the header) fails here and has to be a
    /// decision: `cargo test -p vtop-protocol -- --ignored write_fuzz_seeds`
    /// rewrites them, in the same change that records the wire change
    /// (`docs/reference/compatibility.md`, "Config, JSON output and the wire,
    /// before 1.0"). And what a peer sent as those bytes decodes to the same
    /// message: the committed bytes are the stand-in for a frame a release
    /// wrote, and `decode_frame` reads them back to the family it started
    /// from.
    #[test]
    fn the_committed_frames_are_the_bytes_the_encoder_writes_and_decode_to_their_messages() {
        let family = every_message_family();
        // A kind with several samples in the family is committed as its last
        // one, which is what `write_fuzz_seeds` leaves under that name.
        let mut last: std::collections::BTreeMap<String, (usize, Vec<u8>)> = Default::default();
        for (index, (name, bytes)) in fuzz_seeds().into_iter().enumerate() {
            last.insert(name, (index, bytes));
        }
        assert_eq!(last.len(), 30, "one committed frame per kind");
        for (name, (index, bytes)) in last {
            let committed = std::fs::read(fuzz_seed_dir().join(format!("{name}.seed")))
                .unwrap_or_else(|error| panic!("{name}: no committed frame: {error}"));
            assert_eq!(
                committed, bytes,
                "{name}: the encoder no longer writes the committed bytes. A change to a native \
                 frame is a wire change: decide it, record it, then run \
                 `cargo test -p vtop-protocol -- --ignored write_fuzz_seeds`"
            );
            let frame = decode_frame(&committed, ProtocolLimits::default())
                .unwrap_or_else(|error| panic!("{name}: {error}"));
            assert_eq!(frame.message, family[index], "{name}");
            assert_eq!(frame.stream_id, 1, "{name}");
        }
    }

    /// #743: the decoder accepts exactly the kinds that have a committed
    /// frame, plus the one legacy alias. Every other kind is `UnknownKind`,
    /// which is what an older peer answers to a kind added under the same
    /// minor, by dropping the connection (`docs/reference/compatibility.md`):
    /// so adding a kind to the decoder without a frame in the family fails
    /// here, where it is seen, and not as an N-1 peer's dropped connection.
    #[test]
    fn the_decoder_accepts_exactly_the_kinds_that_have_a_committed_frame() {
        /// Kind 70 is the form of `CommitCursorRequest` from before it carried
        /// an operation identity; it still decodes (see
        /// `legacy_kind_70_cursor_commit_decodes_with_no_operation_authority`)
        /// and is never encoded, so it has no frame in the family.
        const LEGACY_ALIASES: &[u16] = &[70];
        let template = encode_frame(
            &WireFrame {
                request_id: 0,
                stream_id: 0,
                message: Message::Ping,
            },
            ProtocolLimits::default(),
        )
        .unwrap();
        let mut accepted = std::collections::BTreeSet::new();
        for kind in 0..=u16::MAX {
            let mut header = template[..HEADER_LEN].to_vec();
            header[8..10].copy_from_slice(&kind.to_be_bytes());
            if decode_header(&header, ProtocolLimits::default()).is_ok() {
                accepted.insert(kind);
            }
        }
        let mut with_frame: std::collections::BTreeSet<u16> =
            every_message_family().iter().map(Message::kind).collect();
        assert_eq!(
            with_frame.len(),
            30,
            "the native protocol has 30 kinds today"
        );
        with_frame.extend(LEGACY_ALIASES);
        assert_eq!(
            accepted, with_frame,
            "a kind the decoder accepts has no frame in every_message_family (and is not a \
             legacy alias), or a family kind is not accepted: add the message, run \
             write_fuzz_seeds, and record the new kind as a wire change"
        );
    }

    /// #729: every committed seed is a frame this build decodes, so the
    /// fuzzer starts from inputs that reach each message decoder, and a
    /// format change that strands the seeds fails here, not silently in
    /// a shallower nightly. Every family has one.
    #[test]
    fn the_committed_fuzz_seeds_decode() {
        let mut kinds = std::collections::BTreeSet::new();
        for entry in std::fs::read_dir(fuzz_seed_dir()).unwrap() {
            let path = entry.unwrap().path();
            // Only the committed seeds: a local fuzzing run leaves the inputs it
            // found here too (git-ignored), and those may rightly not decode.
            if path.extension().and_then(|e| e.to_str()) != Some("seed") {
                continue;
            }
            let bytes = std::fs::read(&path).unwrap();
            let frame = decode_frame(&bytes, ProtocolLimits::default())
                .unwrap_or_else(|error| panic!("{}: {error}", path.display()));
            kinds.insert(frame.message.kind());
        }
        let expected: std::collections::BTreeSet<u16> =
            every_message_family().iter().map(Message::kind).collect();
        assert_eq!(
            kinds, expected,
            "a message family has no seed; run write_fuzz_seeds"
        );
    }
}
