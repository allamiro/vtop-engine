//! VTPM peer/admin wire protocol — stage-5 PR 3.
//!
//! Consensus-shaped messages live here, not in `vtop-protocol` (frozen client
//! produce/fetch). Every frame is magic-tagged, length-bounded, and
//! BLAKE3-checksummed with the same field-by-field discipline as the rest of
//! `vtop-meta` (big-endian, trailing-byte rejection, no serde).
//!
//! # Frame layout
//!
//! ```text
//! magic "VTPM"           4
//! version u16            2   (= 1)
//! kind u16               2
//! payload_len u32        4
//! BLAKE3-32              32  (over magic..payload_len + payload)
//! payload                payload_len
//! ```
//!
//! Log indexes on the wire are **meta indexes** (`raft_index + 1`), matching
//! the durable store. The raft network adapter translates at the boundary.
//!
//! # Determinism / limitations
//!
//! Codecs are pure and deterministic. Live mTLS I/O is not: TCP scheduling,
//! TLS record boundaries, and wall-clock timeouts are best-effort. Tests that
//! exercise the network mark that honesty explicitly.

use crate::command::{MetadataCommand, MetadataResponse, MAX_ERROR_DETAIL_BYTES};
use crate::keys::MetaNodeId;
use crate::storage::hardstate::HardState;
use crate::storage::log::{MetaLogEntry, MetaLogPayload, MetaMembership};
use crate::wire::{
    put_bounded_str, put_bytes32, put_i64, put_u16, put_u32, put_u64, put_u8, put_uuid, CodecError,
    Reader,
};
use std::io;
use thiserror::Error;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use uuid::Uuid;

/// Wire magic distinguishing meta peer/admin frames from client `VTPW`.
pub const VTPM_MAGIC: &[u8; 4] = b"VTPM";
/// Current VTPM protocol version.
pub const VTPM_VERSION: u16 = 1;

/// Absolute ceiling for one framed message (header + payload).
pub const MAX_FRAME_BYTES: usize = 16 * 1024 * 1024;
/// Bound for a single install-snapshot chunk.
pub const MAX_SNAPSHOT_CHUNK_BYTES: usize = 4 * 1024 * 1024;
/// Bound for the consensus engine's snapshot id string.
pub const MAX_SNAPSHOT_ID_BYTES: usize = 256;
/// Bound for entries carried in one AppendEntries request.
pub const MAX_APPEND_ENTRIES: usize = 1024;
/// Bound for the server-state display string in admin status.
pub const MAX_SERVER_STATE_BYTES: usize = 32;

const HEADER_LEN: usize = 4 + 2 + 2 + 4 + 32;
const CHECKSUM_OFFSET: usize = 4 + 2 + 2 + 4;

pub const KIND_VOTE_REQ: u16 = 1;
pub const KIND_VOTE_RESP: u16 = 2;
pub const KIND_APPEND_REQ: u16 = 3;
pub const KIND_APPEND_RESP: u16 = 4;
pub const KIND_INSTALL_REQ: u16 = 5;
pub const KIND_INSTALL_RESP: u16 = 6;
/// A metadata member's release and the highest feature level it implements
/// (#706): what a leader asks every member before it raises the level to one
/// the members must all implement (8 and up). A release before this one has no arm for
/// the kind and closes the connection without an answer, which is itself
/// the answer: it predates the question, so it supports no level that asks
/// it.
pub const KIND_PEER_VERSION_REQ: u16 = 7;
pub const KIND_PEER_VERSION_RESP: u16 = 8;
pub const KIND_ADMIN_STATUS_REQ: u16 = 10;
pub const KIND_ADMIN_STATUS_RESP: u16 = 11;
pub const KIND_ADMIN_PROPOSE_REQ: u16 = 12;
pub const KIND_ADMIN_PROPOSE_RESP: u16 = 13;
pub const KIND_ADMIN_ERROR: u16 = 14;
pub const KIND_ADMIN_INIT_REQ: u16 = 15;
pub const KIND_ADMIN_ADD_LEARNER_REQ: u16 = 16;
pub const KIND_ADMIN_CHANGE_MEMBERSHIP_REQ: u16 = 17;
pub const KIND_ADMIN_MEMBERSHIP_RESP: u16 = 18;
// Linearizable range-lease read (#223). A candidate must be able to see
// whether a lease is still live before it tries to take one; without this it
// can only guess and learn from a rejection, which means it cannot distinguish
// "the leader is healthy" from "my generation was stale".
pub const KIND_ADMIN_READ_RANGE_LEASE_REQ: u16 = 19;
pub const KIND_ADMIN_READ_RANGE_LEASE_RESP: u16 = 20;
pub const KIND_ADMIN_READ_SEGMENT_PLACEMENT_REQ: u16 = 21;
pub const KIND_ADMIN_READ_SEGMENT_PLACEMENT_RESP: u16 = 22;
pub const KIND_ADMIN_READ_RANGE_TRANSITIONS_REQ: u16 = 23;
pub const KIND_ADMIN_READ_RANGE_TRANSITIONS_RESP: u16 = 24;
// What a consumer group committed on a range (#457 slice 2b): the read a
// Kafka gateway answers OffsetFetch with, linearizable like every admin read.
pub const KIND_ADMIN_READ_GROUP_CURSOR_REQ: u16 = 25;
pub const KIND_ADMIN_READ_GROUP_CURSOR_RESP: u16 = 26;
// A range's recorded replica set (#553): what a candidate checks its own
// configured set against before it promotes.
pub const KIND_ADMIN_READ_RANGE_REPLICA_SET_REQ: u16 = 27;
pub const KIND_ADMIN_READ_RANGE_REPLICA_SET_RESP: u16 = 28;
// The cluster's feature level and what each node reported it runs (#634):
// what `vtopctl meta enable-features` judges a raise on, and how a data node
// learns the level its replica plane must hold peers to.
pub const KIND_ADMIN_READ_CLUSTER_VERSIONS_REQ: u16 = 29;
pub const KIND_ADMIN_READ_CLUSTER_VERSIONS_RESP: u16 = 30;

/// The most nodes one cluster-versions read lists (#634). A cluster with more
/// is told so (`truncated`), and a caller judging a raise on the list must
/// then refuse to judge: the state machine still judges the raise itself.
pub const MAX_CLUSTER_VERSION_NODES: usize = 4096;

// A range's live promotion attestation (#636): what a candidate whose quorum
// cannot prove its lineage checks before it counts an Unknown answer.
pub const KIND_ADMIN_READ_PROMOTION_ATTESTATION_REQ: u16 = 31;
pub const KIND_ADMIN_READ_PROMOTION_ATTESTATION_RESP: u16 = 32;

// A bootstrap or membership request that carries the client's request id
// (#706): the same three operations as kinds 15 to 17, so the client's
// record and the endpoint's can be joined on it. The reply is kind 18, as
// theirs is. A node that predates it answers with an unknown-kind error, and
// the client sends the older form instead.
pub const KIND_ADMIN_CLUSTER_CHANGE_REQ: u16 = 33;

// The tail of attributed commands (#706): who asked for each of the last
// audited operator commands, as the replicated state keeps them. Operator
// certificates only: it names operators and the addresses they came from.
pub const KIND_ADMIN_READ_AUDIT_TAIL_REQ: u16 = 34;
pub const KIND_ADMIN_READ_AUDIT_TAIL_RESP: u16 = 35;

// Write a backup of the state on the node that leads (`vtopctl meta backup`).
// The request names no path: where the file goes is for the node's own
// configuration to say. Operator certificates only.
pub const KIND_ADMIN_BACKUP_REQ: u16 = 36;
pub const KIND_ADMIN_BACKUP_RESP: u16 = 37;

// What a range's replicas confirmed, as its leaders reported it
// (`vtopctl meta replica-positions`, from v0.14.0).
pub const KIND_ADMIN_READ_RANGE_REPLICA_POSITIONS_REQ: u16 = 38;
pub const KIND_ADMIN_READ_RANGE_REPLICA_POSITIONS_RESP: u16 = 39;

/// The longest path in a backup reply: what Linux takes for one.
pub const MAX_BACKUP_PATH_BYTES: usize = 4096;

/// The most tail entries one audit-tail read returns (#706); the tail is
/// paged with `after_index`.
pub const MAX_AUDIT_TAIL_PER_READ: usize = 256;

/// The most bytes one tail entry may take on the wire: the snapshot's own
/// bound for a record value, which every entry the state holds is under (the
/// largest is about 230 bytes).
const MAX_AUDIT_TAIL_ENTRY_BYTES: usize = 2048;

/// The most transition records one read returns; a longer chain is paged
/// with `from_epoch`.
pub const MAX_TRANSITIONS_PER_READ: usize = 256;

/// Bound for node ids carried in one admin membership request. This is
/// intentionally tighter than the storage codec's compatibility ceiling.
pub const MAX_ADMIN_MEMBERSHIP_NODES: usize = 64;

/// Transport / framing errors distinct from codec parse failures.
#[derive(Debug, Error)]
pub enum TransportError {
    #[error(transparent)]
    Codec(#[from] CodecError),
    #[error("frame is {actual} bytes; the bound is {maximum}")]
    FrameTooLarge { actual: usize, maximum: usize },
    #[error("invalid VTPM frame magic")]
    BadMagic,
    #[error("unsupported VTPM version {0}")]
    BadVersion(u16),
    #[error("VTPM frame checksum mismatch")]
    ChecksumMismatch,
    #[error("tls: {0}")]
    Tls(String),
    /// The peer spoke the other transport (#294 slice 6). Named on both
    /// sides — see [`crate::transport::cross_mode_refusal`] — so the one
    /// refusal an operator can act on is not folded into `Tls` or `BadMagic`.
    #[error("{0}")]
    CrossMode(String),
    #[error("identity: {0}")]
    Identity(String),
    #[error("io: {0}")]
    Io(#[from] io::Error),
    #[error("peer closed the connection")]
    Closed,
    #[error("unexpected response kind {0}")]
    UnexpectedKind(u16),
    /// The client authenticated but is not permitted to make this request
    /// (#238). Distinct from [`TransportError::Identity`], which means the
    /// certificate itself could not be read: this one carries a known caller
    /// and a refused action, so an operator debugging a denial can tell
    /// "wrong certificate" from "wrong permissions".
    #[error("unauthorized: {0}")]
    Unauthorized(String),
    #[error("{0}")]
    Protocol(String),
    /// A peer's message that is not handed to the raft library. Its own variant
    /// so the listener can say which node sent it.
    #[error("message refused: {0}")]
    PeerRefused(#[from] super::refusal::PeerRefusal),
    /// The node refused the request before proposing anything (#706): a
    /// precondition the operator must fix first. Its own variant so the
    /// edge audit record says "refused" rather than "outcome unknown".
    #[error("{0}")]
    Refused(String),
    /// The leader refused a lease request for its age, and the age came from
    /// the client: it had asked another voter first. Made by the client, never
    /// sent. The caller makes a NEW request, with its own time and request id;
    /// the first one may still be applied, and is harmless then (#727).
    #[error("{0}")]
    TooLate(String),
    /// The peer refused because it does not lead; ask `leader` instead.
    ///
    /// Its own variant rather than a [`TransportError::Protocol`] carrying the
    /// same words, because this is the one refusal a client can DO something
    /// about, and only a type makes that actionable. Folded into `Protocol` it
    /// was indistinguishable from a genuine rejection, so no caller ever
    /// retried and a non-leader was a permanent dead end (#292).
    #[error("{message}")]
    NotLeader {
        message: String,
        leader: Option<MetaNodeId>,
    },
}

pub type TransportResult<T> = Result<T, TransportError>;

/// A decoded VTPM frame header + payload bytes (checksum already verified).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VtpmFrame {
    pub kind: u16,
    pub payload: Vec<u8>,
}

impl VtpmFrame {
    pub fn encode(&self) -> TransportResult<Vec<u8>> {
        if self.payload.len() > MAX_FRAME_BYTES.saturating_sub(HEADER_LEN) {
            return Err(TransportError::FrameTooLarge {
                actual: self.payload.len() + HEADER_LEN,
                maximum: MAX_FRAME_BYTES,
            });
        }
        let mut out = Vec::with_capacity(HEADER_LEN + self.payload.len());
        out.extend_from_slice(VTPM_MAGIC);
        put_u16(&mut out, VTPM_VERSION);
        put_u16(&mut out, self.kind);
        put_u32(&mut out, self.payload.len() as u32);
        out.resize(HEADER_LEN, 0);
        out.extend_from_slice(&self.payload);
        let mut hasher = blake3::Hasher::new();
        hasher.update(&out[..CHECKSUM_OFFSET]);
        hasher.update(&out[HEADER_LEN..]);
        out[CHECKSUM_OFFSET..HEADER_LEN].copy_from_slice(hasher.finalize().as_bytes());
        Ok(out)
    }

    pub fn decode(bytes: &[u8]) -> TransportResult<Self> {
        if bytes.len() < HEADER_LEN {
            return Err(CodecError::Truncated("VTPM header").into());
        }
        if bytes.len() > MAX_FRAME_BYTES {
            return Err(TransportError::FrameTooLarge {
                actual: bytes.len(),
                maximum: MAX_FRAME_BYTES,
            });
        }
        if &bytes[0..4] != VTPM_MAGIC {
            return Err(TransportError::BadMagic);
        }
        let version = u16::from_be_bytes(bytes[4..6].try_into().expect("fixed"));
        if version != VTPM_VERSION {
            return Err(TransportError::BadVersion(version));
        }
        let kind = u16::from_be_bytes(bytes[6..8].try_into().expect("fixed"));
        let payload_len = u32::from_be_bytes(bytes[8..12].try_into().expect("fixed")) as usize;
        if bytes.len() != HEADER_LEN + payload_len {
            return Err(CodecError::InvalidValue {
                what: "VTPM frame length",
                reason: "declared payload length does not match frame size",
            }
            .into());
        }
        let mut hasher = blake3::Hasher::new();
        hasher.update(&bytes[..CHECKSUM_OFFSET]);
        hasher.update(&bytes[HEADER_LEN..]);
        if hasher.finalize().as_bytes() != &bytes[CHECKSUM_OFFSET..HEADER_LEN] {
            return Err(TransportError::ChecksumMismatch);
        }
        Ok(Self {
            kind,
            payload: bytes[HEADER_LEN..].to_vec(),
        })
    }
}

/// Read one length-delimited VTPM frame from an async stream.
pub async fn read_frame<R: AsyncRead + Unpin>(reader: &mut R) -> TransportResult<VtpmFrame> {
    let mut header = [0_u8; HEADER_LEN];
    if let Err(error) = reader.read_exact(&mut header).await {
        if error.kind() == io::ErrorKind::UnexpectedEof {
            return Err(TransportError::Closed);
        }
        return Err(error.into());
    }
    if &header[0..4] != VTPM_MAGIC {
        return Err(TransportError::BadMagic);
    }
    let version = u16::from_be_bytes(header[4..6].try_into().expect("fixed"));
    if version != VTPM_VERSION {
        return Err(TransportError::BadVersion(version));
    }
    let payload_len = u32::from_be_bytes(header[8..12].try_into().expect("fixed")) as usize;
    let total = HEADER_LEN.saturating_add(payload_len);
    if total > MAX_FRAME_BYTES {
        return Err(TransportError::FrameTooLarge {
            actual: total,
            maximum: MAX_FRAME_BYTES,
        });
    }
    let mut payload = vec![0_u8; payload_len];
    reader.read_exact(&mut payload).await?;
    let mut bytes = Vec::with_capacity(total);
    bytes.extend_from_slice(&header);
    bytes.extend_from_slice(&payload);
    VtpmFrame::decode(&bytes)
}

/// Write one VTPM frame to an async stream and flush.
pub async fn write_frame<W: AsyncWrite + Unpin>(
    writer: &mut W,
    frame: &VtpmFrame,
) -> TransportResult<()> {
    let encoded = frame.encode()?;
    writer.write_all(&encoded).await?;
    writer.flush().await?;
    Ok(())
}

// ---------------------------------------------------------------------------
// Shared field codecs (HardState / LogId / MetaLogEntry body)
// ---------------------------------------------------------------------------

fn put_hard_state(out: &mut Vec<u8>, state: &HardState) {
    put_u64(out, state.term);
    match state.voted_for {
        Some(MetaNodeId(id)) => {
            put_u8(out, 1);
            put_u64(out, id);
        }
        None => {
            put_u8(out, 0);
            put_u64(out, 0);
        }
    }
    put_u8(out, u8::from(state.vote_committed));
}

fn take_hard_state(reader: &mut Reader<'_>) -> Result<HardState, CodecError> {
    let term = reader.u64("vote term")?;
    let present = reader.flag("voted_for present")?;
    let voted_raw = reader.u64("voted_for")?;
    let voted_for = if present {
        Some(MetaNodeId(voted_raw))
    } else if voted_raw == 0 {
        None
    } else {
        return Err(CodecError::InvalidValue {
            what: "voted_for",
            reason: "absent vote must carry zero id",
        });
    };
    Ok(HardState {
        term,
        voted_for,
        vote_committed: reader.flag("vote committed")?,
    })
}

/// Meta-index log id on the wire: `(term, meta_index)`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WireLogId {
    pub term: u64,
    pub index: u64,
}

fn put_optional_log_id(out: &mut Vec<u8>, value: Option<WireLogId>) {
    match value {
        Some(id) => {
            put_u8(out, 1);
            put_u64(out, id.term);
            put_u64(out, id.index);
        }
        None => put_u8(out, 0),
    }
}

fn take_optional_log_id(reader: &mut Reader<'_>) -> Result<Option<WireLogId>, CodecError> {
    if !reader.flag("log id present")? {
        return Ok(None);
    }
    Ok(Some(WireLogId {
        term: reader.u64("log id term")?,
        index: reader.u64("log id index")?,
    }))
}

fn put_log_entry(out: &mut Vec<u8>, entry: &MetaLogEntry) -> Result<(), CodecError> {
    put_u64(out, entry.term);
    put_u64(out, entry.index);
    let (kind, payload) = match &entry.payload {
        MetaLogPayload::Normal(command) => (1_u8, command.encode()?),
        MetaLogPayload::Membership(membership) => (2_u8, membership.encode()?),
        MetaLogPayload::Blank => (3_u8, Vec::new()),
    };
    put_u8(out, kind);
    put_u32(out, payload.len() as u32);
    out.extend_from_slice(&payload);
    Ok(())
}

fn take_log_entry(reader: &mut Reader<'_>) -> Result<MetaLogEntry, CodecError> {
    let term = reader.u64("entry term")?;
    let index = reader.u64("entry index")?;
    let kind = reader.u8("entry kind")?;
    let payload_len = reader.u32("entry payload len")? as usize;
    if payload_len > MAX_SNAPSHOT_CHUNK_BYTES {
        return Err(CodecError::BoundExceeded {
            what: "log entry payload",
            actual: payload_len,
            maximum: MAX_SNAPSHOT_CHUNK_BYTES,
        });
    }
    let payload_bytes = reader.take(payload_len, "entry payload")?;
    let payload = match kind {
        1 => MetaLogPayload::Normal(MetadataCommand::decode(payload_bytes)?),
        2 => MetaLogPayload::Membership(MetaMembership::decode(payload_bytes)?),
        3 => {
            if !payload_bytes.is_empty() {
                return Err(CodecError::InvalidValue {
                    what: "blank entry",
                    reason: "payload must be empty",
                });
            }
            MetaLogPayload::Blank
        }
        other => {
            return Err(CodecError::UnknownTag {
                what: "log entry kind",
                tag: u32::from(other),
            })
        }
    };
    Ok(MetaLogEntry {
        term,
        index,
        payload,
    })
}

// ---------------------------------------------------------------------------
// Peer RPC payloads
// ---------------------------------------------------------------------------

/// "What do you run?", asked by a metadata leader of a member (#706).
///
/// Carries the asking node so an mTLS plane can cross-check it against the
/// certificate, as every other peer request's claimed sender is.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PeerVersionRequest {
    pub from: MetaNodeId,
}

impl PeerVersionRequest {
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(8);
        put_u64(&mut out, self.from.0);
        out
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, CodecError> {
        let mut reader = Reader::new(bytes);
        let from = MetaNodeId(reader.u64("version request sender")?);
        reader.finish()?;
        Ok(Self { from })
    }
}

/// A member's answer: who answered, its release, and the highest metadata
/// feature level it implements.
///
/// `node_id` is the ANSWERING node, so a leader that dialled a stale address
/// (a member replaced under the same name, a plaintext plane with no
/// certificate to check) does not take another node's word for the one it
/// asked about.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PeerVersionResponse {
    pub node_id: MetaNodeId,
    /// 1..=[`crate::command::MAX_RELEASE_BYTES`] bytes, such as `0.10.0`.
    pub release: String,
    pub supported_feature_level: u32,
}

impl PeerVersionResponse {
    pub fn encode(&self) -> Result<Vec<u8>, CodecError> {
        if self.release.is_empty() {
            return Err(CodecError::InvalidValue {
                what: "member release",
                reason: "a release must not be empty",
            });
        }
        let mut out = Vec::with_capacity(8 + 2 + self.release.len() + 4);
        put_u64(&mut out, self.node_id.0);
        put_bounded_str(
            &mut out,
            &self.release,
            crate::command::MAX_RELEASE_BYTES,
            "member release",
        )?;
        put_u32(&mut out, self.supported_feature_level);
        Ok(out)
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, CodecError> {
        let mut reader = Reader::new(bytes);
        let node_id = MetaNodeId(reader.u64("member node id")?);
        let release = reader.bounded_str(crate::command::MAX_RELEASE_BYTES, "member release")?;
        if release.is_empty() {
            return Err(CodecError::InvalidValue {
                what: "member release",
                reason: "a release must not be empty",
            });
        }
        let supported_feature_level = reader.u32("member feature level")?;
        reader.finish()?;
        Ok(Self {
            node_id,
            release,
            supported_feature_level,
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PeerVoteRequest {
    pub vote: HardState,
    pub last_log_id: Option<WireLogId>,
}

impl PeerVoteRequest {
    pub fn encode(&self) -> Result<Vec<u8>, CodecError> {
        let mut out = Vec::with_capacity(48);
        put_hard_state(&mut out, &self.vote);
        put_optional_log_id(&mut out, self.last_log_id);
        Ok(out)
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, CodecError> {
        let mut reader = Reader::new(bytes);
        let vote = take_hard_state(&mut reader)?;
        let last_log_id = take_optional_log_id(&mut reader)?;
        reader.finish()?;
        Ok(Self { vote, last_log_id })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PeerVoteResponse {
    pub vote: HardState,
    pub vote_granted: bool,
    pub last_log_id: Option<WireLogId>,
}

impl PeerVoteResponse {
    pub fn encode(&self) -> Result<Vec<u8>, CodecError> {
        let mut out = Vec::with_capacity(48);
        put_hard_state(&mut out, &self.vote);
        put_u8(&mut out, u8::from(self.vote_granted));
        put_optional_log_id(&mut out, self.last_log_id);
        Ok(out)
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, CodecError> {
        let mut reader = Reader::new(bytes);
        let vote = take_hard_state(&mut reader)?;
        let vote_granted = reader.flag("vote granted")?;
        let last_log_id = take_optional_log_id(&mut reader)?;
        reader.finish()?;
        Ok(Self {
            vote,
            vote_granted,
            last_log_id,
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PeerAppendRequest {
    pub vote: HardState,
    pub prev_log_id: Option<WireLogId>,
    pub entries: Vec<MetaLogEntry>,
    pub leader_commit: Option<WireLogId>,
}

impl PeerAppendRequest {
    pub fn encode(&self) -> Result<Vec<u8>, CodecError> {
        if self.entries.len() > MAX_APPEND_ENTRIES {
            return Err(CodecError::BoundExceeded {
                what: "append entries",
                actual: self.entries.len(),
                maximum: MAX_APPEND_ENTRIES,
            });
        }
        let mut out = Vec::new();
        put_hard_state(&mut out, &self.vote);
        put_optional_log_id(&mut out, self.prev_log_id);
        put_u16(&mut out, self.entries.len() as u16);
        for entry in &self.entries {
            put_log_entry(&mut out, entry)?;
        }
        put_optional_log_id(&mut out, self.leader_commit);
        Ok(out)
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, CodecError> {
        let mut reader = Reader::new(bytes);
        let vote = take_hard_state(&mut reader)?;
        let prev_log_id = take_optional_log_id(&mut reader)?;
        let count = reader.u16("append entry count")? as usize;
        if count > MAX_APPEND_ENTRIES {
            return Err(CodecError::BoundExceeded {
                what: "append entries",
                actual: count,
                maximum: MAX_APPEND_ENTRIES,
            });
        }
        let mut entries = Vec::with_capacity(count);
        for _ in 0..count {
            entries.push(take_log_entry(&mut reader)?);
        }
        let leader_commit = take_optional_log_id(&mut reader)?;
        reader.finish()?;
        Ok(Self {
            vote,
            prev_log_id,
            entries,
            leader_commit,
        })
    }
}

/// AppendEntries response kinds. PartialSuccess carries an optional matching
/// log id (meta index).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PeerAppendResponse {
    Success,
    PartialSuccess(Option<WireLogId>),
    Conflict,
    HigherVote(HardState),
}

impl PeerAppendResponse {
    pub fn encode(&self) -> Result<Vec<u8>, CodecError> {
        let mut out = Vec::new();
        match self {
            Self::Success => put_u8(&mut out, 1),
            Self::PartialSuccess(id) => {
                put_u8(&mut out, 2);
                put_optional_log_id(&mut out, *id);
            }
            Self::Conflict => put_u8(&mut out, 3),
            Self::HigherVote(vote) => {
                put_u8(&mut out, 4);
                put_hard_state(&mut out, vote);
            }
        }
        Ok(out)
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, CodecError> {
        let mut reader = Reader::new(bytes);
        let kind = reader.u8("append response kind")?;
        let response = match kind {
            1 => Self::Success,
            2 => Self::PartialSuccess(take_optional_log_id(&mut reader)?),
            3 => Self::Conflict,
            4 => Self::HigherVote(take_hard_state(&mut reader)?),
            other => {
                return Err(CodecError::UnknownTag {
                    what: "append response kind",
                    tag: u32::from(other),
                })
            }
        };
        reader.finish()?;
        Ok(response)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PeerInstallRequest {
    pub vote: HardState,
    pub last_log_id: Option<WireLogId>,
    /// Log id of the membership config itself — may differ from `last_log_id`
    /// when normal entries follow the membership entry in the snapshot.
    pub membership_log_id: Option<WireLogId>,
    pub last_membership: MetaMembership,
    pub snapshot_id: String,
    pub offset: u64,
    pub data: Vec<u8>,
    pub done: bool,
}

impl PeerInstallRequest {
    pub fn encode(&self) -> Result<Vec<u8>, CodecError> {
        if self.data.len() > MAX_SNAPSHOT_CHUNK_BYTES {
            return Err(CodecError::BoundExceeded {
                what: "snapshot chunk",
                actual: self.data.len(),
                maximum: MAX_SNAPSHOT_CHUNK_BYTES,
            });
        }
        let mut out = Vec::new();
        put_hard_state(&mut out, &self.vote);
        put_optional_log_id(&mut out, self.last_log_id);
        put_optional_log_id(&mut out, self.membership_log_id);
        let membership = self.last_membership.encode()?;
        put_u32(&mut out, membership.len() as u32);
        out.extend_from_slice(&membership);
        put_bounded_str(
            &mut out,
            &self.snapshot_id,
            MAX_SNAPSHOT_ID_BYTES,
            "snapshot id",
        )?;
        put_u64(&mut out, self.offset);
        put_u32(&mut out, self.data.len() as u32);
        out.extend_from_slice(&self.data);
        put_u8(&mut out, u8::from(self.done));
        Ok(out)
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, CodecError> {
        let mut reader = Reader::new(bytes);
        let vote = take_hard_state(&mut reader)?;
        let last_log_id = take_optional_log_id(&mut reader)?;
        let membership_log_id = take_optional_log_id(&mut reader)?;
        let membership_len = reader.u32("membership len")? as usize;
        let membership_bytes = reader.take(membership_len, "membership")?;
        let last_membership = MetaMembership::decode(membership_bytes)?;
        let snapshot_id = reader.bounded_str(MAX_SNAPSHOT_ID_BYTES, "snapshot id")?;
        let offset = reader.u64("snapshot offset")?;
        let data_len = reader.u32("snapshot data len")? as usize;
        if data_len > MAX_SNAPSHOT_CHUNK_BYTES {
            return Err(CodecError::BoundExceeded {
                what: "snapshot chunk",
                actual: data_len,
                maximum: MAX_SNAPSHOT_CHUNK_BYTES,
            });
        }
        let data = reader.take(data_len, "snapshot data")?.to_vec();
        let done = reader.flag("snapshot done")?;
        reader.finish()?;
        Ok(Self {
            vote,
            last_log_id,
            membership_log_id,
            last_membership,
            snapshot_id,
            offset,
            data,
            done,
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PeerInstallResponse {
    pub vote: HardState,
}

impl PeerInstallResponse {
    pub fn encode(&self) -> Result<Vec<u8>, CodecError> {
        let mut out = Vec::with_capacity(24);
        put_hard_state(&mut out, &self.vote);
        Ok(out)
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, CodecError> {
        let mut reader = Reader::new(bytes);
        let vote = take_hard_state(&mut reader)?;
        reader.finish()?;
        Ok(Self { vote })
    }
}

// ---------------------------------------------------------------------------
// Admin payloads
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq, Eq, Default)]
pub struct AdminStatusRequest;

impl AdminStatusRequest {
    pub fn encode(&self) -> Vec<u8> {
        Vec::new()
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, CodecError> {
        Reader::new(bytes).finish()?;
        Ok(Self)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AdminStatusResponse {
    pub node_id: MetaNodeId,
    pub current_term: u64,
    pub vote: HardState,
    pub current_leader: Option<MetaNodeId>,
    pub server_state: String,
    pub last_applied: Option<WireLogId>,
    pub membership: MetaMembership,
}

impl AdminStatusResponse {
    pub fn encode(&self) -> Result<Vec<u8>, CodecError> {
        let mut out = Vec::new();
        put_u64(&mut out, self.node_id.0);
        put_u64(&mut out, self.current_term);
        put_hard_state(&mut out, &self.vote);
        match self.current_leader {
            Some(MetaNodeId(id)) => {
                put_u8(&mut out, 1);
                put_u64(&mut out, id);
            }
            None => put_u8(&mut out, 0),
        }
        put_bounded_str(
            &mut out,
            &self.server_state,
            MAX_SERVER_STATE_BYTES,
            "server state",
        )?;
        put_optional_log_id(&mut out, self.last_applied);
        let membership = self.membership.encode()?;
        put_u32(&mut out, membership.len() as u32);
        out.extend_from_slice(&membership);
        Ok(out)
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, CodecError> {
        let mut reader = Reader::new(bytes);
        let node_id = MetaNodeId(reader.u64("node id")?);
        let current_term = reader.u64("current term")?;
        let vote = take_hard_state(&mut reader)?;
        let current_leader = if reader.flag("leader present")? {
            Some(MetaNodeId(reader.u64("leader id")?))
        } else {
            None
        };
        let server_state = reader.bounded_str(MAX_SERVER_STATE_BYTES, "server state")?;
        let last_applied = take_optional_log_id(&mut reader)?;
        let membership_len = reader.u32("membership len")? as usize;
        let membership = MetaMembership::decode(reader.take(membership_len, "membership")?)?;
        reader.finish()?;
        Ok(Self {
            node_id,
            current_term,
            vote,
            current_leader,
            server_state,
            last_applied,
            membership,
        })
    }
}

/// The segment record itself, as of the same fenced read.
///
/// CARRIED ALONGSIDE THE PLACEMENT because the flow needs both and they are
/// different records. All four replacement commands take
/// `--expected-segment-generation` as well as
/// `--expected-placement-generation`, and returning only the latter left the
/// caller exactly where they started for the other half: retaining a prior
/// `Ack` or guessing until a write was accepted.
///
/// `content_root` is here so an operator can compare the proof they are about
/// to submit against what metadata already believes, before spending a round
/// trip through consensus to be told they disagree.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AdminSegmentView {
    pub segment_generation: u64,
    pub base_offset: u64,
    pub next_offset: u64,
    pub content_root: [u8; 32],
    /// The same tags the durable encoding uses, so the two cannot drift apart
    /// in meaning.
    pub state_tag: u8,
    pub sealed_by_epoch: u64,
}

impl AdminSegmentView {
    /// The state name an operator reads, or `None` for a tag this build does
    /// not know.
    ///
    /// `None` rather than a guess: a newer leader can commit a state this
    /// binary has never heard of, and printing the nearest known name would be
    /// a confident lie about a segment's lifecycle.
    pub fn state_name(&self) -> Option<&'static str> {
        Some(match self.state_tag {
            1 => "SealedUnverified",
            2 => "Verified",
            3 => "Repairing",
            4 => "RetirePlanned",
            5 => "Retired",
            6 => "Quarantined",
            7 => "RetentionPlanned",
            8 => "RetentionExpired",
            _ => return None,
        })
    }
}

/// Which range's transition chain to read, from which epoch, how many at
/// most (#240 item 5).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AdminReadRangeTransitionsRequest {
    pub topic_uuid: Uuid,
    pub range_uuid: Uuid,
    /// The first epoch to return; the chain is read upward from here.
    pub from_epoch: u64,
    /// Clamped to [`MAX_TRANSITIONS_PER_READ`] by the server.
    pub limit: u16,
}

impl AdminReadRangeTransitionsRequest {
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        put_uuid(&mut out, self.topic_uuid);
        put_uuid(&mut out, self.range_uuid);
        put_u64(&mut out, self.from_epoch);
        put_u16(&mut out, self.limit);
        out
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, CodecError> {
        let mut reader = Reader::new(bytes);
        let request = Self {
            topic_uuid: reader.uuid("topic uuid")?,
            range_uuid: reader.uuid("range uuid")?,
            from_epoch: reader.u64("from epoch")?,
            limit: reader.u16("limit")?,
        };
        reader.finish()?;
        Ok(request)
    }
}

/// One transition record as the admin wire carries it: the state machine's
/// [`crate::state::RangeTransitionRecord`], field for field, encoded with
/// the same primitives the durable value uses so the two cannot drift in
/// meaning.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AdminTransitionView {
    pub epoch_from: u64,
    pub epoch_to: u64,
    pub holder_from: Option<Uuid>,
    pub holder_to: Uuid,
    pub grant: crate::state::GrantKind,
    pub granted_at_ms: i64,
    pub granted_apply_index: u64,
    pub outcome: crate::state::TransitionOutcome,
    /// The transition statement's MAC over the record's key and canonical
    /// bytes, computed by the serving node with its configured key (#240
    /// item 5); `None` when the serving node has no key. Verify with
    /// [`Self::verify_mac`] against the range identity the read was FOR —
    /// the view rebuilds the record and re-derives the bytes, so nothing
    /// but the key and the identity the reader already holds is trusted.
    pub mac: Option<[u8; 32]>,
}

impl From<crate::state::RangeTransitionRecord> for AdminTransitionView {
    fn from(record: crate::state::RangeTransitionRecord) -> Self {
        Self {
            epoch_from: record.epoch_from,
            epoch_to: record.epoch_to,
            holder_from: record.holder_from,
            holder_to: record.holder_to,
            grant: record.grant,
            granted_at_ms: record.granted_at_ms,
            granted_apply_index: record.granted_apply_index,
            outcome: record.outcome,
            mac: None,
        }
    }
}

impl AdminTransitionView {
    /// The record this view carries, rebuilt field for field — the input
    /// to the canonical bytes a verifier re-derives.
    pub fn record(&self) -> crate::state::RangeTransitionRecord {
        crate::state::RangeTransitionRecord {
            epoch_from: self.epoch_from,
            epoch_to: self.epoch_to,
            holder_from: self.holder_from,
            holder_to: self.holder_to,
            grant: self.grant,
            granted_at_ms: self.granted_at_ms,
            granted_apply_index: self.granted_apply_index,
            outcome: self.outcome.clone(),
        }
    }

    /// Whether the carried MAC is the one `key` produces over this record
    /// as a transition OF `range_uuid` in `topic_uuid` — the identity the
    /// reader asked for, never one carried in the reply, so a record lifted
    /// from another range's chain fails here. `Ok(false)` for a view served
    /// without a MAC: an unsigned statement is not a forged one, but it is
    /// not evidence a key-holder can stand behind either.
    pub fn verify_mac(
        &self,
        key: &[u8; 32],
        topic_uuid: Uuid,
        range_uuid: Uuid,
    ) -> Result<bool, CodecError> {
        let Some(mac) = self.mac else {
            return Ok(false);
        };
        Ok(self.record().mac(key, topic_uuid, range_uuid)? == mac)
    }

    fn encode_into(&self, out: &mut Vec<u8>) -> Result<(), CodecError> {
        put_u64(out, self.epoch_from);
        put_u64(out, self.epoch_to);
        match self.holder_from {
            None => put_u8(out, 0),
            Some(holder) => {
                put_u8(out, 1);
                put_uuid(out, holder);
            }
        }
        put_uuid(out, self.holder_to);
        put_u8(
            out,
            match self.grant {
                crate::state::GrantKind::Election => 1,
                crate::state::GrantKind::Administrative => 2,
            },
        );
        put_i64(out, self.granted_at_ms);
        put_u64(out, self.granted_apply_index);
        match &self.outcome {
            crate::state::TransitionOutcome::Pending => put_u8(out, 0),
            crate::state::TransitionOutcome::Reported {
                outcome,
                reported_at_ms,
                reported_apply_index,
            } => {
                put_u8(out, 1);
                crate::command::encode_promotion_outcome(out, outcome)?;
                put_i64(out, *reported_at_ms);
                put_u64(out, *reported_apply_index);
            }
        }
        match &self.mac {
            None => put_u8(out, 0),
            Some(mac) => {
                put_u8(out, 1);
                put_bytes32(out, mac);
            }
        }
        Ok(())
    }

    fn decode_from(reader: &mut Reader<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            epoch_from: reader.u64("transition epoch from")?,
            epoch_to: reader.u64("transition epoch to")?,
            holder_from: if reader.flag("transition holder-from presence")? {
                Some(reader.uuid("transition holder from")?)
            } else {
                None
            },
            holder_to: reader.uuid("transition holder to")?,
            grant: match reader.u8("transition grant kind")? {
                1 => crate::state::GrantKind::Election,
                2 => crate::state::GrantKind::Administrative,
                other => {
                    return Err(CodecError::UnknownTag {
                        what: "transition grant kind",
                        tag: u32::from(other),
                    })
                }
            },
            granted_at_ms: reader.i64("transition granted at")?,
            granted_apply_index: reader.u64("transition granted apply index")?,
            outcome: if reader.flag("transition outcome presence")? {
                crate::state::TransitionOutcome::Reported {
                    outcome: crate::command::decode_promotion_outcome(reader)?,
                    reported_at_ms: reader.i64("transition reported at")?,
                    reported_apply_index: reader.u64("transition reported apply index")?,
                }
            } else {
                crate::state::TransitionOutcome::Pending
            },
            mac: if reader.flag("transition mac presence")? {
                Some(reader.bytes32("transition mac")?)
            } else {
                None
            },
        })
    }
}

/// A range's transition chain, as of a linearizable read.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AdminReadRangeTransitionsResponse {
    /// False when the range does not exist. A range that exists with no
    /// transitions has simply never been granted.
    pub found: bool,
    /// In epoch order, from the requested epoch upward.
    pub transitions: Vec<AdminTransitionView>,
    pub read_at_applied_index: u64,
}

impl AdminReadRangeTransitionsResponse {
    pub fn encode(&self) -> Result<Vec<u8>, CodecError> {
        if self.transitions.len() > MAX_TRANSITIONS_PER_READ {
            return Err(CodecError::BoundExceeded {
                what: "transitions per read",
                actual: self.transitions.len(),
                maximum: MAX_TRANSITIONS_PER_READ,
            });
        }
        let mut out = Vec::new();
        put_u8(&mut out, u8::from(self.found));
        put_u16(&mut out, self.transitions.len() as u16);
        for transition in &self.transitions {
            transition.encode_into(&mut out)?;
        }
        put_u64(&mut out, self.read_at_applied_index);
        Ok(out)
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, CodecError> {
        let mut reader = Reader::new(bytes);
        let found = reader.flag("found")?;
        let count = reader.u16("transition count")? as usize;
        if count > MAX_TRANSITIONS_PER_READ {
            return Err(CodecError::BoundExceeded {
                what: "transitions per read",
                actual: count,
                maximum: MAX_TRANSITIONS_PER_READ,
            });
        }
        let mut transitions = Vec::with_capacity(count);
        for _ in 0..count {
            transitions.push(AdminTransitionView::decode_from(&mut reader)?);
        }
        let response = Self {
            found,
            transitions,
            read_at_applied_index: reader.u64("read at applied index")?,
        };
        reader.finish()?;
        Ok(response)
    }
}

/// Which group's cursor to read, on which range (#457 slice 2b).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AdminReadGroupCursorRequest {
    pub group_uuid: Uuid,
    pub topic_uuid: Uuid,
    pub range_uuid: Uuid,
}

impl AdminReadGroupCursorRequest {
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        put_uuid(&mut out, self.group_uuid);
        put_uuid(&mut out, self.topic_uuid);
        put_uuid(&mut out, self.range_uuid);
        out
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, CodecError> {
        let mut reader = Reader::new(bytes);
        let request = Self {
            group_uuid: reader.uuid("group uuid")?,
            topic_uuid: reader.uuid("topic uuid")?,
            range_uuid: reader.uuid("range uuid")?,
        };
        reader.finish()?;
        Ok(request)
    }
}

/// A group's committed cursor as the admin wire carries it: the state
/// machine's [`crate::state::CursorCheckpointRecord`], field for field. A nil
/// `segment_uuid` is an unpinned cursor — see the record.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AdminGroupCursorView {
    pub topic_epoch: u64,
    pub range_generation: u64,
    pub segment_uuid: Uuid,
    pub segment_generation: u64,
    pub segment_root: [u8; 32],
    pub record_offset: u64,
    pub record_index: u64,
    pub lineage_transition_id: Option<Uuid>,
    pub checkpoint_generation: u64,
    pub committed_by_member: Uuid,
}

impl From<&crate::state::CursorCheckpointRecord> for AdminGroupCursorView {
    fn from(record: &crate::state::CursorCheckpointRecord) -> Self {
        Self {
            topic_epoch: record.topic_epoch,
            range_generation: record.range_generation,
            segment_uuid: record.segment_uuid,
            segment_generation: record.segment_generation,
            segment_root: record.segment_root,
            record_offset: record.record_offset,
            record_index: record.record_index,
            lineage_transition_id: record.lineage_transition_id,
            checkpoint_generation: record.checkpoint_generation,
            committed_by_member: record.committed_by_member,
        }
    }
}

impl AdminGroupCursorView {
    fn encode_into(&self, out: &mut Vec<u8>) {
        put_u64(out, self.topic_epoch);
        put_u64(out, self.range_generation);
        put_uuid(out, self.segment_uuid);
        put_u64(out, self.segment_generation);
        put_bytes32(out, &self.segment_root);
        put_u64(out, self.record_offset);
        put_u64(out, self.record_index);
        match self.lineage_transition_id {
            None => put_u8(out, 0),
            Some(id) => {
                put_u8(out, 1);
                put_uuid(out, id);
            }
        }
        put_u64(out, self.checkpoint_generation);
        put_uuid(out, self.committed_by_member);
    }

    fn decode_from(reader: &mut Reader<'_>) -> Result<Self, CodecError> {
        let topic_epoch = reader.u64("cursor topic epoch")?;
        let range_generation = reader.u64("cursor range generation")?;
        let segment_uuid = reader.uuid("cursor segment uuid")?;
        let segment_generation = reader.u64("cursor segment generation")?;
        let segment_root = reader.bytes32("cursor segment root")?;
        let record_offset = reader.u64("cursor record offset")?;
        let record_index = reader.u64("cursor record index")?;
        let lineage_transition_id = match reader.u8("cursor lineage transition flag")? {
            0 => None,
            1 => Some(reader.uuid("cursor lineage transition id")?),
            _ => {
                return Err(CodecError::InvalidValue {
                    what: "cursor lineage transition flag",
                    reason: "must be 0 or 1",
                })
            }
        };
        let checkpoint_generation = reader.u64("cursor checkpoint generation")?;
        let committed_by_member = reader.uuid("cursor committed by member")?;
        Ok(Self {
            topic_epoch,
            range_generation,
            segment_uuid,
            segment_generation,
            segment_root,
            record_offset,
            record_index,
            lineage_transition_id,
            checkpoint_generation,
            committed_by_member,
        })
    }
}

/// What a group has committed on a range: whether the group exists at all,
/// the cursor if any, and the applied index the read was served at.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AdminReadGroupCursorResponse {
    pub group_found: bool,
    pub cursor: Option<AdminGroupCursorView>,
    pub read_at_applied_index: u64,
}

impl AdminReadGroupCursorResponse {
    pub fn encode(&self) -> Result<Vec<u8>, CodecError> {
        let mut out = Vec::new();
        put_u8(&mut out, u8::from(self.group_found));
        match &self.cursor {
            None => put_u8(&mut out, 0),
            Some(cursor) => {
                put_u8(&mut out, 1);
                cursor.encode_into(&mut out);
            }
        }
        put_u64(&mut out, self.read_at_applied_index);
        Ok(out)
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, CodecError> {
        let mut reader = Reader::new(bytes);
        let group_found = reader.flag("group found")?;
        let cursor = match reader.u8("cursor flag")? {
            0 => None,
            1 => Some(AdminGroupCursorView::decode_from(&mut reader)?),
            _ => {
                return Err(CodecError::InvalidValue {
                    what: "cursor flag",
                    reason: "must be 0 or 1",
                })
            }
        };
        let response = Self {
            group_found,
            cursor,
            read_at_applied_index: reader.u64("read at applied index")?,
        };
        reader.finish()?;
        Ok(response)
    }
}

/// Which range's recorded replica set to read (#553).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AdminReadRangeReplicaSetRequest {
    pub topic_uuid: Uuid,
    pub range_uuid: Uuid,
}

impl AdminReadRangeReplicaSetRequest {
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        put_uuid(&mut out, self.topic_uuid);
        put_uuid(&mut out, self.range_uuid);
        out
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, CodecError> {
        let mut reader = Reader::new(bytes);
        let request = Self {
            topic_uuid: reader.uuid("topic uuid")?,
            range_uuid: reader.uuid("range uuid")?,
        };
        reader.finish()?;
        Ok(request)
    }
}

/// Which range's live promotion attestation to read (#636).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AdminReadPromotionAttestationRequest {
    pub topic_uuid: Uuid,
    pub range_uuid: Uuid,
}

impl AdminReadPromotionAttestationRequest {
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        put_uuid(&mut out, self.topic_uuid);
        put_uuid(&mut out, self.range_uuid);
        out
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, CodecError> {
        let mut reader = Reader::new(bytes);
        let request = Self {
            topic_uuid: reader.uuid("topic uuid")?,
            range_uuid: reader.uuid("range uuid")?,
        };
        reader.finish()?;
        Ok(request)
    }
}

/// Whether the range exists, its live promotion attestation if an operator
/// recorded one no promotion has used yet (#636), and the applied index the
/// read was served at.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AdminReadPromotionAttestationResponse {
    pub range_found: bool,
    pub attestation: Option<crate::command::PromotionAttestation>,
    pub read_at_applied_index: u64,
}

impl AdminReadPromotionAttestationResponse {
    pub fn encode(&self) -> Result<Vec<u8>, CodecError> {
        let mut out = Vec::new();
        put_u8(&mut out, u8::from(self.range_found));
        // One that accepts a loss has a presence byte of its own. A client of an
        // older release refuses the reply, which it treats as no attestation.
        // Read as the plain one, it would be used without the operator's word on
        // the loss being looked at.
        match &self.attestation {
            None => put_u8(&mut out, 0),
            Some(attestation) => {
                put_u8(&mut out, 1 + u8::from(attestation.accepted_mark.is_some()));
                attestation.encode_into(&mut out)?;
            }
        }
        put_u64(&mut out, self.read_at_applied_index);
        Ok(out)
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, CodecError> {
        let mut reader = Reader::new(bytes);
        let range_found = reader.flag("range found")?;
        let presence = reader.u8("attestation presence")?;
        let attestation = match presence {
            0 => None,
            1 | 2 => Some(crate::command::PromotionAttestation::decode_from(
                &mut reader,
                presence == 2,
            )?),
            _ => {
                return Err(CodecError::InvalidValue {
                    what: "attestation presence",
                    reason: "must be 0, 1 or 2",
                })
            }
        };
        let response = Self {
            range_found,
            attestation,
            read_at_applied_index: reader.u64("read-at applied index")?,
        };
        reader.finish()?;
        Ok(response)
    }
}

/// A recorded replica set as the admin wire carries it: the state machine's
/// [`crate::state::RangeReplicaSetRecord`], field for field.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AdminRangeReplicaSetView {
    pub generation: u64,
    /// Sorted, distinct.
    pub members: Vec<Uuid>,
    pub recorded_at_epoch: u64,
}

impl From<&crate::state::RangeReplicaSetRecord> for AdminRangeReplicaSetView {
    fn from(record: &crate::state::RangeReplicaSetRecord) -> Self {
        Self {
            generation: record.generation,
            members: record.members.clone(),
            recorded_at_epoch: record.recorded_at_epoch,
        }
    }
}

/// Whether the range exists, its recorded replica set if one was ever
/// recorded, and the applied index the read was served at.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AdminReadRangeReplicaSetResponse {
    pub range_found: bool,
    pub replica_set: Option<AdminRangeReplicaSetView>,
    pub read_at_applied_index: u64,
}

impl AdminReadRangeReplicaSetResponse {
    pub fn encode(&self) -> Result<Vec<u8>, CodecError> {
        let mut out = Vec::new();
        put_u8(&mut out, u8::from(self.range_found));
        match &self.replica_set {
            None => put_u8(&mut out, 0),
            Some(set) => {
                if set.members.len() > crate::placement::MAX_REPLICAS {
                    return Err(CodecError::BoundExceeded {
                        what: "replica set members",
                        actual: set.members.len(),
                        maximum: crate::placement::MAX_REPLICAS,
                    });
                }
                put_u8(&mut out, 1);
                put_u64(&mut out, set.generation);
                put_u64(&mut out, set.recorded_at_epoch);
                put_u16(&mut out, set.members.len() as u16);
                for member in &set.members {
                    put_uuid(&mut out, *member);
                }
            }
        }
        put_u64(&mut out, self.read_at_applied_index);
        Ok(out)
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, CodecError> {
        let mut reader = Reader::new(bytes);
        let range_found = reader.flag("range found")?;
        let replica_set = match reader.u8("replica set flag")? {
            0 => None,
            1 => {
                let generation = reader.u64("replica set generation")?;
                let recorded_at_epoch = reader.u64("replica set recorded-at epoch")?;
                let count = usize::from(reader.u16("replica set member count")?);
                if count > crate::placement::MAX_REPLICAS {
                    return Err(CodecError::BoundExceeded {
                        what: "replica set members",
                        actual: count,
                        maximum: crate::placement::MAX_REPLICAS,
                    });
                }
                let mut members = Vec::with_capacity(count);
                for _ in 0..count {
                    members.push(reader.uuid("replica set member")?);
                }
                Some(AdminRangeReplicaSetView {
                    generation,
                    members,
                    recorded_at_epoch,
                })
            }
            _ => {
                return Err(CodecError::InvalidValue {
                    what: "replica set flag",
                    reason: "must be 0 or 1",
                })
            }
        };
        let response = Self {
            range_found,
            replica_set,
            read_at_applied_index: reader.u64("read at applied index")?,
        };
        reader.finish()?;
        Ok(response)
    }
}

/// Which range's replica positions to read.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AdminReadRangeReplicaPositionsRequest {
    pub topic_uuid: Uuid,
    pub range_uuid: Uuid,
}

impl AdminReadRangeReplicaPositionsRequest {
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        put_uuid(&mut out, self.topic_uuid);
        put_uuid(&mut out, self.range_uuid);
        out
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, CodecError> {
        let mut reader = Reader::new(bytes);
        let request = Self {
            topic_uuid: reader.uuid("topic uuid")?,
            range_uuid: reader.uuid("range uuid")?,
        };
        reader.finish()?;
        Ok(request)
    }
}

/// Whether the range exists, what its leaders reported its replicas confirmed,
/// if any did, and the applied index the read was served at.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AdminReadRangeReplicaPositionsResponse {
    pub range_found: bool,
    /// The cluster's recorded level. Below
    /// [`crate::REPLICA_POSITIONS_FEATURE_LEVEL`] no range can have positions,
    /// and that is another answer than "none was reported yet".
    pub feature_level: u32,
    pub positions: Option<crate::positions::RangeReplicaPositionsRecord>,
    pub read_at_applied_index: u64,
}

impl AdminReadRangeReplicaPositionsResponse {
    pub fn encode(&self) -> Result<Vec<u8>, CodecError> {
        let mut out = Vec::new();
        put_u8(&mut out, u8::from(self.range_found));
        put_u32(&mut out, self.feature_level);
        put_u8(&mut out, u8::from(self.positions.is_some()));
        if let Some(positions) = &self.positions {
            positions.encode_into(&mut out)?;
        }
        put_u64(&mut out, self.read_at_applied_index);
        Ok(out)
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, CodecError> {
        let mut reader = Reader::new(bytes);
        let range_found = reader.flag("range found")?;
        let feature_level = reader.u32("feature level")?;
        let positions = if reader.flag("replica positions presence")? {
            Some(crate::positions::RangeReplicaPositionsRecord::decode_from(
                &mut reader,
            )?)
        } else {
            None
        };
        let response = Self {
            range_found,
            feature_level,
            positions,
            read_at_applied_index: reader.u64("read-at applied index")?,
        };
        reader.finish()?;
        Ok(response)
    }
}

/// Read the cluster's feature level, and optionally every node's version
/// report (#634).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AdminReadClusterVersionsRequest {
    /// `false` reads the level alone: what a data node polls, and it costs
    /// no walk of the records.
    pub include_nodes: bool,
}

impl AdminReadClusterVersionsRequest {
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        put_u8(&mut out, u8::from(self.include_nodes));
        out
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, CodecError> {
        let mut reader = Reader::new(bytes);
        let request = Self {
            include_nodes: reader.flag("include nodes")?,
        };
        reader.finish()?;
        Ok(request)
    }
}

/// The level in force, the registered nodes (when asked for) with what each
/// reported, and the applied index the read was served at.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AdminReadClusterVersionsResponse {
    pub versions: crate::versions::ClusterVersions,
    /// More nodes are registered than [`MAX_CLUSTER_VERSION_NODES`]; the
    /// list holds the first of them in node order.
    pub truncated: bool,
    pub read_at_applied_index: u64,
}

impl AdminReadClusterVersionsResponse {
    pub fn encode(&self) -> Result<Vec<u8>, CodecError> {
        let nodes = &self.versions.nodes;
        if nodes.len() > MAX_CLUSTER_VERSION_NODES {
            return Err(CodecError::BoundExceeded {
                what: "cluster version nodes",
                actual: nodes.len(),
                maximum: MAX_CLUSTER_VERSION_NODES,
            });
        }
        let mut out = Vec::new();
        put_u32(&mut out, self.versions.feature_level);
        put_u8(&mut out, u8::from(self.truncated));
        put_u64(&mut out, self.read_at_applied_index);
        put_u16(&mut out, nodes.len() as u16);
        for node in nodes {
            put_uuid(&mut out, node.node_uuid);
            put_u8(&mut out, node.state.wire_tag());
            put_u8(&mut out, u8::from(node.range_member));
            match &node.report {
                None => put_u8(&mut out, 0),
                Some(report) => {
                    put_u8(&mut out, 1);
                    put_bounded_str(
                        &mut out,
                        &report.release,
                        crate::command::MAX_RELEASE_BYTES,
                        "release",
                    )?;
                    put_u16(&mut out, report.max_replica_protocol);
                    put_u32(&mut out, report.supported_feature_level);
                }
            }
        }
        Ok(out)
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, CodecError> {
        let mut reader = Reader::new(bytes);
        let feature_level = reader.u32("feature level")?;
        let truncated = reader.flag("truncated")?;
        let read_at_applied_index = reader.u64("read at applied index")?;
        let count = usize::from(reader.u16("cluster version node count")?);
        if count > MAX_CLUSTER_VERSION_NODES {
            return Err(CodecError::BoundExceeded {
                what: "cluster version nodes",
                actual: count,
                maximum: MAX_CLUSTER_VERSION_NODES,
            });
        }
        let mut nodes = Vec::with_capacity(count);
        for _ in 0..count {
            let node_uuid = reader.uuid("node uuid")?;
            let state = crate::command::NodeState::from_wire(reader.u8("node state")?)?;
            let range_member = reader.flag("range member")?;
            let report = match reader.u8("report flag")? {
                0 => None,
                1 => Some(crate::versions::NodeVersionRecord {
                    release: reader.bounded_str(crate::command::MAX_RELEASE_BYTES, "release")?,
                    max_replica_protocol: reader.u16("max replica protocol")?,
                    supported_feature_level: reader.u32("supported feature level")?,
                }),
                _ => {
                    return Err(CodecError::InvalidValue {
                        what: "report flag",
                        reason: "must be 0 or 1",
                    })
                }
            };
            nodes.push(crate::versions::NodeVersionEntry {
                node_uuid,
                state,
                range_member,
                report,
            });
        }
        reader.finish()?;
        Ok(Self {
            versions: crate::versions::ClusterVersions {
                feature_level,
                nodes,
            },
            truncated,
            read_at_applied_index,
        })
    }
}

/// Read the tail of attributed commands above a log index (#706).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AdminReadAuditTailRequest {
    /// Only entries recorded above this log index: 0 for the whole tail, or
    /// the last index an earlier page (or an earlier export) ended at.
    pub after_index: u64,
    /// The most entries to return. The server clamps it to
    /// [`MAX_AUDIT_TAIL_PER_READ`]; zero is zero.
    pub limit: u32,
}

impl AdminReadAuditTailRequest {
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(12);
        put_u64(&mut out, self.after_index);
        put_u32(&mut out, self.limit);
        out
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, CodecError> {
        let mut reader = Reader::new(bytes);
        let request = Self {
            after_index: reader.u64("audit tail after index")?,
            limit: reader.u32("audit tail limit")?,
        };
        reader.finish()?;
        Ok(request)
    }
}

/// One entry of an audit-tail read, at the log index its command applied at.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AdminAuditTailEntry {
    Known {
        apply_index: u64,
        record: crate::state::AuditEntryRecord,
    },
    /// An entry this build cannot read because a newer release wrote a shape
    /// it does not know (an unknown tag inside it): kept, with its bytes and
    /// why, so a reader can say which index it could not show instead of
    /// failing the whole read or dropping the entry without a word. Each
    /// entry is length-prefixed for exactly this.
    Newer {
        apply_index: u64,
        bytes: Vec<u8>,
        reason: String,
    },
}

impl AdminAuditTailEntry {
    pub fn apply_index(&self) -> u64 {
        match self {
            AdminAuditTailEntry::Known { apply_index, .. }
            | AdminAuditTailEntry::Newer { apply_index, .. } => *apply_index,
        }
    }
}

/// The tail above the index asked for, oldest first, with what a reader
/// needs to say what it is looking at.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AdminReadAuditTailResponse {
    /// The cluster's feature level. Below
    /// [`crate::ATTRIBUTED_COMMANDS_FEATURE_LEVEL`] nothing is recorded, and
    /// the tail is empty.
    pub feature_level: u32,
    /// The metadata node that served the read, from its own applied state.
    pub served_by: u64,
    /// How many entries the tail holds in all, and the log index of the
    /// oldest (`None` when it holds none). A full tail whose oldest entry is
    /// above where a reader stopped may have evicted entries it never read.
    pub held: u32,
    pub oldest_index: Option<u64>,
    /// More entries lie above the last one returned: ask again after it.
    pub truncated: bool,
    pub read_at_applied_index: u64,
    /// Strictly ascending by log index, at most [`MAX_AUDIT_TAIL_PER_READ`].
    pub entries: Vec<AdminAuditTailEntry>,
}

impl AdminReadAuditTailResponse {
    pub fn encode(&self) -> Result<Vec<u8>, CodecError> {
        if self.entries.len() > MAX_AUDIT_TAIL_PER_READ {
            return Err(CodecError::BoundExceeded {
                what: "audit tail entries",
                actual: self.entries.len(),
                maximum: MAX_AUDIT_TAIL_PER_READ,
            });
        }
        let mut out = Vec::new();
        put_u32(&mut out, self.feature_level);
        put_u64(&mut out, self.served_by);
        put_u32(&mut out, self.held);
        match self.oldest_index {
            None => put_u8(&mut out, 0),
            Some(index) => {
                put_u8(&mut out, 1);
                put_u64(&mut out, index);
            }
        }
        put_u8(&mut out, u8::from(self.truncated));
        put_u64(&mut out, self.read_at_applied_index);
        put_u16(&mut out, self.entries.len() as u16);
        let mut previous = 0;
        for entry in &self.entries {
            let apply_index = entry.apply_index();
            if apply_index <= previous {
                return Err(CodecError::InvalidValue {
                    what: "audit tail entries",
                    reason: "log indexes must be above 0 and strictly ascending",
                });
            }
            previous = apply_index;
            let bytes = match entry {
                AdminAuditTailEntry::Known { record, .. } => {
                    let mut bytes = Vec::new();
                    record.encode_into(&mut bytes)?;
                    bytes
                }
                AdminAuditTailEntry::Newer { bytes, .. } => bytes.clone(),
            };
            if bytes.is_empty() || bytes.len() > MAX_AUDIT_TAIL_ENTRY_BYTES {
                return Err(CodecError::BoundExceeded {
                    what: "audit tail entry",
                    actual: bytes.len(),
                    maximum: MAX_AUDIT_TAIL_ENTRY_BYTES,
                });
            }
            put_u64(&mut out, apply_index);
            put_u16(&mut out, bytes.len() as u16);
            out.extend_from_slice(&bytes);
        }
        Ok(out)
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, CodecError> {
        let mut reader = Reader::new(bytes);
        let feature_level = reader.u32("feature level")?;
        let served_by = reader.u64("audit tail served by")?;
        let held = reader.u32("audit tail held")?;
        let oldest_index = match reader.u8("audit tail oldest flag")? {
            0 => None,
            1 => Some(reader.u64("audit tail oldest index")?),
            _ => {
                return Err(CodecError::InvalidValue {
                    what: "audit tail oldest flag",
                    reason: "must be 0 or 1",
                })
            }
        };
        let truncated = reader.flag("truncated")?;
        let read_at_applied_index = reader.u64("read at applied index")?;
        let count = usize::from(reader.u16("audit tail entry count")?);
        if count > MAX_AUDIT_TAIL_PER_READ {
            return Err(CodecError::BoundExceeded {
                what: "audit tail entries",
                actual: count,
                maximum: MAX_AUDIT_TAIL_PER_READ,
            });
        }
        let mut entries = Vec::with_capacity(count);
        let mut previous = 0;
        for _ in 0..count {
            let apply_index = reader.u64("audit tail entry index")?;
            if apply_index <= previous {
                return Err(CodecError::InvalidValue {
                    what: "audit tail entries",
                    reason: "log indexes must be above 0 and strictly ascending",
                });
            }
            previous = apply_index;
            let length = usize::from(reader.u16("audit tail entry length")?);
            if length == 0 || length > MAX_AUDIT_TAIL_ENTRY_BYTES {
                return Err(CodecError::BoundExceeded {
                    what: "audit tail entry",
                    actual: length,
                    maximum: MAX_AUDIT_TAIL_ENTRY_BYTES,
                });
            }
            let body = reader.take(length, "audit tail entry")?;
            let mut inner = Reader::new(body);
            let decoded = crate::state::AuditEntryRecord::decode_from(&mut inner);
            let decoded = decoded.and_then(|record| inner.finish().map(|()| record));
            entries.push(match decoded {
                Ok(record) => AdminAuditTailEntry::Known {
                    apply_index,
                    record,
                },
                // A tag this build does not know is a newer writer's shape;
                // anything else (a short body, trailing bytes, an invalid
                // value) is a malformed reply, and fails the read.
                Err(error @ CodecError::UnknownTag { .. }) => AdminAuditTailEntry::Newer {
                    apply_index,
                    bytes: body.to_vec(),
                    reason: error.to_string(),
                },
                Err(error) => return Err(error),
            });
        }
        reader.finish()?;
        Ok(Self {
            feature_level,
            served_by,
            held,
            oldest_index,
            truncated,
            read_at_applied_index,
            entries,
        })
    }
}

/// Ask the leader to write its state into its backup directory.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AdminBackupRequest {
    /// Joins the client's audit record and the node's.
    pub request_id: Uuid,
}

impl AdminBackupRequest {
    pub fn encode(&self) -> Vec<u8> {
        self.request_id.as_bytes().to_vec()
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, CodecError> {
        let mut reader = Reader::new(bytes);
        let request_id = reader.uuid("backup request id")?;
        reader.finish()?;
        Ok(Self { request_id })
    }
}

/// The backup that a node wrote, and read back.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AdminBackupResponse {
    /// The node whose disk the file is on.
    pub node_id: MetaNodeId,
    pub path: String,
    /// The last log entry in the state, and its term.
    pub last_index: u64,
    pub last_term: u64,
    pub feature_level: u32,
    pub ranges: u32,
    /// Size and BLAKE3 of the whole file.
    pub bytes: u64,
    pub blake3: [u8; 32],
    /// By the clock of the node.
    pub taken_at_ms: i64,
    /// What the directory holds now, and how many it may hold.
    pub held: u32,
    pub unfinished: u32,
    pub max_files: u32,
}

impl AdminBackupResponse {
    pub fn encode(&self) -> Result<Vec<u8>, CodecError> {
        let mut out = Vec::with_capacity(96 + self.path.len());
        put_u64(&mut out, self.node_id.0);
        put_bounded_str(&mut out, &self.path, MAX_BACKUP_PATH_BYTES, "backup path")?;
        put_u64(&mut out, self.last_index);
        put_u64(&mut out, self.last_term);
        put_u32(&mut out, self.feature_level);
        put_u32(&mut out, self.ranges);
        put_u64(&mut out, self.bytes);
        put_bytes32(&mut out, &self.blake3);
        put_i64(&mut out, self.taken_at_ms);
        put_u32(&mut out, self.held);
        put_u32(&mut out, self.unfinished);
        put_u32(&mut out, self.max_files);
        Ok(out)
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, CodecError> {
        let mut reader = Reader::new(bytes);
        let response = Self {
            node_id: MetaNodeId(reader.u64("backup node id")?),
            path: reader.bounded_str(MAX_BACKUP_PATH_BYTES, "backup path")?,
            last_index: reader.u64("backup last index")?,
            last_term: reader.u64("backup last term")?,
            feature_level: reader.u32("backup feature level")?,
            ranges: reader.u32("backup ranges")?,
            bytes: reader.u64("backup bytes")?,
            blake3: reader.bytes32("backup digest")?,
            taken_at_ms: reader.i64("backup time")?,
            held: reader.u32("backups held")?,
            unfinished: reader.u32("unfinished backups")?,
            max_files: reader.u32("backup limit")?,
        };
        reader.finish()?;
        Ok(response)
    }
}

/// Which segment to read the placement for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AdminReadSegmentPlacementRequest {
    pub topic_uuid: Uuid,
    pub range_uuid: Uuid,
    pub segment_uuid: Uuid,
    /// Ask what the deterministic placement WOULD be at this factor. Zero
    /// means "do not compute one".
    ///
    /// Necessary because `CommitSegmentPlacement` compares a proposal
    /// positionally against `select_replicas` over the currently Active nodes,
    /// and an operator can see neither the candidate set nor the algorithm. A
    /// FIRST placement was therefore uncomputable from outside: there was no
    /// prior placement to read, and the only route to the right list was to
    /// guess an order and resubmit until one was accepted.
    pub for_replication_factor: u8,
}

impl AdminReadSegmentPlacementRequest {
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        put_uuid(&mut out, self.topic_uuid);
        put_uuid(&mut out, self.range_uuid);
        put_uuid(&mut out, self.segment_uuid);
        put_u8(&mut out, self.for_replication_factor);
        out
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, CodecError> {
        let mut reader = Reader::new(bytes);
        let request = Self {
            topic_uuid: reader.uuid("topic uuid")?,
            range_uuid: reader.uuid("range uuid")?,
            segment_uuid: reader.uuid("segment uuid")?,
            for_replication_factor: reader.u8("for replication factor")?,
        };
        reader.finish()?;
        Ok(request)
    }
}

/// An open rebalance move, if one is in flight.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AdminRebalanceIntentView {
    pub from_node_uuid: Uuid,
    pub to_node_uuid: Uuid,
    pub placement_generation_at_proposal: u64,
}

/// A segment's placement plus the tokens needed to act on it.
///
/// Carries the generation because every command in the replacement flow is a
/// compare-and-swap against it, and the replica list IN PLACEMENT ORDER
/// because `CommitSegmentPlacement` compares proposals positionally. Reading
/// either without the other leaves the caller guessing at half the input,
/// which is the situation this read exists to remove.
///
/// The open intent is here for the same reason. It is not decoration: while
/// one stands, the segment refuses placement updates, further proposals and
/// retention planning, so an operator who cannot see it has no way to tell a
/// stale generation from a blocked segment — the two produce similar-looking
/// rejections and want opposite responses.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AdminReadSegmentPlacementResponse {
    /// False when no placement has been committed for this segment. Distinct
    /// from a placement that exists with an empty replica list, which would be
    /// a placement somebody committed and then emptied.
    pub found: bool,
    pub generation: u64,
    /// The durability TARGET, never inferred from the list length: the list
    /// runs at RF + 1 while a rebalance is in flight and below it after a
    /// plain retirement.
    pub declared_replication_factor: u8,
    /// In placement order. `CommitSegmentPlacement` compares positionally, so
    /// the order is part of the value rather than a presentation detail.
    pub replica_nodes: Vec<Uuid>,
    pub rebalance_intent: Option<AdminRebalanceIntentView>,
    /// The segment record. `None` when no segment by that id exists, which is
    /// a different answer from a segment with no placement.
    pub segment: Option<AdminSegmentView>,
    /// What the deterministic placement would be at the requested factor, or
    /// why it cannot be computed.
    ///
    /// `None` when the request did not ask. `Err` carries the algorithm's own
    /// refusal — most often too few distinct failure domains, which is the
    /// answer an operator most needs, because the remedy is
    /// `set-node-placement-attrs` on nodes that currently have no domain and
    /// nothing else in the flow would have said so.
    pub proposal: Option<Result<Vec<Uuid>, String>>,
    /// The applied index the read was fenced at, so a caller can tell an
    /// answer from a newer state machine apart from a replayed older one.
    pub read_at_applied_index: u64,
}

impl AdminReadSegmentPlacementResponse {
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        put_u8(&mut out, u8::from(self.found));
        put_u64(&mut out, self.generation);
        put_u8(&mut out, self.declared_replication_factor);
        put_u32(&mut out, self.replica_nodes.len() as u32);
        for node in &self.replica_nodes {
            put_uuid(&mut out, *node);
        }
        match &self.rebalance_intent {
            None => put_u8(&mut out, 0),
            Some(intent) => {
                put_u8(&mut out, 1);
                put_uuid(&mut out, intent.from_node_uuid);
                put_uuid(&mut out, intent.to_node_uuid);
                put_u64(&mut out, intent.placement_generation_at_proposal);
            }
        }
        match &self.segment {
            None => put_u8(&mut out, 0),
            Some(segment) => {
                put_u8(&mut out, 1);
                put_u64(&mut out, segment.segment_generation);
                put_u64(&mut out, segment.base_offset);
                put_u64(&mut out, segment.next_offset);
                put_bytes32(&mut out, &segment.content_root);
                put_u8(&mut out, segment.state_tag);
                put_u64(&mut out, segment.sealed_by_epoch);
            }
        }
        match &self.proposal {
            None => put_u8(&mut out, 0),
            Some(Ok(nodes)) => {
                put_u8(&mut out, 1);
                put_u32(&mut out, nodes.len() as u32);
                for node in nodes {
                    put_uuid(&mut out, *node);
                }
            }
            Some(Err(reason)) => {
                put_u8(&mut out, 2);
                // TRUNCATED rather than refused. `encode` has no error channel,
                // and this string is diagnostic prose from the placement
                // algorithm — a reason clipped at 512 bytes still tells the
                // operator which remedy they need, while a failure to encode
                // would replace a usable answer with none at all. Cut on a char
                // boundary so the result stays valid UTF-8.
                let mut clipped = reason.as_str();
                while clipped.len() > MAX_PROPOSAL_REASON {
                    clipped = &clipped[..clipped
                        .char_indices()
                        .take_while(|(index, _)| *index < MAX_PROPOSAL_REASON)
                        .last()
                        .map_or(0, |(index, _)| index)];
                }
                let _ = put_bounded_str(
                    &mut out,
                    clipped,
                    MAX_PROPOSAL_REASON,
                    "placement proposal refusal",
                );
            }
        }
        put_u64(&mut out, self.read_at_applied_index);
        out
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, CodecError> {
        let mut reader = Reader::new(bytes);
        let found = reader.flag("found")?;
        let generation = reader.u64("placement generation")?;
        let declared_replication_factor = reader.u8("declared replication factor")?;
        let count = reader.u32("replica count")?;
        // CHECKED BEFORE THE LOOP, not inside it. Rejecting only after the
        // first 1024 UUIDs have been read makes the bound a limit on what is
        // decoded rather than on what may be CLAIMED — a peer sending an
        // absurd count with no body still gets the decoder to allocate and
        // work through it, and the refusal it eventually earns is "truncated",
        // which describes the symptom rather than the lie.
        if count > MAX_REPLICA_NODES {
            return Err(CodecError::BoundExceeded {
                what: "replica node list",
                actual: count as usize,
                maximum: MAX_REPLICA_NODES as usize,
            });
        }
        let mut replica_nodes = Vec::with_capacity(count as usize);
        for _ in 0..count {
            replica_nodes.push(reader.uuid("replica node uuid")?);
        }
        let rebalance_intent = match reader.u8("rebalance intent presence")? {
            0 => None,
            1 => Some(AdminRebalanceIntentView {
                from_node_uuid: reader.uuid("rebalance from uuid")?,
                to_node_uuid: reader.uuid("rebalance to uuid")?,
                placement_generation_at_proposal: reader.u64("rebalance placement generation")?,
            }),
            other => {
                return Err(CodecError::UnknownTag {
                    what: "rebalance intent presence",
                    tag: u32::from(other),
                })
            }
        };
        let segment = match reader.u8("segment presence")? {
            0 => None,
            1 => Some(AdminSegmentView {
                segment_generation: reader.u64("segment generation")?,
                base_offset: reader.u64("segment base offset")?,
                next_offset: reader.u64("segment next offset")?,
                content_root: reader.bytes32("segment content root")?,
                state_tag: reader.u8("segment state tag")?,
                sealed_by_epoch: reader.u64("segment sealed by epoch")?,
            }),
            other => {
                return Err(CodecError::UnknownTag {
                    what: "segment presence",
                    tag: u32::from(other),
                })
            }
        };
        let proposal = match reader.u8("proposal presence")? {
            0 => None,
            1 => {
                let count = reader.u32("proposed replica count")?;
                if count > MAX_REPLICA_NODES {
                    return Err(CodecError::BoundExceeded {
                        what: "proposed replica node list",
                        actual: count as usize,
                        maximum: MAX_REPLICA_NODES as usize,
                    });
                }
                let mut nodes = Vec::with_capacity(count as usize);
                for _ in 0..count {
                    nodes.push(reader.uuid("proposed replica node uuid")?);
                }
                Some(Ok(nodes))
            }
            2 => Some(Err(
                reader.bounded_str(MAX_PROPOSAL_REASON, "placement proposal refusal")?
            )),
            other => {
                return Err(CodecError::UnknownTag {
                    what: "proposal presence",
                    tag: u32::from(other),
                })
            }
        };
        let read_at_applied_index = reader.u64("read at applied index")?;
        reader.finish()?;
        Ok(Self {
            found,
            generation,
            declared_replication_factor,
            replica_nodes,
            rebalance_intent,
            segment,
            proposal,
            read_at_applied_index,
        })
    }
}

/// A ceiling on the replica list a peer may claim to be sending.
///
/// Not a policy limit on replication factor — it is far above any real one.
/// It exists so `decode` cannot be told to reserve an enormous vector before
/// it has read anything that would justify the size.
const MAX_REPLICA_NODES: u32 = 1024;

/// A ceiling on the placement algorithm's refusal text.
///
/// Generous for a sentence naming failure domains, and small enough that a
/// peer cannot make a reader hold an unbounded string.
const MAX_PROPOSAL_REASON: usize = 512;

/// Which range to read the lease for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AdminReadRangeLeaseRequest {
    pub topic_uuid: Uuid,
    pub range_uuid: Uuid,
}

impl AdminReadRangeLeaseRequest {
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        put_uuid(&mut out, self.topic_uuid);
        put_uuid(&mut out, self.range_uuid);
        out
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, CodecError> {
        let mut reader = Reader::new(bytes);
        let request = Self {
            topic_uuid: reader.uuid("topic uuid")?,
            range_uuid: reader.uuid("range uuid")?,
        };
        reader.finish()?;
        Ok(request)
    }
}

/// The lease a range currently holds, as of a linearizable read.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AdminLeaseView {
    pub holder_node_uuid: Uuid,
    pub fencing_epoch: u64,
    /// `None` for an administrative grant, which never expires.
    pub expires_at_ms: Option<i64>,
}

/// A range's lease state plus the CAS token needed to act on it.
///
/// `range_generation` is carried because acquisition is a compare-and-swap
/// against it: reading the lease without the token it must be paired with
/// would leave a candidate guessing, which is the situation this read exists
/// to remove.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AdminReadRangeLeaseResponse {
    /// False when the range does not exist. Distinct from "exists with no
    /// lease", which is a range nobody currently leads.
    pub found: bool,
    pub range_generation: u64,
    /// Highest epoch ever minted for the range; never rewinds, even on
    /// release.
    pub fencing_epoch: u64,
    pub lease: Option<AdminLeaseView>,
    /// The applied index the read was fenced at, so a caller can tell an
    /// answer from a newer state machine apart from a replayed older one.
    pub read_at_applied_index: u64,
}

impl AdminReadRangeLeaseResponse {
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        put_u8(&mut out, u8::from(self.found));
        put_u64(&mut out, self.range_generation);
        put_u64(&mut out, self.fencing_epoch);
        match &self.lease {
            None => put_u8(&mut out, 0),
            Some(lease) => {
                // Presence 1 = no deadline, 2 = deadline, mirroring the
                // durable encoding in `MetaValue::Range` so the two cannot
                // drift apart in meaning.
                match lease.expires_at_ms {
                    None => put_u8(&mut out, 1),
                    Some(_) => put_u8(&mut out, 2),
                }
                put_uuid(&mut out, lease.holder_node_uuid);
                put_u64(&mut out, lease.fencing_epoch);
                if let Some(expires_at_ms) = lease.expires_at_ms {
                    put_i64(&mut out, expires_at_ms);
                }
            }
        }
        put_u64(&mut out, self.read_at_applied_index);
        out
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, CodecError> {
        let mut reader = Reader::new(bytes);
        let found = reader.flag("found")?;
        let range_generation = reader.u64("range generation")?;
        let fencing_epoch = reader.u64("fencing epoch")?;
        let lease = match reader.u8("lease presence")? {
            0 => None,
            presence @ (1 | 2) => Some(AdminLeaseView {
                holder_node_uuid: reader.uuid("lease holder uuid")?,
                fencing_epoch: reader.u64("lease fencing epoch")?,
                expires_at_ms: match presence {
                    2 => Some(reader.i64("lease expiry ms")?),
                    _ => None,
                },
            }),
            other => {
                return Err(CodecError::UnknownTag {
                    what: "lease presence",
                    tag: u32::from(other),
                })
            }
        };
        let read_at_applied_index = reader.u64("read at applied index")?;
        reader.finish()?;
        Ok(Self {
            found,
            range_generation,
            fencing_epoch,
            lease,
            read_at_applied_index,
        })
    }
}

fn put_node_id_list(out: &mut Vec<u8>, ids: &[u64], what: &'static str) -> Result<(), CodecError> {
    if ids.len() > MAX_ADMIN_MEMBERSHIP_NODES {
        return Err(CodecError::BoundExceeded {
            what,
            actual: ids.len(),
            maximum: MAX_ADMIN_MEMBERSHIP_NODES,
        });
    }
    put_u32(out, ids.len() as u32);
    for id in ids {
        put_u64(out, *id);
    }
    Ok(())
}

fn take_node_id_list(reader: &mut Reader<'_>, what: &'static str) -> Result<Vec<u64>, CodecError> {
    let len = reader.u32(what)? as usize;
    if len > MAX_ADMIN_MEMBERSHIP_NODES {
        return Err(CodecError::BoundExceeded {
            what,
            actual: len,
            maximum: MAX_ADMIN_MEMBERSHIP_NODES,
        });
    }
    let mut ids = Vec::with_capacity(len);
    for _ in 0..len {
        ids.push(reader.u64(what)?);
    }
    Ok(ids)
}

/// Bootstrap a fresh Raft group with these voter ids (one-shot; the target
/// node must have an empty log). #215 live-cluster surface.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AdminInitRequest {
    pub members: Vec<u64>,
}

impl AdminInitRequest {
    pub fn encode(&self) -> Result<Vec<u8>, CodecError> {
        let mut out = Vec::new();
        put_node_id_list(&mut out, &self.members, "init members")?;
        Ok(out)
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, CodecError> {
        let mut reader = Reader::new(bytes);
        let members = take_node_id_list(&mut reader, "init members")?;
        reader.finish()?;
        Ok(Self { members })
    }
}

/// Add a learner that starts replicating the log without joining quorum.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AdminAddLearnerRequest {
    pub node_id: u64,
}

impl AdminAddLearnerRequest {
    pub fn encode(&self) -> Result<Vec<u8>, CodecError> {
        let mut out = Vec::new();
        put_u64(&mut out, self.node_id);
        Ok(out)
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, CodecError> {
        let mut reader = Reader::new(bytes);
        let node_id = reader.u64("learner id")?;
        reader.finish()?;
        Ok(Self { node_id })
    }
}

/// Replace the voter set through a joint-consensus transition. Removed
/// voters can no longer form a quorum or accept leadership proposals.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AdminChangeMembershipRequest {
    pub voters: Vec<u64>,
    /// Keep removed voters as learners instead of dropping them entirely.
    pub retain_removed_as_learners: bool,
}

impl AdminChangeMembershipRequest {
    pub fn encode(&self) -> Result<Vec<u8>, CodecError> {
        let mut out = Vec::new();
        put_node_id_list(&mut out, &self.voters, "membership voters")?;
        put_u8(&mut out, u8::from(self.retain_removed_as_learners));
        Ok(out)
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, CodecError> {
        let mut reader = Reader::new(bytes);
        let voters = take_node_id_list(&mut reader, "membership voters")?;
        let retain = match reader.u8("retain flag")? {
            0 => false,
            1 => true,
            _ => {
                return Err(CodecError::InvalidValue {
                    what: "retain flag",
                    reason: "expected 0 or 1",
                })
            }
        };
        reader.finish()?;
        Ok(Self {
            voters,
            retain_removed_as_learners: retain,
        })
    }
}

/// One bootstrap or membership operation, as kind 33 carries it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AdminClusterChange {
    /// Tag 1: kind 15's payload.
    Init(AdminInitRequest),
    /// Tag 2: kind 16's payload.
    AddLearner(AdminAddLearnerRequest),
    /// Tag 3: kind 17's payload.
    ChangeMembership(AdminChangeMembershipRequest),
}

const CLUSTER_CHANGE_INIT: u8 = 1;
const CLUSTER_CHANGE_ADD_LEARNER: u8 = 2;
const CLUSTER_CHANGE_MEMBERSHIP: u8 = 3;

/// A bootstrap or membership request with the client's request id (#706,
/// kind 33): `uuid request_id | u8 operation | the operation's kind-15, -16
/// or -17 payload`. The operation set is closed: an unknown tag is a newer
/// client's operation and is refused as such, and a nil request id, which
/// would join nothing, is refused too.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AdminClusterChangeRequest {
    pub request_id: Uuid,
    pub change: AdminClusterChange,
}

impl AdminClusterChangeRequest {
    pub fn encode(&self) -> Result<Vec<u8>, CodecError> {
        if self.request_id.is_nil() {
            return Err(CodecError::InvalidValue {
                what: "cluster change request id",
                reason: "must not be nil",
            });
        }
        let mut out = Vec::new();
        put_uuid(&mut out, self.request_id);
        let (tag, body) = match &self.change {
            AdminClusterChange::Init(request) => (CLUSTER_CHANGE_INIT, request.encode()?),
            AdminClusterChange::AddLearner(request) => {
                (CLUSTER_CHANGE_ADD_LEARNER, request.encode()?)
            }
            AdminClusterChange::ChangeMembership(request) => {
                (CLUSTER_CHANGE_MEMBERSHIP, request.encode()?)
            }
        };
        put_u8(&mut out, tag);
        out.extend_from_slice(&body);
        Ok(out)
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, CodecError> {
        let mut reader = Reader::new(bytes);
        let request_id = reader.uuid("cluster change request id")?;
        if request_id.is_nil() {
            return Err(CodecError::InvalidValue {
                what: "cluster change request id",
                reason: "must not be nil",
            });
        }
        let tag = reader.u8("cluster change operation")?;
        let body = reader.take(reader.remaining(), "cluster change body")?;
        reader.finish()?;
        let change = match tag {
            CLUSTER_CHANGE_INIT => AdminClusterChange::Init(AdminInitRequest::decode(body)?),
            CLUSTER_CHANGE_ADD_LEARNER => {
                AdminClusterChange::AddLearner(AdminAddLearnerRequest::decode(body)?)
            }
            CLUSTER_CHANGE_MEMBERSHIP => {
                AdminClusterChange::ChangeMembership(AdminChangeMembershipRequest::decode(body)?)
            }
            other => {
                return Err(CodecError::UnknownTag {
                    what: "cluster change operation",
                    tag: u32::from(other),
                })
            }
        };
        Ok(Self { request_id, change })
    }
}

/// Shared success reply for init/add-learner/change-membership: the
/// membership as the proposing node now sees it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AdminMembershipResponse {
    pub membership: MetaMembership,
}

impl AdminMembershipResponse {
    pub fn encode(&self) -> Result<Vec<u8>, CodecError> {
        let mut out = Vec::new();
        let membership = self.membership.encode()?;
        put_u32(&mut out, membership.len() as u32);
        out.extend_from_slice(&membership);
        Ok(out)
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, CodecError> {
        let mut reader = Reader::new(bytes);
        let membership_len = reader.u32("membership len")? as usize;
        let membership = MetaMembership::decode(reader.take(membership_len, "membership")?)?;
        reader.finish()?;
        Ok(Self { membership })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AdminProposeRequest {
    pub command: MetadataCommand,
}

impl AdminProposeRequest {
    pub fn encode(&self) -> Result<Vec<u8>, CodecError> {
        self.command.encode()
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, CodecError> {
        Ok(Self {
            command: MetadataCommand::decode(bytes)?,
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AdminProposeResponse {
    pub log_id: WireLogId,
    pub response: MetadataResponse,
}

impl AdminProposeResponse {
    pub fn encode(&self) -> Result<Vec<u8>, CodecError> {
        let mut out = Vec::new();
        put_u64(&mut out, self.log_id.term);
        put_u64(&mut out, self.log_id.index);
        let response = self.response.encode()?;
        put_u32(&mut out, response.len() as u32);
        out.extend_from_slice(&response);
        Ok(out)
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, CodecError> {
        let mut reader = Reader::new(bytes);
        let log_id = WireLogId {
            term: reader.u64("commit term")?,
            index: reader.u64("commit index")?,
        };
        let response_len = reader.u32("response len")? as usize;
        let response = MetadataResponse::decode(reader.take(response_len, "response")?)?;
        reader.finish()?;
        Ok(Self { log_id, response })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AdminError {
    pub message: String,
    /// Set when the refusal was "you asked the wrong node": the metadata node
    /// the caller should ask instead, or `None` when even the answering node
    /// does not know who leads.
    ///
    /// A MACHINE-READABLE redirect. The message has always said as much in
    /// prose, and prose is not something a client can act on without matching
    /// English against a consensus-engine version it does not control — so nothing
    /// did, and every request from a node that was not co-located with the
    /// Raft leader failed permanently (#292).
    ///
    /// An id rather than an address, because an id is all Raft has: this type
    /// config uses `EmptyNode`, so no peer address exists to send. The caller
    /// resolves it against the peer list it was configured with.
    pub not_leader: Option<NotLeaderHint>,
}

/// Who to ask instead, when a node refuses because it does not lead.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct NotLeaderHint {
    /// `None` means the answering node has no leader either — a genuine
    /// election gap, which a caller should retry rather than redirect.
    pub leader: Option<MetaNodeId>,
}

impl AdminError {
    pub fn encode(&self) -> Result<Vec<u8>, CodecError> {
        let mut out = Vec::new();
        put_bounded_str(
            &mut out,
            &self.message,
            MAX_ERROR_DETAIL_BYTES,
            "admin error",
        )?;
        // NOTHING APPENDED when there is no redirect, which keeps the common
        // case byte-identical to the pre-#292 encoding.
        //
        // This is not tidiness, it is version skew. An older decoder ends with
        // `finish()`, which rejects trailing bytes — so unconditionally
        // appending a tag would make an old client fail to read EVERY admin
        // error, not just a redirect. It would lose the message at exactly the
        // moment the message is the only thing it has. Emitting the extension
        // only when there is something to say means an old client keeps working
        // for every ordinary error, and the one frame it cannot read is the one
        // it could never have acted on anyway.
        //
        // Two tags rather than one, so "a redirect to a known node" and "a
        // redirect with no leader yet" stay distinct. Collapsing them would make
        // an election gap look like a routing decision, and a client would chase
        // a leader that does not exist.
        match self.not_leader {
            None => {}
            Some(NotLeaderHint { leader: None }) => out.push(1),
            Some(NotLeaderHint { leader: Some(id) }) => {
                out.push(2);
                out.extend_from_slice(&id.0.to_be_bytes());
            }
        }
        Ok(out)
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, CodecError> {
        let mut reader = Reader::new(bytes);
        let message = reader.bounded_str(MAX_ERROR_DETAIL_BYTES, "admin error")?;
        // TOLERANT of the older encoding, which had no redirect at all. A
        // frame that stops here is a pre-#292 peer, and "it did not tell us"
        // is exactly `None` — the same thing that field means for any error
        // that is not a redirect. Refusing it instead would turn a version skew
        // into an unreadable error, which is the worst moment to lose the
        // message.
        let not_leader = if reader.remaining() == 0 {
            None
        } else {
            match reader.u8("admin error redirect tag")? {
                // 0 was emitted by an earlier revision of this branch to mean
                // "not a redirect". Nothing writes it now — absence carries that
                // meaning — but it decodes, so a peer built from that revision
                // stays readable.
                0 => None,
                1 => Some(NotLeaderHint { leader: None }),
                2 => Some(NotLeaderHint {
                    leader: Some(MetaNodeId(reader.u64("admin error leader id")?)),
                }),
                other => {
                    return Err(CodecError::UnknownTag {
                        what: "admin error redirect",
                        tag: u32::from(other),
                    })
                }
            }
        };
        reader.finish()?;
        Ok(Self {
            message,
            not_leader,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// #706: the member version exchange, derived by hand from the layout -
    /// request `u64 from`; response `u64 node_id | u16 len + release | u32
    /// level` - so a change to either shape fails here before an older
    /// leader meets it.
    #[test]
    fn the_member_version_exchange_matches_its_golden_bytes() {
        let request = PeerVersionRequest {
            from: MetaNodeId(1),
        };
        assert_eq!(request.encode(), [0, 0, 0, 0, 0, 0, 0, 1]);
        assert_eq!(
            PeerVersionRequest::decode(&request.encode()).unwrap(),
            request
        );

        let response = PeerVersionResponse {
            node_id: MetaNodeId(3),
            release: "0.10.0".to_owned(),
            supported_feature_level: 9,
        };
        let golden: Vec<u8> = [
            &[0, 0, 0, 0, 0, 0, 0, 3][..],
            &[0, 6],
            b"0.10.0",
            &[0, 0, 0, 9],
        ]
        .concat();
        assert_eq!(response.encode().unwrap(), golden);
        assert_eq!(PeerVersionResponse::decode(&golden).unwrap(), response);
        assert_eq!((KIND_PEER_VERSION_REQ, KIND_PEER_VERSION_RESP), (7, 8));
    }

    /// #706: kind 33, derived by hand from the layout - `uuid request_id |
    /// u8 operation | the kind-15, -16 or -17 payload` - so a change to it
    /// fails here before an older client or server meets it.
    #[test]
    fn the_cluster_change_request_matches_its_golden_bytes() {
        let request_id = Uuid::from_u128(0x0011_2233_4455_6677_8899_aabb_ccdd_eeff);
        let id: &[u8] = &[
            0x00, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd,
            0xee, 0xff,
        ];
        let cases = [
            (
                AdminClusterChange::Init(AdminInitRequest {
                    members: vec![1, 2, 3],
                }),
                [
                    id,
                    &[1],
                    &[0, 0, 0, 3],
                    &[0, 0, 0, 0, 0, 0, 0, 1],
                    &[0, 0, 0, 0, 0, 0, 0, 2],
                    &[0, 0, 0, 0, 0, 0, 0, 3],
                ]
                .concat(),
            ),
            (
                AdminClusterChange::AddLearner(AdminAddLearnerRequest { node_id: 4 }),
                [id, &[2], &[0, 0, 0, 0, 0, 0, 0, 4]].concat(),
            ),
            (
                AdminClusterChange::ChangeMembership(AdminChangeMembershipRequest {
                    voters: vec![1, 4],
                    retain_removed_as_learners: true,
                }),
                [
                    id,
                    &[3],
                    &[0, 0, 0, 2],
                    &[0, 0, 0, 0, 0, 0, 0, 1],
                    &[0, 0, 0, 0, 0, 0, 0, 4],
                    &[1],
                ]
                .concat(),
            ),
        ];
        for (change, golden) in cases {
            let request = AdminClusterChangeRequest { request_id, change };
            assert_eq!(request.encode().unwrap(), golden, "{request:?}");
            assert_eq!(AdminClusterChangeRequest::decode(&golden).unwrap(), request);
        }
        assert_eq!(KIND_ADMIN_CLUSTER_CHANGE_REQ, 33);
    }

    /// #706: an unknown operation is a newer client's and is refused as
    /// such; a nil request id, more than 64 voters, a short body and a
    /// trailing byte are refused; nothing is guessed.
    #[test]
    fn the_cluster_change_request_refuses_what_its_layout_forbids() {
        let request_id = Uuid::from_u128(7);
        let learner = AdminClusterChangeRequest {
            request_id,
            change: AdminClusterChange::AddLearner(AdminAddLearnerRequest { node_id: 4 }),
        }
        .encode()
        .unwrap();

        let mut newer = learner.clone();
        newer[16] = 4;
        assert_eq!(
            AdminClusterChangeRequest::decode(&newer).unwrap_err(),
            CodecError::UnknownTag {
                what: "cluster change operation",
                tag: 4
            }
        );

        let mut nil = learner.clone();
        nil[..16].fill(0);
        assert!(matches!(
            AdminClusterChangeRequest::decode(&nil),
            Err(CodecError::InvalidValue { .. })
        ));
        assert!(matches!(
            AdminClusterChangeRequest {
                request_id: Uuid::nil(),
                change: AdminClusterChange::AddLearner(AdminAddLearnerRequest { node_id: 4 }),
            }
            .encode(),
            Err(CodecError::InvalidValue { .. })
        ));

        let mut trailing = learner.clone();
        trailing.push(0);
        assert_eq!(
            AdminClusterChangeRequest::decode(&trailing).unwrap_err(),
            CodecError::Trailing(1)
        );
        assert!(matches!(
            AdminClusterChangeRequest::decode(&learner[..learner.len() - 1]),
            Err(CodecError::Truncated(_))
        ));
        assert!(matches!(
            AdminClusterChangeRequest::decode(&learner[..10]),
            Err(CodecError::Truncated(_))
        ));

        let too_many = AdminClusterChangeRequest {
            request_id,
            change: AdminClusterChange::ChangeMembership(AdminChangeMembershipRequest {
                voters: (1..=65).collect(),
                retain_removed_as_learners: false,
            }),
        };
        assert!(matches!(
            too_many.encode(),
            Err(CodecError::BoundExceeded { maximum: 64, .. })
        ));
        let mut forged = learner[..16].to_vec();
        forged.push(3);
        forged.extend_from_slice(&65u32.to_be_bytes());
        assert!(matches!(
            AdminClusterChangeRequest::decode(&forged),
            Err(CodecError::BoundExceeded { maximum: 64, .. })
        ));
    }

    /// Every length is bounded before it is trusted, trailing bytes are
    /// refused, and an empty release is neither sent nor accepted.
    #[test]
    fn the_member_version_exchange_refuses_malformed_frames() {
        let mut trailing = PeerVersionRequest {
            from: MetaNodeId(1),
        }
        .encode();
        trailing.push(0);
        assert!(matches!(
            PeerVersionRequest::decode(&trailing),
            Err(CodecError::Trailing(1))
        ));
        assert!(matches!(
            PeerVersionRequest::decode(&[0; 7]),
            Err(CodecError::Truncated(_))
        ));

        let over = "9".repeat(crate::command::MAX_RELEASE_BYTES + 1);
        let refused = PeerVersionResponse {
            node_id: MetaNodeId(1),
            release: over.clone(),
            supported_feature_level: 9,
        }
        .encode();
        assert!(matches!(refused, Err(CodecError::BoundExceeded { .. })));
        let mut forged = vec![0, 0, 0, 0, 0, 0, 0, 1];
        put_u16(&mut forged, over.len() as u16);
        forged.extend_from_slice(over.as_bytes());
        put_u32(&mut forged, 9);
        assert!(matches!(
            PeerVersionResponse::decode(&forged),
            Err(CodecError::BoundExceeded { .. })
        ));

        let empty = PeerVersionResponse {
            node_id: MetaNodeId(1),
            release: String::new(),
            supported_feature_level: 9,
        };
        assert!(empty.encode().is_err());
        let mut forged = vec![0, 0, 0, 0, 0, 0, 0, 1, 0, 0];
        put_u32(&mut forged, 9);
        assert!(PeerVersionResponse::decode(&forged).is_err());

        let mut trailing = PeerVersionResponse {
            node_id: MetaNodeId(1),
            release: "0.10.0".to_owned(),
            supported_feature_level: 9,
        }
        .encode()
        .unwrap();
        trailing.push(0);
        assert!(matches!(
            PeerVersionResponse::decode(&trailing),
            Err(CodecError::Trailing(1))
        ));
    }

    /// The redirect round-trips in all three of its states, and an OLD frame
    /// still decodes.
    ///
    /// Old frames matter because the field is additive: a pre-#292 peer sends
    /// a message and nothing else, and refusing that would turn a version skew
    /// into an unreadable error — at the exact moment the message is what you
    /// need. "It did not tell us" is `None`, the same as any non-redirect.
    #[test]
    fn admin_error_round_trips_its_redirect_and_still_reads_the_older_encoding() {
        for not_leader in [
            None,
            Some(NotLeaderHint { leader: None }),
            Some(NotLeaderHint {
                leader: Some(MetaNodeId(7)),
            }),
        ] {
            let error = AdminError {
                message: "nope".to_owned(),
                not_leader,
            };
            let decoded = AdminError::decode(&error.encode().unwrap()).unwrap();
            assert_eq!(decoded, error);
        }

        // BYTE-IDENTICAL to the pre-#292 encoding when there is no redirect,
        // which is what keeps an older peer able to read ordinary errors. If
        // this ever regresses, every old client loses every error message.
        let mut legacy_shape = Vec::new();
        put_bounded_str(
            &mut legacy_shape,
            "nope",
            MAX_ERROR_DETAIL_BYTES,
            "admin error",
        )
        .unwrap();
        assert_eq!(
            AdminError {
                message: "nope".to_owned(),
                not_leader: None,
            }
            .encode()
            .unwrap(),
            legacy_shape,
            "a non-redirect error must encode exactly as it did before the \
             redirect field existed, or an older decoder rejects it as trailing \
             bytes and loses the message"
        );

        // The pre-#292 encoding: a bounded string and nothing after it.
        let mut legacy = Vec::new();
        put_bounded_str(
            &mut legacy,
            "older peer",
            MAX_ERROR_DETAIL_BYTES,
            "admin error",
        )
        .unwrap();
        let decoded = AdminError::decode(&legacy).expect("an older frame must still decode");
        assert_eq!(decoded.message, "older peer");
        assert_eq!(
            decoded.not_leader, None,
            "an older peer told us nothing about leadership, which is not the \
             same as telling us it leads"
        );

        // And an unknown tag is still refused rather than guessed at.
        let mut bogus = Vec::new();
        put_bounded_str(&mut bogus, "x", MAX_ERROR_DETAIL_BYTES, "admin error").unwrap();
        bogus.push(9);
        assert!(AdminError::decode(&bogus).is_err());
    }

    use crate::command::{CommandEnvelope, NodeState};
    use uuid::Uuid;

    fn unhex(text: &str) -> Vec<u8> {
        let digits: Vec<u8> = text.bytes().filter(|b| !b.is_ascii_whitespace()).collect();
        digits
            .chunks(2)
            .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
            .collect()
    }

    fn tail_record() -> crate::state::AuditEntryRecord {
        crate::state::AuditEntryRecord {
            request_id: Uuid::from_u128(0x0011_2233_4455_6677_8899_aabb_ccdd_eeff),
            issued_at_ms: 0x0102_0304_0506_0708,
            attribution: crate::command::Attribution {
                actor: crate::command::CommandActor::Named("ops".to_owned()),
                peer: Some("192.0.2.1".parse().unwrap()),
                vouched_by: 1,
                recorded_at_ms: 0x0a0b_0c0d_0e0f_1011,
            },
            subject: crate::state::AuditSubject::Command { kind: 36 },
            subject_digest: [0x5a; 32],
            outcome: crate::state::AttributedOutcome::Applied,
        }
    }

    /// The tail entry `tail_record` encodes to, derived by hand from the
    /// snapshot's layout for value tag 26 (without the tag).
    const TAIL_ENTRY_HEX: &str = "
        00112233445566778899aabbccddeeff  0102030405060708
        01 0003 6f7073  04 c0000201  0000000000000001  0a0b0c0d0e0f1011
        01 0024  5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a  01";

    /// #706: the audit-tail read, derived by hand from its layout - request
    /// `u64 after_index | u32 limit`; response `u32 level | u64 served_by |
    /// u32 held | u8 flag + u64 oldest | u8 truncated | u64 read-at | u16
    /// count`, then per entry `u64 index | u16 len | the snapshot's bytes of
    /// the entry` - so a change to either shape fails here before an older
    /// client meets it.
    #[test]
    fn the_audit_tail_read_matches_its_golden_bytes() {
        let request = AdminReadAuditTailRequest {
            after_index: 0x0102_0304_0506_0708,
            limit: 256,
        };
        assert_eq!(request.encode(), unhex("0102030405060708 00000100"));
        assert_eq!(
            AdminReadAuditTailRequest::decode(&request.encode()).unwrap(),
            request
        );

        let response = AdminReadAuditTailResponse {
            feature_level: 9,
            served_by: 1,
            held: 1,
            oldest_index: Some(5),
            truncated: false,
            read_at_applied_index: 9,
            entries: vec![AdminAuditTailEntry::Known {
                apply_index: 5,
                record: tail_record(),
            }],
        };
        let mut golden = unhex(
            "00000009 0000000000000001 00000001 01 0000000000000005 00 0000000000000009 0001
             0000000000000005 0057",
        );
        golden.extend(unhex(TAIL_ENTRY_HEX));
        assert_eq!(response.encode().unwrap(), golden);
        assert_eq!(
            AdminReadAuditTailResponse::decode(&golden).unwrap(),
            response
        );

        // The entry is the snapshot's record, byte for byte.
        let mut snapshot_entry = Vec::new();
        tail_record().encode_into(&mut snapshot_entry).unwrap();
        assert_eq!(snapshot_entry, unhex(TAIL_ENTRY_HEX));
    }

    fn sample_backup() -> AdminBackupResponse {
        AdminBackupResponse {
            node_id: MetaNodeId(2),
            path: "/b/x.vmsnap".to_owned(),
            last_index: 0x0102,
            last_term: 3,
            feature_level: 11,
            ranges: 5,
            bytes: 0x0304,
            blake3: [0xab; 32],
            taken_at_ms: -2,
            held: 6,
            unfinished: 1,
            max_files: 16,
        }
    }

    /// Both frames byte for byte: a client and a node of different releases
    /// read each other's.
    #[test]
    fn backup_frames_match_their_golden_bytes() {
        let request = AdminBackupRequest {
            request_id: Uuid::from_u128(0x0011_2233_4455_6677_8899_aabb_ccdd_eeff),
        };
        let bytes = unhex("00112233445566778899aabbccddeeff");
        assert_eq!(request.encode(), bytes);
        assert_eq!(AdminBackupRequest::decode(&bytes).unwrap(), request);
        for cut in 0..bytes.len() {
            assert!(AdminBackupRequest::decode(&bytes[..cut]).is_err());
        }
        // A path cannot be smuggled in behind it.
        assert!(AdminBackupRequest::decode(&[&bytes[..], b"/etc"].concat()).is_err());

        let mut bytes = unhex("0000000000000002 000b");
        bytes.extend(b"/b/x.vmsnap");
        bytes.extend(unhex(
            "0000000000000102 0000000000000003 0000000b 00000005 0000000000000304",
        ));
        bytes.extend([0xab; 32]);
        bytes.extend(unhex("fffffffffffffffe 00000006 00000001 00000010"));
        assert_eq!(sample_backup().encode().unwrap(), bytes);
        assert_eq!(
            AdminBackupResponse::decode(&bytes).unwrap(),
            sample_backup()
        );
        for cut in 0..bytes.len() {
            assert!(AdminBackupResponse::decode(&bytes[..cut]).is_err());
        }
        bytes.push(0);
        assert!(AdminBackupResponse::decode(&bytes).is_err());
        let too_long = AdminBackupResponse {
            path: "x".repeat(MAX_BACKUP_PATH_BYTES + 1),
            ..sample_backup()
        };
        assert!(too_long.encode().is_err());
    }

    /// #706: an entry a newer release shaped (here a subject tag this build
    /// does not know) is kept as such, with its index and why, and the
    /// entries around it still read; a malformed entry fails the read.
    #[test]
    fn an_audit_tail_entry_from_a_newer_release_is_kept_and_named() {
        let mut newer = unhex(TAIL_ENTRY_HEX);
        // The subject tag: after uuid 16, i64 8, actor 1+2+3, peer 1+4,
        // vouched_by 8 and recorded-at 8.
        let subject_at = 16 + 8 + 6 + 5 + 8 + 8;
        assert_eq!(newer[subject_at], 1);
        // Tag 2 is a membership intent's from level 10 (#706); 3 is no
        // level's yet.
        newer[subject_at] = 3;
        let mut bytes = unhex(
            "00000009 0000000000000002 00000002 01 0000000000000004 01 000000000000000a 0002",
        );
        bytes.extend(unhex("0000000000000004 0057"));
        bytes.extend(&newer);
        bytes.extend(unhex("0000000000000006 0057"));
        bytes.extend(unhex(TAIL_ENTRY_HEX));
        let response = AdminReadAuditTailResponse::decode(&bytes).unwrap();
        assert!(response.truncated);
        assert_eq!(response.entries.len(), 2);
        match &response.entries[0] {
            AdminAuditTailEntry::Newer {
                apply_index,
                bytes,
                reason,
            } => {
                assert_eq!(*apply_index, 4);
                assert_eq!(bytes, &newer);
                assert_eq!(reason, "unknown attribution subject tag 3");
            }
            other => panic!("read as {other:?}"),
        }
        assert_eq!(
            response.entries[1],
            AdminAuditTailEntry::Known {
                apply_index: 6,
                record: tail_record(),
            }
        );
        // It re-encodes as it came, so a relay keeps the newer bytes.
        assert_eq!(response.encode().unwrap(), bytes);

        // A short or padded entry is malformed, not newer.
        // Built from a known entry (review of #996): one built from `newer`
        // stops on its unknown tag first and is kept as newer.
        let known = unhex(TAIL_ENTRY_HEX);
        let short = known[..known.len() - 1].to_vec();
        let mut padded = known.clone();
        padded.push(0);
        for body in [short, padded] {
            let mut bad = unhex(
                "00000009 0000000000000002 00000001 00 00 000000000000000a 0001 0000000000000004",
            );
            bad.extend((body.len() as u16).to_be_bytes());
            bad.extend(&body);
            assert!(
                AdminReadAuditTailResponse::decode(&bad).is_err(),
                "{} bytes read",
                body.len()
            );
        }
    }

    /// #706, level 10: a tail entry of a membership intent - subject tag 2
    /// with the operation in the kind's place, outcome 3 (recorded) - has
    /// the same length as a command's and reads back; an operation this
    /// build does not know is a later level's, kept as newer, and a pre-10
    /// reader keeps the whole entry as newer by its subject tag (above).
    #[test]
    fn an_audit_tail_entry_of_a_membership_intent_reads_back() {
        let mut record = tail_record();
        record.subject = crate::state::AuditSubject::MembershipIntent { operation: 2 };
        record.outcome = crate::state::AttributedOutcome::Recorded;
        let intent_hex = "
            00112233445566778899aabbccddeeff  0102030405060708
            01 0003 6f7073  04 c0000201  0000000000000001  0a0b0c0d0e0f1011
            02 0002  5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a  03";
        let mut encoded = Vec::new();
        record.encode_into(&mut encoded).unwrap();
        assert_eq!(encoded, unhex(intent_hex));
        assert_eq!(encoded.len(), 0x57);

        let mut bytes = unhex(
            "0000000a 0000000000000001 00000002 01 0000000000000007 00 0000000000000009 0002",
        );
        bytes.extend(unhex("0000000000000007 0057"));
        bytes.extend(&encoded);
        let mut unknown_operation = encoded.clone();
        let operation_at = 16 + 8 + 6 + 5 + 8 + 8 + 1;
        assert_eq!(&unknown_operation[operation_at..operation_at + 2], &[0, 2]);
        unknown_operation[operation_at + 1] = 0xfa;
        bytes.extend(unhex("0000000000000008 0057"));
        bytes.extend(&unknown_operation);
        let response = AdminReadAuditTailResponse::decode(&bytes).unwrap();
        assert_eq!(
            response.entries[0],
            AdminAuditTailEntry::Known {
                apply_index: 7,
                record,
            }
        );
        match &response.entries[1] {
            AdminAuditTailEntry::Newer {
                apply_index,
                reason,
                ..
            } => {
                assert_eq!(*apply_index, 8);
                assert_eq!(reason, "unknown membership operation tag 250");
            }
            other => panic!("read as {other:?}"),
        }
        assert_eq!(response.encode().unwrap(), bytes);
    }

    /// #706: every length and order in the response is checked before it is
    /// trusted: the entry count, each entry's length, ascending indexes, the
    /// flags, and trailing bytes.
    #[test]
    fn an_audit_tail_response_refuses_what_its_bounds_forbid() {
        let header = |count: u16| {
            let mut out = unhex("00000009 0000000000000001 00000000 00 00 0000000000000009");
            out.extend(count.to_be_bytes());
            out
        };
        let entry = |index: u64| {
            let mut out = index.to_be_bytes().to_vec();
            out.extend(0x57u16.to_be_bytes());
            out.extend(unhex(TAIL_ENTRY_HEX));
            out
        };
        // More entries than one read carries, before reading any.
        assert!(matches!(
            AdminReadAuditTailResponse::decode(&header(MAX_AUDIT_TAIL_PER_READ as u16 + 1)),
            Err(CodecError::BoundExceeded { .. })
        ));
        // Indexes out of order, repeated, or 0.
        for indexes in [[6u64, 5], [5, 5], [0, 5]] {
            let mut bytes = header(2);
            for index in indexes {
                bytes.extend(entry(index));
            }
            assert!(
                AdminReadAuditTailResponse::decode(&bytes).is_err(),
                "{indexes:?} read"
            );
        }
        // An entry of no bytes, or more than the bound, before taking it.
        for length in [0u16, MAX_AUDIT_TAIL_ENTRY_BYTES as u16 + 1] {
            let mut bytes = header(1);
            bytes.extend(5u64.to_be_bytes());
            bytes.extend(length.to_be_bytes());
            assert!(matches!(
                AdminReadAuditTailResponse::decode(&bytes),
                Err(CodecError::BoundExceeded { .. })
            ));
        }
        // Flags are 0 or 1.
        let mut flag = header(0);
        flag[16] = 2;
        assert!(AdminReadAuditTailResponse::decode(&flag).is_err());
        // Trailing bytes after the last entry.
        let mut trailing = header(1);
        trailing.extend(entry(5));
        assert!(AdminReadAuditTailResponse::decode(&trailing).is_ok());
        trailing.push(0);
        assert!(AdminReadAuditTailResponse::decode(&trailing).is_err());
        // And the request: trailing or short.
        assert!(AdminReadAuditTailRequest::decode(&[0; 11]).is_err());
        assert!(AdminReadAuditTailRequest::decode(&[0; 13]).is_err());
        // An encoder refuses what a decoder would.
        let too_many = AdminReadAuditTailResponse {
            feature_level: 9,
            served_by: 1,
            held: 0,
            oldest_index: None,
            truncated: false,
            read_at_applied_index: 0,
            entries: (1..=MAX_AUDIT_TAIL_PER_READ as u64 + 1)
                .map(|apply_index| AdminAuditTailEntry::Known {
                    apply_index,
                    record: tail_record(),
                })
                .collect(),
        };
        assert!(too_many.encode().is_err());
    }

    fn sample_vote() -> HardState {
        HardState {
            term: 7,
            voted_for: Some(MetaNodeId(2)),
            vote_committed: true,
        }
    }

    fn sample_entry() -> MetaLogEntry {
        MetaLogEntry {
            term: 7,
            index: 3,
            payload: MetaLogPayload::Normal(MetadataCommand::SetNodeState {
                env: CommandEnvelope {
                    request_id: Uuid::from_u128(0xdead_beef),
                    issued_at_ms: 1,
                },
                node_uuid: Uuid::from_u128(9),
                state: NodeState::Active,
                expected_generation: 1,
            }),
        }
    }

    #[test]
    fn vtpm_frame_round_trip_and_rejects_corruption() {
        let frame = VtpmFrame {
            kind: KIND_VOTE_REQ,
            payload: PeerVoteRequest {
                vote: sample_vote(),
                last_log_id: Some(WireLogId { term: 6, index: 2 }),
            }
            .encode()
            .unwrap(),
        };
        let encoded = frame.encode().unwrap();
        assert_eq!(VtpmFrame::decode(&encoded).unwrap(), frame);

        let mut bad_magic = encoded.clone();
        bad_magic[0] = b'X';
        assert!(matches!(
            VtpmFrame::decode(&bad_magic),
            Err(TransportError::BadMagic)
        ));

        let mut bad_checksum = encoded.clone();
        bad_checksum[CHECKSUM_OFFSET] ^= 0xff;
        assert!(matches!(
            VtpmFrame::decode(&bad_checksum),
            Err(TransportError::ChecksumMismatch)
        ));

        let mut truncated = encoded;
        truncated.truncate(HEADER_LEN - 1);
        assert!(VtpmFrame::decode(&truncated).is_err());
    }

    #[test]
    fn peer_rpc_payloads_round_trip() {
        let vote_req = PeerVoteRequest {
            vote: sample_vote(),
            last_log_id: None,
        };
        assert_eq!(
            PeerVoteRequest::decode(&vote_req.encode().unwrap()).unwrap(),
            vote_req
        );

        let vote_resp = PeerVoteResponse {
            vote: sample_vote(),
            vote_granted: true,
            last_log_id: Some(WireLogId { term: 1, index: 1 }),
        };
        assert_eq!(
            PeerVoteResponse::decode(&vote_resp.encode().unwrap()).unwrap(),
            vote_resp
        );

        let append = PeerAppendRequest {
            vote: sample_vote(),
            prev_log_id: Some(WireLogId { term: 7, index: 2 }),
            entries: vec![
                sample_entry(),
                MetaLogEntry {
                    term: 7,
                    index: 4,
                    payload: MetaLogPayload::Blank,
                },
            ],
            leader_commit: Some(WireLogId { term: 7, index: 2 }),
        };
        assert_eq!(
            PeerAppendRequest::decode(&append.encode().unwrap()).unwrap(),
            append
        );

        for response in [
            PeerAppendResponse::Success,
            PeerAppendResponse::PartialSuccess(Some(WireLogId { term: 1, index: 2 })),
            PeerAppendResponse::Conflict,
            PeerAppendResponse::HigherVote(sample_vote()),
        ] {
            assert_eq!(
                PeerAppendResponse::decode(&response.encode().unwrap()).unwrap(),
                response
            );
        }

        let install = PeerInstallRequest {
            vote: sample_vote(),
            last_log_id: Some(WireLogId { term: 7, index: 9 }),
            membership_log_id: Some(WireLogId { term: 7, index: 4 }),
            last_membership: MetaMembership {
                voters: vec![MetaNodeId(1), MetaNodeId(2)],
                learners: vec![],
                joint_outgoing: None,
            },
            snapshot_id: "snap-1".to_owned(),
            offset: 0,
            data: vec![1, 2, 3, 4],
            done: true,
        };
        assert_eq!(
            PeerInstallRequest::decode(&install.encode().unwrap()).unwrap(),
            install
        );
        let install_resp = PeerInstallResponse {
            vote: sample_vote(),
        };
        assert_eq!(
            PeerInstallResponse::decode(&install_resp.encode().unwrap()).unwrap(),
            install_resp
        );
    }

    /// The served MAC verifies against the key over the record the view
    /// rebuilds AND the range identity it was read for; a different key
    /// does not, a changed field does not, the same record presented as
    /// another range's does not, and an unsigned view verifies as nothing
    /// (#240 item 5).
    #[test]
    fn a_transition_views_mac_verifies_only_the_record_and_range_it_was_computed_over() {
        let key = [0x11; 32];
        let topic = Uuid::from_u128(0x70);
        let range = Uuid::from_u128(0x71);
        let record = crate::state::RangeTransitionRecord {
            epoch_from: 3,
            epoch_to: 4,
            holder_from: Some(Uuid::from_u128(10)),
            holder_to: Uuid::from_u128(11),
            grant: crate::state::GrantKind::Election,
            granted_at_ms: 9_000,
            granted_apply_index: 40,
            outcome: crate::state::TransitionOutcome::Pending,
        };
        let mut view = AdminTransitionView::from(record.clone());
        assert_eq!(
            view.verify_mac(&key, topic, range),
            Ok(false),
            "unsigned is not verified"
        );
        view.mac = Some(record.mac(&key, topic, range).unwrap());
        assert_eq!(view.verify_mac(&key, topic, range), Ok(true));
        assert_eq!(
            view.verify_mac(&[0x22; 32], topic, range),
            Ok(false),
            "another key does not vouch"
        );
        assert_eq!(
            view.verify_mac(&key, topic, Uuid::from_u128(0x72)),
            Ok(false),
            "the same signed record relabelled as another range's transition is not vouched for"
        );
        assert_eq!(
            view.verify_mac(&key, Uuid::from_u128(0x73), range),
            Ok(false),
            "nor as another topic's"
        );
        let decoded = AdminReadRangeTransitionsResponse::decode(
            &AdminReadRangeTransitionsResponse {
                found: true,
                transitions: vec![view.clone()],
                read_at_applied_index: 41,
            }
            .encode()
            .unwrap(),
        )
        .unwrap();
        assert_eq!(
            decoded.transitions[0].verify_mac(&key, topic, range),
            Ok(true),
            "survives the wire"
        );
        let mut tampered = view.clone();
        tampered.holder_to = Uuid::from_u128(12);
        assert_eq!(
            tampered.verify_mac(&key, topic, range),
            Ok(false),
            "a changed field is a changed record; the MAC no longer vouches"
        );
        let mut moved = view;
        moved.epoch_to = 5;
        assert_eq!(
            moved.verify_mac(&key, topic, range),
            Ok(false),
            "the epoch is in the key as well as the value; moving the record along the chain \
             changes both"
        );
    }

    /// The transition read round-trips in both outcome shapes and refuses a
    /// page longer than the bound (#240 item 5).
    #[test]
    fn range_transitions_read_round_trips_and_is_bounded() {
        let request = AdminReadRangeTransitionsRequest {
            topic_uuid: Uuid::from_u128(20),
            range_uuid: Uuid::from_u128(21),
            from_epoch: 3,
            limit: 16,
        };
        assert_eq!(
            AdminReadRangeTransitionsRequest::decode(&request.encode()).unwrap(),
            request
        );
        let pending = AdminTransitionView {
            epoch_from: 0,
            epoch_to: 1,
            holder_from: None,
            holder_to: Uuid::from_u128(10),
            grant: crate::state::GrantKind::Election,
            granted_at_ms: 1_000,
            granted_apply_index: 4,
            outcome: crate::state::TransitionOutcome::Pending,
            mac: None,
        };
        let served = AdminTransitionView {
            epoch_from: 1,
            epoch_to: 2,
            holder_from: Some(Uuid::from_u128(10)),
            holder_to: Uuid::from_u128(11),
            grant: crate::state::GrantKind::Administrative,
            granted_at_ms: 2_000,
            granted_apply_index: 9,
            outcome: crate::state::TransitionOutcome::Reported {
                outcome: crate::command::PromotionOutcome::Established {
                    boundary_offset: Some(401),
                    sealed_prefix_end: Some(300),
                    quorum: vec![crate::command::QuorumAnswer {
                        node_uuid: Uuid::from_u128(11),
                        offset: 401,
                        lineage: None,
                    }],
                    votes: 1,
                    required: 1,
                    attestation: None,
                },
                reported_at_ms: 2_500,
                reported_apply_index: 12,
            },
            mac: Some([0xAB; 32]),
        };
        let response = AdminReadRangeTransitionsResponse {
            found: true,
            transitions: vec![pending, served],
            read_at_applied_index: 12,
        };
        assert_eq!(
            AdminReadRangeTransitionsResponse::decode(&response.encode().unwrap()).unwrap(),
            response
        );
        let mut oversized = response.clone();
        oversized.transitions =
            vec![oversized.transitions[0].clone(); MAX_TRANSITIONS_PER_READ + 1];
        assert!(matches!(
            oversized.encode(),
            Err(CodecError::BoundExceeded { .. })
        ));
    }

    /// The group cursor read (#457 slice 2b) round-trips its request and its
    /// response — with no cursor, with an unpinned one, with a pinned one
    /// carrying a lineage transition id — and refuses a presence flag that
    /// is neither 0 nor 1.
    #[test]
    fn group_cursor_read_round_trips() {
        let request = AdminReadGroupCursorRequest {
            group_uuid: Uuid::from_u128(0x50),
            topic_uuid: Uuid::from_u128(20),
            range_uuid: Uuid::from_u128(21),
        };
        assert_eq!(
            AdminReadGroupCursorRequest::decode(&request.encode()).unwrap(),
            request
        );
        let none = AdminReadGroupCursorResponse {
            group_found: true,
            cursor: None,
            read_at_applied_index: 9,
        };
        assert_eq!(
            AdminReadGroupCursorResponse::decode(&none.encode().unwrap()).unwrap(),
            none
        );
        let unpinned = AdminReadGroupCursorResponse {
            group_found: true,
            cursor: Some(AdminGroupCursorView {
                topic_epoch: 1,
                range_generation: 0,
                segment_uuid: Uuid::nil(),
                segment_generation: 0,
                segment_root: [0; 32],
                record_offset: 4_242,
                record_index: 0,
                lineage_transition_id: None,
                checkpoint_generation: 7,
                committed_by_member: Uuid::from_u128(0x51),
            }),
            read_at_applied_index: 10,
        };
        assert_eq!(
            AdminReadGroupCursorResponse::decode(&unpinned.encode().unwrap()).unwrap(),
            unpinned
        );
        let pinned = AdminReadGroupCursorResponse {
            group_found: true,
            cursor: Some(AdminGroupCursorView {
                topic_epoch: 2,
                range_generation: 3,
                segment_uuid: Uuid::from_u128(0x30),
                segment_generation: 1,
                segment_root: [0xAB; 32],
                record_offset: 99,
                record_index: 3,
                lineage_transition_id: Some(Uuid::from_u128(0x77)),
                checkpoint_generation: 12,
                committed_by_member: Uuid::from_u128(0x52),
            }),
            read_at_applied_index: 11,
        };
        assert_eq!(
            AdminReadGroupCursorResponse::decode(&pinned.encode().unwrap()).unwrap(),
            pinned
        );
        let mut bad = none.encode().unwrap();
        bad[1] = 2;
        assert!(AdminReadGroupCursorResponse::decode(&bad).is_err());
    }

    #[test]
    fn cluster_versions_read_round_trips_and_bounds_its_nodes() {
        let request = AdminReadClusterVersionsRequest {
            include_nodes: true,
        };
        assert_eq!(
            AdminReadClusterVersionsRequest::decode(&request.encode()).unwrap(),
            request
        );
        let response = AdminReadClusterVersionsResponse {
            versions: crate::versions::ClusterVersions {
                feature_level: 7,
                nodes: vec![
                    crate::versions::NodeVersionEntry {
                        node_uuid: Uuid::from_u128(1),
                        state: crate::command::NodeState::Active,
                        range_member: true,
                        report: Some(crate::versions::NodeVersionRecord {
                            release: "0.8.0".to_owned(),
                            max_replica_protocol: 2,
                            supported_feature_level: 7,
                        }),
                    },
                    crate::versions::NodeVersionEntry {
                        node_uuid: Uuid::from_u128(2),
                        state: crate::command::NodeState::Dead,
                        range_member: false,
                        report: None,
                    },
                ],
            },
            truncated: false,
            read_at_applied_index: 42,
        };
        assert_eq!(
            AdminReadClusterVersionsResponse::decode(&response.encode().unwrap()).unwrap(),
            response
        );
        let mut too_many = response.clone();
        too_many.versions.nodes =
            vec![response.versions.nodes[1].clone(); MAX_CLUSTER_VERSION_NODES + 1];
        assert!(too_many.encode().is_err());
        let mut forged = response.encode().unwrap();
        // The count sits after level (4), truncated (1) and index (8).
        forged[13..15].copy_from_slice(&((MAX_CLUSTER_VERSION_NODES + 1) as u16).to_be_bytes());
        assert!(matches!(
            AdminReadClusterVersionsResponse::decode(&forged),
            Err(CodecError::BoundExceeded { .. })
        ));
    }

    /// #636: the attestation read round-trips its request and both shapes
    /// of its answer, and refuses a bad presence flag and trailing bytes.
    #[test]
    fn promotion_attestation_read_round_trips() {
        let request = AdminReadPromotionAttestationRequest {
            topic_uuid: Uuid::from_u128(0x20),
            range_uuid: Uuid::from_u128(0x21),
        };
        assert_eq!(
            AdminReadPromotionAttestationRequest::decode(&request.encode()).unwrap(),
            request
        );
        let none = AdminReadPromotionAttestationResponse {
            range_found: true,
            attestation: None,
            read_at_applied_index: 9,
        };
        assert_eq!(
            AdminReadPromotionAttestationResponse::decode(&none.encode().unwrap()).unwrap(),
            none
        );
        let live = AdminReadPromotionAttestationResponse {
            range_found: true,
            attestation: Some(crate::command::PromotionAttestation {
                attestation_id: Uuid::from_u128(0x636),
                replica_node_uuid: Uuid::from_u128(0x10),
                operator: "oncall".to_owned(),
                attested_at_ms: 1_700_000_000_000,
                accepted_mark: None,
            }),
            read_at_applied_index: 10,
        };
        let bytes = live.encode().unwrap();
        assert_eq!(
            AdminReadPromotionAttestationResponse::decode(&bytes).unwrap(),
            live
        );
        let mut bad_flag = none.encode().unwrap();
        bad_flag[1] = 7;
        assert!(AdminReadPromotionAttestationResponse::decode(&bad_flag).is_err());
        let mut trailing = bytes.clone();
        trailing.push(0);
        assert!(AdminReadPromotionAttestationResponse::decode(&trailing).is_err());

        // One that accepts lost records is the same reply with another presence
        // byte and the mark behind the attestation. A release before it reads
        // that byte as a flag and refuses the reply.
        let mut lost = live.clone();
        lost.attestation.as_mut().unwrap().accepted_mark = Some(crate::ConfirmedOffset {
            offset: 4_096,
            epoch: 7,
        });
        let lost_bytes = lost.encode().unwrap();
        assert_eq!(
            AdminReadPromotionAttestationResponse::decode(&lost_bytes).unwrap(),
            lost
        );
        let attestation_end = bytes.len() - 8;
        assert_eq!((bytes[1], lost_bytes[1]), (1, 2));
        assert_eq!(
            lost_bytes[2..attestation_end],
            bytes[2..attestation_end],
            "the attestation itself is written as before"
        );
        assert_eq!(
            lost_bytes[attestation_end..attestation_end + 16],
            [4_096u64.to_be_bytes(), 7u64.to_be_bytes()].concat()
        );
        assert!(Reader::new(&lost_bytes[1..])
            .flag("attestation presence")
            .is_err());
    }

    fn sample_positions() -> crate::positions::RangeReplicaPositionsRecord {
        let at = |offset, epoch, confirmed_under| crate::positions::RecordedOffset {
            offset,
            epoch,
            confirmed_under,
        };
        let of = |node, confirmed| crate::positions::RecordedPosition {
            node_uuid: Uuid::from_u128(node),
            confirmed,
        };
        crate::positions::RangeReplicaPositionsRecord {
            reported_under: 7,
            reported_at_ms: 1_700_000_000_000,
            mark: at(500, 7, 7),
            positions: vec![
                of(10, at(500, 7, 7)),
                of(11, at(500, 7, 7)),
                of(12, at(320, 4, 5)),
            ],
        }
    }

    #[test]
    fn range_replica_positions_read_round_trips_and_refuses_what_was_never_recorded() {
        let request = AdminReadRangeReplicaPositionsRequest {
            topic_uuid: Uuid::from_u128(1),
            range_uuid: Uuid::from_u128(2),
        };
        let mut bytes = request.encode();
        assert_eq!(
            AdminReadRangeReplicaPositionsRequest::decode(&bytes).unwrap(),
            request
        );
        bytes.push(0);
        assert!(AdminReadRangeReplicaPositionsRequest::decode(&bytes).is_err());

        let reported = AdminReadRangeReplicaPositionsResponse {
            range_found: true,
            feature_level: 12,
            positions: Some(sample_positions()),
            read_at_applied_index: 40,
        };
        let none = AdminReadRangeReplicaPositionsResponse {
            positions: None,
            ..reported.clone()
        };
        for response in [&reported, &none] {
            let mut bytes = response.encode().unwrap();
            assert_eq!(
                &AdminReadRangeReplicaPositionsResponse::decode(&bytes).unwrap(),
                response
            );
            bytes.push(0);
            assert!(AdminReadRangeReplicaPositionsResponse::decode(&bytes).is_err());
        }

        // The state machine never leaves a position above the mark, so a reply
        // that holds one is not its.
        let mut above = reported.clone();
        above.positions.as_mut().unwrap().positions[2]
            .confirmed
            .offset = 501;
        assert!(AdminReadRangeReplicaPositionsResponse::decode(&above.encode().unwrap()).is_err());

        let mut too_many = reported;
        too_many.positions.as_mut().unwrap().positions =
            vec![sample_positions().positions[0]; crate::positions::MAX_RECORDED_POSITIONS + 1];
        assert!(too_many.encode().is_err());
    }

    #[test]
    fn range_replica_set_read_round_trips_and_bounds_its_members() {
        let request = AdminReadRangeReplicaSetRequest {
            topic_uuid: Uuid::from_u128(1),
            range_uuid: Uuid::from_u128(2),
        };
        assert_eq!(
            AdminReadRangeReplicaSetRequest::decode(&request.encode()).unwrap(),
            request
        );
        let none = AdminReadRangeReplicaSetResponse {
            range_found: true,
            replica_set: None,
            read_at_applied_index: 9,
        };
        assert_eq!(
            AdminReadRangeReplicaSetResponse::decode(&none.encode().unwrap()).unwrap(),
            none
        );
        let recorded = AdminReadRangeReplicaSetResponse {
            range_found: true,
            replica_set: Some(AdminRangeReplicaSetView {
                generation: 2,
                members: vec![
                    Uuid::from_u128(10),
                    Uuid::from_u128(11),
                    Uuid::from_u128(12),
                ],
                recorded_at_epoch: 7,
            }),
            read_at_applied_index: 40,
        };
        assert_eq!(
            AdminReadRangeReplicaSetResponse::decode(&recorded.encode().unwrap()).unwrap(),
            recorded
        );
        let too_many = AdminReadRangeReplicaSetResponse {
            replica_set: Some(AdminRangeReplicaSetView {
                generation: 1,
                members: (0..=crate::placement::MAX_REPLICAS as u128)
                    .map(Uuid::from_u128)
                    .collect(),
                recorded_at_epoch: 0,
            }),
            ..recorded.clone()
        };
        assert!(too_many.encode().is_err());
        // A count above the bound is refused before anything is allocated.
        let mut bad = vec![1, 1];
        bad.extend_from_slice(&[0; 16]);
        bad.extend_from_slice(&u16::MAX.to_be_bytes());
        assert!(AdminReadRangeReplicaSetResponse::decode(&bad).is_err());
    }

    #[test]
    fn admin_payloads_round_trip() {
        let read = AdminReadRangeLeaseRequest {
            topic_uuid: Uuid::from_u128(7),
            range_uuid: Uuid::from_u128(8),
        };
        assert_eq!(
            AdminReadRangeLeaseRequest::decode(&read.encode()).unwrap(),
            read
        );

        // All three lease shapes: absent, administrative (no deadline), and
        // election-granted (with one). The middle case is the one a naive
        // codec collapses into the third.
        for lease in [
            None,
            Some(AdminLeaseView {
                holder_node_uuid: Uuid::from_u128(9),
                fencing_epoch: 4,
                expires_at_ms: None,
            }),
            Some(AdminLeaseView {
                holder_node_uuid: Uuid::from_u128(9),
                fencing_epoch: 4,
                expires_at_ms: Some(1_700_000_000_000),
            }),
        ] {
            let response = AdminReadRangeLeaseResponse {
                found: true,
                range_generation: 12,
                fencing_epoch: 4,
                lease,
                read_at_applied_index: 99,
            };
            assert_eq!(
                AdminReadRangeLeaseResponse::decode(&response.encode()).unwrap(),
                response
            );
        }

        // A range that does not exist is not the same answer as a range with
        // no lease, and the codec must keep them apart.
        let missing = AdminReadRangeLeaseResponse {
            found: false,
            range_generation: 0,
            fencing_epoch: 0,
            lease: None,
            read_at_applied_index: 99,
        };
        assert_eq!(
            AdminReadRangeLeaseResponse::decode(&missing.encode()).unwrap(),
            missing
        );

        let status = AdminStatusResponse {
            node_id: MetaNodeId(1),
            current_term: 4,
            vote: sample_vote(),
            current_leader: Some(MetaNodeId(1)),
            server_state: "Leader".to_owned(),
            last_applied: Some(WireLogId { term: 4, index: 10 }),
            membership: MetaMembership {
                voters: vec![MetaNodeId(1), MetaNodeId(2), MetaNodeId(3)],
                learners: vec![],
                joint_outgoing: None,
            },
        };
        assert_eq!(
            AdminStatusResponse::decode(&status.encode().unwrap()).unwrap(),
            status
        );

        let propose = AdminProposeRequest {
            command: MetadataCommand::SetNodeState {
                env: CommandEnvelope {
                    request_id: Uuid::from_u128(1),
                    issued_at_ms: 0,
                },
                node_uuid: Uuid::from_u128(2),
                state: NodeState::Draining,
                expected_generation: 3,
            },
        };
        assert_eq!(
            AdminProposeRequest::decode(&propose.encode().unwrap()).unwrap(),
            propose
        );

        let init = AdminInitRequest {
            members: vec![1, 2, 3],
        };
        assert_eq!(
            AdminInitRequest::decode(&init.encode().unwrap()).unwrap(),
            init
        );

        let learner = AdminAddLearnerRequest { node_id: 4 };
        assert_eq!(
            AdminAddLearnerRequest::decode(&learner.encode().unwrap()).unwrap(),
            learner
        );

        let change = AdminChangeMembershipRequest {
            voters: vec![1, 2, 3, 4],
            retain_removed_as_learners: true,
        };
        assert_eq!(
            AdminChangeMembershipRequest::decode(&change.encode().unwrap()).unwrap(),
            change
        );

        let membership = AdminMembershipResponse {
            membership: MetaMembership {
                voters: vec![MetaNodeId(1), MetaNodeId(2), MetaNodeId(3), MetaNodeId(4)],
                learners: vec![(MetaNodeId(5), String::new())],
                joint_outgoing: Some(vec![MetaNodeId(1), MetaNodeId(2), MetaNodeId(3)]),
            },
        };
        assert_eq!(
            AdminMembershipResponse::decode(&membership.encode().unwrap()).unwrap(),
            membership
        );

        let oversized = AdminInitRequest {
            members: vec![1; MAX_ADMIN_MEMBERSHIP_NODES + 1],
        };
        assert!(matches!(
            oversized.encode(),
            Err(CodecError::BoundExceeded { .. })
        ));

        let mut noncanonical_flag = change.encode().unwrap();
        *noncanonical_flag.last_mut().unwrap() = 2;
        assert!(matches!(
            AdminChangeMembershipRequest::decode(&noncanonical_flag),
            Err(CodecError::InvalidValue { .. })
        ));
    }

    #[test]
    fn decode_rejects_trailing_bytes_and_unknown_tags() {
        let mut trailing = PeerVoteRequest {
            vote: sample_vote(),
            last_log_id: None,
        }
        .encode()
        .unwrap();
        trailing.push(0);
        assert!(matches!(
            PeerVoteRequest::decode(&trailing),
            Err(CodecError::Trailing(1))
        ));

        assert!(matches!(
            PeerAppendResponse::decode(&[9]),
            Err(CodecError::UnknownTag { .. })
        ));
    }

    /// Every field survives a round trip, including the two the replacement
    /// flow cannot work without.
    ///
    /// The replica list is checked for ORDER, not just membership: the state
    /// machine compares proposals positionally, so a codec that preserved the
    /// set while permuting it would break every multi-replica placement while
    /// looking correct in any test that sorted first.
    #[test]
    fn a_segment_placement_response_round_trips_with_its_order_intact() {
        let response = AdminReadSegmentPlacementResponse {
            found: true,
            generation: 9,
            declared_replication_factor: 3,
            replica_nodes: vec![
                Uuid::from_u128(0x33),
                Uuid::from_u128(0x11),
                Uuid::from_u128(0x22),
            ],
            rebalance_intent: Some(AdminRebalanceIntentView {
                from_node_uuid: Uuid::from_u128(0x11),
                to_node_uuid: Uuid::from_u128(0x44),
                placement_generation_at_proposal: 8,
            }),
            segment: Some(AdminSegmentView {
                segment_generation: 4,
                base_offset: 1_000,
                next_offset: 2_000,
                content_root: [0xAB; 32],
                state_tag: 2,
                sealed_by_epoch: 6,
            }),
            proposal: Some(Ok(vec![Uuid::from_u128(0x22), Uuid::from_u128(0x33)])),
            read_at_applied_index: 4_321,
        };
        let decoded = AdminReadSegmentPlacementResponse::decode(&response.encode()).unwrap();
        assert_eq!(decoded, response);
        assert_eq!(
            decoded.replica_nodes,
            vec![
                Uuid::from_u128(0x33),
                Uuid::from_u128(0x11),
                Uuid::from_u128(0x22)
            ],
            "placement order is the value, not a presentation detail"
        );

        // No intent, no placement: the shape an operator sees before the first
        // commit, and the one most likely to be mis-encoded because it is all
        // zeroes and absences.
        let empty = AdminReadSegmentPlacementResponse {
            found: false,
            generation: 0,
            declared_replication_factor: 0,
            replica_nodes: Vec::new(),
            rebalance_intent: None,
            segment: None,
            proposal: Some(Err(
                "only 1 distinct failure domain for 3 replicas".to_owned()
            )),
            read_at_applied_index: 7,
        };
        assert_eq!(
            AdminReadSegmentPlacementResponse::decode(&empty.encode()).unwrap(),
            empty
        );
    }

    /// A claimed replica count far beyond any real one is refused before the
    /// decoder allocates on the strength of it.
    #[test]
    fn a_placement_response_claiming_an_absurd_replica_count_is_refused() {
        let mut bytes = Vec::new();
        put_u8(&mut bytes, 1);
        put_u64(&mut bytes, 1);
        put_u8(&mut bytes, 3);
        put_u32(&mut bytes, u32::MAX);
        let error = AdminReadSegmentPlacementResponse::decode(&bytes)
            .expect_err("a length no cluster could produce must not be trusted");
        assert!(
            matches!(error, CodecError::BoundExceeded { .. }),
            "expected a bound error, got {error}"
        );
    }

    #[test]
    fn a_segment_placement_request_round_trips() {
        let request = AdminReadSegmentPlacementRequest {
            topic_uuid: Uuid::from_u128(1),
            range_uuid: Uuid::from_u128(2),
            segment_uuid: Uuid::from_u128(3),
            for_replication_factor: 3,
        };
        assert_eq!(
            AdminReadSegmentPlacementRequest::decode(&request.encode()).unwrap(),
            request
        );
    }

    /// An unknown state tag is reported as unknown rather than mapped to the
    /// nearest name a stale binary happens to know.
    ///
    /// A newer leader can commit a lifecycle state this build has never heard
    /// of. Guessing would tell an operator a segment is `Verified` when it is
    /// something else entirely — and they would act on it.
    #[test]
    fn an_unknown_segment_state_tag_is_not_guessed_at() {
        let known = AdminSegmentView {
            segment_generation: 1,
            base_offset: 0,
            next_offset: 1,
            content_root: [0; 32],
            state_tag: 4,
            sealed_by_epoch: 1,
        };
        assert_eq!(known.state_name(), Some("RetirePlanned"));

        let future = AdminSegmentView {
            state_tag: 99,
            ..known
        };
        assert_eq!(
            future.state_name(),
            None,
            "a tag from a newer leader must read as unknown, not as the nearest known state"
        );
    }
    /// `fuzz/corpus/vtpm_frame`, where the fuzz target's committed seeds live
    /// (#729).
    fn fuzz_seed_dir() -> std::path::PathBuf {
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../fuzz/corpus/vtpm_frame")
    }

    /// The seeds: a frame per kind. Where a payload is simple to build here
    /// it is a real one (`kind-NN`); the other kinds carry an empty payload
    /// (`bare-kind-NN`), a valid frame the fuzzer grows a payload into.
    fn fuzz_seeds() -> Vec<(String, Vec<u8>)> {
        let ids = |topic: u128, range: u128| (Uuid::from_u128(topic), Uuid::from_u128(range));
        let (topic_uuid, range_uuid) = ids(7, 8);
        let membership = MetaMembership {
            voters: vec![MetaNodeId(1), MetaNodeId(2), MetaNodeId(3)],
            learners: vec![(MetaNodeId(5), String::new())],
            joint_outgoing: Some(vec![MetaNodeId(1), MetaNodeId(2)]),
        };
        let full: Vec<(u16, Vec<u8>)> = vec![
            (
                KIND_VOTE_REQ,
                PeerVoteRequest {
                    vote: sample_vote(),
                    last_log_id: Some(WireLogId { term: 6, index: 2 }),
                }
                .encode()
                .unwrap(),
            ),
            (
                KIND_VOTE_RESP,
                PeerVoteResponse {
                    vote: sample_vote(),
                    vote_granted: true,
                    last_log_id: Some(WireLogId { term: 1, index: 1 }),
                }
                .encode()
                .unwrap(),
            ),
            (
                KIND_APPEND_REQ,
                PeerAppendRequest {
                    vote: sample_vote(),
                    prev_log_id: Some(WireLogId { term: 7, index: 2 }),
                    entries: vec![
                        sample_entry(),
                        MetaLogEntry {
                            term: 7,
                            index: 4,
                            payload: MetaLogPayload::Membership(membership.clone()),
                        },
                    ],
                    leader_commit: Some(WireLogId { term: 7, index: 2 }),
                }
                .encode()
                .unwrap(),
            ),
            (
                KIND_APPEND_RESP,
                PeerAppendResponse::PartialSuccess(Some(WireLogId { term: 1, index: 2 }))
                    .encode()
                    .unwrap(),
            ),
            (
                KIND_INSTALL_REQ,
                PeerInstallRequest {
                    vote: sample_vote(),
                    last_log_id: Some(WireLogId { term: 7, index: 9 }),
                    membership_log_id: Some(WireLogId { term: 7, index: 4 }),
                    last_membership: membership.clone(),
                    snapshot_id: "snap-1".to_owned(),
                    offset: 0,
                    data: vec![1, 2, 3, 4],
                    done: true,
                }
                .encode()
                .unwrap(),
            ),
            (
                KIND_INSTALL_RESP,
                PeerInstallResponse {
                    vote: sample_vote(),
                }
                .encode()
                .unwrap(),
            ),
            (KIND_ADMIN_STATUS_REQ, AdminStatusRequest.encode()),
            (
                KIND_ADMIN_STATUS_RESP,
                AdminStatusResponse {
                    node_id: MetaNodeId(1),
                    current_term: 4,
                    vote: sample_vote(),
                    current_leader: Some(MetaNodeId(1)),
                    server_state: "Leader".to_owned(),
                    last_applied: Some(WireLogId { term: 4, index: 10 }),
                    membership: membership.clone(),
                }
                .encode()
                .unwrap(),
            ),
            (
                KIND_ADMIN_PROPOSE_REQ,
                AdminProposeRequest {
                    command: match sample_entry().payload {
                        MetaLogPayload::Normal(command) => command,
                        _ => unreachable!(),
                    },
                }
                .encode()
                .unwrap(),
            ),
            (
                KIND_ADMIN_ERROR,
                AdminError {
                    message: "not the leader".to_owned(),
                    not_leader: Some(NotLeaderHint {
                        leader: Some(MetaNodeId(7)),
                    }),
                }
                .encode()
                .unwrap(),
            ),
            (
                KIND_ADMIN_INIT_REQ,
                AdminInitRequest {
                    members: vec![1, 2, 3],
                }
                .encode()
                .unwrap(),
            ),
            (
                KIND_ADMIN_ADD_LEARNER_REQ,
                AdminAddLearnerRequest { node_id: 4 }.encode().unwrap(),
            ),
            (
                KIND_ADMIN_CHANGE_MEMBERSHIP_REQ,
                AdminChangeMembershipRequest {
                    voters: vec![1, 2, 3, 4],
                    retain_removed_as_learners: true,
                }
                .encode()
                .unwrap(),
            ),
            (
                KIND_ADMIN_MEMBERSHIP_RESP,
                AdminMembershipResponse {
                    membership: membership.clone(),
                }
                .encode()
                .unwrap(),
            ),
            (
                KIND_ADMIN_READ_RANGE_LEASE_REQ,
                AdminReadRangeLeaseRequest {
                    topic_uuid,
                    range_uuid,
                }
                .encode(),
            ),
            (
                KIND_ADMIN_READ_RANGE_LEASE_RESP,
                AdminReadRangeLeaseResponse {
                    found: true,
                    range_generation: 12,
                    fencing_epoch: 4,
                    lease: Some(AdminLeaseView {
                        holder_node_uuid: Uuid::from_u128(9),
                        fencing_epoch: 4,
                        expires_at_ms: Some(1_700_000_000_000),
                    }),
                    read_at_applied_index: 99,
                }
                .encode(),
            ),
            (
                KIND_ADMIN_READ_GROUP_CURSOR_REQ,
                AdminReadGroupCursorRequest {
                    group_uuid: Uuid::from_u128(6),
                    topic_uuid,
                    range_uuid,
                }
                .encode(),
            ),
            (
                KIND_ADMIN_READ_RANGE_REPLICA_SET_REQ,
                AdminReadRangeReplicaSetRequest {
                    topic_uuid,
                    range_uuid,
                }
                .encode(),
            ),
            (
                KIND_ADMIN_READ_PROMOTION_ATTESTATION_REQ,
                AdminReadPromotionAttestationRequest {
                    topic_uuid,
                    range_uuid,
                }
                .encode(),
            ),
            (
                KIND_ADMIN_READ_CLUSTER_VERSIONS_REQ,
                AdminReadClusterVersionsRequest {
                    include_nodes: true,
                }
                .encode(),
            ),
            (
                KIND_ADMIN_CLUSTER_CHANGE_REQ,
                AdminClusterChangeRequest {
                    request_id: Uuid::from_u128(0x33),
                    change: AdminClusterChange::ChangeMembership(AdminChangeMembershipRequest {
                        voters: vec![1, 2, 3],
                        retain_removed_as_learners: false,
                    }),
                }
                .encode()
                .unwrap(),
            ),
            (
                KIND_ADMIN_READ_AUDIT_TAIL_REQ,
                AdminReadAuditTailRequest {
                    after_index: 4,
                    limit: 256,
                }
                .encode(),
            ),
            (
                KIND_ADMIN_READ_AUDIT_TAIL_RESP,
                AdminReadAuditTailResponse {
                    feature_level: 9,
                    served_by: 1,
                    held: 1,
                    oldest_index: Some(5),
                    truncated: false,
                    read_at_applied_index: 9,
                    entries: vec![AdminAuditTailEntry::Known {
                        apply_index: 5,
                        record: tail_record(),
                    }],
                }
                .encode()
                .unwrap(),
            ),
            (
                KIND_ADMIN_BACKUP_REQ,
                AdminBackupRequest {
                    request_id: Uuid::from_u128(0x36),
                }
                .encode(),
            ),
            (KIND_ADMIN_BACKUP_RESP, sample_backup().encode().unwrap()),
            (
                KIND_ADMIN_READ_RANGE_REPLICA_POSITIONS_REQ,
                AdminReadRangeReplicaPositionsRequest {
                    topic_uuid,
                    range_uuid,
                }
                .encode(),
            ),
            (
                KIND_ADMIN_READ_RANGE_REPLICA_POSITIONS_RESP,
                AdminReadRangeReplicaPositionsResponse {
                    range_found: true,
                    feature_level: 12,
                    positions: Some(sample_positions()),
                    read_at_applied_index: 40,
                }
                .encode()
                .unwrap(),
            ),
        ];
        let bare = [
            KIND_ADMIN_PROPOSE_RESP,
            KIND_ADMIN_READ_SEGMENT_PLACEMENT_REQ,
            KIND_ADMIN_READ_SEGMENT_PLACEMENT_RESP,
            KIND_ADMIN_READ_RANGE_TRANSITIONS_REQ,
            KIND_ADMIN_READ_RANGE_TRANSITIONS_RESP,
            KIND_ADMIN_READ_GROUP_CURSOR_RESP,
            KIND_ADMIN_READ_RANGE_REPLICA_SET_RESP,
            KIND_ADMIN_READ_CLUSTER_VERSIONS_RESP,
            KIND_ADMIN_READ_PROMOTION_ATTESTATION_RESP,
        ];
        // A level-10 tail (#706): an entry of a membership intent (subject
        // tag 2, outcome recorded), so the fuzzer starts inside that arm too.
        let mut intent = tail_record();
        intent.subject = crate::state::AuditSubject::MembershipIntent { operation: 2 };
        intent.outcome = crate::state::AttributedOutcome::Recorded;
        // An attestation that accepts lost records: the presence byte of its own.
        let lost = AdminReadPromotionAttestationResponse {
            range_found: true,
            attestation: Some(crate::command::PromotionAttestation {
                attestation_id: Uuid::from_u128(0x636),
                replica_node_uuid: Uuid::from_u128(0x10),
                operator: "oncall".to_owned(),
                attested_at_ms: 1_700_000_000_000,
                accepted_mark: Some(crate::ConfirmedOffset {
                    offset: 4_096,
                    epoch: 7,
                }),
            }),
            read_at_applied_index: 10,
        };
        let named = [
            (
                "kind-32-lost-records",
                KIND_ADMIN_READ_PROMOTION_ATTESTATION_RESP,
                lost.encode().unwrap(),
            ),
            (
                "kind-35-intent",
                KIND_ADMIN_READ_AUDIT_TAIL_RESP,
                AdminReadAuditTailResponse {
                    feature_level: 10,
                    served_by: 1,
                    held: 1,
                    oldest_index: Some(7),
                    truncated: false,
                    read_at_applied_index: 9,
                    entries: vec![AdminAuditTailEntry::Known {
                        apply_index: 7,
                        record: intent,
                    }],
                }
                .encode()
                .unwrap(),
            ),
        ];
        let frame = |kind: u16, payload: Vec<u8>| VtpmFrame { kind, payload }.encode().unwrap();
        full.into_iter()
            .map(|(kind, payload)| (format!("kind-{kind:02}"), frame(kind, payload)))
            .chain(
                named
                    .into_iter()
                    .map(|(name, kind, payload)| (name.to_owned(), frame(kind, payload))),
            )
            .chain(
                bare.into_iter()
                    .map(|kind| (format!("bare-kind-{kind:02}"), frame(kind, Vec::new()))),
            )
            .collect()
    }

    /// Rewrites the committed seeds. Run on purpose after a format change:
    /// `cargo test -p vtop-meta --lib -- --ignored write_fuzz_seeds`.
    #[test]
    #[ignore = "writes fuzz/corpus/vtpm_frame; run on purpose"]
    fn write_fuzz_seeds() {
        let dir = fuzz_seed_dir();
        std::fs::create_dir_all(&dir).unwrap();
        for (name, bytes) in fuzz_seeds() {
            std::fs::write(dir.join(format!("{name}.seed")), bytes).unwrap();
        }
    }

    /// #729: every committed seed is a VTPM frame this build decodes, and a
    /// `kind-NN` seed's payload decodes as that kind, so the fuzzer starts
    /// inside the payload decoders. Every kind in the closed list has one.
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
            let name = path.file_name().unwrap().to_string_lossy().into_owned();
            let frame = VtpmFrame::decode(&std::fs::read(&path).unwrap())
                .unwrap_or_else(|error| panic!("{name}: {error}"));
            kinds.insert(frame.kind);
            if name.starts_with("bare-") {
                continue;
            }
            let payload = &frame.payload;
            let decoded = match frame.kind {
                KIND_VOTE_REQ => PeerVoteRequest::decode(payload).map(drop),
                KIND_VOTE_RESP => PeerVoteResponse::decode(payload).map(drop),
                KIND_APPEND_REQ => PeerAppendRequest::decode(payload).map(drop),
                KIND_APPEND_RESP => PeerAppendResponse::decode(payload).map(drop),
                KIND_INSTALL_REQ => PeerInstallRequest::decode(payload).map(drop),
                KIND_INSTALL_RESP => PeerInstallResponse::decode(payload).map(drop),
                KIND_ADMIN_STATUS_REQ => AdminStatusRequest::decode(payload).map(drop),
                KIND_ADMIN_STATUS_RESP => AdminStatusResponse::decode(payload).map(drop),
                KIND_ADMIN_PROPOSE_REQ => AdminProposeRequest::decode(payload).map(drop),
                KIND_ADMIN_ERROR => AdminError::decode(payload).map(drop),
                KIND_ADMIN_INIT_REQ => AdminInitRequest::decode(payload).map(drop),
                KIND_ADMIN_ADD_LEARNER_REQ => AdminAddLearnerRequest::decode(payload).map(drop),
                KIND_ADMIN_CHANGE_MEMBERSHIP_REQ => {
                    AdminChangeMembershipRequest::decode(payload).map(drop)
                }
                KIND_ADMIN_MEMBERSHIP_RESP => AdminMembershipResponse::decode(payload).map(drop),
                KIND_ADMIN_READ_RANGE_LEASE_REQ => {
                    AdminReadRangeLeaseRequest::decode(payload).map(drop)
                }
                KIND_ADMIN_READ_RANGE_LEASE_RESP => {
                    AdminReadRangeLeaseResponse::decode(payload).map(drop)
                }
                KIND_ADMIN_READ_GROUP_CURSOR_REQ => {
                    AdminReadGroupCursorRequest::decode(payload).map(drop)
                }
                KIND_ADMIN_READ_RANGE_REPLICA_SET_REQ => {
                    AdminReadRangeReplicaSetRequest::decode(payload).map(drop)
                }
                KIND_ADMIN_READ_PROMOTION_ATTESTATION_REQ => {
                    AdminReadPromotionAttestationRequest::decode(payload).map(drop)
                }
                KIND_ADMIN_READ_CLUSTER_VERSIONS_REQ => {
                    AdminReadClusterVersionsRequest::decode(payload).map(drop)
                }
                KIND_ADMIN_CLUSTER_CHANGE_REQ => {
                    AdminClusterChangeRequest::decode(payload).map(drop)
                }
                KIND_ADMIN_READ_AUDIT_TAIL_REQ => {
                    AdminReadAuditTailRequest::decode(payload).map(drop)
                }
                KIND_ADMIN_READ_AUDIT_TAIL_RESP => {
                    AdminReadAuditTailResponse::decode(payload).map(drop)
                }
                KIND_ADMIN_BACKUP_REQ => AdminBackupRequest::decode(payload).map(drop),
                KIND_ADMIN_BACKUP_RESP => AdminBackupResponse::decode(payload).map(drop),
                KIND_ADMIN_READ_PROMOTION_ATTESTATION_RESP => {
                    AdminReadPromotionAttestationResponse::decode(payload).map(drop)
                }
                KIND_ADMIN_READ_RANGE_REPLICA_POSITIONS_REQ => {
                    AdminReadRangeReplicaPositionsRequest::decode(payload).map(drop)
                }
                KIND_ADMIN_READ_RANGE_REPLICA_POSITIONS_RESP => {
                    AdminReadRangeReplicaPositionsResponse::decode(payload).map(drop)
                }
                other => panic!("{name}: kind {other} has no payload check here"),
            };
            decoded.unwrap_or_else(|error| panic!("{name}: {error}"));
        }
        // The closed list of kinds: 1-6 (peer) and 10-39 (admin).
        let expected: std::collections::BTreeSet<u16> = (1..=6).chain(10..=39).collect();
        assert_eq!(
            kinds, expected,
            "a VTPM kind has no seed; run write_fuzz_seeds"
        );
    }
}
