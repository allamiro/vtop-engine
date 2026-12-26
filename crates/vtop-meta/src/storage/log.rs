//! Chunked, append-only, checksummed raft log for metadata entries.
//!
//! Chunks are `log-{first_index:020}.vmlog` files with a checksummed header
//! binding cluster id, shard, and first index; entries are individually
//! framed and BLAKE3-checksummed. Appends buffer whole frames and `sync_data`
//! before returning, so a crash leaves the durable tail as a prefix of
//! acknowledged frames plus at most one torn frame.
//!
//! Recovery policy, frozen for v1: a torn or checksum-failing frame that
//! runs to the end of the final chunk is truncated (that is exactly the
//! crash-reachable state space); corruption anywhere else — bad magic, bad
//! lengths, mid-file checksum failures, index or term discontinuities — is
//! an error, never silently repaired. A tear always leaves a strict byte
//! prefix of real frames, so nothing outside that policy can be crash
//! fallout.
//!
//! What an open log holds is on the disk (#727): an append that fails cuts
//! its entries back out, and the open writes the tail chunk again, as it read
//! it, and syncs it and the directory. An fsync alone would not do. When one
//! has failed and the entries were not cut out either, a restart without a
//! reboot reads them from the page cache, and its own fsync can succeed
//! without writing them.

use super::{corrupt, io_error, MetaStoreError, MetaStoreResult};
use crate::command::MetadataCommand;
use crate::keys::MetaNodeId;
use crate::wire::{put_bounded_str, put_u16, put_u32, put_u64, put_u8, CodecError, Reader};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use uuid::Uuid;
use vtop_log::env::{Env, OpenMode};

pub(crate) const CHUNK_MAGIC: &[u8; 8] = b"VTOPMLG1";
const CHUNK_VERSION: u16 = 1;
/// magic 8 + version 2 + cluster 16 + shard 2 + first_index 8 + checksum 32.
pub(crate) const CHUNK_HEADER_BYTES: u64 = 68;

pub(crate) const ENTRY_MAGIC: &[u8; 8] = b"VTOPMLE1";
/// magic 8 + frame_len 4.
const FRAME_PREFIX_BYTES: usize = 12;
/// term 8 + index 8 + kind 1 + payload_len 4 + checksum 32.
const FRAME_FIXED_BODY_BYTES: usize = 53;
const CHECKSUM_LEN: usize = 32;

const ENTRY_KIND_NORMAL: u8 = 1;
const ENTRY_KIND_MEMBERSHIP: u8 = 2;
const ENTRY_KIND_BLANK: u8 = 3;

/// Commands are small; membership lists are bounded. Half a mebibyte leaves
/// generous headroom while keeping a hostile frame length harmless.
const MAX_ENTRY_PAYLOAD_BYTES: usize = 512 * 1024;
pub(crate) const MAX_MEMBERSHIP_NODES: usize = 1024;
const MAX_LEARNER_ADDR_BYTES: usize = 256;

/// Chunk rotation threshold in production.
pub const DEFAULT_MAX_CHUNK_BYTES: u64 = 8 * 1024 * 1024;
/// Floor for the configurable threshold, so even sweep-sized configurations
/// hold a header and make per-entry progress.
pub const MIN_MAX_CHUNK_BYTES: u64 = 128;

/// Log tuning. The rotation threshold is configurable solely so the crash
/// sweeps can drive multi-chunk workloads with tiny entries.
#[derive(Clone, Copy, Debug)]
pub struct MetaLogConfig {
    pub max_chunk_bytes: u64,
}

impl Default for MetaLogConfig {
    fn default() -> Self {
        Self {
            max_chunk_bytes: DEFAULT_MAX_CHUNK_BYTES,
        }
    }
}

/// Raft membership carried in the log and in snapshot headers. Hand-encoded
/// like everything else: bounded counts, bounded addresses.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct MetaMembership {
    /// The target voter set (the newest joint config).
    pub voters: Vec<MetaNodeId>,
    pub learners: Vec<(MetaNodeId, String)>,
    /// The outgoing voter set while a joint-consensus membership change is
    /// in flight (#215 live change-membership); `None` once committed.
    /// Encoded as optional trailing bytes so a single-config membership is
    /// byte-identical to the pre-joint format and legacy entries decode
    /// unchanged.
    pub joint_outgoing: Option<Vec<MetaNodeId>>,
}

impl MetaMembership {
    pub fn encode(&self) -> Result<Vec<u8>, CodecError> {
        if self.voters.len() > MAX_MEMBERSHIP_NODES {
            return Err(CodecError::BoundExceeded {
                what: "membership voters",
                actual: self.voters.len(),
                maximum: MAX_MEMBERSHIP_NODES,
            });
        }
        if self.learners.len() > MAX_MEMBERSHIP_NODES {
            return Err(CodecError::BoundExceeded {
                what: "membership learners",
                actual: self.learners.len(),
                maximum: MAX_MEMBERSHIP_NODES,
            });
        }
        let mut out = Vec::with_capacity(4 + self.voters.len() * 8 + self.learners.len() * 24);
        put_u16(&mut out, self.voters.len() as u16);
        for voter in &self.voters {
            put_u64(&mut out, voter.0);
        }
        put_u16(&mut out, self.learners.len() as u16);
        for (node, addr) in &self.learners {
            put_u64(&mut out, node.0);
            put_bounded_str(&mut out, addr, MAX_LEARNER_ADDR_BYTES, "learner address")?;
        }
        if let Some(outgoing) = &self.joint_outgoing {
            if outgoing.len() > MAX_MEMBERSHIP_NODES {
                return Err(CodecError::BoundExceeded {
                    what: "joint outgoing voters",
                    actual: outgoing.len(),
                    maximum: MAX_MEMBERSHIP_NODES,
                });
            }
            put_u8(&mut out, 1);
            put_u16(&mut out, outgoing.len() as u16);
            for voter in outgoing {
                put_u64(&mut out, voter.0);
            }
        }
        Ok(out)
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, CodecError> {
        let mut reader = Reader::new(bytes);
        let membership = Self::decode_from(&mut reader)?;
        reader.finish()?;
        Ok(membership)
    }

    pub(crate) fn decode_from(reader: &mut Reader<'_>) -> Result<Self, CodecError> {
        let voter_count = reader.u16("membership voter count")? as usize;
        if voter_count > MAX_MEMBERSHIP_NODES {
            return Err(CodecError::BoundExceeded {
                what: "membership voters",
                actual: voter_count,
                maximum: MAX_MEMBERSHIP_NODES,
            });
        }
        let mut voters = Vec::with_capacity(voter_count);
        for _ in 0..voter_count {
            voters.push(MetaNodeId(reader.u64("membership voter id")?));
        }
        let learner_count = reader.u16("membership learner count")? as usize;
        if learner_count > MAX_MEMBERSHIP_NODES {
            return Err(CodecError::BoundExceeded {
                what: "membership learners",
                actual: learner_count,
                maximum: MAX_MEMBERSHIP_NODES,
            });
        }
        let mut learners = Vec::with_capacity(learner_count);
        for _ in 0..learner_count {
            let node = MetaNodeId(reader.u64("membership learner id")?);
            let addr = reader.bounded_str(MAX_LEARNER_ADDR_BYTES, "learner address")?;
            learners.push((node, addr));
        }
        // Legacy single-config entries end here; a joint config appends a
        // marker byte plus the outgoing voter set.
        let joint_outgoing = if reader.remaining() > 0 {
            match reader.u8("joint marker")? {
                1 => {
                    let outgoing_count = reader.u16("joint outgoing count")? as usize;
                    if outgoing_count > MAX_MEMBERSHIP_NODES {
                        return Err(CodecError::BoundExceeded {
                            what: "joint outgoing voters",
                            actual: outgoing_count,
                            maximum: MAX_MEMBERSHIP_NODES,
                        });
                    }
                    let mut outgoing = Vec::with_capacity(outgoing_count);
                    for _ in 0..outgoing_count {
                        outgoing.push(MetaNodeId(reader.u64("joint outgoing id")?));
                    }
                    Some(outgoing)
                }
                other => {
                    return Err(CodecError::UnknownTag {
                        what: "joint marker",
                        tag: u32::from(other),
                    })
                }
            }
        } else {
            None
        };
        Ok(Self {
            voters,
            learners,
            joint_outgoing,
        })
    }
}

/// The payload of one log entry.
// `Normal` carries the full command by value (CommitTierEvidence's inline
// digests and bounded strings put it past the lint's threshold); log entries
// are built once and immediately encoded, so indirection would only add an
// allocation to the hot append path.
#[allow(clippy::large_enum_variant)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MetaLogPayload {
    Normal(MetadataCommand),
    Membership(MetaMembership),
    Blank,
}

/// One replicated log entry.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MetaLogEntry {
    pub term: u64,
    pub index: u64,
    pub payload: MetaLogPayload,
}

fn bounded_payload(payload: Vec<u8>) -> Result<Vec<u8>, CodecError> {
    if payload.len() > MAX_ENTRY_PAYLOAD_BYTES {
        return Err(CodecError::BoundExceeded {
            what: "log entry payload",
            actual: payload.len(),
            maximum: MAX_ENTRY_PAYLOAD_BYTES,
        });
    }
    Ok(payload)
}

/// Whether [`MetaLogEntry::encode_frame`] can write `command`.
///
/// Asked before a command is proposed: an encode error inside the append is
/// reported to Raft as a failed disk write, which stops the leader's engine
/// over a request it should have refused (review of #1014).
pub(crate) fn check_command_fits(command: &MetadataCommand) -> Result<(), CodecError> {
    bounded_payload(command.encode()?).map(drop)
}

impl MetaLogEntry {
    /// Encode the durable frame for this entry, checksum included.
    pub fn encode_frame(&self) -> Result<Vec<u8>, CodecError> {
        let payload = bounded_payload(match &self.payload {
            MetaLogPayload::Normal(command) => command.encode()?,
            MetaLogPayload::Membership(membership) => membership.encode()?,
            MetaLogPayload::Blank => Vec::new(),
        })?;
        let frame_len = (FRAME_FIXED_BODY_BYTES + payload.len()) as u32;
        let mut out = Vec::with_capacity(FRAME_PREFIX_BYTES + frame_len as usize);
        out.extend_from_slice(ENTRY_MAGIC);
        put_u32(&mut out, frame_len);
        put_u64(&mut out, self.term);
        put_u64(&mut out, self.index);
        put_u8(
            &mut out,
            match self.payload {
                MetaLogPayload::Normal(_) => ENTRY_KIND_NORMAL,
                MetaLogPayload::Membership(_) => ENTRY_KIND_MEMBERSHIP,
                MetaLogPayload::Blank => ENTRY_KIND_BLANK,
            },
        );
        put_u32(&mut out, payload.len() as u32);
        out.extend_from_slice(&payload);
        let checksum = blake3::hash(&out);
        out.extend_from_slice(checksum.as_bytes());
        Ok(out)
    }
}

#[allow(clippy::large_enum_variant)]
enum FrameParse {
    Complete {
        term: u64,
        index: u64,
        payload: MetaLogPayload,
        total_bytes: usize,
    },
    /// The frame could be the durable image of one interrupted write: it is
    /// a byte prefix of a plausible frame, or a checksum-failing frame that
    /// runs exactly to the end of the bytes.
    Torn,
    /// Provably not crash fallout: bad magic, impossible lengths, or a
    /// checksum failure with more data behind it.
    Corrupt(String),
    /// Checksum-valid, but a command kind this build does not know: written
    /// by a newer release (#554).
    Newer(String),
}

/// Parse one frame at `position`. A tear (crash mid-write) always leaves a
/// strict byte prefix of a real frame at the end of the file, so anything
/// else — wrong magic, an out-of-range length, a checksum failure that is
/// not the final bytes — is corruption, not a tear.
fn parse_frame(bytes: &[u8], position: usize) -> FrameParse {
    let remaining = &bytes[position..];
    if remaining.len() < FRAME_PREFIX_BYTES {
        let comparable = remaining.len().min(ENTRY_MAGIC.len());
        if remaining[..comparable] != ENTRY_MAGIC[..comparable] {
            return FrameParse::Corrupt("invalid entry magic in incomplete frame".to_owned());
        }
        return FrameParse::Torn;
    }
    if &remaining[..8] != ENTRY_MAGIC {
        return FrameParse::Corrupt("invalid entry magic".to_owned());
    }
    let frame_len = u32::from_be_bytes(remaining[8..12].try_into().expect("fixed slice")) as usize;
    if !(FRAME_FIXED_BODY_BYTES..=FRAME_FIXED_BODY_BYTES + MAX_ENTRY_PAYLOAD_BYTES)
        .contains(&frame_len)
    {
        return FrameParse::Corrupt(format!("invalid entry frame length {frame_len}"));
    }
    let total_bytes = FRAME_PREFIX_BYTES + frame_len;
    if remaining.len() < total_bytes {
        return FrameParse::Torn;
    }
    let frame = &remaining[..total_bytes];
    let (authenticated, stored_checksum) = frame.split_at(total_bytes - CHECKSUM_LEN);
    if blake3::hash(authenticated).as_bytes() != stored_checksum {
        // A torn write produces a *shorter* file, not a full-length frame
        // with a valid frame_len but an invalid checksum. Classify a
        // complete tail frame with bad checksum as corruption so recovery
        // does not silently discard an applied entry.
        //
        // Only remaining trailing bytes *after* this frame indicate a mid-
        // checksum tear on a non-final frame; that case is also corruption.
        return FrameParse::Corrupt("entry checksum mismatch".to_owned());
    }
    let term = u64::from_be_bytes(frame[12..20].try_into().expect("fixed slice"));
    let index = u64::from_be_bytes(frame[20..28].try_into().expect("fixed slice"));
    let kind = frame[28];
    let payload_len = u32::from_be_bytes(frame[29..33].try_into().expect("fixed slice")) as usize;
    if payload_len != frame_len - FRAME_FIXED_BODY_BYTES {
        return FrameParse::Corrupt("payload length does not match the frame length".to_owned());
    }
    let payload_bytes = &frame[33..33 + payload_len];
    let payload = match kind {
        ENTRY_KIND_NORMAL => match MetadataCommand::decode(payload_bytes) {
            Ok(command) => MetaLogPayload::Normal(command),
            Err(error) if super::is_newer_format(&error) => {
                return FrameParse::Newer(format!("entry payload: {error}"))
            }
            Err(error) => return FrameParse::Corrupt(format!("invalid command payload: {error}")),
        },
        ENTRY_KIND_MEMBERSHIP => match MetaMembership::decode(payload_bytes) {
            Ok(membership) => MetaLogPayload::Membership(membership),
            Err(error) if super::is_newer_format(&error) => {
                return FrameParse::Newer(format!("entry payload: {error}"))
            }
            Err(error) => {
                return FrameParse::Corrupt(format!("invalid membership payload: {error}"));
            }
        },
        ENTRY_KIND_BLANK => {
            if payload_len != 0 {
                return FrameParse::Corrupt("blank entries must carry no payload".to_owned());
            }
            MetaLogPayload::Blank
        }
        other => return FrameParse::Corrupt(format!("unknown entry kind {other}")),
    };
    FrameParse::Complete {
        term,
        index,
        payload,
        total_bytes,
    }
}

/// Decode the frame at `position` of `bytes`, which must be the entry
/// `location` names; its offset in the chunk is what errors report.
fn decode_located(
    path: &Path,
    bytes: &[u8],
    position: usize,
    location: &EntryLocation,
) -> MetaStoreResult<MetaLogEntry> {
    match parse_frame(bytes, position) {
        FrameParse::Complete {
            term,
            index,
            payload,
            ..
        } => {
            if index != location.index || term != location.term {
                return Err(corrupt(
                    path,
                    format!("entry at byte {} changed identity on disk", location.offset),
                ));
            }
            Ok(MetaLogEntry {
                term,
                index,
                payload,
            })
        }
        FrameParse::Newer(reason) => Err(MetaStoreError::NewerFormat {
            path: path.to_path_buf(),
            reason: format!("entry at byte {}: {reason}", location.offset),
        }),
        FrameParse::Torn | FrameParse::Corrupt(_) => Err(corrupt(
            path,
            format!("entry at byte {} failed re-validation", location.offset),
        )),
    }
}

pub(crate) fn encode_chunk_header(cluster_id: Uuid, first_index: u64) -> Vec<u8> {
    let mut out = Vec::with_capacity(CHUNK_HEADER_BYTES as usize);
    out.extend_from_slice(CHUNK_MAGIC);
    put_u16(&mut out, CHUNK_VERSION);
    out.extend_from_slice(cluster_id.as_bytes());
    put_u16(&mut out, crate::keys::META_SHARD_ID);
    put_u64(&mut out, first_index);
    let checksum = blake3::hash(&out);
    out.extend_from_slice(checksum.as_bytes());
    out
}

fn chunk_file_name(first_index: u64) -> String {
    format!("log-{first_index:020}.vmlog")
}

fn parse_chunk_file_name(name: &str) -> Option<u64> {
    let digits = name.strip_prefix("log-")?.strip_suffix(".vmlog")?;
    if digits.len() != 20 || !digits.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    digits.parse().ok()
}

#[derive(Clone, Debug)]
struct Chunk {
    first_index: u64,
    path: PathBuf,
    len: u64,
}

#[derive(Clone, Copy, Debug)]
struct EntryLocation {
    index: u64,
    term: u64,
    chunk_first_index: u64,
    offset: u64,
}

/// The recovered chunked log.
pub struct MetaLog {
    env: Env,
    dir: PathBuf,
    cluster_id: Uuid,
    config: MetaLogConfig,
    chunks: Vec<Chunk>,
    entries: Vec<EntryLocation>,
    poisoned: bool,
}

impl MetaLog {
    /// Recover the log from `dir`: order chunks by first index, validate
    /// headers and contiguity, scan every frame, truncate a torn tail frame,
    /// and reject corruption anywhere else.
    pub fn open_in(
        env: &Env,
        dir: impl AsRef<Path>,
        cluster_id: Uuid,
        config: MetaLogConfig,
    ) -> MetaStoreResult<Self> {
        if config.max_chunk_bytes < MIN_MAX_CHUNK_BYTES {
            return Err(MetaStoreError::InvalidConfig(format!(
                "max_chunk_bytes must be at least {MIN_MAX_CHUNK_BYTES}"
            )));
        }
        let dir = dir.as_ref().to_path_buf();
        let mut found: Vec<(u64, PathBuf)> = Vec::new();
        for entry in env
            .storage
            .read_dir(&dir)
            .map_err(|source| io_error(&dir, source))?
        {
            if !entry.is_regular_file {
                continue;
            }
            let Some(name) = entry.path.file_name().and_then(|name| name.to_str()) else {
                continue;
            };
            if super::is_atomic_temp_name(name) {
                continue;
            }
            if let Some(first_index) = parse_chunk_file_name(name) {
                found.push((first_index, entry.path.clone()));
            }
        }
        found.sort_by_key(|(first_index, _)| *first_index);

        let mut log = Self {
            env: env.clone(),
            dir,
            cluster_id,
            config,
            chunks: Vec::new(),
            entries: Vec::new(),
            poisoned: false,
        };
        let mut expected_index: Option<u64> = None;
        let total = found.len();
        for (ordinal, (name_first_index, path)) in found.into_iter().enumerate() {
            let is_last = ordinal + 1 == total;
            log.recover_chunk(&path, name_first_index, &mut expected_index, is_last)?;
        }
        // A chunk's name, or the rename of a file `write_atomic` published
        // beside it, the vote above all, may not be on the disk yet either.
        log.sync_dir()?;
        Ok(log)
    }

    /// Put on the disk what this open found, before anyone counts it (#727).
    ///
    /// A process killed between a write and its fsync, or whose fsync failed,
    /// leaves entries that read back from the page cache and are not on the
    /// disk. This voter would report them as held, and lose them in a power
    /// loss. Only the tail chunk can hold any: an append syncs a chunk before
    /// it starts the next.
    ///
    /// `read` is what the open read of it, and its first `keep` bytes are the
    /// whole entries. These are written again in place: after a failed fsync
    /// only a new write reaches the disk. Every byte that is there already
    /// stays the same, so a crash part-way takes nothing, and it needs no new
    /// space, unless the filesystem copies on write.
    ///
    /// The open is refused if the file is not what was read: another process
    /// writes to it, and what that one has acknowledged since must stay. A
    /// live node locks its directory before it opens the log. This is for
    /// where the lock does not hold: a release from before it, or a filesystem
    /// without locks. The write follows at once, but what the other one writes
    /// during it is not seen.
    ///
    /// One chunk at most (8 MiB) per open, and one fsync. A snapshot install
    /// opens the log again, so it pays them too.
    fn write_tail_again(&self, path: &Path, read: &[u8], keep: usize) -> MetaStoreResult<()> {
        self.env
            .storage
            .open(path, OpenMode::ReadWrite)
            .and_then(|mut file| {
                let mut now = Vec::with_capacity(read.len());
                file.read_to_end(&mut now)?;
                if now != read {
                    return Err(std::io::Error::other(
                        "the file changed while the log was opened. Does another process run on \
                         this directory?",
                    ));
                }
                if keep < read.len() {
                    file.set_len(keep as u64)?;
                }
                file.seek(SeekFrom::Start(0))?;
                file.write_all(&read[..keep])?;
                file.sync_data()
            })
            .map_err(|source| io_error(path, source))
    }

    fn recover_chunk(
        &mut self,
        path: &Path,
        name_first_index: u64,
        expected_index: &mut Option<u64>,
        is_last: bool,
    ) -> MetaStoreResult<()> {
        let bytes = self
            .env
            .storage
            .read(path)
            .map_err(|source| io_error(path, source))?;
        // The header is written as one 68-byte write before any entry, so a
        // torn chunk creation is exactly "shorter than one header". Such a
        // file can hold no acknowledged entry and is deleted; a full-length
        // header that fails validation is corruption and must surface.
        if is_last && bytes.len() < CHUNK_HEADER_BYTES as usize {
            self.env
                .storage
                .remove_file(path)
                .map_err(|source| io_error(path, source))?;
            return self.sync_dir();
        }
        self.validate_chunk_header(path, &bytes, name_first_index)?;
        if let Some(expected) = *expected_index {
            if name_first_index != expected {
                return Err(corrupt(
                    path,
                    format!("chunk starts at {name_first_index}, expected {expected}"),
                ));
            }
        }

        let mut position = CHUNK_HEADER_BYTES as usize;
        let mut next_index = name_first_index;
        let mut previous_term = self.entries.last().map_or(0, |entry| entry.term);
        let mut scanned: Vec<EntryLocation> = Vec::new();
        let mut keep_bytes = bytes.len();
        while position < bytes.len() {
            match parse_frame(&bytes, position) {
                FrameParse::Complete {
                    term,
                    index,
                    total_bytes,
                    ..
                } => {
                    if index != next_index || term < previous_term {
                        return Err(corrupt(
                            path,
                            format!(
                                "entry at byte {position} has index {index} term {term}, \
                                 expected index {next_index} and term >= {previous_term}"
                            ),
                        ));
                    }
                    scanned.push(EntryLocation {
                        index,
                        term,
                        chunk_first_index: name_first_index,
                        offset: position as u64,
                    });
                    previous_term = term;
                    next_index += 1;
                    position += total_bytes;
                }
                FrameParse::Torn => {
                    if !is_last {
                        return Err(corrupt(
                            path,
                            format!("torn entry frame at byte {position} of a non-tail chunk"),
                        ));
                    }
                    keep_bytes = position;
                    break;
                }
                FrameParse::Corrupt(reason) => {
                    return Err(corrupt(path, format!("entry at byte {position}: {reason}")));
                }
                FrameParse::Newer(reason) => {
                    return Err(MetaStoreError::NewerFormat {
                        path: path.to_path_buf(),
                        reason: format!("entry at byte {position}: {reason}"),
                    });
                }
            }
        }
        if is_last {
            // A torn last frame is cut with it; elsewhere it was refused above.
            self.write_tail_again(path, &bytes, keep_bytes)?;
        }
        self.chunks.push(Chunk {
            first_index: name_first_index,
            path: path.to_path_buf(),
            len: keep_bytes as u64,
        });
        self.entries.extend(scanned);
        *expected_index = Some(next_index);
        Ok(())
    }

    fn validate_chunk_header(
        &self,
        path: &Path,
        bytes: &[u8],
        name_first_index: u64,
    ) -> MetaStoreResult<()> {
        if bytes.len() < CHUNK_HEADER_BYTES as usize {
            return Err(corrupt(path, "chunk header is incomplete"));
        }
        let header = &bytes[..CHUNK_HEADER_BYTES as usize];
        let (payload, stored_checksum) = header.split_at(header.len() - CHECKSUM_LEN);
        if blake3::hash(payload).as_bytes() != stored_checksum {
            return Err(corrupt(path, "chunk header checksum mismatch"));
        }
        if &payload[..8] != CHUNK_MAGIC {
            return Err(corrupt(path, "chunk header magic mismatch"));
        }
        let version = u16::from_be_bytes(payload[8..10].try_into().expect("fixed slice"));
        if version != CHUNK_VERSION {
            return Err(MetaStoreError::UnsupportedVersion {
                path: path.to_path_buf(),
                version,
            });
        }
        let cluster = Uuid::from_bytes(payload[10..26].try_into().expect("fixed slice"));
        if cluster != self.cluster_id {
            return Err(corrupt(
                path,
                format!(
                    "chunk belongs to cluster {cluster}, not {}",
                    self.cluster_id
                ),
            ));
        }
        let shard = u16::from_be_bytes(payload[26..28].try_into().expect("fixed slice"));
        if shard != crate::keys::META_SHARD_ID {
            return Err(corrupt(
                path,
                format!("chunk belongs to foreign shard {shard}"),
            ));
        }
        let header_first = u64::from_be_bytes(payload[28..36].try_into().expect("fixed slice"));
        if header_first != name_first_index {
            return Err(corrupt(
                path,
                format!(
                    "chunk header first index {header_first} disagrees with \
                     file name index {name_first_index}"
                ),
            ));
        }
        Ok(())
    }

    pub fn first_index(&self) -> Option<u64> {
        self.entries.first().map(|entry| entry.index)
    }

    pub fn last_index(&self) -> Option<u64> {
        self.entries.last().map(|entry| entry.index)
    }

    pub fn entry_count(&self) -> usize {
        self.entries.len()
    }

    pub fn chunk_count(&self) -> usize {
        self.chunks.len()
    }

    fn guard_poisoned(&self) -> MetaStoreResult<()> {
        if self.poisoned {
            return Err(MetaStoreError::Poisoned("metadata log"));
        }
        Ok(())
    }

    fn sync_dir(&self) -> MetaStoreResult<()> {
        self.env
            .storage
            .sync_dir(&self.dir)
            .map_err(|source| io_error(&self.dir, source))
    }

    /// Durably append contiguous entries with non-decreasing terms; buffered
    /// writes are synced before this returns. Rotates to a new chunk when
    /// the configured threshold would be exceeded.
    pub fn append(&mut self, entries: &[MetaLogEntry]) -> MetaStoreResult<()> {
        self.guard_poisoned()?;
        if entries.is_empty() {
            return Ok(());
        }
        let mut expected = self.last_index().map(|last| last + 1);
        let mut previous_term = self.entries.last().map_or(0, |entry| entry.term);
        let mut frames = Vec::with_capacity(entries.len());
        for entry in entries {
            if expected.is_some_and(|expected| entry.index != expected) {
                return Err(MetaStoreError::InvalidConfig(format!(
                    "append entry index {} breaks contiguity; expected {}",
                    entry.index,
                    expected.expect("checked above")
                )));
            }
            if entry.term < previous_term {
                return Err(MetaStoreError::InvalidConfig(format!(
                    "append entry term {} regresses below {previous_term}",
                    entry.term
                )));
            }
            frames.push(entry.encode_frame().map_err(|error| {
                MetaStoreError::InvalidConfig(format!("cannot encode log entry: {error}"))
            })?);
            expected = Some(entry.index + 1);
            previous_term = entry.term;
        }

        // A header-only tail chunk left by a crashed rotation must agree
        // with the index we are about to write; if not (possible only on a
        // log whose every entry was truncated away), it is stale and must go
        // before it can break the on-disk contiguity invariant.
        if self.entries.is_empty() {
            if let Some(chunk) = self.chunks.last() {
                if chunk.first_index != entries[0].index {
                    let path = chunk.path.clone();
                    if let Err(source) = self.env.storage.remove_file(&path) {
                        self.poisoned = true;
                        return Err(io_error(&path, source));
                    }
                    if let Err(error) = self.sync_dir() {
                        self.poisoned = true;
                        return Err(error);
                    }
                    self.chunks.pop();
                }
            }
        }
        if self.chunks.is_empty() {
            self.create_chunk(entries[0].index)?;
        }
        let mut chunk_ordinal = self.chunks.len() - 1;
        let mut write_offset = self.chunks[chunk_ordinal].len;
        let mut buffer: Vec<u8> = Vec::new();
        let mut new_locations: Vec<EntryLocation> = Vec::new();
        for (entry, frame) in entries.iter().zip(&frames) {
            let projected = self.chunks[chunk_ordinal].len + buffer.len() as u64;
            let holds_entries = projected > CHUNK_HEADER_BYTES;
            if holds_entries && projected + frame.len() as u64 > self.config.max_chunk_bytes {
                self.flush(chunk_ordinal, write_offset, &buffer)?;
                self.chunks[chunk_ordinal].len += buffer.len() as u64;
                buffer.clear();
                self.create_chunk(entry.index)?;
                chunk_ordinal = self.chunks.len() - 1;
                write_offset = self.chunks[chunk_ordinal].len;
            }
            new_locations.push(EntryLocation {
                index: entry.index,
                term: entry.term,
                chunk_first_index: self.chunks[chunk_ordinal].first_index,
                offset: self.chunks[chunk_ordinal].len + buffer.len() as u64,
            });
            buffer.extend_from_slice(frame);
        }
        if !buffer.is_empty() {
            self.flush(chunk_ordinal, write_offset, &buffer)?;
            self.chunks[chunk_ordinal].len += buffer.len() as u64;
        }
        self.entries.extend(new_locations);
        Ok(())
    }

    fn flush(&mut self, chunk_ordinal: usize, offset: u64, buffer: &[u8]) -> MetaStoreResult<()> {
        let path = self.chunks[chunk_ordinal].path.clone();
        let result = (|| {
            let mut file = self.env.storage.open(&path, OpenMode::ReadWrite)?;
            file.seek(SeekFrom::Start(offset))?;
            file.write_all(buffer)?;
            file.sync_data()
        })();
        if let Err(source) = result {
            self.poisoned = true;
            // Take the refused entries back out (#727). After a failed fsync
            // they read back without being on the disk, and a later fsync can
            // succeed without writing them, so the next open could not tell.
            // Best effort: nobody was told they are held. If the cut fails
            // as well, the next open writes them again before it counts them.
            let _ = self
                .env
                .storage
                .open(&path, OpenMode::ReadWrite)
                .and_then(|mut file| {
                    file.set_len(offset)?;
                    file.sync_data()
                });
            return Err(io_error(&path, source));
        }
        Ok(())
    }

    fn create_chunk(&mut self, first_index: u64) -> MetaStoreResult<()> {
        let path = self.dir.join(chunk_file_name(first_index));
        let header = encode_chunk_header(self.cluster_id, first_index);
        let result = (|| {
            let mut file = self.env.storage.open(&path, OpenMode::CreateNew)?;
            file.write_all(&header)?;
            file.sync_data()
        })();
        if let Err(source) = result {
            self.poisoned = true;
            return Err(io_error(&path, source));
        }
        if let Err(error) = self.sync_dir() {
            self.poisoned = true;
            return Err(error);
        }
        self.chunks.push(Chunk {
            first_index,
            path,
            len: CHUNK_HEADER_BYTES,
        });
        Ok(())
    }

    /// Read entries in `[start, end)`, re-verifying every frame checksum.
    ///
    /// Reads the frames it was asked for and nothing else (#727). Every
    /// command is read back at least twice on every voter (the Raft layer
    /// reads the entry to apply, then [`super::MetaStorage::apply_through`]
    /// does), and once more per follower on the leader. This used to read the
    /// whole chunk file each time, so one 150-byte lease renewal allocated
    /// and copied up to [`DEFAULT_MAX_CHUNK_BYTES`].
    pub fn read_range(&self, start: u64, end: u64) -> MetaStoreResult<Vec<MetaLogEntry>> {
        if start >= end {
            return Ok(Vec::new());
        }
        let (Some(first), Some(last)) = (self.first_index(), self.last_index()) else {
            return Err(MetaStoreError::InvalidConfig(format!(
                "cannot read [{start}, {end}) from an empty log"
            )));
        };
        if start < first || end - 1 > last {
            return Err(MetaStoreError::InvalidConfig(format!(
                "read range [{start}, {end}) is outside the log [{first}, {last}]"
            )));
        }
        let from = (start - first) as usize;
        let to = from + (end - start) as usize;
        let mut out = Vec::with_capacity(to - from);
        let mut position = from;
        while position < to {
            // The requested entries that share a chunk are contiguous in it,
            // so one read covers them: from the first one's frame to where
            // the entry after the last one starts, or to the chunk's end.
            let chunk_first_index = self.entries[position].chunk_first_index;
            let run = self.entries[position..to]
                .iter()
                .take_while(|entry| entry.chunk_first_index == chunk_first_index)
                .count();
            let chunk = self
                .chunks
                .iter()
                .find(|chunk| chunk.first_index == chunk_first_index)
                .expect("every entry location points at a live chunk");
            let span_start = self.entries[position].offset;
            let span_end = self
                .entries
                .get(position + run)
                .filter(|next| next.chunk_first_index == chunk_first_index)
                .map_or(chunk.len, |next| next.offset);
            let requested = &self.entries[position..position + run];
            let bytes = self.read_span(&chunk.path, requested, span_end)?;
            for location in requested {
                out.push(decode_located(
                    &chunk.path,
                    &bytes,
                    (location.offset - span_start) as usize,
                    location,
                )?);
            }
            position += run;
        }
        Ok(out)
    }

    /// The bytes of the chunk at `path` from the first of `requested` to
    /// `end`, where the last of them ends. A file that ends sooner lost bytes
    /// this log acknowledged: corruption, reported at the first entry that
    /// can no longer be read.
    fn read_span(
        &self,
        path: &Path,
        requested: &[EntryLocation],
        end: u64,
    ) -> MetaStoreResult<Vec<u8>> {
        let start = requested[0].offset;
        // Offsets only grow within a chunk, and no chunk is shorter than its
        // last entry, so this is a broken index and not a broken file.
        debug_assert!(start < end, "the span [{start}, {end}) of {path:?}");
        let mut bytes = vec![0_u8; (end - start) as usize];
        let mut file = self
            .env
            .storage
            .open(path, OpenMode::Read)
            .map_err(|source| io_error(path, source))?;
        let read = file
            .seek(SeekFrom::Start(start))
            .and_then(|_| file.read_exact(&mut bytes));
        match read {
            Ok(()) => Ok(bytes),
            Err(source) if source.kind() == std::io::ErrorKind::UnexpectedEof => {
                let held = file.len().map_err(|source| io_error(path, source))?;
                // Every entry before the last one that starts within the file
                // is whole; that one, or the first if none does, is not.
                let lost = requested
                    .iter()
                    .rev()
                    .find(|entry| entry.offset <= held)
                    .unwrap_or(&requested[0]);
                Err(corrupt(
                    path,
                    format!(
                        "entry {} at byte {} is cut short: the file ends at byte {held}, and \
                         the entries read reach byte {end}",
                        lost.index, lost.offset
                    ),
                ))
            }
            Err(source) => Err(io_error(path, source)),
        }
    }

    /// Delete every entry with index >= `index`: later whole chunks are
    /// removed (highest first, so a crash always preserves a contiguous
    /// prefix), then the boundary chunk is shortened in place and synced.
    pub fn truncate_since(&mut self, index: u64) -> MetaStoreResult<()> {
        self.guard_poisoned()?;
        if self.last_index().is_none_or(|last| index > last) {
            return Ok(());
        }
        let removed_chunks: Vec<Chunk> = self
            .chunks
            .iter()
            .filter(|chunk| chunk.first_index >= index)
            .cloned()
            .collect();
        let boundary_cut: Option<(usize, u64)> = self
            .entries
            .iter()
            .find(|entry| entry.index >= index && entry.chunk_first_index < index)
            .map(|entry| {
                let ordinal = self
                    .chunks
                    .iter()
                    .position(|chunk| chunk.first_index == entry.chunk_first_index)
                    .expect("boundary entry points at a live chunk");
                (ordinal, entry.offset)
            });
        for chunk in removed_chunks.iter().rev() {
            if let Err(source) = self.env.storage.remove_file(&chunk.path) {
                self.poisoned = true;
                return Err(io_error(&chunk.path, source));
            }
        }
        if !removed_chunks.is_empty() {
            if let Err(error) = self.sync_dir() {
                self.poisoned = true;
                return Err(error);
            }
        }
        if let Some((ordinal, keep)) = boundary_cut {
            let path = self.chunks[ordinal].path.clone();
            let result = (|| {
                let mut file = self.env.storage.open(&path, OpenMode::ReadWrite)?;
                file.set_len(keep)?;
                file.sync_data()
            })();
            if let Err(source) = result {
                self.poisoned = true;
                return Err(io_error(&path, source));
            }
            self.chunks[ordinal].len = keep;
        }
        self.chunks.retain(|chunk| chunk.first_index < index);
        self.entries.retain(|entry| entry.index < index);
        Ok(())
    }

    /// Delete whole chunks whose last entry is at or below `index`. Only
    /// whole chunks are ever purged, and the newest chunk is always kept so
    /// the log retains its position. Deletion runs lowest-first, so a crash
    /// leaves a contiguous suffix.
    /// Drop every log chunk and in-memory entry. Used after installing a
    /// snapshot whose frontier is ahead of the physical log tail: `purge_upto`
    /// always retains the newest chunk, which would otherwise block appends
    /// that must extend from the snapshot index.
    pub fn discard_all(&mut self) -> MetaStoreResult<()> {
        self.guard_poisoned()?;
        for chunk in &self.chunks {
            if let Err(source) = self.env.storage.remove_file(&chunk.path) {
                self.poisoned = true;
                return Err(io_error(&chunk.path, source));
            }
        }
        if let Err(error) = self.sync_dir() {
            self.poisoned = true;
            return Err(error);
        }
        self.chunks.clear();
        self.entries.clear();
        Ok(())
    }

    pub fn purge_upto(&mut self, index: u64) -> MetaStoreResult<()> {
        self.guard_poisoned()?;
        if self.chunks.len() < 2 {
            return Ok(());
        }
        // A non-final chunk's last index is the next chunk's first index
        // minus one, guaranteed by the contiguity invariant.
        let mut removable = 0;
        while removable + 1 < self.chunks.len()
            && self.chunks[removable + 1].first_index <= index + 1
        {
            removable += 1;
        }
        if removable == 0 {
            return Ok(());
        }
        for chunk in &self.chunks[..removable] {
            if let Err(source) = self.env.storage.remove_file(&chunk.path) {
                self.poisoned = true;
                return Err(io_error(&chunk.path, source));
            }
        }
        if let Err(error) = self.sync_dir() {
            self.poisoned = true;
            return Err(error);
        }
        let new_first = self.chunks[removable].first_index;
        self.chunks.drain(..removable);
        self.entries.retain(|entry| entry.index >= new_first);
        Ok(())
    }
}

#[cfg(test)]
mod newer_format_tests {
    use super::*;
    use crate::command::{CommandEnvelope, MetadataCommand};
    use uuid::Uuid;

    /// A frame whose command payload is rewritten by `edit`, re-checksummed
    /// so only the payload's meaning differs - exactly what a newer writer
    /// produces, and what bit rot does not.
    fn reframed(edit: impl FnOnce(&mut Vec<u8>)) -> Vec<u8> {
        reframed_with(
            &MetadataCommand::SetFeatureLevel {
                env: CommandEnvelope {
                    request_id: Uuid::from_u128(1),
                    issued_at_ms: 0,
                },
                feature_level: 4,
            },
            edit,
        )
    }

    /// [`reframed`] for any command.
    fn reframed_with(command: &MetadataCommand, edit: impl FnOnce(&mut Vec<u8>)) -> Vec<u8> {
        let entry = MetaLogEntry {
            term: 1,
            index: 1,
            payload: MetaLogPayload::Normal(command.clone()),
        };
        let frame = entry.encode_frame().unwrap();
        let payload_at = FRAME_PREFIX_BYTES + FRAME_FIXED_BODY_BYTES - CHECKSUM_LEN;
        let mut payload = frame[payload_at..frame.len() - CHECKSUM_LEN].to_vec();
        edit(&mut payload);
        let mut out = frame[..payload_at].to_vec();
        let frame_len = (FRAME_FIXED_BODY_BYTES + payload.len()) as u32;
        out[8..12].copy_from_slice(&frame_len.to_be_bytes());
        out[29..33].copy_from_slice(&(payload.len() as u32).to_be_bytes());
        out.extend_from_slice(&payload);
        let checksum = *blake3::hash(&out).as_bytes();
        out.extend_from_slice(&checksum);
        out
    }

    /// #554: an old node reading a newer cluster's log used to call it
    /// corrupt. A command kind it does not know, under a valid checksum, is
    /// a newer release; garbage under a valid checksum is still corruption.
    #[test]
    fn an_unknown_command_kind_is_a_newer_release_not_corruption() {
        let unchanged = reframed(|_| {});
        assert!(matches!(
            parse_frame(&unchanged, 0),
            FrameParse::Complete { .. }
        ));

        let newer = reframed(|payload| payload[..2].copy_from_slice(&999u16.to_be_bytes()));
        match parse_frame(&newer, 0) {
            FrameParse::Newer(reason) => {
                assert!(reason.contains("unknown command kind tag 999"), "{reason}")
            }
            other => panic!("expected Newer, got {}", describe(&other)),
        }

        let garbage = reframed(|payload| payload.truncate(5));
        assert!(
            matches!(parse_frame(&garbage, 0), FrameParse::Corrupt(_)),
            "a truncated payload is damage, not a newer release"
        );
    }

    /// #706: a wrapper whose actor, peer or subject tag this build does not
    /// know was written by a later level, and the log reports it as a newer
    /// release, not as corruption - as it does an unknown kind. (The previous
    /// release reaches the same report earlier, at kind 40 itself: see
    /// `an_older_voter_reads_the_attributed_kind_as_a_newer_format`.)
    #[test]
    fn an_attributed_entry_with_a_newer_tag_is_a_newer_release_not_corruption() {
        use crate::command::{Attribution, CommandActor};
        let command = MetadataCommand::Attributed {
            attribution: Attribution {
                actor: CommandActor::Anonymous,
                peer: None,
                vouched_by: 1,
                recorded_at_ms: 2,
            },
            subject: Box::new(MetadataCommand::SetFeatureLevel {
                env: crate::command::CommandEnvelope {
                    request_id: Uuid::from_u128(1),
                    issued_at_ms: 3,
                },
                feature_level: 4,
            }),
        };
        // The unchanged entry is a complete frame.
        assert!(matches!(
            parse_frame(&reframed_with(&command, |_| {}), 0),
            FrameParse::Complete { .. }
        ));
        // kind 2, actor 1, peer 1, vouched 8, at 8: then the subject tag.
        for (at, what) in [(2, "actor"), (3, "peer"), (2 + 1 + 1 + 8 + 8, "subject")] {
            let newer = reframed_with(&command, |bytes| bytes[at] = 0x7f);
            match parse_frame(&newer, 0) {
                FrameParse::Newer(reason) => {
                    assert!(reason.contains("attribution"), "{what}: {reason}")
                }
                other => panic!("{what}: expected Newer, got {}", describe(&other)),
            }
        }
    }

    /// A membership with a joint-config marker this build does not know
    /// (only 1 exists) was written by a newer release: newer, not corrupt,
    /// in a log frame and wherever else a membership is decoded (#743).
    #[test]
    fn an_unknown_joint_marker_in_a_membership_is_newer() {
        let mut payload = MetaMembership {
            voters: vec![MetaNodeId(1)],
            learners: Vec::new(),
            joint_outgoing: Some(vec![MetaNodeId(2)]),
        }
        .encode()
        .unwrap();
        let single = MetaMembership {
            voters: vec![MetaNodeId(1)],
            learners: Vec::new(),
            joint_outgoing: None,
        }
        .encode()
        .unwrap();
        // The joint config appends its marker right after the single one.
        assert_eq!(payload[single.len()], 1, "the joint marker moved");
        payload[single.len()] = 0x7f;
        let error = MetaMembership::decode(&payload).unwrap_err();
        assert_eq!(
            error,
            CodecError::UnknownTag {
                what: "joint marker",
                tag: 0x7f
            }
        );
        assert!(super::super::is_newer_format(&error));

        let entry = MetaLogEntry {
            term: 1,
            index: 1,
            payload: MetaLogPayload::Membership(MetaMembership {
                voters: vec![MetaNodeId(1)],
                learners: Vec::new(),
                joint_outgoing: Some(vec![MetaNodeId(2)]),
            }),
        };
        let mut frame = entry.encode_frame().unwrap();
        let payload_at = FRAME_PREFIX_BYTES + FRAME_FIXED_BODY_BYTES - CHECKSUM_LEN;
        frame[payload_at + single.len()] = 0x7f;
        let checksum_at = frame.len() - CHECKSUM_LEN;
        let checksum = *blake3::hash(&frame[..checksum_at]).as_bytes();
        frame[checksum_at..].copy_from_slice(&checksum);
        match parse_frame(&frame, 0) {
            FrameParse::Newer(reason) => {
                assert!(reason.contains("unknown joint marker tag 127"), "{reason}")
            }
            other => panic!("expected Newer, got {}", describe(&other)),
        }
    }

    fn describe(parse: &FrameParse) -> String {
        match parse {
            FrameParse::Complete { .. } => "Complete".into(),
            FrameParse::Torn => "Torn".into(),
            FrameParse::Corrupt(reason) => format!("Corrupt({reason})"),
            FrameParse::Newer(reason) => format!("Newer({reason})"),
        }
    }
}

#[cfg(test)]
mod tail_durability_tests {
    //! What an open log accepts must be on the disk (#727).
    //!
    //! A voter counts every entry its log holds when it opens: it reports the
    //! last index in elections and to its leader. A process that died between
    //! a write and its fsync, or whose fsync failed, leaves entries that read
    //! back and are not on the disk.
    use super::*;
    use vtop_log::env::{DirEntryInfo, Storage, StorageFile};
    use vtop_log::sim::{FaultPlan, SimStorage, TraceKind};

    const DIR: &str = "/n1";

    fn cluster() -> Uuid {
        Uuid::from_u128(0x727)
    }

    fn sim() -> (SimStorage, Env) {
        let sim = SimStorage::new();
        sim.create_dir_all(Path::new(DIR));
        let env = sim.env(0x727);
        (sim, env)
    }

    fn open(env: &Env) -> MetaLog {
        MetaLog::open_in(env, DIR, cluster(), MetaLogConfig::default()).unwrap()
    }

    fn blank(index: u64) -> MetaLogEntry {
        MetaLogEntry {
            term: 1,
            index,
            payload: MetaLogPayload::Blank,
        }
    }

    fn chunk() -> PathBuf {
        Path::new(DIR).join(chunk_file_name(1))
    }

    fn power_loss(sim: &SimStorage) {
        sim.crash();
        sim.reboot();
    }

    /// The process is killed after an append's write and before its fsync.
    /// The next one reads the entry back, so it must make it durable before
    /// it counts it: a power loss must not take it away again.
    #[test]
    fn an_entry_a_killed_process_left_unsynced_is_durable_once_the_log_is_open() {
        let (sim, env) = sim();
        let mut log = open(&env);
        log.append(&[blank(1)]).unwrap();
        drop(log);
        // The killed process's last write.
        let mut file = env.storage.open(&chunk(), OpenMode::ReadWrite).unwrap();
        file.seek(SeekFrom::End(0)).unwrap();
        file.write_all(&blank(2).encode_frame().unwrap()).unwrap();
        drop(file);

        let restarted = open(&env);
        assert_eq!(restarted.last_index(), Some(2), "precondition: it reads");
        drop(restarted);
        power_loss(&sim);
        assert_eq!(
            open(&env).last_index(),
            Some(2),
            "an entry the open log counted was lost in a power loss"
        );
    }

    /// Killed one step earlier: the chunk is on the disk and its directory
    /// entry is not. Entries appended to it later are only as durable as the
    /// file's name.
    #[test]
    fn a_chunk_a_killed_process_left_unpublished_is_durable_once_the_log_is_open() {
        let (sim, env) = sim();
        let mut file = env.storage.open(&chunk(), OpenMode::CreateNew).unwrap();
        file.write_all(&encode_chunk_header(cluster(), 1)).unwrap();
        file.sync_data().unwrap();
        drop(file);

        let mut restarted = open(&env);
        restarted.append(&[blank(1)]).unwrap();
        drop(restarted);
        power_loss(&sim);
        assert_eq!(
            open(&env).last_index(),
            Some(1),
            "an acknowledged entry went with its chunk's directory entry"
        );
    }

    /// After a failed fsync the bytes read back, are not on the disk, and a
    /// later fsync of the file can succeed without writing them (Linux marks
    /// the pages clean). So the append that failed takes them back out, and a
    /// restarted process does not find an entry nobody acknowledged.
    #[test]
    fn an_append_whose_fsync_failed_leaves_nothing_for_the_next_open() {
        let (sim, env) = sim();
        let mut log = open(&env);
        log.append(&[blank(1)]).unwrap();
        // Open, seek, write, fsync.
        let fsync = sim.op_count() + 3;
        sim.set_fault(FaultPlan::FailOp {
            op: fsync,
            kind: std::io::ErrorKind::Other,
        });
        log.append(&[blank(2)]).unwrap_err();
        assert!(
            sim.trace()
                .iter()
                .any(|entry| entry.index == fsync && entry.kind == TraceKind::HandleSyncData),
            "precondition: the fsync is what failed"
        );
        log.append(&[blank(2)]).unwrap_err();
        drop(log);
        sim.set_fault(FaultPlan::None);
        assert_eq!(
            open(&env).last_index(),
            Some(1),
            "the refused entry must not come back at the next open"
        );
    }

    /// A disk on which another process writes `after` over the chunk, just
    /// before it is first opened for writing.
    struct WrittenMeanwhile {
        disk: std::sync::Arc<dyn Storage>,
        after: std::sync::Mutex<Option<Vec<u8>>>,
    }

    fn put(disk: &dyn Storage, bytes: &[u8]) {
        let mut file = disk.open(&chunk(), OpenMode::CreateAppend).unwrap();
        file.set_len(0).unwrap();
        file.write_all(bytes).unwrap();
        file.sync_data().unwrap();
    }

    impl Storage for WrittenMeanwhile {
        fn open(&self, path: &Path, mode: OpenMode) -> std::io::Result<Box<dyn StorageFile>> {
            if mode == OpenMode::ReadWrite && path == chunk() {
                if let Some(after) = self.after.lock().unwrap().take() {
                    put(&*self.disk, &after);
                }
            }
            self.disk.open(path, mode)
        }
        fn read(&self, path: &Path) -> std::io::Result<Vec<u8>> {
            self.disk.read(path)
        }
        fn rename(&self, from: &Path, to: &Path) -> std::io::Result<()> {
            self.disk.rename(from, to)
        }
        fn remove_file(&self, path: &Path) -> std::io::Result<()> {
            self.disk.remove_file(path)
        }
        fn exists(&self, path: &Path) -> std::io::Result<bool> {
            self.disk.exists(path)
        }
        fn read_dir(&self, path: &Path) -> std::io::Result<Vec<DirEntryInfo>> {
            self.disk.read_dir(path)
        }
        fn sync_dir(&self, path: &Path) -> std::io::Result<()> {
            self.disk.sync_dir(path)
        }
    }

    /// A second process is started on the directory of a running node. The
    /// running one appends, ends an append that was half written, or replaces
    /// an entry, after the second one has read the chunk. What it acknowledged
    /// stays.
    #[test]
    fn a_second_process_takes_back_nothing_the_running_one_wrote() {
        let holding = |entries: &[MetaLogEntry]| {
            let (_, env) = sim();
            open(&env).append(entries).unwrap();
            env.storage.read(&chunk()).unwrap()
        };
        let one = holding(&[blank(1)]);
        let two = holding(&[blank(1), blank(2)]);
        let newer = MetaLogEntry {
            term: 2,
            ..blank(2)
        };
        let replaced = holding(&[blank(1), newer]);
        assert_eq!(two.len(), replaced.len(), "precondition");
        for (case, before, after) in [
            ("an append", &one[..], &two),
            ("the end of an append", &two[..two.len() - 5], &two),
            ("an entry replaced", &two[..], &replaced),
        ] {
            let (sim, env) = sim();
            put(&*env.storage, before);
            env.storage.sync_dir(Path::new(DIR)).unwrap();
            let shared = Env {
                storage: std::sync::Arc::new(WrittenMeanwhile {
                    disk: std::sync::Arc::clone(&env.storage),
                    after: std::sync::Mutex::new(Some(after.clone())),
                }),
                ..env.clone()
            };
            let second = MetaLog::open_in(&shared, DIR, cluster(), MetaLogConfig::default());
            power_loss(&sim);
            let held = env.storage.read(&chunk()).unwrap();
            assert!(&held == after, "LOST: {case}");
            let refused = second.err().map(|error| error.to_string());
            assert!(
                refused.is_some_and(|error| error.contains("another process")),
                "{case}"
            );
            assert_eq!(open(&env).last_index(), Some(2), "{case}");
        }
    }
}
