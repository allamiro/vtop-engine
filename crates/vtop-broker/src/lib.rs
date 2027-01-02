//! Native VTOP broker with a bounded TLS transport.
//!
//! Single-node produce acknowledgements use the local `Fsync` durability
//! boundary. When configured with a [`replication::ReplicaSet`], `Quorum`
//! produce waits for a majority of locally durable replica acks, advances the
//! [`replication::ClusterCommittedOffset`], and propagates that high-water mark
//! so fetch never exposes records above the quorum-committed point.
//!
//! When [`group_commit::GroupCommitConfig`] is attached, concurrent producer
//! sessions share one append + local durability / quorum barrier per sealed
//! commit group instead of fsyncing and replicating per request.
//!
//! [`memory_budget::MemoryBudgetPool`] enforces explicit byte ceilings for
//! produce, fetch-response queues, and (with networked replicas) follower
//! inflight / catch-up buffers. Overload fails closed with retryable
//! `Overloaded` — never by silently dropping accepted records.
//!
//! Range leadership is gated by a metadata-issued lease view
//! ([`MetaFencingEpoch`]): the broker holds the epoch it was granted and, on
//! every produce/fetch, locks that shared view while validating and mutating
//! storage. Observers publish grants and releases into the same handle; a
//! newer grant or a release fences the prior leaseholder before the next
//! durable append can complete.
//!
//! Stage-7 consumer checkpoints use an optional shared [`GroupCheckpointStore`]
//! backed by the deterministic metadata state machine. Commit/fetch cursor
//! requests validate lineage against that store; membership join/leave/assign
//! remain metadata commands (Raft-proposed in later wiring).

// A line that cannot be written must not panic: see `vtop_log::print`.
#![cfg_attr(not(test), deny(clippy::print_stderr, clippy::print_stdout))]

mod accept;
pub mod committed_floor;
pub mod compare_replicas;
pub mod confirmed_positions;
pub mod fencing_epochs;
pub mod group_commit;
pub mod inherited;
pub mod journal_fill;
pub mod kept_dispute;
pub mod lease_term;
pub mod log_health;
pub mod memory_budget;
pub mod missing_records;
pub mod produce_phases;
pub mod replication;
pub mod retention_stats;
pub mod server_metrics;
mod shorten;
#[cfg(test)]
mod without_stderr;

use crate::group_commit::{GroupCommitConfig, GroupCommitCoordinator, GroupStage, QueuedProduce};
use crate::journal_fill::JournalFill;
use crate::lease_term::{LeaseClock, LeaseStanding, LeaseTerm, LeaseTerms};
use crate::log_health::{LogFailing, LogHealth, LogRead, LogRole};
use crate::memory_budget::{reject_message, BudgetReservation, ConnectionBudget};
use crate::produce_phases::ProducePhase;
use crate::replication::network::{CatchUpRead, PlaintextExposure};
use crate::replication::{ClusterCommittedOffset, ReplicaSet};

pub use crate::group_commit::{FlushReason, GroupCommitMetrics, GroupCommitSample};
pub use crate::memory_budget::{
    BudgetRejectReason, MemoryBudgetConfig, MemoryBudgetMetrics, MemoryBudgetPool, OverloadAction,
};
pub use crate::server_metrics::{
    LatencySnapshot, RequestKind, RequestOutcome, ServerMetrics, LATENCY_BUCKETS_MICROS,
};
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use std::collections::{BTreeMap, HashMap};
use std::io::{Read, Seek, SeekFrom, Write};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};
use std::time::{Duration, Instant};
use thiserror::Error;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{oneshot, Semaphore};
use tokio::task::JoinSet;
use tokio::time::timeout;
use tokio_rustls::TlsAcceptor;
use uuid::Uuid;
use vtop_log::env::{Env, OpenMode, Storage, StorageFile};
/// How many of a producer's newest records the log can still recognise when
/// they are sent again. What is older is refused, and reads as delivered, so a
/// caller that hands the broker several sets of a producer at once bounds them
/// by this (#596).
pub use vtop_log::PRODUCER_SEQUENCE_WINDOW;
use vtop_log::{AppendOutcome, Durability, LogRecord, SegmentSet};
use vtop_meta::{
    CommandEnvelope, MetaKey, MetaStateMachine, MetaValue, MetadataCommand, MetadataError,
    MetadataResponse,
};
use vtop_protocol::{
    encode_frame, read_frame, write_frame, ClientHello, CommitCursorResponse, CommittedHwmUpdate,
    Durability as WireDurability, ErrorCode, ErrorResponse, FetchCursorResponse, FetchResponse,
    FetchedRecord, LineageCursor, Message, ProduceOutcome, ProduceRecord, ProduceResponse,
    ProtocolLimits, RangeIdentity, ReplicaAppendRequest, Role, ServerHello, WireFrame,
    ABSOLUTE_MAX_FRAME_BYTES, ABSOLUTE_MAX_RECORDS, DEFAULT_MAX_FRAME_BYTES, DEFAULT_MAX_RECORDS,
    PROTOCOL_MAJOR, PROTOCOL_MINOR,
};

/// The reserved producer identity of the promotion boundary marker (#240).
///
/// A marker is an ORDINARY v2 record — the attributes bit stays reserved,
/// because every shipped decoder reads a nonzero attributes as segment
/// corruption and the replica wire cannot carry the bit — so what makes a
/// record a marker is this identity alone: sixteen fixed bytes no real
/// producer can mint, spelled so a hexdump names itself. A marker's producer
/// epoch is the fencing epoch being promoted, which keeps the
/// per-(producer, epoch) sequence rule honest at sequence zero, and ONE
/// marker per epoch is the invariant that makes re-publishing the
/// idempotent-retry path rather than a second record.
pub const PROMOTION_MARKER_PRODUCER: Uuid = Uuid::from_bytes(*b"VTOP.PROMO.MARK1");

/// Whether a stored record belongs to the CONSUMER's view of the log, as
/// opposed to the replication plane's (#240).
///
/// Both fetch surfaces — the leader's wire mapping and the follower's —
/// must answer through this one predicate: the fault harness compares the
/// two views record-for-record across failovers, and a marker visible on
/// one side only would read as divergence. The predicate keys on the
/// stored producer identity, which is why the boundary marker exists only
/// on v2-format ranges — the v1 frame stores a producer id MERGED with the
/// epoch, and a merged identity can never equal the reserved constant.
pub fn consumer_visible(record: &LogRecord) -> bool {
    record.producer_id != PROMOTION_MARKER_PRODUCER
}

const EPOCH_MAGIC: &[u8; 8] = b"VTOPEPC1";
const EPOCH_VERSION: u16 = 1;
const EPOCH_HEADER_BYTES: u64 = 10;
const EPOCH_ENTRY_BYTES: u64 = 16 + 8 + 32;
const EPOCH_DOMAIN: &[u8] = b"vtop-producer-epoch-v1\0";
const MAX_EPOCH_JOURNAL_BYTES: u64 = 64 * 1024 * 1024;
const MAX_WINDOW_BYTES: u64 = vtop_protocol::MAX_WINDOW_BYTES as u64;

#[derive(Debug, Error)]
pub enum BrokerError {
    #[error("invalid broker configuration: {0}")]
    InvalidConfig(String),
    #[error("I/O error at {path}: {source}")]
    Io {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error("producer epoch journal is corrupt: {0}")]
    EpochJournalCorrupt(String),
    /// The fencing-epoch journal owes a write its disk refused, and nothing
    /// that depends on the history may go ahead (#727). Its own variant
    /// because the remedy is to try again: the journal catches up by itself
    /// once the disk takes the write.
    #[error("epoch history: {0}")]
    EpochHistoryBehind(String),
    /// The committed-floor file's own contract refusals — a regressing value
    /// or a poisoned handle (#240). Its own variant, not `InvalidConfig`,
    /// because the remedy differs: the floor is protection, never a liveness
    /// dependency, so the caller stops persisting and keeps serving rather
    /// than failing the request it was handling. Plain I/O failures on the
    /// file stay [`BrokerError::Io`], which names the path.
    #[error("committed-floor file: {0}")]
    CommittedFloor(String),
    /// The kept-dispute record beside the fencing-epoch journal (#635) is in
    /// a shape this build must not read as "no dispute": written by a newer
    /// release, or not a record at all. Plain I/O failures stay
    /// [`BrokerError::Io`].
    #[error("kept-dispute record: {0}")]
    KeptDispute(String),
    /// A boundary-marker publication that could not complete (#240): no
    /// replication to convince, a v1 range whose merged producer identity
    /// cannot carry the marker, a fence landing before publication, or a
    /// quorum that never acked. Its own variant because the caller — the
    /// promotion path — treats every one of these as "the boundary stays
    /// unpublished, retry or stand down", which is a different remedy from
    /// any storage or configuration failure.
    #[error("boundary marker: {0}")]
    BoundaryMarker(String),
    #[error("producer {producer_id} epoch {actual} is fenced by durable epoch {current}")]
    ProducerFenced {
        producer_id: Uuid,
        current: u64,
        actual: u64,
    },
    #[error(
        "refusing to truncate to offset {requested}: records below the cluster high-water mark {high_watermark} were acknowledged to producers"
    )]
    TruncationBelowAcknowledged { requested: u64, high_watermark: u64 },
    #[error(
        "refusing to truncate an unreplicated broker: every durable record here is acknowledged"
    )]
    TruncationWithoutReplication,
    #[error("TLS configuration error: {0}")]
    Tls(#[from] rustls::Error),
    #[error("protocol error: {0}")]
    Protocol(#[from] vtop_protocol::ProtocolError),
    #[error("server task failed: {}", vtop_meta::task_ended(.0.is_panic(), .0))]
    Task(#[from] tokio::task::JoinError),
    #[error("{0} timed out")]
    Timeout(&'static str),
    /// The peer spoke the other transport (#294 slice 6); named on both
    /// sides, see `vtop_meta::transport::cross_mode_refusal`.
    #[error("{0}")]
    CrossMode(String),
    /// A replica peer this node will not run a session with, or one that
    /// will not run one with this node (#634): the version handshake found
    /// it below the cluster's finalized feature level, or found no protocol
    /// in common. Its own variant because the remedy is an upgrade, not a
    /// retry or a configuration change.
    #[error("replica version: {0}")]
    ReplicaVersion(String),
    #[error("segment storage error: {0}")]
    Segment(#[from] vtop_log::LogError),
}

pub type BrokerResult<T> = Result<T, BrokerError>;

/// Which epoch each producer holds, appended and fsynced by
/// [`ProducerEpochJournal::accept`] before any record of a new epoch is
/// acknowledged.
///
/// A write the disk refuses does not switch the journal off (#727). The epoch
/// it carried is refused, retryably, and tried again with the next one. A
/// write that failed is cut out, and the next entry goes in its place. When
/// the cut fails too, or an fsync did, the whole journal is written to a new
/// file, from the epochs that were acknowledged, and renamed into place:
/// neither a partly written entry nor bytes that a failed fsync left only in
/// the page cache are ever built on. For the same reason the first open of a
/// process writes the journal anew: the process before may have died after
/// such a failure.
///
/// What protects nothing any more is removed while the replica runs: see
/// [`shorten`].
pub struct ProducerEpochJournal {
    env: Env,
    path: PathBuf,
    file: Box<dyn StorageFile>,
    /// The epochs whose entries the disk acknowledged.
    current: HashMap<Uuid, u64>,
    /// The epochs each producer held before its current one, oldest first.
    /// Only producers that had more than one are here.
    superseded: HashMap<Uuid, Vec<u64>>,
    /// The disk is known to have the file, and it ends with the last
    /// acknowledged entry. Otherwise the next write is the whole journal, to
    /// a new file.
    whole: bool,
    /// The file's last entry, while the file is as an earlier process left
    /// it: the only one whose write can have failed. It fences older epochs,
    /// and is admitted itself only once the journal is written anew.
    unconfirmed: Option<(Uuid, u64)>,
    /// The disk refused the last write.
    refused: Option<RefusedWrite>,
    /// `refused`, for a reader that must not wait for the journal's lock.
    refusing: Arc<AtomicBool>,
    /// How many entries the file has, for such a reader.
    entries: Arc<AtomicU64>,
    /// Only for files on the real filesystem, where a path names one file.
    handle: Option<Arc<EpochJournalHandle>>,
    /// The log stores each record's producer and epoch (v2), so an epoch 0,
    /// which fences nothing, needs no entry.
    log_names_producers: bool,
    /// The most bytes the file may have; less in a test.
    limit: u64,
    /// See [`shorten`].
    plan: shorten::Plan,
    /// Bytes of an unfinished last write this open cut off: a partial entry,
    /// or a partial header. Zero when the journal was whole.
    dropped_torn_bytes: u64,
}

/// A producer epoch write the disk refused, while it is waited out.
struct RefusedWrite {
    since: Instant,
    last_try: Option<Instant>,
    last_said: Instant,
    kind: std::io::ErrorKind,
    cause: String,
}

impl RefusedWrite {
    fn new(now: Instant, source: &std::io::Error) -> Self {
        Self {
            since: now,
            last_try: None,
            last_said: now,
            kind: source.kind(),
            cause: source.to_string(),
        }
    }

    /// Whether it is time to say again that epochs are refused.
    fn reminder_due(&mut self, now: Instant) -> bool {
        let due = now.saturating_duration_since(self.last_said) >= EPOCH_JOURNAL_REMINDER;
        if due {
            self.last_said = now;
        }
        due
    }
}

/// How often a producer epoch journal the disk refuses is written again,
/// after the first retry.
const EPOCH_JOURNAL_RETRY: Duration = Duration::from_secs(1);

/// How often the log says again that new producer epochs are refused, while
/// producers ask for them.
const EPOCH_JOURNAL_REMINDER: Duration = Duration::from_secs(300);

/// One open producer epoch journal, as the next open of its file sees it.
///
/// A role change opens the journal again while a call may still hold the
/// previous one. A retry through that one would rename an older journal over
/// the newer, so it must not write once the file is taken over. The new one
/// has to know whether the file was left whole, or it writes it anew.
struct EpochJournalHandle {
    /// Held for the length of a write, and of the open.
    taken_over: Mutex<bool>,
    whole: AtomicBool,
}

/// The newest open producer epoch journal of each file.
static OPEN_EPOCH_JOURNALS: Mutex<BTreeMap<PathBuf, Arc<EpochJournalHandle>>> =
    Mutex::new(BTreeMap::new());

fn check_epoch_header(header: &[u8; EPOCH_HEADER_BYTES as usize]) -> BrokerResult<()> {
    if &header[..8] != EPOCH_MAGIC {
        return Err(BrokerError::EpochJournalCorrupt(
            "journal magic mismatch".to_owned(),
        ));
    }
    let version = u16::from_be_bytes(header[8..].try_into().expect("two bytes"));
    if version != EPOCH_VERSION {
        return Err(BrokerError::EpochJournalCorrupt(format!(
            "unsupported journal version {version}"
        )));
    }
    Ok(())
}

/// What the whole entries of a producer epoch journal say, taken in the order
/// of the file.
#[derive(Default)]
struct EpochTable {
    current: HashMap<Uuid, u64>,
    superseded: HashMap<Uuid, Vec<u64>>,
    last: Option<(Uuid, u64)>,
}

impl EpochTable {
    fn take(&mut self, index: u64, entry: &[u8; EPOCH_ENTRY_BYTES as usize]) -> BrokerResult<()> {
        let producer_id = Uuid::from_slice(&entry[..16]).map_err(|error| {
            BrokerError::EpochJournalCorrupt(format!("entry {index} UUID: {error}"))
        })?;
        let epoch = u64::from_be_bytes(entry[16..24].try_into().expect("eight bytes"));
        let expected = epoch_checksum(producer_id, epoch);
        if expected.as_bytes() != &entry[24..] {
            return Err(BrokerError::EpochJournalCorrupt(format!(
                "entry {index} checksum mismatch"
            )));
        }
        let previous = self.current.insert(producer_id, epoch);
        if previous.is_some_and(|value| epoch <= value) {
            return Err(BrokerError::EpochJournalCorrupt(format!(
                "entry {index} does not advance producer {producer_id}"
            )));
        }
        if let Some(previous) = previous {
            self.superseded
                .entry(producer_id)
                .or_default()
                .push(previous);
        }
        self.last = Some((producer_id, epoch));
        Ok(())
    }
}

impl ProducerEpochJournal {
    /// Every producer and epoch that the journal in `file` names. Changes
    /// nothing: an unfinished last write, which a start of the node cuts off,
    /// is passed over.
    pub(crate) fn known_producers(
        file: &mut dyn StorageFile,
        path: &Path,
    ) -> BrokerResult<Vec<(Uuid, u64)>> {
        let io = |source| io_error(path, source);
        let len = file.len().map_err(io)?;
        if len > MAX_EPOCH_JOURNAL_BYTES {
            return Err(BrokerError::EpochJournalCorrupt(format!(
                "journal is {len} bytes; maximum is {MAX_EPOCH_JOURNAL_BYTES}"
            )));
        }
        if len < EPOCH_HEADER_BYTES {
            return Ok(Vec::new());
        }
        let mut file = std::io::BufReader::new(file);
        let mut header = [0_u8; EPOCH_HEADER_BYTES as usize];
        file.read_exact(&mut header).map_err(io)?;
        check_epoch_header(&header)?;
        let mut table = EpochTable::default();
        let mut entry = [0_u8; EPOCH_ENTRY_BYTES as usize];
        for index in 0..(len - EPOCH_HEADER_BYTES) / EPOCH_ENTRY_BYTES {
            file.read_exact(&mut entry).map_err(io)?;
            table.take(index, &entry)?;
        }
        let superseded = table
            .superseded
            .into_iter()
            .flat_map(|(producer, epochs)| epochs.into_iter().map(move |epoch| (producer, epoch)));
        Ok(superseded.chain(table.current).collect())
    }

    /// Open the journal at `path` for a replica of this process. The handle
    /// that held it before writes no more.
    pub fn open(path: impl AsRef<Path>) -> BrokerResult<Self> {
        let handle = Arc::new(EpochJournalHandle {
            taken_over: Mutex::new(false),
            whole: AtomicBool::new(false),
        });
        // Held until the file is recovered, so opens of one path that overlap
        // queue behind each other and behind a write under way. It cannot
        // deadlock. This one is free: nobody else has the handle yet. The
        // registry is locked for the insert only, and nobody waits for a
        // handle while holding it. The one lock waited for with this one held
        // is the previous handle's, and every wait goes to an older handle: a
        // writer holds its own and waits for none. An error or a panic below
        // releases it, with the handle still not marked whole.
        let _recovering = handle
            .taken_over
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let previous = OPEN_EPOCH_JOURNALS
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(path.as_ref().to_path_buf(), Arc::clone(&handle));
        let left_whole = previous.is_some_and(|previous| {
            // Waits for a write under way, so the open below reads it.
            let mut taken_over = previous
                .taken_over
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            *taken_over = true;
            // A panic in the middle of a write leaves nothing to rely on.
            !previous.taken_over.is_poisoned() && previous.whole.load(Ordering::SeqCst)
        });
        let mut journal = Self::open_over(&Env::real(), path, left_whole)?;
        journal.handle = Some(Arc::clone(&handle));
        journal.set_whole(journal.whole);
        Ok(journal)
    }

    /// Open the journal, cutting off an unfinished last write (#727).
    ///
    /// [`Self::accept`] admits an epoch only once its whole entry is written
    /// AND fsynced, and one that fails is cut out or the file replaced, so
    /// nothing is ever appended after a fragment. A trailing fragment shorter
    /// than one entry is therefore what is left of an `accept` that returned
    /// an error: no producer was told that epoch was admitted, and no record
    /// of it was acknowledged. Cutting it off loses nothing. The same holds
    /// for a file shorter than the header whose bytes are the start of the
    /// header: the header is fsynced before the first open returns, so no
    /// entry was ever written after it.
    ///
    /// Before this, the fragment was refused as corruption. A node whose disk
    /// filled during an `accept` could then never start again: in the 7-day
    /// soak (#727) data-1 stayed down for 6.5 days on "journal has a torn
    /// epoch entry at byte 4042" after a 300 s disk-full fault.
    ///
    /// Still refused: a bad magic or version, a whole entry whose checksum
    /// does not match, an entry that does not advance its producer, and a
    /// journal over the size cap (`accept` checks the cap for the whole entry
    /// before it writes, so a fragment cannot take the file over it). A
    /// crash that only cuts a write short produces none of them. One that
    /// leaves a whole last entry of zeros can (a filesystem that persisted
    /// the file's new size but not its data, after an `accept` whose fsync
    /// failed); that entry was never acknowledged either, but it reads the
    /// same as damage, so it is refused rather than guessed at. A whole
    /// entry is validated before anything is cut, so a journal that is
    /// refused is left as found.
    ///
    /// The journal is then written anew, to a new file, unless this open
    /// created it: what reads back may be in the page cache only, or behind a
    /// rename that no directory fsync confirmed. That is one write of the
    /// whole journal (64 MiB at most, 56 bytes an entry), two fsyncs and a
    /// rename, once per process start and range; [`Self::open`] skips it at a
    /// role change. If the disk refuses it, the journal opens all the same
    /// and the write is owed.
    pub fn open_in(env: &Env, path: impl AsRef<Path>) -> BrokerResult<Self> {
        Self::open_over(env, path, false)
    }

    /// [`Self::open_in`]. `left_whole`: an earlier handle of this process left
    /// the file whole.
    fn open_over(env: &Env, path: impl AsRef<Path>, left_whole: bool) -> BrokerResult<Self> {
        let path = path.as_ref().to_path_buf();
        let mut file = env
            .storage
            .open(&path, OpenMode::CreateAppend)
            .map_err(|source| io_error(&path, source))?;
        let mut len = file.len().map_err(|source| io_error(&path, source))?;
        if len > MAX_EPOCH_JOURNAL_BYTES {
            return Err(BrokerError::EpochJournalCorrupt(format!(
                "journal is {len} bytes; maximum is {MAX_EPOCH_JOURNAL_BYTES}"
            )));
        }
        let mut dropped_torn_bytes = 0;
        if len > 0 && len < EPOCH_HEADER_BYTES {
            let mut partial = vec![0_u8; len as usize];
            file.seek(SeekFrom::Start(0))
                .and_then(|_| file.read_exact(&mut partial))
                .map_err(|source| io_error(&path, source))?;
            if !epoch_journal_header().starts_with(&partial) {
                return Err(BrokerError::EpochJournalCorrupt(format!(
                    "truncated journal header: {len} bytes that are not the start of a \
                     producer epoch journal header"
                )));
            }
            cut_unfinished_write(env, file.as_mut(), &path, 0)?;
            vtop_log::stderr_line!("warning: {}", torn_header_warning(&path, len));
            dropped_torn_bytes = len;
            len = 0;
        }
        let created = len == 0;
        if created {
            file.seek(SeekFrom::Start(0))
                .and_then(|_| file.write_all(&epoch_journal_header()))
                .and_then(|()| file.sync_data())
                .map_err(|source| io_error(&path, source))?;
            sync_parent(env.storage.as_ref(), &path)?;
            len = EPOCH_HEADER_BYTES;
        }
        file.seek(SeekFrom::Start(0))
            .map_err(|source| io_error(&path, source))?;
        let mut header = [0_u8; EPOCH_HEADER_BYTES as usize];
        file.read_exact(&mut header)
            .map_err(|source| io_error(&path, source))?;
        check_epoch_header(&header)?;

        let payload_len = len - EPOCH_HEADER_BYTES;
        let torn = payload_len % EPOCH_ENTRY_BYTES;
        let entries = payload_len / EPOCH_ENTRY_BYTES;
        let mut table = EpochTable::default();
        let mut entry = [0_u8; EPOCH_ENTRY_BYTES as usize];
        let whole = created || (left_whole && torn == 0);
        let mut found = header.to_vec();
        for index in 0..entries {
            file.read_exact(&mut entry)
                .map_err(|source| io_error(&path, source))?;
            if !whole {
                found.extend_from_slice(&entry);
            }
            table.take(index, &entry)?;
        }
        let EpochTable {
            current,
            superseded,
            last,
        } = table;
        if torn > 0 {
            // Cut from the FILE, not only skipped in memory: the next accept
            // would otherwise land after the fragment, misaligning every
            // entry from then on, and the open after that would refuse a
            // journal this one had recovered. FencingEpochJournal applies
            // the same rule to its own torn tail.
            let whole_end = EPOCH_HEADER_BYTES + entries * EPOCH_ENTRY_BYTES;
            cut_unfinished_write(env, file.as_mut(), &path, whole_end)?;
            vtop_log::stderr_line!(
                "warning: {}",
                torn_entry_warning(&path, whole_end, torn, entries)
            );
            dropped_torn_bytes = torn;
        }
        file.seek(SeekFrom::End(0))
            .map_err(|source| io_error(&path, source))?;
        let mut journal = Self {
            env: env.clone(),
            path,
            file,
            current,
            superseded,
            whole,
            unconfirmed: last.filter(|_| !whole),
            refused: None,
            refusing: Arc::new(AtomicBool::new(false)),
            entries: Arc::new(AtomicU64::new(entries)),
            handle: None,
            log_names_producers: false,
            limit: MAX_EPOCH_JOURNAL_BYTES,
            plan: shorten::Plan::default(),
            dropped_torn_bytes,
        };
        if !whole {
            match journal.replace_file(&found) {
                Ok(()) => {}
                Err(BrokerError::Io { source, .. }) => {
                    vtop_log::stderr_line!(
                        "warning: producer epoch journal {} could not be written anew at the \
                         start ({source}). The node starts. Until the write succeeds it refuses \
                         new producers and new epochs, and the producer whose epoch the journal \
                         took last. It tries again with the next of them, about once a second. \
                         If the disk is full, free space, then wait: no restart is needed (#727)",
                        journal.path.display()
                    );
                    journal.refused = Some(RefusedWrite::new(Instant::now(), &source));
                    journal.refusing.store(true, Ordering::SeqCst);
                }
                Err(problem) => return Err(problem),
            }
        }
        // What a pass of [`shorten`] left that a crash or a role change ended.
        // Usually there is none.
        let _ = env
            .storage
            .remove_file(&shorten::scratch_beside(&journal.path));
        Ok(journal)
    }

    fn set_whole(&mut self, whole: bool) {
        self.whole = whole;
        if !whole {
            self.spoil_the_shorter();
        }
        if let Some(handle) = &self.handle {
            handle.whole.store(whole, Ordering::SeqCst);
        }
    }

    /// Bytes of an unfinished last write this open cut off (#727); zero when
    /// the journal was whole.
    pub fn dropped_torn_bytes(&self) -> u64 {
        self.dropped_torn_bytes
    }

    pub fn current(&self, producer_id: Uuid) -> Option<u64> {
        self.current.get(&producer_id).copied()
    }

    /// Every producer this journal has an entry of, with its current epoch: on a
    /// v1 range at least those whose records the log has.
    pub(crate) fn producers(&self) -> Vec<(Uuid, u64)> {
        self.current
            .iter()
            .map(|(producer, epoch)| (*producer, *epoch))
            .collect()
    }

    /// Fence older sessions before any record for a newer epoch can be acked.
    ///
    /// An epoch the journal holds needs no write, so it is admitted, and an
    /// older one fenced, whatever the disk does. A new one is an error until
    /// it is on disk.
    pub fn accept(&mut self, producer_id: Uuid, epoch: u64) -> BrokerResult<()> {
        match self.current(producer_id) {
            Some(current) if epoch < current => {
                return Err(BrokerError::ProducerFenced {
                    producer_id,
                    current,
                    actual: epoch,
                });
            }
            Some(current) if epoch == current => {
                if self.unconfirmed != Some((producer_id, epoch)) {
                    return Ok(());
                }
                return self.write(None);
            }
            Some(_) => {}
            None if epoch == 0 && self.log_names_producers => return Ok(()),
            None => {
                if self.take_back(producer_id) && epoch == 0 {
                    return Ok(());
                }
            }
        }
        self.write(Some((producer_id, epoch)))
    }

    /// Whether the disk refuses new epochs, as a flag the reader keeps.
    pub(crate) fn refusing(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.refusing)
    }

    /// How many entries the journal has, as a count the reader keeps.
    pub(crate) fn entries(&self) -> Arc<AtomicU64> {
        Arc::clone(&self.entries)
    }

    /// Try the disk again after it refused an epoch, without a new one. Only
    /// a producer that asks tries it otherwise, so after the last of them
    /// gave up the journal would count as refused long after there is room.
    /// Paced as every retry is, and nothing at all while none is owed.
    pub(crate) fn retry_refused(&mut self) {
        if self.refused.is_some() {
            // Refused again: `write` keeps the count and says so.
            let _ = self.write(None);
        }
    }

    /// Put `new` on disk, or only write what the journal holds.
    fn write(&mut self, new: Option<(Uuid, u64)>) -> BrokerResult<()> {
        let handle = self.handle.clone();
        let _ours = Self::not_taken_over(handle.as_deref(), &self.path)?;
        self.pace_retries()?;
        // An epoch in doubt is confirmed in a write of its own, before a new
        // one is taken. Written together, a rename that no directory fsync
        // confirmed would read back with the new one last, and the next
        // process would doubt that one only.
        let confirmed = match (self.unconfirmed, new) {
            (None, Some(_)) => Ok(()),
            _ => self.write_anew(None),
        };
        let written = confirmed.and_then(|()| match new {
            Some((producer_id, epoch)) if self.whole => self.append(producer_id, epoch),
            Some(_) => self.write_anew(new),
            None => Ok(()),
        });
        if let Err(BrokerError::Io { source, .. }) = &written {
            self.note_refusal(source);
        }
        written?;
        if let Some((producer_id, epoch)) = new {
            self.hold(producer_id, epoch);
        }
        if let Some(refused) = self.refused.take() {
            self.refusing.store(false, Ordering::SeqCst);
            vtop_log::stderr_line!(
                "producer epoch journal {} is written again, {} s after the disk first refused \
                 it; new producer epochs are taken again, with nothing to do (#727)",
                self.path.display(),
                refused.since.elapsed().as_secs()
            );
        }
        Ok(())
    }

    fn append(&mut self, producer_id: Uuid, epoch: u64) -> BrokerResult<()> {
        let len = self
            .file
            .len()
            .map_err(|source| io_error(&self.path, source))?;
        if len.saturating_add(EPOCH_ENTRY_BYTES) > self.limit {
            return Err(Self::at_its_ceiling());
        }
        let written = self.file.write_all(&epoch_entry(producer_id, epoch));
        let write_refused = written.is_err();
        let Err(source) = written.and_then(|()| self.file.sync_data()) else {
            return Ok(());
        };
        // Cut the entry, or the part of it that was written, out again, so
        // that a restart does not read back an epoch nobody was told is held.
        // A cut needs no space. The next entry then goes in its place, but
        // not after a failed fsync: the kernel may have dropped what it did
        // not write, and a later fsync would not say so.
        let cut = self
            .file
            .set_len(len)
            .and_then(|()| self.file.sync_data())
            .and_then(|()| self.file.seek(SeekFrom::Start(len)));
        if !write_refused || cut.is_err() {
            self.set_whole(false);
        }
        Err(io_error(&self.path, source))
    }

    /// Take an epoch whose entry is on disk as the producer's current one.
    fn hold(&mut self, producer_id: Uuid, epoch: u64) {
        self.entries.fetch_add(1, Ordering::SeqCst);
        self.also_for_the_shorter(producer_id, epoch);
        if let Some(previous) = self.current.insert(producer_id, epoch) {
            self.superseded
                .entry(producer_id)
                .or_default()
                .push(previous);
        }
    }

    fn at_its_ceiling() -> BrokerError {
        BrokerError::InvalidConfig(
            "producer epoch journal reached its explicit size ceiling".to_owned(),
        )
    }

    /// Refuse to write a file a later open took over. Until the guard is
    /// dropped no later open does.
    fn not_taken_over<'a>(
        handle: Option<&'a EpochJournalHandle>,
        path: &Path,
    ) -> BrokerResult<Option<MutexGuard<'a, bool>>> {
        let Some(handle) = handle else {
            return Ok(None);
        };
        let taken_over = handle
            .taken_over
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if *taken_over {
            return Err(io_error(
                path,
                std::io::Error::other(
                    "the producer epoch journal was opened again since, after a role change; \
                     this copy no longer writes it",
                ),
            ));
        }
        Ok(Some(taken_over))
    }

    /// While the disk refuses, let one write a second through.
    fn pace_retries(&mut self) -> BrokerResult<()> {
        let Some(refused) = self.refused.as_mut() else {
            return Ok(());
        };
        let now = Instant::now();
        if refused
            .last_try
            .is_none_or(|at| now.saturating_duration_since(at) >= EPOCH_JOURNAL_RETRY)
        {
            refused.last_try = Some(now);
            return Ok(());
        }
        Err(io_error(
            &self.path,
            std::io::Error::new(
                refused.kind,
                format!(
                    "the disk refused the last producer epoch ({}); the write is tried again \
                     about once a second",
                    refused.cause
                ),
            ),
        ))
    }

    fn note_refusal(&mut self, source: &std::io::Error) {
        self.refusing.store(true, Ordering::SeqCst);
        let now = Instant::now();
        let waited = match self.refused.as_mut() {
            None => {
                self.refused = Some(RefusedWrite::new(now, source));
                None
            }
            Some(refused) => {
                refused.kind = source.kind();
                refused.cause = source.to_string();
                if !refused.reminder_due(now) {
                    return;
                }
                Some(now.saturating_duration_since(refused.since).as_secs())
            }
        };
        vtop_log::stderr_line!(
            "warning: producer epoch journal {} could not be written ({source}). Producers \
             whose epoch it holds go on; a new producer or a new epoch is refused, and the write \
             is tried again with the next one, about once a second. If the disk is full, free \
             space, then wait: no restart is needed (#727){}",
            self.path.display(),
            waited.map_or_else(String::new, |waited| format!(
                ". The disk has refused it for {waited} s"
            ))
        );
    }

    /// Write every epoch that was acknowledged, and `new`, to a new file in
    /// the journal's place. A crash at any point leaves the old file or the
    /// new one, and the new one differs only by an epoch that was asked for.
    ///
    /// The one epoch the disk may not have before this write, `new` or the
    /// unconfirmed one, is the last entry: that is the one the next open
    /// doubts.
    fn write_anew(&mut self, new: Option<(Uuid, u64)>) -> BrokerResult<()> {
        // Every epoch, not only each producer's newest: a follower asks its
        // log about the older ones too (`newer_than`). The order between
        // producers says nothing; each producer's own epochs stay in order.
        let current = self.current.iter().map(|(id, epoch)| (*id, *epoch));
        let leaving = self.leaving().map(|producer| (producer, 0));
        let producers: BTreeMap<_, _> = current.chain(leaving).collect();
        let mut entries = Vec::new();
        for (producer, newest) in producers {
            let older = self.superseded.get(&producer).into_iter().flatten();
            entries.extend(older.chain([&newest]).map(|epoch| (producer, *epoch)));
        }
        if let Some(doubted) = self.unconfirmed {
            // Its producer's newest epoch, so that one's order stays.
            entries.retain(|entry| *entry != doubted);
            entries.push(doubted);
        }
        // `new` is counted when it is held.
        let held = entries.len() as u64;
        entries.extend(new);
        let len = EPOCH_HEADER_BYTES + entries.len() as u64 * EPOCH_ENTRY_BYTES;
        if len > self.limit {
            return Err(Self::at_its_ceiling());
        }
        let mut bytes = Vec::with_capacity(len as usize);
        bytes.extend_from_slice(&epoch_journal_header());
        for (producer, epoch) in entries {
            bytes.extend_from_slice(&epoch_entry(producer, epoch));
        }
        self.replace_file(&bytes)?;
        self.entries.store(held, Ordering::SeqCst);
        Ok(())
    }

    /// `bytes` to `<journal>.rewrite`, fsynced, renamed over the journal, and
    /// the directory fsynced.
    fn replace_file(&mut self, bytes: &[u8]) -> BrokerResult<()> {
        let mut name = self
            .path
            .file_name()
            .map(std::ffi::OsStr::to_os_string)
            .unwrap_or_default();
        name.push(".rewrite");
        let scratch = self.path.with_file_name(name);
        let storage = Arc::clone(&self.env.storage);
        let storage = storage.as_ref();
        storage
            .open(&scratch, OpenMode::CreateAppend)
            .and_then(|mut file| {
                file.set_len(0)?;
                file.seek(SeekFrom::Start(0))?;
                file.write_all(bytes)?;
                file.sync_data()
            })
            .and_then(|()| {
                // From the rename until the new file is open, `file` is one
                // that no name leads to. An error in between must not leave
                // it to the next append: the epoch would be acknowledged and
                // gone with the next open.
                self.set_whole(false);
                storage.rename(&scratch, &self.path)
            })
            .map_err(|source| {
                // What it took is space the log needs.
                let _ = storage.remove_file(&scratch);
                io_error(&self.path, source)
            })?;
        sync_parent(storage, &self.path)?;
        let mut file = storage
            .open(&self.path, OpenMode::CreateAppend)
            .map_err(|source| io_error(&self.path, source))?;
        file.seek(SeekFrom::End(0))
            .map_err(|source| io_error(&self.path, source))?;
        self.file = file;
        self.unconfirmed = None;
        self.set_whole(true);
        Ok(())
    }

    /// The epochs above `epoch` that this journal names for `producer_id`.
    pub(crate) fn newer_than(
        &self,
        producer_id: Uuid,
        epoch: u64,
    ) -> impl Iterator<Item = u64> + '_ {
        self.superseded
            .get(&producer_id)
            .into_iter()
            .flatten()
            .copied()
            .chain(self.current(producer_id))
            .filter(move |named| *named > epoch)
    }

    /// Record the epoch of a record a leader replicated. A journal that
    /// already names a newer one keeps it: it never goes back, so what a
    /// promoted follower admits is unchanged.
    ///
    /// An older epoch is not by itself a stale session. A follower that
    /// refills part of its log, after a cut or when it is behind, meets a
    /// producer's earlier epochs again, and refusing them would leave it
    /// behind for good (#727). The caller decides, with its log.
    pub(crate) fn follow(&mut self, producer_id: Uuid, epoch: u64) -> BrokerResult<()> {
        match self.accept(producer_id, epoch) {
            Err(BrokerError::ProducerFenced { .. }) => Ok(()),
            answer => answer,
        }
    }

    /// Whether an admission this journal gave `producer_id` at `epoch`
    /// earlier in the same flush still stands: the journal is still at
    /// `left_at`, the epoch the flush's first pass left it at, which `epoch`
    /// does not exceed. Then nothing outside that pass has moved the
    /// producer on since, and the only newer epoch it can have recorded is a
    /// later member of the same group, which comes after this one in queue
    /// order exactly as it would sent alone (#752, D6). A write the disk
    /// refused meanwhile, of another producer's epoch, changes none of that:
    /// the journal holds only epochs that were acknowledged. Anything else is
    /// judged afresh by [`Self::accept`], so no fence is ever skipped.
    fn still_admits(&self, producer_id: Uuid, epoch: u64, left_at: u64) -> bool {
        epoch <= left_at && self.current(producer_id) == Some(left_at)
    }
}

/// The ten header bytes every producer epoch journal starts with.
fn epoch_journal_header() -> [u8; EPOCH_HEADER_BYTES as usize] {
    let mut header = [0_u8; EPOCH_HEADER_BYTES as usize];
    header[..8].copy_from_slice(EPOCH_MAGIC);
    header[8..].copy_from_slice(&EPOCH_VERSION.to_be_bytes());
    header
}

/// Cut the journal back to `keep` bytes and make the cut durable: the file's
/// data and size, then its directory entry, so a crash right after the open
/// cannot bring the fragment back under a journal that has moved on.
fn cut_unfinished_write(
    env: &Env,
    file: &mut dyn StorageFile,
    path: &Path,
    keep: u64,
) -> BrokerResult<()> {
    file.set_len(keep)
        .and_then(|()| file.sync_data())
        .map_err(|source| io_error(path, source))?;
    sync_parent(env.storage.as_ref(), path)
}

/// The WARN an open prints when it cut a partial last entry (#727): what was
/// found, what the engine did, and what the operator should do.
fn torn_entry_warning(path: &Path, at: u64, dropped: u64, kept: u64) -> String {
    format!(
        "producer epoch journal {} ended in a partial entry ({dropped} bytes at byte {at}), \
         left by an epoch write that a crash or a full disk cut short. That write was never \
         acknowledged, so the node removed the {dropped} bytes, kept the {kept} whole {} \
         before them, and is starting normally; no producer epoch and no acknowledged record \
         is lost. Nothing to do, unless the disk is still full: then free space, or producers \
         cannot open new epochs (#727)",
        path.display(),
        if kept == 1 { "entry" } else { "entries" },
    )
}

/// The WARN an open prints when it found only the start of the header
/// (#727): the journal was being created when a crash or a full disk cut the
/// write short, so it never held an entry.
fn torn_header_warning(path: &Path, found: u64) -> String {
    format!(
        "producer epoch journal {} held only {found} of its {EPOCH_HEADER_BYTES} header bytes, \
         left by a creation that a crash or a full disk cut short. It never held an epoch, so \
         the node wrote the header again and is starting with an empty journal; nothing is \
         lost. Nothing to do, unless the disk is still full: then free space (#727)",
        path.display(),
    )
}

/// One entry: the producer, its epoch and their checksum.
fn epoch_entry(producer_id: Uuid, epoch: u64) -> Vec<u8> {
    let mut entry = Vec::with_capacity(EPOCH_ENTRY_BYTES as usize);
    entry.extend_from_slice(producer_id.as_bytes());
    entry.extend_from_slice(&epoch.to_be_bytes());
    entry.extend_from_slice(epoch_checksum(producer_id, epoch).as_bytes());
    entry
}

fn epoch_checksum(producer_id: Uuid, epoch: u64) -> blake3::Hash {
    let mut hasher = blake3::Hasher::new();
    hasher.update(EPOCH_DOMAIN);
    hasher.update(producer_id.as_bytes());
    hasher.update(&epoch.to_be_bytes());
    hasher.finalize()
}

pub(crate) fn storage_producer_id(producer_id: Uuid, epoch: u64) -> Uuid {
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"vtop-segment-v1-producer-epoch-namespace\0");
    hasher.update(producer_id.as_bytes());
    hasher.update(&epoch.to_be_bytes());
    let mut bytes = [0_u8; 16];
    bytes.copy_from_slice(&hasher.finalize().as_bytes()[..16]);
    Uuid::from_bytes(bytes)
}

/// Where the log of a leader begins and ends ([`LocalBroker::leader_bounds`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LeaderBounds {
    pub earliest: u64,
    pub high_watermark: u64,
    /// As [`LocalBroker::mark_waits`]: the high watermark is not the end.
    pub mark_waits: bool,
}

/// What a leader's log holds of one producer at one epoch.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ProducerProgress {
    /// The sequence the log takes next: every one below it is in the log.
    pub next: u64,
    /// Every sequence below it is as safe as an acknowledgement says: on a
    /// quorum below the committed mark, or on this leader's disk for a producer
    /// that asks for no more. Zero where the log cannot tell.
    pub acknowledged: u64,
}

/// Why a leader does not serve.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Refusal {
    pub(crate) code: ErrorCode,
    pub(crate) message: &'static str,
    /// The lease was not renewed in time, and this is where it stands.
    late: Option<LeaseStanding>,
}

impl Refusal {
    fn new(code: ErrorCode, message: &'static str) -> Self {
        Self {
            code,
            message,
            late: None,
        }
    }

    /// No renewal of the lease changes it.
    fn is_for_good(&self) -> bool {
        self.late.is_none()
    }
}

/// On-disk segment format the broker writes to.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum SegmentFormat {
    /// v1 frames cannot carry producer epochs, so each epoch is folded into
    /// a derived storage producer id.
    #[default]
    V1,
    /// v2 frames persist the producer epoch, so records land with their real
    /// producer identity and the log itself enforces epoch fencing.
    V2,
}

/// One sealed segment of a leader's range, snapshotted for transfer (#270).
///
/// Carries the primary path rather than open handles: sealed files are
/// immutable, so a path taken under the state lock can be read after it
/// drops, and the transfer plane's sibling-artifact naming stays owned by
/// `vtop_log::sealed_artifact_path`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SealedSegmentHandle {
    pub segment_id: Uuid,
    pub base_offset: u64,
    pub next_offset: u64,
    pub segment_path: std::path::PathBuf,
}

struct BrokerState {
    /// The range as a SEQUENCE of segments (#270), not one file: appends land
    /// on the tail and roll it at its configured bound, fetches cross
    /// sealed/active boundaries. Held as a set here — rather than the node
    /// swapping segments under the broker — because rolling happens INSIDE
    /// the append critical section, under the same lock as the fencing check
    /// and the fsync.
    segment: SegmentSet,
    producer_epochs: ProducerEpochJournal,
}

/// Shared metadata lease view for a range.
///
/// Observers publish grants ([`MetaFencingEpoch::set`]) and releases
/// ([`MetaFencingEpoch::clear_lease`]). Brokers lock this view for the
/// entire produce/fetch critical section so a concurrent revocation cannot
/// race past the fencing check into a durable append.
///
/// This handle is process-local: a Raft applied-state watcher (follow-up)
/// must drive [`MetaFencingEpoch::set`] / [`MetaFencingEpoch::clear_lease`]
/// from committed metadata on every node. Publication itself is monotonic so
/// out-of-order observer callbacks cannot rewind a fenced view.
#[derive(Clone, Debug)]
pub struct MetaFencingEpoch {
    state: Arc<Mutex<MetaLeaseState>>,
    /// `(fencing_epoch, lease_active)` as the last change left them, for
    /// [`Self::published`]. Written while `state` is held, and never held
    /// across anything but the copy, so reading it cannot wait for an append.
    published: Arc<Mutex<(u64, bool)>>,
    /// Replicated writes this view refused because the sender is not the
    /// node metadata names as the lease holder at the write's epoch (R8).
    /// Outside the mutex, so a scrape never waits on an append; shared by
    /// every clone, so the count survives a candidate's role changes, which
    /// rebuild the follower over the same view.
    refused_not_holder: Arc<AtomicU64>,
    /// Replicated writes refused because this view was inactive (#727).
    /// Shared and outside the mutex for the same reasons.
    refused_inactive: Arc<InactiveRefusals>,
    /// How long the epoch may be served, for the functions of a leader. A
    /// follower goes by its leader's epoch and never asks. Outside the mutex,
    /// so that a renewal does not wait for an append.
    terms: LeaseTerms,
    /// Whether this node found itself without acknowledged records while it led,
    /// and leaves the range to a replica that holds them.
    give_way: missing_records::GiveWay,
    /// Wakes the holder's agent for its next renewal. Keeps one call that nobody
    /// waited for.
    renewal: Arc<tokio::sync::Notify>,
}

/// See [`MetaFencingEpoch::writes_refused_view_inactive`].
#[derive(Debug, Default)]
struct InactiveRefusals {
    total: AtomicU64,
    /// Since the view was last active: the replica that refused, as its log
    /// names it, and how many writes. Taken when the view is active again.
    /// Locked after the view's state, never before it.
    since_active: Mutex<Option<(String, u64)>>,
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct MetaLeaseState {
    /// Latest metadata fencing epoch for the range (never rewound on release).
    pub(crate) fencing_epoch: u64,
    /// Whether a live lease currently exists. Release clears this without
    /// changing `fencing_epoch`.
    pub(crate) lease_active: bool,
    /// Highest epoch for which a release has been observed. Lets a release
    /// that arrives before its matching grant still win when the grant is
    /// applied later.
    released_through: u64,
    /// The node metadata named as holding the range's lease, and the epoch
    /// it holds it at: the newest such observation (R8). Metadata mints a
    /// fresh epoch for every grant and binds it to one holder
    /// (`vtop_meta::state`, `acquire_range_lease` and `grant_range_lease`),
    /// so an epoch names one writer, this node included. `None` until a lease
    /// read publishes one, which a static epoch from configuration never does.
    pub(crate) holder: Option<(u64, Uuid)>,
    /// Whether the epoch and its holder come from reads of the range's lease
    /// ([`MetaFencingEpoch::new_inactive`]) and not from the config. A
    /// replica over such a view takes no write at an epoch whose holder it
    /// has not read (R8).
    pub(crate) reads_the_lease: bool,
    /// Since when `lease_active` is false; `None` while it is true.
    pub(crate) inactive_since: Option<Instant>,
}

impl MetaLeaseState {
    fn deactivate(&mut self) {
        self.lease_active = false;
        self.inactive_since.get_or_insert_with(Instant::now);
    }
}

impl MetaFencingEpoch {
    /// Start with an active lease at `epoch` (fixed single-node / test default).
    pub fn new(epoch: u64) -> Self {
        Self {
            state: Arc::new(Mutex::new(MetaLeaseState {
                fencing_epoch: epoch,
                lease_active: true,
                released_through: 0,
                holder: None,
                reads_the_lease: false,
                inactive_since: None,
            })),
            published: Arc::new(Mutex::new((epoch, true))),
            refused_not_holder: Arc::default(),
            refused_inactive: Arc::default(),
            terms: LeaseTerms::of_the_config(),
            give_way: Default::default(),
            renewal: Arc::default(),
        }
    }

    /// Start with `epoch` as the monotonic floor but NO active lease.
    ///
    /// For processes whose authority arrives later — a lease agent's first
    /// successful acquisition — rather than from static configuration. Until
    /// a grant is published the broker fails closed: it refuses produce and
    /// reports itself fenced. The first [`Self::set`] at `epoch` or above
    /// activates the view. (`epoch` is only a floor; a grant below it is
    /// stale by definition and stays ignored.)
    ///
    /// The holder comes with the authority: a replica over such a view takes no
    /// write at an epoch until [`Self::observe_holder`] has named its holder
    /// (R8).
    pub fn new_inactive(epoch: u64) -> Self {
        Self {
            state: Arc::new(Mutex::new(MetaLeaseState {
                fencing_epoch: epoch,
                lease_active: false,
                released_through: 0,
                holder: None,
                reads_the_lease: true,
                inactive_since: Some(Instant::now()),
            })),
            published: Arc::new(Mutex::new((epoch, false))),
            refused_not_holder: Arc::default(),
            refused_inactive: Arc::default(),
            terms: LeaseTerms::of_a_lease(),
            give_way: Default::default(),
            renewal: Arc::default(),
        }
    }

    /// Reads the time from `clock` from here on, for tests.
    #[doc(hidden)]
    pub fn on_clock(mut self, clock: LeaseClock) -> Self {
        self.terms = self.terms.on(clock);
        self
    }

    /// Record how long `epoch` may be served: at every grant and renewal, and
    /// never for a lease that was only read. Does not wait for an append.
    pub fn observe_term(&self, epoch: u64, term: LeaseTerm) {
        self.terms.tell(epoch, term);
    }

    /// Where the holder of `epoch` stands against its deadline. For a leader
    /// only, and beside the epoch and the lease bit, not in their place.
    pub fn standing(&self, epoch: u64) -> LeaseStanding {
        self.terms.standing(epoch)
    }

    /// An operator named `node` as the leader of the range, or granted it the lease.
    /// This node votes for it also while it waits for a replica with the acknowledged
    /// records it lacks ([`missing_records`]). `None` once that no longer holds.
    pub fn an_operator_chose(&self, node: Option<Uuid>) {
        self.give_way.an_operator_chose(node);
    }

    /// The node of the last [`Self::an_operator_chose`], while this one waits.
    pub fn operators_choice(&self) -> Option<Uuid> {
        self.give_way.operators_choice()
    }

    /// An operator named this node as the leader although records may be missing, and
    /// it leads at `epoch`. It goes on when a replica that holds them comes back.
    pub fn loss_was_accepted(&self, epoch: u64) {
        self.give_way.loss_was_accepted(epoch);
    }

    /// The role of this node follows the lease, so another node can lead in its
    /// place. Without this a leader that lacks acknowledged records goes on and
    /// says so ([`missing_records`]).
    pub fn another_node_can_lead(&self) {
        self.give_way.another_node_can_lead();
    }

    /// Returns when a leader over this view stopped because it lacks acknowledged
    /// records. Its lease has to go back.
    pub async fn gave_way(&self) {
        self.give_way.gave_way().await;
    }

    /// How many requests a leader refused because its lease was not renewed in
    /// time.
    pub fn refused_past_the_deadline(&self) -> u64 {
        self.terms.refused()
    }

    pub(crate) fn count_refused_past_the_deadline(&self) {
        self.terms.count_refused();
    }

    /// Latest metadata fencing epoch (whether or not a lease is live).
    pub fn get(&self) -> u64 {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .fencing_epoch
    }

    /// Whether `epoch` is the one in force: from the configuration, or from a
    /// lease that was read and is live. Epoch 0 is the "no grant yet" sentinel.
    pub(crate) fn serves(&self, epoch: u64) -> bool {
        let state = self.lock();
        epoch > 0 && state.lease_active && state.fencing_epoch == epoch
    }

    /// Whether metadata currently records an active lease for the range.
    pub fn lease_active(&self) -> bool {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .lease_active
    }

    /// Non-blocking `(fencing_epoch, lease_active)`, for observation only
    /// (#224).
    ///
    /// `None` while a produce or fetch holds the lease view. That is not a
    /// rare window: the broker locks this for the *entire* critical section,
    /// fsync included, so a blocking read from a scrape handler would park a
    /// runtime worker behind a stalling disk — under precisely the failure an
    /// operator is scraping to diagnose. Concurrent scrapes would then occupy
    /// every worker and take the endpoint down with the disk.
    ///
    /// Both fields come from one lock acquisition so the caller can never
    /// observe an epoch from before a grant beside a lease bit from after it.
    pub fn try_snapshot(&self) -> Option<(u64, bool)> {
        let state = match self.state.try_lock() {
            Ok(state) => state,
            // A poisoned lock still holds a readable view, and the last known
            // fencing state of a broker whose append path panicked is more
            // useful than nothing.
            Err(std::sync::TryLockError::Poisoned(poisoned)) => poisoned.into_inner(),
            Err(std::sync::TryLockError::WouldBlock) => return None,
        };
        Some((state.fencing_epoch, state.lease_active))
    }

    /// `(fencing_epoch, lease_active)` as the last change left them, whoever
    /// holds the view: for a scrape (#727).
    ///
    /// [`Self::try_snapshot`] has no answer while an append holds the view,
    /// and on a busy leader most scrapes can meet one. Right after a promotion
    /// the gauge then kept its 0, and an alert took a range that was being
    /// written to for one without a leader. An append never changes the pair,
    /// so what stands here during one is what the append was admitted under.
    pub fn published(&self) -> (u64, bool) {
        *self
            .published
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// The node that holds the lease should renew it soon: see
    /// [`replication::LeaderLineage::ask_for_a_renewal`].
    pub fn ask_for_a_renewal(&self) {
        self.renewal.notify_one();
    }

    /// Until somebody asked for a renewal, or at once if that was since the last
    /// time this returned.
    pub async fn renewal_asked_for(&self) {
        self.renewal.notified().await;
    }

    /// Record a change for [`Self::published`]. Takes the state so that it is
    /// called with the view held, and changes are published in their order.
    fn publish(&self, state: &MetaLeaseState) {
        *self
            .published
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) =
            (state.fencing_epoch, state.lease_active);
    }

    /// Publish a metadata grant (including a steal that mints a newer epoch).
    ///
    /// Stale grants with a lower epoch than the view already knows are ignored
    /// so concurrent/retried observer callbacks cannot rewind fencing. A grant
    /// whose epoch was already released (possibly out of order) stays inactive.
    pub fn set(&self, epoch: u64) {
        // Printed with the view free again: the log must not hold up an append.
        if let Some((replica, line)) = self.activate(epoch) {
            vtop_meta::transport::warn_rate_limited(
                &format!("replica-view-active:{replica}"),
                &line,
            );
        }
    }

    /// [`Self::set`]. When this makes a view active that refused writes while
    /// it was not, returns the replica that refused them and what its log says
    /// now: the end of what the refusals reported (#727).
    fn activate(&self, epoch: u64) -> Option<(String, String)> {
        let mut state = self.lock();
        if epoch < state.fencing_epoch {
            return None;
        }
        state.fencing_epoch = epoch;
        let ended = if epoch > state.released_through {
            state.lease_active = true;
            state.inactive_since.take()
        } else {
            state.deactivate();
            None
        };
        self.publish(&state);
        let inactive_for = ended?.elapsed();
        let (replica, refused) = self
            .refused_inactive
            .since_active
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .take()?;
        let line = format!(
            "{replica}: its view of the range's lease is active again, at fencing epoch {epoch}, \
             after {inactive_for:.1?}. It refused {refused} replicated write(s) in that time. \
             If another node leads, that node sends it what it missed, with the next write at the \
             latest. If `vtop_broker_follower_below_catch_up_horizon` is 1 there for this replica, \
             it needs a rebuild instead (#727)"
        );
        Some((replica, line))
    }

    /// Locally suspend serving at `expected_epoch` WITHOUT recording a
    /// release.
    ///
    /// For a holder that cannot currently serve its own live lease — a
    /// verified promotion whose quorum probe transiently failed, say. The
    /// broker must stop accepting writes NOW, but the epoch is still this
    /// process's grant, and a successful retry must be able to reactivate it
    /// with [`Self::set`]. Using [`Self::clear_lease`] here would advance
    /// `released_through` past the epoch, turning that future reactivation
    /// into a permanent no-op: the broker would sit fenced under its own live
    /// lease until an external epoch change.
    ///
    /// A no-op for any other epoch: a stale suspension must not deactivate a
    /// newer grant.
    pub fn suspend(&self, expected_epoch: u64) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if state.fencing_epoch == expected_epoch {
            state.deactivate();
        }
        self.publish(&state);
    }

    /// Publish a metadata release for `expected_epoch`.
    ///
    /// The fencing epoch is retained when releasing the current epoch, but no
    /// leaseholder remains authorized. Releases always advance
    /// `released_through`, so a release that arrives before its grant still
    /// deactivates that epoch when the grant shows up. A release newer than
    /// the current view also advances/deactivates immediately: observing
    /// `clear_lease(n)` proves grant `n` already committed and fenced every
    /// older holder. A release for an older epoch than the current view does
    /// not deactivate a newer live lease.
    pub fn clear_lease(&self, expected_epoch: u64) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if expected_epoch > state.released_through {
            state.released_through = expected_epoch;
        }
        if state.fencing_epoch == expected_epoch {
            state.deactivate();
        } else if expected_epoch > state.fencing_epoch {
            state.fencing_epoch = expected_epoch;
            state.deactivate();
        }
        self.publish(&state);
    }

    /// Record that metadata names `holder` as holding the range's lease at
    /// `epoch` (R8), so a follower can refuse a replicated write at that
    /// epoch from any other node.
    ///
    /// Publish it BEFORE the grant ([`Self::set`]) that makes `epoch` the one
    /// this view serves. In that order no moment exists in which the view
    /// serves an epoch whose holder it has been told and not recorded; and a
    /// write at the previous epoch that arrives in between is refused as
    /// superseded, because metadata has already granted a newer one.
    ///
    /// Record this node's own leases too: a candidate follows again at the
    /// epoch it held, and there too only the holder may write, so nobody.
    ///
    /// Monotonic like the epoch: an observation for an epoch below the
    /// view's, or below the holder already recorded, is stale and ignored.
    pub fn observe_holder(&self, epoch: u64, holder: Uuid) {
        let mut state = self.lock();
        if epoch < state.fencing_epoch || state.holder.is_some_and(|(seen, _)| epoch < seen) {
            return;
        }
        state.holder = Some((epoch, holder));
    }

    /// The lease holder [`Self::observe_holder`] last recorded, with its
    /// epoch; `None` if none was.
    pub fn holder(&self) -> Option<(u64, Uuid)> {
        self.lock().holder
    }

    /// How many replicated writes were refused because their sender is not
    /// the node metadata names as the lease holder at their epoch (R8).
    pub fn writes_refused_not_holder(&self) -> u64 {
        self.refused_not_holder.load(Ordering::Relaxed)
    }

    pub(crate) fn count_refused_not_holder(&self) {
        self.refused_not_holder.fetch_add(1, Ordering::Relaxed);
    }

    /// How many replicated writes were refused at the epoch they name because
    /// this view was inactive (#727): the lease had been released, or metadata
    /// could not be read, so nobody could say that the epoch is still current.
    pub fn writes_refused_view_inactive(&self) -> u64 {
        self.refused_inactive.total.load(Ordering::Relaxed)
    }

    /// Count one of [`Self::writes_refused_view_inactive`], refused by
    /// `replica`. Called with the view held, so that the refusal falls into the
    /// inactive time it is reported with.
    pub(crate) fn count_refused_view_inactive(&self, replica: String) {
        self.refused_inactive.total.fetch_add(1, Ordering::Relaxed);
        let mut since_active = self
            .refused_inactive
            .since_active
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let refused = since_active.as_ref().map_or(0, |(_, refused)| *refused);
        *since_active = Some((replica, refused + 1));
    }

    pub(crate) fn lock(&self) -> std::sync::MutexGuard<'_, MetaLeaseState> {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Hold the lease view exactly as an in-flight append does, for tests that
    /// need to prove an observation path does not block on it.
    ///
    /// The guard's type is deliberately opaque: callers may only hold and drop
    /// it, never read or mutate the state through it. Exposed because the
    /// non-blocking contract of [`Self::try_snapshot`] is worth testing from
    /// the crates that depend on it, not only from inside this one.
    #[doc(hidden)]
    pub fn hold_for_test(&self) -> impl Sized + '_ {
        self.lock()
    }
}

impl Default for MetaFencingEpoch {
    fn default() -> Self {
        Self::new(0)
    }
}

/// Shared metadata state machine used for durable consumer-group checkpoints.
///
/// In this slice the broker applies group/cursor commands in-process. A later
/// stage wires the same command types through Raft propose on the metadata
/// group; the broker surface stays the lineage-aware commit/fetch path.
#[derive(Clone, Default)]
pub struct GroupCheckpointStore {
    state: Arc<Mutex<MetaStateMachine>>,
    /// Monotonic apply index for in-process command application.
    apply_index: Arc<Mutex<u64>>,
}

impl GroupCheckpointStore {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn from_state(state: MetaStateMachine) -> Self {
        Self {
            state: Arc::new(Mutex::new(state)),
            apply_index: Arc::new(Mutex::new(0)),
        }
    }

    pub fn apply(&self, command: MetadataCommand) -> MetadataResponse {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let mut apply_index = self
            .apply_index
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        *apply_index = apply_index.saturating_add(1);
        state.apply(*apply_index, &command)
    }

    pub fn with_state<R>(&self, f: impl FnOnce(&MetaStateMachine) -> R) -> R {
        let state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        f(&state)
    }
}

pub struct LocalBroker {
    range: RangeIdentity,
    /// Epoch this process was granted as leaseholder.
    ///
    /// Atomic because leadership can be re-granted while the broker is alive
    /// (#223): a lease agent that wins a new epoch must be able to tell the
    /// broker, or the broker would fence itself against its own promotion —
    /// metadata would report epoch N+1 while this field still said N, and
    /// every produce would be refused.
    held_fencing_epoch: AtomicU64,
    /// Which epoch wrote each stretch of this replica's log (#240).
    ///
    /// Optional because every existing constructor and in-process test builds
    /// a broker without one, and a range that never changes leadership has no
    /// history to record. A live node wires it; when it is absent, promotion
    /// simply has no epoch evidence to reconcile against and must say so
    /// rather than pretend a bare offset is comparable.
    fencing_epoch_journal: Mutex<Option<crate::fencing_epochs::FencingEpochJournal>>,
    /// Set if a start could not be recorded. From that point the vector has a
    /// hole, so it is no longer safe to reconcile against.
    fencing_epoch_history_broken: crate::fencing_epochs::EpochHistoryHealth,
    /// Latest metadata-committed fencing epoch for the range.
    meta_fencing_epoch: MetaFencingEpoch,
    segment_format: SegmentFormat,
    /// Quorum-committed high-water mark. When set, fetch never exposes above it
    /// and `Durability::Quorum` produce waits for it to cover the append.
    cluster_committed: Option<ClusterCommittedOffset>,
    /// Set while a promotion has established a boundary it has not yet
    /// proven through this epoch's marker (#240, §5.4.2). Fetch refuses
    /// while it is set: the cell holds the durable floor, which is a mark a
    /// quorum once proved but may sit below what the previous leader had
    /// already published, and a consumer that read the higher mark must not
    /// watch it move backwards. Produce is admitted — it is what commits the
    /// marker prefix implicitly when it lands first.
    boundary_pending: AtomicBool,
    /// Which records this leader inherited and may not vouch for yet (#727).
    /// `None` until a lease promotes this broker.
    inherited: Mutex<Option<inherited::Inherited>>,
    /// Set while the boundary a v1 promotion counted waits for that rule.
    /// Unlike `boundary_pending`, reads below the mark go on.
    inherited_unproven: AtomicBool,
    /// For a report of the replicas' positions.
    synced_end: confirmed_positions::SyncedEnd,
    /// When the last round of [`Self::commit_the_log`] ended without a quorum.
    log_missed_its_quorum: Mutex<Option<std::time::Instant>>,
    /// See [`Self::stop_acknowledging`].
    acknowledges_nothing: AtomicBool,
    /// Where the mark is stored when this leader stops (#727).
    committed_floor: Mutex<Option<committed_floor::CommittedFloorFile>>,
    /// Sealed-prefix retention bound in bytes; 0 = retention disabled (#290).
    /// Atomic so operators can set it after construction without a lock, and
    /// the produce path can read it inside the state-lock critical section.
    retention_max_total_bytes: std::sync::atomic::AtomicU64,
    /// What retention has been doing, for the exporter (#561).
    retention_stats: crate::retention_stats::RetentionStats,
    /// Optional follower fan-out for quorum produce.
    replicas: Option<Arc<dyn ReplicaSet>>,
    /// Leader identity embedded in replica append requests.
    node_id: Uuid,
    /// Optional durable consumer-group checkpoint store.
    group_checkpoints: Option<GroupCheckpointStore>,
    /// Optional adaptive cross-session group-commit coordinator.
    group_commit: Option<Arc<GroupCommitCoordinator>>,
    /// Where produce time goes, by phase (#752).
    produce_phases: crate::produce_phases::ProducePhaseMetrics,
    /// Shared memory budgets for produce / fetch / replication admission.
    memory: Arc<MemoryBudgetPool>,
    /// Whether the log can be written and read.
    log_health: LogHealth,
    /// Counted by the producer epoch journal, read without its lock.
    producer_epoch_entries: Arc<AtomicU64>,
    state: Mutex<BrokerState>,
}

impl shorten::KeepsJournal for LocalBroker {
    fn held<T>(&self, work: impl FnOnce(shorten::Held<'_>) -> T) -> T {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let state = &mut *state;
        let local = state.segment.committed_offset();
        work(shorten::Held {
            committed: self
                .cluster_committed
                .as_ref()
                .map_or(local, |cluster| cluster.get().min(local)),
            journal: &mut state.producer_epochs,
            log: &state.segment,
            format: self.segment_format,
            followed: None,
        })
    }

    /// As after a mark is published: a fenced broker deletes no files.
    fn reclaim(&self) -> bool {
        let meta = self.meta_fencing_epoch.lock();
        let held = self.held_fencing_epoch();
        if self.check_range(&meta, &self.range, held).is_err() {
            return false;
        }
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        if !state.segment.is_settled() {
            return false;
        }
        self.run_retention(&mut state.segment);
        true
    }
}

impl LocalBroker {
    /// Construct a broker whose held lease epoch and metadata view start equal.
    ///
    /// Prefer [`Self::with_meta_fencing_epoch`] when the broker should observe
    /// live metadata grants (so a newer grant fences this instance).
    ///
    /// `segment` is anything that converts into a [`SegmentSet`]: a
    /// catalog-opened set from a node, or a bare `ActiveSegment` from a
    /// harness, which becomes a set of one. The conversion is where the two
    /// meet — a broker always serves a set, and a single segment is just the
    /// set every range starts as.
    pub fn new(
        segment: impl Into<SegmentSet>,
        producer_epochs: ProducerEpochJournal,
        range: RangeIdentity,
        fencing_epoch: u64,
    ) -> BrokerResult<Self> {
        Self::with_meta_fencing_epoch(
            segment,
            producer_epochs,
            range,
            fencing_epoch,
            MetaFencingEpoch::new(fencing_epoch),
        )
    }

    /// Construct a broker bound to a live metadata fencing-epoch handle.
    ///
    /// `held_fencing_epoch` is the grant this process accepted. Produce and
    /// fetch succeed only while that value still equals
    /// [`MetaFencingEpoch::get`] and the request carries the same epoch.
    pub fn with_meta_fencing_epoch(
        segment: impl Into<SegmentSet>,
        producer_epochs: ProducerEpochJournal,
        range: RangeIdentity,
        held_fencing_epoch: u64,
        meta_fencing_epoch: MetaFencingEpoch,
    ) -> BrokerResult<Self> {
        Self::with_replication(
            segment,
            producer_epochs,
            range,
            held_fencing_epoch,
            meta_fencing_epoch,
            Uuid::nil(),
            None,
            None,
        )
    }

    /// Construct a leaseholder that can acknowledge `Durability::Quorum`.
    ///
    /// `cluster_committed` is the shared quorum high-water mark observed by
    /// fetch. `replicas` fans appends out to followers after the leader's local
    /// `Fsync`.
    #[allow(clippy::too_many_arguments)]
    pub fn with_replication(
        segment: impl Into<SegmentSet>,
        mut producer_epochs: ProducerEpochJournal,
        range: RangeIdentity,
        held_fencing_epoch: u64,
        meta_fencing_epoch: MetaFencingEpoch,
        node_id: Uuid,
        cluster_committed: Option<ClusterCommittedOffset>,
        replicas: Option<Arc<dyn ReplicaSet>>,
    ) -> BrokerResult<Self> {
        let segment: SegmentSet = segment.into();
        // The format is derived from the tail itself so the broker's
        // produce-time behavior can never disagree with the on-disk frames.
        // The tail speaks for the set: it is the only segment appends land
        // on, and rolling preserves format, so a set never mixes formats
        // forward from here.
        let segment_format = if segment.active().format_version() == vtop_log::FORMAT_VERSION_V2 {
            SegmentFormat::V2
        } else {
            SegmentFormat::V1
        };
        let identity_matches = match segment_format {
            SegmentFormat::V1 => {
                let descriptor = segment.active().descriptor();
                descriptor.topic == range.topic
                    && descriptor.topic_epoch == range.topic_epoch
                    && descriptor.lineage.range_id == range.range_id
                    && descriptor.lineage.generation == range.range_generation
            }
            SegmentFormat::V2 => {
                let descriptor = segment
                    .active()
                    .descriptor_v2()
                    .expect("v2 format was detected from this segment");
                descriptor.topic == range.topic
                    && descriptor.topic_epoch == range.topic_epoch
                    && descriptor.lineage.range_id == range.range_id
                    && descriptor.lineage.generation == range.range_generation
            }
        };
        if !identity_matches {
            return Err(BrokerError::InvalidConfig(
                "broker range identity does not match active segment".to_owned(),
            ));
        }
        if replicas.is_some() && cluster_committed.is_none() {
            return Err(BrokerError::InvalidConfig(
                "replica set requires a cluster committed high-water mark".to_owned(),
            ));
        }
        // Retention removes only what is below the mark, so a mark below the
        // log's start is an old one (#727). Kept, "latest" would be below
        // "earliest", and a consumer that starts at "latest" would be refused
        // and reset to the same offset for ever.
        if let Some(cluster) = &cluster_committed {
            cluster.advance_to(segment.base_offset());
        }
        producer_epochs.beside_a_log_in(segment_format);
        Ok(Self {
            range,
            held_fencing_epoch: AtomicU64::new(held_fencing_epoch),
            fencing_epoch_journal: Mutex::new(None),
            fencing_epoch_history_broken: crate::fencing_epochs::EpochHistoryHealth::new(),
            meta_fencing_epoch,
            segment_format,
            retention_max_total_bytes: std::sync::atomic::AtomicU64::new(0),
            retention_stats: Default::default(),
            cluster_committed,
            boundary_pending: AtomicBool::new(false),
            inherited: Mutex::new(None),
            inherited_unproven: AtomicBool::new(false),
            synced_end: confirmed_positions::SyncedEnd::default(),
            log_missed_its_quorum: Mutex::new(None),
            acknowledges_nothing: AtomicBool::new(false),
            committed_floor: Mutex::new(None),
            replicas,
            node_id,
            group_checkpoints: None,
            group_commit: None,
            produce_phases: Default::default(),
            memory: MemoryBudgetPool::new(MemoryBudgetConfig::default())
                .expect("default memory budget config is valid"),
            log_health: LogHealth::new(LogRole::Leader, producer_epochs.refusing()),
            producer_epoch_entries: producer_epochs.entries(),
            state: Mutex::new(BrokerState {
                segment,
                producer_epochs,
            }),
        })
    }

    /// Attach a durable consumer-group checkpoint store for CommitCursor /
    /// FetchCursor handling.
    pub fn with_group_checkpoints(mut self, store: GroupCheckpointStore) -> Self {
        self.group_checkpoints = Some(store);
        self
    }

    /// Enable adaptive cross-session group commit for produce durability.
    ///
    /// On a replicated range the group's WORST CASE is judged against the
    /// replica plane (#453, review): a group of individually admissible
    /// requests is replicated as one batch frame, and a config that could
    /// seal a group the plane cannot frame would lose quorum after the
    /// leader append — the failure the per-request check exists to prevent.
    /// The defaults (1 MiB, 1,024 records) sit eight times under the frame;
    /// a config that does not is refused here by name.
    pub fn with_group_commit(mut self, config: GroupCommitConfig) -> BrokerResult<Self> {
        if self.replicas.is_some() {
            refuse_unframeable_group_commit(&self.range, &config)?;
        }
        self.group_commit = Some(Arc::new(
            GroupCommitCoordinator::new(config).map_err(BrokerError::InvalidConfig)?,
        ));
        Ok(self)
    }

    /// Replace the broker memory-budget pool (produce / fetch / replica ceilings).
    pub fn with_memory_budget(mut self, pool: Arc<MemoryBudgetPool>) -> Self {
        self.memory = pool;
        self
    }

    /// Shared group checkpoint store, when configured.
    pub fn group_checkpoints(&self) -> Option<&GroupCheckpointStore> {
        self.group_checkpoints.as_ref()
    }

    /// Group-commit coordinator, when configured.
    pub fn group_commit(&self) -> Option<&Arc<GroupCommitCoordinator>> {
        self.group_commit.as_ref()
    }

    /// Time spent in each phase of the produce path since this broker was
    /// built (#752): local fsync, replication, commit.
    pub fn produce_phases(&self) -> &crate::produce_phases::ProducePhaseMetrics {
        &self.produce_phases
    }

    /// Shared memory-budget pool.
    pub fn memory_budget(&self) -> &Arc<MemoryBudgetPool> {
        &self.memory
    }

    /// The segment format this broker writes, derived from its segment.
    pub fn segment_format(&self) -> SegmentFormat {
        self.segment_format
    }

    /// Fencing epoch this broker was granted as range leaseholder.
    pub fn held_fencing_epoch(&self) -> u64 {
        self.held_fencing_epoch.load(Ordering::SeqCst)
    }

    /// Adopt an epoch this process has been granted (#223).
    ///
    /// Monotonic: a stale or reordered promotion cannot rewind the broker to an
    /// epoch metadata has already superseded. Returns whether the value moved.
    ///
    /// The caller must publish the same epoch to [`Self::meta_fencing_epoch`].
    /// Either order is safe — produce requires the two to be equal, so any
    /// window between them refuses rather than admits — but leaving them
    /// permanently unequal would silently wedge the range.
    pub fn adopt_fencing_epoch(&self, epoch: u64) -> bool {
        // The start is made durable BEFORE the epoch becomes visible.
        //
        // `fetch_max` is what admits produce under the new epoch, so recording
        // after it leaves a window in which a record is written under an epoch
        // whose start offset is not yet known. The journal would then name a
        // start ABOVE the first record that epoch actually wrote, and a later
        // divergence comparison would attribute that record to the previous
        // epoch — misreading the very boundary this vector exists to fix.
        //
        // Reading the offset first is equally deliberate: it must be the tail
        // as of before the epoch is servable, not after.
        //
        // Both under the meta lock, which every append holds from its fencing
        // check to its fsync (#727): a produce at the old epoch landing
        // between the tail read and the epoch would be filed under the new
        // one. Every caller comes without that lock.
        //
        // A write the disk refuses is owed, not lost (#727). The epoch still
        // becomes visible, so the old one stays fenced, and no record is
        // taken under it until its start is on disk.
        //
        // A broker that started at `epoch` does not advance to it. Its history
        // may still end before it: it is filed when the grant arrives.
        let _meta = self.meta_fencing_epoch.lock();
        let held = self.held_fencing_epoch.load(Ordering::SeqCst);
        let advances = epoch > held || (epoch == held && self.history_ends_before(epoch));
        if advances || self.fencing_epoch_history_broken.write_pending() {
            let (_, next_offset) = self.local_offsets();
            self.record_epoch_start(advances.then_some(epoch), next_offset);
        }
        self.held_fencing_epoch.fetch_max(epoch, Ordering::SeqCst) < epoch
    }

    /// Append this epoch's boundary marker at the tail, prove it on a
    /// quorum, and only then publish the tail as the cluster high-water mark
    /// (#240 — Raft §5.4.2 in its actual form: commit an entry of your own
    /// term before trusting a count over earlier ones). Returns the
    /// published mark.
    ///
    /// The epoch must already be adopted: the marker is a record OF the new
    /// epoch, and it is held to the same range/epoch/lease rule as any
    /// produce, on entry and again between the quorum ack and publication —
    /// a lease stolen mid-flight leaves the watermark untouched, exactly as
    /// the produce path promises. One marker per epoch, by construction:
    /// the marker's identity is (reserved producer, this fencing epoch,
    /// sequence zero), so re-publishing after a failed quorum rides the
    /// duplicate path — the append yields the original offset, the fan-out
    /// retransmits from it, and lagging followers catch up from the same
    /// base a produce retry would use.
    ///
    /// Refused outright on an unreplicated broker (a marker has no quorum
    /// to convince — the standalone boundary is the node's own log and the
    /// §5.4.2 hazard is vacuous there) and on a v1-format range (the v1
    /// frame stores a producer identity merged with the epoch, so the
    /// marker could never be recognized for consumer-side filtering). A
    /// v1-format FOLLOWER refuses the marker's append for the same reason,
    /// so a mixed-format replica set fails the quorum count honestly
    /// instead of storing a marker it can never hide.
    ///
    /// Two bounds it shares with the produce path deliberately, because a
    /// marker that behaved differently from a produce would prove the wrong
    /// thing: a follower BELOW the marker's base refuses the append and
    /// simply never counts toward the quorum — catching that replica up is
    /// the repair path's job (retransmission for small lags, sealed
    /// transfer plus `--seal-tail` for the rest, #341), after which the
    /// republish rides the duplicate path; and a follower AHEAD of the
    /// base acknowledges on durable coverage without proving it holds the
    /// same bytes — #261, noted where that branch lives.
    ///
    /// NOTHING CALLS THIS IN PRODUCTION YET: promotion wiring is its own
    /// slice, and this primitive ships first so the deterministic harnesses
    /// can pin its behavior in isolation.
    pub fn publish_boundary_marker(&self, fencing_epoch: u64) -> BrokerResult<u64> {
        let Some(cluster) = self.cluster_committed.as_ref() else {
            return Err(BrokerError::BoundaryMarker(
                "this broker replicates to nobody, so there is no quorum to convince and \
                 nothing this marker would prove"
                    .to_owned(),
            ));
        };
        let Some(replicas) = self.replicas.as_ref() else {
            return Err(BrokerError::BoundaryMarker(
                "cluster commit is configured but no replica set is attached".to_owned(),
            ));
        };
        if self.segment_format == SegmentFormat::V1 {
            return Err(BrokerError::BoundaryMarker(
                "v1 frames store the producer identity merged with the epoch, so a marker \
                 written there could never be recognized for filtering; v1 ranges keep the \
                 pre-marker publication path"
                    .to_owned(),
            ));
        }
        let marker_key = b"promotion-boundary".to_vec();
        // Append under the meta and state locks exactly as the produce path
        // does: the committed offset the quorum is asked to prove must be
        // the one this append established, or the acks prove someone else's
        // boundary.
        let (replicate_from, leader_committed) = {
            let meta = self.meta_fencing_epoch.lock();
            self.check_range(&meta, &self.range, fencing_epoch)
                .map_err(|refusal| BrokerError::BoundaryMarker(refusal.message.to_owned()))?;
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            self.history_ready(state.segment.next_offset())
                .map_err(|(_, message)| BrokerError::EpochHistoryBehind(message))?;
            // A predecessor's quorum may have proven records this broker
            // never durably held; publishing from here would relabel that
            // inherited claim as THIS epoch's proof, when the quorum below
            // covers only this log's tail. The election restriction makes
            // the case unreachable for a properly promoted leader — the
            // refusal keeps the primitive honest for every other caller.
            let inherited = cluster.get();
            let held = state.segment.committed_offset();
            if inherited > held {
                return Err(BrokerError::BoundaryMarker(format!(
                    "the cluster watermark {inherited} exceeds this broker's committed tail \
                     {held}; a leader that does not hold the committed prefix cannot prove a \
                     boundary over it"
                )));
            }
            state
                .producer_epochs
                .accept(PROMOTION_MARKER_PRODUCER, fencing_epoch)?;
            let outcomes = state.segment.append_group_minting(
                &[LogRecord {
                    producer_id: PROMOTION_MARKER_PRODUCER,
                    producer_epoch: fencing_epoch,
                    sequence: 0,
                    // The marker names no event; a synthetic timestamp would
                    // only invite someone to read meaning into it.
                    timestamp_millis: 0,
                    attributes: 0,
                    key: marker_key.clone(),
                    value: Vec::new(),
                }],
                Durability::Fsync,
            );
            self.log_health.note_append(&self.replica_name(), &outcomes);
            let outcomes = outcomes?;
            // Reclaim AFTER the append that may have rolled, under the same
            // lock — the produce path's #290 promise, and a marker landing
            // exactly on the byte bound is still an append that rolled. Its
            // fsync can have outlasted the lease.
            if self.may_acknowledge().is_ok() {
                self.run_retention(&mut state.segment);
            }
            // A duplicate outcome is the republish path: the marker already
            // sits at its original offset, and the fan-out must retransmit
            // from there so a follower that missed it the first time can
            // catch up — the same rule the produce path applies to
            // all-duplicate retries.
            let replicate_from = outcomes
                .iter()
                .map(|outcome| outcome.offset())
                .min()
                .unwrap_or_else(|| state.segment.next_offset().saturating_sub(1));
            (replicate_from, state.segment.committed_offset())
        };
        let request = ReplicaAppendRequest {
            range: self.range.clone(),
            fencing_epoch,
            leader_node_id: self.node_id,
            expected_base_offset: replicate_from,
            producer_id: PROMOTION_MARKER_PRODUCER,
            producer_epoch: fencing_epoch,
            first_sequence: 0,
            records: vec![ProduceRecord {
                timestamp_millis: 0,
                key: marker_key,
                value: Vec::new(),
            }],
        };
        let quorum = replicas.replicate_append_batch(&[request], leader_committed);
        if !quorum.has_quorum() {
            return Err(BrokerError::BoundaryMarker(format!(
                "not quorum-acked: {} follower ack(s), need majority of {} — the boundary \
                 stays unpublished until a majority holds this epoch's tail",
                quorum.follower_acks, quorum.replication_factor
            )));
        }
        // Re-validate the lease before publishing, exactly as the produce
        // path does — the quorum proved durability, not that this node still
        // holds the range.
        let committed = {
            let meta = self.meta_fencing_epoch.lock();
            self.check_range(&meta, &self.range, fencing_epoch)
                .map_err(|refusal| BrokerError::BoundaryMarker(refusal.message.to_owned()))?;
            cluster.advance_to(leader_committed)
        };
        replicas.propagate_committed_hwm(&CommittedHwmUpdate {
            range: self.range.clone(),
            fencing_epoch,
            committed_high_watermark: committed,
        });
        Ok(committed)
    }

    /// Bound this range's disk in bytes; `None` disables retention (#290).
    ///
    /// Takes effect on the next produce that appends, or within ten seconds
    /// while the producer epoch journal is nearly full. The bound covers
    /// encoded record frames (sealed content plus the active tail), and only
    /// segments wholly below the acknowledged floor are ever reclaimed. A
    /// `Some` policy with a zero bound is treated as disabled at this layer;
    /// node configuration rejects zero outright, so the only way to disable
    /// retention is to not configure it.
    pub fn set_retention(&self, policy: Option<vtop_log::RetentionPolicy>) {
        let bound = policy.map(|policy| policy.max_total_bytes).unwrap_or(0);
        // The bound and the policy generation move together, under the
        // stats' policy lock, and what the last pass recorded is forgotten:
        // disabled (by `None` or a zero bound, which this layer treats the
        // same) or rebound, a pass of the old policy must not leave its
        // bound, size and blocked reason exported (review of #572).
        self.retention_stats.change_policy(|| {
            self.retention_max_total_bytes
                .store(bound, Ordering::SeqCst);
        });
    }

    /// Run one retention pass under the state lock the caller already holds.
    ///
    /// A failed pass is REPORTED, never returned: the append it follows was
    /// already acknowledged, and an interrupted retention is finished by the
    /// next open — refusing the produce over reclamation trouble would turn
    /// a disk-space policy into an availability incident.
    fn run_retention(&self, segment: &mut SegmentSet) {
        // The bound and its generation, read together (review of #572): a
        // policy change after this makes the pass's record a no-op.
        let (generation, max_total_bytes) = self
            .retention_stats
            .policy(|| self.retention_max_total_bytes.load(Ordering::SeqCst));
        if max_total_bytes == 0 {
            return;
        }
        let local = segment.committed_offset();
        let floor = self
            .cluster_committed
            .as_ref()
            .map(|committed| committed.get().min(local))
            .unwrap_or(local);
        let result = segment.retain(&vtop_log::RetentionPolicy { max_total_bytes }, floor);
        self.retention_stats.record_for(
            generation,
            &format!("range {}/{}", self.range.topic, self.range.range_id),
            max_total_bytes,
            &result,
        );
    }

    /// What retention has been doing on this range (#561).
    pub fn retention_stats(&self) -> &crate::retention_stats::RetentionStats {
        &self.retention_stats
    }

    /// Install the durable epoch→offset vector for this replica (#240).
    ///
    /// Seeds the currently held epoch when the vector is empty AND the log is
    /// empty. Without that, a replica configured with a static epoch never
    /// calls `adopt_fencing_epoch`, so it would report "unknown" for its
    /// entire history and be unreconcilable forever.
    ///
    /// The log-empty condition is the part that matters, and it is narrower
    /// than it looks tempting to make it: for a replica that ALREADY holds
    /// records, this process cannot know where its held epoch began — the
    /// records may have been written under an older one. Claiming it started
    /// at the current tail would be a fabricated boundary, and a later
    /// truncation computed from it could discard acknowledged records.
    /// Reporting "unknown" there is the honest answer, and the API already
    /// handles it.
    ///
    /// A history that is NOT empty describes every record in the log, so where
    /// a later epoch begins is known: at the tail. An epoch that was raised in
    /// the configuration is recorded there, before this broker takes a record.
    /// Without it, what was written under the new epoch was filed under the
    /// older one, and a replica with other records at the same offsets had the
    /// same history. Only an epoch in force: with a lease, the configured one
    /// waits for its grant ([`Self::adopt_fencing_epoch`]).
    ///
    /// Also completes a truncation a crash interrupted: [`Self::truncate_to`]
    /// shortens the log before the vector, so a crash between the two leaves
    /// entries that start beyond the log's tail. No log can own those, so
    /// they are dropped on sight, here, where the vector first meets the log.
    /// Strictly beyond, not at: an entry AT the tail is the normal state of a
    /// replica granted an epoch it has not yet written under.
    ///
    /// What a full disk refuses here is owed, not fatal: the node starts and
    /// takes nothing until it is written (#727).
    pub fn set_fencing_epoch_journal(
        &self,
        mut journal: crate::fencing_epochs::FencingEpochJournal,
    ) {
        // A break an earlier run persisted is in force before anything reads
        // or extends this history (#881).
        self.fencing_epoch_history_broken
            .attach(journal.break_marker(), &self.replica_name());
        let (_, next_offset) = self.local_offsets();
        // The directory may have been a follower's until a role flip, with
        // a crash between an append it took from a leader and the journal's
        // re-derivation from that leader's lineage (#640, #648 review). Those
        // records are filed as the leader filed them before this broker reads
        // or extends the history.
        //
        // Epoch 0 is the "no grant yet" sentinel a lease-driven replica
        // starts at, not an epoch that ever wrote a record. Seeding it would
        // put a fabricated entry at the head of the vector claiming epoch 0
        // owns records it never wrote.
        let epoch = self.held_fencing_epoch.load(Ordering::SeqCst);
        self.fencing_epoch_history_broken.open_journal(
            &mut journal,
            &self.replica_name(),
            Self::log_view(next_offset),
            (next_offset == 0 && epoch > 0).then_some(epoch),
            self.meta_fencing_epoch.serves(epoch).then_some(epoch),
        );
        *self
            .fencing_epoch_journal
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(journal);
    }

    /// Whether a usable history names no epoch as new as `epoch`.
    fn history_ends_before(&self, epoch: u64) -> bool {
        let guard = self
            .fencing_epoch_journal
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        !self.fencing_epoch_history_broken.is_broken()
            && guard
                .as_ref()
                .is_some_and(|journal| journal.ends_before(epoch))
    }

    /// This broker's log, for the epoch journal to catch up by. It follows
    /// nobody, so a lineage that waits for a dispute stays waiting.
    fn log_view(tail: u64) -> crate::fencing_epochs::LogView {
        crate::fencing_epochs::LogView {
            tail,
            base: 0,
            take_waiting_unless: None,
        }
    }

    /// Refuse, retryably, unless every record in the log is described by the
    /// epoch history on disk (#727); a write that is owed is tried first. Two
    /// atomic loads while nothing is. The caller holds the meta lock, which
    /// keeps the log at `tail`.
    fn history_ready(&self, tail: u64) -> Result<(), (ErrorCode, String)> {
        let health = &self.fencing_epoch_history_broken;
        if health.may_append() {
            return Ok(());
        }
        if health.write_pending() {
            let mut guard = self
                .fencing_epoch_journal
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if let Some(journal) = guard.as_mut() {
                health.catch_up(journal, &self.replica_name(), Self::log_view(tail));
            }
        } else {
            health.persist_pending();
        }
        if health.may_append() {
            return Ok(());
        }
        Err((ErrorCode::Storage, health.refusal()))
    }

    /// Make this replica's log the range's history on an operator's
    /// attestation (#636): see
    /// [`crate::fencing_epochs::FencingEpochJournal::seed_attested_history`].
    ///
    /// PRECONDITION: call it only once metadata has recorded a promotion of
    /// this replica made under an attestation naming it. Nothing here can
    /// check that; written earlier, the seed is lineage nobody authorized.
    pub fn adopt_attested_history(&self, epoch: u64) -> BrokerResult<bool> {
        self.meta_fencing_epoch.give_way.loss_was_accepted(epoch);
        let _meta = self.meta_fencing_epoch.lock();
        let (_, next_offset) = self.local_offsets();
        crate::fencing_epochs::FencingEpochJournal::seed_attested_history_in(
            &self.fencing_epoch_journal,
            &self.fencing_epoch_history_broken,
            &self.replica_name(),
            epoch,
            Self::log_view(next_offset),
        )
    }

    /// End a leader's history that cannot be read, now that this replica leads
    /// at `epoch`, so that it can tell its highest epoch again. `false` if there
    /// was nothing to end.
    ///
    /// PRECONDITION: call it only once metadata has recorded this replica's
    /// promotion at `epoch`, and only if `epoch` was checked against what a
    /// majority of the replicas named while this one counted as not heard.
    pub fn drop_refused_lineage(&self, epoch: u64) -> BrokerResult<bool> {
        let _meta = self.meta_fencing_epoch.lock();
        crate::fencing_epochs::drop_refused_lineage_in(
            &self.fencing_epoch_journal,
            &self.fencing_epoch_history_broken,
            epoch,
        )
    }

    /// Whether this replica's epoch history is broken: the journal refused
    /// an entry no free space would let it take, so the replica answers every
    /// fence with no history and no leader gives it a session until it is
    /// repaired (#881). Exported as `vtop_broker_epoch_history_broken`. Never
    /// blocks.
    pub fn epoch_history_broken(&self) -> bool {
        self.fencing_epoch_history_broken.is_broken()
    }

    /// Whether a write to the epoch history is waiting for the disk (#727):
    /// this broker takes no record until it succeeds, and needs no repair.
    /// Exported as `vtop_broker_epoch_history_write_pending`. Never blocks.
    pub fn epoch_history_write_pending(&self) -> bool {
        self.fencing_epoch_history_broken.write_pending()
    }

    /// Try the epoch-history write the disk refused again, if one is owed and
    /// a try is due (#727). Returns whether one is still owed.
    ///
    /// Every request that needs the history does this. A leader nobody writes
    /// to gets none, so its node calls this on a timer: without it, the
    /// gauge, and the alert on it, stood until the next produce, long after
    /// there was room. Takes the meta lock and may fsync while a write is
    /// owed; one atomic load otherwise.
    pub fn retry_epoch_history_write(&self) -> bool {
        self.epoch_history_write_pending() && {
            let _ = self.epoch_starts_if_written();
            self.epoch_history_write_pending()
        }
    }

    /// What this leader's storage refuses now. Exported as
    /// `vtop_broker_log_failing`. Never blocks.
    pub fn log_failing(&self) -> LogFailing {
        self.log_health
            .failing(self.fencing_epoch_history_broken.leader_history_damaged())
    }

    /// Try again what no request may ever try again: the read that failed,
    /// and the producer epoch journal the disk refused. A consumer that went
    /// away, or a producer that gave up, would leave the gauge, and the alert
    /// on it, standing. The node calls this on a timer.
    ///
    /// A failed append has no such try: only a record proves that the log
    /// takes one. Takes the state lock, and reads or writes the disk, while
    /// one of the two is owed; atomic loads otherwise.
    pub fn recheck_log(&self) {
        let failing = self.log_failing();
        if failing.read != Some(true) && !failing.producer_epoch {
            return;
        }
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        state.producer_epochs.retry_refused();
        let mut tried = None;
        // Again when the first try found out that retention has taken the
        // start of what failed.
        while let Some(mut read) = self.log_health.failed_read() {
            if tried.replace(read) == Some(read) {
                return;
            }
            read.through = state.segment.committed_offset();
            let fetched = read.run(&mut state.segment);
            self.log_health
                .note_read(&self.replica_name(), read, &fetched);
        }
    }

    /// Remove what protects nothing any more from the producer epoch journal, if
    /// it is time to, and return how many entries went. The node calls this on
    /// a timer. It can take seconds, reads and writes the disk, and holds the
    /// broker and its lock only for a few hundred entries at a time.
    pub fn shorten_producer_journal(broker: &Weak<Self>) -> u64 {
        shorten::shorten(broker)
    }

    /// How full this replica's epoch history and producer epoch journal are.
    /// Exported as `vtop_broker_journal_fill_ratio`. Never blocks.
    pub fn journal_fill(&self) -> JournalFill {
        JournalFill::of(
            self.fencing_epoch_history_broken.entries(),
            self.producer_epoch_entries.load(Ordering::SeqCst),
        )
    }

    /// The operator message the break was reported with, if it is broken.
    pub fn epoch_history_broken_reason(&self) -> Option<String> {
        self.fencing_epoch_history_broken.reason()
    }

    fn replica_name(&self) -> crate::fencing_epochs::ReplicaName<'_> {
        crate::fencing_epochs::ReplicaName {
            node_id: self.node_id,
            topic: &self.range.topic,
            range_id: self.range.range_id,
        }
    }

    /// This replica's epoch history.
    ///
    /// Empty means "no history you may reconcile against" — either none was
    /// configured, or a start failed to record and the vector now has a hole,
    /// or a write to it is owed (#727), which asking tries again. All are the
    /// same decision for a caller: an offset from this replica is a bare
    /// number and cannot be compared by epoch. Callers must treat empty as
    /// "unknown", never as "no leadership changes".
    pub fn epoch_starts(&self) -> Vec<crate::fencing_epochs::EpochStart> {
        self.epoch_starts_if_written().unwrap_or_default()
    }

    /// [`Self::epoch_starts`], with the highest epoch this replica knows. It
    /// cannot tell where the history is not usable.
    pub fn known_epochs(&self) -> crate::fencing_epochs::KnownEpochs {
        // Tries a write that is owed again.
        let _ = self.epoch_starts_if_written();
        crate::fencing_epochs::known_epochs_in(
            &self.fencing_epoch_journal,
            &self.fencing_epoch_history_broken,
            &self.held_fencing_epoch,
            || self.local_offsets().1 > 0,
        )
    }

    /// [`Self::epoch_starts`], telling a history that is unknown (empty) from
    /// one that waits for the disk (`None`). The second must not open a
    /// follower's session: a leader with an empty history compares nothing
    /// and refuses nobody.
    pub(crate) fn epoch_starts_if_written(&self) -> Option<Vec<crate::fencing_epochs::EpochStart>> {
        if self.fencing_epoch_history_broken.write_pending() {
            let _meta = self.meta_fencing_epoch.lock();
            let (_, next_offset) = self.local_offsets();
            let _ = self.history_ready(next_offset);
        }
        self.written_epoch_starts()
    }

    /// [`Self::epoch_starts_if_written`] for a caller that holds the lease view: it
    /// does not try again what the disk refused.
    pub(crate) fn written_epoch_starts(&self) -> Option<Vec<crate::fencing_epochs::EpochStart>> {
        // Flag read UNDER the lock. Checked before it, a record that fails
        // while this call is waiting would let a now-broken history be
        // returned as authoritative — the partial vector this API exists to
        // never hand out.
        let guard = self
            .fencing_epoch_journal
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if self.fencing_epoch_history_broken.is_broken() {
            return Some(Vec::new());
        }
        if self.fencing_epoch_history_broken.write_pending() {
            return None;
        }
        Some(
            guard
                .as_ref()
                .map(|journal| journal.entries().to_vec())
                .unwrap_or_default(),
        )
    }

    /// Discard every record at or above `offset` and drop the epoch entries
    /// that described them (#240).
    ///
    /// This is the repair for a replica that diverged from the range's current
    /// leadership: it wrote records under a leader that lost the range before
    /// those records reached a quorum, and it cannot follow the new leader
    /// until they are gone. Without it such a replica is stranded permanently —
    /// it refuses every append and no amount of retrying fixes it.
    ///
    /// # The bound this enforces
    ///
    /// `offset` may never fall below the cluster high-water mark. Records below
    /// it were acknowledged to producers, and discarding them is data loss, not
    /// repair. This is the check the segment layer cannot make — it has no idea
    /// what a quorum agreed to — and it is the reason the primitive is not
    /// exposed directly.
    ///
    /// A broker with no replication at all refuses outright. Every durable
    /// record on such a node is acknowledged by definition, so there is no
    /// divergence to repair and any truncation would be pure loss.
    ///
    /// # Order
    ///
    /// The log is truncated before the epoch vector, and the crash window
    /// between them is why. Log-first leaves entries claiming epochs that begin
    /// past the tail — impossible on their face, so
    /// [`Self::set_fencing_epoch_journal`] drops them on the next open. Vector-first would leave
    /// surviving records silently re-attributed to the preceding epoch, which
    /// is undetectable and is precisely the misattribution the vector exists to
    /// prevent. Neither order is atomic; only one fails in a way we can see.
    pub fn truncate_to(&self, offset: u64) -> BrokerResult<vtop_log::TruncateOutcome> {
        let Some(cluster_committed) = self.cluster_committed.as_ref() else {
            return Err(BrokerError::TruncationWithoutReplication);
        };
        let high_watermark = cluster_committed.get();
        if offset < high_watermark {
            return Err(BrokerError::TruncationBelowAcknowledged {
                requested: offset,
                high_watermark,
            });
        }
        // The cut moves the tail a write that is owed was refused at, so it
        // waits for that write (#727).
        if self.fencing_epoch_history_broken.write_pending() {
            self.history_ready(self.local_offsets().1)
                .map_err(|(_, message)| BrokerError::EpochHistoryBehind(message))?;
        }

        let outcome = {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            state
                .segment
                .truncate_to(offset)
                .map_err(|source| BrokerError::InvalidConfig(source.to_string()))?
        };

        let mut guard = self
            .fencing_epoch_journal
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(journal) = guard.as_mut() {
            if let Err(error) = journal.truncate_to(offset) {
                // The records are gone and the vector still describes them. It
                // now overstates this replica's history, so it must stop being
                // offered as one: `epoch_starts` reports "unknown", which every
                // caller already handles, rather than a vector a peer could
                // reconcile against and truncate itself on the strength of.
                // Until the cut is written, when a full disk is all that
                // refused it (#727): no record takes the place of those cut
                // before then.
                self.fencing_epoch_history_broken.failed(
                    journal,
                    &self.replica_name(),
                    "truncating the history with the log",
                    &error,
                    Some(crate::fencing_epochs::Owed::at(offset)),
                );
            }
        }
        Ok(outcome)
    }

    /// Record that `epoch` starts at `start_offset`, the log's tail, or try
    /// again to when an earlier write is owed. Called with the meta lock.
    fn record_epoch_start(&self, epoch: Option<u64>, start_offset: u64) {
        let health = &self.fencing_epoch_history_broken;
        let mut guard = self
            .fencing_epoch_journal
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let Some(journal) = guard.as_mut() else {
            return;
        };
        let owed = crate::fencing_epochs::Owed {
            adopt: epoch,
            ..crate::fencing_epochs::Owed::at(start_offset)
        };
        if health.write_pending() {
            journal.owe(owed);
            health.catch_up(journal, &self.replica_name(), Self::log_view(start_offset));
        } else if let Some(epoch) = epoch {
            if let Err(error) = journal.record_adoption(epoch, start_offset) {
                // From here the vector does not describe what this epoch goes
                // on to write, and a promotion reconciling against it could
                // compute a truncation target that discards acknowledged
                // records. So `epoch_starts` reports "unknown", which callers
                // must already handle, and, when only the disk refused it, no
                // record is taken until it is written (#727).
                health.failed(
                    journal,
                    &self.replica_name(),
                    "recording an epoch start",
                    &error,
                    Some(owed),
                );
            }
        }
    }

    /// Shared metadata fencing-epoch handle observed by this broker.
    pub fn meta_fencing_epoch(&self) -> &MetaFencingEpoch {
        &self.meta_fencing_epoch
    }

    /// Quorum-committed high-water mark when this broker is configured for
    /// cluster durability; `None` for single-node LocalFsync-only brokers.
    pub fn cluster_committed(&self) -> Option<&ClusterCommittedOffset> {
        self.cluster_committed.as_ref()
    }

    /// Each follower's replication stream, for the metrics endpoint; empty
    /// for a broker without followers. Atomic loads only.
    pub fn follower_links(&self) -> Vec<replication::FollowerLink> {
        self.replicas
            .as_ref()
            .map_or_else(Vec::new, |replicas| replicas.follower_links())
    }

    /// Whether a promotion's boundary is established but not yet proven by
    /// this epoch's quorum-acked marker; fetch refuses while it is.
    pub fn boundary_pending(&self) -> bool {
        self.boundary_pending.load(Ordering::SeqCst)
    }

    /// Raise or clear the boundary-pending gate. Raised by the promotion
    /// that pends a marker, cleared by the marker's publication or by the
    /// demotion or suspension that retires it.
    pub fn set_boundary_pending(&self, pending: bool) {
        self.boundary_pending.store(pending, Ordering::SeqCst);
    }

    /// The range this broker leads.
    pub fn range(&self) -> &RangeIdentity {
        &self.range
    }

    /// This broker's node identity, as embedded in replica append requests.
    pub fn node_id(&self) -> Uuid {
        self.node_id
    }

    /// Snapshot of the sealed prefix for transfer serving (#270).
    ///
    /// Taken under the state lock so the listing describes one instant, then
    /// served WITHOUT it: sealed files are immutable, so the paths stay valid
    /// after the lock drops, and a transfer reading gigabytes must not park
    /// the append path behind its disk reads. The active tail is deliberately
    /// not represented — bytes read from a file still being appended to can
    /// be superseded by a truncation before the transfer finishes.
    pub fn sealed_segment_handles(&self) -> Vec<SealedSegmentHandle> {
        let state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        state
            .segment
            .sealed()
            .iter()
            .map(|reader| SealedSegmentHandle {
                segment_id: reader.segment_id(),
                base_offset: reader.base_offset(),
                next_offset: reader.next_offset(),
                segment_path: reader.path().to_path_buf(),
            })
            .collect()
    }

    /// The active tail's segment id, so a transfer refusal can NAME what was
    /// asked for instead of reporting a tail request as merely unknown.
    pub fn active_segment_id(&self) -> Uuid {
        let state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let active = state.segment.active();
        match active.descriptor_v2() {
            Some(descriptor) => descriptor.segment_id,
            None => active.descriptor().segment_id,
        }
    }

    /// `(local_committed_offset, next_offset)`, waiting for the append path if
    /// it holds the state lock.
    ///
    /// For request handlers, which are already allowed to queue behind an
    /// append. Metrics collection must use [`Self::try_local_offsets`] instead:
    /// a scrape that blocks takes the observability endpoint down with a
    /// stalling disk.
    /// The earliest offset still held: the log's base after retention has
    /// reclaimed what it reclaimed. What a consumer's `log_start_offset` is
    /// (#225), and the floor below which a read is refused as retained.
    /// Queues behind an append the way [`Self::local_offsets`] does.
    pub fn earliest_offset(&self) -> u64 {
        let state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        state.segment.base_offset()
    }

    /// The retained floor and the committed high watermark of the log, from
    /// ONE snapshot (#225): what a Kafka consumer is told the log spans. The
    /// watermark is the one a fetch reports — the cluster's committed
    /// offset clipped to what this log holds, or the log's own when no
    /// cluster commit is known. Read under one lock, so retention rolling
    /// segments between two reads cannot pair a floor with a watermark it
    /// never shared a log with.
    pub fn retained_bounds(&self) -> (u64, u64) {
        let state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let committed = state.segment.committed_offset();
        let high_watermark = self
            .cluster_committed()
            .map(|hwm| hwm.get().min(committed))
            .unwrap_or(committed);
        (state.segment.base_offset(), high_watermark)
    }

    /// [`Self::retained_bounds`] for a client that takes the mark for the end of
    /// the log, and whether the mark waits (#727). Under the lease view, as a
    /// fetch is answered, and refused as a fetch is. A demotion takes the reason
    /// for the wait away and leaves the mark where it was: asked one after the
    /// other, without the view, the two can say that a low mark is the end.
    ///
    /// Queues behind an append, as a fetch does.
    pub fn leader_bounds(&self) -> Result<LeaderBounds, ErrorCode> {
        let refused = |refusal: Refusal| refusal.code;
        let meta = self.meta_fencing_epoch.lock();
        self.check_range(&meta, &self.range, self.held_fencing_epoch())
            .map_err(refused)?;
        // Before the bounds: the mark rises first, then the wait is over.
        let mark_waits = self.boundary_pending() || self.settle_inherited(&meta);
        let (earliest, high_watermark) = self.retained_bounds();
        self.may_acknowledge().map_err(refused)?;
        Ok(LeaderBounds {
            earliest,
            high_watermark,
            mark_waits,
        })
    }

    /// The producer epoch the journal holds for `producer_id`, if any (#225):
    /// what a bridge must mint ABOVE. The journal replicates with the log,
    /// so on a replica promoted after a failover it holds the former
    /// leader's epoch — and a clock behind that leader's would otherwise
    /// mint below it and be fenced until the clock caught up.
    pub fn producer_epoch_of(&self, producer_id: Uuid) -> Option<u64> {
        let state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        state.producer_epochs.current(producer_id)
    }

    /// The sequence the log expects next from `producer_id` at
    /// `producer_epoch`: zero if it holds no record of the two.
    ///
    /// A refused produce does not say whether its records are in the log: a
    /// quorum that did not answer, and a lease that ended meanwhile, are found
    /// out after the append. This does, once [`Self::handle`] has returned,
    /// because nothing is appended for a request after its answer.
    pub fn next_sequence_of(&self, producer_id: Uuid, producer_epoch: u64) -> u64 {
        let (stored_id, stored_epoch) = self.stored_producer(producer_id, producer_epoch);
        let state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        state.segment.next_sequence(stored_id, stored_epoch)
    }

    /// Where `producer_id` stands at `producer_epoch`: what is in the log, and
    /// how much of it may be acknowledged at `durability`. Waits for an append,
    /// which holds the log through its fsync.
    pub fn producer_progress(
        &self,
        producer_id: Uuid,
        producer_epoch: u64,
        durability: WireDurability,
    ) -> ProducerProgress {
        let (stored_id, stored_epoch) = self.stored_producer(producer_id, producer_epoch);
        let state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let log = &state.segment;
        let held = log.committed_offset();
        let safe_below = match (durability, &self.cluster_committed) {
            (WireDurability::Quorum, Some(mark)) => mark.get().min(held),
            (WireDurability::Quorum, None) => 0,
            _ => held,
        };
        ProducerProgress {
            next: log.next_sequence(stored_id, stored_epoch),
            acknowledged: log.first_sequence_from(stored_id, stored_epoch, safe_below),
        }
    }

    /// The producer and epoch a record of the two is written with.
    fn stored_producer(&self, producer_id: Uuid, producer_epoch: u64) -> (Uuid, u64) {
        match self.segment_format {
            SegmentFormat::V1 => (storage_producer_id(producer_id, producer_epoch), 0),
            SegmentFormat::V2 => (producer_id, producer_epoch),
        }
    }

    /// The acknowledged records this broker found itself without when it led, and how
    /// much longer its node leaves the range to a replica that holds them
    /// ([`missing_records`]). It stays the view of the node until a follower takes its
    /// place, and a slow disk can hold that up for longer than the node stands aside.
    pub fn waits_for_missing_records(&self) -> Option<(missing_records::MissingRecords, Duration)> {
        let give_way = &self.meta_fencing_epoch.give_way;
        if !give_way.may_wait() {
            return None;
        }
        give_way.waits(self.local_offsets().1)
    }

    pub fn local_offsets(&self) -> (u64, u64) {
        let state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        (
            state.segment.committed_offset(),
            state.segment.next_offset(),
        )
    }

    /// Durably commit the tail's boundary, for an orderly shutdown (#280).
    ///
    /// Every acknowledged append was already fsynced, so this loses nothing
    /// if skipped — it writes the commit-boundary sidecar one final time so
    /// the next open's recovery finds a boundary that matches the file
    /// exactly and has no torn tail to truncate. The tail is NOT sealed: a
    /// tail sealed without a successor is a directory `open_in` refuses.
    ///
    /// Stores the mark as well, if [`Self::set_committed_floor`] gave it a
    /// file (#727): the node that leads next may be this one.
    pub fn quiesce(&self) -> BrokerResult<u64> {
        let committed = {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            state.segment.commit().map_err(BrokerError::from)
        };
        if let Ok(committed) = committed {
            self.store_mark(committed);
        }
        // The next role opens the file, so this leader writes it no more.
        self.detach_committed_floor();
        committed
    }

    /// From now on this broker acknowledges no append and serves no read, for
    /// good. For a node that hands its lease back (#727).
    ///
    /// An append on a disk that hangs keeps the lease view and the state
    /// locked, so nothing that needs either lock can stop it, and it may still
    /// return when another replica leads. This takes no lock. An append asks
    /// for it after its fsync and again after its quorum. So one that is not
    /// through both by now is refused, and its record is what a leader that was
    /// killed at this point leaves behind.
    pub fn stop_acknowledging(&self) {
        self.acknowledges_nothing.store(true, Ordering::SeqCst);
    }

    /// Seal the active tail so the sealed prefix reaches this leader's
    /// actual position (#306).
    ///
    /// Only sealed segments transfer, so before this a repair stopped at
    /// wherever the range last happened to roll — up to a whole segment
    /// bound behind the leader. Sealing on demand is an ordinary roll taken
    /// deliberately: the tail seals, a successor opens at its end, and the
    /// freshly sealed segment is transferable the moment this returns.
    ///
    /// FENCED IN HERE, under the produce path's own lock discipline —
    /// metadata lease view first, then broker state, both held through the
    /// roll — so a grant or release cannot land between the fencing check
    /// and the seal. A check performed outside these locks would leave
    /// exactly that window, and sealing is a write a deposed leader must
    /// not perform (review: the one-snapshot check alone was not enough).
    ///
    /// RETENTION DOES NOT RUN HERE, deliberately. A bytes-bound retention
    /// pass could reclaim the very segment this call just sealed — the
    /// committed floor covers it by construction — and the RPC would then
    /// report a `sealed_end` the transfer listing cannot reach from within
    /// this very call. What this does NOT promise is persistence: retention
    /// runs after every successful append, so a produce landing between
    /// this seal and the repair's listing can still reclaim the segment
    /// under a bound smaller than the sealed tail. That window is the same
    /// one every listed segment already lives in until its chunks are
    /// fetched, and both ends of it fail HONESTLY — a shorter listing is a
    /// measured, reported gap (exit 1), and a segment reclaimed mid-fetch
    /// is a clean, resumable refusal. A cross-RPC pin was considered and
    /// rejected: the leader cannot know when a repairer is done, and a pin
    /// that outlives a crashed repairer is a retention bound that silently
    /// stopped being one.
    ///
    /// Returns `(sealed_end, records_sealed)`. An EMPTY tail over a sealed
    /// prefix is an idempotent no-op — the prefix already reaches the
    /// leader's position, records_sealed is zero, and a retrying repair can
    /// tell that from progress. An empty tail with NO sealed prefix is
    /// refused: a never-written range has nothing a transfer could carry,
    /// and minting a degenerate sealed segment to say so would cost a file
    /// and a lie.
    pub fn seal_tail(
        &self,
        range: &RangeIdentity,
        fencing_epoch: u64,
    ) -> Result<(u64, u64), (ErrorCode, String)> {
        // Lock order: metadata lease view, then broker state — identical to
        // the produce path, which documents why: held together through the
        // write, a concurrent grant/release cannot revoke between the
        // fencing check and the mutation.
        let meta = self.meta_fencing_epoch.lock();
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        self.check_range(&meta, range, fencing_epoch)
            .map_err(|refusal| (refusal.code, refusal.message.to_owned()))?;
        let tail_base = state.segment.active().base_offset();
        let tail_next = state.segment.next_offset();
        if tail_next == tail_base {
            if state.segment.sealed().is_empty() {
                return Err((
                    ErrorCode::InvalidRequest,
                    "this range has never held a record; there is nothing to seal and nothing \
                     a transfer could carry — produce to the range before repairing from it"
                        .to_owned(),
                ));
            }
            return Ok((tail_next, 0));
        }
        let records_sealed = tail_next - tail_base;
        state
            .segment
            .roll_minting()
            .map_err(|problem| (ErrorCode::Storage, problem.to_string()))?;
        Ok((tail_next, records_sealed))
    }

    /// Non-blocking `(local_committed_offset, next_offset)`, for observation
    /// only (#224).
    ///
    /// Returns `None` while the append path holds the state lock. Metrics must
    /// never park a runtime worker behind an in-progress fsync: under exactly
    /// the conditions where an operator needs the endpoint most — a disk that
    /// has stopped acknowledging writes — a blocking read would take the scrape
    /// endpoint down along with the disk. A gauge that stops advancing is the
    /// honest signal there; a scrape that hangs is not.
    pub fn try_local_offsets(&self) -> Option<(u64, u64)> {
        let state = match self.state.try_lock() {
            Ok(state) => state,
            // A poisoned lock still yields a readable segment view, and
            // reporting the last durable boundary of a broker whose append path
            // panicked is more useful than reporting nothing.
            Err(std::sync::TryLockError::Poisoned(poisoned)) => poisoned.into_inner(),
            Err(std::sync::TryLockError::WouldBlock) => return None,
        };
        Some((
            state.segment.committed_offset(),
            state.segment.next_offset(),
        ))
    }

    /// The first offset this replica still holds, without blocking: `None`
    /// while the state lock is held (see [`Self::try_local_offsets`]). A
    /// consumer whose position is below it is told `OffsetOutOfRange`; it is
    /// what retention moves (#571).
    pub fn try_log_start_offset(&self) -> Option<u64> {
        let state = match self.state.try_lock() {
            Ok(state) => state,
            Err(std::sync::TryLockError::Poisoned(poisoned)) => poisoned.into_inner(),
            Err(std::sync::TryLockError::WouldBlock) => return None,
        };
        Some(state.segment.base_offset())
    }

    pub fn handle(&self, role: Role, frame: WireFrame) -> WireFrame {
        self.handle_with_connection(role, frame, None)
    }

    /// [`Self::handle`], calling `on_queued` once a produce request has its
    /// place in the group commit's queue (#596). A request queued after that
    /// call is appended after this one, so the caller may send the same
    /// producer's next request then, without waiting for this one's answer.
    ///
    /// It is called at most once, on this thread, before the answer exists.
    /// It is never called when nothing fixed the request's place: a request
    /// refused before it was queued (not the leader, out of budget, a full
    /// queue), a broker without a group commit, and any other kind of
    /// request. Then the return of this call is the only signal.
    pub fn handle_ordered(
        &self,
        role: Role,
        frame: WireFrame,
        on_queued: impl FnOnce(),
    ) -> WireFrame {
        self.handle_frame(role, frame, None, on_queued)
    }

    /// Handle a frame while charging an optional per-session connection budget.
    pub fn handle_with_connection(
        &self,
        role: Role,
        frame: WireFrame,
        conn: Option<&ConnectionBudget>,
    ) -> WireFrame {
        self.handle_frame(role, frame, conn, || {})
    }

    fn handle_frame(
        &self,
        role: Role,
        frame: WireFrame,
        conn: Option<&ConnectionBudget>,
        on_queued: impl FnOnce(),
    ) -> WireFrame {
        let WireFrame {
            request_id,
            stream_id,
            message,
        } = frame;
        match message {
            Message::ProduceRequest(request) => {
                self.handle_produce(role, request_id, stream_id, request, conn, on_queued)
            }
            Message::FetchRequest(request) => {
                if role != Role::Consumer {
                    return error(
                        request_id,
                        stream_id,
                        ErrorCode::Unauthorized,
                        "session role cannot fetch",
                    );
                }
                if request.max_bytes == 0 || request.max_records == 0 {
                    return error(
                        request_id,
                        stream_id,
                        ErrorCode::InvalidRequest,
                        "fetch limits must be non-zero",
                    );
                }
                let meta = self.meta_fencing_epoch.lock();
                if let Err(refusal) = self.check_range(&meta, &request.range, request.fencing_epoch)
                {
                    return self.refused(request_id, stream_id, &refusal);
                }
                // A boundary this epoch has not proven is not served (#240,
                // §5.4.2): the cell holds the durable floor, and a consumer
                // that read the previous leader's higher mark must never
                // watch the mark move backwards. Retryable, as the quorum
                // shortfall it waits on is — the same code a produce gets
                // when its own quorum does not arrive.
                if self.boundary_pending() {
                    return error(
                        request_id,
                        stream_id,
                        ErrorCode::Overloaded,
                        "promotion boundary not yet proven: this epoch's marker awaits a \
                         quorum; retry",
                    );
                }
                // The same for a boundary this leader may not vouch for yet
                // (#727), except that what is below the mark is served: it
                // was committed before, and the mark only ever rises.
                let mark_waits = self.settle_inherited(&meta);
                let mut state = self
                    .state
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                let fetch_hwm = self
                    .cluster_committed
                    .as_ref()
                    .map(|hwm| hwm.get().min(state.segment.committed_offset()))
                    .unwrap_or_else(|| state.segment.committed_offset());
                if mark_waits && request.start_offset >= fetch_hwm {
                    return error(
                        request_id,
                        stream_id,
                        ErrorCode::Overloaded,
                        "end of what this leader can show yet: the records above were written \
                         under an older epoch and are shown with the next new record; retry",
                    );
                }
                let read = LogRead {
                    from: request.start_offset,
                    max_bytes: request.max_bytes as usize,
                    max_records: request.max_records as usize,
                    through: fetch_hwm,
                };
                let fetched = read.run(&mut state.segment);
                self.log_health
                    .note_read(&self.replica_name(), read, &fetched);
                // Once more: the disk can have held up the read for longer
                // than the lease lasted.
                if let Err(refusal) = self.may_acknowledge() {
                    return self.refused(request_id, stream_id, &refusal);
                }
                match fetched {
                    Ok(batch) => WireFrame {
                        request_id,
                        stream_id,
                        message: Message::FetchResponse(FetchResponse {
                            // The visibility filter (#240): replication-plane
                            // records stay physical in the log and invisible
                            // on the consumer wire; next_offset still steps
                            // over them, which slice one taught the shipped
                            // consumers to honor.
                            records: batch
                                .records
                                .into_iter()
                                .filter(|record| consumer_visible(&record.record))
                                .map(|record| FetchedRecord {
                                    offset: record.offset,
                                    timestamp_millis: record.record.timestamp_millis,
                                    key: record.record.key,
                                    value: record.record.value,
                                })
                                .collect(),
                            next_offset: batch.next_offset,
                            committed_high_watermark: batch.high_watermark,
                        }),
                    },
                    Err(problem) => {
                        // A reclaimed offset is a consumer decision, not a
                        // storage fault; give it the code that says so (#290).
                        let code = match &problem {
                            vtop_log::LogError::OffsetBelowRange { .. } => {
                                ErrorCode::OffsetRetained
                            }
                            _ => ErrorCode::Storage,
                        };
                        error(request_id, stream_id, code, &problem.to_string())
                    }
                }
            }
            Message::CommitCursorRequest(request) => {
                if role != Role::Consumer {
                    return error(
                        request_id,
                        stream_id,
                        ErrorCode::Unauthorized,
                        "session role cannot commit cursors",
                    );
                }
                let Some(store) = self.group_checkpoints.as_ref() else {
                    return error(
                        request_id,
                        stream_id,
                        ErrorCode::InvalidRequest,
                        "broker has no group checkpoint store configured",
                    );
                };
                if request.operation_id.is_nil() {
                    return error(
                        request_id,
                        stream_id,
                        ErrorCode::InvalidRequest,
                        "cursor commit requires a non-nil operation ID",
                    );
                }
                let command = MetadataCommand::CommitGroupCursor {
                    env: CommandEnvelope {
                        // Retry an ambiguous commit with this same ID. After
                        // a definitive rejection, the client may rotate it
                        // once prerequisites have changed.
                        request_id: request.operation_id,
                        issued_at_ms: 0,
                    },
                    group_uuid: request.cursor.group_id,
                    member_uuid: request.member_id,
                    topic_uuid: request.cursor.topic_id,
                    range_uuid: request.cursor.range_id,
                    topic_epoch: request.cursor.topic_epoch,
                    range_generation: request.cursor.range_generation,
                    segment_uuid: request.cursor.segment_id,
                    segment_generation: request.cursor.segment_generation,
                    segment_root: request.cursor.segment_root,
                    record_offset: request.cursor.record_offset,
                    record_index: request.cursor.record_index,
                    lineage_transition_id: request.cursor.lineage_transition_id,
                    expected_checkpoint_generation: request.expected_checkpoint_generation,
                };
                match store.apply(command) {
                    MetadataResponse::CursorCommitted {
                        checkpoint_generation,
                    } => WireFrame {
                        request_id,
                        stream_id,
                        message: Message::CommitCursorResponse(CommitCursorResponse {
                            checkpoint_generation,
                        }),
                    },
                    MetadataResponse::Rejected(error_kind) => {
                        let (code, message) = map_metadata_error(&error_kind);
                        error(request_id, stream_id, code, &message)
                    }
                    other => error(
                        request_id,
                        stream_id,
                        ErrorCode::Storage,
                        &format!("unexpected metadata response for cursor commit: {other:?}"),
                    ),
                }
            }
            Message::FetchCursorRequest(request) => {
                if role != Role::Consumer {
                    return error(
                        request_id,
                        stream_id,
                        ErrorCode::Unauthorized,
                        "session role cannot fetch cursors",
                    );
                }
                let Some(store) = self.group_checkpoints.as_ref() else {
                    return error(
                        request_id,
                        stream_id,
                        ErrorCode::InvalidRequest,
                        "broker has no group checkpoint store configured",
                    );
                };
                let cursor = store.with_state(|state| {
                    let key = MetaKey::GroupCursor {
                        group_uuid: request.group_id,
                        topic_uuid: request.topic_id,
                        range_uuid: request.range_id,
                    };
                    match state.record(&key) {
                        Some(MetaValue::GroupCursor(record)) => Some(LineageCursor {
                            group_id: request.group_id,
                            topic_id: request.topic_id,
                            topic_epoch: record.topic_epoch,
                            range_id: request.range_id,
                            range_generation: record.range_generation,
                            segment_id: record.segment_uuid,
                            segment_generation: record.segment_generation,
                            segment_root: record.segment_root,
                            record_offset: record.record_offset,
                            record_index: record.record_index,
                            lineage_transition_id: record.lineage_transition_id,
                            checkpoint_generation: record.checkpoint_generation,
                        }),
                        _ => None,
                    }
                });
                WireFrame {
                    request_id,
                    stream_id,
                    message: Message::FetchCursorResponse(FetchCursorResponse { cursor }),
                }
            }
            _ => error(
                request_id,
                stream_id,
                ErrorCode::InvalidRequest,
                "expected produce, fetch, or cursor request",
            ),
        }
    }

    fn handle_produce(
        &self,
        role: Role,
        request_id: u64,
        stream_id: u64,
        request: vtop_protocol::ProduceRequest,
        conn: Option<&ConnectionBudget>,
        on_queued: impl FnOnce(),
    ) -> WireFrame {
        if role != Role::Producer {
            return error(
                request_id,
                stream_id,
                ErrorCode::Unauthorized,
                "session role cannot produce",
            );
        }
        if let Some(frame) = self.validate_produce_admission(request_id, stream_id, &request) {
            return frame;
        }
        let queued = QueuedProduce::new(request_id, stream_id, request);
        let reservation = match self.memory.try_reserve_produce(queued.payload_bytes, conn) {
            Ok(reservation) => reservation,
            Err(reason) => {
                return overloaded_budget(request_id, stream_id, reason);
            }
        };
        if let Some(coordinator) = &self.group_commit {
            // Staged (#752, E3): the next group's local append and fsync
            // run while this group replicates, and the replicate-and-commit
            // stages run one at a time, in offset order.
            let frame = coordinator.enqueue_and_wait_ordered(queued, on_queued, |batch, stage| {
                self.flush_admitted(batch, &[], Some(stage))
            });
            drop(reservation);
            return frame;
        }
        let frame = self
            .flush_produce_group(std::slice::from_ref(&queued))
            .into_iter()
            .next()
            .expect("single produce flush returns one frame");
        drop(reservation);
        frame
    }

    /// Returns `Some(error_frame)` when the request must be rejected before
    /// joining a commit group.
    fn validate_produce_admission(
        &self,
        request_id: u64,
        stream_id: u64,
        request: &vtop_protocol::ProduceRequest,
    ) -> Option<WireFrame> {
        if request.records.is_empty() {
            return Some(error(
                request_id,
                stream_id,
                ErrorCode::InvalidRequest,
                "produce request has no records",
            ));
        }
        for record in &request.records {
            if let Err(reason) = self
                .memory
                .check_record_size(record.key.len(), record.value.len())
            {
                // Oversized records are rejected before expensive allocation;
                // not retryable — the client must shrink the record.
                return Some(error(
                    request_id,
                    stream_id,
                    ErrorCode::InvalidRequest,
                    reject_message(reason),
                ));
            }
        }
        // The marker's whole visibility contract rests on nobody else ever
        // wearing its identity: a client producing under the reserved UUID
        // would have every record silently withheld from consumers, and a
        // high enough epoch would fence marker publication through the
        // shared journal. Principals are arbitrary configured UUIDs, so the
        // reservation has to be enforced here, not assumed (#240).
        if request.producer_id == PROMOTION_MARKER_PRODUCER {
            return Some(error(
                request_id,
                stream_id,
                ErrorCode::InvalidRequest,
                "this producer identity is reserved for the promotion boundary marker",
            ));
        }
        if request.durability != WireDurability::LocalFsync
            && request.durability != WireDurability::Quorum
        {
            return Some(error(
                request_id,
                stream_id,
                ErrorCode::InvalidRequest,
                "broker acknowledges only LocalFsync or Quorum produce requests",
            ));
        }
        if request.durability == WireDurability::Quorum
            && (self.replicas.is_none() || self.cluster_committed.is_none())
        {
            return Some(error(
                request_id,
                stream_id,
                ErrorCode::InvalidRequest,
                "Quorum durability requires a configured replica set",
            ));
        }
        // Fail closed rather than silently upgrade: a LocalFsync append on a
        // replicated range would land on the leader only, opening a follower
        // gap the client believes is durable, and replicating it anyway would
        // change the acknowledged durability contract under the client.
        if request.durability == WireDurability::LocalFsync && self.replicas.is_some() {
            return Some(error(
                request_id,
                stream_id,
                ErrorCode::InvalidRequest,
                "brokers with a configured replica set accept only Quorum durability produce requests",
            ));
        }
        // What the replica plane can frame (#453): a follower refuses a frame
        // over the plane's limits at decode — from the leader's side that was
        // a quorum that never arrived, retried by every client as if it might
        // — while the leader's own session limits admit more than the plane
        // carries. Judged HERE, before the append, with a code no client
        // retries and the limit in the message.
        if self.replicas.is_some() {
            if let Some(reason) = replica_frame_refusal(&request.range, &request.records) {
                return Some(error(
                    request_id,
                    stream_id,
                    ErrorCode::InvalidRequest,
                    &reason,
                ));
            }
        }
        None
    }

    /// Append every admitted member under one local durability barrier, then
    /// (for Quorum) one replica fan-out / HWM advance covering the group.
    fn flush_produce_group(&self, batch: &[QueuedProduce]) -> Vec<WireFrame> {
        self.flush_admitted(batch, &[], None)
    }

    /// [`Self::flush_produce_group`], with `admitted[i]`, when present, the
    /// epoch an earlier pass over the same group left the producer epoch
    /// journal at after admitting `batch[i]` (see
    /// [`ProducerEpochJournal::still_admits`]). Empty for a first pass.
    ///
    /// `stage`, given by the group-commit coordinator, splits the flush in
    /// two (#752, E3): the group takes its place in the replicate order
    /// under the state lock, right after its append, and once the locks are
    /// released it waits for the groups appended before it to finish their
    /// replicate-and-commit stage and hands the lead on, so the next group's
    /// local append overlaps this group's replica round. Nothing about what
    /// is acknowledged moves: a member is answered after its own fsync, a
    /// quorum covering its offsets, and the lease re-check, all in this
    /// call.
    fn flush_admitted(
        &self,
        batch: &[QueuedProduce],
        admitted: &[Option<u64>],
        mut stage: Option<&mut GroupStage<'_>>,
    ) -> Vec<WireFrame> {
        if batch.is_empty() {
            return Vec::new();
        }
        let durability = batch[0].request.durability;
        // One barrier, so one durability (#752, D8). The coordinator seals a
        // group before a member that asks for another, so this cannot
        // happen; were it to, each run of one durability is flushed on its
        // own, in order, and no member is acknowledged at a weaker barrier
        // than it asked for. Run alone, after every earlier group, so the
        // two halves cannot overlap each other.
        if let Some(split) = batch
            .iter()
            .position(|item| item.request.durability != durability)
        {
            if let Some(stage) = stage {
                stage.drain();
            }
            let mut frames =
                self.flush_admitted(&batch[..split], admitted.get(..split).unwrap_or(&[]), None);
            frames.extend(self.flush_admitted(
                &batch[split..],
                admitted.get(split..).unwrap_or(&[]),
                None,
            ));
            return frames;
        }
        // Lock order: metadata lease view, then broker state. Hold both only
        // through the local durable append so a concurrent grant/release cannot
        // revoke between the fencing check and fsync. Quorum fan-out runs after
        // these locks are released.
        let prepared = 'prepared: {
            let meta = self.meta_fencing_epoch.lock();
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let tip_before = state.segment.next_offset();
            // Nothing lands that the epoch history cannot describe (#727).
            // Judged once for the group, after each member's own range and
            // epoch: a stale producer still hears that it is fenced.
            let history = self.history_ready(tip_before);
            let mut records = Vec::new();
            let mut member_record_counts = Vec::with_capacity(batch.len());
            let mut early: Vec<Option<WireFrame>> = Vec::with_capacity(batch.len());
            // Which members this pass admitted, for a re-run of the group.
            let mut admitted_here = Vec::with_capacity(batch.len());
            for (index, item) in batch.iter().enumerate() {
                admitted_here.push(false);
                if let Err(refusal) =
                    self.check_range(&meta, &item.request.range, item.request.fencing_epoch)
                {
                    early.push(Some(self.refused(
                        item.request_id,
                        item.stream_id,
                        &refusal,
                    )));
                    member_record_counts.push(0);
                    continue;
                }
                if let Err((code, message)) = &history {
                    early.push(Some(error(item.request_id, item.stream_id, *code, message)));
                    member_record_counts.push(0);
                    continue;
                }
                let (producer_id, producer_epoch) =
                    (item.request.producer_id, item.request.producer_epoch);
                // A member an earlier pass over this group admitted keeps
                // that admission, while the journal still stands where that
                // pass left it (#752, D6). Judged again, a member at epoch N
                // would be fenced by the N+1 a later member of its own group
                // had just recorded, where sent alone, ahead of it, it is
                // accepted (review of #780).
                let admission = match admitted.get(index).copied().flatten() {
                    Some(left_at)
                        if state.producer_epochs.still_admits(
                            producer_id,
                            producer_epoch,
                            left_at,
                        ) =>
                    {
                        Ok(())
                    }
                    _ => state.producer_epochs.accept(producer_id, producer_epoch),
                };
                if let Err(problem) = admission {
                    let frame = match problem {
                        BrokerError::ProducerFenced { .. } => error(
                            item.request_id,
                            item.stream_id,
                            ErrorCode::Fenced,
                            &problem.to_string(),
                        ),
                        _ => error(
                            item.request_id,
                            item.stream_id,
                            ErrorCode::Storage,
                            &problem.to_string(),
                        ),
                    };
                    early.push(Some(frame));
                    member_record_counts.push(0);
                    continue;
                }
                let (stored_id, stored_epoch) = self.stored_producer(producer_id, producer_epoch);
                let mut member_records = Vec::with_capacity(item.request.records.len());
                let mut overflow = false;
                for (index, record) in item.request.records.iter().enumerate() {
                    let Some(sequence) = item.request.first_sequence.checked_add(index as u64)
                    else {
                        overflow = true;
                        break;
                    };
                    member_records.push(LogRecord {
                        producer_id: stored_id,
                        producer_epoch: stored_epoch,
                        sequence,
                        timestamp_millis: record.timestamp_millis,
                        attributes: 0,
                        key: record.key.clone(),
                        value: record.value.clone(),
                    });
                }
                if overflow {
                    early.push(Some(error(
                        item.request_id,
                        item.stream_id,
                        ErrorCode::InvalidRequest,
                        "producer sequence range overflows u64",
                    )));
                    member_record_counts.push(0);
                    continue;
                }
                member_record_counts.push(member_records.len());
                records.append(&mut member_records);
                early.push(None);
                admitted_here[index] = true;
            }

            if records.is_empty() {
                return early
                    .into_iter()
                    .map(|frame| {
                        frame.expect(
                            "rejected member must carry an error frame when nothing appends",
                        )
                    })
                    .collect();
            }

            // `append_group_minting` rolls the tail at its configured bound
            // and retries the whole group in the successor, so a producer at
            // the bound sees an ack, not `SegmentByteLimit` — that error now
            // reaches a client only for a group larger than a whole segment,
            // which is a configuration problem no roll can fix.
            let fsync_started = std::time::Instant::now();
            let appended = state
                .segment
                .append_group_minting(&records, Durability::Fsync);
            self.produce_phases
                .record(ProducePhase::LocalFsync, fsync_started.elapsed());
            self.log_health.note_append(&self.replica_name(), &appended);
            match appended {
                Ok(outcomes) => {
                    // The group's place in the replicate-and-commit order,
                    // taken under the lock its offsets were assigned under,
                    // so the order is the offset order (#752, E3). Only a
                    // quorum group has a second stage to order.
                    if durability == WireDurability::Quorum {
                        if let Some(stage) = stage.as_deref_mut() {
                            stage.appended();
                        }
                    }
                    // Reclaim AFTER the append that may have rolled, under
                    // the same lock, so the sealed prefix never outlives the
                    // policy by more than one group (#290). The fsync can
                    // have outlasted the lease, and then nothing is deleted.
                    if self.may_acknowledge().is_ok() {
                        self.run_retention(&mut state.segment);
                    }
                    let leader_committed = state.segment.committed_offset();
                    let mut wire_by_member = Vec::with_capacity(batch.len());
                    let mut cursor = 0usize;
                    for (count, prior) in member_record_counts.into_iter().zip(early) {
                        if let Some(frame) = prior {
                            wire_by_member.push(Err(frame));
                            continue;
                        }
                        let member_outcomes: Vec<ProduceOutcome> = outcomes[cursor..cursor + count]
                            .iter()
                            .map(|outcome| ProduceOutcome {
                                offset: outcome.offset(),
                                duplicate: matches!(outcome, AppendOutcome::Duplicate { .. }),
                            })
                            .collect();
                        cursor += count;
                        wire_by_member.push(Ok(member_outcomes));
                    }
                    Ok((tip_before, leader_committed, wire_by_member))
                }
                // A refusal one member can cause, in a group of more than
                // one (#752, D6): the log validates the whole group before it
                // writes a byte and refuses it whole, so nothing of it is on
                // disk, and each member is re-run alone below, after these
                // locks are released, so only the member that caused it
                // fails. A storage error still fails the whole group.
                Err(problem) if batch.len() > 1 && member_can_cause(&problem) => {
                    // The log wrote nothing, but this pass's admissions
                    // are durable in the producer epoch journal: carry where
                    // each admitted member's producer now stands, so the
                    // re-run keeps them rather than judging a member against
                    // an epoch a later member of its own group recorded.
                    let readmit = batch
                        .iter()
                        .zip(&admitted_here)
                        .map(|(item, &admitted)| {
                            if admitted {
                                state.producer_epochs.current(item.request.producer_id)
                            } else {
                                None
                            }
                        })
                        .collect::<Vec<_>>();
                    break 'prepared Err(NotAppended::Split { problem, readmit });
                }
                // "Below the retry window" reads as "delivered" to a client:
                // the log held the records once, and only their content can no
                // longer be compared. That is this leader's word alone, and it
                // is not given before a quorum holds them too (#596).
                Err(problem @ vtop_log::LogError::SequenceBelowWindow { .. })
                    if durability == WireDurability::Quorum
                        && !self.a_quorum_holds(&state.segment, &batch[0].request) =>
                {
                    break 'prepared Err(NotAppended::BelowTheWindow(problem));
                }
                Err(problem) => {
                    let code = match &problem {
                        vtop_log::LogError::FirstSequence { .. }
                        | vtop_log::LogError::SequenceGap { .. }
                        | vtop_log::LogError::SequenceConflict { .. }
                        | vtop_log::LogError::SequenceBelowWindow { .. } => {
                            ErrorCode::SequenceConflict
                        }
                        vtop_log::LogError::ProducerFenced { .. } => ErrorCode::Fenced,
                        _ => ErrorCode::Storage,
                    };
                    let message = problem.to_string();
                    return batch
                        .iter()
                        .zip(early)
                        .map(|(item, prior)| {
                            prior.unwrap_or_else(|| {
                                error(item.request_id, item.stream_id, code, &message)
                            })
                        })
                        .collect();
                }
            }
        };

        let (tip_before, leader_committed, wire_by_member) = match prepared {
            Ok(prepared) => prepared,
            Err(NotAppended::BelowTheWindow(problem)) => {
                // As for the re-run below: the round for the end of the log
                // starts once no earlier group is replicating.
                if let Some(stage) = stage {
                    stage.drain();
                }
                // Alone in its group: a larger one was split above.
                return vec![self.answer_below_the_window(&batch[0], &problem)];
            }
            Err(NotAppended::Split { problem, readmit }) => {
                // The re-run does not overlap (#752, E3): it starts once no
                // earlier group is replicating, and this group keeps the
                // lead until it ends, so nothing starts behind it.
                if let Some(stage) = stage {
                    stage.drain();
                }
                return self.flush_each_alone(batch, &problem, &readmit);
            }
        };
        // The records stay in the log, like those of a lost quorum. If only the
        // lease is late, the round still goes to the replicas: the renewal can
        // land, and each of them would then have a gap. The look after the
        // quorum decides. It may acknowledge after a renewal, because metadata
        // renews only the epoch that is in force, and every acquisition gets a
        // new one: nobody else had the lease in between.
        match self.may_acknowledge() {
            Err(refusal) if durability == WireDurability::LocalFsync || refusal.is_for_good() => {
                return batch
                    .iter()
                    .zip(wire_by_member)
                    .map(|(item, member)| match member {
                        Err(frame) => frame,
                        Ok(_) => self.refused(item.request_id, item.stream_id, &refusal),
                    })
                    .collect();
            }
            _ => {}
        }
        if durability == WireDurability::LocalFsync {
            return batch
                .iter()
                .zip(wire_by_member)
                .map(|(item, member)| match member {
                    Err(frame) => frame,
                    Ok(outcomes) => WireFrame {
                        request_id: item.request_id,
                        stream_id: item.stream_id,
                        message: Message::ProduceResponse(ProduceResponse {
                            outcomes,
                            committed_next_offset: leader_committed,
                        }),
                    },
                })
                .collect();
        }

        let cluster = self
            .cluster_committed
            .as_ref()
            .expect("Quorum path checked cluster_committed");
        // A resend of records below the mark needs no round either: a quorum
        // holds them and nothing can cut them, whatever became of the records
        // after them. A round counts a follower only once it holds this whole
        // log, so while a later batch had no quorum, a producer that started
        // over was refused its first one. The mark moves only as far as the
        // rule on inherited records allows (`may_commit`). A group with any
        // other member takes the round as a whole.
        let committed = cluster.get();
        if committed >= leader_committed || all_acknowledged_before(&wire_by_member, committed) {
            return batch
                .iter()
                .zip(wire_by_member)
                .map(|(item, member)| match member {
                    Err(frame) => frame,
                    Ok(outcomes) => WireFrame {
                        request_id: item.request_id,
                        stream_id: item.stream_id,
                        message: Message::ProduceResponse(ProduceResponse {
                            outcomes,
                            committed_next_offset: committed,
                        }),
                    },
                })
                .collect();
        }

        let replicas = self
            .replicas
            .as_ref()
            .expect("Quorum path checked replicas");
        let mut replica_requests = Vec::new();
        let mut offset_cursor = tip_before;
        for (item, member) in batch.iter().zip(wire_by_member.iter()) {
            let Ok(outcomes) = member else {
                continue;
            };
            if outcomes.is_empty() {
                continue;
            }
            // New appends replicate from the pre-append tip. An
            // all-duplicate retry after a prior quorum failure uses
            // the lowest assigned offset so lagging followers can
            // catch up from the original base.
            let member_end = outcomes
                .iter()
                .map(|outcome| outcome.offset.saturating_add(1))
                .max()
                .unwrap_or(offset_cursor);
            let expected_base_offset = if offset_cursor < member_end {
                offset_cursor
            } else {
                outcomes
                    .iter()
                    .map(|outcome| outcome.offset)
                    .min()
                    .unwrap_or(offset_cursor)
            };
            replica_requests.push(ReplicaAppendRequest {
                range: item.request.range.clone(),
                fencing_epoch: item.request.fencing_epoch,
                leader_node_id: self.node_id,
                expected_base_offset,
                producer_id: item.request.producer_id,
                producer_epoch: item.request.producer_epoch,
                first_sequence: item.request.first_sequence,
                records: item.request.records.clone(),
            });
            offset_cursor = member_end.max(offset_cursor);
        }

        // This group's turn (#752, E3): every group appended before it has
        // finished its replicate-and-commit stage, so its round reaches each
        // follower after theirs, in the offset order the follower's
        // base-offset check requires. The lead passes here, so the next
        // group's local append and fsync run during this round.
        if let Some(stage) = stage {
            stage.begin_replicate();
        }
        let replicate_started = std::time::Instant::now();
        let quorum = replicas.replicate_append_batch(&replica_requests, leader_committed);
        let commit_started = std::time::Instant::now();
        self.produce_phases.record(
            ProducePhase::Replicate,
            commit_started.duration_since(replicate_started),
        );
        if !quorum.has_quorum() {
            let message = format!(
                "quorum not reached: {} follower ack(s), need majority of {}",
                quorum.follower_acks, quorum.replication_factor
            );
            return batch
                .iter()
                .zip(wire_by_member)
                .map(|(item, member)| match member {
                    Err(frame) => frame,
                    Ok(_) => error(
                        item.request_id,
                        item.stream_id,
                        ErrorCode::Overloaded,
                        &message,
                    ),
                })
                .collect();
        }

        // Re-validate the lease before publishing cluster commit.
        let hwm_epoch = batch[0].request.fencing_epoch;
        let hwm_range = batch[0].request.range.clone();
        let committed = {
            let meta = self.meta_fencing_epoch.lock();
            for item in batch {
                if let Err(refusal) =
                    self.check_range(&meta, &item.request.range, item.request.fencing_epoch)
                {
                    self.produce_phases
                        .record(ProducePhase::Commit, commit_started.elapsed());
                    return batch
                        .iter()
                        .zip(wire_by_member)
                        .map(|(member_item, member)| match member {
                            Err(frame) => frame,
                            Ok(_) => self.refused(
                                member_item.request_id,
                                member_item.stream_id,
                                &refusal,
                            ),
                        })
                        .collect();
                }
            }
            match self.commit_through(&meta, leader_committed) {
                Ok(committed) => committed,
                // Only what the mark covers is acknowledged.
                Err(wait) => {
                    let mark = cluster.get();
                    self.produce_phases
                        .record(ProducePhase::Commit, commit_started.elapsed());
                    return batch
                        .iter()
                        .zip(wire_by_member)
                        .map(|(item, member)| match member {
                            Err(frame) => frame,
                            Ok(outcomes)
                                if outcomes.iter().all(|outcome| outcome.offset < mark) =>
                            {
                                WireFrame {
                                    request_id: item.request_id,
                                    stream_id: item.stream_id,
                                    message: Message::ProduceResponse(ProduceResponse {
                                        outcomes,
                                        committed_next_offset: mark,
                                    }),
                                }
                            }
                            Ok(_) => error(
                                item.request_id,
                                item.stream_id,
                                ErrorCode::Overloaded,
                                &wait.refusal(),
                            ),
                        })
                        .collect();
                }
            }
        };
        replicas.propagate_committed_hwm(&CommittedHwmUpdate {
            range: hwm_range,
            fencing_epoch: hwm_epoch,
            committed_high_watermark: committed,
        });
        self.produce_phases
            .record(ProducePhase::Commit, commit_started.elapsed());
        batch
            .iter()
            .zip(wire_by_member)
            .map(|(item, member)| match member {
                Err(frame) => frame,
                Ok(outcomes) => WireFrame {
                    request_id: item.request_id,
                    stream_id: item.stream_id,
                    message: Message::ProduceResponse(ProduceResponse {
                        outcomes,
                        committed_next_offset: committed,
                    }),
                },
            })
            .collect()
    }

    /// Move the mark to `offset`, which a quorum holds, and return where it is
    /// then. The caller holds the lease view and has just judged it
    /// ([`Self::check_range`]).
    ///
    /// A quorum holds the records, but an older epoch's record on a quorum can
    /// still be cut by a leader that holds another one there (#727). Until that
    /// is ruled out, or a record of this epoch is on the quorum too, the mark
    /// stays.
    fn commit_through(
        &self,
        meta: &MetaLeaseState,
        offset: u64,
    ) -> Result<u64, inherited::InheritedWait> {
        let cluster = self
            .cluster_committed
            .as_ref()
            .expect("Quorum path checked cluster_committed");
        if let Err(wait) = self.may_commit(offset) {
            self.note_refused_resend(wait);
            return Err(wait);
        }
        let committed = cluster.advance_to(offset);
        self.settle_inherited(meta);
        // Second bounded retention pass, with the floor just published
        // (#408), INSIDE the same lease-validated block that published
        // it (review, both directions): a fenced broker deletes no
        // files — the caller's check vouches for that under this very lock
        // — and a revocation landing after publication cannot suppress
        // the only pass that sees the floor it just published, which
        // on an idle range would leave this node above max_total_bytes
        // forever (no other holder can reclaim this node's files, and
        // neither demotion nor quiesce runs retention). The pass under the
        // append's lock necessarily ran against the OLD floor; this one is a
        // no-op whenever nothing became eligible, so the steady state pays
        // one atomic load and a size sum — the same cost profile as the first
        // pass, under the same two locks in the same order.
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        self.run_retention(&mut state.segment);
        Ok(committed)
    }

    /// Bring the log to a quorum without a new record, as far as the producer
    /// of `item` has written it, and the mark there (#596).
    ///
    /// The mark can be far behind records that were acknowledged: a leader that
    /// was killed comes back with the one it last stored. A resend that the
    /// retry window still knows starts a round by itself. One that is older
    /// does not, and its producer sends nothing else until it is answered, so
    /// on a range nobody else writes to the mark would stay where it is.
    ///
    /// The round is a resend of the last record: a follower acknowledges it
    /// only once it holds the log up to there, and one that is behind is caught
    /// up as after any resend. The lease is judged again after it, and the mark
    /// moves by the rule of any other round. The caller sees to it that no
    /// earlier group is still replicating.
    ///
    /// A v1 log does not say who wrote its last record. A leader whose producer
    /// journal does not know it either, as after a repair, cannot send that
    /// record. It sends the newest one of the producer that asks instead, whose
    /// name came with the request. The mark then moves to the end of that
    /// record and no further: what lies behind it no follower was asked about.
    fn commit_the_log(&self, item: &QueuedProduce) -> Result<(), NotCommitted> {
        let (Some(cluster), Some(replicas)) = (&self.cluster_committed, &self.replicas) else {
            return Err(NotCommitted::Waits("there is no quorum to ask".to_owned()));
        };
        let fencing_epoch = item.request.fencing_epoch;
        let end = self.local_offsets().0;
        if cluster.get() >= end {
            return Ok(());
        }
        // Without a quorum a round lasts until its deadline, and the requests
        // behind it wait. So one that waited through such a round takes its
        // outcome, or several of them would hold up the range one after another.
        let missed = || {
            self.log_missed_its_quorum
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
        };
        if missed().is_some_and(|at| at >= item.enqueued_at) {
            return Err(NotCommitted::Waits(
                "a round that ended while this request waited did not reach a majority".to_owned(),
            ));
        }
        // No record fits in one byte, and the read then returns one alone.
        let record_at = |offset| match self.read_for_a_follower(offset, 1, true) {
            CatchUpRead::Appends(record) => Ok(record),
            CatchUpRead::Unavailable(why) => Err(why),
            other => Err(format!("it could not be read: {other:?}")),
        };
        let (last, end) = match record_at(end - 1) {
            Ok(last) => (last, end),
            Err(why) => self
                .newest_remembered(&item.request)
                .and_then(|newest| Some((record_at(newest).ok()?, newest + 1)))
                .ok_or(NotCommitted::Waits(why))?,
        };
        let quorum = replicas.replicate_append_batch(&last, end);
        if !quorum.has_quorum() {
            *missed() = Some(std::time::Instant::now());
            return Err(NotCommitted::Waits(format!(
                "{} follower ack(s), need majority of {}",
                quorum.follower_acks, quorum.replication_factor
            )));
        }
        let committed = {
            let meta = self.meta_fencing_epoch.lock();
            self.check_range(&meta, &self.range, fencing_epoch)
                .map_err(NotCommitted::Refused)?;
            self.commit_through(&meta, end)
                .map_err(|wait| NotCommitted::Waits(wait.refusal()))?
        };
        replicas.propagate_committed_hwm(&CommittedHwmUpdate {
            range: self.range.clone(),
            fencing_epoch,
            committed_high_watermark: committed,
        });
        Ok(())
    }

    /// The answer to a resend that is too old for the log's retry window and
    /// that the mark does not cover: "below the retry window" once a quorum
    /// holds all of it, and until then one that the client retries.
    fn answer_below_the_window(
        &self,
        item: &QueuedProduce,
        problem: &vtop_log::LogError,
    ) -> WireFrame {
        let (request_id, stream_id) = (item.request_id, item.stream_id);
        let covered = || {
            let state = self
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            self.a_quorum_holds(&state.segment, &item.request)
        };
        let why = match self.commit_the_log(item) {
            Ok(()) if covered() => {
                let code = ErrorCode::SequenceConflict;
                return error(request_id, stream_id, code, &problem.to_string());
            }
            Ok(()) => "the committed mark does not cover its last record".to_owned(),
            Err(NotCommitted::Refused(refusal)) => {
                return self.refused(request_id, stream_id, &refusal)
            }
            Err(NotCommitted::Waits(why)) => why,
        };
        error(
            request_id,
            stream_id,
            ErrorCode::Overloaded,
            &format!("{problem}; no quorum is known to hold all of it yet: {why}"),
        )
    }

    /// Whether the committed mark covers every record of `request`, all of
    /// which the log holds. To cover those too old for the retry window is not
    /// enough: a request can reach into the window, and there is one answer for
    /// all of it.
    fn a_quorum_holds(&self, log: &SegmentSet, request: &vtop_protocol::ProduceRequest) -> bool {
        let (stored_id, stored_epoch) =
            self.stored_producer(request.producer_id, request.producer_epoch);
        let count = request.records.len() as u64;
        let end = request.first_sequence.saturating_add(count);
        self.cluster_committed
            .as_ref()
            .is_some_and(|mark| log.first_sequence_from(stored_id, stored_epoch, mark.get()) >= end)
    }

    /// Where the newest record of the producer of `request` is that the retry
    /// window remembers.
    fn newest_remembered(&self, request: &vtop_protocol::ProduceRequest) -> Option<u64> {
        let (stored_id, stored_epoch) =
            self.stored_producer(request.producer_id, request.producer_epoch);
        let state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let (_, newest) = state.segment.remembered_offsets(stored_id, stored_epoch)?;
        Some(newest)
    }

    /// Re-run a group the log refused whole, one member at a time and in
    /// order, so the refusal reaches only the members that cause it (#752,
    /// D6). Each member then pays its own barrier, which is what it would
    /// have paid without group commit; nothing of the refused group was
    /// written, so nothing is appended twice.
    fn flush_each_alone(
        &self,
        batch: &[QueuedProduce],
        problem: &vtop_log::LogError,
        readmit: &[Option<u64>],
    ) -> Vec<WireFrame> {
        if let Some(coordinator) = &self.group_commit {
            coordinator.metrics().record_split();
        }
        vtop_meta::transport::warn_rate_limited(
            "group-commit-split",
            &format!(
                "group commit: a group of {} requests was refused as a whole ({problem}); it \
                 was re-run request by request, so only the requests that caused it fail. \
                 Nothing is needed unless a client keeps sending the request that is refused",
                batch.len()
            ),
        );
        batch
            .iter()
            .zip(readmit)
            .flat_map(|(item, readmit)| {
                self.flush_admitted(
                    std::slice::from_ref(item),
                    std::slice::from_ref(readmit),
                    None,
                )
            })
            .collect()
    }

    fn check_range(
        &self,
        meta: &MetaLeaseState,
        range: &RangeIdentity,
        fencing_epoch: u64,
    ) -> Result<(), Refusal> {
        // Every produce passes here: a break whose mark a full disk refused
        // is retried before the next record can land (#881). None can after a
        // stop, whose release must not wait for that disk.
        if !self.acknowledges_nothing.load(Ordering::SeqCst) {
            self.fencing_epoch_history_broken.persist_pending();
        }
        if range != &self.range {
            return Err(Refusal::new(
                ErrorCode::WrongRange,
                "request range identity does not match this broker",
            ));
        }
        if fencing_epoch != self.held_fencing_epoch() {
            return Err(Refusal::new(
                ErrorCode::Fenced,
                "request fencing epoch does not match this broker's lease",
            ));
        }
        // Release clears lease_active without bumping the epoch; a steal
        // advances fencing_epoch. Either case fences this leaseholder.
        if !meta.lease_active || meta.fencing_epoch != self.held_fencing_epoch() {
            return Err(Refusal::new(
                ErrorCode::Fenced,
                "broker lease is inactive or fenced by a newer metadata grant",
            ));
        }
        self.may_acknowledge()
    }

    /// Whether this broker may still answer for the epoch it holds: an append, a
    /// read, or a follower. The one place that knows both reasons why not (#727),
    /// neither of which the epoch shows. It takes no lock that an append holds,
    /// so it can be asked again after a disk or a quorum took its time.
    ///
    /// First a stop, which is for good. Then the lease, with room for clocks that
    /// differ: past its deadline a leader only refuses, and goes on if the
    /// renewal still lands.
    pub(crate) fn may_acknowledge(&self) -> Result<(), Refusal> {
        if self.acknowledges_nothing.load(Ordering::SeqCst) {
            return Err(Refusal::new(
                ErrorCode::Fenced,
                "this broker hands its range back and acknowledges nothing more",
            ));
        }
        let standing = self.meta_fencing_epoch.standing(self.held_fencing_epoch());
        let message = match standing {
            LeaseStanding::InTime => return Ok(()),
            LeaseStanding::NotKnownYet => {
                "broker has not renewed its lease since it took the range up"
            }
            LeaseStanding::Paused => {
                "the lease was not renewed in time; the broker serves again once it is"
            }
            LeaseStanding::Over => {
                "the lease was not renewed in time, and another node may hold the range"
            }
        };
        Err(Refusal {
            code: ErrorCode::Fenced,
            message,
            late: Some(standing),
        })
    }

    /// `(fencing_epoch, lease_active)` for a scrape, as
    /// [`MetaFencingEpoch::published`], with the lease of this leader inactive
    /// while it refuses past the deadline.
    pub fn published_lease(&self) -> (u64, bool) {
        let view = &self.meta_fencing_epoch;
        let (epoch, live) = view.published();
        (epoch, live && view.standing(epoch) == LeaseStanding::InTime)
    }

    /// The answer to a client that is refused.
    fn refused(&self, request_id: u64, stream_id: u64, refusal: &Refusal) -> WireFrame {
        let mut frame = error(request_id, stream_id, refusal.code, refusal.message);
        if matches!(
            refusal.late,
            Some(LeaseStanding::Paused | LeaseStanding::Over)
        ) {
            self.meta_fencing_epoch.count_refused_past_the_deadline();
        }
        if let Message::Error(answer) = &mut frame.message {
            // Only while a renewal can still land. A client that is told to try
            // again stays with this node, and its agent may never run again.
            answer.retryable |= refusal.late == Some(LeaseStanding::Paused);
        }
        frame
    }
}

/// Why nothing of a group was written.
enum NotAppended {
    /// One member's fault: each is run again alone, with the admissions this
    /// pass gave.
    Split {
        problem: vtop_log::LogError,
        readmit: Vec<Option<u64>>,
    },
    /// A resend older than the log's retry window, not all of whose records a
    /// quorum is known to hold.
    BelowTheWindow(vtop_log::LogError),
}

/// Why [`LocalBroker::commit_the_log`] moved no mark.
enum NotCommitted {
    /// This node may not answer for the range now.
    Refused(Refusal),
    /// A later try can do better.
    Waits(String),
}

/// Whether a group holds nothing but resends of records below `mark`. A record
/// it just wrote never counts: only a quorum says that one is committed.
fn all_acknowledged_before(members: &[Result<Vec<ProduceOutcome>, WireFrame>], mark: u64) -> bool {
    members
        .iter()
        .flatten()
        .flatten()
        .all(|outcome| outcome.duplicate && outcome.offset < mark)
}

/// Whether a replicated range could frame every group `config` can seal
/// (#453, review): a group of individually admissible requests is
/// replicated as one batch frame, and a config that could seal a group the
/// plane cannot frame would lose quorum after the leader append. Public so a
/// node can refuse such a config at startup, before it holds a lease it
/// would then fail to build a leader for (#752).
pub fn refuse_unframeable_group_commit(
    range: &RangeIdentity,
    config: &GroupCommitConfig,
) -> BrokerResult<()> {
    let limits = crate::replication::REPLICA_LIMITS;
    let frame = u64::from(limits.max_frame_bytes);
    let header = vtop_protocol::HEADER_LEN as u64;
    let per_request = vtop_protocol::replica_append_frame_size(range, &[])
        .map_err(|problem| BrokerError::InvalidConfig(problem.to_string()))?
        as u64
        - header;
    // How many requests one group can hold: the record threshold seals
    // at max_records (one record per request at the least), the queue
    // at max_pending_requests. ONE request never batches — the driver
    // sends it as a single append, already judged per request — so
    // only a config that can seal a multi-request group is judged
    // here (review).
    let requests = (config.max_records.min(config.max_pending_requests)) as u64;
    if requests > 1 {
        // The record bytes a group can reach: whichever bound is met
        // first (review) — the byte and record thresholds together, or
        // `requests` admissible requests each carrying the most one
        // frame allows. A threshold set high to disable itself does
        // not count against a config the other threshold keeps safe.
        let single_payload_max = frame.saturating_sub(header + per_request);
        let by_thresholds = config
            .max_bytes
            .saturating_add((config.max_records as u64).saturating_mul(16));
        let by_requests = requests.saturating_mul(single_payload_max);
        let worst = header
            .saturating_add(4)
            .saturating_add(requests.saturating_mul(per_request))
            .saturating_add(by_thresholds.min(by_requests));
        if worst > frame {
            return Err(BrokerError::InvalidConfig(format!(
                "group commit could seal a group of up to {worst} bytes on the wire \
                     (max_bytes {} + {} records + {requests} requests), more than the \
                     replica plane frames per append ({frame}); lower max_bytes or \
                     max_records so a sealed group always fits one replica frame",
                config.max_bytes, config.max_records
            )));
        }
    }
    Ok(())
}

/// Whether the log refused a group for something one of its members can
/// cause — a sequence or fencing refusal for one producer, or a size limit
/// a smaller group would meet — rather than for the storage under it. These
/// are all judged before a byte of the group is written.
fn member_can_cause(problem: &vtop_log::LogError) -> bool {
    matches!(
        problem,
        vtop_log::LogError::FirstSequence { .. }
            | vtop_log::LogError::SequenceGap { .. }
            | vtop_log::LogError::SequenceConflict { .. }
            | vtop_log::LogError::SequenceBelowWindow { .. }
            | vtop_log::LogError::ProducerFenced { .. }
            | vtop_log::LogError::RecordTooLarge { .. }
            | vtop_log::LogError::GroupTooLarge { .. }
            | vtop_log::LogError::SegmentByteLimit { .. }
            | vtop_log::LogError::SegmentRecordLimit { .. }
            | vtop_log::LogError::UnsupportedRecordField(_)
    )
}

fn map_metadata_error(error: &MetadataError) -> (ErrorCode, String) {
    match error {
        MetadataError::GenerationMismatch { .. } => {
            (ErrorCode::CheckpointConflict, error.to_string())
        }
        MetadataError::EpochMismatch { .. }
        | MetadataError::LineageMismatch { .. }
        | MetadataError::RecordsMissing { .. } => (ErrorCode::WrongLineage, error.to_string()),
        MetadataError::AlreadyExists | MetadataError::NotFound => {
            (ErrorCode::InvalidRequest, error.to_string())
        }
        MetadataError::InvalidTransition(detail) => (ErrorCode::WrongLineage, detail.clone()),
        MetadataError::Limit(detail) => (ErrorCode::InvalidRequest, detail.clone()),
    }
}

/// Why the replica plane could not frame these records as one append, if it
/// could not (#453): more records than `REPLICA_LIMITS.max_records`, or a
/// frame larger than `REPLICA_LIMITS.max_frame_bytes` — sized byte-exactly
/// by the protocol's own arithmetic (review), so exactly the frames the wire
/// would refuse to encode are refused here, and none the wire would carry.
/// `None` when one append carries them.
pub(crate) fn replica_frame_refusal(
    range: &RangeIdentity,
    records: &[ProduceRecord],
) -> Option<String> {
    let limits = crate::replication::REPLICA_LIMITS;
    if records.len() > limits.max_records as usize {
        return Some(format!(
            "produce carries {} records; the replica plane frames at most {} per append and a \
             follower refuses more at decode — send fewer per request (a stock Kafka client's \
             default batch is 10,000)",
            records.len(),
            limits.max_records
        ));
    }
    let frame = match vtop_protocol::replica_append_frame_size(range, records) {
        Ok(frame) => frame,
        Err(problem) => {
            return Some(format!(
                "produce cannot be framed for the replica plane: {problem}"
            ))
        }
    };
    if frame > limits.max_frame_bytes as usize {
        return Some(format!(
            "produce would be a {frame}-byte replica frame; the replica plane frames at most {} \
             bytes per append — send fewer or smaller records per request",
            limits.max_frame_bytes
        ));
    }
    None
}

fn error(request_id: u64, stream_id: u64, code: ErrorCode, message: &str) -> WireFrame {
    let mut end = message.len().min(vtop_protocol::MAX_ERROR_BYTES);
    while !message.is_char_boundary(end) {
        end -= 1;
    }
    let message = message[..end].to_owned();
    WireFrame {
        request_id,
        stream_id,
        message: Message::Error(ErrorResponse {
            code,
            retryable: matches!(code, ErrorCode::Overloaded | ErrorCode::Storage),
            message,
        }),
    }
}

fn overloaded_budget(request_id: u64, stream_id: u64, reason: BudgetRejectReason) -> WireFrame {
    let _ = reason.default_action(); // document action catalog; PR1 uses RejectRetryable
    debug_assert_eq!(reason.default_action(), OverloadAction::RejectRetryable);
    error(
        request_id,
        stream_id,
        ErrorCode::Overloaded,
        reject_message(reason),
    )
}

#[derive(Clone, Debug)]
pub struct ServerConfig {
    pub cluster_id: Uuid,
    pub node_id: Uuid,
    /// Segment format the server expects its broker to write. V2 is an
    /// explicit opt-in; the default keeps every existing deployment on v1.
    pub segment_format: SegmentFormat,
    pub max_frame_bytes: u32,
    pub max_records_per_frame: u32,
    pub window_bytes: u64,
    pub max_sessions: usize,
    pub max_inflight_requests: usize,
    pub handshake_timeout: Duration,
    pub idle_timeout: Duration,
}

impl ServerConfig {
    pub fn validate(&self) -> BrokerResult<()> {
        if self.max_frame_bytes < 1024 || self.max_frame_bytes > ABSOLUTE_MAX_FRAME_BYTES {
            return Err(BrokerError::InvalidConfig(format!(
                "max_frame_bytes must be in 1024..={ABSOLUTE_MAX_FRAME_BYTES}"
            )));
        }
        if self.window_bytes == 0 || self.window_bytes > MAX_WINDOW_BYTES {
            return Err(BrokerError::InvalidConfig(format!(
                "window_bytes must be in 1..={MAX_WINDOW_BYTES}"
            )));
        }
        if self.max_records_per_frame == 0 || self.max_records_per_frame > ABSOLUTE_MAX_RECORDS {
            return Err(BrokerError::InvalidConfig(format!(
                "max_records_per_frame must be in 1..={ABSOLUTE_MAX_RECORDS}"
            )));
        }
        if self.max_sessions == 0 || self.max_inflight_requests == 0 {
            return Err(BrokerError::InvalidConfig(
                "session and in-flight request limits must be non-zero".to_owned(),
            ));
        }
        if self.handshake_timeout.is_zero() || self.idle_timeout.is_zero() {
            return Err(BrokerError::InvalidConfig(
                "timeouts must be non-zero".to_owned(),
            ));
        }
        Ok(())
    }
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            cluster_id: Uuid::nil(),
            node_id: Uuid::nil(),
            segment_format: SegmentFormat::V1,
            max_frame_bytes: DEFAULT_MAX_FRAME_BYTES,
            max_records_per_frame: DEFAULT_MAX_RECORDS,
            window_bytes: u64::from(DEFAULT_MAX_FRAME_BYTES),
            max_sessions: 1024,
            max_inflight_requests: 128,
            handshake_timeout: Duration::from_secs(5),
            idle_timeout: Duration::from_secs(30),
        }
    }
}

pub struct ServerTlsMaterial {
    pub certificate_chain: Vec<CertificateDer<'static>>,
    pub private_key: PrivateKeyDer<'static>,
    pub client_roots: rustls::RootCertStore,
}

/// One native session's transport: TLS or, on a plaintext plane, the bare
/// socket (#294). The session code is written once against this.
type NativeStream = vtop_meta::transport::MaybeTls<TcpStream>;

/// Maps an authenticated TLS certificate chain and declared principal to the
/// narrow role allowed on a session. The server has no permissive fallback:
/// callers must supply an authorization policy explicitly — and, for a
/// plaintext plane, a second one, since there the declared principal is
/// all there is to go on.
pub trait SessionAuthorizer: Send + Sync + 'static {
    fn authorize(&self, peer_chain_der: &[Vec<u8>], principal_id: Uuid, role: Role) -> bool;

    /// The decision for a session that arrived WITHOUT a certificate — a
    /// plaintext native plane (#294). Refuses by default: an authorizer
    /// written against a certificate chain must say in so many words that
    /// a bare, self-declared principal is acceptable to it, because on a
    /// plaintext plane the declaration is the whole of the evidence. The
    /// TLS path never calls this; it never has an empty chain to ask about,
    /// since rustls has already verified a client certificate by the time
    /// the hello arrives.
    fn authorize_unverified(&self, principal_id: Uuid, role: Role) -> bool {
        let _ = (principal_id, role);
        false
    }
}

/// The broker behind a listener that OUTLIVES any one broker (#284).
///
/// A candidate's native listener binds once and never moves, but the
/// [`LocalBroker`] behind it is rebuilt at each role transition. The slot
/// is read at session ACCEPT: sessions in flight keep the broker they
/// started with — which fails closed the moment it is fenced — and new
/// sessions see the current one. An EMPTY slot refuses the socket
/// outright: a candidate that is not leading has no broker, and spending
/// a TLS handshake to say so would be politeness at the price of load.
#[derive(Default)]
pub struct BrokerSlot {
    inner: std::sync::RwLock<Option<Arc<LocalBroker>>>,
}

impl BrokerSlot {
    pub fn empty() -> Self {
        Self::default()
    }

    pub fn holding(broker: Arc<LocalBroker>) -> Self {
        Self {
            inner: std::sync::RwLock::new(Some(broker)),
        }
    }

    /// Install the broker a promotion built. The caller is responsible for
    /// the #280 ordering — the previous broker must have been drained and
    /// quiesced before its successor is installed.
    pub fn install(&self, broker: Arc<LocalBroker>) {
        *self
            .inner
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(broker);
    }

    /// Empty the slot; new sessions are refused until the next install.
    pub fn clear(&self) {
        *self
            .inner
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = None;
    }

    pub fn current(&self) -> Option<Arc<LocalBroker>> {
        self.inner
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }
}

pub struct NativeServer {
    broker: Arc<BrokerSlot>,
    authorizer: Arc<dyn SessionAuthorizer>,
    /// `None` is a plaintext plane (#294): sessions arrive without a
    /// certificate and are admitted only by
    /// [`SessionAuthorizer::authorize_unverified`].
    acceptor: Option<TlsAcceptor>,
    exposure: PlaintextExposure,
    config: ServerConfig,
    sessions: Arc<Semaphore>,
    requests: Arc<Semaphore>,
    metrics: Arc<ServerMetrics>,
}

impl NativeServer {
    /// Build an mTLS server restricted to TLS 1.3.
    pub fn new(
        broker: Arc<LocalBroker>,
        tls: ServerTlsMaterial,
        authorizer: Arc<dyn SessionAuthorizer>,
        config: ServerConfig,
    ) -> BrokerResult<Self> {
        // The configured format is a declaration of intent; refusing a
        // mismatch here keeps a v1 deployment from silently serving a v2
        // segment (or the reverse) after a bad rollout.
        if config.segment_format != broker.segment_format() {
            return Err(BrokerError::InvalidConfig(format!(
                "configured segment format {:?} does not match the broker's active segment ({:?})",
                config.segment_format,
                broker.segment_format()
            )));
        }
        Self::over_slot(
            Arc::new(BrokerSlot::holding(broker)),
            tls,
            authorizer,
            config,
        )
    }

    /// Build the server over a [`BrokerSlot`], for a candidate whose broker
    /// comes and goes with the lease (#284). The format declaration is
    /// checked per ACCEPT rather than at construction — the slot may be
    /// empty now and hold a broker later — and a mismatched install refuses
    /// sessions loudly instead of serving the wrong format.
    pub fn over_slot(
        broker: Arc<BrokerSlot>,
        tls: ServerTlsMaterial,
        authorizer: Arc<dyn SessionAuthorizer>,
        config: ServerConfig,
    ) -> BrokerResult<Self> {
        config.validate()?;
        // Pin the provider: workspace feature unification can enable more
        // than one rustls backend, and process-level auto-detection then
        // aborts instead of choosing.
        let provider = vtop_meta::transport::tls::crypto_provider();
        let verifier = rustls::server::WebPkiClientVerifier::builder_with_provider(
            Arc::new(tls.client_roots),
            Arc::clone(&provider),
        )
        .build()
        .map_err(|error| {
            BrokerError::InvalidConfig(format!("client certificate roots: {error}"))
        })?;
        let certificate =
            vtop_meta::transport::tls::shown(tls.certificate_chain, tls.private_key, &provider)?;
        let tls_config = rustls::ServerConfig::builder_with_provider(provider)
            .with_protocol_versions(&[&rustls::version::TLS13])?
            .with_client_cert_verifier(verifier)
            .with_cert_resolver(certificate);
        Ok(Self {
            broker,
            authorizer,
            acceptor: Some(TlsAcceptor::from(Arc::new(tls_config))),
            exposure: PlaintextExposure::LoopbackOnly,
            sessions: Arc::new(Semaphore::new(config.max_sessions)),
            requests: Arc::new(Semaphore::new(config.max_inflight_requests)),
            metrics: Arc::new(ServerMetrics::new()),
            config,
        })
    }

    /// A native plane WITHOUT TLS (#294), for a loopback lab or a segment
    /// where something else supplies the transport security this plane is
    /// giving up. Refuses at bind time to serve on anything but a loopback
    /// address; see [`Self::plaintext_on_any_interface`] for the exposed
    /// form.
    ///
    /// What the plane still enforces, and what it cannot: every session
    /// declares a principal and a role in its hello, and the authorizer's
    /// [`SessionAuthorizer::authorize_unverified`] decides on that
    /// declaration ALONE — there is no certificate to bind it to. The
    /// broker beneath is unchanged: producer epochs still fence stale
    /// sessions, the fencing epoch still gates every request, cursors are
    /// still bound to the principal. So the mode's headline cost is
    /// exactly this: anything that can reach the port and knows a
    /// principal's UUID can produce and consume as that principal. The
    /// UUID is not a secret — it appears in every configuration file the
    /// principal is named in — which is why the default exposure is
    /// loopback only.
    pub fn plaintext(
        broker: Arc<LocalBroker>,
        authorizer: Arc<dyn SessionAuthorizer>,
        config: ServerConfig,
    ) -> BrokerResult<Self> {
        if config.segment_format != broker.segment_format() {
            return Err(BrokerError::InvalidConfig(format!(
                "configured segment format {:?} does not match the broker's active segment ({:?})",
                config.segment_format,
                broker.segment_format()
            )));
        }
        Self::over_slot_plaintext(Arc::new(BrokerSlot::holding(broker)), authorizer, config)
    }

    /// [`Self::plaintext`] over a [`BrokerSlot`], for a listener that
    /// outlives the broker behind it.
    pub fn over_slot_plaintext(
        broker: Arc<BrokerSlot>,
        authorizer: Arc<dyn SessionAuthorizer>,
        config: ServerConfig,
    ) -> BrokerResult<Self> {
        config.validate()?;
        Ok(Self {
            broker,
            authorizer,
            acceptor: None,
            exposure: PlaintextExposure::LoopbackOnly,
            sessions: Arc::new(Semaphore::new(config.max_sessions)),
            requests: Arc::new(Semaphore::new(config.max_inflight_requests)),
            metrics: Arc::new(ServerMetrics::new()),
            config,
        })
    }

    /// A plaintext native plane on a NON-LOOPBACK address, acknowledged
    /// explicitly (#294). A separate constructor rather than a flag, as on
    /// the replica plane, because the risk deserves a name at the call
    /// site: read [`Self::plaintext`] for what an unidentified caller on
    /// this port can do. Legitimate inside a sidecar mesh or on a trusted
    /// segment that supplies the authentication this plane no longer does.
    pub fn plaintext_on_any_interface(
        broker: Arc<LocalBroker>,
        authorizer: Arc<dyn SessionAuthorizer>,
        config: ServerConfig,
    ) -> BrokerResult<Self> {
        let mut server = Self::plaintext(broker, authorizer, config)?;
        server.exposure = PlaintextExposure::AnyInterface;
        Ok(server)
    }

    /// [`Self::plaintext_on_any_interface`] over a [`BrokerSlot`].
    pub fn over_slot_plaintext_on_any_interface(
        broker: Arc<BrokerSlot>,
        authorizer: Arc<dyn SessionAuthorizer>,
        config: ServerConfig,
    ) -> BrokerResult<Self> {
        let mut server = Self::over_slot_plaintext(broker, authorizer, config)?;
        server.exposure = PlaintextExposure::AnyInterface;
        Ok(server)
    }

    /// Whether sessions on this plane arrive under TLS.
    pub fn is_encrypted(&self) -> bool {
        self.acceptor.is_some()
    }

    /// This server's request-path counters (#224).
    ///
    /// Always present rather than opt-in: the recording cost is one relaxed
    /// atomic add per request, and an optional path would mean an embedded
    /// broker and a node disagreeing about what they can tell you. Take the
    /// handle before [`Self::serve`], which consumes the server.
    pub fn metrics(&self) -> &Arc<ServerMetrics> {
        &self.metrics
    }

    pub async fn serve(
        self,
        listener: TcpListener,
        mut shutdown: oneshot::Receiver<()>,
    ) -> BrokerResult<()> {
        // CHECKED AT BIND TIME, as on the admin, peer, and replica planes
        // (#294): the question is about the address this endpoint is
        // reachable on, so answering it once means a misconfigured
        // deployment fails to start rather than serving until the first
        // unwanted client arrives.
        if self.acceptor.is_none() {
            let bound = listener.local_addr().map_err(|source| BrokerError::Io {
                path: PathBuf::from("tcp-listener"),
                source,
            })?;
            if self.exposure == PlaintextExposure::LoopbackOnly && !bound.ip().is_loopback() {
                return Err(BrokerError::InvalidConfig(format!(
                    "refusing to serve a plaintext native endpoint on {bound}: it is not a \
                     loopback address, and a plaintext session carries no certificate — the \
                     principal it declares is the whole of the evidence, so anything that can \
                     reach this port and knows a principal's UUID can produce and consume as \
                     that principal. Bind to 127.0.0.1 for local use, enable TLS to expose \
                     it, or construct the server with `plaintext_on_any_interface` if that is \
                     genuinely intended."
                )));
            }
            vtop_log::stderr_line!(
                "warning: native endpoint {bound} is PLAINTEXT: sessions carry no certificate, \
                 so a principal is whatever the client declares. Sessions are admitted only if \
                 the authorizer accepts unverified principals; the fencing epoch, producer \
                 epochs, and cursor binding still apply."
            );
        }
        let mut sessions = JoinSet::new();
        loop {
            tokio::select! {
                _ = &mut shutdown => break,
                // A session's end is its own, however it ended: `serve_session`
                // has reported what there is to report.
                _ = sessions.join_next(), if !sessions.is_empty() => {}
                accepted = crate::accept::accept_retrying(
                    "native listener",
                    crate::accept::ACCEPT_RETRY_DELAY,
                    || listener.accept(),
                ) => {
                    let (socket, peer) = accepted;
                    vtop_meta::transport::no_delay("native listener", socket.set_nodelay(true));
                    let Ok(permit) = Arc::clone(&self.sessions).try_acquire_owned() else {
                        // Explicit overload: refuse the socket rather than queue
                        // unbounded accept work. No request was accepted.
                        self.metrics.session_refused_at_capacity();
                        drop(socket);
                        continue;
                    };
                    // Read AT ACCEPT: sessions keep the broker they started
                    // with (it fails closed once fenced); new sessions see
                    // the slot's current holder. Empty — a candidate not
                    // currently leading — refuses the socket (#284).
                    let Some(broker) = self.broker.current() else {
                        self.metrics.session_refused_no_broker();
                        drop(socket);
                        continue;
                    };
                    if self.config.segment_format != broker.segment_format() {
                        // A mismatched install: refuse loudly rather than
                        // serve a format the deployment did not declare.
                        self.metrics.session_refused_no_broker();
                        vtop_log::stderr_line!(
                            "refusing session: installed broker serves {:?} but this listener \
                             declared {:?}",
                            broker.segment_format(),
                            self.config.segment_format
                        );
                        drop(socket);
                        continue;
                    }
                    // The handshake budget starts HERE, at accept (review):
                    // the permit is already held, so scheduler delay before
                    // the session task first runs is inside the budget too.
                    let deadline = tokio::time::Instant::now() + self.config.handshake_timeout;
                    let context = SessionContext {
                        acceptor: self.acceptor.clone(),
                        broker,
                        authorizer: Arc::clone(&self.authorizer),
                        requests: Arc::clone(&self.requests),
                        config: self.config.clone(),
                        metrics: Arc::clone(&self.metrics),
                    };
                    sessions.spawn(async move {
                        let _permit = permit;
                        serve_session(socket, peer, context, deadline).await;
                    });
                }
            }
        }
        sessions.abort_all();
        while sessions.join_next().await.is_some() {}
        Ok(())
    }
}

async fn write_session_frame(
    stream: &mut NativeStream,
    frame: &WireFrame,
    limits: ProtocolLimits,
    write_timeout: Duration,
) -> BrokerResult<()> {
    timeout(write_timeout, write_frame(stream, frame, limits))
        .await
        .map_err(|_| BrokerError::Timeout("protocol response write"))??;
    Ok(())
}

/// Closes the active-session gauge on every exit path from the session loop.
struct SessionGuard {
    metrics: Arc<ServerMetrics>,
    role: Role,
}

impl Drop for SessionGuard {
    fn drop(&mut self) {
        self.metrics.session_closed(self.role);
    }
}

/// Records one request's outcome exactly once, on whichever path it leaves by.
///
/// The session loop answers a request from a dozen places: the broker's own
/// reply, but also capacity refusals, budget rejections, authorization
/// failures, and the encode/window checks that can turn a successful broker
/// response into an error frame after the fact. Accounting written at the
/// happy path alone under-counts refusals precisely when refusals are the
/// story, and over-counts successes for a fetch the client never received.
///
/// So the default on drop is `Error`, and a caller must explicitly claim
/// success. A future `continue` added to this loop is then counted correctly
/// without anyone remembering to; the failure mode of forgetting is an
/// over-reported error rate, which is investigated, rather than an
/// under-reported one, which is not.
struct RequestRecord<'a> {
    metrics: &'a ServerMetrics,
    kind: RequestKind,
    started: std::time::Instant,
    recorded: bool,
}

impl<'a> RequestRecord<'a> {
    fn new(metrics: &'a ServerMetrics, kind: RequestKind) -> Self {
        Self {
            metrics,
            kind,
            started: std::time::Instant::now(),
            recorded: false,
        }
    }

    fn complete(&mut self, outcome: RequestOutcome) {
        if self.recorded {
            return;
        }
        self.recorded = true;
        // Measured around the broker's own work, not the socket write: this is
        // the number that answers "is the log slow", and folding a slow
        // consumer's TCP backpressure into it would hide that answer.
        self.metrics
            .request_completed(self.kind, outcome, self.started.elapsed());
    }
}

impl Drop for RequestRecord<'_> {
    fn drop(&mut self) {
        self.complete(RequestOutcome::Error);
    }
}

/// Everything one session needs from the server that spawned it.
///
/// Bundled rather than passed as eight positional arguments: they are all
/// clones of server-wide state with the same lifetime, and a long positional
/// list is where a future edit swaps two `Arc`s of compatible type without the
/// compiler noticing.
struct SessionContext {
    acceptor: Option<TlsAcceptor>,
    broker: Arc<LocalBroker>,
    authorizer: Arc<dyn SessionAuthorizer>,
    requests: Arc<Semaphore>,
    config: ServerConfig,
    metrics: Arc<ServerMetrics>,
}

/// Serve one connection to its end. A session that fails ends alone: the
/// listener and the other sessions go on. It is counted, and a line names its
/// peer; this line holds nothing the client sent.
///
/// Requests are run by the broker in a blocking task. One that fails there
/// reaches the session as a failed task, and is counted here too.
async fn serve_session(
    socket: TcpStream,
    peer: SocketAddr,
    context: SessionContext,
    deadline: tokio::time::Instant,
) {
    let metrics = Arc::clone(&context.metrics);
    let failed_in = match unless_it_panics(serve_connection(socket, context, deadline)).await {
        None => "its own handling",
        Some(Err(BrokerError::Task(problem))) if problem.is_panic() => "a request",
        // Every other end is an ordinary one, and counted where it happens.
        Some(_) => return,
    };
    metrics.session_failed();
    vtop_meta::transport::warn_rate_limited(
        "native-session-failed",
        &format!(
            "the native session of {peer} ended on a panic in {failed_in}. The connection is \
             closed, and the node goes on serving every other session. This is a fault of the \
             node, not of the client: report it. vtop_broker_sessions_failed_total counts them"
        ),
    );
}

/// What `work` comes to, or `None` when it panics.
async fn unless_it_panics<F>(work: F) -> Option<F::Output>
where
    F: std::future::Future,
{
    use std::panic::{catch_unwind, AssertUnwindSafe};
    use std::task::Poll;
    let mut work = std::pin::pin!(work);
    std::future::poll_fn(|cx| {
        // Unwind safety: work that panicked is not polled again, and what it
        // shares with other tasks has to bear a panic in any of them, as it
        // does under the runtime's own catch around every task.
        match catch_unwind(AssertUnwindSafe(|| {
            std::future::Future::poll(work.as_mut(), cx)
        })) {
            Ok(polled) => polled.map(Some),
            Err(_) => Poll::Ready(None),
        }
    })
    .await
}

async fn serve_connection(
    socket: TcpStream,
    context: SessionContext,
    deadline: tokio::time::Instant,
) -> BrokerResult<()> {
    let SessionContext {
        acceptor,
        broker,
        authorizer,
        requests,
        config,
        metrics,
    } = context;
    // ONE budget for everything before a session exists (review): the
    // dialect judgment, the TLS accept and the first frame share the
    // deadline the accept loop computed, so a peer that speaks one byte late
    // cannot hold a session permit for a budget per stage.
    // Judged FIRST, within that budget (#294 slice 6): a peer that speaks
    // the other transport is refused by name and counted as a refused
    // handshake, instead of failing as a reset on its side and a bad magic
    // on this one.
    let judged = tokio::time::timeout_at(
        deadline,
        vtop_meta::transport::judge_dialect(
            &socket,
            "native",
            "native_transport",
            acceptor.is_some(),
        ),
    )
    .await;
    match judged {
        Err(_) => {
            metrics.session_refused_handshake();
            return Err(BrokerError::Timeout("transport judgment"));
        }
        Ok(Err(source)) => {
            metrics.session_refused_handshake();
            return Err(BrokerError::Io {
                path: PathBuf::from("native-accept"),
                source,
            });
        }
        Ok(Ok(vtop_meta::transport::DialectVerdict::Refused(message))) => {
            metrics.session_refused_handshake();
            return Err(BrokerError::CrossMode(message));
        }
        Ok(Ok(
            vtop_meta::transport::DialectVerdict::Agrees
            | vtop_meta::transport::DialectVerdict::Unjudged,
        )) => {}
    }
    let mut stream = match acceptor {
        Some(acceptor) => {
            let handshake = tokio::time::timeout_at(deadline, acceptor.accept(socket)).await;
            match handshake {
                Err(_) => {
                    metrics.session_refused_handshake();
                    return Err(BrokerError::Timeout("TLS handshake"));
                }
                Ok(Err(source)) => {
                    metrics.session_refused_handshake();
                    return Err(BrokerError::Io {
                        path: PathBuf::from("tls-session"),
                        source,
                    });
                }
                Ok(Ok(stream)) => NativeStream::Tls(Box::new(stream.into())),
            }
        }
        // A plaintext plane (#294): no handshake, no certificate, and the
        // authorizer is asked a different question below.
        None => NativeStream::Plain(socket),
    };
    let peer_chain_der = stream
        .peer_certificates()
        .unwrap_or_default()
        .iter()
        .map(|certificate| certificate.as_ref().to_vec())
        .collect::<Vec<_>>();
    let initial_limits = ProtocolLimits {
        max_frame_bytes: config.max_frame_bytes,
        max_records: config.max_records_per_frame,
    };
    let frame =
        match tokio::time::timeout_at(deadline, read_frame(&mut stream, initial_limits)).await {
            Err(_) => {
                metrics.session_refused_handshake();
                return Err(BrokerError::Timeout("protocol handshake"));
            }
            Ok(Err(problem)) => {
                metrics.session_refused_handshake();
                return Err(problem.into());
            }
            Ok(Ok(frame)) => frame,
        };
    let Some(WireFrame {
        request_id: 0,
        stream_id: 0,
        message: Message::ClientHello(hello),
    }) = frame
    else {
        metrics.session_refused_handshake();
        return Ok(());
    };
    let (authorized, refusal) = if stream.is_encrypted() {
        (
            authorizer.authorize(&peer_chain_der, hello.principal_id, hello.role),
            "the client certificate is not authorized for the requested principal and role. The \
             node refused the session; the node's log says which check failed. Check that the \
             certificate was issued to that principal and that the role is producer or consumer.",
        )
    } else {
        // Say what was actually judged: there is no certificate on a
        // plaintext plane, and telling the client one was refused would
        // send it looking for a problem it does not have.
        (
            authorizer.authorize_unverified(hello.principal_id, hello.role),
            "plaintext session: the declared principal and role are not accepted without a \
             certificate",
        )
    };
    if !authorized {
        metrics.session_refused_unauthorized();
        write_session_frame(
            &mut stream,
            &error(0, 0, ErrorCode::Unauthorized, refusal),
            initial_limits,
            config.idle_timeout,
        )
        .await?;
        return Ok(());
    }
    let (role, negotiated_limits, negotiated_window) = match negotiate(&hello, &config) {
        Ok(value) => value,
        Err((code, message)) => {
            metrics.session_refused_handshake();
            write_session_frame(
                &mut stream,
                &error(0, 0, code, message),
                initial_limits,
                config.idle_timeout,
            )
            .await?;
            return Ok(());
        }
    };
    let first_nonce = Uuid::new_v4();
    let second_nonce = Uuid::new_v4();
    let mut session_nonce = [0_u8; 32];
    session_nonce[..16].copy_from_slice(first_nonce.as_bytes());
    session_nonce[16..].copy_from_slice(second_nonce.as_bytes());
    let ack = WireFrame {
        request_id: 0,
        stream_id: 0,
        message: Message::ServerHello(ServerHello {
            cluster_id: config.cluster_id,
            node_id: config.node_id,
            selected_major: PROTOCOL_MAJOR,
            selected_minor: PROTOCOL_MINOR,
            max_frame_bytes: negotiated_limits.max_frame_bytes,
            max_records: negotiated_limits.max_records,
            // This first implementation processes one request at a time per
            // connection and bounds concurrency across sessions globally.
            max_inflight_requests: 1,
            initial_window_bytes: negotiated_window,
            session_nonce,
        }),
    };
    write_session_frame(&mut stream, &ack, negotiated_limits, config.idle_timeout).await?;
    metrics.session_opened(role);
    // The session loop below leaves through a dozen `return` sites, several of
    // them error paths. A guard closes the gauge on all of them; a manual
    // decrement at each `return` is exactly the bookkeeping that goes stale on
    // the next edit and leaves the active-session count climbing forever.
    let _session = SessionGuard {
        metrics: Arc::clone(&metrics),
        role,
    };

    let mut last_request_id = 0_u64;
    let mut send_credit = negotiated_window;
    let principal_id = hello.principal_id;
    let conn_budget = match role {
        Role::Consumer => broker.memory_budget().open_consumer_connection(),
        Role::Producer | Role::Peer | Role::Administrator => {
            broker.memory_budget().open_producer_connection()
        }
    };
    // When true, stop admitting new work frames until WindowUpdate restores
    // send credit (OverloadAction::PauseReads for slow consumers).
    let mut pause_reads = false;
    loop {
        if pause_reads {
            // Only accept WindowUpdate / Ping while paused; other frames are
            // rejected retryably so accepted produce/fetch work is never dropped.
            let frame = match timeout(
                config.idle_timeout,
                read_frame(&mut stream, negotiated_limits),
            )
            .await
            {
                Err(_) => return Ok(()),
                Ok(Err(problem)) => return Err(problem.into()),
                Ok(Ok(None)) => return Ok(()),
                Ok(Ok(Some(frame))) => frame,
            };
            let request_id = frame.request_id;
            let stream_id = frame.stream_id;
            // Defaults to Error on drop; each arm below claims success only
            // when the client actually got the answer it asked for.
            let mut record = RequestRecord::new(&metrics, RequestKind::of(&frame.message));
            match frame.message {
                Message::WindowUpdate(update) => {
                    if update.additional_bytes == 0 {
                        let response = error(
                            request_id,
                            0,
                            ErrorCode::InvalidRequest,
                            "window update must add at least one byte",
                        );
                        write_session_frame(
                            &mut stream,
                            &response,
                            negotiated_limits,
                            config.idle_timeout,
                        )
                        .await?;
                    } else {
                        send_credit = send_credit
                            .saturating_add(update.additional_bytes)
                            .min(config.window_bytes);
                        if send_credit > 0 {
                            pause_reads = false;
                        }
                        record.complete(RequestOutcome::Ok);
                    }
                    continue;
                }
                Message::Ping => {
                    write_session_frame(
                        &mut stream,
                        &WireFrame {
                            request_id,
                            stream_id,
                            message: Message::Pong,
                        },
                        negotiated_limits,
                        config.idle_timeout,
                    )
                    .await?;
                    record.complete(RequestOutcome::Ok);
                    continue;
                }
                _ => {
                    let response =
                        overloaded_budget(request_id, stream_id, BudgetRejectReason::ConsumerConn);
                    write_session_frame(
                        &mut stream,
                        &response,
                        negotiated_limits,
                        config.idle_timeout,
                    )
                    .await?;
                    continue;
                }
            }
        }
        let frame = match timeout(
            config.idle_timeout,
            read_frame(&mut stream, negotiated_limits),
        )
        .await
        {
            Err(_) => return Ok(()),
            Ok(Err(problem)) => return Err(problem.into()),
            Ok(Ok(None)) => return Ok(()),
            Ok(Ok(Some(frame))) => frame,
        };
        let request_id = frame.request_id;
        // Created here, before ANY of the refusal paths below, so a capacity
        // refusal, an authorization failure, or a budget rejection is counted
        // as the refused request it is. This is the accounting that used to
        // sit only on the happy path and went flat exactly when the broker was
        // busy refusing work.
        let mut record = RequestRecord::new(&metrics, RequestKind::of(&frame.message));
        if request_id == 0 || request_id <= last_request_id {
            let response = error(
                request_id,
                frame.stream_id,
                ErrorCode::InvalidRequest,
                "request IDs must be non-zero and strictly increasing per session",
            );
            write_session_frame(
                &mut stream,
                &response,
                negotiated_limits,
                config.idle_timeout,
            )
            .await?;
            continue;
        }
        last_request_id = request_id;
        if matches!(
            &frame.message,
            Message::ProduceRequest(request) if request.producer_id != principal_id
        ) {
            let response = error(
                request_id,
                frame.stream_id,
                ErrorCode::Unauthorized,
                "producer ID must equal the authenticated session principal ID",
            );
            write_session_frame(
                &mut stream,
                &response,
                negotiated_limits,
                config.idle_timeout,
            )
            .await?;
            continue;
        }
        // Mirror of the producer rule above: a consumer-group member identity
        // is only trusted when it is the TLS-authenticated principal, so one
        // authenticated consumer cannot move another member's cursor.
        if matches!(
            &frame.message,
            Message::CommitCursorRequest(request) if request.member_id != principal_id
        ) {
            let response = error(
                request_id,
                frame.stream_id,
                ErrorCode::Unauthorized,
                "member ID must equal the authenticated session principal ID",
            );
            write_session_frame(
                &mut stream,
                &response,
                negotiated_limits,
                config.idle_timeout,
            )
            .await?;
            continue;
        }
        // The fetch budget reservation is an RAII guard scoped to the rest of
        // this loop iteration: it must stay alive until this request's
        // response bytes have been written to the session (every exit path
        // included). Dropping it earlier releases the fetch-response-queue
        // budget while the bytes still sit in the write path, so
        // slow-consumer pileups would go unaccounted exactly when they
        // matter.
        let (frame, _fetch_reservation): (WireFrame, Option<BudgetReservation>) = match frame {
            WireFrame {
                message: Message::WindowUpdate(update),
                ..
            } => {
                if update.additional_bytes == 0 {
                    let response = error(
                        request_id,
                        0,
                        ErrorCode::InvalidRequest,
                        "window update must add at least one byte",
                    );
                    write_session_frame(
                        &mut stream,
                        &response,
                        negotiated_limits,
                        config.idle_timeout,
                    )
                    .await?;
                } else {
                    send_credit = send_credit
                        .saturating_add(update.additional_bytes)
                        .min(config.window_bytes);
                    if send_credit > 0 {
                        pause_reads = false;
                    }
                    record.complete(RequestOutcome::Ok);
                }
                continue;
            }
            WireFrame {
                request_id,
                stream_id,
                message: Message::Ping,
            } => {
                write_session_frame(
                    &mut stream,
                    &WireFrame {
                        request_id,
                        stream_id,
                        message: Message::Pong,
                    },
                    negotiated_limits,
                    config.idle_timeout,
                )
                .await?;
                record.complete(RequestOutcome::Ok);
                continue;
            }
            WireFrame {
                request_id,
                stream_id,
                message: Message::FetchRequest(mut request),
            } => {
                if send_credit == 0 {
                    let response = error(
                        request_id,
                        stream_id,
                        ErrorCode::Overloaded,
                        "session byte window is exhausted; send WindowUpdate",
                    );
                    write_session_frame(
                        &mut stream,
                        &response,
                        negotiated_limits,
                        config.idle_timeout,
                    )
                    .await?;
                    // PauseReads: stop admitting fetch work until credit returns.
                    pause_reads = true;
                    broker
                        .memory_budget()
                        .record_rejection(BudgetRejectReason::ConsumerConn);
                    continue;
                }
                // Budget the log fetch in log-encoded bytes, which bound the
                // wire bytes from above (the storage frame carries more fixed
                // overhead per record than the wire frame); 128 covers the
                // response's fixed fields. A first record excluded by this
                // budget is still served alone by the progress refetch in
                // `LocalBroker::handle`.
                let response_budget = negotiated_limits
                    .max_frame_bytes
                    .saturating_sub(vtop_protocol::HEADER_LEN as u32 + 128)
                    .max(1);
                request.max_bytes = request
                    .max_bytes
                    .min(u32::try_from(send_credit).unwrap_or(u32::MAX))
                    .min(response_budget);
                let reservation = match broker
                    .memory_budget()
                    .try_reserve_fetch(u64::from(request.max_bytes), &conn_budget)
                {
                    Ok(reservation) => reservation,
                    Err(reason) => {
                        let response = overloaded_budget(request_id, stream_id, reason);
                        write_session_frame(
                            &mut stream,
                            &response,
                            negotiated_limits,
                            config.idle_timeout,
                        )
                        .await?;
                        if matches!(
                            reason,
                            BudgetRejectReason::ConsumerConn | BudgetRejectReason::FetchQueue
                        ) {
                            pause_reads = true;
                        }
                        continue;
                    }
                };
                (
                    WireFrame {
                        request_id,
                        stream_id,
                        message: Message::FetchRequest(request),
                    },
                    Some(reservation),
                )
            }
            value => (value, None),
        };
        let Ok(permit) = Arc::clone(&requests).try_acquire_owned() else {
            let response = error(
                request_id,
                frame.stream_id,
                ErrorCode::Overloaded,
                "broker request capacity is exhausted",
            );
            write_session_frame(
                &mut stream,
                &response,
                negotiated_limits,
                config.idle_timeout,
            )
            .await?;
            continue;
        };
        // Size the request before it moves into the blocking task. Produce
        // volume is taken from the request rather than the response because
        // the response carries only offsets, and it is recorded only once the
        // FINAL frame is known, so neither a refused append nor a fetch the
        // client never received is counted as accepted throughput.
        let produced = match &frame.message {
            Message::ProduceRequest(request) => Some((
                request.records.len() as u64,
                request
                    .records
                    .iter()
                    .map(|record| (record.key.len() + record.value.len()) as u64)
                    .sum::<u64>(),
            )),
            _ => None,
        };

        let broker = Arc::clone(&broker);
        let session_budget = conn_budget.clone();
        let response = tokio::task::spawn_blocking(move || {
            let _permit = permit;
            broker.handle_with_connection(role, frame, Some(&session_budget))
        })
        .await?;
        // The broker's verdict is not yet final: the encode-limit and
        // send-credit checks below can still turn this into an error frame, so
        // nothing is claimed until the bytes the client will actually receive
        // are known.
        let broker_outcome = RequestOutcome::of(&response.message);
        let fetched = match &response.message {
            Message::FetchResponse(fetched) => Some((
                fetched.records.len() as u64,
                fetched
                    .records
                    .iter()
                    .map(|record| (record.key.len() + record.value.len()) as u64)
                    .sum::<u64>(),
            )),
            _ => None,
        };
        let is_fetch_response = fetched.is_some();
        let encoded = match encode_frame(&response, negotiated_limits) {
            Ok(encoded) => encoded,
            // Only a single-record progress fetch can exceed the negotiated
            // frame: the client must reconnect with a larger frame limit, so
            // answer with a terminal error instead of dropping the session.
            Err(vtop_protocol::ProtocolError::Limit(_)) if is_fetch_response => {
                let response = error(
                    request_id,
                    response.stream_id,
                    ErrorCode::InvalidRequest,
                    "the next record exceeds the negotiated frame limit; reconnect with a larger max_frame_bytes",
                );
                write_session_frame(
                    &mut stream,
                    &response,
                    negotiated_limits,
                    config.idle_timeout,
                )
                .await?;
                continue;
            }
            Err(problem) => return Err(problem.into()),
        };
        if is_fetch_response {
            let response_bytes = encoded.len() as u64;
            if response_bytes > send_credit {
                let response = error(
                    request_id,
                    response.stream_id,
                    ErrorCode::Overloaded,
                    "session byte window is exhausted; send WindowUpdate",
                );
                write_session_frame(
                    &mut stream,
                    &response,
                    negotiated_limits,
                    config.idle_timeout,
                )
                .await?;
                pause_reads = true;
                continue;
            }
            send_credit -= response_bytes;
        }
        write_session_bytes(&mut stream, &encoded, config.idle_timeout).await?;
        // The client has the bytes: this is the first point at which the
        // outcome and the volume are true.
        record.complete(broker_outcome);
        if broker_outcome == RequestOutcome::Ok {
            if let Some((records, bytes)) = produced {
                metrics.produced(records, bytes);
            }
            if let Some((records, bytes)) = fetched {
                metrics.fetched(records, bytes);
            }
        }
    }
}

async fn write_session_bytes(
    stream: &mut NativeStream,
    encoded: &[u8],
    write_timeout: Duration,
) -> BrokerResult<()> {
    use tokio::io::AsyncWriteExt;
    timeout(write_timeout, async {
        stream.write_all(encoded).await?;
        stream.flush().await
    })
    .await
    .map_err(|_| BrokerError::Timeout("protocol response write"))?
    .map_err(|source| BrokerError::Io {
        path: PathBuf::from("tls-session"),
        source,
    })?;
    Ok(())
}

fn negotiate(
    hello: &ClientHello,
    config: &ServerConfig,
) -> Result<(Role, ProtocolLimits, u64), (ErrorCode, &'static str)> {
    if hello.cluster_id != config.cluster_id {
        return Err((ErrorCode::WrongCluster, "cluster identity mismatch"));
    }
    if hello.minimum_major > PROTOCOL_MAJOR || hello.maximum_major < PROTOCOL_MAJOR {
        return Err((
            ErrorCode::UnsupportedVersion,
            "no common protocol major version",
        ));
    }
    if hello.requested_max_frame_bytes < 1024
        || hello.requested_max_frame_bytes > ABSOLUTE_MAX_FRAME_BYTES
    {
        return Err((ErrorCode::InvalidRequest, "invalid client frame limit"));
    }
    if hello.requested_max_inflight_requests == 0 {
        return Err((
            ErrorCode::InvalidRequest,
            "invalid client in-flight request limit",
        ));
    }
    if hello.requested_max_records == 0 || hello.requested_max_records > ABSOLUTE_MAX_RECORDS {
        return Err((ErrorCode::InvalidRequest, "invalid client record limit"));
    }
    if hello.initial_window_bytes == 0 || hello.initial_window_bytes > MAX_WINDOW_BYTES {
        return Err((ErrorCode::InvalidRequest, "invalid client receive window"));
    }
    Ok((
        hello.role,
        ProtocolLimits {
            max_frame_bytes: hello.requested_max_frame_bytes.min(config.max_frame_bytes),
            max_records: hello
                .requested_max_records
                .min(config.max_records_per_frame),
        },
        hello.initial_window_bytes.min(config.window_bytes),
    ))
}

fn io_error(path: &Path, source: std::io::Error) -> BrokerError {
    BrokerError::Io {
        path: path.to_path_buf(),
        source,
    }
}

#[cfg(unix)]
fn sync_parent(storage: &dyn Storage, path: &Path) -> BrokerResult<()> {
    let parent = path.parent().unwrap_or_else(|| Path::new("."));
    storage
        .sync_dir(parent)
        .map_err(|source| io_error(parent, source))
}

#[cfg(not(unix))]
fn sync_parent(_storage: &dyn Storage, _path: &Path) -> BrokerResult<()> {
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use rcgen::{generate_simple_self_signed, CertifiedKey};
    use rustls::pki_types::{PrivatePkcs8KeyDer, ServerName};
    use std::fs::OpenOptions;
    use tempfile::TempDir;
    use tokio_rustls::TlsConnector;
    use vtop_log::{
        ActiveSegment, KeyRange, RangeLineage, SegmentConfig, SegmentConfigV2, SegmentDescriptor,
        SegmentDescriptorV2,
    };
    use vtop_protocol::{
        ClientHello, CommitCursorRequest, FetchRequest, ProduceRecord, ProduceRequest,
    };

    /// The whole point of the non-blocking accessor: a scrape must give up
    /// rather than queue behind a produce that is mid-fsync.
    #[test]
    fn a_lease_snapshot_yields_rather_than_waiting_for_the_append_path() {
        let lease = MetaFencingEpoch::new(7);
        assert_eq!(lease.try_snapshot(), Some((7, true)));

        let held = lease.lock();
        assert_eq!(
            lease.try_snapshot(),
            None,
            "a contended view must report contention, not block the caller"
        );
        drop(held);

        lease.clear_lease(7);
        assert_eq!(
            lease.try_snapshot(),
            Some((7, false)),
            "the epoch is retained on release; only the lease bit drops"
        );
    }

    /// What a scrape reads (#727): it answers while an append holds the view,
    /// and every change is in it by the time the change returns.
    #[test]
    fn the_published_view_answers_under_an_append_and_follows_every_change() {
        let lease = MetaFencingEpoch::new_inactive(3);
        assert_eq!(lease.published(), (3, false));
        let changes: [fn(&MetaFencingEpoch); 11] = [
            |lease| lease.set(5),
            |lease| lease.set(4),
            |lease| lease.suspend(4),
            |lease| lease.suspend(5),
            |lease| lease.set(5),
            |lease| lease.clear_lease(4),
            |lease| lease.clear_lease(5),
            |lease| lease.set(5),
            |lease| lease.set(6),
            |lease| lease.clear_lease(8),
            |lease| lease.set(8),
        ];
        for change in changes {
            change(&lease);
            assert_eq!(Some(lease.published()), lease.try_snapshot());
        }

        let lease = MetaFencingEpoch::new(7);
        let held = lease.lock();
        assert_eq!(lease.try_snapshot(), None);
        assert_eq!(lease.published(), (7, true));
        drop(held);
    }

    /// A lease-driven broker must not serve on its configured epoch before
    /// the agent's first successful acquisition: authority comes from
    /// metadata, and at startup metadata has said nothing yet.
    #[test]
    fn an_inactive_view_stays_fenced_until_the_first_grant() {
        let lease = MetaFencingEpoch::new_inactive(3);
        assert_eq!(
            lease.try_snapshot(),
            Some((3, false)),
            "no grant has been observed; the broker must fail closed"
        );

        // A grant below the configured floor is stale by definition.
        lease.set(2);
        assert_eq!(lease.try_snapshot(), Some((3, false)));

        // The restart case: metadata still records this node's lease at the
        // configured epoch, and the agent's first renewal republishes it.
        lease.set(3);
        assert_eq!(
            lease.try_snapshot(),
            Some((3, true)),
            "republishing the configured epoch must activate the view"
        );
    }

    /// The distinction between suspending and releasing, pinned: a holder
    /// that could not verify its promotion must stop serving, but its own
    /// live grant must still be able to reactivate the view on retry. A
    /// release here would wedge the range under its own lease.
    #[test]
    fn a_suspended_epoch_reactivates_on_the_same_grant_where_a_release_would_not() {
        let lease = MetaFencingEpoch::new_inactive(0);
        lease.set(5);
        assert_eq!(lease.try_snapshot(), Some((5, true)));

        lease.suspend(5);
        assert_eq!(
            lease.try_snapshot(),
            Some((5, false)),
            "a suspended holder must not serve"
        );
        lease.set(5);
        assert_eq!(
            lease.try_snapshot(),
            Some((5, true)),
            "the same live grant must reactivate a suspended view"
        );

        // A stale suspension must not deactivate a newer grant.
        lease.set(6);
        lease.suspend(5);
        assert_eq!(lease.try_snapshot(), Some((6, true)));

        // Contrast with release: the epoch is finished for good.
        lease.clear_lease(6);
        lease.set(6);
        assert_eq!(
            lease.try_snapshot(),
            Some((6, false)),
            "a released epoch stays finished; only a newer grant serves again"
        );
    }

    /// A view that refused writes while it was inactive says when that is over,
    /// once, and how many it refused (#727). One that refused none says
    /// nothing: every read of the lease sets the view.
    #[test]
    fn a_view_says_that_it_is_active_again_only_after_it_refused_a_write() {
        let lease = MetaFencingEpoch::new(5);
        let refuse = || lease.count_refused_view_inactive("replica 7".to_owned());
        assert_eq!(lease.activate(5), None, "it was active");
        lease.suspend(5);
        assert_eq!(lease.activate(5), None, "it refused nothing");

        lease.suspend(5);
        refuse();
        lease.suspend(5);
        refuse();
        assert_eq!(lease.activate(4), None, "a stale grant changes nothing");
        let (replica, line) = lease.activate(5).expect("two writes were refused");
        assert_eq!(replica, "replica 7");
        for part in [
            "replica 7: ",
            "active again, at fencing epoch 5",
            "refused 2 ",
        ] {
            assert!(line.contains(part), "{part}: {line}");
        }
        assert_eq!(lease.activate(5), None, "said once");
        assert_eq!(lease.writes_refused_view_inactive(), 2, "the total stays");

        // An ended lease is not active again before a newer grant.
        lease.clear_lease(5);
        refuse();
        assert_eq!(lease.activate(5), None, "a released epoch stays finished");
        assert!(lease.activate(6).is_some());
    }

    struct TestAuthorizer {
        leaf_der: Vec<u8>,
        principal_id: Uuid,
    }

    impl SessionAuthorizer for TestAuthorizer {
        fn authorize(&self, peer_chain_der: &[Vec<u8>], principal_id: Uuid, role: Role) -> bool {
            peer_chain_der.first() == Some(&self.leaf_der)
                && principal_id == self.principal_id
                && matches!(role, Role::Producer | Role::Consumer)
        }
    }

    fn fixture() -> (TempDir, Arc<LocalBroker>, RangeIdentity) {
        let dir = tempfile::tempdir().unwrap();
        let range_id = Uuid::from_u128(10);
        let range = RangeIdentity {
            topic: "native".to_owned(),
            topic_epoch: 1,
            range_id,
            range_generation: 0,
        };
        let descriptor = SegmentDescriptor {
            segment_id: Uuid::from_u128(11),
            topic: range.topic.clone(),
            topic_epoch: range.topic_epoch,
            lineage: RangeLineage {
                range_id,
                generation: 0,
                key_range: KeyRange::full(),
                parents: Vec::new(),
            },
            base_offset: 0,
        };
        let segment = ActiveSegment::create(
            dir.path().join("native.active"),
            descriptor,
            SegmentConfig::default(),
        )
        .unwrap();
        let epochs = ProducerEpochJournal::open(dir.path().join("native.epochs")).unwrap();
        let broker = Arc::new(LocalBroker::new(segment, epochs, range.clone(), 7).unwrap());
        (dir, broker, range)
    }

    /// A v2-mode broker over a fresh proof-carrying segment. Sealing is not
    /// broker API, so broker tests never seal this segment.
    fn fixture_v2(dir: &TempDir, journal_name: &str) -> (Arc<LocalBroker>, RangeIdentity) {
        let range_id = Uuid::from_u128(50);
        let range = RangeIdentity {
            topic: "native-v2".to_owned(),
            topic_epoch: 1,
            range_id,
            range_generation: 0,
        };
        let descriptor = SegmentDescriptorV2 {
            segment_id: Uuid::from_u128(51),
            topic: range.topic.clone(),
            topic_epoch: range.topic_epoch,
            lineage: RangeLineage::root(range_id),
            base_offset: 0,
            segment_generation: 0,
            creation_node_id: Uuid::from_u128(52),
            creation_fencing_epoch: 7,
        };
        let path = dir.path().join("native-v2.active");
        let segment = if path.exists() {
            ActiveSegment::recover(&path).unwrap()
        } else {
            ActiveSegment::create_v2(&path, descriptor, SegmentConfigV2::default()).unwrap()
        };
        let epochs = ProducerEpochJournal::open(dir.path().join(journal_name)).unwrap();
        let broker = Arc::new(LocalBroker::new(segment, epochs, range.clone(), 7).unwrap());
        assert_eq!(broker.segment_format(), SegmentFormat::V2);
        (broker, range)
    }

    fn produce(
        range: RangeIdentity,
        producer_id: Uuid,
        epoch: u64,
        sequence: u64,
        request_id: u64,
    ) -> WireFrame {
        WireFrame {
            request_id,
            stream_id: 1,
            message: Message::ProduceRequest(ProduceRequest {
                range,
                fencing_epoch: 7,
                producer_id,
                producer_epoch: epoch,
                first_sequence: sequence,
                durability: WireDurability::LocalFsync,
                records: vec![ProduceRecord {
                    timestamp_millis: 42,
                    key: b"key".to_vec(),
                    value: b"value".to_vec(),
                }],
            }),
        }
    }

    #[test]
    fn durable_ack_fetch_and_epoch_fencing() {
        let (_dir, broker, range) = fixture();
        let producer = Uuid::from_u128(12);
        let first = broker.handle(Role::Producer, produce(range.clone(), producer, 1, 0, 1));
        let Message::ProduceResponse(first) = first.message else {
            panic!("expected ack")
        };
        assert_eq!(first.committed_next_offset, 1);
        let duplicate = broker.handle(Role::Producer, produce(range.clone(), producer, 1, 0, 2));
        let Message::ProduceResponse(duplicate) = duplicate.message else {
            panic!("expected duplicate ack")
        };
        assert!(duplicate.outcomes[0].duplicate);

        let newer = broker.handle(Role::Producer, produce(range.clone(), producer, 2, 0, 3));
        assert!(matches!(newer.message, Message::ProduceResponse(_)));
        let gap = broker.handle(Role::Producer, produce(range.clone(), producer, 2, 2, 4));
        assert!(matches!(
            gap.message,
            Message::Error(ErrorResponse {
                code: ErrorCode::SequenceConflict,
                ..
            })
        ));
        let stale = broker.handle(Role::Producer, produce(range.clone(), producer, 1, 1, 5));
        assert!(matches!(
            stale.message,
            Message::Error(ErrorResponse {
                code: ErrorCode::Fenced,
                ..
            })
        ));

        let fetched = broker.handle(
            Role::Consumer,
            WireFrame {
                request_id: 6,
                stream_id: 1,
                message: Message::FetchRequest(FetchRequest {
                    range,
                    fencing_epoch: 7,
                    start_offset: 0,
                    max_bytes: 4096,
                    max_records: 10,
                }),
            },
        );
        let Message::FetchResponse(fetched) = fetched.message else {
            panic!("expected fetch response")
        };
        assert_eq!(fetched.records.len(), 2);
        assert_eq!(fetched.committed_high_watermark, 2);
    }

    #[test]
    fn metadata_epoch_bump_fences_prior_leaseholder() {
        let dir = tempfile::tempdir().unwrap();
        let range_id = Uuid::from_u128(42);
        let range = RangeIdentity {
            topic: "native".to_owned(),
            topic_epoch: 1,
            range_id,
            range_generation: 0,
        };
        let descriptor = SegmentDescriptor {
            segment_id: Uuid::from_u128(7),
            topic: range.topic.clone(),
            topic_epoch: range.topic_epoch,
            lineage: RangeLineage {
                range_id,
                generation: 0,
                key_range: KeyRange::full(),
                parents: Vec::new(),
            },
            base_offset: 0,
        };
        let segment = ActiveSegment::create(
            dir.path().join("native.active"),
            descriptor,
            SegmentConfig::default(),
        )
        .unwrap();
        let epochs = ProducerEpochJournal::open(dir.path().join("native.epochs")).unwrap();
        let meta_epoch = MetaFencingEpoch::new(1);
        let broker = LocalBroker::with_meta_fencing_epoch(
            segment,
            epochs,
            range.clone(),
            1,
            meta_epoch.clone(),
        )
        .unwrap();

        let producer = Uuid::from_u128(12);
        let ok = broker.handle(
            Role::Producer,
            produce_at(range.clone(), 1, producer, 1, 0, 1),
        );
        assert!(matches!(ok.message, Message::ProduceResponse(_)));

        // Release keeps the epoch number but clears lease liveness.
        meta_epoch.clear_lease(1);
        let released = broker.handle(
            Role::Producer,
            produce_at(range.clone(), 1, producer, 1, 1, 2),
        );
        assert!(matches!(
            released.message,
            Message::Error(ErrorResponse {
                code: ErrorCode::Fenced,
                ..
            })
        ));

        // Re-grant at a newer epoch, then steal again via set(3).
        meta_epoch.set(2);
        let still_old = broker.handle(Role::Producer, produce_at(range, 1, producer, 1, 2, 3));
        assert!(matches!(
            still_old.message,
            Message::Error(ErrorResponse {
                code: ErrorCode::Fenced,
                ..
            })
        ));
    }

    fn produce_at(
        range: RangeIdentity,
        fencing_epoch: u64,
        producer_id: Uuid,
        epoch: u64,
        sequence: u64,
        request_id: u64,
    ) -> WireFrame {
        WireFrame {
            request_id,
            stream_id: 1,
            message: Message::ProduceRequest(ProduceRequest {
                range,
                fencing_epoch,
                producer_id,
                producer_epoch: epoch,
                first_sequence: sequence,
                durability: WireDurability::LocalFsync,
                records: vec![ProduceRecord {
                    timestamp_millis: 42,
                    key: b"key".to_vec(),
                    value: b"value".to_vec(),
                }],
            }),
        }
    }

    #[test]
    fn fetch_returns_the_first_record_even_when_the_byte_budget_excludes_it() {
        let (_dir, broker, range) = fixture();
        let producer = Uuid::from_u128(40);
        let ack = broker.handle(Role::Producer, produce(range.clone(), producer, 1, 0, 1));
        assert!(matches!(ack.message, Message::ProduceResponse(_)));
        let fetched = broker.handle(
            Role::Consumer,
            WireFrame {
                request_id: 2,
                stream_id: 1,
                message: Message::FetchRequest(FetchRequest {
                    range,
                    fencing_epoch: 7,
                    start_offset: 0,
                    max_bytes: 1,
                    max_records: 10,
                }),
            },
        );
        let Message::FetchResponse(fetched) = fetched.message else {
            panic!("expected fetch response")
        };
        assert_eq!(fetched.records.len(), 1);
        assert_eq!(fetched.next_offset, 1);
        assert_eq!(fetched.committed_high_watermark, 1);
    }

    #[test]
    fn v2_mode_broker_persists_real_producer_epochs_and_fences_stale_sessions() {
        let dir = tempfile::tempdir().unwrap();
        let producer = Uuid::from_u128(53);
        {
            let (broker, range) = fixture_v2(&dir, "native-v2.epochs");
            let first = broker.handle(Role::Producer, produce(range.clone(), producer, 1, 0, 1));
            let Message::ProduceResponse(first) = first.message else {
                panic!("expected ack for the epoch-1 produce")
            };
            assert_eq!(first.committed_next_offset, 1);

            // An epoch bump restarts the per-(producer, epoch) sequence at 0.
            let bumped = broker.handle(Role::Producer, produce(range.clone(), producer, 2, 0, 2));
            let Message::ProduceResponse(bumped) = bumped.message else {
                panic!("expected ack for the epoch-2 produce")
            };
            assert_eq!(bumped.committed_next_offset, 2);

            let fetched = broker.handle(
                Role::Consumer,
                WireFrame {
                    request_id: 3,
                    stream_id: 1,
                    message: Message::FetchRequest(FetchRequest {
                        range: range.clone(),
                        fencing_epoch: 7,
                        start_offset: 0,
                        max_bytes: 4096,
                        max_records: 10,
                    }),
                },
            );
            let Message::FetchResponse(fetched) = fetched.message else {
                panic!("expected fetch response")
            };
            assert_eq!(fetched.records.len(), 2);

            // The durable journal has seen epoch 2, so the older session is
            // fenced before its records ever reach the segment.
            let stale = broker.handle(Role::Producer, produce(range.clone(), producer, 1, 1, 4));
            assert!(matches!(
                stale.message,
                Message::Error(ErrorResponse {
                    code: ErrorCode::Fenced,
                    ..
                })
            ));
        }

        // Reopen the segment directly: v2 frames must carry the producer's
        // real id and epoch instead of a derived storage id with epoch 0.
        let mut recovered = ActiveSegment::recover(dir.path().join("native-v2.active")).unwrap();
        let batch = recovered.fetch(0, usize::MAX, 16).unwrap();
        let stored: Vec<(Uuid, u64, u64)> = batch
            .records
            .iter()
            .map(|entry| {
                (
                    entry.record.producer_id,
                    entry.record.producer_epoch,
                    entry.record.sequence,
                )
            })
            .collect();
        assert_eq!(stored, vec![(producer, 1, 0), (producer, 2, 0)]);
    }

    #[test]
    fn v2_mode_segment_fences_stale_epochs_the_journal_never_recorded() {
        let dir = tempfile::tempdir().unwrap();
        let producer = Uuid::from_u128(54);
        {
            let (broker, range) = fixture_v2(&dir, "first.epochs");
            let newest = broker.handle(Role::Producer, produce(range, producer, 3, 0, 1));
            assert!(matches!(newest.message, Message::ProduceResponse(_)));
        }

        // A fresh journal has no memory of epoch 3, so only the recovered
        // segment's own fencing (LogError::ProducerFenced) can reject the
        // stale session; the broker must surface it as Fenced.
        let (broker, range) = fixture_v2(&dir, "second.epochs");
        let stale = broker.handle(Role::Producer, produce(range, producer, 2, 0, 1));
        assert!(matches!(
            stale.message,
            Message::Error(ErrorResponse {
                code: ErrorCode::Fenced,
                ..
            })
        ));
    }

    #[test]
    fn native_server_rejects_a_config_whose_format_disagrees_with_the_broker() {
        let dir = tempfile::tempdir().unwrap();
        let (broker, _range) = fixture_v2(&dir, "native-v2.epochs");
        let identity = generate_simple_self_signed(vec!["localhost".to_owned()]).unwrap();
        let mut client_roots = rustls::RootCertStore::empty();
        client_roots.add(identity.cert.der().clone()).unwrap();
        let result = NativeServer::new(
            broker,
            ServerTlsMaterial {
                certificate_chain: vec![identity.cert.der().clone()],
                private_key: private_key(&identity),
                client_roots,
            },
            Arc::new(TestAuthorizer {
                leaf_der: identity.cert.der().as_ref().to_vec(),
                principal_id: Uuid::from_u128(55),
            }),
            // Default config declares V1, but the broker writes V2 frames.
            ServerConfig::default(),
        );
        let Err(BrokerError::InvalidConfig(message)) = result else {
            panic!("expected the format mismatch to be rejected")
        };
        assert!(message.contains("segment format"));
    }

    #[test]
    fn producer_epoch_survives_clean_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("epochs");
        let producer = Uuid::from_u128(21);
        {
            let mut journal = ProducerEpochJournal::open(&path).unwrap();
            journal.accept(producer, 9).unwrap();
        }
        let mut reopened = ProducerEpochJournal::open(&path).unwrap();
        assert_eq!(reopened.current(producer), Some(9));
        assert!(matches!(
            reopened.accept(producer, 8),
            Err(BrokerError::ProducerFenced { .. })
        ));
    }

    /// A split group keeps an earlier pass's admission only while the
    /// journal stands where that pass left it (review of #780): once
    /// anything moves the producer further, the member is judged afresh, so no
    /// fence is skipped. A refused write of another producer's epoch moves
    /// nobody (#727).
    #[test]
    fn an_earlier_admission_stands_only_while_the_journal_has_not_moved() {
        let dir = tempfile::tempdir().unwrap();
        let mut journal = ProducerEpochJournal::open(dir.path().join("epochs")).unwrap();
        let producer = Uuid::from_u128(21);
        journal.accept(producer, 1).unwrap();
        journal.accept(producer, 2).unwrap();
        assert!(
            journal.still_admits(producer, 1, 2),
            "left at 2 and still there"
        );
        assert!(journal.still_admits(producer, 2, 2));
        assert!(
            !journal.still_admits(producer, 3, 2),
            "an epoch the pass never reached is not admitted by it"
        );
        assert!(
            !journal.still_admits(Uuid::from_u128(22), 1, 1),
            "a producer the journal never saw"
        );
        journal.accept(producer, 3).unwrap();
        assert!(
            !journal.still_admits(producer, 1, 2),
            "the journal moved past where the pass left it"
        );
        journal.refused = Some(refused_write());
        assert!(
            journal.still_admits(producer, 2, 3),
            "the disk refused somebody else, and this producer is where it was"
        );
    }

    fn refused_write() -> RefusedWrite {
        let full = std::io::Error::new(std::io::ErrorKind::StorageFull, "no space left");
        RefusedWrite::new(Instant::now(), &full)
    }

    /// While the disk refuses, the log says so again every few minutes, not
    /// with every producer that asks (#727).
    #[test]
    fn a_disk_that_stays_full_is_reported_again_now_and_then() {
        let mut refused = refused_write();
        let start = refused.since;
        let said: Vec<u64> = (0..1_000)
            .filter(|second| refused.reminder_due(start + Duration::from_secs(*second)))
            .collect();
        assert_eq!(said, [300, 600, 900]);
    }

    /// A journal written again keeps the epochs a producer held before its
    /// current one: a follower asks its log about each of them, and a journal
    /// cut down to the newest would let a stale session's record in (#727).
    #[test]
    fn a_journal_written_again_keeps_every_older_epoch() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("epochs");
        let (first, second) = (Uuid::from_u128(31), Uuid::from_u128(32));
        let mut journal = ProducerEpochJournal::open(&path).unwrap();
        for epoch in [1, 400, 9_000] {
            journal.accept(first, epoch).unwrap();
        }
        journal.accept(second, 5).unwrap();
        journal.refused = Some(refused_write());
        journal.set_whole(false);
        journal.accept(second, 700).unwrap();
        assert!(journal.whole && journal.refused.is_none());
        journal.accept(first, 10_000).unwrap();

        let reopened = ProducerEpochJournal::open(&path).unwrap();
        for held in [&journal, &reopened] {
            let older: Vec<_> = held.newer_than(first, 0).collect();
            assert_eq!(older, [1, 400, 9_000, 10_000]);
            let older: Vec<_> = held.newer_than(second, 0).collect();
            assert_eq!(older, [5, 700]);
        }
    }

    /// A role change opens the journal again while a call may still hold the
    /// previous one (#727): its late retry must not put an older journal in
    /// the newer one's place.
    #[test]
    fn a_retry_through_a_journal_opened_again_since_does_not_replace_the_newer() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("epochs");
        let (first, second) = (Uuid::from_u128(21), Uuid::from_u128(22));
        let mut before = ProducerEpochJournal::open(&path).unwrap();
        before.accept(first, 1).unwrap();
        before.refused = Some(refused_write());
        before.set_whole(false);

        let mut after = ProducerEpochJournal::open(&path).unwrap();
        after.accept(first, 2).unwrap();
        assert!(matches!(
            before.accept(second, 1),
            Err(BrokerError::Io { .. })
        ));
        after.accept(second, 5).unwrap();
        drop(after);
        let reopened = ProducerEpochJournal::open(&path).unwrap();
        assert_eq!(reopened.current(first), Some(2));
        assert_eq!(reopened.current(second), Some(5));
    }

    /// Opens of one path that overlap wait for the write under way and for
    /// each other (#727). Before, the third open waited only for the second,
    /// which was itself still waiting, and read the file without the epoch
    /// the first was just taking.
    #[test]
    fn overlapping_opens_wait_for_a_write_and_for_each_other() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("epochs");
        let (first, second) = (Uuid::from_u128(41), Uuid::from_u128(42));
        let newest = || Arc::clone(&OPEN_EPOCH_JOURNALS.lock().unwrap()[&path]);
        let mut writer = ProducerEpochJournal::open(&path).unwrap();
        writer.accept(first, 1).unwrap();
        let handle = newest();
        // As `accept` holds it for the length of its write.
        let writing = handle.taken_over.lock().unwrap();
        let (done, opened) = std::sync::mpsc::channel();
        let (waited, mut journals) = std::thread::scope(|scope| {
            for _ in 0..2 {
                let (before, done, path) = (newest(), done.clone(), &path);
                scope.spawn(move || drop(done.send(ProducerEpochJournal::open(path).unwrap())));
                while Arc::ptr_eq(&before, &newest()) {
                    std::thread::yield_now();
                }
            }
            let early = opened.recv_timeout(Duration::from_millis(500)).ok();
            let waited = early.is_none();
            writer.append(second, 5).unwrap();
            drop(writing);
            let mut journals = Vec::from_iter(early);
            while journals.len() < 2 {
                journals.push(opened.recv_timeout(Duration::from_secs(30)).unwrap());
            }
            (waited, journals)
        });
        let last = newest();
        journals.sort_by_key(|journal| Arc::ptr_eq(journal.handle.as_ref().unwrap(), &last));
        let [older, newer] = journals.as_mut_slice() else {
            panic!("two opens");
        };
        assert_eq!(newer.current(second), Some(5), "an accepted epoch is lost");
        assert!(waited, "an open did not wait for the write under way");
        assert!(matches!(
            older.accept(first, 2),
            Err(BrokerError::Io { .. })
        ));
        newer.accept(first, 3).unwrap();
        let reopened = ProducerEpochJournal::open(&path).unwrap();
        assert_eq!(reopened.current(first), Some(3));
        assert_eq!(reopened.current(second), Some(5));
    }

    /// An open that failed, and a holder that panicked, leave the next open
    /// neither blocked nor taking the file for whole (#727).
    #[test]
    fn an_open_that_failed_or_a_panic_does_not_block_or_mislead_the_next() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("epochs");
        let producer = Uuid::from_u128(43);
        let newest = || Arc::clone(&OPEN_EPOCH_JOURNALS.lock().unwrap()[&path]);
        let mut journal = ProducerEpochJournal::open(&path).unwrap();
        journal.accept(producer, 1).unwrap();
        let good = std::fs::read(&path).unwrap();
        std::fs::write(&path, vec![0xFF; good.len()]).unwrap();
        assert!(ProducerEpochJournal::open(&path).is_err());
        let failed = newest();
        assert!(!failed.whole.load(Ordering::SeqCst));
        assert!(failed.taken_over.try_lock().is_ok());

        std::fs::write(&path, &good).unwrap();
        let journal = ProducerEpochJournal::open(&path).unwrap();
        assert_eq!(journal.current(producer), Some(1));
        let panicked = newest();
        assert!(panicked.whole.load(Ordering::SeqCst));
        std::thread::scope(|scope| {
            let holder = scope.spawn(|| {
                let _writing = panicked.taken_over.lock().unwrap();
                panic!("in the middle of a write");
            });
            assert!(holder.join().is_err());
        });
        // The file cannot be written anew now, so an open that tries it shows.
        let scratch = dir.path().join("epochs.rewrite");
        std::fs::create_dir(&scratch).unwrap();
        let journal = ProducerEpochJournal::open(&path).unwrap();
        assert_eq!(journal.current(producer), Some(1));
        assert!(!journal.whole, "it did not try to write the file anew");
    }

    /// The real-file form of #727: four bytes of an unfinished entry after a
    /// whole one. The journal used to refuse to open; it now cuts them off,
    /// keeps the whole entry, and appends after it.
    #[test]
    fn producer_epoch_journal_drops_a_partial_tail() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("epochs");
        let producer = Uuid::from_u128(21);
        {
            let mut journal = ProducerEpochJournal::open(&path).unwrap();
            journal.accept(producer, 9).unwrap();
        }
        let whole_len = std::fs::metadata(&path).unwrap().len();
        OpenOptions::new()
            .append(true)
            .open(&path)
            .unwrap()
            .write_all(b"torn")
            .unwrap();
        let mut reopened = ProducerEpochJournal::open(&path)
            .unwrap_or_else(|error| panic!("a 4-byte partial entry refused the open: {error}"));
        assert_eq!(reopened.dropped_torn_bytes(), 4);
        assert_eq!(reopened.current(producer), Some(9));
        assert_eq!(
            std::fs::metadata(&path).unwrap().len(),
            whole_len,
            "the partial entry must leave the file, not only memory"
        );
        reopened.accept(producer, 10).unwrap();
        drop(reopened);
        let again = ProducerEpochJournal::open(&path).unwrap();
        assert_eq!(again.dropped_torn_bytes(), 0);
        assert_eq!(again.current(producer), Some(10));
    }

    const SIM_EPOCHS: &str = "/node/epochs";

    /// A simulated disk, rebooted, whose journal holds exactly `bytes`.
    fn sim_journal(bytes: &[u8]) -> (vtop_log::sim::SimStorage, Env) {
        let sim = vtop_log::sim::SimStorage::new();
        let mut files = std::collections::BTreeMap::new();
        files.insert(PathBuf::from(SIM_EPOCHS), bytes.to_vec());
        let dirs = [PathBuf::from("/"), PathBuf::from("/node")]
            .into_iter()
            .collect();
        sim.restore(&vtop_log::sim::SimDiskState { files, dirs });
        let env = sim.env(0x0727);
        (sim, env)
    }

    fn durable_journal(sim: &vtop_log::sim::SimStorage) -> Vec<u8> {
        sim.snapshot().files[Path::new(SIM_EPOCHS)].clone()
    }

    fn encoded_epoch_entry(producer: Uuid, epoch: u64) -> Vec<u8> {
        let mut entry = producer.as_bytes().to_vec();
        entry.extend_from_slice(&epoch.to_be_bytes());
        entry.extend_from_slice(epoch_checksum(producer, epoch).as_bytes());
        entry
    }

    fn journal_bytes(entries: &[(Uuid, u64)]) -> Vec<u8> {
        let mut bytes = epoch_journal_header().to_vec();
        for (producer, epoch) in entries {
            bytes.extend_from_slice(&encoded_epoch_entry(*producer, *epoch));
        }
        bytes
    }

    /// #727. Fault #10 of the 7-day soak filled data-1's disk for 300 s while
    /// an `accept` was writing, and every restart after it refused "journal
    /// has a torn epoch entry at byte 4042": the node stayed down for 6.5
    /// days. A fragment shorter than one entry is what a failed `accept`
    /// leaves, and that `accept` admitted nothing, so the open cuts it off,
    /// durably (file data, then the directory), and the journal takes new
    /// epochs after it. Every length a fragment can have is tried, as the
    /// prefix of the entry that was being written.
    #[test]
    fn a_partial_last_entry_of_any_length_is_cut_off_and_new_epochs_follow() {
        use vtop_log::sim::TraceKind;
        let producer = Uuid::from_u128(21);
        let in_flight = Uuid::from_u128(22);
        let whole = journal_bytes(&[(producer, 9)]);
        let next = encoded_epoch_entry(in_flight, 4);
        for torn in 1..EPOCH_ENTRY_BYTES as usize {
            let mut bytes = whole.clone();
            bytes.extend_from_slice(&next[..torn]);
            let (sim, env) = sim_journal(&bytes);
            let mut journal =
                ProducerEpochJournal::open_in(&env, SIM_EPOCHS).unwrap_or_else(|error| {
                    panic!("a {torn}-byte partial entry refused the open: {error}")
                });
            assert_eq!(journal.dropped_torn_bytes(), torn as u64);
            assert_eq!(journal.current(producer), Some(9));
            assert_eq!(
                journal.current(in_flight),
                None,
                "a {torn}-byte fragment of an entry was read as an admitted epoch"
            );
            assert_eq!(
                durable_journal(&sim),
                whole,
                "the cut of a {torn}-byte fragment is not durable"
            );
            let trace = sim.trace();
            let cut = trace
                .iter()
                .position(|entry| entry.kind == TraceKind::HandleSetLen)
                .unwrap_or_else(|| panic!("no truncation for a {torn}-byte fragment"));
            assert!(
                trace[cut..]
                    .iter()
                    .any(|entry| entry.kind == TraceKind::HandleSyncData)
                    && trace[cut..]
                        .iter()
                        .any(|entry| entry.kind == TraceKind::SyncDir
                            && entry.path == Path::new("/node")),
                "the cut of a {torn}-byte fragment was not followed by a file sync and a \
                 directory sync: {trace:?}"
            );
            journal.accept(in_flight, 4).unwrap();
            journal.accept(producer, 10).unwrap();
            drop(journal);
            sim.crash();
            sim.reboot();
            let mut reopened = ProducerEpochJournal::open_in(&env, SIM_EPOCHS).unwrap();
            assert_eq!(reopened.dropped_torn_bytes(), 0);
            assert_eq!(reopened.current(in_flight), Some(4));
            assert_eq!(reopened.current(producer), Some(10));
            assert!(matches!(
                reopened.accept(producer, 9),
                Err(BrokerError::ProducerFenced { .. })
            ));
        }
    }

    /// The same reasoning for the header: it is fsynced before the first
    /// open returns, so a file holding only its first bytes never held an
    /// epoch. The open writes it again and starts empty.
    #[test]
    fn a_partial_header_is_written_again_and_the_journal_starts_empty() {
        let header = epoch_journal_header();
        let producer = Uuid::from_u128(21);
        for found in 1..EPOCH_HEADER_BYTES as usize {
            let (sim, env) = sim_journal(&header[..found]);
            let mut journal =
                ProducerEpochJournal::open_in(&env, SIM_EPOCHS).unwrap_or_else(|error| {
                    panic!("a {found}-byte partial header refused the open: {error}")
                });
            assert_eq!(journal.dropped_torn_bytes(), found as u64);
            assert!(journal.producers().is_empty());
            assert_eq!(durable_journal(&sim), header.to_vec());
            journal.accept(producer, 1).unwrap();
            drop(journal);
            let reopened = ProducerEpochJournal::open_in(&env, SIM_EPOCHS).unwrap();
            assert_eq!(reopened.current(producer), Some(1));
        }
    }

    /// What no crash of this code produces is still refused, and a refused
    /// journal is left exactly as found: a whole entry whose checksum does
    /// not match, an entry that does not advance its producer, a bad magic
    /// or version, and a short file that is not the start of a header. A
    /// partial entry after the damage does not hide it: before #727 the open
    /// blamed the fragment ("torn epoch entry") and never looked at the
    /// damaged entry; it now validates every whole entry first.
    #[test]
    fn real_corruption_is_still_refused_and_left_as_found() {
        let producer = Uuid::from_u128(21);
        let fragment = &encoded_epoch_entry(producer, 11)[..17];
        let mut bad_checksum = journal_bytes(&[(producer, 9), (producer, 10)]);
        let last = bad_checksum.len() - 1;
        bad_checksum[last] ^= 0x01;
        let not_advancing = journal_bytes(&[(producer, 9), (producer, 9)]);
        let mut bad_magic = journal_bytes(&[(producer, 9)]);
        bad_magic[0] = b'X';
        let mut bad_version = journal_bytes(&[(producer, 9)]);
        bad_version[9] = 2;
        let cases: [(&str, Vec<u8>, &str); 5] = [
            (
                "a checksum mismatch",
                bad_checksum,
                "entry 1 checksum mismatch",
            ),
            (
                "a repeated epoch",
                not_advancing,
                "entry 1 does not advance",
            ),
            ("a bad magic", bad_magic, "magic mismatch"),
            (
                "a bad version",
                bad_version,
                "unsupported journal version 2",
            ),
            (
                "a short foreign file",
                b"VTOPX".to_vec(),
                "truncated journal header",
            ),
        ];
        for (name, damaged, expected) in cases {
            let with_fragment = {
                let mut bytes = damaged.clone();
                if bytes.len() as u64 >= EPOCH_HEADER_BYTES {
                    bytes.extend_from_slice(fragment);
                }
                bytes
            };
            for bytes in [damaged, with_fragment] {
                let (sim, env) = sim_journal(&bytes);
                let error = match ProducerEpochJournal::open_in(&env, SIM_EPOCHS) {
                    Ok(_) => panic!("{name} ({} bytes) was accepted", bytes.len()),
                    Err(error) => error,
                };
                assert!(
                    matches!(&error, BrokerError::EpochJournalCorrupt(message)
                        if message.contains(expected)),
                    "{name} ({} bytes): expected a refusal naming {expected:?}, got {error}",
                    bytes.len()
                );
                assert_eq!(
                    durable_journal(&sim),
                    bytes,
                    "{name}: a refused journal was changed"
                );
            }
        }
    }

    /// A journal over the size cap is refused before anything is read or
    /// cut: `accept` checks the cap for a whole entry before writing, so no
    /// fragment can take a journal it wrote over it.
    #[test]
    fn a_journal_over_the_size_cap_is_refused_untouched() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("epochs");
        drop(ProducerEpochJournal::open(&path).unwrap());
        let oversized = MAX_EPOCH_JOURNAL_BYTES + 17;
        OpenOptions::new()
            .write(true)
            .open(&path)
            .unwrap()
            .set_len(oversized)
            .unwrap();
        let error = match ProducerEpochJournal::open(&path) {
            Ok(_) => panic!("a journal over the size cap was accepted"),
            Err(error) => error,
        };
        assert!(
            matches!(&error, BrokerError::EpochJournalCorrupt(message)
                if message.contains("maximum is")),
            "{error}"
        );
        assert_eq!(std::fs::metadata(&path).unwrap().len(), oversized);
    }

    /// A crash in the middle of `accept`'s write, at every byte it can be
    /// cut at, under the storage simulator: the writer appends nothing more and
    /// reports the failure (so nothing was admitted), and after the reboot
    /// the journal reopens holding exactly the epochs accepted before, and
    /// admits the interrupted epoch afresh.
    #[test]
    fn a_crash_in_the_middle_of_accept_leaves_a_journal_that_reopens() {
        use vtop_log::sim::{FaultPlan, SimStorage, TraceKind};
        let producer = Uuid::from_u128(21);
        let in_flight = Uuid::from_u128(22);
        let workload = |env: &Env| {
            let mut journal = ProducerEpochJournal::open_in(env, SIM_EPOCHS).unwrap();
            journal.accept(producer, 9).unwrap();
            journal
        };
        let clean = SimStorage::new();
        clean.create_dir_all(Path::new("/node"));
        let mut journal = workload(&clean.env(0x0727));
        journal.accept(in_flight, 4).unwrap();
        let write = clean
            .trace()
            .into_iter()
            .rfind(|entry| entry.kind == TraceKind::HandleWrite)
            .expect("the clean run wrote the in-flight entry");
        assert_eq!(write.len, EPOCH_ENTRY_BYTES);
        for byte_cut in 1..EPOCH_ENTRY_BYTES as usize {
            let sim = SimStorage::new();
            sim.create_dir_all(Path::new("/node"));
            let env = sim.env(0x0727);
            let mut journal = workload(&env);
            sim.set_fault(FaultPlan::CrashDuringWrite {
                op: write.index,
                byte_cut,
            });
            assert!(
                journal.accept(in_flight, 4).is_err(),
                "an accept cut at byte {byte_cut} reported success"
            );
            assert!(
                sim.has_crashed(),
                "the fault at byte {byte_cut} did not fire"
            );
            assert!(
                journal.refused.is_some(),
                "a failed accept left the writer able to append after its fragment"
            );
            drop(journal);
            sim.reboot();
            let mut reopened = ProducerEpochJournal::open_in(&env, SIM_EPOCHS).unwrap_or_else(
                |error| panic!("a crash at byte {byte_cut} of accept left a journal that refuses to open: {error}"),
            );
            assert_eq!(reopened.dropped_torn_bytes(), byte_cut as u64);
            assert_eq!(reopened.current(producer), Some(9));
            assert_eq!(reopened.current(in_flight), None);
            reopened.accept(in_flight, 4).unwrap();
            drop(reopened);
            let again = ProducerEpochJournal::open_in(&env, SIM_EPOCHS).unwrap();
            assert_eq!(again.current(in_flight), Some(4));
        }
    }

    /// The WARN names the file, the byte count, where the fragment began,
    /// what the node did and what to do (#727).
    #[test]
    fn the_torn_entry_warning_says_what_happened_what_was_done_and_what_to_do() {
        let message = torn_entry_warning(Path::new("/data/epochs"), 4042, 30, 72);
        for part in [
            "/data/epochs",
            "30 bytes at byte 4042",
            "a crash or a full disk",
            "never acknowledged",
            "kept the 72 whole entries",
            "starting normally",
            "free space",
        ] {
            assert!(message.contains(part), "missing {part:?}: {message}");
        }
        let header = torn_header_warning(Path::new("/data/epochs"), 8);
        assert!(header.contains("8 of its 10 header bytes"), "{header}");
    }

    #[tokio::test]
    async fn mtls_session_acks_durable_produce_and_fetches_committed_data() {
        let (_dir, broker, range) = fixture();
        let cluster_id = Uuid::from_u128(30);
        let principal_id = Uuid::from_u128(32);
        let server_identity = generate_simple_self_signed(vec!["localhost".to_owned()]).unwrap();
        let client_identity = generate_simple_self_signed(vec!["vtop-client".to_owned()]).unwrap();

        let mut client_roots = rustls::RootCertStore::empty();
        client_roots
            .add(client_identity.cert.der().clone())
            .unwrap();
        let server = NativeServer::new(
            broker,
            ServerTlsMaterial {
                certificate_chain: vec![server_identity.cert.der().clone()],
                private_key: private_key(&server_identity),
                client_roots,
            },
            Arc::new(TestAuthorizer {
                leaf_der: client_identity.cert.der().as_ref().to_vec(),
                principal_id,
            }),
            ServerConfig {
                cluster_id,
                node_id: Uuid::from_u128(31),
                segment_format: SegmentFormat::V1,
                max_frame_bytes: 16 * 1024,
                max_records_per_frame: 32,
                window_bytes: 16 * 1024,
                max_sessions: 4,
                max_inflight_requests: 2,
                handshake_timeout: Duration::from_secs(2),
                idle_timeout: Duration::from_secs(2),
            },
        )
        .unwrap();
        let mut server_roots = rustls::RootCertStore::empty();
        server_roots
            .add(server_identity.cert.der().clone())
            .unwrap();
        let client_tls = rustls::ClientConfig::builder_with_provider(
            vtop_meta::transport::tls::crypto_provider(),
        )
        .with_protocol_versions(&[&rustls::version::TLS13])
        .unwrap()
        .with_root_certificates(server_roots)
        .with_client_auth_cert(
            vec![client_identity.cert.der().clone()],
            private_key(&client_identity),
        )
        .unwrap();
        let connector = TlsConnector::from(Arc::new(client_tls));

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (shutdown_tx, shutdown_rx) = oneshot::channel();
        let server_task = tokio::spawn(server.serve(listener, shutdown_rx));

        let limits = ProtocolLimits {
            max_frame_bytes: 16 * 1024,
            max_records: 32,
        };
        let (rejected, response) = open_and_hello(
            &connector,
            address,
            cluster_id,
            Uuid::from_u128(999),
            Role::Producer,
            limits,
        )
        .await;
        assert!(matches!(
            response.message,
            Message::Error(ErrorResponse {
                code: ErrorCode::Unauthorized,
                ..
            })
        ));
        drop(rejected);

        let mut producer = connect(
            &connector,
            address,
            cluster_id,
            principal_id,
            Role::Producer,
            limits,
        )
        .await;
        write_frame(
            &mut producer,
            &produce(range.clone(), Uuid::from_u128(999), 9, 0, 1),
            limits,
        )
        .await
        .unwrap();
        let rejected = read_frame(&mut producer, limits).await.unwrap().unwrap();
        assert!(matches!(
            rejected.message,
            Message::Error(ErrorResponse {
                code: ErrorCode::Unauthorized,
                ..
            })
        ));
        write_frame(
            &mut producer,
            &produce(range.clone(), principal_id, 1, 0, 2),
            limits,
        )
        .await
        .unwrap();
        let produced = read_frame(&mut producer, limits).await.unwrap().unwrap();
        let Message::ProduceResponse(produced) = produced.message else {
            panic!("expected produce response")
        };
        assert_eq!(produced.committed_next_offset, 1);
        drop(producer);

        let mut consumer = connect(
            &connector,
            address,
            cluster_id,
            principal_id,
            Role::Consumer,
            limits,
        )
        .await;
        write_frame(
            &mut consumer,
            &WireFrame {
                request_id: 1,
                stream_id: 1,
                message: Message::FetchRequest(FetchRequest {
                    range,
                    fencing_epoch: 7,
                    start_offset: 0,
                    max_bytes: 4096,
                    max_records: 10,
                }),
            },
            limits,
        )
        .await
        .unwrap();
        let fetched = read_frame(&mut consumer, limits).await.unwrap().unwrap();
        let Message::FetchResponse(fetched) = fetched.message else {
            panic!("expected fetch response")
        };
        assert_eq!(fetched.records.len(), 1);
        assert_eq!(fetched.committed_high_watermark, 1);
        drop(consumer);

        shutdown_tx.send(()).unwrap();
        server_task.await.unwrap().unwrap();
    }

    /// Refusals must be counted, not skipped.
    ///
    /// The accounting originally sat only on the path where the broker
    /// answered, so `requests_total{outcome="error"}` stayed flat exactly when
    /// the session layer was busy turning work away — an error-rate panel that
    /// reads healthiest under the conditions that should light it up.
    #[tokio::test]
    async fn session_layer_refusals_are_counted_and_never_credited_as_throughput() {
        let (_dir, broker, range) = fixture();
        let cluster_id = Uuid::from_u128(60);
        let principal_id = Uuid::from_u128(62);
        let server_identity = generate_simple_self_signed(vec!["localhost".to_owned()]).unwrap();
        let client_identity = generate_simple_self_signed(vec!["vtop-client".to_owned()]).unwrap();

        let mut client_roots = rustls::RootCertStore::empty();
        client_roots
            .add(client_identity.cert.der().clone())
            .unwrap();
        let server = NativeServer::new(
            broker,
            ServerTlsMaterial {
                certificate_chain: vec![server_identity.cert.der().clone()],
                private_key: private_key(&server_identity),
                client_roots,
            },
            Arc::new(TestAuthorizer {
                leaf_der: client_identity.cert.der().as_ref().to_vec(),
                principal_id,
            }),
            ServerConfig {
                cluster_id,
                node_id: Uuid::from_u128(61),
                segment_format: SegmentFormat::V1,
                max_frame_bytes: 16 * 1024,
                max_records_per_frame: 32,
                window_bytes: 16 * 1024,
                max_sessions: 4,
                max_inflight_requests: 2,
                handshake_timeout: Duration::from_secs(2),
                idle_timeout: Duration::from_secs(2),
            },
        )
        .unwrap();
        // Taken before `serve`, which consumes the server.
        let metrics = Arc::clone(server.metrics());

        let mut server_roots = rustls::RootCertStore::empty();
        server_roots
            .add(server_identity.cert.der().clone())
            .unwrap();
        let client_tls = rustls::ClientConfig::builder_with_provider(
            vtop_meta::transport::tls::crypto_provider(),
        )
        .with_protocol_versions(&[&rustls::version::TLS13])
        .unwrap()
        .with_root_certificates(server_roots)
        .with_client_auth_cert(
            vec![client_identity.cert.der().clone()],
            private_key(&client_identity),
        )
        .unwrap();
        let connector = TlsConnector::from(Arc::new(client_tls));

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (shutdown_tx, shutdown_rx) = oneshot::channel();
        let server_task = tokio::spawn(server.serve(listener, shutdown_rx));

        let limits = ProtocolLimits {
            max_frame_bytes: 16 * 1024,
            max_records: 32,
        };
        let mut producer = connect(
            &connector,
            address,
            cluster_id,
            principal_id,
            Role::Producer,
            limits,
        )
        .await;

        // Refused by the session layer before the broker ever sees it: the
        // producer id does not match the authenticated principal.
        write_frame(
            &mut producer,
            &produce(range.clone(), Uuid::from_u128(999), 9, 0, 1),
            limits,
        )
        .await
        .unwrap();
        let rejected = read_frame(&mut producer, limits).await.unwrap().unwrap();
        assert!(matches!(
            rejected.message,
            Message::Error(ErrorResponse {
                code: ErrorCode::Unauthorized,
                ..
            })
        ));

        write_frame(
            &mut producer,
            &produce(range.clone(), principal_id, 1, 0, 2),
            limits,
        )
        .await
        .unwrap();
        let produced = read_frame(&mut producer, limits).await.unwrap().unwrap();
        assert!(matches!(produced.message, Message::ProduceResponse(_)));
        drop(producer);

        shutdown_tx.send(()).unwrap();
        server_task.await.unwrap().unwrap();

        assert_eq!(
            metrics.requests_total(RequestKind::Produce, RequestOutcome::Error),
            1,
            "a session-layer refusal must be counted as a refused request"
        );
        assert_eq!(
            metrics.requests_total(RequestKind::Produce, RequestOutcome::Ok),
            1
        );
        // Both requests carried one record; only the accepted one is
        // throughput.
        assert_eq!(
            metrics.records_produced_total(),
            1,
            "a refused append must never be credited as accepted volume"
        );
    }

    #[tokio::test]
    async fn mtls_session_binds_cursor_member_id_to_the_authenticated_principal() {
        let (_dir, broker, _range) = fixture();
        let cluster_id = Uuid::from_u128(60);
        let principal_id = Uuid::from_u128(61);
        let server_identity = generate_simple_self_signed(vec!["localhost".to_owned()]).unwrap();
        let client_identity = generate_simple_self_signed(vec!["vtop-client".to_owned()]).unwrap();

        let mut client_roots = rustls::RootCertStore::empty();
        client_roots
            .add(client_identity.cert.der().clone())
            .unwrap();
        let server = NativeServer::new(
            broker,
            ServerTlsMaterial {
                certificate_chain: vec![server_identity.cert.der().clone()],
                private_key: private_key(&server_identity),
                client_roots,
            },
            Arc::new(TestAuthorizer {
                leaf_der: client_identity.cert.der().as_ref().to_vec(),
                principal_id,
            }),
            ServerConfig {
                cluster_id,
                node_id: Uuid::from_u128(62),
                segment_format: SegmentFormat::V1,
                max_frame_bytes: 16 * 1024,
                max_records_per_frame: 32,
                window_bytes: 16 * 1024,
                max_sessions: 4,
                max_inflight_requests: 2,
                handshake_timeout: Duration::from_secs(2),
                idle_timeout: Duration::from_secs(2),
            },
        )
        .unwrap();
        let mut server_roots = rustls::RootCertStore::empty();
        server_roots
            .add(server_identity.cert.der().clone())
            .unwrap();
        let client_tls = rustls::ClientConfig::builder_with_provider(
            vtop_meta::transport::tls::crypto_provider(),
        )
        .with_protocol_versions(&[&rustls::version::TLS13])
        .unwrap()
        .with_root_certificates(server_roots)
        .with_client_auth_cert(
            vec![client_identity.cert.der().clone()],
            private_key(&client_identity),
        )
        .unwrap();
        let connector = TlsConnector::from(Arc::new(client_tls));

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (shutdown_tx, shutdown_rx) = oneshot::channel();
        let server_task = tokio::spawn(server.serve(listener, shutdown_rx));

        let limits = ProtocolLimits {
            max_frame_bytes: 16 * 1024,
            max_records: 32,
        };
        let mut consumer = connect(
            &connector,
            address,
            cluster_id,
            principal_id,
            Role::Consumer,
            limits,
        )
        .await;
        let commit_as = |member_id: Uuid, request_id: u64| WireFrame {
            request_id,
            stream_id: 1,
            message: Message::CommitCursorRequest(CommitCursorRequest {
                operation_id: Uuid::from_u128(79),
                member_id,
                cursor: LineageCursor {
                    group_id: Uuid::from_u128(70),
                    topic_id: Uuid::from_u128(71),
                    topic_epoch: 1,
                    range_id: Uuid::from_u128(72),
                    range_generation: 0,
                    segment_id: Uuid::from_u128(73),
                    segment_generation: 0,
                    segment_root: [3; 32],
                    record_offset: 1,
                    record_index: 0,
                    lineage_transition_id: None,
                    checkpoint_generation: 0,
                },
                expected_checkpoint_generation: None,
            }),
        };

        // A member id that is not the authenticated principal is refused at
        // the session boundary, before the broker touches metadata.
        write_frame(&mut consumer, &commit_as(Uuid::from_u128(999), 1), limits)
            .await
            .unwrap();
        let rejected = read_frame(&mut consumer, limits).await.unwrap().unwrap();
        assert!(
            matches!(
                rejected.message,
                Message::Error(ErrorResponse {
                    code: ErrorCode::Unauthorized,
                    ..
                })
            ),
            "{:?}",
            rejected.message
        );

        // The principal's own member id passes the identity gate; this broker
        // has no checkpoint store, so the request reaches the handler and is
        // answered with InvalidRequest rather than Unauthorized.
        write_frame(&mut consumer, &commit_as(principal_id, 2), limits)
            .await
            .unwrap();
        let handled = read_frame(&mut consumer, limits).await.unwrap().unwrap();
        assert!(
            matches!(
                handled.message,
                Message::Error(ErrorResponse {
                    code: ErrorCode::InvalidRequest,
                    ..
                })
            ),
            "{:?}",
            handled.message
        );
        drop(consumer);

        shutdown_tx.send(()).unwrap();
        server_task.await.unwrap().unwrap();
    }

    fn private_key(identity: &CertifiedKey<rcgen::KeyPair>) -> PrivateKeyDer<'static> {
        PrivatePkcs8KeyDer::from(identity.signing_key.serialize_der()).into()
    }

    async fn connect(
        connector: &TlsConnector,
        address: SocketAddr,
        cluster_id: Uuid,
        principal_id: Uuid,
        role: Role,
        limits: ProtocolLimits,
    ) -> tokio_rustls::client::TlsStream<TcpStream> {
        let (stream, hello) =
            open_and_hello(connector, address, cluster_id, principal_id, role, limits).await;
        assert!(matches!(hello.message, Message::ServerHello(_)));
        stream
    }

    async fn open_and_hello(
        connector: &TlsConnector,
        address: SocketAddr,
        cluster_id: Uuid,
        principal_id: Uuid,
        role: Role,
        limits: ProtocolLimits,
    ) -> (tokio_rustls::client::TlsStream<TcpStream>, WireFrame) {
        let socket = TcpStream::connect(address).await.unwrap();
        let mut stream = connector
            .connect(ServerName::try_from("localhost").unwrap(), socket)
            .await
            .unwrap();
        write_frame(
            &mut stream,
            &WireFrame {
                request_id: 0,
                stream_id: 0,
                message: Message::ClientHello(ClientHello {
                    cluster_id,
                    principal_id,
                    role,
                    minimum_major: PROTOCOL_MAJOR,
                    maximum_major: PROTOCOL_MAJOR,
                    requested_max_frame_bytes: limits.max_frame_bytes,
                    requested_max_records: limits.max_records,
                    requested_max_inflight_requests: 1,
                    initial_window_bytes: u64::from(limits.max_frame_bytes),
                    session_nonce: [7; 32],
                }),
            },
            limits,
        )
        .await
        .unwrap();
        let hello = read_frame(&mut stream, limits).await.unwrap().unwrap();
        (stream, hello)
    }
    /// A plaintext native plane (#294) admits a session on the declared
    /// principal alone, and only when the authorizer accepts unverified
    /// principals in so many words; everything beneath the hello — producer
    /// fencing, fetch of committed data — behaves exactly as under TLS.
    #[tokio::test]
    async fn a_plaintext_native_plane_admits_only_principals_the_authorizer_accepts_unverified() {
        struct PlaintextLab {
            principal_id: Uuid,
        }
        impl SessionAuthorizer for PlaintextLab {
            fn authorize(&self, _: &[Vec<u8>], _: Uuid, _: Role) -> bool {
                unreachable!("a plaintext plane never has a certificate chain to ask about")
            }
            fn authorize_unverified(&self, principal_id: Uuid, role: Role) -> bool {
                principal_id == self.principal_id && matches!(role, Role::Producer | Role::Consumer)
            }
        }
        let (_dir, broker, range) = fixture();
        let cluster_id = Uuid::from_u128(30);
        let principal_id = Uuid::from_u128(32);
        let server = NativeServer::plaintext(
            broker,
            Arc::new(PlaintextLab { principal_id }),
            test_server_config(cluster_id),
        )
        .unwrap();
        assert!(!server.is_encrypted());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (shutdown_tx, shutdown_rx) = oneshot::channel();
        let server_task = tokio::spawn(server.serve(listener, shutdown_rx));
        let limits = ProtocolLimits {
            max_frame_bytes: 16 * 1024,
            max_records: 32,
        };

        let (rejected, response) = open_plaintext_and_hello(
            address,
            cluster_id,
            Uuid::from_u128(999),
            Role::Producer,
            limits,
        )
        .await;
        assert!(
            matches!(
                response.message,
                Message::Error(ErrorResponse {
                    code: ErrorCode::Unauthorized,
                    ..
                })
            ),
            "a principal the authorizer does not name is refused: {response:?}"
        );
        drop(rejected);

        let (mut producer, hello) =
            open_plaintext_and_hello(address, cluster_id, principal_id, Role::Producer, limits)
                .await;
        assert!(
            matches!(hello.message, Message::ServerHello(_)),
            "{hello:?}"
        );
        write_frame(
            &mut producer,
            &produce(range.clone(), principal_id, 1, 0, 2),
            limits,
        )
        .await
        .unwrap();
        let produced = read_frame(&mut producer, limits).await.unwrap().unwrap();
        let Message::ProduceResponse(produced) = produced.message else {
            panic!("expected produce response, got {produced:?}")
        };
        assert_eq!(produced.committed_next_offset, 1);
        drop(producer);

        let (mut consumer, hello) =
            open_plaintext_and_hello(address, cluster_id, principal_id, Role::Consumer, limits)
                .await;
        assert!(
            matches!(hello.message, Message::ServerHello(_)),
            "{hello:?}"
        );
        write_frame(
            &mut consumer,
            &WireFrame {
                request_id: 1,
                stream_id: 1,
                message: Message::FetchRequest(FetchRequest {
                    range,
                    fencing_epoch: 7,
                    start_offset: 0,
                    max_bytes: 4096,
                    max_records: 10,
                }),
            },
            limits,
        )
        .await
        .unwrap();
        let fetched = read_frame(&mut consumer, limits).await.unwrap().unwrap();
        let Message::FetchResponse(fetched) = fetched.message else {
            panic!("expected fetch response, got {fetched:?}")
        };
        assert_eq!(fetched.records.len(), 1);
        assert_eq!(fetched.committed_high_watermark, 1);
        drop(consumer);

        shutdown_tx.send(()).unwrap();
        server_task.await.unwrap().unwrap();
    }

    /// A failed session gives its place back: with room for one session, the
    /// next client is served, and the server stops in order.
    #[tokio::test]
    async fn a_failed_session_leaves_the_next_client_served() {
        struct FailsOnce(AtomicBool);
        impl SessionAuthorizer for FailsOnce {
            fn authorize(&self, _: &[Vec<u8>], _: Uuid, _: Role) -> bool {
                false
            }
            fn authorize_unverified(&self, _: Uuid, _: Role) -> bool {
                assert!(self.0.swap(true, Ordering::SeqCst), "the first session");
                true
            }
        }
        let (_dir, broker, _range) = fixture();
        let cluster_id = Uuid::from_u128(30);
        let principal_id = Uuid::from_u128(32);
        let server = NativeServer::plaintext(
            broker,
            Arc::new(FailsOnce(AtomicBool::new(false))),
            ServerConfig {
                max_sessions: 1,
                ..test_server_config(cluster_id)
            },
        )
        .unwrap();
        let metrics = Arc::clone(server.metrics());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (shutdown_tx, shutdown_rx) = oneshot::channel();
        let server_task = tokio::spawn(server.serve(listener, shutdown_rx));
        let limits = ProtocolLimits {
            max_frame_bytes: 16 * 1024,
            max_records: 32,
        };
        let open =
            || open_plaintext_and_hello(address, cluster_id, principal_id, Role::Producer, limits);

        // Its task fails too, because nobody answers its hello.
        let first = timeout(Duration::from_secs(10), tokio::spawn(open())).await;
        assert!(first.expect("the connection is closed").is_err());
        assert_eq!(metrics.sessions_failed_total(), 1);

        let (_second, answer) = timeout(Duration::from_secs(10), open())
            .await
            .expect("the next client is served");
        assert!(
            matches!(answer.message, Message::ServerHello(_)),
            "{answer:?}"
        );
        assert_eq!(metrics.sessions_failed_total(), 1);

        shutdown_tx.send(()).unwrap();
        server_task.await.unwrap().unwrap();
    }

    /// An authorizer written against a certificate chain admits NOTHING on
    /// a plaintext plane unless it opts in (#294): the default answer to
    /// an unverified principal is no, even for the principal it would
    /// have accepted under TLS.
    #[tokio::test]
    async fn a_certificate_authorizer_admits_nothing_over_plaintext_by_default() {
        let (_dir, broker, _range) = fixture();
        let cluster_id = Uuid::from_u128(30);
        let principal_id = Uuid::from_u128(32);
        let server = NativeServer::plaintext(
            broker,
            Arc::new(TestAuthorizer {
                leaf_der: Vec::new(),
                principal_id,
            }),
            test_server_config(cluster_id),
        )
        .unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (shutdown_tx, shutdown_rx) = oneshot::channel();
        let server_task = tokio::spawn(server.serve(listener, shutdown_rx));
        let limits = ProtocolLimits {
            max_frame_bytes: 16 * 1024,
            max_records: 32,
        };
        let (_stream, response) =
            open_plaintext_and_hello(address, cluster_id, principal_id, Role::Producer, limits)
                .await;
        match response.message {
            Message::Error(ErrorResponse {
                code: ErrorCode::Unauthorized,
                message,
                ..
            }) => assert!(
                message.contains("plaintext session") && !message.contains("certificate is not"),
                "the refusal must describe what was judged — a bare declaration, not a \
                 certificate: {message}"
            ),
            other => panic!(
                "the right principal, but nothing proves it and the authorizer never said that \
                 was acceptable: {other:?}"
            ),
        }
        shutdown_tx.send(()).unwrap();
        server_task.await.unwrap().unwrap();
    }

    /// A plaintext native plane refuses to bind off loopback unless the
    /// exposure is acknowledged by name (#294) — and the check is at bind,
    /// before any client could reach it.
    #[tokio::test]
    async fn a_plaintext_native_plane_refuses_to_bind_off_loopback_unless_told_so_by_name() {
        let (_dir, broker, _range) = fixture();
        let cluster_id = Uuid::from_u128(30);
        let principal_id = Uuid::from_u128(32);
        let authorizer = Arc::new(TestAuthorizer {
            leaf_der: Vec::new(),
            principal_id,
        });
        let listener = TcpListener::bind("0.0.0.0:0").await.unwrap();
        let (_shutdown_tx, shutdown_rx) = oneshot::channel();
        let refused = NativeServer::plaintext(
            Arc::clone(&broker),
            authorizer.clone(),
            test_server_config(cluster_id),
        )
        .unwrap()
        .serve(listener, shutdown_rx)
        .await;
        match refused {
            Err(BrokerError::InvalidConfig(reason)) => {
                assert!(reason.contains("plaintext native endpoint"), "{reason}");
                assert!(reason.contains("plaintext_on_any_interface"), "{reason}");
            }
            other => panic!("expected a bind-time refusal, got {other:?}"),
        }

        let listener = TcpListener::bind("0.0.0.0:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let (shutdown_tx, shutdown_rx) = oneshot::channel();
        let server = NativeServer::plaintext_on_any_interface(
            broker,
            authorizer,
            test_server_config(cluster_id),
        )
        .unwrap();
        let server_task = tokio::spawn(server.serve(listener, shutdown_rx));
        let limits = ProtocolLimits {
            max_frame_bytes: 16 * 1024,
            max_records: 32,
        };
        let (_stream, response) = open_plaintext_and_hello(
            SocketAddr::from(([127, 0, 0, 1], port)),
            cluster_id,
            principal_id,
            Role::Producer,
            limits,
        )
        .await;
        assert!(
            matches!(response.message, Message::Error(_)),
            "acknowledged exposure serves the socket; the certificate authorizer still refuses \
             the unverified principal: {response:?}"
        );
        shutdown_tx.send(()).unwrap();
        server_task.await.unwrap().unwrap();
    }

    fn test_server_config(cluster_id: Uuid) -> ServerConfig {
        ServerConfig {
            cluster_id,
            node_id: Uuid::from_u128(31),
            segment_format: SegmentFormat::V1,
            max_frame_bytes: 16 * 1024,
            max_records_per_frame: 32,
            window_bytes: 16 * 1024,
            max_sessions: 4,
            max_inflight_requests: 2,
            handshake_timeout: Duration::from_secs(2),
            idle_timeout: Duration::from_secs(2),
        }
    }

    /// Threat N5 (#730): sockets cannot hold more than `max_sessions` session
    /// slots. With the cap at two and two sessions open, the third socket is
    /// closed at accept without a frame and counted on
    /// `sessions_refused_at_capacity_total` (the node exports it as
    /// `vtop_broker_sessions_refused_total{reason="capacity"}`); a slot an
    /// open session gives back then serves the next client. The cap is taken
    /// at accept, before the TLS handshake, so a plaintext plane exercises
    /// the same path a TLS one does.
    #[tokio::test]
    async fn a_session_over_max_sessions_is_refused_counted_and_a_freed_slot_is_served() {
        use tokio::io::AsyncReadExt;
        struct Anyone;
        impl SessionAuthorizer for Anyone {
            fn authorize(&self, _: &[Vec<u8>], _: Uuid, _: Role) -> bool {
                true
            }
            fn authorize_unverified(&self, _: Uuid, _: Role) -> bool {
                true
            }
        }
        /// One hello on a new connection: the reply, or `None` when the
        /// socket was closed without one.
        async fn hello(
            address: SocketAddr,
            cluster_id: Uuid,
            limits: ProtocolLimits,
        ) -> Option<WireFrame> {
            let mut stream = TcpStream::connect(address).await.ok()?;
            write_frame(
                &mut stream,
                &WireFrame {
                    request_id: 0,
                    stream_id: 0,
                    message: Message::ClientHello(ClientHello {
                        cluster_id,
                        principal_id: Uuid::from_u128(32),
                        role: Role::Producer,
                        minimum_major: PROTOCOL_MAJOR,
                        maximum_major: PROTOCOL_MAJOR,
                        requested_max_frame_bytes: limits.max_frame_bytes,
                        requested_max_records: limits.max_records,
                        requested_max_inflight_requests: 1,
                        initial_window_bytes: u64::from(limits.max_frame_bytes),
                        session_nonce: [7; 32],
                    }),
                },
                limits,
            )
            .await
            .ok()?;
            read_frame(&mut stream, limits).await.ok()?
        }

        const CAP: usize = 2;
        let (_dir, broker, _range) = fixture();
        let cluster_id = Uuid::from_u128(30);
        let server = NativeServer::plaintext(
            broker,
            Arc::new(Anyone),
            ServerConfig {
                max_sessions: CAP,
                idle_timeout: Duration::from_secs(30),
                ..test_server_config(cluster_id)
            },
        )
        .unwrap();
        let metrics = Arc::clone(server.metrics());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (shutdown_tx, shutdown_rx) = oneshot::channel();
        let server_task = tokio::spawn(server.serve(listener, shutdown_rx));
        let limits = ProtocolLimits {
            max_frame_bytes: 16 * 1024,
            max_records: 32,
        };

        let mut held = Vec::new();
        for slot in 1..=CAP {
            let (stream, reply) = open_plaintext_and_hello(
                address,
                cluster_id,
                Uuid::from_u128(32),
                Role::Producer,
                limits,
            )
            .await;
            assert!(
                matches!(reply.message, Message::ServerHello(_)),
                "session {slot} of {CAP} is served: {reply:?}"
            );
            held.push(stream);
        }
        assert_eq!(
            metrics.sessions_refused_at_capacity_total(),
            0,
            "nothing is refused while the sessions fit under the cap"
        );

        // max_sessions + 1.
        let mut over = TcpStream::connect(address).await.unwrap();
        let mut reply = [0_u8; 8];
        match tokio::time::timeout(Duration::from_secs(5), over.read(&mut reply)).await {
            Ok(Ok(0)) => {}
            Ok(Err(error)) if error.kind() == std::io::ErrorKind::ConnectionReset => {}
            other => panic!(
                "session {} with max_sessions {CAP} must be closed at accept without a frame; \
                 got {other:?}",
                CAP + 1
            ),
        }
        assert_eq!(
            metrics.sessions_refused_at_capacity_total(),
            1,
            "the socket over the cap is counted once"
        );

        // A slot given back is a slot served. The server frees it when the
        // session's task ends on the closed socket, so wait for that, bounded.
        drop(held.pop());
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        let served = loop {
            match hello(address, cluster_id, limits).await {
                Some(frame) => break frame,
                None if tokio::time::Instant::now() < deadline => {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
                None => panic!(
                    "no session served within 5 s of one of {CAP} closing; refused at capacity \
                     {} times",
                    metrics.sessions_refused_at_capacity_total()
                ),
            }
        };
        assert!(
            matches!(served.message, Message::ServerHello(_)),
            "the freed slot serves the next client: {served:?}"
        );
        drop(held);
        shutdown_tx.send(()).unwrap();
        server_task.await.unwrap().unwrap();
    }

    /// #294 slice 6: a TLS client on a plaintext native plane is refused by
    /// name — counted as a refused handshake and closed before any frame is
    /// read — rather than failing as a bad magic that names neither side.
    #[tokio::test]
    async fn a_tls_hello_on_a_plaintext_native_plane_is_refused_before_any_frame_is_read() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        struct Nobody;
        impl SessionAuthorizer for Nobody {
            fn authorize(&self, _: &[Vec<u8>], _: Uuid, _: Role) -> bool {
                unreachable!("refused before a hello")
            }
            fn authorize_unverified(&self, _: Uuid, _: Role) -> bool {
                unreachable!("refused before a hello")
            }
        }
        let (_dir, broker, _range) = fixture();
        let server = NativeServer::plaintext(
            broker,
            Arc::new(Nobody),
            test_server_config(Uuid::from_u128(30)),
        )
        .unwrap();
        let metrics = Arc::clone(server.metrics());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (shutdown_tx, shutdown_rx) = oneshot::channel();
        let server_task = tokio::spawn(server.serve(listener, shutdown_rx));

        let mut client = TcpStream::connect(address).await.unwrap();
        client
            .write_all(&[0x16, 0x03, 0x01, 0x00, 0x40])
            .await
            .unwrap();
        let mut reply = [0_u8; 8];
        // Closed unanswered: an end of stream, or the reset a close with
        // unread bytes produces — never a frame.
        match client.read(&mut reply).await {
            Ok(0) => {}
            Err(error) if error.kind() == std::io::ErrorKind::ConnectionReset => {}
            other => panic!("expected the socket closed without a frame, got {other:?}"),
        }
        assert_eq!(metrics.sessions_refused_handshake_total(), 1);
        shutdown_tx.send(()).unwrap();
        server_task.await.unwrap().unwrap();
    }

    /// #294 slice 6 (review): the dialect judgment, the handshake and the
    /// first frame share ONE budget. A peer that speaks its first byte just
    /// inside the budget and nothing more is closed when the budget ends,
    /// not a budget later.
    #[tokio::test]
    async fn the_handshake_budget_is_one_deadline_across_judgment_and_first_frame() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        struct Unasked;
        impl SessionAuthorizer for Unasked {
            fn authorize(&self, _: &[Vec<u8>], _: Uuid, _: Role) -> bool {
                unreachable!("no hello ever arrives")
            }
            fn authorize_unverified(&self, _: Uuid, _: Role) -> bool {
                unreachable!("no hello ever arrives")
            }
        }
        let budget = std::time::Duration::from_millis(1_000);
        let (_dir, broker, _range) = fixture();
        let mut config = test_server_config(Uuid::from_u128(30));
        config.handshake_timeout = budget;
        let server = NativeServer::plaintext(broker, Arc::new(Unasked), config).unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (shutdown_tx, shutdown_rx) = oneshot::channel();
        let server_task = tokio::spawn(server.serve(listener, shutdown_rx));

        let started = std::time::Instant::now();
        let mut client = TcpStream::connect(address).await.unwrap();
        tokio::time::sleep(budget * 7 / 10).await;
        client.write_all(b"V").await.unwrap();
        let mut reply = [0_u8; 8];
        match client.read(&mut reply).await {
            Ok(0) => {}
            Err(error) if error.kind() == std::io::ErrorKind::ConnectionReset => {}
            other => panic!("expected the socket closed without a frame, got {other:?}"),
        }
        let held = started.elapsed();
        assert!(
            held >= budget * 9 / 10,
            "closed before the budget ended: {held:?}"
        );
        assert!(
            held < budget * 16 / 10,
            "held for a budget per stage rather than one: {held:?}"
        );
        shutdown_tx.send(()).unwrap();
        server_task.await.unwrap().unwrap();
    }

    async fn open_plaintext_and_hello(
        address: SocketAddr,
        cluster_id: Uuid,
        principal_id: Uuid,
        role: Role,
        limits: ProtocolLimits,
    ) -> (TcpStream, WireFrame) {
        let mut stream = TcpStream::connect(address).await.unwrap();
        write_frame(
            &mut stream,
            &WireFrame {
                request_id: 0,
                stream_id: 0,
                message: Message::ClientHello(ClientHello {
                    cluster_id,
                    principal_id,
                    role,
                    minimum_major: PROTOCOL_MAJOR,
                    maximum_major: PROTOCOL_MAJOR,
                    requested_max_frame_bytes: limits.max_frame_bytes,
                    requested_max_records: limits.max_records,
                    requested_max_inflight_requests: 1,
                    initial_window_bytes: u64::from(limits.max_frame_bytes),
                    session_nonce: [7; 32],
                }),
            },
            limits,
        )
        .await
        .unwrap();
        let hello = read_frame(&mut stream, limits).await.unwrap().unwrap();
        (stream, hello)
    }
}
