use crate::catalog::UnfinishedFirstSegment;
use crate::codec::{
    encode_header, encode_record, read_frame, read_header, record_content_hash, AnyHeader,
    FrameRead, SegmentHeader, HEADER_MAGIC, INDEX_MAGIC,
};
use crate::codec_v2::{
    encode_header_v2, encode_record_v2, read_frame_v2, SegmentHeaderV2, HEADER_MAGIC_V2,
};
use crate::env::{Env, OpenMode, Storage, StorageFile};
use crate::marker_sync::{SharedMarkerSync, SyncThread};
use crate::proof;
use crate::roll_intent::{RollIntent, ROLL_INTENT_FILE};
use crate::types::{
    AppendOutcome, CommitStatementV1, Durability, FetchBatch, FetchedRecord, LogError, LogRecord,
    ProducerSummaryEntry, RecoveryReport, SegmentCommitKey, SegmentConfig, SegmentConfigV2,
    SegmentDescriptor, SegmentDescriptorV2, SegmentEvidence, SegmentManifest, SegmentManifestV2,
    TruncateOutcome, VtopLogResult, CHUNK_SIDECAR_MAGIC, CHUNK_TREE_SCHEME_V1, FORMAT_NAME,
    FORMAT_VERSION, FORMAT_VERSION_V2, PRODUCER_SEQUENCE_WINDOW, RECORD_SCHEMA_VERSION_V2,
};
use std::collections::{BTreeMap, HashMap};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use uuid::Uuid;

pub mod read_only;

const COMMIT_MAGIC: &[u8; 8] = b"VTOPCMT1";
const COMMIT_VERSION: u16 = 1;
const COMMIT_BOUNDARY_LEN: usize = 8 + 2 + 16 + 8 + 8 + 32;
const CHUNK_SIDECAR_VERSION: u16 = 1;
/// magic8 + version u16 + chunk_size u32 + chunk_count u64 + checksum32.
const CHUNK_SIDECAR_FIXED_LEN: usize = 8 + 2 + 4 + 8 + 32;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct CommitBoundary {
    segment_id: Uuid,
    committed_offset: u64,
    content_bytes: u64,
}

/// Producer states are keyed by `(producer_id, producer_epoch)`. The v1
/// format only ever observes epoch zero, so shared keying cannot change any
/// v1 decision.
type ProducerKey = (Uuid, u64);

/// Ordered, so one producer's epochs are one range of keys, oldest first
/// ([`bound_producer_window`]).
type ProducerStates = BTreeMap<ProducerKey, ProducerState>;

/// `seen` is bounded: it holds only the most recent
/// `PRODUCER_SEQUENCE_WINDOW` accepted sequences, keyed sequences are dense
/// (in-order accepts, no gaps), and a `BTreeMap` lets eviction split off
/// everything below the window floor in one operation. The bound is the
/// producer's, shared by its epochs, so an older epoch's `seen` shrinks, and
/// empties, as newer epochs append ([`bound_producer_window`]).
#[derive(Clone)]
struct ProducerState {
    latest_sequence: u64,
    /// First accepted sequence for this (producer, epoch). Summary aggregate
    /// only — retry decisions always consult the bounded `seen` window.
    first_sequence: u64,
    /// Total accepted appends for this (producer, epoch). Unlike `seen`,
    /// never truncated to the retry window, so the sealed manifest summary
    /// covers the full run.
    record_count: u64,
    seen: BTreeMap<u64, SeenRecord>,
}

struct ProducerDelta {
    latest_sequence: u64,
    first_sequence: u64,
    record_count: u64,
    seen: BTreeMap<u64, SeenRecord>,
}

#[derive(Clone)]
struct SeenRecord {
    offset: u64,
    content_hash: blake3::Hash,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct IndexEntry {
    offset: u64,
    position: u64,
}

impl AnyHeader {
    pub(crate) fn format_version(&self) -> u16 {
        match self {
            Self::V1(_) => FORMAT_VERSION,
            Self::V2(_) => FORMAT_VERSION_V2,
        }
    }

    fn segment_id(&self) -> Uuid {
        match self {
            Self::V1(header) => header.descriptor.segment_id,
            Self::V2(header) => header.descriptor.segment_id,
        }
    }

    fn base_offset(&self) -> u64 {
        match self {
            Self::V1(header) => header.descriptor.base_offset,
            Self::V2(header) => header.descriptor.base_offset,
        }
    }

    fn topic(&self) -> &str {
        match self {
            Self::V1(header) => &header.descriptor.topic,
            Self::V2(header) => &header.descriptor.topic,
        }
    }

    fn topic_epoch(&self) -> u64 {
        match self {
            Self::V1(header) => header.descriptor.topic_epoch,
            Self::V2(header) => header.descriptor.topic_epoch,
        }
    }

    fn range_id(&self) -> Uuid {
        match self {
            Self::V1(header) => header.descriptor.lineage.range_id,
            Self::V2(header) => header.descriptor.lineage.range_id,
        }
    }

    fn range_generation(&self) -> u64 {
        match self {
            Self::V1(header) => header.descriptor.lineage.generation,
            Self::V2(header) => header.descriptor.lineage.generation,
        }
    }

    fn max_record_bytes(&self) -> u32 {
        match self {
            Self::V1(header) => header.config.max_record_bytes,
            Self::V2(header) => header.config.max_record_bytes,
        }
    }

    fn max_group_bytes(&self) -> u64 {
        match self {
            Self::V1(header) => header.config.max_group_bytes,
            Self::V2(header) => header.config.max_group_bytes,
        }
    }

    fn max_segment_bytes(&self) -> u64 {
        match self {
            Self::V1(header) => header.config.max_segment_bytes,
            Self::V2(header) => header.config.max_segment_bytes,
        }
    }

    fn max_segment_records(&self) -> u64 {
        match self {
            Self::V1(header) => header.config.max_segment_records,
            Self::V2(header) => header.config.max_segment_records,
        }
    }

    fn index_stride(&self) -> u32 {
        match self {
            Self::V1(header) => header.config.index_stride,
            Self::V2(header) => header.config.index_stride,
        }
    }

    /// The v1-shaped identity of the segment; a v2 descriptor projects onto
    /// its common prefix. The extra v2 fields never affect slot identity.
    fn v1_descriptor_view(&self) -> SegmentDescriptor {
        match self {
            Self::V1(header) => header.descriptor.clone(),
            Self::V2(header) => SegmentDescriptor {
                segment_id: header.descriptor.segment_id,
                topic: header.descriptor.topic.clone(),
                topic_epoch: header.descriptor.topic_epoch,
                lineage: header.descriptor.lineage.clone(),
                base_offset: header.descriptor.base_offset,
            },
        }
    }
}

/// Version-selected commitment over the encoded record frames: the v1 linear
/// digest or the v2 chunk-tree builder. The hasher is boxed because its
/// in-place state dwarfs the builder's.
#[derive(Clone)]
enum ContentAccumulator {
    V1(Box<blake3::Hasher>),
    V2(proof::ChunkTreeBuilder),
}

impl ContentAccumulator {
    fn for_header(header: &AnyHeader) -> Self {
        match header {
            AnyHeader::V1(_) => Self::V1(Box::new(blake3::Hasher::new())),
            AnyHeader::V2(header) => {
                Self::V2(proof::ChunkTreeBuilder::new(header.config.chunk_size))
            }
        }
    }

    fn update(&mut self, bytes: &[u8]) {
        match self {
            Self::V1(hasher) => {
                hasher.update(bytes);
            }
            Self::V2(builder) => builder.update(bytes),
        }
    }

    /// Leaves plus root; the v1 linear digest has no leaves.
    fn finalize(self) -> (Vec<blake3::Hash>, blake3::Hash) {
        match self {
            Self::V1(hasher) => (Vec::new(), hasher.finalize()),
            Self::V2(builder) => builder.finalize(),
        }
    }
}

fn encode_record_any(
    header: &AnyHeader,
    record: &LogRecord,
    relative_offset: u64,
) -> VtopLogResult<Vec<u8>> {
    match header {
        AnyHeader::V1(v1) => encode_record(record, relative_offset, v1.config.max_record_bytes),
        AnyHeader::V2(v2) => encode_record_v2(record, relative_offset, v2.config.max_record_bytes),
    }
}

fn read_frame_any<R: Read>(
    format_version: u16,
    reader: &mut R,
    position: u64,
    maximum: u32,
) -> VtopLogResult<FrameRead> {
    if format_version == FORMAT_VERSION_V2 {
        read_frame_v2(reader, position, maximum)
    } else {
        read_frame(reader, position, maximum)
    }
}

struct ScanResult {
    records: u64,
    valid_end: u64,
    truncated_bytes: u64,
    next_offset: u64,
    producer_states: ProducerStates,
    producer_epochs: HashMap<Uuid, u64>,
    index: Vec<IndexEntry>,
    accumulator: ContentAccumulator,
}

/// A sealed manifest of any supported on-disk format version, boxed so the
/// enum stays small wherever it is embedded.
enum AnyManifest {
    V1(Box<SegmentManifest>),
    V2(Box<SegmentManifestV2>),
}

pub(crate) struct SegmentInspection {
    pub descriptor: SegmentDescriptor,
    pub format_version: u16,
    pub record_count: u64,
    pub next_offset: u64,
    pub content_bytes: u64,
    pub sealed_content_root: Option<String>,
}

struct ActiveFileInspection {
    header: AnyHeader,
    header_len: u64,
    actual_len: u64,
    scan: ScanResult,
}

struct SealedFileInspection {
    header: AnyHeader,
    header_len: u64,
    scan: ScanResult,
    manifest: AnyManifest,
    /// Finalized chunk-tree leaves from the scan; present only for v2.
    chunk_leaves: Option<Vec<blake3::Hash>>,
}

pub struct ActiveSegment {
    env: Env,
    path: PathBuf,
    file: Box<dyn StorageFile>,
    header: AnyHeader,
    header_len: u64,
    next_offset: u64,
    committed_offset: u64,
    record_count: u64,
    content_bytes: u64,
    producer_states: ProducerStates,
    producer_epochs: HashMap<Uuid, u64>,
    index: Vec<IndexEntry>,
    accumulator: ContentAccumulator,
    poisoned: bool,
    sealed: bool,
    /// Syncs the commit marker beside the records (#596), if the owner of this
    /// log asked for it.
    marker_sync: SharedMarkerSync,
    recovery: RecoveryReport,
    /// What this segment inherited from its predecessor. Empty for a range's
    /// first segment. Kept because any rescan of this file — truncation, for
    /// one — must seed from the same frontier the original scan did.
    inherited: crate::producer_snapshot::ProducerSnapshot,
}

impl ActiveSegment {
    pub fn create(
        path: impl AsRef<Path>,
        descriptor: SegmentDescriptor,
        config: SegmentConfig,
    ) -> VtopLogResult<Self> {
        Self::create_in(&Env::real(), path, descriptor, config)
    }

    pub fn create_in(
        env: &Env,
        path: impl AsRef<Path>,
        descriptor: SegmentDescriptor,
        config: SegmentConfig,
    ) -> VtopLogResult<Self> {
        descriptor.validate()?;
        let config = config.validate()?;
        let header = SegmentHeader::new(descriptor, config);
        let encoded_header = encode_header(&header)?;
        Self::create_with_header(env, path, AnyHeader::V1(header), encoded_header)
    }

    /// Create a proof-carrying v2 segment.
    pub fn create_v2(
        path: impl AsRef<Path>,
        descriptor: SegmentDescriptorV2,
        config: SegmentConfigV2,
    ) -> VtopLogResult<Self> {
        Self::create_v2_in(&Env::real(), path, descriptor, config)
    }

    pub fn create_v2_in(
        env: &Env,
        path: impl AsRef<Path>,
        descriptor: SegmentDescriptorV2,
        config: SegmentConfigV2,
    ) -> VtopLogResult<Self> {
        descriptor.validate()?;
        let config = config.validate()?;
        let header = SegmentHeaderV2::new(descriptor, config);
        let encoded_header = encode_header_v2(&header)?;
        Self::create_with_header(env, path, AnyHeader::V2(header), encoded_header)
    }

    fn create_with_header(
        env: &Env,
        path: impl AsRef<Path>,
        header: AnyHeader,
        encoded_header: Vec<u8>,
    ) -> VtopLogResult<Self> {
        let path = path.as_ref().to_path_buf();
        let paths = SegmentPaths::from_active(&path)?;
        let mut file = env
            .storage
            .open(&path, OpenMode::CreateNew)
            .map_err(|source| io_error(&path, source))?;
        if let Err(source) = file
            .write_all(&encoded_header)
            .and_then(|()| file.sync_data())
        {
            return Err(io_error(&path, source));
        }
        sync_parent(env.storage.as_ref(), &path)?;
        let header_len = encoded_header.len() as u64;
        let base_offset = header.base_offset();
        write_commit_boundary_atomic(
            env,
            &paths.commit,
            CommitBoundary {
                segment_id: header.segment_id(),
                committed_offset: base_offset,
                content_bytes: 0,
            },
        )?;
        let accumulator = ContentAccumulator::for_header(&header);
        Ok(Self {
            env: env.clone(),
            path,
            file,
            header,
            header_len,
            next_offset: base_offset,
            committed_offset: base_offset,
            record_count: 0,
            content_bytes: 0,
            producer_states: BTreeMap::new(),
            producer_epochs: HashMap::new(),
            index: Vec::new(),
            accumulator,
            poisoned: false,
            sealed: false,
            marker_sync: None,
            recovery: RecoveryReport {
                records: 0,
                recovered_bytes: 0,
                truncated_bytes: 0,
                next_offset: base_offset,
            },
            inherited: crate::producer_snapshot::ProducerSnapshot::default(),
        })
    }

    /// Recover an active segment in place.
    ///
    /// An incomplete final frame is treated as a torn append and truncated.
    /// Invalid lengths, magic, or checksums are corruption and are never
    /// silently discarded.
    pub fn recover(path: impl AsRef<Path>) -> VtopLogResult<Self> {
        Self::recover_in(&Env::real(), path)
    }

    pub fn recover_in(env: &Env, path: impl AsRef<Path>) -> VtopLogResult<Self> {
        let path = path.as_ref().to_path_buf();
        let mut file = env
            .storage
            .open(&path, OpenMode::ReadWrite)
            .map_err(|source| io_error(&path, source))?;
        let paths = SegmentPaths::from_active(&path)?;
        let inherited = read_producer_snapshot(env, &paths)?;
        let inspection =
            inspect_active_file(env.storage.as_ref(), file.as_mut(), &path, &inherited)?;
        Self::recover_inspected(env, path, file, inherited, inspection)
    }

    /// [`Self::recover_in`] for a tail that discovery has just read, without
    /// reading its records again: the tail of a range can be as large as all
    /// the rest of it.
    ///
    /// Recovery cuts the file at the end that was inspected. So it goes by an
    /// earlier look only while the length and the commit boundary are still
    /// the ones of that look, and reads the file again otherwise: something
    /// that committed in between would lose what it committed.
    pub(crate) fn recover_checked(env: &Env, tail: CheckedTail) -> VtopLogResult<Self> {
        let CheckedTail {
            path,
            inherited,
            inspection,
        } = tail;
        let file = env
            .storage
            .open(&path, OpenMode::ReadWrite)
            .map_err(|source| io_error(&path, source))?;
        let len = file.len().map_err(|source| io_error(&path, source))?;
        let paths = SegmentPaths::from_active(&path)?;
        let boundary = read_commit_boundary(env.storage.as_ref(), &paths.commit)?;
        let inspected = CommitBoundary {
            segment_id: inspection.header.segment_id(),
            committed_offset: inspection.scan.next_offset,
            content_bytes: inspection.scan.valid_end - inspection.header_len,
        };
        if len != inspection.actual_len || boundary != inspected {
            drop(file);
            return Self::recover_in(env, path);
        }
        Self::recover_inspected(env, path, file, inherited, inspection)
    }

    fn recover_inspected(
        env: &Env,
        path: PathBuf,
        mut file: Box<dyn StorageFile>,
        inherited: crate::producer_snapshot::ProducerSnapshot,
        inspection: ActiveFileInspection,
    ) -> VtopLogResult<Self> {
        let header = inspection.header;
        let header_len = inspection.header_len;
        let mut scan = inspection.scan;
        scan.truncated_bytes = inspection.actual_len.saturating_sub(scan.valid_end);
        // The commit boundary read here can be one whose write failed at its
        // last step, the sync of the directory. The node answers that it holds
        // the records below it, also without a commit of its own, and a power
        // loss could then bring back the older one, which cuts them. After a
        // cut below, the older one can name more than the file holds, and no
        // open accepts that.
        //
        // The records need no such care. A boundary gets its name only after an
        // fsync of the file succeeded, so those below it are on the disk. What
        // a failed fsync left is past it and is cut here, never synced again
        // and believed: that second fsync can succeed without writing them.
        sync_parent(env.storage.as_ref(), &path)?;
        if scan.truncated_bytes > 0 {
            file.set_len(scan.valid_end)
                .map_err(|source| io_error(&path, source))?;
        }
        file.sync_data().map_err(|source| io_error(&path, source))?;
        file.seek(SeekFrom::Start(scan.valid_end))
            .map_err(|source| io_error(&path, source))?;
        let report = RecoveryReport {
            records: scan.records,
            recovered_bytes: scan.valid_end - header_len,
            truncated_bytes: scan.truncated_bytes,
            next_offset: scan.next_offset,
        };
        Ok(Self {
            env: env.clone(),
            path,
            file,
            header,
            header_len,
            next_offset: scan.next_offset,
            committed_offset: scan.next_offset,
            record_count: scan.records,
            content_bytes: scan.valid_end - header_len,
            producer_states: scan.producer_states,
            producer_epochs: scan.producer_epochs,
            index: scan.index,
            accumulator: scan.accumulator,
            poisoned: false,
            sealed: false,
            marker_sync: None,
            recovery: report,
            inherited,
        })
    }

    /// The v1 descriptor.
    ///
    /// # Panics
    ///
    /// Panics on a v2 segment; use [`Self::descriptor_v2`] there.
    pub fn descriptor(&self) -> &SegmentDescriptor {
        match &self.header {
            AnyHeader::V1(header) => &header.descriptor,
            AnyHeader::V2(_) => panic!("descriptor() is a v1 accessor; use descriptor_v2()"),
        }
    }

    /// The v1 limits.
    ///
    /// # Panics
    ///
    /// Panics on a v2 segment; use [`Self::config_v2`] there.
    pub fn config(&self) -> SegmentConfig {
        match &self.header {
            AnyHeader::V1(header) => header.config,
            AnyHeader::V2(_) => panic!("config() is a v1 accessor; use config_v2()"),
        }
    }

    /// The v2 descriptor, if this segment uses the v2 format.
    pub fn descriptor_v2(&self) -> Option<&SegmentDescriptorV2> {
        match &self.header {
            AnyHeader::V1(_) => None,
            AnyHeader::V2(header) => Some(&header.descriptor),
        }
    }

    /// The v2 limits, if this segment uses the v2 format.
    pub fn config_v2(&self) -> Option<SegmentConfigV2> {
        match &self.header {
            AnyHeader::V1(_) => None,
            AnyHeader::V2(header) => Some(header.config),
        }
    }

    pub fn format_version(&self) -> u16 {
        self.header.format_version()
    }

    /// The environment this segment performs its I/O through. Exposed inside
    /// the crate so [`crate::SegmentSet`] can wrap an already-open tail
    /// without being handed a second `Env` that might disagree with the one
    /// the tail was actually opened under — a sim-backed segment wrapped with
    /// the real filesystem would roll its successor onto the wrong storage.
    pub(crate) fn env(&self) -> &Env {
        &self.env
    }

    /// Where this segment's file lives; the parent directory is where a roll
    /// puts its successor.
    pub(crate) fn path(&self) -> &Path {
        &self.path
    }

    /// Every file this segment owns; see [`SegmentReader::paths`].
    pub fn paths(&self) -> VtopLogResult<Vec<PathBuf>> {
        let paths = SegmentPaths::from_active(&self.path)?;
        Ok(vec![
            paths.segment,
            paths.index,
            paths.manifest,
            paths.commit,
            paths.chunks,
            paths.producers,
            self.path.clone(),
        ])
    }

    /// The v1-shaped identity of this segment; a v2 descriptor projects onto
    /// its common prefix.
    pub fn v1_descriptor_view(&self) -> SegmentDescriptor {
        self.header.v1_descriptor_view()
    }

    /// First offset this segment holds.
    pub fn base_offset(&self) -> u64 {
        self.header.base_offset()
    }

    pub fn next_offset(&self) -> u64 {
        self.next_offset
    }

    /// The first offset not yet durably committed on this node.
    pub fn committed_offset(&self) -> u64 {
        self.committed_offset
    }

    /// Bytes of encoded record frames currently in the file. Cross-segment
    /// truncation reports the size of what it removes, and the tail is the
    /// one doomed segment with no sealed manifest to read that from.
    pub(crate) fn content_bytes(&self) -> u64 {
        self.content_bytes
    }

    /// Whether a failed write poisoned this value (#881).
    pub(crate) fn is_poisoned(&self) -> bool {
        self.poisoned
    }

    /// Whether this value's file was sealed underneath it: a roll that failed
    /// after its rename leaves the tail in this state (#881).
    pub(crate) fn is_sealed(&self) -> bool {
        self.sealed
    }

    /// Durably commit every accepted append with one storage barrier.
    pub fn commit(&mut self) -> VtopLogResult<u64> {
        self.ensure_writable()?;
        self.persist_commit_boundary(self.next_offset, self.content_bytes)?;
        self.committed_offset = self.next_offset;
        Ok(self.committed_offset)
    }

    pub fn recovery_report(&self) -> &RecoveryReport {
        &self.recovery
    }

    /// Discard every record at or above `offset`.
    ///
    /// This exists for one caller: a replica that has diverged from the range's
    /// current leadership and must drop the records it wrote under a leadership
    /// that no longer holds, so it can be repaired instead of stranded (#240).
    ///
    /// It deliberately permits truncating BELOW [`Self::committed_offset`].
    /// Locally durable is not the same as acknowledged: a follower fsyncs
    /// appends before the leader has quorum, so the records that must be
    /// discarded are exactly the ones this segment already considers committed.
    /// A primitive that refused to cross its own commit point could not repair
    /// the case it was built for. **Whether an offset is safe to discard is not
    /// knowable here** — it depends on the cluster high-water mark, which lives
    /// a layer up. That check belongs to the caller, and the caller must make
    /// it; see `LocalBroker::truncate_to`.
    ///
    /// Derived state is rebuilt by re-reading the surviving bytes rather than
    /// by rolling the in-memory state backwards. It is not a matter of taste:
    /// the content accumulator is a one-way hash, and the producer sequence
    /// states hold each producer's last sequence with no record of what
    /// preceded it. Neither can be un-appended, and an "undo" path that tried
    /// would be a second implementation of append semantics, free to drift from
    /// the first.
    pub fn truncate_to(&mut self, offset: u64) -> VtopLogResult<TruncateOutcome> {
        self.ensure_writable()?;
        let base = self.header.base_offset();
        if offset > self.next_offset {
            return Err(LogError::TruncateBeyondTail {
                requested: offset,
                next_offset: self.next_offset,
            });
        }
        if offset < base {
            return Err(LogError::InvalidConfig(format!(
                "cannot truncate to offset {offset}: this segment begins at {base}"
            )));
        }
        if offset == self.next_offset {
            return Ok(TruncateOutcome {
                records_removed: 0,
                bytes_removed: 0,
                next_offset: self.next_offset,
            });
        }

        let position = position_of_offset(
            self.file.as_mut(),
            &self.path,
            &self.header,
            self.header_len,
            &self.index,
            offset,
        )?;
        let file_end = self.header_len + self.content_bytes;
        let bytes_removed = file_end.saturating_sub(position);

        // ORDER IS LOAD-BEARING. The commit-boundary sidecar is the authority
        // that recovery trusts, and it must shrink BEFORE the file does.
        //
        // Crash between the two steps in this order and the file is longer than
        // its boundary — the exact shape `inspect_active_file` already treats as
        // a torn tail and truncates, so the next open completes the job.
        //
        // The other order leaves a boundary pointing past the end of the file,
        // which recovery refuses to open at all (`CommitBoundaryMismatch`). A
        // crash mid-truncation would permanently strand the replica — the very
        // failure this method exists to remove, reintroduced by the repair.
        self.persist_commit_boundary(offset, position - self.header_len)?;
        if let Err(source) = self
            .file
            .set_len(position)
            .and_then(|()| self.file.sync_data())
        {
            self.poisoned = true;
            return Err(io_error(&self.path, source));
        }

        let scan = match scan_records(
            self.file.as_mut(),
            &self.path,
            &self.header,
            self.header_len,
            Some(position),
            false,
            &self.inherited,
        ) {
            Ok(scan) => scan,
            Err(error) => {
                // The bytes are already gone. Refusing to serve from a state we
                // could not re-derive is the only honest outcome.
                self.poisoned = true;
                return Err(error);
            }
        };
        if scan.next_offset != offset {
            self.poisoned = true;
            return Err(LogError::Corrupt {
                position,
                reason: format!(
                    "truncation to offset {offset} left a log ending at {}",
                    scan.next_offset
                ),
            });
        }
        if let Err(source) = self.file.seek(SeekFrom::Start(position)) {
            self.poisoned = true;
            return Err(io_error(&self.path, source));
        }

        let records_removed = self.record_count.saturating_sub(scan.records);
        self.next_offset = scan.next_offset;
        // Everything that survives is durable: the boundary was written and the
        // file fsynced above.
        self.committed_offset = scan.next_offset;
        self.record_count = scan.records;
        self.content_bytes = position - self.header_len;
        self.producer_states = scan.producer_states;
        self.producer_epochs = scan.producer_epochs;
        self.index = scan.index;
        self.accumulator = scan.accumulator;
        Ok(TruncateOutcome {
            records_removed,
            bytes_removed,
            next_offset: self.next_offset,
        })
    }

    pub fn append(
        &mut self,
        record: LogRecord,
        durability: Durability,
    ) -> VtopLogResult<AppendOutcome> {
        let mut outcomes = self.append_group(std::slice::from_ref(&record), durability)?;
        Ok(outcomes.remove(0))
    }

    /// Validate an entire producer group before writing any bytes.
    ///
    /// `Fsync` commits new and previously buffered bytes with one data barrier
    /// plus an atomic commit-boundary update. `Buffered` returns after writing
    /// to the operating system and leaves the group below the visible commit
    /// point until `commit` or a later `Fsync` append. Duplicate retries return
    /// their original offsets and are not written a second time.
    pub fn append_group(
        &mut self,
        records: &[LogRecord],
        durability: Durability,
    ) -> VtopLogResult<Vec<AppendOutcome>> {
        self.ensure_writable()?;
        for record in records {
            // The v1 frame cannot represent the schema-v2 record fields;
            // refusing nonzero values keeps the v1 on-disk contract
            // byte-for-byte frozen. Schema v2 persists the producer epoch but
            // still reserves every attribute bit.
            if matches!(self.header, AnyHeader::V1(_)) && record.producer_epoch != 0 {
                return Err(LogError::UnsupportedRecordField("producer_epoch"));
            }
            if record.attributes != 0 {
                return Err(LogError::UnsupportedRecordField("attributes"));
            }
        }
        let mut producer_deltas = HashMap::new();
        let mut epoch_deltas = HashMap::new();
        let mut prospective_next = self.next_offset;
        let mut outcomes = Vec::with_capacity(records.len());
        let mut pending = Vec::new();
        let mut group_bytes = 0_u64;

        for record in records {
            let hash = record_content_hash(record);
            match validate_sequence_with_delta(
                &self.producer_states,
                &self.producer_epochs,
                &producer_deltas,
                &epoch_deltas,
                record,
                hash,
            )? {
                SequenceDecision::Duplicate(offset) => {
                    outcomes.push(AppendOutcome::Duplicate { offset });
                }
                SequenceDecision::Append => {
                    let offset = prospective_next;
                    prospective_next = prospective_next.checked_add(1).ok_or_else(|| {
                        LogError::InvalidDescriptor("segment offset space exhausted".to_owned())
                    })?;
                    let relative_offset = offset - self.header.base_offset();
                    let encoded = encode_record_any(&self.header, record, relative_offset)?;
                    group_bytes = group_bytes.checked_add(encoded.len() as u64).ok_or(
                        LogError::GroupTooLarge {
                            actual: u64::MAX,
                            maximum: self.header.max_group_bytes(),
                        },
                    )?;
                    if group_bytes > self.header.max_group_bytes() {
                        return Err(LogError::GroupTooLarge {
                            actual: group_bytes,
                            maximum: self.header.max_group_bytes(),
                        });
                    }
                    remember_pending_sequence(
                        &mut producer_deltas,
                        &mut epoch_deltas,
                        record,
                        offset,
                        hash,
                    );
                    outcomes.push(AppendOutcome::Appended { offset });
                    pending.push((offset, encoded));
                }
            }
        }

        if pending.is_empty() {
            if matches!(durability, Durability::Fsync) {
                self.commit()?;
            }
            return Ok(outcomes);
        }
        let attempted_bytes =
            self.content_bytes
                .checked_add(group_bytes)
                .ok_or(LogError::SegmentByteLimit {
                    current: self.content_bytes,
                    attempted: u64::MAX,
                    maximum: self.header.max_segment_bytes(),
                })?;
        if attempted_bytes > self.header.max_segment_bytes() {
            return Err(LogError::SegmentByteLimit {
                current: self.content_bytes,
                attempted: attempted_bytes,
                maximum: self.header.max_segment_bytes(),
            });
        }
        let attempted_records = self.record_count.checked_add(pending.len() as u64).ok_or(
            LogError::SegmentRecordLimit {
                attempted: u64::MAX,
                maximum: self.header.max_segment_records(),
            },
        )?;
        if attempted_records > self.header.max_segment_records() {
            return Err(LogError::SegmentRecordLimit {
                attempted: attempted_records,
                maximum: self.header.max_segment_records(),
            });
        }
        let write_start = self
            .file
            .seek(SeekFrom::End(0))
            .map_err(|source| io_error(&self.path, source))?;
        let mut position = write_start;
        for (offset, encoded) in &pending {
            if (*offset - self.header.base_offset())
                .is_multiple_of(u64::from(self.header.index_stride()))
            {
                self.index.push(IndexEntry {
                    offset: *offset,
                    position,
                });
            }
            if let Err(source) = self.file.write_all(encoded) {
                self.poisoned = true;
                return Err(io_error(&self.path, source));
            }
            position += encoded.len() as u64;
        }
        if matches!(durability, Durability::Fsync) {
            self.persist_commit_boundary(prospective_next, attempted_bytes)?;
        }
        for (_, encoded) in &pending {
            self.accumulator.update(encoded);
        }
        merge_producer_deltas(
            &mut self.producer_states,
            &mut self.producer_epochs,
            producer_deltas,
            epoch_deltas,
        );
        self.next_offset = prospective_next;
        self.record_count += pending.len() as u64;
        self.content_bytes = attempted_bytes;
        if matches!(durability, Durability::Fsync) {
            self.committed_offset = self.next_offset;
        }
        Ok(outcomes)
    }

    pub fn fetch(
        &mut self,
        start_offset: u64,
        max_bytes: usize,
        max_records: usize,
    ) -> VtopLogResult<FetchBatch> {
        self.fetch_through(start_offset, max_bytes, max_records, self.committed_offset)
    }

    /// The offset this segment holds `record` at, when its producer state has
    /// the same producer, epoch and sequence with the same content: the
    /// offset [`Self::append_group`] would answer a retry of it with, as a
    /// duplicate. `None` for a record it does not hold, for other content at
    /// that sequence, and for a sequence older than the retry window.
    pub fn held_offset(&self, record: &LogRecord) -> Option<u64> {
        let seen = self
            .producer_states
            .get(&(record.producer_id, record.producer_epoch))?
            .seen
            .get(&record.sequence)?;
        (seen.content_hash == record_content_hash(record)).then_some(seen.offset)
    }

    /// Whether [`Self::held_offset`] cannot answer for `record`: its producer
    /// and epoch are known here and its sequence is below the bounded retry
    /// window, so the record may be stored here although no lookup says so.
    pub fn below_retry_window(&self, record: &LogRecord) -> bool {
        self.producer_states
            .get(&(record.producer_id, record.producer_epoch))
            .is_some_and(|state| sequence_forgotten(record, state).is_some())
    }

    /// Whether this segment, or one it inherited its state from, holds a
    /// record of `producer_id` at `producer_epoch`.
    pub fn knows_producer(&self, producer_id: Uuid, producer_epoch: u64) -> bool {
        self.producer_states
            .contains_key(&(producer_id, producer_epoch))
    }

    /// The only sequence at which this segment takes a new record of
    /// `producer_id` at `producer_epoch`: the one after the newest it holds, or
    /// zero.
    pub fn next_sequence(&self, producer_id: Uuid, producer_epoch: u64) -> u64 {
        self.producer_states
            .get(&(producer_id, producer_epoch))
            .map_or(0, |state| state.latest_sequence.saturating_add(1))
    }

    /// The offsets of the first and the last record of `producer_id` at
    /// `producer_epoch` that this segment remembers for its retries. `None` if
    /// it remembers none, which does not say that it holds none
    /// ([`Self::knows_producer`]).
    pub fn remembered_offsets(&self, producer_id: Uuid, producer_epoch: u64) -> Option<(u64, u64)> {
        let state = self.producer_states.get(&(producer_id, producer_epoch))?;
        let (_, first) = state.seen.first_key_value()?;
        let (_, last) = state.seen.last_key_value()?;
        Some((first.offset, last.offset))
    }

    /// The first sequence of `producer_id` at `producer_epoch` that is not
    /// known to have its record below `offset`, which is the next one if they
    /// all have. Zero if this segment holds no record of the two, and if only
    /// records it no longer remembers could answer.
    pub fn first_sequence_from(&self, producer_id: Uuid, producer_epoch: u64, offset: u64) -> u64 {
        let Some(state) = self.producer_states.get(&(producer_id, producer_epoch)) else {
            return 0;
        };
        // What is forgotten lies before the oldest remembered record.
        let forgotten_ends = match state.seen.first_key_value() {
            Some((_, oldest)) => oldest.offset,
            None => self.next_offset,
        };
        if offset < forgotten_ends {
            return 0;
        }
        let from = state.seen.iter().rev();
        from.take_while(|(_, record)| record.offset >= offset)
            .last()
            .map_or(state.latest_sequence.saturating_add(1), |(first, _)| *first)
    }

    /// Fetch records visible at or below `high_watermark`.
    ///
    /// The effective watermark is clamped to the local durable
    /// [`Self::committed_offset`] so callers cannot expose buffered tails or
    /// unrecovered bytes. Clustered brokers pass the quorum-committed point
    /// here so followers never serve above the cluster high-water mark.
    pub fn fetch_through(
        &mut self,
        start_offset: u64,
        max_bytes: usize,
        max_records: usize,
        high_watermark: u64,
    ) -> VtopLogResult<FetchBatch> {
        let high_watermark = high_watermark.min(self.committed_offset);
        let result = fetch_from_file(
            self.file.as_mut(),
            &self.path,
            &self.header,
            self.header_len,
            &self.index,
            high_watermark,
            start_offset,
            max_bytes,
            max_records,
        );
        if result.is_err() {
            self.poisoned = true;
            let _ = self.file.seek(SeekFrom::End(0));
        }
        result
    }

    /// Seal the segment and atomically publish its manifest and sparse index.
    ///
    /// The record bodies stay in one file; no WAL or second data copy is made.
    /// A v2 segment seals without a commit statement; use [`Self::seal_v2`]
    /// to attach one.
    pub fn seal(mut self) -> VtopLogResult<SegmentReader> {
        self.seal_in_place()
    }

    /// [`Self::seal`] without giving the segment up, so a caller can keep
    /// serving from it when sealing fails (#881).
    ///
    /// A failure BEFORE the rename leaves this value exactly the tail it was
    /// — its accumulator is finalized from a copy, so a later seal still
    /// derives the same root — possibly poisoned, if the commit that sealing
    /// starts with is what failed. The sidecars a failed seal already wrote
    /// stay beside the `.active` file, which is the shape a crash at the same
    /// point leaves and discovery already accepts; the next seal overwrites
    /// them atomically. A failure AFTER the rename leaves it marked sealed and
    /// renamed to its sealed path: it refuses writes but still reads, through
    /// the handle it already holds, the records it held.
    pub(crate) fn seal_in_place(&mut self) -> VtopLogResult<SegmentReader> {
        match self.header {
            AnyHeader::V1(_) => self.seal_v1(),
            AnyHeader::V2(_) => self.seal_v2_in_place(None),
        }
    }

    fn seal_v1(&mut self) -> VtopLogResult<SegmentReader> {
        self.check_sealable()?;
        let AnyHeader::V1(header) = &self.header else {
            unreachable!("seal_v1 is only dispatched for v1 segments");
        };
        let (_, root) = self.accumulator.clone().finalize();
        let manifest = SegmentManifest {
            format: FORMAT_NAME.to_owned(),
            version: FORMAT_VERSION,
            descriptor: header.descriptor.clone(),
            record_count: self.record_count,
            first_offset: (self.record_count > 0).then_some(header.descriptor.base_offset),
            next_offset: self.next_offset,
            content_bytes: self.content_bytes,
            blake3_root: root.to_hex().to_string(),
            index_stride: header.config.index_stride,
        };
        let paths = self.check_unpublished()?;
        write_index_atomic(&self.env, &paths.index, &self.index)?;
        write_manifest_atomic(&self.env, &paths.manifest, &manifest)?;
        self.publish_sealed(paths)
    }

    /// Seal a v2 segment, optionally signing a [`CommitStatementV1`] with the
    /// supplied runtime key. Without a key the manifest carries no statement.
    pub fn seal_v2(mut self, key: Option<&SegmentCommitKey>) -> VtopLogResult<SegmentReader> {
        self.seal_v2_in_place(key)
    }

    fn seal_v2_in_place(&mut self, key: Option<&SegmentCommitKey>) -> VtopLogResult<SegmentReader> {
        if matches!(self.header, AnyHeader::V1(_)) {
            return Err(LogError::InvalidDescriptor(
                "a v1 segment cannot carry a v2 commit statement; use seal()".to_owned(),
            ));
        }
        self.check_sealable()?;
        let AnyHeader::V2(header) = &self.header else {
            unreachable!("v1 segments were rejected above");
        };
        let (leaves, root) = self.accumulator.clone().finalize();
        let mut manifest = SegmentManifestV2 {
            format: FORMAT_NAME.to_owned(),
            version: FORMAT_VERSION_V2,
            record_schema_version: RECORD_SCHEMA_VERSION_V2,
            descriptor: header.descriptor.clone(),
            record_count: self.record_count,
            first_offset: (self.record_count > 0).then_some(header.descriptor.base_offset),
            next_offset: self.next_offset,
            content_bytes: self.content_bytes,
            // Sealing publishes only durably committed bytes, so the sealed
            // high watermark is exactly the next offset.
            committed_high_watermark: self.next_offset,
            producer_summary: producer_summary_from_states(&self.producer_states),
            chunk_size: header.config.chunk_size,
            chunk_count: leaves.len() as u64,
            chunk_tree_scheme: CHUNK_TREE_SCHEME_V1.to_owned(),
            chunk_tree_root: root.to_hex().to_string(),
            index_stride: header.config.index_stride,
            sealing_node_id: header.descriptor.creation_node_id,
            sealing_fencing_epoch: header.descriptor.creation_fencing_epoch,
            evidence: SegmentEvidence::default(),
            commit_statement: None,
        };
        if let Some(key) = key {
            let mut statement = commit_statement_core(&manifest)?;
            statement.authenticate(Some(key))?;
            manifest.commit_statement = Some(statement);
        }
        let paths = self.check_unpublished()?;
        write_chunk_sidecar_atomic(&self.env, &paths.chunks, header.config.chunk_size, &leaves)?;
        write_index_atomic(&self.env, &paths.index, &self.index)?;
        write_manifest_v2_atomic(&self.env, &paths.manifest, &manifest)?;
        self.publish_sealed(paths)
    }

    /// Commit outstanding appends and require the file to match the accepted
    /// append state before any manifest bytes are derived from it.
    fn check_sealable(&mut self) -> VtopLogResult<()> {
        self.ensure_writable()?;
        // A sealed reader exposes its complete contents. Advance a durable
        // commit boundary first so sealing can never publish buffered records
        // that were not committed on this node.
        self.commit()?;
        let actual_file_bytes = self
            .file
            .len()
            .map_err(|source| io_error(&self.path, source))?;
        let actual_content_bytes =
            actual_file_bytes
                .checked_sub(self.header_len)
                .ok_or_else(|| LogError::Corrupt {
                    position: actual_file_bytes,
                    reason: "active segment is shorter than its validated header".to_owned(),
                })?;
        if actual_content_bytes != self.content_bytes {
            return Err(LogError::Corrupt {
                position: self.header_len + self.content_bytes,
                reason: "active segment length differs from accepted append state".to_owned(),
            });
        }
        Ok(())
    }

    fn check_unpublished(&self) -> VtopLogResult<SegmentPaths> {
        let paths = SegmentPaths::from_active(&self.path)?;
        if self
            .env
            .storage
            .exists(&paths.segment)
            .map_err(|source| io_error(&paths.segment, source))?
        {
            return Err(LogError::InvalidDescriptor(format!(
                "refusing to replace existing sealed segment {}",
                paths.segment.display()
            )));
        }
        Ok(paths)
    }

    fn publish_sealed(&mut self, paths: SegmentPaths) -> VtopLogResult<SegmentReader> {
        self.env
            .storage
            .rename(&self.path, &paths.segment)
            .map_err(|source| io_error(&self.path, source))?;
        // The file is sealed on disk from here, whatever fails next, so this
        // value says so too: it must never append to a sealed file, and its
        // path must name the file it still holds open.
        self.sealed = true;
        self.path = paths.segment.clone();
        sync_parent(self.env.storage.as_ref(), &paths.segment)?;
        SegmentReader::open_in(&self.env, paths.segment)
    }

    /// Make the records durable, and then the marker that says so.
    ///
    /// The marker gets its name only after the sync of the records AND the sync
    /// of its own bytes returned without an error. A name that is there before
    /// the records are would, after a power loss, vouch for bytes the disk does
    /// not have. The two syncs themselves may run beside each other
    /// ([`crate::marker_sync`]).
    fn persist_commit_boundary(
        &mut self,
        committed_offset: u64,
        content_bytes: u64,
    ) -> VtopLogResult<()> {
        let marker = SegmentPaths::from_active(&self.path)?.commit;
        let boundary = CommitBoundary {
            segment_id: self.header.segment_id(),
            committed_offset,
            content_bytes,
        };
        // Until all of it is done, so that a panic in here counts as a failure:
        // nobody can say then what reached the disk.
        self.poisoned = true;
        let marker_sync = self.marker_sync.clone();
        let new_records = committed_offset > self.committed_offset;
        match marker_sync
            .as_ref()
            .and_then(|log| Some((log, log.take(new_records)?)))
        {
            Some((log, mut thread)) => {
                let (committed, answered) =
                    self.sync_both_then_publish(&mut thread, &marker, boundary);
                if answered {
                    log.give_back(thread);
                }
                committed?;
            }
            None => {
                self.file
                    .sync_data()
                    .map_err(|source| io_error(&self.path, source))?;
                write_commit_boundary_atomic(&self.env, &marker, boundary)?;
            }
        }
        self.poisoned = false;
        Ok(())
    }

    /// The commit of [`Self::persist_commit_boundary`] with both syncs at the
    /// same time, and whether `thread` can be used again.
    fn sync_both_then_publish(
        &mut self,
        thread: &mut SyncThread,
        marker: &Path,
        boundary: CommitBoundary,
    ) -> (VtopLogResult<()>, bool) {
        let bytes = encode_commit_boundary(boundary);
        let (temporary, unsynced) = match write_temporary(&self.env, marker, &bytes) {
            Ok(written) => written,
            Err(error) => return (Err(error), true),
        };
        let (records, marker_synced) = thread.sync_both(unsynced, || self.file.sync_data());
        let answered = marker_synced.is_ok();
        let marker_synced = marker_synced.unwrap_or_else(|ended| Err(ended.into()));
        let synced = records
            .map_err(|source| io_error(&self.path, source))
            .and(marker_synced.map_err(|source| io_error(&temporary, source)));
        let committed = match synced {
            Ok(()) => publish_temporary(&self.env, &temporary, marker),
            Err(error) => {
                let _ = self.env.storage.remove_file(&temporary);
                Err(error)
            }
        };
        (committed, answered)
    }

    /// Commit with the syncs of `marker_sync` from now on. A tail hands it to
    /// its successor through the range that owns both.
    pub(crate) fn set_marker_sync(&mut self, marker_sync: SharedMarkerSync) {
        self.marker_sync = marker_sync;
    }

    fn ensure_writable(&self) -> VtopLogResult<()> {
        if self.sealed {
            return Err(LogError::AlreadySealed);
        }
        if self.poisoned {
            return Err(LogError::WriterPoisoned);
        }
        Ok(())
    }
}

pub struct SegmentReader {
    path: PathBuf,
    file: Box<dyn StorageFile>,
    header: AnyHeader,
    header_len: u64,
    manifest: AnyManifest,
    index: Vec<IndexEntry>,
}

impl SegmentReader {
    pub fn open(path: impl AsRef<Path>) -> VtopLogResult<Self> {
        Self::open_in(&Env::real(), path)
    }

    pub fn open_in(env: &Env, path: impl AsRef<Path>) -> VtopLogResult<Self> {
        check_sealed_segment(env, path.as_ref())?
            .into_unmended(env.storage.as_ref())
            .into_reader(env)
    }

    /// The v1 manifest.
    ///
    /// # Panics
    ///
    /// Panics on a v2 segment; use [`Self::manifest_v2`] there.
    pub fn manifest(&self) -> &SegmentManifest {
        match &self.manifest {
            AnyManifest::V1(manifest) => manifest,
            AnyManifest::V2(_) => panic!("manifest() is a v1 accessor; use manifest_v2()"),
        }
    }

    /// The v2 manifest, if this segment uses the v2 format.
    pub fn manifest_v2(&self) -> Option<&SegmentManifestV2> {
        match &self.manifest {
            AnyManifest::V1(_) => None,
            AnyManifest::V2(manifest) => Some(manifest),
        }
    }

    /// The v2 descriptor, if this segment uses the v2 format.
    pub fn descriptor_v2(&self) -> Option<&SegmentDescriptorV2> {
        match &self.header {
            AnyHeader::V1(_) => None,
            AnyHeader::V2(header) => Some(&header.descriptor),
        }
    }

    /// The v1 limits this sealed segment was written under. A sealed header
    /// is immutable — reconfiguring a range (#314) changes only headers put
    /// in front of the log — so this is exactly the contract its bytes were
    /// validated against.
    ///
    /// # Panics
    ///
    /// Panics on a v2 segment; use [`Self::config_v2`] there.
    pub fn config(&self) -> SegmentConfig {
        match &self.header {
            AnyHeader::V1(header) => header.config,
            AnyHeader::V2(_) => panic!("config() is a v1 accessor; use config_v2()"),
        }
    }

    /// The v2 limits, if this segment uses the v2 format.
    pub fn config_v2(&self) -> Option<SegmentConfigV2> {
        match &self.header {
            AnyHeader::V1(_) => None,
            AnyHeader::V2(header) => Some(header.config),
        }
    }

    pub fn format_version(&self) -> u16 {
        self.header.format_version()
    }

    /// Content bytes this sealed segment holds, format-independent (#429):
    /// the accounting a truncation or retention pass reports must not care
    /// which manifest recorded it.
    pub fn content_bytes(&self) -> u64 {
        match &self.manifest {
            AnyManifest::V1(manifest) => manifest.content_bytes,
            AnyManifest::V2(manifest) => manifest.content_bytes,
        }
    }

    /// This segment's identity, format-independent.
    ///
    /// Transfer requests name sealed segments by id rather than by offset or
    /// path (#270): an id is minted once and never reused, so a request that
    /// names one can never be silently satisfied by a different segment that
    /// later occupies the same offsets.
    pub fn segment_id(&self) -> Uuid {
        self.header.segment_id()
    }

    /// Where this sealed segment's primary file lives.
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Every file this sealed segment owns.
    ///
    /// A caller removing a segment must remove all of it: a leftover sidecar is
    /// an orphan, which discovery quarantines — so a partial delete turns a
    /// tidy-up into a range that refuses to open.
    pub fn paths(&self) -> VtopLogResult<Vec<PathBuf>> {
        let paths = SegmentPaths::from_segment(&self.path)?;
        Ok(vec![
            paths.segment,
            paths.index,
            paths.manifest,
            paths.commit,
            paths.chunks,
            paths.producers,
        ])
    }

    /// First offset this sealed segment holds.
    pub fn base_offset(&self) -> u64 {
        self.header.base_offset()
    }

    /// First offset it does NOT hold. Together with `base_offset` this is the
    /// half-open interval a reader routes against.
    pub fn next_offset(&self) -> u64 {
        self.manifest_next_offset()
    }

    fn manifest_next_offset(&self) -> u64 {
        match &self.manifest {
            AnyManifest::V1(manifest) => manifest.next_offset,
            AnyManifest::V2(manifest) => manifest.next_offset,
        }
    }

    /// A cursor binds progress to the sealed content root: the linear v1
    /// digest or the v2 chunk-tree root.
    pub fn cursor(&self, offset: u64) -> VtopLogResult<crate::SegmentCursor> {
        let next_offset = self.manifest_next_offset();
        if !(self.header.base_offset()..=next_offset).contains(&offset) {
            return Err(LogError::InvalidCursor(format!(
                "offset {offset} is outside segment interval {}..={}",
                self.header.base_offset(),
                next_offset
            )));
        }
        Ok(crate::SegmentCursor {
            topic: self.header.topic().to_owned(),
            topic_epoch: self.header.topic_epoch(),
            range_id: self.header.range_id(),
            range_generation: self.header.range_generation(),
            segment_id: self.header.segment_id(),
            segment_root: match &self.manifest {
                AnyManifest::V1(manifest) => manifest.blake3_root.clone(),
                AnyManifest::V2(manifest) => manifest.chunk_tree_root.clone(),
            },
            offset,
        })
    }

    pub fn fetch(
        &mut self,
        start_offset: u64,
        max_bytes: usize,
        max_records: usize,
    ) -> VtopLogResult<FetchBatch> {
        self.fetch_through(start_offset, max_bytes, max_records, u64::MAX)
    }

    /// Fetch visible at or below `high_watermark`.
    ///
    /// A sealed segment's own frontier is not the only bound that matters. When
    /// a range spans several segments the caller's watermark can fall INSIDE
    /// this one, and capping only at the manifest would return records above
    /// it — exposing data no quorum has acknowledged, which is the invariant
    /// every read path in this system exists to hold.
    pub fn fetch_through(
        &mut self,
        start_offset: u64,
        max_bytes: usize,
        max_records: usize,
        high_watermark: u64,
    ) -> VtopLogResult<FetchBatch> {
        let high_watermark = high_watermark.min(self.manifest_next_offset());
        fetch_from_file(
            self.file.as_mut(),
            &self.path,
            &self.header,
            self.header_len,
            &self.index,
            high_watermark,
            start_offset,
            max_bytes,
            max_records,
        )
    }
}

pub fn rebuild_index(path: impl AsRef<Path>) -> VtopLogResult<()> {
    rebuild_index_in(&Env::real(), path)
}

pub fn rebuild_index_in(env: &Env, path: impl AsRef<Path>) -> VtopLogResult<()> {
    let path = path.as_ref();
    let paths = SegmentPaths::from_segment(path)?;
    let mut file = env
        .storage
        .open(path, OpenMode::Read)
        .map_err(|source| io_error(path, source))?;
    let (header, header_len) = read_header_with_path(file.as_mut(), path)?;
    let inherited = read_producer_snapshot(env, &paths)?;
    let scan = scan_records(
        file.as_mut(),
        path,
        &header,
        header_len,
        None,
        false,
        &inherited,
    )?;
    write_index_atomic(env, &paths.index, &scan.index)
}

/// Rebuild the `.chunks` sidecar of a sealed v2 segment from its record
/// frames.
pub fn rebuild_chunk_index(path: impl AsRef<Path>) -> VtopLogResult<()> {
    rebuild_chunk_index_in(&Env::real(), path)
}

pub fn rebuild_chunk_index_in(env: &Env, path: impl AsRef<Path>) -> VtopLogResult<()> {
    let path = path.as_ref();
    let paths = SegmentPaths::from_segment(path)?;
    let mut file = env
        .storage
        .open(path, OpenMode::Read)
        .map_err(|source| io_error(path, source))?;
    let (header, header_len) = read_header_with_path(file.as_mut(), path)?;
    let AnyHeader::V2(v2_header) = &header else {
        return Err(LogError::InvalidDescriptor(
            "only v2 segments carry a chunk sidecar".to_owned(),
        ));
    };
    let chunk_size = v2_header.config.chunk_size;
    let inherited = read_producer_snapshot(env, &paths)?;
    let scan = scan_records(
        file.as_mut(),
        path,
        &header,
        header_len,
        None,
        false,
        &inherited,
    )?;
    let (leaves, _) = scan.accumulator.finalize();
    write_chunk_sidecar_atomic(env, &paths.chunks, chunk_size, &leaves)
}

/// Validate a sealed segment whose artifacts live at explicitly named paths,
/// and write its rebuildable sidecars (`.index`, and `.chunks` for v2) beside
/// them.
///
/// This is the transfer receiver's validation step (#270). The paths are
/// explicit because staged artifacts sit under temporary names that discovery
/// ignores — validation has to happen BEFORE the bytes get real names, or a
/// crash mid-validation would leave an unvalidated segment looking like a
/// sealed one. The checks are exactly the ones `SegmentReader::open_in`
/// performs, because "safe to rename into place" must mean nothing weaker
/// than "would open".
pub(crate) fn validate_sealed_and_rebuild_sidecars_at(
    env: &Env,
    paths: &SegmentPaths,
) -> VtopLogResult<()> {
    let mut file = env
        .storage
        .open(&paths.segment, OpenMode::Read)
        .map_err(|source| io_error(&paths.segment, source))?;
    let inherited = read_producer_snapshot(env, paths)?;
    let inspection = inspect_sealed_file_at(
        env.storage.as_ref(),
        file.as_mut(),
        &paths.segment,
        paths,
        &inherited,
    )?;
    if let (AnyManifest::V2(manifest), Some(leaves)) =
        (&inspection.manifest, &inspection.chunk_leaves)
    {
        write_chunk_sidecar_atomic(env, &paths.chunks, manifest.chunk_size, leaves)?;
    }
    write_index_atomic(env, &paths.index, &inspection.scan.index)
}

/// An active segment that was read up to its commit boundary and found valid.
/// Nothing was changed: what lies past the boundary is still there.
pub(crate) struct CheckedTail {
    path: PathBuf,
    inherited: crate::producer_snapshot::ProducerSnapshot,
    inspection: ActiveFileInspection,
}

impl CheckedTail {
    pub(crate) fn summary(&self) -> SegmentInspection {
        let inspection = &self.inspection;
        SegmentInspection {
            descriptor: inspection.header.v1_descriptor_view(),
            format_version: inspection.header.format_version(),
            record_count: inspection.scan.records,
            next_offset: inspection.scan.next_offset,
            content_bytes: inspection.scan.valid_end - inspection.header_len,
            sealed_content_root: None,
        }
    }
}

pub(crate) fn check_active_segment(env: &Env, path: &Path) -> VtopLogResult<CheckedTail> {
    let paths = SegmentPaths::from_active(path)?;
    let inherited = read_producer_snapshot(env, &paths)?;
    let mut file = env
        .storage
        .open(path, OpenMode::Read)
        .map_err(|source| io_error(path, source))?;
    let inspection = inspect_active_file(env.storage.as_ref(), file.as_mut(), path, &inherited)?;
    Ok(CheckedTail {
        path: path.to_path_buf(),
        inherited,
        inspection,
    })
}

/// A sealed segment whose whole file was read and found valid. The file stays
/// open, so the one served later is the one that was checked. Nothing was
/// changed.
pub(crate) struct CheckedSegment {
    paths: SegmentPaths,
    file: Box<dyn StorageFile>,
    inspection: SealedFileInspection,
}

pub(crate) fn check_sealed_segment(env: &Env, path: &Path) -> VtopLogResult<CheckedSegment> {
    let paths = SegmentPaths::from_segment(path)?;
    let mut file = env
        .storage
        .open(path, OpenMode::Read)
        .map_err(|source| io_error(path, source))?;
    let inherited = read_producer_snapshot(env, &paths)?;
    let inspection = inspect_sealed_file(env.storage.as_ref(), file.as_mut(), path, &inherited)?;
    Ok(CheckedSegment {
        paths,
        file,
        inspection,
    })
}

impl CheckedSegment {
    pub(crate) fn summary(&self) -> SegmentInspection {
        let inspection = &self.inspection;
        SegmentInspection {
            descriptor: inspection.header.v1_descriptor_view(),
            format_version: inspection.header.format_version(),
            record_count: inspection.scan.records,
            next_offset: inspection.scan.next_offset,
            content_bytes: inspection.scan.valid_end - inspection.header_len,
            sealed_content_root: Some(match &inspection.manifest {
                AnyManifest::V1(manifest) => manifest.blake3_root.clone(),
                AnyManifest::V2(manifest) => manifest.chunk_tree_root.clone(),
            }),
        }
    }

    /// Compare the rebuildable sidecars with what the scan derived, and keep
    /// of the scan only what a reader needs. An opener holds one of these for
    /// each segment until the last one is read, so the producer states, and
    /// the chunk leaves of a sidecar that is as it should be, go here.
    ///
    /// The `.chunks` sidecar is a rebuildable cache, exactly like the sparse
    /// index: the manifest root is the authority and the scan already proved
    /// the segment folds to it.
    pub(crate) fn into_unmended(self, storage: &dyn Storage) -> UnmendedReader {
        let Self {
            paths,
            file,
            inspection,
        } = self;
        let chunks = match (&inspection.manifest, inspection.chunk_leaves) {
            (AnyManifest::V2(manifest), Some(leaves)) => {
                match read_chunk_sidecar(storage, &paths.chunks) {
                    Ok((chunk_size, stored))
                        if chunk_size == manifest.chunk_size && stored == leaves =>
                    {
                        None
                    }
                    Ok(_) | Err(_) => Some((manifest.chunk_size, leaves)),
                }
            }
            _ => None,
        };
        let index = inspection.scan.index;
        let index_is_stale =
            !matches!(read_index(storage, &paths.index), Ok(stored) if stored == index);
        UnmendedReader {
            reader: SegmentReader {
                path: paths.segment.clone(),
                file,
                header: inspection.header,
                header_len: inspection.header_len,
                manifest: inspection.manifest,
                index,
            },
            paths,
            chunks,
            index_is_stale,
        }
    }
}

/// A checked sealed segment that is ready to serve but for its sidecars, which
/// may have to be written again. Discovery writes nothing, so that is left to
/// the one who opens the range, once the whole range is known to be good.
pub(crate) struct UnmendedReader {
    reader: SegmentReader,
    paths: SegmentPaths,
    /// The `.chunks` sidecar to write, if the stored one is missing or wrong.
    chunks: Option<(u32, Vec<blake3::Hash>)>,
    index_is_stale: bool,
}

impl UnmendedReader {
    pub(crate) fn base_offset(&self) -> u64 {
        self.reader.base_offset()
    }

    pub(crate) fn into_reader(self, env: &Env) -> VtopLogResult<SegmentReader> {
        if let Some((chunk_size, leaves)) = &self.chunks {
            write_chunk_sidecar_atomic(env, &self.paths.chunks, *chunk_size, leaves)?;
        }
        if self.index_is_stale {
            write_index_atomic(env, &self.paths.index, &self.reader.index)?;
        }
        Ok(self.reader)
    }
}

fn inspect_active_file(
    storage: &dyn Storage,
    file: &mut dyn StorageFile,
    path: &Path,
    inherited: &crate::producer_snapshot::ProducerSnapshot,
) -> VtopLogResult<ActiveFileInspection> {
    let paths = SegmentPaths::from_active(path)?;
    let (header, header_len) = read_header_with_path(file, path)?;
    // A missing marker is ambiguous: the file may contain acknowledged Fsync
    // appends whose boundary sidecar was deleted. Inspection and recovery must
    // never manufacture a boundary or promote the surviving bytes.
    let boundary = read_commit_boundary(storage, &paths.commit)?;
    if boundary.segment_id != header.segment_id() {
        return Err(LogError::CommitBoundaryMismatch(
            "segment id differs from the active segment header".to_owned(),
        ));
    }
    let committed_end = header_len
        .checked_add(boundary.content_bytes)
        .ok_or_else(|| {
            LogError::CommitBoundaryMismatch("committed byte length overflows".to_owned())
        })?;
    let actual_len = file.len().map_err(|source| io_error(path, source))?;
    if committed_end > actual_len {
        return Err(LogError::CommitBoundaryMismatch(format!(
            "committed byte end {committed_end} exceeds file length {actual_len}"
        )));
    }
    let scan = scan_records(
        file,
        path,
        &header,
        header_len,
        Some(committed_end),
        false,
        inherited,
    )?;
    if scan.next_offset != boundary.committed_offset
        || scan.valid_end != committed_end
        || scan.valid_end - header_len != boundary.content_bytes
    {
        return Err(LogError::CommitBoundaryMismatch(
            "offset or byte boundary does not end on the validated record frontier".to_owned(),
        ));
    }
    Ok(ActiveFileInspection {
        header,
        header_len,
        actual_len,
        scan,
    })
}

fn inspect_sealed_file(
    storage: &dyn Storage,
    file: &mut dyn StorageFile,
    path: &Path,
    inherited: &crate::producer_snapshot::ProducerSnapshot,
) -> VtopLogResult<SealedFileInspection> {
    let paths = SegmentPaths::from_segment(path)?;
    inspect_sealed_file_at(storage, file, path, &paths, inherited)
}

/// [`inspect_sealed_file`] against explicitly named sibling paths.
///
/// Split out for the transfer receiver (#270): staged artifacts live under
/// temporary names discovery ignores, so their siblings cannot be derived
/// from a `.segment` stem — but the validation must be exactly the one a real
/// open performs, or "validated then renamed" would mean less than "opened".
fn inspect_sealed_file_at(
    storage: &dyn Storage,
    file: &mut dyn StorageFile,
    path: &Path,
    paths: &SegmentPaths,
    inherited: &crate::producer_snapshot::ProducerSnapshot,
) -> VtopLogResult<SealedFileInspection> {
    let (header, header_len) = read_header_with_path(file, path)?;
    let mut scan = scan_records(file, path, &header, header_len, None, false, inherited)?;
    let manifest_bytes = storage
        .read(&paths.manifest)
        .map_err(|source| io_error(&paths.manifest, source))?;
    match &header {
        AnyHeader::V1(v1_header) => {
            let manifest: SegmentManifest =
                serde_json::from_slice(&manifest_bytes).map_err(|error| {
                    LogError::ManifestMismatch(format!("cannot decode manifest: {error}"))
                })?;
            if manifest_bytes != canonical_manifest_bytes(&manifest)? {
                return Err(LogError::ManifestMismatch(
                    "manifest is not in canonical VTOP JSON encoding".to_owned(),
                ));
            }
            validate_manifest(&manifest, v1_header, &scan, header_len)?;
            Ok(SealedFileInspection {
                header,
                header_len,
                scan,
                manifest: AnyManifest::V1(Box::new(manifest)),
                chunk_leaves: None,
            })
        }
        AnyHeader::V2(v2_header) => {
            let manifest: SegmentManifestV2 =
                serde_json::from_slice(&manifest_bytes).map_err(|error| {
                    LogError::ManifestMismatch(format!("cannot decode manifest: {error}"))
                })?;
            if manifest_bytes != canonical_manifest_v2_bytes(&manifest)? {
                return Err(LogError::ManifestMismatch(
                    "manifest is not in canonical VTOP JSON encoding".to_owned(),
                ));
            }
            let accumulator = std::mem::replace(
                &mut scan.accumulator,
                ContentAccumulator::V1(Box::new(blake3::Hasher::new())),
            );
            let (leaves, root) = accumulator.finalize();
            validate_manifest_v2(&manifest, v2_header, &scan, header_len, &leaves, &root)?;
            Ok(SealedFileInspection {
                header,
                header_len,
                scan,
                manifest: AnyManifest::V2(Box::new(manifest)),
                chunk_leaves: Some(leaves),
            })
        }
    }
}

enum SequenceDecision {
    Append,
    Duplicate(u64),
}

/// Reject an epoch older than the newest one this segment has observed for
/// the producer. A duplicate retry is recognized before this check runs, so
/// already-persisted old-epoch records still return their original offsets.
fn validate_epoch_not_fenced(latest_epoch: Option<u64>, record: &LogRecord) -> VtopLogResult<()> {
    if let Some(latest_epoch) = latest_epoch {
        if record.producer_epoch < latest_epoch {
            return Err(LogError::ProducerFenced {
                producer_id: record.producer_id,
                latest_epoch,
                actual_epoch: record.producer_epoch,
            });
        }
    }
    Ok(())
}

/// Lowest sequence whose idempotency is still verifiable for a producer
/// state whose newest accepted sequence is `latest_sequence`.
fn sequence_window_floor(latest_sequence: u64) -> u64 {
    latest_sequence.saturating_sub(PRODUCER_SEQUENCE_WINDOW - 1)
}

/// Evict every remembered sequence below the retry window floor; O(evicted).
fn evict_below_window(seen: &mut BTreeMap<u64, SeenRecord>, latest_sequence: u64) {
    let floor = sequence_window_floor(latest_sequence);
    if floor > 0 {
        *seen = seen.split_off(&floor);
    }
}

/// Keep only a producer's newest [`PRODUCER_SEQUENCE_WINDOW`] remembered
/// records, counted across its epochs (#727).
///
/// Bounded per epoch alone, the window of every epoch a producer ever used
/// stayed, in memory and in the `.producers` sidecar of every segment after
/// it, so a producer that reconnects under a new epoch each hour made a
/// retained range grow without end. An older epoch cannot append again, and
/// the records it can still be asked about are those a retransmission reaches
/// back to, which the window counts the same way whichever epoch wrote them.
///
/// An epoch's summary (first and latest sequence, record count) stays: every
/// sealed manifest restates it. What is kept depends on the producer's records
/// alone, never on where a segment began, so every replica and every restart
/// keeps the same. Inside one append group the bound applies only at its end:
/// an older epoch's record that the group's own records push out is still
/// answered `Duplicate`, with its right offset.
///
/// The walk ends at the epoch where the count is full. That is a few steps for
/// ordinary sessions, and at most one per remembered record.
fn bound_producer_window(states: &mut ProducerStates, producer_id: Uuid) {
    let mut room = PRODUCER_SEQUENCE_WINDOW as usize;
    // Newest epoch first. Epochs only rise in a log, so that is newest record
    // first as well.
    for state in states
        .range_mut((producer_id, 0)..=(producer_id, u64::MAX))
        .rev()
        .map(|(_, state)| state)
    {
        if room == 0 && state.seen.is_empty() {
            // Emptied by an earlier pass, and everything older with it.
            break;
        }
        while state.seen.len() > room {
            state.seen.pop_first();
        }
        room -= state.seen.len();
    }
}

/// The error for a record whose idempotency can no longer be checked: its
/// producer and epoch are known, and its sequence is older than what is
/// remembered of them.
fn sequence_forgotten(record: &LogRecord, state: &ProducerState) -> Option<LogError> {
    let window_floor = match state.seen.first_key_value() {
        Some((oldest, _)) => *oldest,
        None => state.latest_sequence.saturating_add(1),
    };
    (record.sequence < window_floor).then_some(LogError::SequenceBelowWindow {
        producer_id: record.producer_id,
        producer_epoch: record.producer_epoch,
        sequence: record.sequence,
        window_floor,
    })
}

/// What is remembered of a record's sequence under its producer and epoch:
/// a duplicate, a conflict, or that it is too old to tell, which is refused
/// rather than guessed at. `None` for a sequence not reached yet.
fn recall_sequence(
    state: &ProducerState,
    record: &LogRecord,
    hash: blake3::Hash,
) -> Option<VtopLogResult<SequenceDecision>> {
    match state.seen.get(&record.sequence) {
        Some(seen) if hash == seen.content_hash => {
            Some(Ok(SequenceDecision::Duplicate(seen.offset)))
        }
        Some(_) => Some(Err(LogError::SequenceConflict {
            producer_id: record.producer_id,
            sequence: record.sequence,
        })),
        None => sequence_forgotten(record, state).map(Err),
    }
}

fn sequence_below_window(record: &LogRecord, latest_sequence: u64) -> Option<LogError> {
    let window_floor = sequence_window_floor(latest_sequence);
    (record.sequence < window_floor).then_some(LogError::SequenceBelowWindow {
        producer_id: record.producer_id,
        producer_epoch: record.producer_epoch,
        sequence: record.sequence,
        window_floor,
    })
}

fn validate_sequence(
    states: &ProducerStates,
    epochs: &HashMap<Uuid, u64>,
    record: &LogRecord,
    hash: blake3::Hash,
) -> VtopLogResult<SequenceDecision> {
    let key = (record.producer_id, record.producer_epoch);
    if let Some(decision) = states
        .get(&key)
        .and_then(|state| recall_sequence(state, record, hash))
    {
        return decision;
    }
    validate_epoch_not_fenced(epochs.get(&record.producer_id).copied(), record)?;
    let Some(state) = states.get(&key) else {
        return if record.sequence == 0 {
            Ok(SequenceDecision::Append)
        } else {
            Err(LogError::FirstSequence {
                producer_id: record.producer_id,
                actual: record.sequence,
            })
        };
    };
    let expected = state
        .latest_sequence
        .checked_add(1)
        .ok_or(LogError::SequenceGap {
            producer_id: record.producer_id,
            expected: u64::MAX,
            actual: record.sequence,
        })?;
    if record.sequence != expected {
        return Err(LogError::SequenceGap {
            producer_id: record.producer_id,
            expected,
            actual: record.sequence,
        });
    }
    Ok(SequenceDecision::Append)
}

fn validate_sequence_with_delta(
    states: &ProducerStates,
    epochs: &HashMap<Uuid, u64>,
    deltas: &HashMap<ProducerKey, ProducerDelta>,
    epoch_deltas: &HashMap<Uuid, u64>,
    record: &LogRecord,
    hash: blake3::Hash,
) -> VtopLogResult<SequenceDecision> {
    let key = (record.producer_id, record.producer_epoch);
    if let Some(seen) = deltas
        .get(&key)
        .and_then(|delta| delta.seen.get(&record.sequence))
    {
        return if hash == seen.content_hash {
            Ok(SequenceDecision::Duplicate(seen.offset))
        } else {
            Err(LogError::SequenceConflict {
                producer_id: record.producer_id,
                sequence: record.sequence,
            })
        };
    }
    // Honor the group's prospective window floor before consulting the base
    // map: earlier records in this group may have advanced the frontier past
    // sequences the base map still remembers, and those entries are evicted
    // when the group merges. Answering "duplicate" from doomed memory would
    // make the decision depend on where the group boundary fell.
    if let Some(delta) = deltas.get(&key) {
        if let Some(error) = sequence_below_window(record, delta.latest_sequence) {
            return Err(error);
        }
    }
    if let Some(decision) = states
        .get(&key)
        .and_then(|state| recall_sequence(state, record, hash))
    {
        return decision;
    }

    validate_epoch_not_fenced(
        epoch_deltas
            .get(&record.producer_id)
            .or_else(|| epochs.get(&record.producer_id))
            .copied(),
        record,
    )?;
    let latest = deltas
        .get(&key)
        .map(|delta| delta.latest_sequence)
        .or_else(|| states.get(&key).map(|state| state.latest_sequence));
    let Some(latest) = latest else {
        return if record.sequence == 0 {
            Ok(SequenceDecision::Append)
        } else {
            Err(LogError::FirstSequence {
                producer_id: record.producer_id,
                actual: record.sequence,
            })
        };
    };
    let expected = latest.checked_add(1).ok_or(LogError::SequenceGap {
        producer_id: record.producer_id,
        expected: u64::MAX,
        actual: record.sequence,
    })?;
    if record.sequence != expected {
        return Err(LogError::SequenceGap {
            producer_id: record.producer_id,
            expected,
            actual: record.sequence,
        });
    }
    Ok(SequenceDecision::Append)
}

fn remember_pending_sequence(
    deltas: &mut HashMap<ProducerKey, ProducerDelta>,
    epoch_deltas: &mut HashMap<Uuid, u64>,
    record: &LogRecord,
    offset: u64,
    content_hash: blake3::Hash,
) {
    let latest_epoch = epoch_deltas
        .entry(record.producer_id)
        .or_insert(record.producer_epoch);
    *latest_epoch = (*latest_epoch).max(record.producer_epoch);
    deltas
        .entry((record.producer_id, record.producer_epoch))
        .and_modify(|delta| {
            delta.latest_sequence = record.sequence;
            delta.record_count += 1;
            delta.seen.insert(
                record.sequence,
                SeenRecord {
                    offset,
                    content_hash,
                },
            );
            evict_below_window(&mut delta.seen, record.sequence);
        })
        .or_insert_with(|| ProducerDelta {
            latest_sequence: record.sequence,
            first_sequence: record.sequence,
            record_count: 1,
            seen: BTreeMap::from([(
                record.sequence,
                SeenRecord {
                    offset,
                    content_hash,
                },
            )]),
        });
}

fn merge_producer_deltas(
    states: &mut ProducerStates,
    epochs: &mut HashMap<Uuid, u64>,
    deltas: HashMap<ProducerKey, ProducerDelta>,
    epoch_deltas: HashMap<Uuid, u64>,
) {
    for (producer_id, epoch) in &epoch_deltas {
        let latest = epochs.entry(*producer_id).or_insert(*epoch);
        *latest = (*latest).max(*epoch);
    }
    for (key, delta) in deltas {
        let ProducerDelta {
            latest_sequence,
            first_sequence,
            record_count,
            seen,
        } = delta;
        if let Some(state) = states.get_mut(&key) {
            state.latest_sequence = latest_sequence;
            state.first_sequence = state.first_sequence.min(first_sequence);
            state.record_count += record_count;
            state.seen.extend(seen);
            evict_below_window(&mut state.seen, latest_sequence);
        } else {
            states.insert(
                key,
                ProducerState {
                    latest_sequence,
                    first_sequence,
                    record_count,
                    seen,
                },
            );
        }
    }
    for producer_id in epoch_deltas.into_keys() {
        bound_producer_window(states, producer_id);
    }
}

/// Read the frontier a segment inherited, if it has one.
///
/// Absent is not an error: a range's FIRST segment inherits nothing, and every
/// range that existed before rolling is exactly that. An empty frontier is what
/// the scan used to assume unconditionally, so this is backward compatible by
/// construction.
pub(crate) fn read_producer_snapshot(
    env: &Env,
    paths: &SegmentPaths,
) -> VtopLogResult<crate::producer_snapshot::ProducerSnapshot> {
    if !env
        .storage
        .exists(&paths.producers)
        .map_err(|source| io_error(&paths.producers, source))?
    {
        return Ok(crate::producer_snapshot::ProducerSnapshot::default());
    }
    let bytes = env
        .storage
        .read(&paths.producers)
        .map_err(|source| io_error(&paths.producers, source))?;
    crate::producer_snapshot::ProducerSnapshot::decode(&bytes)
}

/// Filename stem for the segment beginning at `base_offset`.
///
/// Rolling needs distinct stems. `seal` renames `{stem}.active` to
/// `{stem}.segment` and refuses to overwrite an existing one, so a range that
/// rolled twice under a fixed stem would collide on the second seal — which is
/// why a range has been one file that grows forever.
///
/// Zero-padded to 20 digits so lexical order matches numeric order: discovery
/// sorts paths as strings, and `range-9` sorting after `range-10` would present
/// a range's segments out of order once it passed its tenth roll.
pub fn segment_stem(base_offset: u64) -> String {
    format!("range-{base_offset:020}")
}

/// Seal `active` and open its successor at the offset where it ended.
///
/// This is what makes a range a SEQUENCE of segments rather than one file, and
/// it is the prerequisite for everything needing an immutable prefix:
/// transferring a segment to repair a replica, retention, and naming the
/// segments either side of a leadership transition.
///
/// The successor inherits the predecessor's limits and lineage, takes a fresh
/// segment id, and begins at the predecessor's `next_offset` — contiguous,
/// because discovery rejects overlapping intervals and a gap is unreadable.
///
/// # The sidecar is written BEFORE the successor exists
///
/// Producer sequences belong to the range; validation of them is per segment.
/// So the successor must carry the frontier it inherited, durably, or a scan of
/// it during recovery re-derives producer state from its own bytes and rejects
/// every sequence that began in its predecessor.
///
/// Ordering is deliberate at both steps. The predecessor is sealed before the
/// successor is created: a crash between them leaves a sealed segment and no
/// active one, which reads as a range whose tail is closed — recoverable by
/// opening a new active at its end. The reverse leaves two active segments,
/// which discovery quarantines as `MultipleActiveSegments`, because it cannot
/// know which one a writer was using.
///
/// And the sidecar is written before the successor's own file, so a successor
/// never exists without the frontier that makes it readable.
pub fn roll_in(
    env: &Env,
    active: ActiveSegment,
    successor_id: Uuid,
) -> VtopLogResult<(SegmentReader, ActiveSegment)> {
    let mut active = active;
    roll_in_with(env, &mut active, successor_id, None)
}

/// A successor configuration for a reconfiguring roll (#314), in the format
/// of the tail it replaces. Pre-validated by the caller UNDER THAT FORMAT'S
/// RULES — validation cannot live here, because by the time this is applied
/// the predecessor is already sealed, and a refusal at that point leaves the
/// range with no tail.
#[derive(Clone, Copy, Debug)]
pub(crate) enum SuccessorConfig {
    V1(SegmentConfig),
    V2(SegmentConfigV2),
}

/// `roll_in`, with the successor's limits optionally replaced (#314).
///
/// The override changes ONLY the config the successor's header records; the
/// descriptor, format, producer frontier and sidecar handling are byte-for-
/// byte the inheritance path, because the one subtle part of rolling — the
/// CLONED-not-taken producer maps below — must not exist twice.
///
/// The predecessor is BORROWED, not consumed (#881): on success the caller
/// drops it for the successor; on failure the caller still holds it, either
/// unchanged (the seal failed before its rename) or sealed and still
/// readable (a step after the rename failed), so a range never loses its
/// tail to a failed roll. See [`ActiveSegment::seal_in_place`].
pub(crate) fn roll_in_with(
    env: &Env,
    active: &mut ActiveSegment,
    successor_id: Uuid,
    config_override: Option<SuccessorConfig>,
) -> VtopLogResult<(SegmentReader, ActiveSegment)> {
    // A mismatched override is a programming error in the caller, refused
    // BEFORE the seal below makes the range tail-less.
    match (&config_override, active.header.format_version()) {
        (None, _)
        | (Some(SuccessorConfig::V1(_)), FORMAT_VERSION)
        | (Some(SuccessorConfig::V2(_)), FORMAT_VERSION_V2) => {}
        (Some(_), version) => {
            return Err(LogError::InvalidConfig(format!(
                "the successor config's format does not match the tail's format v{version}"
            )));
        }
    }
    let directory = active
        .path
        .parent()
        .unwrap_or_else(|| Path::new("."))
        .to_path_buf();
    let base_offset = active.next_offset();
    let successor_path = directory.join(format!("{}.active", segment_stem(base_offset)));
    // A successor sharing its predecessor's stem would share every sidecar with
    // it, and `seal` would then refuse the NEXT roll because the target name is
    // taken. Reachable two ways: rolling a segment that holds nothing (its
    // next_offset equals its base), and rolling one whose file was already named
    // for the offset it ends at.
    if successor_path == active.path {
        return Err(LogError::InvalidDescriptor(format!(
            "rolling {} would reuse its own name: it ends at offset {base_offset}, where its \
             successor must begin",
            active.path.display()
        )));
    }
    let successor_paths = SegmentPaths::from_active(&successor_path)?;

    let v2 =
        active
            .descriptor_v2()
            .cloned()
            .zip(active.config_v2())
            .map(|(mut descriptor, config)| {
                descriptor.segment_id = successor_id;
                descriptor.base_offset = base_offset;
                let config = match config_override {
                    Some(SuccessorConfig::V2(replacement)) => replacement,
                    _ => config,
                };
                (descriptor, config)
            });
    let v1 = if v2.is_none() {
        let mut descriptor = active.descriptor().clone();
        descriptor.segment_id = successor_id;
        descriptor.base_offset = base_offset;
        let config = match config_override {
            Some(SuccessorConfig::V1(replacement)) => replacement,
            _ => active.config(),
        };
        Some((descriptor, config))
    } else {
        None
    };

    let frontier = snapshot_of(&active.producer_states, &active.producer_epochs);
    let inherited = frontier.clone();
    // CLONED, not taken. `seal_v2` derives the sealed manifest's producer
    // summary from these maps, so emptying them first produced a manifest that
    // disagreed with the segment's own records and every v2 roll failed with
    // `ManifestMismatch`. The v1 path does not read them, which is why tests
    // covering only v1 said this worked.
    let states = active.producer_states.clone();
    let epochs = active.producer_epochs.clone();

    let intent = directory.join(ROLL_INTENT_FILE);
    write_roll_intent(env, &intent, active.header.segment_id(), base_offset)?;
    let sealed = active.seal_in_place()?;
    if !frontier.is_empty() {
        write_atomic(env, &successor_paths.producers, &frontier.encode()?)?;
    }
    let mut successor = match (v1, v2) {
        (Some((descriptor, config)), _) => {
            ActiveSegment::create_in(env, &successor_path, descriptor, config)?
        }
        (_, Some((descriptor, config))) => {
            ActiveSegment::create_v2_in(env, &successor_path, descriptor, config)?
        }
        (None, None) => unreachable!("a segment is either v1 or v2"),
    };
    // In memory as well as on disk: the successor serves appends immediately,
    // before anything re-reads the sidecar.
    successor.producer_states = states;
    successor.producer_epochs = epochs;
    successor.inherited = inherited;
    remove_roll_intent(env, &intent)?;
    Ok((sealed, successor))
}

/// Say, before the tail is sealed, that a successor is about to follow it.
fn write_roll_intent(
    env: &Env,
    intent: &Path,
    sealing: Uuid,
    successor_base: u64,
) -> VtopLogResult<()> {
    write_atomic(
        env,
        intent,
        &RollIntent {
            sealing,
            successor_base,
        }
        .encode(),
    )
}

/// Take the marker away once the successor can hold records.
///
/// The directory is not synced for it. The first append the successor commits
/// syncs it, so no acknowledged record ever exists beside a marker that a
/// power loss can bring back.
pub(crate) fn remove_roll_intent(env: &Env, intent: &Path) -> VtopLogResult<()> {
    if env
        .storage
        .exists(intent)
        .map_err(|source| io_error(intent, source))?
    {
        env.storage
            .remove_file(intent)
            .map_err(|source| io_error(intent, source))?;
    }
    Ok(())
}

/// The placeholder id the torn-classification template is encoded with —
/// distinctive so its 36-byte hyphenated span can be located inside the
/// template JSON and excluded from the prefix comparison: a legitimate
/// successor mints its own id there, and every other descriptor byte is
/// deterministic from the sealed predecessor.
const TORN_TEMPLATE_ID: Uuid = Uuid::from_u128(0xF0F0_F0F0_F0F0_F0F0_F0F0_F0F0_F0F0_F0F0);

/// Whether `candidate` is consistent with being a torn PREFIX of the
/// `template` successor header (#410): every available byte must agree
/// with the template wherever the template is deterministic — the magic,
/// and the descriptor JSON up to the config boundary — with the 4-byte
/// length field (config-dependent) and the segment-id span (the
/// successor's own fixed-width choice) excluded. A torn write can only
/// ever be a prefix of a real header, so any divergence in those regions
/// proves the file is something else — a foreign artifact to quarantine,
/// never to delete.
/// The claim's admissible interval, both ends derived from the VALIDATOR
/// (#410, review round ten): the smallest json a config it accepts can
/// produce, and the largest — every field at its ceiling, which validates
/// by construction since the ceilings are mutually consistent. A claim
/// outside this interval names a json no successor of this range ever
/// encoded, whatever the codec's raw MAX_HEADER_BYTES would tolerate.
struct TornClaimBounds {
    min_valid_json_len: usize,
    max_valid_json_len: usize,
}

/// How many digits beyond the template's one-per-field narrowest ANY valid
/// completion of the observed runs must carry (#410, review round ten): a
/// closed value contributes its own width, an open run its smallest
/// spelled continuation at or above the chain's floor, and an unobserved
/// field the width of its forced minimum — the validator's chain (group at
/// least the record plus frame overhead, segment at least the group, the
/// v2 chunk at least its band's floor) propagates through whichever of
/// those is in play. Under-approximation is the sound direction here: this
/// feeds a `claim >= minimum` refusal, so any shortfall in the estimate
/// only widens what is accepted, never deletes a genuine prefix.
fn forced_extra_digits(sealed: &AnyHeader, runs: &[(u128, bool)]) -> usize {
    fn digits(value: u128) -> usize {
        value.to_string().len()
    }
    /// The smallest continuation of `observed` at or above `floor`, as
    /// (value, digits): appending zeros yields the smallest continuation of
    /// each length, and a lone zero admits no continuation at all.
    fn min_continuation(observed: u128, floor: u128) -> (u128, usize) {
        if observed == 0 {
            return (0, 1);
        }
        // A width admits the floor when its LARGEST spelling of the prefix
        // reaches it — 9 continues to 93 at width two, even though the
        // width's smallest continuation (90) sits below 93. Judging widths
        // by their smallest continuation overshot by a digit and deleted
        // genuine prefixes of exactly the minimal valid config.
        let mut width = digits(observed);
        let mut smallest_of_width = observed;
        let mut largest_of_width = observed;
        while largest_of_width < floor {
            smallest_of_width = smallest_of_width.saturating_mul(10);
            largest_of_width = largest_of_width.saturating_mul(10).saturating_add(9);
            width += 1;
        }
        (smallest_of_width.max(floor), width)
    }
    fn resolve(runs: &[(u128, bool)], at: usize, floor: u128) -> (u128, usize) {
        match runs.get(at) {
            Some((value, true)) => (*value, digits(*value)),
            Some((value, false)) => min_continuation(*value, floor),
            None => (floor, digits(floor)),
        }
    }
    let (overhead, chunk_floor) = match sealed {
        AnyHeader::V1(_) => (crate::types::RECORD_FRAME_OVERHEAD_BYTES as u128, None),
        AnyHeader::V2(_) => (
            crate::codec_v2::RECORD_FRAME_OVERHEAD_BYTES_V2 as u128,
            Some(crate::types::MIN_CHUNK_SIZE_BYTES as u128),
        ),
    };
    let (record, record_width) = resolve(runs, 0, 1);
    let group_floor = record.saturating_add(overhead).max(1);
    let (group, group_width) = resolve(runs, 1, group_floor);
    let (_, segment_width) = resolve(runs, 2, group.max(1));
    let (_, records_width) = resolve(runs, 3, 1);
    let (_, stride_width) = resolve(runs, 4, 1);
    // The chunk's widths come from its attainable powers of two (review,
    // round twelve), not from a plain floor: an open "6" reaches 65536 at
    // five digits, and nothing else in the band spells it.
    let chunk_width = if chunk_floor.is_some() {
        chunk_width_bounds(runs.get(5)).0 - 1
    } else {
        0
    };
    (record_width - 1)
        + (group_width - 1)
        + (segment_width - 1)
        + (records_width - 1)
        + (stride_width - 1)
        + chunk_width
}

/// The chunk field's digit widths over its ATTAINABLE values (#410,
/// review round twelve): a chunk size is one of the nine powers of two in
/// its band, so an open run's admissible widths come from the powers that
/// spell the observed digits as a prefix — not from every number under
/// the ceiling. `None` when nothing in the band spells the prefix, which
/// the extendability judge refuses on its own; width bounds then fall
/// back to the observed width, keeping this a pure width question.
fn chunk_width_bounds(run: Option<&(u128, bool)>) -> (usize, usize) {
    let band: Vec<u128> = {
        let mut powers = Vec::new();
        let mut chunk = crate::types::MIN_CHUNK_SIZE_BYTES as u128;
        while chunk <= crate::types::MAX_CHUNK_SIZE_BYTES as u128 {
            powers.push(chunk);
            chunk *= 2;
        }
        powers
    };
    match run {
        None => (
            band.first().map_or(1, |p| p.to_string().len()),
            band.last().map_or(1, |p| p.to_string().len()),
        ),
        Some((value, true)) => {
            let width = value.to_string().len();
            (width, width)
        }
        Some((value, false)) => {
            let spelled = value.to_string();
            let widths: Vec<usize> = band
                .iter()
                .map(|p| p.to_string())
                .filter(|p| p.starts_with(&spelled))
                .map(|p| p.len())
                .collect();
            match (widths.iter().min(), widths.iter().max()) {
                (Some(&narrow), Some(&wide)) => (narrow, wide),
                _ => (spelled.len(), spelled.len()),
            }
        }
    }
}

/// The mirror bound (#410, review round eleven): the MOST digits any valid
/// completion of the observed runs can carry — closed values are exact,
/// an open run contributes its widest continuation under the field's
/// ceiling, and an unseen field the ceiling's own width. Feeds a
/// `claim <= maximum` refusal, so over-approximation is the sound
/// direction: a generous estimate only widens what is accepted.
fn widest_extra_digits(sealed: &AnyHeader, runs: &[(u128, bool)]) -> usize {
    fn digits(value: u128) -> usize {
        value.to_string().len()
    }
    fn resolve(runs: &[(u128, bool)], at: usize, ceiling: u128) -> usize {
        match runs.get(at) {
            Some((value, true)) => digits(*value),
            Some((value, false)) => continuation_range(*value, ceiling)
                .map_or(digits(*value), |(_, widest)| digits(widest)),
            None => digits(ceiling),
        }
    }
    let chunk = match sealed {
        AnyHeader::V1(_) => 0,
        // The chunk's widest width comes from its attainable powers of two
        // (review, round twelve), not from every number under the ceiling.
        AnyHeader::V2(_) => chunk_width_bounds(runs.get(5)).1 - 1,
    };
    (resolve(runs, 0, u128::from(crate::types::MAX_RECORD_BYTES)) - 1)
        + (resolve(runs, 1, u128::from(crate::types::MAX_GROUP_BYTES)) - 1)
        + (resolve(runs, 2, u128::from(crate::types::MAX_SEGMENT_BYTES)) - 1)
        + (resolve(runs, 3, u128::from(crate::types::MAX_SEGMENT_RECORDS)) - 1)
        + (resolve(runs, 4, u128::from(u32::MAX)) - 1)
        + chunk
}

fn torn_prefix_matches_template(
    candidate: &[u8],
    template: &[u8],
    sealed: &AnyHeader,
    bounds: &TornClaimBounds,
) -> Option<Vec<(u128, bool)>> {
    if !candidate
        .iter()
        .take(8)
        .zip(template.iter())
        .all(|(have, want)| have == want)
    {
        return None;
    }
    if template.len() < 12 + crate::codec::CHECKSUM_LEN {
        return None;
    }
    let template_json = &template[12..template.len() - crate::codec::CHECKSUM_LEN];
    let id_string = TORN_TEMPLATE_ID.as_hyphenated().to_string();
    let id_at = template_json
        .windows(id_string.len())
        .position(|window| window == id_string.as_bytes());
    let config_at = template_json
        .windows(b"\"config\":".len())
        .position(|window| window == b"\"config\":");
    let (Some(id_at), Some(config_at)) = (id_at, config_at) else {
        return None;
    };
    let id_span = id_at..id_at + id_string.len();
    // The id's VALUE is the successor's own choice, but its SHAPE is not
    // (review): the serializer emits exactly lowercase hex with hyphens at
    // positions 8, 13, 18 and 23, so the observed bytes inside the span —
    // a prefix, when the cut lands there — must spell that shape or the
    // file was never a prefix of any header the codec wrote.
    for at in id_span.clone() {
        let candidate_at = 12 + at;
        if candidate_at >= candidate.len() {
            break;
        }
        let byte = candidate[candidate_at];
        let canonical = match at - id_at {
            8 | 13 | 18 | 23 => byte == b'-',
            _ => byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase(),
        };
        if !canonical {
            return None;
        }
    }
    // The length field is config-dependent, so its exact value is unknowable
    // — but it is BOUNDABLE (review): any real successor's JSON is at least
    // the narrowest template's and at most the codec's ceiling. A candidate
    // claiming something outside that range is not a prefix of any real
    // header. That holds for a cut INSIDE the field too (review, round
    // eight): the bytes present are the high-order bytes of a big-endian
    // value, so with `k` of four in hand the true length lies in
    // `[prefix << 8(4-k), prefix << 8(4-k) | (2^(8(4-k)) - 1)]` — and a
    // first byte of `0xff` already names a length above the ceiling
    // whatever the missing bytes were. Only the interval is judged; the
    // unknown low-order bytes are never guessed.
    let length_bytes = candidate.len().saturating_sub(8).min(4);
    if length_bytes > 0 {
        let prefix = candidate[8..8 + length_bytes]
            .iter()
            .fold(0_u64, |acc, byte| (acc << 8) | u64::from(*byte));
        let unknown_bits = 8 * (4 - length_bytes as u32);
        let lowest = prefix << unknown_bits;
        let highest = lowest | ((1_u64 << unknown_bits) - 1);
        // BOTH bounds come from the validator (review, rounds nine and
        // ten): the all-ones template is deliberately invalid, so a claim
        // clearing its shape can still name a json no real successor ever
        // encoded — and the codec's raw ceiling is far above what any
        // valid config's bounded decimal widths can reach, so a claim of a
        // megabyte names nothing this range could produce either.
        if highest < bounds.min_valid_json_len as u64 || lowest > bounds.max_valid_json_len as u64 {
            return None;
        }
    }
    let comparable = candidate.len().saturating_sub(12).min(config_at);
    if !(0..comparable).all(|at| id_span.contains(&at) || candidate[12 + at] == template_json[at]) {
        return None;
    }
    // The config region is unknown in VALUE but not in SHAPE (review, round
    // five): its key names and punctuation are fixed by the codec — only
    // the digit runs vary — so a candidate that reaches past the config
    // boundary must interleave the template's literal chunks with nonempty
    // digit runs. Corruption that flips a key byte or a brace diverges; a
    // genuine torn cut, ending anywhere inside the walk — or in the
    // checksum bytes after a complete shape — cannot.
    let (runs, json_complete_at) = if candidate.len().saturating_sub(12) > config_at {
        let (runs, complete_have) =
            config_shape_runs(&candidate[12 + config_at..], &template_json[config_at..])?;
        (runs, complete_have.map(|have| config_at + have))
    } else {
        (Vec::new(), None)
    };
    // The claim must describe THIS file's own json (review, round eight —
    // the interval check above bounds it against the RANGE's possibilities,
    // this one against the FILE's): a torn write carries its true length,
    // so the bytes present are a prefix of a json exactly that long. A
    // completed shape pins the json length exactly — the claim must equal
    // it, and whatever follows can only be checksum — while a cut mid-json
    // means the claim must at least cover what is already on disk. A file
    // failing either was never a prefix of itself, whatever else it is.
    if candidate.len() >= 12 {
        let claimed =
            u32::from_be_bytes(candidate[8..12].try_into().expect("fixed slice")) as usize;
        match json_complete_at {
            Some(json_len) => {
                if claimed != json_len
                    || candidate.len() - 12 - json_len > crate::codec::CHECKSUM_LEN
                {
                    return None;
                }
                // A complete json makes the checksum COMPUTABLE (review,
                // round nine): it is the hash of exactly the bytes before
                // it, all of which are present, so whatever trailing bytes
                // the cut left must be a prefix of that hash. A trailing
                // byte that disagrees was never written by `encode_header`
                // — damage to a header that once existed whole, and
                // evidence to keep.
                let expected = blake3::hash(&candidate[..12 + json_len]);
                if candidate[12 + json_len..]
                    != expected.as_bytes()[..candidate.len() - 12 - json_len]
                {
                    return None;
                }
            }
            None => {
                // The digits already on disk bound the claim from below as
                // well (review, round nine): the json is the template's
                // length plus every digit a value carries beyond the
                // template's one-digit narrowest, so a claim the observed
                // digits have already outgrown describes no continuation of
                // this file — and a claim exactly the bytes present says the
                // json ends here, where the shape says it does not.
                // ...and the validator's chain forces widths on fields
                // not yet seen (review, round ten): closing the record
                // limit at eight digits forces the group and segment
                // limits to at least eight digits each, so a claim with
                // room for only the digits observed cannot contain any
                // valid completion.
                let extra_digits = forced_extra_digits(sealed, &runs);
                let present = candidate.len() - 12;
                if claimed <= present || claimed < template_json.len() + extra_digits {
                    return None;
                }
                // ...and from ABOVE by the widest completion the observed
                // runs still admit (review, round eleven): with every
                // field closed but the last, a claim of the whole range's
                // maximum names a json these bytes can never grow into.
                if claimed > template_json.len() + widest_extra_digits(sealed, &runs) {
                    return None;
                }
            }
        }
    }
    Some(runs)
}

/// One config digit run in field order — the parsed value and whether the
/// candidate continued past it (only the final run can be open) — plus,
/// for the full walk, where the json completed when it did.
type ConfigRuns = (Vec<(u128, bool)>, Option<usize>);

/// Walk the `template` config region's SHAPE against `candidate`: literal
/// bytes must match, and each of the template's digit runs must be met by a
/// nonempty digit run in the candidate (of any width — real configs encode
/// wider than the narrowest template). A candidate that ends mid-walk is a
/// consistent prefix; bytes remaining after the shape completes are the
/// checksum's and are not judged.
///
/// `None` means the shape diverged. `Some(runs)` carries each candidate
/// digit run as `(value, completed)` in field order — completed meaning the
/// candidate continued past the run, so the value is closed; only the final
/// run can be open, and an open run is a prefix of an unknown wider value
/// that no check may be held against.
fn config_shape_runs(candidate: &[u8], template: &[u8]) -> Option<ConfigRuns> {
    let mut runs = Vec::new();
    let mut have = 0usize;
    let mut want = 0usize;
    while have < candidate.len() && want < template.len() {
        if template[want].is_ascii_digit() {
            let run_start = have;
            while have < candidate.len() && candidate[have].is_ascii_digit() {
                have += 1;
            }
            if have == run_start {
                // Bytes exist where a digit run must begin, and none of
                // them is a digit: not a prefix of any real config.
                return None;
            }
            // The digits themselves have two checkable impossibilities
            // (review, round six): canonical JSON never writes a leading
            // zero — and a torn cut cannot manufacture one, since every
            // prefix of a canonical number starts with its first digit —
            // and no config field is wider than a u64, so a run past
            // twenty digits describes a value no header ever encoded,
            // truncated or not.
            let run = &candidate[run_start..have];
            if (run[0] == b'0' && run.len() > 1) || run.len() > 20 {
                return None;
            }
            let mut value: u128 = 0;
            for digit in run {
                value = value * 10 + u128::from(digit - b'0');
            }
            runs.push((value, have < candidate.len()));
            while want < template.len() && template[want].is_ascii_digit() {
                want += 1;
            }
        } else {
            if candidate[have] != template[want] {
                return None;
            }
            have += 1;
            want += 1;
        }
    }
    // `want` exhausting the template means the candidate's json COMPLETED
    // at `have` — the fact the caller's length cross-check needs (review,
    // round eight); anything after it can only be checksum bytes.
    Some((runs, (want == template.len()).then_some(have)))
}

/// Whether the candidate's config values can extend into any config the
/// codec would actually write (#410, review rounds seven and eight): a
/// value whose closing byte is present is final, and a final combination
/// the real `validate()` refuses — a group limit too small for its own
/// record limit, a chunk size that is not a power of two — is a config no
/// successor ever encoded, truncated or not. Judged by the REAL validator
/// so the rules live in one place, with every field not fully known filled
/// by the most forgiving value it could still take:
///
/// - a field the cut never reached takes 1 or its ceiling, whichever
///   direction its chained constraint needs;
/// - an OPEN run — the cut fell inside its digits — is not unknown: the
///   true value is a CONTINUATION of the digits seen, so it is at least the
///   run's own value and its decimal spelling begins with those digits.
///   `70000000` cut mid-run can never become anything below seventy
///   million, so a record limit that already exceeds its ceiling is refused
///   rather than filled with `1`. The fill is the smallest continuation
///   where the chain wants small, the largest continuation under the
///   ceiling where it wants large, and the only power of two among the
///   continuations for the chunk size.
///
/// The fields arrive in encoding order and an open run can only be the
/// last, so every fill sits AFTER every closed value in the chain — which
/// is what makes "most forgiving" well-defined: the chained constraints
/// only ever look back at closed values.
fn config_prefix_extendable(sealed: &AnyHeader, runs: &[(u128, bool)]) -> bool {
    /// How a field not fully known is filled: the smallest value it could
    /// still be, or the largest at or under `ceiling`.
    #[derive(Clone, Copy)]
    enum Fill {
        Smallest,
        LargestUnder(u128),
    }
    fn field<T: TryFrom<u128>>(
        runs: &[(u128, bool)],
        at: usize,
        absent: T,
        fill: Fill,
    ) -> Option<T> {
        let value = match runs.get(at) {
            None => return Some(absent),
            Some((value, true)) => *value,
            Some((value, false)) => match fill {
                Fill::Smallest => *value,
                Fill::LargestUnder(ceiling) => continuation_range(*value, ceiling)?.1,
            },
        };
        T::try_from(value).ok()
    }
    /// The chunk size must be a power of two in its band, so an open run is
    /// extendable exactly when one of those nine values spells the digits
    /// seen as its prefix.
    fn chunk_size(runs: &[(u128, bool)]) -> Option<u32> {
        let (value, closed) = match runs.get(5) {
            None => return Some(crate::types::MIN_CHUNK_SIZE_BYTES),
            Some(run) => *run,
        };
        if closed {
            return u32::try_from(value).ok();
        }
        let digits = value.to_string();
        let mut power = crate::types::MIN_CHUNK_SIZE_BYTES;
        while power <= crate::types::MAX_CHUNK_SIZE_BYTES {
            if power.to_string().starts_with(&digits) {
                return Some(power);
            }
            power = power.checked_mul(2)?;
        }
        None
    }
    let Some(max_record_bytes) = field(runs, 0, 1_u32, Fill::Smallest) else {
        return false;
    };
    let Some(max_group_bytes) = field(
        runs,
        1,
        crate::types::MAX_GROUP_BYTES,
        Fill::LargestUnder(u128::from(crate::types::MAX_GROUP_BYTES)),
    ) else {
        return false;
    };
    let Some(max_segment_bytes) = field(
        runs,
        2,
        crate::types::MAX_SEGMENT_BYTES,
        Fill::LargestUnder(u128::from(crate::types::MAX_SEGMENT_BYTES)),
    ) else {
        return false;
    };
    let Some(max_segment_records) = field(runs, 3, 1_u64, Fill::Smallest) else {
        return false;
    };
    let Some(index_stride) = field(runs, 4, 1_u32, Fill::Smallest) else {
        return false;
    };
    match sealed {
        AnyHeader::V1(_) => SegmentConfig {
            max_record_bytes,
            max_group_bytes,
            max_segment_bytes,
            max_segment_records,
            index_stride,
        }
        .validate()
        .is_ok(),
        AnyHeader::V2(_) => {
            let Some(chunk_size) = chunk_size(runs) else {
                return false;
            };
            SegmentConfigV2 {
                max_record_bytes,
                max_group_bytes,
                max_segment_bytes,
                max_segment_records,
                index_stride,
                chunk_size,
            }
            .validate()
            .is_ok()
        }
    }
}

/// The values an open digit run can still become: every number whose
/// decimal spelling BEGINS with the digits seen — the run itself, or the
/// run followed by more digits — never an arbitrary number at or above it.
/// Returns the smallest such value and the largest at or under `ceiling`,
/// or `None` when none fits: the run alone already exceeds the ceiling. A
/// lone `0` admits no further digit (canonical JSON writes no leading
/// zero), so it continues only as itself.
fn continuation_range(prefix: u128, ceiling: u128) -> Option<(u128, u128)> {
    if prefix > ceiling {
        return None;
    }
    if prefix == 0 {
        return Some((0, 0));
    }
    let mut scale: u128 = 1;
    while let Some(wider) = scale.checked_mul(10) {
        match prefix.checked_mul(wider) {
            Some(lowest) if lowest <= ceiling => scale = wider,
            _ => break,
        }
    }
    let lowest = prefix * scale;
    Some((prefix, (lowest + (scale - 1)).min(ceiling)))
}

/// Encoded headers a successor of the sealed segment could have, with its
/// range's descriptor and `successor_base`: the narrowest shape, the smallest
/// valid one and the longest valid one.
///
/// TWO reference encodings per format (review): the NARROWEST
/// template gives the shape walk its byte layout and the floor
/// its lower bound, while the smallest config the validator
/// actually ACCEPTS gives the length claim its true minimum —
/// the all-ones config is deliberately invalid (a group of one
/// byte cannot fit any record frame), so a claim that only
/// clears the narrowest shape can still name a json no real
/// successor ever encoded.
fn successor_header_templates(
    sealed_header: &AnyHeader,
    successor_base: u64,
) -> VtopLogResult<(Vec<u8>, Vec<u8>, Vec<u8>)> {
    match sealed_header {
        AnyHeader::V1(sealed) => {
            let mut expected = sealed.descriptor.clone();
            expected.segment_id = TORN_TEMPLATE_ID;
            expected.base_offset = successor_base;
            let narrowest = SegmentConfig {
                max_record_bytes: 1,
                max_group_bytes: 1,
                max_segment_bytes: 1,
                max_segment_records: 1,
                index_stride: 1,
            };
            let smallest_valid = SegmentConfig {
                max_record_bytes: 1,
                max_group_bytes: 1 + crate::types::RECORD_FRAME_OVERHEAD_BYTES,
                max_segment_bytes: 1 + crate::types::RECORD_FRAME_OVERHEAD_BYTES,
                max_segment_records: 1,
                index_stride: 1,
            }
            .validate();
            let widest_valid = SegmentConfig {
                max_record_bytes: crate::types::MAX_RECORD_BYTES,
                max_group_bytes: crate::types::MAX_GROUP_BYTES,
                max_segment_bytes: crate::types::MAX_SEGMENT_BYTES,
                max_segment_records: crate::types::MAX_SEGMENT_RECORDS,
                index_stride: u32::MAX,
            }
            .validate();
            smallest_valid.and_then(|smallest_valid| {
                let widest_valid = widest_valid?;
                Ok((
                    encode_header(&SegmentHeader::new(expected.clone(), narrowest))?,
                    encode_header(&SegmentHeader::new(expected.clone(), smallest_valid))?,
                    encode_header(&SegmentHeader::new(expected, widest_valid))?,
                ))
            })
        }
        AnyHeader::V2(sealed) => {
            let mut expected = sealed.descriptor.clone();
            expected.segment_id = TORN_TEMPLATE_ID;
            expected.base_offset = successor_base;
            let narrowest = SegmentConfigV2 {
                max_record_bytes: 1,
                max_group_bytes: 1,
                max_segment_bytes: 1,
                max_segment_records: 1,
                index_stride: 1,
                chunk_size: 1,
            };
            let smallest_valid = SegmentConfigV2 {
                max_record_bytes: 1,
                max_group_bytes: 1 + crate::codec_v2::RECORD_FRAME_OVERHEAD_BYTES_V2,
                max_segment_bytes: 1 + crate::codec_v2::RECORD_FRAME_OVERHEAD_BYTES_V2,
                max_segment_records: 1,
                index_stride: 1,
                chunk_size: crate::types::MIN_CHUNK_SIZE_BYTES,
            }
            .validate();
            let widest_valid = SegmentConfigV2 {
                max_record_bytes: crate::types::MAX_RECORD_BYTES,
                max_group_bytes: crate::types::MAX_GROUP_BYTES,
                max_segment_bytes: crate::types::MAX_SEGMENT_BYTES,
                max_segment_records: crate::types::MAX_SEGMENT_RECORDS,
                index_stride: u32::MAX,
                chunk_size: crate::types::MAX_CHUNK_SIZE_BYTES,
            }
            .validate();
            smallest_valid.and_then(|smallest_valid| {
                let widest_valid = widest_valid?;
                Ok((
                    encode_header_v2(&SegmentHeaderV2::new(expected.clone(), narrowest))?,
                    encode_header_v2(&SegmentHeaderV2::new(expected.clone(), smallest_valid))?,
                    encode_header_v2(&SegmentHeaderV2::new(expected, widest_valid))?,
                ))
            })
        }
    }
}

/// Whether the file at `active_path` can be no more than the header of a
/// successor to the segment at `sealed_path`, cut short or damaged.
///
/// False for a header that reads back whole, for a file longer than the
/// longest header such a successor can have, and for one that does not begin
/// as a format this build knows. A record adds more bytes than the longest
/// header has over the shortest, so a file with a record in it is never taken
/// for a bare header, even if its own header is damaged.
pub(crate) fn is_only_a_broken_successor_header(
    env: &Env,
    active_path: &Path,
    sealed_path: &Path,
    successor_base: u64,
) -> VtopLogResult<bool> {
    let bytes = env
        .storage
        .read(active_path)
        .map_err(|source| io_error(active_path, source))?;
    let magic = &bytes[..bytes.len().min(HEADER_MAGIC.len())];
    if !HEADER_MAGIC.starts_with(magic) && !HEADER_MAGIC_V2.starts_with(magic) {
        return Ok(false);
    }
    match read_header(&mut std::io::Cursor::new(bytes.as_slice())) {
        Ok(_) | Err(LogError::UnsupportedVersion(_)) => return Ok(false),
        Err(_) => {}
    }
    let mut sealed_file = env
        .storage
        .open(sealed_path, OpenMode::Read)
        .map_err(|source| io_error(sealed_path, source))?;
    let (sealed_header, _) = read_header_with_path(sealed_file.as_mut(), sealed_path)?;
    let (_, _, longest) = successor_header_templates(&sealed_header, successor_base)?;
    Ok(bytes.len() <= longest.len())
}

/// Rebuild the commit boundary of an EMPTY successor whose creation was
/// interrupted between its primary file and its commit sidecar (#314
/// review — the roll's LAST window), or discard one whose header write was
/// itself torn (the FIRST window).
///
/// Everything the candidate is judged against is DERIVED FROM THE SEALED
/// PREDECESSOR, the same way adoption derives it: the successor a roll
/// creates begins at the predecessor's scanned end, carries its descriptor
/// with only the id and base changed, keeps its format, and is preceded by
/// exactly the producer frontier the predecessor's records end with. The
/// acceptance condition is therefore "byte-equivalent to what `roll_in`
/// would have produced, minus the boundary" — anything else stays
/// quarantined, and any refusal leaves the directory untouched. Config is
/// deliberately NOT compared: a reconfiguring roll's successor differs from
/// its predecessor in config by design.
pub(crate) fn rebuild_empty_successor_commit(
    env: &Env,
    active_path: &Path,
    sealed_path: &Path,
    sidecar_present: bool,
) -> VtopLogResult<bool> {
    let sealed_paths = SegmentPaths::from_segment(sealed_path)?;
    let inherited = read_producer_snapshot(env, &sealed_paths)?;
    let mut sealed_file = env
        .storage
        .open(sealed_path, OpenMode::Read)
        .map_err(|source| io_error(sealed_path, source))?;
    let inspection = inspect_sealed_file(
        env.storage.as_ref(),
        sealed_file.as_mut(),
        sealed_path,
        &inherited,
    )?;
    drop(sealed_file);
    let expected_base = inspection.scan.next_offset;
    // THE NAME IS AN ANCHOR, not a convenience: a header-only active under
    // any other filename is not a successor a roll could have created, and
    // matching it on offsets alone would promote a foreign artifact out of
    // quarantine (review round four).
    if active_path.file_name().and_then(|name| name.to_str())
        != Some(&format!("{}.active", segment_stem(expected_base)))
    {
        return Ok(false);
    }
    let bytes = env
        .storage
        .read(active_path)
        .map_err(|source| io_error(active_path, source))?;
    let mut cursor = std::io::Cursor::new(bytes.as_slice());
    let (header, header_len) = match read_header(&mut cursor) {
        Ok(decoded) => decoded,
        // A KNOWN format at a version this binary does not speak is not a
        // torn write — it is a complete file from a NEWER build, and an
        // older binary that deleted it would be destroying its successor's
        // work. The compatibility refusal must survive this repair path
        // exactly as it survives every other open.
        Err(error @ LogError::UnsupportedVersion(_)) => return Err(error),
        // A COMPLETE file under a magic this binary has never heard of is a
        // FUTURE format, not a torn write — v2 itself arrived exactly this
        // way, as a new magic an older binary reads as Corrupt rather than
        // UnsupportedVersion. Only a file that positively begins as v1 or
        // v2 (or is too short to have finished any magic at all) can be
        // classified as torn; anything else stays quarantined for a newer
        // binary to explain (review round eight).
        Err(_)
            if bytes.len() >= HEADER_MAGIC.len()
                && &bytes[..HEADER_MAGIC.len()] != HEADER_MAGIC.as_slice()
                && &bytes[..HEADER_MAGIC_V2.len()] != HEADER_MAGIC_V2.as_slice() =>
        {
            return Ok(false);
        }
        Err(_) => {
            // TORN means PROVABLY SHORT, not merely undecodable (#410): the
            // decoder returns the same `Corrupt` for a file cut off
            // mid-header and for a FULL-LENGTH header whose checksum or
            // JSON fails — and only the first is evidence that creation
            // never finished. A complete file that stopped decoding is
            // damage to something that once existed, and deleting damage
            // destroys the evidence quarantine exists to preserve.
            //
            // And the proof cannot come from the candidate's own length
            // prefix (review): that field is covered by the checksum that
            // just failed, so after a decode failure nothing the file says
            // about itself is trusted — a corrupted-upward length would
            // make a full-length file look "shorter than its claim" and be
            // deleted as torn. The FLOOR is derived from the PREDECESSOR's
            // authenticated header instead: a roll keeps the sealed
            // descriptor, changing only the segment id (fixed-width in
            // JSON) and the base offset (known exactly here), so the
            // descriptor's contribution to any legitimate successor
            // header's length is exact. The CONFIG's is not (review, round
            // two): a reconfiguring roll writes a REPLACEMENT config whose
            // numeric fields may encode in fewer digits, and measuring
            // against the sealed config would delete exactly the complete-
            // but-damaged reconfigured successor this classification exists
            // to preserve. So the floor takes every config field at its
            // one-digit narrowest: a file strictly shorter than even that
            // cannot be ANY complete successor header of this range and is
            // torn; everything else stays quarantined like the
            // unknown-magic arm — including torn files that happen to land
            // above the floor, because quarantine keeps evidence and
            // deletion cannot be undone.
            // Below the floor, one more proof obligation (review, round
            // three): shortness alone shows the file is not a valid
            // successor OF THIS RANGE — a complete foreign header with a
            // shorter topic or lineage, damaged and restored under this
            // name, would measure below the floor too, and deleting it
            // destroys an operator's evidence. What separates the two is
            // that a torn write can only ever be a PREFIX of a real
            // successor header: every byte it has must agree with the
            // template wherever the template is deterministic — the magic,
            // and the descriptor JSON up to the config boundary — with the
            // 4-byte length field (config-dependent) and the segment-id
            // span (the successor's own choice, fixed-width) excluded. A
            // foreign header diverges at its topic or lineage; a genuine
            // torn prefix cannot.
            let templates = successor_header_templates(&inspection.header, expected_base);
            let provably_torn = match templates {
                Ok((template, smallest_valid, widest_valid)) => {
                    let bounds = TornClaimBounds {
                        min_valid_json_len: smallest_valid.len() - 12 - crate::codec::CHECKSUM_LEN,
                        max_valid_json_len: widest_valid.len() - 12 - crate::codec::CHECKSUM_LEN,
                    };
                    // Shorter than every VALID complete successor, not
                    // merely than the all-ones shape (review, round
                    // thirteen): a torn write of the smallest
                    // validator-accepted config missing only its last
                    // checksum bytes is longer than the deliberately
                    // invalid narrowest template, and the old gate
                    // quarantined it before the prefix checks could prove
                    // it torn.
                    (bytes.len() as u64) < smallest_valid.len() as u64
                        && torn_prefix_matches_template(
                            &bytes,
                            &template,
                            &inspection.header,
                            &bounds,
                        )
                        .is_some_and(|runs| config_prefix_extendable(&inspection.header, &runs))
                }
                // A predecessor whose header cannot re-encode is not a
                // state this repair understands; prove nothing.
                Err(_) => false,
            };
            if !provably_torn {
                return Ok(false);
            }
            // The commit sidecar is written only after the primary file is
            // complete and synced, so its absence — a caller precondition —
            // plus the short read above means creation never finished, and
            // a file whose creation never finished has never held a record.
            // Discarding it is the counterpart of sweeping the roll-window
            // sidecar: the layout becomes "sealed prefix, no tail", whose
            // recovery is adoption.
            env.storage
                .remove_file(active_path)
                .map_err(|source| io_error(active_path, source))?;
            if let Some(parent) = active_path.parent() {
                env.storage
                    .sync_dir(parent)
                    .map_err(|source| io_error(parent, source))?;
            }
            return Ok(true);
        }
    };
    // A valid header with records after it is NOT this window: records mean
    // creation finished, which means a boundary existed and is now missing
    // for a reason this repair must not paper over.
    if bytes.len() as u64 != header_len {
        return Ok(false);
    }
    // THE WHOLE DESCRIPTOR, with only the two fields a roll legitimately
    // changes substituted: id and base. This covers format (a v1 candidate
    // against a v2 predecessor falls through), the full lineage with its
    // parents, and the v2-only fields — segment generation, creating node,
    // creation fencing epoch — that a v1-shaped projection erases (review
    // round seven). Field subsets drifted three times in this review;
    // whole-value equality cannot.
    let identity_matches = match (&inspection.header, &header) {
        (AnyHeader::V1(sealed), AnyHeader::V1(candidate)) => {
            let mut expected = sealed.descriptor.clone();
            expected.segment_id = candidate.descriptor.segment_id;
            expected.base_offset = expected_base;
            candidate.descriptor == expected
        }
        (AnyHeader::V2(sealed), AnyHeader::V2(candidate)) => {
            let mut expected = sealed.descriptor.clone();
            expected.segment_id = candidate.descriptor.segment_id;
            expected.base_offset = expected_base;
            candidate.descriptor == expected
        }
        _ => false,
    };
    if !identity_matches {
        return Ok(false);
    }
    // THE FRONTIER, verified rather than trusted (review round seven): a
    // real roll with producer state durably writes the exact frontier the
    // predecessor's records end with BEFORE creating the successor's file.
    // So a present sidecar must decode to precisely that frontier, and an
    // absent one is only possible when that frontier is empty — a repaired
    // tail with the wrong inherited frontier would reject a continuing
    // producer, or worse, let a stale epoch evade fencing.
    let expected_frontier = snapshot_of(
        &inspection.scan.producer_states,
        &inspection.scan.producer_epochs,
    );
    if sidecar_present {
        let producers_path = SegmentPaths::from_active(active_path)?.producers;
        let sidecar_bytes = env
            .storage
            .read(&producers_path)
            .map_err(|source| io_error(&producers_path, source))?;
        let Ok(found) = crate::producer_snapshot::ProducerSnapshot::decode(&sidecar_bytes) else {
            return Ok(false);
        };
        if bounded_snapshot(&found) != expected_frontier {
            return Ok(false);
        }
    } else if !expected_frontier.is_empty() {
        return Ok(false);
    }
    // `bytes` is the whole file, checked above to be this valid header and
    // nothing after it.
    finish_empty_segment(
        env,
        active_path,
        &bytes,
        header.segment_id(),
        header.base_offset(),
    )?;
    Ok(true)
}

/// Give a segment that holds its header and nothing else the commit boundary
/// its interrupted creation never published.
///
/// The header is written AGAIN, to a new file renamed into place with the
/// directory synced, before the boundary exists. That it reads back whole
/// proves little: a killed process leaves its writes in the page cache, and
/// after a failed sync the kernel may keep the pages, call them clean, and let
/// a second sync succeed without writing them. A boundary made durable ahead
/// of the header would, after a power loss, vouch for a segment with none,
/// which nothing may repair.
fn finish_empty_segment(
    env: &Env,
    active_path: &Path,
    encoded_header: &[u8],
    segment_id: Uuid,
    base_offset: u64,
) -> VtopLogResult<()> {
    write_atomic(env, active_path, encoded_header)?;
    write_commit_boundary_atomic(
        env,
        &SegmentPaths::from_active(active_path)?.commit,
        CommitBoundary {
            segment_id,
            committed_offset: base_offset,
            content_bytes: 0,
        },
    )
}

/// What a start found of an earlier attempt to create the range's first
/// segment, and did about it (#727).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum UnfinishedCreation {
    /// The directory does not hold exactly an unfinished first segment.
    /// Nothing was changed.
    NotFound,
    /// It does, but not one this creation could have left: the bytes are not
    /// the start of the header it writes, or the header is short beside a
    /// scratch file that only follows a whole one. Nothing was changed.
    Unexplained,
    /// The header was cut short: the file is removed and the segment can be
    /// created again.
    Discarded { header_bytes: u64 },
    /// The header was whole and only its commit boundary was missing: the
    /// boundary is published and the segment opens, empty.
    Completed,
}

/// A range's first segment as its creation would write it.
pub(crate) struct FirstSegmentHeader {
    encoded: Vec<u8>,
    segment_id: Uuid,
    base_offset: u64,
}

impl FirstSegmentHeader {
    pub(crate) fn v1(descriptor: &SegmentDescriptor, config: SegmentConfig) -> VtopLogResult<Self> {
        descriptor.validate()?;
        Ok(Self {
            segment_id: descriptor.segment_id,
            base_offset: descriptor.base_offset,
            encoded: encode_header(&SegmentHeader::new(descriptor.clone(), config.validate()?))?,
        })
    }

    pub(crate) fn v2(
        descriptor: &SegmentDescriptorV2,
        config: SegmentConfigV2,
    ) -> VtopLogResult<Self> {
        descriptor.validate()?;
        Ok(Self {
            segment_id: descriptor.segment_id,
            base_offset: descriptor.base_offset,
            encoded: encode_header_v2(&SegmentHeaderV2::new(
                descriptor.clone(),
                config.validate()?,
            ))?,
        })
    }
}

/// Finish, or clear away, a first segment whose creation was interrupted.
///
/// The caller has established that no commit boundary and no other segment
/// artifact exists. What is left to prove is that the file holds no record,
/// and the bytes prove it: a creation writes the header, syncs it, publishes
/// the boundary, and only then can an append be acknowledged. So a file that
/// is a byte-for-byte prefix of the header this very creation writes ends
/// before any record could begin. One byte that differs, or one byte more,
/// and the file is something else, damaged or foreign, and stays as found.
///
/// Assumes, as every open of a range does, that no other process is using the
/// directory. Nothing locks it.
pub(crate) fn finish_first_segment(
    env: &Env,
    active_path: &Path,
    header: &FirstSegmentHeader,
    layout: UnfinishedFirstSegment,
) -> VtopLogResult<UnfinishedCreation> {
    let expected = header.encoded.as_slice();
    let mut found = Vec::new();
    let mut file = env
        .storage
        .open(active_path, OpenMode::Read)
        .map_err(|source| io_error(active_path, source))?;
    // One byte past the header is enough to know the file goes on.
    Read::take(file.as_mut(), expected.len() as u64 + 1)
        .read_to_end(&mut found)
        .map_err(|source| io_error(active_path, source))?;
    drop(file);
    if !expected.starts_with(&found) {
        return Ok(UnfinishedCreation::Unexplained);
    }
    if found.len() == expected.len() {
        finish_empty_segment(
            env,
            active_path,
            expected,
            header.segment_id,
            header.base_offset,
        )?;
        return Ok(UnfinishedCreation::Completed);
    }
    if layout.boundary_scratch {
        return Ok(UnfinishedCreation::Unexplained);
    }
    env.storage
        .remove_file(active_path)
        .map_err(|source| io_error(active_path, source))?;
    sync_parent(env.storage.as_ref(), active_path)?;
    Ok(UnfinishedCreation::Discarded {
        header_bytes: found.len() as u64,
    })
}

/// Replace an EMPTY tail's header atomically, in place (#314).
///
/// Rolling is the wrong tool for a tail holding no records: sealing it would
/// leave an empty sealed segment and a successor at the identical base — the
/// exact no-op `SegmentSet::roll` refuses. But an empty tail is a real state
/// an operator reconfigures (a range created before its first traffic, or a
/// crash landing between a roll's seal and its append), so the header is
/// rewritten instead: an empty active file IS its encoded header, the
/// descriptor and format stay untouched, and `write_atomic`'s temp-rename
/// shape means an interruption is swept at the next open rather than read.
pub(crate) fn rewrite_empty_header_in_place(
    env: &Env,
    active: ActiveSegment,
    config: SuccessorConfig,
) -> VtopLogResult<ActiveSegment> {
    if active.next_offset() != active.header.base_offset() {
        return Err(LogError::InvalidConfig(
            "only an empty tail may have its header rewritten; a tail with records rolls"
                .to_owned(),
        ));
    }
    let path = active.path.clone();
    let encoded = match (&active.header, config) {
        (AnyHeader::V1(header), SuccessorConfig::V1(config)) => {
            encode_header(&SegmentHeader::new(header.descriptor.clone(), config))?
        }
        (AnyHeader::V2(header), SuccessorConfig::V2(config)) => {
            encode_header_v2(&SegmentHeaderV2::new(header.descriptor.clone(), config))?
        }
        _ => {
            return Err(LogError::InvalidConfig(
                "the replacement config's format does not match the tail's".to_owned(),
            ));
        }
    };
    // The open handle is released BEFORE the rename lands, so the recovered
    // tail below is the only writer the file has ever had two of.
    drop(active);
    write_atomic(env, &path, &encoded)?;
    ActiveSegment::recover_in(env, &path)
}

/// Open a new active tail immediately after a SEALED segment, inheriting the
/// producer frontier that segment ends with.
///
/// This is `roll_in` for a range whose tail is not in memory. A received prefix
/// (#270) is sealed segments and nothing else, and `SegmentSet::open_in`
/// refuses to open one — correctly, because minting a successor is a writer's
/// decision and a reader must not make it silently. Adoption is the writer that
/// gets to make it.
///
/// The frontier is the part that cannot be shortcut. A sealed segment's
/// `.producers` sidecar holds what it INHERITED, not what it ends with, so the
/// successor's starting state is the predecessor's inherited frontier advanced
/// by the predecessor's own records — which is exactly what the scan already
/// computes on the way to validating the file. Reading the sidecar alone would
/// rewind every producer to where the last segment began, and the append path
/// would then reject the producer's next record as a sequence gap.
pub(crate) fn open_successor_in(
    env: &Env,
    sealed_path: &Path,
    successor_id: Uuid,
) -> VtopLogResult<ActiveSegment> {
    let paths = SegmentPaths::from_segment(sealed_path)?;
    let inherited = read_producer_snapshot(env, &paths)?;
    let mut file = env
        .storage
        .open(sealed_path, OpenMode::Read)
        .map_err(|source| io_error(sealed_path, source))?;
    let inspection =
        inspect_sealed_file(env.storage.as_ref(), file.as_mut(), sealed_path, &inherited)?;
    drop(file);

    let base_offset = inspection.scan.next_offset;
    let directory = sealed_path
        .parent()
        .unwrap_or_else(|| Path::new("."))
        .to_path_buf();
    let successor_path = directory.join(format!("{}.active", segment_stem(base_offset)));
    // No name-collision guard here, unlike `roll_in`, and the difference is
    // worth stating because copying one in would be reasonable and wrong.
    // `roll_in` compares two `.active` paths, so an empty segment really can
    // produce a successor with its predecessor's name. Here the predecessor is
    // a `.segment` primary and the successor is always `.active` — the equality
    // could never hold — and `adopt_in` has already refused any directory
    // containing an active segment, so there is nothing for the name to collide
    // with. A guard that cannot fire reads as protection that is not there.

    let frontier = snapshot_of(
        &inspection.scan.producer_states,
        &inspection.scan.producer_epochs,
    );
    let states = inspection.scan.producer_states.clone();
    let epochs = inspection.scan.producer_epochs.clone();

    // This is the second half of a roll, and an interruption here leaves what
    // one there does.
    let intent = directory.join(ROLL_INTENT_FILE);
    write_roll_intent(env, &intent, inspection.header.segment_id(), base_offset)?;

    // Frontier BEFORE the tail exists, matching `roll_in`: a tail that is
    // visible without the sidecar that makes its sequences readable is a range
    // that cannot be reopened.
    if !frontier.is_empty() {
        write_atomic(
            env,
            &SegmentPaths::from_active(&successor_path)?.producers,
            &frontier.encode()?,
        )?;
    }

    let mut successor = match inspection.header {
        AnyHeader::V2(header) => {
            let mut descriptor = header.descriptor.clone();
            descriptor.segment_id = successor_id;
            descriptor.base_offset = base_offset;
            ActiveSegment::create_v2_in(env, &successor_path, descriptor, header.config)?
        }
        AnyHeader::V1(header) => {
            let mut descriptor = header.descriptor.clone();
            descriptor.segment_id = successor_id;
            descriptor.base_offset = base_offset;
            ActiveSegment::create_in(env, &successor_path, descriptor, header.config)?
        }
    };
    // In memory as well as on disk, so the tail serves appends before anything
    // re-reads the sidecar.
    successor.producer_states = states;
    successor.producer_epochs = epochs;
    successor.inherited = frontier;
    remove_roll_intent(env, &intent)?;
    Ok(successor)
}

/// Rehydrate in-memory producer state from an inherited frontier.
fn inherited_states(inherited: &crate::producer_snapshot::ProducerSnapshot) -> ProducerStates {
    inherited
        .producers
        .iter()
        .map(|((producer_id, producer_epoch), entry)| {
            (
                (*producer_id, *producer_epoch),
                ProducerState {
                    latest_sequence: entry.latest_sequence,
                    first_sequence: entry.first_sequence,
                    record_count: entry.record_count,
                    seen: entry
                        .seen
                        .iter()
                        .map(|seen| {
                            (
                                seen.sequence,
                                SeenRecord {
                                    offset: seen.offset,
                                    content_hash: blake3::Hash::from(seen.content_hash),
                                },
                            )
                        })
                        .collect(),
                },
            )
        })
        .collect()
}

/// A frontier as this release writes it. One an earlier release wrote can
/// remember more ([`bound_producer_window`]) and still be the same frontier.
fn bounded_snapshot(
    snapshot: &crate::producer_snapshot::ProducerSnapshot,
) -> crate::producer_snapshot::ProducerSnapshot {
    let mut states = inherited_states(snapshot);
    for producer_id in snapshot.epochs.keys() {
        bound_producer_window(&mut states, *producer_id);
    }
    let epochs = snapshot.epochs.clone().into_iter().collect();
    snapshot_of(&states, &epochs)
}

/// The frontier a successor segment must inherit, taken from a live segment.
fn snapshot_of(
    states: &ProducerStates,
    epochs: &HashMap<Uuid, u64>,
) -> crate::producer_snapshot::ProducerSnapshot {
    crate::producer_snapshot::ProducerSnapshot {
        producers: states
            .iter()
            .map(|((producer_id, producer_epoch), state)| {
                (
                    (*producer_id, *producer_epoch),
                    crate::producer_snapshot::SnapshotEntry {
                        latest_sequence: state.latest_sequence,
                        first_sequence: state.first_sequence,
                        record_count: state.record_count,
                        seen: state
                            .seen
                            .iter()
                            .map(|(sequence, seen)| crate::producer_snapshot::SnapshotSeen {
                                sequence: *sequence,
                                offset: seen.offset,
                                content_hash: *seen.content_hash.as_bytes(),
                            })
                            .collect(),
                    },
                )
            })
            .collect(),
        epochs: epochs.iter().map(|(id, epoch)| (*id, *epoch)).collect(),
    }
}

#[allow(clippy::too_many_arguments)]
fn scan_records(
    mut file: &mut dyn StorageFile,
    path: &Path,
    header: &AnyHeader,
    header_len: u64,
    logical_end: Option<u64>,
    permit_torn_tail: bool,
    // The frontier this segment inherited from its predecessor. Empty for a
    // range's first segment. Without it, a scan re-derives producer state from
    // this file's bytes alone and rejects any sequence that began in another
    // one — which is every producer, after the first roll.
    inherited: &crate::producer_snapshot::ProducerSnapshot,
) -> VtopLogResult<ScanResult> {
    file.seek(SeekFrom::Start(header_len))
        .map_err(|source| io_error(path, source))?;
    let actual_file_len = file.len().map_err(|source| io_error(path, source))?;
    let file_len = logical_end.unwrap_or(actual_file_len);
    if file_len < header_len || file_len > actual_file_len {
        return Err(LogError::CommitBoundaryMismatch(format!(
            "logical file end {file_len} is outside {header_len}..={actual_file_len}"
        )));
    }
    let mut position = header_len;
    let mut next_offset = header.base_offset();
    let mut records = 0_u64;
    let mut producer_states = inherited_states(inherited);
    let mut producer_epochs: HashMap<Uuid, u64> = inherited.epochs.clone().into_iter().collect();
    let mut index = Vec::new();
    let mut accumulator = ContentAccumulator::for_header(header);

    loop {
        if position == file_len {
            break;
        }
        if position > file_len {
            return Err(LogError::CommitBoundaryMismatch(
                "commit boundary splits a record frame".to_owned(),
            ));
        }
        match read_frame_any(
            header.format_version(),
            &mut file,
            position,
            header.max_record_bytes(),
        )
        .map_err(|error| with_path(error, path))?
        {
            FrameRead::End => break,
            FrameRead::Torn if permit_torn_tail => break,
            FrameRead::Torn => {
                return Err(LogError::Corrupt {
                    position,
                    reason: "sealed segment ends with an incomplete record".to_owned(),
                });
            }
            FrameRead::Complete(frame) => {
                if position.saturating_add(frame.encoded_len as u64) > file_len {
                    return Err(LogError::CommitBoundaryMismatch(
                        "commit boundary splits a record frame".to_owned(),
                    ));
                }
                let attempted_bytes = position
                    .saturating_sub(header_len)
                    .saturating_add(frame.encoded_len as u64);
                if attempted_bytes > header.max_segment_bytes() {
                    return Err(LogError::Corrupt {
                        position,
                        reason: format!(
                            "segment exceeds configured byte limit {}",
                            header.max_segment_bytes()
                        ),
                    });
                }
                if records >= header.max_segment_records() {
                    return Err(LogError::Corrupt {
                        position,
                        reason: format!(
                            "segment exceeds configured record limit {}",
                            header.max_segment_records()
                        ),
                    });
                }
                if frame.relative_offset != records {
                    return Err(LogError::Corrupt {
                        position,
                        reason: format!(
                            "record carries relative offset {}, expected {records}",
                            frame.relative_offset
                        ),
                    });
                }
                let hash = record_content_hash(&frame.record);
                match validate_sequence(&producer_states, &producer_epochs, &frame.record, hash)
                    .map_err(|error| LogError::Corrupt {
                        position,
                        reason: error.to_string(),
                    })? {
                    SequenceDecision::Append => {}
                    SequenceDecision::Duplicate(_) => {
                        return Err(LogError::Corrupt {
                            position,
                            reason: "segment contains a duplicate producer sequence".to_owned(),
                        });
                    }
                }
                if records.is_multiple_of(u64::from(header.index_stride())) {
                    index.push(IndexEntry {
                        offset: next_offset,
                        position,
                    });
                }
                remember_sequence(
                    &mut producer_states,
                    &mut producer_epochs,
                    &frame.record,
                    next_offset,
                    hash,
                );
                accumulator.update(&frame.encoded);
                position += frame.encoded_len as u64;
                next_offset = next_offset
                    .checked_add(1)
                    .ok_or_else(|| LogError::Corrupt {
                        position,
                        reason: "segment offset space exhausted".to_owned(),
                    })?;
                records += 1;
            }
        }
    }
    // Once at the end rather than per record: no record consults an epoch but
    // its own, and what is kept is the same. This is also what brings a
    // sidecar written before the epochs shared one window down to the bound.
    for producer_id in producer_epochs.keys() {
        bound_producer_window(&mut producer_states, *producer_id);
    }
    Ok(ScanResult {
        records,
        valid_end: position,
        truncated_bytes: actual_file_len.saturating_sub(position),
        next_offset,
        producer_states,
        producer_epochs,
        index,
        accumulator,
    })
}

/// The byte position at which `target` begins.
///
/// The index is sparse — one entry every `index_stride` offsets — so it only
/// narrows the search; the exact frame boundary has to be walked. A position
/// guessed any other way would cut a record in half, and the truncation that
/// followed would corrupt the segment rather than shorten it.
fn position_of_offset(
    mut file: &mut dyn StorageFile,
    path: &Path,
    header: &AnyHeader,
    header_len: u64,
    index: &[IndexEntry],
    target: u64,
) -> VtopLogResult<u64> {
    if target <= header.base_offset() {
        return Ok(header_len);
    }
    let entry = index
        .iter()
        .rev()
        .find(|entry| entry.offset <= target)
        .copied()
        .unwrap_or(IndexEntry {
            offset: header.base_offset(),
            position: header_len,
        });
    file.seek(SeekFrom::Start(entry.position))
        .map_err(|source| io_error(path, source))?;
    let mut offset = entry.offset;
    let mut position = entry.position;
    while offset < target {
        let frame = match read_frame_any(
            header.format_version(),
            &mut file,
            position,
            header.max_record_bytes(),
        )
        .map_err(|error| with_path(error, path))?
        {
            FrameRead::Complete(frame) => frame,
            FrameRead::End | FrameRead::Torn => {
                return Err(LogError::Corrupt {
                    position,
                    reason: format!(
                        "log ends at offset {offset} while locating truncation target {target}"
                    ),
                });
            }
        };
        let expected_relative = offset - header.base_offset();
        if frame.relative_offset != expected_relative {
            return Err(LogError::Corrupt {
                position,
                reason: format!(
                    "record carries relative offset {}, expected {expected_relative}",
                    frame.relative_offset
                ),
            });
        }
        position += frame.encoded_len as u64;
        offset += 1;
    }
    Ok(position)
}

#[allow(clippy::too_many_arguments)]
fn fetch_from_file(
    mut file: &mut dyn StorageFile,
    path: &Path,
    header: &AnyHeader,
    header_len: u64,
    index: &[IndexEntry],
    high_watermark: u64,
    start_offset: u64,
    max_bytes: usize,
    max_records: usize,
) -> VtopLogResult<FetchBatch> {
    if max_bytes == 0 || max_records == 0 || start_offset >= high_watermark {
        return Ok(FetchBatch {
            records: Vec::new(),
            encoded_bytes: 0,
            next_offset: start_offset.max(header.base_offset()).min(high_watermark),
            high_watermark,
        });
    }
    let requested = start_offset.max(header.base_offset());
    let entry = index
        .iter()
        .rev()
        .find(|entry| entry.offset <= requested)
        .copied()
        .unwrap_or(IndexEntry {
            offset: header.base_offset(),
            position: header_len,
        });
    file.seek(SeekFrom::Start(entry.position))
        .map_err(|source| io_error(path, source))?;
    let mut offset = entry.offset;
    let mut position = entry.position;
    let mut records = Vec::new();
    let mut encoded_bytes = 0_usize;

    while offset < high_watermark && records.len() < max_records {
        let frame = match read_frame_any(
            header.format_version(),
            &mut file,
            position,
            header.max_record_bytes(),
        )
        .map_err(|error| with_path(error, path))?
        {
            FrameRead::Complete(frame) => frame,
            FrameRead::End | FrameRead::Torn => {
                return Err(LogError::Corrupt {
                    position,
                    reason: "record disappeared below the high watermark".to_owned(),
                });
            }
        };
        position += frame.encoded_len as u64;
        let expected_relative = offset - header.base_offset();
        if frame.relative_offset != expected_relative {
            return Err(LogError::Corrupt {
                position,
                reason: format!(
                    "record carries relative offset {}, expected {expected_relative}",
                    frame.relative_offset
                ),
            });
        }
        if offset < requested {
            offset += 1;
            continue;
        }
        if encoded_bytes + frame.encoded_len > max_bytes {
            break;
        }
        encoded_bytes += frame.encoded_len;
        records.push(FetchedRecord {
            offset,
            record: frame.record,
        });
        offset += 1;
    }
    file.seek(SeekFrom::End(0))
        .map_err(|source| io_error(path, source))?;
    Ok(FetchBatch {
        records,
        encoded_bytes,
        next_offset: offset,
        high_watermark,
    })
}

fn remember_sequence(
    states: &mut ProducerStates,
    epochs: &mut HashMap<Uuid, u64>,
    record: &LogRecord,
    offset: u64,
    content_hash: blake3::Hash,
) {
    let latest_epoch = epochs
        .entry(record.producer_id)
        .or_insert(record.producer_epoch);
    *latest_epoch = (*latest_epoch).max(record.producer_epoch);
    states
        .entry((record.producer_id, record.producer_epoch))
        .and_modify(|state| {
            state.latest_sequence = record.sequence;
            state.record_count += 1;
            state.seen.insert(
                record.sequence,
                SeenRecord {
                    offset,
                    content_hash,
                },
            );
            evict_below_window(&mut state.seen, record.sequence);
        })
        .or_insert_with(|| ProducerState {
            latest_sequence: record.sequence,
            first_sequence: record.sequence,
            record_count: 1,
            seen: BTreeMap::from([(
                record.sequence,
                SeenRecord {
                    offset,
                    content_hash,
                },
            )]),
        });
}

fn validate_manifest(
    manifest: &SegmentManifest,
    header: &SegmentHeader,
    scan: &ScanResult,
    header_len: u64,
) -> VtopLogResult<()> {
    let ContentAccumulator::V1(hasher) = &scan.accumulator else {
        return Err(LogError::ManifestMismatch(
            "v1 manifest paired with a non-v1 content accumulator".to_owned(),
        ));
    };
    let root = hasher.clone().finalize().to_hex().to_string();
    let expected_first = (scan.records > 0).then_some(header.descriptor.base_offset);
    let content_bytes = scan.valid_end - header_len;
    if manifest.format != FORMAT_NAME
        || manifest.version != FORMAT_VERSION
        || manifest.descriptor != header.descriptor
        || manifest.record_count != scan.records
        || manifest.first_offset != expected_first
        || manifest.next_offset != scan.next_offset
        || manifest.content_bytes != content_bytes
        || manifest.blake3_root != root
        || manifest.index_stride != header.config.index_stride
    {
        return Err(LogError::ManifestMismatch(
            "descriptor, offsets, length, index stride, or BLAKE3 root differs".to_owned(),
        ));
    }
    Ok(())
}

fn validate_manifest_v2(
    manifest: &SegmentManifestV2,
    header: &SegmentHeaderV2,
    scan: &ScanResult,
    header_len: u64,
    leaves: &[blake3::Hash],
    root: &blake3::Hash,
) -> VtopLogResult<()> {
    let expected_first = (scan.records > 0).then_some(header.descriptor.base_offset);
    let content_bytes = scan.valid_end - header_len;
    if manifest.format != FORMAT_NAME
        || manifest.version != FORMAT_VERSION_V2
        || manifest.record_schema_version != RECORD_SCHEMA_VERSION_V2
        || manifest.descriptor != header.descriptor
        || manifest.record_count != scan.records
        || manifest.first_offset != expected_first
        || manifest.next_offset != scan.next_offset
        || manifest.content_bytes != content_bytes
        // A sealed segment publishes only committed bytes, so its high
        // watermark must sit exactly on the validated record frontier.
        || manifest.committed_high_watermark != scan.next_offset
        || manifest.producer_summary != producer_summary_from_states(&scan.producer_states)
        || manifest.chunk_size != header.config.chunk_size
        || manifest.chunk_count != leaves.len() as u64
        || manifest.chunk_tree_scheme != CHUNK_TREE_SCHEME_V1
        || manifest.chunk_tree_root != root.to_hex().as_str()
        || manifest.index_stride != header.config.index_stride
    {
        return Err(LogError::ManifestMismatch(
            "descriptor, offsets, length, producer summary, index stride, or chunk tree differs"
                .to_owned(),
        ));
    }
    if let Some(statement) = &manifest.commit_statement {
        let expected = commit_statement_core(&SegmentManifestV2 {
            commit_statement: None,
            ..manifest.clone()
        })?;
        if statement.statement_version != expected.statement_version
            || statement.segment_id != expected.segment_id
            || statement.segment_generation != expected.segment_generation
            || statement.topic != expected.topic
            || statement.topic_epoch != expected.topic_epoch
            || statement.range_id != expected.range_id
            || statement.range_generation != expected.range_generation
            || statement.base_offset != expected.base_offset
            || statement.committed_high_watermark != expected.committed_high_watermark
            || statement.content_bytes != expected.content_bytes
            || statement.chunk_tree_root != expected.chunk_tree_root
            || statement.manifest_core_digest != expected.manifest_core_digest
        {
            return Err(LogError::ManifestMismatch(
                "commit statement does not restate the sealed manifest core".to_owned(),
            ));
        }
        // An unkeyed digest is verifiable without configuration; a keyed MAC
        // is verified by callers holding the runtime key.
        if statement.scheme == crate::types::COMMIT_SCHEME_UNKEYED {
            statement.verify(None)?;
        } else if statement.scheme != crate::types::COMMIT_SCHEME_KEYED {
            return Err(LogError::ManifestMismatch(format!(
                "unknown commit statement scheme {:?}",
                statement.scheme
            )));
        }
    }
    Ok(())
}

/// Per-(producer, epoch) coverage, sorted by `(producer_id, producer_epoch)`.
///
/// Built from the full-run aggregates, never the bounded retry window: a run
/// longer than `PRODUCER_SEQUENCE_WINDOW` must still summarize every accepted
/// sequence, or reopening a valid segment would reject its own manifest.
fn producer_summary_from_states(states: &ProducerStates) -> Vec<ProducerSummaryEntry> {
    let mut summary: Vec<ProducerSummaryEntry> = states
        .iter()
        .map(
            |((producer_id, producer_epoch), state)| ProducerSummaryEntry {
                producer_id: *producer_id,
                producer_epoch: *producer_epoch,
                first_sequence: state.first_sequence,
                last_sequence: state.latest_sequence,
                record_count: state.record_count,
            },
        )
        .collect();
    summary.sort_by_key(|entry| (entry.producer_id, entry.producer_epoch));
    summary
}

/// The commit statement implied by a sealed manifest whose statement slot is
/// still empty; `scheme` and `mac` are filled by authentication.
pub(crate) fn commit_statement_core(
    manifest: &SegmentManifestV2,
) -> VtopLogResult<CommitStatementV1> {
    let core_bytes = canonical_manifest_v2_bytes(manifest)?;
    Ok(CommitStatementV1 {
        statement_version: 1,
        scheme: String::new(),
        key_id: String::new(),
        segment_id: manifest.descriptor.segment_id,
        segment_generation: manifest.descriptor.segment_generation,
        topic: manifest.descriptor.topic.clone(),
        topic_epoch: manifest.descriptor.topic_epoch,
        range_id: manifest.descriptor.lineage.range_id,
        range_generation: manifest.descriptor.lineage.generation,
        base_offset: manifest.descriptor.base_offset,
        committed_high_watermark: manifest.committed_high_watermark,
        content_bytes: manifest.content_bytes,
        chunk_tree_root: manifest.chunk_tree_root.clone(),
        manifest_core_digest: blake3::hash(&core_bytes).to_hex().to_string(),
        mac: String::new(),
    })
}

fn write_manifest_atomic(env: &Env, path: &Path, manifest: &SegmentManifest) -> VtopLogResult<()> {
    let bytes = canonical_manifest_bytes(manifest)?;
    write_atomic(env, path, &bytes)
}

fn write_manifest_v2_atomic(
    env: &Env,
    path: &Path,
    manifest: &SegmentManifestV2,
) -> VtopLogResult<()> {
    let bytes = canonical_manifest_v2_bytes(manifest)?;
    write_atomic(env, path, &bytes)
}

fn write_commit_boundary_atomic(
    env: &Env,
    path: &Path,
    boundary: CommitBoundary,
) -> VtopLogResult<()> {
    write_atomic(env, path, &encode_commit_boundary(boundary))
}

fn encode_commit_boundary(boundary: CommitBoundary) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(COMMIT_BOUNDARY_LEN);
    bytes.extend_from_slice(COMMIT_MAGIC);
    bytes.extend_from_slice(&COMMIT_VERSION.to_be_bytes());
    bytes.extend_from_slice(boundary.segment_id.as_bytes());
    bytes.extend_from_slice(&boundary.committed_offset.to_be_bytes());
    bytes.extend_from_slice(&boundary.content_bytes.to_be_bytes());
    let checksum = blake3::hash(&bytes);
    bytes.extend_from_slice(checksum.as_bytes());
    debug_assert_eq!(bytes.len(), COMMIT_BOUNDARY_LEN);
    bytes
}

fn read_commit_boundary(storage: &dyn Storage, path: &Path) -> VtopLogResult<CommitBoundary> {
    let bytes = storage
        .read(path)
        .map_err(|source| io_error(path, source))?;
    if bytes.len() != COMMIT_BOUNDARY_LEN {
        return Err(LogError::CommitBoundaryMismatch(format!(
            "expected {COMMIT_BOUNDARY_LEN} bytes, found {}",
            bytes.len()
        )));
    }
    if &bytes[..8] != COMMIT_MAGIC {
        return Err(LogError::CommitBoundaryMismatch(
            "invalid commit marker magic".to_owned(),
        ));
    }
    let version = u16::from_be_bytes(bytes[8..10].try_into().expect("fixed slice"));
    if version != COMMIT_VERSION {
        return Err(LogError::CommitBoundaryMismatch(format!(
            "unsupported commit marker version {version}"
        )));
    }
    let checksum_start = COMMIT_BOUNDARY_LEN - 32;
    if blake3::hash(&bytes[..checksum_start]).as_bytes() != &bytes[checksum_start..] {
        return Err(LogError::CommitBoundaryMismatch(
            "commit marker checksum mismatch".to_owned(),
        ));
    }
    let segment_id = Uuid::from_slice(&bytes[10..26]).map_err(|error| {
        LogError::CommitBoundaryMismatch(format!("invalid segment id: {error}"))
    })?;
    Ok(CommitBoundary {
        segment_id,
        committed_offset: u64::from_be_bytes(bytes[26..34].try_into().expect("fixed slice")),
        content_bytes: u64::from_be_bytes(bytes[34..42].try_into().expect("fixed slice")),
    })
}

pub(crate) fn canonical_manifest_bytes(manifest: &SegmentManifest) -> VtopLogResult<Vec<u8>> {
    let mut bytes = serde_json::to_vec(manifest)
        .map_err(|error| LogError::ManifestMismatch(format!("cannot encode manifest: {error}")))?;
    bytes.push(b'\n');
    Ok(bytes)
}

pub(crate) fn canonical_manifest_v2_bytes(manifest: &SegmentManifestV2) -> VtopLogResult<Vec<u8>> {
    let mut bytes = serde_json::to_vec(manifest)
        .map_err(|error| LogError::ManifestMismatch(format!("cannot encode manifest: {error}")))?;
    bytes.push(b'\n');
    Ok(bytes)
}

fn encode_chunk_sidecar(chunk_size: u32, leaves: &[blake3::Hash]) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(CHUNK_SIDECAR_FIXED_LEN + leaves.len() * 32);
    bytes.extend_from_slice(CHUNK_SIDECAR_MAGIC);
    bytes.extend_from_slice(&CHUNK_SIDECAR_VERSION.to_be_bytes());
    bytes.extend_from_slice(&chunk_size.to_be_bytes());
    bytes.extend_from_slice(&(leaves.len() as u64).to_be_bytes());
    for leaf in leaves {
        bytes.extend_from_slice(leaf.as_bytes());
    }
    let checksum = blake3::hash(&bytes);
    bytes.extend_from_slice(checksum.as_bytes());
    bytes
}

pub(crate) fn write_chunk_sidecar_atomic(
    env: &Env,
    path: &Path,
    chunk_size: u32,
    leaves: &[blake3::Hash],
) -> VtopLogResult<()> {
    write_atomic(env, path, &encode_chunk_sidecar(chunk_size, leaves))
}

pub(crate) fn read_chunk_sidecar(
    storage: &dyn Storage,
    path: &Path,
) -> VtopLogResult<(u32, Vec<blake3::Hash>)> {
    let bytes = storage
        .read(path)
        .map_err(|source| io_error(path, source))?;
    if bytes.len() < CHUNK_SIDECAR_FIXED_LEN || &bytes[..8] != CHUNK_SIDECAR_MAGIC {
        return Err(LogError::Corrupt {
            position: 0,
            reason: "invalid chunk-sidecar header".to_owned(),
        });
    }
    let version = u16::from_be_bytes(bytes[8..10].try_into().expect("fixed slice"));
    if version != CHUNK_SIDECAR_VERSION {
        return Err(LogError::UnsupportedVersion(version));
    }
    let chunk_size = u32::from_be_bytes(bytes[10..14].try_into().expect("fixed slice"));
    let chunk_count = u64::from_be_bytes(bytes[14..22].try_into().expect("fixed slice"));
    let expected = chunk_count
        .checked_mul(32)
        .and_then(|length| length.checked_add(CHUNK_SIDECAR_FIXED_LEN as u64))
        .and_then(|length| usize::try_from(length).ok())
        .ok_or_else(|| LogError::Corrupt {
            position: 14,
            reason: "chunk-sidecar leaf count overflows".to_owned(),
        })?;
    if bytes.len() != expected {
        return Err(LogError::Corrupt {
            position: 14,
            reason: "chunk-sidecar length does not match its leaf count".to_owned(),
        });
    }
    let checksum_start = bytes.len() - 32;
    if blake3::hash(&bytes[..checksum_start]).as_bytes() != &bytes[checksum_start..] {
        return Err(LogError::Corrupt {
            position: 0,
            reason: "chunk-sidecar checksum mismatch".to_owned(),
        });
    }
    // `as_chunks`, not `chunks_exact`: the chunk is then a [u8; 32] by TYPE,
    // so the conversion below is a copy rather than a fallible `try_into`
    // whose failure branch could never be taken. The length was already
    // checked above, so the remainder is empty by construction.
    let leaves = bytes[22..checksum_start]
        .as_chunks::<32>()
        .0
        .iter()
        .map(|chunk| blake3::Hash::from_bytes(*chunk))
        .collect();
    Ok((chunk_size, leaves))
}

pub(crate) fn write_index_atomic(
    env: &Env,
    path: &Path,
    entries: &[IndexEntry],
) -> VtopLogResult<()> {
    let mut bytes = Vec::with_capacity(16 + entries.len() * 16);
    bytes.extend_from_slice(INDEX_MAGIC);
    bytes.extend_from_slice(&(entries.len() as u64).to_be_bytes());
    for entry in entries {
        bytes.extend_from_slice(&entry.offset.to_be_bytes());
        bytes.extend_from_slice(&entry.position.to_be_bytes());
    }
    write_atomic(env, path, &bytes)
}

fn read_index(storage: &dyn Storage, path: &Path) -> VtopLogResult<Vec<IndexEntry>> {
    let bytes = storage
        .read(path)
        .map_err(|source| io_error(path, source))?;
    if bytes.len() < 16 || &bytes[..8] != INDEX_MAGIC {
        return Err(LogError::Corrupt {
            position: 0,
            reason: "invalid sparse-index header".to_owned(),
        });
    }
    let count = u64::from_be_bytes(bytes[8..16].try_into().expect("fixed slice"));
    let expected = count
        .checked_mul(16)
        .and_then(|length| length.checked_add(16))
        .and_then(|length| usize::try_from(length).ok())
        .ok_or_else(|| LogError::Corrupt {
            position: 8,
            reason: "sparse-index entry count overflows".to_owned(),
        })?;
    if bytes.len() != expected {
        return Err(LogError::Corrupt {
            position: 8,
            reason: "sparse-index length does not match its entry count".to_owned(),
        });
    }
    Ok(bytes[16..]
        .as_chunks::<16>()
        .0
        .iter()
        .map(|chunk| {
            // Split by TYPE into two [u8; 8] halves. `split_at` would hand
            // back slices and leave both `try_into().expect(...)` calls in
            // place — the very conversions this was meant to remove (review).
            // A slice pattern over `as_chunks` binds the halves as arrays, so
            // `from_be_bytes` takes exactly what it needs and nothing can
            // fail. The `else` arm is unreachable by arithmetic: sixteen
            // bytes is exactly two eight-byte halves with no remainder.
            let ([offset, position], []) = chunk.as_chunks::<8>() else {
                unreachable!("a 16-byte entry is exactly two 8-byte halves")
            };
            IndexEntry {
                offset: u64::from_be_bytes(*offset),
                position: u64::from_be_bytes(*position),
            }
        })
        .collect())
}

pub(crate) fn write_atomic(env: &Env, path: &Path, bytes: &[u8]) -> VtopLogResult<()> {
    let (temporary, mut file) = write_temporary(env, path, bytes)?;
    let synced = file.sync_data();
    drop(file);
    if let Err(source) = synced {
        let _ = env.storage.remove_file(&temporary);
        return Err(io_error(&temporary, source));
    }
    publish_temporary(env, &temporary, path)
}

/// Write what is to become `path` to a file beside it, which nobody reads and
/// an open removes. It is NOT synced, and must be before it is published.
fn write_temporary(
    env: &Env,
    path: &Path,
    bytes: &[u8],
) -> VtopLogResult<(PathBuf, Box<dyn StorageFile>)> {
    let file_name = path
        .file_name()
        .and_then(|name| name.to_str())
        .ok_or_else(|| {
            LogError::InvalidDescriptor("sidecar path has no UTF-8 filename".to_owned())
        })?;
    let temporary = path.with_file_name(format!(
        ".{file_name}.{}.tmp",
        Uuid::from_u128(env.rng.next_u128())
    ));
    let mut file = env
        .storage
        .open(&temporary, OpenMode::CreateNew)
        .map_err(|source| io_error(&temporary, source))?;
    if let Err(source) = file.write_all(bytes) {
        drop(file);
        let _ = env.storage.remove_file(&temporary);
        return Err(io_error(&temporary, source));
    }
    Ok((temporary, file))
}

/// Give a synced temporary file its name, and make the name durable.
fn publish_temporary(env: &Env, temporary: &Path, path: &Path) -> VtopLogResult<()> {
    if let Err(source) = env.storage.rename(temporary, path) {
        let _ = env.storage.remove_file(temporary);
        return Err(io_error(path, source));
    }
    sync_parent(env.storage.as_ref(), path)
}

fn sync_parent(storage: &dyn Storage, path: &Path) -> VtopLogResult<()> {
    let parent = path.parent().unwrap_or_else(|| Path::new("."));
    storage
        .sync_dir(parent)
        .map_err(|source| io_error(parent, source))
}

fn read_header_with_path(
    mut file: &mut dyn StorageFile,
    path: &Path,
) -> VtopLogResult<(AnyHeader, u64)> {
    read_header(&mut file).map_err(|error| with_path(error, path))
}

fn with_path(error: LogError, path: &Path) -> LogError {
    match error {
        LogError::Io { source, .. } => io_error(path, source),
        other => other,
    }
}

pub(crate) fn io_error(path: &Path, source: std::io::Error) -> LogError {
    LogError::Io {
        path: path.to_path_buf(),
        source,
    }
}

pub(crate) struct SegmentPaths {
    pub(crate) segment: PathBuf,
    pub(crate) index: PathBuf,
    pub(crate) manifest: PathBuf,
    pub(crate) commit: PathBuf,
    pub(crate) chunks: PathBuf,
    /// The producer frontier this segment INHERITED, if it has a predecessor.
    /// Absent for a range's first segment, which inherits nothing.
    pub(crate) producers: PathBuf,
}

impl SegmentPaths {
    fn from_active(path: &Path) -> VtopLogResult<Self> {
        if path.extension().and_then(|value| value.to_str()) != Some("active") {
            return Err(LogError::InvalidDescriptor(
                "active segment path must end in .active".to_owned(),
            ));
        }
        Self::from_stem(path)
    }

    pub(crate) fn from_segment(path: &Path) -> VtopLogResult<Self> {
        if path.extension().and_then(|value| value.to_str()) != Some("segment") {
            return Err(LogError::InvalidDescriptor(
                "sealed segment path must end in .segment".to_owned(),
            ));
        }
        Self::from_stem(path)
    }

    fn from_stem(path: &Path) -> VtopLogResult<Self> {
        let stem = path
            .file_stem()
            .and_then(|value| value.to_str())
            .ok_or_else(|| {
                LogError::InvalidDescriptor("segment filename is not UTF-8".to_owned())
            })?;
        let parent = path.parent().unwrap_or_else(|| Path::new("."));
        Ok(Self {
            segment: parent.join(format!("{stem}.segment")),
            index: parent.join(format!("{stem}.index")),
            manifest: parent.join(format!("{stem}.manifest.json")),
            commit: parent.join(format!("{stem}.commit")),
            chunks: parent.join(format!("{stem}.chunks")),
            producers: parent.join(format!("{stem}.producers")),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::producer_snapshot::ProducerSnapshot;
    use std::fs::{self, OpenOptions};
    use std::io::Seek;
    use tempfile::tempdir;

    fn real_storage() -> std::sync::Arc<dyn Storage> {
        Env::real().storage
    }

    fn descriptor() -> SegmentDescriptor {
        SegmentDescriptor {
            segment_id: Uuid::from_u128(1),
            topic: "events.v1".to_owned(),
            topic_epoch: 7,
            lineage: crate::RangeLineage::root(Uuid::from_u128(2)),
            base_offset: 40,
        }
    }

    fn config() -> SegmentConfig {
        SegmentConfig {
            max_record_bytes: 1024,
            max_group_bytes: 4096,
            max_segment_bytes: 16 * 1024,
            max_segment_records: 100,
            index_stride: 2,
        }
    }

    fn record(producer: Uuid, sequence: u64, value: &[u8]) -> LogRecord {
        LogRecord {
            producer_id: producer,
            producer_epoch: 0,
            sequence,
            timestamp_millis: 1_700_000_000_000 + sequence as i64,
            attributes: 0,
            key: b"key".to_vec(),
            value: value.to_vec(),
        }
    }

    #[test]
    fn v1_append_rejects_nonzero_schema_v2_record_fields() {
        let directory = tempdir().unwrap();
        let active_path = directory.path().join("v2-fields.active");
        let mut segment = ActiveSegment::create(&active_path, descriptor(), config()).unwrap();

        let mut epoch = record(Uuid::from_u128(3), 0, b"a");
        epoch.producer_epoch = 1;
        assert!(matches!(
            segment.append(epoch, Durability::Buffered),
            Err(LogError::UnsupportedRecordField("producer_epoch"))
        ));

        let mut attributes = record(Uuid::from_u128(3), 0, b"a");
        attributes.attributes = 1;
        assert!(matches!(
            segment.append(attributes, Durability::Buffered),
            Err(LogError::UnsupportedRecordField("attributes"))
        ));

        // The rejection happens before any state change; a clean record with
        // the same sequence still lands at the first offset.
        let outcome = segment
            .append(record(Uuid::from_u128(3), 0, b"a"), Durability::Fsync)
            .unwrap();
        assert!(matches!(outcome, AppendOutcome::Appended { offset: 40 }));
    }

    #[test]
    fn append_fetch_seal_and_reopen_round_trip() {
        let directory = tempdir().unwrap();
        let active_path = directory.path().join("one.active");
        let producer = Uuid::from_u128(3);
        let mut segment = ActiveSegment::create(&active_path, descriptor(), config()).unwrap();
        let outcomes = segment
            .append_group(
                &[
                    record(producer, 0, b"alpha"),
                    record(producer, 1, b"beta"),
                    record(producer, 2, b"gamma"),
                ],
                Durability::Fsync,
            )
            .unwrap();
        assert_eq!(outcomes[0], AppendOutcome::Appended { offset: 40 });
        let too_small = segment.fetch(40, 1, 10).unwrap();
        assert!(too_small.records.is_empty());
        assert_eq!(too_small.encoded_bytes, 0);
        assert_eq!(too_small.next_offset, 40);
        let first = segment.fetch(40, 1024, 1).unwrap();
        assert_eq!(first.records.len(), 1);
        assert_eq!(first.records[0].record.value, b"alpha");
        assert!(first.encoded_bytes <= 1024);
        assert_eq!(first.next_offset, 41);

        let mut sealed = segment.seal().unwrap();
        assert_eq!(sealed.manifest().record_count, 3);
        assert_eq!(sealed.manifest().first_offset, Some(40));
        assert_eq!(sealed.manifest().next_offset, 43);
        assert_eq!(sealed.manifest().blake3_root.len(), 64);
        let fetched = sealed.fetch(41, usize::MAX, 10).unwrap();
        assert_eq!(fetched.records.len(), 2);
        assert_eq!(fetched.records[0].record.value, b"beta");
        assert_eq!(fetched.records[1].record.value, b"gamma");
        let cursor = sealed.cursor(42).unwrap();
        assert_eq!(cursor.topic_epoch, 7);
        assert_eq!(cursor.range_id, Uuid::from_u128(2));
        assert_eq!(cursor.segment_root, sealed.manifest().blake3_root);
        assert!(matches!(sealed.cursor(39), Err(LogError::InvalidCursor(_))));
    }

    #[test]
    fn duplicate_retry_is_idempotent_but_conflicting_retry_is_rejected() {
        let directory = tempdir().unwrap();
        let producer = Uuid::from_u128(4);
        let original = record(producer, 0, b"same");
        let mut segment = ActiveSegment::create(
            directory.path().join("duplicate.active"),
            descriptor(),
            config(),
        )
        .unwrap();
        assert_eq!(
            segment
                .append(original.clone(), Durability::Buffered)
                .unwrap(),
            AppendOutcome::Appended { offset: 40 }
        );
        assert_eq!(
            segment.append(original, Durability::Fsync).unwrap(),
            AppendOutcome::Duplicate { offset: 40 }
        );
        assert_eq!(segment.next_offset(), 41);
        assert_eq!(segment.committed_offset(), 41);
        let error = segment
            .append(record(producer, 0, b"different"), Durability::Buffered)
            .unwrap_err();
        assert!(matches!(error, LogError::SequenceConflict { .. }));
    }

    /// Limits wide enough to push a producer past `PRODUCER_SEQUENCE_WINDOW`
    /// accepted sequences within one segment.
    fn window_config() -> SegmentConfig {
        SegmentConfig {
            max_record_bytes: 1024,
            max_group_bytes: 16 * 1024 * 1024,
            max_segment_bytes: 64 * 1024 * 1024,
            max_segment_records: 2 * PRODUCER_SEQUENCE_WINDOW,
            index_stride: 4096,
        }
    }

    /// Append sequences `0..count` for `producer` in groups of `group_len`.
    fn fill_past_window(segment: &mut ActiveSegment, producer: Uuid, count: u64, group_len: u64) {
        let mut sequence = 0;
        while sequence < count {
            let batch: Vec<LogRecord> = (sequence..(sequence + group_len).min(count))
                .map(|sequence| record(producer, sequence, b"w"))
                .collect();
            sequence += batch.len() as u64;
            for outcome in segment.append_group(&batch, Durability::Fsync).unwrap() {
                assert!(matches!(outcome, AppendOutcome::Appended { .. }));
            }
        }
    }

    /// What a replica's conflict check asks of its log (#599): the offset a
    /// byte-for-byte retry is held at, nothing for other bytes or a producer
    /// it never saw, and whether a sequence is too old for the window to say.
    #[test]
    fn held_offset_answers_inside_the_window_and_says_when_it_cannot() {
        let directory = tempdir().unwrap();
        let producer = Uuid::from_u128(92);
        let mut segment = ActiveSegment::create(
            directory.path().join("held.active"),
            descriptor(),
            window_config(),
        )
        .unwrap();
        let total = PRODUCER_SEQUENCE_WINDOW + 10;
        fill_past_window(&mut segment, producer, total, total);
        let latest = total - 1;
        let floor = latest - (PRODUCER_SEQUENCE_WINDOW - 1);

        assert_eq!(
            segment.held_offset(&record(producer, latest, b"w")),
            Some(40 + latest)
        );
        assert_eq!(
            segment.held_offset(&record(producer, floor, b"w")),
            Some(40 + floor)
        );
        assert_eq!(
            segment.held_offset(&record(producer, floor, b"different")),
            None
        );
        assert!(!segment.below_retry_window(&record(producer, floor, b"w")));
        // Stored, but older than the window: no lookup can say so.
        assert_eq!(
            segment.held_offset(&record(producer, floor - 1, b"w")),
            None
        );
        assert!(segment.below_retry_window(&record(producer, floor - 1, b"w")));
        let stranger = Uuid::from_u128(93);
        assert_eq!(segment.held_offset(&record(stranger, 0, b"w")), None);
        assert!(!segment.below_retry_window(&record(stranger, 0, b"w")));
    }

    #[test]
    fn sequence_window_bounds_seen_state_and_rejects_evicted_retries() {
        let directory = tempdir().unwrap();
        let producer = Uuid::from_u128(90);
        let mut segment = ActiveSegment::create(
            directory.path().join("window.active"),
            descriptor(),
            window_config(),
        )
        .unwrap();
        let total = PRODUCER_SEQUENCE_WINDOW + 10;
        // One giant group: the delta apply path must evict just like the
        // per-append path, so a single group cannot bypass the bound.
        fill_past_window(&mut segment, producer, total, total);
        let latest = total - 1;
        let floor = latest - (PRODUCER_SEQUENCE_WINDOW - 1);

        let state = segment.producer_states.get(&(producer, 0)).unwrap();
        assert_eq!(state.seen.len() as u64, PRODUCER_SEQUENCE_WINDOW);
        assert_eq!(state.seen.keys().next().copied(), Some(floor));

        // Retries inside the window keep their exact answers.
        assert_eq!(
            segment
                .append(record(producer, latest, b"w"), Durability::Buffered)
                .unwrap(),
            AppendOutcome::Duplicate {
                offset: 40 + latest
            }
        );
        assert_eq!(
            segment
                .append(record(producer, floor, b"w"), Durability::Buffered)
                .unwrap(),
            AppendOutcome::Duplicate { offset: 40 + floor }
        );
        assert!(matches!(
            segment.append(record(producer, floor, b"different"), Durability::Buffered),
            Err(LogError::SequenceConflict { .. })
        ));

        // The evicted sequence right below the floor is rejected fail-closed.
        match segment
            .append(record(producer, floor - 1, b"w"), Durability::Buffered)
            .unwrap_err()
        {
            LogError::SequenceBelowWindow {
                producer_id,
                producer_epoch,
                sequence,
                window_floor,
            } => {
                assert_eq!(producer_id, producer);
                assert_eq!(producer_epoch, 0);
                assert_eq!(sequence, floor - 1);
                assert_eq!(window_floor, floor);
            }
            other => panic!("expected SequenceBelowWindow, got {other:?}"),
        }
    }

    #[test]
    fn recovery_rebuilds_the_same_bounded_window_as_the_live_path() {
        let directory = tempdir().unwrap();
        let active_path = directory.path().join("window-recovery.active");
        let producer = Uuid::from_u128(91);
        let mut live = ActiveSegment::create(&active_path, descriptor(), window_config()).unwrap();
        let total = PRODUCER_SEQUENCE_WINDOW + 3;
        // Multiple groups: crossing the boundary exercises merge eviction.
        fill_past_window(&mut live, producer, total, 4096);
        let latest = total - 1;
        let floor = latest - (PRODUCER_SEQUENCE_WINDOW - 1);

        let mut recovered = ActiveSegment::recover(&active_path).unwrap();
        let live_state = live.producer_states.get(&(producer, 0)).unwrap();
        let recovered_state = recovered.producer_states.get(&(producer, 0)).unwrap();
        assert_eq!(recovered_state.latest_sequence, live_state.latest_sequence);
        assert_eq!(recovered_state.seen.len(), live_state.seen.len());
        assert_eq!(recovered_state.seen.len() as u64, PRODUCER_SEQUENCE_WINDOW);

        // Probes around the window boundary must decide identically on the
        // live instance and after recovery: rejected below the floor,
        // duplicate at the floor and at the latest sequence.
        for probe in [floor - 1, floor, latest] {
            let live_decision = live.append(record(producer, probe, b"w"), Durability::Buffered);
            let recovered_decision =
                recovered.append(record(producer, probe, b"w"), Durability::Buffered);
            assert_eq!(
                format!("{live_decision:?}"),
                format!("{recovered_decision:?}"),
                "live and recovered decisions diverged at sequence {probe}"
            );
            if probe < floor {
                assert!(matches!(
                    live_decision,
                    Err(LogError::SequenceBelowWindow { window_floor, .. }) if window_floor == floor
                ));
            } else {
                assert_eq!(
                    live_decision.unwrap(),
                    AppendOutcome::Duplicate { offset: 40 + probe }
                );
            }
        }
    }

    #[test]
    fn v2_segment_past_the_dedup_window_seals_a_full_summary_and_reopens() {
        let directory = tempdir().unwrap();
        let active = directory.path().join("window-full.active");
        let producer = Uuid::from_u128(93);
        let config = SegmentConfigV2 {
            max_record_bytes: 1024,
            max_group_bytes: 16 * 1024 * 1024,
            max_segment_bytes: 64 * 1024 * 1024,
            max_segment_records: 2 * PRODUCER_SEQUENCE_WINDOW,
            index_stride: 4096,
            chunk_size: 64 * 1024,
        };
        let mut segment = ActiveSegment::create_v2(&active, descriptor_v2(), config).unwrap();
        let total = PRODUCER_SEQUENCE_WINDOW + 2;
        let mut sequence = 0_u64;
        while sequence < total {
            let batch: Vec<LogRecord> = (sequence..(sequence + 4096).min(total))
                .map(|sequence| record_v2(producer, 2, sequence, b"w"))
                .collect();
            sequence += batch.len() as u64;
            for outcome in segment.append_group(&batch, Durability::Buffered).unwrap() {
                assert!(matches!(outcome, AppendOutcome::Appended { .. }));
            }
        }

        // The manifest must summarize the producer's full run, not just the
        // bounded PRODUCER_SEQUENCE_WINDOW retry state it retains in memory.
        let sealed = segment.seal_v2(None).unwrap();
        assert_eq!(
            sealed.manifest_v2().unwrap().producer_summary,
            vec![ProducerSummaryEntry {
                producer_id: producer,
                producer_epoch: 2,
                first_sequence: 0,
                last_sequence: total - 1,
                record_count: total,
            }]
        );
        drop(sealed);

        // Reopening revalidates the manifest against a fresh full scan; a
        // window-truncated reconstruction would reject this valid segment.
        let sealed_path = directory.path().join("window-full.segment");
        let reopened = SegmentReader::open(&sealed_path).unwrap();
        assert_eq!(reopened.manifest_v2().unwrap().record_count, total);
    }

    #[test]
    fn epoch_bump_starts_a_fresh_sequence_window() {
        let directory = tempdir().unwrap();
        let producer = Uuid::from_u128(92);
        let mut segment = ActiveSegment::create_v2(
            directory.path().join("window-epoch.active"),
            descriptor_v2(),
            config_v2(),
        )
        .unwrap();
        for sequence in 0..3 {
            segment
                .append(
                    record_v2(producer, 0, sequence, b"old"),
                    Durability::Buffered,
                )
                .unwrap();
        }
        // The bumped epoch keys a fresh window that starts at sequence 0.
        assert!(matches!(
            segment.append(record_v2(producer, 1, 3, b"new"), Durability::Buffered),
            Err(LogError::FirstSequence { .. })
        ));
        assert_eq!(
            segment
                .append(record_v2(producer, 1, 0, b"new"), Durability::Buffered)
                .unwrap(),
            AppendOutcome::Appended { offset: 45 }
        );
        let fresh = segment.producer_states.get(&(producer, 1)).unwrap();
        assert_eq!(fresh.seen.len(), 1);
        assert_eq!(fresh.latest_sequence, 0);
    }

    #[test]
    fn buffered_records_stay_below_fetch_high_watermark_until_fsync() {
        let directory = tempdir().unwrap();
        let producer = Uuid::from_u128(16);
        let original = record(producer, 0, b"buffered");
        let mut segment = ActiveSegment::create(
            directory.path().join("commit-point.active"),
            descriptor(),
            config(),
        )
        .unwrap();
        segment
            .append(original.clone(), Durability::Buffered)
            .unwrap();
        assert_eq!(segment.next_offset(), 41);
        assert_eq!(segment.committed_offset(), 40);
        let before_commit = segment.fetch(40, usize::MAX, 10).unwrap();
        assert!(before_commit.records.is_empty());
        assert_eq!(before_commit.high_watermark, 40);

        assert_eq!(
            segment.append(original, Durability::Fsync).unwrap(),
            AppendOutcome::Duplicate { offset: 40 }
        );
        let after_commit = segment.fetch(40, usize::MAX, 10).unwrap();
        assert_eq!(after_commit.records.len(), 1);
        assert_eq!(after_commit.high_watermark, 41);
    }

    #[test]
    fn recovery_discards_a_complete_uncommitted_tail() {
        let directory = tempdir().unwrap();
        let path = directory.path().join("uncommitted-tail.active");
        let producer = Uuid::from_u128(18);
        let mut segment = ActiveSegment::create(&path, descriptor(), config()).unwrap();
        segment
            .append(record(producer, 0, b"committed"), Durability::Fsync)
            .unwrap();
        let committed_len = fs::metadata(&path).unwrap().len();
        segment
            .append(record(producer, 1, b"buffered"), Durability::Buffered)
            .unwrap();
        let accepted_len = fs::metadata(&path).unwrap().len();
        assert!(accepted_len > committed_len);
        drop(segment);

        let mut recovered = ActiveSegment::recover(&path).unwrap();
        assert_eq!(recovered.next_offset(), 41);
        assert_eq!(recovered.committed_offset(), 41);
        assert_eq!(
            recovered.recovery_report().truncated_bytes,
            accepted_len - committed_len
        );
        assert_eq!(fs::metadata(&path).unwrap().len(), committed_len);
        let visible = recovered.fetch(40, usize::MAX, 10).unwrap();
        assert_eq!(visible.records.len(), 1);
        assert_eq!(visible.records[0].record.value, b"committed");
        assert_eq!(visible.high_watermark, 41);

        assert_eq!(
            recovered
                .append(record(producer, 1, b"buffered"), Durability::Fsync)
                .unwrap(),
            AppendOutcome::Appended { offset: 41 }
        );
    }

    #[test]
    fn recovery_never_promotes_a_buffered_only_segment() {
        let directory = tempdir().unwrap();
        let path = directory.path().join("buffered-only.active");
        let mut segment = ActiveSegment::create(&path, descriptor(), config()).unwrap();
        segment
            .append(
                record(Uuid::from_u128(19), 0, b"not committed"),
                Durability::Buffered,
            )
            .unwrap();
        drop(segment);

        let mut recovered = ActiveSegment::recover(&path).unwrap();
        assert_eq!(recovered.next_offset(), 40);
        assert_eq!(recovered.committed_offset(), 40);
        assert!(recovered
            .fetch(40, usize::MAX, 10)
            .unwrap()
            .records
            .is_empty());
    }

    #[test]
    fn seal_commits_buffered_records_before_publication() {
        let directory = tempdir().unwrap();
        let path = directory.path().join("seal-commit.active");
        let mut segment = ActiveSegment::create(&path, descriptor(), config()).unwrap();
        segment
            .append(
                record(Uuid::from_u128(20), 0, b"seal me"),
                Durability::Buffered,
            )
            .unwrap();
        assert_eq!(segment.committed_offset(), 40);

        let mut sealed = segment.seal().unwrap();
        let paths = SegmentPaths::from_segment(&sealed.path).unwrap();
        let boundary = read_commit_boundary(real_storage().as_ref(), &paths.commit).unwrap();
        assert_eq!(boundary.committed_offset, 41);
        assert_eq!(sealed.fetch(40, usize::MAX, 10).unwrap().records.len(), 1);
    }

    #[test]
    fn recovery_rejects_a_corrupt_commit_boundary_without_changing_data() {
        let directory = tempdir().unwrap();
        let path = directory.path().join("corrupt-commit.active");
        let mut segment = ActiveSegment::create(&path, descriptor(), config()).unwrap();
        segment
            .append(
                record(Uuid::from_u128(21), 0, b"committed"),
                Durability::Fsync,
            )
            .unwrap();
        drop(segment);
        let data_len = fs::metadata(&path).unwrap().len();
        let paths = SegmentPaths::from_active(&path).unwrap();
        let mut bytes = fs::read(&paths.commit).unwrap();
        *bytes.last_mut().unwrap() ^= 0xff;
        fs::write(&paths.commit, bytes).unwrap();

        let error = match ActiveSegment::recover(&path) {
            Ok(_) => panic!("corrupt commit boundary should fail recovery"),
            Err(error) => error,
        };
        assert!(matches!(error, LogError::CommitBoundaryMismatch(_)));
        assert_eq!(fs::metadata(&path).unwrap().len(), data_len);
    }

    #[test]
    fn recovery_rejects_a_missing_commit_boundary_without_changing_data() {
        let directory = tempdir().unwrap();
        let path = directory.path().join("missing-commit.active");
        let mut segment = ActiveSegment::create(&path, descriptor(), config()).unwrap();
        segment
            .append(
                record(Uuid::from_u128(28), 0, b"acknowledged"),
                Durability::Fsync,
            )
            .unwrap();
        drop(segment);
        let data_len = fs::metadata(&path).unwrap().len();
        let paths = SegmentPaths::from_active(&path).unwrap();
        fs::remove_file(&paths.commit).unwrap();

        let error = match ActiveSegment::recover(&path) {
            Ok(_) => panic!("missing commit boundary should fail recovery"),
            Err(error) => error,
        };
        assert!(matches!(
            error,
            LogError::Io { source, .. } if source.kind() == std::io::ErrorKind::NotFound
        ));
        assert_eq!(fs::metadata(&path).unwrap().len(), data_len);
    }

    #[test]
    fn complete_group_retry_returns_original_offsets_without_rewriting() {
        let directory = tempdir().unwrap();
        let path = directory.path().join("group-retry.active");
        let producer = Uuid::from_u128(14);
        let group = [
            record(producer, 0, b"one"),
            record(producer, 1, b"two"),
            record(producer, 2, b"three"),
        ];
        let mut segment = ActiveSegment::create(&path, descriptor(), config()).unwrap();
        segment.append_group(&group, Durability::Fsync).unwrap();
        let length = fs::metadata(&path).unwrap().len();

        let retry = segment.append_group(&group, Durability::Fsync).unwrap();
        assert_eq!(
            retry,
            vec![
                AppendOutcome::Duplicate { offset: 40 },
                AppendOutcome::Duplicate { offset: 41 },
                AppendOutcome::Duplicate { offset: 42 },
            ]
        );
        assert_eq!(fs::metadata(&path).unwrap().len(), length);
        assert_eq!(segment.next_offset(), 43);

        drop(segment);
        let mut recovered = ActiveSegment::recover(&path).unwrap();
        let retry_after_restart = recovered.append_group(&group, Durability::Fsync).unwrap();
        assert!(retry_after_restart
            .iter()
            .all(|outcome| matches!(outcome, AppendOutcome::Duplicate { .. })));
        assert_eq!(fs::metadata(&path).unwrap().len(), length);
    }

    #[test]
    fn append_group_handles_existing_and_in_group_duplicates() {
        let directory = tempdir().unwrap();
        let producer = Uuid::from_u128(22);
        let first = record(producer, 0, b"first");
        let second = record(producer, 1, b"second");
        let mut segment = ActiveSegment::create(
            directory.path().join("delta-validation.active"),
            descriptor(),
            config(),
        )
        .unwrap();
        segment.append(first.clone(), Durability::Fsync).unwrap();

        let outcomes = segment
            .append_group(&[first, second.clone(), second], Durability::Fsync)
            .unwrap();
        assert_eq!(
            outcomes,
            vec![
                AppendOutcome::Duplicate { offset: 40 },
                AppendOutcome::Appended { offset: 41 },
                AppendOutcome::Duplicate { offset: 41 },
            ]
        );
        assert_eq!(segment.next_offset(), 42);
        assert_eq!(segment.fetch(40, usize::MAX, 10).unwrap().records.len(), 2);
    }

    #[test]
    fn group_is_fully_validated_before_writing() {
        let directory = tempdir().unwrap();
        let path = directory.path().join("atomic-validation.active");
        let producer = Uuid::from_u128(5);
        let mut segment = ActiveSegment::create(&path, descriptor(), config()).unwrap();
        let before = fs::metadata(&path).unwrap().len();
        let error = segment
            .append_group(
                &[record(producer, 0, b"valid"), record(producer, 2, b"gap")],
                Durability::Buffered,
            )
            .unwrap_err();
        assert!(matches!(error, LogError::SequenceGap { expected: 1, .. }));
        assert_eq!(fs::metadata(&path).unwrap().len(), before);
        assert_eq!(segment.next_offset(), 40);
    }

    #[test]
    fn segment_capacity_is_hard_bounded_before_writing() {
        let directory = tempdir().unwrap();
        let path = directory.path().join("bounded.active");
        let producer = Uuid::from_u128(17);
        let mut bounded = config();
        bounded.max_segment_records = 1;
        let mut segment = ActiveSegment::create(&path, descriptor(), bounded).unwrap();
        segment
            .append(record(producer, 0, b"first"), Durability::Fsync)
            .unwrap();
        let length = fs::metadata(&path).unwrap().len();
        let error = segment
            .append(record(producer, 1, b"second"), Durability::Fsync)
            .unwrap_err();
        assert!(matches!(error, LogError::SegmentRecordLimit { .. }));
        assert_eq!(fs::metadata(&path).unwrap().len(), length);
        assert_eq!(segment.next_offset(), 41);
    }

    #[test]
    fn recovery_truncates_every_torn_tail_boundary_and_preserves_idempotency() {
        let producer = Uuid::from_u128(6);
        let second = record(producer, 1, b"second-record");
        let encoded_second = encode_record(&second, 1, config().max_record_bytes).unwrap();

        for retained in 0..encoded_second.len() {
            let directory = tempdir().unwrap();
            let path = directory.path().join("torn.active");
            let mut segment = ActiveSegment::create(&path, descriptor(), config()).unwrap();
            segment
                .append(record(producer, 0, b"first"), Durability::Fsync)
                .unwrap();
            drop(segment);
            let stable_len = fs::metadata(&path).unwrap().len();
            let mut file = OpenOptions::new().append(true).open(&path).unwrap();
            file.write_all(&encoded_second[..retained]).unwrap();
            file.sync_all().unwrap();
            drop(file);

            let mut recovered = ActiveSegment::recover(&path).unwrap();
            assert_eq!(recovered.next_offset(), 41, "retained={retained}");
            assert_eq!(fs::metadata(&path).unwrap().len(), stable_len);
            assert_eq!(
                recovered.append(second.clone(), Durability::Fsync).unwrap(),
                AppendOutcome::Appended { offset: 41 }
            );
        }
    }

    #[test]
    fn recovery_rejects_checksum_corruption_without_truncating() {
        let directory = tempdir().unwrap();
        let path = directory.path().join("corrupt.active");
        let mut segment = ActiveSegment::create(&path, descriptor(), config()).unwrap();
        segment
            .append(
                record(Uuid::from_u128(7), 0, b"protected"),
                Durability::Fsync,
            )
            .unwrap();
        drop(segment);
        let length = fs::metadata(&path).unwrap().len();
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&path)
            .unwrap();
        file.seek(SeekFrom::End(-33)).unwrap();
        file.write_all(&[0xff]).unwrap();
        file.sync_all().unwrap();
        drop(file);

        let error = match ActiveSegment::recover(&path) {
            Ok(_) => panic!("corruption should fail recovery"),
            Err(error) => error,
        };
        assert!(matches!(error, LogError::Corrupt { .. }));
        assert_eq!(fs::metadata(&path).unwrap().len(), length);
    }

    #[test]
    fn active_apis_reject_non_active_and_sealed_paths() {
        let directory = tempdir().unwrap();
        let invalid_path = directory.path().join("wrong.segment");
        let create_error = match ActiveSegment::create(&invalid_path, descriptor(), config()) {
            Ok(_) => panic!("non-active path should be rejected"),
            Err(error) => error,
        };
        assert!(matches!(create_error, LogError::InvalidDescriptor(_)));
        assert!(!invalid_path.exists());

        let active_path = directory.path().join("immutable.active");
        let mut active = ActiveSegment::create(&active_path, descriptor(), config()).unwrap();
        active
            .append(
                record(Uuid::from_u128(23), 0, b"immutable"),
                Durability::Fsync,
            )
            .unwrap();
        let sealed = active.seal().unwrap();
        let sealed_path = sealed.path.clone();
        drop(sealed);
        let before = fs::metadata(&sealed_path).unwrap().len();

        let recover_error = match ActiveSegment::recover(&sealed_path) {
            Ok(_) => panic!("sealed path should never become writable"),
            Err(error) => error,
        };
        assert!(matches!(recover_error, LogError::InvalidDescriptor(_)));
        assert_eq!(fs::metadata(&sealed_path).unwrap().len(), before);
        SegmentReader::open(&sealed_path).unwrap();
    }

    #[test]
    fn sealing_a_file_shorter_than_its_header_returns_corruption() {
        let directory = tempdir().unwrap();
        let path = directory.path().join("short-header.active");
        let active = ActiveSegment::create(&path, descriptor(), config()).unwrap();
        OpenOptions::new()
            .write(true)
            .open(&path)
            .unwrap()
            .set_len(0)
            .unwrap();
        let error = match active.seal() {
            Ok(_) => panic!("short active file should fail sealing"),
            Err(error) => error,
        };
        assert!(matches!(error, LogError::Corrupt { .. }));
    }

    #[test]
    fn missing_or_damaged_sparse_index_is_rebuilt_from_segment_data() {
        let directory = tempdir().unwrap();
        let active_path = directory.path().join("rebuild.active");
        let producer = Uuid::from_u128(8);
        let mut active = ActiveSegment::create(&active_path, descriptor(), config()).unwrap();
        for sequence in 0..6 {
            active
                .append(
                    record(producer, sequence, &[sequence as u8]),
                    Durability::Buffered,
                )
                .unwrap();
        }
        let sealed = active.seal().unwrap();
        let segment_path = sealed.path.clone();
        drop(sealed);
        let paths = SegmentPaths::from_segment(&segment_path).unwrap();
        fs::write(&paths.index, b"broken").unwrap();

        let mut reopened = SegmentReader::open(&segment_path).unwrap();
        assert!(fs::metadata(&paths.index).unwrap().len() > 16);
        let fetched = reopened.fetch(44, usize::MAX, 10).unwrap();
        assert_eq!(
            fetched
                .records
                .iter()
                .map(|record| record.offset)
                .collect::<Vec<_>>(),
            vec![44, 45]
        );
    }

    #[test]
    fn sealed_manifest_detects_segment_tampering() {
        let directory = tempdir().unwrap();
        let active_path = directory.path().join("tamper.active");
        let mut active = ActiveSegment::create(&active_path, descriptor(), config()).unwrap();
        active
            .append(
                record(Uuid::from_u128(9), 0, b"original"),
                Durability::Fsync,
            )
            .unwrap();
        let sealed = active.seal().unwrap();
        let segment_path = sealed.path.clone();
        drop(sealed);

        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&segment_path)
            .unwrap();
        file.seek(SeekFrom::End(-33)).unwrap();
        file.write_all(&[0xaa]).unwrap();
        file.sync_all().unwrap();
        drop(file);
        let error = match SegmentReader::open(&segment_path) {
            Ok(_) => panic!("tampering should fail verification"),
            Err(error) => error,
        };
        assert!(matches!(error, LogError::Corrupt { .. }));
    }

    #[test]
    fn sealed_reader_rejects_noncanonical_manifest_encoding() {
        let directory = tempdir().unwrap();
        let active_path = directory.path().join("manifest.active");
        let mut active = ActiveSegment::create(&active_path, descriptor(), config()).unwrap();
        active
            .append(
                record(Uuid::from_u128(15), 0, b"canonical"),
                Durability::Fsync,
            )
            .unwrap();
        let sealed = active.seal().unwrap();
        let segment_path = sealed.path.clone();
        drop(sealed);
        let paths = SegmentPaths::from_segment(&segment_path).unwrap();
        let value: serde_json::Value =
            serde_json::from_slice(&fs::read(&paths.manifest).unwrap()).unwrap();
        fs::write(&paths.manifest, serde_json::to_vec_pretty(&value).unwrap()).unwrap();

        let error = match SegmentReader::open(&segment_path) {
            Ok(_) => panic!("noncanonical manifest should fail verification"),
            Err(error) => error,
        };
        assert!(matches!(error, LogError::ManifestMismatch(_)));
    }

    #[test]
    fn lineage_rejects_self_and_future_parents() {
        let range = Uuid::from_u128(10);
        let mut invalid = descriptor();
        invalid.lineage = crate::RangeLineage {
            range_id: range,
            generation: 1,
            key_range: crate::KeyRange::new(0, 1).unwrap(),
            parents: vec![crate::ParentRange {
                range_id: range,
                generation: 0,
                key_range: crate::KeyRange::full(),
            }],
        };
        let directory = tempdir().unwrap();
        let error =
            match ActiveSegment::create(directory.path().join("invalid.active"), invalid, config())
            {
                Ok(_) => panic!("invalid lineage should be rejected"),
                Err(error) => error,
            };
        assert!(matches!(error, LogError::InvalidDescriptor(_)));

        let mut missing_parent = descriptor();
        missing_parent.lineage.generation = 1;
        let error = match ActiveSegment::create(
            directory.path().join("missing-parent.active"),
            missing_parent,
            config(),
        ) {
            Ok(_) => panic!("non-root lineage without a parent should be rejected"),
            Err(error) => error,
        };
        assert!(matches!(error, LogError::InvalidDescriptor(_)));
    }

    #[test]
    fn lineage_accepts_exact_splits_and_buddy_merges_only() {
        let parent_id = Uuid::from_u128(24);
        let left_id = Uuid::from_u128(25);
        let right_id = Uuid::from_u128(26);
        let merged_id = Uuid::from_u128(27);
        let full = crate::KeyRange::full();
        let (left, right) = full.children().unwrap();

        let left_lineage = crate::RangeLineage {
            range_id: left_id,
            generation: 1,
            key_range: left,
            parents: vec![crate::ParentRange {
                range_id: parent_id,
                generation: 0,
                key_range: full,
            }],
        };
        left_lineage.validate().unwrap();

        let merged = crate::RangeLineage {
            range_id: merged_id,
            generation: 2,
            key_range: full,
            parents: vec![
                crate::ParentRange {
                    range_id: left_id,
                    generation: 1,
                    key_range: left,
                },
                crate::ParentRange {
                    range_id: right_id,
                    generation: 1,
                    key_range: right,
                },
            ],
        };
        merged.validate().unwrap();

        let mut unrelated = left_lineage;
        unrelated.key_range = right.children().unwrap().0;
        assert!(matches!(
            unrelated.validate(),
            Err(LogError::InvalidDescriptor(_))
        ));
    }

    #[test]
    fn buddy_key_ranges_split_cover_and_rejoin_the_parent_space() {
        let full = crate::KeyRange::full();
        let (low, high) = full.children().unwrap();
        assert_eq!(low, crate::KeyRange::new(0, 1).unwrap());
        assert_eq!(high, crate::KeyRange::new(1_u64 << 63, 1).unwrap());
        assert_eq!(low.buddy().unwrap(), high);
        assert_eq!(high.buddy().unwrap(), low);
        assert!(low.contains(0));
        assert!(low.contains((1_u64 << 63) - 1));
        assert!(!low.contains(1_u64 << 63));
        assert!(high.contains(u64::MAX));
        assert!(crate::KeyRange::new(1, 1).is_err());
        assert!(!crate::KeyRange {
            prefix: 0,
            prefix_bits: 65,
        }
        .contains(0));
    }

    #[test]
    fn group_limit_accounts_for_encoded_record_overhead() {
        let mut too_small = config();
        too_small.max_record_bytes = 1024;
        too_small.max_group_bytes = 1024;
        assert!(matches!(
            too_small.validate(),
            Err(LogError::InvalidConfig(_))
        ));

        too_small.max_group_bytes =
            u64::from(too_small.max_record_bytes) + crate::types::RECORD_FRAME_OVERHEAD_BYTES;
        too_small.validate().unwrap();
    }

    #[test]
    fn v1_commit_boundary_matches_golden_vector() {
        let encoded = encode_commit_boundary(CommitBoundary {
            segment_id: Uuid::parse_str("00112233-4455-6677-8899-aabbccddeeff").unwrap(),
            committed_offset: 43,
            content_bytes: 97,
        });
        assert_eq!(
            hex(&encoded),
            concat!(
                "56544f50434d5431000100112233445566778899aabbccddeeff000000000000002b0000000000000061",
                "ffcea3ae94b0a0d03671c2444bedf54ac68b306f03a4caeb34789ae36b6a827f"
            )
        );
    }

    #[test]
    fn v1_manifest_matches_canonical_golden_json() {
        let manifest = SegmentManifest {
            format: FORMAT_NAME.to_owned(),
            version: FORMAT_VERSION,
            descriptor: descriptor(),
            record_count: 2,
            first_offset: Some(40),
            next_offset: 42,
            content_bytes: 200,
            blake3_root: "00".repeat(32),
            index_stride: 2,
        };
        let encoded = canonical_manifest_bytes(&manifest).unwrap();
        assert_eq!(
            String::from_utf8(encoded).unwrap(),
            concat!(
                "{\"format\":\"vtop-native-segment\",\"version\":1,\"descriptor\":{",
                "\"segment_id\":\"00000000-0000-0000-0000-000000000001\",",
                "\"topic\":\"events.v1\",\"topic_epoch\":7,\"lineage\":{",
                "\"range_id\":\"00000000-0000-0000-0000-000000000002\",",
                "\"generation\":0,\"key_range\":{\"prefix\":0,\"prefix_bits\":0}},",
                "\"base_offset\":40},\"record_count\":2,\"first_offset\":40,",
                "\"next_offset\":42,\"content_bytes\":200,",
                "\"blake3_root\":\"0000000000000000000000000000000000000000000000000000000000000000\",",
                "\"index_stride\":2}\n"
            )
        );
    }

    #[test]
    fn v1_commit_boundary_rejects_magic_version_checksum_and_trailing_bytes() {
        let directory = tempdir().unwrap();
        let path = directory.path().join("marker.commit");
        let golden = encode_commit_boundary(CommitBoundary {
            segment_id: Uuid::from_u128(1),
            committed_offset: 41,
            content_bytes: 100,
        });

        for mutation in 0..4 {
            let mut bytes = golden.clone();
            match mutation {
                0 => bytes[0] ^= 0xff,
                1 => bytes[8..10].copy_from_slice(&(COMMIT_VERSION + 1).to_be_bytes()),
                2 => *bytes.last_mut().unwrap() ^= 0xff,
                3 => bytes.push(0),
                _ => unreachable!(),
            }
            fs::write(&path, bytes).unwrap();
            assert!(matches!(
                read_commit_boundary(real_storage().as_ref(), &path),
                Err(LogError::CommitBoundaryMismatch(_))
            ));
        }
    }

    #[test]
    fn v1_manifest_rejects_trailing_bytes() {
        let directory = tempdir().unwrap();
        let active_path = directory.path().join("trailing-manifest.active");
        let mut active = ActiveSegment::create(&active_path, descriptor(), config()).unwrap();
        active
            .append(
                record(Uuid::from_u128(29), 0, b"manifest"),
                Durability::Fsync,
            )
            .unwrap();
        let sealed = active.seal().unwrap();
        let segment_path = sealed.path.clone();
        drop(sealed);
        let paths = SegmentPaths::from_segment(&segment_path).unwrap();
        OpenOptions::new()
            .append(true)
            .open(&paths.manifest)
            .unwrap()
            .write_all(b"\n")
            .unwrap();

        assert!(matches!(
            SegmentReader::open(&segment_path),
            Err(LogError::ManifestMismatch(_))
        ));
    }

    fn hex(bytes: &[u8]) -> String {
        const HEX: &[u8; 16] = b"0123456789abcdef";
        let mut encoded = String::with_capacity(bytes.len() * 2);
        for byte in bytes {
            encoded.push(HEX[(byte >> 4) as usize] as char);
            encoded.push(HEX[(byte & 0x0f) as usize] as char);
        }
        encoded
    }

    fn descriptor_v2() -> SegmentDescriptorV2 {
        SegmentDescriptorV2 {
            segment_id: Uuid::parse_str("00112233-4455-6677-8899-aabbccddeeff").unwrap(),
            topic: "audit.v1".to_owned(),
            topic_epoch: 3,
            lineage: crate::RangeLineage::root(
                Uuid::parse_str("ffeeddcc-bbaa-9988-7766-554433221100").unwrap(),
            ),
            base_offset: 42,
            segment_generation: 7,
            creation_node_id: Uuid::parse_str("12345678-9abc-def0-1234-56789abcdef0").unwrap(),
            creation_fencing_epoch: 5,
        }
    }

    fn config_v2() -> SegmentConfigV2 {
        SegmentConfigV2 {
            max_record_bytes: 1024,
            max_group_bytes: 4096,
            max_segment_bytes: 16 * 1024,
            max_segment_records: 100,
            index_stride: 2,
            chunk_size: 64 * 1024,
        }
    }

    fn record_v2(producer: Uuid, epoch: u64, sequence: u64, value: &[u8]) -> LogRecord {
        LogRecord {
            producer_id: producer,
            producer_epoch: epoch,
            sequence,
            timestamp_millis: 1_700_000_000_000 + sequence as i64,
            attributes: 0,
            key: b"key".to_vec(),
            value: value.to_vec(),
        }
    }

    fn commit_key() -> SegmentCommitKey {
        let key_hex: String = (0..32).map(|byte| format!("{byte:02x}")).collect();
        SegmentCommitKey::from_hex(&key_hex).unwrap()
    }

    /// The fixed workload behind the v2 sealed-bundle golden vectors.
    fn golden_v2_bundle(directory: &Path) -> PathBuf {
        let active = directory.join("golden.active");
        let producer = Uuid::parse_str("01020304-0506-0708-090a-0b0c0d0e0f10").unwrap();
        let mut segment = ActiveSegment::create_v2(&active, descriptor_v2(), config_v2()).unwrap();
        for sequence in 0..3_u64 {
            segment
                .append(
                    LogRecord {
                        producer_id: producer,
                        producer_epoch: 2,
                        sequence,
                        timestamp_millis: 1_700_000_000_000 + sequence as i64,
                        attributes: 0,
                        key: format!("key-{sequence}").into_bytes(),
                        value: format!("value-{sequence}").into_bytes(),
                    },
                    Durability::Fsync,
                )
                .unwrap();
        }
        drop(segment.seal_v2(Some(&commit_key())).unwrap());
        directory.join("golden.segment")
    }

    #[test]
    fn v2_sealed_bundle_matches_golden_manifest_sidecar_and_statement_mac() {
        let directory = tempdir().unwrap();
        let sealed = golden_v2_bundle(directory.path());

        let manifest_json =
            String::from_utf8(fs::read(directory.path().join("golden.manifest.json")).unwrap())
                .unwrap();
        assert_eq!(
            manifest_json,
            concat!(
                "{\"format\":\"vtop-native-segment\",\"version\":2,\"record_schema_version\":2,",
                "\"descriptor\":{\"segment_id\":\"00112233-4455-6677-8899-aabbccddeeff\",",
                "\"topic\":\"audit.v1\",\"topic_epoch\":3,\"lineage\":{",
                "\"range_id\":\"ffeeddcc-bbaa-9988-7766-554433221100\",\"generation\":0,",
                "\"key_range\":{\"prefix\":0,\"prefix_bits\":0}},\"base_offset\":42,",
                "\"segment_generation\":7,",
                "\"creation_node_id\":\"12345678-9abc-def0-1234-56789abcdef0\",",
                "\"creation_fencing_epoch\":5},\"record_count\":3,\"first_offset\":42,",
                "\"next_offset\":45,\"content_bytes\":342,\"committed_high_watermark\":45,",
                "\"producer_summary\":[{\"producer_id\":\"01020304-0506-0708-090a-0b0c0d0e0f10\",",
                "\"producer_epoch\":2,\"first_sequence\":0,\"last_sequence\":2,\"record_count\":3}],",
                "\"chunk_size\":65536,\"chunk_count\":1,\"chunk_tree_scheme\":\"vtop-b3tree-v1\",",
                "\"chunk_tree_root\":",
                "\"784d2e353d3670f37821cd064ca122800b36707b8c0ba5c638a03b84d29007d8\",",
                "\"index_stride\":2,\"sealing_node_id\":\"12345678-9abc-def0-1234-56789abcdef0\",",
                "\"sealing_fencing_epoch\":5,\"evidence\":{\"replicas\":[],\"tiers\":[]},",
                "\"commit_statement\":{\"statement_version\":1,\"scheme\":\"blake3-keyed\",",
                "\"key_id\":\"\",\"segment_id\":\"00112233-4455-6677-8899-aabbccddeeff\",",
                "\"segment_generation\":7,\"topic\":\"audit.v1\",\"topic_epoch\":3,",
                "\"range_id\":\"ffeeddcc-bbaa-9988-7766-554433221100\",\"range_generation\":0,",
                "\"base_offset\":42,\"committed_high_watermark\":45,\"content_bytes\":342,",
                "\"chunk_tree_root\":",
                "\"784d2e353d3670f37821cd064ca122800b36707b8c0ba5c638a03b84d29007d8\",",
                "\"manifest_core_digest\":",
                "\"747d3e48fc3f74eb209a291231e92065bc4dfa2a9d4c1bfef73bd88bc001929b\",",
                "\"mac\":\"1bb2f9c894238bde46c3f9ea2b12531c0e04004ed5f09a8f36336ce0c953d59c\"}}\n"
            )
        );
        // One 342-byte chunk: the sidecar carries a single leaf that is also
        // the chunk-tree root pinned in the manifest.
        assert_eq!(
            hex(&fs::read(directory.path().join("golden.chunks")).unwrap()),
            concat!(
                "56544f5043484b310001000100000000000000000001",
                "784d2e353d3670f37821cd064ca122800b36707b8c0ba5c638a03b84d29007d8",
                "2bbd5785ec3faf653d5a957c241130d89edc210c540e4e8ce44749d7ce739443"
            )
        );
        let manifest: SegmentManifestV2 = serde_json::from_str(&manifest_json).unwrap();
        let statement = manifest.commit_statement.unwrap();
        assert_eq!(
            statement.mac,
            "1bb2f9c894238bde46c3f9ea2b12531c0e04004ed5f09a8f36336ce0c953d59c"
        );
        statement.verify(Some(&commit_key())).unwrap();
        drop(SegmentReader::open(&sealed).unwrap());
    }

    #[test]
    fn v2_round_trip_appends_recovers_seals_and_fetches_byte_identically() {
        let directory = tempdir().unwrap();
        let path = directory.path().join("round-trip.active");
        let first = Uuid::from_u128(31);
        let second = Uuid::from_u128(32);
        let workload = [
            (record_v2(first, 0, 0, b"alpha"), Durability::Fsync),
            (record_v2(second, 1, 0, b"beta"), Durability::Buffered),
            (record_v2(first, 0, 1, b"gamma"), Durability::Fsync),
            (record_v2(second, 2, 0, b"delta"), Durability::Buffered),
            (record_v2(second, 2, 1, b"epsilon"), Durability::Fsync),
        ];
        let mut segment = ActiveSegment::create_v2(&path, descriptor_v2(), config_v2()).unwrap();
        assert_eq!(segment.format_version(), crate::FORMAT_VERSION_V2);
        assert_eq!(segment.descriptor_v2().unwrap(), &descriptor_v2());
        assert_eq!(segment.config_v2().unwrap(), config_v2());
        for (index, (record, durability)) in workload.iter().enumerate() {
            assert_eq!(
                segment.append(record.clone(), *durability).unwrap(),
                AppendOutcome::Appended {
                    offset: 42 + index as u64
                }
            );
        }
        drop(segment);

        let mut recovered = ActiveSegment::recover(&path).unwrap();
        assert_eq!(recovered.next_offset(), 47);
        assert_eq!(recovered.committed_offset(), 47);
        // Recovery rebuilds per-(producer, epoch) state: a fresh sequence
        // under the fenced epoch is rejected while the duplicate retry of an
        // already persisted old-epoch record still answers its offset.
        assert!(matches!(
            recovered.append(record_v2(second, 1, 1, b"stale"), Durability::Buffered),
            Err(LogError::ProducerFenced {
                latest_epoch: 2,
                actual_epoch: 1,
                ..
            })
        ));
        assert_eq!(
            recovered
                .append(record_v2(second, 1, 0, b"beta"), Durability::Buffered)
                .unwrap(),
            AppendOutcome::Duplicate { offset: 43 }
        );

        let mut sealed = recovered.seal_v2(None).unwrap();
        assert_eq!(sealed.format_version(), crate::FORMAT_VERSION_V2);
        let manifest = sealed.manifest_v2().unwrap().clone();
        assert_eq!(manifest.record_count, 5);
        assert_eq!(manifest.first_offset, Some(42));
        assert_eq!(manifest.next_offset, 47);
        assert_eq!(manifest.committed_high_watermark, 47);
        assert_eq!(manifest.chunk_count, 1);
        assert_eq!(manifest.chunk_size, 64 * 1024);
        assert_eq!(manifest.chunk_tree_scheme, crate::CHUNK_TREE_SCHEME_V1);
        assert!(manifest.commit_statement.is_none());
        let mut summaries = manifest.producer_summary.clone();
        summaries.sort_by_key(|entry| (entry.producer_id, entry.producer_epoch));
        assert_eq!(summaries, manifest.producer_summary);
        assert_eq!(
            manifest
                .producer_summary
                .iter()
                .map(|entry| (
                    entry.producer_epoch,
                    entry.first_sequence,
                    entry.last_sequence
                ))
                .collect::<Vec<_>>(),
            vec![(0, 0, 1), (1, 0, 0), (2, 0, 1)]
        );

        let fetched = sealed.fetch(42, usize::MAX, usize::MAX).unwrap();
        assert_eq!(fetched.records.len(), workload.len());
        for (index, fetched_record) in fetched.records.iter().enumerate() {
            assert_eq!(fetched_record.offset, 42 + index as u64);
            assert_eq!(fetched_record.record, workload[index].0);
        }
        let cursor = sealed.cursor(44).unwrap();
        assert_eq!(cursor.segment_root, manifest.chunk_tree_root);
        assert_eq!(cursor.topic_epoch, 3);

        // The reopened reader observes byte-identical records and metadata.
        let segment_path = directory.path().join("round-trip.segment");
        let mut reopened = SegmentReader::open(&segment_path).unwrap();
        assert_eq!(reopened.manifest_v2().unwrap(), &manifest);
        assert_eq!(reopened.descriptor_v2().unwrap(), &descriptor_v2());
        let refetched = reopened.fetch(42, usize::MAX, usize::MAX).unwrap();
        assert_eq!(refetched.records, fetched.records);
    }

    #[test]
    fn v2_producer_epoch_rules_enforce_fencing_scoping_and_cross_epoch_duplicates() {
        let directory = tempdir().unwrap();
        let path = directory.path().join("epochs.active");
        let producer = Uuid::from_u128(33);
        let mut segment = ActiveSegment::create_v2(&path, descriptor_v2(), config_v2()).unwrap();

        assert_eq!(
            segment
                .append(record_v2(producer, 0, 0, b"x"), Durability::Fsync)
                .unwrap(),
            AppendOutcome::Appended { offset: 42 }
        );
        // Each (producer, epoch) starts at sequence zero.
        assert!(matches!(
            segment.append(record_v2(producer, 2, 3, b"late"), Durability::Buffered),
            Err(LogError::FirstSequence { actual: 3, .. })
        ));
        assert_eq!(
            segment
                .append(record_v2(producer, 1, 0, b"y"), Durability::Fsync)
                .unwrap(),
            AppendOutcome::Appended { offset: 43 }
        );
        assert!(matches!(
            segment.append(record_v2(producer, 1, 5, b"gap"), Durability::Buffered),
            Err(LogError::SequenceGap {
                expected: 1,
                actual: 5,
                ..
            })
        ));
        // A duplicate retry across epochs stays a duplicate; a conflicting
        // retry stays a conflict; only a fresh old-epoch sequence is fenced.
        assert_eq!(
            segment
                .append(record_v2(producer, 0, 0, b"x"), Durability::Buffered)
                .unwrap(),
            AppendOutcome::Duplicate { offset: 42 }
        );
        assert!(matches!(
            segment.append(record_v2(producer, 0, 0, b"z"), Durability::Buffered),
            Err(LogError::SequenceConflict { sequence: 0, .. })
        ));
        assert!(matches!(
            segment.append(record_v2(producer, 0, 1, b"fresh"), Durability::Buffered),
            Err(LogError::ProducerFenced {
                latest_epoch: 1,
                actual_epoch: 0,
                ..
            })
        ));

        // Schema v2 still reserves every attribute bit.
        let mut flagged = record_v2(producer, 1, 1, b"flagged");
        flagged.attributes = 1;
        assert!(matches!(
            segment.append(flagged, Durability::Buffered),
            Err(LogError::UnsupportedRecordField("attributes"))
        ));

        // A group is fully validated before any byte is written: an in-group
        // epoch regression rejects the whole group.
        let length = fs::metadata(&path).unwrap().len();
        assert!(matches!(
            segment.append_group(
                &[
                    record_v2(producer, 3, 0, b"newer"),
                    record_v2(producer, 2, 0, b"older"),
                ],
                Durability::Fsync,
            ),
            Err(LogError::ProducerFenced {
                latest_epoch: 3,
                actual_epoch: 2,
                ..
            })
        ));
        assert_eq!(fs::metadata(&path).unwrap().len(), length);
        assert_eq!(segment.next_offset(), 44);
    }

    /// Limits wide enough for tests that fill a whole retry window.
    fn window_config_v2() -> SegmentConfigV2 {
        SegmentConfigV2 {
            max_record_bytes: 1024,
            max_group_bytes: 1024 * 1024,
            max_segment_bytes: 64 * 1024 * 1024,
            max_segment_records: 1_000_000,
            index_stride: 1024,
            chunk_size: 64 * 1024,
        }
    }

    fn session_record(producer: Uuid, epoch: u64, sequence: u64) -> LogRecord {
        record_v2(producer, epoch, sequence, &sequence.to_be_bytes())
    }

    fn append_session(segment: &mut ActiveSegment, producer: Uuid, epoch: u64, count: u64) {
        for start in (0..count).step_by(500) {
            let group: Vec<_> = (start..(start + 500).min(count))
                .map(|sequence| session_record(producer, epoch, sequence))
                .collect();
            segment.append_group(&group, Durability::Buffered).unwrap();
        }
        segment.commit().unwrap();
    }

    fn frontier(segment: &ActiveSegment) -> ProducerSnapshot {
        snapshot_of(&segment.producer_states, &segment.producer_epochs)
    }

    fn remembered(snapshot: &ProducerSnapshot) -> u64 {
        let entries = snapshot.producers.values();
        entries.map(|entry| entry.seen.len() as u64).sum()
    }

    /// The producer state a restart rebuilds from the segments is the state
    /// the running writer holds, entry for entry, at every point: while the
    /// window fills, after epochs push older ones out of it, across a roll,
    /// and with a second producer interleaved. So a restarted replica and a
    /// running one answer every retry alike (#727).
    #[test]
    fn producer_windows_rebuilt_at_recovery_equal_the_ones_kept_live() {
        let directory = tempdir().unwrap();
        let (one, two) = (Uuid::from_u128(33), Uuid::from_u128(34));
        let path = |base| {
            let name = format!("{}.active", segment_stem(base));
            directory.path().join(name)
        };
        let base = descriptor_v2().base_offset;
        let mut live =
            ActiveSegment::create_v2(path(base), descriptor_v2(), window_config_v2()).unwrap();
        for epoch in 1..=6 {
            append_session(&mut live, one, epoch, 17_000);
            append_session(&mut live, two, epoch, 1_300);
            let recovered = ActiveSegment::recover(live.path()).unwrap();
            assert!(
                frontier(&recovered) == frontier(&live),
                "recovery rebuilt another window after epoch {epoch}"
            );
            if epoch == 3 {
                let successor_id = Uuid::from_u128(9);
                live = roll_in(&Env::real(), live, successor_id).unwrap().1;
                let recovered = ActiveSegment::recover(live.path()).unwrap();
                assert!(frontier(&recovered) == frontier(&live), "after a roll");
            }
        }
        let kept = remembered(&frontier(&live));
        assert_eq!(kept, PRODUCER_SEQUENCE_WINDOW + 6 * 1_300);
    }

    /// A sidecar written before a producer's epochs shared one window
    /// remembers more than this release keeps. It opens, an interrupted roll
    /// of the earlier release is still repaired with it, it is left as it is
    /// until its segment goes, and the next one written is within the bound.
    #[test]
    fn a_sidecar_that_remembers_every_epoch_in_full_opens_and_the_next_one_is_bounded() {
        const OLD: u64 = 1_000;
        const KEPT: u64 = 500;
        const NEW: u64 = PRODUCER_SEQUENCE_WINDOW - KEPT;
        let directory = tempdir().unwrap();
        let producer = Uuid::from_u128(33);
        let base = descriptor_v2().base_offset;
        let name = format!("{}.active", segment_stem(base));
        let path = directory.path().join(name);
        let mut first =
            ActiveSegment::create_v2(path, descriptor_v2(), window_config_v2()).unwrap();
        append_session(&mut first, producer, 1, OLD);
        append_session(&mut first, producer, 2, NEW);
        let (_, successor) = roll_in(&Env::real(), first, Uuid::from_u128(9)).unwrap();
        let paths = SegmentPaths::from_active(successor.path()).unwrap();
        drop(successor);

        let mut earlier = ProducerSnapshot::decode(&fs::read(&paths.producers).unwrap()).unwrap();
        let old_epoch = earlier.producers.get_mut(&(producer, 1)).unwrap();
        assert_eq!(old_epoch.seen.len() as u64, KEPT);
        assert_eq!(old_epoch.record_count, OLD);
        let forgotten = (0..OLD - KEPT).map(|sequence| {
            let record = session_record(producer, 1, sequence);
            crate::producer_snapshot::SnapshotSeen {
                sequence,
                offset: base + sequence,
                content_hash: *record_content_hash(&record).as_bytes(),
            }
        });
        old_epoch.seen = forgotten.chain(old_epoch.seen.clone()).collect();
        let earlier = earlier.encode().unwrap();
        fs::write(&paths.producers, &earlier).unwrap();
        fs::remove_file(&paths.commit).unwrap();

        let mut set = crate::SegmentSet::open_in(&Env::real(), directory.path())
            .expect("the interrupted roll is repaired")
            .expect("the range exists");
        assert_eq!(set.next_offset(), base + OLD + NEW);
        let next = session_record(producer, 2, NEW);
        set.append_group_minting(&[next], Durability::Fsync)
            .unwrap();
        set.roll(Uuid::from_u128(10)).unwrap();

        assert!(fs::read(&paths.producers).unwrap() == earlier);
        let bounded = SegmentPaths::from_active(set.active().path()).unwrap();
        let bounded = ProducerSnapshot::decode(&fs::read(bounded.producers).unwrap()).unwrap();
        assert_eq!(remembered(&bounded), PRODUCER_SEQUENCE_WINDOW);
    }

    #[test]
    fn v1_segments_reject_seal_v2_and_version_accessors_disagree_by_format() {
        let directory = tempdir().unwrap();
        let v1 = ActiveSegment::create(
            directory.path().join("v1-only.active"),
            descriptor(),
            config(),
        )
        .unwrap();
        assert_eq!(v1.format_version(), FORMAT_VERSION);
        assert!(v1.descriptor_v2().is_none());
        assert!(v1.config_v2().is_none());
        assert!(matches!(
            v1.seal_v2(Some(&commit_key())),
            Err(LogError::InvalidDescriptor(_))
        ));

        // seal() on a v2 segment publishes a v2 manifest without a statement.
        let v2 = ActiveSegment::create_v2(
            directory.path().join("v2-only.active"),
            descriptor_v2(),
            config_v2(),
        )
        .unwrap();
        let sealed = v2.seal().unwrap();
        let manifest = sealed.manifest_v2().unwrap();
        assert_eq!(manifest.version, crate::FORMAT_VERSION_V2);
        assert_eq!(manifest.record_count, 0);
        assert_eq!(manifest.chunk_count, 0);
        assert!(manifest.commit_statement.is_none());
    }

    #[test]
    fn v2_corruption_in_each_region_is_detected_and_never_silently_accepted() {
        let producer = Uuid::from_u128(34);
        let key = commit_key();
        let build = |directory: &Path| -> PathBuf {
            let active = directory.join("guarded.active");
            let mut segment =
                ActiveSegment::create_v2(&active, descriptor_v2(), config_v2()).unwrap();
            segment
                .append_group(
                    &[
                        record_v2(producer, 4, 0, b"guarded-a"),
                        record_v2(producer, 4, 1, b"guarded-b"),
                    ],
                    Durability::Fsync,
                )
                .unwrap();
            drop(segment.seal_v2(Some(&key)).unwrap());
            directory.join("guarded.segment")
        };
        let header_len =
            crate::codec_v2::encode_header_v2(&SegmentHeaderV2::new(descriptor_v2(), config_v2()))
                .unwrap()
                .len() as u64;

        let flip = |path: &Path, position: u64| {
            let mut file = OpenOptions::new()
                .read(true)
                .write(true)
                .open(path)
                .unwrap();
            file.seek(SeekFrom::Start(position)).unwrap();
            let mut byte = [0_u8; 1];
            std::io::Read::read_exact(&mut file, &mut byte).unwrap();
            file.seek(SeekFrom::Start(position)).unwrap();
            file.write_all(&[byte[0] ^ 0xff]).unwrap();
            file.sync_all().unwrap();
        };

        // Header, record frame, and producer-epoch field mutations are all
        // corruption; the epoch bytes sit at frame offset 12 + 8 + 16.
        for position in [0, header_len + 20, header_len + 12 + 8 + 16] {
            let directory = tempdir().unwrap();
            let sealed = build(directory.path());
            flip(&sealed, position);
            assert!(
                matches!(SegmentReader::open(&sealed), Err(LogError::Corrupt { .. })),
                "byte {position} was accepted"
            );
        }

        // The chunk sidecar is a rebuildable cache: leaf corruption and
        // deletion are detected and repaired to canonical bytes on open.
        let directory = tempdir().unwrap();
        let sealed = build(directory.path());
        let chunks = directory.path().join("guarded.chunks");
        let pristine = fs::read(&chunks).unwrap();
        flip(&chunks, (pristine.len() - 40) as u64);
        drop(SegmentReader::open(&sealed).unwrap());
        assert_eq!(fs::read(&chunks).unwrap(), pristine);
        fs::remove_file(&chunks).unwrap();
        drop(SegmentReader::open(&sealed).unwrap());
        assert_eq!(fs::read(&chunks).unwrap(), pristine);
        rebuild_chunk_index(&sealed).unwrap();
        assert_eq!(fs::read(&chunks).unwrap(), pristine);

        // A manifest whose chunk-tree root no longer matches the bytes fails
        // even when the encoding stays canonical.
        let manifest_path = directory.path().join("guarded.manifest.json");
        let manifest_bytes = fs::read(&manifest_path).unwrap();
        let mut manifest: SegmentManifestV2 = serde_json::from_slice(&manifest_bytes).unwrap();
        let original = manifest.clone();
        manifest.chunk_tree_root = "ab".repeat(32);
        fs::write(
            &manifest_path,
            canonical_manifest_v2_bytes(&manifest).unwrap(),
        )
        .unwrap();
        assert!(matches!(
            SegmentReader::open(&sealed),
            Err(LogError::ManifestMismatch(_))
        ));

        // A commit statement that no longer restates the manifest core fails
        // at open; a forged MAC survives structural checks but fails keyed
        // verification.
        let mut restated = original.clone();
        restated
            .commit_statement
            .as_mut()
            .unwrap()
            .committed_high_watermark += 1;
        fs::write(
            &manifest_path,
            canonical_manifest_v2_bytes(&restated).unwrap(),
        )
        .unwrap();
        assert!(matches!(
            SegmentReader::open(&sealed),
            Err(LogError::ManifestMismatch(_))
        ));

        let mut forged = original.clone();
        forged.commit_statement.as_mut().unwrap().mac = "00".repeat(32);
        fs::write(
            &manifest_path,
            canonical_manifest_v2_bytes(&forged).unwrap(),
        )
        .unwrap();
        let reader = SegmentReader::open(&sealed).unwrap();
        let statement = reader
            .manifest_v2()
            .unwrap()
            .commit_statement
            .clone()
            .unwrap();
        assert!(matches!(
            statement.verify(Some(&key)),
            Err(LogError::ManifestMismatch(_))
        ));

        // The untampered statement verifies with the sealing key and rejects
        // the wrong key.
        fs::write(
            &manifest_path,
            canonical_manifest_v2_bytes(&original).unwrap(),
        )
        .unwrap();
        let reader = SegmentReader::open(&sealed).unwrap();
        let statement = reader
            .manifest_v2()
            .unwrap()
            .commit_statement
            .clone()
            .unwrap();
        statement.verify(Some(&key)).unwrap();
        let wrong = SegmentCommitKey::from_hex(&"11".repeat(32)).unwrap();
        assert!(statement.verify(Some(&wrong)).is_err());
    }

    #[test]
    fn v2_chunk_tree_crosses_boundaries_and_root_is_stable_across_recover_and_reopen() {
        let config = SegmentConfigV2 {
            max_record_bytes: 64 * 1024,
            max_group_bytes: 128 * 1024,
            max_segment_bytes: 1024 * 1024,
            max_segment_records: 100,
            index_stride: 2,
            chunk_size: 64 * 1024,
        };
        let producer = Uuid::from_u128(35);
        let values: Vec<Vec<u8>> = (0..5_u8).map(|index| vec![index; 40 * 1024]).collect();
        let workload = |path: &Path| {
            let mut segment = ActiveSegment::create_v2(path, descriptor_v2(), config).unwrap();
            for (sequence, value) in values.iter().enumerate() {
                segment
                    .append(
                        record_v2(producer, 1, sequence as u64, value),
                        Durability::Fsync,
                    )
                    .unwrap();
            }
            segment
        };

        let direct_directory = tempdir().unwrap();
        let direct_path = direct_directory.path().join("direct.active");
        let direct = workload(&direct_path).seal_v2(None).unwrap();
        let direct_manifest = direct.manifest_v2().unwrap().clone();
        // Five ~40 KiB frames span at least three 64 KiB chunks, so the root
        // commits across multiple chunk boundaries.
        assert!(
            direct_manifest.chunk_count >= 3,
            "{}",
            direct_manifest.chunk_count
        );

        let recovered_directory = tempdir().unwrap();
        let recovered_path = recovered_directory.path().join("recovered.active");
        drop(workload(&recovered_path));
        let recovered = ActiveSegment::recover(&recovered_path)
            .unwrap()
            .seal_v2(None)
            .unwrap();
        let recovered_manifest = recovered.manifest_v2().unwrap();
        assert_eq!(
            recovered_manifest.chunk_tree_root,
            direct_manifest.chunk_tree_root
        );
        assert_eq!(recovered_manifest.chunk_count, direct_manifest.chunk_count);

        let mut reopened =
            SegmentReader::open(recovered_directory.path().join("recovered.segment")).unwrap();
        assert_eq!(
            reopened.manifest_v2().unwrap().chunk_tree_root,
            direct_manifest.chunk_tree_root
        );
        let fetched = reopened.fetch(42, usize::MAX, usize::MAX).unwrap();
        assert_eq!(fetched.records.len(), values.len());
        for (index, fetched_record) in fetched.records.iter().enumerate() {
            assert_eq!(fetched_record.record.value, values[index]);
        }
    }

    /// Ten records in, five out, and the survivors are still readable — both
    /// now and after a reopen, which is where a truncation that only edited
    /// memory would come apart.
    #[test]
    fn truncation_drops_the_tail_and_survives_reopen() {
        let directory = tempdir().unwrap();
        let active_path = directory.path().join("truncate.active");
        let producer = Uuid::from_u128(9);
        {
            let mut segment = ActiveSegment::create(&active_path, descriptor(), config()).unwrap();
            for sequence in 0..10 {
                segment
                    .append(
                        record(producer, sequence, format!("v{sequence}").as_bytes()),
                        Durability::Fsync,
                    )
                    .unwrap();
            }
            assert_eq!(segment.next_offset(), 50);

            let outcome = segment.truncate_to(45).unwrap();
            assert_eq!(outcome.records_removed, 5);
            assert_eq!(outcome.next_offset, 45);
            assert!(outcome.bytes_removed > 0);
            assert_eq!(segment.next_offset(), 45);
            assert_eq!(segment.committed_offset(), 45);

            let fetched = segment.fetch(40, 64 * 1024, 100).unwrap();
            assert_eq!(fetched.records.len(), 5);
            assert_eq!(fetched.records[4].record.value, b"v4".to_vec());
        }

        let reopened = ActiveSegment::recover(&active_path).unwrap();
        assert_eq!(reopened.next_offset(), 45);
        assert_eq!(
            reopened.recovery_report().truncated_bytes,
            0,
            "the truncation was already durable; recovery should have nothing left to clean up"
        );
    }

    /// The producer sequence state must come back with the records, not stay at
    /// the high-water mark it reached before the truncation.
    ///
    /// This is the test that catches a truncation which only moved offsets. If
    /// the state were carried forward, re-appending sequence 5 would be
    /// rejected as a duplicate — the replica would have thrown the record away
    /// and then refused to accept it again, which is a silent hole in the log
    /// rather than a repair.
    #[test]
    fn truncation_rewinds_producer_state_so_discarded_sequences_can_be_rewritten() {
        let directory = tempdir().unwrap();
        let active_path = directory.path().join("producer-rewind.active");
        let producer = Uuid::from_u128(11);
        let mut segment = ActiveSegment::create(&active_path, descriptor(), config()).unwrap();
        for sequence in 0..10 {
            segment
                .append(
                    record(producer, sequence, format!("first-{sequence}").as_bytes()),
                    Durability::Fsync,
                )
                .unwrap();
        }

        segment.truncate_to(45).unwrap();

        // Sequence 5 was discarded, so it is once again the next one expected.
        let outcome = segment
            .append(record(producer, 5, b"rewritten"), Durability::Fsync)
            .unwrap();
        assert_eq!(outcome.offset(), 45);
        assert_eq!(segment.next_offset(), 46);

        let fetched = segment.fetch(45, 64 * 1024, 10).unwrap();
        assert_eq!(fetched.records[0].record.value, b"rewritten".to_vec());
    }

    /// A truncated segment must be byte-for-byte indistinguishable from one
    /// that only ever held the surviving records.
    ///
    /// The content root is a one-way hash, so this fails unless the accumulator
    /// was genuinely rebuilt from the surviving bytes. Carrying the old hasher
    /// forward would still produce a plausible-looking root — just one that no
    /// longer describes the file, which nothing would notice until a proof was
    /// checked against it.
    #[test]
    fn a_truncated_segment_seals_to_the_same_root_as_one_that_never_grew() {
        let directory = tempdir().unwrap();
        let producer = Uuid::from_u128(13);

        let grew_then_shrank = directory.path().join("grew.active");
        let mut segment = ActiveSegment::create(&grew_then_shrank, descriptor(), config()).unwrap();
        for sequence in 0..10 {
            segment
                .append(
                    record(producer, sequence, format!("v{sequence}").as_bytes()),
                    Durability::Fsync,
                )
                .unwrap();
        }
        segment.truncate_to(45).unwrap();
        let truncated_root = segment.seal().unwrap().manifest().blake3_root.clone();

        let never_grew = directory.path().join("small.active");
        let mut segment = ActiveSegment::create(&never_grew, descriptor(), config()).unwrap();
        for sequence in 0..5 {
            segment
                .append(
                    record(producer, sequence, format!("v{sequence}").as_bytes()),
                    Durability::Fsync,
                )
                .unwrap();
        }
        let pristine_root = segment.seal().unwrap().manifest().blake3_root.clone();

        assert_eq!(
            truncated_root, pristine_root,
            "a truncated log must hash as the log it now is, not as the log it used to be"
        );
    }

    /// A crash between the two durable steps must be recoverable.
    ///
    /// The boundary is written before the file shrinks, so the window looks
    /// like a file longer than its boundary — a torn tail, which recovery
    /// already truncates. Simulated by writing the smaller boundary and
    /// stopping there, which is exactly what a crash in that window leaves
    /// behind.
    #[test]
    fn a_crash_between_the_boundary_and_the_file_completes_on_recovery() {
        let directory = tempdir().unwrap();
        let active_path = directory.path().join("half-truncated.active");
        let producer = Uuid::from_u128(17);
        let (position, header_len) = {
            let mut segment = ActiveSegment::create(&active_path, descriptor(), config()).unwrap();
            for sequence in 0..10 {
                segment
                    .append(
                        record(producer, sequence, format!("v{sequence}").as_bytes()),
                        Durability::Fsync,
                    )
                    .unwrap();
            }
            let position = position_of_offset(
                segment.file.as_mut(),
                &segment.path,
                &segment.header,
                segment.header_len,
                &segment.index,
                45,
            )
            .unwrap();
            (position, segment.header_len)
        };

        let paths = SegmentPaths::from_active(&active_path).unwrap();
        write_commit_boundary_atomic(
            &Env::real(),
            &paths.commit,
            CommitBoundary {
                segment_id: descriptor().segment_id,
                committed_offset: 45,
                content_bytes: position - header_len,
            },
        )
        .unwrap();

        let recovered = ActiveSegment::recover(&active_path).unwrap();
        assert_eq!(
            recovered.next_offset(),
            45,
            "recovery should finish the truncation the crash interrupted"
        );
        assert!(
            recovered.recovery_report().truncated_bytes > 0,
            "the bytes past the boundary should have been cleaned up on the way in"
        );
    }

    #[test]
    fn truncating_to_the_current_tail_changes_nothing() {
        let directory = tempdir().unwrap();
        let active_path = directory.path().join("noop.active");
        let mut segment = ActiveSegment::create(&active_path, descriptor(), config()).unwrap();
        for sequence in 0..3 {
            segment
                .append(
                    record(Uuid::from_u128(19), sequence, b"v"),
                    Durability::Fsync,
                )
                .unwrap();
        }

        let outcome = segment.truncate_to(43).unwrap();
        assert_eq!(outcome.records_removed, 0);
        assert_eq!(outcome.bytes_removed, 0);
        assert_eq!(segment.next_offset(), 43);
    }

    /// Truncation removes records; it can never invent them.
    #[test]
    fn truncation_cannot_extend_the_log() {
        let directory = tempdir().unwrap();
        let active_path = directory.path().join("forward.active");
        let mut segment = ActiveSegment::create(&active_path, descriptor(), config()).unwrap();
        segment
            .append(record(Uuid::from_u128(23), 0, b"v"), Durability::Fsync)
            .unwrap();

        assert!(matches!(
            segment.truncate_to(99),
            Err(LogError::TruncateBeyondTail {
                requested: 99,
                next_offset: 41
            })
        ));
        // A refused truncation must leave the segment usable.
        assert_eq!(segment.next_offset(), 41);
        segment
            .append(record(Uuid::from_u128(23), 1, b"w"), Durability::Fsync)
            .unwrap();
    }

    /// Truncating everything away leaves a valid empty segment at its base
    /// offset, not a broken one — a replica whose entire log diverged still has
    /// to be able to start over.
    #[test]
    fn truncating_to_the_base_offset_empties_the_segment() {
        let directory = tempdir().unwrap();
        let active_path = directory.path().join("empty.active");
        let producer = Uuid::from_u128(29);
        {
            let mut segment = ActiveSegment::create(&active_path, descriptor(), config()).unwrap();
            for sequence in 0..4 {
                segment
                    .append(record(producer, sequence, b"v"), Durability::Fsync)
                    .unwrap();
            }

            let outcome = segment.truncate_to(40).unwrap();
            assert_eq!(outcome.records_removed, 4);
            assert_eq!(segment.next_offset(), 40);
            assert_eq!(segment.fetch(40, 64 * 1024, 10).unwrap().records.len(), 0);

            // And it still accepts writes, starting the producer over.
            segment
                .append(record(producer, 0, b"again"), Durability::Fsync)
                .unwrap();
        }

        let reopened = ActiveSegment::recover(&active_path).unwrap();
        assert_eq!(reopened.next_offset(), 41);
    }

    /// Below the base offset is not an empty log, it is a nonsense one.
    #[test]
    fn truncation_below_the_base_offset_is_refused() {
        let directory = tempdir().unwrap();
        let active_path = directory.path().join("below-base.active");
        let mut segment = ActiveSegment::create(&active_path, descriptor(), config()).unwrap();
        segment
            .append(record(Uuid::from_u128(31), 0, b"v"), Durability::Fsync)
            .unwrap();

        assert!(matches!(
            segment.truncate_to(39),
            Err(LogError::InvalidConfig(_))
        ));
    }

    /// THE TEST THAT MADE THIS NECESSARY. A rolled range must survive a
    /// restart.
    ///
    /// Carrying producer state across a roll in memory is enough to keep
    /// APPENDS working, and that is what the first attempt did. It then failed
    /// at discovery: a scan re-derives producer state from a segment's own
    /// bytes, so a segment whose first record continues a sequence that began
    /// in its predecessor was rejected as
    /// `Corrupt: producer … must start at sequence 0, got 3`. The range worked
    /// until the process restarted, then refused to open — the worst shape of
    /// failure, because it passes every test that does not restart.
    #[test]
    fn a_rolled_range_reopens_after_a_restart() {
        let directory = tempdir().unwrap();
        let producer = Uuid::from_u128(53);
        let first = directory
            .path()
            .join(format!("{}.active", segment_stem(40)));

        let successor_path = {
            let mut active = ActiveSegment::create(&first, descriptor(), config()).unwrap();
            for sequence in 0..3 {
                active
                    .append(record(producer, sequence, b"v"), Durability::Fsync)
                    .unwrap();
            }
            let (_sealed, mut successor) =
                roll_in(&Env::real(), active, Uuid::from_u128(500)).unwrap();
            // Continues the SAME producer sequence into the new segment.
            successor
                .append(record(producer, 3, b"after"), Durability::Fsync)
                .unwrap();
            successor.path.clone()
        };

        // The restart. Without the sidecar this is the step that failed.
        let reopened = ActiveSegment::recover(&successor_path)
            .expect("a rolled segment must be readable on its own");
        assert_eq!(reopened.next_offset(), 44);

        // And discovery sees one coherent range rather than a corrupt file.
        let catalog = crate::StartupCatalog::discover(directory.path()).unwrap();
        assert!(
            catalog.quarantined.is_empty(),
            "a rolled range must not look corrupt to discovery: {:?}",
            catalog.quarantined
        );
        assert_eq!(catalog.entries.len(), 2);
    }

    /// The inherited frontier is what makes the successor accept a continuing
    /// sequence — and reject one that skips.
    #[test]
    fn a_successor_enforces_sequence_continuity_it_inherited() {
        let directory = tempdir().unwrap();
        let producer = Uuid::from_u128(59);
        let path = directory
            .path()
            .join(format!("{}.active", segment_stem(40)));
        let mut active = ActiveSegment::create(&path, descriptor(), config()).unwrap();
        for sequence in 0..3 {
            active
                .append(record(producer, sequence, b"v"), Durability::Fsync)
                .unwrap();
        }
        let (_sealed, mut successor) = roll_in(&Env::real(), active, Uuid::from_u128(600)).unwrap();

        // A gap is still a gap across a roll.
        assert!(matches!(
            successor.append(record(producer, 5, b"gap"), Durability::Fsync),
            Err(LogError::SequenceGap { expected: 3, .. })
        ));
        // And the next sequence is accepted.
        successor
            .append(record(producer, 3, b"next"), Durability::Fsync)
            .unwrap();
    }

    /// A range's FIRST segment inherits nothing and writes no sidecar, so every
    /// range that existed before rolling keeps opening exactly as it did.
    #[test]
    fn a_first_segment_has_no_inherited_frontier() {
        let directory = tempdir().unwrap();
        let path = directory.path().join("range.active");
        {
            let mut active = ActiveSegment::create(&path, descriptor(), config()).unwrap();
            active
                .append(record(Uuid::from_u128(61), 0, b"v"), Durability::Fsync)
                .unwrap();
        }
        assert!(
            !directory.path().join("range.producers").exists(),
            "a segment that inherited nothing must not write a frontier"
        );
        assert_eq!(ActiveSegment::recover(&path).unwrap().next_offset(), 41);
    }

    /// REGRESSION. Rolling a v2 segment failed with `ManifestMismatch`.
    ///
    /// `seal_v2` derives the sealed manifest's producer summary from the
    /// segment's producer maps, and the first version emptied those maps before
    /// sealing — so the manifest disagreed with the records it described. The
    /// v1 seal path does not read them, which is exactly why a test suite
    /// covering only v1 reported this as working.
    #[test]
    fn a_v2_segment_rolls_without_a_manifest_mismatch() {
        let directory = tempdir().unwrap();
        let producer = Uuid::from_u128(71);
        let path = directory
            .path()
            .join(format!("{}.active", segment_stem(42)));
        let mut active = ActiveSegment::create_v2(&path, descriptor_v2(), config_v2()).unwrap();
        for sequence in 0..3 {
            active
                .append(record_v2(producer, 1, sequence, b"v"), Durability::Fsync)
                .unwrap();
        }

        let (sealed, mut successor) =
            roll_in(&Env::real(), active, Uuid::from_u128(700)).expect("a v2 roll must succeed");
        assert_eq!(sealed.manifest_v2().unwrap().next_offset, 45);
        assert_eq!(successor.descriptor_v2().unwrap().base_offset, 45);

        // And the successor continues the same producer sequence.
        successor
            .append(record_v2(producer, 1, 3, b"after"), Durability::Fsync)
            .unwrap();
        assert_eq!(successor.next_offset(), 46);
    }

    /// A successor must never share its predecessor's filename: they would
    /// share every sidecar, and the next `seal` would refuse because the target
    /// name is taken.
    #[test]
    fn rolling_a_segment_that_would_reuse_its_own_name_is_refused() {
        let directory = tempdir().unwrap();
        // Named for offset 40 and holding nothing, so its successor would begin
        // at 40 as well.
        let path = directory
            .path()
            .join(format!("{}.active", segment_stem(40)));
        let active = ActiveSegment::create(&path, descriptor(), config()).unwrap();

        assert!(matches!(
            roll_in(&Env::real(), active, Uuid::from_u128(800)),
            Err(LogError::InvalidDescriptor(_))
        ));
    }

    /// A `.producers` sidecar written for a successor that was never created is
    /// an orphan, and discovery must SAY so. An unrecognised extension is
    /// ignored, which would make a half-finished roll look like a healthy
    /// range.
    #[test]
    fn an_orphaned_producer_sidecar_is_quarantined() {
        let directory = tempdir().unwrap();
        fs::write(
            directory
                .path()
                .join(format!("{}.producers", segment_stem(99))),
            b"whatever",
        )
        .unwrap();

        let catalog = crate::StartupCatalog::discover(directory.path()).unwrap();
        assert!(
            catalog.quarantined.iter().any(|bundle| bundle
                .reasons
                .contains(&crate::QuarantineReason::OrphanSidecars)),
            "an incomplete roll must be visible: {:?}",
            catalog.quarantined
        );
    }

    /// `write_atomic` names an in-progress sidecar `.{stem}.producers.<uuid>.tmp`.
    /// If the temp matcher does not recognise it, an interrupted roll is
    /// reported as a corrupt range rather than an incomplete write — a
    /// materially different thing for an operator to be told.
    #[test]
    fn a_half_written_producer_sidecar_reads_as_an_incomplete_write() {
        let directory = tempdir().unwrap();
        fs::write(
            directory.path().join(format!(
                ".{}.producers.00000000-0000-0000-0000-00000000abcd.tmp",
                segment_stem(99)
            )),
            b"partial",
        )
        .unwrap();

        let catalog = crate::StartupCatalog::discover(directory.path()).unwrap();
        assert_eq!(
            catalog.temporary.len(),
            1,
            "a partial sidecar is an interrupted write, reported so the opener can remove it"
        );
        assert!(
            catalog.quarantined.is_empty(),
            "and it must NOT quarantine the range — that is what left a node unable to start \
             after a crash landed inside a write (#310): {:?}",
            catalog.quarantined
        );
    }

    /// An open digit run's continuations are the numbers that SPELL its
    /// digits as a prefix — not every number at or above it (#410, review
    /// round eight). `7` can become 70 or 799 but never 8 or 64.
    #[test]
    fn a_continuation_spells_the_digits_seen_not_any_number_above_them() {
        assert_eq!(continuation_range(7, 99), Some((7, 79)));
        assert_eq!(continuation_range(7, 75), Some((7, 75)));
        assert_eq!(continuation_range(99, 100), Some((99, 99)));
        assert_eq!(continuation_range(1, 1), Some((1, 1)));
        // Already past the ceiling: nothing appended to the digits can
        // bring the value back under it.
        assert_eq!(continuation_range(100, 99), None);
        // A lone zero admits no further digit under canonical encoding.
        assert_eq!(continuation_range(0, 99), Some((0, 0)));
    }

    /// A cut inside the 4-byte length field leaves a PREFIX of a big-endian
    /// value, and that prefix bounds the value from both sides: one byte
    /// of `0xff` names a length above the codec ceiling whatever the three
    /// missing bytes were, while one byte of `0x00` admits every real
    /// length. Only the interval is judged (review, round eight).
    #[test]
    fn a_partial_length_prefix_is_bounded_not_ignored() {
        let mut template_descriptor = descriptor();
        template_descriptor.segment_id = TORN_TEMPLATE_ID;
        let template = encode_header(&SegmentHeader::new(
            template_descriptor,
            SegmentConfig {
                max_record_bytes: 1,
                max_group_bytes: 1,
                max_segment_bytes: 1,
                max_segment_records: 1,
                index_stride: 1,
            },
        ))
        .unwrap();
        // The claim's true minimum is the smallest json the VALIDATOR
        // accepts, not the narrowest shape (review, round nine) — computed
        // here exactly as the caller computes it.
        let smallest_valid = SegmentConfig {
            max_record_bytes: 1,
            max_group_bytes: 1 + crate::types::RECORD_FRAME_OVERHEAD_BYTES,
            max_segment_bytes: 1 + crate::types::RECORD_FRAME_OVERHEAD_BYTES,
            max_segment_records: 1,
            index_stride: 1,
        }
        .validate()
        .unwrap();
        let real = encode_header(&SegmentHeader::new(descriptor(), smallest_valid)).unwrap();
        let min_valid = real.len() - 12 - crate::codec::CHECKSUM_LEN;
        let sealed = AnyHeader::V1(SegmentHeader::new(descriptor(), smallest_valid));
        let widest = encode_header(&SegmentHeader::new(
            descriptor(),
            SegmentConfig {
                max_record_bytes: crate::types::MAX_RECORD_BYTES,
                max_group_bytes: crate::types::MAX_GROUP_BYTES,
                max_segment_bytes: crate::types::MAX_SEGMENT_BYTES,
                max_segment_records: crate::types::MAX_SEGMENT_RECORDS,
                index_stride: u32::MAX,
            }
            .validate()
            .unwrap(),
        ))
        .unwrap();
        let bounds = TornClaimBounds {
            min_valid_json_len: min_valid,
            max_valid_json_len: widest.len() - 12 - crate::codec::CHECKSUM_LEN,
        };
        let magic = &template[..8];
        let mut impossible = magic.to_vec();
        impossible.push(0xff);
        assert!(
            torn_prefix_matches_template(&impossible, &template, &sealed, &bounds).is_none(),
            "a first length byte of 0xff cannot prefix any length under the ceiling"
        );
        let mut too_short = magic.to_vec();
        too_short.extend_from_slice(&[0x00, 0x00, 0x00]);
        assert!(
            torn_prefix_matches_template(&too_short, &template, &sealed, &bounds).is_none(),
            "three zero bytes cap the length at 255, below any real header of this range"
        );
        let mut plausible = magic.to_vec();
        plausible.push(0x00);
        assert!(
            torn_prefix_matches_template(&plausible, &template, &sealed, &bounds).is_some(),
            "a first byte of 0x00 admits every length a real header could carry"
        );
        // The genuine prefix still classifies: a REAL header — the
        // smallest the validator accepts — torn at every length through
        // its json must match (the all-ones template cannot play this
        // role any more: its own claim sits below any valid config's, by
        // design of the min-valid bound).
        for cut in 0..real.len() - crate::codec::CHECKSUM_LEN {
            assert!(
                torn_prefix_matches_template(&real[..cut], &template, &sealed, &bounds).is_some(),
                "a prefix of the real header must always match at cut {cut}"
            );
        }
    }

    /// A complete length claim fixes how many digits the config may carry
    /// beyond the template's narrowest (#410, review rounds eight and nine):
    /// a header re-labelled with a length two bytes short of its own config
    /// is not something the encoder produced, however well its bytes match
    /// one at a time — whether the cut lands after the JSON or inside the
    /// config, where the digits already on disk have outgrown the claim.
    /// The same bytes under their true length are the torn prefix they
    /// claim to be.
    #[test]
    fn the_length_claim_must_describe_the_config_observed() {
        let mut template_descriptor = descriptor();
        template_descriptor.segment_id = TORN_TEMPLATE_ID;
        let narrowest = SegmentConfig {
            max_record_bytes: 1,
            max_group_bytes: 1,
            max_segment_bytes: 1,
            max_segment_records: 1,
            index_stride: 1,
        };
        let template = encode_header(&SegmentHeader::new(template_descriptor, narrowest)).unwrap();
        // A REAL successor: the minimal valid config, two digits wider than
        // the template (93 twice), truncated after its JSON.
        let minimal = SegmentConfig {
            max_record_bytes: 1,
            max_group_bytes: 1 + crate::types::RECORD_FRAME_OVERHEAD_BYTES,
            max_segment_bytes: 1 + crate::types::RECORD_FRAME_OVERHEAD_BYTES,
            max_segment_records: 1,
            index_stride: 1,
        };
        let real = encode_header(&SegmentHeader::new(descriptor(), minimal)).unwrap();
        let json_len = u32::from_be_bytes(real[8..12].try_into().unwrap()) as usize;
        let min_valid = json_len;
        let sealed = AnyHeader::V1(SegmentHeader::new(descriptor(), minimal));
        let widest = encode_header(&SegmentHeader::new(
            descriptor(),
            SegmentConfig {
                max_record_bytes: crate::types::MAX_RECORD_BYTES,
                max_group_bytes: crate::types::MAX_GROUP_BYTES,
                max_segment_bytes: crate::types::MAX_SEGMENT_BYTES,
                max_segment_records: crate::types::MAX_SEGMENT_RECORDS,
                index_stride: u32::MAX,
            }
            .validate()
            .unwrap(),
        ))
        .unwrap();
        let bounds = TornClaimBounds {
            min_valid_json_len: min_valid,
            max_valid_json_len: widest.len() - 12 - crate::codec::CHECKSUM_LEN,
        };
        let truncated_after_json = real[..12 + json_len].to_vec();
        assert!(
            torn_prefix_matches_template(&truncated_after_json, &template, &sealed, &bounds)
                .is_some(),
            "under its true length the cut is a torn prefix"
        );

        let short_claim = ((json_len - 2) as u32).to_be_bytes();
        let mut relabelled = truncated_after_json.clone();
        relabelled[8..12].copy_from_slice(&short_claim);
        assert!(
            torn_prefix_matches_template(&relabelled, &template, &sealed, &bounds).is_none(),
            "a claim two bytes short of the config it fronts describes no header"
        );

        // The same false claim with the cut INSIDE the config, right after
        // the first widened value: one extra digit is on disk against a
        // budget of none, and no continuation can take it back.
        let after_group = b"\"max_group_bytes\":93";
        let cut_at = real
            .windows(after_group.len())
            .position(|window| window == after_group)
            .expect("the group limit is encoded")
            + after_group.len();
        let mut mid_config = real[..cut_at].to_vec();
        mid_config[8..12].copy_from_slice(&short_claim);
        assert!(
            torn_prefix_matches_template(&mid_config, &template, &sealed, &bounds).is_none(),
            "the digits already present have outgrown the claim; no continuation fits it"
        );
        assert!(
            torn_prefix_matches_template(&real[..cut_at], &template, &sealed, &bounds).is_some(),
            "the identical mid-config cut under its true length is a torn prefix"
        );

        // A claim exactly the bytes present says the JSON ends where the
        // shape says it does not.
        let mut ends_here = real[..cut_at].to_vec();
        ends_here[8..12].copy_from_slice(&((cut_at - 12) as u32).to_be_bytes());
        assert!(
            torn_prefix_matches_template(&ends_here, &template, &sealed, &bounds).is_none(),
            "a claim that ends mid-shape describes no header"
        );

        let mut long_claim = truncated_after_json.clone();
        long_claim[8..12].copy_from_slice(&((json_len + 3) as u32).to_be_bytes());
        assert!(
            torn_prefix_matches_template(&long_claim, &template, &sealed, &bounds).is_none(),
            "a complete shape under a claim that says more JSON follows is no header either"
        );

        // A complete json makes the checksum computable, so the checksum
        // bytes a cut left behind are checkable: a genuine prefix of the
        // hash is a torn write, a damaged one is not (review, round nine).
        let partial_checksum = real[..12 + json_len + 4].to_vec();
        assert!(
            torn_prefix_matches_template(&partial_checksum, &template, &sealed, &bounds).is_some(),
            "four true checksum bytes after a complete json are a torn write"
        );
        let mut damaged_checksum = partial_checksum.clone();
        damaged_checksum[12 + json_len + 3] ^= 0xFF;
        assert!(
            torn_prefix_matches_template(&damaged_checksum, &template, &sealed, &bounds).is_none(),
            "a checksum byte the completed header cannot have produced is damage, not a cut"
        );

        // More bytes than the claim allows for: magic, length, JSON, and a
        // checksum is everything a header has.
        let mut overlong = real.clone();
        overlong.push(0x00);
        assert!(
            torn_prefix_matches_template(&overlong, &template, &sealed, &bounds).is_none(),
            "a file longer than the header it claims to be is not its prefix"
        );
    }

    /// An open run is filled with a real continuation of its digits, so a
    /// record limit already past its ceiling is refused instead of being
    /// filled with `1`, and a chunk-size run no power of two spells is
    /// refused instead of being filled with the minimum (#410, review round
    /// eight). Everything the round-seven fill accepted honestly still is.
    #[test]
    fn an_open_run_is_judged_by_what_it_can_still_become() {
        let v1 = AnyHeader::V1(SegmentHeader::new(descriptor(), config()));
        // Seventy million cut mid-run: every continuation exceeds the
        // 64 MiB record ceiling.
        assert!(!config_prefix_extendable(&v1, &[(70_000_000, false)]));
        // Seven million: a valid record limit as it stands.
        assert!(config_prefix_extendable(&v1, &[(7_000_000, false)]));
        // A record limit closed at 1024 and a group limit open at `1`: the
        // largest continuation under the group ceiling (199_999_999) holds
        // the record plus its frame, so the pair is extendable — and a
        // group limit open at `3` when the record limit is closed at 60 MiB
        // is not, because 39_999_999 is the widest `3…` that fits under the
        // ceiling and no `3…` between that and 300 million exists.
        assert!(config_prefix_extendable(&v1, &[(1024, true), (1, false)]));
        assert!(!config_prefix_extendable(
            &v1,
            &[(60 * 1024 * 1024, true), (3, false)]
        ));
        // An open lone zero is exactly zero, which no field accepts.
        assert!(!config_prefix_extendable(&v1, &[(0, false)]));

        let v2 = AnyHeader::V2(SegmentHeaderV2::new(
            descriptor_v2(),
            SegmentConfigV2 {
                max_record_bytes: 1024,
                max_group_bytes: 4096,
                max_segment_bytes: 16 * 1024,
                max_segment_records: 100,
                index_stride: 2,
                chunk_size: crate::types::MIN_CHUNK_SIZE_BYTES,
            },
        ));
        let closed = [
            (1024, true),
            (4096, true),
            (16 * 1024, true),
            (100, true),
            (2, true),
        ];
        let with_chunk = |run: (u128, bool)| {
            let mut runs = closed.to_vec();
            runs.push(run);
            runs
        };
        // 131072 = 2^17 spells `1`; nothing in the band spells `9` or `3`.
        assert!(config_prefix_extendable(&v2, &with_chunk((1, false))));
        assert!(config_prefix_extendable(&v2, &with_chunk((13, false))));
        assert!(!config_prefix_extendable(&v2, &with_chunk((9, false))));
        assert!(!config_prefix_extendable(&v2, &with_chunk((3, false))));
        assert!(config_prefix_extendable(&v2, &with_chunk((65536, true))));
        assert!(!config_prefix_extendable(&v2, &with_chunk((65537, true))));
    }
}
