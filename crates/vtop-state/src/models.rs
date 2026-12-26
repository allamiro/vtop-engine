//! Persisted row models for the state store.

use serde::{Deserialize, Serialize};
use vtop_core::manifest::VtopManifest;
use vtop_core::state_machine::BatchState;
use vtop_core::types::{ContentFingerprint, ProgressMarker, SourceType, TelemetryFormat};

/// A persisted batch record. This is the durable journal entry that makes the
/// engine crash-recoverable: every state transition is written here.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BatchRecord {
    pub batch_id: String,
    pub tenant: String,
    pub source_type: SourceType,
    pub source_name: String,
    pub format: TelemetryFormat,
    pub state: BatchState,
    pub progress_start: ProgressMarker,
    pub progress_end: ProgressMarker,
    /// Set on a batch that holds a range BELOW the committed position of its
    /// file: one that an earlier attempt failed on, archived after newer
    /// ranges had been. It is the end marker of the row the file resumed from
    /// before this one, and the file still resumes there: a restart reads its
    /// cursor from the newest committed row, which this batch now is. Copied
    /// from row to row, so it is never such a row's own end.
    ///
    /// Such a batch moves no source position when it commits.
    ///
    /// Stored inside `progress_end_json`, under a key an older release
    /// ignores: it then resumes at this batch's own end, which reads bytes
    /// again and skips none. LEDGER ONLY: not serialized, so it is in no
    /// manifest, receipt or prune digest.
    #[serde(skip)]
    pub resume: Option<ProgressMarker>,
    pub object_uri: Option<String>,
    pub manifest_uri: Option<String>,
    pub object_sha256: Option<String>,
    pub manifest_sha256: Option<String>,
    /// Immutable object version the store assigned to the uploaded manifest
    /// (#135). Recovery reads this exact version instead of the overwritable
    /// current key; `None` on legacy rows or non-versioning backends.
    pub manifest_version_id: Option<String>,
    /// Size in bytes of the uploaded (compressed) object. Lets recovery's
    /// storage re-check compare size even when no digest is available (#125).
    pub object_size_bytes: Option<i64>,
    /// Which class of verification the batch passed on its way to VERIFIED
    /// (#664), recorded with that transition. `None` for a row verified by
    /// a release before #664, or by one that wrote a class this build does
    /// not know: unknown, never assumed to be either class.
    ///
    /// Omitted from the serialized record when unknown, so a prune digest of
    /// a legacy row is byte-for-byte what an older release wrote; an older
    /// reader ignores the key when present.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_verification_class"
    )]
    pub verification_class: Option<VerificationClass>,
    /// The instant the batch's contents were fixed (RFC 3339, UTC), recorded
    /// with the row's first write (#626). Its time partition is taken from
    /// it, so a replay of the same range that reads it back files its object
    /// under the same hour and names the same key as the attempt that failed,
    /// whenever it runs. `None` on a row written before #626: its replay is
    /// filed under the hour it is replayed in, as it always was.
    ///
    /// Omitted from the serialized record when unknown, as
    /// `verification_class` is, so a prune digest of a legacy row is what an
    /// older release wrote.
    ///
    /// A stored value that is not an RFC 3339 instant reads as unknown, never
    /// as an error: a prune digest is read whole or refused, and one corrupted
    /// row must not fail the coverage audit of every row in its file.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_sealed_at"
    )]
    pub sealed_at: Option<String>,
    pub record_count: Option<i64>,
    pub error_message: Option<String>,
    /// Engine instance that owns this in-flight batch (#93). `None` on rows
    /// written before ownership existed.
    pub owner: Option<String>,
    /// RFC3339 instant after which the owner's claim may be taken over by
    /// another engine. A live engine's batches are NEVER touched; a dead
    /// engine's are reclaimable once this passes.
    pub lease_expires_at: Option<String>,
    pub created_at: String,
    pub updated_at: String,
}

/// Which class of verification a batch passed when it became VERIFIED
/// (#664).
///
/// The recovery re-check of a VERIFIED row runs after a restart, against the
/// store as it is then, and can reach a different answer from the
/// verification that put the row in VERIFIED: a backend-limited result at
/// one and a digest match at the other. What the row passed is the
/// verification that admitted it, so it is recorded with the transition and
/// read back, not re-derived.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum VerificationClass {
    /// The stored content matched a digest: a checksum the store computed,
    /// or a read-back of the stored bytes.
    Strong,
    /// The store confirmed only size and existence (`backend_limited`),
    /// accepted under `upload.require_strong_verification: false`.
    SizeOnly,
}

impl VerificationClass {
    /// The text stored in the ledger's `verification_class` column.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Strong => "strong",
            Self::SizeOnly => "size_only",
        }
    }

    /// The class a stored value names. NULL, and a value this build does not
    /// know (written by a newer release), are both `None`: unknown. An
    /// unknown class is decided the way a row from before #664 is, so a
    /// newer value can never be misread as one of these two.
    pub fn from_stored(stored: Option<&str>) -> Option<Self> {
        match stored? {
            "strong" => Some(Self::Strong),
            "size_only" => Some(Self::SizeOnly),
            _ => None,
        }
    }
}

/// Tells the operator that a migration added the verification class column
/// to a table that already held rows (#664): what happened, what it means for
/// those rows, and that nothing needs doing. Says nothing for an empty table:
/// no row is left without a class.
pub(crate) fn log_class_column_added(backend: &str, existing_rows: i64) {
    if existing_rows == 0 {
        return;
    }
    tracing::info!(
        backend,
        existing_rows,
        column = "verification_class",
        "state store: added the verification_class column; {existing_rows} existing rows left \
         NULL (verification class unknown). A VERIFIED row among them is counted, when recovery \
         commits it, by recovery's re-check of the stored object, as before this release. \
         Nothing to do"
    );
}

/// [`log_class_column_added`] when the rows could not be counted: the column
/// is there either way, so this is not a failure of the migration.
pub(crate) fn log_class_column_added_uncounted(backend: &str, error: &str) {
    tracing::warn!(
        backend,
        column = "verification_class",
        error,
        "state store: added the verification_class column, but could not count the existing \
         rows it left NULL (verification class unknown). The migration is complete; those rows' \
         recovered commits are counted by recovery's re-check, as before this release. Nothing \
         to do"
    );
}

/// Tells the operator that a migration added the `sealed_at` column to a
/// table that already held rows (#626): what happened, what it means for
/// those rows, and that nothing needs doing. Says nothing for an empty table.
pub(crate) fn log_sealed_at_column_added(backend: &str, existing_rows: i64) {
    if existing_rows == 0 {
        return;
    }
    tracing::info!(
        backend,
        existing_rows,
        column = "sealed_at",
        "state store: added the sealed_at column; {existing_rows} existing rows left NULL (seal \
         instant unknown). A replay of one of them is filed under the hour it is replayed in, as \
         before this release, so it may write a second object if that hour differs. Rows \
         written from now on record it. Nothing to do"
    );
}

/// [`log_sealed_at_column_added`] when the rows could not be counted.
pub(crate) fn log_sealed_at_column_added_uncounted(backend: &str, error: &str) {
    tracing::warn!(
        backend,
        column = "sealed_at",
        error,
        "state store: added the sealed_at column, but could not count the existing rows it left \
         NULL (seal instant unknown). The migration is complete; a replay of one of those rows \
         is filed under the hour it is replayed in, as before this release. Nothing to do"
    );
}

/// Whether `text` is a seal instant a writer produces: an RFC 3339 date-time
/// (#626).
pub fn plausible_sealed_at(text: &str) -> bool {
    chrono::DateTime::parse_from_rfc3339(text).is_ok()
}

/// A `sealed_at` column value as a store reads it: `None` when it is NULL,
/// and also when it is not a [`plausible_sealed_at`] instant, which is
/// logged. The row is read all the same, and its replay is filed as a row
/// from before the column is. Never an error: a corrupted value must not fail
/// the claim of every incomplete row recovery makes.
pub(crate) fn sealed_at_column(stored: Option<String>, batch_id: &str) -> Option<String> {
    let text = stored?;
    if plausible_sealed_at(&text) {
        return Some(text);
    }
    // Every read of the row meets it again (each claim, `status`, a list),
    // so the notice is rate-limited, with the count it held back.
    if let Some(suppressed) = SEALED_AT_NOTICE.admit() {
        tracing::warn!(
            batch_id,
            column = "sealed_at",
            stored_len = text.len(),
            suppressed,
            "state store: ledger row {batch_id} holds a sealed_at that is not an RFC 3339 \
             instant; it is read as unknown, so a replay of the row is filed under the hour it \
             runs in, as for a row from before the column existed (it may write a second \
             object). Nothing to do unless this repeats; then check what else writes to the \
             ledger ({suppressed} more like this suppressed since the last notice)"
        );
    }
    None
}

/// At most one notice a minute about unreadable `sealed_at` values.
static SEALED_AT_NOTICE: Notice = Notice::new();

/// A process-wide rate limit for one notice: the first is let through, then at
/// most one a minute, each with how many were held back since the last.
struct Notice(std::sync::Mutex<(Option<std::time::Instant>, u64)>);

impl Notice {
    const fn new() -> Self {
        Self(std::sync::Mutex::new((None, 0)))
    }

    fn admit(&self) -> Option<u64> {
        let mut state = self.0.lock().unwrap_or_else(|e| e.into_inner());
        let now = std::time::Instant::now();
        match state.0 {
            Some(last) if now.duration_since(last) < std::time::Duration::from_secs(60) => {
                state.1 += 1;
                None
            }
            _ => {
                let suppressed = state.1;
                *state = (Some(now), 0);
                Some(suppressed)
            }
        }
    }
}

/// Reads a serialized `sealed_at` leniently (#626): absent, not a string, or
/// not an RFC 3339 instant are all unknown, as [`sealed_at_column`] reads the
/// column.
fn deserialize_sealed_at<'de, D>(d: D) -> Result<Option<String>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Stored {
        Text(String),
        Other(serde::de::IgnoredAny),
    }
    Ok(match Option::<Stored>::deserialize(d)? {
        Some(Stored::Text(text)) => Some(text).filter(|t| plausible_sealed_at(t)),
        Some(Stored::Other(_)) | None => None,
    })
}

/// Reads a serialized `verification_class` leniently: a value this build does
/// not know is unknown (`None`), never an error. A prune digest is read whole
/// or refused, so a strict enum would make one row from a newer release fail
/// the coverage audit of every row in its file.
fn deserialize_verification_class<'de, D>(d: D) -> Result<Option<VerificationClass>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let stored = Option::<String>::deserialize(d)?;
    Ok(VerificationClass::from_stored(stored.as_deref()))
}

/// Which rows [`crate::StateStore::batch_ids_matching`] gives. The default is
/// every row.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct BatchFilter {
    /// Rows in one of these states; none means any state.
    pub states: Vec<BatchState>,
    /// Rows whose source name contains this text, upper and lower case apart.
    pub source: Option<String>,
    /// Rows created in this second or later.
    pub created_since: Option<chrono::DateTime<chrono::Utc>>,
}

impl BatchFilter {
    /// The least `created_at` that passes, to compare as text.
    ///
    /// Cut to the second and without an offset, because the ledger holds more
    /// than one spelling (see `canonical_created_at`): this is a prefix of
    /// every one of them, and sorts below them all.
    pub(crate) fn least_created_at(&self) -> Option<String> {
        self.created_since
            .map(|at| at.format("%Y-%m-%dT%H:%M:%S").to_string())
    }

    /// Whether `row` passes, by the rules the SQL stores apply.
    pub fn matches(&self, row: &BatchRecord) -> bool {
        (self.states.is_empty() || self.states.contains(&row.state))
            && self
                .source
                .as_ref()
                .is_none_or(|part| row.source_name.contains(part.as_str()))
            && self
                .least_created_at()
                .is_none_or(|least| row.created_at >= least)
    }
}

impl BatchRecord {
    /// Whether this record still holds uncommitted source progress: it is in
    /// neither terminal state (SOURCE_COMMITTED, or SUPERSEDED, #567).
    pub fn is_incomplete(&self) -> bool {
        !self.state.is_terminal()
    }

    /// `progress_end` as the ledger stores it, with [`Self::resume`] in it. A
    /// row without one is stored as before the field.
    pub(crate) fn progress_end_json(&self) -> Result<String, serde_json::Error> {
        let Some(resume) = &self.resume else {
            return serde_json::to_string(&self.progress_end);
        };
        let mut end = serde_json::to_value(&self.progress_end)?;
        if let Some(fields) = end.as_object_mut() {
            fields.insert("resume".to_owned(), serde_json::to_value(resume)?);
        }
        serde_json::to_string(&end)
    }

    /// The marker the file resumes from after this row.
    pub fn resumes_from(&self) -> &ProgressMarker {
        self.resume.as_ref().unwrap_or(&self.progress_end)
    }
}

/// The [`BatchRecord::resume`] in a stored `progress_end_json`.
pub(crate) fn resume_in(progress_end_json: &str) -> Option<ProgressMarker> {
    // Asked of every row that is read, and few have it.
    if !progress_end_json.contains("\"resume\"") {
        return None;
    }
    let stored: serde_json::Value = serde_json::from_str(progress_end_json).ok()?;
    serde_json::from_value(stored.get("resume")?.clone()).ok()
}

/// The committed rows of one file over a range of it
/// ([`crate::StateStore::committed_over`]).
#[derive(Debug, Clone)]
pub enum CommittedOver {
    /// Every one: what none of them holds is not archived by a row.
    All(Vec<BatchRecord>),
    /// Some: more rows were written at the path since than are read. What these
    /// hold is archived. What they do not hold is not known.
    Part(Vec<BatchRecord>),
}

impl CommittedOver {
    /// The rows that were found, for what they show by being there.
    pub fn found(&self) -> &[BatchRecord] {
        match self {
            Self::All(rows) | Self::Part(rows) => rows,
        }
    }
}

/// The newest committed row of a file ([`crate::StateStore::newest_of_file`]).
#[derive(Debug, Clone)]
pub enum Newest {
    /// This one: two where the ledger's two orders of its rows name different
    /// ones ([`CommittedCursor::passed_over`]).
    Is(Vec<BatchRecord>),
    /// The path was looked through to its end: the file has none.
    Absent,
    /// Not among the rows that were looked at, and the path has more.
    NotKnown,
}

/// When a row was created, and its id: the place it has among those of a path.
pub type RowKey = (String, String);

/// Some of the committed rows of a path, one after the other
/// ([`crate::StateStore::files_of_a_path`]).
#[derive(Debug, Clone, Default)]
pub struct PathPage {
    /// The first of them, which is the newest.
    pub first: Option<RowKey>,
    /// The newest of them of each file, by inode.
    pub files: Vec<(u64, RowKey)>,
    /// The last of them, where the path can have older ones.
    pub last: Option<RowKey>,
}

impl CommittedCursor {
    /// The cursor of a row whose file resumes from another marker
    /// ([`BatchRecord::resume`]), given as stored JSON.
    pub(crate) fn resumed(self, resume: Option<&str>) -> Self {
        let Some(resume) = resume.and_then(|json| serde_json::from_str(json).ok()) else {
            return self;
        };
        let (end, size, mtime) = match &resume {
            ProgressMarker::File {
                end_byte,
                file_size,
                mtime,
                ..
            } => (*end_byte, Some(*file_size), Some(mtime.clone())),
            ProgressMarker::SyslogSpool {
                end_byte,
                file_size,
                ..
            } => (*end_byte, *file_size, None),
            ProgressMarker::Kafka { .. } => return self,
        };
        Self {
            end_byte: end,
            observed_size: size,
            content_fingerprint: resume.content_fingerprint().cloned(),
            observed_mtime: mtime.filter(|m| !m.is_empty()),
            tail_fingerprint: resume.tail_fingerprint().cloned(),
            observed_ctime: resume.ctime().map(str::to_owned),
            observed_born: resume.born().map(str::to_owned),
            prefix_digest: resume.prefix_digest().cloned(),
            // How that row's read ended is not carried: unknown.
            batch_records: None,
            read_from: None,
            ..self
        }
    }
}

/// Where a byte-offset source (file, syslog spool) stood after its most recent
/// committed batch: the cursor a restart resumes from.
///
/// The offset alone is a position in a file the ledger cannot name. After a
/// rotation it describes the OLD file; seeding it blindly resumed the NEW one
/// at the old one's high-water mark, so its first bytes were never archived
/// (#558). The inode lets the adapter tell the two apart.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommittedCursor {
    /// The source path the markers carry.
    pub path: String,
    /// The inode of the file the MOST RECENT committed batch was read from.
    /// `None` for a legacy marker that predates inode tracking, or on a
    /// platform that has none.
    pub inode: Option<u64>,
    /// The MOST RECENT committed batch's `end_byte` — not a maximum, across
    /// inodes or within one: after a `copytruncate` the inode is unchanged
    /// and the old content's higher offset would skip the new content's
    /// bytes (#558, review of #564).
    pub end_byte: u64,
    /// The length of the file as the MOST RECENT committed batch observed it
    /// (`file_size` in its marker); `None` where the marker records none (a
    /// row that predates the field - every syslog spool row before #578). It
    /// is the newest row's, not a maximum: after a `copytruncate` the file
    /// legitimately gets shorter, and a maximum would flag every restart as a
    /// truncation.
    pub observed_size: Option<u64>,
    /// The fingerprint of the file's first bytes that the MOST RECENT
    /// committed batch took - newest by `(created_at, batch_id)`, the order
    /// the windows were read, not `updated_at`, as for the fields above
    /// (#578): a file replaced at the same inode while
    /// the engine was down, already longer than the offset, is caught by it
    /// alone. `None` for a row that predates the field, or a file that was
    /// empty when read.
    pub content_fingerprint: Option<ContentFingerprint>,
    /// The file's mtime as the MOST RECENT committed batch observed it (the
    /// marker's `mtime`, RFC 3339 as the file adapter writes it). The file
    /// source re-arms a deferred `delete_after_commit` after a restart only
    /// while the file still has this mtime (#619, review of #631): a
    /// same-inode, same-length rewrite while the engine was down agrees with
    /// every other field here. `None` where the marker records none or an
    /// empty one (a filesystem without mtimes, a syslog spool marker).
    pub observed_mtime: Option<String>,
    /// The fingerprint of the bytes ending at `end_byte` that the same row's
    /// marker took (#620): a file rewritten at the same inode while the
    /// engine was down, with the same first page, is caught by it. `None`
    /// for a row that predates the field (judged as before), a marker at
    /// byte 0, and every spool row. Read out of the stored JSON - the
    /// column already holds it, so no migration.
    pub tail_fingerprint: Option<ContentFingerprint>,
    /// The file's ctime as the same row's batch read it (the marker's
    /// `ctime`, #619): the file source re-arms a deferred
    /// `delete_after_commit` after a restart only while the file still has
    /// it, which catches a same-length rewrite between the first page and the
    /// page below `end_byte` that also set the mtime back. It also tells the
    /// file, renamed, from a new one with its inode. `None` for a row
    /// written before the marker recorded it (armed as before), a stored
    /// value that is not a timestamp, and every spool row. Read out of the
    /// stored JSON, like the fields above: no migration.
    pub observed_ctime: Option<String>,
    /// When the file was made, as the same row's end marker says (`born`):
    /// tells a syslog spool from a new one with its inode number, first page
    /// and length. Not used for files, which have the digest. `None` for a row
    /// written before the marker recorded it, a filesystem that does not say,
    /// and a stored value that is not a timestamp. Read out of the stored JSON.
    pub observed_born: Option<String>,
    /// The digest of every byte below `end_byte` the same row's batch
    /// recorded (the marker's `prefix_digest`, #748): what proves a
    /// `copytruncate` copy of the file holds exactly the archived bytes, and
    /// what a restart carries the file's digest on from. `None` for a row
    /// written before the field (such a copy is read from byte 0, as before),
    /// a stored value this build could not have written, and every spool row.
    /// Read out of the stored JSON, like the fields above: no migration.
    pub prefix_digest: Option<vtop_core::types::PrefixDigest>,
    /// How many records the same row's batch has, and where the last read
    /// that went into it began (the marker's `start_byte`): with
    /// `observed_size`, whether that read stopped at a limit or at the end of
    /// the file. `None` where the row records none.
    pub batch_records: Option<u64>,
    pub read_from: Option<u64>,
    /// The row of a window that failed (FAILED, REPLAY_REQUIRED or, once it
    /// was read again, SUPERSEDED) ends where that last read of the same file
    /// ended, or where it began. The read then stopped at the recorded end of
    /// a window handed back, or went on after one within what was left of its
    /// limits (#626): not at the end of the file, whatever the counts say.
    pub beside_failed: bool,
    /// The end that was passed over (#714): the ledger keeps two orders of its
    /// rows, the one of `created_at` and the one they were written in, and
    /// here they name different rows as the newest, because the host's clock
    /// was set back under an engine that stamped rows with it. The cursor is
    /// then the one that can only archive lines twice, never skip them: the
    /// lower end of rows of one content, and of two contents the row written
    /// last. `None` where the orders agree, and always on a store that keeps
    /// no order of writing (PostgreSQL).
    pub passed_over: Option<u64>,
}

/// The last committed row of what a file held before its present content
/// ([`crate::StateStore::for_each_replaced_content`]). It does not say that all
/// below its end is archived: a range below can have been lost.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplacedContent {
    pub batch_id: String,
    /// The row. It names an inode and has both fingerprints and the digest:
    /// without them it proves no copy. Not read, and `None` or false here:
    /// the times, the counts, `beside_failed` and `passed_over`.
    pub cursor: CommittedCursor,
    /// When the next committed row of the file was created, which began below
    /// the end of this one. What this row archived was gone from the file by
    /// then.
    pub replaced_at: chrono::DateTime<chrono::Utc>,
}

/// What a row says of the file its batch was read from
/// ([`crate::StateStore::for_each_file_range`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileRange {
    pub batch_id: String,
    pub path: String,
    /// `None` for a row that recorded no inode.
    pub inode: Option<u64>,
    pub start_byte: u64,
    pub end_byte: u64,
    /// Whether the row is SOURCE_COMMITTED. In every other state, SUPERSEDED
    /// too, its batch did not archive the range as far as the ledger knows.
    pub committed: bool,
    /// The file's first page as the read saw it.
    pub content_fingerprint: Option<ContentFingerprint>,
    /// Of every byte of the file below `end_byte`.
    pub prefix_digest: Option<vtop_core::types::PrefixDigest>,
}

/// The columns of [`FileRange`] as both stores read them.
pub(crate) struct FileRangeColumns {
    pub batch_id: String,
    pub path: String,
    pub inode: Option<String>,
    pub start: Option<i64>,
    pub end: Option<i64>,
    pub state: String,
    pub content: Option<String>,
    pub prefix: Option<String>,
}

impl From<FileRangeColumns> for FileRange {
    /// What cannot be read is taken for the most that it can be: a range that
    /// was not archived, of the whole file.
    fn from(row: FileRangeColumns) -> Self {
        let byte = |at: Option<i64>| at.and_then(|at| u64::try_from(at).ok());
        let range = byte(row.start).zip(byte(row.end));
        let (start_byte, end_byte) = range.unwrap_or((0, u64::MAX));
        let content = row.content.as_deref();
        let prefix = row.prefix.as_deref();
        Self {
            batch_id: row.batch_id,
            path: row.path,
            inode: row.inode.and_then(|inode| inode.parse().ok()),
            start_byte,
            end_byte,
            committed: row.state == vtop_core::state_machine::BatchState::SourceCommitted.as_str(),
            content_fingerprint: content.and_then(parse_content_fingerprint),
            prefix_digest: prefix.and_then(parse_prefix_digest),
        }
    }
}

impl ReplacedContent {
    pub(crate) fn of(
        batch_id: String,
        cursor: CommittedCursor,
        replaced_at: Option<String>,
    ) -> Option<Self> {
        let replaced_at = chrono::DateTime::parse_from_rfc3339(&replaced_at?).ok()?;
        let proves = cursor.inode.is_some()
            && cursor.content_fingerprint.is_some()
            && cursor.tail_fingerprint.is_some()
            && cursor.prefix_digest.is_some();
        proves.then(|| Self {
            batch_id,
            cursor,
            replaced_at: replaced_at.with_timezone(&chrono::Utc),
        })
    }
}

/// Where the ledger says a Kafka partition resumes, for one consumer group and
/// one incarnation of the topic (#614): the highest end offset any committed
/// batch of that incarnation reached.
///
/// The group's committed offset on the broker cannot answer this. The adapter
/// reads with `assign()`, so its commits carry no group generation, and Kafka
/// accepts one from an engine whose claim has already moved on - backwards or
/// forwards. The ledger's commit is fenced (#557); this is what it recorded.
///
/// A (topic, partition, consumer group) has one answer per incarnation the
/// ledger holds rows of, because the end offsets of two incarnations are
/// unrelated: a topic deleted and created again under the same name numbers
/// its offsets from zero, and the old log's highest end, taken as the new
/// log's, would make the restart skip the new log's first records. The
/// incarnation is the topic id the rows' markers carry; the adapter knows the
/// current one and picks the answer that belongs to it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommittedKafkaOffset {
    pub topic: String,
    pub partition: i32,
    pub consumer_group: String,
    /// The topic id of the rows this answer covers, or `None` for rows written
    /// before the id was recorded (or by a broker that has none). Rows of an
    /// unknown id are never compared with rows of a known one: whether they
    /// are the same incarnation cannot be told.
    pub topic_id: Option<String>,
    /// The partition resumes at the offset after this one.
    ///
    /// For a known `topic_id`: the HIGHEST last offset of any committed batch
    /// of that id, not the newest-created row's - unless two committed batches'
    /// ranges of the id overlap, which means offsets
    /// were reused (a log truncated by an unclean leader election keeps its
    /// topic id), and then the NEWEST batch's last offset, so the replacement
    /// records are read again and never skipped. Recovery can commit a window
    /// created earlier above one created later (a damaged range re-read as a
    /// new row while the window above it waited), and resuming from the newer,
    /// lower row re-archives the range between.
    ///
    /// For an unknown `topic_id`: the newest committed batch's last offset,
    /// newest by `(created_at, batch_id)` - the rule before the id existed. A
    /// maximum across rows that may be of different incarnations is not safe.
    pub end_offset: i64,
    /// The last offset of the newest-created committed row of the (topic,
    /// partition, consumer group), on the answer of the incarnation that holds
    /// that row, and `None` on the others. It is not `end_offset`, which for a
    /// known id is the highest end of the id's rows: the adapter falls back to
    /// this, as the ledger always did, when the broker does not give the
    /// topic's current id, and a newest row ending below an older one of the
    /// same id (a topic recreated while the adapter still held the old id)
    /// must not resume at the older one's end.
    pub newest_end: Option<i64>,
    /// The first offset of the lowest committed range this answer covers that
    /// the ledger still holds; retention may have deleted lower ones. `None`
    /// when no row records where it starts.
    pub first_start: Option<i64>,
    /// As [`CommittedCursor::passed_over`]: the higher last offset one of the
    /// ledger's two orders of its rows names, where they disagree and
    /// `end_offset` or `newest_end` is the lower one's.
    pub passed_over: Option<i64>,
}

/// A `content_fingerprint` read out of a stored marker as JSON text. Anything
/// that does not parse reads as "unknown", never as some other fingerprint:
/// an unknown fingerprint only forgoes a check, a wrong one would invent a
/// replacement.
///
/// Nor is a fingerprint no reader could have written (review of #578): a
/// zero length would hash nothing and match every file, and a digest that is
/// not 64 LOWERCASE hex digits - what every writer produces - can match none:
/// the comparisons are of hex text, so an uppercase digest would call the
/// unchanged file a replacement.
pub(crate) fn parse_content_fingerprint(json: &str) -> Option<ContentFingerprint> {
    serde_json::from_str::<ContentFingerprint>(json)
        .ok()
        .filter(ContentFingerprint::is_plausible)
}

/// A stored prefix digest (#748), or `None` - unknown - when it is not one
/// this build could have written: the copy proof is then not made, and the
/// copy is read from byte 0.
pub(crate) fn parse_prefix_digest(json: &str) -> Option<vtop_core::types::PrefixDigest> {
    serde_json::from_str::<vtop_core::types::PrefixDigest>(json)
        .ok()
        .filter(vtop_core::types::PrefixDigest::is_plausible)
}

/// Patch applied when advancing a batch's state. Fields set to `Some` are
/// written; `None` fields are left unchanged.
#[derive(Debug, Clone, Default)]
pub struct BatchPatch {
    pub object_uri: Option<String>,
    pub manifest_uri: Option<String>,
    pub object_sha256: Option<String>,
    pub manifest_sha256: Option<String>,
    pub manifest_version_id: Option<String>,
    pub object_size_bytes: Option<i64>,
    pub record_count: Option<i64>,
    pub error_message: Option<String>,
    /// The class of verification the batch passed (#664). Written only with
    /// the transition to VERIFIED; a store refuses it on any other.
    pub verification_class: Option<VerificationClass>,
}

impl BatchPatch {
    /// Derive a patch from a fully built manifest (object + manifest hashes,
    /// URIs and record count).
    pub fn from_manifest(m: &VtopManifest) -> Self {
        Self {
            object_uri: Some(m.object.uri.clone()),
            manifest_uri: Some(m.manifest.uri.clone()),
            object_sha256: Some(m.object.checksum.clone()),
            manifest_sha256: Some(m.manifest.sha256.clone()),
            // The version is assigned by storage at upload time, not derivable
            // from the manifest itself.
            manifest_version_id: None,
            object_size_bytes: Some(m.object.size_bytes as i64),
            record_count: Some(m.record_count as i64),
            error_message: None,
            verification_class: None,
        }
    }
}

/// Open batches that a start leaves alone, because another engine name holds
/// them under a lease that has not run out.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HeldByAnother {
    /// The `engine.name` of the holder.
    pub owner: String,
    /// As the ledger has it: a newer release can have written a type that this
    /// one does not know.
    pub source_type: String,
    pub batches: u64,
    /// When the last of these leases runs out (RFC3339).
    pub lease_until: String,
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Rows from before #564 have a fraction of any length, or none.
    #[test]
    fn a_row_begun_in_the_second_asked_for_passes_however_it_is_spelled() {
        let mut row = crate::test_battery::sample_record("since");
        let filter = BatchFilter {
            created_since: Some("2026-05-01T12:00:01.7+02:00".parse().unwrap()),
            ..Default::default()
        };
        for (created_at, passes) in [
            ("2026-05-01T10:00:00.999999999+00:00", false),
            ("2026-05-01T10:00:00+00:00", false),
            ("2026-05-01T10:00:01+00:00", true),
            ("2026-05-01T10:00:01.5+00:00", true),
            ("2026-05-01T10:00:01.000000000+00:00", true),
            ("2026-05-01T10:00:02+00:00", true),
        ] {
            row.created_at = created_at.into();
            assert_eq!(filter.matches(&row), passes, "{created_at}");
        }
    }

    /// #664: a serialized record (a prune digest row) carries the class only
    /// when it is known, so a legacy row serializes as an older release wrote
    /// it, and a value this build does not know reads as unknown rather than
    /// failing the whole digest.
    #[test]
    fn a_serialized_verification_class_is_optional_and_read_leniently() {
        let mut rec = crate::test_battery::sample_record("serde-664");
        let legacy = serde_json::to_value(&rec).unwrap();
        assert!(
            legacy.get("verification_class").is_none(),
            "an unknown class must not be written: {legacy}"
        );
        assert_eq!(
            serde_json::from_value::<BatchRecord>(legacy.clone())
                .unwrap()
                .verification_class,
            None
        );
        rec.verification_class = Some(VerificationClass::SizeOnly);
        let known = serde_json::to_value(&rec).unwrap();
        assert_eq!(known["verification_class"], "size_only");
        assert_eq!(
            serde_json::from_value::<BatchRecord>(known)
                .unwrap()
                .verification_class,
            Some(VerificationClass::SizeOnly)
        );
        for stored in [serde_json::json!("quantum"), serde_json::Value::Null] {
            let mut newer = legacy.clone();
            newer["verification_class"] = stored.clone();
            assert_eq!(
                serde_json::from_value::<BatchRecord>(newer)
                    .unwrap_or_else(|e| panic!("{stored}: {e}"))
                    .verification_class,
                None,
                "{stored}"
            );
        }
    }

    /// #626: a serialized record carries `sealed_at` only when known, and one
    /// that is not an RFC 3339 instant - or not a string - reads as unknown
    /// instead of failing the whole digest.
    #[test]
    fn a_serialized_seal_instant_is_optional_and_read_leniently() {
        let mut rec = crate::test_battery::sample_record("serde-626");
        let legacy = serde_json::to_value(&rec).unwrap();
        assert!(legacy.get("sealed_at").is_none(), "{legacy}");
        rec.sealed_at = Some("2026-03-04T05:59:59.900+00:00".into());
        let known = serde_json::to_value(&rec).unwrap();
        assert_eq!(
            serde_json::from_value::<BatchRecord>(known)
                .unwrap()
                .sealed_at
                .as_deref(),
            Some("2026-03-04T05:59:59.900+00:00")
        );
        for stored in [
            serde_json::json!("yesterday"),
            serde_json::json!(""),
            serde_json::json!(42),
            serde_json::json!({"at": 1}),
            serde_json::Value::Null,
        ] {
            let mut odd = legacy.clone();
            odd["sealed_at"] = stored.clone();
            assert_eq!(
                serde_json::from_value::<BatchRecord>(odd)
                    .unwrap_or_else(|e| panic!("{stored}: {e}"))
                    .sealed_at,
                None,
                "{stored}"
            );
        }
    }

    /// Review of #578: a stored fingerprint no reader could have written is
    /// unknown, never a fingerprint - `len: 0` would match every file.
    #[test]
    fn an_implausible_stored_fingerprint_reads_as_unknown() {
        let good = ContentFingerprint::of(b"abc\n").unwrap();
        let json = serde_json::to_string(&good).unwrap();
        assert_eq!(parse_content_fingerprint(&json), Some(good.clone()));
        let empty_digest = vtop_core::checksum::sha256_bytes(b"");
        for bad in [
            format!(r#"{{"len":0,"sha256":"{empty_digest}"}}"#),
            format!(r#"{{"len":4097,"sha256":"{}"}}"#, good.sha256),
            r#"{"len":4,"sha256":"not-a-digest"}"#.to_owned(),
            format!(r#"{{"len":4,"sha256":"{}"}}"#, &good.sha256[..63]),
            format!(
                r#"{{"len":4,"sha256":"{}"}}"#,
                good.sha256.to_ascii_uppercase()
            ),
            "null".to_owned(),
            "{".to_owned(),
        ] {
            assert_eq!(parse_content_fingerprint(&bad), None, "{bad}");
        }
    }
}
