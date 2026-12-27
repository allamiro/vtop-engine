//! The `StateStore` abstraction.
//!
//! The engine depends on this trait, not on any concrete backend, so the same
//! verify-before-commit ledger can live in SQLite (dev / single node) or a
//! Postgres-compatible database (HA fleet) without the engine changing. Every
//! backend routes its transitions through [`vtop_core::state_machine`], so the
//! invariant "source progress is never committed for unverified data" holds
//! regardless of which store is plugged in.
//!
//! Phase 1 of the HA plan: this trait exists and SQLite implements it; the
//! engine holds a `Box<dyn StateStore>`. Postgres arrives in Phase 3 behind a
//! Cargo feature and implements the exact same trait.

use crate::models::{
    BatchFilter, BatchPatch, BatchRecord, CommittedCursor, CommittedKafkaOffset, CommittedOver,
    FileRange, HeldByAnother, Newest, PathPage, ReplacedContent, RowKey, VerificationClass,
};
use crate::sqlite_store::SqliteStateStore;
use async_trait::async_trait;
use std::collections::HashSet;
use vtop_core::errors::VtopError;
use vtop_core::state_machine::BatchState;
use vtop_core::types::{ProgressMarker, SourceType};

/// Construct a state store from a connection string, dispatching on the URI
/// scheme. The engine calls this instead of naming a concrete backend, so the
/// deployment picks the store with one config value.
///
/// - `sqlite://path`, `sqlite:path`, `sqlite::memory:`, or a bare path → SQLite
/// - `postgres://…` / `postgresql://…` → Postgres (Phase 3, behind the
///   `postgres` feature; an unhelpful build without it returns a clear error)
///
/// Every request on the returned store is bounded by
/// [`crate::deadline::DEFAULT_REQUEST_DEADLINE`] (#556); use
/// [`connect_state_store_with_deadline`] to choose the bound.
pub async fn connect_state_store(conn_str: &str) -> Result<Box<dyn StateStore>, VtopError> {
    connect_state_store_with_deadline(conn_str, crate::deadline::DEFAULT_REQUEST_DEADLINE).await
}

/// [`connect_state_store`] with an explicit bound on every request: `point`
/// for single-row operations, ten times it for whole-ledger scans. A store
/// that stops answering then fails its request instead of blocking the caller
/// (see [`crate::deadline`]). Opening a Postgres store (connecting and the
/// schema check) is bounded by `point` as well.
pub async fn connect_state_store_with_deadline(
    conn_str: &str,
    point: std::time::Duration,
) -> Result<Box<dyn StateStore>, VtopError> {
    let inner: Box<dyn StateStore> =
        if conn_str.starts_with("postgres://") || conn_str.starts_with("postgresql://") {
            #[cfg(feature = "postgres")]
            {
                // Opening the store is network work too: the pool connects and
                // the schema check queries. A server that accepts the
                // connection and goes silent would hang startup outside the
                // bound the wrapper applies to every later request (review of
                // #568).
                let opened =
                    tokio::time::timeout(point, crate::pg_store::PgStateStore::connect(conn_str))
                        .await
                        .map_err(|_| {
                            VtopError::State(format!(
                                "state store connect did not complete within {point:?} \
                                 (dialing the server, the handshake, or the schema check)"
                            ))
                        })??;
                Box::new(opened)
            }
            #[cfg(not(feature = "postgres"))]
            {
                return Err(VtopError::State(
                    "postgres:// state store requires a build with --features postgres".to_string(),
                ));
            }
        } else {
            // Everything else is treated as SQLite (including a bare filesystem
            // path), matching the existing single-node default.
            Box::new(SqliteStateStore::connect(conn_str).await?)
        };
    Ok(Box::new(crate::deadline::DeadlineStore::new(inner, point)))
}

/// Apply state-store schema migrations explicitly.
///
/// SQLite retains its embedded single-node behavior and initializes when it is
/// opened, up to what older releases cannot misread; its one-way steps are
/// taken here only (`SqliteStateStore::migrate`). PostgreSQL migrations are
/// intentionally separate from runtime connection setup so the engine
/// identity never needs DDL privileges.
pub async fn migrate_state_store(conn_str: &str) -> Result<(), VtopError> {
    let lower = conn_str.trim().to_ascii_lowercase();
    if lower.starts_with("postgres://") || lower.starts_with("postgresql://") {
        #[cfg(feature = "postgres")]
        {
            return crate::pg_store::PgStateStore::migrate(conn_str).await;
        }
        #[cfg(not(feature = "postgres"))]
        {
            return Err(VtopError::Config(
                "PostgreSQL state store requested, but this build lacks the `postgres` feature"
                    .into(),
            ));
        }
    }

    SqliteStateStore::migrate(conn_str).await
}

/// Normalize a caller-supplied RFC3339 instant to canonical UTC text, so the
/// stores' lexicographic lease comparisons are sound regardless of the offset
/// spelling the caller used (`Z`, `+00:00`, `+02:00`, ...). Rejecting invalid
/// input here beats silently mis-ordering a lease at the SQL layer (#118
/// review).
pub(crate) fn normalize_rfc3339_utc(label: &str, s: &str) -> Result<String, VtopError> {
    chrono::DateTime::parse_from_rfc3339(s)
        .map(|d| d.with_timezone(&chrono::Utc).to_rfc3339())
        .map_err(|e| VtopError::State(format!("{label} is not RFC3339 ({s}): {e}")))
}

/// `created_at` as the ledger stores it: UTC with exactly nine fraction digits.
///
/// The restart cursor and history pruning both pick a path's newest committed
/// row by comparing `created_at` as TEXT (an index can serve that; a parsed
/// instant cannot). Text order is time order only for one fixed-width form:
/// `.1Z` sorts after `.15Z` though it is 50 ms earlier (review of #564).
/// Rows the engine wrote before this (`to_rfc3339`: `+00:00`, 0, 3, 6 or 9
/// digits) still sort below a canonical value of the same instant or later,
/// because `+` and `.` sort below every digit. A value that does not parse is
/// stored as given.
pub(crate) fn canonical_created_at(s: &str) -> String {
    chrono::DateTime::parse_from_rfc3339(s)
        .map(|d| {
            d.with_timezone(&chrono::Utc)
                .to_rfc3339_opts(chrono::SecondsFormat::Nanos, false)
        })
        .unwrap_or_else(|_| s.to_owned())
}

/// `created_at` cut to its second, to compare the column with: nothing that was
/// written later sorts below it, in any of the forms that releases wrote, and
/// under a collation that leaves out the signs between the digits.
/// [`is_after`] then decides about the rows of that second.
pub(crate) fn to_the_second(created_at: &str) -> &str {
    const SECOND: usize = "2026-01-01T00:00:00".len();
    created_at.get(..SECOND).unwrap_or(created_at)
}

/// Whether `row` comes after the row with this `created_at` and `batch_id`.
pub(crate) fn is_after(row: &BatchRecord, after: (&str, &str)) -> bool {
    (row.created_at.as_str(), row.batch_id.as_str()) > after
}

/// [`StateStore::newest_created_at`] from the text a store answered.
pub(crate) fn parse_newest_created_at(
    newest: Option<String>,
) -> Result<Option<chrono::DateTime<chrono::Utc>>, VtopError> {
    let Some(newest) = newest else {
        return Ok(None);
    };
    match chrono::DateTime::parse_from_rfc3339(&newest) {
        Ok(at) => Ok(Some(at.with_timezone(&chrono::Utc))),
        Err(_) => Err(VtopError::State(NOT_A_TIME.to_owned())),
    }
}

/// Of the latest `created_at`. The stores name its row with it.
pub(crate) const NOT_A_TIME: &str = "it is not the time that the row was created at";

/// Above the `created_at` of every row, as text and in every collation.
pub(crate) const ABOVE_EVERY_TIME: &str = "9999-12-31T23:59:59Z";

/// Above every row, and below every one.
pub(crate) const ABOVE_EVERY_ROW: (&str, &str) = (ABOVE_EVERY_TIME, "");
pub(crate) const BELOW_EVERY_ROW: (&str, &str) = ("", "");

/// The path a row's marker names; its source name for a marker without one.
fn marker_path(row: &BatchRecord) -> &str {
    match &row.progress_end {
        ProgressMarker::File { path, .. } | ProgressMarker::SyslogSpool { path, .. } => path,
        _ => &row.source_name,
    }
}

/// Refuse an insert in any state but BATCHING, before any SQL runs (#625).
/// Every later write goes through the state machine; the insert is the one
/// that does not, so a row born VERIFIED could be committed without ever
/// having been verified. The engine only creates rows in BATCHING; this keeps
/// any other caller (an import or repair tool, a refactor) from doing less.
pub(crate) fn require_batching_insert(rec: &BatchRecord) -> Result<(), VtopError> {
    if rec.state == BatchState::Batching {
        return Ok(());
    }
    Err(VtopError::InvalidStateForOperation {
        expected: BatchState::Batching,
        actual: rec.state,
    })
}

/// Refuse a verification class on any transition but the one to VERIFIED,
/// before any SQL runs (#664). The class describes the verification that
/// admitted the row to VERIFIED; written at another transition it would
/// describe nothing, and a later commit would be counted by it.
pub(crate) fn require_class_only_at_verified(
    batch_id: &str,
    to: BatchState,
    patch: &BatchPatch,
) -> Result<(), VtopError> {
    match patch.verification_class {
        Some(class) if to != BatchState::Verified => Err(VtopError::State(format!(
            "batch {batch_id}: a verification class ({}) is recorded only with the transition \
             to verified, not to {to}",
            class.as_str()
        ))),
        _ => Ok(()),
    }
}

/// What [`StateStore::for_each_batch`] gives each row to.
pub type BatchVisitor<'a> = dyn FnMut(BatchRecord) -> Result<(), VtopError> + Send + 'a;

/// What [`StateStore::for_each_committed_path`] gives each path's files to.
pub type CommittedPathVisitor<'a> =
    dyn FnMut(Vec<CommittedCursor>) -> Result<(), VtopError> + Send + 'a;

/// What [`StateStore::for_each_replaced_content`] gives each row to.
pub type ReplacedContentVisitor<'a> =
    dyn FnMut(ReplacedContent) -> Result<(), VtopError> + Send + 'a;

/// What [`StateStore::for_each_file_range`] gives each row to.
pub type FileRangeVisitor<'a> = dyn FnMut(FileRange) -> Result<(), VtopError> + Send + 'a;

/// How many rows [`StateStore::is_committed_from`] looks at on each side of the
/// byte. A path of `logrotate` has a new inode at each rotation, and the rows of
/// all of them lie among those of the file asked about.
pub const NEAREST_ROWS: i64 = 1_000;

/// How many rows a SQL store reads to answer [`StateStore::committed_over`]. A
/// path can have millions, and the question is asked for each open row at a
/// start, and again and again while a range is owed.
#[derive(Debug, Clone, Copy)]
pub struct CommittedLimits {
    /// All that were written at the path since the range failed, up to so many.
    pub since: i64,
    /// Where there are more, so many of the first and of the last of them, of
    /// those that end in the range from its end down, and of those that end next
    /// above it.
    pub nearest: i64,
}

impl CommittedLimits {
    pub const OF_A_QUESTION: Self = Self {
        since: 10_000,
        nearest: NEAREST_ROWS,
    };
}

/// Why a SQL store did not answer: what the database said, or a row that was read
/// and is damaged. The first names no row.
#[derive(Debug)]
pub(crate) enum ReadError {
    Database(sqlx::Error),
    Row(VtopError),
}

impl From<sqlx::Error> for ReadError {
    fn from(error: sqlx::Error) -> Self {
        Self::Database(error)
    }
}

impl From<VtopError> for ReadError {
    fn from(error: VtopError) -> Self {
        Self::Row(error)
    }
}

/// Whether the batch `row` of a file or spool begins below the byte `end`.
pub(crate) fn begins_below(row: &BatchRecord, end: u64) -> bool {
    match &row.progress_start {
        ProgressMarker::File { start_byte, .. }
        | ProgressMarker::SyslogSpool { start_byte, .. } => *start_byte < end,
        ProgressMarker::Kafka { .. } => false,
    }
}

/// The answer from the parts that a SQL store read, whose rows are over the
/// range: those after `after`, each once, oldest first.
pub(crate) fn committed_over_of(
    mut over: Vec<BatchRecord>,
    after: (&str, &str),
    is_part: bool,
) -> CommittedOver {
    over.retain(|row| is_after(row, after));
    over.sort_by(|a, b| (&a.created_at, &a.batch_id).cmp(&(&b.created_at, &b.batch_id)));
    over.dedup_by(|a, b| a.batch_id == b.batch_id);
    match is_part {
        true => CommittedOver::Part(over),
        false => CommittedOver::All(over),
    }
}

/// The files of one page of a path, from its rows in their order, the newest
/// first: the inode as text, the time and the id of each.
pub(crate) fn page_of_a_path(
    rows: impl IntoIterator<Item = (Option<String>, RowKey)>,
    limit: u32,
) -> PathPage {
    let mut page = PathPage::default();
    let mut seen = std::collections::HashSet::new();
    let mut read = 0;
    for (inode, key) in rows {
        read += 1;
        page.first.get_or_insert_with(|| key.clone());
        let inode = inode.and_then(|inode| inode.parse().ok());
        if let Some(inode) = inode.filter(|inode| seen.insert(*inode)) {
            page.files.push((inode, key.clone()));
        }
        page.last = Some(key);
    }
    if read < limit {
        page.last = None;
    }
    page
}

/// The path and the inode of a marker of a file or a spool.
fn file_of_marker(marker: &ProgressMarker) -> Option<(&str, Option<u64>)> {
    match marker {
        ProgressMarker::File { path, inode, .. }
        | ProgressMarker::SyslogSpool { path, inode, .. } => Some((path, *inode)),
        ProgressMarker::Kafka { .. } => None,
    }
}

/// The committed rows of one path, the newest first, for the defaults of the
/// trait.
async fn committed_rows_of(
    store: &(impl StateStore + ?Sized),
    source_type: &SourceType,
    path: &str,
) -> Result<Vec<BatchRecord>, VtopError> {
    let mut rows = store.list_batches().await?;
    rows.retain(|row| {
        row.state == BatchState::SourceCommitted
            && row.source_type == *source_type
            && marker_path(row) == path
    });
    rows.sort_by(|a, b| (&b.created_at, &b.batch_id).cmp(&(&a.created_at, &a.batch_id)));
    Ok(rows)
}

/// The default of [`StateStore::committed_batches_of_path`] and of
/// [`StateStore::superseded_batches_of_path`]: a page of `rows`, those of a state, a
/// source type and a path.
fn page_of_batches(
    mut rows: Vec<BatchRecord>,
    (state, source_type, path): (BatchState, SourceType, &str),
    below: Option<(&str, &str)>,
    limit: u32,
) -> Vec<BatchRecord> {
    rows.retain(|row| {
        row.state == state
            && row.source_type == source_type
            && marker_path(row) == path
            && below.is_none_or(|below| (&*row.created_at, &*row.batch_id) < below)
    });
    rows.sort_by(|a, b| (&b.created_at, &b.batch_id).cmp(&(&a.created_at, &a.batch_id)));
    rows.truncate(limit as usize);
    rows
}

/// A durable, replay-safe ledger of batch state transitions.
///
/// The method set is deliberately small and matches exactly what the engine
/// needs; it is the single seam between the engine and any storage backend.
#[async_trait]
pub trait StateStore: Send + Sync {
    /// Insert a batch when it first enters the store. A duplicate `batch_id`
    /// MUST fail rather than overwrite an existing — possibly committed — row.
    /// A record in any state other than BATCHING MUST likewise be refused,
    /// before any SQL runs (#625).
    async fn save_batch_state(&self, rec: &BatchRecord) -> Result<(), VtopError>;

    /// Validate and persist a state transition. The transition MUST be checked
    /// against [`vtop_core::state_machine::transition`] so an illegal move
    /// (notably any non-VERIFIED → SOURCE_COMMITTED) is rejected and the store
    /// is left unchanged.
    ///
    /// The transition to VERIFIED writes `patch.verification_class` as the
    /// row's class, `None` included (#664); every other transition leaves the
    /// class as it is, and one whose patch carries a class is refused.
    async fn update_batch_state(
        &self,
        batch_id: &str,
        to: BatchState,
        patch: &BatchPatch,
    ) -> Result<(), VtopError>;

    /// Fetch a single batch, or `None` if it does not exist.
    async fn get_batch(&self, batch_id: &str) -> Result<Option<BatchRecord>, VtopError>;

    /// Atomically claim every incomplete batch this `owner` may work on, and
    /// return the claimed rows (#93).
    ///
    /// Claimable = in neither terminal state (SOURCE_COMMITTED, SUPERSEDED -
    /// #567), and (already owned by `owner`, OR never owned, OR the previous
    /// owner's lease has expired as of `now`).
    /// The claim is ONE update — set owner and a fresh lease on exactly the
    /// claimable rows — so two engines recovering concurrently cannot both
    /// claim the same batch: a live engine's in-flight work is never touched,
    /// and a dead engine's work transfers wholesale after lease expiry.
    ///
    /// `now` and `lease_until` are passed in (RFC3339) rather than read from
    /// the DB clock so the semantics are identical across backends and
    /// testable without waiting out a real lease.
    async fn claim_incomplete_batches(
        &self,
        owner: &str,
        now: &str,
        lease_until: &str,
    ) -> Result<Vec<BatchRecord>, VtopError>;

    /// Extend this process's lease on `batch_id` to `lease_until` (RFC3339),
    /// if it still holds the claim: `true` when it does (the lease is
    /// extended), `false` when it holds no claim on the row or another engine
    /// has claimed it since (nothing is changed) (#624).
    ///
    /// ONE conditional write on the claim generation this process holds, so
    /// it is atomic with any competing claim: whichever lands first wins. A
    /// caller that is about to move a source for a row it has held a while
    /// renews first - after a `true`, no other engine can claim the row until
    /// the new lease runs out, so the move cannot race a new owner's re-read.
    /// Detecting the lost claim at the ledger write AFTER the move is too
    /// late: a source commit cannot be undone, and with `delete_after_commit`
    /// it can delete the file.
    async fn renew_claim(&self, batch_id: &str, lease_until: &str) -> Result<bool, VtopError>;

    /// Highest committed `end_byte` per source path for a byte-offset source
    /// type (file / syslog spool), computed IN THE STORE.
    ///
    /// Recovery seeds adapter cursors from this. It must be an aggregate
    /// query: materialising the whole ledger to compute a per-path MAX makes
    /// startup memory grow without bound as history accumulates (#77).
    async fn max_committed_end_bytes(
        &self,
        source_type: SourceType,
    ) -> Result<Vec<(String, u64)>, VtopError>;

    /// The cursor each byte-offset source path resumes from, computed IN THE
    /// STORE like [`StateStore::max_committed_end_bytes`] (#77).
    ///
    /// Per path: the NEWEST committed batch - created last, which is the
    /// window read last, ties by `batch_id` - and its own inode, end byte and
    /// observed file size. Not a maximum: two files that have lived at one
    /// path (#558), or one file before and after a `copytruncate` (same
    /// inode, review of #564), must never lend each other an offset.
    ///
    /// History pruning keeps exactly this row for every path, so the answer
    /// is the same before and after any prune.
    async fn committed_cursors(
        &self,
        source_type: SourceType,
    ) -> Result<Vec<CommittedCursor>, VtopError>;

    /// Where each Kafka (topic, partition, consumer group) resumes according
    /// to the ledger, one answer per incarnation of the topic the ledger holds
    /// rows of, computed IN THE STORE (#77, #614).
    ///
    /// An incarnation is a topic id (the UUID the broker gives a topic, which
    /// a deleted and recreated topic does not keep) as the markers record it.
    /// For a known id the answer is the HIGHEST end offset of its committed
    /// batches, not the end of the newest-created row: recovery can commit a
    /// window created earlier above one created later - a damaged range is
    /// re-read as a new row while the window above it is held, and both are
    /// then committed - and resuming from the newer, lower row re-archives
    /// the range between (a duplicate, never a loss). A maximum is safe only
    /// within one incarnation: a recreated topic numbers its offsets from
    /// zero, and the old log's highest end would skip the new log's first
    /// records. Nor is it safe across a truncation: a log cut short by an
    /// unclean leader election keeps its id and reuses offsets, which shows as
    /// two committed rows of the id whose ranges overlap (the A, B, C sequence does not overlap: C fills the hole below B). An
    /// id so marked answers with its NEWEST row's end, as rows of no id do, so
    /// the replacement records are read again and never skipped.
    ///
    /// Rows with no id (written before it was recorded) are one more answer,
    /// the newest committed row's end, as the ledger always resumed. They are
    /// never compared with rows of a known id. [`CommittedKafkaOffset::newest_end`]
    /// carries the end of the unit's newest-created row on the answer that
    /// holds it.
    ///
    /// The Kafka adapter resumes from this rather than from the group's
    /// committed offset on the broker, which any engine can move, fenced or
    /// not. History pruning keeps exactly the rows this reads - per
    /// incarnation the highest end (ties broken by `(created_at, batch_id)`),
    /// and for the rows of no id the newest - so every answer is the same
    /// before and after any prune.
    async fn committed_kafka_offsets(&self) -> Result<Vec<CommittedKafkaOffset>, VtopError>;

    /// The latest `created_at` of any row, in any state; `None` for a ledger
    /// with no row (#714). An engine reads it once, before it writes its
    /// first row, and stamps no row at or below it: the restart cursors and
    /// history pruning rank rows by `created_at`, so a row stamped below an
    /// older one, by a clock that was set back, would not count as newer.
    ///
    /// A stored value that is not a time (no release writes one) is an error,
    /// not "no row": the engine would stamp rows below others without saying
    /// so.
    async fn newest_created_at(&self) -> Result<Option<chrono::DateTime<chrono::Utc>>, VtopError>;

    /// The newest committed batch of EACH FILE (inode) that has lived at each
    /// path, computed in the store like [`StateStore::committed_cursors`]:
    /// newest by `(created_at, batch_id)`, the order the windows were read and
    /// the order pruning keeps the newest row by, so equal timestamps break
    /// the same way everywhere. Ordered by path, and within a path newest
    /// first, so the first row of each path is the one
    /// [`StateStore::committed_cursors`] answers.
    ///
    /// For a byte-offset source whose failed range can be re-read from a file
    /// rotated away from its path (#621). That re-read commits under the path
    /// AFTER the batches of the file now at the path, so the newest row of the
    /// path is not always the current file's, and the restart seed picks the
    /// row of the file at the path from these. A FAILED row stays in the
    /// ledger and is rewound again at every restart, so recovery also starts
    /// such a re-read above what a later batch already archived of that file.
    ///
    /// Rows that recorded no inode (legacy, or a platform without inodes)
    /// cannot be told apart by file, so they are answered TOGETHER as one
    /// entry per path with `inode: None`: the newest of them. No caller may
    /// attribute that entry to a particular file.
    ///
    /// History pruning keeps one row per path, so older files' rows can be
    /// gone; the caller then falls back to the newest row, or re-reads, which
    /// costs a duplicate, never a skip.
    async fn committed_cursors_by_file(
        &self,
        source_type: SourceType,
    ) -> Result<Vec<CommittedCursor>, VtopError>;

    /// Every row of [`StateStore::committed_cursors_by_file`], in its order
    /// and from one statement, given to `visit` a path at a time (#736): the
    /// files that have lived at the path, never none. A restart reads this
    /// for every file ever archived, so it must not need the whole answer in
    /// memory: both SQL stores hold one path's rows and a few more.
    ///
    /// `visit` is not async, and the first error ends the read, for the
    /// reasons [`StateStore::for_each_batch`] gives.
    ///
    /// The default reads the whole answer first; a store that can stream
    /// overrides it, and a store that wraps another forwards it.
    async fn for_each_committed_path(
        &self,
        source_type: SourceType,
        visit: &mut CommittedPathVisitor<'_>,
    ) -> Result<(), VtopError> {
        let rows = self.committed_cursors_by_file(source_type).await?;
        let mut rows = rows.into_iter().peekable();
        while let Some(newest) = rows.next() {
            let mut files = vec![newest];
            while let Some(older) = rows.next_if(|row| row.path == files[0].path) {
                files.push(older);
            }
            visit(files)?;
        }
        Ok(())
    }

    /// The last committed row of each content that a file (a path and an
    /// inode) held before its present one, in no order. `copytruncate` keeps
    /// the inode, so [`StateStore::committed_cursors_by_file`] answers with the
    /// newest content alone, and a copy of an older one has nothing to be
    /// recognised by. Never a row that one answers with as the file's newest,
    /// and never a place to resume the file at its own path from.
    ///
    /// A content is taken to end where the next committed row of the file, by
    /// `(created_at, batch_id)`, begins below its end. A range that was read
    /// again ends one too: then two rows of one content are answered. One that
    /// was archived below the position of its file ([`BatchRecord::resume`]) is
    /// passed over: it ends nothing. Rows
    /// that cannot prove a copy ([`ReplacedContent`]) are left out, and
    /// history pruning removes these rows like any other.
    ///
    /// Read a row at a time, for the reasons and with the rules of
    /// [`StateStore::for_each_committed_path`]. The default answers nothing,
    /// which costs a duplicate; a store that wraps another forwards it.
    async fn for_each_replaced_content(
        &self,
        _source_type: SourceType,
        _visit: &mut ReplacedContentVisitor<'_>,
    ) -> Result<(), VtopError> {
        Ok(())
    }

    /// What every row, in any state, of the files at `paths` says of its range,
    /// but for those with a [`BatchRecord::resume`], which have no digest,
    /// newest first by `(created_at, batch_id)`. Only read, and a row at a
    /// time: a file can have a hundred thousand of them.
    ///
    /// For a copy of one of these files (#748). The digest in a committed row
    /// is of what was READ below its end. Only the rows themselves tell what of
    /// that was ARCHIVED. History pruning removes them, and the caller then
    /// takes less for archived.
    ///
    /// The same rules as [`StateStore::for_each_committed_path`], and the same
    /// default as [`StateStore::for_each_replaced_content`].
    async fn for_each_file_range(
        &self,
        _source_type: SourceType,
        _paths: &[String],
        _visit: &mut FileRangeVisitor<'_>,
    ) -> Result<(), VtopError> {
        Ok(())
    }

    /// The committed rows of one file, the source `path` and `inode`, that
    /// overlap `range` (bytes) and come after `after`, the `created_at` and
    /// `batch_id` of the row of a range that failed. Recovery asks it before it
    /// retires that range: only rows that hold the range show that it was
    /// archived since, not a position above it, and none from before it failed.
    ///
    /// It is asked again and again while a range is owed, and a path can have
    /// millions of rows. The SQL stores read no more than [`CommittedLimits`]
    /// says, and answer [`CommittedOver::Part`] where there are more. No row is
    /// there that the whole path would not give. And where the rows that end at
    /// the end of the range are too many, none is: each can show that the file
    /// was written again. The default reads the whole ledger; a store that wraps
    /// another forwards it.
    async fn committed_over(
        &self,
        source_type: SourceType,
        path: &str,
        inode: u64,
        range: std::ops::Range<u64>,
        after: (&str, &str),
    ) -> Result<CommittedOver, VtopError> {
        let mut rows = committed_rows_of(self, &source_type, path).await?;
        let end = |marker: &ProgressMarker| match marker {
            ProgressMarker::File { end_byte, .. }
            | ProgressMarker::SyslogSpool { end_byte, .. } => Some(*end_byte),
            ProgressMarker::Kafka { .. } => None,
        };
        rows.retain(|row| {
            file_of_marker(&row.progress_end).is_some_and(|(_, of)| of == Some(inode))
                && begins_below(row, range.end)
                && end(&row.progress_end).is_some_and(|to| to > range.start)
        });
        Ok(committed_over_of(rows, after, false))
    }

    /// The newest committed row of one file, the source `path` and `inode`:
    /// looked for among the `limit` rows of the path that come first from `from`
    /// on, a row that is one of them, or from the newest one. A path has the rows
    /// of every file that was there, and
    /// [`PathWalk`](crate::path_walk::PathWalk) goes on where this answers
    /// [`Newest::NotKnown`]. The default reads the whole ledger; a store that
    /// wraps another forwards it.
    async fn newest_of_file(
        &self,
        source_type: SourceType,
        path: &str,
        inode: u64,
        from: Option<(&str, &str)>,
        limit: u32,
    ) -> Result<Newest, VtopError> {
        let mut rows = committed_rows_of(self, &source_type, path).await?;
        rows.retain(|row| from.is_none_or(|from| (&*row.created_at, &*row.batch_id) <= from));
        let is_part = from.is_some() || rows.len() > limit as usize;
        rows.truncate(limit as usize);
        let is_it = |row: &BatchRecord| {
            file_of_marker(&row.progress_end).and_then(|(_, of)| of) == Some(inode)
        };
        Ok(match rows.into_iter().find(is_it) {
            Some(row) => Newest::Is(vec![row]),
            None if is_part => Newest::NotKnown,
            None => Newest::Absent,
        })
    }

    /// `limit` of the committed rows of a path, the newest first, that come
    /// after the first of `between` and before the second: where they begin and
    /// end, and which files they are of. The default reads the whole ledger; a
    /// store that wraps another forwards it.
    async fn files_of_a_path(
        &self,
        source_type: SourceType,
        path: &str,
        between: (Option<&RowKey>, Option<&RowKey>),
        limit: u32,
    ) -> Result<PathPage, VtopError> {
        let rows = committed_rows_of(self, &source_type, path).await?;
        let rows = rows.into_iter().map(|row| {
            let inode = file_of_marker(&row.progress_end).and_then(|(_, inode)| inode);
            let key = (row.created_at, row.batch_id);
            (inode.map(|inode| inode.to_string()), key)
        });
        let (below, above) = between;
        let rows = rows
            .filter(|(_, key)| below.is_none_or(|below| key < below))
            .filter(|(_, key)| above.is_none_or(|above| key > above));
        Ok(page_of_a_path(rows.take(limit as usize), limit))
    }

    /// Whether a committed row of one file, the source `path` and `inode`,
    /// begins at byte `at` or below it. A start asks it for each file with an
    /// open row, and a file can have some hundred thousand committed ones: the
    /// answer is one word, and the SQL stores read no more than the
    /// [`NEAREST_ROWS`] of the path that end next below `at`, and as many
    /// above. So "no" can be wrong for a file whose rows lie further away.
    ///
    /// The default asks for the rows themselves; a store that wraps another
    /// forwards it.
    async fn is_committed_from(
        &self,
        source_type: SourceType,
        path: &str,
        inode: u64,
        at: u64,
    ) -> Result<bool, VtopError> {
        let below = 0..at.saturating_add(1);
        let of_any_time = ("", "");
        let rows = self
            .committed_over(source_type, path, inode, below, of_any_time)
            .await?;
        Ok(!rows.found().is_empty())
    }

    /// All batches, newest first.
    async fn list_batches(&self) -> Result<Vec<BatchRecord>, VtopError>;

    /// Every row of [`StateStore::list_batches`], in its order and from one
    /// statement, given to `visit` one at a time (#736). What `visit` sees is
    /// the ledger at one instant, as the list is, without the whole of it in
    /// memory: both SQL stores hold a few rows at once.
    ///
    /// `visit` is not async on purpose. The statement stays open until the
    /// last row was visited, and with it the snapshot that keeps SQLite from
    /// resetting its WAL and PostgreSQL from vacuuming. A caller keeps what it
    /// needs of each row, and prints it, or asks another store about it, after
    /// this call has returned.
    ///
    /// The first error, the store's or `visit`'s, ends the read and is
    /// returned. The rows visited before it are a part of the ledger, so
    /// nothing may be concluded from them.
    ///
    /// The default reads the whole list first; a store that can stream
    /// overrides it, and a store that wraps another forwards it.
    async fn for_each_batch(&self, visit: &mut BatchVisitor<'_>) -> Result<(), VtopError> {
        for row in self.list_batches().await? {
            visit(row)?;
        }
        Ok(())
    }

    /// The ids of [`StateStore::list_batches`], in its order. With
    /// [`StateStore::batches_by_ids`] a caller goes through the ledger a page
    /// at a time, with no statement open between the pages (#736).
    async fn batch_ids_newest_first(&self) -> Result<Vec<String>, VtopError> {
        let rows = self.list_batches().await?;
        Ok(rows.into_iter().map(|row| row.batch_id).collect())
    }

    /// The ids of the rows `filter` passes, newest first, and no more than
    /// `limit` of them. Rows created at the same instant come in no particular
    /// order.
    ///
    /// Both SQL stores let the database choose, so one failed row of a large
    /// ledger is found without the others being read. A row this release
    /// cannot read is therefore no error here unless it passes.
    ///
    /// The default goes over every row; a store that can query overrides it,
    /// and a store that wraps another forwards it.
    async fn batch_ids_matching(
        &self,
        filter: &BatchFilter,
        limit: Option<u32>,
    ) -> Result<Vec<String>, VtopError> {
        let limit = limit.map_or(usize::MAX, |limit| limit as usize);
        let mut ids = Vec::new();
        self.for_each_batch(&mut |row| {
            if ids.len() < limit && filter.matches(&row) {
                ids.push(row.batch_id);
            }
            Ok(())
        })
        .await?;
        Ok(ids)
    }

    /// What [`StateStore::claim_incomplete_batches`] leaves to other engine
    /// names at `now`: the open batches whose lease has not run out, one entry
    /// for each owner and source type, in the order of their names.
    async fn batches_held_by_others(
        &self,
        owner: &str,
        now: &str,
    ) -> Result<Vec<HeldByAnother>, VtopError> {
        let now = crate::store::normalize_rfc3339_utc("now", now)?;
        let mut held = std::collections::BTreeMap::<(String, &str), HeldByAnother>::new();
        for row in self.list_incomplete_batches().await? {
            let (Some(holder), Some(until)) = (row.owner, row.lease_expires_at) else {
                continue;
            };
            if holder == owner || until <= now {
                continue;
            }
            let key = (holder.clone(), row.source_type.as_str());
            let entry = held.entry(key).or_insert(HeldByAnother {
                owner: holder,
                source_type: row.source_type.as_str().to_owned(),
                batches: 0,
                lease_until: String::new(),
            });
            entry.batches += 1;
            entry.lease_until = std::mem::take(&mut entry.lease_until).max(until);
        }
        Ok(held.into_values().collect())
    }

    /// The object URIs of the newest `limit` committed batches, newest first:
    /// all of them, or those that begin with `under`. The database goes over
    /// the whole ledger, and hands over no more than `limit` rows of one
    /// column.
    async fn newest_object_uris(
        &self,
        under: Option<&str>,
        limit: u32,
    ) -> Result<Vec<String>, VtopError> {
        let limit = limit as usize;
        let mut uris = Vec::new();
        self.for_each_batch(&mut |row| {
            if let (BatchState::SourceCommitted, Some(uri)) = (row.state, row.object_uri) {
                if uris.len() < limit && under.is_none_or(|under| uri.starts_with(under)) {
                    uris.push(uri);
                }
            }
            Ok(())
        })
        .await?;
        Ok(uris)
    }

    /// The rows with these ids, in no particular order. An id with no row is
    /// left out: a prune may have deleted it since the caller read the id.
    async fn batches_by_ids(&self, batch_ids: &[String]) -> Result<Vec<BatchRecord>, VtopError> {
        let wanted: HashSet<&str> = batch_ids.iter().map(String::as_str).collect();
        let mut rows = self.list_batches().await?;
        rows.retain(|row| wanted.contains(row.batch_id.as_str()));
        Ok(rows)
    }

    /// Batches that have entered the store but reached neither terminal state
    /// (`SOURCE_COMMITTED`, `SUPERSEDED`) — the recovery work-list.
    async fn list_incomplete_batches(&self) -> Result<Vec<BatchRecord>, VtopError>;

    /// Those of [`Self::list_incomplete_batches`] that are of `source_type`,
    /// read through the index of the states: the running engine asks for them
    /// again and again, and almost every row of a long ledger is committed.
    ///
    /// The two terminal states are left out by value. So a state that is added
    /// later is listed, and a row in a state this release does not know is an
    /// error, not a row that nobody hears of.
    async fn list_incomplete_batches_of(
        &self,
        source_type: SourceType,
    ) -> Result<Vec<BatchRecord>, VtopError>;

    /// Batches in the `FAILED` terminal state.
    async fn list_failed_batches(&self) -> Result<Vec<BatchRecord>, VtopError>;

    /// The `SOURCE_COMMITTED` rows of one source (`source_type`,
    /// `source_name`) whose object has the digest `object_sha256`.
    ///
    /// Before a VERIFIED row that waited is committed, the engine asks
    /// whether another row has already committed its exact range with the
    /// same bytes in another object: committing it too would leave two
    /// committed rows over one range naming two objects, and every record of
    /// the range archived twice (the `verification-failed` DR drill). Only
    /// rows that waited are asked about (held back, or left by recovery), so
    /// this is not on the pipeline's path.
    ///
    /// The default filters [`StateStore::list_batches`], which is right for
    /// any store and reads the whole ledger; the SQL stores answer it with
    /// one query on the `(source_type, source_name)` index.
    async fn committed_batches_with_digest(
        &self,
        source_type: SourceType,
        source_name: &str,
        object_sha256: &str,
    ) -> Result<Vec<BatchRecord>, VtopError> {
        Ok(self
            .list_batches()
            .await?
            .into_iter()
            .filter(|b| {
                b.state == BatchState::SourceCommitted
                    && b.source_type == source_type
                    && b.source_name == source_name
                    && b.object_sha256.as_deref() == Some(object_sha256)
            })
            .collect())
    }

    /// The `SOURCE_COMMITTED` rows of one file or spool path, the newest first
    /// by `(created_at, batch_id)`, at most `limit` of them and only those
    /// below `below`, the `(created_at, batch_id)` of the last row of the page
    /// before. The path is the one in the row's marker, as in
    /// [`StateStore::committed_cursors`].
    ///
    /// Before a file that an earlier process archived is deleted, the store is
    /// asked for the objects of these rows. A file can have many, so they are
    /// read a page at a time.
    ///
    /// The default filters [`StateStore::list_batches`]; the SQL stores read
    /// the page from the index the restart cursors use.
    async fn committed_batches_of_path(
        &self,
        source_type: SourceType,
        path: &str,
        below: Option<(&str, &str)>,
        limit: u32,
    ) -> Result<Vec<BatchRecord>, VtopError> {
        let of = (BatchState::SourceCommitted, source_type, path);
        Ok(page_of_batches(
            self.list_batches().await?,
            of,
            below,
            limit,
        ))
    }

    /// The `SUPERSEDED` rows of one file or spool path, as
    /// [`StateStore::committed_batches_of_path`] gives the committed ones. A row that
    /// was closed still says that its range was read, and when.
    async fn superseded_batches_of_path(
        &self,
        source_type: SourceType,
        path: &str,
        below: Option<(&str, &str)>,
        limit: u32,
    ) -> Result<Vec<BatchRecord>, VtopError> {
        let of = (BatchState::Superseded, source_type, path);
        Ok(page_of_batches(
            self.list_batches().await?,
            of,
            below,
            limit,
        ))
    }

    /// Whether the row `older` was made before `newer`, by every order that the
    /// ledger keeps of its rows. `false` if it cannot tell: they have one time,
    /// one of them is gone, or two orders differ.
    ///
    /// The time of a row is above that of every older one since v0.12.7,
    /// whatever the clock says. Of a release before that, SQLite still knows in
    /// which order the rows were written. PostgreSQL does not, and goes by the
    /// time alone, as the default does.
    async fn was_made_before(&self, older: &str, newer: &str) -> Result<bool, VtopError> {
        let (older, newer) = (self.get_batch(older).await?, self.get_batch(newer).await?);
        let rows = older.zip(newer);
        Ok(rows.is_some_and(|(older, newer)| older.created_at < newer.created_at))
    }

    /// The order in which the rows `batch_ids` were written, for a ledger that keeps
    /// one beside their time: [`StateStore::was_made_before`] for many rows with one
    /// question. A row that is gone is not in it. `None` where the time is all there
    /// is.
    async fn written_order(
        &self,
        _batch_ids: &[String],
    ) -> Result<Option<std::collections::HashMap<String, i64>>, VtopError> {
        Ok(None)
    }

    /// Mark a batch `FAILED` with an error message (legal from any state).
    async fn mark_failed(&self, batch_id: &str, message: &str) -> Result<(), VtopError>;

    /// Mark a batch `VERIFIED` (legal only from `MANIFEST_UPLOADED`), recording
    /// in the same write which class of verification it passed (#664), so a
    /// recovery after a restart counts its commit by that class rather than
    /// by what its own re-check finds.
    async fn mark_verified(
        &self,
        batch_id: &str,
        class: VerificationClass,
    ) -> Result<(), VtopError>;

    /// Commit source progress (legal only from `VERIFIED`).
    async fn mark_source_committed(&self, batch_id: &str) -> Result<(), VtopError>;

    /// Incrementally delete old `SOURCE_COMMITTED` and `SUPERSEDED` history
    /// rows (#128, #567).
    ///
    /// Deletes at most `limit` rows whose `updated_at` is lexicographically
    /// below `older_than` (RFC3339 UTC, the format every writer uses) and
    /// returns the number deleted. A SUPERSEDED row is never a restart
    /// cursor, so it needs no newer row to be deleted. Three protections are
    /// non-negotiable: rows in any other state are never touched; rows at or
    /// after the
    /// cutoff are never touched; for every source path (falling back to
    /// `source_name` when the progress marker carries no path) the NEWEST
    /// committed row - by `created_at`, then `batch_id` - is always retained;
    /// and for a Kafka row, for every (topic, partition, consumer group,
    /// topic id), the row with the HIGHEST end offset (ties by `created_at`,
    /// then `batch_id`) is always retained - for rows with no topic id, the
    /// NEWEST - and, while an id is unresolved (its highest end is above its
    /// newest row's end), every committed row of it, since the overlap that
    /// marks a truncation is read from those rows - so [`StateStore::committed_cursors`] and
    /// [`StateStore::committed_kafka_offsets`] return identical answers
    /// before and after any prune. A store that also keeps the order its rows
    /// were written in (SQLite) retains the row that is newest in that order
    /// as well, where the two differ (#714). [`StateStore::max_committed_end_bytes`]
    /// is not prune-invariant: the highest end byte can belong to an older
    /// generation of the file, which is exactly the row a restart must not
    /// resume from.
    async fn prune_committed_history(&self, older_than: &str, limit: u32)
        -> Result<u64, VtopError>;

    /// The rows [`StateStore::prune_committed_history`] would delete next -
    /// the same predicate and limit - read, not deleted (#560).
    ///
    /// Pruning removes the ledger's record that a range was archived, and with
    /// it the only cross-check a coverage audit has against a manifest that
    /// was later replaced. A caller that must keep that anchor lists the rows
    /// first, writes them somewhere durable, and only then deletes them with
    /// [`StateStore::prune_listed`].
    async fn prune_candidates(
        &self,
        older_than: &str,
        limit: u32,
    ) -> Result<Vec<BatchRecord>, VtopError>;

    /// Delete exactly the listed rows, each only if it still meets the prune
    /// predicate at the moment of deletion - so every deleted row was listed,
    /// and a listed row that has since become the newest of its path stays.
    /// Returns the number deleted.
    ///
    /// A prune pass that found no candidate calls this with an empty list:
    /// it deletes nothing, and a backend may finish maintenance an earlier
    /// prune left (the SQLite store returns the freed pages still on its
    /// freelist, #726).
    async fn prune_listed(&self, older_than: &str, batch_ids: &[String]) -> Result<u64, VtopError>;

    /// Append an audit record row to `audit_events` (#694), chained to the
    /// row before it ([`crate::audit`]); keyed with a key derived from `key`
    /// when one is given. Append only: no method updates or deletes a row,
    /// and pruning never touches the table.
    ///
    /// The default refuses: a store that keeps no audit table (a test
    /// double) must not pass for one that wrote the row.
    async fn append_audit(
        &self,
        row: &crate::audit::AuditInsert,
        keyring: &vtop_core::manifest::ManifestKeyring,
    ) -> Result<crate::audit::AuditRow, VtopError> {
        let _ = (row, keyring);
        Err(crate::audit::unsupported())
    }

    /// Audit rows with `seq` above `after_seq`, in `seq` order, at most
    /// `limit`.
    async fn list_audit(
        &self,
        after_seq: i64,
        limit: u32,
    ) -> Result<Vec<crate::audit::AuditRow>, VtopError> {
        let _ = (after_seq, limit);
        Err(crate::audit::unsupported())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn factory_builds_sqlite_from_various_schemes() {
        // Every SQLite spelling the engine might see must produce a working
        // store returned as the trait object (dispatch happens here, not in the
        // engine).
        for conn in ["sqlite::memory:", ":memory:"] {
            let store = connect_state_store(conn).await.expect(conn);
            // A trivial round-trip proves the boxed backend is live.
            assert!(store.list_batches().await.unwrap().is_empty());
        }
    }

    #[tokio::test]
    async fn factory_builds_sqlite_from_a_file_path() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("state.db");
        let conn = format!("sqlite://{}", path.display());
        let store = connect_state_store(&conn).await.unwrap();
        assert!(store.list_batches().await.unwrap().is_empty());
        assert!(path.exists(), "the db file should have been created");
    }

    #[tokio::test]
    async fn explicit_migration_keeps_sqlite_compatible() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("state.db");
        let conn = format!("sqlite://{}", path.display());
        migrate_state_store(&conn).await.unwrap();
        // The migration itself creates the ledger (#729): `vtopctl migrate`
        // that returned without opening the file would leave nothing.
        assert!(path.exists(), "the migration did not create {conn}");
        let store = connect_state_store(&conn).await.unwrap();
        assert!(store.list_batches().await.unwrap().is_empty());
    }

    // As `factory_rejects_postgres_without_the_feature`, for the explicit
    // migration: either spelling of a PostgreSQL URI is refused with the
    // reason, never opened as a SQLite path (#729).
    #[cfg(not(feature = "postgres"))]
    #[tokio::test]
    async fn migration_rejects_postgres_without_the_feature() {
        for conn in [
            "postgres://vtop@pg:5432/vtop",
            "postgresql://vtop@pg:5432/vtop",
        ] {
            let msg = migrate_state_store(conn).await.unwrap_err().to_string();
            assert!(
                msg.contains("PostgreSQL") && msg.contains("feature"),
                "unexpected error for {conn}: {msg}"
            );
        }
    }

    // Only meaningful WITHOUT the postgres feature: with it, a postgres:// URI
    // is dispatched to PgStateStore and tries to connect (covered by the pg
    // battery instead), so this would no longer see the "needs feature" error.
    #[cfg(not(feature = "postgres"))]
    #[tokio::test]
    async fn factory_rejects_postgres_without_the_feature() {
        // Without the postgres feature, a postgres:// URI must fail with a clear,
        // actionable error rather than being silently treated as a SQLite path
        // named "postgres:" (which would create a junk file).
        for conn in [
            "postgres://vtop@pg:5432/vtop",
            "postgresql://vtop@pg:5432/vtop",
        ] {
            // `unwrap_err` would need `Box<dyn StateStore>: Debug`; match instead.
            let msg = match connect_state_store(conn).await {
                Ok(_) => panic!("expected {conn} to be rejected"),
                Err(e) => e.to_string(),
            };
            assert!(
                msg.contains("postgres") && msg.contains("feature"),
                "unexpected error for {conn}: {msg}"
            );
        }
    }

    /// A store that answers every required method through a SQLite store
    /// and leaves every provided one to the trait's default.
    struct Defaults(SqliteStateStore);

    #[async_trait]
    impl StateStore for Defaults {
        async fn save_batch_state(&self, rec: &BatchRecord) -> Result<(), VtopError> {
            self.0.save_batch_state(rec).await
        }
        async fn update_batch_state(
            &self,
            batch_id: &str,
            to: BatchState,
            patch: &BatchPatch,
        ) -> Result<(), VtopError> {
            self.0.update_batch_state(batch_id, to, patch).await
        }
        async fn get_batch(&self, batch_id: &str) -> Result<Option<BatchRecord>, VtopError> {
            self.0.get_batch(batch_id).await
        }
        async fn claim_incomplete_batches(
            &self,
            owner: &str,
            now: &str,
            lease_until: &str,
        ) -> Result<Vec<BatchRecord>, VtopError> {
            self.0
                .claim_incomplete_batches(owner, now, lease_until)
                .await
        }
        async fn renew_claim(&self, batch_id: &str, lease_until: &str) -> Result<bool, VtopError> {
            self.0.renew_claim(batch_id, lease_until).await
        }
        async fn max_committed_end_bytes(
            &self,
            source_type: SourceType,
        ) -> Result<Vec<(String, u64)>, VtopError> {
            self.0.max_committed_end_bytes(source_type).await
        }
        async fn committed_cursors(
            &self,
            source_type: SourceType,
        ) -> Result<Vec<CommittedCursor>, VtopError> {
            self.0.committed_cursors(source_type).await
        }
        async fn committed_kafka_offsets(&self) -> Result<Vec<CommittedKafkaOffset>, VtopError> {
            self.0.committed_kafka_offsets().await
        }
        async fn newest_created_at(
            &self,
        ) -> Result<Option<chrono::DateTime<chrono::Utc>>, VtopError> {
            self.0.newest_created_at().await
        }
        async fn committed_cursors_by_file(
            &self,
            source_type: SourceType,
        ) -> Result<Vec<CommittedCursor>, VtopError> {
            self.0.committed_cursors_by_file(source_type).await
        }
        async fn list_batches(&self) -> Result<Vec<BatchRecord>, VtopError> {
            self.0.list_batches().await
        }
        async fn list_incomplete_batches(&self) -> Result<Vec<BatchRecord>, VtopError> {
            self.0.list_incomplete_batches().await
        }
        async fn list_incomplete_batches_of(
            &self,
            source_type: SourceType,
        ) -> Result<Vec<BatchRecord>, VtopError> {
            self.0.list_incomplete_batches_of(source_type).await
        }
        async fn list_failed_batches(&self) -> Result<Vec<BatchRecord>, VtopError> {
            self.0.list_failed_batches().await
        }
        async fn mark_failed(&self, batch_id: &str, message: &str) -> Result<(), VtopError> {
            self.0.mark_failed(batch_id, message).await
        }
        async fn mark_verified(
            &self,
            batch_id: &str,
            class: VerificationClass,
        ) -> Result<(), VtopError> {
            self.0.mark_verified(batch_id, class).await
        }
        async fn mark_source_committed(&self, batch_id: &str) -> Result<(), VtopError> {
            self.0.mark_source_committed(batch_id).await
        }
        async fn prune_committed_history(
            &self,
            older_than: &str,
            limit: u32,
        ) -> Result<u64, VtopError> {
            self.0.prune_committed_history(older_than, limit).await
        }
        async fn prune_candidates(
            &self,
            older_than: &str,
            limit: u32,
        ) -> Result<Vec<BatchRecord>, VtopError> {
            self.0.prune_candidates(older_than, limit).await
        }
        async fn prune_listed(
            &self,
            older_than: &str,
            batch_ids: &[String],
        ) -> Result<u64, VtopError> {
            self.0.prune_listed(older_than, batch_ids).await
        }
    }

    /// The default `committed_batches_with_digest` (#986), the answer of any
    /// store without its own query, finds the same rows the SQL stores'
    /// query does: both SQL stores override it, so the battery run against
    /// them never reached the default's filter.
    #[tokio::test]
    async fn the_default_committed_batches_with_digest_filters_like_the_sql_stores() {
        let store = Defaults(SqliteStateStore::connect("sqlite::memory:").await.unwrap());
        crate::test_battery::committed_batches_with_digest_are_the_committed_rows_of_one_source(
            &store,
        )
        .await;
    }

    /// As above, for `committed_batches_of_path`.
    #[tokio::test]
    async fn the_default_committed_batches_of_path_answers_like_the_sql_stores() {
        let store = Defaults(SqliteStateStore::connect("sqlite::memory:").await.unwrap());
        crate::test_battery::committed_batches_of_a_path_are_read_a_page_at_a_time(&store).await;
    }

    /// As above, for `was_made_before`.
    #[tokio::test]
    async fn the_default_was_made_before_answers_like_the_sql_stores() {
        let store = Defaults(SqliteStateStore::connect("sqlite::memory:").await.unwrap());
        crate::test_battery::the_older_of_two_rows_is_told_by_the_ledger(&store).await;
    }

    /// As above, for `batch_ids_matching`.
    #[tokio::test]
    async fn the_default_batch_ids_matching_answers_like_the_sql_stores() {
        let store = Defaults(SqliteStateStore::connect("sqlite::memory:").await.unwrap());
        crate::test_battery::a_filter_gives_the_ids_of_the_rows_that_pass_it(&store).await;
    }

    /// As above, for the reads that do not hold the whole ledger.
    #[tokio::test]
    async fn the_default_reads_of_a_row_at_a_time_answer_like_the_sql_stores() {
        let store = Defaults(SqliteStateStore::connect("sqlite::memory:").await.unwrap());
        crate::test_battery::reads_a_row_or_a_page_at_a_time_give_the_whole_list(&store).await;
        crate::test_battery::committed_cursors_by_file_answer_each_file_that_lived_at_a_path(
            &store,
        )
        .await;
    }

    /// As above, for `newest_object_uris` and `batches_held_by_others`.
    #[tokio::test]
    async fn the_default_newest_uris_and_held_batches_answer_like_the_sql_stores() {
        let store = Defaults(SqliteStateStore::connect("sqlite::memory:").await.unwrap());
        crate::test_battery::the_newest_object_uris_are_the_committed_ones_of_a_bucket(&store)
            .await;
        crate::test_battery::claims_respect_live_leases_and_take_over_expired_ones(&store).await;
    }

    /// As above, for `committed_over`.
    #[tokio::test]
    async fn the_default_committed_over_answers_like_the_sql_stores() {
        let store = Defaults(SqliteStateStore::connect("sqlite::memory:").await.unwrap());
        crate::test_battery::committed_over_answers_the_newest_and_the_overlapping_rows_of_one_file(
            &store,
        )
        .await;
    }

    /// As above, for `files_of_a_path` and `newest_of_file`, one page after the
    /// other.
    #[tokio::test]
    async fn the_default_files_of_a_path_answer_like_the_sql_stores() {
        let store = Defaults(SqliteStateStore::connect("sqlite::memory:").await.unwrap());
        crate::test_battery::a_walk_through_a_path_holds_while_the_ledger_changes(&store).await;
    }

    /// As above, for `is_committed_from`.
    #[tokio::test]
    async fn the_default_is_committed_from_answers_like_the_sql_stores() {
        let store = Defaults(SqliteStateStore::connect("sqlite::memory:").await.unwrap());
        crate::test_battery::a_file_is_committed_from_where_its_first_row_begins(&store).await;
    }

    /// A store with no audit table refuses an audit read by name instead of
    /// answering an empty trail, which `vtopctl audit` would show as "no
    /// action was recorded".
    #[tokio::test]
    async fn the_default_list_audit_refuses_rather_than_answering_empty() {
        let store = Defaults(SqliteStateStore::connect("sqlite::memory:").await.unwrap());
        match store.list_audit(0, 10).await {
            Err(VtopError::State(message)) => assert!(
                message.contains("keeps no audit_events table"),
                "the refusal does not name the missing table: {message}"
            ),
            other => panic!("a store with no audit table answered {other:?}"),
        }
    }
}
