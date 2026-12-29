//! SQLite-backed [`StateStore`] using `sqlx`.
//!
//! The state store is the durable journal that makes the engine
//! crash-recoverable. Every state transition is persisted here, and the
//! transition itself is validated through [`vtop_core::state_machine`] so the
//! verification-before-commit rule cannot be violated even at the storage
//! layer.
//!
//! This is the SQLite implementation of the backend-agnostic [`StateStore`]
//! trait (Phase 1 of the HA plan). The Postgres implementation (Phase 3) lives
//! behind a Cargo feature and implements the same trait.

use crate::audit::{AuditInsert, AuditRow};
use crate::columns::{self, Columns, Holds};
use crate::models::{
    parse_content_fingerprint, BatchFilter, BatchPatch, BatchRecord, CommittedCursor,
    CommittedKafkaOffset, CommittedOver, FileRange, FileRangeColumns, HeldByAnother, Newest,
    PathPage, ReplacedContent, RowKey, VerificationClass,
};
use crate::store::{
    committed_over_of, page_of_a_path, to_the_second, BatchVisitor, CommittedLimits,
    CommittedPathVisitor, FileRangeVisitor, ReadError, ReplacedContentVisitor, StateStore,
    ABOVE_EVERY_ROW, ABOVE_EVERY_TIME, BELOW_EVERY_ROW, NEAREST_ROWS,
};
use async_trait::async_trait;
use futures::TryStreamExt;
use sqlx::sqlite::{SqliteConnectOptions, SqlitePoolOptions};
use sqlx::SqlitePool;
use std::str::FromStr;
use vtop_core::errors::VtopError;
use vtop_core::state_machine::{transition, BatchState};
use vtop_core::types::SourceType;

/// The highest schema version an ordinary open takes a SQLite ledger to by
/// itself, kept in the file's `PRAGMA user_version` (#664). 1 is the first:
/// the schema with `verification_class`. Files from before it read 0 and are
/// brought up to it on open, as every release since #664 has done; nothing
/// in it is a change an older release could misread. It stays 1: a version
/// above it is a [`OneWayStep`], which only `vtopctl migrate` takes.
///
/// The `sealed_at` column (#626) does not raise any version: a nullable
/// column that older releases never name is nothing they could misread
/// (v0.9.0 names its columns and never writes this one).
const SQLITE_OPEN_VERSION: i64 = 1;

/// A one-way step of the SQLite ledger: a schema change a release before it
/// could misread (a new ledger state or source type, a changed column), so
/// that release must refuse the file once it is taken. The compatibility
/// policy gates every one-way step behind an operator action, and for SQLite
/// that action is `vtopctl migrate` ([`SqliteStateStore::migrate`]): an
/// ordinary open of an existing ledger below the newest version refuses it
/// and changes nothing, naming the command. A new ledger, which no older
/// release has written, is created at the newest version.
///
/// A step raises `PRAGMA user_version` to its `version`; a release whose
/// newest version is lower then refuses the file, as every release since
/// #664 refuses a version above its own. Releases before #664 never read the
/// version, so the first step must also change what they read (a state or
/// source type they reject by name, say) or say in its release notes that
/// they are not refused.
#[derive(Debug, Clone, Copy)]
pub(crate) struct OneWayStep {
    /// The version the step takes the file to: the previous step's, or
    /// [`SQLITE_OPEN_VERSION`], plus one.
    pub(crate) version: i64,
    /// What the step changes, in the refusal and in the log line.
    pub(crate) what: &'static str,
    /// Its statements, run in the migration's transaction.
    pub(crate) sql: &'static str,
}

/// The one-way steps, oldest first. None has been taken yet: a change that
/// needs one adds it here (with its refusal test) instead of raising
/// [`SQLITE_OPEN_VERSION`].
const ONE_WAY_STEPS: &[OneWayStep] = &[];

/// The newest version `steps` reach.
const fn newest_version(steps: &[OneWayStep]) -> i64 {
    let mut newest = SQLITE_OPEN_VERSION;
    let mut i = 0;
    while i < steps.len() {
        if steps[i].version > newest {
            newest = steps[i].version;
        }
        i += 1;
    }
    newest
}

/// The newest SQLite schema version this release reads. A higher value means
/// a newer release has migrated the file for a change this release could
/// misread - the version is raised for nothing else - and this release
/// refuses the file rather than run on it. Releases before #664 never read
/// the version; this is the refusal path for the releases from here on.
/// A literal, so a bump edits it and the format registry
/// (`scripts/compat/formats.yaml`) together; the build fails unless it is the
/// newest version [`ONE_WAY_STEPS`] reach. `migrate` computes the newest from
/// the steps it is given, so the tests can drive the gate with a step of
/// their own.
const SQLITE_SCHEMA_VERSION: i64 = 1;
const _: () = assert!(
    SQLITE_SCHEMA_VERSION == newest_version(ONE_WAY_STEPS),
    "SQLITE_SCHEMA_VERSION must be the newest version ONE_WAY_STEPS reach"
);

/// What a prune runs next to give the freed pages back to the filesystem
/// (#726): after it deleted rows, and after a pass that deleted none while
/// the freelist still holds pages ([`SqliteStateStore::reclaim_after_prune`]).
/// A SQLite file never shrinks by itself: a DELETE puts its pages on the
/// file's freelist, where later writes reuse them, so a ledger stays at its
/// largest size for ever after a backlog is pruned.
///
/// `incremental_vacuum` moves at most 2,048 pages (8 MiB at the default
/// 4 KiB page) from the end of the file into free slots and truncates the
/// file by as many; a larger backlog is returned over several prunes, which
/// need not delete rows themselves (review of #972: the pages the last
/// deleting prune left past one step stayed in the file for good). It is
/// one write transaction, so the engine's writers wait for it (up to the
/// busy timeout) and a crash in it is recovered by the WAL like any other
/// write. It frees one page per row it returns: sqlx steps the statement to
/// the end, and a client that stopped after the first row would free one
/// page (`pruning_returns_freed_pages_to_the_file_of_a_new_ledger` is what
/// shows it drains). It does nothing on a file created without
/// `auto_vacuum = INCREMENTAL`, which is every ledger an earlier release
/// created ([`ledger_creation_opts`]).
///
/// In WAL mode the file is cut only when a checkpoint copies the vacuum's
/// pages back, so a PASSIVE checkpoint follows: it never waits for a reader
/// or a writer, it copies what it can and leaves the rest to the next one.
/// Not TRUNCATE: that waits for every reader and would stall the engine's
/// pool; `journal_size_limit` ([`WAL_SIZE_LIMIT_BYTES`]) shrinks the WAL
/// instead.
const RETURN_FREED_PAGES: [&str; 2] = [
    "PRAGMA incremental_vacuum(2048)",
    "PRAGMA wal_checkpoint(PASSIVE)",
];

/// `PRAGMA journal_size_limit`, per connection (#726): when a checkpoint has
/// copied the whole WAL back and the next write starts it again, SQLite cuts
/// the `-wal` file to this size instead of keeping it at its largest burst.
/// 8 MiB, twice the WAL's usual auto-checkpoint size of 1,000 pages. Not
/// stored in the file: it changes nothing an older release reads.
const WAL_SIZE_LIMIT_BYTES: &str = "8388608";

/// Whether a migration may take the one-way steps ([`OneWayStep`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Opening {
    /// An ordinary open: only what [`SQLITE_OPEN_VERSION`] covers.
    Open,
    /// `vtopctl migrate`: every step up to [`SQLITE_SCHEMA_VERSION`].
    Migrate,
}

/// How many times a write that lost a race to another writer is re-validated
/// and retried before giving up.
const MAX_CONFLICT_RETRIES: u32 = 5;

const SCHEMA: &str = r#"
CREATE TABLE IF NOT EXISTS batches (
    batch_id TEXT PRIMARY KEY,
    tenant TEXT NOT NULL,
    source_type TEXT NOT NULL,
    source_name TEXT NOT NULL,
    format TEXT NOT NULL,
    state TEXT NOT NULL,
    progress_start_json TEXT NOT NULL,
    progress_end_json TEXT NOT NULL,
    object_uri TEXT,
    manifest_uri TEXT,
    object_sha256 TEXT,
    manifest_sha256 TEXT,
    manifest_version_id TEXT,
    object_size_bytes INTEGER,
    record_count INTEGER,
    error_message TEXT,
    owner TEXT,
    lease_expires_at TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    claim_gen INTEGER NOT NULL DEFAULT 0,
    verification_class TEXT,
    sealed_at TEXT
);
CREATE INDEX IF NOT EXISTS idx_batches_state ON batches(state);
CREATE INDEX IF NOT EXISTS idx_batches_source ON batches(source_type, source_name);
-- Bounds the successor probe in prune_committed_history: each candidate row
-- finds a newer committed row for its path by a range seek on created_at.
-- Supersedes idx_batches_commit_cursor, which ordered by end_byte (#564).
-- The old index is KEPT for a runtime rolled back past #564, whose prune
-- query seeks through it (review), and for is_committed_from and
-- committed_over, which need the ends of a path in their order.
CREATE INDEX IF NOT EXISTS idx_batches_commit_cursor ON batches(
    state,
    source_type,
    COALESCE(json_extract(progress_end_json, '$.path'), source_name),
    COALESCE(CAST(json_extract(progress_end_json, '$.end_byte') AS INTEGER), -1)
);
CREATE INDEX IF NOT EXISTS idx_batches_commit_newest ON batches(
    state,
    source_type,
    COALESCE(json_extract(progress_end_json, '$.path'), source_name),
    created_at,
    batch_id
);
-- Bounds the Kafka branches of the prune predicate: a Kafka row of a known
-- topic id is deletable once a row of its (topic, partition, consumer group,
-- topic id) ends HIGHER, and that probe seeks to the rows above this one's end
-- offset, and a row of no id seeks the group's rows of no id. Partial, so a file
-- or spool ledger pays nothing for it. The expressions must stay textually
-- identical to the ones in prune_predicate_sql.
CREATE INDEX IF NOT EXISTS idx_batches_kafka_max_end ON batches(
    state,
    json_extract(progress_end_json, '$.topic'),
    json_extract(progress_end_json, '$.partition'),
    json_extract(progress_end_json, '$.consumer_group'),
    json_extract(progress_end_json, '$.topic_id'),
    CAST(json_extract(progress_end_json, '$.end_offset') AS INTEGER),
    created_at,
    batch_id
) WHERE source_type = 'kafka';
-- Bounds the lookup of an incarnation's newest row (the unresolved test in
-- the prune predicate) and the probe for a newer row of no topic id (a NULL
-- id is one more incarnation here): the
-- unit's identity and the topic id, then (created_at, batch_id), so the
-- newest row is the last entry of one index range. Without the topic id
-- ahead of the creation time, an old incarnation's lookup walks the newer
-- incarnation's rows. The expressions must stay textually identical to the
-- ones in prune_predicate_sql.
CREATE INDEX IF NOT EXISTS idx_batches_kafka_id_newest ON batches(
    state,
    json_extract(progress_end_json, '$.topic'),
    json_extract(progress_end_json, '$.partition'),
    json_extract(progress_end_json, '$.consumer_group'),
    json_extract(progress_end_json, '$.topic_id'),
    created_at,
    batch_id
) WHERE source_type = 'kafka';
-- The audit trail (#694): one row per audit record, append only, chained
-- (see crate::audit). A new table: an older release opening this file never
-- reads it, so the schema version is unchanged. AUTOINCREMENT, so a deleted
-- row's seq is never reused.
CREATE TABLE IF NOT EXISTS audit_events (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    audit_id TEXT NOT NULL UNIQUE,
    time TEXT NOT NULL,
    action TEXT NOT NULL,
    outcome TEXT NOT NULL,
    actor TEXT,
    target TEXT,
    audit_version INTEGER NOT NULL,
    record TEXT NOT NULL,
    prev_hash TEXT,
    hash TEXT NOT NULL,
    chain TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_audit_events_time ON audit_events(time);
"#;

/// Prune predicate shared between the store method and the plan-shape test.
/// A row is deletable only when a BETTER committed row exists for its unit, so
/// that the row the restart reads from always survives. Exactly one row per
/// unit has no better row, and what "better" means depends on the source:
///
/// - A file or spool row: a NEWER row - ordered by (created_at, batch_id), the
///   order `committed_cursors` reads - for the same source path (source_name
///   when the marker has no path). Ordering by end_byte, as this once did,
///   kept the highest offset instead, and after a rotation or a copytruncate
///   that is the old content's row: pruning deleted the restart cursor
///   (review of #564).
/// - A Kafka row of a known topic id: a row of its (topic, partition,
///   consumer group, topic id) that ENDS HIGHER, ties broken by (created_at,
///   batch_id) - the row `committed_kafka_offsets` resumes from for that
///   incarnation of the topic. The newest-created row is not it: recovery can
///   commit a window created earlier above one created later, when a damaged
///   range is re-read as a new row while the window above it waits (#614),
///   and pruning by creation order deleted the row the restart resumes from.
///   Each incarnation keeps its own highest row: the offsets of a topic that
///   was deleted and created again start from zero, so one incarnation's end
///   says nothing about another's.
/// - A Kafka row with no topic id (written before the id was recorded): a
///   NEWER row of its (topic, partition, consumer group) that has no id
///   either - the order, and the rule, the ledger resumed by before. A row
///   of no id is never ranked against a row of a known one.
///
///   A row whose end offset or identity is missing compares as NULL and has
///   no better row, so it is kept.
///
///   A row of a known id is also kept while the id is UNRESOLVED: its
///   highest end is above its newest row's end (a window committed above a
///   later one, or a log truncated by an unclean leader election, whose
///   replacement rows overlap earlier ones). `committed_kafka_offsets` reads
///   the overlap between rows to tell the two apart, and so needs the rows
///   that overlap kept until the newest row has caught up with the highest.
///
///   Together these keep the unit's newest-created row, which the adapter
///   falls back to when it cannot learn the topic's id: if its id is
///   unresolved every row of it stays, and if it is resolved the newest row
///   ends at the id's highest end and is the row kept for the id (a row of no
///   id: the newest of those).
///
/// A Kafka row of a known id is "better" than another when its end is higher,
/// or equal and it is newer: two probes joined by OR, not one row-value
/// comparison on (end, created_at, batch_id), because SQLite does not serve a
/// row value over expression-index columns as a range, so the single probe
/// scanned the rows of the id below the candidate's end for every candidate
/// (quadratic in a large prune). Each probe is an equality or a range seek.
///
/// "Newer" is a row-value comparison on `(created_at, batch_id)`: the same
/// order as `created_at >, or equal and batch_id >`, written so the planner
/// can serve it as a range on the index's last two columns. With the OR form,
/// adding the partition and group comparisons tipped SQLite onto
/// `idx_batches_commit_cursor`, which seeks on the path only, and the plan
/// test below caught it. Neither the partition nor the group exists on a file
/// or spool marker, and `IS` compares the two NULLs as equal, so those rows
/// are grouped by path alone. The comparisons filter the rows the index range
/// seek finds; they do not replace it.
///
/// The probe expressions must stay textually identical to the
/// `idx_batches_commit_newest`, `idx_batches_kafka_max_end` and
/// `idx_batches_kafka_id_newest` expressions
/// above: SQLite matches expression indexes structurally, and without the
/// index every candidate row rescans the entire committed set (quadratic on
/// the engine's idle-cycle pass). The Kafka literal is `'kafka'`, not a
/// parameter, because a partial index is used only when the query's own text
/// implies its WHERE clause.
///
/// The lookup of an incarnation's newest row names its index (`INDEXED BY`),
/// so no plan can walk a newer incarnation's rows for an old one's lookup
/// (quadratic in the history). Every connection creates the index, so it
/// exists.
///
/// "Newer" is newer in BOTH orders the file keeps, the one of `created_at`
/// and the one the rows were written in (`rowid`), and a row of a known topic
/// id needs such a row too (#714). An engine stamped by a clock that was set
/// back wrote rows below older ones, and the row the restart must read is then
/// the newest in one order only: neither order's newest row is ever deleted,
/// so the readers still see that the two disagree. Where they agree, as they
/// do for every row of an engine that stamps no row below another, this
/// deletes what it always did. The `+` keeps the probe on its index.
///
/// A committed file or spool row stays while an older row of the same file
/// that overlaps it is still to be read again: it is what shows the next start
/// that the range was archived since. The same inode, so that one such row does
/// not keep the history of every file that lived at the path. It goes once that
/// row is retired.
///
/// A SUPERSEDED row (?4, #567) is deletable on age alone: it is never the
/// row a restart cursor is read from, so nothing has to survive it.
macro_rules! prune_predicate_sql {
    () => {
        "b.updated_at < ?2 AND (b.state = ?4 OR (b.state = ?1 \
              AND CASE \
              WHEN b.source_type = 'kafka' \
               AND json_extract(b.progress_end_json, '$.topic_id') IS NOT NULL THEN (EXISTS ( \
                SELECT 1 FROM batches n \
                WHERE n.state = ?1 \
                  AND n.source_type = 'kafka' \
                  AND json_extract(n.progress_end_json, '$.topic') \
                      = json_extract(b.progress_end_json, '$.topic') \
                  AND json_extract(n.progress_end_json, '$.partition') \
                      = json_extract(b.progress_end_json, '$.partition') \
                  AND json_extract(n.progress_end_json, '$.consumer_group') \
                      = json_extract(b.progress_end_json, '$.consumer_group') \
                  AND json_extract(n.progress_end_json, '$.topic_id') \
                      = json_extract(b.progress_end_json, '$.topic_id') \
                  AND CAST(json_extract(n.progress_end_json, '$.end_offset') AS INTEGER) \
                    > CAST(json_extract(b.progress_end_json, '$.end_offset') AS INTEGER) \
              ) OR EXISTS ( \
                SELECT 1 FROM batches n \
                WHERE n.state = ?1 \
                  AND n.source_type = 'kafka' \
                  AND json_extract(n.progress_end_json, '$.topic') \
                      = json_extract(b.progress_end_json, '$.topic') \
                  AND json_extract(n.progress_end_json, '$.partition') \
                      = json_extract(b.progress_end_json, '$.partition') \
                  AND json_extract(n.progress_end_json, '$.consumer_group') \
                      = json_extract(b.progress_end_json, '$.consumer_group') \
                  AND json_extract(n.progress_end_json, '$.topic_id') \
                      = json_extract(b.progress_end_json, '$.topic_id') \
                  AND CAST(json_extract(n.progress_end_json, '$.end_offset') AS INTEGER) \
                    = CAST(json_extract(b.progress_end_json, '$.end_offset') AS INTEGER) \
                  AND (n.created_at, n.batch_id) > (b.created_at, b.batch_id) \
              )) \
              AND (SELECT MAX(CAST(json_extract(m.progress_end_json, '$.end_offset') AS INTEGER)) \
                   FROM batches m \
                   WHERE m.state = ?1 \
                     AND m.source_type = 'kafka' \
                     AND json_extract(m.progress_end_json, '$.topic') \
                       = json_extract(b.progress_end_json, '$.topic') \
                     AND json_extract(m.progress_end_json, '$.partition') \
                       = json_extract(b.progress_end_json, '$.partition') \
                     AND json_extract(m.progress_end_json, '$.consumer_group') \
                       = json_extract(b.progress_end_json, '$.consumer_group') \
                     AND json_extract(m.progress_end_json, '$.topic_id') \
                       = json_extract(b.progress_end_json, '$.topic_id') \
                  ) \
                <= (SELECT CAST(json_extract(w.progress_end_json, '$.end_offset') AS INTEGER) \
                    FROM batches w INDEXED BY idx_batches_kafka_id_newest \
                    WHERE w.state = ?1 \
                      AND w.source_type = 'kafka' \
                      AND json_extract(w.progress_end_json, '$.topic') \
                        = json_extract(b.progress_end_json, '$.topic') \
                      AND json_extract(w.progress_end_json, '$.partition') \
                        = json_extract(b.progress_end_json, '$.partition') \
                      AND json_extract(w.progress_end_json, '$.consumer_group') \
                        = json_extract(b.progress_end_json, '$.consumer_group') \
                      AND json_extract(w.progress_end_json, '$.topic_id') \
                        = json_extract(b.progress_end_json, '$.topic_id') \
                    ORDER BY w.created_at DESC, w.batch_id DESC LIMIT 1) \
              AND EXISTS ( \
                SELECT 1 FROM batches n INDEXED BY idx_batches_kafka_id_newest \
                WHERE n.state = ?1 \
                  AND n.source_type = 'kafka' \
                  AND json_extract(n.progress_end_json, '$.topic') \
                      = json_extract(b.progress_end_json, '$.topic') \
                  AND json_extract(n.progress_end_json, '$.partition') \
                      = json_extract(b.progress_end_json, '$.partition') \
                  AND json_extract(n.progress_end_json, '$.consumer_group') \
                      = json_extract(b.progress_end_json, '$.consumer_group') \
                  AND json_extract(n.progress_end_json, '$.topic_id') \
                      = json_extract(b.progress_end_json, '$.topic_id') \
                  AND (n.created_at, n.batch_id) > (b.created_at, b.batch_id) \
                  AND +n.rowid > b.rowid \
              ) \
              WHEN b.source_type = 'kafka' THEN EXISTS ( \
                SELECT 1 FROM batches n \
                WHERE n.state = ?1 \
                  AND n.source_type = 'kafka' \
                  AND json_extract(n.progress_end_json, '$.topic') \
                      = json_extract(b.progress_end_json, '$.topic') \
                  AND json_extract(n.progress_end_json, '$.partition') \
                      = json_extract(b.progress_end_json, '$.partition') \
                  AND json_extract(n.progress_end_json, '$.consumer_group') \
                      = json_extract(b.progress_end_json, '$.consumer_group') \
                  AND json_extract(n.progress_end_json, '$.topic_id') IS NULL \
                  AND (n.created_at, n.batch_id) > (b.created_at, b.batch_id) \
                  AND +n.rowid > b.rowid \
              ) \
              ELSE EXISTS ( \
                SELECT 1 FROM batches n \
                WHERE n.state = ?1 \
                  AND n.source_type = b.source_type \
                  AND COALESCE(json_extract(n.progress_end_json, '$.path'), n.source_name) \
                      = COALESCE(json_extract(b.progress_end_json, '$.path'), b.source_name) \
                  AND json_extract(n.progress_end_json, '$.partition') \
                      IS json_extract(b.progress_end_json, '$.partition') \
                  AND json_extract(n.progress_end_json, '$.consumer_group') \
                      IS json_extract(b.progress_end_json, '$.consumer_group') \
                  AND (n.created_at, n.batch_id) > (b.created_at, b.batch_id) \
                  AND +n.rowid > b.rowid \
              ) AND NOT EXISTS ( \
                SELECT 1 FROM batches f \
                WHERE f.state IN ('failed', 'replay_required') \
                  AND f.source_type = b.source_type \
                  AND COALESCE(json_extract(f.progress_end_json, '$.path'), f.source_name) \
                      = COALESCE(json_extract(b.progress_end_json, '$.path'), b.source_name) \
                  AND (f.created_at, f.batch_id) < (b.created_at, b.batch_id) \
                  AND json_extract(f.progress_end_json, '$.inode') \
                      IS json_extract(b.progress_end_json, '$.inode') \
                  AND CAST(json_extract(f.progress_start_json, '$.start_byte') AS INTEGER) \
                    < CAST(json_extract(b.progress_end_json, '$.end_byte') AS INTEGER) \
                  AND CAST(json_extract(f.progress_end_json, '$.end_byte') AS INTEGER) \
                    > CAST(json_extract(b.progress_start_json, '$.start_byte') AS INTEGER) \
              ) END))"
    };
}

macro_rules! prune_committed_sql {
    () => {
        concat!(
            "DELETE FROM batches WHERE batch_id IN ( \
                SELECT b.batch_id FROM batches b WHERE ",
            prune_predicate_sql!(),
            " LIMIT ?3 )"
        )
    };
}

/// The rows the prune would delete next, read and not deleted (#560): the
/// caller records them durably before [`prune_listed_sql`] deletes them.
macro_rules! prune_candidates_sql {
    () => {
        concat!(
            "SELECT ",
            batch_columns!(),
            " FROM batches WHERE batch_id IN ( \
                SELECT b.batch_id FROM batches b WHERE ",
            prune_predicate_sql!(),
            " LIMIT ?3 ) ORDER BY created_at, batch_id"
        )
    };
}

/// Delete exactly the listed rows (a JSON array in ?3), each only if it still
/// meets the prune predicate: a row that gained a reason to stay since it was
/// listed (it became the newest of its path) stays.
macro_rules! prune_listed_sql {
    () => {
        concat!(
            "DELETE FROM batches WHERE batch_id IN ( \
                SELECT b.batch_id FROM batches b \
                WHERE b.batch_id IN (SELECT value FROM json_each(?3)) AND ",
            prune_predicate_sql!(),
            " )"
        )
    };
}

/// Handle to the persistent SQLite state store.
#[derive(Clone)]
pub struct SqliteStateStore {
    pool: SqlitePool,
    /// The writes a power loss must not roll back go through here (#626): one
    /// connection at `synchronous=FULL`. See [`SqliteStateStore::writer_for`].
    durable: SqlitePool,
    /// The claim generations this process holds (#557).
    fence: crate::fence::ClaimFence,
}

fn map_sqlx(e: sqlx::Error) -> VtopError {
    VtopError::State(e.to_string())
}

/// A `(path, inode, end_byte, file_size, content, tail, mtime, ctime, born, prefix)` row of
/// a cursor query. The inode is read as the JSON token and parsed here: `json_extract`
/// turns a u64 above i64::MAX into a lossy REAL, and an unparseable value must
/// read as "unknown", not as a wrong identity. So must a malformed stored
/// fingerprint (#620).
///
/// A row without a path or an end is an error: its file would be read from the
/// start, as one that was never archived.
fn committed_cursor_of(r: &sqlx::sqlite::SqliteRow) -> Result<CommittedCursor, VtopError> {
    let r = Columns::of_batch(r)?;
    let inode: Option<String> = r.get("inode")?;
    let end: i64 = r.get("end_byte")?;
    let size: Option<i64> = r.get("file_size")?;
    let content: Option<String> = r.get("content")?;
    let mtime: Option<String> = r.get("mtime")?;
    let tail: Option<String> = r.get("tail")?;
    let ctime: Option<String> = r.get("ctime")?;
    let born: Option<String> = r.get("born")?;
    let prefix: Option<String> = r.get("prefix")?;
    let records: Option<i64> = r.get("records")?;
    let read_from: Option<i64> = r.get("read_from")?;
    let beside_failed: Option<i64> = r.get("beside_failed")?;
    let resume: Option<String> = r.get("resume")?;
    let cursor = CommittedCursor {
        path: r.get("path")?,
        inode: inode.and_then(|i| i.parse().ok()),
        end_byte: end.max(0) as u64,
        observed_size: size.map(|s| s.max(0) as u64),
        content_fingerprint: content.as_deref().and_then(parse_content_fingerprint),
        observed_mtime: mtime.filter(|m| !m.is_empty()),
        tail_fingerprint: tail.as_deref().and_then(parse_content_fingerprint),
        observed_ctime: ctime.filter(|c| vtop_core::types::plausible_timestamp(c)),
        observed_born: born.filter(|at| vtop_core::types::plausible_timestamp(at)),
        prefix_digest: prefix
            .as_deref()
            .and_then(crate::models::parse_prefix_digest),
        batch_records: records.and_then(|n| n.try_into().ok()),
        read_from: read_from.and_then(|at| at.try_into().ok()),
        beside_failed: beside_failed == Some(1),
        passed_over: None,
    };
    Ok(cursor.resumed(resume.as_deref()))
}

/// One cursor per path, or per file where the query tells files apart
/// (`by_file`), each path's together, the one a restart resumes from first.
/// From the rows a cursor query answered, by path and newest `created_at`
/// first: of each path or file its newest row by `(created_at, batch_id)`, and
/// the one written last (`rowid`) where that is another.
///
/// The two are one row unless an engine stamped its rows with a clock that was
/// set back (#714): the row written last is then the true cursor, and by
/// `created_at` it is not the newest ([`cursor_of_two`]). The path's next
/// commit is the newest in both orders and ends the disagreement.
fn cursors_of(
    rows: &[sqlx::sqlite::SqliteRow],
    by_file: bool,
) -> Result<Vec<CommittedCursor>, VtopError> {
    use std::collections::hash_map::Entry;
    struct Newest {
        path: String,
        cursor: Option<CommittedCursor>,
        written: i64,
    }
    let mut found: Vec<Newest> = Vec::new();
    // A path's rows are together, but not a file's.
    let mut at = std::collections::HashMap::new();
    for row in rows {
        let cursor = committed_cursor_of(row)?;
        let (path, row) = (cursor.path.clone(), Columns::of_batch(row)?);
        let inode: Option<String> = if by_file { row.get("inode")? } else { None };
        let written = row.get("written")?;
        match at.entry((path.clone(), inode)) {
            Entry::Vacant(first) => {
                first.insert(found.len());
                found.push(Newest {
                    path,
                    cursor: Some(cursor),
                    written,
                });
            }
            Entry::Occupied(first) => {
                let newest = &mut found[*first.get()];
                newest.cursor = newest
                    .cursor
                    .take()
                    .map(|newest| cursor_of_two(newest, cursor));
                newest.written = written;
            }
        }
    }
    let mut cursors = Vec::new();
    for files in found.chunk_by_mut(|a, b| a.path == b.path) {
        // The file of the row written last is the path's newest, also where
        // `created_at` names another file's row.
        let last = (0..files.len()).max_by_key(|i| files[*i].written);
        if let Some(last) = last.filter(|last| *last > 0) {
            let by_time = files[0].cursor.as_ref().map(|c| c.end_byte);
            files[..=last].rotate_right(1);
            if let Some(cursor) = &mut files[0].cursor {
                cursor.passed_over = by_time;
            }
        }
        cursors.extend(files.iter_mut().filter_map(|f| f.cursor.take()));
    }
    Ok(cursors)
}

/// The cursor from the two rows that are each the newest in one order.
///
/// Rows of one content (the same inode and first page): the LOWER end. SQLite
/// does not promise that a rebuilt file keeps its rowids, so neither order is
/// trusted alone; the true end is one of the two, and what is read again from
/// the lower one is archived twice, never skipped.
///
/// Rows of two contents: the row written last, whatever it ends at. The other
/// one's end belongs to content that is gone, and where the file now at the
/// path looks like it (its inode number used again, the same first page) that
/// end, higher or lower, would skip what was never read. A file that is not
/// the one of the row written last is read from its start.
fn cursor_of_two(by_time: CommittedCursor, by_writing: CommittedCursor) -> CommittedCursor {
    let one_content = by_time.inode == by_writing.inode
        && by_time.content_fingerprint == by_writing.content_fingerprint;
    let (cursor, other) = if one_content && by_time.end_byte < by_writing.end_byte {
        (by_time, by_writing)
    } else {
        (by_writing, by_time)
    };
    CommittedCursor {
        passed_over: Some(other.end_byte),
        ..cursor
    }
}

/// Where one (topic, partition, consumer group, topic id) resumes, from what
/// the ledger's two orders of its rows say (#714; as [`cursors_of`]).
struct KafkaEnds {
    /// The id is known and its log was never cut short: the highest end is
    /// the answer, whatever the order of its rows.
    ordered: bool,
    highest: i64,
    /// The end of the newest row by `(created_at, batch_id)`, and of the one
    /// written last.
    by_time: i64,
    by_writing: i64,
}

impl KafkaEnds {
    /// The last archived offset, and the higher one passed over for it.
    fn resume(&self) -> (i64, Option<i64>) {
        if self.ordered {
            return (self.highest, None);
        }
        let end = self.by_time.min(self.by_writing);
        let other = self.by_time.max(self.by_writing);
        (end, (other > end).then_some(other))
    }
}

/// The condition for a field of a position that is not what it [`Holds`]. A JSON
/// function of a value that is not JSON ends the whole query, so
/// [`SqliteStateStore::positions_of`] asks for that first.
fn is_not(column: &str, field: &str, holds: Holds) -> String {
    let (json, is) = (
        format!("json_extract({column}, '$.{field}')"),
        format!("json_type({column}, '$.{field}')"),
    );
    match holds {
        Holds::Text => format!("{is} IS NOT 'text'"),
        // One too large for a whole number of SQL would read as the largest.
        Holds::Number => {
            format!("{is} IS NOT 'integer' OR typeof({json}) <> 'integer' OR {json} < 0")
        }
        Holds::MaybeText => format!("COALESCE({is}, 'null') NOT IN ('null', 'text')"),
        Holds::MaybeNumber => {
            format!("COALESCE({is}, 'null') NOT IN ('null', 'integer') OR {json} < 0")
        }
    }
}

impl SqliteStateStore {
    /// One snapshot of the ledger to read the positions of `source_type` from, or
    /// an error for a row whose position is not what every release writes. The
    /// queries below read such a value as 0 or as absent, so each asks here
    /// first. In every state: a range is compared with those that failed, too.
    /// The snapshot ends when it is dropped, and holds up no writer (WAL).
    async fn positions_of(
        &self,
        source_type: &SourceType,
    ) -> Result<sqlx::Transaction<'static, sqlx::Sqlite>, VtopError> {
        // The time decides which row of a file is its newest.
        let unknown = columns::of_no_known_source();
        let day = "[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]";
        let time = "[0-9][0-9]:[0-9][0-9]:[0-9][0-9]";
        let mut cases = format!(
            " WHEN {unknown} THEN 'source_type' \
              WHEN typeof(created_at) <> 'text' OR created_at NOT GLOB '{day}T{time}*' \
              THEN 'created_at'"
        );
        for column in ["progress_start_json", "progress_end_json"] {
            cases += &format!(
                " WHEN typeof({column}) <> 'text' OR NOT json_valid({column}) THEN '{column}'"
            );
        }
        for (column, field, holds) in columns::position_fields(source_type) {
            let not = is_not(column, field, *holds);
            cases += &format!(" WHEN {not} THEN '{column}.{field}'");
        }
        let sql = format!(
            "SELECT batch_id, field FROM (SELECT batch_id, CASE{cases} END AS field \
             FROM batches WHERE source_type = ? OR {unknown}) WHERE field IS NOT NULL LIMIT 1"
        );
        let mut read = self.pool.begin().await.map_err(map_sqlx)?;
        let row = sqlx::query(sqlx::AssertSqlSafe(sql))
            .bind(source_type.as_str())
            .fetch_optional(&mut *read)
            .await
            .map_err(map_sqlx)?;
        let Some(row) = row else {
            return Ok(read);
        };
        let row = Columns::of_batch(&row)?;
        Err(columns::unreadable_position(
            row.id(),
            &row.get::<String>("field")?,
        ))
    }

    /// Open (creating if needed) a state store from a connection string such as
    /// `sqlite:///data/vtop-state.db` or `sqlite::memory:`.
    pub async fn connect(conn_str: &str) -> Result<Self, VtopError> {
        Self::connect_with_steps(conn_str, ONE_WAY_STEPS).await
    }

    /// Migrate a ledger file, taking every one-way step this release knows
    /// ([`OneWayStep`]), as `vtopctl migrate` does. An ordinary open
    /// ([`Self::connect`]) applies only what older releases cannot misread,
    /// and refuses a file a step has not been taken on.
    pub async fn migrate(conn_str: &str) -> Result<(), VtopError> {
        Self::migrate_with_steps(conn_str, ONE_WAY_STEPS).await
    }

    async fn migrate_with_steps(conn_str: &str, steps: &[OneWayStep]) -> Result<(), VtopError> {
        if is_in_memory(conn_str) {
            // A new database, created at the newest version by the open.
            Self::connect_with_steps(conn_str, steps).await?;
            return Ok(());
        }
        let opts = parse_sqlite_opts(conn_str)?;
        let file = vtop_core::config::sqlite_ledger_file(conn_str);
        if let Some(file) = &file {
            create_owner_only(file);
        }
        let mut conn = sqlx::ConnectOptions::connect(&ledger_creation_opts(&opts, file.as_deref()))
            .await
            .map_err(map_sqlx)?;
        migrate(&mut conn, Opening::Migrate, steps).await?;
        sqlx::Connection::close(conn).await.map_err(map_sqlx)
    }

    async fn connect_with_steps(conn_str: &str, steps: &[OneWayStep]) -> Result<Self, VtopError> {
        let opts = parse_sqlite_opts(conn_str)?;
        let in_memory = is_in_memory(conn_str);
        let file = vtop_core::config::sqlite_ledger_file(conn_str);
        if let Some(file) = &file {
            create_owner_only(file);
        }
        // A file is migrated on a connection of its own, closed before the
        // pools that serve requests open (#664). Migrating through the pool,
        // a statement at a time, could leave a pool connection that opened
        // before an `ALTER TABLE ... ADD COLUMN` ran, holding statements
        // prepared against the old column list; with `SELECT *` the first
        // recovery claim on an upgraded file returned no rows (see
        // `batch_columns!` for why reads now name their columns, which also
        // covers a column another process adds). An in-memory database is
        // new, so its `ALTER`s add nothing, and it lives only as long as its
        // pool. This connection is also the one that creates a new file, so
        // it alone sets the file's vacuum mode (`ledger_creation_opts`).
        if !in_memory {
            let mut conn =
                sqlx::ConnectOptions::connect(&ledger_creation_opts(&opts, file.as_deref()))
                    .await
                    .map_err(map_sqlx)?;
            migrate(&mut conn, Opening::Open, steps).await?;
            sqlx::Connection::close(conn).await.map_err(map_sqlx)?;
        }
        // The file is there now, so a pool never creates one. It replaces its
        // connections as they age, for as long as the process runs: with the
        // ledger moved away, a new one would leave an empty file in its place,
        // under the process umask, and fail on the missing tables.
        let opts = if in_memory {
            opts
        } else {
            opts.create_if_missing(false)
                .filename(vtop_core::config::sqlite_name_without_create(conn_str))
        };
        let pool = SqlitePoolOptions::new()
            .max_connections(5)
            .connect_with(opts.clone())
            .await
            .map_err(map_sqlx)?;
        // An in-memory database has nothing to sync.
        let durable = if in_memory {
            pool.clone()
        } else {
            SqlitePoolOptions::new()
                .max_connections(1)
                .connect_with(opts.synchronous(sqlx::sqlite::SqliteSynchronous::Full))
                .await
                .map_err(map_sqlx)?
        };
        if in_memory {
            let mut conn = pool.acquire().await.map_err(map_sqlx)?;
            migrate(&mut conn, Opening::Open, steps).await?;
        }
        Ok(Self {
            pool,
            durable,
            fence: Default::default(),
        })
    }

    /// Execute raw SQL against the file. TEST-ONLY, as
    /// `PgStateStore::execute_raw`: a test stands for someone who can write
    /// the file (to tamper with the audit table, #694, or make it fail).
    #[cfg(any(test, feature = "test-support"))]
    pub async fn execute_raw(&self, sql: &'static str) -> Result<(), VtopError> {
        sqlx::raw_sql(sql)
            .execute(&self.durable)
            .await
            .map_err(map_sqlx)?;
        Ok(())
    }

    /// After a prune pass: give freed pages back when it deleted rows, or
    /// when it deleted none but the file still holds pages an earlier prune
    /// left (a backlog larger than one step, or a reclaim that failed).
    /// Before review of #972 only a pass that deleted rows reclaimed, so
    /// what the last such pass left stayed until more rows became prunable,
    /// which on an idle ledger is never. A pass that deletes nothing on a
    /// file with an empty freelist (the usual idle pass) only reads two
    /// pragmas: it takes no write transaction for the engine's writers to
    /// wait on. Returns whether it ran the reclaim: a pass that deleted rows
    /// always does, and a NONE-mode file or an empty freelist look the same
    /// from outside either way, so the tests read the decision here.
    async fn reclaim_after_prune(&self, deleted: u64) -> bool {
        let reclaim = deleted > 0 || self.holds_returnable_pages().await;
        if reclaim {
            self.return_freed_pages().await;
        }
        reclaim
    }

    /// Whether the file is in `auto_vacuum = INCREMENTAL` mode (2) with
    /// pages on its freelist. A file in `NONE` mode (every ledger an earlier
    /// release created) keeps its free pages whatever runs, so an idle pass
    /// does not vacuum it in vain. When either read fails, say yes: the
    /// reclaim then logs its own failure.
    async fn holds_returnable_pages(&self) -> bool {
        let mode = sqlx::query_scalar::<_, i64>("PRAGMA auto_vacuum")
            .fetch_one(&self.pool)
            .await;
        let free = sqlx::query_scalar::<_, i64>("PRAGMA freelist_count")
            .fetch_one(&self.pool)
            .await;
        match (mode, free) {
            (Ok(mode), Ok(free)) => mode == 2 && free > 0,
            _ => true,
        }
    }

    /// Give the pages a prune freed back to the filesystem
    /// ([`RETURN_FREED_PAGES`], #726). Best effort: the rows are deleted, and
    /// recorded in a digest, before this runs, so a failure here (or a crash
    /// in it) loses nothing; the pages stay on the freelist for reuse and the
    /// next prune returns them, whether or not it deletes rows. It is logged,
    /// and the prune still succeeds.
    async fn return_freed_pages(&self) {
        for sql in RETURN_FREED_PAGES {
            if let Err(e) = sqlx::raw_sql(sql).execute(&self.pool).await {
                tracing::warn!(
                    backend = "SQLite",
                    "state store: could not return freed ledger pages to the filesystem after a \
                     prune ({sql}): {e}. The pruned rows are deleted and the prune succeeded; the \
                     ledger file keeps its size, its free pages are reused by later writes, and \
                     the next prune tries again"
                );
                return;
            }
        }
    }

    async fn get_state(&self, batch_id: &str) -> Result<BatchState, VtopError> {
        let row = sqlx::query("SELECT state FROM batches WHERE batch_id = ?")
            .bind(batch_id)
            .fetch_optional(&self.pool)
            .await
            .map_err(map_sqlx)?
            .ok_or_else(|| VtopError::NotFound(format!("batch {batch_id}")))?;
        let of = Columns::new(&row, columns::BATCHES, batch_id);
        let state: String = of.get("state")?;
        BatchState::from_str(&state).map_err(|e| of.unreadable("state", &e.to_string()))
    }

    /// Whether a conditional write matched no row because the claim moved on
    /// (another engine owns this batch now) - as opposed to the row changing
    /// state under us, which a retry can resolve. `Ok(None)` when the claim is
    /// still the one held.
    async fn lost_claim(&self, batch_id: &str, held: i64) -> Result<Option<VtopError>, VtopError> {
        let row = sqlx::query("SELECT claim_gen FROM batches WHERE batch_id = ?")
            .bind(batch_id)
            .fetch_optional(&self.pool)
            .await
            .map_err(map_sqlx)?
            .ok_or_else(|| VtopError::NotFound(format!("batch {batch_id}")))?;
        let actual: i64 = Columns::new(&row, columns::BATCHES, batch_id).get("claim_gen")?;
        Ok((held != actual).then(|| crate::fence::claim_lost(batch_id, held, actual)))
    }

    /// The pool a transition to `to` is written through (#626).
    ///
    /// `VERIFIED` and `SOURCE_COMMITTED` go through the `synchronous=FULL`
    /// connection, so each returns only after the WAL is synced; every other
    /// write stays at NORMAL and is synced at the next checkpoint. In WAL
    /// mode that sync covers every frame already in the file, so it also makes
    /// the earlier NORMAL writes durable. What a power loss can roll back is
    /// then the writes after the last `VERIFIED` or `SOURCE_COMMITTED`:
    ///
    /// - A file source's restart cursor is the newest committed row, so it
    ///   cannot move back past a commit that returned, and no committed range
    ///   is read and archived again.
    /// - A `VERIFIED` row survives, so the Kafka offset commit that follows
    ///   it can never be left without its row, and recovery commits the row
    ///   rather than re-archiving the range.
    ///
    /// What can still be lost is the rows of batches in flight that had not
    /// reached `VERIFIED`. Those are replayed, as after a plain crash.
    fn writer_for(&self, to: BatchState) -> &SqlitePool {
        match to {
            BatchState::Verified | BatchState::SourceCommitted => &self.durable,
            _ => &self.pool,
        }
    }

    /// The answer of a read, or its error, with the row in it where a text that is not
    /// JSON was the reason: SQLite names none. The connection of the read must be free again.
    async fn or_named<T>(
        &self,
        answer: Result<T, ReadError>,
        source_type: &SourceType,
    ) -> Result<T, VtopError> {
        let error = match answer {
            Ok(answer) => return Ok(answer),
            Err(ReadError::Row(error)) => return Err(error),
            Err(ReadError::Database(error)) => error,
        };
        if error.to_string().contains("malformed JSON") {
            self.positions_of(source_type).await?;
        }
        Err(map_sqlx(error))
    }

    async fn files_of_a_path_with(
        &self,
        source_type: &SourceType,
        path: &str,
        (below, above): (Option<&RowKey>, Option<&RowKey>),
        limit: u32,
    ) -> Result<PathPage, ReadError> {
        let below = below.map_or(ABOVE_EVERY_ROW, |(at, id)| (at.as_str(), id.as_str()));
        let above = above.map_or(BELOW_EVERY_ROW, |(at, id)| (at.as_str(), id.as_str()));
        let rows = sqlx::query(FILES_OF_A_PATH_SQL)
            .bind(BatchState::SourceCommitted.as_str())
            .bind(source_type.as_str())
            .bind(path)
            .bind(below.0)
            .bind(below.1)
            .bind(above.0)
            .bind(above.1)
            .bind(limit)
            .fetch_all(&self.pool)
            .await?;
        let rows = rows.iter().map(|row| -> Result<_, VtopError> {
            let row = Columns::of_batch(row)?;
            Ok((
                row.get("inode")?,
                (row.get("created_at")?, row.id().to_owned()),
            ))
        });
        Ok(page_of_a_path(rows.collect::<Result<Vec<_>, _>>()?, limit))
    }

    /// A page of the rows of a path in one state, the newest first.
    async fn batches_of_path(
        &self,
        (state, source_type, path): (BatchState, SourceType, &str),
        below: Option<(&str, &str)>,
        limit: u32,
    ) -> Result<Vec<BatchRecord>, VtopError> {
        let (created_at, batch_id) = below.unzip();
        let rows = sqlx::query(BATCHES_OF_PATH)
            .bind(state.as_str())
            .bind(source_type.as_str())
            .bind(path)
            .bind(created_at.unwrap_or(ABOVE_EVERY_TIME))
            .bind(batch_id.unwrap_or_default())
            .bind(limit)
            .fetch_all(&self.pool)
            .await
            .map_err(map_sqlx)?;
        rows.into_iter().map(row_to_record).collect()
    }

    async fn is_committed_from_with(
        &self,
        source_type: &SourceType,
        path: &str,
        inode: u64,
        at: u64,
    ) -> Result<bool, ReadError> {
        let is_from = sqlx::query_scalar(IS_COMMITTED_FROM_SQL)
            .bind(BatchState::SourceCommitted.as_str())
            .bind(source_type.as_str())
            .bind(path)
            .bind(inode.to_string())
            .bind(i64::try_from(at).unwrap_or(i64::MAX))
            .bind(NEAREST_ROWS)
            .fetch_one(&self.pool)
            .await?;
        Ok(is_from)
    }

    /// [`StateStore::newest_of_file`]. Its own function so that a test can set
    /// when the row written last is looked for in the other way.
    async fn newest_of_file_with(
        &self,
        source_type: &SourceType,
        path: &str,
        inode: u64,
        from: Option<(&str, &str)>,
        limit: u32,
        few: FewWritten,
    ) -> Result<Newest, ReadError> {
        let of_path = |sql: &'static str| {
            sqlx::query(sql)
                .bind(BatchState::SourceCommitted.as_str())
                .bind(source_type.as_str())
                .bind(path)
        };
        let first = from.unwrap_or(ABOVE_EVERY_ROW);
        // One snapshot for the questions.
        let mut read = self.pool.begin().await?;
        let row = of_path(NEWEST_OF_FILE_SQL)
            .bind(inode.to_string())
            .bind(limit)
            .bind(first.0)
            .bind(first.1);
        let row = row.fetch_optional(&mut *read).await?;
        let newest = if let Some(row) = row {
            let of = Columns::of_batch(&row)?;
            let written: i64 = of.get("written")?;
            let created_at: String = of.get("created_at")?;
            let since = sqlx::query_scalar::<_, i64>("SELECT MAX(rowid) FROM batches");
            let since = since.fetch_one(&mut *read).await? - written;
            let last = if since == 0 {
                None
            } else {
                let of = (source_type, path);
                let sql = match few.is_met(&mut read, of, since).await? {
                    true => WRITTEN_LAST_OF_FEW_SQL,
                    false => WRITTEN_LAST_SQL,
                };
                let last = of_path(sql)
                    .bind(inode.to_string())
                    .bind(written)
                    .bind(created_at);
                last.fetch_optional(&mut *read).await?
            };
            let mut newest = vec![row_to_record(row)?];
            newest.extend(last.map(row_to_record).transpose()?);
            Newest::Is(newest)
        } else {
            let more = sqlx::query_scalar::<_, bool>(MORE_OF_PATH_SQL)
                .bind(BatchState::SourceCommitted.as_str())
                .bind(source_type.as_str())
                .bind(path)
                .bind(limit);
            let more = more.fetch_one(&mut *read).await?;
            match from.is_some() || more {
                true => Newest::NotKnown,
                false => Newest::Absent,
            }
        };
        read.rollback().await?;
        Ok(newest)
    }

    /// [`StateStore::committed_over`], and no more rows read than `limits` says.
    /// Its own function so that a test can set them low.
    pub(crate) async fn committed_over_within(
        &self,
        source_type: SourceType,
        path: &str,
        inode: u64,
        range: std::ops::Range<u64>,
        after: (&str, &str),
        limits: CommittedLimits,
    ) -> Result<CommittedOver, VtopError> {
        let of = (&source_type, path, inode);
        let answer = self.committed_over_with(of, range, after, limits).await;
        self.or_named(answer, &source_type).await
    }

    async fn committed_over_with(
        &self,
        (source_type, path, inode): (&SourceType, &str, u64),
        range: std::ops::Range<u64>,
        after: (&str, &str),
        limits: CommittedLimits,
    ) -> Result<CommittedOver, ReadError> {
        let of_path = |sql: &'static str| {
            sqlx::query(sql)
                .bind(BatchState::SourceCommitted.as_str())
                .bind(source_type.as_str())
                .bind(path)
        };
        let clamp = |at: u64| i64::try_from(at).unwrap_or(i64::MAX);
        let (from, to) = (clamp(range.start), clamp(range.end));
        let since = to_the_second(after.0);
        // One snapshot: a row must not be missing from every part because it was
        // written between two of them.
        let mut read = self.pool.begin().await?;
        let is_more = |sql: &'static str| {
            sqlx::query_scalar::<_, bool>(sql)
                .bind(BatchState::SourceCommitted.as_str())
                .bind(source_type.as_str())
                .bind(path)
        };
        let is_part = is_more(MORE_SINCE_SQL).bind(since).bind(limits.since);
        let is_part = is_part.fetch_one(&mut *read).await?;
        let mut parts = vec![(OVER_WITHOUT_A_TIME_SQL, limits.nearest)];
        if !is_part {
            parts.push((OVER_FIRST_SQL, limits.since));
        } else {
            let ends = is_more(MORE_AT_THE_END_SQL).bind(to).bind(limits.nearest);
            if !ends.fetch_one(&mut *read).await? {
                parts.extend(OVER_PARTS.map(|sql| (sql, limits.nearest)));
            }
        }
        let mut over = Vec::new();
        for (sql, most) in parts {
            let rows = of_path(sql)
                .bind(inode.to_string())
                .bind(from)
                .bind(to)
                .bind(since)
                .bind(most);
            for row in rows.fetch_all(&mut *read).await? {
                over.push(columns::over_of_file(row_to_record(row)?, inode)?);
            }
        }
        read.rollback().await?;
        Ok(committed_over_of(over, after, is_part))
    }

    /// Shared read helper for the `list_*` queries. `sql` is `'static` because
    /// every caller passes a string literal; sqlx 0.9 ties the query lifetime to
    /// the SQL, so a borrowed `&str` here would escape the executor call.
    async fn query_records(
        &self,
        sql: &'static str,
        bind: Option<String>,
    ) -> Result<Vec<BatchRecord>, VtopError> {
        let mut q = sqlx::query(sql);
        if let Some(b) = bind {
            q = q.bind(b);
        }
        let rows = q.fetch_all(&self.pool).await.map_err(map_sqlx)?;
        rows.into_iter().map(row_to_record).collect()
    }
}

/// The resume answers of `committed_kafka_offsets`; see the method, and
/// [`KafkaEnds`] for what is made of the ends of each.
const COMMITTED_KAFKA_OFFSETS_SQL: &str =
    "WITH committed AS ( \
                 SELECT json_extract(progress_end_json, '$.topic') AS topic, \
                        CAST(json_extract(progress_end_json, '$.partition') AS INTEGER) AS part, \
                        json_extract(progress_end_json, '$.consumer_group') AS grp, \
                        json_extract(progress_end_json, '$.topic_id') AS tid, \
                        COALESCE( \
                            CAST(json_extract(progress_start_json, '$.start_offset') AS INTEGER), \
                            CAST(json_extract(progress_end_json, '$.start_offset') AS INTEGER)) \
                            AS start_offset, \
                        CAST(json_extract(progress_end_json, '$.end_offset') AS INTEGER) AS end_offset, \
                        created_at, batch_id, rowid AS written \
                 FROM batches WHERE state = ? AND source_type = ? \
             ), ordered AS ( \
                 SELECT topic, part, grp, tid, start_offset, \
                        MAX(end_offset) OVER ( \
                            PARTITION BY topic, part, grp, tid \
                            ORDER BY start_offset, end_offset, batch_id \
                            ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS prior_max \
                 FROM committed WHERE tid IS NOT NULL \
             ), set_back AS ( \
                 SELECT topic, part, grp, tid, created_at, end_offset, \
                        MAX(created_at) OVER earlier AS prior_created, \
                        MAX(end_offset) OVER earlier AS prior_end \
                 FROM committed WHERE tid IS NOT NULL \
                 WINDOW earlier AS ( \
                     PARTITION BY topic, part, grp, tid ORDER BY written \
                     ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) \
             ), broken AS ( \
                 SELECT topic, part, grp, tid FROM ordered WHERE prior_max >= start_offset \
                 UNION \
                 SELECT topic, part, grp, tid FROM set_back \
                 WHERE created_at < prior_created AND end_offset < prior_end \
             ), ranked AS ( \
                 SELECT batch_id, topic, part, grp, tid, end_offset, \
                        ROW_NUMBER() OVER ( \
                            PARTITION BY topic, part, grp, tid \
                            ORDER BY CASE WHEN tid IS NULL THEN 0 ELSE end_offset END DESC, \
                                     created_at DESC, batch_id DESC) AS rn, \
                        FIRST_VALUE(end_offset) OVER ( \
                            PARTITION BY topic, part, grp, tid \
                            ORDER BY created_at DESC, batch_id DESC) AS id_newest_end, \
                        FIRST_VALUE(end_offset) OVER ( \
                            PARTITION BY topic, part, grp, tid \
                            ORDER BY written DESC) AS id_last_end, \
                        FIRST_VALUE(end_offset) OVER ( \
                            PARTITION BY topic, part, grp \
                            ORDER BY written DESC) AS last_end, \
                        FIRST_VALUE(tid) OVER ( \
                            PARTITION BY topic, part, grp \
                            ORDER BY created_at DESC, batch_id DESC) AS newest_tid, \
                        FIRST_VALUE(end_offset) OVER ( \
                            PARTITION BY topic, part, grp \
                            ORDER BY created_at DESC, batch_id DESC) AS newest_end, \
                        MIN(start_offset) OVER ( \
                            PARTITION BY topic, part, grp, tid) AS first_start \
                 FROM committed \
             ) \
             SELECT r.batch_id, r.topic, r.part, r.grp, r.tid, r.end_offset, \
                    r.tid IS NOT NULL AND b.tid IS NULL AS ordered, \
                    r.id_newest_end, r.id_last_end, \
                    CASE WHEN r.tid IS r.newest_tid THEN MIN(r.newest_end, r.last_end) END \
                        AS newest_end, r.first_start \
             FROM ranked r \
             LEFT JOIN broken b ON b.topic = r.topic AND b.part = r.part AND b.grp = r.grp \
                               AND b.tid = r.tid \
             WHERE r.rn = 1";

/// A page of a path's committed rows, the newest first
/// ([`StateStore::committed_batches_of_path`]). The path's expression is the one
/// `idx_batches_commit_newest` has.
const BATCHES_OF_PATH: &str = concat!(
    "SELECT ",
    batch_columns!(),
    " FROM batches WHERE state = ? AND source_type = ? \
     AND COALESCE(json_extract(progress_end_json, '$.path'), source_name) = ? \
     AND (created_at, batch_id) < (?, ?) \
     ORDER BY created_at DESC, batch_id DESC LIMIT ?"
);

/// Every row, newest first: one statement, so one instant of the ledger.
const LIST_BATCHES: &str = concat!(
    "SELECT ",
    batch_columns!(),
    " FROM batches ORDER BY created_at DESC"
);

/// [`StateStore::list_incomplete_batches_of`]. With `state NOT IN (…)` SQLite
/// reads every row of the source type: 150 ms for a ledger of 300,000 rows with
/// 100 open ones, against 0.3 ms. The states beside the two terminal ones are
/// ranges of `idx_batches_state`. The `+` keeps the index of the source type
/// out of it.
const OPEN_ROWS_OF_SOURCE_SQL: &str = concat!(
    "SELECT ",
    batch_columns!(),
    " FROM batches WHERE (state < ?1 OR (state > ?1 AND state < ?2) OR state > ?2) \
      AND +source_type = ?3 ORDER BY created_at ASC"
);

/// See [`StateStore::newest_created_at`]. Text order is time order
/// (`canonical_created_at`). Read once per start: a pass over an index that
/// holds the column, not over the rows.
const NEWEST_CREATED_AT_SQL: &str = "SELECT MAX(created_at) FROM batches";

/// [`StateStore::for_each_file_range`]. The source name of a file's row is its
/// path, which has an index. The inode is read as the JSON token, as in
/// `committed_cursors`.
const FILE_RANGES_SQL: &str = "SELECT batch_id, source_name, state, \
        CAST(progress_end_json -> '$.inode' AS TEXT) AS inode, \
        CAST(json_extract(progress_start_json, '$.start_byte') AS INTEGER) AS began, \
        CAST(json_extract(progress_end_json, '$.end_byte') AS INTEGER) AS ended, \
        CAST(progress_end_json -> '$.content_fingerprint' AS TEXT) AS content, \
        CAST(progress_end_json -> '$.prefix_digest' AS TEXT) AS prefix \
     FROM batches WHERE source_type = ? AND source_name IN (SELECT value FROM json_each(?)) \
       AND progress_end_json -> '$.resume' IS NULL \
     ORDER BY created_at DESC, batch_id DESC";

/// The rows of one path that idx_batches_commit_newest holds, in its words.
macro_rules! committed_of_path {
    () => {
        "state = ?1 AND source_type = ?2 \
         AND COALESCE(json_extract(progress_end_json, '$.path'), source_name) = ?3"
    };
}

/// [`StateStore::is_committed_from`]. One row of one column, from a part of
/// idx_batches_commit_cursor, whose expressions these are: it has the ends of a
/// path in their order. The inode is in no index, so the rows of other files
/// that were at the path are read too, and [`NEAREST_ROWS`] is the most of them.
const IS_COMMITTED_FROM_SQL: &str = "SELECT EXISTS ( \
        SELECT 1 FROM ( \
            SELECT CAST(progress_end_json -> '$.inode' AS TEXT) AS inode FROM batches \
             WHERE state = ?1 AND source_type = ?2 \
               AND COALESCE(json_extract(progress_end_json, '$.path'), source_name) = ?3 \
               AND COALESCE(CAST(json_extract(progress_end_json, '$.end_byte') AS INTEGER), -1) > 0 AND COALESCE(CAST(json_extract(progress_end_json, '$.end_byte') AS INTEGER), -1) <= ?5 \
             ORDER BY COALESCE(CAST(json_extract(progress_end_json, '$.end_byte') AS INTEGER), -1) DESC LIMIT ?6 \
        ) WHERE inode = ?4 \
     ) OR EXISTS ( \
        SELECT 1 FROM ( \
            SELECT CAST(progress_end_json -> '$.inode' AS TEXT) AS inode, \
                   CAST(json_extract(progress_start_json, '$.start_byte') AS INTEGER) AS began \
              FROM batches \
             WHERE state = ?1 AND source_type = ?2 \
               AND COALESCE(json_extract(progress_end_json, '$.path'), source_name) = ?3 \
               AND COALESCE(CAST(json_extract(progress_end_json, '$.end_byte') AS INTEGER), -1) > ?5 \
             ORDER BY COALESCE(CAST(json_extract(progress_end_json, '$.end_byte') AS INTEGER), -1) LIMIT ?6 \
        ) WHERE inode = ?4 AND began <= ?5 \
     )";

/// The end of a row, in the words of idx_batches_commit_cursor.
macro_rules! end_of_row {
    () => {
        "COALESCE(CAST(json_extract(progress_end_json, '$.end_byte') AS INTEGER), -1)"
    };
}

/// [`StateStore::newest_of_file`]: the newest row of the file by its creation
/// time, among so many from `?6`, `?7` on. The inode is in no index, and compared
/// as the JSON token, as in `committed_cursors`.
const NEWEST_OF_FILE_SQL: &str = concat!(
    "SELECT written, ",
    batch_columns!(),
    " FROM (SELECT rowid AS written, * FROM batches WHERE ",
    committed_of_path!(),
    " AND (created_at, batch_id) <= (?6, ?7) \
       ORDER BY created_at DESC, batch_id DESC LIMIT ?5) \
     WHERE CAST(progress_end_json -> '$.inode' AS TEXT) = ?4 LIMIT 1"
);

/// The last row of the file to be written, where that is another one: it was
/// written after the newest (`?5`, its rowid) and was not created after it
/// (`?6`). None is, unless a clock was set back before v0.12.7. Both are in the
/// index, and only such rows are read, so this one goes to the end of the path.
const WRITTEN_LAST_SQL: &str = concat!(
    "SELECT ",
    batch_columns!(),
    " FROM batches WHERE rowid IN (SELECT written FROM ( \
         SELECT rowid AS written FROM batches WHERE ",
    committed_of_path!(),
    " AND created_at <= ?6 \
       ) WHERE written > ?5) \
      AND CAST(progress_end_json -> '$.inode' AS TEXT) = ?4 \
     ORDER BY rowid DESC LIMIT 1"
);

/// The same answer from the rows of the whole table that were written since.
const WRITTEN_LAST_OF_FEW_SQL: &str = concat!(
    "SELECT ",
    batch_columns!(),
    " FROM batches NOT INDEXED WHERE rowid > ?5 AND ",
    committed_of_path!(),
    " AND created_at <= ?6 \
      AND CAST(progress_end_json -> '$.inode' AS TEXT) = ?4 \
     ORDER BY rowid DESC LIMIT 1"
);

/// When [`WRITTEN_LAST_OF_FEW_SQL`] is asked, and not [`WRITTEN_LAST_SQL`]. At
/// 2,000,000 rows of a path the index took 0.2 s for each range that was asked
/// about. Both give the same answer, so this decides about the time alone.
#[derive(Clone, Copy)]
struct FewWritten {
    /// The most rows of the table that were written since.
    most: i64,
    /// So many entries of the index are read in the time of one such row,
    /// roughly: the path has more of them than that.
    entries_for_a_row: i64,
}

impl FewWritten {
    const OF_A_QUESTION: Self = Self {
        most: 10_000,
        entries_for_a_row: 30,
    };

    async fn is_met(
        self,
        read: &mut sqlx::SqliteConnection,
        (source_type, path): (&SourceType, &str),
        since: i64,
    ) -> Result<bool, sqlx::Error> {
        if since > self.most {
            return Ok(false);
        }
        let more = sqlx::query_scalar::<_, bool>(MORE_OF_PATH_SQL)
            .bind(BatchState::SourceCommitted.as_str())
            .bind(source_type.as_str())
            .bind(path)
            .bind(since * self.entries_for_a_row);
        more.fetch_one(read).await
    }
}

/// Whether the path has more than `?4` rows.
const MORE_OF_PATH_SQL: &str = concat!(
    "SELECT EXISTS (SELECT 1 FROM batches WHERE ",
    committed_of_path!(),
    " LIMIT 1 OFFSET ?4)"
);

/// [`StateStore::files_of_a_path`]: below `?4`, `?5` and above `?6`, `?7`.
const FILES_OF_A_PATH_SQL: &str = concat!(
    "SELECT CAST(progress_end_json -> '$.inode' AS TEXT) AS inode, created_at, batch_id \
     FROM batches WHERE ",
    committed_of_path!(),
    " AND (created_at, batch_id) < (?4, ?5) AND (created_at, batch_id) > (?6, ?7) \
     ORDER BY created_at DESC, batch_id DESC LIMIT ?8"
);

/// [`StateStore::committed_over`] reads parts of the path, each by an index that
/// has its rows in the order they are asked for in, and no more than
/// [`CommittedLimits`] says.
///
/// Whether more than `?5` rows of the path were created at `?4` or later.
const MORE_SINCE_SQL: &str = concat!(
    "SELECT EXISTS (SELECT 1 FROM batches WHERE ",
    committed_of_path!(),
    " AND created_at >= ?4 ORDER BY created_at, batch_id LIMIT 1 OFFSET ?5)"
);

/// Whether more than `?5` rows of the path end at `?4`.
/// A range, for the sake of PostgreSQL.
const MORE_AT_THE_END_SQL: &str = concat!(
    "SELECT EXISTS (SELECT 1 FROM batches WHERE ",
    committed_of_path!(),
    " AND ",
    end_of_row!(),
    " >= ?4 AND ",
    end_of_row!(),
    " <= ?4 ORDER BY ",
    end_of_row!(),
    " LIMIT 1 OFFSET ?5)"
);

/// The rows of the file over the range `?5`..`?6` that were created at `?7` or
/// later, of the `?8` rows that come first in one order of the path. A row whose
/// range cannot be read may be over it, and one without an inode may be of the
/// file: it is one of them, and [`columns::over_of_file`] or reading it is the
/// error.
macro_rules! over_of_the_first {
    ($which:expr) => {
        concat!(
            "SELECT ",
            batch_columns!(),
            " FROM (SELECT * FROM batches WHERE ",
            committed_of_path!(),
            " AND ",
            $which,
            " LIMIT ?8) \
             WHERE (CAST(progress_end_json -> '$.inode' AS TEXT) = ?4 \
                 OR (?4 <> '0' AND (json_type(progress_end_json, '$.inode') IS NOT 'integer' \
                   OR json_extract(progress_end_json, '$.inode') < 0))) \
               AND (created_at >= ?7 OR created_at < '1') \
               AND (json_type(progress_end_json, '$.end_byte') IS NOT 'integer' \
                 OR json_extract(progress_end_json, '$.end_byte') < 0 \
                 OR CAST(json_extract(progress_end_json, '$.end_byte') AS INTEGER) > ?5) \
               AND CASE WHEN json_valid(progress_start_json) \
                 THEN json_type(progress_start_json, '$.start_byte') IS NOT 'integer' \
                   OR CAST(json_extract(progress_start_json, '$.start_byte') AS INTEGER) < ?6 \
                 ELSE 1 END"
        )
    };
}

/// The first rows since the range failed: all of them, where they are few.
const OVER_FIRST_SQL: &str = over_of_the_first!("created_at >= ?7 ORDER BY created_at, batch_id");

/// The last rows of the path.
const OVER_LAST_SQL: &str =
    over_of_the_first!("created_at >= ?7 ORDER BY created_at DESC, batch_id DESC");

/// Those that end in the range, from its end down.
const OVER_ENDING_IN_SQL: &str = over_of_the_first!(concat!(
    end_of_row!(),
    " > ?5 AND ",
    end_of_row!(),
    " <= ?6 ORDER BY ",
    end_of_row!(),
    " DESC"
));

/// Those that end next above it.
const OVER_ENDING_ABOVE_SQL: &str =
    over_of_the_first!(concat!(end_of_row!(), " > ?6 ORDER BY ", end_of_row!()));

/// Those that do not say when they were written, which sort below every time, or
/// above it, where they are the last ones. Whether one came after the failure is
/// not known.
const OVER_WITHOUT_A_TIME_SQL: &str =
    over_of_the_first!("created_at < '1' ORDER BY created_at, batch_id");

/// Those whose end cannot be read. In the index they are at -1, or at 0, and so in
/// none of the other parts. One can be a later read that found other bytes.
const OVER_WITHOUT_AN_END_SQL: &str =
    over_of_the_first!(concat!(end_of_row!(), " < 1 ORDER BY ", end_of_row!()));

/// The parts that are read where not all rows since the range failed are.
const OVER_PARTS: [&str; 5] = [
    OVER_FIRST_SQL,
    OVER_LAST_SQL,
    OVER_ENDING_IN_SQL,
    OVER_ENDING_ABOVE_SQL,
    OVER_WITHOUT_AN_END_SQL,
];

#[async_trait]
impl StateStore for SqliteStateStore {
    /// Insert a new batch. Plain INSERT (not INSERT OR REPLACE): a `batch_id` is
    /// created once. A duplicate id must fail loudly rather than silently
    /// overwrite an existing — possibly already-committed — row.
    async fn save_batch_state(&self, rec: &BatchRecord) -> Result<(), VtopError> {
        crate::store::require_batching_insert(rec)?;
        let ps = serde_json::to_string(&rec.progress_start)?;
        let pe = rec.progress_end_json()?;
        sqlx::query(
            r#"INSERT INTO batches
               (batch_id, tenant, source_type, source_name, format, state,
                progress_start_json, progress_end_json, object_uri, manifest_uri,
                object_sha256, manifest_sha256, manifest_version_id, object_size_bytes,
                record_count, error_message, owner, lease_expires_at, created_at, updated_at,
                sealed_at)
               VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)"#,
        )
        .bind(&rec.batch_id)
        .bind(&rec.tenant)
        .bind(rec.source_type.as_str())
        .bind(&rec.source_name)
        .bind(rec.format.as_str())
        .bind(rec.state.as_str())
        .bind(ps)
        .bind(pe)
        .bind(&rec.object_uri)
        .bind(&rec.manifest_uri)
        .bind(&rec.object_sha256)
        .bind(&rec.manifest_sha256)
        .bind(&rec.manifest_version_id)
        .bind(rec.object_size_bytes)
        .bind(rec.record_count)
        .bind(&rec.error_message)
        .bind(&rec.owner)
        .bind(&rec.lease_expires_at)
        .bind(crate::store::canonical_created_at(&rec.created_at))
        .bind(&rec.updated_at)
        .bind(&rec.sealed_at)
        .execute(&self.pool)
        .await
        .map_err(map_sqlx)?;
        self.fence.created(&rec.batch_id);
        Ok(())
    }

    /// Validate and persist a state transition. The new state is checked against
    /// [`vtop_core::state_machine::transition`]; an illegal transition (including
    /// any non-VERIFIED -> SOURCE_COMMITTED) is rejected and the store is left
    /// unchanged.
    async fn update_batch_state(
        &self,
        batch_id: &str,
        to: BatchState,
        patch: &BatchPatch,
    ) -> Result<(), VtopError> {
        // Another writer can advance the row between the read and the write
        // (a second process on the file, or a concurrent handle). Re-validate:
        // a transition that is still legal from the row's new state is
        // retried, so a `mark_failed` is not lost to an unrelated update; an
        // illegal one fails on the next pass. A LOST CLAIM is not a lost
        // update - retrying cannot help - so it is reported at once (#557).
        crate::store::require_class_only_at_verified(batch_id, to, patch)?;
        let held = self.fence.held(batch_id);
        let mut attempt = 0;
        loop {
            let current = self.get_state(batch_id).await?;
            let validated = transition(current, to)?; // enforces the core invariant
                                                      // Only rows this process created or claimed are written; see the
                                                      // fence module for why a missing token refuses rather than
                                                      // writing unconditionally.
            let held = held.ok_or_else(|| crate::fence::not_held(batch_id))?;

            let now = chrono::Utc::now().to_rfc3339();
            // Conditional on the state we validated against AND on the claim
            // still being the one this process holds. Without the second, a
            // write could land on a row another engine claimed and moved on;
            // state names recur, so the state guard alone does not stop it.
            let rows = sqlx::query(
                r#"UPDATE batches SET
                     state = ?,
                     object_uri = COALESCE(?, object_uri),
                     manifest_uri = COALESCE(?, manifest_uri),
                     object_sha256 = COALESCE(?, object_sha256),
                     manifest_sha256 = COALESCE(?, manifest_sha256),
                     manifest_version_id = COALESCE(?, manifest_version_id),
                     object_size_bytes = COALESCE(?, object_size_bytes),
                     record_count = COALESCE(?, record_count),
                     error_message = COALESCE(?, error_message),
                     verification_class = CASE WHEN ? THEN ? ELSE verification_class END,
                     updated_at = ?
                   WHERE batch_id = ? AND state = ? AND claim_gen = ?"#,
            )
            .bind(validated.as_str())
            .bind(&patch.object_uri)
            .bind(&patch.manifest_uri)
            .bind(&patch.object_sha256)
            .bind(&patch.manifest_sha256)
            .bind(&patch.manifest_version_id)
            .bind(patch.object_size_bytes)
            .bind(patch.record_count)
            .bind(&patch.error_message)
            // The transition to VERIFIED writes the class it was given, NULL
            // included, rather than keeping an older one: the class describes
            // the verification that admitted the row this time (#664).
            .bind(validated == BatchState::Verified)
            .bind(patch.verification_class.map(VerificationClass::as_str))
            .bind(now)
            .bind(batch_id)
            .bind(current.as_str())
            .bind(held)
            .execute(self.writer_for(validated))
            .await
            .map_err(map_sqlx)?
            .rows_affected();
            if rows >= 1 {
                self.fence.wrote(batch_id, validated, held);
                return Ok(());
            }
            if let Some(lost) = self.lost_claim(batch_id, held).await? {
                self.fence.lost(batch_id, held);
                return Err(lost);
            }
            attempt += 1;
            if attempt > MAX_CONFLICT_RETRIES {
                return Err(VtopError::State(format!(
                    "persistent concurrent state change for batch {batch_id} after {attempt} attempts"
                )));
            }
            tokio::time::sleep(std::time::Duration::from_millis(5 * u64::from(attempt))).await;
        }
    }

    async fn get_batch(&self, batch_id: &str) -> Result<Option<BatchRecord>, VtopError> {
        let row = sqlx::query(concat!(
            "SELECT ",
            batch_columns!(),
            " FROM batches WHERE batch_id = ?"
        ))
        .bind(batch_id)
        .fetch_optional(&self.pool)
        .await
        .map_err(map_sqlx)?;
        row.map(row_to_record).transpose()
    }

    async fn committed_kafka_offsets(&self) -> Result<Vec<CommittedKafkaOffset>, VtopError> {
        // Aggregated in SQL (#77): per (topic, partition, consumer group,
        // topic id), one answer. For a known id it is the HIGHEST end offset
        // any committed row of that id reached: not the newest-created row's,
        // because a window created earlier can be committed above one created
        // later (a damaged range re-read as a new row while the window above
        // it waited, then both committed by recovery), and resuming from the
        // newer, lower row re-archives the range between. For rows of no id it
        // is the NEWEST row's end, the rule before the id existed: such rows
        // may be of different incarnations of the topic, whose offsets are
        // unrelated, so no maximum is taken across them - and none across an
        // unknown and a known id, which are separate answers.
        //
        // A known id's maximum is also not taken when its log was truncated:
        // an unclean leader election keeps the topic id and reuses offsets, so
        // two committed rows of the same id whose ranges OVERLAP archived
        // offsets a second time. Such an
        // id (`broken`) answers with its NEWEST row's end, as rows of no id
        // do: a re-read of the replacement records, never a skip of them. The
        // A, B, C sequence does not overlap (C fills the hole below B), so it
        // keeps the maximum. Two overlapping rows have one created before the
        // other, so an id is broken when ANY two of its committed rows
        // overlap, found by one sweep in start order (a row that starts at or
        // below the highest end before it, `prior_max`), not a pairwise scan,
        // which was quadratic in the retained history. Pruning keeps what this
        // reads (`prune_predicate_sql`).
        //
        // An id is broken too when a row was written after one that ends
        // higher and is stamped below a row written before it (#714): the
        // clock was set back, and the log may have started again lower down
        // with the overlap that shows it gone, pruned by an earlier release
        // that ranked the rows by `created_at` alone. No engine that stamps
        // each row above the last writes such a row.
        //
        // `newest_end` is the newest-created row's own end, on the answer of
        // the id that holds that row, for an adapter that cannot learn the
        // current id. The lower of it and the end of the row written last,
        // as every "newest" here (`KafkaEnds`, #714).
        let mut read = self.positions_of(&SourceType::Kafka).await?;
        let rows = sqlx::query(COMMITTED_KAFKA_OFFSETS_SQL)
            .bind(BatchState::SourceCommitted.as_str())
            .bind(SourceType::Kafka.as_str())
            .fetch_all(&mut *read)
            .await
            .map_err(map_sqlx)?;
        let offsets = rows.iter().map(|row| -> Result<_, VtopError> {
            let row = Columns::of_batch(row)?;
            let (end_offset, passed_over) = KafkaEnds {
                ordered: row.get("ordered")?,
                highest: row.get("end_offset")?,
                by_time: row.get("id_newest_end")?,
                by_writing: row.get("id_last_end")?,
            }
            .resume();
            Ok(CommittedKafkaOffset {
                topic: row.get("topic")?,
                partition: columns::partition(&row)?,
                consumer_group: row.get("grp")?,
                topic_id: row.get("tid")?,
                end_offset,
                newest_end: row.get("newest_end")?,
                first_start: row.get("first_start")?,
                passed_over,
            })
        });
        offsets.collect()
    }

    async fn newest_created_at(&self) -> Result<Option<chrono::DateTime<chrono::Utc>>, VtopError> {
        let newest: Result<Option<String>, _> = sqlx::query_scalar(NEWEST_CREATED_AT_SQL)
            .fetch_one(&self.pool)
            .await;
        let newest = match newest {
            Ok(newest) => crate::store::parse_newest_created_at(newest).ok(),
            Err(sqlx::Error::ColumnDecode { .. }) => None,
            Err(e) => return Err(map_sqlx(e)),
        };
        if let Some(newest) = newest {
            return Ok(newest);
        }
        let newest = "SELECT batch_id FROM batches ORDER BY created_at DESC LIMIT 1";
        let row = sqlx::query(newest).fetch_one(&self.pool).await;
        let row = row.map_err(map_sqlx)?;
        Err(Columns::of_batch(&row)?.unreadable("created_at", crate::store::NOT_A_TIME))
    }

    async fn list_batches(&self) -> Result<Vec<BatchRecord>, VtopError> {
        self.query_records(LIST_BATCHES, None).await
    }

    async fn for_each_batch(&self, visit: &mut BatchVisitor<'_>) -> Result<(), VtopError> {
        let mut rows = sqlx::query(LIST_BATCHES).fetch(&self.pool);
        while let Some(row) = rows.try_next().await.map_err(map_sqlx)? {
            visit(row_to_record(row)?)?;
        }
        Ok(())
    }

    async fn batch_ids_newest_first(&self) -> Result<Vec<String>, VtopError> {
        // NOT INDEXED: an index holds both columns, and rows with an equal
        // `created_at` would come in its order instead of the table's, which
        // is the order `LIST_BATCHES` gives them in.
        let mut rows =
            sqlx::query("SELECT batch_id FROM batches NOT INDEXED ORDER BY created_at DESC")
                .fetch(&self.pool);
        let mut ids = Vec::new();
        while let Some(row) = rows.try_next().await.map_err(map_sqlx)? {
            ids.push(Columns::of_batch(&row)?.id().to_owned());
        }
        Ok(ids)
    }

    async fn batch_ids_matching(
        &self,
        filter: &BatchFilter,
        limit: Option<u32>,
    ) -> Result<Vec<String>, VtopError> {
        let mut sql = sqlx::QueryBuilder::<sqlx::Sqlite>::new("SELECT batch_id FROM batches");
        let mut and = " WHERE ";
        if !filter.states.is_empty() {
            sql.push(and).push("state IN (");
            let mut states = sql.separated(", ");
            for state in &filter.states {
                states.push_bind(state.as_str());
            }
            sql.push(")");
            and = " AND ";
        }
        if let Some(part) = &filter.source {
            sql.push(and).push("instr(source_name, ");
            sql.push_bind(part.as_str()).push(") > 0");
            and = " AND ";
        }
        if let Some(least) = filter.least_created_at() {
            sql.push(and).push("created_at >= ").push_bind(least);
        }
        sql.push(" ORDER BY created_at DESC, batch_id DESC");
        if let Some(limit) = limit {
            sql.push(" LIMIT ").push_bind(i64::from(limit));
        }
        // A filter can pass nearly every row, so only the ids are kept.
        let mut rows = sql.build().fetch(&self.pool);
        let mut ids = Vec::new();
        while let Some(row) = rows.try_next().await.map_err(map_sqlx)? {
            ids.push(Columns::of_batch(&row)?.id().to_owned());
        }
        Ok(ids)
    }

    async fn batches_held_by_others(
        &self,
        owner: &str,
        now: &str,
    ) -> Result<Vec<HeldByAnother>, VtopError> {
        let now = crate::store::normalize_rfc3339_utc("now", now)?;
        // SQLite takes `batch_id` from the row that has the MAX.
        let rows = sqlx::query(
            "SELECT batch_id, owner, source_type, COUNT(*) AS batches, \
             MAX(lease_expires_at) AS lease_until FROM batches WHERE state NOT IN (?1, ?2) \
             AND owner <> ?3 AND lease_expires_at > ?4 \
             GROUP BY owner, source_type ORDER BY owner, source_type",
        )
        .bind(BatchState::SourceCommitted.as_str())
        .bind(BatchState::Superseded.as_str())
        .bind(owner)
        .bind(now)
        .fetch_all(&self.pool)
        .await
        .map_err(map_sqlx)?;
        let held = rows.iter().map(|row| -> Result<_, VtopError> {
            let row = Columns::of_batch(row)?;
            Ok(HeldByAnother {
                owner: row.get("owner")?,
                source_type: row.get("source_type")?,
                batches: row.get::<i64>("batches")?.unsigned_abs(),
                lease_until: row.get("lease_until")?,
            })
        });
        held.collect()
    }

    async fn newest_object_uris(
        &self,
        under: Option<&str>,
        limit: u32,
    ) -> Result<Vec<String>, VtopError> {
        // NOT INDEXED: by the index over the state it would look up nearly
        // every row of the table one by one.
        let rows = sqlx::query(
            "SELECT batch_id, object_uri FROM batches NOT INDEXED \
             WHERE state = ?1 AND object_uri IS NOT NULL \
             AND (?2 IS NULL OR substr(object_uri, 1, length(?2)) = ?2) \
             ORDER BY created_at DESC LIMIT ?3",
        )
        .bind(BatchState::SourceCommitted.to_string())
        .bind(under)
        .bind(i64::from(limit))
        .fetch_all(&self.pool)
        .await
        .map_err(map_sqlx)?;
        rows.iter()
            .map(|row| Columns::of_batch(row)?.get::<String>("object_uri"))
            .collect()
    }

    async fn batches_by_ids(&self, batch_ids: &[String]) -> Result<Vec<BatchRecord>, VtopError> {
        // One JSON array, not one variable an id: SQLite bounds those.
        let ids = serde_json::to_string(batch_ids)?;
        let rows = sqlx::query(concat!(
            "SELECT ",
            batch_columns!(),
            " FROM batches WHERE batch_id IN (SELECT value FROM json_each(?))"
        ))
        .bind(ids)
        .fetch_all(&self.pool)
        .await
        .map_err(map_sqlx)?;
        rows.into_iter().map(row_to_record).collect()
    }

    async fn renew_claim(&self, batch_id: &str, lease_until: &str) -> Result<bool, VtopError> {
        let Some(held) = self.fence.held(batch_id) else {
            return Ok(false);
        };
        let lease_until = crate::store::normalize_rfc3339_utc("lease_until", lease_until)?;
        // Conditional on the generation held: a claim by another engine bumps
        // it, and this write then matches nothing (#624, #557).
        let renewed = sqlx::query(
            "UPDATE batches SET lease_expires_at = ? WHERE batch_id = ? AND claim_gen = ?",
        )
        .bind(lease_until)
        .bind(batch_id)
        .bind(held)
        .execute(&self.pool)
        .await
        .map_err(map_sqlx)?
        .rows_affected();
        Ok(renewed == 1)
    }

    async fn claim_incomplete_batches(
        &self,
        owner: &str,
        now: &str,
        lease_until: &str,
    ) -> Result<Vec<BatchRecord>, VtopError> {
        // ONE statement claims; the statement is atomic, so concurrent
        // recoveries cannot both take a batch. Lease comparison is textual, so
        // both instants are normalized to canonical UTC first.
        let now = crate::store::normalize_rfc3339_utc("now", now)?;
        let lease_until = crate::store::normalize_rfc3339_utc("lease_until", lease_until)?;
        let (now, lease_until) = (now.as_str(), lease_until.as_str());
        // RETURNING gives exactly the rows THIS statement claimed, with the
        // generation it set: a second claim by an engine that shares this
        // `owner` string cannot slip in between an UPDATE and a follow-up read
        // and leave both holding the same generation, and a batch inserted
        // under the same owner name afterwards is not returned without a
        // fence (review of #569). A row in either terminal state is never
        // claimed. Before SUPERSEDED existed (#567), a range it now retires
        // was claimed, rewritten and re-planned at every restart.
        let claimed = sqlx::query(concat!(
            "UPDATE batches SET owner = ?1, lease_expires_at = ?2, updated_at = ?3, \
                    claim_gen = claim_gen + 1 \
             WHERE state NOT IN (?4, ?5) \
               AND (owner IS NULL OR owner = ?1 OR lease_expires_at IS NULL OR lease_expires_at <= ?3) \
             RETURNING ",
            batch_columns!()
        ))
        .bind(owner)
        .bind(lease_until)
        .bind(now)
        .bind(BatchState::SourceCommitted.as_str())
        .bind(BatchState::Superseded.as_str())
        .fetch_all(&self.pool)
        .await
        .map_err(map_sqlx)?;
        for row in &claimed {
            let row = Columns::of_batch(row)?;
            self.fence.claimed(row.id(), row.get("claim_gen")?);
        }
        let mut records = claimed
            .into_iter()
            .map(row_to_record)
            .collect::<Result<Vec<_>, _>>()?;
        records.sort_by(|a, b| a.created_at.cmp(&b.created_at));
        Ok(records)
    }

    async fn max_committed_end_bytes(
        &self,
        source_type: SourceType,
    ) -> Result<Vec<(String, u64)>, VtopError> {
        // Aggregated in SQL: the ledger grows without bound and this runs at
        // every startup, so the per-path MAX must not materialise the rows
        // (#77). ProgressMarker serializes internally tagged, so the payload
        // fields sit at the JSON top level.
        let mut read = self.positions_of(&source_type).await?;
        // SQLite takes `batch_id` from the row that has the MAX.
        let rows = sqlx::query(
            "SELECT batch_id, json_extract(progress_end_json, '$.path') AS path, \
                    MAX(json_extract(progress_end_json, '$.end_byte')) AS end_byte \
             FROM batches WHERE state = ? AND source_type = ? \
             GROUP BY json_extract(progress_end_json, '$.path')",
        )
        .bind(BatchState::SourceCommitted.as_str())
        .bind(source_type.as_str())
        .fetch_all(&mut *read)
        .await
        .map_err(map_sqlx)?;
        let ends = rows.iter().map(|row| -> Result<_, VtopError> {
            let row = Columns::of_batch(row)?;
            // Of Kafka, whose rows have none. A file's was looked at above.
            let Some(path) = row.get::<Option<String>>("path")? else {
                return Ok(None);
            };
            let end: i64 = row.get("end_byte")?;
            Ok(Some((path, end.max(0) as u64)))
        });
        ends.filter_map(Result::transpose).collect()
    }

    async fn committed_cursors(
        &self,
        source_type: SourceType,
    ) -> Result<Vec<CommittedCursor>, VtopError> {
        // Aggregated in SQL (#77): per path, the NEWEST committed row - its
        // inode, its end byte and the length it observed. The inode is read as
        // the JSON token (`->`) and parsed here: `json_extract` turns a u64
        // above i64::MAX into a lossy REAL, and an unparseable value must read
        // as "unknown", not as a wrong identity.
        //
        // "Newest" is the batch CREATED last - the order the windows were read
        // - not the one whose state changed last: recovery can commit an older
        // VERIFIED window after a newer one, and ordering by `updated_at` would
        // then name the older file as the restart cursor (review of #564).
        // `created_at` is stored in one fixed-width form, so its text order is
        // time order (`canonical_created_at`), and this is the same order
        // pruning keeps the newest row by - the row read here always survives.
        //
        // The end byte is the newest row's own, not a maximum over the rows
        // that share its inode. A path's newest window is in its newest
        // generation, and within one generation the newest window has read
        // furthest - a rewind clamps to the committed point, so a replay never
        // ends below it. A newer window ending LOWER on the same inode is a
        // `copytruncate`, and the maximum would hand the new content the old
        // content's offset, skipping what was written between (review of #564).
        //
        // Two rows are read where the order of `created_at` and the order the
        // rows were written in name different ones as the newest (#714); see
        // `cursors_of`.
        //
        // `beside_failed` is a CASE because SQLite tells a FALSE of `IN` from
        // a NULL by walking the whole list, for every row. As a condition it
        // looks the row up and no more.
        let mut read = self.positions_of(&source_type).await?;
        let rows = sqlx::query(
            "WITH committed AS ( \
                 SELECT json_extract(progress_end_json, '$.path') AS path, \
                        CAST(progress_end_json -> '$.inode' AS TEXT) AS inode, \
                        CAST(json_extract(progress_end_json, '$.end_byte') AS INTEGER) AS end_byte, \
                        CAST(json_extract(progress_end_json, '$.file_size') AS INTEGER) AS file_size, \
                        CAST(progress_end_json -> '$.content_fingerprint' AS TEXT) AS content, \
                        CAST(progress_end_json -> '$.tail_fingerprint' AS TEXT) AS tail, \
                        json_extract(progress_end_json, '$.mtime') AS mtime, \
                        CAST(json_extract(progress_end_json, '$.ctime') AS TEXT) AS ctime, \
                        CAST(json_extract(progress_end_json, '$.born') AS TEXT) AS born, \
                        CAST(progress_end_json -> '$.prefix_digest' AS TEXT) AS prefix, \
                        CAST(progress_end_json -> '$.resume' AS TEXT) AS resume, \
                        record_count AS records, \
                        CAST(json_extract(progress_end_json, '$.start_byte') AS INTEGER) AS read_from, \
                        created_at, batch_id, rowid AS written \
                 FROM batches WHERE state = ? AND source_type = ? \
             ), latest AS ( \
                 SELECT batch_id, path, inode, end_byte, file_size, content, tail, mtime, ctime, born, prefix, resume, records, \
                        read_from, written, MAX(written) OVER (PARTITION BY path) AS last_written, \
                        ROW_NUMBER() OVER ( \
                            PARTITION BY path ORDER BY created_at DESC, batch_id DESC) AS rn \
                 FROM committed \
             ), again AS ( \
                 SELECT json_extract(progress_end_json, '$.path') AS path, \
                        CAST(progress_end_json -> '$.inode' AS TEXT) AS inode, \
                        CAST(json_extract(progress_end_json, '$.end_byte') AS INTEGER) AS end_byte \
                 FROM batches WHERE state IN (?, ?, ?) AND source_type = ? \
             ) \
             SELECT batch_id, path, inode, end_byte, file_size, content, tail, mtime, ctime, born, prefix, resume, records, \
                    read_from, written, \
                    CASE WHEN (path, inode, end_byte) IN (SELECT path, inode, end_byte FROM again) \
                           OR (path, inode, read_from) IN (SELECT path, inode, end_byte FROM again) \
                         THEN 1 ELSE 0 END AS beside_failed \
             FROM latest WHERE rn = 1 OR written = last_written ORDER BY path, rn",
        )
        .bind(BatchState::SourceCommitted.as_str())
        .bind(source_type.as_str())
        .bind(BatchState::Failed.as_str())
        .bind(BatchState::ReplayRequired.as_str())
        .bind(BatchState::Superseded.as_str())
        .bind(source_type.as_str())
        .fetch_all(&mut *read)
        .await
        .map_err(map_sqlx)?;
        cursors_of(&rows, false)
    }

    async fn committed_cursors_by_file(
        &self,
        source_type: SourceType,
    ) -> Result<Vec<CommittedCursor>, VtopError> {
        let mut cursors = Vec::new();
        self.for_each_committed_path(source_type, &mut |files| {
            cursors.extend(files);
            Ok(())
        })
        .await?;
        Ok(cursors)
    }

    async fn for_each_committed_path(
        &self,
        source_type: SourceType,
        visit: &mut CommittedPathVisitor<'_>,
    ) -> Result<(), VtopError> {
        // `committed_cursors`, partitioned by FILE (path and inode) instead of
        // by path (#621): the newest committed row of each file that has
        // lived at each path, the path's newest first.
        let mut read = self.positions_of(&source_type).await?;
        let mut rows = sqlx::query(
            "WITH committed AS ( \
                 SELECT json_extract(progress_end_json, '$.path') AS path, \
                        CAST(progress_end_json -> '$.inode' AS TEXT) AS inode, \
                        CAST(json_extract(progress_end_json, '$.end_byte') AS INTEGER) AS end_byte, \
                        CAST(json_extract(progress_end_json, '$.file_size') AS INTEGER) AS file_size, \
                        CAST(progress_end_json -> '$.content_fingerprint' AS TEXT) AS content, \
                        CAST(progress_end_json -> '$.tail_fingerprint' AS TEXT) AS tail, \
                        json_extract(progress_end_json, '$.mtime') AS mtime, \
                        CAST(json_extract(progress_end_json, '$.ctime') AS TEXT) AS ctime, \
                        CAST(json_extract(progress_end_json, '$.born') AS TEXT) AS born, \
                        CAST(progress_end_json -> '$.prefix_digest' AS TEXT) AS prefix, \
                        CAST(progress_end_json -> '$.resume' AS TEXT) AS resume, \
                        record_count AS records, \
                        CAST(json_extract(progress_end_json, '$.start_byte') AS INTEGER) AS read_from, \
                        created_at, batch_id, rowid AS written \
                 FROM batches WHERE state = ? AND source_type = ? \
             ), latest AS ( \
                 SELECT path, inode, end_byte, file_size, content, tail, mtime, ctime, born, prefix, resume, records, \
                        read_from, written, MAX(written) OVER (PARTITION BY path, inode) AS last_written, \
                        created_at, batch_id, ROW_NUMBER() OVER ( \
                            PARTITION BY path, inode ORDER BY created_at DESC, batch_id DESC) AS rn \
                 FROM committed \
             ), again AS ( \
                 SELECT json_extract(progress_end_json, '$.path') AS path, \
                        CAST(progress_end_json -> '$.inode' AS TEXT) AS inode, \
                        CAST(json_extract(progress_end_json, '$.end_byte') AS INTEGER) AS end_byte \
                 FROM batches WHERE state IN (?, ?, ?) AND source_type = ? \
             ) \
             SELECT batch_id, path, inode, end_byte, file_size, content, tail, mtime, ctime, born, prefix, resume, records, \
                    read_from, written, \
                    CASE WHEN (path, inode, end_byte) IN (SELECT path, inode, end_byte FROM again) \
                           OR (path, inode, read_from) IN (SELECT path, inode, end_byte FROM again) \
                         THEN 1 ELSE 0 END AS beside_failed \
             FROM latest WHERE rn = 1 OR written = last_written \
             ORDER BY path, created_at DESC, batch_id DESC",
        )
        .bind(BatchState::SourceCommitted.as_str())
        .bind(source_type.as_str())
        .bind(BatchState::Failed.as_str())
        .bind(BatchState::ReplayRequired.as_str())
        .bind(BatchState::Superseded.as_str())
        .bind(source_type.as_str())
        .fetch(&mut *read);
        // A path's rows are together (`ORDER BY path`), and which of its
        // files is the newest is known with the last of them.
        let mut of_path: Vec<sqlx::sqlite::SqliteRow> = Vec::new();
        loop {
            let row = rows.try_next().await.map_err(map_sqlx)?;
            let path =
                |row: &sqlx::sqlite::SqliteRow| Columns::of_batch(row)?.get::<String>("path");
            let ended = match (&row, of_path.first()) {
                (Some(row), Some(first)) => path(row)? != path(first)?,
                (row, _) => row.is_none(),
            };
            if ended {
                let files = cursors_of(&of_path, true)?;
                of_path.clear();
                if !files.is_empty() {
                    visit(files)?;
                }
            }
            match row {
                Some(row) => of_path.push(row),
                None => return Ok(()),
            }
        }
    }

    async fn for_each_replaced_content(
        &self,
        source_type: SourceType,
        visit: &mut ReplacedContentVisitor<'_>,
    ) -> Result<(), VtopError> {
        // Only what is compared goes through the sort. The markers are read
        // again for the few rows that are answered, by rowid: CROSS JOIN keeps
        // the order of the two tables.
        let mut rows = sqlx::query(
            "WITH committed AS ( \
                 SELECT json_extract(progress_end_json, '$.path') AS path, \
                        CAST(progress_end_json -> '$.inode' AS TEXT) AS inode, \
                        CAST(json_extract(progress_start_json, '$.start_byte') AS INTEGER) AS began, \
                        CAST(json_extract(progress_end_json, '$.end_byte') AS INTEGER) AS ended, \
                        created_at, batch_id, rowid AS written \
                 FROM batches WHERE state = ? AND source_type = ? \
                   AND progress_end_json -> '$.resume' IS NULL \
             ), followed AS ( \
                 SELECT written, ended, LEAD(began) OVER of_file AS next_began, \
                        LEAD(created_at) OVER of_file AS replaced_at \
                 FROM committed \
                 WINDOW of_file AS (PARTITION BY path, inode ORDER BY created_at, batch_id) \
             ) \
             SELECT b.batch_id AS batch_id, json_extract(b.progress_end_json, '$.path') AS path, \
                    CAST(b.progress_end_json -> '$.inode' AS TEXT) AS inode, \
                    f.ended AS end_byte, \
                    CAST(json_extract(b.progress_end_json, '$.file_size') AS INTEGER) AS file_size, \
                    CAST(b.progress_end_json -> '$.content_fingerprint' AS TEXT) AS content, \
                    CAST(b.progress_end_json -> '$.tail_fingerprint' AS TEXT) AS tail, \
                    CAST(b.progress_end_json -> '$.prefix_digest' AS TEXT) AS prefix, \
                    NULL AS resume, NULL AS mtime, NULL AS ctime, NULL AS born, NULL AS records, NULL AS read_from, \
                    NULL AS beside_failed, f.replaced_at AS replaced_at \
             FROM followed f CROSS JOIN batches b ON b.rowid = f.written \
             WHERE f.next_began < f.ended",
        )
        .bind(BatchState::SourceCommitted.as_str())
        .bind(source_type.as_str())
        .fetch(&self.pool);
        while let Some(row) = rows.try_next().await.map_err(map_sqlx)? {
            let (cursor, row) = (committed_cursor_of(&row)?, Columns::of_batch(&row)?);
            let (id, at) = (row.id().to_owned(), row.get("replaced_at")?);
            if let Some(replaced) = ReplacedContent::of(id, cursor, at) {
                visit(replaced)?;
            }
        }
        Ok(())
    }

    async fn for_each_file_range(
        &self,
        source_type: SourceType,
        paths: &[String],
        visit: &mut FileRangeVisitor<'_>,
    ) -> Result<(), VtopError> {
        let mut rows = sqlx::query(FILE_RANGES_SQL)
            .bind(source_type.as_str())
            .bind(serde_json::to_string(paths)?)
            .fetch(&self.pool);
        while let Some(row) = rows.try_next().await.map_err(map_sqlx)? {
            let row = Columns::of_batch(&row)?;
            visit(FileRange::from(FileRangeColumns {
                batch_id: row.id().to_owned(),
                path: row.get("source_name")?,
                inode: row.get("inode")?,
                start: row.get("began")?,
                end: row.get("ended")?,
                state: row.get("state")?,
                content: row.get("content")?,
                prefix: row.get("prefix")?,
            }))?;
        }
        Ok(())
    }

    async fn committed_over(
        &self,
        source_type: SourceType,
        path: &str,
        inode: u64,
        range: std::ops::Range<u64>,
        after: (&str, &str),
    ) -> Result<CommittedOver, VtopError> {
        let limits = CommittedLimits::OF_A_QUESTION;
        self.committed_over_within(source_type, path, inode, range, after, limits)
            .await
    }

    async fn newest_of_file(
        &self,
        source_type: SourceType,
        path: &str,
        inode: u64,
        from: Option<(&str, &str)>,
        limit: u32,
    ) -> Result<Newest, VtopError> {
        let few = FewWritten::OF_A_QUESTION;
        let newest = self.newest_of_file_with(&source_type, path, inode, from, limit, few);
        self.or_named(newest.await, &source_type).await
    }

    async fn files_of_a_path(
        &self,
        source_type: SourceType,
        path: &str,
        (below, above): (Option<&RowKey>, Option<&RowKey>),
        limit: u32,
    ) -> Result<PathPage, VtopError> {
        let answer = self
            .files_of_a_path_with(&source_type, path, (below, above), limit)
            .await;
        self.or_named(answer, &source_type).await
    }

    async fn is_committed_from(
        &self,
        source_type: SourceType,
        path: &str,
        inode: u64,
        at: u64,
    ) -> Result<bool, VtopError> {
        let answer = self
            .is_committed_from_with(&source_type, path, inode, at)
            .await;
        self.or_named(answer, &source_type).await
    }

    async fn list_incomplete_batches(&self) -> Result<Vec<BatchRecord>, VtopError> {
        let rows = sqlx::query(concat!(
            "SELECT ",
            batch_columns!(),
            " FROM batches WHERE state NOT IN (?, ?) ORDER BY created_at ASC"
        ))
        .bind(BatchState::SourceCommitted.as_str())
        .bind(BatchState::Superseded.as_str())
        .fetch_all(&self.pool)
        .await
        .map_err(map_sqlx)?;
        rows.into_iter().map(row_to_record).collect()
    }

    async fn list_incomplete_batches_of(
        &self,
        source_type: SourceType,
    ) -> Result<Vec<BatchRecord>, VtopError> {
        let rows = sqlx::query(OPEN_ROWS_OF_SOURCE_SQL)
            .bind(BatchState::SourceCommitted.as_str())
            .bind(BatchState::Superseded.as_str())
            .bind(source_type.as_str())
            .fetch_all(&self.pool)
            .await
            .map_err(map_sqlx)?;
        rows.into_iter().map(row_to_record).collect()
    }

    async fn list_failed_batches(&self) -> Result<Vec<BatchRecord>, VtopError> {
        self.query_records(
            concat!(
                "SELECT ",
                batch_columns!(),
                " FROM batches WHERE state = ? ORDER BY created_at ASC"
            ),
            Some(BatchState::Failed.as_str().to_string()),
        )
        .await
    }

    async fn committed_batches_with_digest(
        &self,
        source_type: SourceType,
        source_name: &str,
        object_sha256: &str,
    ) -> Result<Vec<BatchRecord>, VtopError> {
        let rows = sqlx::query(concat!(
            "SELECT ",
            batch_columns!(),
            " FROM batches WHERE source_type = ? AND source_name = ? AND state = ? \
             AND object_sha256 = ? ORDER BY created_at ASC, batch_id ASC"
        ))
        .bind(source_type.as_str())
        .bind(source_name)
        .bind(BatchState::SourceCommitted.as_str())
        .bind(object_sha256)
        .fetch_all(&self.pool)
        .await
        .map_err(map_sqlx)?;
        rows.into_iter().map(row_to_record).collect()
    }

    async fn committed_batches_of_path(
        &self,
        source_type: SourceType,
        path: &str,
        below: Option<(&str, &str)>,
        limit: u32,
    ) -> Result<Vec<BatchRecord>, VtopError> {
        let of = (BatchState::SourceCommitted, source_type, path);
        self.batches_of_path(of, below, limit).await
    }

    async fn superseded_batches_of_path(
        &self,
        source_type: SourceType,
        path: &str,
        below: Option<(&str, &str)>,
        limit: u32,
    ) -> Result<Vec<BatchRecord>, VtopError> {
        let of = (BatchState::Superseded, source_type, path);
        self.batches_of_path(of, below, limit).await
    }

    async fn was_made_before(&self, older: &str, newer: &str) -> Result<bool, VtopError> {
        sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM batches older, batches newer \
             WHERE older.batch_id = ? AND newer.batch_id = ? \
             AND older.created_at < newer.created_at AND older.rowid < newer.rowid)",
        )
        .bind(older)
        .bind(newer)
        .fetch_one(&self.pool)
        .await
        .map_err(map_sqlx)
    }

    async fn written_order(
        &self,
        batch_ids: &[String],
    ) -> Result<Option<std::collections::HashMap<String, i64>>, VtopError> {
        let rows: Vec<(String, i64)> = sqlx::query_as(
            "SELECT batch_id, rowid FROM batches \
             WHERE batch_id IN (SELECT value FROM json_each(?))",
        )
        .bind(serde_json::to_string(batch_ids)?)
        .fetch_all(&self.pool)
        .await
        .map_err(map_sqlx)?;
        Ok(Some(rows.into_iter().collect()))
    }

    async fn mark_failed(&self, batch_id: &str, message: &str) -> Result<(), VtopError> {
        let patch = BatchPatch {
            error_message: Some(message.to_string()),
            ..Default::default()
        };
        self.update_batch_state(batch_id, BatchState::Failed, &patch)
            .await
    }

    async fn mark_verified(
        &self,
        batch_id: &str,
        class: VerificationClass,
    ) -> Result<(), VtopError> {
        let patch = BatchPatch {
            verification_class: Some(class),
            ..Default::default()
        };
        self.update_batch_state(batch_id, BatchState::Verified, &patch)
            .await
    }

    async fn mark_source_committed(&self, batch_id: &str) -> Result<(), VtopError> {
        self.update_batch_state(
            batch_id,
            BatchState::SourceCommitted,
            &BatchPatch::default(),
        )
        .await
    }

    async fn prune_committed_history(
        &self,
        older_than: &str,
        limit: u32,
    ) -> Result<u64, VtopError> {
        let result = sqlx::query(prune_committed_sql!())
            .bind(BatchState::SourceCommitted.as_str())
            .bind(older_than)
            .bind(limit)
            .bind(BatchState::Superseded.as_str())
            .execute(&self.pool)
            .await
            .map_err(map_sqlx)?;
        let deleted = result.rows_affected();
        self.reclaim_after_prune(deleted).await;
        Ok(deleted)
    }

    async fn prune_candidates(
        &self,
        older_than: &str,
        limit: u32,
    ) -> Result<Vec<BatchRecord>, VtopError> {
        let rows = sqlx::query(prune_candidates_sql!())
            .bind(BatchState::SourceCommitted.as_str())
            .bind(older_than)
            .bind(limit)
            .bind(BatchState::Superseded.as_str())
            .fetch_all(&self.pool)
            .await
            .map_err(map_sqlx)?;
        rows.into_iter().map(row_to_record).collect()
    }

    async fn prune_listed(&self, older_than: &str, batch_ids: &[String]) -> Result<u64, VtopError> {
        if batch_ids.is_empty() {
            // A pass with nothing to delete still returns what earlier
            // prunes left on the freelist (review of #972).
            self.reclaim_after_prune(0).await;
            return Ok(0);
        }
        let result = sqlx::query(prune_listed_sql!())
            .bind(BatchState::SourceCommitted.as_str())
            .bind(older_than)
            .bind(serde_json::to_string(batch_ids)?)
            .bind(BatchState::Superseded.as_str())
            .execute(&self.pool)
            .await
            .map_err(map_sqlx)?;
        let deleted = result.rows_affected();
        self.reclaim_after_prune(deleted).await;
        Ok(deleted)
    }

    async fn append_audit(
        &self,
        row: &AuditInsert,
        keyring: &vtop_core::manifest::ManifestKeyring,
    ) -> Result<AuditRow, VtopError> {
        // Through the synchronous=FULL connection: the row is on disk before
        // the action it records runs. BEGIN IMMEDIATE takes the write lock
        // before the last link is read, so two writers (two vtopctl runs)
        // cannot both chain to the same row.
        //
        // A transaction sqlx tracks (review of #705): dropped before COMMIT -
        // a deadline that expired, a COMMIT that failed - it rolls back, so
        // the pooled connection never goes back holding the write lock.
        let mut tx = self
            .durable
            .begin_with("BEGIN IMMEDIATE")
            .await
            .map_err(map_sqlx)?;
        let stored = append_audit_in(&mut tx, row, keyring).await?;
        tx.commit().await.map_err(map_sqlx)?;
        Ok(stored)
    }

    async fn list_audit(&self, after_seq: i64, limit: u32) -> Result<Vec<AuditRow>, VtopError> {
        let rows = sqlx::query(concat!(
            "SELECT ",
            audit_columns!(),
            " FROM audit_events WHERE seq > ? ORDER BY seq LIMIT ?"
        ))
        .bind(after_seq)
        .bind(i64::from(limit))
        .fetch_all(&self.pool)
        .await
        .map_err(map_sqlx)?;
        rows.iter().map(row_to_audit).collect()
    }
}

async fn append_audit_in(
    conn: &mut sqlx::SqliteConnection,
    row: &AuditInsert,
    keyring: &vtop_core::manifest::ManifestKeyring,
) -> Result<AuditRow, VtopError> {
    let last = sqlx::query("SELECT seq, hash FROM audit_events ORDER BY seq DESC LIMIT 1")
        .fetch_optional(&mut *conn)
        .await
        .map_err(map_sqlx)?;
    let previous: Option<String> = match &last {
        Some(last) => Some(Columns::of_audit_event(last)?.get("hash")?),
        None => None,
    };
    let (hash, chain) = crate::audit::link_for(previous.as_deref(), &row.record, keyring);
    let seq: i64 = sqlx::query_scalar(
        "INSERT INTO audit_events (audit_id, time, action, outcome, actor, target, \
         audit_version, record, prev_hash, hash, chain) \
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) RETURNING seq",
    )
    .bind(&row.audit_id)
    .bind(&row.time)
    .bind(&row.action)
    .bind(&row.outcome)
    .bind(&row.actor)
    .bind(&row.target)
    .bind(row.audit_version)
    .bind(&row.record)
    .bind(&previous)
    .bind(&hash)
    .bind(&chain)
    .fetch_one(&mut *conn)
    .await
    .map_err(map_sqlx)?;
    Ok(AuditRow {
        seq,
        audit_id: row.audit_id.clone(),
        time: row.time.clone(),
        action: row.action.clone(),
        outcome: row.outcome.clone(),
        actor: row.actor.clone(),
        target: row.target.clone(),
        audit_version: row.audit_version,
        record: row.record.clone(),
        prev_hash: previous,
        hash,
        chain,
    })
}

fn row_to_audit(row: &sqlx::sqlite::SqliteRow) -> Result<AuditRow, VtopError> {
    let row = Columns::of_audit_event(row)?;
    Ok(AuditRow {
        seq: row.get("seq")?,
        audit_id: row.get("audit_id")?,
        time: row.get("time")?,
        action: row.get("action")?,
        outcome: row.get("outcome")?,
        actor: row.get("actor")?,
        target: row.get("target")?,
        audit_version: row.get("audit_version")?,
        record: row.get("record")?,
        prev_hash: row.get("prev_hash")?,
        hash: row.get("hash")?,
        chain: row.get("chain")?,
    })
}

/// Create the schema, or bring an older one up to date: idempotent, and run
/// on every open. See [`SqliteStateStore::connect`] for why it runs on one
/// connection. Takes the one-way `steps` on a new file, or on any file under
/// [`Opening::Migrate`]; an ordinary open of an existing file below them is
/// refused, and the transaction rolled back, so it changes nothing.
///
/// One `BEGIN IMMEDIATE` transaction from the version check to the version
/// write (review of #664): it takes the write lock before reading the
/// version, so a newer release raising the version at the same moment is
/// either seen and refused, or waits; this release never writes its version
/// over a newer one.
async fn migrate(
    conn: &mut sqlx::SqliteConnection,
    opening: Opening,
    steps: &[OneWayStep],
) -> Result<(), VtopError> {
    sqlx::raw_sql("BEGIN IMMEDIATE")
        .execute(&mut *conn)
        .await
        .map_err(map_sqlx)?;
    let added = match migrate_in_transaction(&mut *conn, opening, steps).await {
        Ok(added) => added,
        Err(e) => {
            // The refusal or failure is the error reported; a failed
            // rollback adds nothing to it, and the connection is closed.
            let _ = sqlx::raw_sql("ROLLBACK").execute(&mut *conn).await;
            return Err(e);
        }
    };
    sqlx::raw_sql("COMMIT")
        .execute(&mut *conn)
        .await
        .map_err(map_sqlx)?;
    for step in &added.steps {
        tracing::warn!(
            backend = "SQLite",
            schema_version = step.version,
            "state store: took the one-way step to SQLite ledger schema version {} ({}). A \
             release whose newest version is lower now refuses this file; going back means \
             restoring a backup taken before the step",
            step.version,
            step.what
        );
    }
    if added.verification_class || added.sealed_at {
        // Counted after the commit, and best effort: the columns are there
        // either way, and a failed count must not fail the open.
        let rows = sqlx::query_scalar::<_, i64>("SELECT count(*) FROM batches")
            .fetch_one(&mut *conn)
            .await
            .map_err(|e| e.to_string());
        if added.verification_class {
            match &rows {
                Ok(rows) => crate::models::log_class_column_added("SQLite", *rows),
                Err(e) => crate::models::log_class_column_added_uncounted("SQLite", e),
            }
        }
        if added.sealed_at {
            match &rows {
                Ok(rows) => crate::models::log_sealed_at_column_added("SQLite", *rows),
                Err(e) => crate::models::log_sealed_at_column_added_uncounted("SQLite", e),
            }
        }
    }
    Ok(())
}

/// The columns a run of [`migrate`] added to a `batches` table that already
/// existed: a new table is created with them, and the operator is told only
/// about rows left without a value.
#[derive(Default)]
struct AddedColumns {
    verification_class: bool,
    sealed_at: bool,
    /// The one-way steps taken on a file that already held a ledger.
    steps: Vec<OneWayStep>,
}

/// [`migrate`]'s statements, in its transaction.
async fn migrate_in_transaction(
    conn: &mut sqlx::SqliteConnection,
    opening: Opening,
    steps: &[OneWayStep],
) -> Result<AddedColumns, VtopError> {
    let mut added = AddedColumns::default();
    let newest = newest_version(steps);
    // A file a newer release has opened is left alone (#664): see
    // SQLITE_SCHEMA_VERSION.
    let version: i64 = sqlx::query_scalar("PRAGMA user_version")
        .fetch_one(&mut *conn)
        .await
        .map_err(map_sqlx)?;
    if version > newest {
        return Err(VtopError::State(format!(
            "SQLite state-store schema version {version} (the ledger file's PRAGMA user_version) \
             is newer than this release supports (newest {newest}): a newer release has \
             migrated this file. Nothing was started or changed. Run that release or a later \
             one; downgrade is not supported"
        )));
    }
    // A file with no ledger in it yet: no release has written it, so it is
    // created at the newest version and no step is one-way for it.
    let fresh: bool = sqlx::query_scalar(
        "SELECT NOT EXISTS (SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'batches')",
    )
    .fetch_one(&mut *conn)
    .await
    .map_err(map_sqlx)?;
    // Execute each statement in the schema script.
    for stmt in SCHEMA.split(';') {
        let stmt = stmt.trim();
        if stmt.is_empty() {
            continue;
        }
        sqlx::query(stmt)
            .execute(&mut *conn)
            .await
            .map_err(map_sqlx)?;
    }
    // Pre-#93 databases lack the ownership columns; SQLite has no IF NOT
    // EXISTS for columns, so ONLY the duplicate-column error is ignored -
    // any other failure (locked file, corruption) must surface now, not as
    // a missing-column error on the first batch write.
    for stmt in [
        "ALTER TABLE batches ADD COLUMN owner TEXT",
        "ALTER TABLE batches ADD COLUMN lease_expires_at TEXT",
        "ALTER TABLE batches ADD COLUMN object_size_bytes INTEGER",
        "ALTER TABLE batches ADD COLUMN manifest_version_id TEXT",
        // The claim fence (#557): every claim bumps it; a writer holding an
        // older generation is refused.
        "ALTER TABLE batches ADD COLUMN claim_gen INTEGER NOT NULL DEFAULT 0",
        // The class of verification a VERIFIED row passed (#664). NULL on
        // every row from before it: unknown, decided as those rows always
        // were. An older binary opening this file ignores the column: it
        // reads rows by column name and never writes it.
        "ALTER TABLE batches ADD COLUMN verification_class TEXT",
        // The instant the batch's contents were fixed (#626), recorded with
        // the row's first write; a replay reads it back to file its object
        // under the same hour. NULL on every row from before it: such a
        // replay is filed under the hour it runs in, as it always was.
        "ALTER TABLE batches ADD COLUMN sealed_at TEXT",
    ] {
        match sqlx::raw_sql(stmt).execute(&mut *conn).await {
            Err(e) if !e.to_string().contains("duplicate column name") => {
                return Err(map_sqlx(e));
            }
            Err(_) => {}
            // Added to a table that already existed: a new table is created
            // with the column, and this ALTER finds it there.
            Ok(_) if stmt.contains("verification_class") => added.verification_class = true,
            Ok(_) if stmt.contains("sealed_at") => added.sealed_at = true,
            Ok(_) => {}
        }
    }
    // A row is born only as batching (#625), in the database too, so a
    // write that skips save_batch_state cannot create one born verified.
    // A trigger, not a CHECK: an existing table gains it without a
    // rebuild. Run apart from SCHEMA, whose split on ';' would cut the
    // trigger body. Every release inserts only batching, so an older
    // binary opening this file is unaffected.
    sqlx::raw_sql(
        "CREATE TRIGGER IF NOT EXISTS trg_batches_insert_as_batching \
         BEFORE INSERT ON batches WHEN NEW.state <> 'batching' \
         BEGIN SELECT RAISE(ABORT, 'a batch must be inserted as batching'); END",
    )
    .execute(&mut *conn)
    .await
    .map_err(map_sqlx)?;
    // The audit table is append only (#694): an outcome is a second row,
    // never an update of the attempt. Anyone who can write this file can
    // drop the triggers; the chain is what shows that.
    for trigger in [
        "CREATE TRIGGER IF NOT EXISTS trg_audit_events_no_update \
         BEFORE UPDATE ON audit_events \
         BEGIN SELECT RAISE(ABORT, 'audit_events is append-only'); END",
        "CREATE TRIGGER IF NOT EXISTS trg_audit_events_no_delete \
         BEFORE DELETE ON audit_events \
         BEGIN SELECT RAISE(ABORT, 'audit_events is append-only'); END",
    ] {
        sqlx::raw_sql(trigger)
            .execute(&mut *conn)
            .await
            .map_err(map_sqlx)?;
    }
    // SQLITE_OPEN_VERSION, which `the_one_way_steps_follow_the_open_version`
    // holds at 1.
    if version < SQLITE_OPEN_VERSION {
        sqlx::raw_sql("PRAGMA user_version = 1")
            .execute(&mut *conn)
            .await
            .map_err(map_sqlx)?;
    }
    let pending: Vec<&OneWayStep> = steps.iter().filter(|s| s.version > version).collect();
    if let Some(first) = pending.first() {
        if opening == Opening::Open && !fresh {
            // Rolled back by the caller: the additive statements above are
            // undone with the rest, so a refused open changes nothing.
            return Err(VtopError::State(format!(
                "SQLite state-store schema version {version} (the ledger file's PRAGMA \
                 user_version) is older than this release needs ({newest}): the step to version \
                 {} ({}) is one-way, and a release whose newest version is lower refuses the \
                 file after it. Nothing was started or changed. Back up the ledger file, then run \
                 `vtopctl migrate --config <path>` to take the step, or keep running the release \
                 that wrote it",
                first.version, first.what
            )));
        }
        for step in pending {
            sqlx::raw_sql(step.sql)
                .execute(&mut *conn)
                .await
                .map_err(map_sqlx)?;
            // An integer from this file's own step list; a PRAGMA takes no
            // bound parameter.
            sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
                "PRAGMA user_version = {}",
                step.version
            )))
            .execute(&mut *conn)
            .await
            .map_err(map_sqlx)?;
            if !fresh {
                added.steps.push(*step);
            }
        }
    }
    Ok(added)
}

/// Create a new database file readable and writable by its owner only
/// (#733), before SQLite would create it under the process umask (normally
/// `0644`). SQLite gives the `-wal` and `-shm` files the database file's
/// mode, so a new ledger is owner-only throughout. An empty file is a valid
/// new database. An existing file is left as it is: the engine checks its
/// mode at startup and refuses rather than changing it. Any other failure
/// (a missing directory, say) is left for SQLite to report when it opens the
/// same path.
fn create_owner_only(path: &std::path::Path) {
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        // A symlink whose target does not exist yet (review): `create_new`
        // refuses the link itself, and SQLite would then create the target
        // under the umask. Create the target the link names instead.
        let mut target = path.to_path_buf();
        for _ in 0..40 {
            match std::fs::read_link(&target) {
                Ok(next) => {
                    target = match target.parent() {
                        Some(parent) if next.is_relative() => parent.join(next),
                        _ => next,
                    }
                }
                Err(_) => break,
            }
        }
        let _ = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&target);
    }
    #[cfg(not(unix))]
    let _ = path;
}

fn is_in_memory(conn_str: &str) -> bool {
    conn_str == "sqlite::memory:" || conn_str == ":memory:"
}

fn parse_sqlite_opts(conn_str: &str) -> Result<SqliteConnectOptions, VtopError> {
    // Accept "sqlite::memory:", "sqlite://path", "sqlite:path", or a bare path.
    let opts = if is_in_memory(conn_str) {
        SqliteConnectOptions::from_str("sqlite::memory:").map_err(map_sqlx)?
    } else {
        let path = conn_str
            .strip_prefix("sqlite://")
            .or_else(|| conn_str.strip_prefix("sqlite:"))
            .unwrap_or(conn_str);
        // WAL + synchronous=NORMAL. The default (rollback journal, FULL)
        // fsyncs twice per transaction, and the ledger writes ~8 transactions
        // per batch — measured at 54% of total batch time under backlog (#87).
        //
        // NORMAL in WAL syncs at checkpoints only, so a power loss can lose
        // every commit since the last one (never corrupt the DB). Losing a
        // ledger tail rolls batches back to an EARLIER state, which is safe:
        // a pre-verified row replays its range, and source progress still
        // advances only after verification. But it is not cheap: a file
        // source resumes from the newest committed row that survived, and
        // every range committed after it is read and archived again under a
        // new key (#626). So VERIFIED and SOURCE_COMMITTED are written through
        // a second connection at FULL (`writer_for`): one WAL sync each, and
        // a lost tail can then hold only the batches still in flight.
        SqliteConnectOptions::new()
            .filename(path)
            .create_if_missing(true)
            .journal_mode(sqlx::sqlite::SqliteJournalMode::Wal)
            .synchronous(sqlx::sqlite::SqliteSynchronous::Normal)
            .pragma("journal_size_limit", WAL_SIZE_LIMIT_BYTES)
    };
    Ok(opts.busy_timeout(std::time::Duration::from_secs(10)))
}

/// The options of the connection that opens a ledger file first and
/// migrates it: `opts`, plus `auto_vacuum = INCREMENTAL` when the file is
/// new (#726), so a prune can give pages back ([`RETURN_FREED_PAGES`]).
///
/// The mode is part of the file's header, which SQLite writes when it
/// creates the first table: the pragma must run before anything is written,
/// and sqlx runs it ahead of `journal_mode` (switching a new file to WAL
/// writes its header). On a file that has tables SQLite reads the mode from
/// the header and ignores the pragma, so an existing ledger keeps the mode
/// it was created with (`NONE`, for every ledger an earlier release made);
/// only `VACUUM` converts one, which this code never runs. Every SQLite
/// release since 3.4 (2007, which added incremental vacuum) reads either
/// mode, and a release that never runs
/// `incremental_vacuum` writes an INCREMENTAL file as it writes any other:
/// freed pages wait on the freelist for reuse.
///
/// Only here, not on every connection: on a file already in INCREMENTAL
/// mode the pragma is a write transaction of its own (it stores the mode
/// again, and the change counter moves), which would take the write lock
/// once per pool connection opened, and fail on a file opened read only.
/// "New" is a file that is missing or empty (`create_owner_only` creates it
/// empty). An empty file whose content is still only in a WAL left by a
/// crash is not misread: SQLite takes the mode from the header the WAL holds.
fn ledger_creation_opts(
    opts: &SqliteConnectOptions,
    file: Option<&std::path::Path>,
) -> SqliteConnectOptions {
    let new = file.is_some_and(|file| {
        std::fs::metadata(file)
            .map(|m| m.len() == 0)
            .unwrap_or(true)
    });
    if new {
        opts.clone()
            .auto_vacuum(sqlx::sqlite::SqliteAutoVacuum::Incremental)
    } else {
        opts.clone()
    }
}

/// The row as a record.
fn row_to_record(row: sqlx::sqlite::SqliteRow) -> Result<BatchRecord, VtopError> {
    columns::batch_record(&row)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_battery;
    use sqlx::Row;
    use vtop_core::types::ProgressMarker;

    /// Close every connection of a store, so that its next request opens one,
    /// as it does when they have aged. A connection that was just used is
    /// back in its pool a moment later.
    async fn close_connections(store: &SqliteStateStore) {
        for pool in [&store.pool, &store.durable] {
            while pool.size() > 0 {
                match pool.try_acquire() {
                    Some(conn) => conn.close().await.unwrap(),
                    None => tokio::time::sleep(std::time::Duration::from_millis(1)).await,
                }
            }
        }
    }

    /// A start reads every open row at once, so one damaged row ends it. The
    /// error has to say which one, for each column that is decoded.
    #[tokio::test]
    async fn a_row_that_cannot_be_read_is_named() {
        let dir = tempfile::tempdir().unwrap();
        let url = format!("sqlite://{}", dir.path().join("state.db").display());
        let store = SqliteStateStore::connect(&url).await.unwrap();
        for id in ["whole", "damaged"] {
            let row = test_battery::sample_record(id);
            store.save_batch_state(&row).await.unwrap();
        }
        for (column, value) in [
            ("progress_start_json", "{the value"),
            ("progress_end_json", "\"the value\""),
            // These are words of a release, and are printed.
            ("state", "HALF_DONE"),
            ("source_type", "pigeon"),
            ("format", "smoke"),
        ] {
            let read = format!("SELECT {column} FROM batches WHERE batch_id = 'damaged'");
            let was: String = sqlx::query_scalar(sqlx::AssertSqlSafe(read))
                .fetch_one(&store.pool)
                .await
                .unwrap();
            let set = format!("UPDATE batches SET {column} = ? WHERE batch_id = 'damaged'");
            let set = |to: String| {
                sqlx::query(sqlx::AssertSqlSafe(set.clone()))
                    .bind(to)
                    .execute(&store.pool)
            };
            set(value.to_owned()).await.unwrap();
            let now = "2026-01-01T00:00:00Z";
            let error = store
                .claim_incomplete_batches("e", now, now)
                .await
                .unwrap_err()
                .to_string();
            let named =
                format!("ledger row damaged cannot be read: table batches, column {column}: ");
            assert!(error.contains(&named), "{column}: {error}");
            assert!(!error.contains("the value"), "{error}");
            assert_eq!(error.contains(value), !value.contains("the value"));
            set(was).await.unwrap();
        }
    }

    /// The ledger is moved away under a running process, and its pools open a
    /// connection after that. Reads and writes fail and say that the file
    /// cannot be opened, nothing is created in its place, and the ledger is
    /// used again once it is back. So it is for every way to write its path,
    /// `mode=rwc` included, which SQLite refuses on a connection that may not
    /// create: with it, the pools would not open at all.
    #[tokio::test]
    async fn a_new_connection_does_not_create_a_ledger_that_was_moved_away() {
        for (spelling, file) in [
            ("sqlite://DIR/state.db", "state.db"),
            ("sqlite:DIR/state.db", "state.db"),
            ("DIR/state.db", "state.db"),
            ("DIR/state.db?mode=rwc", "state.db?mode=rwc"),
            ("file:DIR/state.db?mode=rwc", "state.db"),
            ("sqlite:file:DIR/state.db?mode=rwc", "state.db"),
            ("sqlite:file:DIR/state.db?mode=rw", "state.db"),
            ("sqlite:file://DIR/a%20b.db?cache=private", "a b.db"),
            (
                "sqlite:file://localhostDIR/state.db?cache=private&m%6Fde=rwc&mode=rwc#part",
                "state.db",
            ),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let conn = spelling.replace("DIR", dir.path().to_str().unwrap());
            moved_away_and_back(&conn, &dir.path().join(file)).await;
        }
    }

    async fn moved_away_and_back(conn: &str, db: &std::path::Path) {
        let away = db.with_file_name("away.db");
        let row = test_battery::sample_record("b-moved");
        let first = SqliteStateStore::connect(conn)
            .await
            .unwrap_or_else(|e| panic!("{conn}: {e}"));
        first.save_batch_state(&row).await.unwrap();
        close_connections(&first).await;
        drop(first);
        assert!(db.exists(), "{conn} is not at {}", db.display());

        // The next start, and connections opened after it.
        let store = SqliteStateStore::connect(conn).await.unwrap();
        close_connections(&store).await;
        assert_eq!(store.list_batches().await.unwrap().len(), 1, "{conn}");
        close_connections(&store).await;
        std::fs::rename(db, &away).unwrap();

        let new = test_battery::sample_record("b-new");
        for (what, error) in [
            ("a read", store.list_batches().await.unwrap_err()),
            ("a write", store.save_batch_state(&new).await.unwrap_err()),
            (
                "a synced write",
                store.execute_raw("DELETE FROM batches").await.unwrap_err(),
            ),
        ] {
            let error = error.to_string();
            assert!(
                error.contains("unable to open database file"),
                "{conn}: {what}: {error}"
            );
        }
        assert!(!db.exists(), "{conn}: an empty ledger was created");

        std::fs::rename(&away, db).unwrap();
        let rows = store.list_batches().await.unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].batch_id, "b-moved");
    }

    /// #733: a new ledger is owner-only, and so are the `-wal` and `-shm`
    /// files SQLite creates beside it, whatever the umask lets through; an
    /// existing file keeps its mode (the engine refuses it at startup rather
    /// than change it behind the operator's back).
    #[cfg(unix)]
    #[tokio::test]
    async fn a_new_ledger_and_its_wal_and_shm_are_created_owner_only() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("new.db");
        let store = SqliteStateStore::connect(&format!("sqlite://{}", db.display()))
            .await
            .unwrap();
        store
            .save_batch_state(&test_battery::sample_record("b-733"))
            .await
            .unwrap();
        for suffix in ["", "-wal", "-shm"] {
            let path = format!("{}{suffix}", db.display());
            let mode = std::fs::metadata(&path).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o600, "{path} was created {mode:04o}");
        }
        drop(store);

        let old = dir.path().join("old.db");
        std::fs::write(&old, "").unwrap();
        std::fs::set_permissions(&old, std::fs::Permissions::from_mode(0o644)).unwrap();
        SqliteStateStore::connect(&format!("sqlite://{}", old.display()))
            .await
            .unwrap();
        let mode = std::fs::metadata(&old).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o644, "an existing file's mode was changed");

        // A `file:` URI is created owner-only at the path it names, and no
        // file named after the URI text appears in the working directory.
        let uri = dir.path().join("uri.db");
        SqliteStateStore::connect(&format!("sqlite:file:{}?cache=private", uri.display()))
            .await
            .unwrap();
        let mode = std::fs::metadata(&uri).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600, "{} was created {mode:04o}", uri.display());
        let stray = std::fs::read_dir(".")
            .unwrap()
            .filter_map(|e| e.ok())
            .filter(|e| e.file_name().to_string_lossy().starts_with("file:"))
            .count();
        assert_eq!(stray, 0, "a file named after the URI text was created");

        // A symlink to a ledger that does not exist yet: the target is
        // created owner-only, not by SQLite under the umask (review).
        let target = dir.path().join("target.db");
        let link = dir.path().join("link.db");
        std::os::unix::fs::symlink("target.db", &link).unwrap();
        SqliteStateStore::connect(&format!("sqlite://{}", link.display()))
            .await
            .unwrap();
        let mode = std::fs::metadata(&target).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600, "the link's target was created {mode:04o}");
    }

    /// A transition whose conditional write keeps matching no row while this
    /// process still holds the claim (another writer moving the row between
    /// the read and the write, every time) is retried `MAX_CONFLICT_RETRIES`
    /// times with a pause that grows by 5 ms each attempt, then refused with
    /// the count: never reported as a lost claim, never retried forever
    /// (#729, surviving mutants of the retry loop).
    #[tokio::test]
    async fn a_conflict_that_never_clears_is_retried_with_a_growing_pause_then_refused() {
        let dir = tempfile::tempdir().unwrap();
        let url = format!("sqlite://{}", dir.path().join("conflict.db").display());
        let store = SqliteStateStore::connect(&url).await.unwrap();
        store
            .save_batch_state(&test_battery::sample_record("b-conflict"))
            .await
            .unwrap();
        // Every UPDATE of a row is skipped and counts no row, which is what
        // the store sees when the row's state moved under its write.
        store
            .execute_raw(
                "CREATE TRIGGER t_conflict BEFORE UPDATE ON batches \
                 BEGIN SELECT RAISE(IGNORE); END",
            )
            .await
            .unwrap();
        let started = std::time::Instant::now();
        let result = tokio::time::timeout(
            std::time::Duration::from_secs(30),
            store.update_batch_state("b-conflict", BatchState::Failed, &BatchPatch::default()),
        )
        .await
        .expect("the conflict was retried without end");
        let elapsed = started.elapsed();
        let message = result.unwrap_err().to_string();
        let attempts = MAX_CONFLICT_RETRIES + 1;
        assert!(
            message.contains(&format!("after {attempts} attempts")),
            "{message}"
        );
        // 5 ms, 10 ms, ... before each retry: at least 5 * (1 + ... + MAX).
        let floor = 5 * u64::from(MAX_CONFLICT_RETRIES * (MAX_CONFLICT_RETRIES + 1) / 2);
        assert!(
            elapsed >= std::time::Duration::from_millis(floor),
            "retried after {elapsed:?}, under the {floor} ms the growing pause adds up to"
        );
        assert_eq!(
            store.get_state("b-conflict").await.unwrap(),
            BatchState::Batching,
            "the refused write changed the row"
        );
    }

    /// The test-only raw SQL hook reports a statement SQLite refuses; a test
    /// that installs a trigger through it would otherwise pass on a trigger
    /// that never existed.
    #[tokio::test]
    async fn rows_created_together_come_in_one_order_from_every_read() {
        // #736: list-batches reads the ids first and the audit streams the
        // rows; both must keep the order `list_batches` gives, ties included.
        let dir = tempfile::tempdir().unwrap();
        let url = format!("sqlite://{}", dir.path().join("ties.db").display());
        let store = SqliteStateStore::connect(&url).await.unwrap();
        for i in 0..500 {
            // Ids that do not ascend with the insertion, five instants.
            let mut row = test_battery::sample_record(&format!("tie-{:03}", (i * 263) % 500));
            row.created_at = format!("2026-01-01T00:00:0{}.000000000+00:00", i % 5);
            store.save_batch_state(&row).await.unwrap();
        }
        let ids = |rows: Vec<BatchRecord>| -> Vec<String> {
            rows.into_iter().map(|row| row.batch_id).collect()
        };
        let list = ids(store.list_batches().await.unwrap());
        assert_eq!(list.len(), 500);
        assert_eq!(store.batch_ids_newest_first().await.unwrap(), list);
        let mut rows = Vec::new();
        store
            .for_each_batch(&mut |row| {
                rows.push(row);
                Ok(())
            })
            .await
            .unwrap();
        assert_eq!(ids(rows), list);
    }

    #[tokio::test]
    async fn a_read_of_every_row_is_one_instant() {
        let dir = tempfile::tempdir().unwrap();
        let url = format!("sqlite://{}", dir.path().join("instant.db").display());
        let store = SqliteStateStore::connect(&url).await.unwrap();
        test_battery::seed_an_instant(&store).await;
        let mut change = || {
            let url = url.clone();
            std::thread::spawn(move || {
                tokio::runtime::Runtime::new().unwrap().block_on(async {
                    let other = SqliteStateStore::connect(&url).await.unwrap();
                    other
                        .execute_raw("DELETE FROM batches WHERE batch_id = 'instant-0'")
                        .await
                        .unwrap();
                    other
                        .execute_raw(
                            "UPDATE batches SET state = 'failed' WHERE batch_id = 'instant-1'",
                        )
                        .await
                        .unwrap();
                    other
                        .save_batch_state(&test_battery::sample_record("instant-new"))
                        .await
                        .unwrap();
                });
            })
            .join()
            .unwrap();
        };
        test_battery::a_read_of_every_row_is_one_instant(&store, &mut change).await;
    }

    /// A release before v0.12.7 stamped a row with a clock that can have been set
    /// back. The order the rows were written in says otherwise, so there is none.
    #[tokio::test]
    async fn two_rows_that_the_ledgers_orders_disagree_on_have_no_order() {
        let store = SqliteStateStore::connect("sqlite::memory:").await.unwrap();
        for (id, second) in [("first", 2), ("second", 1)] {
            let mut row = crate::test_battery::sample_record(id);
            row.created_at = format!("2026-01-01T00:00:{second:02}.000000000+00:00");
            store.save_batch_state(&row).await.unwrap();
        }
        assert!(!store.was_made_before("first", "second").await.unwrap());
        assert!(!store.was_made_before("second", "first").await.unwrap());
    }

    #[tokio::test]
    async fn execute_raw_reports_a_statement_sqlite_refuses() {
        let store = SqliteStateStore::connect("sqlite::memory:").await.unwrap();
        assert!(store.execute_raw("NOT A STATEMENT").await.is_err());
        store.execute_raw("SELECT 1").await.unwrap();
    }

    /// #557: two handles on one database file stand for two engines.
    #[tokio::test]
    async fn sqlite_fences_an_engine_that_lost_its_claim() {
        let dir = tempfile::tempdir().unwrap();
        let url = format!("sqlite://{}", dir.path().join("fence.db").display());
        let a = SqliteStateStore::connect(&url).await.unwrap();
        let b = SqliteStateStore::connect(&url).await.unwrap();
        test_battery::run_fencing_battery(&a, &b).await;
    }

    /// A process holds a fence token while it may still write the batch, and
    /// writes nothing it holds no token for (review of #569):
    /// - FAILED keeps the token: recovery writes REPLAY_REQUIRED over it next,
    ///   and an engine sharing this one's owner name can claim the row in
    ///   between. Released at FAILED, that write went through unfenced.
    /// - REPLAY_REQUIRED releases it.
    /// - A lost claim keeps it: it is what keeps the stalled writer fenced.
    /// - A row this process never created or claimed is refused.
    #[tokio::test]
    async fn fence_tokens_are_kept_while_the_batch_can_still_be_written() {
        let dir = tempfile::tempdir().unwrap();
        let url = format!("sqlite://{}", dir.path().join("tokens.db").display());
        let a = SqliteStateStore::connect(&url).await.unwrap();
        let b = SqliteStateStore::connect(&url).await.unwrap();
        let patch = BatchPatch::default();
        let record = |id: &str| {
            let mut rec = test_battery::sample_record(id);
            rec.owner = Some("engine-a".into());
            rec.lease_expires_at = Some("2100-01-01T00:00:00+00:00".into());
            rec
        };
        let claim_as_engine_a = || {
            b.claim_incomplete_batches(
                "engine-a",
                "2050-01-01T00:00:00+00:00",
                "2100-01-01T00:00:00+00:00",
            )
        };

        // FAILED then REPLAY_REQUIRED, uncontended: the token spans both.
        a.save_batch_state(&record("tok-handoff")).await.unwrap();
        a.mark_failed("tok-handoff", "upload failed").await.unwrap();
        assert_eq!(a.fence.held("tok-handoff"), Some(0));
        a.update_batch_state("tok-handoff", BatchState::ReplayRequired, &patch)
            .await
            .unwrap();
        assert_eq!(a.fence.held("tok-handoff"), None);

        // FAILED, then an engine under the same name claims the row, then the
        // first writes REPLAY_REQUIRED: refused, and the row is left as the
        // new claimant has it.
        a.save_batch_state(&record("tok-race")).await.unwrap();
        a.mark_failed("tok-race", "upload failed").await.unwrap();
        let claimed = claim_as_engine_a().await.unwrap();
        assert!(claimed.iter().any(|r| r.batch_id == "tok-race"));
        let refused = a
            .update_batch_state("tok-race", BatchState::ReplayRequired, &patch)
            .await;
        assert!(
            refused
                .as_ref()
                .is_err_and(|e| e.to_string().contains("claimed by another engine")),
            "the handoff write went through over the new claim: {refused:?}"
        );
        assert_eq!(
            a.get_batch("tok-race").await.unwrap().unwrap().state,
            BatchState::Failed
        );
        assert_eq!(
            a.fence.held("tok-race"),
            Some(0),
            "kept: the stale writer's next attempt must be refused too"
        );

        // A row this process never created or claimed is not written at all.
        let c = SqliteStateStore::connect(&url).await.unwrap();
        let refused = c
            .update_batch_state("tok-race", BatchState::ReplayRequired, &patch)
            .await;
        assert!(
            refused
                .as_ref()
                .is_err_and(|e| e.to_string().contains("not claimed by this engine")),
            "written without a token: {refused:?}"
        );
        assert_eq!(
            c.get_batch("tok-race").await.unwrap().unwrap().state,
            BatchState::Failed
        );
    }

    /// #626: VERIFIED and SOURCE_COMMITTED are written by the connection that
    /// runs at `synchronous=FULL`, and no other transition is. `total_changes()`
    /// counts the rows the connection it runs on has changed, so it shows
    /// which connection actually wrote, not only which one is configured.
    #[tokio::test]
    async fn verified_and_source_committed_are_written_at_synchronous_full() {
        let dir = tempfile::tempdir().unwrap();
        let url = format!("sqlite://{}", dir.path().join("durable.db").display());
        let store = SqliteStateStore::connect(&url).await.unwrap();
        let synchronous = |pool: &SqlitePool| {
            let pool = pool.clone();
            async move {
                sqlx::query_scalar::<_, i64>("PRAGMA synchronous")
                    .fetch_one(&pool)
                    .await
                    .unwrap()
            }
        };
        assert_eq!(synchronous(&store.durable).await, 2, "FULL");
        assert_eq!(synchronous(&store.pool).await, 1, "NORMAL");
        let written_at_full =
            || sqlx::query_scalar::<_, i64>("SELECT total_changes()").fetch_one(&store.durable);

        store
            .save_batch_state(&test_battery::sample_record("sync-1"))
            .await
            .unwrap();
        let patch = BatchPatch::default();
        for to in [
            BatchState::Sealed,
            BatchState::Compressed,
            BatchState::Checksummed,
            BatchState::ObjectUploaded,
            BatchState::ManifestUploaded,
        ] {
            store
                .update_batch_state("sync-1", to, &patch)
                .await
                .unwrap();
        }
        assert_eq!(
            written_at_full().await.unwrap(),
            0,
            "nothing before VERIFIED"
        );
        store
            .mark_verified("sync-1", crate::VerificationClass::Strong)
            .await
            .unwrap();
        assert_eq!(written_at_full().await.unwrap(), 1, "VERIFIED");
        store.mark_source_committed("sync-1").await.unwrap();
        assert_eq!(written_at_full().await.unwrap(), 2, "SOURCE_COMMITTED");
        assert_eq!(
            store.get_batch("sync-1").await.unwrap().unwrap().state,
            BatchState::SourceCommitted
        );
    }

    /// A database created before the fence existed gains the column and keeps
    /// working: its rows read as generation 0.
    #[tokio::test]
    async fn sqlite_upgrades_a_database_that_predates_the_fence() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("old.db");
        let url = format!("sqlite://{}", path.display());
        {
            // The pre-fence schema: the table exactly as it was, no claim_gen.
            let pool = sqlx::sqlite::SqlitePoolOptions::new()
                .connect_with(parse_sqlite_opts(&url).unwrap())
                .await
                .unwrap();
            sqlx::raw_sql(
                "CREATE TABLE batches (batch_id TEXT PRIMARY KEY, tenant TEXT NOT NULL, \
                 source_type TEXT NOT NULL, source_name TEXT NOT NULL, format TEXT NOT NULL, \
                 state TEXT NOT NULL, progress_start_json TEXT NOT NULL, \
                 progress_end_json TEXT NOT NULL, object_uri TEXT, manifest_uri TEXT, \
                 object_sha256 TEXT, manifest_sha256 TEXT, manifest_version_id TEXT, \
                 object_size_bytes INTEGER, record_count INTEGER, error_message TEXT, \
                 owner TEXT, lease_expires_at TEXT, created_at TEXT NOT NULL, \
                 updated_at TEXT NOT NULL)",
            )
            .execute(&pool)
            .await
            .unwrap();
        }
        let store = SqliteStateStore::connect(&url).await.unwrap();
        let rec = test_battery::sample_record("old-1");
        store.save_batch_state(&rec).await.unwrap();
        store
            .update_batch_state("old-1", BatchState::Sealed, &BatchPatch::default())
            .await
            .unwrap();
        // Reopening is idempotent: the column is added once.
        SqliteStateStore::connect(&url).await.unwrap();
    }

    /// #664: a row's verification class survives a restart - the store
    /// closed and the file reopened - and recovery's claim reads it back.
    #[tokio::test]
    async fn sqlite_keeps_the_verification_class_across_a_restart() {
        let dir = tempfile::tempdir().unwrap();
        let url = format!("sqlite://{}", dir.path().join("class.db").display());
        {
            let store = SqliteStateStore::connect(&url).await.unwrap();
            test_battery::verification_class_before_restart(&store).await;
        }
        let reopened = SqliteStateStore::connect(&url).await.unwrap();
        test_battery::verification_class_after_restart(&reopened).await;
    }

    /// #664: a database from before the verification class gains the column
    /// on open, and its VERIFIED rows read with no class - unknown, which
    /// recovery decides as it did before the class existed.
    #[tokio::test]
    async fn sqlite_upgrades_a_database_that_predates_the_verification_class() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("pre-664.db");
        let url = format!("sqlite://{}", path.display());
        {
            // The table exactly as releases before #664 left it, with a
            // VERIFIED row in it.
            let pool = sqlx::sqlite::SqlitePoolOptions::new()
                .connect_with(parse_sqlite_opts(&url).unwrap())
                .await
                .unwrap();
            sqlx::raw_sql(
                "CREATE TABLE batches (batch_id TEXT PRIMARY KEY, tenant TEXT NOT NULL, \
                 source_type TEXT NOT NULL, source_name TEXT NOT NULL, format TEXT NOT NULL, \
                 state TEXT NOT NULL, progress_start_json TEXT NOT NULL, \
                 progress_end_json TEXT NOT NULL, object_uri TEXT, manifest_uri TEXT, \
                 object_sha256 TEXT, manifest_sha256 TEXT, manifest_version_id TEXT, \
                 object_size_bytes INTEGER, record_count INTEGER, error_message TEXT, \
                 owner TEXT, lease_expires_at TEXT, created_at TEXT NOT NULL, \
                 updated_at TEXT NOT NULL, claim_gen INTEGER NOT NULL DEFAULT 0)",
            )
            .execute(&pool)
            .await
            .unwrap();
            let marker =
                serde_json::to_string(&test_battery::sample_record("pre-664").progress_end)
                    .unwrap();
            // A row in each state a ledger holds.
            for (id, state) in [
                ("pre-664", "verified"),
                ("pre-664-committed", "source_committed"),
                ("pre-664-failed", "failed"),
                ("pre-664-batching", "batching"),
            ] {
                sqlx::query(
                    "INSERT INTO batches (batch_id, tenant, source_type, source_name, format, \
                     state, progress_start_json, progress_end_json, created_at, updated_at) \
                     VALUES (?, 'default', 'kafka', 'app_events', 'cef', ?, ?, ?, 't', 't')",
                )
                .bind(id)
                .bind(state)
                .bind(&marker)
                .bind(&marker)
                .execute(&pool)
                .await
                .unwrap();
            }
        }
        // The message the open logs is asserted in tests/operator_messages.rs.
        let store = SqliteStateStore::connect(&url).await.unwrap();
        for (id, state) in [
            ("pre-664", BatchState::Verified),
            ("pre-664-committed", BatchState::SourceCommitted),
            ("pre-664-failed", BatchState::Failed),
            ("pre-664-batching", BatchState::Batching),
        ] {
            let got = store.get_batch(id).await.unwrap().unwrap();
            assert_eq!(
                (got.state, got.verification_class),
                (state, None),
                "{id}: a row written before #664 keeps its state and has no class"
            );
        }
        let claimed = store
            .claim_incomplete_batches(
                "engine-upgraded",
                "2070-01-01T00:00:00+00:00",
                "2070-01-01T00:05:00+00:00",
            )
            .await
            .unwrap();
        let verified = claimed
            .iter()
            .find(|row| row.batch_id == "pre-664")
            .unwrap_or_else(|| panic!("{claimed:?}"));
        assert_eq!(
            (verified.state, verified.verification_class),
            (BatchState::Verified, None),
            "a row verified before #664 has no class"
        );
        store.mark_source_committed("pre-664").await.unwrap();
        // And the upgraded file records a class from now on.
        store
            .save_batch_state(&test_battery::sample_record("post-664"))
            .await
            .unwrap();
        for st in [
            BatchState::Sealed,
            BatchState::Compressed,
            BatchState::Checksummed,
            BatchState::ObjectUploaded,
            BatchState::ManifestUploaded,
        ] {
            store
                .update_batch_state("post-664", st, &BatchPatch::default())
                .await
                .unwrap();
        }
        store
            .mark_verified("post-664", crate::VerificationClass::SizeOnly)
            .await
            .unwrap();
        let got = store.get_batch("post-664").await.unwrap().unwrap();
        assert_eq!(
            got.verification_class,
            Some(crate::VerificationClass::SizeOnly)
        );
        // Reopening is idempotent: the column is added once.
        drop(store);
        SqliteStateStore::connect(&url).await.unwrap();
    }

    /// #664: a file a newer release has opened - its schema version above
    /// the newest this release reads - is refused, naming the version and
    /// the newest this release reads, and left as it was. A file this
    /// release opens carries its version.
    #[tokio::test]
    async fn sqlite_refuses_a_file_a_newer_release_opened() {
        let dir = tempfile::tempdir().unwrap();
        let url = format!("sqlite://{}", dir.path().join("newer.db").display());
        let store = SqliteStateStore::connect(&url).await.unwrap();
        store
            .save_batch_state(&test_battery::sample_record("kept"))
            .await
            .unwrap();
        drop(store);
        let mut other = sqlx::ConnectOptions::connect(&parse_sqlite_opts(&url).unwrap())
            .await
            .unwrap();
        let version: i64 = sqlx::query_scalar("PRAGMA user_version")
            .fetch_one(&mut other)
            .await
            .unwrap();
        assert_eq!(version, SQLITE_SCHEMA_VERSION);
        sqlx::raw_sql("PRAGMA user_version = 2")
            .execute(&mut other)
            .await
            .unwrap();
        let refused = match SqliteStateStore::connect(&url).await {
            Ok(_) => panic!("a file a newer release opened was accepted"),
            Err(e) => e.to_string(),
        };
        for part in [
            "schema version 2",
            "newest 1",
            "newer release",
            "downgrade is not supported",
        ] {
            assert!(refused.contains(part), "{part:?} missing from: {refused}");
        }
        let version: i64 = sqlx::query_scalar("PRAGMA user_version")
            .fetch_one(&mut other)
            .await
            .unwrap();
        assert_eq!(version, 2, "left as it was");
        let rows: i64 = sqlx::query_scalar("SELECT count(*) FROM batches")
            .fetch_one(&mut other)
            .await
            .unwrap();
        assert_eq!(rows, 1);
    }

    /// A one-way step for the tests: what a real one looks like to the
    /// gate, a version above the open version and a schema change.
    const PROBE_STEPS: &[OneWayStep] = &[OneWayStep {
        version: SQLITE_OPEN_VERSION + 1,
        what: "a probe table",
        sql: "CREATE TABLE one_way_probe (x INTEGER)",
    }];

    async fn user_version(url: &str) -> i64 {
        let mut conn = sqlx::ConnectOptions::connect(&parse_sqlite_opts(url).unwrap())
            .await
            .unwrap();
        sqlx::query_scalar("PRAGMA user_version")
            .fetch_one(&mut conn)
            .await
            .unwrap()
    }

    async fn has_table(url: &str, table: &str) -> bool {
        let mut conn = sqlx::ConnectOptions::connect(&parse_sqlite_opts(url).unwrap())
            .await
            .unwrap();
        sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM sqlite_master WHERE name = ?)")
            .bind(table)
            .fetch_one(&mut conn)
            .await
            .unwrap()
    }

    /// The one-way steps start above the open version and follow each
    /// other, and the newest of them is the version this release reads.
    #[test]
    fn the_one_way_steps_follow_the_open_version() {
        let mut expected = SQLITE_OPEN_VERSION + 1;
        for step in ONE_WAY_STEPS {
            assert_eq!(step.version, expected, "{}", step.what);
            expected += 1;
        }
        assert_eq!(SQLITE_SCHEMA_VERSION, expected - 1);
        // The literal the open writes.
        assert_eq!(SQLITE_OPEN_VERSION, 1);
        assert_eq!(newest_version(PROBE_STEPS), SQLITE_OPEN_VERSION + 1);
    }

    /// The SQLite one-way step is gated by the operator, as the
    /// compatibility policy requires of every one-way step: an ordinary open
    /// of a ledger the step has not been taken on refuses it, names
    /// `vtopctl migrate`, and changes nothing; `migrate` takes the step and
    /// keeps the rows; the open then succeeds; and a release whose newest
    /// version is below the step refuses the file after it.
    #[tokio::test]
    async fn sqlite_takes_a_one_way_step_only_through_migrate() {
        let dir = tempfile::tempdir().unwrap();
        let url = format!("sqlite://{}", dir.path().join("gated.db").display());
        // A ledger the release before the step wrote.
        let store = SqliteStateStore::connect(&url).await.unwrap();
        store
            .save_batch_state(&test_battery::sample_record("kept"))
            .await
            .unwrap();
        drop(store);
        assert_eq!(user_version(&url).await, SQLITE_OPEN_VERSION);

        let refused = match SqliteStateStore::connect_with_steps(&url, PROBE_STEPS).await {
            Ok(_) => panic!("an open took a one-way step by itself"),
            Err(e) => e.to_string(),
        };
        for part in [
            "schema version 1",
            "older than this release needs (2)",
            "a probe table",
            "one-way",
            "Nothing was started or changed",
            "vtopctl migrate",
        ] {
            assert!(refused.contains(part), "{part:?} missing from: {refused}");
        }
        assert_eq!(user_version(&url).await, SQLITE_OPEN_VERSION, "changed");
        assert!(!has_table(&url, "one_way_probe").await, "changed");

        SqliteStateStore::migrate_with_steps(&url, PROBE_STEPS)
            .await
            .unwrap();
        assert_eq!(user_version(&url).await, 2);
        assert!(has_table(&url, "one_way_probe").await);
        // Taking it again is a no-op.
        SqliteStateStore::migrate_with_steps(&url, PROBE_STEPS)
            .await
            .unwrap();
        let store = SqliteStateStore::connect_with_steps(&url, PROBE_STEPS)
            .await
            .unwrap();
        assert!(store.get_batch("kept").await.unwrap().is_some());
        drop(store);

        // The release before the step.
        let refused = match SqliteStateStore::connect(&url).await {
            Ok(_) => panic!("a release before the step opened the file after it"),
            Err(e) => e.to_string(),
        };
        assert!(refused.contains("schema version 2"), "{refused}");
        assert!(refused.contains("newer release"), "{refused}");
        assert_eq!(user_version(&url).await, 2);
    }

    /// A refused open rolls back what it had already applied: a ledger from
    /// before #664 (version 0, no `verification_class`) is not brought up to
    /// the open version by an open that then refuses the one-way step.
    #[tokio::test]
    async fn a_refused_open_leaves_an_older_ledger_as_it_was() {
        let dir = tempfile::tempdir().unwrap();
        let url = format!("sqlite://{}", dir.path().join("old.db").display());
        {
            let mut conn = sqlx::ConnectOptions::connect(&parse_sqlite_opts(&url).unwrap())
                .await
                .unwrap();
            sqlx::raw_sql(
                "CREATE TABLE batches (batch_id TEXT PRIMARY KEY, tenant TEXT NOT NULL, \
                 source_type TEXT NOT NULL, source_name TEXT NOT NULL, format TEXT NOT NULL, \
                 state TEXT NOT NULL, progress_start_json TEXT NOT NULL, \
                 progress_end_json TEXT NOT NULL, created_at TEXT NOT NULL, \
                 updated_at TEXT NOT NULL)",
            )
            .execute(&mut conn)
            .await
            .unwrap();
        }
        assert!(SqliteStateStore::connect_with_steps(&url, PROBE_STEPS)
            .await
            .is_err());
        assert_eq!(user_version(&url).await, 0);
        assert!(
            !has_table(&url, "audit_events").await,
            "the open's DDL stayed"
        );
        // `migrate` takes it from 0 through the open version to the step.
        SqliteStateStore::migrate_with_steps(&url, PROBE_STEPS)
            .await
            .unwrap();
        assert_eq!(user_version(&url).await, 2);
        assert!(has_table(&url, "audit_events").await);
    }

    /// A new ledger has no rows an older release wrote, so it is created at
    /// the newest version without `migrate`, on a file and in memory.
    #[tokio::test]
    async fn a_new_ledger_is_created_at_the_newest_version() {
        let dir = tempfile::tempdir().unwrap();
        let url = format!("sqlite://{}", dir.path().join("new.db").display());
        SqliteStateStore::connect_with_steps(&url, PROBE_STEPS)
            .await
            .unwrap();
        assert_eq!(user_version(&url).await, 2);
        assert!(has_table(&url, "one_way_probe").await);

        let memory = SqliteStateStore::connect_with_steps("sqlite::memory:", PROBE_STEPS)
            .await
            .unwrap();
        let version: i64 = sqlx::query_scalar("PRAGMA user_version")
            .fetch_one(&memory.pool)
            .await
            .unwrap();
        assert_eq!(version, 2);
        SqliteStateStore::migrate_with_steps("sqlite::memory:", PROBE_STEPS)
            .await
            .unwrap();
    }

    /// Review of #664: the version check and the version write are one
    /// transaction with the migration. A newer release that raises the
    /// version while this one opens the file must be refused, not have its
    /// version written back down: this release read 0, then ran its DDL,
    /// then wrote 1 over the newer release's 2.
    #[tokio::test]
    async fn sqlite_does_not_write_a_newer_releases_version_back_down() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("race.db");
        let url = format!("sqlite://{}", path.display());
        // A pre-#664 file: version 0, no class column.
        {
            let mut conn = sqlx::ConnectOptions::connect(&parse_sqlite_opts(&url).unwrap())
                .await
                .unwrap();
            sqlx::raw_sql(
                "CREATE TABLE batches (batch_id TEXT PRIMARY KEY, tenant TEXT NOT NULL, \
                 source_type TEXT NOT NULL, source_name TEXT NOT NULL, format TEXT NOT NULL, \
                 state TEXT NOT NULL, progress_start_json TEXT NOT NULL, \
                 progress_end_json TEXT NOT NULL, created_at TEXT NOT NULL, \
                 updated_at TEXT NOT NULL)",
            )
            .execute(&mut conn)
            .await
            .unwrap();
        }
        // The newer release holds the write lock and raises the version.
        let mut newer = sqlx::ConnectOptions::connect(&parse_sqlite_opts(&url).unwrap())
            .await
            .unwrap();
        sqlx::raw_sql("BEGIN IMMEDIATE; PRAGMA user_version = 2;")
            .execute(&mut newer)
            .await
            .unwrap();
        let opening = tokio::spawn({
            let url = url.clone();
            async move { SqliteStateStore::connect(&url).await.map(|_| ()) }
        });
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        sqlx::raw_sql("COMMIT").execute(&mut newer).await.unwrap();
        let opened = opening.await.unwrap();
        let version: i64 = sqlx::query_scalar("PRAGMA user_version")
            .fetch_one(&mut newer)
            .await
            .unwrap();
        assert_eq!(
            version, 2,
            "the newer release's version was written back down"
        );
        let refused = opened.expect_err("this release opened a file a newer release had raised");
        assert!(
            refused.to_string().contains("schema version 2"),
            "{refused}"
        );
    }

    /// Review of #664: a store that is open while another connection adds a
    /// column - a newer release opening the same file - keeps reading whole
    /// rows.
    #[tokio::test]
    async fn sqlite_reads_whole_rows_after_another_connection_adds_a_column() {
        let dir = tempfile::tempdir().unwrap();
        let url = format!("sqlite://{}", dir.path().join("later.db").display());
        let store = SqliteStateStore::connect(&url).await.unwrap();
        test_battery::seed_rows_for_every_read_path(&store).await;
        test_battery::every_read_path_returns_whole_rows(&store).await;
        let mut other = sqlx::ConnectOptions::connect(&parse_sqlite_opts(&url).unwrap())
            .await
            .unwrap();
        sqlx::raw_sql("ALTER TABLE batches ADD COLUMN vtop_test_later TEXT")
            .execute(&mut other)
            .await
            .unwrap();
        test_battery::every_read_path_returns_whole_rows(&store).await;
    }

    #[tokio::test]
    async fn sqlite_counts_a_held_row_of_a_later_source_type() {
        let store = SqliteStateStore::connect("sqlite::memory:").await.unwrap();
        test_battery::seed_a_held_row(&store).await;
        let later = test_battery::A_LATER_SOURCE_TYPE;
        sqlx::raw_sql(later).execute(&store.pool).await.unwrap();
        test_battery::a_held_row_of_a_later_source_type_is_counted(&store).await;
    }

    /// A value this build does not know - written by a newer release - reads
    /// as unknown, not as an error and not as either class.
    #[tokio::test]
    async fn sqlite_reads_an_unknown_verification_class_as_unknown() {
        let store = SqliteStateStore::connect("sqlite::memory:").await.unwrap();
        store
            .save_batch_state(&test_battery::sample_record("newer-class"))
            .await
            .unwrap();
        sqlx::query("UPDATE batches SET verification_class = 'quantum' WHERE batch_id = ?")
            .bind("newer-class")
            .execute(&store.pool)
            .await
            .unwrap();
        let got = store.get_batch("newer-class").await.unwrap().unwrap();
        assert_eq!(got.verification_class, None);
    }

    /// #626: a `sealed_at` that is not an RFC 3339 instant - corrupted in
    /// storage, or written by hand - reads as unknown on every read path,
    /// recovery's claim included, and never fails the row.
    #[tokio::test]
    async fn sqlite_reads_a_seal_instant_that_is_not_one_as_unknown() {
        let store = SqliteStateStore::connect("sqlite::memory:").await.unwrap();
        store
            .save_batch_state(&test_battery::sample_record("odd-sealed-at"))
            .await
            .unwrap();
        for stored in ["yesterday", "", "2026-13-45T99:00:00Z"] {
            sqlx::query("UPDATE batches SET sealed_at = ? WHERE batch_id = ?")
                .bind(stored)
                .bind("odd-sealed-at")
                .execute(&store.pool)
                .await
                .unwrap();
            let got = store.get_batch("odd-sealed-at").await.unwrap().unwrap();
            assert_eq!(got.sealed_at, None, "{stored:?}");
            let all = store.list_batches().await.unwrap();
            assert_eq!(all[0].sealed_at, None, "{stored:?}");
        }
        let claimed = store
            .claim_incomplete_batches(
                "engine-odd",
                "2070-01-01T00:00:00+00:00",
                "2070-01-01T00:05:00+00:00",
            )
            .await
            .unwrap();
        assert_eq!(claimed.len(), 1);
        assert_eq!(claimed[0].sealed_at, None);
    }

    /// Ranges that failed are looked up for every cursor: as many of them as
    /// there are files, in a ledger that is never pruned, cost no more than
    /// reading their rows. Walked for each cursor, they took 13 s here.
    #[tokio::test]
    async fn the_cursor_queries_do_not_walk_the_failed_ranges_for_each_file() {
        const FILES: usize = 20_000;
        async fn fill(store: &SqliteStateStore, state: BatchState, inode: usize, end: usize) {
            sqlx::query(
                "INSERT INTO batches (batch_id, tenant, source_type, source_name, format, state, \
                 progress_start_json, progress_end_json, created_at, updated_at, claim_gen) \
                 WITH RECURSIVE n(i) AS (SELECT 0 UNION ALL SELECT i + 1 FROM n WHERE i + 1 < ?), \
                 marker(i, m) AS (SELECT i, json_object('path', printf('/var/log/%06d.log', i), \
                     'inode', i + ?, 'start_byte', 0, 'end_byte', ?, 'file_size', 100) FROM n) \
                 SELECT printf('%06d-%d', i, ?), 'd', 'file', 'f', 'raw', 'batching', m, m, \
                        '2030-01-01T00:00:00.000Z', '2030-01-01T00:00:00.000Z', 0 FROM marker",
            )
            .bind(FILES as i64)
            .bind(inode as i64)
            .bind(end as i64)
            .bind(end as i64)
            .execute(&store.pool)
            .await
            .unwrap();
            sqlx::query("UPDATE batches SET state = ? WHERE state = 'batching'")
                .bind(state.as_str())
                .execute(&store.pool)
                .await
                .unwrap();
        }
        async fn took(store: &SqliteStateStore, by_file: bool) -> std::time::Duration {
            let started = std::time::Instant::now();
            let cursors = if by_file {
                store.committed_cursors_by_file(SourceType::File).await
            } else {
                store.committed_cursors(SourceType::File).await
            }
            .unwrap();
            let took = started.elapsed();
            assert_eq!(cursors.len(), FILES);
            assert!(cursors.iter().all(|cursor| !cursor.beside_failed));
            took
        }
        let store = SqliteStateStore::connect("sqlite::memory:").await.unwrap();
        fill(&store, BatchState::SourceCommitted, 1, 100).await;
        let mut alone = Vec::new();
        for by_file in [false, true] {
            let first = took(&store, by_file).await;
            alone.push(first.min(took(&store, by_file).await));
        }
        // The same paths, other files.
        fill(&store, BatchState::Superseded, 1_000_000, 50).await;
        for (by_file, alone) in [false, true].into_iter().zip(alone) {
            let beside = took(&store, by_file).await;
            println!("by file: {by_file}; alone {alone:?}, beside failed ranges {beside:?}");
            assert!(
                beside < alone * 20,
                "by file: {by_file}; {beside:?} beside failed ranges, {alone:?} without them"
            );
        }
    }

    /// What each file held before is read in one pass over the ledger, however
    /// many contents a file had: with 5 of each of 20,000 files, in a few
    /// times what the newest rows take.
    #[tokio::test]
    async fn the_replaced_contents_are_read_in_one_pass() {
        const FILES: usize = 20_000;
        const CONTENTS: usize = 5;
        let store = SqliteStateStore::connect("sqlite::memory:").await.unwrap();
        let marker = test_battery::provable_file_marker("", 0, 0, 100);
        sqlx::query(
            "INSERT INTO batches (batch_id, tenant, source_type, source_name, format, state, \
             progress_start_json, progress_end_json, created_at, updated_at, claim_gen) \
             WITH RECURSIVE n(i) AS (SELECT 0 UNION ALL SELECT i + 1 FROM n WHERE i + 1 < ?), \
             marker(i, m) AS (SELECT i, json_set(?, '$.path', printf('/var/log/%06d.log', i % ?), \
                 '$.inode', i % ? + 1) FROM n) \
             SELECT printf('%06d', i), 'd', 'file', 'f', 'raw', 'batching', m, m, \
                    printf('2030-01-01T00:00:%02d.000Z', i / ?), '2030-01-01T00:00:00.000Z', 0 \
             FROM marker",
        )
        .bind((FILES * CONTENTS) as i64)
        .bind(serde_json::to_string(&marker).unwrap())
        .bind(FILES as i64)
        .bind(FILES as i64)
        .bind(FILES as i64)
        .execute(&store.pool)
        .await
        .unwrap();
        sqlx::query("UPDATE batches SET state = 'source_committed'")
            .execute(&store.pool)
            .await
            .unwrap();
        let started = std::time::Instant::now();
        let newest = store.committed_cursors_by_file(SourceType::File).await;
        let newest = (newest.unwrap().len(), started.elapsed());
        assert_eq!(newest.0, FILES);
        let started = std::time::Instant::now();
        let mut replaced = 0;
        let count = &mut |_| {
            replaced += 1;
            Ok(())
        };
        let read = store.for_each_replaced_content(SourceType::File, count);
        read.await.unwrap();
        let took = started.elapsed();
        println!("newest {:?}, replaced {took:?}", newest.1);
        assert_eq!(replaced, FILES * (CONTENTS - 1));
        assert!(took < newest.1 * 20, "{took:?}, newest {:?}", newest.1);
    }

    /// #625, in the database: a write that skips `save_batch_state` (a tool
    /// with its own connection, a future import) still cannot create a row in
    /// any state but BATCHING.
    #[tokio::test]
    async fn sqlite_refuses_a_direct_insert_in_any_state_but_batching() {
        let store = SqliteStateStore::connect("sqlite::memory:").await.unwrap();
        let insert = |id: &'static str, state: &'static str| {
            sqlx::query(
                "INSERT INTO batches (batch_id, tenant, source_type, source_name, format, \
                 state, progress_start_json, progress_end_json, created_at, updated_at) \
                 VALUES (?, 'default', 'kafka', 'app', 'cef', ?, '{}', '{}', 't', 't')",
            )
            .bind(id)
            .bind(state)
            .execute(&store.pool)
        };
        for state in ["verified", "source_committed", "sealed"] {
            let err = insert("direct-refused", state)
                .await
                .expect_err("a direct insert in a later state must be refused");
            assert!(
                err.to_string().contains("must be inserted as batching"),
                "expected the trigger's message for {state}, got: {err}"
            );
        }
        assert!(store.get_batch("direct-refused").await.unwrap().is_none());
        insert("direct-batching", "batching").await.unwrap();
    }

    /// The oldest ledger there is, made with the schema of v0.1.0.
    #[tokio::test]
    async fn a_ledger_of_v0_1_0_opens_and_every_position_is_read() {
        let dir = tempfile::tempdir().unwrap();
        let url = format!("sqlite://{}", dir.path().join("state.db").display());
        let opts = parse_sqlite_opts(&url).unwrap().create_if_missing(true);
        let mut old = sqlx::ConnectOptions::connect(&opts).await.unwrap();
        for sql in [
            include_str!("../tests/fixtures/ledger-v0.1.0/sqlite.sql"),
            include_str!("../tests/fixtures/ledger-v0.1.0/rows.sql"),
        ] {
            sqlx::raw_sql(sql).execute(&mut old).await.unwrap();
        }
        sqlx::Connection::close(old).await.unwrap();
        let store = SqliteStateStore::connect(&url).await.unwrap();
        test_battery::a_ledger_of_v0_1_0_is_read(&store).await;
    }

    #[tokio::test]
    async fn every_shape_of_position_since_v0_1_0_is_read() {
        let store = SqliteStateStore::connect("sqlite::memory:").await.unwrap();
        test_battery::every_shape_of_position_since_v0_1_0_is_read(&store).await;
    }

    #[tokio::test]
    async fn a_damaged_position_ends_every_read_of_its_source() {
        let store = SqliteStateStore::connect("sqlite::memory:").await.unwrap();
        test_battery::a_damaged_position_ends_every_read_of_its_source(&store).await;
    }

    #[tokio::test]
    async fn a_position_that_is_not_json_is_named() {
        let store = SqliteStateStore::connect("sqlite::memory:").await.unwrap();
        let named = test_battery::a_position_that_is_not_json_is_named;
        named(&store, "progress_start_json").await;
        let end = "UPDATE batches SET progress_end_json = '{the value'";
        store
            .execute_raw(end)
            .await
            .expect_err("the indexes have it");
        let on_the_end = "SELECT name FROM sqlite_master \
             WHERE type = 'index' AND sql LIKE '%progress_end_json%'";
        let on_the_end: Vec<String> = sqlx::query_scalar(on_the_end)
            .fetch_all(&store.pool)
            .await
            .unwrap();
        assert!(!on_the_end.is_empty());
        for index in on_the_end {
            let drop = format!("DROP INDEX {index}");
            test_battery::ByHand::by_hand(&store, drop).await;
        }
        named(&store, "progress_end_json").await;
    }

    // The SQLite backend must pass the same behavioural contract every backend
    // passes. Individual scenarios (save/reload, duplicate rejection, commit-
    // before-verified refusal, the full legal walk, incomplete/failed listing)
    // live once in test_battery::run_all so SQLite and Postgres cannot diverge.
    #[tokio::test]
    async fn sqlite_passes_the_state_store_battery() {
        let store = SqliteStateStore::connect("sqlite::memory:").await.unwrap();
        test_battery::run_all(&store).await;
        // SQLite has no role separation: the same handle is the maintenance
        // identity, so the prune contract runs here directly.
        test_battery::run_prune_battery(&store).await;
        test_battery::run_audit_battery(&store).await;
    }

    /// #694: the audit table is append only in the database too, created on
    /// open of a file from before it without raising the schema version, and
    /// a keyed chain round-trips through the store.
    #[tokio::test]
    async fn sqlite_keeps_an_append_only_chained_audit_table() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("state.db");
        let conn = format!("sqlite://{}", path.display());
        // A file as a release before #694 left it: the ledger, no audit table.
        {
            let store = SqliteStateStore::connect(&conn).await.unwrap();
            sqlx::raw_sql(
                "DROP TRIGGER trg_audit_events_no_update; \
                 DROP TRIGGER trg_audit_events_no_delete; DROP TABLE audit_events",
            )
            .execute(&store.pool)
            .await
            .unwrap();
        }
        let store = SqliteStateStore::connect(&conn).await.unwrap();
        let version: i64 = sqlx::query_scalar("PRAGMA user_version")
            .fetch_one(&store.pool)
            .await
            .unwrap();
        assert_eq!(version, SQLITE_SCHEMA_VERSION, "a new table needs no bump");
        let key = vtop_core::manifest::ManifestKeyring::single(
            vtop_core::manifest::ManifestMacKey::from_hex(&"ab".repeat(32)).unwrap(),
        );
        for i in 0..3 {
            let record = format!(
                r#"{{"audit_version":1,"audit_id":"k{i}","time":"t","action":"ledger.replay","outcome":"attempt","actor":{{"kind":"os","uid":1,"source":"os"}},"target":{{"kind":"ledger"}}}}"#
            );
            let row = crate::audit::AuditInsert::from_record(&record).unwrap();
            let stored = store.append_audit(&row, &key).await.unwrap();
            assert_eq!(stored.chain, "blake3-keyed");
        }
        let rows = store.list_audit(0, 10).await.unwrap();
        assert!(crate::audit::verify_chain(&rows, &key).passed());
        for (sql, what) in [
            (
                "UPDATE audit_events SET outcome = 'success' WHERE seq = 1",
                "UPDATE",
            ),
            ("DELETE FROM audit_events WHERE seq = 1", "DELETE"),
        ] {
            let err = sqlx::raw_sql(sql)
                .execute(&store.pool)
                .await
                .expect_err(what);
            assert!(err.to_string().contains("append-only"), "{what}: {err}");
        }
        // Someone with the file drops the triggers and edits a row: the
        // chain shows it.
        sqlx::raw_sql(
            "DROP TRIGGER trg_audit_events_no_update; \
             UPDATE audit_events SET record = replace(record, 'attempt', 'success') WHERE seq = 2",
        )
        .execute(&store.pool)
        .await
        .unwrap();
        let rows = store.list_audit(0, 10).await.unwrap();
        let report = crate::audit::verify_chain(&rows, &key);
        assert!(!report.passed());
        assert!(
            report.problems[0].contains("row 2"),
            "{:?}",
            report.problems
        );
    }

    /// A page of a path's rows is a seek, whatever the ledger holds.
    #[tokio::test]
    async fn a_page_of_a_paths_rows_is_read_from_the_commit_newest_index() {
        let store = SqliteStateStore::connect("sqlite::memory:").await.unwrap();
        let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
            "EXPLAIN QUERY PLAN {BATCHES_OF_PATH}"
        )))
        .bind(BatchState::SourceCommitted.as_str())
        .bind("file")
        .bind("/a.log")
        .bind(ABOVE_EVERY_TIME)
        .bind("")
        .bind(500u32)
        .fetch_all(&store.pool)
        .await
        .unwrap();
        let plan: Vec<String> = rows.iter().map(|row| row.get("detail")).collect();
        assert_eq!(plan.len(), 1, "one seek and no sort: {plan:?}");
        assert!(plan[0].contains("idx_batches_commit_newest"), "{plan:?}");
        assert!(plan[0].contains("created_at"), "{plan:?}");
    }

    // The prune successor probe must resolve through idx_batches_commit_newest;
    // a correlated scan over idx_batches_state alone made a converged no-op
    // prune quadratic in the committed row count (PR #213 review). Plan shape,
    // not timing: EXPLAIN QUERY PLAN either names the index or it regressed.
    #[tokio::test]
    async fn sqlite_prune_successor_probe_uses_the_commit_newest_index() {
        let store = SqliteStateStore::connect("sqlite::memory:").await.unwrap();
        let rows = sqlx::query(concat!("EXPLAIN QUERY PLAN ", prune_committed_sql!()))
            .bind(BatchState::SourceCommitted.as_str())
            .bind("2026-01-01T00:00:00Z")
            .bind(500u32)
            .bind(BatchState::Superseded.as_str())
            .fetch_all(&store.pool)
            .await
            .unwrap();
        let plan = rows
            .iter()
            .map(|row| row.get::<String, _>("detail"))
            .collect::<Vec<_>>()
            .join("\n");
        assert!(
            plan.contains("idx_batches_commit_newest"),
            "successor probe no longer uses idx_batches_commit_newest:\n{plan}"
        );
        // The probes for a row of a known topic id that ends higher - a range
        // on the end offset, and equal with a later creation time - are
        // bounded by the (identity, topic id, end offset, created_at) partial
        // index. Naming an index is not enough: a probe whose range column
        // comes after columns it does not constrain rescans the earlier rows
        // for every candidate, which made a large prune quadratic.
        let probes =
            |index: &str| -> Vec<&str> { plan.lines().filter(|l| l.contains(index)).collect() };
        let max_end = probes("idx_batches_kafka_max_end");
        assert!(
            max_end.iter().any(|l| l.contains("<expr>>?")),
            "no known-id probe seeks the end offset above the candidate's:\n{plan}"
        );
        assert!(
            max_end.iter().any(|l| l.contains("created_at>?")),
            "no known-id probe seeks a later creation time at an equal end:\n{plan}"
        );
        // The unresolved test reads an incarnation's newest row from the
        // index that puts the topic id ahead of the creation time, so an old
        // incarnation's lookup does not walk a newer one's rows (it did, with
        // two incarnations of 4,000 rows each taking 22 s).
        let id_newest = probes("idx_batches_kafka_id_newest");
        assert!(
            id_newest.iter().any(|l| l.contains("<expr>=?")),
            "the newest-row-of-an-id lookup no longer uses idx_batches_kafka_id_newest:\n{plan}"
        );
        // The probe for a newer row of no topic id seeks by creation time in
        // the same index.
        assert!(
            id_newest.iter().any(|l| l.contains("created_at>?")),
            "the rows-of-no-id probe no longer seeks by creation time:\n{plan}"
        );
    }

    /// Asked for each open row of a file at a start, and again and again while
    /// a range is owed. Each question must seek in one of the two indexes that
    /// have a path's rows in an order, in that order, and none may read a whole
    /// path, sort it, or walk the table.
    #[tokio::test]
    async fn sqlite_reads_what_is_committed_over_a_range_from_a_part_of_its_path() {
        let store = SqliteStateStore::connect("sqlite::memory:").await.unwrap();
        let newest = "INDEX idx_batches_commit_newest (state=? AND source_type=? AND <expr>=?";
        let ends = "INDEX idx_batches_commit_cursor (state=? AND source_type=? AND <expr>=?";
        for (sql, by, then) in [
            (
                NEWEST_OF_FILE_SQL,
                newest,
                " AND (created_at,batch_id)<(?,?))",
            ),
            // Only counted, so either index does.
            (MORE_OF_PATH_SQL, ends, ")"),
            (
                FILES_OF_A_PATH_SQL,
                newest,
                " AND (created_at,batch_id)>(?,?) AND (created_at,batch_id)<(?,?))",
            ),
            (WRITTEN_LAST_SQL, newest, " AND created_at<?)"),
            (MORE_SINCE_SQL, newest, " AND created_at>?)"),
            (MORE_AT_THE_END_SQL, ends, " AND <expr>>? AND <expr><?)"),
            (OVER_WITHOUT_A_TIME_SQL, newest, " AND created_at<?)"),
            (OVER_FIRST_SQL, newest, " AND created_at>?)"),
            (OVER_LAST_SQL, newest, " AND created_at>?)"),
            (OVER_ENDING_IN_SQL, ends, " AND <expr>>? AND <expr><?)"),
            (OVER_ENDING_ABOVE_SQL, ends, " AND <expr>>?)"),
            (OVER_WITHOUT_AN_END_SQL, ends, " AND <expr><?)"),
        ] {
            let seek = format!("SEARCH batches USING {by}{then}");
            let rows = sqlx::query(sqlx::AssertSqlSafe(format!("EXPLAIN QUERY PLAN {sql}")))
                .fetch_all(&store.pool)
                .await
                .unwrap();
            // Whether an index on an expression is said to be covering depends on
            // the release of SQLite.
            let detail = |row: &sqlx::sqlite::SqliteRow| {
                row.get::<String, _>("detail").replace("COVERING ", "")
            };
            let plan: Vec<String> = rows.iter().map(detail).collect();
            assert!(
                plan.contains(&seek),
                "{sql}:
{plan:#?}"
            );
            // Beside it, only the rows of the second question by their rowid.
            let by_rowid = "SEARCH batches USING INTEGER PRIMARY KEY (rowid=?)";
            let other = |line: &&String| {
                line.contains("batches") && **line != seek && *line != by_rowid
                    || line.contains("TEMP B-TREE")
            };
            assert_eq!(
                plan.iter().find(other),
                None,
                "{sql}:
{plan:#?}"
            );
        }

        let long = test_battery::A_LONG_HISTORY_SQLITE;
        store.execute_raw(long).await.unwrap();
        test_battery::what_is_committed_over_a_range_of_a_long_history(&store).await;
    }

    /// The row of a file that was written last is found in the index of its path,
    /// or among the rows of the table that were written since: the same one. The
    /// second reads no other rows.
    #[tokio::test]
    async fn sqlite_finds_the_row_written_last_in_both_ways() {
        let store = SqliteStateStore::connect("sqlite::memory:").await.unwrap();
        let plan = format!("EXPLAIN QUERY PLAN {WRITTEN_LAST_OF_FEW_SQL}");
        let plan = sqlx::query(sqlx::AssertSqlSafe(plan)).fetch_all(&store.pool);
        let plan = plan.await.unwrap();
        let plan: Vec<String> = plan.iter().map(|row| row.get("detail")).collect();
        let by_rowid = "SEARCH batches USING INTEGER PRIMARY KEY (rowid>?)";
        assert_eq!(plan, [by_rowid]);

        test_battery::write_the_histories(&store).await;
        let commit = test_battery::COMMIT_THE_HISTORIES;
        store.execute_raw(commit).await.unwrap();
        read_the_whole_path_once(&store).await;
        // Always in the index, always among the rows written since, and in the one
        // or the other by how many they are. The histories have 1,440 rows.
        let ways = [0, i64::MAX, 700].map(|most| FewWritten {
            most,
            entries_for_a_row: 0,
        });
        let (mut few, mut many) = (0, 0);
        for ask in test_battery::questions_of_the_histories() {
            let (of, path) = (&ask.source_type, ask.path.as_str());
            let whole = (of, path, ask.inode);
            let whole = committed_over_from_the_whole_path(&store, whole, ask.range.clone());
            let ids = |rows: &[BatchRecord]| -> Vec<String> {
                rows.iter().map(|row| row.batch_id.clone()).collect()
            };
            let expected = ids(&whole.await.0);
            for way in ways {
                let newest = store.newest_of_file_with(of, path, ask.inode, None, 100, way);
                let found = match newest.await.unwrap() {
                    Newest::Is(rows) => ids(&rows),
                    Newest::Absent => Vec::new(),
                    Newest::NotKnown => panic!("a short history, {ask:?}"),
                };
                assert_eq!(found, expected, "{}: {ask:?}", way.most);
            }
            if expected.len() == 2 {
                let since = "SELECT (SELECT MAX(rowid) FROM batches) - rowid FROM batches \
                             WHERE batch_id = ?1";
                let since = sqlx::query_scalar(since).bind(&expected[0]);
                let since = since.fetch_one(&store.pool).await.unwrap();
                let mut read = store.pool.acquire().await.unwrap();
                match ways[2].is_met(&mut read, (of, path), since).await.unwrap() {
                    true => few += 1,
                    false => many += 1,
                }
            }
        }
        // With a row written last, and so an answer that could be wrong.
        assert!(few >= 100 && many >= 100, "{few} few, {many} many");
    }

    /// The other way is taken up to so many rows written since, and only for a
    /// path that has more than so many times as many.
    #[tokio::test]
    async fn sqlite_finds_the_row_written_last_by_how_many_were_written_since() {
        let store = SqliteStateStore::connect("sqlite::memory:").await.unwrap();
        let long = test_battery::A_LONG_HISTORY_SQLITE;
        store.execute_raw(long).await.unwrap();
        let mut read = store.pool.acquire().await.unwrap();
        // 20,001 rows, so more than 30 times 666.
        let few = FewWritten::OF_A_QUESTION;
        let one = FewWritten {
            entries_for_a_row: 1,
            ..few
        };
        for (way, path, since, is_few) in [
            (few, "/history.log", 1, true),
            (few, "/history.log", 666, true),
            (few, "/history.log", 667, false),
            (few, "/other.log", 1, false),
            (one, "/history.log", 10_000, true),
            (one, "/history.log", 10_001, false),
        ] {
            let of = (&SourceType::File, path);
            let is_met = way.is_met(&mut read, of, since).await.unwrap();
            assert_eq!(is_met, is_few, "{path}: {since}");
        }
    }

    /// Of a path with many rows and few that were written since, the store asks
    /// in the second way.
    #[tokio::test]
    async fn sqlite_finds_the_row_written_last_on_a_long_path() {
        let store = SqliteStateStore::connect("sqlite::memory:").await.unwrap();
        for sql in [
            test_battery::A_LONG_HISTORY_SQLITE,
            // Written after all others, and created before them.
            "INSERT INTO batches (batch_id, tenant, source_type, source_name, format, state, \
               progress_start_json, progress_end_json, created_at, updated_at) \
             SELECT 'set-back', tenant, source_type, source_name, format, 'batching', \
               progress_start_json, progress_end_json, '2000-01-01T00:00:00.000000000+00:00', \
               updated_at FROM batches WHERE state = 'source_committed' \
             ORDER BY created_at DESC, batch_id DESC LIMIT 1; \
             UPDATE batches SET state = 'verified' WHERE batch_id = 'set-back'; \
             UPDATE batches SET state = 'source_committed' WHERE batch_id = 'set-back';",
        ] {
            store.execute_raw(sql).await.unwrap();
        }
        let last = store.get_batch("set-back").await.unwrap().unwrap();
        let (ProgressMarker::File { path, inode, .. }
        | ProgressMarker::SyslogSpool { path, inode, .. }) = &last.progress_end
        else {
            unreachable!("a row of a file or a spool");
        };
        let of = last.source_type.clone();
        let newest = store.newest_of_file(of, path, inode.unwrap(), None, 10);
        let Newest::Is(newest) = newest.await.unwrap() else {
            panic!("the file has rows");
        };
        assert_eq!(newest.len(), 2);
        assert_eq!(newest[1].batch_id, "set-back");
    }

    /// Every row of the ledger, with its path, its inode and its range read from
    /// the JSON once, for `committed_over_from_the_whole_path`. Read again for each
    /// of its questions, that took most of the time of this crate's tests, which
    /// the mutation run needs once for each mutant. The table has no index.
    async fn read_the_whole_path_once(store: &SqliteStateStore) {
        let sql = format!(
            "CREATE TABLE whole_path AS SELECT rowid AS written, {}, \
             COALESCE(json_extract(progress_end_json, '$.path'), source_name) AS of_path, \
             CAST(progress_end_json -> '$.inode' AS TEXT) AS of_inode, \
             CAST(json_extract(progress_start_json, '$.start_byte') AS INTEGER) AS from_byte, \
             CAST(json_extract(progress_end_json, '$.end_byte') AS INTEGER) AS to_byte \
             FROM batches",
            batch_columns!()
        );
        let made = sqlx::query(sqlx::AssertSqlSafe(sql)).execute(&store.pool);
        made.await.unwrap();
    }

    /// The answer of the queries that read every row of the path, before they
    /// were cut down to a part of it. As the ledger was at
    /// `read_the_whole_path_once`.
    async fn committed_over_from_the_whole_path(
        store: &SqliteStateStore,
        (source_type, path, inode): (&SourceType, &str, u64),
        range: std::ops::Range<u64>,
    ) -> test_battery::OfTheWholePath {
        const OF_FILE: &str = "state = ?1 AND source_type = ?2 AND of_path = ?3 AND of_inode = ?4";
        let mut answers = Vec::new();
        for only in [
            format!("{OF_FILE} AND ?5 < ?6 ORDER BY created_at DESC, batch_id DESC LIMIT 1"),
            format!("{OF_FILE} AND ?5 < ?6 ORDER BY written DESC LIMIT 1"),
            format!("{OF_FILE} AND to_byte > ?5 AND from_byte < ?6 ORDER BY created_at, batch_id"),
        ] {
            let sql = format!("SELECT {} FROM whole_path WHERE {only}", batch_columns!());
            let rows = sqlx::query(sqlx::AssertSqlSafe(sql))
                .bind(BatchState::SourceCommitted.as_str())
                .bind(source_type.as_str())
                .bind(path)
                .bind(inode.to_string())
                .bind(i64::try_from(range.start).unwrap())
                .bind(i64::try_from(range.end).unwrap())
                .fetch_all(&store.pool)
                .await
                .unwrap();
            let rows = rows.into_iter().map(|row| row_to_record(row).unwrap());
            answers.push(rows.collect::<Vec<_>>());
        }
        let over = answers.pop().unwrap();
        let mut newest = answers.concat();
        newest.dedup_by(|a, b| a.batch_id == b.batch_id);
        (newest, over)
    }

    async fn the_reference_as_it_was(
        store: &SqliteStateStore,
        (source_type, path, inode): (&SourceType, &str, u64),
        range: std::ops::Range<u64>,
    ) -> test_battery::OfTheWholePath {
        const OF_FILE: &str = "state = ?1 AND source_type = ?2 \
             AND COALESCE(json_extract(progress_end_json, '$.path'), source_name) = ?3 \
             AND CAST(progress_end_json -> '$.inode' AS TEXT) = ?4";
        let mut answers = Vec::new();
        for only in [
            format!("{OF_FILE} AND ?5 < ?6 ORDER BY created_at DESC, batch_id DESC LIMIT 1"),
            format!("{OF_FILE} AND ?5 < ?6 ORDER BY +rowid DESC LIMIT 1"),
            format!(
                "{OF_FILE} \
                 AND CAST(json_extract(progress_end_json, '$.end_byte') AS INTEGER) > ?5 \
                 AND CAST(json_extract(progress_start_json, '$.start_byte') AS INTEGER) < ?6 \
                 ORDER BY created_at, batch_id"
            ),
        ] {
            let sql = format!("SELECT {} FROM batches WHERE {only}", batch_columns!());
            let rows = sqlx::query(sqlx::AssertSqlSafe(sql))
                .bind(BatchState::SourceCommitted.as_str())
                .bind(source_type.as_str())
                .bind(path)
                .bind(inode.to_string())
                .bind(i64::try_from(range.start).unwrap())
                .bind(i64::try_from(range.end).unwrap())
                .fetch_all(&store.pool)
                .await
                .unwrap();
            let rows = rows.into_iter().map(|row| row_to_record(row).unwrap());
            answers.push(rows.collect::<Vec<_>>());
        }
        let over = answers.pop().unwrap();
        let mut newest = answers.concat();
        newest.dedup_by(|a, b| a.batch_id == b.batch_id);
        (newest, over)
    }

    #[tokio::test]
    async fn scratch_the_two_references_answer_alike() {
        let store = SqliteStateStore::connect("sqlite::memory:").await.unwrap();
        test_battery::write_the_histories(&store).await;
        store.execute_raw(test_battery::COMMIT_THE_HISTORIES).await.unwrap();
        read_the_whole_path_once(&store).await;
        let (mut asked, mut newest, mut over) = (0, 0, 0);
        for ask in test_battery::questions_of_the_histories() {
            let of = (&ask.source_type, ask.path.as_str(), ask.inode);
            for range in [ask.range.clone(), 0..ask.range.start + 1] {
                let was = the_reference_as_it_was(&store, of, range.clone()).await;
                let is = committed_over_from_the_whole_path(&store, of, range).await;
                assert_eq!(format!("{was:#?}"), format!("{is:#?}"), "{ask:?}");
                asked += 1;
                newest += u32::from(!is.0.is_empty());
                over += u32::from(!is.1.is_empty());
            }
        }
        println!("RESULT alike: {asked} asked, {newest} with a newest row, {over} with rows over the range");
        assert!(asked == 8640 && newest > 1000 && over > 1000);
    }

    /// Many histories, among them ones with gaps, overlaps, renamed files,
    /// inodes that were used again and clocks that were set back: the answer is
    /// that of the queries that read the whole path.
    #[tokio::test]
    async fn sqlite_answers_what_is_committed_over_a_range_as_the_whole_path_does() {
        let store = SqliteStateStore::connect("sqlite::memory:").await.unwrap();
        test_battery::write_the_histories(&store).await;
        let commit = test_battery::COMMIT_THE_HISTORIES;
        store.execute_raw(commit).await.unwrap();
        read_the_whole_path_once(&store).await;
        let mut seen = test_battery::AnswersSeen::default();
        let mut parts = test_battery::PartsSeen::default();
        for ask in test_battery::questions_of_the_histories() {
            let of = (&ask.source_type, ask.path.as_str(), ask.inode);
            let whole = committed_over_from_the_whole_path(&store, of, ask.range.clone()).await;
            let answer = store.committed_over_within(
                ask.source_type.clone(),
                &ask.path,
                ask.inode,
                ask.range.clone(),
                (&ask.after.0, &ask.after.1),
                test_battery::LOW_LIMITS,
            );
            parts.compare(&ask, &answer.await.unwrap(), &whole);
            parts.compare_newest(&store, &ask, &whole).await;
            let below = 0..ask.range.start + 1;
            let (_, below) = committed_over_from_the_whole_path(&store, of, below).await;
            seen.compare(&store, &ask, whole, !below.is_empty()).await;
        }
        seen.check(true);
        parts.check();
    }

    /// A path with more rows than are read: each part gives the rows that only
    /// it has, and the answer says that it is not the whole one.
    #[tokio::test]
    async fn sqlite_reads_what_is_committed_over_a_range_in_four_parts() {
        let store = SqliteStateStore::connect("sqlite::memory:").await.unwrap();
        test_battery::write_the_rows_of_each_part(&store).await;
        for ask in test_battery::OF_EACH_PART {
            let (path, limits) = (test_battery::PARTS_PATH, test_battery::ONE_OF_EACH_PART);
            let after = ("", "");
            let answer = store.committed_over_within(
                SourceType::File,
                path,
                ask.0,
                ask.1.clone(),
                after,
                limits,
            );
            test_battery::has_the_row_of_each_part(&ask, &answer.await.unwrap());
        }
    }

    /// A file with a long history. The question whether anything of it is
    /// committed from a byte on seeks to that byte in the ends of the path. It
    /// sorts nothing, passes through no more than the nearest rows, and gives
    /// one word.
    #[tokio::test]
    async fn sqlite_reads_where_a_long_file_is_committed_from_by_its_ends() {
        let store = SqliteStateStore::connect("sqlite::memory:").await.unwrap();
        let sql = format!("EXPLAIN QUERY PLAN {IS_COMMITTED_FROM_SQL}");
        let rows = sqlx::query(sqlx::AssertSqlSafe(sql))
            .fetch_all(&store.pool)
            .await
            .unwrap();
        let plan: Vec<String> = rows.iter().map(|row| row.get("detail")).collect();
        let seeks = plan.iter().filter(|l| {
            l.starts_with("SEARCH batches USING INDEX idx_batches_commit_cursor")
                && l.contains("(state=? AND source_type=? AND <expr>=? AND <expr>>?")
        });
        assert_eq!(seeks.count(), 2, "{plan:?}");
        let other = |l: &&String| l.contains("TEMP B-TREE") || l.starts_with("SCAN batches");
        assert_eq!(plan.iter().find(other), None, "{plan:?}");

        let long = test_battery::A_LONG_HISTORY_SQLITE;
        store.execute_raw(long).await.unwrap();
        test_battery::a_long_history_is_not_read_to_its_end(&store).await;
        let text = Some(serde_json::json!("the value"));
        let damaged = [None, Some(serde_json::Value::Null), text];
        test_battery::a_row_without_an_end_is_not_passed_over(&store, &damaged).await;
    }

    #[tokio::test]
    async fn sqlite_answers_the_newest_created_at_of_all_rows() {
        let store = SqliteStateStore::connect("sqlite::memory:").await.unwrap();
        test_battery::newest_created_at_is_the_latest_of_all_rows(&store).await;
    }

    /// Committed file rows of one path, in the order given: (inode, first
    /// page, end byte, hour created).
    async fn file_rows(rows: &[(u64, &str, u64, u32)]) -> SqliteStateStore {
        let store = SqliteStateStore::connect("sqlite::memory:").await.unwrap();
        for (i, (inode, page, end_byte, hour)) in rows.iter().enumerate() {
            let mut rec = test_battery::sample_record(&format!("row-{i}"));
            rec.source_type = SourceType::File;
            rec.progress_end = ProgressMarker::File {
                path: "/two.log".into(),
                inode: Some(*inode),
                start_byte: 0,
                end_byte: *end_byte,
                file_size: *end_byte,
                mtime: String::new(),
                content_fingerprint: Some(vtop_core::types::ContentFingerprint {
                    len: 4096,
                    sha256: page.repeat(64),
                }),
                tail_fingerprint: None,
                ctime: None,
                prefix_digest: None,
                born: None,
            };
            rec.progress_start = rec.progress_end.clone();
            rec.created_at = format!("2020-01-01T{hour:02}:00:00Z");
            store.save_batch_state(&rec).await.unwrap();
        }
        sqlx::query("UPDATE batches SET state = 'source_committed'")
            .execute(&store.pool)
            .await
            .unwrap();
        store
    }

    /// The two orders of a path's rows (#714), by path and by file: where they
    /// disagree about one content its lower end is taken, and where they name
    /// two contents the row written last, whichever ends higher. A path's
    /// newest file is the one of the row written last.
    #[tokio::test]
    async fn a_cursor_is_never_the_end_of_content_that_is_gone() {
        type Answer = Vec<(u64, u64, Option<u64>)>;
        type Case<'a> = (&'a str, &'a [(u64, &'a str, u64, u32)], Answer, Answer);
        let cases: [Case<'_>; 7] = [
            (
                "in order",
                &[(11, "a", 900, 1), (11, "a", 30, 2)],
                vec![(11, 30, None)],
                vec![(11, 30, None)],
            ),
            (
                "one content, cut short",
                &[(11, "a", 900, 2), (11, "a", 30, 1)],
                vec![(11, 30, Some(900))],
                vec![(11, 30, Some(900))],
            ),
            (
                "one content, appended to",
                &[(11, "a", 30, 2), (11, "a", 900, 1)],
                vec![(11, 30, Some(900))],
                vec![(11, 30, Some(900))],
            ),
            (
                "one file, other content",
                &[(11, "a", 30, 2), (11, "b", 900, 1)],
                vec![(11, 900, Some(30))],
                vec![(11, 900, Some(30))],
            ),
            (
                "another file, longer",
                &[(11, "a", 30, 2), (22, "a", 900, 1)],
                vec![(22, 900, Some(30))],
                vec![(22, 900, Some(30)), (11, 30, None)],
            ),
            (
                "another file, shorter",
                &[(11, "a", 900, 2), (22, "a", 30, 1)],
                vec![(22, 30, Some(900))],
                vec![(22, 30, Some(900)), (11, 900, None)],
            ),
            (
                "a file replaced since",
                &[(11, "a", 900, 2), (11, "a", 30, 1), (22, "a", 60, 3)],
                vec![(22, 60, None)],
                vec![(22, 60, None), (11, 30, Some(900))],
            ),
        ];
        for (name, rows, by_path, by_file) in cases {
            let store = file_rows(rows).await;
            let said = |cursors: Vec<CommittedCursor>| -> Answer {
                cursors
                    .iter()
                    .map(|c| (c.inode.unwrap(), c.end_byte, c.passed_over))
                    .collect()
            };
            let answer = store.committed_cursors(SourceType::File).await.unwrap();
            assert_eq!(said(answer), by_path, "{name}, by path");
            let answer = store
                .committed_cursors_by_file(SourceType::File)
                .await
                .unwrap();
            assert_eq!(said(answer), by_file, "{name}, by file");
        }
    }

    /// The two orders of a path's rows are settled path by path as the rows
    /// are read (#736): what is said of one path never comes from another's
    /// rows, also with more paths than the driver reads ahead.
    #[tokio::test]
    async fn every_path_is_settled_on_its_own_rows() {
        // Written last with an older time: the file of `22` is the newest.
        let store = file_rows(&[(11, "a", 30, 2), (22, "a", 900, 1)]).await;
        for n in 1..300 {
            for (i, (inode, end, hour)) in [(11, 30 + n, 2), (22, 900 + n, 1)].iter().enumerate() {
                let mut rec = test_battery::sample_record(&format!("path-{n}-{i}"));
                rec.source_type = SourceType::File;
                rec.progress_end = ProgressMarker::File {
                    path: format!("/{n:03}.log"),
                    inode: Some(*inode),
                    start_byte: 0,
                    end_byte: *end,
                    file_size: *end,
                    mtime: String::new(),
                    content_fingerprint: None,
                    tail_fingerprint: None,
                    ctime: None,
                    prefix_digest: None,
                    born: None,
                };
                rec.progress_start = rec.progress_end.clone();
                rec.created_at = format!("2020-01-01T{hour:02}:00:00Z");
                store.save_batch_state(&rec).await.unwrap();
            }
        }
        sqlx::query("UPDATE batches SET state = 'source_committed'")
            .execute(&store.pool)
            .await
            .unwrap();
        let mut n = 1;
        store
            .for_each_committed_path(SourceType::File, &mut |files| {
                let said: Vec<_> = files
                    .iter()
                    .map(|c| (c.path.as_str(), c.inode, c.end_byte, c.passed_over))
                    .collect();
                let (path, n_of) = if n == 300 {
                    ("/two.log".to_string(), 0)
                } else {
                    (format!("/{n:03}.log"), n)
                };
                let path = path.as_str();
                let want = [
                    (path, Some(22), 900 + n_of, Some(30 + n_of)),
                    (path, Some(11), 30 + n_of, None),
                ];
                assert_eq!(said, want);
                n += 1;
                Ok(())
            })
            .await
            .unwrap();
        assert_eq!(n, 301);
    }

    /// Where a partition resumes for every way its rows can disagree (#714):
    /// at the highest end while the id's log was never cut short, and at the
    /// lower of the two newest ends once it was.
    #[test]
    fn a_partition_resumes_at_the_lower_end_where_its_rows_disagree() {
        for (ordered, by_time, by_writing, want) in [
            (true, 80, 60, (100, None)),
            (false, 30, 30, (30, None)),
            (false, 90, 30, (30, Some(90))),
            (false, 30, 90, (30, Some(90))),
        ] {
            let ends = KafkaEnds {
                ordered,
                highest: 100,
                by_time,
                by_writing,
            };
            assert_eq!(ends.resume(), want, "{ordered} {by_time} {by_writing}");
        }
    }

    /// The rows of one file are found by an index, not among all of a ledger.
    #[tokio::test]
    async fn the_ranges_of_a_file_are_found_by_an_index() {
        let store = SqliteStateStore::connect("sqlite::memory:").await.unwrap();
        let plan: Vec<String> = sqlx::query(sqlx::AssertSqlSafe(format!(
            "EXPLAIN QUERY PLAN {FILE_RANGES_SQL}"
        )))
        .bind("file")
        .bind("[]")
        .fetch_all(&store.pool)
        .await
        .unwrap()
        .iter()
        .map(|row| row.get("detail"))
        .collect();
        assert!(
            plan.iter()
                .any(|l| l.contains("idx_batches_source (source_type=? AND source_name=?)")),
            "{plan:?}"
        );
    }

    /// The open rows are found by an index, whatever else is in the ledger, and
    /// a row in a state that this release does not know is not passed over.
    #[tokio::test]
    async fn the_open_rows_of_a_source_are_found_by_an_index() {
        let store = SqliteStateStore::connect("sqlite::memory:").await.unwrap();
        let plan: Vec<String> = sqlx::query(sqlx::AssertSqlSafe(format!(
            "EXPLAIN QUERY PLAN {OPEN_ROWS_OF_SOURCE_SQL}"
        )))
        .bind(BatchState::SourceCommitted.as_str())
        .bind(BatchState::Superseded.as_str())
        .bind("file")
        .fetch_all(&store.pool)
        .await
        .unwrap()
        .iter()
        .map(|row| row.get("detail"))
        .collect();
        let searches = plan
            .iter()
            .filter(|l| l.starts_with("SEARCH batches USING INDEX") && l.contains("(state"));
        assert_eq!(searches.count(), 3, "{plan:?}");
        assert!(!plan.iter().any(|l| l.starts_with("SCAN")), "{plan:?}");

        let mut rec = crate::test_battery::sample_record("newer");
        rec.source_type = SourceType::File;
        store.save_batch_state(&rec).await.unwrap();
        for state in ["discovered", "a_new_one", "sp", "zz_new"] {
            let sql = format!("UPDATE batches SET state = '{state}'");
            let written = sqlx::query(sqlx::AssertSqlSafe(sql)).execute(&store.pool);
            written.await.unwrap();
            let rows = store.list_incomplete_batches_of(SourceType::File).await;
            let rows = rows.map(|rows| rows.len()).ok();
            let want = (state == "discovered").then_some(1);
            assert_eq!(rows, want, "{state}");
        }
    }

    /// The newest `created_at` is read from an index: every start asks for it,
    /// and the rows of a large ledger are many times the size of it (#714).
    #[tokio::test]
    async fn the_newest_created_at_is_read_from_an_index() {
        let store = SqliteStateStore::connect("sqlite::memory:").await.unwrap();
        let plan: Vec<String> = sqlx::query(sqlx::AssertSqlSafe(format!(
            "EXPLAIN QUERY PLAN {NEWEST_CREATED_AT_SQL}"
        )))
        .fetch_all(&store.pool)
        .await
        .unwrap()
        .iter()
        .map(|row| row.get("detail"))
        .collect();
        assert!(
            plan.iter().any(|l| l.contains("COVERING INDEX")),
            "the newest created_at is read from the rows themselves: {plan:?}"
        );
    }

    /// An old incarnation's rows find their incarnation's newest row (the
    /// unresolved test of the prune predicate) in one index range. Through an
    /// index that did not put the topic id ahead of the creation time, each
    /// old row walked the replacement's rows backwards: two incarnations of
    /// 4,000 rows took 22 s. The bound is generous so a slow machine does not
    /// fail it.
    #[tokio::test]
    async fn the_prune_predicate_stays_linear_across_two_incarnations() {
        let store = SqliteStateStore::connect("sqlite::memory:").await.unwrap();
        let n = 3000u32;
        for i in 0..2 * n {
            let (id, k) = if i < n { ("old", i) } else { ("new", i - n) };
            let m = format!(
                r#"{{"source_type":"kafka","topic":"t","partition":0,"start_offset":{},"end_offset":{},"consumer_group":"g","topic_id":"{id}"}}"#,
                k * 10,
                k * 10 + 9
            );
            sqlx::query(
                "INSERT INTO batches (batch_id, tenant, source_type, source_name, format, \
                 state, progress_start_json, progress_end_json, created_at, updated_at, \
                 claim_gen) VALUES (?, 'd', 'kafka', 't', 'raw', 'batching', ?, ?, ?, \
                 '2020-01-01T00:00:00Z', 0)",
            )
            .bind(format!("b{i:06}"))
            .bind(&m)
            .bind(&m)
            .bind(format!(
                "2030-01-01T{:02}:{:02}:{:02}.000Z",
                (i / 3600) % 24,
                (i / 60) % 60,
                i % 60
            ))
            .execute(&store.pool)
            .await
            .unwrap();
        }
        sqlx::query("UPDATE batches SET state = 'source_committed'")
            .execute(&store.pool)
            .await
            .unwrap();
        let started = std::time::Instant::now();
        let rows = sqlx::query(concat!(
            "SELECT b.batch_id FROM batches b WHERE ",
            prune_predicate_sql!()
        ))
        .bind(BatchState::SourceCommitted.as_str())
        .bind("2031-01-01T00:00:00Z")
        .bind(0)
        .bind(BatchState::Superseded.as_str())
        .fetch_all(&store.pool)
        .await
        .unwrap();
        let elapsed = started.elapsed();
        // Each incarnation keeps its highest row: all but two are candidates.
        assert_eq!(rows.len(), 2 * n as usize - 2);
        assert!(
            elapsed < std::time::Duration::from_secs(5),
            "{} rows over two incarnations took {elapsed:?}: the prune predicate is not linear",
            2 * n
        );
    }

    /// One integer PRAGMA of a ledger file, on a connection of its own with
    /// the ordinary options (which never set the vacuum mode).
    async fn pragma_of(url: &str, pragma: &'static str) -> i64 {
        let mut conn = sqlx::ConnectOptions::connect(&parse_sqlite_opts(url).unwrap())
            .await
            .unwrap();
        sqlx::query_scalar(pragma)
            .fetch_one(&mut conn)
            .await
            .unwrap()
    }

    async fn pool_pragma(store: &SqliteStateStore, pragma: &'static str) -> i64 {
        sqlx::query_scalar(pragma)
            .fetch_one(&store.pool)
            .await
            .unwrap()
    }

    /// #726: a ledger file this code creates is in `auto_vacuum =
    /// INCREMENTAL` (2), whether `connect` or `migrate` creates it, and from
    /// an empty file as `create_owner_only` leaves it; it stays so across a
    /// reopen. An in-memory store is as before (0, `NONE`): it has no file
    /// to give pages back to.
    #[tokio::test]
    async fn a_new_ledger_is_created_with_incremental_auto_vacuum() {
        let dir = tempfile::tempdir().unwrap();
        let url = format!("sqlite://{}", dir.path().join("connect.db").display());
        let store = SqliteStateStore::connect(&url).await.unwrap();
        assert_eq!(pool_pragma(&store, "PRAGMA auto_vacuum").await, 2);
        drop(store);
        let store = SqliteStateStore::connect(&url).await.unwrap();
        assert_eq!(
            pool_pragma(&store, "PRAGMA auto_vacuum").await,
            2,
            "the reopen"
        );
        drop(store);

        let url = format!("sqlite://{}", dir.path().join("migrate.db").display());
        SqliteStateStore::migrate(&url).await.unwrap();
        assert_eq!(pragma_of(&url, "PRAGMA auto_vacuum").await, 2, "migrate");

        let empty = dir.path().join("empty.db");
        std::fs::write(&empty, "").unwrap();
        let url = format!("sqlite://{}", empty.display());
        SqliteStateStore::connect(&url).await.unwrap();
        assert_eq!(
            pragma_of(&url, "PRAGMA auto_vacuum").await,
            2,
            "an empty file"
        );

        let store = SqliteStateStore::connect("sqlite::memory:").await.unwrap();
        assert_eq!(
            pool_pragma(&store, "PRAGMA auto_vacuum").await,
            0,
            "in memory"
        );
    }

    /// #726: a prune gives the pages it freed back to the filesystem. 4,000
    /// rows of about 2 KiB make a file of several MiB; pruning all but the
    /// row the Kafka resume is read from, in passes of 500 as `vtopctl
    /// prune-ledger` runs them, leaves a file under half that size, with
    /// almost no free pages left inside it, intact, and resuming from the same
    /// offset. Before #726 the file kept its size (every freed page stayed on
    /// the freelist).
    #[tokio::test]
    async fn pruning_returns_freed_pages_to_the_file_of_a_new_ledger() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("reclaim.db");
        let url = format!("sqlite://{}", db.display());
        let store = SqliteStateStore::connect(&url).await.unwrap();
        let n = 4000u32;
        let pad = "x".repeat(2000);
        let id = |i: u32| format!("b{i:06}");
        let mut tx = store.pool.begin().await.unwrap();
        for i in 0..n {
            let m = format!(
                r#"{{"source_type":"kafka","topic":"t","partition":0,"start_offset":{},"end_offset":{},"consumer_group":"g"}}"#,
                i * 10,
                i * 10 + 9
            );
            sqlx::query(
                "INSERT INTO batches (batch_id, tenant, source_type, source_name, format, \
                 state, progress_start_json, progress_end_json, error_message, created_at, \
                 updated_at, claim_gen) VALUES (?, 'd', 'kafka', 't', 'raw', 'batching', ?, ?, \
                 ?, ?, '2020-01-01T00:00:00Z', 0)",
            )
            .bind(id(i))
            .bind(&m)
            .bind(&m)
            .bind(&pad)
            .bind(format!(
                "2030-01-01T{:02}:{:02}:{:02}.000Z",
                (i / 3600) % 24,
                (i / 60) % 60,
                i % 60
            ))
            .execute(&mut *tx)
            .await
            .unwrap();
        }
        // Every row but the newest was handed back and retired (prunable on
        // age alone); the newest is the committed row the resume reads.
        sqlx::query("UPDATE batches SET state = 'superseded' WHERE batch_id <> ?")
            .bind(id(n - 1))
            .execute(&mut *tx)
            .await
            .unwrap();
        sqlx::query("UPDATE batches SET state = 'source_committed' WHERE batch_id = ?")
            .bind(id(n - 1))
            .execute(&mut *tx)
            .await
            .unwrap();
        tx.commit().await.unwrap();
        let resume = store.committed_kafka_offsets().await.unwrap();
        assert_eq!(resume.len(), 1, "{resume:?}");
        store
            .execute_raw("PRAGMA wal_checkpoint(TRUNCATE)")
            .await
            .unwrap();
        let before = std::fs::metadata(&db).unwrap().len();
        assert!(
            before > 4 << 20,
            "{n} rows made a file of only {before} bytes: too small to show pages coming back"
        );

        let ids: Vec<String> = (0..n - 1).map(id).collect();
        for chunk in ids.chunks(500) {
            let deleted = store
                .prune_listed("2031-01-01T00:00:00Z", chunk)
                .await
                .unwrap();
            assert_eq!(deleted, chunk.len() as u64);
        }
        store
            .execute_raw("PRAGMA wal_checkpoint(TRUNCATE)")
            .await
            .unwrap();
        let after = std::fs::metadata(&db).unwrap().len();
        let pages = pool_pragma(&store, "PRAGMA page_count").await;
        let free = pool_pragma(&store, "PRAGMA freelist_count").await;
        assert!(
            after < before / 2,
            "pruning {} of {n} rows left the file at {after} bytes, from {before}: freed pages \
             were not given back ({free} of {pages} pages free)",
            n - 1
        );
        assert!(
            free * 20 < pages,
            "{free} of {pages} pages are still free inside the file"
        );
        let check: String = sqlx::query_scalar("PRAGMA integrity_check")
            .fetch_one(&store.pool)
            .await
            .unwrap();
        assert_eq!(check, "ok");
        assert_eq!(store.committed_kafka_offsets().await.unwrap(), resume);
        assert_eq!(store.list_batches().await.unwrap().len(), 1);
    }

    /// `n` rows of about 2 KiB (one page each at the default page size) in
    /// `state`, last written in 2020, ids `r000000` upwards, in a ledger that
    /// holds no other row: a SUPERSEDED row is prunable on age alone, a
    /// BATCHING row never is.
    async fn fill_ledger(store: &SqliteStateStore, n: u32, state: BatchState) -> Vec<String> {
        let pad = "x".repeat(2000);
        let ids: Vec<String> = (0..n).map(|i| format!("r{i:06}")).collect();
        let mut tx = store.pool.begin().await.unwrap();
        for (i, id) in (0u32..).zip(&ids) {
            let m = format!(
                r#"{{"source_type":"kafka","topic":"t","partition":0,"start_offset":{},"end_offset":{},"consumer_group":"g"}}"#,
                i * 10,
                i * 10 + 9
            );
            sqlx::query(
                "INSERT INTO batches (batch_id, tenant, source_type, source_name, format, \
                 state, progress_start_json, progress_end_json, error_message, created_at, \
                 updated_at, claim_gen) VALUES (?, 'd', 'kafka', 't', 'raw', 'batching', ?, ?, \
                 ?, ?, '2020-01-01T00:00:00Z', 0)",
            )
            .bind(id)
            .bind(&m)
            .bind(&m)
            .bind(&pad)
            .bind(format!(
                "2020-01-01T{:02}:{:02}:{:02}.000Z",
                (i / 3600) % 24,
                (i / 60) % 60,
                i % 60
            ))
            .execute(&mut *tx)
            .await
            .unwrap();
        }
        // A row is born BATCHING (trg_batches_insert_as_batching).
        sqlx::query("UPDATE batches SET state = ?")
            .bind(state.as_str())
            .execute(&mut *tx)
            .await
            .unwrap();
        tx.commit().await.unwrap();
        ids
    }

    /// #726, through `prune_committed_history` (the existing test above
    /// prunes through `prune_listed` only): a prune that deletes rows gives
    /// the pages it freed back. 600 one-page rows pruned in one call leave
    /// no free page in the file and a file of under half the pages. Without
    /// the reclaim, every freed page stays on the freelist and the page
    /// count does not move.
    #[tokio::test]
    async fn prune_committed_history_returns_freed_pages_to_the_file() {
        let dir = tempfile::tempdir().unwrap();
        let url = format!("sqlite://{}", dir.path().join("history.db").display());
        let store = SqliteStateStore::connect(&url).await.unwrap();
        let n = 600u32;
        fill_ledger(&store, n, BatchState::Superseded).await;
        let before = pool_pragma(&store, "PRAGMA page_count").await;
        assert!(
            before > i64::from(n),
            "{n} rows of 2 KiB take only {before} pages: too few to show pages coming back"
        );

        let deleted = store
            .prune_committed_history("2031-01-01T00:00:00Z", 1000)
            .await
            .unwrap();
        assert_eq!(deleted, u64::from(n));
        let pages = pool_pragma(&store, "PRAGMA page_count").await;
        let free = pool_pragma(&store, "PRAGMA freelist_count").await;
        assert_eq!(
            free, 0,
            "pruning {n} rows through prune_committed_history left {free} of {pages} pages on \
             the freelist: the freed pages were not given back"
        );
        assert!(
            pages * 2 < before,
            "pruning {n} rows through prune_committed_history left {pages} pages, from {before}"
        );
        let check: String = sqlx::query_scalar("PRAGMA integrity_check")
            .fetch_one(&store.pool)
            .await
            .unwrap();
        assert_eq!(check, "ok");
    }

    /// #726, review of #972: a prune pass that deletes nothing still
    /// returns pages an earlier prune left on the freelist (here deleted
    /// directly, standing in for a backlog larger than one
    /// `incremental_vacuum` step, or a reclaim that lost the busy timeout).
    /// Before, only a pass that deleted rows reclaimed, so on a ledger where
    /// nothing more became prunable the pages stayed in the file for good.
    /// Through all three ways a pass can delete nothing: no row is old
    /// enough, every listed row gained a reason to stay, and no candidate at
    /// all (`prune_with_digest` then passes an empty list). A pass on a file
    /// with an empty freelist leaves the file as it was.
    #[tokio::test]
    async fn a_prune_that_deletes_nothing_returns_pages_left_on_the_freelist() {
        let dir = tempfile::tempdir().unwrap();
        let url = format!("sqlite://{}", dir.path().join("idle.db").display());
        let store = SqliteStateStore::connect(&url).await.unwrap();
        let ids = fill_ledger(&store, 600, BatchState::Batching).await;
        // Contiguous runs of rows, so whole pages go to the freelist.
        let free_rows_below = |bound: &'static str| {
            let store = &store;
            async move {
                sqlx::query("DELETE FROM batches WHERE batch_id < ?")
                    .bind(bound)
                    .execute(&store.pool)
                    .await
                    .unwrap();
                let free = pool_pragma(store, "PRAGMA freelist_count").await;
                assert!(
                    free > 20,
                    "deleting rows below {bound} put only {free} pages on the freelist"
                );
                (free, pool_pragma(store, "PRAGMA page_count").await)
            }
        };

        // Nothing is older than the cutoff.
        let (free, pages) = free_rows_below("r000400").await;
        let deleted = store
            .prune_committed_history("2000-01-01T00:00:00Z", 1000)
            .await
            .unwrap();
        assert_eq!(deleted, 0);
        let left = pool_pragma(&store, "PRAGMA freelist_count").await;
        let now = pool_pragma(&store, "PRAGMA page_count").await;
        assert_eq!(
            left, 0,
            "prune_committed_history deleted no row and left {left} of {free} free pages"
        );
        assert!(
            now <= pages - free,
            "{now} pages, from {pages} with {free} free"
        );

        // Every listed row is still BATCHING: the re-check keeps them all.
        let (free, _) = free_rows_below("r000500").await;
        let deleted = store
            .prune_listed("2031-01-01T00:00:00Z", &ids[500..])
            .await
            .unwrap();
        assert_eq!(deleted, 0);
        let left = pool_pragma(&store, "PRAGMA freelist_count").await;
        assert_eq!(
            left, 0,
            "prune_listed deleted no row and left {left} of {free} free pages"
        );

        // No candidate at all.
        let (free, _) = free_rows_below("r000550").await;
        let deleted = store
            .prune_listed("2031-01-01T00:00:00Z", &[])
            .await
            .unwrap();
        assert_eq!(deleted, 0);
        let left = pool_pragma(&store, "PRAGMA freelist_count").await;
        assert_eq!(
            left, 0,
            "an empty prune_listed left {left} of {free} free pages"
        );

        // Nothing left to return: the file stays as it is.
        let pages = pool_pragma(&store, "PRAGMA page_count").await;
        for _ in 0..2 {
            store
                .prune_committed_history("2000-01-01T00:00:00Z", 1000)
                .await
                .unwrap();
            store
                .prune_listed("2031-01-01T00:00:00Z", &[])
                .await
                .unwrap();
        }
        assert_eq!(
            (
                pool_pragma(&store, "PRAGMA freelist_count").await,
                pool_pragma(&store, "PRAGMA page_count").await
            ),
            (0, pages)
        );
        assert_eq!(store.list_batches().await.unwrap().len(), 50);
    }

    /// Review of #972: a final prune that frees more pages than one
    /// `incremental_vacuum` step returns (2,048) leaves the rest on the
    /// freelist, and nothing is prunable after it. The next passes, which
    /// delete nothing, return the rest a step at a time.
    #[tokio::test]
    async fn pages_past_one_step_come_back_on_the_passes_after_the_last_prune() {
        let dir = tempfile::tempdir().unwrap();
        let url = format!("sqlite://{}", dir.path().join("backlog.db").display());
        let store = SqliteStateStore::connect(&url).await.unwrap();
        let n = 2600u32;
        fill_ledger(&store, n, BatchState::Superseded).await;
        let before = pool_pragma(&store, "PRAGMA page_count").await;
        assert!(
            before > 2048 + 300,
            "{n} rows of 2 KiB take only {before} pages: too few to need two steps"
        );

        let deleted = store
            .prune_committed_history("2031-01-01T00:00:00Z", 10_000)
            .await
            .unwrap();
        assert_eq!(deleted, u64::from(n));
        let left = pool_pragma(&store, "PRAGMA freelist_count").await;
        assert!(
            left > 0,
            "one prune returned every page of {before}: the test needs a backlog past one step"
        );

        for pass in 1..=3 {
            let deleted = store
                .prune_committed_history("2031-01-01T00:00:00Z", 10_000)
                .await
                .unwrap();
            assert_eq!(deleted, 0, "pass {pass}");
        }
        let free = pool_pragma(&store, "PRAGMA freelist_count").await;
        let pages = pool_pragma(&store, "PRAGMA page_count").await;
        assert_eq!(
            free, 0,
            "passes that deleted nothing left {free} of the {left} pages the last prune left \
             on the freelist ({pages} pages)"
        );
        assert!(pages * 4 < before, "{pages} pages, from {before}");
        let check: String = sqlx::query_scalar("PRAGMA integrity_check")
            .fetch_one(&store.pool)
            .await
            .unwrap();
        assert_eq!(check, "ok");
    }

    /// #726: a ledger an earlier release created (`auto_vacuum = NONE`)
    /// keeps its mode: this code never converts a file. A prune of it
    /// succeeds (the `incremental_vacuum` after it does nothing on such a
    /// file) and every other row reads as before. The v0.10.1 fixture,
    /// copied: the fixture itself is never written.
    #[tokio::test]
    async fn an_existing_ledger_in_none_mode_prunes_and_is_not_converted() {
        let fixture = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../vtop-cli/tests/fixtures/ledger-sqlite/v0.10.1/state.db");
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("state.db");
        std::fs::copy(&fixture, &db).unwrap();
        let url = format!("sqlite://{}", db.display());
        assert_eq!(
            pragma_of(&url, "PRAGMA auto_vacuum").await,
            0,
            "the fixture"
        );

        let store = SqliteStateStore::connect(&url).await.unwrap();
        let rows = store.list_batches().await.unwrap();
        let retired = rows
            .iter()
            .find(|r| r.state == BatchState::Superseded)
            .expect("the v0.10.1 fixture holds a retired row")
            .batch_id
            .clone();
        let deleted = store
            .prune_listed("2100-01-01T00:00:00Z", std::slice::from_ref(&retired))
            .await
            .unwrap();
        assert_eq!(deleted, 1);
        assert_eq!(pool_pragma(&store, "PRAGMA auto_vacuum").await, 0);
        let left = store.list_batches().await.unwrap();
        let expected: Vec<_> = rows.into_iter().filter(|r| r.batch_id != retired).collect();
        assert_eq!(left.len(), expected.len());
        for row in &expected {
            let read = store
                .get_batch(&row.batch_id)
                .await
                .unwrap()
                .unwrap_or_else(|| panic!("{} is gone after the prune", row.batch_id));
            assert_eq!(read.state, row.state, "{}", row.batch_id);
            assert_eq!(read.progress_end, row.progress_end, "{}", row.batch_id);
        }
        drop(store);
        assert_eq!(
            pragma_of(&url, "PRAGMA auto_vacuum").await,
            0,
            "after a reopen"
        );
    }

    /// #726: after a write burst grows the WAL past `journal_size_limit`,
    /// the first write once a checkpoint has copied it all back cuts the
    /// `-wal` file to the limit instead of keeping it at the burst's size.
    #[tokio::test]
    async fn the_wal_is_cut_to_the_journal_size_limit() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("wal.db");
        let store = SqliteStateStore::connect(&format!("sqlite://{}", db.display()))
            .await
            .unwrap();
        let wal = dir.path().join("wal.db-wal");
        let limit: u64 = WAL_SIZE_LIMIT_BYTES.parse().unwrap();
        // One transaction of about 12 MiB: a checkpoint cannot run inside it,
        // so the WAL holds all of it.
        let pad = "x".repeat(3000);
        let mut tx = store.pool.begin().await.unwrap();
        for i in 0..3000u32 {
            let rec = test_battery::sample_record(&format!("burst-{i:05}"));
            sqlx::query(
                "INSERT INTO batches (batch_id, tenant, source_type, source_name, format, \
                 state, progress_start_json, progress_end_json, error_message, created_at, \
                 updated_at, claim_gen) VALUES (?, 'd', 'kafka', 't', 'raw', 'batching', ?, ?, \
                 ?, ?, ?, 0)",
            )
            .bind(&rec.batch_id)
            .bind(serde_json::to_string(&rec.progress_start).unwrap())
            .bind(serde_json::to_string(&rec.progress_end).unwrap())
            .bind(&pad)
            .bind(&rec.created_at)
            .bind(&rec.updated_at)
            .execute(&mut *tx)
            .await
            .unwrap();
        }
        tx.commit().await.unwrap();
        let burst = std::fs::metadata(&wal).unwrap().len();
        assert!(
            burst > limit,
            "the burst left a WAL of {burst} bytes, not above the {limit} byte limit"
        );
        sqlx::raw_sql("PRAGMA wal_checkpoint(PASSIVE)")
            .execute(&store.pool)
            .await
            .unwrap();
        store
            .save_batch_state(&test_battery::sample_record("after-the-burst"))
            .await
            .unwrap();
        let cut = std::fs::metadata(&wal).unwrap().len();
        assert!(
            cut <= limit,
            "the WAL is {cut} bytes after a checkpoint and one write; the limit is {limit}"
        );
    }

    /// Puts about 50 pages on the file's freelist: a scratch table of 50
    /// rows of 4,000 bytes, dropped. In either vacuum mode the pages stay on
    /// the freelist until an `incremental_vacuum` returns them.
    const FREE_SOME_PAGES: &str = "CREATE TABLE scratch (x BLOB); \
         WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 50) \
         INSERT INTO scratch SELECT randomblob(4000) FROM n; \
         DROP TABLE scratch";

    /// Closes both pools, so the next connection to the file is the only one.
    async fn close(store: SqliteStateStore) {
        store.pool.close().await;
        store.durable.close().await;
    }

    /// #726, review of #972: a prune pass that deletes nothing on a ledger
    /// with no page to give back only reads two pragmas; it takes no write
    /// lock, so it never waits on an engine writer. `incremental_vacuum`
    /// takes the write lock even when it has nothing to return, so a pass
    /// that ran it here would wait out the 10 second busy timeout behind the
    /// writer that holds the lock for the whole pass.
    #[tokio::test]
    async fn an_idle_prune_pass_does_not_wait_for_a_writer() {
        let dir = tempfile::tempdir().unwrap();
        let url = format!("sqlite://{}", dir.path().join("idle-lock.db").display());
        let store = SqliteStateStore::connect(&url).await.unwrap();
        store
            .save_batch_state(&test_battery::sample_record("kept"))
            .await
            .unwrap();
        assert_eq!(pool_pragma(&store, "PRAGMA auto_vacuum").await, 2);
        assert_eq!(
            pool_pragma(&store, "PRAGMA freelist_count").await,
            0,
            "the test needs a ledger with no page to give back"
        );
        let mut writer = sqlx::ConnectOptions::connect(&parse_sqlite_opts(&url).unwrap())
            .await
            .unwrap();
        sqlx::raw_sql("BEGIN IMMEDIATE")
            .execute(&mut writer)
            .await
            .unwrap();
        let pass = tokio::time::timeout(
            std::time::Duration::from_secs(3),
            store.prune_listed("2031-01-01T00:00:00Z", &[]),
        )
        .await;
        sqlx::raw_sql("ROLLBACK")
            .execute(&mut writer)
            .await
            .unwrap();
        let deleted = pass
            .unwrap_or_else(|_| {
                panic!(
                    "an idle prune pass waited 3 seconds for another writer: it took the write \
                     lock on a ledger with no page to give back"
                )
            })
            .unwrap();
        assert_eq!(deleted, 0);
        assert!(store.get_batch("kept").await.unwrap().is_some());
    }

    /// #726: `holds_returnable_pages` is true only for a file in
    /// INCREMENTAL mode with pages on its freelist. A new ledger (INCREMENTAL)
    /// with an empty freelist has none to give; after a drop it has some;
    /// a ledger an earlier release created (NONE) with pages on its freelist
    /// has none either, because no vacuum this code runs can return them.
    #[tokio::test]
    async fn only_an_incremental_file_with_free_pages_holds_returnable_pages() {
        let dir = tempfile::tempdir().unwrap();
        let url = format!("sqlite://{}", dir.path().join("returnable.db").display());
        let store = SqliteStateStore::connect(&url).await.unwrap();
        assert_eq!(pool_pragma(&store, "PRAGMA auto_vacuum").await, 2);
        assert_eq!(pool_pragma(&store, "PRAGMA freelist_count").await, 0);
        assert!(
            !store.holds_returnable_pages().await,
            "an INCREMENTAL file with an empty freelist"
        );
        store.execute_raw(FREE_SOME_PAGES).await.unwrap();
        let free = pool_pragma(&store, "PRAGMA freelist_count").await;
        assert!(free > 0, "dropping the scratch table freed no page");
        assert!(
            store.holds_returnable_pages().await,
            "an INCREMENTAL file with {free} pages on its freelist"
        );

        let fixture = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../vtop-cli/tests/fixtures/ledger-sqlite/v0.10.1/state.db");
        let db = dir.path().join("none.db");
        std::fs::copy(&fixture, &db).unwrap();
        let store = SqliteStateStore::connect(&format!("sqlite://{}", db.display()))
            .await
            .unwrap();
        store.execute_raw(FREE_SOME_PAGES).await.unwrap();
        assert_eq!(pool_pragma(&store, "PRAGMA auto_vacuum").await, 0);
        let free = pool_pragma(&store, "PRAGMA freelist_count").await;
        assert!(free > 0, "dropping the scratch table freed no page");
        assert!(
            !store.holds_returnable_pages().await,
            "a NONE-mode file with {free} pages on its freelist"
        );
    }

    /// #726: a prune pass that deleted rows always runs the reclaim (its
    /// checkpoint copies the delete back into the file even when the vacuum
    /// has nothing to return); a pass that deleted none runs it only when
    /// the file holds returnable pages. An in-memory store is in NONE mode
    /// with an empty freelist, so here the rows alone decide.
    #[tokio::test]
    async fn a_prune_pass_that_deleted_rows_always_reclaims() {
        let store = SqliteStateStore::connect("sqlite::memory:").await.unwrap();
        assert!(!store.holds_returnable_pages().await);
        assert!(
            !store.reclaim_after_prune(0).await,
            "a pass that deleted nothing reclaimed with no page to give back"
        );
        for deleted in [1, 500] {
            assert!(
                store.reclaim_after_prune(deleted).await,
                "a pass that deleted {deleted} row(s) did not reclaim"
            );
        }
    }

    async fn data_version(conn: &mut sqlx::SqliteConnection) -> i64 {
        sqlx::query_scalar("PRAGMA data_version")
            .fetch_one(conn)
            .await
            .unwrap()
    }

    /// #664: migrating a ledger already at the open version commits no
    /// change to it: every table, column, index and trigger is there, and
    /// the version is not written again. Another connection's `PRAGMA
    /// data_version` moves on every commit that changes the file, and it
    /// stays put across the migration; the write after it shows it would
    /// have moved.
    #[tokio::test]
    async fn migrating_an_up_to_date_ledger_commits_no_change() {
        let dir = tempfile::tempdir().unwrap();
        let url = format!("sqlite://{}", dir.path().join("current.db").display());
        close(SqliteStateStore::connect(&url).await.unwrap()).await;
        assert_eq!(user_version(&url).await, SQLITE_OPEN_VERSION);
        let opts = parse_sqlite_opts(&url).unwrap();
        let mut observer = sqlx::ConnectOptions::connect(&opts).await.unwrap();
        let mut conn = sqlx::ConnectOptions::connect(&opts).await.unwrap();
        let before = data_version(&mut observer).await;
        migrate(&mut conn, Opening::Open, ONE_WAY_STEPS)
            .await
            .unwrap();
        assert_eq!(
            data_version(&mut observer).await,
            before,
            "migrating a ledger at version {SQLITE_OPEN_VERSION} committed a change to it"
        );
        sqlx::raw_sql("PRAGMA user_version = 1")
            .execute(&mut conn)
            .await
            .unwrap();
        assert_ne!(
            data_version(&mut observer).await,
            before,
            "the observer did not see a write: the check above proves nothing"
        );
    }

    /// Of the `ALTER TABLE ... ADD COLUMN` errors, only "duplicate column
    /// name" means the column is already there. Any other one fails the
    /// open: a ledger the engine cannot write (`query_only` here, standing
    /// in for a read-only file or mount) that lacks a column must not open
    /// as if it had it and fail on the first batch write instead. Once it
    /// can be written, the same file opens and gains the column.
    #[tokio::test]
    async fn an_open_that_cannot_add_a_missing_column_fails() {
        let dir = tempfile::tempdir().unwrap();
        let url = format!("sqlite://{}", dir.path().join("read-only.db").display());
        let store = SqliteStateStore::connect(&url).await.unwrap();
        store
            .execute_raw("ALTER TABLE batches DROP COLUMN sealed_at")
            .await
            .unwrap();
        close(store).await;
        let mut conn = sqlx::ConnectOptions::connect(&parse_sqlite_opts(&url).unwrap())
            .await
            .unwrap();
        sqlx::raw_sql("PRAGMA query_only = ON")
            .execute(&mut conn)
            .await
            .unwrap();
        let refused = match migrate_in_transaction(&mut conn, Opening::Open, ONE_WAY_STEPS).await {
            Ok(_) => panic!("a ledger that lacks sealed_at and cannot be written was migrated"),
            Err(e) => e.to_string(),
        };
        assert!(refused.contains("readonly"), "{refused}");
        drop(conn);

        // `save_batch_state` writes sealed_at, so it fails without the column.
        let store = SqliteStateStore::connect(&url).await.unwrap();
        store
            .save_batch_state(&test_battery::sample_record("after"))
            .await
            .unwrap();
        assert!(store.get_batch("after").await.unwrap().is_some());
    }

    /// What a migration reports it changed decides what `migrate` tells the
    /// operator: a column added to a table that already existed is reported
    /// under its own name and no other, and a one-way step only when it was
    /// taken on a file that already held a ledger (a new file is created at
    /// the newest version, which is no step for anyone).
    #[tokio::test]
    async fn a_migration_reports_only_what_it_changed() {
        let dir = tempfile::tempdir().unwrap();
        let url = format!("sqlite://{}", dir.path().join("report.db").display());
        let store = SqliteStateStore::connect(&url).await.unwrap();
        store
            .execute_raw("ALTER TABLE batches DROP COLUMN manifest_version_id")
            .await
            .unwrap();
        close(store).await;
        let mut conn = sqlx::ConnectOptions::connect(&parse_sqlite_opts(&url).unwrap())
            .await
            .unwrap();

        let added = migrate_in_transaction(&mut conn, Opening::Open, ONE_WAY_STEPS)
            .await
            .unwrap();
        assert!(
            !added.sealed_at,
            "adding manifest_version_id was reported as sealed_at"
        );
        assert!(
            !added.verification_class,
            "adding manifest_version_id was reported as verification_class"
        );
        assert!(added.steps.is_empty());

        sqlx::raw_sql("ALTER TABLE batches DROP COLUMN sealed_at")
            .execute(&mut conn)
            .await
            .unwrap();
        let added = migrate_in_transaction(&mut conn, Opening::Open, ONE_WAY_STEPS)
            .await
            .unwrap();
        assert!(added.sealed_at, "adding sealed_at was not reported");
        assert!(!added.verification_class);

        let added = migrate_in_transaction(&mut conn, Opening::Migrate, PROBE_STEPS)
            .await
            .unwrap();
        let taken: Vec<i64> = added.steps.iter().map(|s| s.version).collect();
        assert_eq!(
            taken,
            vec![SQLITE_OPEN_VERSION + 1],
            "the step taken on an existing ledger"
        );

        let mut new = sqlx::ConnectOptions::connect(&parse_sqlite_opts("sqlite::memory:").unwrap())
            .await
            .unwrap();
        let added = migrate_in_transaction(&mut new, Opening::Open, PROBE_STEPS)
            .await
            .unwrap();
        let version: i64 = sqlx::query_scalar("PRAGMA user_version")
            .fetch_one(&mut new)
            .await
            .unwrap();
        assert_eq!(version, SQLITE_OPEN_VERSION + 1, "a new file");
        assert!(
            added.steps.is_empty(),
            "a new file created at the newest version reported a one-way step"
        );
    }
}
