//! Postgres-compatible [`StateStore`] using `sqlx` (Phase 3 of the HA plan).
//!
//! This is the durable, shared ledger for an HA fleet: every engine instance
//! points at the same Postgres-compatible database (PostgreSQL, or a
//! self-HA store such as YugabyteDB / CockroachDB). It is behaviourally
//! identical to the SQLite backend — it passes the same [`crate::test_battery`]
//! — and differs only in the driver (`PgPool`), the `$N` placeholders, the
//! Postgres DDL, and four production concerns SQLite does not have:
//!
//! 1. **Defense in depth.** The verify-before-commit invariant is enforced by
//!    `vtop_core::state_machine` at write time AND by a database trigger, so the
//!    DB rejects an illegal `-> source_committed` transition even if application
//!    logic is ever bypassed. A `CHECK` also constrains the state to the known
//!    enum, and startup refuses a schema whose `CHECK` predates a state this
//!    build writes (`superseded`, #567).
//! 2. **Serialization-failure retry.** Distributed Postgres-compatible stores
//!    can abort a transaction with SQLSTATE `40001`; those are transient, so the
//!    write is retried a bounded number of times.
//! 3. **Transport and credential boundary.** Parsed connection options keep the
//!    URL out of errors, and every non-loopback connection requires
//!    `sslmode=verify-full` using rustls.
//! 4. **Separate migration identity.** Runtime startup performs only a read-only
//!    schema readiness check. DDL is applied explicitly through
//!    [`PgStateStore::migrate`], so the engine role needs table DML, not schema
//!    ownership or `CREATE`/`ALTER` privileges.
//!
//! Compiled only with `--features postgres`.

use crate::audit::{AuditInsert, AuditRow};
use crate::columns::{self, Columns, Holds};
use crate::models::{
    BatchFilter, BatchPatch, BatchRecord, CommittedCursor, CommittedKafkaOffset, CommittedOver,
    FileRange, FileRangeColumns, HeldByAnother, Newest, PathPage, ReplacedContent, RowKey,
    VerificationClass,
};
use crate::store::{
    begins_below, committed_over_of, page_of_a_path, to_the_second, BatchVisitor, CommittedLimits,
    CommittedPathVisitor, FileRangeVisitor, ReadError, ReplacedContentVisitor, StateStore,
    ABOVE_EVERY_ROW, ABOVE_EVERY_TIME, BELOW_EVERY_ROW, NEAREST_ROWS,
};
use async_trait::async_trait;
use futures::TryStreamExt;
use sqlx::postgres::{PgConnectOptions, PgPool, PgPoolOptions, PgSslMode};
use sqlx::ConnectOptions;
use std::net::IpAddr;
use std::str::FromStr;
use std::time::Duration;
use vtop_core::errors::VtopError;
use vtop_core::state_machine::{transition, BatchState};
use vtop_core::types::SourceType;

/// Idempotent DDL owned by the deployment/migration identity. Keeping it in a
/// standalone SQL file makes the exact privileged operation auditable and lets
/// operators apply the same artifact outside the engine if desired.
const MIGRATION: &str = include_str!("../migrations/postgres/0001_state_store.sql");

/// The first non-empty line of the invariant trigger's function body is
/// `-- vtop-state-schema N` (the body starts with the newline after `$fn$`,
/// hence "non-empty"). Startup requires at least this N. 2 is the first
/// body that refuses an insert in any state but batching (#625); a schema from
/// before it carries no marker. 3 is the migration that also admits
/// `superseded` in the state CHECK (#567). The marker lives in the body, not in a
/// `COMMENT ON FUNCTION`, because `CREATE OR REPLACE` replaces the body but
/// keeps a comment: an older release's migrate would leave its older body
/// under the newer comment.
const SCHEMA_MARKER_PREFIX: &str = "-- vtop-state-schema ";
const MIN_SCHEMA_VERSION: u32 = 3;
/// The newest marker this build reads: the one its own migration writes.
/// A higher marker means a newer release migrated the database for a change
/// this build could misread - the marker is bumped for nothing else - so this
/// build refuses it, at startup and in `vtopctl migrate`, rather than run on
/// it or reinstall its older trigger over it (#664). Releases before this one
/// accepted any marker at or above their minimum, and cannot be made to
/// refuse; this is the refusal path for the releases from here on.
const SCHEMA_VERSION: u32 = 3;

/// The schema version the trigger function's body opens with: the first
/// non-empty line. A marker anywhere else, or a missing or unparseable one,
/// is no marker.
fn schema_marker(function_body: Option<&str>) -> Option<u32> {
    function_body
        .and_then(|body| body.lines().map(str::trim).find(|line| !line.is_empty()))
        .and_then(|line| line.strip_prefix(SCHEMA_MARKER_PREFIX))
        .and_then(|v| v.trim().parse::<u32>().ok())
}

/// Whether the trigger function's body opens with a schema version this
/// engine accepts. A missing or older marker is an old schema.
fn schema_marker_is_current(function_body: Option<&str>) -> bool {
    schema_marker(function_body).is_some_and(|v| (MIN_SCHEMA_VERSION..=SCHEMA_VERSION).contains(&v))
}

/// The refusal for a schema a newer release migrated, or `None`.
fn newer_schema_refusal(function_body: Option<&str>) -> Option<VtopError> {
    let marker = schema_marker(function_body).filter(|v| *v > SCHEMA_VERSION)?;
    Some(VtopError::State(format!(
        "PostgreSQL state-store schema marker {marker} (`{SCHEMA_MARKER_PREFIX}{marker}` in the \
         commit-rule trigger) is newer than this release supports (minimum {MIN_SCHEMA_VERSION}, \
         newest {SCHEMA_VERSION}): a newer release has migrated this database. Nothing was \
         started or changed. Run the release that migrated it, or a later one; do not run this \
         release's `vtopctl migrate` against it"
    )))
}

/// Retry budget for transient serialization failures (SQLSTATE 40001). One
/// retry per attempt with a small backoff; a single-node Postgres essentially
/// never hits this, a distributed store occasionally does.
const MAX_SERIALIZATION_RETRIES: u32 = 5;

/// Retry budget for a lost update (the optimistic `AND state = …` guard matched
/// zero rows because another writer moved the row first). Bounded so a genuine
/// livelock cannot spin forever.
const MAX_CONFLICT_RETRIES: u32 = 5;

/// The prune predicate over a candidate row `b`, shared by the prune, the
/// candidate listing and the listed delete (#560) so the three cannot drift.
/// A row is deletable only when a BETTER committed row exists for its unit, so
/// the row the restart reads from always survives: for a file or spool row, a
/// newer one - ordered by (created_at, batch_id), the order committed_cursors
/// reads - for its source path (#564); for a Kafka row of a known topic id,
/// one of its (topic, partition, consumer group, topic id) that ends HIGHER,
/// ties broken by (created_at, batch_id), which is the row
/// committed_kafka_offsets resumes from for that incarnation of the topic
/// (#614; see the SQLite predicate for why that is not the newest-created
/// row); for a Kafka row of no topic id, a newer one of its (topic, partition,
/// consumer group) that has none either, the rule before the id existed. A row
/// of no id is never ranked against one of a known id. A row of a known id is
/// also kept while the id is unresolved (its highest end is above its newest
/// row's end), because committed_kafka_offsets reads the overlap between rows
/// to tell a truncated log from a hole filled, and needs the rows that overlap
/// until the newest row has caught up. Together with the highest-end and
/// newest-of-no-id rules this keeps the unit's newest row, which the adapter
/// falls back to when it cannot learn the topic's id. "Ends higher" is the id's
/// maximum end above the candidate's (one seek on idx_batches_kafka_max_end), or
/// an equal end and a later creation; one row comparison on (end, created_at,
/// batch_id) scanned the id's rows below the candidate's end for every
/// candidate. An incarnation's newest row is read from
/// idx_batches_kafka_id_newest (identity, topic id, creation order).
/// The probes'
/// expressions must stay identical to idx_batches_commit_newest and
/// idx_batches_kafka_max_end in migrations/postgres/0001_state_store.sql. The
/// Kafka literal is `'kafka'` so the partial index's WHERE is implied by the
/// query. A committed file or spool row stays while an older row of the same
/// file that overlaps it is still to be read again, as in the SQLite predicate.
/// A SUPERSEDED row ($4, #567) is deletable on age alone: it is never a
/// restart cursor.
macro_rules! pg_prune_predicate_sql {
    () => {
        "b.updated_at < $2 AND (b.state = $4 OR (b.state = $1 \
          AND CASE \
          WHEN b.source_type = 'kafka' \
           AND (b.progress_end_json::jsonb ->> 'topic_id') IS NOT NULL THEN ( \
            ((b.progress_end_json::jsonb ->> 'end_offset')::bigint) < ( \
              SELECT MAX((n.progress_end_json::jsonb ->> 'end_offset')::bigint) \
              FROM batches n \
              WHERE n.state = $1 \
                AND n.source_type = 'kafka' \
                AND (n.progress_end_json::jsonb ->> 'topic') \
                    = (b.progress_end_json::jsonb ->> 'topic') \
                AND (n.progress_end_json::jsonb ->> 'partition') \
                    = (b.progress_end_json::jsonb ->> 'partition') \
                AND (n.progress_end_json::jsonb ->> 'consumer_group') \
                    = (b.progress_end_json::jsonb ->> 'consumer_group') \
                AND (n.progress_end_json::jsonb ->> 'topic_id') \
                    = (b.progress_end_json::jsonb ->> 'topic_id') \
            ) OR EXISTS ( \
            SELECT 1 FROM batches n \
            WHERE n.state = $1 \
              AND n.source_type = 'kafka' \
              AND (n.progress_end_json::jsonb ->> 'topic') \
                  = (b.progress_end_json::jsonb ->> 'topic') \
              AND (n.progress_end_json::jsonb ->> 'partition') \
                  = (b.progress_end_json::jsonb ->> 'partition') \
              AND (n.progress_end_json::jsonb ->> 'consumer_group') \
                  = (b.progress_end_json::jsonb ->> 'consumer_group') \
              AND (n.progress_end_json::jsonb ->> 'topic_id') \
                  = (b.progress_end_json::jsonb ->> 'topic_id') \
              AND ((n.progress_end_json::jsonb ->> 'end_offset')::bigint) \
                = ((b.progress_end_json::jsonb ->> 'end_offset')::bigint) \
              AND (n.created_at, n.batch_id) > (b.created_at, b.batch_id) \
          )) \
          AND (SELECT MAX((m.progress_end_json::jsonb ->> 'end_offset')::bigint) \
               FROM batches m \
               WHERE m.state = $1 \
                 AND m.source_type = 'kafka' \
                AND (m.progress_end_json::jsonb ->> 'topic') \
                    = (b.progress_end_json::jsonb ->> 'topic') \
                AND (m.progress_end_json::jsonb ->> 'partition') \
                    = (b.progress_end_json::jsonb ->> 'partition') \
                AND (m.progress_end_json::jsonb ->> 'consumer_group') \
                    = (b.progress_end_json::jsonb ->> 'consumer_group') \
                AND (m.progress_end_json::jsonb ->> 'topic_id') \
                    = (b.progress_end_json::jsonb ->> 'topic_id') \
              ) \
            <= (SELECT (w.progress_end_json::jsonb ->> 'end_offset')::bigint \
                FROM batches w \
                WHERE w.state = $1 \
                  AND w.source_type = 'kafka' \
                AND (w.progress_end_json::jsonb ->> 'topic') \
                    = (b.progress_end_json::jsonb ->> 'topic') \
                AND (w.progress_end_json::jsonb ->> 'partition') \
                    = (b.progress_end_json::jsonb ->> 'partition') \
                AND (w.progress_end_json::jsonb ->> 'consumer_group') \
                    = (b.progress_end_json::jsonb ->> 'consumer_group') \
                AND (w.progress_end_json::jsonb ->> 'topic_id') \
                    = (b.progress_end_json::jsonb ->> 'topic_id') \
                ORDER BY w.created_at DESC, w.batch_id DESC LIMIT 1) \
          WHEN b.source_type = 'kafka' THEN EXISTS ( \
            SELECT 1 FROM batches n \
            WHERE n.state = $1 \
              AND n.source_type = 'kafka' \
              AND (n.progress_end_json::jsonb ->> 'topic') \
                  = (b.progress_end_json::jsonb ->> 'topic') \
              AND (n.progress_end_json::jsonb ->> 'partition') \
                  = (b.progress_end_json::jsonb ->> 'partition') \
              AND (n.progress_end_json::jsonb ->> 'consumer_group') \
                  = (b.progress_end_json::jsonb ->> 'consumer_group') \
              AND (n.progress_end_json::jsonb ->> 'topic_id') IS NULL \
              AND (n.created_at, n.batch_id) > (b.created_at, b.batch_id) \
          ) \
          ELSE EXISTS ( \
            SELECT 1 FROM batches n \
            WHERE n.state = $1 \
              AND n.source_type = b.source_type \
              AND COALESCE(n.progress_end_json::jsonb ->> 'path', n.source_name) \
                  = COALESCE(b.progress_end_json::jsonb ->> 'path', b.source_name) \
              AND (n.progress_end_json::jsonb ->> 'partition') \
                  IS NOT DISTINCT FROM (b.progress_end_json::jsonb ->> 'partition') \
              AND (n.progress_end_json::jsonb ->> 'consumer_group') \
                  IS NOT DISTINCT FROM (b.progress_end_json::jsonb ->> 'consumer_group') \
              AND (n.created_at > b.created_at \
                   OR (n.created_at = b.created_at AND n.batch_id > b.batch_id)) \
          ) AND NOT EXISTS ( \
            SELECT 1 FROM batches f \
            WHERE f.state IN ('failed', 'replay_required') \
              AND f.source_type = b.source_type \
              AND COALESCE(f.progress_end_json::jsonb ->> 'path', f.source_name) \
                  = COALESCE(b.progress_end_json::jsonb ->> 'path', b.source_name) \
              AND (f.created_at, f.batch_id) < (b.created_at, b.batch_id) \
              AND (f.progress_end_json::jsonb ->> 'inode') \
                  IS NOT DISTINCT FROM (b.progress_end_json::jsonb ->> 'inode') \
              AND (f.progress_start_json::jsonb ->> 'start_byte')::bigint \
                < (b.progress_end_json::jsonb ->> 'end_byte')::bigint \
              AND (f.progress_end_json::jsonb ->> 'end_byte')::bigint \
                > (b.progress_start_json::jsonb ->> 'start_byte')::bigint \
          ) END))"
    };
}

/// The states the `state_enum` CHECK must admit for this build to write every
/// state it can reach. `superseded` arrived with #567; a schema migrated by an
/// older release refuses it, so startup asks for `vtopctl migrate` instead of
/// failing the first retirement.
///
/// Checked on the constraint itself, not only through the schema marker
/// (version 3 since #567): the marker describes the function body a
/// migration installed, and the CHECK is a separate object. A table restored
/// on its own from an older archive, or a constraint replaced by hand, leaves
/// a current marker over an old CHECK - and an older release's migrate leaves
/// the widened CHECK under its older marker. Either half alone is refused.
const STATE_ADDED_SINCE_FIRST_SCHEMA: &str = "superseded";

/// Handle to the persistent Postgres-compatible state store.
#[derive(Clone)]
pub struct PgStateStore {
    pool: PgPool,
    /// The claim generations this process holds (#557).
    fence: crate::fence::ClaimFence,
}

fn map_sqlx(e: sqlx::Error) -> VtopError {
    let text = redact_postgres_urls(&e.to_string());
    match e.as_database_error().and_then(|db| db.code()) {
        Some(code) if refused(&code) => VtopError::StateRefused(text),
        // The database's own text quotes the value.
        Some(code) if is_of_a_value(&code) => VtopError::StateRefused(format!(
            "PostgreSQL refused a value (SQLSTATE {code}): one in the ledger that is not what \
             its column is for, one that was to be written there, or an option of the connection"
        )),
        _ => VtopError::State(text),
    }
}

/// Whether an SQLSTATE says that asking again gets the same answer: a refused
/// login (class 28), no such database or schema, and class 42: no such table
/// or column, or no privilege on it.
fn refused(sqlstate: &str) -> bool {
    sqlstate.starts_with("28")
        || sqlstate.starts_with("42")
        || matches!(sqlstate, "3D000" | "3F000")
}

/// Whether an SQLSTATE says that a value is not what the statement takes it for
/// (class 22), such as a number that has letters.
fn is_of_a_value(sqlstate: &str) -> bool {
    sqlstate.starts_with("22")
}

fn is_of_a_wrong_value(error: &sqlx::Error) -> bool {
    let code = error.as_database_error().and_then(|db| db.code());
    code.is_some_and(|code| is_of_a_value(&code))
}

/// The condition for a field of a position that is not what it [`Holds`], in the
/// columns `started` and `ended` of [`PgStateStore::positions_of`].
fn is_not(json: &str, field: &str, holds: Holds) -> String {
    let is = format!("jsonb_typeof({json} -> '{field}')");
    let text = format!("{json} ->> '{field}'");
    match holds {
        Holds::Text => format!("{is} IS DISTINCT FROM 'string'"),
        Holds::Number => format!("{is} IS DISTINCT FROM 'number' OR {text} !~ '^[0-9]{{1,19}}$'"),
        Holds::MaybeText => format!("COALESCE({is}, 'null') NOT IN ('null', 'string')"),
        Holds::MaybeNumber => format!(
            "COALESCE({is}, 'null') NOT IN ('null', 'number') OR {text} !~ '^[0-9]{{1,20}}$'"
        ),
    }
}

/// A `(path, inode, end_byte, file_size, content, tail, mtime, ctime, born, prefix)` row of a
/// cursor query. The inode is read as text and parsed here so a u64 above i64::MAX
/// stays exact; a malformed stored fingerprint reads as unknown (#620). A row
/// without a path or an end is an error, as in the SQLite implementation.
fn committed_cursor_of(r: &sqlx::postgres::PgRow) -> Result<CommittedCursor, VtopError> {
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
    let beside_failed: Option<bool> = r.get("beside_failed")?;
    let resume: Option<String> = r.get("resume")?;
    let cursor = CommittedCursor {
        path: r.get("path")?,
        inode: inode.and_then(|i| i.parse().ok()),
        end_byte: end.max(0) as u64,
        observed_size: size.map(|s| s.max(0) as u64),
        content_fingerprint: content
            .as_deref()
            .and_then(crate::models::parse_content_fingerprint),
        observed_mtime: mtime.filter(|m| !m.is_empty()),
        tail_fingerprint: tail
            .as_deref()
            .and_then(crate::models::parse_content_fingerprint),
        observed_ctime: ctime.filter(|c| vtop_core::types::plausible_timestamp(c)),
        observed_born: born.filter(|at| vtop_core::types::plausible_timestamp(at)),
        prefix_digest: prefix
            .as_deref()
            .and_then(crate::models::parse_prefix_digest),
        batch_records: records.and_then(|n| n.try_into().ok()),
        read_from: read_from.and_then(|at| at.try_into().ok()),
        beside_failed: beside_failed == Some(true),
        // No order but `created_at` is kept here (#714).
        passed_over: None,
    };
    Ok(cursor.resumed(resume.as_deref()))
}

/// Remove complete PostgreSQL URLs from any error before it can reach logs or
/// CLI output. `connect_with(PgConnectOptions)` means sqlx normally has no URL
/// string to print, but this is a defense-in-depth boundary for future errors.
fn redact_postgres_urls(message: &str) -> String {
    let mut out = message.to_owned();
    for scheme in ["postgres://", "postgresql://"] {
        while let Some(start) = out.to_ascii_lowercase().find(scheme) {
            let url = vtop_surface::TextUrl::read(&out[start + scheme.len()..]);
            let end = out.len() - url.rest.len();
            out.replace_range(start..end, "[REDACTED POSTGRES URL]");
        }
    }
    out
}

/// The preset address sqlx dials instead of the host, from `hostaddr` in the
/// URL or else `PGHOSTADDR`.
///
/// sqlx has no getter for it, but the URL form of the options carries it, so
/// this reads sqlx's own answer rather than parsing the URL and the
/// environment a second time. sqlx formats the host and user into that URL
/// unescaped and panics if it does not parse; neither matters here, so both
/// are replaced first. The URL holds the password: it must not leave this
/// function.
fn preset_hostaddr(options: &PgConnectOptions) -> Option<String> {
    options
        .clone()
        .host("localhost")
        .username("vtop")
        .to_url_lossy()
        .query_pairs()
        .find(|(key, _)| key == "hostaddr")
        .map(|(_, address)| address.into_owned())
}

fn is_loopback_address(address: &str) -> bool {
    address
        .parse::<IpAddr>()
        .is_ok_and(|address| address.is_loopback())
}

/// Refuse a connection that leaves this host without verified TLS.
///
/// What counts is where sqlx will connect (`PgStream::connect`): a socket
/// directory first, from the URL's host, its `host` parameter or `PGHOST`;
/// then the preset address; and only then the host. A host that is not
/// loopback is refused even when the preset address is.
fn enforce_tls_policy(options: &PgConnectOptions) -> Result<(), VtopError> {
    if matches!(options.get_ssl_mode(), PgSslMode::VerifyFull) {
        return Ok(());
    }
    if options.get_socket().is_some() || options.get_host().starts_with('/') {
        return Ok(());
    }
    let host = options.get_host().trim_matches(|c| matches!(c, '[' | ']'));
    if !host.eq_ignore_ascii_case("localhost") && !is_loopback_address(host) {
        return Err(VtopError::Config(
            "remote PostgreSQL state stores require verified TLS with sslmode=verify-full; configure a trusted root with sslrootcert when the bundled public roots do not contain the database CA"
                .into(),
        ));
    }
    match preset_hostaddr(options) {
        Some(address) if !is_loopback_address(&address) => Err(VtopError::Config(format!(
            "the PostgreSQL state-store connection names a loopback host, but hostaddr sends it \
             to {address}, which is not a loopback address. It comes from hostaddr in the \
             connection string or from PGHOSTADDR in the environment, and it replaces the host. \
             Nothing was connected. If the database is on this host, remove hostaddr and unset \
             PGHOSTADDR. If it is remote, name its host in the connection string and set \
             sslmode=verify-full, with sslrootcert when the bundled public roots do not contain \
             the database CA"
        ))),
        _ => Ok(()),
    }
}

async fn connect_pool(conn_str: &str, max_connections: u32) -> Result<PgPool, VtopError> {
    let options = PgConnectOptions::from_str(conn_str).map_err(|_| {
        VtopError::Config(
            "invalid PostgreSQL state-store connection (connection details redacted)".into(),
        )
    })?;
    enforce_tls_policy(&options)?;
    PgPoolOptions::new()
        .max_connections(max_connections)
        .connect_with(options)
        .await
        .map_err(map_sqlx)
}

fn schema_migration_required() -> VtopError {
    VtopError::State(
        "PostgreSQL state-store schema is missing or outdated; run `vtopctl migrate --config <path>` with the privileged migration identity before starting the engine"
            .into(),
    )
}

/// [`schema_migration_required`], naming what the database reported missing
/// (a column such as `verification_class`, #664, or the table), so the
/// operator can see which release's migration has not run.
fn schema_migration_required_because(what: &str) -> VtopError {
    VtopError::State(format!(
        "PostgreSQL state-store schema is missing or outdated ({}); run `vtopctl migrate --config <path>` with the privileged migration identity before starting the engine",
        redact_postgres_urls(what)
    ))
}

fn map_schema_check(error: sqlx::Error) -> VtopError {
    let what = error
        .as_database_error()
        .map(|database_error| database_error.message().to_owned());
    match error
        .as_database_error()
        .and_then(|database_error| database_error.code())
        .as_deref()
    {
        Some("42P01" | "42703" | "42883" | "3F000") => match what {
            Some(what) => schema_migration_required_because(&what),
            None => schema_migration_required(),
        },
        Some("42501") => VtopError::State(
            "PostgreSQL runtime identity lacks schema/table access; grant USAGE on the state-store schema, SELECT, INSERT, UPDATE on batches, and SELECT, INSERT on audit_events with USAGE on its sequence audit_events_seq_seq"
                .into(),
        ),
        _ => map_sqlx(error),
    }
}

/// True if the error is a transient serialization failure worth retrying.
fn is_serialization_failure(e: &sqlx::Error) -> bool {
    e.as_database_error()
        .and_then(|db| db.code())
        .map(|c| c == "40001")
        .unwrap_or(false)
}

/// Run a fallible DB closure, retrying only on SQLSTATE 40001.
async fn with_retry<T, F, Fut>(mut op: F) -> Result<T, VtopError>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<T, sqlx::Error>>,
{
    let mut attempt = 0;
    loop {
        match op().await {
            Ok(v) => return Ok(v),
            Err(e) if is_serialization_failure(&e) && attempt < MAX_SERIALIZATION_RETRIES => {
                attempt += 1;
                tokio::time::sleep(Duration::from_millis(10 * attempt as u64)).await;
            }
            Err(e) => return Err(map_sqlx(e)),
        }
    }
}

impl PgStateStore {
    /// See the SQLite implementation. `OFFSET 0` keeps the planner from parsing
    /// the JSON again for each field.
    async fn positions_of(
        &self,
        source_type: &SourceType,
    ) -> Result<sqlx::Transaction<'static, sqlx::Postgres>, VtopError> {
        let unknown = columns::of_no_known_source();
        let mut cases = format!(
            " WHEN {unknown} THEN 'source_type' \
              WHEN created_at !~ '^[0-9]{{4}}-[0-9]{{2}}-[0-9]{{2}}T[0-9]{{2}}:[0-9]{{2}}:[0-9]{{2}}' \
              THEN 'created_at'"
        );
        for (column, field, holds) in columns::position_fields(source_type) {
            let json = match *column {
                "progress_start_json" => "started",
                _ => "ended",
            };
            let not = is_not(json, field, *holds);
            cases += &format!(" WHEN {not} THEN '{column}.{field}'");
        }
        let sql = format!(
            "SELECT batch_id, field FROM (SELECT batch_id, CASE{cases} END AS field \
             FROM (SELECT batch_id, source_type, created_at, \
                          progress_start_json::jsonb AS started, \
                          progress_end_json::jsonb AS ended \
                   FROM batches WHERE source_type = $1 OR {unknown} \
                   OFFSET 0) AS positions) AS checked \
             WHERE field IS NOT NULL LIMIT 1"
        );
        let begin = "BEGIN ISOLATION LEVEL REPEATABLE READ, READ ONLY";
        let mut read = self.pool.begin_with(begin).await.map_err(map_sqlx)?;
        let found = sqlx::query(sqlx::AssertSqlSafe(sql))
            .bind(source_type.as_str())
            .fetch_optional(&mut *read)
            .await;
        match found {
            Ok(None) => Ok(read),
            Ok(Some(row)) => {
                let row = Columns::of_batch(&row)?;
                let field: String = row.get("field")?;
                Err(columns::unreadable_position(row.id(), &field))
            }
            Err(e) => match self.first_that_is_not_json(source_type).await? {
                Some(unreadable) => Err(unreadable),
                None => Err(map_sqlx(e)),
            },
        }
    }

    /// The answer of a read, or its error, with the row in it where a text that is not
    /// JSON was the reason. The connection of the read must be free again.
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
        if is_of_a_wrong_value(&error) {
            if let Some(unreadable) = self.first_that_is_not_json(source_type).await? {
                return Err(unreadable);
            }
        }
        Err(map_sqlx(error))
    }

    /// PostgreSQL ends the whole statement on text that is not JSON, and names no
    /// row. Read row by row, only once it did.
    async fn first_that_is_not_json(
        &self,
        source_type: &SourceType,
    ) -> Result<Option<VtopError>, VtopError> {
        let mut rows = sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT batch_id, progress_start_json, progress_end_json FROM batches \
             WHERE source_type = $1 OR {}",
            columns::of_no_known_source()
        )))
        .bind(source_type.as_str())
        .fetch(&self.pool);
        while let Some(row) = rows.try_next().await.map_err(map_sqlx)? {
            let row = Columns::of_batch(&row)?;
            for column in ["progress_start_json", "progress_end_json"] {
                let json: String = row.get(column)?;
                if serde_json::from_str::<serde::de::IgnoredAny>(&json).is_err() {
                    return Ok(Some(columns::unreadable_position(row.id(), column)));
                }
            }
        }
        Ok(None)
    }

    /// Open a runtime connection pool without executing any DDL.
    ///
    /// The connected identity needs only `USAGE` on the schema and
    /// `SELECT, INSERT, UPDATE` on `batches`. Deployments must run
    /// [`Self::migrate`] first with a separate privileged identity.
    pub async fn connect(conn_str: &str) -> Result<Self, VtopError> {
        let pool = connect_pool(conn_str, 10).await?;
        let store = Self {
            pool,
            fence: Default::default(),
        };
        store.check_schema().await?;
        Ok(store)
    }

    /// Apply the PostgreSQL schema and invariant trigger with a privileged
    /// deployment identity. The engine never calls this during startup.
    pub async fn migrate(conn_str: &str) -> Result<(), VtopError> {
        let pool = connect_pool(conn_str, 1).await?;
        // A schema a newer release migrated is left alone: this release's
        // `CREATE OR REPLACE` would install its older trigger body over it
        // (#664).
        let body: Option<String> = sqlx::query_scalar(
            "SELECT p.prosrc \
             FROM pg_catalog.pg_trigger t \
             JOIN pg_catalog.pg_proc p ON p.oid = t.tgfoid \
             WHERE t.tgrelid = to_regclass('batches') \
               AND t.tgname = 'trg_commit_after_verify' \
               AND NOT t.tgisinternal",
        )
        .fetch_optional(&pool)
        .await
        .map_err(map_sqlx)?;
        if let Some(refusal) = newer_schema_refusal(body.as_deref()) {
            return Err(refusal);
        }
        // Whether this run adds the verification class column (#664), or the
        // seal instant (#626), to a table that already holds rows: those rows
        // keep no value, and the operator is told how many.
        let adds_column = |column: &'static str| {
            sqlx::query_scalar::<_, bool>(
                "SELECT to_regclass('batches') IS NOT NULL AND NOT EXISTS ( \
                    SELECT 1 FROM pg_catalog.pg_attribute \
                    WHERE attrelid = to_regclass('batches') \
                      AND attname = $1 AND NOT attisdropped)",
            )
            .bind(column)
            .fetch_one(&pool)
        };
        let adds_class_column = adds_column("verification_class").await.map_err(map_sqlx)?;
        let adds_sealed_at_column = adds_column("sealed_at").await.map_err(map_sqlx)?;
        sqlx::raw_sql(MIGRATION)
            .execute(&pool)
            .await
            .map_err(map_sqlx)?;
        if adds_class_column || adds_sealed_at_column {
            // Best effort (review of #664): the migration has committed, and
            // a failed count must not report it as failed. An exact count, as
            // the message promises a number; migrate is a one-off step.
            let rows = sqlx::query_scalar::<_, i64>("SELECT count(*) FROM batches")
                .fetch_one(&pool)
                .await
                .map_err(|e| redact_postgres_urls(&e.to_string()));
            if adds_class_column {
                match &rows {
                    Ok(rows) => crate::models::log_class_column_added("PostgreSQL", *rows),
                    Err(e) => crate::models::log_class_column_added_uncounted("PostgreSQL", e),
                }
            }
            if adds_sealed_at_column {
                match &rows {
                    Ok(rows) => crate::models::log_sealed_at_column_added("PostgreSQL", *rows),
                    Err(e) => crate::models::log_sealed_at_column_added_uncounted("PostgreSQL", e),
                }
            }
        }
        Self {
            pool,
            fence: Default::default(),
        }
        .check_schema()
        .await
    }

    /// What PostgreSQL did to read a page of
    /// [`StateStore::committed_batches_of_path`]: its plan, with the rows that
    /// each step read. TEST-ONLY.
    #[cfg(any(test, feature = "test-support"))]
    pub async fn work_of_a_page_of_a_path(
        &self,
        path: &str,
        below: (&str, &str),
        limit: u32,
    ) -> Result<Vec<String>, VtopError> {
        let sql = format!("EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF) {BATCHES_OF_PATH}");
        let lines = sqlx::query_scalar(sqlx::AssertSqlSafe(sql))
            .bind(BatchState::SourceCommitted.as_str())
            .bind(SourceType::File.as_str())
            .bind(path)
            .bind(below.0)
            .bind(below.1)
            .bind(i64::from(limit))
            .fetch_all(&self.pool)
            .await;
        lines.map_err(map_sqlx)
    }

    /// Begins a read of the first rows in the order of an index. It is one
    /// snapshot, writes nothing, and ends with a rollback, also where it fails or
    /// is dropped: the settings are gone with it.
    async fn read_in_the_order_of_an_index(
        &self,
    ) -> Result<sqlx::Transaction<'static, sqlx::Postgres>, VtopError> {
        let read = self.pool.begin_with(READ_IN_THE_ORDER_OF_AN_INDEX);
        read.await.map_err(map_sqlx)
    }

    /// A store with one connection, so that each query has the one that the query
    /// before it had. TEST-ONLY.
    #[cfg(any(test, feature = "test-support"))]
    pub async fn connect_once(conn_str: &str) -> Result<Self, VtopError> {
        Ok(Self {
            pool: connect_pool(conn_str, 1).await?,
            fence: Default::default(),
        })
    }

    /// The server process of a connection, and the settings that a query on it
    /// finds. TEST-ONLY.
    #[cfg(any(test, feature = "test-support"))]
    pub async fn settings_of_a_connection(&self) -> Result<(i32, String), VtopError> {
        let row = sqlx::query_as(
            "SELECT pg_backend_pid(), concat_ws(' ', current_setting('enable_sort'), \
             current_setting('transaction_read_only'), \
             current_setting('transaction_isolation'))",
        );
        row.fetch_one(&self.pool).await.map_err(map_sqlx)
    }

    async fn newest_of_file_with(
        &self,
        source_type: &SourceType,
        path: &str,
        inode: u64,
        from: Option<(&str, &str)>,
        limit: u32,
    ) -> Result<Newest, ReadError> {
        let of_path = |sql: &'static str| {
            sqlx::query(sql)
                .bind(BatchState::SourceCommitted.as_str())
                .bind(source_type.as_str())
                .bind(path)
        };
        let first = from.unwrap_or(ABOVE_EVERY_ROW);
        let mut read = self.read_in_the_order_of_an_index().await?;
        let row = of_path(NEWEST_OF_FILE_SQL)
            .bind(inode.to_string())
            .bind(i64::from(limit))
            .bind(first.0)
            .bind(first.1);
        let row = row.fetch_optional(&mut *read).await?;
        let newest = if let Some(row) = row {
            Newest::Is(vec![row_to_record(row)?])
        } else {
            let more = sqlx::query_scalar::<_, bool>(MORE_OF_PATH_SQL)
                .bind(BatchState::SourceCommitted.as_str())
                .bind(source_type.as_str())
                .bind(path)
                .bind(i64::from(limit));
            let more = more.fetch_one(&mut *read).await?;
            match from.is_some() || more {
                true => Newest::NotKnown,
                false => Newest::Absent,
            }
        };
        read.rollback().await?;
        Ok(newest)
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
        let mut read = self.read_in_the_order_of_an_index().await?;
        let rows = sqlx::query(FILES_OF_A_PATH_SQL)
            .bind(BatchState::SourceCommitted.as_str())
            .bind(source_type.as_str())
            .bind(path)
            .bind(below.0)
            .bind(below.1)
            .bind(above.0)
            .bind(above.1)
            .bind(i64::from(limit))
            .fetch_all(&mut *read)
            .await?;
        read.rollback().await?;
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
            .bind(i64::from(limit))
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

    /// [`StateStore::committed_over`], and no more rows read than `limits` says.
    /// Its own function so that a test can set them low, public only for that.
    #[doc(hidden)]
    pub async fn committed_over_within(
        &self,
        source_type: SourceType,
        path: &str,
        inode: u64,
        range: std::ops::Range<u64>,
        after: (&str, &str),
        limits: CommittedLimits,
    ) -> Result<CommittedOver, VtopError> {
        let ask = |reads_starts| {
            let of = (&source_type, path, inode);
            self.committed_over_with(of, range.clone(), after, limits, reads_starts)
        };
        let answer = match ask(true).await {
            Err(ReadError::Database(e)) if is_of_a_wrong_value(&e) => ask(false).await,
            answer => answer,
        };
        self.or_named(answer, &source_type).await
    }

    /// PostgreSQL ends the whole statement on a start that is not JSON, of any row
    /// that it comes by, and 15 cannot be asked whether a text is. Without
    /// `reads_starts` it does not look at the starts. The rows of the file are then
    /// read whole: one with such a start is the error, and one of another file does
    /// not matter.
    async fn committed_over_with(
        &self,
        (source_type, path, inode): (&SourceType, &str, u64),
        range: std::ops::Range<u64>,
        after: (&str, &str),
        limits: CommittedLimits,
        reads_starts: bool,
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
        let mut read = self.read_in_the_order_of_an_index().await?;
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
                .bind(most)
                .bind(reads_starts);
            for row in rows.fetch_all(&mut *read).await? {
                let row = columns::over_of_file(row_to_record(row)?, inode)?;
                if reads_starts || begins_below(&row, range.end) {
                    over.push(row);
                }
            }
        }
        read.rollback().await?;
        Ok(committed_over_of(over, after, is_part))
    }

    /// Execute a raw SQL string against the pool. TEST-ONLY: the battery uses it
    /// to reset the table and to exercise the invariant trigger by writing an
    /// illegal transition straight to the DB (bypassing `update_batch_state`).
    /// Gated so it never exists in a production build, and so the Postgres
    /// driver stays out of the default SQLite-only test build.
    #[cfg(any(test, feature = "test-support"))]
    pub async fn execute_raw(&self, sql: &str) -> Result<(), VtopError> {
        sqlx::raw_sql(sqlx::AssertSqlSafe(sql.to_owned()))
            .execute(&self.pool)
            .await
            .map_err(map_sqlx)?;
        Ok(())
    }

    /// What PostgreSQL did to answer [`StateStore::is_committed_from`] for a
    /// file: its plan, with the rows that each step read. TEST-ONLY.
    #[cfg(any(test, feature = "test-support"))]
    pub async fn work_of_is_committed_from(
        &self,
        path: &str,
        inode: u64,
        at: u64,
    ) -> Result<Vec<String>, VtopError> {
        let sql = format!("EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF) {IS_COMMITTED_FROM_SQL}");
        let lines = sqlx::query_scalar(sqlx::AssertSqlSafe(sql))
            .bind(BatchState::SourceCommitted.as_str())
            .bind(SourceType::File.as_str())
            .bind(path)
            .bind(inode.to_string())
            .bind(i64::try_from(at).unwrap_or(i64::MAX))
            .bind(NEAREST_ROWS)
            .fetch_all(&self.pool)
            .await;
        lines.map_err(map_sqlx)
    }

    /// What PostgreSQL did for each question that [`StateStore::committed_over`]
    /// can ask about a file: the most rows it may read for it, and its plan, with
    /// the rows that each step read. TEST-ONLY.
    #[cfg(any(test, feature = "test-support"))]
    pub async fn work_of_committed_over(
        &self,
        path: &str,
        inode: u64,
        range: std::ops::Range<u64>,
        after: &str,
    ) -> Result<Vec<(i64, Vec<String>)>, VtopError> {
        let limits = CommittedLimits::OF_A_QUESTION;
        let since = to_the_second(after).to_owned();
        let at = |at: u64| i64::try_from(at).unwrap_or(i64::MAX);
        let of_path = |sql: &str| {
            let sql = format!("EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF) {sql}");
            sqlx::query_scalar::<_, String>(sqlx::AssertSqlSafe(sql))
                .bind(BatchState::SourceCommitted.as_str())
                .bind(SourceType::File.as_str())
                .bind(path.to_owned())
        };
        let inode = inode.to_string();
        let page = i64::from(crate::path_walk::ROWS_OF_A_PAGE);
        let mut asked = vec![
            (
                page,
                of_path(NEWEST_OF_FILE_SQL)
                    .bind(inode.clone())
                    .bind(page)
                    .bind(ABOVE_EVERY_ROW.0)
                    .bind(ABOVE_EVERY_ROW.1),
            ),
            (page + 1, of_path(MORE_OF_PATH_SQL).bind(page)),
            (
                page,
                of_path(FILES_OF_A_PATH_SQL)
                    .bind(since.clone())
                    .bind("")
                    .bind(BELOW_EVERY_ROW.0)
                    .bind(BELOW_EVERY_ROW.1)
                    .bind(page),
            ),
            (
                limits.since + 1,
                of_path(MORE_SINCE_SQL)
                    .bind(since.clone())
                    .bind(limits.since),
            ),
            (
                limits.nearest + 1,
                of_path(MORE_AT_THE_END_SQL)
                    .bind(at(range.end))
                    .bind(limits.nearest),
            ),
        ];
        let all = [
            (OVER_WITHOUT_A_TIME_SQL, limits.nearest),
            (OVER_FIRST_SQL, limits.since),
        ];
        let parts = OVER_PARTS.map(|sql| (sql, limits.nearest));
        for (sql, most) in all.into_iter().chain(parts) {
            let query = of_path(sql)
                .bind(inode.clone())
                .bind(at(range.start))
                .bind(at(range.end))
                .bind(since.clone())
                .bind(most)
                .bind(true);
            asked.push((most, query));
        }
        let mut read = self.read_in_the_order_of_an_index().await?;
        let mut work = Vec::new();
        for (most, query) in asked {
            work.push((most, query.fetch_all(&mut *read).await.map_err(map_sqlx)?));
        }
        read.rollback().await.map_err(map_sqlx)?;
        Ok(work)
    }

    /// The answer of the query that read every row of the path, before it was
    /// cut down to a part of it. TEST-ONLY: the new one is compared with it.
    #[cfg(any(test, feature = "test-support"))]
    pub async fn committed_over_from_the_whole_path(
        &self,
        source_type: &SourceType,
        path: &str,
        inode: u64,
        range: std::ops::Range<u64>,
    ) -> Result<(Vec<BatchRecord>, Vec<BatchRecord>), VtopError> {
        let rows = sqlx::query(concat!(
            "WITH of_file AS ( \
                 SELECT *, ROW_NUMBER() OVER (ORDER BY created_at DESC, batch_id DESC) AS rn \
                 FROM batches WHERE state = $1 AND source_type = $2 \
                   AND COALESCE(progress_end_json::jsonb ->> 'path', source_name) = $3 \
                   AND progress_end_json::jsonb ->> 'inode' = $4 \
             ) SELECT rn, \
                 ((progress_end_json::jsonb ->> 'end_byte')::bigint > $5 \
                   AND (progress_start_json::jsonb ->> 'start_byte')::bigint < $6) AS is_over, ",
            batch_columns!(),
            " FROM of_file \
             WHERE rn = 1 \
                OR ((progress_end_json::jsonb ->> 'end_byte')::bigint > $5 \
                    AND (progress_start_json::jsonb ->> 'start_byte')::bigint < $6) \
             ORDER BY rn DESC"
        ))
        .bind(BatchState::SourceCommitted.as_str())
        .bind(source_type.as_str())
        .bind(path)
        .bind(inode.to_string())
        .bind(i64::try_from(range.start).unwrap_or(i64::MAX))
        .bind(i64::try_from(range.end).unwrap_or(i64::MAX))
        .fetch_all(&self.pool)
        .await
        .map_err(map_sqlx)?;
        let (mut newest, mut over) = (Vec::new(), Vec::new());
        for row in rows {
            let of = Columns::of_batch(&row)?;
            let is_newest = of.get::<i64>("rn")? == 1;
            let is_over = of.get::<Option<bool>>("is_over")? == Some(true);
            let row = row_to_record(row)?;
            if is_newest {
                newest.push(row.clone());
            }
            if is_over {
                over.push(row);
            }
        }
        Ok((newest, over))
    }

    async fn check_schema(&self) -> Result<(), VtopError> {
        // First, the schema marker. The trigger must be enabled and call a
        // function whose body carries a current schema marker, not merely
        // exist by name (a missing table is reported as needing migrate): a schema restored
        // from an older archive, never re-migrated, or re-migrated by an older
        // release keeps the name with an older body, and a restore that
        // disabled the trigger may never have enabled it again.
        let body: Option<String> = sqlx::query_scalar(
            "SELECT p.prosrc \
             FROM pg_catalog.pg_trigger t \
             JOIN pg_catalog.pg_proc p ON p.oid = t.tgfoid \
             WHERE t.tgrelid = 'batches'::regclass \
               AND t.tgname = 'trg_commit_after_verify' \
               AND NOT t.tgisinternal \
               AND t.tgenabled IN ('O', 'A')",
        )
        .fetch_optional(&self.pool)
        .await
        .map_err(map_schema_check)?;
        if let Some(refusal) = newer_schema_refusal(body.as_deref()) {
            return Err(refusal);
        }
        if !schema_marker_is_current(body.as_deref()) {
            return Err(schema_migration_required());
        }

        // Listing every runtime column makes an old/partial schema fail during
        // startup instead of halfway through a batch. This is a SELECT only.
        // The list every whole-row read names (`batch_columns!`). After the
        // marker (review of #664): a newer release may drop or rename one of
        // these, and its schema must be refused as newer, not sent to a
        // `vtopctl migrate` that then refuses it.
        sqlx::query(concat!(
            "SELECT ",
            batch_columns!(),
            " FROM batches WHERE FALSE"
        ))
        .fetch_optional(&self.pool)
        .await
        .map_err(map_schema_check)?;

        // The state CHECK must admit every state this build writes (#567),
        // under a current marker or not: see STATE_ADDED_SINCE_FIRST_SCHEMA.
        // Without it the first retirement would fail at runtime; refuse to
        // start instead, with the same guidance as any other outdated schema.
        let admits_every_state: bool = sqlx::query_scalar(
            "SELECT EXISTS ( \
                SELECT 1 FROM pg_catalog.pg_constraint \
                WHERE conrelid = 'batches'::regclass \
                  AND conname = 'state_enum' \
                  AND contype = 'c' \
                  AND pg_catalog.pg_get_constraintdef(oid) LIKE '%''' || $1 || '''%' \
             )",
        )
        .bind(STATE_ADDED_SINCE_FIRST_SCHEMA)
        .fetch_one(&self.pool)
        .await
        .map_err(map_schema_check)?;
        if !admits_every_state {
            return Err(schema_migration_required());
        }

        // The audit table (#694): `prune-ledger`, `replay` and `migrate`
        // refuse to run without it, so an engine of this release refuses a
        // schema that lacks it, naming it, rather than leave the first
        // replay to find out.
        sqlx::query(concat!(
            "SELECT ",
            audit_columns!(),
            " FROM audit_events WHERE FALSE"
        ))
        .fetch_optional(&self.pool)
        .await
        .map_err(map_schema_check)?;
        Ok(())
    }

    async fn get_state(&self, batch_id: &str) -> Result<BatchState, VtopError> {
        let row = sqlx::query("SELECT state FROM batches WHERE batch_id = $1")
            .bind(batch_id)
            .fetch_optional(&self.pool)
            .await
            .map_err(map_sqlx)?
            .ok_or_else(|| VtopError::NotFound(format!("batch {batch_id}")))?;
        let of = Columns::new(&row, columns::BATCHES, batch_id);
        let state: String = of.get("state")?;
        BatchState::from_str(&state).map_err(|e| of.unreadable("state", &e.to_string()))
    }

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

/// A page of a path's committed rows, the newest first
/// ([`StateStore::committed_batches_of_path`]). The path's expression is the one
/// `idx_batches_commit_newest` has.
const BATCHES_OF_PATH: &str = concat!(
    "SELECT ",
    batch_columns!(),
    " FROM batches WHERE state = $1 AND source_type = $2 \
     AND COALESCE(progress_end_json::jsonb ->> 'path', source_name) = $3 \
     AND (created_at, batch_id) < ($4, $5) \
     ORDER BY created_at DESC, batch_id DESC LIMIT $6"
);

/// Every row, newest first: one statement, so one instant of the ledger.
const LIST_BATCHES: &str = concat!(
    "SELECT ",
    batch_columns!(),
    " FROM batches ORDER BY created_at DESC"
);

/// [`StateStore::for_each_file_range`]: see the SQLite statement.
const FILE_RANGES_SQL: &str = "SELECT batch_id, source_name, state, \
        progress_end_json::jsonb ->> 'inode' AS inode, \
        (progress_start_json::jsonb ->> 'start_byte')::bigint AS began, \
        (progress_end_json::jsonb ->> 'end_byte')::bigint AS ended, \
        progress_end_json::jsonb ->> 'content_fingerprint' AS content, \
        progress_end_json::jsonb ->> 'prefix_digest' AS prefix \
     FROM batches WHERE source_type = $1 AND source_name = ANY($2) \
       AND progress_end_json::jsonb ->> 'resume' IS NULL \
     ORDER BY created_at DESC, batch_id DESC";

/// See the SQLite store: the same question, by the same index.
const IS_COMMITTED_FROM_SQL: &str = "SELECT EXISTS ( \
        SELECT 1 FROM ( \
            SELECT progress_end_json::jsonb ->> 'inode' AS inode FROM batches \
             WHERE state = $1 AND source_type = $2 \
               AND COALESCE(progress_end_json::jsonb ->> 'path', source_name) = $3 \
               AND COALESCE((progress_end_json::jsonb ->> 'end_byte')::bigint, -1) > 0 AND COALESCE((progress_end_json::jsonb ->> 'end_byte')::bigint, -1) <= $5 \
             ORDER BY COALESCE((progress_end_json::jsonb ->> 'end_byte')::bigint, -1) DESC LIMIT $6 \
        ) AS below WHERE inode = $4 \
     ) OR EXISTS ( \
        SELECT 1 FROM ( \
            SELECT progress_end_json::jsonb ->> 'inode' AS inode, \
                   (progress_start_json::jsonb ->> 'start_byte')::bigint AS began \
              FROM batches \
             WHERE state = $1 AND source_type = $2 \
               AND COALESCE(progress_end_json::jsonb ->> 'path', source_name) = $3 \
               AND COALESCE((progress_end_json::jsonb ->> 'end_byte')::bigint, -1) > $5 \
             ORDER BY COALESCE((progress_end_json::jsonb ->> 'end_byte')::bigint, -1) LIMIT $6 \
        ) AS above WHERE inode = $4 AND began <= $5 \
     )";

/// The committed rows of one path, in the words of the two indexes that have
/// them in an order.
macro_rules! committed_of_path {
    () => {
        "state = $1 AND source_type = $2 \
         AND COALESCE(progress_end_json::jsonb ->> 'path', source_name) = $3"
    };
}

/// The end of a row, in the words of idx_batches_commit_cursor.
macro_rules! end_of_row {
    () => {
        "COALESCE((progress_end_json::jsonb ->> 'end_byte')::bigint, -1)"
    };
}

/// Begins the reads of [`StateStore::committed_over`]. One snapshot: a row must
/// not be missing from every part because it was written between two of them.
///
/// Each part is the first rows in an order that one index has. Without
/// statistics of the path, PostgreSQL 15 and 18 took another index, read every
/// row and sorted them: 300,000 for an answer from 10,000. So it is for a path
/// that was just written, and for a ledger that was just restored. With them,
/// one plan for a path of 20,000 rows read the whole table and sorted it. Without
/// the sort only the index with the order is left, and no other setting is
/// needed. It ends with the transaction. Every statement here must ask for an
/// order: one that does not is free to take any index
/// (`every_read_in_the_order_of_an_index_asks_for_an_order`).
const READ_IN_THE_ORDER_OF_AN_INDEX: &str = "\
    BEGIN ISOLATION LEVEL REPEATABLE READ, READ ONLY; SET LOCAL enable_sort = off";

/// [`StateStore::newest_of_file`]: see the SQLite store, which asks the same
/// questions. Here the time alone orders the rows, so one row is the newest.
const NEWEST_OF_FILE_SQL: &str = concat!(
    "SELECT ",
    batch_columns!(),
    " FROM (SELECT * FROM batches WHERE ",
    committed_of_path!(),
    " AND (created_at, batch_id) <= ($6, $7) \
       ORDER BY created_at DESC, batch_id DESC LIMIT $5) AS of_path \
     WHERE progress_end_json::jsonb ->> 'inode' = $4 LIMIT 1"
);

const MORE_OF_PATH_SQL: &str = concat!(
    "SELECT EXISTS (SELECT 1 FROM batches WHERE ",
    committed_of_path!(),
    " ORDER BY created_at DESC, batch_id DESC LIMIT 1 OFFSET $4)"
);

const FILES_OF_A_PATH_SQL: &str = concat!(
    "SELECT progress_end_json::jsonb ->> 'inode' AS inode, created_at, batch_id \
     FROM batches WHERE ",
    committed_of_path!(),
    " AND (created_at, batch_id) < ($4, $5) AND (created_at, batch_id) > ($6, $7) \
     ORDER BY created_at DESC, batch_id DESC LIMIT $8"
);

/// [`StateStore::committed_over`]: see the SQLite store.
const MORE_SINCE_SQL: &str = concat!(
    "SELECT EXISTS (SELECT 1 FROM batches WHERE ",
    committed_of_path!(),
    " AND created_at >= $4 ORDER BY created_at, batch_id LIMIT 1 OFFSET $5)"
);

/// Asked as a range, so that the order is not one of equal values, which any
/// index would have. Without an order PostgreSQL 15 took the index on the state,
/// and read every committed row of the ledger.
const MORE_AT_THE_END_SQL: &str = concat!(
    "SELECT EXISTS (SELECT 1 FROM batches WHERE ",
    committed_of_path!(),
    " AND ",
    end_of_row!(),
    " >= $4 AND ",
    end_of_row!(),
    " <= $4 ORDER BY ",
    end_of_row!(),
    " LIMIT 1 OFFSET $5)"
);

/// The `LIMIT` keeps the planner from parsing the JSON again for each condition.
macro_rules! over_of_the_first {
    ($which:expr) => {
        concat!(
            "SELECT ",
            batch_columns!(),
            " FROM (SELECT *, CASE WHEN $9 THEN progress_start_json::jsonb END AS started, \
                          progress_end_json::jsonb AS ended FROM batches WHERE ",
            committed_of_path!(),
            " AND ",
            $which,
            " LIMIT $8) AS of_path \
             WHERE (ended ->> 'inode' = $4 \
                 OR ($4 <> '0' \
                   AND (jsonb_typeof(ended -> 'inode') IS DISTINCT FROM 'number' \
                     OR ended ->> 'inode' !~ '^[0-9]+$'))) \
               AND (created_at >= $7 OR created_at < '1') \
               AND CASE jsonb_typeof(ended -> 'end_byte') WHEN 'number' \
                 THEN (ended ->> 'end_byte')::numeric > $5 \
                   OR (ended ->> 'end_byte')::numeric < 0 \
                 ELSE TRUE END \
               AND CASE jsonb_typeof(started -> 'start_byte') WHEN 'number' \
                 THEN (started ->> 'start_byte')::numeric < $6 \
                 ELSE TRUE END"
        )
    };
}

const OVER_FIRST_SQL: &str = over_of_the_first!("created_at >= $7 ORDER BY created_at, batch_id");

const OVER_LAST_SQL: &str =
    over_of_the_first!("created_at >= $7 ORDER BY created_at DESC, batch_id DESC");

const OVER_ENDING_IN_SQL: &str = over_of_the_first!(concat!(
    end_of_row!(),
    " > $5 AND ",
    end_of_row!(),
    " <= $6 ORDER BY ",
    end_of_row!(),
    " DESC"
));

const OVER_ENDING_ABOVE_SQL: &str =
    over_of_the_first!(concat!(end_of_row!(), " > $6 ORDER BY ", end_of_row!()));

const OVER_WITHOUT_A_TIME_SQL: &str =
    over_of_the_first!("created_at < '1' ORDER BY created_at, batch_id");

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
impl StateStore for PgStateStore {
    async fn save_batch_state(&self, rec: &BatchRecord) -> Result<(), VtopError> {
        crate::store::require_batching_insert(rec)?;
        let ps = serde_json::to_string(&rec.progress_start)?;
        let pe = rec.progress_end_json()?;
        // Plain INSERT: a duplicate batch_id must fail on the primary key, never
        // overwrite a possibly-committed row.
        with_retry(|| {
            sqlx::query(
                r#"INSERT INTO batches
                   (batch_id, tenant, source_type, source_name, format, state,
                    progress_start_json, progress_end_json, object_uri, manifest_uri,
                    object_sha256, manifest_sha256, manifest_version_id, object_size_bytes,
                    record_count, error_message, owner, lease_expires_at, created_at, updated_at,
                    sealed_at)
                   VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20,
                    $21)"#,
            )
            .bind(&rec.batch_id)
            .bind(&rec.tenant)
            .bind(rec.source_type.as_str())
            .bind(&rec.source_name)
            .bind(rec.format.as_str())
            .bind(rec.state.as_str())
            .bind(&ps)
            .bind(&pe)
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
        })
        .await?;
        self.fence.created(&rec.batch_id);
        Ok(())
    }

    async fn update_batch_state(
        &self,
        batch_id: &str,
        to: BatchState,
        patch: &BatchPatch,
    ) -> Result<(), VtopError> {
        // Read -> validate -> conditional write, retried on a lost update.
        //
        // The UPDATE only applies if the row is STILL in the state we validated
        // against (`AND state = $11`). In an HA fleet two instances could both
        // read the same state, both validate, and both write; the guard makes
        // the loser's UPDATE affect zero rows. Rather than surface that as a hard
        // error to the orchestrator (which does not retry), re-read and
        // re-validate: if the batch's new state still permits the intended
        // transition, retry the write transparently; if it no longer does (e.g.
        // another writer already advanced it), `transition` returns the correct
        // error on the next pass. A genuinely illegal transition therefore still
        // fails immediately - only a lost update loops. The 40001 serialization
        // retry sits inside, on the write itself.
        //
        // The write is ALSO conditional on the claim generation this process
        // holds (#557): the state guard alone lets an engine whose lease
        // lapsed write over the engine that claimed the row, because state
        // names recur. A lost claim is not a lost update — retrying cannot
        // help — so it is reported at once. A row this process holds no
        // generation for is refused (see the fence module).
        crate::store::require_class_only_at_verified(batch_id, to, patch)?;
        let held = self.fence.held(batch_id);
        let mut attempt = 0;
        loop {
            let current = self.get_state(batch_id).await?;
            let validated = transition(current, to)?;
            let held = held.ok_or_else(|| crate::fence::not_held(batch_id))?;
            let now = chrono::Utc::now().to_rfc3339();
            let expected = current.as_str();
            let rows = with_retry(|| {
                sqlx::query(
                    r#"UPDATE batches SET
                         state = $1,
                         object_uri = COALESCE($2, object_uri),
                         manifest_uri = COALESCE($3, manifest_uri),
                         object_sha256 = COALESCE($4, object_sha256),
                         manifest_sha256 = COALESCE($5, manifest_sha256),
                         manifest_version_id = COALESCE($6, manifest_version_id),
                         object_size_bytes = COALESCE($7, object_size_bytes),
                         record_count = COALESCE($8, record_count),
                         error_message = COALESCE($9, error_message),
                         updated_at = $10,
                         verification_class = CASE WHEN $14 THEN $15 ELSE verification_class END
                       WHERE batch_id = $11 AND state = $12 AND claim_gen = $13"#,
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
                .bind(&now)
                .bind(batch_id)
                .bind(expected)
                .bind(held)
                // As SQLite: the transition to VERIFIED writes the class it
                // was given, NULL included (#664).
                .bind(validated == BatchState::Verified)
                .bind(patch.verification_class.map(VerificationClass::as_str))
                .execute(&self.pool)
            })
            .await?
            .rows_affected();

            if rows >= 1 {
                self.fence.wrote(batch_id, validated, held);
                return Ok(());
            }
            let row = sqlx::query("SELECT claim_gen FROM batches WHERE batch_id = $1")
                .bind(batch_id)
                .fetch_optional(&self.pool)
                .await
                .map_err(map_sqlx)?;
            let actual: Option<i64> = match &row {
                Some(row) => Some(Columns::new(row, columns::BATCHES, batch_id).get("claim_gen")?),
                None => None,
            };
            if let Some(actual) = actual.filter(|actual| *actual != held) {
                self.fence.lost(batch_id, held);
                return Err(crate::fence::claim_lost(batch_id, held, actual));
            }
            // Lost update: the row's state changed between our read and write.
            attempt += 1;
            if attempt > MAX_CONFLICT_RETRIES {
                return Err(VtopError::State(format!(
                    "persistent concurrent state change for batch {batch_id} after {attempt} attempts"
                )));
            }
            tokio::time::sleep(Duration::from_millis(5 * attempt as u64)).await;
        }
    }

    async fn get_batch(&self, batch_id: &str) -> Result<Option<BatchRecord>, VtopError> {
        let row = sqlx::query(concat!(
            "SELECT ",
            batch_columns!(),
            " FROM batches WHERE batch_id = $1"
        ))
        .bind(batch_id)
        .fetch_optional(&self.pool)
        .await
        .map_err(map_sqlx)?;
        row.map(row_to_record).transpose()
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
        let mut rows =
            sqlx::query("SELECT batch_id FROM batches ORDER BY created_at DESC").fetch(&self.pool);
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
        let mut sql = sqlx::QueryBuilder::<sqlx::Postgres>::new("SELECT batch_id FROM batches");
        let mut and = " WHERE ";
        if !filter.states.is_empty() {
            let states: Vec<&str> = filter.states.iter().map(BatchState::as_str).collect();
            sql.push(and).push("state = ANY(");
            sql.push_bind(states).push(")");
            and = " AND ";
        }
        if let Some(part) = &filter.source {
            sql.push(and).push("strpos(source_name, ");
            sql.push_bind(part.as_str()).push(") > 0");
            and = " AND ";
        }
        if let Some(least) = filter.least_created_at() {
            // By bytes, as the text is written to be compared.
            sql.push(and).push("created_at COLLATE \"C\" >= ");
            sql.push_bind(least);
        }
        sql.push(" ORDER BY created_at COLLATE \"C\" DESC, batch_id DESC");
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
        let rows = sqlx::query(
            "SELECT MIN(batch_id) AS batch_id, owner, source_type, COUNT(*) AS batches, \
             MAX(lease_expires_at) AS lease_until FROM batches WHERE state NOT IN ($1, $2) \
             AND owner <> $3 AND lease_expires_at > $4 \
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
        let rows = sqlx::query(
            "SELECT batch_id, object_uri FROM batches \
             WHERE state = $1 AND object_uri IS NOT NULL \
             AND ($2::text IS NULL OR substr(object_uri, 1, length($2::text)) = $2::text) \
             ORDER BY created_at DESC LIMIT $3",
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
        let rows = sqlx::query(concat!(
            "SELECT ",
            batch_columns!(),
            " FROM batches WHERE batch_id = ANY($1)"
        ))
        .bind(batch_ids)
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
        // See the SQLite implementation (#624).
        let renewed = with_retry(|| {
            sqlx::query(
                "UPDATE batches SET lease_expires_at = $1 WHERE batch_id = $2 AND claim_gen = $3",
            )
            .bind(&lease_until)
            .bind(batch_id)
            .bind(held)
            .execute(&self.pool)
        })
        .await?
        .rows_affected();
        Ok(renewed == 1)
    }

    async fn claim_incomplete_batches(
        &self,
        owner: &str,
        now: &str,
        lease_until: &str,
    ) -> Result<Vec<BatchRecord>, VtopError> {
        // ONE atomic statement claims (see the SQLite impl for the invariant
        // argument); instants are normalized to canonical UTC because the
        // comparison is textual. Routed through with_retry like every other
        // write: concurrent fleet recoveries must not fail startup on a
        // transient serialization error (SQLSTATE 40001).
        let now = crate::store::normalize_rfc3339_utc("now", now)?;
        let lease_until = crate::store::normalize_rfc3339_utc("lease_until", lease_until)?;
        let (now, lease_until) = (now.as_str(), lease_until.as_str());
        // RETURNING gives exactly the rows THIS statement claimed, with the
        // generation it set (see the SQLite implementation and #557).
        let claimed = with_retry(|| {
            sqlx::query(concat!(
                "UPDATE batches SET owner = $1, lease_expires_at = $2, updated_at = $3, \
                        claim_gen = claim_gen + 1 \
                 WHERE state NOT IN ($4, $5) \
                   AND (owner IS NULL OR owner = $1 OR lease_expires_at IS NULL OR lease_expires_at <= $3) \
                 RETURNING ",
                batch_columns!()
            ))
            .bind(owner)
            .bind(lease_until)
            .bind(now)
            .bind(BatchState::SourceCommitted.as_str())
            .bind(BatchState::Superseded.as_str())
            .fetch_all(&self.pool)
        })
        .await?;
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
        // Aggregated in SQL — see the SQLite impl and #77. The column is TEXT,
        // so cast to jsonb; markers are internally tagged (fields at top level).
        let mut read = self.positions_of(&source_type).await?;
        let rows = sqlx::query(
            "SELECT MIN(batch_id) AS batch_id, progress_end_json::jsonb ->> 'path' AS path, \
                    MAX((progress_end_json::jsonb ->> 'end_byte')::bigint) AS end_byte \
             FROM batches WHERE state = $1 AND source_type = $2 \
             GROUP BY progress_end_json::jsonb ->> 'path'",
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
        // See the SQLite implementation and #77: the newest committed row per
        // path, by (created_at, batch_id) - stored fixed-width, so text order
        // is time order, and the order pruning keeps - with its own end byte.
        // The markers column is TEXT, so cast to jsonb; markers are internally
        // tagged (fields at top level). The inode is read as text and parsed
        // here so a u64 above i64::MAX stays exact.
        //
        // `beside_failed` is joined and not asked with `IN`: PostgreSQL hashes
        // the list of an `IN` only while it expects it to fit into work_mem,
        // and past that walks it for every cursor. A FULL JOIN is never a
        // nested loop, whatever the planner expects of a table that was not
        // analyzed, and what it sorts or hashes can go to disk. COALESCE keeps
        // the planner from turning it into a LEFT JOIN, which can be one.
        let mut read = self.positions_of(&source_type).await?;
        let rows = sqlx::query(
            "WITH committed AS ( \
                 SELECT progress_end_json::jsonb ->> 'path' AS path, \
                        progress_end_json::jsonb ->> 'inode' AS inode, \
                        (progress_end_json::jsonb ->> 'end_byte')::bigint AS end_byte, \
                        (progress_end_json::jsonb ->> 'file_size')::bigint AS file_size, \
                        progress_end_json::jsonb ->> 'content_fingerprint' AS content, \
                        progress_end_json::jsonb ->> 'tail_fingerprint' AS tail, \
                        progress_end_json::jsonb ->> 'mtime' AS mtime, \
                        progress_end_json::jsonb ->> 'ctime' AS ctime, \
                        progress_end_json::jsonb ->> 'born' AS born, \
                        progress_end_json::jsonb ->> 'prefix_digest' AS prefix, \
                        progress_end_json::jsonb ->> 'resume' AS resume, \
                        record_count AS records, \
                        (progress_end_json::jsonb ->> 'start_byte')::bigint AS read_from, \
                        created_at, batch_id \
                 FROM batches WHERE state = $1 AND source_type = $2 \
             ), latest AS ( \
                 SELECT batch_id, path, inode, end_byte, file_size, content, tail, mtime, ctime, born, prefix, resume, records, read_from, ROW_NUMBER() OVER ( \
                            PARTITION BY path ORDER BY created_at DESC, batch_id DESC) AS rn \
                 FROM committed \
             ), newest AS ( \
                 SELECT * FROM latest WHERE rn = 1 \
             ), again AS ( \
                 SELECT DISTINCT progress_end_json::jsonb ->> 'path' AS path, \
                        progress_end_json::jsonb ->> 'inode' AS inode, \
                        (progress_end_json::jsonb ->> 'end_byte')::bigint AS end_byte \
                 FROM batches WHERE state IN ($3, $4, $5) AND source_type = $2 \
             ) \
             SELECT n.batch_id, n.path, n.inode, n.end_byte, n.file_size, n.content, n.tail, n.mtime, n.ctime, n.born, n.prefix, \
                    n.resume, n.records, n.read_from, \
                    (a.path IS NOT NULL OR b.path IS NOT NULL) AS beside_failed \
             FROM newest n \
             FULL JOIN again a \
                 ON a.path = n.path AND a.inode = n.inode AND a.end_byte = n.end_byte \
             FULL JOIN again b \
                 ON b.path = n.path AND b.inode = n.inode AND b.end_byte = n.read_from \
             WHERE COALESCE(n.rn, 0) = 1",
        )
        .bind(BatchState::SourceCommitted.as_str())
        .bind(source_type.as_str())
        .bind(BatchState::Failed.as_str())
        .bind(BatchState::ReplayRequired.as_str())
        .bind(BatchState::Superseded.as_str())
        .fetch_all(&mut *read)
        .await
        .map_err(map_sqlx)?;
        rows.iter().map(committed_cursor_of).collect()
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
        // See the SQLite implementation (#621): `committed_cursors`,
        // partitioned by path and inode instead of by path.
        let mut read = self.positions_of(&source_type).await?;
        let mut rows = sqlx::query(
            "WITH committed AS ( \
                 SELECT progress_end_json::jsonb ->> 'path' AS path, \
                        progress_end_json::jsonb ->> 'inode' AS inode, \
                        (progress_end_json::jsonb ->> 'end_byte')::bigint AS end_byte, \
                        (progress_end_json::jsonb ->> 'file_size')::bigint AS file_size, \
                        progress_end_json::jsonb ->> 'content_fingerprint' AS content, \
                        progress_end_json::jsonb ->> 'tail_fingerprint' AS tail, \
                        progress_end_json::jsonb ->> 'mtime' AS mtime, \
                        progress_end_json::jsonb ->> 'ctime' AS ctime, \
                        progress_end_json::jsonb ->> 'born' AS born, \
                        progress_end_json::jsonb ->> 'prefix_digest' AS prefix, \
                        progress_end_json::jsonb ->> 'resume' AS resume, \
                        record_count AS records, \
                        (progress_end_json::jsonb ->> 'start_byte')::bigint AS read_from, \
                        created_at, batch_id \
                 FROM batches WHERE state = $1 AND source_type = $2 \
             ), latest AS ( \
                 SELECT path, inode, end_byte, file_size, content, tail, mtime, ctime, born, prefix, resume, records, read_from, \
                        created_at, batch_id, ROW_NUMBER() OVER ( \
                            PARTITION BY path, inode ORDER BY created_at DESC, batch_id DESC) AS rn \
                 FROM committed \
             ), newest AS ( \
                 SELECT * FROM latest WHERE rn = 1 \
             ), again AS ( \
                 SELECT DISTINCT progress_end_json::jsonb ->> 'path' AS path, \
                        progress_end_json::jsonb ->> 'inode' AS inode, \
                        (progress_end_json::jsonb ->> 'end_byte')::bigint AS end_byte \
                 FROM batches WHERE state IN ($3, $4, $5) AND source_type = $2 \
             ) \
             SELECT n.batch_id, n.path, n.inode, n.end_byte, n.file_size, n.content, n.tail, n.mtime, n.ctime, n.born, n.prefix, \
                    n.resume, n.records, n.read_from, \
                    (a.path IS NOT NULL OR b.path IS NOT NULL) AS beside_failed \
             FROM newest n \
             FULL JOIN again a \
                 ON a.path = n.path AND a.inode = n.inode AND a.end_byte = n.end_byte \
             FULL JOIN again b \
                 ON b.path = n.path AND b.inode = n.inode AND b.end_byte = n.read_from \
             WHERE COALESCE(n.rn, 0) = 1 \
             ORDER BY n.path, n.created_at DESC, n.batch_id DESC",
        )
        .bind(BatchState::SourceCommitted.as_str())
        .bind(source_type.as_str())
        .bind(BatchState::Failed.as_str())
        .bind(BatchState::ReplayRequired.as_str())
        .bind(BatchState::Superseded.as_str())
        .fetch(&mut *read);
        // A path's rows are together (`ORDER BY path`).
        let mut files: Vec<CommittedCursor> = Vec::new();
        while let Some(row) = rows.try_next().await.map_err(map_sqlx)? {
            let cursor = committed_cursor_of(&row)?;
            if files.first().is_some_and(|first| first.path != cursor.path) {
                visit(std::mem::take(&mut files))?;
            }
            files.push(cursor);
        }
        if !files.is_empty() {
            visit(files)?;
        }
        Ok(())
    }

    async fn for_each_replaced_content(
        &self,
        source_type: SourceType,
        visit: &mut ReplacedContentVisitor<'_>,
    ) -> Result<(), VtopError> {
        // See the SQLite implementation. The markers are read again by the
        // primary key.
        let mut rows = sqlx::query(
            "WITH committed AS ( \
                 SELECT progress_end_json::jsonb ->> 'path' AS path, \
                        progress_end_json::jsonb ->> 'inode' AS inode, \
                        (progress_start_json::jsonb ->> 'start_byte')::bigint AS began, \
                        (progress_end_json::jsonb ->> 'end_byte')::bigint AS ended, \
                        created_at, batch_id \
                 FROM batches WHERE state = $1 AND source_type = $2 \
                   AND progress_end_json::jsonb ->> 'resume' IS NULL \
             ), followed AS ( \
                 SELECT batch_id, ended, LEAD(began) OVER of_file AS next_began, \
                        LEAD(created_at) OVER of_file AS replaced_at \
                 FROM committed \
                 WINDOW of_file AS (PARTITION BY path, inode ORDER BY created_at, batch_id) \
             ) \
             SELECT b.batch_id AS batch_id, b.progress_end_json::jsonb ->> 'path' AS path, \
                    b.progress_end_json::jsonb ->> 'inode' AS inode, \
                    f.ended AS end_byte, \
                    (b.progress_end_json::jsonb ->> 'file_size')::bigint AS file_size, \
                    b.progress_end_json::jsonb ->> 'content_fingerprint' AS content, \
                    b.progress_end_json::jsonb ->> 'tail_fingerprint' AS tail, \
                    b.progress_end_json::jsonb ->> 'prefix_digest' AS prefix, \
                    NULL::text AS resume, \
                    NULL::text AS mtime, NULL::text AS ctime, NULL::text AS born, NULL::bigint AS records, \
                    NULL::bigint AS read_from, NULL::boolean AS beside_failed, \
                    f.replaced_at AS replaced_at \
             FROM followed f JOIN batches b ON b.batch_id = f.batch_id \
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
            .bind(paths)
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
        let answer = self
            .newest_of_file_with(&source_type, path, inode, from, limit)
            .await;
        self.or_named(answer, &source_type).await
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

    async fn committed_kafka_offsets(&self) -> Result<Vec<CommittedKafkaOffset>, VtopError> {
        // See the SQLite implementation: per (topic, partition, consumer
        // group, topic id), the HIGHEST end offset any committed row of a
        // known id reached, the NEWEST row's end for rows of no id, and the
        // newest row's end for an id whose log was truncated (two committed rows of
        // the id whose ranges overlap).
        let mut read = self.positions_of(&SourceType::Kafka).await?;
        let rows = sqlx::query(
            "WITH committed AS ( \
                 SELECT progress_end_json::jsonb ->> 'topic' AS topic, \
                        (progress_end_json::jsonb ->> 'partition')::bigint AS part, \
                        progress_end_json::jsonb ->> 'consumer_group' AS grp, \
                        progress_end_json::jsonb ->> 'topic_id' AS tid, \
                        COALESCE( \
                            (progress_start_json::jsonb ->> 'start_offset')::bigint, \
                            (progress_end_json::jsonb ->> 'start_offset')::bigint) \
                            AS start_offset, \
                        (progress_end_json::jsonb ->> 'end_offset')::bigint AS end_offset, \
                        created_at, batch_id \
                 FROM batches WHERE state = $1 AND source_type = $2 \
             ), ordered AS ( \
                 SELECT topic, part, grp, tid, start_offset, \
                        MAX(end_offset) OVER ( \
                            PARTITION BY topic, part, grp, tid \
                            ORDER BY start_offset, end_offset, batch_id \
                            ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS prior_max \
                 FROM committed WHERE tid IS NOT NULL \
             ), broken AS ( \
                 SELECT DISTINCT topic, part, grp, tid FROM ordered \
                 WHERE prior_max >= start_offset \
             ), ranked AS ( \
                 SELECT batch_id, topic, part, grp, tid, end_offset, \
                        ROW_NUMBER() OVER ( \
                            PARTITION BY topic, part, grp, tid \
                            ORDER BY CASE WHEN tid IS NULL THEN 0 ELSE end_offset END DESC, \
                                     created_at DESC, batch_id DESC) AS rn, \
                        FIRST_VALUE(end_offset) OVER ( \
                            PARTITION BY topic, part, grp, tid \
                            ORDER BY created_at DESC, batch_id DESC) AS id_newest_end, \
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
             SELECT r.batch_id, r.topic, r.part, r.grp, r.tid, \
                    CASE WHEN b.tid IS NOT NULL THEN r.id_newest_end ELSE r.end_offset END \
                        AS end_offset, \
                    CASE WHEN r.tid IS NOT DISTINCT FROM r.newest_tid THEN r.newest_end END \
                        AS newest_end, r.first_start \
             FROM ranked r \
             LEFT JOIN broken b ON b.topic = r.topic AND b.part = r.part AND b.grp = r.grp \
                               AND b.tid = r.tid \
             WHERE r.rn = 1",
        )
        .bind(BatchState::SourceCommitted.as_str())
        .bind(SourceType::Kafka.as_str())
        .fetch_all(&mut *read)
        .await
        .map_err(map_sqlx)?;
        let offsets = rows.iter().map(|row| -> Result<_, VtopError> {
            let row = Columns::of_batch(row)?;
            Ok(CommittedKafkaOffset {
                topic: row.get("topic")?,
                partition: columns::partition(&row)?,
                consumer_group: row.get("grp")?,
                topic_id: row.get("tid")?,
                end_offset: row.get("end_offset")?,
                newest_end: row.get("newest_end")?,
                first_start: row.get("first_start")?,
                passed_over: None,
            })
        });
        offsets.collect()
    }

    async fn newest_created_at(&self) -> Result<Option<chrono::DateTime<chrono::Utc>>, VtopError> {
        // Text order is time order (`canonical_created_at`); compared as
        // bytes, whatever the database's collation.
        let newest: Option<String> =
            sqlx::query_scalar("SELECT MAX(created_at COLLATE \"C\") FROM batches")
                .fetch_one(&self.pool)
                .await
                .map_err(map_sqlx)?;
        if let Ok(newest) = crate::store::parse_newest_created_at(newest) {
            return Ok(newest);
        }
        let row = sqlx::query(
            "SELECT batch_id FROM batches ORDER BY created_at COLLATE \"C\" DESC LIMIT 1",
        )
        .fetch_one(&self.pool)
        .await
        .map_err(map_sqlx)?;
        Err(Columns::of_batch(&row)?.unreadable("created_at", crate::store::NOT_A_TIME))
    }

    async fn list_incomplete_batches(&self) -> Result<Vec<BatchRecord>, VtopError> {
        let rows = sqlx::query(concat!(
            "SELECT ",
            batch_columns!(),
            " FROM batches WHERE state NOT IN ($1, $2) ORDER BY created_at ASC"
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
        // Ranges and not NOT IN, which no index answers.
        let rows = sqlx::query(concat!(
            "SELECT ",
            batch_columns!(),
            " FROM batches WHERE (state < $1 OR (state > $1 AND state < $2) OR state > $2) \
              AND source_type = $3 ORDER BY created_at ASC"
        ))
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
                " FROM batches WHERE state = $1 ORDER BY created_at ASC"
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
            " FROM batches WHERE source_type = $1 AND source_name = $2 AND state = $3 \
             AND object_sha256 = $4 ORDER BY created_at ASC, batch_id ASC"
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
        // Same predicate as the SQLite store: a row is deletable only when a
        // better committed row exists for its unit - a newer one for a file
        // or spool path (review of #564), a higher-ending one for a Kafka
        // (topic, partition, consumer group) - so the restart cursor's row
        // always survives. The probes' expressions must stay identical to
        // idx_batches_commit_newest and idx_batches_kafka_max_end in
        // migrations/postgres/0001_state_store.sql, which bound them.
        let result = with_retry(|| {
            sqlx::query(concat!(
                "DELETE FROM batches WHERE batch_id IN ( \
                    SELECT b.batch_id FROM batches b WHERE ",
                pg_prune_predicate_sql!(),
                " LIMIT $3 )"
            ))
            .bind(BatchState::SourceCommitted.as_str())
            .bind(older_than)
            .bind(i64::from(limit))
            .bind(BatchState::Superseded.as_str())
            .execute(&self.pool)
        })
        .await?;
        Ok(result.rows_affected())
    }

    async fn prune_candidates(
        &self,
        older_than: &str,
        limit: u32,
    ) -> Result<Vec<BatchRecord>, VtopError> {
        let rows = with_retry(|| {
            sqlx::query(concat!(
                "SELECT ",
                batch_columns!(),
                " FROM batches WHERE batch_id IN ( \
                    SELECT b.batch_id FROM batches b WHERE ",
                pg_prune_predicate_sql!(),
                " LIMIT $3 ) ORDER BY created_at, batch_id"
            ))
            .bind(BatchState::SourceCommitted.as_str())
            .bind(older_than)
            .bind(i64::from(limit))
            .bind(BatchState::Superseded.as_str())
            .fetch_all(&self.pool)
        })
        .await?;
        rows.into_iter().map(row_to_record).collect()
    }

    async fn prune_listed(&self, older_than: &str, batch_ids: &[String]) -> Result<u64, VtopError> {
        if batch_ids.is_empty() {
            return Ok(0);
        }
        let result = with_retry(|| {
            sqlx::query(concat!(
                "DELETE FROM batches WHERE batch_id IN ( \
                    SELECT b.batch_id FROM batches b \
                    WHERE b.batch_id = ANY($3) AND ",
                pg_prune_predicate_sql!(),
                " )"
            ))
            .bind(BatchState::SourceCommitted.as_str())
            .bind(older_than)
            .bind(batch_ids)
            .bind(BatchState::Superseded.as_str())
            .execute(&self.pool)
        })
        .await?;
        Ok(result.rows_affected())
    }

    async fn append_audit(
        &self,
        row: &AuditInsert,
        keyring: &vtop_core::manifest::ManifestKeyring,
    ) -> Result<AuditRow, VtopError> {
        // One transaction, under an advisory lock every writer takes, from
        // reading the last link to inserting the next: two writers cannot
        // chain to the same row. An advisory lock rather than LOCK TABLE,
        // which the runtime role (SELECT, INSERT) may not take in a mode
        // that excludes another inserter.
        let mut tx = self.pool.begin().await.map_err(map_sqlx)?;
        sqlx::query("SELECT pg_advisory_xact_lock(hashtext('vtop-audit-chain'))")
            .execute(&mut *tx)
            .await
            .map_err(map_sqlx)?;
        let last = sqlx::query("SELECT seq, hash FROM audit_events ORDER BY seq DESC LIMIT 1")
            .fetch_optional(&mut *tx)
            .await
            .map_err(map_sqlx)?;
        let previous: Option<String> = match &last {
            Some(last) => Some(Columns::of_audit_event(last)?.get("hash")?),
            None => None,
        };
        let (hash, chain) = crate::audit::link_for(previous.as_deref(), &row.record, keyring);
        let version = i32::try_from(row.audit_version).map_err(|_| {
            VtopError::State(format!(
                "audit_version {} is out of range",
                row.audit_version
            ))
        })?;
        let seq: i64 = sqlx::query_scalar(
            "INSERT INTO audit_events (audit_id, time, action, outcome, actor, target, \
             audit_version, record, prev_hash, hash, chain) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11) RETURNING seq",
        )
        .bind(&row.audit_id)
        .bind(&row.time)
        .bind(&row.action)
        .bind(&row.outcome)
        .bind(&row.actor)
        .bind(&row.target)
        .bind(version)
        .bind(&row.record)
        .bind(&previous)
        .bind(&hash)
        .bind(&chain)
        .fetch_one(&mut *tx)
        .await
        .map_err(map_sqlx)?;
        tx.commit().await.map_err(map_sqlx)?;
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

    async fn list_audit(&self, after_seq: i64, limit: u32) -> Result<Vec<AuditRow>, VtopError> {
        let rows = with_retry(|| {
            sqlx::query(concat!(
                "SELECT ",
                audit_columns!(),
                " FROM audit_events WHERE seq > $1 ORDER BY seq LIMIT $2"
            ))
            .bind(after_seq)
            .bind(i64::from(limit))
            .fetch_all(&self.pool)
        })
        .await?;
        rows.iter().map(row_to_audit).collect()
    }
}

fn row_to_audit(row: &sqlx::postgres::PgRow) -> Result<AuditRow, VtopError> {
    let row = Columns::of_audit_event(row)?;
    Ok(AuditRow {
        seq: row.get("seq")?,
        audit_id: row.get("audit_id")?,
        time: row.get("time")?,
        action: row.get("action")?,
        outcome: row.get("outcome")?,
        actor: row.get("actor")?,
        target: row.get("target")?,
        audit_version: i64::from(row.get::<i32>("audit_version")?),
        record: row.get("record")?,
        prev_hash: row.get("prev_hash")?,
        hash: row.get("hash")?,
        chain: row.get("chain")?,
    })
}

/// The row as a record.
fn row_to_record(row: sqlx::postgres::PgRow) -> Result<BatchRecord, VtopError> {
    columns::batch_record(&row)
}

#[cfg(test)]
mod security_tests {
    use super::*;

    fn options(url: &str) -> PgConnectOptions {
        PgConnectOptions::from_str(url).unwrap()
    }

    /// Without a sort the server has to take the index that has the order, if there
    /// is one to take: without an order it can take any. Which one it does take
    /// depends on its release and its statistics, so the statements are read here.
    #[test]
    fn every_read_in_the_order_of_an_index_asks_for_an_order() {
        let read = [
            ("NEWEST_OF_FILE_SQL", NEWEST_OF_FILE_SQL),
            ("MORE_OF_PATH_SQL", MORE_OF_PATH_SQL),
            ("FILES_OF_A_PATH_SQL", FILES_OF_A_PATH_SQL),
            ("MORE_SINCE_SQL", MORE_SINCE_SQL),
            ("MORE_AT_THE_END_SQL", MORE_AT_THE_END_SQL),
            ("OVER_WITHOUT_A_TIME_SQL", OVER_WITHOUT_A_TIME_SQL),
            ("OVER_FIRST_SQL", OVER_FIRST_SQL),
        ];
        let parts = OVER_PARTS.map(|sql| ("OVER_PARTS", sql));
        for (name, sql) in read.into_iter().chain(parts) {
            let (order, limit) = (sql.find(" ORDER BY "), sql.find(" LIMIT "));
            assert!(order.is_some() && order < limit, "{name}: {sql}");
        }
        // None is missing above.
        let mut readers = 0;
        for function in include_str!("pg_store.rs").split("\n    }\n") {
            let begun = concat!("self.read_in_the_order_", "of_an_index()");
            if !function.contains(begun) {
                continue;
            }
            readers += 1;
            let words = function.split(|c: char| !(c.is_ascii_uppercase() || c == '_'));
            for word in words.filter(|word| word.ends_with("_SQL")) {
                let is_known = read.iter().any(|(name, _)| *name == word);
                assert!(is_known, "{word} is not looked at");
            }
        }
        assert!(readers >= 4, "{readers}");
    }

    #[test]
    fn only_a_current_schema_marker_passes_startup() {
        let body = |marker: &str| format!("\n{marker}\nBEGIN\n    RETURN NEW;\nEND;\n");
        for refused in [
            "",
            "-- vtop-state-schema",
            "-- vtop-state-schema x",
            "-- vtop-state-schema 1",
            // #625's marker: its schema predates the #567 state CHECK.
            "-- vtop-state-schema 2",
            "vtop-state-schema 3",
            "-- must be inserted as batching",
        ] {
            assert!(
                !schema_marker_is_current(Some(&body(refused))),
                "{refused:?}"
            );
        }
        assert!(!schema_marker_is_current(None));
        // Only the first non-empty line counts.
        assert!(!schema_marker_is_current(Some(
            "\nBEGIN\n-- vtop-state-schema 3\n    RETURN NEW;\nEND;\n"
        )));
        assert!(!schema_marker_is_current(Some(
            "\n-- an earlier comment\n-- vtop-state-schema 3\nBEGIN\nEND;\n"
        )));
        assert!(schema_marker_is_current(Some(&body(
            "-- vtop-state-schema 3"
        ))));
        // A newer release's marker is not current: it is refused as newer,
        // naming the marker and the versions this release reads (#664).
        assert!(!schema_marker_is_current(Some(&body(
            "    -- vtop-state-schema 4"
        ))));
        let refusal = newer_schema_refusal(Some(&body("-- vtop-state-schema 4")))
            .expect("a newer marker is refused")
            .to_string();
        for part in [
            "schema marker 4",
            "-- vtop-state-schema 4",
            "minimum 3",
            "newest 3",
        ] {
            assert!(refusal.contains(part), "{part:?} missing from: {refusal}");
        }
        for not_newer in ["-- vtop-state-schema 3", "-- vtop-state-schema 2", ""] {
            assert!(newer_schema_refusal(Some(&body(not_newer))).is_none());
        }
    }

    #[test]
    fn remote_postgres_requires_hostname_verified_tls() {
        for url in [
            "postgres://vtop:secret@db.example/vtop",
            "postgres://vtop:secret@db.example/vtop?sslmode=disable",
            "postgres://vtop:secret@db.example/vtop?sslmode=require",
            "postgres://vtop:secret@db.example/vtop?sslmode=verify-ca",
        ] {
            let err = enforce_tls_policy(&options(url)).unwrap_err().to_string();
            assert!(err.contains("sslmode=verify-full"), "{url}: {err}");
            assert!(!err.contains("secret"));
        }

        enforce_tls_policy(&options(
            "postgres://vtop:secret@db.example/vtop?sslmode=verify-full",
        ))
        .unwrap();
    }

    #[test]
    fn loopback_postgres_may_use_plaintext_for_local_development() {
        for url in [
            "postgres://vtop:secret@localhost/vtop?sslmode=disable",
            "postgres://vtop:secret@127.0.0.1/vtop?sslmode=disable",
            "postgres://vtop:secret@[::1]/vtop?sslmode=disable",
        ] {
            enforce_tls_policy(&options(url)).unwrap();
        }
    }

    /// What `enforce_tls_policy` relies on: the URL form of sqlx's options
    /// carries `hostaddr`, and building it does not panic on a host or user
    /// that does not fit in a URL unescaped.
    #[test]
    fn the_preset_address_is_read_back_from_sqlx() {
        let url = "postgres://localhost/vtop?hostaddr=192.0.2.1";
        assert_eq!(preset_hostaddr(&options(url)).as_deref(), Some("192.0.2.1"));

        let awkward = options("postgres://vtop:p%40ss%2Fword@localhost/vtop?hostaddr=2001:db8::1")
            .host("not a host")
            .username("a/b?c#d");
        assert_eq!(preset_hostaddr(&awkward).as_deref(), Some("2001:db8::1"));
    }

    #[test]
    fn postgres_urls_are_removed_from_errors() {
        let secret = "highly-sensitive-password";
        let message = format!(
            "connection to postgres://vtop:{secret}@db.example/vtop?sslmode=disable failed; fallback postgresql://other:{secret}@db2/vtop refused"
        );
        let redacted = redact_postgres_urls(&message);
        assert!(!redacted.contains(secret));
        assert!(!redacted.contains("vtop:"));
        assert_eq!(redacted.matches("[REDACTED POSTGRES URL]").count(), 2);

        // A password that holds what usually ends a URL in a message.
        for password in ["SEC)RET", "SEC]RET", "SEC'RET", "SEC/RET", "SEC RET"] {
            assert_eq!(
                redact_postgres_urls(&format!(
                    "connecting to 'postgres://vtop:{password}@[::1]:5432/vtop' failed"
                )),
                "connecting to '[REDACTED POSTGRES URL]' failed",
                "{password:?}"
            );
        }
    }
}
