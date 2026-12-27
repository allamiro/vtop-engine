//! Reads of ledger columns that end in an error, never in a panic.
//!
//! `sqlx::Row::get` panics on a value of another type, on a NULL and on a
//! missing column. No release writes such a value, but a hand can, and so can a
//! disk. Both stores read every column through [`Columns`]: the error names the
//! table, the column and the row, and never the value.
//!
//! A position (a file's end byte, a partition's end offset) is checked before it
//! is used ([`position_fields`]): in SQL a damaged one can read as 0 or as
//! absent, and a start would then take its source for not archived, or for
//! archived further than it is.

use crate::models::{resume_in, sealed_at_column, BatchRecord, VerificationClass};
use sqlx::{ColumnIndex, Decode, Row, Type, TypeInfo, ValueRef};
use std::collections::BTreeMap;
use std::str::FromStr;
use std::sync::Mutex;
use std::time::{Duration, Instant};
use vtop_core::errors::VtopError;
use vtop_core::state_machine::BatchState;
use vtop_core::types::{ProgressMarker, SourceType, TelemetryFormat};

pub(crate) const BATCHES: &str = "batches";
const AUDIT_EVENTS: &str = "audit_events";

/// What a column is read as. The driver reads a NULL of SQLite as 0 and as "".
pub(crate) trait Reads {
    const NULL_TOO: bool = false;
}

impl Reads for String {}
impl Reads for i64 {}
impl Reads for i32 {}
impl Reads for bool {}
impl<T: Reads> Reads for Option<T> {
    const NULL_TOO: bool = true;
}

/// The columns of one row, whose errors name it.
pub(crate) struct Columns<'r, R> {
    row: &'r R,
    table: &'static str,
    id: String,
}

impl<'r, R> Columns<'r, R>
where
    R: Row,
    &'static str: ColumnIndex<R>,
{
    /// Of a row of `batches` that was read with its `batch_id`.
    pub(crate) fn of_batch(row: &'r R) -> Result<Self, VtopError>
    where
        String: Decode<'r, R::Database> + Type<R::Database>,
    {
        let unnamed = Self::new(row, BATCHES, "without a readable batch_id");
        let id: String = unnamed.get("batch_id")?;
        Ok(Self { id, ..unnamed })
    }

    pub(crate) fn new(row: &'r R, table: &'static str, id: impl Into<String>) -> Self {
        let id = id.into();
        Self { row, table, id }
    }

    /// Of a row of `audit_events` that was read with its `seq`.
    pub(crate) fn of_audit_event(row: &'r R) -> Result<Self, VtopError>
    where
        i64: Decode<'r, R::Database> + Type<R::Database>,
    {
        let unnamed = Self::new(row, AUDIT_EVENTS, "without a readable seq");
        let id = format!("seq {}", unnamed.get::<i64>("seq")?);
        Ok(Self { id, ..unnamed })
    }

    pub(crate) fn id(&self) -> &str {
        &self.id
    }

    pub(crate) fn get<T>(&self, column: &'static str) -> Result<T, VtopError>
    where
        T: Reads + Decode<'r, R::Database> + Type<R::Database>,
    {
        let raw = self.row.try_get_raw(column);
        if !T::NULL_TOO && raw.is_ok_and(|value| value.is_null()) {
            return Err(self.unreadable(column, "it is NULL"));
        }
        self.row
            .try_get::<T, &'static str>(column)
            .map_err(|e| self.unreadable(column, &self.why::<T>(column, &e)))
    }

    /// The error for `column`, for the reason `why`.
    pub(crate) fn unreadable(&self, column: &str, why: &str) -> VtopError {
        unreadable(self.table, &self.id, column, why)
    }

    /// In words of our own: the driver's could one day quote the value.
    fn why<T: Type<R::Database>>(&self, column: &'static str, e: &sqlx::Error) -> String {
        if matches!(e, sqlx::Error::ColumnNotFound(_)) {
            return "the table does not have it".to_owned();
        }
        let Ok(value) = self.row.try_get_raw(column) else {
            return "it cannot be read".to_owned();
        };
        let is = value.type_info();
        if T::compatible(&is) {
            return format!("its {} is damaged", is.name());
        }
        let wanted = <T as Type<R::Database>>::type_info();
        format!("it is {}, not {}", is.name(), wanted.name())
    }
}

/// The error for a ledger row that cannot be read, counted and logged once for
/// a row and column. [`VtopError::StateRefused`]: asking again gets the same
/// answer, so nobody should wait for another.
pub(crate) fn unreadable(table: &'static str, id: &str, column: &str, why: &str) -> VtopError {
    let message = format!(
        "ledger row {id} cannot be read: table {table}, column {column}: {why}. It was changed \
         by hand, or the ledger is damaged: restore the ledger from its backup, or put right \
         this row (runbook: VtopLedgerRowUnreadable)"
    );
    static SAID: Mutex<Said> = Mutex::new(Said::new());
    let row = format!("{table} {column} {id}");
    let new = is_new(
        &mut SAID.lock().unwrap_or_else(|e| e.into_inner()),
        row,
        Instant::now(),
    );
    if new {
        if let Some(metrics) = vtop_core::telemetry::metrics() {
            metrics.ledger_unreadable_rows_total.inc();
        }
        tracing::error!(
            event = "ledger_row_unreadable",
            table,
            column,
            row = id,
            "{message}. Nothing that it stands for counts as archived, and no source file is \
             deleted for it. This is said once a day for a row"
        );
    }
    VtopError::StateRefused(message)
}

type Said = BTreeMap<String, Instant>;

/// How long a row and column are not named again.
const SAID_AGAIN_AFTER: Duration = Duration::from_secs(24 * 3600);
/// How many are remembered. A ledger with more of them has one fault, not many.
const REMEMBERED: usize = 1024;

/// Whether `row` was not named yet, or a day ago. Every pass can meet it again.
fn is_new(said: &mut Said, row: String, now: Instant) -> bool {
    said.retain(|_, at| now.saturating_duration_since(*at) < SAID_AGAIN_AFTER);
    if said.contains_key(&row) || said.len() >= REMEMBERED {
        return false;
    }
    said.insert(row, now);
    true
}

/// A whole row of `batches`, for both stores. An error names the row: a start
/// reads every open row at once, and one that cannot be read ends it.
pub(crate) fn batch_record<'r, R>(row: &'r R) -> Result<BatchRecord, VtopError>
where
    R: Row,
    &'static str: ColumnIndex<R>,
    String: Decode<'r, R::Database> + Type<R::Database>,
    i64: Decode<'r, R::Database> + Type<R::Database>,
    Option<String>: Decode<'r, R::Database> + Type<R::Database>,
    Option<i64>: Decode<'r, R::Database> + Type<R::Database>,
{
    let of = Columns::of_batch(row)?;
    // A name this release does not know is printed: those are words of a
    // release (a state, a type of source, a format), not data.
    let unknown = |column: &'static str| {
        let of = &of;
        move |e: String| of.unreadable(column, &e)
    };
    let source_type: String = of.get("source_type")?;
    let format: String = of.get("format")?;
    let state: String = of.get("state")?;
    let end: String = of.get("progress_end_json")?;
    Ok(BatchRecord {
        batch_id: of.id().to_owned(),
        tenant: of.get("tenant")?,
        source_type: SourceType::from_str(&source_type).map_err(unknown("source_type"))?,
        source_name: of.get("source_name")?,
        format: TelemetryFormat::from_str(&format).map_err(unknown("format"))?,
        state: BatchState::from_str(&state).map_err(|e| unknown("state")(e.to_string()))?,
        progress_start: marker(&of, "progress_start_json")?,
        progress_end: marker(&of, "progress_end_json")?,
        resume: resume_in(&end),
        object_uri: of.get("object_uri")?,
        manifest_uri: of.get("manifest_uri")?,
        object_sha256: of.get("object_sha256")?,
        manifest_sha256: of.get("manifest_sha256")?,
        manifest_version_id: of.get("manifest_version_id")?,
        object_size_bytes: of.get("object_size_bytes")?,
        verification_class: VerificationClass::from_stored(
            of.get::<Option<String>>("verification_class")?.as_deref(),
        ),
        record_count: of.get("record_count")?,
        error_message: of.get("error_message")?,
        owner: of.get("owner")?,
        lease_expires_at: of.get("lease_expires_at")?,
        sealed_at: sealed_at_column(of.get("sealed_at")?, of.id()),
        created_at: of.get("created_at")?,
        updated_at: of.get("updated_at")?,
    })
}

fn marker<'r, R>(of: &Columns<'r, R>, column: &'static str) -> Result<ProgressMarker, VtopError>
where
    R: Row,
    &'static str: ColumnIndex<R>,
    String: Decode<'r, R::Database> + Type<R::Database>,
{
    let text: String = of.get(column)?;
    serde_json::from_str(&text).map_err(|e| of.unreadable(column, &not_a_position(&e)))
}

/// The number of a Kafka partition, which SQL has in 64 bits.
pub(crate) fn partition<'r, R>(row: &Columns<'r, R>) -> Result<i32, VtopError>
where
    R: Row,
    &'static str: ColumnIndex<R>,
    i64: Decode<'r, R::Database> + Type<R::Database>,
{
    let partition: i64 = row.get("part")?;
    i32::try_from(partition)
        .map_err(|_| unreadable_position(row.id(), "progress_end_json.partition"))
}

/// Without the value, which serde quotes when it is of another type. The name of
/// a missing field is one of ours.
fn not_a_position(e: &serde_json::Error) -> String {
    let text = e.to_string();
    let missing = text.split(" at line ").next().unwrap_or_default();
    if missing.starts_with("missing field `") {
        return format!("it is not a position in a source: {missing}");
    }
    "it is not a position in a source".to_owned()
}

/// What a field of a position holds, in every row that a release wrote.
#[derive(Clone, Copy)]
pub(crate) enum Holds {
    Text,
    /// A whole number, 0 or above.
    Number,
    /// Text, or nothing.
    MaybeText,
    /// 0 or above, or nothing.
    MaybeNumber,
}

/// The fields a start takes its positions from, by the column they are in.
/// Those that are not "or nothing" are in the rows of every release since v0.1.0
/// (`every_shape_of_position_since_v0_1_0_is_read` has one row of each).
pub(crate) fn position_fields(
    source_type: &SourceType,
) -> &'static [(&'static str, &'static str, Holds)] {
    use Holds::{MaybeNumber, MaybeText, Number, Text};
    const START: &str = "progress_start_json";
    const END: &str = "progress_end_json";
    match source_type {
        SourceType::Kafka => &[
            (END, "topic", Text),
            (END, "partition", Number),
            (END, "consumer_group", Text),
            (END, "end_offset", Number),
            (END, "topic_id", MaybeText),
            (START, "start_offset", Number),
        ],
        SourceType::File | SourceType::SyslogSpool => &[
            (END, "path", Text),
            (END, "start_byte", Number),
            (END, "end_byte", Number),
            (END, "inode", MaybeNumber),
            (END, "file_size", MaybeNumber),
            (END, "mtime", MaybeText),
            (START, "start_byte", Number),
        ],
    }
}

/// The condition for a row of no source that this release knows. It is in no
/// answer about a source, so whoever reads positions has to ask for it. A
/// release that adds a source has to add it here, and an older one that finds a
/// row of it does not know where that source goes on.
pub(crate) fn of_no_known_source() -> String {
    let known = [SourceType::Kafka, SourceType::File, SourceType::SyslogSpool];
    let known = known.map(|of| format!("'{}'", of.as_str()));
    format!("source_type NOT IN ({})", known.join(", "))
}

/// A committed row that may be over a range of the file `inode`. One that does
/// not say which file it is of is an error: it may be this one, written again. So
/// is one that does not say when it was written.
/// Every release had the inode from the system on Linux and macOS, for which
/// they are built. Elsewhere there is none, and 0 is asked for: there no row has
/// one, and that is no damage.
pub(crate) fn over_of_file(row: BatchRecord, inode: u64) -> Result<BatchRecord, VtopError> {
    let has_none = matches!(
        &row.progress_end,
        ProgressMarker::File { inode: None, .. } | ProgressMarker::SyslogSpool { inode: None, .. }
    );
    if has_none && inode != 0 {
        return Err(unreadable_position(
            &row.batch_id,
            "progress_end_json.inode",
        ));
    }
    // What was archived since is told by it, as text. The form is the one that a
    // start asks for.
    const FORM: &str = "0000-00-00T00:00:00";
    let digit_or = |(at, form): (u8, u8)| match form {
        b'0' => at.is_ascii_digit(),
        _ => at == form,
    };
    let at = &row.created_at;
    if at.len() < FORM.len() || !at.bytes().zip(FORM.bytes()).all(digit_or) {
        return Err(unreadable_position(&row.batch_id, "created_at"));
    }
    Ok(row)
}

/// The error for `field`, `column.field` or a column alone, of a position.
pub(crate) fn unreadable_position(id: &str, field: &str) -> VtopError {
    match field.split_once('.') {
        Some((column, field)) => unreadable(
            BATCHES,
            id,
            column,
            &format!("its field `{field}` is missing, or not what every release writes there"),
        ),
        None => {
            let why = match field {
                "source_type" => "it is no source that this release knows",
                "created_at" => "it is not a time",
                _ => "it is not JSON",
            };
            unreadable(BATCHES, id, field, why)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `Row::get` panics, so neither store reads a column with it. A read that
    /// is written with it later fails here.
    #[test]
    fn neither_store_reads_a_column_in_a_way_that_can_panic() {
        for (file, source) in [
            ("sqlite_store.rs", include_str!("sqlite_store.rs")),
            ("pg_store.rs", include_str!("pg_store.rs")),
            ("columns.rs", include_str!("columns.rs")),
        ] {
            let found = panicking_reads(source);
            assert!(found.is_empty(), "{file} reads with Row::get: {found:?}");
        }
        for planted in [
            "    let s: String = row.get(\"state\");",
            "    let n = r.get::<i64, _>(\"n\");",
            "        records: row\n            .get(\"records\"),",
            "    let n: i64 = row.get(0);",
            "    let n: i64 = row.get_unchecked(\"n\");",
        ] {
            assert_eq!(panicking_reads(planted).len(), 1, "{planted}");
        }
    }

    /// The lines of `source`, without its tests, that call `get` with the name or
    /// the number of a column and do not hand an error on. [`Columns::get`] has
    /// one: its result is used with `?`, or it is called on the line that makes
    /// the [`Columns`].
    fn panicking_reads(source: &str) -> Vec<&str> {
        let end = source.find("\n#[cfg(test)]\nmod ");
        let code = &source[..end.unwrap_or(source.len())];
        let reads = |line: &&str| {
            let Some(at) = line.find(".get") else {
                return false;
            };
            let rest = &line[at + 4..];
            let rest = rest.strip_prefix("_unchecked").unwrap_or(rest);
            let arguments = if rest.starts_with("::<") {
                rest.split_once(">(").map(|(_, arguments)| arguments)
            } else {
                rest.strip_prefix('(')
            };
            let names_a_column =
                arguments.is_some_and(|a| a.starts_with(|c: char| c == '"' || c.is_ascii_digit()));
            names_a_column && !line[at..].contains(")?") && !line.contains("Columns::")
        };
        code.lines().filter(reads).collect()
    }

    #[test]
    fn a_row_is_named_once_a_day() {
        let (mut said, start) = (Said::new(), Instant::now());
        let mut is_new = |row: &str, now| is_new(&mut said, row.to_owned(), now);
        let later = |hours: u64| start + Duration::from_secs(hours * 3600);
        assert!(is_new("a row", start));
        assert!(!is_new("a row", later(23)));
        assert!(is_new("another row", later(23)));
        assert!(is_new("a row", later(25)));
    }

    #[test]
    fn the_reason_never_quotes_the_value() {
        let of = |text: &str| {
            let e = serde_json::from_str::<ProgressMarker>(text).unwrap_err();
            not_a_position(&e)
        };
        let missing = of("{\"source_type\":\"kafka\"}");
        assert!(missing.contains("missing field `topic`"), "{missing}");
        let quoted = "{\"source_type\":\"kafka\",\"topic\":\"t\",\"partition\":\"the value\"}";
        for text in [quoted, "{\"source_type\":\"the value\"}", "the value"] {
            assert!(!of(text).contains("the value"), "{}", of(text));
        }
    }
}
