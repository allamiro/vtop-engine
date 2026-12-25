//! `status` and `list-batches`: what the ledger holds of each batch, which
//! part of its source it is, and why it failed.

use chrono::{DateTime, TimeDelta, Utc};
use clap::builder::{PossibleValuesParser, TypedValueParser};
use serde_json::json;
use vtop_core::errors::VtopError;
use vtop_core::state_machine::BatchState;
use vtop_core::types::ProgressMarker;
use vtop_state::{BatchFilter, BatchRecord, StateStore};
use vtop_upload::multipart::redact_urls;

/// Every state, as `--state` takes it.
const STATES: [&str; 12] = [
    "discovered",
    "batching",
    "sealed",
    "compressed",
    "checksummed",
    "object_uploaded",
    "manifest_uploaded",
    "verified",
    "source_committed",
    "failed",
    "replay_required",
    "superseded",
];

// Not a doc comment: clap would take it for the help of the command.
// The batches a command is asked about.
#[derive(clap::Args, Debug, Clone, Default)]
pub struct BatchArgs {
    /// Only batches in this state. For more than one, separate them with
    /// commas. A batch that failed is normally `replay_required`: the engine
    /// hands its range back at once.
    #[arg(long, value_delimiter = ',', ignore_case = true, value_parser = PossibleValuesParser::new(STATES)
        .try_map(|state| state.to_ascii_lowercase().parse::<BatchState>()))]
    state: Vec<BatchState>,
    /// Only batches whose source name contains this text. The name is the
    /// path of a file or spool, or a Kafka topic.
    #[arg(long, value_name = "TEXT")]
    source: Option<String>,
    /// Only batches begun since then: a time (RFC 3339), or how long ago, such
    /// as 90m, 24h or 7d.
    #[arg(long, value_name = "TIME", value_parser = since_now)]
    since: Option<DateTime<Utc>>,
}

/// The error of a batch as it is shown: without the secrets that a URL or an
/// AWS access key id in it would give away. Object names and digests stay.
pub(crate) fn redact_error(error: &str) -> String {
    vtop_observe::otel::redact_key_ids(&redact_urls(error))
}

/// Said when `failed` is asked for alone: such a list is normally empty.
fn failed_alone(filter: &BatchFilter) -> Option<&'static str> {
    (filter.states == [BatchState::Failed]).then_some(
        "\nA batch that failed is normally `replay_required`, because the engine hands its range \
         back\nat once. To see those too: --state failed,replay_required",
    )
}

impl BatchArgs {
    pub(crate) fn filter(self) -> BatchFilter {
        BatchFilter {
            states: self.state,
            source: self.source,
            created_since: self.since,
        }
    }
}

fn since_now(value: &str) -> Result<DateTime<Utc>, String> {
    since(value, Utc::now())
}

fn since(value: &str, now: DateTime<Utc>) -> Result<DateTime<Utc>, String> {
    let ago = [("s", 1), ("m", 60), ("h", 3_600), ("d", 86_400)]
        .into_iter()
        .find_map(|(unit, seconds)| {
            let count: u32 = value.strip_suffix(unit)?.parse().ok()?;
            Some(TimeDelta::seconds(i64::from(count) * seconds))
        });
    let at = match ago {
        Some(ago) => now.checked_sub_signed(ago),
        None => DateTime::parse_from_rfc3339(value)
            .ok()
            .map(|at| at.with_timezone(&Utc)),
    };
    at.ok_or_else(|| {
        "give a time such as 2026-11-14T09:00:00Z, or an age such as 90m, 24h or 7d".to_owned()
    })
}

/// How long ago `created_at` was, in one unit.
fn age(created_at: &str, now: DateTime<Utc>) -> String {
    let Ok(created) = DateTime::parse_from_rfc3339(created_at) else {
        return "?".into();
    };
    // A row can be stamped ahead of this host's clock.
    let seconds = (now - created.with_timezone(&Utc)).num_seconds().max(0);
    match seconds {
        0..=119 => format!("{seconds}s"),
        120..=7_199 => format!("{}m", seconds / 60),
        7_200..=172_799 => format!("{}h", seconds / 3_600),
        _ => format!("{}d", seconds / 86_400),
    }
}

/// `text` on one line: a source name or an error can hold a line break, or a
/// sequence that a terminal obeys.
fn one_line(text: &str) -> String {
    text.chars()
        .map(|c| match c {
            c if !c.is_control() => c,
            '\n' | '\r' | '\t' => ' ',
            _ => char::REPLACEMENT_CHARACTER,
        })
        .collect()
}

/// Whether recovery has yet to settle this row of a batch that failed.
fn is_unsettled(state: BatchState) -> bool {
    matches!(state, BatchState::Failed | BatchState::ReplayRequired)
}

fn table_line(cells: [&str; 6]) -> String {
    let [state, records, kind, age, range, source] = cells;
    format!("{state:<18} {records:<10} {kind:<14} {age:<5} {range:<24} {source}")
}

fn table_header() -> String {
    table_line(["STATE", "RECORDS", "TYPE", "AGE", "RANGE", "SOURCE"])
}

/// One batch of the table. Below the line of a failed one: its id, for the
/// log, and what the ledger keeps of the failure.
fn table_row(b: &BatchRecord, now: DateTime<Utc>) -> String {
    let mut row = table_line([
        b.state.as_str(),
        &b.record_count.unwrap_or(0).to_string(),
        b.source_type.as_str(),
        &age(&b.created_at, now),
        &ProgressMarker::spanning(&b.progress_start, &b.progress_end).range_token(),
        &one_line(&b.source_name),
    ]);
    if is_unsettled(b.state) {
        let error = b.error_message.as_deref().map(redact_error);
        row += &format!(
            "\n    batch: {}\n    error: {}",
            one_line(&b.batch_id),
            one_line(error.as_deref().unwrap_or("none recorded")),
        );
        if let Some(uri) = &b.manifest_uri {
            row += &format!("\n    manifest: {}", one_line(uri));
        }
    }
    row
}

/// The part of its source a batch holds, by the names a manifest uses. A
/// Kafka `end_offset` is the last record's; an `end_byte` is the first byte
/// after the batch.
fn range_json(b: &BatchRecord) -> serde_json::Value {
    match ProgressMarker::spanning(&b.progress_start, &b.progress_end) {
        ProgressMarker::Kafka {
            topic,
            partition,
            start_offset,
            end_offset,
            consumer_group,
            ..
        } => json!({
            "topic": topic,
            "partition": partition,
            "start_offset": start_offset,
            "end_offset": end_offset,
            "consumer_group": consumer_group,
        }),
        ProgressMarker::File {
            path,
            inode,
            start_byte,
            end_byte,
            ..
        }
        | ProgressMarker::SyslogSpool {
            path,
            inode,
            start_byte,
            end_byte,
            ..
        } => json!({
            "path": path,
            "inode": inode,
            "start_byte": start_byte,
            "end_byte": end_byte,
        }),
    }
}

fn row_json(b: &BatchRecord) -> serde_json::Value {
    json!({
        "batch_id": b.batch_id,
        "state": b.state.as_str(),
        "source_type": b.source_type.as_str(),
        "source_name": b.source_name,
        "range": range_json(b),
        "created_at": b.created_at,
        "updated_at": b.updated_at,
        "object_uri": b.object_uri,
        "manifest_uri": b.manifest_uri,
        "record_count": b.record_count,
        "error_message": b.error_message.as_deref().map(redact_error),
    })
}

/// Rows `list-batches` reads and prints at a time.
const LIST_PAGE: usize = 500;

/// `list-batches`: the ledger's rows, newest first, a page at a time (#736).
///
/// The ids are read first and each page of rows by its ids, so no statement
/// is open while a page is printed: a pager left open over the output would
/// otherwise hold a snapshot, and SQLite's WAL or PostgreSQL's dead rows
/// would grow behind it. A row that a prune deletes before its page is left
/// out, and a row is printed as it was when its page was read. One that the
/// filter does not pass any more by then is left out too.
pub(crate) async fn print_batches(
    store: &dyn StateStore,
    json: bool,
    filter: &BatchFilter,
    limit: Option<u32>,
) -> Result<(), VtopError> {
    let mut ids = if limit.is_none() && *filter == BatchFilter::default() {
        store.batch_ids_newest_first().await?
    } else {
        // One more than is printed, to know whether there are more.
        let limit = limit.map(|limit| limit.saturating_add(1));
        store.batch_ids_matching(filter, limit).await?
    };
    let most = limit.map_or(usize::MAX, |limit| limit as usize);
    let more = ids.len() > most;
    ids.truncate(most);
    let now = Utc::now();
    let mut rows = crate::report::JsonRows::top_level();
    let mut out = crate::report::Printer::stdout();
    let mut header = !json;
    // Nothing is printed before the first page was read: a ledger that cannot
    // be read at all prints no table. An error later leaves a JSON array
    // without its end, which does not parse.
    let mut pages = ids.chunks(LIST_PAGE);
    let mut page = pages.next().unwrap_or_default();
    loop {
        let mut found: std::collections::HashMap<String, BatchRecord> = store
            .batches_by_ids(page)
            .await?
            .into_iter()
            .filter(|row| filter.matches(row))
            .map(|row| (row.batch_id.clone(), row))
            .collect();
        if std::mem::take(&mut header) {
            out.line(&table_header())?;
        }
        for b in page.iter().filter_map(|id| found.remove(id)) {
            if json {
                out.text(&rows.row(&row_json(&b))?)?;
            } else {
                out.line(&table_row(&b, now))?;
            }
        }
        match pages.next() {
            Some(next) => page = next,
            None => break,
        }
        // Before the ledger is asked again: a page is on its way to the
        // reader while the next one is read. The last page goes with the end.
        out.flush()?;
    }
    if json {
        out.line(rows.end())?;
        return out.flush();
    }
    if more {
        out.line(&format!(
            "\nThese are the newest {most}, and there are more. --limit sets how many are listed."
        ))?;
    }
    if let Some(note) = failed_alone(filter) {
        out.line(note)?;
    }
    out.flush()
}

/// What `status` counts, and the newest of the failed batches it names.
pub(crate) struct Status {
    filter: BatchFilter,
    total: usize,
    pub(crate) counts: std::collections::BTreeMap<String, usize>,
    unsettled: usize,
    newest: Vec<BatchRecord>,
}

impl Status {
    /// Counted from whole rows, not by the database: a row this release
    /// cannot read fails the command, as it fails every other. With a filter
    /// too, so that a count of nothing is not a row passed over.
    pub(crate) async fn read(
        store: &dyn StateStore,
        filter: &BatchFilter,
        limit: usize,
    ) -> Result<Self, VtopError> {
        let mut status = Self {
            filter: filter.clone(),
            total: 0,
            counts: Default::default(),
            unsettled: 0,
            newest: Vec::new(),
        };
        store
            .for_each_batch(&mut |b| {
                if !filter.matches(&b) {
                    return Ok(());
                }
                status.total += 1;
                *status.counts.entry(b.state.to_string()).or_default() += 1;
                if is_unsettled(b.state) {
                    status.unsettled += 1;
                    if status.newest.len() < limit {
                        status.newest.push(b);
                    }
                }
                Ok(())
            })
            .await?;
        Ok(status)
    }

    pub(crate) fn lines(&self, now: DateTime<Utc>) -> Vec<String> {
        let counted = if self.filter == BatchFilter::default() {
            "total batches"
        } else {
            "batches that match"
        };
        let mut lines = vec![format!("{counted}: {}", self.total)];
        lines.extend(
            self.counts
                .iter()
                .map(|(state, n)| format!("  {state:<18} {n}")),
        );
        lines.extend(failed_alone(&self.filter).map(str::to_owned));
        if self.newest.is_empty() {
            return lines;
        }
        lines.push(format!(
            "\nbatches that failed, newest first ({} of {}):",
            self.newest.len(),
            self.unsettled
        ));
        lines.push(table_header());
        lines.extend(self.newest.iter().map(|b| table_row(b, now)));
        lines.push(
            "\nA running engine reads these ranges again, as new batches. A row above stays until \
             a start\nor `vtopctl replay` finds that its source has been committed past it.\n\
             `vtopctl audit-coverage` says which ranges are not archived."
                .to_owned(),
        );
        lines
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(text: &str) -> DateTime<Utc> {
        text.parse().unwrap()
    }

    #[test]
    fn every_state_can_be_asked_for_by_the_name_the_ledger_shows() {
        for state in STATES {
            assert_eq!(state.parse::<BatchState>().unwrap().as_str(), state);
        }
    }

    #[test]
    fn since_takes_a_time_or_an_age() {
        let now = at("2026-12-25T10:00:00Z");
        for (value, expected) in [
            ("2026-12-24T12:00:00+02:00", "2026-12-24T10:00:00Z"),
            ("30s", "2026-12-25T09:59:30Z"),
            ("90m", "2026-12-25T08:30:00Z"),
            ("24h", "2026-12-24T10:00:00Z"),
            ("7d", "2026-12-18T10:00:00Z"),
        ] {
            assert_eq!(since(value, now), Ok(at(expected)), "{value}");
        }
        for value in [
            "",
            "h",
            "-1h",
            "1.5h",
            "1w",
            "24",
            "2026-12-24",
            "4000000000d",
        ] {
            assert!(since(value, now).is_err(), "{value}");
        }
    }

    #[test]
    fn an_age_is_one_number_and_one_unit() {
        let now = at("2026-12-25T10:00:00Z");
        for (created, expected) in [
            ("2026-12-25T10:00:09Z", "0s"),
            ("2026-12-25T09:58:01+00:00", "119s"),
            ("2026-12-25T09:58:00.000000000+00:00", "2m"),
            ("2026-12-25T08:00:01Z", "119m"),
            ("2026-12-25T08:00:00Z", "2h"),
            ("2026-12-23T10:00:00Z", "2d"),
            ("yesterday", "?"),
        ] {
            assert_eq!(age(created, now), expected, "{created}");
        }
    }

    #[test]
    fn an_error_is_shown_without_its_secrets_and_with_its_object() {
        let digest = "0a".repeat(32);
        let error = format!(
            "awscli put exited with 1: HTTPS://u:p@s3.example/k?sig=1 ftp://u:p@h/x \
             AKIAIOSFODNN7EXAMPLE s3://b/k sha256 {digest}"
        );
        assert_eq!(
            redact_error(&error),
            format!(
                "awscli put exited with 1: HTTPS://s3.example/k?[redacted] ftp://h/x \
                 <key-id> s3://b/k sha256 {digest}"
            )
        );
    }

    #[test]
    fn text_from_the_ledger_stays_on_its_line_and_moves_no_cursor() {
        assert_eq!(
            one_line("a\r\nb\tc\u{1b}[2J \u{e9}"),
            "a  b c\u{fffd}[2J \u{e9}"
        );
    }
}
