//! Archive coverage audit (#560).
//!
//! `verify-manifest` checks one named manifest. Nothing checked the archive as
//! a whole: that the ranges the ledger says were committed TILE each source -
//! no bytes or offsets between two committed ranges that nothing archived -
//! and that a range that failed was later covered by one that committed. Both
//! data-loss bugs found in review (#552: a failed range below a later commit;
//! #558: a rotated file resumed at the old file's offset) leave exactly that
//! shape in the ledger, and neither was visible to any check.
//!
//! The audit reads the ledger (and, for rows pruned since, the digests the
//! prune wrote before deleting them), groups committed ranges by SOURCE UNIT
//! (one Kafka topic-partition under one consumer group and, once the topic was
//! deleted and recreated, one incarnation of it; one file or spool
//! file at one inode - and, within that, one content generation) and
//! reports per unit:
//!
//! - **holes**: stretches between the first and last committed byte/offset
//!   that no committed range covers. A hole a FAILED, REPLAY_REQUIRED or
//!   SUPERSEDED row names is a range that failed and was never re-archived.
//!   SUPERSEDED (#567) says only that the source committed PAST the range,
//!   which is what recovery can check; whether a committed range covers its
//!   bytes is this audit's question, so a superseded row is never excused:
//!   below the last committed point it is judged as a failed one, and above
//!   it - where a FAILED or REPLAY_REQUIRED row is pending, because the
//!   source will read it again - it is a failed hole, never pending, because
//!   nothing will. A hole nothing
//!   names is unexplained: for a file or spool that is lost data (bytes are
//!   contiguous); for Kafka it may be compaction or transaction markers,
//!   which occupy offsets but carry no records, so it is reported apart and
//!   is not a failure.
//! - **pending**: failed or in-flight ranges at or above the last committed
//!   point - the source will read them again, so they are not holes yet -
//!   and in-flight ones below it.
//!   Not where a Kafka topic was deleted and recreated since: a failed range
//!   of the old topic is a failed hole wherever it is, because nothing can
//!   read it again. A retired first batch counts even if the replacement
//!   topic is empty and has left no ledger row.
//! - **duplicates**: bytes/offsets archived more than once. Expected under
//!   at-least-once delivery, and counted so a sudden rise is visible.
//!
//! - **unreferenced objects** (#774): objects a FAILED, REPLAY_REQUIRED or
//!   SUPERSEDED row recorded as uploaded that no committed or in-flight row
//!   names. A failed attempt that wrote its object and was then replayed
//!   under another key leaves one; each is storage cost, never loss. Read
//!   from the ledger and the digests only: no listing, no store request, and
//!   never a delete. An object whose ledger row a power loss rolled back is
//!   in no row, so this cannot find it.
//!
//! - **recreated topics**: a topic's new incarnation begins at offset 0, so
//!   one whose first committed range begins higher is not passed. Where the
//!   old incarnation ended exactly there, the engine went on at its old
//!   position and skipped what is below: a finding. Elsewhere it is said that
//!   the start is not judged, since retention leaves the same shape.
//!
//! What it cannot see: anything before a unit's first committed range (a
//! tail started mid-file, a group that began at a later offset, history
//! pruned without a digest), and whether an object the ledger names still
//! exists - `--check-storage` asks the store about each one.

use std::collections::{BTreeMap, HashSet};
use std::io::Write;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use vtop_core::config::sqlite_database_file;
use vtop_core::errors::VtopError;
use vtop_core::state_machine::BatchState;
use vtop_core::types::{ContentFingerprint, ProgressMarker, SourceType};
use vtop_state::{BatchRecord, StateStore};

use crate::report::JsonRows;

mod ledger_scan;
pub(crate) use ledger_scan::hash128;
use ledger_scan::LedgerScan;
pub use ledger_scan::{audit, orphans};

/// One source unit: the scope within which committed ranges must tile.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize)]
#[serde(tag = "source_type", rename_all = "snake_case")]
pub enum Unit {
    Kafka {
        topic: String,
        partition: i32,
        consumer_group: String,
        /// Which incarnation of the topic, when the ledger holds ranges of
        /// more than one: a topic deleted and created again keeps its name
        /// and numbers its offsets from zero, so the old topic's ranges
        /// would cover what is missing of the new one. A row without an id
        /// counts to the incarnation read when it was created. Absent for a
        /// topic with one incarnation, unless the unit has a failed hole: the
        /// id is what tells a range that went with its topic from one that can
        /// still be looked for.
        #[serde(skip_serializing_if = "Option::is_none")]
        topic_id: Option<String>,
    },
    File {
        path: String,
        inode: Option<u64>,
        /// Which content generation at this path and inode (review of
        /// #573): a copytruncate keeps the inode, and a filesystem can hand
        /// a reused inode to a replacement file, so path and inode alone
        /// would merge an old file's ranges with a new one's - and the old
        /// file's commits would cover the new file's lost bytes. A row whose
        /// read saw the file SMALLER than an earlier row of the same path
        /// and inode had already read starts a new generation; so does one
        /// whose fingerprint of the file's first bytes differs from one an
        /// earlier row took over the same length (#578), which catches a
        /// replacement already as large as the old read position. Rows
        /// without a fingerprint (written before #578) are split by size
        /// alone, as they always were.
        generation: u32,
    },
    SyslogSpool {
        path: String,
        inode: Option<u64>,
        /// As for [`Unit::File`]. Spool markers record a size and a
        /// fingerprint only since #578; older spool rows are judged per
        /// inode, as before.
        generation: u32,
    },
}

impl Unit {
    fn source_type(&self) -> SourceType {
        match self {
            Unit::Kafka { .. } => SourceType::Kafka,
            Unit::File { .. } => SourceType::File,
            Unit::SyslogSpool { .. } => SourceType::SyslogSpool,
        }
    }

    /// Bytes are contiguous; Kafka offsets are not (compaction, transaction
    /// markers), so a gap nothing explains is lost data only for the former.
    fn contiguous(&self) -> bool {
        !matches!(self, Unit::Kafka { .. })
    }

    /// The same file or spool at another content generation; Kafka as is
    /// ([`Unit::of_topic_id`]).
    fn at_generation(self, generation: u32) -> Unit {
        match self {
            Unit::File { path, inode, .. } => Unit::File {
                path,
                inode,
                generation,
            },
            Unit::SyslogSpool { path, inode, .. } => Unit::SyslogSpool {
                path,
                inode,
                generation,
            },
            kafka @ Unit::Kafka { .. } => kafka,
        }
    }

    /// The same Kafka partition in the incarnation `id` of its topic.
    fn of_topic_id(mut self, id: Option<String>) -> Unit {
        if let Unit::Kafka { topic_id, .. } = &mut self {
            *topic_id = id;
        }
        self
    }

    /// A file or spool row without an inode (a legacy marker, or a platform
    /// without inodes) cannot be told from another file that lived at the
    /// same path, so ranges from different files would be judged as one
    /// (review of #573). Such a unit is reported, not judged.
    fn judgeable(&self) -> bool {
        !matches!(
            self,
            Unit::File { inode: None, .. } | Unit::SyslogSpool { inode: None, .. }
        )
    }
}

impl std::fmt::Display for Unit {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let inode = |inode: &Option<u64>| inode.map_or_else(|| "?".to_owned(), |i| i.to_string());
        match self {
            Unit::Kafka {
                topic,
                partition,
                consumer_group,
                topic_id,
            } => {
                write!(f, "kafka {topic}[{partition}] group {consumer_group}")?;
                match topic_id {
                    Some(id) => write!(f, " (topic id {id})"),
                    None => Ok(()),
                }
            }
            Unit::File {
                path,
                inode: i,
                generation,
            }
            | Unit::SyslogSpool {
                path,
                inode: i,
                generation,
            } => {
                let kind = if matches!(self, Unit::File { .. }) {
                    "file"
                } else {
                    "spool"
                };
                write!(f, "{kind} {path} (inode {}", inode(i))?;
                if *generation > 0 {
                    write!(f, ", generation {generation}")?;
                }
                write!(f, ")")
            }
        }
    }
}

/// One end of a range whose upper bound is unknown: the rest of the file.
pub const END_OF_FILE: u64 = u64::MAX;

/// A batch's units and half-open ranges `[start, end)`, from its markers.
///
/// The range runs from the window's first read (`progress_start`) to its last
/// (`progress_end`). A Kafka `end_offset` is the last offset read, so the
/// range ends one past it. A window whose markers name two different files -
/// it spans a rotation - is credited only over what its markers prove
/// (review of #573): the new file over its LAST read, from where that read
/// started to the window's end. How far the window read the old file, and
/// where its reading of the new file began, are not recorded; crediting the
/// old file to its end could hide a lost tail, and the new one from byte 0
/// the skip a release before #564 made (it resumed a new file at the old
/// file's offset). Both stretches are reported as [`UnitReport::unproven`]
/// instead - see [`rotation_unproven`].
pub fn unit_ranges(record: &BatchRecord) -> Vec<(Unit, u64, u64)> {
    let file_like = |start_path: &String,
                     start_inode: &Option<u64>,
                     start_byte: u64,
                     path: &String,
                     inode: &Option<u64>,
                     last_read_start: u64,
                     end_byte: u64,
                     make: &dyn Fn(String, Option<u64>) -> Unit| {
        if start_path == path && start_inode == inode {
            vec![(make(path.clone(), *inode), start_byte, end_byte)]
        } else {
            // Neither file is credited past what the markers prove: the
            // new one over its last read, the old one not at all - the
            // window's reads of it end somewhere nothing records. Both
            // stretches are reported by `rotation_unproven` instead.
            let _ = (start_path, start_inode, start_byte);
            vec![(make(path.clone(), *inode), last_read_start, end_byte)]
        }
    };
    match (&record.progress_start, &record.progress_end) {
        (
            ProgressMarker::Kafka {
                start_offset,
                topic: start_topic,
                partition: start_partition,
                ..
            },
            ProgressMarker::Kafka {
                topic,
                partition,
                end_offset,
                consumer_group,
                start_offset: last_read_start,
                ..
            },
        ) => {
            // A Kafka window never spans partitions (one buffer each); a pair
            // that does is reduced to its last read.
            let start = if start_topic == topic && start_partition == partition {
                *start_offset
            } else {
                *last_read_start
            };
            let (Ok(start), Some(end)) = (
                u64::try_from(start),
                u64::try_from(*end_offset)
                    .ok()
                    .and_then(|e| e.checked_add(1)),
            ) else {
                return Vec::new();
            };
            vec![(
                Unit::Kafka {
                    topic: topic.clone(),
                    partition: *partition,
                    consumer_group: consumer_group.clone(),
                    topic_id: None,
                },
                start,
                end,
            )]
        }
        (
            ProgressMarker::File {
                path: start_path,
                inode: start_inode,
                start_byte,
                ..
            },
            ProgressMarker::File {
                path,
                inode,
                start_byte: last_read_start,
                end_byte,
                ..
            },
        ) => file_like(
            start_path,
            start_inode,
            *start_byte,
            path,
            inode,
            *last_read_start,
            *end_byte,
            &|path, inode| Unit::File {
                path,
                inode,
                generation: 0,
            },
        ),
        (
            ProgressMarker::SyslogSpool {
                path: start_path,
                inode: start_inode,
                start_byte,
                ..
            },
            ProgressMarker::SyslogSpool {
                path,
                inode,
                start_byte: last_read_start,
                end_byte,
                ..
            },
        ) => file_like(
            start_path,
            start_inode,
            *start_byte,
            path,
            inode,
            *last_read_start,
            *end_byte,
            &|path, inode| Unit::SyslogSpool {
                path,
                inode,
                generation: 0,
            },
        ),
        _ => Vec::new(),
    }
}

/// For a window that spans a rotation, the stretches its markers cannot
/// place (review of #573): the old file from where the window started to its
/// end - the window read on into it, how far is not recorded - and the start
/// of the new file below the window's last read, when that is above byte 0.
/// An earlier read in the window may have archived them, or a release
/// before #564 may have skipped them; the two look the same here.
pub fn rotation_unproven(record: &BatchRecord) -> Vec<(Unit, u64, u64)> {
    let (start_path, start_inode, start_byte, path, inode, last_read_start, make): (
        _,
        _,
        _,
        _,
        _,
        _,
        fn(String, Option<u64>) -> Unit,
    ) = match (&record.progress_start, &record.progress_end) {
        (
            ProgressMarker::File {
                path: start_path,
                inode: start_inode,
                start_byte: window_start,
                ..
            },
            ProgressMarker::File {
                path,
                inode,
                start_byte,
                ..
            },
        ) => (
            start_path,
            start_inode,
            *window_start,
            path,
            inode,
            *start_byte,
            |path, inode| Unit::File {
                path,
                inode,
                generation: 0,
            },
        ),
        (
            ProgressMarker::SyslogSpool {
                path: start_path,
                inode: start_inode,
                start_byte: window_start,
                ..
            },
            ProgressMarker::SyslogSpool {
                path,
                inode,
                start_byte,
                ..
            },
        ) => (
            start_path,
            start_inode,
            *window_start,
            path,
            inode,
            *start_byte,
            |path, inode| Unit::SyslogSpool {
                path,
                inode,
                generation: 0,
            },
        ),
        _ => return Vec::new(),
    };
    if start_path == path && start_inode == inode {
        return Vec::new();
    }
    let mut stretches = vec![(
        make(start_path.clone(), *start_inode),
        start_byte,
        END_OF_FILE,
    )];
    if last_read_start > 0 {
        stretches.push((make(path.clone(), *inode), 0, last_read_start));
    }
    stretches
}

/// The size a row's read saw the file at, and the fingerprint it took of
/// the file's first bytes, for the file or spool `unit` names: from the
/// window's last read when that read was of this file, else its first.
fn observed<'r>(
    record: &'r BatchRecord,
    unit: &Unit,
) -> (Option<u64>, Option<&'r ContentFingerprint>) {
    let (Unit::File { path, inode, .. } | Unit::SyslogSpool { path, inode, .. }) = unit else {
        return (None, None);
    };
    [&record.progress_end, &record.progress_start]
        .into_iter()
        .find_map(|marker| match marker {
            ProgressMarker::File {
                path: read_path,
                inode: read_inode,
                file_size,
                content_fingerprint,
                ..
            } if matches!(unit, Unit::File { .. }) && read_path == path && read_inode == inode => {
                Some((Some(*file_size), content_fingerprint.as_ref()))
            }
            ProgressMarker::SyslogSpool {
                path: read_path,
                inode: read_inode,
                file_size,
                content_fingerprint,
                ..
            } if matches!(unit, Unit::SyslogSpool { .. })
                && read_path == path
                && read_inode == inode =>
            {
                Some((*file_size, content_fingerprint.as_ref()))
            }
            _ => None,
        })
        .unwrap_or((None, None))
}

/// A stretch of a unit no committed range covers.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Hole {
    pub start: u64,
    pub end: u64,
    /// The failed, replay-required or superseded (#567) rows whose ranges
    /// overlap the hole: ranges that were handed back and never archived
    /// again. Empty when nothing in the ledger names the hole.
    pub failed_batches: Vec<String>,
    /// What else the ledger says of it. Absent for a range that no later row of
    /// the path and inode number covers.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<HoleReason>,
}

/// Why a range is a hole or undecided although other rows cover it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum HoleReason {
    /// The file was written again after the range was read, or replaced by one
    /// with its inode number, and the later rows are of what it held then. The
    /// hashes are of all bytes below an end, so the change can lie below the range.
    WrittenAgain,
    /// The same, and bytes below the range were changed for certain. Its own can
    /// have been changed as well.
    WrittenAgainBelow,
    /// No row is of it, and the file was read on above it. Of an undecided range only.
    NoRow,
}

impl HoleReason {
    /// That of a hole over `rows`: none if one of them is of a range that nothing
    /// covers.
    fn of(rows: &[&Row]) -> Option<Self> {
        rows.iter().map(|row| row.reason).min().flatten()
    }

    fn text(self) -> &'static str {
        match self {
            HoleReason::WrittenAgain => {
                "Bytes of the range may be missing, or only bytes below it were changed"
            }
            HoleReason::WrittenAgainBelow => {
                "Bytes below the range were changed, and bytes of the range may be missing as well"
            }
            HoleReason::NoRow => {
                "the file was read on above this range, and the ledger has no row of that read \
                 for it; a row that covers it is of another read"
            }
        }
    }
}

/// A range at or above the unit's last committed point that has not been
/// committed: the source will read it again, so it is not a hole (yet).
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Pending {
    pub batch_id: String,
    pub state: BatchState,
    pub start: u64,
    pub end: u64,
}

/// What the audit found for one unit.
#[derive(Debug, Clone, Serialize)]
pub struct UnitReport {
    pub unit: Unit,
    /// Committed rows read (ledger and digests together).
    pub committed: usize,
    /// The first committed byte/offset: nothing below it is judged.
    pub audited_from: u64,
    /// One past the last committed byte/offset.
    pub committed_through: u64,
    /// Holes a failed row names: ranges that failed and were never archived.
    pub failed_holes: Vec<Hole>,
    /// Holes nothing names.
    pub unexplained_holes: Vec<Hole>,
    pub pending: Vec<Pending>,
    /// The start of a file rotated in mid-window, below that window's last
    /// read, that nothing else covers: the ledger cannot say whether it was
    /// read (see [`rotation_unproven`]). Reported, never a finding - a window
    /// that simply read the new file more than once looks the same.
    pub unproven: Vec<Hole>,
    /// The offsets below the first committed one of a recreated Kafka topic,
    /// when that is exactly where the topic's earlier incarnation was
    /// committed to: a release that did not start the new topic from its
    /// beginning went on there. A finding.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub recreated_hole: Option<Hole>,
    /// Ranges of a file or spool that failed, under committed ranges that may be
    /// of another file: one with the same path, inode number and first bytes.
    /// The ledger does not say which, so they are not counted as covered. And ranges
    /// that no row is of, under rows of what the file held before
    /// ([`HoleReason::NoRow`]).
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub undecided: Vec<Hole>,
    /// Bytes/offsets archived more than once.
    pub duplicated: u64,
    /// Of a file or spool, if that is not byte 0: the first byte that a row of it has, or
    /// that a line of this report names.
    /// Nothing is known of those below. That is right for a file that was read under
    /// another name before, but a first batch that failed and never had a row looks the
    /// same. No finding.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub not_judged_below: Option<u64>,
    /// Why the unit was not judged (its holes are then not looked for), or
    /// `None` when it was.
    pub not_judged: Option<&'static str>,
}

impl UnitReport {
    /// The report of a unit nothing of which is committed.
    fn nothing_committed(unit: Unit) -> UnitReport {
        UnitReport {
            committed: 0,
            audited_from: 0,
            committed_through: 0,
            failed_holes: Vec::new(),
            unexplained_holes: Vec::new(),
            pending: Vec::new(),
            unproven: Vec::new(),
            recreated_hole: None,
            undecided: Vec::new(),
            duplicated: 0,
            not_judged_below: None,
            not_judged: None,
            unit,
        }
    }

    /// Whether this unit shows lost data: a failed range never re-archived,
    /// (for contiguous sources) a stretch nothing archived, or the start of a
    /// recreated Kafka topic. An undecided range is none: it may be archived.
    pub fn has_findings(&self) -> bool {
        self.not_judged.is_none()
            && (!self.failed_holes.is_empty()
                || self.recreated_hole.is_some()
                || (self.unit.contiguous() && !self.unexplained_holes.is_empty()))
    }

    /// What [`UnitReport::not_judged_below`] is to be. `elsewhere` is where the first
    /// range begins that is archived with rows of another content: no line names it.
    fn first_byte_known(&self, elsewhere: Option<u64>) -> Option<u64> {
        if !self.unit.contiguous() || self.not_judged.is_some() {
            return None;
        }
        let holes = self.failed_holes.iter().chain(&self.unproven);
        let ranges = holes.chain(&self.undecided).map(|hole| hole.start);
        let ranges = ranges.chain(self.pending.iter().map(|range| range.start));
        let committed = (self.committed > 0).then_some(self.audited_from);
        let first = ranges.chain(committed).chain(elsewhere).min();
        first.filter(|first| *first > 0)
    }
}

/// One row as the audit sees it.
struct Row {
    /// Empty for a committed row, which no report names.
    batch_id: String,
    state: BatchState,
    start: u64,
    end: u64,
    /// Of a failed row: [`Hole::reason`].
    reason: Option<HoleReason>,
}

/// Rows merged into disjoint spans, sorted, each with the rows it came from.
struct Span<'a> {
    start: u64,
    end: u64,
    rows: Vec<&'a Row>,
}

impl Span<'_> {
    /// The part of the span within `start..end`, with the rows it came from.
    fn hole(&self, start: u64, end: u64) -> Hole {
        let mut failed_batches: Vec<String> = Vec::new();
        for row in &self.rows {
            if !failed_batches.contains(&row.batch_id) {
                failed_batches.push(row.batch_id.clone());
            }
        }
        Hole {
            start: self.start.max(start),
            end: self.end.min(end),
            failed_batches,
            reason: None,
        }
    }
}

fn spans<'a>(rows: impl Iterator<Item = &'a Row>) -> Vec<Span<'a>> {
    let mut sorted: Vec<&Row> = rows.collect();
    sorted.sort_unstable_by_key(|row| (row.start, row.end));
    let mut out: Vec<Span> = Vec::new();
    for row in sorted {
        match out.last_mut() {
            Some(span) if row.start <= span.end => {
                span.end = span.end.max(row.end);
                span.rows.push(row);
            }
            _ => out.push(Span {
                start: row.start,
                end: row.end,
                rows: vec![row],
            }),
        }
    }
    out
}

/// The spans overlapping `[start, end)`, found by binary search: the sweep
/// costs the overlaps, not a scan of every row per gap (review of #573).
fn overlapping<'s, 'a>(spans: &'s [Span<'a>], start: u64, end: u64) -> &'s [Span<'a>] {
    let first = spans.partition_point(|span| span.end <= start);
    let count = spans[first..].partition_point(|span| span.start < end);
    &spans[first..first + count]
}

/// `[start, end)` less every span: the uncovered pieces, in order.
fn uncovered(start: u64, end: u64, spans: &[Span]) -> Vec<(u64, u64)> {
    let mut pieces = Vec::new();
    let mut cursor = start;
    for span in overlapping(spans, start, end) {
        if span.start > cursor {
            pieces.push((cursor, span.start));
        }
        cursor = cursor.max(span.end);
    }
    if cursor < end {
        pieces.push((cursor, end));
    }
    pieces
}

/// The rows of `in_flight` within `[start, end)`.
fn pending_within(in_flight: &[Span], start: u64, end: u64) -> Vec<Pending> {
    let rows = overlapping(in_flight, start, end)
        .iter()
        .flat_map(|span| &span.rows);
    rows.filter(|row| row.start < end && row.end > start)
        .map(|row| Pending {
            batch_id: row.batch_id.clone(),
            state: row.state,
            start: row.start.max(start),
            end: row.end.min(end),
        })
        .collect()
}

/// A range handed back to its source: FAILED, REPLAY_REQUIRED, or retired as
/// SUPERSEDED once the source committed past it (#567). The audit names any
/// of them in a hole no committed range covers.
fn handed_back(state: BatchState) -> bool {
    matches!(
        state,
        BatchState::Failed | BatchState::ReplayRequired | BatchState::Superseded
    )
}

/// With no commits, only unplaceable file stretches and retired Kafka
/// ranges need a report. A pending range alone can still be read again.
///
/// `unproven` are stretches of a file or spool; a Kafka unit has none here
/// (see [`Unit::Kafka`] and `ledger_scan`).
fn audit_unit(unit: Unit, rows: Vec<Row>, unproven: &[(u64, u64)]) -> Option<UnitReport> {
    let committed = spans(
        rows.iter()
            .filter(|row| row.state == BatchState::SourceCommitted),
    );
    let failed = spans(rows.iter().filter(|row| handed_back(row.state)));
    if committed.is_empty() {
        // A restart can retire the first batch of a partition before the
        // replacement topic has any rows. No later read can cover that loss.
        if matches!(unit, Unit::Kafka { .. }) {
            let mut report = UnitReport::nothing_committed(unit);
            report_tail(&mut report, &rows);
            return (!report.failed_holes.is_empty()).then_some(report);
        }
        // Known only through a rotation window's unplaceable stretches:
        // nothing to tile, but the stretches are still reported.
        if unproven.is_empty() || !unit.judgeable() {
            return None;
        }
        let mut report = UnitReport::nothing_committed(unit);
        for &(start, end) in unproven {
            for (start, end) in uncovered(start, end, &failed) {
                report.unproven.push(Hole {
                    start,
                    end,
                    failed_batches: Vec::new(),
                    reason: None,
                });
            }
        }
        return Some(report);
    }
    let committed_rows: usize = committed.iter().map(|span| span.rows.len()).sum();
    let total: u128 = committed
        .iter()
        .flat_map(|span| &span.rows)
        .map(|row| u128::from(row.end - row.start))
        .sum();
    let merged: u128 = committed
        .iter()
        .map(|span| u128::from(span.end - span.start))
        .sum();
    let audited_from = committed[0].start;
    let committed_through = committed.last().expect("non-empty").end;
    let duplicated = u64::try_from(total - merged).unwrap_or(u64::MAX);
    let in_flight = spans(
        rows.iter()
            .filter(|row| !handed_back(row.state) && row.state != BatchState::SourceCommitted),
    );

    let mut report = UnitReport {
        committed: committed_rows,
        audited_from,
        committed_through,
        failed_holes: Vec::new(),
        unexplained_holes: Vec::new(),
        pending: Vec::new(),
        unproven: Vec::new(),
        recreated_hole: None,
        undecided: Vec::new(),
        duplicated,
        not_judged_below: None,
        not_judged: None,
        unit,
    };
    if !report.unit.judgeable() {
        report.not_judged =
            Some("rows without an inode: another file at the same path cannot be told apart");
        return Some(report);
    }

    // Below the first committed span nothing is judged - it may be history
    // pruned before digests existed - EXCEPT what a failed row names there:
    // a first batch that failed under later commits is the #552 hole too.
    // Only the failed ranges themselves (review of #573): extending one up to
    // the first commit reported the stretch between as unexplained, outside
    // what the audit can judge.
    for span in failed.iter().take_while(|span| span.start < audited_from) {
        report.failed_holes.push(Hole {
            start: span.start,
            end: span.end.min(audited_from),
            failed_batches: span.rows.iter().map(|row| row.batch_id.clone()).collect(),
            reason: HoleReason::of(&span.rows),
        });
    }
    // ...and what a row in flight names there: it is not committed yet.
    for (start, end) in uncovered(0, audited_from, &failed) {
        report
            .pending
            .extend(pending_within(&in_flight, start, end));
    }
    // ...and what a rotation window cannot place (see `rotation_unproven`),
    // outside the stretch the audit judges anyway and not covered by any
    // committed or failed row: unproven, not lost.
    for &(start, end) in unproven {
        for (start, end) in uncovered(start, end, &committed) {
            let outside_judged = [
                (start, end.min(audited_from)),
                (start.max(committed_through), end),
            ];
            for (start, end) in outside_judged {
                if start >= end {
                    continue;
                }
                for (start, end) in uncovered(start, end, &failed) {
                    report.unproven.push(Hole {
                        start,
                        end,
                        failed_batches: Vec::new(),
                        reason: None,
                    });
                }
            }
        }
    }
    // The stretches to judge: between committed spans.
    let gaps: Vec<(u64, u64)> = committed
        .windows(2)
        .map(|pair| (pair[0].end, pair[1].start))
        .collect();

    // Each gap is split, not judged whole (review of #573): the parts a failed
    // row names are failed holes; of the rest, the parts in-flight work covers
    // are pending; whatever remains is unexplained. A VERIFIED [10,15) inside
    // a [10,20) gap no longer excuses [15,20).
    for (start, end) in gaps {
        for span in overlapping(&failed, start, end) {
            report.failed_holes.push(Hole {
                start: span.start.max(start),
                end: span.end.min(end),
                failed_batches: span.rows.iter().map(|row| row.batch_id.clone()).collect(),
                reason: HoleReason::of(&span.rows),
            });
        }
        for (piece_start, piece_end) in uncovered(start, end, &failed) {
            let pending = pending_within(&in_flight, piece_start, piece_end);
            report.pending.extend(pending);
            for (hole_start, hole_end) in uncovered(piece_start, piece_end, &in_flight) {
                report.unexplained_holes.push(Hole {
                    start: hole_start,
                    end: hole_end,
                    failed_batches: Vec::new(),
                    reason: None,
                });
            }
        }
    }
    report.audited_from = report
        .failed_holes
        .first()
        .map_or(audited_from, |hole| hole.start.min(audited_from));
    report_tail(&mut report, &rows);
    Some(report)
}

/// [`audit_unit`] of one of several contents that a path and inode had, one
/// after the other. A range that nothing will read again is a hole also where
/// nothing of the content was archived. If the content was `replaced` by the
/// next one, that is every failed range.
fn audit_content(
    unit: Unit,
    mut rows: Vec<Row>,
    unproven: &[(u64, u64)],
    replaced: bool,
) -> Option<UnitReport> {
    if !unit.judgeable() {
        return audit_unit(unit, rows, unproven);
    }
    for row in rows
        .iter_mut()
        .filter(|row| replaced && handed_back(row.state))
    {
        row.state = BatchState::Superseded;
    }
    let committed = |row: &Row| row.state == BatchState::SourceCommitted;
    if rows.iter().any(committed) {
        return audit_unit(unit, rows, unproven);
    }
    let mut report = UnitReport::nothing_committed(unit.clone());
    report_tail(&mut report, &rows);
    if report.failed_holes.is_empty() {
        return audit_unit(unit, rows, unproven);
    }
    if let Some(stretches) = audit_unit(unit, rows, unproven) {
        report.unproven = stretches.unproven;
    }
    Some(report)
}

fn report_tail(report: &mut UnitReport, rows: &[Row]) {
    let committed_through = report.committed_through;
    // A superseded row above the last commit is not pending - nothing will
    // read it again - and no commit covers it: a failed hole (#567). Merged
    // into spans first, so overlapping retired ranges are one hole naming
    // every row, as overlapping failed ranges below a commit are (review).
    let superseded_above = spans(
        rows.iter()
            .filter(|row| row.state == BatchState::Superseded && row.end > committed_through),
    );
    report
        .failed_holes
        .extend(superseded_above.iter().map(|span| Hole {
            start: span.start.max(committed_through),
            end: span.end,
            failed_batches: span.rows.iter().map(|row| row.batch_id.clone()).collect(),
            reason: HoleReason::of(&span.rows),
        }));
    report.pending.extend(
        rows.iter()
            .filter(|row| !row.state.is_terminal() && row.end > committed_through)
            .map(|row| Pending {
                batch_id: row.batch_id.clone(),
                state: row.state,
                start: row.start.max(committed_through),
                end: row.end,
            }),
    );
}

// ---- Prune digest -----------------------------------------------------------

/// The digest format's version; a reader refuses any other.
pub const DIGEST_VERSION: u32 = 1;

/// The first line of a digest file.
#[derive(Debug, Serialize, Deserialize)]
struct DigestHeader {
    vtop_ledger_digest: u32,
    created_at: String,
    cutoff: String,
    rows: usize,
}

/// The header's version alone, read before the rest of the header: a later
/// version may change every other field, and its digest is then newer than this
/// build, not malformed (#743).
#[derive(Deserialize)]
struct DigestVersion {
    vtop_ledger_digest: u64,
}

/// The last line: the SHA-256 of every line before it, newline included. It
/// catches a truncated or edited file; it is not a signature - whoever can
/// rewrite the file can rewrite the hash.
#[derive(Debug, Serialize, Deserialize)]
struct DigestTrailer {
    sha256: String,
}

/// Where prune digests go when the caller names no directory (review of
/// #573): `engine.ledger_digest_dir` when set; otherwise beside a SQLite
/// database file, on the database's own volume - the digests anchor history
/// the database no longer holds, and must last as long as it does - in a
/// directory named for that database file, so two databases side by side
/// never read each other's digests as their own history; only otherwise
/// (PostgreSQL, an in-memory SQLite) under `work_dir`, which is scratch and
/// which a PostgreSQL deployment should override.
pub fn default_digest_dir(config: &vtop_core::config::VtopConfig) -> PathBuf {
    let engine = &config.engine;
    if let Some(dir) = engine
        .ledger_digest_dir
        .as_deref()
        .filter(|dir| !dir.trim().is_empty())
    {
        return PathBuf::from(dir);
    }
    if let Some(database) = config
        .resolve_state_store()
        .ok()
        .and_then(|store| sqlite_database_file(store.expose_secret()))
    {
        let beside = database
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        let name = database
            .file_name()
            .map_or_else(|| "state".into(), |name| name.to_string_lossy());
        return beside.join(format!("{name}.ledger-digests"));
    }
    Path::new(&engine.work_dir).join("ledger-digests")
}

/// Write `rows` as one digest file in `dir`, durably (written, fsynced,
/// renamed into place, directory fsynced) - BEFORE the rows are deleted, so a
/// crash between the two leaves rows that are both digested and still in the
/// ledger (which the audit counts once), never rows that are in neither.
pub fn write_digest(dir: &Path, cutoff: &str, rows: &[BatchRecord]) -> Result<PathBuf, VtopError> {
    create_dir_durably(dir)?;
    let now = chrono::Utc::now();
    let header = DigestHeader {
        vtop_ledger_digest: DIGEST_VERSION,
        created_at: now.to_rfc3339(),
        cutoff: cutoff.to_owned(),
        rows: rows.len(),
    };
    let mut body = serde_json::to_string(&header)?;
    body.push('\n');
    for row in rows {
        body.push_str(&serde_json::to_string(row)?);
        body.push('\n');
    }
    let trailer = DigestTrailer {
        sha256: vtop_core::checksum::sha256_bytes(body.as_bytes()),
    };
    body.push_str(&serde_json::to_string(&trailer)?);
    body.push('\n');

    // Named by WHICH rows it holds (review of #573): a prune whose delete
    // failed lists the same candidates a minute later, and a fresh name each
    // time would write the same anchor again on every retry. The same set
    // names the same file, already durable, so it is not rewritten.
    let mut ids: Vec<&str> = rows.iter().map(|row| row.batch_id.as_str()).collect();
    ids.sort_unstable();
    let key = vtop_core::checksum::sha256_bytes(ids.join("\n").as_bytes());
    let name = format!("ledger-digest-{}.jsonl", &key[..32]);
    let path = dir.join(&name);
    // An existing file is TRUSTED ONLY ONCE READ BACK (review of #573): it
    // must verify and hold exactly these rows, or the rows about to be
    // deleted would be anchored by a damaged file. One that does not is
    // replaced by the digest written here - the rows are in hand, so the
    // anchor can be made right rather than refusing the prune forever.
    if path.exists() {
        let mut held: Vec<String> = match read_digest(&path) {
            Ok(rows) => rows.into_iter().map(|row| row.batch_id).collect(),
            Err(_) => Vec::new(),
        };
        held.sort_unstable();
        if held.iter().map(String::as_str).eq(ids.iter().copied()) {
            return Ok(path);
        }
        tracing::warn!(
            digest = %path.display(),
            "an existing prune digest did not verify, or did not hold the rows its name \
             promises; replacing it with the digest of the rows being pruned"
        );
    }
    // A temporary name of this writer's own (review of #573): two prune passes
    // over the same rows - the engine's and `vtopctl prune-ledger` - would
    // otherwise write into one temporary file, and either could rename the
    // other's half-written bytes into place. Each publishes a complete file;
    // the rename is atomic, and both carry the same rows.
    let tmp = dir.join(format!(".{name}.{}.tmp", uuid::Uuid::new_v4()));
    let written = (|| -> std::io::Result<()> {
        let mut file = std::fs::File::create(&tmp)?;
        file.write_all(body.as_bytes())?;
        file.sync_all()?;
        std::fs::rename(&tmp, &path)
    })();
    if let Err(error) = written {
        let _ = std::fs::remove_file(&tmp);
        return Err(error.into());
    }
    std::fs::File::open(dir)?.sync_all()?;
    Ok(path)
}

/// Create `dir` (and any missing ancestors) so the directories themselves
/// survive a crash, not only the files later written into them (review of
/// #573): a new directory's ENTRY lives in its parent, and syncing the new
/// directory does not persist that. Every directory this call creates has
/// its parent synced before it returns - so a digest synced into place,
/// and then the ledger rows it anchors deleted, cannot be lost with a
/// directory the parent never durably recorded.
fn create_dir_durably(dir: &Path) -> std::io::Result<()> {
    let mut missing = Vec::new();
    let mut at = dir;
    while !at.exists() {
        missing.push(at.to_path_buf());
        match at.parent().filter(|parent| !parent.as_os_str().is_empty()) {
            Some(parent) => at = parent,
            None => break,
        }
    }
    std::fs::create_dir_all(dir)?;
    for created in &missing {
        let parent = created
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        std::fs::File::open(parent)?.sync_all()?;
    }
    Ok(())
}

/// The digest files in `dir`, in name order (none if it does not exist).
fn digest_files(dir: &Path) -> Result<Vec<PathBuf>, VtopError> {
    let entries = match std::fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => return Err(error.into()),
    };
    // An entry that cannot be read is an error, not an absence: skipping it
    // could drop a digest and report the pruned history as holes, or clean
    // (review of #573).
    let mut paths: Vec<PathBuf> = entries
        .map(|entry| entry.map(|entry| entry.path()))
        .collect::<Result<Vec<_>, _>>()?
        .into_iter()
        .filter(|path| {
            path.file_name()
                .and_then(|name| name.to_str())
                .is_some_and(|name| name.starts_with("ledger-digest-") && name.ends_with(".jsonl"))
        })
        .collect();
    paths.sort();
    Ok(paths)
}

/// Prune digests as read at one time.
pub(crate) struct Digests {
    /// Every row of every file, in the files' name order.
    pub(crate) rows: Vec<BatchRecord>,
    pub(crate) files: Vec<PathBuf>,
}

impl Digests {
    fn read(dir: &Path) -> Result<Self, VtopError> {
        Self::since(dir, &[])
    }

    /// The digests in `dir` that are not among the files `read`, which are
    /// sorted.
    pub(crate) fn since(dir: &Path, read: &[PathBuf]) -> Result<Self, VtopError> {
        let mut files = digest_files(dir)?;
        files.retain(|file| read.binary_search(file).is_err());
        Self::of(files)
    }

    fn of(files: Vec<PathBuf>) -> Result<Self, VtopError> {
        let mut rows = Vec::new();
        for file in &files {
            rows.extend(read_digest(file)?);
        }
        Ok(Self { rows, files })
    }
}

/// Read every digest in `dir` (none if it does not exist). A file that is not
/// a complete digest of a known version is an error, not skipped: an audit
/// that quietly ignored part of its history would report the pruned ranges as
/// holes, or worse, report clean on a tampered anchor.
pub fn read_digests(dir: &Path) -> Result<(Vec<BatchRecord>, usize), VtopError> {
    let digests = Digests::read(dir)?;
    Ok((digests.rows, digests.files.len()))
}

fn read_digest(path: &Path) -> Result<Vec<BatchRecord>, VtopError> {
    let text = std::fs::read_to_string(path)?;
    parse_digest(&text, &path.display().to_string())
}

/// Parse a digest's text; `name` is what the errors call it (the path). Split
/// from reading the file so the `ledger_rows` fuzz target (#729) drives the
/// same parser on hostile text.
pub fn parse_digest(text: &str, name: &str) -> Result<Vec<BatchRecord>, VtopError> {
    let bad = |why: String| VtopError::Other(format!("ledger digest {name}: {why}"));
    let lines: Vec<&str> = text.lines().collect();
    let truncated = || bad("no header and trailer (truncated?)".into());
    let first = lines.first().copied().ok_or_else(truncated)?;
    let malformed = |e: serde_json::Error| bad(format!("header: {e}"));
    let DigestVersion {
        vtop_ledger_digest: version,
    } = serde_json::from_str(first).map_err(malformed)?;
    if version > u64::from(DIGEST_VERSION) {
        return Err(bad(format!(
            "version {version} is not supported: it is newer than this build reads \
             ({DIGEST_VERSION}); read it with the release that wrote it, or a later one"
        )));
    }
    if version != u64::from(DIGEST_VERSION) {
        return Err(bad(format!(
            "version {version} is not supported (this build reads {DIGEST_VERSION})"
        )));
    }
    if lines.len() < 2 {
        return Err(truncated());
    }
    let last = lines[lines.len() - 1];
    let header: DigestHeader = serde_json::from_str(first).map_err(malformed)?;
    let trailer: DigestTrailer =
        serde_json::from_str(last).map_err(|e| bad(format!("no trailer (truncated?): {e}")))?;
    let hashed_len = text.len() - last.len() - 1;
    let actual = vtop_core::checksum::sha256_bytes(&text.as_bytes()[..hashed_len]);
    if actual != trailer.sha256 {
        return Err(bad(format!(
            "content hash {actual} does not match the recorded {}",
            trailer.sha256
        )));
    }
    let body = &lines[1..lines.len() - 1];
    if body.len() != header.rows {
        return Err(bad(format!(
            "{} rows, header says {}",
            body.len(),
            header.rows
        )));
    }
    body.iter()
        .map(|line| serde_json::from_str(line).map_err(|e| bad(format!("row: {e}"))))
        .collect()
}

/// One bounded prune pass that keeps its anchor: list the rows, write them to
/// a digest durably, then delete exactly those (the store re-checks each).
/// Returns the number deleted and the digest written, if any rows were.
///
/// A pass with no candidate still calls [`StateStore::prune_listed`], with
/// an empty list: it deletes nothing, and the SQLite store returns the
/// freed pages earlier prunes left on its freelist (#726). Returning early
/// left them in the file for good once nothing more was prunable (review of
/// #972).
pub async fn prune_with_digest(
    store: &dyn StateStore,
    cutoff: &str,
    limit: u32,
    digest_dir: &Path,
) -> Result<(u64, Option<PathBuf>), VtopError> {
    let rows = store.prune_candidates(cutoff, limit).await?;
    if rows.is_empty() {
        store.prune_listed(cutoff, &[]).await?;
        return Ok((0, None));
    }
    let digest = write_digest(digest_dir, cutoff, &rows)?;
    let ids: Vec<String> = rows.into_iter().map(|row| row.batch_id).collect();
    let deleted = store.prune_listed(cutoff, &ids).await?;
    Ok((deleted, Some(digest)))
}

// ---- Unreferenced objects (#774) -------------------------------------------

/// How many keys the detailed output lists by default.
pub const DEFAULT_ORPHAN_LIMIT: usize = 200;

/// Which kind of handed-back row recorded an unreferenced object.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum OrphanKind {
    /// A FAILED row: the attempt uploaded its object and then failed.
    Failed,
    /// A REPLAY_REQUIRED row: recovery handed the range back.
    ReplayRequired,
    /// A SUPERSEDED row (#567): the source committed past the range.
    Superseded,
}

impl OrphanKind {
    pub fn as_str(self) -> &'static str {
        match self {
            OrphanKind::Failed => "failed",
            OrphanKind::ReplayRequired => "replay_required",
            OrphanKind::Superseded => "superseded",
        }
    }

    fn of(state: BatchState) -> Option<Self> {
        match state {
            BatchState::Failed => Some(OrphanKind::Failed),
            BatchState::ReplayRequired => Some(OrphanKind::ReplayRequired),
            BatchState::Superseded => Some(OrphanKind::Superseded),
            _ => None,
        }
    }
}

/// An object a handed-back row recorded and no live row names.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct OrphanObject {
    pub uri: String,
    /// The kind of the row that recorded it; the first of [`OrphanKind`]'s
    /// order when several attempts recorded one key.
    pub kind: OrphanKind,
    /// The size the ledger recorded, if it recorded one.
    pub size_bytes: Option<u64>,
    /// The handed-back rows that recorded it, sorted.
    pub batch_ids: Vec<String>,
}

/// The unreferenced objects of one source.
#[derive(Debug, Clone, Serialize)]
pub struct OrphanSource {
    pub source_type: SourceType,
    pub source_name: String,
    /// Every unreferenced object of the source, not only the page listed.
    pub count: u64,
    /// The sizes the ledger recorded, summed; an object with no recorded
    /// size adds nothing.
    pub size_bytes: u64,
    /// `count` by kind, for the kinds that occur.
    pub by_kind: BTreeMap<&'static str, u64>,
    /// This page's keys, in key order.
    pub objects: Vec<OrphanObject>,
}

/// Which page of the keys to list. Counts and sizes are never paged.
#[derive(Debug, Clone)]
pub struct OrphanOptions {
    /// Most keys listed in one run.
    pub limit: usize,
    /// List keys after this one (the previous run's `next_after`).
    pub after: Option<String>,
}

impl Default for OrphanOptions {
    fn default() -> Self {
        Self {
            limit: DEFAULT_ORPHAN_LIMIT,
            after: None,
        }
    }
}

/// The objects handed-back attempts left that nothing names. Informational:
/// it costs storage and loses nothing, so it never changes the audit's
/// verdict.
#[derive(Debug, Clone, Default, Serialize)]
pub struct OrphanReport {
    pub count: u64,
    pub size_bytes: u64,
    pub sources: Vec<OrphanSource>,
    /// Keys listed in this run.
    pub listed: usize,
    /// Pass as `--orphans-after` to list the next page; `None` on the last.
    pub next_after: Option<String>,
}

// ---- Storage cross-check ----------------------------------------------------

/// A committed row whose object or manifest the store does not hold as the
/// ledger recorded it, or, with a `kind`, something about the check that is
/// not about one row.
#[derive(Debug, Clone, Default, Serialize)]
pub struct StorageFinding {
    /// Empty in a finding with a `kind`: it names no batch, so nothing that
    /// takes batch ids from this report can take one from it.
    pub batch_id: String,
    pub uri: String,
    pub problem: String,
    /// Absent in a finding about one row.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub kind: Option<StorageFindingKind>,
    /// Batches a finding with a `kind` is about.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub count: Option<usize>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum StorageFindingKind {
    /// Committed batches that left the ledger during the check and are in no
    /// digest the audit reads: nothing was asked about them.
    NotChecked,
}

impl StorageFinding {
    /// A finding about one of `batch_id`'s objects.
    fn of(batch_id: String, uri: String, problem: String) -> Self {
        Self {
            batch_id,
            uri,
            problem,
            ..Self::default()
        }
    }
}

/// Where a storage check, or a scrub, stopped, because the ledger or the prune
/// digests could not be read any further.
#[derive(Debug, Clone, Serialize)]
pub struct Incomplete {
    /// Committed batches whose objects were asked about.
    pub checked: usize,
    /// Committed batches the run had to cover.
    pub of: usize,
    pub error: String,
}

/// What [`StorageCheck::run`] found, as far as it came.
#[derive(Debug, Default)]
pub struct StorageChecked {
    pub findings: Vec<StorageFinding>,
    /// `None` when the check covered every committed batch.
    pub incomplete: Option<Incomplete>,
}

/// What [`probe`] found, in the two parts a report lists one after the other.
#[derive(Default)]
struct Probed {
    /// Committed rows that name no object or no manifest.
    unnamed: Vec<StorageFinding>,
    /// What the store said of the ones that are named.
    probed: Vec<StorageFinding>,
}

/// Ask the object store about every committed row's object and manifest:
/// present, and of the recorded size. A HEAD cannot prove content; for that,
/// `verify-manifest` downloads and recomputes. Bounded concurrency.
async fn probe(backend: &dyn vtop_upload::UploadBackend, records: &[BatchRecord]) -> Probed {
    use futures::StreamExt;
    // A committed row that names no object or no manifest is a finding in
    // itself, not a probe to skip: skipped, it let the check pass without
    // having checked that batch at all (review of #573).
    let mut findings: Vec<StorageFinding> = Vec::new();
    let mut probes = Vec::new();
    for record in records
        .iter()
        .filter(|record| record.state == BatchState::SourceCommitted)
    {
        for (what, uri, size) in [
            ("object", &record.object_uri, record.object_size_bytes),
            ("manifest", &record.manifest_uri, None),
        ] {
            match uri {
                Some(uri) => probes.push((record.batch_id.clone(), uri.clone(), size)),
                None => findings.push(StorageFinding::of(
                    record.batch_id.clone(),
                    String::new(),
                    format!("the committed row names no {what}"),
                )),
            }
        }
    }
    let probed: Vec<StorageFinding> = futures::stream::iter(probes)
        .map(|(batch_id, uri, size)| async move {
            match backend.head_object(&uri).await {
                Err(error) => Some(StorageFinding::of(
                    batch_id,
                    uri,
                    format!("not readable: {error}"),
                )),
                Ok(head) => match (size, head.size_bytes) {
                    (Some(want), Some(got)) if u64::try_from(want).ok() != Some(got) => {
                        Some(StorageFinding::of(
                            batch_id,
                            uri,
                            format!("{got} bytes stored, the ledger recorded {want}"),
                        ))
                    }
                    // The ledger knows the size and the store did not say:
                    // nothing was compared, so it is not a pass (review of
                    // #573; a command backend whose output did not parse).
                    (Some(want), None) => Some(StorageFinding::of(
                        batch_id,
                        uri,
                        format!("the store reported no size; the ledger recorded {want}"),
                    )),
                    _ => None,
                },
            }
        })
        .buffer_unordered(16)
        .filter_map(|finding| async move { finding })
        .collect()
        .await;
    Probed {
        unnamed: findings,
        probed,
    }
}

/// Ledger rows [`StorageCheck::run`] is asked to read at a time.
pub const STORAGE_PAGE: u32 = 500;

/// The check of the object store that follows [`audit_ledger`]: which rows it
/// has to cover, and the digests the audit read.
pub struct StorageCheck {
    digests: Digests,
    /// [`hash128`] of the batch id of each committed row the ledger had.
    committed: Vec<u128>,
}

impl StorageCheck {
    /// [`probe`] every committed row of the ledger and of the digests, `page`
    /// ledger rows at a time (#736): the requests to the object store take
    /// minutes to hours, and no statement is open while they run.
    ///
    /// These are the batches the verdict covers and no others: a walk that
    /// also took in what was committed since would not end beside engines
    /// that commit as fast as it asks. They are known by their ids, as a set,
    /// and not as those up to a last id or a time: the id begins with its
    /// host's clock, and after a clock is set back a new batch sorts among
    /// the old ones. The ids are listed once, before the first request. Each
    /// of the set is asked about, or is counted as not checked. Both grow with
    /// the ledger: the set by 16 bytes a batch, the list by an id.
    ///
    /// The pages are not the instant the audit judged. A row that was pruned
    /// since is in none that is still to come, and not in the digests the
    /// audit read; but a prune writes its digest before it deletes, so after
    /// the last page the digest files that are new since the audit are read,
    /// and those of the batches whose turn did not come are asked about. One
    /// that is not there either (the prune wrote its digest to another
    /// directory) was not checked, and that is a finding.
    ///
    /// A row that is in the ledger and in a digest is asked about, and
    /// reported, for each.
    ///
    /// A ledger that stops answering ends the check, not the audit: the
    /// findings so far are returned with [`StorageChecked::incomplete`]. They
    /// are of objects that are missing now, and an hour of requests stands
    /// behind them.
    pub async fn run(
        self,
        backend: &dyn vtop_upload::UploadBackend,
        store: &dyn StateStore,
        digest_dir: &Path,
        page: u32,
    ) -> StorageChecked {
        let Self { digests, committed } = self;
        let is_committed = |row: &&BatchRecord| row.state == BatchState::SourceCommitted;
        let mut unasked: HashSet<u128> = committed.into_iter().collect();
        let mut stopped: Option<VtopError> = None;
        let ids = match store.batch_ids_newest_first().await {
            Ok(mut ids) => {
                ids.retain(|id| unasked.contains(&hash128(id)));
                ids.sort_unstable();
                ids
            }
            Err(error) => {
                stopped = Some(error);
                Vec::new()
            }
        };
        unasked.extend(
            digests
                .rows
                .iter()
                .filter(is_committed)
                .map(|row| hash128(&row.batch_id)),
        );
        let of = unasked.len();
        let mut ask = |rows: &[BatchRecord]| {
            for row in rows.iter().filter(is_committed) {
                unasked.remove(&hash128(&row.batch_id));
            }
        };
        // With each finding, when its row was created: the ledger is read by
        // batch id and its findings are listed newest first, as they were when
        // the rows came from one list.
        let mut unnamed: Vec<(String, StorageFinding)> = Vec::new();
        let mut probed: Vec<(String, StorageFinding)> = Vec::new();
        for ids in ids.chunks(page.max(1) as usize) {
            let rows = match store.batches_by_ids(ids).await {
                Ok(rows) => rows,
                Err(error) => {
                    stopped = Some(error);
                    break;
                }
            };
            ask(&rows);
            let found = probe(backend, &rows).await;
            let dated = |finding: StorageFinding| {
                let created = rows
                    .iter()
                    .find(|row| row.batch_id == finding.batch_id)
                    .map_or(String::new(), |row| row.created_at.clone());
                (created, finding)
            };
            unnamed.extend(found.unnamed.into_iter().map(dated));
            probed.extend(found.probed.into_iter().map(dated));
        }
        let newest_first = |mut findings: Vec<(String, StorageFinding)>| -> Vec<StorageFinding> {
            findings.sort_by(|(a, _), (b, _)| b.cmp(a));
            findings.into_iter().map(|(_, finding)| finding).collect()
        };
        let mut found = Probed {
            unnamed: newest_first(unnamed),
            probed: newest_first(probed),
        };
        if stopped.is_none() {
            ask(&digests.rows);
            let of_digests = probe(backend, &digests.rows).await;
            found.unnamed.extend(of_digests.unnamed);
            found.probed.extend(of_digests.probed);
            match Digests::since(digest_dir, &digests.files) {
                Ok(mut since) => {
                    since.rows.retain(|row| {
                        is_committed(&row) && unasked.remove(&hash128(&row.batch_id))
                    });
                    let second = probe(backend, &since.rows).await;
                    found.unnamed.extend(second.unnamed);
                    found.probed.extend(second.probed);
                }
                Err(error) => stopped = Some(error),
            }
        }
        let incomplete = stopped.map(|error| Incomplete {
            checked: of - unasked.len(),
            of,
            error: error.to_string(),
        });
        // After a stop these are batches whose turn did not come, and the
        // count above says so.
        if incomplete.is_none() && !unasked.is_empty() {
            found.unnamed.push(StorageFinding {
                kind: Some(StorageFindingKind::NotChecked),
                count: Some(unasked.len()),
                problem: format!(
                    "pruned from the ledger while the storage was checked, and in no digest in \
                     {}: not checked. Give the directory the prune writes to as --digest-dir and \
                     run the audit again",
                    digest_dir.display()
                ),
                ..StorageFinding::default()
            });
        }
        StorageChecked {
            findings: found.unnamed.into_iter().chain(found.probed).collect(),
            incomplete,
        }
    }
}

// ---- The audit ------------------------------------------------------------

/// Audit the ledger and the prune digests in `digest_dir`, reading the ledger
/// a row at a time (#736). The report's `storage` is `None`; the returned
/// [`StorageCheck`] finds what goes there.
///
/// The ledger is one statement, so one instant, whatever an engine beside the
/// audit writes meanwhile. It is read a second time if files have to be told
/// apart by the hashes in their rows ([`LedgerScan::files_to_tell_apart`]). A
/// file that has to be only since then has none, and its range is undecided in
/// this audit. The digests are read after it: a prune writes its
/// digest before it deletes, so a row that left the ledger after that instant
/// is in the ledger's rows, and one that left before it is in a digest.
pub async fn audit_ledger(
    store: &dyn StateStore,
    digest_dir: &Path,
    options: &OrphanOptions,
) -> Result<(AuditReport, StorageCheck), VtopError> {
    let mut scan = scan_ledger(store, HashSet::new()).await?;
    let mut digests = Digests::read(digest_dir)?;
    // Nearly always none: a file from which a range failed, and whose rows can
    // be of two files.
    let files = scan.files_to_tell_apart(&digests.rows);
    if !files.is_empty() {
        // Only one scan is held at a time, and only the second is judged, with
        // digests that were read after it.
        drop((scan, digests));
        scan = scan_ledger(store, files).await?;
        digests = Digests::read(digest_dir)?;
    }
    Ok(judge(scan, digests, options))
}

/// The whole ledger, with the hashes that the rows of `files` record.
async fn scan_ledger(
    store: &dyn StateStore,
    files: HashSet<Unit>,
) -> Result<LedgerScan, VtopError> {
    let mut scan = LedgerScan::of_files(files);
    store
        .for_each_batch(&mut |row| {
            scan.ledger_row(&row);
            Ok(())
        })
        .await?;
    Ok(scan)
}

/// The second half of [`audit_ledger`]: `scan` holds the whole ledger, and
/// the statement it was read with is closed. `digests` were read after that.
fn judge(
    scan: LedgerScan,
    digests: Digests,
    options: &OrphanOptions,
) -> (AuditReport, StorageCheck) {
    let ledger_rows = scan.ledger_rows();
    let (units, orphans, committed) = scan.finish(&digests.rows, options);
    let report = AuditReport {
        ledger_rows,
        digest_rows: digests.rows.len(),
        digest_files: digests.files.len(),
        units,
        storage: None,
        storage_incomplete: None,
        orphans,
        allow_undecided: false,
    };
    (report, StorageCheck { digests, committed })
}

// ---- Output ---------------------------------------------------------------

/// The audit's result, as printed and as exported.
#[derive(Debug, Serialize)]
pub struct AuditReport {
    pub ledger_rows: usize,
    pub digest_rows: usize,
    pub digest_files: usize,
    pub units: Vec<UnitReport>,
    /// `None` when storage was not checked.
    pub storage: Option<Vec<StorageFinding>>,
    /// The storage check stopped before its end: `storage` holds what it had
    /// found, and an empty one says nothing about the rest. Absent otherwise.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub storage_incomplete: Option<Incomplete>,
    /// Objects failed attempts left that no committed row names (#774).
    /// Informational: never part of [`AuditReport::passed`].
    pub orphans: OrphanReport,
    /// Whether the audit passes with undecided ranges. They are listed and
    /// counted all the same.
    #[serde(skip)]
    pub allow_undecided: bool,
}

impl AuditReport {
    pub fn passed(&self) -> bool {
        self.complete()
            && !self.has_findings()
            && (self.allow_undecided || self.undecided_ranges() == 0)
    }

    /// Failed ranges of which the ledger cannot say whether they are archived.
    pub fn undecided_ranges(&self) -> usize {
        self.units.iter().map(|unit| unit.undecided.len()).sum()
    }

    /// Whether everything the audit was asked to check was checked.
    pub fn complete(&self) -> bool {
        self.storage_incomplete.is_none()
    }

    /// Whether the metrics file is to say what this audit found. Lost data is
    /// published however far the storage check came, so that no `passed 1` of
    /// an earlier audit stands beside it. An audit that found nothing and did
    /// not get through is not: `passed 0` would report a loss nobody saw, and
    /// `passed 1` one that nobody ruled out.
    pub fn settles_the_metrics(&self) -> bool {
        self.complete() || self.has_findings()
    }

    fn has_findings(&self) -> bool {
        self.units.iter().any(UnitReport::has_findings)
            || self.storage.as_ref().is_some_and(|f| !f.is_empty())
    }

    /// The report's last line. What was found stays found when the check
    /// stopped after it.
    pub fn verdict(&self) -> String {
        let verdict = match (self.has_findings(), self.complete()) {
            (true, _) => "FAILED".to_owned(),
            (false, false) => "INCOMPLETE".to_owned(),
            (false, true) => match self.undecided_ranges() {
                0 => "PASSED".to_owned(),
                _ if !self.allow_undecided => "UNDECIDED".to_owned(),
                1 => "PASSED, 1 range undecided".to_owned(),
                ranges => format!("PASSED, {ranges} ranges undecided"),
            },
        };
        format!("coverage audit {verdict}")
    }

    /// The report as text, a line at a time: one line or more per source
    /// unit, so the lines are given to `out` rather than collected (#736).
    pub fn write_lines(
        &self,
        out: &mut dyn FnMut(String) -> Result<(), VtopError>,
    ) -> Result<(), VtopError> {
        out(format!(
            "audited {} ledger row(s) and {} digested row(s) from {} digest file(s); {} source unit(s)",
            self.ledger_rows,
            self.digest_rows,
            self.digest_files,
            self.units.len()
        ))?;
        let bound = |at: u64| {
            if at == END_OF_FILE {
                "end of file".to_owned()
            } else {
                at.to_string()
            }
        };
        for unit in &self.units {
            let recreated = matches!(unit.unit, Unit::Kafka { .. }) && !unit.unproven.is_empty();
            let verdict = match (unit.not_judged, unit.has_findings()) {
                (Some(_), _) => "skip",
                (None, true) => "FAIL",
                // The start of a recreated topic is not judged.
                (None, false) if recreated || !unit.undecided.is_empty() => "part",
                (None, false) => "ok",
            };
            out(format!(
                "{verdict:4} {}: {} committed range(s) over [{}, {}), {} duplicated",
                unit.unit,
                unit.committed,
                unit.audited_from,
                bound(unit.committed_through),
                unit.duplicated
            ))?;
            if let Some(why) = unit.not_judged {
                out(format!("     not judged: {why}"))?;
            }
            if let Some(first) = unit.not_judged_below {
                out(format!(
                    "     not judged [0, {first}): the ledger has no row of these bytes for this \
                     file. They can be archived under a name the file had before, or by rows that \
                     were pruned and whose digest was not found, or not at all"
                ))?;
            }
            for hole in &unit.failed_holes {
                if let Some(reason) = hole.reason {
                    out(format!(
                        "     hole [{}, {}): failed ({}), and what later rows have there is not \
                         shown to be the same: the file was written again after the range was \
                         first read, or replaced by one with the same inode number. {} (runbook \
                         VtopSourceReplayRefused)",
                        hole.start,
                        hole.end,
                        hole.failed_batches.join(", "),
                        reason.text()
                    ))?;
                    continue;
                }
                out(format!(
                    "     hole [{}, {}): failed and never re-archived ({})",
                    hole.start,
                    hole.end,
                    hole.failed_batches.join(", ")
                ))?;
            }
            for range in &unit.undecided {
                if let Some(reason) = range.reason {
                    out(format!(
                        "     undecided [{}, {}): {}",
                        range.start,
                        range.end,
                        reason.text()
                    ))?;
                    continue;
                }
                out(format!(
                    "     undecided [{}, {}): failed ({}); later rows cover it, but the ledger \
                     cannot show that they are of the same file",
                    range.start,
                    range.end,
                    range.failed_batches.join(", ")
                ))?;
            }
            for hole in &unit.unexplained_holes {
                let why = if unit.unit.contiguous() {
                    "nothing in the ledger archived it"
                } else {
                    "no records archived (compaction or transaction markers can leave such gaps)"
                };
                out(format!("     gap [{}, {}): {why}", hole.start, hole.end))?;
            }
            if let Some(hole) = &unit.recreated_hole {
                out(format!(
                    "     hole [{}, {}): the topic was deleted and recreated, and nothing of the \
                     new one is recorded below the offset the old one had reached. Its records \
                     there are missing, or are recorded under the old topic id. Read the topic \
                     once with a second engine while it still holds them (runbook \
                     VtopKafkaTopicRecreated). This entry stays after that: the second engine has \
                     its own ledger, so audit that one too",
                    hole.start, hole.end
                ))?;
            }
            for hole in unit.unproven.iter().filter(|_| recreated) {
                out(format!(
                    "     not judged [{}, {}): the topic was deleted and recreated, and the \
                     ledger does not say whether the new one had records there (retention may \
                     have removed them before they were read)",
                    hole.start, hole.end
                ))?;
            }
            for hole in unit.unproven.iter().filter(|_| !recreated) {
                out(format!(
                    "     unproven [{}, {}): a stretch a window spanning a rotation may have \
                     read; the ledger does not record whether it did (a skip by a release \
                     before #564 looks the same)",
                    hole.start,
                    bound(hole.end)
                ))?;
            }
            for pending in &unit.pending {
                out(format!(
                    "     pending [{}, {}): {} is {}",
                    pending.start,
                    pending.end,
                    pending.batch_id,
                    pending.state.as_str()
                ))?;
            }
        }
        self.orphan_lines(out)?;
        match &self.storage {
            None => out("storage: not checked (pass --check-storage)".into())?,
            Some(findings) if findings.is_empty() && self.complete() => {
                out("storage: every committed object and manifest is present".into())?
            }
            Some(findings) => {
                for finding in findings {
                    out(match finding.count {
                        Some(count) => {
                            format!(
                                "FAIL storage {count} committed batch(es): {}",
                                finding.problem
                            )
                        }
                        None => format!(
                            "FAIL storage {} ({}): {}",
                            finding.uri, finding.batch_id, finding.problem
                        ),
                    })?;
                }
            }
        }
        if let Some(stop) = &self.storage_incomplete {
            // All of them, when a digest could not be read after the last page.
            let rest = if stop.checked < stop.of {
                ". Nothing is known about the rest; run the audit again"
            } else {
                ""
            };
            out(format!(
                "storage: INCOMPLETE: {} of {} committed batch(es) checked, then the check \
                 stopped: {}{rest}",
                stop.checked, stop.of, stop.error
            ))?;
        }
        out(self.verdict())
    }

    /// [`Self::write_lines`], collected.
    pub fn lines(&self) -> Vec<String> {
        let mut lines = Vec::new();
        // Pushing a line does not fail, so nothing here does.
        let _ = self.write_lines(&mut |line| {
            lines.push(line);
            Ok(())
        });
        lines
    }

    /// The report as [`crate::report::pretty`] prints it, given to `out` in
    /// pieces: the units are serialised one at a time, not as one tree
    /// (#736).
    pub fn write_json(
        mut self,
        out: &mut dyn FnMut(&str) -> Result<(), VtopError>,
    ) -> Result<(), VtopError> {
        const NO_UNITS: &str = "\n  \"units\": []";
        let units = std::mem::take(&mut self.units);
        // A line break in a string is escaped and a nested key is indented
        // further, so this is the report's own key and nothing else.
        let text = crate::report::pretty(&self)?;
        let at = text.find(NO_UNITS).ok_or_else(|| {
            VtopError::Other("the audit report has no `units` to print".to_owned())
        })?;
        let (before, rest) = text.split_at(at + NO_UNITS.len() - "[]".len());
        out(before)?;
        let mut rows = JsonRows::nested();
        for unit in units {
            out(&rows.row(&unit)?)?;
        }
        out(rows.end())?;
        out(&rest["[]".len()..])
    }

    fn orphan_lines(
        &self,
        out: &mut dyn FnMut(String) -> Result<(), VtopError>,
    ) -> Result<(), VtopError> {
        let orphans = &self.orphans;
        if orphans.count == 0 {
            return out("unreferenced objects: none".into());
        }
        out(format!(
            "unreferenced objects: {} object(s), {} recorded byte(s), uploaded by a failed, \
             replay-required or superseded attempt and named by no committed row. This is \
             storage cost, never loss, and does not change the verdict. Nothing was deleted \
             (under Object Lock an object stays until its retention date). An object whose \
             ledger row a power loss rolled back is in no row and is not listed",
            orphans.count, orphans.size_bytes
        ))?;
        for source in &orphans.sources {
            let kinds: Vec<String> = source
                .by_kind
                .iter()
                .map(|(kind, count)| format!("{kind} {count}"))
                .collect();
            out(format!(
                "     {} {}: {} object(s), {} byte(s) ({})",
                source.source_type.as_str(),
                source.source_name,
                source.count,
                source.size_bytes,
                kinds.join(", ")
            ))?;
            for object in &source.objects {
                out(format!(
                    "          {} {} ({}){}",
                    object.kind.as_str(),
                    object.uri,
                    object.batch_ids.join(", "),
                    object
                        .size_bytes
                        .map_or(String::new(), |size| format!(", {size} byte(s)"))
                ))?;
            }
        }
        out(match &orphans.next_after {
            Some(after) => format!(
                "     listed {} of {}; for the next page pass --orphans-after {after}",
                orphans.listed, orphans.count
            ),
            None => format!("     listed {} of {}", orphans.listed, orphans.count),
        })
    }

    /// The audit as a Prometheus text-format file, for a node exporter's
    /// textfile collector: counts by source type, never by path (paths are
    /// unbounded and would make the series count grow with the archive).
    pub fn prometheus_text(&self, now_unix: i64) -> String {
        let mut by_type: BTreeMap<&str, [u64; 7]> = BTreeMap::new();
        for unit in &self.units {
            let counts = by_type.entry(unit.unit.source_type().as_str()).or_default();
            counts[0] += unit.failed_holes.len() as u64;
            counts[1] += unit.unexplained_holes.len() as u64;
            counts[2] += unit.pending.len() as u64;
            counts[3] += unit.duplicated;
            counts[4] += 1;
            counts[5] += unit.unproven.len() as u64;
            counts[6] += unit.undecided.len() as u64;
        }
        let types: Vec<_> = by_type.into_iter().collect();
        let mut out = String::new();
        let families: [(&str, &str, usize); 7] = [
            (
                "vtop_coverage_audit_failed_holes",
                "Ranges that failed and no later committed range covers (lost data)",
                0,
            ),
            (
                "vtop_coverage_audit_unexplained_gaps",
                "Stretches between committed ranges nothing archived (lost data for file and spool sources)",
                1,
            ),
            (
                "vtop_coverage_audit_pending_ranges",
                "Ranges of batches on their way, and failed ranges above the committed point, to be read again",
                2,
            ),
            (
                "vtop_coverage_audit_duplicated",
                "Bytes (file, spool) or offsets (kafka) archived more than once",
                3,
            ),
            ("vtop_coverage_audit_units", "Source units audited", 4),
            (
                "vtop_coverage_audit_unproven_ranges",
                "Stretches of files around a mid-window rotation that the ledger cannot place (not findings)",
                5,
            ),
            (
                "vtop_coverage_audit_undecided_ranges",
                "Ranges of files and spools that failed or have no row, under rows that may be of another file: look for them in the archive",
                6,
            ),
        ];
        for (name, help, index) in families {
            out.push_str(&format!("# HELP {name} {help}\n# TYPE {name} gauge\n"));
            for (source_type, counts) in &types {
                out.push_str(&format!(
                    "{name}{{source_type=\"{source_type}\"}} {}\n",
                    counts[index]
                ));
            }
        }
        // Unreferenced objects (#774), by source type: a source type with only
        // such objects has no unit, so the types are the union of both.
        let mut orphans: BTreeMap<&str, (u64, u64)> = types
            .iter()
            .map(|(source_type, _)| (*source_type, (0, 0)))
            .collect();
        for source in &self.orphans.sources {
            let entry = orphans.entry(source.source_type.as_str()).or_default();
            entry.0 += source.count;
            entry.1 += source.size_bytes;
        }
        for (name, help, bytes) in [
            (
                "vtop_coverage_audit_unreferenced_objects",
                "Objects a failed, replay-required or superseded attempt uploaded that no committed row names (storage cost, not loss)",
                false,
            ),
            (
                "vtop_coverage_audit_unreferenced_object_bytes",
                "Recorded size of those objects (storage cost, not loss)",
                true,
            ),
        ] {
            out.push_str(&format!("# HELP {name} {help}\n# TYPE {name} gauge\n"));
            for (source_type, (count, size)) in &orphans {
                out.push_str(&format!(
                    "{name}{{source_type=\"{source_type}\"}} {}\n",
                    if bytes { *size } else { *count }
                ));
            }
        }
        // 0 says that every object is there, which a check that stopped
        // cannot say; what it did find, it counts.
        let storage = match &self.storage {
            Some(found) if self.complete() || !found.is_empty() => found.len() as i64,
            _ => -1,
        };
        out.push_str(
            "# HELP vtop_coverage_audit_storage_findings Committed objects or manifests missing or \
             of the wrong size (-1: not checked)\n# TYPE vtop_coverage_audit_storage_findings gauge\n",
        );
        out.push_str(&format!("vtop_coverage_audit_storage_findings {storage}\n"));
        out.push_str(
            "# HELP vtop_coverage_audit_passed 1 if the audit found no lost data and left no range \
             undecided that was not allowed\n\
             # TYPE vtop_coverage_audit_passed gauge\n",
        );
        out.push_str(&format!(
            "vtop_coverage_audit_passed {}\n",
            u8::from(self.passed())
        ));
        out.push_str(
            "# HELP vtop_coverage_audit_last_run_timestamp_seconds When the audit last ran\n\
             # TYPE vtop_coverage_audit_last_run_timestamp_seconds gauge\n",
        );
        out.push_str(&format!(
            "vtop_coverage_audit_last_run_timestamp_seconds {now_unix}\n"
        ));
        out
    }
}

/// Write `text` to `path` atomically, so a collector never reads half a file.
pub fn write_textfile(path: &Path, text: &str) -> Result<(), VtopError> {
    let dir = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let tmp = dir.join(format!(
        ".{}.tmp",
        path.file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("coverage")
    ));
    std::fs::write(&tmp, text)?;
    std::fs::rename(&tmp, path)?;
    Ok(())
}

#[cfg(test)]
mod reference;
#[cfg(test)]
mod same_file_tests;
#[cfg(test)]
mod scan_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use vtop_core::types::TelemetryFormat;

    fn file(path: &str, inode: u64, start: u64, end: u64) -> ProgressMarker {
        ProgressMarker::File {
            path: path.into(),
            inode: Some(inode),
            start_byte: start,
            end_byte: end,
            // A file larger than any read here: one generation throughout,
            // unless a test says otherwise (see `sized`).
            file_size: 1 << 40,
            mtime: String::new(),
            content_fingerprint: None,
            tail_fingerprint: None,
            ctime: None,
            prefix_digest: None,
            born: None,
        }
    }

    /// A one-read window over `[start, end)` of `path`/`inode` that saw the
    /// file at `size` bytes.
    fn sized(
        id: &str,
        state: BatchState,
        inode: u64,
        start: u64,
        end: u64,
        size: u64,
    ) -> BatchRecord {
        let marker = |end_byte: u64| ProgressMarker::File {
            path: "/a.log".into(),
            inode: Some(inode),
            start_byte: start,
            end_byte,
            file_size: size,
            mtime: String::new(),
            content_fingerprint: None,
            tail_fingerprint: None,
            ctime: None,
            prefix_digest: None,
            born: None,
        };
        row(id, state, marker(start), marker(end))
    }

    fn kafka(start: i64, end: i64) -> ProgressMarker {
        ProgressMarker::Kafka {
            topic: "t".into(),
            partition: 0,
            start_offset: start,
            end_offset: end,
            consumer_group: "g".into(),
            topic_id: None,
        }
    }

    fn row(id: &str, state: BatchState, start: ProgressMarker, end: ProgressMarker) -> BatchRecord {
        BatchRecord {
            batch_id: id.into(),
            tenant: "t".into(),
            source_type: start.source_type(),
            source_name: "s".into(),
            format: TelemetryFormat::Raw,
            state,
            progress_start: start,
            progress_end: end,
            object_uri: Some(format!("s3://b/{id}.raw.gz")),
            manifest_uri: Some(format!("s3://b/{id}.manifest.json")),
            object_sha256: None,
            manifest_sha256: None,
            manifest_version_id: None,
            object_size_bytes: Some(10),
            verification_class: None,
            sealed_at: None,
            record_count: Some(1),
            error_message: None,
            owner: None,
            lease_expires_at: None,
            created_at: chrono::Utc::now().to_rfc3339(),
            updated_at: chrono::Utc::now().to_rfc3339(),
            resume: None,
        }
    }

    /// A one-read window over `[start, end)` of `/a.log`, inode 7.
    fn bytes(id: &str, state: BatchState, start: u64, end: u64) -> BatchRecord {
        row(
            id,
            state,
            file("/a.log", 7, start, start),
            file("/a.log", 7, start, end),
        )
    }

    use BatchState::{Failed, ReplayRequired, SourceCommitted as Committed, Superseded, Verified};

    /// Review of #573: a VERIFIED range covering part of a gap excuses only
    /// that part; the rest of the gap is still lost.
    #[test]
    fn work_in_flight_excuses_only_the_part_of_a_gap_it_covers() {
        let units = audit([
            bytes("a", Committed, 0, 10),
            bytes("held", Verified, 10, 15),
            bytes("c", Committed, 20, 30),
        ]);
        let unit = &units[0];
        assert!(unit.has_findings(), "{unit:?}");
        assert_eq!(
            unit.unexplained_holes,
            vec![Hole {
                start: 15,
                end: 20,
                failed_batches: vec![],
                reason: None,
            }]
        );
        assert_eq!(unit.pending.len(), 1);
        assert_eq!((unit.pending[0].start, unit.pending[0].end), (10, 15));
    }

    /// A failed row covering part of a gap names that part; the rest is
    /// reported apart, not absorbed into it.
    #[test]
    fn a_failed_row_names_only_the_part_of_a_gap_it_covers() {
        let units = audit([
            bytes("a", Committed, 0, 10),
            bytes("lost", Failed, 10, 12),
            bytes("c", Committed, 20, 30),
        ]);
        let unit = &units[0];
        assert_eq!(
            (unit.failed_holes[0].start, unit.failed_holes[0].end),
            (10, 12)
        );
        assert_eq!(
            (
                unit.unexplained_holes[0].start,
                unit.unexplained_holes[0].end
            ),
            (12, 20)
        );
    }

    /// Review of #573: rows without an inode could be two files at one path;
    /// their ranges are reported, never judged as one file.
    #[test]
    fn a_path_known_only_without_inodes_is_not_judged() {
        let legacy = |id: &str, start: u64, end: u64| {
            let marker = |at: u64| ProgressMarker::File {
                path: "/legacy.log".into(),
                inode: None,
                start_byte: at,
                end_byte: end,
                file_size: end,
                mtime: String::new(),
                content_fingerprint: None,
                tail_fingerprint: None,
                ctime: None,
                prefix_digest: None,
                born: None,
            };
            row(id, Committed, marker(start), marker(start))
        };
        let units = audit([legacy("a", 0, 10), legacy("b", 50, 60)]);
        let unit = &units[0];
        assert!(unit.not_judged.is_some());
        assert!(!unit.has_findings(), "a gap across what may be two files");
    }

    /// Review of #573: a window that spans a rotation covers the old file to
    /// its end and the new file over its LAST read. Below that read the new
    /// file is unproven - the ledger does not say where the window's reading
    /// of it began - which is reported, and is not a finding.
    #[test]
    fn a_window_across_a_rotation_covers_both_files() {
        let units = audit([
            row(
                "old",
                Committed,
                file("/a.log", 1, 0, 0),
                file("/a.log", 1, 0, 100),
            ),
            row(
                "across",
                Committed,
                file("/a.log", 1, 100, 100),
                file("/a.log", 2, 20, 30),
            ),
            row(
                "new",
                Committed,
                file("/a.log", 2, 30, 30),
                file("/a.log", 2, 30, 60),
            ),
        ]);
        assert_eq!(units.len(), 2);
        for unit in &units {
            assert!(!unit.has_findings(), "{unit:?}");
        }
        let old = units
            .iter()
            .find(|u| matches!(u.unit, Unit::File { inode: Some(1), .. }))
            .unwrap();
        // The old file is credited only through its own last commit; how far
        // the rotation window read on into it is unproven, not committed.
        assert_eq!(old.committed_through, 100);
        assert_eq!(
            old.unproven
                .iter()
                .map(|hole| (hole.start, hole.end))
                .collect::<Vec<_>>(),
            vec![(100, END_OF_FILE)]
        );
        let new = units
            .iter()
            .find(|u| matches!(u.unit, Unit::File { inode: Some(2), .. }))
            .unwrap();
        assert_eq!((new.audited_from, new.committed_through), (20, 60));
        assert_eq!(
            new.unproven,
            vec![Hole {
                start: 0,
                end: 20,
                failed_batches: Vec::new(),
                reason: None,
            }]
        );
        assert!(new.unexplained_holes.is_empty() && new.failed_holes.is_empty());
    }

    /// Review of #573: crediting the new file from byte 0 hid the skip a
    /// release before #564 made - it resumed a rotated-in file at the old
    /// one's offset. A window whose last read on the new file started at 80
    /// leaves [0, 80) visible as unproven; one whose read started at 0 is
    /// credited from 0 and leaves nothing.
    #[test]
    fn a_rotated_in_file_read_from_the_old_offset_is_not_credited_from_zero() {
        let skipped = audit([row(
            "across",
            Committed,
            file("/a.log", 1, 50, 50),
            file("/a.log", 2, 80, 120),
        )]);
        let new = skipped
            .iter()
            .find(|u| matches!(u.unit, Unit::File { inode: Some(2), .. }))
            .unwrap();
        assert_eq!(new.audited_from, 80);
        assert_eq!((new.unproven[0].start, new.unproven[0].end), (0, 80));
        let lines = AuditReport {
            units: skipped.clone(),
            ledger_rows: 1,
            digest_rows: 0,
            digest_files: 0,
            storage: None,
            storage_incomplete: None,
            orphans: OrphanReport::default(),
            allow_undecided: false,
        }
        .lines();
        assert!(
            lines.iter().any(|line| line.contains("unproven [0, 80)")),
            "{lines:?}"
        );

        let whole = audit([row(
            "across",
            Committed,
            file("/a.log", 1, 50, 50),
            file("/a.log", 2, 0, 40),
        )]);
        let new = whole
            .iter()
            .find(|u| matches!(u.unit, Unit::File { inode: Some(2), .. }))
            .unwrap();
        assert_eq!(new.audited_from, 0);
        assert!(new.unproven.is_empty());
    }

    /// Review of #573: a window that read part of the old file and then the
    /// new one does not credit the old file to its end - nothing records how
    /// far it read - so a lost tail stays visible as unproven, even for an
    /// old file known only through that window.
    #[test]
    fn a_rotated_out_tail_is_unproven_not_committed() {
        let units = audit([row(
            "across",
            Committed,
            file("/a.log", 1, 0, 0),
            file("/a.log", 2, 0, 40),
        )]);
        let old = units
            .iter()
            .find(|u| matches!(u.unit, Unit::File { inode: Some(1), .. }))
            .expect("the old file is reported for its unproven tail");
        assert_eq!(old.committed, 0);
        assert_eq!(
            (old.unproven[0].start, old.unproven[0].end),
            (0, END_OF_FILE)
        );
        assert!(!old.has_findings());
    }

    /// Review of #573: a copytruncate keeps the inode, and a filesystem can
    /// reuse one for a replacement file. A read that saw the file SMALLER
    /// than what was already read at that path and inode starts a new
    /// generation, judged on its own: the old content's [0,100) no longer
    /// covers the new content, whose skipped start shows as unproven.
    #[test]
    fn new_content_at_the_same_inode_is_a_new_generation() {
        let units = audit([
            sized("old", Committed, 7, 0, 100, 100),
            // Truncated, then resumed at byte 50 of 80: [0,50) of the new
            // content was never read.
            sized("new", Committed, 7, 50, 80, 80),
        ]);
        assert_eq!(units.len(), 2, "{units:?}");
        let new = units
            .iter()
            .find(|u| matches!(u.unit, Unit::File { generation: 1, .. }))
            .expect("the new content is its own unit");
        assert_eq!((new.audited_from, new.committed_through), (50, 80));
        assert_eq!(
            (new.unproven[0].start, new.unproven[0].end),
            (0, 50),
            "the new content's skipped start must not be covered by the old content"
        );
        assert!(new.unit.to_string().contains("generation 1"));

        // A file that only grew stays one generation.
        let grown = audit([
            sized("a", Committed, 7, 0, 100, 100),
            sized("b", Committed, 7, 100, 150, 150),
        ]);
        assert_eq!(grown.len(), 1);
        assert!(grown[0].unproven.is_empty());
    }

    /// Review of #573: below the first commit only what a failed row names is
    /// judged. FAILED [0,5) under a first commit at 10 is a failed hole of
    /// [0,5) - and [5,10), which nothing names, is history the audit cannot
    /// judge, not an unexplained gap.
    #[test]
    fn below_the_first_commit_only_the_failed_range_is_judged() {
        let units = audit([
            bytes("lost", Failed, 0, 5),
            bytes("first", Committed, 10, 20),
        ]);
        let unit = &units[0];
        assert_eq!(
            unit.failed_holes
                .iter()
                .map(|hole| (hole.start, hole.end))
                .collect::<Vec<_>>(),
            vec![(0, 5)]
        );
        assert!(unit.unexplained_holes.is_empty(), "{unit:?}");
        assert!(unit.has_findings(), "a failed range never re-archived");
    }

    /// Review of #573: digests default to the database's own volume, not the
    /// scratch work_dir - unless a directory is configured.
    #[test]
    fn prune_digests_default_beside_a_sqlite_database() {
        let config = crate::testkit::file_config(
            "/tmp/scratch",
            "sqlite:///var/lib/vtop/state.db",
            Vec::new(),
            "mock",
        );
        assert_eq!(
            default_digest_dir(&config),
            PathBuf::from("/var/lib/vtop/state.db.ledger-digests"),
            "named for the database, so a neighbour's digests are not read as its own"
        );
        let mut configured = config.clone();
        configured.engine.ledger_digest_dir = Some("/backed-up/digests".into());
        assert_eq!(
            default_digest_dir(&configured),
            PathBuf::from("/backed-up/digests")
        );
        let memory =
            crate::testkit::file_config("/tmp/scratch", "sqlite::memory:", Vec::new(), "mock");
        assert_eq!(
            default_digest_dir(&memory),
            PathBuf::from("/tmp/scratch/ledger-digests")
        );
        assert_eq!(
            sqlite_database_file("sqlite:state.db?mode=rwc"),
            Some(PathBuf::from("state.db"))
        );
        assert_eq!(sqlite_database_file("postgres://u@h/db"), None);
        // `mode=memory` counts only as the query parameter (review).
        assert_eq!(
            sqlite_database_file("sqlite:///data/mode=memory/state.db"),
            Some(PathBuf::from("/data/mode=memory/state.db"))
        );
        assert_eq!(
            sqlite_database_file("sqlite:file:state.db?cache=shared&mode=memory"),
            None
        );
    }

    /// Review of #573: a prune whose delete failed lists the same rows again;
    /// the same rows are the same digest, written once.
    #[test]
    fn the_same_rows_are_one_digest() {
        let dir = tempfile::tempdir().unwrap();
        let rows = vec![bytes("a", Committed, 0, 10), bytes("b", Committed, 10, 20)];
        let first = write_digest(dir.path(), "c", &rows).unwrap();
        let again = write_digest(
            dir.path(),
            "c",
            &rows.iter().rev().cloned().collect::<Vec<_>>(),
        )
        .unwrap();
        assert_eq!(first, again);
        assert_eq!(read_digests(dir.path()).unwrap().1, 1);
        let other = write_digest(dir.path(), "c", &rows[..1]).unwrap();
        assert_ne!(first, other);
    }

    /// Review of #573: an existing digest is reused only when it verifies and
    /// holds exactly these rows. A damaged one - here, truncated - is replaced
    /// with the digest of the rows in hand, and reads back whole.
    #[test]
    fn a_damaged_digest_of_the_same_rows_is_rewritten_not_trusted() {
        let dir = tempfile::tempdir().unwrap();
        let rows = vec![bytes("a", Committed, 0, 10), bytes("b", Committed, 10, 20)];
        let path = write_digest(dir.path(), "c", &rows).unwrap();
        let whole = std::fs::read_to_string(&path).unwrap();
        std::fs::write(&path, &whole[..whole.len() / 2]).unwrap();
        assert!(
            read_digests(dir.path()).is_err(),
            "the damage is detectable"
        );

        assert_eq!(write_digest(dir.path(), "c", &rows).unwrap(), path);
        let (read, files) = read_digests(dir.path()).unwrap();
        assert_eq!(files, 1);
        assert_eq!(read.len(), 2);
    }

    /// Review of #573: writers of the same digest at once each use their own
    /// temporary file, so every one of them leaves a complete digest behind
    /// and no temporary file is left over.
    #[test]
    fn concurrent_writers_of_one_digest_each_publish_a_complete_file() {
        let dir = tempfile::tempdir().unwrap();
        let rows: Vec<BatchRecord> = (0..200)
            .map(|i| bytes(&format!("r{i:03}"), Committed, i * 10, i * 10 + 10))
            .collect();
        std::thread::scope(|scope| {
            for _ in 0..8 {
                scope.spawn(|| write_digest(dir.path(), "c", &rows).unwrap());
            }
        });
        let (read, files) = read_digests(dir.path()).unwrap();
        assert_eq!((files, read.len()), (1, 200));
        let leftovers: Vec<_> = std::fs::read_dir(dir.path())
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .filter(|name| name.to_string_lossy().ends_with(".tmp"))
            .collect();
        assert!(leftovers.is_empty(), "{leftovers:?}");
    }

    /// Review of #573: a digest directory that does not exist yet - nested,
    /// here - is created (with its parents synced) and the digest lands in
    /// it, readable.
    #[test]
    fn a_missing_digest_directory_is_created_with_its_ancestors() {
        let root = tempfile::tempdir().unwrap();
        let dir = root.path().join("a").join("b").join("digests");
        let rows = vec![bytes("a", Committed, 0, 10)];
        let path = write_digest(&dir, "c", &rows).unwrap();
        assert!(path.starts_with(&dir));
        assert_eq!(read_digests(&dir).unwrap().0.len(), 1);
        // And again into the now-existing directory.
        write_digest(&dir, "c", &rows).unwrap();
    }

    /// #729: the digest parser is what the `ledger_rows` fuzz target drives,
    /// on text rather than a path. It reads back what `write_digest` wrote,
    /// and refuses every prefix of it without panicking.
    #[test]
    fn parse_digest_reads_a_written_digest_and_refuses_its_prefixes() {
        let dir = tempfile::tempdir().unwrap();
        let rows = vec![bytes("a", Committed, 0, 10), bytes("b", Committed, 10, 20)];
        let path = write_digest(dir.path(), "c", &rows).unwrap();
        let text = std::fs::read_to_string(&path).unwrap();
        let parsed = parse_digest(&text, "digest").unwrap();
        assert_eq!(
            parsed
                .iter()
                .map(|r| r.batch_id.as_str())
                .collect::<Vec<_>>(),
            ["a", "b"]
        );
        for end in 0..text.len() - 1 {
            if text.is_char_boundary(end) {
                assert!(
                    parse_digest(&text[..end], "digest").is_err(),
                    "prefix {end}"
                );
            }
        }
        for odd in ["\r", "\n\r", "\r\n\r\n", "{}\r\n{}", "\n\n\n"] {
            assert!(parse_digest(odd, "digest").is_err());
        }
    }

    /// Review of #573: a one-line file is refused, not a panic.
    #[test]
    fn a_one_line_digest_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("ledger-digest-x.jsonl"), "{}\n").unwrap();
        assert!(read_digests(dir.path()).is_err());
    }

    /// Review of #573: a committed row that names no object is a finding,
    /// as is one the store does not hold or holds at another size.
    #[tokio::test]
    async fn the_storage_check_finds_what_it_cannot_check() {
        let backend = vtop_upload::mock::MockBackend::new();
        let dir = tempfile::tempdir().unwrap();
        let body = dir.path().join("body");
        std::fs::write(&body, b"0123456789").unwrap();
        use vtop_upload::UploadBackend;
        let mut present = bytes("present", Committed, 0, 10);
        for uri in [
            present.object_uri.clone().unwrap(),
            present.manifest_uri.clone().unwrap(),
        ] {
            backend.put_object(&body, &uri, None).await.unwrap();
        }
        present.object_size_bytes = Some(10);
        let mut no_uris = bytes("no-uris", Committed, 10, 20);
        no_uris.object_uri = None;
        no_uris.manifest_uri = None;
        let missing = bytes("missing", Committed, 20, 30);
        let mut wrong_size = present.clone();
        wrong_size.batch_id = "wrong-size".into();
        wrong_size.object_size_bytes = Some(11);

        let found = probe(&backend, &[present, no_uris, missing, wrong_size]).await;
        let findings: Vec<_> = found.unnamed.into_iter().chain(found.probed).collect();
        let of = |id: &str| findings.iter().filter(|f| f.batch_id == id).count();
        assert_eq!(of("present"), 0, "{findings:?}");
        assert_eq!(of("no-uris"), 2, "{findings:?}");
        assert_eq!(of("missing"), 2, "{findings:?}");
        assert_eq!(of("wrong-size"), 1, "{findings:?}");
    }

    #[test]
    fn ranges_that_tile_pass() {
        let units = audit([
            bytes("a", Committed, 0, 10),
            bytes("b", Committed, 10, 25),
            bytes("c", Committed, 25, 40),
        ]);
        assert_eq!(units.len(), 1);
        let unit = &units[0];
        assert!(!unit.has_findings(), "{unit:?}");
        assert_eq!((unit.audited_from, unit.committed_through), (0, 40));
        assert_eq!(unit.duplicated, 0);
    }

    /// #552's shape: a range failed and a later one committed past it.
    #[test]
    fn a_failed_range_under_a_later_commit_is_a_hole_that_names_it() {
        let units = audit([
            bytes("a", Committed, 0, 10),
            bytes("lost", Failed, 10, 20),
            bytes("c", Committed, 20, 30),
        ]);
        let unit = &units[0];
        assert!(unit.has_findings());
        assert_eq!(
            unit.failed_holes,
            vec![Hole {
                start: 10,
                end: 20,
                failed_batches: vec!["lost".into()],
                reason: None,
            }]
        );
    }

    /// A committed range of topic `t` read under topic id `id`, `minute`
    /// minutes into the ledger.
    fn of_topic(id: Option<&str>, minute: u32, start: i64, end: i64) -> BatchRecord {
        let marker = |end_offset: i64| ProgressMarker::Kafka {
            topic: "t".into(),
            partition: 0,
            start_offset: start,
            end_offset,
            consumer_group: "g".into(),
            topic_id: id.map(str::to_owned),
        };
        let name = format!("{}-{minute}", id.unwrap_or("none"));
        BatchRecord {
            created_at: format!("2030-01-01T00:{minute:02}:00Z"),
            ..row(&name, Committed, marker(start), marker(end))
        }
    }

    fn printed(units: &[UnitReport]) -> String {
        AuditReport {
            units: units.to_vec(),
            ledger_rows: 1,
            digest_rows: 0,
            digest_files: 0,
            storage: None,
            storage_incomplete: None,
            orphans: OrphanReport::default(),
            allow_undecided: false,
        }
        .lines()
        .join("\n")
    }

    /// A topic deleted and recreated while an older release ran: the old
    /// topic's ranges covered the offsets the new one was never read at, and
    /// the partition passed as one tiled range.
    #[test]
    fn a_recreated_topic_read_on_at_the_old_position_is_a_finding() {
        let units = audit([
            of_topic(Some("old"), 1, 0, 59),
            of_topic(Some("new"), 2, 60, 79),
        ]);
        assert_eq!(units.len(), 2, "one unit per topic id: {units:?}");
        assert!(!units[0].has_findings(), "{units:?}");
        assert_eq!(
            units[1].recreated_hole,
            Some(Hole {
                start: 0,
                end: 60,
                failed_batches: vec![],
                reason: None,
            })
        );
        assert!(units[1].has_findings());
        let text = printed(&units);
        for said in ["FAIL", "topic id new", "[0, 60)", "stays after"] {
            assert!(text.contains(said), "{said} in {text}");
        }
    }

    /// Where the new topic begins says nothing if it is not where the old one
    /// ended: said, and neither passed nor failed.
    #[test]
    fn a_recreated_topic_that_begins_elsewhere_is_not_judged_there() {
        let units = audit([
            of_topic(Some("old"), 1, 0, 59),
            of_topic(Some("new"), 2, 70, 79),
        ]);
        assert!(!units[1].has_findings(), "{units:?}");
        assert_eq!(units[1].unproven.len(), 1);
        let text = printed(&units);
        assert!(
            text.contains("part") && text.contains("not judged [0, 70)"),
            "{text}"
        );
    }

    /// A range that failed waits to be read again only while its topic exists.
    /// Of a topic recreated since it is lost, whether the engine has retired it
    /// yet or not, and also where nothing else of that topic was archived.
    #[test]
    fn a_failed_range_of_a_recreated_topic_is_lost_and_not_pending() {
        let failed = |id, minute, start, end, state| BatchRecord {
            state,
            ..of_topic(Some(id), minute, start, end)
        };
        let lost = |start, end, ids: &[&str]| {
            let failed_batches = ids.iter().map(|id| id.to_string()).collect();
            vec![Hole {
                start,
                end,
                failed_batches,
                reason: None,
            }]
        };
        for state in [Failed, ReplayRequired, Superseded] {
            let at_the_end = failed("old", 2, 20, 29, state);
            let id = at_the_end.batch_id.clone();
            let units = audit([
                of_topic(Some("old"), 1, 0, 19),
                at_the_end,
                of_topic(Some("new"), 3, 0, 9),
            ]);
            assert_eq!(units[0].failed_holes, lost(20, 30, &[&id]), "{state:?}");
            assert_eq!((units[0].committed_through, units.len()), (20, 2));
            assert!(units[0].pending.is_empty() && !units[1].has_findings());

            let alone = failed("old", 1, 0, 19, state);
            let id = alone.batch_id.clone();
            let units = audit([alone, of_topic(Some("new"), 3, 0, 9)]);
            assert_eq!(units[0].failed_holes, lost(0, 20, &[&id]), "{state:?}");
            assert!(units[0].has_findings() && !units[1].has_findings());
            let text = printed(&units);
            let line = "hole [0, 20): failed and never re-archived";
            assert!(text.contains(line), "{text}");
        }
        // The topic that is read now can still read its own again.
        for state in [Failed, ReplayRequired] {
            let units = audit([
                of_topic(Some("old"), 1, 0, 19),
                of_topic(Some("new"), 2, 0, 9),
                failed("new", 3, 10, 19, state),
            ]);
            assert!(units.iter().all(|u| !u.has_findings()), "{units:?}");
            assert_eq!(units[1].pending.len(), 1);
        }
    }

    /// A batch is recorded when it is sealed, not when it is read, so one of
    /// the old topic can be recorded after the first of the new one, also in
    /// another partition. That does not make the old topic the one that can
    /// still be read: if the batch failed, it is lost.
    #[test]
    fn a_failed_batch_of_the_old_topic_sealed_late_is_lost() {
        for late in [0, 1] {
            let of_old = |minute, start, end, state| BatchRecord {
                state,
                ..on_partition(of_topic(Some("old"), minute, start, end), late)
            };
            let units = audit([
                of_topic(Some("old"), 1, 0, 19),
                of_old(2, 0, 19, Committed),
                of_topic(Some("new"), 3, 0, 9),
                of_old(4, 20, 29, Failed),
            ]);
            let lost: Vec<&UnitReport> = units.iter().filter(|u| u.has_findings()).collect();
            assert_eq!(lost.len(), 1, "the old topic's range is lost: {units:?}");
            assert!(lost[0].unit.to_string().contains("topic id old"));
            assert_eq!(
                (lost[0].failed_holes[0].start, lost[0].failed_holes[0].end),
                (20, 30)
            );
        }
    }

    /// The same with the late batch archived, while a range of the new topic
    /// waits to be read again: that one is not lost.
    #[test]
    fn a_batch_of_the_old_topic_sealed_late_does_not_turn_the_new_ones_into_losses() {
        for late in [0, 1] {
            let units = audit([
                on_partition(of_topic(Some("old"), 1, 0, 19), late),
                of_topic(Some("new"), 2, 0, 9),
                BatchRecord {
                    state: Failed,
                    ..of_topic(Some("new"), 3, 10, 19)
                },
                on_partition(of_topic(Some("old"), 4, 20, 29), late),
            ]);
            assert!(
                units.iter().all(|u| !u.has_findings()),
                "the new topic's range is read again: {units:?}"
            );
            assert_eq!(units.iter().map(|u| u.pending.len()).sum::<usize>(), 1);
        }
    }

    /// Brokers that lag can name an older topic for a while. Once they agree
    /// the engine reads the right one from its beginning again, which is what
    /// shows that it came back. A row without an id says nothing of it.
    #[test]
    fn a_topic_read_from_its_beginning_again_is_the_current_one() {
        let failed = |id, minute, start, end| BatchRecord {
            state: Failed,
            ..of_topic(id, minute, start, end)
        };
        let before = [
            of_topic(Some("right"), 1, 0, 19),
            of_topic(Some("lagging"), 2, 0, 9),
        ];
        let waiting = |units: &[UnitReport]| -> Vec<String> {
            let waiting = units.iter().filter(|u| !u.pending.is_empty());
            waiting.map(|u| u.unit.to_string()).collect()
        };
        // As it stands, the one named last is the one that is read.
        let mut rows = before.to_vec();
        rows.push(failed(Some("lagging"), 3, 10, 19));
        rows.push(failed(None, 4, 20, 29));
        let units = audit(rows.clone());
        assert!(units.iter().all(|u| !u.has_findings()), "{units:?}");
        assert!(waiting(&units)[0].contains("topic id lagging"));

        rows.push(of_topic(Some("right"), 5, 0, 9));
        rows.push(failed(Some("right"), 6, 20, 29));
        rows.push(failed(None, 7, 30, 39));
        let units = audit(rows);
        assert_eq!(waiting(&units).len(), 1, "{units:?}");
        assert!(waiting(&units)[0].contains("topic id right"));
        let lost: Vec<&UnitReport> = units.iter().filter(|u| u.has_findings()).collect();
        assert_eq!(lost.len(), 1, "{units:?}");
        assert!(lost[0].unit.to_string().contains("topic id lagging"));
    }

    /// The runbook tells whoever finds a hole to look at the topic id, so it is
    /// there also while the ledger holds only one.
    #[test]
    fn a_failed_hole_names_the_topic_id_also_when_it_is_the_only_one() {
        let rows = |id| {
            [
                of_topic(id, 1, 0, 9),
                BatchRecord {
                    state: Failed,
                    ..of_topic(id, 2, 10, 19)
                },
                of_topic(id, 3, 20, 29),
            ]
        };
        let units = audit(rows(Some("only")));
        assert_eq!(units.len(), 1);
        let text = printed(&units);
        assert!(text.contains("hole [10, 20): failed"), "{text}");
        assert!(
            text.contains("topic id only"),
            "the id is not named: {text}"
        );
        let text = printed(&audit(rows(None)));
        assert!(text.contains("hole [10, 20): failed"), "{text}");
        assert!(!text.contains("topic id"), "{text}");
        let whole = audit([of_topic(Some("only"), 1, 0, 9)]);
        assert!(!printed(&whole).contains("topic id"));
    }

    fn on_partition(mut row: BatchRecord, p: i32) -> BatchRecord {
        for marker in [&mut row.progress_start, &mut row.progress_end] {
            let ProgressMarker::Kafka { partition, .. } = marker else {
                unreachable!()
            };
            *partition = p;
        }
        row
    }

    /// The replacement is empty. Restart learned of it through partition
    /// zero, but the ledger still contains only the original topic id.
    #[test]
    fn a_retired_first_batch_is_lost_before_the_replacement_has_rows() {
        let committed = of_topic(Some("old"), 1, 0, 9);
        let retired = BatchRecord {
            state: Superseded,
            ..on_partition(of_topic(Some("old"), 2, 0, 9), 1)
        };
        let units = audit([committed.clone(), retired.clone()]);
        assert_eq!(units.len(), 2, "retired partition missing: {units:?}");
        assert!(!units[0].has_findings());
        assert_eq!(units[1].committed, 0);
        assert!(units[1].has_findings());
        assert_eq!(
            units[1].failed_holes,
            vec![Hole {
                start: 0,
                end: 10,
                failed_batches: vec![retired.batch_id.clone()],
                reason: None,
            }]
        );
        assert!(printed(&units).contains("hole [0, 10): failed and never re-archived"));
        for state in [Failed, ReplayRequired] {
            let pending = BatchRecord {
                state,
                ..on_partition(of_topic(Some("old"), 3, 10, 19), 1)
            };
            assert_eq!(audit([committed.clone(), pending.clone()]).len(), 1);
            let mixed = audit([committed.clone(), retired.clone(), pending.clone()]);
            assert_eq!(mixed[1].failed_holes, units[1].failed_holes);
            assert_eq!(mixed[1].pending.len(), 1);
            assert_eq!(mixed[1].pending[0].batch_id, pending.batch_id);
        }
    }

    /// The new topic has fewer partitions. None of its rows can share a
    /// partition with the failed range, but its id still shows that the old
    /// topic is gone. Visit the partitions in both orders, with the rows
    /// arriving out of creation order.
    #[test]
    fn a_recreated_topic_can_leave_a_failed_range_in_another_partition() {
        for (old, new) in [(1, 0), (0, 1)] {
            let committed = on_partition(of_topic(Some("old"), 1, 0, 9), old);
            let failed = BatchRecord {
                state: Failed,
                ..on_partition(of_topic(Some("old"), 2, 10, 19), old)
            };
            let current = on_partition(of_topic(Some("new"), 3, 0, 9), new);
            for prefix in [None, Some(committed)] {
                let rows = [Some(current.clone()), Some(failed.clone()), prefix];
                let units = audit(rows.into_iter().flatten());
                assert_eq!(units.len(), 2, "{units:?}");
                assert!(!units[new as usize].has_findings(), "{units:?}");
                let lost = &units[old as usize];
                assert_eq!(
                    lost.failed_holes,
                    vec![Hole {
                        start: 10,
                        end: 20,
                        failed_batches: vec![failed.batch_id.clone()],
                        reason: None,
                    }],
                    "{units:?}"
                );
                assert!(lost.pending.is_empty());
                assert!(lost.unit.to_string().contains("topic id old"));
            }
            // A different group uses its own ledger history.
            let mut other = current;
            for marker in [&mut other.progress_start, &mut other.progress_end] {
                if let ProgressMarker::Kafka { consumer_group, .. } = marker {
                    *consumer_group = "other".into();
                }
            }
            let units = audit([failed, other]);
            assert_eq!(units.len(), 1, "{units:?}");
            assert!(!units[0].has_findings());
        }
    }

    /// Read from its beginning, a recreated topic passes, and what is missing
    /// in one of the two is not covered by the other.
    #[test]
    fn each_topic_id_is_audited_by_itself() {
        let units = audit([
            of_topic(Some("old"), 1, 0, 59),
            of_topic(Some("new"), 2, 0, 9),
            of_topic(Some("new"), 3, 30, 79),
        ]);
        assert!(units.iter().all(|u| !u.has_findings()), "{units:?}");
        assert_eq!(units[0].unexplained_holes, vec![]);
        assert_eq!(units[1].unexplained_holes.len(), 1);
        assert_eq!(units[1].unproven, vec![]);
        assert_eq!(units[1].duplicated, 0, "{units:?}");
    }

    /// Rows without an id, from an older release or while the broker gave
    /// none, belong to the topic read at that time. With one id in the ledger
    /// the partition is one unit without an id, as before.
    #[test]
    fn rows_without_a_topic_id_belong_to_the_topic_read_then() {
        let units = audit([
            of_topic(None, 1, 0, 9),
            of_topic(Some("one"), 2, 10, 19),
            of_topic(None, 3, 20, 29),
        ]);
        assert_eq!(units.len(), 1, "{units:?}");
        assert_eq!(units[0].unexplained_holes, vec![]);
        let json = serde_json::to_string(&units[0]).unwrap();
        assert!(!json.contains("topic_id"), "{json}");
        assert!(!json.contains("recreated_hole"), "{json}");

        let units = audit([
            of_topic(None, 1, 0, 9),
            of_topic(Some("old"), 2, 10, 19),
            of_topic(Some("new"), 3, 0, 9),
            of_topic(None, 4, 10, 19),
        ]);
        assert_eq!(units.len(), 2, "{units:?}");
        for unit in &units {
            assert_eq!(unit.committed_through, 20, "{units:?}");
            assert_eq!(unit.duplicated, 0, "{units:?}");
        }
    }

    /// #567: SUPERSEDED says the source committed past a range, not that a
    /// commit covers its bytes. A ledger from before #552 holds exactly the
    /// difference - a failed range under a later commit - and retiring that
    /// row must not hide the hole: it is named as the failed row was. Covered,
    /// it passes; above every commit, nothing reads it again, so it is a
    /// hole, never pending.
    #[test]
    fn a_superseded_row_is_judged_as_a_failed_one_and_never_excused() {
        let under = audit([
            bytes("a", Committed, 0, 10),
            bytes("retired", Superseded, 10, 20),
            bytes("c", Committed, 20, 30),
        ]);
        assert_eq!(
            under[0].failed_holes,
            vec![Hole {
                start: 10,
                end: 20,
                failed_batches: vec!["retired".into()],
                reason: None,
            }],
            "{under:?}"
        );
        assert!(under[0].unexplained_holes.is_empty(), "{under:?}");

        let covered = audit([
            bytes("retired", Superseded, 0, 10),
            bytes("retry", Committed, 0, 20),
        ]);
        assert!(!covered[0].has_findings(), "{covered:?}");

        let above = audit([
            bytes("a", Committed, 0, 10),
            bytes("retired", Superseded, 10, 20),
        ]);
        assert!(above[0].pending.is_empty(), "{above:?}");
        assert_eq!(
            above[0].failed_holes,
            vec![Hole {
                start: 10,
                end: 20,
                failed_batches: vec!["retired".into()],
                reason: None,
            }],
            "{above:?}"
        );

        // Overlapping retired ranges above every commit are one hole naming
        // both, as overlapping failed ranges below a commit are (review).
        let overlapping = audit([
            bytes("a", Committed, 0, 10),
            bytes("r1", Superseded, 10, 20),
            bytes("r2", Superseded, 15, 30),
        ]);
        assert_eq!(
            overlapping[0].failed_holes,
            vec![Hole {
                start: 10,
                end: 30,
                failed_batches: vec!["r1".into(), "r2".into()],
                reason: None,
            }],
            "{overlapping:?}"
        );
    }

    /// The same hole when the FIRST range is the one that failed: nothing was
    /// committed below it, so it lies under the first committed byte.
    #[test]
    fn a_failed_first_range_is_a_hole_too() {
        let units = audit([
            bytes("lost", ReplayRequired, 0, 10),
            bytes("b", Committed, 10, 20),
        ]);
        let unit = &units[0];
        assert_eq!(unit.audited_from, 0);
        assert_eq!(unit.failed_holes.len(), 1, "{unit:?}");
        assert_eq!(
            (unit.failed_holes[0].start, unit.failed_holes[0].end),
            (0, 10)
        );
    }

    #[test]
    fn a_failed_range_archived_again_is_covered() {
        let units = audit([
            bytes("a", Committed, 0, 10),
            bytes("first-try", Failed, 10, 20),
            bytes("retry", Committed, 10, 20),
            bytes("c", Committed, 20, 30),
        ]);
        assert!(!units[0].has_findings(), "{:?}", units[0]);
    }

    /// Bytes are contiguous, so a stretch nothing archived is lost data (a
    /// rotation that resumed at the old offset leaves exactly this). Kafka
    /// offsets are not: compaction and transaction markers leave gaps with
    /// no records, so the same shape is reported but not failed.
    #[test]
    fn an_unexplained_gap_fails_a_file_but_not_a_kafka_partition() {
        let file_units = audit([bytes("a", Committed, 0, 10), bytes("b", Committed, 15, 20)]);
        assert!(file_units[0].has_findings());
        assert_eq!(file_units[0].unexplained_holes.len(), 1);

        let kafka_units = audit([
            row("a", Committed, kafka(0, 9), kafka(0, 9)),
            row("b", Committed, kafka(11, 20), kafka(11, 20)),
        ]);
        assert_eq!(kafka_units[0].unexplained_holes.len(), 1);
        assert!(!kafka_units[0].has_findings());
    }

    /// A Kafka `end_offset` is the last offset READ: 0..=9 and 10..=19 tile.
    #[test]
    fn kafka_ranges_end_one_past_the_last_offset_read() {
        let units = audit([
            row("a", Committed, kafka(0, 9), kafka(0, 9)),
            row("b", Committed, kafka(10, 19), kafka(10, 19)),
        ]);
        let unit = &units[0];
        assert!(unit.unexplained_holes.is_empty(), "{unit:?}");
        assert_eq!(unit.committed_through, 20);
    }

    /// A Kafka row written once the broker gives topic ids carries one in its
    /// marker. The audit must count it like a row without: a marker pattern
    /// that named `topic_id: None` dropped every such row, so an audit of
    /// them reported no unit at all and passed over a failed range.
    #[test]
    fn kafka_rows_with_a_known_topic_id_are_audited() {
        let with_id = |start: i64, end: i64| match kafka(start, end) {
            ProgressMarker::Kafka {
                topic,
                partition,
                start_offset,
                end_offset,
                consumer_group,
                ..
            } => ProgressMarker::Kafka {
                topic,
                partition,
                start_offset,
                end_offset,
                consumer_group,
                topic_id: Some("Zk3pXK7bTfyqY0v9mQw1ZA".into()),
            },
            other => other,
        };
        let units = audit([
            row("a", Committed, with_id(0, 9), with_id(0, 9)),
            row("f", Failed, with_id(10, 19), with_id(10, 19)),
            row("c", Committed, with_id(20, 29), with_id(20, 29)),
        ]);
        assert_eq!(units.len(), 1, "the rows were dropped: {units:?}");
        assert_eq!(units[0].committed_through, 30);
        assert!(
            units[0].has_findings() && !units[0].failed_holes.is_empty(),
            "the failed range 10 to 19 below a committed one must be a finding: {:?}",
            units[0]
        );
    }

    /// A window of several reads starts at its FIRST read.
    #[test]
    fn a_window_runs_from_its_first_read_to_its_last() {
        let units = audit([
            bytes("a", Committed, 0, 10),
            row(
                "b",
                Committed,
                file("/a.log", 7, 10, 10),
                file("/a.log", 7, 30, 40),
            ),
        ]);
        assert!(!units[0].has_findings(), "{:?}", units[0]);
    }

    #[test]
    fn overlapping_commits_are_counted_as_duplicates() {
        let units = audit([
            bytes("a", Committed, 0, 20),
            bytes("b", Committed, 10, 30),
            bytes("c", Committed, 10, 30),
        ]);
        assert_eq!(units[0].duplicated, 10 + 20);
        assert!(!units[0].has_findings());
    }

    /// Above the last committed point the source reads again: not a hole.
    /// Inside a gap, a VERIFIED range held back from committing is work in
    /// progress.
    #[test]
    fn pending_work_is_not_a_hole() {
        let units = audit([
            bytes("a", Committed, 0, 10),
            bytes("held", Verified, 10, 20),
            bytes("c", Committed, 20, 30),
            bytes("next", Failed, 30, 40),
        ]);
        let unit = &units[0];
        assert!(!unit.has_findings(), "{unit:?}");
        let pending: Vec<&str> = unit.pending.iter().map(|p| p.batch_id.as_str()).collect();
        assert_eq!(pending, ["held", "next"]);
    }

    /// Two files that lived at one path are two units: the new one starting
    /// at byte 0 is not an overlap with the old one, and neither is judged
    /// against the other.
    #[test]
    fn each_inode_is_its_own_unit() {
        let units = audit([
            row(
                "old",
                Committed,
                file("/a.log", 1, 0, 0),
                file("/a.log", 1, 0, 900),
            ),
            row(
                "new",
                Committed,
                file("/a.log", 2, 0, 0),
                file("/a.log", 2, 0, 60),
            ),
        ]);
        assert_eq!(units.len(), 2);
        assert!(units.iter().all(|u| u.duplicated == 0 && !u.has_findings()));
    }

    #[test]
    fn a_row_seen_twice_counts_once() {
        let units = audit([bytes("a", Committed, 0, 10), bytes("a", Committed, 0, 10)]);
        assert_eq!(units[0].committed, 1);
        assert_eq!(units[0].duplicated, 0);
    }

    #[test]
    fn a_digest_round_trips_and_refuses_a_damaged_file() {
        let dir = tempfile::tempdir().unwrap();
        let rows = vec![bytes("a", Committed, 0, 10), bytes("b", Committed, 10, 20)];
        let path = write_digest(dir.path(), "2026-01-01T00:00:00+00:00", &rows).unwrap();
        let (read, files) = read_digests(dir.path()).unwrap();
        assert_eq!(files, 1);
        let ids: Vec<&str> = read.iter().map(|r| r.batch_id.as_str()).collect();
        assert_eq!(ids, ["a", "b"]);
        assert!(
            std::fs::read_dir(dir.path()).unwrap().all(|e| !e
                .unwrap()
                .file_name()
                .to_string_lossy()
                .ends_with(".tmp")),
            "the temporary file was left behind"
        );

        // An edited row: the hash catches it.
        let text = std::fs::read_to_string(&path).unwrap();
        std::fs::write(&path, text.replace("\"end_byte\":20", "\"end_byte\":21")).unwrap();
        let error = read_digests(dir.path()).unwrap_err().to_string();
        assert!(error.contains("does not match"), "{error}");

        // A truncated file: no trailer.
        let cut: String = text.lines().take(2).map(|l| format!("{l}\n")).collect();
        std::fs::write(&path, cut).unwrap();
        assert!(read_digests(dir.path()).is_err());

        // A newer format is refused by name, not misread.
        std::fs::write(
            &path,
            text.replace("\"vtop_ledger_digest\":1", "\"vtop_ledger_digest\":2"),
        )
        .unwrap();
        let error = read_digests(dir.path()).unwrap_err().to_string();
        assert!(error.contains("version 2 is not supported"), "{error}");
        assert!(error.contains("newer than this build reads"), "{error}");

        // No directory: nothing pruned yet, not an error.
        assert_eq!(read_digests(&dir.path().join("absent")).unwrap().1, 0);
    }

    /// #743: the version is read before anything else, so a later version is
    /// called newer whatever it changed: other header fields, no trailer, a
    /// row with a state this build does not know. A damaged header is not.
    #[test]
    fn a_newer_digest_is_newer_whatever_else_it_changed() {
        for text in [
            "{\"vtop_ledger_digest\":2,\"written\":7}\n",
            "{\"rows\":\"many\",\"vtop_ledger_digest\":2}\n{\"state\":\"archived\"}\n{\"blake3\":\"x\"}\n",
            "{\"vtop_ledger_digest\":4294967296}\n{}\n",
        ] {
            let error = parse_digest(text, "d").unwrap_err().to_string();
            assert!(error.contains("newer than this build reads"), "{error}");
        }
        for text in [
            "",
            "{\"vtop_ledger_digest\":0}\n{}\n",
            "{\"vtop_ledger_digest\":1}\n{}\n",
            "{\"vtop_ledger_digest\":\"2\"}\n{}\n",
            "{\"rows\":0}\n{}\n",
            "{\"vtop_ledger_digest\":2\n",
        ] {
            let error = parse_digest(text, "d").unwrap_err().to_string();
            assert!(!error.contains("newer"), "{text:?}: {error}");
        }
    }

    /// The point of the digest: pruning deletes the archived range that covers
    /// a failure, and an audit of the ledger alone would then report the
    /// failure as a hole. With the digest it accounts for it. The failed row is
    /// the younger one: an older one keeps the rows that archived its range.
    #[tokio::test]
    async fn an_audit_after_a_prune_needs_the_digest_and_passes_with_it() {
        let dir = tempfile::tempdir().unwrap();
        let store = vtop_state::SqliteStateStore::connect("sqlite::memory:")
            .await
            .unwrap();
        let walk = [
            BatchState::Sealed,
            BatchState::Compressed,
            BatchState::Checksummed,
            BatchState::ObjectUploaded,
            BatchState::ManifestUploaded,
            BatchState::Verified,
            BatchState::SourceCommitted,
        ];
        let save = |record: BatchRecord, commit: bool| {
            let store = &store;
            async move {
                let id = record.batch_id.clone();
                let mut record = record;
                record.state = BatchState::Batching;
                store.save_batch_state(&record).await.unwrap();
                let patch = vtop_state::BatchPatch::default();
                if commit {
                    for st in walk {
                        store.update_batch_state(&id, st, &patch).await.unwrap();
                    }
                } else {
                    store.mark_failed(&id, "upload failed").await.unwrap();
                }
            }
        };
        save(bytes("a", Committed, 0, 10), true).await;
        save(bytes("retry", Committed, 10, 20), true).await;
        save(bytes("once-more", Failed, 10, 20), false).await;
        save(bytes("c", Committed, 20, 30), true).await;

        let future = (chrono::Utc::now() + chrono::Duration::days(1)).to_rfc3339();
        let digests = dir.path().join("digests");
        let (deleted, digest) = prune_with_digest(&store, &future, 100, &digests)
            .await
            .unwrap();
        assert_eq!(deleted, 2, "a and retry go; c is the path's newest");
        assert!(digest.is_some());

        let ledger = store.list_batches().await.unwrap();
        let alone = audit(ledger.clone());
        assert!(
            alone[0].has_findings(),
            "without the digest the archived range is gone and the failure reads as a hole: {:?}",
            alone[0]
        );
        let (digested, _) = read_digests(&digests).unwrap();
        let both = audit(ledger.into_iter().chain(digested));
        assert!(!both[0].has_findings(), "{:?}", both[0]);
        assert_eq!((both[0].audited_from, both[0].committed_through), (0, 30));

        // Nothing left to prune: no rows, no digest file.
        assert_eq!(
            prune_with_digest(&store, &future, 100, &digests)
                .await
                .unwrap(),
            (0, None)
        );
    }

    /// Review of #972: a prune pass with no candidate still gives back the
    /// pages earlier prunes left on the ledger's freelist (deleted directly
    /// here, standing in for a backlog larger than one reclaim step). It
    /// returned before reaching the store, so the file kept them for good.
    #[tokio::test]
    async fn a_pass_with_nothing_to_prune_still_shrinks_the_ledger_file() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("ledger.db");
        let store = vtop_state::SqliteStateStore::connect(&format!("sqlite://{}", db.display()))
            .await
            .unwrap();
        let message = "x".repeat(2000);
        for i in 0..300u64 {
            let mut record = bytes(&format!("r{i:04}"), Failed, i * 10, i * 10 + 10);
            record.state = BatchState::Batching;
            store.save_batch_state(&record).await.unwrap();
            store.mark_failed(&record.batch_id, &message).await.unwrap();
        }
        store.execute_raw("DELETE FROM batches").await.unwrap();
        store
            .execute_raw("PRAGMA wal_checkpoint(TRUNCATE)")
            .await
            .unwrap();
        let before = std::fs::metadata(&db).unwrap().len();
        assert!(
            before > 512 << 10,
            "300 rows made a file of only {before} bytes: too small to show pages coming back"
        );

        let future = (chrono::Utc::now() + chrono::Duration::days(1)).to_rfc3339();
        let digests = dir.path().join("digests");
        assert_eq!(
            prune_with_digest(&store, &future, 100, &digests)
                .await
                .unwrap(),
            (0, None)
        );
        store
            .execute_raw("PRAGMA wal_checkpoint(TRUNCATE)")
            .await
            .unwrap();
        let after = std::fs::metadata(&db).unwrap().len();
        assert!(
            after * 2 < before,
            "a pass with nothing to prune left the ledger file at {after} bytes, from {before}: \
             the pages on its freelist were not given back"
        );
    }

    #[test]
    fn the_metrics_file_counts_by_source_type_and_says_whether_it_passed() {
        let report = AuditReport {
            ledger_rows: 3,
            digest_rows: 0,
            digest_files: 0,
            units: audit([
                bytes("a", Committed, 0, 10),
                bytes("lost", Failed, 10, 20),
                bytes("c", Committed, 20, 30),
            ]),
            storage: None,
            storage_incomplete: None,
            orphans: OrphanReport::default(),
            allow_undecided: false,
        };
        let text = report.prometheus_text(1_700_000_000);
        for line in [
            "vtop_coverage_audit_failed_holes{source_type=\"file\"} 1",
            "vtop_coverage_audit_unexplained_gaps{source_type=\"file\"} 0",
            "vtop_coverage_audit_units{source_type=\"file\"} 1",
            "vtop_coverage_audit_storage_findings -1",
            "vtop_coverage_audit_passed 0",
            "vtop_coverage_audit_last_run_timestamp_seconds 1700000000",
        ] {
            assert!(
                text.lines().any(|l| l == line),
                "missing {line:?} in:\n{text}"
            );
        }
        assert!(!text.contains("/a.log"), "a path became a label: {text}");
        assert!(report.lines().last().unwrap().contains("FAILED"));
    }

    // ---- unreferenced objects (#774) ----------------------------------------

    /// A handed-back or live row that names `uri` instead of its own key.
    fn names(mut record: BatchRecord, uri: &str, size: Option<i64>) -> BatchRecord {
        record.object_uri = Some(uri.into());
        record.object_size_bytes = size;
        record
    }

    fn uris(report: &OrphanReport) -> Vec<&str> {
        report
            .sources
            .iter()
            .flat_map(|s| s.objects.iter().map(|o| o.uri.as_str()))
            .collect()
    }

    #[test]
    fn an_object_only_a_failed_attempt_named_is_reported() {
        let report = orphans(
            &[
                bytes("a", Committed, 0, 10),
                names(bytes("b", Failed, 10, 20), "s3://b/b-attempt", Some(42)),
                bytes("b2", Committed, 10, 20),
            ],
            &OrphanOptions::default(),
        );
        assert_eq!(uris(&report), ["s3://b/b-attempt"]);
        assert_eq!((report.count, report.size_bytes), (1, 42));
        let object = &report.sources[0].objects[0];
        assert_eq!(object.kind, OrphanKind::Failed);
        assert_eq!(object.batch_ids, ["b"]);
        assert_eq!(report.next_after, None);
    }

    #[test]
    fn a_committed_object_is_never_reported() {
        // The replay reused the failed attempt's object: the committed row
        // names the same key.
        let shared = "s3://b/shared";
        let reused = [
            names(bytes("x", Failed, 0, 10), shared, Some(7)),
            names(bytes("y", Committed, 0, 10), shared, Some(7)),
        ];
        assert_eq!(orphans(&reused, &OrphanOptions::default()).count, 0);
        // Every state that names an object keeps it from the report: a
        // batch on its way to a commit is not an orphan.
        for state in [
            BatchState::ObjectUploaded,
            BatchState::ManifestUploaded,
            Verified,
            Committed,
        ] {
            let rows = [
                names(bytes("x", Failed, 0, 10), shared, Some(7)),
                names(bytes("y", state, 0, 10), shared, Some(7)),
            ];
            assert_eq!(
                orphans(&rows, &OrphanOptions::default()).count,
                0,
                "{state:?} names the object"
            );
        }
        // A committed row's own object is not a candidate at all.
        assert_eq!(
            orphans(&[bytes("c", Committed, 0, 10)], &OrphanOptions::default()).count,
            0
        );
    }

    #[test]
    fn each_kind_of_handed_back_row_is_classified() {
        let report = orphans(
            &[
                bytes("f", Failed, 0, 10),
                bytes("r", ReplayRequired, 10, 20),
                bytes("s", Superseded, 20, 30),
                // Rows with no object recorded left nothing behind.
                {
                    let mut none = bytes("n", Failed, 30, 40);
                    none.object_uri = None;
                    none
                },
                // Rows that have not been handed back are not candidates.
                bytes("w", BatchState::Sealed, 40, 50),
            ],
            &OrphanOptions::default(),
        );
        let kinds: Vec<(&str, OrphanKind)> = report.sources[0]
            .objects
            .iter()
            .map(|o| (o.batch_ids[0].as_str(), o.kind))
            .collect();
        assert_eq!(
            kinds,
            [
                ("f", OrphanKind::Failed),
                ("r", OrphanKind::ReplayRequired),
                ("s", OrphanKind::Superseded)
            ]
        );
        let source = &report.sources[0];
        assert_eq!(source.count, 3);
        assert_eq!(
            source
                .by_kind
                .iter()
                .map(|(k, c)| (*k, *c))
                .collect::<Vec<_>>(),
            [("failed", 1), ("replay_required", 1), ("superseded", 1)]
        );
    }

    #[test]
    fn one_key_two_attempts_recorded_is_one_object_with_both_batches() {
        let report = orphans(
            &[
                names(bytes("b", Superseded, 0, 10), "s3://b/k", Some(5)),
                names(bytes("a", Failed, 0, 10), "s3://b/k", None),
            ],
            &OrphanOptions::default(),
        );
        assert_eq!(report.count, 1);
        let object = &report.sources[0].objects[0];
        assert_eq!(object.kind, OrphanKind::Failed, "the first kind wins");
        assert_eq!(object.batch_ids, ["a", "b"]);
        assert_eq!(object.size_bytes, Some(5), "a recorded size is not lost");
        assert_eq!(report.size_bytes, 5);
    }

    #[test]
    fn sources_are_counted_apart_and_a_page_never_changes_the_counts() {
        let mut other = names(bytes("k", Failed, 0, 10), "s3://b/k", Some(3));
        other.source_name = "other".into();
        let mut rows = vec![other];
        for i in 0..5 {
            rows.push(names(
                bytes(&format!("f{i}"), Failed, 0, 10),
                &format!("s3://b/f{i}"),
                Some(10),
            ));
        }
        let all = orphans(&rows, &OrphanOptions::default());
        assert_eq!((all.count, all.size_bytes, all.listed), (6, 53, 6));
        assert_eq!(all.sources.len(), 2);
        assert_eq!(all.next_after, None);

        // Walk the keys two at a time: each page is bounded, the counts stay
        // exact, and the pages tile the whole set once.
        let mut seen = Vec::new();
        let mut after = None;
        let mut pages = 0;
        loop {
            let page = orphans(&rows, &OrphanOptions { limit: 2, after });
            assert!(page.listed <= 2);
            assert_eq!((page.count, page.size_bytes), (6, 53));
            seen.extend(uris(&page).into_iter().map(str::to_owned));
            pages += 1;
            after = page.next_after;
            if after.is_none() {
                break;
            }
        }
        assert_eq!(pages, 3);
        let mut want: Vec<String> = all
            .sources
            .iter()
            .flat_map(|s| s.objects.iter().map(|o| o.uri.clone()))
            .collect();
        want.sort();
        seen.sort();
        assert_eq!(seen, want);

        let none = orphans(
            &rows,
            &OrphanOptions {
                limit: 0,
                after: None,
            },
        );
        assert_eq!((none.count, none.listed), (6, 0));
        assert_eq!(none.next_after, None, "no keys listed means no cursor");
    }

    #[test]
    fn the_report_is_informational_and_says_so() {
        let orphaned = orphans(
            &[names(bytes("b", Failed, 0, 10), "s3://b/k", Some(5))],
            &OrphanOptions::default(),
        );
        let report = AuditReport {
            ledger_rows: 1,
            digest_rows: 0,
            digest_files: 0,
            units: Vec::new(),
            storage: None,
            storage_incomplete: None,
            orphans: orphaned,
            allow_undecided: false,
        };
        assert!(report.passed(), "an orphan is not lost data");
        let lines = report.lines().join("\n");
        for part in [
            "unreferenced objects: 1 object(s), 5 recorded byte(s)",
            "storage cost, never loss",
            "Nothing was deleted",
            "power loss",
            "failed s3://b/k (b), 5 byte(s)",
        ] {
            assert!(lines.contains(part), "missing {part:?} in:\n{lines}");
        }
        assert!(lines.ends_with("coverage audit PASSED"));
    }

    #[test]
    fn the_metrics_file_counts_unreferenced_objects_by_source_type() {
        let rows = [
            bytes("a", Committed, 0, 10),
            names(bytes("b", Failed, 10, 20), "s3://b/o1", Some(40)),
            names(bytes("c", Superseded, 10, 20), "s3://b/o2", Some(2)),
        ];
        // The page limit does not change the gauge.
        let report = AuditReport {
            ledger_rows: 3,
            digest_rows: 0,
            digest_files: 0,
            units: audit(rows.clone()),
            storage: None,
            storage_incomplete: None,
            orphans: orphans(
                &rows,
                &OrphanOptions {
                    limit: 0,
                    after: None,
                },
            ),
            allow_undecided: false,
        };
        let text = report.prometheus_text(1);
        for line in [
            "vtop_coverage_audit_unreferenced_objects{source_type=\"file\"} 2",
            "vtop_coverage_audit_unreferenced_object_bytes{source_type=\"file\"} 42",
        ] {
            assert!(
                text.lines().any(|l| l == line),
                "missing {line:?} in:\n{text}"
            );
        }
        assert!(!text.contains("s3://"), "a key became a label: {text}");
        // A source type with nothing but orphans still gets its series.
        let kafka_only = orphans(
            &[{
                let mut r = row("k", Failed, kafka(0, 5), kafka(0, 5));
                r.object_size_bytes = Some(9);
                r
            }],
            &OrphanOptions::default(),
        );
        let text = AuditReport {
            ledger_rows: 1,
            digest_rows: 0,
            digest_files: 0,
            units: Vec::new(),
            storage: None,
            storage_incomplete: None,
            orphans: kafka_only,
            allow_undecided: false,
        }
        .prometheus_text(1);
        assert!(
            text.lines()
                .any(|l| l == "vtop_coverage_audit_unreferenced_objects{source_type=\"kafka\"} 1"),
            "{text}"
        );
    }

    // ---- content identity (#578) --------------------------------------------

    /// A one-read window over `[start, end)` of `/c.log` (a file) or
    /// `/c.spool` (a spool) at inode 7, that saw the file at `size` bytes
    /// starting with `head` - `None` for a marker from before #578.
    #[allow(clippy::too_many_arguments)]
    fn content_read(
        id: &str,
        state: BatchState,
        spool: bool,
        start: u64,
        end: u64,
        size: Option<u64>,
        head: Option<&[u8]>,
    ) -> BatchRecord {
        let content = head.and_then(vtop_core::types::ContentFingerprint::of);
        let marker = |end_byte: u64| {
            if spool {
                ProgressMarker::SyslogSpool {
                    spool_id: "c.spool".into(),
                    path: "/c.spool".into(),
                    inode: Some(7),
                    start_byte: start,
                    end_byte,
                    received_time_start: None,
                    received_time_end: None,
                    file_size: size,
                    content_fingerprint: content.clone(),
                    born: None,
                }
            } else {
                ProgressMarker::File {
                    path: "/c.log".into(),
                    inode: Some(7),
                    start_byte: start,
                    end_byte,
                    file_size: size.unwrap_or(0),
                    mtime: String::new(),
                    content_fingerprint: content.clone(),
                    tail_fingerprint: None,
                    ctime: None,
                    prefix_digest: None,
                    born: None,
                }
            }
        };
        row(id, state, marker(start), marker(end))
    }

    /// Two files' worth of first bytes, each over a page, so their
    /// fingerprints cover the same length and compare.
    fn page(tag: u8) -> Vec<u8> {
        vec![tag; 5_000]
    }

    /// #578, the issue's example: the old file's `[0,100)` committed, then a
    /// replacement at the SAME inode, already larger than 100 bytes when
    /// first read, read from 50 (as a release before #578 resumed it).
    /// Path, inode and size all agree, so the old commit covered the
    /// replacement's `[0,50)`. Its first bytes differ: a new generation,
    /// whose unread start is unproven rather than covered.
    #[test]
    fn a_same_inode_replacement_that_is_never_smaller_is_a_new_generation() {
        for spool in [false, true] {
            let units = audit([
                content_read(
                    "old",
                    Committed,
                    spool,
                    0,
                    100,
                    Some(8_192),
                    Some(&page(b'o')),
                ),
                content_read(
                    "new",
                    Committed,
                    spool,
                    50,
                    150,
                    Some(8_192),
                    Some(&page(b'n')),
                ),
            ]);
            assert_eq!(
                units.len(),
                2,
                "spool={spool}: the replacement must be its own unit, not merged with \
                 the file it replaced: {units:#?}"
            );
            let new = units
                .iter()
                .find(|u| u.unit.generation() == 1)
                .expect("the replacement is generation 1");
            assert_eq!((new.audited_from, new.committed_through), (50, 150));
            assert_eq!(
                new.unproven
                    .iter()
                    .map(|h| (h.start, h.end))
                    .collect::<Vec<_>>(),
                [(0, 50)],
                "spool={spool}: the replacement's [0,50) was never read and must not \
                 look covered by the old file's [0,100)"
            );
            let old = units.iter().find(|u| u.unit.generation() == 0).unwrap();
            assert_eq!((old.audited_from, old.committed_through), (0, 100));
        }
    }

    /// #578: a spool marker now records its size, so a spool truncated and
    /// read again from a lower position splits exactly as a file does (spool
    /// rows were judged per inode only before).
    #[test]
    fn a_spool_seen_smaller_starts_a_new_generation() {
        let units = audit([
            content_read("old", Committed, true, 0, 100, Some(100), None),
            content_read("new", Committed, true, 50, 80, Some(80), None),
        ]);
        assert_eq!(units.len(), 2, "{units:#?}");
        let new = units.iter().find(|u| u.unit.generation() == 1).unwrap();
        assert_eq!((new.unproven[0].start, new.unproven[0].end), (0, 50));
        assert!(new
            .unit
            .to_string()
            .contains("spool /c.spool (inode 7, generation 1)"));
    }

    /// A file under one page fingerprints all of itself, so each read of a
    /// growing small file takes a different, longer fingerprint. Those cannot
    /// be compared with each other and must not split the file; one that
    /// repeats an earlier length with other bytes still does.
    #[test]
    fn a_small_file_that_grows_stays_one_generation() {
        let text: Vec<u8> = (0..400)
            .flat_map(|i| format!("line {i:05}\n").into_bytes())
            .collect();
        let grown = audit([
            content_read("a", Committed, false, 0, 11, Some(11), Some(&text[..11])),
            content_read("b", Committed, false, 11, 33, Some(33), Some(&text[..33])),
            content_read(
                "c",
                Committed,
                false,
                33,
                4_400,
                Some(4_400),
                Some(&text[..4_400]),
            ),
        ]);
        assert_eq!(grown.len(), 1, "{grown:#?}");
        assert!(grown[0].unproven.is_empty() && grown[0].unexplained_holes.is_empty());

        let replaced = audit([
            content_read("a", Committed, false, 0, 11, Some(11), Some(&text[..11])),
            content_read("b", Committed, false, 11, 33, Some(33), Some(&text[..33])),
            // 33 bytes again, other bytes: not the file that was read.
            content_read("c", Committed, false, 20, 40, Some(40), Some(&[b'z'; 33])),
        ]);
        assert_eq!(replaced.len(), 2, "{replaced:#?}");
    }

    /// Rows from before #578 carry no fingerprint and are judged exactly as
    /// they were: a legacy row and a fingerprinted one cannot be compared, so
    /// the pair below stays one unit (the size test has nothing to say
    /// either). Fingerprinted rows after it are still compared with each
    /// other. An empty file at a read took no fingerprint and proves nothing.
    #[test]
    fn rows_without_a_fingerprint_are_judged_as_before() {
        let mixed = audit([
            content_read("legacy", Committed, false, 0, 100, Some(8_192), None),
            content_read(
                "new",
                Committed,
                false,
                50,
                150,
                Some(8_192),
                Some(&page(b'n')),
            ),
        ]);
        assert_eq!(mixed.len(), 1, "{mixed:#?}");
        assert!(mixed[0].unproven.is_empty());

        let later = audit([
            content_read("legacy", Committed, false, 0, 100, Some(8_192), None),
            content_read(
                "a",
                Committed,
                false,
                100,
                200,
                Some(8_192),
                Some(&page(b'a')),
            ),
            content_read(
                "b",
                Committed,
                false,
                150,
                300,
                Some(8_192),
                Some(&page(b'b')),
            ),
        ]);
        assert_eq!(later.len(), 2, "{later:#?}");

        // Empty when the read opened it (no fingerprint), written to while
        // it read: the next read's fingerprint has nothing to differ from.
        let empty = audit([
            content_read("empty", Committed, false, 0, 10, Some(10), Some(b"")),
            content_read(
                "a",
                Committed,
                false,
                10,
                20,
                Some(20),
                Some(b"0123456789abcdefghij"),
            ),
        ]);
        assert_eq!(empty.len(), 1, "{empty:#?}");
    }
    /// The `ledger_rows` fuzz target's seeds (#729): a prune digest as
    /// `write_digest` writes it (rows of every state, a file, a rotated file
    /// and a Kafka source), and its rows one per seed. The progress markers
    /// older releases wrote are committed beside them by hand, copied from
    /// the constants in vtop-core's types.rs tests. Run on purpose:
    /// `cargo test -p vtop-cli --lib -- --ignored write_fuzz_seeds`.
    #[test]
    #[ignore = "writes fuzz/corpus/ledger_rows; run on purpose"]
    fn write_fuzz_seeds() {
        let out = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../fuzz/corpus/ledger_rows");
        std::fs::create_dir_all(&out).unwrap();
        let rows = vec![
            bytes("a", Committed, 0, 10),
            bytes("held", Verified, 10, 15),
            bytes("lost", Failed, 15, 20),
            sized("rotated", Committed, 8, 0, 4096, 4096),
            row("k", Superseded, kafka(0, 0), kafka(0, 99)),
            row("r", ReplayRequired, kafka(100, 100), kafka(100, 150)),
        ];
        let dir = tempfile::tempdir().unwrap();
        let path = write_digest(dir.path(), "2026-11-01T00:00:00+00:00", &rows).unwrap();
        let text = std::fs::read_to_string(&path).unwrap();
        assert_eq!(parse_digest(&text, "seed").unwrap().len(), rows.len());
        std::fs::write(out.join("digest.seed"), &text).unwrap();
        for row in &rows {
            let line = serde_json::to_string(row).unwrap();
            std::fs::write(out.join(format!("row-{}.seed", row.batch_id)), line + "\n").unwrap();
        }
    }
}
