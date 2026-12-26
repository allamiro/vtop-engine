//! Ranges of files and spools that failed and are still to be archived,
//! though no hand-back brings them: the file could not be opened when the
//! batch failed, or the source has committed past the range since.
//!
//! WHY. A hand-back moves the read position of the source back, and only so
//! far as what is committed. A range whose file could not be opened at that
//! moment was given up, the ranges above it were committed, and the next
//! start took the position above it for proof that it was archived.
//!
//! WHAT IS DONE. Such a range is owed. It is asked about again, by the engine
//! that runs and by every start ([`Engine::settle_owed`]):
//!
//! - What of it is archived is read from the ledger, never from a position: a
//!   committed row counts when it was written after the range failed and when
//!   the open file still proves what the row recorded ([`Engine::judge`]).
//! - What is missing below the newest committed range is read through the
//!   proven descriptor and archived as batches of its own. The adapter's
//!   position does not move, and the ledger's does not either: the row carries
//!   the marker its file resumes from ([`BatchRecord::resume`]). A range of many
//!   batches takes several passes, and its file is kept open between them; one
//!   of a spool is archived in one pass ([`OwedRanges::part_archived`]).
//! - What is missing above it is handed back in the ordinary way. A hand-back
//!   is no re-read: the range is remembered until a commit covers it, and when
//!   the read fails it is owed again, for as long as it was before, after a
//!   pause in which the other files are read ([`OwedRanges::handed_back`]).
//!
//! Kafka has no part in this. A partition is handed back by setting a number,
//! which the broker is not asked about ([`SourceAdapter::reach_range`]).

use super::*;
use crate::failed_ranges::without;
use crate::same_bytes::{closed_without_proof, Evidence};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use vtop_adapters::lost_range::{RangeFile, Reached};

/// The first pause after a try that failed, and the longest.
const FIRST_PAUSE: Duration = Duration::from_secs(1);
const LONGEST_PAUSE: Duration = Duration::from_secs(60);

/// How long a file may refuse before its range is reported as not archived.
const REPORT_AFTER: Duration = Duration::from_secs(5 * 60);

/// How long a file that is gone from its path is waited for. A mount that is
/// away can show an empty directory.
const GONE_FOR: Duration = Duration::from_secs(60 * 60);

/// How many ranges one pass that is not forced tries.
const TRIES_PER_PASS: usize = 64;

/// How long one pass goes on with owed ranges, the batches under way of their
/// own files included. A range of a file that takes several batches is left after
/// one of them then, and the next pass that tries it goes on with the rest.
const PATIENCE: Duration = Duration::from_secs(5);

/// How long a forced pass, the first one of `process-once`, goes on without
/// getting one of them archived.
const LAST_PATIENCE: Duration = Duration::from_secs(60);

/// How many files are kept open between the parts of their ranges.
const FILES_KEPT: usize = 16;

/// Values by the range they are of: its file, its bytes and their content.
/// Every attempt to archive a range can leave a row of its own, and the range
/// is owed once.
#[derive(Debug)]
struct ByRange<T>(HashMap<String, Vec<(ProgressMarker, T)>>);

impl<T> Default for ByRange<T> {
    fn default() -> Self {
        Self(HashMap::new())
    }
}

impl<T> ByRange<T> {
    fn place(window: &RecordedWindow) -> String {
        let (from, to) = (start_position(&window.start), end_position(&window.end));
        format!("{} {from}..{to}", unit_key(&window.start))
    }

    fn get_mut(&mut self, window: &RecordedWindow) -> Option<&mut T> {
        let known = self.0.get_mut(&Self::place(window))?;
        let found = known
            .iter_mut()
            .find(|(end, _)| is_same_end(end, &window.end));
        found.map(|(_, value)| value)
    }

    fn get(&self, window: &RecordedWindow) -> Option<&T> {
        let known = self.0.get(&Self::place(window))?;
        let found = known.iter().find(|(end, _)| is_same_end(end, &window.end));
        found.map(|(_, value)| value)
    }

    fn holds(&self, window: &RecordedWindow) -> bool {
        self.get(window).is_some()
    }

    fn remove(&mut self, window: &RecordedWindow) -> Option<T> {
        let place = Self::place(window);
        let known = self.0.get_mut(&place)?;
        let at = known
            .iter()
            .position(|(end, _)| is_same_end(end, &window.end))?;
        let (_, value) = known.swap_remove(at);
        if known.is_empty() {
            self.0.remove(&place);
        }
        Some(value)
    }

    fn insert(&mut self, window: &RecordedWindow, value: T) {
        self.remove(window);
        let known = self.0.entry(Self::place(window)).or_default();
        known.push((window.end.clone(), value));
    }

    fn values(&self) -> impl Iterator<Item = &T> {
        self.0.values().flatten().map(|(_, value)| value)
    }

    fn values_mut(&mut self) -> impl Iterator<Item = &mut T> {
        self.0.values_mut().flatten().map(|(_, value)| value)
    }

    fn retain(&mut self, mut keep: impl FnMut(&T) -> bool) {
        self.0.retain(|_, known| {
            known.retain(|(_, value)| keep(value));
            !known.is_empty()
        });
    }
}

/// Whether two ranges of one file that end at the same byte are of the same
/// content, as far as their ends tell.
fn is_same_end(a: &ProgressMarker, b: &ProgressMarker) -> bool {
    let tails = a.tail_fingerprint().zip(b.tail_fingerprint());
    same_content(a, b) && tails.is_none_or(|(a, b)| a == b)
}

fn add_rows(rows: &mut Vec<String>, more: Vec<String>) {
    for id in more {
        if !rows.contains(&id) {
            rows.push(id);
        }
    }
}

/// One range, [`Engine::owe`].
#[derive(Debug)]
pub(super) struct Owed {
    window: RecordedWindow,
    /// The rows of its attempts. The next start closes them all.
    rows: Vec<String>,
    /// Windows above it that a hand-back of it reads again as well.
    above: Vec<RecordedWindow>,
    since: Instant,
    next: Instant,
    pause: Duration,
    /// Counted as not handed back, with the ERROR.
    reported: bool,
    /// It was handed back, and the read of it failed.
    came_back: bool,
    /// Its rows are closed by this engine, as soon as it is archived
    /// ([`OwedRanges::close_when_archived`]).
    closes: bool,
    /// When a pass last got to it.
    tried: Option<Instant>,
    /// Its file, once a part of it is archived. By the next part it can be
    /// renamed to where nobody looks, or removed.
    file: Option<KeptFile>,
}

#[derive(Debug)]
struct KeptFile {
    file: RangeFile,
    /// One of [`FILES_KEPT`].
    _place: OwnedSemaphorePermit,
}

impl Owed {
    fn new(
        window: RecordedWindow,
        rows: Vec<String>,
        above: Vec<RecordedWindow>,
        reported: bool,
    ) -> Self {
        let now = Instant::now();
        Self {
            window,
            rows,
            above,
            since: now,
            next: now,
            pause: FIRST_PAUSE,
            reported,
            came_back: false,
            closes: false,
            tried: None,
            file: None,
        }
    }

    /// The file its last part was read from, if that one still proves the range,
    /// or else the one that is found now.
    async fn reach(&mut self, adapter: &mut dyn SourceAdapter) -> Option<Reached> {
        let mut unreadable = None;
        if let Some(KeptFile { file, .. }) = &self.file {
            match file.holds(&self.window.start, &self.window.end) {
                Ok(true) => return Some(Reached::Same(file.clone())),
                Ok(false) => {}
                Err(e) => unreadable = Some(e),
            }
        }
        let is_early = self.since.elapsed() < GONE_FOR;
        let reached = reach(adapter, &self.window, self.reported && is_early).await;
        match unreadable {
            // It can be the only way to the bytes, and the error can pass.
            Some(e) if is_early && !matches!(reached, Some(Reached::Same(_))) => {
                Some(Reached::Unopenable(e))
            }
            _ => {
                self.file = None;
                reached
            }
        }
    }
}

/// What the engine owes, and when it says so.
#[derive(Debug)]
pub(super) struct OwedRanges {
    ranges: Vec<Owed>,
    /// The rows of each of `ranges`.
    rows: ByRange<Vec<String>>,
    /// Ranges that their source took back and that no commit covers yet: those
    /// that were owed, those whose read fails, and those without a row, which
    /// nothing else names.
    handed_back: ByRange<Owed>,
    /// The places for files that are kept open ([`Owed::file`]).
    pub(super) places: Arc<Semaphore>,
    pub(super) report_after: Duration,
    pub(super) patience: Duration,
    pub(super) last_patience: Duration,
}

impl Default for OwedRanges {
    fn default() -> Self {
        Self {
            ranges: Vec::new(),
            rows: ByRange::default(),
            handed_back: ByRange::default(),
            places: Arc::new(Semaphore::new(FILES_KEPT)),
            report_after: REPORT_AFTER,
            patience: PATIENCE,
            last_patience: LAST_PATIENCE,
        }
    }
}

impl OwedRanges {
    pub(super) fn count(&self, source_type: &SourceType) -> usize {
        self.of(source_type).count()
    }

    fn of<'a>(&'a self, source_type: &'a SourceType) -> impl Iterator<Item = &'a Owed> {
        self.ranges
            .iter()
            .filter(move |owed| owed.window.start.source_type() == *source_type)
    }

    pub(super) fn holds(&self, window: &RecordedWindow) -> bool {
        self.rows.holds(window)
    }

    fn put_back(&mut self, mut owed: Owed) {
        let rows = std::mem::take(&mut owed.rows);
        self.rows.insert(&owed.window, rows);
        self.ranges.push(owed);
    }

    /// Owe `window`, whose attempts left `rows`.
    fn push(
        &mut self,
        window: RecordedWindow,
        rows: Vec<String>,
        above: Vec<RecordedWindow>,
        reported: bool,
    ) {
        if let Some(known) = self.rows.get_mut(&window) {
            add_rows(known, rows);
            return;
        }
        let mut owed = Owed::new(window, rows, above, reported);
        if let Some(earlier) = self.handed_back.remove(&owed.window) {
            add_rows(&mut owed.rows, earlier.rows);
            owed.since = earlier.since;
            owed.reported |= earlier.reported;
            owed.came_back = true;
            owed.next += earlier.pause;
            owed.pause = (earlier.pause * 2).min(LONGEST_PAUSE);
        }
        self.put_back(owed);
    }

    /// The source took `window` back. Remembered until a commit covers it.
    pub(super) fn await_reread(&mut self, window: RecordedWindow, rows: Vec<String>) {
        let owed = Owed::new(window.clone(), rows, Vec::new(), false);
        self.handed_back.insert(&window, owed);
    }

    /// `window` was read again and failed again, with a row this time.
    pub(super) fn has_a_row(&mut self, window: &RecordedWindow, id: &str) {
        if let Some(owed) = self.handed_back.get_mut(window) {
            add_rows(&mut owed.rows, vec![id.to_owned()]);
        }
    }

    /// The source reads `window`, a range with a row, from a byte within it on.
    /// This start recognised its file, and what is below that byte is archived
    /// under another name. The next start cannot know that once the file has a
    /// committed row under this one, and would archive those bytes again.
    fn close_when_archived(&mut self, window: &RecordedWindow, rows: Vec<String>) {
        if let Some(owed) = self.handed_back.get_mut(window) {
            add_rows(&mut owed.rows, rows);
            owed.closes = true;
            return;
        }
        let mut owed = Owed::new(window.clone(), rows, Vec::new(), false);
        owed.closes = true;
        self.handed_back.insert(window, owed);
    }

    /// Whether the rows of `window` are still to be closed by this engine.
    pub(super) fn closes(&self, window: &RecordedWindow) -> bool {
        let known = self.handed_back.get(window);
        known.is_some_and(|owed| owed.closes)
    }

    /// A batch that ends at `end` was committed: what of its file ends there or
    /// below was read again. Returns the ranges whose rows can be closed now.
    pub(super) fn committed(&mut self, end: &ProgressMarker) -> Vec<(RecordedWindow, Vec<String>)> {
        let through = end_position(end);
        let mut to_close = Vec::new();
        self.handed_back.retain(|owed| {
            if end_position(&owed.window.end) > through || !same_content(&owed.window.end, end) {
                return true;
            }
            if owed.closes {
                to_close.push((owed.window.clone(), owed.rows.clone()));
            }
            false
        });
        to_close
    }

    /// Let no pass that is not forced try what is owed so far.
    #[cfg(test)]
    pub(super) fn put_off(&mut self) {
        for owed in &mut self.ranges {
            owed.next += Duration::from_secs(3_600);
        }
    }

    /// Take out what is due of `source_type`, all of it when `force`d.
    fn take_due(&mut self, source_type: &SourceType, force: bool) -> Vec<Owed> {
        let now = Instant::now();
        let mut due = Vec::new();
        let mut left = Vec::new();
        for mut owed in self.ranges.drain(..) {
            let of_type = owed.window.start.source_type() == *source_type;
            let is_due = force || (owed.next <= now && due.len() < TRIES_PER_PASS);
            if of_type && is_due {
                owed.rows = self.rows.remove(&owed.window).unwrap_or_default();
                due.push(owed);
            } else {
                left.push(owed);
            }
        }
        self.ranges = left;
        // The lowest of a file first: its row carries the position on. Of the
        // files the one whose turn is longest ago: a range in many parts would
        // be first in every pass.
        let mut turns: HashMap<String, Option<Instant>> = HashMap::new();
        for owed in &due {
            let turn = turns.entry(unit_key(&owed.window.start)).or_default();
            *turn = (*turn).max(owed.tried);
        }
        due.sort_by_cached_key(|owed| {
            let start = &owed.window.start;
            (turns[&unit_key(start)], start_position(start))
        });
        due
    }

    /// A part of `owed` was read from `file` and is archived. The file is kept
    /// for the next one, if there is a place for it: without it the pass goes on
    /// to the end of the range.
    ///
    /// Not a spool. A start resumes a spool from the newest row of its path. If
    /// another one replaced it, and lines of that one were committed between two
    /// parts, the last part would be the newest row, and the next start would
    /// archive the new spool again.
    fn part_archived(&self, owed: &mut Owed, file: &RangeFile) {
        (owed.since, owed.pause) = (Instant::now(), FIRST_PAUSE);
        let is_spool = owed.window.start.source_type() == SourceType::SyslogSpool;
        if owed.file.is_none() && !is_spool {
            let place = self.places.clone().try_acquire_owned().ok();
            owed.file = place.map(|_place| KeptFile {
                file: file.clone(),
                _place,
            });
        }
    }
}

/// What is archived of a range, by the ledger and the file ([`Engine::judge`]).
#[derive(Debug, Default)]
struct Judged {
    /// Missing below the newest committed range of the file: no hand-back
    /// reads it.
    below: Vec<(i128, i128)>,
    /// Missing above it.
    above: Vec<(i128, i128)>,
    /// Where the newest committed range ends, and the marker of that point.
    through: i128,
    resume: Option<ProgressMarker>,
    /// Some of it is archived by a VERIFIED row that is not committed yet.
    by_verified: bool,
    /// Some of it is archived under the name its file had before this start.
    by_another_name: bool,
}

impl Judged {
    fn is_archived(&self) -> bool {
        self.below.is_empty() && self.above.is_empty()
    }
}

/// What a try came to.
enum Tried {
    /// Nothing is owed any more: archived, or given up.
    Done,
    /// Its source reads it again.
    HandedBack,
    /// Something else has to settle first, or the pass has no time left for the
    /// rest of it.
    Waits,
    /// Asked again after a pause.
    Failed,
}

/// When the batch of `window` was recorded, and under which id. One with no row
/// failed before it could be recorded: what was written after it was sealed is
/// after it.
fn failed_at(window: &RecordedWindow, row: Option<&BatchRecord>) -> (String, String) {
    match row {
        Some(row) => (row.created_at.clone(), row.batch_id.clone()),
        None => {
            let sealed = window.sealed_at.map(|at| at.to_rfc3339());
            (sealed.unwrap_or_default(), String::new())
        }
    }
}

/// What is known of a row whose range the ledger shows to be archived.
#[derive(Debug)]
pub(super) enum Settled {
    /// Nothing of its file is left to read because of it.
    Yes(Proof),
    /// The range is not archived, or its file may have more.
    No,
    /// The file cannot be opened now, so nobody can tell.
    Unknown(std::io::Error),
}

/// A committed row over a range that failed before it, as [`by_pages`] judges it.
struct Later<'a> {
    id: &'a str,
    of: (i128, i128),
    /// Whether the two files were made at the same time, if both rows say when.
    same_birth: Option<bool>,
    /// The first pages are of one length, and the same. False when one was
    /// shorter: nobody knows then.
    same_start: bool,
    /// The two end at the same byte, after the same page.
    same_end: bool,
}

/// The row that shows by its pages that `range` is archived: it is of the same
/// range and has the same page below the end, or `rows` with the same first page
/// hold all of the range together, and it is one that has the same page below the
/// same end. `no_end`: the rows of a spool do not record that page.
fn by_pages<'a, 'r: 'a>(
    rows: impl Iterator<Item = &'a Later<'r>>,
    range: (i128, i128),
    no_end: bool,
) -> Option<&'r str> {
    let mut missing = vec![range];
    let mut last = None;
    for row in rows {
        if row.of == range && row.same_end {
            return Some(row.id);
        }
        if row.same_start {
            missing = without(&missing, row.of);
            if row.same_end || no_end {
                last = Some(row.id);
            }
        }
    }
    last.filter(|_| missing.is_empty())
}

/// Why a row's range is taken for archived.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum Proof {
    /// Committed rows hold the bytes that the row read.
    Shown,
    /// Later committed batches have the range, this one among them, and the same
    /// first page or the same page below the end. The bytes in between are not
    /// known to be the same.
    Pages(String),
}

/// What an operator reads of the next chance, after this process, of a range
/// whose attempts left `rows`.
fn after_a_restart(rows: &[String]) -> &'static str {
    if rows.is_empty() {
        ". The state store has no row of it, so a restart does not try again: let the engine \
         run until it has archived the range, or archive it from a copy of the file"
    } else {
        ", and so does the next start"
    }
}

/// [`SourceAdapter::reach_range`]. That the file is not there, or is another
/// one, is answered from names listed now: it can have been renamed since the
/// others were ([`FileSource::list_names_once`]). `was_gone` when that is known
/// and nothing depends on it.
pub(super) async fn reach(
    adapter: &mut dyn SourceAdapter,
    window: &RecordedWindow,
    was_gone: bool,
) -> Option<Reached> {
    let reached = adapter.reach_range(&window.start, &window.end).await;
    let is_final = match &reached {
        Some(Reached::Gone) => !was_gone,
        Some(Reached::Other { .. }) => true,
        Some(Reached::Same(_) | Reached::Unopenable(_)) | None => false,
    };
    let files = adapter.as_any_mut().downcast_mut::<FileSource>();
    if !is_final || !files.is_some_and(FileSource::list_names_again) {
        return reached;
    }
    adapter.reach_range(&window.start, &window.end).await
}

fn list_names_once(adapter: &mut dyn SourceAdapter, once: bool) {
    if let Some(files) = adapter.as_any_mut().downcast_mut::<FileSource>() {
        files.list_names_once(once);
    }
}

/// Whether the rows of `source_type` are judged here.
pub(super) fn is_judged(source_type: &SourceType) -> bool {
    match source_type {
        SourceType::File | SourceType::SyslogSpool => true,
        SourceType::Kafka => false,
    }
}

impl Engine {
    /// `window` failed and `error` kept its source from taking it back. It is
    /// owed, with a word about it, if that can pass: `true`. Otherwise it is
    /// for the caller to report and count. `said` when the same range was
    /// owed just now, for another row of it.
    pub(super) async fn owe(
        &mut self,
        adapter: &mut dyn SourceAdapter,
        window: &RecordedWindow,
        above: Vec<RecordedWindow>,
        error: &dyn std::fmt::Display,
        said: bool,
    ) -> bool {
        // It was read since it was handed back, or no batch of it had failed.
        self.owed.handed_back.remove(window);
        // `None` when the file is found, and nothing is left to be done about it.
        let unreadable = match reach(adapter, window, false).await {
            Some(Reached::Same(_)) => None,
            Some(Reached::Unopenable(why)) => Some(why.to_string()),
            Some(Reached::Gone) => {
                // Reported, and looked for all the same: the mount it is on
                // may be away.
                keep_file(adapter, window, false);
                let rows = self.rows_of(window).await;
                self.owed.push(window.clone(), rows, above, true);
                return false;
            }
            Some(Reached::Other { .. }) | None => {
                // The file at the path can still hold some of it.
                keep_file(adapter, window, true);
                return false;
            }
        };
        keep_file(adapter, window, false);
        let rows = self.rows_of(window).await;
        let next_start = after_a_restart(&rows);
        self.owed.push(window.clone(), rows, above, false);
        if said {
            return true;
        }
        if let Some(reason) = unreadable {
            tracing::warn!(
                source_type = %window.start.source_type(),
                source = window.source(),
                range = %window.range(),
                reason = %reason,
                "range {} of {} failed, and its file cannot be opened or read now: {reason}. It is \
                 not given up: the engine tries again, at least once a minute{next_start}. Ranges \
                 above it are archived meanwhile. Make the file readable if the reason does not \
                 pass by itself",
                window.range(),
                window.source()
            );
        } else {
            tracing::warn!(
                source_type = %window.start.source_type(),
                source = window.source(),
                range = %window.range(),
                reason = %error,
                "range {} of {} failed, and was not handed back at first: {error}. That no longer \
                 counts: its file was looked for after that. It was found and can be read, so one \
                 of the next tries archives the range. It is not given up: the engine tries again, \
                 at least once a minute{next_start}. Ranges above it are archived meanwhile",
                window.range(),
                window.source()
            );
        }
        true
    }

    /// Recovery: whether `rec` is retired for what the ledger shows. Not when
    /// its source is not past it and its file is there, under the name it was
    /// rotated to: what is above the range in that file may be missing too, and
    /// a rewind reads on to its end. A file that is gone has nothing to read.
    pub(super) async fn settled(&mut self, rec: &BatchRecord) -> Result<Settled, VtopError> {
        let Some(proof) = self.archived_since(rec).await? else {
            return Ok(Settled::No);
        };
        if self.committed_past(rec) {
            return Ok(Settled::Yes(proof));
        }
        let Some(adapter) = self.adapters.get_mut(&rec.source_type) else {
            return Ok(Settled::Yes(proof));
        };
        let window = RecordedWindow::from_row(rec);
        Ok(match reach(adapter.as_mut(), &window, false).await {
            Some(Reached::Same(_)) => Settled::No,
            Some(Reached::Unopenable(why)) => Settled::Unknown(why),
            Some(Reached::Gone | Reached::Other { .. }) | None => Settled::Yes(proof),
        })
    }

    /// Recovery: close `rec`, whose range is archived, or leave it for the next
    /// start when its file cannot be opened: nothing else names that file.
    pub(super) async fn close_archived(
        &mut self,
        rec: &BatchRecord,
        row: &tracing::Span,
        settled: &Settled,
        summary: &mut RecoverySummary,
    ) {
        let window = RecordedWindow::from_row(rec);
        self.release_file_of(&window);
        let why = match settled {
            Settled::Unknown(why) => why,
            Settled::Yes(Proof::Pages(by)) => {
                self.retire_without_proof(rec, by, row, summary).await;
                return;
            }
            Settled::Yes(Proof::Shown) | Settled::No => {
                self.retire_passed(rec, row, summary).await;
                return;
            }
        };
        tracing::warn!(
            batch_id = %rec.batch_id,
            source = window.source(),
            range = %window.range(),
            reason = %why,
            "failed range {} of {} is archived, but its file cannot be opened now: {why}. Whether \
             all that was written above the range was read is not known. The next start looks \
             again: make the file readable before it",
            window.range(),
            window.source()
        );
        spans::decide(row, "archived_file_not_opened");
        summary.still_pending += 1;
    }

    /// Recovery: close `rec` for the committed batch `by`, which has its range
    /// and its two pages, and say so: in the log now, and in the row for the
    /// audit, which would else take the range for archived.
    async fn retire_without_proof(
        &self,
        rec: &BatchRecord,
        by: &str,
        row: &tracing::Span,
        summary: &mut RecoverySummary,
    ) {
        let window = RecordedWindow::from_row(rec);
        let error = rec.error_message.as_deref().unwrap_or("no error recorded");
        let patch = BatchPatch {
            error_message: Some(closed_without_proof(error, by)),
            ..BatchPatch::default()
        };
        if self.retire(rec, &patch, row, summary).await {
            tracing::warn!(
                batch_id = %rec.batch_id,
                archived_by = by,
                source = window.source(),
                range = %window.range(),
                "failed range {} of {} is taken as archived, without proof: batch {by} of the \
                 same path and inode number has it, alone or with other later ones. What the rows \
                 record of the first bytes of the file and of those before the end of the range \
                 does not differ, but that is not all of the range. If the file was replaced by \
                 another one with the same inode number, the range is not archived: look for its \
                 lines in the objects of those later batches. \
                 `vtopctl audit-coverage` lists the range as undecided",
                window.range(),
                window.source()
            );
        }
    }

    /// Recovery looks for the files of many rows one after the other: list the
    /// names they may have once, or no more.
    pub(super) fn list_names_once(&mut self, once: bool) {
        for adapter in self.adapters.values_mut() {
            list_names_once(adapter.as_mut(), once);
        }
    }

    /// Whether the ledger alone shows that `rec`'s range is archived. The file
    /// may be gone or be another one by now, and most ranges that failed were
    /// read again long before. Committed rows of its inode that were written
    /// after it show it when they prove to be of the same bytes
    /// ([`Evidence::same_bytes`]) and together hold all of the range, or when
    /// their files were made at the same time as this one and their pages say it
    /// ([`by_pages`]). A row that is of other bytes shows nothing.
    ///
    /// Where a row does not say when its file was made, the pages alone are no
    /// proof: a new file with the inode of a deleted one can have its two pages,
    /// and other bytes in between, and a range that was read again without the
    /// bytes below it has no digest that would tell. The ctime does not help
    /// there: it is as much later in a file that was only appended to. The range
    /// is taken for archived all the same, because nearly always it is, and the
    /// row is marked.
    async fn archived_since(&self, rec: &BatchRecord) -> Result<Option<Proof>, VtopError> {
        let (start, end) = (&rec.progress_start, &rec.progress_end);
        let (ProgressMarker::File {
            path,
            inode: Some(inode),
            start_byte,
            ..
        }
        | ProgressMarker::SyslogSpool {
            path,
            inode: Some(inode),
            start_byte,
            ..
        }) = start
        else {
            return Ok(None);
        };
        let range = (start_position(start), end_position(end));
        let to = u64::try_from(range.1).unwrap_or_default();
        let Some(failed) = Evidence::of(rec, *start_byte, to) else {
            return Ok(None);
        };
        let committed = self
            .store
            .committed_over(rec.source_type.clone(), path, *inode, *start_byte..to)
            .await?;
        let tail = end.tail_fingerprint();
        // What no row holds that proves to be of the same bytes.
        let mut not_shown = vec![range];
        let mut later = Vec::new();
        for row in &committed.over {
            if (&row.created_at, &row.batch_id) <= (&rec.created_at, &rec.batch_id) {
                continue;
            }
            let of = (
                start_position(&row.progress_start),
                end_position(&row.progress_end),
            );
            let unsigned = |at: i128| u64::try_from(at).unwrap_or_default();
            let Some(evidence) = Evidence::of(row, unsigned(of.0), unsigned(of.1)) else {
                continue;
            };
            match failed.same_bytes(&evidence) {
                Some(false) => continue,
                Some(true) => not_shown = without(&not_shown, of),
                None => {}
            }
            let pages = end
                .content_fingerprint()
                .zip(row.progress_end.content_fingerprint());
            later.push(Later {
                id: &row.batch_id,
                of,
                same_birth: failed.same_birth(&evidence),
                same_start: pages.and_then(|(then, now)| now.same_content(then)) == Some(true),
                same_end: of.1 == range.1
                    && tail.is_some()
                    && row.progress_end.tail_fingerprint() == tail,
            });
        }
        let is_spool = tail.is_none();
        let of_one_file = later.iter().filter(|row| row.same_birth == Some(true));
        if not_shown.is_empty() || by_pages(of_one_file, range, is_spool).is_some() {
            return Ok(Some(Proof::Shown));
        }
        let maybe = later.iter().filter(|row| row.same_birth != Some(false));
        let by = by_pages(maybe, range, is_spool);
        Ok(by.map(|by| Proof::Pages(by.to_owned())))
    }

    /// Recovery: `rec`'s source is committed past it. Retired when committed
    /// or VERIFIED batches hold all of it, or when its row cannot say which
    /// file it is of; owed otherwise. An error is the ledger's.
    pub(super) async fn recover_passed(
        &mut self,
        rec: &BatchRecord,
        row: &tracing::Span,
        verified: &[BatchRecord],
        summary: &mut RecoverySummary,
    ) -> Result<(), VtopError> {
        let window = RecordedWindow::from_row(rec);
        let judged = match self.judge_window(&window, verified).await? {
            None => None,
            Some(Ok(judged)) if judged.is_archived() => None,
            Some(judged) => Some(judged),
        };
        let Some(judged) = judged else {
            self.retire_passed(rec, row, summary).await;
            self.release_file_of(&window);
            return Ok(());
        };
        // The decision first, as for any range to be read again.
        let write = async {
            let id = &rec.batch_id;
            self.store.mark_failed(id, reason_to_replay(rec)).await?;
            let patch = BatchPatch::default();
            self.store
                .update_batch_state(id, BatchState::ReplayRequired, &patch)
                .await
        };
        if let Err(e) = write.await {
            tracing::error!(
                batch_id = %rec.batch_id,
                error = %e,
                "recovery could not record that range {} of {} is to be read again: {e}. It is \
                 not archived, and this process leaves it; the next start decides again. Check \
                 the state store, and keep the file",
                window.range(),
                window.source()
            );
            spans::decide_error(row, "owed_ledger_write_failed");
            summary.still_pending += 1;
            return Ok(());
        }
        if let Some(mx) = telemetry::metrics() {
            let (tenant, format) = (rec.tenant.as_str(), rec.format.extension());
            let labels = [tenant, rec.source_type.as_str(), format];
            mx.replay_required_total.with_label_values(&labels).inc();
            let state = BatchState::ReplayRequired.as_str();
            mx.batches_total
                .with_label_values(&[labels[0], labels[1], labels[2], state])
                .inc();
        }
        summary.replay_required += 1;
        spans::decide(row, "owed");
        match judged {
            // For another attempt at it.
            _ if self.owed.holds(&window) => {}
            Ok(judged) => self.say_missing(&window, &judged),
            Err(e) => tracing::warn!(
                source = window.source(),
                range = %window.range(),
                reason = %e,
                "whether failed range {} of {} is archived cannot be told now: {e}. It is not \
                 given up: the engine tries again, at least once a minute, and so does the next \
                 start",
                window.range(),
                window.source()
            ),
        }
        self.owed
            .push(window, vec![rec.batch_id.clone()], Vec::new(), false);
        Ok(())
    }

    /// Recovery: `window` is about to be handed back. What is missing of it
    /// below what is committed of its file is owed.
    pub(super) async fn owe_missing_below(
        &mut self,
        window: &RecordedWindow,
        verified: &[BatchRecord],
    ) -> Result<(), VtopError> {
        if !is_judged(&window.start.source_type()) {
            return Ok(());
        }
        // One that cannot be judged now is refused by the hand-back too, or
        // handed back whole.
        if let Some(Ok(judged)) = self.judge_window(window, verified).await? {
            let rows: Vec<String> = window.batch_id.iter().cloned().collect();
            if judged.by_another_name && !window.above_replay {
                self.owed.close_when_archived(window, rows.clone());
            }
            if !judged.below.is_empty() {
                if !self.owed.holds(window) {
                    self.say_missing(window, &judged);
                }
                self.owed.push(window.clone(), rows, Vec::new(), false);
            }
        }
        Ok(())
    }

    /// [`Self::judge`], for a row of recovery, whose file is still to be
    /// found. `None` when its markers do not say which file it is.
    async fn judge_window(
        &self,
        window: &RecordedWindow,
        verified: &[BatchRecord],
    ) -> Result<Option<std::io::Result<Judged>>, VtopError> {
        let Some(adapter) = self.adapters.get(&window.start.source_type()) else {
            return Ok(None);
        };
        let file = match adapter.reach_range(&window.start, &window.end).await {
            None => return Ok(None),
            Some(Reached::Same(file)) => file,
            Some(Reached::Unopenable(e)) => return Ok(Some(Err(e))),
            Some(Reached::Gone | Reached::Other { .. }) => {
                let changed = std::io::Error::other("the file at its path is changing");
                return Ok(Some(Err(changed)));
            }
        };
        let row = match &window.batch_id {
            Some(id) => self.store.get_batch(id).await?,
            None => None,
        };
        let failed = failed_at(window, row.as_ref());
        let range = (&window.start, &window.end);
        let judged = self.judge(&file, range, (&failed.0, &failed.1), verified);
        Ok(Some(judged.await?))
    }

    /// Whether this engine closes the row `rec`
    /// ([`OwedRanges::close_when_archived`]).
    pub(super) fn resumes_within(&mut self, rec: &BatchRecord) -> bool {
        let adapter = self.adapters.get_mut(&rec.source_type);
        let files = adapter.and_then(|a| a.as_any_mut().downcast_mut::<FileSource>());
        files.is_some_and(|files| files.resumed_within(&rec.progress_start, &rec.progress_end))
    }

    /// Keep `delete_after_commit` from the file of `window` until its row is
    /// judged.
    pub(super) fn keep_file_of(&mut self, window: &RecordedWindow) {
        if let Some(adapter) = self.adapters.get_mut(&window.start.source_type()) {
            keep_file(adapter.as_mut(), window, false);
        }
    }

    pub(super) fn release_file_of(&mut self, window: &RecordedWindow) {
        if let Some(adapter) = self.adapters.get_mut(&window.start.source_type()) {
            release_file(adapter.as_mut(), window);
        }
    }

    /// The rows the ledger has of `window`'s range that are not closed. The
    /// window names none when the write of its row failed, and also when a
    /// later write of the batch did.
    pub(super) async fn rows_of(&self, window: &RecordedWindow) -> Vec<String> {
        if let Some(id) = &window.batch_id {
            return vec![id.clone()];
        }
        let place = ByRange::<()>::place(window);
        let rows = self.store.list_incomplete_batches().await;
        let rows = rows.unwrap_or_default().into_iter().filter(|row| {
            row.source_name == window.source()
                && ByRange::<()>::place(&RecordedWindow::from_row(row)) == place
                && is_same_end(&row.progress_end, &window.end)
        });
        rows.map(|row| row.batch_id).collect()
    }

    /// The ranges read from the file `path` that failed and are not archived,
    /// each once, with its rows: those with a row that is still open, and those
    /// of [`OwedRanges::handed_back`], the ledger's error or not.
    async fn failed_ranges_of(
        &self,
        source_type: &SourceType,
        path: &str,
    ) -> (Vec<(RecordedWindow, Vec<String>)>, Option<VtopError>) {
        type Range = (RecordedWindow, Vec<String>);
        let mut found = ByRange::<Range>::default();
        for owed in self.owed.handed_back.values() {
            if owed.window.start.source_type() == *source_type && owed.window.source() == path {
                found.insert(&owed.window, (owed.window.clone(), owed.rows.clone()));
            }
        }
        let all = |found: &ByRange<Range>| found.values().cloned().collect::<Vec<Range>>();
        // The hand-back was accepted, so most rows are REPLAY_REQUIRED by now.
        let rows = match self.store.list_incomplete_batches().await {
            Ok(rows) => rows,
            Err(e) => return (all(&found), Some(e)),
        };
        for row in rows {
            if row.source_type != *source_type
                || row.source_name != path
                || !matches!(row.state, BatchState::Failed | BatchState::ReplayRequired)
            {
                continue;
            }
            // One that was read again is open until the next start. An error of
            // the ledger is no reason to leave the range out.
            let archived = matches!(self.archived_since(&row).await, Ok(Some(_)));
            let window = RecordedWindow::from_row(&row);
            match found.get_mut(&window) {
                Some((_, rows)) if archived => {
                    rows.retain(|id| *id != row.batch_id);
                    if rows.is_empty() {
                        found.remove(&window);
                    }
                }
                Some((_, rows)) => add_rows(rows, vec![row.batch_id]),
                None if archived => {}
                None => found.insert(&window.clone(), (window, vec![row.batch_id])),
            }
        }
        (all(&found), None)
    }

    /// The re-read of failed ranges of the file `path` stopped on an error,
    /// and the source will not go on with it: owe those that are not read
    /// again otherwise. Reported as before where the file is another one.
    pub(super) async fn owe_refused_reread(&mut self, adapter: &mut dyn SourceAdapter, path: &str) {
        let source_type = adapter.source_type();
        let (ranges, error) = self.failed_ranges_of(&source_type, path).await;
        if let Some(e) = &error {
            tracing::warn!(path, error = %e, "could not look up the failed ranges of a file whose re-read stopped; the next start reads them again");
        }
        let (mut owed, mut said) = (false, false);
        // Given up now: counted before, or not.
        let (mut counted, mut uncounted) = (false, false);
        let mut next_start = after_a_restart(&[String::new()]);
        for (window, mut rows) in ranges {
            let start = start_position(&window.start);
            let reads_it = adapter.read_position(&window.start);
            if reads_it.is_some_and(|at| at <= start) {
                continue;
            }
            if rows.is_empty() {
                rows = self.rows_of(&window).await;
            }
            if self.owed.holds(&window) {
                self.owed.push(window, rows, Vec::new(), false);
                (owed, said) = (true, true);
                continue;
            }
            match reach(adapter, &window, false).await {
                Some(Reached::Same(_) | Reached::Unopenable(_)) => {
                    keep_file(adapter, &window, false);
                    if rows.is_empty() {
                        next_start = after_a_restart(&rows);
                    }
                    let earlier = self.owed.handed_back.get_mut(&window);
                    said |= earlier.is_some_and(|earlier| earlier.came_back);
                    self.owed.push(window, rows, Vec::new(), false);
                    owed = true;
                }
                _ => {
                    keep_file(adapter, &window, true);
                    let earlier = self.owed.handed_back.remove(&window);
                    if earlier.is_some_and(|earlier| earlier.reported) {
                        let why = "its file is gone, or is another one, or nothing shows that it \
                                   is the same one";
                        say_given_up(&window, &why);
                        counted = true;
                    } else {
                        uncounted = true;
                    }
                }
            }
        }
        if owed && !said {
            tracing::warn!(
                path,
                "the failed ranges of {path} are not given up: the engine tries again, at least \
                 once a minute{next_start}"
            );
        }
        if uncounted || !(owed || counted) {
            self.count_refused_replay_of(&source_type, path);
        }
    }

    /// The re-read of failed ranges of the file `path` failed, and its source
    /// goes on trying: remember since when.
    pub(super) async fn note_failing_reread(
        &mut self,
        adapter: &mut dyn SourceAdapter,
        path: &str,
    ) {
        let source_type = adapter.source_type();
        let (ranges, _) = self.failed_ranges_of(&source_type, path).await;
        let files = adapter.as_any_mut().downcast_mut::<FileSource>();
        let Some(files) = files else {
            return;
        };
        for (window, rows) in ranges {
            let is_known = self.owed.holds(&window) || self.owed.handed_back.holds(&window);
            if files.reread_fails(&window.start) && !is_known {
                self.owed.await_reread(window, rows);
            }
        }
    }

    /// Of the ranges whose source goes on trying to read them, name and count
    /// those it has failed on for [`OwedRanges::report_after`].
    fn report_failing_rereads(&mut self, adapter: &mut dyn SourceAdapter) {
        let Some(files) = adapter.as_any_mut().downcast_mut::<FileSource>() else {
            return;
        };
        let mut handed_back = std::mem::take(&mut self.owed.handed_back);
        for owed in handed_back.values_mut().filter(|owed| !owed.reported) {
            if owed.since.elapsed() >= self.owed.report_after
                && files.reread_fails(&owed.window.start)
            {
                self.still_owed(owed, &"the last read of it failed, as the log says");
            }
        }
        self.owed.handed_back = handed_back;
    }

    /// This process ends. The next start finds a failed range by a row of it, or
    /// by reading on from where its file is committed. Name and count each range
    /// that has neither.
    pub(super) async fn report_owed_without_a_row(&mut self) {
        let mut ranges = std::mem::take(&mut self.owed.ranges);
        let mut handed_back = std::mem::take(&mut self.owed.handed_back);
        let mut left: Vec<&mut Owed> = Vec::new();
        for owed in ranges.iter_mut() {
            if self
                .owed
                .rows
                .get_mut(&owed.window)
                .is_none_or(|rows| rows.is_empty())
            {
                left.push(owed);
            }
        }
        left.extend(handed_back.values_mut().filter(|owed| owed.rows.is_empty()));
        // Read once more since, its rows can be cut in another way.
        let rows = if left.is_empty() {
            Vec::new()
        } else {
            let rows = self.store.list_incomplete_batches().await;
            rows.unwrap_or_default()
        };
        for owed in left {
            let window = &owed.window;
            let source_type = window.start.source_type();
            let (from, to) = (start_position(&window.start), end_position(&window.end));
            let mut missing = vec![(from, to)];
            for row in &rows {
                if same_content(&row.progress_start, &window.start) {
                    let of = (
                        start_position(&row.progress_start),
                        end_position(&row.progress_end),
                    );
                    missing = without(&missing, of);
                }
            }
            let through = self.adapters.get(&source_type);
            let through = through.and_then(|adapter| adapter.committed_through(&window.start));
            if missing.is_empty() || through.is_some_and(|through| through < to) {
                continue;
            }
            if !std::mem::replace(&mut owed.reported, true) {
                self.count_refused_replay(&source_type, &window.start);
            }
            tracing::error!(
                source_type = %source_type,
                source = window.source(),
                range = %window.range(),
                "range {} of {} failed and is not archived, and the state store has no row of it: \
                 the next start reads it only if nothing above it in the file was archived. Keep \
                 the file, and archive the range from a copy of it",
                window.range(),
                window.source()
            );
        }
        self.owed.ranges = ranges;
        self.owed.handed_back = handed_back;
    }

    /// Say that recovery found a range below the position of its file that no
    /// committed batch holds.
    fn say_missing(&self, window: &RecordedWindow, judged: &Judged) {
        let bytes: i128 = judged.below.iter().map(|(from, to)| to - from).sum();
        tracing::warn!(
            source_type = %window.start.source_type(),
            source = window.source(),
            range = %window.range(),
            missing_bytes = i64::try_from(bytes).unwrap_or(i64::MAX),
            "{bytes} bytes of range {} of {} are not in the archive, though later ranges of the \
             file are. The engine reads them again and archives them, and tries again if that \
             fails. Keep the file until then",
            window.range(),
            window.source()
        );
    }

    /// Which part of the range `start`..`end` of `file` is not archived. A row
    /// counts as archiving it when it was created after `failed` (when and
    /// under which id the range's own row was) and `file` proves it: a row of
    /// an earlier content of the same inode shows nothing about this one.
    /// `verified` are rows whose objects are verified and not committed yet.
    ///
    /// The outer error is the ledger's; the inner one says that the file could
    /// not be read to find out.
    async fn judge(
        &self,
        file: &RangeFile,
        (start, end): (&ProgressMarker, &ProgressMarker),
        failed: (&str, &str),
        verified: &[BatchRecord],
    ) -> Result<std::io::Result<Judged>, VtopError> {
        let (ProgressMarker::File { path, inode, .. }
        | ProgressMarker::SyslogSpool { path, inode, .. }) = start
        else {
            return Ok(Ok(Judged::default()));
        };
        let range = (start_position(start), end_position(end));
        let bytes = |at: i128| u64::try_from(at).unwrap_or(u64::MAX);
        let committed = self
            .store
            .committed_over(
                start.source_type(),
                path,
                inode.unwrap_or_default(),
                bytes(range.0)..bytes(range.1),
            )
            .await?;
        let mut judged = Judged::default();
        let resumed = match file.resumed() {
            Ok(resumed) => resumed,
            Err(e) => return Ok(Err(e)),
        };
        for row in &committed.newest {
            let at = row.resumes_from();
            match file.holds(at, at) {
                Ok(true) if judged.resume.is_none() || end_position(at) < judged.through => {
                    judged.through = end_position(at);
                    judged.resume = Some(at.clone());
                }
                Ok(_) => {}
                Err(e) => return Ok(Err(e)),
            }
        }
        let mut missing = vec![range];
        // What a start recognised is archived under the path it had before.
        if let Some(at) = resumed {
            judged.by_another_name = range.0 < end_position(at);
            missing = without(&missing, (0, end_position(at)));
            if judged.resume.is_none() {
                judged.through = end_position(at);
                judged.resume = Some(at.clone());
            }
        }
        for (rows, is_committed) in [(committed.over.as_slice(), true), (verified, false)] {
            for row in rows {
                let written = (row.created_at.as_str(), row.batch_id.as_str());
                if missing.is_empty() || written <= failed {
                    continue;
                }
                let of = (&row.progress_start, &row.progress_end);
                let left = without(&missing, (start_position(of.0), end_position(of.1)));
                if left == missing {
                    continue;
                }
                match file.holds(of.0, of.1) {
                    Ok(true) => {
                        missing = left;
                        judged.by_verified |= !is_committed;
                    }
                    Ok(false) => {}
                    Err(e) => return Ok(Err(e)),
                }
            }
        }
        for (from, to) in missing {
            let split = judged.through.clamp(from, to);
            if from < split {
                judged.below.push((from, split));
            }
            if split < to {
                judged.above.push((split, to));
            }
        }
        Ok(Ok(judged))
    }

    /// Try the ranges of `source_type` that are owed and due, before the pass
    /// reads: what is missing below the position is archived here, and what is
    /// above it is handed back, for the pass to read.
    pub(super) async fn settle_owed(
        &mut self,
        adapter: &mut dyn SourceAdapter,
        source_type: &SourceType,
        force: bool,
    ) -> Vec<BatchOutcome> {
        let mut outcomes = Vec::new();
        // The flush at a stop has the lines in its buffers to archive, and a
        // supervisor that waits. What is owed is in its file, for the next
        // start.
        if self.shutting_down {
            return outcomes;
        }
        self.report_failing_rereads(adapter);
        let due = self.owed.take_due(source_type, force);
        if due.is_empty() {
            return outcomes;
        }
        // The other files of the source wait for this, so a pass gives it only
        // so long. A forced one goes on for as long as ranges get archived.
        let patience = if force {
            self.owed.last_patience
        } else {
            self.owed.patience
        };
        let mut until = Instant::now() + patience;
        let (mut tried_one, mut not_tried) = (false, 0);
        list_names_once(adapter, true);
        for mut owed in due {
            if std::mem::replace(&mut tried_one, true) && Instant::now() >= until {
                self.owed.put_back(owed);
                not_tried += 1;
                continue;
            }
            owed.tried = Some(Instant::now());
            // Boxed: it carries a batch from the read to the commit, and the pass
            // that awaits it would carry all of that on its stack.
            let tried = self.try_owed(adapter, &mut owed, until, force, &mut outcomes);
            let tried = Box::pin(tried);
            let tried = match tried.await {
                Ok(tried) => tried,
                Err(e) => {
                    self.still_owed(&mut owed, &e);
                    Tried::Failed
                }
            };
            match tried {
                Tried::Done if force => until = Instant::now() + patience,
                Tried::Done => {}
                Tried::HandedBack => {
                    if force {
                        until = Instant::now() + patience;
                    }
                    let window = owed.window.clone();
                    self.owed.handed_back.insert(&window, owed);
                }
                Tried::Waits => {
                    owed.next = Instant::now() + FIRST_PAUSE;
                    self.owed.put_back(owed);
                }
                Tried::Failed => {
                    owed.next = Instant::now() + owed.pause;
                    owed.pause = (owed.pause * 2).min(LONGEST_PAUSE);
                    self.owed.put_back(owed);
                }
            }
        }
        list_names_once(adapter, false);
        if force && not_tried > 0 {
            tracing::warn!(
                source_type = %source_type,
                not_tried,
                "{not_tried} failed ranges were not tried again: none could be archived for {} s. \
                 They are in their files and not archived. The lines above say why; fix that, and \
                 run again",
                patience.as_secs()
            );
        }
        outcomes
    }

    /// The rows `ids` that are in the ledger, the last attempt last: what was
    /// archived after that one was archived after them all.
    async fn attempts(&self, ids: &[String]) -> Result<Vec<BatchRecord>, VtopError> {
        let mut rows = Vec::new();
        for id in ids {
            rows.extend(self.store.get_batch(id).await?);
        }
        rows.sort_by(|a, b| (&a.created_at, &a.batch_id).cmp(&(&b.created_at, &b.batch_id)));
        Ok(rows)
    }

    /// `window`, of [`OwedRanges::close_when_archived`], was read again up to
    /// its end: close its `rows`, if all of it is archived now. A row that stays
    /// open costs a duplicate at the next start.
    pub(super) async fn close_archived_again(
        &self,
        adapter: &mut dyn SourceAdapter,
        window: &RecordedWindow,
        rows: &[String],
    ) {
        let closing = async {
            let Some(Reached::Same(file)) = reach(adapter, window, false).await else {
                return Ok(());
            };
            let rows = self.attempts(rows).await?;
            let failed = failed_at(window, rows.last());
            let range = (&window.start, &window.end);
            let judged = self.judge(&file, range, (&failed.0, &failed.1), &[]);
            if !judged.await??.is_archived() {
                return Ok(());
            }
            for row in rows.iter().filter(|row| !row.state.is_terminal()) {
                self.retire_superseded(row).await?;
                count_superseded(row);
                tracing::info!(
                    batch_id = %row.batch_id,
                    source = window.source(),
                    range = %window.range(),
                    "a failed range is archived, its first bytes under the name its file had \
                     before; its row is SUPERSEDED"
                );
            }
            Ok::<(), VtopError>(())
        };
        if let Err(e) = closing.await {
            tracing::warn!(
                source = window.source(),
                range = %window.range(),
                error = %e,
                "the row of failed range {} of {} could not be closed: {e}. All of the range is \
                 archived. The next start can archive its first bytes a second time; nothing to do",
                window.range(),
                window.source()
            );
        }
        release_file(adapter, window);
    }

    async fn try_owed(
        &mut self,
        adapter: &mut dyn SourceAdapter,
        owed: &mut Owed,
        until: Instant,
        force: bool,
        outcomes: &mut Vec<BatchOutcome>,
    ) -> Result<Tried, VtopError> {
        let window = owed.window.clone();
        let source_type = window.start.source_type();
        let rows = self.attempts(&owed.rows).await?;
        let is_open = rows.len() < owed.rows.len() || rows.iter().any(|r| !r.state.is_terminal());
        if !is_open && !rows.is_empty() {
            release_file(adapter, &window);
            return Ok(Tried::Done);
        }
        let file = match owed.reach(adapter).await {
            Some(Reached::Same(file)) => file,
            Some(Reached::Unopenable(e)) => {
                self.still_owed(owed, &e);
                return Ok(Tried::Failed);
            }
            Some(Reached::Gone) => {
                self.report_owed(owed, &"nothing is at its path");
                if owed.since.elapsed() < GONE_FOR {
                    return Ok(Tried::Failed);
                }
                say_given_up(&window, &"nothing is at its path");
                keep_file(adapter, &window, true);
                return Ok(Tried::Done);
            }
            Some(Reached::Other { .. }) | None => {
                let why = "another file, or other content, is at its path, or nothing shows that \
                           it is the same one. If it is the same file, `vtopctl audit-coverage` \
                           shows whether the range is archived; it cannot tell a new file with the \
                           same inode number and the same first bytes from the old one";
                if owed.reported {
                    say_given_up(&window, &why);
                }
                self.report_owed(owed, &why);
                keep_file(adapter, &window, true);
                return Ok(Tried::Done);
            }
        };
        // The range is in a buffer: it is being read again already.
        if self.pending_over(&window) {
            return Ok(Tried::Waits);
        }
        // A batch of the file under way can archive the range, or commit past
        // it: judged once none is.
        if !self.settle_unit(adapter, &window, until, outcomes).await {
            return Ok(Tried::Failed);
        }
        let mut verified = Vec::new();
        for held in self
            .unsettled
            .iter()
            .filter(|row| row.source_type == source_type && row.source_name == window.source())
        {
            if let Some(row) = self.store.get_batch(&held.batch_id).await? {
                if row.state == BatchState::Verified {
                    verified.push((held.held_back, row));
                }
            }
        }
        let retried = verified
            .iter()
            .filter(|(held_back, _)| !held_back)
            .map(|(_, row)| end_position(row.resumes_from()))
            .max();
        let verified: Vec<BatchRecord> = verified.into_iter().map(|(_, row)| row).collect();
        let failed = failed_at(&window, rows.last());
        let failed = (failed.0.as_str(), failed.1.as_str());
        let range = (&window.start, &window.end);
        let judged = match self.judge(&file, range, failed, &verified).await? {
            Ok(judged) => judged,
            Err(e) => {
                self.still_owed(owed, &e);
                return Ok(Tried::Failed);
            }
        };
        if judged.is_archived() {
            if judged.by_verified {
                return Ok(Tried::Waits);
            }
            say_archived(adapter, &window);
            return Ok(Tried::Done);
        }
        // A commit that is still to be recorded would leave its row older than
        // the one written here, and a start would resume from this one's.
        if !judged.below.is_empty() && retried.is_some_and(|end| end > judged.through) {
            return Ok(Tried::Waits);
        }
        if let Some(resume) = &judged.resume {
            // After a forced pass there may be no other one, and each part that is
            // archived shows that it gets on.
            let until = (!force).then_some(until);
            let mut gaps = judged.below.iter().peekable();
            while let Some(&gap) = gaps.next() {
                let archived = self.archive_gap(owed, &file, gap, resume, until, outcomes);
                match Box::pin(archived).await? {
                    Tried::Done
                        if gaps.peek().is_some() && owed.file.is_some() && is_over(until) =>
                    {
                        return Ok(Tried::Waits)
                    }
                    Tried::Done => {}
                    other => return Ok(other),
                }
            }
        }
        // The source reads what is left of it.
        owed.file = None;
        if judged.above.is_empty() {
            say_archived(adapter, &window);
            return Ok(Tried::Done);
        }
        if owed.came_back {
            self.still_owed(owed, &"the last read of it failed, as the log says");
        }
        let floor = start_position(&window.start).max(judged.through);
        let read_next = adapter.read_position(&window.start);
        if read_next.is_none_or(|at| at > floor) {
            let handed_back = adapter
                .replay_from_markers(std::slice::from_ref(&window.start))
                .await;
            if let Some(Err(e)) = handed_back.into_iter().next() {
                self.still_owed(owed, &e);
                return Ok(Tried::Failed);
            }
            if let (Some(files), Some(resume)) = (
                adapter.as_any_mut().downcast_mut::<FileSource>(),
                &judged.resume,
            ) {
                let archived = ArchivedEnd {
                    inode: marker_inode(resume),
                    end_byte: u64::try_from(judged.through).unwrap_or_default(),
                    content: resume.content_fingerprint().cloned(),
                    tail: resume.tail_fingerprint().cloned(),
                };
                let seen = resume.ctime().and_then(recorded_ctime);
                files.raise_rotated_replay_floor(window.source(), &[(archived, seen)]);
            }
            if owed.came_back {
                tracing::debug!(
                    source = window.source(),
                    range = %window.range(),
                    "a failed range whose last read failed too was handed back once more"
                );
            } else {
                tracing::warn!(
                    source_type = %source_type,
                    source = window.source(),
                    range = %window.range(),
                    "the file of a failed range can be read again; its range was handed back to the source and will be re-read"
                );
            }
            self.drop_pending_above(&window.start);
            let mut windows = vec![window.clone()];
            windows.append(&mut owed.above);
            for window in &windows {
                self.recorded.remember(window.clone());
            }
            self.bound_windows(adapter, windows);
        }
        release_file(adapter, &window);
        Ok(Tried::HandedBack)
    }

    /// Whether a buffer holds records of `window`.
    fn pending_over(&self, window: &RecordedWindow) -> bool {
        let unit = unit_key(&window.start);
        let (from, to) = (start_position(&window.start), end_position(&window.end));
        self.pending.values().any(|buf| {
            buf.batcher.first_marker().is_some_and(|first| {
                unit_key(first) == unit
                    && start_position(first) < to
                    && buf.end_position().is_some_and(|end| end > from)
            })
        })
    }

    /// Wait, `until` then at most, until no batch of `window`'s file is under way.
    async fn settle_unit(
        &mut self,
        adapter: &mut dyn SourceAdapter,
        window: &RecordedWindow,
        until: Instant,
        outcomes: &mut Vec<BatchOutcome>,
    ) -> bool {
        let source_type = window.start.source_type();
        let unit = unit_key(&window.start);
        let last = |engine: &Self| {
            let queue = engine.inflight.get(&source_type)?;
            queue.iter().rposition(|entry| entry.unit == unit)
        };
        // Commits are made from the front, so all before it settle first.
        while let Some(last) = last(self) {
            let left = until.saturating_duration_since(Instant::now());
            let running = self
                .inflight
                .get(&source_type)
                .is_some_and(|queue| queue.iter().take(last + 1).any(|e| e.task.is_some()));
            if running {
                if left.is_zero() {
                    return false;
                }
                self.wait_for_inflight(&source_type, Wait::Any(Some(left)))
                    .await;
            }
            match self.settle_inflight(adapter, &source_type).await {
                Ok(mut settled) => outcomes.append(&mut settled),
                Err(e) => {
                    tracing::error!(error = %e, source_type = %source_type, "process cycle error");
                    if let Some(left) = self.left.as_mut() {
                        outcomes.append(&mut left.settled);
                    }
                }
            }
        }
        true
    }

    /// Archive the bytes `gap` of `file`, which are below what is committed of
    /// it, and leave the position of the file at `resume`. Limits that were
    /// lowered since can make that many batches, and the pass reads nothing else
    /// meanwhile: when `until` is over it stops after one that is committed, if
    /// `file` is kept for the rest.
    async fn archive_gap(
        &mut self,
        owed: &mut Owed,
        file: &RangeFile,
        gap: (i128, i128),
        resume: &ProgressMarker,
        until: Option<Instant>,
        outcomes: &mut Vec<BatchOutcome>,
    ) -> Result<Tried, VtopError> {
        let bytes = |at: i128| u64::try_from(at).unwrap_or_default();
        let (mut from, to) = (bytes(gap.0), bytes(gap.1));
        let (max_records, max_bytes) = (
            self.config.batching.max_records,
            self.config.batching.max_bytes,
        );
        let window = &owed.window;
        let is_window = gap == (start_position(&window.start), end_position(&window.end));
        let mut rebuilt = None;
        if is_window {
            // The whole window in one batch, as it was cut, so that it names
            // the object it may have already. Within the bound a rebuild has.
            let cap = usize::try_from(crate::rebuild::REBUILD_CAP_FACTOR).unwrap_or(1);
            let read = file
                .read(
                    from,
                    to,
                    max_records.saturating_mul(cap),
                    max_bytes.saturating_mul(cap),
                )
                .await?;
            rebuilt = read.filter(|read| end_position(&read.progress_end) == gap.1);
        }
        while from < to {
            let rebuild = rebuilt.is_some().then(|| owed.window.clone());
            let read = match rebuilt.take() {
                Some(read) => Some(read),
                None => file.read(from, to, max_records, max_bytes).await?,
            };
            let Some(read) = read else {
                self.report_owed(owed, &"its bytes are no longer the ones that were read");
                return Ok(Tried::Failed);
            };
            from = bytes(end_position(&read.progress_end));
            let step = self.archive_below(file.source(), read, rebuild, resume);
            let step = Box::pin(step).await?;
            let verified = match step {
                VerifyStep::Verified(verified) => verified,
                VerifyStep::Finished(outcome) => {
                    self.cycle_had_failure = true;
                    outcomes.push(outcome);
                    return Ok(Tried::Failed);
                }
            };
            let (id, source_type) = (verified.batch_id.clone(), verified.source_type.clone());
            match Box::pin(self.pipeline().commit_below(verified)).await {
                Ok(outcome) => {
                    self.cycle_had_commit = true;
                    self.cycle_had_data = true;
                    outcomes.push(outcome);
                    self.owed.part_archived(owed, file);
                }
                Err(e) => {
                    tracing::error!(batch_id = %id, error = %e, "commit failed after verify");
                    self.unsettled.push(Unsettled::commit_failed(
                        &id,
                        &source_type,
                        owed.window.source(),
                    ));
                    return Ok(Tried::Waits);
                }
            }
            if from < to && owed.file.is_some() && is_over(until) {
                tracing::debug!(
                    source = owed.window.source(),
                    range = %owed.window.range(),
                    left_from = from,
                    left_to = to,
                    "a part of a failed range is archived; a later pass goes on with the rest"
                );
                return Ok(Tried::Waits);
            }
        }
        Ok(Tried::Done)
    }

    /// Carry one read of an owed range to VERIFIED, on an upload slot like any
    /// other batch.
    async fn archive_below(
        &mut self,
        source: DiscoveredSource,
        read: ReadResult,
        rebuild: Option<RecordedWindow>,
        resume: &ProgressMarker,
    ) -> Result<VerifyStep, VtopError> {
        let stream = self.streams.lookup(&source.source_name).cloned();
        let queued_at = (self.seal_clock)();
        let sealed_at = rebuild
            .as_ref()
            .and_then(|window| window.sealed_at)
            .unwrap_or(queued_at);
        let owned = self.owned_pipeline();
        let pipeline = owned.pipeline();
        let _slot = acquire_upload_slot(&self.upload_slots, &self.upload_slots_debt).await;
        let recorded = pipeline
            .record_queued(
                &source,
                &read,
                stream.as_ref(),
                sealed_at,
                queued_at,
                Some(resume),
            )
            .await?;
        pipeline
            .process_until_verified(
                &source,
                read,
                stream.as_ref(),
                sealed_at,
                queued_at,
                rebuild,
                recorded,
            )
            .await
    }

    /// A try did not get to the range: reported once the file has refused for
    /// [`OwedRanges::report_after`].
    fn still_owed(&self, owed: &mut Owed, error: &dyn std::fmt::Display) {
        if owed.since.elapsed() >= self.owed.report_after && !owed.reported {
            self.count_refused_replay(&owed.window.start.source_type(), &owed.window.start);
            owed.reported = true;
            tracing::error!(
                source_type = %owed.window.start.source_type(),
                source = owed.window.source(),
                range = %owed.window.range(),
                error = %error,
                "range {} of {} failed and could not be read again for {} s: {error}. It is not \
                 archived. Make the file readable, and do not remove it: the engine goes on \
                 trying{}",
                owed.window.range(),
                owed.window.source(),
                owed.since.elapsed().as_secs(),
                after_a_restart(&owed.rows)
            );
            return;
        }
        tracing::debug!(
            source = owed.window.source(),
            range = %owed.window.range(),
            error = %error,
            "a failed range could not be read again yet"
        );
    }

    /// An owed range turned out to be gone: counted and named once.
    fn report_owed(&self, owed: &mut Owed, why: &dyn std::fmt::Display) {
        if !std::mem::replace(&mut owed.reported, true) {
            let window = &owed.window;
            self.report_not_read_again(&window.start.source_type(), &window.start, window, why);
        }
    }
}

/// Whether there is an end, and it is reached.
fn is_over(until: Option<Instant>) -> bool {
    until.is_some_and(|until| Instant::now() >= until)
}

/// A range that was counted, and tried again since, is given up after all.
fn say_given_up(window: &RecordedWindow, why: &dyn std::fmt::Display) {
    tracing::error!(
        source_type = %window.start.source_type(),
        source = window.source(),
        range = %window.range(),
        reason = %why,
        "range {} of {} failed, was named and counted before, and is given up now: {why}. It was \
         not archived as this range, and it will not be re-read by this process",
        window.range(),
        window.source()
    );
}

/// Keep `delete_after_commit` from deleting the file of `window`.
pub(super) fn keep_file(adapter: &mut dyn SourceAdapter, window: &RecordedWindow, given_up: bool) {
    if let Some(files) = adapter.as_any_mut().downcast_mut::<FileSource>() {
        files.keep_for_range(&window.start, &window.end, given_up);
    }
}

pub(super) fn release_file(adapter: &mut dyn SourceAdapter, window: &RecordedWindow) {
    if let Some(files) = adapter.as_any_mut().downcast_mut::<FileSource>() {
        files.release_for_range(&window.start, &window.end);
    }
}

/// All of the owed range `window` is archived. Its row stays open, as the one of
/// any range that was read again: the next start finds the range archived, and
/// retires it.
fn say_archived(adapter: &mut dyn SourceAdapter, window: &RecordedWindow) {
    release_file(adapter, window);
    tracing::info!(
        source = window.source(),
        range = %window.range(),
        "a failed range is archived after all"
    );
}
