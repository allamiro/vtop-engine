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

use super::shown::{is_held_by, Shown};
use super::*;
use crate::failed_ranges::without;
use crate::same_bytes::Evidence;
use std::io::ErrorKind;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use vtop_adapters::lost_range::{RangeFile, Reached};
use vtop_core::checksum::PrefixChain;
use vtop_core::types::PrefixDigest;
use vtop_state::path_walk::{PathWalk, ROWS_OF_A_PAGE};
use vtop_state::{CommittedOver, Newest};

/// The first pause after a try that failed, and the longest.
const FIRST_PAUSE: Duration = Duration::from_secs(1);
const LONGEST_PAUSE: Duration = Duration::from_secs(60);

/// How long a file may refuse before its range is reported as not archived.
const REPORT_AFTER: Duration = Duration::from_secs(5 * 60);

/// How long a file that is gone from its path is waited for, for a range that
/// is owed and for a row that is to be closed. A mount that is away can show an
/// empty directory.
const GONE_FOR: Duration = Duration::from_secs(60 * 60);

/// How many ranges one pass that is not forced tries.
const TRIES_PER_PASS: usize = 64;

/// How long one pass goes on with owed ranges, the batches under way of their
/// own files included, and how long with rows that are to be closed. A range of a
/// file that takes several batches is left after one of them then, and the next
/// pass that tries it goes on with the rest.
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

/// Whether what a file held below two ends at the same byte is known to differ:
/// both have the digest of every byte below them, and it is not the same one.
/// The first page and the page below the end can be equal all the same, in a file
/// that was written again in place, and in a new one with the inode of a deleted
/// one. Not known where an end has no digest, as a spool's never has.
pub(crate) fn has_other_bytes(a: &ProgressMarker, b: &ProgressMarker) -> bool {
    matches!((a.prefix_digest(), b.prefix_digest()), (Some(a), Some(b)) if a != b)
}

/// Whether a file is known to have held the same bytes below two ends at the
/// same byte.
fn has_same_bytes(a: &ProgressMarker, b: &ProgressMarker) -> bool {
    a.prefix_digest().is_some() && a.prefix_digest() == b.prefix_digest()
}

/// Whether `row` was written after `failed`, a failed attempt at a range that ends
/// at `end`, and is of a read of the same file that found other bytes up to there.
/// After a rotation the new file is at the path of the old one, and files of the
/// same size end at the same byte.
fn found_other_bytes(row: &BatchRecord, end: &ProgressMarker, failed: (&str, &str)) -> bool {
    (row.created_at.as_str(), row.batch_id.as_str()) > failed
        && unit_key(&row.progress_end) == unit_key(end)
        && end_position(&row.progress_end) == end_position(end)
        && has_other_bytes(&row.progress_end, end)
}

/// A file, and a byte of it where reads ended.
type FileEnd = (String, i128);

fn file_end(end: &ProgressMarker) -> FileEnd {
    (unit_key(end), end_position(end))
}

/// What the reads that ended at one byte of a file held, of those whose batch
/// failed ([`OwedRanges::was_read`]).
#[derive(Debug)]
struct LastRead {
    /// The number of the last one, and what it held.
    number: u64,
    end: ProgressMarker,
    /// Another one held other bytes.
    is_other: bool,
}

/// Whether two ranges of one file that end at the same byte are shown to be of
/// the same content. Not when the digests of all bytes below it differ. Else by
/// the page below their end, or by the first one where an end does not record
/// that page, as a spool's never does. A first page is a sign and no proof: what
/// a longer spool holds behind it can differ. Not shown when the file was shorter
/// than a page and of another length: it may have grown, or have been written
/// anew. Such ranges are owed each for itself, until a try finds both in the file
/// ([`OwedRanges::join`]).
fn is_same_end(a: &ProgressMarker, b: &ProgressMarker) -> bool {
    if has_other_bytes(a, b) || is_of_another_spool(a, b) {
        return false;
    }
    match a.tail_fingerprint().zip(b.tail_fingerprint()) {
        Some((tail_a, tail_b)) => same_content(a, b) && tail_a == tail_b,
        None => {
            a == b
                || (a.content_fingerprint().is_some()
                    && a.content_fingerprint() == b.content_fingerprint())
        }
    }
}

/// Whether two windows are one range of one content.
fn is_same_range(a: &RecordedWindow, b: &RecordedWindow) -> bool {
    ByRange::<()>::place(a) == ByRange::<()>::place(b) && is_same_end(&a.end, &b.end)
}

/// Whether two ranges are of spools that were made at different times. A spool has
/// no digest that would say it. Of files that alone is no proof, and they have one.
fn is_of_another_spool(a: &ProgressMarker, b: &ProgressMarker) -> bool {
    a.source_type() == SourceType::SyslogSpool
        && matches!((a.born(), b.born()), (Some(a), Some(b)) if a != b)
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
    /// Its source took it back, and read on above bytes of it that no known batch
    /// has ([`NOT_REACHED`]). It would again.
    is_passed: bool,
    /// When a pass last got to it.
    tried: Option<Instant>,
    /// Its file, once a part of it is archived. By the next part it can be
    /// renamed to where nobody looks, or removed.
    file: Option<KeptFile>,
    /// The part that ends where the range does was archived, and held other bytes
    /// than the read that failed.
    found_other: bool,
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
            is_passed: false,
            tried: None,
            file: None,
            found_other: false,
        }
    }

    /// The file its last part was read from, if that one still proves the range,
    /// or else the one that is found now.
    async fn reach(
        &mut self,
        adapter: &mut dyn SourceAdapter,
        gone_for: Duration,
    ) -> Option<Reached> {
        let mut unreadable = None;
        if let Some(KeptFile { file, .. }) = &self.file {
            match file.holds(&self.window.start, &self.window.end) {
                Ok(true) => return Some(Reached::Same(file.clone())),
                Ok(false) => {}
                Err(e) => unreadable = Some(e),
            }
        }
        let is_early = self.since.elapsed() < gone_for;
        let reached = reach(adapter, &self.window, self.reported && is_early).await;
        let is_answer = match &reached {
            Some(Reached::Same(_)) => true,
            Some(Reached::Unopenable(_)) => false,
            Some(Reached::Gone | Reached::Other { .. }) | None => !is_early,
        };
        match unreadable {
            // It can be the only way to the bytes, and the error can pass: the
            // mount of the file can be away.
            Some(e) if !is_answer => Some(Reached::Unopenable(e)),
            _ => {
                self.file = None;
                reached
            }
        }
    }
}

/// A range whose rows this engine closes ([`OwedRanges::close_when_archived`]).
#[derive(Debug, Clone)]
struct Closing {
    window: RecordedWindow,
    rows: Vec<String>,
    /// When it is looked at next. A commit of its file makes that now.
    next: Instant,
    /// Since when nothing is at the path of its file.
    gone_since: Option<Instant>,
    /// That the ledger did not take it was said.
    said: bool,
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
    /// Apart from the others: whether a range is owed or handed back changes
    /// with every try, and its rows are to be closed all the same.
    closing: ByRange<Closing>,
    /// What the last read that ended at a byte of a file held, for the ranges
    /// that end there, and the number of that read. Of those whose batch failed:
    /// what the others found is in the ledger. A range of other bytes was read
    /// before that, and the file was written again in between
    /// ([`Self::is_outdated`]).
    last_read: HashMap<FileEnd, LastRead>,
    reads: u64,
    /// The ranges that this pass found in their files, by [`ByRange::place`].
    found: HashMap<String, RecordedWindow>,
    pub(super) report_after: Duration,
    pub(super) patience: Duration,
    pub(super) last_patience: Duration,
    pub(super) gone_for: Duration,
    pub(super) closing_patience: Duration,
    /// What this pass has left for `closing`.
    pub(super) closing_left: Duration,
    /// How far the ledger's rows of a path were gone through for the newest one
    /// of a file: of one file while the engine runs, and of all files of the path
    /// at a start.
    walks: tokio::sync::Mutex<HashMap<WalkOf, PathWalk>>,
    /// How many of them one question looks at.
    pub(super) rows_of_a_page: u32,
}

/// The source, the path, and the file, where it is the only one asked about.
type WalkOf = (SourceType, String, Option<u64>);

/// What [`Engine::judge`] does to find the newest committed row of the file.
#[derive(Clone, Copy)]
enum Placing {
    /// Go on until it is found. At a start, before anything is under way: a walk
    /// through a path then holds for all its files.
    ToTheEnd,
    /// Go on until then, and at the next try from there.
    Until(Instant),
    /// Nothing: only whether something is missing is asked.
    No,
}

impl Default for OwedRanges {
    fn default() -> Self {
        Self {
            ranges: Vec::new(),
            rows: ByRange::default(),
            handed_back: ByRange::default(),
            places: Arc::new(Semaphore::new(FILES_KEPT)),
            closing: ByRange::default(),
            last_read: HashMap::new(),
            reads: 0,
            found: HashMap::new(),
            report_after: REPORT_AFTER,
            patience: PATIENCE,
            last_patience: LAST_PATIENCE,
            gone_for: GONE_FOR,
            closing_patience: PATIENCE,
            closing_left: PATIENCE,
            walks: Default::default(),
            rows_of_a_page: ROWS_OF_A_PAGE,
        }
    }
}

impl OwedRanges {
    /// Those of `late` are not counted: a VERIFIED batch holds them.
    pub(super) fn count(&self, source_type: &SourceType, late: &late::LateRows) -> usize {
        let owed = self.of(source_type);
        owed.filter(|owed| !late.holds(&owed.window)).count()
    }

    fn of<'a>(&'a self, source_type: &'a SourceType) -> impl Iterator<Item = &'a Owed> {
        self.ranges
            .iter()
            .filter(move |owed| owed.window.start.source_type() == *source_type)
    }

    pub(super) fn holds(&self, window: &RecordedWindow) -> bool {
        self.rows.holds(window)
    }

    /// A start is over: from now on a batch can be committed after a walk passed
    /// its place.
    pub(super) fn forget_the_walks(&mut self) {
        self.walks.get_mut().clear();
    }

    /// A batch at `path` was committed after its pass, or may have been: a walk
    /// can have passed its place before.
    pub(super) fn forget_the_walks_of(&mut self, source_type: &SourceType, path: &str) {
        let walks = self.walks.get_mut();
        walks.retain(|(of, at, _), _| of != source_type || at != path);
    }

    /// The number of the read that a window comes from. Given in the order in
    /// which windows are sealed, which is that of the reads of one file. A start
    /// gives them to the rows in their order, which is the one they were written
    /// in, also when the clock was set back ([`crate::row_stamps`]).
    pub(super) fn number_read(&mut self) -> u64 {
        self.reads += 1;
        self.reads
    }

    /// The read `number` of a file ended at `end`, and its batch failed. A batch
    /// that was read before another one can fail after it.
    pub(super) fn was_read(&mut self, end: &ProgressMarker, number: u64) {
        if end.prefix_digest().is_none() {
            return;
        }
        let last = self.last_read.entry(file_end(end));
        let last = last.or_insert_with(|| LastRead {
            number,
            end: end.clone(),
            is_other: false,
        });
        last.is_other |= has_other_bytes(&last.end, end);
        if last.number < number {
            last.number = number;
            last.end = end.clone();
        }
        self.put_back_others(end);
    }

    /// Whether the file of a range that ends at `end` was read up to there again
    /// and held other bytes. It was written again, so the bytes of the range are
    /// in it only if somebody put them back. Not known without the digest of
    /// either read.
    pub(super) fn is_outdated(&self, end: &ProgressMarker) -> bool {
        let last = self.last_read.get(&file_end(end));
        last.is_some_and(|last| has_other_bytes(&last.end, end))
    }

    /// Whether the row of a failed batch that ends at `end` is what shows that
    /// another one is outdated ([`Self::is_outdated`]): it is of the last read,
    /// and an earlier one held other bytes. What was archived since can have no
    /// digest. Without this row the next start would take that for the range of
    /// the earlier one, and close its row without a word.
    pub(super) fn shows_another(&self, end: &ProgressMarker) -> bool {
        let last = self.last_read.get(&file_end(end));
        last.is_some_and(|last| last.is_other && has_same_bytes(&last.end, end))
    }

    /// Whether the row `rec`, which would be closed now, stays open all the same
    /// ([`Self::shows_another`]), and say so. The first start that finds the other
    /// one closed closes it. Until then nothing of it is read again: retention
    /// keeps what was committed over an open row, and each start finds its range
    /// archived by that. `why` it would be closed is what the line says of the range:
    /// [`is_archived`], or [`IS_PASSED`].
    pub(super) fn stays_open(&self, rec: &BatchRecord, why: &str) -> bool {
        let stays = self.shows_another(&rec.progress_end);
        if stays {
            let window = RecordedWindow::from_row(rec);
            tracing::info!(
                batch_id = %rec.batch_id,
                source = window.source(),
                range = %window.range(),
                "range {} of {} {why}, and its row stays open: it shows that the \
                 file was written again after another batch of it had failed, whose bytes may be \
                 missing. Nothing of this range is read again",
                window.range(),
                window.source()
            );
        }
        stays
    }

    /// The file of `end` was read up to there. That does not show that a range
    /// of other bytes is archived, so the ones among those handed back are owed,
    /// and the next try names them.
    fn put_back_others(&mut self, end: &ProgressMarker) {
        let through = end_position(end);
        let windows = self.handed_back.values().map(|owed| &owed.window);
        let others = windows.filter(|window| {
            let to = end_position(&window.end);
            let has_others = to == through && has_other_bytes(&window.end, end);
            to <= through
                && same_content(&window.end, end)
                && (has_others || self.is_outdated(&window.end))
        });
        for window in others.cloned().collect::<Vec<_>>() {
            if let Some(owed) = self.handed_back.remove(&window) {
                self.put_back(owed);
            }
        }
    }

    /// `owed` stays owed. While it was tried, a batch of the same range that was
    /// under way can have failed, and the range is owed anew then: the two are one.
    fn put_back(&mut self, mut owed: Owed) {
        let rows = std::mem::take(&mut owed.rows);
        let Some(known) = self.rows.get_mut(&owed.window) else {
            self.rows.insert(&owed.window, rows);
            self.ranges.push(owed);
            return;
        };
        add_rows(known, rows);
        // Every field by its name: a new one has to be decided on here.
        let Owed {
            window,
            rows: _,
            mut above,
            since,
            next,
            pause,
            reported,
            came_back,
            is_passed,
            tried,
            file,
            found_other,
        } = owed;
        let mut known = self.ranges.iter_mut();
        if let Some(known) = known.find(|known| is_same_range(&known.window, &window)) {
            known.above.append(&mut above);
            known.since = known.since.min(since);
            known.next = known.next.max(next);
            known.pause = known.pause.max(pause);
            known.reported |= reported;
            known.came_back |= came_back;
            known.is_passed |= is_passed;
            known.tried = known.tried.max(tried);
            known.file = known.file.take().or(file);
            known.found_other |= found_other;
        } else {
            // Its rows are known, so it is among the ranges. If it ever is not, it
            // is owed on its own: forgotten, it would not be read again.
            tracing::error!(
                range = %window.range(),
                source = %window.source(),
                "a range that is owed has rows and is not listed; it is listed again and will be read"
            );
            self.ranges.push(Owed {
                window,
                rows: Vec::new(),
                above,
                since,
                next,
                pause,
                reported,
                came_back,
                is_passed,
                tried,
                file,
                found_other,
            });
        }
    }

    /// The file at the path of `owed` was just found to have its content. If this
    /// pass found that of another range with the same bytes of that file, the two
    /// are one, whatever their rows say: `owed` becomes a part of the other. A
    /// range of a short file that grew between two attempts would else be tried
    /// once for each of them.
    ///
    /// Not one whose bytes are known to be others: its file is found by the two
    /// pages, which can be the same. As a part of the other one it would not be
    /// named, and the other one as a part of it would be given up with it.
    fn join(&mut self, owed: &mut Owed) -> bool {
        if self.is_outdated(&owed.window.end) {
            return false;
        }
        let place = ByRange::<()>::place(&owed.window);
        // The first one can be outdated since it was found: a batch of the file that
        // was under way failed, and was of other bytes.
        let first = self.found.get(&place);
        let Some(first) = first.filter(|first| !self.is_outdated(&first.end)) else {
            self.found.insert(place, owed.window.clone());
            return false;
        };
        let known = self.ranges.iter_mut().find(|known| {
            known.window.start == first.start && is_same_end(&known.window.end, &first.end)
        });
        let (Some(known), Some(rows)) = (known, self.rows.get_mut(first)) else {
            return false;
        };
        known.reported |= owed.reported;
        known.above.append(&mut owed.above);
        add_rows(rows, std::mem::take(&mut owed.rows));
        true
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
            if reported {
                self.mark_reported(&window);
            }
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

    /// The caller names and counts `window`, which is owed: a try does not do it
    /// again.
    fn mark_reported(&mut self, window: &RecordedWindow) {
        let known = self.ranges.iter_mut();
        for known in known.filter(|known| is_same_range(&known.window, window)) {
            known.reported = true;
        }
    }

    /// The caller names and counts `window`, which its file does not have any more.
    /// If it is owed, the next try would name it once more: a start owes a range
    /// before it asks the source to take it back ([`Engine::owe_missing_below`]), and
    /// one with nothing at its path is owed until something is. Rows without a listed
    /// range are left alone, unless it is outdated.
    fn forget(&mut self, window: &RecordedWindow) {
        let known = self.ranges.len();
        self.ranges
            .retain(|known| !is_same_range(&known.window, window));
        if self.ranges.len() < known || self.is_outdated(&window.end) {
            self.rows.remove(window);
        }
    }

    /// Whether a part of `window` is archived and the file that it was read from is
    /// kept open: that one has the rest, whatever is at its path. If it cannot be read
    /// just now, it is kept all the same.
    fn has_its_file(&self, window: &RecordedWindow) -> bool {
        let mut known = self.ranges.iter();
        known.any(|known| {
            let of = &known.window;
            let holds = |kept: &KeptFile| kept.file.holds(&of.start, &of.end);
            is_same_range(of, window)
                && known
                    .file
                    .as_ref()
                    .is_some_and(|kept| !matches!(holds(kept), Ok(false)))
        })
    }

    /// The source took `window` back. Remembered until a commit covers it.
    pub(super) fn await_reread(&mut self, window: RecordedWindow, rows: Vec<String>) {
        let earlier = self.handed_back.remove(&window);
        let reported = earlier.is_some_and(|earlier| earlier.reported);
        let owed = Owed::new(window.clone(), rows, Vec::new(), reported);
        self.handed_back.insert(&window, owed);
    }

    /// `window` was read again and failed again, with a row this time.
    pub(super) fn has_a_row(&mut self, window: &RecordedWindow, id: &str) {
        if let Some(owed) = self.handed_back.get_mut(window) {
            add_rows(&mut owed.rows, vec![id.to_owned()]);
        }
        if let Some(closing) = self.closing.get_mut(window) {
            add_rows(&mut closing.rows, vec![id.to_owned()]);
        }
    }

    /// `window`, a range with a row, begins below the byte that this start
    /// resumed its file at. It recognised the file, and what is below that byte
    /// is archived under another name: the first part of the range, or all of it.
    /// Once the file has a committed row under this one, the next start has to
    /// hash it to find that out, and archives those bytes again where that does
    /// not prove it (`FileSource::look_again_at`). Whether the file can be
    /// opened just now does not matter: the row stays open either way.
    pub(super) fn close_when_archived(&mut self, window: &RecordedWindow, rows: Vec<String>) {
        if let Some(closing) = self.closing.get_mut(window) {
            add_rows(&mut closing.rows, rows);
            return;
        }
        let closing = Closing {
            window: window.clone(),
            rows,
            next: Instant::now(),
            gone_since: None,
            said: false,
        };
        self.closing.insert(window, closing);
    }

    /// A pass begins. The other files of the source wait for the rows that are
    /// to be closed too.
    pub(super) fn begin_pass(&mut self, force: bool) {
        self.closing_left = if force {
            self.last_patience
        } else {
            self.closing_patience
        };
    }

    /// Whether the rows of `window` are still to be closed by this engine.
    pub(super) fn closes(&self, window: &RecordedWindow) -> bool {
        self.closing.holds(window)
    }

    /// A batch that ends at `end` was committed: what of its file ends there or
    /// below was read again. But for a range that had other bytes: its file was
    /// written again since, and the next try says so. The ranges that were read
    /// again, whose file was kept for them until now.
    #[must_use]
    pub(super) fn committed(&mut self, end: &ProgressMarker) -> Vec<RecordedWindow> {
        let through = end_position(end);
        self.put_back_others(end);
        let mut archived = Vec::new();
        self.handed_back.retain(|owed| {
            let keep =
                end_position(&owed.window.end) > through || !same_content(&owed.window.end, end);
            if !keep {
                archived.push(owed.window.clone());
            }
            keep
        });
        self.look_at_closing(end);
        archived
    }

    /// More of the file of `of` is archived: maybe all of a range whose rows
    /// are to be closed.
    pub(super) fn look_at_closing(&mut self, of: &ProgressMarker) {
        for closing in self.closing.values_mut() {
            if same_content(&closing.window.end, of) {
                closing.next = Instant::now();
            }
        }
    }

    /// The ranges of `source_type` whose rows may be closed now, the one that
    /// waits longest first: a pass may not get to them all.
    fn closing_due(&self, source_type: &SourceType, force: bool) -> Vec<Closing> {
        let now = Instant::now();
        let due = self.closing.values().filter(|closing| {
            closing.window.start.source_type() == *source_type && (force || closing.next <= now)
        });
        let mut due: Vec<Closing> = due.cloned().collect();
        due.sort_by_key(|closing| closing.next);
        due
    }

    /// How many ranges have rows that this engine is still to close.
    #[cfg(test)]
    pub(super) fn to_close(&self) -> usize {
        self.closing.values().count()
    }

    /// As if a minute had passed for the rows that are to be closed.
    #[cfg(test)]
    pub(super) fn a_minute_later(&mut self) {
        for closing in self.closing.values_mut() {
            closing.next = closing.next.checked_sub(LONGEST_PAUSE).unwrap();
        }
    }

    /// The VERIFIED batch of `window` waits for the object store, and its file
    /// is there but was not handed back. It is read again once it can be, as
    /// long as the batch is open.
    pub(super) fn await_the_file(&mut self, window: RecordedWindow) {
        let rows = window.batch_id.iter().cloned().collect();
        self.push(window, rows, Vec::new(), false);
    }

    /// The batch of `window`, one of `late`, is committed: nothing is owed any
    /// more of its source that the rows of `late` hold, of which this is still
    /// one. The windows taken out, whose file may be kept for them.
    pub(super) fn archived_late(
        &mut self,
        window: &RecordedWindow,
        late: &late::LateRows,
    ) -> Vec<RecordedWindow> {
        let is_held =
            |of: &RecordedWindow| same_content(&of.start, &window.start) && late.holds(of);
        let mut held = Vec::new();
        let mut keep = |owed: &Owed| {
            let keep = !is_held(&owed.window);
            if !keep {
                held.push(owed.window.clone());
            }
            keep
        };
        self.handed_back.retain(&mut keep);
        self.ranges.retain(&mut keep);
        for window in &held {
            self.rows.remove(window);
        }
        held
    }

    /// A range of the content of `window` that starts below it, is not archived,
    /// and is held by no VERIFIED row of `late`.
    pub(super) fn open_below(
        &self,
        window: &RecordedWindow,
        late: &late::LateRows,
    ) -> Option<&RecordedWindow> {
        let from = start_position(&window.start);
        let ranges = self.ranges.iter().chain(self.handed_back.values());
        ranges.map(|owed| &owed.window).find(|of| {
            start_position(&of.start) < from
                && same_content(&of.start, &window.start)
                && !late.holds(of)
        })
    }

    /// Let no pass that is not forced try what is owed so far.
    #[cfg(test)]
    pub(super) fn put_off(&mut self) {
        for owed in &mut self.ranges {
            owed.next += Duration::from_secs(3_600);
        }
    }

    /// Let the next pass try what is owed, however short ago it failed.
    #[cfg(test)]
    pub(super) fn try_now(&mut self) {
        for owed in &mut self.ranges {
            owed.next = Instant::now();
        }
    }

    /// Let the next pass try the ranges of an outdated content first, or last. Each
    /// try that comes to nothing puts its range behind the others, so both happen.
    #[cfg(test)]
    pub(super) fn try_outdated(&mut self, first: bool) {
        let mut ranges = std::mem::take(&mut self.ranges);
        ranges.sort_by_key(|owed| self.is_outdated(&owed.window.end) != first);
        self.ranges = ranges;
    }

    /// Let no pass that is not forced try the first range that is owed.
    #[cfg(test)]
    pub(super) fn put_off_the_first(&mut self) {
        self.ranges[0].next += Duration::from_secs(3_600);
    }

    /// The file that is kept open for the first range in parts.
    #[cfg(test)]
    pub(super) fn kept_file(&mut self) -> &mut RangeFile {
        let mut kept = self.ranges.iter_mut().filter_map(|owed| owed.file.as_mut());
        &mut kept.next().expect("a file is kept").file
    }

    /// Take out what is due of `source_type`, all of it when `force`d. What the
    /// last reads found is kept for the rows of `late` too.
    fn take_due(
        &mut self,
        source_type: &SourceType,
        force: bool,
        late: &late::LateRows,
    ) -> Vec<Owed> {
        let now = Instant::now();
        let mut due = Vec::new();
        let mut left = Vec::new();
        if !self.walks.get_mut().is_empty() {
            let owed = self.ranges.iter().chain(self.handed_back.values());
            let files: std::collections::HashSet<WalkOf> = owed
                .filter_map(|owed| walk_of(&owed.window.start))
                .collect();
            self.walks.get_mut().retain(|of, _| files.contains(of));
        }
        if !self.last_read.is_empty() {
            let owed = self.ranges.iter().chain(self.handed_back.values());
            let windows = owed.map(|owed| &owed.window);
            let windows = windows.chain(self.closing.values().map(|closing| &closing.window));
            let windows = windows.chain(late.windows());
            let ends: std::collections::HashSet<FileEnd> =
                windows.map(|window| file_end(&window.end)).collect();
            self.last_read.retain(|of, _| ends.contains(of));
        }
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

/// Whether the ledger alone shows that a range is archived.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum Archived {
    Yes(Proof),
    No,
    /// Nor does it show that it is not: not every row that could was read
    /// ([`CommittedOver::Part`]).
    NotKnown,
}

impl Archived {
    /// Not known counts as not archived: the range stays open, or is read again.
    pub(super) fn is_yes(&self) -> bool {
        matches!(self, Self::Yes(_))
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
    /// Missing, and whether it is below or above is not known: the newest
    /// committed range of the file was not found yet ([`vtop_state::Newest`]).
    /// Nor are `through` and `resume` then. The range stays owed: handed back,
    /// it would be read from where the file is committed, or read on from it
    /// over all that is archived above.
    unplaced: Vec<(i128, i128)>,
    /// Where the newest committed range ends, and the marker of that point.
    through: i128,
    resume: Option<ProgressMarker>,
    /// Some of it is archived by a VERIFIED row that is not committed yet.
    by_verified: bool,
    /// The file was read again since, up to the same byte, and what it held below
    /// was not the same. So what it holds now is not read for the range.
    is_rewritten: bool,
    /// A batch that holds more of it can be in the ledger, among rows that were
    /// not read.
    is_part: bool,
}

impl Judged {
    fn is_archived(&self) -> bool {
        self.below.is_empty() && self.above.is_empty() && self.unplaced.is_empty()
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

/// Whether more rows end with the range than are read, so that no row was: one of
/// them can be of other bytes, and show that the file was written again. The same
/// answer comes where none of the rows that were read is over the range.
fn none_was_read(committed: &CommittedOver) -> bool {
    matches!(committed, CommittedOver::Part(rows) if rows.is_empty())
}

/// The walk for the file of `marker` alone.
fn walk_of(marker: &ProgressMarker) -> Option<WalkOf> {
    match marker {
        ProgressMarker::File { path, inode, .. }
        | ProgressMarker::SyslogSpool { path, inode, .. } => {
            let inode = inode.unwrap_or_default();
            Some((marker.source_type(), path.clone(), Some(inode)))
        }
        ProgressMarker::Kafka { .. } => None,
    }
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

/// The range of `window`, whose row is `row`, if it has one, and [`failed_at`].
fn shown_of<'a>(
    window: &'a RecordedWindow,
    row: Option<&'a BatchRecord>,
    failed: &'a (String, String),
) -> Shown<'a> {
    Shown {
        start: &window.start,
        end: &window.end,
        digest: row.and_then(|row| row.object_sha256.as_deref()),
        at: (&failed.0, &failed.1),
        is_apart: row.is_some_and(|row| row.resume.is_some()),
    }
}

/// What is known of a row whose range the ledger shows to be archived.
#[derive(Debug)]
pub(super) enum Settled {
    /// Nothing of its file is left to read because of it.
    Yes(Proof),
    /// The range is not archived, or its file may have more.
    No,
    /// Whether it is archived is not known ([`Archived::NotKnown`]). It is treated
    /// as one that is not, and [`say_not_known`] is for where it is read again:
    /// a VERIFIED batch, or the file, can still show that it is archived.
    NotKnown,
    /// The range is archived, but its file cannot be opened now, so nobody can
    /// tell whether it has more.
    Unknown(Proof, std::io::Error),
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

/// A failed range and the rows of its attempts.
pub(super) type Range = (RecordedWindow, Vec<String>);

/// The failed ranges of one file ([`Engine::failed_ranges_of`]).
pub(super) struct FailedRangesOf {
    pub(super) missing: Vec<Range>,
    /// Those that later batches have, as far as their pages tell
    /// ([`Proof::Pages`]).
    by_pages: Vec<Range>,
    /// Why the ledger could not be asked.
    error: Option<VtopError>,
}

/// Whether the source of `window` has yet to read it, or a part of it, again.
pub(super) fn is_read_again(adapter: &dyn SourceAdapter, window: &RecordedWindow) -> bool {
    let reads_it = adapter.read_position(&window.start);
    reads_it.is_some_and(|at| at <= start_position(&window.start))
}

/// Why a row's range is taken for archived.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum Proof {
    /// Committed rows, or VERIFIED ones, hold the bytes that the row read.
    Shown,
    /// Later batches have the range, this one among them, and the same
    /// first page or the same page below the end. The bytes in between are not
    /// known to be the same.
    Pages(String),
}

impl Proof {
    /// The batch that is named where a row is closed and nothing proves that its
    /// range is archived.
    pub(super) fn not_proven_by(&self) -> Option<&str> {
        match self {
            Self::Shown => None,
            Self::Pages(by) => Some(by.as_str()),
        }
    }
}

/// What an operator reads of a range of which only this is known.
pub(super) const IS_PASSED: &str = "is below what its source has committed";

/// What an operator reads of a failed range that is archived: whether that
/// `is_shown`, or only its pages say so.
pub(super) fn is_archived(is_shown: bool) -> &'static str {
    if is_shown {
        "is archived"
    } else {
        "is taken as archived, without proof"
    }
}

/// `rec` was closed for the batch `by`, which has its range as far as the pages of
/// both tell.
pub(super) fn say_without_proof(rec: &BatchRecord, by: &str) {
    let window = RecordedWindow::from_row(rec);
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

/// What follows of [`say_not_known`] for a range that a start hands back or owes.
pub(super) const IS_READ_AGAIN: &str =
    "The engine reads the range again where the file still has it, so it can be in the archive \
     twice";

/// The same for a later try at what a batch had that waited for the object store.
const STAYS_OPEN: &str =
    "Its row stays open, and the next start asks again. If it is not known then either, the range \
     is read again, or named as one that is not read again if its file is gone";

/// Whether the range of `rec` is archived is not known ([`Archived::NotKnown`]), and
/// what `follows` from that.
pub(super) fn say_not_known(rec: &BatchRecord, follows: &str) {
    let window = RecordedWindow::from_row(rec);
    tracing::warn!(
        batch_id = %rec.batch_id,
        source = window.source(),
        range = %window.range(),
        "whether failed range {} of {} is archived is not known: since it failed, more batches \
         of its path were archived than the engine reads to find out, and those it read do not \
         hold all of the range. `vtopctl audit-coverage` reads every batch. {follows}",
        window.range(),
        window.source()
    );
}

/// Whether `row` is open and did not reach VERIFIED.
fn is_failed(row: &BatchRecord) -> bool {
    !row.state.is_terminal() && row.state != BatchState::Verified
}

/// What holds the range of a failed row ([`Engine::is_shown_archived`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Holds {
    Committed,
    /// With a VERIFIED row that waits for the object store ([`late`]). The file
    /// is kept for that one.
    Verified,
}

/// What the ledger shows of the range of a failed row ([`Engine::how_held`]).
enum Held {
    By(Holds, Proof),
    No,
    /// [`Archived::NotKnown`], and no VERIFIED row holds it either.
    NotKnown,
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

/// [`after_a_restart`], from what the ledger answered.
fn after_a_restart_by(answer: &Result<Vec<String>, VtopError>) -> &'static str {
    match answer {
        Ok(rows) => after_a_restart(rows),
        Err(_) => {
            ". The state store could not be read, so whether it has a row of it is not known, nor \
             whether a restart tries again: let the engine run until it has archived the range, or \
             archive it from a copy of the file"
        }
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
    let reached = look(adapter, window).await;
    let is_final = match &reached {
        Some(Reached::Gone) => !was_gone,
        Some(Reached::Other { .. }) => true,
        Some(Reached::Same(_) | Reached::Unopenable(_)) | None => false,
    };
    let files = adapter.as_any_mut().downcast_mut::<FileSource>();
    if !is_final || !files.is_some_and(FileSource::list_names_again) {
        return reached;
    }
    look(adapter, window).await
}

#[cfg(test)]
thread_local! {
    /// How often a file was looked for.
    pub(super) static LOOKS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

async fn look(adapter: &dyn SourceAdapter, window: &RecordedWindow) -> Option<Reached> {
    #[cfg(test)]
    LOOKS.set(LOOKS.get() + 1);
    adapter.reach_range(&window.start, &window.end).await
}

/// Whether it was so before.
pub(super) fn list_names_once(adapter: &mut dyn SourceAdapter, once: bool) -> bool {
    let files = adapter.as_any_mut().downcast_mut::<FileSource>();
    files.is_some_and(|files| files.list_names_once(once))
}

/// The kind of the error that says that the file of a range is another one by now, or
/// was written over ([`Engine::judge_window`]).
const IS_REPLACED: ErrorKind = ErrorKind::InvalidData;

/// Why a row is closed whose range is archived.
const HELD_BY_LATER: &str = "later batches hold its range";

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
    /// for the caller to report and count: it is counted as given up already
    /// ([`Engine::ranges_given_up`]), unless nothing is at its path. A range that was
    /// counted before it was handed back is not for the caller either. `said` when
    /// the same range was owed just now, for another row of it.
    pub(super) async fn owe(
        &mut self,
        adapter: &mut dyn SourceAdapter,
        window: &RecordedWindow,
        above: Vec<RecordedWindow>,
        error: &dyn std::fmt::Display,
        said: bool,
    ) -> bool {
        // It was read since it was handed back, or no batch of it had failed.
        let earlier = self.owed.handed_back.remove(window);
        let was_named = earlier.is_some_and(|earlier| earlier.reported);
        if self.owed.has_its_file(window) {
            let rows = self.rows_of(window).await.unwrap_or_default();
            self.owed.push(window.clone(), rows, above, was_named);
            return true;
        }
        // `None` when the file is found, and nothing is left to be done about it.
        let unreadable = match reach(adapter, window, false).await {
            Some(Reached::Same(_)) => None,
            Some(Reached::Unopenable(why)) => Some(why.to_string()),
            // A re-read of what a VERIFIED batch holds: that one decides.
            _ if self.late.holds(window) => {
                tracing::debug!(
                    source = window.source(),
                    range = %window.range(),
                    "a range that a VERIFIED batch holds cannot be read again; the batch waits for the object store"
                );
                self.release(adapter, window);
                return true;
            }
            Some(Reached::Gone) => {
                self.not_found(adapter, window, above, true).await;
                return was_named;
            }
            Some(Reached::Other { .. }) | None => {
                self.not_found(adapter, window, above, false).await;
                self.count_given_up(&window.start.source_type());
                if was_named {
                    say_given_up(window, &NOT_FOUND);
                }
                return was_named;
            }
        };
        keep_file(adapter, window, false);
        let rows = self.rows_of(window).await;
        let next_start = after_a_restart_by(&rows);
        let rows = rows.unwrap_or_default();
        self.owed.push(window.clone(), rows, above, was_named);
        // What is said of an outdated range the next try says.
        if said || self.owed.is_outdated(&window.end) {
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
        let proof = match self.archived_since(rec).await? {
            Archived::Yes(proof) => proof,
            Archived::No => return Ok(Settled::No),
            Archived::NotKnown => return Ok(Settled::NotKnown),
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
            Some(Reached::Unopenable(why)) => Settled::Unknown(proof, why),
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
        let (proof, why) = match settled {
            Settled::Unknown(proof, why) => (proof, why),
            Settled::Yes(Proof::Pages(by)) => {
                self.retire_without_proof(rec, by, row, summary).await;
                return;
            }
            Settled::Yes(Proof::Shown) | Settled::No | Settled::NotKnown => {
                self.retire_passed(rec, HELD_BY_LATER, row, summary).await;
                return;
            }
        };
        let archived = is_archived(*proof == Proof::Shown);
        tracing::warn!(
            batch_id = %rec.batch_id,
            source = window.source(),
            range = %window.range(),
            reason = %why,
            "failed range {} of {} {archived}, but its file cannot be opened now: {why}. Whether \
             all that was written above the range was read is not known. The next start looks \
             again: make the file readable before it",
            window.range(),
            window.source()
        );
        spans::decide(row, "archived_file_not_opened");
        summary.still_pending += 1;
    }

    /// Recovery: close `rec` for the batch `by`, which has its range and its two
    /// pages, and say so: in the log now, and in the row for the audit, which would
    /// else take the range for archived.
    pub(super) async fn retire_without_proof(
        &mut self,
        rec: &BatchRecord,
        by: &str,
        row: &tracing::Span,
        summary: &mut RecoverySummary,
    ) {
        if self.retire(rec, Some(by), row, summary).await {
            say_without_proof(rec, by);
        }
    }

    /// Recovery looks for the files of many rows one after the other: list the
    /// names they may have once, or no more.
    pub(super) fn list_names_once(&mut self, once: bool) {
        for adapter in self.adapters.values_mut() {
            list_names_once(adapter.as_mut(), once);
        }
    }

    /// The open row of an earlier batch that only the VERIFIED row `rec` shows to be
    /// of other bytes, once `copy` has committed the range of `rec`
    /// ([`OwedRanges::shows_another`]): `copy` has no digest, as a range has none
    /// that was read again below what is committed, or after more reads than the
    /// source keeps the digests of, and the next start would close the earlier row
    /// for it. `None` when
    /// `copy` is older than `rec`: a start does not count it for `rec`, and
    /// would read the range again.
    pub(super) async fn shown_only_by(
        &self,
        rec: &BatchRecord,
        copy: &BatchRecord,
    ) -> Result<Option<BatchRecord>, VtopError> {
        let written = |row: &BatchRecord| (row.created_at.clone(), row.batch_id.clone());
        let end = &rec.progress_end;
        if end.prefix_digest().is_none()
            || copy.progress_end.prefix_digest().is_some()
            || written(copy) <= written(rec)
        {
            return Ok(None);
        }
        let open = self
            .store
            .list_incomplete_batches_of(rec.source_type.clone())
            .await?;
        Ok(open.into_iter().find(|row| {
            let failed = (row.created_at.as_str(), row.batch_id.as_str());
            found_other_bytes(rec, &row.progress_end, failed)
        }))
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
    ///
    /// But once a later read of the range, archived or failed, had another digest,
    /// neither the pages nor the birth time count any more: the file was written
    /// again. The same digest at the same end does, and the same object always:
    /// it has the bytes of the range and no others.
    ///
    /// Every row that was written after it and ends where it ends is among those
    /// that are read, or no row at all is ([`CommittedOver`]): a later read of other
    /// bytes is not overlooked.
    pub(super) async fn archived_since(&self, rec: &BatchRecord) -> Result<Archived, VtopError> {
        let committed = self.committed_over(rec).await?;
        Ok(committed.map_or(Archived::No, |committed| self.archived_by(rec, &committed)))
    }

    /// The same with `verified` ones, which are not committed yet, by the rule of
    /// [`is_held_by`].
    pub(super) async fn archived_with(
        &self,
        rec: &BatchRecord,
        verified: &[BatchRecord],
    ) -> Result<Archived, VtopError> {
        let Some(committed) = self.committed_over(rec).await? else {
            return Ok(Archived::No);
        };
        let alone = self.archived_by(rec, &committed);
        if verified.is_empty() || matches!(alone, Archived::Yes(Proof::Shown)) {
            return Ok(alone);
        }
        let of = Shown::of(rec);
        let rows = || committed.found().iter().chain(verified);
        // The pages of the VERIFIED ones are not enough where a committed row of other
        // bytes can have been left out.
        let is_rewritten = none_was_read(&committed)
            || self.owed.is_outdated(&rec.progress_end)
            || rows().any(|row| found_other_bytes(row, &rec.progress_end, of.at));
        let rows = rows().filter(|row| row.batch_id != rec.batch_id);
        let rows = rows.map(|row| (row, Shown::of(row)));
        // An older one counts only while it waits. Once it is committed, the file can
        // have been written anew with the lines it had.
        let rows = rows.filter(|(row, by)| by.at > of.at || row.state == BatchState::Verified);
        let by: Vec<Shown<'_>> = rows.map(|(_, by)| by).collect();
        Ok(match (is_held_by(of, &by, is_rewritten), alone) {
            // What the committed ones show without the VERIFIED ones stays.
            (Some(Proof::Pages(_)) | None, Archived::Yes(proof)) => Archived::Yes(proof),
            (Some(proof), _) => Archived::Yes(proof),
            (None, alone) => alone,
        })
    }

    /// Whether committed rows that were written after `rec` hold its range and are
    /// proven to have its bytes. Neither the pages nor the birth time of the file
    /// are enough ([`Shown::is_proven_by`]). `false` as well where not every row was
    /// read and those that were do not show it.
    pub(super) async fn proven_archived_since(&self, rec: &BatchRecord) -> Result<bool, VtopError> {
        let Some(committed) = self.committed_over(rec).await? else {
            return Ok(false);
        };
        let of = Shown::of(rec);
        let rows = committed.found().iter().map(Shown::of);
        let by: Vec<Shown<'_>> = rows.filter(|by| by.at > of.at).collect();
        Ok(is_held_by(of, &by, true).is_some())
    }

    /// The committed rows of the inode of `rec` that have some of its range. `None`
    /// for a partition, and for a row that names no inode.
    async fn committed_over(&self, rec: &BatchRecord) -> Result<Option<CommittedOver>, VtopError> {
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
        }) = &rec.progress_start
        else {
            return Ok(None);
        };
        let of = Shown::of(rec);
        let to = u64::try_from(end_position(&rec.progress_end)).unwrap_or_default();
        let committed = self
            .store
            .committed_over(
                rec.source_type.clone(),
                path,
                *inode,
                *start_byte..to,
                of.at,
            )
            .await?;
        Ok(Some(committed))
    }

    /// The rule of [`Self::archived_since`], for the rows `committed`.
    fn archived_by(&self, rec: &BatchRecord, committed: &CommittedOver) -> Archived {
        let end = &rec.progress_end;
        let range = (start_position(&rec.progress_start), end_position(end));
        let unsigned = |at: i128| u64::try_from(at).unwrap_or_default();
        let Some(bytes) = Evidence::of(rec, unsigned(range.0), unsigned(range.1)) else {
            return Archived::No;
        };
        let failed = (rec.created_at.as_str(), rec.batch_id.as_str());
        let mut rows = committed.found().iter();
        let is_rewritten =
            self.owed.is_outdated(end) || rows.any(|row| found_other_bytes(row, end, failed));
        let tail = end.tail_fingerprint();
        // What no row holds that proves to be of the same bytes.
        let mut not_shown = vec![range];
        let mut later = Vec::new();
        for row in committed.found() {
            let of = (
                start_position(&row.progress_start),
                end_position(&row.progress_end),
            );
            if (&row.created_at, &row.batch_id) <= (&rec.created_at, &rec.batch_id) {
                continue;
            }
            let Some(evidence) = Evidence::of(row, unsigned(of.0), unsigned(of.1)) else {
                continue;
            };
            let same_digest = of.1 == range.1 && has_same_bytes(end, &row.progress_end);
            if is_rewritten && !same_digest && !bytes.same_object(&evidence) {
                continue;
            }
            match bytes.same_bytes(&evidence) {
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
                same_birth: bytes.same_birth(&evidence),
                same_start: pages.and_then(|(then, now)| now.same_content(then)) == Some(true),
                same_end: of.1 == range.1
                    && tail.is_some()
                    && row.progress_end.tail_fingerprint() == tail,
            });
        }
        let is_spool = tail.is_none();
        let of_one_file = later.iter().filter(|row| row.same_birth == Some(true));
        if not_shown.is_empty() || by_pages(of_one_file, range, is_spool).is_some() {
            return Archived::Yes(Proof::Shown);
        }
        let maybe = later.iter().filter(|row| row.same_birth != Some(false));
        match by_pages(maybe, range, is_spool) {
            Some(by) => Archived::Yes(Proof::Pages(by.to_owned())),
            None if matches!(committed, CommittedOver::Part(_)) => Archived::NotKnown,
            None => Archived::No,
        }
    }

    /// Recovery: `rec`'s source is committed past it. Retired when committed
    /// or VERIFIED batches hold all of it, or when its row cannot say which
    /// file it is of; owed otherwise. An error is the ledger's.
    pub(super) async fn recover_passed(
        &mut self,
        rec: &BatchRecord,
        settled: &Settled,
        row: &tracing::Span,
        verified: &[BatchRecord],
        summary: &mut RecoverySummary,
    ) -> Result<(), VtopError> {
        let window = RecordedWindow::from_row(rec);
        let judged = match self.judge_window(&window, verified).await? {
            None => Err("its source has committed past it, and its row does not say of which file"),
            Some(Ok(judged)) if judged.is_archived() => Err(HELD_BY_LATER),
            Some(judged) => Ok(judged),
        };
        let judged = match judged {
            Ok(judged) => judged,
            Err(why) => {
                self.retire_passed(rec, why, row, summary).await;
                self.release_file_of(&window);
                return Ok(());
            }
        };
        // The decision first, as for any range to be read again.
        let is_closed_here = self.closes_when_archived(rec);
        let write = async {
            let id = &rec.batch_id;
            self.store.mark_failed(id, reason_to_replay(rec)).await?;
            if is_closed_here {
                return Ok(());
            }
            let patch = BatchPatch::default();
            self.store
                .update_batch_state(id, BatchState::ReplayRequired, &patch)
                .await
        };
        if let Err(e) = write.await {
            tracing::error!(
                batch_id = %rec.batch_id,
                error = %e,
                "recovery could not record the replay decision for batch {}, range {} of {}: {e}. \
                 The range is not archived, and this process leaves it; the next start decides \
                 again. Check the state store, and keep the file",
                rec.batch_id,
                window.range(),
                window.source()
            );
            spans::decide_error(row, "owed_ledger_write_failed");
            count_held(rec, "ledger_write_failed");
            summary.still_pending += 1;
            summary.undecided.push(rec.source_type.clone());
            return Ok(());
        }
        if let Some(mx) = telemetry::metrics() {
            let (tenant, format) = (rec.tenant.as_str(), rec.format.extension());
            let labels = [tenant, rec.source_type.as_str(), format];
            mx.replay_required_total.with_label_values(&labels).inc();
            let state = if is_closed_here {
                BatchState::Failed.as_str()
            } else {
                BatchState::ReplayRequired.as_str()
            };
            mx.batches_total
                .with_label_values(&[labels[0], labels[1], labels[2], state])
                .inc();
        }
        summary.replay_required += 1;
        spans::decide(row, "owed");
        // One whose file was written again is not read for it. The first try names it.
        let is_rewritten = matches!(&judged, Ok(judged) if judged.is_rewritten);
        if matches!(settled, Settled::NotKnown) && !is_rewritten {
            say_not_known(rec, IS_READ_AGAIN);
        }
        match judged {
            // For another attempt at it.
            _ if self.owed.holds(&window) => {}
            // It is not read again. The first try names it.
            Ok(judged) if judged.is_rewritten => {}
            Ok(judged) => self.say_missing(&window, &judged),
            // Nor is it tried again for as long as that is there.
            Err(e) if e.kind() == IS_REPLACED => {}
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
    /// below what is committed of its file is owed. The answer is the first
    /// missing byte that the hand-back has to read, if there is one
    /// ([`Self::owe_what_is_passed`]).
    pub(super) async fn owe_missing_below(
        &mut self,
        window: &RecordedWindow,
        verified: &[BatchRecord],
    ) -> Result<Option<i128>, VtopError> {
        if !is_judged(&window.start.source_type()) {
            return Ok(None);
        }
        // Its file is read again, but not for this range: the first try names it.
        if self.owed.is_outdated(&window.end) {
            let rows = window.batch_id.iter().cloned().collect();
            self.owed.push(window.clone(), rows, Vec::new(), false);
            return Ok(None);
        }
        // One that cannot be judged now is refused by the hand-back too, or
        // handed back whole.
        let judged = match self.judge_window(window, verified).await? {
            None => return Ok(None),
            Some(Err(_)) => return Ok(Some(start_position(&window.start))),
            Some(Ok(judged)) => judged,
        };
        if judged.below.is_empty() && judged.unplaced.is_empty() {
            return Ok(judged.above.first().map(|(from, _)| *from));
        }
        if !judged.is_rewritten && !self.owed.holds(window) {
            self.say_missing(window, &judged);
        }
        let rows = window.batch_id.iter().cloned().collect();
        self.owed.push(window.clone(), rows, Vec::new(), false);
        Ok(None)
    }

    /// Recovery, after the rewinds: `window` was handed back, and `first` is the
    /// first byte of it that no batch had when it was judged. If its source reads
    /// on above that byte, something is committed that the judgement did not see:
    /// a second engine on the ledger (an older one whose lease still runs, or a
    /// host that took over) commits a batch that was created before the newest
    /// rows of the path, after the search passed its place. What is still missing
    /// is owed. So is the range when its source does not say where it reads on.
    pub(super) async fn owe_what_is_passed(
        &mut self,
        window: &RecordedWindow,
        first: i128,
        verified: &[BatchRecord],
    ) -> Result<(), VtopError> {
        let Some(adapter) = self.adapters.get(&window.start.source_type()) else {
            return Ok(());
        };
        if self.owed.holds(window) {
            return Ok(());
        }
        match adapter.read_position(&window.start) {
            Some(at) if at <= first => return Ok(()),
            // The first pass looks again.
            None => {}
            Some(_) => match self.judge_window(window, verified).await? {
                None => return Ok(()),
                Some(Ok(judged)) if judged.is_archived() => return Ok(()),
                Some(Ok(mut judged)) if !judged.is_rewritten => {
                    // No hand-back reads that either.
                    judged.below.append(&mut judged.above);
                    self.say_missing(window, &judged);
                }
                Some(_) => {}
            },
        }
        let rows = window.batch_id.iter().cloned().collect();
        self.owed.push(window.clone(), rows, Vec::new(), false);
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
        let because = |kind, why: &'static str| Ok(Some(Err(std::io::Error::new(kind, why))));
        let file = match adapter.reach_range(&window.start, &window.end).await {
            None => return Ok(None),
            Some(Reached::Same(file)) => file,
            Some(Reached::Unopenable(e)) => return Ok(Some(Err(e))),
            Some(Reached::Gone) => return because(ErrorKind::Other, "nothing is at its path"),
            Some(Reached::Other { .. }) => {
                return because(
                    IS_REPLACED,
                    "another file, or other content, is at its path",
                )
            }
        };
        let row = match &window.batch_id {
            Some(id) => self.store.get_batch(id).await?,
            None => None,
        };
        let failed = failed_at(window, row.as_ref());
        let of = shown_of(window, row.as_ref(), &failed);
        let judged = self.judge(&file, of, verified, Placing::ToTheEnd);
        Ok(Some(judged.await?))
    }

    /// Recovery: whether this engine closes the row `rec` itself once its range
    /// is archived. It is on the list for that from here on
    /// ([`OwedRanges::close_when_archived`]), whatever the ledger answers next: a
    /// row that is left open can cost a duplicate at the next start.
    pub(super) fn closes_when_archived(&mut self, rec: &BatchRecord) -> bool {
        let closes = self.resumes_above(rec);
        if closes {
            let rows = vec![rec.batch_id.clone()];
            let window = RecordedWindow::from_row(rec);
            self.owed.close_when_archived(&window, rows);
        }
        closes
    }

    /// Whether this start resumed the file of `rec` above the first byte of its
    /// range ([`FileSource::resumed_above`]).
    pub(super) fn resumes_above(&mut self, rec: &BatchRecord) -> bool {
        let adapter = self.adapters.get_mut(&rec.source_type);
        let files = adapter.and_then(|a| a.as_any_mut().downcast_mut::<FileSource>());
        files.is_some_and(|files| files.resumed_above(&rec.progress_start))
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
    /// later write of the batch did. After an error the range is owed without a
    /// row: it stays in its file, and the next start reads it again at worst.
    pub(super) async fn rows_of(&self, window: &RecordedWindow) -> Result<Vec<String>, VtopError> {
        if let Some(id) = &window.batch_id {
            return Ok(vec![id.clone()]);
        }
        let place = ByRange::<()>::place(window);
        let source_type = window.start.source_type();
        let rows = self.store.list_incomplete_batches_of(source_type).await?;
        let rows = rows.into_iter().filter(|row| {
            row.source_name == window.source()
                && ByRange::<()>::place(&RecordedWindow::from_row(row)) == place
                && is_same_end(&row.progress_end, &window.end)
        });
        Ok(rows.map(|row| row.batch_id).collect())
    }

    /// The ranges read from the file `path` that failed and are not archived,
    /// each once, with its rows: those with a row that is still open, and those
    /// of [`OwedRanges::handed_back`], the ledger's error or not.
    pub(super) async fn failed_ranges_of(
        &self,
        source_type: &SourceType,
        path: &str,
    ) -> FailedRangesOf {
        let mut found = ByRange::<Range>::default();
        let mut by_pages = ByRange::<Range>::default();
        for owed in self.owed.handed_back.values() {
            if owed.window.start.source_type() == *source_type && owed.window.source() == path {
                found.insert(&owed.window, (owed.window.clone(), owed.rows.clone()));
            }
        }
        let all = |found: &ByRange<Range>| found.values().cloned().collect::<Vec<Range>>();
        // The hand-back was accepted, so most rows are REPLAY_REQUIRED by now.
        let of_source = self.store.list_incomplete_batches_of(source_type.clone());
        let rows = match of_source.await {
            Ok(rows) => rows,
            Err(e) => {
                return FailedRangesOf {
                    missing: all(&found),
                    by_pages: Vec::new(),
                    error: Some(e),
                }
            }
        };
        for row in rows {
            if row.source_name != path
                || !matches!(row.state, BatchState::Failed | BatchState::ReplayRequired)
            {
                continue;
            }
            // One that was read again is open until the next start. An error of
            // the ledger is no reason to leave the range out.
            let proof = match self.archived_since(&row).await {
                Ok(Archived::Yes(proof)) => Some(proof),
                Ok(Archived::No | Archived::NotKnown) | Err(_) => None,
            };
            let archived = proof.is_some();
            let window = RecordedWindow::from_row(&row);
            if matches!(proof, Some(Proof::Pages(_))) {
                let id = row.batch_id.clone();
                match by_pages.get_mut(&window) {
                    Some((_, rows)) => add_rows(rows, vec![id]),
                    None => by_pages.insert(&window.clone(), (window.clone(), vec![id])),
                }
            }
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
        let mut by_pages = all(&by_pages);
        by_pages.retain(|(window, _)| !found.holds(window));
        FailedRangesOf {
            missing: all(&found),
            by_pages,
            error: None,
        }
    }

    /// The re-read of failed ranges of the file `path` stopped on an error,
    /// and the source will not go on with it: owe those that are not read
    /// again otherwise. Reported as before where the file is another one.
    pub(super) async fn owe_refused_reread(&mut self, adapter: &mut dyn SourceAdapter, path: &str) {
        let source_type = adapter.source_type();
        let ranges = self.failed_ranges_of(&source_type, path).await;
        if let Some(e) = &ranges.error {
            tracing::warn!(path, error = %e, "could not look up the failed ranges of a file whose re-read stopped; the next start reads them again");
        }
        let (mut owed, mut said) = (false, false);
        // Ranges that a VERIFIED batch holds, which waits for the object store,
        // and ones that the source says it reads on from, which none holds.
        let (mut held, mut read_on) = (false, false);
        // Nothing that failed is open. What was handed back is what such batches
        // hold: the rows of the tries at it are closed.
        if ranges.missing.is_empty() && ranges.by_pages.is_empty() && ranges.error.is_none() {
            held = self.late.of(&source_type).any(|of| of.source() == path);
        }
        // Given up now: counted before, or not.
        let (mut counted, mut uncounted) = (false, false);
        let mut next_start = after_a_restart(&[String::new()]);
        for (window, rows) in ranges.missing {
            if is_read_again(adapter, &window) {
                if self.late.holds(&window) {
                    held = true;
                } else {
                    read_on = true;
                }
                continue;
            }
            // The source does not read it, so no pass is to name it for that.
            self.forget_recorded(&window);
            let found = if rows.is_empty() {
                self.rows_of(&window).await
            } else {
                Ok(rows)
            };
            let of_a_restart = after_a_restart_by(&found);
            let rows = found.unwrap_or_default();
            if self.owed.holds(&window) {
                self.owed.push(window, rows, Vec::new(), false);
                (owed, said) = (true, true);
                continue;
            }
            match reach(adapter, &window, false).await {
                Some(Reached::Same(_) | Reached::Unopenable(_)) => {
                    keep_file(adapter, &window, false);
                    if rows.is_empty() {
                        next_start = of_a_restart;
                    }
                    let earlier = self.owed.handed_back.get_mut(&window);
                    said |= earlier.is_some_and(|earlier| earlier.came_back);
                    self.owed.push(window, rows, Vec::new(), false);
                    owed = true;
                }
                _ if self.late.holds(&window) => {
                    self.owed.handed_back.remove(&window);
                    // Its file is kept for that batch.
                    self.release(adapter, &window);
                    held = true;
                }
                _ => {
                    keep_file(adapter, &window, true);
                    self.count_given_up(&source_type);
                    let earlier = self.owed.handed_back.remove(&window);
                    if earlier.is_some_and(|earlier| earlier.reported) {
                        say_given_up(&window, &NOT_FOUND);
                        counted = true;
                    } else {
                        uncounted = true;
                    }
                }
            }
        }
        for (window, rows) in ranges.by_pages {
            if is_read_again(adapter, &window) || self.owed.holds(&window) {
                continue;
            }
            self.forget_recorded(&window);
            // The file proves what the rows cannot. A try reads the range only if
            // it is not archived.
            if let Some(Reached::Same(_)) = reach(adapter, &window, false).await {
                keep_file(adapter, &window, false);
                self.owed.push(window, rows, Vec::new(), false);
                owed = true;
                continue;
            }
            tracing::warn!(
                source_type = %source_type,
                source = path,
                range = %window.range(),
                "failed range {} of {path} is taken as archived, without proof: later batches of \
                 the same path and inode number have it, and its file is not found, or cannot be \
                 read now. Once the source is past the range, a start closes the row of the failed \
                 batch without looking for the file again, and `vtopctl audit-coverage` lists the \
                 range as undecided from then on. Look for the lines of the range in the objects \
                 of those later batches. If they are missing there, the range is lost, unless the \
                 file or a copy of it still has them",
                window.range()
            );
        }
        if owed && !said {
            tracing::warn!(
                path,
                "the failed ranges of {path} are not given up: the engine tries again, at least \
                 once a minute{next_start}"
            );
        }
        if uncounted || !(owed || counted || (held && !read_on)) {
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
        // Those that are archived by their pages are looked at once the source
        // gives up: an error would call them "not archived".
        let ranges = self.failed_ranges_of(&source_type, path).await.missing;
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
    /// that has neither, or of which that cannot be told.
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
        let (mut rows, mut unread) = (Vec::new(), None);
        for source_type in [SourceType::File, SourceType::SyslogSpool] {
            let mut types = left.iter().map(|owed| owed.window.start.source_type());
            if types.any(|of| of == source_type) {
                match self.store.list_incomplete_batches_of(source_type).await {
                    Ok(open) => rows.extend(open),
                    Err(e) => unread = Some(e),
                }
            }
        }
        let has_no_row = match unread {
            None => "the state store has no row of it".to_owned(),
            Some(e) => format!("the state store could not be read for a row of it ({e})"),
        };
        for owed in left {
            let window = &owed.window;
            let source_type = window.start.source_type();
            // A row is of what the file held later, and that is what the next
            // start reads.
            if self.owed.is_outdated(&window.end) {
                self.report_owed(owed, &WRITTEN_AGAIN);
                continue;
            }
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
                "range {} of {} failed and is not archived, and {has_no_row}: \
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
        let missing = judged.below.iter().chain(&judged.unplaced);
        let bytes: i128 = missing.map(|(from, to)| to - from).sum();
        if judged.is_part {
            tracing::warn!(
                source_type = %window.start.source_type(),
                source = window.source(),
                range = %window.range(),
                bytes = i64::try_from(bytes).unwrap_or(i64::MAX),
                "{bytes} bytes of range {} of {} are in none of the archived batches that were \
                 looked at, and the path has more of them than that. The engine reads the bytes \
                 again and archives them, perhaps a second time, and tries again if that fails. \
                 Keep the file until then",
                window.range(),
                window.source()
            );
            return;
        }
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

    /// Which part of the range `of` of `file` is not archived. A row counts as
    /// archiving it when it was written after it, or is VERIFIED
    /// ([`Shown::is_followed_by`]), and `file` proves it: a row of an earlier
    /// content of the same inode shows nothing about this one. Nor does any after
    /// a read that found other bytes up to the same end, unless its digest shows
    /// that these were there again.
    /// `verified` are rows whose objects are verified and not committed yet, of any
    /// file: `file` holds none of another path or inode.
    ///
    /// The outer error is the ledger's; the inner one says that the file could
    /// not be read to find out.
    async fn judge(
        &self,
        file: &RangeFile,
        of: Shown<'_>,
        verified: &[BatchRecord],
        placing: Placing,
    ) -> Result<std::io::Result<Judged>, VtopError> {
        let (start, end) = (of.start, of.end);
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
                of.at,
            )
            .await?;
        let mut rows = committed.found().iter().chain(verified);
        let mut judged = Judged {
            is_rewritten: self.owed.is_outdated(end)
                || rows.any(|row| found_other_bytes(row, end, of.at)),
            is_part: matches!(committed, CommittedOver::Part(_)),
            ..Judged::default()
        };
        let resumed = match file.resumed() {
            Ok(resumed) => resumed,
            Err(e) => return Ok(Err(e)),
        };
        let mut missing = vec![range];
        // What a start recognised is archived under the path it had before.
        if let Some(at) = resumed {
            missing = without(&missing, (0, end_position(at)));
        }
        for (rows, is_committed) in [(committed.found(), true), (verified, false)] {
            for row in rows {
                if missing.is_empty() || !of.is_followed_by(row) {
                    continue;
                }
                let by = (&row.progress_start, &row.progress_end);
                let is_at_end = end_position(by.1) == range.1;
                let needs_proof = judged.is_rewritten || none_was_read(&committed);
                if needs_proof && !(is_at_end && has_same_bytes(by.1, end)) {
                    continue;
                }
                let left = without(&missing, (start_position(by.0), end_position(by.1)));
                if left == missing {
                    continue;
                }
                match file.holds(by.0, by.1) {
                    Ok(true) => {
                        missing = left;
                        judged.by_verified |= !is_committed;
                    }
                    Ok(false) => {}
                    Err(e) => return Ok(Err(e)),
                }
            }
        }
        if missing.is_empty() {
            return Ok(Ok(judged));
        }
        let newest = match placing {
            Placing::No => Newest::NotKnown,
            _ => self.newest_of_file(start, placing).await?,
        };
        let newest = match newest {
            Newest::Is(rows) => rows,
            Newest::Absent => Vec::new(),
            Newest::NotKnown => {
                judged.unplaced = missing;
                return Ok(Ok(judged));
            }
        };
        for row in &newest {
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
        if let (None, Some(at)) = (&judged.resume, resumed) {
            judged.through = end_position(at);
            judged.resume = Some(at.clone());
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

    /// The newest committed row of the file that `marker` is of.
    async fn newest_of_file(
        &self,
        marker: &ProgressMarker,
        placing: Placing,
    ) -> Result<Newest, VtopError> {
        let Some((source_type, path, Some(inode))) = walk_of(marker) else {
            return Ok(Newest::Absent);
        };
        let (of, until, new_walk) = match placing {
            Placing::Until(until) => (Some(inode), Some(until), PathWalk::of_file(inode)),
            _ => (None, None, PathWalk::of_all_files()),
        };
        let mut walks = self.owed.walks.lock().await;
        let key = (source_type.clone(), path.clone(), of);
        let is_first = !walks.contains_key(&key);
        let new_walk = new_walk.in_pages_of(self.owed.rows_of_a_page);
        let walk = walks.entry(key).or_insert(new_walk);
        let store = self.store.as_ref();
        let newest = walk.newest_of_file(store, &source_type, &path, inode, until);
        let newest = newest.await?;
        let says = is_first && matches!(newest, Newest::NotKnown);
        if says && self.key_notices.admit("newest_not_found", &path).is_some() {
            tracing::info!(
                source = %path,
                inode,
                "the last committed batch of a file with a failed range was not found yet: the \
                 state store has very many batches of other files at its path. The range is not \
                 given up; the search goes on"
            );
        }
        Ok(newest)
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
        // For the rows to be closed as well: many of them can be of files that
        // are not at their paths. No file is taken for gone, or for another one,
        // by names that were listed before ([`reach`]).
        list_names_once(adapter, true);
        Box::pin(self.close_archived_again(adapter, source_type, force)).await;
        let due = self.owed.take_due(source_type, force, &self.late);
        if due.is_empty() {
            list_names_once(adapter, false);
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
        self.owed.found.clear();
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
            // A part of it that is archived shows that it gets on as well.
            let gets_on = matches!(tried, Tried::Done | Tried::HandedBack);
            if force && (gets_on || Some(owed.since) > owed.tried) {
                until = Instant::now() + patience;
            }
            match tried {
                Tried::Done => {}
                Tried::HandedBack => {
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
        Box::pin(self.close_archived_again(adapter, source_type, false)).await;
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

    /// Close the rows of the ranges of [`OwedRanges::close_when_archived`] that
    /// are archived by now. One that is not, or whose file cannot be read, is
    /// looked at again after the next commit of its file, or a minute later. A
    /// row that stays open can cost a duplicate at the next start.
    ///
    /// The pass waits for this, so it ends when the time of the pass for it is
    /// over, or when the ledger does not answer. In a forced pass, after which
    /// none may follow, that time starts again with each range that is done.
    pub(super) async fn close_archived_again(
        &mut self,
        adapter: &mut dyn SourceAdapter,
        source_type: &SourceType,
        force: bool,
    ) {
        let mut due = self.owed.closing_due(source_type, force).into_iter();
        while !self.owed.closing_left.is_zero() {
            let Some(mut closing) = due.next() else {
                return;
            };
            let began = Instant::now();
            let looked = self.close_if_archived(adapter, &mut closing).await;
            let left = &mut self.owed.closing_left;
            *left = left.saturating_sub(began.elapsed());
            let window = closing.window.clone();
            let later = Instant::now() + LONGEST_PAUSE;
            match looked {
                Ok(true) => {
                    self.owed.closing.remove(&window);
                    if force {
                        self.owed.begin_pass(force);
                    }
                }
                Ok(false) => {
                    closing.next = later;
                    self.owed.closing.insert(&window, closing);
                }
                Err(e) => {
                    tracing::debug!(
                        source = window.source(),
                        range = %window.range(),
                        error = %e,
                        "the state store does not answer for the row of a failed range; the rows \
                         still to be closed are looked at again in a minute"
                    );
                    // It comes after those that were not asked for.
                    for mut closing in due.by_ref() {
                        closing.next = later;
                        let window = closing.window.clone();
                        self.owed.closing.insert(&window, closing);
                    }
                    closing.next = later + FIRST_PAUSE;
                    self.owed.closing.insert(&window, closing);
                }
            }
        }
    }

    /// Whether nothing is left to do for the rows of `closing`: they are closed
    /// now, or are not this engine's any more, or their file is gone for good.
    /// The ledger is asked first, which knows more than a file that is gone, and
    /// then the file. The error is the ledger's.
    async fn close_if_archived(
        &self,
        adapter: &mut dyn SourceAdapter,
        closing: &mut Closing,
    ) -> Result<bool, VtopError> {
        let window = closing.window.clone();
        let rows = self.attempts(&closing.rows).await?;
        if let Some(holds) = self.is_shown_archived(&rows).await? {
            self.close_rows(&window, &rows, None, closing).await?;
            if holds == Holds::Committed {
                self.release(adapter, &window);
            }
            return Ok(true);
        }
        let gone_for = closing.gone_since.map(|since| since.elapsed());
        let was_gone = gone_for.is_some_and(|gone_for| gone_for < self.owed.gone_for);
        let file = match reach(adapter, &window, was_gone).await {
            Some(Reached::Same(file)) => file,
            Some(Reached::Unopenable(_)) => {
                closing.gone_since = None;
                return Ok(false);
            }
            Some(Reached::Gone) => {
                let since = *closing.gone_since.get_or_insert_with(Instant::now);
                return Ok(since.elapsed() >= self.owed.gone_for);
            }
            Some(Reached::Other { .. }) | None => return Ok(true),
        };
        closing.gone_since = None;
        let failed = failed_at(&window, rows.last());
        let of = shown_of(&window, rows.last(), &failed);
        let judged = self.judge(&file, of, &[], Placing::No);
        match judged.await? {
            Ok(judged) if judged.is_archived() => {}
            // The rows stay open where the file was written again since: the
            // next start names the range.
            Ok(judged) => return Ok(judged.is_rewritten),
            Err(e) => {
                tracing::debug!(
                    source = window.source(),
                    range = %window.range(),
                    error = %e,
                    "whether a failed range is archived could not be read from its file yet"
                );
                return Ok(false);
            }
        }
        self.close_rows(&window, &rows, None, closing).await?;
        // `delete_after_commit` recognises no file under a new name, so it has
        // no part in this. What says that the file is still needed is taken back
        // only here, where all of the range is archived.
        self.release(adapter, &window);
        Ok(true)
    }

    /// `rec` waited for the object store, is good and is about to be committed.
    /// Close the later tries that it holds first, alone or with others that wait:
    /// once it is committed, it is an older row that shows nothing of them
    /// ([`super::shown`]), and the next start would call their ranges lost. One
    /// that only the pages say it of is marked, as at a start. Those that it does
    /// not hold stay open. The ranges whose rows were closed. An
    /// error is the ledger's, and then `rec` has to wait.
    pub(super) async fn close_tries_held_by(
        &mut self,
        rec: &BatchRecord,
    ) -> Result<Vec<RecordedWindow>, VtopError> {
        let ids = self.late.tries_over(rec);
        let mut closed = Vec::new();
        if ids.is_empty() {
            return Ok(closed);
        }
        let tries = self.store.batches_by_ids(&ids).await?;
        for row in tries.iter().filter(|row| is_failed(row)) {
            let rows = std::slice::from_ref(row);
            let not_proven_by = match self.how_held(row).await? {
                Held::By(_, Proof::Shown) => None,
                Held::By(Holds::Verified, Proof::Pages(by)) => Some(by),
                // The committed ones show as much of it afterwards.
                Held::By(Holds::Committed, Proof::Pages(_)) | Held::No => continue,
                Held::NotKnown => {
                    say_not_known(row, STAYS_OPEN);
                    continue;
                }
            };
            let window = RecordedWindow::from_row(row);
            self.owed
                .close_when_archived(&window, vec![row.batch_id.clone()]);
            let Some(mut closing) = self.owed.closing.remove(&window) else {
                continue;
            };
            let result = self
                .close_rows(&window, rows, not_proven_by.as_deref(), &mut closing)
                .await;
            if result.is_ok() {
                closing.rows.retain(|id| *id != row.batch_id);
            }
            if !closing.rows.is_empty() {
                self.owed.closing.insert(&window, closing);
            }
            result?;
            closed.push(window);
        }
        Ok(closed)
    }

    /// Whether the ledger alone shows that the range of each of `rows` that is
    /// open is archived, and by what. `None` when it does not, or only by the
    /// pages, or when none is open.
    async fn is_shown_archived(&self, rows: &[BatchRecord]) -> Result<Option<Holds>, VtopError> {
        let mut shown = None;
        for row in rows.iter().filter(|row| is_failed(row)) {
            shown = match self.how_held(row).await? {
                Held::By(Holds::Committed, Proof::Shown) => shown.or(Some(Holds::Committed)),
                Held::By(Holds::Verified, Proof::Shown) => Some(Holds::Verified),
                Held::By(_, Proof::Pages(_)) | Held::No | Held::NotKnown => return Ok(None),
            };
        }
        Ok(shown)
    }

    /// What of the ledger holds the range of the failed `row`, and how that is
    /// known.
    async fn how_held(&self, row: &BatchRecord) -> Result<Held, VtopError> {
        let mut row = row.clone();
        if let Some(end) = self.late.end_by_another_try(&row) {
            row.progress_end = end.clone();
        }
        let alone = self.archived_since(&row).await?;
        if alone == Archived::Yes(Proof::Shown) {
            return Ok(Held::By(Holds::Committed, Proof::Shown));
        }
        let held = self.archived_with(&row, &self.late.beside(&row)).await?;
        Ok(match (held, alone) {
            (Archived::Yes(Proof::Shown), _) => Held::By(Holds::Verified, Proof::Shown),
            (_, Archived::Yes(proof)) => Held::By(Holds::Committed, proof),
            (Archived::Yes(proof), _) => Held::By(Holds::Verified, proof),
            (Archived::NotKnown, _) | (_, Archived::NotKnown) => Held::NotKnown,
            (Archived::No, Archived::No) => Held::No,
        })
    }

    /// Close those of `rows` that are open. All of their range `window` is
    /// archived, or a VERIFIED batch that waits holds it: `not_proven_by` when
    /// only the pages say so, of this batch and others.
    async fn close_rows(
        &self,
        window: &RecordedWindow,
        rows: &[BatchRecord],
        not_proven_by: Option<&str>,
        closing: &mut Closing,
    ) -> Result<(), VtopError> {
        let open = rows.iter().filter(|row| is_failed(row));
        let why = is_archived(not_proven_by.is_none());
        for row in open.filter(|row| !self.owed.stays_open(row, why)) {
            let patch = patch_of_retired(row, not_proven_by);
            match self.write_superseded(row, &patch).await {
                Ok(()) => {
                    count_superseded(row);
                    if let Some(by) = not_proven_by {
                        say_without_proof(row, by);
                        continue;
                    }
                    tracing::info!(
                        batch_id = %row.batch_id,
                        source = window.source(),
                        range = %window.range(),
                        "a failed range is archived by other batches, or held by a VERIFIED one \
                         that waits for the object store; its row is SUPERSEDED"
                    );
                }
                Err(e) if is_lost_claim(&e) => tracing::warn!(
                    batch_id = %row.batch_id,
                    source = window.source(),
                    range = %window.range(),
                    error = %e,
                    "row {} of failed range {} of {} is left open: {e}. All of the range is \
                     archived. The engine that holds the row, or the next start, can archive the \
                     first bytes of the range a second time; nothing to do",
                    row.batch_id,
                    window.range(),
                    window.source()
                ),
                Err(e) => {
                    if !std::mem::replace(&mut closing.said, true) {
                        tracing::warn!(
                            batch_id = %row.batch_id,
                            source = window.source(),
                            range = %window.range(),
                            error = %e,
                            "the row of failed range {} of {} could not be closed: {e}. All of \
                             the range is archived. The engine tries again while it runs. Stopped \
                             before that, the next start compares the file with what is archived \
                             and closes the row, or can archive the first bytes of the range a \
                             second time; nothing to do",
                            window.range(),
                            window.source()
                        );
                    }
                    return Err(e);
                }
            }
        }
        Ok(())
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
            self.release(adapter, &window);
            return Ok(Tried::Done);
        }
        let file = match owed.reach(adapter, self.owed.gone_for).await {
            Some(Reached::Same(file)) => file,
            Some(Reached::Unopenable(e)) => {
                self.still_owed(owed, &e);
                return Ok(Tried::Failed);
            }
            // A VERIFIED batch holds it and waits for the object store.
            _ if self.late.holds(&window) => return Ok(Tried::Done),
            Some(Reached::Gone) => {
                self.report_owed(owed, &"nothing is at its path");
                if owed.since.elapsed() < self.owed.gone_for {
                    return Ok(Tried::Failed);
                }
                say_given_up(&window, &"nothing is at its path");
                self.count_given_up(&window.start.source_type());
                keep_file(adapter, &window, true);
                return Ok(Tried::Done);
            }
            Some(Reached::Other { .. }) | None => {
                let why = "another file, or other content, is at its path, or nothing shows that \
                           it is the same one. If it is the same file, `vtopctl audit-coverage` \
                           shows whether the range is archived, or lists it as undecided";
                return Ok(self.give_up(adapter, owed, why));
            }
        };
        if self.owed.join(owed) {
            return Ok(Tried::Done);
        }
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
        let of = shown_of(&window, rows.last(), &failed);
        let judged = self.judge(&file, of, &verified, Placing::Until(until));
        let judged = match judged.await? {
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
            self.say_archived(adapter, &window);
            return Ok(Tried::Done);
        }
        if judged.is_rewritten {
            return Ok(self.give_up(adapter, owed, WRITTEN_AGAIN));
        }
        if !judged.unplaced.is_empty() {
            self.still_owed(owed, &NOT_PLACED);
            return Ok(Tried::Waits);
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
            if let (Some(files), Some(inode), false) = (
                adapter.as_any_mut().downcast_mut::<FileSource>(),
                marker_inode(&window.start),
                judged.below.is_empty(),
            ) {
                files.read_apart(inode);
            }
            let mut gaps = judged.below.iter().peekable();
            while let Some(&gap) = gaps.next() {
                let at = (failed.0.as_str(), failed.1.as_str());
                let below = self.digest_below(&window, gap.0, at).await?;
                let gap = (gap, below);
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
            if owed.found_other {
                return Ok(self.give_up(adapter, owed, WRITTEN_AGAIN));
            }
        }
        // The source reads what is left of it.
        owed.file = None;
        if judged.above.is_empty() {
            self.say_archived(adapter, &window);
            return Ok(Tried::Done);
        }
        if owed.is_passed {
            self.still_owed(owed, &NOT_REACHED);
            return Ok(Tried::Failed);
        }
        if owed.came_back {
            self.still_owed(owed, &"the last read of it failed, as the log says");
        }
        let first = judged
            .above
            .first()
            .map_or(judged.through, |(from, _)| *from);
        let floor = start_position(&window.start).max(judged.through);
        let read_next = adapter.read_position(&window.start);
        let mut is_reached = true;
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
            let reads_on = adapter.read_position(&window.start);
            owed.is_passed = reads_on.is_some_and(|at| at > first);
            is_reached = reads_on.is_some_and(|at| at <= first);
            if !is_reached {
                let why = if owed.is_passed {
                    NOT_REACHED
                } else {
                    NOT_SAID
                };
                self.still_owed(owed, &why);
            } else if owed.came_back {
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
        if !is_reached {
            return Ok(Tried::Failed);
        }
        // Its file is kept until a commit covers the range
        // ([`OwedRanges::committed`]): the read can fail once more, and a delete
        // of the file under another name can be due before that.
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

    /// The digest of the bytes below `at` as they were read for the range `window`,
    /// whose batch failed as `failed` says: what a read that begins at `at` goes on
    /// from. The rows that end there have it.
    ///
    /// At the start of the range these are the rows from before it failed, which it
    /// was read on from, whether they were archived or not. Within it, or if there
    /// are none, those from after it, which archived a part of it or what is below.
    /// If they do not agree, or one has no digest, or not all were read, nobody can
    /// tell which is right, and there is none. The file is then kept, with
    /// `delete_after_commit`. Without that it is not asked for: only a delete needs it.
    pub(super) async fn digest_below(
        &self,
        window: &RecordedWindow,
        at: i128,
        failed: (&str, &str),
    ) -> Result<Option<PrefixDigest>, VtopError> {
        let ProgressMarker::File { path, inode, .. } = &window.start else {
            return Ok(None);
        };
        let files = self.config.sources.file.as_ref();
        if !files.is_some_and(|files| files.delete_after_commit) {
            return Ok(None);
        }
        let end = u64::try_from(at).unwrap_or_default();
        if end == 0 {
            return Ok(Some(PrefixChain::new().digest()));
        }
        // The open rows first: one that is committed meanwhile is then in both.
        let source_type = SourceType::File;
        let open = self.store.list_incomplete_batches_of(source_type.clone());
        let mut rows = open.await?;
        let inode = inode.unwrap_or_default();
        let committed = self
            .store
            .committed_over(source_type, path, inode, end - 1..end, ("", ""))
            .await?;
        // Of the committed ones that end here all are read, or no row at all is
        // ([`CommittedOver`]). Those that were left out could disagree.
        if none_was_read(&committed) {
            return Ok(None);
        }
        rows.extend_from_slice(committed.found());
        let unit = unit_key(&window.start);
        rows.retain(|row| {
            end_position(&row.progress_end) == at && unit_key(&row.progress_end) == unit
        });
        let is_before =
            |row: &BatchRecord| (row.created_at.as_str(), row.batch_id.as_str()) < failed;
        if at == start_position(&window.start) && rows.iter().any(is_before) {
            rows.retain(is_before);
        } else {
            rows.retain(|row| !is_before(row));
        }
        let mut digests = rows.iter().map(|row| row.progress_end.prefix_digest());
        let first = digests.next().flatten();
        Ok(first
            .filter(|_| digests.all(|digest| digest == first))
            .cloned())
    }

    /// Archive the bytes `gap` of `file`, which are below what is committed of
    /// it, and leave the position of the file at `resume`. Limits that were
    /// lowered since can make that many batches, and the pass reads nothing else
    /// meanwhile: when `until` is over it stops after one that is committed, if
    /// `file` is kept for the rest.
    ///
    /// With the digest of what is `below` the gap each part records the one of its
    /// own end. The last part then shows whether these are the bytes that the read
    /// that failed had found.
    async fn archive_gap(
        &mut self,
        owed: &mut Owed,
        file: &RangeFile,
        (gap, mut below): ((i128, i128), Option<PrefixDigest>),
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
                    below.as_ref(),
                )
                .await?;
            rebuilt = read.filter(|read| end_position(&read.progress_end) == gap.1);
        }
        while from < to {
            let rebuild = rebuilt.is_some().then(|| owed.window.clone());
            let read = match rebuilt.take() {
                Some(read) => Some(read),
                None => {
                    file.read(from, to, max_records, max_bytes, below.as_ref())
                        .await?
                }
            };
            let Some(read) = read else {
                self.report_owed(owed, &"its bytes are no longer the ones that were read");
                return Ok(Tried::Failed);
            };
            from = bytes(end_position(&read.progress_end));
            below = read.progress_end.prefix_digest().cloned();
            let found_other = end_position(&read.progress_end) == end_position(&owed.window.end)
                && has_other_bytes(&read.progress_end, &owed.window.end);
            let of = (read.progress_start.clone(), read.progress_end.clone());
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
                    self.late.archived_again(&of.0, &of.1);
                    self.owed.look_at_closing(resume);
                    outcomes.push(outcome);
                    self.owed.part_archived(owed, file);
                    owed.found_other |= found_other;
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
        let mut owned = self.owned_pipeline();
        owned.is_covered = self.late.covers(&read.progress_start, &read.progress_end);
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
        if owed.since.elapsed() >= self.owed.report_after
            && !owed.reported
            && !self.late.holds(&owed.window)
        {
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

    /// The file of `owed` is another one by now, or has other content. Nothing is
    /// given up of a range that a VERIFIED batch holds.
    fn give_up(&self, adapter: &mut dyn SourceAdapter, owed: &mut Owed, why: &str) -> Tried {
        if self.late.holds(&owed.window) {
            return Tried::Done;
        }
        if owed.reported {
            say_given_up(&owed.window, &why);
        }
        self.report_owed(owed, &why);
        self.count_given_up(&owed.window.start.source_type());
        keep_file(adapter, &owed.window, true);
        Tried::Done
    }

    /// All of the owed range `window` is archived. Its row stays open, as the one
    /// of any range that was read again: the next start finds the range archived,
    /// and retires it.
    fn say_archived(&self, adapter: &mut dyn SourceAdapter, window: &RecordedWindow) {
        self.release(adapter, window);
        tracing::info!(
            source = window.source(),
            range = %window.range(),
            "a failed range is archived after all"
        );
    }

    /// An owed range turned out to be gone: counted and named once.
    fn report_owed(&self, owed: &mut Owed, why: &dyn std::fmt::Display) {
        if self.late.holds(&owed.window) {
            return;
        }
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

/// Why a range is given up whose file is there and has both its pages. The digest
/// is of every byte below its end, so the change can lie below the range.
const WRITTEN_AGAIN: &str =
    "its file was written again: a later read of it found other bytes below the end of the range. \
     Bytes of the range may be missing from the archive, but it can also be that only bytes below \
     it were changed. Compare the range with a copy of the file from before, or with the file \
     itself if its first content was put back, and archive from there what is missing";

/// Why a range is not tried yet. Not a fault of its file.
const NOT_PLACED: &str =
    "its file can be read, but the last committed batch of that file was not found yet in the \
     state store, which has very many batches of other files at the same path. The search goes on \
     from where it came to";

/// Why a range is not read again although its source took it back. Not a fault of
/// its file either.
const NOT_REACHED: &str =
    "its file can be read, but the engine has committed that file past the range, and the batch it \
     committed is no longer in the state store. The next batch of that file that is committed, or \
     the next start, gets the range archived. A file that was rotated often gets no more batches: keep it, \
     and restart the engine, which can archive the rest of that file a second time";

/// The same, when the source does not say.
const NOT_SAID: &str =
    "its file can be read, but after the range was handed back to the source it was not known \
     where the source reads on: the file can have been renamed just then. It is tried again";

/// Why a range is given up whose file was looked for.
const NOT_FOUND: &str =
    "its file is gone, or is another one, or nothing shows that it is the same one";

/// A range that was counted, and tried again since, is given up after all.
fn say_given_up(window: &RecordedWindow, why: &dyn std::fmt::Display) {
    tracing::error!(
        source_type = %window.start.source_type(),
        source = window.source(),
        range = %window.range(),
        reason = %why,
        "range {} of {} failed, was named and counted before, and is given up now: {why}. No \
         committed batch is known to hold it, and it will not be re-read by this process",
        window.range(),
        window.source()
    );
}

/// A failed range that no file has any more.
pub(super) struct Lost {
    pub(super) window: RecordedWindow,
    /// Nothing is at its path. Else another file is, or other content.
    pub(super) is_gone: bool,
}

/// Of `windows`, failed ranges of one path, those that are neither in the file
/// that is there now nor in another one that is found: it was replaced or cut.
///
/// They can have been read from more than one file: one of them can be there, and
/// another one not. A file that was changed in place can have some of its ranges, and
/// not others.
///
/// COST. No query of the ledger. Each range is looked for once: an open and a few
/// reads of a page. What was not found is looked for again at the end: of a file whose
/// highest range is gone, only that one. The names of files are listed twice for all of
/// them. A file is hashed for all of them together, twice at most, because what was
/// hashed is remembered.
pub(super) async fn not_there(
    adapter: &mut dyn SourceAdapter,
    windows: Vec<RecordedWindow>,
) -> Vec<Lost> {
    if windows.is_empty() {
        return Vec::new();
    }
    let is_gone = |reached: Option<Reached>| match reached {
        Some(Reached::Gone) => Some(true),
        Some(Reached::Other { .. }) => Some(false),
        Some(Reached::Same(_) | Reached::Unopenable(_)) | None => None,
    };
    let before = list_names_once(adapter, true);
    let mut lost: Vec<(Option<RecordedWindow>, Vec<Lost>)> = Vec::new();
    for mut windows in by_file(windows) {
        windows.sort_by_key(|window| std::cmp::Reverse(end_position(&window.end)));
        let highest = windows.first().cloned();
        let mut of_file = Vec::new();
        for window in windows {
            if let Some(is_gone) = is_gone(look(adapter, &window).await) {
                of_file.push(Lost { window, is_gone });
            }
        }
        let is_lost = |highest: &RecordedWindow| {
            let first = of_file.first().map(|lost| &lost.window);
            first.is_some_and(|w| w.start == highest.start && w.end == highest.end)
        };
        let highest = highest.filter(is_lost);
        if !of_file.is_empty() {
            lost.push((highest, of_file));
        }
    }
    // A file can have been renamed since the names were listed.
    if !lost.is_empty() {
        list_names_once(adapter, true);
    }
    let mut still_lost = Vec::new();
    for (highest, of_file) in lost {
        if let Some(highest) = highest {
            if is_gone(look(adapter, &highest).await).is_some() {
                still_lost.extend(of_file);
                continue;
            }
        }
        for lost in of_file {
            if is_gone(look(adapter, &lost.window).await).is_some() {
                still_lost.push(lost);
            }
        }
    }
    list_names_once(adapter, before);
    still_lost
}

/// `windows` by the file they were read from, as far as their markers tell: by its
/// inode number, and by when it was made.
fn by_file(windows: Vec<RecordedWindow>) -> Vec<Vec<RecordedWindow>> {
    let mut by_file = std::collections::BTreeMap::<_, Vec<RecordedWindow>>::new();
    for window in windows {
        let (_, inode, born) = file_and_range(&window);
        by_file.entry((inode, born)).or_default().push(window);
    }
    by_file.into_values().collect()
}

/// The bytes of `window` and its file: the same for every try at a range, while
/// their markers can differ in how long the file was.
pub(super) fn file_and_range(window: &RecordedWindow) -> (String, Option<u64>, Option<String>) {
    let born = window.end.born().map(str::to_owned);
    (window.range(), marker_inode(&window.end), born)
}

/// Of `windows`, failed ranges of one path that were handed back with one rewind,
/// those that are not of the file it was accepted for. A new file can have the
/// inode number and the first bytes of the one before, and only the lowest range
/// was held against it. They are looked for if the rows say that they were read
/// from files made at different times, and not otherwise: every range of an
/// outage would be.
pub(super) async fn of_another_file(
    adapter: &mut dyn SourceAdapter,
    windows: Vec<RecordedWindow>,
) -> Vec<Lost> {
    let first = windows.first().map(|window| window.end.born());
    if windows
        .iter()
        .all(|window| Some(window.end.born()) == first)
    {
        return Vec::new();
    }
    not_there(adapter, windows).await
}

/// Why a range is given up that was handed back.
pub(super) const REPLACED: &str =
    "its file was replaced or cut before all of the range was read again";

/// What is left to say of a [`Lost`] range.
#[derive(Clone, Copy, PartialEq)]
pub(super) enum LetGo {
    /// Nothing: a VERIFIED batch holds it, which waits for the object store, and that
    /// one decides.
    Held,
    /// It was named and counted before it was handed back.
    WasNamed,
    /// It is for the caller to report and count.
    ToName,
}

impl Engine {
    /// `lost` was handed back, and nothing can read it again.
    pub(super) async fn let_go_of(
        &mut self,
        adapter: &mut dyn SourceAdapter,
        lost: &Lost,
    ) -> LetGo {
        self.recorded.forget_only(&lost.window);
        let earlier = self.owed.handed_back.remove(&lost.window);
        if self.late.holds(&lost.window) {
            // Its file is kept for that batch.
            self.release(adapter, &lost.window);
            return LetGo::Held;
        }
        self.not_found(adapter, &lost.window, Vec::new(), lost.is_gone)
            .await;
        if earlier.is_some_and(|earlier| earlier.reported) {
            LetGo::WasNamed
        } else {
            LetGo::ToName
        }
    }

    /// No re-read will rebuild the failed range `window`. What is recorded is of the
    /// last try at it, and `window` can be of an earlier one, when the file was shorter.
    fn forget_recorded(&mut self, window: &RecordedWindow) {
        self.recorded
            .take_where(|known| !known.above_replay && is_same_range(known, window));
    }

    /// The file of `window` is not there. If nothing is at its path, it is looked
    /// for all the same: the mount it is on may be away. Else the file at the path
    /// can still hold some of the range.
    async fn not_found(
        &mut self,
        adapter: &mut dyn SourceAdapter,
        window: &RecordedWindow,
        above: Vec<RecordedWindow>,
        is_gone: bool,
    ) {
        keep_file(adapter, window, !is_gone);
        if is_gone {
            let rows = self.rows_of(window).await.unwrap_or_default();
            self.owed.push(window.clone(), rows, above, true);
        } else {
            self.owed.forget(window);
        }
    }

    /// The failed ranges that were read again and wait in a buffer. Asked before a
    /// pass reads: one that finds the file written over fills the buffer with what
    /// it holds now, and its first page can be the same.
    pub(super) fn ranges_in_buffers(&self, source_type: &SourceType) -> Vec<RecordedWindow> {
        if !is_judged(source_type) || self.pending.is_empty() {
            return Vec::new();
        }
        let is_in_a_buffer = |window: &&RecordedWindow| {
            let key = (source_type.clone(), window.source().to_owned());
            let buffer = self.pending.get(&key);
            buffer.is_some_and(|buffer| buffer.has_all_of(window))
        };
        let failed = self.recorded.failed();
        failed.filter(is_in_a_buffer).cloned().collect()
    }

    /// The last pass found another file, or other content, at each of `paths`. A
    /// failed range that was handed back before that is gone, unless its file is
    /// found: name it now and not at the next start. Not those that were
    /// `read_again` before the pass ([`Self::ranges_in_buffers`]), or in it: `sealed`
    /// are the buffers that it ended where it found the other content.
    pub(super) async fn name_ranges_of_replaced(
        &mut self,
        adapter: &mut dyn SourceAdapter,
        paths: std::collections::HashSet<String>,
        read_again: &[RecordedWindow],
        sealed: &[PendingBuffer],
    ) {
        let source_type = adapter.source_type();
        for path in paths {
            let mut failed = self.recorded.failed_of(&source_type, &path);
            let is_it =
                |w: &RecordedWindow, of: &RecordedWindow| w.start == of.start && w.end == of.end;
            failed.retain(|window| {
                !read_again.iter().any(|known| is_it(known, window))
                    && !sealed.iter().any(|buffer| buffer.has_all_of(window))
            });
            let mut named = Vec::new();
            for lost in not_there(adapter, failed).await {
                let let_go = self.let_go_of(adapter, &lost).await;
                if let_go == LetGo::Held {
                    continue;
                }
                let window = &lost.window;
                // Once, however often it failed.
                let of = file_and_range(window);
                if named.contains(&of) {
                    continue;
                }
                named.push(of);
                if let_go == LetGo::ToName {
                    self.report_not_read_again(&source_type, &window.start, window, &REPLACED);
                }
                // One with nothing at its path is owed, and counted as that.
                if !lost.is_gone {
                    self.count_given_up(&source_type);
                    if let_go == LetGo::WasNamed {
                        say_given_up(window, &REPLACED);
                    }
                }
                if window.bounded {
                    let (tenant, format) = self.replay_labels(&source_type, &path);
                    crate::rebuild::count_refused([tenant.as_str(), source_type.as_str(), format]);
                }
            }
        }
    }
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

#[cfg(test)]
mod tests {
    use super::*;
    use vtop_core::types::PrefixDigest;

    /// Bytes 0 to 40 of a file that held `content` below byte 40.
    fn window(content: &str) -> RecordedWindow {
        let marker = |end_byte| ProgressMarker::File {
            path: "/a.log".into(),
            inode: Some(7),
            start_byte: 0,
            end_byte,
            file_size: 40,
            mtime: String::new(),
            content_fingerprint: None,
            tail_fingerprint: None,
            ctime: None,
            prefix_digest: None,
            born: None,
        };
        let digest = PrefixDigest {
            block: 1,
            chain: content.into(),
            sha256: content.into(),
        };
        RecordedWindow {
            start: marker(0),
            end: marker(40).with_prefix_digest(Some(digest)),
            sealed_at: None,
            digest: None,
            object_uri: None,
            batch_id: None,
            record_count: None,
            bounded: false,
            above_replay: false,
        }
    }

    /// A range is found in its file, and a batch of that file that was under way
    /// then fails: it was of other bytes. The range is put back, and one of the
    /// later content, whose batch had failed before as well, is tried in the same
    /// pass. It is no part of the first one, which is given up. A further attempt at
    /// the later content is a part of it.
    #[test]
    fn a_range_that_is_outdated_during_its_own_try_takes_no_other_one_in() {
        let mut ranges = OwedRanges::default();
        let [first, later] = ["first", "later"].map(window);
        let owed = |window: &RecordedWindow, row: &str| {
            Owed::new(window.clone(), vec![row.to_owned()], Vec::new(), false)
        };
        let number = ranges.number_read();
        ranges.was_read(&first.end, number);
        let mut tried = owed(&first, "a");
        assert!(!ranges.join(&mut tried), "the first one that is found");
        assert!(!ranges.is_outdated(&first.end), "the control");

        let number = ranges.number_read();
        ranges.was_read(&later.end, number);
        assert!(ranges.is_outdated(&first.end), "the control");
        ranges.put_back(tried);
        let mut tried = owed(&later, "b");
        assert!(!ranges.join(&mut tried), "a part of an outdated one");
        ranges.put_back(tried);
        assert!(ranges.join(&mut owed(&later, "c")), "the same bytes");

        assert_eq!(ranges.rows.get(&first).unwrap(), &["a"]);
        assert_eq!(ranges.rows.get(&later).unwrap(), &["b", "c"]);
    }

    /// A range that was named is handed back once more, without a row: that it was
    /// named is not forgotten.
    #[test]
    fn a_range_that_is_handed_back_again_stays_named() {
        let mut ranges = OwedRanges::default();
        let range = window("the same");
        ranges.await_reread(range.clone(), Vec::new());
        let named = |ranges: &OwedRanges| ranges.handed_back.get(&range).unwrap().reported;
        assert!(!named(&ranges), "the control");
        ranges.handed_back.get_mut(&range).unwrap().reported = true;
        ranges.await_reread(range.clone(), Vec::new());
        assert!(named(&ranges));
    }

    /// While a range is tried, a batch of it that was under way fails, and its row is
    /// owed as well. The range is put back: it is owed once, with both rows.
    #[test]
    fn a_range_that_is_owed_anew_during_its_own_try_is_owed_once() {
        let mut ranges = OwedRanges::default();
        let late = late::LateRows::default();
        let range = window("the same");
        ranges.push(range.clone(), vec!["a".into()], Vec::new(), true);
        let mut tried = ranges.take_due(&SourceType::File, true, &late).remove(0);
        assert!(!ranges.holds(&range), "the control");
        tried.found_other = true;
        ranges.push(range.clone(), vec!["b".into()], Vec::new(), false);
        ranges.put_back(tried);

        let mut rows = ranges.rows.get(&range).unwrap().clone();
        rows.sort();
        assert_eq!(rows, ["a", "b"], "a row is forgotten");
        assert_eq!(ranges.count(&SourceType::File, &late), 1, "owed twice");
        assert!(ranges.ranges[0].reported, "it would be counted again");
        assert!(ranges.ranges[0].found_other, "it would not be named");
    }

    /// The caller names a range that is owed: no try names it again. In its own try the
    /// range is not listed, and one that is owed anew meanwhile keeps its rows.
    #[test]
    fn a_range_that_is_named_is_no_longer_owed() {
        let mut ranges = OwedRanges::default();
        let late = late::LateRows::default();
        let [range, other] = ["the same", "another"].map(window);
        for window in [&range, &other] {
            ranges.push(window.clone(), vec!["a".into()], Vec::new(), true);
        }
        ranges.forget(&range);
        assert!(!ranges.holds(&range));
        assert!(ranges.holds(&other), "of other bytes");
        assert_eq!(ranges.count(&SourceType::File, &late), 1);
        ranges.push(range.clone(), vec!["b".into()], Vec::new(), true);
        assert_eq!(ranges.rows.get(&range).unwrap(), &["b"]);
        assert_eq!(ranges.count(&SourceType::File, &late), 2, "it is listed");
    }

    /// Rows without their range are not known to happen. A range that is put back
    /// is not forgotten for them.
    #[test]
    fn a_range_with_rows_that_is_not_listed_is_listed_again() {
        let mut ranges = OwedRanges::default();
        let late = late::LateRows::default();
        let range = window("the same");
        ranges.push(range.clone(), vec!["a".into()], Vec::new(), true);
        let tried = ranges.take_due(&SourceType::File, true, &late).remove(0);
        ranges.rows.insert(&range, vec!["b".into()]);
        assert_eq!(ranges.count(&SourceType::File, &late), 0, "the control");
        ranges.put_back(tried);

        assert_eq!(
            ranges.count(&SourceType::File, &late),
            1,
            "the range is forgotten"
        );
        let mut rows = ranges.rows.get(&range).unwrap().clone();
        rows.sort();
        assert_eq!(rows, ["a", "b"]);
    }
}
