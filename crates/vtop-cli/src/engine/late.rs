//! VERIFIED batches whose object could not be read when the engine started.
//!
//! WHY. A start commits a VERIFIED batch only after it has read the object
//! back. A store that refuses the read, is not there or does not answer has
//! said nothing about the object. It was taken for a bad object: the batch was
//! set to be read again from its source, and where the source had moved on, the
//! range was given up and called lost though the store held it.
//!
//! WHAT IS DONE. "Could not be read" is no verdict. The row stays VERIFIED and
//! the source is rewound as before, so where it still has the range, the re-read
//! commits it and the row follows. Where it has not, the row waits here, and the
//! store is asked again ([`Engine::settle_late`]):
//!
//! - beside the read passes, which wait for no answer. Each file, spool or
//!   partition is asked about by itself, a few beside each other, so one that
//!   hangs keeps no other waiting ([`ask`]);
//! - only about a row that could be committed now ([`Engine::way_to_commit`]):
//!   its source is committed past it, or will not read it again, and nothing of
//!   the same source below it is still open. So rows commit in range order;
//! - again after a pause that doubles, when there was no answer.
//!
//! An object that is there is committed. If other batches have committed the
//! range meanwhile, that would be a second copy, and the batch is retired: only
//! if they are proven to have its bytes ([`Engine::is_second_copy`]), and not for
//! a copy whose object is bad ([`Copies`]). Otherwise it can be the only one that
//! has them, and is committed too. An object that is missing or wrong fails the
//! batch, as it would have at the start. Nothing is written before the store has
//! answered, so a process that ends in between changes nothing.
//!
//! A VERIFIED row held back above such a row waits here too: the source will not
//! commit past it either.
//!
//! LATER TRIES. Every re-read during the outage fails as well, and leaves a
//! FAILED row for a range that a VERIFIED one holds. Such a row is no loss, if it
//! is proven to be of the same bytes ([`is_held_by`]). The digest of its object
//! is recorded before the upload for that ([`Pipeline::is_covered`]), and this
//! engine keeps the row to close it ([`Engine::note_late_try`]), at the latest
//! before the VERIFIED one is committed ([`Engine::close_tries_held_by`]).

use std::collections::HashSet;
use std::future::Future;

use tokio::sync::mpsc::{
    error::TryRecvError, unbounded_channel, UnboundedReceiver, UnboundedSender,
};
use tokio::sync::Semaphore;
use vtop_adapters::lost_range::Reached;

use super::owed::{
    is_archived, is_judged, keep_file, list_names_once, reach, release_file, Archived, Proof,
};
use super::shown::{is_held_by, Shown};
use super::*;
use crate::archive_place::check_batch;
use crate::failed_ranges::without;
use crate::scrub::{BatchCheck, ScrubResult};

/// The first pause before a row is looked at again, and the longest.
const FIRST_PAUSE: Duration = Duration::from_secs(1);
const LONGEST_PAUSE: Duration = Duration::from_secs(60);
/// The longest pause in the questions to a store that is away.
const LONGEST_AWAY: Duration = Duration::from_secs(10);
/// The pause of a row whose manifest a newer release wrote.
const NEWER_RELEASE_PAUSE: Duration = Duration::from_secs(60 * 60);

/// How many rows of a source type one pass looks at, and are asked about at once.
const ROWS_AT_ONCE: usize = 64;
/// How many sources of a type are asked about beside each other.
const SOURCES_AT_ONCE: usize = 4;
/// How many of these rows one source may have. They are asked about one after the
/// other, so with all of them a question that hangs would leave none for the
/// other sources.
const ROWS_OF_ONE_SOURCE: usize = ROWS_AT_ONCE / SOURCES_AT_ONCE;
/// After so many questions in a row without an answer the store is away.
const AWAY_AFTER: usize = 4;
/// How many questions to a mount that does not answer are left behind, at most.
const LEFT_BEHIND: usize = 4;
/// How long a row waits before the log says what for.
const SAY_AFTER: Duration = Duration::from_secs(5 * 60);

/// How long the store may take.
#[derive(Debug, Clone)]
pub(super) struct Limits {
    /// Without a byte and without an answer, where the backend shows the bytes
    /// as they come ([`UploadBackend::shows_progress`]). There is no limit on
    /// the whole then: an object takes as long as it takes.
    idle: Duration,
    /// For one object where it does not show them, and a second more for each
    /// [`BYTES_A_SECOND`] of it: it is read whole.
    whole: Duration,
    /// Without an answer at a start, over all rows. Then it asks no more.
    at_start: Duration,
    /// For one object at a start, whose claim on the rows lasts ten minutes.
    one_at_start: Duration,
    /// The places of [`LEFT_BEHIND`].
    left_behind: Arc<Semaphore>,
}

const BYTES_A_SECOND: u64 = 512 * 1024;

impl Default for Limits {
    fn default() -> Self {
        Self {
            idle: Duration::from_secs(30),
            whole: Duration::from_secs(60),
            at_start: Duration::from_secs(60),
            one_at_start: Duration::from_secs(5 * 60),
            left_behind: Arc::new(Semaphore::new(LEFT_BEHIND)),
        }
    }
}

impl Limits {
    /// For a question about the object of `rec` to a backend that does not show
    /// its bytes.
    fn for_all_of(&self, rec: &BatchRecord) -> Duration {
        let size = rec
            .object_size_bytes
            .and_then(|size| u64::try_from(size).ok());
        self.whole + Duration::from_secs(size.unwrap_or(0) / BYTES_A_SECOND)
    }

    /// What `question`, about the object of `rec`, comes to, or that there was
    /// no answer in time. Not later than `at_most`.
    async fn wait<F: Future>(
        &self,
        backend: &dyn UploadBackend,
        rec: &BatchRecord,
        at_most: Option<Duration>,
        question: F,
    ) -> Result<F::Output, String> {
        let (answer, limit) = if backend.shows_progress() {
            let watched = vtop_upload::unless_idle(self.idle, question);
            match at_most {
                None => (watched.await, self.idle),
                Some(at_most) => match tokio::time::timeout(at_most, watched).await {
                    Ok(answer) => (answer, self.idle),
                    Err(_) => (None, at_most),
                },
            }
        } else {
            let limit = self.for_all_of(rec);
            let limit = at_most.map_or(limit, |at_most| limit.min(at_most));
            (tokio::time::timeout(limit, question).await.ok(), limit)
        };
        answer.ok_or_else(|| format!("no answer within {} s", limit.as_secs()))
    }

    /// [`check_batch`]. A store that does not answer in time could not be read.
    pub(super) async fn check(
        &self,
        engine: &OwnedPipeline,
        rec: &BatchRecord,
        at_most: Option<Duration>,
    ) -> BatchCheck {
        if self.left_behind.available_permits() == 0 {
            let why = "not asked: the disk has not answered the last questions yet";
            return BatchCheck::unreadable(why);
        }
        let (of, row) = (engine.clone(), rec.clone());
        let mut question = Box::pin(async move {
            let (store, backend) = (of.store.as_ref(), of.backend.as_ref());
            check_batch(store, backend, &of.manifest_keyring, &row).await
        });
        let backend = engine.backend.as_ref();
        let check = self.wait(backend, rec, at_most, question.as_mut()).await;
        check.unwrap_or_else(|why| {
            if backend.backend_name() == "localfs" {
                self.leave_behind(question);
            }
            BatchCheck::unreadable(why)
        })
    }

    /// A read of a mount that hangs cannot be ended, and keeps a thread until the
    /// mount answers. So `question` is kept as long, and counted.
    fn leave_behind(&self, question: impl Future<Output = BatchCheck> + Send + 'static) {
        if let Ok(place) = Arc::clone(&self.left_behind).try_acquire_owned() {
            tokio::spawn(async move {
                question.await;
                drop(place);
            });
        }
    }
}

type Span = (i128, i128);

fn span(start: &ProgressMarker, end: &ProgressMarker) -> Span {
    (start_position(start), end_position(end))
}

/// The VERIFIED rows of a start that may hold the range of another row, by their
/// source, and whether they count for a row of any age. One whose object could
/// not be read does: what becomes of the range is decided for it.
#[derive(Default)]
pub(super) struct Holders(HashMap<String, Vec<(BatchRecord, bool)>>);

impl Holders {
    pub(super) fn add(&mut self, rec: &BatchRecord, recheck: Recheck) {
        let for_any = match recheck {
            Recheck::Failed | Recheck::UnsupportedVersion => return,
            Recheck::Unreadable => true,
            Recheck::Strong | Recheck::SizeOnly => false,
        };
        let of_unit = self.0.entry(unit_key(&rec.progress_start)).or_default();
        of_unit.push((rec.clone(), for_any));
    }

    /// Those that count for `rec`, a batch that did not reach VERIFIED.
    fn of(&self, rec: &BatchRecord) -> Vec<BatchRecord> {
        let holders = self.0.get(&unit_key(&rec.progress_start));
        let holders = holders.into_iter().flatten().filter(|(row, for_any)| {
            *for_any || (&row.created_at, &row.batch_id) < (&rec.created_at, &rec.batch_id)
        });
        holders.map(|(row, _)| row.clone()).collect()
    }
}

/// A VERIFIED row that waits for the store.
#[derive(Debug)]
struct LateRow {
    rec: BatchRecord,
    window: RecordedWindow,
    unit: String,
    /// See [`Unsettled::committed_at_hold`].
    committed_at_hold: Option<i128>,
    /// Its source was committed past it before this process started.
    is_below: bool,
    /// What of its range this process has not archived again, by the pages of
    /// what it read, or by the id of the topic. The ledger is asked before that
    /// counts for a file ([`Engine::is_second_copy`]).
    unread: Vec<Span>,
    /// Since when it waits.
    since: Instant,
    next: Instant,
    pause: Duration,
}

impl LateRow {
    fn put_off(&mut self) {
        self.next = Instant::now() + self.pause;
        self.pause = (self.pause * 2).min(LONGEST_PAUSE);
    }

    fn look_now(&mut self) {
        self.next = Instant::now();
        self.pause = FIRST_PAUSE;
    }

    fn from(&self) -> i128 {
        start_position(&self.window.start)
    }
}

/// What the store said of one row.
#[derive(Debug)]
struct Answer {
    batch_id: String,
    check: BatchCheck,
    /// Of a good one: the committed batches that have its range and its bytes in
    /// another object ([`OwnedPipeline::committed_copy_of`]).
    copies: Copies,
    /// Of a bad one: [`OwnedPipeline::bad_twin`].
    twin: Option<Twin>,
}

/// A committed batch whose object is bad, and what is wrong with it.
#[derive(Debug)]
struct Twin {
    batch_id: String,
    object_uri: String,
    detail: String,
}

/// The rows of one source that are being asked about. Dropped, it ends.
#[derive(Debug)]
struct Asking {
    task: tokio::task::JoinHandle<()>,
    source_type: SourceType,
    rows: usize,
    answers: UnboundedReceiver<Answer>,
}

impl Drop for Asking {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// How the questions about the sources of one type go.
#[derive(Debug)]
struct Questions {
    /// [`SOURCES_AT_ONCE`].
    places: Arc<Semaphore>,
    /// How many in a row had no answer.
    unanswered: Arc<AtomicUsize>,
    /// While the store is away: when it is asked again, and the pause after it.
    away: Option<(Instant, Duration)>,
}

impl Default for Questions {
    fn default() -> Self {
        Self {
            places: Arc::new(Semaphore::new(SOURCES_AT_ONCE)),
            unanswered: Arc::default(),
            away: None,
        }
    }
}

impl Questions {
    /// Whether to ask now. A store that is away is asked by a few after a pause,
    /// and by all once it has answered.
    fn may_go_on(&mut self) -> bool {
        let unanswered = self.unanswered.load(Ordering::Relaxed);
        if unanswered == 0 {
            self.away = None;
        }
        if unanswered < AWAY_AFTER {
            return true;
        }
        let now = Instant::now();
        let pause = match self.away {
            Some((until, _)) if now < until => return false,
            // It was asked after the last pause, and did not answer.
            Some((_, pause)) => (pause * 2).min(LONGEST_AWAY),
            None => FIRST_PAUSE,
        };
        let is_first = self.away.is_none();
        self.away = Some((now + pause, pause));
        if !is_first {
            self.unanswered.store(AWAY_AFTER - 1, Ordering::Relaxed);
        }
        !is_first
    }
}

/// See the module documentation.
#[derive(Debug)]
pub(super) struct LateRows {
    rows: Vec<LateRow>,
    /// Failed rows of re-reads since the start, whose ranges the rows may hold.
    tries: HashMap<String, BatchRecord>,
    /// One of them has no digest, and another try shows what its bytes were
    /// ([`Self::end_by_another_try`]). A start could not tell, so its row is
    /// closed in this pass.
    pub(super) close_now: bool,
    /// By the source that is asked about.
    asking: HashMap<String, Asking>,
    questions: HashMap<SourceType, Questions>,
    pub(super) limits: Limits,
    /// [`SAY_AFTER`].
    say_after: Duration,
}

impl Default for LateRows {
    fn default() -> Self {
        Self {
            rows: Vec::new(),
            tries: HashMap::new(),
            close_now: false,
            asking: HashMap::new(),
            questions: HashMap::new(),
            limits: Limits::default(),
            say_after: SAY_AFTER,
        }
    }
}

impl LateRows {
    /// `vtop_verified_batches_waiting`.
    fn export(&self, source_type: &SourceType) {
        if let Some(mx) = telemetry::metrics() {
            let waiting = i64::try_from(self.of(source_type).count()).unwrap_or(i64::MAX);
            let gauge = &mx.verified_batches_waiting;
            gauge
                .with_label_values(&[source_type.as_str()])
                .set(waiting);
        }
    }

    /// How long a start asks the store about one row, after it `waited` for
    /// others without an answer. `None`: it does not ask any more.
    pub(super) fn patience_at_start(&self, waited: Duration) -> Option<Duration> {
        (waited < self.limits.at_start).then_some(self.limits.one_at_start)
    }

    pub(super) fn of(&self, source_type: &SourceType) -> impl Iterator<Item = &RecordedWindow> {
        let source_type = source_type.clone();
        self.rows
            .iter()
            .map(|row| &row.window)
            .filter(move |window| window.start.source_type() == source_type)
    }

    pub(super) fn windows(&self) -> impl Iterator<Item = &RecordedWindow> {
        self.rows.iter().map(|row| &row.window)
    }

    fn of_unit<'a>(&'a self, unit: &'a str) -> impl Iterator<Item = &'a LateRow> {
        self.rows.iter().filter(move |row| row.unit == unit)
    }

    /// The windows of the rows that a rewind to `marker` would read again.
    pub(super) fn in_content_of(&self, marker: &ProgressMarker) -> Vec<RecordedWindow> {
        let of = |row: &&LateRow| same_content(marker, &row.window.start);
        let rows = self.rows.iter().filter(of);
        rows.map(|row| row.window.clone()).collect()
    }

    /// Whether a row waits below `rec` in the same source.
    pub(super) fn below(&self, rec: &BatchRecord) -> bool {
        let start = &rec.progress_start;
        self.rows
            .iter()
            .any(|row| row.from() < start_position(start) && same_content(start, &row.window.start))
    }

    /// Whether a row has some of the bytes from `start` to `end`, or had them
    /// before the file was written again: a batch of them that fails may be no
    /// loss. Not asked of a partition: its rows are closed by the next start,
    /// which sees what the group has committed.
    pub(super) fn covers(&self, start: &ProgressMarker, end: &ProgressMarker) -> bool {
        if self.rows.is_empty() || !is_judged(&start.source_type()) {
            return false;
        }
        let (from, to) = span(start, end);
        self.of_unit(&unit_key(start)).any(|row| {
            let of = span(&row.window.start, &row.window.end);
            of.0 < to && of.1 > from
        })
    }

    /// Whether the rows hold the range of `window`: a batch of it that failed,
    /// and that its source will not give again, is no loss.
    pub(super) fn holds(&self, window: &RecordedWindow) -> bool {
        if self.rows.is_empty() {
            return false;
        }
        if let Some(id) = &window.batch_id {
            if self.get(id).is_some() {
                return true;
            }
            if let Some(failed) = self.tries.get(id) {
                let end = self.end_by_another_try(failed);
                return self.hold(Shown {
                    end: end.unwrap_or(&failed.progress_end),
                    ..Shown::of(failed)
                });
            }
        }
        self.hold(Shown {
            digest: window.digest.as_deref(),
            ..Shown::read_now(&window.start, &window.end)
        })
    }

    /// The end of another try at the range of `failed`, with the digest that this
    /// one has not: a file that was renamed or deleted can be read again without
    /// one.
    /// Both have the same object, and the range begins at byte 0. So the object is
    /// every byte below that end, and the digest is that of both.
    pub(super) fn end_by_another_try(&self, failed: &BatchRecord) -> Option<&ProgressMarker> {
        if failed.progress_end.prefix_digest().is_some()
            || start_position(&failed.progress_start) != 0
        {
            return None;
        }
        let of = Shown::of(failed);
        let mut others = self.tries.values();
        let other = others.find(|other| {
            other.progress_end.prefix_digest().is_some() && of.is_same_object(&Shown::of(other))
        });
        other.map(|other| &other.progress_end)
    }

    /// The tries that failed at some of the range of `rec`.
    pub(super) fn tries_over(&self, rec: &BatchRecord) -> Vec<String> {
        let unit = unit_key(&rec.progress_start);
        let (from, to) = span(&rec.progress_start, &rec.progress_end);
        let tries = self.tries.iter().filter(|(_, row)| {
            let of = span(&row.progress_start, &row.progress_end);
            of.0 < to && of.1 > from && unit_key(&row.progress_start) == unit
        });
        tries.map(|(id, _)| id.clone()).collect()
    }

    fn hold(&self, of: Shown<'_>) -> bool {
        let unit = unit_key(of.start);
        let by: Vec<Shown<'_>> = self.of_unit(&unit).map(|row| Shown::of(&row.rec)).collect();
        is_held_by(of, &by, false).is_some()
    }

    /// The rows that wait of the source of `rec`.
    pub(super) fn beside(&self, rec: &BatchRecord) -> Vec<BatchRecord> {
        let unit = unit_key(&rec.progress_start);
        self.of_unit(&unit).map(|row| row.rec.clone()).collect()
    }

    /// Whether a row is of the bytes `window` has, wherever they were read. Their
    /// file is kept for it.
    pub(super) fn has_place(&self, window: &RecordedWindow) -> bool {
        let of = span(&window.start, &window.end);
        self.of_unit(&unit_key(&window.start))
            .any(|row| span(&row.window.start, &row.window.end) == of)
    }

    /// Wait for the store before `rec` is committed.
    fn push(&mut self, rec: &BatchRecord, at_hold: Option<i128>) {
        let range = span(&rec.progress_start, &rec.progress_end);
        self.rows.push(LateRow {
            window: RecordedWindow::held_above_replay(rec),
            unit: unit_key(&rec.progress_start),
            committed_at_hold: at_hold,
            is_below: rec.resume.is_some() || at_hold.is_some_and(|at| at >= range.1),
            unread: vec![range],
            rec: rec.clone(),
            since: Instant::now(),
            next: Instant::now(),
            pause: FIRST_PAUSE,
        });
        self.export(&rec.source_type);
    }

    /// This process archived and committed the range from `start` to `end`.
    pub(super) fn archived_again(&mut self, start: &ProgressMarker, end: &ProgressMarker) {
        if self.rows.is_empty() {
            return;
        }
        let unit = unit_key(start);
        let by = Shown::read_now(start, end);
        for row in self.rows.iter_mut().filter(|row| row.unit == unit) {
            if is_held_by(Shown::of(&row.rec), &[by], false).is_some() {
                row.unread.clear();
            } else if start.source_type() == SourceType::Kafka
                && Shown::of(&row.rec).same_start(&by) == Some(true)
            {
                // The same topic id. Without one on both sides the topic can have
                // been made again, with other records at these offsets.
                row.unread = without(&row.unread, span(start, end));
            }
            // Its source is committed further than before.
            row.look_now();
        }
    }

    fn get(&self, batch_id: &str) -> Option<&LateRow> {
        let mut rows = self.rows.iter();
        rows.find(|row| row.rec.batch_id == batch_id)
    }

    fn get_mut(&mut self, batch_id: &str) -> Option<&mut LateRow> {
        let mut rows = self.rows.iter_mut();
        rows.find(|row| row.rec.batch_id == batch_id)
    }

    fn put_off(&mut self, batch_id: &str) {
        if let Some(row) = self.get_mut(batch_id) {
            row.put_off();
        }
    }

    /// Take the row out, and look at the ones above it without a pause.
    fn remove(&mut self, batch_id: &str) -> Option<LateRow> {
        let mut rows = self.rows.iter();
        let at = rows.position(|row| row.rec.batch_id == batch_id)?;
        let gone = self.rows.remove(at);
        let mut is_last = true;
        for row in self.rows.iter_mut().filter(|row| row.unit == gone.unit) {
            row.look_now();
            is_last = false;
        }
        if is_last {
            self.tries
                .retain(|_, failed| unit_key(&failed.progress_start) != gone.unit);
        }
        self.export(&gone.window.start.source_type());
        Some(gone)
    }

    /// The rows of `source_type` to look at now, by their sources: the ones that
    /// waited longest first, and the rows of one in the order of their ranges.
    /// None of a source that is being asked about.
    fn due(&self, source_type: &SourceType) -> Vec<Vec<String>> {
        let now = Instant::now();
        let mut by_unit: HashMap<&str, Vec<&LateRow>> = HashMap::new();
        for row in self.rows.iter().filter(|row| {
            row.next <= now
                && row.window.start.source_type() == *source_type
                && !self.asking.contains_key(&row.unit)
        }) {
            by_unit.entry(&row.unit).or_default().push(row);
        }
        let mut units: Vec<Vec<&LateRow>> = by_unit.into_values().collect();
        units.sort_by_key(|rows| {
            let since = rows.iter().map(|row| row.next).min();
            (since, rows.first().map(|row| row.unit.clone()))
        });
        let asked = self
            .asking
            .values()
            .filter(|a| a.source_type == *source_type);
        let asked: usize = asked.map(|asking| asking.rows).sum();
        let mut left = ROWS_AT_ONCE.saturating_sub(asked);
        let mut due = Vec::new();
        for mut rows in units {
            if left == 0 {
                break;
            }
            rows.sort_by_key(|row| row.from());
            rows.truncate(left.min(ROWS_OF_ONE_SOURCE));
            left -= rows.len();
            due.push(rows.iter().map(|row| row.rec.batch_id.clone()).collect());
        }
        due
    }

    /// Let the next pass look at every row, and ask.
    #[cfg(test)]
    pub(super) fn ask_now(&mut self) {
        for row in &mut self.rows {
            row.next = Instant::now();
        }
        for questions in self.questions.values_mut() {
            questions.away = None;
            questions.unanswered.store(0, Ordering::Relaxed);
        }
    }

    /// What the store says of the first row if it was asked before anything else
    /// was committed: its object is good, and no other batch has its bytes.
    #[cfg(test)]
    fn early_answer(&self) -> Answer {
        let mut check = BatchCheck::unreadable("");
        check.result = ScrubResult::Ok;
        Answer {
            batch_id: self.rows[0].rec.batch_id.clone(),
            check,
            copies: Copies::default(),
            twin: None,
        }
    }

    /// Wait only so long for a store that does not answer.
    #[cfg(test)]
    pub(super) fn wait_only(&mut self, limit: Duration) {
        self.limits = Limits {
            idle: limit,
            whole: limit,
            at_start: limit,
            one_at_start: limit,
            ..Limits::default()
        };
    }

    /// As many questions were left behind as may be, until this is dropped.
    #[cfg(test)]
    pub(super) fn hang(&self) -> tokio::sync::OwnedSemaphorePermit {
        let places = Arc::clone(&self.limits.left_behind);
        places.try_acquire_many_owned(LEFT_BEHIND as u32).unwrap()
    }

    /// Say at once what a row waits for.
    #[cfg(test)]
    pub(super) fn say_now(&mut self) {
        self.say_after = Duration::ZERO;
    }
}

/// How a row may be committed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Way {
    /// Its source is told, as for any commit.
    WithItsSource,
    /// In the ledger only. The source is not on that range any more, and what it
    /// knows by the same path and bytes can be of another file.
    InTheLedger,
}

/// A row of the ledger that is not closed.
struct OpenRow {
    row: BatchRecord,
    /// Whether later batches archived its range, once that was asked.
    is_archived: Option<bool>,
}

/// What one pass has found out, so that it is found out once.
#[derive(Default)]
struct Pass {
    /// The rows of the ledger that are not closed, of the sources that were not
    /// looked at yet.
    open: Option<Vec<BatchRecord>>,
    /// Those of the sources that were, by the start of their ranges.
    of_unit: HashMap<String, Vec<OpenRow>>,
    /// Those of them that were VERIFIED. One that is committed since still holds
    /// its range.
    verified: HashMap<String, Vec<BatchRecord>>,
    /// Sources whose file is gone.
    gone: HashSet<String>,
    /// The rows that are about to be asked about.
    asked: HashSet<String>,
}

impl Pass {
    fn close(&mut self, batch_id: &str) {
        for open in self.of_unit.values_mut() {
            open.retain(|open| open.row.batch_id != batch_id);
        }
    }

    /// The ledger has changed in a way that is not followed here.
    fn forget_the_ledger(&mut self) {
        self.open = None;
        self.of_unit.clear();
        self.verified.clear();
    }
}

/// Whether the file at the path of `window` is the one it was read from.
fn is_at_its_path(window: &RecordedWindow) -> bool {
    #[cfg(unix)]
    let at_path = {
        use std::os::unix::fs::MetadataExt;
        std::fs::metadata(window.source()).ok().map(|md| md.ino())
    };
    #[cfg(not(unix))]
    let at_path: Option<u64> = None;
    let inode = marker_inode(&window.start);
    inode.is_none() || at_path == inode
}

/// Ask the store about `rows`, all of one source and in the order they commit
/// in, one after the other, and send what it says. Those above one that does not
/// check out are left for another time.
async fn ask(
    engine: OwnedPipeline,
    limits: Limits,
    rows: Vec<BatchRecord>,
    places: Arc<Semaphore>,
    unanswered: Arc<AtomicUsize>,
    answers: UnboundedSender<Answer>,
) {
    let Ok(_place) = places.acquire().await else {
        return;
    };
    for rec in rows {
        if unanswered.load(Ordering::Relaxed) >= AWAY_AFTER {
            return;
        }
        let mut check = limits.check(&engine, &rec, None).await;
        let (mut copies, mut twin) = (Copies::default(), None);
        let mut is_good = engine.may_commit_on(check.result);
        if is_good {
            match Box::pin(engine.committed_copy_of(&rec, Some(&limits))).await {
                Ok(found) => copies = found,
                Err(e) => {
                    check = BatchCheck::unreadable(e.to_string());
                    is_good = false;
                }
            }
        } else if !matches!(
            check.result,
            ScrubResult::Unreadable | ScrubResult::UnsupportedVersion
        ) {
            match Box::pin(engine.bad_twin(&rec, &limits)).await {
                Ok(found) => twin = found,
                Err(why) => check = BatchCheck::unreadable(why),
            }
        }
        if check.result == ScrubResult::Unreadable {
            unanswered.fetch_add(1, Ordering::Relaxed);
        } else {
            unanswered.store(0, Ordering::Relaxed);
        }
        if is_good && copies.good.is_none() && engine.config.manifest.verification_receipts {
            // Before the commit, as at a start.
            Box::pin(engine.repair_receipt(&rec, &check)).await;
        }
        let answer = Answer {
            batch_id: rec.batch_id,
            check,
            copies,
            twin,
        };
        // The engine is gone if nobody takes it.
        if answers.send(answer).is_err() || !is_good {
            return;
        }
    }
}

impl OwnedPipeline {
    /// The object of `rec` does not check out. A re-read of its range can have
    /// found it in the store, good then, and committed it under a batch of its
    /// own, or have committed the same bytes in an object of its own that is bad
    /// by now: that batch. `None` when there is none, or one that checks out.
    async fn bad_twin(&self, rec: &BatchRecord, limits: &Limits) -> Result<Option<Twin>, String> {
        let object = crate::rebuild::recorded_object_uri(rec.object_uri.as_deref());
        let digest = crate::rebuild::recorded_digest(rec.object_sha256.as_deref());
        let (Some(object), Some(digest)) = (object, digest) else {
            return Ok(None);
        };
        let (of, name) = (rec.source_type.clone(), &rec.source_name);
        let rows = self
            .store
            .committed_batches_with_digest(of, name, &digest)
            .await
            .map_err(|e| e.to_string())?;
        let mut bad = None;
        for row in rows {
            let of_row = crate::rebuild::recorded_object_uri(row.object_uri.as_deref());
            if of_row.as_ref() != Some(&object) && !is_committed_copy(rec, &row) {
                continue;
            }
            let check = limits.check(self, &row, None).await;
            match check.result {
                ScrubResult::Ok | ScrubResult::Limited => return Ok(None),
                ScrubResult::Unreadable | ScrubResult::UnsupportedVersion => {
                    return Err(check.detail)
                }
                _ => {
                    bad = Some(Twin {
                        batch_id: row.batch_id,
                        object_uri: of_row.unwrap_or_default(),
                        detail: check.detail,
                    })
                }
            }
        }
        Ok(bad)
    }
}

impl Engine {
    /// How many VERIFIED batches of `source_type` wait for the store. They are
    /// not committed, and the log said so.
    pub fn batches_waiting(&self, source_type: &SourceType) -> usize {
        self.late.of(source_type).count()
    }

    /// Recovery: whether VERIFIED rows hold the range of `rec`, a later try at
    /// it, by themselves or with rows that were committed since it failed, and how
    /// that is known.
    pub(super) async fn is_held(
        &self,
        rec: &BatchRecord,
        holders: &Holders,
    ) -> Result<Option<Proof>, VtopError> {
        let verified = holders.of(rec);
        if verified.is_empty() {
            return Ok(None);
        }
        if !is_judged(&rec.source_type) {
            let by: Vec<Shown<'_>> = verified.iter().map(Shown::of).collect();
            return Ok(is_held_by(Shown::of(rec), &by, false));
        }
        // What committed rows hold alone is no matter of the VERIFIED ones.
        let alone = self.archived_since(rec).await?;
        if alone == Archived::Yes(Proof::Shown) {
            return Ok(None);
        }
        // What the committed ones may hold beyond the rows that were read is not known.
        // The VERIFIED ones hold it all the same.
        Ok(match self.archived_with(rec, &verified).await? {
            Archived::Yes(proof) if !alone.is_yes() || proof == Proof::Shown => Some(proof),
            Archived::Yes(_) | Archived::No | Archived::NotKnown => None,
        })
    }

    /// Recovery: the store gave no answer about `rec`.
    pub(super) fn say_not_checked(&self, rec: &BatchRecord, check: &BatchCheck) {
        let Some(suppressed) = self
            .key_notices
            .admit("verified_batch_not_checked", &rec.source_name)
        else {
            return;
        };
        tracing::warn!(
            event = "verified_batch_not_checked",
            batch_id = %rec.batch_id,
            source_type = %rec.source_type,
            source = %rec.source_name,
            range = %ProgressMarker::spanning(&rec.progress_start, &rec.progress_end).range_token(),
            suppressed,
            detail = %check.detail,
            "VERIFIED batch {} of {} could not be read back from the object store: {}. That says \
             nothing about the object, so the batch stays VERIFIED and is not given up. It is \
             checked again, by this engine while it runs and by every start, and committed once \
             the store shows that the object is good. See that the engine can reach the store and \
             may read from it",
            rec.batch_id,
            rec.source_name,
            check.detail,
        );
    }

    /// Recovery: `rec` waits for the store, and its source is read again. Its
    /// object may be missing after all, so its file is kept until that is known.
    pub(super) fn hold_for_the_store(&mut self, rec: &BatchRecord, at_hold: Option<i128>) {
        self.late.push(rec, at_hold);
        // Again: a failed try at the same range that this start closed took the
        // mark of [`Engine::keep_file_of`] with it.
        self.keep_file_of(&RecordedWindow::from_row(rec));
        // Not a loss if the topic is recreated before it is read again.
        self.failed_ranges
            .archived(&rec.progress_start, &rec.progress_end);
    }

    /// Recovery: the source of the rows of `marker`'s content refused to be
    /// rewound. The store is all that has them, as far as the ledger knows.
    pub(super) async fn wait_for_the_store(
        &mut self,
        adapter: &mut dyn SourceAdapter,
        marker: &ProgressMarker,
        error: &dyn std::fmt::Display,
    ) {
        let windows = self.late.in_content_of(marker);
        let Some(first) = windows.first() else {
            return;
        };
        let (count, range) = (windows.len(), first.range());
        tracing::warn!(
            source_type = %marker.source_type(),
            source = marker_source_name(marker),
            batches = count,
            range = %range,
            error = %error,
            "{count} VERIFIED batch(es) of {} (the first: range {range}) wait for the object \
             store, and their source cannot be read again now: {error}. As far as the state store \
             knows, their objects are in the object store; they could not be read, or a batch \
             below them could not. They are checked again and committed once they are good. \
             Nothing of them is lost unless a later line says so",
            marker_source_name(marker),
        );
        for window in windows {
            self.recorded.forget(&window.start);
            match reach(adapter, &window, false).await {
                // Its file is there: it is handed back once it can be opened.
                Some(Reached::Same(_) | Reached::Unopenable(_)) => {
                    self.owed.await_the_file(window);
                }
                Some(Reached::Gone | Reached::Other { .. }) | None => {}
            }
        }
    }

    /// The try `batch_id` at the range of `window` failed, which rows that wait
    /// may hold. Its row stays FAILED, and so with this engine, which closes it
    /// once those rows, or committed ones, are shown to hold the range.
    pub(super) async fn note_late_try(&mut self, window: &RecordedWindow, batch_id: Option<&str>) {
        if !self.late.covers(&window.start, &window.end) {
            return;
        }
        // A try that the ledger has no row of leaves nothing to close.
        let Some(id) = batch_id else {
            return;
        };
        // Without an answer about its row it is judged by its pages.
        if let Ok(Some(row)) = self.store.get_batch(id).await {
            self.late.tries.insert(id.to_owned(), row);
        }
        let row = self.late.tries.get(id);
        let is_told = row.is_some_and(|row| self.late.end_by_another_try(row).is_some());
        self.owed.close_when_archived(window, vec![id.to_owned()]);
        if is_told {
            self.owed.look_at_closing(&window.end);
            self.late.close_now = true;
        }
    }

    /// Let `delete_after_commit` have the file of `window` as far as its range is
    /// concerned, unless a row that waits is of that range.
    pub(super) fn release(&self, adapter: &mut dyn SourceAdapter, window: &RecordedWindow) {
        if !self.late.has_place(window) {
            release_file(adapter, window);
        }
    }

    /// Commit the rows of `source_type` that waited for the store and are good,
    /// and ask about the next ones. Waits for no answer. A pass that is forced
    /// does nothing: the next start looks at the rows again.
    pub(super) async fn settle_late(
        &mut self,
        adapter: &mut dyn SourceAdapter,
        source_type: &SourceType,
        force: bool,
    ) {
        if self.shutting_down {
            self.late.asking.clear();
            return;
        }
        if force || self.batches_waiting(source_type) == 0 {
            return;
        }
        let mut pass = Pass::default();
        // The files of many rows are looked for, one after the other.
        list_names_once(adapter, true);
        self.take_answers(adapter, source_type, &mut pass).await;
        let questions = self.late.questions.entry(source_type.clone()).or_default();
        if questions.may_go_on() {
            self.ask_about_more(adapter, source_type, &mut pass).await;
        }
        list_names_once(adapter, false);
    }

    /// Act on what the store has said since the last pass.
    async fn take_answers(
        &mut self,
        adapter: &mut dyn SourceAdapter,
        source_type: &SourceType,
        pass: &mut Pass,
    ) {
        let of_type = |(_, asking): &(&String, &Asking)| asking.source_type == *source_type;
        let units = self.late.asking.iter().filter(of_type);
        let units: Vec<String> = units.map(|(unit, _)| unit.clone()).collect();
        for unit in units {
            while let Some(asking) = self.late.asking.get_mut(&unit) {
                match asking.answers.try_recv() {
                    Ok(answer) => {
                        asking.rows = asking.rows.saturating_sub(1);
                        Box::pin(self.act_on(adapter, answer, pass)).await;
                    }
                    Err(TryRecvError::Empty) => break,
                    Err(TryRecvError::Disconnected) => {
                        self.late.asking.remove(&unit);
                    }
                }
            }
        }
    }

    async fn ask_about_more(
        &mut self,
        adapter: &mut dyn SourceAdapter,
        source_type: &SourceType,
        pass: &mut Pass,
    ) {
        let mut by_unit = Vec::new();
        for due in self.late.due(source_type) {
            let mut ids = Vec::new();
            for id in due {
                match self.way_to_commit(adapter, &id, pass).await {
                    Ok(_) => {
                        pass.asked.insert(id.clone());
                        ids.push(id);
                    }
                    Err(why) => self.waits(&id, &why),
                }
            }
            by_unit.push(ids);
        }
        let ids = by_unit.concat();
        if ids.is_empty() {
            return;
        }
        let mut rows: HashMap<String, BatchRecord> = match self.store.batches_by_ids(&ids).await {
            Ok(rows) => rows
                .into_iter()
                .map(|row| (row.batch_id.clone(), row))
                .collect(),
            Err(e) => {
                tracing::warn!(error = %e, "could not read the VERIFIED batches that wait for the object store from the ledger; tried again");
                for id in &ids {
                    self.late.put_off(id);
                }
                return;
            }
        };
        for ids in by_unit {
            let mut ask_about = Vec::new();
            for id in ids {
                match rows.remove(&id) {
                    Some(row) if row.state == BatchState::Verified => ask_about.push(row),
                    _ => self.let_go(adapter, &id),
                }
            }
            self.start_asking(source_type, ask_about);
        }
    }

    /// Ask about `rows`, all of one source, beside the passes.
    fn start_asking(&mut self, source_type: &SourceType, rows: Vec<BatchRecord>) {
        let Some(first) = rows.first() else {
            return;
        };
        let unit = unit_key(&first.progress_start);
        let questions = self.late.questions.entry(source_type.clone()).or_default();
        let (places, unanswered) = (
            Arc::clone(&questions.places),
            Arc::clone(&questions.unanswered),
        );
        let (sender, answers) = unbounded_channel();
        let count = rows.len();
        let limits = self.late.limits.clone();
        let task = ask(
            self.owned_pipeline(),
            limits,
            rows,
            places,
            unanswered,
            sender,
        );
        let asking = Asking {
            task: tokio::spawn(task.with_current_subscriber()),
            source_type: source_type.clone(),
            rows: count,
            answers,
        };
        self.late.asking.insert(unit, asking);
    }

    /// The row cannot be committed yet, for the reason `why`. The log says so
    /// about one that has waited for [`SAY_AFTER`].
    fn waits(&mut self, batch_id: &str, why: &str) {
        self.late.put_off(batch_id);
        let row = self.late.get(batch_id);
        let Some(row) = row.filter(|row| row.since.elapsed() >= self.late.say_after) else {
            return;
        };
        let source = row.window.source();
        let Some(suppressed) = self.key_notices.admit("verified_batch_waits", source) else {
            return;
        };
        tracing::warn!(
            event = "verified_batch_waits",
            batch_id,
            source_type = %row.window.start.source_type(),
            source,
            range = %row.window.range(),
            waited_seconds = row.since.elapsed().as_secs(),
            suppressed,
            reason = why,
            "VERIFIED batch {batch_id} of {source} is still not committed: {why}. As far as the \
             state store knows, its object is in the object store. It is looked at again at least \
             once a minute. See `Batches stay VERIFIED` in the runbooks if this goes on"
        );
    }

    /// Act on [`LateRows::early_answer`].
    #[cfg(test)]
    pub(super) async fn act_on_an_early_answer(&mut self, source_type: &SourceType) {
        let mut adapter = self.adapters.remove(source_type).unwrap();
        let answer = self.late.early_answer();
        let mut pass = Pass::default();
        Box::pin(self.act_on(adapter.as_mut(), answer, &mut pass)).await;
        self.adapters.insert(source_type.clone(), adapter);
    }

    /// The row needs no more attention of this process.
    fn let_go(&mut self, adapter: &mut dyn SourceAdapter, batch_id: &str) {
        if let Some(row) = self.late.remove(batch_id) {
            // It may be committed, by this process or by another one.
            self.owed
                .forget_the_walks_of(&row.window.start.source_type(), row.window.source());
            self.release(adapter, &row.window);
        }
    }

    async fn act_on(&mut self, adapter: &mut dyn SourceAdapter, answer: Answer, pass: &mut Pass) {
        let (batch_id, check) = (answer.batch_id.as_str(), &answer.check);
        let rec = match self.store.get_batch(batch_id).await {
            Ok(Some(rec)) if rec.state == BatchState::Verified => rec,
            // Another engine claimed it and has settled it.
            Ok(_) => return self.let_go(adapter, batch_id),
            Err(e) => {
                tracing::warn!(batch_id, error = %e, "could not read a VERIFIED batch that waits for the object store from the ledger; tried again");
                return self.late.put_off(batch_id);
            }
        };
        let recheck = self.judge_recheck(&rec, check);
        verification_mode::count_recheck(&rec, recheck);
        match recheck {
            Recheck::Unreadable => {
                self.say_not_checked(&rec, check);
                return self.late.put_off(batch_id);
            }
            Recheck::UnsupportedVersion => {
                if let Some(row) = self.late.get_mut(batch_id) {
                    row.next = Instant::now() + NEWER_RELEASE_PAUSE;
                }
                return;
            }
            Recheck::Failed | Recheck::Strong | Recheck::SizeOnly => {}
        }
        // Asked again: something below it can have failed since.
        let way = match self.way_to_commit(adapter, batch_id, pass).await {
            Ok(way) => way,
            Err(why) => return self.waits(batch_id, &why),
        };
        if recheck == Recheck::Failed {
            return self.fail_late(adapter, &rec, &answer, pass).await;
        }
        let row = self.late.get(batch_id);
        let is_read_again = row.is_some_and(|row| row.unread.is_empty());
        // A committed batch whose object is bad has the range in name only. Its
        // row is not asked: this batch is what the archive has.
        let has_bad_copy = answer.copies.good.is_none() && answer.copies.is_one_bad;
        if !has_bad_copy && (is_read_again || !is_judged(&rec.source_type)) {
            match self.has_new_copy(&rec, &answer.copies).await {
                Ok(None) => {}
                Ok(Some(id)) => {
                    let why = format!(
                        "batch {id} has committed the same bytes, and its object is checked first"
                    );
                    return self.waits(batch_id, &why);
                }
                Err(e) => {
                    tracing::warn!(batch_id, error = %e, "could not find out whether the range of a VERIFIED batch was archived again; tried again");
                    return self.late.put_off(batch_id);
                }
            }
            match self.is_second_copy(&rec, is_read_again).await {
                // Its source is committed past it. But its row may be what shows
                // that the file was written again, and is kept then.
                Ok(true) if !self.owed.shows_another(&rec.progress_end) => {
                    let object = "it is good";
                    return self
                        .retire_late(adapter, &rec, &Proof::Shown, object, pass)
                        .await;
                }
                Ok(_) => {}
                Err(e) => {
                    tracing::warn!(batch_id, error = %e, "could not find out whether the range of a VERIFIED batch was archived again; tried again");
                    return self.late.put_off(batch_id);
                }
            }
        }
        let closed = match self.close_tries_held_by(&rec).await {
            Ok(closed) => closed,
            Err(e) => {
                tracing::warn!(batch_id, error = %e, "could not close the failed later tries at the range of a VERIFIED batch, which come before its commit; tried again");
                return self.late.put_off(batch_id);
            }
        };
        verification_mode::note_stored_class(&rec, recheck);
        let at_hold = self.late.get(batch_id);
        let at_hold = at_hold.and_then(|row| row.committed_at_hold);
        let held = Unsettled::held_back(&rec, at_hold, recheck);
        // This asks no group coordinator, so it takes none of the time a pass
        // has for commits: the source is committed past the row, or gone.
        let is_settled = match self.renew_before_commit(&rec).await {
            Ok(()) => {
                let commit = self.commit_settled(adapter, &rec, &held, way, answer.copies.good);
                Box::pin(commit).await
            }
            Err(is_lost) => is_lost,
        };
        if !is_settled {
            return self.late.put_off(batch_id);
        }
        let window = RecordedWindow::from_row(&rec);
        let held = self.owed.archived_late(&window, &self.late);
        pass.close(batch_id);
        self.let_go(adapter, batch_id);
        for window in held.iter().chain(&closed) {
            self.release(adapter, window);
        }
    }

    /// The object of `rec` is missing or wrong, which the start could not know:
    /// the batch fails now, and its range is read again or given up.
    async fn fail_late(
        &mut self,
        adapter: &mut dyn SourceAdapter,
        rec: &BatchRecord,
        answer: &Answer,
        pass: &mut Pass,
    ) {
        let (id, check) = (rec.batch_id.as_str(), &answer.check);
        let archived = match self.archived_again_by(rec).await {
            Ok(archived) => archived,
            Err(e) => {
                tracing::warn!(batch_id = id, error = %e, "could not find out whether the range of a VERIFIED batch whose object does not check out was archived again; tried again");
                return self.late.put_off(id);
            }
        };
        if let (Some(twin), Archived::Yes(proof)) = (&answer.twin, &archived) {
            return self.retire_bad_twin(adapter, rec, proof, twin, pass).await;
        }
        // Or its row stays open, as that of any failed batch would.
        if let Archived::Yes(proof) = &archived {
            if !self
                .owed
                .stays_open(rec, is_archived(*proof == Proof::Shown))
            {
                let object = format!("it does not check out: {}", check.detail);
                return self.retire_late(adapter, rec, proof, &object, pass).await;
            }
        }
        // The decision first, as at a start.
        let message = "stale VERIFIED (storage re-check failed after the start)";
        let state = match self.record_replay(rec, message).await {
            Some(state) => state,
            // A row that is FAILED is open too: the next start decides on it.
            None => match self.store.get_batch(id).await {
                Ok(Some(row)) if row.state == BatchState::Failed => row.state,
                _ => return self.late.put_off(id),
            },
        };
        if let Some(mx) = telemetry::metrics() {
            let (tenant, format) = (rec.tenant.as_str(), rec.format.extension());
            let labels = [tenant, rec.source_type.as_str(), format];
            mx.replay_required_total.with_label_values(&labels).inc();
            mx.batches_total
                .with_label_values(&[tenant, rec.source_type.as_str(), format, state.as_str()])
                .inc();
        }
        self.let_go(adapter, id);
        // It is open now, and below what follows.
        pass.forget_the_ledger();
        if archived.is_yes() {
            return;
        }
        let window = RecordedWindow::from_row(rec);
        let why = &check.detail;
        let is_settled = self.owe(adapter, &window, Vec::new(), why, true).await;
        if is_settled && !self.owed.holds(&window) {
            // Another VERIFIED batch holds it, or it was just given up, which was said.
            tracing::warn!(
                batch_id = id,
                source = window.source(),
                range = %window.range(),
                detail = %why,
                "the object of VERIFIED batch {id} does not check out: {why}"
            );
        } else if is_settled {
            tracing::warn!(
                batch_id = id,
                source = window.source(),
                range = %window.range(),
                detail = %why,
                "the object of VERIFIED batch {id} does not check out: {why}. Range {} of {} is \
                 archived again from its file",
                window.range(),
                window.source()
            );
        } else {
            self.report_not_read_again(&rec.source_type, &window.start, &window, why);
        }
    }

    /// The range of `rec` is committed, by a twin whose object is bad.
    /// Nothing reads the range again, and its file may be all that has it.
    async fn retire_bad_twin(
        &mut self,
        adapter: &mut dyn SourceAdapter,
        rec: &BatchRecord,
        proof: &Proof,
        twin: &Twin,
        pass: &mut Pass,
    ) {
        let id = rec.batch_id.as_str();
        let (by, detail) = (&twin.batch_id, &twin.detail);
        let patch = patch_of_retired(rec, proof.not_proven_by());
        if let Err(e) = self.write_superseded(rec, &patch).await {
            tracing::warn!(batch_id = id, error = %e, "could not retire a VERIFIED batch whose range was archived again; tried again");
            return self.late.put_off(id);
        }
        count_superseded(rec);
        let window = RecordedWindow::from_row(rec);
        let what_to_do = if is_judged(&rec.source_type) {
            "Keep the file, which this process does not delete, and archive the range from a copy \
             of it"
        } else {
            "Copy the records out of the topic while it still has them"
        };
        tracing::error!(
            event = "committed_object_does_not_check_out",
            batch_id = id,
            committed_batch_id = %by,
            source = window.source(),
            range = %window.range(),
            object_uri = %twin.object_uri,
            detail = %detail,
            "the object of committed batch {by} does not check out: {detail}. It was good when \
             the batch was committed. Range {} of {} has no other object in the archive, and the \
             engine does not read it again. {what_to_do}. `vtopctl scrub` names the batch too",
            window.range(),
            window.source()
        );
        pass.close(id);
        self.late.remove(id);
        keep_file(adapter, &window, true);
    }

    /// The range of `rec` was read again and is committed in other batches.
    /// `proof` is how that is known, and `object` is what the store said of the
    /// object that `rec` names.
    async fn retire_late(
        &mut self,
        adapter: &mut dyn SourceAdapter,
        rec: &BatchRecord,
        proof: &Proof,
        object: &str,
        pass: &mut Pass,
    ) {
        let id = rec.batch_id.as_str();
        let patch = patch_of_retired(rec, proof.not_proven_by());
        if let Err(e) = self.write_superseded(rec, &patch).await {
            tracing::warn!(batch_id = id, error = %e, "could not retire a VERIFIED batch whose range was archived again; tried again");
            return self.late.put_off(id);
        }
        count_superseded(rec);
        if let Some(by) = proof.not_proven_by() {
            owed::say_without_proof(rec, by);
        } else {
            tracing::info!(
                batch_id = id,
                "the range of VERIFIED batch {id} was read again and other batches have committed it, \
                 so this one is retired as SUPERSEDED. The store answered about its object: {object}. \
                 Nothing to do"
            );
        }
        pass.close(id);
        self.let_go(adapter, id);
    }

    /// The batch that has committed the range and the bytes of `rec` in another
    /// object since the store was asked, which found no such one. Nothing is
    /// retired for an object that was not checked.
    async fn has_new_copy(
        &self,
        rec: &BatchRecord,
        known: &Copies,
    ) -> Result<Option<String>, VtopError> {
        let digest = crate::rebuild::recorded_digest(rec.object_sha256.as_deref());
        let Some(digest) = digest.filter(|_| known.good.is_none()) else {
            return Ok(None);
        };
        let (of, name) = (rec.source_type.clone(), &rec.source_name);
        let rows = self
            .store
            .committed_batches_with_digest(of, name, &digest)
            .await?;
        let copy = rows.into_iter().find(|row| is_committed_copy(rec, row));
        Ok(copy.map(|row| row.batch_id))
    }

    /// Whether batches that were made after `rec`, whose object is good, have
    /// committed its range and are proven to have its bytes. The pages of a file
    /// are no proof: it can have been written again behind the first one. Without
    /// a proof `rec` is committed too, and the range may be archived twice.
    /// `is_read_again`: this process has committed all of the range. Not asked
    /// when a copy in another object is known to be bad, or was not checked
    /// ([`Self::has_new_copy`]).
    async fn is_second_copy(
        &self,
        rec: &BatchRecord,
        is_read_again: bool,
    ) -> Result<bool, VtopError> {
        // Of a partition that is known by the id of the topic.
        if is_read_again && !is_judged(&rec.source_type) {
            return Ok(true);
        }
        if let Some(digest) = crate::rebuild::recorded_digest(rec.object_sha256.as_deref()) {
            let (of, name) = (rec.source_type.clone(), &rec.source_name);
            let rows = self
                .store
                .committed_batches_with_digest(of, name, &digest)
                .await?;
            let range = span(&rec.progress_start, &rec.progress_end);
            let object = crate::rebuild::recorded_object_uri(rec.object_uri.as_deref());
            // In the object of `rec`, which was just checked.
            if rows.iter().any(|row| {
                (&row.created_at, &row.batch_id) > (&rec.created_at, &rec.batch_id)
                    && crate::rebuild::recorded_object_uri(row.object_uri.as_deref()) == object
                    && same_content(&row.progress_start, &rec.progress_start)
                    && span(&row.progress_start, &row.progress_end) == range
            }) {
                return Ok(true);
            }
        }
        self.proven_archived_since(rec).await
    }

    /// Whether another batch has committed the range of `rec`, whose object is
    /// missing or wrong: one of this process, or one the ledger shows, as far as
    /// the pages of its bytes tell.
    async fn archived_again_by(&self, rec: &BatchRecord) -> Result<Archived, VtopError> {
        // A file can have been written again: the ledger has what was committed
        // of it.
        if !is_judged(&rec.source_type) {
            let row = self.late.get(&rec.batch_id);
            if row.is_some_and(|row| row.unread.is_empty()) {
                return Ok(Archived::Yes(Proof::Shown));
            }
        }
        if let Some(digest) = crate::rebuild::recorded_digest(rec.object_sha256.as_deref()) {
            let (of, name) = (rec.source_type.clone(), &rec.source_name);
            let rows = self
                .store
                .committed_batches_with_digest(of, name, &digest)
                .await?;
            let range = span(&rec.progress_start, &rec.progress_end);
            if rows.iter().any(|row| {
                same_content(&row.progress_start, &rec.progress_start)
                    && span(&row.progress_start, &row.progress_end) == range
            }) {
                return Ok(Archived::Yes(Proof::Shown));
            }
        }
        self.archived_since(rec).await
    }

    /// How the row may be committed if its object is good, or what it has to
    /// wait for.
    async fn way_to_commit(
        &mut self,
        adapter: &mut dyn SourceAdapter,
        batch_id: &str,
        pass: &mut Pass,
    ) -> Result<Way, String> {
        let Some(row) = self.late.get(batch_id) else {
            return Err("it is settled".to_owned());
        };
        // Or its range is committed again: it is retired, whatever its file is
        // doing.
        if row.is_below || row.unread.is_empty() {
            return Ok(Way::InTheLedger);
        }
        let (window, unit) = (row.window.clone(), row.unit.clone());
        let (from, to) = span(&window.start, &window.end);
        if adapter.source_replaced(&window.end) {
            return Ok(Way::WithItsSource);
        }
        let through = adapter.committed_through(&window.end);
        if held_row_may_settle(through, row.committed_at_hold, to) {
            return Ok(Way::WithItsSource);
        }
        // A partition is read on from the range, or above it. Its commit is what
        // says that nothing below is open.
        if !is_judged(&window.start.source_type()) {
            return Err(
                "its partition has not committed anything above it. A partition that gets no new \
                 records commits nothing"
                    .to_owned(),
            );
        }
        let waits_below = self.late.rows.iter().any(|row| {
            row.unit == unit
                && row.from() < from
                && !pass.asked.contains(&row.rec.batch_id)
                && same_content(&row.window.start, &window.start)
        });
        if waits_below {
            return Err("a batch below it in the same source waits too".to_owned());
        }
        if self.is_in_hand(&unit, to) {
            return Err("what is below it in the same source is being archived".to_owned());
        }
        if !pass.gone.contains(&unit) {
            match reach(adapter, &window, false).await {
                Some(Reached::Gone) => {
                    pass.gone.insert(unit);
                }
                Some(Reached::Other { .. }) => {}
                // Under another name, and no re-read of it is planned. One that is
                // owed is: it goes on to the end of the file, which nothing else
                // reads.
                Some(Reached::Same(_))
                    if !is_at_its_path(&window)
                        && adapter.read_position(&window.end).is_none()
                        && !self.owed.holds(&window) => {}
                Some(Reached::Same(_)) => {
                    let is_not_open =
                        !is_at_its_path(&window) && adapter.read_position(&window.end).is_none();
                    let why = if is_not_open {
                        "its file was renamed and could not be opened yet to be read again. The \
                         engine tries that again"
                    } else {
                        "its file is there, and is read again to archive its range"
                    };
                    return Err(why.to_owned());
                }
                Some(Reached::Unopenable(e)) => {
                    return Err(format!(
                        "its file is there and cannot be opened or read: {e}. Make it readable"
                    ))
                }
                None => return Err("its row does not say which file it is of".to_owned()),
            }
        }
        if let Some(why) = self.is_open_below(&window, pass).await {
            return Err(why);
        }
        Ok(Way::InTheLedger)
    }

    /// Whether records of `unit` below `to` were read and are not settled.
    fn is_in_hand(&self, unit: &str, to: i128) -> bool {
        let below = |start: &ProgressMarker| unit_key(start) == unit && start_position(start) < to;
        let buffered = self
            .pending
            .values()
            .filter_map(|buf| buf.batcher.first_marker());
        let on_the_wire = self.inflight.values().flatten();
        buffered.into_iter().any(below) || on_the_wire.map(|e| &e.window.start).any(below)
    }

    /// What says that a range of the content of `window`, below it, is neither
    /// archived nor asked about in this pass, if one is. An error of the ledger
    /// is no answer: the row waits.
    async fn is_open_below(&mut self, window: &RecordedWindow, pass: &mut Pass) -> Option<String> {
        let is_open = |range: String| {
            format!(
                "range {range} below it in the same source failed and is not archived. While that \
                 is so, nothing above it is committed"
            )
        };
        if let Some(of) = self.owed.open_below(window, &self.late) {
            return Some(is_open(of.range()));
        }
        let unit = unit_key(&window.start);
        if !pass.of_unit.contains_key(&unit) {
            let source_type = window.start.source_type();
            match self.open_rows_of(source_type, &unit, pass).await {
                Ok(open) => {
                    pass.of_unit.insert(unit.clone(), open);
                }
                Err(e) => {
                    return Some(format!(
                        "the open batches of the ledger could not be read: {e}"
                    ));
                }
            }
        }
        let from = start_position(&window.start);
        for open in pass.of_unit.get_mut(&unit).into_iter().flatten() {
            let row = &open.row;
            if start_position(&row.progress_start) >= from {
                break;
            }
            if pass.asked.contains(&row.batch_id)
                || !same_content(&row.progress_start, &window.start)
            {
                continue;
            }
            if row.state == BatchState::Verified {
                return Some(format!(
                    "batch {} below it in the same source is VERIFIED and not committed",
                    row.batch_id
                ));
            }
            let is_archived = match open.is_archived {
                Some(is_archived) => is_archived,
                None => {
                    let verified = pass.verified.get(&unit).map_or(&[][..], Vec::as_slice);
                    match self.archived_with(row, verified).await {
                        Ok(archived) => archived.is_yes(),
                        Err(e) => return Some(format!("the ledger could not be read: {e}")),
                    }
                }
            };
            open.is_archived = Some(is_archived);
            if !is_archived {
                return Some(is_open(RecordedWindow::from_row(row).range()));
            }
        }
        None
    }

    /// The rows of `unit` that are not closed, in the order of their ranges. A pass
    /// is over the sources of one type.
    async fn open_rows_of(
        &self,
        source_type: SourceType,
        unit: &str,
        pass: &mut Pass,
    ) -> Result<Vec<OpenRow>, VtopError> {
        let all = match pass.open.take() {
            Some(all) => all,
            None => self.store.list_incomplete_batches_of(source_type).await?,
        };
        let (of_unit, others): (Vec<_>, Vec<_>) = all
            .into_iter()
            .partition(|row| unit_key(&row.progress_start) == unit);
        pass.open = Some(others);
        let verified = of_unit.iter().filter(|r| r.state == BatchState::Verified);
        let verified = verified.cloned().collect();
        pass.verified.insert(unit.to_owned(), verified);
        let open = of_unit.into_iter().map(|row| OpenRow {
            row,
            is_archived: None,
        });
        let mut open: Vec<OpenRow> = open.collect();
        open.sort_by_key(|open| start_position(&open.row.progress_start));
        Ok(open)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(id: &str, path: &str, from: u64, to: u64) -> BatchRecord {
        let page = |sha: &str| ContentFingerprint {
            len: 4_096,
            sha256: sha.to_owned(),
        };
        let marker = ProgressMarker::File {
            path: path.to_owned(),
            inode: Some(7),
            start_byte: from,
            end_byte: to,
            file_size: to,
            mtime: String::new(),
            content_fingerprint: Some(page("first")),
            tail_fingerprint: Some(page(&format!("t{to}"))),
            ctime: None,
            prefix_digest: None,
            born: None,
        };
        let mut rec = vtop_state::test_battery::sample_record(id);
        rec.source_type = SourceType::File;
        rec.source_name = path.to_owned();
        rec.state = BatchState::Verified;
        rec.resume = None;
        (rec.progress_start, rec.progress_end) = (marker.clone(), marker);
        rec
    }

    /// An object is waited for as long as its size takes, where the backend does
    /// not show its bytes. A start does not outlast its claim over one, and does
    /// not go on asking a store that does not answer.
    #[test]
    fn a_batch_is_asked_about_for_as_long_as_its_size_takes() {
        const GIB: i64 = 1024 * 1024 * 1024;
        let limits = Limits::default();
        let secs = Duration::from_secs;
        for (size, more) in [
            (None, 0),
            (Some(-1), 0),
            (Some(0), 0),
            (Some(5 * GIB), 10_240),
        ] {
            let mut rec = row("sized", "/a", 0, 10);
            rec.object_size_bytes = size;
            assert_eq!(limits.for_all_of(&rec), secs(60 + more), "{size:?}");
        }
        let rows = LateRows::default();
        for waited in [0, 59] {
            assert_eq!(rows.patience_at_start(secs(waited)), Some(secs(300)));
        }
        for waited in [60, 61] {
            assert_eq!(rows.patience_at_start(secs(waited)), None);
        }
    }

    /// Both kinds of backend against a store that says nothing.
    #[tokio::test]
    async fn a_question_without_an_answer_ends() {
        let disk = tempfile::tempdir().unwrap();
        let shows = vtop_upload::localfs_backend::LocalFsBackend::new(disk.path());
        let whole = vtop_upload::MockBackend::new();
        let (shows, whole): (&dyn UploadBackend, &dyn UploadBackend) = (&shows, &whole);
        let limits = Limits {
            idle: Duration::from_secs(1),
            whole: Duration::from_secs(2),
            ..Limits::default()
        };
        let mut rec = row("silent", "/a", 0, 10);
        rec.object_size_bytes = Some(512 * 1024);
        let at_most = Some(Duration::ZERO);
        for (backend, at_most, within) in [
            (shows, None, 1),
            (whole, None, 3),
            (shows, at_most, 0),
            (whole, at_most, 0),
        ] {
            let began = Instant::now();
            let never = std::future::pending::<()>();
            let why = limits.wait(backend, &rec, at_most, never).await;
            assert_eq!(why.unwrap_err(), format!("no answer within {within} s"));
            assert!(began.elapsed().as_secs() >= within);
        }
    }

    /// A mount that hangs keeps the threads of a few questions, and no more.
    #[tokio::test]
    async fn a_mount_that_hangs_is_not_asked_for_ever() {
        let limits = Limits::default();
        let mount = Arc::new(Semaphore::new(0));
        for left in (0..LEFT_BEHIND).rev().chain([0]) {
            let mount = Arc::clone(&mount);
            limits.leave_behind(async move {
                drop(mount.acquire().await);
                BatchCheck::unreadable("too late")
            });
            assert_eq!(limits.left_behind.available_permits(), left);
        }
        // It answers after all.
        mount.add_permits(1);
        let all = limits.left_behind.acquire_many(LEFT_BEHIND as u32);
        let all = tokio::time::timeout(Duration::from_secs(60), all).await;
        assert!(all.unwrap().is_ok());
    }

    /// A range that is owed and that a waiting batch holds keeps nothing above
    /// it back: that batch does, until it is committed.
    #[test]
    fn an_owed_range_is_open_unless_a_batch_that_waits_holds_it() {
        let mut late = LateRows::default();
        let mut owed = owed::OwedRanges::default();
        for (id, from, to) in [("lower", 0, 10), ("upper", 10, 20)] {
            late.push(&row(id, "/a", from, to), None);
        }
        let above = late.rows[1].window.clone();
        owed.await_the_file(late.rows[0].window.clone());
        assert!(owed.open_below(&above, &late).is_none());
        late.remove("lower");
        assert!(owed.open_below(&above, &late).is_some());
    }

    /// A batch that waited is committed. What it holds is let go of, whether it
    /// was still to be handed back to its source or was being read again.
    #[test]
    fn a_waiting_batch_lets_go_of_what_it_held() {
        let mut late = LateRows::default();
        for (id, from, to) in [("batch", 0, 10), ("above", 10, 20)] {
            late.push(&row(id, "/a", from, to), None);
        }
        let of = |id: &str, from, to| {
            let mut window = RecordedWindow::from_row(&row(id, "/a", from, to));
            window.batch_id = Some(id.to_owned());
            window
        };
        let (owed_part, read_part) = (of("batch", 0, 4), of("batch", 4, 10));
        let mut owed = owed::OwedRanges::default();
        owed.await_the_file(owed_part.clone());
        owed.await_reread(read_part.clone(), Vec::new());
        owed.await_reread(of("none", 20, 30), Vec::new());
        let held = owed.archived_late(&late.rows[0].window.clone(), &late);
        let mut ends: Vec<_> = held.iter().map(|w| end_position(&w.end)).collect();
        ends.sort_unstable();
        assert_eq!(ends, [4, 10]);
    }

    /// Records of a partition were committed over the range of a batch that waits.
    /// They are its records only if both have the same topic id.
    #[test]
    fn an_unknown_topic_id_shows_nothing() {
        let marker = |id: Option<&str>| ProgressMarker::Kafka {
            topic: "t".to_owned(),
            topic_id: id.map(str::to_owned),
            partition: 0,
            start_offset: 0,
            end_offset: 9,
            consumer_group: "g".to_owned(),
        };
        for (before, now, is_shown) in [
            (Some("a"), Some("a"), true),
            (Some("a"), Some("b"), false),
            (Some("a"), None, false),
            (None, Some("a"), false),
            (None, None, false),
        ] {
            let mut rec = row("1", "t", 0, 10);
            rec.source_type = SourceType::Kafka;
            (rec.progress_start, rec.progress_end) = (marker(before), marker(before));
            let mut late = LateRows::default();
            late.push(&rec, None);
            late.archived_again(&marker(now), &marker(now));
            let is_read = late.rows[0].unread.is_empty();
            assert_eq!(is_read, is_shown, "{before:?}, then {now:?}");
        }
    }

    /// Two batches wait, and a whole file is read again in one piece. A try that
    /// has no digest, because the file was deleted, is held by them as an earlier
    /// one with the same object is. Not with another object, or above byte 0.
    #[test]
    fn a_try_without_a_digest_is_told_by_one_with_the_same_object() {
        use vtop_core::types::PrefixDigest;
        let digest = |bytes: &[u8]| {
            let mut chain = vtop_core::checksum::PrefixChain::new();
            chain.update(bytes);
            chain.digest()
        };
        let of = |id: &str, from, to, below: Option<PrefixDigest>, object: &str| {
            let mut rec = row(id, "/a", from, to);
            rec.progress_end = rec.progress_end.with_prefix_digest(below);
            rec.object_sha256 = Some(object.repeat(64));
            rec
        };
        let all = Some(digest(b"all"));
        for (from, earlier, object, is_held) in [
            (0, &all, "c", true),
            (0, &None, "c", false),
            (0, &Some(digest(b"other")), "c", false),
            (0, &all, "d", false),
            (10, &all, "c", false),
        ] {
            let at = format!("from {from}, digest {earlier:?}, object {object}");
            let mut late = LateRows::default();
            late.push(&of("1", 0, 5_000, None, "a"), None);
            late.push(&of("2", 5_000, 10_000, all.clone(), "b"), None);
            let tries = [
                of("3", from, 10_000, earlier.clone(), "c"),
                of("4", from, 10_000, None, object),
            ];
            let last = RecordedWindow::from_row(&tries[1]);
            for failed in tries {
                late.tries.insert(failed.batch_id.clone(), failed);
            }
            assert_eq!(late.holds(&last), is_held, "{at}");
        }
    }

    /// Many files with a row each, and one file with many rows.
    #[test]
    fn a_pass_looks_at_a_bounded_number_of_rows_in_range_order() {
        let mut late = LateRows::default();
        for at in (0..5_000u64).rev() {
            late.push(&row(&at.to_string(), "/a", at * 10, at * 10 + 10), None);
        }
        let first = (0..ROWS_OF_ONE_SOURCE).map(|at| at.to_string());
        let first: Vec<String> = first.collect();
        assert_eq!(late.due(&SourceType::File), std::slice::from_ref(&first));
        assert!(late.due(&SourceType::Kafka).is_empty());
        for id in &first {
            late.put_off(id);
        }
        let next = &late.due(&SourceType::File)[0];
        assert_eq!(next[0], ROWS_OF_ONE_SOURCE.to_string());
        // The pause doubles, up to a minute.
        for _ in 0..10 {
            late.put_off("0");
        }
        let row_0 = late.get_mut("0").unwrap();
        assert_eq!(row_0.pause, LONGEST_PAUSE);
        assert!(row_0.next > Instant::now() + LONGEST_PAUSE / 2);
        // The ones above a row that is settled are looked at at once.
        late.remove("1");
        assert_eq!(late.due(&SourceType::File)[0][0], "0");

        let mut late = LateRows::default();
        for at in 0..100 {
            late.push(&row(&at.to_string(), &format!("/{at}"), 0, 10), None);
        }
        let due = late.due(&SourceType::File);
        assert_eq!(due.len(), ROWS_AT_ONCE);
        assert!(due.iter().all(|of_unit| of_unit.len() == 1));
    }

    /// The store does not answer about the first of a file's many rows, and all
    /// that were taken with it wait for that answer. The rows of another file are
    /// asked about all the same.
    #[tokio::test]
    async fn a_file_with_many_rows_leaves_room_for_the_others() {
        let mut late = LateRows::default();
        for at in 0..2 * ROWS_AT_ONCE as u64 {
            late.push(&row(&at.to_string(), "/a", at * 10, at * 10 + 10), None);
        }
        let due = late.due(&SourceType::File);
        assert_eq!(due.len(), 1);
        let (_no_answer, answers) = unbounded_channel();
        let asking = Asking {
            task: tokio::spawn(std::future::pending()),
            source_type: SourceType::File,
            rows: due[0].len(),
            answers,
        };
        let unit = late.rows[0].unit.clone();
        late.asking.insert(unit, asking);
        assert!(late.due(&SourceType::File).is_empty(), "/a is asked about");
        late.push(&row("other", "/b", 0, 10), None);
        assert_eq!(late.due(&SourceType::File), [["other"]]);
    }

    /// A store that is away is asked again after a pause, by a few at first.
    #[test]
    fn a_store_that_is_away_is_not_asked_by_every_pass() {
        let mut questions = Questions::default();
        let unanswered = Arc::clone(&questions.unanswered);
        unanswered.store(AWAY_AFTER - 1, Ordering::Relaxed);
        assert!(questions.may_go_on());
        unanswered.store(AWAY_AFTER, Ordering::Relaxed);
        let mut last = Duration::ZERO;
        for pause in [1, 2, 4, 8, 10, 10] {
            if last.is_zero() {
                assert!(!questions.may_go_on(), "away since now");
            }
            assert!(!questions.may_go_on());
            let (until, next) = questions.away.unwrap();
            assert_eq!(next.as_secs(), pause);
            assert!(next >= last);
            last = next;
            // The pause is over: a question is asked, and has no answer.
            questions.away = Some((until.checked_sub(next).unwrap(), next));
            assert!(questions.may_go_on());
            assert_eq!(unanswered.load(Ordering::Relaxed), AWAY_AFTER - 1);
            unanswered.store(AWAY_AFTER, Ordering::Relaxed);
        }
        unanswered.store(0, Ordering::Relaxed);
        assert!(questions.may_go_on());
        assert!(questions.away.is_none());
    }
}
