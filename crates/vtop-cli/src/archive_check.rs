//! Asking the object store for the archive of a file, before the file is
//! deleted (`sources.file.delete_after_commit`).
//!
//! The ledger says that a batch was verified in the store when it was
//! committed. For a batch of an earlier process that can be long ago: the
//! objects can have expired, or the bucket was made anew. The file is then the
//! only copy. So the store is asked for the object and the manifest of every
//! batch the file consists of ([`FileSource::archives_to_ask`] says which
//! files). That can take thousands of requests, so it is done beside the read
//! passes, a few requests at a time.
//!
//! The ledger can also have a range of the file that is not archived. A start
//! leaves a batch to another engine name while that one's claim runs, reads on
//! behind it, and the file looks archived to its end. So a file is kept while a
//! batch that failed, or is not finished, read a part of it and no committed batch
//! that was made after it holds that part ([`Waiting`]).
//!
//! And what failed is read again, from a file that can have been changed by then.
//! What that read archived is not what the first one saw, and the file can hold
//! the first one's bytes again: then it has the only copy. So a file of which a
//! range was read again is held against the digest of those reads ([`ReadAgain`]).

use std::collections::hash_map::DefaultHasher;
use std::collections::{HashMap, HashSet, VecDeque};
use std::hash::{Hash, Hasher};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures::stream::{self, StreamExt};
use tokio::sync::mpsc::{unbounded_channel, UnboundedReceiver, UnboundedSender};
use tokio::task::{JoinError, JoinHandle};
use vtop_adapters::file_source::{
    ArchiveAnswer, ArchiveQuestion, EndsHeld, EveryEnd, FirstPage, SameBytes, STORE_ANSWER_HOLDS,
};
use vtop_adapters::FileSource;
use vtop_core::checksum::sha256_from_hex;
use vtop_core::errors::VtopError;
use vtop_core::state_machine::BatchState;
use vtop_core::types::{ContentFingerprint, ProgressMarker, SourceType};
use vtop_state::{BatchRecord, StateStore};
use vtop_upload::UploadBackend;

use crate::engine::has_other_bytes;

/// The most files one round asks for.
pub(crate) const FILES_PER_ROUND: usize = 1_000;
const FILES_AT_ONCE: usize = 4;
const REQUESTS_PER_FILE: usize = 4;
/// Rows of a file read from the ledger at once.
const ROWS_PER_PAGE: u32 = 500;
/// How much of a file is read at once to compare it. A stop waits for that.
const COMPARED_AT_ONCE: u64 = 64 << 20;
const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
/// After this many files without an answer the round ends: a store that does
/// not answer is not asked for each of the others.
const MAX_UNANSWERED: usize = 8;

/// How often the whole ledger is read for one round. Once is enough for files
/// that were renamed and for copies. Each further time finds what the original
/// of a copy was itself a copy of.
const MOST_SCANS: usize = 8;

/// How often a line says how many files are kept.
const SAID_EVERY: Duration = Duration::from_secs(60);

/// Files that are kept for one reason, until a line says how many they are. The
/// next round can come a second after the last one, and the line does not: what
/// it leaves out is in the next.
#[derive(Default)]
pub(crate) struct Kept {
    /// By path: a file can be looked at more than once in a minute.
    files: HashSet<String>,
    /// Why the first of them is.
    first: Option<String>,
    said: Option<Instant>,
}

impl Kept {
    fn add(&mut self, path: &str, why: Option<String>) {
        self.files.insert(path.to_owned());
        if self.first.is_none() {
            self.first = why;
        }
    }

    /// How many files there are since this last gave an answer, and why the
    /// first is kept, if that is to be said now: at most once a minute, unless
    /// it is the `last` chance to.
    pub fn next_line(&mut self, last: bool) -> Option<(usize, String)> {
        let is_due = last || self.said.is_none_or(|said| said.elapsed() >= SAID_EVERY);
        let first = self.first.take_if(|_| is_due)?;
        self.said = Some(Instant::now());
        Some((std::mem::take(&mut self.files).len(), first))
    }
}

/// The files that are not deleted, for all rounds.
#[derive(Default)]
pub(crate) struct KeptFiles {
    /// Without an answer, the ones that were skipped included.
    pub unknown: Kept,
    /// With a range that is not archived ([`Waiting`]).
    pub range_open: Kept,
    /// With a part that the ledger has no committed row of
    /// ([`ArchiveAnswer::NoRow`]).
    pub no_row: Kept,
}

/// What is held for one file does not grow with its history: its other names,
/// and the rows that a copy can have been read on from, the newest first. A file
/// with more names has no answer, and is kept. For more such rows the ledger is
/// read again.
const MOST_NAMES: usize = 64;
const MOST_ENDINGS: usize = 16;
/// So many batches that were retired as SUPERSEDED, and read a part of the file
/// that no committed one was found for. With more it has no answer.
const MOST_RETIRED: usize = 64;

/// A file of which a range was read again, or whose rows do not say when it was made,
/// is compared with the digests of so many batches at most ([`ReadAgain`]). One takes
/// 40 bytes, so that is 5 MB for a file, up to three times that for a moment while the
/// list grows, and [`FILES_AT_ONCE`] files are looked at at a time. With more, nothing
/// shows that it is archived, and it is kept.
const MOST_ENDS: usize = 1 << 17;
/// And of all files together that wait for a scan of the ledger: 42 MB at the most, as a
/// list that grew can have room for twice as many. For one too many there is no answer in
/// this round.
const MOST_ENDS_WAITING: usize = FILES_AT_ONCE * MOST_ENDS;

/// Rows of one instant come in no order, and are looked at together. An engine
/// gives no two rows the same time since v0.12.7. Before that a coarse clock did,
/// for a few. With more than so many, the search has no answer.
const MOST_OF_ONE_INSTANT: usize = 1_000;

/// A round that is under way. Dropped, it ends.
pub(crate) struct Check {
    task: JoinHandle<()>,
    answers: UnboundedReceiver<Answered>,
    /// Files that the store or the ledger gave no answer for.
    unanswered: usize,
}

impl Drop for Check {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl Check {
    pub fn start(
        store: Arc<dyn StateStore>,
        backend: Arc<dyn UploadBackend>,
        questions: Vec<ArchiveQuestion>,
    ) -> Self {
        let (sender, answers) = unbounded_channel();
        Self {
            task: tokio::spawn(ask(store, backend, questions, sender)),
            answers,
            unanswered: 0,
        }
    }

    /// Give `files` the answers that are there or come by `until`. Whether that
    /// was the last one. Each file that is `kept` is named, at DEBUG.
    pub async fn hand_over(
        &mut self,
        files: &mut FileSource,
        until: Instant,
        kept: &mut KeptFiles,
    ) -> bool {
        loop {
            let next = tokio::time::timeout_at(until.into(), self.answers.recv()).await;
            let answered = match next {
                Err(_) => return false,
                Ok(None) => return true,
                Ok(Some(answered)) => answered,
            };
            let path = &answered.question.path;
            if let Some(what) = answered.held {
                tracing::debug!(
                    event = "archive_range_open",
                    path,
                    "{path} is not deleted: no committed batch holds {what}"
                );
                kept.range_open.add(path, Some(what));
            } else if matches!(
                answered.answer,
                ArchiveAnswer::Unknown | ArchiveAnswer::Skipped
            ) {
                self.unanswered += usize::from(matches!(answered.why, Some(NoAnswer::Store(_))));
                let why = answered.why.map(|why| format!("{path}: {why}"));
                tracing::debug!(
                    event = "archive_unknown",
                    path,
                    "{path} is not deleted: {}",
                    why.as_deref()
                        .unwrap_or("it was not asked for in this round")
                );
                kept.unknown.add(path, why);
            }
            if let ArchiveAnswer::NoRow { from, to } = answered.answer {
                tracing::debug!(
                    event = "archive_no_row",
                    path,
                    from,
                    to,
                    "{path} is not deleted: the ledger has no committed batch of bytes {from} to \
                     {to} of it"
                );
                let part = format!("bytes {from} to {to} of {path}");
                kept.no_row.add(path, Some(part));
            }
            files.archive_answered(&answered.question, answered.answer, answered.began);
        }
    }

    /// The error a round that has given its last answer ended with, if any.
    pub async fn failure(&mut self) -> Option<JoinError> {
        (&mut self.task).await.err()
    }

    /// Whether the round ended because the store does not answer.
    pub fn gave_up(&self) -> bool {
        self.unanswered >= MAX_UNANSWERED
    }
}

/// Why there is no answer for a file.
#[derive(Debug, Clone, PartialEq)]
enum NoAnswer {
    /// The store or the ledger gave none, and will hardly give one for the next
    /// file.
    Store(String),
    /// It is about this file.
    File(String),
}

impl std::fmt::Display for NoAnswer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let (Self::Store(why) | Self::File(why)) = self;
        f.write_str(why)
    }
}

/// The answer for one file, handed over as soon as it is known.
struct Answered {
    question: ArchiveQuestion,
    answer: ArchiveAnswer,
    /// When the store was first asked about the file.
    began: Instant,
    why: Option<NoAnswer>,
    /// The batch that keeps the file: [`Waiting`]. The answer is
    /// [`ArchiveAnswer::Unknown`] then, and says nothing about the store.
    held: Option<String>,
}

/// Ask for the archive of each file of `questions`, and send the answers.
async fn ask(
    store: Arc<dyn StateStore>,
    backend: Arc<dyn UploadBackend>,
    questions: Vec<ArchiveQuestion>,
    answers: UnboundedSender<Answered>,
) {
    let round = Round {
        store,
        backend,
        answers,
        unanswered: AtomicUsize::new(0),
        ends_waiting: AtomicUsize::new(0),
    };
    // Read before the committed rows: one that is committed meanwhile is then
    // in both, and covers itself.
    let unfinished = round.store.list_incomplete_batches_of(SourceType::File);
    let unfinished = match unfinished.await {
        Ok(rows) => Arc::new(Unfinished::new(rows)),
        Err(e) => {
            for question in questions {
                let file = Asked::new(question, &Unfinished::default());
                if round.is_over() {
                    round.skip(file);
                } else {
                    round.send(file, Err(unread(&e))).await;
                }
            }
            return;
        }
    };
    let partly: Vec<Option<Asked>> = stream::iter(questions)
        .map(|question| round.under_its_name(Asked::new(question, &unfinished)))
        .buffer_unordered(FILES_AT_ONCE)
        .collect()
        .await;
    let partly: Vec<Asked> = partly.into_iter().flatten().collect();
    if round.is_over() {
        for file in partly {
            round.skip(file);
        }
        return;
    }
    if partly.is_empty() {
        return;
    }
    let files = partly.len();
    let scans = round.under_other_names(partly, &unfinished).await;
    tracing::debug!(
        files,
        scans,
        "looked for the rows of {files} file(s) under other names: read the ledger {scans} time(s)"
    );
}

struct Round {
    store: Arc<dyn StateStore>,
    backend: Arc<dyn UploadBackend>,
    answers: UnboundedSender<Answered>,
    unanswered: AtomicUsize,
    /// How many ends the files that wait for a scan hold ([`MOST_ENDS_WAITING`]).
    ends_waiting: AtomicUsize,
}

/// The batches of files that are not finished, by the file: there can be as many
/// as there are files, and each file is held against its own only.
#[derive(Default)]
struct Unfinished {
    by_inode: HashMap<u64, Vec<BatchRecord>>,
    /// The rows without an inode, by path.
    by_path: HashMap<String, Vec<BatchRecord>>,
}

impl Unfinished {
    fn new(rows: Vec<BatchRecord>) -> Self {
        let mut of = Self::default();
        for row in rows {
            let known = Range::of(&row).map(|range| (range.inode, range.path.to_owned()));
            match known {
                Some((Some(inode), _)) => of.by_inode.entry(inode).or_default().push(row),
                Some((None, path)) => of.by_path.entry(path).or_default().push(row),
                None => {}
            }
        }
        of
    }

    /// Of the file with `inode` that was read at `path`.
    fn of(&self, inode: Option<u64>, path: &str) -> impl Iterator<Item = &BatchRecord> {
        let of_inode = inode.and_then(|inode| self.by_inode.get(&inode));
        let of_path = self.by_path.get(path);
        of_inode.into_iter().chain(of_path).flatten()
    }
}

/// A file that is being asked for. Never copied: what is found of it can be much.
struct Asked {
    question: ArchiveQuestion,
    began: Instant,
    /// The bytes no batch was found for yet.
    open: Vec<(u64, u64)>,
    /// How many batches were.
    batches: usize,
    waiting: Vec<Waiting>,
    again: ReadAgain,
}

/// What the rows that archived a file say of the parts that were read again after
/// a read of them had failed.
///
/// The row of a range below the position of its source says that it is of such a
/// read. A read through the descriptor of a file that had left its path is known
/// in the process that made it ([`ArchiveQuestion::read_apart`]), and then every
/// row is looked at.
#[derive(Default)]
struct ReadAgain {
    /// Where those rows end, with the digest of what was read below that. And where
    /// the rows end that do not say when the file was made: a release before v0.13.0
    /// wrote them, and it can have retired a failed batch of what was written over
    /// their range later.
    ends: Vec<(u64, [u8; 32])>,
    /// There were more than [`MOST_ENDS`]. None is held then.
    more_ends: bool,
    /// Whether a part of the file was read again.
    is_any_again: bool,
    /// The lowest that has none.
    without: Option<(u64, u64)>,
    /// The lowest of the other rows that has no digest. Where the row at the end of
    /// the file has one, all below it was read by a release that records digests:
    /// this row is older than that, or a release before v0.13.0 read its range
    /// again. If it is older, a batch of the later read failed there.
    bare: Option<(u64, u64)>,
    /// Where the row at the end of the file ends, if it has a digest, and that.
    last: Option<(u64, [u8; 32])>,
}

impl ReadAgain {
    /// `range` is that of the row that archived it last. `is_end` if that has the
    /// end of the file.
    fn add(&mut self, range: &Range<'_>, is_again: bool, is_end: bool) {
        let bytes = (range.start, range.end);
        let lowest = |of: Option<(u64, u64)>| Some(of.map_or(bytes, |other| other.min(bytes)));
        let digest = range.digest.and_then(sha256_from_hex);
        let is_held = is_again || !range.is_dated;
        self.is_any_again |= is_again;
        match digest {
            Some(_) if is_held && self.more_ends => {}
            Some(_) if is_held && self.ends.len() == MOST_ENDS => {
                self.more_ends = true;
                self.ends = Vec::new();
            }
            Some(digest) if is_held => self.ends.push((range.end, digest)),
            Some(_) => {}
            None if is_again => self.without = lowest(self.without),
            None => self.bare = lowest(self.bare),
        }
        if is_end {
            self.last = digest.map(|digest| (range.end, digest));
        }
    }

    /// A range of which nothing is known to compare the file with.
    fn unknown(&self) -> Option<(u64, u64)> {
        self.without.or(self.bare.filter(|_| self.last.is_some()))
    }

    /// What the file, archived up to `end`, has to hold, by the end: what was read again,
    /// and all of it as it was read last. The first can be in it now, and be written over
    /// before the delete with what was there before. It is not held any more after that.
    ///
    /// Nothing, if that is only what the delete itself compares the file with, as for a
    /// file of one batch.
    fn take_ends(&mut self, end: u64) -> Vec<(u64, [u8; 32])> {
        let mut ends = std::mem::take(&mut self.ends);
        if !ends.is_empty() {
            ends.extend(self.last);
        }
        ends.sort_unstable();
        ends.dedup();
        let is_the_last = matches!(ends[..], [(at, _)] if at == end) && self.last.is_some();
        if is_the_last && !self.is_any_again {
            ends.clear();
        }
        ends
    }
}

/// A byte at which two of the batches end that the file has to be compared with, and up
/// to which they read different bytes. The file holds those of one at most. If it has
/// them now, the other ones can be put back before the delete.
fn two_reads(ends: &[(u64, [u8; 32])]) -> Option<u64> {
    let mut each = ends.windows(2);
    let two = each.find(|two| two[0].0 == two[1].0)?;
    Some(two[0].0)
}

/// A batch that read a range of the file and did not archive it. It failed, or
/// is under way, or it was retired as SUPERSEDED, which can mean no more than
/// that the source is past it.
///
/// Whoever holds it: another engine that still runs, or one that is gone and
/// whose claim no start has taken over yet.
#[derive(Clone)]
struct Waiting {
    row: BatchRecord,
    /// What no committed batch that was created after it holds. An older one can
    /// be of what the file held before it was truncated. One that was created
    /// before and committed after does not count either: the file is then kept
    /// though nothing is missing, and never the other way round. Nor does one that
    /// ends where this one does and read other bytes: these are archived nowhere.
    left: Vec<(u64, u64)>,
}

impl Waiting {
    fn is_retired(&self) -> bool {
        self.row.state == BatchState::Superseded
    }

    /// In words, for the log.
    fn of(&self, path: &str, (from, to): (u64, u64)) -> String {
        let BatchRecord {
            batch_id, state, ..
        } = &self.row;
        let holder = match (&self.row.owner, &self.row.lease_expires_at) {
            (Some(owner), Some(until)) if !self.is_retired() => {
                format!(" of engine {owner}, whose claim runs until {until}")
            }
            _ => String::new(),
        };
        format!("bytes {from} to {to} of {path}, batch {batch_id}{holder}, {state}")
    }
}

impl Asked {
    fn new(question: ArchiveQuestion, unfinished: &Unfinished) -> Self {
        let whole = vec![(0, question.end_byte)];
        let mut file = Self {
            open: whole.clone(),
            question,
            began: Instant::now(),
            batches: 0,
            waiting: Vec::new(),
            again: ReadAgain::default(),
        };
        let (inode, path) = (file.question.inode, file.question.path.clone());
        for row in unfinished.of(Some(inode), &path) {
            if let Some(range) = Range::of(row) {
                file.waits_for(row, &range, &whole);
            }
        }
        file
    }

    /// What an answer for the file needs of it.
    fn only_asked(&self) -> Self {
        Self {
            question: self.question.clone(),
            began: self.began,
            open: Vec::new(),
            batches: 0,
            waiting: Vec::new(),
            again: ReadAgain::default(),
        }
    }

    /// `row` read what it has of `parts` and did not archive it.
    fn waits_for(&mut self, row: &BatchRecord, range: &Range<'_>, parts: &[(u64, u64)]) {
        let left: Vec<(u64, u64)> = parts
            .iter()
            .map(|&(from, to)| (from.max(range.start), to.min(range.end)))
            .filter(|(from, to)| from < to)
            .collect();
        let known = |waiting: &Waiting| waiting.row.batch_id == row.batch_id;
        if !left.is_empty() && !self.waiting.iter().any(known) {
            self.waiting.push(Waiting {
                row: row.clone(),
                left,
            });
        }
    }

    /// The committed `row` archived `range` of the file. Whether that was still
    /// open.
    fn archived(&mut self, row: &BatchRecord, range: &Range<'_>) -> bool {
        let at = (&row.created_at, &row.batch_id);
        for waiting in &mut self.waiting {
            let is_other = has_other_bytes(&waiting.row.progress_end, &row.progress_end)
                && Range::of(&waiting.row).is_some_and(|its| its.end == range.end);
            if (&waiting.row.created_at, &waiting.row.batch_id) <= at && !is_other {
                take_out(&mut waiting.left, range.start, range.end);
            }
        }
        // The file can have been archived further since.
        let end = self.question.end_byte;
        let is_open = self.open.last().is_some_and(|&(_, to)| to == end);
        let is_end = is_open && range.end >= end;
        let covers = take_out(&mut self.open, range.start, range.end);
        if covers {
            let is_again = self.question.read_apart > 0 || row.resume.is_some();
            self.again.add(range, is_again, is_end);
        }
        covers
    }

    /// Whether `range` has a part of the file that no batch was found for yet, or
    /// that one of `waiting` left.
    fn needs(&self, range: &Range<'_>) -> bool {
        let left = self.waiting.iter().flat_map(|waiting| &waiting.left);
        let mut parts = self.open.iter().chain(left);
        parts.any(|&(from, to)| range.start < to && from < range.end)
    }

    /// Those of `rows`, the committed ones of the file's own path, that archived
    /// what was open of it. A file that is made anew can get the inode of the one
    /// that was deleted there, and one that is truncated in place keeps its own:
    /// a row whose pages are not the file's is of what was there before. A row of
    /// an old release has no page to compare, and counts. Blocking.
    fn covered_by(
        &mut self,
        rows: Vec<BatchRecord>,
        bytes: &mut Option<SameBytes>,
    ) -> std::io::Result<Vec<BatchRecord>> {
        let mut found = Vec::new();
        for row in rows {
            let Some(range) = Range::of(&row) else {
                continue;
            };
            // A row without an inode can be of this file.
            let is_ours = range.inode.is_none_or(|inode| inode == self.question.inode);
            if !is_ours || !self.needs(&range) {
                continue;
            }
            if row.progress_end.content_fingerprint().is_some() {
                if bytes.is_none() {
                    *bytes = Some(SameBytes::open(&self.question.path, self.question.inode)?);
                }
                let pages = bytes
                    .as_ref()
                    .map(|bytes| bytes.has_pages_of(&row.progress_end));
                if pages.transpose()?.flatten() == Some(false) {
                    continue;
                }
            }
            if self.archived(&row, &range) {
                found.push(row);
            }
        }
        Ok(found)
    }

    /// The first range of the file that was read and is not archived. One of a
    /// batch with other bytes than the file has is not of this file. Blocking.
    fn held(&self) -> std::io::Result<Option<String>> {
        let question = &self.question;
        let mut bytes = None;
        for waiting in &self.waiting {
            // The range of a retired batch can be archived by an older one, of
            // which it was a copy: it counts where no committed row was found.
            let open = |(from, to): (u64, u64)| {
                let parts = self.open.iter();
                parts
                    .map(move |&(a, b)| (from.max(a), to.min(b)))
                    .find(|(a, b)| a < b)
            };
            let part = if waiting.is_retired() {
                waiting.left.iter().copied().find_map(open)
            } else {
                waiting.left.first().copied()
            };
            let Some(part) = part else {
                continue;
            };
            if bytes.is_none() {
                bytes = Some(SameBytes::open(&question.path, question.inode)?);
            }
            let Some(bytes) = &bytes else {
                continue;
            };
            if bytes.has_pages_of(&waiting.row.progress_end)? != Some(false) {
                return Ok(Some(waiting.of(&question.path, part)));
            }
        }
        Ok(None)
    }
}

impl Round {
    fn is_over(&self) -> bool {
        self.unanswered.load(Ordering::Relaxed) >= MAX_UNANSWERED
    }

    /// The round is over before `file` was asked for. It waits like the others,
    /// or the next round would read the whole ledger for it again at once.
    fn skip(&self, file: Asked) {
        let _ = self.answers.send(Answered {
            question: file.question,
            answer: ArchiveAnswer::Skipped,
            began: file.began,
            why: None,
            held: None,
        });
    }

    /// Send the answer for `file`. An error is no answer. If all that was found
    /// is there, a range of it can still be archived nowhere.
    async fn send(&self, file: Asked, found: Result<Option<String>, NoAnswer>) {
        let (mut file, held) = if found == Ok(None) && !file.waiting.is_empty() {
            let asked = file.only_asked();
            tokio::task::spawn_blocking(move || {
                let held = file.held().map_err(|e| unreadable(&e));
                (file, held)
            })
            .await
            .unwrap_or_else(|_| (asked, Err(not_compared())))
        } else {
            (file, Ok(None))
        };
        let found = match held {
            Ok(None) => found,
            Err(why) => Err(why),
            Ok(held) => {
                let _ = self.answers.send(Answered {
                    question: file.question,
                    answer: ArchiveAnswer::Unknown,
                    began: file.began,
                    why: None,
                    held,
                });
                return;
            }
        };
        let found = match found {
            Ok(None) if file.batches == 0 => {
                let why = "the ledger has no committed batch of it";
                Err(NoAnswer::File(why.to_owned()))
            }
            Ok(None) if file.began.elapsed() >= STORE_ANSWER_HOLDS => {
                let why = "it took more than an hour to ask the store for all of it";
                Err(NoAnswer::Store(why.to_owned()))
            }
            found => found,
        };
        let found = match found {
            Ok(None) => self.held_against_the_rows(&mut file).await.map(Ok),
            Ok(Some(what)) => Ok(Err(what)),
            Err(why) => Err(why),
        };
        let (answer, why) = match found {
            Ok(Ok(answer)) => (answer, None),
            Ok(Err(what)) => (ArchiveAnswer::Missing(what), None),
            Err(why) => {
                if matches!(why, NoAnswer::Store(_)) {
                    self.unanswered.fetch_add(1, Ordering::Relaxed);
                }
                (ArchiveAnswer::Unknown, Some(why))
            }
        };
        // The engine is gone if nobody takes it.
        let _ = self.answers.send(Answered {
            question: file.question,
            answer,
            began: file.began,
            why,
            held: None,
        });
    }

    /// The answer for `file`, of which the store has all that the rows name. A part
    /// without a row can be in the file only, whether its row was pruned or never
    /// written: the file is never deleted then.
    async fn held_against_the_rows(&self, file: &mut Asked) -> Result<ArchiveAnswer, NoAnswer> {
        let started = Instant::now();
        if let Some(answer) = self.not_as_read(file).await? {
            return Ok(answer);
        }
        match file.open.first() {
            Some(&(from, to)) => Ok(ArchiveAnswer::NoRow { from, to }),
            None => there_after(file.began.elapsed(), started.elapsed()),
        }
    }

    /// Whether something was read again of `file` that it does not hold now, or may
    /// not hold: the answer then. Reads the file once from its start, if there is
    /// anything to compare.
    async fn not_as_read(&self, file: &mut Asked) -> Result<Option<ArchiveAnswer>, NoAnswer> {
        if let Some((from, to)) = file.again.unknown() {
            return Ok(Some(ArchiveAnswer::Unproven(format!(
                "nothing shows that bytes {from} to {to} of it are archived as they are now, for \
                 their row in the ledger has no digest to compare the file with. No release \
                 before v0.12.0 recorded one, and none before v0.13.0 for a range that it read \
                 again after a failure"
            ))));
        }
        if file.again.more_ends {
            let why = if file.again.is_any_again {
                "a range of it failed and was read again"
            } else {
                "its rows in the ledger do not say when it was made"
            };
            return Ok(Some(ArchiveAnswer::Unproven(format!(
                "{why}, and more than {MOST_ENDS} batches archived it, which are too many to \
                 compare it with"
            ))));
        }
        let ends = file.again.take_ends(file.question.end_byte);
        if let Some(end) = two_reads(&ends) {
            return Ok(Some(ArchiveAnswer::Unproven(format!(
                "two batches that archived a part of it end at byte {end}, and read different \
                 bytes up to there. It can hold those of one of them only"
            ))));
        }
        if ends.is_empty() {
            return Ok(None);
        }
        let ArchiveQuestion { path, inode, .. } = file.question.clone();
        let unreadable = |e: std::io::Error| unreadable(&e);
        let opened = blocking(move || EveryEnd::open(&path, inode, ends)).await?;
        let mut opened = opened.map_err(unreadable)?;
        loop {
            let (now, held) = blocking(move || {
                let held = opened.go_on(COMPARED_AT_ONCE);
                (opened, held)
            })
            .await?;
            opened = now;
            match held.map_err(unreadable)? {
                EndsHeld::NotYet => {}
                EndsHeld::All => return Ok(None),
                EndsHeld::OtherBelow(end) => {
                    let since = if file.again.is_any_again {
                        "A range of it failed and was read again, and the file had other bytes at \
                         that time"
                    } else {
                        "A batch read other bytes there, and the file was written to since"
                    };
                    return Ok(Some(ArchiveAnswer::OtherBytes(format!(
                        "its first {end} bytes are not the ones that were archived. {since}"
                    ))));
                }
            }
        }
    }

    /// Whether `file` can wait for a scan of the ledger with what it holds. It is
    /// counted then, until [`Self::look`].
    fn has_room_for(&self, file: &Asked) -> bool {
        let ends = file.again.ends.len();
        let others = self.ends_waiting.fetch_add(ends, Ordering::Relaxed);
        let has_room = others + ends <= MOST_ENDS_WAITING;
        if !has_room {
            self.ends_waiting.fetch_sub(ends, Ordering::Relaxed);
        }
        has_room
    }

    /// Ask for the batches archived under the file's own path, the newest
    /// first, until they cover it ([`Asked::covered_by`]). An older batch of a
    /// range that a newer one covers is of what the file held before it was
    /// truncated, or was archived twice. Gives the file back, without an answer,
    /// if they do not cover it.
    async fn under_its_name(&self, mut file: Asked) -> Option<Asked> {
        if self.is_over() {
            self.skip(file);
            return None;
        }
        file.began = Instant::now();
        let mut last: Option<(String, String)> = None;
        let mut bytes: Option<SameBytes> = None;
        // Those of the next pages that were seen, and not asked for yet.
        let mut seen: Option<(usize, u64)> = None;
        while !file.open.is_empty() {
            let below = last.as_ref().map(|(at, id)| (at.as_str(), id.as_str()));
            let path = &file.question.path;
            let rows = self
                .store
                .committed_batches_of_path(SourceType::File, path, below, ROWS_PER_PAGE)
                .await;
            let rows = match rows {
                Ok(rows) => rows,
                Err(e) => {
                    self.send(file, Err(unread(&e))).await;
                    return None;
                }
            };
            let more = rows.len() == ROWS_PER_PAGE as usize;
            last = rows.last().map(position);
            if let Some((left, sum)) = &mut seen {
                for row in rows.iter().take(*left) {
                    *sum = sum.wrapping_sub(number_of(row));
                }
                *left = left.saturating_sub(rows.len());
            }
            let asked = file.only_asked();
            let covered = tokio::task::spawn_blocking(move || {
                let rows = file.covered_by(rows, &mut bytes);
                (file, bytes, rows)
            });
            let Ok((compared, opened, rows)) = covered.await else {
                self.send(asked, Err(not_compared())).await;
                return None;
            };
            (file, bytes) = (compared, opened);
            let rows = match rows {
                Ok(rows) => rows,
                Err(e) => {
                    self.send(file, Err(unreadable(&e))).await;
                    return None;
                }
            };
            // The store takes its time, and a row can be pruned meanwhile.
            if let (None, true, Some(last)) = (seen, more, &last) {
                seen = match self.rows_below(&file, last).await {
                    Ok(rows) => Some(rows),
                    Err(e) => {
                        self.send(file, Err(unread(&e))).await;
                        return None;
                    }
                };
            }
            file.batches += rows.len();
            match self.wrong_with(rows, file.began).await {
                Ok(None) => {}
                found => {
                    self.send(file, found).await;
                    return None;
                }
            }
            if !more {
                break;
            }
        }
        if file.open.is_empty() {
            self.send(file, Ok(None)).await;
            return None;
        }
        if seen.is_some_and(|(_, sum)| sum != 0) {
            self.send(file, Err(changed())).await;
            return None;
        }
        if !self.has_room_for(&file) {
            self.send(file, Err(no_room())).await;
            return None;
        }
        Some(file)
    }

    /// How many rows the path of `file` has below `last`, until they cover what is
    /// open of it, and their sum ([`number_of`]). Asks the store for nothing.
    async fn rows_below(&self, file: &Asked, last: &Position) -> Result<(usize, u64), VtopError> {
        let question = &file.question;
        let mut open = file.open.clone();
        let (mut count, mut sum) = (0, 0u64);
        let mut last = Some(last.clone());
        while let (Some((at, id)), false) = (&last, open.is_empty()) {
            let below = Some((at.as_str(), id.as_str()));
            let rows = self
                .store
                .committed_batches_of_path(SourceType::File, &question.path, below, ROWS_PER_PAGE)
                .await?;
            for row in &rows {
                sum = sum.wrapping_add(number_of(row));
                let range = Range::of(row);
                let is_ours = |inode| inode == question.inode;
                if let Some(range) = range.filter(|range| range.inode.is_none_or(is_ours)) {
                    take_out(&mut open, range.start, range.end);
                }
            }
            count += rows.len();
            let more = rows.len() == ROWS_PER_PAGE as usize;
            last = rows.last().filter(|_| more).map(position);
        }
        Ok((count, sum))
    }

    /// Ask for the batches of `files` under other names: the rows that archived
    /// the bytes their own rows do not cover. Two kinds count:
    ///
    /// - Rows of its inode that recorded the pages the file has. It was renamed.
    /// - A row that ends where a part without a row ends, with the digest of
    ///   every byte of the file below that. The file is a copy, and was read on
    ///   from that row. And the rows of the original before it.
    ///
    /// There is no index for either, so the ledger is read from end to end, once
    /// for all the files. That notes only under which names to look. The rows
    /// are then read by those, a page at a time, and asked for as they come: a
    /// file can have had more batches than fit in memory. What is not found was
    /// pruned (`engine.ledger_retention_days`) or never written, and keeps the file.
    ///
    /// A part that is still open then can have been read by a batch that was
    /// retired ([`Waiting`]). If the file or an original of it has such batches,
    /// one more scan looks at them.
    ///
    /// Returns how often the ledger was read.
    async fn under_other_names(&self, files: Vec<Asked>, unfinished: &Arc<Unfinished>) -> usize {
        let asked: Vec<Asked> = files.iter().map(Asked::only_asked).collect();
        let unfinished = Arc::clone(unfinished);
        let mut searches = match blocking(move || searches_of(files, &unfinished)).await {
            Ok(searches) => searches,
            Err(why) => {
                for file in asked {
                    self.send(file, Err(why.clone())).await;
                }
                return 0;
            }
        };
        let mut seen = Seen::new();
        for scan in 0..MOST_SCANS {
            if searches.is_empty() {
                return scan;
            }
            if self.is_over() {
                for search in searches {
                    self.skip(search.file);
                }
                return scan;
            }
            if let Err(e) = scan_ledger(&*self.store, &mut searches, &mut seen).await {
                for search in searches {
                    self.send(search.file, Err(unread(&e))).await;
                }
                return scan + 1;
            }
            let looked = stream::iter(searches).map(|search| self.look(search, &seen));
            let looked = looked.buffer_unordered(FILES_AT_ONCE);
            let looked: Vec<Option<Search>> = looked.collect().await;
            searches = looked.into_iter().flatten().collect();
        }
        // Not looked for to the end, so nothing says that the rest was pruned.
        let why = "it is a copy of a copy, too many times over, or its original was written anew \
                   too often";
        let why = NoAnswer::File(why.to_owned());
        for search in searches {
            self.send(search.file, Err(why.clone())).await;
        }
        MOST_SCANS
    }

    /// Ask for the rows that the last scan led to. Gives the search back if
    /// another scan can find more; else the file has its answer.
    async fn look(&self, mut search: Search, seen: &Seen) -> Option<Search> {
        let ends = search.file.again.ends.len();
        self.ends_waiting.fetch_sub(ends, Ordering::Relaxed);
        if self.is_over() {
            self.skip(search.file);
            return None;
        }
        if search.has_changed {
            self.send(search.file, Err(changed())).await;
            return None;
        }
        if search.is_for_retired {
            let found = search.hold_retired();
            self.send(search.file, found).await;
            return None;
        }
        let found = match self.found_of(&mut search).await {
            Ok(()) if search.file.open.is_empty() => Ok(None),
            Ok(()) if search.more_names => Err(NoAnswer::File(format!(
                "it was archived under more than {MOST_NAMES} other names, which are too many to \
                 look for. It stays until you remove it. `vtopctl scrub` says whether its objects \
                 are there"
            ))),
            Ok(()) if search.needs_a_scan(seen) => {
                if self.has_room_for(&search.file) {
                    return Some(search);
                }
                Err(no_room())
            }
            Ok(()) => Ok(None),
            Err(found) => found,
        };
        self.send(search.file, found).await;
        None
    }

    /// Hold the rows that the last scan led to against the file, take out what
    /// they cover, and ask the store for them. An error is the answer: a batch is
    /// missing, or something could not be read.
    async fn found_of(&self, search: &mut Search) -> Result<(), Found> {
        if let (Err(e), true) = (&search.page, search.unread) {
            return Err(Err(unreadable(e)));
        }
        if search.names.is_empty() && search.endings.is_empty() {
            return Ok(());
        }
        let asked = search.file.only_asked();
        let file = std::mem::replace(&mut search.file, asked);
        let inode = file.question.inode;
        let mut held = compared(move || Held::of(file)).await?;
        if std::mem::take(&mut search.is_first) {
            held = self.walk(search, held, inode, None).await?;
        }
        for ending in std::mem::take(&mut search.endings) {
            search.looked_at(&ending.at);
            if !held.file.open.iter().any(|&(_, to)| to == ending.end_byte) {
                continue;
            }
            let end = ending.end.clone();
            let (now, is_copy) = compared(move || {
                let is_copy = held.bytes.has_digest_of(&end)?;
                Ok((held, is_copy))
            })
            .await?;
            held = now;
            if !is_copy {
                continue;
            }
            let row = self.store.get_batch(&ending.at.1).await;
            // The rows before it may be there, and nothing leads to them now.
            let Some(row) = row.map_err(|e| ledger_unread(&e))? else {
                return Err(Err(changed()));
            };
            let Some(range) = Range::of(&row) else {
                continue;
            };
            held.file.archived(&row, &range);
            held.shown = HashSet::from([range.path.to_owned()]);
            let original = range.inode;
            search.originals.extend(original);
            // What the original could not archive, the copy was not read for.
            let open = held.file.open.clone();
            for other in search.unfinished.of(original, range.path) {
                if let Some(theirs) = Range::of(other) {
                    held.file.waits_for(other, &theirs, &open);
                }
            }
            self.ask_for(&mut held.file, vec![row]).await?;
            if let Some(original) = original {
                held = self.walk(search, held, original, Some(&ending)).await?;
            }
            if ending.has_changed && !held.file.open.is_empty() {
                return Err(Err(changed()));
            }
        }
        search.file = held.file;
        Ok(())
    }

    /// Take the rows of the file `inode`, from those created with `ending` on,
    /// under the names that the scan noted, the newest first, until nothing is
    /// open. There is no answer if some is and these are not the rows that the
    /// scan saw: a batch that nobody asked for would count as archived.
    async fn walk(
        &self,
        search: &Search,
        mut held: Held,
        inode: u64,
        ending: Option<&Ending>,
    ) -> Result<Held, Found> {
        let mut names = search.names_of(inode, ending);
        let page = (ROWS_PER_PAGE / u32::try_from(names.len().max(1)).unwrap_or(u32::MAX)).max(16);
        while !held.file.open.is_empty() {
            for name in &mut names {
                name.fill(&*self.store, page)
                    .await
                    .map_err(|e| ledger_unread(&e))?;
            }
            let rows = newest_of(&mut names);
            if rows.is_empty() {
                break;
            }
            let (now, rows) = compared(move || {
                let rows = held.take(rows)?;
                Ok((held, rows))
            })
            .await?;
            held = now;
            self.ask_for(&mut held.file, rows).await?;
        }
        if !held.file.open.is_empty() && names.iter().any(|name| name.missing != 0) {
            return Err(Err(changed()));
        }
        Ok(held)
    }

    /// Ask for `rows` of `file`. An error is the answer for the file.
    async fn ask_for(&self, file: &mut Asked, rows: Vec<BatchRecord>) -> Result<(), Found> {
        file.batches += rows.len();
        match self.wrong_with(rows, file.began).await {
            Ok(None) => Ok(()),
            found => Err(found),
        }
    }

    /// `None` if the store has the object and the manifest of each of `rows`,
    /// else what is wrong with one. An error is no answer.
    async fn wrong_with(
        &self,
        rows: Vec<BatchRecord>,
        began: Instant,
    ) -> Result<Option<String>, NoAnswer> {
        let wanted = rows.into_iter().flat_map(|row| {
            let size = row
                .object_size_bytes
                .and_then(|size| u64::try_from(size).ok());
            let none = |what| format!("batch {} names no {what}", row.batch_id);
            [
                (row.object_uri.ok_or_else(|| none("object")), size),
                (row.manifest_uri.ok_or_else(|| none("manifest")), None),
            ]
        });
        let mut found = stream::iter(wanted)
            .map(|(uri, size)| {
                let backend = Arc::clone(&self.backend);
                async move {
                    if began.elapsed() >= STORE_ANSWER_HOLDS {
                        return Err("the store took more than an hour to answer".to_owned());
                    }
                    match uri {
                        Ok(uri) => missing(backend, &uri, size).await,
                        Err(none) => Ok(Some(none)),
                    }
                }
            })
            .buffer_unordered(REQUESTS_PER_FILE);
        while let Some(answer) = found.next().await {
            if let Some(what) = answer.map_err(NoAnswer::Store)? {
                return Ok(Some(what));
            }
        }
        Ok(None)
    }
}

/// The answer for a file that is as it was read: the first request for it was made
/// `asked` ago, and `compared` of that went by while it was read. An older answer of
/// the store does not count any more. If the file alone takes that long, it does so the
/// next time too, and all of it is read again; if others did, that is over then.
fn there_after(asked: Duration, compared: Duration) -> Result<ArchiveAnswer, NoAnswer> {
    if asked < STORE_ANSWER_HOLDS {
        Ok(ArchiveAnswer::There)
    } else if compared < STORE_ANSWER_HOLDS / 2 {
        let why = "the answer of the store was more than an hour old when it had been compared";
        Err(NoAnswer::File(why.to_owned()))
    } else {
        Ok(ArchiveAnswer::Unproven(
            "it took too long to compare the file with what each of its batches read, and the \
             answer of the store was more than an hour old by then"
                .to_owned(),
        ))
    }
}

fn unread(e: &VtopError) -> NoAnswer {
    NoAnswer::Store(format!("the ledger could not be read ({e})"))
}

fn unreadable(e: &std::io::Error) -> NoAnswer {
    NoAnswer::File(format!("the file could not be read ({e})"))
}

fn not_compared() -> NoAnswer {
    let why = "comparing the file with the ledger ended abnormally";
    NoAnswer::File(why.to_owned())
}

/// Others that are looked for hold too much ([`MOST_ENDS_WAITING`]).
fn no_room() -> NoAnswer {
    let why = "ranges of it and of other files were read again, and all of them together have too \
               many batches to look for at once";
    NoAnswer::File(why.to_owned())
}

/// The ledger does not have the rows any more that a scan of it saw.
fn changed() -> NoAnswer {
    let why = "rows of it were pruned from the ledger while it was looked for, or committed then";
    NoAnswer::File(why.to_owned())
}

/// The same as the answer for a file.
fn ledger_unread(e: &VtopError) -> Found {
    Err(unread(e))
}

/// Run `work`, which reads a file.
async fn blocking<T: Send + 'static>(
    work: impl FnOnce() -> T + Send + 'static,
) -> Result<T, NoAnswer> {
    let done = tokio::task::spawn_blocking(work).await;
    done.map_err(|_| not_compared())
}

/// The same. An error is the answer for the file: it waits, else it would be
/// asked for again at once.
async fn compared<T: Send + 'static>(
    work: impl FnOnce() -> std::io::Result<T> + Send + 'static,
) -> Result<T, Found> {
    match blocking(work).await {
        Ok(done) => done.map_err(|e| Err(unreadable(&e))),
        Err(why) => Err(Err(why)),
    }
}

/// What is known of a file at the end: what is wrong with its archive, if
/// anything. An error is no answer.
type Found = Result<Option<String>, NoAnswer>;

/// Where a row is in the order of the ledger, `(created_at, batch_id)`.
type Position = (String, String);

fn position(row: &BatchRecord) -> Position {
    (row.created_at.clone(), row.batch_id.clone())
}

/// A number for the row. Added up, they tell whether two reads of the ledger gave
/// the same rows, in any order.
fn number_of(row: &BatchRecord) -> u64 {
    let mut hasher = DefaultHasher::new();
    row.batch_id.hash(&mut hasher);
    hasher.finish()
}

/// What a row archived.
struct Range<'r> {
    path: &'r str,
    inode: Option<u64>,
    start: u64,
    end: u64,
    /// The digest of every byte below `end`.
    digest: Option<&'r str>,
    /// Whether the row says when the file was made.
    is_dated: bool,
}

impl<'r> Range<'r> {
    fn of(row: &'r BatchRecord) -> Option<Self> {
        let ProgressMarker::File { start_byte, .. } = &row.progress_start else {
            return None;
        };
        let ProgressMarker::File {
            path,
            inode,
            end_byte,
            prefix_digest,
            ..
        } = &row.progress_end
        else {
            return None;
        };
        Some(Self {
            path,
            inode: *inode,
            start: *start_byte,
            end: *end_byte,
            digest: prefix_digest.as_ref().map(|digest| &*digest.sha256),
            is_dated: row.progress_end.born().is_some(),
        })
    }
}

/// Take `start..end` out of `open`. Whether any of it was there.
fn take_out(open: &mut Vec<(u64, u64)>, start: u64, end: u64) -> bool {
    let mut covered = false;
    let mut left = Vec::with_capacity(open.len() + 1);
    for &(from, to) in open.iter() {
        if end <= from || to <= start {
            left.push((from, to));
            continue;
        }
        covered = true;
        if from < start {
            left.push((from, start));
        }
        if end < to {
            left.push((end, to));
        }
    }
    *open = left;
    covered
}

/// A file that the rows of its own path do not cover. It was renamed, or it is
/// a copy, and was read on where its original was archived to. Or the rows were
/// pruned. What a scan of the ledger notes for it is bounded.
struct Search {
    file: Asked,
    /// The file's first page, or why it could not be read, and whether a row was
    /// found that it was needed for.
    page: std::io::Result<FirstPage>,
    unread: bool,
    /// Nothing was looked for yet.
    is_first: bool,
    /// Where the open parts ended when the scan began.
    asked: Vec<u64>,
    /// The endings that were looked at: all that were created after this instant,
    /// and these of it.
    below: Option<(String, HashSet<String>)>,
    /// The inodes whose names are noted: its own at first, and those of `endings`.
    inodes: HashSet<u64>,
    names: Vec<Name>,
    endings: Vec<Ending>,
    /// A name with a page was left out, with nothing to ask for so far.
    left_out: bool,
    /// There were more than are held.
    more_names: bool,
    more_endings: bool,
    unfinished: Arc<Unfinished>,
    /// The inodes of the file and of the originals that were found.
    originals: HashSet<u64>,
    /// All committed rows were looked for: the scan is for the retired ones that
    /// `originals` have.
    is_for_retired: bool,
    retired: Vec<BatchRecord>,
    more_retired: bool,
    /// The last scan did not see the rows again that it was made for.
    has_changed: bool,
}

/// A name that a file was archived under, with the first page of the one that is
/// looked for, or with none recorded.
struct Name {
    inode: u64,
    path: String,
    /// The newest such row, where reading starts.
    newest: Position,
    /// The sum of the rows under the name from there on ([`number_of`]), whatever
    /// page they recorded.
    sum: u64,
    /// The oldest one that is needed ([`Asked::needs`]), where reading ends, and
    /// the sum up to it. With none there is nothing to read.
    oldest: Option<(Position, u64)>,
}

/// A row that ends where a part without a row does, the newest of its digest. A
/// copy was read on from one of these.
struct Ending {
    at: Position,
    path: String,
    inode: Option<u64>,
    end_byte: u64,
    end: ProgressMarker,
    /// The sum of each name noted, without the rows of this instant.
    above: Vec<u64>,
    /// The first scan saw other rows of its inode.
    has_changed: bool,
}

impl Search {
    /// Blocking.
    fn of(file: Asked, unfinished: Arc<Unfinished>) -> Self {
        Self {
            page: FirstPage::of(&file.question.path, file.question.inode),
            unread: false,
            is_first: true,
            asked: Vec::new(),
            below: None,
            inodes: HashSet::from([file.question.inode]),
            names: Vec::new(),
            endings: Vec::new(),
            left_out: false,
            more_names: false,
            more_endings: false,
            unfinished,
            originals: HashSet::from([file.question.inode]),
            is_for_retired: false,
            retired: Vec::new(),
            more_retired: false,
            has_changed: false,
            file,
        }
    }

    /// Whether the row recorded a page, if it can be of the file's bytes: not when
    /// it has another first page, as the rows of what a file held before
    /// `copytruncate`. Looks at no file.
    fn can_be_of_it(&mut self, row: &BatchRecord, range: &Range<'_>) -> Option<bool> {
        let question = &self.file.question;
        if range.path == question.path && range.inode == Some(question.inode) {
            return None; // seen before the scan
        }
        let Ok(page) = &mut self.page else {
            self.unread = true;
            return None;
        };
        let same_page = page.matches(&row.progress_end);
        (same_page != Some(false)).then_some(same_page.is_some())
    }

    /// Note the committed row if a copy can have been read on from it. The rows
    /// come the newest first. Returns an inode whose rows are to be offered from
    /// this instant on: those of the original.
    fn offer_ending(&mut self, row: &BatchRecord, range: &Range<'_>) -> Option<u64> {
        let digest = range.digest?;
        if !self.asked.contains(&range.end) || self.was_looked_at(row) {
            return None;
        }
        self.can_be_of_it(row, range)?;
        let is_known = |ending: &Ending| {
            let known = ending.end.prefix_digest();
            ending.end_byte == range.end && known.is_some_and(|known| *known.sha256 == *digest)
        };
        if self.endings.iter().any(is_known) {
            return None;
        }
        if self.endings.len() == MOST_ENDINGS {
            self.more_endings = true;
            return None;
        }
        self.endings.push(Ending {
            at: position(row),
            path: range.path.to_owned(),
            inode: range.inode,
            end_byte: range.end,
            end: row.progress_end.clone(),
            above: self.names.iter().map(|name| name.sum).collect(),
            has_changed: false,
        });
        range.inode.filter(|inode| self.inodes.insert(*inode))
    }

    fn was_looked_at(&self, row: &BatchRecord) -> bool {
        self.below.as_ref().is_some_and(|(at, ids)| {
            row.created_at > *at || row.created_at == *at && ids.contains(&row.batch_id)
        })
    }

    /// The ending at `at` was looked at, and so were those before it.
    fn looked_at(&mut self, (at, id): &Position) {
        match &mut self.below {
            Some((instant, ids)) if instant == at => {
                ids.insert(id.clone());
            }
            below => *below = Some((at.clone(), HashSet::from([id.clone()]))),
        }
    }

    /// Note the name of the committed row if it can be of the file's bytes, or of
    /// those of an original. A row of an old release has no page. It counts only
    /// under a name that a later row, or the one a copy was read on from, has
    /// shown to be of the file, so another name is not noted for it. If names were
    /// left out, it can be one of those.
    fn offer_name(&mut self, row: &BatchRecord, range: &Range<'_>) {
        let Some(inode) = range.inode.filter(|inode| self.inodes.contains(inode)) else {
            return;
        };
        let is_it = |name: &Name| name.inode == inode && name.path == range.path;
        let known = self.names.iter().position(is_it);
        if let Some(n) = known {
            let sum = &mut self.names[n].sum;
            *sum = sum.wrapping_add(number_of(row));
        }
        let Some(has_page) = self.can_be_of_it(row, range) else {
            return;
        };
        // One that covers nothing can still show a name to be of this file.
        let covers = overlaps(&self.file.open, range);
        let is_shown = |ending: &Ending| ending.inode == Some(inode) && ending.path == range.path;
        let n = match known {
            Some(n) => n,
            None if !has_page && !self.endings.iter().any(is_shown) => {
                self.more_names |= covers && self.left_out;
                return;
            }
            None if self.names.len() == MOST_NAMES => {
                self.more_names |= covers;
                self.left_out |= has_page;
                return;
            }
            None => {
                self.names.push(Name {
                    inode,
                    path: range.path.to_owned(),
                    newest: position(row),
                    sum: number_of(row),
                    oldest: None,
                });
                self.names.len() - 1
            }
        };
        // Also a row that covers nothing open can hold the range of a batch that
        // keeps the file.
        if self.file.needs(range) {
            let name = &mut self.names[n];
            let (oldest, sum) = name.oldest.get_or_insert_default();
            oldest.0.clone_from(&row.created_at);
            oldest.1.clone_from(&row.batch_id);
            *sum = name.sum;
        }
    }

    /// Note the retired row of this file, or of an original, if it read bytes that
    /// no committed row was found for.
    fn offer_retired(&mut self, row: &BatchRecord, range: &Range<'_>) {
        if !overlaps(&self.file.open, range) {
            return;
        }
        // Without the page nothing is known of the file.
        let Ok(page) = &mut self.page else {
            self.unread = true;
            return;
        };
        if page.matches(&row.progress_end) == Some(false) {
            return;
        }
        if self.retired.len() == MOST_RETIRED {
            self.more_retired = true;
            return;
        }
        self.retired.push(row.clone());
    }

    /// The file waits for the retired rows that were noted. [`Asked::held`] then
    /// says whether one is of its bytes.
    fn hold_retired(&mut self) -> Found {
        if let (Err(e), true) = (&self.page, self.unread) {
            return Err(unreadable(e));
        }
        if self.more_retired {
            return Err(NoAnswer::File(format!(
                "more than {MOST_RETIRED} batches that were retired read a part of it that no \
                 committed batch was found for, which are too many to look at. It stays until \
                 you remove it"
            )));
        }
        let open = self.file.open.clone();
        for row in &self.retired {
            if let Some(range) = Range::of(row) {
                self.file.waits_for(row, &range, &open);
            }
        }
        Ok(None)
    }

    /// The names of the file `inode` to read rows by, from the newest row noted
    /// on, or from the instant of `ending` if that is earlier.
    fn names_of(&self, inode: u64, ending: Option<&Ending>) -> Vec<Pages> {
        let names = self.names.iter().enumerate();
        let names = names.filter(|(_, name)| name.inode == inode);
        let pages = names.filter_map(|(n, name)| {
            let (oldest, sum) = name.oldest.clone()?;
            let earlier = ending.filter(|ending| ending.at.0 < name.newest.0);
            let first = earlier.map_or(&*name.newest.0, |ending| &*ending.at.0);
            if *first < *oldest.0 {
                return None;
            }
            // The rows above the ending are not read.
            let above = earlier.and_then(|ending| ending.above.get(n).copied());
            Some(Pages {
                path: name.path.clone(),
                inode,
                oldest,
                newest: name.newest.clone(),
                missing: sum.wrapping_sub(above.unwrap_or_default()),
                // Every row of that instant is below this, and none of a later.
                below: (format!("{first}~"), String::new()),
                has_more: true,
                rows: VecDeque::new(),
            })
        });
        pages.collect()
    }

    /// Note whether the rows that the scan was made for, and those of the originals
    /// that it found, are not the ones that the first scan saw.
    fn compare(&mut self, first: &Rows, now: &Rows) {
        let page = self.page.as_ref().ok().and_then(FirstPage::fingerprint);
        let differs = |first: &Sums, now: &Sums, number: u64| {
            let mut pages = [None, page.as_ref()].into_iter();
            pages.any(|page| first.differs(now, with_page(number, page)))
        };
        let is_other = |inode: &u64| differs(&first.inodes, &now.inodes, *inode);
        for ending in &mut self.endings {
            ending.has_changed = ending.inode.as_ref().is_some_and(is_other);
        }
        self.has_changed = if self.is_for_retired {
            self.originals.iter().any(is_other)
        } else {
            let mut ends = self.asked.iter();
            ends.any(|to| differs(&first.ends, &now.ends, *to))
        };
    }

    /// Whether another scan can find more: a part ends now where no row was
    /// looked for yet and one does end, or there were more rows than are held.
    /// Or, at the last, a batch of the file or of an original was retired. Then
    /// this is made ready for it.
    fn needs_a_scan(&mut self, seen: &Seen) -> bool {
        let mut open = self.file.open.iter().map(|&(_, to)| to);
        let is_new = open.any(|to| !self.asked.contains(&to) && seen.ends.has(to));
        let mut open = self.file.open.iter().map(|&(_, to)| to);
        let is_left = self.more_endings && open.any(|to| self.asked.contains(&to));
        if is_new {
            self.below = None;
        }
        self.inodes.clear();
        self.names.clear();
        self.left_out = false;
        self.more_endings = false;
        let mut originals = self.originals.iter();
        let has_retired = originals.any(|inode| seen.retired.has(*inode));
        self.is_for_retired = !is_new && !is_left && has_retired;
        is_new || is_left || has_retired
    }
}

/// The rows of one file under one name, read a page at a time.
struct Pages {
    path: String,
    inode: u64,
    /// The rows from `newest` to `oldest` are read, and no other.
    newest: Position,
    oldest: Position,
    /// The sum of those that the scan saw and that were not read yet.
    missing: u64,
    below: Position,
    has_more: bool,
    rows: VecDeque<BatchRecord>,
}

impl Pages {
    /// Where the newest row that is left is in the order of the ledger.
    fn first(&self) -> Option<(&str, &str)> {
        let row = self.rows.front()?;
        Some((&row.created_at, &row.batch_id))
    }

    /// Read on if no row is left.
    async fn fill(&mut self, store: &dyn StateStore, page: u32) -> Result<(), VtopError> {
        while self.rows.is_empty() && self.has_more {
            let below = Some((&*self.below.0, &*self.below.1));
            let read = store.committed_batches_of_path(SourceType::File, &self.path, below, page);
            let rows = read.await?;
            self.has_more = rows.len() == page as usize;
            if let Some(last) = rows.last() {
                self.below = position(last);
            }
            for row in rows {
                if row.created_at < self.oldest.0 {
                    self.has_more = false;
                    break;
                }
                // The rows of one instant can come in another order than the scan
                // looked at them in.
                let at = position(&row);
                if at < self.oldest || at > self.newest {
                    continue;
                }
                if Range::of(&row).is_some_and(|range| range.inode == Some(self.inode)) {
                    self.missing = self.missing.wrapping_sub(number_of(&row));
                    self.rows.push_back(row);
                }
            }
        }
        Ok(())
    }
}

/// The newest rows of all of `names`, in order, up to where one of them has to be
/// read on.
fn newest_of(names: &mut [Pages]) -> Vec<BatchRecord> {
    let mut rows = Vec::new();
    loop {
        let with_rows = names.iter_mut().filter(|name| !name.rows.is_empty());
        let newest = with_rows.max_by(|a, b| a.first().cmp(&b.first()));
        let Some(name) = newest else {
            return rows;
        };
        rows.extend(name.rows.pop_front());
        if name.rows.is_empty() && name.has_more {
            return rows;
        }
    }
}

/// The file, open, while rows are held against it.
struct Held {
    bytes: SameBytes,
    file: Asked,
    /// The names that a row has shown to be of the file.
    shown: HashSet<String>,
}

impl Held {
    /// Blocking.
    fn of(file: Asked) -> std::io::Result<Self> {
        Ok(Self {
            bytes: SameBytes::open(&file.question.path, file.question.inode)?,
            file,
            shown: HashSet::new(),
        })
    }

    /// Those of `rows`, which come the newest first, that archived bytes of the
    /// file that are still open. Blocking.
    fn take(&mut self, rows: Vec<BatchRecord>) -> std::io::Result<Vec<BatchRecord>> {
        let mut taken = Vec::new();
        for row in rows {
            let Some(range) = Range::of(&row) else {
                continue;
            };
            if !self.file.needs(&range) && self.shown.contains(range.path) {
                continue;
            }
            // A row of an old release has no page to compare. It counts under a
            // name that a later row has shown to be of this file.
            let is_of_file = match self.bytes.has_pages_of(&row.progress_end)? {
                Some(same) => same,
                None => self.shown.contains(range.path),
            };
            if !is_of_file {
                continue;
            }
            self.shown.insert(range.path.to_owned());
            if self.file.archived(&row, &range) {
                taken.push(row);
            }
        }
        Ok(taken)
    }
}

/// Whether `range` has bytes of one of the parts `open`.
fn overlaps(open: &[(u64, u64)], range: &Range<'_>) -> bool {
    open.iter()
        .any(|&(from, to)| range.start < to && from < range.end)
}

/// What the scans saw of the whole ledger, so that it is not read again for what
/// it does not have.
struct Seen {
    /// Where the committed rows with a digest end. None ends at a part whose rows
    /// were pruned.
    ends: Places,
    /// The inodes of the files that a batch was retired of.
    retired: Places,
    /// When the newest row that the first scan saw was created, and those rows. A
    /// later scan has to see the same ones.
    newest: Option<String>,
    first: Option<Rows>,
}

impl Seen {
    fn new() -> Self {
        let [ends, retired] = [Places::new(), Places::new()];
        Self {
            ends,
            retired,
            newest: None,
            first: None,
        }
    }
}

/// The rows that a scan saw, but none that is newer than the first scan: those with
/// a digest by where they end, and all by their inode. In whatever state they are:
/// that a batch of another file is committed between two scans changes nothing.
struct Rows {
    ends: Sums,
    inodes: Sums,
}

impl Rows {
    fn new() -> Self {
        let [ends, inodes] = [Sums::new(), Sums::new()];
        Self { ends, inodes }
    }

    fn add(&mut self, row: &BatchRecord) {
        let Some(range) = Range::of(row) else {
            return;
        };
        let page = row.progress_end.content_fingerprint();
        if range.digest.is_some() {
            self.ends.add(with_page(range.end, page), row);
        }
        if let Some(inode) = range.inode {
            self.inodes.add(with_page(inode, page), row);
        }
    }
}

/// `number` in the files with the first page `page`. Else a row that is pruned would
/// count for every file with batches of one length, and for all that a file held
/// that is written anew again and again. A page that is not full tells nothing: the
/// file can have grown since.
fn with_page(number: u64, page: Option<&ContentFingerprint>) -> u64 {
    let page = page.filter(|page| page.len == ContentFingerprint::MAX_LEN as u64);
    let mut hasher = DefaultHasher::new();
    (number, page.map(|page| &page.sha256)).hash(&mut hasher);
    hasher.finish()
}

/// The sums of the rows ([`number_of`]) with a number, in 1 MiB, however many they
/// are. Two numbers can have the same place: a file then has no answer for now
/// where only rows of another were pruned.
struct Sums(Vec<u64>);

impl Sums {
    const BITS: u32 = 17;

    fn new() -> Self {
        Self(vec![0; 1 << Self::BITS])
    }

    fn add(&mut self, number: u64, row: &BatchRecord) {
        let sum = &mut self.0[spread(number, Self::BITS)];
        *sum = sum.wrapping_add(number_of(row));
    }

    fn differs(&self, other: &Self, number: u64) -> bool {
        let place = spread(number, Self::BITS);
        self.0[place] != other.0[place]
    }
}

/// One of 2^`bits` places for `number`.
fn spread(number: u64, bits: u32) -> usize {
    (number.wrapping_mul(0x9E37_79B9_7F4A_7C15) >> (64 - bits)) as usize
}

/// A set of numbers in 8 MiB, however many they are. Two can have the same place:
/// that costs one more scan.
struct Places(Vec<u64>);

impl Places {
    const BITS: u32 = 26;

    fn new() -> Self {
        Self(vec![0; 1 << (Self::BITS - 6)])
    }

    /// The word and the bit in it.
    fn place(number: u64) -> (usize, u64) {
        let n = spread(number, Self::BITS);
        (n >> 6, 1 << (n & 63))
    }

    fn add(&mut self, number: u64) {
        let (word, bit) = Self::place(number);
        self.0[word] |= bit;
    }

    fn has(&self, number: u64) -> bool {
        let (word, bit) = Self::place(number);
        self.0[word] & bit != 0
    }
}

/// Blocking.
fn searches_of(files: Vec<Asked>, unfinished: &Arc<Unfinished>) -> Vec<Search> {
    let search = |file| Search::of(file, Arc::clone(unfinished));
    files.into_iter().map(search).collect()
}

/// Read the ledger from end to end, and offer its committed rows to `searches`.
async fn scan_ledger(
    store: &dyn StateStore,
    searches: &mut [Search],
    seen: &mut Seen,
) -> Result<(), VtopError> {
    let mut inodes: HashMap<u64, Vec<usize>> = HashMap::new();
    let mut asked: HashMap<u64, Vec<usize>> = HashMap::new();
    let mut retired: HashMap<u64, Vec<usize>> = HashMap::new();
    for (n, search) in searches.iter_mut().enumerate() {
        if search.is_for_retired {
            for inode in &search.originals {
                retired.entry(*inode).or_default().push(n);
            }
            continue;
        }
        search.asked = search.file.open.iter().map(|&(_, to)| to).collect();
        for inode in &search.inodes {
            inodes.entry(*inode).or_default().push(n);
        }
        for to in &search.asked {
            asked.entry(*to).or_default().push(n);
        }
    }
    let mut noted = Scan {
        searches,
        inodes,
        asked,
        retired,
        seen,
        now: Rows::new(),
    };
    let mut instant: Vec<BatchRecord> = Vec::new();
    store
        .for_each_batch(&mut |row| {
            // The newest one comes first.
            let newest = &mut noted.seen.newest;
            let newest = newest.get_or_insert_with(|| row.created_at.clone());
            if row.created_at <= *newest {
                noted.now.add(&row);
            }
            if row.state == BatchState::Superseded {
                noted.offer_retired(&row);
            }
            if row.state != BatchState::SourceCommitted || row.source_type != SourceType::File {
                return Ok(());
            }
            let is_later = |last: &BatchRecord| last.created_at != row.created_at;
            if instant.last().is_some_and(is_later) {
                noted.offer(&mut instant);
            }
            if instant.len() == MOST_OF_ONE_INSTANT {
                return Err(VtopError::State(format!(
                    "more than {MOST_OF_ONE_INSTANT} batches were created at {}",
                    row.created_at
                )));
            }
            instant.push(row);
            Ok(())
        })
        .await?;
    noted.offer(&mut instant);
    let Scan {
        searches,
        seen,
        now,
        ..
    } = noted;
    let Some(first) = &seen.first else {
        seen.first = Some(now);
        return Ok(());
    };
    for search in searches {
        search.compare(first, &now);
    }
    Ok(())
}

/// The ledger is being read for `searches`: which of them want a row, by its
/// inode and by where it ends, or a retired one by its inode.
struct Scan<'s> {
    searches: &'s mut [Search],
    inodes: HashMap<u64, Vec<usize>>,
    asked: HashMap<u64, Vec<usize>>,
    retired: HashMap<u64, Vec<usize>>,
    seen: &'s mut Seen,
    now: Rows,
}

impl Scan<'_> {
    fn offer_retired(&mut self, row: &BatchRecord) {
        let Some((range, inode)) = Range::of(row).and_then(|r| r.inode.map(|inode| (r, inode)))
        else {
            return;
        };
        self.seen.retired.add(inode);
        for &n in self.retired.get(&inode).into_iter().flatten() {
            self.searches[n].offer_retired(row, &range);
        }
    }

    /// Offer the committed rows of one instant. First those that a copy can have
    /// been read on from: they say whose names are wanted, also of this instant.
    fn offer(&mut self, instant: &mut Vec<BatchRecord>) {
        // As the pages of a name have them.
        instant.sort_by(|a, b| b.batch_id.cmp(&a.batch_id));
        for row in &*instant {
            let Some(range) = Range::of(row).filter(|range| range.digest.is_some()) else {
                continue;
            };
            self.seen.ends.add(range.end);
            for &n in self.asked.get(&range.end).into_iter().flatten() {
                if let Some(inode) = self.searches[n].offer_ending(row, &range) {
                    self.inodes.entry(inode).or_default().push(n);
                }
            }
        }
        for row in instant.drain(..) {
            let Some(range) = Range::of(&row) else {
                continue;
            };
            let wanted = range.inode.and_then(|inode| self.inodes.get(&inode));
            for &n in wanted.into_iter().flatten() {
                self.searches[n].offer_name(&row, &range);
            }
        }
    }
}

/// `None` if the store has `uri`, else what it says of it. An error is no
/// answer, and so is any but "it is there" from a backend that cannot tell a
/// missing object from a refused request.
async fn missing(
    backend: Arc<dyn UploadBackend>,
    uri: &str,
    size: Option<u64>,
) -> Result<Option<String>, String> {
    match tokio::time::timeout(REQUEST_TIMEOUT, backend.head_object(uri)).await {
        Ok(Ok(head)) => Ok(match (head.size_bytes, size) {
            (Some(now), Some(size)) if now != size => Some(format!(
                "{uri} has {now} bytes in the store, not the {size} it was archived with"
            )),
            _ => None,
        }),
        Ok(Err(VtopError::NotFound(_))) if backend.reports_absent_objects() => {
            Ok(Some(format!("the store says that {uri} does not exist")))
        }
        Ok(Err(e)) => Err(format!("{uri} ({e})")),
        Err(_) => Err(format!(
            "{uri} (no answer within {} s)",
            REQUEST_TIMEOUT.as_secs()
        )),
    }
}

#[cfg(test)]
mod tests {
    #[cfg(unix)]
    mod bounds;
    #[cfg(unix)]
    mod histories;
    #[cfg(target_os = "linux")]
    mod measure;

    use super::*;
    use std::path::Path;
    use std::sync::Mutex;

    use async_trait::async_trait;
    use vtop_core::checksum::PrefixChain;
    use vtop_core::types::{ContentFingerprint, TelemetryFormat};
    use vtop_state::{BatchPatch, SqliteStateStore};
    use vtop_upload::{
        ObjectChecksum, ObjectHead, StoredManifest, StoredObject, VerificationResult,
    };

    /// A store that only says what is in it, and counts how often it is asked.
    #[derive(Default)]
    struct Bucket {
        sizes: Mutex<HashMap<String, u64>>,
        asked: AtomicUsize,
        uris: Mutex<std::collections::BTreeSet<String>>,
        /// The keys it does not answer for.
        silent_on: Option<&'static str>,
        /// It cannot tell a missing object from a refused request.
        blind: bool,
        /// How long an answer takes.
        takes: Duration,
        /// What happens while it is asked for the first time.
        meanwhile: Mutex<Option<futures::future::BoxFuture<'static, ()>>>,
    }

    #[async_trait]
    impl UploadBackend for Bucket {
        async fn put_object(
            &self,
            _: &Path,
            _: &str,
            _: Option<ObjectChecksum<'_>>,
        ) -> Result<StoredObject, VtopError> {
            unreachable!()
        }
        async fn put_manifest(
            &self,
            _: &Path,
            _: &str,
            _: Option<ObjectChecksum<'_>>,
        ) -> Result<StoredManifest, VtopError> {
            unreachable!()
        }
        async fn head_object(&self, uri: &str) -> Result<ObjectHead, VtopError> {
            self.asked.fetch_add(1, Ordering::Relaxed);
            self.uris.lock().unwrap().insert(uri.to_owned());
            let meanwhile = self.meanwhile.lock().unwrap().take();
            if let Some(meanwhile) = meanwhile {
                meanwhile.await;
            }
            // A sleep of no time waits for the next tick of the timer.
            if !self.takes.is_zero() {
                tokio::time::sleep(self.takes).await;
            }
            if self.silent_on.is_some_and(|key| uri.contains(key)) {
                return Err(VtopError::Upload("test: http 503".into()));
            }
            match self.sizes.lock().unwrap().get(uri) {
                Some(size) => Ok(ObjectHead {
                    uri: uri.into(),
                    size_bytes: Some(*size),
                    etag: None,
                    checksum_sha256: None,
                    encryption: None,
                }),
                None => Err(VtopError::NotFound(uri.into())),
            }
        }
        async fn get_object(&self, _: &str) -> Result<Vec<u8>, VtopError> {
            unreachable!()
        }
        async fn get_object_bounded(&self, _: &str, _: usize) -> Result<Vec<u8>, VtopError> {
            unreachable!()
        }
        async fn verify_object(
            &self,
            _: &str,
            _: u64,
            _: Option<ObjectChecksum<'_>>,
        ) -> Result<VerificationResult, VtopError> {
            unreachable!()
        }
        async fn delete_object(&self, _: &str) -> Result<(), VtopError> {
            unreachable!()
        }
        fn backend_name(&self) -> &'static str {
            "bucket"
        }
        fn supports_checksum_verification(&self) -> bool {
            false
        }
        fn supports_multipart(&self) -> bool {
            false
        }
        fn reports_absent_objects(&self) -> bool {
            !self.blind
        }
    }

    async fn ledger() -> Arc<dyn StateStore> {
        Arc::new(SqliteStateStore::connect("sqlite::memory:").await.unwrap())
    }

    /// Batch `n` of `path`, bytes `from..to` of the file with `inode`,
    /// committed; its object and manifest are put into `bucket`.
    async fn commit(
        store: &dyn StateStore,
        bucket: &Bucket,
        path: &str,
        inode: Option<u64>,
        n: u32,
        range: (u64, u64),
    ) {
        commit_of(store, bucket, path, inode, n, range, None).await;
    }

    /// The same, of a file that held `text`: the row has its pages and digest.
    async fn commit_of(
        store: &dyn StateStore,
        bucket: &Bucket,
        path: &str,
        inode: Option<u64>,
        n: u32,
        range: (u64, u64),
        text: Option<&[u8]>,
    ) {
        let batch = batch_of(path, inode, n, range, text);
        commit_row(store, bucket, batch).await;
    }

    fn batch_of<'c>(
        path: &'c str,
        inode: Option<u64>,
        n: u32,
        range: (u64, u64),
        text: Option<&'c [u8]>,
    ) -> Committed<'c> {
        Committed {
            path,
            inode,
            n,
            at: n,
            state: BatchState::SourceCommitted,
            range,
            text: text.unwrap_or_default(),
            records: text.map_or(Records::Nothing, |_| Records::Digest),
        }
    }

    /// What a row has of the file's bytes.
    #[derive(Clone, Copy, PartialEq)]
    enum Records {
        Nothing,
        /// Its pages, as after a range that was read again.
        Pages,
        /// And the digest of all bytes below its end.
        Digest,
    }

    struct Committed<'c> {
        path: &'c str,
        inode: Option<u64>,
        n: u32,
        /// When it was created, which can be the same for two rows.
        at: u32,
        /// `SOURCE_COMMITTED`, or another state it stays in.
        state: BatchState,
        range: (u64, u64),
        text: &'c [u8],
        records: Records,
    }

    fn created_at(at: u32) -> String {
        format!("2026-01-01T00:00:00.{at:09}+00:00")
    }

    /// The first row of `batch`.
    fn row_of(batch: &Committed<'_>) -> BatchRecord {
        let &Committed {
            path,
            inode,
            n,
            at,
            range: (from, to),
            text,
            records,
            ..
        } = batch;
        let text = (records != Records::Nothing).then_some(text);
        let below = |end: u64| text.map(|text| &text[..end as usize]);
        let digest = |end| {
            let mut chain = PrefixChain::new();
            chain.update(below(end).filter(|_| records == Records::Digest)?);
            Some(chain.digest())
        };
        let id = format!("{}-{n:05}", path.trim_start_matches('/'));
        let marker = |start_byte, end_byte| ProgressMarker::File {
            path: path.into(),
            inode,
            start_byte,
            end_byte,
            file_size: to,
            mtime: String::new(),
            content_fingerprint: text.and_then(ContentFingerprint::of),
            tail_fingerprint: below(end_byte).and_then(ContentFingerprint::of_tail),
            ctime: None,
            prefix_digest: digest(end_byte),
            born: None,
        };
        let at = created_at(at);
        BatchRecord {
            batch_id: id,
            tenant: "default".into(),
            source_type: SourceType::File,
            source_name: path.into(),
            format: TelemetryFormat::Raw,
            state: BatchState::Batching,
            progress_start: marker(from, from),
            // A batch of several reads ends with the marker of the last one.
            progress_end: marker(to - 1, to),
            resume: None,
            object_uri: None,
            manifest_uri: None,
            object_sha256: None,
            manifest_sha256: None,
            manifest_version_id: None,
            object_size_bytes: None,
            verification_class: None,
            sealed_at: None,
            record_count: None,
            error_message: None,
            owner: None,
            lease_expires_at: None,
            created_at: at.clone(),
            updated_at: at,
        }
    }

    async fn commit_row(store: &dyn StateStore, bucket: &Bucket, batch: Committed<'_>) {
        let row = row_of(&batch);
        store.save_batch_state(&row).await.unwrap();
        go_on_to(store, bucket, row.batch_id, batch.state).await;
    }

    /// The batch `id`, whose row was made, goes on to `state`.
    async fn go_on_to(store: &dyn StateStore, bucket: &Bucket, id: String, state: BatchState) {
        let (object, manifest) = (format!("s3://b/{id}.log"), format!("s3://b/{id}.json"));
        let mut states = vec![
            BatchState::Sealed,
            BatchState::Compressed,
            BatchState::Checksummed,
            BatchState::ObjectUploaded,
            BatchState::ManifestUploaded,
            BatchState::Verified,
        ];
        match state {
            BatchState::Batching => states.clear(),
            BatchState::Verified => {}
            BatchState::Superseded => states.extend([BatchState::Failed, state]),
            _ => states.push(state),
        }
        for state in states {
            let uploaded = state == BatchState::ObjectUploaded;
            let patch = BatchPatch {
                object_uri: uploaded.then(|| object.clone()),
                object_size_bytes: uploaded.then_some(5),
                manifest_uri: uploaded.then(|| manifest.clone()),
                ..Default::default()
            };
            store.update_batch_state(&id, state, &patch).await.unwrap();
        }
        let mut sizes = bucket.sizes.lock().unwrap();
        sizes.insert(object, 5);
        sizes.insert(manifest, 7);
    }

    fn file(path: &str, end_byte: u64) -> ArchiveQuestion {
        ArchiveQuestion {
            path: path.into(),
            inode: 7,
            end_byte,
            read_apart: 0,
        }
    }

    async fn round(
        store: &Arc<dyn StateStore>,
        bucket: &Arc<Bucket>,
        questions: Vec<ArchiveQuestion>,
    ) -> Vec<Answered> {
        let (sender, mut answers) = unbounded_channel();
        ask(store.clone(), bucket.clone(), questions, sender).await;
        std::iter::from_fn(|| answers.try_recv().ok()).collect()
    }

    /// What is said of one file, and how many requests it took.
    async fn said(
        store: &Arc<dyn StateStore>,
        bucket: &Arc<Bucket>,
        question: ArchiveQuestion,
    ) -> (Answered, usize) {
        bucket.asked.store(0, Ordering::Relaxed);
        let mut answers = round(store, bucket, vec![question]).await;
        assert_eq!(answers.len(), 1, "one question");
        (answers.remove(0), bucket.asked.load(Ordering::Relaxed))
    }

    async fn answer(
        store: &Arc<dyn StateStore>,
        bucket: &Arc<Bucket>,
        question: ArchiveQuestion,
    ) -> (ArchiveAnswer, usize) {
        let (said, requests) = said(store, bucket, question).await;
        (said.answer, requests)
    }

    fn names(answer: &ArchiveAnswer, what: &str) -> bool {
        matches!(answer, ArchiveAnswer::Missing(why) if why.contains(what))
    }

    #[tokio::test]
    async fn every_batch_the_file_consists_of_is_asked_for() {
        let (store, mut bucket) = (ledger().await, Bucket::default());
        for n in 0..3 {
            let range = (u64::from(n) * 10, u64::from(n) * 10 + 10);
            commit(&*store, &bucket, "/a", Some(7), n, range).await;
        }
        // The file that was at the path before, and one at another path.
        commit(&*store, &bucket, "/a", Some(8), 3, (0, 90)).await;
        commit(&*store, &bucket, "/b", Some(7), 4, (0, 90)).await;
        for other in ["a-00003", "b-00004"] {
            let mut sizes = bucket.sizes.lock().unwrap();
            sizes.retain(|uri, _| !uri.contains(other));
            assert_eq!(sizes.len() % 2, 0);
        }
        let all = bucket.sizes.lock().unwrap().clone();

        let shared = Arc::new(bucket);
        let there = answer(&store, &shared, file("/a", 30)).await;
        assert_eq!(there, (ArchiveAnswer::There, 6));
        for uri in all.keys() {
            shared.sizes.lock().unwrap().remove(uri);
            let (found, _) = answer(&store, &shared, file("/a", 30)).await;
            let expected = format!("the store says that {uri} does not exist");
            assert_eq!(found, ArchiveAnswer::Missing(expected));
            shared.sizes.lock().unwrap().insert(uri.clone(), all[uri]);
        }
        // Another object under the key.
        let object = "s3://b/a-00001.log".to_owned();
        shared.sizes.lock().unwrap().insert(object.clone(), 4);
        let (found, _) = answer(&store, &shared, file("/a", 30)).await;
        assert!(names(&found, "has 4 bytes in the store, not the 5"));

        // The same from a backend that cannot say that an object is missing:
        // what is there is there, and anything else is no answer.
        bucket = Bucket {
            blind: true,
            ..Bucket::default()
        };
        bucket.sizes = Mutex::new(all);
        let blind = Arc::new(bucket);
        let there = answer(&store, &blind, file("/a", 30)).await;
        assert_eq!(there, (ArchiveAnswer::There, 6));
        blind.sizes.lock().unwrap().remove(&object);
        let (found, _) = answer(&store, &blind, file("/a", 30)).await;
        assert_eq!(found, ArchiveAnswer::Unknown);
    }

    /// A file truncated in place keeps its inode: the batches of what it held
    /// before are not of the file that is there. Nor is an older batch of a
    /// range that was archived twice.
    #[tokio::test]
    async fn an_older_batch_of_a_range_a_newer_one_covers_is_not_asked_for() {
        let (store, bucket) = (ledger().await, Bucket::default());
        commit(&*store, &bucket, "/a", Some(7), 0, (0, 100)).await;
        commit(&*store, &bucket, "/a", Some(7), 1, (0, 10)).await;
        commit(&*store, &bucket, "/a", Some(7), 2, (10, 30)).await;
        bucket.sizes.lock().unwrap().remove("s3://b/a-00000.log");
        let bucket = Arc::new(bucket);
        let found = answer(&store, &bucket, file("/a", 30)).await;
        assert_eq!(found, (ArchiveAnswer::There, 4));
        // Above the newer ones only the old one is left to ask for.
        let (found, _) = answer(&store, &bucket, file("/a", 31)).await;
        assert!(names(&found, "a-00000.log"), "{found:?}");
    }

    /// What a row recorded of the bytes below its end.
    #[derive(Debug, Clone, Copy, PartialEq)]
    enum Read {
        /// The bytes that the file has.
        Same,
        /// Other ones, between two pages that are the same.
        Other,
        /// No digest.
        Unknown,
        /// Not even a page, as the releases before v0.7.0 left it.
        Nothing,
    }

    /// `row`, as this release writes it on a filesystem that says when a file was made.
    fn dated(mut row: BatchRecord) -> BatchRecord {
        let born = Some("2026-01-01T00:00:00+00:00".to_owned());
        row.progress_end = row.progress_end.with_born(born);
        row
    }

    /// Three batches of a file, one after the other. The first can be of a range
    /// that failed and was read again below the position, or the engine knows that
    /// one was read apart from the cursor.
    #[tokio::test]
    async fn a_file_is_held_to_what_was_read_of_it_again() {
        use std::os::unix::fs::MetadataExt;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("a").display().to_string();
        let text: Vec<u8> = (0..30_000u32).map(|n| (n % 251) as u8).collect();
        let mut other = text.clone();
        other[5_000] ^= 1;
        std::fs::write(&path, &text).unwrap();
        let inode = std::fs::metadata(&path).unwrap().ino();
        let bucket = Arc::new(Bucket::default());
        let (same, unknown) = (Read::Same, Read::Unknown);
        let others = "its first 10000 bytes are not the ones that were archived";
        let none = "nothing shows that bytes 0 to 10000 of it are archived";
        for (reads, is_again, read_apart, why) in [
            ([same; 3], false, false, None),
            ([same; 3], true, false, None),
            ([same; 3], false, true, None),
            ([Read::Other, same, same], true, false, Some(others)),
            ([Read::Other, same, same], false, true, Some(others)),
            ([unknown, same, same], true, false, Some(none)),
            ([unknown, same, same], false, true, Some(none)),
            // As a release before v0.13.0 left it.
            ([unknown, same, same], false, false, Some(none)),
            ([unknown; 3], true, false, Some(none)),
            // Nothing was known of its first bytes from the start.
            ([unknown; 3], false, false, None),
            ([unknown, unknown, same], false, false, Some(none)),
            // Older than what the file was read as from byte 0 later: that batch of
            // it failed, and was retired.
            ([Read::Nothing, same, same], false, false, Some(none)),
            ([Read::Nothing; 3], false, false, None),
            ([Read::Nothing, same, same], true, false, Some(none)),
        ] {
            let at = format!("{reads:?}, below the position: {is_again}, apart: {read_apart}");
            let store = ledger().await;
            for (n, read) in (0..).zip(reads) {
                let mut batch = batch_of(&path, Some(inode), n, (0, 0), Some(&text));
                batch.range = (u64::from(n) * 10_000, u64::from(n) * 10_000 + 10_000);
                match read {
                    Read::Same => {}
                    Read::Other => batch.text = &other,
                    Read::Unknown => batch.records = Records::Pages,
                    Read::Nothing => batch.records = Records::Nothing,
                }
                let mut row = row_of(&batch);
                if n == 0 && is_again {
                    row.resume = Some(row.progress_end.clone());
                }
                let row = dated(row);
                store.save_batch_state(&row).await.unwrap();
                go_on_to(&*store, &bucket, row.batch_id, batch.state).await;
            }
            let question = ArchiveQuestion {
                path: path.clone(),
                inode,
                end_byte: 30_000,
                read_apart: u32::from(read_apart),
            };
            let (found, _) = answer(&store, &bucket, question).await;
            match (&found, why) {
                (ArchiveAnswer::There, None) => {}
                (ArchiveAnswer::OtherBytes(what), Some(why)) if why == others => {
                    assert!(what.contains(why), "{at}: {what}");
                }
                (ArchiveAnswer::Unproven(what), Some(why)) if what.contains(why) => {}
                _ => panic!("{at}: {found:?}"),
            }
        }
    }

    /// Nothing of the file was read again as far as its rows say. One that does not
    /// say when the file was made can be of what the file held before it was written
    /// over: a release before v0.13.0 retired the batch of the later content that
    /// failed there. So the file has to hold what each such batch read.
    #[tokio::test]
    async fn a_file_is_held_to_what_each_batch_of_an_earlier_release_read() {
        use std::os::unix::fs::MetadataExt;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("a").display().to_string();
        let text: Vec<u8> = (0..30_000u32).map(|n| (n % 251) as u8).collect();
        let mut other = text.clone();
        other[5_000] ^= 1;
        std::fs::write(&path, &text).unwrap();
        let inode = std::fs::metadata(&path).unwrap().ino();
        let bucket = Arc::new(Bucket::default());
        let thirds = [(0, 10_000), (10_000, 20_000), (20_000, 30_000)];
        // Which batch read other bytes, whether that one and the others say when the
        // file was made, and up to where the file is not as it was read.
        for (first_read, is_dated, are_dated, up_to) in [
            (&text, false, false, None),
            (&text, true, true, None),
            (&other, false, false, Some(10_000)),
            (&other, false, true, Some(10_000)),
            // Known limitation: nothing says that it has to be compared.
            (&other, true, true, None),
            // It is compared with the others, and they are of what the file holds.
            (&other, true, false, None),
        ] {
            let at = format!(
                "as read: {}, dated: {is_dated}, the others: {are_dated}",
                first_read == &text
            );
            let store = ledger().await;
            for (n, range) in (0..).zip(thirds) {
                let read = if n == 0 { first_read } else { &text };
                let batch = batch_of(&path, Some(inode), n, range, Some(read));
                let row = row_of(&batch);
                let says_when = if n == 0 { is_dated } else { are_dated };
                let row = if says_when { dated(row) } else { row };
                store.save_batch_state(&row).await.unwrap();
                go_on_to(&*store, &bucket, row.batch_id, batch.state).await;
            }
            let question = ArchiveQuestion {
                path: path.clone(),
                inode,
                end_byte: 30_000,
                read_apart: 0,
            };
            let (found, _) = answer(&store, &bucket, question).await;
            match (&found, up_to) {
                (ArchiveAnswer::There, None) => {}
                (ArchiveAnswer::OtherBytes(what), Some(end)) => {
                    let others = format!("its first {end} bytes are not the ones");
                    assert!(what.contains(&others), "{at}: {what}");
                    assert!(
                        what.contains("the file was written to since"),
                        "{at}: {what}"
                    );
                }
                _ => panic!("{at}: {found:?}"),
            }
        }
    }

    #[test]
    fn the_answer_of_the_store_holds_for_an_hour() {
        let minutes = |n| Duration::from_secs(n * 60);
        for (asked, compared, answer) in [
            (0, 0, "there"),
            (59, 59, "there"),
            (60, 29, "again"),
            (90, 0, "again"),
            (60, 30, "kept"),
            (90, 90, "kept"),
        ] {
            let found = match there_after(minutes(asked), minutes(compared)) {
                Ok(ArchiveAnswer::There) => "there",
                Err(NoAnswer::File(_)) => "again",
                Ok(ArchiveAnswer::Unproven(_)) => "kept",
                _ => "another",
            };
            assert_eq!(found, answer, "asked {asked}, compared {compared}");
        }
    }

    /// What the delete itself compares the file with is not compared before it: a file
    /// of one batch is read once.
    #[test]
    fn a_file_of_one_batch_is_compared_by_the_delete_alone() {
        let text: Vec<u8> = (0..30_000u32).map(|n| (n % 251) as u8).collect();
        let first = |to| row_of(&batch_of("/a", Some(7), 0, (0, to), Some(&text)));
        let second = row_of(&batch_of("/a", Some(7), 1, (20_000, 30_000), Some(&text)));
        let digest = |row| sha256_from_hex(Range::of(row).unwrap().digest.unwrap()).unwrap();
        for (rows, is_again, end, compared) in [
            (vec![first(30_000)], false, 30_000, vec![]),
            (vec![first(30_000)], true, 30_000, vec![30_000]),
            // The delete compares the file up to a lower end, and with another digest.
            (vec![first(30_000)], false, 25_000, vec![30_000]),
            (
                vec![second.clone(), first(20_000)],
                false,
                30_000,
                vec![20_000, 30_000],
            ),
            // The older one of the two reads ends where the file does, too.
            (vec![second.clone(), first(30_000)], false, 30_000, vec![]),
        ] {
            let mut again = ReadAgain::default();
            for (n, row) in rows.iter().enumerate() {
                again.add(&Range::of(row).unwrap(), is_again, n == 0);
            }
            let ends = again.take_ends(end);
            assert_eq!(two_reads(&ends), None);
            let at = format!("{} rows, again: {is_again}, to {end}", rows.len());
            let at_bytes: Vec<u64> = ends.iter().map(|(end, _)| *end).collect();
            assert_eq!(at_bytes, compared, "{at}");
            for row in &rows {
                let its = Range::of(row).unwrap().end;
                let known = ends.iter().find(|(end, _)| *end == its);
                assert!(known.is_none_or(|(_, known)| *known == digest(row)), "{at}");
            }
        }
    }

    /// A range was read again when the file had other bytes, and the file still has
    /// them when it is compared. The first ones can be put back before the delete, and
    /// then it has all of what the digest of the row at its end is of. So that is
    /// compared as well, also if this row is older than a longer one or goes beyond the
    /// end that was asked for.
    #[tokio::test]
    async fn a_file_is_held_to_what_the_row_at_its_end_read_too() {
        use std::os::unix::fs::MetadataExt;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("a").display().to_string();
        let text: Vec<u8> = (0..30_000u32).map(|n| (n % 251) as u8).collect();
        let mut other = text.clone();
        other[5_000] ^= 1;
        std::fs::write(&path, &other).unwrap();
        let inode = std::fs::metadata(&path).unwrap().ino();
        let bucket = Arc::new(Bucket::default());
        let others = "its first 30000 bytes are not the ones that were archived";
        let two = "two batches that archived a part of it end at byte 30000";
        for (last, end_byte, is_dated, why) in [
            (&text, 30_000, true, Some(others)),
            (&text, 25_000, true, Some(others)),
            (&other, 30_000, true, None),
            (&other, 25_000, true, None),
            (&text, 30_000, false, Some(others)),
            (&text, 25_000, false, Some(others)),
            // The batch in the middle is of what the file held before all this, and its
            // row does not say when the file was made.
            (&other, 30_000, false, Some(two)),
            (&other, 25_000, false, Some(two)),
        ] {
            let store = ledger().await;
            // What the file held before all this, archived as one batch.
            let rows = [
                ((0, 30_000), &text, false),
                ((20_000, 30_000), last, false),
                ((0, 10_000), &other, true),
            ];
            for (n, (range, read, is_again)) in (0..).zip(rows) {
                let batch = batch_of(&path, Some(inode), n, range, Some(read));
                let mut row = row_of(&batch);
                if is_again {
                    row.resume = Some(row.progress_end.clone());
                }
                if is_dated {
                    row = dated(row);
                }
                store.save_batch_state(&row).await.unwrap();
                go_on_to(&*store, &bucket, row.batch_id, batch.state).await;
            }
            let question = ArchiveQuestion {
                path: path.clone(),
                inode,
                end_byte,
                read_apart: 0,
            };
            let (found, _) = answer(&store, &bucket, question).await;
            let at = format!("to {end_byte}, dated: {is_dated}");
            match (&found, why) {
                (ArchiveAnswer::There, None) => {}
                (ArchiveAnswer::OtherBytes(what), Some(why)) if why == others => {
                    assert!(what.contains(why), "{at}: {what}");
                }
                (ArchiveAnswer::Unproven(what), Some(why)) if why == two => {
                    assert!(what.contains(why), "{at}: {what}");
                }
                _ => panic!("{at}: {found:?}"),
            }
        }
    }

    /// A range was read again, and a newer batch that ends at the same byte archived the
    /// upper part of it. If the two read different bytes, the file is kept whichever of
    /// them it holds.
    #[tokio::test]
    async fn a_file_that_two_batches_read_differently_up_to_one_byte_is_kept() {
        use std::os::unix::fs::MetadataExt;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("a").display().to_string();
        let text: Vec<u8> = (0..30_000u32).map(|n| (n % 251) as u8).collect();
        let mut other = text.clone();
        other[5_000] ^= 1;
        let bucket = Arc::new(Bucket::default());
        for (now, newer, is_again, end, why) in [
            (&text, &text, false, 20_000, "end at byte 20000"),
            (&other, &text, false, 20_000, "end at byte 20000"),
            (&text, &text, true, 20_000, "end at byte 20000"),
            (&other, &text, true, 20_000, "end at byte 20000"),
            (
                &text,
                &other,
                false,
                20_000,
                "its first 20000 bytes are not",
            ),
            (&other, &other, false, 20_000, ""),
            (&other, &other, true, 20_000, ""),
            // And if the file goes on above the two.
            (&text, &text, true, 30_000, "end at byte 20000"),
            (&other, &text, true, 30_000, "end at byte 20000"),
            (&other, &other, true, 30_000, ""),
        ] {
            let at = format!(
                "it holds the first bytes: {}, the newer batch read them: {}, again: {is_again}, \
                 to {end}",
                now == &text,
                newer == &text
            );
            std::fs::write(&path, &now[..end as usize]).unwrap();
            let inode = std::fs::metadata(&path).unwrap().ino();
            let store = ledger().await;
            let rows = [
                ((0, 20_000), &other, true),
                ((10_000, 20_000), newer, is_again),
                ((20_000, 30_000), now, false),
            ];
            let rows = rows.into_iter().filter(|((_, to), ..)| *to <= end);
            for (n, (range, read, is_again)) in (0..).zip(rows) {
                let batch = batch_of(&path, Some(inode), n, range, Some(read));
                let mut row = row_of(&batch);
                if is_again {
                    row.resume = Some(row.progress_end.clone());
                }
                store.save_batch_state(&row).await.unwrap();
                go_on_to(&*store, &bucket, row.batch_id, batch.state).await;
            }
            let question = ArchiveQuestion {
                path: path.clone(),
                inode,
                end_byte: end,
                read_apart: 0,
            };
            let (found, _) = answer(&store, &bucket, question).await;
            match &found {
                ArchiveAnswer::There => assert_eq!(why, "", "{at}"),
                ArchiveAnswer::Unproven(what) | ArchiveAnswer::OtherBytes(what) => {
                    assert!(!why.is_empty() && what.contains(why), "{at}: {what}");
                }
                _ => panic!("{at}: {found:?}"),
            }
        }
    }

    /// A batch that failed, and a committed one of the same range after it: it
    /// holds the range only if it read the same bytes.
    #[tokio::test]
    async fn a_later_batch_with_other_bytes_does_not_hold_a_range_that_failed() {
        use std::os::unix::fs::MetadataExt;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("a").display().to_string();
        let text: Vec<u8> = (0..10_000u32).map(|n| (n % 251) as u8).collect();
        let mut other = text.clone();
        other[5_000] ^= 1;
        std::fs::write(&path, &text).unwrap();
        let inode = std::fs::metadata(&path).unwrap().ino();
        let bucket = Arc::new(Bucket::default());
        for (read, records, is_held) in [
            (&text, Records::Digest, false),
            (&other, Records::Digest, true),
            // Nobody can tell, and it counts as before.
            (&other, Records::Pages, false),
        ] {
            let store = ledger().await;
            let mut failed = batch_of(&path, Some(inode), 0, (0, 10_000), Some(&text));
            failed.state = BatchState::Failed;
            commit_row(&*store, &bucket, failed).await;
            let mut later = batch_of(&path, Some(inode), 1, (0, 10_000), Some(read));
            later.records = records;
            commit_row(&*store, &bucket, later).await;
            let question = ArchiveQuestion {
                path: path.clone(),
                inode,
                end_byte: 10_000,
                read_apart: 0,
            };
            let (found, _) = said(&store, &bucket, question).await;
            assert_eq!(found.held.is_some(), is_held, "{:?}", found.held);
            let there = found.answer == ArchiveAnswer::There;
            assert_eq!(there, !is_held, "{:?}", found.answer);
        }
    }

    /// A part of the file has no committed row, because that was pruned or never
    /// written: nothing shows that it is archived. With no row of the file at all
    /// nothing is known of it, and it is asked again.
    #[tokio::test]
    async fn a_file_with_a_part_that_has_no_row_is_not_archived() {
        for left_out in 0..5 {
            let (store, bucket) = (ledger().await, Bucket::default());
            for n in (0..4).filter(|n| *n != left_out) {
                let start = u64::from(n) * 10;
                commit(&*store, &bucket, "/a", Some(7), n, (start, start + 10)).await;
            }
            let found = answer(&store, &Arc::new(bucket), file("/a", 40)).await;
            let from = u64::from(left_out) * 10;
            let expected = match left_out {
                4 => (ArchiveAnswer::There, 8),
                _ => (
                    ArchiveAnswer::NoRow {
                        from,
                        to: from + 10,
                    },
                    6,
                ),
            };
            assert_eq!(found, expected, "without row {left_out}");
        }
        let (store, bucket) = (ledger().await, Bucket::default());
        commit(&*store, &bucket, "/a", Some(7), 5, (20, 30)).await;
        // A row from before the inode was recorded can be of this file.
        commit(&*store, &bucket, "/a", None, 4, (10, 20)).await;
        let bucket = Arc::new(bucket);
        let found = answer(&store, &bucket, file("/a", 30)).await;
        assert_eq!(found, (ArchiveAnswer::NoRow { from: 0, to: 10 }, 4));
        let found = answer(&store, &bucket, file("/other", 30)).await;
        assert_eq!(found, (ArchiveAnswer::Unknown, 0));
    }

    /// A store that is down is not asked for every file. The others are told to
    /// wait too.
    #[tokio::test]
    async fn a_round_ends_when_the_store_does_not_answer() {
        let (store, mut bucket) = (ledger().await, Bucket::default());
        for n in 0..40 {
            commit(&*store, &bucket, &format!("/f{n}"), Some(7), n, (0, 10)).await;
        }
        bucket.silent_on = Some("s3://");
        let questions = (0..40).map(|n| file(&format!("/f{n}"), 10)).collect();
        let answers = round(&store, &Arc::new(bucket), questions).await;
        assert_eq!(answers.len(), 40, "every file has an answer");
        let (unknown, skipped): (Vec<_>, Vec<_>) = answers
            .iter()
            .partition(|a| a.answer == ArchiveAnswer::Unknown);
        let most = MAX_UNANSWERED + FILES_AT_ONCE;
        assert!((MAX_UNANSWERED..most).contains(&unknown.len()));
        assert!(skipped.iter().all(|a| a.answer == ArchiveAnswer::Skipped));
        let why = answers[0].why.as_ref().unwrap();
        assert!(why.to_string().contains("test: http 503"), "{why}");
    }

    /// The same when the store answers for the rows of the files' own names and
    /// not for the others, which took a scan of the ledger to find.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_file_left_out_after_the_ledger_was_scanned_waits_too() {
        use std::os::unix::fs::MetadataExt;

        let dir = tempfile::tempdir().unwrap();
        let (store, mut bucket) = (ledger().await, Bucket::default());
        let mut questions = Vec::new();
        for n in 0..40 {
            let path = dir.path().join(n.to_string()).display().to_string();
            let text = format!("{n:020}");
            std::fs::write(&path, &text).unwrap();
            let inode = std::fs::metadata(&path).unwrap().ino();
            let text = Some(text.as_bytes());
            commit_of(&*store, &bucket, "/log", Some(inode), n, (0, 10), text).await;
            commit_of(&*store, &bucket, &path, Some(inode), n, (10, 20), text).await;
            questions.push(ArchiveQuestion {
                path,
                inode,
                end_byte: 20,
                read_apart: 0,
            });
        }
        bucket.silent_on = Some("s3://b/log-");
        let answers = round(&store, &Arc::new(bucket), questions).await;
        let of = |answer| answers.iter().filter(|a| a.answer == answer).count();
        let (unknown, skipped) = (of(ArchiveAnswer::Unknown), of(ArchiveAnswer::Skipped));
        assert!((MAX_UNANSWERED..MAX_UNANSWERED + FILES_AT_ONCE).contains(&unknown));
        assert_eq!(unknown + skipped, 40);
    }

    /// `copytruncate` keeps the inode, so the ledger has a row of it for all the
    /// file ever held. Only those with the first page of the copy are noted.
    #[cfg(unix)]
    #[tokio::test]
    async fn rows_of_what_the_original_held_at_other_times_are_not_kept() {
        use std::os::unix::fs::MetadataExt;

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("log.1").display().to_string();
        std::fs::write(&path, "the text of the copy").unwrap();
        let inode = std::fs::metadata(&path).unwrap().ino();
        let (store, bucket) = (ledger().await, Bucket::default());
        for n in 0..50 {
            let text = match n {
                20 => "the text of the copy".to_owned(),
                n => format!("{n:020}"),
            };
            let text = Some(text.as_bytes());
            commit_of(&*store, &bucket, "/log", Some(1), n, (0, 10), text).await;
        }
        let question = ArchiveQuestion {
            path,
            inode,
            end_byte: 10,
            read_apart: 0,
        };
        let file = Asked::new(question, &Unfinished::default());
        let mut searches = [Search::of(file, Arc::default())];
        scan_ledger(&*store, &mut searches, &mut Seen::new())
            .await
            .unwrap();
        let [search] = searches;
        let endings: Vec<&str> = search.endings.iter().map(|row| &*row.at.1).collect();
        assert_eq!(endings, ["log-00020"]);
        // Reading by name begins with that row itself, and none is older.
        let at = &search.endings[0].at;
        let [name] = &search.names[..] else {
            panic!("one name");
        };
        let oldest = name.oldest.as_ref().map(|(row, _)| row);
        assert_eq!((&*name.path, &name.newest, oldest), ("/log", at, Some(at)));
    }

    /// Every file that is kept is named at DEBUG, with why, and one of each kind is
    /// there to be told.
    #[tokio::test]
    async fn every_file_that_is_kept_is_named() {
        #[derive(Clone, Default)]
        struct Lines(Arc<Mutex<Vec<u8>>>);
        impl std::io::Write for Lines {
            fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
                self.0.lock().unwrap().extend(bytes);
                Ok(bytes.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        // With a second dispatcher every line is wanted, whichever test reached
        // it first.
        let _second = tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default());
        let lines = Lines::default();
        let writer = lines.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_ansi(false)
            .with_max_level(tracing::Level::DEBUG)
            .with_writer(move || writer.clone())
            .finish();
        let _logs = tracing::subscriber::set_default(subscriber);

        let (sender, answers) = unbounded_channel();
        let mut check = Check {
            task: tokio::spawn(std::future::pending()),
            answers,
            unanswered: 0,
        };
        let answered = |path, answer| Answered {
            question: file(path, 30),
            answer,
            began: Instant::now(),
            why: None,
            held: None,
        };
        let no_row = |path| answered(path, ArchiveAnswer::NoRow { from: 0, to: 10 });
        let unknown = Answered {
            why: Some(NoAnswer::Store("http 503".into())),
            ..answered("/b", ArchiveAnswer::Unknown)
        };
        let held = |path| Answered {
            held: Some(format!("bytes 0 to 10 of {path}")),
            ..answered(path, ArchiveAnswer::Unknown)
        };
        for answer in [no_row("/a"), unknown, held("/c"), held("/d"), no_row("/e")] {
            assert!(sender.send(answer).is_ok());
        }
        let mut files = FileSource::new(Vec::new(), TelemetryFormat::Raw, true);
        let until = Instant::now() + Duration::from_millis(50);
        let mut kept = KeptFiles::default();
        let over = check.hand_over(&mut files, until, &mut kept).await;
        assert!(!over, "it goes on");
        let said = String::from_utf8(lines.0.lock().unwrap().clone()).unwrap();
        for line in [
            "/a is not deleted: the ledger has no committed batch of bytes 0 to 10",
            "/b is not deleted: /b: http 503",
            "/c is not deleted: no committed batch holds bytes 0 to 10 of /c",
            "/d is not deleted: no committed batch holds bytes 0 to 10 of /d",
            "/e is not deleted: the ledger has no committed batch of bytes 0 to 10",
        ] {
            assert!(said.contains(line), "{line}: {said}");
        }
        assert_eq!(check.unanswered, 1, "the others say nothing of the store");
        assert_eq!(
            kept.unknown.next_line(false),
            Some((1, "/b: http 503".into()))
        );
        let first = "bytes 0 to 10 of /a".to_owned();
        assert_eq!(kept.no_row.next_line(false), Some((2, first)));
        let first = "bytes 0 to 10 of /c".to_owned();
        assert_eq!(kept.range_open.next_line(false), Some((2, first)));
    }

    /// A line that comes too soon after the last one is not said, and what it
    /// would have said is in the next. No file is counted twice.
    #[test]
    fn what_a_line_leaves_out_is_in_the_next_one() {
        let mut kept = Kept::default();
        assert_eq!(kept.next_line(true), None);
        kept.add("/a", Some("one".into()));
        assert_eq!(kept.next_line(false), Some((1, "one".into())));
        kept.add("/b", None);
        kept.add("/c", Some("two".into()));
        kept.add("/b", Some("three".into()));
        assert_eq!(kept.next_line(false), None, "within a minute");
        kept.said = Instant::now().checked_sub(SAID_EVERY);
        assert_eq!(kept.next_line(false), Some((2, "two".into())));
        assert_eq!(kept.next_line(true), None, "nothing is left");
        kept.add("/a", Some("four".into()));
        assert_eq!(kept.next_line(true), Some((1, "four".into())), "at the end");
    }

    /// The rows of a file that was renamed or copied and then read on: what is
    /// asked for beside the row of its own path, which has bytes 200 to 300.
    #[cfg(unix)]
    #[tokio::test]
    async fn the_rows_of_what_a_file_was_before_are_asked_for() {
        use std::os::unix::fs::MetadataExt;

        /// Path, inode, range and whether it held the file's bytes (or recorded
        /// none). Inode 0 is the file's own.
        type Row = (&'static str, u64, (u64, u64), Option<bool>);
        /// For the first part that has no row, or whose row has no digest.
        enum Kept {
            NoRow(u64, u64),
            NoDigest(u64, u64),
        }
        struct Case {
            what: &'static str,
            /// The oldest first.
            rows: &'static [Row],
            /// The rows that are asked for.
            asked: &'static [usize],
            /// Why the file is kept all the same.
            kept: Option<Kept>,
        }
        const OURS: Option<bool> = Some(true);
        const OTHER: Option<bool> = Some(false);
        let cases = [
            Case {
                what: "renamed",
                rows: &[("/log", 0, (0, 100), OURS), ("/log", 0, (100, 200), OURS)],
                asked: &[0, 1],
                kept: None,
            },
            Case {
                what: "renamed twice",
                rows: &[("/log", 0, (0, 100), OURS), ("/log.1", 0, (100, 200), OURS)],
                asked: &[0, 1],
                kept: None,
            },
            Case {
                what: "renamed, and a file on another filesystem has its inode number",
                rows: &[("/log", 0, (0, 200), OURS), ("/mnt/x", 0, (0, 300), OTHER)],
                asked: &[0],
                kept: None,
            },
            Case {
                what: "renamed, its first row of a release that recorded no page",
                rows: &[("/log", 0, (0, 100), None), ("/log", 0, (100, 200), OURS)],
                asked: &[0, 1],
                kept: Some(Kept::NoDigest(0, 100)),
            },
            Case {
                what: "rows of its inode that nothing shows to be of it",
                rows: &[("/log", 0, (0, 200), None)],
                asked: &[],
                kept: Some(Kept::NoRow(0, 200)),
            },
            Case {
                what: "a copy, whose original has gone on with other lines",
                rows: &[
                    ("/log", 1, (0, 100), OURS),
                    ("/log", 1, (100, 200), OURS),
                    ("/log", 1, (0, 100), OTHER),
                    ("/log", 1, (100, 200), OTHER),
                ],
                asked: &[0, 1],
                kept: None,
            },
            Case {
                what: "a copy of a renamed file",
                rows: &[("/old", 1, (0, 100), OURS), ("/log", 1, (100, 200), OURS)],
                asked: &[0, 1],
                kept: None,
            },
            Case {
                what: "a copy of a copy",
                rows: &[("/log", 1, (0, 100), OURS), ("/log.1", 2, (100, 200), OURS)],
                asked: &[0, 1],
                kept: None,
            },
            Case {
                what: "a copy of a copy that has two rows",
                rows: &[
                    ("/log", 1, (0, 100), OURS),
                    ("/log.1", 2, (100, 150), OURS),
                    ("/log.1", 2, (150, 200), OURS),
                ],
                asked: &[0, 1, 2],
                kept: None,
            },
            Case {
                what: "a copy that was renamed after it was read on",
                rows: &[("/log", 1, (0, 100), OURS), ("/log.1", 0, (100, 200), OURS)],
                asked: &[0, 1],
                kept: None,
            },
            Case {
                what: "a copy, whose original's first row was pruned",
                rows: &[("/log", 1, (100, 200), OURS)],
                asked: &[0],
                kept: Some(Kept::NoRow(0, 100)),
            },
            Case {
                what: "another file with rows of the same length",
                rows: &[("/log", 1, (0, 200), OTHER)],
                asked: &[],
                kept: Some(Kept::NoRow(0, 200)),
            },
        ];
        let text: Vec<u8> = (0..300u32).map(|n| b'a' + (n % 23) as u8).collect();
        let other = vec![b'x'; 300];
        let mut wrong = Vec::new();
        for case in cases {
            let what = case.what;
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("file").display().to_string();
            std::fs::write(&path, &text).unwrap();
            let own = std::fs::metadata(&path).unwrap().ino();
            let (store, bucket) = (ledger().await, Bucket::default());
            let mut objects = Vec::new();
            for (n, (at, inode, range, bytes)) in (0..).zip(case.rows) {
                let inode = if *inode == 0 { own } else { own + inode };
                let bytes = bytes.map(|ours| if ours { &text[..] } else { &other[..] });
                commit_of(&*store, &bucket, at, Some(inode), n, *range, bytes).await;
                objects.push(format!("s3://b/{}-{n:05}.log", at.trim_start_matches('/')));
            }
            let (inode, bytes) = (Some(own), Some(&text[..]));
            commit_of(&*store, &bucket, &path, inode, 90, (200, 300), bytes).await;
            let question = ArchiveQuestion {
                path,
                inode: own,
                end_byte: 300,
                read_apart: 0,
            };
            let bucket = Arc::new(bucket);
            let (found, requests) = said(&store, &bucket, question.clone()).await;
            let is_expected = match (&found.answer, &case.kept) {
                (ArchiveAnswer::There, None) => true,
                (ArchiveAnswer::NoRow { from, to }, Some(Kept::NoRow(of, end))) => {
                    (from, to) == (of, end)
                }
                (ArchiveAnswer::Unproven(why), Some(Kept::NoDigest(from, to))) => {
                    why.contains(&format!("bytes {from} to {to} of it"))
                }
                _ => false,
            };
            if !is_expected || requests != 2 * (case.asked.len() + 1) {
                wrong.push(format!("{what}: {:?}, {requests}", found.answer));
                continue;
            }
            for (n, object) in objects.iter().enumerate() {
                let size = bucket.sizes.lock().unwrap().remove(object).unwrap();
                let (found, _) = said(&store, &bucket, question.clone()).await;
                let missing = names(&found.answer, object);
                assert_eq!(missing, case.asked.contains(&n), "{what}, row {n}");
                bucket.sizes.lock().unwrap().insert(object.clone(), size);
            }
        }
        assert!(wrong.is_empty(), "wrong: {wrong:#?}");
    }

    /// A file whose bytes cannot be compared has no answer: its rows may be
    /// there, and were not asked for.
    #[tokio::test]
    async fn a_file_that_cannot_be_read_has_no_answer() {
        let (store, bucket) = (ledger().await, Bucket::default());
        commit(&*store, &bucket, "/none/log", Some(7), 1, (0, 200)).await;
        commit(&*store, &bucket, "/none/log.1", Some(7), 2, (200, 300)).await;
        let (found, _) = said(&store, &Arc::new(bucket), file("/none/log.1", 300)).await;
        assert_eq!(found.answer, ArchiveAnswer::Unknown);
        let why = found.why.unwrap();
        assert!(matches!(&why, NoAnswer::File(why) if why.contains("the file could not be read")));
    }

    /// Batch `n` of engine `a`, whose claim still runs, in `state`.
    async fn left(
        store: &dyn StateStore,
        (path, inode, n): (&str, u64, u32),
        range: (u64, u64),
        text: Option<&[u8]>,
        state: BatchState,
    ) {
        let mut row = row_of(&batch_of(path, Some(inode), n, range, text));
        row.owner = Some("a".into());
        row.lease_expires_at = Some("2100-01-01T00:00:00+00:00".into());
        store.save_batch_state(&row).await.unwrap();
        let steps: &[BatchState] = match state {
            BatchState::Batching => &[],
            BatchState::Superseded => &[BatchState::Failed, BatchState::Superseded],
            BatchState::ReplayRequired => &[BatchState::Failed, BatchState::ReplayRequired],
            BatchState::Failed => &[BatchState::Failed],
            other => panic!("{other} is not made here"),
        };
        for step in steps {
            let patch = BatchPatch::default();
            let written = store.update_batch_state(&row.batch_id, *step, &patch);
            written.await.unwrap();
        }
    }

    /// The archive of a file is there as far as the ledger names it. A batch read
    /// bytes of it that no later one archived: the file is kept, whoever has the
    /// batch, and whatever name or content the file had then.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_file_is_kept_while_a_range_that_was_read_is_not_archived() {
        use std::os::unix::fs::MetadataExt;
        use BatchState::{Batching, Failed, ReplayRequired, SourceCommitted, Superseded};

        /// Path, inode, range, whether it held the file's bytes, and the state.
        /// Inode 0 is the file's own, and the path "" too.
        type Row = (&'static str, u64, (u64, u64), Option<bool>, BatchState);
        const OURS: Option<bool> = Some(true);
        const OTHER: Option<bool> = Some(false);
        /// Bytes 100 to 300 are archived.
        const REST: Row = ("", 0, (100, 300), OURS, SourceCommitted);
        /// The oldest first, and the part the file is kept for.
        type Case = (&'static str, &'static [Row], Option<(u64, u64)>);
        let cases: &[Case] = &[
            (
                "failed",
                &[("", 0, (0, 100), OURS, Failed), REST],
                Some((0, 100)),
            ),
            (
                "handed back",
                &[("", 0, (0, 100), OURS, ReplayRequired), REST],
                Some((0, 100)),
            ),
            (
                "under way",
                &[("", 0, (0, 100), OURS, Batching), REST],
                Some((0, 100)),
            ),
            (
                "retired by the position",
                &[("", 0, (0, 100), OURS, Superseded), REST],
                Some((0, 100)),
            ),
            (
                "read again",
                &[
                    ("", 0, (0, 100), OURS, Failed),
                    ("", 0, (0, 100), OURS, SourceCommitted),
                    REST,
                ],
                None,
            ),
            (
                "read again in part",
                &[
                    ("", 0, (0, 100), OURS, Failed),
                    ("", 0, (0, 60), OURS, SourceCommitted),
                    REST,
                ],
                Some((60, 100)),
            ),
            (
                "a copy of an archived batch, retired",
                &[
                    ("/log", 0, (0, 100), OURS, SourceCommitted),
                    ("/log", 0, (0, 100), OURS, Superseded),
                    REST,
                ],
                None,
            ),
            (
                "made anew at the path and inode of one that was archived, and retired",
                &[
                    ("", 0, (0, 300), OTHER, SourceCommitted),
                    ("", 0, (0, 100), OURS, Superseded),
                    REST,
                ],
                Some((0, 100)),
            ),
            (
                "truncated in place within what was archived, and retired",
                &[
                    ("", 0, (0, 60), OTHER, SourceCommitted),
                    ("", 0, (60, 200), OTHER, SourceCommitted),
                    ("", 0, (0, 100), OURS, Superseded),
                    REST,
                ],
                Some((0, 100)),
            ),
            (
                "retired, and archived by a batch that was made before it",
                &[
                    ("", 0, (0, 100), OURS, SourceCommitted),
                    ("", 0, (0, 100), OURS, Superseded),
                    REST,
                ],
                None,
            ),
            (
                "failed, and archived by a batch that was made before it",
                &[
                    ("", 0, (0, 100), OURS, SourceCommitted),
                    ("", 0, (0, 100), OURS, Failed),
                    REST,
                ],
                Some((0, 100)),
            ),
            (
                "truncated in place since the range was archived",
                &[
                    ("", 0, (0, 300), OTHER, SourceCommitted),
                    ("", 0, (0, 100), OURS, Failed),
                    REST,
                ],
                Some((0, 100)),
            ),
            (
                "a batch of what the file held before",
                &[("", 0, (0, 100), OTHER, Failed), REST],
                None,
            ),
            (
                "renamed since",
                &[
                    ("/log", 0, (0, 100), OURS, Failed),
                    ("/log", 0, (100, 200), OURS, SourceCommitted),
                    ("", 0, (200, 300), OURS, SourceCommitted),
                ],
                Some((0, 100)),
            ),
            (
                "renamed, and retired by the position",
                &[
                    ("/log", 0, (0, 100), OURS, Superseded),
                    ("/log", 0, (100, 200), OURS, SourceCommitted),
                    ("", 0, (200, 300), OURS, SourceCommitted),
                ],
                Some((0, 100)),
            ),
            (
                "a copy, whose original failed",
                &[
                    ("/log", 1, (0, 100), OURS, Failed),
                    ("/log", 1, (100, 200), OURS, SourceCommitted),
                    ("", 0, (200, 300), OURS, SourceCommitted),
                ],
                Some((0, 100)),
            ),
            (
                "a copy, whose original failed on what came later",
                &[
                    ("/log", 1, (100, 200), OURS, SourceCommitted),
                    ("/log", 1, (0, 100), OTHER, Failed),
                    ("", 0, (200, 300), OURS, SourceCommitted),
                ],
                None,
            ),
            (
                "renamed, and read again before that",
                &[
                    ("/log", 0, (0, 100), OURS, Failed),
                    ("/log", 0, (0, 100), OURS, SourceCommitted),
                    ("/log", 0, (100, 200), OURS, SourceCommitted),
                    ("", 0, (200, 300), OURS, SourceCommitted),
                ],
                None,
            ),
            (
                "read again under another name, and the first rows are gone",
                &[
                    ("", 0, (100, 200), OURS, SourceCommitted),
                    ("", 0, (100, 200), OURS, Failed),
                    ("/log", 0, (100, 200), OURS, SourceCommitted),
                    ("", 0, (200, 300), OURS, SourceCommitted),
                ],
                None,
            ),
            (
                "a copy, whose original was retired by the position",
                &[
                    ("/log", 1, (0, 100), OURS, Superseded),
                    ("/log", 1, (100, 200), OURS, SourceCommitted),
                    ("", 0, (200, 300), OURS, SourceCommitted),
                ],
                Some((0, 100)),
            ),
            (
                "the same, retired after the batch that the copy was read on from",
                &[
                    ("/log", 1, (100, 200), OURS, SourceCommitted),
                    ("/log", 1, (0, 100), OURS, Superseded),
                    ("", 0, (200, 300), OURS, SourceCommitted),
                ],
                Some((0, 100)),
            ),
            (
                "a copy of a copy, whose first original failed",
                &[
                    ("/log", 1, (0, 100), OURS, Failed),
                    ("/log", 1, (100, 150), OURS, SourceCommitted),
                    ("/log.1", 2, (150, 200), OURS, SourceCommitted),
                    ("", 0, (200, 300), OURS, SourceCommitted),
                ],
                Some((0, 100)),
            ),
            (
                "a file on another filesystem with its inode number",
                &[("/mnt/x", 0, (0, 100), OTHER, Failed), REST],
                None,
            ),
            (
                "above what is archived of the file",
                &[
                    ("", 0, (0, 100), OURS, SourceCommitted),
                    REST,
                    ("", 0, (300, 400), OURS, Batching),
                ],
                None,
            ),
        ];
        let text: Vec<u8> = (0..400u32).map(|n| b'a' + (n % 23) as u8).collect();
        let other = vec![b'x'; 400];
        for (what, rows, held) in cases {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("file").display().to_string();
            std::fs::write(&path, &text).unwrap();
            let own = std::fs::metadata(&path).unwrap().ino();
            let (store, bucket) = (ledger().await, Bucket::default());
            for (n, (at, inode, range, bytes, state)) in (0..).zip(*rows) {
                let at = if at.is_empty() { path.as_str() } else { at };
                let inode = if *inode == 0 { own } else { own + inode };
                let bytes = bytes.map(|ours| if ours { &text[..] } else { &other[..] });
                if *state == SourceCommitted {
                    commit_of(&*store, &bucket, at, Some(inode), n, *range, bytes).await;
                } else {
                    left(&*store, (at, inode, n), *range, bytes, *state).await;
                }
            }
            let question = ArchiveQuestion {
                path: path.clone(),
                inode: own,
                end_byte: 300,
                read_apart: 0,
            };
            let (found, _) = said(&store, &Arc::new(bucket), question).await;
            let Some((from, to)) = held else {
                assert_eq!(found.held, None, "{what}");
                // What no batch read can have no row.
                let mut open = vec![(0, 300)];
                for (_, _, (from, to), bytes, state) in *rows {
                    if (*bytes, *state) == (OURS, SourceCommitted) {
                        take_out(&mut open, *from, *to);
                    }
                }
                let expected = match open[..] {
                    [] => ArchiveAnswer::There,
                    [(from, to), ..] => ArchiveAnswer::NoRow { from, to },
                };
                assert_eq!(found.answer, expected, "{what}");
                continue;
            };
            assert_eq!(found.answer, ArchiveAnswer::Unknown, "{what}");
            let said = found.held.unwrap_or_default();
            let part = format!("bytes {from} to {to} of {path}, batch ");
            assert!(said.starts_with(&part), "{what}: {said}");
            let retired = rows.iter().any(|row| row.4 == Superseded);
            assert_eq!(
                said.contains("of engine a, whose claim"),
                !retired,
                "{what}"
            );
        }
    }

    /// Files that are kept for a range say nothing about the store: it is asked
    /// for all the others.
    #[cfg(unix)]
    #[tokio::test]
    async fn files_kept_for_a_range_do_not_end_the_round() {
        use std::os::unix::fs::MetadataExt;

        let dir = tempfile::tempdir().unwrap();
        let (store, bucket) = (ledger().await, Bucket::default());
        let mut questions = Vec::new();
        let kept = 3 * MAX_UNANSWERED as u32;
        for n in 0..kept + 5 {
            let path = dir.path().join(n.to_string()).display().to_string();
            let text = format!("{n:020}");
            std::fs::write(&path, &text).unwrap();
            let inode = std::fs::metadata(&path).unwrap().ino();
            let text = Some(text.as_bytes());
            if n < kept {
                left(
                    &*store,
                    (&path, inode, 0),
                    (0, 10),
                    text,
                    BatchState::Failed,
                )
                .await;
            } else {
                commit_of(&*store, &bucket, &path, Some(inode), 0, (0, 10), text).await;
            }
            commit_of(&*store, &bucket, &path, Some(inode), 1, (10, 20), text).await;
            questions.push(ArchiveQuestion {
                path,
                inode,
                end_byte: 20,
                read_apart: 0,
            });
        }
        let answers = round(&store, &Arc::new(bucket), questions).await;
        let held = answers.iter().filter(|a| a.held.is_some()).count();
        let there = |a: &&Answered| a.answer == ArchiveAnswer::There;
        let there = answers.iter().filter(there).count();
        assert_eq!((held, there), (kept as usize, 5));
    }

    /// Nor do files that were removed or changed since: only what the store and
    /// the ledger do not answer ends it.
    #[tokio::test]
    async fn files_that_are_gone_do_not_end_the_round() {
        let dir = tempfile::tempdir().unwrap();
        let (store, bucket) = (ledger().await, Bucket::default());
        let gone = 3 * MAX_UNANSWERED as u32;
        let mut questions = Vec::new();
        for n in 0..gone {
            let path = dir.path().join(n.to_string()).display().to_string();
            commit_of(
                &*store,
                &bucket,
                &path,
                Some(7),
                n,
                (0, 10),
                Some(b"0123456789"),
            )
            .await;
            questions.push(file(&path, 10));
        }
        commit(&*store, &bucket, "/there", Some(7), gone, (0, 10)).await;
        questions.push(file("/there", 10));
        let answers = round(&store, &Arc::new(bucket), questions).await;
        let of = |answer| answers.iter().filter(|a| a.answer == answer).count();
        assert_eq!(of(ArchiveAnswer::Unknown), gone as usize);
        assert_eq!(of(ArchiveAnswer::There), 1);
    }

    /// Requests and time for a file of 1,000 batches, for 10,000 files of one,
    /// and for 1,000 renamed files of two, for which the ledger of 13,000 rows
    /// is read, with a store that takes 20 ms for an answer.
    #[cfg(unix)]
    #[ignore = "a measurement"]
    #[tokio::test(flavor = "multi_thread")]
    async fn measure() {
        use std::os::unix::fs::MetadataExt;

        let (store, mut bucket) = (ledger().await, Bucket::default());
        for n in 0..1_000 {
            let range = (u64::from(n) * 10, u64::from(n) * 10 + 10);
            commit(&*store, &bucket, "/large", Some(7), n, range).await;
        }
        for n in 0..10_000 {
            commit(
                &*store,
                &bucket,
                &format!("/small-{n}"),
                Some(7),
                n,
                (0, 10),
            )
            .await;
        }
        let dir = tempfile::tempdir().unwrap();
        let mut renamed = Vec::new();
        for n in 0..1_000 {
            let path = dir.path().join(n.to_string()).display().to_string();
            let text = format!("{n:020}");
            std::fs::write(&path, &text).unwrap();
            let inode = std::fs::metadata(&path).unwrap().ino();
            let text = Some(text.as_bytes());
            commit_of(&*store, &bucket, "/log", Some(inode), n, (0, 10), text).await;
            commit_of(&*store, &bucket, &path, Some(inode), n, (10, 20), text).await;
            renamed.push(ArchiveQuestion {
                path,
                inode,
                end_byte: 20,
                read_apart: 0,
            });
        }
        bucket.takes = Duration::from_millis(20);
        let bucket = Arc::new(bucket);
        let small: Vec<_> = (0..10_000)
            .map(|n| file(&format!("/small-{n}"), 10))
            .collect();
        let large = vec![vec![file("/large", 10_000)]];
        for (what, rounds) in [
            ("one file of 1,000 batches", large),
            (
                "10,000 files of one batch",
                small.chunks(FILES_PER_ROUND).map(<[_]>::to_vec).collect(),
            ),
            ("1,000 renamed files of two batches", vec![renamed]),
        ] {
            bucket.asked.store(0, Ordering::Relaxed);
            let (started, count) = (Instant::now(), rounds.len());
            for questions in rounds {
                let answers = round(&store, &bucket, questions).await;
                assert!(answers.iter().all(|a| a.answer == ArchiveAnswer::There));
            }
            println!(
                "{what}: {} requests in {count} round(s), {:?}",
                bucket.asked.load(Ordering::Relaxed),
                started.elapsed()
            );
        }
    }
}
