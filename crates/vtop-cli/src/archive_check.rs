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

use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures::stream::{self, StreamExt};
use tokio::sync::mpsc::{unbounded_channel, UnboundedReceiver, UnboundedSender};
use tokio::task::{JoinError, JoinHandle};
use vtop_adapters::file_source::{
    ArchiveAnswer, ArchiveQuestion, FirstPage, SameBytes, STORE_ANSWER_HOLDS,
};
use vtop_adapters::FileSource;
use vtop_core::errors::VtopError;
use vtop_core::state_machine::BatchState;
use vtop_core::types::{ProgressMarker, SourceType};
use vtop_state::{BatchRecord, StateStore};
use vtop_upload::UploadBackend;

/// The most files one round asks for.
pub(crate) const FILES_PER_ROUND: usize = 1_000;
const FILES_AT_ONCE: usize = 4;
const REQUESTS_PER_FILE: usize = 4;
/// Rows of a file read from the ledger at once.
const ROWS_PER_PAGE: u32 = 500;
const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
/// After this many files without an answer the round ends: a store that does
/// not answer is not asked for each of the others.
const MAX_UNANSWERED: usize = 8;

/// How often the whole ledger is read for one round. The first time finds the
/// rows of a file under its other names, and the row that a copy was read on
/// from; each further one the rows before such a row, or the row that ends where
/// the part that is still open does, as for a copy of a copy.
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
}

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
    /// was the last one. Each file that is `kept` is named here, at DEBUG. So is
    /// one of which a part was not asked for, at INFO: it can be deleted before
    /// the round is over.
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
            if let Some((from, to)) = answered.not_asked {
                tracing::info!(
                    event = "archive_partly_asked",
                    path,
                    from,
                    to,
                    "the store was not asked for a part of {path}, the first of it bytes {from} \
                     to {to}: no committed row in the ledger was found for it. It was pruned, or \
                     these bytes were never archived. The store has what the ledger names of the \
                     file, so it can be deleted"
                );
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
    /// Bytes of a file whose archive is there that no committed row covers, so
    /// that nothing was asked for them.
    not_asked: Option<(u64, u64)>,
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
    stream::iter(under_other_names(&*round.store, partly, &unfinished).await)
        .map(|(file, rows)| round.found_elsewhere(file, rows))
        .buffer_unordered(FILES_AT_ONCE)
        .collect::<()>()
        .await;
}

struct Round {
    store: Arc<dyn StateStore>,
    backend: Arc<dyn UploadBackend>,
    answers: UnboundedSender<Answered>,
    unanswered: AtomicUsize,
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

/// A file that is being asked for.
#[derive(Clone)]
struct Asked {
    question: ArchiveQuestion,
    began: Instant,
    /// The bytes no batch was found for yet.
    open: Vec<(u64, u64)>,
    /// How many batches were.
    batches: usize,
    waiting: Vec<Waiting>,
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
    /// though nothing is missing, and never the other way round.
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
        };
        let (inode, path) = (file.question.inode, file.question.path.clone());
        for row in unfinished.of(Some(inode), &path) {
            if let Some(range) = Range::of(row) {
                file.waits_for(row, &range, &whole);
            }
        }
        file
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
            if (&waiting.row.created_at, &waiting.row.batch_id) <= at {
                take_out(&mut waiting.left, range.start, range.end);
            }
        }
        take_out(&mut self.open, range.start, range.end)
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
            not_asked: None,
            held: None,
        });
    }

    /// Send the answer for `file`. An error is no answer. If all that was found
    /// is there, a range of it can still be archived nowhere.
    async fn send(&self, file: Asked, found: Result<Option<String>, NoAnswer>) {
        let (file, held) = if found == Ok(None) && !file.waiting.is_empty() {
            let copy = file.clone();
            tokio::task::spawn_blocking(move || {
                let held = file.held().map_err(|e| unreadable(&e));
                (file, held)
            })
            .await
            .unwrap_or_else(|_| (copy, Err(not_compared())))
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
                    not_asked: None,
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
                let why = "the store took more than an hour to answer for all of it";
                Err(NoAnswer::Store(why.to_owned()))
            }
            found => found,
        };
        let (answer, why) = match found {
            Ok(None) => (ArchiveAnswer::There, None),
            Ok(Some(what)) => (ArchiveAnswer::Missing(what), None),
            Err(why) => {
                if matches!(why, NoAnswer::Store(_)) {
                    self.unanswered.fetch_add(1, Ordering::Relaxed);
                }
                (ArchiveAnswer::Unknown, Some(why))
            }
        };
        let there = answer == ArchiveAnswer::There;
        // The engine is gone if nobody takes it.
        let _ = self.answers.send(Answered {
            not_asked: file.open.first().copied().filter(|_| there),
            question: file.question,
            answer,
            began: file.began,
            why,
            held: None,
        });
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
            let copy = file.clone();
            let covered = tokio::task::spawn_blocking(move || {
                let rows = file.covered_by(rows, &mut bytes);
                (file, bytes, rows)
            });
            let Ok((compared, opened, rows)) = covered.await else {
                self.send(copy, Err(not_compared())).await;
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
        Some(file)
    }

    /// Ask for the batches [`under_other_names`] found of `file`.
    async fn found_elsewhere(&self, mut file: Asked, rows: Result<Vec<BatchRecord>, NoAnswer>) {
        if self.is_over() {
            self.skip(file);
            return;
        }
        let found = match rows {
            Ok(rows) => {
                file.batches += rows.len();
                self.wrong_with(rows, file.began).await
            }
            Err(why) => Err(why),
        };
        self.send(file, found).await;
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
                let (store, backend) = (Arc::clone(&self.store), Arc::clone(&self.backend));
                async move {
                    if began.elapsed() >= STORE_ANSWER_HOLDS {
                        return Err("the store took more than an hour to answer".to_owned());
                    }
                    match uri {
                        Ok(uri) => missing(store, backend, &uri, size).await,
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

/// Where a row is in the order of the ledger, `(created_at, batch_id)`.
fn position(row: &BatchRecord) -> (String, String) {
    (row.created_at.clone(), row.batch_id.clone())
}

/// What a row archived.
struct Range<'r> {
    path: &'r str,
    inode: Option<u64>,
    start: u64,
    end: u64,
    /// The digest of every byte below `end`.
    digest: Option<&'r str>,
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
/// pruned.
struct Search {
    file: Asked,
    /// The file's first page, or why it could not be read, and whether a row was
    /// found that it was needed for.
    page: std::io::Result<FirstPage>,
    unread: bool,
    /// The rows found of it.
    found: Vec<BatchRecord>,
    /// The inode of the file whose rows are looked for, and the row before
    /// which they are.
    original: Option<(u64, Option<(String, String)>)>,
    /// The names under which that file is known to have been archived.
    names: HashSet<String>,
    /// The rows of the last scan: of that file, and those that end where a part
    /// without a row does, the newest of each digest. A copy was read on from
    /// one of these.
    of_original: Vec<BatchRecord>,
    ending: Vec<BatchRecord>,
    digests: HashSet<(u64, String)>,
    unfinished: Arc<Unfinished>,
}

impl Search {
    /// Blocking.
    fn of(file: Asked, unfinished: Arc<Unfinished>) -> Self {
        Self {
            page: FirstPage::of(&file.question.path, file.question.inode),
            unread: false,
            original: Some((file.question.inode, None)),
            file,
            found: Vec::new(),
            names: HashSet::new(),
            of_original: Vec::new(),
            ending: Vec::new(),
            digests: HashSet::new(),
            unfinished,
        }
    }

    /// Take the row that was retired as SUPERSEDED, if it is of this file or of
    /// its original and read bytes that no committed row was found for yet.
    fn retired(&mut self, row: &BatchRecord, range: &Range<'_>) {
        let original = self.original.as_ref().map(|(inode, _)| *inode);
        if range.inode != original || range.inode.is_none() {
            return;
        }
        // Without the page nothing is known of the file, and `look` says so.
        let Ok(page) = &mut self.page else {
            self.unread = true;
            return;
        };
        if page.matches(&row.progress_end) != Some(false) {
            let open = self.file.open.clone();
            self.file.waits_for(row, range, &open);
        }
    }

    /// Take the committed row if it can be of the file's bytes. Looks at no
    /// file. The rows come the newest first. An inode that `copytruncate` keeps
    /// has the rows of everything the file ever held, so a row with another
    /// first page is not kept.
    fn offer(&mut self, row: &BatchRecord, range: &Range<'_>) {
        let question = &self.file.question;
        if range.path == question.path && range.inode == Some(question.inode) {
            return; // seen before the scan
        }
        let of_original = self.original.as_ref().is_some_and(|(inode, before)| {
            let at = (&row.created_at, &row.batch_id);
            range.inode == Some(*inode) && before.as_ref().is_none_or(|(time, id)| at < (time, id))
        });
        let open = &self.file.open;
        let digest = range
            .digest
            .filter(|_| open.iter().any(|&(_, to)| to == range.end));
        if !of_original && digest.is_none() {
            return;
        }
        let Ok(page) = &mut self.page else {
            self.unread = true;
            return;
        };
        let same_page = page.matches(&row.progress_end);
        if same_page == Some(false) {
            return;
        }
        // One that covers nothing can still show a name to be of this file.
        let covers = open
            .iter()
            .any(|&(from, to)| range.start < to && from < range.end);
        let new_name = same_page.is_some() && !self.names.contains(range.path);
        if of_original && (covers || new_name) {
            self.of_original.push(row.clone());
        }
        if digest.is_some_and(|digest| self.digests.insert((range.end, digest.to_owned()))) {
            self.ending.push(row.clone());
        }
    }

    /// Hold the rows of the last scan against the file. Whether another scan
    /// can find more. Blocking.
    fn look(&mut self) -> std::io::Result<bool> {
        let of_original = std::mem::take(&mut self.of_original);
        let ending = std::mem::take(&mut self.ending);
        self.original = None;
        self.digests.clear();
        if let (Err(e), true) = (&self.page, self.unread) {
            return Err(std::io::Error::other(e.to_string()));
        }
        if of_original.is_empty() && ending.is_empty() {
            return Ok(false);
        }
        let question = &self.file.question;
        let mut bytes = SameBytes::open(&question.path, question.inode)?;
        let mut closer = false;
        for row in of_original {
            let Some(range) = Range::of(&row) else {
                continue;
            };
            // A row of an old release has no page to compare. It counts under a
            // name that a later row has shown to be of this file.
            let is_of_file = match bytes.has_pages_of(&row.progress_end)? {
                Some(same) => same,
                None => self.names.contains(range.path),
            };
            if !is_of_file {
                continue;
            }
            self.names.insert(range.path.to_owned());
            if self.file.archived(&row, &range) {
                self.found.push(row);
                closer = true;
            }
        }
        for row in ending {
            let Some(range) = Range::of(&row) else {
                continue;
            };
            let still_open = self.file.open.iter().any(|&(_, to)| to == range.end);
            if !still_open || !bytes.has_digest_of(&row.progress_end)? {
                continue;
            }
            if !self.file.archived(&row, &range) {
                continue;
            }
            self.names = HashSet::from([range.path.to_owned()]);
            self.original = range.inode.map(|inode| (inode, Some(position(&row))));
            // What the original could not archive, the copy was not read for.
            let open = self.file.open.clone();
            for other in self.unfinished.of(range.inode, range.path) {
                if let Some(theirs) = Range::of(other) {
                    self.file.waits_for(other, &theirs, &open);
                }
            }
            self.found.push(row);
            return Ok(!self.file.open.is_empty());
        }
        // What is open now ends where a row was not looked for yet.
        Ok(closer && !self.file.open.is_empty())
    }
}

/// Blocking.
fn searches_of(files: Vec<Asked>, unfinished: &Arc<Unfinished>) -> Vec<Search> {
    let search = |file| Search::of(file, Arc::clone(unfinished));
    files.into_iter().map(search).collect()
}

/// It has no answer, and waits: else it would be asked for again at once.
fn not_looked_for(file: Asked) -> (Asked, Result<Vec<BatchRecord>, NoAnswer>) {
    (file, Err(not_compared()))
}

/// Of each of `files`, the committed rows under other names that archived the
/// bytes its own rows do not cover. Two kinds count:
///
/// - Rows of its inode that recorded the pages the file has. It was renamed.
/// - A row that ends where a part without a row ends, with the digest of every
///   byte of the file below that. The file is a copy, and was read on from that
///   row. And the rows of the original before it.
///
/// There is no index for either, so the ledger is read from end to end, once
/// for all the files. What is not found was pruned
/// (`engine.ledger_retention_days`) and cannot be asked for.
async fn under_other_names(
    store: &dyn StateStore,
    files: Vec<Asked>,
    unfinished: &Arc<Unfinished>,
) -> Vec<(Asked, Result<Vec<BatchRecord>, NoAnswer>)> {
    let mut done = Vec::with_capacity(files.len());
    let (copy, unfinished) = (files.clone(), Arc::clone(unfinished));
    let opened = tokio::task::spawn_blocking(move || searches_of(files, &unfinished)).await;
    let Ok(mut searches) = opened else {
        return copy.into_iter().map(not_looked_for).collect();
    };
    for _ in 0..MOST_SCANS {
        if searches.is_empty() {
            break;
        }
        let mut inodes: HashMap<u64, Vec<usize>> = HashMap::new();
        let mut ends: HashMap<u64, Vec<usize>> = HashMap::new();
        for (n, search) in searches.iter().enumerate() {
            if let Some((inode, _)) = search.original {
                inodes.entry(inode).or_default().push(n);
            }
            for &(_, to) in &search.file.open {
                ends.entry(to).or_default().push(n);
            }
        }
        let read = store
            .for_each_batch(&mut |row| {
                let retired = row.state == BatchState::Superseded;
                if !retired && row.state != BatchState::SourceCommitted {
                    return Ok(());
                }
                let Some(range) = Range::of(&row) else {
                    return Ok(());
                };
                let same_inode = range.inode.and_then(|inode| inodes.get(&inode));
                if retired {
                    for n in same_inode.into_iter().flatten() {
                        searches[*n].retired(&row, &range);
                    }
                    return Ok(());
                }
                let same_end = range.digest.and_then(|_| ends.get(&range.end));
                let wanted: BTreeSet<usize> = [same_inode, same_end]
                    .into_iter()
                    .flatten()
                    .flatten()
                    .copied()
                    .collect();
                for n in wanted {
                    searches[n].offer(&row, &range);
                }
                Ok(())
            })
            .await;
        if let Err(e) = read {
            let why = unread(&e);
            done.extend(searches.into_iter().map(|s| (s.file, Err(why.clone()))));
            return done;
        }
        let copy: Vec<Asked> = searches.iter().map(|search| search.file.clone()).collect();
        let looked = tokio::task::spawn_blocking(move || {
            let look = |mut search: Search| {
                let more = search.look();
                (search, more)
            };
            searches.into_iter().map(look).collect::<Vec<_>>()
        });
        let Ok(looked) = looked.await else {
            done.extend(copy.into_iter().map(not_looked_for));
            return done;
        };
        searches = Vec::new();
        for (search, more) in looked {
            match more {
                Ok(true) => searches.push(search),
                Ok(false) => done.push((search.file, Ok(search.found))),
                Err(e) => {
                    done.push((search.file, Err(unreadable(&e))));
                }
            }
        }
    }
    // Not looked for to the end, so nothing says that the rest was pruned.
    let why = "it is a copy of a copy, too many times over";
    let why = NoAnswer::File(why.to_owned());
    done.extend(searches.into_iter().map(|s| (s.file, Err(why.clone()))));
    done
}

/// `None` if the store has `uri`, else what it says of it. An error is no
/// answer, and so is any but "it is there" from a backend that cannot tell a
/// missing object from a refused request.
async fn missing(
    store: Arc<dyn StateStore>,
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
            // Of a disk that is not mounted this says nothing.
            crate::archive_place::is_here(store.as_ref(), backend.as_ref(), uri).await?;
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
        /// The keys it does not answer for.
        silent_on: Option<&'static str>,
        /// It cannot tell a missing object from a refused request.
        blind: bool,
        /// How long an answer takes.
        takes: Duration,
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
            tokio::time::sleep(self.takes).await;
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

    async fn ledger() -> Arc<SqliteStateStore> {
        Arc::new(SqliteStateStore::connect("sqlite::memory:").await.unwrap())
    }

    /// Batch `n` of `path`, bytes `from..to` of the file with `inode`,
    /// committed; its object and manifest are put into `bucket`.
    async fn commit(
        store: &SqliteStateStore,
        bucket: &Bucket,
        path: &str,
        inode: Option<u64>,
        n: u32,
        range: (u64, u64),
    ) {
        commit_of(store, bucket, path, inode, n, range, None).await;
    }

    /// The first row of a batch of a file that held `text`: it has its pages and
    /// digest.
    fn row_of(
        path: &str,
        inode: Option<u64>,
        n: u32,
        (from, to): (u64, u64),
        text: Option<&[u8]>,
    ) -> BatchRecord {
        let below = |end: u64| text.map(|text| &text[..end as usize]);
        let digest = |end| {
            let mut chain = PrefixChain::new();
            chain.update(below(end)?);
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
        };
        let at = format!("2026-01-01T00:00:00.{n:09}+00:00");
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

    /// [`commit`], of a file that held `text`.
    async fn commit_of(
        store: &SqliteStateStore,
        bucket: &Bucket,
        path: &str,
        inode: Option<u64>,
        n: u32,
        range: (u64, u64),
        text: Option<&[u8]>,
    ) {
        let row = row_of(path, inode, n, range, text);
        store.save_batch_state(&row).await.unwrap();
        let id = row.batch_id;
        let (object, manifest) = (format!("s3://b/{id}.log"), format!("s3://b/{id}.json"));
        for state in [
            BatchState::Sealed,
            BatchState::Compressed,
            BatchState::Checksummed,
            BatchState::ObjectUploaded,
            BatchState::ManifestUploaded,
            BatchState::Verified,
            BatchState::SourceCommitted,
        ] {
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
        }
    }

    async fn round(
        store: &Arc<SqliteStateStore>,
        bucket: &Arc<Bucket>,
        questions: Vec<ArchiveQuestion>,
    ) -> Vec<Answered> {
        let (sender, mut answers) = unbounded_channel();
        ask(store.clone(), bucket.clone(), questions, sender).await;
        std::iter::from_fn(|| answers.try_recv().ok()).collect()
    }

    /// What is said of one file, and how many requests it took.
    async fn said(
        store: &Arc<SqliteStateStore>,
        bucket: &Arc<Bucket>,
        question: ArchiveQuestion,
    ) -> (Answered, usize) {
        bucket.asked.store(0, Ordering::Relaxed);
        let mut answers = round(store, bucket, vec![question]).await;
        assert_eq!(answers.len(), 1, "one question");
        (answers.remove(0), bucket.asked.load(Ordering::Relaxed))
    }

    async fn answer(
        store: &Arc<SqliteStateStore>,
        bucket: &Arc<Bucket>,
        question: ArchiveQuestion,
    ) -> (ArchiveAnswer, usize) {
        let (said, requests) = said(store, bucket, question).await;
        (said.answer, requests)
    }

    fn names(answer: &ArchiveAnswer, what: &str) -> bool {
        matches!(answer, ArchiveAnswer::Missing(why) if why.contains(what))
    }

    /// `localfs`: with its disk away nothing is there, and that is no answer.
    #[tokio::test]
    async fn a_disk_that_is_not_mounted_is_no_answer() {
        let disk = tempfile::tempdir().unwrap();
        let store = ledger().await;
        let backend = || {
            Arc::new(vtop_upload::localfs_backend::LocalFsBackend::new(
                disk.path(),
            ))
        };
        let uri = "s3://b/a.log";
        let away = missing(store.clone(), backend(), uri, None).await;
        assert!(away.unwrap_err().contains("not mounted"));

        std::fs::create_dir(disk.path().join("b")).unwrap();
        let marker = vtop_upload::localfs_backend::ARCHIVE_MARKER;
        std::fs::write(disk.path().join("b").join(marker), "").unwrap();
        let gone = missing(store, backend(), uri, None).await.unwrap();
        assert!(gone.unwrap().contains("does not exist"));
    }

    #[tokio::test]
    async fn every_batch_the_file_consists_of_is_asked_for() {
        let (store, mut bucket) = (ledger().await, Bucket::default());
        for n in 0..3 {
            let range = (u64::from(n) * 10, u64::from(n) * 10 + 10);
            commit(&store, &bucket, "/a", Some(7), n, range).await;
        }
        // The file that was at the path before, and one at another path.
        commit(&store, &bucket, "/a", Some(8), 3, (0, 90)).await;
        commit(&store, &bucket, "/b", Some(7), 4, (0, 90)).await;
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
        commit(&store, &bucket, "/a", Some(7), 0, (0, 100)).await;
        commit(&store, &bucket, "/a", Some(7), 1, (0, 10)).await;
        commit(&store, &bucket, "/a", Some(7), 2, (10, 30)).await;
        bucket.sizes.lock().unwrap().remove("s3://b/a-00000.log");
        let bucket = Arc::new(bucket);
        let found = answer(&store, &bucket, file("/a", 30)).await;
        assert_eq!(found, (ArchiveAnswer::There, 4));
        // Above the newer ones only the old one is left to ask for.
        let (found, _) = answer(&store, &bucket, file("/a", 31)).await;
        assert!(names(&found, "a-00000.log"), "{found:?}");
    }

    /// Rows that were pruned cannot be asked for: the ones left decide. With
    /// none of the file at all nothing is known of it.
    #[tokio::test]
    async fn the_rows_that_are_left_decide() {
        let (store, bucket) = (ledger().await, Bucket::default());
        commit(&store, &bucket, "/a", Some(7), 5, (20, 30)).await;
        // A row from before the inode was recorded can be of this file.
        commit(&store, &bucket, "/a", None, 4, (10, 20)).await;
        let bucket = Arc::new(bucket);
        let (found, requests) = said(&store, &bucket, file("/a", 30)).await;
        assert_eq!((found.answer, requests), (ArchiveAnswer::There, 4));
        assert_eq!(found.not_asked, Some((0, 10)), "and it is said");
        let found = answer(&store, &bucket, file("/other", 30)).await;
        assert_eq!(found, (ArchiveAnswer::Unknown, 0));
    }

    /// A store that is down is not asked for every file. The others are told to
    /// wait too.
    #[tokio::test]
    async fn a_round_ends_when_the_store_does_not_answer() {
        let (store, mut bucket) = (ledger().await, Bucket::default());
        for n in 0..40 {
            commit(&store, &bucket, &format!("/f{n}"), Some(7), n, (0, 10)).await;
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
            commit_of(&store, &bucket, "/log", Some(inode), n, (0, 10), text).await;
            commit_of(&store, &bucket, &path, Some(inode), n, (10, 20), text).await;
            questions.push(ArchiveQuestion {
                path,
                inode,
                end_byte: 20,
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
    /// file ever held. Only those with the first page of the copy are kept.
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
            commit_of(&store, &bucket, "/log", Some(1), n, (0, 10), text).await;
        }
        let question = ArchiveQuestion {
            path,
            inode,
            end_byte: 10,
        };
        let mut search = Search::of(Asked::new(question, &Unfinished::default()), Arc::default());
        search.original = Some((1, None));
        store
            .for_each_batch(&mut |row| {
                if let Some(range) = Range::of(&row) {
                    search.offer(&row, &range);
                }
                Ok(())
            })
            .await
            .unwrap();
        let ids = |rows: &[BatchRecord]| -> Vec<String> {
            rows.iter().map(|row| row.batch_id.clone()).collect()
        };
        assert_eq!(ids(&search.of_original), ["log-00020"]);
        assert_eq!(ids(&search.ending), ["log-00020"]);
    }

    /// The round goes on, but a file can be deleted on the answer it has. So it
    /// is said before that what was not asked for, and why another file has no
    /// answer is there to be told.
    #[tokio::test]
    async fn a_part_that_was_not_asked_for_is_said_before_the_round_is_over() {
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
            not_asked: None,
            held: None,
        };
        let there = Answered {
            not_asked: Some((0, 10)),
            ..answered("/a", ArchiveAnswer::There)
        };
        let unknown = Answered {
            why: Some(NoAnswer::Store("http 503".into())),
            ..answered("/b", ArchiveAnswer::Unknown)
        };
        let held = |path| Answered {
            held: Some(format!("bytes 0 to 10 of {path}")),
            ..answered(path, ArchiveAnswer::Unknown)
        };
        for answer in [there, unknown, held("/c"), held("/d")] {
            assert!(sender.send(answer).is_ok());
        }
        let mut files = FileSource::new(Vec::new(), TelemetryFormat::Raw, true);
        let until = Instant::now() + Duration::from_millis(50);
        let mut kept = KeptFiles::default();
        let over = check.hand_over(&mut files, until, &mut kept).await;
        assert!(!over, "it goes on");
        let said = String::from_utf8(lines.0.lock().unwrap().clone()).unwrap();
        for line in [
            "not asked for a part of /a, the first of it bytes 0 to 10",
            "/b is not deleted: /b: http 503",
            "/c is not deleted: no committed batch holds bytes 0 to 10 of /c",
            "/d is not deleted: no committed batch holds bytes 0 to 10 of /d",
        ] {
            assert!(said.contains(line), "{line}: {said}");
        }
        assert_eq!(check.unanswered, 1, "the others say nothing of the store");
        assert_eq!(
            kept.unknown.next_line(false),
            Some((1, "/b: http 503".into()))
        );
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
        struct Case {
            what: &'static str,
            /// The oldest first.
            rows: &'static [Row],
            /// The rows that are asked for.
            asked: &'static [usize],
            not_asked: Option<(u64, u64)>,
        }
        const OURS: Option<bool> = Some(true);
        const OTHER: Option<bool> = Some(false);
        let cases = [
            Case {
                what: "renamed",
                rows: &[("/log", 0, (0, 100), OURS), ("/log", 0, (100, 200), OURS)],
                asked: &[0, 1],
                not_asked: None,
            },
            Case {
                what: "renamed twice",
                rows: &[("/log", 0, (0, 100), OURS), ("/log.1", 0, (100, 200), OURS)],
                asked: &[0, 1],
                not_asked: None,
            },
            Case {
                what: "renamed, and a file on another filesystem has its inode number",
                rows: &[("/log", 0, (0, 200), OURS), ("/mnt/x", 0, (0, 300), OTHER)],
                asked: &[0],
                not_asked: None,
            },
            Case {
                what: "renamed, its first row of a release that recorded no page",
                rows: &[("/log", 0, (0, 100), None), ("/log", 0, (100, 200), OURS)],
                asked: &[0, 1],
                not_asked: None,
            },
            Case {
                what: "rows of its inode that nothing shows to be of it",
                rows: &[("/log", 0, (0, 200), None)],
                asked: &[],
                not_asked: Some((0, 200)),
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
                not_asked: None,
            },
            Case {
                what: "a copy of a renamed file",
                rows: &[("/old", 1, (0, 100), OURS), ("/log", 1, (100, 200), OURS)],
                asked: &[0, 1],
                not_asked: None,
            },
            Case {
                what: "a copy of a copy",
                rows: &[("/log", 1, (0, 100), OURS), ("/log.1", 2, (100, 200), OURS)],
                asked: &[0, 1],
                not_asked: None,
            },
            Case {
                what: "a copy of a copy that has two rows",
                rows: &[
                    ("/log", 1, (0, 100), OURS),
                    ("/log.1", 2, (100, 150), OURS),
                    ("/log.1", 2, (150, 200), OURS),
                ],
                asked: &[0, 1, 2],
                not_asked: None,
            },
            Case {
                what: "a copy that was renamed after it was read on",
                rows: &[("/log", 1, (0, 100), OURS), ("/log.1", 0, (100, 200), OURS)],
                asked: &[0, 1],
                not_asked: None,
            },
            Case {
                what: "a copy, whose original's first row was pruned",
                rows: &[("/log", 1, (100, 200), OURS)],
                asked: &[0],
                not_asked: Some((0, 100)),
            },
            Case {
                what: "another file with rows of the same length",
                rows: &[("/log", 1, (0, 200), OTHER)],
                asked: &[],
                not_asked: Some((0, 200)),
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
                commit_of(&store, &bucket, at, Some(inode), n, *range, bytes).await;
                objects.push(format!("s3://b/{}-{n:05}.log", at.trim_start_matches('/')));
            }
            let (inode, bytes) = (Some(own), Some(&text[..]));
            commit_of(&store, &bucket, &path, inode, 90, (200, 300), bytes).await;
            let question = ArchiveQuestion {
                path,
                inode: own,
                end_byte: 300,
            };
            let bucket = Arc::new(bucket);
            let (found, requests) = said(&store, &bucket, question.clone()).await;
            let expected = (case.not_asked, 2 * (case.asked.len() + 1));
            assert_eq!(found.answer, ArchiveAnswer::There, "{what}");
            if (found.not_asked, requests) != expected {
                wrong.push(format!("{what}: {:?}, {requests}", found.not_asked));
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
        commit(&store, &bucket, "/none/log", Some(7), 1, (0, 200)).await;
        commit(&store, &bucket, "/none/log.1", Some(7), 2, (200, 300)).await;
        let (found, _) = said(&store, &Arc::new(bucket), file("/none/log.1", 300)).await;
        assert_eq!(found.answer, ArchiveAnswer::Unknown);
        let why = found.why.unwrap();
        assert!(matches!(&why, NoAnswer::File(why) if why.contains("the file could not be read")));
    }

    /// Batch `n` of engine `a`, whose claim still runs, in `state`.
    async fn left(
        store: &SqliteStateStore,
        (path, inode, n): (&str, u64, u32),
        range: (u64, u64),
        text: Option<&[u8]>,
        state: BatchState,
    ) {
        let mut row = row_of(path, Some(inode), n, range, text);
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
                    commit_of(&store, &bucket, at, Some(inode), n, *range, bytes).await;
                } else {
                    left(&store, (at, inode, n), *range, bytes, *state).await;
                }
            }
            let question = ArchiveQuestion {
                path: path.clone(),
                inode: own,
                end_byte: 300,
            };
            let (found, _) = said(&store, &Arc::new(bucket), question).await;
            let Some((from, to)) = held else {
                assert_eq!(found.held, None, "{what}");
                assert_eq!(found.answer, ArchiveAnswer::There, "{what}");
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
                left(&store, (&path, inode, 0), (0, 10), text, BatchState::Failed).await;
            } else {
                commit_of(&store, &bucket, &path, Some(inode), 0, (0, 10), text).await;
            }
            commit_of(&store, &bucket, &path, Some(inode), 1, (10, 20), text).await;
            questions.push(ArchiveQuestion {
                path,
                inode,
                end_byte: 20,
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
                &store,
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
        commit(&store, &bucket, "/there", Some(7), gone, (0, 10)).await;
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
            commit(&store, &bucket, "/large", Some(7), n, range).await;
        }
        for n in 0..10_000 {
            commit(&store, &bucket, &format!("/small-{n}"), Some(7), n, (0, 10)).await;
        }
        let dir = tempfile::tempdir().unwrap();
        let mut renamed = Vec::new();
        for n in 0..1_000 {
            let path = dir.path().join(n.to_string()).display().to_string();
            let text = format!("{n:020}");
            std::fs::write(&path, &text).unwrap();
            let inode = std::fs::metadata(&path).unwrap().ino();
            let text = Some(text.as_bytes());
            commit_of(&store, &bucket, "/log", Some(inode), n, (0, 10), text).await;
            commit_of(&store, &bucket, &path, Some(inode), n, (10, 20), text).await;
            renamed.push(ArchiveQuestion {
                path,
                inode,
                end_byte: 20,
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
                assert!(answers
                    .iter()
                    .all(|a| a.answer == ArchiveAnswer::There && a.not_asked.is_none()));
            }
            println!(
                "{what}: {} requests in {count} round(s), {:?}",
                bucket.asked.load(Ordering::Relaxed),
                started.elapsed()
            );
        }
    }
}
