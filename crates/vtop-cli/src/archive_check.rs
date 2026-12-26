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

use std::collections::{HashMap, HashSet, VecDeque};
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

/// How often the whole ledger is read for one round. Once is enough for files
/// that were renamed and for copies. Each further time finds what the original
/// of a copy was itself a copy of.
const MOST_SCANS: usize = 8;

/// What is held for one file does not grow with its history: its other names,
/// and the rows that a copy can have been read on from, the newest first. A file
/// with more names has no answer, and is kept. For more such rows the ledger is
/// read again.
const MOST_NAMES: usize = 64;
const MOST_ENDINGS: usize = 16;

/// Rows of one instant come in no order, and are looked at together. An engine
/// gives no two rows the same time since v0.12.7. Before that a coarse clock did,
/// for a few. With more than so many, the search has no answer.
const MOST_OF_ONE_INSTANT: usize = 1_000;

/// A round that is under way. Dropped, it ends.
pub(crate) struct Check {
    task: JoinHandle<()>,
    answers: UnboundedReceiver<Answered>,
    /// Files that the store gave no answer for.
    unanswered: usize,
    /// Files without an answer that were not told of yet, the ones that were
    /// skipped included, and why the first has none.
    pub untold: usize,
    pub why: Option<String>,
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
            untold: 0,
            why: None,
        }
    }

    /// Give `files` the answers that are there or come by `until`. Whether that
    /// was the last one. A file of which a part was not asked for is named here:
    /// it can be deleted before the round is over.
    pub async fn hand_over(&mut self, files: &mut FileSource, until: Instant) -> bool {
        loop {
            let next = tokio::time::timeout_at(until.into(), self.answers.recv()).await;
            let answered = match next {
                Err(_) => return false,
                Ok(None) => return true,
                Ok(Some(answered)) => answered,
            };
            match answered.answer {
                ArchiveAnswer::Unknown => {
                    self.unanswered += 1;
                    self.untold += 1;
                }
                ArchiveAnswer::Skipped => self.untold += 1,
                ArchiveAnswer::There | ArchiveAnswer::Missing(_) => {}
            }
            if let Some(why) = answered.why {
                self.why.get_or_insert(why);
            }
            if let Some((from, to)) = answered.not_asked {
                let path = &answered.question.path;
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

/// The answer for one file, handed over as soon as it is known.
struct Answered {
    question: ArchiveQuestion,
    answer: ArchiveAnswer,
    /// When the store was first asked about the file.
    began: Instant,
    /// Why there is no answer.
    why: Option<String>,
    /// Bytes of a file whose archive is there that no committed row covers, so
    /// that nothing was asked for them.
    not_asked: Option<(u64, u64)>,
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
    let partly: Vec<Option<Asked>> = stream::iter(questions)
        .map(|question| round.under_its_name(Asked::new(question)))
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
    let scans = round.under_other_names(partly).await;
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
}

impl Asked {
    fn new(question: ArchiveQuestion) -> Self {
        Self {
            open: vec![(0, question.end_byte)],
            question,
            began: Instant::now(),
            batches: 0,
        }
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
        });
    }

    /// Send the answer for `file`. An error is no answer.
    fn send(&self, file: Asked, found: Result<Option<String>, String>) {
        let found = match found {
            Ok(None) if file.batches == 0 => {
                Err("the ledger has no committed batch of it".to_owned())
            }
            Ok(None) if file.began.elapsed() >= STORE_ANSWER_HOLDS => {
                Err("the store took more than an hour to answer for all of it".to_owned())
            }
            found => found,
        };
        let (answer, why) = match found {
            Ok(None) => (ArchiveAnswer::There, None),
            Ok(Some(what)) => (ArchiveAnswer::Missing(what), None),
            Err(why) => {
                self.unanswered.fetch_add(1, Ordering::Relaxed);
                let why = format!("{}: {why}", file.question.path);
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
        });
    }

    /// Ask for the batches archived under the file's own path, the newest
    /// first, until they cover it. An older batch of a range that a newer one
    /// covers is of what the file held before it was truncated, or was archived
    /// twice. Gives the file back, without an answer, if they do not cover it.
    async fn under_its_name(&self, mut file: Asked) -> Option<Asked> {
        if self.is_over() {
            self.skip(file);
            return None;
        }
        file.began = Instant::now();
        let mut last: Option<(String, String)> = None;
        while !file.open.is_empty() {
            let below = last.as_ref().map(|(at, id)| (at.as_str(), id.as_str()));
            let path = &file.question.path;
            let rows = self
                .store
                .committed_batches_of_path(SourceType::File, path, below, ROWS_PER_PAGE)
                .await;
            let mut rows = match rows {
                Ok(rows) => rows,
                Err(e) => {
                    self.send(file, Err(unread(&e)));
                    return None;
                }
            };
            let more = rows.len() == ROWS_PER_PAGE as usize;
            last = rows.last().map(position);
            // A row without an inode can be of this file.
            rows.retain(|row| {
                Range::of(row).is_some_and(|range| {
                    range.inode.is_none_or(|inode| inode == file.question.inode)
                        && take_out(&mut file.open, range.start, range.end)
                })
            });
            file.batches += rows.len();
            match self.wrong_with(rows, file.began).await {
                Ok(None) => {}
                found => {
                    self.send(file, found);
                    return None;
                }
            }
            if !more {
                break;
            }
        }
        if file.open.is_empty() {
            self.send(file, Ok(None));
            return None;
        }
        Some(file)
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
    /// pruned (`engine.ledger_retention_days`) and cannot be asked for.
    ///
    /// Returns how often the ledger was read.
    async fn under_other_names(&self, files: Vec<Asked>) -> usize {
        let copy = files.clone();
        let mut searches = match blocking(move || searches_of(files)).await {
            Ok(searches) => searches,
            Err(why) => {
                for file in copy {
                    self.send(file, Err(why.clone()));
                }
                return 0;
            }
        };
        let mut ends = Ends::new();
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
            if let Err(e) = scan_ledger(&*self.store, &mut searches, &mut ends).await {
                for search in searches {
                    self.send(search.file, Err(unread(&e)));
                }
                return scan + 1;
            }
            let looked = stream::iter(searches).map(|search| self.look(search, &ends));
            let looked = looked.buffer_unordered(FILES_AT_ONCE);
            let looked: Vec<Option<Search>> = looked.collect().await;
            searches = looked.into_iter().flatten().collect();
        }
        // Not looked for to the end, so nothing says that the rest was pruned.
        let why = "it is a copy of a copy, too many times over, or its original was written anew \
                   too often";
        for search in searches {
            self.send(search.file, Err(why.to_owned()));
        }
        MOST_SCANS
    }

    /// Ask for the rows that the last scan led to. Gives the search back if
    /// another scan can find more; else the file has its answer.
    async fn look(&self, mut search: Search, ends: &Ends) -> Option<Search> {
        if self.is_over() {
            self.skip(search.file);
            return None;
        }
        let found = match self.found_of(&mut search).await {
            Ok(()) if search.file.open.is_empty() => Ok(None),
            Ok(()) if search.more_names => Err(format!(
                "it was archived under more than {MOST_NAMES} other names, which are too many to \
                 look for. It stays until you remove it. `vtopctl scrub` says whether its objects \
                 are there"
            )),
            Ok(()) if search.needs_a_scan(ends) => return Some(search),
            Ok(()) => Ok(None),
            Err(found) => found,
        };
        self.send(search.file, found);
        None
    }

    /// Hold the rows that the last scan led to against the file, take out what
    /// they cover, and ask the store for them. An error is the answer: a batch is
    /// missing, or something could not be read.
    async fn found_of(&self, search: &mut Search) -> Result<(), Found> {
        if let (Err(e), true) = (&search.page, search.unread) {
            return Err(Err(file_unread(e)));
        }
        if search.names.is_empty() && search.endings.is_empty() {
            return Ok(());
        }
        let (path, inode) = (
            search.file.question.path.clone(),
            search.file.question.inode,
        );
        let open = std::mem::take(&mut search.file.open);
        let mut held = compared(move || Held::of(&path, inode, open)).await?;
        if std::mem::take(&mut search.is_first) {
            held = self.walk(search, held, inode, None).await?;
        }
        for ending in std::mem::take(&mut search.endings) {
            search.looked_at(&ending.at);
            if !held.open.iter().any(|&(_, to)| to == ending.end_byte) {
                continue;
            }
            let end = ending.end;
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
                let why = "rows of it were pruned from the ledger while it was looked for";
                return Err(Err(why.to_owned()));
            };
            let Some(range) = Range::of(&row) else {
                continue;
            };
            take_out(&mut held.open, range.start, range.end);
            held.shown = HashSet::from([range.path.to_owned()]);
            let original = range.inode;
            self.ask_for(&mut search.file, vec![row]).await?;
            if let Some(original) = original {
                let before = Some(&*ending.at.0);
                held = self.walk(search, held, original, before).await?;
            }
        }
        search.file.open = held.open;
        Ok(())
    }

    /// Take the rows of the file `inode`, up to those created at `before`, under
    /// the names that the scan noted, the newest first, until nothing is open.
    async fn walk(
        &self,
        search: &mut Search,
        mut held: Held,
        inode: u64,
        before: Option<&str>,
    ) -> Result<Held, Found> {
        let mut names = search.names_of(inode, before);
        let page = (ROWS_PER_PAGE / u32::try_from(names.len().max(1)).unwrap_or(u32::MAX)).max(16);
        while !held.open.is_empty() {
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
            self.ask_for(&mut search.file, rows).await?;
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
    ) -> Result<Option<String>, String> {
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
            if let Some(what) = answer? {
                return Ok(Some(what));
            }
        }
        Ok(None)
    }
}

fn unread(e: &VtopError) -> String {
    format!("the ledger could not be read ({e})")
}

/// The same as the answer for a file.
fn ledger_unread(e: &VtopError) -> Found {
    Err(unread(e))
}

fn file_unread(e: &std::io::Error) -> String {
    format!("the file could not be read ({e})")
}

/// Run `work`, which reads a file.
async fn blocking<T: Send + 'static>(
    work: impl FnOnce() -> T + Send + 'static,
) -> Result<T, String> {
    let done = tokio::task::spawn_blocking(work).await;
    done.map_err(|_| "comparing the file with the ledger ended abnormally".to_owned())
}

/// The same. An error is the answer for the file: it waits, else it would be
/// asked for again at once.
async fn compared<T: Send + 'static>(
    work: impl FnOnce() -> std::io::Result<T> + Send + 'static,
) -> Result<T, Found> {
    match blocking(work).await {
        Ok(done) => done.map_err(|e| Err(file_unread(&e))),
        Err(why) => Err(Err(why)),
    }
}

/// What is known of a file at the end: what is wrong with its archive, if
/// anything. An error is no answer.
type Found = Result<Option<String>, String>;

/// Where a row is in the order of the ledger, `(created_at, batch_id)`.
type Position = (String, String);

fn position(row: &BatchRecord) -> Position {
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
}

/// A name that a file was archived under, with the first page of the one that is
/// looked for, or with none recorded.
struct Name {
    inode: u64,
    path: String,
    /// When the newest such row was created, where reading starts.
    newest: String,
    /// When the oldest one with bytes of an open part was, where it ends. With
    /// none there is nothing to read.
    oldest: Option<String>,
}

/// A row that ends where a part without a row does, the newest of its digest. A
/// copy was read on from one of these.
struct Ending {
    at: Position,
    path: String,
    inode: Option<u64>,
    end_byte: u64,
    end: ProgressMarker,
}

impl Search {
    /// Blocking.
    fn of(file: Asked) -> Self {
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
        let Some(has_page) = self.can_be_of_it(row, range) else {
            return;
        };
        // One that covers nothing can still show a name to be of this file.
        let covers = overlaps(&self.file.open, range);
        let is_it = |name: &Name| name.inode == inode && name.path == range.path;
        let is_shown = |ending: &Ending| ending.inode == Some(inode) && ending.path == range.path;
        let n = match self.names.iter().position(is_it) {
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
                    newest: row.created_at.clone(),
                    oldest: None,
                });
                self.names.len() - 1
            }
        };
        if covers {
            let oldest = self.names[n].oldest.get_or_insert_default();
            oldest.clone_from(&row.created_at);
        }
    }

    /// The names of the file `inode` to read rows by, from the instant of the
    /// newest row noted on, or from `before` if that is earlier.
    fn names_of(&self, inode: u64, before: Option<&str>) -> Vec<Pages> {
        let names = self.names.iter().filter(|name| name.inode == inode);
        let pages = names.filter_map(|name| {
            let first = before.map_or(&*name.newest, |before| before.min(&name.newest));
            Some(Pages {
                path: name.path.clone(),
                inode,
                oldest: name.oldest.clone()?,
                // Every row of that instant is below this, and none of a later.
                below: (format!("{first}~"), String::new()),
                has_more: true,
                rows: VecDeque::new(),
            })
        });
        pages.collect()
    }

    /// Whether another scan can find more: a part ends now where no row was
    /// looked for yet and one does end, or there were more rows than are held.
    /// Then this is made ready for it.
    fn needs_a_scan(&mut self, ends: &Ends) -> bool {
        let mut open = self.file.open.iter().map(|&(_, to)| to);
        let is_new = open.any(|to| !self.asked.contains(&to) && ends.has(to));
        let mut open = self.file.open.iter().map(|&(_, to)| to);
        let is_left = self.more_endings && open.any(|to| self.asked.contains(&to));
        if is_new {
            self.below = None;
        }
        self.inodes.clear();
        self.names.clear();
        self.left_out = false;
        self.more_endings = false;
        is_new || is_left
    }
}

/// The rows of one file under one name, read a page at a time.
struct Pages {
    path: String,
    inode: u64,
    /// No row that was created before this is read.
    oldest: String,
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
                if row.created_at < self.oldest {
                    self.has_more = false;
                    break;
                }
                if Range::of(&row).is_some_and(|range| range.inode == Some(self.inode)) {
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
    open: Vec<(u64, u64)>,
    /// The names that a row has shown to be of the file.
    shown: HashSet<String>,
}

impl Held {
    /// Blocking.
    fn of(path: &str, inode: u64, open: Vec<(u64, u64)>) -> std::io::Result<Self> {
        Ok(Self {
            bytes: SameBytes::open(path, inode)?,
            open,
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
            if !overlaps(&self.open, &range) && self.shown.contains(range.path) {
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
            if take_out(&mut self.open, range.start, range.end) {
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

/// Where the rows with a digest end, of the whole ledger, in 8 MiB however many
/// they are. So the ledger is not read again for a part that no row ends at, as
/// when the rest was pruned. Two ends can have the same place: that costs one
/// more scan.
struct Ends(Vec<u64>);

impl Ends {
    const BITS: u32 = 26;

    fn new() -> Self {
        Self(vec![0; 1 << (Self::BITS - 6)])
    }

    /// The word and the bit in it.
    fn place(end: u64) -> (usize, u64) {
        let n = end.wrapping_mul(0x9E37_79B9_7F4A_7C15) >> (64 - Self::BITS);
        ((n >> 6) as usize, 1 << (n & 63))
    }

    fn add(&mut self, end: u64) {
        let (word, bit) = Self::place(end);
        self.0[word] |= bit;
    }

    fn has(&self, end: u64) -> bool {
        let (word, bit) = Self::place(end);
        self.0[word] & bit != 0
    }
}

/// Blocking.
fn searches_of(files: Vec<Asked>) -> Vec<Search> {
    files.into_iter().map(Search::of).collect()
}

/// Read the ledger from end to end, and offer its committed rows to `searches`.
async fn scan_ledger(
    store: &dyn StateStore,
    searches: &mut [Search],
    ends: &mut Ends,
) -> Result<(), VtopError> {
    let mut inodes: HashMap<u64, Vec<usize>> = HashMap::new();
    let mut asked: HashMap<u64, Vec<usize>> = HashMap::new();
    for (n, search) in searches.iter_mut().enumerate() {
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
        ends,
    };
    let mut instant: Vec<BatchRecord> = Vec::new();
    store
        .for_each_batch(&mut |row| {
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
    Ok(())
}

/// The ledger is being read for `searches`: which of them want a row, by its
/// inode and by where it ends.
struct Scan<'s> {
    searches: &'s mut [Search],
    inodes: HashMap<u64, Vec<usize>>,
    asked: HashMap<u64, Vec<usize>>,
    ends: &'s mut Ends,
}

impl Scan<'_> {
    /// Offer the committed rows of one instant. First those that a copy can have
    /// been read on from: they say whose names are wanted, also of this instant.
    fn offer(&mut self, instant: &mut Vec<BatchRecord>) {
        // As the pages of a name have them.
        instant.sort_by(|a, b| b.batch_id.cmp(&a.batch_id));
        for row in &*instant {
            let Some(range) = Range::of(row).filter(|range| range.digest.is_some()) else {
                continue;
            };
            self.ends.add(range.end);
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
        let row = Committed {
            path,
            inode,
            n,
            at: n,
            state: BatchState::SourceCommitted,
            range,
            text: text.unwrap_or_default(),
            records: text.map_or(Records::Nothing, |_| Records::Digest),
        };
        commit_row(store, bucket, row).await;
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

    async fn commit_row(store: &dyn StateStore, bucket: &Bucket, row: Committed<'_>) {
        let Committed {
            path,
            inode,
            n,
            at,
            state: last,
            range: (from, to),
            text,
            records,
        } = row;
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
        };
        let at = created_at(at);
        let row = BatchRecord {
            batch_id: id.clone(),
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
        };
        store.save_batch_state(&row).await.unwrap();
        let (object, manifest) = (format!("s3://b/{id}.log"), format!("s3://b/{id}.json"));
        let mut states = vec![
            BatchState::Sealed,
            BatchState::Compressed,
            BatchState::Checksummed,
            BatchState::ObjectUploaded,
            BatchState::ManifestUploaded,
            BatchState::Verified,
        ];
        match last {
            BatchState::Batching => states.clear(),
            BatchState::Verified => {}
            BatchState::Superseded => states.extend([BatchState::Failed, last]),
            _ => states.push(last),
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

    /// Rows that were pruned cannot be asked for: the ones left decide. With
    /// none of the file at all nothing is known of it.
    #[tokio::test]
    async fn the_rows_that_are_left_decide() {
        let (store, bucket) = (ledger().await, Bucket::default());
        commit(&*store, &bucket, "/a", Some(7), 5, (20, 30)).await;
        // A row from before the inode was recorded can be of this file.
        commit(&*store, &bucket, "/a", None, 4, (10, 20)).await;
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
        assert!(why.contains("test: http 503"), "{why}");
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
        };
        let mut searches = [Search::of(Asked::new(question))];
        scan_ledger(&*store, &mut searches, &mut Ends::new())
            .await
            .unwrap();
        let [search] = searches;
        let endings: Vec<&str> = search.endings.iter().map(|row| &*row.at.1).collect();
        assert_eq!(endings, ["log-00020"]);
        // Reading by name begins with that row's own instant, and none is older.
        let at = &search.endings[0].at.0;
        let names = search.names.iter();
        let names: Vec<_> = names.map(|n| (&*n.path, &n.newest, &n.oldest)).collect();
        assert_eq!(names, [("/log", at, &Some(at.clone()))]);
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
            .with_max_level(tracing::Level::INFO)
            .with_writer(move || writer.clone())
            .finish();
        let _logs = tracing::subscriber::set_default(subscriber);

        let (sender, answers) = unbounded_channel();
        let mut check = Check {
            task: tokio::spawn(std::future::pending()),
            answers,
            unanswered: 0,
            untold: 0,
            why: None,
        };
        let answered = |path, answer, why: Option<&str>, not_asked| Answered {
            question: file(path, 30),
            answer,
            began: Instant::now(),
            why: why.map(str::to_owned),
            not_asked,
        };
        let there = answered("/a", ArchiveAnswer::There, None, Some((0, 10)));
        let unknown = answered("/b", ArchiveAnswer::Unknown, Some("http 503"), None);
        for answer in [there, unknown] {
            assert!(sender.send(answer).is_ok());
        }
        let mut files = FileSource::new(Vec::new(), TelemetryFormat::Raw, true);
        let until = Instant::now() + Duration::from_millis(50);
        assert!(!check.hand_over(&mut files, until).await, "it goes on");
        let said = String::from_utf8(lines.0.lock().unwrap().clone()).unwrap();
        assert!(
            said.contains("not asked for a part of /a, the first of it bytes 0 to 10"),
            "{said}"
        );
        assert_eq!((check.untold, check.why.as_deref()), (1, Some("http 503")));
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
                commit_of(&*store, &bucket, at, Some(inode), n, *range, bytes).await;
                objects.push(format!("s3://b/{}-{n:05}.log", at.trim_start_matches('/')));
            }
            let (inode, bytes) = (Some(own), Some(&text[..]));
            commit_of(&*store, &bucket, &path, inode, 90, (200, 300), bytes).await;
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
        commit(&*store, &bucket, "/none/log", Some(7), 1, (0, 200)).await;
        commit(&*store, &bucket, "/none/log.1", Some(7), 2, (200, 300)).await;
        let (found, _) = said(&store, &Arc::new(bucket), file("/none/log.1", 300)).await;
        assert_eq!(found.answer, ArchiveAnswer::Unknown);
        assert!(found.why.unwrap().contains("the file could not be read"));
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
