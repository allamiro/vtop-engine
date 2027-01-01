//! Syslog spool source adapter.
//!
//! Treats rsyslog / syslog-ng spool files as append-only files, tracking a
//! `spool_id`, path, and byte range. External collectors (rsyslog, syslog-ng)
//! own delivery; the VTOP engine owns batching, checksum, manifest, upload,
//! verification, replay state, and the commit rule.

use crate::base::{
    AdapterReadReport, DiscoveredSource, ReadResult, ReplayRange, SourceAdapter, SourceReadOutcome,
};
use crate::continuity::{self, Discontinuity, Observed, Page, Tail};
use crate::file_source::{
    line_buffer, recorded_ctime, CutOutcome, LostWhileLeft, PassBudget, PassLimit, RefusedCut,
    Turn, Waiting, MAX_LOST_NAMED,
};
use crate::listing::{each_match, hidden, unseen_error, Match, Unseen};
use crate::lost_range::{Evidence, Kind, Reached};
use crate::open_lines::OpenLines;
use crate::patterns::{self, Patterns};
use async_trait::async_trait;
use chrono::{DateTime, SecondsFormat, Utc};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncSeekExt, BufReader};
use vtop_core::errors::VtopError;
use vtop_core::types::{ContentFingerprint, ProgressMarker, SourceType, TelemetryFormat};

#[derive(Debug, Clone, Default)]
struct SpoolCursor {
    read_byte: u64,
    committed_byte: u64,
    /// See `FileCursor::confirmed_for` (#624).
    confirmed_for: Option<continuity::ConfirmedFile>,
    /// What the spool looked like when this cursor last caught up with it.
    ///
    /// Kept so a cycle can decide NOT to open the file at all (#101). `None`
    /// until a read has actually observed the file, so an unseen spool is
    /// always read rather than skipped on an assumption.
    seen: Option<SpoolSeen>,
    /// Which generation of the spool each handed-out range was read in.
    generations: continuity::Generations,
    /// `(inode, read_byte)` recorded when a replay validated and rewound this
    /// cursor; valid only while `read_byte` is still where the rewind put it, and
    /// the path has no new spool.
    rewound_for: Option<(u64, u64)>,
    /// How many reads in a row found a spool that differs from the one before
    /// in the time it was made alone ([`MAX_OTHER_BIRTHS`]).
    other_births: u8,
    /// The last line read of this spool, or its last page: where it ends, and
    /// its hash. In memory only, and `None` until a read returned a line.
    last_line: Option<(u64, Page)>,
    /// How long a spool was at least, as the rows of a start say
    /// ([`SyslogSpoolSource::was_as_long_as`]): its inode number, the time it was made, and
    /// the length. None once a read saw how long it is.
    was_long: Vec<(Option<u64>, Option<DateTime<Utc>>, u64)>,
    /// This process has read a spool at the path. If a read finds it replaced or shorter
    /// then, the ranges to be read again are of what it held before. At the first read
    /// after a start they are not: a start hands back only those that the spool can hold.
    was_read: bool,
}

/// After that many reads in a row that found the spool made at another time, and
/// nothing else of it changed, not the line read last either, its times are no
/// longer looked at. A filesystem
/// that makes them up, from the times of the last access and change, would have
/// the spool read from its start whenever a line is added.
const MAX_OTHER_BIRTHS: u8 = 3;

impl SpoolCursor {
    fn trusts_births(&self) -> bool {
        self.other_births < MAX_OTHER_BIRTHS
    }

    /// How long the spool that this cursor is of was at least, by the rows of a start.
    fn longest(&self) -> u64 {
        let Some(seen) = self.seen.as_ref() else {
            return 0;
        };
        let of_it = self.was_long.iter().filter(|(inode, born, _)| {
            *inode == seen.inode && !continuity::is_other_birth(*born, seen.born)
        });
        of_it.map(|(.., len)| *len).max().unwrap_or(0)
    }

    /// What the next read is judged against.
    fn observed(&self) -> Option<Observed> {
        let mut observed = self.seen.as_ref().map(SpoolSeen::observed)?;
        if !self.trusts_births() {
            observed.born = None;
        }
        observed.size = observed.size.max(self.longest());
        let last_line = self.last_line.as_ref();
        observed.tail = last_line.map(|(end, page)| Tail {
            end: *end,
            fingerprint: page.fingerprint(),
        });
        Some(observed)
    }

    /// A read of this spool that ended at `end` returned `records`.
    fn keep_last_line(&mut self, records: &[Vec<u8>], end: u64) {
        let Some(line) = records.last() else {
            return;
        };
        let from = line.len().saturating_sub(ContentFingerprint::MAX_LEN - 1);
        let bytes = [&line[from..], b"\n"].concat();
        let page = ContentFingerprint::of(&bytes).as_ref().and_then(Page::of);
        self.last_line = page.map(|page| (end, page));
    }

    /// A read found `why` where `seen` is now. Before that becomes what the
    /// cursor has seen.
    fn count_births(&mut self, path: &str, why: Option<Discontinuity>, seen: &SpoolSeen) {
        match why {
            Some(Discontinuity::MadeAgain {
                has_other_bytes: false,
                ..
            }) => {
                self.other_births += 1;
                if !self.trusts_births() {
                    tracing::warn!(
                        path,
                        "{MAX_OTHER_BIRTHS} reads in a row found {path} made at another time, with \
                         the same inode number, the same first bytes and, where the engine knew \
                         it, the same last line. The filesystem probably \
                         does not keep the time a file was made, so it is not looked at any more \
                         for this spool until the next start. If the spool is replaced by a new \
                         one that has all this too and is no shorter, the first lines of that one \
                         are not archived: rotate the spool to another name"
                    );
                }
            }
            Some(_) => self.other_births = 0,
            None => {
                let was = self.seen.as_ref().and_then(|seen| seen.born);
                if self.trusts_births() && was.is_some() && was == seen.born {
                    self.other_births = 0;
                }
            }
        }
    }
}

/// Identity of a spool file as a read last observed it: enough to prove,
/// without opening it, that nothing has happened to it since.
#[derive(Debug, Clone, PartialEq)]
struct SpoolSeen {
    inode: Option<u64>,
    file_size: u64,
    mtime: String,
    /// The fingerprint of the spool's first bytes (#578); `None` from a stat,
    /// for an empty spool, and for a seed from a row that recorded none.
    content: Option<ContentFingerprint>,
    /// When it was made; `None` where the filesystem does not say, and for a
    /// seed from a row that recorded none.
    born: Option<DateTime<Utc>>,
}

impl SpoolSeen {
    fn observed(&self) -> Observed {
        Observed {
            inode: self.inode,
            size: self.file_size,
            content: self.content.clone(),
            // The spool records no tail fingerprint (#620 covers the file
            // source); its cursor is judged by inode, length, first page and
            // the time it was made. For a last line, see `SpoolCursor`.
            tail: None,
            ctime: None,
            born: self.born,
        }
    }
}

/// What is at the path of a range that was read from a spool
/// ([`SyslogSpoolSource::now_at`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SpoolNow {
    /// The spool can be the one that the range was read from.
    Same,
    /// It is another one, or was cut or written over.
    Other,
    /// It cannot be opened or read, so it can be any of the two.
    Closed,
    /// Nothing is there.
    Gone,
}

/// What was at a path when it was looked at.
#[derive(Debug)]
enum SpoolLook {
    Found {
        inode: Option<u64>,
        len: u64,
        head: Vec<u8>,
        born: Option<DateTime<Utc>>,
    },
    Closed,
    Gone,
}

impl SpoolLook {
    fn at(path: &str) -> Self {
        let path = Path::new(path);
        if let Some((metadata, head, born)) = continuity::probe_with_birth(path) {
            return Self::Found {
                inode: inode_of(&metadata),
                len: metadata.len(),
                head,
                born,
            };
        }
        let found = std::fs::metadata(path);
        match found.is_err_and(|e| e.kind() == std::io::ErrorKind::NotFound) {
            true => Self::Gone,
            false => Self::Closed,
        }
    }

    /// Whether a file of this `inode` number, made at `made`, is the one that was found.
    /// `None` if that is not known: one of the times or numbers is not, or no file was
    /// found or it could not be opened. Nor is it if only the numbers differ. A filesystem
    /// can make up one time for all its files, or give a file another number when it is
    /// mounted again.
    fn is_file(&self, inode: Option<u64>, made: Option<DateTime<Utc>>) -> Option<bool> {
        let Self::Found {
            inode: found, born, ..
        } = self
        else {
            return None;
        };
        let is_same_number = inode? == (*found)?;
        match made.zip(*born).map(|(made, born)| made == born) {
            Some(true) => is_same_number.then_some(true),
            Some(false) => Some(false),
            None => (!is_same_number).then_some(false),
        }
    }

    fn now_of(&self, marker: &ProgressMarker) -> SpoolNow {
        let ProgressMarker::SyslogSpool {
            inode: marker_inode,
            end_byte,
            content_fingerprint,
            ..
        } = marker
        else {
            return SpoolNow::Other;
        };
        let (inode, len, head, now_born) = match self {
            Self::Found {
                inode,
                len,
                head,
                born,
            } => (*inode, *len, head, *born),
            Self::Closed => return SpoolNow::Closed,
            Self::Gone => return SpoolNow::Gone,
        };
        let born = marker.born().and_then(recorded_ctime);
        let is_other = continuity::is_other_birth(born, now_born);
        let page = content_fingerprint.as_ref();
        let is_current =
            continuity::commit_is_current(*marker_inode, page, inode, len, head, *end_byte);
        match !is_other && is_current {
            true => SpoolNow::Same,
            false => SpoolNow::Other,
        }
    }
}

/// The spools at the paths of ranges, each looked at once.
#[derive(Debug, Default)]
pub struct SpoolLooks(HashMap<String, SpoolLook>);

impl SpoolLooks {
    /// What is at the path of `marker`, by the one look at it.
    pub fn now_at(&mut self, marker: &ProgressMarker) -> SpoolNow {
        let ProgressMarker::SyslogSpool { path, .. } = marker else {
            return SpoolNow::Other;
        };
        self.look_at(path).now_of(marker)
    }

    /// Whether the file at `path` is the one of this `inode` number that was made at
    /// `born`, whatever it holds now. `None` if that is not known.
    pub fn is_file(&mut self, path: &str, inode: Option<u64>, born: Option<&str>) -> Option<bool> {
        let born = born.and_then(recorded_ctime);
        self.look_at(path).is_file(inode, born)
    }

    /// Whether a spool of at least `len` bytes was found at `path`.
    pub fn has(&mut self, path: &str, len: u64) -> bool {
        matches!(self.look_at(path), SpoolLook::Found { len: found, .. } if *found >= len)
    }

    fn look_at(&mut self, path: &str) -> &SpoolLook {
        if !self.0.contains_key(path) {
            self.0.insert(path.to_owned(), SpoolLook::at(path));
        }
        &self.0[path]
    }
}

pub struct SyslogSpoolSource {
    paths: Vec<String>,
    /// What the last discovery could not look up, and why. A sync Mutex
    /// because `discover_sources` takes `&self`.
    unseen: std::sync::Mutex<Unseen>,
    /// Which patterns matched no file. A Mutex for the same reason.
    patterns: std::sync::Mutex<Patterns>,
    /// Which spools end in a line without a newline.
    open_lines: std::sync::Mutex<OpenLines>,
    cursors: HashMap<String, SpoolCursor>,
    /// Per spool, the recorded ends its re-reads stop at (#626), as the file
    /// source keeps them: end -> (start, inode).
    cuts: HashMap<String, std::collections::BTreeMap<u64, (u64, Option<u64>)>>,
    /// Windows a read could not rebuild as cut, for the engine to count.
    refused_cuts: Vec<RefusedCut>,
    /// See [`Self::take_replaced`].
    replaced: HashSet<String>,
    /// See [`Self::take_unfinished`].
    unfinished: HashSet<String>,
    /// See [`Self::take_at_end`].
    at_end: HashSet<String>,
    /// What the next read pass may take in, and the spools whose buffers the
    /// engine has counted already ([`Self::limit_next_pass`]).
    pass_limit: Option<PassLimit>,
    pass_continuing: HashSet<String>,
    /// Where the next pass goes on in each of its two queues, and which has
    /// the first turn ([`Self::in_turn`]).
    resume_begun: Option<String>,
    resume_fresh: Option<String>,
    fresh_first: bool,
    /// See [`Self::take_admitted`] and [`Self::deferred_last_pass`].
    pass_admitted: HashSet<String>,
    pass_deferred: Vec<usize>,
    /// The spool found at each path the last pass left for a later one.
    waiting: HashMap<String, Waiting>,
    lost_while_left: LostWhileLeft,
    /// See [`Self::read_in_part`].
    read_in_part: HashSet<String>,
}

/// The spools the patterns match, the paths that could not be looked up with
/// the reason, and what each pattern matched ([`SyslogSpoolSource::matched`]).
type MatchedSpools = (
    Vec<PathBuf>,
    BTreeMap<PathBuf, String>,
    Vec<patterns::Matched>,
);

/// Why a range is not read again up to its end ([`RefusedCut::reason`]).
const REPLACED: &str = "the spool under the range was replaced";

/// How many cuts one spool keeps; the lowest is dropped beyond it.
const MAX_CUTS_PER_SPOOL: usize = 1024;

impl SyslogSpoolSource {
    pub fn new(paths: Vec<String>) -> Self {
        Self {
            paths,
            unseen: Default::default(),
            patterns: Default::default(),
            open_lines: Default::default(),
            cursors: HashMap::new(),
            cuts: HashMap::new(),
            refused_cuts: Vec::new(),
            replaced: Default::default(),
            unfinished: Default::default(),
            at_end: Default::default(),
            pass_limit: None,
            pass_continuing: Default::default(),
            resume_begun: None,
            resume_fresh: None,
            fresh_first: false,
            pass_admitted: Default::default(),
            pass_deferred: Vec::new(),
            waiting: HashMap::new(),
            lost_while_left: LostWhileLeft::default(),
            read_in_part: Default::default(),
        }
    }

    /// Bound the next [`SourceAdapter::read_all_batch_candidates`], as
    /// [`crate::FileSource::limit_next_pass`] does and by the same rules: a
    /// pass used to read up to `max_bytes` from every spool with new data and
    /// hold it all until it ended (#736). `None`, and any pass no limit was
    /// set for, reads every spool.
    pub fn limit_next_pass(&mut self, limit: Option<PassLimit>, continuing: HashSet<String>) {
        self.pass_limit = limit;
        self.pass_continuing = continuing;
    }

    /// The spools with new data that the last read pass left for a later one,
    /// by their place in the list of sources it was given, in order.
    pub fn deferred_last_pass(&self) -> &[usize] {
        &self.pass_deferred
    }

    /// The spools whose reads the last bounded pass took in
    /// ([`crate::FileSource::take_admitted`]).
    pub fn take_admitted(&mut self) -> HashSet<String> {
        std::mem::take(&mut self.pass_admitted)
    }

    /// The spools whose last read stopped before a line without a newline
    /// ([`crate::FileSource::open_lines`]).
    pub fn open_lines(&self) -> Vec<String> {
        let lines = self.open_lines.lock();
        lines.map_or_else(|_| Vec::new(), |lines| lines.all())
    }

    /// How many spools held more than the last read of them took in.
    pub fn read_in_part(&self) -> usize {
        // One that is gone since is not taken out of the set by a read.
        let there = |path: &&String| Path::new(path.as_str()).exists();
        self.read_in_part.iter().filter(there).count()
    }

    /// What became, since the last call, of spools that a pass had left for a
    /// later one and that were no longer at their path in their turn.
    pub fn take_lost_while_left(&mut self) -> LostWhileLeft {
        std::mem::take(&mut self.lost_while_left)
    }

    /// Say which of the spools an earlier pass left unread were replaced, cut
    /// short or gone when their turn came. A read of the path succeeds then,
    /// on what is there now, and nothing else tells that the spool found
    /// first was not read. A spool renamed to a name that a pattern matches is
    /// no loss, and one cut short always is one.
    ///
    /// `now` is what each path of this pass held; `None` for one that could
    /// not be read, whose error names it.
    fn note_lost_while_left(&mut self, now: &HashMap<&str, Option<Waiting>>) {
        const REPLACED: &str = "another file is at its path";
        const CUT: &str = "it was cut short";
        const GONE: &str = "it is gone from its path";
        let unseen: &Unseen = match self.unseen.get_mut() {
            Ok(unseen) => unseen,
            Err(poisoned) => poisoned.into_inner(),
        };
        let mut lost: Vec<(String, Waiting, &str)> = Vec::new();
        for (path, was) in std::mem::take(&mut self.waiting) {
            let why = match now.get(path.as_str()) {
                None => GONE,
                // It could not be looked up, so it waits on as below.
                Some(None) if unseen.contains_key(&path) => GONE,
                Some(Some(now)) if now.file() != was.file() => REPLACED,
                Some(Some(now)) if now.size < was.size => CUT,
                Some(_) => continue,
            };
            lost.push((path, was, why));
        }
        // One below a directory this pass could not list is not known to be
        // gone: it waits on, and is judged once its directory is open.
        lost.retain(|(path, was, why)| {
            let waits = *why == GONE && hidden(path, unseen);
            if waits {
                self.waiting.insert(path.clone(), *was);
            }
            !waits
        });
        // Where the spools that left their path are now: among this pass's
        // own, or, only when it did not have them, in a new listing.
        let is_there = |files: &HashMap<(u64, u64), u64>, was: &Waiting, why: &str| {
            why != CUT && files.get(&was.file()).is_some_and(|size| *size >= was.size)
        };
        if lost.iter().any(|(_, _, why)| *why != CUT) {
            let here = now.values().flatten().map(|now| (now.file(), now.size));
            let here = here.collect();
            lost.retain(|(_, was, why)| !is_there(&here, was, why));
        }
        if lost.iter().any(|(_, _, why)| *why != CUT) {
            let (listed, ..) = self.matched().unwrap_or_default();
            let there = listed
                .iter()
                .filter_map(|path| std::fs::metadata(path).ok())
                .map(|md| (Waiting::of(&md).file(), md.len()))
                .collect();
            let before = lost.len();
            lost.retain(|(_, was, why)| !is_there(&there, was, why));
            self.lost_while_left.moved += before - lost.len();
        }
        lost.sort_by(|(a, ..), (b, ..)| a.cmp(b));
        let unnamed = lost.len().saturating_sub(MAX_LOST_NAMED);
        self.lost_while_left.lost += lost.len();
        self.lost_while_left.unnamed += unnamed;
        for (n, (path, was, why)) in lost.iter().enumerate() {
            let (inode, size) = (was.inode, was.size);
            if n >= MAX_LOST_NAMED {
                tracing::debug!(path, inode, size, "a spool changed before its turn: {why}");
            } else if *why == CUT {
                tracing::warn!(
                    path,
                    inode,
                    size,
                    "a spool changed before its turn to be read: {why}; skipping this cycle what \
                     was cut. It is archived only from a copy that a source pattern matches"
                );
            } else {
                tracing::warn!(
                    path,
                    inode,
                    size,
                    "a spool changed before its turn to be read: {why}; skipping this cycle what \
                     it held. It was not found under a name a source pattern matches: look for \
                     its inode under a new name (`find DIR -inum {inode}`), and have a pattern \
                     match the names spools are rotated to"
                );
            }
        }
        if unnamed > 0 {
            tracing::warn!(
                spools = unnamed,
                "more spools changed before their turn to be read; skipping this cycle what they \
                 held. Each is named at DEBUG only"
            );
        }
    }

    /// The order a bounded pass gives its spools their turns in.
    ///
    /// Two queues: the spools read in part, and the ones not read yet. The
    /// first in line of each goes first, then the rest of the spools read in
    /// part, then the rest of the others. Unlike the file source, this one
    /// keeps no hold on a spool that is renamed away: what is unread of it is
    /// lost when no pattern matches the new name, and one that a pattern does
    /// match is read again from byte 0. So a spool once begun is not left
    /// waiting behind a backlog, nor is the active one after its first read;
    /// and as the other queue keeps its place at the head, a spool that never
    /// stops growing does not hold the backlog up.
    ///
    /// Each queue goes on where the last pass stopped in it, or, when that
    /// spool is gone, at the first whose name sorts after it. When the last
    /// pass had room for only one of the two heads, the other is first now.
    fn in_turn(&mut self, jobs: Vec<SpoolJob>) -> Vec<SpoolJob> {
        let queue = |mut jobs: Vec<SpoolJob>, resume: Option<String>| {
            let at = resume.as_ref().and_then(|resume| {
                jobs.iter()
                    .position(|job| job.path == *resume)
                    .or_else(|| jobs.iter().position(|job| job.path > *resume))
            });
            jobs.rotate_left(at.unwrap_or(0));
            // A spool with nothing to return needs no turn, but one that was
            // left had something, whatever its stat says: its read found it
            // rewritten in place.
            let head = jobs
                .iter()
                .position(|job| job.want.is_some() || Some(&job.path) == resume.as_ref());
            (head.map(|at| jobs.remove(at)), jobs)
        };
        let (begun, fresh) = jobs.into_iter().partition(SpoolJob::begun);
        let (begun_head, begun) = queue(begun, self.resume_begun.take());
        let (fresh_head, fresh) = queue(fresh, self.resume_fresh.take());
        let heads = if std::mem::take(&mut self.fresh_first) {
            [fresh_head, begun_head]
        } else {
            [begun_head, fresh_head]
        };
        heads
            .into_iter()
            .flatten()
            .chain(begun)
            .chain(fresh)
            .collect()
    }

    /// Keep what a pass left for a later one, from its reads in the order of
    /// their turns.
    fn note_left(&mut self, results: &[SpoolRead]) {
        let left = || {
            results
                .iter()
                .filter(|read| matches!(read.outcome, JobOutcome::Deferred))
        };
        let first = |begun: bool| {
            left()
                .find(|read| read.begun == begun)
                .map(|read| read.path.clone())
        };
        self.resume_begun = first(true);
        self.resume_fresh = first(false);
        self.fresh_first = self.resume_fresh.is_some()
            && !results.iter().any(|read| !read.begun && read.returned());
        self.pass_deferred = left().map(|read| read.index).collect();
        self.pass_deferred.sort_unstable();
        // Beside those `note_lost_while_left` keeps waiting.
        self.waiting
            .extend(left().filter_map(|read| Some((read.path.clone(), read.found?))));
        self.pass_admitted = results
            .iter()
            .filter(|read| matches!(read.outcome, JobOutcome::Read(_, true)))
            .map(|read| read.path.clone())
            .collect();
    }

    /// The spool files the patterns match, and the paths that could not be
    /// looked up ([`Match::Unseen`]) with the reason. Two patterns can name
    /// files in one closed directory: such a path is there once. With them,
    /// what each pattern matched.
    fn matched(&self) -> Result<MatchedSpools, VtopError> {
        let mut by_pattern = Vec::with_capacity(self.paths.len());
        let mut files = Vec::new();
        let mut unseen = BTreeMap::new();
        for pattern in &self.paths {
            let mut of_this = patterns::Matched::default();
            each_match(pattern, |found| match found {
                Match::File(path, _) => {
                    of_this.files += 1;
                    files.push(path);
                }
                Match::Unseen(path, why) => {
                    of_this.unseen += 1;
                    unseen.insert(path, why);
                }
            })?;
            by_pattern.push(of_this);
        }
        if !unseen.is_empty() {
            // Closed between two patterns that name it: listed as the file.
            let files: HashSet<&PathBuf> = files.iter().collect();
            unseen.retain(|path, _| !files.contains(path));
        }
        Ok((files, unseen, by_pattern))
    }

    /// Read one spool of a pass. `turn` is its place in a bounded pass
    /// ([`PassBudget`]), and `None` in one without a bound. The rules are
    /// those of `FileSource::run_job`: a read that can return records waits
    /// for its turn and is left for a later pass when the bound is used up.
    async fn run_job(
        job: SpoolJob,
        max_records: usize,
        max_bytes: usize,
        turn: Option<Turn<'_>>,
    ) -> JobOutcome {
        if let Some(why) = &job.unseen {
            let error = unseen_error(&job.path, why);
            let failed = SpoolReadError {
                error,
                restart: None,
            };
            return JobOutcome::Read(Err(failed), false);
        }
        let want = job.want.map(|want| want.min(max_bytes));
        let read = Self::read_slice(
            job.path,
            job.start,
            max_records,
            max_bytes,
            job.last_seen,
            job.cut,
        );
        let Some(turn) = turn else {
            return JobOutcome::Read(read.await, false);
        };
        let (budget, file) = (turn.budget, turn.file);
        let returned = |read: &Result<SpoolSlice, SpoolReadError>| {
            read.as_ref()
                .ok()
                .filter(|slice| !slice.records.is_empty())
                .map(|slice| record_bytes(&slice.records))
        };
        let Some(want) = want else {
            // Expected to return nothing, so it takes no room before it is
            // read. If it returns records all the same, it takes the room at
            // its turn or is dropped unapplied, for a later pass to read
            // again.
            let read = read.await;
            let got = returned(&read);
            return match got {
                Some(got) if !turn.keep(got).await => JobOutcome::Deferred,
                _ => JobOutcome::Read(read, file && got.is_some()),
            };
        };
        if !turn.take(want).await {
            return JobOutcome::Deferred;
        }
        let read = read.await;
        let got = returned(&read);
        budget.settle(want, file, got);
        JobOutcome::Read(read, file && got.is_some())
    }

    /// The spools read since the last call, but not on as far as one read may
    /// go: the read on past a cut failed, or had no room left in the pass
    /// (#736). A read of the spool with a whole budget tells whether it can
    /// be read.
    pub fn take_unfinished(&mut self) -> HashSet<String> {
        std::mem::take(&mut self.unfinished)
    }

    /// The spools whose last read since the previous call went to the end of
    /// the spool ([`crate::FileSource::take_at_end`]).
    pub fn take_at_end(&mut self) -> std::collections::HashSet<String> {
        std::mem::take(&mut self.at_end)
    }

    /// The windows a read could not rebuild as cut since the last call (#626).
    pub fn take_refused_cuts(&mut self) -> Vec<RefusedCut> {
        std::mem::take(&mut self.refused_cuts)
    }

    /// The recorded end the next read of `path` from `start` stops at; cuts
    /// at or below `start` are forgotten.
    fn next_cut(&mut self, path: &str, start: u64) -> Option<(u64, Option<u64>)> {
        let cuts = self.cuts.get_mut(path)?;
        while cuts.first_key_value().is_some_and(|(end, _)| *end <= start) {
            cuts.pop_first();
        }
        let next = cuts
            .first_key_value()
            .map(|(end, (_, inode))| (*end, *inode));
        if cuts.is_empty() {
            self.cuts.remove(path);
        }
        next
    }

    /// Fold a read's cut into the adapter; `true` when the read stopped at
    /// it, so the next window can be read on in the same pass.
    fn settle_cut(&mut self, path: &str, cut: CutOutcome) -> bool {
        let (end, refused) = match cut {
            CutOutcome::None => return false,
            CutOutcome::Reached(end) => (end, None),
            CutOutcome::Refused(end, reason) => (end, Some(reason)),
        };
        let Some(cuts) = self.cuts.get_mut(path) else {
            return false;
        };
        let taken = cuts.remove(&end);
        if cuts.is_empty() {
            self.cuts.remove(path);
        }
        match (taken, refused) {
            (Some(_), None) => true,
            (Some((start, _)), Some(reason)) => {
                // This read is not in the cursor yet.
                let was_read = self.cursors.get(path).is_some_and(|c| c.was_read);
                self.refused_cuts.push(RefusedCut {
                    path: path.to_string(),
                    partition: None,
                    start,
                    end,
                    reason,
                    // It is not looked for under another name.
                    gone: reason == REPLACED && was_read,
                });
                false
            }
            (None, _) => false,
        }
    }

    /// A read found the spool `size` bytes long. What a spool holds is only added to, so
    /// a window that ends above that is of what it held before it was written over, and
    /// no read rebuilds it. Lines held for its end would wait until the spool is as long.
    fn refuse_cuts_above(&mut self, path: &str, size: u64) {
        let Some(cuts) = self.cuts.get_mut(path) else {
            return;
        };
        let above = cuts.split_off(&size.saturating_add(1));
        if cuts.is_empty() {
            self.cuts.remove(path);
        }
        for (end, (start, _)) in above {
            self.refused_cuts.push(RefusedCut {
                path: path.to_string(),
                partition: None,
                start,
                end,
                reason: "the spool is shorter than the recorded end of the range",
                gone: true,
            });
        }
    }

    /// Read on from a cut a read stopped at, in the same pass, within what is
    /// left of the budgets (#626; as `FileSource::read_on_after_cuts`) and of
    /// `room`, the bytes a bounded pass has left (#736).
    async fn read_on_after_cuts(
        &mut self,
        path: &str,
        reads: &mut Vec<ReadResult>,
        max_records: usize,
        max_bytes: usize,
        room: &mut usize,
    ) {
        for _ in 0..16 {
            let records: usize = reads.iter().map(|r| r.records.len()).sum();
            let bytes: usize = reads.iter().map(|r| record_bytes(&r.records)).sum();
            if records >= max_records || bytes >= max_bytes {
                return;
            }
            let budget = (max_bytes - bytes).min(*room);
            if budget == 0 {
                self.unfinished.insert(path.to_string());
                return;
            }
            let short_of_room = budget < max_bytes - bytes;
            let cursor = self.cursors.entry(path.to_string()).or_default();
            let start = cursor.read_byte;
            let last_seen = cursor.observed();
            let cut = self.next_cut(path, start);
            match Self::read_slice(
                path.to_string(),
                start,
                max_records - records,
                budget,
                last_seen,
                cut,
            )
            .await
            {
                Ok(slice) => {
                    let reached = self.settle_cut(path, slice.cut);
                    let read = self.apply_slice(path, slice);
                    *room = room.saturating_sub(record_bytes(&read.records));
                    if !read.is_empty() {
                        reads.push(read);
                    }
                    if !reached {
                        if short_of_room {
                            self.unfinished.insert(path.to_string());
                        }
                        return;
                    }
                }
                Err(failed) => {
                    let error = self.apply_failed_read(path, failed);
                    tracing::debug!(path, error = %error, "read after a cut failed; retried next pass");
                    self.unfinished.insert(path.to_string());
                    return;
                }
            }
        }
    }

    pub fn seed_committed(&mut self, path: &str, committed_byte: u64) {
        let c = self.cursors.entry(path.to_string()).or_default();
        c.committed_byte = committed_byte;
        c.confirmed_for = None;
        c.read_byte = committed_byte;
    }

    /// Seed a committed offset AND the inode of the spool it was taken from,
    /// so the first read can tell a rotated spool from the one the offset
    /// belongs to and restart it at byte 0 (#558) - with the length and the
    /// content fingerprint that batch saw (#578), so a spool truncated, or
    /// replaced at the same inode, while the engine was down is caught even
    /// when it is longer than the offset (`FileSource::seed_committed_from`).
    /// All `None` (a row from before the fields) behaves as
    /// [`Self::seed_committed`].
    pub fn seed_committed_from(
        &mut self,
        path: &str,
        committed_byte: u64,
        inode: Option<u64>,
        observed_size: Option<u64>,
        content: Option<ContentFingerprint>,
    ) {
        self.seed_committed(path, committed_byte);
        if inode.is_some() || observed_size.is_some() || content.is_some() {
            // An empty mtime can never satisfy `can_skip`.
            self.cursors.get_mut(path).expect("seeded above").seen = Some(SpoolSeen {
                inode,
                file_size: observed_size.unwrap_or(0),
                mtime: String::new(),
                content,
                born: None,
            });
        }
    }

    /// The next commit moves the cursor of the spool at `path`, also to below what
    /// this process has committed of it. For a start, which commits the oldest
    /// range first: a later one can be of what the spool holds since it was written
    /// over with the same first page, and no marker tells the two apart. Nothing
    /// was read yet, so all it can cost is a range that is archived twice.
    pub fn forget_confirmed(&mut self, path: &str) {
        if let Some(cursor) = self.cursors.get_mut(path) {
            cursor.confirmed_for = None;
        }
    }

    /// What is at the path of `marker` now, by all that a commit of it looks at: only
    /// a commit to the [`SpoolNow::Same`] spool moves the position.
    pub fn now_at(marker: &ProgressMarker) -> SpoolNow {
        SpoolLooks::default().now_at(marker)
    }

    /// Up to where the spool that `marker` is of is committed: 0 if the position of
    /// its path is that of another one, by the inode number or the time it was made.
    pub fn committed_byte(&self, marker: &ProgressMarker) -> u64 {
        let ProgressMarker::SyslogSpool { path, inode, .. } = marker else {
            return 0;
        };
        let Some(cursor) = self.cursors.get(path) else {
            return 0;
        };
        let seen = cursor.seen.as_ref();
        let of = (seen.and_then(|seen| seen.inode), *inode);
        let born = marker.born().and_then(recorded_ctime);
        let is_other = matches!(of, (Some(one), Some(other)) if one != other)
            || cursor.trusts_births()
                && continuity::is_other_birth(seen.and_then(|seen| seen.born), born);
        match is_other {
            true => 0,
            false => cursor.committed_byte,
        }
    }

    /// Read the spool at `path` from `to` on, below the position that was seeded: it
    /// was written over after that position was committed, and the first batch of what
    /// it holds now begins at `to` and is not committed. Its first page, its inode
    /// number and its length need not show that.
    pub fn go_back(&mut self, path: &str, to: u64) {
        if let Some(cursor) = self.cursors.get_mut(path) {
            cursor.committed_byte = to;
            cursor.read_byte = to;
        }
    }

    /// When the spool of [`Self::seed_committed_from`] was made, if its row says
    /// so: a new spool with the inode number, the first page and the length of
    /// the old one is then not taken for that one. Before v0.13.0 no row did.
    pub fn seed_birth(&mut self, path: &str, born: Option<DateTime<Utc>>) {
        let seen = self.cursors.get_mut(path).and_then(|c| c.seen.as_mut());
        if let Some(seen) = seen {
            seen.born = born;
        }
    }

    /// A batch of a spool that ended at `end` was read after the last commit, or can have
    /// been. The spool was as long then as `end` says. If it is shorter at the first read,
    /// it was written over, also if it is longer than that commit says.
    pub fn was_as_long_as(&mut self, end: &ProgressMarker) {
        let ProgressMarker::SyslogSpool {
            path,
            inode: inode @ Some(_),
            end_byte,
            file_size,
            ..
        } = end
        else {
            return;
        };
        let len = file_size.unwrap_or(0).max(*end_byte);
        let cursor = self.cursors.entry(path.clone()).or_default();
        let born = end.born().and_then(recorded_ctime);
        cursor.was_long.push((*inode, born, len));
    }

    /// As [`crate::FileSource::take_replaced`].
    pub fn take_replaced(&mut self) -> std::collections::HashSet<String> {
        std::mem::take(&mut self.replaced)
    }

    /// A read failed after finding the spool replaced or truncated: restart the
    /// cursor on the new content as a successful read would
    /// (`FileSource::apply_failed_read`).
    fn apply_failed_read(&mut self, path: &str, failed: SpoolReadError) -> VtopError {
        if let Some(restart) = failed.restart {
            let (why, seen) = *restart;
            let cursor = self.cursors.entry(path.to_string()).or_default();
            tracing::warn!(
                path,
                previous_read_byte = cursor.read_byte,
                "{why}; the read of the new content then failed"
            );
            cursor.committed_byte = 0;
            cursor.confirmed_for = None;
            cursor.rewound_for = None;
            cursor.read_byte = 0;
            cursor.generations.discontinuity();
            cursor.last_line = None;
            cursor.count_births(path, Some(why), &seen);
            cursor.seen = Some(seen);
            cursor.was_long.clear();
            self.replaced.insert(path.to_string());
        }
        failed.error
    }

    /// Fold a completed read into the spool's cursor and build its result. A
    /// discontinuity restarts the cursor on the new content, including the
    /// committed point (see `FileSource::apply_slice`).
    fn apply_slice(&mut self, path: &str, slice: SpoolSlice) -> ReadResult {
        let SpoolSlice {
            records,
            times,
            start,
            end,
            seen,
            discontinuity,
            cut: _,
            at_end,
        } = slice;
        let progress_start = Self::marker(path, &seen, start, start);
        let progress_end = Self::timed_marker(path, &seen, start, end, &times);
        let cursor = self.cursors.entry(path.to_string()).or_default();
        if let Some(why) = discontinuity {
            tracing::warn!(
                path,
                previous_read_byte = cursor.read_byte,
                previous_size = cursor.seen.as_ref().map(|seen| seen.file_size),
                "{why}"
            );
            cursor.committed_byte = 0;
            cursor.confirmed_for = None;
            cursor.rewound_for = None;
            cursor.generations.discontinuity();
            cursor.last_line = None;
            self.replaced.insert(path.to_string());
        }
        cursor.keep_last_line(&records, end);
        // As in `FileSource::apply_slice`.
        if at_end && !records.is_empty() {
            self.at_end.insert(path.to_string());
        } else {
            self.at_end.remove(path);
        }
        if at_end {
            self.read_in_part.remove(path);
        } else {
            self.read_in_part.insert(path.to_string());
        }
        if let Ok(lines) = self.open_lines.get_mut() {
            lines.read(path, at_end, end, seen.file_size);
        }
        cursor.generations.issue(start, end, seen.file_size);
        cursor.read_byte = end;
        // What the read ACTUALLY observed, not what a stat saw before it.
        cursor.count_births(path, discontinuity, &seen);
        let size = seen.file_size;
        cursor.seen = Some(seen);
        cursor.was_long.clear();
        cursor.was_read = true;
        self.refuse_cuts_above(path, size);
        ReadResult {
            progress_start,
            progress_end,
            records,
            first_timestamp: None,
            last_timestamp: None,
            // Spool lines are re-framed with newlines on serialization.
            verbatim: false,
        }
    }

    /// Whether this cycle can skip opening `path` entirely (#101 — the
    /// stat-before-read mechanism #363 built for the file source, ported on
    /// the measured 2.5x: an open-seek-read-fstat per cold spool versus one
    /// stat; on Linux a second one, for the birth time, has come since).
    ///
    /// A spool directory is mostly cold — a few files the collector is
    /// appending to, and history it will never touch again.
    ///
    /// THE CONDITION IS DELIBERATELY NARROW. All of it must hold: the file
    /// must be the same INODE this cursor last saw, at the same SIZE, at the
    /// same MTIME, not known to be made at another time, and the cursor must
    /// already have read through to that size. Anything else — an append, a
    /// truncation, a rotation that reused the name, a partial trailing line
    /// still being written (its cursor sits before the end), a file this
    /// cursor has never observed — falls through to a real read. And EQUALITY on the cursor, not `>=`: a
    /// cursor beyond the file's end is not a caught-up cursor, it is an
    /// inconsistency, and the right response to an inconsistency is to look,
    /// not to skip.
    ///
    /// This cannot trap the way the #99 backoff did: the stat is a reliable
    /// emptiness check at full strength every cycle, and any byte the
    /// collector appends changes both the size and the mtime compared
    /// against. A spool that starts moving again is read on the very next
    /// pass.
    fn can_skip(cursor: &SpoolCursor, current: &SpoolSeen) -> bool {
        let Some(seen) = cursor.seen.as_ref() else {
            return false;
        };
        seen.inode == current.inode
            && seen.file_size == current.file_size
            // An UNKNOWN mtime never matches (#411) — the same rule as
            // `FileSource::can_skip`, with the same narrow claim (review):
            // unknown evidence forfeits the skip fast path; the read it
            // falls through to applies the append-only contract, which no
            // stat — mtime or not — can stretch to detecting an in-place
            // same-size rewrite.
            && !seen.mtime.is_empty()
            && seen.mtime == current.mtime
            && cursor.read_byte == current.file_size
            && !(cursor.trusts_births() && continuity::is_other_birth(seen.born, current.born))
    }

    /// Stat a path without opening it, for the skip decision. A path that
    /// cannot be stat'd is NOT skipped: it is handed to the read, which
    /// reports the error properly instead of having it swallowed here as a
    /// silent skip.
    fn stat_identity(path: &str) -> Option<SpoolSeen> {
        let md = std::fs::metadata(path).ok().filter(|md| md.is_file())?;
        Some(Self::seen_at(Path::new(path), &md))
    }

    /// The spool at `path`, by its metadata `md`, without opening it.
    fn seen_at(path: &Path, md: &std::fs::Metadata) -> SpoolSeen {
        Self::seen_of(md, continuity::born_at(path, md))
    }

    fn seen_of(md: &std::fs::Metadata, born: Option<DateTime<Utc>>) -> SpoolSeen {
        SpoolSeen {
            inode: inode_of(md),
            file_size: md.len(),
            mtime: continuity::modified(md).map_or_else(String::new, |at| at.to_rfc3339()),
            content: None,
            born,
        }
    }

    fn spool_id(path: &str) -> String {
        Path::new(path)
            .file_name()
            .map(|s| s.to_string_lossy().into_owned())
            .unwrap_or_else(|| path.to_string())
    }

    /// A marker naming the spool as `seen` describes it: the inode, and (#578)
    /// the length and first-bytes fingerprint a spool marker had no room for,
    /// without which the coverage audit could not split a spool into the
    /// contents that lived at one inode.
    fn marker(path: &str, seen: &SpoolSeen, start: u64, end: u64) -> ProgressMarker {
        Self::timed_marker(path, seen, start, end, &LineTimes::default())
    }

    /// [`Self::marker`] with the earliest and latest line times of the bytes
    /// it names.
    fn timed_marker(
        path: &str,
        seen: &SpoolSeen,
        start: u64,
        end: u64,
        times: &LineTimes,
    ) -> ProgressMarker {
        ProgressMarker::SyslogSpool {
            spool_id: Self::spool_id(path),
            path: path.to_string(),
            inode: seen.inode,
            start_byte: start,
            end_byte: end,
            received_time_start: times.earliest(),
            received_time_end: times.latest(),
            file_size: Some(seen.file_size),
            content_fingerprint: seen.content.clone(),
            born: seen.born.map(|at| at.to_rfc3339()),
        }
    }

    /// Read one spool file from `start`, honouring the budgets. No `&self`, so
    /// many spool files can be read CONCURRENTLY in one pass (#96 B2). Only
    /// complete (newline-terminated) lines are accepted — a partial line still
    /// being written by rsyslog is left for the next pass.
    ///
    /// `last_seen` is what the cursor last observed of the spool; the open
    /// descriptor is judged against it before any byte is read, and a rotated
    /// or truncated spool restarts at byte 0 (#558).
    async fn read_slice(
        path: String,
        start: u64,
        max_records: usize,
        max_bytes: usize,
        last_seen: Option<Observed>,
        cut: Option<(u64, Option<u64>)>,
    ) -> Result<SpoolSlice, SpoolReadError> {
        let mut file = continuity::open_regular_async(Path::new(&path))
            .await
            .map_err(SpoolReadError::before_judged)?;
        let md = file.metadata().await;
        let md = md.map_err(SpoolReadError::before_judged)?;
        let mut opened = Self::seen_of(&md, continuity::born_beside(&file, &md));
        // The first page, through the same descriptor (#578; see
        // `FileSource::read_slice`).
        let head = continuity::read_head(&mut file)
            .await
            .map_err(SpoolReadError::before_judged)?;
        opened.content = ContentFingerprint::of(&head);
        let mut discontinuity = continuity::check(
            last_seen.as_ref(),
            opened.inode,
            opened.file_size,
            &head,
            start,
        )
        .or_else(|| continuity::made_again(last_seen.as_ref(), opened.born));
        // The last line is to confirm what the times say, or to tell alone where they
        // say nothing: one is not known, or they are not looked at any more.
        let last_line = last_seen.as_ref().and_then(|seen| seen.tail.as_ref());
        let no_times = last_seen.as_ref().and_then(|seen| seen.born).is_none();
        let no_times = no_times || opened.born.is_none();
        let is_asked = match &discontinuity {
            Some(Discontinuity::MadeAgain { .. }) => true,
            Some(_) => false,
            None => no_times,
        };
        if let Some(tail) = last_line.filter(|_| is_asked) {
            let now = continuity::read_ending_at(&mut file, tail.end, tail.fingerprint.len);
            let now = now.await.map_err(SpoolReadError::before_judged)?;
            let is_other = continuity::check_tail(last_seen.as_ref(), &now);
            match &mut discontinuity {
                Some(Discontinuity::MadeAgain {
                    has_other_bytes, ..
                }) => *has_other_bytes = is_other.is_some(),
                _ => discontinuity = is_other,
            }
        }
        let start = if discontinuity.is_some() { 0 } else { start };
        // A failure from here still restarts the cursor on what the judgement
        // found (see `FileSource::read_slice`, review of #564).
        let restart = discontinuity.map(|why| Box::new((why, opened.clone())));
        // A cut applies only to the spool the window was read from, at the
        // cursor's position (#626).
        let cut_refused = cut.filter(|(_, inode)| {
            discontinuity.is_some() || (inode.is_some() && *inode != opened.inode)
        });
        let bound = cut.filter(|_| cut_refused.is_none()).map(|(end, _)| end);
        Self::read_opened(
            file,
            &path,
            start,
            max_records,
            max_bytes,
            opened.file_size,
            discontinuity,
            bound,
        )
        .await
        .map(|mut slice| {
            // Size and mtime after the read; the content as it was at
            // open, which an append cannot change.
            slice.seen.content = opened.content;
            if let Some((end, _)) = cut_refused {
                slice.cut = CutOutcome::Refused(end, REPLACED);
            }
            slice
        })
        .map_err(|error| SpoolReadError { error, restart })
    }

    /// Whole lines of an open spool from `from`, at most up to `to`, for
    /// [`crate::lost_range`]. `None` when no line ends there.
    pub(crate) async fn read_lines_of(
        mut file: tokio::fs::File,
        path: &str,
        from: u64,
        to: u64,
        max_records: usize,
        max_bytes: usize,
    ) -> Result<Option<ReadResult>, VtopError> {
        let head = continuity::read_head(&mut file).await?;
        let SpoolSlice {
            records,
            times,
            end,
            mut seen,
            at_end,
            cut,
            ..
        } = Self::read_opened(file, path, from, max_records, max_bytes, to, None, Some(to)).await?;
        if records.is_empty() || matches!(cut, CutOutcome::Refused(..)) || (at_end && end < to) {
            return Ok(None);
        }
        seen.content = ContentFingerprint::of(&head);
        Ok(Some(ReadResult {
            progress_start: Self::marker(path, &seen, from, from),
            progress_end: Self::timed_marker(path, &seen, from, end, &times),
            records,
            first_timestamp: None,
            last_timestamp: None,
            verbatim: false,
        }))
    }

    #[allow(clippy::too_many_arguments)]
    async fn read_opened(
        mut file: tokio::fs::File,
        path: &str,
        start: u64,
        max_records: usize,
        max_bytes: usize,
        fsize: u64,
        discontinuity: Option<Discontinuity>,
        cut: Option<u64>,
    ) -> Result<SpoolSlice, VtopError> {
        file.seek(std::io::SeekFrom::Start(start)).await?;
        // Put the whole-call byte limiter BELOW BufReader. If Take wrapped the
        // BufReader instead, a fill of its buffer could read far beyond a
        // small max_bytes before the outer limit observed the line.
        let read_limit = u64::try_from(max_bytes)
            .unwrap_or(u64::MAX)
            .saturating_add(1);
        let buffer_capacity = line_buffer(fsize.saturating_sub(start), max_bytes);
        let mut reader = BufReader::with_capacity(buffer_capacity, file.take(read_limit));

        let mut records = Vec::new();
        let mut times = LineTimes::default();
        let mut bytes_read: u64 = 0;
        let mut pos = start;
        let mut cut_outcome = CutOutcome::None;
        let mut no_more_lines = false;

        loop {
            // A window handed back to be rebuilt exactly ends where the
            // failed attempt's did (#626).
            if let Some(c) = cut.filter(|c| pos >= *c) {
                cut_outcome = CutOutcome::Reached(c);
                break;
            }
            if records.len() >= max_records || bytes_read as usize >= max_bytes {
                break;
            }
            let remaining = max_bytes.saturating_sub(bytes_read as usize);
            let limit = u64::try_from(remaining)
                .unwrap_or(u64::MAX)
                .saturating_add(1);
            let mut line = Vec::new();
            let read = (&mut reader).take(limit).read_until(b'\n', &mut line).await;
            #[cfg(test)]
            let read = continuity::or_unreadable(path, pos, read);
            let n = match read {
                Ok(n) => n,
                // As in `FileSource::read_opened`: the good lines are
                // returned, and the next read reports the error.
                Err(_) if !records.is_empty() => break,
                Err(e) => return Err(e.into()),
            };
            if n > remaining {
                if records.is_empty() {
                    return Err(VtopError::Source(format!(
                        "record in {path} exceeds max_bytes={max_bytes}"
                    )));
                }
                break;
            }
            if n == 0 || !line.ends_with(b"\n") {
                no_more_lines = true;
                break;
            }
            if let Some(c) = cut.filter(|c| pos + n as u64 > *c) {
                cut_outcome =
                    CutOutcome::Refused(c, "a line crosses the recorded end of the range");
                break;
            }
            pos += n as u64;
            bytes_read += n as u64;
            line.pop();
            times.add(&line);
            records.push(line);
            #[cfg(test)]
            if records.len() == 1 {
                crate::file_source::run_read_hook(path);
            }
        }
        // Fingerprint the descriptor whose bytes were actually consumed. A
        // path lookup here could instead describe a replacement installed by
        // a concurrent spool rotation (#127). The whole identity comes back,
        // not only the inode: what the read OBSERVED is what the next
        // cycle's skip decision must compare against (#101).
        let file = reader.get_ref().get_ref();
        let md = file.metadata().await?;
        let seen = Self::seen_of(&md, continuity::born_beside(file, &md));
        if let (CutOutcome::None, Some(c)) = (&cut_outcome, cut) {
            if pos == c {
                cut_outcome = CutOutcome::Reached(c);
            }
        }
        Ok(SpoolSlice {
            records,
            times,
            start,
            end: pos,
            // A read that a limit stopped exactly at the end is at it too.
            at_end: no_more_lines || pos >= seen.file_size,
            seen,
            discontinuity,
            cut: cut_outcome,
        })
    }
}

/// A failed spool read, and the discontinuity it had already found, if any.
struct SpoolReadError {
    error: VtopError,
    // Boxed: the identity is large and failures are rare.
    restart: Option<Box<(Discontinuity, SpoolSeen)>>,
}

impl SpoolReadError {
    fn before_judged(error: std::io::Error) -> Self {
        Self {
            error: error.into(),
            restart: None,
        }
    }
}

/// What a completed spool read hands back.
struct SpoolSlice {
    records: Vec<Vec<u8>>,
    /// The earliest and latest times the records' lines start with.
    times: LineTimes,
    /// Where the read STARTED: the cursor's position, or byte 0 after a
    /// rotation or truncation.
    start: u64,
    end: u64,
    /// Whether nothing complete was left in the spool after it.
    at_end: bool,
    seen: SpoolSeen,
    discontinuity: Option<Discontinuity>,
    /// What became of the cut the read was given (#626).
    cut: CutOutcome,
}

/// One spool to read in a pass, with the cursor's state as the pass began.
struct SpoolJob {
    index: usize,
    path: String,
    start: u64,
    last_seen: Option<Observed>,
    cut: Option<(u64, Option<u64>)>,
    /// The file the stat before the read found; `None` when it failed.
    found: Option<Waiting>,
    /// Why the listing could not look the path up, when it holds no file.
    unseen: Option<String>,
    /// The bytes the read may return: what is above the cursor in the spool it
    /// last saw, or else the whole spool, which is read again from 0. `None`
    /// when it should return none: the spool is empty, is read to its end (a
    /// restart's seeded cursor), or could not be stat'd.
    want: Option<usize>,
}

impl SpoolJob {
    /// Whether this spool was read before, by this process or the one whose
    /// commits it was seeded from. The cursor alone does not tell: when the
    /// first batch of a spool fails, its range is handed back and the cursor
    /// is at byte 0 again, and a rename then loses that range as well.
    fn begun(&self) -> bool {
        self.start > 0 || self.last_seen.is_some()
    }
}

/// What became of one spool in a pass. A few hundred bytes for each spool of
/// the pass at most, for as long as it lasts.
#[allow(clippy::large_enum_variant)]
enum JobOutcome {
    /// It was read; `true` when the read took a file of the pass's bound.
    Read(Result<SpoolSlice, SpoolReadError>, bool),
    /// The pass's bound was used up: left for a later pass, nothing read.
    Deferred,
}

/// One spool's place in a pass, and what became of it.
struct SpoolRead {
    index: usize,
    /// When its turn came, counted from the start of the pass.
    order: usize,
    path: String,
    /// Whether an earlier pass had read some of it.
    begun: bool,
    found: Option<Waiting>,
    outcome: JobOutcome,
}

impl SpoolRead {
    fn returned(&self) -> bool {
        matches!(&self.outcome, JobOutcome::Read(Ok(slice), _) if !slice.records.is_empty())
    }

    /// The file at the path: the one that was read, or else the one the stat
    /// found; `None` when the read failed, which names the path itself.
    fn held(&self) -> Option<Waiting> {
        match &self.outcome {
            JobOutcome::Deferred => self.found,
            JobOutcome::Read(Err(_), _) => None,
            JobOutcome::Read(Ok(slice), _) => self.found.map(|mut held| {
                held.inode = slice.seen.inode.unwrap_or_default();
                held.size = slice.seen.file_size;
                held
            }),
        }
    }
}

/// The bytes `records` take up in their spool, newlines included.
fn record_bytes(records: &[Vec<u8>]) -> usize {
    records.iter().map(|record| record.len() + 1).sum()
}

/// The earliest and latest times a read's lines start with, for the spool
/// marker's `received_time_start` and `received_time_end`.
#[derive(Debug, Default, Clone, PartialEq)]
struct LineTimes {
    range: Option<(DateTime<Utc>, DateTime<Utc>)>,
}

impl LineTimes {
    fn add(&mut self, line: &[u8]) {
        let Some(t) = line_time(line) else {
            return;
        };
        self.range = Some(match self.range {
            None => (t, t),
            Some((lo, hi)) => (lo.min(t), hi.max(t)),
        });
    }

    fn earliest(&self) -> Option<String> {
        self.range.map(|(lo, _)| format_time(lo))
    }

    fn latest(&self) -> Option<String> {
        self.range.map(|(_, hi)| format_time(hi))
    }
}

/// RFC 3339 in UTC, with as many fractional digits as the instant needs
/// (none, 3, 6 or 9).
fn format_time(t: DateTime<Utc>) -> String {
    t.to_rfc3339_opts(SecondsFormat::AutoSi, true)
}

/// The longest leading token read as a time: RFC 3339 with nanoseconds and
/// an offset is 35 bytes.
const MAX_TIME_TOKEN: usize = 64;

/// The time a spool line starts with, when it starts with one that names an
/// instant: an RFC 3339 timestamp, as rsyslog's `RSYSLOG_FileFormat` and
/// syslog-ng's ISO date write it, after an optional `<PRI>`; or the
/// `TIMESTAMP` of an RFC 5424 header (`<PRI>VERSION TIMESTAMP ...`).
///
/// An RFC 3164 timestamp (`Nov 14 11:00:00`) carries no year and no zone, so
/// it names no instant and gives `None`, as do the RFC 5424 nil value `-`
/// and a line that starts with anything else. A time is what the collector
/// wrote at the start of the line: its receive time under a template that
/// writes one (rsyslog's `%timegenerated%`), otherwise the message's own.
fn line_time(line: &[u8]) -> Option<DateTime<Utc>> {
    let mut rest = line;
    if let Some(after) = rest.strip_prefix(b"<") {
        let close = after.iter().take(4).position(|&b| b == b'>')?;
        if close == 0 || !after[..close].iter().all(u8::is_ascii_digit) {
            return None;
        }
        rest = &after[close + 1..];
        // RFC 5424: a VERSION of one or two digits, not starting with 0,
        // then a space and the TIMESTAMP.
        let digits = rest.iter().take_while(|b| b.is_ascii_digit()).count();
        if (1..=2).contains(&digits) && rest[0] != b'0' && rest.get(digits) == Some(&b' ') {
            rest = &rest[digits + 1..];
        }
    }
    let token = match rest
        .iter()
        .take(MAX_TIME_TOKEN + 1)
        .position(|&b| b == b' ' || b == b'\t')
    {
        Some(len) => &rest[..len],
        None if rest.len() <= MAX_TIME_TOKEN => rest,
        None => return None,
    };
    let token = std::str::from_utf8(token).ok()?;
    DateTime::parse_from_rfc3339(token)
        .ok()
        .map(|t| t.with_timezone(&Utc))
}

/// How many spool files are read concurrently in one pass.
const SPOOL_READ_CONCURRENCY: usize = 8;

#[async_trait]
impl SourceAdapter for SyslogSpoolSource {
    async fn discover_sources(&self) -> Result<Vec<DiscoveredSource>, VtopError> {
        let source = |path: std::path::PathBuf| DiscoveredSource {
            source_type: SourceType::SyslogSpool,
            source_name: path.to_string_lossy().into_owned(),
            format: TelemetryFormat::Syslog,
        };
        let (files, unseen, by_pattern) = self.matched()?;
        if let Ok(mut patterns) = self.patterns.lock() {
            // Nothing here deletes a spool.
            patterns.listed(&SourceType::SyslogSpool, &self.paths, &by_pattern, false);
        }
        let named =
            |(path, why): (&PathBuf, &String)| (path.to_string_lossy().into_owned(), why.clone());
        if let Ok(mut last) = self.unseen.lock() {
            *last = unseen.iter().map(named).collect();
        }
        let out: Vec<DiscoveredSource> = files
            .into_iter()
            .chain(unseen.into_keys())
            .map(source)
            .collect();
        if let Ok(mut lines) = self.open_lines.lock() {
            let there = out.iter().map(|source| source.source_name.as_str());
            lines.listed(&SourceType::SyslogSpool, there);
        }
        Ok(out)
    }

    async fn read_batch_candidates(
        &mut self,
        source: &DiscoveredSource,
        max_records: usize,
        max_bytes: usize,
        _max_wait: Duration,
    ) -> Result<Vec<ReadResult>, VtopError> {
        let path = source.source_name.clone();
        let start = self.cursors.entry(path.clone()).or_default().read_byte;
        // Same skip as the shared pass (#101): one stat instead of an open
        // the cycle would learn nothing from.
        if let Some(current) = Self::stat_identity(&path) {
            let cursor = self.cursors.get(&path).expect("entry created above");
            if Self::can_skip(cursor, &current) {
                return Ok(vec![ReadResult {
                    progress_start: Self::marker(&path, &current, start, start),
                    progress_end: Self::marker(&path, &current, start, start),
                    records: Vec::new(),
                    first_timestamp: None,
                    last_timestamp: None,
                    verbatim: false,
                }]);
            }
        } else if let Some(why) = self.unseen.get_mut().ok().and_then(|u| u.get(&path)) {
            return Err(unseen_error(&path, why));
        }
        let last_seen = self.cursors.get(&path).and_then(SpoolCursor::observed);
        let cut = self.next_cut(&path, start);
        match Self::read_slice(path.clone(), start, max_records, max_bytes, last_seen, cut).await {
            Ok(slice) => {
                let reached = self.settle_cut(&path, slice.cut);
                let mut reads = vec![self.apply_slice(&path, slice)];
                if reached {
                    // The read of one spool alone is not a bounded pass.
                    let mut room = usize::MAX;
                    self.read_on_after_cuts(&path, &mut reads, max_records, max_bytes, &mut room)
                        .await;
                }
                Ok(reads)
            }
            Err(failed) => Err(self.apply_failed_read(&path, failed)),
        }
    }

    /// Read every spool file CONCURRENTLY (#96 B2): independent handles and
    /// snapshotted cursors per file, cursor updates applied serially after the
    /// joins.
    async fn read_all_batch_candidates(
        &mut self,
        sources: &[DiscoveredSource],
        max_records: usize,
        max_bytes: usize,
        _max_wait: Duration,
    ) -> Result<AdapterReadReport, VtopError> {
        use futures::StreamExt;
        let started = std::time::Instant::now();

        // STAT BEFORE READ (#101). Cold spool files — cursor caught up,
        // identity unchanged since the read that caught it up — are
        // separated out here and never opened; what is left is the work the
        // pass actually has to do.
        let unseen = self.unseen.get_mut().map(std::mem::take);
        let unseen = unseen.unwrap_or_default();
        let mut jobs: Vec<SpoolJob> = Vec::new();
        let mut skipped: Vec<(usize, String, u64, SpoolSeen)> = Vec::new();
        // The file at the path of each skipped spool, for the check below.
        let mut unchanged: Vec<Waiting> = Vec::new();
        for (index, s) in sources.iter().enumerate() {
            let path = s.source_name.clone();
            let cursor = self.cursors.entry(path.clone()).or_default();
            let start = cursor.read_byte;
            // A directory that could not be listed is in the list for its
            // error, and has nothing to wait for a turn with.
            let md = std::fs::metadata(&path).ok().filter(|md| md.is_file());
            let found = md.as_ref().map(Waiting::of);
            let current = md.as_ref().map(|md| Self::seen_at(Path::new(&path), md));
            match (current, found) {
                (Some(current), Some(found)) if Self::can_skip(cursor, &current) => {
                    skipped.push((index, path, start, current));
                    unchanged.push(found);
                }
                (current, found) => {
                    let last_seen = cursor.observed();
                    let want = current.map_or(0, |current| {
                        let inode = last_seen.as_ref().and_then(|seen| seen.inode);
                        let same = current.inode.is_some() && current.inode == inode;
                        if same && current.file_size >= start {
                            current.file_size - start
                        } else {
                            current.file_size
                        }
                    });
                    let cut = self.next_cut(&path, start);
                    jobs.push(SpoolJob {
                        index,
                        path,
                        start,
                        last_seen,
                        cut,
                        found,
                        unseen: unseen
                            .get(&s.source_name)
                            .filter(|_| found.is_none())
                            .cloned(),
                        want: (want > 0).then(|| usize::try_from(want).unwrap_or(usize::MAX)),
                    });
                }
            }
        }
        if let Ok(last) = self.unseen.get_mut() {
            *last = unseen;
        }
        // COUNTED, not silent — the #100 visibility rule holds here too: a
        // cycle that skipped nine spools out of ten is a very different
        // cycle from one that read all ten and found them empty, and they
        // look identical in every other metric.
        if !skipped.is_empty() {
            tracing::debug!(
                skipped = skipped.len(),
                read = jobs.len(),
                "spool_cycle_skipped_unchanged"
            );
        }

        let limit = self.pass_limit.take();
        let continuing = std::mem::take(&mut self.pass_continuing);
        if limit.is_some() {
            jobs = self.in_turn(jobs);
        }
        let budget = limit.map(PassBudget::new);
        let budget = budget.as_ref();
        let mut results: Vec<SpoolRead> =
            futures::stream::iter(jobs.into_iter().enumerate().map(|(order, job)| {
                let turn = budget.map(|budget| Turn {
                    budget,
                    order,
                    passed: false,
                    file: !continuing.contains(&job.path),
                });
                async move {
                    SpoolRead {
                        index: job.index,
                        order,
                        path: job.path.clone(),
                        begun: job.begun(),
                        found: job.found,
                        outcome: Self::run_job(job, max_records, max_bytes, turn).await,
                    }
                }
            }))
            .buffer_unordered(SPOOL_READ_CONCURRENCY)
            .collect()
            .await;
        results.sort_by_key(|read| read.order);
        if !self.waiting.is_empty() {
            let mut now: HashMap<&str, Option<Waiting>> = skipped
                .iter()
                .zip(&unchanged)
                .map(|((_, path, ..), found)| (path.as_str(), Some(*found)))
                .collect();
            now.extend(results.iter().map(|read| (read.path.as_str(), read.held())));
            self.note_lost_while_left(&now);
        }
        self.note_left(&results);
        results.sort_by_key(|read| read.index);
        // What the reads on after cuts may take: what the pass's reads left.
        let mut room = budget.map_or(usize::MAX, PassBudget::bytes_left);

        let mut report = AdapterReadReport {
            outcomes: Vec::with_capacity(results.len()),
            productive_ms: 0,
            empty_ms: 0,
            failed_ms: 0,
            retention_lost: Vec::new(),
        };
        let mut any_records = false;
        let mut any_failed = false;
        // Skipped spools report an empty read at the cursor they already
        // hold, so the caller sees one outcome per source however the cycle
        // got there; sorted back into source order below.
        for (source_index, path, start, current) in skipped {
            report.outcomes.push(SourceReadOutcome {
                source_index,
                result: Ok(vec![ReadResult {
                    progress_start: Self::marker(&path, &current, start, start),
                    progress_end: Self::marker(&path, &current, start, start),
                    records: Vec::new(),
                    first_timestamp: None,
                    last_timestamp: None,
                    verbatim: false,
                }]),
            });
        }
        for SpoolRead {
            index: source_index,
            path,
            outcome,
            ..
        } in results
        {
            let result = match outcome {
                // Not an empty read: that would say the spool has no more.
                JobOutcome::Deferred => Ok(Vec::new()),
                JobOutcome::Read(Ok(slice), _) => {
                    any_records |= !slice.records.is_empty();
                    let reached = self.settle_cut(&path, slice.cut);
                    let mut reads = vec![self.apply_slice(&path, slice)];
                    if reached {
                        self.read_on_after_cuts(
                            &path,
                            &mut reads,
                            max_records,
                            max_bytes,
                            &mut room,
                        )
                        .await;
                    }
                    Ok(reads)
                }
                JobOutcome::Read(Err(failed), _) => {
                    any_failed = true;
                    Err(self.apply_failed_read(&path, failed))
                }
            };
            report.outcomes.push(SourceReadOutcome {
                source_index,
                result,
            });
        }
        // ONE ORDER OUT, whatever order the work happened in: source order
        // is part of this report's contract and a skip must not change it.
        report.outcomes.sort_by_key(|o| o.source_index);
        // Shared attribution, same convention as the other overrides: the
        // overlapped reads are one wall-clock bucket.
        let elapsed = started.elapsed().as_millis() as u64;
        if any_records {
            report.productive_ms = elapsed;
        } else if any_failed {
            report.failed_ms = elapsed;
        } else {
            report.empty_ms = elapsed;
        }
        Ok(report)
    }

    async fn commit_progress(&mut self, marker: &ProgressMarker) -> Result<(), VtopError> {
        let ProgressMarker::SyslogSpool {
            path,
            start_byte,
            end_byte,
            inode: marker_inode,
            file_size: marker_file_size,
            content_fingerprint: marker_content,
            ..
        } = marker
        else {
            return Err(VtopError::Source(
                "spool adapter given non-spool marker".into(),
            ));
        };
        // See `FileSource::commit_progress`: a batch read before a rotation or
        // truncation must not carry the restarted cursor to an offset in a
        // spool that is no longer there (#558), nor one read before a
        // replacement at the same inode (#578).
        let found = continuity::probe_with_birth(Path::new(path));
        let (current_inode, current_size, current_head, current_born) = match found {
            Some((md, head, born)) => (inode_of(&md), md.len(), head, born),
            None => (None, 0, Vec::new(), None),
        };
        let born = marker.born().and_then(recorded_ctime);
        let cursor = self.cursors.entry(path.clone()).or_default();
        let is_other = cursor.trusts_births() && continuity::is_other_birth(born, current_born);
        let generation =
            cursor
                .generations
                .settle(*start_byte, *end_byte, marker_file_size.unwrap_or(0));
        if generation != continuity::Settled::Stale
            && !is_other
            && continuity::commit_is_current(
                *marker_inode,
                marker_content.as_ref(),
                current_inode,
                current_size,
                &current_head,
                *end_byte,
            )
        {
            let c = self.cursors.entry(path.clone()).or_default();
            // Superseded by a commit this process confirmed (#624; see
            // `FileSource::commit_progress`).
            // Proven, not merely not disproven (review of #659); a spool
            // marker records no tail.
            if c.committed_byte >= *end_byte
                && c.confirmed_for.as_ref().is_some_and(|file| {
                    file.proves(
                        Path::new(path),
                        c.committed_byte,
                        *marker_inode,
                        marker_content.as_ref(),
                        None,
                        marker_file_size.unwrap_or(0).max(*end_byte),
                    )
                })
            {
                tracing::info!(
                    path,
                    end_byte,
                    committed_byte = c.committed_byte,
                    "syslog spool commit skipped: the range is superseded by a later committed \
                     one, and committing it would move the cursor back"
                );
                return Ok(());
            }
            c.committed_byte = *end_byte;
            c.confirmed_for =
                continuity::ConfirmedFile::of(*marker_inode, marker_content.as_ref(), None);
            // See `FileSource::commit_progress`: a recovered commit below the
            // seeded head restarts the head there; and, whatever its end, the
            // cursor adopts the identity the batch saw - the seed may be of
            // the spool it replaced at the same inode (review of #578). A
            // legacy marker keeps the seed's inode, so a rotation before
            // recovery is still seen, else the current one (review of #564),
            // and the seed's fingerprint of it: a re-read, never a skip.
            let recovered = generation == continuity::Settled::Unknown;
            if c.read_byte < *end_byte || (recovered && c.read_byte > *end_byte) {
                c.read_byte = *end_byte;
            }
            if recovered {
                let prior = c.seen.as_ref();
                let inode = (*marker_inode)
                    .or(prior.and_then(|seen| seen.inode))
                    .or(current_inode);
                let kept = prior.filter(|seen| seen.inode == inode);
                let kept_born = kept.and_then(|seen| seen.born);
                let kept = kept.and_then(|seen| seen.content.clone());
                c.seen = Some(SpoolSeen {
                    inode,
                    file_size: marker_file_size.unwrap_or(0),
                    mtime: String::new(),
                    content: marker_content.clone().or(kept),
                    born: born.or(kept_born),
                });
            }
            tracing::info!(path, end_byte, "syslog spool progress committed");
        } else {
            tracing::warn!(
                path,
                end_byte,
                "committed batch belongs to a spool that was rotated, replaced or truncated since it \
                 was read; the archive has it, the read position is left on the current spool"
            );
        }
        Ok(())
    }

    async fn replay_from_marker(&mut self, marker: &ProgressMarker) -> Result<(), VtopError> {
        let ProgressMarker::SyslogSpool {
            path,
            inode: marker_inode,
            start_byte,
            content_fingerprint: marker_content,
            ..
        } = marker
        else {
            return Err(VtopError::Source(
                "spool adapter given non-spool marker".into(),
            ));
        };
        // Open once and validate the descriptor, not a path-stat result: the
        // same descriptor supplies both identity and length even if rotation
        // races this check. Old markers have no inode and retain their former
        // size-only behavior; `None` never means identity was verified.
        let mut file = continuity::open_regular_async(Path::new(path)).await?;
        let metadata = file.metadata().await?;
        let current_inode = inode_of(&metadata);
        if marker_inode.is_some() && marker_inode != &current_inode {
            return Err(VtopError::Source(format!(
                "cannot replay syslog spool {path}: file identity changed (rotation/replacement)"
            )));
        }
        let head = continuity::read_head(&mut file).await?;
        let c = self.cursors.entry(path.clone()).or_default();
        let born = marker.born().and_then(recorded_ctime);
        let current_born = continuity::born_beside(&file, &metadata);
        let trusts_births = c.trusts_births();
        if trusts_births && continuity::is_other_birth(born, current_born) {
            return Err(VtopError::Source(format!(
                "cannot replay syslog spool {path}: it was made at another time than the spool \
                 this range was read from (replaced at the same inode)"
            )));
        }
        // What is committed counts only when it is of this spool. After a start
        // the cursor can be of the one before it: the seed is the newest
        // committed row of the path, and this spool may have none yet. Judged as
        // the next read judges it, which then begins at byte 0.
        let is_of_another = c.committed_byte > *start_byte
            && c.seen.as_mut().is_some_and(|seen| {
                if trusts_births && continuity::is_other_birth(seen.born, current_born) {
                    return true;
                }
                let (inode, len) = (current_inode, metadata.len());
                let of = Some(seen.observed());
                let found = continuity::check(of.as_ref(), inode, len, &head, c.committed_byte);
                if found.is_some() {
                    // From this position it has to find that out as well. A row
                    // can say less of the length than its own end does.
                    seen.file_size = seen.file_size.max(c.committed_byte);
                }
                found.is_some()
            });
        let floor = if is_of_another { 0 } else { c.committed_byte };
        let replay_byte = (*start_byte).max(floor);
        if replay_byte > metadata.len() {
            return Err(VtopError::Source(format!(
                "cannot replay syslog spool {path} at byte {replay_byte}: file length is {} (truncated)",
                metadata.len()
            )));
        }
        // The same inode, other first bytes: replaced in place (#578).
        if let Some(content) = marker_content {
            if !content.matches_head(&head) {
                return Err(VtopError::Source(format!(
                    "cannot replay syslog spool {path}: its first {} bytes are not the ones \
                     this range was read after (replaced at the same inode)",
                    content.len
                )));
            }
        }
        // It only goes back. A failed range can be of what the spool held before it
        // was written over with the same first page. What is between the position and
        // that range is in no object then, and nothing else would read it.
        let replay_byte = replay_byte.min(c.read_byte);
        c.read_byte = replay_byte;
        c.rewound_for = current_inode.map(|inode| (inode, replay_byte));
        c.generations.reissue_from(replay_byte);
        Ok(())
    }

    /// Where the next read of this marker's spool starts - only when the
    /// cursor is positioned in THAT file (see `FileSource::read_position`).
    fn read_position(&self, marker: &ProgressMarker) -> Option<i128> {
        let ProgressMarker::SyslogSpool {
            path,
            inode: marker_inode,
            content_fingerprint: marker_content,
            ..
        } = marker
        else {
            return None;
        };
        let c = self.cursors.get(path)?;
        let (identity, content, born) = match c.rewound_for {
            // A rewind checked the marker against the spool it rewound.
            Some((inode, at)) if at == c.read_byte => (Some(inode), None, None),
            _ => {
                let seen = c.seen.as_ref();
                let born = seen
                    .filter(|_| c.trusts_births())
                    .and_then(|seen| seen.born);
                let content = seen.and_then(|seen| seen.content.as_ref());
                (seen.and_then(|seen| seen.inode), content, born)
            }
        };
        if marker_inode.is_some() && identity != *marker_inode {
            return None;
        }
        if continuity::is_other_birth(born, marker.born().and_then(recorded_ctime)) {
            return None;
        }
        // The cursor read other content at that inode since (#578) - or
        // content its fingerprint cannot be compared with (a file under one
        // page fingerprints a different length as it grows): unverified is
        // answered as unknown, the conservative answer (review of #578).
        if content
            .zip(marker_content.as_ref())
            .is_some_and(|(seen, marker)| seen.same_content(marker) != Some(true))
        {
            return None;
        }
        Some(i128::from(c.read_byte))
    }

    /// At its path only: a spool is not looked for under another name.
    async fn reach_range(&self, start: &ProgressMarker, end: &ProgressMarker) -> Option<Reached> {
        let mut evidence = Evidence::of(start, end)?;
        let cursor = self.cursors.get(&evidence.path);
        if cursor.is_some_and(|cursor| !cursor.trusts_births()) {
            evidence.forget_birth();
        }
        Some(evidence.reach(
            std::iter::empty(),
            None::<fn(&str, u64) -> (Vec<std::path::PathBuf>, Option<std::io::Error>)>,
            Kind::Spool,
            &TelemetryFormat::Syslog,
            // A spool's markers have no ctime: it is told by when it was made.
            &Default::default(),
        ))
    }

    /// The cursor's committed byte, only when the cursor is PROVEN to describe
    /// the marker's spool: the same inode, the same content - equal
    /// fingerprints, or both matching the first bytes of the spool now at the
    /// path, which still has that inode - and no truncation since, by any
    /// length recorded or seen. See `FileSource::committed_through`
    /// (review of #567); a spool marker records no tail.
    fn committed_through(&self, marker: &ProgressMarker) -> Option<i128> {
        let ProgressMarker::SyslogSpool {
            path,
            inode: Some(marker_inode),
            end_byte,
            file_size: marker_size,
            content_fingerprint: Some(marker_content),
            ..
        } = marker
        else {
            return None;
        };
        let c = self.cursors.get(path)?;
        let seen = c.seen.as_ref()?;
        if seen.inode != Some(*marker_inode) {
            return None;
        }
        let born = marker.born().and_then(recorded_ctime);
        if c.trusts_births() && continuity::is_other_birth(seen.born, born) {
            return None;
        }
        let seen_content = seen.content.as_ref()?;
        if seen_content.same_content(marker_content) == Some(false) {
            return None;
        }
        // The one positive-identity test (`continuity::proves`), shared with
        // the file source: both first pages must match the spool now at the
        // path, and a spool never gets shorter - one now shorter than the
        // cursor's position, the length the cursor saw, the length the
        // marker's read saw, or the range's end was truncated since,
        // rewritten in place, which can keep the inode and the first page,
        // and the cursor's committed byte belongs to the content before it
        // (review of #567, Codex). Spool markers record no tail.
        let proven = continuity::proves_at_path(
            Path::new(path),
            &continuity::Identity {
                inode: *marker_inode,
                contents: &[seen_content, marker_content],
                tails: &[],
                min_len: c
                    .committed_byte
                    .max(seen.file_size)
                    .max(c.longest())
                    .max(marker_size.unwrap_or(0))
                    .max(*end_byte),
            },
        );
        proven.then(|| i128::from(c.committed_byte))
    }

    /// Record each range's end as a cut its re-read stops at (#626).
    fn bound_replays(&mut self, ranges: &[ReplayRange]) -> Vec<bool> {
        ranges
            .iter()
            .map(|range| {
                let (
                    ProgressMarker::SyslogSpool {
                        path,
                        inode,
                        start_byte,
                        ..
                    },
                    ProgressMarker::SyslogSpool {
                        path: end_path,
                        end_byte,
                        ..
                    },
                ) = (&range.start, &range.end)
                else {
                    return false;
                };
                if path != end_path || end_byte <= start_byte {
                    return false;
                }
                let cuts = self.cuts.entry(path.clone()).or_default();
                cuts.insert(*end_byte, (*start_byte, *inode));
                if cuts.len() > MAX_CUTS_PER_SPOOL {
                    cuts.pop_first();
                }
                true
            })
            .collect()
    }

    fn source_type(&self) -> SourceType {
        SourceType::SyslogSpool
    }

    fn as_any_mut(&mut self) -> &mut dyn std::any::Any {
        self
    }
}

#[cfg(unix)]
fn inode_of(md: &std::fs::Metadata) -> Option<u64> {
    use std::os::unix::fs::MetadataExt;
    Some(md.ino())
}

#[cfg(not(unix))]
fn inode_of(_md: &std::fs::Metadata) -> Option<u64> {
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::continuity::NO_BIRTH_TIME;
    use std::io::Write;

    #[test]
    fn a_file_is_told_by_its_inode_number_and_the_time_it_was_made() {
        let at = |second| DateTime::from_timestamp(second, 0);
        let found = |inode, born| SpoolLook::Found {
            inode,
            len: 0,
            head: Vec::new(),
            born,
        };
        let look = found(Some(1), at(5));
        assert_eq!(look.is_file(Some(1), at(5)), Some(true));
        assert_eq!(look.is_file(Some(1), at(6)), Some(false), "made again");
        assert_eq!(look.is_file(Some(2), at(6)), Some(false));
        assert_eq!(look.is_file(Some(2), at(5)), None, "one time for all");
        assert_eq!(look.is_file(Some(1), None), None);
        assert_eq!(look.is_file(Some(2), None), Some(false));
        assert_eq!(look.is_file(None, at(5)), None);
        assert_eq!(found(Some(1), None).is_file(Some(1), at(5)), None);
        assert_eq!(found(None, at(5)).is_file(Some(1), at(5)), None);
        for look in [SpoolLook::Closed, SpoolLook::Gone] {
            assert_eq!(look.is_file(Some(1), at(5)), None, "{look:?}");
        }
    }

    /// As `FileSource` does it: what the buffer held is as it was, the rest as
    /// the spool is now.
    #[tokio::test]
    async fn a_spool_that_changes_during_a_read_gives_whole_lines_of_what_was_there() {
        for (change, now) in crate::file_source::changes_during_a_read() {
            let file = tempfile::NamedTempFile::new().unwrap();
            let (old, expected) = crate::file_source::change_at_the_first_line(file.path(), &now);
            let path = file.path().to_string_lossy().into_owned();
            let open = tokio::fs::File::open(&path).await.unwrap();
            let size = old.len() as u64;
            let read = SyslogSpoolSource::read_opened(
                open,
                &path,
                0,
                usize::MAX,
                16 << 20,
                size,
                None,
                None,
            );
            let read = read.await.unwrap();
            let lines: Vec<u8> = read.records.join(&b'\n');
            assert!(lines == expected[..expected.len() - 1], "{change}");
            assert_eq!(read.end, expected.len() as u64, "{change}");
            assert!(read.at_end, "{change}");
        }
    }

    /// Whatever the budgets of the reads are, and wherever they fall in the
    /// buffer, the reads together give every line once.
    #[tokio::test]
    async fn reads_of_any_size_give_every_line() {
        let bytes = crate::file_source::lines_across_the_buffer();
        let complete = bytes.iter().rposition(|&b| b == b'\n').unwrap() + 1;
        let mut file = tempfile::NamedTempFile::new().unwrap();
        file.write_all(&bytes).unwrap();
        for max_bytes in [300 << 10, (256 << 10) + 1002, 777_777, 16 << 20] {
            let (mut start, mut read) = (0, Vec::new());
            while start < complete as u64 {
                let open = tokio::fs::File::open(file.path()).await.unwrap();
                let size = bytes.len() as u64;
                let slice = SyslogSpoolSource::read_opened(
                    open,
                    "/any-size",
                    start,
                    4000,
                    max_bytes,
                    size,
                    None,
                    None,
                );
                let slice = slice.await.unwrap();
                let of_read = slice.end - start;
                assert!(
                    of_read > 0 && of_read <= max_bytes as u64,
                    "{of_read} bytes"
                );
                for record in &slice.records {
                    read.extend_from_slice(record);
                    read.push(b'\n');
                }
                start = slice.end;
            }
            assert!(read == bytes[..complete], "the lines, by {max_bytes}");
        }
    }

    /// #736: the same answer as a file source's (`FileSource::take_at_end`).
    #[tokio::test]
    async fn a_pass_tells_which_spools_it_read_to_their_end() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("s.log").to_string_lossy().into_owned();
        std::fs::write(&path, "1\n2\n3\n4\npart").unwrap();
        let mut spool = SyslogSpoolSource::new(vec![path.clone()]);
        let sources = spool.discover_sources().await.unwrap();
        assert_eq!(sources.len(), 1);
        for (max_records, whole) in [(2, false), (10, true)] {
            spool
                .read_all_batch_candidates(&sources, max_records, 1 << 20, Duration::ZERO)
                .await
                .unwrap();
            assert_eq!(spool.take_at_end().contains(&path), whole, "{max_records}");
        }
        std::fs::write(&path, "1\n2\n3\n4\npart 5\n6\n").unwrap();
        for whole in [true, false] {
            // Two lines, up to the end exactly; then unchanged, so not opened.
            spool
                .read_all_batch_candidates(&sources, 2, 1 << 20, Duration::ZERO)
                .await
                .unwrap();
            assert_eq!(spool.take_at_end().contains(&path), whole);
        }
    }

    /// The spool of a failed range is found at its path while it holds the range,
    /// and nowhere else.
    #[cfg(unix)]
    #[tokio::test]
    async fn the_spool_of_a_failed_range_is_looked_for_at_its_path() {
        let dir = tempfile::tempdir().unwrap();
        let at = dir.path().join("s.log");
        std::fs::write(&at, "1\n2\n").unwrap();
        let mut spool = SyslogSpoolSource::new(vec![at.display().to_string()]);
        let sources = spool.discover_sources().await.unwrap();
        let report = spool
            .read_all_batch_candidates(&sources, 10, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        let outcome = report.outcomes.into_iter().next().unwrap();
        let read = outcome.result.unwrap().remove(0);
        let range = (read.progress_start, read.progress_end);

        let reached = spool.reach_range(&range.0, &range.1).await;
        assert!(matches!(reached, Some(Reached::Same(_))), "{reached:?}");
        std::fs::write(&at, "1\n").unwrap();
        let reached = spool.reach_range(&range.0, &range.1).await;
        assert!(
            matches!(reached, Some(Reached::Other { .. })),
            "{reached:?}"
        );
        std::fs::rename(&at, dir.path().join("s.log.1")).unwrap();
        let reached = spool.reach_range(&range.0, &range.1).await;
        assert!(matches!(reached, Some(Reached::Gone)), "{reached:?}");
    }

    /// #567 (review, Codex): a spool rewritten in place with the same first
    /// page but SHORTER - a truncation, as a copytruncate leaves it - agrees
    /// with the inode and with fingerprints capped at one page, yet the
    /// cursor's committed byte belongs to the old content. The lengths say
    /// so: the spool is now shorter than the cursor's position and than the
    /// length the cursor saw. No committed point is answered, so the range
    /// keeps the replay path instead of being retired against the old offset.
    #[cfg(unix)]
    #[test]
    fn a_truncated_spool_with_the_same_first_page_lends_no_committed_point() {
        use std::os::unix::fs::MetadataExt;
        let page: Vec<u8> = (0..4096u32).map(|i| b'a' + (i % 26) as u8).collect();
        let mut bytes = page.clone();
        bytes.extend(std::iter::repeat_n(b'n', 5000 - 4096));
        let mut f = tempfile::NamedTempFile::new().unwrap();
        f.write_all(&bytes).unwrap();
        f.flush().unwrap();
        let path = f.path().to_string_lossy().into_owned();
        let inode = std::fs::metadata(&path).unwrap().ino();
        let first_page = ContentFingerprint::of(&page);
        let mut s = SyslogSpoolSource::new(vec![path.clone()]);
        // The old content was 10000 bytes long and committed through 10000.
        s.seed_committed_from(&path, 10_000, Some(inode), Some(10_000), first_page.clone());
        let replacement = ProgressMarker::SyslogSpool {
            spool_id: "s".into(),
            path: path.clone(),
            inode: Some(inode),
            start_byte: 4_000,
            end_byte: 5_000,
            received_time_start: None,
            received_time_end: None,
            file_size: Some(5_000),
            content_fingerprint: first_page,
            born: None,
        };
        assert_eq!(
            s.committed_through(&replacement),
            None,
            "the old generation's committed offset was lent to a truncated spool's range"
        );
    }

    /// #567 (review): as for `FileSource` - a spool's committed point is
    /// answered only for a marker proven to be the cursor's spool: the same
    /// inode and content shown to be the same, settled against the spool at
    /// the path when the fingerprints are of different lengths.
    #[cfg(unix)]
    #[test]
    fn the_committed_point_is_answered_only_for_a_marker_proven_to_be_the_cursors_spool() {
        use std::os::unix::fs::MetadataExt;
        let bytes: Vec<u8> = (0..100u8).map(|i| b'a' + i % 26).collect();
        let mut f = tempfile::NamedTempFile::new().unwrap();
        f.write_all(&bytes).unwrap();
        f.flush().unwrap();
        let path = f.path().to_string_lossy().into_owned();
        let inode = std::fs::metadata(&path).unwrap().ino();
        let fp = |b: &[u8]| ContentFingerprint::of(b);
        let marker =
            |inode: Option<u64>, content: Option<ContentFingerprint>| ProgressMarker::SyslogSpool {
                spool_id: "s".into(),
                path: path.clone(),
                inode,
                start_byte: 0,
                end_byte: 30,
                received_time_start: None,
                received_time_end: None,
                file_size: Some(100),
                content_fingerprint: content,
                born: None,
            };
        let mut s = SyslogSpoolSource::new(vec![path.clone()]);
        s.seed_committed_from(&path, 40, Some(inode), Some(100), fp(&bytes));
        assert_eq!(
            s.committed_through(&marker(Some(inode), fp(&bytes))),
            Some(40)
        );
        assert_eq!(
            s.committed_through(&marker(Some(inode), fp(&bytes[..50]))),
            Some(40)
        );
        assert_eq!(
            s.committed_through(&marker(None, fp(&bytes))),
            None,
            "no inode"
        );
        assert_eq!(
            s.committed_through(&marker(Some(inode), None)),
            None,
            "no content"
        );
        assert_eq!(
            s.committed_through(&marker(Some(inode + 1), fp(&bytes))),
            None
        );
        assert_eq!(
            s.committed_through(&marker(Some(inode), fp(&[b'z'; 50]))),
            None,
            "other content of another length"
        );
    }

    /// The spool counterpart of the file source's test of the same name
    /// (#621, the shared `continuity::proves`): equal first-page fingerprints
    /// in the marker and the cursor say both read the same content, not that
    /// the spool at the path STILL holds it. A spool rewritten in place - the
    /// same inode, longer, other first bytes; spool markers record no tail -
    /// passed every other check and lent the old content's committed byte to a
    /// range of it, retiring that range as SUPERSEDED for good (#567).
    #[cfg(unix)]
    #[test]
    fn equal_fingerprints_still_have_to_match_the_spool_now_at_the_path() {
        use std::os::unix::fs::MetadataExt;
        let old: Vec<u8> = (0..100u8).map(|i| b'a' + i % 26).collect();
        let mut f = tempfile::NamedTempFile::new().unwrap();
        f.write_all(&old).unwrap();
        f.flush().unwrap();
        let path = f.path().to_string_lossy().into_owned();
        let inode = std::fs::metadata(&path).unwrap().ino();
        let content = ContentFingerprint::of(&old);
        let marker = ProgressMarker::SyslogSpool {
            spool_id: "s".into(),
            path: path.clone(),
            inode: Some(inode),
            start_byte: 0,
            end_byte: 30,
            received_time_start: None,
            received_time_end: None,
            file_size: Some(100),
            content_fingerprint: content.clone(),
            born: None,
        };
        let mut s = SyslogSpoolSource::new(vec![path.clone()]);
        s.seed_committed_from(&path, 40, Some(inode), Some(100), content);
        assert_eq!(s.committed_through(&marker), Some(40), "the spool read");

        std::fs::OpenOptions::new()
            .write(true)
            .open(&path)
            .unwrap()
            .write_all(&[b'Z'; 120])
            .unwrap();
        assert_eq!(std::fs::metadata(&path).unwrap().ino(), inode);
        assert_eq!(
            s.committed_through(&marker),
            None,
            "the spool at the path no longer starts with what both recorded"
        );
    }

    /// #626: a spool re-read bounded to a recorded range stops at its end,
    /// and the lines after it are read on in the same pass as their own read.
    #[tokio::test]
    async fn a_bounded_spool_re_read_stops_at_the_recorded_end_and_reads_on() {
        let mut f = tempfile::NamedTempFile::new().unwrap();
        writeln!(f, "<13>one").unwrap();
        writeln!(f, "<13>two").unwrap();
        f.flush().unwrap();
        let path = f.path().to_string_lossy().into_owned();
        let mut s = SyslogSpoolSource::new(vec![path.clone()]);
        let src = DiscoveredSource {
            source_type: SourceType::SyslogSpool,
            source_name: path.clone(),
            format: TelemetryFormat::Syslog,
        };
        let first = s
            .read_batch_candidates(&src, 10, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        assert_eq!(first[0].records.len(), 2);
        writeln!(f, "<13>three").unwrap();
        f.flush().unwrap();
        s.replay_from_marker(&first[0].progress_start)
            .await
            .unwrap();
        let range = ReplayRange {
            start: first[0].progress_start.clone(),
            end: first[0].progress_end.clone(),
        };
        assert_eq!(s.bound_replays(&[range]), [true]);
        let again = s
            .read_batch_candidates(&src, 10, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        assert_eq!(
            again.len(),
            2,
            "the rebuilt window, then the new line: {again:?}"
        );
        assert_eq!(again[0].records, first[0].records);
        assert_eq!(again[1].records, vec![b"<13>three".to_vec()]);
        assert!(s.take_refused_cuts().is_empty());
    }

    /// The times a spool line can start with that name an instant, and the
    /// ones that do not.
    #[test]
    fn a_line_time_is_read_only_where_it_names_an_instant() {
        let t = |line: &str| line_time(line.as_bytes()).map(format_time);
        let at = |s: &str| Some(s.to_string());
        // rsyslog RSYSLOG_FileFormat and syslog-ng ISO dates.
        assert_eq!(
            t("2026-11-14T11:00:00.123456+01:00 host app[1]: m"),
            at("2026-11-14T10:00:00.123456Z")
        );
        assert_eq!(t("2026-11-14T11:00:00Z host m"), at("2026-11-14T11:00:00Z"));
        assert_eq!(
            t("<13>2026-11-14T11:00:00Z host m"),
            at("2026-11-14T11:00:00Z")
        );
        assert_eq!(t("2026-11-14T11:00:00Z"), at("2026-11-14T11:00:00Z"));
        // RFC 5424 headers.
        assert_eq!(
            t("<165>1 2026-11-14T11:00:00.000000001-05:00 host app - ID47 - m"),
            at("2026-11-14T16:00:00.000000001Z")
        );
        assert_eq!(t("<34>1 - host app - - - m"), None, "the nil timestamp");
        // RFC 3164 has no year and no zone; anything else is no time.
        assert_eq!(t("<13>Nov 14 11:00:00 host app: m"), None);
        assert_eq!(t("Nov 14 11:00:00 host app: m"), None);
        assert_eq!(t("<13>msg one"), None);
        assert_eq!(t("<1x>2026-11-14T11:00:00Z m"), None);
        assert_eq!(t("<>2026-11-14T11:00:00Z m"), None);
        assert_eq!(t("<13>01 2026-11-14T11:00:00Z m"), None, "no such version");
        assert_eq!(t("2026-11-14 11:00:00Z m"), None);
        assert_eq!(t("2026-13-14T11:00:00Z m"), None);
        assert_eq!(t(""), None);
        assert_eq!(t(&"9".repeat(500)), None);
        assert_eq!(line_time(b"\xff\xfe 2026"), None);
    }

    /// A read's end marker carries the earliest and latest times its lines
    /// start with (out of order, as a collector can write them); its start
    /// marker, a position, carries none. A spool whose lines name no instant
    /// gives a marker without times, as before.
    #[tokio::test]
    async fn a_read_marks_the_earliest_and_latest_line_time() {
        let received = |m: &ProgressMarker| match m {
            ProgressMarker::SyslogSpool {
                received_time_start,
                received_time_end,
                ..
            } => (received_time_start.clone(), received_time_end.clone()),
            _ => panic!("expected spool marker"),
        };
        let mut f = tempfile::NamedTempFile::new().unwrap();
        writeln!(f, "<13>1 2026-11-14T11:00:05Z host app - - - two").unwrap();
        writeln!(f, "<13>Nov 14 11:00:00 host app: untimed").unwrap();
        writeln!(f, "2026-11-14T12:00:00+01:00 host app: one").unwrap();
        writeln!(f, "2026-11-14T11:00:09.5Z host app: three").unwrap();
        f.flush().unwrap();
        let path = f.path().to_string_lossy().into_owned();
        let src = DiscoveredSource {
            source_type: SourceType::SyslogSpool,
            source_name: path.clone(),
            format: TelemetryFormat::Syslog,
        };
        let mut s = SyslogSpoolSource::new(vec![path.clone()]);
        let reads = s
            .read_batch_candidates(&src, 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        assert_eq!(reads.len(), 1);
        assert_eq!(reads[0].records.len(), 4);
        assert_eq!(
            received(&reads[0].progress_end),
            (
                Some("2026-11-14T11:00:00Z".into()),
                Some("2026-11-14T11:00:09.500Z".into())
            )
        );
        assert_eq!(received(&reads[0].progress_start), (None, None));
        // The concurrent pass marks its reads the same way.
        let mut s = SyslogSpoolSource::new(vec![path.clone()]);
        let report = s
            .read_all_batch_candidates(std::slice::from_ref(&src), 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        let reads = report.outcomes[0].result.as_ref().unwrap();
        assert_eq!(
            received(&reads[0].progress_end),
            (
                Some("2026-11-14T11:00:00Z".into()),
                Some("2026-11-14T11:00:09.500Z".into())
            )
        );

        let mut g = tempfile::NamedTempFile::new().unwrap();
        writeln!(g, "<13>msg one").unwrap();
        g.flush().unwrap();
        let path = g.path().to_string_lossy().into_owned();
        let mut s = SyslogSpoolSource::new(vec![path.clone()]);
        let reads = s
            .read_batch_candidates(
                &DiscoveredSource {
                    source_name: path,
                    ..src
                },
                100,
                1 << 20,
                Duration::ZERO,
            )
            .await
            .unwrap();
        assert_eq!(received(&reads[0].progress_end), (None, None));
    }

    #[tokio::test]
    async fn reads_spool_and_resumes() {
        let mut f = tempfile::NamedTempFile::new().unwrap();
        writeln!(f, "<13>msg one").unwrap();
        writeln!(f, "<13>msg two").unwrap();
        f.flush().unwrap();
        let path = f.path().to_string_lossy().into_owned();

        let mut s = SyslogSpoolSource::new(vec![path.clone()]);
        let src = DiscoveredSource {
            source_type: SourceType::SyslogSpool,
            source_name: path.clone(),
            format: TelemetryFormat::Syslog,
        };
        let reads = s
            .read_batch_candidates(&src, 1, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        // A spool file is a single committable unit, so the Vec is always
        // length 1; assert it rather than indexing blind, so a regression that
        // returns 0 or 2 fails here instead of panicking on the index.
        assert_eq!(reads.len(), 1);
        let r = &reads[0];
        assert_eq!(r.records.len(), 1);
        if let ProgressMarker::SyslogSpool { spool_id, .. } = &r.progress_end {
            assert!(!spool_id.is_empty());
        } else {
            panic!("expected spool marker");
        }
        s.commit_progress(&r.progress_end).await.unwrap();
        let reads2 = s
            .read_batch_candidates(&src, 10, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        assert_eq!(reads2.len(), 1);
        assert_eq!(reads2[0].records.len(), 1);
        assert_eq!(reads2[0].records[0], b"<13>msg two");
    }

    /// A partial trailing line is left alone, and arrives once it is finished
    /// (#101).
    ///
    /// This is not a hypothetical for a spool: rsyslog appends to the file the
    /// engine is reading, so a read landing mid-write sees a line with no
    /// newline on the end of it. Consuming that would emit half a syslog
    /// record as a whole one AND advance the cursor past it, so the other half
    /// would arrive as a second, equally wrong record — a corruption that no
    /// later pass can undo, and one nothing in the suite pinned. `FileSource`
    /// has carried this test since it had the same problem; the spool source
    /// documented the behaviour without ever asserting it.
    #[tokio::test]
    async fn a_partial_trailing_line_waits_until_it_is_finished() {
        let mut f = tempfile::NamedTempFile::new().unwrap();
        write!(f, "<13>complete one\n<13>still being writ").unwrap();
        f.flush().unwrap();
        let path = f.path().to_string_lossy().into_owned();

        let mut s = SyslogSpoolSource::new(vec![path.clone()]);
        let src = DiscoveredSource {
            source_type: SourceType::SyslogSpool,
            source_name: path.clone(),
            format: TelemetryFormat::Syslog,
        };

        let reads = s
            .read_batch_candidates(&src, 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        assert_eq!(reads.len(), 1);
        assert_eq!(
            reads[0].records,
            vec![b"<13>complete one".to_vec()],
            "only the newline-terminated line is a record; the fragment is not \
             a short record, it is half of one"
        );
        s.commit_progress(&reads[0].progress_end).await.unwrap();

        // rsyslog finishes the line.
        {
            let mut fh = std::fs::OpenOptions::new()
                .append(true)
                .open(&path)
                .unwrap();
            writeln!(fh, "ten now").unwrap();
            fh.flush().unwrap();
        }

        let reads2 = s
            .read_batch_candidates(&src, 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        // Asserted rather than indexed blind, matching the sibling test above:
        // a regression returning nothing should fail here with a readable
        // message instead of panicking on the index (review).
        assert_eq!(reads2.len(), 1);
        assert_eq!(
            reads2[0].records,
            vec![b"<13>still being written now".to_vec()],
            "the cursor never advanced past the fragment, so the finished line \
             arrives whole exactly once — not as two halves, and not twice"
        );
    }

    #[tokio::test]
    async fn rejects_an_oversized_spool_record_without_advancing() {
        let mut f = tempfile::NamedTempFile::new().unwrap();
        writeln!(f, "12345678").unwrap(); // nine bytes including newline
        f.flush().unwrap();
        let path = f.path().to_string_lossy().into_owned();
        let source = DiscoveredSource {
            source_type: SourceType::SyslogSpool,
            source_name: path.clone(),
            format: TelemetryFormat::Syslog,
        };
        let mut spool = SyslogSpoolSource::new(vec![path.clone()]);

        let error = spool
            .read_batch_candidates(&source, 10, 8, Duration::ZERO)
            .await
            .unwrap_err();
        assert!(error.to_string().contains("exceeds max_bytes=8"));
        assert_eq!(
            spool.cursors[&path].read_byte, 0,
            "oversized data is not skipped"
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn marker_fingerprints_the_open_spool_descriptor() {
        use std::os::unix::fs::MetadataExt;

        let mut f = tempfile::NamedTempFile::new().unwrap();
        writeln!(f, "<13>old message").unwrap();
        f.flush().unwrap();
        let path = f.path().to_string_lossy().into_owned();
        let expected_inode = std::fs::metadata(&path).unwrap().ino();
        let source = DiscoveredSource {
            source_type: SourceType::SyslogSpool,
            source_name: path.clone(),
            format: TelemetryFormat::Syslog,
        };

        let mut spool = SyslogSpoolSource::new(vec![path]);
        let reads = spool
            .read_batch_candidates(&source, 10, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        let ProgressMarker::SyslogSpool { inode, .. } = reads[0].progress_end else {
            panic!("expected syslog-spool marker");
        };
        assert_eq!(inode, Some(expected_inode));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn replay_rejects_a_rotated_spool() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("spool.log");
        std::fs::write(&path, "old message\n").unwrap();
        let path_string = path.to_string_lossy().into_owned();
        let source = DiscoveredSource {
            source_type: SourceType::SyslogSpool,
            source_name: path_string.clone(),
            format: TelemetryFormat::Syslog,
        };
        let mut spool = SyslogSpoolSource::new(vec![path_string]);
        let reads = spool
            .read_batch_candidates(&source, 10, 1 << 20, Duration::ZERO)
            .await
            .unwrap();

        // Keep both files allocated until the atomic replacement. Removing
        // first lets Linux reuse the freed inode and makes this test flaky.
        let replacement = dir.path().join("replacement.log");
        std::fs::write(&replacement, "new message\n").unwrap();
        std::fs::rename(&replacement, &path).unwrap();
        let error = spool
            .replay_from_marker(&reads[0].progress_start)
            .await
            .unwrap_err();
        assert!(error.to_string().contains("identity changed"));
    }

    /// Two ranges of one spool handed back in one call, in either order,
    /// resume the spool at the LOWER start. Applied in caller order, the
    /// second rewind set the read position: a higher start given last moved
    /// it above the lower range, which was then never read again.
    #[tokio::test]
    async fn two_rewinds_of_one_spool_in_one_call_resume_at_the_lower_start() {
        for lower_first in [true, false] {
            let mut f = tempfile::NamedTempFile::new().unwrap();
            writeln!(f, "first").unwrap();
            writeln!(f, "second").unwrap();
            f.flush().unwrap();
            let path = f.path().to_string_lossy().into_owned();
            let source = DiscoveredSource {
                source_type: SourceType::SyslogSpool,
                source_name: path.clone(),
                format: TelemetryFormat::Syslog,
            };
            let mut spool = SyslogSpoolSource::new(vec![path.clone()]);
            let first = spool
                .read_batch_candidates(&source, 1, 1 << 20, Duration::ZERO)
                .await
                .unwrap();
            let second = spool
                .read_batch_candidates(&source, 1, 1 << 20, Duration::ZERO)
                .await
                .unwrap();
            let (low, high) = (
                first[0].progress_start.clone(),
                second[0].progress_start.clone(),
            );
            let markers = if lower_first {
                [low, high]
            } else {
                [high, low]
            };
            for result in spool.replay_from_markers(&markers).await {
                result.unwrap();
            }
            let again = spool
                .read_batch_candidates(&source, 10, 1 << 20, Duration::ZERO)
                .await
                .unwrap();
            let got: Vec<String> = again
                .iter()
                .flat_map(|r| r.records.iter())
                .map(|r| String::from_utf8_lossy(r).trim_end().to_owned())
                .collect();
            assert_eq!(
                got,
                ["first", "second"],
                "handed back lower first: {lower_first}; the re-read skipped the lower range"
            );
        }
    }

    #[tokio::test]
    async fn replay_rejects_a_truncated_spool() {
        let mut f = tempfile::NamedTempFile::new().unwrap();
        writeln!(f, "first").unwrap();
        writeln!(f, "second").unwrap();
        f.flush().unwrap();
        let path = f.path().to_string_lossy().into_owned();
        let source = DiscoveredSource {
            source_type: SourceType::SyslogSpool,
            source_name: path.clone(),
            format: TelemetryFormat::Syslog,
        };
        let mut spool = SyslogSpoolSource::new(vec![path.clone()]);
        let first = spool
            .read_batch_candidates(&source, 1, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        spool.commit_progress(&first[0].progress_end).await.unwrap();
        let second = spool
            .read_batch_candidates(&source, 1, 1 << 20, Duration::ZERO)
            .await
            .unwrap();

        f.as_file_mut().set_len(0).unwrap();
        let error = spool
            .replay_from_marker(&second[0].progress_start)
            .await
            .unwrap_err();
        assert!(error.to_string().contains("truncated"));
    }

    #[test]
    fn legacy_marker_without_inode_remains_deserializable() {
        let json = r#"{
            "source_type":"syslog_spool",
            "spool_id":"legacy.log",
            "path":"/var/spool/legacy.log",
            "start_byte":10,
            "end_byte":20,
            "received_time_start":null,
            "received_time_end":null
        }"#;
        let marker: ProgressMarker = serde_json::from_str(json).unwrap();
        let ProgressMarker::SyslogSpool { inode, .. } = marker else {
            panic!("expected syslog-spool marker");
        };
        assert_eq!(inode, None);
    }

    /// A range of a spool is handed back at a start whose newest row is of the
    /// content before, which was longer. That row says nothing of the length, as
    /// an old one does not. What is committed of that content does not cover the
    /// range, and the next read begins at byte 0. What is committed of the spool
    /// itself covers it.
    #[tokio::test]
    async fn a_range_of_a_new_spool_is_handed_back_whatever_is_committed_of_the_old_one() {
        for (committed, goes_on, read_from) in [(100, 6, 0), (13, 13, 13)] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("spool.log").display().to_string();
            std::fs::write(&path, "first\nsecond\nthird\n").unwrap();
            let inode = inode_of(&std::fs::metadata(&path).unwrap());
            let source = DiscoveredSource {
                source_type: SourceType::SyslogSpool,
                source_name: path.clone(),
                format: TelemetryFormat::Syslog,
            };
            let spool = || SyslogSpoolSource::new(vec![path.clone()]);
            let mut reader = spool();
            let mut range = None;
            for _ in 0..2 {
                let read = reader
                    .read_batch_candidates(&source, 1, 1 << 20, Duration::ZERO)
                    .await
                    .unwrap()
                    .remove(0);
                range = Some(read.progress_start);
            }
            let range = range.unwrap();

            let mut spool = spool();
            spool.seed_committed_from(&path, committed, inode, Some(0), None);
            spool.replay_from_marker(&range).await.unwrap();
            assert_eq!(spool.read_position(&range), Some(goes_on), "{committed}");
            let read = spool
                .read_batch_candidates(&source, 10, 1 << 20, Duration::ZERO)
                .await
                .unwrap()
                .remove(0);
            let ProgressMarker::SyslogSpool { start_byte, .. } = read.progress_start else {
                panic!("expected syslog-spool marker");
            };
            assert_eq!(start_byte, read_from, "{committed}");
        }
    }

    fn seen(inode: Option<u64>, file_size: u64, mtime: &str) -> SpoolSeen {
        SpoolSeen {
            inode,
            file_size,
            mtime: mtime.to_string(),
            content: None,
            born: None,
        }
    }

    fn caught_up_cursor(at: u64, identity: SpoolSeen) -> SpoolCursor {
        SpoolCursor {
            read_byte: at,
            committed_byte: at,
            seen: Some(identity),
            ..SpoolCursor::default()
        }
    }

    #[test]
    fn a_caught_up_unchanged_spool_is_skippable() {
        let id = seen(Some(7), 100, "2026-08-28T12:00:00+00:00");
        assert!(
            SyslogSpoolSource::can_skip(&caught_up_cursor(100, id.clone()), &id),
            "identical identity with the cursor at its end is the ONE state \
             the skip exists for; refusing it makes the port a no-op"
        );
    }

    #[test]
    fn an_appended_spool_is_not_skippable() {
        let id = seen(Some(7), 100, "2026-08-28T12:00:00+00:00");
        let grown = seen(Some(7), 150, "2026-08-28T12:00:05+00:00");
        assert!(
            !SyslogSpoolSource::can_skip(&caught_up_cursor(100, id), &grown),
            "an appended spool has unread bytes; skipping it is starvation, \
             the exact trap the #99 backoff fell into"
        );
    }

    #[test]
    fn a_rotated_spool_with_the_same_size_is_not_skippable() {
        let id = seen(Some(7), 100, "2026-08-28T12:00:00+00:00");
        let replaced = seen(Some(9), 100, "2026-08-28T12:00:00+00:00");
        assert!(
            !SyslogSpoolSource::can_skip(&caught_up_cursor(100, id), &replaced),
            "a rotation that reused the name at the same size is a different \
             file with 100 unread bytes; a size-keyed skip would never read it"
        );
    }

    /// The new one has the inode number, the size and the mtime of the old one: a
    /// tool that copies the times made it. A time that is not known says nothing.
    #[test]
    fn a_spool_made_at_another_time_is_not_skippable() {
        let at = |second| DateTime::from_timestamp(second, 0);
        let made = |born| SpoolSeen {
            born,
            ..seen(Some(7), 100, "2026-08-28T12:00:00+00:00")
        };
        let skips = |cursor: &SpoolCursor, now| SyslogSpoolSource::can_skip(cursor, &made(now));
        for was in [None, at(5)] {
            let mut cursor = caught_up_cursor(100, made(was));
            for now in [None, at(5), at(6)] {
                let is_other = was.is_some() && now == at(6);
                assert_eq!(skips(&cursor, now), !is_other, "{was:?}, {now:?}");
            }
            cursor.other_births = MAX_OTHER_BIRTHS;
            assert!(skips(&cursor, at(6)), "its times are not looked at");
        }
    }

    #[test]
    fn a_cursor_short_of_the_end_is_not_skippable() {
        let id = seen(Some(7), 100, "2026-08-28T12:00:00+00:00");
        assert!(
            !SyslogSpoolSource::can_skip(&caught_up_cursor(80, id.clone()), &id),
            "a cursor before the end means a partial trailing line is still \
             pending; skipping would leave its completion unread forever"
        );
    }

    #[test]
    fn a_cursor_beyond_the_end_is_not_skippable() {
        let id = seen(Some(7), 100, "2026-08-28T12:00:00+00:00");
        assert!(
            !SyslogSpoolSource::can_skip(&caught_up_cursor(120, id.clone()), &id),
            "a cursor past the file's end is an inconsistency (the file \
             shrank under a read head that had passed the new end), and the \
             right response to an inconsistency is to look, not to skip — \
             this is the `==` vs `>=` review case from #363"
        );
    }

    #[test]
    fn a_spool_whose_mtime_cannot_be_read_is_never_skipped() {
        // The identity records "" when the filesystem cannot report a
        // modified time (#411), and "" matching "" would skip an in-place
        // rewrite that preserved inode and size — indefinitely. Unknown
        // must fall through to a real read, same rule as FileSource.
        let id = seen(Some(7), 100, "");
        assert!(
            !SyslogSpoolSource::can_skip(&caught_up_cursor(100, id.clone()), &id),
            "inode and size agree and the cursor is caught up, but an unknown \
             mtime is not evidence the content is unchanged"
        );
    }

    #[test]
    fn a_spool_never_seen_before_is_never_skipped() {
        let id = seen(Some(7), 0, "2026-08-28T12:00:00+00:00");
        let unseen = SpoolCursor::default();
        assert!(
            !SyslogSpoolSource::can_skip(&unseen, &id),
            "no read has observed this file; skipping on an assumption \
             would make an empty-so-far spool invisible forever"
        );
    }

    /// The no-starvation proof for the skip (#101): a spool that goes cold
    /// and then starts moving again is read on the very next pass, because
    /// the appended byte changes the size and mtime the stat compares
    /// against. A skip that latched — recording an identity it never
    /// refreshes, or never re-statting a file it once skipped — fails here.
    #[tokio::test]
    async fn a_skipped_spool_that_grows_again_is_read_on_the_very_next_pass() {
        let mut f = tempfile::NamedTempFile::new().unwrap();
        writeln!(f, "<13>cold one").unwrap();
        f.flush().unwrap();
        let path = f.path().to_string_lossy().into_owned();
        let src = DiscoveredSource {
            source_type: SourceType::SyslogSpool,
            source_name: path.clone(),
            format: TelemetryFormat::Syslog,
        };

        let mut spool = SyslogSpoolSource::new(vec![path.clone()]);
        let first = spool
            .read_batch_candidates(&src, 10, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        assert_eq!(
            first[0].records.len(),
            1,
            "the warm-up read must consume the line"
        );

        let second = spool
            .read_batch_candidates(&src, 10, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        assert!(
            second[0].records.is_empty(),
            "a caught-up unchanged spool yields nothing, skipped or read"
        );

        writeln!(f, "<13>warm again").unwrap();
        f.flush().unwrap();
        let third = spool
            .read_batch_candidates(&src, 10, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        assert_eq!(
            third[0].records.len(),
            1,
            "the appended line must arrive on the pass after the append; \
             anything later means the skip starved a live spool"
        );
        assert_eq!(third[0].records[0], b"<13>warm again");
    }

    /// The shared pass reports one outcome per source in source order,
    /// however each source got its outcome (#101): a skip must be
    /// indistinguishable from an empty read in the report's shape, and it
    /// must not reorder the sources around it.
    #[tokio::test]
    async fn a_cold_spool_in_a_shared_pass_keeps_its_place_in_the_report() {
        let mut cold = tempfile::NamedTempFile::new().unwrap();
        writeln!(cold, "<13>cold").unwrap();
        cold.flush().unwrap();
        let mut hot = tempfile::NamedTempFile::new().unwrap();
        writeln!(hot, "<13>hot one").unwrap();
        hot.flush().unwrap();
        let cold_path = cold.path().to_string_lossy().into_owned();
        let hot_path = hot.path().to_string_lossy().into_owned();
        let srcs: Vec<DiscoveredSource> = [&cold_path, &hot_path]
            .iter()
            .map(|p| DiscoveredSource {
                source_type: SourceType::SyslogSpool,
                source_name: (*p).clone(),
                format: TelemetryFormat::Syslog,
            })
            .collect();

        let mut spool = SyslogSpoolSource::new(vec![cold_path.clone(), hot_path.clone()]);
        spool
            .read_all_batch_candidates(&srcs, 10, 1 << 20, Duration::ZERO)
            .await
            .unwrap();

        writeln!(hot, "<13>hot two").unwrap();
        hot.flush().unwrap();
        let report = spool
            .read_all_batch_candidates(&srcs, 10, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        assert_eq!(
            report.outcomes.len(),
            2,
            "one outcome per source is the report's contract, and a skipped \
             source must not vanish from it"
        );
        assert_eq!(
            (
                report.outcomes[0].source_index,
                report.outcomes[1].source_index
            ),
            (0, 1),
            "source order is part of the contract; a skip must not push the \
             cold file behind the hot one"
        );
        let cold_reads = report.outcomes[0].result.as_ref().unwrap();
        assert!(
            cold_reads[0].records.is_empty(),
            "the cold spool has nothing new, skipped or read"
        );
        let hot_reads = report.outcomes[1].result.as_ref().unwrap();
        assert_eq!(
            hot_reads[0].records.len(),
            1,
            "the hot spool's append must arrive in the same pass that \
             skipped its cold neighbour"
        );
        assert_eq!(hot_reads[0].records[0], b"<13>hot two");
    }

    // ---- rotation and truncation (#558) -------------------------------------

    fn spool_source(path: &str) -> DiscoveredSource {
        DiscoveredSource {
            source_type: SourceType::SyslogSpool,
            source_name: path.to_string(),
            format: TelemetryFormat::Syslog,
        }
    }

    /// Review of #564, for the spool: a LEGACY recovered marker (no inode)
    /// that restarts the head below the seed must keep the inode the spool
    /// had, or a rotation to a longer spool goes unseen and its first lines
    /// are skipped.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_legacy_recovered_commit_keeps_the_spool_inode_so_a_rotation_is_still_seen() {
        use std::os::unix::fs::MetadataExt;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("spool.log").to_string_lossy().into_owned();
        let old: String = (0..12).map(|i| format!("old-{i:02}\n")).collect(); // 84 bytes
        std::fs::write(&path, &old).unwrap();
        let inode = std::fs::metadata(&path).unwrap().ino();

        let mut spool = SyslogSpoolSource::new(vec![path.clone()]);
        spool.seed_committed_from(&path, 60, Some(inode), None, None);
        let recovered = ProgressMarker::SyslogSpool {
            spool_id: SyslogSpoolSource::spool_id(&path),
            path: path.clone(),
            inode: None,
            start_byte: 0,
            end_byte: 21,
            received_time_start: None,
            received_time_end: None,
            file_size: None,
            content_fingerprint: None,
            born: None,
        };
        spool.commit_progress(&recovered).await.unwrap();

        std::fs::rename(&path, format!("{path}.1")).unwrap();
        let fresh: String = (0..12).map(|i| format!("new-{i:02}\n")).collect();
        std::fs::write(&path, &fresh).unwrap();

        let after = spool
            .read_batch_candidates(&spool_source(&path), 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        assert_eq!(
            after[0].records.first().map(Vec::as_slice),
            Some(b"new-00".as_slice()),
            "the rotated spool must be read from byte 0"
        );
        assert_eq!(after[0].records.len(), 12);
    }

    /// The new spool is longer than the old read position — the case that used
    /// to skip its first bytes without a word.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_rotated_spool_is_read_from_byte_zero_even_when_it_outgrows_the_old_position() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("spool.log").to_string_lossy().into_owned();
        std::fs::write(&path, "old one\nold two\n").unwrap();
        let mut spool = SyslogSpoolSource::new(vec![path.clone()]);
        let first = spool
            .read_batch_candidates(&spool_source(&path), 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        spool.commit_progress(&first[0].progress_end).await.unwrap();

        std::fs::rename(&path, format!("{path}.1")).unwrap();
        let fresh: String = (0..40).map(|i| format!("new message {i}\n")).collect();
        std::fs::write(&path, &fresh).unwrap();

        let after = spool
            .read_batch_candidates(&spool_source(&path), 1000, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        assert_eq!(
            after[0].records.len(),
            40,
            "every line, not the tail after the old offset"
        );
        let ProgressMarker::SyslogSpool { start_byte, .. } = after[0].progress_start else {
            panic!("a spool marker");
        };
        assert_eq!(start_byte, 0);
    }

    #[tokio::test]
    async fn a_truncated_spool_is_read_from_byte_zero_and_a_late_commit_cannot_skip_its_appends() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("spool.log").to_string_lossy().into_owned();
        std::fs::write(&path, "one\ntwo\nthree\n").unwrap(); // 14 bytes
        let mut spool = SyslogSpoolSource::new(vec![path.clone()]);
        let old = spool
            .read_batch_candidates(&spool_source(&path), 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        let old_end = old[0].progress_end.clone();

        std::fs::OpenOptions::new()
            .write(true)
            .truncate(true)
            .open(&path)
            .unwrap()
            .write_all(b"zz\n")
            .unwrap();
        let fresh = spool
            .read_batch_candidates(&spool_source(&path), 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        assert_eq!(fresh[0].records, vec![b"zz".to_vec()]);

        // The batch read before the truncation commits late: its offset (14)
        // is beyond the new spool, so the cursor must stay put.
        spool.commit_progress(&old_end).await.unwrap();
        assert_eq!(spool.cursors[&path].read_byte, 3);
        std::fs::OpenOptions::new()
            .append(true)
            .open(&path)
            .unwrap()
            .write_all(b"yy\n")
            .unwrap();
        let next = spool
            .read_batch_candidates(&spool_source(&path), 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        assert_eq!(next[0].records, vec![b"yy".to_vec()]);
    }

    /// The same pre-truncation commit, but the spool has regrown past the old
    /// range's end before it lands: by inode and length it looks current (see
    /// `FileSource`'s test of the same shape; review of #564).
    #[tokio::test]
    async fn a_pre_truncation_commit_cannot_move_the_cursor_after_the_spool_regrows() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("spool.log").to_string_lossy().into_owned();
        std::fs::write(&path, "one\ntwo\nthree\n").unwrap(); // 14 bytes
        let mut spool = SyslogSpoolSource::new(vec![path.clone()]);
        let old = spool
            .read_batch_candidates(&spool_source(&path), 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        let old_end = old[0].progress_end.clone();

        std::fs::write(&path, "zz\n").unwrap();
        let fresh = spool
            .read_batch_candidates(&spool_source(&path), 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        assert_eq!(fresh[0].records, vec![b"zz".to_vec()]);

        // Regrown to 20 bytes, past the old range's end (14).
        std::fs::OpenOptions::new()
            .append(true)
            .open(&path)
            .unwrap()
            .write_all(b"aa\nbb\ncc\ndd\nee\nff\n")
            .unwrap();
        spool.commit_progress(&old_end).await.unwrap();
        assert_eq!(
            spool.cursors[&path].read_byte, 3,
            "the stale commit must leave the cursor where the restart put it"
        );
    }

    /// A place that cannot be read (a bad sector) does not keep back the lines
    /// before it: they are returned, the next read reports the error, and once
    /// the place reads again nothing is missing or read twice.
    #[tokio::test]
    async fn the_lines_before_an_unreadable_place_are_read() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("app.log").to_string_lossy().into_owned();
        std::fs::write(&path, "one\ntwo\nthree\n").unwrap();
        let mut source = SyslogSpoolSource::new(vec![path.clone()]);
        continuity::UNREADABLE_FROM
            .lock()
            .unwrap()
            .push((path.clone(), 8));
        let lines = |reads: Vec<ReadResult>| -> Vec<Vec<u8>> {
            reads.into_iter().flat_map(|read| read.records).collect()
        };
        let good = source
            .read_batch_candidates(&spool_source(&path), 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        assert_eq!(lines(good), [b"one".to_vec(), b"two".to_vec()]);
        for _ in 0..2 {
            let error = source
                .read_batch_candidates(&spool_source(&path), 100, 1 << 20, Duration::ZERO)
                .await
                .unwrap_err();
            assert!(error.to_string().contains("Input/output error"), "{error}");
        }
        continuity::UNREADABLE_FROM
            .lock()
            .unwrap()
            .retain(|(p, _)| *p != path);
        let rest = source
            .read_batch_candidates(&spool_source(&path), 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        assert_eq!(lines(rest), [b"three".to_vec()]);
    }

    /// A file whose mtime no date can hold is read like any other. It used to
    /// panic the engine. On tmpfs, which keeps such a time; ext4 does not.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn a_file_with_an_absurd_mtime_is_read() {
        let absurd = Duration::from_secs(1_770_000_000_000_000);
        let at = std::time::SystemTime::UNIX_EPOCH + absurd;
        let dir = tempfile::tempdir_in("/dev/shm").unwrap();
        let path = dir.path().join("app.log").to_string_lossy().into_owned();
        std::fs::write(&path, "one\n").unwrap();
        let file = std::fs::File::options().write(true).open(&path).unwrap();
        file.set_modified(at).unwrap();
        assert_eq!(file.metadata().unwrap().modified().unwrap(), at);
        let mut source = SyslogSpoolSource::new(vec![path.clone()]);
        let read = source
            .read_batch_candidates(&spool_source(&path), 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        assert_eq!(read[0].records, [b"one".to_vec()]);
        source.commit_progress(&read[0].progress_end).await.unwrap();
        let again = source
            .read_batch_candidates(&spool_source(&path), 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        assert!(again.iter().all(|read| read.records.is_empty()));
    }

    /// The spool twin of the file test (review of #564): a truncation found
    /// by a read that then fails still restarts the cursor.
    #[tokio::test]
    async fn a_truncation_found_by_a_read_that_then_fails_still_restarts_the_cursor() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("spool.log").to_string_lossy().into_owned();
        std::fs::write(&path, "one\ntwo\nthree\n").unwrap(); // 14 bytes
        let mut spool = SyslogSpoolSource::new(vec![path.clone()]);
        let old = spool
            .read_batch_candidates(&spool_source(&path), 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        let old_end = old[0].progress_end.clone();

        std::fs::write(&path, "xxxxxxxxxx\n").unwrap(); // 11 bytes, over budget
        assert!(spool
            .read_batch_candidates(&spool_source(&path), 100, 5, Duration::ZERO)
            .await
            .is_err());

        std::fs::write(&path, "aa\nbb\ncc\ndd\nee\nff\n").unwrap(); // 18 > 14
        spool.commit_progress(&old_end).await.unwrap();
        let next = spool
            .read_batch_candidates(&spool_source(&path), 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        assert_eq!(
            next[0].records.len(),
            6,
            "the new content is read from byte 0, not from the old offset 14"
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn a_seed_resumes_the_same_spool_and_restarts_a_replaced_one() {
        use std::os::unix::fs::MetadataExt;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("spool.log").to_string_lossy().into_owned();
        std::fs::write(&path, "one\ntwo\nthree\n").unwrap();
        let inode = std::fs::metadata(&path).unwrap().ino();

        let mut same = SyslogSpoolSource::new(vec![path.clone()]);
        same.seed_committed_from(&path, 8, Some(inode), None, None);
        let got = same
            .read_batch_candidates(&spool_source(&path), 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        assert_eq!(got[0].records, vec![b"three".to_vec()]);

        let mut replaced = SyslogSpoolSource::new(vec![path.clone()]);
        replaced.seed_committed_from(&path, 8, Some(inode + 1_000_000), None, None);
        let got = replaced
            .read_batch_candidates(&spool_source(&path), 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        assert_eq!(
            got[0].records.len(),
            3,
            "the replaced spool is read from byte 0"
        );
    }
    /// See `FileSource`'s test of the same name: the cursor's position belongs
    /// to the spool it was validated against (review of #563).
    #[cfg(unix)]
    #[tokio::test]
    async fn a_read_position_is_only_reported_for_the_spool_the_cursor_is_in() {
        use std::os::unix::fs::MetadataExt;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("spool.log").to_string_lossy().into_owned();
        std::fs::write(&path, "aaa\nbbb\nccc\n").unwrap();
        let inode = std::fs::metadata(&path).unwrap().ino();
        let marker = |inode: Option<u64>| ProgressMarker::SyslogSpool {
            spool_id: "s".into(),
            path: path.clone(),
            inode,
            start_byte: 4,
            end_byte: 8,
            received_time_start: None,
            received_time_end: None,
            file_size: None,
            content_fingerprint: None,
            born: None,
        };
        let mut spool = SyslogSpoolSource::new(vec![path.clone()]);
        assert_eq!(spool.read_position(&marker(Some(inode))), None);
        assert_eq!(read_on(&mut spool, &path).await[0].records.len(), 3);
        spool
            .replay_from_marker(&marker(Some(inode)))
            .await
            .unwrap();
        assert_eq!(spool.read_position(&marker(Some(inode))), Some(4));
        assert_eq!(spool.read_position(&marker(Some(inode + 1))), None);
        assert_eq!(spool.read_position(&marker(None)), Some(4));
        // A rejected replay (a different file at the path) leaves no identity.
        let mut fresh = SyslogSpoolSource::new(vec![path.clone()]);
        assert!(fresh
            .replay_from_marker(&marker(Some(inode + 1)))
            .await
            .is_err());
        assert_eq!(fresh.read_position(&marker(Some(inode + 1))), None);
    }

    /// See `FileSource`'s test of the same name. The next spool at the path is
    /// read up to the byte that the old one was put back to, or its read fails and
    /// the cursor is at byte 0: neither is a position in the old one.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_rewind_does_not_speak_for_the_next_spool_at_the_path() {
        use std::os::unix::fs::MetadataExt;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("spool.log").to_string_lossy().into_owned();
        let inode = || std::fs::metadata(&path).unwrap().ino();
        for (start_byte, the_read_fails) in [(4, false), (0, true)] {
            std::fs::write(&path, "aaa\nbbb\nccc\n").unwrap();
            let marker = |inode: u64| ProgressMarker::SyslogSpool {
                spool_id: "s".into(),
                path: path.clone(),
                inode: Some(inode),
                start_byte,
                end_byte: 8,
                received_time_start: None,
                received_time_end: None,
                file_size: None,
                content_fingerprint: None,
                born: None,
            };
            let mut spool = SyslogSpoolSource::new(vec![path.clone()]);
            let source = spool_source(&path);
            let read = spool.read_batch_candidates(&source, 100, 1 << 20, Duration::ZERO);
            assert_eq!(read.await.unwrap()[0].records.len(), 3);
            let old = inode();
            spool.replay_from_marker(&marker(old)).await.unwrap();
            let at = i128::from(start_byte);
            assert_eq!(spool.read_position(&marker(old)), Some(at), "the control");

            // The old one stays, so that its inode number is not given again.
            std::fs::rename(&path, dir.path().join(format!("old-{start_byte}"))).unwrap();
            std::fs::write(&path, "new\n").unwrap();
            let new = inode();
            if the_read_fails {
                let seen = SpoolSeen {
                    inode: Some(new),
                    file_size: 4,
                    mtime: String::new(),
                    content: None,
                    born: None,
                };
                let why = Discontinuity::Rotated { from: old, to: new };
                let failed = SpoolReadError {
                    error: VtopError::Source("the read failed".into()),
                    restart: Some(Box::new((why, seen))),
                };
                spool.apply_failed_read(&path, failed);
            } else {
                let read = spool.read_batch_candidates(&source, 100, 1 << 20, Duration::ZERO);
                assert_eq!(read.await.unwrap()[0].records, vec![b"new".to_vec()]);
            }
            assert_eq!(spool.read_position(&marker(old)), None, "{start_byte}");
            assert_eq!(spool.read_position(&marker(new)), Some(at), "{start_byte}");
        }
    }

    // ---- replacement at the same inode (#578) -------------------------------

    fn spool_lines(reads: &[ReadResult]) -> Vec<String> {
        reads
            .iter()
            .flat_map(|read| &read.records)
            .map(|record| String::from_utf8_lossy(record).into_owned())
            .collect()
    }

    /// #578, for the spool: rewritten at the same inode and already as long
    /// as the old read position when next read, a spool agrees with the old
    /// one by inode and length, and was resumed at the old offset.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_same_inode_replacement_that_is_no_shorter_is_read_from_byte_zero() {
        use std::os::unix::fs::MetadataExt;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("spool.log").to_string_lossy().into_owned();
        std::fs::write(&path, "<13>old one\n<13>old two\n").unwrap(); // 24 bytes
        let inode = std::fs::metadata(&path).unwrap().ino();
        let mut spool = SyslogSpoolSource::new(vec![path.clone()]);
        let first = spool
            .read_batch_candidates(&spool_source(&path), 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        assert_eq!(spool_lines(&first), ["<13>old one", "<13>old two"]);

        std::fs::write(&path, "<13>NEW one\n<13>NEW two\n<13>NEW three\n").unwrap();
        assert_eq!(
            std::fs::metadata(&path).unwrap().ino(),
            inode,
            "the case under test keeps the inode"
        );
        let next = spool
            .read_batch_candidates(&spool_source(&path), 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        assert_eq!(
            spool_lines(&next),
            ["<13>NEW one", "<13>NEW two", "<13>NEW three"],
            "the replacement must be read from byte 0, not resumed at the old spool's \
             offset 24 (which hands out only its third line)"
        );
    }

    /// #578: a spool marker records the length and the fingerprint the read
    /// saw - what the coverage audit needs to split a spool's contents at one
    /// inode - and a seed from it catches a spool truncated or replaced at
    /// the same inode while the engine was down, even when it is now longer
    /// than the committed offset.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_spool_marker_records_size_and_content_and_a_seed_uses_them() {
        use std::os::unix::fs::MetadataExt;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("spool.log").to_string_lossy().into_owned();
        std::fs::write(&path, "<13>old one\n<13>old two\n").unwrap();
        let inode = std::fs::metadata(&path).unwrap().ino();
        let mut spool = SyslogSpoolSource::new(vec![path.clone()]);
        let read = spool
            .read_batch_candidates(&spool_source(&path), 1, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        let ProgressMarker::SyslogSpool {
            file_size,
            content_fingerprint,
            end_byte,
            ..
        } = read[0].progress_end.clone()
        else {
            panic!("a spool marker");
        };
        assert_eq!(file_size, Some(24));
        assert_eq!(
            content_fingerprint,
            ContentFingerprint::of(b"<13>old one\n<13>old two\n")
        );
        assert_eq!(end_byte, 12, "a bounded read: one line of two");

        // Replaced at the same inode while the engine was down: longer than
        // the offset (12) AND than the length the batch saw (24).
        std::fs::write(&path, "<13>NEW one\n<13>NEW two\n<13>NEW three\n").unwrap();
        let mut seeded = SyslogSpoolSource::new(vec![path.clone()]);
        seeded.seed_committed_from(&path, end_byte, Some(inode), file_size, content_fingerprint);
        let reads = seeded
            .read_batch_candidates(&spool_source(&path), 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        assert_eq!(
            spool_lines(&reads),
            ["<13>NEW one", "<13>NEW two", "<13>NEW three"]
        );

        // Truncated and regrown past the offset but not past what the batch
        // saw: the recorded size catches it, as it does for a file.
        std::fs::write(&path, "<13>xx one\n<13>x\n").unwrap(); // 17 bytes
        let mut seeded = SyslogSpoolSource::new(vec![path.clone()]);
        seeded.seed_committed_from(&path, 12, Some(inode), Some(24), None);
        let reads = seeded
            .read_batch_candidates(&spool_source(&path), 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        assert_eq!(spool_lines(&reads), ["<13>xx one", "<13>x"]);
    }

    /// A batch read before an in-place replacement commits after it: the
    /// ledger row commits, but the cursor must not move to an offset in
    /// content it never read, and the range is never replayed into it.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_range_from_before_a_same_inode_replacement_neither_commits_the_cursor_nor_replays() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("spool.log").to_string_lossy().into_owned();
        std::fs::write(&path, "<13>old one\n<13>old two\n").unwrap();
        let mut spool = SyslogSpoolSource::new(vec![path.clone()]);
        let read = spool
            .read_batch_candidates(&spool_source(&path), 1, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        std::fs::write(&path, "<13>NEW one\n<13>NEW two\n<13>NEW three\n").unwrap();

        let err = spool
            .replay_from_marker(&read[0].progress_start)
            .await
            .unwrap_err()
            .to_string();
        assert!(err.contains("replaced at the same inode"), "{err}");

        // Simulate a restart: no in-process record of the range, so only the
        // file at the path can judge the commit.
        let mut restarted = SyslogSpoolSource::new(vec![path.clone()]);
        restarted
            .commit_progress(&read[0].progress_end)
            .await
            .unwrap();
        let reads = restarted
            .read_batch_candidates(&spool_source(&path), 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        assert_eq!(
            spool_lines(&reads),
            ["<13>NEW one", "<13>NEW two", "<13>NEW three"],
            "the old range's end must not become the replacement's read position"
        );
    }

    /// Review of #578 (Codex), for the spool: see the file source's
    /// `a_recovered_commit_at_or_above_the_seed_adopts_the_replacements_fingerprint`.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_recovered_commit_at_or_above_the_seed_adopts_the_replacements_fingerprint() {
        use std::os::unix::fs::MetadataExt;
        let a = "<13>old one\n<13>old two\n"; // 24 bytes
        let b = "<13>NEW one\n<13>NEW two\n<13>NEW three\n"; // lines end at 12, 24, 38
        for end in [24u64, 38] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("spool.log").to_string_lossy().into_owned();
            std::fs::write(&path, b).unwrap();
            let inode = std::fs::metadata(&path).unwrap().ino();
            let mut spool = SyslogSpoolSource::new(vec![path.clone()]);
            spool.seed_committed_from(
                &path,
                24,
                Some(inode),
                Some(24),
                ContentFingerprint::of(a.as_bytes()),
            );
            let recovered = ProgressMarker::SyslogSpool {
                spool_id: "spool.log".into(),
                path: path.clone(),
                inode: Some(inode),
                start_byte: 0,
                end_byte: end,
                received_time_start: None,
                received_time_end: None,
                file_size: Some(b.len() as u64),
                content_fingerprint: ContentFingerprint::of(b.as_bytes()),
                born: None,
            };
            spool.commit_progress(&recovered).await.unwrap();
            std::fs::OpenOptions::new()
                .append(true)
                .open(&path)
                .unwrap()
                .write_all(b"<13>NEW four\n")
                .unwrap();
            let reads = spool
                .read_batch_candidates(&spool_source(&path), 100, 1 << 20, Duration::ZERO)
                .await
                .unwrap();
            let expected: &[&str] = if end == 24 {
                &["<13>NEW three", "<13>NEW four"]
            } else {
                &["<13>NEW four"]
            };
            assert_eq!(
                spool_lines(&reads),
                expected,
                "recovered end {end}: B's committed prefix [0,{end}) must not be read again"
            );
        }
    }

    /// Review of #578 (cubic), for the spool: see the file source's
    /// `a_legacy_recovered_commit_after_a_rotation_keeps_the_seeds_inode`.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_legacy_recovered_commit_after_a_rotation_keeps_the_seeds_inode() {
        use std::os::unix::fs::MetadataExt;
        for (seed, end) in [(12u64, 36u64), (36, 12)] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("spool.log").to_string_lossy().into_owned();
            let old: String = (0..8).map(|i| format!("<13>old-{i:02}\n")).collect(); // 12 bytes each
            std::fs::write(&path, &old).unwrap();
            let inode = std::fs::metadata(&path).unwrap().ino();
            let mut spool = SyslogSpoolSource::new(vec![path.clone()]);
            spool.seed_committed_from(&path, seed, Some(inode), None, None);

            std::fs::rename(&path, format!("{path}.1")).unwrap();
            let fresh: String = (0..8).map(|i| format!("<13>new-{i:02}\n")).collect();
            std::fs::write(&path, &fresh).unwrap();
            let recovered = ProgressMarker::SyslogSpool {
                spool_id: "spool.log".into(),
                path: path.clone(),
                inode: None,
                start_byte: 0,
                end_byte: end,
                received_time_start: None,
                received_time_end: None,
                file_size: None,
                content_fingerprint: None,
                born: None,
            };
            spool.commit_progress(&recovered).await.unwrap();

            let next = spool
                .read_batch_candidates(&spool_source(&path), 100, 1 << 20, Duration::ZERO)
                .await
                .unwrap();
            assert_eq!(
                spool_lines(&next).first().map(String::as_str),
                Some("<13>new-00"),
                "seed {seed}, recovered end {end}: the rotated-in spool must be read from \
                 byte 0, not resumed at {end}"
            );
            assert_eq!(next[0].records.len(), 8);
        }
    }

    // ---- a new spool with the inode number and the first page of the old one ---

    /// `n` lines of 13 bytes. The first page of 400 ends in line 315; from line
    /// 350 on they have `mark`.
    fn long_spool(n: usize, mark: char) -> String {
        let mark = |i| if i < 350 { 'l' } else { mark };
        (0..n)
            .map(|i| format!("<13>{}-{i:06}\n", mark(i)))
            .collect()
    }

    /// As if the spool the cursor saw had been made an hour before the one that is
    /// there: which inode number a new file gets is not up to a test.
    fn saw_an_older_one(spool: &mut SyslogSpoolSource, path: &str) {
        let cursor = spool.cursors.get_mut(path).unwrap();
        let seen = cursor.seen.as_mut().unwrap();
        let born = seen.born.expect("the file system keeps birth times");
        seen.born = Some(born - chrono::Duration::hours(1));
    }

    fn older(marker: &ProgressMarker) -> ProgressMarker {
        let born = marker.born().and_then(recorded_ctime).unwrap();
        let older = born - chrono::Duration::hours(1);
        marker.clone().with_born(Some(older.to_rfc3339()))
    }

    async fn read_on(spool: &mut SyslogSpoolSource, path: &str) -> Vec<ReadResult> {
        spool
            .read_batch_candidates(&spool_source(path), 10_000, 1 << 20, Duration::ZERO)
            .await
            .unwrap()
    }

    fn seed(spool: &mut SyslogSpoolSource, end: &ProgressMarker) {
        let ProgressMarker::SyslogSpool {
            path,
            inode,
            end_byte,
            file_size,
            content_fingerprint,
            ..
        } = end
        else {
            panic!("a spool marker");
        };
        let page = content_fingerprint.clone();
        spool.seed_committed_from(path, *end_byte, *inode, *file_size, page);
        spool.seed_birth(path, end.born().and_then(recorded_ctime));
    }

    /// A batch of what the spool held before fails once the spool was written over and
    /// read from its start. Its range begins above what was read of the new content,
    /// and the spool has grown over that since. The lines between are read.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_range_handed_back_does_not_take_the_position_on() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("spool.log").to_string_lossy().into_owned();
        std::fs::write(&path, long_spool(400, 'a')).unwrap();
        let mut spool = SyslogSpoolSource::new(vec![path.clone()]);
        read_on(&mut spool, &path).await;
        append(&path, "<13>the last batch\n");
        let last = read_on(&mut spool, &path).await.remove(0);
        assert_eq!(spool.read_position(&last.progress_start), Some(5_219));

        std::fs::write(&path, long_spool(360, 'b')).unwrap();
        assert_eq!(read_on(&mut spool, &path).await[0].records.len(), 360);
        append(&path, &long_spool(450, 'b')[360 * 13..]);
        let start = &last.progress_start;
        spool.replay_from_marker(start).await.unwrap();
        assert_eq!(spool.read_position(start), Some(360 * 13));
        assert_eq!(read_on(&mut spool, &path).await[0].records.len(), 90);

        // Below the position it goes back, as always.
        spool.replay_from_marker(start).await.unwrap();
        assert_eq!(spool.read_position(start), Some(5_200));
        assert_eq!(read_on(&mut spool, &path).await[0].records.len(), 50);
    }

    /// The spool is replaced by one with its inode number, its first page and its
    /// length, or a longer one. That it was made at another time is all that tells
    /// them apart. It was read on at the old position, and its lines between the
    /// first page and there were in no batch.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_spool_made_at_another_time_is_read_from_byte_zero() {
        #[derive(Clone, Copy, Debug, PartialEq)]
        enum How {
            Read,
            Pass,
            Seeded,
        }
        #[derive(Clone, Copy, Debug, PartialEq)]
        enum Born {
            Later,
            Same,
            NotKnown,
        }
        let dir = tempfile::tempdir().unwrap();
        for how in [How::Read, How::Pass, How::Seeded] {
            for born in [Born::Later, Born::Same, Born::NotKnown] {
                for lines in [400, 403] {
                    let case = format!("{how:?}, {born:?}, {lines}");
                    let path = dir.path().join(format!("{case}.log"));
                    let path = path.to_string_lossy().into_owned();
                    std::fs::write(&path, long_spool(400, 'a')).unwrap();
                    let mut spool = SyslogSpoolSource::new(vec![path.clone()]);
                    let first = read_on(&mut spool, &path).await;
                    assert_eq!(spool_lines(&first).len(), 400, "{case}");
                    if how == How::Seeded {
                        spool = SyslogSpoolSource::new(vec![path.clone()]);
                        seed(&mut spool, &first[0].progress_end);
                    } else {
                        spool.commit_progress(&first[0].progress_end).await.unwrap();
                    }

                    // Another mtime, so that no pass skips it.
                    std::thread::sleep(Duration::from_millis(20));
                    std::fs::write(&path, long_spool(lines, 'b')).unwrap();
                    if born != Born::Same {
                        saw_an_older_one(&mut spool, &path);
                    }
                    NO_BIRTH_TIME.set(born == Born::NotKnown);
                    let next = if how == How::Pass {
                        let mut report =
                            pass(&mut spool, std::slice::from_ref(&path), None, 1 << 20).await;
                        report.outcomes.remove(0).result.unwrap()
                    } else {
                        read_on(&mut spool, &path).await
                    };
                    // Appended to, it is the same spool.
                    append(&path, "<13>one more\n");
                    let last = read_on(&mut spool, &path).await;
                    NO_BIRTH_TIME.set(false);

                    let all = long_spool(lines, 'b');
                    let all: Vec<&str> = all.lines().collect();
                    // Without the times the last line tells, which a start has not.
                    let from = match (born, how) {
                        (Born::Later, _) | (Born::NotKnown, How::Read | How::Pass) => 0,
                        _ => 400,
                    };
                    assert_eq!(spool_lines(&next), all[from..], "{case}");
                    assert_eq!(spool_lines(&last), ["<13>one more"], "{case}");
                    if born == Born::Later {
                        let start = &next[0].progress_start;
                        assert_eq!(start.born(), next[0].progress_end.born(), "{case}");
                        assert_eq!(start.born(), first[0].progress_end.born(), "{case}");
                    }
                }
            }
        }
    }

    /// A new spool that differs from the one that was read in nothing but when it was
    /// made is read, though no pass would open it for its size or its mtime. One that
    /// is the same is not. The musl builds took the first for the second.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_new_spool_of_the_same_size_and_mtime_is_not_skipped() {
        let dir = tempfile::tempdir().unwrap();
        for in_a_pass in [false, true] {
            let path = dir.path().join(format!("{in_a_pass}.log"));
            let path = path.to_string_lossy().into_owned();
            std::fs::write(&path, long_spool(400, 'a')).unwrap();
            let mut spool = SyslogSpoolSource::new(vec![path.clone()]);
            let first = read_on(&mut spool, &path).await;
            spool.commit_progress(&first[0].progress_end).await.unwrap();
            for is_new in [false, true] {
                if is_new {
                    saw_an_older_one(&mut spool, &path);
                }
                let now = SyslogSpoolSource::stat_identity(&path).unwrap();
                let is_skipped = SyslogSpoolSource::can_skip(&spool.cursors[&path], &now);
                assert_eq!(is_skipped, !is_new, "{in_a_pass}");
                let next = if in_a_pass {
                    let paths = std::slice::from_ref(&path);
                    let mut report = pass(&mut spool, paths, None, 1 << 20).await;
                    report.outcomes.remove(0).result.unwrap()
                } else {
                    read_on(&mut spool, &path).await
                };
                let lines = if is_new { 400 } else { 0 };
                assert_eq!(spool_lines(&next).len(), lines, "{in_a_pass}, {is_new}");
            }
        }
    }

    /// A batch of the old spool that is committed once the new one is there does
    /// not move the position in it, and neither it nor its position is taken for
    /// one of the new spool. A failed range of it is not read from the new one.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_range_of_a_spool_made_at_another_time_is_not_one_of_this() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("spool.log").to_string_lossy().into_owned();
        std::fs::write(&path, long_spool(400, 'b')).unwrap();
        let mut spool = SyslogSpoolSource::new(vec![path.clone()]);
        let read = read_on(&mut spool, &path).await;
        let (start, end) = (&read[0].progress_start, &read[0].progress_end);
        let old = (older(start), older(end));

        assert_eq!(spool.read_position(end), Some(5_200));
        assert_eq!(spool.read_position(&old.1), None);
        assert!(matches!(
            spool.reach_range(start, end).await,
            Some(Reached::Same(_))
        ));
        for half in [(&old.0, &old.1), (start, &old.1)] {
            let reached = spool.reach_range(half.0, half.1).await;
            assert!(
                matches!(reached, Some(Reached::Other { .. })),
                "{reached:?}"
            );
        }
        // Where the times are worth nothing they show nothing here either.
        spool.cursors.get_mut(&path).unwrap().other_births = MAX_OTHER_BIRTHS;
        assert!(matches!(
            spool.reach_range(&old.0, &old.1).await,
            Some(Reached::Same(_))
        ));
        spool.cursors.get_mut(&path).unwrap().other_births = 0;
        let err = spool.replay_from_marker(&old.0).await.unwrap_err();
        let text = "made at another time than the spool this range was read from";
        assert!(err.to_string().contains(text), "{err}");
        spool.replay_from_marker(start).await.unwrap();
        assert_eq!(spool.read_position(end), Some(0), "handed back");
        read_on(&mut spool, &path).await;
        spool.commit_progress(end).await.unwrap();
        assert_eq!(spool.committed_through(end), Some(5_200));
        assert_eq!(spool.committed_through(&old.1), None);

        // At a start, with no position of the path in the ledger.
        for (marker, lines) in [(&old.1, 400), (end, 0)] {
            let mut spool = SyslogSpoolSource::new(vec![path.clone()]);
            spool.commit_progress(marker).await.unwrap();
            let read = read_on(&mut spool, &path).await;
            assert_eq!(spool_lines(&read).len(), lines, "{marker:?}");
        }
        // At a start whose position is of the new one: it is not read once more.
        let mut spool = SyslogSpoolSource::new(vec![path.clone()]);
        seed(&mut spool, end);
        spool.commit_progress(&old.1).await.unwrap();
        assert_eq!(spool_lines(&read_on(&mut spool, &path).await).len(), 0);
    }

    /// The position a start finds in the ledger is of the old spool, and a batch of
    /// the new one is still to be committed or to be read again.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_batch_of_the_new_spool_is_recovered_over_a_seed_of_the_old_one() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("spool.log").to_string_lossy().into_owned();
        std::fs::write(&path, long_spool(400, 'b')).unwrap();
        let mut spool = SyslogSpoolSource::new(vec![path.clone()]);
        let read = read_on(&mut spool, &path).await;
        let (start, end) = (&read[0].progress_start, &read[0].progress_end);
        for commits in [true, false] {
            let mut spool = SyslogSpoolSource::new(vec![path.clone()]);
            seed(&mut spool, &older(end));
            if commits {
                spool.commit_progress(end).await.unwrap();
            } else {
                spool.replay_from_marker(start).await.unwrap();
                assert_eq!(spool.read_position(end), Some(0));
            }
            append(&path, "<13>one more\n");
            let lines = spool_lines(&read_on(&mut spool, &path).await);
            assert_eq!(lines.last().unwrap(), "<13>one more");
            let new = if commits { 1 } else { 402 };
            assert_eq!(lines.len(), new, "commits: {commits}");
        }
    }

    /// Spools that are written once and replaced, each with a pass that finds
    /// nothing to read. The last line shows that they are others, so their times are
    /// still looked at, however many there are.
    #[cfg(unix)]
    #[tokio::test]
    async fn every_one_of_many_new_spools_is_read_from_its_start() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("spool.log").to_string_lossy().into_owned();
        let mut spool = SyslogSpoolSource::new(vec![path.clone()]);
        for (nth, mark) in ('a'..='h').enumerate() {
            // Another mtime, so that no pass skips it.
            std::thread::sleep(Duration::from_millis(20));
            std::fs::write(&path, long_spool(400, mark)).unwrap();
            if nth > 0 {
                saw_an_older_one(&mut spool, &path);
            }
            let lines = spool_lines(&read_on(&mut spool, &path).await);
            let all = long_spool(400, mark);
            assert_eq!(lines, all.lines().collect::<Vec<_>>(), "spool {nth}");
            assert_eq!(spool_lines(&read_on(&mut spool, &path).await).len(), 0);
            assert!(spool.cursors[&path].trusts_births(), "spool {nth}");
        }
    }

    /// The last line is compared where it was read, whatever its length: the same
    /// one says nothing, and another one shows another spool.
    #[cfg(unix)]
    #[tokio::test]
    async fn the_last_line_of_any_length_tells_a_new_spool() {
        const PAGE: usize = ContentFingerprint::MAX_LEN;
        for len in [1, PAGE - 1, PAGE, PAGE + 1, 3 * PAGE] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("spool.log").to_string_lossy().into_owned();
            let with_line = |byte: &str| format!("{}{}\n", long_spool(350, 'l'), byte.repeat(len));
            std::fs::write(&path, with_line("a")).unwrap();
            let mut spool = SyslogSpoolSource::new(vec![path.clone()]);
            assert_eq!(read_on(&mut spool, &path).await[0].records.len(), 351);
            for (line, counted) in [("a", 1), ("b", 0), ("b", 1)] {
                std::thread::sleep(Duration::from_millis(20));
                std::fs::write(&path, with_line(line)).unwrap();
                saw_an_older_one(&mut spool, &path);
                let read = read_on(&mut spool, &path).await;
                assert_eq!(read[0].records.len(), 351, "{len}, {line}");
                assert_eq!(spool.cursors[&path].other_births, counted, "{len}, {line}");
            }
        }
    }

    /// A filesystem that makes the time up has the spool made again with every line
    /// that is added. It is not read from its start for ever.
    #[cfg(unix)]
    #[tokio::test]
    async fn birth_times_that_change_with_every_read_are_no_longer_looked_at() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("spool.log").to_string_lossy().into_owned();
        std::fs::write(&path, "<13>0\n").unwrap();
        let mut spool = SyslogSpoolSource::new(vec![path.clone()]);
        let mut read = vec![spool_lines(&read_on(&mut spool, &path).await).len()];
        for n in 1..9 {
            append(&path, &format!("<13>{n}\n"));
            // The third read finds the time it knows: it begins to count again.
            if n != 3 {
                saw_an_older_one(&mut spool, &path);
            }
            read.push(spool_lines(&read_on(&mut spool, &path).await).len());
        }
        assert_eq!(read, [1, 2, 3, 1, 5, 6, 7, 1, 1]);
        assert!(!spool.cursors[&path].trusts_births());
        // A spool that is truncated is another one: its times count again.
        std::fs::write(&path, "<13>new\n").unwrap();
        assert_eq!(read_on(&mut spool, &path).await[0].records.len(), 1);
        assert!(spool.cursors[&path].trusts_births());
    }

    /// The times are not looked at any more. A new spool is told by the line that was
    /// read last, and its times are looked at again.
    #[cfg(unix)]
    #[tokio::test]
    async fn the_last_line_tells_a_new_spool_when_the_times_are_not_looked_at() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("spool.log").to_string_lossy().into_owned();
        std::fs::write(&path, long_spool(400, 'a')).unwrap();
        let mut spool = SyslogSpoolSource::new(vec![path.clone()]);
        assert_eq!(read_on(&mut spool, &path).await[0].records.len(), 400);
        let mut read = Vec::new();
        for _ in 0..=MAX_OTHER_BIRTHS {
            append(&path, "<13>one more\n");
            saw_an_older_one(&mut spool, &path);
            read.push(read_on(&mut spool, &path).await[0].records.len());
        }
        assert_eq!(read, [401, 402, 403, 1], "the same spool");
        assert!(!spool.cursors[&path].trusts_births(), "the control");

        std::thread::sleep(Duration::from_millis(20));
        std::fs::write(&path, long_spool(420, 'b')).unwrap();
        let new = long_spool(420, 'b');
        let lines = spool_lines(&read_on(&mut spool, &path).await);
        assert_eq!(lines, new.lines().collect::<Vec<_>>());
        assert!(spool.cursors[&path].trusts_births());
    }

    // The bounded read pass (#736). The rules are the file source's, whose
    // tests these follow; the two queues are the spool source's own.

    fn limit(files: usize) -> PassLimit {
        PassLimit {
            files,
            bytes: usize::MAX,
        }
    }

    /// `n` spools `<prefix>00.log`.. in `dir`, each holding `body(n)`.
    fn spools_in(
        dir: &Path,
        prefix: &str,
        n: usize,
        body: impl Fn(usize) -> String,
    ) -> Vec<String> {
        (0..n)
            .map(|i| {
                let path = dir.join(format!("{prefix}{i:02}.log"));
                std::fs::write(&path, body(i)).unwrap();
                path.to_string_lossy().into_owned()
            })
            .collect()
    }

    fn append(path: &str, text: &str) {
        let mut f = std::fs::OpenOptions::new().append(true).open(path).unwrap();
        f.write_all(text.as_bytes()).unwrap();
    }

    /// Replace the file at `path` by a new one, by rename.
    fn replace(path: &str, text: &str) {
        let next = format!("{path}.next");
        std::fs::write(&next, text).unwrap();
        std::fs::rename(&next, path).unwrap();
    }

    fn sources(paths: &[String]) -> Vec<DiscoveredSource> {
        paths
            .iter()
            .map(|path| DiscoveredSource {
                source_type: SourceType::SyslogSpool,
                source_name: path.clone(),
                format: TelemetryFormat::Syslog,
            })
            .collect()
    }

    /// One pass over `paths` with a budget of `max_bytes` for each read. It
    /// must end: a job that waits for a turn no other passes waits for ever.
    async fn pass(
        s: &mut SyslogSpoolSource,
        paths: &[String],
        bound: Option<PassLimit>,
        max_bytes: usize,
    ) -> AdapterReadReport {
        s.limit_next_pass(bound, Default::default());
        tokio::time::timeout(
            Duration::from_secs(20),
            s.read_all_batch_candidates(&sources(paths), 100_000, max_bytes, Duration::ZERO),
        )
        .await
        .expect("a read pass did not end")
        .unwrap()
    }

    /// The spools of a pass whose read returned records.
    fn read_by(report: &AdapterReadReport) -> Vec<usize> {
        let records = |o: &&SourceReadOutcome| {
            o.result
                .as_ref()
                .is_ok_and(|reads| reads.iter().any(|read| !read.records.is_empty()))
        };
        let read = report.outcomes.iter().filter(records);
        read.map(|o| o.source_index).collect()
    }

    async fn bounded(s: &mut SyslogSpoolSource, paths: &[String], bound: PassLimit) -> Vec<usize> {
        read_by(&pass(s, paths, Some(bound), 1 << 20).await)
    }

    /// A directory that is closed while spools in it wait for a later pass: they
    /// are not reported as gone. It is named itself, on every pass and without a
    /// turn of its own, and leaves nothing behind once it is open. One removed
    /// meanwhile is counted then.
    #[cfg(unix)]
    #[tokio::test]
    async fn spools_below_a_closed_directory_wait_until_it_is_open() {
        let dir = tempfile::tempdir().unwrap();
        let closed = dir.path().join("closed");
        let mut patterns = Vec::new();
        for name in ["a", "closed"] {
            std::fs::create_dir(dir.path().join(name)).unwrap();
            for n in 0..4 {
                let path = dir.path().join(format!("{name}/f{n}.log"));
                std::fs::write(path, format!("{name} {n}\n")).unwrap();
            }
            patterns.push(format!("{}/{name}/*.log", dir.path().display()));
        }
        use std::os::unix::fs::PermissionsExt;
        let mode = |mode| {
            std::fs::set_permissions(&closed, std::fs::Permissions::from_mode(mode)).unwrap();
        };
        let mut source = SyslogSpoolSource::new(patterns);
        // One bounded pass over what is listed now: how many it read, and the
        // errors.
        async fn one(source: &mut SyslogSpoolSource, room: usize) -> (usize, Vec<String>) {
            let listed = source.discover_sources().await.unwrap();
            source.limit_next_pass(Some(limit(room)), Default::default());
            let report = source
                .read_all_batch_candidates(&listed, 100, 1 << 20, Duration::ZERO)
                .await
                .unwrap();
            let errors = report
                .outcomes
                .iter()
                .filter_map(|o| o.result.as_ref().err());
            let errors = errors.map(ToString::to_string).collect();
            (read_by(&report).len(), errors)
        }
        assert_eq!(one(&mut source, 1).await, (1, vec![]));
        std::fs::remove_file(closed.join("f3.log")).unwrap();
        mode(0o000);
        if std::fs::read_dir(&closed).is_ok() {
            return; // root reads everything
        }
        for _ in 0..2 {
            let (read, errors) = one(&mut source, 1).await;
            assert_eq!((read, errors.len()), (1, 1), "{errors:?}");
            assert!(
                errors[0].contains(&closed.display().to_string())
                    && errors[0].contains("Permission denied"),
                "{errors:?}"
            );
            assert_eq!(source.take_lost_while_left(), LostWhileLeft::default());
        }
        mode(0o755);
        assert_eq!(
            one(&mut source, 9).await,
            (4, vec![]),
            "a/f3 and three more"
        );
        let lost = source.take_lost_while_left();
        assert_eq!(
            (lost.lost, lost.moved),
            (1, 0),
            "closed/f3.log, and nothing else"
        );
    }

    /// A directory that lists its names and lets nobody look them up: the
    /// file a pass left there still waits, so that one put in its place
    /// meanwhile is told apart from it.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_file_that_cannot_be_looked_up_still_waits_for_its_turn() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let (half, spare) = (dir.path().join("half"), dir.path().join("spare"));
        std::fs::create_dir(&half).unwrap();
        for n in 0..2 {
            std::fs::write(half.join(format!("f{n}.log")), format!("line {n}\n")).unwrap();
        }
        std::fs::write(&spare, "another file\n").unwrap();
        let mode = |mode| {
            std::fs::set_permissions(&half, std::fs::Permissions::from_mode(mode)).unwrap();
        };
        let pattern = half.join("*.log").to_string_lossy().into_owned();
        let mut source = SyslogSpoolSource::new(vec![pattern]);
        let mut failed = Vec::new();
        for (bits, room) in [(0o755, 1), (0o444, 9), (0o755, 9)] {
            mode(bits);
            if failed.len() == 2 {
                std::fs::rename(&spare, half.join("f1.log")).unwrap();
            }
            if bits == 0o444 && std::fs::metadata(half.join("f1.log")).is_ok() {
                return; // root looks up everything
            }
            let listed = source.discover_sources().await.unwrap();
            source.limit_next_pass(Some(limit(room)), Default::default());
            let report = source
                .read_all_batch_candidates(&listed, 100, 1 << 20, Duration::ZERO)
                .await
                .unwrap();
            let outcomes = report.outcomes.iter();
            failed.push(outcomes.filter(|o| o.result.is_err()).count());
        }
        assert_eq!(failed, [0, 2, 0]);
        assert_eq!(source.take_lost_while_left().lost, 1, "the first f1.log");
    }

    /// The same behind a wildcard, where the engine puts the path together
    /// itself: it is the path the file waits under, however the pattern is
    /// written.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_file_behind_a_wildcard_waits_until_its_directory_is_open() {
        use std::os::unix::fs::PermissionsExt;
        for dotted in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            for name in ["a", "b"] {
                std::fs::create_dir(dir.path().join(name)).unwrap();
                let path = dir.path().join(name).join("app.log");
                std::fs::write(path, format!("{name}\n")).unwrap();
            }
            let closed = dir.path().join("b");
            let mode = |mode| {
                std::fs::set_permissions(&closed, std::fs::Permissions::from_mode(mode)).unwrap();
            };
            let pattern = if dotted {
                format!("{}/./*/app.log", dir.path().display())
            } else {
                crate::listing::from_here(dir.path()) + "/*/app.log"
            };
            let mut source = SyslogSpoolSource::new(vec![pattern]);
            let mut seen = Vec::new();
            for (bits, room) in [(0o755, 1), (0o000, 9), (0o755, 9)] {
                mode(bits);
                if bits == 0 && std::fs::read_dir(&closed).is_ok() {
                    return; // root reads everything
                }
                let listed = source.discover_sources().await.unwrap();
                source.limit_next_pass(Some(limit(room)), Default::default());
                let report = source
                    .read_all_batch_candidates(&listed, 100, 1 << 20, Duration::ZERO)
                    .await
                    .unwrap();
                let failed = report.outcomes.iter().filter(|o| o.result.is_err()).count();
                let lost = source.take_lost_while_left().lost;
                seen.push((read_by(&report).len(), failed, lost));
            }
            assert_eq!(
                seen,
                [(1, 0, 0), (0, 1, 0), (1, 0, 0)],
                "read, failed, lost"
            );
        }
    }

    /// A listing can fail for a reason that has passed when the path is read:
    /// the reason is what the error says, not that a directory is no file.
    #[tokio::test]
    async fn a_path_that_could_not_be_listed_keeps_the_reason() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().to_string_lossy().into_owned();
        let mut source = SyslogSpoolSource::new(vec![]);
        let why = "Too many open files (os error 24)";
        *source.unseen.get_mut().unwrap() = [(path.clone(), why.to_owned())].into();
        let listed = sources(std::slice::from_ref(&path));
        let report = source
            .read_all_batch_candidates(&listed, 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        let error = report.outcomes[0].result.as_ref().unwrap_err().to_string();
        assert!(error.contains(&path) && error.contains(why), "{error}");
    }

    /// Many paths of one directory that cannot be looked up, which two patterns
    /// name: each is a source once, after the spools.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_path_two_patterns_name_that_cannot_be_looked_up_is_listed_once() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let closed = dir.path().join("closed");
        std::fs::create_dir(&closed).unwrap();
        for n in 0..2_000 {
            std::fs::write(closed.join(format!("f{n:04}.log")), "x\n").unwrap();
        }
        let open = spools_in(dir.path(), "z", 1, |_| "x\n".into());
        let at = dir.path().display();
        let patterns = ["closed/*.log", "closed/f0*.log", "*.log"];
        let source = SyslogSpoolSource::new(patterns.map(|p| format!("{at}/{p}")).into());
        let mode = |mode| {
            std::fs::set_permissions(&closed, std::fs::Permissions::from_mode(mode)).unwrap();
        };
        mode(0o444);
        let looked_up = std::fs::metadata(closed.join("f0000.log")).is_ok();
        let listed = source.discover_sources().await.unwrap();
        mode(0o755);
        if looked_up {
            return; // root reads everything
        }
        let listed: Vec<String> = listed.into_iter().map(|s| s.source_name).collect();
        assert_eq!(listed.len(), 2_001);
        assert_eq!(listed[0], open[0]);
        assert!(
            listed[1..].is_sorted_by(|a, b| a < b),
            "each once, in order"
        );
    }

    /// A pass read every spool with new data and held it all: 64 spools at
    /// 32 MiB each were killed at 2 GiB before one object was written. A
    /// bounded pass reads its bound and leaves the rest as they were, with no
    /// read reported for them: an empty read would say they have no more.
    #[tokio::test]
    async fn a_bounded_pass_reads_its_bound_and_later_passes_take_the_rest() {
        let dir = tempfile::tempdir().unwrap();
        let paths = spools_in(dir.path(), "f", 10, |i| format!("spool {i}\n"));
        let mut s = SyslogSpoolSource::new(vec![]);
        let report = pass(&mut s, &paths, Some(limit(4)), 1 << 20).await;
        assert_eq!(report.outcomes.len(), 10, "one outcome for each spool");
        assert_eq!(read_by(&report), [0, 1, 2, 3]);
        assert_eq!(s.deferred_last_pass(), [4, 5, 6, 7, 8, 9]);
        assert_eq!(s.take_admitted().len(), 4);
        for o in &report.outcomes[4..] {
            assert!(o.result.as_ref().unwrap().is_empty(), "a read was reported");
            let cursor = &s.cursors[&paths[o.source_index]];
            assert!(cursor.read_byte == 0 && cursor.seen.is_none());
        }
        assert_eq!(bounded(&mut s, &paths, limit(4)).await, [4, 5, 6, 7]);
        assert_eq!(bounded(&mut s, &paths, limit(4)).await, [8, 9]);
        assert!(s.deferred_last_pass().is_empty());
        // The limit is for one pass: the next reads every spool, as before.
        for path in &paths {
            append(path, "more\n");
        }
        assert_eq!(
            read_by(&pass(&mut s, &paths, None, 1 << 20).await).len(),
            10
        );
        assert!(s.deferred_last_pass().is_empty());
    }

    /// The bound is of bytes too, with one read always taken; with no room
    /// for new spools (the shutdown flush) nothing is.
    #[tokio::test]
    async fn a_pass_takes_in_at_most_its_byte_room_and_always_one_read() {
        let dir = tempfile::tempdir().unwrap();
        let paths = spools_in(dir.path(), "f", 4, |_| format!("{}\n", "x".repeat(99)));
        let mut s = SyslogSpoolSource::new(vec![]);
        let room = |files, bytes| PassLimit { files, bytes };
        assert_eq!(bounded(&mut s, &paths, room(10, 250)).await, [0, 1]);
        assert_eq!(bounded(&mut s, &paths, room(10, 0)).await, [2]);
        let none: [usize; 0] = [];
        assert_eq!(bounded(&mut s, &paths, room(0, usize::MAX)).await, none);
        assert_eq!(s.deferred_last_pass(), [3]);
        assert_eq!(bounded(&mut s, &paths, room(10, 250)).await, [3]);
    }

    /// Spools that are unchanged, read to their end or empty use no room, and
    /// one whose last line is unterminated gives its room back.
    #[tokio::test]
    async fn spools_with_nothing_to_return_take_nothing_from_the_bound() {
        let dir = tempfile::tempdir().unwrap();
        let mut paths = spools_in(dir.path(), "a", 3, |i| format!("spool {i}\n"));
        let mut s = SyslogSpoolSource::new(vec![]);
        assert_eq!(bounded(&mut s, &paths, limit(3)).await, [0, 1, 2]);
        // a00 is unchanged. a01 has another mtime, so it is opened. a02 is
        // known by its inode only, as from a restart's seed.
        std::fs::File::options()
            .write(true)
            .open(&paths[1])
            .unwrap()
            .set_modified(std::time::SystemTime::UNIX_EPOCH)
            .unwrap();
        let seen = s.cursors[&paths[2]].seen.clone().unwrap();
        s.seed_committed_from(&paths[2], 8, seen.inode, Some(8), seen.content);
        paths.extend(spools_in(dir.path(), "b", 2, |_| String::new()));
        assert!(bounded(&mut s, &paths, limit(0)).await.is_empty());
        assert!(s.deferred_last_pass().is_empty(), "none needs a turn");
        paths.extend(spools_in(dir.path(), "c", 2, |_| "no newline".into()));
        paths.extend(spools_in(dir.path(), "d", 2, |i| format!("new {i}\n")));
        assert_eq!(bounded(&mut s, &paths, limit(2)).await, [7, 8]);
        assert!(s.deferred_last_pass().is_empty(), "nothing with new data");
    }

    /// A read into a buffer the engine holds takes bytes, not a file.
    #[tokio::test]
    async fn reads_into_held_buffers_take_bytes_from_the_room() {
        let dir = tempfile::tempdir().unwrap();
        let paths = spools_in(dir.path(), "f", 4, |_| format!("{}\n", "y".repeat(99)));
        let mut s = SyslogSpoolSource::new(vec![]);
        let room = PassLimit {
            files: 0,
            bytes: 250,
        };
        s.limit_next_pass(Some(room), paths.iter().cloned().collect());
        let report = s
            .read_all_batch_candidates(&sources(&paths), 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        assert_eq!(read_by(&report), [0, 1], "two reads of 100 bytes fit 250");
        assert!(s.take_admitted().is_empty(), "none is a new file");
    }

    /// A spool replaced by another file is read from byte 0, so it is charged
    /// the whole of it, and one of the same length is charged at all.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_replaced_spool_is_charged_for_a_read_from_byte_zero() {
        let dir = tempfile::tempdir().unwrap();
        let paths = spools_in(dir.path(), "f", 3, |_| format!("{}\n", "a".repeat(49)));
        let mut s = SyslogSpoolSource::new(vec![]);
        assert_eq!(bounded(&mut s, &paths, limit(4)).await, [0, 1, 2]);
        replace(&paths[0], &format!("{}\n", "b".repeat(49)));
        replace(&paths[1], &format!("{}\n", "b".repeat(50)));
        replace(&paths[2], &format!("{}\n", "b".repeat(50)));
        let room = PassLimit {
            files: 4,
            bytes: 60,
        };
        assert_eq!(bounded(&mut s, &paths, room).await, [0]);
        assert_eq!(bounded(&mut s, &paths, room).await, [1]);
        assert_eq!(bounded(&mut s, &paths, room).await, [2]);
    }

    /// A spool rewritten in place to the same length looks read to its end,
    /// and its read returns records after all. It takes its room when that is
    /// known, at its turn, and is not passed over for ever by one that grows.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_rewritten_spool_is_bounded_and_keeps_its_place() {
        let dir = tempfile::tempdir().unwrap();
        let paths = spools_in(dir.path(), "f", 3, |i| format!("spool {i}\n"));
        let mut s = SyslogSpoolSource::new(vec![]);
        assert_eq!(bounded(&mut s, &paths, limit(4)).await, [0, 1, 2]);
        // Past a coarse filesystem clock's tick, so that the mtimes move.
        tokio::time::sleep(Duration::from_millis(50)).await;
        std::fs::write(&paths[1], "SPOOL 1\n").unwrap();
        std::fs::write(&paths[2], "SPOOL 2\n").unwrap();
        let mut read = Vec::new();
        for _ in 0..3 {
            append(&paths[0], "more\n");
            read.extend(bounded(&mut s, &paths, limit(1)).await);
        }
        read.sort_unstable();
        assert_eq!(read, [0, 1, 2], "one spool a pass, each in its turn");
    }

    /// When the spool a pass would go on at is gone, it goes on at the first
    /// whose name sorts after it.
    #[tokio::test]
    async fn a_pass_whose_next_spool_is_gone_goes_on_after_its_name() {
        let dir = tempfile::tempdir().unwrap();
        let mut paths = spools_in(dir.path(), "f", 6, |i| format!("spool {i}\n"));
        let mut s = SyslogSpoolSource::new(vec![]);
        assert_eq!(bounded(&mut s, &paths[1..], limit(2)).await, [0, 1]);
        std::fs::remove_file(paths.remove(3)).unwrap();
        // f00 is new, but the pass goes on at f04.
        assert_eq!(bounded(&mut s, &paths, limit(2)).await, [3, 4]);
    }

    /// The source keeps no hold on a spool that is renamed away, so one read
    /// in part goes ahead of a backlog: the longer it waits, the more likely
    /// a rotation takes its rest. The others keep one turn a pass, so spools
    /// that never stop growing do not hold the backlog up.
    #[tokio::test]
    async fn a_spool_read_in_part_goes_first_and_the_backlog_keeps_a_turn() {
        let dir = tempfile::tempdir().unwrap();
        let mut paths = spools_in(dir.path(), "a", 8, |i| format!("old {i}\n"));
        let live = spools_in(dir.path(), "z", 3, |i| format!("live {i}\n"));
        let mut s = SyslogSpoolSource::new(vec![]);
        assert_eq!(bounded(&mut s, &live, limit(3)).await, [0, 1, 2]);
        paths.extend(live.iter().cloned());
        for old in 0..8 {
            for path in &live {
                append(path, "more\n");
            }
            assert_eq!(
                bounded(&mut s, &paths, limit(4)).await,
                [old, 8, 9, 10],
                "pass {old}: every live spool and one of the backlog"
            );
        }
        assert!(s.deferred_last_pass().is_empty());
    }

    /// A range handed back puts the cursor of a spool at byte 0 again when it
    /// was the first. The spool still goes ahead of a backlog: at a rename to
    /// a name no pattern matches its lines would be lost.
    #[tokio::test]
    async fn a_spool_whose_first_batch_was_refused_goes_ahead_of_a_backlog() {
        let dir = tempfile::tempdir().unwrap();
        let mut paths = spools_in(dir.path(), "z", 1, |_| "live 1\nlive 2\n".into());
        let mut s = SyslogSpoolSource::new(vec![]);
        let first = pass(&mut s, &paths, Some(limit(2)), 1 << 20).await;
        let range = &first.outcomes[0].result.as_ref().unwrap()[0];
        assert_eq!(range.records.len(), 2);
        s.replay_from_marker(&range.progress_start).await.unwrap();
        assert_eq!(s.cursors[&paths[0]].read_byte, 0);

        paths.splice(
            0..0,
            spools_in(dir.path(), "a", 6, |i| format!("old {i}\n")),
        );
        append(&paths[6], "live 3\n");
        let report = pass(&mut s, &paths, Some(limit(2)), 1 << 20).await;
        // Renamed before the next pass: what was not read by now is lost.
        std::fs::rename(paths.pop().unwrap(), dir.path().join("away")).unwrap();
        assert_eq!(read_by(&report), [0, 6], "the live spool, and one other");
        let live = &report.outcomes[6].result.as_ref().unwrap()[0].records;
        assert_eq!(live, &[b"live 1", b"live 2", b"live 3"]);
        let mut rest = Vec::new();
        for _ in 0..3 {
            rest.extend(bounded(&mut s, &paths, limit(2)).await);
        }
        assert_eq!(rest, [1, 2, 3, 4, 5]);
    }

    /// Such a spool takes the turn of the spools read before, not one of the
    /// backlog's: with room for one a pass, the backlog has the next.
    #[tokio::test]
    async fn a_refused_first_batch_does_not_take_the_backlogs_turn() {
        let dir = tempfile::tempdir().unwrap();
        let mut paths = spools_in(dir.path(), "z", 1, |_| "live\n".into());
        let mut s = SyslogSpoolSource::new(vec![]);
        let first = pass(&mut s, &paths, Some(limit(1)), 1 << 20).await;
        let range = &first.outcomes[0].result.as_ref().unwrap()[0];
        s.replay_from_marker(&range.progress_start).await.unwrap();

        paths.splice(
            0..0,
            spools_in(dir.path(), "a", 2, |i| format!("old {i}\n")),
        );
        let mut turns = Vec::new();
        for _ in 0..4 {
            append(&paths[2], "more\n");
            turns.extend(bounded(&mut s, &paths, limit(1)).await);
        }
        assert_eq!(turns, [2, 0, 2, 1]);
    }

    /// A spool read in part counts as one until it is read to its end or is
    /// gone, also when no pass is given its path again.
    #[tokio::test]
    async fn a_spool_that_is_gone_is_no_longer_read_in_part() {
        let dir = tempfile::tempdir().unwrap();
        let paths = spools_in(dir.path(), "f", 3, |_| "a1\na2\n".into());
        let mut s = SyslogSpoolSource::new(vec![]);
        pass(&mut s, &paths, None, 3).await;
        assert_eq!(s.read_in_part(), 3);
        std::fs::remove_file(&paths[2]).unwrap();
        pass(&mut s, &paths[..1], None, 3).await;
        assert_eq!(s.read_in_part(), 1, "f00 is at its end, f01 is not");
    }

    /// With room for one spool a pass the two queues take turns, and each
    /// goes through all of its own: more growing spools than room, and a
    /// backlog behind them, and none waits for ever.
    #[tokio::test]
    async fn with_room_for_one_spool_neither_queue_holds_the_other_up() {
        let dir = tempfile::tempdir().unwrap();
        let mut paths = spools_in(dir.path(), "a", 3, |i| format!("old {i}\n"));
        let live = spools_in(dir.path(), "z", 3, |i| format!("live {i}\n"));
        let mut s = SyslogSpoolSource::new(vec![]);
        assert_eq!(bounded(&mut s, &live, limit(3)).await, [0, 1, 2]);
        paths.extend(live.iter().cloned());
        let mut order = Vec::new();
        for _ in 0..6 {
            for path in &live {
                append(path, "more\n");
            }
            order.extend(bounded(&mut s, &paths, limit(1)).await);
        }
        // The backlog's a00..a02 are 0..2, the live spools 3..5.
        let (old, grown): (Vec<usize>, Vec<usize>) = order.iter().partition(|i| **i < 3);
        assert_eq!((old, grown), (vec![0, 1, 2], vec![3, 4, 5]), "{order:?}");
    }

    /// A backlog of spools larger than `max_bytes` is read spool by spool
    /// rather than a slice of each: at any time few of them are read in part.
    #[tokio::test]
    async fn few_spools_of_a_backlog_are_read_in_part_at_a_time() {
        let dir = tempfile::tempdir().unwrap();
        let line = format!("{}\n", "x".repeat(99));
        let paths = spools_in(dir.path(), "f", 12, |_| line.repeat(20));
        let mut s = SyslogSpoolSource::new(vec![]);
        let (mut passes, mut most) = (0, 0);
        loop {
            let read = read_by(&pass(&mut s, &paths, Some(limit(4)), 1_000).await);
            if read.is_empty() {
                break;
            }
            passes += 1;
            assert!(read.len() <= 4);
            let in_part = |path: &&String| (1..2_000).contains(&s.cursors[*path].read_byte);
            most = most.max(paths.iter().filter(in_part).count());
        }
        assert!(passes <= 7, "24 reads, 4 a pass, took {passes} passes");
        assert!(most <= 4, "{most} spools read in part at once");
    }

    /// Reads on after a recorded cut take from the room the pass has left,
    /// and a spool that finds none is said to be unfinished. A cut outlives
    /// the passes its spool waits for.
    #[tokio::test]
    async fn reads_on_after_cuts_take_from_the_pass_byte_room() {
        let dir = tempfile::tempdir().unwrap();
        // 9 bytes replayed as a window, then 12 bytes after it.
        let paths = spools_in(dir.path(), "f", 3, |_| "a1\na2\na3\n".into());
        let mut s = SyslogSpoolSource::new(vec![]);
        let first = pass(&mut s, &paths, None, 1 << 20).await;
        let mut ranges = Vec::new();
        for (path, outcome) in paths.iter().zip(&first.outcomes) {
            let read = &outcome.result.as_ref().unwrap()[0];
            append(path, "b1\nb2\nb3\nb4\n");
            s.replay_from_marker(&read.progress_start).await.unwrap();
            ranges.push(ReplayRange {
                start: read.progress_start.clone(),
                end: read.progress_end.clone(),
            });
        }
        assert_eq!(s.bound_replays(&ranges), [true; 3]);
        // Two windows (each charged its 21 bytes, settled at 9), and the
        // 12 bytes after one of them.
        let room = PassLimit {
            files: 2,
            bytes: 30,
        };
        let lines = |report: &AdapterReadReport, i: usize| -> Vec<usize> {
            let reads = report.outcomes[i].result.as_ref().unwrap();
            reads.iter().map(|read| read.records.len()).collect()
        };
        let report = pass(&mut s, &paths, Some(room), 1 << 20).await;
        assert_eq!(lines(&report, 0), [3, 4]);
        assert_eq!(lines(&report, 1), [3], "no room left to read on");
        assert!(lines(&report, 2).is_empty(), "left for a later pass");
        // The room ended both reads: the first, at its spool's end or not, is
        // not known to have reached it.
        let unfinished = HashSet::from_iter(paths[..2].iter().cloned());
        assert_eq!(s.take_unfinished(), unfinished);
        let report = pass(&mut s, &paths, Some(limit(4)), 1 << 20).await;
        assert_eq!(lines(&report, 1), [4]);
        assert_eq!(lines(&report, 2), [3, 4], "the window as recorded, first");
        assert!(s.take_refused_cuts().is_empty());
    }

    /// A start knows how long the spool was at the last commit, and that it was longer
    /// later. A spool that is shorter than that at the first read was written over, and is
    /// read from its start. That length says nothing of what is read after that.
    #[tokio::test]
    async fn a_spool_shorter_than_it_was_after_the_last_commit_is_read_from_its_start() {
        let dir = tempfile::tempdir().unwrap();
        let page = format!("{:x<4099}\n", "page ");
        let path = spools_in(dir.path(), "f", 1, |_| format!("{page}a1\n"));
        let mut s = SyslogSpoolSource::new(vec![]);
        let first = pass(&mut s, &path, None, 1 << 20).await;
        let ProgressMarker::SyslogSpool {
            inode,
            end_byte,
            file_size,
            content_fingerprint,
            ..
        } = &first.outcomes[0].result.as_ref().unwrap()[0].progress_end
        else {
            panic!("a spool marker");
        };
        assert_eq!((*end_byte, *file_size), (4_103, Some(4_103)));
        std::fs::write(&path[0], format!("{page}b1\nb2\n")).unwrap();
        for (was, want) in [(4_106, 1), (4_107, 3)] {
            let content = content_fingerprint.clone();
            let mut s = SyslogSpoolSource::new(vec![]);
            s.seed_committed_from(&path[0], *end_byte, *inode, *file_size, content);
            let mut later = first.outcomes[0].result.as_ref().unwrap()[0]
                .progress_end
                .clone();
            for (of, len) in [(inode.map(|inode| inode + 1), 9_000), (*inode, was)] {
                if let ProgressMarker::SyslogSpool {
                    inode, file_size, ..
                } = &mut later
                {
                    (*inode, *file_size) = (of, Some(len));
                }
                s.was_as_long_as(&later);
            }
            // Of the one that had the inode number before, if the filesystem tells.
            if let Some(born) = later.born().and_then(recorded_ctime) {
                s.seed_birth(&path[0], Some(born));
                if let ProgressMarker::SyslogSpool { file_size, .. } = &mut later {
                    *file_size = Some(9_000);
                }
                let before = "1970-01-01T00:00:06+00:00".to_owned();
                s.was_as_long_as(&later.with_born(Some(before)));
            }
            let read = pass(&mut s, &path, None, 1 << 20).await;
            let read = &read.outcomes[0].result.as_ref().unwrap()[0];
            assert_eq!(read.records.len(), want, "it was {was} bytes long");
            assert_eq!(s.cursors[&path[0]].longest(), 0);
        }
    }

    /// The spool was written over and is shorter. The ranges that end above its length are
    /// of what it held before, and all are refused at the first read, not only the one
    /// that read was given. The one that it can hold is kept.
    #[tokio::test]
    async fn ranges_that_end_above_a_shorter_spool_are_all_refused() {
        let dir = tempfile::tempdir().unwrap();
        let path = spools_in(dir.path(), "f", 1, |_| "a1\na2\na3\na4\na5\n".into());
        let mut s = SyslogSpoolSource::new(vec![]);
        let first = pass(&mut s, &path, None, 1 << 20).await;
        let read = &first.outcomes[0].result.as_ref().unwrap()[0];
        let range = |from: u64, to: u64| {
            let mut range = ReplayRange {
                start: read.progress_start.clone(),
                end: read.progress_end.clone(),
            };
            for marker in [&mut range.start, &mut range.end] {
                if let ProgressMarker::SyslogSpool {
                    start_byte,
                    end_byte,
                    ..
                } = marker
                {
                    (*start_byte, *end_byte) = (from, to);
                }
            }
            range
        };
        s.replay_from_marker(&read.progress_start).await.unwrap();
        let ranges = [range(0, 3), range(3, 6), range(6, 12), range(12, 15)];
        assert_eq!(s.bound_replays(&ranges), [true; 4]);
        // Refused at the first read: the range that begins at the start of the spool was
        // cut in what it held before.
        std::fs::write(&path[0], "b1\nb2\nb3\n").unwrap();
        pass(&mut s, &path, None, 1 << 20).await;
        let refused = s.take_refused_cuts();
        let refused = refused.iter().map(|cut| (cut.start, cut.end, cut.gone));
        let refused: Vec<_> = refused.collect();
        assert_eq!(refused, [(0, 3, true), (6, 12, true), (12, 15, true)]);
        let kept: Vec<_> = s.cuts.values().flat_map(|cuts| cuts.keys()).collect();
        assert_eq!(kept, [&6]);
    }

    /// The same length of both contents, or more: what was read before the spool was
    /// written over may be gone. Not so at the first read after a start, which has left
    /// out the ranges of another content: that one is read again from its start.
    #[tokio::test]
    async fn a_range_of_a_spool_that_only_a_start_finds_replaced_is_not_gone() {
        for was_read in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let path = spools_in(dir.path(), "f", 1, |_| "a1\na2\na3\na4\na5\n".into());
            let mut s = SyslogSpoolSource::new(vec![]);
            let old = pass(&mut s, &path, None, 1 << 20).await;
            let old = old.outcomes[0].result.as_ref().unwrap()[0]
                .progress_end
                .clone();
            std::fs::write(&path[0], "b1\nb2\nb3\n").unwrap();
            let mut other = SyslogSpoolSource::new(vec![]);
            let new = pass(&mut other, &path, None, 1 << 20).await;
            let new = &new.outcomes[0].result.as_ref().unwrap()[0];
            if !was_read {
                let ProgressMarker::SyslogSpool {
                    inode,
                    file_size,
                    end_byte,
                    content_fingerprint,
                    ..
                } = &old
                else {
                    unreachable!()
                };
                s = SyslogSpoolSource::new(vec![]);
                let content = content_fingerprint.clone();
                s.seed_committed_from(&path[0], *end_byte, *inode, *file_size, content);
            }
            s.replay_from_marker(&new.progress_start).await.unwrap();
            let range = ReplayRange {
                start: new.progress_start.clone(),
                end: new.progress_end.clone(),
            };
            assert_eq!(s.bound_replays(&[range]), [true]);
            pass(&mut s, &path, None, 1 << 20).await;
            let refused = s.take_refused_cuts();
            let refused = refused.iter().map(|cut| (cut.start, cut.end, cut.gone));
            let refused: Vec<_> = refused.collect();
            assert_eq!(refused, [(0, 9, was_read)]);
        }
    }

    /// A spool left for a later pass that is replaced, cut short or gone when
    /// its turn comes was not read, and no read fails for it: it is counted,
    /// once. One renamed to a name a pattern matches is no loss.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_spool_that_changes_while_it_waits_is_counted() {
        let dir = tempfile::tempdir().unwrap();
        let paths = spools_in(dir.path(), "f", 7, |i| format!("spool {i}\n"));
        let pattern = dir.path().join("*.log").to_string_lossy().into_owned();
        let mut s = SyslogSpoolSource::new(vec![pattern]);
        assert_eq!(bounded(&mut s, &paths, limit(1)).await, [0]);
        assert_eq!(s.take_lost_while_left(), LostWhileLeft::default());
        let to = |name: &str| dir.path().join(name);
        // f01: rotated to a name no pattern matches, a new file in its place.
        std::fs::rename(&paths[1], to("f01.log.1")).unwrap();
        std::fs::write(&paths[1], "a new spool\n").unwrap();
        // f02: rotated to one the pattern matches.
        std::fs::rename(&paths[2], to("g02.log")).unwrap();
        std::fs::write(&paths[2], "a new spool\n").unwrap();
        // f03: cut and written again. f04: only grown.
        std::fs::write(&paths[3], "cut\n").unwrap();
        append(&paths[4], "more\n");
        // f05: moved away and not listed. f06: the same, but still listed.
        std::fs::rename(&paths[5], to("f05.log.1")).unwrap();
        std::fs::rename(&paths[6], to("f06.log.1")).unwrap();
        let listed = [&paths[..5], &paths[6..]].concat();
        let report = pass(&mut s, &listed, Some(limit(1)), 1 << 20).await;
        assert!(report.outcomes[5].result.is_err(), "f06 names itself");
        let lost = s.take_lost_while_left();
        assert_eq!((lost.lost, lost.moved, lost.unnamed), (3, 1, 0), "{lost:?}");
        // Settled then, though the new files at these paths still wait.
        bounded(&mut s, &listed, limit(9)).await;
        assert_eq!(s.take_lost_while_left(), LostWhileLeft::default());
    }

    /// A spool replaced between the stat that sizes its read and the open:
    /// the file that was read is the one that counts.
    #[test]
    fn the_file_that_was_read_is_the_one_a_spool_held() {
        let f = tempfile::NamedTempFile::new().unwrap();
        let found = Waiting::of(&f.as_file().metadata().unwrap());
        let spool = |outcome| SpoolRead {
            index: 0,
            order: 0,
            path: "p".into(),
            begun: false,
            found: Some(found),
            outcome,
        };
        let slice = SpoolSlice {
            records: vec![],
            times: LineTimes::default(),
            start: 0,
            end: 0,
            at_end: true,
            seen: SpoolSeen {
                inode: Some(4_711),
                file_size: 99,
                mtime: String::new(),
                content: None,
                born: None,
            },
            discontinuity: None,
            cut: CutOutcome::None,
        };
        let read = spool(JobOutcome::Read(Ok(slice), false)).held().unwrap();
        assert_eq!((read.inode, read.size), (4_711, 99));
        let left = spool(JobOutcome::Deferred).held().unwrap();
        assert_eq!(left.file(), found.file());
    }
}
