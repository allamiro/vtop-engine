//! Syslog spool source adapter.
//!
//! Treats rsyslog / syslog-ng spool files as append-only files, tracking a
//! `spool_id`, path, and byte range. External collectors (rsyslog, syslog-ng)
//! own delivery; the VTOP engine owns batching, checksum, manifest, upload,
//! verification, replay state, and the commit rule.

use crate::base::{
    AdapterReadReport, DiscoveredSource, ReadResult, ReplayRange, SourceAdapter, SourceReadOutcome,
};
use crate::continuity::{self, Discontinuity, Observed, Pages, Tail};
use crate::file_source::{
    ctime_of, tail_of_read, CutOutcome, Departed, LostWhileLeft, PassBudget, PassLimit, RefusedCut,
    Turn, Waiting, MAX_DEPARTED, MAX_LOST_NAMED,
};
use crate::listing::{each_match, hidden, unseen_error, Match, Unseen};
use async_trait::async_trait;
use chrono::{DateTime, SecondsFormat, Utc};
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncSeekExt, BufReader};
use vtop_core::errors::VtopError;
use vtop_core::types::{
    CompressionType, ContentFingerprint, ProgressMarker, SourceType, TelemetryFormat,
};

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
    /// cursor; valid only while `read_byte` is still where the rewind put it.
    rewound_for: Option<(u64, u64)>,
    /// Until the first read after a restart: what the seeded position is
    /// checked against ([`SyslogSpoolSource::prove_seed_by`]).
    unproven: Option<SeedProof>,
    /// The spool this cursor last saw was renamed, and another path's cursor
    /// reads it on from this one's committed point
    /// ([`SyslogSpoolSource::follow_rename`]).
    handed_on: bool,
}

impl SpoolCursor {
    /// What this cursor, reading `path`, knows of its spool; `None` when it
    /// has committed nothing of it, or cannot prove it: that takes the inode,
    /// the first page, and a page that ends at or above the committed point.
    fn known(&self, path: &str) -> Option<Departed> {
        let seen = self.seen.as_ref().filter(|_| !self.handed_on)?;
        let committed = self.committed_byte;
        let tail = seen.pages.tail().filter(|tail| tail.end >= committed)?;
        (committed > 0).then_some(Departed {
            from_path: path.to_string(),
            inode: seen.inode?,
            committed,
            content: seen.pages.content()?,
            min_len: seen.file_size.max(tail.end),
            tail,
        })
    }

    /// Go on at `at` in the spool `seen` describes; everything below is
    /// archived. No range handed out before moves the cursor again.
    fn resume(&mut self, at: u64, seen: Option<SpoolSeen>) {
        self.read_byte = at;
        self.committed_byte = at;
        self.confirmed_for = None;
        self.generations.discontinuity();
        self.rewound_for = None;
        self.handed_on = false;
        self.unproven = None;
        self.seen = seen;
    }
}

/// The range a restart's position ends, as the ledger has it. The inode, the
/// length and the first page do not tell a spool from one that took its place
/// at the same inode number, or was written again in place, while the engine
/// was stopped, and starts alike. A spool marker records no page below its
/// end; the digest of the object does say what the range held.
#[derive(Debug, Clone)]
pub struct SeedProof {
    pub start_byte: u64,
    pub end_byte: u64,
    /// The spool's length when the range was read.
    pub size: Option<u64>,
    /// When the range's batch was queued: after the read, by up to the batch
    /// age, so a change in between is not later than this.
    pub created_at: DateTime<Utc>,
    pub object_digest: String,
    /// How this engine compresses.
    pub compression: CompressionType,
    pub level: i32,
}

impl SeedProof {
    /// Whether the spool can have changed since the range was archived: its
    /// length is another, or its ctime, which no process can set, is later. A
    /// row created ahead of the clock (it was set back, #714) tells nothing of
    /// a ctime: every one is earlier.
    fn changed(&self, md: &std::fs::Metadata) -> bool {
        let ctime = ctime_of(md)
            .and_then(|(secs, nanos)| DateTime::from_timestamp(secs, u32::try_from(nanos).ok()?));
        self.size != Some(md.len())
            || ctime.is_some_and(|ctime| ctime > self.created_at)
            || self.created_at > Utc::now()
    }

    /// The bytes a check of the spool at `path` reads now: none when it did
    /// not change, or cannot be asked.
    pub fn cost_at(&self, path: &str) -> u64 {
        std::fs::metadata(path).map_or(0, |md| self.cost(&md) as u64)
    }

    fn length(&self) -> u64 {
        self.end_byte.saturating_sub(self.start_byte)
    }

    /// The bytes [`Self::check`] reads.
    fn cost(&self, md: &std::fs::Metadata) -> usize {
        if self.changed(md) {
            usize::try_from(self.length()).unwrap_or(usize::MAX)
        } else {
            0
        }
    }

    /// Whether a changed spool still holds the archived range. A failure to
    /// read it says neither, and nor does a check that `stop` ended. Leaves
    /// the descriptor at an arbitrary position.
    async fn check(
        &self,
        file: &tokio::fs::File,
        md: &std::fs::Metadata,
        stop: &Arc<AtomicBool>,
    ) -> Result<Checked, VtopError> {
        // One range in the compressor at a time, whatever is read beside it.
        static ONE: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
        if !self.changed(md) {
            return Ok(Checked::Holds);
        }
        let _one = ONE.lock().await;
        let file = file.try_clone().await?.into_std().await;
        let (proof, md, stop) = (self.clone(), md.clone(), stop.clone());
        let holds = tokio::task::spawn_blocking(move || proof.compare(file, &md, &stop, || ()))
            .await
            .map_err(|e| VtopError::Source(format!("checking a spool's archived range: {e}")))??;
        Ok(match holds {
            Some(true) => Checked::Holds,
            Some(false) => Checked::Not(Discontinuity::NotTheArchived {
                start: self.start_byte,
                end: self.end_byte,
            }),
            None => Checked::Stopped,
        })
    }

    /// Whether `file` holds the archived range, and still does once it is
    /// read. A spool can be written again in the seconds that takes. A new
    /// length or ctime does not tell: a spool in use gets both all the time.
    /// So the first page and the page below the range's end are looked at
    /// again. `None` when `stop` ended it. `meanwhile` is for the tests.
    fn compare(
        &self,
        mut file: std::fs::File,
        md: &std::fs::Metadata,
        stop: &AtomicBool,
        meanwhile: impl FnOnce(),
    ) -> Result<Option<bool>, VtopError> {
        use std::io::Seek;
        let pages = self.pages(&mut file)?;
        file.seek(std::io::SeekFrom::Start(self.start_byte))?;
        let Some(holds) = self.compresses(&file, stop)? else {
            return Ok(None);
        };
        meanwhile();
        let now = file.metadata()?;
        let untouched = now.len() == md.len() && ctime_of(&now) == ctime_of(md);
        let still = untouched || (now.len() >= md.len() && self.pages(&mut file)? == pages);
        Ok(Some(holds && still))
    }

    /// Whether the archived object is what the range, read from `spool`,
    /// compresses to; `None` when `stop` was set before all of it was read.
    fn compresses(
        &self,
        spool: impl std::io::Read,
        stop: &AtomicBool,
    ) -> Result<Option<bool>, VtopError> {
        let range = std::io::Read::take(UntilStopped { spool, stop }, self.length());
        let holds = vtop_core::compression::compresses_to(
            std::io::BufReader::with_capacity(1 << 16, range),
            self.length(),
            self.compression,
            self.level,
            &self.object_digest,
        );
        match holds {
            Err(_) if stop.load(Ordering::Relaxed) => Ok(None),
            holds => holds.map(Some),
        }
    }

    /// The first page of the spool and the one below the range's end.
    fn pages(&self, file: &mut std::fs::File) -> std::io::Result<[Vec<u8>; 2]> {
        use std::io::{Read, Seek};
        const PAGE: u64 = 4096;
        let mut page = |start: u64| {
            let mut page = Vec::new();
            file.seek(std::io::SeekFrom::Start(start))?;
            let len = PAGE.min(self.end_byte - start);
            (&*file).take(len).read_to_end(&mut page)?;
            Ok::<_, std::io::Error>(page)
        };
        Ok([page(0)?, page(self.end_byte.saturating_sub(PAGE))?])
    }
}

/// What the check of a seeded position found.
#[derive(Debug, PartialEq)]
enum Checked {
    Holds,
    Not(Discontinuity),
    /// The engine is stopping. The position is as unknown as before.
    Stopped,
}

/// A spool whose reads fail once `stop` is set.
struct UntilStopped<'a, R> {
    spool: R,
    stop: &'a AtomicBool,
}

impl<R: std::io::Read> std::io::Read for UntilStopped<'_, R> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        if self.stop.load(Ordering::Relaxed) {
            return Err(std::io::Error::other("the engine is stopping"));
        }
        self.spool.read(buf)
    }
}

/// What [`SyslogSpoolSource::settle_seed`] found.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SeedState {
    /// The position stands, or there was none to check.
    Settled,
    /// The spool does not hold what the ledger has for it: read from byte 0.
    Refused,
    /// There is no spool at the path.
    Gone,
    /// It could not be read. The next read tries again.
    Undecided,
}

/// Identity of a spool file as a read last observed it: enough to prove,
/// with one stat, that nothing has happened to it since.
#[derive(Debug, Clone, PartialEq)]
struct SpoolSeen {
    inode: Option<u64>,
    file_size: u64,
    mtime: String,
    /// The fingerprint of the spool's first bytes (#578), and of the page that
    /// ends where the last read stopped (#620). Neither is known from a stat
    /// or for an empty spool; a seed knows the first at most, since a spool
    /// marker does not record the second.
    pages: Pages,
}

impl SpoolSeen {
    /// What the next read is judged against.
    fn observed(&self) -> Observed {
        Observed {
            inode: self.inode,
            size: self.file_size,
            content: self.pages.content(),
            tail: self.pages.tail(),
        }
    }
}

pub struct SyslogSpoolSource {
    paths: Vec<String>,
    /// What the last discovery could not look up, and why. A sync Mutex
    /// because `discover_sources` takes `&self`.
    unseen: std::sync::Mutex<Unseen>,
    cursors: HashMap<String, SpoolCursor>,
    /// Per spool, the recorded ends its re-reads stop at (#626), as the file
    /// source keeps them: end -> (start, inode).
    cuts: HashMap<String, std::collections::BTreeMap<u64, (u64, Option<u64>)>>,
    /// Windows a read could not rebuild as cut, for the engine to count.
    refused_cuts: Vec<RefusedCut>,
    /// See [`Self::take_unfinished`].
    unfinished: HashSet<String>,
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
    /// When the passes began to check seeded positions; `None` when none is
    /// left to check.
    checking_since: Option<std::time::Instant>,
    /// See [`Self::stop_of_checks`].
    stop_checks: Arc<AtomicBool>,
    /// What is known of the spools whose cursors moved on to the ones that
    /// replaced them, the oldest first ([`Self::follow_rename`]).
    departed: VecDeque<Departed>,
    /// The paths whose cursors have committed some of the inode; made when it
    /// is first asked for, and dropped by a commit.
    holders: Option<HashMap<u64, Vec<String>>>,
}

/// How many cuts one spool keeps; the lowest is dropped beyond it.
const MAX_CUTS_PER_SPOOL: usize = 1024;

impl SyslogSpoolSource {
    pub fn new(paths: Vec<String>) -> Self {
        Self {
            paths,
            unseen: Default::default(),
            cursors: HashMap::new(),
            cuts: HashMap::new(),
            refused_cuts: Vec::new(),
            unfinished: Default::default(),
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
            checking_since: None,
            stop_checks: Default::default(),
            departed: VecDeque::new(),
            holders: None,
        }
    }

    /// While this is set, a read pass checks no seeded position: the check
    /// that runs ends at its next read, and its spool and those still to be
    /// checked are left as a full pass leaves them. For an engine that stops
    /// while the pass runs.
    pub fn stop_of_checks(&self) -> Arc<AtomicBool> {
        self.stop_checks.clone()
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
            let (listed, _) = self.matched().unwrap_or_default();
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
    /// files in one closed directory: such a path is there once.
    fn matched(&self) -> Result<(Vec<PathBuf>, BTreeMap<PathBuf, String>), VtopError> {
        let mut files = Vec::new();
        let mut unseen = BTreeMap::new();
        for pattern in &self.paths {
            each_match(pattern, |found| match found {
                Match::File(path, _) => files.push(path),
                Match::Unseen(path, why) => {
                    unseen.insert(path, why);
                }
            })?;
        }
        if !unseen.is_empty() {
            // Closed between two patterns that name it: listed as the file.
            let files: HashSet<&PathBuf> = files.iter().collect();
            unseen.retain(|path, _| !files.contains(path));
        }
        Ok((files, unseen))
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
        stop: &Arc<AtomicBool>,
    ) -> JobOutcome {
        if let Some(why) = &job.unseen {
            let error = unseen_error(&job.path, why);
            let failed = SpoolReadError {
                error,
                restart: None,
            };
            return JobOutcome::Read(Err(failed), false);
        }
        // What a seeded position's check reads counts as the pass's bytes: a
        // start over many changed spools checks some of them in each pass.
        let checked = job.checked;
        let want = match job.want {
            None if checked == 0 => None,
            want => Some(want.unwrap_or(0).min(max_bytes).saturating_add(checked)),
        };
        // `None` when the engine is stopping, and the check of the spool's
        // position with it: left like one the bound left.
        let read = Self::read_slice(
            job.path,
            job.start,
            max_records,
            max_bytes,
            job.last_seen,
            job.unproven.map(|proof| (proof, stop)),
            job.cut,
        );
        let Some(turn) = turn else {
            return match read.await.transpose() {
                None => JobOutcome::Deferred,
                Some(read) => JobOutcome::Read(read, false),
            };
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
            let Some(read) = read.await.transpose() else {
                return JobOutcome::Deferred;
            };
            let got = returned(&read);
            return match got {
                Some(got) if !turn.keep(got).await => JobOutcome::Deferred,
                _ => JobOutcome::Read(read, file && got.is_some()),
            };
        };
        if !turn.take(want).await {
            return JobOutcome::Deferred;
        }
        let Some(read) = read.await.transpose() else {
            budget.settle(want, file, None);
            return JobOutcome::Deferred;
        };
        let got = returned(&read);
        let used = got.or((checked > 0).then_some(0));
        budget.settle(want, file, used.map(|used| used.saturating_add(checked)));
        JobOutcome::Read(read, file && got.is_some())
    }

    /// The spools read since the last call, but not on as far as one read may
    /// go: the read on past a cut failed, or had no room left in the pass
    /// (#736). A read of the spool with a whole budget tells whether it can
    /// be read.
    pub fn take_unfinished(&mut self) -> HashSet<String> {
        std::mem::take(&mut self.unfinished)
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
                self.refused_cuts.push(RefusedCut {
                    path: path.to_string(),
                    partition: None,
                    start,
                    end,
                    reason,
                });
                false
            }
            (None, _) => false,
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
            let last_seen = cursor.seen.as_ref().map(SpoolSeen::observed);
            let cut = self.next_cut(path, start);
            match Self::read_slice(
                path.to_string(),
                start,
                max_records - records,
                budget,
                last_seen,
                // Settled by the read before the cut.
                None,
                cut,
            )
            .await
            {
                // Only a check can be ended, and there is none here.
                Ok(None) => return,
                Ok(Some(slice)) => {
                    let (read, reached) = self.apply_slice(path, slice);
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
                pages: Pages::new(content.as_ref(), None),
            });
        }
    }

    /// Check the position [`Self::seed_committed_from`] gave `path` against
    /// the range it ends, before anything is read above it. A spool of the
    /// length the range's read saw and no later ctime is taken as unchanged.
    /// Any other is read there and compressed again: the same digest proves
    /// it, another one starts the spool at byte 0. Done by the first read, in
    /// the bound of its pass, or by [`Self::settle_seed`].
    pub fn prove_seed_by(&mut self, path: &str, proof: SeedProof) {
        if let Some(cursor) = self.cursors.get_mut(path) {
            cursor.unproven = (proof.end_byte > 0).then_some(proof);
        }
    }

    /// The bytes [`Self::settle_seed`] reads for `path`.
    pub fn seed_cost(&self, path: &str) -> u64 {
        let proof = self.cursors.get(path).and_then(|c| c.unproven.as_ref());
        proof.map_or(0, |proof| proof.cost_at(path))
    }

    /// Check a seeded position now, for a decision that rests on it before the
    /// first read.
    pub async fn settle_seed(&mut self, path: &str) -> SeedState {
        let Some(cursor) = self.cursors.get(path) else {
            return SeedState::Settled;
        };
        let Some(proof) = &cursor.unproven else {
            return SeedState::Settled;
        };
        let last_seen = cursor.seen.as_ref().map(SpoolSeen::observed);
        let state = Self::holds(path, last_seen, proof).await;
        let cursor = self.cursors.entry(path.to_string()).or_default();
        match state {
            SeedState::Settled => cursor.unproven = None,
            SeedState::Refused => *cursor = SpoolCursor::default(),
            SeedState::Gone | SeedState::Undecided => {}
        }
        state
    }

    /// Check one archived range, of a read that saw `last_seen`, against the
    /// spool at `path` now. A spool that is another one by its inode, length
    /// or first page is `Settled`: every user of a position finds that itself.
    pub async fn holds(path: &str, last_seen: Option<Observed>, proof: &SeedProof) -> SeedState {
        let judged = async {
            let mut file = continuity::open_regular_async(Path::new(path)).await?;
            let md = file.metadata().await?;
            let head = continuity::read_head(&mut file).await?;
            let (inode, size, at) = (inode_of(&md), md.len(), proof.end_byte);
            if continuity::check(last_seen.as_ref(), inode, size, &head, at).is_some() {
                return Ok(Checked::Holds);
            }
            // Not ended by a stop: recovery looks for one between its checks.
            proof.check(&file, &md, &Default::default()).await
        };
        match judged.await {
            Ok(Checked::Holds) => SeedState::Settled,
            Ok(Checked::Not(why)) => {
                tracing::warn!(path, previous_read_byte = proof.end_byte, "{why}");
                SeedState::Refused
            }
            Ok(Checked::Stopped) => SeedState::Undecided,
            Err(VtopError::Io(e)) if e.kind() == std::io::ErrorKind::NotFound => SeedState::Gone,
            Err(error) => {
                tracing::warn!(path, %error, "could not check a spool against its last archived range");
                SeedState::Undecided
            }
        }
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
            self.leave(path);
            if !self.follow_rename(path, seen.inode) {
                self.cursors.entry(path.to_string()).or_default().seen = Some(seen);
            }
        }
        failed.error
    }

    /// Fold a completed read into the spool's cursor and build its result, and
    /// say whether the spool is to be read on in the same pass. A
    /// discontinuity restarts the cursor on the new content, including the
    /// committed point (see `FileSource::apply_slice`).
    ///
    /// A spool renamed to `path` after the pass had looked at the path
    /// ([`Self::follow_rename`]) was read from byte 0. That read is dropped,
    /// and the spool is read on from the end of what is archived of it.
    fn apply_slice(&mut self, path: &str, slice: SpoolSlice) -> (ReadResult, bool) {
        let SpoolSlice {
            records,
            times,
            start,
            end,
            seen,
            discontinuity,
            cut,
            at_end,
        } = slice;
        let reached = self.settle_cut(path, cut);
        if let Some(why) = discontinuity {
            let previous_read_byte = self.cursors.get(path).map_or(0, |c| c.read_byte);
            if matches!(why, Discontinuity::Rewritten { .. }) {
                tracing::warn!(
                    path,
                    previous_read_byte,
                    "{why}. What was written over before it was read is not in the archive; \
                     rotate spools by rename, or write new ones under new names"
                );
            } else {
                tracing::warn!(path, previous_read_byte, "{why}");
            }
            self.leave(path);
        }
        if start == 0 && self.follow_rename(path, seen.inode) {
            let at = self.cursors[path].read_byte;
            let marker = Self::marker(path, &seen, at, at);
            let nothing = ReadResult {
                progress_start: marker.clone(),
                progress_end: marker,
                records: Vec::new(),
                first_timestamp: None,
                last_timestamp: None,
                verbatim: false,
            };
            return (nothing, true);
        }
        let progress_start = Self::marker(path, &seen, start, start);
        let progress_end = Self::timed_marker(path, &seen, start, end, &times);
        let cursor = self.cursors.entry(path.to_string()).or_default();
        cursor.unproven = None;
        if at_end {
            self.read_in_part.remove(path);
        } else {
            self.read_in_part.insert(path.to_string());
        }
        cursor.generations.issue(start, end);
        cursor.read_byte = end;
        // What the read ACTUALLY observed, not what a stat saw before it.
        cursor.seen = Some(seen);
        let read = ReadResult {
            progress_start,
            progress_end,
            records,
            first_timestamp: None,
            last_timestamp: None,
            // Spool lines are re-framed with newlines on serialization.
            verbatim: false,
        };
        (read, reached)
    }

    // A spool renamed while the engine runs. A cursor is per path, so a spool
    // renamed to a name that a pattern matches had none there: it was read
    // from byte 0, and what was archived of it was archived again. With a
    // rotation that renumbers the old spools, so was every one of them, each
    // time. `FileSource::adopt_renamed` does this for the file source (#748).

    /// `path`'s cursor starts again, on another spool or on what is now in
    /// this one: remember what it knew, should its spool turn up under another
    /// name. (One cut or rewritten in place is gone, and no file proves to be
    /// it.)
    fn leave(&mut self, path: &str) {
        let cursor = self.cursors.entry(path.to_string()).or_default();
        let known = cursor.known(path);
        cursor.resume(0, None);
        let Some(known) = known else {
            return;
        };
        self.departed.retain(|other| other.inode != known.inode);
        if self.departed.len() >= MAX_DEPARTED {
            self.departed.pop_front();
        }
        self.departed.push_back(known);
    }

    /// Whether `path` holds the spool `inode` that this source read under
    /// another path, and that was renamed since. If so, `path`'s cursor goes
    /// on at that spool's COMMITTED point. What was read above it under the
    /// old name and is not committed yet is read again: archived twice if its
    /// batch commits, and not skipped if it fails.
    ///
    /// For a path whose cursor knows nothing, or read another file. One whose
    /// cursor read this very file goes on where it is, except when the file
    /// was renamed away, read on there, and came back.
    ///
    /// Only on proof ([`Departed::left`], [`Departed::proves`]): the old path
    /// no longer names the spool, or the two are links to one file and two
    /// sources (#378); and the file at `path` has its inode, its first page,
    /// the page at or above the committed point, and is no shorter than it
    /// ever was. An inode used again for a spool that starts alike fails the
    /// last two. Whatever cannot be shown is read from byte 0. The read that
    /// follows checks the same through its own descriptor, so a rename in
    /// between starts it there too.
    fn follow_rename(&mut self, path: &str, inode: Option<u64>) -> bool {
        let Some(inode) = inode else {
            return false;
        };
        let cursor = self.cursors.entry(path.to_string()).or_default();
        let returned = match cursor.seen.as_ref().map(|seen| seen.inode) {
            Some(Some(seen)) if seen == inode && !cursor.handed_on => return false,
            Some(Some(seen)) => seen == inode,
            // A seed without an inode, or a range handed back: a position
            // that is not to be moved.
            Some(None) => return false,
            None if cursor.read_byte > 0 || cursor.rewound_for.is_some() => return false,
            None => false,
        };
        // A window of this very file is to be read again as it was cut.
        let rebuilt = self
            .cuts
            .get(path)
            .is_some_and(|cuts| cuts.values().any(|(_, of)| of.is_none_or(|of| of == inode)));
        let known = if rebuilt {
            None
        } else {
            self.renamed_to(path, inode)
        };
        let Some(known) = known else {
            if returned {
                // It left and came back, and nothing is known of it since.
                let cursor = self.cursors.entry(path.to_string()).or_default();
                let mut seen = cursor.seen.take();
                if let Some(seen) = &mut seen {
                    seen.mtime = String::new();
                }
                cursor.resume(cursor.committed_byte, seen);
            }
            return returned;
        };
        if let Some(from) = self.cursors.get_mut(&known.from_path) {
            if from.seen.as_ref().and_then(|seen| seen.inode) == Some(inode) {
                from.handed_on = true;
            }
        }
        self.leave(path);
        self.departed.retain(|other| other.inode != inode);
        if let Some(holders) = self.holders.as_mut() {
            holders.entry(inode).or_default().push(path.to_string());
        }
        let at = known.committed;
        let seen = SpoolSeen {
            inode: Some(inode),
            file_size: known.min_len,
            // Matches no stat: the spool is read, not skipped.
            mtime: String::new(),
            pages: Pages::new(Some(&known.content), Some(&known.tail)),
        };
        self.cursors
            .entry(path.to_string())
            .or_default()
            .resume(at, Some(seen));
        tracing::info!(
            path,
            from_path = %known.from_path,
            inode,
            archived_bytes = at,
            "resuming {path} at byte {at}: it is the spool this engine was reading as {} (the \
             same inode, first page and page below the read position), renamed while the engine \
             ran; its first {at} bytes are archived and are not read again",
            known.from_path
        );
        true
    }

    /// The spool `inode` at `path`, as the cursor that read it under another
    /// path knew it, when it is proven to be that spool. Of several, the one
    /// with the smallest committed point. The file is opened only when there
    /// is a candidate, that is after a rename.
    fn renamed_to(&mut self, path: &str, inode: u64) -> Option<Departed> {
        let cursors = &self.cursors;
        let holders = self.holders.get_or_insert_with(|| {
            let mut holders: HashMap<u64, Vec<String>> = HashMap::new();
            for (held, cursor) in cursors.iter().filter(|(_, c)| c.committed_byte > 0) {
                if let Some(inode) = cursor.seen.as_ref().and_then(|seen| seen.inode) {
                    holders.entry(inode).or_default().push(held.clone());
                }
            }
            holders
        });
        let held = holders.get(&inode).into_iter().flatten();
        let candidates: Vec<Departed> = held
            .filter(|held| held.as_str() != path)
            .filter_map(|held| cursors.get(held)?.known(held))
            .chain(self.departed.iter().cloned())
            .filter(|known| known.inode == inode)
            .collect();
        if candidates.is_empty() {
            return None;
        }
        let file = continuity::open_regular(Path::new(path)).ok()?;
        let (dev, _) = Waiting::of(&file.metadata().ok()?).file();
        candidates
            .into_iter()
            .filter(|known| known.left(dev) && known.proves(&file))
            .min_by_key(|known| known.committed)
    }

    /// Whether this cycle can skip opening `path` entirely (#101 — the
    /// stat-before-read mechanism #363 built for the file source, ported on
    /// the measured 2.5x: an open-seek-read-fstat per cold spool versus the
    /// one stat this replaces).
    ///
    /// A spool directory is mostly cold — a few files the collector is
    /// appending to, and history it will never touch again.
    ///
    /// THE CONDITION IS DELIBERATELY NARROW. All four must hold: the file
    /// must be the same INODE this cursor last saw, at the same SIZE, at the
    /// same MTIME, and the cursor must already have read through to that
    /// size. Anything else — an append, a truncation, a rotation that reused
    /// the name, a partial trailing line still being written (its cursor
    /// sits before the end), a file this cursor has never observed — falls
    /// through to a real read. And EQUALITY on the cursor, not `>=`: a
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
    }

    /// Stat a path without opening it, for the skip decision. A path that
    /// cannot be stat'd is NOT skipped: it is handed to the read, which
    /// reports the error properly instead of having it swallowed here as a
    /// silent skip.
    fn stat_identity(path: &str) -> Option<SpoolSeen> {
        let md = std::fs::metadata(path).ok().filter(|md| md.is_file())?;
        Some(Self::seen_of(&md))
    }

    fn seen_of(md: &std::fs::Metadata) -> SpoolSeen {
        SpoolSeen {
            inode: inode_of(md),
            file_size: md.len(),
            mtime: md
                .modified()
                .ok()
                .map(|t| {
                    let dt: chrono::DateTime<chrono::Utc> = t.into();
                    dt.to_rfc3339()
                })
                .unwrap_or_default(),
            pages: Pages::default(),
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
            content_fingerprint: seen.pages.content(),
        }
    }

    /// Read one spool file from `start`, honouring the budgets. No `&self`, so
    /// many spool files can be read CONCURRENTLY in one pass (#96 B2). Only
    /// complete (newline-terminated) lines are accepted — a partial line still
    /// being written by rsyslog is left for the next pass.
    ///
    /// `last_seen` is what the cursor last observed of the spool; the open
    /// descriptor is judged against it before any byte is read, and a rotated
    /// or truncated spool restarts at byte 0 (#558). `None` when the flag with
    /// `unproven` ended the check of its position: nothing is known of the spool
    /// or read of it.
    async fn read_slice(
        path: String,
        start: u64,
        max_records: usize,
        max_bytes: usize,
        last_seen: Option<Observed>,
        unproven: Option<(SeedProof, &Arc<AtomicBool>)>,
        cut: Option<(u64, Option<u64>)>,
    ) -> Result<Option<SpoolSlice>, SpoolReadError> {
        let mut file = continuity::open_regular_async(Path::new(&path))
            .await
            .map_err(SpoolReadError::before_judged)?;
        let md = file
            .metadata()
            .await
            .map_err(SpoolReadError::before_judged)?;
        let mut opened = Self::seen_of(&md);
        // The first page, through the same descriptor (#578; see
        // `FileSource::read_slice`).
        let head = continuity::read_head(&mut file)
            .await
            .map_err(SpoolReadError::before_judged)?;
        let content = ContentFingerprint::of(&head);
        opened.pages.set_content(content.as_ref());
        let mut discontinuity = continuity::check(
            last_seen.as_ref(),
            opened.inode,
            opened.file_size,
            &head,
            start,
        );
        // Then the page the last read stopped at, as the spool holds it now:
        // a rewrite that kept the first page, or an inode used again for a
        // spool that starts alike, shows only there (#620). Read when nothing
        // else was found, so that a failure has no finding to lose.
        let seen_tail = last_seen.as_ref().and_then(|seen| seen.tail.as_ref());
        let mut at_seen_tail = Vec::new();
        if let (None, Some(tail)) = (discontinuity, seen_tail) {
            at_seen_tail = continuity::read_ending_at(&mut file, tail.end, tail.fingerprint.len)
                .await
                .map_err(SpoolReadError::before_judged)?;
            discontinuity = continuity::check_tail(last_seen.as_ref(), &at_seen_tail);
        }
        discontinuity = match (discontinuity, unproven) {
            (None, Some((proof, stop))) => match proof.check(&file, &md, stop).await {
                Ok(Checked::Holds) => None,
                Ok(Checked::Not(why)) => Some(why),
                Ok(Checked::Stopped) => return Ok(None),
                Err(error) => {
                    return Err(SpoolReadError {
                        error,
                        restart: None,
                    })
                }
            },
            (found, _) => found,
        };
        let start = if discontinuity.is_some() { 0 } else { start };
        // A failure from here still restarts the cursor on what the judgement
        // found (see `FileSource::read_slice`, review of #564).
        let restart = discontinuity.map(|why| Box::new((why, opened.clone())));
        // The page below `start`, usually the bytes just checked. With what
        // the read returns, it gives the page this read stops at.
        let below_len = start.min(ContentFingerprint::MAX_LEN as u64);
        let below = match seen_tail {
            Some(tail)
                if discontinuity.is_none()
                    && tail.end == start
                    && tail.fingerprint.len == below_len =>
            {
                at_seen_tail
            }
            _ => match continuity::read_ending_at(&mut file, start, below_len).await {
                Ok(below) => below,
                Err(error) => {
                    return Err(SpoolReadError {
                        error: error.into(),
                        restart,
                    })
                }
            },
        };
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
            discontinuity,
            bound,
        )
        .await
        .map(|mut slice| {
            // Size and mtime after the read; the content as it was at
            // open, which an append cannot change; and the last page of what
            // was read, not of what the spool holds there now.
            let tail = Tail::at(slice.end, tail_of_read(&below, &slice.records, true));
            slice.seen.pages = Pages::new(content.as_ref(), tail.as_ref());
            if let Some((end, _)) = cut_refused {
                slice.cut = CutOutcome::Refused(end, "the spool under the range was replaced");
            }
            Some(slice)
        })
        .map_err(|error| SpoolReadError { error, restart })
    }

    async fn read_opened(
        mut file: tokio::fs::File,
        path: &str,
        start: u64,
        max_records: usize,
        max_bytes: usize,
        discontinuity: Option<Discontinuity>,
        cut: Option<u64>,
    ) -> Result<SpoolSlice, VtopError> {
        file.seek(std::io::SeekFrom::Start(start)).await?;
        // Put the whole-call byte limiter BELOW BufReader. If Take wrapped the
        // BufReader instead, its default 8 KiB fill could read far beyond a
        // small max_bytes before the outer limit observed the line.
        let read_limit = u64::try_from(max_bytes)
            .unwrap_or(u64::MAX)
            .saturating_add(1);
        let buffer_capacity = max_bytes.saturating_add(1).clamp(1, 8 * 1024);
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
            let n = (&mut reader)
                .take(limit)
                .read_until(b'\n', &mut line)
                .await?;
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
        }
        // Fingerprint the descriptor whose bytes were actually consumed. A
        // path lookup here could instead describe a replacement installed by
        // a concurrent spool rotation (#127). The whole identity comes back,
        // not only the inode: what the read OBSERVED is what the next
        // cycle's skip decision must compare against (#101).
        let seen = Self::seen_of(&reader.get_ref().get_ref().metadata().await?);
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
    seen: SpoolSeen,
    discontinuity: Option<Discontinuity>,
    /// What became of the cut the read was given (#626).
    cut: CutOutcome,
    /// Whether nothing complete was left in the spool after it.
    at_end: bool,
}

/// One spool to read in a pass, with the cursor's state as the pass began.
struct SpoolJob {
    index: usize,
    path: String,
    start: u64,
    last_seen: Option<Observed>,
    unproven: Option<SeedProof>,
    /// The bytes the check of `unproven` reads.
    checked: usize,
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
    /// The pass's bound was used up, or the engine is stopping: left for a
    /// later pass, nothing read.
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
        let (files, unseen) = self.matched()?;
        let named =
            |(path, why): (&PathBuf, &String)| (path.to_string_lossy().into_owned(), why.clone());
        if let Ok(mut last) = self.unseen.lock() {
            *last = unseen.iter().map(named).collect();
        }
        Ok(files
            .into_iter()
            .chain(unseen.into_keys())
            .map(source)
            .collect())
    }

    async fn read_batch_candidates(
        &mut self,
        source: &DiscoveredSource,
        max_records: usize,
        max_bytes: usize,
        _max_wait: Duration,
    ) -> Result<Vec<ReadResult>, VtopError> {
        let path = source.source_name.clone();
        let current = Self::stat_identity(&path);
        self.follow_rename(&path, current.as_ref().and_then(|current| current.inode));
        let start = self.cursors.entry(path.clone()).or_default().read_byte;
        // Same skip as the shared pass (#101): one stat instead of an open
        // the cycle would learn nothing from.
        if let Some(current) = current {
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
        let last_seen = self
            .cursors
            .get(&path)
            .and_then(|c| c.seen.as_ref())
            .map(SpoolSeen::observed);
        let unproven = self.cursors.get(&path).and_then(|c| c.unproven.clone());
        let cut = self.next_cut(&path, start);
        let read = Self::read_slice(
            path.clone(),
            start,
            max_records,
            max_bytes,
            last_seen,
            unproven.map(|proof| (proof, &self.stop_checks)),
            cut,
        );
        match read.await {
            Ok(Some(slice)) => {
                let (read, reached) = self.apply_slice(&path, slice);
                let mut reads = vec![read];
                if reached {
                    // The read of one spool alone is not a bounded pass.
                    let mut room = usize::MAX;
                    self.read_on_after_cuts(&path, &mut reads, max_records, max_bytes, &mut room)
                        .await;
                }
                Ok(reads)
            }
            Ok(None) => Ok(Vec::new()),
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
            // A directory that could not be listed is in the list for its
            // error, and has nothing to wait for a turn with.
            let md = std::fs::metadata(&path).ok().filter(|md| md.is_file());
            // Before its turn: what is archived of a renamed spool takes no
            // room in the pass.
            self.follow_rename(&path, md.as_ref().and_then(inode_of));
            let cursor = self.cursors.entry(path.clone()).or_default();
            let start = cursor.read_byte;
            let found = md.as_ref().map(Waiting::of);
            match (md.as_ref().map(Self::seen_of), found) {
                (Some(current), Some(found)) if Self::can_skip(cursor, &current) => {
                    skipped.push((index, path, start, current));
                    unchanged.push(found);
                }
                (current, found) => {
                    let last_seen = cursor.seen.as_ref().map(SpoolSeen::observed);
                    let want = current.map_or(0, |current| {
                        let inode = last_seen.as_ref().and_then(|seen| seen.inode);
                        let same = current.inode.is_some() && current.inode == inode;
                        if same && current.file_size >= start {
                            current.file_size - start
                        } else {
                            current.file_size
                        }
                    });
                    let unproven = cursor.unproven.clone();
                    let checked = match (&unproven, &md) {
                        (Some(proof), Some(md)) => proof.cost(md),
                        _ => 0,
                    };
                    let cut = self.next_cut(&path, start);
                    jobs.push(SpoolJob {
                        index,
                        path,
                        start,
                        last_seen,
                        unproven,
                        checked,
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

        let to_check = jobs.iter().filter(|job| job.checked > 0);
        let to_check: Vec<String> = to_check.map(|job| job.path.clone()).collect();
        let stop = self.stop_checks.clone();
        let stopping = || stop.load(Ordering::Relaxed);
        if !to_check.is_empty() && self.checking_since.is_none() && !stopping() {
            self.checking_since = Some(started);
            tracing::info!(
                spools = to_check.len(),
                bytes = jobs.iter().map(|job| job.checked as u64).sum::<u64>(),
                "checking the spools that changed since they were archived, each against its last \
                 archived range, before they are read on"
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
                let stop = &stop;
                async move {
                    SpoolRead {
                        index: job.index,
                        order,
                        path: job.path.clone(),
                        begun: job.begun(),
                        found: job.found,
                        outcome: Self::run_job(job, max_records, max_bytes, turn, stop).await,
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
                    let (read, reached) = self.apply_slice(&path, slice);
                    let mut reads = vec![read];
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
        let settled = |path: &String| self.cursors.get(path).is_none_or(|c| c.unproven.is_none());
        let left = to_check.iter().filter(|path| !settled(path)).count();
        if left == 0 || stopping() {
            if let Some(since) = self.checking_since.take() {
                let elapsed_ms = since.elapsed().as_millis() as u64;
                if left == 0 {
                    tracing::info!(elapsed_ms, "checked the spools that changed");
                } else {
                    tracing::info!(
                        elapsed_ms,
                        spools_left = left,
                        "stopping before every spool that changed is checked. Nothing was read of \
                         the ones left; the next start checks them"
                    );
                }
            }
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
        // Built from the committed points, which this moves.
        self.holders = None;
        // See `FileSource::commit_progress`: a batch read before a rotation or
        // truncation must not carry the restarted cursor to an offset in a
        // spool that is no longer there (#558), nor one read before a
        // replacement at the same inode (#578).
        let (current_inode, current_size, current_head) = match continuity::probe(Path::new(path)) {
            Some((md, head)) => (inode_of(&md), md.len(), head),
            None => (None, 0, Vec::new()),
        };
        let generation = self
            .cursors
            .entry(path.clone())
            .or_default()
            .generations
            .settle(*start_byte, *end_byte);
        if generation != continuity::Settled::Stale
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
                // Its own range was checked, not the seed's.
                c.unproven = None;
                let prior = c.seen.as_ref();
                let inode = (*marker_inode)
                    .or(prior.and_then(|seen| seen.inode))
                    .or(current_inode);
                let kept = prior.filter(|seen| seen.inode == inode);
                let content = marker_content
                    .clone()
                    .or_else(|| kept.and_then(|seen| seen.pages.content()));
                let tail = kept.and_then(|seen| seen.pages.tail());
                c.seen = Some(SpoolSeen {
                    inode,
                    file_size: marker_file_size.unwrap_or(0),
                    mtime: String::new(),
                    pages: Pages::new(content.as_ref(), tail.as_ref()),
                });
            }
            tracing::info!(path, end_byte, "syslog spool progress committed");
        } else {
            tracing::warn!(
                path,
                end_byte,
                "committed batch belongs to a spool that was rotated or truncated since it was read; \
                 the archive has it, the read position is left on the current spool"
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
        let c = self.cursors.entry(path.clone()).or_default();
        let replay_byte = (*start_byte).max(c.committed_byte);
        if replay_byte > metadata.len() {
            return Err(VtopError::Source(format!(
                "cannot replay syslog spool {path} at byte {replay_byte}: file length is {} (truncated)",
                metadata.len()
            )));
        }
        // The same inode, other first bytes: replaced in place (#578).
        if let Some(content) = marker_content {
            let head = continuity::read_head(&mut file).await?;
            if !content.matches_head(&head) {
                return Err(VtopError::Source(format!(
                    "cannot replay syslog spool {path}: its first {} bytes are not the ones \
                     this range was read after (replaced at the same inode)",
                    content.len
                )));
            }
        }
        // The same first bytes, but not the page the last read stopped at:
        // rewritten in place since (#620). The marker does not record one.
        let seen = c.seen.as_ref().filter(|seen| seen.inode == current_inode);
        if let Some(tail) = seen.and_then(|seen| seen.pages.tail()) {
            let len = tail.fingerprint.len;
            let bytes = continuity::read_ending_at(&mut file, tail.end, len).await?;
            if !tail.fingerprint.matches_bytes(&bytes) {
                return Err(VtopError::Source(format!(
                    "cannot replay syslog spool {path}: the {len} bytes before byte {} are not \
                     the ones that were read there (rewritten at the same inode)",
                    tail.end
                )));
            }
        }
        c.read_byte = replay_byte;
        c.handed_on = false;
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
        let (identity, content) = match c.rewound_for {
            // A rewind checked the marker against the spool it rewound.
            Some((inode, at)) if at == c.read_byte => (Some(inode), None),
            _ => (
                c.seen.as_ref().and_then(|seen| seen.inode),
                c.seen.as_ref().and_then(|seen| seen.pages.content()),
            ),
        };
        if marker_inode.is_some() && identity != *marker_inode {
            return None;
        }
        // The cursor read other content at that inode since (#578) - or
        // content its fingerprint cannot be compared with (a file under one
        // page fingerprints a different length as it grows): unverified is
        // answered as unknown, the conservative answer (review of #578).
        if content
            .as_ref()
            .zip(marker_content.as_ref())
            .is_some_and(|(seen, marker)| seen.same_content(marker) != Some(true))
        {
            return None;
        }
        Some(i128::from(c.read_byte))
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
        if c.unproven.is_some() {
            return None;
        }
        let seen = c.seen.as_ref()?;
        if seen.inode != Some(*marker_inode) {
            return None;
        }
        let seen_content = &seen.pages.content()?;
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
        // (review of #567, Codex). So must the page be that the cursor last
        // stopped at, once it has read the spool; a marker records none.
        let tail = seen.pages.tail();
        let proven = continuity::proves_at_path(
            Path::new(path),
            &continuity::Identity {
                inode: *marker_inode,
                contents: &[seen_content, marker_content],
                tails: &tail.iter().collect::<Vec<_>>(),
                min_len: c
                    .committed_byte
                    .max(seen.file_size)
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
    use std::io::Write;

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
        };
        let mut s = SyslogSpoolSource::new(vec![path.clone()]);
        s.seed_committed_from(&path, 40, Some(inode), Some(100), content);
        assert_eq!(s.committed_through(&marker), Some(40), "the spool read");
        // A seed that is still to be checked retires nothing.
        let mut unproven = seeded_with(std::slice::from_ref(&path), 40, &old[..40]);
        assert_eq!(unproven.committed_through(&marker), None);
        unproven.cursors.get_mut(&path).unwrap().unproven = None;
        assert!(unproven.committed_through(&marker).is_some());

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

    fn seen(inode: Option<u64>, file_size: u64, mtime: &str) -> SpoolSeen {
        SpoolSeen {
            inode,
            file_size,
            mtime: mtime.to_string(),
            pages: Pages::default(),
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
        };
        let mut spool = SyslogSpoolSource::new(vec![path.clone()]);
        assert_eq!(spool.read_position(&marker(Some(inode))), None);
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
        s.seed_committed_from(&paths[2], 8, seen.inode, Some(8), seen.pages.content());
        paths.extend(spools_in(dir.path(), "b", 2, |_| String::new()));
        assert!(bounded(&mut s, &paths, limit(0)).await.is_empty());
        assert!(s.deferred_last_pass().is_empty(), "none needs a turn");
        paths.extend(spools_in(dir.path(), "c", 2, |_| "no newline".into()));
        paths.extend(spools_in(dir.path(), "d", 2, |i| format!("new {i}\n")));
        assert_eq!(bounded(&mut s, &paths, limit(2)).await, [7, 8]);
        assert!(s.deferred_last_pass().is_empty(), "nothing with new data");
    }

    /// A source seeded with the first `end` bytes of each spool archived, by a
    /// row created just now for an object of `held`.
    fn seeded_with(paths: &[String], end: usize, held: &[u8]) -> SyslogSpoolSource {
        let mut s = SyslogSpoolSource::new(vec![]);
        for path in paths {
            let head = std::fs::read(path).unwrap();
            let inode = inode_of(&std::fs::metadata(path).unwrap());
            let content = ContentFingerprint::of(&head[..end]);
            s.seed_committed_from(path, end as u64, inode, Some(end as u64), content);
            s.prove_seed_by(
                path,
                SeedProof {
                    start_byte: 0,
                    end_byte: end as u64,
                    size: Some(end as u64),
                    created_at: Utc::now(),
                    object_digest: vtop_core::checksum::sha256_bytes(held),
                    compression: CompressionType::None,
                    level: 0,
                },
            );
        }
        s
    }

    /// A spool that cannot be read is neither the archived one nor another:
    /// its position is not used and not dropped until it can be.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_spool_that_cannot_be_read_is_decided_later() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        for (held, state, lines) in [
            ("one\n", SeedState::Settled, vec!["two"]),
            ("ONE\n", SeedState::Refused, vec!["one", "two"]),
        ] {
            let paths = spools_in(dir.path(), "f", 1, |_| "one\ntwo\n".to_owned());
            let path = &paths[0];
            let mode = |bits| {
                let mode = std::fs::Permissions::from_mode(bits);
                std::fs::set_permissions(path, mode).unwrap();
            };
            let mut s = seeded_with(&paths, 4, held.as_bytes());
            mode(0);
            if std::fs::File::open(path).is_ok() {
                return; // Run as root: nothing is unreadable.
            }
            assert_eq!(s.settle_seed(path).await, SeedState::Undecided);
            s.read_batch_candidates(&sources(&paths)[0], 100, 100, Duration::ZERO)
                .await
                .unwrap_err();
            let cursor = &s.cursors[path];
            assert!(cursor.unproven.is_some() && cursor.read_byte == 4);
            mode(0o600);
            // By the first read, or asked for before it.
            let mut asked = seeded_with(&paths, 4, held.as_bytes());
            assert_eq!(asked.settle_seed(path).await, state);
            for s in [&mut s, &mut asked] {
                let report = s
                    .read_all_batch_candidates(&sources(&paths), 100, 100, Duration::ZERO)
                    .await
                    .unwrap();
                let reads = report.outcomes[0].result.as_ref().unwrap();
                let got: Vec<_> = reads[0]
                    .records
                    .iter()
                    .map(|r| String::from_utf8_lossy(r))
                    .collect();
                assert_eq!(got, lines);
                assert!(s.cursors[path].unproven.is_none());
            }
        }
    }

    /// What the checks read counts as bytes of the pass: a start over many
    /// changed spools does not check them all in one.
    #[tokio::test]
    async fn the_checks_of_seeded_positions_are_within_the_bound_of_a_pass() {
        let dir = tempfile::tempdir().unwrap();
        let archived = "x".repeat(999) + "\n";
        let paths = spools_in(dir.path(), "f", 5, |_| archived.clone() + "new\n");
        let mut s = seeded_with(&paths, 1000, archived.as_bytes());
        let room = PassLimit {
            files: 100,
            bytes: 2500,
        };
        let mut checked = Vec::new();
        for _ in 0..3 {
            s.limit_next_pass(Some(room), HashSet::new());
            s.read_all_batch_candidates(&sources(&paths), 100, 1 << 20, Duration::ZERO)
                .await
                .unwrap();
            let left = paths.iter().filter(|p| s.cursors[*p].unproven.is_some());
            checked.push(5 - left.count());
        }
        assert_eq!(checked, [2, 4, 5]);
    }

    /// A spool that is written again after its range is read and before the
    /// check ends is not taken for the archived one. One that grows meanwhile,
    /// as a spool in use does, is.
    #[test]
    fn a_spool_written_again_during_its_check_is_not_the_archived_one() {
        let dir = tempfile::tempdir().unwrap();
        let archived: String = (0..300).map(|i| format!("{i:>63}\n")).collect();
        let same_page = |rest: &str| format!("{}{rest}", &archived[..4096]);
        let other = "x\n".repeat(20_000);
        for (name, now, holds) in [
            ("untouched", None, true),
            ("grown", Some(format!("{archived}more\n")), true),
            ("same bytes again", Some(archived.clone()), true),
            ("longer", Some(same_page(&other)), false),
            (
                "of the same length",
                Some(same_page(&other)[..19_200].into()),
                false,
            ),
            ("shorter", Some(archived[..9600].to_owned()), false),
            (
                "another first page",
                Some(format!("y{}", &archived[1..])),
                false,
            ),
        ] {
            let path = dir.path().join("spool");
            std::fs::write(&path, &archived).unwrap();
            let proof = SeedProof {
                start_byte: 6400,
                end_byte: archived.len() as u64,
                size: None,
                created_at: Utc::now(),
                object_digest: vtop_core::checksum::sha256_bytes(&archived.as_bytes()[6400..]),
                compression: CompressionType::None,
                level: 0,
            };
            let file = std::fs::File::open(&path).unwrap();
            let md = file.metadata().unwrap();
            // Later than the ctime of the first content, however coarse.
            std::thread::sleep(Duration::from_millis(20));
            let again = || {
                if let Some(now) = now {
                    std::fs::write(&path, now).unwrap();
                }
            };
            let stop = AtomicBool::new(false);
            let found = proof.compare(file, &md, &stop, again).unwrap();
            assert_eq!(found, Some(holds), "{name}");
        }
    }

    /// Ended between two of its reads, a check says nothing of the spool,
    /// whatever it read so far and whatever the rest holds.
    #[test]
    fn a_check_of_a_spool_that_is_cut_short_says_nothing_of_it() {
        /// Sets the flag with its `.1`th read.
        struct StopAt<'a>(&'a [u8], usize, &'a AtomicBool);
        impl std::io::Read for StopAt<'_> {
            fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
                self.1 -= 1;
                self.2.store(self.1 == 0, Ordering::Relaxed);
                std::io::Read::read(&mut self.0, buf)
            }
        }
        let archived = format!("{}\n", "x".repeat(99)).repeat(3000);
        let proof = SeedProof {
            start_byte: 0,
            end_byte: archived.len() as u64,
            size: None,
            created_at: Utc::now(),
            object_digest: vtop_core::checksum::sha256_bytes(archived.as_bytes()),
            compression: CompressionType::None,
            level: 0,
        };
        let changed = archived.replacen('x', "y", 1);
        for (spool, holds) in [(&archived, true), (&changed, false)] {
            // 300,000 bytes, 64 KiB at a time: five reads.
            for (at, found) in [(1, None), (3, None), (100, Some(holds))] {
                let stop = AtomicBool::new(false);
                let spool = StopAt(spool.as_bytes(), at, &stop);
                assert_eq!(proof.compresses(spool, &stop).unwrap(), found, "{at}");
            }
        }
    }

    /// The engine stops: a pass leaves the spools it did not check as it found
    /// them, and reads the one that needs no check in the room they give back.
    #[tokio::test]
    async fn a_pass_that_is_told_to_stop_leaves_the_spools_it_has_to_check() {
        let dir = tempfile::tempdir().unwrap();
        // They hold what was archived of them, or they do not.
        for (held, lines) in [("one\n", 1), ("ONE\n", 2)] {
            let mut paths = spools_in(dir.path(), "f", 2, |_| "one\ntwo\n".to_owned());
            let mut s = seeded_with(&paths, 4, held.as_bytes());
            paths.extend(spools_in(dir.path(), "g", 1, |_| "new\n".to_owned()));
            let stop = s.stop_of_checks();
            stop.store(true, Ordering::Relaxed);
            let one = s
                .read_batch_candidates(&sources(&paths)[0], 100, 100, Duration::ZERO)
                .await
                .unwrap();
            assert!(one.is_empty());
            let one_file = PassLimit {
                files: 1,
                bytes: 100,
            };
            for room in [None, Some(one_file)] {
                s.cursors.remove(&paths[2]);
                s.limit_next_pass(room, HashSet::new());
                let report = s
                    .read_all_batch_candidates(&sources(&paths), 100, 100, Duration::ZERO)
                    .await
                    .unwrap();
                let read = |i: usize| report.outcomes[i].result.as_ref().unwrap();
                // Not an empty read: that would say the spool has no more.
                assert!(read(0).is_empty() && read(1).is_empty());
                assert_eq!(read(2)[0].records, [b"new"]);
                assert_eq!(s.deferred_last_pass(), [0, 1]);
                for path in &paths[..2] {
                    let cursor = &s.cursors[path];
                    assert!(cursor.unproven.is_some() && cursor.read_byte == 4);
                }
            }
            stop.store(false, Ordering::Relaxed);
            let report = s
                .read_all_batch_candidates(&sources(&paths[..2]), 100, 100, Duration::ZERO)
                .await
                .unwrap();
            for outcome in report.outcomes {
                assert_eq!(outcome.result.unwrap()[0].records.len(), lines);
            }
        }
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
                pages: Pages::default(),
            },
            discontinuity: None,
            cut: CutOutcome::None,
        };
        let read = spool(JobOutcome::Read(Ok(slice), false)).held().unwrap();
        assert_eq!((read.inode, read.size), (4_711, 99));
        let left = spool(JobOutcome::Deferred).held().unwrap();
        assert_eq!(left.file(), found.file());
    }

    // ---- rewritten in place, keeping the first page (#620) ------------------

    /// A first page that every spool of a kind starts with.
    fn header() -> String {
        format!("{}\n", "# the same header\n".repeat(300))
    }

    async fn read_lines(s: &mut SyslogSpoolSource, path: &str) -> Vec<String> {
        spool_lines(&read_one(s, path).await)
    }

    async fn read_one(s: &mut SyslogSpoolSource, path: &str) -> Vec<ReadResult> {
        s.read_batch_candidates(&spool_source(path), 100_000, 1 << 20, Duration::ZERO)
            .await
            .unwrap()
    }

    async fn commit(s: &mut SyslogSpoolSource, reads: &[ReadResult]) {
        for read in reads.iter().filter(|read| !read.is_empty()) {
            s.commit_progress(&read.progress_end).await.unwrap();
        }
    }

    /// A source that has read these spools to their ends and committed them,
    /// as a running engine has by the time they are rotated.
    async fn archived(paths: &[&str]) -> SyslogSpoolSource {
        let mut s = SyslogSpoolSource::new(vec![]);
        for path in paths {
            let reads = read_one(&mut s, path).await;
            commit(&mut s, &reads).await;
        }
        s
    }

    /// A spool rewritten in place with the same first page was read on from
    /// the old position: the new bytes below it were in no object. The page
    /// below the position tells.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_spool_rewritten_behind_its_first_page_is_read_from_byte_zero() {
        let old = format!("{}one\ntwo\n", header());
        for (what, new) in [
            ("longer", format!("{}ONE\nTWO\nthree\n", header())),
            ("as long", format!("{}ONE\nTWO\n", header())),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("a.log").to_string_lossy().into_owned();
            std::fs::write(&path, &old).unwrap();
            let mut s = archived(&[&path]).await;
            // Past a coarse filesystem clock's tick, so that the mtime moves.
            tokio::time::sleep(Duration::from_millis(50)).await;
            std::fs::write(&path, &new).unwrap();
            let all: Vec<&str> = new.lines().collect();
            assert_eq!(read_lines(&mut s, &path).await, all, "{what}");
            append(&path, "more\n");
            assert_eq!(read_lines(&mut s, &path).await, ["more"], "{what}");
        }
    }

    /// The page is of what the read returned, also where the read is shorter
    /// than a page, starts in one, or ends before the spool does.
    #[tokio::test]
    async fn a_spool_that_only_grows_is_never_taken_for_a_rewritten_one() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("a.log").to_string_lossy().into_owned();
        std::fs::write(&path, "").unwrap();
        let mut s = SyslogSpoolSource::new(vec![]);
        let (mut wrote, mut read) = (Vec::new(), Vec::new());
        for n in 0..60 {
            let line = format!("{n} {}", "x".repeat(n * 37 % 900));
            append(&path, &format!("{line}\n"));
            wrote.push(line);
            if n % 3 == 0 {
                let reads = s
                    .read_batch_candidates(&spool_source(&path), 2, 1 << 20, Duration::ZERO)
                    .await
                    .unwrap();
                read.extend(spool_lines(&reads));
            }
            append(&path, "part");
            read.extend(read_lines(&mut s, &path).await);
            append(&path, "\n");
            wrote.push("part".into());
        }
        read.extend(read_lines(&mut s, &path).await);
        assert_eq!(read, wrote);
    }

    /// What a read found of a rewrite stays found when the read then fails.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_rewrite_found_by_a_read_that_then_fails_still_restarts_the_cursor() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("a.log").to_string_lossy().into_owned();
        std::fs::write(&path, format!("{}one\n", header())).unwrap();
        let mut s = archived(&[&path]).await;
        std::fs::write(&path, format!("{}ONE\nTWO\n", header())).unwrap();
        s.read_batch_candidates(&spool_source(&path), 100, 5, Duration::ZERO)
            .await
            .expect_err("the first line is longer than the budget");
        let cursor = &s.cursors[&path];
        assert_eq!((cursor.read_byte, cursor.committed_byte), (0, 0));
        assert!(read_lines(&mut s, &path).await.contains(&"ONE".into()));
    }

    /// A range handed back after its spool was rewritten in place cannot be
    /// read again. It was accepted, and the new bytes were read in its place
    /// with no word about the range. Nor is there a committed point to judge
    /// a range by.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_range_of_a_spool_rewritten_behind_its_first_page_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("a.log").to_string_lossy().into_owned();
        std::fs::write(&path, format!("{}one\n", header())).unwrap();
        let mut s = archived(&[&path]).await;
        append(&path, "two\n");
        let failed = read_one(&mut s, &path).await;
        let marker = &failed[0].progress_start;
        assert_eq!(
            s.committed_through(marker),
            Some(header().len() as i128 + 4)
        );
        s.replay_from_marker(marker).await.unwrap();
        assert_eq!(read_lines(&mut s, &path).await, ["two"]);

        std::fs::write(&path, format!("{}ONE\nTWO\nthree\n", header())).unwrap();
        assert_eq!(s.committed_through(marker), None);
        let refused = s.replay_from_marker(marker).await.unwrap_err();
        assert!(refused.to_string().contains("rewritten"), "{refused}");
        let next = read_lines(&mut s, &path).await;
        assert!(next.contains(&"ONE".into()), "from byte 0: {next:?}");
    }

    // ---- renamed while the engine runs --------------------------------------

    /// `app.log` is archived, gets one more line and is renamed. Under its new
    /// name it was read from byte 0, and archived twice. It goes on at its
    /// committed end, in whatever order and by whichever read the paths come.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_renamed_spool_goes_on_at_its_committed_end() {
        for case in 0..5 {
            let dir = tempfile::tempdir().unwrap();
            let p = |name: &str| dir.path().join(name).to_string_lossy().into_owned();
            let (at, rotated) = (p("app.log"), p("app.log.1"));
            std::fs::write(&at, "one\ntwo\n").unwrap();
            let mut s = archived(&[&at]).await;
            append(&at, "three\n");
            std::fs::rename(&at, &rotated).unwrap();
            if case > 0 {
                std::fs::write(&at, "fresh\n").unwrap();
            }
            let got = match case {
                0 => vec![read_lines(&mut s, &rotated).await],
                1 => vec![
                    read_lines(&mut s, &at).await,
                    read_lines(&mut s, &rotated).await,
                ],
                2 => {
                    let resumed = read_lines(&mut s, &rotated).await;
                    vec![read_lines(&mut s, &at).await, resumed]
                }
                3 => pass_lines(&mut s, &[&at, &rotated], None).await,
                _ => {
                    let mut got = pass_lines(&mut s, &[&rotated, &at], None).await;
                    got.reverse();
                    got
                }
            };
            let want: &[&[&str]] = if case > 0 {
                &[&["fresh"], &["three"]]
            } else {
                &[&["three"]]
            };
            assert_eq!(got, want, "case {case}");
            assert!(read_lines(&mut s, &rotated).await.is_empty(), "case {case}");
        }
    }

    /// The lines each of `paths` returned in one pass over them.
    async fn pass_lines(
        s: &mut SyslogSpoolSource,
        paths: &[&str],
        bound: Option<PassLimit>,
    ) -> Vec<Vec<String>> {
        let paths: Vec<String> = paths.iter().map(ToString::to_string).collect();
        let report = pass(s, &paths, bound, 1 << 20).await;
        let mut outcomes = report.outcomes;
        outcomes.sort_by_key(|outcome| outcome.source_index);
        for outcome in &outcomes {
            commit(s, outcome.result.as_ref().unwrap()).await;
        }
        let lines = |o: &SourceReadOutcome| spool_lines(o.result.as_ref().unwrap());
        outcomes.iter().map(lines).collect()
    }

    /// A rotation that renumbers the old spools moves every one of them. Each
    /// goes on where it was archived, also when a pass has room for one spool
    /// only, and round after round: every line is read once.
    #[cfg(unix)]
    #[tokio::test]
    async fn spools_that_are_all_renumbered_at_once_each_go_on() {
        for (bound, turned) in [(None, false), (None, true), (Some(limit(1)), false)] {
            let dir = tempfile::tempdir().unwrap();
            let name = |n: usize| match n {
                0 => dir.path().join("app.log").to_string_lossy().into_owned(),
                n => format!("{}.{n}", dir.path().join("app.log").display()),
            };
            let mut s = SyslogSpoolSource::new(vec![]);
            let (mut wrote, mut read) = (Vec::new(), Vec::new());
            for round in 0..6 {
                for n in (0..4).rev().filter(|n| Path::new(&name(*n)).exists()) {
                    std::fs::rename(name(n), name(n + 1)).unwrap();
                    // Its writer has it open still.
                    append(&name(n + 1), &format!("late {round} {n}\n"));
                    wrote.push(format!("late {round} {n}"));
                }
                std::fs::write(name(0), format!("new {round}\n")).unwrap();
                wrote.push(format!("new {round}"));
                let mut names: Vec<String> =
                    (0..5).map(name).filter(|p| Path::new(p).exists()).collect();
                if turned {
                    names.reverse();
                }
                let names: Vec<&str> = names.iter().map(String::as_str).collect();
                for _ in 0..if bound.is_some() { names.len() } else { 1 } {
                    read.extend(pass_lines(&mut s, &names, bound).await.concat());
                }
            }
            wrote.sort_unstable();
            read.sort_unstable();
            assert_eq!(read, wrote, "bound={bound:?} turned={turned}");
        }
    }

    /// What is archived of a renamed spool takes no room in a bounded pass,
    /// and what is not is all it takes.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_renamed_spool_takes_room_only_for_what_is_not_archived() {
        let dir = tempfile::tempdir().unwrap();
        let p = |name: &str| dir.path().join(name).to_string_lossy().into_owned();
        let (done, grown, fresh) = (p("a.log"), p("b.log"), p("c.log"));
        for path in [&done, &grown] {
            std::fs::write(path, "x".repeat(99) + "\n").unwrap();
        }
        let mut s = archived(&[&done, &grown]).await;
        append(&grown, "123456789\n");
        for path in [&done, &grown] {
            std::fs::rename(path, format!("{path}.1")).unwrap();
        }
        std::fs::write(&fresh, "987654321\n").unwrap();
        let names = [format!("{done}.1"), format!("{grown}.1"), fresh];
        let names: Vec<&str> = names.iter().map(String::as_str).collect();
        let room = PassLimit {
            files: 2,
            bytes: 20,
        };
        assert_eq!(
            pass_lines(&mut s, &names, Some(room)).await,
            [vec![], vec!["123456789"], vec!["987654321"]]
        );
    }

    /// A window read and not committed when its spool is renamed is read again
    /// under the new name: the spool goes on at the COMMITTED point. Whether
    /// the window commits or fails later, it does not move the new cursor.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_window_in_flight_when_its_spool_is_renamed_is_read_again() {
        for fails in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let p = |name: &str| dir.path().join(name).to_string_lossy().into_owned();
            let (at, rotated) = (p("app.log"), p("app.log.1"));
            std::fs::write(&at, "one\n").unwrap();
            let mut s = archived(&[&at]).await;
            append(&at, "two\n");
            let in_flight = read_one(&mut s, &at).await;
            append(&at, "three\n");
            std::fs::rename(&at, &rotated).unwrap();
            std::fs::write(&at, "fresh\n").unwrap();
            let resumed = read_one(&mut s, &rotated).await;
            assert_eq!(spool_lines(&resumed), ["two", "three"], "fails={fails}");
            if fails {
                let marker = &in_flight[0].progress_start;
                assert!(s.replay_from_marker(marker).await.is_err());
            } else {
                commit(&mut s, &in_flight).await;
            }
            assert_eq!(s.cursors[&rotated].committed_byte, 4, "fails={fails}");
            commit(&mut s, &resumed).await;
            assert_eq!(s.cursors[&rotated].committed_byte, 14, "fails={fails}");
            assert_eq!(read_lines(&mut s, &at).await, ["fresh"], "fails={fails}");
        }
    }

    /// Whatever is not proven to be the spool that was read is read from byte
    /// 0: a duplicate at worst, never a skip.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_spool_under_a_new_name_that_is_not_proven_is_read_from_the_start() {
        let old = format!("{}one\ntwo\n", header());
        for (what, now) in [
            ("other first page", "ONE\ntwo\nthree\n".repeat(900)),
            // As when the inode of a removed spool is used again.
            (
                "the same first page",
                format!("{}ONE\nTWO\nthree\n", header()),
            ),
            ("cut", format!("{}one\n", header())),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let p = |name: &str| dir.path().join(name).to_string_lossy().into_owned();
            let (at, rotated) = (p("app.log"), p("app.log.1"));
            std::fs::write(&at, &old).unwrap();
            let mut s = archived(&[&at]).await;
            std::fs::rename(&at, &rotated).unwrap();
            // In place, so the inode is the one that was read.
            std::fs::write(&rotated, &now).unwrap();
            let all: Vec<&str> = now.lines().collect();
            assert_eq!(read_lines(&mut s, &rotated).await, all, "{what}");
        }
    }

    /// Nothing is committed yet, or the last read is not known (a restart's
    /// seed, before the first read): from byte 0.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_spool_with_nothing_known_of_it_is_read_from_the_start_under_a_new_name() {
        for seeded in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let p = |name: &str| dir.path().join(name).to_string_lossy().into_owned();
            let (at, rotated) = (p("app.log"), p("app.log.1"));
            std::fs::write(&at, "one\n").unwrap();
            let mut s = SyslogSpoolSource::new(vec![]);
            let read = read_one(&mut s, &at).await;
            if seeded {
                let ProgressMarker::SyslogSpool {
                    inode,
                    file_size,
                    content_fingerprint,
                    ..
                } = read[0].progress_end.clone()
                else {
                    unreachable!()
                };
                s = SyslogSpoolSource::new(vec![]);
                s.seed_committed_from(&at, 4, inode, file_size, content_fingerprint);
            }
            std::fs::rename(&at, &rotated).unwrap();
            assert_eq!(read_lines(&mut s, &rotated).await, ["one"], "{seeded}");
        }
    }

    /// Two cursors knew the spool, each under a name it has no more. Only what
    /// they know of the content that is in it now counts, and of two that do,
    /// the lower committed point.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_spool_known_under_two_names_goes_on_at_the_lower_proven_point() {
        for rewritten in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let p = |name: &str| dir.path().join(name).to_string_lossy().into_owned();
            let (first, second, third) = (p("a.log"), p("b.log"), p("c.log"));
            std::fs::write(&first, "one\n").unwrap();
            let mut s = archived(&[&first]).await;
            if rewritten {
                std::fs::rename(&first, &second).unwrap();
                std::fs::write(&second, "ONE\nTWO\n").unwrap();
            } else {
                std::fs::hard_link(&first, &second).unwrap();
                append(&second, "two\n");
            }
            let reads = read_one(&mut s, &second).await;
            commit(&mut s, &reads).await;
            assert_eq!(s.cursors[&first].committed_byte, 4, "{rewritten}");
            assert_eq!(s.cursors[&second].committed_byte, 8, "{rewritten}");
            std::fs::rename(&second, &third).unwrap();
            if !rewritten {
                std::fs::remove_file(&first).unwrap();
            }
            append(&third, "three\n");
            let want: &[&str] = if rewritten {
                &["three"]
            } else {
                &["two", "three"]
            };
            assert_eq!(read_lines(&mut s, &third).await, want, "{rewritten}");
        }
    }

    /// The page the last read ended at does not reach the committed point: it
    /// proves nothing of what is between.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_page_below_the_committed_point_does_not_prove_a_renamed_spool() {
        let dir = tempfile::tempdir().unwrap();
        let p = |name: &str| dir.path().join(name).to_string_lossy().into_owned();
        let (at, rotated) = (p("app.log"), p("app.log.1"));
        std::fs::write(&at, "one\n").unwrap();
        let mut s = archived(&[&at]).await;
        append(&at, "two\n");
        s.cursors.get_mut(&at).unwrap().committed_byte = 8;
        std::fs::rename(&at, &rotated).unwrap();
        assert_eq!(read_lines(&mut s, &rotated).await, ["one", "two"]);
    }

    /// A spool that is back under its name and has a window to rebuild there
    /// is read from its own committed point, not from the one above the
    /// window that it reached under the other name.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_window_to_rebuild_is_read_when_its_spool_is_back() {
        let dir = tempfile::tempdir().unwrap();
        let p = |name: &str| dir.path().join(name).to_string_lossy().into_owned();
        let (at, aside) = (p("app.log"), p("app.log.1"));
        std::fs::write(&at, "one\n").unwrap();
        let mut s = archived(&[&at]).await;
        append(&at, "two\n");
        let window = read_one(&mut s, &at).await;
        std::fs::rename(&at, &aside).unwrap();
        let reads = read_one(&mut s, &aside).await;
        commit(&mut s, &reads).await;
        std::fs::rename(&aside, &at).unwrap();
        append(&at, "three\n");
        let range = ReplayRange {
            start: window[0].progress_start.clone(),
            end: window[0].progress_end.clone(),
        };
        assert_eq!(s.bound_replays(&[range]), [true]);
        let reads = read_one(&mut s, &at).await;
        let lines: Vec<_> = reads.iter().map(|r| r.records.len()).collect();
        assert_eq!(lines, [1, 1], "the window as it was cut, and what follows");
        assert_eq!(spool_lines(&reads), ["two", "three"]);
    }

    /// A hard link beside the path is a source of its own (#378), and a copy
    /// (`copytruncate`) has another inode: both are read from byte 0, and the
    /// first path as before.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_link_and_a_copy_are_not_a_renamed_spool() {
        for copied in [false, true] {
            for old_first in [false, true] {
                let dir = tempfile::tempdir().unwrap();
                let p = |name: &str| dir.path().join(name).to_string_lossy().into_owned();
                let (at, other) = (p("app.log"), p("app.log.1"));
                std::fs::write(&at, "one\n").unwrap();
                let mut s = archived(&[&at]).await;
                append(&at, "two\n");
                let own = if copied {
                    std::fs::copy(&at, &other).unwrap();
                    std::fs::write(&at, "three\n").unwrap();
                    "three"
                } else {
                    std::fs::hard_link(&at, &other).unwrap();
                    "two"
                };
                let mut paths = [at.as_str(), other.as_str()];
                if !old_first {
                    paths.reverse();
                }
                let mut got = pass_lines(&mut s, &paths, None).await;
                if !old_first {
                    got.reverse();
                }
                assert_eq!(got, [vec![own], vec!["one", "two"]], "copied={copied}");
            }
        }
    }

    /// A name that comes back. The spool goes on where it is archived under
    /// the name it had meanwhile, or, when that is not known, at its own
    /// committed point. Not at its own read position: a window that was in
    /// flight at the rename can have failed with no spool at the path.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_spool_that_gets_its_name_back_goes_on_at_what_is_archived_of_it() {
        for (read_on, forgotten) in [(false, false), (true, false), (true, true)] {
            let dir = tempfile::tempdir().unwrap();
            let p = |name: &str| dir.path().join(name).to_string_lossy().into_owned();
            let (at, aside) = (p("app.log"), p("app.log.1"));
            std::fs::write(&at, "one\n").unwrap();
            let mut s = archived(&[&at]).await;
            append(&at, "two\n");
            read_one(&mut s, &at).await;
            std::fs::rename(&at, &aside).unwrap();
            let reads = read_one(&mut s, &aside).await;
            assert_eq!(spool_lines(&reads), ["two"]);
            if read_on {
                commit(&mut s, &reads).await;
            }
            std::fs::rename(&aside, &at).unwrap();
            append(&at, "three\n");
            if forgotten {
                s.cursors.remove(&aside);
            }
            let want: &[&str] = if read_on && !forgotten {
                &["three"]
            } else {
                &["two", "three"]
            };
            assert_eq!(read_lines(&mut s, &at).await, want);
            // And it is the cursor of its path again.
            append(&at, "four\n");
            assert_eq!(read_lines(&mut s, &at).await, ["four"]);
        }
    }

    /// A rename that lands after the pass looked at the path: the read is of
    /// the whole spool. It is dropped, and the spool goes on where it is
    /// archived. When the read failed, the next one does.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_spool_renamed_under_a_read_goes_on_at_its_committed_end() {
        for (known_name, max_bytes) in [(false, 100), (true, 100), (true, 2)] {
            let dir = tempfile::tempdir().unwrap();
            let p = |name: &str| dir.path().join(name).to_string_lossy().into_owned();
            let (at, rotated) = (p("app.log"), p("app.log.1"));
            std::fs::write(&at, "one\n").unwrap();
            std::fs::write(&rotated, "older\n").unwrap();
            let mut s = if known_name {
                archived(&[&at, &rotated]).await
            } else {
                archived(&[&at]).await
            };
            let cursor = s.cursors.get(&rotated).cloned().unwrap_or_default();
            append(&at, "two\n");
            std::fs::rename(&at, &rotated).unwrap();
            let read = SyslogSpoolSource::read_slice(
                rotated.clone(),
                cursor.read_byte,
                100,
                max_bytes,
                cursor.seen.as_ref().map(SpoolSeen::observed),
                None,
                None,
            )
            .await;
            match read {
                Ok(slice) => {
                    let slice = slice.expect("no check to stop");
                    assert_eq!(slice.records.len(), 2, "the whole spool");
                    let (read, read_on) = s.apply_slice(&rotated, slice);
                    assert!(read.is_empty() && read_on, "{known_name}");
                }
                Err(failed) => {
                    s.apply_failed_read(&rotated, failed);
                }
            }
            assert_eq!(read_lines(&mut s, &rotated).await, ["two"], "{known_name}");
        }
    }

    /// Only so many spools that left their paths are remembered; the oldest
    /// is forgotten first, and read from byte 0 if it turns up.
    #[test]
    fn a_bounded_number_of_departed_spools_is_remembered() {
        let page = ContentFingerprint::of(b"one\n");
        let mut s = SyslogSpoolSource::new(vec![]);
        for inode in 0..MAX_DEPARTED as u64 + 10 {
            let mut identity = seen(Some(inode), 4, "");
            identity.pages = Pages::new(page.as_ref(), Tail::at(4, page.clone()).as_ref());
            let cursor = caught_up_cursor(4, identity);
            s.cursors.insert("a.log".into(), cursor);
            s.leave("a.log");
        }
        assert_eq!(s.departed.len(), MAX_DEPARTED);
        assert_eq!(s.departed[0].inode, 10);
    }
}
