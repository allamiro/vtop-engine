//! File source adapter.
//!
//! Reads append-only log files line by line, tracking byte offsets, file
//! identity (inode), size, and mtime. Resumes from the last committed byte and
//! never deletes source files unless explicitly configured, only after the
//! batch is committed, only once the file has gone a quiet period without a
//! write, and only on proof that no process has it open (#619, see
//! `DeleteCandidate`).

use crate::base::{
    AdapterReadReport, DiscoveredSource, ReadResult, ReplayRange, SourceAdapter, SourceReadOutcome,
};
use crate::continuity::{self, Discontinuity, Observed};
use crate::listing::{each_match, hidden, unseen_error, Match, Unseen};
use crate::lost_range::{Evidence, Kind, Reached};
use crate::new_file::{EveryByte, NewFiles, ReadOf};
use crate::open_lines::OpenLines;
use crate::patterns::{self, Patterns};
use crate::rotated::{self, HeldFile, Replay, RotatedFile};
use crate::write_lease;
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use std::collections::{BTreeSet, HashMap};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncSeekExt, BufReader};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use vtop_core::checksum::{PrefixChain, PREFIX_BLOCK};
use vtop_core::errors::VtopError;
use vtop_core::types::{
    ContentFingerprint, PrefixDigest, ProgressMarker, SourceType, TelemetryFormat,
};

pub use same_bytes::{EndsHeld, EveryEnd, FirstPage, SameBytes};

/// Per-file read/commit cursor.
#[derive(Debug, Clone, Default)]
struct FileCursor {
    /// Next byte to read from (uncommitted read head).
    read_byte: u64,
    /// Highest byte durably committed to object storage.
    committed_byte: u64,
    /// The file a commit this process checked against the file at the path
    /// set `committed_byte` for (#624) - `None` for the restart seed, or after
    /// a discontinuity. Only such a point may supersede a later, lower
    /// commit, and only one of the SAME file (review of #624): the seed can be
    /// the newest committed row of a PREVIOUS generation (a copytruncate),
    /// and a commit below it must still move the cursor down to the new
    /// content (review of #564).
    confirmed_for: Option<crate::continuity::ConfirmedFile>,
    /// What the file looked like when this cursor last caught up with it.
    ///
    /// Kept so a cycle can decide NOT to open the file at all (#100). `None`
    /// until a read has actually observed the file, so an unseen file is
    /// always read rather than skipped on an assumption.
    seen: Option<FileIdentity>,
    /// Which generation of the file each handed-out range was read in.
    generations: continuity::Generations,
    /// What few cursors have; `None` when this one has none of it.
    rare: Option<Box<Rare>>,
    /// The digest of every byte of the cursor's file below a position (#748),
    /// which its reads carry on and record in their end markers: what proves
    /// a `copytruncate` copy of the file holds exactly what was archived.
    /// `None` when the cursor does not know every byte below where it reads.
    prefix: Option<PrefixState>,
    /// The file a bounded pass found at the path and left for a later one
    /// (#736); taken when the path is read, or found gone. Boxed: a cursor
    /// with nothing waiting pays a pointer.
    waiting: Option<Box<Waiting>>,
    /// An earlier process archived a part of the cursor's file, so the store
    /// is asked for its archive before it is deleted: see [`StoreAnswer`].
    /// Known only with `delete_after_commit`. Not in [`Rare`]: every file ever
    /// archived has a cursor after a restart.
    archived_before: bool,
}

/// What a cursor has only for a while, or never. Boxed, so that the cursor of
/// every other file pays a pointer for it (#736).
#[derive(Debug, Clone, Default)]
struct Rare {
    /// `(inode, read_byte)` recorded when a replay rewound this cursor: which
    /// file the rewound position belongs to, valid only while `read_byte` is
    /// still where the rewind put it (a later read supersedes it with `seen`).
    /// Cleared as `handed_on` is: a new file at the path is read from byte 0,
    /// where the rewind of the old one can have put the cursor.
    rewound_for: Option<(u64, u64)>,
    /// A committed range that covers the whole file, waiting out the quiet
    /// period before `delete_after_commit` may remove it (#619). Boxed again:
    /// after an outage many cursors can be rewound at once.
    delete_candidate: Option<Box<DeleteCandidate>>,
    /// The file this cursor last saw has been taken over by another path's
    /// cursor (#748): it was renamed there, and is read there from this
    /// cursor's committed point. This cursor's committed point for it is no
    /// longer the newest, so it is not offered again
    /// ([`FileSource::adopt_renamed`]). Cleared when the cursor moves to
    /// another file.
    handed_on: bool,
    /// The file this cursor last saw has left the path, and is read to its
    /// end, or what is missing of it is said ([`follow`]). Cleared as
    /// `handed_on` is.
    settled: Option<follow::Settled>,
    /// Whole lines of that file are known to be missing from the archive, or
    /// may be: see [`FileSource::seed_stopped_short`]. Cleared as `handed_on`
    /// is.
    stopped_short: bool,
    /// With [`FileCursor::archived_before`], what the store said last; `None`
    /// before it was asked.
    store_answer: Option<StoreAnswer>,
    /// A WARN has said that the file is kept because of a range of it that was
    /// read again. Cleared as `handed_on` is.
    said_to_be_kept: bool,
    /// The digest of every byte below the committed point and below the end of
    /// each read after it, by position. What failed is read again from one of
    /// these, and the cursor's digest is of more by then: it goes on from this
    /// one. Else the file would have none any more. None is deleted without
    /// one, and it is what shows that a range which failed is archived by a
    /// later row. With `delete_after_commit` they are kept for as long as the
    /// file is; without it only while something above the committed point is
    /// read and not committed ([`FileCursor::drop_digests_if_settled`]).
    digests: Vec<(u64, SeededDigest)>,
}

/// How many [`Rare::digests`] are kept: a file with more reads that are not
/// committed yet can go on without one, and is kept then. As many as there are
/// records of reads ([`continuity::Generations`]).
const MAX_DIGESTS: usize = 256;

impl FileCursor {
    fn rewound_for(&self) -> Option<(u64, u64)> {
        self.rare.as_ref()?.rewound_for
    }

    fn set_rewound_for(&mut self, rewound_for: Option<(u64, u64)>) {
        self.set_rare(rewound_for.is_some(), |rare| rare.rewound_for = rewound_for);
    }

    fn delete_candidate(&self) -> Option<&DeleteCandidate> {
        self.rare.as_ref()?.delete_candidate.as_deref()
    }

    fn delete_candidate_mut(&mut self) -> Option<&mut DeleteCandidate> {
        self.rare.as_mut()?.delete_candidate.as_deref_mut()
    }

    fn set_delete_candidate(&mut self, candidate: Option<DeleteCandidate>) {
        self.set_rare(candidate.is_some(), |rare| {
            rare.delete_candidate = candidate.map(Box::new);
        });
    }

    fn handed_on(&self) -> bool {
        self.rare.as_ref().is_some_and(|rare| rare.handed_on)
    }

    fn set_handed_on(&mut self, handed_on: bool) {
        self.set_rare(handed_on, |rare| rare.handed_on = handed_on);
    }

    fn settled(&self) -> Option<follow::Settled> {
        self.rare.as_ref()?.settled
    }

    fn set_settled(&mut self, settled: Option<follow::Settled>) {
        self.set_rare(settled.is_some(), |rare| rare.settled = settled);
    }

    fn stopped_short(&self) -> bool {
        self.rare.as_ref().is_some_and(|rare| rare.stopped_short)
    }

    fn set_stopped_short(&mut self, stopped_short: bool) {
        self.set_rare(stopped_short, |rare| rare.stopped_short = stopped_short);
    }

    /// The cursor moves to another file: what was kept of the one it leaves
    /// does not hold for that one.
    fn leave_file(&mut self) {
        self.set_handed_on(false);
        self.set_settled(None);
        self.set_stopped_short(false);
        self.archived_before = false;
        self.set_store_answer(None);
        self.set_rewound_for(None);
        self.set_rare(false, |rare| {
            rare.said_to_be_kept = false;
            rare.digests.clear();
        });
    }

    fn digests(&self) -> &[(u64, SeededDigest)] {
        match &self.rare {
            Some(rare) => &rare.digests,
            None => &[],
        }
    }

    /// The bytes from `start` to `end` were read, and `digest` is of all below
    /// `end`. What was read above `start` before is read again.
    fn note_digest(&mut self, start: u64, end: u64, digest: Option<SeededDigest>) {
        self.set_rare(digest.is_some(), |rare| {
            rare.digests.retain(|(at, _)| *at <= start);
            if let Some(digest) = digest {
                rare.digests.retain(|(at, _)| *at != end);
                rare.digests.push((end, digest));
            }
            // The first is that of the committed point.
            if rare.digests.len() > MAX_DIGESTS {
                rare.digests.remove(1);
            }
        });
    }

    /// Nothing above the committed point is read, or it is read again from
    /// there: the cursor's own digest is all that is needed. Without
    /// `delete_after_commit` every file ever archived would keep some else.
    fn drop_digests_if_settled(&mut self) {
        if self.read_byte <= self.committed_byte {
            self.set_rare(false, |rare| rare.digests = Vec::new());
        }
    }

    /// Everything below `at` is committed, and `digest` is of that. Nothing
    /// below `at` is read again.
    fn note_committed_digest(&mut self, at: u64, digest: Option<SeededDigest>) {
        self.set_rare(digest.is_some(), |rare| {
            rare.digests.retain(|(later, _)| *later > at);
            if let Some(digest) = digest {
                rare.digests.insert(0, (at, digest));
            }
            // Most files stay like this until they are deleted.
            rare.digests.shrink_to_fit();
        });
    }

    /// The cursor was moved to where it reads on from. If the digest of what is
    /// below is known, it goes on from there: the next read proves it, as it
    /// does a restart's.
    fn take_up_digest(&mut self) {
        let known = |(at, _): &&(u64, SeededDigest)| *at == self.read_byte;
        let Some((at, digest)) = self.digests().iter().find(known).copied() else {
            return;
        };
        let hashed = matches!(&self.prefix, Some(PrefixState::Hashed(chain)) if chain.pos() == at);
        if !hashed {
            self.prefix = Some(PrefixState::Seeded { at, digest });
        }
    }

    fn store_answer(&self) -> Option<StoreAnswer> {
        self.rare.as_ref()?.store_answer
    }

    fn set_store_answer(&mut self, answer: Option<StoreAnswer>) {
        self.set_rare(answer.is_some(), |rare| rare.store_answer = answer);
    }

    /// Whether the file is archived as far as the store was to be asked: it
    /// said lately that everything is there, or all is of this process.
    fn archive_is_there(&self) -> bool {
        !self.archived_before || self.store_answer().is_some_and(StoreAnswer::is_there)
    }

    /// Since when the store is to be asked for the file's archive, if it is:
    /// `never` if it was not asked before.
    fn ask_since(&self, never: Instant) -> Option<Instant> {
        if self.archive_is_there() {
            return None;
        }
        match self.store_answer() {
            None => Some(never),
            Some(StoreAnswer::AskAgain { from, .. }) => (Instant::now() >= from).then_some(from),
            Some(StoreAnswer::There(at)) => Some(at),
        }
    }

    /// Change [`Self::rare`]. The box is made only for something to keep in
    /// it (`keeps`), and dropped with the last thing in it.
    fn set_rare(&mut self, keeps: bool, change: impl FnOnce(&mut Rare)) {
        if self.rare.is_none() && !keeps {
            return;
        }
        let rare = self.rare.get_or_insert_default();
        change(rare);
        if rare.rewound_for.is_none()
            && rare.delete_candidate.is_none()
            && !rare.handed_on
            && rare.settled.is_none()
            && !rare.stopped_short
            && rare.store_answer.is_none()
            && !rare.said_to_be_kept
            && rare.digests.is_empty()
        {
            self.rare = None;
        }
    }
}

/// The file a pass found at a path, kept for one it left unread (#736) to
/// tell when its turn comes whether it is still there
/// ([`FileSource::settle_waiting`]). There can be a million of these, so it
/// holds no path: 32 bytes.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Waiting {
    dev: u64,
    pub(crate) inode: u64,
    pub(crate) size: u64,
    /// The last pass that had the path in its list ([`FileSource::pass_no`]).
    pass: u32,
}

impl Waiting {
    pub(crate) fn of(md: &std::fs::Metadata) -> Self {
        Self::known(dev_ino(md), md.len())
    }

    fn known(id: Option<(u64, u64)>, size: u64) -> Self {
        let (dev, inode) = id.unwrap_or_default();
        Self {
            dev,
            inode,
            size,
            pass: 0,
        }
    }

    /// The file, whatever its path: an inode number is unique only within
    /// one filesystem, and patterns can span several.
    pub(crate) fn file(&self) -> (u64, u64) {
        (self.dev, self.inode)
    }
}

/// What a cursor knows of the bytes below where it reads (#748).
#[derive(Debug, Clone)]
enum PrefixState {
    /// It hashed every byte below `chain.pos()` itself, or proved a recorded
    /// digest of them; a read that starts there carries the chain on.
    Hashed(PrefixChain),
    /// A restart's seed: the digest the committed row recorded at `at`. The
    /// first read from `at` re-reads the bytes after the last whole block
    /// below it and, when they give that digest, carries the chain on from
    /// the row's chain value ([`PrefixChain::resume`]).
    Seeded { at: u64, digest: SeededDigest },
}

/// The two digests of a [`PrefixDigest`], as [`continuity::Page`] keeps one:
/// after a restart every cursor has them until its file is read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct SeededDigest {
    chain: [u8; 32],
    sha256: [u8; 32],
}

impl SeededDigest {
    /// `None` for a digest this build could not have written
    /// ([`PrefixDigest::is_plausible`]), another block size included: no
    /// chain can be carried on from it.
    fn of(digest: &PrefixDigest) -> Option<Self> {
        if !digest.is_plausible() {
            return None;
        }
        Some(Self {
            chain: continuity::digest_of(&digest.chain)?,
            sha256: continuity::digest_of(&digest.sha256)?,
        })
    }

    /// The digest as the committed row recorded it.
    fn recorded(&self) -> PrefixDigest {
        PrefixDigest {
            block: PREFIX_BLOCK,
            chain: hex::encode(self.chain),
            sha256: hex::encode(self.sha256),
        }
    }
}

impl PrefixState {
    /// The digest a read ending at `end` records: only of a chain at `end`.
    fn digest_at(state: Option<&Self>, end: u64) -> Option<PrefixDigest> {
        match state {
            Some(Self::Hashed(chain)) if chain.pos() == end => Some(chain.digest()),
            _ => None,
        }
    }

    /// What a row recorded of the bytes below `at`, for a read that starts there.
    fn seeded(at: u64, digest: &PrefixDigest) -> Option<Self> {
        let digest = SeededDigest::of(digest)?;
        Some(Self::Seeded { at, digest })
    }

    /// The chain of the bytes below `start` to go on from in `file`. A seed is
    /// proven first, by the bytes after the last whole block below it.
    async fn carried_on(
        state: Option<Self>,
        file: &mut tokio::fs::File,
        start: u64,
    ) -> Option<Self> {
        match state {
            Some(Self::Hashed(chain)) if chain.pos() == start => Some(Self::Hashed(chain)),
            Some(Self::Seeded { at, digest }) if at == start => {
                let from = PrefixChain::block_start(at);
                let bytes = continuity::read_ending_at(file, at, at - from).await.ok()?;
                PrefixChain::resume(&digest.recorded(), at, &bytes).map(Self::Hashed)
            }
            _ => None,
        }
    }

    /// The chain carried on over what `slice` read, if it stands where that begins.
    fn over(state: Option<Self>, slice: &SliceRead) -> Option<Self> {
        match state {
            Some(Self::Hashed(mut chain)) if chain.pos() == slice.start => {
                carry_prefix(&mut chain, &slice.records, !slice.verbatim);
                Some(Self::Hashed(chain))
            }
            _ => None,
        }
    }

    /// The digest of every byte below a position that is no lower than `start`,
    /// and that position.
    fn reaching(state: Option<&Self>, start: u64) -> Option<(u64, PrefixDigest)> {
        let (at, digest) = match state? {
            Self::Hashed(chain) => (chain.pos(), chain.digest()),
            Self::Seeded { at, digest } => (*at, digest.recorded()),
        };
        (at >= start).then_some((at, digest))
    }

    /// The digest of the bytes below `at`, for another cursor to read on from
    /// there.
    fn seed_at(state: Option<&Self>, at: u64) -> Option<SeededDigest> {
        match state {
            Some(Self::Seeded { at: seeded, digest }) if *seeded == at => Some(*digest),
            _ => Self::digest_at(state, at).and_then(|digest| SeededDigest::of(&digest)),
        }
    }
}

/// A file that a committed range covers end to end, and what it looked like
/// when that was established - the evidence `delete_after_commit` waits on.
///
/// WHY DELETION WAITS (#619). Most appenders open a log once with `O_APPEND`
/// and keep the descriptor until they rotate. Deleting the path the moment the
/// engine caught up did not stop them: every later line went into the
/// unlinked inode, which no path names, until the writer reopened - silently,
/// and every time the engine caught up on a live file. So a file is deleted
/// only once it has stayed exactly as the commit saw it - same inode, first
/// page, page below the archived end, length, mtime AND ctime - for the quiet
/// period, timed on the engine's own monotonic clock rather than by the
/// file's mtime, which a writer, an archive extraction or a network
/// filesystem's clock can set to anything.
///
/// WHY WAITING IS NOT ENOUGH (#619, after #631). A quiet file is not a
/// closed one: a writer that holds the file open, is silent for longer than
/// the quiet period and then writes again, wrote into a deleted file; so did
/// one whose write landed between the delete's last look at the file and the
/// unlink, and one that opened the file while it was being deleted. So the
/// delete also needs PROOF that no process has the file open, which the
/// engine takes as a Linux write lease ([`crate::write_lease`]) and holds
/// from before the file is moved aside until after the unlink. Where no such
/// proof can be had, the delete is refused, unless the operator has chosen
/// the quiet period alone (`delete_without_open_check`), and with it the
/// losses above.
///
/// WHY CTIME (#619). The first page and the page below the archived end
/// cannot see a same-length rewrite confined between them. #631 took a moved
/// mtime with both pages intact for a touch and deleted the file a quiet
/// period later; a rewrite of the middle with a moved mtime - or with the
/// mtime set back - was deleted unread. Every write, and every attempt to set
/// the mtime back, moves the ctime, which no process can set. So any change
/// of mtime or ctime keeps the file: a touch cannot be told from such a
/// rewrite, and keeping a touched file costs disk, not data.
///
/// The wait is in memory: a restart starts it again, from the seed (see
/// [`FileSource::arm_delete_from_seed`]). With a zero quiet period the commit
/// that covers the file deletes it at once - through the same lease,
/// rename and check ([`DeleteJob::run`]).
#[derive(Debug, Clone)]
struct DeleteCandidate {
    /// The identity the committed range was read from.
    inode: Option<u64>,
    /// The first page, and the one ending at `end_byte` that the committed
    /// range was read with (#620), which a legacy marker has none of.
    pages: continuity::Pages,
    /// Where the committed range ends: the file's whole length.
    end_byte: u64,
    /// The file's mtime when the candidate was recorded.
    mtime: Option<SystemTime>,
    /// The file's ctime when the candidate was recorded: unchanged, with the
    /// mtime and the length, nothing wrote to the file since.
    ctime: Option<(i64, i64)>,
    /// The file's link count when the candidate was recorded (#619, in
    /// memory only). Another name of the file deleted, or a hard link made,
    /// moves the ctime too; the link count says which, so the file kept for
    /// it is said to be kept for that.
    nlink: Option<u64>,
    /// What the file is held against before it goes ([`before_delete`]).
    bytes: before_delete::Bytes,
    /// When the candidate was recorded, on the engine's monotonic clock.
    since: Instant,
    /// The reasons that repeat (a process has it open, the rename aside fails,
    /// an operation failed) for which a delete kept back has been reported at
    /// warn/info already; repeats of each are logged at debug.
    told: Vec<&'static str>,
    /// The file's times are not those of the read that archived its end: it is
    /// kept, and compared only to say whether what it holds is archived.
    touched: Option<Touched>,
}

/// When the mtime or ctime of a file moved that is otherwise as it was archived.
/// A touch or a chmod does that. So does a write between its first page and its
/// last: a download that sets the length first and fills the file after it was
/// read changes nothing else, and the archive has NUL bytes in that place.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Touched {
    /// Between the read and the commit.
    SinceRead,
    /// After the commit, or it is not known what the read saw.
    SinceCommit,
    /// Before the engine was started again.
    BeforeTheStart,
}

impl Touched {
    /// Why `path` is kept, and what to do. `compared`: it holds the bytes that
    /// were read, and the store has all that the ledger names of them. Else
    /// not both are known, and the line must not say that the file is archived: a
    /// range that another engine read can be open, or an object be gone.
    fn message(self, path: &str, archived: u64, compared: bool) -> String {
        let were = if compared {
            "were archived"
        } else {
            "were read and committed"
        };
        let what = match self {
            Touched::SinceRead => format!(
                "its {archived} bytes {were}, but its mtime or ctime is not the one the \
                 archiving batch recorded when it read the file (a touch, a chmod, a hard link \
                 made or removed, or a rewrite since the read - which cannot be told apart)"
            ),
            Touched::SinceCommit => format!(
                "its {archived} bytes look archived, but its mtime or ctime changed since they \
                 were read (a touch, a chmod, or a rewrite between the first page and the last, \
                 which cannot be told apart)"
            ),
            Touched::BeforeTheStart => format!(
                "its {archived} bytes {were} before the restart, but its mtime or ctime \
                 is not the one the archiving batch recorded (a touch, a chmod, a hard link made \
                 or removed, a rewrite while the engine was down, or an earlier delete attempt \
                 of this engine that moved it aside and put it back - which cannot be told apart)"
            ),
        };
        let compared = if compared {
            ". It was compared just now with what was archived and is the same"
        } else {
            ". It is not known to hold what was archived: copy the file to a new name that a \
             source pattern matches, which archives it again, before you remove this one"
        };
        format!(
            "not deleting {path}: {what}; it is KEPT, and deleted only if a later commit covers \
             it unchanged - otherwise remove it by hand once you know it holds nothing \
             new{compared}"
        )
    }
}

/// What the store said when it was asked for everything the ledger has of a
/// file, before a delete.
///
/// Every object and manifest was in the store when its batch was committed,
/// and the ledger says no more than that. Since then a lifecycle rule can have
/// expired them, or the bucket is gone and an empty one has its name: the file
/// is then the only copy. So a file that an earlier process archived a part of
/// is deleted only when the store says that all of it is there. What this
/// process commits it has just verified.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StoreAnswer {
    /// Nothing that a delete can go by: it is asked again from then on, and
    /// after twice the pause if it has no answer then either.
    AskAgain { from: Instant, pause: Duration },
    /// It has everything. It was asked from then on.
    There(Instant),
}

/// For how long the store's answer is taken for a delete, from when it was
/// first asked about the file. A check that takes longer gives no answer.
pub const STORE_ANSWER_HOLDS: Duration = Duration::from_secs(3_600);

/// The longest pause before a store that gave no answer about a file is asked
/// again. Some never give one: a command backend cannot say that an object is
/// missing.
const LONGEST_PAUSE: Duration = Duration::from_secs(3_600);

/// Files whose archive is gone that are named one by one, within
/// [`MISSING_NAMED_FOR`]. A lost bucket would otherwise be a line for every
/// file.
const MISSING_NAMED: usize = 5;
const MISSING_NAMED_FOR: Duration = Duration::from_secs(3_600);

impl StoreAnswer {
    fn is_there(self) -> bool {
        matches!(self, StoreAnswer::There(at) if at.elapsed() < STORE_ANSWER_HOLDS)
    }
}

/// A file that is due to be deleted once the store has answered for it: see
/// [`FileSource::archives_to_ask`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ArchiveQuestion {
    pub path: String,
    pub inode: u64,
    /// The file's length, all of which is committed.
    pub end_byte: u64,
    /// How many times a range of it was read again in this process, and not by its
    /// cursor ([`FileSource::read_apart`]).
    pub read_apart: u32,
}

/// The answer to an [`ArchiveQuestion`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ArchiveAnswer {
    /// The store has every object and manifest of it that the ledger names.
    There,
    /// It does not. In words, what is wrong with which one.
    Missing(String),
    /// The file does not hold what was archived of it: a range that failed was read
    /// again, and had other bytes then. In words, where.
    OtherBytes(String),
    /// Nothing shows whether it does. In words, of which range.
    Unproven(String),
    /// The ledger has no committed row of the bytes `from` to `to` of it, the first
    /// such part. The store has what the other rows name.
    NoRow { from: u64, to: u64 },
    /// It did not say for each of them.
    Unknown,
    /// It was not asked, or not for all of them: it gave no answer for too many
    /// other files.
    Skipped,
}

/// The ctime of a file, `(seconds, nanoseconds)`; `None` without one.
fn ctime_of(md: &std::fs::Metadata) -> Option<(i64, i64)> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        Some((md.ctime(), md.ctime_nsec()))
    }
    #[cfg(not(unix))]
    {
        let _ = md;
        None
    }
}

/// The ctime a marker records (#619), as `mtime` is: `None` without one.
pub(crate) fn ctime_at(md: &std::fs::Metadata) -> Option<DateTime<Utc>> {
    let (secs, nanos) = ctime_of(md)?;
    DateTime::from_timestamp(secs, u32::try_from(nanos).ok()?)
}

/// The ctime that a marker recorded as text. `None` when it does not parse.
pub fn recorded_ctime(text: &str) -> Option<DateTime<Utc>> {
    let at = DateTime::parse_from_rfc3339(text).ok()?;
    Some(at.with_timezone(&Utc))
}

/// The read that `marker` is of, which begins at `from`. The marker a range is
/// handed back by does not say where that ends: no further than the file did.
fn read_of<'a>(marker: &ProgressMarker, path: &'a str, from: u64) -> ReadOf<'a> {
    let seen = marker.ctime().and_then(recorded_ctime);
    let below = match marker {
        ProgressMarker::File {
            end_byte,
            file_size,
            ..
        } => {
            let digest = marker
                .prefix_digest()
                .map(|below| (*end_byte, below.clone()));
            let tail = continuity::Tail::at(*end_byte, marker.tail_fingerprint().cloned());
            let first = marker.content_fingerprint();
            EveryByte::below((*end_byte).max(*file_size), digest, tail.as_ref(), first)
        }
        _ => None,
    };
    ReadOf {
        path,
        seen,
        begins: (seen, from),
        below,
    }
}

/// What a marker says of the file at its read ([`continuity::Generations`]).
fn seen_by(file_size: u64, mtime: &str, ctime: Option<&str>) -> u64 {
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    std::hash::Hash::hash(&(file_size, mtime, ctime), &mut hasher);
    std::hash::Hasher::finish(&hasher)
}

/// The same as `(seconds, nanoseconds)`, to compare with [`ctime_of`]: compared
/// as an instant, not as text.
fn parse_ctime(text: &str) -> Option<(i64, i64)> {
    let at = recorded_ctime(text)?;
    Some((at.timestamp(), i64::from(at.timestamp_subsec_nanos())))
}

/// Whether `file`, which has the inode and the pages of the file read at
/// `from`, is that one renamed, and not a new one that was given its inode
/// ([`continuity::can_be_the_one_seen`]). `seen` is the ctime at that read and
/// `content` the first page. A file that is not is read from byte 0 at `path`,
/// and that is said: with the same bytes in both nobody could tell why.
fn is_the_one_read(
    file: &std::fs::File,
    path: &str,
    from: &str,
    seen: Option<DateTime<Utc>>,
    content: &ContentFingerprint,
) -> bool {
    let is = can_be_the_one_read(file, seen, content);
    if !is {
        tracing::info!(
            path,
            from_path = from,
            born = ?continuity::born(file),
            seen = ?seen,
            "{path} has the inode number of the file archived as {from} and starts with the same \
             bytes, but nothing shows that it is that file renamed and not a new one; it is read \
             from byte 0"
        );
    }
    is
}

/// The same without a word: for a file that has a position of its own, which
/// stands whatever this answers.
fn can_be_the_one_read(
    file: &std::fs::File,
    seen: Option<DateTime<Utc>>,
    content: &ContentFingerprint,
) -> bool {
    let changed = file.metadata().ok().as_ref().and_then(ctime_at);
    continuity::can_be_the_one_seen(continuity::born(file), changed, seen, content)
}

/// How many names (hard links) a file has; `None` without that notion.
fn nlink_of(md: &std::fs::Metadata) -> Option<u64> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        Some(md.nlink())
    }
    #[cfg(not(unix))]
    {
        let _ = md;
        None
    }
}

/// Why a file a candidate describes is kept, and the candidate dropped: the
/// file is no longer, or cannot be shown to be, exactly what was archived.
/// Each becomes one operator-facing message ([`Kept::message`]).
#[derive(Debug, Clone, PartialEq, Eq)]
enum Kept {
    /// Longer than the archived range.
    Grew { len: u64 },
    /// Shorter than the archived range: truncated (copytruncate) or rewritten.
    Shrank { len: u64 },
    /// Another file is at the path (rotated away, or replaced).
    OtherFile { inode: Option<u64> },
    /// The same inode and length, but the first page or the page below the
    /// archived end holds other bytes: rewritten in place.
    Rewritten,
    /// The committed range's marker names no inode or no first page, so the
    /// file cannot be proven to be the one archived.
    Unprovable,
    /// Same inode, length and pages, but the mtime or ctime moved: a touch,
    /// a chmod, or a rewrite between the two pages - not told apart.
    MetadataMoved,
    /// Same inode, length, pages and mtime, but the link count changed
    /// (#619): another name of the file was deleted - most likely by this
    /// engine, as a source of its own (#378) - or a hard link was made.
    LinksChanged { then: u64, now: u64 },
    /// The path is gone.
    Gone,
    /// The path is a symbolic link.
    Symlink,
    /// The length, the pages and the times are those of the last read, but
    /// some byte is not the one that was archived.
    OtherBytes,
    /// Nothing recorded a digest of what was archived.
    NoDigest,
}

impl Kept {
    /// The `outcome` label of `vtop_file_delete_decisions_total`.
    fn outcome(&self) -> &'static str {
        match self {
            Kept::Grew { .. } => "appended",
            Kept::Shrank { .. } => "shorter",
            Kept::OtherFile { .. } => "other_file",
            Kept::Rewritten => "rewritten",
            Kept::Unprovable => "unprovable",
            Kept::MetadataMoved => "metadata_changed",
            Kept::LinksChanged { .. } => "links_changed",
            Kept::Gone => "gone",
            Kept::Symlink => "symlink",
            Kept::OtherBytes => "not_archived",
            Kept::NoDigest => "unprovable",
        }
    }

    /// What happened, what the engine does, and what to do, for `path`.
    fn message(&self, path: &str, archived: u64) -> (tracing::Level, String) {
        use tracing::Level;
        match self {
            Kept::Grew { len } => (
                Level::INFO,
                format!(
                    "not deleting {path}: {} bytes were appended after the commit that \
                     archived its first {archived}; they will be archived next pass, and the \
                     file is deleted once a commit covers it and it stays quiet",
                    len - archived
                ),
            ),
            Kept::Shrank { len } => (
                Level::INFO,
                format!(
                    "not deleting {path}: it is {len} bytes, shorter than the {archived} \
                     archived (truncated, e.g. copytruncate, or rewritten); its content is \
                     read again as the read's continuity check decides, and nothing is deleted \
                     until a commit covers it"
                ),
            ),
            Kept::OtherFile { inode } => (
                Level::INFO,
                format!(
                    "not deleting {path}: another file (inode {}) is at the path now - the \
                     archived one was rotated away or replaced; the new file is read as a new \
                     source, and the rotated one is not this source's to delete",
                    inode.map_or_else(|| "unknown".to_owned(), |i| i.to_string())
                ),
            ),
            Kept::Rewritten => (
                Level::WARN,
                format!(
                    "not deleting {path}: it is still {archived} bytes at the same inode, but \
                     its first page or the page below the archived end holds other bytes - \
                     rewritten in place; it is read again as the read's continuity check \
                     decides"
                ),
            ),
            Kept::Unprovable => (
                Level::WARN,
                format!(
                    "not deleting {path}: the commit that archived its {archived} bytes names \
                     no inode or no first page (a ledger row from before #578, or a platform \
                     without inode numbers), so the file cannot be proven to be the one \
                     archived; it is kept, and a later commit that names them can delete it"
                ),
            ),
            Kept::MetadataMoved => (
                Level::WARN,
                Touched::SinceCommit.message(path, archived, false),
            ),
            Kept::LinksChanged { then, now } => (
                Level::WARN,
                format!(
                    "not deleting {path}: its link count changed since it was archived (from \
                     {then} to {now}) - most likely another path this engine archived was \
                     deleted, or a hard link was made; its {archived} bytes are archived under \
                     this name, so nothing is lost, and it is KEPT: remove this name by hand once \
                     you know the other name's delete was the only change, or narrow the \
                     patterns to one spelling so the file is archived once (#378)"
                ),
            ),
            Kept::Gone => (
                Level::INFO,
                format!(
                    "not deleting {path}: it is gone (removed or rotated away) before the \
                     delete; nothing to do"
                ),
            ),
            Kept::Symlink => (
                Level::WARN,
                format!(
                    "not deleting {path}: the path is a symbolic link; removing the link would \
                     leave its target, and the target has other names to answer to; it is \
                     KEPT - point the pattern at the target to have it deleted"
                ),
            ),
            Kept::OtherBytes => (
                Level::WARN,
                format!(
                    "not deleting {path}: its {archived} bytes are not the ones that were \
                     archived. A part of it was written after the engine had read that part: a \
                     download or a copy that does not write from the start to the end, or a \
                     rewrite. The file can be the only copy of that part and is KEPT. Copy it to \
                     a new name that a source pattern matches, which archives it again, and \
                     remove this one after that. Have such files written under a name that no \
                     pattern matches, and renamed when they are complete"
                ),
            ),
            Kept::NoDigest => (
                Level::WARN,
                format!(
                    "not deleting {path}: nothing recorded a digest of the {archived} bytes that \
                     were archived (a release before v0.12.0 archived a part of the file, a batch \
                     of it was on its way when the file was renamed, or the bytes just below the \
                     point a restart read on from had changed), so the file cannot be compared \
                     with them. It is KEPT: copy it to a new name that a source pattern matches, \
                     which archives it again, and remove this one after that. Further files like \
                     this are named at INFO for an hour, and all are counted in \
                     vtop_file_delete_decisions_total with the outcome `unprovable`"
                ),
            ),
        }
    }
}

/// How the file now open compares with a [`DeleteCandidate`].
enum Compared {
    /// The same file, fully covered, and not touched since: deletable.
    Unchanged,
    Kept(Kept),
}

impl DeleteCandidate {
    /// Whether `file` is PROVEN to be the file the committed range read: the
    /// same inode, its first page (#578), and the page ending at the
    /// committed end (#620), where recorded. [`continuity::proves`] (#647),
    /// the one identity test every caller shares - the covering commit, the
    /// delete decision, and the check after the file is moved aside. Anything
    /// unknown answers no: a candidate whose marker named no inode (a
    /// platform without them) or no first page (a legacy row) is never
    /// deleted. The delete path used to have its own test, which passed both
    /// on the inode and the length alone, and so deleted a same-inode,
    /// same-length rewrite unread.
    fn proves(&self, file: &std::fs::File) -> bool {
        let (Some(inode), Some(content)) = (self.inode, self.pages.content()) else {
            return false;
        };
        let tail = self.pages.tail();
        let tails: Vec<&continuity::Tail> = tail.iter().collect();
        continuity::proves(
            file,
            &continuity::Identity {
                inode,
                contents: &[&content],
                tails: &tails,
                min_len: self.end_byte,
            },
        )
    }

    /// How the file open as `file` compares with what this candidate
    /// recorded, all through that one descriptor. `with_ctime` is false only
    /// for the check after the delete's own rename, which moves the ctime.
    fn compare(&self, file: &std::fs::File, with_ctime: bool) -> Compared {
        let Ok(md) = file.metadata() else {
            return Compared::Kept(Kept::Gone);
        };
        let inode = inode_of(&md);
        if self.inode.is_none() || self.pages.content().is_none() {
            // A file still growing is simply not covered yet, which needs no
            // warning on every commit - a platform without inode numbers
            // would otherwise say "unprovable" for each one.
            return Compared::Kept(if md.len() > self.end_byte {
                Kept::Grew { len: md.len() }
            } else {
                Kept::Unprovable
            });
        }
        if inode != self.inode {
            return Compared::Kept(Kept::OtherFile { inode });
        }
        // EQUALITY on the length: an append-only file under a committed
        // range is never shorter than the range, and a longer one has bytes
        // nobody read.
        let len = md.len();
        if len > self.end_byte {
            return Compared::Kept(Kept::Grew { len });
        }
        if len < self.end_byte {
            return Compared::Kept(Kept::Shrank { len });
        }
        if !self.proves(file) {
            return Compared::Kept(Kept::Rewritten);
        }
        let mtime_moved = md.modified().ok() != self.mtime;
        // Before the ctime, which a link change moves as well. A moved mtime
        // is a write, whatever happened to the links.
        if let (false, Some(then), Some(now)) = (mtime_moved, self.nlink, nlink_of(&md)) {
            if then != now {
                return Compared::Kept(Kept::LinksChanged { then, now });
            }
        }
        if mtime_moved || (with_ctime && ctime_of(&md) != self.ctime) {
            return Compared::Kept(Kept::MetadataMoved);
        }
        Compared::Unchanged
    }

    /// The times of `file` moved: from now on it is held against those it has.
    fn touch(&mut self, file: &std::fs::File) {
        let Ok(md) = file.metadata() else {
            return;
        };
        self.mtime = md.modified().ok();
        self.ctime = ctime_of(&md);
        self.nlink = nlink_of(&md);
        self.touched.get_or_insert(Touched::SinceCommit);
    }

    /// Why the file is kept, before it was moved aside. If its times moved
    /// that is not known yet: it is compared first.
    fn kept(&self, why: Kept) -> DeleteAttempt {
        if why == Kept::MetadataMoved && self.bytes.archived.is_some() {
            DeleteAttempt::Touched
        } else {
            DeleteAttempt::Kept(why)
        }
    }
}

/// See [`DeleteAttempt::Deleted`]'s `opened_at_unlink`.
struct OpenedAtUnlink {
    aside: PathBuf,
    names: u64,
    identity: Option<(u64, u64)>,
}

/// What became of one attempt to delete a candidate.
enum DeleteAttempt {
    /// Unlinked. `unchecked`: made under `delete_without_open_check`, with
    /// no lease to be had, and why none could be (#619): nothing proved that
    /// no process had the file open. `opened_at_unlink`: a process broke
    /// the lease between the final check and the unlink, so it may have the
    /// unlinked file open; the hidden name the file had, how many names
    /// the file still has after the unlink (another hard link keeps it, and
    /// what the opener writes, reachable), and its (device, inode) identity
    /// from the leased descriptor, which is what another name must match to
    /// be the same file (an inode number alone is unique only per device).
    Deleted {
        unchecked: Option<String>,
        opened_at_unlink: Option<OpenedAtUnlink>,
    },
    /// Kept, and the candidate dropped: see [`Kept`].
    Kept(Kept),
    /// Kept because a process has it open (`during`: opened it while it was
    /// being deleted): a writer may still be there. The candidate stands, and
    /// its wait starts again. `ctime` is the file's ctime after the delete
    /// put it back, under the lease, so its own rename is not taken for a
    /// change next time.
    Open {
        during: bool,
        ctime: Option<(i64, i64)>,
    },
    /// Kept because nothing here can tell whether a process has it open, and
    /// the operator has not chosen the quiet period alone. The candidate is
    /// dropped, since the next pass would get the same answer.
    Refused(String),
    /// Kept because the file cannot be moved aside within its directory for
    /// a reason that will not pass by itself (`EXDEV`, `EACCES`, `EPERM`,
    /// `EROFS`, `EBUSY`). The candidate stands and its wait starts again, so
    /// it is retried once the cause is fixed, a quiet period at a time.
    Stuck(String),
    /// Kept because an operation failed for a reason that may pass: the
    /// candidate stands and the delete is tried again next pass (review of
    /// #631).
    Failed {
        what: String,
        ctime: Option<(i64, i64)>,
    },
    /// Kept because it cannot be read at this byte. The candidate stands, and
    /// its wait starts again: a disk can take many seconds to report a bad
    /// block, and nothing else is read meanwhile.
    Unreadable { at: u64, error: std::io::Error },
    /// Kept because its times moved while it was looked at: it is written to,
    /// or touched. The candidate stands, and its wait starts again.
    Touched,
    /// Not yet: the file is long, and is hashed further in the next pass.
    Comparing,
}

/// One attempt, and what the next one goes on from.
struct Attempted {
    came_to: DeleteAttempt,
    /// See [`before_delete::Bytes::hashed`].
    hashed: Option<Box<PrefixChain>>,
    /// For how long the file was hashed.
    hashing: Duration,
    /// The candidate with the times it was held against, if those had moved.
    touched: Option<DeleteCandidate>,
}

/// One delete, packaged to run off the async executor (review of #631): it
/// opens, reads, renames and unlinks, all blocking calls, and a pass may
/// have many due at once.
struct DeleteJob {
    path: String,
    candidate: DeleteCandidate,
    /// A duplicate of the descriptor the adapter keeps on this file to
    /// re-read its outstanding ranges (#621), if it keeps one. The lease is
    /// taken through it: the kernel counts every open file description of the
    /// file, this process's own included, so a second one of ours would make
    /// the file look held by someone else.
    held: Option<std::fs::File>,
    /// `delete_without_open_check`: where no open-file check is possible,
    /// delete on the quiet period alone.
    without_open_check: bool,
    /// For how long this attempt hashes it.
    time: before_delete::Time,
    #[cfg(test)]
    shows_every_write: Option<bool>,
    #[cfg(test)]
    no_open_check: bool,
    #[cfg(test)]
    hook: Option<DeleteHook>,
    #[cfg(test)]
    first_aside: Option<PathBuf>,
    #[cfg(test)]
    while_hashed: Option<DeleteHook>,
    #[cfg(test)]
    after_lease: Option<DeleteHook>,
    #[cfg(test)]
    after_aside: Option<DeleteHook>,
    #[cfg(test)]
    before_unlink: Option<DeleteHook>,
}

/// A file whose delete is due and that is not compared to its end yet.
#[derive(Debug, Clone)]
pub struct ToCompare {
    pub source: DiscoveredSource,
    /// Since when it waits for its delete. Another one for the same path is
    /// another delete: more of the file was committed, or it was opened.
    pub since: Instant,
    /// How many bytes of it are still to be compared.
    pub bytes: u64,
}

/// The order deletes are started in: the one that has waited longest, the one
/// with the least left to compare, the next of the first kind, and so on. Small
/// files then do not wait for large ones, and every large one comes to its end:
/// it is ahead of all that became due after it. Taking the files in turn, a part
/// of each in every pass, would delete none of many large files for as long as
/// all of them take.
fn in_turns(due: Vec<(usize, DeleteJob)>) -> Vec<(usize, DeleteJob)> {
    let sorted = |key: &dyn Fn(&DeleteJob) -> (Option<Instant>, u64)| {
        let mut order: Vec<usize> = (0..due.len()).collect();
        order.sort_by_key(|n| key(&due[*n].1));
        order
    };
    let longest = sorted(&|job| (Some(job.candidate.since), 0));
    let least = sorted(&|job| (None, job.rest()));
    let turns = longest.into_iter().zip(least);
    let mut due: Vec<Option<(usize, DeleteJob)>> = due.into_iter().map(Some).collect();
    turns
        .flat_map(|(one, other)| [one, other])
        .filter_map(|n| due[n].take())
        .collect()
}

/// Whether the delete whose `turn` it is may start in a pass that has compared
/// files for `spent` already: the first always, the others until each place of
/// the pool has had `each`.
fn may_start(turn: usize, spent: Duration, each: Duration) -> bool {
    turn == 0 || spent < each * FILE_READ_CONCURRENCY as u32
}

/// The name of a rename error that will not pass by itself, if it is one.
fn stuck_rename(error: &std::io::Error) -> Option<&'static str> {
    #[cfg(unix)]
    {
        use rustix::io::Errno;
        let errno = Errno::from_io_error(error)?;
        [
            (Errno::XDEV, "EXDEV"),
            (Errno::ACCESS, "EACCES"),
            (Errno::PERM, "EPERM"),
            (Errno::ROFS, "EROFS"),
            (Errno::BUSY, "EBUSY"),
        ]
        .into_iter()
        .find(|(e, _)| *e == errno)
        .map(|(_, name)| name)
    }
    #[cfg(not(unix))]
    {
        let _ = error;
        None
    }
}

impl DeleteJob {
    /// Why the file is kept after it was hashed. That can take a while, and a
    /// rename in it moves the ctime and nothing else of `file`: then the path
    /// says what happened.
    fn or_it_left(&self, file: &std::fs::File, why: Kept) -> Kept {
        if why != Kept::MetadataMoved {
            return why;
        }
        match std::fs::symlink_metadata(&self.path) {
            Ok(md) if dev_ino(&md) != file.metadata().ok().as_ref().and_then(dev_ino) => {
                Kept::OtherFile {
                    inode: inode_of(&md),
                }
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Kept::Gone,
            _ => why,
        }
    }

    /// Run [`Self::run`] on the blocking pool.
    async fn run_blocking(self) -> Attempted {
        tokio::task::spawn_blocking(move || self.run())
            .await
            .unwrap_or_else(|error| Attempted {
                came_to: DeleteAttempt::Failed {
                    what: format!(
                        "the delete task failed: {}",
                        vtop_core::task_ended(error.is_panic(), &error)
                    ),
                    ctime: None,
                },
                hashed: None,
                hashing: Duration::ZERO,
                touched: None,
            })
    }

    /// How many bytes are still to be compared.
    fn rest(&self) -> u64 {
        let done = self.candidate.bytes.done();
        self.candidate.end_byte.saturating_sub(done)
    }

    fn run(mut self) -> Attempted {
        let mut hashed = self.candidate.bytes.hashed.take();
        let mut hashing = Duration::ZERO;
        let mut touched = None;
        let came_to = self.attempt(&mut hashed, &mut hashing, &mut touched);
        Attempted {
            came_to,
            hashed,
            hashing,
            touched,
        }
    }

    /// The write lease that proves no other process has `file` open.
    fn open_check<'f>(&self, file: &'f std::fs::File) -> write_lease::Sole<'f> {
        #[cfg(test)]
        if self.no_open_check {
            return write_lease::Sole::Unknown("the test turned the open-file check off".into());
        }
        write_lease::take(file)
    }

    /// [`before_delete::shows_every_write`].
    fn shows_every_write(&self, file: &std::fs::File) -> bool {
        #[cfg(test)]
        if let Some(shows) = self.shows_every_write {
            return shows;
        }
        before_delete::shows_every_write(file)
    }

    /// Delete the file if it is still exactly what the candidate recorded and
    /// no process has it open, without losing a write that lands while that
    /// is decided.
    ///
    /// LEASED, MOVED ASIDE, THEN CHECKED AGAIN (#619). In order:
    /// 1. The path must not be a symbolic link: a rename moves the link, not
    ///    its target.
    /// 2. The file at the path is checked against the candidate.
    /// 3. A write lease is taken on it ([`crate::write_lease`]). It is
    ///    granted only if no other process has the file open, so a writer
    ///    still holding it - silent however long - keeps it. Where no lease
    ///    can be had at all, the delete is refused, unless the operator has
    ///    chosen the quiet period alone. The file is checked again under the
    ///    lease, ctime included: from here on nothing can change it without
    ///    opening (or truncating) it, which breaks the lease. Only a mapping on
    ///    an overlay can ([`crate::write_lease`]). Then all of it
    ///    is hashed and compared with what was archived ([`before_delete`]),
    ///    and once more with the candidate, for where there is no lease. A long
    ///    file is hashed in several attempts. What changes it between two moves
    ///    its ctime, or it is hashed in one
    ///    ([`before_delete::shows_every_write`]).
    /// 4. The file is renamed to a hidden name beside it. A writer whose open
    ///    of the path starts from now on creates a new file there, which is
    ///    read as one.
    /// 5. The lease is held for [`DELETE_GRACE`] more. An open resolves the
    ///    path to the file BEFORE it reaches the lease, so an open that
    ///    started before the rename can still be on its way to this file;
    ///    checked at once, it found the lease intact, the file was unlinked
    ///    and the lease released, and the open then landed on the unlinked
    ///    file (review of #689, reproduced with writers that open, append and
    ///    close in a loop). The grace lets such an open reach the lease and
    ///    break it.
    /// 6. The renamed file is checked again, through the same descriptor: it
    ///    must be the inode that was leased, unchanged, and the lease must
    ///    still stand. Any of these failing puts the file back under its
    ///    name and keeps it, and only then releases the lease, so a waiting
    ///    opener gets a file that still has its name - unless a new file has
    ///    taken the name since step 4, when the put-back fails and the file
    ///    stays under the hidden name, where discovery finds it and archives
    ///    it as a source of its own (see [`put_back`]).
    /// 7. Only then is it unlinked, and the lease released.
    ///
    /// What is left, with the lease: an open that started before the rename
    /// and stalls in the kernel for longer than the grace before reaching
    /// the lease, and a process that opens the file by its HIDDEN name
    /// between step 6 and the unlink, which nothing has reason to do. Either,
    /// if it breaks the lease before the release, is logged as an error. And on
    /// an overlay a process that mapped the file and closed its descriptor,
    /// which nothing here sees ([`crate::write_lease`]). A
    /// crash after step 4 leaves the file under the hidden name in the same
    /// directory (`.vtop-delete.<nanos>.<n>`), never deleted; discovery finds
    /// it and archives it again (a duplicate of what was archived, plus any
    /// late write), then deletes it like any other file.
    fn attempt(
        &self,
        hashed: &mut Option<Box<PrefixChain>>,
        hashing: &mut Duration,
        touched: &mut Option<DeleteCandidate>,
    ) -> DeleteAttempt {
        let path = Path::new(&self.path);
        let mut candidate = &self.candidate;
        match std::fs::symlink_metadata(path) {
            Ok(md) if md.file_type().is_symlink() => return DeleteAttempt::Kept(Kept::Symlink),
            // A FIFO or device swapped in at the path: never opened, since an
            // open of a FIFO blocks a pool thread for as long as no writer
            // comes.
            Ok(md) if !md.is_file() => {
                return DeleteAttempt::Kept(Kept::OtherFile {
                    inode: inode_of(&md),
                })
            }
            Ok(_) => {}
            // GONE is not a failure to retry (review of #631): a candidate
            // kept for a vanished file outlives it, and would be held up
            // against whatever is created at that name next.
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                return DeleteAttempt::Kept(Kept::Gone)
            }
            Err(error) => {
                return DeleteAttempt::Failed {
                    what: format!("the path could not be examined: {error}"),
                    ctime: None,
                }
            }
        }
        let opened = match std::fs::File::open(path) {
            Ok(file) => file,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                return DeleteAttempt::Kept(Kept::Gone)
            }
            Err(error) => {
                return DeleteAttempt::Failed {
                    what: format!("the file could not be opened: {error}"),
                    ctime: None,
                }
            }
        };
        let mut found = candidate.compare(&opened, true);
        if candidate.bytes.archived.is_some()
            && matches!(found, Compared::Kept(Kept::MetadataMoved))
        {
            let now = touched.insert(candidate.clone());
            now.touch(&opened);
            // What was hashed before can have been written to since. A file
            // whose times move again and again would be hashed from its start in
            // every pass, and never to its end: it waits first.
            if hashed.take().is_some() {
                return DeleteAttempt::Touched;
            }
            candidate = now;
            found = candidate.compare(&opened, true);
        }
        if let Compared::Kept(why) = found {
            return candidate.kept(why);
        }
        let Some(archived) = candidate.bytes.archived else {
            return DeleteAttempt::Kept(Kept::NoDigest);
        };
        #[cfg(test)]
        if let Some(hook) = &self.hook {
            hook(path);
        }
        if path.file_name().is_none() {
            return DeleteAttempt::Kept(Kept::Gone);
        }
        let file = match &self.held {
            Some(held) if same_file(held, &opened) => {
                drop(opened);
                held
            }
            _ => &opened,
        };
        let mut unchecked = None;
        let lease = match self.open_check(file) {
            write_lease::Sole::Proven(lease) => Some(lease),
            write_lease::Sole::Open => {
                return DeleteAttempt::Open {
                    during: false,
                    ctime: None,
                }
            }
            // A file whose times moved is not deleted below.
            write_lease::Sole::Unknown(why)
                if self.without_open_check || candidate.touched.is_some() =>
            {
                unchecked = Some(why);
                None
            }
            write_lease::Sole::Unknown(why) => return DeleteAttempt::Refused(why),
            write_lease::Sole::Failed(error) => {
                return DeleteAttempt::Failed {
                    what: format!("the open-file check failed: {error}"),
                    ctime: None,
                }
            }
        };
        // Checked again under the lease: a write between the check above and
        // the grant, from a descriptor since closed, shows here.
        if let Compared::Kept(why) = candidate.compare(file, true) {
            return candidate.kept(why);
        }
        let mut time = self.time;
        // When the time of the pass is over, for a file that is hashed to its
        // end all the same.
        let late = std::cell::Cell::new(None);
        if !self.shows_every_write(file) {
            *hashed = None;
            if let before_delete::Time::Until(until) = time {
                time = before_delete::Time::All;
                late.set(Some(until));
            }
        }
        let started = Instant::now();
        let compared = before_delete::compare(
            file,
            candidate.end_byte,
            archived,
            hashed.get_or_insert_default(),
            time,
            || {
                #[cfg(test)]
                if let Some(hook) = &self.while_hashed {
                    hook(path);
                }
                if late.get().is_some_and(|until| Instant::now() >= until) {
                    late.set(None);
                    tracing::warn!(
                        path = %self.path,
                        bytes = candidate.end_byte,
                        "comparing this file with what was archived takes longer than a pass has \
                         for it. It is compared in one go, and no source is read until that is \
                         done: its filesystem (an overlay, or one in memory) does not show every \
                         write to a file. Keep the source files on a volume of their own, on a \
                         disk, and a long file is compared over several passes"
                    );
                }
                lease.as_ref().is_some_and(|lease| !lease.intact())
            },
        );
        *hashing = started.elapsed();
        match compared {
            before_delete::Compared::Same => {}
            before_delete::Compared::Other => return DeleteAttempt::Kept(Kept::OtherBytes),
            before_delete::Compared::EndsAt(len) => {
                return DeleteAttempt::Kept(Kept::Shrank { len })
            }
            before_delete::Compared::Unreadable(at, error) => {
                return DeleteAttempt::Unreadable { at, error }
            }
            before_delete::Compared::Opened => {
                return DeleteAttempt::Open {
                    during: false,
                    ctime: None,
                }
            }
            before_delete::Compared::NotYet => return DeleteAttempt::Comparing,
        }
        if let Compared::Kept(why) = candidate.compare(file, true) {
            return candidate.kept(self.or_it_left(file, why));
        }
        if candidate.touched.is_some() {
            return DeleteAttempt::Kept(Kept::MetadataMoved);
        }
        #[cfg(test)]
        if let Some(hook) = &self.after_lease {
            hook(path);
        }
        #[cfg(test)]
        let mut forced = self.first_aside.clone();
        let next_name = || {
            #[cfg(test)]
            if let Some(name) = forced.take() {
                return name;
            }
            aside_name(path)
        };
        let aside = match move_aside(path, next_name) {
            Ok(aside) => aside,
            Err(error) => {
                return match stuck_rename(&error) {
                    Some(errno) => DeleteAttempt::Stuck(format!("{errno}: {error}")),
                    // On Windows, also what a writer that still has it open
                    // causes.
                    None => DeleteAttempt::Failed {
                        what: format!("the file could not be moved aside: {error}"),
                        ctime: None,
                    },
                };
            }
        };
        #[cfg(test)]
        if let Some(hook) = &self.after_aside {
            hook(&aside);
        }
        // Put the file back and, if it is leased, say what its ctime is now:
        // the rename and the put-back moved it. Under the lease nothing can
        // have changed the content meanwhile - an opener waits on it, even
        // one that has broken it, until it is released; a chmod or utimes
        // could move the ctime too, but neither changes a byte.
        let restore = |lease: &Option<write_lease::WriteLease<'_>>| {
            put_back(&aside, path);
            lease
                .as_ref()
                .and_then(|_| file.metadata().ok())
                .and_then(|md| ctime_of(&md))
        };
        // An open that resolved the path before the rename reaches the lease
        // within this, and breaks it (step 5 above). Without a lease there is
        // nothing to break, but a write such an open makes lands in time to
        // be seen by the check below.
        std::thread::sleep(DELETE_GRACE);
        // The final checks before the unlink, through the descriptor that
        // holds the lease: opening the renamed file again would break it.
        // The name moved must be the file leased - a rotation can put another
        // file at the path between the open and the rename.
        let moved = std::fs::symlink_metadata(&aside)
            .ok()
            .and_then(|md| dev_ino(&md));
        let Some(moved) = moved else {
            // Something removed or renamed the hidden name in the grace;
            // there is nothing here to put back.
            return DeleteAttempt::Kept(Kept::Gone);
        };
        if Some(moved) != file.metadata().ok().and_then(|md| dev_ino(&md)) {
            put_back(&aside, path);
            return DeleteAttempt::Kept(Kept::OtherFile {
                inode: Some(moved.1),
            });
        }
        if lease.as_ref().is_some_and(|lease| !lease.intact()) {
            return DeleteAttempt::Open {
                during: true,
                ctime: restore(&lease),
            };
        }
        match candidate.compare(file, false) {
            Compared::Unchanged => {
                #[cfg(test)]
                if let Some(hook) = &self.before_unlink {
                    hook(&aside);
                }
                match std::fs::remove_file(&aside) {
                    // Said by `settle_delete`, through `notify`, with the
                    // rest of the delete's decisions.
                    Ok(()) => DeleteAttempt::Deleted {
                        unchecked,
                        opened_at_unlink: lease.as_ref().is_some_and(|lease| !lease.intact()).then(
                            || {
                                // Through the leased descriptor: the file's
                                // link count after the unlink, and its
                                // (device, inode) identity.
                                let md = file.metadata().ok();
                                let names = md.as_ref().and_then(nlink_of).unwrap_or(0);
                                OpenedAtUnlink {
                                    aside: aside.clone(),
                                    names,
                                    identity: md.as_ref().and_then(dev_ino),
                                }
                            },
                        ),
                    },
                    Err(error) => DeleteAttempt::Failed {
                        what: format!("the file was moved aside but could not be deleted: {error}"),
                        ctime: restore(&lease),
                    },
                }
            }
            Compared::Kept(why) => {
                put_back(&aside, path);
                DeleteAttempt::Kept(why)
            }
        }
    }
}

/// How long a delete holds its lease on the file it has moved aside before
/// the final check (#619, review of #689): long enough for an open that
/// resolved the path just before the rename to reach the lease. Writers'
/// opens of the path are never held up by it - after the rename they find a
/// new file. With writers opening, appending and closing in a tight loop, 20
/// and 50 ms both lost nothing where no grace lost lines.
const DELETE_GRACE: Duration = Duration::from_millis(50);

/// For how long a pass reads one file to compare it with what was archived, and
/// for how long, on average, each of the [`FILE_READ_CONCURRENCY`] deletes that
/// run at once does so for all their files. Nothing else is read meanwhile
/// ([`FileSource::delete_due`]).
const HASH_FOR: Duration = Duration::from_secs(1);

/// The level of a `deleted_unchecked` message (#619): WARN the first time
/// in a process, INFO after, so a directory of thousands of files under the
/// opt-in does not log thousands of warnings. Each is counted.
fn unchecked_delete_level() -> tracing::Level {
    static WARNED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
    warn_once(&WARNED)
}

/// The level for a file that nothing recorded a digest of: WARN for the first in
/// an hour, INFO for the others. After an upgrade from a release that wrote none
/// it can be every file. Each is decided once in a process: a WARN comes again
/// only for another such file, or after a restart.
fn no_digest_level() -> tracing::Level {
    static WARNED: std::sync::Mutex<Option<Instant>> = std::sync::Mutex::new(None);
    let mut warned = WARNED.lock().unwrap_or_else(|held| held.into_inner());
    hourly(&mut warned, Instant::now())
}

/// WARN if that was not the answer in the hour before `now`, INFO else.
fn hourly(warned: &mut Option<Instant>, now: Instant) -> tracing::Level {
    let hour = Duration::from_secs(3_600);
    if warned.is_some_and(|at| now.duration_since(at) < hour) {
        return tracing::Level::INFO;
    }
    *warned = Some(now);
    tracing::Level::WARN
}

/// WARN the first time `warned` is consulted, INFO after.
fn warn_once(warned: &std::sync::atomic::AtomicBool) -> tracing::Level {
    if warned.swap(true, std::sync::atomic::Ordering::Relaxed) {
        tracing::Level::INFO
    } else {
        tracing::Level::WARN
    }
}

/// Count one `delete_after_commit` decision (#619) in
/// `vtop_file_delete_decisions_total{outcome}`, when metrics are on.
fn count_delete_decision(outcome: &'static str) {
    // A label outside the documented set is a bug: every test that reaches
    // a decision checks it.
    debug_assert!(
        vtop_core::telemetry::FILE_DELETE_OUTCOMES.contains(&outcome),
        "{outcome} is not in telemetry::FILE_DELETE_OUTCOMES"
    );
    if let Some(metrics) = vtop_core::telemetry::metrics() {
        metrics
            .file_delete_decisions_total
            .with_label_values(&[outcome])
            .inc();
    }
}

fn nanos(time: Duration) -> u64 {
    u64::try_from(time.as_nanos()).unwrap_or(u64::MAX)
}

/// Whether two descriptors are on the same file (device and inode).
fn same_file(a: &std::fs::File, b: &std::fs::File) -> bool {
    let id = |f: &std::fs::File| f.metadata().ok().and_then(|md| dev_ino(&md));
    id(a).is_some() && id(a) == id(b)
}

/// How long a file must go unwritten before `delete_after_commit` removes it,
/// unless configured otherwise (`sources.file.delete_quiet_seconds`).
const DEFAULT_DELETE_QUIET: Duration =
    Duration::from_secs(vtop_core::config::DEFAULT_DELETE_QUIET_SECONDS);

pub struct FileSource {
    paths: Vec<String>,
    format: TelemetryFormat,
    delete_after_commit: bool,
    /// Read each file as a single whole-file record (for binary / compressed
    /// source files that have no line structure) instead of line by line.
    whole_file: bool,
    cursors: HashMap<String, FileCursor>,
    /// Alias-group spellings already warned about (#378), keyed by
    /// (device, inode): the key is the file, the value every spelling a
    /// warning has named for it while it lived. An unchanged persistent
    /// hard link stays one line per process instead of one per discovery
    /// cycle — but a group carrying a spelling no line has named yet warns
    /// again, because a warning that stops naming what to go look at has
    /// stopped being useful. A group that only SHRANK stays silent: fewer
    /// copies is not new information.
    /// A `BTreeSet` so ordering differences between passes can never
    /// masquerade as a change. A sync Mutex because `discover_sources`
    /// takes `&self`; it is locked briefly and never across an await.
    warned_aliases: std::sync::Mutex<HashMap<(u64, u64), BTreeSet<String>>>,
    /// What the last discovery could not look up. A Mutex for the reason
    /// `warned_aliases` is one.
    unseen: std::sync::Mutex<Unseen>,
    /// Which patterns matched no file. A Mutex for the same reason.
    patterns: std::sync::Mutex<Patterns>,
    /// Which files end in a line without a newline. A Mutex for the same
    /// reason.
    open_lines: std::sync::Mutex<OpenLines>,
    /// How long a fully archived file must stay unwritten before
    /// `delete_after_commit` removes it (#619, see [`DeleteCandidate`]).
    delete_quiet: Duration,
    /// For how long the deletes of a pass hash files ([`HASH_FOR`]).
    hash_for: Duration,
    /// See [`Self::compare_no_more`].
    stops: bool,
    /// The files whose delete is due and that are not compared to their ends
    /// yet: what [`Self::still_to_compare`] goes on with.
    to_compare: std::collections::BTreeSet<String>,
    /// Files whose archive is gone: how many were named at WARN since when, and
    /// how many it has not told of yet ([`Self::missing_unnamed`]).
    missing_named: usize,
    missing_named_since: Option<Instant>,
    missing_unnamed: usize,
    /// Runs after the delete decision and before the file is moved aside, so
    /// a test can append exactly in the gap #619 (A) describes.
    #[cfg(test)]
    before_delete: Option<DeleteHook>,
    /// The first aside name a delete tries, so a test can make it one that
    /// is already taken.
    #[cfg(test)]
    first_aside: Option<PathBuf>,
    /// Stands in for the answer of [`before_delete::shows_every_write`], which
    /// depends on where the tests have their files.
    #[cfg(test)]
    shows_every_write: Option<bool>,
    /// Runs after each part of the file that is hashed before it is deleted.
    #[cfg(test)]
    while_hashed: Option<DeleteHook>,
    /// Runs once the delete holds its proof that no other process has the
    /// file open, before the file is moved aside (#619).
    #[cfg(test)]
    after_lease: Option<DeleteHook>,
    /// Runs once the file is moved aside, before the grace (#619).
    #[cfg(test)]
    after_aside: Option<DeleteHook>,
    /// Runs after the final check of the file moved aside, just before the
    /// unlink (#619).
    #[cfg(test)]
    before_unlink: Option<DeleteHook>,
    /// Makes the open-file check answer "cannot tell", as it does on a
    /// platform, filesystem or permission that offers none (#619).
    #[cfg(test)]
    no_open_check: bool,
    /// Every operator message a delete decision produced, as logged (#619).
    #[cfg(test)]
    notices: Vec<String>,
    /// Runs in each pass once every read is done, before any is applied: when
    /// the most descriptors are open (#736).
    #[cfg(test)]
    after_reads: Option<AfterReads>,
    /// How long what a read gave is kept back in a pass, by its path: the
    /// order in which the reads end is then not the one they started in.
    #[cfg(test)]
    read_delay: Option<ReadDelay>,
    /// How often the patterns were listed.
    #[cfg(test)]
    listings: std::sync::atomic::AtomicUsize,
    /// Files left under a delete's hidden name that discovery has warned
    /// about (#619), so the warning is said once per file.
    warned_leftovers: std::sync::Mutex<std::collections::HashSet<String>>,
    /// Delete on the quiet period alone where the engine cannot check that no
    /// other process holds the file open (#619,
    /// `sources.file.delete_without_open_check`).
    delete_without_open_check: bool,
    /// Per path, a descriptor on the file its cursor reads: when the file is
    /// rotated away, it is the way back to a range that fails (#621), and to
    /// the lines not read yet ([`follow`]).
    held: HashMap<String, HeldFile>,
    /// Files that have left the path their ranges were read under, kept to
    /// re-read a failed range from (#621). See [`crate::rotated`].
    rotated: Vec<RotatedFile>,
    /// What was found out about files that seem to be new, by their times.
    new_files: Arc<NewFiles>,
    /// How many descriptors `held` and `rotated` keep open in all.
    max_held: usize,
    /// The names of files, while many ranges are looked for one after the
    /// other ([`Self::list_names_once`]).
    names: std::sync::Mutex<Option<rotated::Names>>,
    /// How many re-reads of rotated files are to fail ([`Self::fail_rereads`]).
    rereads_to_fail: usize,
    /// How long a descriptor in `rotated` is kept, unused and with no re-read
    /// in progress.
    hold_for: Duration,
    /// Paths whose handed-back range a re-read through a rotated file's
    /// descriptor had to refuse, for the engine to count
    /// ([`Self::take_refused_rereads`]).
    refused_rereads: Vec<String>,
    /// Paths where a read found another file, or other content, than the one
    /// before ([`Self::take_replaced`]).
    replaced: std::collections::HashSet<String>,
    /// Paths of renamed files whose handed-back range has just begun to fail,
    /// and is tried again here ([`Self::take_failing_rereads`]).
    failing_rereads: Vec<String>,
    /// Where [`Self::recognise`], or an earlier start, resumed a file, by its
    /// path: what is below is archived under the path the file had before. It is
    /// not where the file is read from.
    resumed: HashMap<String, ProgressMarker>,
    /// The inodes of files, by path, that have a position of their own and are
    /// looked at once more for what is archived under another path
    /// ([`Self::look_again_at`]).
    looked_at_again: HashMap<String, u64>,
    /// The most that is hashed of one of those ([`MOST_COMPARED_AGAIN`]).
    compared_again_at_most: u64,
    /// How many files a start has hashed ([`prove_copy`]).
    hashed: usize,
    /// Files a delete must wait for ([`missing`]).
    missing: missing::MissingRanges,
    /// How long a file that was renamed or removed is looked at after it last
    /// grew ([`rotated::LINGER`]).
    linger: Duration,
    /// The held files that this pass found under another name a source
    /// pattern matches, by path and inode: they are read there ([`follow`]).
    left_for_listed: std::collections::HashSet<(String, u64)>,
    /// Files replaced at their paths with no descriptor kept on them, for the
    /// end of the pass to report ([`Self::report_unheld`]).
    unheld: Vec<follow::Unheld>,
    /// What recovery committed of files that are not the ones their paths'
    /// cursors name, for [`Self::report_left_behind`]; `None` once that has
    /// judged them.
    recovered: Option<follow::RecoveredFiles>,
    /// Which files a descriptor is kept on the last discovery found listed
    /// under some name, by device and inode; taken by the pass after it.
    listed_held: std::sync::Mutex<Option<std::collections::HashSet<(u64, u64)>>>,
    /// See [`Self::take_left_behind`].
    left_behind: usize,
    /// How many renamed files gave up their descriptors since the last report
    /// though their writers can still add to them ([`Self::close_one`]), and
    /// how many bytes in them were not read.
    let_go_early: (usize, u64),
    /// The held files with records this pass has read and not applied yet: a
    /// descriptor on one is not spare.
    pending: std::collections::HashSet<String>,
    /// Per path, the ends of the windows handed back to be rebuilt exactly
    /// (#626, [`SourceAdapter::bound_replays`]): a read stops at the next one
    /// above its start, so the window it rebuilds ends where the failed
    /// attempt's did. Keyed by the end, with the inode and start the window
    /// was read at.
    cuts: HashMap<String, std::collections::BTreeMap<u64, Cut>>,
    /// Paths whose read this pass stopped at a cut, to be read on in the same
    /// pass from the cut (the next window); and paths whose read was set
    /// aside because the file is one already archived under another name,
    /// to be read on from its committed point (#748).
    reached_cut: Vec<String>,
    /// See [`Self::take_unfinished`].
    unfinished: std::collections::HashSet<String>,
    /// See [`Self::read_in_part`].
    read_in_part: std::collections::HashSet<String>,
    /// See [`Self::take_at_end`].
    at_end: std::collections::HashSet<String>,
    /// Windows a read could not rebuild as cut (a line crossed the recorded
    /// end, or the file was found replaced), for the engine to count
    /// ([`Self::take_refused_cuts`]).
    refused_cuts: Vec<RefusedCut>,
    /// Files that left the path a cursor read them under while the engine
    /// ran, with what was committed of them (#748): how a file renamed away
    /// is resumed under its new name. Oldest first, at most
    /// [`MAX_DEPARTED`].
    departed: std::collections::VecDeque<Departed>,
    /// Which paths' cursors last saw each inode, built when a pass first
    /// needs it and dropped once its outcomes are applied
    /// ([`Self::holders_of`]): a pass that reads thousands of new files looks
    /// each one up instead of scanning every cursor for each (#748).
    holders: Option<HashMap<u64, Vec<String>>>,
    /// The files, by inode, of which a range was read again, and not by their cursor
    /// ([`Self::read_apart`]), and how many times.
    apart: HashMap<u64, u32>,
    /// How many files the next read pass may read (#736), set by the engine
    /// before each pass ([`Self::limit_next_pass`]) and used up by it. `None`
    /// reads every file that has something new, as before.
    pass_limit: Option<PassLimit>,
    /// The file the last bounded pass stopped at, first of those it left
    /// unread: the next pass starts there, so files further down the list
    /// are not starved by ones near the top that keep growing (#736).
    pass_resume: Option<String>,
    /// Files whose reads the next pass does not count against its bound
    /// (#736): the engine's buffers for them are already counted.
    pass_continuing: std::collections::HashSet<String>,
    /// The files whose reads the last bounded pass took in, for the engine
    /// to seal on a backlog (review of #1046, S2).
    pass_admitted: std::collections::HashSet<String>,
    /// The files with new data the last pass left for a later one, by their
    /// place in the list it was given, in order.
    pass_deferred: Vec<usize>,
    /// How many cursors have a file waiting ([`Waiting`]): without one, a
    /// pass has nothing to look up.
    waiting: usize,
    /// Counts the passes over all files, for [`Waiting::pass`].
    pass_no: u32,
    /// See [`Self::take_lost_while_left`].
    lost_while_left: LostWhileLeft,
}

/// How many files lost while they waited for their turn one pass names at
/// WARN. The rest are counted there, and named at DEBUG.
pub(crate) const MAX_LOST_NAMED: usize = 100;

/// What became of files that a pass left for a later one and that were no
/// longer at their path when their turn came (#736).
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct LostWhileLeft {
    /// No source pattern finds them now, or they were cut short: what they
    /// held was not read.
    pub lost: usize,
    /// How many of those are named in the log at DEBUG only.
    pub unnamed: usize,
    /// A source pattern finds them under another name, which is not in the
    /// list this pass was given: a pass over a new list reads them.
    pub moved: usize,
}

/// What one read pass may take in (#736): `files` files with new data, and
/// `bytes` of reads, the first read whatever its size.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PassLimit {
    pub files: usize,
    pub bytes: usize,
}

/// How many files that left their paths [`FileSource`] remembers (#748).
/// Past it the oldest is forgotten, and that file, if it turns up under
/// another name, is read from byte 0 again (a duplicate, never a skip).
const MAX_DEPARTED: usize = 1024;

/// A file one of this process's cursors read, as it knew it (#748): the path
/// it read it under, how far it is committed, and the evidence that a file
/// found under another name is it - the inode, the first page, and a page
/// ending at or above the committed point, as [`continuity::proves`] takes
/// them. Taken from a live cursor ([`Self::of_cursor`]), or kept in
/// `FileSource::departed` when the cursor moved on to the file that
/// replaced it.
#[derive(Debug, Clone)]
struct Departed {
    from_path: String,
    inode: u64,
    /// The cursor's committed point: everything below it is archived. Only
    /// VERIFIED ranges move it ([`SourceAdapter::commit_progress`]).
    committed: u64,
    content: ContentFingerprint,
    tail: continuity::Tail,
    /// The file was at least this long: an append-only file never shrinks.
    min_len: u64,
    /// Its ctime at that read ([`is_the_one_read`]).
    ctime: Option<DateTime<Utc>>,
    /// The digest of the bytes below `committed`, if it is known there.
    digest: Option<SeededDigest>,
}

impl Departed {
    /// What `cursor`, reading `path`, knows of its file: `None` when it has
    /// committed nothing of it (a read from byte 0 skips nothing, so there
    /// is nothing to prove), or lacks the inode, the first page, or a page at
    /// or above the committed point. The cursor's committed point is of the
    /// file it last saw: a discontinuity resets both together.
    fn of_cursor(path: &str, cursor: &FileCursor) -> Option<Self> {
        let seen = cursor.seen.as_ref()?;
        let inode = seen.inode?;
        let committed = cursor.committed_byte;
        if committed == 0 {
            return None;
        }
        // The read's own evidence first (the first page and the page below
        // where it stopped), else what the last commit confirmed against the
        // file at the path (the page below the committed point).
        let (content, tail) = match (seen.pages.content(), seen.pages.tail()) {
            (Some(content), Some(tail)) if tail.end >= committed => (content, tail),
            _ => {
                let confirmed = cursor
                    .confirmed_for
                    .as_ref()
                    .filter(|confirmed| confirmed.inode == inode)?;
                (
                    confirmed.pages.content()?,
                    confirmed
                        .pages
                        .tail()
                        .filter(|tail| tail.end >= committed)?,
                )
            }
        };
        Some(Self {
            from_path: path.to_string(),
            inode,
            committed,
            min_len: committed.max(tail.end).max(seen.file_size),
            ctime: seen.ctime,
            content,
            tail,
            digest: PrefixState::seed_at(cursor.prefix.as_ref(), committed),
        })
    }

    /// Whether the file has left `from_path`: the path is gone, or names
    /// another file, and it is on the same filesystem (`dev`) as the
    /// directory the file was read in, since a rename never crosses one. A
    /// path that still names the file (`dev`, inode) is an alias, a hard
    /// link or a symlink beside it, and aliases are two sources by ruling
    /// (#378).
    fn left(&self, dev: u64) -> bool {
        let from = Path::new(&self.from_path);
        let dir = from
            .parent()
            .filter(|dir| !dir.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        let stat = |path: &Path| std::fs::metadata(path).ok().as_ref().and_then(dev_ino);
        stat(dir).is_some_and(|(dir_dev, _)| dir_dev == dev)
            && stat(from) != Some((dev, self.inode))
    }

    /// Whether `file`, now at `path`, is PROVEN to be this one
    /// ([`continuity::proves`]): the inode, the first page, the page ending at
    /// `tail.end`, and at least `min_len` long. And not a new file that was
    /// given the inode ([`is_the_one_read`]).
    fn proves(&self, file: &std::fs::File, path: &str) -> bool {
        let identity = continuity::Identity {
            inode: self.inode,
            contents: &[&self.content],
            tails: &[&self.tail],
            min_len: self.min_len,
        };
        continuity::proves(file, &identity)
            && is_the_one_read(file, path, &self.from_path, self.ctime, &self.content)
    }
}

/// A recorded window's end that reads stop at (#626).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Cut {
    start: u64,
    inode: Option<u64>,
}

/// How many cuts one path keeps; the lowest is dropped beyond it.
const MAX_CUTS_PER_PATH: usize = 1024;

/// A window a read could not rebuild as cut (#626).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RefusedCut {
    /// The file or spool path, or the Kafka topic.
    pub path: String,
    /// The Kafka partition the range is in; `None` for a file or spool.
    pub partition: Option<i32>,
    pub start: u64,
    pub end: u64,
    /// Why, for the operator.
    pub reason: &'static str,
    /// Whether the source may no longer have the range, or a part of it.
    pub gone: bool,
}

/// What recovery knows is already archived of one file at a path (#621): the
/// end of its newest committed range, and which file that was - its inode,
/// its first page, and the page ending at `end_byte` (#620). A rotated file's
/// re-read never starts below the end of a range committed from it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ArchivedEnd {
    pub inode: Option<u64>,
    pub end_byte: u64,
    pub content: Option<ContentFingerprint>,
    pub tail: Option<ContentFingerprint>,
}

impl ArchivedEnd {
    /// Whether the file now at `path` is PROVEN to be the one this row
    /// archived ([`continuity::proves`]): its inode, its first page, the page
    /// ending at `end_byte`, and at least that long. A row without an inode
    /// or either fingerprint proves nothing.
    ///
    /// That is enough where the row and the file have the same path: the bytes
    /// are archived under the name the file has. It is also what a copy is told
    /// by from a file that starts like another one ([`copied_rows`]). For a file
    /// at another path see [`CommittedFile::is_now_at`].
    fn proves_at(&self, path: &Path) -> bool {
        continuity::open_regular(path).is_ok_and(|file| self.proves(&file))
    }

    fn proves(&self, file: &std::fs::File) -> bool {
        let (Some(inode), Some(content), Some(tail)) = (self.inode, &self.content, &self.tail)
        else {
            return false;
        };
        let tail = continuity::Tail {
            end: self.end_byte,
            fingerprint: tail.clone(),
        };
        continuity::proves(
            file,
            &continuity::Identity {
                inode,
                contents: &[content],
                tails: &[&tail],
                min_len: self.end_byte,
            },
        )
    }
}

/// The newest committed row of one file at one path, as recovery reads it
/// from the ledger (#748): what [`FileSource::recognise_rotated`] looks for
/// a rotated file's archived end in.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommittedFile {
    /// The path the file was archived under.
    pub path: String,
    pub archived: ArchivedEnd,
    /// The length the committing batch saw the file at.
    pub observed_size: Option<u64>,
    /// The digest of every byte below the row's end it recorded (#748):
    /// what [`FileSource::recognise_copies`] proves a copy by, and what a
    /// renamed file's chain is carried on from. `None` for a row written
    /// before the field.
    pub prefix: Option<PrefixDigest>,
    /// The ctime the file had when the batch read it: what tells the file,
    /// renamed, from a new one with its inode. `None` for a row written before
    /// v0.10.0.
    pub ctime: Option<DateTime<Utc>>,
}

impl CommittedFile {
    /// Whether the file now at `path`, another one than the row's, is PROVEN to
    /// be the one the row archived ([`ArchivedEnd::proves`]), and not a new file
    /// that was given its inode ([`is_the_one_read`]).
    fn is_now_at(&self, path: &str) -> bool {
        let Ok(file) = continuity::open_regular(Path::new(path)) else {
            return false;
        };
        let content = self.archived.content.as_ref();
        self.archived.proves(&file)
            && content.is_some_and(|content| {
                is_the_one_read(&file, path, &self.path, self.ctime, content)
            })
    }

    /// The same without a word ([`can_be_the_one_read`]).
    fn can_be_at(&self, path: &str) -> bool {
        let file = continuity::open_regular(Path::new(path)).ok();
        let content = self.archived.content.as_ref();
        file.zip(content).is_some_and(|(file, content)| {
            self.archived.proves(&file) && can_be_the_one_read(&file, self.ctime, content)
        })
    }
}

/// How many files with no seed of their own [`FileSource::wanted_rows`] tells
/// apart by their first page. With more, every row is wanted: each first page
/// is up to 4 KiB, and is hashed once for each length a row's first page has.
const MAX_TOLD_APART: usize = 64;

/// The most of a file that a start reads to find out again that its first bytes
/// are archived under another name ([`FileSource::look_again_at`]). No source is
/// read meanwhile, and all it can save is a duplicate.
const MOST_COMPARED_AGAIN: u64 = 1 << 30;

/// The committed rows a restart needs to recognise the files that were
/// renamed or copied while the engine was stopped (#736). There is a row for
/// every file ever archived, and only the few that can be one of the new files
/// are kept: [`FileSource::wanted_rows`] says what to look for,
/// [`Self::keep`] picks the rows as they are read, and
/// [`FileSource::recognise`] decides on them.
///
/// The files can change in between. A row left out could then be one that
/// counts: the only one that proves a file, or the second that forbids to
/// choose. So nothing is decided on rows that were not picked for the file as
/// it is by then: [`FileSource::recognise`] asks for every row instead.
#[derive(Debug, Default)]
pub struct WantedRows {
    /// Every row, whatever it says.
    every: bool,
    /// The inodes of the new files: what a renamed file is found by.
    inodes: std::collections::HashSet<u64>,
    /// The first page of each new file: what a copy is found by.
    heads: Vec<Vec<u8>>,
    /// The digest of the first bytes of each of `heads` that has as many, by
    /// their number. Few rows differ in it, and there is a row a file.
    digests: HashMap<u64, Vec<String>>,
    /// The paths left to look at for a copy; `None` before any was.
    left: Option<std::collections::HashSet<String>>,
    /// The rows wanted, of those read.
    kept: Vec<CommittedFile>,
}

impl WantedRows {
    /// Every row, for the files at `left`.
    fn every(left: Option<std::collections::HashSet<String>>) -> Self {
        Self {
            every: true,
            left,
            ..Self::default()
        }
    }

    /// Take the rows that are wanted of `rows`, which are to be all there are
    /// by the time [`FileSource::recognise`] decides.
    pub fn keep(&mut self, rows: impl IntoIterator<Item = CommittedFile>) {
        for row in rows {
            if self.wants(&row) {
                self.kept.push(row);
            }
        }
    }

    /// Whether to keep `row`. Looks at no file.
    fn wants(&mut self, row: &CommittedFile) -> bool {
        let archived = &row.archived;
        if self.every || archived.inode.is_some_and(|i| self.inodes.contains(&i)) {
            return true;
        }
        // What `copied_rows` asks of a row alone, and of the first page.
        let Some(content) = &archived.content else {
            return false;
        };
        if archived.tail.is_none() || row.prefix.is_none() || archived.end_byte == 0 {
            return false;
        }
        let heads = &self.heads;
        self.digests
            .entry(content.len)
            .or_insert_with(|| {
                let len = usize::try_from(content.len).unwrap_or(usize::MAX);
                heads
                    .iter()
                    .filter_map(|head| head.get(..len))
                    .map(vtop_core::checksum::sha256_bytes)
                    .collect()
            })
            .contains(&content.sha256)
    }

    /// Whether every row that names `inode` was wanted.
    fn has_all_of_inode(&self, inode: u64) -> bool {
        self.every || self.inodes.contains(&inode)
    }

    /// Whether every row that a file starting with `head` can be a copy of
    /// was wanted. Of the very bytes: a file that has grown within its first
    /// page can start like rows it did not start like before.
    fn has_all_starting_like(&self, head: &[u8]) -> bool {
        self.every || self.heads.iter().any(|wanted| wanted == head)
    }
}

/// A matched file whose path's cursor does not name it: new to the source, or
/// come to the path from another one.
struct Unnamed {
    path: String,
    dev: u64,
    inode: u64,
    len: u64,
    /// Its path's cursor does name it: only what is archived of it under
    /// another path is looked for ([`FileSource::look_again_at`]).
    again: bool,
}

/// The rows [`FileSource::recognise_rotated`] tries to prove the file
/// (`dev`, `inode`) against: the rows of its inode, named in a directory on
/// its filesystem, whose own path is gone or now names another file. A row
/// whose path still names this file (the file's own path, or a hard link or
/// symlink beside it) is not a rotation: aliases are two sources by ruling
/// (#378), each read under its own name. A row whose directory is on another
/// filesystem, or is gone, is not this file renamed: inode numbers are per
/// filesystem and a rename never crosses one, and an unknown answers no
/// (the same rule `rotated::find` keeps).
///
/// Only these are opened, and [`CommittedFile::is_now_at`] then decides; it is
/// a function of its own so this filter can be tested apart from the proof,
/// which would reject most of what a looser filter let through.
fn rotated_rows<'r>(
    rows: impl IntoIterator<Item = &'r CommittedFile>,
    dev: u64,
    inode: u64,
) -> impl Iterator<Item = &'r CommittedFile> {
    rows.into_iter().filter(move |row| {
        row.archived.inode == Some(inode)
            && named_on_device(&row.path, dev)
            && !std::fs::metadata(&row.path).is_ok_and(|now| dev_ino(&now) == Some((dev, inode)))
    })
}

/// The regular file at `path`, opened, and its first page. `None` when it
/// cannot be read.
fn first_page(path: &str) -> Option<(std::fs::File, Vec<u8>)> {
    let file = continuity::open_regular(Path::new(path)).ok()?;
    let head = continuity::read_at_most(&file, 0, ContentFingerprint::MAX_LEN as u64).ok()?;
    Some((file, head))
}

/// Whether the directory `path` is named in is on the filesystem `dev`
/// (review of #977). A directory that is gone or cannot be read answers no.
fn named_on_device(path: &str, dev: u64) -> bool {
    let dir = Path::new(path)
        .parent()
        .filter(|dir| !dir.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    std::fs::metadata(dir).is_ok_and(|md| dev_ino(&md).is_some_and(|(on, _)| on == dev))
}

/// The rows [`FileSource::recognise_copies`] may prove the file `inode`,
/// `len` bytes long and starting with `head`, at `path` to be a copy of
/// (#748): rows of ANOTHER path and another inode that carry what the proof
/// needs - the first page, the page ending at the row's end and the digest of
/// every byte below it - whose end and observed length the file reaches,
/// whose first page the file starts with, and whose own path no longer
/// holds what they archived ([`ArchivedEnd::proves_at`] fails there): it is
/// gone, holds another file, or holds the same file truncated or rewritten,
/// which is what `copytruncate` leaves. While a row's path still holds its
/// bytes, a file that starts like it is another file (a plain copy, say),
/// and is a source of its own, read from byte 0.
///
/// Only these are hashed ([`prove_copy`]). A function of its own so the
/// filter can be tested apart from the proof, which would reject most of
/// what a looser filter let through (#967).
fn copied_rows<'r>(
    committed: impl IntoIterator<Item = &'r CommittedFile>,
    path: &'r str,
    inode: u64,
    len: u64,
    head: &'r [u8],
) -> impl Iterator<Item = &'r CommittedFile> {
    // In this order: what the row says, then the file's first page, and only
    // then a look at the row's path - so a matched file that is no copy
    // costs no file access per row.
    committed.into_iter().filter(move |row| {
        let end = row.archived.end_byte;
        row.path != path
            && row.archived.inode.is_some_and(|other| other != inode)
            && row.archived.tail.is_some()
            && row.prefix.is_some()
            && end > 0
            && len >= end.max(row.observed_size.unwrap_or(0))
            && row
                .archived
                .content
                .as_ref()
                .is_some_and(|content| content.matches_head(head))
            && !row.archived.proves_at(Path::new(&row.path))
    })
}

/// The rows that `file`, which starts with `head`, is hashed to prove. For one
/// with a position of its own ([`FileSource::look_again_at`]) that can be a row
/// of the file itself, renamed since: the same tests as for any renamed file
/// ([`rotated_rows`], [`CommittedFile::is_now_at`]), and then every byte below
/// the row's end like those of a copy. The rows of its own path say nothing
/// about another one. Of several, the one that ends first.
fn rows_to_prove<'r>(
    alike: impl Iterator<Item = &'r CommittedFile>,
    file: &'r Unnamed,
    head: &'r [u8],
) -> Vec<&'r CommittedFile> {
    let alike: Vec<&CommittedFile> = alike.collect();
    if file.again {
        let renamed = rotated_rows(alike.iter().copied(), file.dev, file.inode)
            .filter(|row| row.path != file.path && row.archived.end_byte > 0)
            .filter(|row| row.prefix.is_some() && row.can_be_at(&file.path))
            .min_by_key(|row| row.archived.end_byte);
        if let Some(row) = renamed {
            return vec![row];
        }
    }
    copied_rows(alike, &file.path, file.inode, file.len, head).collect()
}

/// What [`prove_copy`] holds a file to: one committed row of another file.
#[derive(Debug, Clone)]
struct CopyOf {
    /// The file's own inode.
    inode: u64,
    /// The row's end: the bytes below it are the ones proven.
    end: u64,
    /// The row's end or the length its batch saw, the larger: a copy shorter
    /// than the original was seen to be is a partial copy.
    min_len: u64,
    content: ContentFingerprint,
    tail: continuity::Tail,
    digest: PrefixDigest,
}

impl CopyOf {
    /// What `row` holds the file `inode` to; `None` when it carries too little.
    fn of(row: &CommittedFile, inode: u64) -> Option<Self> {
        let end = row.archived.end_byte;
        Some(Self {
            inode,
            end,
            min_len: end.max(row.observed_size.unwrap_or(0)),
            content: row.archived.content.clone()?,
            tail: continuity::Tail {
                end,
                fingerprint: row.archived.tail.clone()?,
            },
            digest: row.prefix.clone()?,
        })
    }

    /// Whether `file` has the two pages, by [`continuity::proves`] with the
    /// file's own inode. Cheap, and nearly every file that is no copy fails it.
    fn has_pages(&self, file: &std::fs::File) -> bool {
        let identity = continuity::Identity {
            inode: self.inode,
            contents: &[&self.content],
            tails: &[&self.tail],
            min_len: self.min_len,
        };
        continuity::proves(file, &identity)
    }
}

/// A proven copy, and how far its bytes are archived.
struct ProvenCopy {
    archived: Archived,
    /// The page that ends where the archived bytes do.
    tail: Option<ContentFingerprint>,
    /// The ctime that `file` had before it was hashed.
    ctime: Option<DateTime<Utc>>,
}

/// Whether `file` holds exactly the bytes that were read below `of`'s end
/// (#748), and if so how far they are archived by `rows`, what the ledger has
/// of the file `of` is a row of. Blocking: it reads every byte below the end,
/// so it runs on the blocking pool.
///
/// The two pages first ([`CopyOf::has_pages`]). Then every
/// byte below the end is hashed as the reads that archived them hashed them
/// ([`PrefixChain`]) and compared with the row's digest: a file with the same
/// first page and the same page at the end but other bytes between them is
/// not the copy. Last, the file must still be what it was when the hash
/// began - the same length, mtime and ctime - so a copy still being written
/// is read from byte 0. Anything unknown answers no.
fn prove_copy(
    file: &std::fs::File,
    of: &CopyOf,
    rows: Vec<LedgerRow>,
    path: &str,
) -> std::io::Result<ProvenCopy> {
    use std::io::{Error, Read, Seek};
    let before = file.metadata()?;
    if !of.has_pages(file) {
        return Err(Error::other("its first or its last page is another one"));
    }
    let mut reader = file;
    reader.seek(std::io::SeekFrom::Start(0))?;
    let mut chain = PrefixChain::new();
    let mut proof = RangeProof::of(rows, of.end);
    let mut buf = vec![0u8; 1 << 20];
    loop {
        proof.hashed_to(&chain);
        if chain.pos() >= of.end {
            break;
        }
        let left = proof.next_end().unwrap_or(of.end) - chain.pos();
        let want = usize::try_from(left).map_or(buf.len(), |left| left.min(buf.len()));
        match reader.read(&mut buf[..want]) {
            Ok(0) => return Err(Error::other("it is shorter now")),
            Ok(n) => chain.update(&buf[..n]),
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
            Err(e) => return Err(e),
        }
    }
    // The ranges would not count either, but the file would be named a copy and
    // take the row from the one that is.
    if chain.digest() != of.digest {
        return Err(Error::other("it has other bytes"));
    }
    let head = continuity::read_at_most(file, 0, ContentFingerprint::MAX_LEN as u64)?;
    let archived = proof.archived(&head);
    let page = archived.end.min(ContentFingerprint::MAX_LEN as u64);
    let tail = continuity::read_at_most(file, archived.end - page, page)?;
    // A test's write while the file is being hashed.
    #[cfg(test)]
    run_read_hook(path);
    #[cfg(not(test))]
    let _ = path;
    let after = file.metadata()?;
    // Each piece of evidence must be there to compare: a platform that
    // gives no mtime or ctime proves nothing about a copy still being
    // written, so it is not resumed.
    fn known_and_equal<T: PartialEq>(before: Option<T>, after: Option<T>) -> bool {
        before
            .zip(after)
            .is_some_and(|(before, after)| before == after)
    }
    let unchanged = inode_of(&after) == Some(of.inode)
        && after.len() == before.len()
        && known_and_equal(before.modified().ok(), after.modified().ok())
        && known_and_equal(ctime_of(&before), ctime_of(&after));
    if !unchanged {
        return Err(Error::other("it was written to while it was compared"));
    }
    Ok(ProvenCopy {
        archived,
        tail: ContentFingerprint::of_tail(&tail),
        ctime: ctime_at(&before),
    })
}

/// A file [`FileSource::recognise_rotated`] resumed at the end of what was
/// archived of it under another path (#748).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Recognised {
    /// Where the file is now.
    pub path: String,
    /// The path it was archived under before it was rotated away.
    pub from_path: String,
    /// The byte its cursor resumes at: the end of the committed row.
    pub end_byte: u64,
}

/// What one file's read in a pass came to, kept until the last read of the
/// pass has ended.
struct KeptOutcome {
    /// Where the read was to start.
    start: u64,
    outcome: PassOutcome,
    /// The inodes of the rotated files that were found at their ends (#621).
    drained: Vec<u64>,
}

/// What a pass has found out so far about the files that wait for their turn
/// ([`FileSource::settle_waiting`]).
struct PassWaits {
    /// How many files wait after this pass.
    still: usize,
    /// The paths whose file is no longer there, that file, and why.
    lost: Vec<(String, Waiting, &'static str)>,
    /// Every file of the pass, when a lost one may be among them.
    found: Vec<Waiting>,
}

/// Why a file that waited for its turn is lost.
const REPLACED: &str = "another file is at its path";
const CUT: &str = "it was cut short";
const GONE: &str = "it is gone from its path";

/// A regular file a source pattern matches, with what its stat said that
/// anything asks for later. There is one for every file at once, so the
/// `Metadata` itself, several times this size, is not kept (#736).
struct Matched {
    path: String,
    /// `None` on a platform without inodes ([`dev_ino`]).
    id: Option<(u64, u64)>,
    len: u64,
}

/// What the source's patterns match ([`FileSource::matched_files`]): each
/// regular file once, the paths that could not be looked up
/// ([`Match::Unseen`]), and the spellings taken, of both.
struct MatchedFiles {
    files: Vec<Matched>,
    unseen: Vec<(PathBuf, String)>,
    seen: std::collections::HashSet<PathBuf>,
    /// What each pattern matched, in their order, before the files that two
    /// of them match were made one.
    by_pattern: Vec<patterns::Matched>,
}

/// What a test looks at once every read of a pass is done.
#[cfg(test)]
type AfterReads = Box<dyn Fn(&FileSource) + Send + Sync>;
/// How long a test keeps back what the read of a path gave.
#[cfg(test)]
type ReadDelay = Box<dyn Fn(&str) -> Duration + Send + Sync>;

#[cfg(test)]
type DeleteHook = std::sync::Arc<dyn Fn(&Path) + Send + Sync>;

impl FileSource {
    pub fn new(paths: Vec<String>, format: TelemetryFormat, delete_after_commit: bool) -> Self {
        Self::with_mode(paths, format, delete_after_commit, false)
    }

    /// Construct with an explicit whole-file mode.
    pub fn with_mode(
        paths: Vec<String>,
        format: TelemetryFormat,
        delete_after_commit: bool,
        whole_file: bool,
    ) -> Self {
        Self {
            paths,
            format,
            delete_after_commit,
            whole_file,
            cursors: HashMap::new(),
            warned_aliases: std::sync::Mutex::new(HashMap::new()),
            unseen: Default::default(),
            patterns: Default::default(),
            open_lines: Default::default(),
            held: HashMap::new(),
            rotated: Vec::new(),
            new_files: Arc::default(),
            max_held: rotated::MAX_HELD_FILES,
            names: std::sync::Mutex::default(),
            rereads_to_fail: 0,
            hold_for: rotated::HOLD_FOR,
            refused_rereads: Vec::new(),
            replaced: Default::default(),
            failing_rereads: Vec::new(),
            resumed: HashMap::new(),
            looked_at_again: HashMap::new(),
            compared_again_at_most: MOST_COMPARED_AGAIN,
            hashed: 0,
            missing: Default::default(),
            linger: rotated::LINGER,
            left_for_listed: std::collections::HashSet::new(),
            unheld: Vec::new(),
            recovered: Some(follow::RecoveredFiles::default()),
            listed_held: std::sync::Mutex::new(None),
            left_behind: 0,
            let_go_early: (0, 0),
            pending: std::collections::HashSet::new(),
            cuts: HashMap::new(),
            reached_cut: Vec::new(),
            unfinished: Default::default(),
            read_in_part: Default::default(),
            at_end: Default::default(),
            refused_cuts: Vec::new(),
            departed: std::collections::VecDeque::new(),
            holders: None,
            apart: HashMap::new(),
            pass_limit: None,
            pass_resume: None,
            pass_continuing: std::collections::HashSet::new(),
            pass_admitted: std::collections::HashSet::new(),
            pass_deferred: Vec::new(),
            waiting: 0,
            pass_no: 0,
            lost_while_left: LostWhileLeft::default(),
            delete_quiet: DEFAULT_DELETE_QUIET,
            hash_for: HASH_FOR,
            stops: false,
            to_compare: std::collections::BTreeSet::new(),
            missing_named: 0,
            missing_named_since: None,
            missing_unnamed: 0,
            #[cfg(test)]
            before_delete: None,
            #[cfg(test)]
            first_aside: None,
            #[cfg(test)]
            shows_every_write: None,
            #[cfg(test)]
            while_hashed: None,
            #[cfg(test)]
            after_lease: None,
            #[cfg(test)]
            after_aside: None,
            #[cfg(test)]
            before_unlink: None,
            #[cfg(test)]
            no_open_check: false,
            #[cfg(test)]
            notices: Vec::new(),
            #[cfg(test)]
            after_reads: None,
            #[cfg(test)]
            read_delay: None,
            #[cfg(test)]
            listings: std::sync::atomic::AtomicUsize::new(0),
            warned_leftovers: std::sync::Mutex::new(std::collections::HashSet::new()),
            // Off by default. Except in this crate's own tests off Linux
            // (#619): no platform but Linux has a check that no process holds
            // a file open, so there every delete is refused unless the
            // operator sets `delete_without_open_check` - and the tests that
            // prove what a delete does would prove nothing but the refusal.
            // Those tests run on macOS in CI with the opt-in, the only way a
            // delete happens there. The tests that need the check run on
            // Linux only, and the refusal itself is pinned by tests that turn
            // the opt-in off.
            delete_without_open_check: cfg!(all(test, not(target_os = "linux"))),
        }
    }

    /// How long a fully archived file must stay unwritten before
    /// `delete_after_commit` removes it (#619). Zero deletes as soon as a
    /// commit covers the file - still only through the lease, rename and
    /// check of [`DeleteJob::run`], so never while a process has it open.
    pub fn with_delete_quiet_period(mut self, quiet: Duration) -> Self {
        self.delete_quiet = quiet;
        self
    }

    /// Whether `delete_after_commit` may delete a file on the quiet period
    /// alone where it cannot check that no other process holds the file open
    /// (#619). Off by default: such a file is kept. On, a writer that still
    /// holds the file open and is silent for longer than the quiet period
    /// loses what it writes next.
    pub fn with_delete_without_open_check(mut self, allow: bool) -> Self {
        self.delete_without_open_check = allow;
        self
    }

    /// The regular files the source's patterns match, each once, with the
    /// identity that tells them apart (one stat per file): what discovery
    /// lists, and what [`Self::recognise_rotated`] looks at. In pattern
    /// order, each pattern's matches in `glob`'s (sorted) order. With them,
    /// the spellings already taken ([`without_dot_components`]), so
    /// discovery adds no second spelling of one of them.
    fn matched_files(&self) -> Result<MatchedFiles, VtopError> {
        #[cfg(test)]
        self.listings
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let mut files = Vec::new();
        let mut unseen = Vec::new();
        let mut seen = std::collections::HashSet::<std::path::PathBuf>::new();
        let mut by_pattern = Vec::with_capacity(self.paths.len());
        for pattern in &self.paths {
            let mut of_this = patterns::Matched::default();
            // ONE metadata call answers both questions: the is-a-file test
            // and the identity the alias check needs. A second stat per file
            // per cycle would tax back part of what #363 reclaimed.
            each_match(pattern, |found| match found {
                Match::File(p, md) => {
                    of_this.files += 1;
                    if seen.insert(without_dot_components(&p)) {
                        files.push(Matched {
                            path: p.to_string_lossy().into_owned(),
                            id: dev_ino(&md),
                            len: md.len(),
                        });
                    }
                }
                Match::Unseen(p, why) => {
                    of_this.unseen += 1;
                    if seen.insert(without_dot_components(&p)) {
                        unseen.push((p, why));
                    }
                }
            })?;
            by_pattern.push(of_this);
        }
        Ok(MatchedFiles {
            files,
            unseen,
            seen,
            by_pattern,
        })
    }

    /// The matched files whose path's cursor does not name them: after every
    /// path's own seed, the ones a restart may recognise. None with
    /// `delete_after_commit`, which recognises nothing
    /// ([`Self::recognise_rotated`]), and none for a bad pattern, which
    /// discovery reports.
    fn unnamed_files(&self) -> Vec<Unnamed> {
        if self.delete_after_commit {
            return Vec::new();
        }
        let Ok(matched) = self.matched_files() else {
            return Vec::new();
        };
        matched
            .files
            .into_iter()
            .filter_map(|Matched { path, id, len }| {
                let (dev, inode) = id?;
                let own_seed = self
                    .cursors
                    .get(&path)
                    .and_then(|cursor| cursor.seen.as_ref())
                    .and_then(|seen| seen.inode);
                (own_seed != Some(inode)).then_some(Unnamed {
                    path,
                    dev,
                    inode,
                    len,
                    again: false,
                })
            })
            .collect()
    }

    /// Look at the files `asked` (paths and inodes) as at those no seed names
    /// ([`Self::unnamed_files`]), though theirs does: a batch of each failed and
    /// begins below everything that is archived under its path. An earlier start
    /// may have recognised the file, resumed it above that byte, and stopped
    /// before it closed the row of the batch. Only that start knew it, so this
    /// one finds it out again. The position of the file stays as it is. What is
    /// found is only where the bytes below it are archived
    /// ([`Self::note_resumed`]). Called once every path has its own seed.
    pub fn look_again_at(&mut self, asked: impl IntoIterator<Item = (String, u64)>) {
        self.looked_at_again = asked
            .into_iter()
            .filter(|(path, inode)| self.can_look_again_at(path, *inode))
            .collect();
    }

    /// Whether [`Self::look_again_at`] looks at the file `inode` at `path`: it has
    /// a position of its own, and files are recognised under other names at all.
    pub fn can_look_again_at(&self, path: &str, inode: u64) -> bool {
        let cursor = self.cursors.get(path);
        let seen = cursor.and_then(|cursor| cursor.seen.as_ref());
        !self.delete_after_commit && seen.and_then(|seen| seen.inode) == Some(inode)
    }

    /// Take the file at `path` off the list of [`Self::look_again_at`]: it is to be
    /// hashed up to the end of `row`, once, whatever comes of it. `false` when that
    /// is more than [`MOST_COMPARED_AGAIN`]. Its range is archived again then.
    fn is_compared_again(&mut self, path: &str, row: &CommittedFile) -> bool {
        self.looked_at_again.remove(path);
        let end = row.archived.end_byte;
        let is_short = end <= self.compared_again_at_most;
        if !is_short {
            tracing::info!(
                event = "file_too_long_to_compare",
                path,
                from_path = %row.path,
                bytes = end,
                "the first {end} bytes of {path} may be archived under {}. A start compares at \
                 most {} bytes of a file that it goes on in where it was, so it does not find \
                 out. The range of a failed batch that begins, as far as the state store was \
                 asked, below what is archived under {path} is archived now, maybe for the \
                 second time; nothing is lost",
                row.path,
                self.compared_again_at_most
            );
        }
        is_short
    }

    /// The file at `path` was hashed up to the end of `row`, and is not proven to
    /// hold what was read there.
    fn say_not_proven(path: &str, row: &CommittedFile, again: bool, error: &std::io::Error) {
        let end = row.archived.end_byte;
        if again {
            tracing::info!(
                event = "file_compared_in_vain",
                path,
                from_path = %row.path,
                bytes = end,
                error = %error,
                "{path} starts like the file archived under {} but is not shown to hold its \
                 first {end} bytes: {error}. The range of a failed batch that begins, as far as \
                 the state store was asked, below what is archived under {path} is archived now; \
                 if it was archived under {} after all, for the second time",
                row.path,
                row.path
            );
            return;
        }
        tracing::debug!(
            path,
            from_path = %row.path,
            error = %error,
            "{path} starts like the file archived under {} but is not shown to hold its first \
             {end} bytes: {error}",
            row.path
        );
    }

    /// How many files were hashed to compare them with what is archived under
    /// other paths.
    pub fn files_hashed(&self) -> usize {
        self.hashed
    }

    /// [`Self::unnamed_files`], and after them the files of
    /// [`Self::look_again_at`] that are still at their paths and were not
    /// compared yet. Of two files that hold the same bytes, the new one is so
    /// the first to be resumed.
    fn files_to_compare(&self) -> Vec<Unnamed> {
        let mut files = self.unnamed_files();
        let again = self.looked_at_again.iter();
        files.extend(again.filter_map(|(path, asked)| {
            let md = std::fs::metadata(path).ok().filter(|md| md.is_file())?;
            let (dev, inode) = dev_ino(&md)?;
            (inode == *asked).then(|| Unnamed {
                path: path.clone(),
                dev,
                inode,
                len: md.len(),
                again: true,
            })
        }));
        files
    }

    /// The committed rows [`Self::recognise`] needs, once every path has its
    /// own seed ([`Self::seed_committed_from`]). `None` when there is nothing to
    /// recognise, and so no row to read: every matched file is the one its
    /// path's seed names, as after a restart that nothing was rotated or
    /// written before, or is empty, or nothing was archived yet.
    ///
    /// An empty file holds nothing that was archived of any file: every row
    /// that proves one has a first page. One that is written to before the
    /// decision was not looked for, and is decided on every row.
    pub fn wanted_rows(&self) -> Option<WantedRows> {
        if self.cursors.is_empty() {
            return None;
        }
        let mut files = self.files_to_compare();
        files.retain(|file| file.len > 0);
        if files.is_empty() {
            return None;
        }
        if files.len() > MAX_TOLD_APART {
            tracing::info!(
                event = "recognition_reads_every_row",
                files = files.len(),
                "{} files are to be compared with what is archived under other names: new ones, \
                 and those with a failed batch below all that is archived under their own. That \
                 is more than the {MAX_TOLD_APART} the file source tells apart while it reads \
                 the ledger: every committed row of the file source is held in memory until that \
                 is done",
                files.len()
            );
            return Some(WantedRows::every(None));
        }
        let mut wanted = WantedRows::default();
        for file in files {
            wanted.inodes.insert(file.inode);
            // A file that cannot be read now is not decided on later, unless
            // every row is there.
            wanted
                .heads
                .extend(first_page(&file.path).map(|(_, head)| head));
        }
        Some(wanted)
    }

    /// Resume the files that were renamed ([`Self::recognise_rotated`]) or
    /// copied ([`Self::recognise_copies`]) while the engine was stopped, from
    /// the rows of the ledger that `wanted` kept. Called once every path has
    /// its own seed. Returns what it resumed and, when a file is no longer as
    /// it was when `wanted` was made, the rows to read for what it left
    /// undecided. Those are every row, so a second call leaves nothing.
    /// `rows` are what [`WantedRows::ledger_rows`] asked for.
    pub async fn recognise(
        &mut self,
        wanted: &WantedRows,
        rows: &LedgerRows,
    ) -> (Vec<Recognised>, Option<WantedRows>) {
        let mut recognised = Vec::new();
        if wanted.left.is_none() {
            match self.recognise_rotated(&wanted.kept, wanted) {
                Some(renamed) => recognised = renamed,
                None => {
                    tracing::info!(
                        event = "recognition_reads_every_row",
                        "a file came to a path of the file source, or an empty one was written \
                         to, while the ledger was read: the ledger is read again, and every \
                         committed row of the file source held in memory until the new files are \
                         compared with what is archived"
                    );
                    return (recognised, Some(WantedRows::every(None)));
                }
            }
        }
        let (copies, undecided) = self.recognise_copies(&wanted.kept, wanted, rows).await;
        recognised.extend(copies);
        if undecided.is_empty() {
            return (recognised, None);
        }
        tracing::info!(
            event = "recognition_reads_every_row",
            files = undecided.len(),
            path = undecided.iter().min().map(String::as_str),
            "{} file(s) to be compared with what is archived under other names do not start with \
             what was read of them before the ledger was: they were written to, came since, or \
             could not be read then. The ledger is read again, and every committed row of the \
             file source held in memory until they are compared",
            undecided.len()
        );
        (recognised, Some(WantedRows::every(Some(undecided))))
    }

    /// Resume the files that were rotated away, by rename, from the path
    /// they were archived under while the engine was stopped (#748). Called
    /// once at startup, after every path's own seed
    /// ([`Self::seed_committed_from`]): `committed` is the newest committed
    /// row of each file that has lived at each path
    /// (`StateStore::committed_cursors_by_file`). Returns what it resumed.
    ///
    /// A path with no cursor is read from byte 0. After `app.log` is renamed
    /// to `app.log.1` while the engine is down, `app.log.1` is such a path,
    /// and with a pattern that matches it the bytes archived under `app.log`
    /// were archived a second time. Now a matched file is resumed at the end
    /// of a committed row of ANOTHER path when, and only when:
    ///
    /// - its own path's seed does not already name its inode (that seed
    ///   stands, as it always did);
    /// - the row names its inode and carries both fingerprints, the first
    ///   page and the page ending at the row's end (#578, #620; a row ending
    ///   at byte 0 has no such page);
    /// - the row's own path no longer names this file (same device and
    ///   inode): a hard link or symlink that still does is an alias, and
    ///   aliases are two sources by ruling (#378) (`rotated_rows`);
    /// - the row's directory is on the file's filesystem: a rename never
    ///   crosses one, and inode numbers are per filesystem (`rotated_rows`);
    /// - the file is matched under no other path whose seed does not name
    ///   it: of two new names, one is an alias, and which cannot be told;
    /// - and the file is PROVEN to be the row's ([`continuity::proves`]):
    ///   that inode, the first page, the page ending at the row's end, and
    ///   at least that long. Anything unknown answers no;
    /// - and it is not a new file that was given the inode after the row's
    ///   file was deleted, and starts like it ([`is_the_one_read`]).
    ///
    /// Of several proven rows the smallest end wins: each is a committed
    /// point of this very file, and a duplicate is the cheaper error.
    ///
    /// Not with `delete_after_commit`: a recognised file that is already
    /// archived to its end would never be read, so never committed, so never
    /// deleted. It is read again from byte 0 and then deleted, as before.
    ///
    /// What stays a re-read (a duplicate, never a hole): a `copytruncate`
    /// copy (a new inode, so no positive identity), a row written before the
    /// fingerprints, and a row history pruning removed. A rotation by a
    /// running engine is resumed from what the engine knows in memory
    /// (`adopt_renamed`).
    ///
    /// `None`, and nothing resumed, when `committed` may lack a row of one of
    /// the files: one that came since `wanted` was made.
    fn recognise_rotated(
        &mut self,
        committed: &[CommittedFile],
        wanted: &WantedRows,
    ) -> Option<Vec<Recognised>> {
        let mut recognised = Vec::new();
        // The paths a rotation can have renamed a file to.
        let unseeded = self.unnamed_files();
        if !unseeded
            .iter()
            .all(|f| f.len == 0 || wanted.has_all_of_inode(f.inode))
        {
            return None;
        }
        // How many of those name each file (review of #977).
        let mut names: HashMap<(u64, u64), usize> = HashMap::new();
        for file in &unseeded {
            *names.entry((file.dev, file.inode)).or_default() += 1;
        }
        // The rows by inode, so each file looks only at its own (review of
        // #977: not every row for every matched file).
        let mut by_inode: HashMap<u64, Vec<&CommittedFile>> = HashMap::new();
        for row in committed {
            if let Some(inode) = row.archived.inode {
                by_inode.entry(inode).or_default().push(row);
            }
        }
        for Unnamed {
            path,
            dev,
            inode,
            len,
            ..
        } in unseeded
        {
            if len == 0 {
                continue;
            }
            let rows = by_inode.get(&inode).into_iter().flatten().copied();
            let proven: Vec<&CommittedFile> = rotated_rows(rows, dev, inode)
                .filter(|row| row.is_now_at(&path))
                .collect();
            let Some(row) = proven
                .iter()
                .copied()
                .min_by_key(|row| row.archived.end_byte)
            else {
                continue;
            };
            // A rename leaves one new name. A file under two or more new
            // names has an alias among them, which is a source of its own
            // read from byte 0 (#378), and which one was renamed cannot be
            // told: none is resumed, a duplicate rather than a skip. The old
            // paths' seeds of the file are not offered to the first read
            // either (`adopt_renamed`), or it would resume one of the names
            // after all.
            if names.get(&(dev, inode)).is_some_and(|count| *count > 1) {
                for from in &proven {
                    if let Some(cursor) = self.cursors.get_mut(&from.path) {
                        if cursor.seen.as_ref().and_then(|seen| seen.inode) == Some(inode) {
                            cursor.set_handed_on(true);
                        }
                    }
                }
                tracing::info!(
                    path = %path,
                    from_path = %row.path,
                    inode,
                    "not resuming {path} from what was archived under {}: the file is matched \
                     under more than one new path, so which one it was renamed to cannot be \
                     told; it is read from byte 0",
                    row.path
                );
                continue;
            }
            let end_byte = row.archived.end_byte;
            self.seed_committed_from(
                &path,
                end_byte,
                Some(inode),
                row.observed_size,
                row.archived.content.clone(),
                row.archived.tail.clone(),
            );
            // The same bytes: the row's digest of them carries on here.
            self.seed_prefix_digest(&path, end_byte, row.prefix.clone());
            let at = ArchivedEnd {
                inode: Some(inode),
                ..row.archived.clone()
            };
            self.note_resumed(&path, at, row, row.prefix.clone(), row.ctime);
            self.seed_ctime(&path, row.ctime);
            // The old path's seed names the file too, at a committed point
            // that is no longer the newest once this path archives more of
            // it: it is not offered when the file moves on again.
            if let Some(from) = self.cursors.get_mut(&row.path) {
                if from.seen.as_ref().and_then(|seen| seen.inode) == Some(inode) {
                    from.set_handed_on(true);
                }
            }
            tracing::info!(
                path = %path,
                from_path = %row.path,
                inode,
                archived_bytes = end_byte,
                "resuming {path} at byte {end_byte}: it is the file archived under {} up to that \
                 byte (the same inode, first page and page ending there), rotated away while the \
                 engine was stopped; its first {end_byte} bytes are not archived again",
                row.path
            );
            recognised.push(Recognised {
                path,
                from_path: row.path.clone(),
                end_byte,
            });
        }
        Some(recognised)
    }

    /// Resume the files that are copies of a file archived under another
    /// path, made while the engine was stopped (#748): logrotate's
    /// `copytruncate` copies `app.log` to `app.log.1` and truncates `app.log`
    /// in place. The copy is a new inode, so [`Self::recognise_rotated`],
    /// which follows inodes, cannot resume it, and a pattern that matches it
    /// archived its first bytes a second time. Called once at startup, after
    /// `recognise_rotated`, with the same rows. Returns what it resumed.
    ///
    /// A first page and the page ending at the row's end do not prove a file
    /// with another inode holds the bytes between them: two files can share a
    /// header and a page and differ in between, and skipping to the end of
    /// such a lookalike would lose data. So the proof is every byte: a matched
    /// file is resumed at the end of a committed row of another path when,
    /// and only when:
    ///
    /// - its path's cursor does not already name its inode (its own seed, or
    ///   a rename `recognise_rotated` proved);
    /// - exactly one row passes [`copied_rows`]: another path and another
    ///   inode, carrying both pages and the digest of every byte below its
    ///   end, the file at least as long as the end and as the original was
    ///   seen to be, and the row's own path no longer holding those bytes.
    ///   Two or more (two originals that were the same bytes, say) are not
    ///   told apart: the file is read from byte 0;
    /// - and [`prove_copy`] holds: both pages, then every byte below the end
    ///   hashed to the row's digest ([`PrefixChain`]), and the file unchanged
    ///   while it was hashed.
    ///
    /// That proves which bytes were read below the end, not that they were
    /// archived. A batch can fail and its range be cut away with the file
    /// before it is read again, while a later batch of the same content is
    /// committed. The copy still holds that range. So it is resumed where the
    /// committed ranges among `rows` stop reaching from byte 0 without a gap
    /// ([`archived`]), and one WARN names the gap.
    ///
    /// The cost is one sequential read of the file up to the row's end, on
    /// the blocking pool, once per such file and restart, and only for a file
    /// that has passed every cheap test above. What is resumed is not read
    /// below that point, so the hash costs no more than the re-read it saves; a
    /// file that fails the hash is read from byte 0 as before.
    ///
    /// Not with `delete_after_commit`, for the reason `recognise_rotated`
    /// gives. A row written before the digest proves nothing: its copy is
    /// read from byte 0, as before.
    ///
    /// Only the newest row of each file is here. A copy of what a file held
    /// before that is looked for next ([`Self::recognise_replaced`]).
    ///
    /// With them, the paths nothing was decided for, because `committed` may
    /// lack a row their file is like: it does not start as it did when
    /// `wanted` was made, or came since.
    async fn recognise_copies(
        &mut self,
        committed: &[CommittedFile],
        wanted: &WantedRows,
        rows: &LedgerRows,
    ) -> (Vec<Recognised>, std::collections::HashSet<String>) {
        let mut recognised = Vec::new();
        let mut undecided = std::collections::HashSet::new();
        let by_head = ByHead::of(committed);
        for unnamed in self.files_to_compare() {
            let decided = |left: &std::collections::HashSet<String>| !left.contains(&unnamed.path);
            if unnamed.len == 0 || wanted.left.as_ref().is_some_and(decided) {
                continue;
            }
            let Some((file, head)) = first_page(&unnamed.path) else {
                continue;
            };
            let has_all = wanted.has_all_starting_like(&head)
                && (!unnamed.again || wanted.has_all_of_inode(unnamed.inode));
            if !has_all {
                undecided.insert(unnamed.path);
                continue;
            }
            let alike = by_head.starting(&head).into_iter().map(|n| &committed[n]);
            let alike = rows_to_prove(alike, &unnamed, &head);
            let (path, inode, again) = (&unnamed.path, unnamed.inode, unnamed.again);
            let [row] = alike.as_slice() else {
                if alike.len() > 1 && !again {
                    tracing::info!(
                        path = %path,
                        candidates = alike.len(),
                        "{path} starts like {} files archived under other paths that no longer \
                         hold them; it is not resumed at the end of any of them, and is read from \
                         byte 0 (its archived bytes may be archived again)",
                        alike.len()
                    );
                }
                continue;
            };
            let Some(of) = CopyOf::of(row, inode) else {
                continue;
            };
            // Its original can have been written anew since: then it is looked for
            // among the contents before that ([`Self::recognise_replaced`]).
            if !of.has_pages(&file) {
                continue;
            }
            if again && !self.is_compared_again(path, row) {
                continue;
            }
            self.hashed += 1;
            let (proving, known) = (path.clone(), rows.of(row));
            let proving = move || prove_copy(&file, &of, known, &proving);
            let proven = tokio::task::spawn_blocking(proving).await;
            let proven = proven.unwrap_or_else(|e| {
                Err(std::io::Error::other(vtop_core::task_ended(
                    e.is_panic(),
                    &e,
                )))
            });
            let copy = match proven {
                Ok(copy) => copy,
                Err(error) => {
                    Self::say_not_proven(path, row, again, &error);
                    continue;
                }
            };
            if again {
                self.note_archived_elsewhere(path, inode, row, copy);
                continue;
            }
            recognised.extend(self.resume_copy(path.clone(), inode, row, copy));
        }
        (recognised, undecided)
    }

    /// The file `inode` at `path`, which has a position of its own, holds what
    /// was read up to the end of `row` under another path, and so much of that is
    /// archived. That is noted, and the position stays: a start resumed the file
    /// there before.
    fn note_archived_elsewhere(
        &mut self,
        path: &str,
        inode: u64,
        row: &CommittedFile,
        copy: ProvenCopy,
    ) {
        let Archived { end, digest, .. } = copy.archived;
        let Some(digest) = digest else {
            let error = std::io::Error::other("the batch of its first bytes failed there too");
            Self::say_not_proven(path, row, true, &error);
            return;
        };
        let at = ArchivedEnd {
            inode: Some(inode),
            end_byte: end,
            content: row.archived.content.clone(),
            tail: copy.tail,
        };
        self.note_resumed(path, at, row, Some(digest), copy.ctime);
        tracing::info!(
            path,
            from_path = %row.path,
            inode,
            archived_bytes = end,
            "the first {end} bytes of {path} are archived under {} (every byte hashes to the \
             digests that its committed rows recorded). An earlier start, as it seems, went on \
             above them and stopped before it closed the row of a failed batch that begins \
             below; they are not archived again",
            row.path
        );
    }

    /// Resume the file `inode` at `path`, a proven copy of what was read up to
    /// the end of `row`, at the end of what is archived of that. `None` when
    /// nothing of it is: a new file, read from byte 0.
    fn resume_copy(
        &mut self,
        path: String,
        inode: u64,
        row: &CommittedFile,
        copy: ProvenCopy,
    ) -> Option<Recognised> {
        let end = row.archived.end_byte;
        let Archived {
            end: at,
            digest,
            next,
        } = copy.archived;
        if at < end {
            tracing::warn!(
                path = %path,
                from_path = %row.path,
                inode,
                "{path} is a copy, made while the engine was stopped, of what was read of {} up \
                 to byte {end}, but the ledger does not prove that bytes {at} to {next} of that \
                 are archived, and this copy may be all that still holds them. It is read from \
                 byte {at}, so lines archived from {} above that are archived a second time; \
                 nothing to do",
                row.path,
                row.path
            );
        }
        let (digest, tail, ctime) = (digest?, copy.tail, copy.ctime);
        self.seed_committed_from(
            &path,
            at,
            Some(inode),
            row.observed_size,
            row.archived.content.clone(),
            tail.clone(),
        );
        self.seed_prefix_digest(&path, at, Some(digest.clone()));
        self.seed_ctime(&path, ctime);
        // Not the end of `row`: between the two a range may be missing.
        let resumed = ArchivedEnd {
            inode: Some(inode),
            end_byte: at,
            content: row.archived.content.clone(),
            tail,
        };
        self.note_resumed(&path, resumed, row, Some(digest), ctime);
        tracing::info!(
            path = %path,
            from_path = %row.path,
            inode,
            archived_bytes = at,
            "resuming {path} at byte {at}: it is a copy of the file archived under {} up to that \
             byte (every byte below it hashes to the digests that file's committed rows \
             recorded, and {} no longer holds them), made while the engine was stopped; its \
             first {at} bytes are not archived again",
            row.path,
            row.path
        );
        Some(Recognised {
            path,
            from_path: row.path.clone(),
            end_byte: at,
        })
    }

    /// Seed a committed byte offset (used by the replay engine on startup).
    pub fn seed_committed(&mut self, path: &str, committed_byte: u64) {
        let c = self.cursors.entry(path.to_string()).or_default();
        c.committed_byte = committed_byte;
        c.confirmed_for = None;
        c.read_byte = committed_byte;
        c.leave_file();
        c.prefix = None;
    }

    /// Give `path`'s cursor, just seeded at `at`, the digest of every byte
    /// below `at` that the committed row recorded (#748). The first read from
    /// `at` proves it against the file before carrying it on
    /// ([`PrefixState::Seeded`]). Without one (a row from before the field)
    /// the cursor records no digest until it reads the file from byte 0
    /// again, and a copy of it is read from byte 0, as before.
    pub fn seed_prefix_digest(&mut self, path: &str, at: u64, digest: Option<PrefixDigest>) {
        if let Some(cursor) = self.cursors.get_mut(path) {
            cursor.prefix = digest
                .filter(|_| cursor.read_byte == at && cursor.committed_byte == at)
                .and_then(|digest| SeededDigest::of(&digest))
                .map(|digest| PrefixState::Seeded { at, digest });
        }
    }

    /// Give `path`'s cursor, just seeded, the ctime that its file had when the
    /// committed batch read it. Without it, a file that is renamed before it
    /// is read again is resumed only if its first page was full
    /// ([`is_the_one_read`]).
    pub fn seed_ctime(&mut self, path: &str, ctime: Option<DateTime<Utc>>) {
        let cursor = self.cursors.get_mut(path);
        if let Some(seen) = cursor.and_then(|cursor| cursor.seen.as_mut()) {
            seen.ctime = ctime;
        }
    }

    /// Seed a committed offset AND the identity of the file it was taken from.
    ///
    /// The offset alone is a position in a file the ledger cannot name. After
    /// a rotation it describes the OLD file, and seeding it blindly resumed
    /// the new one at the old one's high-water mark (#558). With the inode the
    /// first read compares it against the file now at the path and restarts
    /// the new file at byte 0 when they differ. `None` (a legacy ledger row,
    /// or a platform without inodes) behaves as `seed_committed` does.
    ///
    /// `observed_size` is the length the committed batch saw its file at. A
    /// cursor behind the end of the file (a bounded read) must still notice a
    /// `copytruncate` that leaves the file longer than the committed offset but
    /// shorter than it was: without the size, a restart compares the shrunken
    /// file with the offset alone and resumes in the middle of new content
    /// (review of #564). `None` (an unknown size) leaves only the offset test.
    ///
    /// `content` is the fingerprint that batch took of the file's first bytes
    /// (#578): a file replaced at the same inode while the engine was down,
    /// already longer than the offset, agrees with the inode and the size and
    /// is caught only by its content. `None` (a row from before the
    /// fingerprint) leaves the inode and size tests.
    ///
    /// `tail` is the fingerprint that batch took of the bytes ending at
    /// `committed_byte` (#620): a file rewritten at the same inode while the
    /// engine was down with the same first page - or a reused inode whose
    /// new file starts like the old one - agrees with everything else, and
    /// is caught only by what now lies below the offset. `None` (a row from
    /// before the field) leaves the other tests, exactly as before.
    pub fn seed_committed_from(
        &mut self,
        path: &str,
        committed_byte: u64,
        inode: Option<u64>,
        observed_size: Option<u64>,
        content: Option<ContentFingerprint>,
        tail: Option<ContentFingerprint>,
    ) {
        self.seed_committed(path, committed_byte);
        if self.delete_after_commit && committed_byte > 0 {
            if let Some(cursor) = self.cursors.get_mut(path) {
                cursor.archived_before = true;
            }
        }
        if inode.is_some() || observed_size.is_some() || content.is_some() || tail.is_some() {
            // The size feeds the truncation test; the unknown mtime keeps
            // `can_skip` false, so a seeded cursor always reads first.
            self.cursors.get_mut(path).expect("seeded above").seen = Some(FileIdentity {
                inode,
                file_size: observed_size.unwrap_or(0),
                mtime: None,
                ctime: None,
                pages: continuity::Pages::new(
                    content.as_ref(),
                    continuity::Tail::at(committed_byte, tail).as_ref(),
                ),
            });
        }
    }

    /// Which of `path`'s committed files - the newest committed range of each
    /// file that has lived there, newest first - the restart seed is taken
    /// from (review of #621). An index into `newest_first`.
    ///
    /// Normally the newest, as it always was: the window read last. But a
    /// range re-read from a file rotated away from the path commits under the
    /// path AFTER the batches of the file now there, so the newest row can
    /// name the rotated file. Seeded from it, the restart took the current
    /// file for a rotation and archived it again from byte 0. So when the
    /// newest row's file is not the one at the path, the seed is the row of the
    /// file that is - but only on POSITIVE identity ([`continuity::proves`],
    /// the same test #567's `committed_through` makes): the same inode, the
    /// first page its marker fingerprinted, the page ending at its end (#620),
    /// and at least that long. Overriding the newest row also needs the row
    /// to CARRY the page below its end: a legacy row with a first page alone
    /// is not evidence enough to depart from the default. Without that, or
    /// without a match, the newest row stands: that costs a re-read of the
    /// current file, never a skip.
    pub fn seed_choice(path: &str, newest_first: &[ArchivedEnd]) -> usize {
        // One file has lived there, as at most paths: nothing to choose from,
        // and no reason to look at the path.
        let [newest, _, ..] = newest_first else {
            return 0;
        };
        let Some(current_inode) = std::fs::metadata(path).ok().and_then(|md| inode_of(&md)) else {
            return 0;
        };
        if newest.inode.is_none() || newest.inode == Some(current_inode) {
            return 0;
        }
        newest_first
            .iter()
            .enumerate()
            .skip(1)
            .find(|(_, row)| row.proves_at(Path::new(path)))
            .map_or(0, |(i, _)| i)
    }

    /// Re-arm the deferred delete of a file the engine had fully archived but
    /// not yet deleted before a restart (#619), from the seed just given to
    /// [`Self::seed_committed_from`] and the mtime and ctime the same
    /// committed batch recorded (`archived_mtime` and `archived_ctime`, the
    /// marker's `mtime` and `ctime`). The wait was in memory; without this
    /// the file would stay forever, since nothing new is ever committed for
    /// it. The quiet period starts again here, and the delete itself checks
    /// the file against this identity as it would a commit's.
    ///
    /// Armed only on evidence that the file is still the one archived:
    /// - the seed names both the inode and the first page - a legacy row
    ///   cannot tell this file from one that replaced it while the engine
    ///   was down;
    /// - the batch saw its file END at the committed offset (review of
    ///   #631): one that read part of a longer file archived only that part,
    ///   and a same-inode rewrite cut back to the offset with the first page
    ///   kept passes every other test. The read's continuity check catches
    ///   that by the length the batch saw, but a delete armed now could run
    ///   before any read;
    /// - the file still has the mtime that batch saw (review of #631): a
    ///   same-inode, same-length rewrite while the engine was down agrees on
    ///   all of the above. A moved mtime leaves the delete unarmed, with or
    ///   without a tail fingerprint: #631 armed it when the seed carried the
    ///   page below the committed end, but a rewrite confined between that
    ///   page and the first is not seen by either (#619, see
    ///   [`DeleteCandidate`]). `None` or an empty mtime (unknown) leaves it
    ///   unarmed too;
    /// - and the ctime that batch saw, where its row records one (#619, v0.10.0):
    ///   that same rewrite with the mtime set back agrees on everything
    ///   else, and the candidate took the file's ctime at the restart, so
    ///   the rewrite became the baseline and was deleted unread. The
    ///   candidate records the batch's ctime.
    ///
    /// A row written before the marker recorded a ctime has none, and arms
    /// as it always did: the candidate takes the file's ctime now. For those
    /// rows a rewrite while the engine was down that also set the mtime back
    /// is the one change this cannot see. They have no digest either, and the
    /// file is kept for that when the wait ends ([`before_delete`]).
    ///
    /// With other times, and a digest, the file is not deleted, but it is
    /// compared all the same: see [`Touched`].
    pub fn arm_delete_from_seed(
        &mut self,
        path: &str,
        archived_mtime: Option<&str>,
        archived_ctime: Option<&str>,
    ) {
        if !self.delete_after_commit {
            return;
        }
        let archived_mtime = archived_mtime.filter(|m| !m.is_empty());
        // A value that does not parse is unknown, as for a row without one.
        let archived_ctime = archived_ctime.and_then(parse_ctime);
        let Some(cursor) = self.cursors.get(path) else {
            return;
        };
        let committed_byte = cursor.committed_byte;
        let Some(seen) = cursor.seen.as_ref() else {
            return;
        };
        if seen.inode.is_none()
            || seen.pages.content().is_none()
            || seen.file_size != committed_byte
        {
            return;
        }
        let Ok(md) = std::fs::metadata(path) else {
            return;
        };
        let digest = PrefixState::seed_at(cursor.prefix.as_ref(), committed_byte);
        // The seed's tail, when it is the one ending at the committed offset.
        let tail = seen.pages.tail().filter(|tail| tail.end == committed_byte);
        let pages = continuity::Pages::new(seen.pages.content().as_ref(), tail.as_ref());
        let inode = seen.inode;
        let now = Self::identity_of(&md);
        let same_mtime = archived_mtime.is_some_and(|archived| now.mtime_text() == archived);
        let same_ctime = archived_ctime.is_none_or(|archived| ctime_of(&md) == Some(archived));
        if now.inode != inode || now.file_size != committed_byte {
            return;
        }
        let touched = (!same_mtime || !same_ctime).then_some(Touched::BeforeTheStart);
        if let (Some(touched), None) = (touched, digest) {
            self.notify(
                "metadata_changed",
                tracing::Level::WARN,
                path,
                inode,
                committed_byte,
                touched.message(path, committed_byte, false),
            );
            return;
        }
        let Some(cursor) = self.cursors.get_mut(path) else {
            return;
        };
        cursor.set_delete_candidate(Some(DeleteCandidate {
            inode,
            pages,
            end_byte: committed_byte,
            mtime: md.modified().ok(),
            ctime: match touched {
                Some(_) => ctime_of(&md),
                None => archived_ctime.or_else(|| ctime_of(&md)),
            },
            nlink: nlink_of(&md),
            bytes: before_delete::Bytes::new(digest),
            since: Instant::now(),
            told: Vec::new(),
            touched,
        }));
    }

    /// The files whose delete waits only for the store's answer about their
    /// archive, at most `limit`, the one that has waited longest first. One with
    /// a range that is still to be archived ([`Self::keep_for_range`]) waits for
    /// that first.
    pub fn archives_to_ask(&self, limit: usize) -> Vec<ArchiveQuestion> {
        if !self.delete_after_commit {
            return Vec::new();
        }
        let mut due: Vec<(Instant, ArchiveQuestion)> = self
            .cursors
            .iter()
            .filter_map(|(path, cursor)| {
                let candidate = cursor.delete_candidate()?;
                if candidate.since.elapsed() < self.delete_quiet {
                    return None;
                }
                let since = cursor.ask_since(candidate.since)?;
                let inode = candidate.inode?;
                let question = ArchiveQuestion {
                    path: path.clone(),
                    inode,
                    end_byte: candidate.end_byte,
                    read_apart: self.times_read_apart(inode),
                };
                let waits = self.waits_for_a_range(path, question.inode);
                (!waits).then_some((since, question))
            })
            .collect();
        due.sort_by(|a, b| (a.0, &a.1.path).cmp(&(b.0, &b.1.path)));
        due.truncate(limit);
        due.into_iter().map(|(_, question)| question).collect()
    }

    /// The store's answer about the archive of the file `asked` names, which it
    /// was asked for from `began` on. If all is there the file is deleted, by
    /// the checks of any other delete, which come after this. If something is
    /// missing it is kept, and asked for again only when more of it was
    /// committed, or at the next start. If the store did not answer it is asked
    /// again, each time after twice the pause. A file that was skipped was not
    /// asked for: it waits half the first pause each time, so that files without
    /// an answer do not hold up the ones behind them.
    pub fn archive_answered(
        &mut self,
        asked: &ArchiveQuestion,
        answer: ArchiveAnswer,
        began: Instant,
    ) {
        let first_pause = self
            .delete_quiet
            .clamp(Duration::from_secs(1), Duration::from_secs(60));
        let path = asked.path.as_str();
        if self.times_read_apart(asked.inode) != asked.read_apart {
            return; // a range of it was read again since it was asked for
        }
        // Another file is at the path by now, or no delete is due any more.
        let Some(cursor) = self.cursors.get_mut(path).filter(|cursor| {
            let candidate = cursor.delete_candidate();
            cursor.archived_before
                && candidate
                    .is_some_and(|c| c.inode == Some(asked.inode) && c.end_byte >= asked.end_byte)
        }) else {
            return;
        };
        let now = Instant::now();
        cursor.set_store_answer(Some(match &answer {
            // What was committed since it was asked for, this process did.
            ArchiveAnswer::There => StoreAnswer::There(began),
            ArchiveAnswer::Missing(_)
            | ArchiveAnswer::OtherBytes(_)
            | ArchiveAnswer::Unproven(_)
            | ArchiveAnswer::NoRow { .. } => StoreAnswer::AskAgain {
                from: now,
                pause: Duration::ZERO,
            },
            ArchiveAnswer::Unknown | ArchiveAnswer::Skipped => {
                let last = match cursor.store_answer() {
                    Some(StoreAnswer::AskAgain { pause, .. }) => pause,
                    _ => Duration::ZERO,
                };
                let (wait, pause) = if answer == ArchiveAnswer::Skipped {
                    (first_pause / 2, last)
                } else {
                    let pause = (last * 2).clamp(first_pause, LONGEST_PAUSE);
                    (pause, pause)
                };
                StoreAnswer::AskAgain {
                    from: now + wait,
                    pause,
                }
            }
        }));
        let outcome = match answer {
            ArchiveAnswer::OtherBytes(_) => "not_archived",
            _ => "unprovable",
        };
        match answer {
            ArchiveAnswer::There | ArchiveAnswer::Skipped => {}
            ArchiveAnswer::Unknown => count_delete_decision("archive_unknown"),
            ArchiveAnswer::OtherBytes(what) | ArchiveAnswer::Unproven(what) => {
                cursor.set_delete_candidate(None);
                let mut was_said = false;
                cursor.set_rare(true, |rare| {
                    was_said = std::mem::replace(&mut rare.said_to_be_kept, true);
                });
                self.notify(
                    outcome,
                    if was_said {
                        tracing::Level::DEBUG
                    } else {
                        tracing::Level::WARN
                    },
                    path,
                    Some(asked.inode),
                    asked.end_byte,
                    format!(
                        "not deleting {path}: {what}. So it can be the only copy of some bytes and \
                         is KEPT. Copy it to a new name that a source pattern matches, which \
                         archives it again, and remove this one after that. The engine says this \
                         once in each run"
                    ),
                );
            }
            // The engine says how many files these are.
            ArchiveAnswer::NoRow { from, to } => {
                cursor.set_delete_candidate(None);
                self.notify(
                    outcome,
                    tracing::Level::DEBUG,
                    path,
                    Some(asked.inode),
                    asked.end_byte,
                    format!(
                        "not deleting {path}: the ledger has no committed batch of its bytes \
                         {from} to {to}, so nothing shows that they are archived, and it is KEPT"
                    ),
                );
            }
            ArchiveAnswer::Missing(what) => {
                cursor.set_delete_candidate(None);
                let since = self.missing_named_since;
                if since.is_none_or(|since| now.duration_since(since) >= MISSING_NAMED_FOR) {
                    self.missing_named_since = Some(now);
                    self.missing_named = 0;
                }
                let level = if self.missing_named < MISSING_NAMED {
                    self.missing_named += 1;
                    tracing::Level::WARN
                } else {
                    self.missing_unnamed += 1;
                    tracing::Level::DEBUG
                };
                self.notify(
                    "archive_missing",
                    level,
                    path,
                    Some(asked.inode),
                    asked.end_byte,
                    format!(
                        "not deleting {path}: the ledger has all its {} bytes as archived, but \
                         {what}, so the file can be the only copy and is KEPT. If the objects \
                         were removed on purpose (by a lifecycle rule, say), remove the file by \
                         hand once you know that it holds nothing new: it was not compared with \
                         what was archived, so it can also hold what was never archived. \
                         Otherwise bring them back, or copy the file to a new name that a source \
                         pattern matches, which archives it again. The store is asked again at \
                         the next start",
                        asked.end_byte
                    ),
                );
            }
        }
    }

    /// How many files were kept because their archive is gone and not named at
    /// WARN, since this was last asked. None while there are files to ask for,
    /// so that they are told in one line, unless this is the `last` time.
    pub fn missing_unnamed(&mut self, last: bool) -> usize {
        if self.missing_unnamed == 0 || !last && !self.archives_to_ask(1).is_empty() {
            return 0;
        }
        std::mem::take(&mut self.missing_unnamed)
    }

    /// Two names of one file due in the same pass: our descriptor on it goes to
    /// one of the deletes. They run side by side, and a lease taken through the
    /// same descriptor twice would tell neither of the other.
    fn lend_once(due: &mut [(usize, DeleteJob)]) {
        let mut lent = std::collections::HashSet::new();
        for (_, job) in due {
            let of = job.held.as_ref().and_then(|file| file.metadata().ok());
            if of
                .as_ref()
                .and_then(dev_ino)
                .is_some_and(|id| !lent.insert(id))
            {
                job.held = None;
            }
        }
    }

    /// The delete `path`'s cursor is due for: a [`DeleteCandidate`] that has
    /// waited out the quiet period (#619). `None` when there is none, or it
    /// is still waiting.
    fn due_delete(&mut self, path: &str) -> Option<DeleteJob> {
        if !self.delete_after_commit {
            return None;
        }
        let cursor = self.cursors.get(path)?;
        let candidate = cursor.delete_candidate()?.clone();
        if candidate.since.elapsed() < self.delete_quiet {
            return None;
        }
        // Also for one that is not deleted in any case: what is said of it is
        // that it is archived.
        if !cursor.archive_is_there() {
            return None;
        }
        if self.is_needed(path, &candidate) {
            return None;
        }
        // Our own descriptor on this file, if we keep one (#621), for the
        // lease to be taken through (see `DeleteJob::held`): under this path,
        // or under another name of the file. A second one of ours, kept only
        // in case the file is renamed, is closed, or no lease could be had.
        let id = std::fs::metadata(path).ok().as_ref().and_then(dev_ino);
        let on_it = |held: &HeldFile| {
            candidate.inode == Some(held.inode)
                && id.is_some()
                && held.file.metadata().ok().as_ref().and_then(dev_ino) == id
        };
        let of = if self.held.get(path).is_some_and(on_it) {
            Some(path.to_owned())
        } else {
            let others = self.held.iter().filter(|(_, held)| on_it(held));
            others.map(|(other, _)| other).min().cloned()
        };
        self.held.retain(|other, held| {
            of.as_deref() == Some(other) || held.outstanding() || !on_it(held)
        });
        let held = of
            .and_then(|of| self.held.get(&of))
            .and_then(|held| held.file.try_clone().ok());
        Some(DeleteJob {
            path: path.to_owned(),
            candidate,
            held,
            without_open_check: self.delete_without_open_check,
            time: before_delete::Time::OneRead,
            #[cfg(test)]
            shows_every_write: self.shows_every_write,
            #[cfg(test)]
            no_open_check: self.no_open_check,
            #[cfg(test)]
            hook: self.before_delete.clone(),
            #[cfg(test)]
            first_aside: self.first_aside.clone(),
            #[cfg(test)]
            while_hashed: self.while_hashed.clone(),
            #[cfg(test)]
            after_lease: self.after_lease.clone(),
            #[cfg(test)]
            after_aside: self.after_aside.clone(),
            #[cfg(test)]
            before_unlink: self.before_unlink.clone(),
        })
    }

    /// Say what a delete decided, to the operator (#619): what happened,
    /// what the engine did and what to do, with the path, the inode and the
    /// byte counts as fields. Every outcome says something; none is a silent
    /// skip. Tests read the same text back from `notices`.
    fn notify(
        &mut self,
        outcome: &'static str,
        level: tracing::Level,
        path: &str,
        inode: Option<u64>,
        archived: u64,
        message: String,
    ) {
        match level {
            tracing::Level::ERROR => {
                tracing::error!(path, inode, archived_bytes = archived, "{message}")
            }
            tracing::Level::WARN => {
                tracing::warn!(path, inode, archived_bytes = archived, "{message}")
            }
            tracing::Level::INFO => {
                tracing::info!(path, inode, archived_bytes = archived, "{message}")
            }
            _ => tracing::debug!(path, inode, archived_bytes = archived, "{message}"),
        }
        count_delete_decision(outcome);
        #[cfg(test)]
        self.notices.push(message);
    }

    /// Apply what a delete did to `path`'s cursor, and say so. Returns
    /// whether the file was deleted.
    fn settle_delete(&mut self, path: &str, attempted: Attempted) -> bool {
        let Some(candidate) = self
            .cursors
            .get(path)
            .and_then(|c| c.delete_candidate().cloned())
        else {
            return false;
        };
        let (inode, archived) = (candidate.inode, candidate.end_byte);
        let quiet = self.delete_quiet.as_secs();
        self.to_compare.remove(path);
        let hashed = attempted.hashed.as_ref().map_or(0, |hashed| hashed.pos());
        let candidate = attempted.touched.unwrap_or(candidate);
        let cursor = self.cursors.get_mut(path);
        if let Some(standing) = cursor.and_then(FileCursor::delete_candidate_mut) {
            *standing = candidate.clone();
            standing.bytes.hashed = attempted.hashed;
        }
        // A file archived under several names (#378): its other names'
        // deletes, by this engine and in the same pass, run beside this one.
        // They hold the file open while they check it, and move its ctime
        // when they rename it aside and back, so this delete can be kept as
        // `open` or `metadata_changed` for them rather than `links_changed`.
        let names_hint = candidate
            .nlink
            .filter(|n| *n > 1)
            .map_or_else(String::new, |n| {
                format!(
                    " It had {n} names (hard links) when it was archived: a delete of another of \
                 them, by this engine in the same pass, also causes this (#378)."
                )
            });
        // For an outcome that repeats while its cause lasts: the first time for
        // each `reason` at `level`, then at debug.
        let once = |fs: &mut Self, reason: &'static str, level: tracing::Level| {
            let cursor = fs.cursors.get_mut(path);
            match cursor.and_then(FileCursor::delete_candidate_mut) {
                Some(candidate) if !candidate.told.contains(&reason) => {
                    candidate.told.push(reason);
                    level
                }
                _ => tracing::Level::DEBUG,
            }
        };
        match attempted.came_to {
            DeleteAttempt::Comparing => {
                tracing::debug!(
                    path,
                    archived_bytes = archived,
                    hashed_bytes = hashed,
                    "not deleting {path} yet: it is being compared with what was archived"
                );
                self.to_compare.insert(path.to_owned());
                false
            }
            DeleteAttempt::Deleted {
                unchecked,
                opened_at_unlink,
            } => {
                // The file this cursor described is gone. A new file at the
                // path may be handed the freed inode number, and an inode
                // check cannot tell it from the one it replaced, so the cursor
                // must not outlive it (#558). Nor may the descriptor kept on
                // it (#621): with the file and its cursor gone, nothing would
                // read this path again, so nothing else would close it, and
                // it would pin the deleted file's space
                // (a_delete_closes_a_descriptor_the_adapter_still_held_for_
                // that_path). A rotated file being re-read under this path is
                // a different file and stays.
                self.cursors.remove(path);
                self.held.remove(path);
                if let Some(inode) = inode {
                    self.settle_deleted(path, inode, archived);
                    if candidate.nlink == Some(1) {
                        self.apart.remove(&inode);
                    }
                }
                if let Some(OpenedAtUnlink {
                    aside,
                    names,
                    identity,
                }) = opened_at_unlink.as_ref().filter(|o| o.names > 0)
                {
                    // The file keeps another name (a hard link, #378), so
                    // what the opener writes is not gone. Whether it is
                    // ARCHIVED depends on whether this engine reads that
                    // name as a source of its own (review of #753): a
                    // cursor of another path on this inode, still naming
                    // it, says so; a link outside the patterns does not.
                    count_delete_decision("deleted");
                    let read_as = source_naming_the_same_file(
                        &self.cursors,
                        path,
                        inode,
                        *identity,
                        |other| std::fs::metadata(other).ok().and_then(|md| dev_ino(&md)),
                    );
                    let (level, message) = match read_as {
                        Some(other) => (
                            tracing::Level::WARN,
                            format!(
                                "deleted the name {path} after a process opened the file between \
                                 the final check and the unlink (it was under its hidden name \
                                 {}); the file is still named {other}, a source this engine reads, \
                                 so what that process writes is archived from there (#378); \
                                 nothing to do",
                                aside.display()
                            ),
                        ),
                        None => (
                            tracing::Level::ERROR,
                            format!(
                                "deleted the name {path} after a process opened the file between \
                                 the final check and the unlink (it was under its hidden name \
                                 {}); the file still has {names} other name(s), none of them a \
                                 source this engine reads, so what that process writes stays in \
                                 the file but is NOT archived. Add a pattern for the file's other \
                                 name, or find the writer that opens it and have it stay off it \
                                 until the quiet period has passed",
                                aside.display()
                            ),
                        ),
                    };
                    self.notify("opened_at_unlink", level, path, inode, archived, message);
                } else if let Some(OpenedAtUnlink { aside, .. }) = opened_at_unlink {
                    // The limit the grace bounds (#619): an open of the path
                    // that resolved it before the rename and reached the
                    // file only after the final check - or an open of the
                    // hidden name. Counted under both outcomes: the file
                    // was deleted, and something may have it open.
                    count_delete_decision("deleted");
                    self.notify(
                        "opened_at_unlink",
                        tracing::Level::ERROR,
                        path,
                        inode,
                        archived,
                        format!(
                            "deleted {path} after a process opened it between the final check \
                             and the unlink (it was under its hidden name {}); it was unlinked \
                             anyway: the open could not be undone. What that process writes to \
                             it is not archived. Find the writer that opens this path by name, \
                             and have it hold the file open or stay off it until the quiet \
                             period has passed",
                            aside.display()
                        ),
                    );
                } else if let Some(why) = unchecked {
                    // Not "open in no process": nothing checked (#619).
                    self.notify(
                        "deleted_unchecked",
                        unchecked_delete_level(),
                        path,
                        inode,
                        archived,
                        format!(
                            "deleted {path} without proof that no process had it open: \
                             sources.file.delete_without_open_check is set and no lease can be \
                             taken here ({why}). All {archived} bytes were archived and unwritten \
                             for the quiet period ({quiet} s), so the engine unlinked it. A \
                             writer that still held it open loses every line it writes from now \
                             on, and nothing archives them: nothing to do if none did; otherwise \
                             unset delete_without_open_check and run the engine on Linux, on a \
                             local filesystem, as the files' owner or with CAP_LEASE effective"
                        ),
                    );
                } else {
                    self.notify(
                        "deleted",
                        tracing::Level::INFO,
                        path,
                        inode,
                        archived,
                        format!(
                            "deleted {path}: all {archived} bytes archived, unwritten for the \
                             quiet period ({quiet} s), and open in no process"
                        ),
                    );
                }
                true
            }
            DeleteAttempt::Kept(why) => {
                // The file is no longer, or cannot be shown to be, what the
                // candidate recorded, so the candidate can never qualify
                // again. A later commit that covers the file records a new
                // one.
                if let Some(c) = self.cursors.get_mut(path) {
                    c.set_delete_candidate(None);
                }
                let (level, mut message) = why.message(path, archived);
                if why == Kept::MetadataMoved {
                    if let Some(touched) = candidate.touched {
                        message = touched.message(path, archived, true);
                    }
                    message.push_str(&names_hint);
                }
                let level = if why == Kept::NoDigest {
                    no_digest_level()
                } else {
                    level
                };
                self.notify(why.outcome(), level, path, inode, archived, message);
                false
            }
            DeleteAttempt::Open { during, ctime } => {
                // A process has the file open, or opened it during the
                // delete: a writer may still be there, however long it has
                // been silent. The candidate stands - the file is still fully
                // archived - and the wait starts again, so a held-open file
                // is not opened and leased on every pass.
                let level = once(self, "open", tracing::Level::INFO);
                if let Some(c) = self
                    .cursors
                    .get_mut(path)
                    .and_then(FileCursor::delete_candidate_mut)
                {
                    c.since = Instant::now();
                    if ctime.is_some() {
                        c.ctime = ctime;
                    }
                }
                let what = if during {
                    "a process opened it while it was being deleted; it was put back under its \
                     name"
                } else {
                    "it is open elsewhere - in another process, or through another descriptor of \
                     this engine - so a writer may still append to it"
                };
                let state = match candidate.touched {
                    None => format!("all {archived} bytes are archived"),
                    Some(_) => "its mtime or ctime changed since it was read".to_owned(),
                };
                self.notify(
                    "open",
                    level,
                    path,
                    inode,
                    archived,
                    format!(
                        "not deleting {path}: {what}; {state} and it is KEPT, and tried again \
                         after the quiet period ({quiet} s). Nothing to do if a writer still \
                         uses it; otherwise find what holds it open.{names_hint}"
                    ),
                );
                false
            }
            DeleteAttempt::Refused(why) => {
                // No check here can tell whether a process holds the file
                // open, and a quiet period alone is a guess (#619). Kept,
                // and said once per covering commit: the candidate is
                // dropped because the next pass would get the same answer.
                if let Some(c) = self.cursors.get_mut(path) {
                    c.set_delete_candidate(None);
                }
                self.notify(
                    "no_open_check",
                    tracing::Level::WARN,
                    path,
                    inode,
                    archived,
                    format!(
                        "not deleting {path}: the engine cannot check that no process holds it \
                         open ({why}), and deleting a file a writer still holds loses every line \
                         it writes after; all {archived} bytes are archived and it is KEPT. To \
                         have it deleted: run the engine on Linux, with the files on a local \
                         filesystem, as the files' owner or with CAP_LEASE effective - or set \
                         sources.file.delete_without_open_check: true to delete on the quiet \
                         period alone, accepting that loss"
                    ),
                );
                false
            }
            DeleteAttempt::Stuck(why) => {
                // The rename aside cannot work as things stand; it will once
                // the operator fixes the cause. Kept, the wait restarted, and
                // said once.
                let level = once(self, "stuck", tracing::Level::WARN);
                if let Some(c) = self
                    .cursors
                    .get_mut(path)
                    .and_then(FileCursor::delete_candidate_mut)
                {
                    c.since = Instant::now();
                }
                self.notify(
                    "rename_refused",
                    level,
                    path,
                    inode,
                    archived,
                    format!(
                        "not deleting {path}: the rename aside failed ({why}); \
                         delete_after_commit renames the file within its own directory before \
                         unlinking it, so it needs the directory writable by the engine and on \
                         the file's own filesystem (not a bind-mounted single file); all \
                         {archived} bytes are archived and it is KEPT, and tried again after the \
                         quiet period ({quiet} s)"
                    ),
                );
                false
            }
            DeleteAttempt::Unreadable { at, error } => {
                let level = once(self, "unreadable", tracing::Level::WARN);
                self.wait_again(path);
                self.notify(
                    "failed",
                    level,
                    path,
                    inode,
                    archived,
                    format!(
                        "not deleting {path} yet: it cannot be read again at byte {at}, to \
                         compare it with what was archived: {error}. It is KEPT, and tried again \
                         after the quiet period ({quiet} s). If this goes on, look at the disk"
                    ),
                );
                false
            }
            DeleteAttempt::Touched => {
                let level = once(self, "touched", tracing::Level::WARN);
                self.wait_again(path);
                // What was hashed is of a file that changed meanwhile. The next
                // attempt would drop it, and wait once more for that.
                let cursor = self.cursors.get_mut(path);
                if let Some(moved) = cursor.and_then(FileCursor::delete_candidate_mut) {
                    moved.bytes.hashed = None;
                }
                self.notify(
                    "metadata_changed",
                    level,
                    path,
                    inode,
                    archived,
                    format!(
                        "not deleting {path}: its mtime or ctime changed while it was compared \
                         with what was archived, so it is written to, or touched. It is KEPT, and \
                         compared again after the quiet period ({quiet} s).{names_hint}"
                    ),
                );
                false
            }
            DeleteAttempt::Failed { what, ctime } => {
                // Nothing says the file changed, so the candidate stands and
                // the next pass tries again; dropping it would keep an
                // archived file forever over one transient failure (review of
                // #631). Said once; repeats are debug.
                let level = once(self, "failed", tracing::Level::WARN);
                if let (Some(c), Some(_)) = (
                    self.cursors
                        .get_mut(path)
                        .and_then(FileCursor::delete_candidate_mut),
                    ctime,
                ) {
                    c.ctime = ctime;
                }
                self.notify(
                    "failed",
                    level,
                    path,
                    inode,
                    archived,
                    format!(
                        "not deleting {path} yet: {what}; all {archived} bytes are archived and \
                         it is kept, and the delete is tried again next pass"
                    ),
                );
                false
            }
        }
    }

    /// The wait for the delete of `path` starts again.
    fn wait_again(&mut self, path: &str) {
        let cursor = self.cursors.get_mut(path);
        if let Some(candidate) = cursor.and_then(FileCursor::delete_candidate_mut) {
            candidate.since = Instant::now();
        }
    }

    /// Delete `path` if its cursor holds a [`DeleteCandidate`] that has waited
    /// out the quiet period and the file is still exactly what it recorded
    /// (#619), on the blocking pool. Its cursor goes with it.
    ///
    /// One [`before_delete::READ`] of it is compared: a commit does not hold up
    /// the ones after it. The passes go on with a longer file
    /// ([`Self::delete_due`]).
    async fn delete_if_quiet(&mut self, path: &str) {
        if let Some(job) = self.due_delete(path) {
            let attempted = job.run_blocking().await;
            self.settle_delete(path, attempted);
        }
    }

    /// Run the deletes of `sources` that are due, and return which of the files
    /// are not at their paths any more.
    ///
    /// Each file is read once more before it goes, and a pass must not wait for
    /// long for that. So no file is read for longer than `hash_for` in a pass,
    /// and none is started any more once all of them together have been read for
    /// that long for each place of the pool. Only a file on an overlay or in
    /// memory is read to its end ([`before_delete::shows_every_write`]). Those
    /// that are not started, and those that are not at their ends, go on in the
    /// next pass, in the order of [`in_turns`]. The first of them is read at
    /// least a bit in every pass.
    async fn delete_due(
        &mut self,
        sources: &[DiscoveredSource],
    ) -> std::collections::HashSet<usize> {
        use futures::StreamExt;
        use std::sync::atomic::{AtomicU64, Ordering};
        let mut gone = std::collections::HashSet::new();
        if !self.delete_after_commit {
            return gone;
        }
        for source in sources {
            self.to_compare.remove(&source.source_name);
        }
        // What is left this pass was not given. One that somebody else removed
        // or renamed is in no list any more.
        self.to_compare.retain(|path| {
            !std::fs::symlink_metadata(path)
                .is_err_and(|error| error.kind() == std::io::ErrorKind::NotFound)
        });
        let due: Vec<(usize, DeleteJob)> = sources
            .iter()
            .enumerate()
            .filter_map(|(i, s)| self.due_delete(&s.source_name).map(|job| (i, job)))
            .collect();
        let mut due = in_turns(due);
        Self::lend_once(&mut due);
        let (each, stops) = (self.hash_for, self.stops);
        let hashing = Arc::new(AtomicU64::new(0));
        let deletes = due.into_iter().enumerate().map(|(turn, (i, mut job))| {
            let hashing = hashing.clone();
            async move {
                let spent = Duration::from_nanos(hashing.load(Ordering::Relaxed));
                if !may_start(turn, spent, each) {
                    return (i, None);
                }
                // An engine that stops reads no file to its end, wherever that is.
                if !stops {
                    job.time = before_delete::Time::Until(Instant::now() + each);
                }
                let attempted = job.run_blocking().await;
                hashing.fetch_add(nanos(attempted.hashing), Ordering::Relaxed);
                (i, Some(attempted))
            }
        });
        let attempts: Vec<(usize, Option<Attempted>)> = futures::stream::iter(deletes)
            .buffer_unordered(FILE_READ_CONCURRENCY)
            .collect()
            .await;
        for (i, attempted) in attempts {
            let path = &sources[i].source_name;
            let Some(attempted) = attempted else {
                self.to_compare.insert(path.clone());
                continue;
            };
            // Removed or renamed by somebody else: there is nothing to read, and
            // no read has to fail for it, unless another file was found at the
            // path before and waits for its turn.
            let left = matches!(attempted.came_to, DeleteAttempt::Kept(Kept::Gone))
                && self.cursors.get(path).is_some_and(|c| c.waiting.is_none());
            if self.settle_delete(path, attempted) || left {
                gone.insert(i);
            }
        }
        if let Some(metrics) = vtop_core::telemetry::metrics() {
            let waiting: u64 = self.still_to_compare().iter().map(|file| file.bytes).sum();
            let waiting = i64::try_from(waiting).unwrap_or(i64::MAX);
            metrics.file_delete_waiting_bytes.set(waiting);
        }
        gone
    }

    /// The files whose delete is due and that are not compared to their ends
    /// with what was archived: the next pass over them goes on with it.
    pub fn still_to_compare(&self) -> Vec<ToCompare> {
        let of = |path: &String| {
            let candidate = self.cursors.get(path)?.delete_candidate()?;
            Some(ToCompare {
                source: DiscoveredSource {
                    source_type: SourceType::File,
                    source_name: path.clone(),
                    format: self.format.clone(),
                },
                since: candidate.since,
                bytes: candidate.end_byte.saturating_sub(candidate.bytes.done()),
            })
        };
        self.to_compare.iter().filter_map(of).collect()
    }

    /// The engine stops: from now on a pass compares one
    /// [`before_delete::READ`] of one file with what was archived, on an overlay
    /// or in memory too. The others are deleted after the next start.
    pub fn compare_no_more(&mut self) {
        self.compare_for(Duration::ZERO);
        self.stops = true;
    }

    /// For how long a pass compares one file with what was archived, instead of
    /// a second. It is one [`before_delete::READ`] at least, and all of the file
    /// where [`before_delete::shows_every_write`] says no.
    pub fn compare_for(&mut self, each: Duration) {
        self.hash_for = each;
    }

    /// Whether this cycle can skip opening `path` entirely (#100).
    ///
    /// A stat is orders of magnitude cheaper than an open-seek-read, and a
    /// log directory is mostly cold: a few files are being appended to and
    /// the rest are rotated history that will never change again. Skipping
    /// those is where the work goes.
    ///
    /// THE CONDITION IS DELIBERATELY NARROW. All four must hold: the file must
    /// be the same INODE this cursor last saw, at the same SIZE, at the same
    /// MTIME, and the cursor must already have read through to that size.
    /// Anything else — an append, a truncation, a rotation that reused the
    /// name, a file this cursor has never observed — falls through to a real
    /// read, where the rotation handling in `read_slice` (#65) decides what
    /// the identity change means.
    ///
    /// WHY THIS CANNOT TRAP, which the Kafka backoff in #99 could. That one
    /// shortened the poll window of a source that had returned nothing, so a
    /// quiet source became LESS able to observe data, which lengthened the
    /// streak that shortened the window — starvation with no way out, measured
    /// at 48x. Nothing here narrows what a later cycle can see: the stat is a
    /// reliable emptiness check rather than a probabilistic one, it happens
    /// every cycle at full strength, and any byte appended to the file changes
    /// both the size and the mtime it is compared against. A file that starts
    /// changing again is read on the very next cycle.
    fn can_skip(cursor: &FileCursor, current: &FileIdentity) -> bool {
        let Some(seen) = cursor.seen.as_ref() else {
            return false;
        };
        seen.inode == current.inode
            && seen.file_size == current.file_size
            // An UNKNOWN mtime never matches (#411): the identity records
            // none when the filesystem cannot report a modified time, and
            // letting none equal none would park this file on a skip
            // no evidence justifies. The claim is exactly that narrow
            // (review): falling through opens the file and applies the
            // adapter's append-only rules — it does not re-read content an
            // in-place same-size rewrite replaced, which stat cannot detect
            // WITH an mtime either (the changed-mtime rewrite reads nothing
            // at EOF too). Unknown evidence forfeits the fast path; the
            // append-only contract is unchanged.
            && seen.mtime.is_some()
            && seen.mtime == current.mtime
            // EQUALITY, not `>=` (review). A cursor beyond the file's end is
            // not a caught-up cursor, it is an inconsistency — the file shrank
            // under a read head that had already passed the new end — and the
            // right response to an inconsistency is to look, not to skip. `>=`
            // would answer "caught up" to the one state where the cursor
            // provably does not point at valid unread continuity; `==` says
            // what the check actually means.
            && cursor.read_byte == current.file_size
    }

    /// Stat a path without opening it, as the skip decision does (inside each
    /// read's job, through `tokio::fs`, since both read paths share `run_job`).
    #[cfg(test)]
    fn stat_identity(path: &str) -> Option<FileIdentity> {
        std::fs::metadata(path)
            .ok()
            .map(|md| Self::identity_of(&md))
    }

    /// What a stat can say: everything but the content, which takes a read.
    fn identity_of(md: &std::fs::Metadata) -> FileIdentity {
        FileIdentity {
            inode: inode_of(md),
            file_size: md.len(),
            mtime: continuity::modified(md),
            ctime: ctime_at(md),
            pages: continuity::Pages::default(),
        }
    }

    /// Identity of whatever the PATH names right now - inode, length and
    /// first bytes, through one descriptor. Only for comparing the current
    /// file against a previously recorded marker (the commit and delete
    /// guards in `commit_progress`, a rewind) — never for building a marker,
    /// which must describe the file actually READ (#65): use the open
    /// descriptor's identity. The first bytes tell a replacement at the same
    /// inode from the file a marker was read from (#578). A file that cannot
    /// be opened reads as gone.
    ///
    /// And the bytes the file now holds where a marker ending at `end` took
    /// its tail fingerprint (#620) - empty when it took none, or when the
    /// file cannot be read (which fails any fingerprint).
    fn probe_with_tail(
        path: &Path,
        end: u64,
        tail: Option<&ContentFingerprint>,
    ) -> (Option<u64>, u64, Vec<u8>, Vec<u8>) {
        match continuity::probe_with_tail(path, tail.map(|tail| (end, tail.len))) {
            Some((md, head, tail)) => (inode_of(&md), md.len(), head, tail),
            None => (None, 0, Vec::new(), Vec::new()),
        }
    }

    /// Marker from a descriptor-derived identity: the inode/size/mtime are of
    /// the file whose BYTES were read, so a rotation between read and marker
    /// construction cannot mix the old file's offsets with the new file's
    /// identity (#65) — which previously let `delete_after_commit` match and
    /// delete the replacement.
    ///
    /// `tail` is what the read saw below a position (#620); the marker
    /// carries it only when that position is its own `end`.
    fn marker_from(
        path: &str,
        id: &FileIdentity,
        start: u64,
        end: u64,
        tail: Option<&continuity::Tail>,
    ) -> ProgressMarker {
        ProgressMarker::File {
            path: path.to_string(),
            inode: id.inode,
            start_byte: start,
            end_byte: end,
            file_size: id.file_size,
            mtime: id.mtime_text(),
            content_fingerprint: id.pages.content(),
            tail_fingerprint: tail
                .filter(|tail| tail.end == end)
                .map(|tail| tail.fingerprint.clone()),
            ctime: id.ctime.map(|at| at.to_rfc3339()),
            prefix_digest: None,
            born: None,
        }
    }

    /// Fold a completed read into the file's cursor and build its result.
    ///
    /// A discontinuity (rotation, truncation) restarts the cursor on the new
    /// content: nothing of THIS file has been committed, so the committed
    /// point returns to zero too — a replay clamps to it, and a stale one
    /// would silently skip the new file's first bytes (#558).
    ///
    /// Unless the new content is a file this process has already archived
    /// part of under another path, renamed here while the engine ran (#748):
    /// then the read is set aside, the cursor resumes at that file's
    /// committed point ([`Self::adopt_renamed`]), and the path is read on from
    /// there in the same pass.
    fn apply_slice(&mut self, path: &str, slice: SliceRead) -> ReadResult {
        let SliceRead {
            records,
            start,
            end,
            verbatim,
            identity,
            born,
            discontinuity,
            descriptor,
            start_tail,
            cut,
            prefix,
            at_end,
        } = slice;
        self.settle_cut(path, cut);
        // Unless the read says otherwise: its records may be set aside below.
        self.at_end.remove(path);
        // #748: another file renamed onto this path, or this path's first
        // read from byte 0 with nothing known of it (a cursor a replay
        // positioned, or one with a seed, is not first).
        let renamed_in = matches!(discontinuity, Some(Discontinuity::Rotated { .. }));
        let first_read = discontinuity.is_none()
            && start == 0
            && self.cursors.get(path).is_none_or(|cursor| {
                cursor.seen.is_none()
                    && cursor.read_byte == 0
                    && cursor.committed_byte == 0
                    && cursor.rewound_for().is_none()
            });
        if renamed_in {
            self.note_departed(path);
        }
        if let Some(why) = discontinuity {
            self.note_unheld(path, why);
            self.replaced.insert(path.to_string());
        }
        let cursor = self.cursors.entry(path.to_string()).or_default();
        let read_byte_before = cursor.read_byte;
        if let Some(why) = discontinuity {
            tracing::warn!(path, previous_read_byte = cursor.read_byte, "{why}");
            cursor.committed_byte = 0;
            cursor.confirmed_for = None;
            cursor.generations.discontinuity();
            cursor.set_delete_candidate(None);
            cursor.leave_file();
        }
        // A path with a window to rebuild (#626) reads it as recorded.
        if (renamed_in || first_read) && !self.cuts.contains_key(path) {
            if let Some(at) = identity.inode.and_then(|inode| {
                let read = descriptor.as_ref().map(|kept| &kept.file);
                self.adopt_renamed(path, inode, read)
            }) {
                if let Some(why) = discontinuity {
                    self.retire_held(path, read_byte_before, why);
                }
                // Nothing of this read is handed out: its records start at
                // byte 0, below what is archived. The path is read again
                // from `at` in this pass, as after a cut.
                self.reached_cut.push(path.to_string());
                return ReadResult {
                    progress_start: Self::marker_from(path, &identity, at, at, None),
                    progress_end: Self::marker_from(path, &identity, at, at, None),
                    records: Vec::new(),
                    first_timestamp: None,
                    last_timestamp: None,
                    verbatim: false,
                };
            }
        }
        let cursor = self.cursors.entry(path.to_string()).or_default();
        // An archived file is opened once after a start and has nothing new:
        // not named, or a tree of old files would be listed here whole.
        if at_end && !records.is_empty() {
            self.at_end.insert(path.to_string());
        }
        // A whole file is read to its end or refused; what is added to it
        // meanwhile is the next read's, as with lines.
        if at_end || verbatim {
            self.read_in_part.remove(path);
        } else {
            self.read_in_part.insert(path.to_string());
        }
        // A whole file has no last line.
        if let Ok(lines) = self.open_lines.get_mut() {
            lines.read(path, at_end && !self.whole_file, end, identity.file_size);
        }
        let ctime = identity.ctime.map(|at| at.to_rfc3339());
        let saw = seen_by(identity.file_size, &identity.mtime_text(), ctime.as_deref());
        cursor.generations.issue(start, end, saw);
        cursor.read_byte = end;
        // The digest of every byte below the read's end, when the cursor
        // knows them all (#748); the read carried it on, or restarted it at
        // byte 0 on a discontinuity.
        let prefix_digest = PrefixState::digest_at(prefix.as_ref(), end);
        if self.delete_after_commit {
            // The seed's is of what is committed: see [`Rare::digests`].
            if let Some(PrefixState::Seeded { at, digest }) = cursor.prefix {
                if at == cursor.committed_byte {
                    cursor.note_committed_digest(at, Some(digest));
                }
            }
        } else if cursor.digests().is_empty() && end > start {
            // What this read is taken of, should it be read again.
            let below = PrefixState::seed_at(cursor.prefix.as_ref(), start);
            cursor.note_committed_digest(start, below);
        }
        if self.delete_after_commit || end > start {
            let digest = prefix_digest.as_ref().and_then(SeededDigest::of);
            cursor.note_digest(start, end, digest);
        }
        cursor.prefix = prefix;
        // What the read ACTUALLY observed, not what a stat saw before it: the
        // file can grow between the two, and recording the earlier identity
        // would let the next cycle skip bytes this one never read.
        cursor.seen = Some(identity.clone());
        if let Some(why) = discontinuity {
            self.retire_held(path, read_byte_before, why);
        }
        // The place the descriptor took among those the pass keeps is given
        // back here: held, it counts among `held` instead.
        let descriptor = descriptor.map(|kept| kept.file);
        self.hold(path, descriptor, &identity, start, end);
        self.refuse_cuts_above(path, &identity);
        ReadResult {
            progress_start: Self::marker_from(path, &identity, start, start, start_tail.as_ref()),
            progress_end: Self::marker_from(
                path,
                &identity,
                start,
                end,
                identity.pages.tail().as_ref(),
            )
            .with_prefix_digest(prefix_digest)
            .with_born(born.map(|at| at.to_rfc3339())),
            records,
            first_timestamp: None,
            last_timestamp: None,
            verbatim,
        }
    }

    /// A read failed. If it had already found the file under the cursor
    /// replaced or truncated, the cursor restarts on the new content exactly
    /// as a successful read would make it (see [`Self::apply_slice`]): the
    /// failure is in reading the new content, not in noticing it.
    fn apply_failed_read(&mut self, path: &str, failed: SliceError) -> VtopError {
        if let Some(restart) = failed.restart {
            let (why, opened) = *restart;
            let renamed_in = matches!(why, Discontinuity::Rotated { .. });
            if renamed_in {
                self.note_departed(path);
            }
            self.note_unheld(path, why);
            self.replaced.insert(path.to_string());
            let inode = opened.inode;
            let cursor = self.cursors.entry(path.to_string()).or_default();
            let read_byte_before = cursor.read_byte;
            tracing::warn!(
                path,
                previous_read_byte = cursor.read_byte,
                "{why}; the read of the new content then failed"
            );
            cursor.committed_byte = 0;
            cursor.confirmed_for = None;
            cursor.read_byte = 0;
            cursor.generations.discontinuity();
            cursor.set_delete_candidate(None);
            cursor.leave_file();
            cursor.seen = Some(opened);
            // Another file, nothing of it read: the next read, from byte 0,
            // starts its digest afresh.
            cursor.prefix = None;
            self.retire_held(path, read_byte_before, why);
            // As a successful read would (#748): the next read starts at the
            // committed point of a file renamed here, not at byte 0.
            if renamed_in && !self.cuts.contains_key(path) {
                if let Some(inode) = inode {
                    self.adopt_renamed(path, inode, None);
                }
            }
        }
        failed.error
    }

    // ---- a file renamed while the engine runs (#748) ----------------------
    //
    // A cursor is per path. `app.log` renamed to `app.log.1` used to leave
    // the file with no cursor under its new name, so it was read again from
    // byte 0 and its archived bytes were archived twice. What the source
    // knows in memory - the cursor that read the file, or the record kept
    // when that cursor moved on to the file that replaced it - now resumes
    // it at its committed point, on the same proof a restart uses
    // (`recognise_rotated`).

    /// `path`'s cursor is about to restart on another file: remember the one
    /// it leaves, with what is committed of it, so the file can be resumed if
    /// it turns up under another name. Not when nothing of it is committed or
    /// provable ([`Departed::of_cursor`]), when another cursor already reads
    /// it (it was taken over before this cursor noticed, or it is an alias),
    /// or under `delete_after_commit`.
    fn note_departed(&mut self, path: &str) {
        if self.delete_after_commit {
            return;
        }
        let Some(departed) = self
            .cursors
            .get(path)
            .filter(|cursor| !cursor.handed_on())
            .and_then(|cursor| Departed::of_cursor(path, cursor))
        else {
            return;
        };
        let read_elsewhere = self
            .holders_of(departed.inode, path)
            .iter()
            .filter_map(|other| self.cursors.get(other))
            .any(|cursor| cursor.seen.as_ref().and_then(|seen| seen.inode) == Some(departed.inode));
        if read_elsewhere {
            return;
        }
        self.departed.retain(|known| known.inode != departed.inode);
        if self.departed.len() >= MAX_DEPARTED {
            if let Some(forgotten) = self.departed.pop_front() {
                tracing::debug!(
                    path = forgotten.from_path,
                    inode = forgotten.inode,
                    max = MAX_DEPARTED,
                    "forgot a file that left its path: if it turns up under another name it is \
                     read from byte 0"
                );
            }
        }
        self.departed.push_back(departed);
    }

    /// The paths other than `path` whose cursors last saw `inode`, from an
    /// index built the first time a pass asks (one walk of the cursors) and
    /// dropped when the pass ends. Without it, a pass over thousands of new
    /// files walked every cursor for each one (review of #748).
    ///
    /// Within a pass the index can be stale, and callers check each cursor
    /// again. A cursor that moved to another file since is filtered out
    /// there. One that came to see `inode` during the pass by reading it is
    /// not listed, but such a cursor has committed nothing of it, so it is
    /// no candidate; a cursor resumed by [`Self::adopt_renamed`] is added.
    fn holders_of(&mut self, inode: u64, path: &str) -> Vec<String> {
        let holders = self.holders.get_or_insert_with(|| {
            let mut index: HashMap<u64, Vec<String>> = HashMap::new();
            for (held, cursor) in &self.cursors {
                if let Some(seen) = cursor.seen.as_ref().and_then(|seen| seen.inode) {
                    index.entry(seen).or_default().push(held.clone());
                }
            }
            index
        });
        holders
            .get(&inode)
            .into_iter()
            .flatten()
            .filter(|held| held.as_str() != path)
            .cloned()
            .collect()
    }

    /// Resume `path` at the committed point of the file `inode` it holds,
    /// under the path that file was read under before (#748), when the read
    /// of `path` found no position of its own for it: a first read, or
    /// another file renamed in. Returns that point when it does.
    ///
    /// Only on proof, as a restart's recognition (`recognise_rotated`):
    ///
    /// - the file is one this source read, by inode: another path's cursor
    ///   that last saw it, or a file remembered when its cursor moved on
    ///   ([`Self::note_departed`]);
    /// - that path no longer names it and is on its filesystem
    ///   ([`Departed::left`]): a hard link or symlink that still does is an
    ///   alias, read as a source of its own (#378);
    /// - the file the read found is PROVEN to be it ([`Departed::proves`]):
    ///   the inode, the first page, a page ending at or above the committed
    ///   point, and at least as long as it was seen to be. The proof is made
    ///   through `read`, the descriptor the read itself kept, where it kept
    ///   one, so it is of the very file read; otherwise through the path;
    /// - and it is not a new file that was given the inode of a deleted one
    ///   that starts like it ([`is_the_one_read`]).
    ///
    /// The filesystem is touched only when a candidate of that inode exists,
    /// that is when a file was renamed: a stat of the old path and of its
    /// directory, and two pages read through the descriptor, as a commit's
    /// own check of the file at its path does.
    ///
    /// Of several, the smallest committed point wins, as at a restart.
    ///
    /// The resume point is the COMMITTED point, never the old cursor's read
    /// position. What was read above it under the old path and is not yet
    /// committed - a window in flight, or buffered by the engine and not yet
    /// a batch - is read again here: archived twice if its batch commits, and
    /// never skipped if it fails or the engine stops before it is recorded.
    ///
    /// Not with `delete_after_commit`, for the reason `recognise_rotated`
    /// gives. A `copytruncate` copy has a new inode, and is read from byte 0.
    fn adopt_renamed(
        &mut self,
        path: &str,
        inode: u64,
        read: Option<&std::fs::File>,
    ) -> Option<u64> {
        self.stop_following_at(path, inode, read);
        if self.delete_after_commit {
            return None;
        }
        let holders = self.holders_of(inode, path);
        let candidates: Vec<Departed> = holders
            .iter()
            .filter_map(|from| self.cursors.get(from).map(|cursor| (from, cursor)))
            .filter(|(_, cursor)| {
                !cursor.handed_on()
                    && cursor.seen.as_ref().and_then(|seen| seen.inode) == Some(inode)
            })
            .filter_map(|(from, cursor)| Departed::of_cursor(from, cursor))
            .chain(
                self.departed
                    .iter()
                    .filter(|known| known.inode == inode)
                    .cloned(),
            )
            .collect();
        if candidates.is_empty() {
            return None;
        }
        // The file the read found, and its filesystem.
        let opened;
        let file = match read {
            Some(file) => file,
            None => {
                opened = continuity::open_regular(Path::new(path)).ok()?;
                &opened
            }
        };
        let md = file.metadata().ok()?;
        let (dev, now) = dev_ino(&md)?;
        if now != inode {
            return None;
        }
        let chosen = candidates
            .into_iter()
            .filter(|known| known.left(dev) && known.proves(file, path))
            // An equal floor must choose the same cursor to hand on,
            // regardless of the order of the cursor map.
            .min_by(|a, b| (a.committed, &a.from_path).cmp(&(b.committed, &b.from_path)))?;
        if let Some(from) = self.cursors.get_mut(&chosen.from_path) {
            if from.seen.as_ref().and_then(|seen| seen.inode) == Some(inode) {
                from.set_handed_on(true);
            }
        }
        self.departed.retain(|known| known.inode != inode);
        if let Some(holders) = self.holders.as_mut() {
            holders.entry(inode).or_default().push(path.to_string());
        }
        let at = chosen.committed;
        let cursor = self.cursors.entry(path.to_string()).or_default();
        cursor.read_byte = at;
        cursor.committed_byte = at;
        cursor.confirmed_for = None;
        cursor.set_delete_candidate(None);
        cursor.leave_file();
        // The old cursor's digest, if it had read no further than `at`; the
        // next read proves it, as it does a restart's. Else this one records
        // none until it reads the file from byte 0 (#748).
        cursor.prefix = chosen
            .digest
            .map(|digest| PrefixState::Seeded { at, digest });
        // The evidence it was proven by is what the next read checks: an
        // unknown mtime, so it is read rather than skipped.
        cursor.seen = Some(FileIdentity {
            inode: Some(inode),
            file_size: chosen.min_len,
            mtime: None,
            ctime: ctime_at(&md),
            pages: continuity::Pages::new(Some(&chosen.content), Some(&chosen.tail)),
        });
        tracing::info!(
            path,
            from_path = %chosen.from_path,
            inode,
            archived_bytes = at,
            "resuming {path} at byte {at}: it is the file this engine was reading as {} (the same \
             inode, first page and page below the read position), renamed while the engine ran; \
             its first {at} bytes are archived and are not read again",
            chosen.from_path
        );
        Some(at)
    }

    // ---- re-reading a range from a file rotated away (#621) ---------------
    //
    // See `crate::rotated` for the why. The cursor's file is held while a
    // range read from it is outstanding; a rotation retires the descriptor to
    // `rotated` instead of closing it; a rewind refused for the file at the
    // path re-reads the range from a rotated file proven to be the one read.

    /// A read restarted the cursor on new content. A descriptor held on the
    /// file that was RENAMED away still reaches its bytes, and is kept: for a
    /// range read from it that fails, with the re-read already started when
    /// the cursor had been rewound into it, since that rewind was accepted on
    /// the promise that the range would be read again; and to read it on to
    /// its end ([`follow`]), unless this pass has found it under another name
    /// a source pattern matches. After a truncation or a replacement at the
    /// same inode the descriptor reaches the new content, not the old, and is
    /// closed.
    fn retire_held(&mut self, path: &str, read_byte_before: u64, why: Discontinuity) {
        let Some(held) = self.held.remove(path) else {
            return;
        };
        if !matches!(why, Discontinuity::Rotated { .. }) {
            return;
        }
        let rewound = read_byte_before < held.read_end;
        let listed = self
            .left_for_listed
            .contains(&(path.to_string(), held.inode));
        if listed && !held.outstanding() && !rewound {
            return;
        }
        let replay = rewound.then(|| Replay {
            read_byte: read_byte_before.max(held.committed),
            drained: false,
        });
        if held.outstanding() || rewound {
            tracing::info!(
                path,
                inode = held.inode,
                read_end = held.read_end,
                committed = held.committed,
                rewound,
                "file rotated away with ranges not yet archived; its descriptor is kept to \
                 re-read them"
            );
        }
        let from = read_byte_before.max(held.committed);
        let rotated = RotatedFile::new(path, held, replay);
        // Moving a descriptor from `held` to `rotated` does not change the
        // count, so there is always room.
        self.rotated.push(if listed {
            rotated
        } else {
            rotated.followed(from)
        });
    }

    /// Keep (or refresh) the descriptor on the file a read just read.
    /// `descriptor` is a duplicate of the read's, taken only when the read
    /// opened another file than the one held.
    fn hold(
        &mut self,
        path: &str,
        descriptor: Option<std::fs::File>,
        identity: &FileIdentity,
        start: u64,
        end: u64,
    ) {
        let Some(inode) = identity.inode else {
            return;
        };
        let content = identity.pages.content();
        let fed = (end > start).then(Instant::now);
        if let Some(held) = self.held.get_mut(path) {
            if held.inode == inode && descriptor.is_none() {
                if fed.is_none() {
                    return;
                }
                held.read_end = held.read_end.max(end);
                held.seen_len(identity.file_size);
                if let Some(tail) = identity.pages.tail() {
                    held.tail = Some(tail);
                }
                held.content = content;
                held.read_at(identity.ctime);
                held.touched = Instant::now();
                held.fed = fed;
                return;
            }
        }
        let Some(file) = descriptor else {
            return;
        };
        // A file with nothing new is held only while there is room.
        let room = self.held.contains_key(path)
            || self.held.len() + self.rotated.len() < self.max_held
            || fed.is_some() && self.make_room();
        if !room {
            tracing::debug!(
                path,
                max = self.max_held,
                "not holding a descriptor: the limit is reached; a failed range of this file \
                 can still be found by its inode if the file is rotated"
            );
            return;
        }
        let committed = self.cursors.get(path).map_or(0, |c| c.committed_byte);
        let mut held = HeldFile::new(file, inode, content, end, committed, identity.file_size);
        held.tail = identity.pages.tail();
        held.read_at(identity.ctime);
        held.fed = fed;
        self.held.insert(path.to_string(), held);
    }

    /// How many descriptors a read pass may keep from its reads until they are
    /// applied: as many as [`Self::hold`] can still take. Where that is less
    /// than one for each read that runs, the pass closes others first
    /// ([`Self::close_one`]). A rotated file with a range not committed gives
    /// way only to one that is kept, in [`Self::hold`], so it does not count.
    ///
    /// A read that finds the file held for its path replaced or truncated
    /// needs no place here: what it read takes the place of what is held, in
    /// [`Self::hold`]. There are at most as many such reads as held files, so
    /// a pass has at most twice the limit open, what is held included. Files
    /// renamed since the last pass are not held for their paths any more
    /// ([`Self::follow_departures`]), so a rotation of them all at once does
    /// not come to that. The new files at their paths, among those the pass
    /// reads (`paths`), go before others ([`Places`]).
    ///
    /// Without it a pass kept one open for every file it read until the last
    /// read was done, and over more files than the process may have open the
    /// rest of the pass failed with "Too many open files" (#736).
    fn room_to_keep<'a>(&self, paths: impl Iterator<Item = &'a str>) -> Places {
        let stay = |rotated: &&RotatedFile| rotated.needed() || rotated.resolved();
        let taken = self.held.len() + self.rotated.iter().filter(stay).count();
        let left: std::collections::HashSet<&str> = self
            .rotated
            .iter()
            .filter(|rotated| rotated.follow.is_some())
            .map(|rotated| rotated.path.as_str())
            .filter(|path| !self.held.contains_key(*path))
            .collect();
        let owed = paths.filter(|path| left.contains(path));
        Places {
            free: Arc::new(Semaphore::new(self.max_held.saturating_sub(taken))),
            owed: std::sync::Mutex::new(owed.map(str::to_owned).collect()),
        }
    }

    /// Whether one more descriptor may be kept. At the limit, another one is
    /// closed to make room ([`Self::close_one`]).
    fn make_room(&mut self) -> bool {
        if self.held.len() + self.rotated.len() < self.max_held {
            return true;
        }
        let pending = std::mem::take(&mut self.pending);
        let made = self.close_one(&pending, false);
        self.pending = pending;
        made
    }

    /// Close the descriptors on rotated files unused for longer than
    /// `hold_for` with no re-read in progress.
    fn expire_rotated(&mut self) {
        let hold_for = self.hold_for;
        self.rotated.retain(|rotated| {
            let keep = rotated.replaying()
                || rotated.follow.is_some()
                || rotated.held.touched.elapsed() < hold_for;
            if !keep {
                tracing::info!(
                    path = rotated.path,
                    inode = rotated.held.inode,
                    resolved = rotated.resolved(),
                    "closed the descriptor on a rotated file after {hold_for:?} unused"
                );
            }
            keep
        });
    }

    /// Note a commit for the file it was read from, wherever it is held, and
    /// close a descriptor on a file that left its path, when nothing read from
    /// it waits on it any more and it is not read on ([`follow`]).
    ///
    /// A descriptor counts the commit only if the marker's content - its first
    /// page, and the page ending at its end (#620) - is what the descriptor
    /// reaches now (review of #621). The inode alone is not enough: a window
    /// of a file's old content can commit after the file was rewritten in
    /// place, and raising the new content's floor with it made a later
    /// re-read skip the new content's first bytes. So did one of a deleted file
    /// whose inode the held one has now: its ctime `seen` is told apart by when
    /// that was made. A commit that does not count costs a re-read at most.
    fn note_committed(
        &mut self,
        path: &str,
        inode: Option<u64>,
        end: u64,
        content: Option<&ContentFingerprint>,
        tail: Option<&ContentFingerprint>,
        seen: Option<DateTime<Utc>>,
    ) {
        let Some(inode) = inode else {
            return;
        };
        let tail = continuity::Tail::at(end, tail.cloned());
        let is_of = |held: &HeldFile| {
            held.inode == inode && held.holds(content, tail.as_ref()) && held.can_be_of(seen)
        };
        if let Some(held) = self.held.get_mut(path).filter(|held| is_of(held)) {
            held.committed_to(end);
        }
        for rotated in &mut self.rotated {
            if rotated.path == path && is_of(&rotated.held) {
                rotated.raise_floor(end);
            }
        }
        let read_on = self.rotated.iter().find(|rotated| {
            rotated.path == path && rotated.held.inode == inode && rotated.follow.is_some()
        });
        if read_on.is_some_and(|rotated| !rotated.held.outstanding()) {
            self.departed_to(path, inode, end, tail.as_ref());
        }
        self.rotated.retain(|rotated| {
            let done = rotated.path == path
                && rotated.held.inode == inode
                && rotated.follow.is_none()
                && rotated.resolved();
            if done {
                tracing::info!(
                    path,
                    inode,
                    "every range read from a rotated file is archived"
                );
            }
            !done
        });
    }

    /// The rotated file whose range is being re-read under `path`, if any.
    fn replaying(&self, path: &str) -> Option<usize> {
        self.rotated
            .iter()
            .position(|rotated| rotated.path == path && rotated.replaying())
    }

    /// A read of the rotated file `inode` of `path` found nothing more to
    /// re-read. Other files that left the path can be waiting for their turn.
    fn rotated_drained(&mut self, path: &str, inode: u64) {
        let Some(i) = self.rotated.iter().position(|rotated| {
            rotated.path == path && rotated.held.inode == inode && rotated.replaying()
        }) else {
            return;
        };
        if let Some(replay) = self.rotated[i].replay.as_mut() {
            replay.drained = true;
        }
        if let Some(follow) = self.rotated[i].follow.as_mut() {
            follow.ended = true;
            follow.failing = None;
        } else if self.rotated[i].resolved() {
            let done = self.rotated.remove(i);
            tracing::info!(
                path,
                inode = done.held.inode,
                "every range read from a rotated file is archived"
            );
        }
    }

    /// Fold a re-read of a rotated file into its record and build its result.
    /// The markers name the source path, as the range's first read did, and
    /// the inode the bytes are actually in.
    fn apply_rotated(&mut self, path: &str, slice: SliceRead) -> ReadResult {
        self.settle_cut(path, slice.cut);
        if let Some(rotated) = self.rotated.iter_mut().find(|rotated| {
            rotated.path == path
                && rotated.replaying()
                && Some(rotated.held.inode) == slice.identity.inode
        }) {
            rotated.replay = Some(Replay {
                read_byte: slice.end,
                drained: slice.records.is_empty(),
            });
            rotated.below = PrefixState::reaching(slice.prefix.as_ref(), slice.end);
            rotated.held.read_end = rotated.held.read_end.max(slice.end);
            rotated.held.seen_len(slice.identity.file_size);
            if let Some(tail) = slice.identity.pages.tail() {
                rotated.held.tail = Some(tail);
            }
            if rotated.held.content.is_none() {
                rotated.held.content = slice.identity.pages.content();
            }
            rotated.held.touched = std::time::Instant::now();
            if let Some(follow) = rotated.follow.as_mut() {
                follow.failing = None;
                // Its writer may never open the path again: once it was read
                // to its end, the file at the path has every other read.
                follow.ended |= slice.end >= slice.identity.file_size;
                follow.yields = follow.ended;
            }
        }
        Self::result_of(path, slice)
    }

    /// A re-read of a rotated file failed: the descriptor no longer proves the
    /// file, or the read itself failed. The range will not be re-read in this
    /// process, so this is loud - and handed to the engine to count, as a
    /// refused rewind is ([`Self::take_refused_rereads`]); a restart looks for
    /// the file again. Bytes of it never read before are no such range
    /// ([`Self::follow_failed`]).
    fn rotated_read_failed(&mut self, path: &str, error: VtopError) -> VtopError {
        if let Some(i) = self.replaying(path) {
            if self.follow_failed(i, &error) {
                return error;
            }
        }
        self.refused_rereads.push(path.to_string());
        if let Some(i) = self.replaying(path) {
            // "Could not find out" is not "gone": the engine asks for the
            // range again, and the descriptor stays, as the way back to it.
            // One that has not answered for `hold_for` is closed.
            if matches!(error, VtopError::Io(_)) {
                let rotated = &mut self.rotated[i];
                rotated.replay = None;
                rotated.held.touched = std::time::Instant::now();
                let (inode, kept) = (rotated.held.inode, rotated.follow.is_none());
                if !kept {
                    self.rotated.remove(i);
                }
                tracing::warn!(
                    path,
                    inode,
                    error = %error,
                    descriptor_kept = kept,
                    "could not re-read a failed range from the file it was rotated to"
                );
                return error;
            }
            let failed = self.rotated.remove(i);
            tracing::error!(
                path,
                inode = failed.held.inode,
                error = %error,
                "could not re-read a failed range from the file it was rotated to; it will not \
                 be re-read until a restart finds that file again"
            );
        }
        error
    }

    /// The cursor was rewound into the file it holds, and that file has left
    /// the path: its rewound range is re-read from the descriptor, before the
    /// new file at the path is read (whose markers would otherwise be newer).
    fn promote_rewound(&mut self, path: &str) {
        let Some(held) = self.held.remove(path) else {
            return;
        };
        let read_byte = self
            .cursors
            .get(path)
            .map_or(0, |c| c.read_byte)
            .max(held.committed);
        let replay = Replay {
            read_byte,
            drained: false,
        };
        self.read_apart(held.inode);
        self.rotated
            .push(RotatedFile::new(path, held, Some(replay)).followed(read_byte));
    }

    /// Whole lines of an open file from `from`, at most up to `to`, for
    /// [`crate::lost_range`]. `None` when no line ends there. `below` is the digest
    /// of the bytes below `from`, as they were read: the range has one if the file
    /// still ends in them there.
    pub(crate) async fn read_lines_of(
        file: tokio::fs::File,
        path: &str,
        from: u64,
        to: u64,
        max_records: usize,
        max_bytes: usize,
        below: Option<&PrefixDigest>,
    ) -> Result<Option<ReadResult>, VtopError> {
        let md = file.metadata().await?;
        let read = RotatedRead {
            inode: inode_of(&md).unwrap_or_default(),
            // The caller has proven the file.
            content: None,
            min_len: 0,
            tail: None,
            cut: Some(to),
            start: from,
            prefix: below.and_then(|digest| PrefixState::seeded(from, digest)),
            file,
        };
        let slice = Self::read_rotated(read, path, max_records, max_bytes, false).await?;
        let not_as_cut = matches!(slice.cut, CutOutcome::Refused(..));
        if slice.records.is_empty() || not_as_cut || (slice.at_end && slice.end < to) {
            return Ok(None);
        }
        Ok(Some(Self::result_of(path, slice)))
    }

    /// The bytes `from..to` of an open file as they are, at most `max_bytes`
    /// of them, for [`crate::lost_range`]. `None` when it does not hold them.
    /// `below` as for [`Self::read_lines_of`].
    pub(crate) async fn read_bytes_of(
        mut file: tokio::fs::File,
        path: &str,
        from: u64,
        to: u64,
        max_bytes: usize,
        below: Option<&PrefixDigest>,
    ) -> Result<Option<ReadResult>, VtopError> {
        let len = to.saturating_sub(from).min(max_bytes as u64);
        let head = continuity::read_head(&mut file).await?;
        let below_len = from.min(ContentFingerprint::MAX_LEN as u64);
        let prefix = below.and_then(|digest| PrefixState::seeded(from, digest));
        let prefix = PrefixState::carried_on(prefix, &mut file, from).await;
        let below = continuity::read_ending_at(&mut file, from, below_len).await?;
        file.seek(std::io::SeekFrom::Start(from)).await?;
        let mut data = Vec::new();
        (&mut file).take(len).read_to_end(&mut data).await?;
        if data.is_empty() || (data.len() as u64) < len {
            return Ok(None);
        }
        let md = file.metadata().await?;
        let (mut identity, born) = (Self::identity_of(&md), continuity::born_beside(&file, &md));
        let end = from + len;
        let records = vec![data];
        let tail = continuity::Tail::at(end, tail_of_read(&below, &records, false));
        identity.pages =
            continuity::Pages::new(ContentFingerprint::of(&head).as_ref(), tail.as_ref());
        let mut slice = SliceRead {
            records,
            start: from,
            end,
            at_end: end >= identity.file_size,
            verbatim: true,
            identity,
            born,
            discontinuity: None,
            descriptor: None,
            start_tail: continuity::Tail::at(from, ContentFingerprint::of_tail(&below)),
            cut: CutOutcome::Reached(to),
            prefix: None,
        };
        slice.prefix = PrefixState::over(prefix, &slice);
        Ok(Some(Self::result_of(path, slice)))
    }

    /// What `path`'s cursor knows of the bytes of the file `inode` below `at`, for
    /// a read of it through a descriptor. Asked only with `delete_after_commit`: the
    /// digest is for the check before a delete.
    fn below_of(&self, path: &str, inode: u64, at: u64) -> Option<PrefixState> {
        if !self.delete_after_commit {
            return None;
        }
        if at == 0 {
            return Some(PrefixState::Hashed(PrefixChain::new()));
        }
        let cursor = self.cursors.get(path)?;
        if cursor.seen.as_ref()?.inode != Some(inode) {
            return None;
        }
        let known = cursor.digests().iter().find(|(end, _)| *end == at);
        known.map(|(at, digest)| PrefixState::Seeded {
            at: *at,
            digest: *digest,
        })
    }

    /// A range of the file `inode` is read again, and not by its cursor. The
    /// digest that the cursor carries on is of the first read of it, so it says
    /// nothing of what is archived. Before the file is deleted, its committed rows
    /// are held against its bytes ([`Self::archives_to_ask`]), wherever it is by
    /// then.
    pub fn read_apart(&mut self, inode: u64) {
        if !self.delete_after_commit {
            return;
        }
        *self.apart.entry(inode).or_default() += 1;
        for cursor in self.cursors.values_mut() {
            if cursor.seen.as_ref().and_then(|seen| seen.inode) == Some(inode) {
                cursor.archived_before = true;
                cursor.set_store_answer(None);
            }
        }
    }

    fn times_read_apart(&self, inode: u64) -> u32 {
        self.apart.get(&inode).copied().unwrap_or_default()
    }

    /// What the engine sees of a read no cursor made.
    fn result_of(path: &str, slice: SliceRead) -> ReadResult {
        ReadResult {
            progress_start: Self::marker_from(
                path,
                &slice.identity,
                slice.start,
                slice.start,
                slice.start_tail.as_ref(),
            ),
            progress_end: Self::marker_from(
                path,
                &slice.identity,
                slice.start,
                slice.end,
                slice.identity.pages.tail().as_ref(),
            )
            .with_prefix_digest(PrefixState::digest_at(slice.prefix.as_ref(), slice.end))
            .with_born(slice.born.map(|at| at.to_rfc3339())),
            records: slice.records,
            first_timestamp: None,
            last_timestamp: None,
            verbatim: slice.verbatim,
        }
    }

    /// Re-read a range through a descriptor on a rotated file. The descriptor
    /// is proven again first, as [`rotated::proves`] proves a file: its first
    /// bytes must still be the ones it was held for, and it must be no
    /// shorter than it was seen to be. A truncation above the first page
    /// keeps the fingerprint, and reading on would archive a shortened prefix
    /// as the range - or nothing at all, and call the re-read done (review of
    /// #621). Nor may the page below where it was last read have changed
    /// (#620): a rewrite that kept the first page is not the file.
    async fn read_rotated(
        read: RotatedRead,
        path: &str,
        max_records: usize,
        max_bytes: usize,
        whole_file: bool,
    ) -> Result<SliceRead, VtopError> {
        let mut file = read.file;
        let identity = Self::identity_of(&file.metadata().await?);
        if identity.file_size < read.min_len || read.start > identity.file_size {
            return Err(VtopError::Source(format!(
                "cannot re-read {path} from the file it was rotated to: that file is now {} \
                 bytes, shorter than the {} it was when its ranges were read (truncated since)",
                identity.file_size,
                read.min_len.max(read.start)
            )));
        }
        let head = continuity::read_head(&mut file).await?;
        let other = |content: &ContentFingerprint| !content.matches_head(&head);
        if identity.inode != Some(read.inode) || read.content.as_ref().is_some_and(other) {
            return Err(VtopError::Source(format!(
                "cannot re-read {path} from the file it was rotated to: that file's first bytes \
                 are no longer the ones the range was read after"
            )));
        }
        if let Some(tail) = read.tail.as_ref() {
            let at_tail =
                continuity::read_ending_at(&mut file, tail.end, tail.fingerprint.len).await?;
            if !tail.fingerprint.matches_bytes(&at_tail) {
                return Err(VtopError::Source(format!(
                    "cannot re-read {path} from the file it was rotated to: the bytes before \
                     byte {} are no longer the ones it was read with (rewritten in place)",
                    tail.end
                )));
            }
        }
        let content = ContentFingerprint::of(&head);
        // The page below the re-read's start, for its markers' tails (#620),
        // exactly as a read of the path takes it.
        let below_len = read.start.min(ContentFingerprint::MAX_LEN as u64);
        let below = continuity::read_ending_at(&mut file, read.start, below_len).await?;
        let prefix = PrefixState::carried_on(read.prefix, &mut file, read.start).await;
        let mut slice = Self::read_opened(
            file,
            path,
            read.start,
            max_records,
            max_bytes,
            whole_file,
            identity.file_size,
            None,
            read.cut,
        )
        .await?;
        slice.start_tail = continuity::Tail::at(read.start, ContentFingerprint::of_tail(&below));
        let tail = continuity::Tail::at(
            slice.end,
            tail_of_read(&below, &slice.records, !slice.verbatim),
        );
        slice.identity.pages = continuity::Pages::new(content.as_ref(), tail.as_ref());
        slice.prefix = PrefixState::over(prefix, &slice);
        Ok(slice)
    }

    /// Hand a range back through a rotated file (#621), when the file at the
    /// path refused it. `true` when the range will be re-read: from a rotated
    /// file already kept, from the descriptor the cursor still holds, or from
    /// a file found where rotation left it - each PROVEN to be the file the
    /// range was read from, by its first page and, when the marker recorded
    /// one, the page ending where the range ends (#620). A marker without an
    /// inode or a first-page fingerprint proves nothing, and is refused as
    /// before.
    ///
    /// An error when a descriptor that may be on the file does not answer, which
    /// is kept, and when none is free for the file: the caller asks again.
    fn replay_rotated(&mut self, marker: &ProgressMarker) -> std::io::Result<bool> {
        let ProgressMarker::File {
            path,
            inode: Some(inode),
            start_byte,
            end_byte,
            file_size: size_when_read,
            content_fingerprint: Some(content),
            tail_fingerprint,
            ..
        } = marker
        else {
            return Ok(false);
        };
        let (path, inode, start) = (path.as_str(), *inode, *start_byte);
        let tail = continuity::Tail::at(*end_byte, tail_fingerprint.clone());
        let read = read_of(marker, path, start);
        let new_files = Arc::clone(&self.new_files);
        // A descriptor on a new file with that inode is for that one's ranges.
        let is_of = |held: &HeldFile| -> std::io::Result<bool> {
            Ok(held.inode == inode
                && (held.was_held_at(read.seen)
                    || new_files.born_after(&held.file, &read)?.is_none()))
        };
        let mut found = None;
        for (i, rotated) in self.rotated.iter().enumerate() {
            if rotated.path == path && is_of(&rotated.held)? {
                found = Some(i);
                break;
            }
        }
        if let Some(i) = found {
            let held = &mut self.rotated[i].held;
            let min_len = (*size_when_read).max(held.min_len);
            if held.judge(content, min_len, start, tail.as_ref())? {
                held.seen_len(*size_when_read);
                self.rotated[i].rewind(start);
                self.read_from_there(i);
                return Ok(true);
            }
            self.rotated.remove(i);
        }
        let held = match self.held.get(path) {
            Some(held) if is_of(held)? => Some(held),
            _ => None,
        };
        if let Some(held) = held {
            let min_len = (*size_when_read).max(held.min_len);
            let same = held.judge(content, min_len, start, tail.as_ref())?;
            let mut held = self.held.remove(path).expect("checked above");
            if same {
                held.seen_len(*size_when_read);
                let from = held.read_end;
                let mut rotated = RotatedFile::new(path, held, None).followed(from);
                rotated.rewind(start);
                self.rotated.push(rotated);
                self.read_from_there(self.rotated.len() - 1);
                return Ok(true);
            }
        }
        let Some((found, file)) = rotated::find(
            path,
            &self.paths,
            inode,
            content,
            (*size_when_read).max(start),
            tail.as_ref(),
            |file| {
                let born = new_files.born_after(file, &read);
                !born.is_ok_and(|born| born.is_none())
            },
        ) else {
            return Ok(false);
        };
        if !self.make_room() {
            // The engine asks again, and names a range that stays unread.
            return Err(std::io::Error::other(format!(
                "it was rotated to {}, and all {} descriptors the adapter may keep are on files \
                 that are read again",
                found.display(),
                self.max_held
            )));
        }
        tracing::warn!(
            path,
            found = %found.display(),
            inode,
            start,
            "the file a failed range was read from has left its path; re-reading the range from \
             where it was rotated to"
        );
        let mut held = HeldFile::new(file, inode, content.clone(), 0, 0, *size_when_read);
        held.tail = tail;
        held.read_at(read.seen);
        let mut rotated = RotatedFile::new(path, held, None);
        // It is read on to its end and looked at after that, as a file that
        // left its path under this process is ([`follow`]): its writer may not
        // have opened the path again. Under a name that is a source, the range
        // is read again here, and what comes after it is read there.
        if !follow::covered(&self.paths, &found.to_string_lossy()) {
            rotated = rotated.followed(start);
        }
        rotated.rewind(start);
        self.rotated.push(rotated);
        self.read_from_there(self.rotated.len() - 1);
        Ok(true)
    }

    /// The rotated file `i` was rewound: note what is known of the bytes below.
    fn read_from_there(&mut self, i: usize) {
        let rotated = &self.rotated[i];
        let Some(at) = rotated.replay.map(|replay| replay.read_byte) else {
            return;
        };
        let inode = rotated.held.inode;
        let below = self.below_of(&rotated.path, inode, at);
        self.rotated[i].below = PrefixState::reaching(below.as_ref(), at);
        self.read_apart(inode);
    }

    /// The source paths with a rotated file's range being re-read (#621), for
    /// recovery to look up what of those files is already archived.
    pub fn rotated_replay_paths(&self) -> Vec<String> {
        let mut paths: Vec<String> = self
            .rotated
            .iter()
            .filter(|rotated| rotated.replaying())
            .map(|rotated| rotated.path.clone())
            .collect();
        paths.sort();
        paths.dedup();
        paths
    }

    /// What the ledger says is archived of the files that have lived at
    /// `path` (#621): a rotated file's re-read starts above the newest range
    /// committed from it. Recovery rewinds every FAILED row again at each
    /// start - they stay in the ledger - so without this a range re-read from
    /// a rotated file was archived again at every restart while that file
    /// existed. Only a row naming the file's inode whose fingerprint its first
    /// bytes match counts; anything else costs a re-read, never a skip. Each row
    /// comes with the ctime it recorded.
    pub fn raise_rotated_replay_floor(
        &mut self,
        path: &str,
        archived: &[(ArchivedEnd, Option<DateTime<Utc>>)],
    ) {
        for rotated in self
            .rotated
            .iter_mut()
            .filter(|rotated| rotated.path == path && rotated.replaying())
        {
            let len = rotated.held.file.metadata().map_or(0, |md| md.len());
            // A row without a fingerprint (written before #578) is not used.
            // It cannot be what a re-read wrote - every re-read row carries a
            // fingerprint, and only a fingerprinted marker is re-read from a
            // rotated file at all - so it predates the failed range and ends
            // at or below its start, where it raises nothing. Trusting inode
            // and length alone would let a file that reused the inode raise
            // the floor and skip bytes; ignoring it costs a re-read at most.
            // A row whose page below its end (#620) is no longer in the file
            // was read from other content at that inode, and does not count. Nor
            // does one of a file that was deleted before this one was made.
            let floor = archived
                .iter()
                .filter(|(row, _)| row.inode == Some(rotated.held.inode) && row.end_byte <= len)
                .filter(|(row, seen)| {
                    let tail = continuity::Tail::at(row.end_byte, row.tail.clone());
                    rotated.held.holds(row.content.as_ref(), tail.as_ref())
                        && rotated.held.can_be_of(*seen)
                })
                .map(|(row, _)| row.end_byte)
                .max();
            if let Some(floor) = floor {
                rotated.raise_floor(floor);
                tracing::info!(
                    path,
                    inode = rotated.held.inode,
                    floor,
                    "a rotated file's re-read starts above what is already archived of it"
                );
            }
        }
    }

    /// The source paths whose handed-back range could not be re-read from the
    /// file it was rotated to since the last call (#621): the file was
    /// truncated, or no longer starts with the bytes it was held for. The
    /// engine counts each as a refused rewind; the error alone reached only
    /// the read-error counter, which does not say a range is missing.
    pub fn take_refused_rereads(&mut self) -> Vec<String> {
        std::mem::take(&mut self.refused_rereads)
    }

    /// The paths where a read found another file, or other content, since the
    /// last call: a range that was handed back before that can be gone.
    pub fn take_replaced(&mut self) -> std::collections::HashSet<String> {
        std::mem::take(&mut self.replaced)
    }

    /// The source paths under which the re-read of a range began to fail since
    /// the last call, in a file that was renamed or removed. It is not refused:
    /// every pass tries again, for as long as the descriptor is kept.
    pub fn take_failing_rereads(&mut self) -> Vec<String> {
        std::mem::take(&mut self.failing_rereads)
    }

    /// Whether the last re-read of the file of `marker` failed, and is tried
    /// again ([`Self::take_failing_rereads`]).
    pub fn reread_fails(&self, marker: &ProgressMarker) -> bool {
        let ProgressMarker::File { path, inode, .. } = marker else {
            return false;
        };
        self.rotated.iter().any(|rotated| {
            rotated.path == *path
                && Some(rotated.held.inode) == *inode
                && rotated.rereading()
                && rotated
                    .follow
                    .as_ref()
                    .is_some_and(|follow| follow.failing.is_some())
        })
    }

    /// Whether a start resumed the file of a range that begins at `start` above
    /// that byte, for what is archived under another path: the first bytes of
    /// the range are, or all of them.
    pub fn resumed_above(&self, start: &ProgressMarker) -> bool {
        let ProgressMarker::File {
            path,
            inode,
            start_byte,
            ..
        } = start
        else {
            return false;
        };
        let Some(ProgressMarker::File {
            inode: of,
            end_byte: at,
            ..
        }) = self.resumed.get(path)
        else {
            return false;
        };
        inode == of && start_byte < at
    }

    /// The file at `path` resumes at `at`: every byte below is archived, under
    /// the path of `row`, and `prefix` is their digest. `seen` is a ctime the
    /// file had: a new one that is given its inode was made later, and its bytes
    /// are archived nowhere ([`crate::new_file`]).
    fn note_resumed(
        &mut self,
        path: &str,
        at: ArchivedEnd,
        row: &CommittedFile,
        prefix: Option<PrefixDigest>,
        seen: Option<DateTime<Utc>>,
    ) {
        let end = at.end_byte;
        let marker = ProgressMarker::File {
            path: path.to_string(),
            inode: at.inode,
            start_byte: end,
            end_byte: end,
            file_size: end.max(row.observed_size.unwrap_or(0)),
            mtime: String::new(),
            content_fingerprint: at.content,
            tail_fingerprint: at.tail,
            ctime: seen.map(|seen| seen.to_rfc3339()),
            prefix_digest: prefix,
            born: None,
        };
        self.resumed.insert(path.to_string(), marker);
    }

    /// Let the next read pass ([`SourceAdapter::read_all_batch_candidates`])
    /// take in at most `limit.files` files with new data and `limit.bytes` of
    /// reads (#736); `None` for no bound. Used up by that pass.
    ///
    /// WHY. A pass used to read every file that had anything new, and the
    /// engine sealed each into a batch of its own and queued it, all in that
    /// one pass: its in-flight bound is checked only before a pass. Against a
    /// backlog of many small files that held every file's records, markers
    /// and batch task in memory at once, about 17 KB a file, and a million
    /// 4 KiB files were killed for memory on a 16 GiB host before the first
    /// batch committed.
    ///
    /// A file over the bound is not opened. It reports no read, as a file
    /// skipped unchanged does, and nothing about it changes: it is read by a
    /// later pass ([`Self::deferred_last_pass`] tells the two apart). A read
    /// holds a slot, sized at the bytes it may return (`max_bytes` at most),
    /// while it runs, and keeps it only if it returned records: a file that
    /// gives nothing (a last line with no
    /// newline, a `whole_file` file over `max_bytes`, a read that fails)
    /// gives its slot back (review of #1046), so such files cannot use the
    /// bound up and keep new files out. Slots are handed out in the order the
    /// reads are started, not the order their stats finish (see
    /// [`PassBudget`]). Only a read that can return records takes a slot.
    /// A stat that finds a file unchanged reads nothing, and a read of the
    /// file the cursor last saw (same inode) whose length is the cursor's
    /// position only checks it is still that file (a restart's seeded cursors,
    /// review of #1046) and returns nothing, so neither is bounded: an idle or
    /// fully archived tree is still looked over whole every pass. A file
    /// replaced by another of the same length is read from byte 0, and is
    /// bounded, and so is a read through a descriptor on a file rotated away
    /// (#621): after a rotation there can be one for every descriptor held.
    /// A read of a file in `continuing`, whose buffer the engine
    /// has already counted, takes no file of the bound (review of #1046), so
    /// a buffer filling up is not stalled behind the files waiting for a
    /// first read; it still takes its bytes from the byte room (Codex review
    /// of #1046), so a wide live tree cannot read `max_bytes` into every
    /// buffer in one pass.
    pub fn limit_next_pass(
        &mut self,
        limit: Option<PassLimit>,
        continuing: std::collections::HashSet<String>,
    ) {
        self.pass_limit = limit;
        self.pass_continuing = continuing;
    }

    /// Whether the last read pass left files with new data unread for its
    /// bound (#736): a backlog, which the engine seals as it reads rather
    /// than holding each slice of it for its age.
    pub fn left_files_unread(&self) -> bool {
        self.pass_resume.is_some()
    }

    /// How many files with new data the last read pass left for a later one.
    pub fn files_left_last_pass(&self) -> usize {
        self.pass_deferred.len()
    }

    /// Which those are, by their place in the list of sources the pass was
    /// given, in order.
    pub fn deferred_last_pass(&self) -> &[usize] {
        &self.pass_deferred
    }

    /// The files whose reads the last bounded pass took in (review of #1046,
    /// S2): on a backlog the engine seals these, and leaves the buffers it
    /// was already filling to their thresholds.
    pub fn take_admitted(&mut self) -> std::collections::HashSet<String> {
        std::mem::take(&mut self.pass_admitted)
    }

    /// The files read since the last call, but not on as far as one read may
    /// go: the read on past a cut, or into a file found renamed, failed or had
    /// no room left in the pass (#736). A read of the file with a whole budget
    /// tells whether it can be read.
    pub fn take_unfinished(&mut self) -> std::collections::HashSet<String> {
        std::mem::take(&mut self.unfinished)
    }

    /// The files whose last read stopped before a line without a newline, each
    /// with the bytes that are not archived for it. One that is gone since is
    /// not among them after the next listing.
    pub fn open_lines(&self) -> Vec<String> {
        let lines = self.open_lines.lock();
        lines.map_or_else(|_| Vec::new(), |lines| lines.all())
    }

    /// How many files held more than the last read of them took in.
    pub fn read_in_part(&self) -> usize {
        // One that is gone since is not taken out of the set by a read.
        let there = |path: &&String| Path::new(path.as_str()).exists();
        self.read_in_part.iter().filter(there).count()
    }

    /// The files whose last read since the previous call returned records and
    /// went to the end of the file as it was then, or to a last line still
    /// without its newline (#736). A read that returned none says so itself.
    pub fn take_at_end(&mut self) -> std::collections::HashSet<String> {
        std::mem::take(&mut self.at_end)
    }

    /// What became, since the last call, of files that a pass had left for a
    /// later one and that were no longer at their path in their turn.
    pub fn take_lost_while_left(&mut self) -> LostWhileLeft {
        std::mem::take(&mut self.lost_while_left)
    }

    /// A pass over `sources` files begins: what it is to find out about the
    /// files that wait for their turn ([`Self::settle_waiting`]).
    fn start_waiting(&mut self, sources: usize) -> PassWaits {
        self.pass_no = self.pass_no.wrapping_add(1);
        // Only a file that waits can be found lost, and only a lost one is
        // looked for.
        let room = if self.waiting > 0 { sources } else { 0 };
        PassWaits {
            still: 0,
            lost: Vec::new(),
            found: Vec::with_capacity(room),
        }
    }

    /// One read of the pass has ended: compare what is at `path` with the file
    /// that waited there, and note the one that waits there now. `found` is
    /// what the stat before the read found.
    ///
    /// This and [`Self::start_waiting`] write to the source while the pass is
    /// still reading. Whoever puts a timeout around a pass and goes on with its
    /// source has to settle what is noted here: files found lost so far would
    /// not be reported, and [`Self::waiting`] would count those of the pass
    /// before. Today a pass that is dropped takes its source with it.
    fn note_waiting(
        &mut self,
        path: &str,
        outcome: &PassOutcome,
        found: Option<Waiting>,
        waits: &mut PassWaits,
    ) {
        // The file the path held in this pass: the one read, through its own
        // descriptor, or else the one the stat before it found.
        let now = match outcome {
            PassOutcome::Read(Ok(slice)) => found.map(|found| Waiting {
                inode: slice.identity.inode.unwrap_or_default(),
                size: slice.identity.file_size,
                ..found
            }),
            _ => found,
        };
        // `self.waiting` is what the last pass left, until this one is over.
        if self.waiting > 0 {
            waits.found.extend(now);
        }
        let deferred = matches!(outcome, PassOutcome::Deferred);
        if self.waiting == 0 && !deferred {
            return;
        }
        let Some(cursor) = self.cursors.get_mut(path) else {
            return;
        };
        let was = cursor.waiting.take().map(|was| *was);
        if let (Some(was), Some(now)) = (was, now) {
            let named = matches!(outcome, PassOutcome::Read(Err(_)));
            if !named && was.file() != now.file() {
                waits.lost.push((path.to_string(), was, REPLACED));
            } else if !named && now.size < was.size {
                waits.lost.push((path.to_string(), was, CUT));
            }
        }
        // A rotated file's range is read before the path itself, whose turn is
        // then still to come. One that could not be looked up is not known to
        // be another.
        let unseen: &Unseen = match self.unseen.get_mut() {
            Ok(unseen) => unseen,
            Err(poisoned) => poisoned.into_inner(),
        };
        let left = deferred
            || was.is_some()
                && (matches!(outcome, PassOutcome::Rotated(_) | PassOutcome::Rewound(_))
                    || now.is_none() && unseen.contains_key(path));
        if let Some(file) = now.or(was).filter(|_| left) {
            cursor.waiting = Some(Box::new(Waiting {
                pass: self.pass_no,
                ..file
            }));
            waits.still += 1;
        }
    }

    /// A pass's reads are done: say which of the files that an earlier pass
    /// left unread (#736) were replaced or cut short since, or have gone from
    /// the list. A read of the path succeeds then, on what is there now, and
    /// nothing else tells that the file found first was not read. A single
    /// pass over every file had them all open within seconds; over a large
    /// backlog the last one waits for all the others.
    ///
    /// Ordinary rotation is no loss: a file renamed to a name that a source
    /// pattern matches is read there. So before one is reported it is looked
    /// for, by device and inode and no shorter than it was, first among the
    /// files of this pass and then in a new listing. The size matters because
    /// the inode of a deleted file goes to the next new one, which would hide
    /// the loss. A path left again is settled at once against what is there
    /// now: its file may be read under its new name in this very pass, and a
    /// later pass would not find it.
    ///
    /// A path that cannot be read is not reported here, since its error names
    /// it. Not detected: a file rewritten in place and no shorter than it
    /// was, and a deleted file whose inode went to a new file, at the same
    /// path or any other a pattern matches, that is no shorter. A file cut
    /// short is always named: whether a copy of it was archived is not known.
    fn settle_waiting(&mut self, waits: PassWaits) {
        let PassWaits {
            mut still,
            mut lost,
            found,
        } = waits;
        let unseen: &Unseen = match self.unseen.get_mut() {
            Ok(unseen) => unseen,
            Err(poisoned) => poisoned.into_inner(),
        };
        if self.waiting > 0 {
            for (path, cursor) in &mut self.cursors {
                if let Some(was) = cursor.waiting.take_if(|was| was.pass != self.pass_no) {
                    lost.push((path.clone(), *was, GONE));
                }
            }
        }
        // One below a directory this pass could not list is not known to be
        // gone: it waits on, and is judged once its directory is open.
        lost.retain(|(path, was, why)| {
            let waits = *why == GONE && hidden(path, unseen);
            if let Some(cursor) = self.cursors.get_mut(path).filter(|_| waits) {
                let pass = self.pass_no;
                cursor.waiting = Some(Box::new(Waiting { pass, ..*was }));
                still += 1;
            }
            !waits
        });
        self.waiting = still;
        // One whose descriptor is kept is read to its end through it.
        lost.retain(|(path, was, why)| *why == CUT || !self.follows(path, was.inode));

        // Where the files that left their path are now. Only those are looked
        // up, and the listing is made only when this pass did not have them.
        fn look_up(
            lost: &[(String, Waiting, &str)],
            files: impl Iterator<Item = Waiting>,
        ) -> HashMap<(u64, u64), u64> {
            let wanted: std::collections::HashSet<(u64, u64)> = lost
                .iter()
                .filter(|(_, _, why)| *why != CUT)
                .map(|(_, was, _)| was.file())
                .collect();
            let mut found: HashMap<(u64, u64), u64> = HashMap::new();
            for file in files.filter(|file| wanted.contains(&file.file())) {
                let size = found.entry(file.file()).or_default();
                *size = file.size.max(*size);
            }
            found
        }
        let is_there = |found: &HashMap<(u64, u64), u64>, was: &Waiting, why: &str| {
            why != CUT && found.get(&was.file()).is_some_and(|size| *size >= was.size)
        };
        if lost.iter().any(|(_, _, why)| *why != CUT) {
            let here = look_up(&lost, found.into_iter());
            lost.retain(|(_, was, why)| !is_there(&here, was, why));
        }
        if lost.iter().any(|(_, _, why)| *why != CUT) {
            let listed = self
                .matched_files()
                .map(|matched| matched.files)
                .unwrap_or_default();
            let there = look_up(
                &lost,
                listed.iter().map(|file| Waiting::known(file.id, file.len)),
            );
            let before = lost.len();
            lost.retain(|(path, was, why)| {
                let moved = is_there(&there, was, why);
                if moved {
                    tracing::debug!(
                        path,
                        inode = was.inode,
                        "renamed before its turn to be read, to a name a source pattern matches"
                    );
                }
                !moved
            });
            self.lost_while_left.moved += before - lost.len();
        }

        let unnamed = lost.len().saturating_sub(MAX_LOST_NAMED);
        for (path, was, _) in lost.iter().filter(|(_, _, why)| *why != CUT) {
            self.named_as_lost(path, was.inode);
        }
        self.lost_while_left.lost += lost.len();
        self.lost_while_left.unnamed += unnamed;
        for (n, (path, was, why)) in lost.iter().enumerate() {
            let (inode, size) = (was.inode, was.size);
            if n >= MAX_LOST_NAMED {
                tracing::debug!(path, inode, size, "a file changed before its turn: {why}");
            } else if *why == CUT {
                tracing::warn!(
                    path,
                    inode,
                    size,
                    "a file changed before its turn to be read: {why}; skipping this cycle what \
                     was cut. It is archived only from a copy that a source pattern matches"
                );
            } else {
                tracing::warn!(
                    path,
                    inode,
                    size,
                    "a file changed before its turn to be read: {why}; skipping this cycle what \
                     the file held. It was not found under a name a source pattern matches: \
                     look for its inode under a new name (`find DIR -inum {inode}`), and have \
                     a pattern match the names files are rotated to"
                );
            }
        }
        if unnamed > 0 {
            tracing::warn!(
                files = unnamed,
                "more files changed before their turn to be read; skipping this cycle what they \
                 held. Each is named at DEBUG only"
            );
        }
    }

    /// The windows a read could not rebuild as cut since the last call
    /// (#626): the engine counts each and reads on as before.
    pub fn take_refused_cuts(&mut self) -> Vec<RefusedCut> {
        std::mem::take(&mut self.refused_cuts)
    }

    /// The recorded end the next read on in a file that left `path` stops at,
    /// read from `start`: of a window cut in that file.
    fn next_cut_of(&self, path: &str, inode: u64, start: u64) -> Option<u64> {
        let after = (std::ops::Bound::Excluded(start), std::ops::Bound::Unbounded);
        let mut cuts = self.cuts.get(path)?.range(after);
        cuts.find(|(_, cut)| cut.inode == Some(inode))
            .map(|(end, _)| *end)
    }

    /// The recorded end the next read of `path` from `start` stops at, and
    /// the inode it was recorded for. Cuts at or below `start` are behind the
    /// read and are forgotten - but not while a file that left the path is
    /// read on, whose cuts are not this read's.
    fn next_cut(&mut self, path: &str, start: u64) -> Option<(u64, Option<u64>)> {
        if self.replaying(path).is_some() {
            let of_another = |inode: Option<u64>| {
                self.rotated.iter().any(|rotated| {
                    rotated.path == path && rotated.replaying() && inode == Some(rotated.held.inode)
                })
            };
            let after = (std::ops::Bound::Excluded(start), std::ops::Bound::Unbounded);
            let mut cuts = self.cuts.get(path)?.range(after);
            return cuts
                .find(|(_, cut)| !of_another(cut.inode))
                .map(|(end, cut)| (*end, cut.inode));
        }
        let cuts = self.cuts.get_mut(path)?;
        while cuts.first_key_value().is_some_and(|(end, _)| *end <= start) {
            cuts.pop_first();
        }
        let next = cuts.first_key_value().map(|(end, cut)| (*end, cut.inode));
        if cuts.is_empty() {
            self.cuts.remove(path);
        }
        next
    }

    /// Fold what became of a read's cut into the adapter (#626).
    fn settle_cut(&mut self, path: &str, cut: CutOutcome) {
        let mut take = |end: u64| {
            let cuts = self.cuts.get_mut(path)?;
            let taken = cuts.remove(&end);
            if cuts.is_empty() {
                self.cuts.remove(path);
            }
            taken
        };
        match cut {
            CutOutcome::None => {}
            CutOutcome::Reached(end) => {
                if take(end).is_some() {
                    self.reached_cut.push(path.to_string());
                }
            }
            CutOutcome::Refused(end, reason) => {
                if let Some(cut) = take(end) {
                    self.refused_cuts.push(RefusedCut {
                        path: path.to_string(),
                        partition: None,
                        start: cut.start,
                        end,
                        reason,
                        gone: false,
                    });
                }
            }
        }
    }

    /// A read found the file at `path` as `found`. What a file holds is only added to, so
    /// a window of this file that ends above its length is of what it held before it was
    /// written over, and no read rebuilds it. Lines held for its end would wait until the
    /// file is as long. The windows of a file that left the path are not this read's.
    fn refuse_cuts_above(&mut self, path: &str, found: &FileIdentity) {
        let Some(cuts) = self.cuts.get_mut(path) else {
            return;
        };
        let refused = &mut self.refused_cuts;
        cuts.retain(|end, cut| {
            let is_of_it = cut.inode.is_none() || cut.inode == found.inode;
            if *end <= found.file_size || !is_of_it {
                return true;
            }
            refused.push(RefusedCut {
                path: path.to_string(),
                partition: None,
                start: cut.start,
                end: *end,
                reason: "the file is shorter than the recorded end of the range",
                gone: true,
            });
            false
        });
        if cuts.is_empty() {
            self.cuts.remove(path);
        }
    }

    /// After a read of `path` stopped at a cut, read on from it in the same
    /// pass, within what is left of the budgets (#626): the bytes after a
    /// rebuilt window are the next window, and leaving them to the next pass
    /// would slow every replay by a pass.
    ///
    /// `room` is what is left of a bounded pass's byte room (#736), which
    /// these reads take from and stop at (Codex review of #1046): a window's
    /// slot is settled at the bytes up to its cut, so without it a pass of
    /// many small replayed windows could read `max_bytes` after each.
    async fn read_on_after_cuts(
        &mut self,
        path: &str,
        reads: &mut Vec<ReadResult>,
        max_records: usize,
        max_bytes: usize,
        room: &mut usize,
    ) {
        // A bound on the extra reads of one pass: each stops at a cut or at
        // the budget, and the cuts of one path are bounded too.
        for _ in 0..16 {
            let Some(i) = self.reached_cut.iter().position(|p| p == path) else {
                return;
            };
            self.reached_cut.swap_remove(i);
            let records: usize = reads.iter().map(|r| r.records.len()).sum();
            let bytes: usize = reads
                .iter()
                .flat_map(|r| r.records.iter())
                .map(|r| r.len() + 1)
                .sum();
            if records >= max_records || bytes >= max_bytes {
                return;
            }
            let budget = (max_bytes - bytes).min(*room);
            let short_of_room = budget < max_bytes - bytes;
            // A whole file is read whole or refused, so one that may not fit
            // what is left is left for the next pass.
            if *room == 0 || (self.whole_file && short_of_room) {
                self.unfinished.insert(path.to_string());
                return;
            }
            let job = self.read_job(path);
            let start = job.start;
            // The read on from a cut goes on with a file this pass already
            // read, within that read's budgets: it takes nothing from the
            // pass's bound of files (#736).
            let (outcome, drained, ..) = Self::run_job(
                job,
                max_records - records,
                budget,
                self.whole_file,
                None,
                None,
            )
            .await;
            match self.apply_outcome(path, start, outcome, &drained) {
                Ok(more) => {
                    let got: usize = more
                        .iter()
                        .flat_map(|r| r.records.iter())
                        .map(|r| r.len() + 1)
                        .sum();
                    *room = room.saturating_sub(got);
                    reads.extend(more.into_iter().filter(|r| !r.is_empty()));
                    if short_of_room {
                        self.unfinished.insert(path.to_string());
                        return;
                    }
                }
                Err(error) => {
                    // The window before the cut is already read; this read is
                    // the next pass's to retry.
                    self.unfinished.insert(path.to_string());
                    tracing::debug!(path, error = %error, "read after a cut failed; retried next pass");
                    return;
                }
            }
        }
    }

    /// From here on, list the directories a renamed file may be in once and
    /// not for each range [`SourceAdapter::reach_range`] looks for, or no more.
    /// Whether it was so before.
    pub fn list_names_once(&mut self, once: bool) -> bool {
        let names = std::sync::Mutex::new(once.then(rotated::Names::default));
        let before = std::mem::replace(&mut self.names, names).into_inner();
        before.is_ok_and(|names| names.is_some())
    }

    /// The names listed so far may be out of date: list them again when they
    /// are next asked for. `false` when none were kept.
    pub fn list_names_again(&mut self) -> bool {
        let kept = self.names.get_mut().ok().and_then(|names| names.as_mut());
        kept.is_some_and(|names| !std::mem::take(names).is_unread())
    }

    /// For tests in other crates: the next `reads` reads of a rotated file fail
    /// with an I/O error, and its descriptor is kept for `hold_for`.
    #[doc(hidden)]
    pub fn fail_rereads(&mut self, reads: usize, hold_for: Duration) {
        self.rereads_to_fail = reads;
        self.hold_for = hold_for;
    }

    /// For tests in other crates: no digest of what was read before is kept, as
    /// after more reads than the source keeps them of.
    #[doc(hidden)]
    pub fn forget_digests(&mut self) {
        for cursor in self.cursors.values_mut() {
            cursor.set_rare(false, |rare| rare.digests.clear());
        }
    }

    /// For tests in other crates: keep at most `files` descriptors.
    #[doc(hidden)]
    pub fn hold_at_most(&mut self, files: usize) {
        self.max_held = files;
        self.held.clear();
    }

    #[cfg(test)]
    fn with_hold_limits(mut self, max_held: usize, hold_for: Duration) -> Self {
        self.max_held = max_held;
        self.hold_for = hold_for;
        self
    }

    /// The descriptor held on the file `path`'s cursor was rewound into: a
    /// range of it was handed back and has not been read again yet.
    fn rewound_held(&self, path: &str) -> Option<&HeldFile> {
        let cursor = self.cursors.get(path)?;
        let seen_inode = cursor.seen.as_ref().and_then(|seen| seen.inode);
        self.held
            .get(path)
            .filter(|held| cursor.read_byte < held.read_end && seen_inode == Some(held.inode))
    }

    /// Snapshot what one file's read needs, so the reads of a pass can run
    /// concurrently and be applied afterwards.
    fn read_job(&mut self, path: &str) -> ReadJob {
        let cursor = self.cursors.entry(path.to_string()).or_default();
        let (start, seen) = (cursor.read_byte, cursor.seen.clone());
        let followed = self
            .rotated
            .iter()
            .any(|rotated| rotated.path == path && rotated.follow.is_some());
        // This read goes to the next in line: a file not read to its end yet,
        // or else the one at the path. The files are then in the order of
        // their turns, which is what `replaying` goes by.
        let behind = |r: &RotatedFile| {
            let follow = r.follow.as_ref();
            follow.is_some_and(|follow| follow.ended || follow.failing.is_some())
        };
        let first = self.replaying(path);
        let yields = first.filter(|&i| {
            let follow = self.rotated[i].follow.as_mut();
            follow.is_some_and(|follow| std::mem::take(&mut follow.yields))
        });
        if let Some(i) = yields {
            // Rotate only this path's queue. A bounded pass can start at
            // any path, and yielding here must leave other queues in place.
            let slots: Vec<_> = (i..self.rotated.len())
                .filter(|&j| self.rotated[j].path == path && self.rotated[j].replaying())
                .collect();
            for pair in slots.windows(2) {
                self.rotated.swap(pair[0], pair[1]);
            }
            // Stable partition: first reads before lingering or failed ones.
            let mut first_behind = 0;
            for (at, &slot) in slots.iter().enumerate() {
                if !behind(&self.rotated[slot]) {
                    for pair in slots[first_behind..=at].windows(2).rev() {
                        self.rotated.swap(pair[0], pair[1]);
                    }
                    first_behind += 1;
                }
            }
        }
        let rotated: Vec<RotatedRead> = self
            .rotated
            .iter()
            .filter(|rotated| rotated.path == path && rotated.replaying())
            .take_while(|rotated| yields.is_none() || !behind(rotated))
            .map_while(|rotated| {
                let start = rotated.replay?.read_byte;
                Some(RotatedRead {
                    file: tokio::fs::File::from_std(rotated.held.file.try_clone().ok()?),
                    inode: rotated.held.inode,
                    content: rotated.held.content.clone(),
                    min_len: rotated.held.min_len,
                    tail: rotated.held.tail.clone(),
                    cut: self.next_cut_of(path, rotated.held.inode, start),
                    start,
                    prefix: rotated
                        .below
                        .as_ref()
                        .and_then(|(at, digest)| PrefixState::seeded(*at, digest)),
                })
            })
            .collect();
        let rewound = self.rewound_held(path).and_then(|held| {
            Some(RotatedRead {
                file: tokio::fs::File::from_std(held.file.try_clone().ok()?),
                inode: held.inode,
                content: held.content.clone(),
                min_len: held.min_len,
                tail: held.tail.clone(),
                cut: self.next_cut_of(path, held.inode, start.max(held.committed)),
                start: start.max(held.committed),
                prefix: self.below_of(path, held.inode, start.max(held.committed)),
            })
        });
        let cut = self.next_cut(path, start);
        let prefix = self.cursors.get(path).and_then(|c| c.prefix.clone());
        let held = self.held.get(path);
        ReadJob {
            path: path.to_string(),
            start,
            seen,
            held_inode: held.map(|held| held.inode),
            followed,
            rotated,
            rewound,
            cut,
            prefix,
            new_files: Arc::clone(&self.new_files),
            unseen: self
                .unseen
                .get_mut()
                .ok()
                .and_then(|unseen| unseen.get(path).cloned()),
        }
    }

    /// One file's read. The rotated files being read on come first; only when
    /// they have nothing more is the path read. Alongside: which of them, by
    /// inode, were found at their ends; whether the read took a slot of the
    /// pass's bound and kept it (#736); and what was at the path just before.
    ///
    /// `turn` is the job's place in a bounded pass ([`PassBudget`]); `None`
    /// for a read the bound does not apply to. `keep` is the pass's room for
    /// descriptors ([`Self::room_to_keep`]); `None` for a read that is applied
    /// before the next one starts, so that only [`Self::hold`] bounds it.
    async fn run_job(
        job: ReadJob,
        max_records: usize,
        max_bytes: usize,
        whole_file: bool,
        turn: Option<Turn<'_>>,
        keep: Option<&Places>,
    ) -> (PassOutcome, Vec<u64>, bool, Option<Waiting>) {
        // A path that cannot be stat'd is NOT skipped: it goes to the read,
        // which reports the error properly instead of having it swallowed
        // here as a silent skip.
        //
        // Nor is anything but a regular file: a directory that could not be
        // listed is in the list for its error, and has nothing to wait for a
        // turn with.
        let current = tokio::fs::metadata(&job.path).await;
        let missing = matches!(&current, Err(e) if e.kind() == std::io::ErrorKind::NotFound);
        let current = current.ok().filter(|md| md.is_file());
        let found = current.as_ref().map(Waiting::of);
        let current = current.map(|md| Self::identity_of(&md));
        let inode = current.as_ref().and_then(|current| current.inode);
        let rewound = job.rewound.filter(|rewound| inode != Some(rewound.inode));
        // Only a read that can return records takes from the pass's bound
        // (#736). The ones exempt here should not: an empty file, and the file
        // the cursor last saw (same inode) at the position the cursor reads,
        // which a restart's seeded cursor is checked by. Any other file at the
        // path - one appended to, truncated, or replaced by another of the
        // same length (review of #1046: its read restarts at byte 0) - takes
        // from it before it is read, and an exempt read that returns records
        // all the same takes from it after ([`Charge::settle`]). A path that
        // cannot be stat'd goes to a read that fails.
        //
        // What it takes is sized at the bytes the read may return: what is
        // above the cursor when the file is the one the cursor last saw (the
        // same inode, known on both sides, and no shorter), or else the whole
        // file, which the read starts again from 0 (Codex review of #1046).
        // A same-inode file rewritten in place is the one case sized short;
        // `settle` charges what it returned.
        let seen_inode = job.seen.as_ref().and_then(|seen| seen.inode);
        let at_the_path = current.as_ref().map_or(0, |current| {
            let same_file = current.inode.is_some() && current.inode == seen_inode;
            if same_file && current.file_size >= job.start {
                current.file_size - job.start
            } else {
                current.file_size
            }
        });
        let cap = |left: u64| usize::try_from(left).unwrap_or(usize::MAX).min(max_bytes);
        let want = cap(match &rewound {
            Some(rewound) => rewound.left().await,
            None => at_the_path,
        });
        // A pass that takes in no new files (the flush of a stop, #1046) still
        // reads what only a descriptor reaches: the next start may not find
        // that file again.
        let file = turn.as_ref().is_some_and(|turn| turn.file);
        let by_descriptor = file && turn.as_ref().is_some_and(|t| t.budget.limit.files > 0);
        let mut charge = Charge { turn, slot: None };
        // The reads through a descriptor take from the bound as well: a
        // rotation of many files at once would else put `max_bytes` of each in
        // memory in one pass. One slot is enough for the whole job, sized at
        // the largest of its reads, since the first that returns records is
        // the last.
        let mut drained = Vec::new();
        let mut lefts = Vec::with_capacity(job.rotated.len());
        for rotated in &job.rotated {
            lefts.push(cap(rotated.left().await));
        }
        let largest = lefts.iter().copied().fold(want, usize::max);
        for (rotated, left) in job.rotated.into_iter().zip(lefts) {
            if left > 0 && !charge.take(largest, by_descriptor).await {
                return (PassOutcome::Deferred, drained, false, found);
            }
            let inode = rotated.inode;
            let read =
                Self::read_rotated(rotated, &job.path, max_records, max_bytes, whole_file).await;
            if read.as_ref().is_ok_and(|slice| slice.records.is_empty()) {
                drained.push(inode);
                continue;
            }
            let got = read.as_ref().ok().and_then(SliceRead::returned);
            return match charge.settle(got).await {
                Some(admitted) => (PassOutcome::Rotated(read), drained, admitted, None),
                None => (PassOutcome::Deferred, drained, false, found),
            };
        }
        // Over the pass's bound the file is left for a later pass, unopened.
        let file = if rewound.is_some() {
            by_descriptor
        } else {
            file
        };
        if !charge.take(want, file).await {
            return (PassOutcome::Deferred, drained, false, found);
        }
        if let Some(rewound) = rewound {
            let read =
                Self::read_rotated(rewound, &job.path, max_records, max_bytes, whole_file).await;
            let got = read.as_ref().ok().and_then(SliceRead::returned);
            return match charge.settle(got).await {
                Some(admitted) => (PassOutcome::Rewound(read), drained, admitted, found),
                None => (PassOutcome::Deferred, drained, false, found),
            };
        }
        if current.is_none() && (!drained.is_empty() || (job.followed && missing)) {
            return (PassOutcome::Nothing, drained, false, None);
        }
        if let (None, Some(why)) = (&current, &job.unseen) {
            let failed = SliceError {
                error: unseen_error(&job.path, why),
                restart: None,
            };
            return (PassOutcome::Read(Err(failed)), drained, false, None);
        }
        let snapshot = FileCursor {
            read_byte: job.start,
            seen: job.seen,
            ..FileCursor::default()
        };
        if let Some(current) = current.filter(|current| Self::can_skip(&snapshot, current)) {
            return (
                PassOutcome::SkippedUnchanged(current),
                drained,
                false,
                found,
            );
        }
        let last_seen = snapshot.seen.as_ref().map(FileIdentity::observed);
        let read = Self::read_slice(
            job.path.clone(),
            job.start,
            max_records,
            max_bytes,
            whole_file,
            last_seen,
            job.held_inode,
            job.cut,
            job.prefix,
            job.new_files,
            keep,
        )
        .await;
        let got = read.as_ref().ok().and_then(SliceRead::returned);
        match charge.settle(got).await {
            Some(admitted) => (PassOutcome::Read(read), drained, admitted, found),
            None => (PassOutcome::Deferred, drained, false, found),
        }
    }

    /// Fold one file's read into the adapter and build what the engine sees.
    fn apply_outcome(
        &mut self,
        path: &str,
        start: u64,
        outcome: PassOutcome,
        drained: &[u64],
    ) -> Result<Vec<ReadResult>, VtopError> {
        for inode in drained {
            self.rotated_drained(path, *inode);
        }
        if !drained.is_empty() {
            // The final EOF probe can be the first time a descriptor
            // qualifies for closing, even after the quiet period elapsed.
            self.stop_lingering(Some(path));
        }
        match outcome {
            // A skipped file reports an empty read at the cursor it already
            // holds: indistinguishable from one that was read and had nothing
            // to give, which is what it is.
            PassOutcome::SkippedUnchanged(id) => Ok(vec![ReadResult {
                progress_start: Self::marker_from(path, &id, start, start, None),
                progress_end: Self::marker_from(path, &id, start, start, None),
                records: Vec::new(),
                first_timestamp: None,
                last_timestamp: None,
                verbatim: false,
            }]),
            PassOutcome::Read(Ok(slice)) => Ok(vec![self.apply_slice(path, slice)]),
            PassOutcome::Read(Err(failed)) => Err(self.apply_failed_read(path, failed)),
            PassOutcome::Rotated(Ok(_)) if self.rereads_to_fail > 0 => {
                self.rereads_to_fail -= 1;
                let error = VtopError::Io(std::io::Error::other("Input/output error"));
                Err(self.rotated_read_failed(path, error))
            }
            PassOutcome::Rotated(Ok(slice)) => Ok(vec![self.apply_rotated(path, slice)]),
            PassOutcome::Rotated(Err(error)) => Err(self.rotated_read_failed(path, error)),
            PassOutcome::Rewound(Ok(slice)) => {
                self.promote_rewound(path);
                Ok(vec![self.apply_rotated(path, slice)])
            }
            PassOutcome::Rewound(Err(error @ VtopError::Io(_))) => {
                self.promote_rewound(path);
                Err(self.rotated_read_failed(path, error))
            }
            PassOutcome::Rewound(Err(error)) => {
                self.held.remove(path);
                self.refused_rereads.push(path.to_string());
                tracing::error!(
                    path,
                    error = %error,
                    "a range handed back for re-reading cannot be read from its file, which has \
                     left the path since; it will not be re-read until a restart finds that file"
                );
                Err(error)
            }
            // A deferred file reports nothing, and its cursor is untouched: it
            // is read by a later pass from where it stands (#736).
            PassOutcome::Nothing | PassOutcome::Deferred => Ok(Vec::new()),
        }
    }

    /// The byte that a range beginning at `start`, of the file now at `path`, is
    /// not read again below: what is committed of that file.
    ///
    /// The cursor's committed byte is that only when the cursor is of that file.
    /// After a start it can be of the one before it: the seed is the newest
    /// committed row of the path, and the file now there may have none yet. That
    /// is judged as a read judges it ([`Self::read_slice`]), and nothing is
    /// changed: the next read finds the same. An error is "could not find out".
    fn replay_floor(&self, path: &str, start: u64) -> std::io::Result<u64> {
        let Some(cursor) = self.cursors.get(path) else {
            return Ok(0);
        };
        let committed = cursor.committed_byte;
        let seen = cursor.seen.as_ref().map(FileIdentity::observed);
        let Some(seen) = seen.filter(|_| committed > start) else {
            return Ok(committed);
        };
        let tail = seen.tail.as_ref();
        let mut file = continuity::open_regular(Path::new(path))?;
        let (metadata, head, at_tail) =
            continuity::look_at(&mut file, tail.map(|tail| (tail.end, tail.fingerprint.len)))?;
        let inode = inode_of(&metadata);
        if continuity::check(Some(&seen), inode, metadata.len(), &head, committed).is_some()
            || continuity::check_tail(Some(&seen), &at_tail).is_some()
        {
            return Ok(0);
        }
        // While a descriptor is held on a file, its inode is not given to another.
        if self
            .held
            .get(path)
            .is_some_and(|held| Some(held.inode) == inode)
        {
            return Ok(committed);
        }
        let digest = PrefixState::reaching(cursor.prefix.as_ref(), committed);
        let read = ReadOf {
            path,
            seen: seen.ctime,
            begins: (seen.ctime, committed),
            below: EveryByte::below(committed, digest, tail, seen.content.as_ref()),
        };
        let born = self.new_files.born_after(&file, &read)?;
        Ok(if born.is_some() { 0 } else { committed })
    }

    /// Read one file from `start`, honouring the budgets. Pure with respect to
    /// the adapter (no `&self`): takes everything it needs by value so many
    /// files can be read CONCURRENTLY in one pass (#96 B2) — each file's
    /// cursor is snapshotted before and applied after, so concurrent reads
    /// never touch shared state.
    ///
    /// `last_seen` is what the cursor last observed of the file. The open
    /// descriptor is checked against it (and against `start`) before any byte
    /// is read: a different inode, or a file shorter than `start`, means the
    /// position no longer applies and the read restarts at byte 0 (#558).
    ///
    /// `held_inode` is the file the adapter already holds a descriptor on for
    /// this path (#621); a read of any other file hands back a duplicate of
    /// its own descriptor for the adapter to keep, when it returned records and
    /// `keep` has room for one more ([`Self::room_to_keep`]), or it replaces
    /// the one held.
    #[expect(
        clippy::too_many_arguments,
        reason = "the read is pure over the cursor snapshot; each argument is a part of it"
    )]
    async fn read_slice(
        path: String,
        start: u64,
        max_records: usize,
        max_bytes: usize,
        whole_file: bool,
        last_seen: Option<Observed>,
        held_inode: Option<u64>,
        cut: Option<(u64, Option<u64>)>,
        prefix: Option<PrefixState>,
        new_files: Arc<NewFiles>,
        keep: Option<&Places>,
    ) -> Result<SliceRead, SliceError> {
        // Read AND fingerprint through one open descriptor: a rotation between
        // "read the bytes" and "stat the path" would otherwise mix the old
        // file's offsets with the NEW file's identity (#65). The descriptor is
        // judged before any byte is read.
        let mut file = continuity::open_regular_async(Path::new(&path))
            .await
            .map_err(SliceError::before_judged)?;
        let mut opened =
            Self::identity_of(&file.metadata().await.map_err(SliceError::before_judged)?);
        // The first page, through the same descriptor: what tells a file from
        // a replacement at the same inode that is no shorter (#578), and what
        // the markers of this read record for the next one to check.
        let head = continuity::read_head(&mut file)
            .await
            .map_err(SliceError::before_judged)?;
        let content = ContentFingerprint::of(&head);
        opened.pages.set_content(content.as_ref());
        let mut discontinuity = continuity::check(
            last_seen.as_ref(),
            opened.inode,
            opened.file_size,
            &head,
            start,
        );
        // Then the bytes the cursor last fingerprinted below its position, as
        // the file holds them now (#620): a rewrite that kept the first page,
        // or a reused inode whose new file starts like the old one, is told
        // apart only by them. Read only when nothing else was found, so a
        // failure here has no finding to lose (review of #632).
        let seen_tail = last_seen.as_ref().and_then(|seen| seen.tail.as_ref());
        let mut at_seen_tail = Vec::new();
        if let (None, Some(tail)) = (discontinuity, seen_tail) {
            at_seen_tail = continuity::read_ending_at(&mut file, tail.end, tail.fingerprint.len)
                .await
                .map_err(SliceError::before_judged)?;
            discontinuity = continuity::check_tail(last_seen.as_ref(), &at_seen_tail);
        }
        let last_seen_at = last_seen.as_ref().and_then(|seen| seen.ctime);
        // And one that has the old one's bytes in both places. Not while a
        // descriptor is held on that one: its inode is not free then. A long file
        // can be compared for this, so not on this thread. When it cannot be read
        // for that, nothing is found out, and the next pass asks again.
        if discontinuity.is_none()
            && opened.inode != held_inode
            && last_seen_at.is_some_and(|seen| opened.ctime > Some(seen))
        {
            let same = file.try_clone().await.map_err(SliceError::before_judged)?;
            let same = same.into_std().await;
            let digest = PrefixState::reaching(prefix.as_ref(), start);
            let first = last_seen.as_ref().and_then(|seen| seen.content.as_ref());
            let below = EveryByte::below(start, digest, seen_tail, first);
            let path = path.clone();
            // What it logs is of this pass, on that thread too.
            let log = tracing::dispatcher::get_default(Clone::clone);
            let span = tracing::Span::current();
            let asked = tokio::task::spawn_blocking(move || {
                let read = ReadOf {
                    path: &path,
                    seen: last_seen_at,
                    begins: (last_seen_at, start),
                    below,
                };
                let ask = || span.in_scope(|| new_files.born_after(&same, &read));
                tracing::dispatcher::with_default(&log, ask)
            });
            let born = match asked.await {
                Ok(born) => born,
                Err(e) => Err(std::io::Error::other(vtop_core::task_ended(
                    e.is_panic(),
                    &e,
                ))),
            };
            let born = born.map_err(SliceError::before_judged)?;
            discontinuity = born.map(|born| Discontinuity::Remade { born });
        }
        let start = if discontinuity.is_some() { 0 } else { start };
        // From here a failure still reports what the judgement found: a read
        // that saw the file truncated and then failed (a first record over
        // max_bytes, say) must restart the cursor all the same, or the file
        // can regrow past its old length before the next read and the
        // truncation is never seen (review of #564).
        let restart = discontinuity.map(|why| Box::new((why, opened.clone())));
        // A descriptor to keep on this file while its ranges are outstanding
        // (#621), duplicated only when the one held is on another file (or
        // on content this read just found replaced). Failing to duplicate is
        // not a failed read: the file is simply not held.
        let descriptor =
            if opened.inode.is_some() && (opened.inode != held_inode || discontinuity.is_some()) {
                match file.try_clone().await {
                    Ok(dup) => Some(dup.into_std().await),
                    Err(_) => None,
                }
            } else {
                None
            };
        // The page below `start`, which this read's markers fingerprint with
        // the bytes it reads (#620). Usually the very bytes just checked.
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
                    return Err(SliceError {
                        error: error.into(),
                        restart,
                    })
                }
            },
        };
        // A cut applies only to the file the window was read from, at the
        // position the cursor holds (#626): a read that restarted on another
        // file, or a file at another inode, reads as before, and the window is
        // reported as one that cannot be rebuilt as cut.
        let cut_refused = cut.filter(|(_, inode)| {
            discontinuity.is_some() || (inode.is_some() && *inode != opened.inode)
        });
        let cut = cut.filter(|_| cut_refused.is_none()).map(|(end, _)| end);
        // What the cursor knows of every byte below the read (#748). A read
        // from byte 0 - after a discontinuity, a rewind, or a file's first -
        // knows them all, being none. A chain is carried on only by a read
        // that starts exactly where it stands: one that starts elsewhere (a
        // replay rewind, a commit that moved the cursor without a read) would
        // mix bytes read at two times, so the cursor records no digest until
        // it reads from byte 0 again. A restart's seed is proven first: the
        // bytes after the last whole block below it, read through this
        // descriptor, must give the digest the committed row recorded with
        // its chain value. Anything else, or a failure to read them, records
        // no digest: a copy of the file is then read from byte 0, as before.
        let prefix = match prefix {
            _ if discontinuity.is_some() || start == 0 => {
                Some(PrefixState::Hashed(PrefixChain::new()))
            }
            prefix => PrefixState::carried_on(prefix, &mut file, start).await,
        };
        Self::read_opened(
            file,
            &path,
            start,
            max_records,
            max_bytes,
            whole_file,
            opened.file_size,
            discontinuity,
            cut,
        )
        .await
        .map(|mut slice| {
            if let Some((end, _)) = cut_refused {
                slice.cut = CutOutcome::Refused(end, "the file under the range was replaced");
            }
            slice
        })
        .map(|mut slice| {
            // A read that returned records leaves a range to re-read (#621)
            // and takes a place at once. One that returned none - every file
            // of an idle restart - has its place given by the pass, which
            // keeps enough for the reads that run. One that replaces a held
            // file needs none: at the limit, every held file rotated in one
            // pass would else be held no more.
            let takes = slice.end > slice.start && held_inode.is_none();
            let keep = keep.filter(|_| takes);
            slice.descriptor = descriptor.and_then(|file| KeptDescriptor::take(file, keep, &path));
            // The tails are of the bytes this read consumed, not a second
            // read of the file after it: one rewritten in between must not
            // be fingerprinted as what was archived (#620).
            slice.start_tail = continuity::Tail::at(start, ContentFingerprint::of_tail(&below));
            let tail = continuity::Tail::at(
                slice.end,
                tail_of_read(&below, &slice.records, !slice.verbatim),
            );
            // The size and mtime are the descriptor's after the read; the
            // content is what it held at open, which an append cannot change.
            slice.identity.pages = continuity::Pages::new(content.as_ref(), tail.as_ref());
            // And the digest of every byte below the end is carried on over
            // the same bytes, where the chain stands (#748).
            slice.prefix = PrefixState::over(prefix, &slice);
            slice
        })
        .map_err(|error| SliceError { error, restart })
    }

    #[allow(clippy::too_many_arguments)]
    async fn read_opened(
        mut file: tokio::fs::File,
        path: &str,
        start: u64,
        max_records: usize,
        max_bytes: usize,
        whole_file: bool,
        fsize: u64,
        discontinuity: Option<Discontinuity>,
        cut: Option<u64>,
    ) -> Result<SliceRead, VtopError> {
        // Whole-file mode: read the entire remaining file as one opaque record.
        // Used for binary / already-compressed source files with no line
        // structure. The whole file commits as a single byte range.
        if whole_file {
            let remaining = fsize.saturating_sub(start);
            let max_bytes_u64 = u64::try_from(max_bytes).unwrap_or(u64::MAX);
            if remaining > max_bytes_u64 {
                return Err(VtopError::Source(format!(
                    "whole-file record in {path} is {remaining} bytes, exceeding max_bytes={max_bytes}"
                )));
            }
            file.seek(std::io::SeekFrom::Start(start)).await?;
            // fstat happened before the read. Limit to one byte beyond the
            // budget as well, so a concurrently-growing file cannot turn that
            // size check into an unbounded allocation.
            let mut data = Vec::with_capacity(usize::try_from(remaining).unwrap_or(max_bytes));
            let mut limited = (&mut file).take(max_bytes_u64.saturating_add(1));
            limited.read_to_end(&mut data).await?;
            if data.len() > max_bytes {
                return Err(VtopError::Source(format!(
                    "whole-file record in {path} grew beyond max_bytes={max_bytes} while being read"
                )));
            }
            let end = start.saturating_add(data.len() as u64);
            let records = if data.is_empty() {
                Vec::new()
            } else {
                vec![data]
            };
            let md = file.metadata().await?;
            let identity = Self::identity_of(&md);
            // A whole file is one record: it cannot stop inside a file, so a
            // recorded window of it is not rebuilt as cut (#626).
            let cut = match cut {
                Some(c) if c != end => {
                    CutOutcome::Refused(c, "a whole-file record cannot stop at the recorded end")
                }
                Some(c) => CutOutcome::Reached(c),
                None => CutOutcome::None,
            };
            return Ok(SliceRead {
                records,
                start,
                end,
                at_end: end >= identity.file_size,
                verbatim: true,
                identity,
                born: continuity::born_beside(&file, &md),
                discontinuity,
                descriptor: None,
                start_tail: None,
                cut,
                prefix: None,
            });
        }

        file.seek(std::io::SeekFrom::Start(start)).await?;
        // Bound the descriptor itself for the whole call. An outer Take over
        // BufReader would still allow its default 8 KiB fill to read beyond a
        // small max_bytes budget.
        let read_limit = u64::try_from(max_bytes)
            .unwrap_or(u64::MAX)
            .saturating_add(1);
        let buffer_capacity = max_bytes.saturating_add(1).clamp(1, 8 * 1024);
        let mut reader = BufReader::with_capacity(buffer_capacity, file.take(read_limit));

        let mut records = Vec::new();
        let mut bytes_read: u64 = 0;
        let mut pos = start;
        let mut cut_outcome = CutOutcome::None;
        let mut no_more_lines = false;

        loop {
            // A window handed back to be rebuilt exactly ends where the
            // failed attempt's did (#626); the bytes after it are the next
            // window's.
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
                // The lines before a place that cannot be read are good: they
                // are returned, and the next read starts at that place and
                // reports it. Without this a bad sector would keep back up
                // to `max_bytes` of them, at every pass.
                Err(_) if !records.is_empty() => break,
                Err(e) => return Err(e.into()),
            };
            if n == 0 {
                no_more_lines = true;
                break; // EOF
            }
            if n > remaining {
                if records.is_empty() {
                    return Err(VtopError::Source(format!(
                        "record in {path} exceeds max_bytes={max_bytes}"
                    )));
                }
                // Return the already-complete prefix. The over-budget bytes
                // were consumed only from this temporary descriptor; `pos`
                // remains at the prior newline, so the next call re-reads the
                // record with a fresh budget.
                break;
            }
            // Only accept complete (newline-terminated) lines so a partially
            // written tail is not committed.
            if !line.ends_with(b"\n") {
                no_more_lines = true;
                break;
            }
            // A line that crosses the recorded end: the bytes are not the
            // ones the window was cut from. The line is left for the next
            // read, which reads on as before.
            if let Some(c) = cut.filter(|c| pos + n as u64 > *c) {
                cut_outcome =
                    CutOutcome::Refused(c, "a line crosses the recorded end of the range");
                break;
            }
            pos += n as u64;
            bytes_read += n as u64;
            // Strip trailing newline for the stored record.
            if line.last() == Some(&b'\n') {
                line.pop();
            }
            records.push(line);
            #[cfg(test)]
            if records.len() == 1 {
                run_read_hook(path);
            }
        }
        // fstat on the descriptor we READ from — the same file even if the
        // path was rotated away mid-read (#65).
        let file = reader.get_ref().get_ref();
        let md = file.metadata().await?;
        let identity = Self::identity_of(&md);
        if let (CutOutcome::None, Some(c)) = (&cut_outcome, cut) {
            if pos == c {
                cut_outcome = CutOutcome::Reached(c);
            }
        }
        Ok(SliceRead {
            records,
            start,
            end: pos,
            // A read that a limit stopped exactly at the end is at it too.
            at_end: no_more_lines || pos >= identity.file_size,
            verbatim: false,
            identity,
            born: continuity::born_beside(file, &md),
            discontinuity,
            descriptor: None,
            start_tail: None,
            cut: cut_outcome,
            prefix: None,
        })
    }
}

/// The fingerprint of the page that ends where a read stopped (#620), from
/// the bytes it actually consumed: `below`, the page before it started, then
/// its records - each followed by the newline it was read with, unless they
/// are verbatim (whole-file mode).
fn tail_of_read(
    below: &[u8],
    records: &[Vec<u8>],
    newline_terminated: bool,
) -> Option<ContentFingerprint> {
    ContentFingerprint::of_tail(&tail_window(below, records, newline_terminated))
}

/// The bytes [`tail_of_read`] hashes: the last page of `below` followed by
/// the records as they were read - only that page, never a whole record
/// (review of #632): a whole-file record or a long line can be as large as
/// the batch limit, and copying it to hash its last 4 KiB doubled the read's
/// peak memory.
fn tail_window(below: &[u8], records: &[Vec<u8>], newline_terminated: bool) -> Vec<u8> {
    // Walk back from the end, taking what each piece contributes to the last
    // page; then lay the pieces out forwards.
    let mut wanted = ContentFingerprint::MAX_LEN;
    let mut pieces: Vec<&[u8]> = Vec::new();
    for record in records.iter().rev() {
        if wanted == 0 {
            break;
        }
        if newline_terminated {
            pieces.push(b"\n");
            wanted -= 1;
        }
        let take = wanted.min(record.len());
        pieces.push(&record[record.len() - take..]);
        wanted -= take;
    }
    pieces.push(&below[below.len().saturating_sub(wanted)..]);
    let mut bytes = Vec::with_capacity(ContentFingerprint::MAX_LEN);
    for piece in pieces.iter().rev() {
        bytes.extend_from_slice(piece);
    }
    bytes
}

/// Carry `chain` on over a read's bytes (#748), the chain standing where the
/// read started: each record followed by the newline it was read with,
/// unless they are verbatim (whole-file mode), as [`tail_window`] lays them
/// out - the bytes the file held there, as the read consumed them.
fn carry_prefix(chain: &mut PrefixChain, records: &[Vec<u8>], newline_terminated: bool) {
    for record in records {
        chain.update(record);
        if newline_terminated {
            chain.update(b"\n");
        }
    }
}

/// Inode / size / mtime of the file a read actually consumed, taken from the
/// OPEN descriptor (`fstat`), never from a second path lookup - and the
/// fingerprint of its first bytes, read through it (#578).
#[derive(Debug, Clone)]
struct FileIdentity {
    inode: Option<u64>,
    file_size: u64,
    /// `None` where the filesystem reports none, and for a cursor that must
    /// read the file next rather than skip it.
    mtime: Option<DateTime<Utc>>,
    /// The ctime from the same fstat as `mtime` (#619): for a read, the one
    /// AFTER it, so a file that stopped growing during the read still
    /// matches it. For a cursor seeded from the ledger, the one its row
    /// recorded. `None` without one. A cursor needs it when its file is
    /// renamed ([`is_the_one_read`]).
    ctime: Option<DateTime<Utc>>,
    /// The first page: none from a stat (which reads no content), for an
    /// empty file, and for a cursor seeded from a row that recorded none. And
    /// what the bytes below the cursor's position were (#620): none from a
    /// stat, for a read that ended at byte 0, and for a cursor seeded from a
    /// row that recorded none.
    pages: continuity::Pages,
}

impl FileIdentity {
    /// The mtime as a marker records it: RFC 3339 in UTC, up to nanosecond
    /// precision; empty when there is none.
    fn mtime_text(&self) -> String {
        self.mtime.map_or_else(String::new, |at| at.to_rfc3339())
    }

    /// What the next read is judged against.
    fn observed(&self) -> Observed {
        Observed {
            inode: self.inode,
            size: self.file_size,
            content: self.pages.content(),
            tail: self.pages.tail(),
            ctime: self.ctime,
            // Its bytes say more: `crate::new_file`.
            born: None,
        }
    }
}

/// The path with `.` components removed, for comparing two spellings of it.
///
/// `PathBuf` equality already ignores an INTERIOR `.` — `a/./b` and `a/b`
/// compare equal, because `Components` skips it — so this exists for the
/// LEADING one, which it keeps: `./a/b` and `a/b` do not compare equal, and a
/// config carrying one relative pattern written each way would otherwise
/// discover the file twice. Probed rather than assumed; the direct test below
/// is what proves the difference, since the discovery test runs on absolute
/// paths where `PathBuf` alone would have been enough.
///
/// Lexical and total: no filesystem access, so it cannot fail, cannot block,
/// and cannot change its answer between two calls in one discovery pass.
///
/// `..` is preserved rather than resolved. Resolving it lexically is wrong
/// whenever a symlink precedes it — `a/link/../b` is not `a/b` — and the
/// consequence of being wrong in that direction is merging two real sources
/// into one, which loses data. Leaving it costs at most a duplicate, which is
/// the defect this exists to reduce rather than one it creates.
fn without_dot_components(path: &std::path::Path) -> std::path::PathBuf {
    use std::path::Component;
    if !path
        .components()
        .any(|component| matches!(component, Component::CurDir))
    {
        // The overwhelmingly common case: nothing to strip, nothing to
        // allocate beyond the copy the set needs anyway.
        return path.to_path_buf();
    }
    path.components()
        .filter(|component| !matches!(component, Component::CurDir))
        .collect()
}

/// Surviving directory entries that name the SAME file, grouped (#378): each
/// group is every spelling sharing one (device, inode), with its id, in
/// first-seen order. Entries with no identity never group — on a platform
/// without inode identity (or after a raced deletion) "unknown" must not
/// alias with "unknown", because a false alias warning teaches operators to
/// ignore the true ones.
///
/// Two walks over the entries: nearly every file has one name, and a group
/// for each of them, with a copy of the name, was memory for every file
/// (#736). The first walk finds the files with more than one.
fn alias_groups<'a>(
    entries: impl Iterator<Item = (&'a str, Option<(u64, u64)>)> + Clone,
) -> Vec<((u64, u64), Vec<String>)> {
    let mut once = std::collections::HashSet::new();
    let shared: std::collections::HashSet<(u64, u64)> = entries
        .clone()
        .filter_map(|(_, id)| id)
        .filter(|id| !once.insert(*id))
        .collect();
    drop(once);
    let mut groups: Vec<((u64, u64), Vec<String>)> = Vec::new();
    let mut at: HashMap<(u64, u64), usize> = HashMap::new();
    for (path, id) in entries {
        let Some(id) = id.filter(|id| shared.contains(id)) else {
            continue;
        };
        let group = *at.entry(id).or_insert_with(|| {
            groups.push((id, Vec::new()));
            groups.len() - 1
        });
        groups[group].1.push(path.to_owned());
    }
    groups
}

/// Which of this pass's alias groups deserve a warning line, given what
/// earlier passes already named — the bookkeeping behind "one line per
/// process" (#388), kept beside `alias_groups` so the decision tests as a
/// pure function, the way `alias_groups` does.
///
/// A group warns when it carries a spelling no earlier line has named for
/// its identity. Keying on bare identity looked equivalent and was not: a
/// group that gained a hard link in a later cycle was silently suppressed,
/// so the one path an operator most needed to go look at was exactly the
/// one never named. Growth is the only trigger — a group that merely
/// shrank stays silent, because fewer copies is not new information, and
/// a stored-set equality check would turn one stat blip on a
/// three-spelling group into two lines of noise (once when a spelling
/// blinked out, again when it returned). The stored value therefore
/// accumulates every spelling named while the identity lives, as a
/// `BTreeSet` so ordering differences between passes can never masquerade
/// as a change; the returned group keeps `alias_groups`' first-seen order,
/// because that order is part of what the warning names.
///
/// Afterwards the map is cut back to identities present anywhere in THIS
/// pass — the FULL identities list, not just the grouped entries. The full
/// list is what makes a transient single-spelling stat failure evict
/// nothing and re-warn nothing (the surviving spelling still carries the
/// identity), while an inode freed by `delete_after_commit` and reused by
/// an unrelated file cannot inherit its dead predecessor's suppression, and
/// the map stays bounded by live files. A pass that discovered no
/// identities at all is exempt: it proves nothing about any one of them.
fn alias_groups_to_warn(
    warned: &mut HashMap<(u64, u64), BTreeSet<String>>,
    groups: Vec<((u64, u64), Vec<String>)>,
    identities: impl Iterator<Item = Option<(u64, u64)>>,
) -> Vec<Vec<String>> {
    let mut to_warn = Vec::new();
    for (id, group) in groups {
        let composition: BTreeSet<String> = group.iter().cloned().collect();
        let named = warned.entry(id).or_default();
        if !composition.is_subset(named) {
            named.extend(composition);
            to_warn.push(group);
        }
    }
    if !warned.is_empty() {
        // Skipped entirely while the map is empty — the common alias-free
        // process never pays for it, and indexing every file seen this pass
        // would tax back part of what #363 reclaimed.
        let live: std::collections::HashSet<(u64, u64)> = identities.flatten().collect();
        // A pass that discovered nothing proves nothing about any single
        // identity: an unmounted directory or a burst of stat failures looks
        // exactly like a mass delete, and forgetting on the former turns
        // recovery into a re-warn of every group the process already named.
        // Eviction waits for a pass that saw SOMETHING and not this identity.
        if !live.is_empty() {
            warned.retain(|id, _| live.contains(id));
        }
    }
    to_warn
}

/// The hidden name beside `path` that a file is moved to while it is deleted
/// (#619). The clock and a process-wide counter make it unique per attempt,
/// so a name left by a crash is never overwritten by a later attempt, nor one
/// attempt by another in the same instant.
///
/// BOUNDED, and built from nothing of the file's own name (review of #631):
/// derived from it, a legal name near the filesystem's 255-byte limit gave a
/// hidden name over it, the rename failed with ENAMETOOLONG on every pass,
/// and the archived file was never deleted. Under 80 bytes here, whatever
/// the source is called.
fn aside_name(path: &Path) -> PathBuf {
    static ATTEMPT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let nanos = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos());
    let attempt = ATTEMPT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    path.with_file_name(format!(".vtop-delete.{nanos}.{attempt}"))
}

/// How many aside names a delete tries before giving up for this pass.
const ASIDE_ATTEMPTS: usize = 8;

/// Move `path` to the first name `next_name` offers that nothing else has,
/// and return that name. NEVER OVER AN EXISTING FILE (review of #631): a
/// plain rename replaces its destination, and the destination could be a
/// file a crash left mid-delete - which may hold bytes not yet archived -
/// or anyone else's. A name already taken is skipped for the next one.
fn move_aside(path: &Path, mut next_name: impl FnMut() -> PathBuf) -> std::io::Result<PathBuf> {
    let mut taken = None;
    for _ in 0..ASIDE_ATTEMPTS {
        let aside = next_name();
        match rename_noreplace(path, &aside) {
            Ok(()) => return Ok(aside),
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
                taken = Some(error);
            }
            Err(error) => return Err(error),
        }
    }
    Err(taken.unwrap_or_else(|| std::io::Error::other("no aside name to try")))
}

/// Rename that fails with `AlreadyExists` instead of replacing `to`:
/// `renameat2(RENAME_NOREPLACE)` on Linux, `renameatx_np(RENAME_EXCL)` on
/// Apple platforms, both atomic. A filesystem or kernel that does not support
/// the flag falls back to [`rename_unless_exists`].
fn rename_noreplace(from: &Path, to: &Path) -> std::io::Result<()> {
    #[cfg(any(target_os = "linux", target_os = "android", target_vendor = "apple"))]
    {
        use rustix::fs::{renameat_with, RenameFlags, CWD};
        match renameat_with(CWD, from, CWD, to, RenameFlags::NOREPLACE) {
            Ok(()) => Ok(()),
            Err(e) if lacks_noreplace(e) => rename_unless_exists(from, to),
            Err(e) => Err(e.into()),
        }
    }
    #[cfg(not(any(target_os = "linux", target_os = "android", target_vendor = "apple")))]
    {
        rename_unless_exists(from, to)
    }
}

/// Whether `errno` says the filesystem or kernel has no no-replace rename, as
/// opposed to a rename that failed for its own reason.
#[cfg(any(target_os = "linux", target_os = "android", target_vendor = "apple"))]
fn lacks_noreplace(errno: rustix::io::Errno) -> bool {
    use rustix::io::Errno;
    errno == Errno::INVAL || errno == Errno::NOSYS || errno == Errno::NOTSUP
}

/// Where no atomic no-replace rename exists: refuse a destination that is
/// already there, then rename. A file created at `to` between the two would
/// still be replaced; with names unique by clock and counter, only a process
/// guessing the next one could do that.
fn rename_unless_exists(from: &Path, to: &Path) -> std::io::Result<()> {
    if std::fs::symlink_metadata(to).is_ok() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::AlreadyExists,
            "the aside name is taken",
        ));
    }
    std::fs::rename(from, to)
}

/// Give a file moved aside for deletion its name back. A hard link, not a
/// rename: a rename would replace a new file a writer has created at the path
/// meanwhile, and that file has not been read either.
fn put_back(aside: &Path, path: &Path) {
    match std::fs::hard_link(aside, path) {
        Ok(()) => {
            if let Err(error) = std::fs::remove_file(aside) {
                tracing::warn!(
                    path = %path.display(),
                    aside = %aside.display(),
                    %error,
                    "delete-after-commit: {} is back under its name, but the hidden name it \
                     was moved aside to, {}, could not be removed, so both name it; the hidden \
                     name is read as a source of its own (a duplicate). Remove it by hand to \
                     avoid that",
                    path.display(),
                    aside.display()
                );
            }
        }
        Err(error) => tracing::error!(
            path = %path.display(),
            aside = %aside.display(),
            %error,
            "not deleting {}: it was moved aside to be deleted and could not be put back (a new \
             file already has its name, or the filesystem has no hard links); it is left as {} \
             and may hold a late write nothing archived, so discovery archives it as a source of \
             its own and then deletes it. Nothing to do unless no pattern's directory holds it",
            path.display(),
            aside.display()
        ),
    }
}

/// The (device, inode) pair that makes two directory entries provably one
/// file. `metadata` follows symlinks, so a link and its target answer the
/// same pair — which is exactly the aliasing #378 asks about.
pub(crate) fn dev_ino(md: &std::fs::Metadata) -> Option<(u64, u64)> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        Some((md.dev(), md.ino()))
    }
    #[cfg(not(unix))]
    {
        let _ = md;
        None
    }
}

/// Another configured source that names the file a delete unlinked, if one
/// does (#378, review of #753): a cursor of another path that last saw this
/// inode, and whose path still stats to the deleted file's full (device,
/// inode) identity, taken from the leased descriptor. The device matters
/// because sources may span filesystems and an inode number is unique only
/// within one: an unrelated file elsewhere with the same number is not a
/// surviving link. With no identity (no descriptor metadata, or a platform
/// without device numbers) nothing is claimed. The least path wins, so the
/// message is stable.
fn source_naming_the_same_file(
    cursors: &HashMap<String, FileCursor>,
    path: &str,
    inode: Option<u64>,
    identity: Option<(u64, u64)>,
    stat: impl Fn(&str) -> Option<(u64, u64)>,
) -> Option<String> {
    let identity = identity?;
    inode?;
    cursors
        .iter()
        .filter(|(other, c)| {
            other.as_str() != path
                && c.seen.as_ref().and_then(|seen| seen.inode) == inode
                && stat(other.as_str()) == Some(identity)
        })
        .map(|(other, _)| other.clone())
        .min()
}

/// How many files are read concurrently in one pass. Bounded so a glob that
/// matches thousands of files does not open them all at once.
const FILE_READ_CONCURRENCY: usize = 8;

/// Per path, something a test runs once inside a line read of that path,
/// right after its first record (#619): a write that lands while the read is
/// under way, between the descriptor's first fstat and its last.
#[cfg(test)]
type ReadHook = Box<dyn FnOnce() + Send>;
#[cfg(test)]
static READ_HOOKS: std::sync::Mutex<Option<HashMap<String, ReadHook>>> =
    std::sync::Mutex::new(None);

#[cfg(test)]
fn run_read_hook(path: &str) {
    let hook = READ_HOOKS
        .lock()
        .unwrap()
        .as_mut()
        .and_then(|hooks| hooks.remove(path));
    if let Some(hook) = hook {
        hook();
    }
}

/// One file's fate in a read pass: skipped because the stat proved the
/// cursor already caught up (#100), carrying the identity the stat saw so
/// the outcome's markers can name it — or read, successfully or not. The
/// decision is made inside the bounded pipeline, so the deciding stat rides
/// the same concurrency as the read it gates instead of serializing on the
/// executor thread ahead of every read (#412).
/// A failed read, and - when it had already judged the open file replaced or
/// truncated - that discontinuity and the identity it observed.
struct SliceError {
    error: VtopError,
    // Boxed: the identity is large and failures are rare.
    restart: Option<Box<(Discontinuity, FileIdentity)>>,
}

impl SliceError {
    /// A failure before the open file was judged (opening it, or its fstat).
    fn before_judged(error: std::io::Error) -> Self {
        Self {
            error: error.into(),
            restart: None,
        }
    }
}

/// What became of the cut a read was given (#626).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CutOutcome {
    None,
    /// The read stopped exactly at this recorded end.
    Reached(u64),
    /// The read could not stop at this recorded end, for this reason.
    Refused(u64, &'static str),
}

/// What a completed read hands back.
struct SliceRead {
    /// What became of the cut the read was given.
    cut: CutOutcome,
    records: Vec<Vec<u8>>,
    /// The byte the read STARTED at. Normally the cursor's read position; byte
    /// 0 when the file under the cursor was rotated or truncated (#558), so
    /// the markers describe the bytes actually read.
    start: u64,
    /// The byte the read ended at.
    end: u64,
    /// Whether nothing complete was left in the file after it.
    at_end: bool,
    /// Whether the records are verbatim (whole-file mode).
    verbatim: bool,
    /// The identity the read observed, from the open descriptor.
    identity: FileIdentity,
    /// When the file was made. Not as text: a pass keeps one of these for each
    /// file it opens.
    born: Option<DateTime<Utc>>,
    /// Set when the read position could not be applied to the file found at
    /// the path, and the read restarted at byte 0.
    discontinuity: Option<Discontinuity>,
    /// What the read saw below `start` (#620), for its start marker; the
    /// tail below `end` is the identity's.
    start_tail: Option<continuity::Tail>,
    /// A duplicate of the read's descriptor, for the adapter to keep while
    /// the ranges read through it are outstanding (#621).
    descriptor: Option<KeptDescriptor>,
    /// What the cursor knows of the bytes below where it reads after this
    /// read (#748): the chain it was given, carried on over the bytes read
    /// where they start at its position. A re-read of a rotated file leaves
    /// it `None` and it is not applied.
    prefix: Option<PrefixState>,
}

impl SliceRead {
    /// The bytes of the records it returned, a newline each, if it did.
    fn returned(&self) -> Option<usize> {
        let bytes = self.records.iter().map(|r| r.len() + 1).sum();
        (!self.records.is_empty()).then_some(bytes)
    }
}

/// The descriptors a read pass may still keep ([`FileSource::room_to_keep`]).
struct Places {
    free: Arc<Semaphore>,
    /// The paths whose held file has left them, and which this pass has not
    /// read yet. The file there now takes that one's place: a place is kept for
    /// each, or files seen for the first time could take them all when many
    /// files are rotated at once.
    owed: std::sync::Mutex<std::collections::HashSet<String>>,
}

impl Places {
    fn take(&self, path: &str) -> Option<OwnedSemaphorePermit> {
        let mut owed = self.owed.lock().ok()?;
        if !owed.remove(path) && self.free.available_permits() <= owed.len() {
            return None;
        }
        Arc::clone(&self.free).try_acquire_owned().ok()
    }

    /// `path` has been read: it has its place, or needs none.
    fn read(&self, path: &str) {
        if let Ok(mut owed) = self.owed.lock() {
            owed.remove(path);
        }
    }
}

/// A duplicate of a read's descriptor, kept from the read until it is applied,
/// with the place it takes among those one pass may keep
/// ([`FileSource::room_to_keep`]); the place is given back when this is
/// dropped. No place for one that needs none.
struct KeptDescriptor {
    file: std::fs::File,
    _place: Option<OwnedSemaphorePermit>,
}

impl KeptDescriptor {
    /// `file` with a place in `keep`, or `None`, closing it, when there is
    /// none left: the file is not held, as when [`FileSource::hold`] finds no
    /// room. Without a `keep` it needs no place.
    fn take(file: std::fs::File, keep: Option<&Places>, path: &str) -> Option<Self> {
        let Some(keep) = keep else {
            return Some(Self { file, _place: None });
        };
        match keep.take(path) {
            Some(place) => Some(Self {
                file,
                _place: Some(place),
            }),
            None => {
                tracing::debug!(
                    path,
                    "not holding a descriptor: this pass keeps as many as may be held; a failed \
                     range of this file can still be found by its inode if the file is rotated"
                );
                None
            }
        }
    }
}

/// A descriptor on a rotated file, and where to re-read it from (#621).
struct RotatedRead {
    file: tokio::fs::File,
    inode: u64,
    /// The first bytes the file must still start with, when any were read.
    content: Option<ContentFingerprint>,
    /// How long it must still be: it was seen this long (review of #621).
    min_len: u64,
    /// The page it must still hold where it was last read up to (#620).
    tail: Option<continuity::Tail>,
    /// The recorded end of the window it rebuilds (#626).
    cut: Option<u64>,
    start: u64,
    /// What is known of the bytes below `start`, as they were read before.
    prefix: Option<PrefixState>,
}

impl RotatedRead {
    /// The most bytes the read can return, as its file is now. None when that
    /// cannot be looked up: the read then fails on the same.
    async fn left(&self) -> u64 {
        let len = self.file.metadata().await.map_or(0, |md| md.len());
        len.saturating_sub(self.start)
    }
}

/// One file's share of a read pass, snapshotted from the adapter so many
/// files can be read concurrently (#96 B2).
struct ReadJob {
    path: String,
    start: u64,
    seen: Option<FileIdentity>,
    held_inode: Option<u64>,
    /// A file that left the path is read on ([`follow`]): with nothing at the
    /// path, there is nothing to report.
    followed: bool,
    /// The rotated files of the path that are read on, in the order they left
    /// it: read before the path (#621).
    rotated: Vec<RotatedRead>,
    /// The descriptor held on the file the cursor was rewound into: if that
    /// file has left the path, the rewound range is read from it (#621).
    rewound: Option<RotatedRead>,
    /// The recorded end the read stops at (#626), and the inode it belongs to.
    cut: Option<(u64, Option<u64>)>,
    /// What the cursor knows of the bytes below where it reads (#748).
    prefix: Option<PrefixState>,
    /// The source's [`FileSource::new_files`].
    new_files: Arc<NewFiles>,
    /// Why the listing that gave this path could not look it up.
    unseen: Option<String>,
}

enum PassOutcome {
    SkippedUnchanged(FileIdentity),
    Read(Result<SliceRead, SliceError>),
    /// A range re-read from a rotated file (#621).
    Rotated(Result<SliceRead, VtopError>),
    /// A rewound range re-read from the file that has left the path since.
    Rewound(Result<SliceRead, VtopError>),
    /// Nothing to read: the path is gone, and a rotated file's re-read has
    /// reached its end.
    Nothing,
    /// Not read: the pass had read as many files as it was allowed to
    /// (#736, [`FileSource::limit_next_pass`]). A later pass reads it.
    Deferred,
}

/// One read pass's bound (#736): how many files with new data, and how many
/// bytes of reads, it may take in ([`PassLimit`]).
///
/// A read that can return records holds a slot, sized at the bytes it may
/// return, while it runs, and keeps it only if it returned records (review
/// of #1046, B1). The first read of a pass is taken whatever its size, so a
/// file larger than the byte room still moves (the floor, review of #1046,
/// S4).
///
/// Slots are handed out in the order the jobs were started (review of #1046,
/// N1): each job takes its [`Turn`] after its stat, and a job whose turn has
/// not come waits for the ones before it to decide. Without it the slots
/// went in the order the stats finished, and with a room of one the file a
/// pass resumed at could lose its slot to a later one on every pass. Only
/// the decisions are in order; the stats and the reads still overlap. A job
/// whose read needs a slot while every slot is held by a read still running
/// waits for one to settle, rather than leave its file for a later pass when
/// that read may give its slot back.
pub(crate) struct PassBudget {
    limit: PassLimit,
    state: std::sync::Mutex<BudgetState>,
    /// Signalled whenever a turn passes or a slot is settled.
    changed: tokio::sync::watch::Sender<()>,
}

#[derive(Default)]
struct BudgetState {
    /// The start order whose turn it is.
    next: usize,
    /// Orders above `next` whose turn has passed.
    passed: std::collections::BTreeSet<usize>,
    /// Reads that returned records and kept their slots, how many of them
    /// took a file of the bound, and their bytes.
    kept_reads: usize,
    kept_files: usize,
    kept_bytes: usize,
    /// The same for reads still running, at the bytes they may return.
    held_reads: usize,
    held_files: usize,
    held_bytes: usize,
}

/// What a read that wants a slot gets.
enum Grant {
    Take,
    /// The bound is used up by reads that kept their slots.
    Defer,
    /// The bound is used up, but by reads still running that may give back.
    Wait,
}

impl BudgetState {
    /// A read of up to `want` bytes; `file` when it takes a file of the bound
    /// (a read into a buffer the engine already holds takes only bytes).
    fn grant(&self, limit: PassLimit, want: usize, file: bool) -> Grant {
        let first = self.kept_reads + self.held_reads == 0 && (!file || limit.files > 0);
        let fits = (!file || self.kept_files + self.held_files < limit.files)
            && self
                .kept_bytes
                .saturating_add(self.held_bytes)
                .saturating_add(want)
                <= limit.bytes;
        if first || fits {
            Grant::Take
        } else if self.held_reads == 0 {
            Grant::Defer
        } else {
            Grant::Wait
        }
    }

    fn pass(&mut self, order: usize) {
        self.passed.insert(order);
        while self.passed.remove(&self.next) {
            self.next += 1;
        }
    }
}

impl PassBudget {
    pub(crate) fn new(limit: PassLimit) -> Self {
        Self {
            limit,
            state: std::sync::Mutex::default(),
            changed: tokio::sync::watch::channel(()).0,
        }
    }

    fn state(&self) -> std::sync::MutexGuard<'_, BudgetState> {
        // A panic elsewhere cannot leave the counts half-written: every
        // change is a few additions under the lock.
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Wait until `decide` answers, re-asking whenever a turn passes or a
    /// slot is settled. The sender lives as long as the budget, which
    /// outlives every job, so `changed` never fails while one waits.
    async fn until<T>(&self, mut decide: impl FnMut(&mut BudgetState) -> Option<T>) -> T {
        let mut changed = self.changed.subscribe();
        loop {
            changed.mark_unchanged();
            let answer = decide(&mut self.state());
            if let Some(answer) = answer {
                self.changed.send_replace(());
                return answer;
            }
            if changed.changed().await.is_err() {
                // Unreachable (see above); deciding again is always safe.
                tokio::task::yield_now().await;
            }
        }
    }

    /// The byte room the reads of the pass left.
    pub(crate) fn bytes_left(&self) -> usize {
        self.limit.bytes.saturating_sub(self.state().kept_bytes)
    }

    /// A read holding a slot of `want` bytes (and a file of the bound when
    /// `file`) is done: it keeps the slot, at the `got` bytes of records it
    /// returned, or gives it back.
    pub(crate) fn settle(&self, want: usize, file: bool, got: Option<usize>) {
        {
            let mut state = self.state();
            state.held_reads -= 1;
            state.held_files -= usize::from(file);
            state.held_bytes -= want;
            if let Some(got) = got {
                state.kept_reads += 1;
                state.kept_files += usize::from(file);
                state.kept_bytes = state.kept_bytes.saturating_add(got);
            }
        }
        self.changed.send_replace(());
    }
}

/// A slot of a bounded pass while the job's reads run: given back when
/// dropped, unless a read kept it.
struct Slot<'a> {
    budget: &'a PassBudget,
    want: usize,
    file: bool,
    /// What a read returned.
    got: Option<usize>,
}

impl Slot<'_> {
    /// Keep it, at the `got` bytes of records a read returned. Whether it is
    /// one of the bound's files.
    fn keep(mut self, got: usize) -> bool {
        self.got = Some(got);
        self.file
    }
}

impl Drop for Slot<'_> {
    fn drop(&mut self) {
        self.budget.settle(self.want, self.file, self.got);
    }
}

/// What one job of a pass takes of the bound: its turn, until it has decided,
/// and then its slot. Neither in a pass without a bound.
struct Charge<'a> {
    turn: Option<Turn<'a>>,
    slot: Option<Slot<'a>>,
}

impl Charge<'_> {
    /// At this job's turn, take a slot for reads of up to `want` bytes, of one
    /// of the bound's files if `file`; `false` when the bound is used up. A
    /// slot the job has already does, unless it is not of a file and has to be.
    /// A read that should return nothing (`want` is 0) takes none: the job
    /// keeps its turn while it reads and decides at it afterwards
    /// ([`Self::settle`]), so later jobs wait for it.
    async fn take(&mut self, want: usize, file: bool) -> bool {
        if let Some(slot) = &self.slot {
            return want == 0 || slot.file || !file;
        }
        let Some(mut turn) = self.turn.take_if(|_| want > 0) else {
            return true;
        };
        turn.file = file;
        let budget = turn.budget;
        let taken = turn.take(want).await;
        if taken {
            self.slot = Some(Slot {
                budget,
                want,
                file,
                got: None,
            });
        }
        taken
    }

    /// The job's last read is done; `got` is the bytes of the records it
    /// returned, `None` for none. A slot is kept only for records, and given
    /// back otherwise (review of #1046, B1).
    ///
    /// A read that should have returned nothing and returned records after all
    /// (the file was rewritten in place, with the same inode and length and
    /// other bytes, or it grew meanwhile) takes a slot now, at its turn
    /// (review of #1046). With none left it is dropped unapplied, the cursor
    /// untouched, and a later pass, which starts with it, reads it again: one
    /// read per concurrent job is all a pass of such files holds.
    ///
    /// `None` when the read is not to be applied, and otherwise whether it
    /// took a file of the bound.
    async fn settle(self, got: Option<usize>) -> Option<bool> {
        match (got, self.slot, self.turn) {
            (Some(got), Some(slot), _) => Some(slot.keep(got)),
            (Some(got), None, Some(turn)) => {
                let file = turn.file;
                turn.keep(got).await.then_some(file)
            }
            _ => Some(false),
        }
    }
}

/// One job's place in a bounded pass ([`PassBudget`]). Its turn passes when
/// it takes or declines a slot, or when it is dropped: every job passes its
/// turn exactly once, whichever way it ends, so no later job waits for ever.
pub(crate) struct Turn<'a> {
    pub(crate) budget: &'a PassBudget,
    pub(crate) order: usize,
    pub(crate) passed: bool,
    /// Whether a read at this turn takes a file of the bound: not for a file
    /// whose buffer the engine already counts, whose reads take only bytes
    /// (Codex review of #1046).
    pub(crate) file: bool,
}

impl Turn<'_> {
    /// At this job's turn, take a slot for a read of up to `want` bytes;
    /// `false` when the bound is used up and the file is left for a later
    /// pass.
    pub(crate) async fn take(self, want: usize) -> bool {
        self.decide(want, false).await
    }

    /// At this job's turn, take a slot for a read that has already returned
    /// `got` bytes of records without one (an exempt read, see `run_job`),
    /// and keep it; `false` when the bound is used up. The read ran before
    /// its turn came, but the slot is still decided in start order (Codex
    /// review of #1046): decided as it finished, a file that keeps growing
    /// could take the room ahead of it on every pass.
    pub(crate) async fn keep(self, got: usize) -> bool {
        self.decide(got, true).await
    }

    async fn decide(mut self, want: usize, kept: bool) -> bool {
        let (order, limit, file) = (self.order, self.budget.limit, self.file);
        let taken = self
            .budget
            .until(|state| {
                if state.next != order {
                    return None;
                }
                let taken = match state.grant(limit, want, file) {
                    Grant::Take if kept => {
                        state.kept_reads += 1;
                        state.kept_files += usize::from(file);
                        state.kept_bytes = state.kept_bytes.saturating_add(want);
                        true
                    }
                    Grant::Take => {
                        state.held_reads += 1;
                        state.held_files += usize::from(file);
                        state.held_bytes += want;
                        true
                    }
                    Grant::Defer => false,
                    Grant::Wait => return None,
                };
                state.pass(order);
                Some(taken)
            })
            .await;
        self.passed = true;
        taken
    }
}

impl Drop for Turn<'_> {
    fn drop(&mut self) {
        if !self.passed {
            self.budget.state().pass(self.order);
            self.budget.changed.send_replace(());
        }
    }
}

#[async_trait]
impl SourceAdapter for FileSource {
    async fn discover_sources(&self) -> Result<Vec<DiscoveredSource>, VtopError> {
        // ONE ENTRY PER FILE, not one per pattern that matched it (#376).
        //
        // Two globs can name the same path — `*.log` and a service prefix is
        // the obvious way it happens, and the shipped example config already
        // carries two `file.paths` entries — and without this the file was
        // discovered twice. Both discoveries carry the same `source_name`, so
        // both jobs snapshot the same starting offset and both outcomes route
        // into the same pending buffer: the records were archived twice, from
        // a configuration nothing warns about.
        //
        // Keyed on the resolved path rather than the pattern, because the
        // pattern is what differs and the file is what matters.
        // KEYED ON THE SPELLING WITH `.` REMOVED, NAMED BY WHAT WAS MATCHED.
        //
        // Two patterns can name one file and `glob` returns each match
        // verbatim, so `logs/app.log` and `logs/./app.log` are two strings for
        // one path — probed, not assumed. Stripping `.` components makes them
        // the same key, with no filesystem access and no ambiguity.
        //
        // `..` IS DELIBERATELY LEFT ALONE. Collapsing it lexically is wrong in
        // the one case that matters: if `link` is a symlink, `a/link/../b` and
        // `a/b` are different files, and merging them would DROP a real source.
        // Failing to merge two spellings costs a duplicate; merging two
        // sources costs data. The asymmetry decides it.
        //
        // Aliases — a symlink beside its target, or two hard links — are not a
        // spelling question, and the RULING (#378) is that they are two
        // sources: each entry is archived under its own name, so the file's
        // records are archived twice, and discovery says so (below). No merge
        // and no knob, because a merge needs a cursor identity that survives
        // one alias being removed, and there is no safe one: keyed by the
        // surviving spelling, `delete_after_commit` removes it and the next
        // discovery re-reads the target from zero (#376 re-entered); keyed by
        // the inode, a freed inode reused by a NEW file inherits the old
        // cursor and that file's opening records are never read. A duplicate
        // costs storage; a merge risks data. `canonicalize` looks like it
        // settles this and does not: it merges symlinks, cannot see hard
        // links at all, and has exactly the first failure above.
        let MatchedFiles {
            files: matched,
            unseen,
            mut seen,
            by_pattern,
        } = self.matched_files()?;
        if let Ok(mut patterns) = self.patterns.lock() {
            let deletes = self.delete_after_commit;
            patterns.listed(&SourceType::File, &self.paths, &by_pattern, deletes);
        }
        // Two surviving entries for ONE inode are archived as two sources,
        // by ruling (#378, above) — and never silently. Warned once per
        // alias-group COMPOSITION per process (#388): the duplication is
        // either intended or a config surprise, and both deserve exactly one
        // line, not one per cycle — until the group changes, when the line
        // that named it no longer says what to go look at.
        let to_warn = {
            let mut warned = self.warned_aliases.lock().expect("alias map lock poisoned");
            let names = matched.iter().map(|file| (file.path.as_str(), file.id));
            let ids = matched.iter().map(|file| file.id);
            alias_groups_to_warn(&mut warned, alias_groups(names), ids)
        };
        for group in to_warn {
            tracing::warn!(
                paths = ?group,
                "two directory entries name one file; each is archived as its own source, so \
                 its records are archived twice — by ruling (#378), since no cursor identity \
                 survives an alias being removed. Narrow the patterns to one spelling if one \
                 source is meant"
            );
        }
        let unseen: Unseen = unseen
            .into_iter()
            .map(|(path, why)| (path.to_string_lossy().into_owned(), why))
            .collect();
        let mut unseen_paths: Vec<String> = unseen.keys().cloned().collect();
        unseen_paths.sort_unstable();
        if let Ok(mut last) = self.unseen.lock() {
            *last = unseen;
        }
        let rotated = self.rotated.iter().map(|rotated| &rotated.held);
        let held: std::collections::HashSet<u64> =
            self.held.values().chain(rotated).map(|h| h.inode).collect();
        let ids = matched.iter().filter_map(|file| file.id);
        let listed_held: std::collections::HashSet<(u64, u64)> =
            ids.filter(|(_, inode)| held.contains(inode)).collect();
        let listed: std::collections::HashSet<u64> =
            listed_held.iter().map(|(_, inode)| *inode).collect();
        if let Ok(mut last) = self.listed_held.lock() {
            *last = Some(listed_held);
        }
        let mut out: Vec<DiscoveredSource> = matched
            .into_iter()
            .map(|file| file.path)
            .chain(unseen_paths)
            .map(|source_name| DiscoveredSource {
                source_type: SourceType::File,
                source_name,
                format: self.format.clone(),
            })
            .collect();
        // A range being re-read from a rotated file is read under its source
        // path (#621), and a path with nothing at it right now - rotated away
        // with no new file created yet - matches no pattern. It stays a source
        // until its re-read has reached the end of the rotated file. So does a
        // path whose cursor was rewound into the file it holds a descriptor
        // on (review of #621): if that file was renamed away with nothing
        // created in its place, only a read of the path moves the rewound
        // range onto the rotated list, and no read happens for a path that is
        // not a source.
        // And so does a path that a file with unread bytes has left, unless
        // the file is in the list under another name ([`follow`]).
        let replaying = self
            .rotated
            .iter()
            .filter(|rotated| Self::followed_unread(rotated))
            .map(|rotated| rotated.path.as_str());
        let rewound = self
            .held
            .iter()
            .filter(|(path, held)| {
                self.rewound_held(path).is_some()
                    || !listed.contains(&held.inode) && self.held_unread(path)
            })
            .map(|(path, _)| path.as_str());
        for path in replaying.chain(rewound) {
            if seen.insert(without_dot_components(Path::new(path))) {
                out.push(DiscoveredSource {
                    source_type: SourceType::File,
                    source_name: path.to_string(),
                    format: self.format.clone(),
                });
            }
        }
        // A file left under a delete's hidden name (#619): by a crash between
        // the move aside and the unlink, or by a put-back that found a new
        // file at the path. It holds archived bytes and possibly a late write
        // nothing archived - an opener that waited on the delete's lease
        // writes into it. Archived as a source of its own, beside the
        // patterns' files: a duplicate of what was archived costs storage, a
        // late write left there costs data. Once archived, it is deleted
        // like any other file.
        if self.delete_after_commit {
            for pattern in &self.paths {
                let Some(dir) = Path::new(pattern).parent() else {
                    continue;
                };
                let leftovers = dir.join(".vtop-delete.*");
                let Ok(entries) = glob::glob(&leftovers.to_string_lossy()) else {
                    continue;
                };
                for p in entries.flatten() {
                    let Ok(md) = std::fs::symlink_metadata(&p) else {
                        continue;
                    };
                    if !md.is_file() || !seen.insert(without_dot_components(&p)) {
                        continue;
                    }
                    let name = p.to_string_lossy().into_owned();
                    let first = self
                        .warned_leftovers
                        .lock()
                        .expect("leftover set lock poisoned")
                        .insert(name.clone());
                    if first {
                        tracing::warn!(
                            path = %name,
                            inode = inode_of(&md),
                            file_bytes = md.len(),
                            "found {name}, {} bytes left under a delete's hidden name by an \
                             interrupted delete (a crash between the move aside and the unlink) \
                             or by a put-back that found a new file at the path; it may hold \
                             lines nothing archived, so it is read as a source of its own (bytes \
                             already archived under the old name are archived again) and then \
                             deleted like any other file. Nothing to do - but keep \
                             delete_after_commit on until it is gone, since only then is it \
                             looked for",
                            md.len()
                        );
                    }
                    if first {
                        count_delete_decision("leftover_archived");
                    }
                    out.push(DiscoveredSource {
                        source_type: SourceType::File,
                        source_name: name,
                        format: self.format.clone(),
                    });
                }
            }
        }
        // Kept for the whole cycle, and it may sit in the room of the larger
        // list it was made from.
        out.shrink_to_fit();
        if let Ok(mut lines) = self.open_lines.lock() {
            let there = out.iter().map(|source| source.source_name.as_str());
            lines.listed(&SourceType::File, there);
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
        // Expired rotated descriptors are closed first: one still open on the
        // file would make the delete's lease fail (#619).
        self.expire_rotated();
        self.follow_departures().await;
        // A fully archived file that has stayed unwritten for the quiet period
        // goes now (#619); nothing in it is left to read. This is a pass over
        // one file, with the time of a pass to compare it.
        let deleted = self.delete_due(std::slice::from_ref(source)).await;
        if !deleted.is_empty() {
            return Ok(Vec::new());
        }
        // Cheapest signal first (#100): an unchanged, fully-read file is
        // skipped without an open (see `run_job`). The marker still reports
        // the cursor where it stands, so a skipped file is indistinguishable
        // from one that was read and had nothing to give — which is what it is.
        self.reached_cut.clear();
        self.holders = None;
        let job = self.read_job(&path);
        let start = job.start;
        let (outcome, drained, ..) =
            Self::run_job(job, max_records, max_bytes, self.whole_file, None, None).await;
        let applied = self.apply_outcome(&path, start, outcome, &drained);
        self.report_unheld();
        let mut reads = applied?;
        // A read of one source is not a bounded pass: no byte room.
        let mut room = usize::MAX;
        self.read_on_after_cuts(&path, &mut reads, max_records, max_bytes, &mut room)
            .await;
        Ok(reads)
    }

    /// Read every file CONCURRENTLY (#96 B2). Each file's read is independent
    /// — its own handle, its own snapshotted cursor — so disk I/O overlaps
    /// instead of queueing behind the slowest file. The skip-deciding stat
    /// rides inside the same bounded jobs (#412), so no file's metadata
    /// latency is paid on the executor thread or ahead of another file's
    /// read. Cursor updates are applied serially after the joins, keeping
    /// all shared state on this thread.
    async fn read_all_batch_candidates(
        &mut self,
        sources: &[DiscoveredSource],
        max_records: usize,
        max_bytes: usize,
        _max_wait: Duration,
    ) -> Result<AdapterReadReport, VtopError> {
        use futures::StreamExt;
        let started = std::time::Instant::now();

        let whole_file = self.whole_file;
        // STAT BEFORE READ (#100), decided INSIDE the bounded pipeline
        // (#412). The signal is unchanged — a directory of rotated logs is
        // mostly cold, and a stat costs a fraction of an open-seek-read —
        // but the stats used to run as a sequential synchronous pre-pass on
        // the executor thread, so a large directory on a slow or network
        // filesystem serialized every stat before the first read dispatched,
        // while the reads they gated went through tokio::fs. Only the cursor
        // snapshot is taken up front; each job stats and decides for itself
        // under the same bounded concurrency as the read it gates.
        // Fully archived files that have stayed unwritten for the quiet period
        // go first (#619): nothing in them is left to read, and reading one
        // would only recreate the cursor its delete dropped.
        //
        // The deletes are blocking I/O (open, read, rename, unlink), so they
        // run on the blocking pool under the same bound as the reads, never
        // inline on the executor one after another (review of #631): a
        // directory whose quiet periods run out together would otherwise
        // serialize them all ahead of every read, the pre-pass #412 removed.
        // Only the decision of which are due, and the cursor updates after,
        // run here.
        // Expired rotated descriptors are closed first: one still open on a
        // file would make its delete's lease fail.
        self.expire_rotated();
        self.follow_departures().await;
        let deleted = self.delete_due(sources).await;
        self.reached_cut.clear();
        self.holders = None;
        // A bounded pass (#736) starts where the last one stopped, so every
        // file with something new gets its turn however many there are. The
        // outcomes are put back in source order below, so only the order the
        // reads are started in (and so which take the bound) changes.
        let limit = self.pass_limit.take();
        let continuing = std::mem::take(&mut self.pass_continuing);
        // Where the last bounded pass stopped; when that file is gone, the
        // first one whose name sorts after it (review of #1046, N2), so the
        // pass does not fall back to the top of the list.
        let resume_at = self.pass_resume.take().and_then(|resume| {
            let first = |wanted: &dyn Fn(&String) -> bool| {
                (0..sources.len())
                    .find(|i| !deleted.contains(i) && wanted(&sources[*i].source_name))
            };
            first(&|name| *name == resume).or_else(|| first(&|name| *name > resume))
        });
        let first = resume_at.unwrap_or(0);
        // The turns are numbered without the deleted files: a number that no
        // job has would never pass, and every later job would wait for it.
        let mut turns = (first..sources.len())
            .chain(0..first)
            .filter(|i| !deleted.contains(i))
            .enumerate()
            .peekable();
        let budget = limit.map(PassBudget::new);
        let budget = budget.as_ref();
        let read = (0..sources.len()).filter(|i| !deleted.contains(i));
        let places = self.room_to_keep(read.map(|i| sources[i].source_name.as_str()));
        let keep = Some(&places);

        // Each job is made when its read can start, and what came of it is
        // looked at when the read ends (#736): an unchanged file, and one left
        // for a later pass, leave next to nothing until the end of the pass.
        // Everything that changes a cursor or the adapter is applied only
        // after the last read, below, so a job is made of the same state
        // whenever that is.
        let mut kept: Vec<(usize, Box<KeptOutcome>)> = Vec::new();
        let mut waits = self.start_waiting(sources.len());
        let mut deferred: Vec<usize> = Vec::new();
        let mut resume: Option<(usize, usize)> = None;
        let mut admitted_files = std::collections::HashSet::new();
        let mut skipped_count = 0_usize;
        let mut running = futures::stream::FuturesUnordered::new();
        // The held files whose reads this pass has started and not found
        // empty, and the descriptors of files with nothing new, kept while no
        // read that returns records needs their place.
        let mut busy = std::collections::HashSet::new();
        let mut spare: std::collections::VecDeque<(usize, KeptDescriptor)> =
            std::collections::VecDeque::new();
        // The reads that run of paths nothing is held for. Each may need a
        // place for its descriptor; one of a held file has it.
        let mut unplaced = 0_usize;
        // A held file with no outstanding range can give up its descriptor
        // once its read reports nothing new. Let those reads finish before
        // starting a job that would otherwise have no room for its range.
        let mut pending_spares = 0_usize;
        loop {
            while running.len() < FILE_READ_CONCURRENCY {
                let Some(&(order, i)) = turns.peek() else {
                    break;
                };
                let held = self.held.get(&sources[i].source_name);
                let has_place = held.is_some();
                let may_spare = held.is_some_and(|held| !held.outstanding());
                if has_place {
                    busy.insert(sources[i].source_name.clone());
                    pending_spares += usize::from(may_spare);
                } else {
                    while places.free.available_permits() <= unplaced {
                        if spare.pop_front().is_none() {
                            if !self.close_one(&busy, true) {
                                break;
                            }
                            places.free.add_permits(1);
                        }
                    }
                    if places.free.available_permits() <= unplaced && pending_spares > 0 {
                        break;
                    }
                    unplaced += 1;
                }
                let _ = turns.next();
                let job = self.read_job(&sources[i].source_name);
                // Every job of a bounded pass has a turn, in start order. A
                // file whose buffer the engine already counts takes no file
                // of the bound, only bytes (Codex review of #1046): unbounded,
                // a pass over a wide live tree could read `max_bytes` into
                // every buffer at once.
                let turn = budget.map(|budget| Turn {
                    budget,
                    order,
                    passed: false,
                    file: !continuing.contains(&job.path),
                });
                #[cfg(test)]
                let delay = self.read_delay.as_ref().map(|delay| delay(&job.path));
                running.push(async move {
                    let start = job.start;
                    let read =
                        Self::run_job(job, max_records, max_bytes, whole_file, turn, keep).await;
                    #[cfg(test)]
                    if let Some(delay) = delay {
                        tokio::time::sleep(delay).await;
                    }
                    (i, order, start, has_place, may_spare, read)
                });
            }
            let Some((i, order, start, has_place, may_spare, read)) = running.next().await else {
                break;
            };
            pending_spares -= usize::from(may_spare);
            unplaced -= usize::from(!has_place);
            let (mut outcome, drained, admitted, found) = read;
            let path = &sources[i].source_name;
            places.read(path);
            let nothing_new = match &mut outcome {
                PassOutcome::SkippedUnchanged(_) | PassOutcome::Deferred => true,
                PassOutcome::Read(Ok(slice)) if slice.records.is_empty() => {
                    let descriptor = slice.descriptor.take().map(|kept| kept.file);
                    if places.free.available_permits() > unplaced {
                        spare.extend(
                            descriptor
                                .and_then(|file| KeptDescriptor::take(file, keep, path))
                                .map(|kept| (i, kept)),
                        );
                    }
                    true
                }
                _ => false,
            };
            if nothing_new {
                busy.remove(path);
            }
            self.note_waiting(path, &outcome, found, &mut waits);
            if admitted {
                admitted_files.insert(path.clone());
            }
            match outcome {
                PassOutcome::Deferred => {
                    deferred.push(i);
                    if resume.is_none_or(|(first, _)| order < first) {
                        resume = Some((order, i));
                    }
                }
                PassOutcome::SkippedUnchanged(_) => skipped_count += 1,
                _ => {}
            }
            // With `drained` there is something to apply whatever the outcome.
            let nothing_to_apply = matches!(
                outcome,
                PassOutcome::Deferred | PassOutcome::SkippedUnchanged(_)
            );
            if !drained.is_empty() || !nothing_to_apply {
                let outcome = KeptOutcome {
                    start,
                    outcome,
                    drained,
                };
                kept.push((i, Box::new(outcome)));
            }
        }
        drop(running);
        #[cfg(test)]
        if let Some(hook) = &self.after_reads {
            hook(self);
        }
        self.settle_waiting(waits);
        // The first file, in the order the reads were started, that the bound
        // left unread: the next pass starts with it.
        self.pass_resume = resume.map(|(_, i)| sources[i].source_name.clone());
        deferred.sort_unstable();
        self.pass_deferred = deferred;
        self.pass_admitted = admitted_files;
        if !self.pass_deferred.is_empty() {
            tracing::debug!(
                deferred = self.pass_deferred.len(),
                admitted = self.pass_admitted.len(),
                "file_cycle_deferred: files with new data left for a later pass, which bounds \
                 what one pass holds in memory"
            );
        }
        // COUNTED, not silent. The issue asks for deferred work to be visible,
        // and a cycle that skipped nine files out of ten is a very different
        // cycle from one that read all ten and found them empty — they look
        // identical in every other metric.
        if skipped_count > 0 {
            tracing::debug!(
                skipped = skipped_count,
                read = sources.len() - skipped_count,
                "file_cycle_skipped_unchanged"
            );
        }

        let mut report = AdapterReadReport {
            outcomes: Vec::with_capacity(sources.len()),
            productive_ms: 0,
            empty_ms: 0,
            failed_ms: 0,
            retention_lost: Vec::new(),
        };
        let mut any_records = false;
        let mut any_failed = false;
        // What the reads on after cuts may take (#736): the byte room less
        // what the pass's reads kept.
        let mut room = budget.map_or(usize::MAX, PassBudget::bytes_left);
        // The reads ended in I/O order; they are applied, and reported, in
        // source order. The caller sees one outcome per source, however the
        // pass got there: an empty one for each that gave no records.
        kept.sort_unstable_by_key(|(i, _)| *i);
        for (i, descriptor) in spare {
            let at = kept.binary_search_by_key(&i, |(i, _)| *i);
            if let Ok(PassOutcome::Read(Ok(slice))) = at.map(|at| &mut kept[at].1.outcome) {
                slice.descriptor = Some(descriptor);
            }
        }
        self.pending = busy;
        let mut kept = kept.into_iter().peekable();
        for (source_index, source) in sources.iter().enumerate() {
            let mut result = Ok(Vec::new());
            if let Some((_, read)) = kept.next_if(|(i, _)| *i == source_index) {
                let path = &source.source_name;
                let KeptOutcome {
                    start,
                    outcome,
                    drained,
                } = *read;
                result = self.apply_outcome(path, start, outcome, &drained);
                if let Ok(reads) = &mut result {
                    self.read_on_after_cuts(path, reads, max_records, max_bytes, &mut room)
                        .await;
                    if reads.iter().all(ReadResult::is_empty) {
                        // Nothing asks for the markers of an empty read.
                        *reads = Vec::new();
                    }
                }
            }
            match &result {
                Ok(reads) => any_records |= !reads.is_empty(),
                Err(_) => any_failed = true,
            }
            report.outcomes.push(SourceReadOutcome {
                source_index,
                result,
            });
        }
        self.pending.clear();
        // Only applying an outcome asks for it, and it names every file.
        self.holders = None;
        self.report_unheld();
        // The reads overlapped, so the pass's wall-clock is one shared bucket
        // (splitting per source would double-count it): productive if ANY file
        // yielded, else failed if ANY file errored, else empty. File reads
        // never block on a poll window, so this is microseconds either way.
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
        let ProgressMarker::File {
            path,
            start_byte,
            end_byte,
            inode: marker_inode,
            file_size: marker_file_size,
            mtime: marker_mtime,
            content_fingerprint: marker_content,
            tail_fingerprint: marker_tail,
            ctime: marker_ctime,
            ..
        } = marker
        else {
            return Err(VtopError::Source(
                "file adapter given non-file marker".into(),
            ));
        };
        // A file that left the path, read on through its descriptor. Its
        // windows are not the cursor's, even where their offsets agree, once
        // the cursor is on another file.
        let read_on = marker_inode.is_some_and(|inode| self.follows(path, inode));
        let cursor_of = self
            .cursors
            .get(path)
            .and_then(|cursor| cursor.seen.as_ref()?.inode);
        // Whatever the cursor makes of it below, these bytes of that file are
        // archived: a descriptor kept to re-read them can be let go (#621) -
        // if it still reaches the content they were read from.
        self.note_committed(
            path,
            *marker_inode,
            *end_byte,
            marker_content.as_ref(),
            marker_tail.as_ref(),
            marker.ctime().and_then(recorded_ctime),
        );
        // A batch read BEFORE a rotation or truncation commits after the
        // cursor has already restarted on the new content. Moving the cursor
        // to its offset would carry it past bytes of a file that were never
        // read. The batch is archived and its ledger row commits; only the
        // cursor stays put (#558). A replacement at the same inode is told
        // apart by its first bytes (#578), and a rewrite that kept them by
        // the bytes below the range's end (#620) - the only test left once
        // the generation record has none (evicted, or a restart).
        let (current_inode, current_size, current_head, current_tail) =
            Self::probe_with_tail(Path::new(path), *end_byte, marker_tail.as_ref());
        // The length test cannot see a truncation that has since regrown past
        // this range; the record of which generation it was read in can.
        let generations = &mut self.cursors.entry(path.clone()).or_default().generations;
        let generation = if read_on && cursor_of != *marker_inode {
            continuity::Settled::Stale
        } else {
            generations.settle(
                *start_byte,
                *end_byte,
                seen_by(*marker_file_size, marker_mtime, marker_ctime.as_deref()),
            )
        };
        let still_current = generation != continuity::Settled::Stale
            && continuity::commit_is_current(
                *marker_inode,
                marker_content.as_ref(),
                current_inode,
                current_size,
                &current_head,
                *end_byte,
            )
            && continuity::tail_is_current(marker_tail.as_ref(), &current_tail);
        if still_current {
            if generation == continuity::Settled::Unknown {
                self.keep_file_left(path, *marker_inode);
            }
            let c = self.cursors.entry(path.clone()).or_default();
            // A range this process has already committed past, in this file,
            // is superseded (#624): it is archived, and so is everything up
            // to the committed point. A VERIFIED range whose commit failed, or
            // that recovery held back, reaches here after newer ranges have
            // committed; moving the cursor to its end put the committed point
            // back and - for a range read before a restart - the read head
            // too, and everything read since was archived again. Success, as
            // the Kafka adapter reports for a range below its frontier, so the
            // row is recorded SOURCE_COMMITTED: it is VERIFIED, and its source
            // has committed through its end. Only a point this process
            // confirmed, for this marker's file: the seed can be a previous
            // generation's, and a point confirmed for another file says
            // nothing about this range (see `confirmed_for`). Nothing is
            // deleted for it either; the newer commit already decided that.
            // Proven, not merely not disproven (review of #659): see
            // `ConfirmedFile::proves`.
            let marker_tail_at = continuity::Tail::at(*end_byte, marker_tail.clone());
            if c.committed_byte >= *end_byte
                && c.confirmed_for.as_ref().is_some_and(|file| {
                    file.proves(
                        Path::new(path),
                        c.committed_byte,
                        *marker_inode,
                        marker_content.as_ref(),
                        marker_tail_at.as_ref(),
                        (*marker_file_size).max(*end_byte),
                    )
                })
            {
                tracing::info!(
                    path,
                    end_byte,
                    committed_byte = c.committed_byte,
                    "file commit skipped: the range is superseded by a later committed one, and \
                     committing it would move the cursor back"
                );
                return Ok(());
            }
            c.committed_byte = *end_byte;
            let digest = marker.prefix_digest().and_then(SeededDigest::of);
            c.note_committed_digest(*end_byte, digest);
            c.confirmed_for = crate::continuity::ConfirmedFile::of(
                *marker_inode,
                marker_content.as_ref(),
                marker_tail_at,
            );
            // A commit with no in-process record is recovery after a restart.
            let recovered = generation == continuity::Settled::Unknown;
            if c.read_byte < *end_byte {
                c.read_byte = *end_byte;
            } else if recovered && c.read_byte > *end_byte {
                // A read head ABOVE a recovered commit came from the startup
                // seed - the newest COMMITTED row, which can be the previous
                // generation's when this batch (read after a copytruncate)
                // was only VERIFIED at the crash. Keeping that head, and the
                // longer length it observed, would resume above this range
                // in a file that has since regrown, skipping the bytes in
                // between (review of #564). Restart from this batch's end:
                // a same-generation batch recovered out of order costs a
                // re-read, never a skip. In-process commits keep the head -
                // there it is ahead because later reads are buffered, not
                // because it is stale.
                c.read_byte = *end_byte;
            }
            c.take_up_digest();
            if !self.delete_after_commit {
                c.drop_digests_if_settled();
            }
            if recovered {
                // Whatever its end, a recovered commit judged current
                // describes the file now at the path, and the seed may
                // describe the one it replaced at the same inode (review of
                // #578): kept, the seed's fingerprint made the next read take
                // this file for another replacement and archive its
                // committed prefix again. So the cursor adopts the identity
                // this batch saw.
                //
                // A legacy marker names no inode, and a commit without one
                // passes whatever file is at the path - including one rotated
                // in before recovery ran. So the seed's inode stands, and the
                // next read still sees that rotation (review of #578); only
                // without one does the current file's (review of #564), since
                // dropping it would blind the next read to a later rotation.
                // Nor does a legacy marker name content: the seed's
                // fingerprint of that inode is kept, which can cost a
                // re-read, never a skip. The same holds for the bytes below
                // the position (#620): the tail is this batch's, at its end,
                // or the seed's of that inode for a marker that has none.
                let prior = c.seen.as_ref();
                let inode = (*marker_inode)
                    .or(prior.and_then(|seen| seen.inode))
                    .or(current_inode);
                let kept = prior.filter(|seen| seen.inode == inode);
                c.seen = Some(FileIdentity {
                    inode,
                    file_size: *marker_file_size,
                    mtime: None,
                    ctime: marker_ctime.as_deref().and_then(recorded_ctime),
                    pages: continuity::Pages::new(
                        marker_content
                            .clone()
                            .or_else(|| kept.and_then(|seen| seen.pages.content()))
                            .as_ref(),
                        continuity::Tail::at(*end_byte, marker_tail.clone())
                            .or_else(|| kept.and_then(|seen| seen.pages.tail()))
                            .as_ref(),
                    ),
                });
            }
            tracing::info!(path, end_byte, "file source progress committed");
        } else if read_on {
            tracing::info!(
                path,
                inode = *marker_inode,
                end_byte,
                "committed a batch of a file that was renamed or removed while it was read; the \
                 read position is that of the file now at the path"
            );
        } else {
            tracing::warn!(
                path,
                end_byte,
                "committed batch belongs to a file that was rotated or truncated since it was read; \
                 the archive has it, the read position is left on the current file"
            );
            // No in-process record: recovery, before the first read.
            if generation == continuity::Settled::Unknown && current_inode != *marker_inode {
                self.recovered_of_departed(marker);
            }
        }

        if self.delete_after_commit {
            // Validate file identity before the irreversible delete: if the path
            // now points to a different inode than the batch's marker (rotation
            // / replacement), deleting would destroy an unrelated/newer file.
            //
            // The same goes for a file that was TRUNCATED since the batch was
            // read: the inode is unchanged and the old range ends beyond the
            // new length, so `end_byte >= size` below would hold for a stale
            // commit and delete the new, unarchived content (#558).
            //
            // And for a replacement that reuses the inode and is no shorter
            // (#578): only its first bytes differ from the batch's file.
            // And for a rewrite that kept the first page (#620): only the
            // bytes below the batch's end differ. One test answers all of
            // them, `continuity::proves` (#647, see `DeleteCandidate::proves`),
            // through one descriptor, whose metadata is what the deferred
            // delete (#619) records as the file's state at this commit.
            let digest = marker.prefix_digest().and_then(SeededDigest::of);
            let mut candidate = DeleteCandidate {
                inode: *marker_inode,
                pages: continuity::Pages::new(
                    marker_content.as_ref(),
                    continuity::Tail::at(*end_byte, marker_tail.clone()).as_ref(),
                ),
                end_byte: *end_byte,
                mtime: None,
                ctime: None,
                nlink: None,
                bytes: before_delete::Bytes::new(digest),
                since: Instant::now(),
                told: Vec::new(),
                touched: None,
            };
            let archived = *end_byte;
            let is_symlink = std::fs::symlink_metadata(Path::new(path))
                .is_ok_and(|md| md.file_type().is_symlink());
            // Whether the file's mtime or ctime is not the one the batch
            // READ (see below): said in its own words.
            let mut moved_since_read = false;
            // Closed again before the delete below: a descriptor of ours
            // still open would make the file look held by a writer.
            let verdict = if !still_current {
                None
            } else if is_symlink {
                Some(Compared::Kept(Kept::Symlink))
            } else {
                Some(match continuity::open_regular(Path::new(path)) {
                    Ok(file) => {
                        let md = file.metadata().ok();
                        candidate.mtime = md.as_ref().and_then(|md| md.modified().ok());
                        candidate.ctime = md.as_ref().and_then(ctime_of);
                        candidate.nlink = md.as_ref().and_then(nlink_of);
                        match candidate.compare(&file, true) {
                            // THE BASELINE IS THE READ, not this commit (review
                            // of #689): a same-length rewrite between the two
                            // pages that lands while the batch uploads and
                            // verifies - or while the engine is down, for a
                            // batch recovery commits - would otherwise become
                            // "unchanged" and be deleted unread. The marker's
                            // mtime came from the descriptor the batch read;
                            // an empty one (unknown) proves nothing either.
                            // So did its ctime (#619, v0.10.0), which catches
                            // the same rewrite with the mtime set back; a
                            // marker from before the field has none, and is
                            // judged by the mtime alone, as before.
                            Compared::Unchanged
                                if marker_mtime.is_empty()
                                    || md.as_ref().is_none_or(|md| {
                                        Self::identity_of(md).mtime_text() != *marker_mtime
                                            || marker_ctime
                                                .as_deref()
                                                .and_then(parse_ctime)
                                                .is_some_and(|read| ctime_of(md) != Some(read))
                                    }) =>
                            {
                                // An empty mtime recorded nothing to differ
                                // from: the generic message, not "is not the
                                // one the batch recorded".
                                moved_since_read = !marker_mtime.is_empty();
                                Compared::Kept(Kept::MetadataMoved)
                            }
                            verdict => verdict,
                        }
                    }
                    // A file that can no longer be opened is not the one
                    // read either.
                    Err(_) => Compared::Kept(Kept::Gone),
                })
            };
            // A file whose times moved is kept, and said to be once it was
            // compared, if it can be.
            let verdict = match verdict {
                Some(Compared::Kept(Kept::MetadataMoved)) => {
                    let touched = if moved_since_read {
                        Touched::SinceRead
                    } else {
                        Touched::SinceCommit
                    };
                    candidate.touched = Some(touched);
                    if digest.is_some() {
                        Some(Compared::Unchanged)
                    } else {
                        Some(Compared::Kept(Kept::MetadataMoved))
                    }
                }
                verdict => verdict,
            };
            match verdict {
                // A stale batch that never reached the end of its file: no
                // delete was ever due for it.
                None if *marker_file_size > archived => tracing::debug!(
                    path,
                    archived_bytes = archived,
                    "not deleting {path} for this commit: its batch was read before the file was \
                     rotated or truncated, and did not reach its end"
                ),
                None => self.notify(
                    "stale_commit",
                    tracing::Level::INFO,
                    path,
                    *marker_inode,
                    archived,
                    format!(
                        "not deleting {path} for this commit: its batch was read before the file \
                         was rotated or truncated, so the file at the path now is not the one it \
                         archived; that file is read as usual"
                    ),
                ),
                // Not covered yet: the file is longer than this commit. The
                // usual case for a file still being written, and no decision
                // to delete was due.
                Some(Compared::Kept(Kept::Grew { len })) => tracing::debug!(
                    path,
                    archived_bytes = archived,
                    file_bytes = len,
                    "not deleting {path} yet: {} bytes beyond this commit are still to be archived",
                    len - archived
                ),
                Some(Compared::Kept(why)) => {
                    let (level, mut message) = why.message(path, archived);
                    if let Some(touched) = candidate.touched {
                        message = touched.message(path, archived, false);
                    }
                    self.notify(why.outcome(), level, path, *marker_inode, archived, message);
                }
                Some(Compared::Unchanged) => {
                    // Fully archived - but a file the engine has caught up
                    // with may still be the one a writer is appending to, and
                    // deleting it now sends every later line into an unlinked
                    // inode (#619). It is deleted once it has stayed exactly
                    // like this for the quiet period, and only if no process
                    // has it open then; until then it is kept, and read as
                    // usual.
                    let untouched = candidate.touched.is_none();
                    let is_apart = |inode| self.apart.contains_key(&inode);
                    let is_apart = candidate.inode.is_some_and(is_apart);
                    let cursor = self.cursors.entry(path.clone()).or_default();
                    // The cursor can have left the file since, and come back.
                    cursor.archived_before |= is_apart;
                    cursor.set_delete_candidate(Some(candidate));
                    if !self.delete_quiet.is_zero() && untouched {
                        tracing::debug!(
                            path,
                            archived_bytes = archived,
                            quiet_seconds = self.delete_quiet.as_secs(),
                            "{path} is fully archived; it is deleted once it has stayed \
                             unwritten for the quiet period and no process has it open"
                        );
                    }
                    self.delete_if_quiet(path).await;
                }
            }
        }
        Ok(())
    }

    async fn replay_from_marker(&mut self, marker: &ProgressMarker) -> Result<(), VtopError> {
        let ProgressMarker::File {
            path,
            start_byte,
            end_byte,
            inode: marker_inode,
            file_size: size_when_read,
            content_fingerprint: marker_content,
            tail_fingerprint: marker_tail,
            ..
        } = marker
        else {
            return Err(VtopError::Source(
                "file adapter given non-file marker".into(),
            ));
        };
        // Rewind the read head to the *start* of the uncommitted range so the
        // data is reprocessed. Never moves the committed point forward.
        //
        // The range can only be re-read from the file it was read from. If a
        // rotation or truncation has replaced it since, there is nothing at
        // those offsets to re-read, and rewinding the NEW file there would
        // archive its middle as though it were the lost range. Refuse, so the
        // engine reports that the range will not be re-read (#558) - unless
        // the file it WAS read from can still be reached (#621, below).
        self.expire_rotated();
        let tail_page = marker_tail.as_ref().map(|tail| (*end_byte, tail.len));
        let (current_inode, current_size, current_head, current_tail, unknown) =
            match continuity::look(Path::new(path), tail_page) {
                Ok((md, head, tail)) => (inode_of(&md), md.len(), head, tail, None),
                Err(error) => (None, 0, Vec::new(), Vec::new(), Some(error)),
            };
        let mut refusal = 'refusal: {
            // Not "truncated": nothing was found out about the file.
            if let Some(error) = unknown {
                break 'refusal Some(VtopError::Source(format!(
                    "cannot replay file {path} at byte {start_byte}: it cannot be opened or read \
                     now: {error}"
                )));
            }
            if marker_inode
                .is_some_and(|marker| current_inode.is_some() && current_inode != Some(marker))
            {
                break 'refusal Some(VtopError::Source(format!(
                    "cannot replay file {path}: file identity changed (rotation/replacement)"
                )));
            }
            // The marker records how long the file was when the range was
            // read, and an append-only file only grows. A file now SHORTER
            // than that has been truncated, even when the range starts early
            // enough to fit in what is left: replaying from byte 0 would
            // archive replacement bytes as though they were the range that
            // was lost.
            if *start_byte > current_size || current_size < *size_when_read {
                break 'refusal Some(VtopError::Source(format!(
                    "cannot replay file {path} at byte {start_byte}: file length is \
                     {current_size} (truncated; it was {size_when_read} when this range was \
                     read)"
                )));
            }
            // The same inode and no shorter, but other first bytes: a
            // replacement that reused the inode (#578). Its offsets are not
            // the range's either.
            if let Some(content) = marker_content
                .as_ref()
                .filter(|content| !content.matches_head(&current_head))
            {
                break 'refusal Some(VtopError::Source(format!(
                    "cannot replay file {path}: its first {} bytes are not the ones this \
                     range was read after (replaced at the same inode)",
                    content.len
                )));
            }
            // The same first bytes, but other bytes below where the range
            // ends: rewritten in place, keeping the first page (#620).
            if !continuity::tail_is_current(marker_tail.as_ref(), &current_tail) {
                break 'refusal Some(VtopError::Source(format!(
                    "cannot replay file {path}: the bytes before byte {end_byte} are not the \
                     ones this range was read with (rewritten at the same inode)"
                )));
            }
            // The same bytes in both places, but in a file made after the range
            // was read: those of the range are gone. Not when a descriptor was
            // held on the range's file at that read and still is: its inode was
            // not free since. One that was taken later can be on the new file.
            let read = read_of(marker, path, *start_byte);
            let is_held = self.held.get(path).is_some_and(|held| {
                Some(held.inode) == current_inode && held.was_held_at(read.seen)
            });
            if is_held {
                break 'refusal None;
            }
            let file = continuity::open_regular(Path::new(path));
            match file.and_then(|file| self.new_files.born_after(&file, &read)) {
                Ok(None) => None,
                Ok(Some(_)) => Some(VtopError::Source(format!(
                    "cannot replay file {path}: by its times it was made after this range was \
                     read, and nothing shows that it holds the bytes that were read. If it is a \
                     new file with the inode number of the old one, the range is not in it. If it \
                     is the same file, as after its clock was set back or on overlayfs, the range \
                     can be archived with the rest of it, and `vtopctl audit-coverage` shows \
                     whether it is, or lists it as undecided"
                ))),
                Err(error) => Some(VtopError::Source(format!(
                    "cannot replay file {path} at byte {start_byte}: it cannot be opened or read \
                     now: {error}"
                ))),
            }
        };
        let mut floor = 0;
        if refusal.is_none() {
            match self.replay_floor(path, *start_byte) {
                Ok(byte) => floor = byte,
                Err(error) => {
                    refusal = Some(VtopError::Source(format!(
                        "cannot replay file {path} at byte {start_byte}: it cannot be opened or \
                         read now: {error}"
                    )));
                }
            }
        }
        if let Some(refusal) = refusal {
            // The file at the path is not the range's, but the range's file
            // may still be reachable - through a descriptor kept on it, or
            // under the name it was rotated to - and PROVEN to be the one the
            // range was read from (#621). Otherwise the refusal stands.
            let reread = self.replay_rotated(marker).map_err(|error| {
                VtopError::Source(format!(
                    "cannot replay file {path} at byte {start_byte}: the file it was read from \
                     cannot be read now: {error}"
                ))
            })?;
            if reread {
                tracing::warn!(
                    path,
                    start_byte,
                    "file rotated away since the range was read; the range is re-read from the \
                     file it was read from"
                );
                return Ok(());
            }
            self.note_refused(path, *marker_inode, *start_byte);
            return Err(refusal);
        }
        let c = self.cursors.entry(path.clone()).or_default();
        c.read_byte = (*start_byte).max(floor);
        if floor < c.committed_byte {
            // The next read has to find that out as well, from this position:
            // it then begins at byte 0. A row can say less of the length than
            // its own end does.
            if let Some(seen) = c.seen.as_mut() {
                seen.file_size = seen.file_size.max(c.committed_byte);
            }
        }
        c.set_rewound_for(current_inode.map(|inode| (inode, c.read_byte)));
        c.take_up_digest();
        if !self.delete_after_commit {
            c.drop_digests_if_settled();
        }
        // These bytes will be handed out again, with fresh records.
        c.generations.reissue_from(c.read_byte);
        tracing::warn!(
            path,
            read_byte = c.read_byte,
            "file source rewound for replay"
        );
        Ok(())
    }

    async fn reach_range(&self, start: &ProgressMarker, end: &ProgressMarker) -> Option<Reached> {
        let evidence = Evidence::of(start, end)?;
        let kind = if self.whole_file {
            Kind::WholeFile
        } else {
            Kind::Lines
        };
        let path = evidence.path.clone();
        let held = self.held.get(&path).into_iter().chain(
            self.rotated
                .iter()
                .filter(|rotated| rotated.path == path)
                .map(|rotated| &rotated.held),
        );
        let reached = evidence.reach(
            held.map(|held| (&held.file, held.since)),
            Some(|path: &str, inode: u64| {
                let mut kept = self.names.lock().ok();
                match kept.as_mut().and_then(|names| names.as_mut()) {
                    Some(names) => names.of(path, &self.paths, inode),
                    None => rotated::named(path, &self.paths, inode),
                }
            }),
            kind,
            &self.format,
            &self.new_files,
        );
        Some(match reached {
            Reached::Same(file) => Reached::Same(file.resumed_at(self.resumed.get(&path))),
            other => other,
        })
    }

    /// Where the next read of this marker's file starts - but only when the
    /// cursor is positioned in THAT file. The cursor is per path, so after a
    /// rotation it describes the current file; reporting its position for an
    /// old inode's marker would let recovery treat the old range as handled
    /// (review of #563). An unknown identity on the cursor side answers `None`
    /// too: the caller then keeps the range's own start, the conservative
    /// answer.
    fn read_position(&self, marker: &ProgressMarker) -> Option<i128> {
        let ProgressMarker::File {
            path,
            inode: marker_inode,
            end_byte,
            content_fingerprint: marker_content,
            tail_fingerprint: marker_tail,
            ..
        } = marker
        else {
            return None;
        };
        // A range being re-read from a rotated file (#621) lands where that
        // re-read stands - for a marker of that file's content.
        if let Some(replay) = self
            .rotated
            .iter()
            .filter(|rotated| rotated.path == *path && Some(rotated.held.inode) == *marker_inode)
            .filter(|rotated| {
                marker_content
                    .as_ref()
                    .zip(rotated.held.content.as_ref())
                    .is_none_or(|(marker, held)| held.same_content(marker) != Some(false))
            })
            .find_map(|rotated| rotated.replay)
        {
            return Some(i128::from(replay.read_byte));
        }
        let c = self.cursors.get(path)?;
        let (identity, content) = match c.rewound_for() {
            // A rewind checked the marker against the file it rewound.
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
        // Nor is it this content when the bytes below the range's end are no
        // longer at the path (#620): a rewrite that kept the first page,
        // whose replay was refused for exactly that (review of #632). Read,
        // not compared with the cursor's own tail, which sits at another
        // offset; unreadable answers unknown.
        if let Some(tail) = marker_tail {
            let (_, _, _, below) = Self::probe_with_tail(Path::new(path), *end_byte, Some(tail));
            if !tail.matches_bytes(&below) {
                return None;
            }
        }
        Some(i128::from(c.read_byte))
    }

    /// The cursor's committed byte - only when the cursor is PROVEN to
    /// describe the marker's file (review of #567). Recovery retires a range
    /// as SUPERSEDED, a terminal state, on this answer, so "not proven to be
    /// another file" is not enough:
    ///
    /// - the marker and the cursor (the file it last read, or the restart
    ///   seed's) name the same inode - a legacy marker with none cannot be
    ///   told from any other file that lived at the path;
    /// - both carry a content fingerprint (#578), and they are the same
    ///   content: equal, or - fingerprints of different lengths, which say
    ///   nothing about each other - both match the first bytes of the file now
    ///   at the path, which still has that inode;
    /// - a marker's tail fingerprint (#620) matches the bytes now below its
    ///   end;
    /// - the file is no shorter than the cursor's position, the length the
    ///   cursor saw, or the length the marker's read saw: a truncation since
    ///   (a rewrite in place that kept the first page) makes the committed
    ///   byte another generation's (review of #567);
    /// - and the cursor's OWN tail, where it recorded one, matches the bytes
    ///   now below the cursor's position. Without it, a seed taken before an
    ///   in-place rewrite that kept the inode and the first page would lend
    ///   the old content's committed byte to a range of the new content
    ///   (review of #567).
    fn committed_through(&self, marker: &ProgressMarker) -> Option<i128> {
        let ProgressMarker::File {
            path,
            inode: Some(marker_inode),
            end_byte,
            file_size: marker_size,
            content_fingerprint: Some(marker_content),
            tail_fingerprint: marker_tail,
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
        let seen_content = &seen.pages.content()?;
        if seen_content.same_content(marker_content) == Some(false) {
            return None;
        }
        // The one positive-identity test (`continuity::proves`), shared with
        // the restart seed's choice and the rotated-file re-read (#621):
        // - both first pages must match the file now at the path - equal
        //   fingerprints too, which say nothing about what the file holds NOW;
        // - an append-only file never gets shorter: one now shorter than the
        //   cursor's position, the length the cursor saw, the length the
        //   marker's read saw, or the range's end has been truncated since -
        //   a rewrite in place that can keep the inode and the first page -
        //   and the cursor's committed byte belongs to the content before it
        //   (review of #567, Codex);
        // - the marker's tail, and the cursor's own, must still be where they
        //   were taken.
        let marker_tail = continuity::Tail::at(*end_byte, marker_tail.clone());
        let seen_tail = seen.pages.tail();
        let tails: Vec<&continuity::Tail> = marker_tail.iter().chain(&seen_tail).collect();
        let proven = continuity::proves_at_path(
            Path::new(path),
            &continuity::Identity {
                inode: *marker_inode,
                contents: &[seen_content, marker_content],
                tails: &tails,
                min_len: c
                    .committed_byte
                    .max(seen.file_size)
                    .max(*marker_size)
                    .max(*end_byte),
            },
        );
        proven.then(|| i128::from(c.committed_byte))
    }

    /// Record each range's end as a cut its re-read stops at (#626). Not in
    /// whole-file mode, where a record is a whole file and cannot stop
    /// inside one.
    fn bound_replays(&mut self, ranges: &[ReplayRange]) -> Vec<bool> {
        ranges
            .iter()
            .map(|range| {
                let (
                    ProgressMarker::File {
                        path,
                        inode,
                        start_byte,
                        ..
                    },
                    ProgressMarker::File {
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
                // What was handed out of a file found where it was rotated to
                // is known only from here.
                for rotated in self
                    .rotated
                    .iter_mut()
                    .filter(|rotated| rotated.path == *path && Some(rotated.held.inode) == *inode)
                {
                    rotated.held.read_end = rotated.held.read_end.max(*end_byte);
                }
                if self.whole_file {
                    return false;
                }
                let cuts = self.cuts.entry(path.clone()).or_default();
                cuts.insert(
                    *end_byte,
                    Cut {
                        start: *start_byte,
                        inode: *inode,
                    },
                );
                if cuts.len() > MAX_CUTS_PER_PATH {
                    cuts.pop_first();
                }
                true
            })
            .collect()
    }

    fn source_type(&self) -> SourceType {
        SourceType::File
    }

    fn as_any_mut(&mut self) -> &mut dyn std::any::Any {
        self
    }
}

fn inode_of(md: &std::fs::Metadata) -> Option<u64> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        Some(md.ino())
    }
    #[cfg(not(unix))]
    {
        let _ = md;
        None
    }
}

mod archived;
mod before_delete;
mod follow;
mod replaced;
use archived::{Archived, ByHead, RangeProof};
pub use archived::{LedgerRow, LedgerRows};
pub use replaced::{ReplacedContent, WantedContents};
#[cfg(all(test, unix))]
mod before_delete_tests;
#[cfg(all(test, unix))]
mod follow_tests;
#[cfg(all(test, unix))]
mod lost_tests;
mod missing;
#[cfg(all(test, unix))]
mod pass_as_it_was;
#[cfg(all(test, unix))]
mod pass_tests;
#[cfg(all(test, unix))]
mod replaced_tests;
#[cfg(all(test, unix))]
mod reused_tests;
mod same_bytes;
#[cfg(all(test, unix))]
mod seen_again_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    /// [`super::alias_groups`] of a list.
    fn alias_groups(entries: &[(String, Option<(u64, u64)>)]) -> Vec<((u64, u64), Vec<String>)> {
        super::alias_groups(entries.iter().map(|(path, id)| (path.as_str(), *id)))
    }

    /// [`super::alias_groups_to_warn`] of a list.
    fn alias_groups_to_warn(
        warned: &mut HashMap<(u64, u64), BTreeSet<String>>,
        groups: Vec<((u64, u64), Vec<String>)>,
        identities: &[(String, Option<(u64, u64)>)],
    ) -> Vec<Vec<String>> {
        super::alias_groups_to_warn(warned, groups, identities.iter().map(|(_, id)| *id))
    }

    fn write_log(lines: &[&str]) -> tempfile::NamedTempFile {
        let mut f = tempfile::NamedTempFile::new().unwrap();
        for l in lines {
            writeln!(f, "{l}").unwrap();
        }
        f.flush().unwrap();
        f
    }

    /// How many `delete_after_commit` decisions with `outcome` were counted.
    /// The registry is process-wide, so tests compare before and after.
    fn decisions(outcome: &str) -> u64 {
        vtop_core::telemetry::init()
            .expect("metrics register")
            .file_delete_decisions_total
            .with_label_values(&[outcome])
            .get()
    }

    /// Every outcome a delete decision is counted under is one the metric
    /// documents (#619): the kept reasons, and those `settle_delete`,
    /// `commit_progress`, discovery and the unlink count by name.
    #[test]
    fn every_delete_outcome_is_a_documented_label() {
        let kept = [
            Kept::Grew { len: 1 },
            Kept::Shrank { len: 0 },
            Kept::OtherFile { inode: None },
            Kept::Rewritten,
            Kept::Unprovable,
            Kept::MetadataMoved,
            Kept::LinksChanged { then: 2, now: 1 },
            Kept::Gone,
            Kept::Symlink,
            Kept::OtherBytes,
            Kept::NoDigest,
        ];
        let named = [
            "deleted",
            "open",
            "no_open_check",
            "rename_refused",
            "failed",
            "stale_commit",
            "leftover_archived",
            "opened_at_unlink",
            "metadata_changed",
            "deleted_unchecked",
        ];
        for outcome in kept.iter().map(Kept::outcome).chain(named) {
            assert!(
                vtop_core::telemetry::FILE_DELETE_OUTCOMES.contains(&outcome),
                "{outcome} is counted but not in telemetry::FILE_DELETE_OUTCOMES"
            );
        }
    }

    /// `deleted_unchecked` is a warning the first time in a process and
    /// information after (#619): a directory of thousands of files under
    /// the opt-in must not log thousands of warnings.
    #[test]
    fn the_unchecked_delete_warns_once_then_informs() {
        let warned = std::sync::atomic::AtomicBool::new(false);
        assert_eq!(warn_once(&warned), tracing::Level::WARN);
        assert_eq!(warn_once(&warned), tracing::Level::INFO);
        assert_eq!(warn_once(&warned), tracing::Level::INFO);
    }

    /// Whether a delete decision said `needle` to the operator (#619).
    fn notice(fs: &FileSource, needle: &str) -> bool {
        fs.notices.iter().any(|n| n.contains(needle))
    }

    pub(super) fn src(path: &str) -> DiscoveredSource {
        DiscoveredSource {
            source_type: SourceType::File,
            source_name: path.to_string(),
            format: TelemetryFormat::Raw,
        }
    }

    /// An unchanged, fully-read file is not opened again (#100), and a file
    /// that starts changing again is picked up on the very NEXT cycle.
    ///
    /// The second half is the important one. A naive "back off sources that
    /// returned nothing" heuristic was tried for Kafka and reverted in #99: it
    /// shrank the poll window of a quiet source, which made the source less
    /// able to return data, which lengthened the quiet streak — a starvation
    /// trap measured at 48x. This skip cannot do that, because the stat is a
    /// reliable emptiness check rather than a probabilistic one and it runs at
    /// full strength every cycle. This test is that claim, executed.
    /// Two globs matching the same file discover it once (#376).
    ///
    /// Both discoveries carried the same `source_name`, so both jobs
    /// snapshotted the same starting offset and both outcomes routed into the
    /// same pending buffer — the records were read twice, acknowledged twice
    /// and archived twice, from a configuration nothing warns about and that
    /// the shipped example already resembles.
    ///
    /// The spellings here are not decoration. `glob` returns each pattern's
    /// match verbatim, so `logs/./app.log` and `logs/app.log` are two strings
    /// for one path, and a set over the rendered names lets the second
    /// through. Probed before this test was written rather than assumed.
    #[tokio::test]
    async fn one_file_spelled_two_ways_is_discovered_once() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join("logs")).unwrap();
        std::fs::write(dir.path().join("logs/app.log"), "one\ntwo\n").unwrap();
        // Matched by only one pattern, so this test also pins that
        // deduplication does not swallow distinct sources.
        std::fs::write(dir.path().join("logs/other.log"), "three\n").unwrap();
        let base = dir.path().display().to_string();

        let source = FileSource::new(
            vec![format!("{base}/logs/*.log"), format!("{base}/logs/./app*")],
            TelemetryFormat::Raw,
            false,
        );

        let found: Vec<String> = source
            .discover_sources()
            .await
            .expect("a readable directory discovers")
            .into_iter()
            .map(|s| s.source_name)
            .collect();

        assert_eq!(
            found.len(),
            2,
            "one file spelled two ways is still ONE file — more than that means it is \
             read, acknowledged and archived once per spelling: {found:?}"
        );
        assert_eq!(
            found[0],
            format!("{base}/logs/app.log"),
            "and the surviving name must be the FIRST spelling matched, because it is the \
             cursor key: rewriting it would reset the cursor and re-archive the file"
        );
        assert!(
            found[1].ends_with("other.log"),
            "the file only one pattern matched must still be there: {found:?}"
        );
    }

    /// The name that survives is the one first matched, even when it is not
    /// the canonical spelling of the file (#376).
    ///
    /// This is the half that is easy to get wrong in the tempting direction:
    /// having canonicalised for the KEY, canonicalising the NAME as well looks
    /// tidier and is destructive. `source_name` is the cursor key in
    /// `self.cursors` and the identity in every log line, so rewriting it on
    /// an existing deployment resets that cursor, and the file is read from
    /// the beginning and archived again — which is the very defect this issue
    /// is about, reintroduced by its own fix.
    ///
    /// The non-canonical spelling is listed FIRST on purpose. With the
    /// canonical one first the assertion holds either way and the test proves
    /// nothing, which is how it was written the first time.
    #[tokio::test]
    async fn the_first_spelling_matched_is_the_name_that_survives() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join("logs")).unwrap();
        std::fs::write(dir.path().join("logs/app.log"), "one\n").unwrap();
        let base = dir.path().display().to_string();

        let found: Vec<String> = FileSource::new(
            vec![format!("{base}/logs/./app*"), format!("{base}/logs/*.log")],
            TelemetryFormat::Raw,
            false,
        )
        .discover_sources()
        .await
        .expect("a readable directory discovers")
        .into_iter()
        .map(|s| s.source_name)
        .collect();

        assert_eq!(found.len(), 1, "still one file: {found:?}");
        assert_eq!(
            found[0],
            format!("{base}/logs/./app.log"),
            "the name must be the spelling that was matched first, not the canonical \
             form: it is the cursor key, and changing it re-reads and re-archives a file \
             the engine had already committed"
        );
    }

    /// A leading `./` is the spelling `PathBuf` does not normalise away, and
    /// is therefore the whole reason `without_dot_components` exists (#376).
    ///
    /// Tested directly rather than through discovery, because discovery runs
    /// on absolute paths from a temporary directory, where every `.` is
    /// interior and `PathBuf` equality alone would have passed. A helper whose
    /// only test is satisfied by not having the helper is not tested.
    #[test]
    fn a_leading_dot_is_the_spelling_path_equality_keeps() {
        use std::path::PathBuf;

        assert_eq!(
            PathBuf::from("a/./b.log"),
            PathBuf::from("a/b.log"),
            "an interior `.` is already ignored by PathBuf; this is the baseline the \
             helper is measured against"
        );
        assert_ne!(
            PathBuf::from("./a/b.log"),
            PathBuf::from("a/b.log"),
            "a LEADING `.` is not, which is the gap"
        );
        assert_eq!(
            without_dot_components(std::path::Path::new("./a/b.log")),
            without_dot_components(std::path::Path::new("a/b.log")),
            "and closing it is this function's entire job"
        );
        assert_eq!(
            without_dot_components(std::path::Path::new("a/../a/b.log")),
            PathBuf::from("a/../a/b.log"),
            "`..` is left exactly as it was: resolving it lexically is wrong through a \
             symlink, and merging two real sources loses data"
        );
    }

    /// A symlink and its target are TWO sources, and `..` does not merge —
    /// both on purpose (#376), and the first now by ruling (#378).
    ///
    /// This pins a deliberate non-behaviour, which is worth a test precisely
    /// because it looks like an oversight. Deduplicating by inode would merge
    /// them, and `canonicalize` makes it a one-liner — but it is not a
    /// spelling question, it is "are two directory entries for one inode one
    /// source or two", and a merge needs a cursor identity that survives
    /// `delete_after_commit` removing one of the aliases. There is no safe
    /// one: with the symlink deduplicated and deleted, the next discovery
    /// surfaces the target under a different `source_name`, finds no cursor,
    /// and re-reads the file from zero (#376 re-entered through its own fix);
    /// keyed by inode instead, a freed inode reused by a new file inherits
    /// the old cursor and skips that file's opening records. So: two sources,
    /// named once by the alias warning, and no knob.
    ///
    /// `..` is left for the same reason from the other side: `a/link/../b` is
    /// not `a/b` when `link` is a symlink, so collapsing it lexically could
    /// merge two REAL sources. A duplicate costs storage; a merge costs data.
    #[tokio::test]
    async fn aliases_are_not_merged_and_that_is_deliberate() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join("logs")).unwrap();
        std::fs::write(dir.path().join("logs/real.log"), "one\n").unwrap();
        std::os::unix::fs::symlink(
            dir.path().join("logs/real.log"),
            dir.path().join("logs/link.log"),
        )
        .unwrap();
        let base = dir.path().display().to_string();

        let symlinked: Vec<String> = FileSource::new(
            vec![format!("{base}/logs/real*"), format!("{base}/logs/link*")],
            TelemetryFormat::Raw,
            false,
        )
        .discover_sources()
        .await
        .expect("a readable directory discovers")
        .into_iter()
        .map(|s| s.source_name)
        .collect();
        assert_eq!(
            symlinked.len(),
            2,
            "a symlink and its target are two directory entries and two sources by ruling \
             (#378): no cursor identity survives an alias being removed: {symlinked:?}"
        );

        let traversed: Vec<String> = FileSource::new(
            vec![
                format!("{base}/logs/real*"),
                format!("{base}/logs/../logs/real*"),
            ],
            TelemetryFormat::Raw,
            false,
        )
        .discover_sources()
        .await
        .expect("a readable directory discovers")
        .into_iter()
        .map(|s| s.source_name)
        .collect();
        assert_eq!(
            traversed.len(),
            2,
            "`..` is not collapsed: resolving it lexically is wrong through a symlink, \
             and merging two real sources loses data where a duplicate only costs \
             storage: {traversed:?}"
        );
    }

    /// The alias DETECTION for #378: two directory entries for one inode are
    /// two sources by ruling, and they must be named, because silent
    /// double-archiving is the wrong way to do even the right thing.
    #[test]
    fn two_entries_for_one_inode_are_grouped_and_distinct_files_are_not() {
        let dir = tempfile::tempdir().unwrap();
        let real = dir.path().join("real.log");
        std::fs::write(&real, "one\n").unwrap();
        let link = dir.path().join("link.log");
        std::os::unix::fs::symlink(&real, &link).unwrap();
        let hard = dir.path().join("hard.log");
        std::fs::hard_link(&real, &hard).unwrap();
        let other = dir.path().join("other.log");
        std::fs::write(&other, "two\n").unwrap();

        let entries: Vec<(String, Option<(u64, u64)>)> = [&real, &link, &hard, &other]
            .iter()
            .map(|p| {
                let md = std::fs::metadata(p).unwrap();
                (p.display().to_string(), dev_ino(&md))
            })
            .collect();

        let groups = alias_groups(&entries);
        assert_eq!(
            groups.len(),
            1,
            "the symlink, the hard link and the target are ONE file three \
             ways; the distinct file must not join them: {groups:?}"
        );
        assert_eq!(
            groups[0].1,
            vec![
                real.display().to_string(),
                link.display().to_string(),
                hard.display().to_string()
            ],
            "the group carries every spelling, in first-seen order, because \
             the warning is only useful if it names what to go look at"
        );
    }

    /// Several groups at once, their names in turn: each group is in the place
    /// of its first name, with its names in the order they were found.
    #[test]
    fn alias_groups_are_in_the_order_they_were_first_seen() {
        let entries: Vec<(String, Option<(u64, u64)>)> = [
            ("one", Some((1, 9))),
            ("two", Some((1, 3))),
            ("alone", Some((1, 5))),
            ("unknown", None),
            ("two-b", Some((1, 3))),
            ("other-device", Some((2, 9))),
            ("one-b", Some((1, 9))),
            ("two-c", Some((1, 3))),
        ]
        .map(|(path, id)| (path.to_owned(), id))
        .to_vec();
        assert_eq!(
            alias_groups(&entries),
            [
                ((1, 9), ["one", "one-b"].map(str::to_owned).to_vec()),
                (
                    (1, 3),
                    ["two", "two-b", "two-c"].map(str::to_owned).to_vec()
                ),
            ]
        );
    }

    /// What discovery lists over a tree with every kind of second name: the
    /// same file under two patterns and two spellings (once, by its first), a
    /// hard link and a symlink (sources of their own, named as aliases), and
    /// a directory whose name matches (nothing).
    #[tokio::test]
    async fn discovery_lists_files_in_pattern_order_and_names_their_aliases() {
        let dir = tempfile::tempdir().unwrap();
        let at = |name: &str| format!("{}/{name}", dir.path().display());
        for name in ["logs/z.log", "more"] {
            std::fs::create_dir_all(at(name)).unwrap();
        }
        for name in ["logs/a.log", "logs/b.log", "logs/c.log", "more/w.log"] {
            std::fs::write(at(name), name).unwrap();
        }
        std::fs::hard_link(at("logs/a.log"), at("logs/d.log")).unwrap();
        std::os::unix::fs::symlink(at("logs/b.log"), at("logs/e.log")).unwrap();
        std::fs::hard_link(at("logs/c.log"), at("more/x.log")).unwrap();
        let patterns = ["logs/./b*", "logs/*.log", "more/*.log", "logs/a*"].map(at);
        let fs = FileSource::new(patterns.to_vec(), TelemetryFormat::Raw, false);

        for _ in 0..2 {
            let found = fs.discover_sources().await.unwrap();
            let found: Vec<String> = found.into_iter().map(|s| s.source_name).collect();
            let expected = [
                "logs/./b.log",
                "logs/a.log",
                "logs/c.log",
                "logs/d.log",
                "logs/e.log",
                "more/w.log",
                "more/x.log",
            ];
            assert_eq!(found, expected.map(at));

            let id = |name: &str| dev_ino(&std::fs::metadata(at(name)).unwrap()).unwrap();
            let aliases = [
                ("logs/a.log", ["logs/a.log", "logs/d.log"]),
                ("logs/b.log", ["logs/./b.log", "logs/e.log"]),
                ("logs/c.log", ["logs/c.log", "more/x.log"]),
            ];
            let aliases: HashMap<_, BTreeSet<String>> = aliases
                .into_iter()
                .map(|(file, names)| (id(file), names.map(at).into()))
                .collect();
            assert_eq!(*fs.warned_aliases.lock().unwrap(), aliases);
        }

        // A file that is gone under all its names is forgotten, and only it.
        for name in ["logs/c.log", "more/x.log"] {
            std::fs::remove_file(at(name)).unwrap();
        }
        assert_eq!(fs.discover_sources().await.unwrap().len(), 5);
        assert_eq!(fs.warned_aliases.lock().unwrap().len(), 2);
    }

    /// An entry whose identity is unknown must never alias with another
    /// unknown: a false alias warning teaches operators to ignore true ones.
    #[test]
    fn unknown_identities_never_group() {
        let entries: Vec<(String, Option<(u64, u64)>)> = vec![
            ("a.log".into(), None),
            ("b.log".into(), None),
            ("c.log".into(), Some((1, 42))),
        ];
        assert!(
            alias_groups(&entries).is_empty(),
            "two unknowns are not evidence of one file, and one known entry \
             alone has nothing to alias with"
        );
    }

    /// REGRESSION (#388's own warning): the suppression was keyed on bare
    /// (device, inode), so a group that gained a hard link in a later cycle
    /// stayed suppressed — the one path an operator most needed to go look
    /// at was exactly the one never named.
    #[test]
    fn a_link_added_to_an_already_warned_group_warns_again_naming_the_new_path() {
        let mut warned = HashMap::new();
        let two = vec![
            ("real.log".to_string(), Some((1, 42))),
            ("link.log".to_string(), Some((1, 42))),
        ];
        assert_eq!(
            alias_groups_to_warn(&mut warned, alias_groups(&two), &two),
            vec![vec!["real.log".to_string(), "link.log".to_string()]],
            "the first sighting of a group warns, naming every spelling"
        );

        let three = vec![
            ("real.log".to_string(), Some((1, 42))),
            ("link.log".to_string(), Some((1, 42))),
            ("hard.log".to_string(), Some((1, 42))),
        ];
        assert_eq!(
            alias_groups_to_warn(&mut warned, alias_groups(&three), &three),
            vec![vec![
                "real.log".to_string(),
                "link.log".to_string(),
                "hard.log".to_string()
            ]],
            "a group that gained a spelling must warn again and name ALL of it: the old \
             line never said hard.log, and a warning that does not name what to go look \
             at has stopped being useful"
        );
    }

    /// The half #388 already promised, re-pinned across the rekeying: the
    /// duplication is either intended or a config surprise, and both deserve
    /// exactly one line per process, not one per discovery cycle.
    #[test]
    fn an_unchanged_persistent_alias_group_still_warns_exactly_once() {
        let mut warned = HashMap::new();
        let identities = vec![
            ("real.log".to_string(), Some((1, 42))),
            ("link.log".to_string(), Some((1, 42))),
        ];
        assert_eq!(
            alias_groups_to_warn(&mut warned, alias_groups(&identities), &identities).len(),
            1,
            "the first sighting warns"
        );
        for _ in 0..3 {
            assert!(
                alias_groups_to_warn(&mut warned, alias_groups(&identities), &identities)
                    .is_empty(),
                "an unchanged persistent link is one line per process: a warning that \
                 repeats every cycle trains operators to stop reading it"
            );
        }

        // Same spellings, different first-seen order — a comparison over the
        // ordered group would call this a change, which is why the stored
        // composition is a set.
        let reordered = vec![
            ("link.log".to_string(), Some((1, 42))),
            ("real.log".to_string(), Some((1, 42))),
        ];
        assert!(
            alias_groups_to_warn(&mut warned, alias_groups(&reordered), &reordered).is_empty(),
            "an ordering difference between passes is not a new spelling and must not \
             masquerade as one"
        );
    }

    /// REGRESSION (#388's own warning): once `delete_after_commit` freed an
    /// inode, an unrelated new file reusing the number inherited the dead
    /// group's suppression forever — and inode reuse after unlink is
    /// immediate on Linux (#132 CI).
    #[test]
    fn an_inode_reused_by_a_new_group_is_not_suppressed_by_its_dead_predecessor() {
        let mut warned = HashMap::new();
        let old = vec![
            ("old.log".to_string(), Some((1, 42))),
            ("old-link.log".to_string(), Some((1, 42))),
        ];
        assert_eq!(
            alias_groups_to_warn(&mut warned, alias_groups(&old), &old).len(),
            1,
            "the doomed group warns while it lives"
        );

        // delete_after_commit removed every spelling of the group, while an
        // unrelated file keeps the pass non-empty: a pass that saw something
        // and not this identity must evict its entry. (A pass that saw
        // NOTHING proves nothing — that case is pinned separately below.)
        let gone = vec![("other.log".to_string(), Some((1, 99)))];
        assert!(
            alias_groups_to_warn(&mut warned, alias_groups(&gone), &gone).is_empty(),
            "a pass with no alias groups warns about nothing"
        );
        assert!(
            warned.is_empty(),
            "a dead group must not squat in the map: whatever reuses its inode is a \
             different file, and the map would otherwise grow with every \
             delete-and-recreate cycle"
        );

        let new = vec![
            ("new.log".to_string(), Some((1, 42))),
            ("new-link.log".to_string(), Some((1, 42))),
        ];
        assert_eq!(
            alias_groups_to_warn(&mut warned, alias_groups(&new), &new),
            vec![vec!["new.log".to_string(), "new-link.log".to_string()]],
            "an inode number is not an identity across a delete: this group has never \
             been named, and inheriting the predecessor's suppression would silence it \
             forever"
        );
    }

    /// One spelling failing a stat for one pass (raced rotation, transient
    /// EACCES) must not turn into warning noise when it returns. The retain
    /// runs over the FULL identities list, not just the grouped entries, so
    /// the surviving spelling keeps the entry alive.
    #[test]
    fn a_transiently_missing_spelling_does_not_reset_the_warning() {
        let mut warned = HashMap::new();
        let full = vec![
            ("real.log".to_string(), Some((1, 42))),
            ("link.log".to_string(), Some((1, 42))),
        ];
        assert_eq!(
            alias_groups_to_warn(&mut warned, alias_groups(&full), &full).len(),
            1,
            "the first sighting warns"
        );

        let one_missing = vec![("real.log".to_string(), Some((1, 42)))];
        assert!(
            alias_groups_to_warn(&mut warned, alias_groups(&one_missing), &one_missing).is_empty(),
            "a single surviving spelling is not an alias group"
        );

        assert!(
            alias_groups_to_warn(&mut warned, alias_groups(&full), &full).is_empty(),
            "the returned spelling re-forms the exact composition the one line already \
             named: re-warning here would make every transient stat failure a source of \
             noise, which is how warnings get ignored"
        );

        // The same blip on a THREE-spelling group: the survivors still form
        // a group, so a stored-set equality check would warn twice — once
        // when the spelling blinked out, again when it returned. Growth is
        // the only trigger, so the blip costs zero lines.
        let trio = vec![
            ("a.log".to_string(), Some((1, 7))),
            ("b.log".to_string(), Some((1, 7))),
            ("c.log".to_string(), Some((1, 7))),
        ];
        assert_eq!(
            alias_groups_to_warn(&mut warned, alias_groups(&trio), &trio).len(),
            1,
            "the first sighting of the trio warns"
        );
        let blip = vec![
            ("a.log".to_string(), Some((1, 7))),
            ("c.log".to_string(), Some((1, 7))),
        ];
        assert!(
            alias_groups_to_warn(&mut warned, alias_groups(&blip), &blip).is_empty(),
            "two survivors of a three-spelling group are still a group, but every \
             spelling was already named: a shrink is not new information"
        );
        assert!(
            alias_groups_to_warn(&mut warned, alias_groups(&trio), &trio).is_empty(),
            "the restored spelling was named by the original line: one stat blip must \
             cost zero warning lines, not two"
        );
    }

    /// An unmounted directory or a burst of stat failures makes one pass
    /// discover nothing, and that pass looks exactly like a mass delete.
    /// Forgetting on it would turn recovery into a re-warn of every group
    /// the process already named.
    #[test]
    fn an_empty_discovery_pass_does_not_forget_what_was_warned() {
        let mut warned = HashMap::new();
        let group = vec![
            ("real.log".to_string(), Some((1, 42))),
            ("link.log".to_string(), Some((1, 42))),
        ];
        assert_eq!(
            alias_groups_to_warn(&mut warned, alias_groups(&group), &group).len(),
            1,
            "the first sighting warns"
        );

        let outage: Vec<(String, Option<(u64, u64)>)> = Vec::new();
        assert!(
            alias_groups_to_warn(&mut warned, alias_groups(&outage), &outage).is_empty(),
            "a pass that saw nothing warns about nothing"
        );
        assert!(
            !warned.is_empty(),
            "a pass that discovered nothing proves nothing: eviction on it would make \
             every outage end in a burst of re-warns for groups already named"
        );

        assert!(
            alias_groups_to_warn(&mut warned, alias_groups(&group), &group).is_empty(),
            "the group that rode out the outage was already named: recovery must not \
             repeat it"
        );
    }

    #[tokio::test]
    async fn an_unchanged_file_is_skipped_and_a_changed_one_is_read_at_once() {
        let f = write_log(&["a", "b"]);
        let path = f.path().to_string_lossy().into_owned();
        let mut fs = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, false);

        let first = fs
            .read_batch_candidates(&src(&path), 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        assert_eq!(first[0].records.len(), 2, "the first cycle reads the file");

        // Nothing has changed, and the cursor is at EOF: the second cycle must
        // decide that without opening the file.
        assert!(
            FileSource::can_skip(
                fs.cursors.get(&path).unwrap(),
                &FileSource::stat_identity(&path).unwrap()
            ),
            "an unchanged, fully-read file is exactly the case worth skipping"
        );
        let second = fs
            .read_batch_candidates(&src(&path), 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        assert!(
            second[0].records.is_empty(),
            "a skipped cycle yields nothing, like the read it stands in for"
        );

        // Append, and the skip must stop applying immediately — no streak to
        // work off, no window to widen back.
        {
            use std::io::Write as _;
            let mut fh = std::fs::OpenOptions::new()
                .append(true)
                .open(&path)
                .unwrap();
            writeln!(fh, "c").unwrap();
            fh.sync_all().unwrap();
        }
        assert!(
            !FileSource::can_skip(
                fs.cursors.get(&path).unwrap(),
                &FileSource::stat_identity(&path).unwrap()
            ),
            "an appended file must never be skippable: this is the anti-starvation \
             property the Kafka backoff in #99 could not offer"
        );
        let third = fs
            .read_batch_candidates(&src(&path), 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        assert_eq!(
            third[0].records,
            vec![b"c".to_vec()],
            "the appended record is read on the very next cycle, not after a backoff"
        );
    }

    /// A file whose mtime the filesystem cannot report is never skipped
    /// (#411): the identity records none there, and letting none match none
    /// would skip an in-place rewrite that preserved inode and
    /// size — indefinitely, on exactly the filesystems that give the check
    /// the least to work with. Unknown must fall through to a real read.
    /// Review of #753: sources may span filesystems, and an inode number is
    /// unique only within one. A source on another device that happens to
    /// carry the deleted file's inode number is not a surviving link, so the
    /// "archived from there; nothing to do" assurance must not name it. The
    /// same number on the same device is.
    #[test]
    fn a_source_on_another_device_with_the_same_inode_is_not_a_surviving_link() {
        let seen = |inode| FileCursor {
            seen: Some(FileIdentity {
                inode: Some(inode),
                file_size: 0,
                mtime: None,
                ctime: None,
                pages: continuity::Pages::default(),
            }),
            ..FileCursor::default()
        };
        let mut cursors = HashMap::new();
        cursors.insert("/a/deleted.log".to_string(), seen(42));
        cursors.insert("/b/other-device.log".to_string(), seen(42));
        // The deleted file is (device 1, inode 42); the other source stats
        // to inode 42 on device 2.
        let stat = |p: &str| match p {
            "/b/other-device.log" => Some((2, 42)),
            "/c/link.log" => Some((1, 42)),
            _ => None,
        };
        assert_eq!(
            source_naming_the_same_file(&cursors, "/a/deleted.log", Some(42), Some((1, 42)), stat),
            None,
            "an inode number on another device is another file"
        );
        cursors.insert("/c/link.log".to_string(), seen(42));
        assert_eq!(
            source_naming_the_same_file(&cursors, "/a/deleted.log", Some(42), Some((1, 42)), stat),
            Some("/c/link.log".to_string()),
            "the same (device, inode) is a surviving link"
        );
        assert_eq!(
            source_naming_the_same_file(&cursors, "/a/deleted.log", Some(42), None, stat),
            None,
            "with no identity from the descriptor, nothing is claimed"
        );
    }

    /// #736: the engine keeps a cursor for every file it has ever matched, in
    /// a table whose empty places are as large. What each keeps on the heap
    /// is measured in `tests/cursor_memory.rs`.
    #[cfg(target_pointer_width = "64")]
    #[test]
    fn a_cursor_is_small() {
        let size = std::mem::size_of::<FileCursor>();
        assert!(size <= 456, "a cursor is {size} bytes, at most 456");
    }

    /// #736: the box is there only while something is in it.
    #[test]
    fn a_cursor_has_a_box_only_for_what_is_in_it() {
        let mut cursor = FileCursor::default();
        cursor.set_rewound_for(None);
        cursor.set_delete_candidate(None);
        cursor.set_handed_on(false);
        assert!(cursor.rare.is_none(), "nothing was set");
        assert!(cursor.delete_candidate_mut().is_none());

        let candidate = DeleteCandidate {
            inode: Some(7),
            pages: continuity::Pages::default(),
            end_byte: 8,
            mtime: None,
            ctime: None,
            nlink: None,
            bytes: before_delete::Bytes::new(None),
            since: Instant::now(),
            told: Vec::new(),
            touched: None,
        };
        cursor.set_handed_on(true);
        cursor.set_rewound_for(Some((7, 3)));
        cursor.set_delete_candidate(Some(candidate));
        cursor.delete_candidate_mut().unwrap().told.push("open");
        assert!(cursor.handed_on());
        assert_eq!(cursor.rewound_for(), Some((7, 3)));
        assert_eq!(cursor.delete_candidate().unwrap().told, ["open"]);

        // Each is let go without the others.
        cursor.set_handed_on(false);
        assert!(!cursor.handed_on());
        assert_eq!(cursor.rewound_for(), Some((7, 3)));
        cursor.set_delete_candidate(None);
        assert!(cursor.delete_candidate().is_none());
        assert_eq!(cursor.rewound_for(), Some((7, 3)));
        cursor.set_rewound_for(None);
        assert!(cursor.rare.is_none(), "nothing is left in it");
    }

    /// #736: a cursor keeps the times as instants. The marker must still hold
    /// the very text it held when the cursor kept that, and two times are the
    /// same instant exactly when they are the same text.
    #[cfg(unix)]
    #[test]
    fn a_marker_has_the_text_of_the_times_it_always_had() {
        fn text(at: impl Into<chrono::DateTime<chrono::Utc>>) -> String {
            at.into().to_rfc3339()
        }
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("app.log");
        std::fs::write(&path, "one\n").unwrap();
        let file = std::fs::File::options().write(true).open(&path).unwrap();
        let day = 86_400;
        let mut seen: Vec<(FileIdentity, String)> = Vec::new();
        for seconds in [0, 1, 59, day, 366 * day, 1_766_448_000, 2_147_483_648] {
            for nanos in [0, 1, 1_000, 1_000_000, 120_000_000, 999_999_999] {
                for before_1970 in [false, true] {
                    let apart = Duration::new(seconds, nanos);
                    let at = if before_1970 {
                        SystemTime::UNIX_EPOCH - apart
                    } else {
                        SystemTime::UNIX_EPOCH + apart
                    };
                    file.set_modified(at).unwrap();
                    let md = std::fs::metadata(&path).unwrap();
                    let (secs, nanos) = ctime_of(&md).unwrap();
                    let changed = SystemTime::UNIX_EPOCH
                        + Duration::new(secs as u64, u32::try_from(nanos).unwrap());
                    let identity = FileSource::identity_of(&md);
                    // As the filesystem keeps it, which may be coarser.
                    let mtime = text(md.modified().unwrap());
                    let ProgressMarker::File {
                        mtime: recorded,
                        ctime,
                        ..
                    } = FileSource::marker_from("/a", &identity, 0, 4, None)
                    else {
                        unreachable!("a file's marker");
                    };
                    assert_eq!(recorded, mtime);
                    assert_eq!(ctime, Some(text(changed)));
                    assert_eq!(
                        ctime.as_deref().and_then(parse_ctime),
                        ctime_of(&md),
                        "the ctime reads back as the same instant"
                    );
                    seen.push((identity, mtime));
                }
            }
        }
        for (a, a_text) in &seen {
            for (b, b_text) in &seen {
                assert_eq!(a.mtime == b.mtime, a_text == b_text, "{a_text} {b_text}");
            }
        }
        let unknown = FileIdentity {
            mtime: None,
            ctime: None,
            ..seen[0].0.clone()
        };
        let ProgressMarker::File { mtime, ctime, .. } =
            FileSource::marker_from("/a", &unknown, 0, 4, None)
        else {
            unreachable!("a file's marker");
        };
        assert_eq!((mtime.as_str(), ctime), ("", None), "unknown stays unknown");
    }

    /// #736: a seeded cursor keeps the row's two digests as bytes, and proves
    /// the file against the very digest the row recorded.
    #[test]
    fn a_seeded_digest_is_the_one_the_row_recorded() {
        let mut chain = PrefixChain::new();
        for n in 0..10_000u32 {
            chain.update(&n.wrapping_mul(2_654_435_761).to_le_bytes());
            let recorded = chain.digest();
            let seeded = SeededDigest::of(&recorded).expect("a digest this build wrote");
            assert_eq!(seeded.recorded(), recorded);
        }
        let good = chain.digest();
        for bad in [
            PrefixDigest {
                block: PREFIX_BLOCK * 2,
                ..good.clone()
            },
            PrefixDigest {
                chain: good.chain.to_uppercase(),
                ..good.clone()
            },
            PrefixDigest {
                sha256: good.sha256[..62].to_string(),
                ..good.clone()
            },
        ] {
            assert_eq!(SeededDigest::of(&bad), None, "{bad:?}");
        }
    }

    #[test]
    fn a_file_whose_mtime_cannot_be_read_is_never_skipped() {
        let identity = FileIdentity {
            inode: Some(42),
            file_size: 7,
            mtime: None,
            ctime: None,
            pages: continuity::Pages::default(),
        };
        let cursor = FileCursor {
            read_byte: 7,
            committed_byte: 7,
            seen: Some(identity.clone()),
            ..FileCursor::default()
        };
        assert!(
            !FileSource::can_skip(&cursor, &identity),
            "inode and size agree and the cursor is caught up, but an unknown \
             mtime is not evidence the content is unchanged"
        );
    }

    /// A file this cursor has never observed is read, never skipped. Skipping
    /// on an assumption would lose a file's entire contents the first time it
    /// appeared already-quiet — which is exactly what rotated history looks
    /// like when the engine starts.
    #[tokio::test]
    async fn a_file_never_seen_before_is_never_skipped() {
        let f = write_log(&["x"]);
        let path = f.path().to_string_lossy().into_owned();
        let cursor = FileCursor::default();
        assert!(
            !FileSource::can_skip(&cursor, &FileSource::stat_identity(&path).unwrap()),
            "no prior observation means no basis to skip"
        );
    }

    #[tokio::test]
    async fn reads_lines_and_tracks_offset() {
        let f = write_log(&["a", "b", "c"]);
        let path = f.path().to_string_lossy().into_owned();
        let mut fs = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, false);
        let reads = fs
            .read_batch_candidates(&src(&path), 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        // A file is a single committable unit, so the Vec is always length 1;
        // assert it rather than indexing blind, so a regression that returns 0
        // or 2 fails here instead of panicking on the index.
        assert_eq!(reads.len(), 1);
        let r = &reads[0];
        assert_eq!(r.records.len(), 3);
        assert_eq!(r.records[0], b"a");
        // end marker byte offset is past the data.
        if let ProgressMarker::File { end_byte, .. } = &r.progress_end {
            assert_eq!(*end_byte, 6); // "a\nb\nc\n"
        } else {
            panic!("expected file marker");
        }
    }

    #[tokio::test]
    async fn a_commit_is_skipped_only_below_a_point_confirmed_for_its_own_file() {
        // #624 (review): the skip is bound to the file whose commit confirmed
        // the committed point, not to the number alone. A point confirmed for
        // another file - a previous one at this path, say - says nothing
        // about this marker's range, which commits as before.
        let f = write_log(&["one", "two"]);
        let path = f.path().to_string_lossy().into_owned();
        let mut fs = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, false);
        let read = fs
            .read_batch_candidates(&src(&path), 10, 1 << 20, Duration::ZERO)
            .await
            .unwrap()
            .remove(0);
        fs.commit_progress(&read.progress_end).await.unwrap();
        let end = fs.committed_through(&read.progress_end).unwrap();
        // The point is now another file's, and higher.
        {
            let c = fs.cursors.get_mut(&path).unwrap();
            c.committed_byte = 1_000;
            let other = c.confirmed_for.as_mut().expect("the commit confirmed it");
            other.inode += 1;
        }
        fs.commit_progress(&read.progress_end).await.unwrap();
        assert_eq!(
            fs.cursors[&path].committed_byte as i128, end,
            "a commit of this file was skipped below another file's committed point"
        );
    }

    #[tokio::test]
    async fn a_commit_below_this_processs_committed_point_moves_nothing() {
        // #624: a VERIFIED range whose source commit failed (or was held
        // back) is committed later, after a newer range of the same file has
        // committed past it. Moving the cursor to its end would put the
        // committed point BACK and, for a range with no record of its
        // generation, the read head too - the newer range read again.
        let f = write_log(&["one", "two", "three"]);
        let path = f.path().to_string_lossy().into_owned();
        let mut fs = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, false);
        let first = fs
            .read_batch_candidates(&src(&path), 1, 1 << 20, Duration::ZERO)
            .await
            .unwrap()
            .remove(0);
        let rest = fs
            .read_batch_candidates(&src(&path), 10, 1 << 20, Duration::ZERO)
            .await
            .unwrap()
            .remove(0);
        fs.commit_progress(&first.progress_end).await.unwrap();
        fs.commit_progress(&rest.progress_end).await.unwrap();
        let end = fs.committed_through(&rest.progress_end).unwrap();
        // Late, and twice: once while its generation record is gone (as for
        // a row from before a restart), once more.
        for _ in 0..2 {
            fs.commit_progress(&first.progress_end).await.unwrap();
            assert_eq!(
                fs.committed_through(&rest.progress_end),
                Some(end),
                "a superseded commit moved the committed point back"
            );
            let again = fs
                .read_batch_candidates(&src(&path), 10, 1 << 20, Duration::ZERO)
                .await
                .unwrap();
            assert!(
                again.iter().all(|r| r.records.is_empty()),
                "a superseded commit moved the read head back: {again:?}"
            );
        }
    }

    #[tokio::test]
    async fn resumes_from_committed_byte() {
        let f = write_log(&["one", "two", "three"]);
        let path = f.path().to_string_lossy().into_owned();
        let mut fs = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, false);

        let reads1 = fs
            .read_batch_candidates(&src(&path), 1, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        // One file == one committable unit; see `reads_lines_and_tracks_offset`.
        assert_eq!(reads1.len(), 1);
        let r1 = &reads1[0];
        assert_eq!(r1.records, vec![b"one".to_vec()]);

        // Commit only the first record.
        fs.commit_progress(&r1.progress_end).await.unwrap();

        // Next read resumes after "one\n".
        let reads2 = fs
            .read_batch_candidates(&src(&path), 10, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        assert_eq!(reads2.len(), 1);
        assert_eq!(reads2[0].records, vec![b"two".to_vec(), b"three".to_vec()]);
    }

    /// #567 (review, Codex): a file rewritten in place with the same first
    /// page but SHORTER agrees with the inode and with fingerprints capped at
    /// one page, and - with no tail recorded - nothing else compared it, so
    /// the old content's committed byte was lent to the new content's range.
    /// The lengths show the truncation: the file is now shorter than the
    /// cursor's position and than the length the cursor saw.
    #[cfg(unix)]
    #[test]
    fn a_truncated_file_with_the_same_first_page_lends_no_committed_point() {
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
        let mut fs = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, false);
        // The old content was 10000 bytes long and committed through 10000.
        fs.seed_committed_from(
            &path,
            10_000,
            Some(inode),
            Some(10_000),
            first_page.clone(),
            None,
        );
        let replacement = ProgressMarker::File {
            path: path.clone(),
            inode: Some(inode),
            start_byte: 4_000,
            end_byte: 5_000,
            file_size: 5_000,
            mtime: String::new(),
            content_fingerprint: first_page,
            tail_fingerprint: None,
            ctime: None,
            prefix_digest: None,
            born: None,
        };
        assert_eq!(
            fs.committed_through(&replacement),
            None,
            "the old generation's committed offset was lent to a truncated file's range"
        );
    }

    /// #567 (review): recovery retires a handed-back range as SUPERSEDED on
    /// this answer, and SUPERSEDED is terminal - so the committed point is
    /// answered only when the cursor POSITIVELY describes the marker's file:
    /// the same inode, and content shown to be the same. A marker with no inode
    /// (a legacy row), or with no content fingerprint, cannot show it, and gets
    /// no answer; fingerprints of different lengths are settled against the
    /// file at the path, and so is the tail (#620). Answered, it is the
    /// committed byte, not the read head.
    #[cfg(unix)]
    #[test]
    fn the_committed_point_is_answered_only_for_a_marker_proven_to_be_the_cursors_file() {
        use std::os::unix::fs::MetadataExt;
        let bytes: Vec<u8> = (0..100u8).map(|i| b'a' + i % 26).collect();
        let mut f = tempfile::NamedTempFile::new().unwrap();
        f.write_all(&bytes).unwrap();
        f.flush().unwrap();
        let path = f.path().to_string_lossy().into_owned();
        let inode = std::fs::metadata(&path).unwrap().ino();
        let fp = |b: &[u8]| ContentFingerprint::of(b);
        let marker = |inode: Option<u64>,
                      content: Option<ContentFingerprint>,
                      tail: Option<ContentFingerprint>| ProgressMarker::File {
            path: path.clone(),
            inode,
            start_byte: 0,
            end_byte: 30,
            file_size: 100,
            mtime: String::new(),
            content_fingerprint: content,
            tail_fingerprint: tail,
            ctime: None,
            prefix_digest: None,
            born: None,
        };
        let mut fs = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, false);
        let whole = fp(&bytes);
        assert_eq!(
            fs.committed_through(&marker(Some(inode), whole.clone(), None)),
            None
        );
        fs.seed_committed_from(&path, 40, Some(inode), Some(100), whole.clone(), None);
        fs.cursors.get_mut(&path).unwrap().read_byte = 55;

        // Proven: the same fingerprint, or a shorter one of the same file's
        // first bytes, settled against the file at the path.
        assert_eq!(
            fs.committed_through(&marker(Some(inode), whole.clone(), None)),
            Some(40)
        );
        assert_eq!(
            fs.committed_through(&marker(Some(inode), fp(&bytes[..50]), None)),
            Some(40)
        );
        assert_eq!(
            fs.committed_through(&marker(Some(inode), whole.clone(), fp(&bytes[..30]))),
            Some(40),
            "a tail that matches the bytes below the range's end"
        );
        // Not proven.
        assert_eq!(
            fs.committed_through(&marker(None, whole.clone(), None)),
            None,
            "no inode"
        );
        assert_eq!(
            fs.committed_through(&marker(Some(inode), None, None)),
            None,
            "no content"
        );
        assert_eq!(
            fs.committed_through(&marker(Some(inode + 1), whole.clone(), None)),
            None,
            "another inode"
        );
        assert_eq!(
            fs.committed_through(&marker(Some(inode), fp(&[b'z'; 100]), None)),
            None,
            "other content of the same length"
        );
        assert_eq!(
            fs.committed_through(&marker(Some(inode), fp(&[b'z'; 50]), None)),
            None,
            "other content of another length: the file's head says so"
        );
        assert_eq!(
            fs.committed_through(&marker(Some(inode), whole.clone(), fp(&[b'z'; 30]))),
            None,
            "the bytes below the range's end are not the ones it was read with"
        );
        // The cursor's own position must still be in this content (review
        // of #567): a seed whose tail - the bytes below its committed byte -
        // is no longer what the file holds there describes content that was
        // rewritten in place, keeping the inode and the first page, and its
        // committed byte is another generation's.
        fs.seed_committed_from(
            &path,
            40,
            Some(inode),
            Some(100),
            whole.clone(),
            fp(&[b'z'; 40]),
        );
        assert_eq!(
            fs.committed_through(&marker(Some(inode), whole.clone(), None)),
            None,
            "the seed's tail is not the file's: its committed byte is another generation's"
        );
        fs.seed_committed_from(
            &path,
            40,
            Some(inode),
            Some(100),
            whole.clone(),
            fp(&bytes[..40]),
        );
        assert_eq!(
            fs.committed_through(&marker(Some(inode), whole.clone(), None)),
            Some(40),
            "the seed's tail is the file's"
        );
        // A cursor that recorded no content proves nothing either.
        fs.seed_committed_from(&path, 40, Some(inode), Some(100), None, None);
        assert_eq!(
            fs.committed_through(&marker(Some(inode), whole, None)),
            None
        );
    }

    /// The committed point and the restart seed's choice (#621) share one
    /// positive-identity test, which keeps the stricter rule of each: equal
    /// first-page fingerprints in the marker and the cursor say they read the
    /// same content, not that the file at the path STILL holds it. A file
    /// rewritten in place - the same inode, longer, other first bytes - with
    /// no tails recorded passed every other check and lent the old content's
    /// committed byte to a range of it, retiring that range for good.
    #[cfg(unix)]
    #[test]
    fn equal_fingerprints_still_have_to_match_the_file_now_at_the_path() {
        use std::os::unix::fs::MetadataExt;
        let old: Vec<u8> = (0..100u8).map(|i| b'a' + i % 26).collect();
        let mut f = tempfile::NamedTempFile::new().unwrap();
        f.write_all(&old).unwrap();
        f.flush().unwrap();
        let path = f.path().to_string_lossy().into_owned();
        let inode = std::fs::metadata(&path).unwrap().ino();
        let content = ContentFingerprint::of(&old);
        let marker = ProgressMarker::File {
            path: path.clone(),
            inode: Some(inode),
            start_byte: 0,
            end_byte: 30,
            file_size: 100,
            mtime: String::new(),
            content_fingerprint: content.clone(),
            tail_fingerprint: None,
            ctime: None,
            prefix_digest: None,
            born: None,
        };
        let mut fs = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, false);
        fs.seed_committed_from(&path, 40, Some(inode), Some(100), content, None);
        assert_eq!(fs.committed_through(&marker), Some(40), "the file read");

        std::fs::OpenOptions::new()
            .write(true)
            .open(&path)
            .unwrap()
            .write_all(&[b'Z'; 120])
            .unwrap();
        assert_eq!(std::fs::metadata(&path).unwrap().ino(), inode);
        assert_eq!(
            fs.committed_through(&marker),
            None,
            "the file at the path no longer starts with what both recorded"
        );
    }

    /// The batch rewind returns one result per marker, in order, and one that
    /// cannot be applied does not hide or reorder the others.
    #[tokio::test]
    async fn a_batch_rewind_answers_each_marker_in_order() {
        let f = write_log(&["one", "two", "three"]);
        let path = f.path().to_string_lossy().into_owned();
        let mut fs = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, false);
        let read = fs
            .read_batch_candidates(&src(&path), 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        let good = read[0].progress_start.clone();
        let wrong_kind = ProgressMarker::Kafka {
            topic: "t".into(),
            partition: 0,
            start_offset: 0,
            end_offset: 0,
            consumer_group: "g".into(),
            topic_id: None,
        };
        let results = fs
            .replay_from_markers(&[good.clone(), wrong_kind, good])
            .await;
        assert_eq!(results.len(), 3);
        assert!(results[0].is_ok());
        assert!(
            results[1].is_err(),
            "a marker of another source type is refused"
        );
        assert!(results[2].is_ok(), "and does not stop the one after it");
    }

    /// Two ranges of one file handed back in one call, in either order,
    /// resume the file at the LOWER start. Applied in caller order, the
    /// second rewind set the read position: a higher start given last moved
    /// it above the lower range, which was then never read again.
    #[tokio::test]
    async fn two_rewinds_of_one_file_in_one_call_resume_at_the_lower_start() {
        for lower_first in [true, false] {
            let f = write_log(&["a1", "a2"]);
            let path = f.path().to_string_lossy().into_owned();
            let mut fs = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, false);
            let first = fs
                .read_batch_candidates(&src(&path), 1, 1 << 20, Duration::ZERO)
                .await
                .unwrap();
            let second = fs
                .read_batch_candidates(&src(&path), 1, 1 << 20, Duration::ZERO)
                .await
                .unwrap();
            assert_eq!(
                (lines(&first), lines(&second)),
                (vec!["a1".to_owned()], vec!["a2".to_owned()])
            );
            let (low, high) = (
                first[0].progress_start.clone(),
                second[0].progress_start.clone(),
            );
            let markers = if lower_first {
                [low, high]
            } else {
                [high, low]
            };
            for result in fs.replay_from_markers(&markers).await {
                result.unwrap();
            }
            let again = fs
                .read_batch_candidates(&src(&path), 10, 1 << 20, Duration::ZERO)
                .await
                .unwrap();
            assert_eq!(
                lines(&again),
                ["a1", "a2"],
                "handed back lower first: {lower_first}; the re-read skipped the lower range"
            );
        }
    }

    /// #626: a re-read bounded to a recorded range stops at its end, and
    /// what follows is read on in the same pass as its own read: the window
    /// the engine rebuilds ends where the failed one did, and the bytes after
    /// it are the next window.
    #[tokio::test]
    async fn a_bounded_re_read_stops_at_the_recorded_end_and_reads_on_after_it() {
        let mut f = write_log(&["a1", "a2", "a3"]);
        let path = f.path().to_string_lossy().into_owned();
        let mut fs = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, false);
        let first = fs
            .read_batch_candidates(&src(&path), 10, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        assert_eq!(lines(&first), ["a1", "a2", "a3"]);
        writeln!(f, "b1").unwrap();
        f.flush().unwrap();
        fs.replay_from_marker(&first[0].progress_start)
            .await
            .unwrap();
        let range = ReplayRange {
            start: first[0].progress_start.clone(),
            end: first[0].progress_end.clone(),
        };
        assert_eq!(fs.bound_replays(&[range]), [true]);
        let again = fs
            .read_batch_candidates(&src(&path), 10, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        assert_eq!(
            again.len(),
            2,
            "the rebuilt window, then what follows: {again:?}"
        );
        assert_eq!(lines(&again[..1]), ["a1", "a2", "a3"]);
        assert_eq!(lines(&again[1..]), ["b1"]);
        let (ProgressMarker::File { end_byte: cut, .. }, ProgressMarker::File { start_byte, .. }) =
            (&again[0].progress_end, &again[1].progress_start)
        else {
            panic!("file markers");
        };
        assert_eq!((*cut, *start_byte), (9, 9));
        assert!(fs.take_refused_cuts().is_empty());
    }

    /// The file was written over and is shorter. The ranges that end above its length are
    /// of what it held before, and all are refused at the first read, not only the one
    /// that read was given. The one that it can hold is kept, and so is the one of
    /// another file, which left the path.
    #[tokio::test]
    async fn ranges_that_end_above_a_shorter_file_are_all_refused() {
        let f = write_log(&["a1", "a2", "a3", "a4", "a5"]);
        let path = f.path().to_string_lossy().into_owned();
        let mut fs = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, false);
        let first = fs
            .read_batch_candidates(&src(&path), 10, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        let read = &first[0];
        let range = |from: u64, to: u64, other: bool| {
            let mut range = ReplayRange {
                start: read.progress_start.clone(),
                end: read.progress_end.clone(),
            };
            for marker in [&mut range.start, &mut range.end] {
                if let ProgressMarker::File {
                    start_byte,
                    end_byte,
                    inode,
                    ..
                } = marker
                {
                    (*start_byte, *end_byte) = (from, to);
                    if other {
                        *inode = inode.map(|inode| inode + 1);
                    }
                }
            }
            range
        };
        fs.replay_from_marker(&read.progress_start).await.unwrap();
        let ranges = [
            range(0, 3, false),
            range(3, 6, false),
            range(6, 12, false),
            range(12, 15, false),
            range(15, 18, true),
        ];
        assert_eq!(fs.bound_replays(&ranges), [true; 5]);
        std::fs::write(&path, "b1\nb2\nb3\n").unwrap();
        fs.read_batch_candidates(&src(&path), 10, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        let refused = fs.take_refused_cuts();
        let refused = refused.iter().map(|cut| (cut.start, cut.end, cut.gone));
        let refused: Vec<_> = refused.collect();
        // The first can still be in a file that left the path.
        assert_eq!(refused, [(0, 3, false), (6, 12, true), (12, 15, true)]);
        let kept: Vec<_> = fs.cuts.values().flat_map(|cuts| cuts.keys()).collect();
        assert_eq!(kept, [&6, &18]);
    }

    /// #626: a line that crosses the recorded end means the bytes are not the
    /// ones the window was cut from. The read stops before that line, the
    /// bound is reported refused, and the next read reads on as before.
    #[tokio::test]
    async fn a_line_crossing_the_recorded_end_refuses_the_bound() {
        let f = write_log(&["first", "second"]);
        let path = f.path().to_string_lossy().into_owned();
        let mut fs = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, false);
        let first = fs
            .read_batch_candidates(&src(&path), 10, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        fs.replay_from_marker(&first[0].progress_start)
            .await
            .unwrap();
        let mut end = first[0].progress_end.clone();
        if let ProgressMarker::File { end_byte, .. } = &mut end {
            *end_byte = 8; // inside "second\n"
        }
        let range = ReplayRange {
            start: first[0].progress_start.clone(),
            end,
        };
        assert_eq!(fs.bound_replays(&[range]), [true]);
        let short = fs
            .read_batch_candidates(&src(&path), 10, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        assert_eq!(lines(&short), ["first"], "stopped before the crossing line");
        let refused = fs.take_refused_cuts();
        assert_eq!(refused.len(), 1, "{refused:?}");
        assert_eq!((refused[0].start, refused[0].end), (0, 8));
        assert!(refused[0].reason.contains("crosses the recorded end"));
        let rest = fs
            .read_batch_candidates(&src(&path), 10, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        assert_eq!(lines(&rest), ["second"], "read on as before");
    }

    /// #626: whole-file mode cannot stop inside a file, so it bounds nothing.
    #[test]
    fn whole_file_mode_bounds_no_replay() {
        let mut fs = FileSource::with_mode(vec![], TelemetryFormat::Raw, false, true);
        let marker = |start: u64, end: u64| ProgressMarker::File {
            path: "/x".into(),
            inode: None,
            start_byte: start,
            end_byte: end,
            file_size: end,
            mtime: String::new(),
            ctime: None,
            prefix_digest: None,
            content_fingerprint: None,
            tail_fingerprint: None,
            born: None,
        };
        let range = ReplayRange {
            start: marker(0, 0),
            end: marker(0, 10),
        };
        assert_eq!(fs.bound_replays(&[range]), [false]);
    }

    #[tokio::test]
    async fn replay_rewinds_uncommitted_read() {
        let f = write_log(&["x", "y", "z"]);
        let path = f.path().to_string_lossy().into_owned();
        let mut fs = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, false);

        let reads1 = fs
            .read_batch_candidates(&src(&path), 10, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        // One file == one committable unit; see `reads_lines_and_tracks_offset`.
        assert_eq!(reads1.len(), 1);
        assert_eq!(reads1[0].records.len(), 3);
        // No commit. Simulate crash + replay from start of range.
        fs.replay_from_marker(&reads1[0].progress_start)
            .await
            .unwrap();
        let reads2 = fs
            .read_batch_candidates(&src(&path), 10, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        assert_eq!(reads2.len(), 1);
        assert_eq!(
            reads2[0].records.len(),
            3,
            "uncommitted data must be replayable"
        );
    }

    #[tokio::test]
    async fn ignores_partial_trailing_line() {
        let mut f = tempfile::NamedTempFile::new().unwrap();
        write!(f, "complete\npartial-no-newline").unwrap();
        f.flush().unwrap();
        let path = f.path().to_string_lossy().into_owned();
        let mut fs = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, false);
        let reads = fs
            .read_batch_candidates(&src(&path), 10, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        // One file == one committable unit; see `reads_lines_and_tracks_offset`.
        assert_eq!(reads.len(), 1);
        assert_eq!(reads[0].records, vec![b"complete".to_vec()]);
    }

    #[tokio::test]
    async fn rejects_a_line_before_it_can_exceed_the_memory_budget() {
        let f = write_log(&["12345678"]); // nine bytes including newline
        let path = f.path().to_string_lossy().into_owned();
        let mut source = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, false);

        let error = source
            .read_batch_candidates(&src(&path), 10, 8, Duration::ZERO)
            .await
            .unwrap_err();
        assert!(error.to_string().contains("exceeds max_bytes=8"));
        assert_eq!(
            source.cursors[&path].read_byte, 0,
            "oversized data is not skipped"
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
        let mut source = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, false);
        continuity::UNREADABLE_FROM
            .lock()
            .unwrap()
            .push((path.clone(), 8));
        let lines = |reads: Vec<ReadResult>| -> Vec<Vec<u8>> {
            reads.into_iter().flat_map(|read| read.records).collect()
        };
        let good = source
            .read_batch_candidates(&src(&path), 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        assert_eq!(lines(good), [b"one".to_vec(), b"two".to_vec()]);
        for _ in 0..2 {
            let error = source
                .read_batch_candidates(&src(&path), 100, 1 << 20, Duration::ZERO)
                .await
                .unwrap_err();
            assert!(error.to_string().contains("Input/output error"), "{error}");
        }
        continuity::UNREADABLE_FROM
            .lock()
            .unwrap()
            .retain(|(p, _)| *p != path);
        let rest = source
            .read_batch_candidates(&src(&path), 100, 1 << 20, Duration::ZERO)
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
        for (whole_file, expected) in [(false, "one"), (true, "one\n")] {
            let mut source =
                FileSource::with_mode(vec![path.clone()], TelemetryFormat::Raw, false, whole_file);
            let read = source
                .read_batch_candidates(&src(&path), 100, 1 << 20, Duration::ZERO)
                .await
                .unwrap();
            assert_eq!(read[0].records, [expected.as_bytes().to_vec()]);
            source.commit_progress(&read[0].progress_end).await.unwrap();
            let again = source
                .read_batch_candidates(&src(&path), 100, 1 << 20, Duration::ZERO)
                .await
                .unwrap();
            assert!(again.iter().all(|read| read.records.is_empty()));
        }
    }

    #[tokio::test]
    async fn whole_file_mode_refuses_an_over_budget_record() {
        let mut f = tempfile::NamedTempFile::new().unwrap();
        f.write_all(b"0123456789").unwrap();
        f.flush().unwrap();
        let path = f.path().to_string_lossy().into_owned();
        let mut source =
            FileSource::with_mode(vec![path.clone()], TelemetryFormat::Raw, false, true);

        let error = source
            .read_batch_candidates(&src(&path), 10, 8, Duration::ZERO)
            .await
            .unwrap_err();
        assert!(error.to_string().contains("whole-file record"));
        assert_eq!(
            source.cursors[&path].read_byte, 0,
            "oversized data is not skipped"
        );
    }

    /// #65: the marker's identity must describe the file whose BYTES were
    /// read (fstat on the open descriptor), so that after a rotation the
    /// recorded inode disagrees with the replacement and the delete guard
    /// protects it. A path-stat at marker-build time could fingerprint the
    /// replacement instead.
    #[cfg(unix)]
    #[tokio::test]
    async fn marker_identity_comes_from_the_file_actually_read() {
        use std::os::unix::fs::MetadataExt;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("rotating.log");
        std::fs::write(&path, "old-1\nold-2\n").unwrap();
        let read_inode = std::fs::metadata(&path).unwrap().ino();
        let spath = path.to_string_lossy().into_owned();

        // No quiet period (#619), or the wait alone would keep the file and
        // the identity guard under test would never be reached.
        let mut fs = FileSource::new(vec![spath.clone()], TelemetryFormat::Raw, true)
            .with_delete_quiet_period(Duration::ZERO);
        let reads = fs
            .read_batch_candidates(&src(&spath), 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        let ProgressMarker::File { inode, .. } = &reads[0].progress_end else {
            panic!("expected file marker");
        };
        assert_eq!(
            *inode,
            Some(read_inode),
            "marker carries the READ file's inode"
        );

        // Rotate atomically with a replacement that exists at the same time as
        // the original. Unlink-then-create can immediately reuse the freed
        // inode on Linux, making a real replacement look identical (#132 CI).
        let replacement = dir.path().join("replacement.log");
        std::fs::write(&replacement, "new-1\nnew-2\n").unwrap();
        let replacement_inode = std::fs::metadata(&replacement).unwrap().ino();
        assert_ne!(replacement_inode, read_inode);
        std::fs::rename(&replacement, &path).unwrap();

        // Committing the OLD read with delete_after_commit=true must not
        // delete the replacement: the recorded identity disagrees with what
        // the path now names.
        fs.commit_progress(&reads[0].progress_end).await.unwrap();
        assert!(
            path.exists(),
            "rotation replacement must survive delete_after_commit"
        );
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "new-1\nnew-2\n");
    }

    #[tokio::test]
    async fn delete_after_commit_skips_on_identity_mismatch() {
        let f = write_log(&["a"]);
        let path = f.path().to_string_lossy().into_owned();
        // No quiet period (#619), so only the identity guard can keep it.
        let mut fs = FileSource::with_mode(vec![path.clone()], TelemetryFormat::Raw, true, false)
            .with_delete_quiet_period(Duration::ZERO);
        // Marker carries a stale inode (as if the file rotated since the read);
        // committing must NOT delete the now-different file on disk.
        let marker = ProgressMarker::File {
            path: path.clone(),
            inode: Some(u64::MAX),
            start_byte: 0,
            end_byte: 2,
            file_size: 2,
            mtime: String::new(),
            content_fingerprint: None,
            tail_fingerprint: None,
            ctime: None,
            prefix_digest: None,
            born: None,
        };
        fs.commit_progress(&marker).await.unwrap();
        assert!(
            std::path::Path::new(&path).exists(),
            "must not delete when the file identity no longer matches the marker"
        );
    }

    /// #96 B2: one pass reads MANY files concurrently. Every file's records
    /// must land in its own outcome with its own marker, cursors must advance
    /// per file, and a missing file must fail only its own outcome.
    #[tokio::test]
    async fn read_all_reads_many_files_concurrently_with_isolated_outcomes() {
        let f1 = write_log(&["one-a", "one-b"]);
        let f2 = write_log(&["two-a"]);
        let p1 = f1.path().to_string_lossy().into_owned();
        let p2 = f2.path().to_string_lossy().into_owned();
        let missing = format!("{p1}.does-not-exist");
        let mut fs = FileSource::new(vec![p1.clone(), p2.clone()], TelemetryFormat::Raw, false);

        let sources = vec![src(&p1), src(&p2), src(&missing)];
        let report = fs
            .read_all_batch_candidates(&sources, 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();

        assert_eq!(report.outcomes.len(), 3);
        // Outcomes come back in source order regardless of I/O completion order.
        let r1 = report.outcomes[0].result.as_ref().unwrap();
        assert_eq!(r1[0].records, vec![b"one-a".to_vec(), b"one-b".to_vec()]);
        let ProgressMarker::File { path, .. } = &r1[0].progress_end else {
            panic!("expected file marker")
        };
        assert_eq!(path, &p1, "marker names the outcome's own file");
        let r2 = report.outcomes[1].result.as_ref().unwrap();
        assert_eq!(r2[0].records, vec![b"two-a".to_vec()]);
        // The missing file fails ITS outcome only; the others are unaffected.
        assert!(report.outcomes[2].result.is_err());
        // Any data => the shared wall-clock bucket is productive.
        assert_eq!(report.empty_ms, 0);
        assert_eq!(report.failed_ms, 0);

        // Cursors advanced: a second pass over the good files reads nothing new.
        let report2 = fs
            .read_all_batch_candidates(&sources[..2], 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        for o in &report2.outcomes {
            let reads = o.result.as_ref().unwrap();
            assert!(
                reads.iter().all(ReadResult::is_empty),
                "no re-read after cursor advance"
            );
        }
    }

    /// A bound of `files` files and no byte limit.
    fn limit(files: usize) -> PassLimit {
        PassLimit {
            files,
            bytes: usize::MAX,
        }
    }

    /// `n` files `f00.log`.. in `dir`, each holding `body(n)`.
    fn files_in(dir: &Path, n: usize, body: impl Fn(usize) -> String) -> Vec<String> {
        (0..n)
            .map(|i| {
                let path = dir.join(format!("f{i:02}.log"));
                std::fs::write(&path, body(i)).unwrap();
                path.to_string_lossy().into_owned()
            })
            .collect()
    }

    /// How long a test lets one read pass run. A pass over a few small files
    /// takes milliseconds. A bounded pass in which a job waits for a turn no
    /// job passes, or for a slot no read gives back, waits for ever: such a
    /// test fails here, at the deadline, rather than running until the
    /// harness kills it (the nightly mutation run timed out at 300 s on each
    /// such fault in the pass budget, which pushed its leg past its job
    /// limit).
    const PASS_DEADLINE: Duration = Duration::from_secs(20);

    /// #736: a file is at its end once a read left nothing complete in it, a
    /// limit that stops exactly there included. A read that stopped short is
    /// not, and neither is a file that was not opened again.
    #[tokio::test]
    async fn a_pass_tells_which_files_it_read_to_their_end() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("f.log").to_string_lossy().into_owned();
        std::fs::write(&path, "1\n2\n3\n4\npart").unwrap();
        let mut fs = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, false);
        let sources = [src(&path)];
        let mut at_end = Vec::new();
        for max_records in [2, 10] {
            read_pass(&mut fs, &sources, max_records).await;
            at_end.push(fs.take_at_end().contains(&path));
        }
        // Two of four lines; then the other two, before the unfinished one.
        assert_eq!(at_end, [false, true]);
        std::fs::write(&path, "1\n2\n3\n4\npart 5\n6\n").unwrap();
        read_pass(&mut fs, &sources, 2).await;
        assert!(fs.take_at_end().contains(&path), "stopped at the end");
        read_pass(&mut fs, &sources, 2).await;
        assert!(fs.take_at_end().is_empty(), "unchanged, so not opened");

        // A read that found nothing is not named.
        let mut fs = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, false);
        std::fs::write(&path, "part").unwrap();
        read_pass(&mut fs, &sources, 1).await;
        assert!(fs.take_at_end().is_empty());
    }

    /// One read pass over `sources`, which fails the test if it has not
    /// finished by [`PASS_DEADLINE`].
    async fn read_pass(
        fs: &mut FileSource,
        sources: &[DiscoveredSource],
        max_records: usize,
    ) -> AdapterReadReport {
        let bounded = fs.pass_limit.is_some();
        tokio::time::timeout(
            PASS_DEADLINE,
            fs.read_all_batch_candidates(sources, max_records, 1 << 20, Duration::ZERO),
        )
        .await
        .unwrap_or_else(|_| {
            panic!(
                "a read pass over {} file(s) had not finished after {PASS_DEADLINE:?}{}",
                sources.len(),
                if bounded {
                    "; a job of this bounded pass may be waiting for a turn or a slot that never came"
                } else {
                    ""
                }
            )
        })
        .unwrap()
    }

    /// One bounded pass over `paths`: the indexes of the files it read.
    async fn bounded_pass(fs: &mut FileSource, paths: &[String], bound: PassLimit) -> Vec<usize> {
        let sources: Vec<DiscoveredSource> = paths.iter().map(|p| src(p.as_str())).collect();
        fs.limit_next_pass(Some(bound), Default::default());
        let report = read_pass(fs, &sources, 100).await;
        sources_read(&report)
    }

    fn append(path: &str, line: &str) {
        let mut f = std::fs::OpenOptions::new().append(true).open(path).unwrap();
        writeln!(f, "{line}").unwrap();
    }

    /// The sources of a pass whose read returned records.
    fn sources_read(report: &AdapterReadReport) -> Vec<usize> {
        report
            .outcomes
            .iter()
            .filter(|o| {
                o.result
                    .as_ref()
                    .is_ok_and(|reads| reads.iter().any(|read| !read.records.is_empty()))
            })
            .map(|o| o.source_index)
            .collect()
    }

    /// A file read in part counts as one until it is read to its end or is
    /// gone, also when no pass is given its path again.
    #[tokio::test]
    async fn a_file_that_is_gone_is_no_longer_read_in_part() {
        let dir = tempfile::tempdir().unwrap();
        let paths = files_in(dir.path(), 3, |_| "a1\na2\n".into());
        let sources: Vec<DiscoveredSource> = paths.iter().map(|p| src(p.as_str())).collect();
        let mut fs = FileSource::new(paths.clone(), TelemetryFormat::Raw, false);
        read_pass(&mut fs, &sources, 1).await;
        assert_eq!(fs.read_in_part(), 3);
        std::fs::remove_file(&paths[2]).unwrap();
        read_pass(&mut fs, &sources[..1], 1).await;
        assert_eq!(fs.read_in_part(), 1, "the first is at its end");
    }

    /// A directory that is closed while files in it wait for a later pass: they
    /// are not reported as gone. It is named itself, on every pass and without a
    /// turn of its own, and leaves nothing behind once it is open. One removed
    /// meanwhile is counted then.
    #[cfg(unix)]
    #[tokio::test]
    async fn files_below_a_closed_directory_wait_until_it_is_open() {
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
        let mut source = FileSource::new(patterns, TelemetryFormat::Raw, false);
        // One bounded pass over what is listed now: how many it read, and the
        // errors.
        async fn one(source: &mut FileSource, room: usize) -> (usize, Vec<String>) {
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
            (sources_read(&report).len(), errors)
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
        let mut source = FileSource::new(vec![pattern], TelemetryFormat::Raw, false);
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
            let mut source = FileSource::new(vec![pattern], TelemetryFormat::Raw, false);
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
                seen.push((sources_read(&report).len(), failed, lost));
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
        let mut source = FileSource::new(vec![], TelemetryFormat::Raw, false);
        let why = "Too many open files (os error 24)";
        *source.unseen.get_mut().unwrap() = [(path.clone(), why.to_owned())].into();
        let listed = [src(path.as_str())];
        let report = source
            .read_all_batch_candidates(&listed, 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        let error = report.outcomes[0].result.as_ref().unwrap_err().to_string();
        assert!(error.contains(&path) && error.contains(why), "{error}");
    }

    /// #736: a pass read every file with new data, and the engine held them
    /// all at once; a million small files ran a 16 GiB host out of memory. A
    /// bounded pass reads at most its bound, leaves the other files' cursors
    /// where they were, and the next pass starts with the first file it left.
    /// Files that keep growing take their share of each pass, and the rest
    /// still get theirs.
    #[tokio::test]
    async fn a_bounded_pass_reads_its_bound_and_later_passes_take_the_rest() {
        let dir = tempfile::tempdir().unwrap();
        let paths: Vec<String> = (0..10)
            .map(|n| {
                let path = dir.path().join(format!("f{n:02}.log"));
                std::fs::write(&path, format!("file-{n}\n")).unwrap();
                path.to_string_lossy().into_owned()
            })
            .collect();
        let mut fs = FileSource::new(paths.clone(), TelemetryFormat::Raw, false);
        let sources: Vec<DiscoveredSource> = paths.iter().map(|p| src(p.as_str())).collect();

        fs.limit_next_pass(Some(limit(4)), Default::default());
        let report = read_pass(&mut fs, &sources, 100).await;
        assert_eq!(
            report.outcomes.len(),
            10,
            "one outcome per source, read or not"
        );
        let first = sources_read(&report);
        // Slots go in the order the reads were started (review of #1046, N1).
        assert_eq!(
            first,
            vec![0, 1, 2, 3],
            "a pass bounded to 4 read {first:?}"
        );
        // A file left unread is untouched: its cursor has not moved, and the
        // next pass starts with the first of them.
        assert!(fs.left_files_unread());
        assert_eq!(
            fs.deferred_last_pass(),
            &[4, 5, 6, 7, 8, 9],
            "the engine needs the original indices of all six files it must revisit"
        );
        let resume = fs
            .pass_resume
            .clone()
            .expect("a bounded pass names where to go on");
        let left = paths.iter().position(|p| *p == resume).unwrap();
        assert!(
            !first.contains(&left),
            "the pass resumes at {resume}, which it read"
        );
        assert_eq!(
            fs.cursors[&resume].read_byte, 0,
            "a deferred file's cursor moved"
        );

        // As many files keep growing as the bound lets in (review of #1046,
        // S3). Started from the top every pass, they would take every slot
        // and the other six would never be read; started where the last pass
        // stopped, every file is reached by the third pass.
        let mut read: std::collections::BTreeSet<usize> = first.into_iter().collect();
        for pass in 1..=2 {
            for path in &paths[..4] {
                let mut f = std::fs::OpenOptions::new().append(true).open(path).unwrap();
                writeln!(f, "more-{pass}").unwrap();
            }
            fs.limit_next_pass(Some(limit(4)), Default::default());
            let report = read_pass(&mut fs, &sources, 100).await;
            let this = sources_read(&report);
            assert!(
                this.len() <= 4,
                "pass {pass} read {this:?} with a bound of 4"
            );
            read.extend(this);
        }
        assert_eq!(read.len(), 10, "files never read in three passes: {read:?}");

        // The bound is used up by its pass: an unbounded one reads every
        // file with new data, as before.
        for path in &paths {
            let mut f = std::fs::OpenOptions::new().append(true).open(path).unwrap();
            writeln!(f, "last").unwrap();
        }
        let report = read_pass(&mut fs, &sources, 100).await;
        assert_eq!(sources_read(&report).len(), 10);
        assert!(!fs.left_files_unread(), "an unbounded pass leaves nothing");
    }

    /// Review of #1046, B1: a read that returns nothing (a last line with no
    /// newline, here) kept its slot, so files that never give records used
    /// the bound up on every pass and the new files behind them were never
    /// read. Such a read gives its slot back.
    #[tokio::test]
    async fn reads_that_return_nothing_give_their_slot_back() {
        let dir = tempfile::tempdir().unwrap();
        // Eight files whose only line is unterminated, then four new ones.
        let mut paths = files_in(dir.path(), 8, |i| format!("partial-{i}"));
        for i in 0..4 {
            let path = dir.path().join(format!("g{i:02}.log"));
            std::fs::write(&path, format!("line-{i}\n")).unwrap();
            paths.push(path.to_string_lossy().into_owned());
        }
        let mut fs = FileSource::new(paths.clone(), TelemetryFormat::Raw, false);
        let read = bounded_pass(&mut fs, &paths, limit(4)).await;
        assert_eq!(
            read,
            vec![8, 9, 10, 11],
            "the new files, past the partial ones"
        );
        assert!(
            !fs.left_files_unread(),
            "nothing left: the partial ones gave nothing"
        );
    }

    /// Review of #1046, S4: the bound counted files, not bytes, so a pass of
    /// large files could still hold the bound times `max_bytes`. A pass takes
    /// in at most its byte room, and always its first read.
    #[tokio::test]
    async fn a_pass_takes_in_at_most_its_byte_room_and_always_one_read() {
        let dir = tempfile::tempdir().unwrap();
        // Four files of 100 bytes each: 99 bytes and a newline.
        let body = |_| format!("{}\n", "x".repeat(99));
        let paths = files_in(dir.path(), 4, body);
        let mut fs = FileSource::new(paths.clone(), TelemetryFormat::Raw, false);
        let room = PassLimit {
            files: 10,
            bytes: 250,
        };
        assert_eq!(bounded_pass(&mut fs, &paths, room).await, vec![0, 1]);
        assert!(fs.left_files_unread());
        // No byte room at all: the first read is still taken.
        let none = PassLimit {
            files: 10,
            bytes: 0,
        };
        assert_eq!(bounded_pass(&mut fs, &paths, none).await, vec![2]);
        // No room for new files (the shutdown flush): nothing is taken.
        let shut = PassLimit {
            files: 0,
            bytes: usize::MAX,
        };
        assert_eq!(
            bounded_pass(&mut fs, &paths, shut).await,
            Vec::<usize>::new()
        );
        assert_eq!(fs.files_left_last_pass(), 1);
    }

    /// Codex review of #1046: reads into buffers the engine already holds
    /// took neither a file of the bound nor any bytes, so a pass over a wide
    /// live tree could read `max_bytes` into every buffer at once. They take
    /// no file, but take their bytes from the room, with the same floor of
    /// one read; the shutdown flush (no room for files) still reads them on.
    #[tokio::test]
    async fn reads_into_held_buffers_take_bytes_from_the_room() {
        let dir = tempfile::tempdir().unwrap();
        let paths = files_in(dir.path(), 4, |i| format!("file-{i}\n"));
        let mut fs = FileSource::new(paths.clone(), TelemetryFormat::Raw, false);
        assert_eq!(
            bounded_pass(&mut fs, &paths, limit(4)).await,
            vec![0, 1, 2, 3]
        );
        // 100 bytes more in each: 99 and a newline.
        for path in &paths {
            append(path, &"y".repeat(99));
        }
        let sources: Vec<DiscoveredSource> = paths.iter().map(|p| src(p.as_str())).collect();
        let held: std::collections::HashSet<String> = paths.iter().cloned().collect();
        let room = PassLimit {
            files: 0,
            bytes: 250,
        };
        fs.limit_next_pass(Some(room), held);
        let report = read_pass(&mut fs, &sources, 100).await;
        assert_eq!(
            sources_read(&report),
            vec![0, 1],
            "two reads of 100 bytes fit 250"
        );
        assert!(fs.left_files_unread());
        assert!(
            fs.take_admitted().is_empty(),
            "a read into a held buffer is not a new file"
        );
    }

    /// Codex review of #1046: a file replaced by a longer one was charged
    /// only the bytes above the old cursor, though its read starts again
    /// from byte 0, so many such reads could each return `max_bytes` on a
    /// room sized for a few bytes. A read of a file that is not the one the
    /// cursor last saw is charged the whole file.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_replaced_file_is_charged_for_a_read_from_byte_zero() {
        let dir = tempfile::tempdir().unwrap();
        let paths = files_in(dir.path(), 2, |_| format!("{}\n", "a".repeat(49)));
        let mut fs = FileSource::new(paths.clone(), TelemetryFormat::Raw, false);
        assert_eq!(bounded_pass(&mut fs, &paths, limit(4)).await, vec![0, 1]);
        // Each replaced, by rename, with a file one byte longer: 51 bytes.
        for path in &paths {
            let next = format!("{path}.next");
            std::fs::write(&next, format!("{}\n", "b".repeat(50))).unwrap();
            std::fs::rename(&next, path).unwrap();
        }
        let room = PassLimit {
            files: 4,
            bytes: 60,
        };
        // Charged 1 byte each, both fit; charged 51 each, one does.
        assert_eq!(bounded_pass(&mut fs, &paths, room).await, vec![0]);
    }

    /// Review of #1046, N2: when the file a pass would resume at was gone,
    /// the pass started at the top again, where growing files took the
    /// slots. It starts at the first file whose name sorts after it.
    #[tokio::test]
    async fn a_pass_whose_resume_file_is_gone_goes_on_after_its_name() {
        let dir = tempfile::tempdir().unwrap();
        let paths = files_in(dir.path(), 6, |i| format!("file-{i}\n"));
        let mut fs = FileSource::new(paths.clone(), TelemetryFormat::Raw, false);
        assert_eq!(bounded_pass(&mut fs, &paths, limit(2)).await, vec![0, 1]);
        assert_eq!(fs.pass_resume.as_deref(), Some(paths[2].as_str()));
        std::fs::remove_file(&paths[2]).unwrap();
        let left: Vec<String> = paths
            .iter()
            .enumerate()
            .filter(|(i, _)| *i != 2)
            .map(|(_, p)| p.clone())
            .collect();
        append(&left[0], "more");
        append(&left[1], "more");
        // f03 and f04 (indexes 2 and 3 of what is left), not the growing top.
        assert_eq!(bounded_pass(&mut fs, &left, limit(2)).await, vec![2, 3]);
    }

    /// Review of #1046: a read of a file whose length is where its cursor
    /// reads was exempt from the bound, to let a restart check its seeded
    /// cursors for free. A file replaced by another of the same length passed
    /// that test too, and its read restarts at byte 0 and returns records, so
    /// a tree of such replacements was read whole in one pass. Only the file
    /// the cursor last saw is exempt now.
    #[cfg(unix)]
    #[tokio::test]
    async fn files_replaced_by_others_of_the_same_length_are_bounded() {
        let dir = tempfile::tempdir().unwrap();
        let paths: Vec<String> = (0..8)
            .map(|n| {
                let path = dir.path().join(format!("f{n:02}.log"));
                std::fs::write(&path, format!("file-{n}\n")).unwrap();
                path.to_string_lossy().into_owned()
            })
            .collect();
        let mut fs = FileSource::new(paths.clone(), TelemetryFormat::Raw, false);
        let sources: Vec<DiscoveredSource> = paths.iter().map(|p| src(p.as_str())).collect();
        let report = read_pass(&mut fs, &sources, 100).await;
        assert_eq!(sources_read(&report).len(), 8);
        // Each file is replaced by a new one (a new inode) of the same length.
        for (n, path) in paths.iter().enumerate() {
            let next = dir.path().join(format!("next-{n:02}"));
            std::fs::write(&next, format!("FILE-{n}\n")).unwrap();
            std::fs::rename(&next, path).unwrap();
        }
        fs.limit_next_pass(Some(limit(4)), Default::default());
        let report = read_pass(&mut fs, &sources, 100).await;
        let read = sources_read(&report);
        assert_eq!(
            read.len(),
            4,
            "8 same-length replacements with a bound of 4: read {read:?}"
        );
        // The 4 read are at their end and not counted: the next pass, with
        // the same bound, reads the 4 left.
        fs.limit_next_pass(Some(limit(4)), Default::default());
        let report = read_pass(&mut fs, &sources, 100).await;
        assert_eq!(sources_read(&report).len(), 4, "the other 4 replacements");
    }

    /// Review of #1046: the exemption for a read of the file the cursor last
    /// saw at its end let a file rewritten in place, the same inode and
    /// length with other bytes, through: its read restarts at byte 0 and
    /// returns records. Such a read takes from the bound after it is made,
    /// and is dropped unapplied when none is left.
    #[cfg(unix)]
    #[tokio::test]
    async fn files_rewritten_in_place_to_the_same_length_are_bounded() {
        use std::os::unix::fs::MetadataExt;
        let dir = tempfile::tempdir().unwrap();
        let paths: Vec<String> = (0..8)
            .map(|n| {
                let path = dir.path().join(format!("f{n:02}.log"));
                std::fs::write(&path, format!("file-{n}\n")).unwrap();
                path.to_string_lossy().into_owned()
            })
            .collect();
        let mut fs = FileSource::new(paths.clone(), TelemetryFormat::Raw, false);
        let sources: Vec<DiscoveredSource> = paths.iter().map(|p| src(p.as_str())).collect();
        let report = read_pass(&mut fs, &sources, 100).await;
        assert_eq!(sources_read(&report).len(), 8);
        // Past a coarse filesystem clock's tick, so every rewrite moves the
        // mtime and no file is skipped as unchanged.
        tokio::time::sleep(Duration::from_millis(50)).await;
        for (n, path) in paths.iter().enumerate() {
            let inode = std::fs::metadata(path).unwrap().ino();
            std::fs::write(path, format!("FILE-{n}\n")).unwrap();
            assert_eq!(
                std::fs::metadata(path).unwrap().ino(),
                inode,
                "rewritten in place"
            );
        }
        fs.limit_next_pass(Some(limit(4)), Default::default());
        let report = read_pass(&mut fs, &sources, 100).await;
        let read = sources_read(&report);
        assert_eq!(
            read.len(),
            4,
            "8 in-place rewrites of the same length with a bound of 4: read {read:?}"
        );
        for outcome in &report.outcomes {
            if let Ok(reads) = &outcome.result {
                for r in reads.iter().filter(|r| !r.records.is_empty()) {
                    assert_eq!(r.records.len(), 1);
                    assert!(r.records[0].starts_with(b"FILE-"), "the new bytes, from 0");
                }
            }
        }
        // The files left were not applied: the next pass reads their new
        // bytes from byte 0.
        fs.limit_next_pass(Some(limit(4)), Default::default());
        let report = read_pass(&mut fs, &sources, 100).await;
        assert_eq!(sources_read(&report).len(), 4, "the other 4 rewrites");
    }

    /// Codex review of #1046: an exempt read (the file the cursor last saw,
    /// at its end) let its turn pass before it read, and took its slot when
    /// the read finished. A file rewritten in place, whose read restarts at
    /// byte 0, then raced the jobs after it for the room, and a later file
    /// that keeps growing could take the room first on every pass, so the
    /// rewrite was dropped every time, even on the pass that started with
    /// it. It now keeps its turn while it reads and decides at it: in start
    /// order, as every other read.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_rewritten_file_keeps_its_place_ahead_of_a_growing_one() {
        use std::os::unix::fs::MetadataExt;
        let dir = tempfile::tempdir().unwrap();
        let rewritten = dir.path().join("f00.log").to_string_lossy().into_owned();
        let growing = dir.path().join("f01.log").to_string_lossy().into_owned();
        // Large, so its read is the slower of the two.
        let body: String = (0..20_000).map(|i| format!("line-{i:05}\n")).collect();
        std::fs::write(&rewritten, &body).unwrap();
        std::fs::write(&growing, "first\n").unwrap();
        let paths = vec![rewritten.clone(), growing.clone()];
        let mut fs = FileSource::new(paths.clone(), TelemetryFormat::Raw, false);
        let sources: Vec<DiscoveredSource> = paths.iter().map(|p| src(p.as_str())).collect();
        // Read both to their ends (max_records covers every line).
        let report = read_pass(&mut fs, &sources, 100_000).await;
        assert_eq!(sources_read(&report), vec![0, 1]);
        tokio::time::sleep(Duration::from_millis(50)).await;
        let inode = std::fs::metadata(&rewritten).unwrap().ino();
        std::fs::write(&rewritten, body.to_uppercase()).unwrap();
        assert_eq!(std::fs::metadata(&rewritten).unwrap().ino(), inode);
        append(&growing, &"x".repeat(100));
        // Room for one read only: the first decided takes it by the floor.
        let one = PassLimit { files: 4, bytes: 1 };
        fs.limit_next_pass(Some(one), Default::default());
        let report = read_pass(&mut fs, &sources, 100).await;
        assert_eq!(
            sources_read(&report),
            vec![0],
            "the rewrite, first in start order, takes the one read"
        );
        assert_eq!(fs.pass_resume.as_deref(), Some(growing.as_str()));
        // The growing file was left untouched, and the next pass starts
        // with it.
        fs.limit_next_pass(Some(one), Default::default());
        let report = read_pass(&mut fs, &sources, 100).await;
        assert_eq!(sources_read(&report), vec![1], "then the growing file");
    }

    /// #736: a pass that leaves files for a later one counts them, and says
    /// so once at debug; a pass that leaves none counts none and says
    /// nothing.
    #[tokio::test]
    async fn a_pass_counts_the_files_it_left_and_says_so_only_when_it_left_some() {
        let deferred = "file_cycle_deferred";
        let dir = tempfile::tempdir().unwrap();
        let paths = files_in(dir.path(), 3, |i| format!("file-{i}\n"));
        let mut fs = FileSource::new(paths.clone(), TelemetryFormat::Raw, false);
        let (events, _guard) = Events::capture();
        assert_eq!(bounded_pass(&mut fs, &paths, limit(1)).await, vec![0]);
        assert_eq!(
            fs.files_left_last_pass(),
            2,
            "three files with new data and a bound of one"
        );
        assert_eq!(events.levels(deferred), [tracing::Level::DEBUG]);
        // Unbounded: the two left are read, and none is left.
        let sources: Vec<DiscoveredSource> = paths.iter().map(|p| src(p.as_str())).collect();
        let report = read_pass(&mut fs, &sources, 100).await;
        assert_eq!(sources_read(&report), vec![1, 2]);
        assert_eq!(fs.files_left_last_pass(), 0);
        assert_eq!(
            events.levels(deferred),
            [tracing::Level::DEBUG],
            "a pass that left no file said it left some"
        );
    }

    /// #736: only a read that can return records takes from a pass's bound.
    /// A file at its end (the file the cursor last saw, as long as where the
    /// cursor reads, but with a new mtime, so the stat cannot skip it and it
    /// is opened) and an empty file are read without a slot. A pass with no
    /// room for new files, as the shutdown flush is, leaves neither of them
    /// for a later pass.
    #[tokio::test]
    async fn files_at_their_end_and_empty_files_take_nothing_from_the_bound() {
        let dir = tempfile::tempdir().unwrap();
        let mut paths = files_in(dir.path(), 2, |i| format!("file-{i}\n"));
        let mut fs = FileSource::new(paths.clone(), TelemetryFormat::Raw, false);
        assert_eq!(bounded_pass(&mut fs, &paths, limit(4)).await, vec![0, 1]);
        for path in &paths {
            std::fs::File::options()
                .write(true)
                .open(path)
                .unwrap()
                .set_modified(
                    std::time::SystemTime::UNIX_EPOCH + Duration::from_secs(1_000_000_000),
                )
                .unwrap();
        }
        let empty = dir.path().join("g00.log");
        std::fs::write(&empty, "").unwrap();
        paths.push(empty.to_string_lossy().into_owned());
        let shut = PassLimit {
            files: 0,
            bytes: usize::MAX,
        };
        assert_eq!(
            bounded_pass(&mut fs, &paths, shut).await,
            Vec::<usize>::new()
        );
        assert_eq!(
            fs.files_left_last_pass(),
            0,
            "files with nothing to read were left for a later pass"
        );
        assert!(!fs.left_files_unread());
    }

    /// #736: a read of the file the cursor last saw holds a slot of the
    /// bytes above its cursor while it runs, and keeps the bytes of the
    /// records it returned. Two appends of 5 bytes fit a room of 12
    /// together. An append of a 5-byte line and 20 unterminated bytes holds
    /// 25 while it is read, so after a read that kept 5 it does not fit,
    /// though it would return only 5.
    #[tokio::test]
    async fn a_read_holds_the_bytes_above_its_cursor_until_it_settles() {
        let dir = tempfile::tempdir().unwrap();
        let paths = files_in(dir.path(), 2, |i| format!("seed{i}\n"));
        let mut fs = FileSource::new(paths.clone(), TelemetryFormat::Raw, false);
        assert_eq!(bounded_pass(&mut fs, &paths, limit(4)).await, vec![0, 1]);
        let room = PassLimit {
            files: 4,
            bytes: 12,
        };
        append(&paths[0], "aaaa");
        append(&paths[1], "bbbb");
        assert_eq!(
            bounded_pass(&mut fs, &paths, room).await,
            vec![0, 1],
            "5 bytes and 5 more fit 12"
        );
        append(&paths[0], "cccc");
        std::fs::OpenOptions::new()
            .append(true)
            .open(&paths[1])
            .unwrap()
            .write_all(format!("dddd\n{}", "x".repeat(20)).as_bytes())
            .unwrap();
        assert_eq!(
            bounded_pass(&mut fs, &paths, room).await,
            vec![0],
            "25 bytes held after 5 kept do not fit 12"
        );
        assert_eq!(fs.pass_resume.as_deref(), Some(paths[1].as_str()));
    }

    /// Review of #1046: a file replaced by another of the same length is not
    /// the file the cursor last saw at its end, and its read starts again
    /// from byte 0. It takes a slot before it is read, sized at the whole
    /// new file, rather than reading first and keeping the bytes it
    /// returned: two such files of 28 bytes, of which only the first 7 are a
    /// whole line, do not both fit a room of 14.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_same_length_replacement_holds_its_whole_length_while_it_is_read() {
        let dir = tempfile::tempdir().unwrap();
        // 28 bytes each: "file-N\n", then 20 bytes and a newline.
        let paths = files_in(dir.path(), 2, |i| format!("file-{i}\n{}\n", "a".repeat(20)));
        let mut fs = FileSource::new(paths.clone(), TelemetryFormat::Raw, false);
        assert_eq!(bounded_pass(&mut fs, &paths, limit(4)).await, vec![0, 1]);
        for (n, path) in paths.iter().enumerate() {
            // A new file of the same 28 bytes: a 7-byte line, then 21
            // unterminated bytes.
            let next = dir.path().join(format!("next-{n:02}"));
            std::fs::write(&next, format!("FILE-{n}\n{}", "z".repeat(21))).unwrap();
            std::fs::rename(&next, path).unwrap();
        }
        let room = PassLimit {
            files: 4,
            bytes: 14,
        };
        assert_eq!(bounded_pass(&mut fs, &paths, room).await, vec![0]);
    }

    /// #736: a job whose file is skipped as unchanged passes its turn
    /// without taking a slot, so the jobs after it still get theirs. Were the
    /// turn kept, the next file would wait for it for ever (here, until the
    /// pass's deadline).
    #[tokio::test]
    async fn a_file_skipped_as_unchanged_passes_its_turn_to_the_next() {
        let dir = tempfile::tempdir().unwrap();
        let paths = files_in(dir.path(), 2, |i| format!("file-{i}\n"));
        let mut fs = FileSource::new(paths.clone(), TelemetryFormat::Raw, false);
        assert_eq!(bounded_pass(&mut fs, &paths, limit(4)).await, vec![0, 1]);
        append(&paths[1], "more");
        assert_eq!(bounded_pass(&mut fs, &paths, limit(4)).await, vec![1]);
    }

    // ---- rotation and truncation (#558) -------------------------------------

    /// `logrotate` renames the file and starts a new one at the same path. The
    /// cursor's position belongs to the OLD file; it must not be applied to the
    /// new one. The new file is deliberately LONGER than the old read position,
    /// the case that used to lose data silently: the read resumed in the middle
    /// of it and everything before that byte was never archived.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_rotated_file_is_read_from_byte_zero_even_when_it_outgrows_the_old_position() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("app.log").to_string_lossy().into_owned();
        std::fs::write(&path, "aaa\nbbb\n").unwrap(); // 8 bytes
        let mut fs = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, false);

        let first = fs
            .read_batch_candidates(&src(&path), 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        fs.commit_progress(&first[0].progress_end).await.unwrap();
        assert_eq!(first[0].records.len(), 2);

        // Rotate: the old file keeps its inode under another name.
        std::fs::rename(&path, format!("{path}.1")).unwrap();
        let fresh: String = (0..50).map(|i| format!("new-{i}\n")).collect();
        assert!(fresh.len() > 8, "longer than the old read position");
        std::fs::write(&path, &fresh).unwrap();

        let after = fs
            .read_batch_candidates(&src(&path), 1000, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        assert_eq!(
            after[0].records.len(),
            50,
            "every line of the new file, not the tail after byte 8"
        );
        assert_eq!(after[0].records[0], b"new-0".to_vec());
        let ProgressMarker::File { start_byte, .. } = after[0].progress_start else {
            panic!("a file marker");
        };
        assert_eq!(
            start_byte, 0,
            "the marker describes the bytes actually read"
        );
    }

    /// `copytruncate` and an in-place truncate keep the inode: only the length
    /// betrays them.
    #[tokio::test]
    async fn a_truncated_file_is_read_from_byte_zero() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("app.log").to_string_lossy().into_owned();
        std::fs::write(&path, "aaa\nbbb\nccc\n").unwrap(); // 12 bytes
        let mut fs = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, false);
        let first = fs
            .read_batch_candidates(&src(&path), 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        fs.commit_progress(&first[0].progress_end).await.unwrap();

        // Truncate in place (same inode) and write something shorter.
        std::fs::OpenOptions::new()
            .write(true)
            .truncate(true)
            .open(&path)
            .unwrap()
            .write_all(b"zzz\n")
            .unwrap();

        let after = fs
            .read_batch_candidates(&src(&path), 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        assert_eq!(after[0].records, vec![b"zzz".to_vec()]);
        let ProgressMarker::File { start_byte, .. } = after[0].progress_start else {
            panic!("a file marker");
        };
        assert_eq!(start_byte, 0);
    }

    /// A batch read BEFORE the truncation commits after the cursor has already
    /// restarted. Its offset (12) means nothing in the new file (4 bytes); if the
    /// commit moved the cursor there, the next appends to the new file would
    /// be skipped.
    #[tokio::test]
    async fn a_commit_from_before_a_truncation_does_not_move_the_cursor() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("app.log").to_string_lossy().into_owned();
        std::fs::write(&path, "aaa\nbbb\nccc\n").unwrap();
        let mut fs = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, false);
        let old = fs
            .read_batch_candidates(&src(&path), 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        let old_end = old[0].progress_end.clone();

        std::fs::OpenOptions::new()
            .write(true)
            .truncate(true)
            .open(&path)
            .unwrap()
            .write_all(b"zzz\n")
            .unwrap();
        let fresh = fs
            .read_batch_candidates(&src(&path), 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        assert_eq!(fresh[0].records, vec![b"zzz".to_vec()]);

        // The pre-truncation batch verifies and commits late.
        fs.commit_progress(&old_end).await.unwrap();
        assert_eq!(
            fs.cursors[&path].read_byte, 4,
            "still at the end of the new file"
        );

        // New appends are read, not skipped.
        std::fs::OpenOptions::new()
            .append(true)
            .open(&path)
            .unwrap()
            .write_all(b"yyy\n")
            .unwrap();
        let next = fs
            .read_batch_candidates(&src(&path), 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        assert_eq!(next[0].records, vec![b"yyy".to_vec()]);
    }

    /// A range can only be re-read from the file it was read from.
    #[cfg(unix)]
    #[tokio::test]
    async fn replay_refuses_a_range_from_a_file_that_was_rotated_or_truncated() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("app.log").to_string_lossy().into_owned();
        std::fs::write(&path, "aaa\nbbb\nccc\n").unwrap();
        let mut fs = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, false);
        let read = fs
            .read_batch_candidates(&src(&path), 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        let start = read[0].progress_start.clone();

        // Intact: the rewind is accepted.
        fs.replay_from_marker(&start).await.unwrap();

        // Truncated below the range start's neighbourhood.
        let ProgressMarker::File {
            path: p,
            inode,
            file_size,
            mtime,
            ..
        } = start.clone()
        else {
            panic!("a file marker");
        };
        let beyond = ProgressMarker::File {
            path: p.clone(),
            inode,
            start_byte: 12,
            end_byte: 12,
            file_size,
            mtime: mtime.clone(),
            content_fingerprint: None,
            tail_fingerprint: None,
            ctime: None,
            prefix_digest: None,
            born: None,
        };
        std::fs::write(&path, "z\n").unwrap();
        let err = fs
            .replay_from_marker(&beyond)
            .await
            .unwrap_err()
            .to_string();
        assert!(err.contains("truncated"), "{err}");

        // Rotated: a different file at the same path.
        std::fs::rename(&path, format!("{path}.1")).unwrap();
        std::fs::write(&path, "fresh content here\n").unwrap();
        let err = fs.replay_from_marker(&start).await.unwrap_err().to_string();
        assert!(err.contains("identity changed"), "{err}");
    }

    /// A bounded read of a backlog leaves the cursor far behind the end of the
    /// file. A truncation that then leaves the file longer than the read
    /// position but shorter than it was passed a read-position-only test, and
    /// the read resumed in the middle of the new content.
    #[tokio::test]
    async fn a_truncation_to_above_the_read_position_is_still_detected() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("app.log").to_string_lossy().into_owned();
        let backlog: String = (0..10).map(|i| format!("old-{i}\n")).collect(); // 60 bytes
        std::fs::write(&path, &backlog).unwrap();
        let mut fs = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, false);
        // Two records only: the cursor stops at byte 12 of 60.
        let first = fs
            .read_batch_candidates(&src(&path), 2, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        assert_eq!(first[0].records.len(), 2);

        // Truncated in place and rewritten to 30 bytes: above the read position
        // (12), below the length last seen (60).
        let fresh: String = (0..5).map(|i| format!("new-{i}\n")).collect(); // 30 bytes
        std::fs::OpenOptions::new()
            .write(true)
            .truncate(true)
            .open(&path)
            .unwrap()
            .write_all(fresh.as_bytes())
            .unwrap();

        let after = fs
            .read_batch_candidates(&src(&path), 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        assert_eq!(
            after[0].records.len(),
            5,
            "all of the new content, not the tail after byte 12"
        );
        assert_eq!(after[0].records[0], b"new-0".to_vec());
    }

    /// A `copytruncate`d file that has REGROWN past an old range's end looks,
    /// by inode and length, exactly as it did when that range was read. The
    /// batch read before the truncation then finishes uploading, and a commit
    /// judged by the file as it is now carries the restarted cursor to the old
    /// offset, skipping the bytes in between (review of #564). The record of
    /// which generation each range was read in catches it.
    #[tokio::test]
    async fn a_pre_truncation_commit_cannot_move_the_cursor_after_the_file_regrows() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("app.log").to_string_lossy().into_owned();
        let old: String = (0..10).map(|i| format!("old-{i}\n")).collect(); // 60 bytes
        std::fs::write(&path, &old).unwrap();
        let mut fs = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, false);
        let first = fs
            .read_batch_candidates(&src(&path), 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        let old_end = first[0].progress_end.clone();

        // Truncated in place and rewritten: the cursor restarts at byte 0.
        let fresh: String = (0..5).map(|i| format!("new-{i}\n")).collect(); // 30 bytes
        std::fs::write(&path, &fresh).unwrap();
        let second = fs
            .read_batch_candidates(&src(&path), 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        assert_eq!(second[0].records.len(), 5);

        // The file regrows to MORE than the old range's end before the old
        // batch's commit lands: by inode and length it now looks current.
        let more: String = (5..12).map(|i| format!("new-{i}\n")).collect(); // +42 bytes
        std::fs::OpenOptions::new()
            .append(true)
            .open(&path)
            .unwrap()
            .write_all(more.as_bytes())
            .unwrap();
        fs.commit_progress(&old_end).await.unwrap();

        let third = fs
            .read_batch_candidates(&src(&path), 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        assert_eq!(
            third[0].records.len(),
            7,
            "the bytes appended since the restart are read; the stale commit \
             must not have moved the cursor to byte 60 and skipped them"
        );
        assert_eq!(third[0].records[0], b"new-5".to_vec());
    }

    /// Review of #564: a read that finds the file truncated and then FAILS (the
    /// new content's first line is over `max_bytes`) used to drop what it
    /// found. The cursor kept the old position and the old observed length;
    /// once the file regrew past that length the next read saw no truncation
    /// at all and resumed at the old offset, and a pre-truncation commit
    /// moved the cursor there too.
    #[tokio::test]
    async fn a_truncation_found_by_a_read_that_then_fails_still_restarts_the_cursor() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("app.log").to_string_lossy().into_owned();
        let old: String = (0..10).map(|i| format!("old-{i}\n")).collect(); // 60 bytes
        std::fs::write(&path, &old).unwrap();
        let mut fs = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, false);
        let first = fs
            .read_batch_candidates(&src(&path), 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        let old_end = first[0].progress_end.clone();

        // Truncated in place; the new content's first line is over budget.
        std::fs::write(&path, format!("{}\n", "x".repeat(30))).unwrap();
        assert!(fs
            .read_batch_candidates(&src(&path), 100, 20, Duration::ZERO)
            .await
            .is_err());

        // Rewritten again, now longer than the old content (84 > 60), and
        // the batch read before the truncation commits.
        let fresh: String = (0..12).map(|i| format!("new-{i:02}\n")).collect();
        std::fs::write(&path, &fresh).unwrap();
        fs.commit_progress(&old_end).await.unwrap();

        let next = fs
            .read_batch_candidates(&src(&path), 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        assert_eq!(
            next[0].records.len(),
            12,
            "the new content is read from byte 0, not from the old offset 60"
        );
        assert_eq!(next[0].records[0], b"new-00".to_vec());
    }

    /// `delete_after_commit` removes a source file once a batch reaching its
    /// end commits. A batch read BEFORE a truncation commits afterwards, with
    /// an end beyond the new length: the inode is unchanged and `end >= size`
    /// holds, so the stale commit deleted the new, unarchived content.
    #[tokio::test]
    async fn a_stale_commit_does_not_delete_a_truncated_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("app.log").to_string_lossy().into_owned();
        std::fs::write(&path, "aaa\nbbb\nccc\n").unwrap();
        // No quiet period (#619): this test is about which commit may delete,
        // not about how long a fully archived file waits.
        let mut fs = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, true)
            .with_delete_quiet_period(Duration::ZERO);
        let old = fs
            .read_batch_candidates(&src(&path), 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        let old_end = old[0].progress_end.clone();

        // Truncated in place, then rewritten shorter.
        std::fs::OpenOptions::new()
            .write(true)
            .truncate(true)
            .open(&path)
            .unwrap()
            .write_all(b"zzz\n")
            .unwrap();
        fs.commit_progress(&old_end).await.unwrap();
        assert!(
            std::path::Path::new(&path).exists(),
            "the new content has not been archived and must not be deleted"
        );

        // The control: a commit that really reaches the end of the file it was
        // read from still deletes it.
        let fresh = fs
            .read_batch_candidates(&src(&path), 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        fs.commit_progress(&fresh[0].progress_end).await.unwrap();
        assert!(
            !std::path::Path::new(&path).exists(),
            "archived, so removed"
        );
    }

    /// After `delete_after_commit` removes a fully archived file, a new file at
    /// the same path may be handed the freed inode number, and an inode check
    /// cannot tell it from the one it replaced. The cursor must not outlive
    /// the file: a stale read position applied to the new file would skip its
    /// beginning (#558).
    #[tokio::test]
    async fn deleting_an_archived_file_drops_its_cursor() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("app.log").to_string_lossy().into_owned();
        std::fs::write(&path, "aaa\nbbb\n").unwrap();
        // No quiet period (#619): the cursor, not the wait, is under test.
        let mut fs = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, true)
            .with_delete_quiet_period(Duration::ZERO);
        let read = fs
            .read_batch_candidates(&src(&path), 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        assert!(fs.cursors.contains_key(&path));
        fs.commit_progress(&read[0].progress_end).await.unwrap();
        assert!(
            !std::path::Path::new(&path).exists(),
            "archived, so removed"
        );
        assert!(
            !fs.cursors.contains_key(&path),
            "the cursor described a file that no longer exists"
        );

        // A new file at the path is read from its first byte.
        std::fs::write(&path, "ccc\nddd\neee\n").unwrap();
        let fresh = fs
            .read_batch_candidates(&src(&path), 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        assert_eq!(fresh[0].records.len(), 3);
    }

    /// A range that starts early enough to fit in what is left of a truncated
    /// file must still not be replayed: the bytes there are not the ones read.
    #[tokio::test]
    async fn replay_refuses_a_file_shorter_than_it_was_when_the_range_was_read() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("app.log").to_string_lossy().into_owned();
        std::fs::write(&path, "aaa\nbbb\nccc\nddd\n").unwrap(); // 16 bytes
        let mut fs = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, false);
        let read = fs
            .read_batch_candidates(&src(&path), 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        let start = read[0].progress_start.clone();
        let ProgressMarker::File { file_size, .. } = &start else {
            panic!("a file marker");
        };
        assert_eq!(
            *file_size, 16,
            "the start marker records the length the file had when it was read"
        );

        // Truncated to 8 bytes: byte 0 is still inside the file.
        std::fs::OpenOptions::new()
            .write(true)
            .truncate(true)
            .open(&path)
            .unwrap()
            .write_all(b"zzz\nyyy\n")
            .unwrap();
        let err = fs.replay_from_marker(&start).await.unwrap_err().to_string();
        assert!(err.contains("truncated"), "{err}");
    }

    /// A restart seeded from a bounded read: the committed offset (12) sits far
    /// behind the end of the 60-byte file the batch saw. If `copytruncate`
    /// rewrote the file to 30 bytes while the engine was down, 30 is above the
    /// offset and passed an offset-only test, so the restart resumed at 12 and
    /// the new file's first 12 bytes were never archived (review of #564). The
    /// size the committed batch observed catches it.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_seed_that_remembers_the_observed_size_catches_a_truncation_above_the_offset() {
        use std::os::unix::fs::MetadataExt;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("app.log").to_string_lossy().into_owned();
        let fresh: String = (0..5).map(|i| format!("new-{i}\n")).collect(); // 30 bytes
        std::fs::write(&path, &fresh).unwrap();
        let inode = std::fs::metadata(&path).unwrap().ino();

        let mut with_size = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, false);
        with_size.seed_committed_from(&path, 12, Some(inode), Some(60), None, None);
        let got = with_size
            .read_batch_candidates(&src(&path), 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        assert_eq!(
            got[0].records.len(),
            5,
            "the file shrank from the 60 bytes the batch saw: it is read from byte 0"
        );

        // Without the size the offset alone cannot tell: this is the old,
        // lossy behaviour, kept for markers that record no size.
        let mut without = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, false);
        without.seed_committed_from(&path, 12, Some(inode), None, None, None);
        let got = without
            .read_batch_candidates(&src(&path), 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        assert_eq!(got[0].records.len(), 3, "resumes at byte 12");
    }

    /// Review of #564: the process crashes after a post-copytruncate batch
    /// reached VERIFIED but before it committed. Startup seeds the cursor
    /// from the newest COMMITTED row - the previous generation's, at byte
    /// 60 - and recovery then commits the newer batch, which ends at 21. The
    /// file has meanwhile regrown past 60. The next read must resume at 21;
    /// keeping the seeded head would skip 21..60.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_recovered_commit_below_the_seed_restarts_the_read_head_there() {
        use std::os::unix::fs::MetadataExt;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("app.log").to_string_lossy().into_owned();
        let content: String = (0..12).map(|i| format!("new-{i:02}\n")).collect(); // 84 bytes
        std::fs::write(&path, &content).unwrap();
        let inode = std::fs::metadata(&path).unwrap().ino();

        let mut fs = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, false);
        // The previous generation's committed row: byte 60 of a 60-byte file.
        fs.seed_committed_from(&path, 60, Some(inode), Some(60), None, None);
        // The newer generation's VERIFIED batch: bytes 0..21 of a 21-byte file.
        let recovered = ProgressMarker::File {
            path: path.clone(),
            inode: Some(inode),
            start_byte: 0,
            end_byte: 21,
            file_size: 21,
            mtime: String::new(),
            content_fingerprint: None,
            tail_fingerprint: None,
            ctime: None,
            prefix_digest: None,
            born: None,
        };
        fs.commit_progress(&recovered).await.unwrap();

        let next = fs
            .read_batch_candidates(&src(&path), 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        assert_eq!(
            next[0].records.first().map(Vec::as_slice),
            Some(b"new-03".as_slice()),
            "resumed somewhere other than byte 21, the end of the recovered batch"
        );
        assert_eq!(next[0].records.len(), 9);
    }

    /// Review of #564: the recovered batch is a LEGACY marker with no inode.
    /// Restarting the head must not forget the inode the seed knew - the
    /// commit was judged current against that file - or a rotation to a file
    /// at least as long as the batch goes unseen and the new file is read
    /// from byte 21, skipping its first lines.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_legacy_recovered_commit_keeps_the_inode_so_a_rotation_is_still_seen() {
        use std::os::unix::fs::MetadataExt;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("app.log").to_string_lossy().into_owned();
        let content: String = (0..12).map(|i| format!("old-{i:02}\n")).collect(); // 84 bytes
        std::fs::write(&path, &content).unwrap();
        let inode = std::fs::metadata(&path).unwrap().ino();

        let mut fs = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, false);
        fs.seed_committed_from(&path, 60, Some(inode), Some(60), None, None);
        let recovered = ProgressMarker::File {
            path: path.clone(),
            inode: None,
            start_byte: 0,
            end_byte: 21,
            file_size: 21,
            mtime: String::new(),
            content_fingerprint: None,
            tail_fingerprint: None,
            ctime: None,
            prefix_digest: None,
            born: None,
        };
        fs.commit_progress(&recovered).await.unwrap();

        // Rotated: a new file, longer than the batch, at the same path.
        std::fs::rename(&path, format!("{path}.1")).unwrap();
        let fresh: String = (0..12).map(|i| format!("new-{i:02}\n")).collect();
        std::fs::write(&path, &fresh).unwrap();

        let next = fs
            .read_batch_candidates(&src(&path), 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        assert_eq!(
            next[0].records.first().map(Vec::as_slice),
            Some(b"new-00".as_slice()),
            "the rotated file must be read from byte 0"
        );
        assert_eq!(next[0].records.len(), 12);
    }

    /// The restart seed names the file its offset came from. A cursor seeded
    /// from the OLD file's high-water mark must not be applied to the file that
    /// replaced it, and one seeded from the file still there resumes.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_seed_resumes_the_same_file_and_restarts_a_replaced_one() {
        use std::os::unix::fs::MetadataExt;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("app.log").to_string_lossy().into_owned();
        std::fs::write(&path, "aaa\nbbb\nccc\n").unwrap();
        let inode = std::fs::metadata(&path).unwrap().ino();

        // Same file: resume after the committed 8 bytes.
        let mut same = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, false);
        same.seed_committed_from(&path, 8, Some(inode), None, None, None);
        let got = same
            .read_batch_candidates(&src(&path), 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        assert_eq!(
            got[0].records,
            vec![b"ccc".to_vec()],
            "resumes after byte 8"
        );

        // The ledger remembers a different inode: the file at the path is new.
        let mut replaced = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, false);
        replaced.seed_committed_from(&path, 8, Some(inode + 1_000_000), None, None, None);
        let got = replaced
            .read_batch_candidates(&src(&path), 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        assert_eq!(
            got[0].records.len(),
            3,
            "the replaced file is read from byte 0"
        );

        // A legacy row with no inode behaves as before.
        let mut legacy = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, false);
        legacy.seed_committed_from(&path, 8, None, None, None, None);
        let got = legacy
            .read_batch_candidates(&src(&path), 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        assert_eq!(got[0].records, vec![b"ccc".to_vec()]);
    }
    /// The cursor is per path, so after a rotation it describes the CURRENT
    /// file. Its position must not be reported for an old inode's marker
    /// (review of #563): recovery would treat that old range as handled.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_read_position_is_only_reported_for_the_file_the_cursor_is_in() {
        use std::os::unix::fs::MetadataExt;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("app.log").to_string_lossy().into_owned();
        std::fs::write(&path, "aaa\nbbb\nccc\n").unwrap();
        let inode = std::fs::metadata(&path).unwrap().ino();
        let marker = |inode: Option<u64>| ProgressMarker::File {
            path: path.clone(),
            inode,
            start_byte: 4,
            end_byte: 8,
            file_size: 12,
            mtime: String::new(),
            content_fingerprint: None,
            tail_fingerprint: None,
            ctime: None,
            prefix_digest: None,
            born: None,
        };
        let mut fs = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, false);
        // Nothing replayed or read yet: no identity, so nothing to report for a
        // marker that names a file.
        assert_eq!(fs.read_position(&marker(Some(inode))), None);
        fs.replay_from_marker(&marker(Some(inode))).await.unwrap();
        assert_eq!(fs.read_position(&marker(Some(inode))), Some(4));
        assert_eq!(
            fs.read_position(&marker(Some(inode + 1))),
            None,
            "another file's range is not placed by this cursor"
        );
        assert_eq!(
            fs.read_position(&marker(None)),
            Some(4),
            "a marker with no inode cannot be told apart, so it is placed"
        );
    }

    // ---- replacement at the same inode (#578) -------------------------------

    fn lines(reads: &[ReadResult]) -> Vec<String> {
        reads
            .iter()
            .flat_map(|read| &read.records)
            .map(|record| String::from_utf8_lossy(record).into_owned())
            .collect()
    }

    /// #578: a file rewritten in place - the same inode, and already as long
    /// as the old read position by the time it is next read - agrees with
    /// the old file by inode and by length. Resuming it at the old offset
    /// skipped its first lines. Its first bytes are what differ.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_same_inode_replacement_that_is_no_shorter_is_read_from_byte_zero() {
        use std::os::unix::fs::MetadataExt;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("app.log").to_string_lossy().into_owned();
        std::fs::write(&path, "old one\nold two\n").unwrap(); // 16 bytes
        let inode = std::fs::metadata(&path).unwrap().ino();
        let mut fs = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, false);
        let first = fs
            .read_batch_candidates(&src(&path), 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        assert_eq!(lines(&first), ["old one", "old two"]);

        // `std::fs::write` truncates and rewrites the SAME inode; by the next
        // read the new content is longer than the 16 bytes read.
        std::fs::write(&path, "NEW one\nNEW two\nNEW three\n").unwrap();
        assert_eq!(
            std::fs::metadata(&path).unwrap().ino(),
            inode,
            "the case under test keeps the inode"
        );
        let next = fs
            .read_batch_candidates(&src(&path), 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        assert_eq!(
            lines(&next),
            ["NEW one", "NEW two", "NEW three"],
            "the replacement must be read from byte 0, not resumed at the old file's \
             offset 16 (which hands out only its third line)"
        );
        assert_eq!(
            next[0].progress_end.content_fingerprint().map(|c| c.len),
            Some(26)
        );
    }

    /// #578, the irreversible half: the old batch commits after the file was
    /// replaced at the same inode by content of the same length. Inode,
    /// length and `end_byte >= size` all agree with the batch, and
    /// `delete_after_commit` deleted the unarchived replacement.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_commit_never_deletes_a_same_inode_replacement() {
        use std::os::unix::fs::MetadataExt;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("app.log").to_string_lossy().into_owned();
        std::fs::write(&path, "old one\nold two\n").unwrap();
        let inode = std::fs::metadata(&path).unwrap().ino();
        // No quiet period (#619), so only the content guard can keep it.
        let mut fs = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, true)
            .with_delete_quiet_period(Duration::ZERO);
        let read = fs
            .read_batch_candidates(&src(&path), 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();

        std::fs::write(&path, "NEW one\nNEW two\n").unwrap(); // same length
        assert_eq!(std::fs::metadata(&path).unwrap().ino(), inode);
        fs.commit_progress(&read[0].progress_end).await.unwrap();
        assert_eq!(
            std::fs::read_to_string(&path).ok().as_deref(),
            Some("NEW one\nNEW two\n"),
            "the replacement was never read; deleting it after the old batch's commit \
             loses it"
        );
    }

    /// #578, across a restart: the seed carries the fingerprint the last
    /// committed batch took, so a file replaced at the same inode while the
    /// engine was down - longer than the offset and than the length that
    /// batch saw - is read from byte 0. A seed from a row that recorded no
    /// fingerprint resumes as before.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_seed_with_a_fingerprint_restarts_a_file_replaced_at_the_same_inode() {
        use std::os::unix::fs::MetadataExt;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("app.log").to_string_lossy().into_owned();
        std::fs::write(&path, "NEW one\nNEW two\nNEW three\n").unwrap();
        let inode = std::fs::metadata(&path).unwrap().ino();
        let old = ContentFingerprint::of(b"old one\nold two\n");

        let mut seeded = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, false);
        seeded.seed_committed_from(&path, 16, Some(inode), Some(16), old, None);
        let reads = seeded
            .read_batch_candidates(&src(&path), 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        assert_eq!(lines(&reads), ["NEW one", "NEW two", "NEW three"]);

        let mut legacy = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, false);
        legacy.seed_committed_from(&path, 16, Some(inode), Some(16), None, None);
        let reads = legacy
            .read_batch_candidates(&src(&path), 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        assert_eq!(
            lines(&reads),
            ["NEW three"],
            "a legacy row is judged by inode and length, exactly as before"
        );
    }

    /// A file under one page fingerprints all of itself, so the fingerprint
    /// grows with it; each read checks the last one against the file's first
    /// bytes, and an append is never mistaken for a replacement. A file that
    /// was empty at a read has no fingerprint and proves nothing.
    #[tokio::test]
    async fn a_small_file_that_grows_is_one_file_and_an_empty_one_has_no_fingerprint() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("app.log").to_string_lossy().into_owned();
        std::fs::write(&path, "").unwrap();
        let mut fs = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, false);
        async fn read(fs: &mut FileSource, path: &str) -> (Vec<String>, ProgressMarker) {
            let reads = fs
                .read_batch_candidates(&src(path), 100, 1 << 20, Duration::ZERO)
                .await
                .unwrap();
            (lines(&reads), reads[0].progress_end.clone())
        }
        let (got, marker) = read(&mut fs, &path).await;
        assert!(got.is_empty());
        assert_eq!(marker.content_fingerprint(), None, "an empty file");
        let mut earlier: Option<ProgressMarker> = None;

        let mut expected = Vec::new();
        for i in 0..300 {
            // Grows past one page over the loop.
            let line = format!("line {i:04} padding padding\n");
            std::fs::OpenOptions::new()
                .append(true)
                .open(&path)
                .unwrap()
                .write_all(line.as_bytes())
                .unwrap();
            expected.push(line.trim_end().to_owned());
            let (got, marker) = read(&mut fs, &path).await;
            assert_eq!(got, [expected.last().unwrap().clone()], "append {i}");
            let len = marker.content_fingerprint().unwrap().len;
            let size = std::fs::metadata(&path).unwrap().len();
            assert_eq!(len, size.min(ContentFingerprint::MAX_LEN as u64));
            // Review of #578: an earlier read's fingerprint of another length
            // cannot be compared with the cursor's, so its position is not
            // claimed for it; at full length (both one page) it is.
            if let Some(earlier) = earlier.replace(marker.clone()) {
                let comparable = earlier.content_fingerprint().unwrap().len == len;
                assert_eq!(
                    fs.read_position(&earlier).is_some(),
                    comparable,
                    "append {i}: fingerprint lengths {} and {len}",
                    earlier.content_fingerprint().unwrap().len
                );
            }
        }
    }

    /// The rewind guard also judges content (#578): a range read before an
    /// in-place replacement is never replayed into the new file, and once a
    /// read has seen the replacement the range's position is not reported
    /// for it. Both files are over a page, so their fingerprints cover the
    /// same length and compare; under a page they would not (see
    /// `ContentFingerprint::same_content`) and the position falls back to
    /// the inode, as before.
    #[cfg(unix)]
    #[tokio::test]
    async fn replay_refuses_a_range_from_before_a_same_inode_replacement() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("app.log").to_string_lossy().into_owned();
        let page = |tag: &str, n: usize| -> String {
            (0..n).map(|i| format!("{tag} line {i:05}\n")).collect()
        };
        std::fs::write(&path, page("old", 400)).unwrap();
        let mut fs = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, false);
        let read = fs
            .read_batch_candidates(&src(&path), 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        let start = read[0].progress_start.clone();

        std::fs::write(&path, page("NEW", 500)).unwrap();
        let err = fs.replay_from_marker(&start).await.unwrap_err().to_string();
        assert!(err.contains("replaced at the same inode"), "{err}");

        // Once a read has seen the replacement, the old range's position is
        // not this cursor's to report.
        fs.read_batch_candidates(&src(&path), 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        assert_eq!(fs.read_position(&read[0].progress_end), None);
    }

    /// Review of #578 (Codex): startup seeds the cursor from file A, then
    /// recovers a VERIFIED batch read from B, A's replacement at the same
    /// inode, ending AT or ABOVE the seed. The commit is current (B is the
    /// file at the path), but the cursor kept A's fingerprint, so the next
    /// read took B for another replacement and archived its committed
    /// prefix again.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_recovered_commit_at_or_above_the_seed_adopts_the_replacements_fingerprint() {
        use std::os::unix::fs::MetadataExt;
        let a = "old one\nold two\n"; // 16 bytes
        let b = "NEW one\nNEW two\nNEW three\n"; // lines end at 8, 16, 26
        for end in [16u64, 26] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("app.log").to_string_lossy().into_owned();
            std::fs::write(&path, b).unwrap();
            let inode = std::fs::metadata(&path).unwrap().ino();
            let mut fs = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, false);
            fs.seed_committed_from(
                &path,
                16,
                Some(inode),
                Some(16),
                ContentFingerprint::of(a.as_bytes()),
                None,
            );
            let recovered = ProgressMarker::File {
                path: path.clone(),
                inode: Some(inode),
                start_byte: 0,
                end_byte: end,
                file_size: b.len() as u64,
                mtime: String::new(),
                content_fingerprint: ContentFingerprint::of(b.as_bytes()),
                tail_fingerprint: None,
                ctime: None,
                prefix_digest: None,
                born: None,
            };
            fs.commit_progress(&recovered).await.unwrap();
            std::fs::OpenOptions::new()
                .append(true)
                .open(&path)
                .unwrap()
                .write_all(b"NEW four\n")
                .unwrap();
            let reads = fs
                .read_batch_candidates(&src(&path), 100, 1 << 20, Duration::ZERO)
                .await
                .unwrap();
            let expected: &[&str] = if end == 16 {
                &["NEW three", "NEW four"]
            } else {
                &["NEW four"]
            };
            assert_eq!(
                lines(&reads),
                expected,
                "recovered end {end}: B's committed prefix [0,{end}) must not be read again"
            );
        }
    }

    /// Review of #578 (cubic): a LEGACY recovered commit - no inode in its
    /// marker - whose file was rotated before recovery ran. The commit cannot
    /// be judged by identity, so it passes; taking the CURRENT file's inode
    /// for the cursor then hid the rotation, and the next read resumed the
    /// new file at the old offset. The seed's inode is kept instead, whether
    /// the recovered end is below the seeded head or at or above it.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_legacy_recovered_commit_after_a_rotation_keeps_the_seeds_inode() {
        use std::os::unix::fs::MetadataExt;
        for (seed, end) in [(21u64, 60u64), (60, 21)] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("app.log").to_string_lossy().into_owned();
            let old: String = (0..12).map(|i| format!("old-{i:02}\n")).collect(); // 84 bytes
            std::fs::write(&path, &old).unwrap();
            let inode = std::fs::metadata(&path).unwrap().ino();
            let mut fs = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, false);
            fs.seed_committed_from(&path, seed, Some(inode), Some(84), None, None);

            // Rotated while the engine was down: a new file, longer than the
            // batch, already at the path when recovery commits.
            std::fs::rename(&path, format!("{path}.1")).unwrap();
            let fresh: String = (0..12).map(|i| format!("new-{i:02}\n")).collect();
            std::fs::write(&path, &fresh).unwrap();
            let recovered = ProgressMarker::File {
                path: path.clone(),
                inode: None,
                start_byte: 0,
                end_byte: end,
                file_size: end,
                mtime: String::new(),
                content_fingerprint: None,
                tail_fingerprint: None,
                ctime: None,
                prefix_digest: None,
                born: None,
            };
            fs.commit_progress(&recovered).await.unwrap();

            let next = fs
                .read_batch_candidates(&src(&path), 100, 1 << 20, Duration::ZERO)
                .await
                .unwrap();
            assert_eq!(
                lines(&next).first().map(String::as_str),
                Some("new-00"),
                "seed {seed}, recovered end {end}: the rotated-in file must be read from \
                 byte 0, not resumed at {end}"
            );
            assert_eq!(next[0].records.len(), 12);
        }
    }

    // ---- a failed range from a file rotated away since it was read (#621) ---

    /// One read pass over one path, through the per-source read.
    async fn read_one(fs: &mut FileSource, path: &str) -> Vec<ReadResult> {
        fs.read_batch_candidates(&src(path), 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap()
    }

    /// One read pass over one path, through the whole-adapter read the engine
    /// uses.
    async fn read_all_one(fs: &mut FileSource, path: &str) -> Vec<ReadResult> {
        let report = fs
            .read_all_batch_candidates(&[src(path)], 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        report
            .outcomes
            .into_iter()
            .flat_map(|outcome| outcome.result.unwrap())
            .collect()
    }

    fn file_marker(marker: &ProgressMarker) -> (Option<u64>, u64, u64) {
        let ProgressMarker::File {
            inode,
            start_byte,
            end_byte,
            ..
        } = marker
        else {
            panic!("a file marker");
        };
        (*inode, *start_byte, *end_byte)
    }

    /// #621: the batch fails after its file has been rotated away - renamed,
    /// then compressed and removed, as logrotate does with `compress` and no
    /// `delaycompress` - and a new file has taken the path. The rewind used to
    /// be refused and the range was never archived. The adapter still holds a
    /// descriptor on the file it read, and re-reads the range through it: the
    /// original bytes, under the original inode, then the new file from byte 0.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_failed_range_is_re_read_through_the_held_descriptor_after_its_file_is_rotated_away()
    {
        use std::os::unix::fs::MetadataExt;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("app.log").to_string_lossy().into_owned();
        std::fs::write(&path, "old 1\nold 2\nold 3\n").unwrap(); // 18 bytes
        let old_inode = std::fs::metadata(&path).unwrap().ino();
        let mut fs = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, false);
        let first = read_one(&mut fs, &path).await;
        assert_eq!(lines(&first), ["old 1", "old 2", "old 3"]);

        // The new file is created before the old one is removed, as logrotate
        // does: a filesystem may hand a freed inode to the next file created.
        let rotated = format!("{path}.1");
        std::fs::rename(&path, &rotated).unwrap();
        std::fs::write(&path, "new 1\n").unwrap();
        std::fs::remove_file(&rotated).unwrap();
        let new_inode = std::fs::metadata(&path).unwrap().ino();
        assert_ne!(old_inode, new_inode, "the test needs a real rotation");

        fs.replay_from_marker(&first[0].progress_start)
            .await
            .expect("the range is re-read through the descriptor still open on the old file");
        let again = read_one(&mut fs, &path).await;
        assert_eq!(
            lines(&again),
            ["old 1", "old 2", "old 3"],
            "the failed range, from the file it was read from"
        );
        assert_eq!(
            file_marker(&again[0].progress_end),
            (Some(old_inode), 0, 18)
        );
        fs.commit_progress(&again[0].progress_end).await.unwrap();

        let next = read_one(&mut fs, &path).await;
        assert_eq!(lines(&next), ["new 1"], "then the new file, from byte 0");
        assert_eq!(file_marker(&next[0].progress_end), (Some(new_inode), 0, 6));
        fs.commit_progress(&next[0].progress_end).await.unwrap();
        assert!(
            lines(&read_one(&mut fs, &path).await).is_empty(),
            "and nothing twice"
        );
    }

    /// #621: the batch failed while its file was still at the path, so the
    /// rewind was accepted - and the file was rotated before the re-read. The
    /// next read found another inode and restarted on the new file, and the
    /// range the engine had been told would be re-read never was, without an
    /// error. The rewound range is now re-read from the old file.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_rewind_accepted_before_a_rotation_is_still_re_read_from_the_old_file() {
        use std::os::unix::fs::MetadataExt;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("app.log").to_string_lossy().into_owned();
        std::fs::write(&path, "old 1\nold 2\n").unwrap(); // 12 bytes
        let old_inode = std::fs::metadata(&path).unwrap().ino();
        let mut fs = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, false);
        let first = read_all_one(&mut fs, &path).await;
        assert_eq!(lines(&first), ["old 1", "old 2"]);
        fs.replay_from_marker(&first[0].progress_start)
            .await
            .expect("the file is still at its path: an ordinary rewind");

        let rotated = format!("{path}.1");
        std::fs::rename(&path, &rotated).unwrap();
        std::fs::write(&path, "new 1\n").unwrap();
        std::fs::remove_file(&rotated).unwrap();

        let mut old = Vec::new();
        let mut new = Vec::new();
        for _ in 0..4 {
            for read in read_all_one(&mut fs, &path).await {
                if read.is_empty() {
                    continue;
                }
                let (inode, start, end) = file_marker(&read.progress_end);
                let got = lines(std::slice::from_ref(&read));
                if inode == Some(old_inode) {
                    old.push((start, end, got));
                } else {
                    new.push((start, end, got));
                }
                fs.commit_progress(&read.progress_end).await.unwrap();
            }
        }
        assert_eq!(
            old,
            vec![(0, 12, vec!["old 1".to_string(), "old 2".to_string()])],
            "the rewound range is re-read from the old file, once"
        );
        assert_eq!(new, vec![(0, 6, vec!["new 1".to_string()])]);
    }

    /// #621, across a restart: a fresh adapter holds no descriptor, so it
    /// looks for the file the range was read from beside its path - the same
    /// inode with the same first bytes, no shorter than when the range was
    /// read - and re-reads the range from there.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_restarted_adapter_finds_a_failed_range_in_the_file_it_was_rotated_to() {
        use std::os::unix::fs::MetadataExt;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("app.log").to_string_lossy().into_owned();
        std::fs::write(&path, "old 1\nold 2\n").unwrap(); // 12 bytes
        let old_inode = std::fs::metadata(&path).unwrap().ino();
        let start = {
            let mut fs = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, false);
            read_one(&mut fs, &path).await[0].progress_start.clone()
        }; // the engine stops

        std::fs::rename(&path, format!("{path}.1")).unwrap();
        std::fs::write(&path, "new 1\nnew 2\nnew 3\n").unwrap();

        let mut fs = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, false);
        fs.replay_from_marker(&start)
            .await
            .expect("the rotated file is found beside the path and proven to be the one read");
        let again = read_all_one(&mut fs, &path).await;
        assert_eq!(lines(&again), ["old 1", "old 2"]);
        assert_eq!(
            file_marker(&again[0].progress_end),
            (Some(old_inode), 0, 12)
        );
        fs.commit_progress(&again[0].progress_end).await.unwrap();
        let next = read_all_one(&mut fs, &path).await;
        assert_eq!(lines(&next), ["new 1", "new 2", "new 3"]);
    }

    /// #620 in the rotated-file proof: after a restart the search finds the
    /// rotated file by inode, and its first page and length agree with the
    /// marker - but it was rewritten in place below that page, so the page
    /// ending where the failed range starts (what its start marker
    /// fingerprints) is not the one it was read after. It is not the range's
    /// file, and the rewind stays refused.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_rotated_file_rewritten_below_its_first_page_is_not_re_read_after_a_restart() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("app.log").to_string_lossy().into_owned();
        let header = "#".repeat(ContentFingerprint::MAX_LEN + 100) + "\n";
        std::fs::write(&path, format!("{header}old 1\n")).unwrap();
        let start = {
            let mut fs = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, false);
            let first = read_one(&mut fs, &path).await;
            fs.commit_progress(&first[0].progress_end).await.unwrap();
            std::fs::OpenOptions::new()
                .append(true)
                .open(&path)
                .unwrap()
                .write_all(b"old 2\n")
                .unwrap();
            // The window that fails starts above byte 0.
            let second = read_one(&mut fs, &path).await;
            assert_eq!(lines(&second), ["old 2"]);
            second[0].progress_start.clone()
        }; // the engine stops
        let ProgressMarker::File {
            tail_fingerprint, ..
        } = &start
        else {
            panic!("a file marker");
        };
        assert!(
            tail_fingerprint.is_some(),
            "its start marker fingerprints the page below it"
        );

        let rotated = format!("{path}.1");
        std::fs::rename(&path, &rotated).unwrap();
        std::fs::write(&path, "new 1\n").unwrap();
        // Same inode, same first page, same length - other bytes below the
        // range's start.
        let mut file = std::fs::OpenOptions::new()
            .write(true)
            .open(&rotated)
            .unwrap();
        std::io::Seek::seek(&mut file, std::io::SeekFrom::Start(header.len() as u64)).unwrap();
        file.write_all(b"OLD 1\n").unwrap();
        drop(file);

        let mut fs = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, false);
        let err = fs.replay_from_marker(&start).await.unwrap_err().to_string();
        assert!(err.contains("identity changed"), "{err}");
    }

    /// Review of #621: the restart seed is the newest committed row of the
    /// path, unless that row names a file no longer at the path (a re-read of
    /// a rotated file commits after the current file's batches). Then it is
    /// the current file's row - only on positive identity: the same inode,
    /// the first page and the page below its end. Anything less keeps the
    /// newest row, which costs a re-read of the current file, never a skip.
    #[cfg(unix)]
    #[tokio::test]
    async fn the_restart_seed_is_the_file_at_the_path_only_when_it_is_proven() {
        use std::os::unix::fs::MetadataExt;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("app.log").to_string_lossy().into_owned();
        std::fs::write(&path, "new 1\nnew 2\n").unwrap();
        let inode = std::fs::metadata(&path).unwrap().ino();
        let mut fs = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, false);
        let read = read_one(&mut fs, &path).await;
        let ProgressMarker::File {
            content_fingerprint,
            tail_fingerprint,
            ..
        } = &read[0].progress_end
        else {
            panic!("a file marker");
        };
        let current = ArchivedEnd {
            inode: Some(inode),
            end_byte: 12,
            content: content_fingerprint.clone(),
            tail: tail_fingerprint.clone(),
        };
        assert!(current.content.is_some() && current.tail.is_some());
        let rotated = ArchivedEnd {
            inode: Some(inode + 1_000_000),
            end_byte: 30,
            content: ContentFingerprint::of(b"old"),
            tail: ContentFingerprint::of_tail(b"old"),
        };

        assert_eq!(
            FileSource::seed_choice(&path, &[current.clone(), rotated.clone()]),
            0,
            "the newest row is the file at the path: as before"
        );
        assert_eq!(
            FileSource::seed_choice(&path, &[rotated.clone(), current.clone()]),
            1,
            "the newest row is a rotated file's re-read: the file at the path is proven"
        );
        let legacy = ArchivedEnd {
            tail: None,
            ..current.clone()
        };
        assert_eq!(
            FileSource::seed_choice(&path, &[rotated.clone(), legacy]),
            0,
            "a row without the page below its end proves nothing"
        );
        // Rewritten in place below the first page: the same inode and first
        // bytes, other bytes below the end.
        std::fs::OpenOptions::new()
            .write(true)
            .open(&path)
            .unwrap()
            .write_all(b"new 1\nNEW 2\n")
            .unwrap();
        assert_eq!(std::fs::metadata(&path).unwrap().ino(), inode);
        let short_head = ArchivedEnd {
            content: ContentFingerprint::of(b"new 1\n"),
            ..current.clone()
        };
        assert_eq!(
            FileSource::seed_choice(&path, &[rotated, short_head]),
            0,
            "a file whose bytes below the end changed is not the row's file"
        );
    }

    /// #621 with `delete_after_commit` (#619): a delete can find the path's
    /// descriptor still held. A later window was read, then the file was cut
    /// back to the end of an earlier one before that window committed. The
    /// earlier window's commit is current and covers the whole (shortened)
    /// file, so it records the delete. It does not release the descriptor,
    /// whose later range is still outstanding. Once the file is deleted and its
    /// cursor dropped, nothing reads that path again, so nothing else would
    /// ever close the descriptor: it pinned the deleted file's space, and a
    /// slot of the limit, for the life of the process.
    ///
    /// The append and the cut move the mtime and the ctime, and a commit
    /// keeps a file whose mtime (review of #689) or ctime (#619) is not the
    /// one its batch read. So the cut sets the mtime back to what the first
    /// read saw, and the first window commits with a marker that records no
    /// ctime, as a ledger row from before the field does: the one commit that
    /// cannot see the cut, and the way to reach a delete with the descriptor
    /// still held, which is what is under test.
    ///
    /// The delete is granted only while no other open file description of
    /// the file exists in any process (the write lease), so this test
    /// depends on no test beside it starting a child process, whose copy of
    /// this process's descriptors keeps one it has just closed open until
    /// the child execs (see `crate::make_fifo`).
    #[cfg(unix)]
    #[tokio::test]
    async fn a_delete_closes_a_descriptor_the_adapter_still_held_for_that_path() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("app.log").to_string_lossy().into_owned();
        std::fs::write(&path, "a 1\n").unwrap(); // 4 bytes
        let first_mtime = std::fs::metadata(&path).unwrap().modified().unwrap();
        let mut fs = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, true)
            .with_delete_quiet_period(Duration::ZERO);
        let first = read_all_one(&mut fs, &path).await;
        assert_eq!(lines(&first), ["a 1"]);
        std::fs::OpenOptions::new()
            .append(true)
            .open(&path)
            .unwrap()
            .write_all(b"b 2\n")
            .unwrap();
        let second = read_all_one(&mut fs, &path).await;
        assert_eq!(
            lines(&second),
            ["b 2"],
            "a later window, [4, 8), outstanding"
        );
        // Cut back to the first window's end before the second commits.
        let cut = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
        cut.set_len(4).unwrap();
        cut.set_modified(first_mtime).unwrap();
        drop(cut);

        let mut first_end = first[0].progress_end.clone();
        if let ProgressMarker::File { ctime, .. } = &mut first_end {
            assert!(ctime.is_some(), "a read records the file's ctime");
            *ctime = None;
        }
        fs.commit_progress(&first_end).await.unwrap();
        assert!(
            !Path::new(&path).exists(),
            "the first window covers the whole file now, so it is deleted"
        );
        assert!(
            fs.held.is_empty(),
            "and the descriptor held for its outstanding range is closed with it"
        );
    }

    /// #621 with `delete_after_commit` (#619): the re-read of a rotated range
    /// and the deferred delete work on the same path without stepping on each
    /// other. The re-read's commit names the rotated file's inode, which is
    /// not the file at the path, so it records no delete candidate: neither
    /// the rotated file nor the new one is deleted for it. The new file, once
    /// fully archived and unwritten for the quiet period, is deleted as usual,
    /// and nothing the adapter held for that path outlives it.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_rotated_re_read_and_delete_after_commit_share_a_path() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("app.log").to_string_lossy().into_owned();
        let rotated = format!("{path}.1");
        std::fs::write(&path, "old 1\nold 2\n").unwrap();
        let mut fs = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, true)
            .with_delete_quiet_period(Duration::ZERO);
        let first = read_all_one(&mut fs, &path).await;
        std::fs::rename(&path, &rotated).unwrap();
        std::fs::write(&path, "new 1\n").unwrap();
        fs.replay_from_marker(&first[0].progress_start)
            .await
            .expect("re-read through the held descriptor");

        let again = read_all_one(&mut fs, &path).await;
        assert_eq!(lines(&again), ["old 1", "old 2"]);
        fs.commit_progress(&again[0].progress_end).await.unwrap();
        assert!(
            Path::new(&rotated).exists() && Path::new(&path).exists(),
            "the re-read's commit deletes neither the rotated file nor the new one"
        );

        let next = read_all_one(&mut fs, &path).await;
        assert_eq!(lines(&next), ["new 1"]);
        fs.commit_progress(&next[0].progress_end).await.unwrap();
        assert!(
            !Path::new(&path).exists(),
            "the new file, fully archived and quiet, is deleted as before"
        );
        assert!(
            Path::new(&rotated).exists(),
            "the rotated file is not this adapter's to delete"
        );
        assert!(fs.held.is_empty(), "the deleted file is let go");
        assert_eq!(
            fs.rotated.len(),
            1,
            "the rotated one may still be written to"
        );
        fs.linger = Duration::ZERO;
        assert!(read_all_one(&mut fs, &path).await.is_empty());
        assert!(
            fs.rotated.is_empty(),
            "no descriptor outlives what it was kept for"
        );
    }

    /// Review of #621: a commit raises a held file's commit floor only if it
    /// was read from the content that file holds NOW, not merely from its
    /// inode. A window of the old content, committed late after the file was
    /// rewritten in place, raised the floor of the new content's descriptor.
    /// When the new content's range then failed and the file was renamed away
    /// before the re-read, the re-read started at the old window's end and
    /// skipped the new content's first bytes.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_late_commit_of_replaced_content_does_not_raise_the_held_files_floor() {
        use std::os::unix::fs::MetadataExt;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("app.log").to_string_lossy().into_owned();
        std::fs::write(&path, "old 1\n").unwrap(); // 6 bytes
        let inode = std::fs::metadata(&path).unwrap().ino();
        let mut fs = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, false);
        let old = read_all_one(&mut fs, &path).await;
        assert_eq!(lines(&old), ["old 1"]);

        // Rewritten in place, same inode, longer, other first bytes.
        std::fs::OpenOptions::new()
            .write(true)
            .truncate(true)
            .open(&path)
            .unwrap()
            .write_all(b"NEW 1\nNEW 2\n")
            .unwrap();
        assert_eq!(std::fs::metadata(&path).unwrap().ino(), inode);
        let new = read_all_one(&mut fs, &path).await;
        assert_eq!(
            lines(&new),
            ["NEW 1", "NEW 2"],
            "the replacement, from byte 0"
        );

        // The old window commits late; the new one fails and is handed back.
        fs.commit_progress(&old[0].progress_end).await.unwrap();
        fs.replay_from_marker(&new[0].progress_start)
            .await
            .expect("the new content is still at its path");
        // Renamed away before the re-read, nothing in its place.
        std::fs::rename(&path, format!("{path}.1")).unwrap();

        let mut got = Vec::new();
        for _ in 0..3 {
            let sources = fs.discover_sources().await.unwrap();
            let report = fs
                .read_all_batch_candidates(&sources, 100, 1 << 20, Duration::ZERO)
                .await
                .unwrap();
            for outcome in report.outcomes {
                for read in outcome.result.unwrap() {
                    if read.is_empty() {
                        continue;
                    }
                    got.push((
                        file_marker(&read.progress_end),
                        lines(std::slice::from_ref(&read)),
                    ));
                    fs.commit_progress(&read.progress_end).await.unwrap();
                }
            }
        }
        assert_eq!(
            got,
            vec![(
                (Some(inode), 0, 12),
                vec!["NEW 1".to_string(), "NEW 2".to_string()]
            )],
            "the new content's range from its first byte, not from the old window's end"
        );
    }

    /// Review of #621: a rewind of a rotated file's re-read never goes below
    /// what is committed from that file, as a rewind of a file at its path
    /// never goes below its committed point. Recovery rewinds, then commits a
    /// VERIFIED row of the same file that starts where the pending range does
    /// (the object that replaced a stale row for the same bytes), then rewinds
    /// again. Kept at the first rewind's position, the second re-read the
    /// bytes that commit had just archived.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_rotated_re_read_is_never_rewound_below_what_is_committed_of_its_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("app.log").to_string_lossy().into_owned();
        std::fs::write(&path, "old 1\nold 2\n").unwrap(); // 12 bytes
        let (start, end) = {
            let mut fs = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, false);
            let read = read_one(&mut fs, &path).await;
            (read[0].progress_start.clone(), read[0].progress_end.clone())
        };
        std::fs::rename(&path, format!("{path}.1")).unwrap();
        std::fs::write(&path, "new 1\n").unwrap();

        let mut fs = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, false);
        fs.replay_from_marker(&start).await.unwrap();
        // The VERIFIED row for the same bytes commits during recovery.
        fs.commit_progress(&end).await.unwrap();
        fs.replay_from_marker(&start).await.unwrap();
        assert_eq!(fs.read_position(&start), Some(12), "landed at the commit");

        let mut got = Vec::new();
        for _ in 0..3 {
            for read in read_all_one(&mut fs, &path).await {
                got.extend(lines(std::slice::from_ref(&read)));
                fs.commit_progress(&read.progress_end).await.unwrap();
            }
        }
        assert_eq!(got, ["new 1"], "the committed bytes are not archived again");
    }

    /// Recovery rewinds every range twice (once to learn where it lands, once
    /// after the commits). A rotated file's range is re-read once, not twice.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_rotated_range_rewound_twice_is_re_read_once() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("app.log").to_string_lossy().into_owned();
        std::fs::write(&path, "old 1\nold 2\n").unwrap();
        let start = {
            let mut fs = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, false);
            read_one(&mut fs, &path).await[0].progress_start.clone()
        };
        std::fs::rename(&path, format!("{path}.1")).unwrap();
        std::fs::write(&path, "new 1\n").unwrap();

        let mut fs = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, false);
        for result in fs
            .replay_from_markers(&[start.clone(), start.clone()])
            .await
        {
            result.unwrap();
        }
        fs.replay_from_marker(&start).await.unwrap();
        let mut got = Vec::new();
        for _ in 0..4 {
            for read in read_all_one(&mut fs, &path).await {
                got.extend(lines(std::slice::from_ref(&read)));
                fs.commit_progress(&read.progress_end).await.unwrap();
            }
        }
        assert_eq!(got, ["old 1", "old 2", "new 1"]);
    }

    /// #621 (review): a rewind accepted while the file was at its path, then
    /// the file renamed away with NOTHING created at the path. No pattern
    /// matches the path any more, so discovery dropped it, no read ran, and
    /// the rewound range sat behind a held descriptor that was never read.
    /// The path stays a source until the rewound range is re-read.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_rewound_file_renamed_away_with_nothing_at_its_path_is_still_re_read() {
        use std::os::unix::fs::MetadataExt;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("app.log").to_string_lossy().into_owned();
        std::fs::write(&path, "old 1\nold 2\n").unwrap(); // 12 bytes
        let old_inode = std::fs::metadata(&path).unwrap().ino();
        let mut fs = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, false);
        let first = read_all_one(&mut fs, &path).await;
        fs.replay_from_marker(&first[0].progress_start)
            .await
            .expect("the file is still at its path: an ordinary rewind");
        std::fs::rename(&path, format!("{path}.1")).unwrap();

        let mut got = Vec::new();
        for _ in 0..3 {
            let sources = fs.discover_sources().await.unwrap();
            let report = fs
                .read_all_batch_candidates(&sources, 100, 1 << 20, Duration::ZERO)
                .await
                .unwrap();
            for outcome in report.outcomes {
                for read in outcome.result.unwrap() {
                    if read.is_empty() {
                        continue;
                    }
                    got.push((
                        file_marker(&read.progress_end),
                        lines(std::slice::from_ref(&read)),
                    ));
                    fs.commit_progress(&read.progress_end).await.unwrap();
                }
            }
        }
        assert_eq!(
            got,
            vec![(
                (Some(old_inode), 0, 12),
                vec!["old 1".to_string(), "old 2".to_string()]
            )],
            "the rewound range, once, from the file renamed away"
        );
        assert!(
            fs.discover_sources().await.unwrap().is_empty(),
            "and the path is no longer a source once it is archived"
        );
    }

    /// #621 (review): a rotated file truncated after its rewind was accepted
    /// keeps its first page when the cut is above it, so the fingerprint still
    /// matches. The re-read then archived a shortened prefix of the range and
    /// called it done. The descriptor must still be as long as the file was
    /// when its ranges were read; a shorter one is refused, loudly.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_rotated_file_truncated_after_its_rewind_is_refused_not_read_short() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("app.log").to_string_lossy().into_owned();
        let old: String = (0..200)
            .map(|i| format!("line {i:04} of the old file\n"))
            .collect();
        assert!(old.len() > 4096 + 500, "longer than the fingerprinted page");
        std::fs::write(&path, &old).unwrap();
        let mut fs = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, false);
        let first = fs
            .read_batch_candidates(&src(&path), 1_000, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        assert_eq!(first[0].records.len(), 200);

        let rotated = format!("{path}.1");
        std::fs::rename(&path, &rotated).unwrap();
        std::fs::write(&path, "new 1\n").unwrap();
        fs.replay_from_marker(&first[0].progress_start)
            .await
            .expect("the held descriptor proves the file");
        // Cut above the first page: the fingerprint still matches.
        std::fs::OpenOptions::new()
            .write(true)
            .open(&rotated)
            .unwrap()
            .set_len(4_500)
            .unwrap();

        let err = fs
            .read_batch_candidates(&src(&path), 1_000, 1 << 20, Duration::ZERO)
            .await
            .expect_err("a shortened rotated file must not be re-read as if it were the range")
            .to_string();
        assert!(err.contains("shorter"), "{err}");
        assert_eq!(
            fs.take_refused_rereads(),
            vec![path.clone()],
            "the refusal is handed to the engine to count"
        );
        let next = fs
            .read_batch_candidates(&src(&path), 1_000, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        assert_eq!(lines(&next), ["new 1"], "the new file is read as before");
    }

    /// #621: the descriptors are bounded. Past the limit a file is not held,
    /// and a rotated file's descriptor with no re-read in progress is closed
    /// once the file is no longer looked at for new lines and unused for the
    /// hold time - after which a range of a rotated file
    /// that is gone cannot be re-read, and is refused as before.
    #[cfg(unix)]
    #[tokio::test]
    async fn held_descriptors_are_bounded_in_number_and_in_time() {
        fn rotate_away(path: &str) {
            std::fs::rename(path, format!("{path}.1")).unwrap();
            std::fs::write(path, "new 1\n").unwrap();
            std::fs::remove_file(format!("{path}.1")).unwrap();
        }
        let dir = tempfile::tempdir().unwrap();
        let a = dir.path().join("a.log").to_string_lossy().into_owned();
        let b = dir.path().join("b.log").to_string_lossy().into_owned();
        std::fs::write(&a, "a 1\n").unwrap();
        std::fs::write(&b, "b 1\n").unwrap();

        // One descriptor at most: the first file read is held, the second not.
        let mut fs = FileSource::new(vec![a.clone(), b.clone()], TelemetryFormat::Raw, false)
            .with_hold_limits(1, Duration::from_secs(3600));
        let start_a = read_one(&mut fs, &a).await[0].progress_start.clone();
        let start_b = read_one(&mut fs, &b).await[0].progress_start.clone();
        rotate_away(&a);
        rotate_away(&b);
        fs.replay_from_marker(&start_a)
            .await
            .expect("held within the limit");
        let err = fs
            .replay_from_marker(&start_b)
            .await
            .unwrap_err()
            .to_string();
        assert!(err.contains("identity changed"), "{err}");

        // No hold time: the rotated file's descriptor is closed at the next
        // pass, before its range fails.
        std::fs::write(&a, "a 2\n").unwrap();
        let mut fs = FileSource::new(vec![a.clone()], TelemetryFormat::Raw, false)
            .with_hold_limits(8, Duration::ZERO);
        fs.linger = Duration::ZERO;
        let start = read_one(&mut fs, &a).await[0].progress_start.clone();
        rotate_away(&a);
        assert_eq!(lines(&read_one(&mut fs, &a).await), ["new 1"]);
        assert_eq!(fs.rotated.len(), 1, "kept: its range is not committed");
        fs.read_batch_candidates(&src(&a), 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        let err = fs.replay_from_marker(&start).await.unwrap_err().to_string();
        assert!(err.contains("identity changed"), "{err}");
        assert!(fs.rotated.is_empty() && fs.held.len() <= 1);
    }

    /// #621: a range is re-read from another file only when that file is
    /// PROVEN to be the one it was read from. Anything else keeps the loud
    /// refusal: a `copytruncate` copy (a new inode holding the same bytes), a
    /// rotated file rewritten in place, a rotated file that is gone.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_range_is_re_read_from_a_rotated_file_only_when_its_identity_is_proven() {
        let old = "old 1\nold 2\n";
        let setup = || {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("app.log").to_string_lossy().into_owned();
            std::fs::write(&path, old).unwrap();
            (dir, path)
        };
        async fn first_start(path: &str) -> ProgressMarker {
            let mut fs = FileSource::new(vec![path.to_string()], TelemetryFormat::Raw, false);
            read_one(&mut fs, path).await[0].progress_start.clone()
        }

        // copytruncate, in the same process: the copy has a new inode, and the
        // descriptor on the original now reads the truncated content.
        let (_dir, path) = setup();
        let mut fs = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, false);
        let start = read_one(&mut fs, &path).await[0].progress_start.clone();
        std::fs::copy(&path, format!("{path}.1")).unwrap();
        std::fs::OpenOptions::new()
            .write(true)
            .truncate(true)
            .open(&path)
            .unwrap()
            .write_all(b"n\n")
            .unwrap();
        let err = fs.replay_from_marker(&start).await.unwrap_err().to_string();
        assert!(err.contains("truncated"), "{err}");
        assert_eq!(lines(&read_one(&mut fs, &path).await), ["n"]);

        // Rotated, then rewritten in place: the same inode, other first bytes.
        let (_dir, path) = setup();
        let start = first_start(&path).await;
        let rotated = format!("{path}.1");
        std::fs::rename(&path, &rotated).unwrap();
        std::fs::OpenOptions::new()
            .write(true)
            .open(&rotated)
            .unwrap()
            .write_all(b"OLD 1\n")
            .unwrap();
        std::fs::write(&path, "new 1\n").unwrap();
        let mut fs = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, false);
        let err = fs.replay_from_marker(&start).await.unwrap_err().to_string();
        assert!(err.contains("identity changed"), "{err}");

        // Rotated, and gone before a restart: nothing holds it any more.
        let (_dir, path) = setup();
        let start = first_start(&path).await;
        std::fs::rename(&path, format!("{path}.1")).unwrap();
        std::fs::write(&path, "new 1\n").unwrap();
        std::fs::remove_file(format!("{path}.1")).unwrap();
        let mut fs = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, false);
        let err = fs.replay_from_marker(&start).await.unwrap_err().to_string();
        assert!(err.contains("identity changed"), "{err}");
        assert_eq!(
            lines(&read_one(&mut fs, &path).await),
            ["new 1"],
            "a refused range leaves the new file's read alone"
        );
    }
    // ---- delete_after_commit on a file still being written (#619) -----------

    /// #619 (A): the delete decision is a check and the unlink an act, with
    /// nothing holding the file in between. A line appended after the check
    /// went into the inode that was then unlinked, with its cursor dropped:
    /// nothing would ever read it. The seam appends exactly there.
    #[tokio::test]
    async fn a_line_appended_between_the_delete_check_and_the_unlink_is_not_lost() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("app.log").to_string_lossy().into_owned();
        std::fs::write(&path, "one\ntwo\n").unwrap();
        let mut fs = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, true);
        // No quiet period, so the commit goes straight to the delete and the
        // only thing under test is the gap between its check and its unlink.
        fs.delete_quiet = Duration::ZERO;
        let appender = path.clone();
        let appended = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let once = appended.clone();
        fs.before_delete = Some(std::sync::Arc::new(move |_| {
            if !once.swap(true, std::sync::atomic::Ordering::SeqCst) {
                std::fs::OpenOptions::new()
                    .append(true)
                    .open(&appender)
                    .unwrap()
                    .write_all(b"three\n")
                    .unwrap();
            }
        }));
        let read = fs
            .read_batch_candidates(&src(&path), 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        assert_eq!(read[0].records.len(), 2);
        fs.commit_progress(&read[0].progress_end).await.unwrap();
        assert!(
            appended.load(std::sync::atomic::Ordering::SeqCst),
            "the seam never ran, so the delete was never attempted and this test proves nothing"
        );
        assert_eq!(
            std::fs::read_to_string(&path).ok().as_deref(),
            Some("one\ntwo\nthree\n"),
            "the line appended after the delete check was unlinked with the file, unarchived"
        );
        assert!(
            notice(
                &fs,
                &format!("not deleting {path}: 6 bytes were appended after the commit that archived its first 8; they will be archived next pass")
            ),
            "{:?}",
            fs.notices
        );
        let names: Vec<_> = std::fs::read_dir(dir.path())
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .collect();
        assert_eq!(
            names,
            vec![std::ffi::OsString::from("app.log")],
            "put back under its own name, with no hidden copy left beside it"
        );
        let next = fs
            .read_batch_candidates(&src(&path), 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        assert_eq!(
            next[0].records,
            vec![b"three".to_vec()],
            "the appended line is handed out for archiving, from where the commit left off"
        );
    }

    /// #619 (B): most appenders open the log once with `O_APPEND` and keep the
    /// descriptor. Catching up to the end and deleting the path does not stop
    /// them: every later line goes into the unlinked inode, which no path
    /// names, until the writer reopens. Not a race - it happened every time
    /// the engine caught up on a live file.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_file_a_writer_still_holds_open_is_not_deleted_when_the_engine_catches_up() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("app.log").to_string_lossy().into_owned();
        let mut writer = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&path)
            .unwrap();
        writer.write_all(b"one\ntwo\n").unwrap();
        // The default configuration: what an operator who only set
        // `delete_after_commit: true` gets.
        let mut fs = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, true);
        let read = fs
            .read_batch_candidates(&src(&path), 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        assert_eq!(read[0].records.len(), 2);
        // Caught up: the committed range ends exactly at the end of the file.
        fs.commit_progress(&read[0].progress_end).await.unwrap();

        // The writer goes on through the descriptor it never closed.
        writer.write_all(b"three\n").unwrap();
        assert!(
            std::path::Path::new(&path).exists(),
            "the file was deleted while a writer held it open; \"three\" went into an \
             unlinked inode that nothing will read"
        );
        let next = fs
            .read_batch_candidates(&src(&path), 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        assert_eq!(
            next[0].records,
            vec![b"three".to_vec()],
            "the line written after the engine caught up is read for archiving"
        );
        fs.commit_progress(&next[0].progress_end).await.unwrap();
        writer.write_all(b"four\n").unwrap();
        assert_eq!(
            std::fs::read_to_string(&path).ok().as_deref(),
            Some("one\ntwo\nthree\nfour\n"),
            "still live after the second catch-up, so still not deleted"
        );
    }

    /// The other half of #619: a kept file is not kept forever. Once it has
    /// stayed exactly as its covering commit saw it for the quiet period, the
    /// next read pass - the engine's path, `read_all_batch_candidates` -
    /// deletes it, reports nothing to read for it, and drops its cursor.
    #[tokio::test]
    async fn a_fully_archived_file_is_deleted_once_it_has_stayed_unwritten_for_the_quiet_period() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("app.log").to_string_lossy().into_owned();
        std::fs::write(&path, "one\ntwo\n").unwrap();
        let quiet = Duration::from_millis(50);
        let mut fs = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, true)
            .with_delete_quiet_period(quiet);
        let pass = fs
            .read_all_batch_candidates(&[src(&path)], 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        let reads = pass.outcomes[0].result.as_ref().unwrap();
        assert_eq!(reads[0].records.len(), 2);
        fs.commit_progress(&reads[0].progress_end).await.unwrap();
        assert!(
            std::path::Path::new(&path).exists(),
            "kept at the commit: it has not been quiet for {quiet:?} yet"
        );

        std::thread::sleep(quiet * 2);
        let pass = fs
            .read_all_batch_candidates(&[src(&path)], 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        assert_eq!(
            pass.outcomes.len(),
            1,
            "one outcome per source, deleted or not"
        );
        assert!(
            pass.outcomes[0].result.as_ref().unwrap().is_empty(),
            "a deleted file has nothing to read"
        );
        assert!(
            !std::path::Path::new(&path).exists(),
            "unwritten for twice the quiet period after its covering commit, so deleted"
        );
        assert!(
            !fs.cursors.contains_key(&path),
            "the cursor described a file that no longer exists (#558)"
        );
        let leftovers: Vec<_> = std::fs::read_dir(dir.path()).unwrap().collect();
        assert!(
            leftovers.is_empty(),
            "nothing is left under the hidden name it was moved to: {leftovers:?}"
        );
    }

    /// Waiting is not enough: the file must also be unchanged when the wait
    /// is over. A line written after the commit, even one that lands before
    /// the quiet period would have run out, means a writer is still there.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_write_after_the_covering_commit_keeps_the_file_however_long_ago_the_commit_was() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("app.log").to_string_lossy().into_owned();
        let mut writer = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&path)
            .unwrap();
        writer.write_all(b"one\n").unwrap();
        let quiet = Duration::from_millis(50);
        let mut fs = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, true)
            .with_delete_quiet_period(quiet);
        let read = fs
            .read_batch_candidates(&src(&path), 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        fs.commit_progress(&read[0].progress_end).await.unwrap();
        writer.write_all(b"two\n").unwrap();
        std::thread::sleep(quiet * 2);

        let next = fs
            .read_batch_candidates(&src(&path), 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        assert!(
            std::path::Path::new(&path).exists(),
            "written to after its covering commit, so a writer may still hold it open"
        );
        assert_eq!(next[0].records, vec![b"two".to_vec()]);
    }

    /// The store has everything it is asked for.
    fn the_store_has_all(fs: &mut FileSource) {
        for asked in fs.archives_to_ask(usize::MAX) {
            fs.archive_answered(&asked, ArchiveAnswer::There, Instant::now());
        }
    }

    /// A source over the file at `path` as after a restart, with the delete on
    /// and no quiet period: the file, if it is the one of `row`, is due.
    #[cfg(unix)]
    fn restarted_over(path: &str, row: &Row) -> FileSource {
        let mut fs = FileSource::new(vec![path.to_owned()], TelemetryFormat::Raw, true)
            .with_delete_quiet_period(Duration::ZERO)
            .with_delete_without_open_check(!cfg!(target_os = "linux"));
        fs.seed_committed_from(
            path,
            row.end,
            row.inode,
            Some(row.size),
            row.content.clone(),
            row.tail.clone(),
        );
        fs.seed_prefix_digest(path, row.end, row.digest.clone());
        fs.arm_delete_from_seed(path, Some(&row.mtime), row.ctime.as_deref());
        fs
    }

    /// One read pass over `path`, everything it read committed. The engine makes
    /// no batch of a read without a record.
    #[cfg(unix)]
    async fn read_and_commit(fs: &mut FileSource, path: &str) {
        let reads = fs
            .read_batch_candidates(&src(path), 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        for read in reads.iter().filter(|read| !read.records.is_empty()) {
            fs.commit_progress(&read.progress_end).await.unwrap();
        }
    }

    /// The ledger's word that an earlier process archived a file is not enough
    /// to delete it: the store must say that it has the objects still.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_file_an_earlier_process_archived_is_deleted_only_when_the_store_has_it() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("app.log").to_string_lossy().into_owned();
        std::fs::write(&path, "one\ntwo\n").unwrap();
        let row = archived_row(&path).await;
        let asked = ArchiveQuestion {
            path: path.clone(),
            inode: row.inode.unwrap(),
            end_byte: 8,
            read_apart: 0,
        };

        let mut fs = restarted_over(&path, &row);
        read_and_commit(&mut fs, &path).await;
        assert!(Path::new(&path).exists(), "deleted before it was asked for");
        assert_eq!(fs.archives_to_ask(9), std::slice::from_ref(&asked));
        assert!(fs.archives_to_ask(0).is_empty());

        // No answer: kept, and asked for again, but not at once.
        fs.archive_answered(&asked, ArchiveAnswer::Unknown, Instant::now());
        read_and_commit(&mut fs, &path).await;
        assert!(Path::new(&path).exists(), "deleted without an answer");
        assert!(fs.archives_to_ask(9).is_empty());
        std::thread::sleep(Duration::from_millis(1_100));
        assert_eq!(fs.archives_to_ask(9), std::slice::from_ref(&asked));

        // An answer about another file, or about more than is committed.
        for (inode, end_byte) in [(asked.inode + 1, 8), (asked.inode, 9)] {
            let other = ArchiveQuestion {
                inode,
                end_byte,
                ..asked.clone()
            };
            fs.archive_answered(&other, ArchiveAnswer::There, Instant::now());
        }
        read_and_commit(&mut fs, &path).await;
        assert!(
            Path::new(&path).exists(),
            "deleted on another file's answer"
        );

        fs.archive_answered(&asked, ArchiveAnswer::There, Instant::now());
        assert!(fs.archives_to_ask(9).is_empty(), "it has been answered");
        read_and_commit(&mut fs, &path).await;
        assert!(!Path::new(&path).exists(), "the store has all of it");

        std::fs::write(&path, "one\ntwo\n").unwrap();
        let row = archived_row(&path).await;
        let mut fs = restarted_over(&path, &row);
        let missing = decisions("archive_missing");
        for asked in fs.archives_to_ask(9) {
            let what = "the store says that s3://b/x does not exist";
            fs.archive_answered(&asked, ArchiveAnswer::Missing(what.into()), Instant::now());
        }
        read_and_commit(&mut fs, &path).await;
        assert!(Path::new(&path).exists(), "the file can be the only copy");
        assert!(
            fs.archives_to_ask(9).is_empty(),
            "not before the next start"
        );
        assert!(decisions("archive_missing") > missing);
        for said in [
            "s3://b/x does not exist",
            "is KEPT",
            "remove the file by hand",
        ] {
            assert!(notice(&fs, said), "{said}: {:?}", fs.notices);
        }
    }

    /// The answer is as old as the first question about the file, not as the
    /// moment it is handed over.
    #[cfg(unix)]
    #[tokio::test]
    async fn an_answer_counts_from_when_the_store_was_asked() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("app.log").to_string_lossy().into_owned();
        std::fs::write(&path, "one\n").unwrap();
        let row = archived_row(&path).await;
        let mut fs = restarted_over(&path, &row);
        let asked = fs.archives_to_ask(9);
        let began = Instant::now().checked_sub(STORE_ANSWER_HOLDS).unwrap();
        fs.archive_answered(&asked[0], ArchiveAnswer::There, began);
        read_and_commit(&mut fs, &path).await;
        assert!(Path::new(&path).exists(), "deleted on an old answer");
        assert_eq!(fs.archives_to_ask(9), asked, "it is asked again");
    }

    /// This process archived all of the file, and a range of it was not read by its
    /// cursor. The file is not deleted before it was held against the ledger, also
    /// when the cursor was at another file meanwhile. An answer to a question from
    /// before that does not count.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_file_of_which_a_range_was_read_apart_is_asked_for() {
        use std::os::unix::fs::MetadataExt;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("app.log").to_string_lossy().into_owned();
        std::fs::write(&path, "one\ntwo\n").unwrap();
        let inode = std::fs::metadata(&path).unwrap().ino();
        let mut fs = deleting(&[&path], Duration::ZERO);
        let read = read_one(&mut fs, &path).await;
        fs.read_apart(inode);
        fs.cursors.get_mut(&path).unwrap().leave_file();
        fs.commit_progress(&read[0].progress_end).await.unwrap();
        assert!(Path::new(&path).exists(), "deleted before it was asked for");
        let mut times = 1;
        let question = |end_byte, read_apart| ArchiveQuestion {
            path: path.clone(),
            inode,
            end_byte,
            read_apart,
        };
        assert_eq!(fs.archives_to_ask(9), [question(8, times)]);
        fs.archive_answered(&question(8, 0), ArchiveAnswer::There, Instant::now());
        assert_eq!(fs.archives_to_ask(9), [question(8, times)], "an old answer");
        // Read again once more, while it is asked for and after the answer.
        for is_answered in [false, true] {
            let asked = fs.archives_to_ask(9).remove(0);
            if is_answered {
                fs.archive_answered(&asked, ArchiveAnswer::There, Instant::now());
                assert!(fs.archives_to_ask(9).is_empty(), "it has its answer");
            }
            fs.read_apart(inode);
            times += 1;
            if !is_answered {
                fs.archive_answered(&asked, ArchiveAnswer::There, Instant::now());
            }
            assert_eq!(fs.archives_to_ask(9), [question(8, times)], "an old answer");
        }
        let asked = |end_byte| question(end_byte, times);

        // Kept, and looked at again once more of it is archived.
        let mut end = 8;
        for (answer, outcome) in [
            (
                ArchiveAnswer::OtherBytes("its first 4 bytes".into()),
                "not_archived",
            ),
            (ArchiveAnswer::Unproven("bytes 0 to 4".into()), "unprovable"),
            (ArchiveAnswer::NoRow { from: 0, to: 4 }, "unprovable"),
            (
                ArchiveAnswer::Missing("s3://b/x does not exist".into()),
                "archive_missing",
            ),
        ] {
            let counted = decisions(outcome);
            fs.archive_answered(&asked(end), answer, Instant::now());
            assert!(decisions(outcome) > counted, "{outcome}");
            assert!(fs.archives_to_ask(9).is_empty(), "{outcome}");
            read_and_commit(&mut fs, &path).await;
            assert!(Path::new(&path).exists(), "{outcome}");
            append(&path, "more");
            end += 5;
            read_and_commit(&mut fs, &path).await;
            assert_eq!(fs.archives_to_ask(9), [asked(end)], "{outcome}");
        }
        for said in [
            "its first 4 bytes. So it can be the only copy",
            "no committed batch of its bytes 0 to 4,",
            "is KEPT",
        ] {
            assert!(notice(&fs, said), "{said}");
        }
        fs.archive_answered(&asked(end), ArchiveAnswer::There, Instant::now());
        read_and_commit(&mut fs, &path).await;
        assert!(!Path::new(&path).exists(), "it holds what was archived");
        assert!(fs.apart.is_empty(), "its inode can be of the next file");

        // Nothing is noted where nothing is deleted.
        let mut fs = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, false);
        fs.read_apart(inode);
        assert!(fs.apart.is_empty());
    }

    /// The store has all the ledger names, and says so for an hour. A range of
    /// the file that failed since is not among it.
    #[cfg(unix)]
    #[tokio::test]
    async fn an_answer_does_not_stand_for_a_range_that_failed_since() {
        for given_up in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("app.log").to_string_lossy().into_owned();
            std::fs::write(&path, "one\ntwo\n").unwrap();
            let row = archived_row(&path).await;
            let mut fs = restarted_over(&path, &row);
            the_store_has_all(&mut fs);
            let marker = |end_byte| ProgressMarker::File {
                path: path.clone(),
                inode: row.inode,
                start_byte: 0,
                end_byte,
                file_size: row.size,
                mtime: row.mtime.clone(),
                content_fingerprint: row.content.clone(),
                tail_fingerprint: None,
                ctime: None,
                prefix_digest: None,
                born: None,
            };
            fs.keep_for_range(&marker(0), &marker(4), given_up);
            read_and_commit(&mut fs, &path).await;
            assert!(Path::new(&path).exists(), "given up: {given_up}");
            assert_eq!(notice(&fs, "bytes 0..4 failed and were given up"), given_up);
            if !given_up {
                fs.release_for_range(&marker(0), &marker(4));
                read_and_commit(&mut fs, &path).await;
                assert!(!Path::new(&path).exists(), "all of it is archived");
            }
        }
    }

    /// The store is not asked for a file before the range that is read again is
    /// archived, and then at once. A range that will not be, and one of what was
    /// at the inode before, do not put the question off.
    #[cfg(unix)]
    #[tokio::test]
    async fn the_store_is_asked_when_no_range_is_to_be_read_again() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("app.log").to_string_lossy().into_owned();
        std::fs::write(&path, "one\ntwo\n").unwrap();
        let row = archived_row(&path).await;
        let mut fs = restarted_over(&path, &row);
        let mut range = [0, 4].map(|end| marker_at(&path, 0, end, row.inode));
        let content_of = |range: &mut [ProgressMarker], page: &[u8]| {
            for marker in range {
                if let ProgressMarker::File {
                    content_fingerprint,
                    ..
                } = marker
                {
                    *content_fingerprint = ContentFingerprint::of(page);
                }
            }
        };
        for (page, given_up, is_asked) in [
            (&b"one\ntwo\n"[..], false, false),
            (&b"one\n"[..], false, false),
            (&b"one\ntwo\n"[..], true, true),
            (&b"other\n"[..], false, true),
        ] {
            content_of(&mut range, page);
            fs.keep_for_range(&range[0], &range[1], given_up);
            assert_eq!(fs.archives_to_ask(9).len(), usize::from(is_asked));
            fs.release_for_range(&range[0], &range[1]);
            assert_eq!(fs.archives_to_ask(9).len(), 1, "it is archived");
        }
    }

    /// A store that never gives an answer is asked less and less.
    #[cfg(unix)]
    #[tokio::test]
    async fn the_pause_after_no_answer_doubles_up_to_an_hour() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("app.log").to_string_lossy().into_owned();
        std::fs::write(&path, "one\n").unwrap();
        let row = archived_row(&path).await;
        let mut fs = restarted_over(&path, &row);
        let asked = fs.archives_to_ask(9).remove(0);
        let unanswered = |fs: &mut FileSource| {
            fs.archive_answered(&asked, ArchiveAnswer::Unknown, Instant::now());
            match fs.cursors[&path].store_answer() {
                Some(StoreAnswer::AskAgain { pause, .. }) => pause.as_secs(),
                other => panic!("{other:?}"),
            }
        };
        let pauses: Vec<u64> = (0..14).map(|_| unanswered(&mut fs)).collect();
        assert_eq!(pauses[..4], [1, 2, 4, 8]);
        assert_eq!(pauses[11..], [2_048, 3_600, 3_600]);
        // An answer ends that.
        fs.archive_answered(&asked, ArchiveAnswer::There, Instant::now());
        assert_eq!(unanswered(&mut fs), 1);
        // A file that a round left out waits too, or the next round would come
        // at once, but never longer, however often it is left out: it is asked
        // for before the ones that had no answer.
        for _ in 0..14 {
            let before = Instant::now();
            fs.archive_answered(&asked, ArchiveAnswer::Skipped, Instant::now());
            let Some(StoreAnswer::AskAgain { from, pause: now }) = fs.cursors[&path].store_answer()
            else {
                panic!("no pause");
            };
            assert_eq!(
                now,
                Duration::from_secs(1),
                "the pause of the last question"
            );
            let waits = from.duration_since(before);
            assert!(waits < now, "{waits:?}");
            assert!(waits >= Duration::from_millis(500), "{waits:?}");
            assert_eq!(fs.archives_to_ask(9), [], "not at once");
        }
    }

    /// The first files whose archive is gone are named, within an hour, and the
    /// others counted for one line once all were asked for.
    #[cfg(unix)]
    #[tokio::test]
    async fn of_many_files_whose_archive_is_gone_a_few_are_named() {
        let dir = tempfile::tempdir().unwrap();
        let mut fs = FileSource::new(
            vec![dir.path().join("*.log").to_string_lossy().into_owned()],
            TelemetryFormat::Raw,
            true,
        )
        .with_delete_quiet_period(Duration::ZERO);
        for n in 0..MISSING_NAMED + 3 {
            let path = dir.path().join(format!("{n}.log"));
            let path = path.to_string_lossy().into_owned();
            std::fs::write(&path, "one\n").unwrap();
            let row = archived_row(&path).await;
            let (content, tail) = (row.content.clone(), row.tail.clone());
            fs.seed_committed_from(&path, row.end, row.inode, Some(row.size), content, tail);
            fs.seed_prefix_digest(&path, row.end, row.digest.clone());
            fs.arm_delete_from_seed(&path, Some(&row.mtime), row.ctime.as_deref());
        }
        let mut asked = fs.archives_to_ask(usize::MAX);
        assert_eq!(asked.len(), MISSING_NAMED + 3);
        let last = asked.pop().unwrap();
        for file in &asked {
            let answer = ArchiveAnswer::Missing("it does not exist".into());
            fs.archive_answered(file, answer, Instant::now());
        }
        assert_eq!(fs.missing_unnamed(false), 0, "one is still to be asked for");
        assert_eq!(fs.missing_unnamed(true), 2, "unless none follows");
        // An hour later there is another loss: it is named.
        assert_eq!(fs.missing_named, MISSING_NAMED);
        fs.missing_named_since = Instant::now().checked_sub(MISSING_NAMED_FOR);
        let answer = ArchiveAnswer::Missing("it does not exist".into());
        fs.archive_answered(&last, answer, Instant::now());
        assert_eq!((fs.missing_named, fs.missing_unnamed(false)), (1, 0));
    }

    /// The store's answer does not stand for the file: what is done to it
    /// between the answer and the delete is seen by the delete's own checks.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_file_changed_after_the_stores_answer_is_kept() {
        for change in ["rewritten", "appended to", "replaced"] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("app.log").to_string_lossy().into_owned();
            std::fs::write(&path, "one\ntwo\n").unwrap();
            let row = archived_row(&path).await;
            let mut fs = restarted_over(&path, &row);
            the_store_has_all(&mut fs);
            // No clock tick may hide the change.
            std::thread::sleep(Duration::from_millis(20));
            let now: &[u8] = match change {
                "rewritten" => b"one\nTWO\n",
                "appended to" => b"one\ntwo\nthree\n",
                _ => b"another file\n",
            };
            if change == "replaced" {
                let new = dir.path().join("new");
                std::fs::write(&new, now).unwrap();
                std::fs::rename(&new, &path).unwrap();
            } else {
                let mut file = std::fs::File::options().write(true).open(&path).unwrap();
                file.write_all(now).unwrap();
            }
            let _ = fs
                .read_batch_candidates(&src(&path), 100, 1 << 20, Duration::ZERO)
                .await;
            assert_eq!(std::fs::read(&path).ok().as_deref(), Some(now), "{change}");
        }
    }

    /// A file that an earlier process archived a part of and this one the
    /// rest: the store is asked for all of it. Once it has answered, what this
    /// process commits after that needs no other answer.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_file_continued_after_a_restart_is_asked_for_once() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("app.log").to_string_lossy().into_owned();
        let append = |text: &str| {
            let mut file = std::fs::File::options().append(true).open(&path).unwrap();
            file.write_all(text.as_bytes()).unwrap();
        };
        std::fs::write(&path, "one\n").unwrap();
        let row = archived_row(&path).await;
        append("two\n");
        let mut fs = restarted_over(&path, &row);
        assert!(fs.archives_to_ask(9).is_empty(), "no delete is due yet");
        read_and_commit(&mut fs, &path).await;
        assert!(Path::new(&path).exists(), "deleted before it was asked for");
        let asked = fs.archives_to_ask(9);
        assert_eq!(asked[0].end_byte, 8, "all of it, not only the new part");

        // A line is committed while the store is being asked.
        append("three\n");
        read_and_commit(&mut fs, &path).await;
        assert!(Path::new(&path).exists());
        fs.archive_answered(&asked[0], ArchiveAnswer::There, Instant::now());
        read_and_commit(&mut fs, &path).await;
        assert!(!Path::new(&path).exists(), "the store has all of it");
    }

    /// The wait is in memory, so a restart inside it would leave a fully
    /// archived file on disk forever: nothing new is ever committed for it.
    /// The seed restarts the wait - but only from a row that names the inode
    /// and the first page, since a legacy row cannot tell the file from one
    /// that replaced it while the engine was down.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_restart_inside_the_quiet_period_still_deletes_the_file_later() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("app.log").to_string_lossy().into_owned();
        std::fs::write(&path, "one\ntwo\n").unwrap();
        let mut before = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, true);
        let read = before
            .read_batch_candidates(&src(&path), 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        before.commit_progress(&read[0].progress_end).await.unwrap();
        assert!(std::path::Path::new(&path).exists(), "kept: not quiet yet");
        // A restart closes the previous engine's follow descriptor. Leaving
        // it open would correctly prevent the next engine's write lease.
        drop(before);
        let ProgressMarker::File {
            inode,
            end_byte,
            file_size,
            mtime,
            content_fingerprint,
            tail_fingerprint,
            ..
        } = read[0].progress_end.clone()
        else {
            panic!("expected a file marker");
        };

        let quiet = Duration::from_millis(50);
        let mut legacy = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, true)
            .with_delete_quiet_period(quiet);
        legacy.seed_committed_from(&path, end_byte, inode, Some(file_size), None, None);
        legacy.arm_delete_from_seed(&path, Some(&mtime), read[0].progress_end.ctime());
        let mut after = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, true)
            .with_delete_quiet_period(quiet);
        after.seed_committed_from(
            &path,
            end_byte,
            inode,
            Some(file_size),
            content_fingerprint,
            tail_fingerprint,
        );
        let digest = read[0].progress_end.prefix_digest();
        after.seed_prefix_digest(&path, end_byte, digest.cloned());
        after.arm_delete_from_seed(&path, Some(&mtime), read[0].progress_end.ctime());
        std::thread::sleep(quiet * 2);
        the_store_has_all(&mut legacy);
        the_store_has_all(&mut after);

        legacy
            .read_batch_candidates(&src(&path), 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        assert!(
            std::path::Path::new(&path).exists(),
            "a seed without the first page cannot prove this is the file it archived"
        );
        // It holds the file open, as another engine on the same files would.
        drop(legacy);
        let reads = after
            .read_batch_candidates(&src(&path), 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        assert!(reads.is_empty(), "a deleted file has nothing to read");
        assert!(
            !std::path::Path::new(&path).exists(),
            "fully archived and unwritten for the quiet period since the restart, so deleted"
        );
    }

    /// Review of #631: a delete that FAILS (here the rename, because the path
    /// was briefly empty) says nothing about the file, so the candidate must
    /// survive it. Dropping it kept an archived file forever, since nothing
    /// new is ever committed for it to record another.
    #[tokio::test]
    async fn a_delete_that_fails_is_tried_again_on_the_next_pass() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("app.log").to_string_lossy().into_owned();
        std::fs::write(&path, "one\ntwo\n").unwrap();
        let mut fs = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, true)
            .with_delete_quiet_period(Duration::ZERO);
        // The rename fails (ENOENT: no such directory) and leaves the file
        // untouched. (The seam used to move the file away and back, but a
        // move is a change of its own now - it moves the ctime.)
        fs.first_aside = Some(dir.path().join("no-such-dir").join("aside"));
        let read = fs
            .read_batch_candidates(&src(&path), 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        fs.commit_progress(&read[0].progress_end).await.unwrap();
        assert!(Path::new(&path).exists());
        assert!(
            fs.cursors[&path].delete_candidate().is_some(),
            "a failed rename dropped the candidate"
        );
        assert!(
            notice(
                &fs,
                &format!("not deleting {path} yet: the file could not be moved aside")
            ),
            "{:?}",
            fs.notices
        );
        fs.first_aside = None;

        let reads = fs
            .read_batch_candidates(&src(&path), 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        assert!(reads.is_empty(), "a deleted file has nothing to read");
        assert!(
            !std::path::Path::new(&path).exists(),
            "the delete is retried once the failure has passed"
        );
    }

    /// Review of #631: a seed whose batch read only PART of its file (it saw
    /// the file longer than the committed offset) is not a fully archived
    /// file. If the file was rewritten at the same inode while the engine was
    /// down - cut back to exactly the committed offset, first page unchanged -
    /// inode, first page and length all agree with the seed, and only the
    /// length the batch saw tells it apart. The read's continuity check uses
    /// that length and restarts at byte 0, but a delete armed by the seed ran
    /// before any read, and with no quiet period deleted the unread rewrite.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_seed_from_a_partly_read_file_never_arms_its_delete() {
        use std::os::unix::fs::MetadataExt;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("app.log").to_string_lossy().into_owned();
        let line = |tag: &str, i: usize| format!("{tag}-{i:04}-{}\n", "x".repeat(90));
        let original: String = (0..164).map(|i| line("old", i)).collect();
        assert_eq!(original.len(), 16_400);
        std::fs::write(&path, &original).unwrap();
        let inode = std::fs::metadata(&path).unwrap().ino();
        let mut before = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, true);
        let read = before
            .read_batch_candidates(&src(&path), 1_000, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        let content = read[0].progress_end.content_fingerprint().cloned();
        assert!(
            content.as_ref().is_some_and(|c| c.len < 4_100),
            "the fingerprint covers less than the 41 lines the rewrite keeps"
        );

        // While the engine is down: rewritten in place to the committed
        // offset, the first 41 lines kept and the rest replaced.
        let committed = 8_200u64;
        let rewrite: String = (0..82)
            .map(|i| line(if i < 41 { "old" } else { "NEW" }, i))
            .collect();
        assert_eq!(rewrite.len() as u64, committed);
        let original_mtime = std::fs::metadata(&path).unwrap().modified().unwrap();
        std::fs::write(&path, &rewrite).unwrap();
        assert_eq!(std::fs::metadata(&path).unwrap().ino(), inode);
        // Its mtime put back, so only the length the batch saw tells it apart.
        std::fs::File::options()
            .write(true)
            .open(&path)
            .unwrap()
            .set_modified(original_mtime)
            .unwrap();
        let ProgressMarker::File { mtime, .. } = read[0].progress_end.clone() else {
            panic!("expected a file marker");
        };

        // The newest committed row read [.., 8200) of a file it saw at 16400.
        let mut after = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, true)
            .with_delete_quiet_period(Duration::ZERO);
        // No tail (a row from before #620): the observed-size guard alone is
        // under test here, and a tail would also catch this rewrite.
        after.seed_committed_from(&path, committed, Some(inode), Some(16_400), content, None);
        after.arm_delete_from_seed(&path, Some(&mtime), read[0].progress_end.ctime());
        the_store_has_all(&mut after);
        let reads = after
            .read_batch_candidates(&src(&path), 1_000, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        assert!(
            std::path::Path::new(&path).exists(),
            "the rewrite was never read; deleting it on the seed's word loses it"
        );
        assert!(std::fs::read_to_string(&path).unwrap() == rewrite);
        assert_eq!(
            reads[0].records.len(),
            82,
            "the shrunken file is read from byte 0, as the continuity check decides"
        );
    }

    /// Review of #631: a file that is GONE is not a transient failure. A
    /// retried candidate for a vanished path outlives the file it described,
    /// and could be matched against whatever is created at that name next.
    #[tokio::test]
    async fn a_candidate_for_a_file_that_is_gone_is_dropped_not_retried() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("app.log").to_string_lossy().into_owned();
        std::fs::write(&path, "one\ntwo\n").unwrap();
        let quiet = Duration::from_millis(50);
        let mut fs = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, true)
            .with_delete_quiet_period(quiet);
        let read = fs
            .read_batch_candidates(&src(&path), 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        fs.commit_progress(&read[0].progress_end).await.unwrap();
        assert!(fs.cursors[&path].delete_candidate().is_some());

        std::fs::remove_file(&path).unwrap();
        std::thread::sleep(quiet * 2);
        // There is nothing to read; the delete must still have settled the
        // candidate.
        let _ = fs
            .read_batch_candidates(&src(&path), 100, 1 << 20, Duration::ZERO)
            .await;
        assert!(
            fs.cursors
                .get(&path)
                .is_none_or(|c| c.delete_candidate().is_none()),
            "the file is gone, yet its delete candidate is kept to be retried"
        );
    }

    /// Commit a fully read file, then rewrite it in place with `after` (same
    /// length) and stamp a new mtime. `with_tail: false` strips the marker's
    /// tail fingerprint first, as for a range from before #620.
    async fn commit_then_restamp(
        path: &str,
        original: &str,
        after: &str,
        with_tail: bool,
        quiet: Duration,
    ) -> FileSource {
        std::fs::write(path, original).unwrap();
        let mut fs = FileSource::new(vec![path.to_owned()], TelemetryFormat::Raw, true)
            .with_delete_quiet_period(quiet);
        let read = fs
            .read_batch_candidates(&src(path), 1_000, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        let mut end = read[0].progress_end.clone();
        assert!(
            end.content_fingerprint().is_some_and(|c| c.len < 5_000),
            "the first-page fingerprint stops before the rewritten lines"
        );
        if let ProgressMarker::File {
            tail_fingerprint, ..
        } = &mut end
        {
            assert!(
                tail_fingerprint.is_some(),
                "a read to the end records its tail"
            );
            if !with_tail {
                *tail_fingerprint = None;
            }
        }
        fs.commit_progress(&end).await.unwrap();
        let mut file = std::fs::File::options().write(true).open(path).unwrap();
        file.write_all(after.as_bytes()).unwrap();
        file.set_modified(std::time::SystemTime::UNIX_EPOCH + Duration::from_secs(1_000_000_000))
            .unwrap();
        drop(file);
        fs
    }

    /// Lines 50-59 of 60, each 100 bytes: past the first page, inside the
    /// last one.
    fn sixty_lines(rewrite_from: usize) -> String {
        (0..60)
            .map(|i| {
                let tag = if i < rewrite_from { "old" } else { "NEW" };
                format!("{tag}-{i:04}-{}\n", "x".repeat(90))
            })
            .collect()
    }

    /// Review of #631 (P1): a same-length rewrite PAST the first page, with a
    /// new mtime, agrees with the candidate on inode, first page and length.
    /// Treating that as a harmless touch re-armed the delete, and one quiet
    /// period later the rewritten bytes - never read - were deleted. With the
    /// tail fingerprint (#620) the rewrite is seen in the page below the
    /// committed end; without one, a moved mtime ends the candidate. Either
    /// way the file is kept.
    #[tokio::test]
    async fn a_rewrite_past_the_first_page_with_a_new_mtime_is_never_deleted() {
        let dir = tempfile::tempdir().unwrap();
        let (original, rewrite) = (sixty_lines(60), sixty_lines(50));
        assert_eq!(original.len(), rewrite.len());
        let quiet = Duration::from_millis(50);
        for (name, with_tail) in [("tail.log", true), ("no-tail.log", false)] {
            let path = dir.path().join(name).to_string_lossy().into_owned();
            let mut fs = commit_then_restamp(&path, &original, &rewrite, with_tail, quiet).await;
            for _ in 0..3 {
                std::thread::sleep(quiet * 2);
                // A read of a deleted file fails; the assertion below says why.
                let _ = fs
                    .read_batch_candidates(&src(&path), 1_000, 1 << 20, Duration::ZERO)
                    .await;
            }
            assert!(
                std::fs::read_to_string(&path).ok().as_deref() == Some(rewrite.as_str()),
                "{name}: rewritten past the first page with a new mtime, yet deleted after \
                 the quiet period"
            );
        }
    }

    /// #620 on the delete path: a same-length rewrite past the first page that
    /// puts the old mtime back agrees with the candidate on inode, first
    /// page, length AND mtime, and - unchanged to a stat - is skipped by the
    /// read pass too. Only the tail fingerprint, checked before the unlink,
    /// tells it from the file that was archived.
    #[tokio::test]
    async fn a_rewrite_that_keeps_its_mtime_is_caught_by_the_tail_before_the_unlink() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("app.log").to_string_lossy().into_owned();
        let (original, rewrite) = (sixty_lines(60), sixty_lines(50));
        std::fs::write(&path, &original).unwrap();
        let quiet = Duration::from_millis(50);
        let mut fs = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, true)
            .with_delete_quiet_period(quiet);
        let read = fs
            .read_batch_candidates(&src(&path), 1_000, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        fs.commit_progress(&read[0].progress_end).await.unwrap();
        let archived_mtime = std::fs::metadata(&path).unwrap().modified().unwrap();
        let mut file = std::fs::File::options().write(true).open(&path).unwrap();
        file.write_all(rewrite.as_bytes()).unwrap();
        file.set_modified(archived_mtime).unwrap();
        drop(file);

        std::thread::sleep(quiet * 2);
        let _ = fs
            .read_batch_candidates(&src(&path), 1_000, 1 << 20, Duration::ZERO)
            .await;
        assert!(
            std::fs::read_to_string(&path).ok().as_deref() == Some(rewrite.as_str()),
            "rewritten below the committed end with its mtime put back, yet deleted"
        );
    }

    /// A TOUCHED file - same inode, first page, tail and length, new mtime -
    /// is kept (#619). #631 took such a file for proven unchanged by its tail
    /// and deleted it a quiet period later; but a same-length rewrite between
    /// the first page and the tail page looks exactly the same
    /// (`a_rewrite_between_the_two_pages_is_never_deleted`), so a touch
    /// cannot be told from one. Keeping a touched file costs disk; deleting a
    /// rewritten one cost its lines. Said, once, with what to do.
    #[tokio::test]
    async fn a_touched_file_is_kept_since_a_touch_cannot_be_told_from_a_rewrite_between_its_pages()
    {
        let dir = tempfile::tempdir().unwrap();
        let original = sixty_lines(60);
        let quiet = Duration::from_millis(50);
        for (name, with_tail) in [("touched.log", true), ("legacy.log", false)] {
            let path = dir.path().join(name).to_string_lossy().into_owned();
            let mut fs = commit_then_restamp(&path, &original, &original, with_tail, quiet).await;
            for _ in 0..3 {
                std::thread::sleep(quiet * 2);
                fs.read_batch_candidates(&src(&path), 1_000, 1 << 20, Duration::ZERO)
                    .await
                    .unwrap();
            }
            assert!(
                std::path::Path::new(&path).exists(),
                "{name}: touched after the commit, and deleted"
            );
            assert!(
                fs.cursors[&path].delete_candidate().is_none(),
                "{name}: kept for good, not retried every pass"
            );
            assert!(
                notice(&fs, &format!("not deleting {path}: its 6000 bytes look archived, but its mtime or ctime changed")),
                "{name}: kept without saying why: {:?}",
                fs.notices
            );
        }
    }

    /// Review of #631: the name a file is moved aside to must not grow with
    /// the file's own name. Built from it, a source name near the 255-byte
    /// limit made a hidden name over it; the rename failed with
    /// ENAMETOOLONG on every pass and the archived file was never deleted.
    #[tokio::test]
    async fn a_file_with_a_name_near_the_length_limit_is_still_deleted() {
        let dir = tempfile::tempdir().unwrap();
        let name = format!("{}.log", "n".repeat(246));
        assert_eq!(name.len(), 250);
        let path = dir.path().join(&name).to_string_lossy().into_owned();
        std::fs::write(&path, "one\ntwo\n").unwrap();
        let mut fs = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, true)
            .with_delete_quiet_period(Duration::ZERO);
        let read = fs
            .read_batch_candidates(&src(&path), 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        fs.commit_progress(&read[0].progress_end).await.unwrap();
        assert!(
            !std::path::Path::new(&path).exists(),
            "fully archived, no quiet period, and a legal name: deleted"
        );
        let leftovers: Vec<_> = std::fs::read_dir(dir.path()).unwrap().collect();
        assert!(
            leftovers.is_empty(),
            "nothing left beside it: {leftovers:?}"
        );
    }

    /// Review of #631: the restart counterpart of the moved-mtime rule. A
    /// file rewritten past its first page while the engine was down, at the
    /// same inode and length, agrees with the seed on everything the seed
    /// recorded before #631 - and arming took the file's CURRENT mtime as the
    /// baseline, so the rewrite was deleted one quiet period later, unread.
    /// The delete is armed only when the file still has the mtime the
    /// committed batch saw.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_restart_never_arms_the_delete_of_a_file_rewritten_while_the_engine_was_down() {
        use std::os::unix::fs::MetadataExt;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("app.log").to_string_lossy().into_owned();
        let line = |tag: &str, i: usize| format!("{tag}-{i:04}-{}\n", "x".repeat(90));
        let original: String = (0..60).map(|i| line("old", i)).collect();
        let rewrite: String = (0..60)
            .map(|i| line(if i < 50 { "old" } else { "NEW" }, i))
            .collect();
        std::fs::write(&path, &original).unwrap();
        let inode = std::fs::metadata(&path).unwrap().ino();
        let mut before = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, true);
        let read = before
            .read_batch_candidates(&src(&path), 1_000, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        before.commit_progress(&read[0].progress_end).await.unwrap();
        let ProgressMarker::File {
            end_byte,
            file_size,
            mtime,
            content_fingerprint,
            tail_fingerprint,
            ..
        } = read[0].progress_end.clone()
        else {
            panic!("expected a file marker");
        };
        assert_eq!(end_byte, file_size, "the batch read the file to its end");
        assert!(
            tail_fingerprint.is_some(),
            "a read to the end records its tail"
        );

        // While the engine is down: rewritten past the first page, in place.
        let mut file = std::fs::File::options().write(true).open(&path).unwrap();
        file.write_all(rewrite.as_bytes()).unwrap();
        file.set_modified(std::time::SystemTime::UNIX_EPOCH + Duration::from_secs(1_000_000_000))
            .unwrap();
        drop(file);
        assert_eq!(std::fs::metadata(&path).unwrap().ino(), inode);

        // Seeded from a row without the tail (before #620: the mtime is the
        // only evidence, and it moved) and from one with it (#620: the tail
        // check sees the rewritten lines).
        for (row, tail) in [("no tail", None), ("a tail", tail_fingerprint)] {
            let mut after = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, true)
                .with_delete_quiet_period(Duration::ZERO);
            after.seed_committed_from(
                &path,
                end_byte,
                Some(inode),
                Some(file_size),
                content_fingerprint.clone(),
                tail,
            );
            after.arm_delete_from_seed(&path, Some(&mtime), read[0].progress_end.ctime());
            the_store_has_all(&mut after);
            let _ = after
                .read_batch_candidates(&src(&path), 1_000, 1 << 20, Duration::ZERO)
                .await;
            assert!(
                std::path::Path::new(&path).exists(),
                "seeded from a row with {row}: rewritten while the engine was down, and \
                 deleted on the seed's word"
            );
            assert!(std::fs::read_to_string(&path).unwrap() == rewrite);
        }
    }

    // ---- #619 in v0.10.0: the ctime the read recorded ---------------------

    /// A long file read to its end, committed with the default quiet period
    /// (so kept), and the marker that committed it.
    async fn archived_long_file(path: &str) -> ProgressMarker {
        std::fs::write(path, long_file("old")).unwrap();
        let mut fs = FileSource::new(vec![path.to_owned()], TelemetryFormat::Raw, true);
        let read = fs
            .read_batch_candidates(&src(path), 10_000, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        fs.commit_progress(&read[0].progress_end).await.unwrap();
        assert!(Path::new(path).exists(), "kept: not quiet yet");
        read[0].progress_end.clone()
    }

    /// Rewrite lines 50-59 of a `long_file` in place - between its first
    /// page and the page below its end, so neither fingerprint sees it - and
    /// set the mtime back to `mtime`. Only the ctime records it. A later
    /// second first, so a coarse ctime still moves.
    fn rewrite_between_the_pages_setting_the_mtime_back(path: &str, mtime: std::time::SystemTime) {
        std::thread::sleep(Duration::from_millis(1100));
        let mut file = std::fs::File::options().write(true).open(path).unwrap();
        file.write_all(long_file("NEW").as_bytes()).unwrap();
        file.set_modified(mtime).unwrap();
        drop(file);
        assert_eq!(
            std::fs::metadata(path).unwrap().modified().unwrap(),
            mtime,
            "the mtime is back where the read saw it"
        );
    }

    /// #619 (C1): a same-length rewrite between the two pages while the
    /// engine is down, with the mtime set back. Everything the seed records
    /// agrees - inode, first page, page below the end, length, mtime - and
    /// the restart took the file's ctime NOW for the candidate, so the
    /// rewrite became the baseline and the file was deleted a quiet period
    /// later, unread. The marker records the ctime the read saw, and the
    /// seed arms the delete only on that one.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_rewrite_that_sets_the_mtime_back_while_the_engine_is_down_is_never_deleted() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("app.log").to_string_lossy().into_owned();
        let marker = archived_long_file(&path).await;
        let archived_mtime = std::fs::metadata(&path).unwrap().modified().unwrap();
        let ProgressMarker::File {
            inode,
            end_byte,
            file_size,
            mtime,
            content_fingerprint,
            tail_fingerprint,
            ..
        } = marker.clone()
        else {
            panic!("expected a file marker");
        };
        rewrite_between_the_pages_setting_the_mtime_back(&path, archived_mtime);

        // The restart.
        let metadata_changed = decisions("metadata_changed");
        let mut after = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, true)
            .with_delete_quiet_period(Duration::ZERO)
            .with_delete_without_open_check(!cfg!(target_os = "linux"));
        after.seed_committed_from(
            &path,
            end_byte,
            inode,
            Some(file_size),
            content_fingerprint,
            tail_fingerprint,
        );
        after.arm_delete_from_seed(&path, Some(&mtime), marker.ctime());
        the_store_has_all(&mut after);
        let _ = after
            .read_batch_candidates(&src(&path), 10_000, 1 << 20, Duration::ZERO)
            .await;
        assert!(
            std::fs::read_to_string(&path).ok() == Some(long_file("NEW")),
            "rewritten between the pages while the engine was down, mtime set back, and \
             deleted after the restart with the rewrite unread"
        );
        assert!(
            notice(
                &after,
                &format!(
                    "not deleting {path}: its {end_byte} bytes were read and committed before the \
                     restart, but its mtime or ctime is not the one the archiving batch recorded"
                )
            ) && notice(&after, "it is KEPT")
                && notice(
                    &after,
                    "remove it by hand once you know it holds nothing new"
                ),
            "kept without saying what happened, what the engine did and what to do: {:?}",
            after.notices
        );
        assert!(decisions("metadata_changed") > metadata_changed);
    }

    /// #619 (C2): the same rewrite, mtime set back, between the batch's READ
    /// and its COMMIT - the upload and verify, or the downtime before
    /// recovery commits it. The commit compares the file with the marker's
    /// mtime (review of #689), which agrees, and took the ctime at the
    /// commit for the candidate's, so the rewrite was deleted unread. The
    /// marker's ctime is the one the read saw.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_rewrite_between_the_read_and_the_commit_that_sets_the_mtime_back_is_never_deleted() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("app.log").to_string_lossy().into_owned();
        std::fs::write(&path, long_file("old")).unwrap();
        let quiet = Duration::from_millis(50);
        let mut fs = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, true)
            .with_delete_quiet_period(quiet)
            .with_delete_without_open_check(!cfg!(target_os = "linux"));
        let read = fs
            .read_batch_candidates(&src(&path), 10_000, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        let read_mtime = std::fs::metadata(&path).unwrap().modified().unwrap();
        rewrite_between_the_pages_setting_the_mtime_back(&path, read_mtime);
        let not_archived = decisions("not_archived");
        fs.commit_progress(&read[0].progress_end).await.unwrap();
        for _ in 0..3 {
            pass_after(&mut fs, &path, quiet).await;
        }
        assert!(
            std::fs::read_to_string(&path).ok() == Some(long_file("NEW")),
            "rewritten between the read and the commit, mtime set back, and deleted with \
             the rewrite unread"
        );
        assert!(
            notice(
                &fs,
                &format!(
                    "not deleting {path}: its 12000 bytes are not the ones that were archived"
                )
            ) && notice(&fs, "is KEPT")
                && notice(&fs, "Copy it to a new name that a source pattern matches"),
            "kept without saying what happened, what the engine did and what to do: {:?}",
            fs.notices
        );
        assert!(decisions("not_archived") > not_archived);
    }

    /// Review of #713: a marker whose mtime is empty recorded none, so the
    /// file is kept - nothing proves it unchanged - with the general
    /// message, not one that says the file's mtime "is not the one the
    /// archiving batch recorded".
    #[cfg(unix)]
    #[tokio::test]
    async fn a_marker_with_no_mtime_is_kept_without_claiming_one_was_recorded() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("app.log").to_string_lossy().into_owned();
        std::fs::write(&path, "one\ntwo\n").unwrap();
        let mut fs = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, true)
            .with_delete_quiet_period(Duration::ZERO)
            .with_delete_without_open_check(!cfg!(target_os = "linux"));
        let read = fs
            .read_batch_candidates(&src(&path), 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        let mut end = read[0].progress_end.clone();
        if let ProgressMarker::File { mtime, .. } = &mut end {
            mtime.clear();
        }
        fs.commit_progress(&end).await.unwrap();
        assert!(
            Path::new(&path).exists(),
            "deleted on a marker that recorded no mtime"
        );
        assert!(
            notice(
                &fs,
                &format!("not deleting {path}: its 8 bytes look archived")
            ) && !notice(&fs, "is not the one the archiving batch recorded"),
            "{:?}",
            fs.notices
        );
    }

    /// #619 (C3): a ledger row written before the marker recorded a ctime
    /// arms the delete after a restart exactly as it did: the candidate
    /// takes the file's ctime at the restart. Refusing such rows would strand
    /// every file archived within the last quiet period at the upgrade; the
    /// rewrite C1 catches stays the documented limit for those rows only.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_row_without_a_ctime_arms_the_delete_as_before() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("app.log").to_string_lossy().into_owned();
        let ProgressMarker::File {
            inode,
            end_byte,
            file_size,
            mtime,
            content_fingerprint,
            tail_fingerprint,
            prefix_digest,
            ..
        } = archived_long_file(&path).await
        else {
            panic!("expected a file marker");
        };
        let quiet = Duration::from_millis(50);
        let mut after = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, true)
            .with_delete_quiet_period(quiet)
            .with_delete_without_open_check(!cfg!(target_os = "linux"));
        after.seed_committed_from(
            &path,
            end_byte,
            inode,
            Some(file_size),
            content_fingerprint,
            tail_fingerprint,
        );
        // A real row without a ctime has no digest either, and that keeps the
        // file (`before_delete_tests`). Here it is the ctime that is asked for.
        after.seed_prefix_digest(&path, end_byte, prefix_digest);
        after.arm_delete_from_seed(&path, Some(&mtime), None);
        assert!(
            after.cursors[&path].delete_candidate().is_some(),
            "a row with no ctime arms the delete, as before"
        );
        std::thread::sleep(quiet * 2);
        the_store_has_all(&mut after);
        pass_after(&mut after, &path, quiet).await;
        assert!(
            !Path::new(&path).exists(),
            "fully archived, unwritten for the quiet period since the restart, so deleted"
        );
    }

    /// #619 (C4): the marker's ctime comes from the fstat AFTER the read,
    /// with its mtime and length. A file that a writer appends to while the
    /// read is under way - and then leaves alone - ends where the read
    /// ended, and is deleted once covered. A ctime from the fstat BEFORE the
    /// read would never match the file again, and the file would never be
    /// deleted. The seam appends between the two.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_file_that_stops_growing_during_the_read_is_still_deleted() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("app.log").to_string_lossy().into_owned();
        std::fs::write(&path, "one\ntwo\n").unwrap();
        let writer_path = path.clone();
        READ_HOOKS
            .lock()
            .unwrap()
            .get_or_insert_with(HashMap::new)
            .insert(
                path.clone(),
                Box::new(move || {
                    // A later second, so a coarse ctime still moves.
                    std::thread::sleep(Duration::from_millis(1100));
                    std::fs::OpenOptions::new()
                        .append(true)
                        .open(&writer_path)
                        .unwrap()
                        .write_all(b"three\n")
                        .unwrap();
                }),
            );
        let mut fs = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, true)
            .with_delete_quiet_period(Duration::ZERO)
            .with_delete_without_open_check(!cfg!(target_os = "linux"));
        let read = fs
            .read_batch_candidates(&src(&path), 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        assert_eq!(
            read[0].records,
            vec![b"one".to_vec(), b"two".to_vec(), b"three".to_vec()],
            "the seam did not append during the read, so this test proves nothing"
        );
        fs.commit_progress(&read[0].progress_end).await.unwrap();
        assert!(
            !Path::new(&path).exists(),
            "fully archived and left alone after the read, yet kept: {:?}",
            fs.notices
        );
    }

    /// Review of #631 (P1): moving a file aside must never replace a file
    /// that already has the aside name - one left by a crash, or anyone
    /// else's. A plain rename replaces it silently. The seam forces the
    /// first aside name onto an existing file.
    #[tokio::test]
    async fn moving_a_file_aside_never_replaces_a_file_already_at_that_name() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("app.log").to_string_lossy().into_owned();
        let taken = dir.path().join(".vtop-delete.taken");
        std::fs::write(&path, "one\ntwo\n").unwrap();
        std::fs::write(&taken, "a crash left this, and it is not archived\n").unwrap();
        let mut fs = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, true)
            .with_delete_quiet_period(Duration::ZERO);
        fs.first_aside = Some(taken.clone());
        let read = fs
            .read_batch_candidates(&src(&path), 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        fs.commit_progress(&read[0].progress_end).await.unwrap();
        assert_eq!(
            std::fs::read_to_string(&taken).ok().as_deref(),
            Some("a crash left this, and it is not archived\n"),
            "the file already at the aside name was replaced"
        );
        assert!(
            !std::path::Path::new(&path).exists(),
            "the delete still went ahead, under a fresh aside name"
        );
        let names: Vec<_> = std::fs::read_dir(dir.path())
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .collect();
        assert_eq!(names, vec![std::ffi::OsString::from(".vtop-delete.taken")]);
    }

    // ---- #619 after #631: whether a process holds the file open ------------

    /// #631's first residual (#619): a writer that holds the log open with
    /// `O_APPEND` and is silent for longer than the quiet period. The file
    /// looks finished - same length, same mtime - so the quiet period ran out
    /// and the file was deleted; the writer's next line went into the unlinked
    /// inode, which nothing reads. How long a file has been quiet cannot say
    /// whether a process still holds it open.
    ///
    /// Linux only: the proof is a write lease, and off Linux the delete is
    /// either refused or, with `delete_without_open_check`, made on the
    /// quiet period alone, which loses the line by the operator's choice.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn a_writer_silent_for_longer_than_the_quiet_period_keeps_the_file_it_holds_open() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("app.log").to_string_lossy().into_owned();
        let mut writer = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&path)
            .unwrap();
        writer.write_all(b"one\ntwo\n").unwrap();
        let quiet = Duration::from_millis(50);
        let mut fs = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, true)
            .with_delete_quiet_period(quiet);
        let pass = fs
            .read_all_batch_candidates(&[src(&path)], 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        let reads = pass.outcomes[0].result.as_ref().unwrap();
        assert_eq!(reads[0].records.len(), 2);
        fs.commit_progress(&reads[0].progress_end).await.unwrap();

        // Silent for twice the quiet period, the descriptor still open; the
        // engine's next pass finds the quiet period over.
        std::thread::sleep(quiet * 2);
        fs.read_all_batch_candidates(&[src(&path)], 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        writer.write_all(b"three\n").unwrap();
        assert_eq!(
            std::fs::read_to_string(&path).ok().as_deref(),
            Some("one\ntwo\nthree\n"),
            "deleted while a writer still held it open; \"three\" went into an unlinked \
             inode that nothing will read"
        );
        assert!(
            notice(&fs, &format!("not deleting {path}: it is open elsewhere")),
            "kept without saying why: {:?}",
            fs.notices
        );
        let next = fs
            .read_batch_candidates(&src(&path), 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        assert_eq!(
            next[0].records,
            vec![b"three".to_vec()],
            "the line the writer wrote after its silence is read for archiving"
        );
    }

    /// #631's second residual (#619): a writer that holds the file open, and
    /// whose write lands after the delete's final check of the file moved
    /// aside but before the unlink. The check saw the file unchanged, so the
    /// unlink took the write with it. The seam writes exactly there, through
    /// the writer's own descriptor, if the delete gets that far - on the
    /// delete before #619 was finished it did. Now the writer's open
    /// descriptor stops it at the lease, and the writer writes after the
    /// delete instead. Linux only, for the reason the test above gives.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn a_write_between_the_final_check_and_the_unlink_is_not_lost() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("app.log").to_string_lossy().into_owned();
        let mut writer = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&path)
            .unwrap();
        writer.write_all(b"one\ntwo\n").unwrap();
        let mut fs = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, true)
            .with_delete_quiet_period(Duration::ZERO);
        // The writer's next line: written at the seam if the delete gets
        // that far, and after the delete otherwise.
        let late = std::sync::Arc::new(std::sync::Mutex::new(Some(writer.try_clone().unwrap())));
        let at_seam = late.clone();
        fs.before_unlink = Some(std::sync::Arc::new(move |_| {
            if let Some(mut w) = at_seam.lock().unwrap().take() {
                w.write_all(b"three\n").unwrap();
            }
        }));
        let read = fs
            .read_batch_candidates(&src(&path), 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        assert_eq!(read[0].records.len(), 2);
        fs.commit_progress(&read[0].progress_end).await.unwrap();
        if let Some(mut w) = late.lock().unwrap().take() {
            w.write_all(b"three\n").unwrap();
        }
        assert_eq!(
            std::fs::read_to_string(&path).ok().as_deref(),
            Some("one\ntwo\nthree\n"),
            "the write that landed between the final check and the unlink was unlinked \
             with the file, unarchived"
        );
        let next = fs
            .read_batch_candidates(&src(&path), 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        assert_eq!(next[0].records, vec![b"three".to_vec()]);
    }

    /// #619: a writer that OPENS the file while the delete is under way -
    /// after the decision, before the move aside - holds a descriptor on the
    /// inode about to be unlinked. Every check of the file still passes,
    /// since it has not written yet; it writes once the delete is over, into
    /// a file no path names. The seam opens the file from another thread,
    /// as another process would, and the write comes after the delete.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn a_writer_that_opens_the_file_while_it_is_being_deleted_keeps_it() {
        use std::sync::{mpsc, Arc, Mutex};
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("app.log").to_string_lossy().into_owned();
        std::fs::write(&path, "one\ntwo\n").unwrap();
        let mut fs = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, true)
            .with_delete_quiet_period(Duration::ZERO);
        let (go, wait_for_go) = mpsc::channel::<()>();
        let wait_for_go = Arc::new(Mutex::new(Some(wait_for_go)));
        let opener: Arc<Mutex<Option<std::thread::JoinHandle<()>>>> = Arc::default();
        let (seam_opener, seam_path) = (opener.clone(), path.clone());
        fs.after_lease = Some(Arc::new(move |_| {
            let Some(wait_for_go) = wait_for_go.lock().unwrap().take() else {
                return;
            };
            use std::os::unix::fs::MetadataExt;
            let inode = std::fs::metadata(&seam_path).unwrap().ino();
            let (opened, has_opened) = mpsc::channel::<()>();
            let path = seam_path.clone();
            *seam_opener.lock().unwrap() = Some(std::thread::spawn(move || {
                let mut w = std::fs::OpenOptions::new()
                    .append(true)
                    .open(&path)
                    .unwrap();
                let _ = opened.send(());
                wait_for_go.recv().unwrap();
                w.write_all(b"late\n").unwrap();
            }));
            // Wait until the open has reached the file: it either returned
            // (nothing held it up) or is waiting on the lease, which
            // /proc/locks then shows breaking for this inode. No sleep to
            // guess at, so a slow machine cannot turn this into the
            // in-flight case the grace covers.
            let breaking = format!(":{inode} ");
            let deadline = std::time::Instant::now() + Duration::from_secs(10);
            while std::time::Instant::now() < deadline {
                if has_opened.try_recv().is_ok() {
                    return;
                }
                let locks = std::fs::read_to_string("/proc/locks").unwrap_or_default();
                if locks
                    .lines()
                    .any(|l| l.contains("LEASE") && l.contains("BREAKING") && l.contains(&breaking))
                {
                    return;
                }
                std::thread::sleep(Duration::from_millis(2));
            }
            panic!("the opener never reached the file");
        }));
        let read = fs
            .read_batch_candidates(&src(&path), 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        fs.commit_progress(&read[0].progress_end).await.unwrap();
        let opener = opener.lock().unwrap().take().expect(
            "the seam never ran, so the delete never got that far and this test proves nothing",
        );
        go.send(()).unwrap();
        opener.join().unwrap();
        assert_eq!(
            std::fs::read_to_string(&path).ok().as_deref(),
            Some("one\ntwo\nlate\n"),
            "a writer opened the file while it was being deleted, and \"late\" went into \
             the unlinked inode"
        );
        let next = fs
            .read_batch_candidates(&src(&path), 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        assert_eq!(next[0].records, vec![b"late".to_vec()]);
    }

    // ---- #619, v0.10.0: the opt-in, and opens that arrive late -----------

    /// O1 (#619): with `delete_without_open_check` and no lease to be had,
    /// the delete is made on the quiet period alone. It used to be logged
    /// "deleted P: ... and open in no process" and counted `deleted`, which
    /// is false here: nothing checked. A writer holding the file open and
    /// silent for longer than the quiet period is exactly the case the
    /// opt-in gives up, and its next line goes into the unlinked inode; the
    /// message has to say so, and the count has to let an alert see it.
    #[cfg(unix)]
    #[tokio::test]
    async fn an_unchecked_delete_says_so_and_is_counted() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("app.log").to_string_lossy().into_owned();
        let mut writer = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&path)
            .unwrap();
        writer.write_all(b"one\ntwo\n").unwrap();
        let quiet = Duration::from_millis(50);
        let mut fs = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, true)
            .with_delete_quiet_period(quiet)
            .with_delete_without_open_check(true);
        fs.no_open_check = true;
        let unchecked_before = decisions("deleted_unchecked");
        let read = fs
            .read_batch_candidates(&src(&path), 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        fs.commit_progress(&read[0].progress_end).await.unwrap();
        pass_after(&mut fs, &path, quiet).await;
        assert!(
            !Path::new(&path).exists(),
            "kept although the operator chose the quiet period alone: {:?}",
            fs.notices
        );
        // The opt-in's documented loss: the writer's next line goes into a
        // file no path names.
        writer.write_all(b"three\n").unwrap();
        assert!(!Path::new(&path).exists());
        assert!(
            !fs.notices.iter().any(|n| n.contains("open in no process")),
            "an unchecked delete claimed the file was open in no process: {:?}",
            fs.notices
        );
        assert!(
            notice(
                &fs,
                &format!(
                    "deleted {path} without proof that no process had it open: \
                     sources.file.delete_without_open_check is set and no lease can be taken \
                     here (the test turned the open-file check off)"
                )
            ) && notice(&fs, "so the engine unlinked it")
                && notice(&fs, "loses every line it writes from now on")
                && notice(&fs, "unset delete_without_open_check"),
            "the unchecked delete did not say what happened, what the engine did and what to \
             do: {:?}",
            fs.notices
        );
        assert!(
            decisions("deleted_unchecked") > unchecked_before,
            "the unchecked delete was not counted as deleted_unchecked"
        );
    }

    /// O2 (#619): "where the check is possible it is always made, and an
    /// open file is kept whatever the key says" (the docs of
    /// `delete_without_open_check`). True in `DeleteJob::run`, which matches
    /// `Sole::Open` before it looks at the opt-in; nothing tested it.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn a_writer_that_holds_the_file_keeps_it_even_with_the_opt_in() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("app.log").to_string_lossy().into_owned();
        let mut writer = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&path)
            .unwrap();
        writer.write_all(b"one\ntwo\n").unwrap();
        let mut fs = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, true)
            .with_delete_quiet_period(Duration::ZERO)
            .with_delete_without_open_check(true);
        let open_before = decisions("open");
        let read = fs
            .read_batch_candidates(&src(&path), 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        fs.commit_progress(&read[0].progress_end).await.unwrap();
        writer.write_all(b"three\n").unwrap();
        assert_eq!(
            std::fs::read_to_string(&path).ok().as_deref(),
            Some("one\ntwo\nthree\n"),
            "deleted under the opt-in although the lease showed a writer holding it open"
        );
        assert!(
            notice(&fs, &format!("not deleting {path}: it is open elsewhere")),
            "kept without saying why: {:?}",
            fs.notices
        );
        assert!(decisions("open") > open_before, "the keep was not counted");
        let next = fs
            .read_batch_candidates(&src(&path), 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        assert_eq!(next[0].records, vec![b"three".to_vec()]);
    }

    /// A descriptor that has resolved `path` to its file without opening it
    /// (`O_PATH`): opened later through `/proc/self/fd/N`, it is an open of
    /// that file wherever its name has gone - an open that resolved the path
    /// early and reaches the file late (see `write_lease`'s spike test).
    #[cfg(target_os = "linux")]
    fn resolved(path: &str) -> std::fs::File {
        use std::os::unix::fs::OpenOptionsExt;
        std::fs::OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_PATH)
            .open(path)
            .unwrap()
    }

    /// Open the file `resolved` resolved to, for appending, as the late
    /// opener would.
    #[cfg(target_os = "linux")]
    fn open_resolved(resolved: &std::fs::File) -> std::fs::File {
        use std::os::fd::AsRawFd;
        std::fs::OpenOptions::new()
            .append(true)
            .open(format!("/proc/self/fd/{}", resolved.as_raw_fd()))
            .unwrap()
    }

    /// S1 (#619, condition 12 of #689, which had no test): an open of the
    /// path that resolved it to the file before the delete's rename, and
    /// reaches the lease after it, inside the grace. The grace exists for
    /// this open: it breaks the lease, the file is put back under its name,
    /// and the opener writes into a file that still has one.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn an_open_that_resolved_the_path_before_the_rename_and_lands_in_the_grace_keeps_the_file(
    ) {
        use std::os::unix::fs::MetadataExt;
        use std::sync::{Arc, Mutex};
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("app.log").to_string_lossy().into_owned();
        std::fs::write(&path, "one\ntwo\n").unwrap();
        let mut fs = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, true)
            .with_delete_quiet_period(Duration::ZERO);
        let early: Arc<Mutex<Option<std::fs::File>>> = Arc::default();
        let opener: Arc<Mutex<Option<std::thread::JoinHandle<()>>>> = Arc::default();
        let (seam_early, seam_path) = (early.clone(), path.clone());
        // Under the lease, before the rename: the lookup finds the file.
        fs.after_lease = Some(Arc::new(move |_| {
            let mut slot = seam_early.lock().unwrap();
            if slot.is_none() {
                *slot = Some(resolved(&seam_path));
            }
        }));
        // Moved aside, the grace not yet begun: the open lands now, and the
        // seam waits until it has reached the file - /proc/locks shows the
        // lease breaking - so the grace, not a race, is what is tested.
        let (seam_early, seam_opener) = (early.clone(), opener.clone());
        fs.after_aside = Some(Arc::new(move |_| {
            let Some(early) = seam_early.lock().unwrap().take() else {
                return;
            };
            let inode = early.metadata().unwrap().ino();
            *seam_opener.lock().unwrap() = Some(std::thread::spawn(move || {
                open_resolved(&early).write_all(b"late\n").unwrap();
            }));
            let breaking = format!(":{inode} ");
            let deadline = std::time::Instant::now() + Duration::from_secs(10);
            while std::time::Instant::now() < deadline {
                let locks = std::fs::read_to_string("/proc/locks").unwrap_or_default();
                if locks
                    .lines()
                    .any(|l| l.contains("LEASE") && l.contains("BREAKING") && l.contains(&breaking))
                {
                    return;
                }
                std::thread::sleep(Duration::from_millis(2));
            }
            panic!("the late open never reached the file");
        }));
        let read = fs
            .read_batch_candidates(&src(&path), 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        fs.commit_progress(&read[0].progress_end).await.unwrap();
        let opener = opener.lock().unwrap().take().expect(
            "the seam never ran, so the delete never got that far and this test proves nothing",
        );
        opener.join().unwrap();
        assert_eq!(
            std::fs::read_to_string(&path).ok().as_deref(),
            Some("one\ntwo\nlate\n"),
            "an open that resolved the path before the rename landed in the grace, and \"late\" \
             went into the unlinked inode"
        );
        assert!(
            notice(
                &fs,
                &format!(
                    "not deleting {path}: a process opened it while it was being deleted; it \
                     was put back under its name"
                )
            ),
            "kept without saying why: {:?}",
            fs.notices
        );
        let next = fs
            .read_batch_candidates(&src(&path), 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        assert_eq!(next[0].records, vec![b"late".to_vec()]);
    }

    /// S2 (#619): an open that resolved the path before the rename and
    /// reaches the file after the final check, just before the unlink -
    /// longer than the grace. The unlink cannot be undone, so the file is
    /// deleted and what the opener writes is lost: the limit the grace
    /// bounds. The engine sees the broken lease after the unlink, and must
    /// say so as an error, count it, and let the test read it back. It
    /// logged the error from the delete thread, outside `notify`, and no
    /// test asserted it.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn an_open_between_the_final_check_and_the_unlink_is_logged_and_counted() {
        use std::os::unix::fs::MetadataExt;
        use std::sync::{Arc, Mutex};
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("app.log").to_string_lossy().into_owned();
        std::fs::write(&path, "one\ntwo\n").unwrap();
        let mut fs = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, true)
            .with_delete_quiet_period(Duration::ZERO);
        let early: Arc<Mutex<Option<std::fs::File>>> = Arc::default();
        let opener: Arc<Mutex<Option<std::thread::JoinHandle<()>>>> = Arc::default();
        let (seam_early, seam_path) = (early.clone(), path.clone());
        fs.after_lease = Some(Arc::new(move |_| {
            let mut slot = seam_early.lock().unwrap();
            if slot.is_none() {
                *slot = Some(resolved(&seam_path));
            }
        }));
        let (seam_early, seam_opener) = (early.clone(), opener.clone());
        fs.before_unlink = Some(Arc::new(move |_| {
            let Some(early) = seam_early.lock().unwrap().take() else {
                return;
            };
            let inode = early.metadata().unwrap().ino();
            let (opened, has_opened) = std::sync::mpsc::channel::<()>();
            *seam_opener.lock().unwrap() = Some(std::thread::spawn(move || {
                let mut w = open_resolved(&early);
                let _ = opened.send(());
                w.write_all(b"late\n").unwrap();
            }));
            // Until the open has reached the file: /proc/locks shows the
            // lease breaking for this inode.
            let breaking = format!(":{inode} ");
            let deadline = std::time::Instant::now() + Duration::from_secs(10);
            while std::time::Instant::now() < deadline {
                if has_opened.try_recv().is_ok() {
                    return;
                }
                let locks = std::fs::read_to_string("/proc/locks").unwrap_or_default();
                if locks
                    .lines()
                    .any(|l| l.contains("LEASE") && l.contains("BREAKING") && l.contains(&breaking))
                {
                    return;
                }
                std::thread::sleep(Duration::from_millis(2));
            }
            panic!("the late open never reached the file");
        }));
        let at_unlink_before = decisions("opened_at_unlink");
        let read = fs
            .read_batch_candidates(&src(&path), 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        fs.commit_progress(&read[0].progress_end).await.unwrap();
        opener
            .lock()
            .unwrap()
            .take()
            .expect("the seam never ran, so the delete never got that far")
            .join()
            .unwrap();
        assert!(
            !Path::new(&path).exists(),
            "the unlink had already been decided; the file should be gone"
        );
        assert!(
            notice(
                &fs,
                &format!(
                    "deleted {path} after a process opened it between the final check and the \
                     unlink"
                )
            ) && notice(&fs, "is not archived")
                && notice(&fs, "Find the writer that opens this path by name"),
            "an open that reached the file at the unlink was not said: {:?}",
            fs.notices
        );
        assert!(
            decisions("opened_at_unlink") > at_unlink_before,
            "an open that reached the file at the unlink was not counted"
        );
    }

    /// #619: where the engine cannot check whether another process holds the
    /// file open - a platform without write leases, a filesystem that does
    /// not support them (NFS, FUSE), or a file owned by another user without
    /// CAP_LEASE - the quiet period is all that is left, and it is a guess. The
    /// delete is refused, loudly, rather than risk a writer's lines; the
    /// candidate is dropped so the refusal is not retried every pass. An
    /// operator who sets `delete_without_open_check` gets the quiet period
    /// alone, by choice.
    #[tokio::test]
    async fn a_delete_is_refused_where_no_open_check_is_possible_unless_configured() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("app.log").to_string_lossy().into_owned();
        std::fs::write(&path, "one\ntwo\n").unwrap();
        // On Linux this is the constructor's default, so the test pins it.
        // Off Linux this crate's tests turn the opt-in on, so it is turned
        // off here.
        let fs = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, true)
            .with_delete_quiet_period(Duration::ZERO);
        #[cfg(not(target_os = "linux"))]
        let fs = fs.with_delete_without_open_check(false);
        let mut fs = fs;
        fs.no_open_check = true;
        let refusals_before = decisions("no_open_check");
        let read = fs
            .read_batch_candidates(&src(&path), 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        fs.commit_progress(&read[0].progress_end).await.unwrap();
        assert!(
            decisions("no_open_check") > refusals_before,
            "a refusal must be counted, so an alert can catch it without parsing logs"
        );
        assert_eq!(
            std::fs::read_to_string(&path).ok().as_deref(),
            Some("one\ntwo\n"),
            "deleted on the quiet period alone, with no way to tell whether a writer holds it \
             open"
        );
        assert!(
            fs.cursors[&path].delete_candidate().is_none(),
            "a refusal that cannot change is not retried on every pass"
        );
        assert!(
            notice(
                &fs,
                &format!(
                    "not deleting {path}: the engine cannot check that no process holds it open"
                )
            ) && notice(&fs, "delete_without_open_check"),
            "refused without saying why and what to do: {:?}",
            fs.notices
        );

        let mut fs = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, true)
            .with_delete_quiet_period(Duration::ZERO)
            .with_delete_without_open_check(true);
        fs.no_open_check = true;
        let read = fs
            .read_batch_candidates(&src(&path), 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        fs.commit_progress(&read[0].progress_end).await.unwrap();
        assert!(
            !std::path::Path::new(&path).exists(),
            "with delete_without_open_check the operator chose the quiet period alone"
        );
    }

    /// #619, macOS and every Unix but Linux: the engine has no write-lease
    /// check there, so nothing can prove that no process holds a file open, and with the
    /// default configuration a fully archived file is KEPT, said and
    /// counted. Unlike the test above, no seam: this is the platform's own
    /// answer (`write_lease::take`), which no CI job ran before the macOS
    /// job. With `delete_without_open_check` the file is deleted on the
    /// quiet period alone.
    ///
    /// Unix only: on Windows a file has no inode number, so a delete is
    /// never provable and the refusal is a different one.
    #[cfg(all(unix, not(target_os = "linux")))]
    #[tokio::test]
    async fn without_a_lease_a_delete_is_refused_unless_configured() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("app.log").to_string_lossy().into_owned();
        std::fs::write(&path, "one\ntwo\n").unwrap();
        // The production default; this crate's tests turn it on off Linux.
        let mut fs = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, true)
            .with_delete_quiet_period(Duration::ZERO)
            .with_delete_without_open_check(false);
        let refusals_before = decisions("no_open_check");
        let read = fs
            .read_batch_candidates(&src(&path), 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        fs.commit_progress(&read[0].progress_end).await.unwrap();
        assert_eq!(
            std::fs::read_to_string(&path).ok().as_deref(),
            Some("one\ntwo\n"),
            "deleted with no way to tell whether a writer holds it open, and the operator \
             did not choose the quiet period alone"
        );
        assert!(
            decisions("no_open_check") > refusals_before,
            "the refusal was not counted under no_open_check"
        );
        assert!(
            notice(
                &fs,
                &format!(
                    "not deleting {path}: the engine cannot check that no process holds it \
                     open (this platform has no check"
                )
            ) && notice(&fs, "it is KEPT")
                && notice(&fs, "delete_without_open_check: true"),
            "refused without saying what happened, what the engine did and what to do: {:?}",
            fs.notices
        );

        let mut fs = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, true)
            .with_delete_quiet_period(Duration::ZERO)
            .with_delete_without_open_check(true);
        let read = fs
            .read_batch_candidates(&src(&path), 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        fs.commit_progress(&read[0].progress_end).await.unwrap();
        assert!(
            !std::path::Path::new(&path).exists(),
            "with delete_without_open_check the file is deleted on the quiet period alone"
        );
        let left: Vec<_> = std::fs::read_dir(dir.path())
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .collect();
        assert!(
            left.is_empty(),
            "the delete left {left:?} behind: moved aside and never unlinked"
        );
    }

    /// The identity behind a delete is `continuity::proves` (#647): positive
    /// proof, where anything unknown answers no. The delete path had its own
    /// test, which passed a marker with no first-page fingerprint on the
    /// inode and the length alone. A same-inode rewrite of the same length
    /// that landed before the commit was then deleted, unread.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_commit_that_names_no_first_page_never_deletes_the_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("app.log").to_string_lossy().into_owned();
        std::fs::write(&path, "one\ntwo\n").unwrap();
        let mut fs = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, true)
            .with_delete_quiet_period(Duration::ZERO);
        let read = fs
            .read_batch_candidates(&src(&path), 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        let mut end = read[0].progress_end.clone();
        if let ProgressMarker::File {
            content_fingerprint,
            tail_fingerprint,
            ..
        } = &mut end
        {
            *content_fingerprint = None;
            *tail_fingerprint = None;
        }
        // Rewritten in place before the commit lands: same inode and length.
        std::fs::File::options()
            .write(true)
            .open(&path)
            .unwrap()
            .write_all(b"ONE\nTWO\n")
            .unwrap();
        fs.commit_progress(&end).await.unwrap();
        assert_eq!(
            std::fs::read_to_string(&path).ok().as_deref(),
            Some("ONE\nTWO\n"),
            "a commit naming no first page cannot prove the file at the path is the one it \
             read, and the rewrite was deleted unread"
        );
    }

    // ---- #619: every condition a delete can meet --------------------------

    /// Read `path` to its end and commit it, with `quiet` as the quiet period.
    async fn committed(path: &str, quiet: Duration) -> FileSource {
        let mut fs = FileSource::new(vec![path.to_owned()], TelemetryFormat::Raw, true)
            .with_delete_quiet_period(quiet);
        let read = fs
            .read_batch_candidates(&src(path), 10_000, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        fs.commit_progress(&read[0].progress_end).await.unwrap();
        fs
    }

    /// Past a tick of the clock that files are stamped with. On many systems it
    /// moves every 1 to 10 ms only, so a chmod right after a write and a commit
    /// can leave the ctime as it was.
    #[cfg(unix)]
    fn next_file_time() {
        std::thread::sleep(Duration::from_millis(50));
    }

    /// After the quiet period, a read pass: where a due delete runs.
    async fn pass_after(fs: &mut FileSource, path: &str, quiet: Duration) -> Vec<ReadResult> {
        std::thread::sleep(quiet * 2);
        fs.read_batch_candidates(&src(path), 10_000, 1 << 20, Duration::ZERO)
            .await
            .unwrap_or_default()
    }

    /// copytruncate while the delete waits: the file is copied away and cut
    /// to nothing, and the writer goes on into it. Shorter than what was
    /// archived, so not the file archived: kept, said, and its new content
    /// read from byte 0.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_copytruncate_while_the_delete_waits_keeps_the_new_content() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("app.log").to_string_lossy().into_owned();
        std::fs::write(&path, "one\ntwo\n").unwrap();
        let quiet = Duration::from_millis(50);
        let mut fs = committed(&path, quiet).await;
        std::fs::copy(&path, format!("{path}.1")).unwrap();
        let file = std::fs::File::options().write(true).open(&path).unwrap();
        file.set_len(0).unwrap();
        drop(file);
        std::fs::OpenOptions::new()
            .append(true)
            .open(&path)
            .unwrap()
            .write_all(b"new\n")
            .unwrap();
        let reads = pass_after(&mut fs, &path, quiet).await;
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "new\n");
        assert_eq!(
            lines(&reads),
            ["new"],
            "the new content is read from byte 0"
        );
        assert!(
            notice(
                &fs,
                &format!("not deleting {path}: it is 4 bytes, shorter than the 8 archived")
            ),
            "{:?}",
            fs.notices
        );
    }

    /// A rename rotation while the delete waits: `app.log` becomes
    /// `app.log.1` and the writer creates a new `app.log`. The new file is
    /// another inode: kept, said, and read; the rotated one is left alone.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_rename_rotation_while_the_delete_waits_deletes_neither_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("app.log").to_string_lossy().into_owned();
        let rotated = format!("{path}.1");
        std::fs::write(&path, "one\ntwo\n").unwrap();
        let quiet = Duration::from_millis(50);
        let mut fs = committed(&path, quiet).await;
        std::fs::rename(&path, &rotated).unwrap();
        std::fs::write(&path, "fresh\n").unwrap();
        let reads = pass_after(&mut fs, &path, quiet).await;
        assert_eq!(std::fs::read_to_string(&rotated).unwrap(), "one\ntwo\n");
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "fresh\n");
        assert_eq!(lines(&reads), ["fresh"]);
        assert!(
            notice(&fs, &format!("not deleting {path}: another file (inode")),
            "{:?}",
            fs.notices
        );
    }

    /// A rename rotation DURING the delete, between its open of the path and
    /// its move aside: the move then takes the NEW file. Its check that the
    /// name moved is the file it leased puts the new file back; nothing is
    /// deleted. Without that check the old file passed every other test and
    /// the new one was unlinked in its place.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_rename_rotation_during_the_delete_never_deletes_the_new_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("app.log").to_string_lossy().into_owned();
        let rotated = format!("{path}.1");
        std::fs::write(&path, "one\ntwo\n").unwrap();
        let mut fs = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, true)
            .with_delete_quiet_period(Duration::ZERO);
        let (from, to) = (path.clone(), rotated.clone());
        let once = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let seam = once.clone();
        fs.after_lease = Some(std::sync::Arc::new(move |_| {
            if !seam.swap(true, std::sync::atomic::Ordering::SeqCst) {
                std::fs::rename(&from, &to).unwrap();
                std::fs::write(&from, "fresh!!\n").unwrap();
            }
        }));
        let read = fs
            .read_batch_candidates(&src(&path), 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        fs.commit_progress(&read[0].progress_end).await.unwrap();
        assert!(
            once.load(std::sync::atomic::Ordering::SeqCst),
            "the seam never ran"
        );
        assert_eq!(
            std::fs::read_to_string(&path).ok().as_deref(),
            Some("fresh!!\n"),
            "the new file was deleted in the rotated one's place"
        );
        assert_eq!(std::fs::read_to_string(&rotated).unwrap(), "one\ntwo\n");
        assert!(
            notice(&fs, &format!("not deleting {path}: another file (inode")),
            "{:?}",
            fs.notices
        );
    }

    /// A file replaced at the path by another inode (written elsewhere and
    /// renamed over it) while the delete waits: kept, said, and read.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_file_replaced_by_another_inode_is_never_deleted() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("app.log").to_string_lossy().into_owned();
        std::fs::write(&path, "one\ntwo\n").unwrap();
        let quiet = Duration::from_millis(50);
        let mut fs = committed(&path, quiet).await;
        let staged = dir.path().join("staged");
        std::fs::write(&staged, "ONE\nTWO\n").unwrap();
        std::fs::rename(&staged, &path).unwrap();
        let reads = pass_after(&mut fs, &path, quiet).await;
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "ONE\nTWO\n");
        assert_eq!(lines(&reads), ["ONE", "TWO"]);
        assert!(
            notice(&fs, &format!("not deleting {path}: another file (inode")),
            "{:?}",
            fs.notices
        );
    }

    /// 120 lines of 100 bytes: lines 50-59 sit past the first page and
    /// before the page that ends at the end of the file.
    fn long_file(tag_middle: &str) -> String {
        (0..120)
            .map(|i| {
                let tag = if (50..60).contains(&i) {
                    tag_middle
                } else {
                    "old"
                };
                format!("{tag}-{i:04}-{}\n", "x".repeat(90))
            })
            .collect()
    }

    /// A same-length rewrite confined BETWEEN the first page and the page
    /// below the archived end, in place. Neither fingerprint sees it. With a
    /// new mtime, #631 took it for a touch and deleted it a quiet period
    /// later; with the mtime set back, it looked unchanged and was deleted at
    /// once. The ctime moves either way, and no process can set it back.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_rewrite_between_the_two_pages_is_never_deleted() {
        let dir = tempfile::tempdir().unwrap();
        let (original, rewrite) = (long_file("old"), long_file("NEW"));
        assert_eq!(original.len(), rewrite.len());
        let quiet = Duration::from_millis(50);
        for set_mtime_back in [false, true] {
            let path = dir
                .path()
                .join(format!("app-{set_mtime_back}.log"))
                .to_string_lossy()
                .into_owned();
            std::fs::write(&path, &original).unwrap();
            let mut fs = committed(&path, quiet).await;
            let archived_mtime = std::fs::metadata(&path).unwrap().modified().unwrap();
            // A later second, so a coarse mtime still moves.
            std::thread::sleep(Duration::from_millis(1100));
            let mut file = std::fs::File::options().write(true).open(&path).unwrap();
            file.write_all(rewrite.as_bytes()).unwrap();
            if set_mtime_back {
                file.set_modified(archived_mtime).unwrap();
            }
            drop(file);
            for _ in 0..3 {
                pass_after(&mut fs, &path, quiet).await;
            }
            assert!(
                std::fs::read_to_string(&path).ok().as_deref() == Some(rewrite.as_str()),
                "rewritten between the pages (mtime set back: {set_mtime_back}), and deleted \
                 with the rewrite unread"
            );
            assert!(
                notice(
                    &fs,
                    &format!(
                        "not deleting {path}: its 12000 bytes are not the ones that were archived"
                    )
                ),
                "{:?}",
                fs.notices
            );
        }
    }

    /// The same rewrite between the two pages, landing after the READ and
    /// before the COMMIT - the whole upload and verify, or the whole downtime
    /// for a batch recovery commits after a crash (review of #689). The
    /// covering commit took the file as it found it for the baseline, so the
    /// rewrite became "unchanged" and was deleted unread. The marker's mtime,
    /// taken through the descriptor the batch read, is the baseline now.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_rewrite_between_the_read_and_the_commit_is_never_deleted() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("app.log").to_string_lossy().into_owned();
        let (original, rewrite) = (long_file("old"), long_file("NEW"));
        std::fs::write(&path, &original).unwrap();
        let quiet = Duration::from_millis(50);
        let mut fs = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, true)
            .with_delete_quiet_period(quiet);
        let read = fs
            .read_batch_candidates(&src(&path), 10_000, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        // A later second, so a coarse mtime still moves.
        std::thread::sleep(Duration::from_millis(1100));
        std::fs::File::options()
            .write(true)
            .open(&path)
            .unwrap()
            .write_all(rewrite.as_bytes())
            .unwrap();
        fs.commit_progress(&read[0].progress_end).await.unwrap();
        for _ in 0..3 {
            pass_after(&mut fs, &path, quiet).await;
        }
        assert!(
            std::fs::read_to_string(&path).ok().as_deref() == Some(rewrite.as_str()),
            "rewritten between the read and the commit, and deleted with the rewrite unread"
        );
        assert!(
            notice(
                &fs,
                &format!(
                    "not deleting {path}: its 12000 bytes are not the ones that were archived"
                )
            ),
            "{:?}",
            fs.notices
        );
    }

    /// A configured path that is a symbolic link. A rename moves the link,
    /// not its target: the delete removed the link and left the target - and
    /// the cursor with it - so a writer still writing to the target through
    /// another name was never read again. Refused, and said.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_symlinked_path_is_never_deleted() {
        let dir = tempfile::tempdir().unwrap();
        let target = dir.path().join("real.log");
        let path = dir.path().join("app.log").to_string_lossy().into_owned();
        std::fs::write(&target, "one\ntwo\n").unwrap();
        std::os::unix::fs::symlink(&target, &path).unwrap();
        let mut fs = committed(&path, Duration::ZERO).await;
        pass_after(&mut fs, &path, Duration::ZERO).await;
        assert!(
            std::fs::symlink_metadata(&path).is_ok_and(|md| md.file_type().is_symlink()),
            "the link was removed"
        );
        assert_eq!(std::fs::read_to_string(&target).unwrap(), "one\ntwo\n");
        assert!(
            notice(
                &fs,
                &format!("not deleting {path}: the path is a symbolic link")
            ),
            "{:?}",
            fs.notices
        );
    }

    /// The move aside fails for a reason that will not pass by itself:
    /// EXDEV here (the aside name forced onto another filesystem, as a
    /// bind-mounted single file gives). Kept, said with the errno and what
    /// to fix, and tried again after the quiet period - not every pass.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn a_move_aside_that_fails_with_exdev_keeps_the_file_and_says_why() {
        use std::os::unix::fs::MetadataExt;
        let dir = tempfile::tempdir().unwrap();
        let shm = Path::new("/dev/shm");
        let same_fs = std::fs::metadata(shm)
            .map(|md| md.dev() == std::fs::metadata(dir.path()).unwrap().dev())
            .unwrap_or(true);
        if same_fs {
            eprintln!("skipped: no second filesystem at /dev/shm to make a rename cross");
            return;
        }
        let other = tempfile::tempdir_in(shm).unwrap();
        let path = dir.path().join("app.log").to_string_lossy().into_owned();
        std::fs::write(&path, "one\ntwo\n").unwrap();
        let mut fs = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, true)
            .with_delete_quiet_period(Duration::from_millis(50));
        fs.first_aside = Some(other.path().join("aside"));
        let read = fs
            .read_batch_candidates(&src(&path), 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        fs.commit_progress(&read[0].progress_end).await.unwrap();
        pass_after(&mut fs, &path, Duration::from_millis(50)).await;
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "one\ntwo\n");
        assert!(!other.path().join("aside").exists());
        assert!(
            fs.cursors[&path].delete_candidate().is_some(),
            "kept to be tried again once the cause is fixed"
        );
        assert!(
            notice(
                &fs,
                &format!("not deleting {path}: the rename aside failed (EXDEV")
            ),
            "{:?}",
            fs.notices
        );
    }

    /// The move aside fails because the directory is not writable (EACCES).
    /// Same outcome as EXDEV. Root ignores directory permissions, so this
    /// runs only as another user (CI's runner is one).
    #[cfg(unix)]
    #[tokio::test]
    async fn a_move_aside_in_a_read_only_directory_keeps_the_file_and_says_why() {
        use std::os::unix::fs::{MetadataExt, PermissionsExt};
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("app.log").to_string_lossy().into_owned();
        std::fs::write(&path, "one\ntwo\n").unwrap();
        // A file this process creates is owned by its effective user.
        if std::fs::metadata(&path).unwrap().uid() == 0 {
            eprintln!("skipped: root ignores directory permissions");
            return;
        }
        let mut fs = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, true)
            .with_delete_quiet_period(Duration::ZERO);
        let read = fs
            .read_batch_candidates(&src(&path), 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o555)).unwrap();
        fs.commit_progress(&read[0].progress_end).await.unwrap();
        std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o755)).unwrap();
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "one\ntwo\n");
        assert!(
            notice(
                &fs,
                &format!("not deleting {path}: the rename aside failed (EACCES")
            ),
            "{:?}",
            fs.notices
        );
    }

    /// A crash between the move aside and the unlink leaves the file under
    /// its hidden name, and an opener that waited on the lease may have
    /// written to it. Discovery finds it and archives it as a source of its
    /// own, then deletes it once archived. The seam panics where a crash
    /// would stop the delete.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_file_left_by_a_crash_between_the_move_aside_and_the_unlink_is_archived() {
        let dir = tempfile::tempdir().unwrap();
        let pattern = dir.path().join("*.log").to_string_lossy().into_owned();
        let path = dir.path().join("app.log").to_string_lossy().into_owned();
        std::fs::write(&path, "one\ntwo\n").unwrap();
        let mut fs = FileSource::new(vec![pattern.clone()], TelemetryFormat::Raw, true)
            .with_delete_quiet_period(Duration::ZERO);
        let crashed = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let once = crashed.clone();
        fs.before_unlink = Some(std::sync::Arc::new(move |_| {
            if !once.swap(true, std::sync::atomic::Ordering::SeqCst) {
                panic!("the engine stops here");
            }
        }));
        let read = fs
            .read_batch_candidates(&src(&path), 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        fs.commit_progress(&read[0].progress_end).await.unwrap();
        assert!(crashed.load(std::sync::atomic::Ordering::SeqCst));
        assert!(!Path::new(&path).exists());
        // What an opener that waited on the lease writes once the crash has
        // released it.
        let hidden = std::fs::read_dir(dir.path())
            .unwrap()
            .map(|e| e.unwrap().path())
            .find(|p| p.to_string_lossy().contains(".vtop-delete."))
            .expect("the crash left the file under its hidden name");
        std::fs::OpenOptions::new()
            .append(true)
            .open(&hidden)
            .unwrap()
            .write_all(b"late\n")
            .unwrap();

        // After the restart: a fresh adapter on the same patterns. The
        // descriptors of the one before went with its process.
        drop(fs);
        let mut fs = FileSource::new(vec![pattern], TelemetryFormat::Raw, true)
            .with_delete_quiet_period(Duration::ZERO);
        let found = fs.discover_sources().await.unwrap();
        let leftover = found
            .iter()
            .find(|s| s.source_name.contains(".vtop-delete."))
            .unwrap_or_else(|| {
                panic!("the file left under the hidden name is not a source: {found:?}")
            })
            .source_name
            .clone();
        let reads = fs
            .read_batch_candidates(&src(&leftover), 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        assert_eq!(
            lines(&reads),
            ["one", "two", "late"],
            "the late write is archived"
        );
        fs.commit_progress(&reads[0].progress_end).await.unwrap();
        assert!(
            !Path::new(&leftover).exists(),
            "and then deleted like any other file"
        );
    }

    /// Clock skew. The quiet period is timed on the engine's monotonic clock,
    /// so a file whose mtime is far in the future or the past - a writer, an
    /// extraction or a network filesystem with another clock - waits exactly
    /// the quiet period. The mtime is only compared, and setting it back
    /// after the commit (a writer's clock stepping back) is a change: kept.
    #[cfg(unix)]
    #[tokio::test]
    async fn the_quiet_period_ignores_the_files_clock_and_a_stepped_back_mtime_keeps_it() {
        let dir = tempfile::tempdir().unwrap();
        let quiet = Duration::from_millis(50);
        let day = Duration::from_secs(86_400);
        for (name, mtime) in [
            ("future.log", SystemTime::now() + day * 365),
            ("past.log", SystemTime::UNIX_EPOCH + day),
        ] {
            let path = dir.path().join(name).to_string_lossy().into_owned();
            std::fs::write(&path, "one\ntwo\n").unwrap();
            std::fs::File::options()
                .write(true)
                .open(&path)
                .unwrap()
                .set_modified(mtime)
                .unwrap();
            let mut fs = committed(&path, quiet).await;
            assert!(
                Path::new(&path).exists(),
                "{name}: deleted before the quiet period"
            );
            pass_after(&mut fs, &path, quiet).await;
            assert!(
                !Path::new(&path).exists(),
                "{name}: not deleted after the quiet period"
            );
        }
        let path = dir
            .path()
            .join("stepped.log")
            .to_string_lossy()
            .into_owned();
        std::fs::write(&path, "one\ntwo\n").unwrap();
        let mut fs = committed(&path, quiet).await;
        std::fs::File::options()
            .write(true)
            .open(&path)
            .unwrap()
            .set_modified(SystemTime::now() - day)
            .unwrap();
        pass_after(&mut fs, &path, quiet).await;
        assert!(Path::new(&path).exists());
        assert!(
            notice(&fs, &format!("not deleting {path}: its 8 bytes look archived, but its mtime or ctime changed")),
            "{:?}",
            fs.notices
        );
    }

    /// S3 (#619): the race #689's grace was measured against, kept as a
    /// test. Writers open the path, append one line and close it, in a
    /// tight loop, while the engine reads, commits and deletes with no
    /// quiet period. Every line written must be archived, or still be on
    /// disk (at the path, or under a delete's hidden name that a put-back
    /// left). An open that stalls in the kernel past the 50 ms grace is the
    /// one way to lose a line, and the engine then counts
    /// `opened_at_unlink`; the summary line reports that count.
    ///
    /// Not a pull request gate: it runs for `VTOP_DELETE_STRESS_SECS`
    /// (default 20) seconds, and a lease behaves by filesystem. The nightly
    /// `.github/workflows/extended-tests.yml` runs it once each on tmpfs,
    /// ext4 and overlay, in a directory on that filesystem given by
    /// `TMPDIR`. By hand:
    ///
    /// `TMPDIR=<dir> cargo test -p vtop-adapters --lib --locked --
    /// --ignored delete_race_stress --nocapture`
    #[cfg(target_os = "linux")]
    #[tokio::test]
    #[ignore = "stress test: run nightly by extended-tests.yml on tmpfs, ext4 and overlay"]
    async fn delete_race_stress() {
        use std::collections::HashSet;
        use std::sync::atomic::{AtomicBool, Ordering};
        use std::sync::Arc;
        const WRITERS: usize = 4;
        let secs: u64 = std::env::var("VTOP_DELETE_STRESS_SECS")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(20);
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("app.log").to_string_lossy().into_owned();
        let stop = Arc::new(AtomicBool::new(false));
        let writers: Vec<_> = (0..WRITERS)
            .map(|w| {
                let (stop, path) = (stop.clone(), path.clone());
                std::thread::spawn(move || {
                    let mut written = Vec::new();
                    let mut i = 0u64;
                    while !stop.load(Ordering::Relaxed) {
                        let line = format!("w{w}-{i}");
                        let mut f = std::fs::OpenOptions::new()
                            .create(true)
                            .append(true)
                            .open(&path)
                            .unwrap();
                        f.write_all(format!("{line}\n").as_bytes()).unwrap();
                        drop(f);
                        written.push(line);
                        i += 1;
                        std::thread::sleep(Duration::from_millis(2));
                    }
                    written
                })
            })
            .collect();
        let mut fs = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, true)
            .with_delete_quiet_period(Duration::ZERO);
        let (opened_before, deleted_before) = (decisions("opened_at_unlink"), decisions("deleted"));
        let mut archived: HashSet<String> = HashSet::new();
        let deadline = std::time::Instant::now() + Duration::from_secs(secs);
        let mut idle = 0;
        loop {
            let draining = std::time::Instant::now() >= deadline;
            if draining && !stop.swap(true, Ordering::Relaxed) {
                idle = 0;
            }
            let reads = fs
                .read_batch_candidates(&src(&path), 10_000, 1 << 20, Duration::ZERO)
                .await
                .unwrap_or_default();
            let mut any = false;
            for read in &reads {
                for record in &read.records {
                    any = true;
                    archived.insert(String::from_utf8_lossy(record).into_owned());
                }
                fs.commit_progress(&read.progress_end).await.unwrap();
            }
            if draining {
                idle = if any { 0 } else { idle + 1 };
                if idle >= 3 {
                    break;
                }
            }
        }
        let written: Vec<String> = writers
            .into_iter()
            .flat_map(|w| w.join().unwrap())
            .collect();
        let mut on_disk: HashSet<String> = HashSet::new();
        for entry in std::fs::read_dir(dir.path()).unwrap() {
            let content = std::fs::read_to_string(entry.unwrap().path()).unwrap_or_default();
            on_disk.extend(content.lines().map(str::to_owned));
        }
        let lost: Vec<&String> = written
            .iter()
            .filter(|l| !archived.contains(*l) && !on_disk.contains(*l))
            .collect();
        let opened = decisions("opened_at_unlink") - opened_before;
        eprintln!(
            "delete_race_stress: {} lines by {WRITERS} writers in {secs} s on {}; {} archived, \
             {} kept on disk unarchived, {} deletes, opened_at_unlink {opened}, lost {}",
            written.len(),
            dir.path().display(),
            written.iter().filter(|l| archived.contains(*l)).count(),
            written
                .iter()
                .filter(|l| !archived.contains(*l) && on_disk.contains(*l))
                .count(),
            decisions("deleted") - deleted_before,
            lost.len()
        );
        assert!(
            lost.is_empty(),
            "{} of {} lines were neither archived nor left on disk (opened_at_unlink counted \
             {opened} times); the first: {:?}",
            lost.len(),
            written.len(),
            &lost[..lost.len().min(5)]
        );
    }

    // ---- #619, v0.10.0: hard links -----------------------------------------

    /// `a.log` and its hard link `b.log`, both holding "one\ntwo\n".
    #[cfg(unix)]
    fn hard_linked(dir: &Path) -> (String, String) {
        let a = dir.join("a.log").to_string_lossy().into_owned();
        let b = dir.join("b.log").to_string_lossy().into_owned();
        std::fs::write(&a, "one\ntwo\n").unwrap();
        std::fs::hard_link(&a, &b).unwrap();
        (a, b)
    }

    /// A source that deletes, with the opt-in off Linux, where it is the
    /// only way a delete happens: these tests are about links, not leases.
    #[cfg(unix)]
    fn deleting(paths: &[&str], quiet: Duration) -> FileSource {
        FileSource::new(
            paths.iter().map(|p| p.to_string()).collect(),
            TelemetryFormat::Raw,
            true,
        )
        .with_delete_quiet_period(quiet)
        .with_delete_without_open_check(!cfg!(target_os = "linux"))
    }

    /// H1 (#619): two names of one file, both sources (#378), both covered
    /// by a commit before either is deleted. Deleting the first changes the
    /// file's link count, and its ctime with it, so the second is kept - its
    /// own copy is archived, so nothing is lost. The message used to list
    /// four possible causes ("a touch, a chmod, a rewrite ... or another
    /// name of the same file being deleted"); the link count says which.
    #[cfg(unix)]
    #[tokio::test]
    async fn deleting_one_name_keeps_the_other_and_says_why() {
        let dir = tempfile::tempdir().unwrap();
        let (a, b) = hard_linked(dir.path());
        let quiet = Duration::from_millis(50);
        let mut fs = deleting(&[&a, &b], quiet);
        for p in [&a, &b] {
            let read = fs
                .read_batch_candidates(&src(p), 100, 1 << 20, Duration::ZERO)
                .await
                .unwrap();
            fs.commit_progress(&read[0].progress_end).await.unwrap();
        }
        let links_before = decisions("links_changed");
        pass_after(&mut fs, &a, quiet).await;
        assert!(
            !Path::new(&a).exists(),
            "the first name was not deleted: {:?}",
            fs.notices
        );
        pass_after(&mut fs, &b, Duration::ZERO).await;
        assert_eq!(
            std::fs::read_to_string(&b).ok().as_deref(),
            Some("one\ntwo\n"),
            "the second name was deleted on a candidate recorded before the first's delete"
        );
        assert!(
            notice(
                &fs,
                &format!(
                    "not deleting {b}: its link count changed since it was archived (from 2 to \
                     1)"
                )
            ) && notice(&fs, "remove this name by hand"),
            "kept without saying it was the link count: {:?}",
            fs.notices
        );
        assert!(
            decisions("links_changed") > links_before,
            "the keep was not counted as links_changed"
        );
    }

    /// H2 (#619): a hard link made after the commit that covered the file.
    /// The file is unchanged, but it now has another name, which the
    /// engine did not archive under; kept, and said.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_hard_link_made_after_the_commit_keeps_the_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("app.log").to_string_lossy().into_owned();
        std::fs::write(&path, "one\ntwo\n").unwrap();
        let quiet = Duration::from_millis(50);
        let mut fs = deleting(&[&path], quiet);
        let read = fs
            .read_batch_candidates(&src(&path), 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        fs.commit_progress(&read[0].progress_end).await.unwrap();
        std::fs::hard_link(&path, dir.path().join("copy")).unwrap();
        let links_before = decisions("links_changed");
        pass_after(&mut fs, &path, quiet).await;
        assert_eq!(
            std::fs::read_to_string(&path).ok().as_deref(),
            Some("one\ntwo\n"),
            "deleted although a hard link was made after the commit"
        );
        assert!(
            notice(
                &fs,
                &format!(
                    "not deleting {path}: its link count changed since it was archived (from 1 \
                     to 2)"
                )
            ),
            "kept without saying it was the link count: {:?}",
            fs.notices
        );
        assert!(decisions("links_changed") > links_before);
    }

    /// Review of #753: the engine's own path. Both names are read and
    /// committed in one pass, so both deletes fall due in one later pass and
    /// run side by side (`read_all_batch_candidates`). Each holds the file
    /// open while it checks it, and moves its ctime when it renames it
    /// aside and back, so either can keep the other: as `open`, as
    /// `metadata_changed`, or - when one finishes first - as
    /// `links_changed`. Deletes are not serialised per inode, by decision.
    /// What must hold whatever the interleaving: nothing is lost, at least
    /// one name keeps the file, and every name kept says the other name may
    /// be why.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn hard_links_due_in_the_same_pass_lose_nothing_and_say_why() {
        let dir = tempfile::tempdir().unwrap();
        let (a, b) = hard_linked(dir.path());
        let quiet = Duration::from_millis(50);
        let mut fs = deleting(&[&a, &b], quiet);
        let sources = [src(&a), src(&b)];
        let pass = fs
            .read_all_batch_candidates(&sources, 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        for outcome in &pass.outcomes {
            for read in outcome.result.as_ref().unwrap() {
                fs.commit_progress(&read.progress_end).await.unwrap();
            }
        }
        std::thread::sleep(quiet * 2);
        fs.read_all_batch_candidates(&sources, 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        let left: Vec<&String> = [&a, &b]
            .into_iter()
            .filter(|p| Path::new(p).exists())
            .collect();
        assert!(!left.is_empty(), "both names deleted: {:?}", fs.notices);
        for p in &left {
            assert_eq!(std::fs::read_to_string(p).unwrap(), "one\ntwo\n", "{p}");
        }
        let kept: Vec<&String> = fs
            .notices
            .iter()
            .filter(|n| n.starts_with("not deleting"))
            .collect();
        assert!(!kept.is_empty(), "{:?}", fs.notices);
        for n in kept {
            assert!(
                n.contains("names (hard links)") || n.contains("link count"),
                "a name kept beside another name's delete, without saying the other name may \
                 be why: {n}"
            );
        }
    }

    /// The open from another hard link that reaches the file between the
    /// final check and the unlink of `path` (review of #753): a seam that
    /// opens `other` for appending from a thread, writes "late", and waits
    /// until the open has reached the file (/proc/locks shows the lease
    /// breaking). Returns the opener's handle slot.
    #[cfg(target_os = "linux")]
    fn open_through_at_unlink(
        fs: &mut FileSource,
        other: &str,
    ) -> std::sync::Arc<std::sync::Mutex<Option<std::thread::JoinHandle<()>>>> {
        use std::os::unix::fs::MetadataExt;
        use std::sync::{Arc, Mutex};
        let opener: Arc<Mutex<Option<std::thread::JoinHandle<()>>>> = Arc::default();
        let (seam_opener, seam_other) = (opener.clone(), other.to_owned());
        fs.before_unlink = Some(Arc::new(move |_| {
            let mut slot = seam_opener.lock().unwrap();
            if slot.is_some() {
                return;
            }
            let inode = std::fs::metadata(&seam_other).unwrap().ino();
            let (opened, has_opened) = std::sync::mpsc::channel::<()>();
            let other = seam_other.clone();
            *slot = Some(std::thread::spawn(move || {
                let mut w = std::fs::OpenOptions::new()
                    .append(true)
                    .open(&other)
                    .unwrap();
                let _ = opened.send(());
                w.write_all(b"late\n").unwrap();
            }));
            let breaking = format!(":{inode} ");
            let deadline = std::time::Instant::now() + Duration::from_secs(10);
            while std::time::Instant::now() < deadline {
                if has_opened.try_recv().is_ok() {
                    return;
                }
                let locks = std::fs::read_to_string("/proc/locks").unwrap_or_default();
                if locks
                    .lines()
                    .any(|l| l.contains("LEASE") && l.contains("BREAKING") && l.contains(&breaking))
                {
                    return;
                }
                std::thread::sleep(Duration::from_millis(2));
            }
            panic!("the open through the other name never reached the file");
        }));
        opener
    }

    /// Review of #753: an open that reaches the file between the final check
    /// and the unlink, through ANOTHER hard link that no configured pattern
    /// names. The file keeps that name, so the opener's lines are not gone -
    /// but nothing archives them either (review of #753 by Codex: the engine
    /// said they were "archived under that name; nothing to do"). The
    /// operator has to act: an error that says so.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn an_open_through_an_unread_hard_link_at_the_unlink_says_it_is_not_archived() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("app.log").to_string_lossy().into_owned();
        let other = dir.path().join("other.log").to_string_lossy().into_owned();
        std::fs::write(&path, "one\ntwo\n").unwrap();
        std::fs::hard_link(&path, &other).unwrap();
        let mut fs = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, true)
            .with_delete_quiet_period(Duration::ZERO);
        let opener = open_through_at_unlink(&mut fs, &other);
        let read = fs
            .read_batch_candidates(&src(&path), 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        fs.commit_progress(&read[0].progress_end).await.unwrap();
        opener
            .lock()
            .unwrap()
            .take()
            .expect("the seam never ran")
            .join()
            .unwrap();
        assert!(!Path::new(&path).exists());
        assert_eq!(
            std::fs::read_to_string(&other).ok().as_deref(),
            Some("one\ntwo\nlate\n")
        );
        assert!(
            notice(
                &fs,
                &format!(
                    "deleted the name {path} after a process opened the file between the final \
                     check and the unlink"
                )
            ) && notice(&fs, "none of them a source this engine reads")
                && notice(&fs, "is NOT archived")
                && !notice(&fs, "nothing to do"),
            "{:?}",
            fs.notices
        );
    }

    /// Review of #753: the same open, through a hard link this engine reads
    /// as a source of its own (#378). The opener's lines stay in the file
    /// under that name and are archived from it: nothing to do.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn an_open_through_a_hard_link_this_engine_reads_at_the_unlink_says_nothing_is_lost() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("app.log").to_string_lossy().into_owned();
        let other = dir.path().join("other.log").to_string_lossy().into_owned();
        std::fs::write(&path, "one\ntwo\n").unwrap();
        std::fs::hard_link(&path, &other).unwrap();
        let quiet = Duration::from_millis(50);
        let mut fs = FileSource::new(
            vec![path.clone(), other.clone()],
            TelemetryFormat::Raw,
            true,
        )
        .with_delete_quiet_period(quiet);
        for p in [&path, &other] {
            let read = fs
                .read_batch_candidates(&src(p), 100, 1 << 20, Duration::ZERO)
                .await
                .unwrap();
            fs.commit_progress(&read[0].progress_end).await.unwrap();
        }
        let opener = open_through_at_unlink(&mut fs, &other);
        pass_after(&mut fs, &path, quiet).await;
        opener
            .lock()
            .unwrap()
            .take()
            .expect("the seam never ran")
            .join()
            .unwrap();
        assert!(!Path::new(&path).exists());
        assert!(
            notice(
                &fs,
                &format!(
                    "deleted the name {path} after a process opened the file between the final \
                     check and the unlink"
                )
            ) && notice(
                &fs,
                &format!("the file is still named {other}, a source this engine reads")
            ) && notice(&fs, "nothing to do"),
            "{:?}",
            fs.notices
        );
        let next = fs
            .read_batch_candidates(&src(&other), 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        assert_eq!(
            next[0].records,
            vec![b"late".to_vec()],
            "archived from the other name"
        );
    }

    /// H3 (#619), the boundary: with no quiet period the first name is
    /// deleted at its commit, and a name read and committed after that sees
    /// the file as it is then - one name - so it is deleted too.
    #[cfg(unix)]
    #[tokio::test]
    async fn names_committed_after_the_others_delete_are_deleted_too() {
        let dir = tempfile::tempdir().unwrap();
        let (a, b) = hard_linked(dir.path());
        let mut fs = deleting(&[&a, &b], Duration::ZERO);
        for p in [&a, &b] {
            let read = fs
                .read_batch_candidates(&src(p), 100, 1 << 20, Duration::ZERO)
                .await
                .unwrap();
            assert_eq!(read[0].records.len(), 2, "{p}");
            fs.commit_progress(&read[0].progress_end).await.unwrap();
            assert!(
                !Path::new(p).exists(),
                "{p} was not deleted: {:?}",
                fs.notices
            );
        }
        assert!(
            !fs.notices.iter().any(|n| n.contains("link count")),
            "{:?}",
            fs.notices
        );
    }

    /// `delete_after_commit` beside #647's re-read of a rotated file, when
    /// the rotated name is a source too. While a failed range of `app.log`
    /// is being re-read through a descriptor on `app.log.1`, that file -
    /// fully archived under its own name - is kept: the engine's own
    /// descriptor holds it, and the lease says so. Once the re-read is done
    /// and the descriptor let go, it is deleted.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn a_rotated_file_being_re_read_is_not_deleted_under_its_own_name_until_done() {
        for has_all in [true, false] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("app.log").to_string_lossy().into_owned();
            let rotated = format!("{path}.1");
            std::fs::write(&path, "old 1\nold 2\n").unwrap();
            let mut fs = FileSource::new(
                vec![path.clone(), rotated.clone()],
                TelemetryFormat::Raw,
                true,
            )
            .with_delete_quiet_period(Duration::ZERO);
            let first = read_all_one(&mut fs, &path).await;
            std::fs::rename(&path, &rotated).unwrap();
            std::fs::write(&path, "new 1\n").unwrap();
            fs.replay_from_marker(&first[0].progress_start)
                .await
                .expect("re-read through the held descriptor");

            // app.log.1 as a source of its own: read, committed, due at once.
            let own = read_all_one(&mut fs, &rotated).await;
            assert_eq!(lines(&own), ["old 1", "old 2"]);
            fs.commit_progress(&own[0].progress_end).await.unwrap();
            // A range of it is read apart, so the archive is asked for first.
            assert_eq!(fs.archives_to_ask(9).len(), 1);
            if has_all {
                the_store_has_all(&mut fs);
            } else {
                for asked in fs.archives_to_ask(9) {
                    let answer = ArchiveAnswer::Missing("s3://b/x does not exist".into());
                    fs.archive_answered(&asked, answer, Instant::now());
                }
            }
            fs.read_batch_candidates(&src(&rotated), 100, 1 << 20, Duration::ZERO)
                .await
                .unwrap();
            assert!(
                Path::new(&rotated).exists(),
                "deleted while a re-read of app.log's range still needed it"
            );
            let kept_for = if has_all {
                "it is open elsewhere"
            } else {
                "the ledger has all its 12 bytes as archived, but s3://b/x does not exist"
            };
            let kept_for = format!("not deleting {rotated}: {kept_for}");
            assert!(notice(&fs, &kept_for), "{:?}", fs.notices);

            let again = read_all_one(&mut fs, &path).await;
            assert_eq!(lines(&again), ["old 1", "old 2"], "the re-read is whole");
            fs.commit_progress(&again[0].progress_end).await.unwrap();
            let next = read_all_one(&mut fs, &path).await;
            assert_eq!(lines(&next), ["new 1"]);
            fs.commit_progress(&next[0].progress_end).await.unwrap();
            assert!(fs.rotated.is_empty(), "the re-read's descriptor is let go");
            fs.read_batch_candidates(&src(&rotated), 100, 1 << 20, Duration::ZERO)
                .await
                .unwrap();
            // With all of it in the store the rotated file goes. If not, it can be the only
            // copy.
            assert_eq!(Path::new(&rotated).exists(), !has_all);
        }
    }

    /// #620: a fixed header longer than one page. Every file that starts with
    /// it has the same first-page fingerprint, so the head alone cannot tell
    /// one such file from another: 70 lines of 64 bytes, 4480 bytes.
    fn header() -> String {
        (0..70)
            .map(|i| format!("# header {i:03} {}\n", "-".repeat(50)))
            .collect()
    }

    /// Body lines `tag-NNNN`, 9 bytes each.
    fn body(tag: &str, lines: std::ops::Range<usize>) -> String {
        lines.map(|i| format!("{tag}-{i:04}\n")).collect()
    }

    fn all_lines(content: &str) -> Vec<String> {
        content.lines().map(str::to_owned).collect()
    }

    /// Seed a cursor from a committed marker, as startup does from the
    /// ledger's newest committed row for the path (`seed_committed_offsets`).
    fn seed_from(fs: &mut FileSource, marker: &ProgressMarker) {
        let ProgressMarker::File {
            path,
            inode,
            end_byte,
            file_size,
            content_fingerprint,
            ..
        } = marker
        else {
            panic!("not a file marker: {marker:?}");
        };
        fs.seed_committed_from(
            path,
            *end_byte,
            *inode,
            Some(*file_size),
            content_fingerprint.clone(),
            marker.tail_fingerprint().cloned(),
        );
    }

    /// The marker as a row written before #620 carries it.
    fn legacy(marker: &ProgressMarker) -> ProgressMarker {
        let mut marker = marker.clone();
        if let ProgressMarker::File {
            tail_fingerprint, ..
        } = &mut marker
        {
            *tail_fingerprint = None;
        }
        marker
    }

    async fn read_all(fs: &mut FileSource, path: &str) -> Vec<String> {
        lines(
            &fs.read_batch_candidates(&src(path), 100_000, 1 << 20, Duration::ZERO)
                .await
                .unwrap(),
        )
    }

    /// #620, case 1 (while running): the file is truncated in place and
    /// rewritten with the same first page, and has grown past the old read
    /// position by the next read. Inode, length and first page all agree
    /// with the old file; resuming at the old offset skipped every new byte
    /// below it. The bytes just below the read position are what differ.
    #[cfg(unix)]
    #[tokio::test]
    async fn an_in_place_rewrite_that_keeps_the_first_page_is_read_from_byte_zero() {
        use std::os::unix::fs::MetadataExt;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("app.log").to_string_lossy().into_owned();
        let old = header() + &body("old", 0..50);
        std::fs::write(&path, &old).unwrap();
        let inode = std::fs::metadata(&path).unwrap().ino();
        let mut fs = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, false);
        assert_eq!(read_all(&mut fs, &path).await, all_lines(&old));

        let new = header() + &body("NEW", 0..80);
        std::fs::write(&path, &new).unwrap();
        assert_eq!(std::fs::metadata(&path).unwrap().ino(), inode);
        assert!(
            new.len() > old.len(),
            "the case under test regrew past the cursor"
        );
        let got = read_all(&mut fs, &path).await;
        assert_eq!(
            got.len(),
            all_lines(&new).len(),
            "the rewrite must be read from byte 0; resumed at the old offset {} it hands \
             out only from {:?}",
            old.len(),
            got.first()
        );
        assert_eq!(got, all_lines(&new));

        // And from there it is one file again: an append is a continuation.
        std::fs::OpenOptions::new()
            .append(true)
            .open(&path)
            .unwrap()
            .write_all(b"NEW-0080\n")
            .unwrap();
        assert_eq!(read_all(&mut fs, &path).await, ["NEW-0080"]);
    }

    /// #620, case 2 (across a restart), which is also what a reused inode
    /// looks like to the adapter: at startup the file at the path has the
    /// committed row's inode and first page and is longer than it was, but
    /// it is other content. The seed carries the fingerprint of the bytes
    /// below the committed offset, and the first read checks it.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_seed_restarts_a_file_at_the_same_inode_whose_first_page_is_unchanged() {
        use std::os::unix::fs::MetadataExt;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("app.log").to_string_lossy().into_owned();
        let old = header() + &body("old", 0..50);
        std::fs::write(&path, &old).unwrap();
        let inode = std::fs::metadata(&path).unwrap().ino();
        let mut before = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, false);
        let committed = before
            .read_batch_candidates(&src(&path), 100_000, 1 << 20, Duration::ZERO)
            .await
            .unwrap()[0]
            .progress_end
            .clone();

        // While the engine is down the file is replaced at the same inode by
        // content with the same first page, longer than the committed offset.
        let new = header() + &body("NEW", 0..80);
        std::fs::write(&path, &new).unwrap();
        assert_eq!(std::fs::metadata(&path).unwrap().ino(), inode);

        let mut after = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, false);
        seed_from(&mut after, &committed);
        let got = read_all(&mut after, &path).await;
        assert_eq!(
            got.first().map(String::as_str),
            Some(all_lines(&new)[0].as_str()),
            "the replacement must be read from byte 0, not resumed at the committed \
             offset {} of the file it replaced",
            old.len()
        );
        assert_eq!(got, all_lines(&new));
    }

    /// Reads the old file, then more than `MAX_ISSUED` one-line reads, so the
    /// first read's generation record is evicted; returns the first read's
    /// end marker (the stale commit), the newest read's end marker (the
    /// newest committed row a restart seeds from), and the cursor.
    async fn a_stale_range_and_its_evicted_record(
        path: &str,
    ) -> (ProgressMarker, ProgressMarker, FileSource) {
        let old = header() + &body("old", 0..50);
        std::fs::write(path, &old).unwrap();
        let mut fs = FileSource::new(vec![path.to_owned()], TelemetryFormat::Raw, false);
        let stale = fs
            .read_batch_candidates(&src(path), 100_000, 1 << 20, Duration::ZERO)
            .await
            .unwrap()[0]
            .progress_end
            .clone();
        let mut newest = stale.clone();
        for i in 50..350 {
            std::fs::OpenOptions::new()
                .append(true)
                .open(path)
                .unwrap()
                .write_all(format!("old-{i:04}\n").as_bytes())
                .unwrap();
            let read = fs
                .read_batch_candidates(&src(path), 1, 1 << 20, Duration::ZERO)
                .await
                .unwrap();
            assert_eq!(lines(&read), [format!("old-{i:04}")]);
            newest = read[0].progress_end.clone();
        }
        (stale, newest, fs)
    }

    /// #620, case 3: a batch read before the rewrite commits after it, and
    /// its generation record was evicted (more than `MAX_ISSUED` ranges were
    /// issued since), so it settles as unknown and is judged by the file as
    /// it is now: same inode, same first page, longer than its end. Judged
    /// current, the recovered branch put the cursor at its end and adopted
    /// its identity, and the next read resumed in the middle of the new
    /// content. The bytes below its end are not the ones it read.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_late_commit_whose_record_was_evicted_cannot_resume_a_rewrite() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("app.log").to_string_lossy().into_owned();
        let (stale, _, mut fs) = a_stale_range_and_its_evicted_record(&path).await;

        let new = header() + &body("NEW", 0..1000);
        std::fs::write(&path, &new).unwrap();
        fs.commit_progress(&stale).await.unwrap();
        let got = read_all(&mut fs, &path).await;
        assert_eq!(
            got.first().map(String::as_str),
            Some(all_lines(&new)[0].as_str()),
            "the rewrite must be read from byte 0; the stale commit {} moved the cursor",
            stale.range_token()
        );
        assert_eq!(got.len(), all_lines(&new).len());
    }

    /// #620, case 3 after a restart: the cursor is seeded from the newest
    /// committed row, then recovery commits an older VERIFIED batch read
    /// before the rewrite. No generation record exists after a restart.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_recovered_commit_from_before_a_rewrite_cannot_resume_it() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("app.log").to_string_lossy().into_owned();
        let (stale, newest, _) = a_stale_range_and_its_evicted_record(&path).await;

        let new = header() + &body("NEW", 0..1000);
        std::fs::write(&path, &new).unwrap();
        let mut fs = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, false);
        seed_from(&mut fs, &newest);
        fs.commit_progress(&stale).await.unwrap();
        let got = read_all(&mut fs, &path).await;
        assert_eq!(
            got.first().map(String::as_str),
            Some(all_lines(&new)[0].as_str()),
            "the rewrite must be read from byte 0; the recovered commit {} resumed it",
            stale.range_token()
        );
        assert_eq!(got.len(), all_lines(&new).len());
    }

    /// #620 compatibility: a row written before the field carries no
    /// fingerprint of the bytes below its end. A cursor seeded from one, or
    /// a commit recovered from one, behaves exactly as before: an appended
    /// file resumes at the offset, and (the stated limit for such rows) a
    /// rewrite that keeps the first page is still taken for a continuation.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_marker_from_before_the_tail_fingerprint_still_resumes() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("app.log").to_string_lossy().into_owned();
        let old = header() + &body("old", 0..50);
        std::fs::write(&path, &old).unwrap();
        let mut before = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, false);
        let committed = legacy(
            &before
                .read_batch_candidates(&src(&path), 100_000, 1 << 20, Duration::ZERO)
                .await
                .unwrap()[0]
                .progress_end,
        );
        std::fs::OpenOptions::new()
            .append(true)
            .open(&path)
            .unwrap()
            .write_all(body("old", 50..53).as_bytes())
            .unwrap();

        let mut seeded = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, false);
        seed_from(&mut seeded, &committed);
        assert_eq!(
            read_all(&mut seeded, &path).await,
            ["old-0050", "old-0051", "old-0052"],
            "a legacy seed resumes at its offset"
        );

        let mut recovered = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, false);
        recovered.commit_progress(&committed).await.unwrap();
        assert_eq!(
            read_all(&mut recovered, &path).await,
            ["old-0050", "old-0051", "old-0052"],
            "a legacy recovered commit moves the cursor to its end"
        );

        // Unchanged for such a row: a rewrite that keeps the first page.
        let new = header() + &body("NEW", 0..80);
        std::fs::write(&path, &new).unwrap();
        let mut seeded = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, false);
        seed_from(&mut seeded, &committed);
        assert_eq!(
            read_all(&mut seeded, &path)
                .await
                .first()
                .map(String::as_str),
            Some("NEW-0050"),
            "a legacy seed is judged by inode, length and first page, as before"
        );
    }

    /// #620: the tail a marker carries is rebuilt from the bytes the read
    /// consumed (the page below its start, then its records), not read back
    /// from the file afterwards. It must still be exactly the page of the
    /// file that ends at the marker's end - or every append would look like
    /// a rewrite. Checked against the file itself over reads that start
    /// below, across and above one page, end before a partial line, and in
    /// whole-file mode.
    #[tokio::test]
    async fn a_markers_tail_is_the_page_of_the_file_that_ends_at_its_end() {
        for whole_file in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("app.log").to_string_lossy().into_owned();
            std::fs::write(&path, "").unwrap();
            let mut fs =
                FileSource::with_mode(vec![path.clone()], TelemetryFormat::Raw, false, whole_file);
            let mut reads = 0;
            for round in 0..8usize {
                // Completes the previous round's partial line, adds lines of
                // uneven length, and leaves a new partial line.
                let mut chunk = String::from("\n");
                for i in 0..round * 23 + 1 {
                    chunk.push_str(&format!("r{round} line {i} {}\n", "x".repeat(i % 61)));
                }
                chunk.push_str(&format!("partial {round}"));
                std::fs::OpenOptions::new()
                    .append(true)
                    .open(&path)
                    .unwrap()
                    .write_all(chunk.as_bytes())
                    .unwrap();
                let file = std::fs::read(&path).unwrap();
                // At 17 records a read, a round is over in a dozen reads: a
                // file that keeps being read from byte 0 never runs dry, and
                // must fail here instead of hanging the run.
                for pass in 0.. {
                    assert!(
                        pass < 100,
                        "whole_file={whole_file} round {round}: still reading after {pass} reads"
                    );
                    let read = fs
                        .read_batch_candidates(&src(&path), 17, 1 << 20, Duration::ZERO)
                        .await
                        .unwrap();
                    for marker in [&read[0].progress_start, &read[0].progress_end] {
                        let ProgressMarker::File { end_byte, .. } = marker else {
                            unreachable!()
                        };
                        let expected = ContentFingerprint::of_tail(&file[..*end_byte as usize]);
                        // A file the stat proved unchanged is not opened
                        // (#100): its empty read's markers know no content,
                        // which is "unknown", never a wrong answer.
                        let skipped =
                            read[0].records.is_empty() && marker.tail_fingerprint().is_none();
                        assert!(
                            skipped || marker.tail_fingerprint() == expected.as_ref(),
                            "whole_file={whole_file} round {round}: the tail of {} is not the \
                             file's page below byte {end_byte}: {:?} != {expected:?}",
                            marker.range_token(),
                            marker.tail_fingerprint()
                        );
                    }
                    reads += 1;
                    if read[0].records.is_empty() {
                        break;
                    }
                }
            }
            // At least one read with records and one without per round.
            assert!(reads >= 16, "whole_file={whole_file}: only {reads} reads");
        }
    }

    /// #620: a range read before a rewrite that kept the first page is never
    /// replayed into the new content: its first page and length agree, the
    /// bytes below its end do not.
    #[cfg(unix)]
    #[tokio::test]
    async fn replay_refuses_a_range_from_before_a_rewrite_that_kept_the_first_page() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("app.log").to_string_lossy().into_owned();
        std::fs::write(&path, header() + &body("old", 0..50)).unwrap();
        let mut fs = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, false);
        let read = fs
            .read_batch_candidates(&src(&path), 100_000, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        std::fs::write(&path, header() + &body("NEW", 0..80)).unwrap();
        let err = fs
            .replay_from_marker(&read[0].progress_end)
            .await
            .unwrap_err()
            .to_string();
        assert!(err.contains("rewritten at the same inode"), "{err}");
        // A legacy marker cannot tell, and is replayed as before.
        fs.replay_from_marker(&legacy(&read[0].progress_end))
            .await
            .unwrap();
    }

    /// Review of #632: the last identity test before `delete_after_commit`
    /// unlinks the file is a probe of its own, after `still_current`. It
    /// judged the inode and the first page only, so a rewrite that kept the
    /// first page between the two probes passed it and was deleted unread.
    /// Since #619 that test is `continuity::proves`, through
    /// `DeleteCandidate::proves`, which also refuses a candidate that names
    /// no first page.
    #[cfg(unix)]
    #[test]
    fn the_final_delete_check_refuses_a_rewrite_that_kept_the_first_page() {
        use std::os::unix::fs::MetadataExt;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("app.log");
        let old = header() + &body("old", 0..50);
        let new = header() + &body("NEW", 0..80);
        let end = old.len() as u64;
        std::fs::write(&path, &old).unwrap();
        let inode = std::fs::metadata(&path).unwrap().ino();
        let candidate = |content: Option<ContentFingerprint>, tail: Option<ContentFingerprint>| {
            DeleteCandidate {
                inode: Some(inode),
                pages: continuity::Pages::new(
                    content.as_ref(),
                    continuity::Tail::at(end, tail).as_ref(),
                ),
                end_byte: end,
                mtime: None,
                ctime: None,
                nlink: None,
                bytes: before_delete::Bytes::new(None),
                since: Instant::now(),
                told: Vec::new(),
                touched: None,
            }
        };
        let content = ContentFingerprint::of(old.as_bytes());
        let tail = ContentFingerprint::of_tail(old.as_bytes());
        let judge = |c: &DeleteCandidate| c.proves(&std::fs::File::open(&path).unwrap());
        assert!(
            judge(&candidate(content.clone(), tail.clone())),
            "the batch's own file"
        );
        // Rewritten in place, the first page kept.
        std::fs::File::options()
            .write(true)
            .open(&path)
            .unwrap()
            .write_all(new.as_bytes())
            .unwrap();
        assert_eq!(std::fs::metadata(&path).unwrap().ino(), inode);
        assert!(
            !judge(&candidate(content.clone(), tail)),
            "rewritten below the batch's end, same first page: must not be deleted"
        );
        assert!(
            judge(&candidate(content, None)),
            "a legacy marker is judged by inode and first page, as before"
        );
        assert!(
            !judge(&candidate(None, None)),
            "a marker that names no first page proves nothing"
        );
    }

    /// Review of #632: a replay refused because the bytes below the range's
    /// end changed must not report where the rewind "landed" for that range:
    /// recovery would take the range as handled at the cursor's position in
    /// content it was never read from.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_range_whose_tail_is_gone_has_no_read_position() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("app.log").to_string_lossy().into_owned();
        std::fs::write(&path, header() + &body("old", 0..50)).unwrap();
        let mut fs = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, false);
        let old = fs
            .read_batch_candidates(&src(&path), 100_000, 1 << 20, Duration::ZERO)
            .await
            .unwrap()[0]
            .progress_end
            .clone();
        assert!(fs.read_position(&old).is_some(), "the cursor's own file");

        std::fs::write(&path, header() + &body("NEW", 0..80)).unwrap();
        assert!(fs.replay_from_marker(&old).await.is_err());
        assert_eq!(
            fs.read_position(&old),
            None,
            "the range's bytes are no longer at the path; its position is unknown"
        );
        // A legacy marker cannot tell, and is answered as before.
        assert!(fs.read_position(&legacy(&old)).is_some());
    }

    /// Review of #632: reading the bytes under the cursor's tail can fail.
    /// It used to happen before the inode, length and first-page tests ran,
    /// so a rotation those tests had found was dropped with the error: the
    /// cursor kept the old position and the old identity. Here the tail's
    /// range cannot even be sought to (past `i64::MAX`), and the file at the
    /// path is another inode.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_failed_tail_read_does_not_lose_a_rotation_already_found() {
        use std::os::unix::fs::MetadataExt;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("app.log").to_string_lossy().into_owned();
        std::fs::write(&path, "new one\nnew two\n").unwrap();
        let inode = std::fs::metadata(&path).unwrap().ino();
        let mut fs = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, false);
        fs.seed_committed_from(
            &path,
            u64::MAX,
            Some(inode.wrapping_add(1)),
            Some(16),
            None,
            ContentFingerprint::of(b"x"),
        );
        let reads = fs
            .read_batch_candidates(&src(&path), 100, 1 << 20, Duration::ZERO)
            .await
            .expect("the rotation is decided before the tail is read");
        assert_eq!(lines(&reads), ["new one", "new two"]);
    }

    /// Review of #632: the tail is one page, but the buffer it was hashed
    /// from held every record that reached into that page in full - a
    /// whole-file record or a long line up to the batch limit, copied to
    /// fingerprint 4 KiB of it. The window is a page; its hash is unchanged.
    #[test]
    fn the_tail_window_is_one_page_whatever_the_record_size() {
        let big = vec![b'a'; 1 << 20];
        for records in [
            vec![b"short".to_vec(), big.clone()],
            vec![big.clone(), b"short".to_vec()],
            vec![b"one".to_vec(), b"two".to_vec()],
            vec![],
        ] {
            for newline_terminated in [true, false] {
                let below = vec![b'b'; ContentFingerprint::MAX_LEN];
                let window = tail_window(&below, &records, newline_terminated);
                let mut read = below.clone();
                for record in &records {
                    read.extend_from_slice(record);
                    if newline_terminated {
                        read.push(b'\n');
                    }
                }
                assert!(
                    window.len() <= ContentFingerprint::MAX_LEN,
                    "{} bytes copied to fingerprint one page",
                    window.len()
                );
                assert_eq!(
                    ContentFingerprint::of(&window),
                    ContentFingerprint::of_tail(&read)
                );
            }
        }
    }

    // ---- mutation testing of the file-continuity code (#729) --------------
    //
    // Tests for behaviour the nightly mutation run (cargo-mutants over
    // continuity.rs, rotated.rs and file_source.rs) showed nothing pinned:
    // what a delete decision tells the operator and at which level, which
    // files a delete may even look at, what a restart seed carries, and how
    // the re-read of a rotated file is bounded.

    /// The events a scope emits: `(level, message)`.
    #[derive(Clone, Default)]
    pub(super) struct Events(std::sync::Arc<std::sync::Mutex<Vec<(tracing::Level, String)>>>);

    struct Message(String);

    impl tracing::field::Visit for Message {
        fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
            if field.name() == "message" {
                self.0 = format!("{value:?}");
            }
        }
    }

    impl tracing::Subscriber for Events {
        fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
            true
        }
        fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
            tracing::span::Id::from_u64(1)
        }
        fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
        fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
        fn event(&self, event: &tracing::Event<'_>) {
            let mut message = Message(String::new());
            event.record(&mut message);
            self.0
                .lock()
                .unwrap()
                .push((*event.metadata().level(), message.0));
        }
        fn enter(&self, _: &tracing::span::Id) {}
        fn exit(&self, _: &tracing::span::Id) {}
    }

    impl Events {
        /// Record this thread's events until the guard is dropped.
        pub(super) fn capture() -> (Self, tracing::subscriber::DefaultGuard) {
            crate::test_logs::keep_every_line_capturable();
            let events = Self::default();
            let guard = tracing::subscriber::set_default(events.clone());
            (events, guard)
        }

        /// Every event so far, with its level.
        #[cfg(unix)]
        pub(super) fn all(&self) -> Vec<(tracing::Level, String)> {
            self.0.lock().unwrap().clone()
        }

        /// The levels of the events whose message contains `needle`.
        pub(super) fn levels(&self, needle: &str) -> Vec<tracing::Level> {
            self.0
                .lock()
                .unwrap()
                .iter()
                .filter(|(_, message)| message.contains(needle))
                .map(|(level, _)| *level)
                .collect()
        }
    }

    #[test]
    fn a_delete_decision_is_logged_at_the_level_it_names() {
        let (events, _guard) = Events::capture();
        let mut fs = FileSource::new(vec![], TelemetryFormat::Raw, true);
        for level in [
            tracing::Level::ERROR,
            tracing::Level::WARN,
            tracing::Level::INFO,
            tracing::Level::DEBUG,
        ] {
            fs.notify(
                "deleted",
                level,
                "/x",
                None,
                0,
                format!("decided at {level}"),
            );
            assert_eq!(
                events.levels(&format!("decided at {level}")),
                [level],
                "logged once, at {level}"
            );
        }
        assert_eq!(fs.notices.len(), 4, "and every one is kept for the tests");
    }

    /// How a candidate is judged when its marker named no inode or no first
    /// page: kept, and said to be unprovable - unless the file is longer than
    /// the archived range, which only means it is still being written.
    #[cfg(unix)]
    #[test]
    fn a_marker_without_an_inode_or_a_first_page_is_unprovable_not_rewritten() {
        use std::os::unix::fs::MetadataExt;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("app.log");
        std::fs::write(&path, b"one\ntwo\n").unwrap();
        let file = std::fs::File::open(&path).unwrap();
        let inode = file.metadata().unwrap().ino();
        let content = ContentFingerprint::of(b"one\ntwo\n");
        let candidate = |inode, content: Option<ContentFingerprint>, end_byte| DeleteCandidate {
            inode,
            pages: continuity::Pages::new(content.as_ref(), None),
            end_byte,
            mtime: None,
            ctime: None,
            nlink: None,
            bytes: before_delete::Bytes::new(None),
            since: Instant::now(),
            told: Vec::new(),
            touched: None,
        };
        let kept = |candidate: DeleteCandidate| match candidate.compare(&file, true) {
            Compared::Kept(why) => why,
            Compared::Unchanged => panic!("a file that cannot be proven was judged unchanged"),
        };
        assert_eq!(kept(candidate(Some(inode), None, 8)), Kept::Unprovable);
        assert_eq!(
            kept(candidate(None, content.clone(), 8)),
            Kept::Unprovable,
            "no inode"
        );
        assert_eq!(kept(candidate(None, None, 8)), Kept::Unprovable);
        assert_eq!(
            kept(candidate(None, None, 4)),
            Kept::Grew { len: 8 },
            "longer than what was archived: still being written"
        );
        assert_eq!(kept(candidate(Some(inode), None, 4)), Kept::Grew { len: 8 });
    }

    /// A chmod moves the ctime and nothing else: no byte was written, but
    /// nothing can tell it from a rewrite that set the mtime back, so the
    /// file is kept - and, with one name, the message does not blame links.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_chmod_after_the_commit_keeps_the_file_and_names_no_links() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("app.log").to_string_lossy().into_owned();
        std::fs::write(&path, "one\ntwo\n").unwrap();
        let quiet = Duration::from_millis(50);
        let mut fs = committed(&path, quiet).await;
        next_file_time();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o640)).unwrap();
        pass_after(&mut fs, &path, quiet).await;
        assert_eq!(
            std::fs::read_to_string(&path).ok().as_deref(),
            Some("one\ntwo\n"),
            "deleted although its ctime moved: {:?}",
            fs.notices
        );
        assert!(
            notice(
                &fs,
                &format!("not deleting {path}: its 8 bytes look archived")
            ),
            "{:?}",
            fs.notices
        );
        assert!(
            !fs.notices.iter().any(|n| n.contains("names (hard links)")),
            "a file with one name was blamed on its links: {:?}",
            fs.notices
        );
    }

    /// With two names the hint about the other name is added to a ctime that
    /// moved - and to nothing else: a file that grew is kept for that.
    #[cfg(unix)]
    #[tokio::test]
    async fn the_hint_about_other_names_is_only_for_a_moved_ctime() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let quiet = Duration::from_millis(50);
        let make = |name: &str| {
            let path = dir.path().join(name).to_string_lossy().into_owned();
            std::fs::write(&path, "one\ntwo\n").unwrap();
            std::fs::hard_link(&path, dir.path().join(format!("{name}.link"))).unwrap();
            path
        };
        let touched = make("touched.log");
        let mut fs = committed(&touched, quiet).await;
        next_file_time();
        std::fs::set_permissions(&touched, std::fs::Permissions::from_mode(0o640)).unwrap();
        pass_after(&mut fs, &touched, quiet).await;
        assert!(
            notice(&fs, "It had 2 names (hard links) when it was archived"),
            "{:?}",
            fs.notices
        );

        let grown = make("grown.log");
        let mut fs = committed(&grown, quiet).await;
        std::fs::OpenOptions::new()
            .append(true)
            .open(&grown)
            .unwrap()
            .write_all(b"three\n")
            .unwrap();
        pass_after(&mut fs, &grown, quiet).await;
        assert!(
            notice(&fs, &format!("not deleting {grown}: 6 bytes were appended")),
            "{:?}",
            fs.notices
        );
        assert!(
            !fs.notices.iter().any(|n| n.contains("names (hard links)")),
            "the hint is for a moved ctime only: {:?}",
            fs.notices
        );
    }

    #[cfg(unix)]
    #[test]
    fn two_descriptors_are_one_file_only_when_device_and_inode_agree() {
        use std::os::unix::fs::MetadataExt;
        let dir = tempfile::tempdir().unwrap();
        let (a, b) = (dir.path().join("a"), dir.path().join("b"));
        std::fs::write(&a, "a").unwrap();
        std::fs::write(&b, "b").unwrap();
        std::fs::hard_link(&a, dir.path().join("a.link")).unwrap();
        let open = |p: &Path| std::fs::File::open(p).unwrap();
        let (fa, fa_again, fb, fa_link) = (
            open(&a),
            open(&a),
            open(&b),
            open(&dir.path().join("a.link")),
        );
        assert!(same_file(&fa, &fa_again));
        assert!(same_file(&fa, &fa_link), "a hard link is the same file");
        assert!(!same_file(&fa, &fb));
        assert!(!same_file(&fb, &fa));
        let md = |f: &std::fs::File| f.metadata().unwrap();
        assert_eq!(dev_ino(&md(&fa)), Some((md(&fa).dev(), md(&fa).ino())));
        assert_eq!(dev_ino(&md(&fa)), dev_ino(&md(&fa_link)));
        assert_ne!(dev_ino(&md(&fa)), dev_ino(&md(&fb)));
        assert_eq!(inode_of(&md(&fb)), Some(md(&fb).ino()));
        assert_eq!(nlink_of(&md(&fa)), Some(2));
        assert_eq!(nlink_of(&md(&fb)), Some(1));
    }

    /// A restart seed carries whatever evidence its row has, however little:
    /// an inode alone, a length alone, a first page alone, a tail alone.
    #[test]
    fn a_seed_keeps_each_piece_of_evidence_it_is_given() {
        let page = ContentFingerprint::of(b"one\ntwo\n");
        let seeded = |inode, size, content, tail| {
            let mut fs = FileSource::new(vec![], TelemetryFormat::Raw, false);
            fs.seed_committed_from("/x", 8, inode, size, content, tail);
            fs.cursors.remove("/x").unwrap().seen
        };
        assert!(seeded(None, None, None, None).is_none(), "nothing known");
        assert_eq!(seeded(Some(7), None, None, None).unwrap().inode, Some(7));
        assert_eq!(seeded(None, Some(40), None, None).unwrap().file_size, 40);
        assert_eq!(
            seeded(None, None, page.clone(), None)
                .unwrap()
                .pages
                .content(),
            page
        );
        assert_eq!(
            seeded(None, None, None, page.clone()).unwrap().pages.tail(),
            continuity::Tail::at(8, page)
        );
    }

    /// The row to seed from: a newest row that names no inode (a legacy row)
    /// is the one used, however well a later row matches the file.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_newest_row_with_no_inode_is_the_seed() {
        use std::os::unix::fs::MetadataExt;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("app.log").to_string_lossy().into_owned();
        std::fs::write(&path, "new 1\nnew 2\n").unwrap();
        let inode = std::fs::metadata(&path).unwrap().ino();
        let mut fs = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, false);
        let read = read_one(&mut fs, &path).await;
        let current = ArchivedEnd {
            inode: Some(inode),
            end_byte: 12,
            content: read[0].progress_end.content_fingerprint().cloned(),
            tail: read[0].progress_end.tail_fingerprint().cloned(),
        };
        let legacy = ArchivedEnd {
            inode: None,
            end_byte: 30,
            content: None,
            tail: None,
        };
        assert_eq!(
            FileSource::seed_choice(&path, &[legacy.clone(), current.clone()]),
            0
        );
        assert_eq!(FileSource::seed_choice(&path, &[]), 0);
        assert_eq!(FileSource::seed_choice(&path, &[current]), 0);
    }

    /// What a read of a file to its end recorded in its marker: what a restart
    /// seeds from, and the mtime and ctime the marker names.
    #[cfg(unix)]
    struct Row {
        inode: Option<u64>,
        end: u64,
        size: u64,
        content: Option<ContentFingerprint>,
        tail: Option<ContentFingerprint>,
        digest: Option<PrefixDigest>,
        mtime: String,
        ctime: Option<String>,
    }

    #[cfg(unix)]
    async fn archived_row(path: &str) -> Row {
        let mut fs = FileSource::new(vec![path.to_owned()], TelemetryFormat::Raw, false);
        let read = read_one(&mut fs, path).await;
        let ProgressMarker::File {
            inode,
            end_byte,
            file_size,
            mtime,
            ctime,
            content_fingerprint,
            tail_fingerprint,
            prefix_digest,
            ..
        } = read[0].progress_end.clone()
        else {
            panic!("a file marker");
        };
        Row {
            inode,
            end: end_byte,
            size: file_size,
            content: content_fingerprint,
            tail: tail_fingerprint,
            digest: prefix_digest,
            mtime,
            ctime,
        }
    }

    /// A restart arms the delete of a fully archived file only on evidence
    /// that it is the file archived: the seed names its inode AND its first
    /// page, saw the file end where the commit did, and the file at the path
    /// has that inode and that length.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_restart_arms_a_delete_only_on_the_evidence_it_needs() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("app.log").to_string_lossy().into_owned();
        std::fs::write(&path, "one\ntwo\n").unwrap();
        let row = archived_row(&path).await;
        let (inode, end, size, content, tail, mtime, ctime) = (
            row.inode,
            row.end,
            row.size,
            row.content,
            row.tail,
            row.mtime,
            row.ctime,
        );
        let armed = |seed_inode: Option<u64>,
                     seed_size: u64,
                     seed_content: Option<ContentFingerprint>,
                     ctime: Option<&str>| {
            let mut fs = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, true);
            fs.seed_committed_from(
                &path,
                end,
                seed_inode,
                Some(seed_size),
                seed_content,
                tail.clone(),
            );
            fs.arm_delete_from_seed(&path, Some(&mtime), ctime);
            fs.cursors[&path].delete_candidate().is_some()
        };
        assert!(
            armed(inode, size, content.clone(), ctime.as_deref()),
            "the control: every piece of evidence agrees"
        );
        assert!(!armed(inode, size, None, None), "no first page");
        assert!(!armed(None, size, content.clone(), None), "no inode");
        assert!(
            !armed(inode, size + 8, content.clone(), None),
            "the batch saw the file longer than it archived of it"
        );
    }

    /// The file at the path, not the seed, is what the delete is armed for:
    /// another inode, or the same inode longer than the archived range, is
    /// not the file that was archived, mtime and all.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_restart_does_not_arm_a_delete_for_another_file_or_a_longer_one() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("app.log").to_string_lossy().into_owned();
        std::fs::write(&path, "one\ntwo\n").unwrap();
        let row = archived_row(&path).await;
        let (inode, end, size, content, tail, mtime) = (
            row.inode,
            row.end,
            row.size,
            row.content,
            row.tail,
            row.mtime,
        );
        let original = std::fs::metadata(&path).unwrap().modified().unwrap();
        let arm = |path: &str| {
            let mut fs = FileSource::new(vec![path.to_owned()], TelemetryFormat::Raw, true);
            fs.seed_committed_from(path, end, inode, Some(size), content.clone(), tail.clone());
            // A row from before the ctime was recorded: the mtime is what
            // is compared, and it is put back below.
            fs.arm_delete_from_seed(path, Some(&mtime), None);
            fs.cursors[path].delete_candidate().is_some()
        };
        let set_mtime = |path: &str| {
            std::fs::File::options()
                .write(true)
                .open(path)
                .unwrap()
                .set_modified(original)
                .unwrap();
        };
        assert!(arm(&path), "the control: the file as archived");

        // The same inode, longer, with its mtime put back.
        std::fs::OpenOptions::new()
            .append(true)
            .open(&path)
            .unwrap()
            .write_all(b"three\n")
            .unwrap();
        set_mtime(&path);
        assert!(!arm(&path), "longer than the archived range");

        // Another file, as long as the archived range, mtime put back.
        let other = dir.path().join("other.log").to_string_lossy().into_owned();
        std::fs::write(&other, "ONE\nTWO\n").unwrap();
        set_mtime(&other);
        std::fs::remove_file(&path).unwrap();
        std::fs::rename(&other, &path).unwrap();
        assert!(!arm(&path), "another inode");
    }

    // ---- the descriptors kept on files that left their path (#621) --------

    /// A descriptor on a file of `bytes` in `dir`, as the adapter holds one:
    /// its first page fingerprinted, `read_end` bytes handed out of it and
    /// `committed` of them archived.
    #[cfg(unix)]
    fn held_on(dir: &Path, name: &str, read_end: u64, committed: u64) -> HeldFile {
        use std::os::unix::fs::MetadataExt;
        let path = dir.join(name);
        std::fs::write(&path, b"one\ntwo\n").unwrap();
        let file = std::fs::File::open(&path).unwrap();
        let inode = file.metadata().unwrap().ino();
        HeldFile::new(
            file,
            inode,
            ContentFingerprint::of(b"one\ntwo\n").unwrap(),
            read_end,
            committed,
            8,
        )
    }

    #[cfg(unix)]
    fn rotated_file(path: &str, held: HeldFile, replaying: bool) -> RotatedFile {
        let replay = replaying.then_some(Replay {
            read_byte: 0,
            drained: false,
        });
        RotatedFile::new(path, held, replay)
    }

    /// One path yielding its turn must leave the order of other paths
    /// unchanged, including when a bounded pass starts in the middle.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_turn_is_given_only_within_the_same_paths_queue() {
        let dir = tempfile::tempdir().unwrap();
        let mut fs = FileSource::new(vec![], TelemetryFormat::Raw, false);
        for (path, name, ended) in [
            ("/a", "first", true),
            ("/b", "other", false),
            ("/a", "late", true),
            ("/a", "unread", false),
        ] {
            let held = held_on(dir.path(), name, 8, 0);
            let mut file = rotated_file(path, held, true).followed(0);
            let follow = file.follow.as_mut().unwrap();
            follow.ended = ended;
            follow.yields = ended;
            fs.rotated.push(file);
        }
        let inodes = |fs: &FileSource| fs.rotated.iter().map(|r| r.held.inode).collect::<Vec<_>>();
        let before = inodes(&fs);
        let job = fs.read_job("/a");
        assert_eq!(job.rotated.len(), 1);
        assert_eq!(job.rotated[0].inode, before[3]);
        assert_eq!(inodes(&fs), [before[3], before[1], before[2], before[0]]);
    }

    /// A rotated file's descriptor is kept an hour unused, by default.
    #[test]
    fn a_rotated_descriptor_is_held_for_an_hour_and_128_files_by_default() {
        let fs = FileSource::new(vec![], TelemetryFormat::Raw, false);
        assert_eq!(rotated::HOLD_FOR, Duration::from_secs(60 * 60));
        assert_eq!(fs.hold_for, rotated::HOLD_FOR);
        assert_eq!(fs.max_held, 128);
    }

    #[cfg(unix)]
    #[test]
    fn a_rotated_descriptor_is_closed_only_when_unused_for_its_hold_time() {
        let dir = tempfile::tempdir().unwrap();
        let (events, _guard) = Events::capture();
        let closed = "closed the descriptor on a rotated file after";

        let mut fs = FileSource::new(vec![], TelemetryFormat::Raw, false)
            .with_hold_limits(8, Duration::from_secs(3600));
        fs.rotated
            .push(rotated_file("/a", held_on(dir.path(), "a", 8, 8), false));
        fs.expire_rotated();
        assert_eq!(fs.rotated.len(), 1, "used a moment ago: kept");
        assert!(
            events.levels(closed).is_empty(),
            "{:?}",
            events.levels(closed)
        );

        // No hold time: what is idle goes, what is being re-read stays.
        let mut fs = FileSource::new(vec![], TelemetryFormat::Raw, false)
            .with_hold_limits(8, Duration::ZERO);
        fs.rotated.push(rotated_file(
            "/idle",
            held_on(dir.path(), "idle", 8, 8),
            false,
        ));
        fs.rotated.push(rotated_file(
            "/busy",
            held_on(dir.path(), "busy", 8, 0),
            true,
        ));
        fs.expire_rotated();
        let left: Vec<&str> = fs.rotated.iter().map(|r| r.path.as_str()).collect();
        assert_eq!(left, ["/busy"]);
        assert_eq!(events.levels(closed), [tracing::Level::INFO]);
    }

    /// While a file that left the path is read again, the read of the path
    /// stops where its own file was cut, not where that one was. Neither
    /// forgets the other's cuts.
    #[cfg(unix)]
    #[test]
    fn a_read_stops_only_at_the_cuts_of_its_own_file() {
        let dir = tempfile::tempdir().unwrap();
        let mut fs = FileSource::new(vec![], TelemetryFormat::Raw, false);
        let (old, new) = (
            held_on(dir.path(), "old", 8, 0),
            held_on(dir.path(), "new", 8, 0),
        );
        let (of_old, of_new) = (Some(old.inode), Some(new.inode));
        fs.rotated.push(rotated_file("/a", old, true));
        // Another path's, with the inode of the file now at this one.
        fs.rotated.push(rotated_file("/b", new, true));
        let cut = |inode| Cut { start: 0, inode };
        let cuts = std::collections::BTreeMap::from([(10, cut(of_old)), (20, cut(of_new))]);
        fs.cuts.insert("/a".to_owned(), cuts);
        assert_eq!(fs.next_cut("/a", 0), Some((20, of_new)));
        assert_eq!(fs.next_cut_of("/a", of_old.unwrap(), 0), Some(10));
        assert_eq!(fs.next_cut("/a", 20), None);
        assert_eq!(fs.cuts["/a"].len(), 2);
    }

    /// Two files that left one path, one after the other. A commit of a part
    /// of the second does not count as all that was read of it, though the
    /// first has nothing left to commit: under a listed name the second would
    /// go on above a range that can still fail.
    #[cfg(unix)]
    #[test]
    fn a_commit_of_a_part_of_one_rotated_file_is_not_taken_for_all_of_it() {
        let dir = tempfile::tempdir().unwrap();
        let mut fs = FileSource::new(vec![], TelemetryFormat::Raw, false);
        let (first, second) = (
            held_on(dir.path(), "first", 8, 8),
            held_on(dir.path(), "second", 8, 0),
        );
        let (inode, content) = (second.inode, second.content.clone().unwrap());
        fs.rotated
            .push(rotated_file("/a", first, false).followed(8));
        fs.rotated
            .push(rotated_file("/a", second, false).followed(8));
        fs.departed.push_back(Departed {
            from_path: "/a".to_owned(),
            inode,
            committed: 0,
            content: content.clone(),
            tail: continuity::Tail::at(8, Some(content.clone())).unwrap(),
            min_len: 8,
            ctime: None,
            digest: None,
        });
        let line = ContentFingerprint::of(b"one\n");
        fs.note_committed("/a", Some(inode), 4, Some(&content), line.as_ref(), None);
        assert_eq!(fs.rotated[1].held.committed, 4);
        assert_eq!(fs.departed[0].committed, 0, "a range above it is open");
        fs.note_committed("/a", Some(inode), 8, Some(&content), Some(&content), None);
        assert_eq!(fs.departed[0].committed, 8);
    }

    /// A range handed back is bounded in the file it was read from, and in no
    /// other one that left the path.
    #[cfg(unix)]
    #[test]
    fn a_range_to_read_again_is_bounded_in_its_own_file() {
        let dir = tempfile::tempdir().unwrap();
        let mut fs = FileSource::new(vec![], TelemetryFormat::Raw, false);
        let (one, two) = (
            held_on(dir.path(), "one", 4, 0),
            held_on(dir.path(), "two", 4, 0),
        );
        let marker = |end_byte| ProgressMarker::File {
            path: "/a".to_owned(),
            inode: Some(two.inode),
            start_byte: 0,
            end_byte,
            file_size: 8,
            mtime: String::new(),
            content_fingerprint: None,
            tail_fingerprint: None,
            ctime: None,
            prefix_digest: None,
            born: None,
        };
        let range = ReplayRange {
            start: marker(0),
            end: marker(8),
        };
        fs.rotated.push(rotated_file("/a", one, true));
        fs.rotated.push(rotated_file("/a", two, true));
        assert_eq!(fs.bound_replays(&[range]), [true]);
        let ends: Vec<u64> = fs.rotated.iter().map(|r| r.held.read_end).collect();
        assert_eq!(ends, [4, 8]);
    }

    /// A file rewound into and gone from its path is read again through its
    /// descriptor from there, and on to its end.
    #[cfg(unix)]
    #[test]
    fn a_rewound_file_that_left_the_path_is_read_on_through_its_descriptor() {
        let dir = tempfile::tempdir().unwrap();
        let mut fs = FileSource::new(vec![], TelemetryFormat::Raw, false);
        fs.held
            .insert("/a".to_owned(), held_on(dir.path(), "a", 8, 4));
        fs.promote_rewound("/a");
        assert!(fs.held.is_empty());
        assert_eq!(fs.rotated.len(), 1);
        let from = Replay {
            read_byte: 4,
            drained: false,
        };
        assert_eq!(fs.rotated[0].replay, Some(from));
        assert!(fs.rotated[0].follow.is_some());
    }

    /// What is known of the file a cursor leaves is not taken for the next one.
    #[test]
    fn a_cursor_that_leaves_a_file_keeps_nothing_of_it() {
        let mut cursor = FileCursor::default();
        cursor.set_handed_on(true);
        cursor.set_stopped_short(true);
        cursor.leave_file();
        assert!(!cursor.handed_on());
        assert!(!cursor.stopped_short());
    }

    /// A pass keeps descriptors only where there is room for them: a rotated
    /// file that is archived and looked at for what is still written to it has
    /// its place. One with a range not committed gives way. The place a new
    /// file is owed is free for others once that file has been read.
    #[cfg(unix)]
    #[test]
    fn a_pass_has_the_places_that_rotated_files_leave() {
        let dir = tempfile::tempdir().unwrap();
        let mut fs = FileSource::new(vec![], TelemetryFormat::Raw, false)
            .with_hold_limits(2, Duration::from_secs(3600));
        let archived = held_on(dir.path(), "archived", 8, 8);
        let mut archived = rotated_file("/a", archived, false).followed(8);
        archived.follow.as_mut().unwrap().unlisted = true;
        fs.rotated.push(archived);
        fs.rotated
            .push(rotated_file("/b", held_on(dir.path(), "open", 8, 0), false));
        let places = fs.room_to_keep(["/a", "/c"].into_iter());
        assert_eq!(places.free.available_permits(), 1);
        assert!(places.take("/c").is_none(), "owed to the new file at /a");
        places.read("/a");
        assert!(places.take("/c").is_some());
    }

    /// A read restarted on a rotated-away file's successor: its descriptor is
    /// kept for the ranges not archived yet, for a range already handed back to
    /// be read again, and for what was written to it after its last read. Under
    /// a name a source pattern matches it is read there, and the descriptor is
    /// closed when nothing waits on it.
    #[cfg(unix)]
    #[test]
    fn a_rotation_keeps_the_descriptor_unless_the_file_is_listed_and_archived() {
        let dir = tempfile::tempdir().unwrap();
        let rotation = Discontinuity::Rotated { from: 1, to: 2 };
        let retire_as = |listed: bool, read_end, committed, read_byte_before, why| {
            let mut fs = FileSource::new(vec![], TelemetryFormat::Raw, false);
            let held = held_on(dir.path(), "a", read_end, committed);
            if listed {
                fs.left_for_listed.insert(("/a".to_owned(), held.inode));
            }
            fs.held.insert("/a".to_owned(), held);
            fs.retire_held("/a", read_byte_before, why);
            assert!(fs.held.is_empty(), "the path no longer holds it");
            fs.rotated
        };
        let retire = |read_end: u64, committed: u64, read_byte_before: u64, why: Discontinuity| {
            retire_as(false, read_end, committed, read_byte_before, why)
        };
        // Read to 8, none archived, the cursor not rewound: kept, no re-read.
        let kept = retire(8, 0, 8, rotation);
        assert_eq!(kept.len(), 1);
        assert_eq!(kept[0].replay, None);
        assert_eq!(kept[0].follow.as_ref().map(|follow| follow.from), Some(8));
        // Everything archived and nothing rewound: kept to read on from there,
        // but not under a name that is a source.
        let kept = retire(8, 8, 8, rotation);
        assert_eq!(kept.len(), 1);
        assert_eq!(kept[0].follow.as_ref().map(|follow| follow.from), Some(8));
        assert!(retire_as(true, 8, 8, 8, rotation).is_empty());
        let kept = retire_as(true, 8, 0, 8, rotation);
        assert_eq!(kept.len(), 1, "a range of it can still fail");
        assert!(kept[0].follow.is_none(), "it is read under its new name");
        // Archived, but the cursor was rewound into it before the rotation:
        // the re-read was promised, so it starts - above what is committed.
        let rewound = retire(8, 6, 4, rotation);
        assert_eq!(rewound.len(), 1);
        assert_eq!(
            rewound[0].replay,
            Some(Replay {
                read_byte: 6,
                drained: false
            })
        );
        // A truncation leaves the descriptor on the new content: closed.
        assert!(retire(
            8,
            0,
            4,
            Discontinuity::Truncated {
                read_byte: 8,
                observed: 8,
                size: 2
            }
        )
        .is_empty());
    }

    /// `hold` after a read that handed out nothing (end at start): the
    /// descriptor held stays, also when all that was read is archived - what
    /// is written next is not. One is taken for a file not held yet, while
    /// there is room without closing another.
    #[cfg(unix)]
    #[test]
    fn an_empty_read_keeps_the_held_descriptor_and_takes_one_while_there_is_room() {
        let dir = tempfile::tempdir().unwrap();
        let held = held_on(dir.path(), "a", 8, 8);
        let identity = |inode| FileIdentity {
            inode: Some(inode),
            file_size: 8,
            mtime: None,
            ctime: None,
            pages: continuity::Pages::new(ContentFingerprint::of(b"one\ntwo\n").as_ref(), None),
        };
        let inode = held.inode;
        let run = |held: HeldFile, read_inode: u64| {
            let mut fs = FileSource::new(vec![], TelemetryFormat::Raw, false);
            fs.held.insert("/a".to_owned(), held);
            fs.hold("/a", None, &identity(read_inode), 8, 8);
            fs.held.len()
        };
        assert_eq!(run(held_on(dir.path(), "a", 8, 8), inode), 1, "archived");
        assert_eq!(
            run(held_on(dir.path(), "a", 8, 3), inode),
            1,
            "a range of it is not archived yet"
        );
        assert_eq!(
            run(held_on(dir.path(), "a", 8, 8), inode + 1),
            1,
            "another file's empty read is not this one's"
        );
        for (max_held, held) in [(1, 1), (0, 0)] {
            let mut fs = FileSource::new(vec![], TelemetryFormat::Raw, false)
                .with_hold_limits(max_held, Duration::from_secs(3600));
            let given = || Some(std::fs::File::open(dir.path().join("a")).unwrap());
            fs.hold("/a", given(), &identity(inode), 8, 8);
            assert_eq!(fs.held.len(), held, "room for {max_held}");
            fs.hold("/b", given(), &identity(inode), 8, 8);
            assert_eq!(fs.held.len(), held, "none is closed for it");
            assert!(!fs.held.contains_key("/b"));
        }
    }

    /// `hold` after a read that handed a range out: the descriptor already
    /// held for the file is refreshed in place; one given for another file,
    /// or a new one for the same file, replaces it.
    #[cfg(unix)]
    #[test]
    fn a_read_refreshes_the_descriptor_held_for_its_file_and_not_another() {
        let dir = tempfile::tempdir().unwrap();
        let identity = |inode: u64, size: u64| FileIdentity {
            inode: Some(inode),
            file_size: size,
            mtime: None,
            ctime: None,
            pages: continuity::Pages::new(ContentFingerprint::of(b"one\ntwo\n").as_ref(), None),
        };
        let fresh = |read_end| {
            let mut fs = FileSource::new(vec![], TelemetryFormat::Raw, false);
            fs.held
                .insert("/a".to_owned(), held_on(dir.path(), "a", read_end, 0));
            fs
        };
        let inode = fresh(0).held["/a"].inode;

        // The same file, no new descriptor: the range extends what is held.
        let mut fs = fresh(5);
        fs.hold("/a", None, &identity(inode, 40), 5, 8);
        assert_eq!(fs.held["/a"].read_end, 8);
        // It was held at this read too, whatever its clock says by now.
        let mut seen = identity(inode, 40);
        for secs in [30, 20] {
            seen.ctime = DateTime::from_timestamp(secs, 0);
            fs.hold("/a", None, &seen, 5, 8);
            assert_eq!(fs.held["/a"].since, seen.ctime);
        }
        assert_eq!(fs.held["/a"].min_len, 40, "seen at that length");
        let mut fs = fresh(20);
        fs.hold("/a", None, &identity(inode, 40), 5, 8);
        assert_eq!(fs.held["/a"].read_end, 20, "never lowered");

        // Another file's read with no descriptor to give: nothing changes.
        let mut fs = fresh(5);
        fs.hold("/a", None, &identity(inode + 1, 40), 5, 8);
        assert_eq!(fs.held["/a"].read_end, 5);
        assert_eq!(fs.held["/a"].inode, inode);

        // A new descriptor for the same file replaces the held one.
        let mut fs = fresh(20);
        let given = std::fs::File::open(dir.path().join("a")).unwrap();
        fs.hold("/a", Some(given), &seen, 5, 8);
        assert_eq!(fs.held["/a"].read_end, 8, "the new record, not the old");
        assert_eq!(fs.held["/a"].since, seen.ctime);
    }

    /// At the limit, room is made by closing the rotated file unused longest
    /// that is not being re-read; one that is being re-read is never closed.
    #[cfg(unix)]
    #[test]
    fn room_is_never_made_by_closing_a_re_read_in_progress() {
        let dir = tempfile::tempdir().unwrap();
        let mut fs = FileSource::new(vec![], TelemetryFormat::Raw, false)
            .with_hold_limits(1, Duration::from_secs(3600));
        fs.rotated.push(rotated_file(
            "/busy",
            held_on(dir.path(), "busy", 8, 0),
            true,
        ));
        assert!(!fs.make_room(), "the only descriptor is being re-read");
        assert_eq!(fs.rotated.len(), 1);

        let mut fs = FileSource::new(vec![], TelemetryFormat::Raw, false)
            .with_hold_limits(1, Duration::from_secs(3600));
        fs.rotated.push(rotated_file(
            "/idle",
            held_on(dir.path(), "idle", 8, 8),
            false,
        ));
        assert!(fs.make_room());
        assert!(fs.rotated.is_empty());
    }

    /// A commit settles only the rotated file it names: the path and the
    /// inode.
    #[cfg(unix)]
    #[test]
    fn a_commit_closes_only_the_rotated_file_it_settles() {
        let dir = tempfile::tempdir().unwrap();
        let inode = held_on(dir.path(), "a", 8, 8).inode;
        let settle = |path: &str, inode: u64| {
            let mut fs = FileSource::new(vec![], TelemetryFormat::Raw, false);
            fs.rotated
                .push(rotated_file("/a", held_on(dir.path(), "a", 8, 8), false));
            fs.note_committed(path, Some(inode), 8, None, None, None);
            fs.rotated.len()
        };
        assert_eq!(settle("/a", inode), 0, "its ranges are all archived");
        assert_eq!(settle("/b", inode), 1, "another path");
        assert_eq!(settle("/a", inode + 1), 1, "another inode");
    }

    #[cfg(unix)]
    #[test]
    fn only_a_path_with_a_range_being_re_read_is_replaying() {
        let dir = tempfile::tempdir().unwrap();
        let mut fs = FileSource::new(vec![], TelemetryFormat::Raw, false);
        fs.rotated
            .push(rotated_file("/a", held_on(dir.path(), "a", 8, 0), false));
        fs.rotated
            .push(rotated_file("/b", held_on(dir.path(), "b", 8, 0), true));
        assert_eq!(fs.replaying("/a"), None, "nothing handed back");
        assert_eq!(fs.replaying("/b"), Some(1));
        assert_eq!(fs.replaying("/c"), None);
    }

    /// Recovery asks which paths have a rotated file's range being re-read:
    /// sorted, once each.
    #[cfg(unix)]
    #[test]
    fn the_paths_being_re_read_are_listed_sorted_and_once() {
        let dir = tempfile::tempdir().unwrap();
        let mut fs = FileSource::new(vec![], TelemetryFormat::Raw, false);
        assert!(fs.rotated_replay_paths().is_empty());
        for (path, name, replaying) in [
            ("/b", "b", true),
            ("/a", "a1", true),
            ("/a", "a2", true),
            ("/c", "c", false),
        ] {
            fs.rotated.push(rotated_file(
                path,
                held_on(dir.path(), name, 8, 0),
                replaying,
            ));
        }
        assert_eq!(fs.rotated_replay_paths(), ["/a", "/b"]);
    }

    /// A re-read of a rotated file folds into the record of THAT file: the
    /// path's, the inode's, and one being re-read.
    #[cfg(unix)]
    #[test]
    fn a_re_read_advances_the_record_of_the_file_it_read() {
        let dir = tempfile::tempdir().unwrap();
        let target = held_on(dir.path(), "target", 8, 0);
        let inode = target.inode;
        let mut fs = FileSource::new(vec![], TelemetryFormat::Raw, false);
        // Entries a read of /a from `inode` must leave alone come first.
        fs.rotated
            .push(rotated_file("/b", held_on(dir.path(), "b", 8, 0), true));
        let mut other_inode = held_on(dir.path(), "other", 8, 0);
        other_inode.inode = inode + 1;
        fs.rotated.push(rotated_file("/a", other_inode, true));
        let mut drained = held_on(dir.path(), "drained", 8, 0);
        drained.inode = inode;
        let at_its_end = Replay {
            read_byte: 3,
            drained: true,
        };
        fs.rotated
            .push(RotatedFile::new("/a", drained, Some(at_its_end)));
        fs.rotated.push(rotated_file("/a", target, true));
        for entry in &mut fs.rotated[..3] {
            entry.held.read_end = 0;
        }

        let slice = SliceRead {
            cut: CutOutcome::None,
            records: vec![b"one".to_vec()],
            start: 0,
            end: 4,
            at_end: false,
            verbatim: false,
            identity: FileIdentity {
                inode: Some(inode),
                file_size: 30,
                mtime: None,
                ctime: None,
                pages: continuity::Pages::default(),
            },
            born: None,
            discontinuity: None,
            start_tail: None,
            descriptor: None,
            prefix: None,
        };
        fs.apply_rotated("/a", slice);
        let states: Vec<(u64, u64, bool)> = fs
            .rotated
            .iter()
            .map(|r| {
                (
                    r.held.read_end,
                    r.held.min_len,
                    r.replay.is_some_and(|replay| replay.read_byte == 4),
                )
            })
            .collect();
        assert_eq!(
            states,
            [(0, 8, false), (0, 8, false), (0, 8, false), (8, 30, true)],
            "only the file the re-read came from advances (read_end, length seen, position)"
        );
    }

    /// Recovery tells a rotated file's re-read what is already archived of
    /// it: it starts above the newest row of that file, never one of another
    /// file or of another path, and never below what is committed.
    #[cfg(unix)]
    #[test]
    fn a_re_read_starts_above_what_the_ledger_says_is_archived_of_its_file() {
        let dir = tempfile::tempdir().unwrap();
        let held = held_on(dir.path(), "a", 8, 0);
        let inode = held.inode;
        // Other entries on the very same file: only the path and the re-read
        // in progress tell them from the one recovery means.
        let on_same_file = || {
            HeldFile::new(
                std::fs::File::open(dir.path().join("a")).unwrap(),
                inode,
                ContentFingerprint::of(b"one\ntwo\n").unwrap(),
                8,
                0,
                8,
            )
        };
        let page = ContentFingerprint::of(b"one\ntwo\n");
        let row = |inode: u64, end: usize| {
            let end = ArchivedEnd {
                inode: Some(inode),
                end_byte: end as u64,
                content: page.clone(),
                tail: ContentFingerprint::of_tail(&b"one\ntwo\n"[..end]),
            };
            (end, None)
        };
        // Of a file that was read before this one was made.
        let earlier = (row(inode, 6).0, DateTime::from_timestamp(1, 0));
        let mut fs = FileSource::new(vec![], TelemetryFormat::Raw, false);
        fs.rotated.push(rotated_file("/b", on_same_file(), true));
        fs.rotated.push(rotated_file("/a", on_same_file(), false));
        fs.rotated.push(rotated_file("/a", held, true));
        fs.raise_rotated_replay_floor(
            "/a",
            &[
                row(inode, 4),
                // Another inode, however well its pages fit this file.
                row(inode + 1, 6),
                earlier,
            ],
        );
        let floors: Vec<(u64, Option<u64>)> = fs
            .rotated
            .iter()
            .map(|r| (r.held.committed, r.replay.map(|replay| replay.read_byte)))
            .collect();
        assert_eq!(
            floors,
            [(0, Some(0)), (0, None), (4, Some(4))],
            "the newest row of the file, in the entry of that path being re-read"
        );
        // A later row of the file raises it further, and an older one lowers
        // nothing.
        fs.raise_rotated_replay_floor("/a", &[row(inode, 8), row(inode, 4)]);
        assert_eq!(fs.rotated[2].held.committed, 8);
    }

    /// The range of a file handed back after it left the path is the one
    /// whose inode it names, whatever else of that path is held.
    #[cfg(unix)]
    #[test]
    fn a_failed_range_is_matched_to_the_rotated_file_of_its_inode() {
        let dir = tempfile::tempdir().unwrap();
        let wanted = held_on(dir.path(), "wanted", 8, 0);
        let inode = wanted.inode;
        let mut earlier = held_on(dir.path(), "earlier", 8, 0);
        earlier.inode = inode + 1;
        let mut fs = FileSource::new(vec!["/a".to_owned()], TelemetryFormat::Raw, false);
        fs.rotated.push(rotated_file("/a", earlier, false));
        fs.rotated.push(rotated_file("/a", wanted, false));
        let page = ContentFingerprint::of(b"one\ntwo\n");
        let marker = ProgressMarker::File {
            path: "/a".to_owned(),
            inode: Some(inode),
            start_byte: 0,
            end_byte: 8,
            file_size: 8,
            mtime: String::new(),
            ctime: None,
            prefix_digest: None,
            content_fingerprint: page,
            tail_fingerprint: ContentFingerprint::of_tail(b"one\ntwo\n"),
            born: None,
        };
        assert!(fs.replay_rotated(&marker).unwrap());
        assert_eq!(fs.rotated.len(), 2, "the other file's record is left alone");
        assert_eq!(fs.rotated[0].replay, None);
        assert!(
            fs.rotated[1].replay.is_some(),
            "the range is re-read from its file"
        );
    }

    /// A descriptor on a rotated file is re-proven before it is read: the
    /// length it was seen at, the first page, the inode, and the page it
    /// last read up to. Each refuses on its own.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_rotated_file_is_re_read_only_when_each_part_of_its_identity_holds() {
        use std::os::unix::fs::MetadataExt;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("rotated").to_string_lossy().into_owned();
        // 6000 bytes: longer than the first page.
        let text: String = (0..600).map(|i| format!("line-{i:04}\n")).collect();
        assert_eq!(text.len(), 6000);
        std::fs::write(&path, &text).unwrap();
        let inode = std::fs::metadata(&path).unwrap().ino();
        let content = ContentFingerprint::of(text.as_bytes()).unwrap();
        let read =
            |min_len: u64, start: u64, inode: u64, content: &ContentFingerprint| RotatedRead {
                file: tokio::fs::File::from_std(std::fs::File::open(&path).unwrap()),
                inode,
                content: Some(content.clone()),
                min_len,
                tail: None,
                cut: None,
                start,
                prefix: None,
            };
        let reread = |read: RotatedRead| async move {
            FileSource::read_rotated(read, "/app.log", 1000, 1 << 20, false).await
        };
        assert!(
            reread(read(6000, 0, inode, &content)).await.is_ok(),
            "the control"
        );

        // Shorter than it was seen to be, with its first page intact.
        std::fs::OpenOptions::new()
            .write(true)
            .open(&path)
            .unwrap()
            .set_len(5000)
            .unwrap();
        let err = reread(read(6000, 0, inode, &content)).await.err().unwrap();
        assert!(err.to_string().contains("shorter"), "{err}");
        // The range starts past the end of what is left.
        let err = reread(read(100, 5200, inode, &content))
            .await
            .err()
            .unwrap();
        assert!(err.to_string().contains("shorter"), "{err}");
        // Another inode with the same first page.
        let err = reread(read(100, 0, inode + 1, &content))
            .await
            .err()
            .unwrap();
        assert!(err.to_string().contains("first bytes"), "{err}");
        // The same inode with another first page.
        let other = ContentFingerprint::of(b"NOT the first page\n").unwrap();
        let err = reread(read(100, 0, inode, &other)).await.err().unwrap();
        assert!(err.to_string().contains("first bytes"), "{err}");
    }

    /// A range re-read from a descriptor is not read again by the next pass
    /// while it waits to be committed: the re-read moves on from where it
    /// stopped, and the path's new file comes after it.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_rewound_range_is_re_read_once_even_before_it_commits() {
        use std::os::unix::fs::MetadataExt;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("app.log").to_string_lossy().into_owned();
        std::fs::write(&path, "old 1\nold 2\n").unwrap();
        let old_inode = std::fs::metadata(&path).unwrap().ino();
        let mut fs = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, false);
        let first = read_all_one(&mut fs, &path).await;
        fs.replay_from_marker(&first[0].progress_start)
            .await
            .unwrap();
        let rotated = format!("{path}.1");
        std::fs::rename(&path, &rotated).unwrap();
        std::fs::write(&path, "new 1\n").unwrap();
        std::fs::remove_file(&rotated).unwrap();

        let mut old = 0;
        let mut new = 0;
        for _ in 0..4 {
            // Nothing is committed: the re-read must still not repeat.
            for read in read_all_one(&mut fs, &path).await {
                if read.is_empty() {
                    continue;
                }
                if file_marker(&read.progress_end).0 == Some(old_inode) {
                    old += 1;
                } else {
                    new += 1;
                }
            }
        }
        assert_eq!((old, new), (1, 1), "the old range once, then the new file");
    }

    // ---- reading one file: budgets, cuts and the pages below the cursor ----

    /// `read_opened` on a file of `bytes`, read from `start`.
    async fn read_opened_bytes(
        bytes: &[u8],
        start: u64,
        max_records: usize,
        max_bytes: usize,
        whole_file: bool,
        cut: Option<u64>,
    ) -> Result<SliceRead, VtopError> {
        read_opened_bytes_at(
            "/opened",
            bytes,
            start,
            max_records,
            max_bytes,
            whole_file,
            cut,
        )
        .await
    }

    /// [`read_opened_bytes`] under a path of the caller's: a test that sets a
    /// read hook names a path no other test reads, so tests running at the
    /// same time cannot take each other's hook.
    async fn read_opened_bytes_at(
        path: &str,
        bytes: &[u8],
        start: u64,
        max_records: usize,
        max_bytes: usize,
        whole_file: bool,
        cut: Option<u64>,
    ) -> Result<SliceRead, VtopError> {
        let mut file = tempfile::NamedTempFile::new().unwrap();
        file.write_all(bytes).unwrap();
        file.flush().unwrap();
        let open = tokio::fs::File::open(file.path()).await.unwrap();
        FileSource::read_opened(
            open,
            path,
            start,
            max_records,
            max_bytes,
            whole_file,
            bytes.len() as u64,
            None,
            cut,
        )
        .await
    }

    /// A whole file is one record of at most `max_bytes`: exactly that many
    /// is fine, one more is refused.
    #[tokio::test]
    async fn a_whole_file_record_may_be_exactly_the_byte_budget() {
        let exact = read_opened_bytes(b"0123456789", 0, 10, 10, true, None)
            .await
            .unwrap();
        assert_eq!((exact.records.len(), exact.end), (1, 10));
        let over = read_opened_bytes(b"0123456789A", 0, 10, 10, true, None)
            .await
            .err()
            .unwrap();
        assert!(
            over.to_string().contains("exceeding max_bytes=10"),
            "{over}"
        );
        let from = read_opened_bytes(b"0123456789A", 4, 10, 10, true, None)
            .await
            .unwrap();
        assert_eq!((from.records[0].len(), from.end), (7, 11));
    }

    /// A whole-file record cannot stop inside the file: a recorded end that
    /// is the end of the file is reached, any other is refused.
    #[tokio::test]
    async fn a_whole_file_read_reaches_a_recorded_end_only_at_the_end_of_the_file() {
        let at = |cut| read_opened_bytes(b"0123456789", 0, 10, 100, true, cut);
        assert_eq!(at(Some(10)).await.unwrap().cut, CutOutcome::Reached(10));
        assert!(matches!(
            at(Some(4)).await.unwrap().cut,
            CutOutcome::Refused(4, reason) if reason.contains("cannot stop at the recorded end")
        ));
        assert_eq!(at(None).await.unwrap().cut, CutOutcome::None);
    }

    /// The byte budget counts what has been read: a window of lines ends at
    /// it, and a line that fits it exactly is read.
    #[tokio::test]
    async fn the_byte_budget_ends_a_window_and_admits_a_line_that_fits_it_exactly() {
        // Two 5-byte lines use the 10; the empty line after them does not fit.
        let read = read_opened_bytes(b"aaaa\nbbbb\n\n", 0, 100, 10, false, None)
            .await
            .unwrap();
        assert_eq!(read.records, [b"aaaa".to_vec(), b"bbbb".to_vec()]);
        assert_eq!(read.end, 10);
        // One line of exactly the budget.
        let exact = read_opened_bytes(b"abcd\nxyz\n", 0, 100, 5, false, None)
            .await
            .unwrap();
        assert_eq!(exact.records, [b"abcd".to_vec()]);
        let over = read_opened_bytes(b"abcdef\n", 0, 100, 5, false, None)
            .await
            .err()
            .unwrap();
        assert!(over.to_string().contains("exceeds max_bytes=5"), "{over}");
    }

    /// A recorded end the file does not reach is not reached; one at a line
    /// boundary is, and one inside a line is refused.
    #[tokio::test]
    async fn a_recorded_end_is_reached_only_where_the_read_stops_on_it() {
        let at = |cut| read_opened_bytes(b"one\ntwo\n", 0, 100, 1 << 20, false, cut);
        assert_eq!(
            at(Some(100)).await.unwrap().cut,
            CutOutcome::None,
            "the file ends first"
        );
        let to_four = at(Some(4)).await.unwrap();
        assert_eq!(
            (to_four.records.len(), to_four.cut),
            (1, CutOutcome::Reached(4))
        );
        assert_eq!(at(Some(8)).await.unwrap().cut, CutOutcome::Reached(8));
        assert!(matches!(
            at(Some(6)).await.unwrap().cut,
            CutOutcome::Refused(6, _)
        ));
    }

    /// The hook a test sets runs once, right after the first record.
    #[tokio::test]
    async fn the_read_hook_runs_after_the_first_record() {
        let ran = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let flag = ran.clone();
        READ_HOOKS
            .lock()
            .unwrap()
            .get_or_insert_with(HashMap::new)
            .insert(
                "/opened-read-hook".to_owned(),
                Box::new(move || flag.store(true, std::sync::atomic::Ordering::SeqCst)),
            );
        read_opened_bytes_at("/opened-read-hook", b"only\n", 0, 10, 100, false, None)
            .await
            .unwrap();
        assert!(ran.load(std::sync::atomic::Ordering::SeqCst));
    }

    /// The page below a read's start is the page of the file that ends there,
    /// whatever the cursor last fingerprinted: after a rewind into the file
    /// the old tail sits at another offset and is not used.
    #[tokio::test]
    async fn a_rewound_reads_start_marker_fingerprints_the_page_below_its_start() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("app.log").to_string_lossy().into_owned();
        let text: String = (0..120)
            .map(|i| format!("line-{i:04}-{}\n", "x".repeat(89)))
            .collect();
        assert_eq!(text.len(), 12_000);
        std::fs::write(&path, &text).unwrap();
        let mut fs = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, false);
        let mut windows = Vec::new();
        for _ in 0..3 {
            let read = fs
                .read_batch_candidates(&src(&path), 50, 1 << 20, Duration::ZERO)
                .await
                .unwrap();
            windows.push(read[0].clone());
        }
        let second = &windows[1];
        assert_eq!(file_marker(&second.progress_start).1, 5_000);
        fs.replay_from_marker(&second.progress_start).await.unwrap();
        let again = fs
            .read_batch_candidates(&src(&path), 50, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        assert_eq!(file_marker(&again[0].progress_start).1, 5_000);
        assert_eq!(
            again[0].progress_start.tail_fingerprint(),
            ContentFingerprint::of_tail(&text.as_bytes()[..5_000]).as_ref(),
            "the page that ends at the start of the re-read"
        );
        assert_eq!(
            again[0].progress_start.tail_fingerprint(),
            second.progress_start.tail_fingerprint()
        );
    }

    /// A restart seed whose tail is shorter than a page: the first read's
    /// start marker still fingerprints the whole page below the seed's
    /// offset, not the shorter piece the seed carried.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_seeds_short_tail_is_checked_but_not_what_the_start_marker_records() {
        use std::os::unix::fs::MetadataExt;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("app.log").to_string_lossy().into_owned();
        let text: String = (0..20).map(|i| format!("line-{i:04}\n")).collect();
        std::fs::write(&path, &text).unwrap();
        let inode = std::fs::metadata(&path).unwrap().ino();
        let mut fs = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, false);
        fs.seed_committed_from(
            &path,
            100,
            Some(inode),
            Some(200),
            ContentFingerprint::of(text.as_bytes()),
            ContentFingerprint::of(&text.as_bytes()[90..100]),
        );
        let read = fs
            .read_batch_candidates(&src(&path), 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        assert_eq!(lines(&read).len(), 10, "resumed at the seed's offset");
        assert_eq!(
            read[0].progress_start.tail_fingerprint().map(|t| t.len),
            Some(100),
            "the 100 bytes below byte 100, not the 10 the seed carried"
        );
    }

    /// A bound re-read of a file that was truncated is refused: the range
    /// was cut from other content.
    #[tokio::test]
    async fn a_bound_re_read_of_a_truncated_file_is_refused() {
        let f = write_log(&["a1", "a2", "a3"]);
        let path = f.path().to_string_lossy().into_owned();
        let mut fs = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, false);
        let first = fs
            .read_batch_candidates(&src(&path), 10, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        fs.replay_from_marker(&first[0].progress_start)
            .await
            .unwrap();
        let range = ReplayRange {
            start: first[0].progress_start.clone(),
            end: first[0].progress_end.clone(),
        };
        assert_eq!(fs.bound_replays(&[range]), [true]);
        // Truncated in place and rewritten shorter.
        std::fs::write(&path, "zz\n").unwrap();
        let read = fs
            .read_batch_candidates(&src(&path), 10, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        assert_eq!(lines(&read), ["zz"], "the new content is read from byte 0");
        let refused = fs.take_refused_cuts();
        assert_eq!(refused.len(), 1, "{refused:?}");
        assert!(refused[0].reason.contains("replaced"), "{refused:?}");
    }

    /// After a window rebuilt as cut, the read goes on in the same pass with
    /// what is left of the budgets - of records and of bytes - and with none
    /// of them left, it does not.
    #[tokio::test]
    async fn the_read_after_a_cut_uses_only_what_is_left_of_the_budgets() {
        // "a1\na2\na3\n" is 9 bytes, 3 records; b1..b4 follow.
        let read_on = |max_records: usize, max_bytes: usize| async move {
            let mut f = write_log(&["a1", "a2", "a3"]);
            let path = f.path().to_string_lossy().into_owned();
            let mut fs = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, false);
            let first = fs
                .read_batch_candidates(&src(&path), 10, 1 << 20, Duration::ZERO)
                .await
                .unwrap();
            for tag in ["b1", "b2", "b3", "b4"] {
                writeln!(f, "{tag}").unwrap();
            }
            f.flush().unwrap();
            fs.replay_from_marker(&first[0].progress_start)
                .await
                .unwrap();
            let range = ReplayRange {
                start: first[0].progress_start.clone(),
                end: first[0].progress_end.clone(),
            };
            assert_eq!(fs.bound_replays(&[range]), [true]);
            let again = fs
                .read_batch_candidates(&src(&path), max_records, max_bytes, Duration::ZERO)
                .await
                .unwrap();
            lines(&again)
        };
        assert_eq!(
            read_on(100, 1 << 20).await,
            ["a1", "a2", "a3", "b1", "b2", "b3", "b4"],
            "no budget in the way"
        );
        assert_eq!(
            read_on(5, 1 << 20).await,
            ["a1", "a2", "a3", "b1", "b2"],
            "two records are left of five"
        );
        assert_eq!(
            read_on(100, 15).await,
            ["a1", "a2", "a3", "b1", "b2"],
            "six bytes are left of fifteen"
        );
        assert_eq!(
            read_on(100, 9).await,
            ["a1", "a2", "a3"],
            "the window used the whole byte budget"
        );
        assert_eq!(
            read_on(3, 1 << 20).await,
            ["a1", "a2", "a3"],
            "and the whole record budget"
        );
    }

    /// Codex review of #1046: a replayed window's slot is settled at the
    /// bytes up to its cut, and the read on after the cut took nothing from
    /// the pass's byte room, so a pass of many small replayed windows could
    /// read `max_bytes` after each. The reads on take from what the pass's
    /// reads left of the room, and stop when it is used.
    #[tokio::test]
    async fn reads_on_after_cuts_take_from_the_pass_byte_room() {
        // Each file: "a1\na2\na3\n" (9 bytes) replayed as a window, then
        // b1..b4 (12 bytes) after it.
        let mut files = [
            write_log(&["a1", "a2", "a3"]),
            write_log(&["a1", "a2", "a3"]),
        ];
        let paths: Vec<String> = files
            .iter()
            .map(|f| f.path().to_string_lossy().into_owned())
            .collect();
        let sources: Vec<DiscoveredSource> = paths.iter().map(|p| src(p.as_str())).collect();
        let mut fs = FileSource::new(paths.clone(), TelemetryFormat::Raw, false);
        let first = read_pass(&mut fs, &sources, 100).await;
        let mut ranges = Vec::new();
        for (f, outcome) in files.iter_mut().zip(&first.outcomes) {
            let read = &outcome.result.as_ref().unwrap()[0];
            for tag in ["b1", "b2", "b3", "b4"] {
                writeln!(f, "{tag}").unwrap();
            }
            f.flush().unwrap();
            fs.replay_from_marker(&read.progress_start).await.unwrap();
            ranges.push(ReplayRange {
                start: read.progress_start.clone(),
                end: read.progress_end.clone(),
            });
        }
        assert_eq!(fs.bound_replays(&ranges), [true, true]);
        // Room for both windows (each charged its 21 bytes in turn, settled
        // at 9), and 12 bytes after them: one file's b1..b4.
        let room = PassLimit {
            files: 4,
            bytes: 30,
        };
        fs.limit_next_pass(Some(room), Default::default());
        let report = read_pass(&mut fs, &sources, 100).await;
        let lines_of = |i: usize| -> Vec<String> {
            report.outcomes[i]
                .result
                .as_ref()
                .unwrap()
                .iter()
                .flat_map(|r| r.records.iter())
                .map(|r| String::from_utf8_lossy(r).into_owned())
                .collect()
        };
        // 30 bytes of room: both windows, and the bytes after one of them.
        assert_eq!(lines_of(0), ["a1", "a2", "a3", "b1", "b2", "b3", "b4"]);
        assert_eq!(lines_of(1), ["a1", "a2", "a3"], "no room left to read on");
        assert!(
            fs.take_unfinished().contains(&paths[1]),
            "the file to read on"
        );
    }

    /// A pass over a file that has not changed since it was read to its end
    /// does not open it, and says so; a pass that reads it does not.
    #[tokio::test]
    async fn an_unchanged_file_is_counted_as_skipped_and_a_read_one_is_not() {
        let f = write_log(&["a", "b"]);
        let path = f.path().to_string_lossy().into_owned();
        let skipped = "file_cycle_skipped_unchanged";
        let (events, _guard) = Events::capture();
        let mut fs = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, false);
        read_all_one(&mut fs, &path).await;
        assert!(events.levels(skipped).is_empty(), "the first pass reads it");
        read_all_one(&mut fs, &path).await;
        assert_eq!(events.levels(skipped), [tracing::Level::DEBUG]);
    }

    /// The pass's time is booked to what it did: read time to a pass that
    /// produced records, not to an idle one.
    #[tokio::test]
    async fn a_pass_that_read_records_books_its_time_as_productive() {
        let f = write_log(&["a", "b"]);
        let path = f.path().to_string_lossy().into_owned();
        READ_HOOKS
            .lock()
            .unwrap()
            .get_or_insert_with(HashMap::new)
            .insert(
                path.clone(),
                Box::new(|| std::thread::sleep(Duration::from_millis(40))),
            );
        let mut fs = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, false);
        let report = fs
            .read_all_batch_candidates(&[src(&path)], 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        assert!(report.productive_ms >= 40, "{}", report.productive_ms);
        assert_eq!((report.empty_ms, report.failed_ms), (0, 0));
    }

    /// A commit says the file is fully archived and waits for the quiet
    /// period only when there is a quiet period to wait out.
    #[tokio::test]
    async fn a_commit_says_it_is_waiting_only_when_there_is_a_quiet_period() {
        let waiting = "is fully archived; it is deleted once it has stayed unwritten";
        let (events, _guard) = Events::capture();
        for (quiet, said) in [
            (Duration::from_secs(3600), vec![tracing::Level::DEBUG]),
            (Duration::ZERO, vec![]),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("app.log").to_string_lossy().into_owned();
            std::fs::write(&path, "one\ntwo\n").unwrap();
            committed(&path, quiet).await;
            assert_eq!(events.levels(waiting), said, "quiet {quiet:?}");
            events.0.lock().unwrap().clear();
        }
    }

    /// A commit of a batch read before the file was rotated: no delete was
    /// due for it. Said only when the batch had reached the end of its file;
    /// a batch that read part of it was never a delete's to decide.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_stale_commit_says_nothing_of_a_delete_unless_it_reached_its_files_end() {
        let stale_commit = |max_records: usize| async move {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("app.log").to_string_lossy().into_owned();
            std::fs::write(&path, "one\ntwo\nthree\n").unwrap();
            let mut fs = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, true)
                .with_delete_quiet_period(Duration::ZERO);
            let read = fs
                .read_batch_candidates(&src(&path), max_records, 1 << 20, Duration::ZERO)
                .await
                .unwrap();
            // Rotated away, and a new file at the path.
            std::fs::rename(&path, format!("{path}.1")).unwrap();
            std::fs::write(&path, "fresh\n").unwrap();
            fs.commit_progress(&read[0].progress_end).await.unwrap();
            assert_eq!(std::fs::read_to_string(&path).unwrap(), "fresh\n");
            fs.notices
                .iter()
                .any(|n| n.contains("not deleting") && n.contains("for this commit"))
        };
        assert!(
            stale_commit(100).await,
            "it reached the end of its file: the delete that was due is said not to happen"
        );
        assert!(
            !stale_commit(1).await,
            "it read the first line of three: no delete was ever due"
        );
    }

    /// An in-process commit of an earlier window leaves the read head where
    /// the later windows put it: only a recovered commit resets it.
    #[tokio::test]
    async fn committing_an_earlier_window_does_not_move_the_read_head_back() {
        let f = write_log(&["l1", "l2", "l3"]);
        let path = f.path().to_string_lossy().into_owned();
        let mut fs = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, false);
        let mut windows = Vec::new();
        for _ in 0..3 {
            let read = fs
                .read_batch_candidates(&src(&path), 1, 1 << 20, Duration::ZERO)
                .await
                .unwrap();
            windows.push(read[0].clone());
        }
        fs.commit_progress(&windows[0].progress_end).await.unwrap();
        assert_eq!(fs.cursors[&path].committed_byte, 3);
        assert_eq!(fs.cursors[&path].read_byte, 9, "the later windows are read");
        let next = fs
            .read_batch_candidates(&src(&path), 10, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        assert!(lines(&next).is_empty(), "nothing is read twice");
    }

    /// A recovered commit that names an inode but no first page keeps the
    /// first page the seed recorded for that inode.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_recovered_commit_without_a_first_page_keeps_the_seeds() {
        use std::os::unix::fs::MetadataExt;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("app.log").to_string_lossy().into_owned();
        std::fs::write(&path, "one\ntwo\n").unwrap();
        let inode = std::fs::metadata(&path).unwrap().ino();
        let page = ContentFingerprint::of(b"one\ntwo\n");
        let mut fs = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, false);
        fs.seed_committed_from(&path, 8, Some(inode), Some(8), page.clone(), None);
        let marker = ProgressMarker::File {
            path: path.clone(),
            inode: Some(inode),
            start_byte: 0,
            end_byte: 8,
            file_size: 8,
            mtime: String::new(),
            ctime: None,
            prefix_digest: None,
            content_fingerprint: None,
            tail_fingerprint: None,
            born: None,
        };
        fs.commit_progress(&marker).await.unwrap();
        let seen = fs.cursors[&path].seen.as_ref().unwrap();
        assert_eq!(seen.inode, Some(inode));
        assert_eq!(
            seen.pages.content(),
            page,
            "a legacy row names none of its own"
        );
    }

    /// A batch read in a generation the file has left is stale even when the
    /// file has regrown to repeat it byte for byte: only the record of
    /// generations can tell.
    #[tokio::test]
    async fn a_commit_from_before_a_truncation_is_stale_when_the_file_regrows_the_same_bytes() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("app.log").to_string_lossy().into_owned();
        let line = |i: usize| format!("line-{i:04}\n");
        let all: String = (0..12).map(line).collect();
        std::fs::write(&path, &all).unwrap();
        let mut fs = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, false);
        let old = fs
            .read_batch_candidates(&src(&path), 10, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        assert_eq!(old[0].records.len(), 10);
        let old_end = old[0].progress_end.clone();

        // Truncated and rewritten with the first five lines again.
        let five: String = (0..5).map(line).collect();
        std::fs::write(&path, &five).unwrap();
        let second = fs
            .read_batch_candidates(&src(&path), 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        assert_eq!(second[0].records.len(), 5);
        // It regrows to the very bytes it had: by inode, length, first page
        // and the page below the old range's end, the old range is current.
        let rest: String = (5..12).map(line).collect();
        std::fs::OpenOptions::new()
            .append(true)
            .open(&path)
            .unwrap()
            .write_all(rest.as_bytes())
            .unwrap();
        assert_eq!(std::fs::read_to_string(&path).unwrap(), all);
        fs.commit_progress(&old_end).await.unwrap();
        assert_eq!(
            fs.cursors[&path].committed_byte, 0,
            "the range is of the file before the truncation"
        );
        let third = fs
            .read_batch_candidates(&src(&path), 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        assert_eq!(third[0].records.len(), 7, "line 5 onwards: nothing skipped");
    }

    /// A commit whose range ends beyond the file as it is now is not current,
    /// whether or not its marker recorded the page below its end.
    #[tokio::test]
    async fn a_commit_beyond_the_end_of_a_truncated_file_is_not_current_without_a_tail() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("app.log").to_string_lossy().into_owned();
        std::fs::write(&path, "aaa\nbbb\nccc\n").unwrap();
        let mut fs = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, false);
        let read = fs
            .read_batch_candidates(&src(&path), 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        let mut old_end = read[0].progress_end.clone();
        if let ProgressMarker::File {
            tail_fingerprint, ..
        } = &mut old_end
        {
            *tail_fingerprint = None;
        }
        std::fs::write(&path, "zzz\n").unwrap();
        fs.commit_progress(&old_end).await.unwrap();
        assert_eq!(
            fs.cursors[&path].committed_byte, 0,
            "the cursor was carried to a byte that is no longer in the file"
        );
    }

    /// A directory under a delete's hidden name is not a source, and a file
    /// two patterns find is one.
    #[tokio::test]
    async fn leftovers_of_a_delete_are_discovered_once_and_only_when_they_are_files() {
        let dir = tempfile::tempdir().unwrap();
        let by_ext = dir.path().join("*.log").to_string_lossy().into_owned();
        let by_name = dir.path().join("app*").to_string_lossy().into_owned();
        std::fs::write(dir.path().join("app.log"), "x\n").unwrap();
        std::fs::write(dir.path().join(".vtop-delete.1.1"), "left\n").unwrap();
        std::fs::create_dir(dir.path().join(".vtop-delete.2.2")).unwrap();
        let fs = FileSource::new(vec![by_ext, by_name], TelemetryFormat::Raw, true);
        let found = fs.discover_sources().await.unwrap();
        let mut names: Vec<String> = found
            .iter()
            .map(|s| {
                Path::new(&s.source_name)
                    .file_name()
                    .unwrap()
                    .to_string_lossy()
                    .into_owned()
            })
            .collect();
        names.sort();
        assert_eq!(names, [".vtop-delete.1.1", "app.log"], "{found:?}");
    }

    // ---- a delete that finds something else at the path --------------------

    /// A committed file whose delete is due, with `path` then changed by
    /// `swap`: the job the next pass would run.
    #[cfg(unix)]
    async fn due_after(path: &str, swap: impl FnOnce()) -> DeleteJob {
        let quiet = Duration::from_millis(20);
        let mut fs = committed(path, quiet).await;
        swap();
        std::thread::sleep(quiet * 2);
        fs.due_delete(path).expect("the delete is due")
    }

    /// Two names of one file, due in one pass, and another file: one of the two
    /// takes its lease through a descriptor of its own.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_descriptor_is_lent_to_one_delete_of_its_file() {
        let dir = tempfile::tempdir().unwrap();
        let mut due = Vec::new();
        for name in ["a", "b", "c"] {
            let path = dir.path().join(name).to_string_lossy().into_owned();
            if name == "b" {
                std::fs::hard_link(dir.path().join("a"), &path).unwrap();
            } else {
                std::fs::write(&path, "one\n").unwrap();
            }
            let mut job = due_after(&path, || ()).await;
            job.held = Some(std::fs::File::open(&path).unwrap());
            due.push((0, job));
        }
        FileSource::lend_once(&mut due);
        let lent: Vec<bool> = due.iter().map(|(_, job)| job.held.is_some()).collect();
        assert_eq!(lent, [true, false, true]);
    }

    /// A chain that is not at the end of a read says nothing of that read.
    #[test]
    fn a_digest_is_recorded_only_where_the_chain_stands() {
        let mut chain = PrefixChain::new();
        chain.update(b"one\n");
        let state = PrefixState::Hashed(chain);
        for (end, recorded) in [(3, false), (4, true), (5, false)] {
            let digest = PrefixState::digest_at(Some(&state), end);
            assert_eq!(digest.is_some(), recorded, "{end}");
        }
    }

    /// A cursor that has read nothing itself knows its file by what the last
    /// commit confirmed: of this very file, and up to the committed point.
    #[test]
    fn a_departed_file_is_known_only_by_a_commit_of_that_file() {
        let text = b"one\ntwo\n";
        let known = |inode, end: u64| {
            let tail = continuity::Tail {
                end,
                fingerprint: ContentFingerprint::of_tail(&text[..end as usize]).unwrap(),
            };
            let content = ContentFingerprint::of(text);
            let cursor = FileCursor {
                committed_byte: 8,
                seen: Some(FileIdentity {
                    inode: Some(7),
                    file_size: 8,
                    mtime: None,
                    ctime: None,
                    pages: continuity::Pages::default(),
                }),
                confirmed_for: continuity::ConfirmedFile::of(
                    Some(inode),
                    content.as_ref(),
                    Some(tail),
                ),
                ..Default::default()
            };
            Departed::of_cursor("/app.log", &cursor).is_some()
        };
        assert!(known(7, 8));
        assert!(!known(8, 8), "another file was confirmed");
        assert!(!known(7, 4), "nothing is known at the committed point");
    }

    /// A commit can go past what the cursor's last read saw, as recovery's does.
    /// The page that the read ended at then does not reach the committed point.
    #[test]
    fn a_departed_file_is_known_by_a_page_at_its_committed_point() {
        let text = b"one\ntwo\n";
        let pages = |end: u64| {
            let tail =
                continuity::Tail::at(end, ContentFingerprint::of_tail(&text[..end as usize]));
            continuity::Pages::new(ContentFingerprint::of(text).as_ref(), tail.as_ref())
        };
        let cursor = FileCursor {
            committed_byte: 8,
            seen: Some(FileIdentity {
                inode: Some(7),
                file_size: 8,
                mtime: None,
                ctime: None,
                pages: pages(4),
            }),
            confirmed_for: continuity::ConfirmedFile::of(
                Some(7),
                pages(8).content().as_ref(),
                pages(8).tail(),
            ),
            ..Default::default()
        };
        let known = Departed::of_cursor("/app.log", &cursor).unwrap();
        assert_eq!((known.committed, known.tail.end), (8, 8));
    }

    /// What the job is, as a delete of the path meets it: the link a writer
    /// swapped in is not unlinked in the file's place.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_delete_finding_a_symbolic_link_keeps_it() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("app.log").to_string_lossy().into_owned();
        std::fs::write(&path, "one\ntwo\n").unwrap();
        let moved = format!("{path}.1");
        let job = due_after(&path, || {
            std::fs::rename(&path, &moved).unwrap();
            std::os::unix::fs::symlink(&moved, &path).unwrap();
        })
        .await;
        assert!(matches!(
            job.run().came_to,
            DeleteAttempt::Kept(Kept::Symlink)
        ));
        assert!(std::fs::symlink_metadata(&path)
            .unwrap()
            .file_type()
            .is_symlink());
    }

    /// A FIFO at the path is never opened: an open waits for a writer and
    /// would hold a thread for as long as none comes.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_delete_finding_a_fifo_never_opens_it() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("app.log").to_string_lossy().into_owned();
        std::fs::write(&path, "one\ntwo\n").unwrap();
        let job = due_after(&path, || {
            std::fs::remove_file(&path).unwrap();
            crate::make_fifo(Path::new(&path));
        })
        .await;
        let (done, result) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let _ = done.send(job.run().came_to);
        });
        match result.recv_timeout(Duration::from_secs(10)) {
            Ok(attempt) => assert!(
                matches!(attempt, DeleteAttempt::Kept(Kept::OtherFile { .. })),
                "kept as another file"
            ),
            Err(_) => {
                // Let the open that is waiting go, so the run can end.
                let _ = std::fs::OpenOptions::new().write(true).open(&path);
                panic!("the delete opened a FIFO and waited for a writer");
            }
        }
    }

    /// A path that cannot be examined for a reason other than being gone is
    /// a failure to try again; a path that is gone is not.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_delete_that_cannot_examine_the_path_fails_and_one_that_finds_nothing_does_not() {
        let dir = tempfile::tempdir().unwrap();
        let sub = dir.path().join("sub");
        std::fs::create_dir(&sub).unwrap();
        let path = sub.join("app.log").to_string_lossy().into_owned();
        std::fs::write(&path, "one\ntwo\n").unwrap();
        // A file where the directory was: the path cannot be looked up.
        let job = due_after(&path, || {
            std::fs::remove_dir_all(&sub).unwrap();
            std::fs::write(&sub, "not a directory").unwrap();
        })
        .await;
        match job.run().came_to {
            DeleteAttempt::Failed { what, .. } => {
                assert!(what.contains("could not be examined"), "{what}")
            }
            other => panic!("expected a failure to retry, got {}", describe(&other)),
        }

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("app.log").to_string_lossy().into_owned();
        std::fs::write(&path, "one\ntwo\n").unwrap();
        let job = due_after(&path, || std::fs::remove_file(&path).unwrap()).await;
        assert!(matches!(job.run().came_to, DeleteAttempt::Kept(Kept::Gone)));
    }

    #[cfg(unix)]
    fn describe(attempt: &DeleteAttempt) -> &'static str {
        match attempt {
            DeleteAttempt::Deleted { .. } => "deleted",
            DeleteAttempt::Kept(_) => "kept",
            DeleteAttempt::Open { .. } => "open",
            DeleteAttempt::Refused(_) => "refused",
            DeleteAttempt::Stuck(_) => "stuck",
            DeleteAttempt::Failed { .. } => "failed",
            DeleteAttempt::Unreadable { .. } => "unreadable",
            DeleteAttempt::Touched => "touched",
            DeleteAttempt::Comparing => "comparing",
        }
    }

    /// A file a process holds open is kept every pass, and said so once at
    /// info and then at debug: a pass a minute for a writer that never closes
    /// is not a line a minute.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn a_file_held_open_is_said_so_once_and_then_quietly() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("app.log").to_string_lossy().into_owned();
        let mut writer = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&path)
            .unwrap();
        writer.write_all(b"one\ntwo\n").unwrap();
        let (events, _guard) = Events::capture();
        let mut fs = committed_with_writer(&path).await;
        for _ in 0..2 {
            pass_after(&mut fs, &path, Duration::ZERO).await;
        }
        writer.write_all(b"three\n").unwrap();
        let open = "it is open elsewhere";
        assert_eq!(
            events.levels(open),
            [
                tracing::Level::INFO,
                tracing::Level::DEBUG,
                tracing::Level::DEBUG
            ],
            "the commit's own attempt, then two passes"
        );
    }

    #[cfg(target_os = "linux")]
    async fn committed_with_writer(path: &str) -> FileSource {
        let mut fs = FileSource::new(vec![path.to_owned()], TelemetryFormat::Raw, true)
            .with_delete_quiet_period(Duration::ZERO);
        let read = fs
            .read_batch_candidates(&src(path), 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        fs.commit_progress(&read[0].progress_end).await.unwrap();
        fs
    }

    // ---- moving a file aside ------------------------------------------------

    #[cfg(unix)]
    #[test]
    fn a_rename_that_may_not_replace_refuses_a_name_that_is_taken() {
        let dir = tempfile::tempdir().unwrap();
        let (from, to) = (dir.path().join("from"), dir.path().join("to"));
        std::fs::write(&from, "from").unwrap();
        std::fs::write(&to, "to").unwrap();
        for rename in [rename_noreplace, rename_unless_exists] {
            let error = rename(&from, &to).unwrap_err();
            assert_eq!(error.kind(), std::io::ErrorKind::AlreadyExists);
            assert_eq!(std::fs::read_to_string(&to).unwrap(), "to");
            assert_eq!(std::fs::read_to_string(&from).unwrap(), "from");
        }
        std::fs::remove_file(&to).unwrap();
        rename_unless_exists(&from, &to).unwrap();
        assert_eq!(std::fs::read_to_string(&to).unwrap(), "from");
        assert!(!from.exists());
        std::fs::rename(&to, &from).unwrap();
        rename_noreplace(&from, &to).unwrap();
        assert_eq!(std::fs::read_to_string(&to).unwrap(), "from");
        assert!(!from.exists());
    }

    /// Only the errors that mean "this filesystem has no no-replace rename"
    /// fall back to the check-then-rename; a rename that failed for its own
    /// reason is that reason.
    #[cfg(any(target_os = "linux", target_os = "android", target_vendor = "apple"))]
    #[test]
    fn only_a_missing_noreplace_falls_back_to_a_check_then_rename() {
        use rustix::io::Errno;
        for lacking in [Errno::INVAL, Errno::NOSYS, Errno::NOTSUP] {
            assert!(lacks_noreplace(lacking), "{lacking:?}");
        }
        for failed in [
            Errno::NOENT,
            Errno::EXIST,
            Errno::ACCESS,
            Errno::XDEV,
            Errno::PERM,
        ] {
            assert!(!lacks_noreplace(failed), "{failed:?}");
        }
        let missing = rename_noreplace(Path::new("/no/such/file"), Path::new("/no/such/to"));
        assert_eq!(missing.unwrap_err().kind(), std::io::ErrorKind::NotFound);
    }

    // ---- replaying, and where a replay stands -------------------------------

    fn marker_sized(
        path: &str,
        start: u64,
        end: u64,
        file_size: u64,
        inode: Option<u64>,
    ) -> ProgressMarker {
        ProgressMarker::File {
            path: path.to_owned(),
            inode,
            start_byte: start,
            end_byte: end,
            file_size,
            mtime: String::new(),
            ctime: None,
            prefix_digest: None,
            content_fingerprint: None,
            tail_fingerprint: None,
            born: None,
        }
    }

    fn marker_at(path: &str, start: u64, end: u64, inode: Option<u64>) -> ProgressMarker {
        marker_sized(path, start, end, end, inode)
    }

    /// A range that starts past the end of the file is refused; one that
    /// starts exactly at its end is a range of nothing, and is not.
    #[tokio::test]
    async fn a_range_is_replayed_from_the_end_of_the_file_but_not_from_beyond_it() {
        let f = write_log(&["one"]); // 4 bytes
        let path = f.path().to_string_lossy().into_owned();
        let mut fs = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, false);
        // The range's own length is no longer than the file: only its start
        // is under test.
        let beyond = marker_sized(&path, 5, 5, 0, None);
        let error = fs.replay_from_marker(&beyond).await.unwrap_err();
        assert!(error.to_string().contains("truncated"), "{error}");
        let at_end = marker_sized(&path, 4, 4, 0, None);
        fs.replay_from_marker(&at_end).await.unwrap();
        assert_eq!(fs.cursors[&path].read_byte, 4);
    }

    /// Where a rotated file's re-read stands answers only for a marker of
    /// that file at that path.
    #[cfg(unix)]
    #[test]
    fn a_re_read_position_is_answered_only_for_the_path_and_inode_it_belongs_to() {
        let dir = tempfile::tempdir().unwrap();
        let mut fs = FileSource::new(vec![], TelemetryFormat::Raw, false);
        let mut push = |path: &str, name: &str, inode: Option<u64>, read_byte: u64| {
            let mut held = held_on(dir.path(), name, 8, 0);
            if let Some(inode) = inode {
                held.inode = inode;
            }
            let replay = Replay {
                read_byte,
                drained: false,
            };
            fs.rotated.push(RotatedFile::new(path, held, Some(replay)));
        };
        // The inode asked for, under another path; another inode, under the
        // path asked for.
        push("/other", "elsewhere", Some(1001), 7);
        push("/a", "earlier", Some(1002), 5);
        push("/a", "right", None, 3);
        let right = fs.rotated[2].held.inode;
        assert_eq!(
            fs.read_position(&marker_at("/a", 0, 8, Some(1001))),
            None,
            "/other is another path"
        );
        assert_eq!(
            fs.read_position(&marker_at("/a", 0, 8, Some(right))),
            Some(3)
        );
    }

    /// A rewind's record of the file it rewound is valid only while the read
    /// head is where the rewind put it: a later read supersedes it.
    #[tokio::test]
    async fn a_stale_rewind_record_does_not_decide_which_file_the_cursor_is_in() {
        let mut fs = FileSource::new(vec![], TelemetryFormat::Raw, false);
        fs.cursors.insert(
            "/a".to_owned(),
            FileCursor {
                read_byte: 9,
                rare: Some(Box::new(Rare {
                    rewound_for: Some((41, 5)),
                    ..Rare::default()
                })),
                seen: Some(FileIdentity {
                    inode: Some(42),
                    file_size: 9,
                    mtime: None,
                    ctime: None,
                    pages: continuity::Pages::default(),
                }),
                ..FileCursor::default()
            },
        );
        assert_eq!(
            fs.read_position(&marker_at("/a", 0, 9, Some(42))),
            Some(9),
            "the cursor read the file since: it is the file it saw"
        );
        assert_eq!(
            fs.read_position(&marker_at("/a", 0, 9, Some(41))),
            None,
            "the rewind of file 41 is over"
        );
        // While the head is where the rewind left it, the rewound file counts.
        fs.cursors.get_mut("/a").unwrap().read_byte = 5;
        assert_eq!(fs.read_position(&marker_at("/a", 0, 5, Some(41))), Some(5));
    }

    /// The first range of a file was handed back, so the cursor was put back to
    /// byte 0. Then the path has a new file, which is read from byte 0 too: that
    /// is not the old one's range.
    #[test]
    fn a_rewind_does_not_speak_for_the_next_file_at_the_path() {
        let seen = |inode| FileIdentity {
            inode: Some(inode),
            file_size: 9,
            mtime: None,
            ctime: None,
            pages: continuity::Pages::default(),
        };
        let why = Discontinuity::Rotated { from: 41, to: 42 };
        for the_read_fails in [false, true] {
            let mut fs = FileSource::new(vec![], TelemetryFormat::Raw, false);
            let mut cursor = FileCursor {
                seen: Some(seen(41)),
                ..FileCursor::default()
            };
            cursor.set_rewound_for(Some((41, 0)));
            fs.cursors.insert("/a".to_owned(), cursor);
            let of = |inode| marker_at("/a", 0, 0, Some(inode));
            assert_eq!(fs.read_position(&of(41)), Some(0), "the control");
            if the_read_fails {
                let failed = SliceError {
                    error: VtopError::Source("the read failed".into()),
                    restart: Some(Box::new((why, seen(42)))),
                };
                fs.apply_failed_read("/a", failed);
            } else {
                fs.start_on("/a", why, seen(42));
            }
            assert_eq!(fs.read_position(&of(41)), None, "{the_read_fails}");
            assert_eq!(fs.read_position(&of(42)), Some(0), "{the_read_fails}");
        }
    }

    /// Which replays are bound to the end of the window that failed: a range
    /// of the same path with something in it.
    #[test]
    fn only_a_range_with_bytes_in_one_path_is_bound_and_the_bounds_are_limited() {
        let mut fs = FileSource::new(vec![], TelemetryFormat::Raw, false);
        let range = |start: ProgressMarker, end: ProgressMarker| ReplayRange { start, end };
        let ranges = [
            range(marker_at("/a", 4, 4, None), marker_at("/a", 4, 4, None)),
            range(marker_at("/a", 6, 6, None), marker_at("/a", 6, 4, None)),
            range(marker_at("/a", 0, 0, None), marker_at("/b", 0, 9, None)),
            range(marker_at("/a", 0, 0, None), marker_at("/a", 0, 9, None)),
        ];
        assert_eq!(fs.bound_replays(&ranges), [false, false, false, true]);

        let many: Vec<ReplayRange> = (1..=MAX_CUTS_PER_PATH as u64 + 5)
            .map(|end| range(marker_at("/c", 0, 0, None), marker_at("/c", 0, end, None)))
            .collect();
        assert!(fs.bound_replays(&many).iter().all(|bound| *bound));
        assert_eq!(
            fs.cuts["/c"].len(),
            MAX_CUTS_PER_PATH,
            "the oldest are dropped"
        );
        assert!(!fs.cuts["/c"].contains_key(&1));
        assert!(fs.cuts["/c"].contains_key(&(MAX_CUTS_PER_PATH as u64 + 5)));
    }

    /// Reading an earlier window again does not lower how far the held
    /// descriptor's file has been read: ranges handed out beyond it are still
    /// outstanding.
    #[cfg(unix)]
    #[tokio::test]
    async fn re_reading_an_earlier_window_keeps_the_furthest_read_end_of_the_held_file() {
        let f = write_log(&["l1", "l2", "l3"]);
        let path = f.path().to_string_lossy().into_owned();
        let mut fs = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, false);
        let mut windows = Vec::new();
        for _ in 0..2 {
            let read = fs
                .read_batch_candidates(&src(&path), 1, 1 << 20, Duration::ZERO)
                .await
                .unwrap();
            windows.push(read[0].clone());
        }
        assert_eq!(fs.held[&path].read_end, 6);
        fs.replay_from_marker(&windows[0].progress_start)
            .await
            .unwrap();
        let again = fs
            .read_batch_candidates(&src(&path), 1, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        assert_eq!(lines(&again), ["l1"]);
        assert_eq!(fs.held[&path].read_end, 6, "the second window is still out");
    }

    /// A restart arms the delete with the page below the committed end the
    /// seed carried, so the delete checks it too.
    #[cfg(unix)]
    #[tokio::test]
    async fn an_armed_delete_carries_the_tail_the_seed_recorded() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("app.log").to_string_lossy().into_owned();
        std::fs::write(&path, "one\ntwo\n").unwrap();
        let row = archived_row(&path).await;
        assert!(row.tail.is_some());
        let mut fs = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, true);
        fs.seed_committed_from(
            &path,
            row.end,
            row.inode,
            Some(row.size),
            row.content.clone(),
            row.tail.clone(),
        );
        fs.arm_delete_from_seed(&path, Some(&row.mtime), row.ctime.as_deref());
        let candidate = fs.cursors[&path].delete_candidate().unwrap();
        assert_eq!(
            candidate.pages.tail(),
            continuity::Tail::at(row.end, row.tail.clone())
        );
        assert_eq!(candidate.end_byte, row.end);
        assert_eq!(candidate.pages.content(), row.content);
    }

    /// A commit arms it with both pages of its marker, for the check the
    /// delete makes when the quiet period is over.
    #[tokio::test]
    async fn a_delete_armed_by_a_commit_carries_both_pages_of_its_marker() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("app.log").to_string_lossy().into_owned();
        // Longer than a page, so that the first and the last are not the same.
        std::fs::write(&path, header() + &body("old", 0..50)).unwrap();
        let mut fs = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, true)
            .with_delete_quiet_period(Duration::from_secs(3600));
        let read = fs
            .read_batch_candidates(&src(&path), 1_000, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        fs.commit_progress(&read[0].progress_end).await.unwrap();
        let ProgressMarker::File {
            end_byte,
            content_fingerprint: Some(first),
            tail_fingerprint: Some(last),
            ..
        } = &read[0].progress_end
        else {
            panic!("a marker with both pages: {:?}", read[0].progress_end);
        };
        assert_ne!(first, last);
        let candidate = fs.cursors[&path].delete_candidate().unwrap();
        assert_eq!(candidate.pages.content().as_ref(), Some(first));
        assert_eq!(
            candidate.pages.tail(),
            continuity::Tail::at(*end_byte, Some(last.clone()))
        );
    }

    /// A path whose file cannot be opened - for a reason other than being
    /// gone - is a failure to try again, not a file that is gone.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_delete_that_cannot_open_the_file_fails_and_does_not_call_it_gone() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("app.log").to_string_lossy().into_owned();
        std::fs::write(&path, "one\ntwo\n").unwrap();
        let job = due_after(&path, || {
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o000)).unwrap();
        })
        .await;
        if std::fs::File::open(&path).is_ok() {
            // The superuser opens anything: there is no such failure to see.
            return;
        }
        match job.run().came_to {
            DeleteAttempt::Failed { what, .. } => {
                assert!(what.contains("could not be opened"), "{what}")
            }
            other => panic!("expected a failure to retry, got {}", describe(&other)),
        }
    }

    // ---- a file rotated by rename while the engine was stopped (#748) ----

    /// The length and the ctime that a batch saw its file with.
    #[cfg(unix)]
    type Seen = (Option<u64>, Option<DateTime<Utc>>);

    /// `path` read to its end by a source of its own, as a run before a stop
    /// reads it, and the row recovery reads back for it: the newest
    /// committed range of that file at that path, and the length and the ctime
    /// it saw.
    #[cfg(unix)]
    async fn committed_row(path: &str) -> (ArchivedEnd, Seen) {
        let mut fs = FileSource::new(vec![path.to_string()], TelemetryFormat::Raw, false);
        let read = read_one(&mut fs, path).await;
        let ProgressMarker::File {
            inode,
            end_byte,
            file_size,
            content_fingerprint,
            tail_fingerprint,
            ctime,
            ..
        } = &read.last().expect("a read").progress_end
        else {
            panic!("a file marker");
        };
        let row = ArchivedEnd {
            inode: *inode,
            end_byte: *end_byte,
            content: content_fingerprint.clone(),
            tail: tail_fingerprint.clone(),
        };
        assert!(row.content.is_some() && row.tail.is_some(), "{row:?}");
        let ctime = recorded_ctime(ctime.as_deref().expect("a ctime"));
        assert!(ctime.is_some());
        (row, (Some(*file_size), ctime))
    }

    /// What the source holds of every path, to compare two of them by.
    #[cfg(unix)]
    fn cursors_text(fs: &FileSource) -> std::collections::BTreeMap<&str, String> {
        fs.cursors
            .iter()
            .map(|(path, cursor)| (path.as_str(), format!("{cursor:?}")))
            .collect()
    }

    /// The rows of `committed` that a restart keeps, and what it asked for
    /// (#736).
    #[cfg(unix)]
    fn picked(
        fs: &FileSource,
        committed: &[CommittedFile],
    ) -> Option<(Vec<CommittedFile>, WantedRows)> {
        let mut wanted = fs.wanted_rows()?;
        wanted.keep(committed.iter().cloned());
        Some((wanted.kept.clone(), wanted))
    }

    /// A restart over `pattern`: every path's own seed from `rows` (one
    /// file per path here), as the engine's seed gives it, then the
    /// recognition the engine runs after it. Recognised from the rows a
    /// restart keeps, which must come to the same as every row (#736).
    #[cfg(unix)]
    fn restart_over(
        pattern: &str,
        rows: &[(String, ArchivedEnd, Seen)],
        delete_after_commit: bool,
    ) -> (FileSource, Vec<Recognised>) {
        let seeded = || {
            let mut fs = FileSource::new(
                vec![pattern.to_string()],
                TelemetryFormat::Raw,
                delete_after_commit,
            );
            for (path, row, (size, ctime)) in rows {
                fs.seed_committed_from(
                    path,
                    row.end_byte,
                    row.inode,
                    *size,
                    row.content.clone(),
                    row.tail.clone(),
                );
                fs.seed_ctime(path, *ctime);
            }
            fs
        };
        let committed: Vec<CommittedFile> = rows
            .iter()
            .map(|(path, archived, (size, ctime))| CommittedFile {
                path: path.clone(),
                archived: archived.clone(),
                observed_size: *size,
                prefix: None,
                ctime: *ctime,
            })
            .collect();
        let mut fs = seeded();
        let recognised = picked(&fs, &committed).map_or_else(Vec::new, |(rows, wanted)| {
            fs.recognise_rotated(&rows, &wanted).unwrap()
        });
        let mut whole = seeded();
        let from_every_row = whole.recognise_rotated(&committed, &WantedRows::every(None));
        assert_eq!(Some(&recognised), from_every_row.as_ref());
        assert_eq!(cursors_text(&fs), cursors_text(&whole));
        (fs, recognised)
    }

    /// The lines one read pass of `path` returns.
    #[cfg(unix)]
    async fn lines_of(fs: &mut FileSource, path: &str) -> Vec<String> {
        read_one(fs, path)
            .await
            .iter()
            .flat_map(|read| read.records.iter())
            .map(|record| String::from_utf8(record.clone()).unwrap())
            .collect()
    }

    #[cfg(unix)]
    fn append_to(path: &str, text: &str) {
        std::fs::OpenOptions::new()
            .append(true)
            .open(path)
            .unwrap()
            .write_all(text.as_bytes())
            .unwrap();
    }

    /// #748: `app.log` is archived to byte 8, gets one more line, and is
    /// renamed to `app.log.1` while the engine is stopped; a new `app.log`
    /// is started. The restart resumes `app.log.1` at byte 8, so each line
    /// is archived once: `one` and `two` before the stop, `three` and
    /// `fresh` after it. Before, `app.log.1` was read from byte 0.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_file_renamed_while_stopped_is_resumed_at_its_committed_end() {
        let dir = tempfile::tempdir().unwrap();
        let p = |name: &str| dir.path().join(name).to_string_lossy().into_owned();
        let (at, rotated) = (p("app.log"), p("app.log.1"));
        std::fs::write(&at, "one\ntwo\n").unwrap();
        let (row, size) = committed_row(&at).await;
        assert_eq!(row.end_byte, 8);
        append_to(&at, "three\n");
        std::fs::rename(&at, &rotated).unwrap();
        std::fs::write(&at, "fresh\n").unwrap();

        let (mut fs, recognised) = restart_over(&p("app.log*"), &[(at.clone(), row, size)], false);
        assert_eq!(
            recognised,
            vec![Recognised {
                path: rotated.clone(),
                from_path: at.clone(),
                end_byte: 8,
            }]
        );
        assert_eq!(
            lines_of(&mut fs, &rotated).await,
            vec!["three"],
            "the rotated file resumes at the end of what was archived of it"
        );
        assert_eq!(
            lines_of(&mut fs, &at).await,
            vec!["fresh"],
            "the new file at the path is read from byte 0"
        );
    }

    /// #748: a rotated file archived to its end reads nothing more.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_fully_archived_rotated_file_reads_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let p = |name: &str| dir.path().join(name).to_string_lossy().into_owned();
        let (at, rotated) = (p("app.log"), p("app.log.1"));
        std::fs::write(&at, "one\ntwo\n").unwrap();
        let (row, size) = committed_row(&at).await;
        std::fs::rename(&at, &rotated).unwrap();
        std::fs::write(&at, "fresh\n").unwrap();

        let (mut fs, recognised) = restart_over(&p("app.log*"), &[(at.clone(), row, size)], false);
        assert_eq!(recognised.len(), 1, "{recognised:?}");
        assert_eq!(lines_of(&mut fs, &rotated).await, Vec::<String>::new());
    }

    /// #748, the limit: a `copytruncate` while the engine is stopped leaves
    /// a copy with a new inode, which nothing can prove to be the archived
    /// file. The copy is read from byte 0: its archived lines again, a
    /// duplicate, never a skip.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_copied_and_truncated_file_is_read_from_the_start() {
        let dir = tempfile::tempdir().unwrap();
        let p = |name: &str| dir.path().join(name).to_string_lossy().into_owned();
        let (at, copy) = (p("app.log"), p("app.log.1"));
        std::fs::write(&at, "one\ntwo\n").unwrap();
        let (row, size) = committed_row(&at).await;
        append_to(&at, "three\n");
        std::fs::copy(&at, &copy).unwrap();
        std::fs::OpenOptions::new()
            .write(true)
            .open(&at)
            .unwrap()
            .set_len(0)
            .unwrap();
        append_to(&at, "fresh\n");

        let (mut fs, recognised) = restart_over(&p("app.log*"), &[(at.clone(), row, size)], false);
        assert!(recognised.is_empty(), "{recognised:?}");
        assert_eq!(lines_of(&mut fs, &copy).await, vec!["one", "two", "three"]);
        assert_eq!(lines_of(&mut fs, &at).await, vec!["fresh"]);
    }

    /// One case of the test below: the first test's setup, with the row or
    /// the rotated file `change`d before the restart.
    #[cfg(unix)]
    async fn an_unproven_rotation(what: &str, change: impl FnOnce(&mut ArchivedEnd, &str)) {
        let dir = tempfile::tempdir().unwrap();
        let p = |name: &str| dir.path().join(name).to_string_lossy().into_owned();
        let (at, rotated) = (p("app.log"), p("app.log.1"));
        std::fs::write(&at, "one\ntwo\n").unwrap();
        let (mut row, size) = committed_row(&at).await;
        append_to(&at, "three\n");
        std::fs::rename(&at, &rotated).unwrap();
        std::fs::write(&at, "fresh\n").unwrap();
        change(&mut row, rotated.as_str());
        let all: Vec<String> = std::fs::read_to_string(&rotated)
            .unwrap()
            .lines()
            .map(str::to_string)
            .collect();

        let (mut fs, recognised) = restart_over(&p("app.log*"), &[(at.clone(), row, size)], false);
        assert!(recognised.is_empty(), "{what}: {recognised:?}");
        assert_eq!(
            lines_of(&mut fs, &rotated).await,
            all,
            "{what}: read from byte 0"
        );
    }

    /// #748: a rotated file is resumed only on positive identity. A row of
    /// its inode whose first page, or page ending at its end, is not the
    /// file's, a file shorter than the row's end, and a row without an
    /// inode or either fingerprint prove nothing: the file is read from
    /// byte 0, as before.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_file_the_ledger_cannot_prove_is_read_from_the_start() {
        an_unproven_rotation("another first page", |row, _| {
            row.content = ContentFingerprint::of(b"NOPE\n");
        })
        .await;
        an_unproven_rotation("another page below the end", |row, _| {
            row.tail = ContentFingerprint::of_tail(b"NOPE\n");
        })
        .await;
        an_unproven_rotation("shorter than the end", |_, rotated| {
            std::fs::OpenOptions::new()
                .write(true)
                .open(rotated)
                .unwrap()
                .set_len(4)
                .unwrap();
        })
        .await;
        an_unproven_rotation("no page below the end", |row, _| row.tail = None).await;
        an_unproven_rotation("no first page", |row, _| row.content = None).await;
        an_unproven_rotation("no inode", |row, _| row.inode = None).await;
        an_unproven_rotation("ending at byte 0", |row, _| row.end_byte = 0).await;
    }

    /// #748, ruling #378 unchanged: a hard link beside a file whose own path
    /// still names it is an alias, not a rotation, and is archived as a
    /// source of its own from byte 0.
    #[cfg(unix)]
    #[tokio::test]
    async fn an_alias_that_still_names_the_file_is_not_recognised() {
        let dir = tempfile::tempdir().unwrap();
        let p = |name: &str| dir.path().join(name).to_string_lossy().into_owned();
        let (at, link) = (p("app.log"), p("app.log.1"));
        std::fs::write(&at, "one\ntwo\n").unwrap();
        let (row, size) = committed_row(&at).await;
        append_to(&at, "three\n");
        std::fs::hard_link(&at, &link).unwrap();

        let (mut fs, recognised) = restart_over(&p("app.log*"), &[(at.clone(), row, size)], false);
        assert!(recognised.is_empty(), "{recognised:?}");
        assert_eq!(lines_of(&mut fs, &link).await, vec!["one", "two", "three"]);
        assert_eq!(lines_of(&mut fs, &at).await, vec!["three"]);
    }

    /// Review of #977, ruling #378: a file renamed away while the engine was
    /// stopped and matched under two new paths (the rename and a hard link
    /// made beside it) is resumed under neither, at startup or by the first
    /// read of either. One of them is an alias, a source of its own read
    /// from byte 0, and which one cannot be told.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_file_matched_under_two_new_paths_is_resumed_under_neither() {
        let dir = tempfile::tempdir().unwrap();
        let p = |name: &str| dir.path().join(name).to_string_lossy().into_owned();
        let (at, rotated, link) = (p("app.log"), p("app.log.1"), p("app.log.link"));
        std::fs::write(&at, "one\ntwo\n").unwrap();
        let (row, size) = committed_row(&at).await;
        append_to(&at, "three\n");
        std::fs::rename(&at, &rotated).unwrap();
        std::fs::hard_link(&rotated, &link).unwrap();
        std::fs::write(&at, "fresh\n").unwrap();

        let (mut fs, recognised) = restart_over(&p("app.log*"), &[(at.clone(), row, size)], false);
        assert!(recognised.is_empty(), "{recognised:?}");
        assert!(
            !fs.cursors.contains_key(&link),
            "app.log.link is not seeded"
        );
        // Nor does the first read of either resume it from `app.log`'s seed.
        for path in [&rotated, &link] {
            assert_eq!(
                lines_of(&mut fs, path).await,
                vec!["one", "two", "three"],
                "{path}"
            );
        }
    }

    /// #748: with `delete_after_commit` nothing is recognised. A recognised
    /// file already archived to its end would never be read, so never
    /// committed, so never deleted; it is read again and then deleted, as
    /// before.
    #[cfg(unix)]
    #[tokio::test]
    async fn with_delete_after_commit_nothing_is_recognised() {
        let dir = tempfile::tempdir().unwrap();
        let p = |name: &str| dir.path().join(name).to_string_lossy().into_owned();
        let (at, rotated) = (p("app.log"), p("app.log.1"));
        std::fs::write(&at, "one\ntwo\n").unwrap();
        let (row, size) = committed_row(&at).await;
        append_to(&at, "three\n");
        std::fs::rename(&at, &rotated).unwrap();
        std::fs::write(&at, "fresh\n").unwrap();

        let (mut fs, recognised) = restart_over(&p("app.log*"), &[(at.clone(), row, size)], true);
        assert!(recognised.is_empty(), "{recognised:?}");
        assert_eq!(
            lines_of(&mut fs, &rotated).await,
            vec!["one", "two", "three"]
        );
    }

    /// #748: a path whose own seed names the file it holds keeps that seed,
    /// even when a row of another path (gone) also proves the file at a
    /// lower end: recognition runs after the per-path seed and never
    /// overrides it.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_path_whose_own_seed_names_the_file_is_untouched() {
        let dir = tempfile::tempdir().unwrap();
        let p = |name: &str| dir.path().join(name).to_string_lossy().into_owned();
        let at = p("app.log");
        std::fs::write(&at, "one\n").unwrap();
        let (lower, lower_size) = committed_row(&at).await;
        append_to(&at, "two\n");
        let (own, own_size) = committed_row(&at).await;
        assert_eq!((lower.end_byte, own.end_byte), (4, 8));
        append_to(&at, "three\n");

        let mut fs = FileSource::new(vec![p("app.log*")], TelemetryFormat::Raw, false);
        fs.seed_committed_from(
            &at,
            own.end_byte,
            own.inode,
            own_size.0,
            own.content.clone(),
            own.tail.clone(),
        );
        let before = format!("{:?}", fs.cursors.get(&at));
        let gone = p("gone.log");
        let rows = [
            CommittedFile {
                path: at.clone(),
                archived: own,
                observed_size: own_size.0,
                prefix: None,
                ctime: own_size.1,
            },
            CommittedFile {
                path: gone,
                archived: lower,
                observed_size: lower_size.0,
                prefix: None,
                ctime: lower_size.1,
            },
        ];
        assert!(fs.wanted_rows().is_none(), "the seed names the only file");
        let recognised = fs
            .recognise_rotated(&rows, &WantedRows::every(None))
            .unwrap();
        assert!(recognised.is_empty(), "{recognised:?}");
        assert_eq!(format!("{:?}", fs.cursors.get(&at)), before);
        assert_eq!(lines_of(&mut fs, &at).await, vec!["three"]);
    }

    /// #748: a logrotate-style shift while the engine is stopped -
    /// `app.log.1` to `app.log.2`, `app.log` to `app.log.1`, a new
    /// `app.log`. `app.log.1`'s own seed names the file now at `app.log.2`,
    /// so each rotated file is resumed from its own row: every line once.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_logrotate_shift_resumes_each_file_where_its_row_ends() {
        let dir = tempfile::tempdir().unwrap();
        let p = |name: &str| dir.path().join(name).to_string_lossy().into_owned();
        let (log, log1, log2) = (p("app.log"), p("app.log.1"), p("app.log.2"));
        std::fs::write(&log, "a1\na2\n").unwrap();
        std::fs::write(&log1, "b1\nb2\n").unwrap();
        let (row_a, size_a) = committed_row(&log).await;
        let (row_b, size_b) = committed_row(&log1).await;
        append_to(&log, "a3\n");
        append_to(&log1, "b3\n");
        std::fs::rename(&log1, &log2).unwrap();
        std::fs::rename(&log, &log1).unwrap();
        std::fs::write(&log, "fresh\n").unwrap();

        let (mut fs, recognised) = restart_over(
            &p("app.log*"),
            &[(log.clone(), row_a, size_a), (log1.clone(), row_b, size_b)],
            false,
        );
        assert_eq!(
            recognised,
            vec![
                Recognised {
                    path: log1.clone(),
                    from_path: log.clone(),
                    end_byte: 6,
                },
                Recognised {
                    path: log2.clone(),
                    from_path: log1.clone(),
                    end_byte: 6,
                },
            ]
        );
        assert_eq!(lines_of(&mut fs, &log).await, vec!["fresh"]);
        assert_eq!(lines_of(&mut fs, &log1).await, vec!["a3"]);
        assert_eq!(lines_of(&mut fs, &log2).await, vec!["b3"]);
    }

    /// A start that resumes a renamed file above the first byte of a range that
    /// failed under its new name says so: what is below is archived under the
    /// old name. It says nothing of a range that begins at that place or above
    /// it, of another file at the path, or of another path.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_start_knows_which_ranges_it_resumed_a_renamed_file_above() {
        let dir = tempfile::tempdir().unwrap();
        let p = |name: &str| dir.path().join(name).to_string_lossy().into_owned();
        let (log, log1) = (p("app.log"), p("app.log.1"));
        std::fs::write(&log, "a1\na2\n").unwrap();
        let (row, size) = committed_row(&log).await;
        append_to(&log, "a3\n");
        std::fs::rename(&log, &log1).unwrap();
        std::fs::write(&log, "fresh\n").unwrap();
        let inode = row.inode.unwrap();
        let (fs, recognised) = restart_over(&p("app.log*"), &[(log.clone(), row, size)], false);
        assert_eq!((recognised.len(), recognised[0].end_byte), (1, 6));

        let above = |path: &str, inode: u64, start: u64| {
            fs.resumed_above(&marker_at(path, start, start, Some(inode)))
        };
        for (start, is) in [(0, true), (5, true), (6, false), (7, false)] {
            assert_eq!(above(&log1, inode, start), is, "from byte {start}");
        }
        assert!(!above(&log1, inode + 1, 0), "another file");
        assert!(!above(&log, inode, 0), "another path");
    }

    /// #748: of two rows of other paths that both prove the file, the
    /// smaller end is the one resumed at: both are committed points of this
    /// file, and a duplicate is the cheaper error.
    #[cfg(unix)]
    #[tokio::test]
    async fn the_smallest_proven_end_is_used() {
        let dir = tempfile::tempdir().unwrap();
        let p = |name: &str| dir.path().join(name).to_string_lossy().into_owned();
        let (at, rotated, gone) = (p("app.log"), p("app.log.1"), p("gone.log"));
        std::fs::write(&at, "one\n").unwrap();
        let (lower, lower_size) = committed_row(&at).await;
        append_to(&at, "two\n");
        let (higher, higher_size) = committed_row(&at).await;
        append_to(&at, "three\n");
        std::fs::rename(&at, &rotated).unwrap();
        std::fs::write(&at, "fresh\n").unwrap();

        for rows in [
            [
                (at.clone(), higher.clone(), higher_size),
                (gone.clone(), lower.clone(), lower_size),
            ],
            [
                (gone.clone(), lower.clone(), lower_size),
                (at.clone(), higher.clone(), higher_size),
            ],
        ] {
            let (mut fs, recognised) = restart_over(&p("app.log*"), &rows, false);
            assert_eq!(
                recognised,
                vec![Recognised {
                    path: rotated.clone(),
                    from_path: gone.clone(),
                    end_byte: 4,
                }]
            );
            assert_eq!(lines_of(&mut fs, &rotated).await, vec!["two", "three"]);
        }
    }

    /// #748: only rows of the file's inode whose own path no longer names it
    /// (gone, or holding another file) are tried; a row of another inode,
    /// one with no inode, and one whose path still names the file on its
    /// device are not. Nor, since the review of #977, is a row named in a
    /// directory on another filesystem or in one that is gone: a rename never
    /// crosses a filesystem, and inode numbers are per filesystem. Tested
    /// apart from the proof, which would reject most of what a looser filter
    /// let through.
    #[cfg(unix)]
    #[test]
    fn only_rows_of_the_files_inode_whose_path_no_longer_names_it_are_tried() {
        let dir = tempfile::tempdir().unwrap();
        let p = |name: &str| dir.path().join(name).to_string_lossy().into_owned();
        let (a, b, gone) = (p("a.log"), p("b.log"), p("gone.log"));
        let in_gone_dir = p("gone-dir/a.log");
        std::fs::write(&a, "a\n").unwrap();
        std::fs::write(&b, "b\n").unwrap();
        let (dev, ia) = dev_ino(&std::fs::metadata(&a).unwrap()).unwrap();
        let (_, ib) = dev_ino(&std::fs::metadata(&b).unwrap()).unwrap();
        let row = |path: &str, inode: Option<u64>| (path.to_string(), inode);
        let rows = [
            row(&gone, Some(ia)),
            row(&a, Some(ia)),
            row(&b, Some(ia)),
            row(&gone, Some(ib)),
            row(&gone, None),
            row(&in_gone_dir, Some(ia)),
        ];
        let committed: Vec<CommittedFile> = rows
            .iter()
            .map(|(path, inode)| CommittedFile {
                path: path.clone(),
                archived: ArchivedEnd {
                    inode: *inode,
                    end_byte: 1,
                    content: None,
                    tail: None,
                },
                observed_size: None,
                prefix: None,
                ctime: None,
            })
            .collect();
        let tried = |dev: u64| {
            rotated_rows(&committed, dev, ia)
                .map(|row| (row.path.as_str(), row.archived.inode))
                .collect::<Vec<_>>()
        };
        assert_eq!(
            tried(dev),
            vec![(gone.as_str(), Some(ia)), (b.as_str(), Some(ia))],
            "the path gone, and the path now holding another file"
        );
        assert_eq!(
            tried(dev.wrapping_add(1)),
            Vec::<(&str, Option<u64>)>::new(),
            "every row was named on `dev`: a file on another device with the inode number is \
             another file, not one of them renamed"
        );
    }

    // ---- a file rotated by rename while the engine runs (#748) ------------

    /// Commit every non-empty read of `reads`, in order, as the engine does
    /// once each is VERIFIED.
    #[cfg(unix)]
    async fn commit_all(fs: &mut FileSource, reads: &[ReadResult]) {
        for read in reads.iter().filter(|read| !read.is_empty()) {
            fs.commit_progress(&read.progress_end).await.unwrap();
        }
    }

    /// A source over `pattern` that has read `at` to its end and committed
    /// it, as a running engine has by the time logrotate runs.
    #[cfg(unix)]
    async fn archived_while_running(pattern: &str, at: &str, delete: bool) -> FileSource {
        let mut fs = FileSource::new(vec![pattern.to_string()], TelemetryFormat::Raw, delete);
        let reads = read_one(&mut fs, at).await;
        commit_all(&mut fs, &reads).await;
        fs
    }

    /// One pass of the read the engine uses over `paths`, in that order: the
    /// lines each returned.
    #[cfg(unix)]
    async fn pass_over(fs: &mut FileSource, paths: &[&str]) -> Vec<Vec<String>> {
        let sources: Vec<DiscoveredSource> = paths.iter().map(|&path| src(path)).collect();
        let report = fs
            .read_all_batch_candidates(&sources, 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        let mut out = vec![Vec::new(); paths.len()];
        for outcome in report.outcomes {
            out[outcome.source_index] = outcome
                .result
                .unwrap()
                .iter()
                .flat_map(|read| read.records.iter())
                .map(|record| String::from_utf8(record.clone()).unwrap())
                .collect();
        }
        out
    }

    /// #748, plan test 11 (once an observation of the re-read): `app.log` is
    /// read and committed, gets one more line, and is renamed to `app.log.1`
    /// while the source runs. `app.log.1` resumes at the committed end, so
    /// each line is archived once. However the reads are ordered: the old
    /// path first (its cursor moves on and remembers the file), the new name
    /// first (the old path's cursor still names the file), both in one pass
    /// of the read the engine uses, and with nothing created at the old path.
    /// Before, `app.log.1` was read from byte 0: `one`, `two`, `three`.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_file_renamed_while_the_source_runs_resumes_at_its_committed_end() {
        for case in [
            "old path first",
            "new name first",
            "one pass, old path first",
            "one pass, new name first",
            "nothing at the old path",
        ] {
            let dir = tempfile::tempdir().unwrap();
            let p = |name: &str| dir.path().join(name).to_string_lossy().into_owned();
            let (at, rotated) = (p("app.log"), p("app.log.1"));
            std::fs::write(&at, "one\ntwo\n").unwrap();
            let mut fs = archived_while_running(&p("app.log*"), &at, false).await;
            append_to(&at, "three\n");
            std::fs::rename(&at, &rotated).unwrap();
            if case == "nothing at the old path" {
                let names: Vec<String> = fs
                    .discover_sources()
                    .await
                    .unwrap()
                    .into_iter()
                    .map(|source| source.source_name)
                    .collect();
                assert_eq!(names, vec![rotated.clone()], "{case}");
                assert_eq!(lines_of(&mut fs, &rotated).await, vec!["three"], "{case}");
                continue;
            }
            std::fs::write(&at, "fresh\n").unwrap();
            let names: Vec<String> = fs
                .discover_sources()
                .await
                .unwrap()
                .into_iter()
                .map(|source| source.source_name)
                .collect();
            assert_eq!(names, vec![at.clone(), rotated.clone()], "{case}");
            let (fresh, resumed) = match case {
                "old path first" => (
                    lines_of(&mut fs, &at).await,
                    lines_of(&mut fs, &rotated).await,
                ),
                "new name first" => {
                    let resumed = lines_of(&mut fs, &rotated).await;
                    (lines_of(&mut fs, &at).await, resumed)
                }
                "one pass, old path first" => {
                    let mut pass = pass_over(&mut fs, &[at.as_str(), rotated.as_str()]).await;
                    (pass.remove(0), pass.remove(0))
                }
                _ => {
                    let mut pass = pass_over(&mut fs, &[rotated.as_str(), at.as_str()]).await;
                    let resumed = pass.remove(0);
                    (pass.remove(0), resumed)
                }
            };
            assert_eq!(fresh, vec!["fresh"], "{case}: the new file, from byte 0");
            assert_eq!(
                resumed,
                vec!["three"],
                "{case}: the renamed file resumes where its archive ends"
            );
            assert!(
                lines_of(&mut fs, &rotated).await.is_empty(),
                "{case}: and is not read again"
            );
        }
    }

    /// #748, the race: a window of `app.log` is read but not committed (in
    /// flight) when the file is renamed. `app.log.1` resumes at the
    /// COMMITTED point, not at the old cursor's read position, so the window
    /// is read again under the new name: archived twice when its batch
    /// commits, and still archived when it fails and is re-read from the
    /// rotated file (#621). Never skipped.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_window_in_flight_when_its_file_is_renamed_is_read_again_never_skipped() {
        for fails in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let p = |name: &str| dir.path().join(name).to_string_lossy().into_owned();
            let (at, rotated) = (p("app.log"), p("app.log.1"));
            std::fs::write(&at, "one\n").unwrap();
            let mut fs = archived_while_running(&p("app.log*"), &at, false).await;
            append_to(&at, "two\n");
            let in_flight = read_one(&mut fs, &at).await;
            assert_eq!(lines(&in_flight), ["two"]);
            append_to(&at, "three\n");
            std::fs::rename(&at, &rotated).unwrap();
            std::fs::write(&at, "fresh\n").unwrap();

            assert_eq!(lines_of(&mut fs, &at).await, vec!["fresh"]);
            let resumed = read_one(&mut fs, &rotated).await;
            assert_eq!(
                lines(&resumed),
                ["two", "three"],
                "fails={fails}: resumed at the committed point (byte 4), below the window in \
                 flight, not at the read position (byte 8)"
            );
            commit_all(&mut fs, &resumed).await;
            let mut archived = lines(&resumed);
            if fails {
                fs.replay_from_marker(&in_flight[0].progress_start)
                    .await
                    .unwrap();
                let again = read_one(&mut fs, &at).await;
                commit_all(&mut fs, &again).await;
                archived.extend(lines(&again));
            } else {
                commit_all(&mut fs, &in_flight).await;
                archived.extend(lines(&in_flight));
            }
            for line in ["two", "three"] {
                assert!(
                    archived.iter().any(|got| got == line),
                    "fails={fails}: {line} never archived after the rename: {archived:?}"
                );
            }
            assert!(
                !archived.iter().any(|got| got == "one"),
                "fails={fails}: the committed line is not read again: {archived:?}"
            );
        }
    }

    /// #748, the limit: `copytruncate` while the source runs leaves a copy
    /// with a new inode, which nothing can prove to be the archived file. The
    /// copy is read from byte 0, whichever is read first: its archived lines
    /// again, a duplicate, and nothing lost. The original keeps its inode and
    /// is read from byte 0 after the truncation, as before.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_file_copied_and_truncated_while_the_source_runs_is_read_again_never_lost() {
        for copy_first in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let p = |name: &str| dir.path().join(name).to_string_lossy().into_owned();
            let (at, copy) = (p("app.log"), p("app.log.1"));
            std::fs::write(&at, "one\ntwo\n").unwrap();
            let mut fs = archived_while_running(&p("app.log*"), &at, false).await;
            append_to(&at, "three\n");
            std::fs::copy(&at, &copy).unwrap();
            std::fs::OpenOptions::new()
                .write(true)
                .open(&at)
                .unwrap()
                .set_len(0)
                .unwrap();
            append_to(&at, "fresh\n");

            let (copied, fresh) = if copy_first {
                let copied = lines_of(&mut fs, &copy).await;
                (copied, lines_of(&mut fs, &at).await)
            } else {
                let fresh = lines_of(&mut fs, &at).await;
                (lines_of(&mut fs, &copy).await, fresh)
            };
            assert_eq!(
                copied,
                vec!["one", "two", "three"],
                "copy_first={copy_first}"
            );
            assert_eq!(fresh, vec!["fresh"], "copy_first={copy_first}");
        }
    }

    /// #748, ruling #378 unchanged: a hard link made while the source runs,
    /// beside a path that still names the file, is an alias and not a
    /// rename. It is archived as a source of its own from byte 0, and the
    /// original path reads on from where it was.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_hard_link_made_while_the_source_runs_stays_a_source_of_its_own() {
        for link_first in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let p = |name: &str| dir.path().join(name).to_string_lossy().into_owned();
            let (at, link) = (p("app.log"), p("app.log.1"));
            std::fs::write(&at, "one\ntwo\n").unwrap();
            let mut fs = archived_while_running(&p("app.log*"), &at, false).await;
            append_to(&at, "three\n");
            std::fs::hard_link(&at, &link).unwrap();

            let (linked, own) = if link_first {
                let linked = lines_of(&mut fs, &link).await;
                (linked, lines_of(&mut fs, &at).await)
            } else {
                let own = lines_of(&mut fs, &at).await;
                (lines_of(&mut fs, &link).await, own)
            };
            assert_eq!(
                linked,
                vec!["one", "two", "three"],
                "link_first={link_first}"
            );
            assert_eq!(own, vec!["three"], "link_first={link_first}");
        }
    }

    /// #748: with `delete_after_commit` a file renamed while the source runs
    /// is read from byte 0 under its new name, as before, for the reason a
    /// restart's recognition is off there: a file already archived to its
    /// end would never be read, so never committed, so never deleted.
    #[cfg(unix)]
    #[tokio::test]
    async fn with_delete_after_commit_a_file_renamed_while_running_is_read_from_the_start() {
        let dir = tempfile::tempdir().unwrap();
        let p = |name: &str| dir.path().join(name).to_string_lossy().into_owned();
        let (at, rotated) = (p("app.log"), p("app.log.1"));
        std::fs::write(&at, "one\ntwo\n").unwrap();
        let mut fs = archived_while_running(&p("app.log*"), &at, true).await;
        append_to(&at, "three\n");
        std::fs::rename(&at, &rotated).unwrap();
        std::fs::write(&at, "fresh\n").unwrap();
        assert_eq!(lines_of(&mut fs, &at).await, vec!["fresh"]);
        assert_eq!(
            lines_of(&mut fs, &rotated).await,
            vec!["one", "two", "three"]
        );
    }

    /// #748: a renamed file is resumed only on proof. One rewritten after
    /// the rename (other first bytes), or cut below what was archived of it,
    /// is not the file the old cursor read, and is read from byte 0.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_renamed_file_that_is_not_proven_is_read_from_the_start() {
        for (what, rewrite) in [
            ("rewritten", "ONE\nTWO\nthree\n"),
            ("cut below the archived end", "one\n"),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let p = |name: &str| dir.path().join(name).to_string_lossy().into_owned();
            let (at, rotated) = (p("app.log"), p("app.log.1"));
            std::fs::write(&at, "one\ntwo\n").unwrap();
            let mut fs = archived_while_running(&p("app.log*"), &at, false).await;
            append_to(&at, "three\n");
            std::fs::rename(&at, &rotated).unwrap();
            // In place, so the inode is the one the cursor read.
            let mut file = std::fs::OpenOptions::new()
                .write(true)
                .truncate(true)
                .open(&rotated)
                .unwrap();
            file.write_all(rewrite.as_bytes()).unwrap();
            drop(file);
            std::fs::write(&at, "fresh\n").unwrap();
            assert_eq!(lines_of(&mut fs, &at).await, vec!["fresh"], "{what}");
            let all: Vec<String> = rewrite.lines().map(str::to_string).collect();
            assert_eq!(lines_of(&mut fs, &rotated).await, all, "{what}");
        }
    }

    /// #748: a logrotate shift while the source runs - `app.log.1` to
    /// `app.log.2`, `app.log` to `app.log.1`, a new `app.log`. `app.log.1`
    /// already has a cursor, on the file now at `app.log.2`; the file renamed
    /// onto it resumes at `app.log`'s committed end, and `app.log.2` at
    /// `app.log.1`'s, in either order and in one pass. Every line once.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_logrotate_shift_while_the_source_runs_resumes_each_file_where_it_was_archived() {
        for order in ["one pass", "oldest name first"] {
            let dir = tempfile::tempdir().unwrap();
            let p = |name: &str| dir.path().join(name).to_string_lossy().into_owned();
            let (log, log1, log2) = (p("app.log"), p("app.log.1"), p("app.log.2"));
            std::fs::write(&log, "a1\na2\n").unwrap();
            std::fs::write(&log1, "b1\nb2\n").unwrap();
            let mut fs = archived_while_running(&p("app.log*"), &log, false).await;
            let reads = read_one(&mut fs, &log1).await;
            commit_all(&mut fs, &reads).await;
            append_to(&log, "a3\n");
            append_to(&log1, "b3\n");
            std::fs::rename(&log1, &log2).unwrap();
            std::fs::rename(&log, &log1).unwrap();
            std::fs::write(&log, "fresh\n").unwrap();

            let got = if order == "one pass" {
                pass_over(&mut fs, &[log.as_str(), log1.as_str(), log2.as_str()]).await
            } else {
                let two = lines_of(&mut fs, &log2).await;
                let one = lines_of(&mut fs, &log1).await;
                vec![lines_of(&mut fs, &log).await, one, two]
            };
            assert_eq!(
                got,
                vec![vec!["fresh"], vec!["a3"], vec!["b3"]],
                "{order}: app.log, app.log.1, app.log.2"
            );
        }
    }

    // ---- a file copied and truncated while the engine was stopped (#748) ----

    /// The digest of every byte of `bytes`, as a read of them from byte 0
    /// records it.
    #[cfg(unix)]
    fn digest_of(bytes: &[u8]) -> PrefixDigest {
        let mut chain = PrefixChain::new();
        chain.update(bytes);
        chain.digest()
    }

    /// A committed row as recovery reads it back, with its digest (#748).
    #[cfg(unix)]
    type CopyRow = (String, ArchivedEnd, Option<u64>, Option<PrefixDigest>);

    /// `path` read to its end by a source of its own, as a run before a
    /// stop reads it, and the row recovery reads back for it, with the
    /// digest of every byte below its end.
    #[cfg(unix)]
    async fn committed_copy_row(path: &str) -> CopyRow {
        let mut fs = FileSource::new(vec![path.to_string()], TelemetryFormat::Raw, false);
        let read = read_one(&mut fs, path).await;
        let ProgressMarker::File {
            inode,
            end_byte,
            file_size,
            content_fingerprint,
            tail_fingerprint,
            prefix_digest,
            ..
        } = &read.last().expect("a read").progress_end
        else {
            panic!("a file marker");
        };
        let bytes = std::fs::read(path).unwrap();
        let end = usize::try_from(*end_byte).unwrap();
        assert_eq!(
            prefix_digest.as_ref(),
            Some(&digest_of(&bytes[..end])),
            "a read from byte 0 records the digest of every byte below its end"
        );
        (
            path.to_string(),
            ArchivedEnd {
                inode: *inode,
                end_byte: *end_byte,
                content: content_fingerprint.clone(),
                tail: tail_fingerprint.clone(),
            },
            Some(*file_size),
            prefix_digest.clone(),
        )
    }

    /// A restart over `pattern` as the engine makes it: every path's own seed
    /// from `rows` with its digest, then the recognition of renamed files,
    /// then of copies. Returns the copies recognised.
    #[cfg(unix)]
    async fn restart_with_copies(
        pattern: &str,
        rows: &[CopyRow],
        delete_after_commit: bool,
    ) -> (FileSource, Vec<Recognised>) {
        restart_beside(pattern, rows, delete_after_commit, None).await
    }

    /// The same with `ledger`, newest first, for what is archived of the first
    /// row's file.
    #[cfg(unix)]
    async fn restart_beside(
        pattern: &str,
        rows: &[CopyRow],
        delete_after_commit: bool,
        ledger: Option<&[LedgerRow]>,
    ) -> (FileSource, Vec<Recognised>) {
        let committed = committed_files(rows);
        let mut fs = seeded_from(pattern, &committed, delete_after_commit);
        let copies = match picked(&fs, &committed) {
            None => Vec::new(),
            Some((rows, wanted)) => {
                let renamed = fs.recognise_rotated(&rows, &wanted);
                assert_eq!(renamed, Some(vec![]), "nothing here is renamed");
                let known = match ledger {
                    None => LedgerRows::whole(&rows),
                    Some(ledger) => LedgerRows::given(&committed[0], ledger),
                };
                let (copies, undecided) = fs.recognise_copies(&rows, &wanted, &known).await;
                assert!(undecided.is_empty(), "nothing changed: {undecided:?}");
                copies
            }
        };
        (fs, copies)
    }

    #[cfg(unix)]
    fn committed_files(rows: &[CopyRow]) -> Vec<CommittedFile> {
        rows.iter()
            .map(|(path, archived, size, prefix)| CommittedFile {
                path: path.clone(),
                archived: archived.clone(),
                observed_size: *size,
                prefix: prefix.clone(),
                ctime: None,
            })
            .collect()
    }

    /// A source over `pattern` with every path's own seed, one row a path.
    #[cfg(unix)]
    fn seeded_from(
        pattern: &str,
        committed: &[CommittedFile],
        delete_after_commit: bool,
    ) -> FileSource {
        let mut fs = FileSource::new(
            vec![pattern.to_string()],
            TelemetryFormat::Raw,
            delete_after_commit,
        );
        for row in committed {
            fs.seed_committed_from(
                &row.path,
                row.archived.end_byte,
                row.archived.inode,
                row.observed_size,
                row.archived.content.clone(),
                row.archived.tail.clone(),
            );
            fs.seed_prefix_digest(&row.path, row.archived.end_byte, row.prefix.clone());
        }
        fs
    }

    /// A copy is read from where the committed ranges of its original stop
    /// reaching from byte 0, whatever the newest row says that was read, and
    /// one WARN names what the ledger does not prove ([`archived`]).
    #[cfg(unix)]
    #[tokio::test]
    async fn a_copy_is_read_from_where_its_original_is_no_longer_archived() {
        let dir = tempfile::tempdir().unwrap();
        let p = |name: &str| dir.path().join(name).to_string_lossy().into_owned();
        let (at, copy) = (p("app.log"), p("app.log.1"));
        let text = "one\ntwo\nthree\n";
        std::fs::write(&at, text).unwrap();
        let row = committed_copy_row(&at).await;
        copytruncate(&at, &copy);
        let range = |start: usize, end: usize| LedgerRow {
            inode: row.1.inode,
            start_byte: start as u64,
            end_byte: end as u64,
            committed: true,
            content: row.1.content.clone(),
            prefix: Some(digest_of(&text.as_bytes()[..end])),
        };
        let failed = LedgerRow {
            committed: false,
            ..range(4, 8)
        };
        let replaced = LedgerRow {
            inode: Some(1),
            ..range(4, 8)
        };
        // The rows from the newest on, where the copy is read from, and the
        // bytes that are named.
        let cases: [(&str, &[LedgerRow], usize, &str); 6] = [
            ("all", &[range(8, 14), range(4, 8), range(0, 4)], 14, ""),
            ("a gap", &[range(8, 14), range(0, 4)], 4, "bytes 4 to 8 of"),
            (
                "a failed row in it",
                &[range(8, 14), failed, range(0, 4)],
                4,
                "bytes 4 to 8 of",
            ),
            (
                "a row of another file in it",
                &[range(8, 14), replaced, range(0, 4)],
                4,
                "bytes 4 to 8 of",
            ),
            ("no start", &[range(8, 14)], 0, "bytes 0 to 8 of"),
            ("no rows", &[], 0, "bytes 0 to 14 of"),
        ];
        for (case, ledger, from, named) in cases {
            let (events, _guard) = Events::capture();
            let rows = std::slice::from_ref(&row);
            let (mut fs, copies) = restart_beside(&p("app.log*"), rows, false, Some(ledger)).await;
            let ends: Vec<u64> = copies.iter().map(|copy| copy.end_byte).collect();
            let resumed = (from > 0).then_some(from as u64);
            assert_eq!(ends, Vec::from_iter(resumed), "{case}");
            let reads = read_one(&mut fs, &copy).await;
            let lines = reads.iter().flat_map(|read| &read.records);
            let lines: Vec<&str> = lines.map(|l| std::str::from_utf8(l).unwrap()).collect();
            assert_eq!(lines, Vec::from_iter(text[from..].lines()), "{case}");
            if from < text.len() {
                assert_eq!(events.levels(named), [tracing::Level::WARN], "{case}");
                // The rows of the copy have a digest of every byte below.
                let ProgressMarker::File { prefix_digest, .. } = &reads[0].progress_end else {
                    panic!("a file marker");
                };
                assert_eq!(*prefix_digest, range(0, 14).prefix, "{case}");
            }
            let resumed = events.levels("not archived again").len();
            assert_eq!(resumed, usize::from(from > 0), "{case}");
            assert_eq!(
                events.levels("does not prove").len(),
                usize::from(from < text.len()),
                "{case}"
            );
        }
    }

    /// logrotate's `copytruncate`: copy `from` to `to`, then truncate `from`
    /// in place (same inode).
    #[cfg(unix)]
    fn copytruncate(from: &str, to: &str) {
        std::fs::copy(from, to).unwrap();
        std::fs::OpenOptions::new()
            .write(true)
            .open(from)
            .unwrap()
            .set_len(0)
            .unwrap();
    }

    /// #748: `app.log` is archived to byte 8, gets one more line, and is
    /// copied to `app.log.1` and truncated while the engine is stopped; a
    /// new line is written to `app.log`. The restart resumes the copy at
    /// byte 8 - every byte below it hashes to the digest the row recorded -
    /// and reads the truncated original from byte 0: each line once. Before,
    /// the copy was read from byte 0 and `one` and `two` archived twice.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_file_copied_and_truncated_while_stopped_is_resumed_at_its_committed_end() {
        let dir = tempfile::tempdir().unwrap();
        let p = |name: &str| dir.path().join(name).to_string_lossy().into_owned();
        let (at, copy) = (p("app.log"), p("app.log.1"));
        std::fs::write(&at, "one\ntwo\n").unwrap();
        let row = committed_copy_row(&at).await;
        assert_eq!(row.1.end_byte, 8);
        append_to(&at, "three\n");
        copytruncate(&at, &copy);
        append_to(&at, "fresh\n");

        let (mut fs, copies) = restart_with_copies(&p("app.log*"), &[row], false).await;
        assert_eq!(
            copies,
            vec![Recognised {
                path: copy.clone(),
                from_path: at.clone(),
                end_byte: 8,
            }]
        );
        let read = read_one(&mut fs, &copy).await;
        let lines: Vec<&[u8]> = read
            .iter()
            .flat_map(|r| r.records.iter().map(Vec::as_slice))
            .collect();
        assert_eq!(lines, vec![b"three".as_slice()], "resumed at byte 8");
        assert_eq!(
            read.last().unwrap().progress_end.prefix_digest(),
            Some(&digest_of(b"one\ntwo\nthree\n")),
            "the chain the proof built carries on: the copy's rows record it too"
        );
        assert_eq!(
            lines_of(&mut fs, &at).await,
            vec!["fresh"],
            "the truncated original, same inode, is read from byte 0"
        );
    }

    /// #748: the truncated original regrew past the committed end with new
    /// content before the restart. It no longer holds the archived bytes, so
    /// the copy is still resumed, and the original is read from byte 0 (its
    /// first page changed, as before).
    #[cfg(unix)]
    #[tokio::test]
    async fn a_truncated_original_that_regrew_past_the_end_is_read_from_the_start() {
        let dir = tempfile::tempdir().unwrap();
        let p = |name: &str| dir.path().join(name).to_string_lossy().into_owned();
        let (at, copy) = (p("app.log"), p("app.log.1"));
        std::fs::write(&at, "one\ntwo\n").unwrap();
        let row = committed_copy_row(&at).await;
        copytruncate(&at, &copy);
        append_to(&at, "a longer new first line\n");

        let (mut fs, copies) = restart_with_copies(&p("app.log*"), &[row], false).await;
        assert_eq!(copies.len(), 1, "{copies:?}");
        assert_eq!(lines_of(&mut fs, &copy).await, Vec::<String>::new());
        assert_eq!(
            lines_of(&mut fs, &at).await,
            vec!["a longer new first line"]
        );
    }

    /// #748: a partial copy is read from byte 0 - one shorter than the
    /// committed end, and one at least that long but shorter than the
    /// original was seen to be (the archived bytes are there, but the copy
    /// stops inside what was the original).
    #[cfg(unix)]
    #[tokio::test]
    async fn a_partial_copy_is_read_from_the_start() {
        for (what, written, copied) in [
            ("shorter than the end", "one\ntwo\n", "one\n"),
            ("shorter than the original", "one\ntwo\nthr", "one\ntwo\n"),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let p = |name: &str| dir.path().join(name).to_string_lossy().into_owned();
            let (at, copy) = (p("app.log"), p("app.log.1"));
            std::fs::write(&at, written).unwrap();
            let row = committed_copy_row(&at).await;
            assert_eq!(row.1.end_byte, 8, "{what}");
            std::fs::write(&copy, copied).unwrap();
            std::fs::OpenOptions::new()
                .write(true)
                .open(&at)
                .unwrap()
                .set_len(0)
                .unwrap();

            let (mut fs, copies) = restart_with_copies(&p("app.log*"), &[row], false).await;
            assert!(copies.is_empty(), "{what}: {copies:?}");
            let all: Vec<String> = copied.lines().map(str::to_string).collect();
            assert_eq!(lines_of(&mut fs, &copy).await, all, "{what}: from byte 0");
        }
    }

    /// #748, the key negative case: a file with the same first page, the
    /// same page ending at the committed end and the same length as the
    /// archived file, but other bytes between them. The two pages prove it
    /// (the test checks they do), and a resume on them alone would skip the
    /// different middle unarchived; the digest of every byte does not, so it
    /// is read from byte 0.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_lookalike_with_the_same_first_and_end_pages_is_read_from_the_start() {
        let dir = tempfile::tempdir().unwrap();
        let p = |name: &str| dir.path().join(name).to_string_lossy().into_owned();
        let (at, copy) = (p("app.log"), p("app.log.1"));
        let text = |middle: char| {
            format!(
                "{}\n{}\n{}\n",
                "h".repeat(5000),
                middle.to_string().repeat(3000),
                "e".repeat(5000)
            )
        };
        std::fs::write(&at, text('a')).unwrap();
        let row = committed_copy_row(&at).await;
        std::fs::write(&copy, text('b')).unwrap();
        std::fs::OpenOptions::new()
            .write(true)
            .open(&at)
            .unwrap()
            .set_len(0)
            .unwrap();
        let file = std::fs::File::open(&copy).unwrap();
        let (_, archived, size, _) = &row;
        assert!(
            continuity::proves(
                &file,
                &continuity::Identity {
                    inode: inode_of(&file.metadata().unwrap()).unwrap(),
                    contents: &[archived.content.as_ref().unwrap()],
                    tails: &[&continuity::Tail {
                        end: archived.end_byte,
                        fingerprint: archived.tail.clone().unwrap(),
                    }],
                    min_len: size.unwrap(),
                },
            ),
            "the lookalike holds both pages: only the digest tells it apart"
        );

        let (mut fs, copies) = restart_with_copies(&p("app.log*"), &[row], false).await;
        assert!(copies.is_empty(), "{copies:?}");
        let lines = lines_of(&mut fs, &copy).await;
        assert_eq!(lines.len(), 3, "read from byte 0");
        assert_eq!(lines[1], "b".repeat(3000), "the middle no row archived");
    }

    /// #748: a row written before the digest (every row of an older release)
    /// proves no copy: the copy is read from byte 0, as before.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_copy_of_a_file_whose_row_has_no_digest_is_read_from_the_start() {
        let dir = tempfile::tempdir().unwrap();
        let p = |name: &str| dir.path().join(name).to_string_lossy().into_owned();
        let (at, copy) = (p("app.log"), p("app.log.1"));
        std::fs::write(&at, "one\ntwo\n").unwrap();
        let (path, archived, size, _) = committed_copy_row(&at).await;
        append_to(&at, "three\n");
        copytruncate(&at, &copy);

        let (mut fs, copies) =
            restart_with_copies(&p("app.log*"), &[(path, archived, size, None)], false).await;
        assert!(copies.is_empty(), "{copies:?}");
        assert_eq!(lines_of(&mut fs, &copy).await, vec!["one", "two", "three"]);
    }

    /// #748: with `delete_after_commit` no copy is recognised, for the reason
    /// renamed files are not: a resumed copy already archived to its end
    /// would never be read, so never committed, so never deleted.
    #[cfg(unix)]
    #[tokio::test]
    async fn with_delete_after_commit_no_copy_is_recognised() {
        let dir = tempfile::tempdir().unwrap();
        let p = |name: &str| dir.path().join(name).to_string_lossy().into_owned();
        let (at, copy) = (p("app.log"), p("app.log.1"));
        std::fs::write(&at, "one\ntwo\n").unwrap();
        let row = committed_copy_row(&at).await;
        append_to(&at, "three\n");
        copytruncate(&at, &copy);

        let (mut fs, copies) = restart_with_copies(&p("app.log*"), &[row], true).await;
        assert!(copies.is_empty(), "{copies:?}");
        assert_eq!(lines_of(&mut fs, &copy).await, vec!["one", "two", "three"]);
    }

    /// #748: two rows of other paths that a copy could equally be of (two
    /// files that held the same bytes, both truncated) are not told apart:
    /// the copy is read from byte 0.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_copy_two_rows_could_be_of_is_read_from_the_start() {
        let dir = tempfile::tempdir().unwrap();
        let p = |name: &str| dir.path().join(name).to_string_lossy().into_owned();
        let (at, twin, copy) = (p("app.log"), p("twin.log"), p("app.log.1"));
        std::fs::write(&at, "one\ntwo\n").unwrap();
        std::fs::write(&twin, "one\ntwo\n").unwrap();
        let rows = [
            committed_copy_row(&at).await,
            committed_copy_row(&twin).await,
        ];
        append_to(&at, "three\n");
        copytruncate(&at, &copy);
        std::fs::OpenOptions::new()
            .write(true)
            .open(&twin)
            .unwrap()
            .set_len(0)
            .unwrap();

        let (mut fs, copies) = restart_with_copies(&p("*.log*"), &rows, false).await;
        assert!(copies.is_empty(), "{copies:?}");
        assert_eq!(lines_of(&mut fs, &copy).await, vec!["one", "two", "three"]);
    }

    /// #748: a copy that changes while it is hashed (still being written) is
    /// not resumed, even though the bytes below the end were the archived
    /// ones: it is read from byte 0.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_copy_still_being_written_is_read_from_the_start() {
        let dir = tempfile::tempdir().unwrap();
        let p = |name: &str| dir.path().join(name).to_string_lossy().into_owned();
        let (at, copy) = (p("app.log"), p("app.log.1"));
        std::fs::write(&at, "one\ntwo\n").unwrap();
        let row = committed_copy_row(&at).await;
        append_to(&at, "three\n");
        copytruncate(&at, &copy);
        let writing = copy.clone();
        READ_HOOKS
            .lock()
            .unwrap()
            .get_or_insert_with(HashMap::new)
            .insert(
                copy.clone(),
                Box::new(move || append_to(&writing, "four\n")),
            );

        let (mut fs, copies) = restart_with_copies(&p("app.log*"), &[row], false).await;
        assert!(copies.is_empty(), "{copies:?}");
        assert_eq!(
            lines_of(&mut fs, &copy).await,
            vec!["one", "two", "three", "four"]
        );
    }

    /// #748: a copy made while the original still holds the archived bytes
    /// (a plain `cp`, no truncate) is another file that starts the same way,
    /// as a hard link is an alias (#378): a source of its own, read from
    /// byte 0. Only an original that no longer holds them makes a rotation.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_copy_of_a_file_that_still_holds_its_bytes_is_a_source_of_its_own() {
        let dir = tempfile::tempdir().unwrap();
        let p = |name: &str| dir.path().join(name).to_string_lossy().into_owned();
        let (at, copy) = (p("app.log"), p("app.log.1"));
        std::fs::write(&at, "one\ntwo\n").unwrap();
        let row = committed_copy_row(&at).await;
        append_to(&at, "three\n");
        std::fs::copy(&at, &copy).unwrap();

        let (mut fs, copies) = restart_with_copies(&p("app.log*"), &[row], false).await;
        assert!(copies.is_empty(), "{copies:?}");
        assert_eq!(lines_of(&mut fs, &copy).await, vec!["one", "two", "three"]);
        assert_eq!(lines_of(&mut fs, &at).await, vec!["three"]);
    }

    /// #748: only rows a file could be a copy of are hashed: another path
    /// and another inode, carrying both pages and the digest, ending above
    /// byte 0, no longer than the file nor seen longer than it, whose first
    /// page the file starts with, and whose own path no longer holds what
    /// they archived. Tested apart from the proof, which would reject most
    /// of what a looser filter let through.
    #[cfg(unix)]
    #[tokio::test]
    async fn only_rows_a_file_could_be_a_copy_of_are_tried() {
        let dir = tempfile::tempdir().unwrap();
        let p = |name: &str| dir.path().join(name).to_string_lossy().into_owned();
        let (at, intact, copy) = (p("app.log"), p("intact.log"), p("app.log.1"));
        std::fs::write(&at, "one\ntwo\n").unwrap();
        std::fs::write(&intact, "one\ntwo\n").unwrap();
        let good = committed_copy_row(&at).await;
        let still_held = committed_copy_row(&intact).await;
        copytruncate(&at, &copy);
        let md = std::fs::metadata(&copy).unwrap();
        let (inode, len) = (inode_of(&md).unwrap(), md.len());
        let head = std::fs::read(&copy).unwrap();

        fn variant(
            good: &CopyRow,
            what: &'static str,
            change: impl FnOnce(&mut CopyRow),
        ) -> (&'static str, CopyRow) {
            let mut row = good.clone();
            change(&mut row);
            (what, row)
        }
        let rows = [
            variant(&good, "the good row", |_| {}),
            variant(&good, "the file's own path", |row| row.0 = copy.clone()),
            variant(&good, "the file's own inode", |row| {
                row.1.inode = Some(inode)
            }),
            variant(&good, "no inode", |row| row.1.inode = None),
            variant(&good, "no digest", |row| row.3 = None),
            variant(&good, "no page below the end", |row| row.1.tail = None),
            variant(&good, "no first page", |row| row.1.content = None),
            variant(&good, "ending at byte 0", |row| row.1.end_byte = 0),
            variant(&good, "ending past the file", |row| {
                row.1.end_byte = len + 1
            }),
            variant(&good, "seen longer than the file", |row| {
                row.2 = Some(len + 1)
            }),
            variant(&good, "another first page", |row| {
                row.1.content = ContentFingerprint::of(b"NOPE\n")
            }),
            ("a path that still holds its bytes", still_held.clone()),
        ];
        let committed: Vec<CommittedFile> = rows
            .iter()
            .map(|(_, (path, archived, size, prefix))| CommittedFile {
                path: path.clone(),
                archived: archived.clone(),
                observed_size: *size,
                prefix: prefix.clone(),
                ctime: None,
            })
            .collect();
        let tried: Vec<&str> = copied_rows(&committed, &copy, inode, len, &head)
            .map(|row| {
                rows.iter()
                    .zip(&committed)
                    .find(|(_, c)| std::ptr::eq(*c, row))
                    .map(|((what, _), _)| *what)
                    .unwrap()
            })
            .collect();
        assert_eq!(tried, vec!["the good row"]);

        // What a restart keeps of them (#736): what the row alone rules out
        // is left out, what takes a look at the file or a path is not. The
        // row of the copy's own inode is kept for a rename.
        let mut wanted = WantedRows {
            inodes: [inode].into(),
            heads: vec![head.clone()],
            ..WantedRows::default()
        };
        let kept: Vec<&str> = rows
            .iter()
            .zip(&committed)
            .filter(|(_, row)| wanted.wants(row))
            .map(|((what, _), _)| *what)
            .collect();
        assert_eq!(
            kept,
            vec![
                "the good row",
                "the file's own path",
                "the file's own inode",
                "no inode",
                "ending past the file",
                "seen longer than the file",
                "a path that still holds its bytes",
            ]
        );
    }

    /// The row of `path` archived to `end` when it held `text`, by a source
    /// that read it from byte 0.
    #[cfg(unix)]
    fn row_of(path: &str, text: &[u8], end: usize) -> CommittedFile {
        let md = std::fs::metadata(path).ok();
        CommittedFile {
            path: path.to_string(),
            archived: ArchivedEnd {
                inode: md.as_ref().and_then(inode_of),
                end_byte: end as u64,
                content: ContentFingerprint::of(text),
                tail: ContentFingerprint::of_tail(&text[..end]),
            },
            observed_size: Some(text.len() as u64),
            prefix: Some(digest_of(&text[..end])),
            ctime: md.as_ref().and_then(ctime_at),
        }
    }

    /// #736: the rows kept for a new file are all that it can be a copy of,
    /// whatever length it has by the time it is decided on, or it is not
    /// decided on. A row's first page is shorter than the file's where the
    /// original was read below 4 KiB, and longer where the file still is.
    #[cfg(unix)]
    #[test]
    fn no_row_a_file_can_be_a_copy_of_is_left_out_at_any_length() {
        const SIZES: [usize; 8] = [1, 2, 100, 4_095, 4_096, 4_097, 5_000, 9_000];
        let dir = tempfile::tempdir().unwrap();
        let text: Vec<u8> = (0..9_000u32).map(|i| b'a' + (i % 23) as u8).collect();
        // Originals that are gone, archived at each size.
        let rows: Vec<CommittedFile> = SIZES
            .iter()
            .map(|size| {
                let gone = dir.path().join(format!("gone-{size}.log"));
                let mut row = row_of(&gone.to_string_lossy(), &text[..*size], *size);
                row.archived.inode = Some(1);
                row
            })
            .collect();
        let (mut shorter, mut longer, mut undecided) = (0, 0, 0);
        for noted in SIZES {
            let page = |size: usize| text[..size.min(ContentFingerprint::MAX_LEN)].to_vec();
            let mut wanted = WantedRows {
                heads: vec![b"another file\n".to_vec(), page(noted)],
                ..WantedRows::default()
            };
            let kept: Vec<CommittedFile> = rows
                .iter()
                .filter(|row| wanted.wants(row))
                .cloned()
                .collect();
            for size in SIZES {
                let head = page(size);
                let accepted = |rows: &[CommittedFile]| -> Vec<u64> {
                    copied_rows(rows, "copy", 2, size as u64, &head)
                        .map(|row| row.archived.end_byte)
                        .collect()
                };
                let of_all = accepted(&rows);
                assert_eq!(of_all.len(), SIZES.iter().filter(|s| **s <= size).count());
                if !wanted.has_all_starting_like(&head) {
                    assert_ne!(page(noted), head);
                    undecided += 1;
                    continue;
                }
                assert_eq!(
                    accepted(&kept),
                    of_all,
                    "noted at {noted}, decided at {size}"
                );
                for end in of_all {
                    let of_row = (end as usize).min(ContentFingerprint::MAX_LEN);
                    shorter += usize::from(of_row < head.len());
                }
                longer += rows.len() - kept.len();
            }
        }
        assert!(shorter > 0 && longer > 0 && undecided > 0);
    }

    /// Everything below each row that was picked is archived.
    #[cfg(unix)]
    fn archived_whole(wanted: &WantedRows) -> LedgerRows {
        LedgerRows::whole(&wanted.kept)
    }

    /// Every row of `committed`, wanted or not.
    #[cfg(unix)]
    fn every_row(committed: &[CommittedFile]) -> WantedRows {
        WantedRows {
            kept: committed.to_vec(),
            ..WantedRows::every(None)
        }
    }

    /// Numbers for a generated case, the same at every run.
    #[cfg(unix)]
    pub(super) struct Draw(pub(super) u64);

    #[cfg(unix)]
    impl Draw {
        pub(super) fn below(&mut self, n: usize) -> usize {
            // SplitMix64.
            self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
            let mut x = self.0;
            x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
            x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
            ((x ^ (x >> 31)) % n as u64) as usize
        }

        pub(super) fn one_in(&mut self, n: usize) -> bool {
            self.below(n) == 0
        }

        /// A file's content: the start of one of a few texts, which share
        /// their first lines or their whole first page.
        fn text(&mut self) -> Vec<u8> {
            let page = "0123456789abcde\n".repeat(256);
            let (whole, cuts): (String, &[usize]) = match self.below(4) {
                0 => ("one\ntwo\nthree\nfour\n".into(), &[4, 8, 14, 19]),
                1 => ("one\ntwo\nTHREE\nFOUR\n".into(), &[4, 8, 14, 19]),
                2 => (page + "five\nsix\n", &[16, 4_080, 4_096, 4_101, 4_105]),
                _ => (page + "FIVE\nSIX\n", &[16, 4_080, 4_096, 4_101, 4_105]),
            };
            whole.as_bytes()[..cuts[self.below(cuts.len())]].to_vec()
        }
    }

    /// #736: what a restart decides on the rows it kept is what it decides on
    /// every row, for generated ledgers and files: renamed, copied, copied and
    /// truncated, grown, rewritten or gone while the engine was stopped, with
    /// first pages that many share, and changed once more between the moment
    /// the rows are picked and the decision.
    #[cfg(unix)]
    #[tokio::test]
    async fn the_kept_rows_decide_what_every_row_decides() {
        let (mut resumed, mut left_to_two, mut read_again, mut dropped) = (0, 0, 0, 0);
        let mut changed_an_answer = 0;
        for round in 0..3_000 {
            let mut draw = Draw(round);
            let dir = tempfile::tempdir().unwrap();
            let p = |name: String| dir.path().join(name).to_string_lossy().into_owned();
            // What was archived before the stop.
            let mut committed = Vec::new();
            for n in 0..1 + draw.below(4) {
                let (path, text) = (p(format!("app{n}.log")), draw.text());
                std::fs::write(&path, &text).unwrap();
                let end = match draw.below(3) {
                    0 => text.iter().position(|b| *b == b'\n').unwrap() + 1,
                    _ => text.len(),
                };
                let mut row = row_of(&path, &text, end);
                match draw.below(20) {
                    0 => row.archived.inode = None,
                    1 => row.archived.content = None,
                    2 => row.archived.tail = None,
                    3 => row.prefix = None,
                    4 => row.archived.end_byte = 0,
                    5 => row.observed_size = None,
                    _ => {}
                }
                committed.push(row);
            }
            // What became of each file: `new` is a name nothing was archived
            // under.
            let step = |draw: &mut Draw, path: &str, new: &str| match draw.below(9) {
                0 | 1 => drop(std::fs::rename(path, new)),
                2 | 3 => {
                    if std::fs::copy(path, new).is_ok() {
                        std::fs::write(path, "").unwrap();
                    }
                }
                4 => drop(std::fs::copy(path, new)),
                5 => {
                    let at = std::fs::OpenOptions::new().append(true).open(path);
                    if let Ok(mut file) = at {
                        file.write_all(b"three\nfour\n").unwrap();
                    }
                }
                6 => std::fs::write(path, draw.text()).unwrap(),
                7 => {
                    // Another file at the path. The one it replaces is kept,
                    // so that its inode is not used again at once.
                    let _ = std::fs::rename(path, format!("{path}.kept"));
                    std::fs::write(path, draw.text()).unwrap();
                }
                _ if draw.one_in(3) => std::fs::write(new, "").unwrap(),
                _ => std::fs::write(new, draw.text()).unwrap(),
            };
            for (n, row) in committed.iter().enumerate() {
                for turn in 0..1 + draw.below(2) {
                    step(&mut draw, &row.path, &p(format!("new{n}{turn}.log")));
                }
            }
            let pattern = p("*.log".into());
            let mut fs = seeded_from(&pattern, &committed, false);
            let mut whole = seeded_from(&pattern, &committed, false);
            let first = picked(&fs, &committed);

            // The files as they are when it is decided.
            if first.is_some() && draw.one_in(2) {
                let mut there: Vec<_> = std::fs::read_dir(dir.path())
                    .unwrap()
                    .map(|entry| entry.unwrap().path().to_string_lossy().into_owned())
                    .filter(|path| path.ends_with(".log"))
                    .collect();
                there.sort();
                let path = &there[draw.below(there.len())];
                step(&mut draw, path, &p("late.log".into()));
            }

            let Some((rows, wanted)) = first else {
                continue;
            };
            dropped += committed.len() - rows.len();
            let (of_all, none) = {
                let every = every_row(&committed);
                whole.recognise(&every, &archived_whole(&every)).await
            };
            assert!(none.is_none(), "every row was there");
            let (mut of_kept, again) = fs.recognise(&wanted, &archived_whole(&wanted)).await;
            if let Some(mut wanted) = again {
                read_again += 1;
                // Would the rows at hand have come to the same?
                let mut hasty = seeded_from(&pattern, &committed, false);
                let at_hand = every_row(&rows);
                let (of_hand, _) = hasty.recognise(&at_hand, &archived_whole(&at_hand)).await;
                changed_an_answer += usize::from(of_hand != of_all);
                wanted.keep(committed.iter().cloned());
                assert_eq!(wanted.kept.len(), committed.len());
                let (rest, none) = fs.recognise(&wanted, &archived_whole(&wanted)).await;
                assert!(none.is_none(), "round {round}: every row was there");
                of_kept.extend(rest);
            }
            let sorted = |mut found: Vec<Recognised>| {
                found.sort_by(|a, b| a.path.cmp(&b.path));
                found
            };
            let (of_kept, of_all) = (sorted(of_kept), sorted(of_all));
            assert_eq!(of_kept, of_all, "round {round}");
            assert_eq!(cursors_text(&fs), cursors_text(&whole), "round {round}");
            resumed += of_all.len();
            for file in whole.unnamed_files() {
                let Some((_, head)) = first_page(&file.path) else {
                    continue;
                };
                let rows = copied_rows(&committed, &file.path, file.inode, file.len, &head);
                left_to_two += usize::from(rows.count() > 1);
            }
        }
        let seen = [resumed, left_to_two, read_again, changed_an_answer, dropped];
        println!(
            "resumed, left to two originals, read again, of which with another answer, rows not \
             kept: {seen:?}"
        );
        assert!(seen.iter().all(|n| *n >= 10), "{seen:?} shows too little");
    }

    /// #736: an empty new file is a copy of nothing, so no row is read for it,
    /// however many there are. One that has grown by the time of the decision
    /// is decided on every row.
    #[cfg(unix)]
    #[tokio::test]
    async fn no_row_is_read_for_an_empty_file_until_it_grows() {
        let dir = tempfile::tempdir().unwrap();
        let p = |name: &str| dir.path().join(name).to_string_lossy().into_owned();
        let archived = |name: &str, text: &str| {
            std::fs::write(p(name), text).unwrap();
            let row = row_of(&p(name), text.as_bytes(), text.len());
            std::fs::rename(p(name), p(&format!("{name}.kept"))).unwrap();
            row
        };
        let committed = [archived("a.log", "\n"), archived("b.log", "one\n")];
        let mut fs = seeded_from(&p("*.log"), &committed, false);
        for n in 0..=MAX_TOLD_APART {
            std::fs::write(p(&format!("empty{n}.log")), "").unwrap();
        }
        assert!(fs.wanted_rows().is_none(), "every new file is empty");

        std::fs::write(p("copy-of-a.log"), "\n").unwrap();
        let (rows, wanted) = picked(&fs, &committed).unwrap();
        assert_eq!(rows.len(), 1, "one byte is enough to be looked for");
        assert!(!wanted.every, "the empty files do not count");
        let mut other = seeded_from(&p("*.log"), &committed, false);
        let (found, again) = other.recognise(&wanted, &archived_whole(&wanted)).await;
        assert!(again.is_none(), "nothing is left to decide: {again:?}");
        let found: Vec<(String, u64)> = found.into_iter().map(|f| (f.path, f.end_byte)).collect();
        assert_eq!(found, [(p("copy-of-a.log"), 1)]);

        std::fs::write(p("empty0.log"), "one\ntwo\n").unwrap();
        // Another file renamed over one of them.
        std::fs::rename(p("a.log.kept"), p("empty1.log")).unwrap();
        let (mut found, again) = fs.recognise(&wanted, &archived_whole(&wanted)).await;
        let mut wanted = again.expect("two files have grown");
        assert!(wanted.every);
        wanted.keep(committed.iter().cloned());
        let (rest, none) = fs.recognise(&wanted, &archived_whole(&wanted)).await;
        assert!(none.is_none());
        found.extend(rest);
        let mut found: Vec<(String, u64)> =
            found.into_iter().map(|f| (f.path, f.end_byte)).collect();
        found.sort();
        let want = [("copy-of-a.log", 1), ("empty0.log", 4), ("empty1.log", 1)];
        assert_eq!(found, want.map(|(name, end)| (p(name), end)));
    }

    /// #736: with more new files than are told apart every row is kept, and
    /// the files are recognised as before.
    #[cfg(unix)]
    #[tokio::test]
    async fn many_new_files_are_recognised_from_every_row() {
        let dir = tempfile::tempdir().unwrap();
        let p = |name: String| dir.path().join(name).to_string_lossy().into_owned();
        for new in [MAX_TOLD_APART, MAX_TOLD_APART + 1] {
            let committed: Vec<CommittedFile> = (0..new)
                .map(|n| {
                    let (path, text) = (p(format!("a{n}")), format!("file {new} {n}\n"));
                    std::fs::write(&path, &text).unwrap();
                    let row = row_of(&path, text.as_bytes(), text.len());
                    std::fs::rename(&path, p(format!("b{n}"))).unwrap();
                    row
                })
                .collect();
            let mut fs = seeded_from(&p("*".into()), &committed, false);
            let (rows, wanted) = picked(&fs, &committed).unwrap();
            assert_eq!(wanted.every, new > MAX_TOLD_APART);
            assert_eq!(rows.len(), new);
            let (renamed, again) = fs.recognise(&wanted, &archived_whole(&wanted)).await;
            assert_eq!((renamed.len(), again.is_none()), (new, true));
            for n in 0..new {
                std::fs::remove_file(p(format!("b{n}"))).unwrap();
            }
        }
    }

    /// #748: every read records the digest of every byte below its end,
    /// pass after pass; a restart carries it on from the seed's digest once
    /// the bytes after the last whole block below the seed prove it (here
    /// across a block boundary); a seed without a digest, or one the file
    /// does not hold, records none; and a truncation starts it again at
    /// byte 0.
    #[cfg(unix)]
    #[tokio::test]
    async fn every_read_records_the_digest_of_every_byte_below_its_end() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("app.log").to_string_lossy().into_owned();
        let line = |i: usize| format!("{i:06}-{}\n", "x".repeat(993));
        let lines = |range: std::ops::Range<usize>| range.map(line).collect::<String>();
        std::fs::write(&path, lines(0..70)).unwrap();
        let mut fs = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, false);
        let mut ends = Vec::new();
        for _ in 0..3 {
            let read = fs
                .read_batch_candidates(&src(&path), 25, 1 << 20, Duration::ZERO)
                .await
                .unwrap();
            let end = &read.last().unwrap().progress_end;
            let (_, _, end_byte) = file_marker(end);
            let bytes = std::fs::read(&path).unwrap();
            assert_eq!(
                end.prefix_digest(),
                Some(&digest_of(&bytes[..end_byte as usize])),
                "pass ending at {end_byte}"
            );
            ends.push((end_byte, end.clone()));
        }
        let (end, marker) = ends.last().unwrap().clone();
        assert!(
            end > vtop_core::checksum::PREFIX_BLOCK,
            "the seed is past a whole block"
        );
        append_to(&path, &lines(70..75));
        let whole = std::fs::read(&path).unwrap();

        let ProgressMarker::File {
            inode,
            file_size,
            content_fingerprint,
            tail_fingerprint,
            prefix_digest,
            ..
        } = marker
        else {
            panic!("a file marker");
        };
        let restart = |digest: Option<PrefixDigest>| {
            let mut fs = FileSource::new(vec![path.clone()], TelemetryFormat::Raw, false);
            fs.seed_committed_from(
                &path,
                end,
                inode,
                Some(file_size),
                content_fingerprint.clone(),
                tail_fingerprint.clone(),
            );
            fs.seed_prefix_digest(&path, end, digest);
            fs
        };
        // A digest whose chain value, with the bytes the file holds after
        // the last whole block, does not give it.
        let mut not_held = digest_of(&whole[..usize::try_from(end).unwrap()]);
        not_held.chain = digest_of(b"another chain").chain;
        for (what, digest, expected) in [
            (
                "carried on from the seed",
                prefix_digest.clone(),
                Some(digest_of(&whole)),
            ),
            ("a seed without one", None, None),
            ("a seed the file does not hold", Some(not_held), None),
        ] {
            let mut fs = restart(digest);
            let read = read_one(&mut fs, &path).await;
            let end = &read.last().unwrap().progress_end;
            assert_eq!(file_marker(end).2, whole.len() as u64, "{what}");
            assert_eq!(end.prefix_digest(), expected.as_ref(), "{what}");
        }

        // A truncation: the next read restarts at byte 0, and so does the
        // digest.
        std::fs::write(&path, "new\n").unwrap();
        let read = read_one(&mut fs, &path).await;
        assert_eq!(
            read.last().unwrap().progress_end.prefix_digest(),
            Some(&digest_of(b"new\n"))
        );
    }

    // ---- how many descriptors one read pass keeps open (#736) -------------

    /// How many descriptors of this process are open on files under `dir`:
    /// counted by path, so other tests running beside this one do not count.
    #[cfg(target_os = "linux")]
    fn open_under(dir: &Path) -> usize {
        std::fs::read_dir("/proc/self/fd")
            .unwrap()
            .flatten()
            .filter_map(|fd| std::fs::read_link(fd.path()).ok())
            .filter(|target| target.starts_with(dir))
            .count()
    }

    /// Have each pass of `fs` record how many descriptors are open under
    /// `dir` once all its reads are done and none is applied.
    #[cfg(target_os = "linux")]
    fn count_after_reads(fs: &mut FileSource, dir: &Path) -> Arc<std::sync::Mutex<Vec<usize>>> {
        let counts = Arc::new(std::sync::Mutex::new(Vec::new()));
        let (dir, into) = (dir.to_path_buf(), counts.clone());
        fs.after_reads = Some(Box::new(move |_| {
            into.lock().unwrap().push(open_under(&dir));
        }));
        counts
    }

    /// `count` files under `dir`, one line each, and their paths.
    #[cfg(unix)]
    fn many_files(dir: &Path, prefix: &str, count: usize) -> Vec<String> {
        (0..count)
            .map(|n| {
                let path = dir.join(format!("{prefix}{n:04}.log"));
                std::fs::write(&path, format!("{prefix} {n}\n")).unwrap();
                path.to_string_lossy().into_owned()
            })
            .collect()
    }

    /// Seed `path` as a restart does when it is archived to its end.
    #[cfg(unix)]
    fn seed_archived(fs: &mut FileSource, path: &str) {
        let bytes = std::fs::read(path).unwrap();
        let inode = inode_of(&std::fs::metadata(path).unwrap());
        let len = bytes.len() as u64;
        fs.seed_committed_from(
            path,
            len,
            inode,
            Some(len),
            ContentFingerprint::of(&bytes),
            ContentFingerprint::of_tail(&bytes),
        );
    }

    #[cfg(unix)]
    async fn pass_over_all(fs: &mut FileSource, paths: &[String]) -> Vec<Vec<String>> {
        let paths: Vec<&str> = paths.iter().map(String::as_str).collect();
        pass_over(fs, &paths).await
    }

    /// A pass over more new files than the source may hold (#621) keeps a
    /// descriptor on as many as it may hold, and no more. It used to keep one
    /// on every file it read until the last read was done, so over more files
    /// than the process may have open the rest failed with "Too many open
    /// files". What is held already counts: the second pass keeps only what
    /// is left of the limit.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn a_pass_keeps_no_more_descriptors_than_the_source_may_hold() {
        for (limit, first, second) in [(rotated::MAX_HELD_FILES, 400, 40), (5, 3, 40), (0, 40, 40)]
        {
            let dir = tempfile::tempdir().unwrap();
            let mut paths = many_files(dir.path(), "a", first);
            let mut fs = FileSource::new(vec![], TelemetryFormat::Raw, false)
                .with_hold_limits(limit, Duration::from_secs(3600));
            let counts = count_after_reads(&mut fs, dir.path());
            let read = pass_over_all(&mut fs, &paths).await;
            assert!(read.iter().all(|lines| lines.len() == 1), "every file read");
            assert_eq!(fs.held.len(), limit.min(first), "limit {limit}");
            paths.extend(many_files(dir.path(), "b", second));
            let read = pass_over_all(&mut fs, &paths).await;
            assert_eq!(
                read.iter().filter(|lines| lines.len() == 1).count(),
                second,
                "limit {limit}: every new file read"
            );
            assert_eq!(fs.held.len(), limit, "limit {limit}");
            assert_eq!(
                *counts.lock().unwrap(),
                vec![limit.min(first), limit],
                "limit {limit}: descriptors open on the source's files when the reads of each \
                 pass were done, over {first} new files and then {second} more"
            );
        }
    }

    /// The first pass after a restart opens every archived file, since a
    /// seeded cursor has no mtime to skip it by, and finds nothing new in
    /// them. It keeps a descriptor on as many as the source may hold, in case
    /// they are renamed, and none of the others outlives its read. The next
    /// passes keep the same ones, but for the places reads need.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn an_idle_restart_keeps_no_more_descriptors_open_than_may_be_held() {
        let dir = tempfile::tempdir().unwrap();
        let paths = many_files(dir.path(), "a", 400);
        let mut fs = FileSource::new(vec![], TelemetryFormat::Raw, false);
        for path in &paths {
            seed_archived(&mut fs, path);
        }
        let counts = count_after_reads(&mut fs, dir.path());
        let read = pass_over_all(&mut fs, &paths).await;
        assert!(read.iter().all(Vec::is_empty), "nothing new in any file");
        for _ in 0..3 {
            pass_over_all(&mut fs, &paths).await;
        }
        let kept = rotated::MAX_HELD_FILES - FILE_READ_CONCURRENCY;
        let counts = counts.lock().unwrap();
        assert!(
            counts
                .iter()
                .all(|open| (kept..=rotated::MAX_HELD_FILES).contains(open)),
            "descriptors open on the 400 archived files when each pass's reads were done: \
             {counts:?}"
        );
    }

    /// Files with nothing new take no room from the ones with data: with room
    /// for two, the two files that returned records are the two held, though
    /// 60 others - archived to their end, or with no complete line yet - were
    /// read before them.
    #[cfg(unix)]
    #[tokio::test]
    async fn files_with_nothing_new_do_not_keep_files_with_data_from_being_held() {
        let dir = tempfile::tempdir().unwrap();
        let mut paths = many_files(dir.path(), "a", 30);
        let mut fs = FileSource::new(vec![], TelemetryFormat::Raw, false)
            .with_hold_limits(2, Duration::from_secs(3600));
        for path in &paths {
            seed_archived(&mut fs, path);
        }
        for n in 0..30 {
            let path = dir.path().join(format!("b{n:04}.log"));
            std::fs::write(&path, "no newline yet").unwrap();
            paths.push(path.to_string_lossy().into_owned());
        }
        let with_data = many_files(dir.path(), "c", 2);
        paths.extend(with_data.iter().cloned());
        pass_over_all(&mut fs, &paths).await;
        let mut held: Vec<String> = fs.held.keys().cloned().collect();
        held.sort_unstable();
        assert_eq!(held, with_data, "held after the pass");
    }

    /// A file renamed while the source runs resumes at its committed end
    /// (#748) when the pass had no room to keep the read's descriptor either:
    /// it is proven through its path instead.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_renamed_file_resumes_when_the_pass_had_no_room_for_its_descriptor() {
        let dir = tempfile::tempdir().unwrap();
        let p = |name: &str| dir.path().join(name).to_string_lossy().into_owned();
        let (at, rotated) = (p("app.log"), p("app.log.1"));
        std::fs::write(&at, "one\ntwo\n").unwrap();
        let mut fs = archived_while_running(&p("app.log*"), &at, false).await;
        fs.max_held = 0;
        append_to(&at, "three\n");
        std::fs::rename(&at, &rotated).unwrap();
        std::fs::write(&at, "fresh\n").unwrap();
        assert_eq!(
            pass_over(&mut fs, &[at.as_str(), rotated.as_str()]).await,
            vec![vec!["fresh"], vec!["three"]]
        );
        assert!(fs.held.is_empty() && fs.rotated.is_empty());
    }

    /// #1121 (review): at the limit there is no room for one more file, but a
    /// held file that is replaced leaves its own. The file that took its path
    /// is held in its turn, so a range of it that fails can be read again even
    /// after it was itself renamed and removed. However it was replaced: by a
    /// rotation, by a truncation that kept the inode, or by a file already
    /// archived in part under another name (#748), which is read on from there
    /// in the same pass.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_file_that_replaces_a_held_one_at_the_limit_is_held() {
        for case in ["rotated", "truncated", "renamed onto it"] {
            let dir = tempfile::tempdir().unwrap();
            let p = |name: &str| dir.path().join(name).to_string_lossy().into_owned();
            let (a, b, other) = (p("a.log"), p("b.log"), p("other.log"));
            std::fs::write(&other, "archived\n").unwrap();
            let mut fs = archived_while_running(&p("*.log"), &other, false).await;
            fs.max_held = 2;
            std::fs::write(&a, "old a 1\nold a 2\n").unwrap();
            std::fs::write(&b, "old b\n").unwrap();
            pass_over(&mut fs, &[&a, &b]).await;
            assert_eq!(fs.held.len(), 2, "{case}: at the limit");

            match case {
                "rotated" => {
                    std::fs::rename(&a, p("a.log.1")).unwrap();
                    std::fs::write(&a, "new\n").unwrap();
                }
                "truncated" => std::fs::write(&a, "new\n").unwrap(),
                _ => {
                    append_to(&other, "new\n");
                    std::fs::rename(&other, &a).unwrap();
                }
            }
            let sources = [src(&a), src(&b)];
            let mut report = fs
                .read_all_batch_candidates(&sources, 100, 1 << 20, Duration::ZERO)
                .await
                .unwrap();
            let reads = report.outcomes.swap_remove(0).result.unwrap();
            assert_eq!(lines(&reads), ["new"], "{case}");
            let failed = reads
                .iter()
                .find(|read| !read.is_empty())
                .unwrap()
                .progress_start
                .clone();
            let inode = inode_of(&std::fs::metadata(&a).unwrap());
            assert_eq!(
                fs.held.get(&a).map(|held| held.inode),
                inode,
                "{case}: the file at the path now is the one held"
            );
            assert!(fs.held.len() + fs.rotated.len() <= 2, "{case}: the limit");

            // The new file goes too, and then its batch fails.
            std::fs::rename(&a, p("a.log.2")).unwrap();
            std::fs::remove_file(p("a.log.2")).unwrap();
            std::fs::write(&a, "newer\n").unwrap();
            fs.replay_from_marker(&failed)
                .await
                .unwrap_or_else(|e| panic!("{case}: the range can be read again: {e}"));
            let mut got = Vec::new();
            for _ in 0..3 {
                got.extend(pass_over(&mut fs, &[&a]).await.remove(0));
            }
            assert_eq!(got, ["new", "newer"], "{case}");
        }
    }

    /// #1121 (review): logs that rotate together, as at midnight. With every
    /// place taken, all of them are replaced in one pass that also finds new
    /// files: every replacement is held, no new file is, and no more than
    /// twice the limit is open, what is held included.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn held_files_that_all_rotate_in_one_pass_are_all_held_again() {
        let limit = rotated::MAX_HELD_FILES;
        let dir = tempfile::tempdir().unwrap();
        let mut paths = many_files(dir.path(), "a", limit);
        let mut fs = FileSource::new(vec![], TelemetryFormat::Raw, false);
        let counts = count_after_reads(&mut fs, dir.path());
        pass_over_all(&mut fs, &paths).await;
        assert_eq!(fs.held.len(), limit, "at the limit");

        for path in &paths {
            std::fs::rename(path, format!("{path}.1")).unwrap();
        }
        assert_eq!(many_files(dir.path(), "a", limit), paths);
        let rotated: Vec<String> = paths.clone();
        // Before and after them: the order of the reads must not matter.
        paths.splice(0..0, many_files(dir.path(), "b", 20));
        paths.extend(many_files(dir.path(), "c", 20));
        let read = pass_over_all(&mut fs, &paths).await;
        assert!(read.iter().all(|lines| lines.len() == 1), "every file read");
        for path in &rotated {
            assert_eq!(
                fs.held.get(path).map(|held| held.inode),
                inode_of(&std::fs::metadata(path).unwrap()),
                "{path}: the new file is held"
            );
        }
        assert_eq!(fs.held.len() + fs.rotated.len(), limit, "the limit");
        assert_eq!(
            *counts.lock().unwrap(),
            vec![limit, 2 * limit],
            "descriptors open on the source's files when the reads of each pass were done"
        );
    }

    /// A file that a bounded pass left, and that was replaced, cut short or
    /// removed before a later pass came to it, is counted and named: the read
    /// of its path succeeds, on what is there then, so nothing else tells. It
    /// is measured against what the FIRST pass found there. One that grew, or
    /// did not change, is not named. Past 100 a pass counts them at WARN and
    /// names them at DEBUG.
    #[cfg(unix)]
    #[tokio::test]
    async fn files_changed_before_their_turn_are_named_and_counted() {
        let dir = tempfile::tempdir().unwrap();
        let mut paths = many_files(dir.path(), "a", 160);
        let b = many_files(dir.path(), "b", 5);
        paths.extend(b.iter().cloned());
        let replace = |path: &str| {
            std::fs::rename(path, format!("{path}.1")).unwrap();
            std::fs::write(path, "a new file\n").unwrap();
        };
        let mut fs = FileSource::new(vec![], TelemetryFormat::Raw, false);
        let (events, _guard) = Events::capture();
        for replaced in [Some(&b[4]), None] {
            fs.limit_next_pass(Some(ONE_FILE), Default::default());
            pass_over_all(&mut fs, &paths).await;
            let lost = usize::from(replaced.is_none());
            assert_eq!(
                fs.take_lost_while_left().lost,
                lost,
                "a file left again is settled against what is there now"
            );
            if let Some(path) = replaced {
                replace(path);
            }
        }
        for path in &paths[2..152] {
            replace(path);
        }
        std::fs::write(&b[0], "x\n").unwrap();
        append_to(&b[1], "more\n");
        std::fs::remove_file(&b[3]).unwrap();
        paths.retain(|path| *path != b[3]);

        pass_over_all(&mut fs, &paths).await;
        assert_eq!(
            fs.take_lost_while_left(),
            LostWhileLeft {
                lost: 152,
                unnamed: 52,
                moved: 0
            },
            "150 replaced, one cut, one gone"
        );
        let named = events.levels("a file changed before its turn");
        let at = |level| named.iter().filter(|&&l| l == level).count();
        assert_eq!(
            (at(tracing::Level::WARN), at(tracing::Level::DEBUG)),
            (101, 52)
        );
        assert_eq!(
            events.levels("more files changed before their turn"),
            [tracing::Level::WARN]
        );

        pass_over_all(&mut fs, &paths).await;
        assert_eq!(fs.take_lost_while_left(), LostWhileLeft::default());
        assert!(fs.waiting == 0 && fs.cursors.values().all(|c| c.waiting.is_none()));
        assert!(
            std::mem::size_of::<Waiting>() <= 32,
            "there is one for each waiting file"
        );
    }

    /// On a large backlog the list of file identities is expensive. A pass
    /// with nothing waiting must neither reserve that list nor fill it.
    #[test]
    fn only_a_pass_with_waiting_files_tracks_every_identity() {
        let mut fs = FileSource::new(vec![], TelemetryFormat::Raw, false);
        let mut first = fs.start_waiting(1000);
        let found = Waiting::known(Some((1, 2)), 3);
        fs.note_waiting("a", &PassOutcome::Deferred, Some(found), &mut first);
        assert_eq!(first.found.capacity(), 0);
        fs.waiting = 1;
        let mut next = fs.start_waiting(1000);
        assert!(next.found.capacity() >= 1000);
        fs.note_waiting("a", &PassOutcome::Deferred, Some(found), &mut next);
        assert_eq!(next.found.len(), 1);
    }

    /// A file renamed before its turn to a name a pattern matches is read
    /// there, so ordinary rotation raises no alarm, with or without a new
    /// file at the old path. One renamed to any other name is reported. A
    /// file cut short is too, though its inode is still listed.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_file_renamed_before_its_turn_is_reported_only_if_no_pattern_matches_it() {
        for (to, recreated, lost) in [
            ("b.old", true, 0),
            ("b.old", false, 0),
            ("b.log.1", true, 1),
            ("b.log.1", false, 1),
            ("copytruncate", true, 1),
        ] {
            let case = format!("{to}, recreated: {recreated}");
            let dir = tempfile::tempdir().unwrap();
            let p = |name: &str| dir.path().join(name).to_string_lossy().into_owned();
            std::fs::write(p("a.log"), "a\n").unwrap();
            std::fs::write(p("b.log"), "old 1\nold 2\n").unwrap();
            let mut fs = FileSource::new(vec![p("*.log"), p("*.old")], TelemetryFormat::Raw, false);
            let (events, _guard) = Events::capture();
            let mut got = Vec::new();
            for pass in 0..3 {
                if pass == 0 {
                    fs.limit_next_pass(Some(ONE_FILE), Default::default());
                }
                got.extend(pass_over_listed(&mut fs).await);
                if pass > 0 {
                    continue;
                }
                assert_eq!(fs.waiting, 1, "{case}: b.log waits");
                if to == "copytruncate" {
                    std::fs::copy(p("b.log"), p("b.old")).unwrap();
                } else {
                    std::fs::rename(p("b.log"), p(to)).unwrap();
                }
                if recreated {
                    std::fs::write(p("b.log"), "new\n").unwrap();
                }
            }
            assert_eq!(
                fs.take_lost_while_left(),
                LostWhileLeft {
                    lost,
                    ..Default::default()
                },
                "{case}"
            );
            assert_eq!(
                events.levels("a file changed before its turn"),
                vec![tracing::Level::WARN; lost],
                "{case}"
            );
            let archived = got.iter().any(|line| line == "old 1");
            assert_eq!(archived, to != "b.log.1", "{case}: {got:?}");
            assert_eq!(got.iter().any(|line| line == "new"), recreated, "{case}");
            assert_eq!(fs.waiting, 0, "{case}");
        }
    }

    /// Logs that rotate in a chain while all of them wait: only the one whose
    /// last name no pattern matches is reported. Whether one pass then reads
    /// the rest, or some are left again and another does.
    #[cfg(unix)]
    #[tokio::test]
    async fn of_a_rotated_chain_only_the_file_pushed_out_is_reported() {
        for bounded_again in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let p = |name: &str| dir.path().join(name).to_string_lossy().into_owned();
            let chain = ["b.log", "b.log.1", "b.log.2", "b.log.3"];
            std::fs::write(p("a.log"), "a\n").unwrap();
            for name in &chain[..3] {
                std::fs::write(p(name), format!("was {name}\n")).unwrap();
            }
            let patterns = vec![p("*.log"), p("*.log.1"), p("*.log.2")];
            let mut fs = FileSource::new(patterns, TelemetryFormat::Raw, false);
            let (events, _guard) = Events::capture();
            fs.limit_next_pass(Some(ONE_FILE), Default::default());
            let mut got = pass_over_listed(&mut fs).await;
            assert_eq!(fs.waiting, 3, "the chain waits");
            for n in (0..3).rev() {
                std::fs::rename(p(chain[n]), p(chain[n + 1])).unwrap();
            }
            std::fs::write(p("b.log"), "new\n").unwrap();
            if bounded_again {
                fs.limit_next_pass(Some(ONE_FILE), Default::default());
                got.extend(pass_over_listed(&mut fs).await);
                assert_eq!(fs.waiting, 2, "two of them are left again");
            }
            got.extend(pass_over_listed(&mut fs).await);
            got.sort_unstable();
            assert_eq!(got, ["a", "new", "was b.log", "was b.log.1"]);
            assert_eq!(
                fs.take_lost_while_left(),
                LostWhileLeft {
                    lost: 1,
                    ..Default::default()
                },
                "bounded again: {bounded_again}"
            );
            assert_eq!(
                events.levels("a file changed before its turn"),
                [tracing::Level::WARN]
            );
        }
    }

    /// A pass given only what an earlier one left, as `process-once` gives
    /// it: a file whose new name a pattern matches is not in that list. It is
    /// not lost, and is counted as one a new listing finds.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_file_renamed_out_of_the_given_list_is_counted_as_moved() {
        let dir = tempfile::tempdir().unwrap();
        let p = |name: &str| dir.path().join(name).to_string_lossy().into_owned();
        std::fs::write(p("a.log"), "a\n").unwrap();
        std::fs::write(p("b.log"), "old\n").unwrap();
        let mut fs = FileSource::new(vec![p("*.log*")], TelemetryFormat::Raw, false);
        let (events, _guard) = Events::capture();
        fs.limit_next_pass(Some(ONE_FILE), Default::default());
        pass_over_listed(&mut fs).await;
        std::fs::rename(p("b.log"), p("b.log.1")).unwrap();
        std::fs::write(p("b.log"), "new\n").unwrap();
        let got = pass_over_all(&mut fs, &[p("b.log")]).await;
        assert_eq!(got.concat(), ["new"]);
        assert_eq!(
            fs.take_lost_while_left(),
            LostWhileLeft {
                moved: 1,
                ..Default::default()
            }
        );
        assert!(events.levels("a file changed before its turn").is_empty());
        assert_eq!(pass_over_listed(&mut fs).await, ["old"], "the next listing");
    }

    /// An inode number names a file only together with its device, and the
    /// inode of a deleted file goes to the next new one: neither another
    /// device's file nor a shorter one is taken for the file that waited.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_file_on_another_device_or_a_shorter_one_does_not_hide_a_lost_file() {
        for what in ["device", "size"] {
            let dir = tempfile::tempdir().unwrap();
            let p = |name: &str| dir.path().join(name).to_string_lossy().into_owned();
            for name in ["a.log", "b.log", "c.log"] {
                std::fs::write(p(name), format!("{name}\n")).unwrap();
            }
            let mut fs = FileSource::new(vec![p("*.log")], TelemetryFormat::Raw, false);
            fs.limit_next_pass(Some(ONE_FILE), Default::default());
            pass_over_listed(&mut fs).await;
            // What waited at b.log had the inode c.log has now.
            let c = Waiting::of(&std::fs::metadata(p("c.log")).unwrap());
            let was = fs.cursors.get_mut(&p("b.log")).unwrap();
            let was = was.waiting.as_mut().unwrap();
            (was.dev, was.inode) = c.file();
            match what {
                "device" => was.dev += 1,
                _ => was.size = c.size + 1,
            }
            pass_over_listed(&mut fs).await;
            assert_eq!(fs.take_lost_while_left().lost, 1, "{what}");
        }
    }

    #[cfg(unix)]
    const ONE_FILE: PassLimit = PassLimit {
        files: 1,
        bytes: 1 << 30,
    };

    /// One pass over what the patterns match now, as `run` makes it: the
    /// lines it returned.
    #[cfg(unix)]
    async fn pass_over_listed(fs: &mut FileSource) -> Vec<String> {
        let listed = fs.discover_sources().await.unwrap();
        let paths: Vec<String> = listed.into_iter().map(|s| s.source_name).collect();
        pass_over_all(fs, &paths).await.concat()
    }
}
