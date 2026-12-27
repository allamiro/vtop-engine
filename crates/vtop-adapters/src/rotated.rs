//! Re-reading a failed range from a file that has left its path (#621).
//!
//! The file adapter keeps one cursor per PATH. When a batch fails, its range
//! is handed back and re-read from the path - which only works while the file
//! the range was read from is still there. Log rotation moves it: `app.log`
//! becomes `app.log.1` (and later `app.log.1.gz`, or nothing), and a new file
//! takes the path. The rewind used to be refused, loudly, and the range was
//! never archived unless the rotated name happened to match a source pattern.
//!
//! Two ways back to the bytes, tried in this order:
//!
//! 1. **A held descriptor.** While ranges read from a file are not yet
//!    committed, the adapter keeps a descriptor open on it ([`HeldFile`]). A
//!    rename does not affect an open descriptor, and neither does an unlink:
//!    the bytes stay readable through it until it is closed, so this works
//!    even after the rotated file has been compressed and removed. It does not
//!    survive a restart.
//! 2. **The rotated-to path.** Across a restart there is no descriptor, so the
//!    adapter looks for the file where rotation leaves it: the other entries
//!    of the path's own directory, and every file the source's patterns
//!    match ([`find`]). This works as long as the rotated file still exists
//!    under some name.
//!
//! Either way the file must be PROVEN to be the one the range was read from
//! before a byte is read from it ([`proves`]): the same inode, the same first
//! page (the fingerprint the range's marker recorded, #578), the same page
//! below the marker's position when it recorded one (#620), and no shorter
//! than it was when the range was read. A commit counts towards a held file
//! only by the same content test ([`HeldFile::holds`]). A `copytruncate` copy fails this by
//! design - it has a new inode, and a fingerprint and a length are not proof
//! of identity - so a range read before a `copytruncate` is still refused.
//!
//! The descriptors are bounded: at most [`MAX_HELD_FILES`] in all, and one on
//! a file that has left its path is closed [`HOLD_FOR`] after it was last used
//! unless a re-read through it is in progress.
//!
//! The same descriptors finish a file that was renamed to a name no source
//! pattern matches, with what had not been read of it: they are kept after
//! their ranges are committed too. See `file_source::follow`.

use crate::continuity::{self, Identity, Tail};
use chrono::{DateTime, Utc};
use std::collections::HashMap;
use std::path::PathBuf;
use std::time::{Duration, Instant};
use vtop_core::types::{ContentFingerprint, PrefixDigest};

/// The most descriptors the file adapter keeps open for re-reads, counting
/// both the files cursors are reading and the files that have left their
/// paths. Past it, a file is not held and a failed range falls back to the
/// search ([`find`]); a held rotated file with no re-read in progress gives
/// way first, oldest first.
pub(crate) const MAX_HELD_FILES: usize = 128;

/// How long a descriptor on a file that has left its path is kept after it
/// was last used, when no re-read through it is in progress. A descriptor on a
/// removed file keeps its disk space allocated until it is closed, so it is
/// not kept for ever on the chance that a range read from it fails later.
pub(crate) const HOLD_FOR: Duration = Duration::from_secs(60 * 60);

/// How long a file that was renamed to a name no source pattern matches is
/// still looked at after it last grew: its writer goes on writing to it until
/// it opens the path again.
pub(crate) const LINGER: Duration = Duration::from_secs(60);

/// How many entries of the path's directory a search looks at, at most.
const MAX_SCAN: usize = 10_000;

/// A descriptor kept open on a file the adapter read ranges from.
#[derive(Debug)]
pub(crate) struct HeldFile {
    pub file: std::fs::File,
    pub inode: u64,
    /// The fingerprint of its first bytes, taken through this descriptor.
    /// `None` while the file was empty: nothing of it has been read.
    pub content: Option<ContentFingerprint>,
    /// The highest byte handed out from it.
    pub read_end: u64,
    /// The highest byte committed from it.
    pub committed: u64,
    /// The longest it has been seen to be. An append-only file never gets
    /// shorter, so a re-read through a descriptor now shorter than this would
    /// read a truncated file as if it were the range (review of #621).
    pub min_len: u64,
    /// The page that ends where a read of it last stopped, or where a range
    /// proven against it ends (#620): a rewrite that keeps the first page
    /// changes it.
    pub tail: Option<Tail>,
    /// The earliest ctime a read saw through which this descriptor was taken, or
    /// while it was held. `None` until one did.
    pub since: Option<DateTime<Utc>>,
    pub touched: Instant,
    /// When a read of it last returned records; `None` if none has. Of the
    /// descriptors kept only in case their file is renamed, the one with the
    /// oldest gives way first.
    pub fed: Option<Instant>,
}

/// [`HeldFile::was_held_at`] for a descriptor that is held [`HeldFile::since`].
pub(crate) fn held_at(since: Option<DateTime<Utc>>, seen: Option<DateTime<Utc>>) -> bool {
    since.zip(seen).is_some_and(|(since, seen)| since <= seen)
}

impl HeldFile {
    pub fn new(
        file: std::fs::File,
        inode: u64,
        content: impl Into<Option<ContentFingerprint>>,
        read_end: u64,
        committed: u64,
        min_len: u64,
    ) -> Self {
        Self {
            file,
            inode,
            content: content.into(),
            read_end,
            committed,
            min_len: min_len.max(read_end),
            tail: None,
            since: None,
            touched: Instant::now(),
            fed: None,
        }
    }

    /// How long the file is now; `None` when that could not be looked up.
    pub fn len(&self) -> Option<u64> {
        self.file.metadata().ok().map(|md| md.len())
    }

    /// Whether a range whose marker recorded `content` (its first page) and
    /// `tail` (the page ending where it ends) was read from the content this
    /// descriptor reaches NOW, not merely from its inode (review of #621): a
    /// file rewritten in place keeps the inode, and a late commit of its old
    /// content must not count as archiving the new. A marker without a
    /// first-page fingerprint proves nothing and answers no.
    pub fn holds(&self, content: Option<&ContentFingerprint>, tail: Option<&Tail>) -> bool {
        let Some(content) = content else {
            return false;
        };
        continuity::proves(
            &self.file,
            &Identity {
                inode: self.inode,
                contents: &[content],
                tails: tail.as_slice(),
                min_len: tail.map_or(0, |tail| tail.end),
            },
        )
    }

    /// A read of it that saw the ctime `seen` has just been made.
    pub fn read_at(&mut self, seen: Option<DateTime<Utc>>) {
        self.since = match (self.since, seen) {
            (Some(since), Some(seen)) => Some(since.min(seen)),
            (since, seen) => since.or(seen),
        };
    }

    /// Whether this descriptor was on the file that a range was read from when
    /// that had the ctime `seen`. That file's inode is then its own, whatever its
    /// times say by now. A descriptor taken later can be on a new file that has
    /// the inode of the range's.
    pub fn was_held_at(&self, seen: Option<DateTime<Utc>>) -> bool {
        held_at(self.since, seen)
    }

    /// Whether the times of the file leave it to be the one that had the ctime
    /// `seen` at a read.
    pub fn can_be_of(&self, seen: Option<DateTime<Utc>>) -> bool {
        self.was_held_at(seen) || !continuity::made_after(&self.file, seen)
    }

    /// The file was seen at least `len` bytes long.
    pub fn seen_len(&mut self, len: u64) {
        self.min_len = self.min_len.max(len);
    }

    /// Whether a range handed out from it is not committed yet.
    pub fn outstanding(&self) -> bool {
        self.committed < self.read_end
    }

    /// Note a commit of a range of this file ending at `end`.
    pub fn committed_to(&mut self, end: u64) {
        self.committed = self.committed.max(end);
        self.touched = Instant::now();
    }

    /// Whether this descriptor still reaches the file a range was read from,
    /// as [`proves`] tests it; an error when it does not answer.
    pub fn judge(
        &self,
        content: &ContentFingerprint,
        size_when_read: u64,
        start: u64,
        tail: Option<&Tail>,
    ) -> std::io::Result<bool> {
        continuity::judge(
            &self.file,
            &Identity {
                inode: self.inode,
                contents: &[content],
                tails: tail.as_slice(),
                min_len: size_when_read.max(start),
            },
        )
    }
}

/// Where the re-read of a rotated file stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Replay {
    /// The next byte to re-read.
    pub read_byte: u64,
    /// A read found nothing more: what is left is waiting on commits.
    pub drained: bool,
}

/// How far a file that left its path is followed to its end, when no source
/// pattern matches the name it has now.
#[derive(Debug)]
pub(crate) struct Follow {
    /// The first byte not read of it when it left the path.
    pub from: u64,
    /// No source pattern was found to match its new name since it left. Until
    /// then nothing is read from it: under a listed name it is a source, and
    /// would be archived twice.
    pub unlisted: bool,
    /// A read has reached its end once: from then on it takes turns with the
    /// file at the path.
    pub ended: bool,
    /// The file at the path is read next, not this one.
    pub yields: bool,
    /// Its length when it was last looked at.
    pub looked: u64,
    /// When it left the path, or was last found longer.
    pub grew: Instant,
    /// Since when reading it has failed for a reason that can pass.
    pub failing: Option<Instant>,
}

impl Follow {
    pub fn new(from: u64) -> Self {
        Self {
            from,
            unlisted: false,
            ended: false,
            yields: false,
            looked: from,
            grew: Instant::now(),
            failing: None,
        }
    }
}

/// A file that has left the path its ranges were read under, kept so a range
/// read from it can be read again, or so that it can be read to its end.
#[derive(Debug)]
pub(crate) struct RotatedFile {
    /// The source path the ranges were read under; re-read ranges carry it.
    pub path: String,
    pub held: HeldFile,
    /// `None` until a range is handed back, or the file is followed.
    pub replay: Option<Replay>,
    /// Set while it is read on to its end.
    pub follow: Option<Follow>,
    /// A position up to which every byte was read, and the digest of all below it.
    pub below: Option<(u64, PrefixDigest)>,
}

impl RotatedFile {
    pub fn new(path: impl Into<String>, held: HeldFile, replay: Option<Replay>) -> Self {
        Self {
            path: path.into(),
            held,
            replay,
            follow: None,
            below: None,
        }
    }

    /// The same file, to be read on to its end from `from` unless a source
    /// pattern matches its new name.
    pub fn followed(mut self, from: u64) -> Self {
        self.follow = Some(Follow::new(from));
        self
    }

    /// Whether its descriptor is needed for bytes not read yet.
    pub fn needed(&self) -> bool {
        self.replaying() || self.follow.as_ref().is_some_and(|follow| !follow.unlisted)
    }

    /// The next read of it is of bytes handed out before, a range that
    /// failed, and not of bytes never read.
    pub fn rereading(&self) -> bool {
        self.replay
            .is_some_and(|replay| replay.read_byte < self.held.read_end)
    }

    /// A range of it is being re-read and the read has not reached its end.
    pub fn replaying(&self) -> bool {
        self.replay.is_some_and(|replay| !replay.drained)
    }

    /// Nothing read from it waits on a re-read or a commit any more.
    pub fn resolved(&self) -> bool {
        let handed_out = self
            .replay
            .map_or(self.held.read_end, |replay| replay.read_byte)
            .max(self.held.read_end);
        !self.replaying() && self.held.committed >= handed_out
    }

    /// Hand the range from `start` back: the next re-read starts there - never
    /// forward of a re-read already behind it, and never below what is
    /// committed from this file, as a rewind of a file still at its path
    /// never goes below its committed point (review of #621: a re-read left
    /// behind a commit that landed after it re-archived that commit's bytes).
    pub fn rewind(&mut self, start: u64) {
        let read_byte = self
            .replay
            .map_or(start, |replay| replay.read_byte.min(start))
            .max(self.held.committed);
        // A handed-back range precedes the replacement file even if the
        // previous read reached EOF and yielded its next turn.
        if let Some(follow) = self.follow.as_mut() {
            follow.yields = false;
            follow.ended = false;
            follow.failing = None;
        }
        self.replay = Some(Replay {
            read_byte,
            drained: false,
        });
        self.held.touched = Instant::now();
    }

    /// Raise what is known to be committed from this file - a commit of a
    /// range of it, or what recovery learns from the ledger: a re-read never
    /// starts below it.
    pub fn raise_floor(&mut self, end: u64) {
        self.held.committed_to(end);
        if let Some(replay) = self.replay.as_mut() {
            replay.read_byte = replay.read_byte.max(self.held.committed);
        }
    }
}

/// Whether `file` is PROVEN to be the file a range was read from: the inode
/// the range's marker recorded, the first bytes its fingerprint covers, at
/// least as long as the file was when the range was read (an append-only file
/// never shrinks), and long enough to hold the range's start. When the marker
/// also recorded the page ending at its position (`tail`, #620), the file
/// must still hold those bytes there: neither a rewrite that kept the first
/// page nor a reused inode whose file starts like the old one is the file.
/// Anything less, and nothing is read from it.
///
/// This is [`continuity::proves`], the one positive-identity test, with the
/// range's evidence: the range must also fit, so the length is at least its
/// start.
pub(crate) fn proves(
    file: &std::fs::File,
    inode: u64,
    content: &ContentFingerprint,
    size_when_read: u64,
    start: u64,
    tail: Option<&Tail>,
) -> bool {
    continuity::proves(
        file,
        &Identity {
            inode,
            contents: &[content],
            tails: tail.as_slice(),
            min_len: size_when_read.max(start),
        },
    )
}

/// Look for the file a range was read from where rotation leaves it: the
/// entries of `path`'s own directory (`app.log.1`, `app.log-20261111`), then
/// every file the source's `patterns` match (an `olddir` that is configured
/// as a source). Only files on the directory's filesystem with the range's
/// inode are opened, and only one [`proves`] to be the file is returned, with
/// a descriptor that stays on it whatever happens to its name next. It was
/// `min_len` bytes long at least, and is not one that `is_new`: a new file with
/// its inode ([`crate::new_file`]).
pub(crate) fn find(
    path: &str,
    patterns: &[String],
    inode: u64,
    content: &ContentFingerprint,
    min_len: u64,
    tail: Option<&Tail>,
    is_new: impl Fn(&std::fs::File) -> bool,
) -> Option<(PathBuf, std::fs::File)> {
    #[cfg(unix)]
    {
        search(path, patterns, inode, content, min_len, tail, is_new)
    }
    // Without inode numbers nothing can be proven to be the file.
    #[cfg(not(unix))]
    {
        let _ = (path, patterns, inode, content, min_len, tail, is_new);
        None
    }
}

#[cfg(unix)]
fn search(
    path: &str,
    patterns: &[String],
    inode: u64,
    content: &ContentFingerprint,
    min_len: u64,
    tail: Option<&Tail>,
    is_new: impl Fn(&std::fs::File) -> bool,
) -> Option<(PathBuf, std::fs::File)> {
    let (names, _) = named(path, patterns, inode);
    names.into_iter().find_map(|candidate| {
        let file = continuity::open_regular(&candidate).ok()?;
        let is = proves(&file, inode, content, min_len, 0, tail) && !is_new(&file);
        is.then_some((candidate, file))
    })
}

/// Where the file `inode` that was read at `path` may be now: the names in its
/// directory and those the source's `patterns` match that are regular files of
/// that inode. With an error the directory could not be looked through, and the
/// file can be there under a name that is not among them.
pub(crate) fn named(
    path: &str,
    patterns: &[String],
    inode: u64,
) -> (Vec<PathBuf>, Option<std::io::Error>) {
    Names::default().of(path, patterns, inode)
}

/// What [`named`] looks through: the entries of the directories asked about
/// and the files the patterns match, listed at the first question. Kept for
/// several questions, it is as old as that: a file can have been renamed since.
#[derive(Debug, Default)]
pub(crate) struct Names {
    /// By device and inode.
    dirs: HashMap<PathBuf, HashMap<(u64, u64), Vec<PathBuf>>>,
    matched: Option<HashMap<(u64, u64), Vec<PathBuf>>>,
    /// Why the directory asked about last could not be listed to its end.
    #[cfg(unix)]
    unlisted: Option<std::io::Error>,
}

impl Names {
    /// Whether nothing was listed yet.
    pub(crate) fn is_unread(&self) -> bool {
        self.dirs.is_empty() && self.matched.is_none()
    }

    pub(crate) fn of(
        &mut self,
        path: &str,
        patterns: &[String],
        inode: u64,
    ) -> (Vec<PathBuf>, Option<std::io::Error>) {
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            use std::path::Path;
            let dir = Path::new(path)
                .parent()
                .filter(|dir| !dir.as_os_str().is_empty())
                .unwrap_or(Path::new("."));
            // Inode numbers are per filesystem, and a rename never crosses one.
            let dev = match std::fs::metadata(dir) {
                Ok(md) => md.dev(),
                Err(error) => return (Vec::new(), Some(error)),
            };
            let names = self.candidates(dir, patterns, inode, dev);
            let unlisted = self.unlisted.take().map(|error| {
                // Not kept: the next question is to hear of it too.
                self.dirs.remove(dir);
                let why = format!("{} cannot be listed: {error}", dir.display());
                std::io::Error::new(error.kind(), why)
            });
            (names, unlisted)
        }
        // Without inode numbers nothing can be the file.
        #[cfg(not(unix))]
        {
            let _ = (path, patterns, inode);
            (Vec::new(), None)
        }
    }

    /// The paths [`search`] opens: the entries of `dir` and the files the
    /// source's `patterns` match that are regular files with the range's
    /// `inode` on `dir`'s filesystem (`dev`), each path once, the directory's
    /// own first.
    ///
    /// [`proves`] makes the final decision; this keeps the search from opening
    /// anything else (a FIFO, a file of another inode, a file on another
    /// filesystem). Since `open_regular` stopped blocking on a FIFO (#938), an
    /// extra open no longer shows in what [`find`] returns, so this filter is
    /// tested on its own.
    #[cfg(unix)]
    fn candidates(
        &mut self,
        dir: &std::path::Path,
        patterns: &[String],
        inode: u64,
        dev: u64,
    ) -> Vec<PathBuf> {
        use std::os::unix::fs::MetadataExt;
        if !self.dirs.contains_key(dir) {
            let mut listed: HashMap<_, Vec<PathBuf>> = HashMap::new();
            let entries = std::fs::read_dir(dir).map_err(|error| self.unlisted = Some(error));
            for entry in entries.into_iter().flatten().take(MAX_SCAN) {
                let entry = match entry {
                    Ok(entry) => entry,
                    Err(error) => {
                        self.unlisted = Some(error);
                        continue;
                    }
                };
                // An entry that is no file, as a mount that does not answer,
                // is not the one looked for.
                if entry.file_type().is_ok_and(|kind| !kind.is_file()) {
                    continue;
                }
                match entry.metadata() {
                    Ok(md) if md.is_file() => {
                        let of = listed.entry((md.dev(), md.ino())).or_default();
                        of.push(entry.path());
                    }
                    Ok(_) => {}
                    // Removed since it was listed.
                    Err(error) if crate::continuity::settles(&error) => {}
                    Err(error) => self.unlisted = Some(error),
                }
            }
            self.dirs.insert(dir.to_owned(), listed);
        }
        let matched = self.matched.get_or_insert_with(|| {
            let mut listed: HashMap<_, Vec<PathBuf>> = HashMap::new();
            for found in patterns.iter().filter_map(|p| glob::glob(p).ok()).flatten() {
                let Ok(found) = found else { continue };
                if let Some(md) = std::fs::metadata(&found).ok().filter(|md| md.is_file()) {
                    let of = listed.entry((md.dev(), md.ino())).or_default();
                    if !of.contains(&found) {
                        of.push(found);
                    }
                }
            }
            listed
        });
        let of = &(dev, inode);
        let in_dir = self.dirs.get(dir).and_then(|listed| listed.get(of));
        let mut candidates = in_dir.cloned().unwrap_or_default();
        for found in matched.get(of).into_iter().flatten() {
            if !candidates.contains(found) {
                candidates.push(found.clone());
            }
        }
        candidates
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[cfg(unix)]
    use std::io::Write;
    #[cfg(unix)]
    use std::os::unix::fs::MetadataExt;

    #[cfg(unix)]
    /// A file of `bytes` in `dir` named `name`: its inode and the fingerprint
    /// of its first page.
    fn file_in(
        dir: &std::path::Path,
        name: &str,
        bytes: &[u8],
    ) -> (PathBuf, u64, ContentFingerprint) {
        let path = dir.join(name);
        let mut file = std::fs::File::create(&path).unwrap();
        file.write_all(bytes).unwrap();
        let inode = std::fs::metadata(&path).unwrap().ino();
        (path, inode, ContentFingerprint::of(bytes).unwrap())
    }

    #[cfg(unix)]
    fn fifo_in(dir: &std::path::Path, name: &str) -> PathBuf {
        let path = dir.join(name);
        crate::make_fifo(&path);
        path
    }

    #[cfg(unix)]
    /// Run `search` on its own thread and fail instead of hanging when it
    /// does not finish: a search that opens a FIFO waits for a writer.
    fn finishes<T: Send + 'static>(search: impl FnOnce() -> T + Send + 'static) -> T {
        let (done, result) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let _ = done.send(search());
        });
        result
            .recv_timeout(Duration::from_secs(10))
            .expect("the search did not finish")
    }

    #[cfg(unix)]
    #[test]
    fn a_length_the_file_was_seen_at_is_kept_and_never_lowered() {
        let dir = tempfile::tempdir().unwrap();
        let (path, inode, content) = file_in(dir.path(), "app.log", b"one\ntwo\n");
        let mut held = HeldFile::new(std::fs::File::open(path).unwrap(), inode, content, 8, 0, 8);
        assert_eq!(held.min_len, 8);
        held.seen_len(100);
        assert_eq!(held.min_len, 100, "seen longer");
        held.seen_len(40);
        assert_eq!(held.min_len, 100, "an append-only file never gets shorter");
    }

    /// A descriptor stands for the ranges read while it was held, the first one
    /// it was taken with included, also when the clock was set back meanwhile.
    #[cfg(unix)]
    #[test]
    fn a_descriptor_was_held_at_the_reads_from_its_first_one_on() {
        let dir = tempfile::tempdir().unwrap();
        let (path, inode, content) = file_in(dir.path(), "app.log", b"one\n");
        let file = std::fs::File::open(path).unwrap();
        let made = continuity::born(&file).expect("a birth time");
        let at = |secs| Some(made + chrono::Duration::seconds(secs));
        let mut held = HeldFile::new(file, inode, content, 4, 0, 4);
        assert!(!held.was_held_at(at(9)), "no read of it is known");
        for (seen, since) in [(None, None), (at(9), at(9)), (None, at(9)), (at(20), at(9))] {
            held.read_at(seen);
            assert_eq!(held.since, since);
        }
        assert!(held.was_held_at(at(9)) && held.was_held_at(at(12)));
        assert!(!held.was_held_at(at(8)) && !held.was_held_at(None));
        held.read_at(at(-5));
        assert!(held.was_held_at(at(-5)), "the clock was set back");
        assert!(held.can_be_of(at(-5)), "it was held then");
        assert!(!held.can_be_of(at(-6)), "the file was made after that");
        assert!(held.can_be_of(None), "a row from before the ctime was kept");
    }

    /// The file a range was read from is found under the name rotation gave
    /// it, and only when it is proven to be that file.
    #[cfg(unix)]
    #[test]
    fn a_file_is_found_where_rotation_left_it_and_only_when_proven() {
        let dir = tempfile::tempdir().unwrap();
        let at = dir.path().join("app.log");
        let (_, inode, content) = file_in(dir.path(), "app.log", b"one\ntwo\n");
        let rotated = dir.path().join("app.log.1");
        std::fs::rename(&at, &rotated).unwrap();
        // A new file at the path, and another file nobody asked about.
        std::fs::write(&at, b"fresh\n").unwrap();
        std::fs::write(dir.path().join("other.log"), b"one\ntwo\n").unwrap();

        let path = at.to_string_lossy().into_owned();
        let (found, file) = find(&path, &[], inode, &content, 8, None, |_| false).expect("found");
        assert_eq!(found, rotated);
        assert_eq!(file.metadata().unwrap().ino(), inode);

        // The name is not what proves it: another first page is not the file.
        let other = ContentFingerprint::of(b"NOPE\n").unwrap();
        assert!(find(&path, &[], inode, &other, 8, None, |_| false).is_none());
        // Nor is a file shorter than it was when the range was read.
        assert!(find(&path, &[], inode, &content, 9, None, |_| false).is_none());
        // Nor is one that is a new file.
        assert!(find(&path, &[], inode, &content, 8, None, |_| true).is_none());
        // Another inode is not the file whatever it holds.
        assert!(find(&path, &[], inode + 1_000_000, &content, 8, None, |_| false).is_none());
    }

    /// An entry of the directory that cannot be looked at may be the file: that
    /// is no answer. One that is known to be no file is passed over.
    #[cfg(unix)]
    #[test]
    fn an_entry_that_cannot_be_looked_at_is_no_answer() {
        use std::os::unix::fs::PermissionsExt;
        for with_file in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let logs = dir.path().join("logs");
            std::fs::create_dir_all(logs.join("a-directory")).unwrap();
            if with_file {
                file_in(&logs, "app.log.1", b"one\ntwo\n");
            }
            let mode = |mode| {
                std::fs::set_permissions(&logs, std::fs::Permissions::from_mode(mode)).unwrap();
            };
            // Its names can be read, and nothing else of its entries.
            mode(0o444);
            if std::fs::metadata(logs.join("a-directory")).is_ok() {
                mode(0o755);
                return; // no mode stops this user
            }
            let mut names = Names::default();
            let path = logs.join("app.log").to_string_lossy().into_owned();
            let (found, unlisted) = names.of(&path, &[], u64::MAX);
            mode(0o755);
            assert_eq!(found, Vec::<PathBuf>::new());
            let unlisted = unlisted.map(|error| error.kind());
            let refused = with_file.then_some(std::io::ErrorKind::PermissionDenied);
            assert_eq!(unlisted, refused, "with a file: {with_file}");
        }
    }

    /// An `olddir` that is configured as a source is searched by its pattern.
    #[cfg(unix)]
    #[test]
    fn a_file_rotated_into_another_directory_is_found_by_the_sources_patterns() {
        let dir = tempfile::tempdir().unwrap();
        let old = dir.path().join("old");
        std::fs::create_dir(&old).unwrap();
        let at = dir.path().join("app.log");
        let (_, inode, content) = file_in(dir.path(), "app.log", b"one\ntwo\n");
        std::fs::rename(&at, old.join("app.log.1")).unwrap();
        std::fs::write(&at, b"fresh\n").unwrap();

        let path = at.to_string_lossy().into_owned();
        assert!(
            find(&path, &[], inode, &content, 8, None, |_| false).is_none(),
            "not in the path's own directory"
        );
        let patterns = [
            "/no/such/dir/*.log".to_string(),
            "[".to_string(), // not a pattern at all
            old.join("*.1").to_string_lossy().into_owned(),
        ];
        let (found, _) =
            find(&path, &patterns, inode, &content, 8, None, |_| false).expect("found");
        assert_eq!(found, old.join("app.log.1"));
        // Listed by the directory scan and by a pattern, it is one candidate.
        let again = [dir.path().join("*").to_string_lossy().into_owned()];
        let rotated = dir.path().join("app.log.1");
        std::fs::rename(old.join("app.log.1"), &rotated).unwrap();
        let (found, _) = find(&path, &again, inode, &content, 8, None, |_| false).expect("found");
        assert_eq!(found, rotated);
    }

    /// The search finishes over a directory and a pattern holding FIFOs.
    /// Opening a FIFO with a plain open waits for a writer that never comes;
    /// since `open_regular` (#938) it no longer can, so this test no longer
    /// shows whether a FIFO was opened, only that the search ends. That
    /// nothing but a regular file with the range's inode is opened is pinned
    /// on [`candidates`] by the tests below.
    #[cfg(unix)]
    #[test]
    fn the_search_finishes_over_a_directory_and_a_pattern_holding_fifos() {
        let dir = tempfile::tempdir().unwrap();
        let old = dir.path().join("old");
        std::fs::create_dir(&old).unwrap();
        let (_, _, content) = file_in(dir.path(), "app.log", b"one\ntwo\n");
        fifo_in(dir.path(), "a.fifo");
        fifo_in(&old, "b.fifo");

        let path = dir.path().join("app.log").to_string_lossy().into_owned();
        let patterns = vec![old.join("*").to_string_lossy().into_owned()];
        // An inode nothing has: every entry is looked at and none is opened.
        let found = finishes(move || {
            find(&path, &patterns, u64::MAX, &content, 8, None, |_| false).map(|(found, _)| found)
        });
        assert_eq!(found, None);
    }

    /// A directory with the rotated file (`app.log.1`) and, beside it, a
    /// regular file of another inode with the same bytes, a subdirectory and
    /// a FIFO: the rotated path, its inode and the directory's device.
    #[cfg(unix)]
    fn rotated_among_others(dir: &std::path::Path) -> (PathBuf, u64, u64) {
        let (at, inode, _) = file_in(dir, "app.log", b"one\ntwo\n");
        let rotated = dir.join("app.log.1");
        std::fs::rename(&at, &rotated).unwrap();
        file_in(dir, "other.log", b"one\ntwo\n");
        std::fs::create_dir(dir.join("sub")).unwrap();
        fifo_in(dir, "a.fifo");
        let dev = std::fs::metadata(dir).unwrap().dev();
        (rotated, inode, dev)
    }

    /// Of everything in the directory, only the regular file with the range's
    /// inode on the directory's filesystem is a candidate: each of the three
    /// conditions is needed on its own.
    #[cfg(unix)]
    #[test]
    fn only_regular_files_of_the_ranges_inode_on_its_filesystem_are_candidates() {
        let dir = tempfile::tempdir().unwrap();
        let (rotated, inode, dev) = rotated_among_others(dir.path());

        assert_eq!(
            Names::default().candidates(dir.path(), &[], inode, dev),
            vec![rotated],
            "only the rotated file: not the other file, the subdirectory or the FIFO"
        );
        // The device alone keeps out a file that has the inode and is regular.
        assert_eq!(
            Names::default().candidates(dir.path(), &[], inode, dev.wrapping_add(1)),
            Vec::<PathBuf>::new(),
            "nothing is on another device"
        );
        // The inode alone keeps out every regular file on the device.
        let inodes: Vec<u64> = std::fs::read_dir(dir.path())
            .unwrap()
            .map(|entry| entry.unwrap().metadata().unwrap().ino())
            .collect();
        let unused = inodes.iter().copied().max().unwrap().wrapping_add(1);
        assert!(!inodes.contains(&unused), "{unused} is an entry's inode");
        assert_eq!(
            Names::default().candidates(dir.path(), &[], unused, dev),
            Vec::<PathBuf>::new(),
            "no entry has inode {unused}"
        );
    }

    /// A file the directory scan lists and a pattern matches again is one
    /// candidate, and a pattern adds nothing that is not the file.
    #[cfg(unix)]
    #[test]
    fn a_file_found_by_the_scan_and_by_a_pattern_is_one_candidate() {
        let dir = tempfile::tempdir().unwrap();
        let (rotated, inode, dev) = rotated_among_others(dir.path());
        let patterns = [dir.path().join("*").to_string_lossy().into_owned()];
        assert_eq!(
            Names::default().candidates(dir.path(), &patterns, inode, dev),
            vec![rotated]
        );
    }

    /// A file a pattern matches is a candidate only when it is the file.
    #[cfg(unix)]
    #[test]
    fn a_pattern_match_that_is_not_the_file_is_not_a_candidate() {
        let dir = tempfile::tempdir().unwrap();
        let search = dir.path().join("search");
        let elsewhere = dir.path().join("elsewhere");
        let kept = dir.path().join("kept");
        for made in [&search, &elsewhere, &kept] {
            std::fs::create_dir(made).unwrap();
        }
        // The range's file is in neither the scanned directory nor the
        // pattern's; the pattern matches only a file of another inode.
        let (_, inode, _) = file_in(&kept, "app.log.1", b"one\ntwo\n");
        let (_, other, _) = file_in(&elsewhere, "other.log", b"one\ntwo\n");
        assert_ne!(other, inode);
        let dev = std::fs::metadata(&search).unwrap().dev();
        let patterns = [elsewhere.join("*").to_string_lossy().into_owned()];
        assert_eq!(
            Names::default().candidates(&search, &patterns, inode, dev),
            Vec::<PathBuf>::new()
        );
    }

    /// The directory's own entries come first, then what the patterns add;
    /// two paths of one inode are two candidates (either one proves).
    #[cfg(unix)]
    #[test]
    fn a_file_in_another_directory_is_listed_after_the_directorys_own() {
        let dir = tempfile::tempdir().unwrap();
        let old = dir.path().join("old");
        std::fs::create_dir(&old).unwrap();
        let (at, inode, _) = file_in(dir.path(), "app.log", b"one\ntwo\n");
        let moved = old.join("app.log.1");
        std::fs::rename(&at, &moved).unwrap();
        let linked = dir.path().join("app.log.2");
        std::fs::hard_link(&moved, &linked).unwrap();
        let dev = std::fs::metadata(dir.path()).unwrap().dev();
        let patterns = [old.join("*").to_string_lossy().into_owned()];
        assert_eq!(
            Names::default().candidates(dir.path(), &patterns, inode, dev),
            vec![linked, moved]
        );
    }
}
