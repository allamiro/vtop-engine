//! Finishing a file that was renamed to a name no source pattern matches.
//!
//! WHY. The source keeps one cursor per path. When `app.log` is renamed to
//! `app.log.1` and only `app.log` is a source, the next read of the path finds
//! another file and starts it at byte 0. What had not been read of the old one
//! by then was never read, and nothing said so.
//!
//! The descriptor kept to read a failed range again (#621, see
//! [`crate::rotated`]) is therefore kept after its ranges are committed too:
//! a rename, a removal or a compression of the file does not affect it. Before
//! each pass ([`FileSource::follow_departures`]):
//!
//! 1. A held file whose path is gone, or names another file, has left it. If a
//!    pattern matches a name it has now, it is a source there and is resumed
//!    there ([`FileSource::adopt_renamed`]). Read through the descriptor as
//!    well, its lines would be archived twice.
//! 2. Otherwise it is read on from the cursor's position to its end, before
//!    the file now at the path. That one is opened at once and held, so that a
//!    second rename during a long read loses nothing either.
//! 3. At its end it is looked at for [`rotated::LINGER`] more: a writer goes
//!    on writing to it until it opens the path again.
//!
//! What is read this way is archived as a re-read of a rotated file is: under
//! the path it was read at first, with its own inode and offsets.
//!
//! NOT COVERED. A file no descriptor is kept on: past the limit, not read yet,
//! or left by an earlier process. What is missing then is reported
//! ([`FileSource::report_unheld`], and [`FileSource::report_left_behind`] at a
//! start), not read.

use super::*;
use std::collections::HashSet;
use std::fs::File;

/// How many files left with unread bytes one report names. The rest are
/// counted.
const MAX_NAMED: usize = 100;

/// The longest rest of a file that is looked through for a newline, to tell a
/// last line without one from lines that are missing.
#[cfg(unix)]
const MAX_LAST_LINE: u64 = 1024 * 1024;

/// How much a file can have been longer than what is archived of it, when it
/// was last read, for the rest to be taken for a last line without a newline.
#[cfg(unix)]
const MAX_UNSEEN_LINE: u64 = 64 * 1024;

/// A file that left its path is dealt with: it was read to its end, or what is
/// missing of it was said. Kept with the cursor that still names it until
/// another file is at the path, so that the read that finds that one does not
/// say of this one that it was lost ([`FileSource::note_unheld`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Settled {
    /// The first byte not read of it.
    from: u64,
    /// Its length then. Longer, it was written to afterwards.
    len: u64,
}

/// A file that another one replaced at its path while no descriptor was kept
/// on it.
#[derive(Debug)]
pub(super) struct Unheld {
    path: String,
    inode: u64,
    /// The first byte not read of it.
    from: u64,
    settled: Option<Settled>,
    pages: continuity::Pages,
    /// Its ctime when it was last read.
    ctime: Option<DateTime<Utc>>,
}

/// What recovery committed of the files their paths' cursors do not name, at
/// most [`MAX_DEPARTED`] of them.
#[derive(Debug, Default)]
pub(super) struct RecoveredFiles {
    files: Vec<Recovered>,
    /// How many more there were.
    unkept: usize,
    /// The ranges this start named in the log and did not commit.
    named: Vec<Named>,
}

/// A failed range that nothing reads again ([`FileSource::range_refused`]), or
/// a VERIFIED one that is not committed ([`FileSource::range_held_back`]).
#[derive(Debug)]
struct Named {
    path: String,
    inode: u64,
    start: u64,
    end: u64,
    /// How long the file was when the range was read.
    size: u64,
    /// Its object is in the archive.
    verified: bool,
}

/// How many of the bytes from `from` to `to` are in one of `ranges`, which are
/// in the order of their starts.
#[cfg(unix)]
fn bytes_in<'a>(ranges: impl Iterator<Item = &'a Named>, from: u64, to: u64) -> u64 {
    let (mut at, mut bytes) = (from, 0);
    for range in ranges {
        let (start, end) = (range.start.max(at), range.end.min(to));
        if start < end {
            bytes += end - start;
            at = end;
        }
    }
    bytes
}

/// One such file, archived from `start` to `end`.
#[derive(Debug)]
struct Recovered {
    path: String,
    inode: u64,
    start: u64,
    end: u64,
    /// The longest it was when a batch of it was read.
    size: u64,
    pages: continuity::Pages,
    /// Its ctime when the batch that ends at `end` was read.
    ctime: Option<DateTime<Utc>>,
    /// Some of it is not committed ([`FileSource::range_waits`]).
    waits: bool,
}

impl RecoveredFiles {
    /// Add a range of a file. Of ranges with a gap between them the lowest
    /// counts: the bytes in the gap are still to be reported.
    fn add(&mut self, range: Recovered) {
        let same = |file: &&mut Recovered| file.path == range.path && file.inode == range.inode;
        let Some(file) = self.files.iter_mut().find(same) else {
            if self.files.len() < MAX_DEPARTED {
                self.files.push(range);
            } else {
                self.unkept += 1;
            }
            return;
        };
        let size = file.size.max(range.size);
        let waits = file.waits || range.waits;
        let joins = range.start <= file.end && file.start <= range.end;
        if joins {
            let start = file.start.min(range.start);
            if range.end > file.end {
                *file = range;
            }
            file.start = start;
        } else if range.end < file.start {
            *file = range;
        }
        file.size = size;
        file.waits = waits;
    }

    /// The named ranges above what is archived of `file`, in the order of their
    /// starts.
    #[cfg(unix)]
    fn named_above(&self, file: &Missing) -> Vec<&Named> {
        let of = |range: &&Named| {
            range.path == file.path && range.inode == file.inode && range.end > file.archived
        };
        let mut ranges: Vec<&Named> = self.named.iter().filter(of).collect();
        ranges.sort_unstable_by_key(|range| range.start);
        ranges
    }
}

/// A file archived at `path` that is not there at a start.
#[cfg(unix)]
struct Missing {
    path: String,
    inode: u64,
    /// The end of what is archived of it.
    archived: u64,
    /// Its length when it was last read.
    size: u64,
    pages: continuity::Pages,
    /// Its ctime then.
    ctime: Option<DateTime<Utc>>,
    /// Whole lines of it are, or may be, missing ([`FileCursor::stopped_short`]).
    stopped_short: bool,
    /// Another file is at the path.
    replaced: bool,
    /// It is the one the path's cursor names.
    own: bool,
    /// Everything below `archived` is archived and committed.
    whole: bool,
}

/// What a start says of a [`Missing`] file.
#[cfg(unix)]
enum Verdict {
    /// Everything seen of it is archived.
    Archived,
    /// All that is missing is, or most likely is, a last line without a
    /// newline, and nothing is at the path: how files are cleaned up.
    LastLine(String),
    Missing(String),
}

#[cfg(unix)]
impl Verdict {
    /// The same of a file `len` bytes long, or last seen so, of whose bytes
    /// above `archived` some are in ranges `named` before. A refused one is
    /// counted already and a VERIFIED one is archived: with nothing known
    /// besides, the file is no second loss.
    fn besides(self, named: &[&Named], archived: u64, len: u64) -> Self {
        let Verdict::Missing(message) = self else {
            return self;
        };
        let refused = named.iter().copied().filter(|range| !range.verified);
        let refused = bytes_in(refused, archived, len);
        let known = bytes_in(named.iter().copied(), archived, len);
        if known == 0 {
            return Verdict::Missing(message);
        }
        let mut message = format!(
            "{}. Of the bytes after byte {archived}, ",
            message.trim_end_matches('.')
        );
        if refused > 0 {
            message += &format!("{refused} are named above as not read again, ");
        }
        if known > refused {
            message += &format!(
                "{} are in the archive all the same, in batches that stay VERIFIED and are not \
                 committed, ",
                known - refused
            );
        }
        match len.saturating_sub(archived + known) {
            0 => Verdict::LastLine(message + "and no more of the file is known"),
            more => Verdict::Missing(format!(
                "{message}and {more} more are not known to be archived"
            )),
        }
    }
}

/// The files the source patterns match, by inode.
pub(super) type Listed = HashMap<u64, Vec<Matched>>;

/// The files looked for in the directories their paths are in, each of which
/// is listed once.
#[derive(Default)]
struct Lookup {
    named: HashMap<(PathBuf, u64), PathBuf>,
    /// Why a directory could not be listed.
    unlisted: HashMap<PathBuf, String>,
}

impl Lookup {
    /// Only regular files on the directory's own filesystem: a rename does not
    /// leave it, and inode numbers are per filesystem.
    fn of<'a>(files: impl Iterator<Item = (&'a str, u64)>) -> Self {
        let mut lookup = Self::default();
        #[cfg(unix)]
        {
            use std::os::unix::fs::{DirEntryExt, MetadataExt};
            let mut wanted: HashMap<PathBuf, HashSet<u64>> = HashMap::new();
            for (path, inode) in files {
                wanted.entry(dir_of(path)).or_default().insert(inode);
            }
            for (dir, inodes) in wanted {
                let listed =
                    std::fs::metadata(&dir).and_then(|md| Ok((md.dev(), std::fs::read_dir(&dir)?)));
                let (dev, entries) = match listed {
                    Ok(listed) => listed,
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                    Err(error) => {
                        lookup.unlisted.insert(dir, error.to_string());
                        continue;
                    }
                };
                for entry in entries.flatten().filter(|e| inodes.contains(&e.ino())) {
                    let same = |md: std::fs::Metadata| md.is_file() && md.dev() == dev;
                    if entry.metadata().is_ok_and(same) {
                        lookup
                            .named
                            .insert((dir.clone(), entry.ino()), entry.path());
                    }
                }
            }
        }
        #[cfg(not(unix))]
        let _ = files;
        lookup
    }

    fn find(&self, path: &str, inode: u64) -> Option<&Path> {
        let found = self.named.get(&(dir_of(path), inode));
        found.map(PathBuf::as_path)
    }
}

fn dir_of(path: &str) -> PathBuf {
    let dir = Path::new(path).parent();
    dir.filter(|dir| !dir.as_os_str().is_empty())
        .unwrap_or(Path::new("."))
        .to_owned()
}

/// The source patterns, to ask of a path that may not exist whether it is
/// covered. `None` for one that is no pattern, which discovery reports.
fn globs(patterns: &[String]) -> Vec<Option<glob::Pattern>> {
    let plain = |pattern: &String| without_dot_components(Path::new(pattern));
    patterns
        .iter()
        .map(|pattern| glob::Pattern::new(&plain(pattern).to_string_lossy()).ok())
        .collect()
}

/// Whether one of `globs` matches `path`, by its spelling. With a pattern that
/// is none the answer is yes.
fn covers(globs: &[Option<glob::Pattern>], path: &str) -> bool {
    let path = without_dot_components(Path::new(path));
    // As `glob::glob` matches, a component at a time.
    let options = glob::MatchOptions {
        require_literal_separator: true,
        ..glob::MatchOptions::new()
    };
    let matches = |glob: &glob::Pattern| glob.matches_path_with(&path, options);
    globs.iter().any(|glob| glob.as_ref().is_none_or(matches))
}

/// Whether one of the source's `patterns` matches `path`.
pub(super) fn covered(patterns: &[String], path: &str) -> bool {
    covers(&globs(patterns), path)
}

/// Whether `path` no longer names the file `inode`. A lookup that fails for
/// any reason but a missing name says nothing.
async fn has_left(path: &str, inode: u64) -> bool {
    left(tokio::fs::metadata(path).await, inode)
}

fn left(found: std::io::Result<std::fs::Metadata>, inode: u64) -> bool {
    use std::io::ErrorKind::{NotADirectory, NotFound};
    match found {
        Ok(md) => !md.is_file() || inode_of(&md) != Some(inode),
        Err(error) => matches!(error.kind(), NotFound | NotADirectory),
    }
}

impl FileSource {
    /// The descriptor held on the file `path`'s cursor reads.
    fn held_on_cursor(&self, path: &str) -> Option<(&HeldFile, &FileCursor)> {
        let cursor = self.cursors.get(path)?;
        let seen = cursor.seen.as_ref().and_then(|seen| seen.inode);
        let held = self.held.get(path)?;
        (seen == Some(held.inode)).then_some((held, cursor))
    }

    /// Whether the file held for `path` has bytes the cursor has not read.
    pub(super) fn held_unread(&self, path: &str) -> bool {
        self.held_on_cursor(path).is_some_and(|(held, cursor)| {
            let read = cursor.read_byte;
            let len = held.len();
            read < held.read_end || len.is_some_and(|len| len > read || cut_short(held, read, len))
        })
    }

    /// Whether `rotated` has something to read now.
    pub(super) fn followed_unread(rotated: &RotatedFile) -> bool {
        rotated.replaying()
            || rotated.follow.as_ref().is_some_and(|follow| {
                let read = rotated.replay.map_or(follow.from, |r| r.read_byte);
                let len = rotated.held.len();
                len.is_some_and(|len| {
                    len > follow.looked.max(read) || cut_short(&rotated.held, read, len)
                })
            })
    }

    /// Whether the file `inode` that left `path` is read on through its
    /// descriptor.
    pub(super) fn follows(&self, path: &str, inode: u64) -> bool {
        self.rotated.iter().any(|rotated| {
            rotated.path == path && rotated.held.inode == inode && rotated.follow.is_some()
        })
    }

    /// The files of `inodes` a source pattern matches now. None when that
    /// cannot be looked up: a file is then read through its descriptor, which
    /// may archive its lines twice, and not reading it could lose them.
    fn listed(&self, inodes: &HashSet<u64>) -> Listed {
        let files = self
            .matched_files()
            .map(|matched| matched.files)
            .unwrap_or_default();
        let mut listed = Listed::new();
        for file in files {
            if let Some((_, inode)) = file.id.filter(|(_, inode)| inodes.contains(inode)) {
                listed.entry(inode).or_default().push(file);
            }
        }
        listed
    }

    /// Whether one of the files `listed` is the file `inode` read at `path`,
    /// `len` bytes long at least. The inode alone does not say so: that of a
    /// deleted file goes to the next new one. The file has to have the first
    /// page and the page below the last read, as far as they are known, and not
    /// to be made after its ctime was `seen` ([`continuity::made_after`]). On
    /// another filesystem than that of the path's directory it is some other
    /// file, unless a name is a link to it: there both have to be known.
    pub(super) fn is_listed(
        listed: &Listed,
        path: &str,
        inode: u64,
        pages: &continuity::Pages,
        seen: Option<DateTime<Utc>>,
        len: u64,
    ) -> bool {
        let Some(named) = listed.get(&inode) else {
            return false;
        };
        let dir = std::fs::metadata(dir_of(path)).ok();
        let dev = dir.as_ref().and_then(dev_ino).map(|(dev, _)| dev);
        named.iter().any(|file| {
            let name = Path::new(&file.path);
            if file.id.map(|(dev, _)| dev) != dev {
                return proven_len(name, inode, pages, seen, len).is_some();
            }
            // One that cannot be opened is reported by its own read.
            let Ok(file) = continuity::open_regular(name) else {
                return true;
            };
            !continuity::made_after(&file, seen)
                && pages.content().is_none_or(|content| {
                    rotated::proves(&file, inode, &content, len, len, pages.tail().as_ref())
                })
        })
    }

    /// `path`'s file `inode` has left it and is dealt with.
    fn settle(&mut self, path: &str, inode: u64, settled: Settled) {
        if let Some(cursor) = self.cursors.get_mut(path) {
            if cursor.seen.as_ref().and_then(|seen| seen.inode) == Some(inode) {
                cursor.set_settled(Some(settled));
            }
        }
    }

    /// The file `inode` of `path` was changed before its turn, and that has
    /// been said and counted: it is not reported a second time here.
    pub(super) fn named_as_lost(&mut self, path: &str, inode: u64) {
        let gone = |file: &Unheld| file.path == path && file.inode == inode;
        self.unheld.retain(|file| !gone(file));
        let settled = Settled {
            from: self.cursors.get(path).map_or(0, |c| c.read_byte),
            len: u64::MAX,
        };
        self.settle(path, inode, settled);
    }

    /// The file `inode`, archived up to `archived`, was deleted under the name
    /// `path` (`delete_after_commit`). It can have been renamed to it: the
    /// cursor of the path it was read at before still names it, and nothing of
    /// it is lost.
    pub(super) fn settle_deleted(&mut self, path: &str, inode: u64, archived: u64) {
        for before in self.holders_of(inode, path) {
            if left(std::fs::metadata(&before), inode) {
                let settled = Settled {
                    from: archived,
                    len: archived,
                };
                self.settle(&before, inode, settled);
            }
        }
    }

    /// Find the held files that have left their paths since the last pass, and
    /// decide for each file that has whether it is read on (see the module).
    pub(super) async fn follow_departures(&mut self) {
        use futures::StreamExt;
        // Opening a replacement below can ask which cursor held it. A
        // previous pass's index predates reads applied during that pass.
        self.holders = None;
        self.left_for_listed.clear();
        // What the discovery before this pass found of the files read on, so
        // that one that keeps growing does not have the patterns listed a
        // second time in every pass.
        let found = self.listed_held.get_mut().ok().and_then(Option::take);
        for rotated in &mut self.rotated {
            let grew = !rotated.replaying() && Self::followed_unread(rotated);
            let Some(follow) = rotated.follow.as_mut() else {
                continue;
            };
            let id = rotated.held.file.metadata().ok().as_ref().and_then(dev_ino);
            let listed = found
                .as_ref()
                .zip(id)
                .map(|(found, id)| found.contains(&id));
            if !grew {
                // Given a listed name while it is read on, or looked at: it is
                // read there from now on. Our descriptor would also keep
                // `delete_after_commit` from deleting it there.
                follow.unlisted &= listed != Some(true);
                continue;
            }
            let still_unlisted = listed == Some(false);
            follow.grew = Instant::now();
            // It may have been given a listed name since.
            follow.unlisted &= still_unlisted;
            if follow.unlisted {
                Self::read_on(rotated);
            }
        }
        // At most `max_held` files, and every one is looked at: a file no
        // longer listed has no read that would notice.
        let watched: Vec<(String, u64)> = self
            .held
            .iter()
            .filter(|(path, _)| self.held_on_cursor(path).is_some())
            .map(|(path, held)| (path.clone(), held.inode))
            .collect();
        let mut left: Vec<(String, u64)> = futures::stream::iter(watched)
            .map(|(path, inode)| async move {
                let gone = has_left(&path, inode).await;
                (path, inode, gone)
            })
            .buffer_unordered(FILE_READ_CONCURRENCY)
            .filter_map(|(path, inode, gone)| async move { gone.then_some((path, inode)) })
            .collect()
            .await;
        left.sort_unstable();

        let undecided = |rotated: &RotatedFile| {
            rotated
                .follow
                .as_ref()
                .is_some_and(|follow| !follow.unlisted)
        };
        let inodes: HashSet<u64> = left
            .iter()
            .map(|(_, inode)| *inode)
            .chain(
                self.rotated
                    .iter()
                    .filter(|rotated| undecided(rotated))
                    .map(|rotated| rotated.held.inode),
            )
            .collect();
        if !inodes.is_empty() {
            let files = self.listed(&inodes);
            let listed: HashSet<(u64, u64)> = files
                .values()
                .flatten()
                .filter_map(|file| file.id)
                .collect();
            let is_listed = |held: &HeldFile| {
                let id = held.file.metadata().ok().as_ref().and_then(dev_ino);
                id.is_some_and(|id| listed.contains(&id))
            };
            for rotated in self.rotated.iter_mut().filter(|r| undecided(r)) {
                if is_listed(&rotated.held) {
                    Self::stop_following(rotated);
                } else {
                    Self::read_on(rotated);
                }
            }
            for (path, inode) in left {
                let listed = self.held.get(&path).is_some_and(is_listed);
                if !listed {
                    self.follow_held(&path);
                    continue;
                }
                // Kept only for a range that can still fail.
                if self.rewound_held(&path).is_none() {
                    self.held.retain(|p, held| *p != path || held.outstanding());
                }
                self.left_for_listed.insert((path, inode));
            }
        }
        self.rotated
            .retain(|rotated| rotated.follow.is_some() || !rotated.resolved());
        self.stop_lingering(None);
        self.hold_next_files().await;
    }

    /// The file `inode` is read at `path`, a source, from where that path's
    /// cursor says: not through a descriptor kept on it as well. `read` is the
    /// descriptor of that read, if it kept one.
    pub(super) fn stop_following_at(&mut self, path: &str, inode: u64, read: Option<&File>) {
        let of =
            |rotated: &&mut RotatedFile| rotated.held.inode == inode && rotated.follow.is_some();
        let mut followed = self.rotated.iter_mut().filter(of).peekable();
        if followed.peek().is_none() {
            return;
        }
        let found = match read {
            Some(file) => file.metadata(),
            None => std::fs::metadata(path),
        };
        let id = found.ok().as_ref().and_then(dev_ino);
        for rotated in followed {
            let held = rotated.held.file.metadata().ok();
            if id.is_some() && held.as_ref().and_then(dev_ino) == id {
                Self::stop_following(rotated);
            }
        }
    }

    /// `rotated` is a source under another name: it is read there.
    pub(super) fn stop_following(rotated: &mut RotatedFile) {
        rotated.follow = None;
        if !rotated.rereading() {
            if let Some(replay) = rotated.replay.as_mut() {
                replay.drained = true;
            }
        }
    }

    /// No source pattern matches `rotated`: read what is left of it.
    fn read_on(rotated: &mut RotatedFile) {
        let (unread, len) = (Self::followed_unread(rotated), rotated.held.len());
        let Some(follow) = rotated.follow.as_mut() else {
            return;
        };
        follow.unlisted = true;
        follow.looked = follow.looked.max(len.unwrap_or(0));
        let read_byte = follow.from;
        let replay = rotated.replay.get_or_insert(Replay {
            read_byte,
            drained: true,
        });
        replay.drained = !unread;
    }

    /// The file held for `path` has left it, for a name no pattern matches:
    /// read it on from where the cursor stands.
    fn follow_held(&mut self, path: &str) {
        let Some(read_byte) = self.cursors.get(path).map(|cursor| cursor.read_byte) else {
            return;
        };
        let Some(held) = self.held.remove(path) else {
            return;
        };
        let from = read_byte.max(held.committed);
        let unread = held.len().map_or(0, |len| len.saturating_sub(from));
        let cut = held.len().is_some_and(|len| cut_short(&held, from, len));
        let inode = held.inode;
        if cut {
            // The read of it that comes next fails, and says what is lost
            // ([`Self::follow_failed`]).
            tracing::debug!(path, inode, from, "a file cut short has left its path");
        } else if unread > 0 {
            tracing::info!(
                path,
                inode,
                from,
                unread_bytes = unread,
                "{path}: the file read here (inode {inode}) was renamed or removed with {unread} \
                 bytes not read yet, and no source pattern matches the name it has now; reading \
                 it to its end through the descriptor kept on it, before the file now at the path"
            );
        } else {
            tracing::debug!(
                path,
                inode,
                "a file left its path with nothing unread; it is looked at a while longer for \
                 what is still written to it"
            );
        }
        let rewound = from < held.read_end;
        let replay = rewound.then_some(Replay {
            read_byte: from,
            drained: false,
        });
        let mut rotated = RotatedFile::new(path, held, replay).followed(from);
        if rewound {
            let below = self.below_of(path, inode, from);
            rotated.below = PrefixState::reaching(below.as_ref(), from);
            self.read_apart(inode);
        }
        Self::read_on(&mut rotated);
        self.rotated.push(rotated);
    }

    /// Let go of the files read to their end that have not grown for
    /// [`Self::linger`].
    pub(super) fn stop_lingering(&mut self, only: Option<&str>) {
        let linger = self.linger;
        let mut settled: Vec<(String, u64, Settled)> = Vec::new();
        self.rotated.retain_mut(|rotated| {
            if only.is_some_and(|path| rotated.path != path) {
                return true;
            }
            let Some(follow) = rotated.follow.as_ref() else {
                return true;
            };
            let Some(replay) = rotated.replay.filter(|replay| replay.drained) else {
                return true;
            };
            if !follow.unlisted || follow.grew.elapsed() < linger {
                return true;
            }
            let (path, inode) = (rotated.path.as_str(), rotated.held.inode);
            // The writer may have appended between the EOF probe and
            // this check. Leave those bytes for the next pass.
            let Some(len) = rotated.held.len() else {
                return true;
            };
            if Self::followed_unread(rotated) {
                return true;
            }
            let from = replay.read_byte;
            settled.push((rotated.path.clone(), inode, Settled { from, len }));
            let rest = len.saturating_sub(from);
            if rest > 0 {
                tracing::warn!(
                    path,
                    inode,
                    from = replay.read_byte,
                    "{path}: the file that was renamed or removed (inode {inode}) ends in {rest} \
                     bytes without a newline, and has not grown for {linger:?}; they are not \
                     archived, and the file is not looked at any more"
                );
            } else {
                tracing::info!(
                    path,
                    inode,
                    end = replay.read_byte,
                    "a file renamed or removed was read to its end and has not grown for \
                     {linger:?}; it is not looked at any more"
                );
            }
            rotated.follow = None;
            // A range of it that is not committed can still fail.
            !rotated.resolved()
        });
        for (path, inode, now) in settled {
            self.settle(&path, inode, now);
        }
    }

    /// Where a file is read on, the path itself is not read until it is done.
    /// Open the file there now and move the cursor to it, or a rename of that
    /// one in the meantime would go unseen.
    async fn hold_next_files(&mut self) {
        let mut paths: Vec<String> = self
            .rotated
            .iter()
            .filter(|rotated| rotated.follow.is_some() && rotated.replaying())
            .map(|rotated| rotated.path.clone())
            .filter(|path| !self.held.contains_key(path))
            .collect();
        paths.dedup();
        for path in paths {
            if let Err(error) = self.hold_next(&path).await {
                // Nothing there yet, or nothing that can be read: the read of
                // the path in its turn finds out, and says so.
                tracing::debug!(path, %error, "no file to hold at the path yet");
            }
        }
    }

    async fn hold_next(&mut self, path: &str) -> std::io::Result<()> {
        let seen = self.cursors.get(path).and_then(|c| c.seen.as_ref());
        let Some(from) = seen.and_then(|seen| seen.inode) else {
            return Ok(());
        };
        let mut file = continuity::open_regular_async(Path::new(path)).await?;
        let mut opened = Self::identity_of(&file.metadata().await?);
        let Some(to) = opened.inode.filter(|to| *to != from) else {
            return Ok(());
        };
        let content = ContentFingerprint::of(&continuity::read_head(&mut file).await?);
        opened.pages.set_content(content.as_ref());
        let (size, ctime) = (opened.file_size, opened.ctime);
        let file = file.into_std().await;
        self.start_on(path, Discontinuity::Rotated { from, to }, opened);
        if !self.cuts.contains_key(path) {
            self.adopt_renamed(path, to, Some(&file));
        }
        if self.make_room() {
            let cursor = self.cursors.entry(path.to_owned()).or_default();
            let at = cursor.read_byte;
            let mut held = HeldFile::new(file, to, content, at, cursor.committed_byte, size);
            held.tail = cursor.seen.as_ref().and_then(|seen| seen.pages.tail());
            held.read_at(ctime);
            self.held.insert(path.to_owned(), held);
        }
        Ok(())
    }

    /// Move `path`'s cursor to the file `opened`, of which nothing is read.
    pub(super) fn start_on(&mut self, path: &str, why: Discontinuity, opened: FileIdentity) {
        self.note_departed(path);
        self.note_unheld(path, why);
        let cursor = self.cursors.entry(path.to_owned()).or_default();
        tracing::warn!(path, previous_read_byte = cursor.read_byte, "{why}");
        cursor.committed_byte = 0;
        cursor.confirmed_for = None;
        cursor.read_byte = 0;
        cursor.generations.discontinuity();
        cursor.set_delete_candidate(None);
        cursor.leave_file();
        cursor.seen = Some(opened);
        cursor.prefix = None;
    }

    /// Close one descriptor to make room for another, but none in `busy`,
    /// whose path this pass is reading. In this order:
    ///
    /// 1. one kept only in case its file is renamed, the longest without a new
    ///    line first - unless that has just happened, with lines unread;
    /// 2. one on a file that left its path, is read to its end and committed,
    ///    first one that has not grown since;
    /// 3. unless `spare_only`, one on such a file with a range not committed.
    ///
    /// Never one that is being read, nor one on a file still at its path with
    /// a range not committed.
    pub(super) fn close_one(&mut self, busy: &HashSet<String>, spare_only: bool) -> bool {
        let mut spare: Vec<(Option<Instant>, &String)> = self
            .held
            .iter()
            .filter(|(path, held)| !held.outstanding() && !busy.contains(*path))
            .map(|(path, held)| (held.fed, path))
            .collect();
        spare.sort_unstable();
        let first = spare.into_iter().map(|(_, path)| path).find(|path| {
            let renamed = |held: &&HeldFile| left(std::fs::metadata(path.as_str()), held.inode);
            !self.held_unread(path) || self.held.get(*path).filter(renamed).is_none()
        });
        if let Some(path) = first.cloned() {
            self.held.remove(&path);
            tracing::debug!(
                path,
                max = self.max_held,
                "closed the descriptor on a file with nothing new, to stay within the limit; if \
                 it is renamed before it is read again, what is written to it until then is not \
                 archived unless a source pattern matches its new name"
            );
            return true;
        }
        let Some(oldest) = self
            .rotated
            .iter()
            .enumerate()
            .filter(|(_, rotated)| !rotated.needed() && (rotated.resolved() || !spare_only))
            .min_by_key(|(_, rotated)| {
                let unread = Self::followed_unread(rotated);
                (!rotated.resolved(), unread, rotated.held.touched)
            })
            .map(|(i, _)| i)
        else {
            return false;
        };
        let closed = self.rotated.remove(oldest);
        if let Some(follow) = closed.follow.as_ref() {
            // Said once a pass, of all of them ([`Self::report_unheld`]).
            let from = closed.replay.map_or(follow.from, |r| r.read_byte);
            let (path, inode) = (closed.path.as_str(), closed.held.inode);
            tracing::debug!(path, inode, from, "let go of a renamed file early");
            let unread = closed.held.len().map_or(0, |len| len.saturating_sub(from));
            self.let_go_early.0 += 1;
            self.let_go_early.1 += unread;
            if closed.resolved() {
                // Nothing read from it can fail any more.
                self.settle(path, inode, Settled { from, len: from });
                return true;
            }
        }
        tracing::warn!(
            path = closed.path,
            inode = closed.held.inode,
            max = self.max_held,
            "closed the descriptor on a rotated file to stay within the limit; a range read \
             from it that fails is looked for by its inode instead"
        );
        true
    }

    /// The read on of a file that left its path failed. `false` when it is of
    /// a range handed back, which is then counted as a refused rewind
    /// ([`Self::rotated_read_failed`]).
    ///
    /// "Could not find out" is not "gone": an I/O error keeps the descriptor,
    /// and the file at the path is read in between.
    pub(super) fn follow_failed(&mut self, i: usize, error: &VtopError) -> bool {
        let hold_for = self.hold_for;
        let rotated = &mut self.rotated[i];
        let rereading = rotated.rereading();
        let read_byte = rotated.replay.map_or(0, |replay| replay.read_byte);
        let Some(follow) = rotated.follow.as_mut() else {
            return false;
        };
        let first = follow.failing.is_none();
        let since = *follow.failing.get_or_insert_with(Instant::now);
        let (path, inode) = (rotated.path.as_str(), rotated.held.inode);
        if matches!(error, VtopError::Io(_)) && since.elapsed() < hold_for {
            follow.yields = true;
            if first && rereading {
                self.failing_rereads.push(path.to_string());
            }
            // Once until a read succeeds: every pass tries again.
            if first {
                tracing::warn!(
                    path,
                    inode,
                    from = read_byte,
                    error = %error,
                    "{path}: could not read on in the file that was renamed or removed (inode \
                     {inode}); its descriptor is kept and the read is tried again in every pass, \
                     for up to {hold_for:?}"
                );
            } else {
                tracing::debug!(path, inode, error = %error, "still could not read on in it");
            }
            return true;
        }
        if rereading {
            return false;
        }
        let len = rotated.held.len();
        let advice = advice(self.delete_after_commit);
        if let Some(len) = len.filter(|len| *len < rotated.held.min_len) {
            tracing::error!(
                path,
                inode,
                from = read_byte,
                unread_bytes = len,
                error = %error,
                "{path}: the file that was renamed or removed (inode {inode}) was cut short to \
                 {len} bytes after it was read to byte {read_byte}. What was written to it \
                 since that read cannot be told from what was read; it is not archived. Look \
                 for the file with `find DIR -inum {inode}`: under a name a source pattern \
                 matches it is archived from its start"
            );
        } else {
            tracing::error!(
                path,
                inode,
                from = read_byte,
                unread_bytes = len.map(|len| len.saturating_sub(read_byte)),
                error = %error,
                "{path}: the rest of the file that was renamed or removed (inode {inode}) cannot \
                 be read, from byte {read_byte} on; it is not archived. Look for the file with \
                 `find DIR -inum {inode}`. {advice}"
            );
        }
        self.left_behind += 1;
        let path = path.to_owned();
        let settled = Settled {
            from: read_byte,
            len: len.unwrap_or(read_byte),
        };
        self.settle(&path, inode, settled);
        let mut rotated = self.rotated.remove(i);
        rotated.follow = None;
        if let Some(replay) = rotated.replay.as_mut() {
            replay.drained = true;
        }
        if !rotated.resolved() {
            self.rotated.insert(i, rotated);
        }
        true
    }

    /// Everything read of `path`'s file `inode` through its descriptor is
    /// committed up to `end`: if it is given a listed name later, it is
    /// resumed there, not where it left the path.
    pub(super) fn departed_to(
        &mut self,
        path: &str,
        inode: u64,
        end: u64,
        tail: Option<&continuity::Tail>,
    ) {
        let Some(tail) = tail.filter(|tail| tail.end >= end) else {
            return;
        };
        // Nothing is at the path yet, so its cursor still names the file.
        if let Some(cursor) = self.cursors.get_mut(path) {
            let seen = cursor.seen.as_mut().filter(|s| s.inode == Some(inode));
            if let Some(seen) = seen.filter(|_| cursor.read_byte <= end) {
                seen.pages.set_tail(Some(tail));
                seen.file_size = seen.file_size.max(end);
                cursor.read_byte = end;
                cursor.committed_byte = end;
                cursor.confirmed_for = None;
                cursor.prefix = None;
            }
        }
        for known in &mut self.departed {
            if known.inode == inode && known.committed < end {
                known.committed = end;
                known.tail = tail.clone();
                known.min_len = known.min_len.max(end);
                known.digest = None;
            }
        }
    }

    /// Recovery committed the range `start..end` of `path`'s file `inode`,
    /// which is not at the path any more. Nothing reads that range again, so
    /// nothing else tells the cursor, which the committed rows alone placed at
    /// the start: without this, [`Self::report_left_behind`] said of archived
    /// bytes that they are not, and to archive them again.
    ///
    /// Only for a range that joins what is archived of the same file: past a
    /// gap, the bytes in it are still to be reported. A path with no committed
    /// row takes the file from the marker, if the range is its first. A range
    /// of any other file than the cursor's is kept beside it: once the file
    /// now at the path has a committed batch, no later start knows of that one.
    pub(super) fn recovered_of_departed(&mut self, marker: &ProgressMarker) {
        let ProgressMarker::File {
            path,
            start_byte,
            end_byte,
            inode: Some(inode),
            file_size,
            content_fingerprint,
            tail_fingerprint,
            ctime,
            ..
        } = marker
        else {
            return;
        };
        let tail = continuity::Tail::at(*end_byte, tail_fingerprint.clone());
        let ctime = ctime.as_deref().and_then(recorded_ctime);
        let Some(cursor) = self.cursors.get_mut(path) else {
            return;
        };
        let joins = cursor.committed_byte >= *start_byte && cursor.committed_byte < *end_byte;
        let own = match cursor.seen.as_ref() {
            Some(seen) => seen.inode == Some(*inode),
            None => joins && tail.is_some(),
        };
        if !own {
            if let Some(recovered) = self.recovered.as_mut() {
                recovered.add(Recovered {
                    path: path.clone(),
                    inode: *inode,
                    start: *start_byte,
                    end: *end_byte,
                    size: *file_size,
                    pages: continuity::Pages::new(content_fingerprint.as_ref(), tail.as_ref()),
                    ctime,
                    waits: false,
                });
            }
            return;
        }
        if !joins || tail.is_none() {
            return;
        }
        let seen = cursor.seen.get_or_insert_with(|| FileIdentity {
            inode: Some(*inode),
            file_size: 0,
            mtime: None,
            ctime,
            pages: continuity::Pages::new(content_fingerprint.as_ref(), None),
        });
        seen.file_size = seen.file_size.max(*file_size);
        // Whether this batch was a full one is not known here.
        cursor.set_stopped_short(true);
        self.departed_to(path, *inode, *end_byte, tail.as_ref());
    }

    /// Recovery is about to move `path`'s cursor to the file `inode`, which is
    /// at the path. What is archived of the file it named is kept, as
    /// [`Self::recovered_of_departed`] keeps it.
    pub(super) fn keep_file_left(&mut self, path: &str, inode: Option<u64>) {
        let (Some(recovered), Some(cursor)) = (self.recovered.as_mut(), self.cursors.get(path))
        else {
            return;
        };
        let Some(seen) = cursor.seen.as_ref().filter(|_| !cursor.handed_on()) else {
            return;
        };
        let (Some(before), Some(now)) = (seen.inode, inode) else {
            return;
        };
        if before != now {
            recovered.add(Recovered {
                path: path.to_owned(),
                inode: before,
                start: 0,
                end: cursor.committed_byte,
                size: seen.file_size,
                pages: seen.pages,
                ctime: seen.ctime,
                waits: false,
            });
        }
    }

    /// Recovery could not hand back the range from `start` to `end`, and has
    /// named and counted it. [`Self::report_left_behind`] does not count it
    /// again, only what is missing besides.
    pub fn range_refused(&mut self, start: &ProgressMarker, end: &ProgressMarker) {
        self.range_named(start, end, false);
    }

    /// Recovery did not commit the VERIFIED range from `start` to `end`, and
    /// has said so. It is in the archive; what its read saw of the file above
    /// it may not be ([`Self::report_left_behind`]).
    pub fn range_held_back(&mut self, start: &ProgressMarker, end: &ProgressMarker) {
        self.range_named(start, end, true);
    }

    /// The VERIFIED range from `start` to `end` is not committed at this start,
    /// because the object store did not answer. If its file is not at the path
    /// any more, it can be that no committed row names that file, so
    /// [`Self::report_left_behind`] is told of it here, as
    /// [`Self::recovered_of_departed`] does of a committed one: the late commit
    /// says nothing of what the file held above the range.
    pub fn range_waits(&mut self, start: &ProgressMarker, end: &ProgressMarker) {
        let (
            ProgressMarker::File { start_byte, .. },
            ProgressMarker::File {
                path,
                end_byte,
                inode: Some(inode),
                file_size,
                content_fingerprint,
                tail_fingerprint,
                ctime,
                ..
            },
        ) = (start, end)
        else {
            return;
        };
        let tail = continuity::Tail::at(*end_byte, tail_fingerprint.clone());
        if let Some(recovered) = self.recovered.as_mut() {
            recovered.add(Recovered {
                path: path.clone(),
                inode: *inode,
                start: *start_byte,
                end: *end_byte,
                size: *file_size,
                pages: continuity::Pages::new(content_fingerprint.as_ref(), tail.as_ref()),
                ctime: ctime.as_deref().and_then(recorded_ctime),
                waits: true,
            });
        }
    }

    fn range_named(&mut self, start: &ProgressMarker, end: &ProgressMarker, verified: bool) {
        let (
            ProgressMarker::File { start_byte, .. },
            ProgressMarker::File {
                path,
                end_byte,
                inode: Some(inode),
                file_size,
                ..
            },
        ) = (start, end)
        else {
            return;
        };
        if let Some(recovered) = self.recovered.as_mut() {
            recovered.named.push(Named {
                path: path.clone(),
                inode: *inode,
                start: *start_byte,
                end: *end_byte,
                size: *file_size,
                verified,
            });
        }
    }

    /// The last committed batch of the file `path`'s cursor was seeded with was
    /// a full one, or it is not known whether it was: whole lines can have
    /// followed it. Without this, what that batch left of the file is a last
    /// line without a newline ([`Self::report_left_behind`]).
    pub fn seed_stopped_short(&mut self, path: &str) {
        if let Some(cursor) = self.cursors.get_mut(path) {
            cursor.set_stopped_short(true);
        }
    }

    /// The range from `start` of `path`'s file `inode` was not archived and
    /// cannot be read again.
    pub(super) fn note_refused(&mut self, path: &str, inode: Option<u64>, start: u64) {
        if let Some(cursor) = self.cursors.get_mut(path) {
            let of = cursor.seen.as_ref().and_then(|seen| seen.inode);
            if of.is_some() && of == inode && start >= cursor.committed_byte {
                cursor.set_stopped_short(true);
            }
        }
    }

    /// `path`'s cursor is about to restart on another file. If no descriptor
    /// was kept on the one it leaves, what is unread of that one can only be
    /// reported ([`Self::report_unheld`]).
    pub(super) fn note_unheld(&mut self, path: &str, why: Discontinuity) {
        let Discontinuity::Rotated { from: inode, .. } = why else {
            return;
        };
        if self.held.contains_key(path)
            || self.left_for_listed.contains(&(path.to_owned(), inode))
            || self.follows(path, inode)
        {
            return;
        }
        let Some(cursor) = self.cursors.get(path).filter(|c| !c.handed_on()) else {
            return;
        };
        // Named as lost, and read again at the path since: this is another loss.
        let settled = cursor
            .settled()
            .filter(|s| s.len < u64::MAX || cursor.read_byte <= s.from);
        self.unheld.push(Unheld {
            path: path.to_owned(),
            inode,
            from: settled.map_or(0, |s| s.from).max(cursor.read_byte),
            settled,
            pages: cursor.seen.as_ref().map(|s| s.pages).unwrap_or_default(),
            ctime: cursor.seen.as_ref().and_then(|s| s.ctime),
        });
    }

    /// Say which files were replaced at their path while no descriptor was
    /// kept on them, but for those a pattern matches under another name, and
    /// those found with nothing in them that was not read. Of one that was
    /// dealt with before ([`Settled`]), only what was written to it since.
    pub(super) fn report_unheld(&mut self) {
        let (early, unread) = std::mem::take(&mut self.let_go_early);
        if early > 0 {
            let (linger, max) = (self.linger, self.max_held);
            tracing::warn!(
                files = early,
                unread_bytes = unread,
                max,
                "{early} renamed or removed file(s) were let go before they had not grown for \
                 {linger:?}, to keep no more than {max} files open: what a writer adds to one of \
                 them after its last read is not archived ({unread} bytes so far)"
            );
        }
        if self.unheld.is_empty() {
            return;
        }
        let mut unheld = std::mem::take(&mut self.unheld);
        let listed = self.listed(&unheld.iter().map(|file| file.inode).collect());
        unheld.retain(|f| !Self::is_listed(&listed, &f.path, f.inode, &f.pages, f.ctime, f.from));
        let lookup = Lookup::of(unheld.iter().map(|file| (file.path.as_str(), file.inode)));
        let advice = advice(self.delete_after_commit);
        let mut said = 0_usize;
        for file in &unheld {
            let Unheld {
                path,
                inode,
                from,
                settled,
                pages,
                ctime,
            } = file;
            let found = lookup.find(path, *inode);
            // Nothing of a file that was empty tells it from another one.
            let empty = |found: &Path| std::fs::metadata(found).is_ok_and(|md| md.len() == 0);
            if *from == 0 && found.is_some_and(empty) {
                continue;
            }
            let found = found.and_then(|f| Some((f, proven_len(f, *inode, pages, *ctime, *from)?)));
            let unread = match (found, settled) {
                (Some((_, len)), _) if len <= settled.map_or(*from, |s| s.len.max(*from)) => {
                    continue
                }
                (Some((found, len)), _) => Some((found.display(), len - from)),
                (None, Some(_)) => continue,
                (None, None) => None,
            };
            said += 1;
            if said > MAX_NAMED {
                continue;
            }
            match unread {
                Some((found, bytes)) => tracing::warn!(
                    path,
                    inode,
                    from,
                    unread_bytes = bytes,
                    max = self.max_held,
                    "{path}: {bytes} bytes of {found} are not archived: it is the file read here \
                     to byte {from}, written to while no descriptor was kept on it, and renamed \
                     to a name no source pattern matches. {advice}"
                ),
                None => tracing::warn!(
                    path,
                    inode,
                    from,
                    max = self.max_held,
                    "{path}: the file read here (inode {inode}) was renamed or removed while no \
                     descriptor was kept on it, and no source pattern matches the name it has \
                     now; anything written to it after byte {from} is not archived. Look for it \
                     with `find DIR -inum {inode}`, and have a pattern match the names files are \
                     rotated to. {advice}"
                ),
            }
        }
        if said > MAX_NAMED {
            tracing::warn!(
                files = said - MAX_NAMED,
                "more files were renamed or removed while no descriptor was kept on them"
            );
        }
        self.left_behind += said;
    }

    /// How many files were left with bytes that are, or may be, not archived
    /// since the last call. The log names them.
    pub fn take_left_behind(&mut self) -> usize {
        std::mem::take(&mut self.left_behind)
    }

    /// At a start, once recovery has decided what is read again: say which
    /// files last archived at a path are not there any more and hold, or may
    /// hold, bytes that are not archived. They are not read.
    ///
    /// Of each path that is the file its cursor was seeded with, and the files
    /// recovery committed batches of beside it, or left batches of to wait for
    /// the object store. Not of a path no pattern
    /// covers any more: it is not a source.
    ///
    /// A file is looked for in its path's directory, by the inode, the first
    /// page and the page below its archived end. One that a source pattern
    /// matches is read under that name and not looked for. Nothing is said of
    /// one that is gone with its path, unless it was longer when it was last
    /// read than what is archived of it: that is how files are cleaned up. If
    /// all that was missing then is a last line without a newline, that is no
    /// warning either, or it would be one at every start: see
    /// [`Self::judge`].
    ///
    /// With the archived end equal to that length, a clean rotation followed
    /// by a compression cannot be told from a loss. It is said as "anything
    /// written after", and again at each start until a batch of the file now
    /// at the path is committed.
    #[cfg(unix)]
    pub fn report_left_behind(&mut self) {
        let recovered = self.recovered.take().unwrap_or_default();
        if recovered.unkept > 0 {
            tracing::warn!(
                files = recovered.unkept,
                max = MAX_DEPARTED,
                "recovery found VERIFIED batches of more files that are not at their paths any \
                 more than are looked at here; anything written to those after their last batch is \
                 not archived, and they are not named"
            );
            self.left_behind += recovered.unkept;
        }
        let mut missing = self.missing_files(&recovered.files);
        if missing.is_empty() {
            return;
        }
        let listed = self.listed(&missing.iter().map(|file| file.inode).collect());
        missing
            .retain(|f| !Self::is_listed(&listed, &f.path, f.inode, &f.pages, f.ctime, f.archived));
        missing.sort_unstable_by(|a, b| (&a.path, a.inode).cmp(&(&b.path, b.inode)));
        for file in &mut missing {
            let named = recovered.named_above(file);
            if let Some(seen) = named.iter().map(|range| range.size).max() {
                file.size = file.size.max(seen);
                file.stopped_short = true;
            }
        }

        let lookup = Lookup::of(missing.iter().map(|file| (file.path.as_str(), file.inode)));
        let (mut said, mut noted) = (0_usize, 0_usize);
        for file in &missing {
            let (path, inode, archived) = (file.path.as_str(), file.inode, file.archived);
            let found = lookup.find(path, inode);
            let found = found.and_then(|f| {
                let len = proven_len(f, inode, &file.pages, file.ctime, archived)?;
                Some((f, len))
            });
            if file.own {
                // Said here, or nothing to say: the first read of the file
                // now at the path says only what is written to it after this.
                let settled = Settled {
                    from: archived,
                    len: found.map_or(file.size, |(_, len)| len).max(archived),
                };
                self.settle(path, inode, settled);
            }
            let unlisted = lookup.unlisted.get(&dir_of(path));
            let verdict = self.judge(file, found, unlisted.map(String::as_str));
            let len = found.map_or(file.size, |(_, len)| len);
            match verdict.besides(&recovered.named_above(file), archived, len) {
                Verdict::Archived => {}
                Verdict::LastLine(message) => {
                    self.remember_recovered(file);
                    noted += 1;
                    if noted <= MAX_NAMED {
                        tracing::info!(path, inode, archived_bytes = archived, "{message}");
                    } else {
                        tracing::debug!(path, inode, archived_bytes = archived, "{message}");
                    }
                }
                Verdict::Missing(message) => {
                    self.remember_recovered(file);
                    said += 1;
                    if said <= MAX_NAMED {
                        tracing::warn!(path, inode, archived_bytes = archived, "{message}");
                    } else {
                        tracing::debug!(path, inode, archived_bytes = archived, "{message}");
                    }
                }
            }
        }
        if said > MAX_NAMED {
            tracing::warn!(
                files = said - MAX_NAMED,
                "more files last archived at a path are not there and may hold bytes that are \
                 not archived. Each is named at DEBUG only"
            );
        }
        self.left_behind += said;
    }

    /// Without inode numbers no file can be told from another.
    #[cfg(not(unix))]
    pub fn report_left_behind(&mut self) {}

    /// The files the cursors name, and `recovered` ones, that are not at their
    /// paths. Not one a range of which is read again from where it is now:
    /// that read goes on to its end, and is followed after it.
    #[cfg(unix)]
    fn missing_files(&self, recovered: &[Recovered]) -> Vec<Missing> {
        let globs = globs(&self.paths);
        let replaced = |path: &str, inode: u64| {
            let found = std::fs::metadata(path);
            let replaced = found.as_ref().is_ok_and(std::fs::Metadata::is_file);
            let gone = left(found, inode) && !self.rereads(path, inode) && covers(&globs, path);
            gone.then_some(replaced)
        };
        let mut missing = Vec::new();
        for (path, cursor) in &self.cursors {
            let Some(seen) = cursor.seen.as_ref().filter(|_| !cursor.handed_on()) else {
                continue;
            };
            let Some(inode) = seen.inode else { continue };
            if let Some(replaced) = replaced(path, inode) {
                missing.push(Missing {
                    path: path.clone(),
                    inode,
                    archived: cursor.committed_byte,
                    size: seen.file_size,
                    pages: seen.pages,
                    ctime: seen.ctime,
                    stopped_short: cursor.stopped_short(),
                    replaced,
                    own: true,
                    whole: true,
                });
            }
        }
        for file in recovered {
            let cursor = self.cursors.get(&file.path);
            let seen = cursor.and_then(|cursor| cursor.seen.as_ref()?.inode);
            if seen == Some(file.inode) {
                continue;
            }
            if let Some(replaced) = replaced(&file.path, file.inode) {
                missing.push(Missing {
                    path: file.path.clone(),
                    inode: file.inode,
                    archived: file.end,
                    size: file.size,
                    pages: file.pages,
                    ctime: file.ctime,
                    // Whether its last batch was a full one is not known.
                    stopped_short: true,
                    replaced,
                    own: false,
                    whole: file.start == 0 && !file.waits,
                });
            }
        }
        missing
    }

    /// A file reported from what recovery committed is resumed there if it is
    /// given a listed name while the engine runs, as a restart does from its
    /// row. For the one a cursor names, [`Self::note_departed`] sees to that.
    #[cfg(unix)]
    fn remember_recovered(&mut self, file: &Missing) {
        let known = self.departed.iter().any(|known| known.inode == file.inode);
        if file.own || !file.whole || known || self.departed.len() >= MAX_DEPARTED {
            return;
        }
        if let (Some(content), Some(tail)) = (file.pages.content(), file.pages.tail()) {
            self.departed.push_back(Departed {
                from_path: file.path.clone(),
                inode: file.inode,
                committed: file.archived,
                content,
                tail,
                min_len: file.archived,
                ctime: file.ctime,
                digest: None,
            });
        }
    }

    /// What to say of `file`, which is not at its path: `found` is the name it
    /// has now and its length, `unlisted` why its directory could not be
    /// listed.
    ///
    /// Dated files are never replaced at their paths, and are removed one day.
    /// If the last line of one has no newline, it is longer than what is
    /// archived of it, for ever. So with nothing at the path that is no
    /// warning, unless something says that whole lines are missing:
    ///
    /// - the file is found, and its rest has a newline in it, or is too long
    ///   to look through;
    /// - files are read whole: any rest is data;
    /// - its last batch was a full one, or stopped at a window that had failed,
    ///   or a range of it could not be read again
    ///   ([`FileCursor::stopped_short`]);
    /// - the rest was longer than a line is likely to be.
    ///
    /// What was written to it after the last read of it nobody has seen, and a
    /// file that is gone does not show it.
    #[cfg(unix)]
    fn judge(
        &self,
        file: &Missing,
        found: Option<(&Path, u64)>,
        unlisted: Option<&str>,
    ) -> Verdict {
        let Missing {
            path,
            inode,
            archived,
            size,
            stopped_short,
            replaced,
            ..
        } = file;
        let advice = advice(self.delete_after_commit);
        if let Some((found, len)) = found {
            let bytes = len - archived;
            if bytes == 0 {
                return Verdict::Archived;
            }
            let what = format!(
                "{bytes} bytes of {} are not archived: it is the file last archived as {path}, \
                 up to byte {archived}, renamed since to a name no source pattern matches",
                found.display()
            );
            if !replaced && !self.whole_file && ends_in_part_of_a_line(found, *archived, bytes) {
                return Verdict::LastLine(format!(
                    "{what}. They are a last line without a newline"
                ));
            }
            return Verdict::Missing(format!(
                "{what}. It is not read. {advice}. Have a pattern match the names files are \
                 rotated to"
            ));
        }
        if let Some(why) = unlisted {
            return Verdict::Missing(format!(
                "{path}: the file last archived here (inode {inode}, to byte {archived}) is not \
                 at the path, and could not be looked for ({why}). Anything written to it after \
                 byte {archived} is not in the archive"
            ));
        }
        let rest = size.saturating_sub(*archived);
        if !replaced && rest == 0 {
            return Verdict::Archived;
        }
        if !replaced && !self.whole_file && !stopped_short && rest <= MAX_UNSEEN_LINE {
            return Verdict::LastLine(format!(
                "{path}: the file last archived here (inode {inode}, to byte {archived}) is \
                 gone. It held {size} bytes after the last read that was archived: the last \
                 {rest} are not in the archive. They are a last line without a newline, or lines \
                 written while it was being read"
            ));
        }
        let held = if rest > 0 {
            format!(" It held at least {size} bytes when last read.")
        } else {
            String::new()
        };
        Verdict::Missing(format!(
            "{path}: the file last archived here (inode {inode}, to byte {archived}) cannot be \
             found. Anything written to it after byte {archived} is not in the archive.{held}"
        ))
    }

    /// A range of `path`'s file `inode` is read again from where the file is
    /// now, and that read goes on to its end.
    #[cfg(unix)]
    fn rereads(&self, path: &str, inode: u64) -> bool {
        self.rotated.iter().any(|rotated| {
            rotated.path == path && rotated.held.inode == inode && rotated.replaying()
        })
    }
}

/// Whether the file `held`, read up to `read` and `len` bytes long now, was cut
/// short since it was last read, and holds or held something not read.
fn cut_short(held: &HeldFile, read: u64, len: u64) -> bool {
    len < held.min_len && (len > 0 || read < held.min_len)
}

/// How to have the rest of a file archived that has a name no source pattern
/// matches.
fn advice(delete_after_commit: bool) -> &'static str {
    // With the engine stopped: a start knows from the ledger how far every
    // file is archived, a running engine only of the files it has seen.
    if delete_after_commit {
        "To archive it, stop the engine and have a source pattern match the name it has now, or \
         rename it, in its filesystem, to a name a pattern matches and no file has (a file at \
         the path itself would be overwritten). Started again, the engine archives it again \
         from its start, and deletes it (`delete_after_commit`)"
    } else {
        "To archive the rest, stop the engine and have a source pattern match the name it has \
         now, or rename it, in its filesystem, to a name a pattern matches and no file has (a \
         file at the path itself would be overwritten). Started again, the engine reads on from \
         where the archive ends. A copy can be archived again from its start"
    }
}

/// How long the file `found` is, when it is proven to be the file `inode` with
/// the first page and the page below its last read `pages`, and is `len` bytes
/// long at least. There is no page below byte 0. One made after its ctime was
/// `seen` is a new file with its inode ([`continuity::made_after`]).
fn proven_len(
    found: &Path,
    inode: u64,
    pages: &continuity::Pages,
    seen: Option<DateTime<Utc>>,
    len: u64,
) -> Option<u64> {
    let (content, tail) = (pages.content()?, pages.tail());
    if tail.is_none() && len > 0 {
        return None;
    }
    let file = continuity::open_regular(found).ok()?;
    let same = rotated::proves(&file, inode, &content, len, len, tail.as_ref())
        && !continuity::made_after(&file, seen);
    same.then_some(())?;
    Some(file.metadata().ok()?.len())
}

/// Whether the `bytes` of the file `found` above `from` are seen to have no
/// newline in them.
#[cfg(unix)]
fn ends_in_part_of_a_line(found: &Path, from: u64, bytes: u64) -> bool {
    bytes <= MAX_LAST_LINE
        && continuity::open_regular(found)
            .and_then(|file| continuity::read_at_most(&file, from, bytes))
            .is_ok_and(|rest| !rest.is_empty() && !rest.contains(&b'\n'))
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;

    const TEXT: &[u8] = b"one\ntwo\nthree\n";

    fn pages(end: u64) -> continuity::Pages {
        let read = &TEXT[..end as usize];
        let tail = continuity::Tail::at(end, ContentFingerprint::of_tail(read));
        continuity::Pages::new(ContentFingerprint::of(read).as_ref(), tail.as_ref())
    }

    /// Only a file that no cursor names, that is archived from its start and is
    /// not known yet can be read on from what recovery committed of it.
    #[test]
    fn a_recovered_file_is_remembered_once_and_only_if_it_is_archived_whole() {
        let mut fs = FileSource::new(vec![], TelemetryFormat::Raw, false);
        let mut missing = |inode, own, whole| -> Vec<u64> {
            fs.remember_recovered(&Missing {
                path: "/a.log".to_owned(),
                inode,
                archived: 8,
                size: 14,
                pages: pages(8),
                ctime: None,
                stopped_short: true,
                replaced: true,
                own,
                whole,
            });
            fs.departed.iter().map(|known| known.inode).collect()
        };
        let remembered: [Vec<u64>; 5] = [
            missing(1, true, true),
            missing(2, false, false),
            missing(3, false, true),
            missing(3, false, true),
            missing(4, false, true),
        ];
        let known: [&[u64]; 5] = [&[], &[], &[3], &[3], &[3, 4]];
        assert_eq!(remembered, known);
    }

    /// A batch that recovery commits moves a cursor that names no file only if
    /// it joins what is archived and says how it ends, and one that names the
    /// file only if it ends above that. What does neither is kept beside it.
    #[test]
    fn a_recovered_batch_moves_only_the_cursor_it_joins() {
        let recovered =
            |seen: Option<u64>, committed: u64, (start, end): (u64, u64), ends: bool| {
                let mut fs = FileSource::new(vec![], TelemetryFormat::Raw, false);
                fs.seed_committed("/a.log", committed);
                let cursor = fs.cursors.get_mut("/a.log").unwrap();
                cursor.seen = seen.map(|inode| FileIdentity {
                    inode: Some(inode),
                    file_size: committed,
                    mtime: None,
                    ctime: None,
                    pages: pages(committed),
                });
                let read = &TEXT[..end as usize];
                fs.recovered_of_departed(&ProgressMarker::File {
                    path: "/a.log".to_owned(),
                    inode: Some(7),
                    start_byte: start,
                    end_byte: end,
                    file_size: 14,
                    mtime: String::new(),
                    ctime: None,
                    content_fingerprint: ContentFingerprint::of(read),
                    tail_fingerprint: ContentFingerprint::of_tail(read).filter(|_| ends),
                    prefix_digest: None,
                    born: None,
                });
                let beside = fs.recovered.as_ref().unwrap().files.len();
                let cursor = &fs.cursors["/a.log"];
                (cursor.committed_byte, cursor.stopped_short(), beside)
            };
        // No file is named: the first range of one, one after a gap, and one
        // that does not say how it ends.
        assert_eq!(recovered(None, 0, (0, 8), true), (8, true, 0));
        assert_eq!(recovered(None, 0, (4, 8), true), (0, false, 1));
        assert_eq!(recovered(None, 0, (0, 8), false), (0, false, 1));
        // The file is named: the next range, and one that is known already.
        assert_eq!(recovered(Some(7), 4, (4, 8), true), (8, true, 0));
        assert_eq!(recovered(Some(7), 8, (4, 8), true), (8, false, 0));
        // Another file is.
        assert_eq!(recovered(Some(6), 4, (4, 8), true), (4, false, 1));
    }
}
