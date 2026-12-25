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
//! ([`FileSource::report_left_behind`] at a start), not read.

use super::*;
use std::collections::HashSet;

/// How many files left with unread bytes one report names. The rest are
/// counted.
const MAX_NAMED: usize = 100;

/// A file that another one replaced at its path while no descriptor was kept
/// on it.
#[derive(Debug)]
pub(super) struct Unheld {
    path: String,
    inode: u64,
    /// The first byte not read of it.
    from: u64,
}

/// A path whose file at the last committed row is not there at a start.
#[cfg(unix)]
struct Missing {
    path: String,
    inode: u64,
    /// The end of what is archived of it.
    archived: u64,
    /// Its length when it was last read.
    size: u64,
    /// Another file is at the path.
    replaced: bool,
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
            cursor.read_byte < held.read_end || held.len().is_some_and(|len| len > cursor.read_byte)
        })
    }

    /// Whether `rotated` has something to read now.
    pub(super) fn followed_unread(rotated: &RotatedFile) -> bool {
        rotated.replaying()
            || rotated.follow.as_ref().is_some_and(|follow| {
                let read = rotated.replay.map_or(follow.from, |r| r.read_byte);
                let len = rotated.held.len();
                len.is_some_and(|len| len > follow.looked.max(read))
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
    fn listed(&self, inodes: &HashSet<u64>) -> HashSet<(u64, u64)> {
        self.matched_files()
            .map(|matched| matched.files)
            .unwrap_or_default()
            .into_iter()
            .filter_map(|file| file.id)
            .filter(|(_, inode)| inodes.contains(inode))
            .collect()
    }

    /// Find the held files that have left their paths since the last pass, and
    /// decide for each file that has whether it is read on (see the module).
    pub(super) async fn follow_departures(&mut self) {
        use futures::StreamExt;
        // Opening a replacement below can ask which cursor held it. A
        // previous pass's index predates reads applied during that pass.
        self.holders = None;
        self.left_for_listed.clear();
        for rotated in &mut self.rotated {
            if rotated.replaying() || !Self::followed_unread(rotated) {
                continue;
            }
            if let Some(follow) = rotated.follow.as_mut() {
                // It may have been given a listed name since.
                follow.grew = Instant::now();
                follow.unlisted = false;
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
            let listed = self.listed(&inodes);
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
        let inode = held.inode;
        if unread > 0 {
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
        Self::read_on(&mut rotated);
        self.rotated.push(rotated);
    }

    /// Let go of the files read to their end that have not grown for
    /// [`Self::linger`].
    pub(super) fn stop_lingering(&mut self, only: Option<&str>) {
        let linger = self.linger;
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
            if len > follow.looked.max(replay.read_byte) {
                return true;
            }
            let rest = len.saturating_sub(replay.read_byte);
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
        let size = opened.file_size;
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
            self.held.insert(path.to_owned(), held);
        }
        Ok(())
    }

    /// Move `path`'s cursor to the file `opened`, of which nothing is read.
    fn start_on(&mut self, path: &str, why: Discontinuity, opened: FileIdentity) {
        self.note_departed(path);
        let cursor = self.cursors.entry(path.to_owned()).or_default();
        tracing::warn!(path, previous_read_byte = cursor.read_byte, "{why}");
        cursor.committed_byte = 0;
        cursor.confirmed_for = None;
        cursor.read_byte = 0;
        cursor.generations.discontinuity();
        cursor.set_delete_candidate(None);
        cursor.set_handed_on(false);
        cursor.seen = Some(opened);
        cursor.prefix = None;
    }

    /// Close one descriptor to make room for another, but none in `busy`,
    /// whose path this pass is reading. In this order:
    ///
    /// 1. one kept only in case its file is renamed, the longest without a new
    ///    line first - unless that has just happened, with lines unread;
    /// 2. one on a file that left its path, is read to its end and committed;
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
            .min_by_key(|(_, rotated)| (!rotated.resolved(), rotated.held.touched))
            .map(|(i, _)| i)
        else {
            return false;
        };
        let closed = self.rotated.remove(oldest);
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
        let unread = rotated.held.len();
        let unread = unread.map(|len| len.saturating_sub(read_byte));
        tracing::error!(
            path,
            inode,
            from = read_byte,
            unread_bytes = unread,
            error = %error,
            "{path}: the rest of the file that was renamed or removed (inode {inode}) cannot be \
             read, from byte {read_byte} on; it is not archived. Look for the file with \
             `find DIR -inum {inode}`, and copy it to a name a source pattern matches"
        );
        self.left_behind += 1;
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
    /// row takes the file from the marker, if the range is its first.
    pub(super) fn recovered_of_departed(&mut self, marker: &ProgressMarker) {
        let ProgressMarker::File {
            path,
            start_byte,
            end_byte,
            inode: Some(inode),
            file_size,
            content_fingerprint,
            tail_fingerprint,
            ..
        } = marker
        else {
            return;
        };
        let Some(tail) = continuity::Tail::at(*end_byte, tail_fingerprint.clone()) else {
            return;
        };
        let Some(cursor) = self.cursors.get_mut(path) else {
            return;
        };
        if cursor.committed_byte < *start_byte || cursor.committed_byte >= *end_byte {
            return;
        }
        let seen = cursor.seen.get_or_insert_with(|| FileIdentity {
            inode: Some(*inode),
            file_size: 0,
            mtime: None,
            ctime: None,
            pages: continuity::Pages::new(content_fingerprint.as_ref(), None),
        });
        if seen.inode != Some(*inode) {
            return;
        }
        seen.file_size = seen.file_size.max(*file_size);
        self.departed_to(path, *inode, *end_byte, Some(&tail));
    }

    /// `path`'s cursor is about to restart on another file. If no descriptor
    /// was kept on the one it leaves, what is unread of that one can only be
    /// reported ([`Self::report_unheld`]).
    pub(super) fn note_unheld(&mut self, path: &str, why: Discontinuity) {
        let Discontinuity::Rotated { from: inode, .. } = why else {
            return;
        };
        let previous = (path.to_owned(), inode);
        if self.settled_at_start.remove(&previous)
            || self.held.contains_key(path)
            || self.left_for_listed.contains(&previous)
            || self.follows(path, inode)
        {
            return;
        }
        let Some(cursor) = self.cursors.get(path).filter(|c| !c.handed_on()) else {
            return;
        };
        self.unheld.push(Unheld {
            path: path.to_owned(),
            inode,
            from: cursor.read_byte,
        });
    }

    /// Say which files were replaced at their path while no descriptor was
    /// kept on them, but for those a pattern matches under another name.
    pub(super) fn report_unheld(&mut self) {
        if self.unheld.is_empty() {
            return;
        }
        let unheld = std::mem::take(&mut self.unheld);
        let listed = self.listed(&unheld.iter().map(|file| file.inode).collect());
        let lost: Vec<Unheld> = unheld
            .into_iter()
            .filter(|file| !listed.iter().any(|(_, inode)| *inode == file.inode))
            .collect();
        self.left_behind += lost.len();
        for Unheld { path, inode, from } in lost.iter().take(MAX_NAMED) {
            tracing::warn!(
                path,
                inode,
                from,
                max = self.max_held,
                "{path}: the file read here (inode {inode}) was renamed or removed while no \
                 descriptor was kept on it, and no source pattern matches the name it has now; \
                 anything written to it after byte {from} is not archived. Look for it with \
                 `find DIR -inum {inode}`, and have a pattern match the names files are rotated to"
            );
        }
        if lost.len() > MAX_NAMED {
            tracing::warn!(
                files = lost.len() - MAX_NAMED,
                "more files were renamed or removed while no descriptor was kept on them"
            );
        }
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
    /// A file is looked for in its path's directory, by the inode, the first
    /// page and the page below its archived end. One that a source pattern
    /// matches is read under that name and not looked for. Nothing is said of
    /// one that is gone with its path, unless it was longer when it was last
    /// read than what is archived of it: that is how files are cleaned up.
    ///
    /// With the archived end equal to that length, a clean rotation followed
    /// by a compression cannot be told from a loss. It is said as "anything
    /// written after", and again at each start until a batch of the file now
    /// at the path is committed.
    #[cfg(unix)]
    pub fn report_left_behind(&mut self) {
        use std::os::unix::fs::DirEntryExt;
        let mut missing: Vec<Missing> = Vec::new();
        for (path, cursor) in &self.cursors {
            let Some(seen) = cursor.seen.as_ref().filter(|_| !cursor.handed_on()) else {
                continue;
            };
            let Some(inode) = seen.inode else { continue };
            let found = std::fs::metadata(path);
            let replaced = found.as_ref().is_ok_and(std::fs::Metadata::is_file);
            if !left(found, inode) {
                continue;
            }
            if self.rereads(path, inode) {
                // Recovery found this inode. Its replay can finish and drop
                // the descriptor before the replacement's first read.
                self.settled_at_start.insert((path.clone(), inode));
                continue;
            }
            missing.push(Missing {
                path: path.clone(),
                inode,
                archived: cursor.committed_byte,
                size: seen.file_size,
                replaced,
            });
        }
        if missing.is_empty() {
            return;
        }
        let listed = self.listed(&missing.iter().map(|file| file.inode).collect());
        missing.retain(|file| !listed.iter().any(|(_, inode)| *inode == file.inode));
        // Whatever is said here is not said again by the first read.
        self.settled_at_start
            .extend(missing.iter().map(|file| (file.path.clone(), file.inode)));
        missing.sort_unstable_by(|a, b| a.path.cmp(&b.path));

        // Each directory is listed once, however many files left it.
        let dir_of = |path: &str| -> PathBuf {
            let dir = Path::new(path).parent();
            dir.filter(|dir| !dir.as_os_str().is_empty())
                .unwrap_or(Path::new("."))
                .to_owned()
        };
        let mut wanted: HashMap<PathBuf, HashSet<u64>> = HashMap::new();
        for file in &missing {
            wanted
                .entry(dir_of(&file.path))
                .or_default()
                .insert(file.inode);
        }
        let mut named: HashMap<(&Path, u64), PathBuf> = HashMap::new();
        let mut unlisted: HashMap<&Path, String> = HashMap::new();
        for (dir, inodes) in &wanted {
            match std::fs::read_dir(dir) {
                Ok(entries) => {
                    for entry in entries.take(rotated::MAX_SCAN).flatten() {
                        if inodes.contains(&entry.ino()) {
                            named.insert((dir.as_path(), entry.ino()), entry.path());
                        }
                    }
                }
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => {
                    unlisted.insert(dir.as_path(), error.to_string());
                }
            }
        }

        let mut said = 0_usize;
        for file in &missing {
            let Missing {
                path,
                inode,
                archived,
                size,
                replaced,
            } = file;
            let dir = dir_of(path);
            let found = named
                .get(&(dir.as_path(), *inode))
                .and_then(|found| Some((found, self.unarchived_of(path, found)?)));
            let message = match (found, unlisted.get(dir.as_path())) {
                (Some((_, 0)), _) => continue,
                (Some((found, bytes)), _) => format!(
                    "{bytes} bytes of {} are not archived: it is the file last archived as \
                     {path}, up to byte {archived}, renamed since to a name no source pattern \
                     matches. It is not read. Copy it to a name a pattern matches, and have a \
                     pattern match the names files are rotated to",
                    found.display()
                ),
                (None, Some(why)) => format!(
                    "{path}: the file last archived here (inode {inode}, to byte {archived}) is \
                     not at the path, and could not be looked for ({why}). Anything written to \
                     it after byte {archived} is not in the archive"
                ),
                (None, None) if !replaced && size <= archived => continue,
                (None, None) => {
                    let held = if size > archived {
                        format!(" It held at least {size} bytes when last read.")
                    } else {
                        String::new()
                    };
                    format!(
                        "{path}: the file last archived here (inode {inode}, to byte {archived}) \
                         cannot be found. Anything written to it after byte {archived} is not in \
                         the archive.{held}"
                    )
                }
            };
            said += 1;
            if said <= MAX_NAMED {
                tracing::warn!(path, inode, archived_bytes = archived, "{message}");
            } else {
                tracing::debug!(path, inode, archived_bytes = archived, "{message}");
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

    /// A range of `path`'s file `inode` is read again from where the file is
    /// now, and that read goes on to its end.
    #[cfg(unix)]
    fn rereads(&self, path: &str, inode: u64) -> bool {
        self.rotated.iter().any(|rotated| {
            rotated.path == path && rotated.held.inode == inode && rotated.replaying()
        })
    }

    /// How many bytes of the file `found` are above what is archived of the
    /// file `path`'s cursor names, when it is proven to be that file.
    #[cfg(unix)]
    fn unarchived_of(&self, path: &str, found: &Path) -> Option<u64> {
        let cursor = self.cursors.get(path)?;
        let seen = cursor.seen.as_ref()?;
        let (content, tail) = (seen.pages.content()?, seen.pages.tail()?);
        let file = continuity::open_regular(found).ok()?;
        rotated::proves(
            &file,
            seen.inode?,
            &content,
            cursor.committed_byte,
            cursor.committed_byte,
            Some(&tail),
        )
        .then_some(())?;
        let len = file.metadata().ok()?.len();
        Some(len.saturating_sub(cursor.committed_byte))
    }
}
