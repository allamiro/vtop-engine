//! `delete_after_commit` and the ranges of a file that are not archived though
//! its position is above them: a range that failed and could not be handed
//! back is left behind, and the file is its only copy. The delete looks at the
//! last batch and the length of the file, which say nothing of such a range,
//! so the engine names them here.

use std::collections::HashMap;
use std::path::Path;

use vtop_core::types::{ContentFingerprint, ProgressMarker};

use super::{dev_ino, DeleteCandidate, FileSource};
use crate::continuity;

#[derive(Debug)]
struct Missing {
    start: u64,
    end: u64,
    /// The first page of the file, so that a file made later at the same inode
    /// is not kept for it.
    content: Option<ContentFingerprint>,
    /// The engine no longer tries to read it.
    given_up: bool,
}

impl Missing {
    /// Whether the range is of the file that begins with `now`. Not the page its
    /// last batch recorded: two pages of other lengths cannot be compared. Where
    /// one of them is not known, it is.
    fn is_of(&self, now: Option<&[u8]>) -> bool {
        let then = self.content.as_ref().zip(now);
        then.is_none_or(|(then, now)| then.matches_head(now))
    }
}

/// The first bytes of the file that is at `path` now, if it is `inode`.
fn head_of(path: &str, inode: u64) -> Option<Vec<u8>> {
    let (md, head) = continuity::probe(Path::new(path))?;
    let is_it = dev_ino(&md).is_some_and(|(_, at)| at == inode);
    is_it.then_some(head)
}

/// By inode: a file keeps its ranges under whatever name it is read.
#[derive(Debug, Default)]
pub(super) struct MissingRanges(HashMap<u64, Vec<Missing>>);

/// The inode and the bytes of a range of a file.
fn span(start: &ProgressMarker, end: &ProgressMarker) -> Option<(u64, u64, u64)> {
    match (start, end) {
        (
            ProgressMarker::File {
                inode: Some(inode),
                start_byte,
                ..
            },
            ProgressMarker::File { end_byte, .. },
        ) => Some((*inode, *start_byte, *end_byte)),
        _ => None,
    }
}

impl FileSource {
    /// Do not delete the file of the range from `start` to `end` before
    /// [`Self::release_for_range`]: the range is not archived. `given_up` when
    /// the engine will not try to read it again; the file then stays, and a
    /// line says so when it would have been deleted.
    pub fn keep_for_range(&mut self, start: &ProgressMarker, end: &ProgressMarker, given_up: bool) {
        let Some((inode, from, to)) = span(start, end).filter(|_| self.delete_after_commit) else {
            return;
        };
        let ranges = self.missing.0.entry(inode).or_default();
        ranges.retain(|range| (range.start, range.end) != (from, to));
        ranges.push(Missing {
            start: from,
            end: to,
            content: start.content_fingerprint().cloned(),
            given_up,
        });
    }

    /// The range [`Self::keep_for_range`] named is archived, or will be before
    /// the position of its file is past it.
    pub fn release_for_range(&mut self, start: &ProgressMarker, end: &ProgressMarker) {
        let Some((inode, from, to)) = span(start, end) else {
            return;
        };
        if let Some(ranges) = self.missing.0.get_mut(&inode) {
            ranges.retain(|range| (range.start, range.end) != (from, to));
            if ranges.is_empty() {
                self.missing.0.remove(&inode);
            }
        }
    }

    /// For tests in other crates: how many ranges keep their files.
    #[doc(hidden)]
    pub fn ranges_kept_for(&self) -> usize {
        self.missing.0.values().map(Vec::len).sum()
    }

    /// Whether a range of the file `inode` at `path` is to be read again. The
    /// store need not be asked for the file before: no answer could delete it,
    /// and each that says so puts the next question off for longer.
    pub(super) fn waits_for_a_range(&self, path: &str, inode: u64) -> bool {
        self.missing.0.get(&inode).is_some_and(|ranges| {
            let now = head_of(path, inode);
            let mut to_read = ranges.iter().filter(|range| !range.given_up);
            to_read.any(|range| range.is_of(now.as_deref()))
        })
    }

    /// Whether the file `path`'s delete is due for is still needed. A file
    /// with a range that was given up loses its candidate, so that the line is
    /// said once for each batch that covers the file to its end.
    pub(super) fn is_needed(&mut self, path: &str, candidate: &DeleteCandidate) -> bool {
        let Some(inode) = candidate.inode else {
            return false;
        };
        let Some(ranges) = self.missing.0.get_mut(&inode) else {
            return false;
        };
        let now = head_of(path, inode);
        ranges.retain(|range| range.is_of(now.as_deref()));
        if ranges.is_empty() {
            self.missing.0.remove(&inode);
            return false;
        }
        let given_up = ranges.iter().find(|range| range.given_up);
        let Some((start, end)) = given_up.map(|range| (range.start, range.end)) else {
            tracing::debug!(
                path,
                inode,
                "not deleted: a range of it is not archived yet"
            );
            return true;
        };
        if let Some(cursor) = self.cursors.get_mut(path) {
            cursor.set_delete_candidate(None);
        }
        self.notify(
            "not_archived",
            tracing::Level::WARN,
            path,
            Some(inode),
            candidate.end_byte,
            format!(
                "{path} was not deleted: its bytes {start}..{end} failed and were given up, and no \
                 batch is known to hold them. What is left of them can be in this file only. \
                 Unless you find them in the archive, archive them from a copy of the file under \
                 another name, then delete the file"
            ),
        );
        true
    }
}
