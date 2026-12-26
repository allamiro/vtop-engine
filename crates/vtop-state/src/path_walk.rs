//! The newest committed row of a file whose path has had others since.
//!
//! `logrotate` renames a file and the next one is written at its path, so the
//! rows of a path are of many files, and those of an old one can lie behind
//! millions. No index has the inode. The rows are gone through a page at a time,
//! the newest first, and what is kept is how far that came and where the newest
//! row of each file is.

use std::collections::HashMap;
use std::time::Instant;

use vtop_core::errors::VtopError;
use vtop_core::types::SourceType;

use crate::models::{Newest, RowKey};
use crate::store::StateStore;

/// How many rows one question looks at.
pub const ROWS_OF_A_PAGE: u32 = 10_000;

/// How many files of a path are kept. A path that was replaced for each batch
/// has as many files as rows.
pub const FILES_OF_A_PATH: usize = 10_000;

/// How far the committed rows of one path were gone through.
///
/// It holds while rows are added: a row is never created below an older one
/// (`row_stamps` in vtop-cli), so those that were added lie above the first one
/// seen, and each question looks at them first. It does not hold for a file with
/// a batch that was created before and is committed later. The caller sees that
/// there is none, or drops the walk. A row that was kept can be pruned since.
/// Then the walk begins again.
#[derive(Debug)]
pub struct PathWalk {
    page: u32,
    most_files: usize,
    /// The newest row that was looked at.
    top: Option<RowKey>,
    /// The rows from here on were not looked at.
    below: Option<RowKey>,
    is_done: bool,
    files: HashMap<u64, RowKey>,
    /// The only file that is asked about: no other is kept.
    only: Option<u64>,
    /// A file was passed that there was no room for.
    has_left_out: bool,
}

impl PathWalk {
    /// For any file of a path.
    pub fn of_all_files() -> Self {
        Self::with(ROWS_OF_A_PAGE, FILES_OF_A_PATH, None)
    }

    /// For the file `inode` alone.
    pub fn of_file(inode: u64) -> Self {
        Self::with(ROWS_OF_A_PAGE, FILES_OF_A_PATH, Some(inode))
    }

    pub(crate) fn with(page: u32, most_files: usize, only: Option<u64>) -> Self {
        Self {
            page,
            most_files,
            top: None,
            below: None,
            is_done: false,
            files: HashMap::new(),
            only,
            has_left_out: false,
        }
    }

    /// The same with pages of `rows`.
    pub fn in_pages_of(self, rows: u32) -> Self {
        Self::with(rows, self.most_files, self.only)
    }

    /// The newest committed row of the file `inode` at `path`: among the last
    /// ones of the path, as a rule. Else the walk goes on, to the end of the path
    /// if need be, or until `until`, but by one page at least. "Not known" is an
    /// answer for now: the next question goes on from there.
    pub async fn newest_of_file(
        &mut self,
        store: &dyn StateStore,
        source_type: &SourceType,
        path: &str,
        inode: u64,
        until: Option<Instant>,
    ) -> Result<Newest, VtopError> {
        let near = store.newest_of_file(source_type.clone(), path, inode, None, self.page);
        let near = near.await?;
        if !matches!(near, Newest::NotKnown) {
            return Ok(near);
        }
        // It can have been among those that were left out. One that is asked about
        // is not left out from then on.
        let was_left_out = self.has_left_out;
        self.look_at_new_rows(store, source_type, path, inode)
            .await?;
        if was_left_out && !self.files.contains_key(&inode) {
            return Ok(Newest::NotKnown);
        }
        loop {
            if let Some(key) = self.files.get(&inode) {
                let from = Some((key.0.as_str(), key.1.as_str()));
                let of = source_type.clone();
                let row = store.newest_of_file(of, path, inode, from, self.page);
                if let Newest::Is(rows) = row.await? {
                    return Ok(Newest::Is(rows));
                }
                *self = Self::with(self.page, self.most_files, self.only);
            }
            if self.is_done {
                return Ok(Newest::Absent);
            }
            let from = self.below.clone();
            let page = store
                .files_of_a_path(source_type.clone(), path, (from.as_ref(), None), self.page)
                .await?;
            if self.top.is_none() {
                self.top = page.first;
            }
            self.is_done = page.last.is_none();
            self.below = page.last.or(from);
            for (file, key) in page.files {
                self.keep(file, key, inode, false);
            }
            let is_over = until.is_some_and(|until| Instant::now() >= until);
            if is_over && !self.is_done && !self.files.contains_key(&inode) {
                return Ok(Newest::NotKnown);
            }
        }
    }

    /// Look at the rows that were added since the last question. Nothing is
    /// changed unless all of them were read.
    async fn look_at_new_rows(
        &mut self,
        store: &dyn StateStore,
        source_type: &SourceType,
        path: &str,
        asked: u64,
    ) -> Result<(), VtopError> {
        let Some(top) = self.top.clone() else {
            return Ok(());
        };
        let (mut first, mut below) = (None, None);
        let mut newer: HashMap<u64, RowKey> = HashMap::new();
        loop {
            let between = (below.as_ref(), Some(&top));
            let page = store
                .files_of_a_path(source_type.clone(), path, between, self.page)
                .await?;
            first = first.or(page.first);
            for (file, key) in page.files {
                if self.only.is_none_or(|only| only == file) {
                    newer.entry(file).or_insert(key);
                }
            }
            below = page.last;
            if below.is_none() {
                break;
            }
        }
        for (file, key) in newer {
            self.keep(file, key, asked, true);
        }
        self.top = first.or(Some(top));
        Ok(())
    }

    /// Keep where the newest row of `file` is. `asked` always has a place.
    fn keep(&mut self, file: u64, key: RowKey, asked: u64, is_newer: bool) {
        if self.only.is_some_and(|only| only != file) {
            return;
        }
        if let Some(known) = self.files.get_mut(&file) {
            if is_newer {
                *known = key;
            }
        } else if file == asked || self.files.len() < self.most_files {
            self.files.insert(file, key);
        } else {
            self.has_left_out = true;
        }
    }
}
