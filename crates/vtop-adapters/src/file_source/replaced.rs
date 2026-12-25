//! A copy of what a file held before its present content (#748).
//!
//! [`FileSource::recognise`] is given the newest committed row of each file,
//! and proves a `copytruncate` copy by the row of the original. A copy that is
//! archived to its end has nothing to read, so it gets no row of its own, and
//! the next commit of the original puts a row of new content in front of the
//! one that proved it. A later start then archived the copy again.
//!
//! Such a start looks among the rows behind the newest
//! (`StateStore::for_each_replaced_content`) for the files that are still
//! unnamed. The proof is that of any copy: every byte below the row's end, and
//! the committed ranges that hold them ([`prove_copy`]). These rows are used for
//! nothing else.

use super::*;

/// What a file held before: a row that proves a copy, and when the next
/// content of the file was read.
#[derive(Debug, Clone)]
pub struct ReplacedContent {
    pub row: CommittedFile,
    /// A copy of the row's bytes was written before this.
    pub replaced_at: DateTime<Utc>,
}

/// How many rows are kept for the files a start looks at, and not one for
/// each time a file with the same first page was archived.
const MAX_KEPT: usize = 4_096;

const FULL_PAGE: u64 = ContentFingerprint::MAX_LEN as u64;

/// The rows of replaced contents that start like a file no seed names.
#[derive(Debug, Default)]
pub struct WantedContents {
    /// The first pages, of no more than [`MAX_TOLD_APART`] files. With more, a
    /// row whose content was read below a full page is not looked for.
    heads: Vec<Vec<u8>>,
    /// The digests of the first bytes of the files, by their number.
    digests: HashMap<u64, std::collections::HashSet<String>>,
    pub(super) kept: Vec<ReplacedContent>,
}

impl WantedContents {
    /// What the files that start with `heads` are looked for by.
    pub(super) fn of(heads: impl IntoIterator<Item = Vec<u8>>) -> Self {
        let mut wanted = Self::default();
        let mut full = std::collections::HashSet::new();
        for (n, head) in heads.into_iter().enumerate() {
            if head.len() as u64 == FULL_PAGE {
                full.insert(vtop_core::checksum::sha256_bytes(&head));
            }
            if n < MAX_TOLD_APART {
                wanted.heads.push(head);
            } else {
                wanted.heads.clear();
            }
        }
        wanted.digests.insert(FULL_PAGE, full);
        wanted
    }

    /// Take `content` if one of the files starts like it. Of more than
    /// [`MAX_KEPT`], the ones replaced last stay.
    pub fn keep(&mut self, content: ReplacedContent) {
        let Some(page) = &content.row.archived.content else {
            return;
        };
        let heads = &self.heads;
        let alike = self.digests.entry(page.len).or_insert_with(|| {
            let len = usize::try_from(page.len).unwrap_or(usize::MAX);
            let first = heads.iter().filter_map(|head| head.get(..len));
            first.map(vtop_core::checksum::sha256_bytes).collect()
        });
        if !alike.contains(&page.sha256) {
            return;
        }
        self.kept.push(content);
        if self.kept.len() >= 2 * MAX_KEPT {
            self.keep_newest(MAX_KEPT);
        }
    }

    fn keep_newest(&mut self, n: usize) {
        self.kept
            .sort_unstable_by_key(|content| std::cmp::Reverse(content.replaced_at));
        self.kept.truncate(n);
    }
}

impl FileSource {
    /// What [`Self::recognise_replaced`] needs of the ledger, once
    /// [`Self::recognise`] is done. `None` when it left no file that is not
    /// empty without a seed that names it.
    pub fn wanted_contents(&self) -> Option<WantedContents> {
        if self.cursors.is_empty() {
            return None;
        }
        let mut files = self.unnamed_files();
        files.retain(|file| file.len > 0);
        let head = |file: &Unnamed| first_page(&file.path).map(|(_, head)| head);
        (!files.is_empty()).then(|| WantedContents::of(files.iter().filter_map(head)))
    }

    /// Resume each file that is a copy of what another file held before
    /// ([`copied_rows`], [`prove_copy`]) at the end of what was archived of
    /// that. Returns what it resumed.
    ///
    /// Contents with the same bytes are not told apart, so two rules keep a
    /// file that is no copy from being passed over for its bytes alone. A
    /// file last written after the content was replaced is not a copy of it.
    /// And a row resumes one file. Of several rows that prove a file, the one
    /// that ends last is taken. Where the file is resumed is not the row's to
    /// say, but that of the committed `ranges` below it ([`archived`]), which
    /// [`Self::archived_ranges`](WantedContents::archived_ranges) asked for.
    ///
    /// A file with nothing after that gets no row, and is hashed again at
    /// each start.
    pub async fn recognise_replaced(
        &mut self,
        wanted: WantedContents,
        ranges: &ArchivedRanges,
    ) -> Vec<Recognised> {
        let contents = wanted.kept;
        let by_head = ByHead::of(contents.iter().map(|content| &content.row));
        let mut used = std::collections::HashSet::new();
        let mut recognised = Vec::new();
        for Unnamed {
            path, inode, len, ..
        } in self.unnamed_files()
        {
            let Some((file, head)) = first_page(&path) else {
                continue;
            };
            let Some(written) = file.metadata().and_then(|md| md.modified()).ok() else {
                continue;
            };
            let written = DateTime::<Utc>::from(written);
            let mut rows = by_head.starting(&head);
            rows.retain(|n| {
                let ReplacedContent { row, replaced_at } = &contents[*n];
                written <= *replaced_at
                    && !used.contains(n)
                    && copied_rows([row], &path, inode, len, &head).count() == 1
            });
            rows.sort_by_key(|n| std::cmp::Reverse(contents[*n].row.archived.end_byte));
            let file = std::sync::Arc::new(file);
            for n in rows {
                let row = &contents[n].row;
                let Some(of) = CopyOf::of(row, inode).filter(|of| of.has_pages(&file)) else {
                    continue;
                };
                let (file, archived, proving) = (file.clone(), ranges.below(row), path.clone());
                let proving = move || prove_copy(&file, &of, archived, &proving);
                if let Ok(Some(copy)) = tokio::task::spawn_blocking(proving).await {
                    used.insert(n);
                    recognised.push(self.resume_copy(path, inode, row, copy));
                    break;
                }
            }
        }
        recognised
    }
}
