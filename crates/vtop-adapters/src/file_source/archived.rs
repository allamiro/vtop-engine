//! What is archived of a file that another one is a copy of (#748).
//!
//! The digest in a committed row is of every byte that was READ below its end.
//! It does not say that they are ARCHIVED: a range can fail and be gone from
//! the file before it is read again, while a row above it is committed. A copy
//! can still hold that range, so it is resumed no further than the committed
//! ranges reach from byte 0 without a gap.
//!
//! Each range counts by its own digest, which has to be that of the copy at
//! the range's end. The digest is taken over the bytes as they were read, the
//! batch's own among them. So where it matches, the copy holds in
//! `start..end` what the batch read there, and a committed batch has archived
//! that. Of the bytes below `start` it says nothing, and they need a range of
//! their own.
//!
//! Two contents of a file can begin with the same bytes: a header, or lines
//! without a time. What was archived of the older one says nothing of the one
//! that was copied. The digest cannot tell them apart, but later rows can: one
//! of other bytes was read from an older content, and one that was not committed
//! was read where the older content was read before. So the rows are gone
//! through from the newest one back ([`RangeProof::archived`]).
//!
//! A copy of what a file held before its present content is proven by a row
//! behind the newest ([`replaced`]). The rows that came after that content are
//! left out, and the rest is gone through in the same way.

use super::*;
use std::collections::BTreeSet;

/// How many rows a start holds. The oldest are passed over, and a copy that
/// needs them is read from its start.
const MAX_ROWS: usize = 1 << 18;

/// What a row of the ledger says of the file its batch was read from.
#[derive(Debug, Clone)]
pub struct LedgerRow {
    /// `None` for a row that recorded no inode.
    pub inode: Option<u64>,
    pub start_byte: u64,
    pub end_byte: u64,
    /// Whether the row is SOURCE_COMMITTED.
    pub committed: bool,
    /// The file's first page as the read saw it.
    pub content: Option<ContentFingerprint>,
    /// Of every byte of the file below `end_byte`.
    pub prefix: Option<PrefixDigest>,
}

impl LedgerRow {
    /// Whether the row is of another content than that of a file which starts
    /// with `head`. Unknown answers no.
    fn is_of_another_content(&self, head: &[u8]) -> bool {
        self.content
            .as_ref()
            .is_some_and(|content| content.len <= head.len() as u64 && !content.matches_head(head))
    }
}

/// The rows of the files that new files may be copies of
/// (`StateStore::for_each_file_range`).
#[derive(Debug, Default)]
pub struct LedgerRows {
    /// By path.
    of: HashMap<String, PathRows>,
    held: usize,
    /// The place of each row that proves a content a file held before, among
    /// the rows of its path, by its batch.
    proving: HashMap<String, Option<usize>>,
    /// How many files are hashed for them, and how many bytes, at most.
    to_hash: (usize, u64),
}

#[derive(Debug, Default)]
struct PathRows {
    /// The files there that are looked for.
    inodes: std::collections::HashSet<u64>,
    /// Newest first.
    rows: Vec<LedgerRow>,
}

impl LedgerRows {
    /// The paths to read the rows of. Without one there is nothing to read.
    pub fn paths(&self) -> Vec<String> {
        self.of.keys().cloned().collect()
    }

    /// What to say before the files are hashed, if that is more than `above`
    /// bytes: a start reads nothing new meanwhile, and one that is silent for
    /// minutes looks like one that hangs.
    pub fn long_work(&self, above: u64) -> Option<String> {
        let (files, bytes) = self.to_hash;
        (bytes > above).then(|| {
            format!(
                "comparing up to {files} file(s), {bytes} bytes in all, with what is archived \
                 under other names: every byte is read once. The engine reads nothing new until \
                 that is done, and an orderly stop waits for it. Do not kill the engine for it: \
                 the next start would begin again. Nothing is lost by that"
            )
        })
    }

    /// Take the row of `batch_id`, of a file at `path`, if it can be of one
    /// that is looked for. It is older than those taken before it. One without
    /// an inode can be of any file at the path: it is taken if it was not
    /// committed.
    pub fn keep(&mut self, path: &str, batch_id: &str, row: LedgerRow) {
        let Some(at) = self.of.get_mut(path) else {
            return;
        };
        let wanted = match row.inode {
            Some(inode) => at.inodes.contains(&inode),
            None => !row.committed,
        };
        if !wanted || self.held >= MAX_ROWS {
            return;
        }
        if let Some(place) = self.proving.get_mut(batch_id) {
            *place = Some(at.rows.len());
        }
        at.rows.push(row);
        self.held += 1;
    }

    fn add_file(&mut self, row: &CommittedFile) {
        if let Some(inode) = row.archived.inode {
            let at = self.of.entry(row.path.clone()).or_default();
            at.inodes.insert(inode);
        }
    }

    /// The rows of the file of `row`, newest first.
    pub(super) fn of(&self, row: &CommittedFile) -> Vec<LedgerRow> {
        self.rows_from(row, 0)
    }

    /// The same without those of every content that came after the one
    /// `batch_id` ended, which is a row of that file. None if that row is not
    /// held.
    pub(super) fn of_content(&self, row: &CommittedFile, batch_id: &str) -> Vec<LedgerRow> {
        let place = self.proving.get(batch_id).copied().flatten();
        let Some((place, at)) = place.zip(self.of.get(&row.path)) else {
            return Vec::new();
        };
        // The next committed row is of the content after it.
        let newer = at.rows[..place].iter();
        let next = newer
            .enumerate()
            .rfind(|(_, newer)| newer.committed && newer.inode == row.archived.inode);
        self.rows_from(row, next.map_or(0, |(n, _)| n + 1))
    }

    fn rows_from(&self, row: &CommittedFile, first: usize) -> Vec<LedgerRow> {
        let rows = self.of.get(&row.path).into_iter().flat_map(|at| &at.rows);
        rows.skip(first)
            .filter(|known| known.inode.is_none() || known.inode == row.archived.inode)
            .cloned()
            .collect()
    }
}

/// How far a copy is archived.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct Archived {
    /// Every byte below it is.
    pub(super) end: u64,
    /// The digest of those bytes; `None` when there are none.
    pub(super) digest: Option<PrefixDigest>,
    /// The next byte from which on something is archived, or the end of what
    /// was read.
    pub(super) next: u64,
}

/// Finds out how far a copy is archived while it is hashed.
pub(super) struct RangeProof {
    /// Newest first.
    rows: Vec<LedgerRow>,
    /// The end of what was read, which the copy is hashed up to.
    read_to: u64,
    /// The ends of the committed rows up to there with their places, the
    /// lowest last.
    ends: Vec<(u64, usize)>,
    /// Whether the copy has the digest of the row.
    same: Vec<bool>,
}

impl RangeProof {
    pub(super) fn of(rows: Vec<LedgerRow>, read_to: u64) -> Self {
        let known = rows.iter().enumerate();
        let mut ends: Vec<(u64, usize)> = known
            .filter(|(_, row)| row.committed && row.prefix.is_some() && row.end_byte <= read_to)
            .map(|(n, row)| (row.end_byte, n))
            .collect();
        ends.sort_unstable_by(|a, b| b.cmp(a));
        Self {
            same: vec![false; rows.len()],
            rows,
            read_to,
            ends,
        }
    }

    /// Where [`Self::hashed_to`] has to be told next.
    pub(super) fn next_end(&self) -> Option<u64> {
        self.ends.last().map(|(end, _)| *end)
    }

    /// The copy is hashed up to the end of `chain`.
    pub(super) fn hashed_to(&mut self, chain: &PrefixChain) {
        while let Some(&(end, n)) = self.ends.last() {
            if end > chain.pos() {
                break;
            }
            self.ends.pop();
            self.same[n] = self.rows[n].prefix.as_ref() == Some(&chain.digest());
        }
    }

    /// How far the copy, which starts with `head`, is archived.
    ///
    /// From the newest row back, a committed one counts if the copy has its
    /// digest. The first committed one of other bytes ends it: that and all
    /// before it are of an older content. A row that was not committed shows
    /// that the file was read again from its start on, so of the rows before
    /// it, only those that end below count.
    pub(super) fn archived(self, head: &[u8]) -> Archived {
        let mut read_again_from = u64::MAX;
        let mut counted = Vec::new();
        for (row, same) in self.rows.into_iter().zip(self.same) {
            if !row.committed {
                if !row.is_of_another_content(head) {
                    read_again_from = read_again_from.min(row.start_byte);
                }
            } else if !same {
                break;
            } else if row.end_byte <= read_again_from {
                counted.push(row);
            }
        }
        counted.sort_unstable_by_key(|row| row.end_byte);
        let mut end = 0;
        let mut digest = None;
        for row in &counted {
            if row.start_byte <= end && row.end_byte > end {
                end = row.end_byte;
                digest.clone_from(&row.prefix);
            }
        }
        let above = counted.iter().map(|row| row.start_byte);
        let next = above.filter(|start| *start > end).min();
        Archived {
            end,
            digest,
            next: next.unwrap_or(self.read_to),
        }
    }
}

/// Committed rows by the first page they recorded, so that a file is compared
/// with the rows it starts like and not with every one.
pub(super) struct ByHead<'r> {
    /// The lengths of those pages.
    lens: BTreeSet<usize>,
    /// The places of the rows, by the digest of the page and its length.
    rows: HashMap<(&'r str, usize), Vec<usize>>,
}

impl<'r> ByHead<'r> {
    pub(super) fn of(rows: impl IntoIterator<Item = &'r CommittedFile>) -> Self {
        let mut by_head = Self {
            lens: BTreeSet::new(),
            rows: HashMap::new(),
        };
        for (n, row) in rows.into_iter().enumerate() {
            let Some(page) = &row.archived.content else {
                continue;
            };
            let Ok(len) = usize::try_from(page.len) else {
                continue;
            };
            by_head.lens.insert(len);
            let page = (page.sha256.as_str(), len);
            by_head.rows.entry(page).or_default().push(n);
        }
        by_head
    }

    /// The places of the rows that a file starting with `head` starts like.
    pub(super) fn starting(&self, head: &[u8]) -> Vec<usize> {
        let lens = || self.lens.iter().copied();
        let digests = vtop_core::checksum::sha256_of_prefixes(head, lens());
        let pages = digests.iter().zip(lens());
        let rows = pages.filter_map(|(digest, len)| self.rows.get(&(digest.as_str(), len)));
        rows.flatten().copied().collect()
    }
}

impl WantedRows {
    /// The files whose rows [`FileSource::recognise`] needs.
    pub fn ledger_rows(&self, fs: &FileSource) -> LedgerRows {
        // Hashed only if one row is like it, and not when it is decided.
        fs.ledger_rows_of(&self.kept, |file, alike| match alike {
            [row] if self.left.as_ref().is_none_or(|left| left.contains(file)) => {
                row.archived.end_byte
            }
            _ => 0,
        })
    }
}

impl WantedContents {
    /// The files whose rows [`FileSource::recognise_replaced`] needs.
    pub fn ledger_rows(&self, fs: &FileSource) -> LedgerRows {
        // The one that ends last is tried first.
        let mut rows =
            fs.ledger_rows_of(self.kept.iter().map(|content| &content.row), |_, alike| {
                let ends = alike.iter().map(|row| row.archived.end_byte);
                ends.max().unwrap_or(0)
            });
        rows.prove_by(&self.kept);
        rows
    }
}

impl LedgerRows {
    fn prove_by(&mut self, contents: &[ReplacedContent]) {
        let ids = contents.iter().map(|content| content.batch_id.clone());
        self.proving.extend(ids.map(|id| (id, None)));
    }
}

impl FileSource {
    /// The files, without their rows, that a file no seed names can be a copy
    /// of by one of `rows`. A file that comes or changes later has none, and is
    /// read from its start. `hashes` says how much of the file at a path is
    /// hashed when these rows are like it.
    fn ledger_rows_of<'r>(
        &self,
        rows: impl IntoIterator<Item = &'r CommittedFile>,
        hashes: impl Fn(&str, &[&CommittedFile]) -> u64,
    ) -> LedgerRows {
        let rows: Vec<&CommittedFile> = rows.into_iter().collect();
        let by_head = ByHead::of(rows.iter().copied());
        let mut known = LedgerRows::default();
        for file in self.files_to_compare() {
            let Some((_, head)) = first_page(&file.path) else {
                continue;
            };
            let alike = by_head.starting(&head).into_iter().map(|n| rows[n]);
            let mut alike = rows_to_prove(alike, &file, &head);
            if file.again {
                alike.retain(|row| row.archived.end_byte <= self.compared_again_at_most);
            }
            let bytes = hashes(&file.path, &alike);
            known.to_hash.0 += usize::from(bytes > 0);
            known.to_hash.1 = known.to_hash.1.saturating_add(bytes);
            for row in alike {
                known.add_file(row);
            }
        }
        known
    }
}

#[cfg(test)]
impl LedgerRows {
    /// Every byte below the end of each row archived.
    pub(super) fn whole<'r>(rows: impl IntoIterator<Item = &'r CommittedFile>) -> Self {
        let mut all = Self::default();
        for row in rows {
            all.add_file(row);
            all.keep(&row.path, "", whole(row));
        }
        all
    }

    /// The files of `contents`, without their rows.
    pub(super) fn wanted_for(contents: &[ReplacedContent]) -> Self {
        let mut all = Self::default();
        all.prove_by(contents);
        for content in contents {
            all.add_file(&content.row);
        }
        all
    }

    /// Every byte below the end of each of `contents` archived.
    pub(super) fn whole_contents(contents: &[ReplacedContent]) -> Self {
        let mut all = Self::wanted_for(contents);
        for ReplacedContent { batch_id, row, .. } in contents {
            all.keep(&row.path, batch_id, whole(row));
        }
        all
    }

    /// `rows`, newest first, for the file of `row`.
    pub(super) fn given(row: &CommittedFile, rows: &[LedgerRow]) -> Self {
        let mut all = Self::default();
        all.add_file(row);
        for one in rows {
            all.keep(&row.path, "", one.clone());
        }
        all
    }

    /// The same for `content`, which the newest of `rows` proves.
    pub(super) fn given_content(content: &ReplacedContent, rows: &[LedgerRow]) -> Self {
        let mut all = Self::given(&content.row, rows);
        all.proving.insert(content.batch_id.clone(), Some(0));
        all
    }
}

/// The row of a batch that read the file from its start to the end of `row`.
#[cfg(test)]
pub(super) fn whole(row: &CommittedFile) -> LedgerRow {
    LedgerRow {
        inode: row.archived.inode,
        start_byte: 0,
        end_byte: row.archived.end_byte,
        committed: true,
        content: row.archived.content.clone(),
        prefix: row.prefix.clone(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hashed(text: &[u8]) -> PrefixChain {
        let mut chain = PrefixChain::new();
        chain.update(text);
        chain
    }

    /// A batch that read `start..end` of a file while that held the text.
    type Batch<'a> = (&'a [u8], u64, u64, bool);

    fn row((text, start, end, committed): Batch) -> LedgerRow {
        LedgerRow {
            inode: Some(7),
            start_byte: start,
            end_byte: end,
            committed,
            content: ContentFingerprint::of(&text[..text.len().min(4)]),
            prefix: Some(hashed(&text[..end as usize]).digest()),
        }
    }

    /// How far `copy` is archived by the batches, given in the order they were
    /// read, and where the first gap ends.
    fn archived(copy: &[u8], rows: Vec<LedgerRow>) -> (u64, u64) {
        let mut proof = RangeProof::of(rows, copy.len() as u64);
        let mut chain = PrefixChain::new();
        proof.hashed_to(&chain);
        while let Some(end) = proof.next_end() {
            chain.update(&copy[chain.pos() as usize..end as usize]);
            proof.hashed_to(&chain);
        }
        let got = proof.archived(copy);
        let want = (got.end > 0).then(|| hashed(&copy[..got.end as usize]).digest());
        assert_eq!(got.digest, want);
        (got.end, got.next)
    }

    /// The copy in all of these is `T`, and the last row is the one that
    /// proves it.
    #[test]
    fn a_copy_is_archived_as_far_as_the_committed_ranges_reach_without_a_gap() {
        const T: &[u8] = b"0123456789abcdefghij";
        let (alike, fresh): (&[u8], &[u8]) = (b"0123456789ABCDEFGHIJ", b"ABCDEFGHIJKLMNOPQRST");
        let (yes, no) = (true, false);
        let cases: [(&str, &[Batch], (u64, u64)); 19] = [
            (
                "whole",
                &[(T, 0, 5, yes), (T, 5, 12, yes), (T, 12, 20, yes)],
                (20, 20),
            ),
            (
                "no row of a gap",
                &[(T, 0, 5, yes), (T, 12, 20, yes)],
                (5, 12),
            ),
            (
                "no row of the start",
                &[(T, 5, 12, yes), (T, 12, 20, yes)],
                (0, 5),
            ),
            ("one byte", &[(T, 0, 5, yes), (T, 6, 20, yes)], (5, 6)),
            (
                "a failed row",
                &[(T, 0, 5, yes), (T, 5, 12, no), (T, 12, 20, yes)],
                (5, 12),
            ),
            (
                "failed and read again from byte 0",
                &[
                    (T, 0, 5, no),
                    (T, 5, 12, yes),
                    (T, 0, 5, yes),
                    (T, 5, 20, yes),
                ],
                (20, 20),
            ),
            (
                "failed, and what was read again too",
                &[
                    (T, 0, 5, yes),
                    (T, 5, 12, no),
                    (T, 5, 12, no),
                    (T, 12, 20, yes),
                ],
                (5, 12),
            ),
            (
                "committed after the one above",
                &[
                    (T, 0, 5, yes),
                    (T, 12, 20, yes),
                    (T, 5, 12, yes),
                    (T, 12, 20, yes),
                ],
                (20, 20),
            ),
            (
                "archived twice",
                &[(T, 0, 5, yes), (T, 0, 12, yes), (T, 3, 20, yes)],
                (20, 20),
            ),
            (
                "within another",
                &[(T, 0, 12, yes), (T, 5, 8, yes), (T, 8, 20, yes)],
                (20, 20),
            ),
            (
                "not finished when the engine stopped",
                &[(T, 0, 20, yes), (b"0123456789abcdefghijk", 20, 21, no)],
                (20, 20),
            ),
            // The file held something else before.
            (
                "other bytes that fit into the gap",
                &[(fresh, 0, 5, yes), (fresh, 5, 12, yes), (T, 12, 20, yes)],
                (0, 12),
            ),
            (
                "the same first bytes, and then others",
                &[(alike, 0, 10, yes), (alike, 10, 12, yes), (T, 10, 20, yes)],
                (0, 10),
            ),
            (
                "the same first bytes, and a longer one",
                &[(alike, 0, 10, yes), (T, 10, 20, yes)],
                // Nothing tells it from one content that grew.
                (20, 20),
            ),
            (
                "the same first bytes, which then failed",
                &[(alike, 0, 10, yes), (T, 0, 10, no), (T, 10, 20, yes)],
                (0, 10),
            ),
            (
                "the same first bytes, of which the last failed",
                &[
                    (alike, 0, 5, yes),
                    (alike, 5, 10, yes),
                    (T, 0, 5, yes),
                    (T, 5, 10, no),
                    (T, 10, 20, yes),
                ],
                (5, 10),
            ),
            (
                "a failed one of an older content",
                &[(fresh, 0, 12, no), (T, 0, 20, yes)],
                (20, 20),
            ),
            (
                "a failed one of a newer content",
                &[(T, 0, 20, yes), (fresh, 0, 12, no)],
                (20, 20),
            ),
            (
                "a row above the end",
                &[
                    (T, 0, 12, yes),
                    (b"0123456789abcdefghijk", 12, 21, yes),
                    (T, 12, 20, yes),
                ],
                (0, 12),
            ),
        ];
        for (case, batches, want) in cases {
            let rows = batches.iter().rev().map(|batch| row(*batch)).collect();
            assert_eq!(archived(T, rows), want, "{case}");
        }
        assert_eq!(archived(T, vec![]), (0, 20), "nothing");
        // A row that cannot be told from one of this content counts as one.
        let mut unknown = row((fresh, 0, 5, false));
        for content in [None, ContentFingerprint::of(&[b'x'; 21])] {
            unknown.content = content;
            let rows = vec![row((T, 5, 20, true)), unknown.clone(), row((T, 0, 5, true))];
            assert_eq!(archived(T, rows), (0, 5));
        }
        let mut no_digest = row((T, 5, 12, true));
        no_digest.prefix = None;
        let rows = vec![row((T, 12, 20, true)), no_digest, row((T, 0, 5, true))];
        assert_eq!(archived(T, rows), (0, 12), "a row without a digest");
    }

    fn file(text: &[u8]) -> CommittedFile {
        CommittedFile {
            path: "/a.log".into(),
            archived: ArchivedEnd {
                inode: Some(7),
                end_byte: text.len() as u64,
                content: ContentFingerprint::of(text),
                tail: ContentFingerprint::of_tail(text),
            },
            observed_size: None,
            prefix: Some(hashed(text).digest()),
            ctime: None,
        }
    }

    /// A copy of what a file held before is proven by a row that is not the
    /// newest. The rows of the contents that came later neither archive a range
    /// of it nor take one away, whatever bytes they begin with.
    #[test]
    fn a_copy_of_an_earlier_content_is_archived_by_the_rows_of_that_content() {
        const T: &[u8] = b"0123456789abcdefghij";
        let (alike, fresh): (&[u8], &[u8]) = (b"0123456789ABCDEFGHIJ", b"ABCDEFGHIJKLMNOPQRST");
        let (yes, no) = (true, false);
        // The rows in the order they were read, the place of the one that
        // proves the copy, and how far the copy is archived.
        type Case<'a> = (&'a str, &'a [Batch<'a>], usize, (u64, u64));
        let cases: [Case; 9] = [
            (
                "other bytes came later",
                &[(T, 0, 12, yes), (T, 12, 20, yes), (fresh, 0, 5, yes)],
                1,
                (20, 20),
            ),
            (
                "the lost range came later in other lines",
                &[(T, 0, 10, no), (T, 10, 20, yes), (alike, 0, 10, yes)],
                1,
                (0, 10),
            ),
            (
                "the same bytes came later, and failed",
                &[
                    (T, 0, 20, yes),
                    (alike, 0, 5, yes),
                    (alike, 5, 10, no),
                    (alike, 0, 10, no),
                ],
                0,
                (20, 20),
            ),
            (
                // Nothing tells whether it is of the content that is copied.
                "the same bytes failed next",
                &[(T, 0, 20, yes), (alike, 0, 10, no), (alike, 0, 10, yes)],
                0,
                (0, 20),
            ),
            (
                "other bytes failed next",
                &[(T, 0, 20, yes), (fresh, 0, 10, no), (fresh, 0, 10, yes)],
                0,
                (20, 20),
            ),
            (
                "all of it came again, and only that is whole",
                &[
                    (T, 0, 10, no),
                    (T, 10, 20, yes),
                    (T, 0, 10, yes),
                    (T, 10, 20, yes),
                ],
                1,
                (0, 10),
            ),
            (
                "the same bytes came before it",
                &[
                    (alike, 0, 10, yes),
                    (T, 0, 10, no),
                    (T, 10, 20, yes),
                    (fresh, 0, 5, yes),
                ],
                2,
                (0, 10),
            ),
            (
                "a gap",
                &[(T, 0, 5, yes), (T, 12, 20, yes), (fresh, 0, 5, yes)],
                1,
                (5, 12),
            ),
            (
                "the third content before the newest",
                &[
                    (T, 0, 20, yes),
                    (fresh, 0, 20, yes),
                    (alike, 0, 20, yes),
                    (fresh, 0, 3, yes),
                ],
                0,
                (20, 20),
            ),
        ];
        let of = file(T);
        for (case, batches, proves, want) in cases {
            let mut rows = LedgerRows::default();
            rows.add_file(&of);
            rows.of.get_mut("/a.log").unwrap().inodes.insert(8);
            rows.proving.insert("proves".into(), None);
            for (n, batch) in batches.iter().enumerate().rev() {
                // Another file at the path, which is looked for too.
                let other = LedgerRow {
                    inode: Some(8),
                    ..row((fresh, 0, 20, true))
                };
                rows.keep("/a.log", "other", other);
                let id = if n == proves { "proves" } else { "other" };
                rows.keep("/a.log", id, row(*batch));
            }
            assert_eq!(archived(T, rows.of_content(&of, "proves")), want, "{case}");
        }
    }

    #[test]
    fn only_the_rows_of_the_files_asked_for_are_held() {
        let text = b"0123456789";
        let of = file(text);
        let mut rows = LedgerRows::default();
        assert_eq!(rows.paths(), Vec::<String>::new());
        rows.add_file(&of);
        assert_eq!(rows.paths(), ["/a.log"]);
        let one = |inode, committed| LedgerRow {
            inode,
            ..row((text, 0, 10, committed))
        };
        rows.keep("/b.log", "", one(Some(7), true));
        for row in [one(Some(8), true), one(Some(8), false), one(None, true)] {
            rows.keep("/a.log", "", row);
        }
        assert_eq!(rows.held, 0, "none of them can be of the file");
        rows.keep("/a.log", "", one(None, false));
        assert_eq!(rows.of(&of).len(), 1, "it can be of any");
        // A row that is not there proves nothing, nor one that was not held.
        rows.proving.insert("proves".into(), None);
        assert!(rows.of_content(&of, "proves").is_empty());
        for _ in 0..MAX_ROWS {
            rows.keep("/a.log", "", one(Some(7), true));
        }
        rows.keep("/a.log", "proves", one(Some(7), true));
        assert_eq!((rows.held, rows.of(&of).len()), (MAX_ROWS, MAX_ROWS));
        assert!(rows.of_content(&of, "proves").is_empty());
    }

    #[test]
    fn a_file_is_compared_with_the_rows_it_starts_like() {
        const T: &[u8] = b"0123456789abcdefghij";
        let mut no_page = file(T);
        no_page.archived.content = None;
        let rows = [&T[..5], b"01x", T, &T[..5]].map(file);
        let by_head = ByHead::of(rows.iter().chain([&no_page]));
        assert_eq!(by_head.starting(&T[..12]), [0, 3]);
        assert_eq!(by_head.starting(T), [0, 3, 2]);
        assert_eq!(by_head.starting(b"0"), Vec::<usize>::new());
    }
}
