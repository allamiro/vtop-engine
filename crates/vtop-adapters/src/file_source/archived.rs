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
//! their own. A range without a digest does not count.
//!
//! The order of the rows is not asked: a range that was read again is
//! committed after ranges above it, and ranges of two contents of a file can
//! meet without a gap although neither content was archived whole.

use super::*;
use std::collections::BTreeSet;

/// How many ranges a start holds. The rest are passed over, and a copy is then
/// read again from the first range that is missing.
const MAX_RANGES: usize = 1 << 19;

/// A committed range of a file, and the digest of the bytes below its end.
#[derive(Debug, Clone, Copy)]
pub(super) struct Archived {
    start: u64,
    end: u64,
    digest: [u8; 32],
}

/// The committed ranges of the files that new files may be copies of
/// (`StateStore::for_each_committed_range`).
#[derive(Debug, Default)]
pub struct ArchivedRanges {
    /// By path and inode.
    of: HashMap<String, HashMap<u64, Vec<Archived>>>,
    held: usize,
}

impl ArchivedRanges {
    /// The paths of those files. Without one there is nothing to read.
    pub fn paths(&self) -> Vec<String> {
        self.of.keys().cloned().collect()
    }

    /// Take the range `start..end` of the file `inode` at `path`, if it is one
    /// of those.
    pub fn keep(&mut self, path: &str, inode: u64, (start, end): (u64, u64), of: &PrefixDigest) {
        if self.held >= MAX_RANGES {
            return;
        }
        let ranges = self.of.get_mut(path).and_then(|at| at.get_mut(&inode));
        if let (Some(ranges), Some(digest)) = (ranges, bytes_of(of)) {
            ranges.push(Archived { start, end, digest });
            self.held += 1;
        }
    }

    fn add_file(&mut self, row: &CommittedFile) {
        if let Some(inode) = row.archived.inode {
            let at = self.of.entry(row.path.clone()).or_default();
            at.entry(inode).or_default();
        }
    }

    /// The ranges of the file of `row` up to the row's end, by their ends.
    pub(super) fn below(&self, row: &CommittedFile) -> Vec<Archived> {
        let inode = row.archived.inode.unwrap_or_default();
        let ranges = self.of.get(&row.path).and_then(|at| at.get(&inode));
        let up_to = |range: &&Archived| range.end <= row.archived.end_byte;
        let mut ranges: Vec<Archived> = ranges
            .into_iter()
            .flatten()
            .filter(up_to)
            .copied()
            .collect();
        ranges.sort_unstable_by_key(|range| range.end);
        ranges
    }
}

fn bytes_of(digest: &PrefixDigest) -> Option<[u8; 32]> {
    let mut bytes = [0; 32];
    hex::decode_to_slice(&digest.sha256, &mut bytes).ok()?;
    Some(bytes)
}

/// How far the ranges reach from byte 0 without a gap, told while the copy is
/// hashed.
pub(super) struct Reach {
    /// By their ends.
    ranges: std::iter::Peekable<std::vec::IntoIter<Archived>>,
    /// The copy's chain where the proven ranges reach to.
    to: PrefixChain,
}

impl Reach {
    pub(super) fn of(ranges: Vec<Archived>) -> Self {
        Self {
            ranges: ranges.into_iter().peekable(),
            to: PrefixChain::new(),
        }
    }

    /// Where the next range ends: [`Self::at`] has to be told there.
    pub(super) fn next_end(&mut self) -> Option<u64> {
        self.ranges.peek().map(|range| range.end)
    }

    /// The copy is hashed up to the end of `chain`.
    pub(super) fn at(&mut self, chain: &PrefixChain) {
        while let Some(range) = self.ranges.next_if(|range| range.end <= chain.pos()) {
            let adds = range.start <= self.to.pos() && range.end > self.to.pos();
            if adds && bytes_of(&chain.digest()) == Some(range.digest) {
                self.to = chain.clone();
            }
        }
    }

    /// The chain at the end of what is archived; `None` if byte 0 is not.
    pub(super) fn end(self) -> Option<PrefixChain> {
        (self.to.pos() > 0).then_some(self.to)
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
    /// The files whose committed ranges [`FileSource::recognise`] needs.
    pub fn archived_ranges(&self, fs: &FileSource) -> ArchivedRanges {
        fs.ranges_of(&self.kept)
    }
}

impl WantedContents {
    /// The files whose committed ranges [`FileSource::recognise_replaced`] needs.
    pub fn archived_ranges(&self, fs: &FileSource) -> ArchivedRanges {
        fs.ranges_of(self.kept.iter().map(|content| &content.row))
    }
}

impl FileSource {
    /// The files, without their ranges, that a file no seed names can be a copy
    /// of by one of `rows`. A file that comes or changes later has none, and is
    /// read from its start.
    fn ranges_of<'r>(&self, rows: impl IntoIterator<Item = &'r CommittedFile>) -> ArchivedRanges {
        let rows: Vec<&CommittedFile> = rows.into_iter().collect();
        let by_head = ByHead::of(rows.iter().copied());
        let mut ranges = ArchivedRanges::default();
        for file in self.unnamed_files() {
            let Some((_, head)) = first_page(&file.path) else {
                continue;
            };
            let alike = by_head.starting(&head).into_iter().map(|n| rows[n]);
            for row in copied_rows(alike, &file.path, file.inode, file.len, &head) {
                ranges.add_file(row);
            }
        }
        ranges
    }
}

#[cfg(test)]
impl ArchivedRanges {
    /// Every byte below the end of each row archived.
    pub(super) fn whole<'r>(rows: impl IntoIterator<Item = &'r CommittedFile>) -> Self {
        let mut ranges = Self::default();
        for row in rows {
            ranges.add_file(row);
            if let (Some(inode), Some(digest)) = (row.archived.inode, &row.prefix) {
                ranges.keep(&row.path, inode, (0, row.archived.end_byte), digest);
            }
        }
        ranges
    }

    /// Drop the ranges, not the files.
    pub(super) fn forget(&mut self) {
        let files = self.of.values_mut().flat_map(HashMap::values_mut);
        files.for_each(Vec::clear);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const TEXT: &[u8] = b"0123456789abcdefghij";

    fn hashed(text: &[u8]) -> PrefixChain {
        let mut chain = PrefixChain::new();
        chain.update(text);
        chain
    }

    fn row(text: &[u8]) -> CommittedFile {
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
        }
    }

    /// The committed ranges of a case: what the file held, the start, the end.
    type Ranges<'a> = &'a [(&'a [u8], u64, u64)];

    /// How far `ranges`, read from `/a.log` while it held `text`, reach in a
    /// file that holds `copy`.
    fn reach(copy: &[u8], ranges: Ranges) -> Option<u64> {
        let of = row(copy);
        let mut archived = ArchivedRanges::default();
        archived.add_file(&of);
        for &(text, start, end) in ranges {
            let digest = hashed(&text[..end as usize]).digest();
            archived.keep("/a.log", 7, (start, end), &digest);
        }
        let mut reach = Reach::of(archived.below(&of));
        let mut chain = PrefixChain::new();
        while let Some(end) = reach.next_end() {
            chain.update(&copy[chain.pos() as usize..end as usize]);
            reach.at(&chain);
        }
        let end = reach.end()?;
        assert_eq!(end.digest(), hashed(&copy[..end.pos() as usize]).digest());
        Some(end.pos())
    }

    #[test]
    fn a_copy_is_archived_as_far_as_the_committed_ranges_reach_without_a_gap() {
        let t = TEXT;
        let other: &[u8] = b"0123456789ABCDEFGHIJ";
        let fresh: &[u8] = b"ABCDEFGHIJKL";
        let longer: &[u8] = b"0123456789abcdefghijk";
        let cases: [(&str, Ranges, Option<u64>); 12] = [
            ("nothing", &[], None),
            ("whole", &[(t, 0, 5), (t, 5, 12), (t, 12, 20)], Some(20)),
            ("a gap", &[(t, 0, 5), (t, 12, 20)], Some(5)),
            ("a gap at the start", &[(t, 5, 12), (t, 12, 20)], None),
            ("one byte is missing", &[(t, 0, 5), (t, 6, 20)], Some(5)),
            (
                "committed later",
                &[(t, 0, 5), (t, 12, 20), (t, 5, 12)],
                Some(20),
            ),
            (
                "archived twice",
                &[(t, 0, 5), (t, 0, 12), (t, 3, 20)],
                Some(20),
            ),
            (
                "within another",
                &[(t, 0, 12), (t, 5, 8), (t, 8, 20)],
                Some(20),
            ),
            // Of another content of the file, which fits into the gap.
            (
                "other bytes",
                &[(t, 0, 5), (other, 5, 12), (t, 12, 20)],
                Some(5),
            ),
            (
                "two contents that meet",
                &[(fresh, 0, 5), (fresh, 5, 12), (t, 12, 20)],
                None,
            ),
            ("the same bytes", &[(other, 0, 10), (t, 10, 20)], Some(20)),
            ("above the row", &[(t, 0, 5), (longer, 5, 21)], Some(5)),
        ];
        for (case, ranges, want) in cases {
            assert_eq!(reach(t, ranges), want, "{case}");
        }
    }

    #[test]
    fn only_the_ranges_of_the_files_asked_for_are_held() {
        let of = row(TEXT);
        let digest = of.prefix.clone().unwrap();
        let mut ranges = ArchivedRanges::default();
        assert_eq!(ranges.paths(), Vec::<String>::new());
        ranges.add_file(&of);
        assert_eq!(ranges.paths(), ["/a.log"]);
        ranges.keep("/a.log", 8, (0, 20), &digest);
        ranges.keep("/b.log", 7, (0, 20), &digest);
        assert_eq!((ranges.held, ranges.below(&of).len()), (0, 0));
        for _ in 0..MAX_RANGES + 1 {
            ranges.keep("/a.log", 7, (0, 20), &digest);
        }
        assert_eq!(ranges.below(&of).len(), MAX_RANGES);
    }

    #[test]
    fn a_file_is_compared_with_the_rows_it_starts_like() {
        let mut no_page = row(TEXT);
        no_page.archived.content = None;
        let rows = [&TEXT[..5], b"01x", TEXT, &TEXT[..5]].map(row);
        let by_head = ByHead::of(rows.iter().chain([&no_page]));
        assert_eq!(by_head.starting(&TEXT[..12]), [0, 3]);
        assert_eq!(by_head.starting(TEXT), [0, 3, 2]);
        assert_eq!(by_head.starting(b"0"), Vec::<usize>::new());
    }
}
