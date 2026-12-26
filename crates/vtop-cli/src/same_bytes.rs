//! Whether two ledger rows are of the same bytes, as far as the rows can tell.
//!
//! A deleted file's inode number goes to the next file that is created, and
//! many files begin with the same bytes. So a path, an inode number and a first
//! page do not say that a committed row holds the range of a failed one. The
//! engine asks here before it closes a failed row as archived, and the coverage
//! audit before it counts the range as covered.

use vtop_core::checksum::PrefixChain;
use vtop_core::types::ProgressMarker;
use vtop_state::BatchRecord;

use crate::coverage::hash128;

/// Which bytes of a file a [`Mark`] was taken of.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) enum Of {
    /// The first `at` bytes, up to a page (#578).
    FirstPage,
    /// The whole 64 KiB blocks below the row's end, which are `at` bytes (#748).
    Blocks,
    /// All bytes below `at`, the row's end (#748).
    All,
    /// The page that ends at `at`, the row's end (#620).
    LastPage,
}

/// A hash a row records of some bytes of its file. Two rows that have the same
/// `of` and `at` were taken over the same stretch, and can be compared.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) struct Mark {
    pub(crate) at: u64,
    pub(crate) of: Of,
    pub(crate) hash: u128,
}

impl Mark {
    /// Whether two rows with this mark have the same bytes from byte 0 to `at`.
    pub(crate) fn is_from_the_start(&self) -> bool {
        self.of != Of::LastPage
    }
}

/// What a row records of the bytes it read. Two rows of one path and inode are
/// compared by it.
#[derive(Debug, Clone)]
pub(crate) struct Evidence {
    start: u64,
    end: u64,
    /// Where the page below the end begins.
    last_page: u64,
    marks: [Option<Mark>; 4],
    /// The [`hash128`] of the object's digest.
    object: Option<u128>,
}

impl Evidence {
    /// The evidence of `record`, which read `start..end` of the file its end
    /// marker names. `None` for Kafka.
    pub(crate) fn of(record: &BatchRecord, start: u64, end: u64) -> Option<Self> {
        let marker = &record.progress_end;
        if matches!(marker, ProgressMarker::Kafka { .. }) {
            return None;
        }
        let first = marker.content_fingerprint();
        let last = marker.tail_fingerprint();
        let below = marker.prefix_digest();
        let mark = |of, at, text: &str| Mark {
            at,
            of,
            hash: hash128(text),
        };
        let blocks = PrefixChain::block_start(end);
        Some(Self {
            start,
            end,
            last_page: last.map_or(end, |page| end.saturating_sub(page.len)),
            marks: [
                first.map(|page| mark(Of::FirstPage, page.len, &page.sha256)),
                below
                    .filter(|_| blocks > 0)
                    .map(|digest| mark(Of::Blocks, blocks, &digest.chain)),
                below.map(|digest| mark(Of::All, end, &digest.sha256)),
                last.map(|page| mark(Of::LastPage, end, &page.sha256)),
            ],
            object: crate::rebuild::recorded_digest(record.object_sha256.as_deref())
                .map(|digest| hash128(&digest)),
        })
    }

    pub(crate) fn marks(&self) -> impl Iterator<Item = &Mark> {
        self.marks.iter().flatten()
    }

    /// Whether the bytes `other` read are, where the two overlap, those this row
    /// read. `Some(false)`: the two are of different contents. `None`: the rows
    /// do not say.
    pub(crate) fn same_bytes(&self, other: &Self) -> Option<bool> {
        let mut same = (self.start, self.end) == (other.start, other.end)
            && self.object.is_some()
            && self.object == other.object;
        for mark in self.marks() {
            let theirs = other
                .marks()
                .find(|theirs| (theirs.of, theirs.at) == (mark.of, mark.at));
            match theirs {
                Some(theirs) if theirs.hash != mark.hash => return Some(false),
                Some(_) => {
                    same |= if mark.is_from_the_start() {
                        mark.at >= self.end
                    } else {
                        self.start >= self.last_page
                    }
                }
                None => {}
            }
        }
        same.then_some(true)
    }
}
