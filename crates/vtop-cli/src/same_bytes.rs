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

/// In the ledger, behind the error of a failed row: the engine closed the row
/// although nothing proves that its range is archived. The audit reads it there
/// and lists the range as undecided, so this text is a format: a release that
/// words it otherwise no longer finds what an earlier one wrote.
const NOT_PROVEN: &str = "; closed without proof that its range is archived: batch ";

/// The error of a failed row that is closed for later committed batches, `by`
/// among them: what it was, and the reason behind it.
pub(crate) fn closed_without_proof(error: &str, by: &str) -> String {
    format!(
        "{error}{NOT_PROVEN}{by} has the range, alone or with others, and what the rows record of the \
         first bytes of the file and of those before the end of the range does not differ"
    )
}

/// Whether [`closed_without_proof`] wrote the error of `record`.
pub(crate) fn is_closed_without_proof(record: &BatchRecord) -> bool {
    let error = record.error_message.as_deref();
    error.is_some_and(|error| error.contains(NOT_PROVEN))
}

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
    /// The [`hash128`] of when the file was made.
    born: Option<u128>,
}

impl Evidence {
    /// The evidence of `record`, which read `start..end` of the file its end
    /// marker names. `None` for Kafka.
    pub(crate) fn of(record: &BatchRecord, start: u64, end: u64) -> Option<Self> {
        let object = record.object_sha256.as_deref();
        Self::of_read(&record.progress_end, object, start, end)
    }

    /// The same of a read of `start..end` that `marker` is the end of, and of its
    /// object with the digest `object`.
    pub(crate) fn of_read(
        marker: &ProgressMarker,
        object: Option<&str>,
        start: u64,
        end: u64,
    ) -> Option<Self> {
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
            object: crate::rebuild::recorded_digest(object).map(|digest| hash128(&digest)),
            born: marker.born().map(hash128),
        })
    }

    pub(crate) fn born(&self) -> Option<u128> {
        self.born
    }

    /// Whether the two rows are of files that were made at the same time, so of
    /// one file: they have the same inode number. Its bytes can have been
    /// written over in between. `Some(false)` is no proof of two files
    /// ([`ProgressMarker::File`]'s `born`), and `None` when a row does not say.
    pub(crate) fn same_birth(&self, other: &Self) -> Option<bool> {
        self.born.zip(other.born).map(|(one, other)| one == other)
    }

    pub(crate) fn marks(&self) -> impl Iterator<Item = &Mark> {
        self.marks.iter().flatten()
    }

    /// Whether the two rows are of one range, in objects with the same digest. The
    /// bytes of the range are the same then, whatever the files held below it. Not
    /// said of two files that begin with different pages.
    pub(crate) fn same_object(&self, other: &Self) -> bool {
        let first_page = |row: &Self| row.marks[0];
        let other_start = first_page(self)
            .zip(first_page(other))
            .is_some_and(|(one, other)| one.at == other.at && one.hash != other.hash);
        (self.start, self.end) == (other.start, other.end)
            && self.object.is_some()
            && self.object == other.object
            && !other_start
    }

    /// Whether the bytes `other` read are, where the two overlap, those this row
    /// read. `Some(false)`: the two are of different contents. `None`: the rows
    /// do not say.
    pub(crate) fn same_bytes(&self, other: &Self) -> Option<bool> {
        if self.same_object(other) {
            return Some(true);
        }
        let mut same = false;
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

#[cfg(test)]
mod tests {
    use super::*;

    /// The text is in ledgers and prune digests, so it stays as it is.
    #[test]
    fn the_reason_of_a_row_closed_without_proof_stands_behind_its_first_error() {
        let error = closed_without_proof("upload failed: 503", "b-7");
        assert_eq!(
            error,
            "upload failed: 503; closed without proof that its range is archived: batch b-7 has \
             the range, alone or with others, and what the rows record of the first bytes of the \
             file and of those before the end of the range does not differ"
        );
    }

    /// Two objects of one range with one digest hold the same bytes. It is not said
    /// of files that begin with different pages.
    #[test]
    fn an_object_with_the_same_digest_is_not_of_a_file_that_begins_with_another_page() {
        let row = |len: u64, page: char| {
            let mut row = vtop_state::test_battery::sample_record("b-1");
            row.object_sha256 = Some("d".repeat(64));
            row.progress_end = ProgressMarker::SyslogSpool {
                spool_id: "s".into(),
                path: "/s".into(),
                inode: Some(1),
                start_byte: 100,
                end_byte: 200,
                received_time_start: None,
                received_time_end: None,
                file_size: Some(200),
                content_fingerprint: Some(vtop_core::types::ContentFingerprint {
                    len,
                    sha256: page.to_string().repeat(64),
                }),
                born: None,
            };
            Evidence::of(&row, 100, 200).unwrap()
        };
        let one = row(150, 'a');
        for (other, same) in [
            (row(150, 'a'), true),
            (row(150, 'b'), false),
            // Pages of two lengths are not compared.
            (row(200, 'b'), true),
        ] {
            assert_eq!(one.same_object(&other), same, "{other:?}");
        }
    }
}
