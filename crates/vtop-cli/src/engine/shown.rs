//! What the rows of the ledger show of the bytes of a range, when the file it
//! was read from may be gone: whether other batches hold the range of one.
//!
//! WHICH ROW COUNTS. One that was created after the row in question read the
//! source after it, so the pages of both are compared. One that is older counts
//! only while it is VERIFIED: a batch that waits for the object store, while
//! later tries at its range fail ([`super::late`]). It can be of what the file
//! held before it was written again, and the later try of the new bytes. So it
//! needs a proof that both had the same bytes ([`Shown::is_proven_by`]). Without
//! one the range stays open and is named, though the archive may have it: a
//! report too many, rather than a loss that nobody hears of.
//!
//! An older row that is committed shows nothing, even with a proof: a file can be
//! written anew with the lines it had, and then they are to be archived again.
//! When it was committed does not help. That is the time of the clock, and the
//! rows are in the order of [`crate::row_stamps`], which a clock that was set
//! back does not change. So the later tries that a waiting batch holds are closed
//! before it is committed ([`Engine::close_tries_held_by`]).

use super::owed::Proof;
use super::*;
use crate::failed_ranges::without;
use crate::same_bytes::Evidence;

/// Newer than any row.
const NEWEST: (&str, &str) = ("~", "~");

/// A range and what was recorded of its bytes, by a row or by a read.
#[derive(Debug, Clone, Copy)]
pub(super) struct Shown<'a> {
    pub(super) start: &'a ProgressMarker,
    pub(super) end: &'a ProgressMarker,
    /// The digest of its object, uploaded or not.
    pub(super) digest: Option<&'a str>,
    /// When its row was created, and under which id.
    pub(super) at: (&'a str, &'a str),
    /// It was read again below what is committed. The digest of all bytes below
    /// its end goes on from the rows that the first read of it went on from. They
    /// can have failed, and others can be archived in their place.
    pub(super) is_apart: bool,
}

impl<'a> Shown<'a> {
    pub(super) fn of(row: &'a BatchRecord) -> Self {
        Self {
            start: &row.progress_start,
            end: &row.progress_end,
            digest: row.object_sha256.as_deref(),
            at: (&row.created_at, &row.batch_id),
            is_apart: row.resume.is_some(),
        }
    }

    /// A range that this process has just read. Every row of an earlier one is
    /// older.
    pub(super) fn read_now(start: &'a ProgressMarker, end: &'a ProgressMarker) -> Self {
        Self {
            start,
            end,
            digest: None,
            at: NEWEST,
            is_apart: false,
        }
    }

    /// What it records of the bytes it read. `None` for Kafka.
    fn evidence(&self) -> Option<Evidence> {
        let (from, to) = self.span();
        let unsigned = |at: i128| u64::try_from(at).unwrap_or_default();
        Evidence::of_read(self.end, self.digest, unsigned(from), unsigned(to))
    }

    fn span(&self) -> (i128, i128) {
        (start_position(self.start), end_position(self.end))
    }

    fn ends_with(&self, other: &Self) -> bool {
        end_position(self.end) == end_position(other.end)
    }

    /// Whether both were read from one content: the same topic id, or the same
    /// first page. `None` when that is not known: a file was shorter than a page.
    pub(super) fn same_start(&self, other: &Self) -> Option<bool> {
        match (self.start, other.start) {
            (
                ProgressMarker::Kafka { topic_id: a, .. },
                ProgressMarker::Kafka { topic_id: b, .. },
            ) => a.as_ref().zip(b.as_ref()).map(|(a, b)| a == b),
            _ => {
                let pages = self.end.content_fingerprint();
                let pages = pages.zip(other.end.content_fingerprint());
                pages.and_then(|(a, b)| a.same_content(b))
            }
        }
    }

    /// Both objects have the same bytes, of the same range.
    pub(super) fn is_same_object(&self, other: &Self) -> bool {
        self.span() == other.span()
            && self.digest.is_some_and(|digest| !digest.is_empty())
            && self.digest == other.digest
            && self.same_start(other) != Some(false)
    }

    /// Both have the digest of every byte below their end, which is one byte of
    /// the file, and it is the same.
    fn is_same_prefix(&self, other: &Self) -> bool {
        let digests = self.end.prefix_digest().zip(other.end.prefix_digest());
        self.ends_with(other) && digests.is_some_and(|(a, b)| a == b)
    }

    /// Whether what `by` holds is proven to be what the source of `self` had at
    /// that place, whichever of the two was read first. By one of these:
    /// - Kafka: the topic id. An offset of a topic never holds another record.
    /// - The digests of both objects, for the same range.
    /// - The digests of every byte below the end of both.
    /// - The first pages, if `by` ends within the page: they are all it has.
    fn is_proven_by(&self, by: &Self) -> bool {
        if self.is_same_object(by) || self.is_same_prefix(by) {
            return true;
        }
        if self.same_start(by) != Some(true) {
            return false;
        }
        let page = by.end.content_fingerprint().map(|page| page.len);
        matches!(by.start, ProgressMarker::Kafka { .. })
            || page.is_some_and(|len| end_position(by.end) <= i128::from(len))
    }

    /// Whether `row` can be what archived this range: it was created after it,
    /// or it is VERIFIED and proven to have the same bytes.
    pub(super) fn is_followed_by(&self, row: &BatchRecord) -> bool {
        let by = Shown::of(row);
        by.at > self.at || (row.state == BatchState::Verified && self.is_proven_by(&by))
    }
}

/// Whether the ranges `by`, all of one source, hold all of the range `of`, and how
/// that is known. Those that are newer show it when
/// - one has the same range, and the same page below its end or the same
///   object, and not another first page, or
/// - together they hold all of the range, each with the same first page, and one
///   with the same page below the same end. A spool's rows do not record that
///   page.
///
/// The pages are enough where the files of both were made at the same time. Where
/// a row does not say when, only the pages tell ([`Proof::Pages`]), and the two of
/// files that were made at different times say nothing.
///
/// Those that are older count with a proof only ([`Shown::is_proven_by`]). None
/// but the same object counts where another hash of the same bytes differs
/// ([`Evidence::same_bytes`]): a new file with the inode of a deleted one can have
/// its two pages, and other bytes in between. The ctime does not help there: it
/// is as much later in a file that was only appended to. Once a later read, of a
/// batch that was archived or failed, had another digest (`is_rewritten`), the
/// pages are not enough for any row: each needs the proof.
pub(super) fn is_held_by(of: Shown<'_>, by: &[Shown<'_>], is_rewritten: bool) -> Option<Proof> {
    if by.iter().any(|by| of.is_same_object(by)) {
        return Some(Proof::Shown);
    }
    let range = of.span();
    let tail = of.end.tail_fingerprint();
    let bytes = of.evidence();
    // Each with whether its file was made when that of `of` was. Not those that
    // are of other bytes.
    let counted = by.iter().filter_map(|by| {
        let theirs = by.evidence();
        let both = bytes.as_ref().zip(theirs.as_ref());
        let is_other = both.and_then(|(of, by)| of.same_bytes(by)) == Some(false);
        (!is_other).then(|| (by, both.and_then(|(of, by)| of.same_birth(by))))
    });
    let by: Vec<(&Shown<'_>, Option<bool>)> = counted.collect();
    // First without the rows that do not say when their file was made.
    for is_known in [true, false] {
        let mut missing = vec![range];
        let mut is_same_end = tail.is_none();
        let mut by_pages = None;
        for (by, same_birth) in &by {
            let is_of_one_file = match same_birth {
                Some(is_same) => *is_same,
                None => !is_known,
            };
            let is_later = by.at > of.at && !is_rewritten && is_of_one_file;
            let is_proven = of.is_proven_by(by);
            // Two versions of a file can end in the same page and not be the same:
            // padding, or a footer. Not known when one was shorter than a page.
            let same_start = of.same_start(by);
            let same_end =
                of.ends_with(by) && tail.is_some() && by.end.tail_fingerprint() == tail && is_later;
            let is_whole = by.span() == range && same_end && same_start != Some(false);
            if is_proven || is_whole || (is_later && same_start == Some(true)) {
                missing = without(&missing, by.span());
                is_same_end |= same_end || (is_proven && of.ends_with(by));
                if !is_proven && same_birth.is_none() {
                    by_pages = Some(by.at.1);
                }
            }
        }
        // A read in the order of the file has a digest of every byte only if it goes
        // on from the rows below it. So the row that has the one of `of` proves the
        // older rows that lead up to it, too: a whole file is read again in one
        // piece. Not so one that was read `is_apart`, and not a row of a file that
        // was made at another time. A renamed file that is read again through its
        // descriptor goes on from the first read too, and no row says so. Then the
        // row of that first read is open, with another digest than what is archived
        // in its place, and names the range.
        let of_the_end = by.iter().map(|(by, _)| *by);
        let of_the_end = of_the_end.filter(|by| of.is_same_prefix(by) && !by.is_apart);
        let mut above = of_the_end
            .min_by_key(|by| by.span().0)
            .filter(|_| !is_rewritten);
        while let Some(upper) = above {
            let lower = by.iter().find(|(by, same_birth)| {
                let (from, to) = by.span();
                let leads_up = from < to && to == upper.span().0 && by.at < upper.at;
                let is_of_one_file = *same_birth != Some(false);
                leads_up && !by.is_apart && is_of_one_file && of.same_start(by) == Some(true)
            });
            above = lower.map(|(by, _)| *by);
            if let Some(lower) = above {
                missing = without(&missing, lower.span());
            }
        }
        if missing.is_empty() && is_same_end {
            let by_pages = by_pages.map(|id| Proof::Pages(id.to_owned()));
            return Some(by_pages.unwrap_or(Proof::Shown));
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use vtop_core::types::PrefixDigest;

    const EARLY: (&str, &str) = ("2026-01-01T00:00:00Z", "a");
    const LATER: (&str, &str) = ("2026-01-02T00:00:00Z", "b");
    const LATEST: (&str, &str) = ("2026-01-03T00:00:00Z", "c");

    /// A range as its row shows it.
    #[derive(Clone)]
    struct Range {
        marker: ProgressMarker,
        digest: Option<&'static str>,
        at: (&'static str, &'static str),
        is_apart: bool,
    }

    impl Range {
        fn at(mut self, at: (&'static str, &'static str)) -> Self {
            self.at = at;
            self
        }

        fn object(mut self, digest: &'static str) -> Self {
            self.digest = Some(digest);
            self
        }

        fn below(mut self, sha: &str) -> Self {
            if let ProgressMarker::File { prefix_digest, .. } = &mut self.marker {
                *prefix_digest = Some(PrefixDigest {
                    block: 1,
                    chain: String::new(),
                    sha256: sha.to_owned(),
                });
            }
            self
        }

        /// With `chain` over the whole blocks below its end.
        fn blocks(self, chain: &str) -> Self {
            let mut row = self.below(chain);
            if let ProgressMarker::File {
                prefix_digest: Some(digest),
                ..
            } = &mut row.marker
            {
                digest.chain = chain.to_owned();
            }
            row
        }

        fn born(mut self, at: &str) -> Self {
            if let ProgressMarker::File { born, .. } = &mut self.marker {
                *born = Some(at.to_owned());
            }
            self
        }

        fn shown(&self) -> Shown<'_> {
            Shown {
                start: &self.marker,
                end: &self.marker,
                digest: self.digest,
                at: self.at,
                is_apart: self.is_apart,
            }
        }
    }

    fn page(sha: &str, len: u64) -> ContentFingerprint {
        ContentFingerprint {
            len,
            sha256: sha.to_owned(),
        }
    }

    /// The bytes `from`..`to` of a file of which `len` bytes are the first page.
    fn file_of(from: u64, to: u64, first: (&str, u64), tail: Option<&str>) -> Range {
        let marker = ProgressMarker::File {
            path: "/a".into(),
            inode: Some(7),
            start_byte: from,
            end_byte: to,
            file_size: to,
            mtime: String::new(),
            content_fingerprint: Some(page(first.0, first.1)),
            tail_fingerprint: tail.map(|sha| page(sha, 4_096)),
            ctime: None,
            prefix_digest: None,
            born: None,
        };
        Range {
            marker,
            digest: None,
            at: LATER,
            is_apart: false,
        }
    }

    fn file(from: u64, to: u64, first: &str, tail: Option<&str>) -> Range {
        file_of(from, to, (first, 4_096), tail)
    }

    fn held(of: &Range, by: &[Range]) -> bool {
        let by: Vec<Shown<'_>> = by.iter().map(Range::shown).collect();
        is_held_by(of.shown(), &by, false).is_some()
    }

    /// The pages, for rows that were created after the one in question.
    #[test]
    fn a_range_is_held_only_by_rows_of_the_same_bytes() {
        let file = |from, to, first, tail| file(from, to, first, tail).at(LATEST);
        let of = file(10_010, 10_030, "a", Some("t30")).at(LATER);
        let whole = file(10_010, 10_030, "a", Some("t30"));
        let low = file(0, 10_020, "a", Some("t20"));
        let high = file(10_020, 10_030, "a", Some("t30"));
        assert!(held(&of, std::slice::from_ref(&whole)));
        assert!(held(&of, &[low.clone(), high.clone()]));
        assert!(!held(&of, &[]));
        assert!(!held(&of, std::slice::from_ref(&low)));
        assert!(!held(&of, std::slice::from_ref(&high)));
        // The file was written again and kept its first page.
        assert!(!held(&of, &[file(10_010, 10_030, "a", Some("other"))]));
        assert!(!held(&of, &[low, file(10_020, 10_030, "a", Some("other"))]));
        // Another file.
        assert!(!held(&of, &[file(10_010, 10_030, "b", Some("t30"))]));
        // A spool records no page below its end.
        let of = file(10_010, 10_030, "a", None).at(LATER);
        assert!(held(&of, &[file(10_010, 10_040, "a", None)]));
        assert!(!held(&of, &[file(10_010, 10_040, "b", None)]));
    }

    /// The pages of a new file with the inode of a deleted one can be the same. Its
    /// birth time is another, and where a row has none, that is said.
    #[test]
    fn the_pages_count_for_files_that_were_made_at_the_same_time() {
        let how = |of: &Range, by: &[Range]| {
            let by: Vec<Shown<'_>> = by.iter().map(Range::shown).collect();
            is_held_by(of.shown(), &by, false)
        };
        let by_pages = Some(Proof::Pages(LATEST.1.to_owned()));
        for tail in [Some("t30"), None] {
            let of = file(10_010, 10_030, "a", tail).born("one");
            let whole = file(10_010, 10_030, "a", tail).at(LATEST);
            let low = file(0, 10_020, "a", Some("t20")).at(LATEST);
            let high = file(10_020, 10_030, "a", tail).at(LATEST);
            let (one, two) = (whole.clone().born("one"), whole.clone().born("two"));
            assert_eq!(how(&of, std::slice::from_ref(&one)), Some(Proof::Shown));
            assert_eq!(how(&of, std::slice::from_ref(&two)), None);
            assert_eq!(how(&of, std::slice::from_ref(&whole)), by_pages);
            assert_eq!(how(&of, &[whole.clone(), one]), Some(Proof::Shown));
            assert_eq!(how(&of, &[two.clone(), whole.clone()]), by_pages);
            // One part of the range that is not known is enough.
            let parts = [low.clone().born("one"), high.clone()];
            assert_eq!(how(&of, &parts), by_pages);
            let parts = [low.clone().born("one"), high.clone().born("one")];
            assert_eq!(how(&of, &parts), Some(Proof::Shown));
            assert_eq!(how(&of, &[low.born("two"), high]), None);
            // The bytes tell whatever the birth time says.
            let of = of.object("object");
            assert_eq!(how(&of, &[two.object("object")]), Some(Proof::Shown));
            let of = file(10_010, 10_030, "a", tail).born("one").below("all");
            let same = whole.born("two").below("all");
            assert_eq!(how(&of, &[same]), Some(Proof::Shown));
        }
        // A row of the deleted file does not lead up to one of the new file.
        let of = file(0, 10_030, "a", Some("t30")).below("all").born("two");
        let high = file(10_010, 10_030, "a", Some("t30")).below("all");
        let high = high.born("two");
        let low = file(0, 10_010, "a", Some("t10")).at(EARLY);
        let of = of.at(LATEST);
        let known = [low.clone().born("two"), high.clone()];
        assert_eq!(how(&of, &known), Some(Proof::Shown));
        assert_eq!(how(&of, &[low.born("one"), high]), None);
    }

    /// Two ends in one block: the digest of the blocks below it tells them apart.
    #[test]
    fn a_range_is_not_held_by_a_row_over_other_blocks() {
        let of = file(70_010, 70_030, "a", None).born("one").blocks("x");
        let longer = file(70_010, 70_040, "a", None).born("one").at(LATEST);
        assert!(held(&of, &[longer.clone().blocks("x")]));
        assert!(!held(&of, &[longer.blocks("y")]));
    }

    /// Both pages of a file can survive its being written again: a header and
    /// a footer. The digest of all its bytes does not.
    #[test]
    fn a_range_is_not_held_by_other_bytes_between_the_same_pages() {
        let range = |from| file(from, 10_030, "a", Some("t30"));
        for at in [EARLY, LATEST] {
            let of = range(10_010).below("one");
            assert!(held(&of, &[range(10_010).below("one").at(at)]));
            assert!(held(&of, &[range(0).below("one").at(at)]));
            assert!(!held(&of, &[range(10_010).below("two").at(at)]));
            assert!(!held(&of, &[range(0).below("two").at(at)]));
            // Not known: only a later row counts by its pages.
            let unknown = held(&of, &[range(10_010).at(at)]);
            assert_eq!(unknown, at == LATEST);
        }
    }

    /// A later read found other bytes: the pages show nothing any more, of rows
    /// that are newer either. A proof still does.
    #[test]
    fn a_file_that_was_written_again_is_not_told_by_its_pages() {
        let held = |of: &Range, by: &[Range]| {
            let by: Vec<Shown<'_>> = by.iter().map(Range::shown).collect();
            is_held_by(of.shown(), &by, true).is_some()
        };
        let of = file(10_010, 10_030, "a", Some("t30")).below("one");
        let whole = file(10_010, 10_030, "a", Some("t30")).at(LATEST);
        assert!(!held(&of, std::slice::from_ref(&whole)));
        assert!(held(&of, &[whole.below("one")]));
        let low = file(0, 10_020, "a", Some("t20")).at(LATEST);
        let high = file(10_020, 10_030, "a", Some("t30")).at(LATEST);
        assert!(!held(&of, &[low, high.below("one")]));
        let of = file(10_010, 10_030, "a", Some("t30")).object("one");
        let same = file(10_010, 10_030, "a", Some("t30")).object("one");
        assert!(held(&of, &[same.at(EARLY)]));
    }

    /// An older row can be of what the file held before.
    #[test]
    fn an_older_row_holds_a_range_only_with_a_proof() {
        for tail in [Some("t30"), None] {
            let of = file(10_010, 10_030, "a", tail);
            let older = file(10_010, 10_030, "a", tail).at(EARLY);
            assert!(!held(&of, std::slice::from_ref(&older)), "the pages");
            assert!(!held(&of, &[file(0, 10_030, "a", tail).at(EARLY)]));
            let of = of.object("one");
            assert!(held(&of, &[older.clone().object("one")]), "the object");
            assert!(!held(&of, &[older.clone().object("two")]));
            assert!(!held(&of, &[older.clone().object("")]));
            assert!(!held(&of, &[older]));
            // Of another range, or of another file.
            let other = file(10_000, 10_030, "a", tail).object("one").at(EARLY);
            assert!(!held(&of, &[other]));
            let other = file(10_010, 10_030, "b", tail).object("one").at(EARLY);
            assert!(!held(&of, &[other]));
        }
        let none = file(10_010, 10_030, "a", None).object("");
        assert!(!held(&none, &[none.clone().at(EARLY)]), "no digest is none");
    }

    /// A page that has all of the range proves it. One that was taken when the
    /// file was shorter cannot be compared.
    #[test]
    fn a_range_within_the_first_page_is_proven_by_it() {
        for tail in [Some("t"), None] {
            let of = file_of(40, 80, ("a", 80), tail);
            let older = |first, len| file_of(40, 80, (first, len), tail).at(EARLY);
            assert!(held(&of, &[older("a", 80)]));
            assert!(!held(&of, &[older("b", 80)]));
            assert!(!held(&of, &[older("a", 40)]));
            let beyond = file_of(4_090, 4_100, ("a", 4_096), tail);
            assert!(!held(&beyond, &[beyond.clone().at(EARLY)]));
            let within = file_of(4_090, 4_096, ("a", 4_096), tail);
            assert!(held(&within, &[within.clone().at(EARLY)]));
        }
    }

    /// The digest of the upper row goes on from the lower one.
    #[test]
    fn a_whole_file_is_held_by_the_rows_its_digest_goes_on_from() {
        let of = file(0, 10_030, "a", Some("t30")).below("all").at(LATEST);
        let low = file(0, 10_010, "a", Some("t10")).below("low").at(EARLY);
        let high = file(10_010, 10_030, "a", Some("t30"))
            .below("all")
            .at(LATER);
        assert!(held(&of, &[low.clone(), high.clone()]));
        assert!(held(&of, &[high.clone(), low.clone()]));
        assert!(!held(&of, std::slice::from_ref(&high)));
        assert!(!held(&of, std::slice::from_ref(&low)));
        let other = high.clone().below("other");
        assert!(!held(&of, &[low.clone(), other]));
        // Read after the upper one, of another file, or with a gap.
        assert!(!held(
            &of,
            &[low.clone().at(("2026-01-02T01:00:00Z", "b")), high.clone()]
        ));
        let other = file(0, 10_010, "b", Some("t10")).at(EARLY);
        assert!(!held(&of, &[other, high.clone()]));
        let gap = file(0, 10_000, "a", Some("t10")).at(EARLY);
        assert!(!held(&of, &[gap, high.clone()]));
        // Read again below the position: its digest can go on from a row that
        // failed, and the lower one here is of other bytes. It proves its own.
        let mut again = high;
        again.is_apart = true;
        assert!(!held(&of, &[low.clone(), again.clone()]));
        let mut below = low;
        below.is_apart = true;
        let read_on = file(10_010, 10_030, "a", Some("t30")).below("all");
        assert!(!held(&of, &[below, read_on]));
        assert!(held(&again.clone().at(LATEST), &[again]));
    }

    #[test]
    fn a_kafka_range_is_held_only_by_rows_of_the_same_topic() {
        let kafka = |from, to, id: Option<&str>| Range {
            marker: ProgressMarker::Kafka {
                topic: "t".into(),
                partition: 0,
                start_offset: from,
                end_offset: to,
                consumer_group: "g".into(),
                topic_id: id.map(str::to_owned),
            },
            digest: None,
            at: EARLY,
            is_apart: false,
        };
        let of = kafka(5, 9, Some("one")).at(LATER);
        assert!(held(&of, &[kafka(5, 9, Some("one"))]));
        assert!(held(
            &of,
            &[kafka(0, 6, Some("one")), kafka(7, 9, Some("one"))]
        ));
        assert!(!held(&of, &[kafka(5, 8, Some("one"))]));
        assert!(!held(&of, &[kafka(5, 9, Some("two"))]));
        assert!(!held(&of, &[kafka(5, 9, None)]));
    }

    /// A committed row that is older can be of a file that was written with the
    /// same lines before, whatever the time of its commit says.
    #[test]
    fn an_older_row_counts_only_while_it_is_verified() {
        let mut row = vtop_state::test_battery::sample_record("a");
        let marker = file_of(0, 40, ("a", 40), None).marker;
        (row.progress_start, row.progress_end) = (marker.clone(), marker);
        row.created_at = EARLY.0.to_owned();
        let of = file_of(0, 40, ("a", 40), None).at(LATER);
        for (state, committed_at, counts) in [
            (BatchState::Verified, EARLY.0, true),
            (BatchState::SourceCommitted, LATEST.0, false),
            (BatchState::SourceCommitted, LATER.0, false),
            (BatchState::SourceCommitted, EARLY.0, false),
            (BatchState::Failed, LATEST.0, false),
        ] {
            (row.state, row.updated_at) = (state, committed_at.to_owned());
            let is = of.shown().is_followed_by(&row);
            assert_eq!(is, counts, "{state}, {committed_at}");
        }
    }
}
