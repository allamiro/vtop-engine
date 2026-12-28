//! Where a start goes on in a syslog spool.
//!
//! A spool that was written over in place can have the first page and the length
//! that it had before. No marker of a spool tells the two contents apart then, so
//! what the engine wrote to its ledger has to. A start goes on where the newest
//! committed batch of the spool ends, and from there where a `VERIFIED` batch ends
//! that was made after it and begins right there. In every other case it reads
//! again: a line can be archived twice by that, and none is skipped.
//!
//! - A batch that is older than the newest committed one can be of the content
//!   before. It never moves the position.
//! - A batch that is newer and begins below that position says that the spool was
//!   begun again: nothing is handed back below what is committed of the same
//!   content. It is read from byte 0.
//! - A `VERIFIED` batch that begins above the position is not committed yet. It
//!   would be the newest committed one at the next start, which would skip what is
//!   below it.
//! - A batch that is newer by its time or by the order of the rows, and not by both,
//!   can be of either content. If it begins below that position, the spool is read
//!   from byte 0, and every `VERIFIED` batch since the last commit waits. It never
//!   moves the position itself.
//! - What is at the path counts too. If the spool does not hold a batch any more, the
//!   ones before it are not of what is there now either, nor is the position, and
//!   unless that batch is older than the last commit the spool is read from byte 0. It
//!   can have failed or be closed. If it is `VERIFIED` it is committed. If the spool
//!   cannot be opened, the batch waits. If there is none, only a batch that begins
//!   right at the position is committed: the spool can be back at the next start, for
//!   example with its disk, and what is below a batch above that is not archived.

use crate::engine::{end_position, start_position};
use std::collections::{HashMap, HashSet};
use vtop_adapters::SpoolNow;
use vtop_core::types::ProgressMarker;
use vtop_state::{BatchRecord, RowsSinceCommit};

/// What a start does with a `VERIFIED` batch of a spool.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Place {
    /// It is committed, and the spool is read on from its end.
    GoesOn,
    /// It is committed and moves nothing: it can be of the content before.
    Apart,
    /// It is committed, and the spool holds something else by now. That is read
    /// from byte 0.
    IsOver,
    /// It waits until the spool is committed through its end.
    Waits,
}

/// One spool, as the ledger shows it at a start.
#[derive(Debug, Default)]
pub(crate) struct SpoolStart {
    /// What is archived of the content now in the spool ends here.
    at: i128,
    /// The batches that were made after the newest committed one, by their id, in
    /// the order they were made.
    since: HashMap<String, usize>,
    /// The last of them that begins at byte 0.
    first: Option<usize>,
    /// The batches that are newer than the newest committed one in one order only.
    unclear: HashSet<String>,
    /// One of those begins below the committed end. It can have been made after any
    /// of the others, so none of them moves the position.
    is_unclear: bool,
    /// The last of the newer batches that the spool does not hold any more.
    over: Option<usize>,
    /// It does not hold one of the unclear ones any more.
    is_over: bool,
}

/// How long the spool with this `inode` number was after its last commit, at least, by the
/// rows made since. A spool only grows: one that is shorter when the engine reads it was
/// written over since that commit. A start that cannot open the spool sees it only so.
pub(crate) fn longest(rows: &RowsSinceCommit, inode: Option<u64>) -> u64 {
    let since = rows.newer.iter().chain(&rows.unclear);
    let lengths = since.filter_map(|row| match &row.progress_end {
        ProgressMarker::SyslogSpool {
            inode: of,
            end_byte,
            file_size,
            ..
        } if of.is_some() && *of == inode => Some(file_size.unwrap_or(0).max(*end_byte)),
        _ => None,
    });
    lengths.max().unwrap_or(0)
}

impl SpoolStart {
    /// Of the end of the newest committed batch, if there is one, and of the ones
    /// made after it that are not committed. `is_over` tells whether the spool does not
    /// hold a batch any more. Beside it the batch that shows that the spool was begun
    /// again since.
    pub(crate) fn of(
        committed: Option<i128>,
        since: &RowsSinceCommit,
        mut is_over: impl FnMut(&BatchRecord) -> bool,
    ) -> (Self, Option<&BatchRecord>) {
        let rows = &since.newer;
        let starts = |row: &BatchRecord| start_position(&row.progress_start);
        let first = rows.iter().rposition(|row| starts(row) == 0);
        let end = committed.unwrap_or_default();
        // Its first batch can be gone from the ledger, if an earlier release
        // closed it.
        let again = first.or_else(|| rows.iter().rposition(|row| starts(row) < end));
        let over = rows.iter().rposition(&mut is_over);
        let again = again.or(over).map(|again| &rows[again]);
        let again = again.or_else(|| since.unclear.iter().rfind(|row| starts(row) < end));
        let unclear_over = since.unclear.iter().find(|row| is_over(row));
        let again = again.or(unclear_over).filter(|_| end > 0);
        let is_unclear = since.unclear.iter().any(|row| starts(row) < end);
        let ids = rows.iter().map(|row| row.batch_id.clone());
        let start = Self {
            at: if again.is_some() { 0 } else { end },
            since: ids.zip(0..).collect(),
            first,
            unclear: since.unclear.iter().map(|r| r.batch_id.clone()).collect(),
            is_unclear,
            over,
            is_over: unclear_over.is_some(),
        };
        (start, again)
    }

    /// What to do with the `VERIFIED` batch `rec`, whose object was checked, if `now`
    /// is at its path. To be asked in the order in which the batches were made.
    pub(crate) fn place(&mut self, rec: &BatchRecord, now: SpoolNow) -> Place {
        let goes_on = !self.is_unclear && start_position(&rec.progress_start) == self.at;
        if self.unclear.contains(&rec.batch_id) {
            return match now {
                SpoolNow::Other => Place::IsOver,
                SpoolNow::Gone if goes_on => Place::Apart,
                SpoolNow::Gone | SpoolNow::Same | SpoolNow::Closed => Place::Waits,
            };
        }
        let Some(&at) = self.since.get(&rec.batch_id) else {
            return Place::Apart;
        };
        if self.first.is_some_and(|first| at < first) {
            return Place::Apart;
        }
        // The spool can be long enough for this one, and not hold a later one.
        let is_over = self.is_over || self.over.is_some_and(|over| at < over);
        let place = match now {
            SpoolNow::Same if is_over => return Place::IsOver,
            SpoolNow::Other => return Place::IsOver,
            SpoolNow::Closed => return Place::Waits,
            SpoolNow::Gone => Place::Apart,
            SpoolNow::Same => Place::GoesOn,
        };
        if !goes_on {
            return Place::Waits;
        }
        self.at = end_position(&rec.progress_end);
        place
    }

    /// The spool is read from byte 0.
    pub(crate) fn begin_again(&mut self) {
        self.at = 0;
    }
}

#[cfg(test)]
mod tests {
    use super::Place::{Apart, GoesOn, IsOver, Waits};
    use super::SpoolNow::{Closed, Gone, Other, Same};
    use super::*;

    /// Rows with these ranges, in the order they were made.
    fn rows(ranges: &[(u64, u64)]) -> Vec<BatchRecord> {
        let row = |(at, &(start_byte, end_byte)): (usize, &(u64, u64))| {
            let marker = ProgressMarker::SyslogSpool {
                spool_id: "s".into(),
                path: "/s.log".into(),
                inode: Some(7),
                start_byte,
                end_byte,
                received_time_start: None,
                received_time_end: None,
                file_size: Some(100),
                content_fingerprint: None,
            };
            let mut row = vtop_state::test_battery::sample_record(&at.to_string());
            row.progress_start = marker.clone();
            row.progress_end = marker;
            row
        };
        ranges.iter().enumerate().map(row).collect()
    }

    #[test]
    fn the_rows_since_the_last_commit_tell_how_long_the_spool_was() {
        let of = |newer: &[(u64, u64)], unclear: &[(u64, u64)]| RowsSinceCommit {
            newer: rows(newer),
            unclear: rows(unclear),
        };
        // It was 100 bytes long when these were read.
        assert_eq!(longest(&of(&[(0, 50)], &[]), Some(7)), 100);
        assert_eq!(longest(&of(&[], &[(0, 50)]), Some(7)), 100);
        assert_eq!(longest(&of(&[(0, 50), (50, 120)], &[]), Some(7)), 120);
        assert_eq!(longest(&of(&[], &[]), Some(7)), 0);
        assert_eq!(longest(&of(&[(0, 50)], &[]), Some(8)), 0, "another file");
        assert_eq!(longest(&of(&[(0, 50)], &[]), None), 0, "not known");
    }

    fn starts_at(row: &BatchRecord) -> i128 {
        start_position(&row.progress_start)
    }

    fn newer(rows: Vec<BatchRecord>) -> RowsSinceCommit {
        RowsSinceCommit {
            newer: rows,
            unclear: Vec::new(),
        }
    }

    #[test]
    fn a_verified_batch_moves_the_position_only_from_where_it_is() {
        // The newest committed end, the batches since, which of them shows that
        // the spool was begun again, and what becomes of those that are VERIFIED.
        type Case<'a> = (
            Option<i128>,
            &'a [(u64, u64)],
            Option<usize>,
            &'a [(usize, Place)],
        );
        let cases: &[Case<'_>] = &[
            (
                Some(10),
                &[(10, 20), (20, 30)],
                None,
                &[(0, GoesOn), (1, GoesOn)],
            ),
            // The first of the two failed, and was read again.
            (
                Some(10),
                &[(10, 20), (20, 30), (10, 20)],
                None,
                &[(1, Waits), (2, GoesOn)],
            ),
            // The same in a spool that has no commit.
            (None, &[(0, 10), (10, 20)], None, &[(1, Waits)]),
            (
                None,
                &[(0, 10), (10, 20)],
                None,
                &[(0, GoesOn), (1, GoesOn)],
            ),
            // Begun again, after one more batch of the content before.
            (
                Some(10),
                &[(10, 20), (0, 5), (5, 9)],
                Some(1),
                &[(0, Apart), (1, GoesOn), (2, GoesOn)],
            ),
            (
                Some(10),
                &[(10, 20), (0, 5), (5, 9)],
                Some(1),
                &[(0, Apart), (2, Waits)],
            ),
            // Its end is where the new content goes on.
            (Some(5), &[(0, 5), (5, 9)], Some(0), &[(1, Waits)]),
            // Begun again twice.
            (
                Some(10),
                &[(0, 5), (0, 3)],
                Some(1),
                &[(0, Apart), (1, GoesOn)],
            ),
            // The batch at byte 0 is gone from the ledger.
            (
                Some(10),
                &[(10, 20), (5, 9)],
                Some(1),
                &[(0, Waits), (1, Waits)],
            ),
        ];
        for (n, (end, ranges, again, verified)) in cases.iter().enumerate() {
            let since = newer(rows(ranges));
            let rows = &since.newer;
            let (mut start, found) = SpoolStart::of(*end, &since, |_| false);
            let found = found.map(|row| row.batch_id.clone());
            assert_eq!(found, again.map(|row| row.to_string()), "case {n}");
            for (row, place) in *verified {
                assert_eq!(
                    start.place(&rows[*row], Same),
                    *place,
                    "case {n}, batch {row}"
                );
            }
        }
        // One that is older than the last commit.
        let since = newer(rows(&[(10, 20)]));
        let (mut start, _) = SpoolStart::of(Some(10), &since, |_| false);
        let mut old = rows(&[(10, 20)]).remove(0);
        old.batch_id = "old".into();
        assert_eq!(start.place(&old, Same), Apart);
    }

    #[test]
    fn a_batch_that_is_newer_in_one_order_only_moves_nothing() {
        // The newest committed end, the batches that are newer in both orders, the
        // one that is in one only, and whether the spool is read from byte 0.
        type Case<'a> = (i128, &'a [(u64, u64)], (u64, u64), bool);
        let cases: &[Case<'_>] = &[
            (10, &[], (0, 5), true),
            (10, &[], (5, 9), true),
            (10, &[], (10, 20), false),
            (10, &[], (20, 30), false),
            (10, &[(10, 20)], (0, 5), true),
        ];
        for (n, (end, both, one, again)) in cases.iter().enumerate() {
            let mut since = newer(rows(both));
            let mut row = rows(&[*one]).remove(0);
            row.batch_id = "one".into();
            since.unclear.push(row);
            let (mut start, found) = SpoolStart::of(Some(*end), &since, |_| false);
            let found = found.map(|row| row.batch_id.as_str());
            assert_eq!(found, again.then_some("one"), "case {n}");
            let one = &since.unclear[0];
            // With no spool there, it is committed if it leaves nothing out.
            let gone = if starts_at(one) == *end { Apart } else { Waits };
            for (now, place) in [
                (Same, Waits),
                (Closed, Waits),
                (Other, IsOver),
                (Gone, gone),
            ] {
                assert_eq!(start.place(one, now), place, "case {n}, {now:?}");
            }
            // Nor does one that is read from byte 0 take the position past it.
            let goes_on = if *again { Waits } else { GoesOn };
            for row in &since.newer {
                assert_eq!(start.place(row, Same), goes_on, "case {n}");
            }
        }
        // A batch of the content before begins at byte 0, and goes no further either.
        let mut since = newer(rows(&[(0, 6)]));
        let mut row = rows(&[(0, 5)]).remove(0);
        row.batch_id = "one".into();
        since.unclear.push(row);
        let (mut start, _) = SpoolStart::of(Some(10), &since, |_| false);
        assert_eq!(start.place(&since.newer[0], Same), Waits);
    }

    #[test]
    fn a_spool_that_does_not_hold_a_verified_batch_is_read_from_its_start() {
        let since = newer(rows(&[(10, 20), (20, 30)]));
        let of = || SpoolStart::of(Some(10), &since, |_| false).0;
        let place = |start: &mut SpoolStart, row: usize, now| start.place(&since.newer[row], now);
        for (now, first, second) in [
            (Same, GoesOn, GoesOn),
            // It waits, so the position stays, and the next one waits for it.
            (Closed, Waits, Waits),
            // It is committed, so the next one leaves nothing out.
            (Gone, Apart, GoesOn),
            (Other, IsOver, Waits),
        ] {
            let mut start = of();
            assert_eq!(place(&mut start, 0, now), first, "{now:?}");
            if first == IsOver {
                start.begin_again();
            }
            // It is the same again, or has grown past the end of the batch.
            assert_eq!(place(&mut start, 1, Same), second, "{now:?}");
        }
        // One above a gap would be the newest commit if the spool is back later.
        assert_eq!(place(&mut of(), 1, Gone), Waits);
        let mut start = of();
        assert_eq!(place(&mut start, 0, Gone), Apart);
        assert_eq!(place(&mut start, 1, Gone), Apart);
        // It was cut between the look at it and the commit.
        let mut start = of();
        assert_eq!(place(&mut start, 0, Same), GoesOn);
        start.begin_again();
        assert_eq!(place(&mut start, 1, Same), Waits);
    }

    #[test]
    fn a_batch_that_the_spool_does_not_hold_shows_it_for_those_before_it() {
        // The newest committed end, the batches since, the one that is over, whether the
        // spool is read from byte 0, and what becomes of the VERIFIED ones.
        type Case<'a> = (
            Option<i128>,
            &'a [(u64, u64)],
            usize,
            bool,
            &'a [(usize, Place)],
        );
        let cases: &[Case<'_>] = &[
            (Some(10), &[(10, 20)], 0, true, &[]),
            (Some(10), &[(10, 20), (20, 30)], 1, true, &[(0, IsOver)]),
            (None, &[(0, 10), (10, 20)], 1, false, &[(0, IsOver)]),
            // Begun again since.
            (
                Some(10),
                &[(10, 20), (0, 5), (5, 9)],
                0,
                true,
                &[(1, GoesOn), (2, GoesOn)],
            ),
            (Some(10), &[(0, 5), (5, 9)], 1, true, &[(0, IsOver)]),
        ];
        for (n, (end, ranges, over, again, verified)) in cases.iter().enumerate() {
            let since = newer(rows(ranges));
            let over = over.to_string();
            let is_over = |row: &BatchRecord| row.batch_id == over;
            let (mut start, found) = SpoolStart::of(*end, &since, is_over);
            assert_eq!(found.is_some(), *again, "case {n}");
            for (row, place) in *verified {
                let is = start.place(&since.newer[*row], Same);
                assert_eq!(is, *place, "case {n}, batch {row}");
            }
        }
        // One that is newer in one order only.
        let mut since = newer(rows(&[(10, 20)]));
        since.unclear.extend(rows(&[(10, 30)]));
        since.unclear[0].batch_id = "one".into();
        let is_over = |row: &BatchRecord| row.batch_id == "one";
        let (mut start, found) = SpoolStart::of(Some(10), &since, is_over);
        assert_eq!(found.map(|row| row.batch_id.as_str()), Some("one"));
        assert_eq!(start.place(&since.newer[0], Same), IsOver);
    }
}
