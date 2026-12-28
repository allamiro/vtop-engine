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

use crate::engine::{end_position, start_position};
use std::collections::HashMap;
use vtop_state::BatchRecord;

/// What a start does with a `VERIFIED` batch of a spool.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Place {
    /// It is committed, and the spool is read on from its end.
    GoesOn,
    /// It is committed and moves nothing: it can be of the content before.
    Apart,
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
}

impl SpoolStart {
    /// Of the end of the newest committed batch, if there is one, and of `rows`:
    /// the ones made after it that are not committed, the oldest first. Beside it
    /// the batch that shows that the spool was begun again since.
    pub(crate) fn of(committed: Option<i128>, rows: &[BatchRecord]) -> (Self, Option<usize>) {
        let starts = |row: &BatchRecord| start_position(&row.progress_start);
        let first = rows.iter().rposition(|row| starts(row) == 0);
        let end = committed.unwrap_or_default();
        // Its first batch can be gone from the ledger, if an earlier release
        // closed it.
        let again = first.or_else(|| rows.iter().rposition(|row| starts(row) < end));
        let again = again.filter(|_| end > 0);
        let ids = rows.iter().map(|row| row.batch_id.clone());
        let start = Self {
            at: if again.is_some() { 0 } else { end },
            since: ids.zip(0..).collect(),
            first,
        };
        (start, again)
    }

    /// What to do with the `VERIFIED` batch `rec`, whose object was checked. To be
    /// asked in the order in which the batches were made.
    pub(crate) fn place(&mut self, rec: &BatchRecord) -> Place {
        let Some(&at) = self.since.get(&rec.batch_id) else {
            return Place::Apart;
        };
        if self.first.is_some_and(|first| at < first) {
            return Place::Apart;
        }
        if start_position(&rec.progress_start) != self.at {
            return Place::Waits;
        }
        self.at = end_position(&rec.progress_end);
        Place::GoesOn
    }
}

#[cfg(test)]
mod tests {
    use super::Place::{Apart, GoesOn, Waits};
    use super::*;
    use vtop_core::types::ProgressMarker;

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
            let rows = rows(ranges);
            let (mut start, found) = SpoolStart::of(*end, &rows);
            assert_eq!(found, *again, "case {n}");
            for (row, place) in *verified {
                assert_eq!(start.place(&rows[*row]), *place, "case {n}, batch {row}");
            }
        }
        // One that is older than the last commit.
        let (mut start, _) = SpoolStart::of(Some(10), &rows(&[(10, 20)]));
        let mut old = rows(&[(10, 20)]).remove(0);
        old.batch_id = "old".into();
        assert_eq!(start.place(&old), Apart);
    }
}
