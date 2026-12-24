//! Failed ranges whose source could not be asked whether it still holds them.
//!
//! A failed range is handed back to its source, which rewinds to it. When the
//! file does not open - its mode, a directory above it, no descriptor left -
//! nothing is known about the range. It used to be given up as if its bytes
//! were gone, and the engine read on past it. Now it is kept here and asked
//! for again, until the source hands it back or proves that it is gone.
//!
//! While a range is kept, nothing of its unit above it is committed: the
//! source is not read, unless it holds another file by now, and what was read
//! above the range is held VERIFIED. The next start finds the range in the
//! ledger, so nothing here is written down.

use std::collections::HashMap;
use std::time::{Duration, Instant};

use vtop_core::types::{ProgressMarker, SourceType};

use crate::engine::{end_position, proven_other, source_key, start_position, unit_key};
use crate::rebuild::RecordedWindow;

/// How many ranges one path has here: that of the file at the path, and those
/// of files that were at it before. Past it the oldest is given up until the
/// next start, and counted; its file left the path long ago, so nothing is
/// committed above it. With one path per file read, that bounds them all: a
/// range is positions, no records.
const MAX_KEPT_PER_PATH: usize = 8;

/// How many ranges one pass asks for again. Each opens a file.
const MAX_ASKED_PER_PASS: usize = 256;

/// The unit's range from its lowest failed start up.
#[derive(Debug, Clone)]
pub(crate) struct KeptRange {
    pub(crate) start: ProgressMarker,
    /// The failed windows of the unit, and what was sealed above them.
    pub(crate) windows: Vec<RecordedWindow>,
    /// How often its source was asked.
    pub(crate) tries: u32,
    /// Since when it is kept.
    pub(crate) since: Instant,
    due: Instant,
}

impl KeptRange {
    pub(crate) fn new(start: ProgressMarker, windows: Vec<RecordedWindow>) -> Self {
        let now = Instant::now();
        Self {
            start,
            windows,
            tries: 0,
            since: now,
            due: now,
        }
    }

    /// The source could not be asked: try again after `wait`.
    pub(crate) fn wait(&mut self, wait: Duration) {
        self.tries = self.tries.saturating_add(1);
        self.due = Instant::now() + wait;
    }

    /// Whether it is time to ask its source again.
    pub(crate) fn is_due(&self) -> bool {
        self.due <= Instant::now()
    }

    /// Whether `marker` is of the same unit, and not of content proven to be
    /// another file's.
    fn is_of(&self, marker: &ProgressMarker) -> bool {
        unit_key(&self.start) == unit_key(marker)
            && !proven_other(
                self.start.content_fingerprint(),
                marker.content_fingerprint(),
            )
    }

    /// Up to where its windows go, for the messages.
    pub(crate) fn range(&self) -> String {
        let last = self.windows.iter().max_by_key(|w| end_position(&w.end));
        let end = last.map_or(&self.start, |w| &w.end);
        ProgressMarker::spanning(&self.start, end).range_token()
    }

    /// How many failed windows it holds. One whose window is not known (its
    /// record was evicted) is one.
    pub(crate) fn failed(&self) -> usize {
        let failed = self.windows.iter().filter(|w| !w.above_replay).count();
        failed.max(1)
    }

    /// The window sealed at `start` above the range failed as well.
    pub(crate) fn not_archived(&mut self, start: &ProgressMarker) {
        let position = start_position(start);
        for window in &mut self.windows {
            if start_position(&window.start) == position {
                window.above_replay = false;
            }
        }
    }

    fn absorb(&mut self, other: KeptRange) {
        if start_position(&other.start) < start_position(&self.start) {
            self.start = other.start;
        }
        for window in other.windows {
            let start = start_position(&window.start);
            self.windows.retain(|w| start_position(&w.start) != start);
            self.windows.push(window);
        }
        self.since = self.since.min(other.since);
        self.tries = self.tries.max(other.tries);
        self.due = self.due.max(other.due);
    }
}

/// The kept ranges by path; a unit has one per content.
#[derive(Debug, Default)]
pub(crate) struct KeptRanges {
    by_path: HashMap<String, Vec<KeptRange>>,
}

impl KeptRanges {
    /// Keep `range`, with what is kept of the same unit already. Returns the
    /// one given up for it, if there were too many.
    pub(crate) fn keep(&mut self, range: KeptRange) -> Option<KeptRange> {
        let ranges = self.by_path.entry(source_key(&range.start)).or_default();
        match ranges.iter_mut().find(|kept| kept.is_of(&range.start)) {
            Some(kept) => kept.absorb(range),
            None => ranges.push(range),
        }
        if ranges.len() <= MAX_KEPT_PER_PATH {
            return None;
        }
        let oldest = (0..ranges.len()).min_by_key(|&at| ranges[at].since)?;
        Some(ranges.swap_remove(oldest))
    }

    /// Take out what is kept of `marker`'s unit.
    pub(crate) fn take(&mut self, marker: &ProgressMarker) -> Option<KeptRange> {
        let key = source_key(marker);
        let ranges = self.by_path.get_mut(&key)?;
        let at = ranges.iter().position(|kept| kept.is_of(marker))?;
        let taken = ranges.swap_remove(at);
        if ranges.is_empty() {
            self.by_path.remove(&key);
        }
        Some(taken)
    }

    /// What is kept of `marker`'s unit.
    pub(crate) fn of(&mut self, marker: &ProgressMarker) -> Option<&mut KeptRange> {
        let ranges = self.by_path.get_mut(&source_key(marker))?;
        ranges.iter_mut().find(|kept| kept.is_of(marker))
    }

    /// Take out the ranges of `source_type` to ask for now, the longest due
    /// first; with `all`, whatever their time.
    pub(crate) fn take_due(&mut self, source_type: &SourceType, all: bool) -> Vec<KeptRange> {
        let mut due: Vec<(Instant, ProgressMarker)> = self
            .of_type(source_type)
            .filter(|kept| all || kept.is_due())
            .map(|kept| (kept.due, kept.start.clone()))
            .collect();
        due.sort_by_key(|(at, _)| *at);
        if !all {
            due.truncate(MAX_ASKED_PER_PASS);
        }
        due.iter()
            .filter_map(|(_, start)| self.take(start))
            .collect()
    }

    /// The ranges of `source_type`.
    pub(crate) fn of_type<'a>(
        &'a self,
        source_type: &'a SourceType,
    ) -> impl Iterator<Item = &'a KeptRange> {
        self.by_path
            .values()
            .flatten()
            .filter(move |kept| kept.start.source_type() == *source_type)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn range(path: &str, inode: u64, start: u64, end: u64) -> KeptRange {
        let marker = |start_byte, end_byte| ProgressMarker::SyslogSpool {
            spool_id: path.into(),
            path: path.into(),
            inode: Some(inode),
            start_byte,
            end_byte,
            received_time_start: None,
            received_time_end: None,
            file_size: Some(end),
            content_fingerprint: None,
        };
        let window = RecordedWindow {
            start: marker(start, start),
            end: marker(start, end),
            sealed_at: None,
            digest: None,
            object_uri: None,
            batch_id: None,
            record_count: None,
            bounded: false,
            above_replay: false,
        };
        KeptRange::new(window.start.clone(), vec![window])
    }

    /// Two failures of one file are one range, from the lower start.
    #[test]
    fn a_unit_is_kept_once_from_its_lowest_start() {
        let mut kept = KeptRanges::default();
        for (start, end) in [(10, 20), (0, 10), (10, 20)] {
            assert!(kept.keep(range("/s", 1, start, end)).is_none());
        }
        kept.keep(range("/s", 2, 5, 6));
        let one = kept.take(&range("/s", 1, 99, 99).start).unwrap();
        assert_eq!((start_position(&one.start), one.windows.len()), (0, 2));
        assert_eq!(one.failed(), 2);
        assert!(kept.take(&one.start).is_none());
        assert_eq!(kept.of_type(&SourceType::SyslogSpool).count(), 1);
        assert_eq!(kept.of_type(&SourceType::File).count(), 0);
    }

    /// What was sealed above a failed window counts as given up with it only
    /// once it has failed as well.
    #[test]
    fn a_window_above_counts_once_it_failed() {
        let mut kept = range("/s", 1, 0, 10);
        let mut above = range("/s", 1, 10, 20).windows.remove(0);
        above.above_replay = true;
        kept.windows.push(above.clone());
        assert_eq!((kept.failed(), kept.range()), (1, "b0-20".into()));
        kept.not_archived(&range("/s", 1, 99, 99).start);
        assert_eq!(kept.failed(), 1);
        kept.not_archived(&above.start);
        assert_eq!(kept.failed(), 2);
    }

    /// A path whose file is replaced over and over while its ranges wait
    /// keeps the newest ones, and other paths keep theirs.
    #[test]
    fn a_path_keeps_a_bounded_number_of_ranges_and_gives_up_the_oldest() {
        let mut kept = KeptRanges::default();
        kept.keep(range("/other", 1, 0, 1));
        let mut given_up = Vec::new();
        for inode in 0..12 {
            given_up.extend(kept.keep(range("/s", inode, 0, 1)));
        }
        let inodes: Vec<_> = given_up
            .iter()
            .map(|range| crate::engine::marker_inode(&range.start))
            .collect();
        assert_eq!(inodes, [Some(0), Some(1), Some(2), Some(3)]);
        let left = kept.of_type(&SourceType::SyslogSpool).count();
        assert_eq!(left, MAX_KEPT_PER_PATH + 1);
    }

    /// A range is asked for when its time has come, the longest due first,
    /// and a pass asks for a bounded number.
    #[test]
    fn a_pass_asks_for_a_bounded_number_of_ranges_that_are_due() {
        let mut kept = KeptRanges::default();
        for n in 0..MAX_ASKED_PER_PASS + 5 {
            kept.keep(range(&format!("/{n}"), 1, 0, 1));
        }
        let mut later = range("/later", 1, 0, 1);
        later.wait(Duration::from_secs(3_600));
        kept.keep(later);
        let spool = SourceType::SyslogSpool;
        let first = kept.take_due(&spool, false);
        assert_eq!(first.len(), MAX_ASKED_PER_PASS);
        assert_eq!(
            source_key(&first[0].start),
            source_key(&range("/0", 1, 0, 1).start)
        );
        assert_eq!(kept.take_due(&spool, false).len(), 5);
        assert!(kept.take_due(&spool, false).is_empty(), "not due yet");
        assert_eq!(kept.take_due(&spool, true).len(), 1);
    }
}
