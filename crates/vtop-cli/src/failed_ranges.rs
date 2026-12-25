//! Kafka ranges that failed and are not archived yet, so that each can be
//! named if its topic is deleted and created again before it is read again.
//!
//! [`crate::rebuild::RecordedWindows`] does not say it. It holds what a
//! re-read has to rebuild, so it forgets a window as soon as the reading
//! reaches it, however little of it was read, and it holds windows that did
//! not fail. Here a range stays, less what was archived of it, until all of it
//! is.
//!
//! Only Kafka: a topic can be replaced while its ranges wait
//! ([`vtop_adapters::base::SourceAdapter::source_replaced`]). A file or a spool
//! is asked at the hand-back, and refuses it ([`crate::refused_range`]).

use std::collections::HashMap;

use vtop_adapters::base::SourceAdapter;
use vtop_core::types::ProgressMarker;

use crate::engine::{end_position, other_topic_incarnation, start_position, unit_key};

/// Offsets of one partition, or bytes of one file, from the first to one past
/// the last.
pub(crate) type Span = (i128, i128);

fn span(start: &ProgressMarker, end: &ProgressMarker) -> Span {
    (start_position(start), end_position(end))
}

/// `spans` less the offsets in `gone`.
pub(crate) fn without(spans: &[Span], gone: Span) -> Vec<Span> {
    let left = |&(from, to): &Span| {
        if gone.0 >= to || gone.1 <= from {
            return [(from, to), (0, 0)];
        }
        [(from, gone.0), (gone.1, to)]
    };
    let left = spans.iter().flat_map(left);
    left.filter(|(from, to)| from < to).collect()
}

/// One partition of one incarnation of a topic. The ranges of `failed` do not
/// overlap: a range that fails twice is there once.
#[derive(Debug)]
struct OfTopic {
    /// A range of it, for its identity.
    of: ProgressMarker,
    failed: Vec<Span>,
    /// Ranges archived above one that is read again. The re-read reads them a
    /// second time, and if that attempt fails, nothing is lost.
    archived: Vec<Span>,
}

/// See the module documentation. What is held is bounded by what was read and
/// not committed: a commit drops everything below it.
#[derive(Debug, Default)]
pub(crate) struct FailedRanges {
    by_partition: HashMap<String, Vec<OfTopic>>,
}

impl FailedRanges {
    fn of(&mut self, marker: &ProgressMarker) -> Option<&mut OfTopic> {
        let ProgressMarker::Kafka { topic_id, .. } = marker else {
            return None;
        };
        let known = self.by_partition.entry(unit_key(marker)).or_default();
        let id = |of: &OfTopic| match &of.of {
            ProgressMarker::Kafka { topic_id, .. } => topic_id.clone(),
            _ => None,
        };
        let at = known.iter().position(|of| id(of) == *topic_id);
        let at = at.unwrap_or_else(|| {
            known.push(OfTopic {
                of: marker.clone(),
                failed: Vec::new(),
                archived: Vec::new(),
            });
            known.len() - 1
        });
        known.get_mut(at)
    }

    /// A batch of this range did not reach VERIFIED.
    pub(crate) fn failed(&mut self, start: &ProgressMarker, end: &ProgressMarker) {
        let Some(of) = self.of(start) else { return };
        let mut new = vec![span(start, end)];
        for known in of.failed.iter().chain(&of.archived) {
            new = without(&new, *known);
        }
        of.failed.extend(new);
    }

    /// The range is archived, and the source is not committed through it: it
    /// says nothing of what is below.
    pub(crate) fn archived(&mut self, start: &ProgressMarker, end: &ProgressMarker) {
        let Some(of) = self.of(start) else { return };
        let range = span(start, end);
        of.failed = without(&of.failed, range);
        of.archived = without(&of.archived, range);
        of.archived.push(range);
    }

    /// The part of the range that no call named before, each as one marker.
    pub(crate) fn first_seen(
        &mut self,
        start: &ProgressMarker,
        end: &ProgressMarker,
    ) -> Vec<ProgressMarker> {
        let Some(of) = self.of(start) else {
            return vec![ProgressMarker::spanning(start, end)];
        };
        let mut new = vec![span(start, end)];
        for known in &of.failed {
            new = without(&new, *known);
        }
        of.failed.extend(&new);
        new.sort_unstable();
        let marker = |range: &Span| marker_of(start, *range);
        new.iter().map(marker).collect()
    }

    /// The source is committed through `position` in the partition and topic
    /// of `marker`: nothing below it is read again.
    pub(crate) fn committed(&mut self, marker: &ProgressMarker, position: i128) {
        let key = unit_key(marker);
        let Some(known) = self.by_partition.get_mut(&key) else {
            return;
        };
        for of in known.iter_mut() {
            if !other_topic_incarnation(&of.of, marker) {
                of.failed = without(&of.failed, (i128::MIN, position));
                of.archived = without(&of.archived, (i128::MIN, position));
            }
        }
        known.retain(|of| !of.failed.is_empty() || !of.archived.is_empty());
        if known.is_empty() {
            self.by_partition.remove(&key);
        }
    }

    /// The source accepted the commit of a VERIFIED row that ends at `end`.
    /// Whether that moved it is asked of the source: a commit in a topic that
    /// is gone moves nothing, and says nothing of what is below.
    pub(crate) fn committed_row(&mut self, source: &dyn SourceAdapter, end: &ProgressMarker) {
        let position = end_position(end);
        let through = source.committed_through(end);
        if through.is_some_and(|through| through >= position) {
            self.committed(end, position);
        }
    }

    #[cfg(test)]
    pub(crate) fn is_empty(&self) -> bool {
        self.by_partition.is_empty()
    }

    /// The hand-back of this partition and topic was refused, and its ranges
    /// were named then.
    pub(crate) fn forget(&mut self, marker: &ProgressMarker) {
        if let Some(known) = self.by_partition.get_mut(&unit_key(marker)) {
            known.retain(|of| other_topic_incarnation(&of.of, marker));
        }
    }

    /// Take out the failed ranges of the topics `replaced` picks, each as the
    /// range of one marker. What is `in_hand`, read and still to be archived,
    /// is not lost, and stays until it was archived or failed.
    pub(crate) fn take_lost(
        &mut self,
        replaced: impl Fn(&ProgressMarker) -> bool,
        in_hand: &[(ProgressMarker, ProgressMarker)],
    ) -> Vec<ProgressMarker> {
        let mut taken = Vec::new();
        self.by_partition.retain(|key, known| {
            known.retain_mut(|of| {
                if !replaced(&of.of) {
                    return true;
                }
                let held = in_hand.iter().filter(|(start, _)| {
                    unit_key(start) == *key && !other_topic_incarnation(start, &of.of)
                });
                let held: Vec<Span> = held.map(|(start, end)| span(start, end)).collect();
                let mut lost = of.failed.clone();
                for range in &held {
                    lost = without(&lost, *range);
                }
                for range in &lost {
                    of.failed = without(&of.failed, *range);
                }
                lost.sort_unstable();
                taken.extend(lost.iter().map(|range| marker_of(&of.of, *range)));
                !held.is_empty()
            });
            !known.is_empty()
        });
        taken.sort_by_key(|marker| (unit_key(marker), start_position(marker)));
        taken
    }
}

/// The marker of `range` in the topic and partition of `of`.
fn marker_of(of: &ProgressMarker, range: Span) -> ProgressMarker {
    let mut marker = of.clone();
    if let ProgressMarker::Kafka {
        start_offset,
        end_offset,
        ..
    } = &mut marker
    {
        *start_offset = i64::try_from(range.0).unwrap_or(*start_offset);
        *end_offset = i64::try_from(range.1 - 1).unwrap_or(*end_offset);
    }
    marker
}

#[cfg(test)]
mod tests {
    use super::*;

    fn range(id: Option<&str>, start: i64, end: i64) -> ProgressMarker {
        ProgressMarker::Kafka {
            topic: "t".into(),
            partition: 0,
            start_offset: start,
            end_offset: end,
            consumer_group: "g".into(),
            topic_id: id.map(str::to_owned),
        }
    }

    fn is_old(marker: &ProgressMarker) -> bool {
        matches!(marker, ProgressMarker::Kafka { topic_id: Some(id), .. } if id == "old")
    }

    /// The offsets [`FailedRanges::take_lost`] gives for the topic `old`.
    fn lost(ranges: &mut FailedRanges, in_hand: &[(i64, i64)]) -> Vec<(i64, i64)> {
        let held = |&(start, end): &(i64, i64)| {
            let marker = range(Some("old"), start, end);
            (marker.clone(), marker)
        };
        let in_hand: Vec<_> = in_hand.iter().map(held).collect();
        let offsets = |marker: ProgressMarker| match marker {
            ProgressMarker::Kafka {
                start_offset,
                end_offset,
                ..
            } => (start_offset, end_offset),
            _ => unreachable!(),
        };
        let taken = ranges.take_lost(is_old, &in_hand);
        taken.into_iter().map(offsets).collect()
    }

    /// Each step on ranges read under the id `old`, and what is lost then,
    /// which is asked for twice: the second answer is always nothing.
    #[test]
    fn what_failed_and_was_not_archived_is_lost_once() {
        #[derive(Clone, Copy)]
        enum Step {
            Failed(i64, i64),
            Archived(i64, i64),
            Committed(i128),
        }
        use Step::{Archived, Committed, Failed};
        type Case = (&'static str, &'static [Step], &'static [(i64, i64)]);
        let cases: [Case; 9] = [
            (
                "each window that failed, not only the lowest",
                &[Failed(0, 9), Failed(10, 19), Failed(20, 29)],
                &[(0, 9), (10, 19), (20, 29)],
            ),
            (
                "the rest of a window of which the first part is archived",
                &[Failed(0, 49), Committed(10)],
                &[(10, 49)],
            ),
            (
                "a part of a window that failed again is in the window",
                &[Failed(0, 49), Failed(0, 9)],
                &[(0, 49)],
            ),
            (
                "a window that failed twice",
                &[Failed(0, 9), Failed(0, 9)],
                &[(0, 9)],
            ),
            (
                "one that is verified above a failed one is archived",
                &[Failed(0, 9), Archived(10, 19)],
                &[(0, 9)],
            ),
            (
                "and stays so when its second attempt fails",
                &[Failed(0, 9), Archived(10, 19), Failed(10, 19)],
                &[(0, 9)],
            ),
            (
                "also when that attempt failed first",
                &[Failed(0, 9), Failed(10, 19), Archived(10, 19)],
                &[(0, 9)],
            ),
            (
                "one cut out of the middle",
                &[Failed(0, 29), Archived(10, 19)],
                &[(0, 9), (20, 29)],
            ),
            (
                "all was read again and committed",
                &[Failed(0, 9), Failed(10, 19), Committed(20)],
                &[],
            ),
        ];
        for (case, steps, expect) in cases {
            let mut ranges = FailedRanges::default();
            for step in steps {
                match *step {
                    Failed(start, end) => {
                        let of = range(Some("old"), start, end);
                        ranges.failed(&of, &of);
                    }
                    Archived(start, end) => {
                        let of = range(Some("old"), start, end);
                        ranges.archived(&of, &of);
                    }
                    Committed(position) => {
                        ranges.committed(&range(Some("old"), 0, 0), position);
                    }
                }
            }
            assert_eq!(lost(&mut ranges, &[]), expect, "{case}");
            assert!(lost(&mut ranges, &[]).is_empty(), "{case}, a second time");
            assert!(ranges.by_partition.is_empty(), "{case}: nothing is kept");
        }
    }

    /// What was read before the change, and waits in memory or is uploaded,
    /// can still be archived. It is lost only if it fails then.
    #[test]
    fn what_is_in_hand_is_lost_only_when_it_fails() {
        let old = |start, end| range(Some("old"), start, end);
        let mut ranges = FailedRanges::default();
        ranges.failed(&old(0, 49), &old(0, 49));
        assert_eq!(lost(&mut ranges, &[(0, 9), (10, 14)]), [(15, 49)]);
        ranges.archived(&old(0, 9), &old(0, 9));
        assert!(lost(&mut ranges, &[(10, 14)]).is_empty());
        ranges.failed(&old(10, 14), &old(10, 14));
        assert_eq!(lost(&mut ranges, &[]), [(10, 14)]);
        assert!(ranges.by_partition.is_empty());
    }

    /// A range has a row in the ledger for each attempt that failed.
    #[test]
    fn a_range_is_seen_once_however_often_it_failed() {
        let mut ranges = FailedRanges::default();
        let mut seen = |start, end| {
            let of = range(Some("old"), start, end);
            let new = ranges.first_seen(&of, &of);
            new.iter()
                .map(ProgressMarker::range_token)
                .collect::<Vec<_>>()
        };
        assert_eq!(seen(0, 9), ["p0-0-9"]);
        assert!(seen(0, 9).is_empty());
        assert_eq!(seen(20, 29), ["p0-20-29"]);
        assert_eq!(seen(0, 39), ["p0-10-19", "p0-30-39"]);
    }

    /// The offsets of the new topic say nothing of the old one's ranges, nor
    /// do those of another partition. A range without an id is of a topic
    /// that is not known to be another, and is not lost.
    #[test]
    fn only_a_commit_in_the_same_topic_clears_a_range() {
        let mut ranges = FailedRanges::default();
        let of = |id, start, end| range(id, start, end);
        for id in [Some("old"), Some("new"), None] {
            ranges.failed(&of(id, 10, 19), &of(id, 10, 19));
        }
        ranges.committed(&of(Some("new"), 0, 0), 20);
        let mut other = of(Some("old"), 0, 0);
        if let ProgressMarker::Kafka { partition, .. } = &mut other {
            *partition = 1;
        }
        ranges.committed(&other, 20);
        assert_eq!(lost(&mut ranges, &[]), [(10, 19)]);
        assert!(ranges.by_partition.is_empty(), "{ranges:?}");

        ranges.failed(&of(Some("old"), 0, 9), &of(Some("old"), 0, 9));
        ranges.forget(&of(Some("old"), 0, 0));
        assert!(lost(&mut ranges, &[]).is_empty());
    }
}
