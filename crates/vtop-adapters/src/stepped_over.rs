//! Offsets a Kafka partition stepped over: the next record that came was not
//! the next offset.
//!
//! Retention can remove records before they are read. The fetch is then out of
//! range, and the client library goes on at the start of the log without an
//! error, so the step is all that shows. Compaction makes steps too, and so
//! does the marker at the end of a transaction. The start of the log tells
//! them apart: records are lost only below it.

use std::collections::HashMap;
use std::time::{Duration, Instant};

type Key = (String, i32);

/// A step from the offset that was expected to the one that came.
pub(crate) type Step = (i64, i64);

/// A compacted topic can step at every record. The broker is asked once for
/// all that came together in this time.
const PAUSE: Duration = Duration::from_secs(1);

/// The pause for a partition whose leader did not answer. It doubles, up to
/// the longest one: a leader that hangs takes its time from reading.
const PAUSE_UNANSWERED: Duration = Duration::from_secs(10);
const LONGEST_PAUSE: Duration = Duration::from_secs(80);

/// Steps kept of one partition. Past that the shortest goes, but never the one
/// that has just come.
const KEPT: usize = 256;

#[derive(Debug, Default)]
struct Pending {
    steps: Vec<Step>,
    /// How long its leader is not asked again, and until when.
    unanswered: Option<(Duration, Instant)>,
}

#[derive(Debug, Default)]
pub(crate) struct SteppedOver {
    pending: HashMap<Key, Pending>,
    not_before: Option<Instant>,
}

impl SteppedOver {
    pub(crate) fn note(&mut self, key: &Key, from: i64, to: i64) {
        // Below zero librdkafka names a place, not an offset.
        if from < 0 || to <= from {
            return;
        }
        let steps = &mut self.pending.entry(key.clone()).or_default().steps;
        // The same step is seen again when its records did not fit the pass.
        if steps.contains(&(from, to)) {
            return;
        }
        steps.push((from, to));
        if steps.len() > KEPT {
            let shortest = (0..KEPT).min_by_key(|&at| steps[at].1 - steps[at].0);
            steps.remove(shortest.expect("there are steps"));
        }
    }

    /// The partitions whose log start has to be asked for now.
    pub(crate) fn due(&self, now: Instant) -> Vec<Key> {
        if self.not_before.is_some_and(|at| now < at) {
            return Vec::new();
        }
        let waits = |pending: &Pending| pending.unanswered.is_some_and(|(_, at)| now < at);
        let due = self.pending.iter().filter(|(_, pending)| !waits(pending));
        let mut keys: Vec<Key> = due.map(|(key, _)| key.clone()).collect();
        keys.sort();
        keys
    }

    /// The answers to [`Self::due`]: where each log starts. Returns the steps
    /// of the partitions that were answered. The others are asked again.
    pub(crate) fn answered(
        &mut self,
        asked: &[Key],
        starts: &HashMap<Key, i64>,
        now: Instant,
    ) -> Vec<(Key, i64, Vec<Step>)> {
        let mut known = Vec::new();
        for key in asked {
            if let Some(&start) = starts.get(key) {
                let pending = self.pending.remove(key).unwrap_or_default();
                known.push((key.clone(), start, pending.steps));
            } else if let Some(pending) = self.pending.get_mut(key) {
                let pause = pending
                    .unanswered
                    .map_or(PAUSE_UNANSWERED, |(last, _)| (last * 2).min(LONGEST_PAUSE));
                pending.unanswered = Some((pause, now + pause));
            }
        }
        self.not_before = Some(now + PAUSE);
        known
    }

    pub(crate) fn retain(&mut self, keep: impl Fn(&Key) -> bool) {
        self.pending.retain(|key, _| keep(key));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key(partition: i32) -> Key {
        ("t".to_owned(), partition)
    }

    #[test]
    fn a_step_is_kept_until_the_leader_says_where_the_log_starts() {
        let mut over = SteppedOver::default();
        let start = Instant::now();
        assert!(over.due(start).is_empty());
        for (partition, from, to) in [
            (0, 10, 50),
            (0, 10, 50),
            (1, 7, 8),
            (2, -1001, 5),
            (2, 5, 5),
        ] {
            over.note(&key(partition), from, to);
        }
        let asked = over.due(start);
        assert_eq!(asked, [key(0), key(1)]);

        let answers = HashMap::from([(key(0), 50)]);
        let known = over.answered(&asked, &answers, start);
        assert_eq!(known, [(key(0), 50, vec![(10, 50)])]);
        // The leader of 1 hangs. The others do not wait for it.
        over.note(&key(3), 1, 9);
        let mut at = start + PAUSE;
        assert_eq!(over.due(at), [key(3)]);
        over.answered(&[key(3)], &HashMap::from([(key(3), 0)]), at);
        at = start + PAUSE_UNANSWERED;
        for pause in [20, 40, 80, 80] {
            assert_eq!(over.due(at), [key(1)]);
            over.answered(&[key(1)], &HashMap::new(), at);
            let pause = Duration::from_secs(pause);
            assert!(over.due(at + pause - PAUSE).is_empty());
            at += pause;
        }
        let later = at;
        let asked = over.due(later);
        assert_eq!(asked, [key(1)]);

        let answers = HashMap::from([(key(1), 0)]);
        over.answered(&asked, &answers, later);
        over.note(&key(1), 9, 11);
        assert!(over.due(later).is_empty(), "at most once in {PAUSE:?}");
        assert_eq!(over.due(later + PAUSE), [key(1)]);
        over.retain(|key| key.1 != 1);
        assert!(over.due(later + PAUSE).is_empty());
    }

    #[test]
    fn the_longest_steps_are_kept_and_the_last_one() {
        let mut over = SteppedOver::default();
        over.note(&key(0), 0, 1_000);
        for at in 1_000..2_000 {
            over.note(&key(0), at * 2, at * 2 + 1);
        }
        over.note(&key(0), 9_000, 9_100);
        over.note(&key(0), 9_100, 9_101);
        let steps = &over.pending[&key(0)].steps;
        assert_eq!(steps.len(), KEPT);
        for kept in [(0, 1_000), (9_000, 9_100), (9_100, 9_101)] {
            assert!(steps.contains(&kept), "{kept:?}");
        }
    }
}
