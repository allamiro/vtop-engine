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

/// The pause after a question that a leader did not answer.
const PAUSE_UNANSWERED: Duration = Duration::from_secs(10);

/// Steps kept of one partition, the longest ones.
const KEPT: usize = 64;

#[derive(Debug, Default)]
pub(crate) struct SteppedOver {
    steps: HashMap<Key, Vec<Step>>,
    not_before: Option<Instant>,
}

impl SteppedOver {
    pub(crate) fn note(&mut self, key: &Key, from: i64, to: i64) {
        // Below zero librdkafka names a place, not an offset.
        if from < 0 || to <= from {
            return;
        }
        let steps = self.steps.entry(key.clone()).or_default();
        // The same step is seen again when its records did not fit the pass.
        if steps.contains(&(from, to)) {
            return;
        }
        steps.push((from, to));
        if steps.len() > KEPT {
            let shortest = (0..steps.len()).min_by_key(|&at| steps[at].1 - steps[at].0);
            steps.remove(shortest.expect("there are steps"));
        }
    }

    /// The partitions whose log start has to be asked for now.
    pub(crate) fn due(&self, now: Instant) -> Vec<Key> {
        if self.not_before.is_some_and(|at| now < at) {
            return Vec::new();
        }
        let mut keys: Vec<Key> = self.steps.keys().cloned().collect();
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
                let steps = self.steps.remove(key).unwrap_or_default();
                known.push((key.clone(), start, steps));
            }
        }
        let all = known.len() == asked.len();
        self.not_before = Some(now + if all { PAUSE } else { PAUSE_UNANSWERED });
        known
    }

    pub(crate) fn retain(&mut self, keep: impl Fn(&Key) -> bool) {
        self.steps.retain(|key, _| keep(key));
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
        assert!(over.due(start + PAUSE).is_empty(), "a leader hangs");
        let later = start + PAUSE_UNANSWERED;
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
    fn the_longest_steps_are_kept() {
        let mut over = SteppedOver::default();
        over.note(&key(0), 0, 1_000);
        for at in 1_000..2_000 {
            over.note(&key(0), at * 2, at * 2 + 1);
        }
        let steps = &over.steps[&key(0)];
        assert_eq!(steps.len(), KEPT);
        assert!(steps.contains(&(0, 1_000)));
    }
}
