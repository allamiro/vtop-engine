//! Kafka partitions that hold records of which nothing is read.
//!
//! Beside a backlog the client can leave partitions out for as long as it
//! lasts, and nothing fails: they only wait. The stall check of the source
//! assigns a partition again, which costs what the client had fetched of it, so
//! it has to be sure first. This only says it, so it goes by one thing: whether
//! what is read of the partition moved between two looks at the broker.

use std::collections::HashMap;
use std::time::{Duration, Instant};

type Key = (String, i32);

/// How long nothing may be read of a partition with records before it is named.
pub(crate) const NAMED_AFTER: Duration = Duration::from_secs(600);

/// How many partitions one line names.
const NAMED: usize = 10;

#[derive(Debug, Clone, Copy)]
struct Since {
    /// The offset that is read next. `None`: nothing was read or committed, and
    /// the partition is to be read from its start.
    next: Option<i64>,
    /// The first look that found it there with records to read.
    at: Instant,
    /// What it had to read at the last look, in offsets.
    lag: u64,
}

/// See the module.
#[derive(Debug, Default)]
pub(crate) struct Waiting(HashMap<Key, Since>);

/// What there is to say of the partitions that wait for [`NAMED_AFTER`].
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct TooLong {
    pub partitions: usize,
    pub longest: Duration,
    pub lag: u64,
    /// The ones that wait longest, each with its lag.
    pub named: String,
}

impl Waiting {
    /// One look at `key`: it is read at `next`, and its log goes from `low` to
    /// `high`, the first offset a reader is not given yet.
    pub(crate) fn look(&mut self, key: &Key, next: Option<i64>, low: i64, high: i64, now: Instant) {
        let from = next.map_or(low, |next| next.max(low));
        let lag = u64::try_from(high.saturating_sub(from)).unwrap_or(0);
        if lag == 0 {
            self.0.remove(key);
            return;
        }
        let first = Since { next, at: now, lag };
        let since = self.0.entry(key.clone()).or_insert(first);
        if since.next == next {
            since.lag = lag;
        } else {
            *since = first;
        }
    }

    /// `key` is read at `next`, whatever its leader answers. If that is another
    /// place than at the last look, it does not wait.
    pub(crate) fn read_on(&mut self, key: &Key, next: Option<i64>) {
        let stood_at = self.0.get(key).map(|since| since.next);
        if next.is_some() && stood_at.is_some_and(|stood_at| stood_at != next) {
            self.0.remove(key);
        }
    }

    /// Forget the partitions that `keep` does not name: they are not read any
    /// more.
    pub(crate) fn retain(&mut self, keep: impl Fn(&Key) -> bool) {
        self.0.retain(|key, _| keep(key));
    }

    /// How long the one that waits longest has waited.
    pub(crate) fn longest(&self, now: Instant) -> Duration {
        let first = self.0.values().map(|since| since.at).min();
        first.map_or(Duration::ZERO, |at| now.saturating_duration_since(at))
    }

    /// As if every wait had begun `by` earlier.
    #[cfg(test)]
    pub(crate) fn age(&mut self, by: Duration) {
        for since in self.0.values_mut() {
            since.at = since.at.checked_sub(by).unwrap();
        }
    }

    pub(crate) fn too_long(&self, now: Instant) -> Option<TooLong> {
        let waited = |since: &Since| now.saturating_duration_since(since.at);
        let mut found: Vec<(&Key, &Since)> = self
            .0
            .iter()
            .filter(|(_, since)| waited(since) >= NAMED_AFTER)
            .collect();
        found.sort_by_key(|&(key, since)| (since.at, key));
        let longest = waited(found.first()?.1);
        let named: Vec<String> = found
            .iter()
            .take(NAMED)
            .map(|((topic, partition), since)| format!("{topic}[{partition}] lag {}", since.lag))
            .collect();
        Some(TooLong {
            partitions: found.len(),
            longest,
            lag: found
                .iter()
                .fold(0, |sum, (_, since)| sum.saturating_add(since.lag)),
            named: named.join(", "),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const LOOK: Duration = Duration::from_secs(60);

    fn tp(partition: i32) -> Key {
        ("t".to_owned(), partition)
    }

    /// A partition that others keep from its turn is named after ten minutes,
    /// whether it was read before or never. One that is read slowly is not, nor
    /// is one that has nothing.
    #[test]
    fn one_that_nothing_is_read_of_is_named_and_a_slow_one_is_not() {
        let mut waiting = Waiting::default();
        let start = Instant::now();
        for look in 0..=20_u32 {
            let now = start + LOOK * look;
            let n = i64::from(look);
            waiting.look(&tp(0), Some(100), 0, 200 + n, now);
            waiting.look(&tp(1), None, 40, 90 + n, now);
            waiting.look(&tp(2), Some(n), 0, 1_000_000, now);
            waiting.look(&tp(3), Some(50), 0, 50, now);
            waiting.look(&tp(4), None, 70, 70, now);
            let found = waiting.too_long(now);
            assert_eq!(found.is_some(), look >= 10, "look {look}");
            assert_eq!(waiting.longest(now), LOOK * look);
            if look == 10 {
                let found = found.unwrap();
                assert_eq!(found.named, "t[0] lag 110, t[1] lag 60");
                assert_eq!((found.partitions, found.lag), (2, 170));
                assert_eq!(found.longest, NAMED_AFTER);
            }
        }
    }

    /// One record is enough to start over, and so is an end that was reached.
    #[test]
    fn a_partition_that_had_its_turn_starts_over() {
        let mut waiting = Waiting::default();
        let start = Instant::now();
        waiting.look(&tp(0), None, 0, 10, start);
        waiting.look(&tp(1), Some(5), 0, 10, start);
        let turn = start + NAMED_AFTER - LOOK;
        waiting.look(&tp(0), Some(1), 0, 10, turn);
        waiting.look(&tp(1), Some(5), 0, 5, turn);
        let later = start + NAMED_AFTER;
        waiting.look(&tp(0), Some(1), 0, 10, later);
        waiting.look(&tp(1), Some(5), 0, 10, later);
        assert_eq!(waiting.too_long(later), None);
        assert_eq!(waiting.longest(later), LOOK);
        assert!(waiting.too_long(turn + NAMED_AFTER).is_some());
    }

    /// A leader that answers fetches, but not the look, must not make a partition
    /// that is read look like one that waits.
    #[test]
    fn one_that_was_read_on_does_not_wait_without_an_answer() {
        let mut waiting = Waiting::default();
        let start = Instant::now();
        for partition in 0..3 {
            waiting.look(&tp(partition), Some(5), 0, 10, start);
        }
        waiting.read_on(&tp(0), Some(6));
        waiting.read_on(&tp(1), Some(5));
        waiting.read_on(&tp(2), None);
        let found = waiting.too_long(start + NAMED_AFTER).unwrap();
        assert_eq!(found.named, "t[1] lag 5, t[2] lag 5");
    }

    /// The line stays short, and names the ones that wait longest.
    #[test]
    fn a_line_names_ten_and_counts_all() {
        let mut waiting = Waiting::default();
        let start = Instant::now();
        for partition in 0..60 {
            let at = start + Duration::from_secs(u64::from(partition < 50));
            waiting.look(&tp(partition), Some(0), 0, 1, at);
        }
        let found = waiting.too_long(start + NAMED_AFTER * 2).unwrap();
        assert_eq!((found.partitions, found.lag), (60, 60));
        let named: Vec<&str> = found.named.split(", ").collect();
        assert_eq!(named.len(), NAMED);
        assert_eq!(named[0], "t[50] lag 1");
        waiting.retain(|key| key.1 != 50);
        let found = waiting.too_long(start + NAMED_AFTER * 2).unwrap();
        assert!(!found.named.contains("t[50]"), "it is not read any more");
    }
}
