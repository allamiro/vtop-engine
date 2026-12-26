//! Kafka partitions whose reading stops at a transaction that nobody ends.
//!
//! A consumer reads committed records only, so it gets nothing from the first
//! record of an open transaction on, whoever wrote it. The broker names that
//! offset as the end of the log, so the partition looked like one that is read
//! to its end. A producer that hangs, or a transaction that the broker lost
//! track of, can hold a partition so for as long as the topic's retention.

use std::collections::{HashMap, HashSet};
use std::time::{Duration, Instant};

type Key = (String, i32);

/// How long a partition has to give nothing before it is looked at, and how
/// often that is done.
const LOOK_EVERY: Duration = Duration::from_secs(300);

/// For how long a transaction must have been seen open to be said and counted.
/// A broker ends one after 15 minutes at the latest, unless
/// `transaction.max.timeout.ms` was raised, so an older one is not a producer
/// that commits seldom.
const HELD_FROM: Duration = Duration::from_secs(1200);

/// How often the log names the same one again.
const SAY_AGAIN: Duration = Duration::from_secs(1800);

/// A partition with an open transaction.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Open {
    pub(crate) key: Key,
    /// Nothing is read from here on. The first offset of the transaction, or
    /// the start of the log once retention has removed that.
    pub(crate) first: i64,
    /// The start of the log, if a broker named it.
    pub(crate) low: Option<i64>,
    /// The end of the log, open transactions included.
    pub(crate) end: i64,
}

#[derive(Debug)]
struct Seen {
    first: i64,
    since: Instant,
    said: Option<Instant>,
}

/// What a look showed, for the log.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct Looked {
    /// Open since an earlier look, with whether it is due to be said, and for
    /// how long it has been seen.
    pub(crate) held: Vec<(Open, bool, Duration)>,
    /// Was said, and has ended.
    pub(crate) ended: Vec<Key>,
}

#[derive(Debug)]
pub(crate) struct OpenTransactions {
    every: Duration,
    held_from: Duration,
    last_look: Option<Instant>,
    /// Since when each partition that is read has given nothing. Not the idle
    /// runs of the stall check: those start over with each assignment, and one
    /// topic with a record that is too long has a new one made in every pass.
    quiet_since: HashMap<Key, Instant>,
    seen: HashMap<Key, Seen>,
}

impl Default for OpenTransactions {
    fn default() -> Self {
        Self {
            every: LOOK_EVERY,
            held_from: HELD_FROM,
            last_look: None,
            quiet_since: HashMap::new(),
            seen: HashMap::new(),
        }
    }
}

impl OpenTransactions {
    /// A pass has read `assigned`, and `gave` says which of them gave a record.
    pub(crate) fn passed(&mut self, assigned: &[Key], gave: impl Fn(&Key) -> bool, now: Instant) {
        for key in assigned {
            if gave(key) || !self.quiet_since.contains_key(key) {
                self.quiet_since.insert(key.clone(), now);
            }
        }
        if self.quiet_since.len() > assigned.len() {
            let read: HashSet<&Key> = assigned.iter().collect();
            self.quiet_since.retain(|key, _| read.contains(key));
        }
    }

    /// The partitions that the last pass read, sorted.
    pub(crate) fn read(&self) -> Vec<Key> {
        let mut keys: Vec<Key> = self.quiet_since.keys().cloned().collect();
        keys.sort();
        keys
    }

    /// The partitions to look at now, sorted: those that have given nothing
    /// since the last look, and those that a transaction was open in then. None
    /// if no look is due.
    pub(crate) fn due(&self, now: Instant) -> Vec<Key> {
        let long = |at: Instant| now.saturating_duration_since(at) >= self.every;
        if !self.last_look.is_none_or(long) {
            return Vec::new();
        }
        let mut keys = self.read();
        keys.retain(|key| self.seen.contains_key(key) || long(self.quiet_since[key]));
        keys
    }

    pub(crate) fn look_every(&mut self, every: Duration) {
        (self.every, self.held_from) = (every, every);
    }

    /// `asked`: the partitions whose two ends are known. One that is not among
    /// them is as it was.
    pub(crate) fn looked(&mut self, asked: &[Key], open: Vec<Open>, now: Instant) -> Looked {
        self.last_look = Some(now);
        let mut looked = Looked::default();
        for key in asked {
            if open.iter().all(|o| o.key != *key) {
                let was = self.seen.remove(key);
                if was.is_some_and(|seen| seen.said.is_some()) {
                    looked.ended.push(key.clone());
                }
            }
        }
        for open in open {
            let new = || Seen {
                first: open.first,
                since: now,
                said: None,
            };
            let quiet = self.quiet_since.get(&open.key).copied();
            let seen = self.seen.entry(open.key.clone()).or_insert_with(new);
            if seen.first != open.first {
                // The same one only if retention has removed its start: the
                // offset is the start of the log then, and nothing was given.
                // Any other is a new one, also if nothing was given: a consumer
                // is not given the records of one that was aborted.
                let gave = quiet.is_some_and(|since| since > seen.since);
                let another = match open.low {
                    _ if gave => true,
                    Some(low) => open.first > low,
                    // It cannot be told. As it was, until it can be.
                    None => continue,
                };
                if another {
                    if seen.said.is_some() {
                        looked.ended.push(open.key.clone());
                    }
                    *seen = new();
                } else {
                    seen.first = open.first;
                }
            }
            let age = now.saturating_duration_since(seen.since);
            if age < self.held_from {
                continue;
            }
            let lately = |at: Instant| now.saturating_duration_since(at) < SAY_AGAIN;
            let say = !seen.said.is_some_and(lately);
            if say {
                seen.said = Some(now);
            }
            looked.held.push((open, say, age));
        }
        looked
    }

    /// Of a topic that is gone or was created again, nothing is known.
    pub(crate) fn forget(&mut self, keep: impl Fn(&Key) -> bool) {
        self.seen.retain(|key, _| keep(key));
        self.quiet_since.retain(|key, _| keep(key));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key(partition: i32) -> Key {
        ("t".to_owned(), partition)
    }

    fn open(partition: i32, first: i64) -> Open {
        Open {
            key: key(partition),
            first,
            low: Some(0),
            end: 100,
        }
    }

    /// Looks at `start` plus each of `minutes`, partition 0 having an open
    /// transaction from the offset that is named with it, if any, and having
    /// given a record right before if so said. Gives for each look what was
    /// held (whether it was said, and for how many minutes) and what has ended.
    fn looks(minutes: &[(u64, Option<i64>, bool)]) -> Vec<(Vec<(bool, u64)>, usize)> {
        looks_from(minutes, |_| Some(0))
    }

    /// The same, with the start of the log at each offset.
    fn looks_from(
        minutes: &[(u64, Option<i64>, bool)],
        low: impl Fn(i64) -> Option<i64>,
    ) -> Vec<(Vec<(bool, u64)>, usize)> {
        let mut look = OpenTransactions::default();
        let start = Instant::now();
        let at = |minutes: u64| start + Duration::from_secs(60 * minutes);
        look.passed(&[key(0)], |_| false, start);
        let mut found = Vec::new();
        for &(minute, first, gave) in minutes {
            look.passed(&[key(0)], |_| gave, at(minute));
            let first = first.map(|first| Open {
                low: low(first),
                ..open(0, first)
            });
            let first: Vec<Open> = first.into_iter().collect();
            let looked = look.looked(&[key(0)], first, at(minute));
            let held = looked.held.iter();
            let held = held.map(|(_, say, age)| (*say, age.as_secs() / 60));
            found.push((held.collect(), looked.ended.len()));
        }
        found
    }

    #[test]
    fn a_transaction_is_said_once_it_is_older_than_a_broker_lets_them_become() {
        // Said once, and again after half an hour. Reported at each look.
        let minutes: Vec<_> = (1..=12).map(|nth| (5 * nth, Some(7), false)).collect();
        let found = looks(&minutes);
        assert!(found[..4].iter().all(|f| *f == (vec![], 0)), "{found:?}");
        let held: Vec<(bool, u64)> = found[4..].iter().map(|f| f.0[0]).collect();
        let said = |minutes| (minutes == 20 || minutes == 50, minutes);
        assert_eq!(held, [20, 25, 30, 35, 40, 45, 50, 55].map(said));

        // One that ends is told of if it was said.
        let mut ends = minutes[..5].to_vec();
        ends.push((30, None, true));
        assert_eq!(looks(&ends).pop(), Some((vec![], 1)));
        ends.remove(4);
        assert_eq!(looks(&ends).pop(), Some((vec![], 0)));
    }

    #[test]
    fn transactions_one_after_the_other_are_not_one_long_one() {
        // Committed every ten minutes, so a record comes before each new one.
        let minutes: Vec<_> = (1..=40)
            .map(|nth: u32| (5 * u64::from(nth), Some(i64::from(nth / 2)), nth % 2 == 0))
            .collect();
        for found in looks(&minutes) {
            assert_eq!(found, (vec![], 0));
        }
    }

    #[test]
    fn the_next_one_is_said_too_and_the_one_before_has_ended() {
        let mut minutes: Vec<_> = (1..=5).map(|nth| (5 * nth, Some(7), false)).collect();
        minutes.push((30, Some(50), true));
        minutes.extend((7..=10).map(|nth| (5 * nth, Some(50), false)));
        let found = looks(&minutes);
        assert_eq!(found[4], (vec![(true, 20)], 0));
        assert_eq!(found[5], (vec![], 1));
        assert_eq!(found[9], (vec![(true, 20)], 0), "within half an hour");
    }

    #[test]
    fn a_new_one_that_is_seen_before_the_records_in_front_of_it_is_new() {
        let mut minutes: Vec<_> = (1..=3).map(|nth| (5 * nth, Some(7), false)).collect();
        minutes.push((20, Some(50), false));
        minutes.push((25, Some(50), true));
        minutes.extend((6..=8).map(|nth| (5 * nth, Some(50), false)));
        let found = looks(&minutes);
        assert!(found[..7].iter().all(|f| *f == (vec![], 0)), "{found:?}");
        assert_eq!(found[7], (vec![(true, 20)], 0), "since minute 20");
    }

    #[test]
    fn retention_that_removes_its_start_does_not_make_it_young_again() {
        let minutes: Vec<_> = (1..=5)
            .map(|nth: u32| (5 * u64::from(nth), Some(7 + i64::from(nth)), false))
            .collect();
        let removed = looks_from(&minutes, Some);
        assert_eq!(removed[4], (vec![(true, 20)], 0));
    }

    #[test]
    fn a_log_start_that_no_broker_named_matters_only_if_the_offset_moved() {
        let mut minutes: Vec<_> = (1..=5).map(|nth| (5 * nth, Some(7), false)).collect();
        let found = looks_from(&minutes, |_| None);
        assert_eq!(found[4], (vec![(true, 20)], 0), "the same one");

        // Not said while it is not known which one it is. Then it is the same
        // one, which retention has cut, or a new one.
        minutes.push((30, Some(9), false));
        minutes.push((35, Some(12), false));
        for (low, held, ended) in [(12, vec![(false, 30)], 0), (0, vec![], 1)] {
            let known = |first| (first != 9).then_some(low);
            let found = looks_from(&minutes, known);
            assert_eq!(found[5], (vec![], 0), "not known");
            assert_eq!(found[6], (held, ended), "log starts at {low}");
        }
    }

    #[test]
    fn transactions_that_are_aborted_one_after_the_other_are_not_one_long_one() {
        // Nothing is given of them, and the start of the log stays, or moves
        // too but not up to the one that is open.
        let minutes: Vec<_> = (1..=40)
            .map(|nth: u32| (5 * u64::from(nth), Some(7 + i64::from(nth / 2)), false))
            .collect();
        for behind in [1, 5] {
            for found in looks_from(&minutes, |first| Some(first - behind)) {
                assert_eq!(found, (vec![], 0), "log starts {behind} before");
            }
        }

        // One of them that stays is said, from when it was first seen.
        let mut stays = minutes[..4].to_vec();
        stays.extend((5..=9).map(|nth| (5 * nth, Some(50), false)));
        let found = looks(&stays);
        assert!(found[..8].iter().all(|f| *f == (vec![], 0)), "{found:?}");
        assert_eq!(found[8], (vec![(true, 20)], 0), "since minute 25");
    }

    #[test]
    fn a_partition_is_due_once_it_was_quiet_however_often_it_is_assigned_anew() {
        let mut look = OpenTransactions::default();
        let start = Instant::now();
        let both = [key(0), key(1)];
        for second in 0..300 {
            let now = start + Duration::from_secs(second);
            assert!(look.due(now).is_empty(), "after {second} s");
            look.passed(&both, |key| key.1 == 1, now);
        }
        let now = start + LOOK_EVERY;
        assert_eq!(look.due(now), [key(0)]);
        // Not again at once, and then also one that was held up and gives again.
        look.looked(&[key(0)], vec![open(0, 7)], now);
        look.passed(&both, |_| true, now);
        assert!(look.due(now + LOOK_EVERY / 2).is_empty());
        look.passed(&both, |_| true, now + LOOK_EVERY);
        assert_eq!(look.due(now + LOOK_EVERY), [key(0)]);
        // No answer says nothing. Not read any more, it is not looked at.
        assert_eq!(look.looked(&[], vec![], now), Looked::default());
        look.passed(&both[1..], |_| true, now);
        assert_eq!(look.read(), [key(1)]);
        assert!(look.due(now + LOOK_EVERY * 2).iter().all(|k| *k == key(1)));
        look.forget(|key| key.0 != "t");
        assert!(look.read().is_empty() && look.seen.is_empty());
    }
}
