//! Kafka partitions whose next record cannot be read: a batch that is damaged
//! or cannot be decompressed, or a leader that refuses the fetch.
//!
//! The client library puts such an error on the queue that all partitions
//! share, and names no partition. Read on after it, and it may go on BEHIND the
//! damaged batch, so the pass has to end there and the next one has to begin at
//! the engine's own positions. That met the same error again, and no topic was
//! read any more. So the partitions are asked, each on a queue of its own, and
//! the one that cannot be read is left out until it can. Nothing in it is
//! skipped.

use rdkafka::error::{KafkaError, RDKafkaErrorCode};
use rdkafka::Offset;
use std::collections::BTreeMap;
use std::time::{Duration, Instant};

type Key = (String, i32);

/// How often a partition that was left out is tried again.
pub(crate) const TRY_AGAIN: Duration = Duration::from_secs(60);

/// How often the log says again that a partition is left out.
const SAY_AGAIN: Duration = Duration::from_secs(600);

/// How long after an error the next one starts a search. One that passed by
/// itself, or whose batch is not the next one yet, costs a search each time.
const SEARCH_AGAIN: Duration = Duration::from_secs(10);

/// How often a partition that says nothing is asked in one search: its leader
/// can be slow. If it is the one, the next error asks it again.
const MAX_SILENT: u32 = 5;

/// How many partitions one pass asks.
pub(crate) const MOST_AT_ONCE: usize = 100;

/// Whether an error on the consumer's queue is about one partition's data or
/// its fetch. A closed list: any other error fails the pass, as before.
pub(crate) fn is_partition_error(error: &KafkaError) -> bool {
    matches!(error, KafkaError::MessageConsumption(code) if is_of_a_partition(*code))
}

fn is_of_a_partition(code: RDKafkaErrorCode) -> bool {
    matches!(
        code,
        RDKafkaErrorCode::BadMessage
            | RDKafkaErrorCode::BadCompression
            | RDKafkaErrorCode::NotImplemented
            | RDKafkaErrorCode::InvalidMessage
            | RDKafkaErrorCode::InvalidMessageSize
            | RDKafkaErrorCode::MessageSizeTooLarge
            | RDKafkaErrorCode::UnsupportedCompressionType
            | RDKafkaErrorCode::TopicAuthorizationFailed
            | RDKafkaErrorCode::AutoOffsetReset
            | RDKafkaErrorCode::Unknown
    )
}

/// Where to ask a partition that is read from where its group stands: there, or
/// where the client begins it if the group has no offset. `Err` with what is
/// known already if the group's offset was not given. The client reports that
/// error on the queue that all partitions share.
pub(crate) fn from_the_group(answer: Result<Offset, KafkaError>) -> Result<Offset, Probe> {
    match answer {
        Ok(at @ Offset::Offset(_)) => Ok(at),
        Ok(_) => Ok(Offset::Stored),
        Err(e) if e.rdkafka_error_code().is_some_and(is_of_a_partition) => {
            Err(Probe::Unreadable(e.to_string()))
        }
        Err(_) => Err(Probe::Silent),
    }
}

/// What a partition said when it was asked alone.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Probe {
    /// A record, or that there is none.
    Readable,
    Unreadable(String),
    /// Nothing, in the time it had.
    Silent,
}

/// What a probe changed, for the log.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Change {
    None,
    /// Left out from now on, or still, with the last error that it gave, and
    /// whether it is due to be said.
    LeftOut {
        error: String,
        say: bool,
    },
    BackIn,
    /// It never answered, and is not asked again before the next error.
    NoAnswer,
}

#[derive(Debug, Clone, PartialEq)]
struct Aside {
    at: Offset,
    error: String,
    try_at: Instant,
    say_at: Instant,
}

#[derive(Debug, Clone, Copy, PartialEq)]
struct Suspect {
    try_at: Instant,
    silent: u32,
}

#[derive(Debug, Default)]
pub(crate) struct Unreadable {
    /// Assigned when an error came, and have not answered yet.
    suspects: BTreeMap<Key, Suspect>,
    search_not_before: Option<Instant>,
    aside: BTreeMap<Key, Aside>,
}

impl Unreadable {
    /// An error came that is one of these partitions'.
    pub(crate) fn suspect(&mut self, assigned: &[Key], now: Instant) {
        if self.search_not_before.is_some_and(|at| now < at) {
            return;
        }
        self.search_not_before = Some(now + SEARCH_AGAIN);
        for key in assigned {
            let new = Suspect {
                try_at: now,
                silent: 0,
            };
            self.suspects.entry(key.clone()).or_insert(new);
        }
    }

    /// Whether a pass has nothing to do here.
    pub(crate) fn is_empty(&self) -> bool {
        self.suspects.is_empty() && self.aside.is_empty()
    }

    /// Where the pass wants to read. A partition whose position has moved (a
    /// failed range below it is read again) is read there again, and one the
    /// pass does not read is no suspect.
    pub(crate) fn wanted(&mut self, desired: &BTreeMap<Key, Offset>) {
        self.aside
            .retain(|key, aside| desired.get(key).is_none_or(|at| *at == aside.at));
        self.suspects.retain(|key, _| desired.contains_key(key));
    }

    pub(crate) fn suspects(&self) -> impl Iterator<Item = &Key> {
        self.suspects.keys()
    }

    /// How long until one of the suspects is to be asked. `None` without any.
    pub(crate) fn next_search(&self, now: Instant) -> Option<Duration> {
        let next = self.suspects.values().map(|of| of.try_at).min();
        next.map(|at| at.saturating_duration_since(now))
    }

    /// The offset that a partition was left out at.
    pub(crate) fn left_out_at(&self, key: &Key) -> Option<i64> {
        match self.aside.get(key)?.at {
            Offset::Offset(at) => Some(at),
            _ => None,
        }
    }

    pub(crate) fn left_out(&self) -> impl Iterator<Item = &Key> {
        self.aside.keys()
    }

    /// The partitions to ask now, those that have waited longest first, so that
    /// each has its turn however many there are.
    pub(crate) fn to_try(&self, now: Instant) -> Vec<Key> {
        let aside = self.aside.iter().map(|(key, aside)| (aside.try_at, key));
        let suspects = self.suspects.iter().map(|(key, of)| (of.try_at, key));
        let mut due: Vec<(Instant, &Key)> = aside.chain(suspects).collect();
        due.retain(|(try_at, _)| now >= *try_at);
        due.sort();
        let due = due.into_iter().take(MOST_AT_ONCE);
        due.map(|(_, key)| key.clone()).collect()
    }

    pub(crate) fn tried(&mut self, key: &Key, at: Offset, probe: Probe, now: Instant) -> Change {
        let error = match (probe, self.aside.get(key)) {
            (Probe::Readable, _) => {
                self.suspects.remove(key);
                return match self.aside.remove(key) {
                    Some(_) => Change::BackIn,
                    None => Change::None,
                };
            }
            (Probe::Unreadable(error), _) => error,
            // It cannot be read either way, and that is said.
            (Probe::Silent, Some(aside)) => aside.error.clone(),
            (Probe::Silent, None) => {
                if let Some(suspect) = self.suspects.get_mut(key) {
                    suspect.silent += 1;
                    suspect.try_at = now + SEARCH_AGAIN;
                    if suspect.silent >= MAX_SILENT {
                        self.suspects.remove(key);
                        return Change::NoAnswer;
                    }
                }
                return Change::None;
            }
        };
        if self.suspects.remove(key).is_some() {
            // The next error is another one's.
            self.search_not_before = None;
        }
        let known = self.aside.get(key).map(|aside| aside.say_at);
        let say = known.is_none_or(|say_at| now >= say_at);
        let aside = Aside {
            at,
            error: error.clone(),
            try_at: now + TRY_AGAIN,
            say_at: known.filter(|_| !say).unwrap_or(now + SAY_AGAIN),
        };
        self.aside.insert(key.clone(), aside);
        Change::LeftOut { error, say }
    }

    pub(crate) fn leaves_out(&self, key: &Key) -> bool {
        self.aside.contains_key(key)
    }

    pub(crate) fn retain(&mut self, keep: impl Fn(&Key) -> bool) {
        self.suspects.retain(|key, _| keep(key));
        self.aside.retain(|key, _| keep(key));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key(partition: i32) -> Key {
        ("t".to_owned(), partition)
    }

    fn broken() -> Probe {
        Probe::Unreadable("Bad message format".to_owned())
    }

    fn left_out(say: bool) -> Change {
        let error = "Bad message format".to_owned();
        Change::LeftOut { error, say }
    }

    fn at(offsets: [i64; 3]) -> BTreeMap<Key, Offset> {
        let named = (0..).zip(offsets);
        named.map(|(p, at)| (key(p), Offset::Offset(at))).collect()
    }

    #[test]
    fn the_partition_that_cannot_be_read_is_found_and_left_out_until_it_can() {
        let mut bad = Unreadable::default();
        let start = Instant::now();
        assert!(bad.is_empty());
        bad.suspect(&[key(0), key(1), key(2)], start);
        bad.wanted(&at([5, 6, 7]));
        assert_eq!(bad.to_try(start), [key(0), key(1), key(2)]);
        let six = Offset::Offset(6);
        for (partition, probe, change) in [
            (0, Probe::Readable, Change::None),
            (1, broken(), left_out(true)),
            (2, Probe::Readable, Change::None),
        ] {
            assert_eq!(bad.tried(&key(partition), six, probe, start), change);
        }
        assert!(bad.leaves_out(&key(1)) && !bad.leaves_out(&key(0)));
        let left_out_at = [0, 1].map(|p| bad.left_out_at(&key(p)));
        assert_eq!(left_out_at, [None, Some(6)]);

        // Tried once a minute, said every ten. One that says nothing is no
        // better than one that gives the error.
        let mut now = start;
        for minute in 1..=20 {
            assert!(bad.to_try(now + TRY_AGAIN / 2).is_empty());
            now += TRY_AGAIN;
            assert_eq!(bad.to_try(now), [key(1)]);
            let probe = match minute % 3 {
                0 => Probe::Silent,
                _ => broken(),
            };
            let change = bad.tried(&key(1), six, probe, now);
            assert_eq!(change, left_out(minute % 10 == 0), "{minute}");
        }
        now += TRY_AGAIN;
        let change = bad.tried(&key(1), six, Probe::Readable, now);
        assert_eq!(change, Change::BackIn);
        assert!(bad.is_empty());
    }

    /// A leader that hangs, or is slow to connect to, must not pass for a
    /// partition that can be read, and must not be asked for ever.
    #[test]
    fn a_suspect_that_says_nothing_is_asked_again_a_few_times() {
        let mut bad = Unreadable::default();
        let start = Instant::now();
        bad.suspect(&[key(0), key(1)], start);
        for nth in 0..MAX_SILENT {
            let now = start + SEARCH_AGAIN * nth;
            assert_eq!(bad.next_search(now), Some(Duration::ZERO));
            assert_eq!(bad.to_try(now), [key(0), key(1)], "{nth}");
            for partition in [0, 1] {
                let change = bad.tried(&key(partition), Offset::Stored, Probe::Silent, now);
                let last = nth + 1 == MAX_SILENT;
                let expected = if last { Change::NoAnswer } else { Change::None };
                assert_eq!(change, expected);
            }
            assert!(bad.to_try(now + SEARCH_AGAIN / 2).is_empty());
            let wait = (nth + 1 < MAX_SILENT).then_some(SEARCH_AGAIN / 2);
            assert_eq!(bad.next_search(now + SEARCH_AGAIN / 2), wait);
        }
        assert!(bad.is_empty());
        let now = start + SEARCH_AGAIN * MAX_SILENT;
        bad.suspect(&[key(1)], now);
        let change = bad.tried(&key(1), Offset::Stored, broken(), now);
        assert_eq!(change, left_out(true));
    }

    #[test]
    fn a_partition_whose_group_offset_is_refused_is_one_that_cannot_be_read() {
        let refused = KafkaError::OffsetFetch(RDKafkaErrorCode::TopicAuthorizationFailed);
        let said = refused.to_string();
        let late = KafkaError::OffsetFetch(RDKafkaErrorCode::OperationTimedOut);
        for (answer, at) in [
            (Ok(Offset::Offset(7)), Ok(Offset::Offset(7))),
            (Ok(Offset::Invalid), Ok(Offset::Stored)),
            (Err(refused), Err(Probe::Unreadable(said))),
            (Err(late), Err(Probe::Silent)),
        ] {
            assert_eq!(from_the_group(answer), at);
        }
    }

    #[test]
    fn a_partition_that_is_to_be_read_from_elsewhere_is_read_there() {
        let mut bad = Unreadable::default();
        let now = Instant::now();
        bad.suspect(&[key(1)], now);
        bad.tried(&key(1), Offset::Offset(6), broken(), now);
        bad.wanted(&at([5, 6, 7]));
        assert!(bad.leaves_out(&key(1)));
        bad.wanted(&at([5, 2, 7]));
        assert!(!bad.leaves_out(&key(1)));
    }

    #[test]
    fn a_search_that_finds_nothing_is_not_repeated_at_once() {
        let mut bad = Unreadable::default();
        let now = Instant::now();
        bad.suspect(&[key(0)], now);
        bad.tried(&key(0), Offset::Stored, Probe::Readable, now);
        bad.suspect(&[key(0)], now + SEARCH_AGAIN / 2);
        assert!(bad.is_empty());
        let now = now + SEARCH_AGAIN;
        bad.suspect(&[key(0)], now);
        assert_eq!(bad.suspects().collect::<Vec<_>>(), [&key(0)]);
        // One was found, so the next error is another partition's.
        bad.tried(&key(0), Offset::Stored, broken(), now);
        bad.suspect(&[key(1)], now);
        assert_eq!(bad.suspects().collect::<Vec<_>>(), [&key(1)]);
        bad.retain(|key| key.1 != 1);
        assert!(bad.suspects().next().is_none() && bad.leaves_out(&key(0)));
    }

    #[test]
    fn with_very_many_partitions_each_has_its_turn() {
        let mut bad = Unreadable::default();
        let start = Instant::now();
        let all: Vec<Key> = (0..250).map(key).collect();
        bad.suspect(&all, start);
        // The first ones say nothing, and come due again before the last ones
        // were asked.
        let mut asked = std::collections::BTreeSet::new();
        for pass in 0..3 {
            let now = start + SEARCH_AGAIN * pass;
            let round = bad.to_try(now);
            assert!(round.len() <= MOST_AT_ONCE);
            for key in round {
                bad.tried(&key, Offset::Stored, Probe::Silent, now);
                asked.insert(key);
            }
        }
        assert_eq!(asked.len(), 250);
    }
}
