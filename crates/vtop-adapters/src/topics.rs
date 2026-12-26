//! Says which Kafka topics the brokers no longer list.
//!
//! A listing of all topics leaves out a topic that was deleted, and just the
//! same one that this engine's principal may no longer describe. The read pass
//! then goes on without it, and no read fails.

use crate::open_lines::name;
use crate::patterns::{Line, Patterns};
use std::collections::{BTreeMap, HashSet};
use std::time::{Duration, Instant};

/// How long a topic is missing before a line says so. One broker can be behind
/// the others for a moment.
const GRACE: Duration = Duration::from_secs(60);

/// How long a topic that is gone is remembered, so that a line can say that it
/// is back.
const REMEMBERED: Duration = Duration::from_secs(24 * 3_600);

#[derive(Debug, Default)]
struct State {
    missing_since: Option<Instant>,
    said: bool,
}

/// What one listing showed for the first time.
#[derive(Debug, Default, PartialEq, Eq)]
struct Changes {
    /// Listed before by this process, and now missing for [`GRACE`].
    gone: Vec<String>,
    /// In the ledger, and not in the first listing of this process.
    gone_at_start: Vec<String>,
    back: Vec<String>,
}

/// The topics this engine reads or has read.
#[derive(Debug, Default)]
pub(crate) struct Topics {
    states: BTreeMap<String, State>,
    listed_before: bool,
    /// Whether any topic is there to read.
    any: Patterns,
}

impl Topics {
    /// Topics the ledger has ranges of, committed or handed back to be read
    /// again. Call before the first listing, which is held against them.
    pub(crate) fn in_the_ledger<'a>(&mut self, topics: impl Iterator<Item = &'a String>) {
        for topic in topics {
            self.states.entry(topic.clone()).or_default();
        }
    }

    /// Take in a listing: `live` are the topics to read now. Returns how many
    /// went missing under the running engine.
    pub(crate) fn listed(&mut self, live: &HashSet<&str>) -> usize {
        let now = Instant::now();
        let changes = self.take_in(live, now);
        if !changes.gone.is_empty() {
            tracing::warn!(
                topics = changes.gone.len(),
                "the brokers no longer list kafka topic(s) this engine reads: {}. They were \
                 deleted, or this engine's principal may no longer describe them. Nothing more is \
                 read of them, and what was not read yet is not in the archive. If they still \
                 exist, allow the principal to describe and read them; the engine then goes on \
                 where it was, without a restart",
                name(&changes.gone)
            );
        }
        if !changes.gone_at_start.is_empty() {
            tracing::warn!(
                topics = changes.gone_at_start.len(),
                "the ledger has ranges of kafka topic(s) that the brokers do not list: {}. \
                 They were deleted, or this engine's principal may no longer describe them. \
                 If they were deleted on purpose there is nothing to do, and \
                 topic_exclude_regex ends this line",
                name(&changes.gone_at_start)
            );
        }
        if !changes.back.is_empty() {
            tracing::info!(
                topics = changes.back.len(),
                "the brokers list kafka topic(s) again, and the engine reads them: {}",
                name(&changes.back)
            );
        }
        let none = live.is_empty();
        match self.any.next_line("", !none, none, now) {
            Some(Line::NeverMatched | Line::NoLongerMatches) => tracing::warn!(
                "no kafka topic to read: the brokers list none that topic_include_regex and \
                 topic_exclude_regex allow, so nothing is archived from kafka; the engine asks \
                 again on every pass. Check the two patterns, and that this engine's principal \
                 may describe the topics"
            ),
            Some(Line::MatchesAgain) => tracing::info!("there are kafka topics to read"),
            None => {}
        }
        if let Some(metrics) = vtop_core::telemetry::metrics() {
            let label = [vtop_core::types::SourceType::Kafka.as_str()];
            let empty = metrics.source_patterns_empty.with_label_values(&label);
            empty.set(i64::from(none));
        }
        changes.gone.len()
    }

    /// The topics that the last listing did not have, [`GRACE`] or not.
    pub(crate) fn not_listed(&self) -> Vec<String> {
        let missing = self.states.iter();
        let missing = missing.filter(|(_, state)| state.missing_since.is_some());
        missing.map(|(topic, _)| topic.clone()).collect()
    }

    fn take_in(&mut self, live: &HashSet<&str>, now: Instant) -> Changes {
        let first = !std::mem::replace(&mut self.listed_before, true);
        let mut changes = Changes::default();
        for topic in live {
            let state = self.states.entry((*topic).to_owned()).or_default();
            if state.said {
                changes.back.push((*topic).to_owned());
            }
            *state = State::default();
        }
        changes.back.sort();
        self.states.retain(|topic, state| {
            if live.contains(topic.as_str()) {
                return true;
            }
            let since = *state.missing_since.get_or_insert(now);
            let missing = now.saturating_duration_since(since);
            if !state.said && (first || missing >= GRACE) {
                state.said = true;
                let list = if first {
                    &mut changes.gone_at_start
                } else {
                    &mut changes.gone
                };
                list.push(topic.clone());
            }
            missing < REMEMBERED
        });
        changes
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn names(topics: &[&str]) -> Vec<String> {
        topics.iter().map(|topic| (*topic).to_owned()).collect()
    }

    #[test]
    fn a_topic_that_is_no_longer_listed_is_said_once() {
        let mut topics = Topics::default();
        let start = Instant::now();
        let mut at = |seconds: u64, live: &[&str]| {
            let live = live.iter().copied().collect();
            topics.take_in(&live, start + Duration::from_secs(seconds))
        };
        let none = Changes::default();
        assert_eq!(at(0, &["a", "b"]), none);
        // Missing once, from a broker that is behind.
        assert_eq!(at(2, &["a"]), none);
        assert_eq!(at(4, &["a", "b"]), none);
        assert_eq!(at(10, &["a"]), none);
        assert_eq!(at(69, &["a"]), none);
        let gone = names(&["b"]);
        assert_eq!(at(70, &["a"]), Changes { gone, ..none });
        let none = Changes::default();
        assert_eq!(at(71, &["a"]), none);
        let back = names(&["b"]);
        assert_eq!(at(80, &["a", "b"]), Changes { back, ..none });
        let none = Changes::default();
        assert_eq!(at(82, &["a", "b"]), none);
        // The time counts anew.
        assert_eq!(at(90, &["a"]), none);
        assert_eq!(at(149, &["a"]), none);
        assert_eq!(at(150, &["a"]).gone, ["b"]);
    }

    #[test]
    fn a_topic_of_the_ledger_that_is_not_there_at_the_start_is_said_at_once() {
        let mut topics = Topics::default();
        topics.in_the_ledger(names(&["old", "here"]).iter());
        let now = Instant::now();
        let changes = topics.take_in(&HashSet::from(["here", "new"]), now);
        let gone_at_start = names(&["old"]);
        let none = Changes::default();
        assert_eq!(
            changes,
            Changes {
                gone_at_start,
                ..none
            }
        );
        let later = now + GRACE * 2;
        let changes = topics.take_in(&HashSet::from(["here", "new"]), later);
        assert_eq!(changes, Changes::default(), "once");
        assert_eq!(topics.not_listed(), ["old"], "still");
        topics.take_in(&HashSet::from(["here", "old"]), later);
        assert_eq!(topics.not_listed(), ["new"], "at once");
    }

    #[test]
    fn topics_that_come_and_go_are_forgotten() {
        let mut topics = Topics::default();
        let now = Instant::now();
        topics.take_in(&HashSet::from(["a"]), now);
        topics.take_in(&HashSet::new(), now);
        topics.take_in(&HashSet::new(), now + REMEMBERED);
        assert!(topics.states.is_empty());
    }
}
