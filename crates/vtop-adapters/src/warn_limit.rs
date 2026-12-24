//! A rate limit for warnings about a condition that lasts.

use std::collections::HashMap;
#[cfg(feature = "kafka")]
use std::collections::HashSet;
use std::time::{Duration, Instant};

/// How often one warning repeats for one subject while its condition lasts
/// (#675 follow-up): a condition asked about on every pass would otherwise log
/// on every pass.
pub const WARN_EVERY: Duration = Duration::from_secs(60);

/// Rate limit for warnings about a condition that persists across passes.
#[derive(Debug, Default)]
pub struct WarnLimiter {
    /// Per subject: when it was last logged, and how many were held back since.
    pub(crate) last: HashMap<String, (Instant, u64)>,
}

impl WarnLimiter {
    /// Whether no subject was logged lately.
    pub fn is_empty(&self) -> bool {
        self.last.is_empty()
    }

    /// Drop the subjects `keep` does not name: their condition is over, or
    /// they are gone. The next warning about one is logged at once.
    pub fn retain(&mut self, keep: impl Fn(&str) -> bool) {
        self.last.retain(|subject, _| keep(subject));
    }

    /// Drop subjects of topics no longer `live`. A subject is `kind`,
    /// `kind:topic` or `kind:topic:partition`; Kafka topic names cannot
    /// contain ':'. Subjects without a topic are kept.
    #[cfg(feature = "kafka")]
    pub(crate) fn retain_topics(&mut self, live: &HashSet<&str>) {
        self.retain(|subject| {
            subject
                .split(':')
                .nth(1)
                .is_none_or(|topic| live.contains(topic))
        });
    }

    /// `Some(held back since the last one)` when `subject` may be logged now.
    pub fn allow(&mut self, subject: &str, now: Instant) -> Option<u64> {
        match self.last.get_mut(subject) {
            Some((at, held)) if now.saturating_duration_since(*at) < WARN_EVERY => {
                *held += 1;
                None
            }
            Some((at, held)) => {
                let suppressed = *held;
                *at = now;
                *held = 0;
                Some(suppressed)
            }
            None => {
                self.last.insert(subject.to_string(), (now, 0));
                Some(0)
            }
        }
    }
}

/// What [`WarnLimiter::allow_some`] says of one subject.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Said {
    /// Log it; this many were held back since the last one.
    Now(u64),
    /// It may be logged, and others are this time.
    Crowded,
    /// It was logged lately.
    Lately,
}

impl WarnLimiter {
    /// [`Self::allow`] for all of `subjects`, of which at most `most` are
    /// logged. The ones left out go first next time, so with more than `most`
    /// each is logged in its turn.
    pub fn allow_some(&mut self, subjects: &[&str], most: usize, now: Instant) -> Vec<Said> {
        let mut said = vec![Said::Lately; subjects.len()];
        let mut allowed: Vec<(u64, usize)> = Vec::new();
        for (at, subject) in subjects.iter().enumerate() {
            allowed.extend(self.allow(subject, now).map(|held| (held, at)));
        }
        // Held back longest first. In one pass, that is a count of passes.
        allowed.sort_by_key(|&(held, _)| std::cmp::Reverse(held));
        for (n, (held, at)) in allowed.into_iter().enumerate() {
            said[at] = if n < most {
                Said::Now(held)
            } else {
                if let Some((_, held_back)) = self.last.get_mut(subjects[at]) {
                    *held_back = held + 1;
                }
                Said::Crowded
            };
        }
        said
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// With more subjects than are logged at a time, each has its turn.
    #[test]
    fn those_left_out_of_a_crowd_are_logged_first_the_next_time() {
        let names: Vec<String> = (0..5).map(|n| format!("s{n}")).collect();
        let subjects: Vec<&str> = names.iter().map(String::as_str).collect();
        let mut limiter = WarnLimiter::default();
        let t0 = Instant::now();
        let mut logged = |now| -> Vec<usize> {
            let said = limiter.allow_some(&subjects, 2, now);
            let logged = |&at: &usize| matches!(said[at], Said::Now(_));
            (0..subjects.len()).filter(logged).collect()
        };
        assert_eq!(logged(t0), [0, 1]);
        assert_eq!(logged(t0 + WARN_EVERY / 2), [0; 0], "once a minute");
        assert_eq!(logged(t0 + WARN_EVERY), [2, 3]);
        assert_eq!(logged(t0 + WARN_EVERY * 2), [0, 4]);
        assert_eq!(logged(t0 + WARN_EVERY * 3), [1, 2]);
    }

    /// #675 follow-up: a repeated warning is held back for `WARN_EVERY`, and
    /// the next one says how many were held back.
    #[test]
    fn a_repeated_warning_is_rate_limited_and_counts_what_it_held_back() {
        const PASS: Duration = Duration::from_millis(250);
        let mut limiter = WarnLimiter::default();
        let t0 = Instant::now();
        assert_eq!(limiter.allow("a", t0), Some(0));
        assert_eq!(limiter.allow("a", t0 + PASS), None);
        assert_eq!(limiter.allow("a", t0 + PASS * 2), None);
        assert_eq!(limiter.allow("b", t0 + PASS), Some(0), "per subject");
        assert_eq!(limiter.allow("a", t0 + WARN_EVERY), Some(2));

        limiter.retain(|subject| subject == "b");
        let later = t0 + WARN_EVERY + PASS;
        assert_eq!(limiter.allow("a", later), Some(0), "its condition was over");
    }
}
