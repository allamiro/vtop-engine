//! Until when the holder of a lease may serve, by its own clocks (#727).
//!
//! The lease agent renews the lease and steps down when it cannot. That helps
//! only while the agent runs. If it stands still, or its request hangs, the
//! leader would go on serving past the point from which a rival may hold the
//! range. So the leader compares the deadline itself, each time it is asked.
//!
//! Passing the deadline is not a demotion: nothing is recorded, the leader only
//! refuses. If the renewal still lands, metadata has given the epoch to nobody
//! else, and the leader goes on at the same epoch.
//!
//! Kept beside the lease view and not in it. An append holds the view through
//! its fsync, and a renewal must not wait for the disk.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};
use vtop_meta::lease_skew_bound_ms;

/// One moment, on both clocks of this machine. The monotonic one is right when
/// the wall clock is set, the wall clock when the machine was suspended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Moment {
    pub monotonic: Instant,
    pub wall_ms: i64,
}

impl Moment {
    pub fn now() -> Self {
        Self {
            monotonic: Instant::now(),
            wall_ms: std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|since| i64::try_from(since.as_millis()).unwrap_or(i64::MAX))
                .unwrap_or(0),
        }
    }
}

/// Where a lease view reads the time. A test gives it a clock of its own.
#[derive(Clone, Default)]
pub struct LeaseClock(Option<Arc<dyn Fn() -> Moment + Send + Sync>>);

impl LeaseClock {
    pub fn from_fn(now: impl Fn() -> Moment + Send + Sync + 'static) -> Self {
        Self(Some(Arc::new(now)))
    }

    pub fn now(&self) -> Moment {
        self.0.as_ref().map_or_else(Moment::now, |now| now())
    }
}

impl std::fmt::Debug for LeaseClock {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self.0 {
            None => "LeaseClock(system)",
            Some(_) => "LeaseClock(given)",
        })
    }
}

/// How long an epoch may be served.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LeaseTerm {
    /// An operator's grant, or an epoch from the config.
    NeverLapses,
    /// Until the lease runs out, as metadata granted or renewed it.
    Until(LeaseExpiry),
}

/// When a lease runs out, as its holder counts it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LeaseExpiry {
    at: Moment,
    margin: Duration,
}

impl LeaseExpiry {
    /// `requested` is the moment the request that was granted was MADE, before
    /// it was sent. Metadata counts from the time in the request. Counted from
    /// the answer, an answer that is read late would open a leader whose lease
    /// has long been given to another node.
    pub fn of_request(requested: Moment, lease: Duration) -> Self {
        let lease_ms = u64::try_from(lease.as_millis()).unwrap_or(u64::MAX);
        Self {
            at: Moment {
                // A term the clock cannot hold counts as passed, the safe side.
                monotonic: requested
                    .monotonic
                    .checked_add(lease)
                    .unwrap_or(requested.monotonic),
                wall_ms: requested.wall_ms.saturating_add_unsigned(lease_ms),
            },
            // Metadata refuses a request whose clock is further off than the
            // bound. A holder that far behind and a rival that far ahead
            // shorten the lease by twice that.
            margin: Duration::from_millis(lease_skew_bound_ms(lease_ms).saturating_mul(2)),
        }
    }

    /// Whether the lease has run out at `now`, on either clock.
    pub fn passed(&self, now: Moment) -> bool {
        now.monotonic >= self.at.monotonic || now.wall_ms >= self.at.wall_ms
    }

    fn standing(&self, now: Moment) -> LeaseStanding {
        let margin_ms = i64::try_from(self.margin.as_millis()).unwrap_or(i64::MAX);
        // Each clock by itself, the one that is further on counts.
        let monotonic = |ahead: Duration, behind: Duration| {
            now.monotonic
                .checked_add(ahead)
                .zip(self.at.monotonic.checked_add(behind))
                .is_some_and(|(now, limit)| now >= limit)
        };
        let wall = |ahead: i64, behind: i64| {
            now.wall_ms.saturating_add(ahead) >= self.at.wall_ms.saturating_add(behind)
        };
        if monotonic(Duration::ZERO, self.margin) || wall(0, margin_ms) {
            LeaseStanding::Over
        } else if monotonic(self.margin, Duration::ZERO) || wall(margin_ms, 0) {
            LeaseStanding::Paused
        } else {
            LeaseStanding::InTime
        }
    }
}

/// Where the holder of an epoch stands against its deadline.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LeaseStanding {
    InTime,
    /// Nobody has said yet how long the epoch may be served: the lease was
    /// read, as after a restart before the node had led, and not renewed by this
    /// process.
    NotKnownYet,
    /// The lease was not renewed in time. A renewal can still land.
    Paused,
    /// Past the point where a renewal that is still under way would have
    /// landed.
    Over,
}

/// The term of the newest epoch a view was told about. Shared by every clone of
/// the view.
#[derive(Clone, Debug)]
pub(crate) struct LeaseTerms {
    /// What holds for an epoch nobody gave a term: the config's never lapses,
    /// and a view that takes its authority from a lease does not know yet.
    untold: LeaseStanding,
    told: Arc<Mutex<Option<(u64, LeaseTerm)>>>,
    clock: LeaseClock,
    refused: Arc<AtomicU64>,
}

impl LeaseTerms {
    pub(crate) fn of_the_config() -> Self {
        Self::new(LeaseStanding::InTime)
    }

    pub(crate) fn of_a_lease() -> Self {
        Self::new(LeaseStanding::NotKnownYet)
    }

    fn new(untold: LeaseStanding) -> Self {
        Self {
            untold,
            told: Arc::default(),
            clock: LeaseClock::default(),
            refused: Arc::default(),
        }
    }

    pub(crate) fn on(mut self, clock: LeaseClock) -> Self {
        self.clock = clock;
        self
    }

    /// Replaces the term as a whole. Never the later of old and new: after the
    /// wall clock was set back, the old value is the later one and wrong.
    pub(crate) fn tell(&self, epoch: u64, term: LeaseTerm) {
        let mut told = self.told.lock().unwrap_or_else(PoisonError::into_inner);
        if told.is_none_or(|(known, _)| epoch >= known) {
            *told = Some((epoch, term));
        }
    }

    pub(crate) fn standing(&self, epoch: u64) -> LeaseStanding {
        let told = *self.told.lock().unwrap_or_else(PoisonError::into_inner);
        match told {
            Some((known, LeaseTerm::NeverLapses)) if known == epoch => LeaseStanding::InTime,
            Some((known, LeaseTerm::Until(expiry))) if known == epoch => {
                expiry.standing(self.clock.now())
            }
            _ => self.untold,
        }
    }

    /// Whether the lease of `epoch` runs out if nobody renews it.
    pub(crate) fn lapses(&self, epoch: u64) -> bool {
        let told = *self.told.lock().unwrap_or_else(PoisonError::into_inner);
        match told.filter(|(known, _)| *known == epoch) {
            Some((_, term)) => term != LeaseTerm::NeverLapses,
            None => self.untold != LeaseStanding::InTime,
        }
    }

    pub(crate) fn count_refused(&self) {
        self.refused.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn refused(&self) -> u64 {
        self.refused.load(Ordering::Relaxed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const LEASE: Duration = Duration::from_secs(15);

    fn start() -> Moment {
        Moment {
            monotonic: Instant::now() + Duration::from_secs(86_400),
            wall_ms: 1_700_000_000_000,
        }
    }

    /// `monotonic` and `wall` milliseconds after `start`; either can go back.
    fn after(start: Moment, monotonic: i64, wall: i64) -> Moment {
        let by = Duration::from_millis(monotonic.unsigned_abs());
        Moment {
            monotonic: if monotonic < 0 {
                start.monotonic - by
            } else {
                start.monotonic + by
            },
            wall_ms: start.wall_ms + wall,
        }
    }

    /// A view's terms and the clock they are read by.
    fn terms(terms: LeaseTerms, start: Moment) -> (LeaseTerms, Arc<Mutex<Moment>>) {
        let now = Arc::new(Mutex::new(start));
        let read = Arc::clone(&now);
        let clock = LeaseClock::from_fn(move || *read.lock().unwrap());
        (terms.on(clock), now)
    }

    #[test]
    fn the_leader_stops_twice_the_clock_bound_before_the_lease_runs_out() {
        let start = start();
        let expiry = LeaseExpiry::of_request(start, LEASE);
        for (at, standing, passed) in [
            (0, LeaseStanding::InTime, false),
            (12_999, LeaseStanding::InTime, false),
            (13_000, LeaseStanding::Paused, false),
            (14_999, LeaseStanding::Paused, false),
            (15_000, LeaseStanding::Paused, true),
            (16_999, LeaseStanding::Paused, true),
            (17_000, LeaseStanding::Over, true),
        ] {
            let now = after(start, at, at);
            assert_eq!(expiry.standing(now), standing, "{at} ms");
            assert_eq!(expiry.passed(now), passed, "{at} ms");
        }
    }

    #[test]
    fn either_clock_alone_is_enough() {
        let start = start();
        let expiry = LeaseExpiry::of_request(start, LEASE);
        let hour = 3_600_000;
        for (monotonic, wall, standing) in [
            // The wall clock was set back by an hour.
            (12_999, 12_999 - hour, LeaseStanding::InTime),
            (13_000, 13_000 - hour, LeaseStanding::Paused),
            (17_000, 17_000 - hour, LeaseStanding::Over),
            // The machine was suspended: the monotonic clock stood still.
            (1, 13_000, LeaseStanding::Paused),
            (1, hour, LeaseStanding::Over),
        ] {
            let now = after(start, monotonic, wall);
            assert_eq!(expiry.standing(now), standing, "{monotonic} ms, {wall} ms");
            assert_eq!(
                expiry.passed(now),
                standing == LeaseStanding::Over,
                "{monotonic} ms, {wall} ms"
            );
        }
    }

    #[test]
    fn a_term_holds_for_its_own_epoch() {
        let start = start();
        let (leased, now) = terms(LeaseTerms::of_a_lease(), start);
        assert_eq!(leased.standing(4), LeaseStanding::NotKnownYet);
        leased.tell(4, LeaseTerm::Until(LeaseExpiry::of_request(start, LEASE)));
        assert_eq!(leased.standing(4), LeaseStanding::InTime);
        assert_eq!(leased.standing(5), LeaseStanding::NotKnownYet);
        assert!(leased.lapses(4));
        // An older one that comes late changes nothing.
        leased.tell(3, LeaseTerm::NeverLapses);
        assert_eq!(leased.standing(3), LeaseStanding::NotKnownYet);
        *now.lock().unwrap() = after(start, 13_000, 13_000);
        assert_eq!(leased.standing(4), LeaseStanding::Paused);
        leased.tell(5, LeaseTerm::NeverLapses);
        assert_eq!(leased.standing(5), LeaseStanding::InTime);
        assert!(!leased.lapses(5));
        assert_eq!(leased.standing(4), LeaseStanding::NotKnownYet);

        let (config, _) = terms(LeaseTerms::of_the_config(), start);
        assert_eq!(config.standing(1), LeaseStanding::InTime);
        assert!(!config.lapses(1));
    }

    #[test]
    fn a_new_term_replaces_both_clocks_also_with_an_earlier_time() {
        let start = start();
        let (leased, now) = terms(LeaseTerms::of_a_lease(), start);
        leased.tell(4, LeaseTerm::Until(LeaseExpiry::of_request(start, LEASE)));
        // The wall clock is set back by an hour, then the lease is renewed.
        let hour = 3_600_000;
        let renewed = after(start, 5_000, 5_000 - hour);
        *now.lock().unwrap() = renewed;
        leased.tell(4, LeaseTerm::Until(LeaseExpiry::of_request(renewed, LEASE)));
        // The machine is suspended. Only the wall clock sees it, and only if
        // the value from before the renewal is gone.
        *now.lock().unwrap() = after(start, 5_001, 18_000 - hour);
        assert_eq!(leased.standing(4), LeaseStanding::Paused);
    }
}
