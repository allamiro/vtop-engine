//! Up to which offset a follower confirmed the records of this leader, and
//! whether it still holds them.
//!
//! A replica stores a record before it confirms it, so one that holds less than
//! it confirmed under the same grant has lost records: its disk went back to an
//! older copy, or was replaced. Nothing on that disk says so. This leader
//! remembers it, and metadata does once a lease renewal has carried the
//! position there ([`crate::LocalBroker::confirmed_positions`]).
//!
//! # Before the leader sends the lost records again
//!
//! A replica that got them back in part looks like one that is merely slow. So
//! the position goes to metadata first, and the records after that. Otherwise,
//! if this leader failed in between, nothing would say that this replica once
//! had more than it has.
//!
//! That wait needs metadata. It is only for a leader whose renewals carry
//! positions: with them off, as below the feature level, the records are sent at
//! once, as they always were. While metadata does not answer, the replica stays
//! out. The leader has no lease for long then, and the replicas that did not go
//! back are a majority or the writes wait, as with any replica that is down.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Mutex, PoisonError};

#[derive(Debug, Default)]
pub(super) struct Confirmed {
    state: Mutex<State>,
    /// Apart from the rest, for the metrics endpoint.
    behind: AtomicBool,
}

#[derive(Clone, Copy, Debug, Default)]
struct State {
    /// The grant under which the follower confirmed. What it confirmed under an
    /// earlier one is not repeated: another node may have led in between.
    epoch: u64,
    offset: u64,
    /// The position that metadata took from this leader under that grant. `None`
    /// while the renewals carry none.
    recorded: Option<u64>,
}

impl State {
    fn of(&mut self, epoch: u64) -> Option<&mut Self> {
        if epoch > self.epoch {
            *self = Self {
                epoch,
                ..Self::default()
            };
        }
        (epoch == self.epoch).then_some(self)
    }
}

/// A follower that holds less than it confirmed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct WentBack {
    pub(super) confirmed: u64,
    /// Not noticed before.
    pub(super) is_new: bool,
    /// Metadata has to know before the follower is sent anything.
    pub(super) waits: bool,
}

impl Confirmed {
    fn state(&self) -> std::sync::MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The follower stored this leader's records up to `offset`, sent to it
    /// under `epoch`. It is no longer behind once it has all of them again.
    pub(super) fn confirm(&self, epoch: u64, offset: u64) {
        let mut state = self.state();
        let before = state.epoch;
        let Some(state) = state.of(epoch) else {
            return;
        };
        if before != epoch || offset >= state.offset {
            self.behind.store(false, Ordering::SeqCst);
        }
        state.offset = state.offset.max(offset);
    }

    /// What the follower confirmed under `epoch`, for a report to metadata. 0 if
    /// nothing. From here on a follower that went back waits for that report.
    pub(super) fn to_report(&self, epoch: u64) -> u64 {
        let mut state = self.state();
        let Some(state) = state.of(epoch) else {
            return 0;
        };
        state.recorded.get_or_insert(0);
        state.offset
    }

    /// Metadata took `offset` as this follower's position. `None`: it takes no
    /// positions, so nothing waits for it.
    pub(super) fn recorded(&self, epoch: u64, offset: Option<u64>) {
        if let Some(state) = self.state().of(epoch) {
            state.recorded = offset.map(|offset| offset.max(state.recorded.unwrap_or(0)));
        }
    }

    /// The follower says that it `holds` the records up to there. `epoch` is the
    /// one it was fenced at; `None` on a plaintext plane, which has one leader
    /// only. `mark` is the newest one that this leader published. A position
    /// above it is not reported, since no record there was acknowledged.
    pub(super) fn holds(&self, epoch: Option<u64>, holds: u64, mark: u64) -> Option<WentBack> {
        let state = *self.state();
        if epoch.is_some_and(|epoch| epoch != state.epoch) || holds >= state.offset {
            return None;
        }
        Some(WentBack {
            confirmed: state.offset,
            is_new: !self.behind.swap(true, Ordering::SeqCst),
            waits: state
                .recorded
                .is_some_and(|recorded| recorded < state.offset.min(mark)),
        })
    }

    pub(super) fn is_behind(&self) -> bool {
        self.behind.load(Ordering::SeqCst)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn went_back(confirmed: u64, is_new: bool, waits: bool) -> Option<WentBack> {
        Some(WentBack {
            confirmed,
            is_new,
            waits,
        })
    }

    #[test]
    fn a_follower_that_holds_less_than_it_confirmed_went_back() {
        let confirmed = Confirmed::default();
        confirmed.confirm(3, 10);
        confirmed.confirm(3, 7);
        assert_eq!(confirmed.holds(Some(3), 10, 10), None);
        assert!(!confirmed.is_behind());
        // Seen twice, said once.
        assert_eq!(confirmed.holds(Some(3), 9, 10), went_back(10, true, false));
        assert_eq!(confirmed.holds(Some(3), 9, 10), went_back(10, false, false));
        // It is behind until it has all of it again.
        confirmed.confirm(3, 9);
        assert!(confirmed.is_behind());
        assert_eq!(confirmed.to_report(3), 10);
        confirmed.confirm(3, 10);
        assert!(!confirmed.is_behind());
    }

    #[test]
    fn a_confirmation_counts_for_its_own_grant_only() {
        let confirmed = Confirmed::default();
        confirmed.confirm(3, 10);
        assert_eq!(confirmed.to_report(4), 0);
        // Another node may have led at 4 and cut that log.
        assert_eq!(confirmed.holds(Some(4), 5, 10), None);
        confirmed.confirm(3, 12);
        assert_eq!(confirmed.to_report(4), 0);
        assert_eq!(confirmed.to_report(3), 0);
        confirmed.confirm(4, 6);
        assert_eq!(confirmed.to_report(4), 6);
        // A session fenced at 3 says nothing about what was confirmed at 4.
        assert_eq!(confirmed.holds(Some(3), 5, 10), None);
    }

    #[test]
    fn a_follower_that_went_back_waits_until_metadata_has_its_position() {
        let confirmed = Confirmed::default();
        confirmed.confirm(3, 10);
        assert_eq!(confirmed.to_report(3), 10);
        assert_eq!(confirmed.holds(Some(3), 4, 10), went_back(10, true, true));
        confirmed.recorded(3, Some(8));
        assert_eq!(confirmed.holds(Some(3), 4, 10), went_back(10, false, true));
        // Above the mark there is nothing to report, so nothing to wait for.
        assert_eq!(confirmed.holds(Some(3), 4, 8), went_back(10, false, false));
        confirmed.recorded(3, Some(10));
        assert_eq!(confirmed.holds(Some(3), 4, 12), went_back(10, false, false));
        // An answer that comes late does not take it back.
        confirmed.recorded(3, Some(8));
        assert_eq!(confirmed.holds(Some(3), 4, 12), went_back(10, false, false));
    }

    #[test]
    fn nothing_waits_while_metadata_takes_no_positions() {
        let confirmed = Confirmed::default();
        confirmed.confirm(3, 10);
        assert_eq!(confirmed.holds(None, 4, 10), went_back(10, true, false));
        confirmed.to_report(3);
        confirmed.recorded(3, None);
        assert_eq!(confirmed.holds(Some(3), 4, 10), went_back(10, false, false));
        // The next report may be taken, so from there on it waits again.
        confirmed.to_report(3);
        assert_eq!(confirmed.holds(Some(3), 4, 10), went_back(10, false, true));
    }
}
