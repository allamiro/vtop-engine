//! What a leader tells metadata with its lease renewal about the replicas of
//! its range (from v0.14.0): up to where a majority confirmed its records, and up
//! to where each follower did. [`vtop_meta::positions`] says what metadata keeps
//! of it and why, and [`crate::replication`] what a follower has to have stored
//! before it counts.
//!
//! The renewal keeps the lease alive, so nothing here waits: not for an append,
//! nor for the disk. What cannot be read now is left out or said as it was known
//! last, which is too little and never too much.

use crate::replication::ReplicaSet;
use crate::LocalBroker;
use std::sync::{Mutex, PoisonError, TryLockError};
use vtop_meta::{ConfirmedOffset, FollowerPosition, MAX_REPORTED_FOLLOWERS};

/// A report, as [`vtop_meta::MetadataCommand::RenewRangeLeaseWithPositions`]
/// carries it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PositionsReport {
    /// Where this leader's own log ends on its disk, at least.
    pub log_end: u64,
    pub mark: ConfirmedOffset,
    /// Every follower. At offset 0, one that confirmed nothing under this grant.
    pub followers: Vec<FollowerPosition>,
}

/// Up to where this leader's log was seen on its disk, and under which grant.
///
/// For a renewal that comes while an append holds the log. Metadata takes the end
/// for the truth: one that is too low by much is a leader that lost records, and
/// it would lose its lease. A log only grows while its leader serves it, so the
/// last end that was seen is right.
#[derive(Debug, Default)]
pub(crate) struct SyncedEnd(Mutex<Option<(u64, u64)>>);

impl SyncedEnd {
    /// The end under `epoch`, which is `now` unless it could not be read.
    fn known(&self, epoch: u64, now: Option<u64>) -> Option<u64> {
        let mut seen = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(now) = now {
            *seen = Some((epoch, now));
        }
        seen.filter(|(under, _)| *under == epoch)
            .map(|(_, end)| end)
    }
}

impl LocalBroker {
    /// What to report under the grant `epoch`. `None` if there is nothing to say:
    /// this broker serves another epoch or has stopped, it has no followers, or it
    /// could not read where its log ends. A range without followers has nobody
    /// whose confirmation could be reported.
    pub fn confirmed_positions(&self, epoch: u64) -> Option<PositionsReport> {
        let replicas = self.followers_at(epoch)?;
        let cluster = self.cluster_committed()?;
        // The mark before the end of the log: a mark that moves in between could
        // be above it, and the leader would say of itself that it lacks records.
        let mark = cluster.get();
        let now = self.try_local_offsets().map(|(synced, _)| synced);
        let log_end = self.synced_end.known(epoch, now)?;
        // A mark above it is one whose records this leader is about to sync.
        let mark = mark.min(log_end);
        // Last, when there is a report for sure: a follower that went back waits
        // for it from here on.
        let confirmed = replicas.confirmed_under(epoch)?;
        let followers = confirmed.into_iter().map(|(node_uuid, offset)| {
            let confirmed = self.written_by(offset.min(mark));
            FollowerPosition {
                node_uuid,
                confirmed,
            }
        });
        Some(PositionsReport {
            log_end,
            mark: self.written_by(mark),
            followers: followers.collect(),
        })
    }

    /// Metadata took `report`, sent under `epoch`. `None`: it refused to take
    /// any, so no follower may be kept waiting for it.
    pub fn confirmed_positions_recorded(&self, epoch: u64, report: Option<&PositionsReport>) {
        if let Some(replicas) = &self.replicas {
            replicas.confirmed_recorded(epoch, report.map(|report| report.followers.as_slice()));
        }
    }

    fn followers_at(&self, epoch: u64) -> Option<&dyn ReplicaSet> {
        let stopped = self
            .acknowledges_nothing
            .load(std::sync::atomic::Ordering::SeqCst);
        if stopped || self.held_fencing_epoch() != epoch {
            return None;
        }
        let reported = 1..=MAX_REPORTED_FOLLOWERS;
        self.replicas
            .as_deref()
            .filter(|replicas| reported.contains(&(replicas.replication_factor() - 1)))
    }

    /// `offset`, with the epoch that the record below it was written under, as far
    /// as this replica's history says so now.
    fn written_by(&self, offset: u64) -> ConfirmedOffset {
        let unknown = ConfirmedOffset { offset, epoch: 0 };
        let Some(last) = offset.checked_sub(1) else {
            return unknown;
        };
        // Held over a write of the history, which can hang with the disk.
        let journal = match self.fencing_epoch_journal.try_lock() {
            Ok(journal) => journal,
            Err(TryLockError::Poisoned(poisoned)) => poisoned.into_inner(),
            Err(TryLockError::WouldBlock) => return unknown,
        };
        let health = &self.fencing_epoch_history_broken;
        if health.is_broken() || health.write_pending() {
            return unknown;
        }
        let owner = journal.as_ref().and_then(|it| it.epoch_owning(last));
        ConfirmedOffset {
            offset,
            epoch: owner.unwrap_or(0),
        }
    }
}

#[cfg(test)]
mod tests;
