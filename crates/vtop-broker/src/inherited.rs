//! When a leader may acknowledge or show a record an older epoch wrote (#727).
//!
//! A record on a quorum is not safe yet if an older epoch wrote it. RF 3, and
//! all three replicas hold everything below offset `d`:
//!
//! | Epoch | What happens | Logs at `d` |
//! |---|---|---|
//! | 1 | A appends `r`, on A alone | A: r(1) |
//! | 2 | B leads with C's vote and appends `x`, on B alone | A: r(1), B: x(2) |
//! | 3 | A leads with C's vote; the producer resends `r`, C stores it | A, C: r(1), B: x(2) |
//! | 4 | A dies; B fences C, whose record at `d` is of the older epoch | B: x(2), and `r` is gone |
//!
//! Acknowledging `r` at epoch 3 is Raft's figure 8 (§5.4.2). The replica that
//! gives `r` up at epoch 4 cannot know better: its own journal files `r` under
//! epoch 1. So the leader of epoch 3 must not have acknowledged it.
//!
//! # The rule
//!
//! A leader keeps its [`Rival`]s: every older epoch that may have written a
//! record this leader does not know of. The mark moves to an offset `o` - and
//! with it an acknowledgement, a read, a published boundary - only if one of
//! these holds ([`LocalBroker::may_commit`]):
//!
//! 1. `o` is at or below the mark already.
//! 2. `o` is above where this leader's own epoch starts in its log: a record
//!    of its own epoch is then on the quorum, and no replica that holds it
//!    gives anything below it up to an older epoch.
//! 3. The epoch that owns the record at `o - 1` is not older than the newest
//!    rival. To cut that record, a later leader needs a record there of a
//!    newer epoch, and no epoch can have written one.
//!
//! What makes an epoch a rival is decided where the promotion is
//! (`vtop-node`, `rivals.rs`). In a replica set of up to three that has not
//! changed since the epoch, one can be ruled out later, when its holder opens a
//! session and its history owns no record of that epoch. Not if metadata has no
//! verdict of the holder on it: then another node may have led under it.
//!
//! # What waits
//!
//! An ordinary failover has no rival and waits for nothing, unless this
//! leader's own history cannot name the epoch that wrote the last record: then
//! only a new record will do. Otherwise a resend is refused, retryably, until
//! the next new record or until the rival is ruled out. On a v2 range the
//! boundary marker is that new record. On a v1 range the promotion's boundary
//! can wait as well: reads are then served up to the mark, and refused,
//! retryably, from there ([`LocalBroker::inherited_unproven`]).

use crate::fencing_epochs::EpochStart;
use crate::{LocalBroker, MetaLeaseState};
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};
use uuid::Uuid;
use vtop_protocol::CommittedHwmUpdate;

/// How often a wait that lasts is reported again. The alert on it fires after
/// two minutes, so its reader finds a recent line that names the cause.
pub const INHERITED_WAIT_REPORT_EVERY: Duration = Duration::from_secs(120);

/// An older epoch that may have written a record this leader does not hold.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Rival {
    pub epoch: u64,
    /// The node the epoch was granted to, where the transition chain says.
    pub holder: Option<Uuid>,
    /// Whether the holder's history alone can rule the epoch out: in a small
    /// replica set a leader's record on a second disk is on a majority. In a
    /// larger one it is not, and the history of one replica proves nothing
    /// about the others. Nor does it if the holder never gave its verdict on the
    /// epoch, since it may not be the node that led under it.
    pub history_rules_out: bool,
}

/// The epoch history a replica returned from a fence, and where its log ended.
/// The replica takes nothing from an epoch older than `fencing_epoch` any
/// more, so what this does not show of an older epoch cannot appear later.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FencedHistory {
    pub node_id: Uuid,
    /// The epoch it was fenced at.
    pub fencing_epoch: u64,
    /// As the replica returned it, not folded; empty means unknown.
    pub epoch_starts: Vec<EpochStart>,
    pub next_offset: u64,
}

impl FencedHistory {
    /// Where the records of `epoch` start and end in this log; `None` when
    /// the history has no entry for it.
    fn extent_of(&self, epoch: u64) -> Option<(u64, u64)> {
        let index = self
            .epoch_starts
            .iter()
            .position(|entry| entry.epoch == epoch)?;
        let end = self
            .epoch_starts
            .get(index + 1)
            .map_or(self.next_offset, |next| next.start_offset);
        Some((self.epoch_starts[index].start_offset, end))
    }

    /// Whether this log holds a record `epoch` wrote.
    pub fn owns_a_record_of(&self, epoch: u64) -> bool {
        self.extent_of(epoch)
            .is_some_and(|(start, end)| start < end)
    }

    /// Whether this history shows that the log holds no record of `epoch`. Not
    /// the opposite of [`Self::owns_a_record_of`]: a history that is empty, or
    /// that begins above the start of the log with a newer epoch, does not say
    /// who wrote the records below it.
    ///
    /// It speaks for the disk the replica has now. One that was replaced, or
    /// restored from an older copy, shows no record of `epoch` either, although
    /// the replica wrote one and another replica may still hold it.
    pub fn owns_no_record_of(&self, epoch: u64) -> bool {
        let Some(first) = self.epoch_starts.first() else {
            return false;
        };
        match self.extent_of(epoch) {
            Some((start, end)) => start >= end,
            None => first.epoch < epoch || first.start_offset == 0,
        }
    }
}

/// What a leader knows about the records it inherited. A broker no lease ever
/// promoted has none of it, and no rule to keep: its epoch never changes.
#[derive(Debug)]
pub(crate) struct Inherited {
    epoch: u64,
    /// Where `epoch` starts in this log. A record above it is this leader's.
    start: u64,
    rivals: Vec<Rival>,
    /// The boundary the promotion counted and could not publish, with why.
    boundary: Option<InheritedWait>,
    /// The last resend refused since the last report, with why.
    refused: Option<InheritedWait>,
    /// Whether a boundary that waited was published since the last look.
    settled: bool,
    reported: Option<Instant>,
}

/// Why the mark may not move to `offset` yet.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct InheritedWait {
    /// The epoch this leader serves.
    pub fencing_epoch: u64,
    pub offset: u64,
    /// The mark meanwhile.
    pub mark: u64,
    /// The epoch that wrote the last record below `offset`; `None` when this
    /// leader's history cannot say.
    pub inherited_epoch: Option<u64>,
    /// The newest epoch in the way; `None` when only the unknown
    /// `inherited_epoch` is.
    pub rival: Option<Rival>,
    /// Whether reads stop at the mark too, not only a resend.
    pub reads_wait: bool,
    /// Whether the wait can end without a new record: every epoch in the way
    /// can be ruled out by the history of the node that held it. Not so if one
    /// of them cannot, or if `inherited_epoch` is unknown.
    pub a_return_can_end_it: bool,
}

impl InheritedWait {
    /// What the producer of a refused resend is told.
    pub(crate) fn refusal(&self) -> String {
        let written = match self.inherited_epoch {
            Some(epoch) => format!("written under epoch {epoch}"),
            None => "written under an epoch this leader's history does not name".to_owned(),
        };
        let rival = match self.rival {
            Some(rival) => format!(
                ", and the leader of epoch {} may hold another record there",
                rival.epoch
            ),
            None => String::new(),
        };
        format!(
            "stored on a quorum, but {written}{rival}; it is acknowledged with the next new \
             record. Retry"
        )
    }
}

/// What [`LocalBroker::tend_inherited`] found that an operator should read.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum InheritedNews {
    Waiting(InheritedWait),
    /// A boundary that waited is published; the mark is now `mark`.
    Settled {
        fencing_epoch: u64,
        mark: u64,
    },
}

impl LocalBroker {
    fn lock_inherited(&self) -> std::sync::MutexGuard<'_, Option<Inherited>> {
        self.inherited
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Begin leading at `fencing_epoch`, with the epochs that may have written
    /// a record this leader does not hold.
    ///
    /// Call it after [`Self::adopt_fencing_epoch`] and before the lease is live
    /// at the epoch, so that nothing is appended or acknowledged at it before
    /// the rule is in force. Does nothing if the broker has moved past it.
    pub fn begin_tenure(&self, fencing_epoch: u64, rivals: &[Rival]) {
        let _meta = self.meta_fencing_epoch.lock();
        if self.held_fencing_epoch() != fencing_epoch {
            return;
        }
        // The journal knows where the epoch started, also after a restart
        // within it. Without that, the tail: records this epoch wrote before
        // the restart are then taken for inherited, which only refuses more.
        let (_, tail) = self.local_offsets();
        let recorded = self
            .fencing_epoch_journal
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .as_ref()
            .and_then(|journal| {
                let mut entries = journal.entries().iter();
                entries.find(|entry| entry.epoch == fencing_epoch).copied()
            });
        let mut start = recorded.map_or(tail, |entry| entry.start_offset);
        let mut inherited = self.lock_inherited();
        let mut boundary = None;
        let mut reported = None;
        if let Some(earlier) = inherited
            .as_ref()
            .filter(|earlier| earlier.epoch == fencing_epoch)
        {
            // Suspended and promoted again: the tail has moved, the epoch's
            // start has not.
            start = start.min(earlier.start);
            // The lease may be live all along. A boundary that waits goes on
            // waiting then: without it a read would be told, until the new one
            // is offered, that the log ends at the mark.
            boundary = earlier.boundary;
            reported = boundary.and(earlier.reported);
        }
        self.inherited_unproven
            .store(boundary.is_some(), Ordering::SeqCst);
        *inherited = Some(Inherited {
            epoch: fencing_epoch,
            start,
            rivals: rivals.to_vec(),
            boundary,
            refused: None,
            settled: false,
            reported,
        });
    }

    /// Whether the mark may move to `offset`: see the module's rule.
    pub(crate) fn may_commit(&self, offset: u64) -> Result<(), InheritedWait> {
        let mark = self.cluster_committed.as_ref().map_or(0, |mark| mark.get());
        let mut guard = self.lock_inherited();
        let Some(inherited) = guard.as_mut() else {
            return Ok(());
        };
        if offset <= mark || offset > inherited.start {
            return Ok(());
        }
        let inherited_epoch = self.epoch_owning(offset - 1);
        let in_the_way =
            |rival: &Rival| inherited_epoch.is_none_or(|inherited| inherited < rival.epoch);
        if inherited.rivals.iter().any(in_the_way) {
            // Read only when it matters: a holder that was away may have
            // opened a session since, and shown that it wrote nothing.
            let histories = self
                .replicas
                .as_ref()
                .map_or_else(Vec::new, |replicas| replicas.follower_histories());
            inherited.rivals.retain(|rival| {
                !(rival.history_rules_out
                    && histories.iter().any(|history| {
                        Some(history.node_id) == rival.holder
                            && history.fencing_epoch == inherited.epoch
                            && history.owns_no_record_of(rival.epoch)
                    }))
            });
        }
        let rivals = inherited.rivals.iter().copied().filter(in_the_way);
        let a_return_can_end_it =
            inherited_epoch.is_some() && rivals.clone().all(|rival| rival.history_rules_out);
        let rival = rivals.max_by_key(|rival| rival.epoch);
        if rival.is_none() && inherited_epoch.is_some() {
            return Ok(());
        }
        Err(InheritedWait {
            fencing_epoch: inherited.epoch,
            offset,
            mark,
            inherited_epoch,
            rival,
            reads_wait: false,
            a_return_can_end_it,
        })
    }

    /// Which epoch wrote the record at `offset`, as far as this leader's
    /// history can be trusted. Takes no other lock than the journal's: callers
    /// hold the lease view.
    fn epoch_owning(&self, offset: u64) -> Option<u64> {
        let journal = self
            .fencing_epoch_journal
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let health = &self.fencing_epoch_history_broken;
        if health.is_broken() || health.write_pending() {
            return None;
        }
        journal.as_ref()?.epoch_owning(offset)
    }

    /// Publish the boundary a v1 promotion counted, if the rule allows it now.
    /// If not, reads stop at the mark ([`Self::inherited_unproven`]) until it
    /// does.
    ///
    /// Call it after [`Self::begin_tenure`] and before the lease is live: a
    /// read in between would otherwise be answered from the old mark as if it
    /// were the end of the log.
    pub fn offer_boundary(&self, boundary: u64) {
        let Some(cluster) = self.cluster_committed.as_ref() else {
            return;
        };
        match self.may_commit(boundary) {
            Ok(()) => {
                cluster.advance_to(boundary);
                // One that waited since an earlier promotion at this epoch.
                if let Some(inherited) = self.lock_inherited().as_mut() {
                    inherited.settled |= inherited.boundary.take().is_some();
                    self.inherited_unproven.store(false, Ordering::SeqCst);
                }
            }
            Err(wait) => {
                if let Some(inherited) = self.lock_inherited().as_mut() {
                    inherited.boundary = Some(InheritedWait {
                        reads_wait: true,
                        ..wait
                    });
                    self.inherited_unproven.store(true, Ordering::SeqCst);
                }
            }
        }
    }

    /// Whether the boundary a v1 promotion counted still waits, so that reads
    /// stop at the mark. Not [`Self::boundary_pending`], which refuses every
    /// read, and no reason to report this node unready: the write that ends
    /// the wait has to reach it.
    pub fn inherited_unproven(&self) -> bool {
        self.inherited_unproven.load(Ordering::SeqCst)
    }

    /// Whether the mark is known to be behind what the promotion counted: the
    /// marker of a v2 range is pending, or the boundary of a v1 range waits.
    /// `vtop_broker_boundary_pending`. Two atomic loads.
    pub fn mark_waits(&self) -> bool {
        self.boundary_pending() || self.inherited_unproven()
    }

    /// Tell the followers the mark without waiting for a write, once the lease
    /// is live. A replica that joined, or that was away when the mark moved,
    /// would otherwise keep its old one for as long as nobody writes, and
    /// reads would stop there if it led next.
    pub fn announce_mark(&self) {
        let meta = self.meta_fencing_epoch.lock();
        self.announce_mark_under(&meta);
    }

    fn announce_mark_under(&self, meta: &MetaLeaseState) {
        let (Some(cluster), Some(replicas)) =
            (self.cluster_committed.as_ref(), self.replicas.as_ref())
        else {
            return;
        };
        let Some(start) = self.live_tenure_start(meta) else {
            return;
        };
        replicas.announce_mark(
            &CommittedHwmUpdate {
                range: self.range.clone(),
                fencing_epoch: self.held_fencing_epoch(),
                committed_high_watermark: cluster.get(),
            },
            start,
        );
    }

    /// Where this leader's epoch starts, while its lease is live. Its deadline is
    /// not asked for here: telling the followers a mark that has moved already
    /// is right past it too, and under a lease that was only read it is told
    /// before the first renewal.
    fn live_tenure_start(&self, meta: &MetaLeaseState) -> Option<u64> {
        let held = self.held_fencing_epoch();
        if !meta.lease_active || meta.fencing_epoch != held {
            return None;
        }
        self.lock_inherited()
            .as_ref()
            .filter(|inherited| inherited.epoch == held)
            .map(|inherited| inherited.start)
    }

    /// Try the waiting boundary again. Returns whether it still waits. The
    /// caller holds the lease view, so the mark moves only under a live lease,
    /// and not past its deadline.
    pub(crate) fn settle_inherited(&self, meta: &MetaLeaseState) -> bool {
        if !self.inherited_unproven() {
            return false;
        }
        let Some(cluster) = self.cluster_committed.as_ref() else {
            return false;
        };
        if self.live_tenure_start(meta).is_none() || self.may_acknowledge().is_err() {
            return true;
        }
        let Some(boundary) = self
            .lock_inherited()
            .as_ref()
            .and_then(|inherited| inherited.boundary)
        else {
            return false;
        };
        let proven = self.may_commit(boundary.offset);
        let before = cluster.get();
        let mut guard = self.lock_inherited();
        let Some(inherited) = guard.as_mut() else {
            return false;
        };
        match proven {
            Err(wait) => {
                inherited.boundary = Some(InheritedWait {
                    reads_wait: true,
                    ..wait
                });
                true
            }
            Ok(()) => {
                let after = cluster.advance_to(boundary.offset);
                inherited.boundary = None;
                inherited.settled = true;
                self.inherited_unproven.store(false, Ordering::SeqCst);
                drop(guard);
                if after > before {
                    self.announce_mark_under(meta);
                }
                false
            }
        }
    }

    /// Note a resend the rule refused, for the next report.
    pub(crate) fn note_refused_resend(&self, wait: InheritedWait) {
        if let Some(inherited) = self.lock_inherited().as_mut() {
            inherited.refused = Some(wait);
        }
    }

    /// Lower [`Self::inherited_unproven`] after a demotion or a suspension.
    /// Does nothing while the lease is live, so a late call about an older
    /// epoch changes nothing. Live also past its deadline: the leader can go on
    /// at the same epoch, and must still know what it waits for.
    pub fn retire_inherited_wait(&self) {
        let meta = self.meta_fencing_epoch.lock();
        if meta.lease_active && meta.fencing_epoch == self.held_fencing_epoch() {
            return;
        }
        if let Some(inherited) = self.lock_inherited().as_mut() {
            inherited.boundary = None;
            inherited.refused = None;
        }
        self.inherited_unproven.store(false, Ordering::SeqCst);
    }

    /// Try the waiting boundary again and return what there is to report, at
    /// most once per [`INHERITED_WAIT_REPORT_EVERY`] while a wait lasts.
    ///
    /// A read or a resend tries it too. A range nobody uses gets neither, so
    /// the node calls this on a timer. Takes the lease view, which an append
    /// holds through its fsync, only while a boundary waits.
    pub fn tend_inherited(&self, now: Instant) -> Option<InheritedNews> {
        if self.inherited_unproven() {
            let meta = self.meta_fencing_epoch.lock();
            self.settle_inherited(&meta);
        }
        let mark = self.cluster_committed.as_ref().map_or(0, |mark| mark.get());
        let mut guard = self.lock_inherited();
        let inherited = guard.as_mut()?;
        if std::mem::take(&mut inherited.settled) {
            inherited.reported = None;
            return Some(InheritedNews::Settled {
                fencing_epoch: inherited.epoch,
                mark,
            });
        }
        let wait = inherited
            .boundary
            .or(inherited.refused)
            .filter(|wait| wait.offset > mark)?;
        if inherited
            .reported
            .is_some_and(|at| now.saturating_duration_since(at) < INHERITED_WAIT_REPORT_EVERY)
        {
            return None;
        }
        inherited.reported = Some(now);
        // Reported again only if it is refused again.
        inherited.refused = None;
        Some(InheritedNews::Waiting(wait))
    }

    /// Attach the file the committed mark is stored in, when this leader stops
    /// ([`Self::quiesce`]) and by [`Self::store_mark_now`]. The cell is not
    /// raised from it here: the constructor's caller seeds it, as on a follower.
    pub fn set_committed_floor(&self, file: crate::committed_floor::CommittedFloorFile) {
        *self
            .committed_floor
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(file);
    }

    pub(crate) fn detach_committed_floor(&self) {
        *self
            .committed_floor
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = None;
    }

    /// Store the mark while this leader leads. Off the produce path: a sync, if
    /// the mark has moved, and the state lock only for a read of the offset.
    ///
    /// A leader that is killed comes back as a follower, and the leader then
    /// compares all it holds above its stored mark. Without this, that was all
    /// it wrote while it led.
    pub fn store_mark_now(&self) {
        self.store_mark(self.local_offsets().0);
    }

    /// Store the mark, clipped to what this log holds, for whatever role opens
    /// the directory next. A failure is reported once, and the mark is not
    /// stored again before the next open: the next role then starts from an
    /// older one, as after a crash.
    pub(crate) fn store_mark(&self, committed: u64) {
        let Some(cluster) = self.cluster_committed.as_ref() else {
            return;
        };
        let mut guard = self
            .committed_floor
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let Some(file) = guard.as_mut() else {
            return;
        };
        let mark = cluster.get().min(committed);
        if let Err(problem) = file.save(mark) {
            vtop_log::stderr_line!(
                "range {}: this leader could not store its committed mark {mark}: {problem}. It \
                 does not try again before the node starts again. No record is lost. If this node \
                 leads next, reads may stop at an older mark until a new record is written",
                self.range.range_id
            );
            *guard = None;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn history(starts: &[(u64, u64)], next_offset: u64) -> FencedHistory {
        FencedHistory {
            node_id: Uuid::from_u128(1),
            fencing_epoch: 9,
            epoch_starts: starts
                .iter()
                .map(|&(epoch, start_offset)| EpochStart {
                    epoch,
                    start_offset,
                })
                .collect(),
            next_offset,
        }
    }

    /// Safety: a history rules an epoch out only when it shows that nothing of
    /// it is in the log. What it cannot say counts as a possible record.
    #[test]
    fn a_history_rules_out_only_what_it_can_speak_for() {
        for (case, history, epoch, owns, owns_none) in [
            (
                "a record of it",
                history(&[(1, 0), (2, 5)], 6),
                2,
                true,
                false,
            ),
            (
                "adopted, nothing written: the next epoch starts there",
                history(&[(1, 0), (2, 5), (3, 5)], 9),
                2,
                false,
                true,
            ),
            (
                "adopted, nothing written: the log ends there",
                history(&[(1, 0), (2, 5)], 5),
                2,
                false,
                true,
            ),
            ("never seen", history(&[(1, 0), (3, 5)], 9), 2, false, true),
            (
                "never seen, and newer than all of it",
                history(&[(1, 4)], 9),
                2,
                false,
                true,
            ),
            ("no history", history(&[], 6), 2, false, false),
            (
                "a history that begins later: who wrote below it is unknown",
                history(&[(3, 4)], 9),
                2,
                false,
                false,
            ),
            (
                "a history from the start of the log",
                history(&[(3, 0)], 9),
                2,
                false,
                true,
            ),
        ] {
            assert_eq!(history.owns_a_record_of(epoch), owns, "{case}");
            assert_eq!(history.owns_no_record_of(epoch), owns_none, "{case}");
        }
    }
}
