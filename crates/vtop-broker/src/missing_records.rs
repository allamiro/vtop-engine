//! A leader that lacks acknowledged records gives the range up.
//!
//! A follower can hold records that a majority acknowledged past the end of its
//! leader's log. Its high-water mark says so, and the session that compares the
//! two logs finds it. The leader has then lost records it had confirmed: it runs
//! on an older copy of its disk, or the disk lost what it had synced. If it goes
//! on, its next records take the offsets of the lost ones, and the other
//! followers acknowledge them.
//!
//! So it stops, hands its lease back, and [leaves the range](GiveWay::waits) to a
//! replica that holds the records. Until then it does not campaign, and gives no
//! vote to a candidate whose log is too short as well: a follower that was behind
//! could win with that vote, and write over the records all the same.
//!
//! Stopping helps only if that replica can lead then. It cannot once this log has
//! another record at the offset of a missing one. If a newer epoch wrote it, the
//! replica has no majority ([`has_records_of_another_history`]). If the same epoch
//! did, the replica is elected, and then nobody takes its records, since both sides
//! know theirs to be acknowledged. So the leader goes on, as it does where no other
//! node may lead ([`GiveWay::refusal`]), and where it cannot tell: the range would be
//! down for the whole wait, and the records would be written over after it. So also
//! with an empty log ([`AN_EMPTY_LOG`]).
//!
//! One thing it does not know: whether that replica campaigns at all. In a range with
//! one candidate it does not, and the wait is for nothing.
//!
//! It leaves the range for [`GIVES_WAY_FOR`] at most. If no replica with the records
//! asked for its vote, or this node did not get them [`STOPS_WITHOUT_THE_RECORDS`]
//! times, it stops no more in the life of the process, unless its log reaches them
//! later. The proof is the word of one follower. An honest follower is never wrong
//! about it, but one whose files are damaged must not keep a healthy leader down for
//! good. Each node counts for itself: another one that lacks the records can lead
//! next, find the same, and leave the range for as long again.
//!
//! Kept in memory, with the lease view, which outlives the change of roles. A node
//! that is started again has forgotten it, and may find it again when it leads.

use crate::fencing_epochs::{compare_lineages, EpochStart, Lineage};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;
use tokio::time::Instant;
use uuid::Uuid;

/// How long a node that gave its range up leaves it to others. Longer than the 2
/// minutes after which `VtopRangeWithoutLeader` pages, so that an operator can
/// still bring the replica back that holds the records.
pub const GIVES_WAY_FOR: Duration = Duration::from_secs(300);

/// How often a leader stops and does not get the records. The replica that holds them
/// may win the lease and still not serve, because its disk is full, say. So it gets a
/// second chance, and not an endless one: each costs the range up to the whole wait.
const STOPS_WITHOUT_THE_RECORDS: u32 = 2;

/// Why a leader with an empty log goes on. It was elected by empty replicas, the
/// majority of the range. None of them counts for a candidate once the range is known
/// to have records (`promotion::EmptyReplicas` in `vtop-node`), so the replica that
/// holds them has no majority. In a pair there can be an exception.
pub(crate) const AN_EMPTY_LOG: &str =
    "its log is empty, and so are those of the replicas that elected it. None of them counts in \
     the election of a replica that holds records, so that one could not lead, and nobody would";

/// Acknowledged records that a leader found itself without.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MissingRecords {
    /// The replica that holds them.
    pub held_by: Uuid,
    /// The epoch it led at.
    pub epoch: u64,
    /// Where the leader's log ended.
    pub log_end: u64,
    /// Up to here they were acknowledged, at least: the follower may hold more.
    pub acknowledged: u64,
}

/// Whether the log of history `own`, which ends at `log_end`, has a record that the
/// longer log of history `other` does not have there, as far as epochs tell. The
/// replica of the longer log is then not elected with the vote of this one: a
/// candidate adopts its new epoch where its log ends, and counts an answer only if
/// the histories agree below the end of it (`promotion::fenced_lineage`). Without a
/// history on both sides nothing agrees, and a replica without one is not elected
/// with anybody's vote.
pub(crate) fn has_records_of_another_history(
    own: &[EpochStart],
    other: &[EpochStart],
    log_end: u64,
) -> bool {
    if other.is_empty() {
        return true;
    }
    if log_end == 0 {
        return false;
    }
    if own.is_empty() {
        return true;
    }
    let fenced_at = |history: &[EpochStart], start_offset| {
        let mut history = history.to_vec();
        history.push(EpochStart {
            epoch: u64::MAX,
            start_offset,
        });
        history
    };
    let (own, other) = (fenced_at(own, log_end), fenced_at(other, u64::MAX));
    match compare_lineages(&own, &other) {
        Lineage::Agreed => false,
        Lineage::DivergesAt(offset) => offset < log_end,
        Lineage::Unknown => true,
    }
}

/// Shared by every clone of a lease view, and so by every role of a node.
#[derive(Clone, Debug, Default)]
pub(crate) struct GiveWay(Arc<Shared>);

#[derive(Debug, Default)]
struct Shared {
    state: Mutex<State>,
    gave_way: tokio::sync::Notify,
}

#[derive(Debug, Default)]
struct State {
    another_node_can_lead: bool,
    /// The newest epoch an operator had promoted although records may be missing.
    attested_epoch: u64,
    waits: Option<Waits>,
    /// How often it stopped since its log last reached `lacked`.
    stops: u32,
    /// Up to where the records go that it last stopped for. Kept after the wait, as
    /// copying them can take longer than that.
    lacked: u64,
}

impl State {
    /// Once the log goes as far as the records it lacked, what it lacks next is a new
    /// loss. If it has others in their place, it does not stop for the old ones any
    /// more: see [`has_records_of_another_history`].
    fn heed_the_log(&mut self, log_end: u64) {
        if log_end >= self.lacked {
            self.stops = 0;
        }
    }
}

#[derive(Clone, Copy, Debug)]
struct Waits {
    missing: MissingRecords,
    since: Instant,
    /// A replica that holds the records asked for this node's vote.
    one_has_them: bool,
    /// The leader that an operator named, with the records or without.
    chosen: Option<Uuid>,
}

impl GiveWay {
    fn lock(&self) -> MutexGuard<'_, State> {
        self.0.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub(crate) fn another_node_can_lead(&self) {
        self.lock().another_node_can_lead = true;
    }

    pub(crate) fn loss_was_accepted(&self, epoch: u64) {
        let mut state = self.lock();
        state.attested_epoch = state.attested_epoch.max(epoch);
        // A promotion from before this node gave way can be written down late. The
        // records it found missing since were not given up with it.
        if state.waits.is_some_and(|waits| epoch > waits.missing.epoch) {
            state.waits = None;
        }
    }

    /// Why a leader at `epoch` whose log ends at `log_end`, and lacks acknowledged
    /// records, goes on. `None` if it has to stop.
    pub(crate) fn refusal(&self, epoch: u64, lapses: bool, log_end: u64) -> Option<&'static str> {
        let mut state = self.lock();
        state.heed_the_log(log_end);
        if state.attested_epoch == epoch {
            Some("an operator had it promoted although records may be missing")
        } else if !state.another_node_can_lead {
            Some("its role comes from its config, so no other node can take the range")
        } else if !lapses {
            Some("an operator granted it the lease, and no other node may take that")
        } else if state.stops >= STOPS_WITHOUT_THE_RECORDS {
            Some(
                "it gave the range up for such records before, since it was started, and did \
                 not get them",
            )
        } else {
            None
        }
    }

    pub(crate) fn give_way(&self, missing: MissingRecords) {
        let mut state = self.lock();
        state.stops += 1;
        state.lacked = missing.acknowledged;
        state.waits = Some(Waits {
            missing,
            since: Instant::now(),
            one_has_them: false,
            chosen: None,
        });
        drop(state);
        self.0.gave_way.notify_one();
    }

    /// Whether [`Self::waits`] can have an answer. For a caller that needs the lock
    /// of the log to know where that ends, which an append holds over its disk.
    pub(crate) fn may_wait(&self) -> bool {
        self.lock().waits.is_some()
    }

    /// What a node whose log ends at `log_end` leaves the range to others for, and
    /// for how much longer. It is over once the log has the records.
    pub(crate) fn waits(&self, log_end: u64) -> Option<(MissingRecords, Duration)> {
        let mut state = self.lock();
        state.heed_the_log(log_end);
        let Waits {
            missing,
            since,
            one_has_them,
            ..
        } = state.waits?;
        if log_end >= missing.acknowledged {
            state.waits = None;
            return None;
        }
        let left = GIVES_WAY_FOR.saturating_sub(since.elapsed());
        if left.is_zero() {
            state.waits = None;
            if !one_has_them {
                state.stops = STOPS_WITHOUT_THE_RECORDS;
            }
            return None;
        }
        Some((missing, left))
    }

    /// [`Self::waits`], if this node gives no vote meanwhile to `caller`, whose log ends
    /// at `tail`. It does if that log has the records, or if an operator named `caller`:
    /// nobody else may win with that vote, or the choice is lost.
    pub(crate) fn refuses_a_vote(
        &self,
        log_end: u64,
        caller: Option<Uuid>,
        tail: u64,
    ) -> Option<(MissingRecords, Duration)> {
        let (missing, left) = self.waits(log_end)?;
        let mut state = self.lock();
        let waits = state.waits.as_mut()?;
        waits.one_has_them |= tail >= missing.acknowledged;
        let is_chosen = waits.chosen.is_some() && waits.chosen == caller;
        let votes = tail >= missing.acknowledged || is_chosen;
        (!votes).then_some((missing, left))
    }

    pub(crate) fn an_operator_chose(&self, node: Option<Uuid>) {
        if let Some(waits) = &mut self.lock().waits {
            waits.chosen = node;
        }
    }

    pub(crate) fn operators_choice(&self) -> Option<Uuid> {
        self.lock().waits?.chosen
    }

    pub(crate) async fn gave_way(&self) {
        self.0.gave_way.notified().await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const EPOCH: u64 = 5;
    /// It lacks the records as well.
    const BEHIND: Option<Uuid> = Some(Uuid::from_u128(0xC));
    const HOLDER: Option<Uuid> = Some(Uuid::from_u128(0xB));
    const MISSING: MissingRecords = MissingRecords {
        held_by: Uuid::from_u128(0xB),
        epoch: EPOCH,
        log_end: 50,
        acknowledged: 100,
    };

    fn candidate() -> GiveWay {
        let give_way = GiveWay::default();
        give_way.another_node_can_lead();
        give_way
    }

    /// [`GiveWay::refusal`] of a leader that has not got any of [`MISSING`].
    fn goes_on(give_way: &GiveWay, epoch: u64) -> Option<&'static str> {
        give_way.refusal(epoch, true, MISSING.log_end)
    }

    #[test]
    fn only_a_leader_that_another_node_can_follow_gives_way() {
        assert_eq!(goes_on(&candidate(), EPOCH), None);
        let fixed = goes_on(&GiveWay::default(), EPOCH);
        assert!(fixed.is_some_and(|why| why.contains("its config")));
        let granted = candidate().refusal(EPOCH, false, 50);
        assert!(granted.is_some_and(|why| why.contains("an operator granted it the lease")));
    }

    /// The operator gave up the records that a returning replica holds. That
    /// holds for the epoch they decided on, and not for a later one.
    #[test]
    fn a_leader_whose_loss_an_operator_accepted_goes_on() {
        let give_way = candidate();
        give_way.loss_was_accepted(EPOCH);
        give_way.loss_was_accepted(EPOCH - 1);
        let refusal = goes_on(&give_way, EPOCH);
        assert!(refusal.is_some_and(|why| why.contains("although records may be missing")));
        assert_eq!(goes_on(&give_way, EPOCH + 1), None);
    }

    #[tokio::test(start_paused = true)]
    async fn the_wait_is_over_when_the_log_has_the_records() {
        let give_way = candidate();
        assert_eq!(give_way.waits(50), None);
        give_way.give_way(MISSING);
        give_way.gave_way().await;
        assert_eq!(give_way.waits(99), Some((MISSING, GIVES_WAY_FOR)));
        assert_eq!(give_way.waits(100), None);
        // For good, also if the log is cut again.
        assert_eq!(give_way.waits(50), None);
        assert_eq!(goes_on(&give_way, EPOCH), None, "and it can happen again");
    }

    #[tokio::test(start_paused = true)]
    async fn a_follower_takes_a_leader_down_once_and_for_a_while_only() {
        let give_way = candidate();
        give_way.give_way(MISSING);
        tokio::time::advance(GIVES_WAY_FOR - Duration::from_secs(1)).await;
        assert_eq!(give_way.waits(50), Some((MISSING, Duration::from_secs(1))));
        tokio::time::advance(Duration::from_secs(1)).await;
        assert_eq!(give_way.waits(50), None);
        let refusal = goes_on(&give_way, EPOCH);
        assert!(refusal.is_some_and(|why| why.contains("since it was started")));
    }

    /// The replica with the records asks for the vote each time, and never leads for
    /// long enough to send them. After the second time this node goes on.
    #[tokio::test(start_paused = true)]
    async fn a_holder_that_never_sends_the_records_stops_it_twice_at_most() {
        let give_way = candidate();
        for stop in 1..=2 {
            assert_eq!(goes_on(&give_way, EPOCH), None, "stop {stop}");
            give_way.give_way(MISSING);
            assert_eq!(give_way.refuses_a_vote(50, HOLDER, 100), None);
            tokio::time::advance(GIVES_WAY_FOR).await;
            assert_eq!(give_way.waits(50), None);
        }
        let refusal = goes_on(&give_way, EPOCH);
        assert!(refusal.is_some_and(|why| why.contains("did not get them")));
    }

    /// It gets them each time. Then the next loss is a new one.
    #[tokio::test(start_paused = true)]
    async fn stops_that_brought_the_records_back_are_not_counted() {
        let give_way = candidate();
        for _ in 0..5 {
            give_way.give_way(MISSING);
            assert_eq!(give_way.waits(100), None);
            assert_eq!(goes_on(&give_way, EPOCH), None);
        }
    }

    /// A replica with the records leads, and this node needs longer than the wait to
    /// copy them. That wait was not in vain.
    #[tokio::test(start_paused = true)]
    async fn a_slow_copy_of_the_records_is_not_held_against_the_next_wait() {
        let give_way = candidate();
        give_way.give_way(MISSING);
        assert_eq!(
            give_way.refuses_a_vote(50, BEHIND, 99),
            Some((MISSING, GIVES_WAY_FOR))
        );
        assert_eq!(give_way.refuses_a_vote(50, HOLDER, 100), None);
        assert_eq!(
            give_way.waits(50),
            Some((MISSING, GIVES_WAY_FOR)),
            "it still does not campaign"
        );
        tokio::time::advance(GIVES_WAY_FOR).await;
        assert_eq!(give_way.waits(60), None);
        assert_eq!(goes_on(&give_way, EPOCH), None);
    }

    /// Each time it has the records only after the wait, and is the leader again when it
    /// finds that it lacks later ones. No stop was in vain, so each loss is a new one.
    #[tokio::test(start_paused = true)]
    async fn stops_whose_records_came_after_the_wait_are_not_counted() {
        let give_way = candidate();
        for stop in 1..=5 {
            let log_end = 50 * stop;
            let refusal = give_way.refusal(EPOCH, true, log_end);
            assert_eq!(refusal, None, "stop {stop}");
            give_way.give_way(MissingRecords {
                log_end,
                acknowledged: log_end + 50,
                ..MISSING
            });
            let vote = give_way.refuses_a_vote(log_end, HOLDER, log_end + 50);
            assert_eq!(vote, None, "stop {stop}");
            tokio::time::advance(GIVES_WAY_FOR).await;
            assert_eq!(give_way.waits(log_end + 49), None, "stop {stop}");
        }
    }

    /// An operator who names a replica without the records has given them up. This
    /// node votes for that one and for no other, and still does not campaign itself.
    #[tokio::test(start_paused = true)]
    async fn an_operators_choice_gets_the_vote() {
        let give_way = candidate();
        give_way.an_operator_chose(BEHIND);
        give_way.give_way(MISSING);
        assert!(give_way.refuses_a_vote(50, BEHIND, 50).is_some());
        for not_chosen in [HOLDER, None] {
            give_way.an_operator_chose(BEHIND);
            give_way.an_operator_chose(not_chosen);
            assert_eq!(give_way.operators_choice(), not_chosen);
            assert!(give_way.refuses_a_vote(50, BEHIND, 50).is_some());
        }
        give_way.an_operator_chose(BEHIND);
        assert_eq!(give_way.refuses_a_vote(50, BEHIND, 50), None);
        assert!(give_way.refuses_a_vote(50, HOLDER, 50).is_some());
        assert!(give_way.refuses_a_vote(50, None, 50).is_some());
        assert!(give_way.waits(50).is_some());
        give_way.loss_was_accepted(EPOCH - 1);
        assert!(give_way.waits(50).is_some(), "an older promotion");
        give_way.loss_was_accepted(EPOCH + 1);
        assert_eq!(give_way.waits(50), None, "named itself");
    }

    /// What a log that ends at 50 has beside one that goes on to 100.
    #[test]
    fn a_log_with_records_of_another_epoch_cannot_follow() {
        let history = |entries: &[(u64, u64)]| -> Vec<EpochStart> {
            let starts = entries.iter().map(|(epoch, start_offset)| EpochStart {
                epoch: *epoch,
                start_offset: *start_offset,
            });
            starts.collect()
        };
        type Starts = &'static [(u64, u64)];
        let cases: [(&str, Starts, Starts, u64, bool); 12] = [
            ("one epoch", &[(5, 0)], &[(5, 0)], 50, false),
            (
                "a new epoch, nothing written",
                &[(5, 0), (6, 50)],
                &[(5, 0), (6, 100)],
                50,
                false,
            ),
            (
                "a new epoch and its marker",
                &[(5, 0), (6, 49)],
                &[(5, 0), (6, 100)],
                50,
                true,
            ),
            (
                "an older epoch's records",
                &[(5, 0), (6, 30), (8, 50)],
                &[(5, 0), (7, 30), (8, 100)],
                50,
                true,
            ),
            (
                "the other one names an epoch more, above this log",
                &[(5, 0), (8, 50)],
                &[(5, 0), (7, 70), (8, 100)],
                50,
                false,
            ),
            (
                "the other one names an epoch more, below the end of this log",
                &[(5, 0)],
                &[(5, 0), (6, 30)],
                50,
                true,
            ),
            ("this log is empty", &[], &[(5, 0)], 0, false),
            ("no history here", &[], &[(5, 0)], 50, true),
            (
                "no history here, and the other one begins above this log",
                &[],
                &[(5, 50)],
                50,
                true,
            ),
            ("no history there", &[(5, 0)], &[], 50, true),
            ("no history anywhere", &[], &[], 50, true),
            (
                "this log is empty, no history there",
                &[(5, 0)],
                &[],
                0,
                true,
            ),
        ];
        for (case, own, other, log_end, expected) in cases {
            assert_eq!(
                has_records_of_another_history(&history(own), &history(other), log_end),
                expected,
                "{case}"
            );
        }
    }

    /// A replica took the range, and this node has its records, long before the
    /// next time anybody asks.
    #[tokio::test(start_paused = true)]
    async fn a_wait_that_ended_well_is_not_held_against_the_next_one() {
        let give_way = candidate();
        give_way.give_way(MISSING);
        tokio::time::advance(10 * GIVES_WAY_FOR).await;
        assert_eq!(give_way.waits(100), None);
        assert_eq!(goes_on(&give_way, EPOCH), None);
    }
}
