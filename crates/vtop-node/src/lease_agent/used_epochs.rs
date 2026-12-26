//! A node does not lead under an epoch that was given before.
//!
//! Metadata that was restored from an older copy counts on from the old number
//! and grants the same epochs a second time. A replica accepts an epoch equal to
//! its own, so two leaders could write under one epoch, and the replicas would
//! take two different records for the same one. Only the replicas still know that
//! an epoch was used.
//!
//! So a node asks them before it asks metadata for the lease. The highest epoch
//! that a majority of them may have followed is the *used* one, and the node
//! leads only under a grant above it. If a grant is too low it takes the next
//! one, up to [`EPOCH_CLIMB_LIMIT`] of them. Without enough answers it makes no
//! request at all, and asks again in its next round.
//!
//! Two kinds of node do not ask. A range with one replica has nobody to ask, and
//! needs nobody: no other replica can hold different records under the same
//! epoch. A node that holds records and has no history for them can prove no
//! answer (#577), so it leads only under an operator's attestation, and only a
//! campaign finds out about that. It campaigns as before.
//!
//! What is not covered: a replica whose number is too low (see
//! [`vtop_broker::fencing_epochs::KnownEpochs`]), a replica of an older release,
//! which does not tell its number, and a node that restarts between its grant and
//! the record of its promotion, while the lease still runs. It goes on under that
//! grant. Once the promotion is recorded it does not: metadata takes no second
//! one for an epoch, so the node lets the lease run out and campaigns.

use super::*;
use tokio::time::Instant;
use vtop_broker::replication::HighestEpoch;

/// What one replica says about the epochs it knows. Nothing is fenced for it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct EpochAnswer {
    pub node_uuid: Uuid,
    /// Where its log ends; `None` for this node while it has no role.
    pub next_offset: Option<u64>,
    /// The last epoch of its history, `None` when it has no history.
    pub last_epoch: Option<u64>,
    pub highest: HighestEpoch,
}

impl EpochAnswer {
    /// Whether a promotion could count this replica. Its lineage is not judged
    /// here: the fence does that, after it has cut what nobody acknowledged.
    fn may_vote(&self) -> bool {
        self.next_offset
            .is_some_and(|end| end == 0 || self.last_epoch.is_some())
    }

    /// The highest epoch it knows, `None` when it cannot tell. A replica of an
    /// older release does not say a number, and the last epoch of its history
    /// has to do.
    fn number(&self) -> Option<u64> {
        let last = self.last_epoch.unwrap_or(0);
        match self.highest {
            HighestEpoch::AtLeast(epoch) => Some(epoch.max(last)),
            HighestEpoch::Unknown => None,
            HighestEpoch::NotTold => self.may_vote().then_some(last),
        }
    }

    fn holds_records(&self) -> bool {
        self.next_offset != Some(0)
    }
}

/// Whether the answers so far are all that is needed. This has a name because
/// `async_trait` would give the `&` inside of it the lifetime of the whole call.
pub type Enough<'a> = &'a (dyn Fn(&[EpochAnswer]) -> bool + Send + Sync);

/// What the answers come to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Count {
    /// Whether a request may follow: a majority could vote, and the answers with
    /// a number share a member with every majority.
    enough: bool,
    /// The highest epoch that may have been used.
    used: u64,
}

/// Count the `answers` of a set of `size` replicas.
///
/// An epoch was used if somebody led under it, and nobody leads without a
/// majority that follows. So `x` may have been used if the replicas that name
/// `x` or more and the ones that did not say anything about it make a majority.
/// The second are those that were not heard, that cannot tell, and that hold no
/// records, since such a replica may have lost its disk. One wrong number does
/// not count then, as long as the others are heard.
///
/// That is true only if somebody of every majority is among those that told a
/// number, so `size - majority + 1` of them are needed. In a set of an odd size
/// that is a majority. In a pair it is one, which matters: a replica that cannot
/// tell would otherwise stop a pair for good.
fn count(answers: &[EpochAnswer], size: usize, me: Uuid, empty: &EmptyReplicas) -> Count {
    let majority = crate::promotion::majority(size);
    let voters: Vec<HeldBy> = answers
        .iter()
        .filter(|answer| answer.may_vote())
        .map(|answer| HeldBy {
            node: answer.node_uuid,
            offset: answer.next_offset.unwrap_or(0),
            is_provable: true,
        })
        .collect();
    let left_out = empty.left_out(me, &voters);
    let named: Vec<(&EpochAnswer, u64)> = answers
        .iter()
        .filter_map(|answer| Some((answer, answer.number()?)))
        .collect();
    let telling = named
        .iter()
        .filter(|(answer, _)| {
            answer.may_vote() && (answer.holds_records() || *empty == EmptyReplicas::Counted)
        })
        .count();
    let with_records = |epoch: u64| {
        named
            .iter()
            .filter(|(answer, number)| answer.holds_records() && *number >= epoch)
            .count()
    };
    let silent = size.saturating_sub(with_records(0));
    let used = named
        .iter()
        .map(|(_, number)| *number)
        .filter(|epoch| with_records(*epoch) + silent >= majority)
        .max()
        .unwrap_or(0);
    Count {
        enough: voters.len() - left_out.len() >= majority && telling > size - majority,
        used,
    }
}

/// What a grant of this process is held against.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum Basis {
    /// It has asked nobody yet. A lease it finds is from before its start.
    #[default]
    NotAsked,
    /// It asked nobody, because its own log has records and no history.
    WithoutAHistory,
    /// The epochs up to this one may have been used.
    Above(u64),
}

/// What the agent remembers of the replicas' answers and of its last request.
#[derive(Debug, Default)]
pub(super) struct UsedEpochs {
    /// The other replicas' last answers, for a round that hears too few. Never
    /// one that cannot tell: that one is asked again.
    kept: Vec<(EpochAnswer, Instant)>,
    /// The epoch metadata named last.
    recorded: u64,
    basis: Basis,
    /// Who named the epoch of `basis` or a higher one.
    named_by: Vec<Uuid>,
    /// The grant that was held against `basis` and stands. No other does: what
    /// the replicas said before a grant says nothing about a later one.
    cleared: Option<u64>,
    /// Whether this node could not tell its own highest epoch when it asked, and
    /// everybody else that answered told a number: see
    /// [`LeaseAgent::settle_own_epoch`].
    own_can_be_settled: bool,
}

impl UsedEpochs {
    /// What a round read of the range's epoch; `None` when it could not read it.
    /// Metadata may be restored while it cannot be read, and it was if its epoch
    /// went back, so what the replicas said before says nothing any more.
    pub(super) fn metadata_says(&mut self, recorded: Option<u64>) {
        if recorded.is_none_or(|recorded| recorded < self.recorded) {
            self.kept.clear();
        }
        self.recorded = recorded.unwrap_or(self.recorded);
    }

    /// Fill `heard` up with what was heard in the last rounds, at most `age` ago.
    fn complete(&mut self, heard: &mut Vec<EpochAnswer>, me: Uuid, age: Duration) {
        let now = Instant::now();
        self.kept.retain(|(kept, at)| {
            now.saturating_duration_since(*at) <= age
                && heard
                    .iter()
                    .all(|answer| answer.node_uuid != kept.node_uuid)
        });
        let fresh = heard
            .iter()
            .filter(|answer| answer.node_uuid != me && answer.number().is_some())
            .map(|answer| (*answer, now))
            .collect::<Vec<_>>();
        heard.extend(self.kept.iter().map(|(answer, _)| *answer));
        self.kept.extend(fresh);
    }
}

impl LeaseAgent {
    /// The replicas this node would need, unless it is a range of one.
    fn others_to_ask(&self) -> Option<Arc<dyn QuorumProbe>> {
        let probe = self.promoter.probe.clone()?;
        (probe.replication_factor() > 1).then_some(probe)
    }

    /// Whether this node may go on under the grant `fencing_epoch`.
    pub(super) fn grant_stands(&mut self, fencing_epoch: u64) -> bool {
        let Some(probe) = self.others_to_ask() else {
            return true;
        };
        let used = &mut self.used_epochs;
        if let Some(cleared) = used.cleared {
            return cleared == fencing_epoch;
        }
        match used.basis {
            Basis::Above(highest) if fencing_epoch <= highest => return false,
            // Not cleared: the history it lacks may come while it holds this
            // grant, and then it has to ask first.
            Basis::WithoutAHistory => return !probe.candidate_history_is_provable(),
            Basis::NotAsked | Basis::Above(_) => {}
        }
        used.cleared = Some(fencing_epoch);
        true
    }

    /// Take the lease that `view` shows as free, or as this node's own under a
    /// grant that does not stand, at an epoch that was not used. `None` when the
    /// node leaves the lease alone, or did not get it.
    pub(super) async fn take_an_unused_epoch(
        &mut self,
        view: &vtop_meta::AdminReadRangeLeaseResponse,
    ) -> Result<Option<(u64, LeaseExpiry)>, String> {
        let mut generation = view.range_generation;
        let Some(probe) = self.others_to_ask() else {
            return self.acquire(generation).await;
        };
        // Always before the request: what the replicas say afterwards may name
        // the very grant it is for.
        let Some(basis) = self.ask_which_were_used(&probe, view.fencing_epoch).await? else {
            return Ok(None);
        };
        self.used_epochs.basis = basis;
        self.used_epochs.cleared = None;
        self.promoter.unchecked_epoch = None;
        loop {
            let granted = self.acquire(generation).await?;
            let Some((fencing_epoch, _)) = granted else {
                return Ok(None);
            };
            if basis == Basis::WithoutAHistory {
                self.promoter.unchecked_epoch = Some(fencing_epoch);
            }
            if self.grant_stands(fencing_epoch) {
                return Ok(granted);
            }
            let Basis::Above(used_epoch) = basis else {
                // Its history came just now. The next round finds this grant, and
                // asks the replicas.
                return Ok(None);
            };
            self.promoter.refusals.record_unused_epoch();
            if warn_due(&format!("lease-epoch-used-{}", self.range_uuid)) {
                tracing::warn!(
                    range = %self.range_uuid,
                    node = %self.node_uuid,
                    fencing_epoch,
                    used_epoch,
                    named_by = ?self.used_epochs.named_by,
                    "metadata granted this node an epoch that replicas of the range know already, \
                     so another leader may have used it. This node does not lead under it, and is \
                     taking a new one, until a grant is above used_epoch. In a new range this \
                     comes from a fencing_epoch above 0 in a replica's configuration, and nothing \
                     is wrong. Otherwise metadata was most likely restored from an older copy: \
                     see \"The metadata tier\" in docs/operate/backup-and-recovery.md"
                );
            }
            // A grant raises the generation by one. If anything else did too,
            // the next request is refused, and the next round reads the lease.
            generation += 1;
        }
    }

    /// Ask the replicas which epochs were used. `None` when this node has to
    /// leave the lease alone; the log and the metrics then say so.
    async fn ask_which_were_used(
        &mut self,
        probe: &Arc<dyn QuorumProbe>,
        recorded: u64,
    ) -> Result<Option<Basis>, String> {
        self.used_epochs.own_can_be_settled = false;
        let has_a_history = probe.candidate_history_is_provable();
        if !has_a_history && self.promoter.attestation_here().await.is_none() {
            return Ok(Some(Basis::WithoutAHistory));
        }
        // Whether a replica without records counts depends on the recorded set,
        // and before its first campaign a node has not read it.
        self.promoter.recorded_replica_set = self.read_recorded_replica_set().await?;
        let (answers, count) = self.hear_the_replicas(probe, recorded).await;
        let used = if has_a_history && count.enough {
            count.used
        } else if !has_a_history || self.promoter.attestation_here().await.is_some() {
            // The operator named this node's log, and accepts what that can
            // lose. The grant has to be above every epoch that is known.
            let known = answers.iter().filter_map(EpochAnswer::number).max();
            known.unwrap_or(0)
        } else {
            self.leave_it_without_a_majority(probe, recorded, &answers);
            return Ok(None);
        };
        self.used_epochs.named_by = answers
            .iter()
            .filter(|answer| used > 0 && answer.number() >= Some(used))
            .map(|answer| answer.node_uuid)
            .collect();
        if used.saturating_sub(recorded) > EPOCH_CLIMB_LIMIT {
            self.leave_it_out_of_reach(recorded, used);
            return Ok(None);
        }
        let says = |answer: &EpochAnswer, highest| answer.highest == highest;
        // The limit of `settle_own_epoch`.
        self.used_epochs.own_can_be_settled = has_a_history
            && count.enough
            && !answers
                .iter()
                .any(|answer| says(answer, HighestEpoch::NotTold))
            && answers.iter().any(|answer| {
                answer.node_uuid == self.node_uuid && says(answer, HighestEpoch::Unknown)
            });
        Ok(Some(Basis::Above(used)))
    }

    /// What the replicas say within half of what is left of the round. A
    /// majority that holds records is enough, as long as metadata can get above
    /// what it names; otherwise everybody is heard who can be.
    async fn hear_the_replicas(
        &mut self,
        probe: &Arc<dyn QuorumProbe>,
        recorded: u64,
    ) -> (Vec<EpochAnswer>, Count) {
        let size = probe.replication_factor();
        let me = self.node_uuid;
        let empty = self.promoter.empty_replicas_foreseen();
        let settled = |answers: &[EpochAnswer]| {
            let count = count(answers, size, me, &empty);
            count.enough
                && count.used.saturating_sub(recorded) <= EPOCH_CLIMB_LIMIT
                && answers.iter().all(EpochAnswer::holds_records)
        };
        let budget = self.round_clock.remaining().map(|left| left / 2);
        let mut answers = probe.known_epochs(budget, &settled).await;
        self.used_epochs
            .complete(&mut answers, me, self.config.lease_duration);
        let count = count(&answers, size, me, &empty);
        (answers, count)
    }

    /// An operator's grant cannot be taken anew, so all this node can do about
    /// one that is too low is to say so. Once for each grant.
    pub(super) async fn judge_an_operators_grant(&mut self, fencing_epoch: u64) {
        let Some(probe) = self.others_to_ask() else {
            return;
        };
        if self.used_epochs.cleared.replace(fencing_epoch) == Some(fencing_epoch) {
            return;
        }
        let (answers, count) = self.hear_the_replicas(&probe, fencing_epoch).await;
        // The replicas may know this grant already.
        if count.enough && count.used > fencing_epoch {
            tracing::warn!(
                range = %self.range_uuid,
                node = %self.node_uuid,
                fencing_epoch,
                used_epoch = count.used,
                ?answers,
                "the range was granted to this node by an operator, at an epoch below one that \
                 replicas of the range know, so another leader may have used it. Metadata was most \
                 likely restored from an older copy: see \"The metadata tier\" in \
                 docs/operate/backup-and-recovery.md"
            );
        }
    }

    /// This node leads at `fencing_epoch`. If it could not tell its own highest
    /// epoch, because the file with its last leader's history is damaged, it can
    /// from now on: it was counted as not heard when it asked, so nobody had a
    /// majority at this epoch or a higher one, whatever that file named.
    ///
    /// LIMIT: not when a replica of an older release was among the answers that
    /// counted. It does not tell a number, and the last epoch of its history can
    /// be lower than one it followed. What the file named may then have had a
    /// majority after all, so the file stays, and this node goes on saying that
    /// it cannot tell.
    pub(super) fn settle_own_epoch(&mut self, fencing_epoch: u64) {
        let used = &mut self.used_epochs;
        if !used.own_can_be_settled || used.cleared != Some(fencing_epoch) {
            return;
        }
        let Some(probe) = &self.promoter.probe else {
            return;
        };
        match probe.drop_refused_lineage(fencing_epoch) {
            Ok(dropped) => {
                used.own_can_be_settled = false;
                if dropped {
                    tracing::info!(
                        range = %self.range_uuid,
                        node = %self.node_uuid,
                        fencing_epoch,
                        "this node's file fencing-epochs.leader could not be read. It leads now, \
                         so the file is not needed any more and was emptied"
                    );
                }
            }
            // Between two roles, or on a full disk: the next round tries again.
            Err(problem) => tracing::debug!(
                range = %self.range_uuid,
                fencing_epoch,
                %problem,
                "the damaged file fencing-epochs.leader could not be emptied yet"
            ),
        }
    }

    /// Count a round without a request, as [`Self::withhold_campaign`] does, so
    /// that an alert stays up for as long as the range has no leader.
    fn count_as_refused(&mut self, reason: vtop_meta::PromotionRefusal) {
        self.campaign_withheld = true;
        self.promoter.refusals.record(reason);
    }

    fn leave_it_without_a_majority(
        &mut self,
        probe: &Arc<dyn QuorumProbe>,
        recorded_epoch: u64,
        answers: &[EpochAnswer],
    ) {
        let majority = crate::promotion::majority(probe.replication_factor());
        self.count_as_refused(if answers.len() >= majority {
            vtop_meta::PromotionRefusal::LineageUnproven
        } else {
            vtop_meta::PromotionRefusal::QuorumUnavailable
        });
        if !warn_due(&format!("lease-epochs-unknown-{}", self.range_uuid)) {
            return;
        }
        let those = |which: fn(&EpochAnswer) -> bool| -> Vec<Uuid> {
            let those = answers.iter().filter(|answer| which(answer));
            those.map(|answer| answer.node_uuid).collect()
        };
        let mut not_heard = probe.members().unwrap_or_default();
        not_heard.retain(|node| answers.iter().all(|answer| answer.node_uuid != *node));
        let cannot_tell = those(|answer| answer.highest == HighestEpoch::Unknown);
        let without_records = those(|answer| !answer.holds_records());
        let about_the_damage = if cannot_tell.is_empty() {
            ""
        } else {
            "One that stays in cannot_tell has a file fencing-epochs.leader in its data directory \
             that is damaged, or an epoch history that is broken. The next leader puts the first \
             right by itself; the second needs `vtopctl node repair` once there is a leader. "
        };
        let last_resort = if without_records.is_empty() {
            "If none of them can come back, the last resort is `vtopctl node promote-unproven` \
             while a majority of the replicas runs. It loses every record that the replica it \
             names does not hold (docs/PRODUCTION_HA.md)"
        } else {
            self.promoter.empty_replica_remedy()
        };
        tracing::warn!(
            range = %self.range_uuid,
            node = %self.node_uuid,
            recorded_epoch,
            majority,
            ?not_heard,
            ?cannot_tell,
            ?without_records,
            "the range has no leader and this replica is not campaigning for it: too few replicas \
             answer, or can say which epochs were used. It asks them again in every round, and \
             campaigns as soon as enough of them do. Start the replicas in not_heard that still \
             have the disk they had, and nothing else is needed. {about_the_damage}{last_resort}"
        );
    }

    fn leave_it_out_of_reach(&mut self, recorded_epoch: u64, held_epoch: u64) {
        self.count_as_refused(vtop_meta::PromotionRefusal::QuorumUnavailable);
        if !warn_due(&format!("lease-epoch-out-of-reach-{}", self.range_uuid)) {
            return;
        }
        tracing::error!(
            range = %self.range_uuid,
            node = %self.node_uuid,
            recorded_epoch,
            held_epoch,
            epochs_behind = held_epoch - recorded_epoch,
            limit = EPOCH_CLIMB_LIMIT,
            named_by = ?self.used_epochs.named_by,
            "replicas of this range hold a much newer epoch than metadata has granted, and it is \
             too far for this replica to campaign up to: that would use up the replicas' epoch \
             histories. The range has no leader until an operator acts. If metadata was replaced \
             by an older or a new copy, stop the data nodes and restore the metadata they \
             followed (docs/PRODUCTION_HA.md). If not, the epoch in named_by is wrong: start all \
             replicas of the range, and once one leads, rebuild the replica in named_by from it \
             with `vtopctl node repair`. In a new range that holds no records, set fencing_epoch \
             in that replica's configuration to 0 and remove its empty data directory"
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const ME: Uuid = Uuid::from_u128(1);

    fn answer(node: u128, records: u64, last: Option<u64>, highest: HighestEpoch) -> EpochAnswer {
        EpochAnswer {
            node_uuid: Uuid::from_u128(node),
            next_offset: Some(records),
            last_epoch: last,
            highest,
        }
    }

    /// A replica with records whose history ends with the epoch it names.
    fn names(node: u128, epoch: u64) -> EpochAnswer {
        answer(node, 9, Some(epoch), HighestEpoch::AtLeast(epoch))
    }

    fn cannot_tell(node: u128) -> EpochAnswer {
        answer(node, 9, Some(1), HighestEpoch::Unknown)
    }

    /// An epoch counts as used unless enough replicas were heard that do not
    /// name it, and a request needs a majority that could vote for it.
    #[test]
    fn an_epoch_counts_as_used_when_a_majority_may_have_followed_it() {
        use HighestEpoch::{AtLeast, NotTold, Unknown};
        let empty = |node, epoch| answer(node, 0, None, AtLeast(epoch));
        let known = &EmptyReplicas::NotCounted;
        let new = &EmptyReplicas::Counted;
        let cases = vec![
            ("alone", vec![names(1, 5)], 3, known, false, 5),
            (
                "two of three",
                vec![names(1, 5), names(2, 8)],
                3,
                known,
                true,
                8,
            ),
            (
                "one name that two do not know",
                vec![names(1, 5), names(2, 900), names(3, 5)],
                3,
                known,
                true,
                5,
            ),
            (
                "the third holds no records, and may have known it",
                vec![names(1, 5), names(2, 8), empty(3, 0)],
                3,
                known,
                true,
                8,
            ),
            (
                "one that lost its disk is no voter",
                vec![names(1, 5), empty(2, 0)],
                3,
                known,
                false,
                5,
            ),
            (
                "a new range",
                vec![empty(1, 0), empty(2, 0)],
                3,
                new,
                true,
                0,
            ),
            (
                "a new range that starts at 1",
                vec![empty(1, 1), empty(2, 1)],
                3,
                new,
                true,
                1,
            ),
            (
                "one that cannot tell votes, and is not counted",
                vec![names(1, 5), cannot_tell(2)],
                3,
                known,
                false,
                5,
            ),
            (
                "it does not matter beside two that can",
                vec![cannot_tell(1), names(2, 5), names(3, 7)],
                3,
                known,
                true,
                7,
            ),
            (
                "in a pair one number is enough",
                vec![cannot_tell(1), names(2, 5)],
                2,
                known,
                true,
                5,
            ),
            (
                "and none is not",
                vec![cannot_tell(1), cannot_tell(2)],
                2,
                known,
                false,
                0,
            ),
            (
                "records without a history",
                vec![names(1, 5), answer(2, 9, None, Unknown)],
                3,
                known,
                false,
                5,
            ),
            (
                "an older release has the last epoch of its history",
                vec![names(1, 5), answer(2, 9, Some(7), NotTold)],
                3,
                known,
                true,
                7,
            ),
            (
                "an epoch that is not in the history",
                vec![names(1, 5), answer(2, 9, Some(5), AtLeast(8))],
                3,
                known,
                true,
                8,
            ),
            (
                "three of five, and the other two may know it",
                vec![names(1, 5), names(2, 5), names(3, 8)],
                5,
                known,
                true,
                8,
            ),
            (
                "four of five",
                vec![names(1, 5), names(2, 5), names(3, 8), names(4, 5)],
                5,
                known,
                true,
                5,
            ),
        ];
        for (case, answers, size, rule, enough, used) in cases {
            let expected = Count { enough, used };
            assert_eq!(count(&answers, size, ME, rule), expected, "{case}");
        }
    }

    /// An answer is kept for a round that hears fewer, up to its age. One that
    /// cannot tell is not, a newer one takes its place, and all of them go when
    /// metadata cannot be read or its epoch goes back.
    #[tokio::test(start_paused = true)]
    async fn answers_are_kept_until_they_are_old_or_metadata_may_have_been_restored() {
        let age = Duration::from_secs(3);
        let with = |used: &mut UsedEpochs, mut heard: Vec<EpochAnswer>| {
            used.complete(&mut heard, ME, age);
            heard
        };
        let mut used = UsedEpochs::default();
        used.metadata_says(Some(5));
        let first = vec![names(1, 5), names(2, 6), cannot_tell(3)];
        assert_eq!(with(&mut used, first.clone()), first);
        tokio::time::advance(age).await;
        let alone = vec![names(1, 5)];
        assert_eq!(with(&mut used, alone.clone()), [names(1, 5), names(2, 6)]);
        let newer = vec![names(1, 5), names(2, 7)];
        assert_eq!(with(&mut used, newer.clone()), newer);
        assert_eq!(with(&mut used, alone.clone()), newer);
        tokio::time::advance(age + Duration::from_millis(1)).await;
        assert_eq!(with(&mut used, alone.clone()), alone);

        for (case, recorded, kept) in [
            ("the same", Some(5), true),
            ("a new grant", Some(6), true),
            ("restored", Some(4), false),
            ("not read", None, false),
        ] {
            let mut used = UsedEpochs::default();
            used.metadata_says(Some(5));
            with(&mut used, newer.clone());
            used.metadata_says(recorded);
            let expected = if kept { &newer } else { &alone };
            assert_eq!(with(&mut used, alone.clone()), *expected, "{case}");
        }
    }
}
