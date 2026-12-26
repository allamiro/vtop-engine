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
//! one, up to [`EPOCH_CLIMB_LIMIT`] of them. Without enough answers to the same
//! question it makes no request at all, and asks again in its next round.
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
//!
//! Nor is it covered that somebody else leads and metadata is restored, both
//! between the answers and the grant of one round. The restore brings the range's
//! generation back too, so metadata takes the request as if nothing had happened.

use super::*;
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

/// The replicas among `answers` that a promotion of `me` could count.
fn voters(answers: &[EpochAnswer], me: Uuid, empty: &EmptyReplicas) -> Vec<HeldBy> {
    let mut voters: Vec<HeldBy> = answers
        .iter()
        .filter(|answer| answer.may_vote())
        .map(|answer| HeldBy {
            node: answer.node_uuid,
            offset: answer.next_offset.unwrap_or(0),
            is_provable: true,
        })
        .collect();
    let left_out = empty.left_out(me, &voters);
    voters.retain(|voter| !left_out.contains(&voter.node));
    voters
}

/// Whether enough replicas would vote for a node, by where their logs end.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Votes {
    /// Nothing heard so far says that they would not.
    Enough,
    /// Some hold more, and it depends on those that were not heard yet.
    Open,
    /// Too many hold more. A campaign would be refused, unless its fence cuts what
    /// they hold more, because nobody acknowledged that.
    TooFew,
}

fn votes_for(me: Uuid, answers: &[EpochAnswer], size: usize, empty: &EmptyReplicas) -> Votes {
    let voters = voters(answers, me, empty);
    let Some(own) = voters.iter().find(|voter| voter.node == me) else {
        return Votes::Enough;
    };
    let hold_more = voters.iter().filter(|voter| voter.offset > own.offset);
    let hold_more = hold_more.count();
    let at_or_below = voters.len() - hold_more;
    let not_heard = size.saturating_sub(answers.len());
    let majority = crate::promotion::majority(size);
    if hold_more == 0 || at_or_below >= majority {
        Votes::Enough
    } else if at_or_below + not_heard >= majority {
        Votes::Open
    } else {
        Votes::TooFew
    }
}

/// Count the `answers` of a set of `size` replicas.
///
/// An epoch was used if somebody led under it, and nobody leads without a
/// majority that follows. So `x` may have been used if the replicas that name
/// `x` or more and the ones that did not say anything about it make a majority.
/// The second are those that were not heard, that cannot tell, and that hold no
/// records, since such a replica may have lost its disk. A number that only one
/// replica names does not count then, as long as the others are heard.
///
/// That is true only if somebody of every majority is among those that told a
/// number, so `size - majority + 1` of them are needed. In a set of an odd size
/// that is a majority. In a pair it is one, which matters: a replica that cannot
/// tell would otherwise stop a pair for good.
fn count(answers: &[EpochAnswer], size: usize, me: Uuid, empty: &EmptyReplicas) -> Count {
    let majority = crate::promotion::majority(size);
    let voters = voters(answers, me, empty);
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
        enough: voters.len() >= majority && telling > size - majority,
        used,
    }
}

/// [`count`] for the promotion crash sweep, whose replicas never lose a disk.
#[cfg(test)]
pub(crate) fn used_epoch(answers: &[EpochAnswer], size: usize, me: Uuid) -> Option<u64> {
    let count = count(answers, size, me, &EmptyReplicas::Counted);
    count.enough.then_some(count.used)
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

/// What the agent remembers of its last question and of its last request. Not the
/// answers: metadata may be restored between two rounds, and somebody else may
/// have led since. An answer shows which epochs are known, never that a higher one
/// was not used later.
#[derive(Debug, Default)]
pub(super) struct UsedEpochs {
    basis: Basis,
    /// The highest number that this process ever heard from a replica, itself
    /// included. Only for a node that an operator named: it does without a
    /// majority, so nothing else speaks for a replica that is gone by then.
    highest_heard: u64,
    /// Who named the epoch of `basis` or a higher one.
    named_by: Vec<Uuid>,
    /// The grant that was held against `basis` and stands. No other does: what
    /// the replicas said before a grant says nothing about a later one.
    cleared: Option<u64>,
    /// Whether this node could not tell its own highest epoch when it asked, and
    /// everybody else that answered told a number: see
    /// [`LeaseAgent::settle_own_epoch`].
    own_can_be_settled: bool,
    /// Whether the replicas that answered and do not hold more than this node
    /// are too few to elect it: see [`LeaseAgent::gives_way`].
    others_hold_more: bool,
    /// Whether enough replicas answered to tell every epoch that was used. Not
    /// for a lease from before this process started, and not for an attested node
    /// that did without them.
    enough_told: bool,
    /// The epoch of the lapsed lease that it left to them last.
    gave_way_at: Option<u64>,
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
        if !used.enough_told {
            self.promoter.unasked_epoch = Some(fencing_epoch);
        }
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
        // Also if it makes no request now: one that a killed process of this node
        // had sent may still be granted.
        self.used_epochs.basis = basis;
        self.used_epochs.cleared = None;
        self.promoter.unchecked_epoch = None;
        self.promoter.unasked_epoch = None;
        if self.gives_way(view.fencing_epoch).await {
            return Ok(None);
        }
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
            } else {
                // Each of them, so that the log says what became of every epoch.
                tracing::info!(
                    range = %self.range_uuid,
                    node = %self.node_uuid,
                    fencing_epoch,
                    used_epoch,
                    "metadata granted this node an epoch that replicas of the range know already, \
                     and it is taking the next one"
                );
            }
            // A grant raises the generation by one. If anything else did too,
            // the next request is refused, and the next round reads the lease.
            generation += 1;
        }
    }

    /// Whether this node leaves the free lease to the replicas that hold more, for
    /// [`QUORUM_MISS_STEP_BACK_ROUNDS`] polls. Its own promotion would be refused,
    /// and nobody could lead until its lease has run out. Several such nodes could
    /// do that one after the other, before the one that can lead has its turn.
    ///
    /// Once for each lapsed epoch and no longer: the others may be unable to take
    /// the lease, or hold only records that nobody acknowledged. Not if an operator
    /// named this node.
    async fn gives_way(&mut self, lapsed: u64) -> bool {
        if !self.used_epochs.others_hold_more
            || self.used_epochs.gave_way_at == Some(lapsed)
            || self.promoter.attestation_here().await.is_some()
        {
            return false;
        }
        self.used_epochs.gave_way_at = Some(lapsed);
        self.campaign_hold_off_rounds = QUORUM_MISS_STEP_BACK_ROUNDS;
        self.campaign_withheld = true;
        tracing::debug!(
            range = %self.range_uuid,
            rounds = QUORUM_MISS_STEP_BACK_ROUNDS,
            "leaving the free lease to the replicas that hold more records than this one"
        );
        true
    }

    /// Ask the replicas which epochs were used. `None` when this node has to
    /// leave the lease alone; the log and the metrics then say so.
    async fn ask_which_were_used(
        &mut self,
        probe: &Arc<dyn QuorumProbe>,
        recorded: u64,
    ) -> Result<Option<Basis>, String> {
        self.used_epochs.own_can_be_settled = false;
        self.used_epochs.others_hold_more = false;
        self.used_epochs.enough_told = false;
        let has_a_history = probe.candidate_history_is_provable();
        if !has_a_history && self.promoter.attestation_here().await.is_none() {
            return Ok(Some(Basis::WithoutAHistory));
        }
        // Whether a replica without records counts depends on the recorded set,
        // and before its first campaign a node has not read it.
        self.promoter.recorded_replica_set = self.read_recorded_replica_set().await?;
        let (answers, count) = self.hear_the_replicas(probe, recorded).await;
        self.used_epochs.enough_told = count.enough;
        let used = if has_a_history && count.enough {
            count.used
        } else if !has_a_history || self.promoter.attestation_here().await.is_some() {
            // The operator named this node's log, and accepts what that can
            // lose. The grant has to be above every epoch that is known, or was
            // in an earlier round.
            self.used_epochs.highest_heard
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
    /// what it names, and nobody in it holds more than this node; otherwise
    /// everybody is heard who can be.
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
                && votes_for(me, answers, size, &empty) != Votes::Open
        };
        let budget = self.round_clock.remaining().map(|left| left / 2);
        let answers = probe.known_epochs(budget, &settled).await;
        // One that was asked and did not answer will not vote either. It is most
        // likely the leader that is gone.
        self.used_epochs.others_hold_more = votes_for(me, &answers, size, &empty) != Votes::Enough;
        let heard = answers.iter().filter_map(EpochAnswer::number).max();
        let heard = heard.unwrap_or(0);
        self.used_epochs.highest_heard = self.used_epochs.highest_heard.max(heard);
        let count = count(&answers, size, me, &empty);
        (answers, count)
    }

    /// An operator's grant cannot be taken anew, so all this node can do about
    /// one that is too low is to say so. Once for each grant, and not before
    /// enough replicas have answered.
    pub(super) async fn judge_an_operators_grant(&mut self, fencing_epoch: u64) {
        let Some(probe) = self.others_to_ask() else {
            return;
        };
        // Nobody asked before this grant, and an answer now may name the grant
        // itself.
        self.promoter.unasked_epoch = Some(fencing_epoch);
        if self.used_epochs.cleared == Some(fencing_epoch) {
            return;
        }
        let (answers, count) = self.hear_the_replicas(&probe, fencing_epoch).await;
        if !count.enough {
            if warn_due(&format!("lease-operator-epoch-{}", self.range_uuid)) {
                tracing::warn!(
                    range = %self.range_uuid,
                    node = %self.node_uuid,
                    fencing_epoch,
                    ?answers,
                    "the range was granted to this node by an operator, and too few replicas \
                     answer or can say whether its epoch was used before. This node asks them \
                     again in every round. Start the replicas that are not in answers"
                );
            }
            return;
        }
        self.used_epochs.cleared = Some(fencing_epoch);
        // The replicas may know this grant already.
        if count.used > fencing_epoch {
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
        let way_out = way_out(
            !cannot_tell.is_empty(),
            (!without_records.is_empty()).then(|| self.promoter.empty_replica_remedy()),
        );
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
             campaigns as soon as enough of them do. {way_out}"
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
             followed (docs/PRODUCTION_HA.md). If that is not possible, start all replicas of the \
             range, and once one leads, rebuild each replica in named_by from it with \
             `vtopctl node repair`. In a new range that holds no records, set fencing_epoch \
             in that replica's configuration to 0 and remove its empty data directory"
        );
    }
}

/// What ends a range without a leader where too few replicas can tell, in the
/// order to try it. `empty` is the advice for a replica that lost its records.
fn way_out(one_cannot_tell: bool, empty: Option<&str>) -> String {
    let damage = if one_cannot_tell {
        "A replica that stays in cannot_tell has a damaged file fencing-epochs.leader in its data \
         directory, or a broken epoch history. The next leader writes that file anew by itself. A \
         broken history needs `vtopctl node repair` once there is a leader. "
    } else {
        ""
    };
    let last_resort = empty.unwrap_or(
        "Only if they are lost for good, use `vtopctl node promote-unproven` while a majority of \
         the replicas runs. It loses every record that the replica it names does not hold \
         (docs/PRODUCTION_HA.md)",
    );
    format!(
        "Start the replicas in not_heard that still have the disk they had, and nothing else is \
         needed. {damage}{last_resort}"
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The line of the node that would campaign names the damaged file, the cheap
    /// way out first, and the one that can lose records last.
    #[test]
    fn the_way_out_names_the_damaged_file_and_the_last_resort_last() {
        let line = way_out(true, None);
        let mut from = 0;
        for part in [
            "Start the replicas in not_heard",
            "a damaged file fencing-epochs.leader",
            "The next leader writes that file anew",
            "Only if they are lost for good, use `vtopctl node promote-unproven`",
        ] {
            let at = line[from..].find(part);
            from += at.unwrap_or_else(|| panic!("{part:?} is missing after {from}: {line}"));
        }
        assert!(!way_out(false, None).contains("fencing-epochs.leader"));
        assert!(way_out(true, Some("the advice")).ends_with("the advice"));
    }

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

    /// While some were not heard yet, the question goes on if it depends on them.
    #[test]
    fn a_replica_that_was_not_heard_leaves_the_question_open() {
        use Votes::{Enough, Open, TooFew};
        let with = |node, records| answer(node, records, Some(1), HighestEpoch::AtLeast(1));
        let empty = |node| answer(node, 0, None, HighestEpoch::AtLeast(1));
        let no_history = |node| answer(node, 9, None, HighestEpoch::Unknown);
        let known = &EmptyReplicas::NotCounted;
        let new = &EmptyReplicas::Counted;
        for (case, answers, size, rule, expected) in [
            ("alone", vec![with(1, 5)], 3, known, Enough),
            ("the same", vec![with(1, 5), with(2, 5)], 3, known, Enough),
            (
                "one holds more",
                vec![with(1, 5), with(2, 8)],
                3,
                known,
                Open,
            ),
            (
                "and the third does not",
                vec![with(1, 5), with(2, 8), with(3, 5)],
                3,
                known,
                Enough,
            ),
            (
                "and the third does too",
                vec![with(1, 5), with(2, 8), with(3, 6)],
                3,
                known,
                TooFew,
            ),
            (
                "and the third has lost its disk",
                vec![with(1, 5), with(2, 8), empty(3)],
                3,
                known,
                TooFew,
            ),
            (
                "and the third has no history",
                vec![with(1, 5), with(2, 8), no_history(3)],
                3,
                known,
                TooFew,
            ),
            (
                "only one without a history does",
                vec![with(1, 5), with(2, 5), no_history(3)],
                3,
                known,
                Enough,
            ),
            ("a pair", vec![with(1, 5), with(2, 8)], 2, known, TooFew),
            (
                "a pair, ahead",
                vec![with(1, 8), with(2, 5)],
                2,
                known,
                Enough,
            ),
            (
                "its own disk was lost",
                vec![empty(1), with(2, 5), with(3, 8)],
                3,
                new,
                TooFew,
            ),
            ("a new range", vec![empty(1), empty(2)], 3, new, Enough),
            (
                "two of five hold more, and two were not heard",
                vec![with(1, 5), with(2, 8), with(3, 8)],
                5,
                known,
                Open,
            ),
            (
                "two of five hold more, and all were heard",
                vec![with(1, 5), with(2, 8), with(3, 5), with(4, 8), with(5, 2)],
                5,
                known,
                Enough,
            ),
            (
                "three of five hold more",
                vec![with(1, 5), with(2, 8), with(3, 8), with(4, 8)],
                5,
                known,
                TooFew,
            ),
        ] {
            assert_eq!(votes_for(ME, &answers, size, rule), expected, "{case}");
        }
    }
}
