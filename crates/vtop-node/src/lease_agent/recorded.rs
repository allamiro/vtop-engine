//! What metadata recorded of a range's replicas, and what this node does about it
//! when it stands for election (from v0.14.0, feature level 12).
//! [`vtop_meta::positions`] has what is recorded, and `crate::confirmed` the
//! replicas that hold less than they confirmed.
//!
//! The answers of a majority say what these replicas hold now. They do not say what
//! was acknowledged once, and a disk that went back does not know it either. The
//! record does, up to the last renewal that carried it. So this node reads it once its
//! own grant is in metadata, when nobody can add to it under an older epoch any more,
//! and measures its own log against it ([`RangeReplicaPositionsRecord::standing_of`]).
//!
//! It reads it BEFORE it fences anybody. A fence carries this node's history, and a
//! replica that receives it discards what that history shows to be replaced. A disk
//! that went back can show that of an acknowledged record: this node once wrote
//! another one there, under a newer epoch, which nobody else has. The last copy would
//! be gone before this node finds out that it lacks it, and then the others would
//! agree. So where anything that was recorded speaks against this node, or it ends
//! below the last boundary that was published, its fence carries no history, and nobody
//! discards a record for it ([`Promoter::may_cut_others`]). It sends the history to
//! those that answered, once their answers let it lead as the logs are: because a
//! majority agrees with it, or under the word of an operator, who may have named the
//! wrong replica ([`Promoter::ask_as_leader`]). Then a replica that answers and holds more
//! than this node, and was outvoted, does discard the rest.
//!
//! Not so the acknowledged records that an operator accepted as lost. That was said of
//! disks that were gone. If another replica answers and may have those records, by what is
//! on its disk, the acceptance is not used, whoever would vote for this node
//! ([`Promoter::holders`]). It stays for the next election. The replica with the records is
//! the one that has to lead. If it cannot, an operator stops it.
//!
//! What speaks against it:
//!
//! * It ends below the mark. The mark is part of the published floor, so the
//!   promotion is refused as one below that.
//! * It has another record than one that its leader wrote and a majority confirmed
//!   ([`Objection::Lacks`]). Metadata compares offsets only, so this node has to
//!   find that. Nothing but an operator who accepts the loss lets it lead, also not
//!   a plain attestation of its log.
//! * It has another name for the record at a mark that a later leader stated
//!   ([`Objection::MayLack`]). A replica of a release before v0.8.0 may have filed
//!   the same record under another epoch, so that is no proof. But it is what a
//!   replica looks like whose disk was put back to before its record was replaced.
//!   It leads once every replica has answered, each with a log that agrees with
//!   this one and none with more: then nobody has another record. Or an operator
//!   attests its log. A replica that has the recorded name has no objection to fear,
//!   and leads with any majority. What a digest of the last record would add is not
//!   enough: the same bytes can have been sent again to another leader, over records
//!   that are not the same.
//!
//! A mark whose epoch is not known is an offset and nothing more. An old copy with
//! another record at just that offset satisfies it, and its fence makes the others
//! discard theirs, unless a position below the mark has an epoch that this log does not
//! have there. Nor does anything here speak for a record that was confirmed after the
//! last renewal that reported.
//!
//! The only replica of a range asks the same before it serves. Nobody else could
//! have a record that it lacks, so only what is certain holds it back.

use super::{
    warn_due, Attested, FloorSource, LastBoundary, Promoter, Prospect, QuorumProbe, ReplicaPeek,
};
use crate::promotion::HeldBy;
use std::sync::Arc;
use uuid::Uuid;
use vtop_broker::fencing_epochs::EpochStart;
use vtop_meta::{
    Disagreement, EpochOf, PromotionAttestation, PromotionRefusal, RangeReplicaPositionsRecord,
    Standing,
};

/// Why this node does not lead although enough others would vote for it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Objection {
    /// It has another record than an acknowledged one.
    Lacks(Disagreement),
    /// It may have, and not every replica has shown that it agrees with it.
    MayLack(Disagreement),
}

/// What the live attestation comes to for this node in an election.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Word {
    /// There is none for this node, or not one that helps.
    None,
    /// It makes up for what refused this node.
    Helps,
    /// It accepts that records are lost, and another replica may have them.
    IsHeldBack,
}

/// Where the log of each of `replicas` that answered ends on its disk, and its history.
fn on_disk(replicas: &[ReplicaPeek]) -> Vec<(Uuid, u64, Vec<EpochStart>)> {
    let ends = replicas.iter().filter_map(|peek| {
        let end = peek.answer?.next_offset?;
        Some((peek.node_uuid, end, peek.epoch_starts.clone()))
    });
    ends.collect()
}

/// What an operator can do about [`Objection::Lacks`].
pub(super) const LACKS_REMEDY: &str =
    "Bring back a replica that holds the records, the last leader if you can. Once one leads, it \
     fills this node. If no disk has them any more, `vtopctl node accept-lost-records` shows what \
     is lost and lets an operator give it up (docs/operate/lost-replica-disk.md)";

/// And about [`Objection::MayLack`].
pub(super) const MAY_LACK_REMEDY: &str =
    "Bring back the replicas in not_in_agreement. This node leads once every replica answers and \
     agrees with it. `vtopctl node promote-unproven` for this node ends the wait too, and CAN \
     LOSE ACKNOWLEDGED RECORDS here: one of those replicas may hold them. Use it only if none of \
     them can come back (docs/operate/lost-replica-disk.md)";

/// The epoch that `history` gives the record at `offset`.
fn epoch_in(history: &[EpochStart], offset: u64) -> Option<u64> {
    let owner = history.iter().rev().find(|it| it.start_offset <= offset);
    owner.map(|owner| owner.epoch)
}

/// What was recorded, as it was read for one epoch, and how this node's log
/// compares with it.
#[derive(Clone, Debug, Default)]
pub(super) struct Recorded {
    /// The epoch it was read for, after this node was granted it.
    as_of: u64,
    pub(super) positions: Option<RangeReplicaPositionsRecord>,
    /// The last boundary that was published, as it was read with them. The floor is
    /// read after the fence, and is no lower.
    boundary: LastBoundary,
    standing: Option<Standing>,
    /// Where this node's log ended when it was compared.
    own_end: u64,
    /// Every replica answered, each with a log that agrees with this node's and
    /// none with more.
    everybody_agrees: bool,
    /// The ones that did not, where the members of the set are known by name.
    not_in_agreement: Vec<Uuid>,
}

impl Recorded {
    pub(super) fn read_for(
        epoch: u64,
        positions: Option<RangeReplicaPositionsRecord>,
        boundary: LastBoundary,
    ) -> Self {
        Self {
            as_of: epoch,
            positions,
            boundary,
            ..Self::default()
        }
    }

    /// Whether it was read for `epoch`. It does not change while that is the newest.
    pub(super) fn is_of(&self, epoch: u64) -> bool {
        self.as_of == epoch
    }

    pub(super) fn mark(&self) -> Option<u64> {
        self.positions.as_ref().map(|record| record.mark.offset)
    }

    /// How a log that ends at `end` with `history` compares with the record, by the rule
    /// that this node goes by itself. `None` if nothing was recorded.
    fn standing_of(&self, end: u64, history: &[EpochStart]) -> Option<Standing> {
        let epoch_of = |offset: u64| epoch_in(history, offset);
        let epoch_of: Option<EpochOf<'_>> = match history {
            [] => None,
            _ => Some(&epoch_of),
        };
        let record = self.positions.as_ref()?;
        Some(record.standing_of(end, epoch_of))
    }

    /// Whether a log that ends at `end` may have every acknowledged record up to
    /// `needed`: it reaches it, and its history does not show another record at a place
    /// that is known by its epoch. One without a history, or whose history does not reach
    /// down to there, does not show it.
    fn may_hold(&self, needed: u64, end: u64, history: &[EpochStart]) -> bool {
        let shows_another = matches!(
            self.standing_of(end, history),
            Some(Standing::AnotherRecord(Disagreement { own: Some(_), .. }))
        );
        end >= needed && !shows_another
    }

    /// Whether it is known to have them: the record at the mark was compared by its
    /// epoch, and nothing above the mark is known to be acknowledged.
    fn holds(&self, needed: u64, end: u64, history: &[EpochStart]) -> bool {
        let mark = self.positions.as_ref().map(|record| record.mark);
        let is_compared = mark.is_some_and(|mark| mark.epoch != 0 && mark.offset >= needed);
        is_compared
            && !history.is_empty()
            && self.standing_of(end, history) == Some(Standing::HoldsTheMark)
    }

    /// Compare a log that ends at `own_end`. `own`: its epoch history, `None` if it
    /// has records and no history.
    fn compare(&mut self, own_end: u64, own: Option<&[EpochStart]>) {
        let epoch_of = |offset: u64| epoch_in(own?, offset);
        let epoch_of: Option<EpochOf<'_>> = match own {
            Some(_) => Some(&epoch_of),
            None => None,
        };
        self.own_end = own_end;
        self.standing = self
            .positions
            .as_ref()
            .map(|record| record.standing_of(own_end, epoch_of));
    }

    /// What is against this node, as the last answers had it.
    pub(super) fn objection(&self) -> Option<Objection> {
        match self.standing? {
            Standing::AnotherRecord(found) => Some(Objection::Lacks(found)),
            Standing::AnotherName(found) if !self.everybody_agrees => {
                Some(Objection::MayLack(found))
            }
            _ => None,
        }
    }

    /// Whether this node's log, which ends at `own_end` now, could lead if every
    /// other replica agrees with it or not.
    fn may_lead(&self, own_end: u64, everybody_agrees: bool) -> bool {
        // It was filled since, and only an election compares it again.
        if own_end != self.own_end {
            return true;
        }
        match self.standing {
            Some(Standing::AnotherRecord(_)) => false,
            Some(Standing::AnotherName(_)) => everybody_agrees,
            _ => true,
        }
    }
}

impl Objection {
    /// As metadata records it, and counts it. The first is a node without the
    /// records up to the mark, like one that ends below it.
    pub(super) fn reason(self) -> PromotionRefusal {
        match self {
            Self::Lacks(_) => PromotionRefusal::BelowPublished,
            Self::MayLack(_) => PromotionRefusal::LineageUnproven,
        }
    }

    pub(super) fn remedy(self) -> &'static str {
        match self {
            Self::Lacks(_) => LACKS_REMEDY,
            Self::MayLack(_) => MAY_LACK_REMEDY,
        }
    }
}

impl std::fmt::Display for Objection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let (Self::Lacks(found) | Self::MayLack(found)) = self;
        let Disagreement {
            offset,
            recorded,
            own,
        } = found;
        let own = own.map_or("unknown".to_owned(), |epoch| epoch.to_string());
        write!(
            f,
            "its record before offset {offset} is of epoch {own}, and a majority confirmed one of \
             epoch {recorded} there. "
        )?;
        f.write_str(match self {
            Self::Lacks(_) => {
                "That is another record, so this node lacks acknowledged ones, and no attestation \
                 of its log makes up for that"
            }
            Self::MayLack(_) => {
                "The leader that reported it had not written it itself, so that may be two names \
                 for one record, or this node may lack acknowledged ones"
            }
        })
    }
}

impl Promoter {
    /// Read what was recorded for the verification at `fencing_epoch`, unless an
    /// earlier round of it did. `false`: metadata did not say, so nobody is fenced and
    /// the round ends.
    pub(super) async fn reads_what_is_recorded(&mut self, fencing_epoch: u64) -> bool {
        let Some(source) = self.floor.clone() else {
            return true;
        };
        if self.recorded.is_of(fencing_epoch) {
            return true;
        }
        match self.read_what_is_recorded(source, fencing_epoch).await {
            Ok(recorded) => {
                // The floor of an earlier election may be higher than what binds now: an
                // operator accepted a loss since, and another replica led. This is from
                // the last promotion, so it takes its place until the floor is read again.
                if let LastBoundary::At(boundary) = recorded.boundary {
                    self.published_floor = Some(boundary).max(recorded.mark());
                }
                self.recorded = recorded;
                true
            }
            Err(error) => {
                if warn_due(&format!("recorded-mark-unread-{}", self.range_uuid)) {
                    tracing::warn!(
                        range = %self.range_uuid,
                        fencing_epoch,
                        %error,
                        "refusing promotion this round: metadata did not say up to where this \
                         range's records were acknowledged, so this node cannot tell whether it \
                         still has them"
                    );
                }
                self.cut_short = Some(fencing_epoch);
                self.quorum_miss = true;
                self.suspended(fencing_epoch);
                false
            }
        }
    }

    async fn read_what_is_recorded(
        &self,
        source: Arc<dyn FloorSource>,
        epoch: u64,
    ) -> Result<Recorded, String> {
        // At the same time, so that the fence waits for one answer, not for two.
        let both =
            async { tokio::try_join!(source.read_positions(), source.read_last_boundary(epoch)) };
        let read = self.within_round(both).await;
        let (positions, boundary) = read.ok_or("the round's budget ran out")??;
        Ok(Recorded::read_for(epoch, positions, boundary))
    }

    /// Whether the others may discard records by this node's history at `epoch`, where
    /// its log ends at `log_end`: not if it ends below a boundary that was published, or
    /// anything that was recorded speaks against it, or that has not been read for that
    /// epoch. A node without a history sends none.
    pub(super) fn may_cut_others(&self, epoch: u64, log_end: u64, history: &[EpochStart]) -> bool {
        if self.floor.is_none() || history.is_empty() {
            return true;
        }
        // Both are from before the fence, so a boundary may be higher, but not lower. An
        // operator may have accepted since that the records up to an older one are lost.
        // Then this node asks once more, and nothing else comes of it.
        let published = match self.recorded.boundary {
            LastBoundary::FurtherBack => return false,
            LastBoundary::None => None,
            LastBoundary::At(boundary) => Some(boundary),
        };
        let published = self.published_floor.max(published);
        if published.is_some_and(|published| log_end < published) {
            return false;
        }
        let epoch_of = |offset: u64| epoch_in(history, offset);
        self.recorded.is_of(epoch)
            && self
                .recorded
                .positions
                .as_ref()
                .is_none_or(|recorded| recorded.agrees_with(log_end, &epoch_of))
    }

    /// This node's own epoch history, as its fence at `epoch` found it.
    pub(super) fn own_history(
        &self,
        probe: &dyn QuorumProbe,
        epoch: u64,
    ) -> (Vec<EpochStart>, Option<u64>) {
        let histories = probe.histories(epoch).into_iter();
        let own = histories
            .filter(|history| history.node_id == self.node_uuid)
            .map(|history| (history.epoch_starts, Some(history.next_offset)))
            .next();
        own.unwrap_or_default()
    }

    /// Measure this node against what was recorded, by the `answers` of a fence,
    /// before any of them was left out.
    pub(super) fn compare_with_the_record(&mut self, probe: &dyn QuorumProbe, answers: &[HeldBy]) {
        if self.recorded.positions.is_none() {
            return;
        }
        let Some(own) = answers.iter().find(|answer| answer.node == self.node_uuid) else {
            self.recorded.standing = None;
            return;
        };
        let (history, end) = self.own_history(probe, self.recorded.as_of);
        let history = own.is_provable.then_some(history.as_slice());
        self.recorded.compare(own.offset, history);
        self.recorded.own_end = end.unwrap_or(own.offset);
        self.recorded.everybody_agrees =
            crate::confirmed::is_all_there_is(probe.replication_factor(), own.offset, answers);
        let agrees = |node: &Uuid| {
            let mut agreeing = answers
                .iter()
                .filter(|answer| answer.is_provable && answer.offset <= own.offset);
            agreeing.any(|answer| answer.node == *node)
        };
        let members = probe.members().unwrap_or_default();
        self.recorded.not_in_agreement = members.into_iter().filter(|node| !agrees(node)).collect();
    }

    /// Whether this node could lead by where its log ends and by what was recorded,
    /// for a look at the replicas: as the last election found it, unless its log
    /// has changed since.
    pub(super) fn own_log_may_lead(&self, answers: &[HeldBy], replicas: usize) -> bool {
        let own = answers.iter().find(|answer| answer.node == self.node_uuid);
        let Some(own) = own.map(|answer| answer.offset) else {
            return true;
        };
        let everybody_agrees = crate::confirmed::is_all_there_is(replicas, own, answers);
        self.published_floor.is_none_or(|floor| own >= floor)
            && self.recorded.may_lead(own, everybody_agrees)
    }

    /// Whether `live` can be used here. One that accepts a loss is about the mark
    /// that the operator was shown, and records may have been confirmed after that.
    pub(super) fn covers_the_mark(&self, live: &PromotionAttestation) -> bool {
        let recorded = self.recorded.mark().unwrap_or(0);
        live.accepted_mark
            .is_none_or(|accepted| accepted.offset >= recorded)
    }

    /// Whether `live`, which names this node, makes up for what speaks against its log,
    /// which ends at `own_end`: one that accepts a loss for all that is missing, and a
    /// plain one where nothing is known to be missing. Whether the other replicas let this
    /// node lead under it is another matter.
    pub(super) fn makes_up_for_this_log(
        &self,
        live: &PromotionAttestation,
        own_end: Option<u64>,
    ) -> bool {
        let Some(own_end) = own_end else {
            return self.covers_the_mark(live);
        };
        let floor = self.published_floor.max(self.recorded.mark());
        // Filled since, and only an election compares it again.
        let is_as_it_was = own_end == self.recorded.own_end;
        let is_another = matches!(self.recorded.standing, Some(Standing::AnotherRecord(_)));
        let lacks_nothing = Some(own_end) >= floor && !(is_as_it_was && is_another);
        self.covers_the_mark(live) && (live.accepted_mark.is_some() || lacks_nothing)
    }

    /// The `others` that may have the acknowledged records that an operator accepted as
    /// lost, each with where its log ends on disk and its history. Nobody if the `own` log
    /// is known to have them as well: then nothing is lost if this node leads.
    fn may_have_the_records(
        &self,
        own: Option<(u64, &[EpochStart])>,
        others: impl IntoIterator<Item = (Uuid, u64, Vec<EpochStart>)>,
    ) -> Vec<Uuid> {
        let needed = self.published_floor.max(self.recorded.mark()).unwrap_or(0);
        let recorded = &self.recorded;
        if needed == 0 || own.is_some_and(|(end, history)| recorded.holds(needed, end, history)) {
            return Vec::new();
        }
        let others = others.into_iter();
        let holders = others.filter(|(_, end, history)| recorded.may_hold(needed, *end, history));
        holders.map(|(node, ..)| node).collect()
    }

    /// The other replicas that keep the acceptance of a loss from being used in the
    /// election at `epoch`, by the `answers` to its fence, which say what is on a disk
    /// also where a replica leaves it out of its vote. One that did not take the fence is
    /// asked for what it holds: a follower that has not heard of this epoch yet refuses
    /// it, and is there all the same.
    pub(super) async fn holders(
        &self,
        probe: &Arc<dyn QuorumProbe>,
        epoch: u64,
        answers: &[crate::promotion::ReplicaProbe],
    ) -> Vec<Uuid> {
        let fenced = probe.histories(epoch);
        let history_of = |node: Uuid| fenced.iter().find(|history| history.node_id == node);
        let others = answers
            .iter()
            .filter(|answer| answer.node_id != self.node_uuid);
        let mut seen: Vec<(Uuid, u64, Vec<EpochStart>)> = Vec::new();
        let mut is_one_missing = false;
        for answer in others {
            let Some(offset) = answer.local_committed_offset else {
                is_one_missing = true;
                continue;
            };
            let said = history_of(answer.node_id);
            let end = said.map_or(offset, |said| said.next_offset.max(offset));
            let history = said.map_or(Vec::new(), |said| said.epoch_starts.clone());
            seen.push((answer.node_id, end, history));
        }
        if is_one_missing {
            // Half of what is left is for the report, and the rest for a second fence.
            let budget = self.round.remaining().map(|left| left / 4);
            let peeked = self.within_round(probe.peek(budget, None)).await;
            let mut peeked = on_disk(peeked.as_deref().unwrap_or_default());
            peeked.retain(|(node, ..)| {
                *node != self.node_uuid && seen.iter().all(|(known, ..)| known != node)
            });
            seen.extend(peeked);
        }
        let own = history_of(self.node_uuid);
        let own = own.map(|own| (own.next_offset, own.epoch_starts.as_slice()));
        self.may_have_the_records(own, seen)
    }

    /// The same by a look at the `replicas`, which fences nobody.
    pub(super) fn peeked_holders(&self, replicas: &[ReplicaPeek]) -> Vec<Uuid> {
        let (own, others): (Vec<_>, Vec<_>) = on_disk(replicas)
            .into_iter()
            .partition(|(node, ..)| *node == self.node_uuid);
        let own = own
            .first()
            .map(|(_, end, history)| (*end, history.as_slice()));
        self.may_have_the_records(own, others)
    }

    /// What an operator's word comes to for this node, by the `answers` to a fence at
    /// `epoch`. `lacks_records`: only the acceptance of a loss helps.
    pub(super) async fn word_for(
        &self,
        probe: &Arc<dyn QuorumProbe>,
        epoch: u64,
        answers: &[crate::promotion::ReplicaProbe],
        lacks_records: bool,
    ) -> Word {
        let Ok(Some(live)) = self.read_live_attestation().await else {
            return Word::None;
        };
        let accepts_a_loss = live.accepted_mark.is_some();
        if live.replica_node_uuid != self.node_uuid
            || !self.covers_the_mark(&live)
            || (lacks_records && !accepts_a_loss)
        {
            return Word::None;
        }
        match accepts_a_loss && !self.holders(probe, epoch, answers).await.is_empty() {
            true => Word::IsHeldBack,
            false => Word::Helps,
        }
    }

    /// Refuse the promotion at `fencing_epoch` because `holders` may have the records that
    /// `live` gives up. It stays unused: nobody was asked to discard anything, and this
    /// node leads under it once they are gone for good.
    pub(super) async fn refuse_for_the_holders(
        &mut self,
        fencing_epoch: u64,
        live: &PromotionAttestation,
        holders: &[Uuid],
        reason: PromotionRefusal,
    ) {
        if warn_due(&format!("refused-for-the-holders-{}", self.range_uuid)) {
            tracing::warn!(
                range = %self.range_uuid,
                node = %self.node_uuid,
                fencing_epoch,
                reason = reason.as_str(),
                attestation = %live.attestation_id,
                accepted_mark = live.accepted_mark.map(|mark| mark.offset),
                ?holders,
                "refusing promotion: an operator accepted for this node that acknowledged \
                 records are lost, and the replicas in holders answer and may have them. So the \
                 acceptance is not used, and nobody discards a record. Let one of the holders \
                 lead: run it as a candidate, and name it with `vtopctl node promote-unproven` if \
                 it does not lead by itself. Only if it can never lead, stop it, and this node \
                 leads with the acceptance (docs/operate/lost-replica-disk.md)"
            );
        }
        self.refuse_and_stand_aside(fencing_epoch, reason).await;
    }

    async fn refuse_and_stand_aside(&mut self, fencing_epoch: u64, reason: PromotionRefusal) {
        self.stand_aside = true;
        self.refused_epoch = Some(fencing_epoch);
        self.evidence = Some(vtop_meta::PromotionOutcome::Refused { reason });
        self.report_refusal(fencing_epoch).await;
        self.suspended(fencing_epoch);
    }

    /// Whether an operator named this node, the only replica of its range, by a word that
    /// helps against what refused it. `lacks_records`: only the acceptance of a loss does.
    async fn is_helped(&self, lacks_records: bool) -> bool {
        let Ok(Some(live)) = self.read_live_attestation().await else {
            return false;
        };
        live.replica_node_uuid == self.node_uuid
            && self.covers_the_mark(&live)
            && (!lacks_records || live.accepted_mark.is_some())
    }

    /// Refuse the promotion at `fencing_epoch` for what was recorded, and let
    /// another replica go first: it may be the one that has the records.
    pub(super) async fn refuse_by_the_record(&mut self, fencing_epoch: u64, objection: Objection) {
        let reason = objection.reason();
        // Not in every round. While the range waits, the line about the campaign that
        // is withheld says the same.
        if warn_due(&format!("refused-by-the-record-{}", self.range_uuid)) {
            tracing::warn!(
                range = %self.range_uuid,
                node = %self.node_uuid,
                fencing_epoch,
                reason = reason.as_str(),
                not_in_agreement = ?self.recorded.not_in_agreement,
                "refusing promotion: {objection}. {}",
                objection.remedy()
            );
        }
        self.refuse_and_stand_aside(fencing_epoch, reason).await;
    }

    /// What keeps the only replica of a range from serving: it ends below the mark,
    /// or has another record there.
    fn lacks_alone(&self) -> bool {
        matches!(
            self.recorded.standing,
            Some(Standing::EndsBelow { .. } | Standing::AnotherRecord(_))
        )
    }

    /// The promotion of a range of one asks nobody, and metadata is told no offset.
    /// So this is where it shows that its disk went back, before it writes other
    /// records in the place of the lost ones. `false`: it does not lead now.
    pub(super) async fn alone_holds_what_is_recorded(&mut self, fencing_epoch: u64) -> bool {
        if !self.reads_what_is_recorded(fencing_epoch).await {
            return false;
        }
        if self.recorded.positions.is_none() {
            return true;
        }
        // Without a view of its log it has shown nothing.
        let (end, history) = self.local_view.as_ref().map_or((0, Vec::new()), |view| {
            (view.local_committed_offset(), view.epoch_starts())
        });
        let own = (!history.is_empty()).then_some(history.as_slice());
        self.recorded.compare(end, own);
        self.recorded.everybody_agrees = true;
        if !self.lacks_alone() {
            return true;
        }
        if let Attested::Mine(live) = self.read_attestation(fencing_epoch).await {
            if let Some(accepted) = live.accepted_mark {
                tracing::warn!(
                    range = %self.range_uuid,
                    fencing_epoch,
                    log_end = end,
                    accepted_mark = accepted.offset,
                    attestation = %live.attestation_id,
                    operator = %live.operator,
                    "an operator accepted that acknowledged records are lost: this range goes on \
                     with what this node holds"
                );
                return true;
            }
        }
        if let Some(objection) = self.recorded.objection() {
            self.refuse_by_the_record(fencing_epoch, objection).await;
            return false;
        }
        if warn_due(&format!("refused-by-the-record-{}", self.range_uuid)) {
            tracing::warn!(
                range = %self.range_uuid,
                node = %self.node_uuid,
                fencing_epoch,
                reason = PromotionRefusal::BelowPublished.as_str(),
                log_end = end,
                acknowledged_through = self.recorded.mark(),
                "refusing promotion: this node's log ends at log_end, and records up to \
                 acknowledged_through were acknowledged. Its disk is an older copy, or lost what \
                 it had synced. {LACKS_REMEDY}"
            );
        }
        self.refuse_and_stand_aside(fencing_epoch, PromotionRefusal::BelowPublished)
            .await;
        false
    }

    /// [`Self::prospect`] for a range of one. Its log does not change while nobody
    /// leads, so only an operator can end what refused it.
    pub(super) async fn prospect_alone(&self) -> Prospect {
        if !self.lacks_alone() {
            return Prospect::Unknown;
        }
        match self.is_helped(true).await {
            true => Prospect::Promising,
            false => Prospect::Refusal(PromotionRefusal::BelowPublished),
        }
    }

    /// Who has not shown agreement, for the line that says why this node waits.
    pub(super) fn not_in_agreement(&self) -> &[Uuid] {
        &self.recorded.not_in_agreement
    }
}
