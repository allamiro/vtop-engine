//! What each replica is known to have held, and who holds less now.
//!
//! An election counts what a replica holds on the assumption that it still has
//! everything it once synced. A disk that was put back from an older copy, or a
//! repair that stopped short, breaks that: the replica holds some records, less
//! than it acknowledged, and says so. Nothing on its own disk can tell it. But
//! metadata can: an established promotion records what every replica answered,
//! and of an answer that agreed with the new leader's log, everything up to the
//! boundary is in the range for good. That offset is the replica's *confirmed
//! position*. One that holds less than it has lost records since, perhaps newer
//! ones too, which the candidate may lack as well. It is *behind*, and its
//! answer does not count until it is filled again ([`left_out`]).
//!
//! # When an intact replica can hold less than it answered
//!
//! It sounds impossible and is not (Raft's figure 8, §5.4.2). A boundary is a
//! count that a majority holds, recorded before the leader has written anything
//! of its own epoch. Three replicas, each with one record of epoch 1:
//!
//! 1. A leads at 1 and writes `y` at offset 1. Nobody else gets it.
//! 2. C is promoted at 2 with B and writes `x` at 1. Nobody else gets it.
//! 3. A is promoted at 3 with B and copies `y` to B.
//! 4. A is promoted again at 4 with B. Both answer 2, so the boundary is 2. A
//!    writes nothing more.
//! 5. C asks at 5. Its `x` is of a newer epoch than `y`, so its fence cuts both
//!    others to 1.
//!
//! `y` was never acknowledged, so nothing is lost, and both disks are fine. With
//! B gone for good, not counting A would leave the range without a leader.
//!
//! Only a candidate without the records up to the boundary can do that: one whose
//! answer agreed has nothing else in their place. So a position is kept as long
//! as every epoch since went to a node that agreed ([`ConfirmedPositions::note`]),
//! with one exception. If it is the candidate itself that did not answer then,
//! its own history says where its fence can have cut: where a stretch of its own
//! log begins, and nowhere else. An older copy of a disk may end there by
//! chance. So that only holds as long as no replica speaks against it: one that
//! agreed then, was asked with the same log, and goes on behind that offset. The
//! fence would have cut both.
//!
//! What ends a position besides:
//!
//! - A newer promotion that the replica answered with no less: that one counts.
//!   A promotion that counted it although it was behind leaves the position as it
//!   is, since the new leader may die before it has filled the replica.
//! - A change of the replica set, which may bring the same node back on a new
//!   disk.
//! - A promotion under an operator's attestation (#636). It may have given
//!   records up that others held.
//! - A promotion recorded without verdicts on the lineage, by a node or a
//!   cluster below feature level 6, and a gap or a folded run in the chain.
//!
//! In each of these the range is where it was before this rule: an answer
//! counts with what it holds.
//!
//! # What the leaders reported
//!
//! From v0.14.0, at feature level 12, a leader also tells metadata with its lease
//! renewal what each replica confirmed ([`vtop_meta::positions`]). That is newer
//! than the last promotion, and no replica that is intact holds less. So those
//! positions are used as they are ([`behind_their_positions`]), beside the ones
//! from the chain.
//!
//! # What this does not see
//!
//! Records above the position. Where leaders report, those are the ones
//! acknowledged since the last renewal. Where they do not, they are the ones
//! acknowledged after the last promotion the replica answered, and the ones it
//! held then above the boundary, as the more complete of two replicas does when
//! it is elected with the vote of one that lagged. A copy of a disk that ends at or
//! above the position looks like a replica that has always been slow, and so does a
//! replica that is being filled again, as soon as it has reached the position.

use crate::promotion::HeldBy;
use uuid::Uuid;
use vtop_broker::fencing_epochs::EpochStart;
use vtop_meta::transport::{AdminRangeReplicaSetView, AdminTransitionView};
use vtop_meta::{PromotionOutcome, QuorumAnswer, RangeReplicaPositionsRecord, TransitionOutcome};

/// What an operator can do when a promotion is refused because a replica holds
/// less than it once confirmed, safest first.
pub(crate) const BEHIND_REMEDY: &str =
    "Bring back a replica that holds the records, the last leader if you can. Once one leads, it \
     fills the replica that is behind, and that one counts again; if it does not, rebuild it from \
     the leader with `vtopctl node repair --seal-tail`. If no other replica can come back, the \
     last resort is `vtopctl node promote-unproven`, for a replica that holds the last boundary \
     `vtopctl meta transitions` lists and the mark `vtopctl meta replica-positions` shows. It \
     loses every record that replica does not hold (docs/operate/lost-replica-disk.md)";

/// The same for a node that ends below the boundary metadata published last, or
/// below the mark that the range's leaders reported. It cannot lead below either,
/// also not when an operator attests its log.
pub(crate) const BELOW_PUBLISHED_REMEDY: &str =
    "This node ends below records that metadata knows to be acknowledged, so it cannot lead, also \
     not under `vtopctl node promote-unproven`. Bring back a replica that holds the records, the \
     last leader if you can. Once one leads, it fills this node. If no disk has them any more, \
     `vtopctl node accept-lost-records` shows what is lost and, at metadata feature level 12, \
     lets an operator give it up (docs/operate/lost-replica-disk.md)";

/// A replica that holds less than it is known to have held.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Behind {
    pub(crate) node: Uuid,
    /// The records it holds now.
    pub(crate) holds: u64,
    /// The records it held when it answered the promotion at `epoch`, or confirmed
    /// to the leader of that epoch.
    pub(crate) confirmed: u64,
    pub(crate) epoch: u64,
}

impl std::fmt::Display for Behind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{} holds {} and confirmed {} at epoch {}",
            self.node, self.holds, self.confirmed, self.epoch
        )
    }
}

/// The log lines name every replica that is behind, not only how many.
pub(crate) fn listed(behind: &[Behind]) -> String {
    behind
        .iter()
        .map(Behind::to_string)
        .collect::<Vec<_>>()
        .join("; ")
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct Position {
    node: Uuid,
    /// The records it held, up to the boundary.
    offset: u64,
    /// The promotion it answered.
    epoch: u64,
    /// Who agreed with the log that `offset` is a part of, there or at a later
    /// promotion.
    agreed: Vec<Uuid>,
    /// Whether this node was granted an epoch since, without being one of them.
    may_be_cut_here: bool,
}

/// The confirmed position of each replica, as the candidate `viewer` can rely on
/// it: see the module docs. At most one for a replica, the newest.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) struct ConfirmedPositions {
    viewer: Uuid,
    /// The epoch the range's replica set was recorded at. A promotion up to it
    /// was made by another set.
    set_recorded_at: u64,
    /// The last epoch of the chain taken into account.
    last_epoch: Option<u64>,
    positions: Vec<Position>,
}

impl ConfirmedPositions {
    pub(crate) fn new(viewer: Uuid, set: Option<&AdminRangeReplicaSetView>) -> Self {
        Self {
            viewer,
            set_recorded_at: set.map_or(0, |set| set.recorded_at_epoch),
            last_epoch: None,
            positions: Vec::new(),
        }
    }

    /// The newest epoch of the chain that was taken into account.
    pub(crate) fn as_of(&self) -> Option<u64> {
        self.last_epoch
    }

    /// Take the next transition of the chain, in epoch order, the one of the
    /// candidate's own epoch included.
    pub(crate) fn note(&mut self, view: &AdminTransitionView) {
        // A folded run does not say who was granted the epochs in it.
        let names_every_holder = view.epoch_from.checked_add(1) == Some(view.epoch_to)
            && self.last_epoch.is_none_or(|last| last == view.epoch_from);
        if !names_every_holder {
            self.positions.clear();
        }
        self.last_epoch = Some(view.epoch_to);

        let (holder, viewer) = (view.holder_to, self.viewer);
        self.positions.retain_mut(|position| {
            if position.agreed.contains(&holder) {
                return true;
            }
            position.may_be_cut_here = true;
            holder == viewer
        });

        if let TransitionOutcome::Reported {
            outcome:
                PromotionOutcome::Established {
                    boundary_offset,
                    quorum,
                    attestation,
                    ..
                },
            ..
        } = &view.outcome
        {
            let has_verdicts =
                !quorum.is_empty() && quorum.iter().all(|answer| answer.lineage.is_some());
            match boundary_offset {
                Some(boundary) if has_verdicts && attestation.is_none() => {
                    self.established(view.epoch_to, *boundary, quorum);
                }
                _ => self.positions.clear(),
            }
        }
    }

    fn established(&mut self, epoch: u64, boundary: u64, quorum: &[QuorumAnswer]) {
        let answers = quorum.iter().filter(|answer| answer.counts());
        let agreed: Vec<Uuid> = answers.clone().map(|answer| answer.node_uuid).collect();
        let positions = answers.map(|answer| Position {
            node: answer.node_uuid,
            offset: answer.offset.min(boundary),
            epoch,
            agreed: agreed.clone(),
            may_be_cut_here: false,
        });
        let mut newer: Vec<Position> = positions.collect();
        self.positions.retain(|position| {
            // The new leader may bring records to this node that it lacked at its
            // own fence, and then its history does not show that fence any more.
            if position.may_be_cut_here {
                return false;
            }
            // One that answered with less is still behind. The leader has the
            // records it lacks, but may die before it has sent them.
            let Some(at) = newer.iter().position(|new| new.node == position.node) else {
                return true;
            };
            let is_behind = newer[at].offset < position.offset;
            if is_behind {
                newer.swap_remove(at);
            }
            is_behind
        });
        for position in &mut self.positions {
            for node in &agreed {
                if !position.agreed.contains(node) {
                    position.agreed.push(*node);
                }
            }
        }
        if epoch > self.set_recorded_at {
            self.positions.append(&mut newer);
        }
    }

    /// Who of `answers`, given to the candidate's fence, is behind. `own` is the
    /// candidate's own epoch history, empty if it has none.
    ///
    /// Never the candidate: what it must hold itself is the published floor's to
    /// say, which is at or above every position. Nor an empty replica, for which
    /// there is [`EmptyReplicas`](crate::promotion::EmptyReplicas), nor one
    /// whose lineage is unproven, whose offset says nothing.
    pub(crate) fn behind(&self, own: &[EpochStart], answers: &[HeldBy]) -> Vec<Behind> {
        let judged = answers
            .iter()
            .filter(|answer| answer.is_provable && answer.offset > 0 && answer.node != self.viewer);
        judged
            .filter_map(|answer| {
                let position = self
                    .position_of(answer.node)
                    .filter(|position| answer.offset < position.offset)?;
                let cut_here = position.may_be_cut_here
                    && (own.is_empty() || own.iter().any(|at| at.start_offset == answer.offset))
                    && !self.another_goes_on(position, answer.offset, answers);
                (!cut_here).then_some(Behind {
                    node: answer.node,
                    holds: answer.offset,
                    confirmed: position.offset,
                    epoch: position.epoch,
                })
            })
            .collect()
    }

    /// Whether one of `answers` shows that this node's log is the one of
    /// `position` at `offset`, so that its fence cannot have cut there: this node
    /// goes on behind it, and so does another that agreed with that log and still
    /// holds what it confirmed itself.
    fn another_goes_on(&self, position: &Position, offset: u64, answers: &[HeldBy]) -> bool {
        let goes_on = |answer: &&HeldBy| answer.is_provable && answer.offset > offset;
        let agrees_still = |answer: &HeldBy| {
            position.agreed.contains(&answer.node)
                && self
                    .position_of(answer.node)
                    .is_some_and(|held| held.offset > offset && answer.offset >= held.offset)
        };
        let mut going_on = answers.iter().filter(goes_on);
        going_on.clone().any(|answer| answer.node == self.viewer)
            && going_on.any(|answer| answer.node != position.node && agrees_still(answer))
    }

    fn position_of(&self, node: Uuid) -> Option<&Position> {
        self.positions.iter().find(|position| position.node == node)
    }
}

/// Which of the replicas that are `behind` do not count for `candidate`, in a
/// set of `replicas`.
///
/// All of them, unless every member of the set answered, each with a lineage the
/// candidate can prove, and none with more than the candidate holds. Then no
/// disk of the range has a record that the candidate lacks. Waiting for one that
/// has would be waiting for nothing, and would leave a range without a leader
/// while all its replicas are up.
pub(crate) fn left_out(
    behind: &[Behind],
    replicas: usize,
    candidate: Uuid,
    answers: &[HeldBy],
) -> Vec<Uuid> {
    let own = answers
        .iter()
        .find(|answer| answer.node == candidate)
        .map(|answer| answer.offset);
    if own.is_some_and(|own| is_all_there_is(replicas, own, answers)) {
        return Vec::new();
    }
    behind.iter().map(|replica| replica.node).collect()
}

/// Whether the candidate's log, which ends at `own`, is all that is left of a range
/// of `replicas`: every one of them answered, each with a lineage the candidate can
/// prove, and none with more.
pub(crate) fn is_all_there_is(replicas: usize, own: u64, answers: &[HeldBy]) -> bool {
    answers.len() == replicas
        && answers
            .iter()
            .all(|answer| answer.is_provable && answer.offset <= own)
}

/// Who of `answers`, given to the fence of `candidate`, holds less than `recorded`
/// says that a leader once heard from it (from v0.14.0).
///
/// There is no case here in which an intact replica can: a recorded position is at
/// most the mark, and what a majority confirmed is never cut. Nor is the epoch of it
/// compared. A replica that is asked about here agrees with the candidate as far as
/// both reach, and the candidate has compared itself with every position
/// ([`RangeReplicaPositionsRecord::standing_of`]). As in
/// [`ConfirmedPositions::behind`], it is never the candidate, nor an empty replica,
/// nor one whose lineage is unproven.
pub(crate) fn behind_their_positions(
    recorded: &RangeReplicaPositionsRecord,
    candidate: Uuid,
    answers: &[HeldBy],
) -> Vec<Behind> {
    let judged = answers
        .iter()
        .filter(|answer| answer.is_provable && answer.offset > 0 && answer.node != candidate);
    judged
        .filter_map(|answer| {
            let position = recorded.position_of(answer.node)?;
            (answer.offset < position.offset).then_some(Behind {
                node: answer.node,
                holds: answer.offset,
                confirmed: position.offset,
                epoch: position.confirmed_under,
            })
        })
        .collect()
}

/// The replicas that are in either of the two, each with the larger of what it
/// confirmed.
pub(crate) fn merged(mut behind: Vec<Behind>, also: Vec<Behind>) -> Vec<Behind> {
    for found in also {
        match behind.iter_mut().find(|known| known.node == found.node) {
            Some(known) if known.confirmed < found.confirmed => *known = found,
            Some(_) => {}
            None => behind.push(found),
        }
    }
    behind
}

#[cfg(test)]
mod tests;
