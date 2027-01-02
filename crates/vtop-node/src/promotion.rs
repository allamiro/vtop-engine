//! Verified promotion: what a new range leader must establish before it serves
//! (#223).
//!
//! Winning the lease is an act of the metadata plane. It says who *may* lead;
//! it says nothing about what the range actually contains. A leader that starts
//! serving on that basis alone is guessing at its own high-water mark, and the
//! two ways of guessing are both wrong:
//!
//! * Guess too **low** — serve below the real committed boundary — and fetch
//!   hides records that were acknowledged to a producer. Acknowledged data
//!   appearing to vanish is the failure this whole system exists to prevent.
//! * Guess too **high** — assume the previous leader's local tail was
//!   committed — and expose records that never reached a quorum. Those records
//!   can still be lost, so exposing them turns "durable once acknowledged" into
//!   a coin flip.
//!
//! So promotion is a *read* before it is a right to write: ask a quorum of
//! replicas where their disks are, and take the boundary a quorum can prove.
//!
//! # Known limitations, stated plainly
//!
//! This establishes a floor; it is not yet a complete recovery protocol. What
//! is closed and what is not, so nobody reads more safety into it than is here:
//!
//! **Closed: the probe no longer reads a moving target.** Every replica is
//! fenced and read in ONE round trip (#240), which is what BookKeeper's ledger
//! recovery does before it reads an ensemble. A replica that could not be
//! fenced reports absent rather than its last known offset, so it does not
//! count toward the quorum — an offset now either comes from a log that has
//! been stopped, or it does not come at all. A replica whose own metadata view
//! has not yet caught up to the grant refuses the fence, correctly, since it is
//! not fenced until it has; the candidate retries, or promotes on the replicas
//! it did fence.
//!
//! **Closed: replicas can say which epoch wrote which stretch of their log.**
//! The KIP-101 vector is durable per replica and travels on the fence reply.
//!
//! **Closed (#577): promotion USES that vector.** Every [`ReplicaProbe`]
//! carries a lineage verdict beside its offset ([`fenced_lineage`]): the
//! candidate compares the history it sent with the one the fenced replica
//! returned, and an answer is `Agreed`, `Reconciled` (the replica discarded a
//! diverged suffix first) or `Unknown` (no history to compare on one side: a
//! replica with records but no journal, a broken journal, a candidate that
//! cannot vouch for its own). [`establish`] counts only the first two. An
//! Unknown answer's offset is a count of records whatever wrote them, and
//! counting it is the one way left for a replica holding another leadership's
//! log to complete a majority, vote for a candidate missing acknowledged
//! records, or later ack a marker over records it never held - reconciliation
//! touched nothing on it, so the ack-on-divergence hole (#261) is open there.
//! The verdicts are recorded with the quorum (feature level 6), so the
//! replica-set gate and chain audits count the same answers this did.
//!
//! The rule is strict on purpose: Unknown answers never count, not even when
//! no provable answer exists. Falling back to offsets "when nothing better is
//! available" is a fence that fails open exactly when it is needed. A replica
//! that cannot prove lineage is repaired from one that can (`vtopctl node
//! repair` installs the source's history, #315), not promoted on a guess.
//! That costs liveness, and the costs are stated rather than hidden (#612):
//! a range that holds records but where NO replica has epoch history
//! (records that predate the journal everywhere, journals lost everywhere)
//! cannot promote at all, and repair
//! cannot fix it, because a history-less source has none to install. A
//! dispute confined to records retention reclaimed (#290/#408) also leaves
//! the replica's answer Unknown, because the candidate cannot see the
//! replica's retained base.
//!
//! **Closed (#636): that refusal says why, and has one explicit way out.**
//! A quorum that answered but could not prove its lineage is refused as
//! [`Promotion::LineageUnproven`], not as the quorum shortfall it used to
//! share a reason with: waiting for replicas does not clear it. The way out
//! is the operator's, never automatic and never a configuration default:
//! `vtopctl node promote-unproven` records an attestation naming the
//! replica whose log becomes canonical, and only that replica, at its next
//! promotion, counts Unknown answers ([`establish_under_attestation`]).
//! Metadata accepts that promotion's report only while the attestation is
//! live and names its holder, and uses it up in the same apply. Everything
//! else is judged as before: the floor, the candidate holding it, the vote
//! restriction and the published watermark. What the override gives up is
//! lineage proof, and with it every record the named replica does not hold.
//!
//! **Closed (#611): the fence discards only what is proven unacknowledged.**
//! A replica ahead of the candidate keeps its records through the fence and
//! refuses the vote. It used to compare the candidate's tail adoption as a
//! divergence and truncate down to the candidate first. See the comment above
//! the vote restriction in [`establish`].
//!
//! **Closed (#727): a replica that lost its disk does not vote for a leader
//! that lacks what it forgot.** A replica that starts again on an empty disk
//! answers 0, and 0 is a prefix of every history, so its answer agreed with
//! every candidate. With the last leader down, it and a replica that lagged
//! were a majority: the lagging one led, and the records the empty one had
//! acknowledged were written over everywhere. Now an answer of 0 does not
//! count once the range is known to have acknowledged records: see
//! [`EmptyReplicas`], for the one exception too.
//!
//! **Closed in part (#727): nor does one that holds some of its records
//! again.** A replica whose disk was put back from an older copy, or whose
//! repair stopped short, does not count while it holds less than it held at the
//! last promotion it answered, up to the boundary of that one: see
//! [`crate::confirmed`]. What remains is one that holds as much as that: it votes
//! with what it holds, whatever more it acknowledged.
//!
//! **Closed (#641): a replica absent from the election is fenced when it
//! returns.** An election fences only the replicas it reaches, so a deposed
//! leader that was down came back holding records it wrote under its old
//! epoch, some never acknowledged, at offsets the new leader had since
//! written. Its reconnect status counted them, the new leader's mark put them
//! under the committed boundary, and its appends there were acked as
//! duplicates over different bytes (#261). Now, once a leader is attached to
//! its replica set (`NetworkedReplicaSet::reconcile_followers_against`),
//! every session it opens with a follower starts with the same fence the
//! probe sends, at the leader's epoch and with its history, before the
//! status read and before any record or mark. A session opened before the
//! attachment is dropped before it carries a record or a mark. The fence
//! truncates a suffix the leader provably supersedes; one it cannot yet
//! prove is kept in dispute exactly as an outvoted voter keeps it (#611) and
//! discarded on the leader's first append or mark over it. A fenced voter
//! that restarted before that is fenced again by its next session.
//! Plaintext planes skip the session fence; they do not fail over.
//!
//! **Closed, from Raft §5.4.2 (#240):** a new leader must not commit entries
//! from a previous term by counting replicas. The boundary this module
//! establishes is therefore a CANDIDATE value, never published as such: the
//! broker publisher appends a marker record of the new epoch at its tail
//! (`LocalBroker::publish_boundary_marker`, a reserved producer identity the
//! consumer boundary filters), a driver proves it on a quorum — retrying for
//! as long as a majority cannot hold the tail — and the published high-water
//! mark is the marker's end, which covers the candidate because the election
//! restriction guarantees the winner holds everything the boundary names.
//! Until the marker is proven the watermark stays at the durable floor the
//! broker opened with, and a produce that lands first commits the marker
//! prefix implicitly, which is Raft's own rule. The invariant this buys: **a
//! published high-water mark never regresses across a failover.** Standalone
//! and v1-format ranges are not gated — the first has no quorum to convince,
//! the second no marker its consumers could be shielded from.
//!
//! What is here is the floor computation, a fenced read to compute it from, and
//! an honest refusal when a quorum cannot be reached; the publication lives
//! with the broker publisher in `lease_agent`.
//!
//! # Why the quorum floor, and not the maximum
//!
//! The committed offset is the highest offset a MAJORITY has durably stored.
//! Taking the maximum any single replica reports would count a replica that
//! received an append the old leader never managed to acknowledge. Taking the
//! minimum would discard offsets a quorum genuinely holds, stalling the range
//! behind its slowest member. The k-th largest value, where k is the majority
//! size, is exactly the boundary a quorum can vouch for.
//!
//! This is the same arithmetic the replication path already uses to advance the
//! watermark during steady-state produce; promotion applies it once, from a
//! standing start, to state written by someone else. Two further gates apply:
//! the candidate must itself hold the boundary the quorum proved
//! ([`Promotion::LeaderBehind`]) — a leader behind the boundary would publish
//! a high-water mark covering offsets its own log does not contain, and the
//! produce fast path would then acknowledge fresh writes into them — and a
//! majority of the fenced replicas must be at or below the candidate's own
//! offset ([`Promotion::CandidateBehindVoters`]), which is Raft's election
//! restriction (§5.4.1): the floor alone can sit below a record acknowledged
//! on a quorum whose survivors straddle the candidate, and a candidate that
//! majority would refuse the vote used to promote anyway and let
//! reconciliation truncate the acknowledged record away (#240).
//!
//! # Why an inherited watermark is never lowered
//!
//! Publishing an established boundary uses the watermark's monotonic
//! `advance_to`, so a re-promoted broker whose in-memory watermark is already
//! ABOVE the newly proven boundary keeps the higher value. That is deliberate.
//! Within one process lifetime the watermark only ever advanced by quorum
//! acknowledgement (steady state) or quorum proof (promotion), so everything
//! below it was committed — and commitment is permanent. Rewinding it would
//! hide records acknowledged to producers, the exact failure this module
//! exists to prevent; a promotion probe that reaches a *different* majority
//! (say, the slow follower after the fast one dropped out) proves a lower
//! floor, it does not disprove the higher one. The case where the same offset
//! names different records on different replicas is the epoch-qualification
//! gap above, and no watermark arithmetic can paper over it — it needs
//! KIP-101-style truncation, tracked with the rest of the recovery arc.

use crate::confirmed::Behind;
use std::collections::BTreeMap;
use uuid::Uuid;
use vtop_broker::fencing_epochs::{compare_lineages, EpochStart, Lineage};
use vtop_meta::transport::AdminRangeReplicaSetView;
use vtop_meta::{AnswerLineage, QuorumAnswer};

/// What one replica reported, or that it did not answer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReplicaProbe {
    pub node_id: Uuid,
    /// `None` when the replica could not be reached or refused.
    pub local_committed_offset: Option<u64>,
    /// Whether the offset describes the candidate's history (#577). Only an
    /// answer whose lineage was proven counts toward the quorum. Meaningless
    /// for an absent replica, which counts for nothing anyway.
    pub lineage: AnswerLineage,
    /// The newer epoch it holds, when that is why it refused (#727).
    pub holds: Option<u64>,
}

impl ReplicaProbe {
    /// Whether this answer counts toward the promotion quorum.
    pub fn counts(&self) -> bool {
        self.local_committed_offset.is_some() && self.lineage.is_provable()
    }
}

/// The epoch a candidate that these probes refused has to be granted before a
/// majority could accept its fence, when replicas holding newer epochs are
/// what it is short of; `None` when they are not, or would not be enough
/// (#727). `candidate` is counted whatever else answers: it must vote too.
pub fn epoch_a_majority_would_accept(
    probes: &[ReplicaProbe],
    replication_factor: usize,
    candidate: Uuid,
) -> Option<u64> {
    let counted = probes.iter().filter(|probe| probe.counts()).count();
    let mut newer: Vec<u64> = probes.iter().filter_map(|probe| probe.holds).collect();
    newer.sort_unstable();
    let missing = majority(replication_factor).checked_sub(counted + 1)?;
    let own = probes
        .iter()
        .find(|probe| probe.node_id == candidate)
        .and_then(|probe| probe.holds);
    newer
        .get(missing)
        .map(|epoch| own.map_or(*epoch, |own| own.max(*epoch)))
}

/// The lineage verdict on one fenced replica's answer (#577), judged by the
/// candidate from what it sent and what came back.
///
/// `candidate` is the epoch history the candidate sent with the fence;
/// `answered` is the history the replica returned AFTER reconciling against
/// it, `answered_tail` the replica's next offset, and `truncated_records`
/// what reconciliation discarded.
///
/// Judged by the same comparison the replica's own reconciliation uses
/// ([`compare_lineages`]), and by the same rule for what counts as disputed:
/// a divergence at or above the replica's tail concerns records it does not
/// hold - typically just each side's adoption of the new epoch at its own
/// tail - so every record it holds agrees. A divergence BELOW its tail that
/// survived reconciliation is one the replica declined to act on (a dispute
/// confined to records retention reclaimed, #290/#408): its offset is not
/// proven to describe the candidate's history, so the verdict is Unknown,
/// as it is when either side has no history to compare.
///
/// A replica that holds NO records (`answered_tail` 0) disputes nothing: its
/// offset of 0 is a prefix of every history, so it is Agreed whatever either
/// vector says. That is the normal shape of a fresh range, where a lease-led
/// broker has adopted no epoch yet and so sends an empty vector (live-chaos
/// scenarios 09 and 11-13 caught a first draft that refused it). Whether an
/// empty replica may also COUNT is another question: once the range has
/// acknowledged records, [`set_aside_empty`] withdraws this verdict (#727).
///
/// The mirror rule holds for the candidate's own tail (#611):
/// `candidate_tail` is where the candidate's log ENDS, every record it holds
/// whether durable or not (#616 review: its durable vote can sit below
/// records it holds, and a dispute about those is real). A divergence at or above it
/// concerns records only the REPLICA holds. Typically that is the
/// candidate's adoption of the new epoch at its tail, against records the
/// candidate never received. The replica agrees with every record the
/// candidate holds, keeps the rest (the fence no longer discards records
/// the candidate cannot prove unacknowledged), and answers above the
/// candidate. Counting that answer is what lets the vote restriction refuse
/// a candidate that lacks an acknowledged record. Leaving it Unknown would
/// turn the refusal into a quorum miss and name nobody better.
pub fn fenced_lineage(
    candidate: &[EpochStart],
    answered: &[EpochStart],
    answered_tail: u64,
    truncated_records: u64,
    candidate_tail: u64,
) -> AnswerLineage {
    if answered_tail == 0 {
        return if truncated_records > 0 {
            AnswerLineage::Reconciled { truncated_records }
        } else {
            AnswerLineage::Agreed
        };
    }
    match compare_lineages(candidate, answered) {
        Lineage::Unknown => AnswerLineage::Unknown,
        Lineage::DivergesAt(offset) if offset < answered_tail && offset < candidate_tail => {
            AnswerLineage::Unknown
        }
        Lineage::Agreed | Lineage::DivergesAt(_) if truncated_records > 0 => {
            AnswerLineage::Reconciled { truncated_records }
        }
        Lineage::Agreed | Lineage::DivergesAt(_) => AnswerLineage::Agreed,
    }
}

/// What an operator can do when a promotion is refused because a replica
/// holds nothing (#727), safest first.
pub const EMPTY_REPLICA_REMEDY: &str =
    "First bring back a replica that holds records, the last leader if you can. If the replica \
     set was just changed and that leader still runs with the old one, restart it with the new \
     one: it cannot lead before that. Once one leads, it fills the empty replica again; if it \
     does not, rebuild that replica from the leader with `vtopctl node repair --seal-tail`. If \
     no other replica can come back, the last resort is `vtopctl node promote-unproven`, which \
     loses every record the replica it names does not hold (docs/operate/lost-replica-disk.md)";

/// The same in a range of two replicas, where nobody else can come back. Every
/// record a pair acknowledged is on both, so the one that kept its disk usually
/// has them all.
pub const EMPTY_PAIR_REMEDY: &str =
    "The range has two replicas, so no other can take the empty one's place. If this node was \
     the range's last leader, or the range has always been these two, this node holds every \
     acknowledged record, and `vtopctl node promote-unproven` naming it loses none, while both \
     replicas run. If neither is certain, do not run it before you have read \
     docs/operate/lost-replica-disk.md, \"A pair with one empty replica\"";

/// Whether the range is known to have acknowledged records: an earlier
/// promotion published a boundary above 0, or the candidate has seen a
/// quorum mark above 0 (#727). `false` means only that nothing says so.
pub fn records_are_known(published_floor: Option<u64>, candidate_mark: Option<u64>) -> bool {
    published_floor.max(candidate_mark) > Some(0)
}

/// Whether a replica that holds nothing counts toward a promotion (#727).
///
/// It may be new, or it may have lost its disk, and with it records it had
/// acknowledged. It cannot tell which. Counting one that lost its disk lets
/// two replicas that both lack a record elect one of them, so once the range
/// is known to have acknowledged records, an empty replica does not count.
///
/// That would also stop a set that can do without it. In a set of an even
/// size `n`, a majority is `n/2 + 1`. Let X be the only empty replica that
/// answered. Counting it is safe if `n/2` replicas at or below the candidate's
/// log, the candidate among them, hold records and are known to share a member
/// with every group that acknowledged a record. That member still holds the
/// record, so the candidate holds it too. This is known in two cases.
///
/// - [`OneCounted`](Self::OneCounted): the range has been led under the set
///   with the leader's whole log on a majority of it. Every record is then on
///   `n/2 + 1` members, so on `n/2` of the `n - 1` besides X. The election
///   counts `n/2` of the same `n - 1`, and `n/2 + n/2 > n - 1`.
/// - [`OneCountedBeside`](Self::OneCountedBeside): the last change added a
///   member, and `n/2` of the replicas that answered the last promotion before
///   it vote for the candidate and hold records. They are members of the set
///   before, which had `n - 1`. A record acknowledged under that set was on a
///   majority of it, `n/2`, and `n/2 + n/2 > n - 1`. A record acknowledged
///   under the new set was on `n/2 + 1`, and `n/2 + n/2 + 1 > n`. Which member
///   was added does not matter. An old one that did not answer may be the empty
///   one, or may be up and hold little: neither is among the `n/2`.
///
/// In the first case it is the vote restriction in [`establish`] that keeps
/// the `n/2` at or below the candidate: X's vote never refuses.
///
/// None of this holds in a set of an odd size, where the majority of a record
/// may be X and `(n - 1)/2` others, and the election may count the other half.
/// Nor is it known in which set a promotion was made that has an odd set after
/// it: a majority of 2 is 2, and so is one of 3.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum EmptyReplicas {
    /// Nothing says the range has acknowledged a record: a new range, where
    /// every replica is empty.
    Counted,
    NotCounted,
    /// The only empty replica that answered counts.
    OneCounted,
    /// It counts if it is not one of `listed`, and if `needed` of those answer
    /// at or below the candidate, itself included, and hold records.
    OneCountedBeside {
        /// Who answered the last promotion before the set changed.
        listed: Vec<Uuid>,
        needed: usize,
    },
}

impl EmptyReplicas {
    /// The rule for the range's recorded set. A set that is not recorded, or
    /// whose history was not read, gives no exception.
    pub fn rule(
        records_known: bool,
        set: Option<&AdminRangeReplicaSetView>,
        history: Option<&SetHistory>,
    ) -> Self {
        if !records_known {
            return Self::Counted;
        }
        let (Some(set), Some(history)) = (set, history) else {
            return Self::NotCounted;
        };
        if set.members.len() % 2 != 0 || history.generation != set.generation {
            return Self::NotCounted;
        }
        match &history.answered_before {
            _ if history.established => Self::OneCounted,
            Some(answered) => Self::OneCountedBeside {
                listed: answered.clone(),
                needed: set.members.len() / 2,
            },
            None => Self::NotCounted,
        }
    }

    /// Whether an empty `node` counts in any election at all.
    fn may_count(&self, node: Uuid) -> bool {
        match self {
            Self::Counted | Self::OneCounted => true,
            Self::NotCounted => false,
            Self::OneCountedBeside { listed, .. } => !listed.contains(&node),
        }
    }

    /// Which of the empty replicas do not count for `candidate`.
    ///
    /// Never the candidate's own answer: an empty candidate cannot win a range
    /// that has records, and its answer lets the refusal name a replica that
    /// holds more.
    pub fn left_out(&self, candidate: Uuid, answers: &[HeldBy]) -> Vec<Uuid> {
        if *self == Self::Counted {
            return Vec::new();
        }
        let empty = answers.iter().filter(|answer| answer.offset == 0);
        let is_the_only_one = empty.clone().count() == 1;
        let own = answers
            .iter()
            .find(|answer| answer.node == candidate)
            .map(|answer| answer.offset);
        let enough_beside_it = match self {
            Self::OneCountedBeside { listed, needed } => {
                let vouching = answers.iter().filter(|answer| {
                    answer.is_provable
                        && answer.offset > 0
                        && Some(answer.offset) <= own
                        && listed.contains(&answer.node)
                });
                vouching.count() >= *needed
            }
            _ => true,
        };
        empty
            .map(|answer| answer.node)
            .filter(|node| *node != candidate)
            .filter(|node| !(is_the_only_one && enough_beside_it && self.may_count(*node)))
            .collect()
    }
}

/// What a replica answered, for [`EmptyReplicas::left_out`].
#[derive(Clone, Copy, Debug)]
pub struct HeldBy {
    pub node: Uuid,
    pub offset: u64,
    /// Whether the candidate can prove the replica's lineage. The offset of
    /// one it cannot prove says nothing about the candidate's log.
    pub is_provable: bool,
}

/// Make the answers of the empty replicas that `rule` leaves out Unknown, and
/// name them (#727). They are then recorded and not counted, like any answer
/// that proves nothing, and an operator's attestation counts them (#636).
pub fn set_aside_empty(
    probes: &mut [ReplicaProbe],
    candidate: Uuid,
    rule: &EmptyReplicas,
) -> Vec<Uuid> {
    let left_out = rule.left_out(candidate, &held_by(probes));
    make_unknown(probes, &left_out);
    left_out
}

/// The same for the replicas that hold less than they once confirmed (#727), in
/// a set of `replicas`: see [`crate::confirmed::left_out`]. Before
/// [`set_aside_empty`], because one of them must not vouch for an empty replica
/// either.
pub(crate) fn set_aside_behind(
    probes: &mut [ReplicaProbe],
    replicas: usize,
    candidate: Uuid,
    behind: &[Behind],
) -> Vec<Uuid> {
    let left_out = crate::confirmed::left_out(behind, replicas, candidate, &held_by(probes));
    make_unknown(probes, &left_out);
    left_out
}

/// What the replicas that answered hold.
pub(crate) fn held_by(probes: &[ReplicaProbe]) -> Vec<HeldBy> {
    probes
        .iter()
        .filter_map(|probe| {
            Some(HeldBy {
                node: probe.node_id,
                offset: probe.local_committed_offset?,
                is_provable: probe.lineage.is_provable(),
            })
        })
        .collect()
}

fn make_unknown(probes: &mut [ReplicaProbe], nodes: &[Uuid]) {
    for probe in probes {
        if nodes.contains(&probe.node_id) {
            probe.lineage = AnswerLineage::Unknown;
        }
    }
}

/// What the range's transition chain says about its recorded replica set, for
/// [`EmptyReplicas::rule`] (#727).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SetHistory {
    /// The set's generation this was read for.
    generation: u64,
    /// Whether the range has been led under the set with the leader's whole
    /// log on a majority of it: what metadata asks before it lets the set
    /// change again (`MetaStateMachine::established_under`).
    established: bool,
    /// Who answered the last promotion before the set was recorded, if that
    /// promotion shows that the change ADDED a member. All of them are members
    /// of the set before. Others of that set may be missing: one was down, say,
    /// or its disk was full.
    answered_before: Option<Vec<Uuid>>,
}

impl SetHistory {
    pub fn new(set: &AdminRangeReplicaSetView) -> Self {
        Self {
            generation: set.generation,
            established: false,
            answered_before: None,
        }
    }

    pub fn generation(&self) -> u64 {
        self.generation
    }

    /// Take one established promotion of the chain into account. They come in
    /// the order of their epochs.
    pub fn note(
        &mut self,
        set: &AdminRangeReplicaSetView,
        epoch: u64,
        holder: Uuid,
        quorum: &[QuorumAnswer],
        required: u32,
    ) {
        if epoch > set.recorded_at_epoch {
            self.established |= led_with_its_log_on_a_majority(&set.members, holder, quorum);
        } else {
            self.answered_before = answered_before_an_addition(set, holder, quorum, required);
        }
    }
}

fn led_with_its_log_on_a_majority(members: &[Uuid], holder: Uuid, quorum: &[QuorumAnswer]) -> bool {
    if quorum.is_empty() {
        return members == [holder];
    }
    let offset_of = |node: Uuid| {
        quorum
            .iter()
            .find(|answer| answer.node_uuid == node && answer.counts())
            .map(|answer| answer.offset)
    };
    let Some(own) = offset_of(holder).filter(|_| members.contains(&holder)) else {
        return false;
    };
    let holding = members
        .iter()
        .filter(|member| offset_of(**member).is_some_and(|offset| offset >= own))
        .count();
    holding >= majority(members.len())
}

/// Who answered this promotion, the last one before `set` was recorded, if it
/// was made under `set` less one member.
///
/// Metadata changes a set one member at a time and only after a promotion
/// under it, so from the second generation on this promotion was made under
/// the set before. The first may differ from what the nodes were configured
/// with in any way.
///
/// A node reads the range's lease first and its set after that. If the set is
/// recorded in between, a node that already runs with the new one is promoted
/// under it at an epoch that is not above `recorded_at_epoch`. `required` tells
/// that promotion apart, but only for an even `set`: a majority of 4 is not one
/// of 3, while a majority of 3 is one of 2. [`EmptyReplicas::rule`] asks for an
/// even set.
fn answered_before_an_addition(
    set: &AdminRangeReplicaSetView,
    holder: Uuid,
    quorum: &[QuorumAnswer],
    required: u32,
) -> Option<Vec<Uuid>> {
    let smaller = set
        .members
        .len()
        .checked_sub(1)
        .filter(|_| set.generation > 1)?;
    if quorum.is_empty() {
        // A standalone promotion: the set was the holder alone.
        return (smaller == 1 && set.members.contains(&holder)).then(|| vec![holder]);
    }
    let is_smaller_set = required as usize == majority(smaller)
        && set.members.contains(&holder)
        && quorum
            .iter()
            .all(|answer| set.members.contains(&answer.node_uuid));
    is_smaller_set.then(|| quorum.iter().map(|answer| answer.node_uuid).collect())
}

/// The outcome of asking a replica set where it stands.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Promotion {
    /// A quorum answered; this is the boundary they can prove.
    Established {
        committed_offset: u64,
        /// Replicas that answered and were counted, for the operator
        /// record: those with a proven lineage - and, under an operator's
        /// attestation (#636), those whose lineage is Unknown too.
        answered: BTreeMap<Uuid, u64>,
        /// Replicas that answered but whose lineage could not be proven
        /// (#577): recorded, never counted. Empty under an operator's
        /// attestation (#636), which counts them in `answered`.
        unproven: BTreeMap<Uuid, u64>,
    },
    /// Too few replicas answered at all to establish anything.
    ///
    /// Refusing to serve is the only safe response. A leader that promoted
    /// anyway would be publishing a high-water mark no quorum had confirmed,
    /// which is precisely the guess this exists to prevent.
    ///
    /// `unproven` is never large enough to have completed the quorum here:
    /// when it is, the refusal is [`Promotion::LineageUnproven`] instead.
    QuorumUnavailable {
        /// Answers that count: fenced, with a proven lineage.
        answered: usize,
        required: usize,
        /// Answers that were fenced but whose lineage was Unknown (#577) -
        /// the ones that would have completed the quorum by offset alone.
        unproven: usize,
    },
    /// A quorum proved a boundary this leader's own disk does not reach.
    ///
    /// Serving here would be worse than a guess. Publishing the quorum's
    /// boundary as the high-water mark makes the produce fast path treat any
    /// append below it as already committed — so a leader whose log ends at
    /// 50 under a proven boundary of 90 would acknowledge fresh writes into
    /// offsets 50..90 that are occupied by committed records it never had.
    /// Refusing keeps the lease unrenewed; it lapses, and a caught-up replica
    /// can win the range instead. (Catching the leader up in place is the
    /// recovery-protocol arc tracked in the module docs.)
    LeaderBehind {
        committed_offset: u64,
        /// The leader's own reported boundary; `None` if its probe was absent,
        /// which is refused for the same reason.
        leader_committed_offset: Option<u64>,
    },
    /// Enough replicas were fenced and answered to form a quorum, but too
    /// few of them with a lineage the candidate could prove (#577, #636).
    ///
    /// Distinct from [`Promotion::QuorumUnavailable`] because the remedy is
    /// different: the replicas are there, and waiting for more of them does
    /// not help. A replica with epoch history can be promoted or used to
    /// repair the others (`vtopctl node repair`); where none has one, the
    /// remedies are restore from backup and, last, the operator's override
    /// ([`establish_under_attestation`]).
    LineageUnproven {
        /// Answers that count: fenced, with a proven lineage.
        answered: usize,
        required: usize,
        /// Answers fenced but with an Unknown lineage: enough, with
        /// `answered`, to have formed a quorum by offset alone.
        unproven: usize,
    },
    /// The candidate holds the proven floor, but fewer than a majority of the
    /// fenced replicas are at or below its own offset — Raft's election
    /// restriction (§5.4.1), in its per-voter form.
    ///
    /// The floor alone is not enough: the k-th largest can sit BELOW a record
    /// that was acknowledged on a quorum whose survivors now straddle the
    /// candidate — a candidate at 100 counting a fenced replica at 101 passes
    /// the floor check (the floor computes to 100) and would then publish a
    /// boundary under which reconciliation truncates the acknowledged record
    /// away. In Raft terms, a replica whose log is ahead of the candidate
    /// would refuse it the vote; counting it toward the quorum anyway is how
    /// promotion used to conclude an entry was uncommitted merely because
    /// the candidate had not seen it. Deliberately per-voter rather than
    /// candidate-must-hold-the-maximum: a majority at or below the candidate
    /// is exactly §5.4.1's guarantee (any acknowledged record's quorum
    /// intersects every vote quorum), and the stricter form would refuse a
    /// legitimate leader over a record that was never acknowledged.
    CandidateBehindVoters {
        /// The candidate's own offset.
        candidate_offset: u64,
        /// How many fenced replicas are at or below the candidate.
        votes: usize,
        required: usize,
        /// The most complete replica observed — the one an operator or the
        /// lease agent should let win the range instead.
        most_complete: (Uuid, u64),
    },
    /// The boundary this quorum proves sits below a watermark an earlier
    /// promotion of the range already published (#449). Two majority-sized
    /// answer sets need share only one member, so the k-th highest offset
    /// of this one can fall under what the last one vouched for — and
    /// publishing it would hand consumers a watermark that went backwards
    /// and truncate acknowledged records off the one replica still holding
    /// them. Refused: the replica that holds the published prefix should
    /// win the range instead.
    BelowPublished {
        committed_offset: u64,
        published_floor: u64,
        /// The most complete replica observed.
        most_complete: (Uuid, u64),
    },
}

/// Majority of a replica set, including the leader itself.
///
/// Integer division then +1: for 3 replicas that is 2, for 5 it is 3. Writing
/// it as `len / 2 + 1` rather than `ceil(len / 2)` matters at even sizes — a
/// 4-replica set needs 3, not 2, or two disjoint "majorities" could exist.
pub fn majority(replica_count: usize) -> usize {
    replica_count / 2 + 1
}

/// Establish the committed boundary from replica probes.
///
/// `probes` must include the leader's own view: it is a replica of the range
/// and its disk counts toward the quorum. Omitting it would make a 3-replica
/// range need both followers, turning any single follower outage into a failed
/// promotion.
///
/// `replication_factor` is the CONFIGURED size of the replica set, not the
/// number of probes that came back. Deriving the majority from what answered
/// would let a partition shrink the quorum: three reachable replicas out of
/// five would compute a majority of two, and two disjoint halves could each
/// promote.
///
/// `leader_id` names which probe is the candidate itself. A boundary the
/// quorum can prove but the leader's own disk does not reach is refused
/// ([`Promotion::LeaderBehind`]): publishing it would let the produce fast
/// path acknowledge writes into offsets occupied by committed records the
/// leader never held.
/// Held ABOVE a watermark the range already published (#449).
///
/// `published_floor` is the highest boundary any earlier promotion of this
/// range published — what metadata's transition chain holds — and the
/// boundary established here must not fall below it. It can: the quorum's
/// k-th highest offset is computed over whichever majority answered THIS
/// fence, and two majorities need share only one member, so a candidate
/// whose answer set is mostly behind can prove a boundary under the one the
/// last leader published. That boundary would be a watermark going
/// backwards for every consumer, and reconciliation would truncate the
/// acknowledged records above it off the one replica still holding them.
/// `None` is a range with no published boundary yet, or a caller that
/// cannot supply one; the check is then not made, and the caller says so.
pub fn establish(
    probes: &[ReplicaProbe],
    replication_factor: usize,
    leader_id: Uuid,
    published_floor: Option<u64>,
) -> Promotion {
    establish_counting(
        probes,
        replication_factor,
        leader_id,
        published_floor,
        Unproven::NotCounted,
    )
}

/// [`establish`] for a candidate an operator's live attestation names
/// (#636): the one promotion that counts answers whose lineage is Unknown.
///
/// Call it ONLY after metadata has shown a live attestation naming
/// `leader_id` for this range, and report the attestation with the outcome:
/// metadata records the promotion only if that attestation is still live
/// and names the holder, and uses it up in the same apply, so the
/// promotion that counts on it is exactly one. Nothing else is relaxed. The
/// candidate must still hold the floor, a majority must still be at or below
/// it, and the published watermark still holds - the override gives up
/// lineage proof, not the arithmetic. What it gives up is real: an Unknown
/// answer's offset counts records whatever wrote them, so every record the
/// candidate does not hold, on any replica, may be lost.
pub fn establish_under_attestation(
    probes: &[ReplicaProbe],
    replication_factor: usize,
    leader_id: Uuid,
    published_floor: Option<u64>,
) -> Promotion {
    establish_counting(
        probes,
        replication_factor,
        leader_id,
        published_floor,
        Unproven::CountedUnderAttestation,
    )
}

/// Whether answers of Unknown lineage count (#636). Only an attestation
/// switches it, and only [`establish_under_attestation`] passes it.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Unproven {
    NotCounted,
    CountedUnderAttestation,
}

fn establish_counting(
    probes: &[ReplicaProbe],
    replication_factor: usize,
    leader_id: Uuid,
    published_floor: Option<u64>,
    unproven_answers: Unproven,
) -> Promotion {
    debug_assert!(
        probes.len() <= replication_factor,
        "more probes ({}) than configured replicas ({replication_factor})",
        probes.len()
    );
    let required = majority(replication_factor);
    // ONLY A PROVEN LINEAGE COUNTS (#577). An Unknown answer is fenced and
    // stopped like any other, but nothing reconciled it against the
    // candidate, so its offset counts records whatever leadership wrote
    // them - see the module docs for what counting it would let through.
    // It is kept aside for the operator record and nothing else.
    let mut answered = BTreeMap::new();
    let mut unproven = BTreeMap::new();
    for probe in probes {
        if let Some(offset) = probe.local_committed_offset {
            if probe.lineage.is_provable() || unproven_answers == Unproven::CountedUnderAttestation
            {
                answered.insert(probe.node_id, offset);
            } else {
                unproven.insert(probe.node_id, offset);
            }
        }
    }
    if answered.len() < required {
        // Short of a quorum. WHY matters to whoever has to fix it (#636):
        // replicas that did not answer may come back, but replicas that
        // answered with no provable lineage will answer the same way next
        // round.
        return if answered.len() + unproven.len() >= required {
            Promotion::LineageUnproven {
                answered: answered.len(),
                required,
                unproven: unproven.len(),
            }
        } else {
            Promotion::QuorumUnavailable {
                answered: answered.len(),
                required,
                unproven: unproven.len(),
            }
        };
    }
    debug_assert_eq!(
        answered.len() + unproven.len(),
        probes
            .iter()
            .filter(|p| p.local_committed_offset.is_some())
            .count(),
        "duplicate node ids would collapse in the map while the quorum \
         requirement did not"
    );
    // Sort descending and take the k-th, where k is the majority size: the
    // highest offset that `required` replicas can each vouch for.
    let mut offsets: Vec<u64> = answered.values().copied().collect();
    offsets.sort_unstable_by(|a, b| b.cmp(a));
    let mut committed_offset = offsets[required - 1];
    // The published watermark first (#449). A boundary under it is not
    // published as it stands: the floor was quorum-proven by the promotion
    // that published it, so a candidate that HOLDS the floor may publish the
    // floor itself — raised to the published floor, the followers behind it
    // reconciled up from the leader as usual (review: refusing every
    // candidate, the floor's holder included, would leave the range
    // unleadable). A candidate below the floor is refused, and the replica
    // that holds the most is named as the one that should win instead.
    if let Some(published_floor) = published_floor {
        if committed_offset < published_floor {
            let candidate_offset = answered.get(&leader_id).copied();
            if candidate_offset.is_some_and(|held| held >= published_floor) {
                committed_offset = published_floor;
            } else {
                let most_complete = answered
                    .iter()
                    .max_by_key(|(_, offset)| **offset)
                    .map(|(node, offset)| (*node, *offset))
                    .expect("a quorum answered");
                return Promotion::BelowPublished {
                    committed_offset,
                    published_floor,
                    most_complete,
                };
            }
        }
    }
    // The candidate must itself hold the boundary it is about to publish.
    let leader_committed_offset = answered.get(&leader_id).copied();
    if leader_committed_offset.is_none_or(|leader_offset| leader_offset < committed_offset) {
        return Promotion::LeaderBehind {
            committed_offset,
            leader_committed_offset,
        };
    }
    let candidate_offset =
        leader_committed_offset.expect("a candidate below the floor returned above");
    // Raft's election restriction (§5.4.1), per voter: only replicas at or
    // below the candidate's own offset would have granted it the vote, and a
    // majority of grants is what makes the promotion safe — any record
    // acknowledged on a quorum lives on at least one member of every
    // majority, so a candidate a majority can vouch for holds every
    // acknowledged record. The floor check above cannot substitute: the
    // k-th largest can sit below an acknowledged record whose surviving
    // holders straddle the candidate.
    //
    // These are POST-RECONCILIATION offsets: the fence reconciles before it
    // answers (#263). That is sound only because reconciliation discards
    // nothing that could be acknowledged. A record it discards can no longer
    // refuse the candidate here.
    //
    // A same-epoch prefix is not divergence, but the vectors do not show a
    // bare prefix. The candidate adopts the new epoch at its own tail before
    // it sends its history, and the replica adopts it at its tail, so a
    // replica ahead of the candidate compares `DivergesAt(candidate tail)`.
    // Until #611 that verdict truncated the replica down to the candidate.
    // With RF=3, a record the deposed leader and this replica acknowledged
    // was lost when the replica had not yet learned the commit mark. The
    // replica then granted the vote it should have refused.
    //
    // Two rules close it. They answer one question: whose records are
    // acknowledged?
    //
    // * The replica discards a disputed suffix only when the candidate
    //   PROVES it unacknowledged (`fencing_epochs::caller_supersedes_suffix`).
    //   The candidate must hold a record at the divergence point, written
    //   under an epoch newer than every record the replica would lose. Its
    //   adoption of the fence epoch at its tail owns no record and proves
    //   nothing. A replica that merely holds more, or holds records from a
    //   leadership the candidate never followed, keeps them.
    // * The candidate counts such an answer (`fenced_lineage`): a divergence
    //   at or above its own tail concerns only records it lacks. So the
    //   replica's full offset arrives here and refuses the candidate below.
    //
    // The inductive argument then holds without exception. A record
    // acknowledged on a quorum intersects every later fence-majority. The
    // intersecting voter keeps the record through the fence, since no
    // candidate lacking it can supersede it. If the candidate simply holds
    // less, the voter's offset is above the candidate's and it refuses
    // here. If the candidate holds a different record below its own tail,
    // the answer is Unknown and never counted. Every granted epoch's leader
    // therefore holds every previously acknowledged record.
    //
    // "No candidate lacking it can supersede it" is not true by itself: a
    // record keeps the epoch it was written under, so a candidate with a
    // newer record at that offset would supersede a copy that a later leader
    // resent and acknowledged (Raft's figure 8, §5.4.2). The leader keeps
    // that from happening (#727): it acknowledges a record of an older epoch
    // only when no other epoch can have written one there, or together with a
    // record of its own epoch (`rivals.rs`, and `inherited` in the broker).
    // So a suffix a voter does lose here was never acknowledged, as long as
    // the candidate's disk kept all that it had synced. One that went back to
    // an older copy can hold a newer record that has been replaced since. That
    // is found by what the leaders reported, before the fence, and then nobody
    // is made to discard anything (`lease_agent/recorded.rs`).
    //
    // A kept suffix whose holder is outvoted is provably unacknowledged once
    // the candidate is established. The replica discards it on the new
    // leader's first append over it, not as an ack of a record it does not
    // hold (#261). It remembers that in memory only, but a restarted replica
    // and one absent from the fence alike are fenced by the leader's next
    // session with them (#641). The
    // truncation-below-HWM guard stays as the last resort for histories
    // that predate the restriction, seeded across restarts from the
    // follower's persisted `committed-floor`.
    let votes = answered
        .values()
        .filter(|offset| **offset <= candidate_offset)
        .count();
    if votes < required {
        let most_complete = answered
            .iter()
            .max_by_key(|(_, offset)| **offset)
            .map(|(node, offset)| (*node, *offset))
            .expect("a quorum answered");
        return Promotion::CandidateBehindVoters {
            candidate_offset,
            votes,
            required,
            most_complete,
        };
    }
    Promotion::Established {
        committed_offset,
        answered,
        unproven,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn probe(node: u128, offset: Option<u64>) -> ReplicaProbe {
        ReplicaProbe {
            node_id: Uuid::from_u128(node),
            local_committed_offset: offset,
            lineage: AnswerLineage::Agreed,
            holds: None,
        }
    }

    fn probe_with(node: u128, offset: u64, lineage: AnswerLineage) -> ReplicaProbe {
        ReplicaProbe {
            node_id: Uuid::from_u128(node),
            local_committed_offset: Some(offset),
            lineage,
            holds: None,
        }
    }

    /// The candidate's verdict with the empty answers judged by `rule`.
    fn verdict(
        probes: &[ReplicaProbe],
        factor: usize,
        candidate: u128,
        floor: Option<u64>,
        rule: &EmptyReplicas,
    ) -> Promotion {
        let mut probes = probes.to_vec();
        let candidate = Uuid::from_u128(candidate);
        set_aside_empty(&mut probes, candidate, rule);
        establish(&probes, factor, candidate, floor)
    }

    fn leads(promotion: &Promotion) -> bool {
        matches!(promotion, Promotion::Established { .. })
    }

    fn nodes(ids: &[u128]) -> Vec<Uuid> {
        ids.iter().copied().map(Uuid::from_u128).collect()
    }

    /// #727, the loss itself: A (1) and B (2) acknowledged up to 100, C (3) is
    /// at 50, A is down and B's disk is new. C and B were a majority.
    #[test]
    fn a_replica_that_holds_nothing_does_not_complete_a_majority_of_a_range_with_records() {
        let a_is_down = [probe(1, None), probe(2, Some(0)), probe(3, Some(50))];
        let refused = Promotion::LineageUnproven {
            answered: 1,
            required: 2,
            unproven: 1,
        };
        for (floor, mark) in [(Some(10), None), (None, Some(50)), (Some(0), Some(1))] {
            let rule = EmptyReplicas::rule(records_are_known(floor, mark), None, None);
            assert_eq!(verdict(&a_is_down, 3, 3, floor, &rule), refused);
        }
        // Nothing says there are records: what a new range looks like, and what
        // this rule cannot tell from one.
        for (floor, mark) in [(None, None), (Some(0), Some(0))] {
            let rule = EmptyReplicas::rule(records_are_known(floor, mark), None, None);
            assert_eq!(rule, EmptyReplicas::Counted);
            assert!(leads(&verdict(&a_is_down, 3, 3, floor, &rule)));
            let new = [probe(1, Some(0)), probe(2, Some(0)), probe(3, None)];
            assert!(leads(&verdict(&new, 3, 1, floor, &rule)));
        }

        let rule = EmptyReplicas::NotCounted;
        // A replica that holds less than the candidate, but something, counts.
        let behind = [probe(1, None), probe(2, Some(20)), probe(3, Some(50))];
        assert!(leads(&verdict(&behind, 3, 3, Some(10), &rule)));
        // A returns: it leads, and C does not.
        let a_is_back = [probe(1, Some(100)), probe(2, Some(0)), probe(3, Some(50))];
        assert!(leads(&verdict(&a_is_back, 3, 1, Some(10), &rule)));
        assert!(!leads(&verdict(&a_is_back, 3, 3, Some(10), &rule)));
        // B, empty, leads neither of them, and is told who holds more.
        assert_eq!(
            verdict(&a_is_down, 3, 2, Some(10), &rule),
            Promotion::BelowPublished {
                committed_offset: 0,
                published_floor: 10,
                most_complete: (Uuid::from_u128(3), 50),
            }
        );
        // The operator's override counts B again (#636).
        let mut probes = a_is_down.to_vec();
        let c = Uuid::from_u128(3);
        assert_eq!(set_aside_empty(&mut probes, c, &rule), nodes(&[2]));
        assert!(leads(&establish_under_attestation(&probes, 3, c, Some(10))));
    }

    /// The argument on [`EmptyReplicas`], for every set of 2 to 5 replicas that
    /// hold 0, 1 or 2 records. A record was acknowledged by a majority, and any
    /// replica that is empty now may have been one of them. Whoever answers and
    /// whoever asks, a candidate that lacks the record is not promoted.
    ///
    /// The same search finds the loss where the rule is not the right one: with
    /// empty replicas counted, with the exception for even sets applied to odd
    /// ones, without the vote restriction, and with the exception given without
    /// asking who answered before the last change.
    #[test]
    fn no_candidate_leads_without_a_record_that_a_majority_may_have_acknowledged() {
        /// Elections won, those won without an acknowledged record, and those
        /// only the vote restriction kept from being that, when the first
        /// `voters` of `size` replicas acknowledged it.
        fn search(size: usize, voters: usize, rule: &EmptyReplicas) -> (usize, usize, usize) {
            let (mut won, mut lost, mut stopped) = (0, 0, 0);
            for combination in 0..3_usize.pow(size as u32) {
                let held: Vec<u64> = (0..size)
                    .map(|node| (combination / 3_usize.pow(node as u32) % 3) as u64)
                    .collect();
                for record in 1..=2 {
                    let may_have_held = held[..voters]
                        .iter()
                        .filter(|held| **held >= record || **held == 0)
                        .count();
                    if may_have_held < majority(voters) {
                        continue;
                    }
                    for answering in 0..1_usize << size {
                        let probes: Vec<ReplicaProbe> = (0..size)
                            .map(|node| {
                                let answers = answering >> node & 1 == 1;
                                probe(node as u128, answers.then_some(held[node]))
                            })
                            .collect();
                        for (candidate, holds) in held.iter().enumerate() {
                            // The lowest floor there can be: the higher it is,
                            // the more it refuses.
                            for floor in [None, Some(1)] {
                                let lacks = usize::from(*holds < record);
                                match verdict(&probes, size, candidate as u128, floor, rule) {
                                    Promotion::Established { .. } => {
                                        won += 1;
                                        lost += lacks;
                                    }
                                    Promotion::CandidateBehindVoters { .. } => stopped += lacks,
                                    _ => {}
                                }
                            }
                        }
                    }
                }
            }
            (won, lost, stopped)
        }
        for size in 2..=5 {
            let (won, lost, _) = search(size, size, &EmptyReplicas::NotCounted);
            assert!(won > 0 && lost == 0, "{size}: {lost} of {won}");
            let (_, lost, _) = search(size, size, &EmptyReplicas::Counted);
            assert!(lost > 0, "{size}: the search finds the loss it is for");

            let (won, lost, stopped) = search(size, size, &EmptyReplicas::OneCounted);
            assert_eq!(lost == 0, size % 2 == 0, "{size}: {lost} of {won}");
            assert!(
                stopped > 0,
                "{size}: nothing is left to the vote restriction"
            );
        }
        // The last member was added, and may have been a member before, with
        // records of that time. The record was acknowledged under the old set,
        // or under the new one. Any majority of the old set may be all that
        // answered the last promotion before the change.
        for size in [2, 4] {
            let old = size - 1;
            for listed in 1..1_usize << old {
                let listed: Vec<(u128, u64)> = (0..old as u128)
                    .filter(|node| listed >> node & 1 == 1)
                    .map(|node| (node, 2))
                    .collect();
                if listed.len() < majority(old) {
                    continue;
                }
                let members: Vec<u128> = (0..size as u128).collect();
                let chain = [(4, listed[0].0, answers(&listed), majority(old) as u32)];
                let rule = rule_after(&set(2, &members, 5), &chain);
                for voters in [old, size] {
                    let (won, lost, _) = search(size, voters, &rule);
                    let case = format!("{size}, listed {listed:?}, of {voters}");
                    assert!(won > 0 && lost == 0, "{case}: {lost} of {won}");
                }
            }
            let (_, lost, _) = search(size, old, &EmptyReplicas::OneCounted);
            assert!(lost > 0, "{size}: the list is not needed");
        }
    }

    /// The same with replicas whose disk was put back from an older copy, for
    /// every set of 2 to 5. Each holds 0 to 3 records, or holds 1 and confirmed 2,
    /// which makes it one that lost some, perhaps the third as well. A record was
    /// acknowledged by a majority, an empty replica or one that lost some may have
    /// been among them, and some disk still has it. Nobody is promoted without it.
    ///
    /// The search finds the loss if the answers of those that lost some count.
    #[test]
    fn no_candidate_leads_beside_a_replica_that_lost_some_of_its_records() {
        #[derive(Clone, Copy, PartialEq)]
        enum Disk {
            Holds(u64),
            LostSome,
        }
        const DISKS: [Disk; 5] = [
            Disk::Holds(0),
            Disk::Holds(1),
            Disk::Holds(2),
            Disk::Holds(3),
            Disk::LostSome,
        ];
        const CONFIRMED: u64 = 2;
        let held = |disk: Disk| match disk {
            Disk::Holds(held) => held,
            Disk::LostSome => 1,
        };
        struct Found {
            /// Elections won.
            won: usize,
            /// Those won without the record.
            lost: usize,
        }
        let search = |size: usize, empties: &EmptyReplicas, is_judged: bool| {
            let mut found = Found { won: 0, lost: 0 };
            for combination in 0..DISKS.len().pow(size as u32) {
                let disks: Vec<Disk> = (0..size)
                    .map(|node| DISKS[combination / DISKS.len().pow(node as u32) % DISKS.len()])
                    .collect();
                // A position is never above a boundary that was published.
                let confirmed = if disks.contains(&Disk::LostSome) {
                    CONFIRMED
                } else {
                    1
                };
                for record in 1..=3 {
                    let may_have_held = disks.iter().filter(|disk| {
                        matches!(disk, Disk::Holds(0) | Disk::LostSome) || held(**disk) >= record
                    });
                    let is_gone = disks.iter().all(|disk| held(*disk) < record);
                    if is_gone || may_have_held.count() < majority(size) {
                        continue;
                    }
                    for answering in 0..1_usize << size {
                        let answers = |node: &usize| answering >> node & 1 == 1;
                        for candidate in (0..size).filter(answers) {
                            let id = Uuid::from_u128(candidate as u128);
                            let mut probes: Vec<ReplicaProbe> = (0..size)
                                .map(|node| {
                                    probe(node as u128, answers(&node).then(|| held(disks[node])))
                                })
                                .collect();
                            let behind: Vec<Behind> = (0..size)
                                .filter(|node| disks[*node] == Disk::LostSome && is_judged)
                                .filter(|node| answers(node) && *node != candidate)
                                .map(|node| Behind {
                                    node: Uuid::from_u128(node as u128),
                                    holds: 1,
                                    confirmed: CONFIRMED,
                                    epoch: 1,
                                })
                                .collect();
                            set_aside_behind(&mut probes, size, id, &behind);
                            set_aside_empty(&mut probes, id, empties);
                            if leads(&establish(&probes, size, id, Some(confirmed))) {
                                found.won += 1;
                                found.lost += usize::from(held(disks[candidate]) < record);
                            }
                        }
                    }
                }
            }
            found
        };
        for size in 2..=5 {
            let mut rules = vec![EmptyReplicas::NotCounted];
            if size % 2 == 0 {
                rules.push(EmptyReplicas::OneCounted);
            }
            for empties in rules {
                let Found { won, lost } = search(size, &empties, true);
                assert!(
                    won > 0 && lost == 0,
                    "{size}, {empties:?}: {lost} of {won} won without the record"
                );
                // In a pair both acknowledge every record, so the one that kept its
                // disk has them all.
                let Found { lost, .. } = search(size, &empties, false);
                assert_eq!(
                    lost > 0,
                    size > 2,
                    "{size}, {empties:?}: the search finds the loss it is for"
                );
            }
        }
    }

    /// What makes the exception for even sets safe is the vote restriction.
    /// A (1) is down, B (2) is empty and counts, C (3) holds 100 and D (4) 50.
    /// The boundary three answers prove is 0, and the published floor is 10, so
    /// D would lead without 50 to 99 if C's refusal did not stop it.
    #[test]
    fn in_an_even_set_only_the_most_complete_replica_leads_beside_an_empty_one() {
        let probes = [
            probe(1, None),
            probe(2, Some(0)),
            probe(3, Some(100)),
            probe(4, Some(50)),
        ];
        let rule = EmptyReplicas::OneCounted;
        assert!(leads(&verdict(&probes, 4, 3, Some(10), &rule)));
        assert_eq!(
            verdict(&probes, 4, 4, Some(10), &rule),
            Promotion::CandidateBehindVoters {
                candidate_offset: 50,
                votes: 2,
                required: 3,
                most_complete: (Uuid::from_u128(3), 100),
            }
        );
    }

    fn set(generation: u64, members: &[u128], recorded_at_epoch: u64) -> AdminRangeReplicaSetView {
        AdminRangeReplicaSetView {
            generation,
            members: nodes(members),
            recorded_at_epoch,
        }
    }

    fn answers(offsets: &[(u128, u64)]) -> Vec<QuorumAnswer> {
        offsets
            .iter()
            .map(|(node, offset)| QuorumAnswer {
                node_uuid: Uuid::from_u128(*node),
                offset: *offset,
                lineage: Some(AnswerLineage::Agreed),
            })
            .collect()
    }

    /// The rule after `chain`, each an epoch, the holder, who answered and what
    /// the promotion required.
    fn rule_after(
        set: &AdminRangeReplicaSetView,
        chain: &[(u64, u128, Vec<QuorumAnswer>, u32)],
    ) -> EmptyReplicas {
        let mut history = SetHistory::new(set);
        for (epoch, holder, quorum, required) in chain {
            history.note(set, *epoch, Uuid::from_u128(*holder), quorum, *required);
        }
        EmptyReplicas::rule(true, Some(set), Some(&history))
    }

    /// Which replica the exception is for, as the transition chain tells it.
    /// Every set here was recorded at epoch 5.
    #[test]
    fn the_exception_needs_an_even_set_that_was_led_or_was_made_by_adding_a_member() {
        let one = EmptyReplicas::OneCounted;
        let beside = |listed: &[u128], needed| EmptyReplicas::OneCountedBeside {
            listed: nodes(listed),
            needed,
        };
        let none = EmptyReplicas::NotCounted;
        let of_three = |at: &[(u128, u64)]| (4, 1, answers(at), 2);
        let all = [(1, 9), (2, 9), (3, 9)];

        let alone = (4, 1, Vec::new(), 0);
        let cases = [
            (
                "added to one",
                set(2, &[1, 2], 5),
                vec![alone.clone()],
                beside(&[1], 1),
            ),
            (
                "added to three",
                set(4, &[1, 2, 3, 4], 5),
                vec![of_three(&all)],
                beside(&[1, 2, 3], 2),
            ),
            // Replica 3 may be the empty one, and may have held records. The
            // elections below show that it helps nobody then.
            (
                "one did not answer",
                set(4, &[1, 2, 3, 4], 5),
                vec![of_three(&all[..2])],
                beside(&[1, 2], 2),
            ),
            (
                "added to two",
                set(3, &[1, 2, 3], 5),
                vec![(4, 1, answers(&all[..2]), 2)],
                none.clone(),
            ),
            (
                "removed from three",
                set(4, &[1, 2], 5),
                vec![of_three(&all[..2])],
                none.clone(),
            ),
            (
                "removed, and it had answered",
                set(4, &[1, 2], 5),
                vec![of_three(&all)],
                none.clone(),
            ),
            // Of a first recording, the chain does not say what was before.
            (
                "recorded first",
                set(1, &[1, 2], 5),
                vec![alone.clone()],
                none.clone(),
            ),
            (
                "another node alone",
                set(2, &[1, 2], 5),
                vec![(4, 3, Vec::new(), 0)],
                none.clone(),
            ),
            ("no promotion", set(2, &[1, 2], 5), Vec::new(), none.clone()),
            (
                "the last one before the change decides",
                set(4, &[1, 2, 3, 4], 5),
                vec![(3, 1, answers(&all[..2]), 2), of_three(&all)],
                beside(&[1, 2, 3], 2),
            ),
            (
                "led since",
                set(1, &[1, 2], 5),
                vec![(6, 1, answers(&all[..2]), 2)],
                one.clone(),
            ),
            (
                "led since, and once more with one of them empty",
                set(4, &[1, 2], 5),
                vec![
                    (6, 1, answers(&all[..2]), 2),
                    (7, 1, answers(&[(1, 9), (2, 0)]), 2),
                ],
                one.clone(),
            ),
            (
                "led since, without its whole log on a majority",
                set(4, &[1, 2], 5),
                vec![(6, 1, answers(&[(1, 9), (2, 8)]), 2)],
                none.clone(),
            ),
            (
                "led since, by a node outside it",
                set(4, &[1, 2], 5),
                vec![(6, 3, answers(&all), 2)],
                none.clone(),
            ),
            (
                "an odd set, led",
                set(1, &[1, 2, 3], 5),
                vec![(6, 1, answers(&all), 2)],
                none.clone(),
            ),
        ];
        for (case, set, chain, expected) in &cases {
            assert_eq!(&rule_after(set, chain), expected, "{case}");
        }

        // The set was recorded between a node's read of the lease and its read
        // of the set: it was promoted under the new set, at the old epoch.
        let raced = (5, 1, answers(&all), 3);
        let four = set(4, &[1, 2, 3, 4], 5);
        assert_eq!(rule_after(&four, &[of_three(&all), raced]), none);
        // Below the level that records verdicts, answers that did not count
        // are left out of the record (#577). Those it names are old members all
        // the same.
        let mut legacy = answers(&all[..2]);
        for answer in &mut legacy {
            answer.lineage = None;
        }
        assert_eq!(rule_after(&four, &[(4, 1, legacy, 2)]), beside(&[1, 2], 2));
        // What was read for another generation says nothing.
        let mut led = SetHistory::new(&set(1, &[1, 2], 5));
        led.note(
            &set(1, &[1, 2], 5),
            6,
            Uuid::from_u128(1),
            &answers(&all[..2]),
            2,
        );
        assert_eq!(
            EmptyReplicas::rule(true, Some(&set(3, &[1, 2], 5)), Some(&led)),
            none
        );
        assert_eq!(EmptyReplicas::rule(true, Some(&four), None), none);
        assert_eq!(
            EmptyReplicas::rule(false, Some(&four), None),
            EmptyReplicas::Counted
        );
    }

    /// The elections that follow a change of the set, or a lost disk in one
    /// that does not change. Offsets by replica, 1 first; `None` is down.
    #[test]
    fn a_set_that_grows_elects_at_once_and_one_that_lost_a_disk_loses_no_record() {
        let before = |quorum: &[(u128, u64)], required| vec![(4, 1, answers(quorum), required)];
        let since = |quorum: &[(u128, u64)], required| vec![(6, 1, answers(quorum), required)];
        let old = [(1, 100), (2, 100), (3, 100)];
        let some = Some(100);
        let empty = Some(0);
        for (case, set, chain, offsets, leaders) in [
            // 1 and 3 answered, then 2 came back, and 1 and 2 acknowledged up
            // to 100. 4 was added and got 5 records. 2 lost its disk, 1 is down.
            (
                "3 to 4, and an old one lost its disk",
                set(4, &[1, 2, 3, 4], 5),
                before(&[(1, 50), (3, 50)], 2),
                vec![None, empty, Some(50), Some(5)],
                vec![],
            ),
            // Grown by an empty replica.
            (
                "1 to 2",
                set(2, &[1, 2], 5),
                before(&[], 0),
                vec![some, empty],
                vec![1],
            ),
            (
                "2 to 3",
                set(3, &[1, 2, 3], 5),
                before(&old[..2], 2),
                vec![some, some, empty],
                vec![1, 2],
            ),
            (
                "3 to 4",
                set(4, &[1, 2, 3, 4], 5),
                before(&old, 2),
                vec![some, some, some, empty],
                vec![1, 2, 3],
            ),
            (
                "3 to 4, one down",
                set(4, &[1, 2, 3, 4], 5),
                before(&old, 2),
                vec![None, some, some, empty],
                vec![2, 3],
            ),
            // Replica 3 did not answer the last promotion before the change:
            // it was down, or its disk was full. It still is.
            (
                "3 to 4, one down since before",
                set(4, &[1, 2, 3, 4], 5),
                before(&old[..2], 2),
                vec![some, some, None, empty],
                vec![1, 2],
            ),
            // Now it is back and 1 is down. That 2 and 3 hold everything is not
            // known, so they wait for 1.
            (
                "3 to 4, one back and another down",
                set(4, &[1, 2, 3, 4], 5),
                before(&old[..2], 2),
                vec![None, some, some, empty],
                vec![],
            ),
            // The first case with 1 up: it holds everything, and 3 and 4 vote for it.
            (
                "3 to 4, an old one lost its disk and the leader is up",
                set(4, &[1, 2, 3, 4], 5),
                before(&[(1, 50), (3, 50)], 2),
                vec![some, empty, Some(50), Some(5)],
                vec![1],
            ),
            // The two up may both lack what 1 and 2 acknowledged.
            (
                "2 to 3, one down",
                set(3, &[1, 2, 3], 5),
                before(&old[..2], 2),
                vec![None, some, empty],
                vec![],
            ),
            // 1 has a record that 2 never received. Only 1 has a majority.
            (
                "2 to 3, the old leader ahead",
                set(3, &[1, 2, 3], 5),
                before(&old[..2], 2),
                vec![Some(101), some, empty],
                vec![1],
            ),
            // One disk lost in a set that has been led.
            (
                "of 2",
                set(1, &[1, 2], 5),
                since(&old[..2], 2),
                vec![some, empty],
                vec![1],
            ),
            (
                "of 4",
                set(1, &[1, 2, 3, 4], 5),
                since(&old, 3),
                vec![None, empty, some, Some(50)],
                vec![3],
            ),
            // 50 to 99 were acknowledged by 1 and 2. 1 is down, 2 lost its
            // disk, 3 is behind, and 4 was added and holds 5 records.
            (
                "of the old 3 in 4",
                set(4, &[1, 2, 3, 4], 5),
                before(&old[..2], 2),
                vec![None, empty, Some(50), Some(5)],
                vec![],
            ),
            // 50 to 99 were acknowledged by 2 and 3. 3 was removed, 2 lost its
            // disk, 1 is behind.
            (
                "3 to 2",
                set(4, &[1, 2], 5),
                before(&old[..2], 2),
                vec![Some(50), empty],
                vec![],
            ),
        ] {
            let rule = rule_after(&set, &chain);
            let probes: Vec<_> = (1..)
                .zip(&offsets)
                .map(|(node, held)| probe(node, *held))
                .collect();
            let led: Vec<u128> = (1..=offsets.len() as u128)
                .filter(|node| leads(&verdict(&probes, offsets.len(), *node, Some(10), &rule)))
                .collect();
            assert_eq!(led, leaders, "{case}");
        }
    }

    /// #727: which epoch a refused candidate has to reach, and when reaching
    /// one would not help.
    #[test]
    fn the_epoch_to_reach_is_the_lowest_that_completes_a_majority() {
        let holding = |node: u128, epoch: u64| ReplicaProbe {
            node_id: Uuid::from_u128(node),
            local_committed_offset: None,
            lineage: AnswerLineage::Unknown,
            holds: Some(epoch),
        };
        let me = Uuid::from_u128(1);
        for (case, probes, factor, reach) in [
            (
                "one is enough",
                vec![probe(1, Some(9)), holding(2, 9), holding(3, 7)],
                3,
                Some(7),
            ),
            (
                "the other is down",
                vec![probe(1, Some(9)), holding(2, 9), probe(3, None)],
                3,
                Some(9),
            ),
            (
                "two are needed",
                vec![
                    probe(1, Some(9)),
                    holding(2, 9),
                    holding(3, 7),
                    probe(4, None),
                    probe(5, None),
                ],
                5,
                Some(9),
            ),
            (
                "one is not enough",
                vec![
                    probe(1, Some(9)),
                    holding(2, 9),
                    probe(3, None),
                    probe(4, None),
                    probe(5, None),
                ],
                5,
                None,
            ),
            (
                "a majority answered",
                vec![probe(1, Some(9)), probe(2, Some(9)), holding(3, 7)],
                3,
                None,
            ),
            (
                "nobody holds more",
                vec![probe(1, Some(9)), probe(2, None), probe(3, None)],
                3,
                None,
            ),
            (
                "this log too",
                vec![holding(1, 12), holding(2, 9), holding(3, 7)],
                3,
                Some(12),
            ),
        ] {
            assert_eq!(
                epoch_a_majority_would_accept(&probes, factor, me),
                reach,
                "{case}"
            );
        }
    }

    /// REGRESSION shape, from #240's #265 postmortem: A acknowledges a
    /// record on {A, B} and dies; B answers 101, candidate C answers 100.
    /// The floor computes to 100 and C holds it, so every pre-§5.4.1 check
    /// passed — and B's acknowledged record was then reconciled away under
    /// C's boundary. The election restriction refuses C: only one fenced
    /// replica is at or below C's offset, and one is not a majority.
    /// The boundary never falls below a watermark the range already
    /// published (#449): two majorities that share one member can prove a
    /// lower k-th offset, and that is refused, naming the replica that
    /// holds the most.
    #[test]
    fn a_boundary_below_the_published_watermark_is_refused() {
        // Replica 3 held the previously published 100; the other two are
        // behind, so the k-th highest of this majority is 90.
        let probes = [probe(1, Some(90)), probe(2, Some(80)), probe(3, Some(100))];
        // A candidate below the floor is refused, naming the replica that
        // holds it.
        assert_eq!(
            establish(&probes, 3, Uuid::from_u128(1), Some(100)),
            Promotion::BelowPublished {
                committed_offset: 90,
                published_floor: 100,
                most_complete: (Uuid::from_u128(3), 100),
            },
            "90 is below the published 100, and node 1 does not hold 100"
        );
        // The candidate that HOLDS the floor publishes the floor, not the
        // lower order statistic: the range stays leadable by its holder.
        assert!(
            matches!(
                establish(&probes, 3, Uuid::from_u128(3), Some(100)),
                Promotion::Established {
                    committed_offset: 100,
                    ..
                }
            ),
            "{:?}",
            establish(&probes, 3, Uuid::from_u128(3), Some(100))
        );
        // At the floor, or with no floor to hold, the boundary stands as
        // the quorum proved it.
        assert!(matches!(
            establish(&probes, 3, Uuid::from_u128(3), Some(90)),
            Promotion::Established {
                committed_offset: 90,
                ..
            }
        ));
        assert!(matches!(
            establish(&probes, 3, Uuid::from_u128(3), None),
            Promotion::Established {
                committed_offset: 90,
                ..
            }
        ));
    }

    #[test]
    fn a_candidate_a_fenced_replica_would_refuse_the_vote_is_not_promoted() {
        let outcome = establish(
            &[probe(2, Some(101)), probe(3, Some(100))],
            3,
            Uuid::from_u128(3),
            None,
        );
        assert_eq!(
            outcome,
            Promotion::CandidateBehindVoters {
                candidate_offset: 100,
                votes: 1,
                required: 2,
                most_complete: (Uuid::from_u128(2), 101),
            },
            "a candidate counting a fenced replica ahead of its own log used to promote at a              floor below an acknowledged record; the replica ahead is the one that must win"
        );
    }

    /// The remedy the refusal names: the more complete replica promotes over
    /// the identical probe set.
    #[test]
    fn the_replica_the_refusal_names_promotes_over_the_same_probes() {
        let outcome = establish(
            &[probe(2, Some(101)), probe(3, Some(100))],
            3,
            Uuid::from_u128(2),
            None,
        );
        match outcome {
            Promotion::Established {
                committed_offset, ..
            } => assert_eq!(
                committed_offset, 100,
                "the floor is still what the quorum can vouch for; the record above it is                  protected by the candidate holding it, not by the floor"
            ),
            other => panic!("the most complete replica must promote: {other:?}"),
        }
    }

    /// Deliberately Raft's PER-VOTER form, not candidate-holds-the-maximum:
    /// at RF 5 a candidate with a majority at or below it may lead even
    /// though one fenced replica is ahead — the record making that replica
    /// ahead was never acknowledged (its quorum would have needed three),
    /// and refusing here would trade availability for nothing.
    #[test]
    fn a_majority_at_or_below_the_candidate_promotes_despite_a_more_complete_minority() {
        let outcome = establish(
            &[
                probe(2, Some(101)),
                probe(3, Some(100)),
                probe(4, Some(100)),
                probe(5, Some(100)),
            ],
            5,
            Uuid::from_u128(3),
            None,
        );
        match outcome {
            Promotion::Established {
                committed_offset, ..
            } => assert_eq!(committed_offset, 100),
            other => panic!("a candidate with majority votes must promote: {other:?}"),
        }
    }

    #[test]
    fn a_majority_needs_more_than_half_even_at_even_sizes() {
        assert_eq!(majority(1), 1);
        assert_eq!(majority(3), 2);
        // 3-of-4, not 2-of-4: at even sizes half is not a majority, and two
        // disjoint groups of 2 could each call themselves one.
        assert_eq!(majority(4), 3);
        assert_eq!(majority(5), 3);
    }

    /// The central rule: take what a quorum can prove, not what the
    /// furthest-ahead replica happens to hold.
    #[test]
    fn the_boundary_is_what_a_majority_can_vouch_for() {
        let promotion = establish(
            &[probe(1, Some(100)), probe(2, Some(90)), probe(3, Some(50))],
            3,
            Uuid::from_u128(1),
            None,
        );
        let Promotion::Established {
            committed_offset, ..
        } = promotion
        else {
            panic!("expected an established boundary, got {promotion:?}")
        };
        assert_eq!(
            committed_offset, 90,
            "two of three replicas hold 90; only one holds 100"
        );
    }

    /// Taking the maximum would expose records the old leader never managed to
    /// acknowledge — records that can still be lost.
    #[test]
    fn a_lone_replica_ahead_of_the_pack_does_not_set_the_boundary() {
        let promotion = establish(
            &[
                probe(1, Some(1_000)),
                probe(2, Some(10)),
                probe(3, Some(10)),
            ],
            3,
            Uuid::from_u128(1),
            None,
        );
        assert!(matches!(
            promotion,
            Promotion::Established {
                committed_offset: 10,
                ..
            }
        ));
    }

    /// Taking the minimum would discard offsets a quorum genuinely holds and
    /// stall the range behind its slowest member.
    #[test]
    fn a_lagging_replica_does_not_drag_the_boundary_down() {
        let promotion = establish(
            &[probe(1, Some(100)), probe(2, Some(100)), probe(3, Some(0))],
            3,
            Uuid::from_u128(1),
            None,
        );
        assert!(matches!(
            promotion,
            Promotion::Established {
                committed_offset: 100,
                ..
            }
        ));
    }

    /// Without a quorum the only safe answer is to refuse. Promoting anyway
    /// would publish a high-water mark nobody had confirmed.
    #[test]
    fn too_few_answers_refuses_rather_than_guessing() {
        let promotion = establish(
            &[probe(1, Some(100)), probe(2, None), probe(3, None)],
            3,
            Uuid::from_u128(1),
            None,
        );
        assert_eq!(
            promotion,
            Promotion::QuorumUnavailable {
                answered: 1,
                required: 2,
                unproven: 0,
            }
        );
    }

    /// A replica that is merely slow to answer must not be counted as holding
    /// offset zero — that would drag the boundary to nothing.
    #[test]
    fn an_unreachable_replica_is_absent_not_zero() {
        let promotion = establish(
            &[probe(1, Some(100)), probe(2, Some(100)), probe(3, None)],
            3,
            Uuid::from_u128(1),
            None,
        );
        assert!(
            matches!(
                promotion,
                Promotion::Established {
                    committed_offset: 100,
                    ..
                }
            ),
            "two answers meet the majority of three; the silent one is not a zero"
        );
    }

    /// The gate Codex's 50/90/90 scenario demands: a quorum can prove 90, but
    /// a leader whose own log ends at 50 must not publish it — the produce
    /// fast path would then acknowledge fresh writes into offsets 50..90 that
    /// are occupied by committed records the leader never held.
    #[test]
    fn a_leader_behind_the_proven_boundary_is_refused() {
        let promotion = establish(
            &[probe(1, Some(50)), probe(2, Some(90)), probe(3, Some(90))],
            3,
            Uuid::from_u128(1),
            None,
        );
        assert_eq!(
            promotion,
            Promotion::LeaderBehind {
                committed_offset: 90,
                leader_committed_offset: Some(50),
            }
        );
    }

    /// Exactly AT the boundary is servable: the leader holds everything the
    /// quorum can prove. Only strictly behind is refused.
    #[test]
    fn a_leader_at_the_proven_boundary_promotes() {
        let promotion = establish(
            &[probe(1, Some(90)), probe(2, Some(90)), probe(3, Some(100))],
            3,
            Uuid::from_u128(1),
            None,
        );
        assert!(matches!(
            promotion,
            Promotion::Established {
                committed_offset: 90,
                ..
            }
        ));
    }

    /// A leader whose own probe is missing cannot publish any boundary,
    /// however many followers answered — it cannot verify its own disk covers
    /// what it is about to advertise.
    #[test]
    fn a_leader_that_did_not_answer_its_own_probe_is_refused() {
        let promotion = establish(
            &[probe(1, None), probe(2, Some(90)), probe(3, Some(90))],
            3,
            Uuid::from_u128(1),
            None,
        );
        assert_eq!(
            promotion,
            Promotion::LeaderBehind {
                committed_offset: 90,
                leader_committed_offset: None,
            }
        );
    }

    /// A standalone range is its own quorum; requiring anyone else would make
    /// single-replica deployments unpromotable.
    #[test]
    fn a_single_replica_range_promotes_on_its_own_view() {
        let promotion = establish(&[probe(1, Some(42))], 1, Uuid::from_u128(1), None);
        assert!(matches!(
            promotion,
            Promotion::Established {
                committed_offset: 42,
                ..
            }
        ));
    }

    /// #577, the issue's own shape: the candidate and one replica answer,
    /// the third is unreachable. The replica answered with the candidate's
    /// offset, but its lineage could not be compared (no epoch history), so
    /// that offset is a count of records whatever wrote them. By offset it
    /// completed the majority and promotion established; it must not.
    #[test]
    fn an_unknown_lineage_replica_does_not_complete_a_majority() {
        let promotion = establish(
            &[
                probe(1, Some(100)),
                probe_with(2, 100, AnswerLineage::Unknown),
                probe(3, None),
            ],
            3,
            Uuid::from_u128(1),
            None,
        );
        assert_eq!(
            promotion,
            Promotion::LineageUnproven {
                answered: 1,
                required: 2,
                unproven: 1,
            },
            "an answer whose lineage was not proven was counted toward the quorum, or the \
             refusal was not told apart from a quorum shortfall (#636)"
        );
    }

    /// #636: the two refusals are told apart by what would fix them. Too few
    /// answers is a shortfall waiting can cure; enough answers that cannot
    /// prove their lineage is not, and says so. #607's rule is unchanged in
    /// both: the Unknown answers are counted by neither.
    #[test]
    fn a_lineage_refusal_is_distinguishable_from_a_quorum_shortfall() {
        let shortfall = establish(
            &[
                probe(1, Some(100)),
                probe_with(2, 100, AnswerLineage::Unknown),
                probe(3, None),
            ],
            5,
            Uuid::from_u128(1),
            None,
        );
        assert_eq!(
            shortfall,
            Promotion::QuorumUnavailable {
                answered: 1,
                required: 3,
                unproven: 1,
            },
            "two of five answered: a shortfall, whatever their lineage"
        );
        // Every replica answered, none with history: the #607 shape.
        let unproven = establish(
            &[
                probe_with(1, 100, AnswerLineage::Unknown),
                probe_with(2, 100, AnswerLineage::Unknown),
                probe_with(3, 100, AnswerLineage::Unknown),
            ],
            3,
            Uuid::from_u128(1),
            None,
        );
        assert_eq!(
            unproven,
            Promotion::LineageUnproven {
                answered: 0,
                required: 2,
                unproven: 3,
            }
        );
        assert_ne!(
            std::mem::discriminant(&shortfall),
            std::mem::discriminant(&unproven)
        );
    }

    /// #636: under an attestation the candidate it names counts Unknown
    /// answers - and only that relaxes. The #607 shape promotes; the floor,
    /// the vote restriction and the published watermark still refuse what
    /// they always refused.
    #[test]
    fn under_an_attestation_unknown_answers_count_and_nothing_else_relaxes() {
        let history_less = [
            probe_with(1, 100, AnswerLineage::Unknown),
            probe_with(2, 100, AnswerLineage::Unknown),
            probe_with(3, 90, AnswerLineage::Unknown),
        ];
        let Promotion::Established {
            committed_offset,
            answered,
            unproven,
        } = establish_under_attestation(&history_less, 3, Uuid::from_u128(1), None)
        else {
            panic!("the attested candidate must promote over a history-less range")
        };
        assert_eq!(committed_offset, 100);
        assert_eq!(answered.len(), 3, "every Unknown answer was counted");
        assert!(unproven.is_empty());

        // A replica ahead of the attested candidate still refuses the vote,
        // and is named: the operator should attest that one instead.
        assert_eq!(
            establish_under_attestation(
                &[
                    probe_with(1, 90, AnswerLineage::Unknown),
                    probe_with(2, 100, AnswerLineage::Unknown),
                    probe_with(3, 100, AnswerLineage::Unknown),
                ],
                3,
                Uuid::from_u128(1),
                None,
            ),
            Promotion::LeaderBehind {
                committed_offset: 100,
                leader_committed_offset: Some(90),
            }
        );
        assert!(matches!(
            establish_under_attestation(
                &[
                    probe_with(1, 100, AnswerLineage::Unknown),
                    probe_with(2, 101, AnswerLineage::Unknown),
                ],
                3,
                Uuid::from_u128(1),
                None,
            ),
            Promotion::CandidateBehindVoters { votes: 1, .. }
        ));
        // ...and a published watermark it cannot hold.
        assert!(matches!(
            establish_under_attestation(&history_less, 3, Uuid::from_u128(1), Some(150)),
            Promotion::BelowPublished { .. }
        ));
        // ...and absent replicas are still absent.
        assert!(matches!(
            establish_under_attestation(
                &[
                    probe_with(1, 100, AnswerLineage::Unknown),
                    probe(2, None),
                    probe(3, None),
                ],
                3,
                Uuid::from_u128(1),
                None,
            ),
            Promotion::QuorumUnavailable { answered: 1, .. }
        ));
    }

    /// #577: nor does an Unknown answer move the boundary. By offset, the
    /// k-th highest of {500, 100, 90} is 100; replica 3's 500 is records
    /// nobody proved are the candidate's, so the boundary is what the two
    /// proven answers hold, and it is set aside in the record.
    #[test]
    fn an_unknown_lineage_replica_does_not_set_the_boundary() {
        let promotion = establish(
            &[
                probe(1, Some(100)),
                probe(2, Some(90)),
                probe_with(3, 500, AnswerLineage::Unknown),
            ],
            3,
            Uuid::from_u128(1),
            None,
        );
        let Promotion::Established {
            committed_offset,
            answered,
            unproven,
        } = promotion
        else {
            panic!("two proven answers are a majority of three: {promotion:?}")
        };
        assert_eq!(committed_offset, 90, "the unknown 500 lifted the boundary");
        assert_eq!(answered.len(), 2);
        assert_eq!(
            unproven.into_iter().collect::<Vec<_>>(),
            vec![(Uuid::from_u128(3), 500)]
        );
    }

    /// #577: a replica that discarded a diverged suffix and THEN answered
    /// holds the candidate's history up to its offset, as surely as one that
    /// never diverged. It counts.
    #[test]
    fn a_reconciled_replica_counts() {
        let promotion = establish(
            &[
                probe(1, Some(100)),
                probe_with(
                    2,
                    100,
                    AnswerLineage::Reconciled {
                        truncated_records: 3,
                    },
                ),
                probe(3, None),
            ],
            3,
            Uuid::from_u128(1),
            None,
        );
        assert!(
            matches!(
                promotion,
                Promotion::Established {
                    committed_offset: 100,
                    ..
                }
            ),
            "{promotion:?}"
        );
    }

    fn starts(entries: &[(u64, u64)]) -> Vec<EpochStart> {
        entries
            .iter()
            .map(|(epoch, start_offset)| EpochStart {
                epoch: *epoch,
                start_offset: *start_offset,
            })
            .collect()
    }

    /// #577: the verdict the candidate draws from what it sent and what the
    /// fenced replica returned, case by case - each the way a real fence
    /// leaves the two vectors (both sides adopt the new epoch at their OWN
    /// tail, which is bookkeeping, not dispute).
    #[test]
    fn the_verdict_on_a_fenced_answer() {
        // Candidate at 100 under epochs 1 and 2, fenced at 3.
        let candidate = starts(&[(1, 0), (2, 50), (3, 100)]);

        // Lagging but agreeing: the replica's only difference is where it
        // adopted 3, at its own tail.
        assert_eq!(
            fenced_lineage(&candidate, &starts(&[(1, 0), (2, 50), (3, 90)]), 90, 0, 100),
            AnswerLineage::Agreed
        );
        // Lagging so far it never saw epoch 2: every record it holds is
        // epoch 1's, as on the candidate.
        assert_eq!(
            fenced_lineage(&candidate, &starts(&[(1, 0), (3, 40)]), 40, 0, 100),
            AnswerLineage::Agreed
        );
        // Diverged and reconciled: it discarded what a rival epoch wrote and
        // re-anchored 3 where the candidate has it.
        assert_eq!(
            fenced_lineage(
                &candidate,
                &starts(&[(1, 0), (2, 50), (3, 100)]),
                100,
                4,
                100
            ),
            AnswerLineage::Reconciled {
                truncated_records: 4
            }
        );
        // No history on the replica (records, no journal): Unknown.
        assert_eq!(
            fenced_lineage(&candidate, &[], 100, 0, 100),
            AnswerLineage::Unknown
        );
        // No history on the CANDIDATE: nothing is provable about anyone.
        assert_eq!(
            fenced_lineage(&[], &starts(&[(1, 0), (3, 90)]), 90, 0, 100),
            AnswerLineage::Unknown
        );
        // A replica holding nothing disputes nothing, even against a
        // candidate with no history (a fresh range's first promotion).
        assert_eq!(fenced_lineage(&[], &[], 0, 0, 0), AnswerLineage::Agreed);
        assert_eq!(
            fenced_lineage(&[], &starts(&[(3, 0)]), 0, 0, 0),
            AnswerLineage::Agreed
        );
        // #611: AHEAD of the candidate in the candidate's own last epoch.
        // The two disagree only from 100, where the candidate's adoption of
        // 3 owns no record, so every record the candidate holds is agreed.
        // The replica kept 100..120 and its answer counts, above the
        // candidate, which is the vote it refuses.
        assert_eq!(
            fenced_lineage(
                &candidate,
                &starts(&[(1, 0), (2, 50), (3, 120)]),
                120,
                0,
                100
            ),
            AnswerLineage::Agreed
        );
        // The same answer judged by a candidate that HOLDS records past 100:
        // the replica's records there are not the candidate's, unproven.
        assert_eq!(
            fenced_lineage(
                &candidate,
                &starts(&[(1, 0), (2, 50), (3, 120)]),
                120,
                0,
                110
            ),
            AnswerLineage::Unknown
        );
        // A divergence below the replica's tail that it did not act on (the
        // retention-confined dispute): its offset is not proven.
        assert_eq!(
            fenced_lineage(&candidate, &starts(&[(1, 0), (7, 50), (3, 90)]), 90, 0, 100),
            AnswerLineage::Unknown
        );
    }

    #[test]
    fn nothing_answering_is_never_an_established_zero() {
        assert!(matches!(
            establish(
                &[probe(1, None), probe(2, None), probe(3, None)],
                3,
                Uuid::from_u128(1),
                None,
            ),
            Promotion::QuorumUnavailable { answered: 0, .. }
        ));
    }
}
