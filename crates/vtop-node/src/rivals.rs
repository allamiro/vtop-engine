//! Which older epochs may have written a record a new leader does not know of
//! (#727). `vtop_broker::inherited` has the rule that uses them, and the
//! history it exists for.
//!
//! A leader at epoch `e` knows of an older epoch `t` from three sources: the
//! transition chain in metadata, which names the node `t` was granted to; the
//! histories the replicas returned from the fence at `e`; and its own log. A
//! replica fenced at `e` takes nothing from `t` any more.
//!
//! | Replica set | `t` cannot have written a record unknown to this leader if |
//! |---|---|
//! | Any | this leader held `t`, and its own log still has records of `t`: it wrote each of them there first |
//! | Up to [`HISTORY_DECIDES_UP_TO`] members, `t` granted under the set recorded now | the node that held `t` gave its verdict on `t`, it answered the fence, and its history owns no record of `t` |
//! | Larger, or `t` is from before the set recorded now | the node that held `t` refused to lead under it, it answered the fence before the chain was read, and this leader's log has no records of its own from an epoch between `t` and `e` |
//!
//! Everything else counts as a rival: an epoch the chain does not name or
//! only as part of a folded run, a holder that did not answer or has no
//! usable history. So does an epoch whose holder lost records
//! (`crate::confirmed`): they may be the ones of that epoch, and then neither its
//! answer nor its history shows them.
//!
//! # The holder may not be the one that led
//!
//! Metadata that was restored from an older copy grants an epoch a second time.
//! The node that gets it passes it over, since the replicas know it already
//! (`lease_agent/used_epochs.rs`), but the chain names that node now, and not
//! the one that led under `t` and may still have records of it. The verdict
//! tells the two apart: a node gives one on an epoch that was new when it asked
//! for it, and none on an epoch that it passed over. So where the chain has no
//! verdict, no history of the holder and no answer of it counts. A node that
//! has no epoch history asks nobody, and its refusal, `lineage_unproven`, says
//! nothing either.
//!
//! What that costs: a node that died between its grant and its verdict looks the
//! same. Its return ends no wait then, and only a new record does.
//!
//! The copy may also have been made between a refusal and a later promotion of the
//! same node at the same epoch. In a small set its history shows what it wrote. In
//! a larger one its answer does: records in place of this leader's make its lineage
//! unprovable, and then it is not among those that answered. Only a leader of a
//! newer epoch can have cut them. If another node led under that one, the walk ends
//! there. If this leader did, the walk goes on, and so no refusal below it counts.

use crate::confirmed::Behind;
use std::collections::VecDeque;
use uuid::Uuid;
use vtop_broker::inherited::{FencedHistory, Rival};
use vtop_meta::transport::{AdminRangeReplicaSetView, AdminTransitionView};
use vtop_meta::{PromotionOutcome, PromotionRefusal, TransitionOutcome};

/// The largest replica set in which the history of the node that held an epoch
/// is enough to rule that epoch out.
///
/// A leader writes a record to its own log first. With three members a second
/// copy is a majority already, so the record cannot be on others only. With
/// five it can: the leader of `t` puts `x` on itself and on D, a later leader
/// overwrites the holder's copy and sees a history without `t`, and D still
/// holds `x` and can win with it. Four members were argued to be safe as well,
/// and searched only for a few epochs. A wait costs less than a mistake here,
/// so four follow the stricter rule.
const HISTORY_DECIDES_UP_TO: usize = 3;

/// How many of the newest transitions are kept. An epoch further back is
/// taken for a rival nobody can rule out.
const TRANSITIONS_KEPT: usize = 64;

/// One grant, as the transition chain records it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Grant {
    epoch: u64,
    holder: Uuid,
    verdict: Verdict,
}

/// What the holder of an epoch reported about it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Verdict {
    /// It led under it.
    Led,
    /// It was new, and the holder did not lead under it.
    DidNotLead,
    /// Nothing that says that nobody else led under it before.
    Nothing,
}

impl From<&TransitionOutcome> for Verdict {
    fn from(outcome: &TransitionOutcome) -> Self {
        let TransitionOutcome::Reported { outcome, .. } = outcome else {
            return Self::Nothing;
        };
        match outcome {
            PromotionOutcome::Established { .. } => Self::Led,
            PromotionOutcome::Refused {
                reason: PromotionRefusal::LineageUnproven,
            } => Self::Nothing,
            PromotionOutcome::Refused { .. } => Self::DidNotLead,
        }
    }
}

/// What one scan of the transition chain says about the epochs before the one
/// being verified.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct GrantHistory {
    /// The replicas whose answer to the fence counted when the scan BEGAN. One
    /// that answered only later may have been established and written after the
    /// chain was read.
    answered: Vec<Uuid>,
    /// The replicas whose history does not show all they wrote.
    lost_records: Vec<Uuid>,
    /// Newest last.
    grants: VecDeque<Grant>,
}

impl GrantHistory {
    pub(crate) fn new(answered: &[Uuid]) -> Self {
        Self {
            answered: answered.to_vec(),
            lost_records: Vec::new(),
            grants: VecDeque::new(),
        }
    }

    /// Take the next transition of the chain, in epoch order.
    pub(crate) fn note(&mut self, view: &AdminTransitionView) {
        // A folded run names one holder for many grants.
        if view.epoch_from.checked_add(1) != Some(view.epoch_to) {
            return;
        }
        if self.grants.len() == TRANSITIONS_KEPT {
            self.grants.pop_front();
        }
        self.grants.push_back(Grant {
            epoch: view.epoch_to,
            holder: view.holder_to,
            verdict: Verdict::from(&view.outcome),
        });
    }

    /// The same chain, with nothing ruled out by what the replicas `behind` say.
    pub(crate) fn without_the_word_of(mut self, behind: &[Behind]) -> Self {
        self.lost_records = behind.iter().map(|replica| replica.node).collect();
        self
    }

    fn grant_of(&self, epoch: u64) -> Option<Grant> {
        let mut grants = self.grants.iter().rev();
        grants.find(|grant| grant.epoch == epoch).copied()
    }
}

/// The set a promotion is counted over.
#[derive(Clone, Copy)]
pub(crate) struct CountedSet<'a> {
    pub(crate) configured_size: usize,
    pub(crate) recorded: Option<&'a AdminRangeReplicaSetView>,
}

impl CountedSet<'_> {
    /// Whether one holder's history can rule `epoch` out.
    fn history_decides(&self, epoch: u64) -> bool {
        let Some(set) = self.recorded else {
            return self.configured_size <= HISTORY_DECIDES_UP_TO;
        };
        // An epoch granted under another set may have replicated to a node
        // that is in this one no more. Before the first recorded set there
        // was no change to speak of.
        let under_this_set = set.generation <= 1 || epoch > set.recorded_at_epoch;
        set.members.len() <= HISTORY_DECIDES_UP_TO && under_this_set
    }
}

/// The rivals of a leader `leader` promoted at `fencing_epoch`, newest first.
/// `histories` are what the fence at that epoch brought back, the leader's own
/// included; `chain` is `None` when metadata was not asked.
///
/// The walk goes on past a rival that a later answer can rule out, and ends at
/// one that none can: while it stands, nothing older changes any answer. It
/// must not end at the epoch that owns the leader's last record. A promotion
/// publishes a boundary, which can lie below the tail and end in an older
/// epoch than the log does, and the rival to that record is older too.
pub(crate) fn rivals(
    leader: Uuid,
    fencing_epoch: u64,
    set: CountedSet<'_>,
    chain: Option<&GrantHistory>,
    histories: &[FencedHistory],
) -> Vec<Rival> {
    let history_of = |node: Uuid| {
        histories
            .iter()
            .find(|history| history.node_id == node && history.fencing_epoch == fencing_epoch)
    };
    let mut found = Vec::new();
    // Whether this leader wrote under an epoch above the one that is looked at. It
    // may have cut what the holder of that one wrote.
    let mut led_since = false;
    for epoch in (1..fencing_epoch).rev() {
        let Some((chain, grant)) = chain.and_then(|chain| Some((chain, chain.grant_of(epoch)?)))
        else {
            found.push(Rival {
                epoch,
                holder: None,
                history_rules_out: false,
            });
            break;
        };
        let history = history_of(grant.holder);
        // If metadata granted it twice, another node may have written them. That
        // one's log begins with the same records then, so it cuts none of them.
        if grant.holder == leader && history.is_some_and(|own| own.owns_a_record_of(epoch)) {
            led_since = true;
            continue;
        }
        let lost_records = chain.lost_records.contains(&grant.holder);
        let history_decides =
            set.history_decides(epoch) && grant.verdict != Verdict::Nothing && !lost_records;
        let ruled_out = if lost_records {
            false
        } else if history_decides {
            history.is_some_and(|history| history.owns_no_record_of(epoch))
        } else {
            grant.verdict == Verdict::DidNotLead
                && !led_since
                && chain.answered.contains(&grant.holder)
        };
        if ruled_out {
            continue;
        }
        found.push(Rival {
            epoch,
            holder: Some(grant.holder),
            history_rules_out: history_decides,
        });
        if !history_decides {
            break;
        }
    }
    found
}

#[cfg(test)]
mod tests {
    use super::*;
    use vtop_broker::fencing_epochs::FencingEpochJournal;

    const A: Uuid = Uuid::from_u128(1);
    const B: Uuid = Uuid::from_u128(2);
    const C: Uuid = Uuid::from_u128(3);
    const D: Uuid = Uuid::from_u128(4);
    const E: Uuid = Uuid::from_u128(5);

    /// What a replica fenced at `fenced_at` answers, with a history its own
    /// journal wrote: `adopted` are the epochs and the log end each was adopted
    /// at. A journal opened over records it cannot name stays empty.
    fn answer(node_id: Uuid, fenced_at: u64, adopted: &[(u64, u64)], end: u64) -> FencedHistory {
        let dir = tempfile::tempdir().unwrap();
        let mut journal = FencingEpochJournal::open(dir.path().join("fencing-epochs")).unwrap();
        for (epoch, tail) in adopted {
            journal.record_adoption(*epoch, *tail).unwrap();
        }
        FencedHistory {
            node_id,
            fencing_epoch: fenced_at,
            epoch_starts: journal.entries().to_vec(),
            next_offset: end,
        }
    }

    fn grant(epoch: u64, holder: Uuid) -> AdminTransitionView {
        run(epoch - 1, epoch, holder)
    }

    fn run(epoch_from: u64, epoch_to: u64, holder: Uuid) -> AdminTransitionView {
        AdminTransitionView {
            epoch_from,
            epoch_to,
            holder_from: None,
            holder_to: holder,
            grant: vtop_meta::GrantKind::Election,
            granted_at_ms: 0,
            granted_apply_index: epoch_to,
            outcome: TransitionOutcome::Pending,
            mac: None,
        }
    }

    fn refused_for(epoch: u64, holder: Uuid, reason: PromotionRefusal) -> AdminTransitionView {
        AdminTransitionView {
            outcome: TransitionOutcome::Reported {
                outcome: PromotionOutcome::Refused { reason },
                reported_at_ms: 0,
                reported_apply_index: epoch,
            },
            ..grant(epoch, holder)
        }
    }

    fn refused(epoch: u64, holder: Uuid) -> AdminTransitionView {
        refused_for(epoch, holder, PromotionRefusal::CandidateBehindVoters)
    }

    fn established(epoch: u64, holder: Uuid) -> AdminTransitionView {
        AdminTransitionView {
            outcome: TransitionOutcome::Reported {
                outcome: PromotionOutcome::Established {
                    boundary_offset: Some(0),
                    sealed_prefix_end: None,
                    quorum: Vec::new(),
                    votes: 2,
                    required: 2,
                    attestation: None,
                },
                reported_at_ms: 0,
                reported_apply_index: epoch,
            },
            ..grant(epoch, holder)
        }
    }

    fn chain(answered: &[Uuid], views: &[AdminTransitionView]) -> GrantHistory {
        let mut chain = GrantHistory::new(answered);
        for view in views {
            chain.note(view);
        }
        chain
    }

    fn configured(configured_size: usize) -> CountedSet<'static> {
        CountedSet {
            configured_size,
            recorded: None,
        }
    }

    fn recorded(
        generation: u64,
        recorded_at_epoch: u64,
        members: &[Uuid],
    ) -> AdminRangeReplicaSetView {
        AdminRangeReplicaSetView {
            generation,
            members: members.to_vec(),
            recorded_at_epoch,
        }
    }

    fn ruled_out_later(epoch: u64, holder: Uuid) -> Rival {
        Rival {
            epoch,
            holder: Some(holder),
            history_rules_out: true,
        }
    }

    fn for_good(epoch: u64, holder: Option<Uuid>) -> Rival {
        Rival {
            epoch,
            holder,
            history_rules_out: false,
        }
    }

    /// Safety, for a set of three. A leads at 3; it wrote epoch 1 itself. What
    /// B, which held 2, answered decides whether 2 is a rival.
    #[test]
    fn in_a_small_set_the_holders_history_decides() {
        let own = || answer(A, 3, &[(1, 0), (3, 6)], 6);
        let two_grants = chain(&[A, B, C], &[established(1, A), established(2, B)]);
        for (case, holders_answer, expected) in [
            (
                "B adopted 2 at its end and wrote nothing: ruled out",
                Some(answer(B, 3, &[(1, 0), (2, 5), (3, 5)], 5)),
                vec![],
            ),
            (
                "B never adopted 2 and holds epoch 1 from offset 0: ruled out",
                Some(answer(B, 3, &[(1, 0), (3, 5)], 5)),
                vec![],
            ),
            (
                "B holds a record of 2",
                Some(answer(B, 3, &[(1, 0), (2, 5), (3, 6)], 6)),
                vec![ruled_out_later(2, B)],
            ),
            (
                "B holds a record of 2 as its last one",
                Some(answer(B, 3, &[(1, 0), (2, 5)], 6)),
                vec![ruled_out_later(2, B)],
            ),
            ("B did not answer", None, vec![ruled_out_later(2, B)]),
            (
                "B answered a fence at an older epoch",
                Some(answer(B, 2, &[(1, 0), (2, 5)], 5)),
                vec![ruled_out_later(2, B)],
            ),
            (
                "B cannot name the epochs of its records",
                Some(answer(B, 3, &[(3, 5)], 5)),
                vec![ruled_out_later(2, B)],
            ),
        ] {
            let mut histories = vec![own(), answer(C, 3, &[(1, 0), (3, 5)], 5)];
            histories.extend(holders_answer);
            let found = rivals(A, 3, configured(3), Some(&two_grants), &histories);
            assert_eq!(found, expected, "{case}");
        }
    }

    /// Safety: an epoch the chain does not name one holder for is a rival that
    /// no answer can rule out, and the walk ends there.
    #[test]
    fn an_epoch_the_chain_does_not_name_is_a_rival_for_good() {
        let histories = [
            answer(A, 5, &[(1, 0), (5, 6)], 6),
            answer(B, 5, &[(1, 0), (5, 6)], 6),
            answer(C, 5, &[(1, 0), (5, 6)], 6),
        ];
        let all = [A, B, C];
        for (case, read, expected) in [
            ("metadata was not asked", None, vec![for_good(4, None)]),
            (
                "3 is missing",
                Some(chain(&all, &[refused(1, A), refused(2, B), refused(4, B)])),
                vec![for_good(3, None)],
            ),
            (
                "2 and 3 are one folded run",
                Some(chain(&all, &[refused(1, A), run(1, 3, B), refused(4, B)])),
                vec![for_good(3, None)],
            ),
            (
                "every grant named, every holder answered",
                Some(chain(
                    &all,
                    &[refused(1, A), refused(2, B), refused(3, C), refused(4, B)],
                )),
                vec![],
            ),
        ] {
            let found = rivals(A, 5, configured(3), read.as_ref(), &histories);
            assert_eq!(found, expected, "{case}");
        }
    }

    /// Bounded work: only the newest [`TRANSITIONS_KEPT`] grants are kept, and
    /// the epoch before them is a rival for good.
    #[test]
    fn an_epoch_before_the_kept_grants_is_a_rival_for_good() {
        let epochs = TRANSITIONS_KEPT as u64 + 10;
        let grants: Vec<_> = (1..=epochs).map(|epoch| refused(epoch, B)).collect();
        let read = chain(&[A, B], &grants);
        let leads_at = epochs + 1;
        let histories = [
            answer(A, leads_at, &[(leads_at, 0)], 0),
            answer(B, leads_at, &[(leads_at, 0)], 0),
        ];
        let found = rivals(A, leads_at, configured(3), Some(&read), &histories);
        assert_eq!(
            found,
            vec![for_good(epochs - TRANSITIONS_KEPT as u64, None)]
        );
    }

    /// Safety, the 5-member history of the plan's second review. B wrote x at 2
    /// on itself and D; A, leading at 3, discarded B's copy. B's history shows
    /// nothing of 2 any more, and D can still win with x. So with more than
    /// three members a history rules nothing out: 2 must never have been
    /// established, and its holder must have answered before the chain was read.
    #[test]
    fn in_a_larger_set_a_history_rules_nothing_out() {
        let nothing_of_2 = |node| answer(node, 4, &[(1, 0), (4, 6)], 6);
        let histories = [A, B, C].map(nothing_of_2);
        for size in [HISTORY_DECIDES_UP_TO + 1, 5] {
            for (case, answered, second, expected) in [
                (
                    "2 served",
                    vec![A, B, C],
                    established(2, B),
                    vec![for_good(2, Some(B))],
                ),
                (
                    "2 never served, B is fenced",
                    vec![A, B, C],
                    refused(2, B),
                    vec![],
                ),
                (
                    "2 not reported when the chain was read, B answered after that",
                    vec![A, C],
                    grant(2, B),
                    vec![for_good(2, Some(B))],
                ),
            ] {
                let read = chain(&answered, &[refused(1, A), second, refused(3, C)]);
                let found = rivals(A, 4, configured(size), Some(&read), &histories);
                assert_eq!(found, expected, "{case}, {size} members");
            }
        }
    }

    /// Safety: the copy that metadata was restored from has a refusal of B at 2, and
    /// B led under 2 after all. A led at 3 and may have cut what B wrote. B's log
    /// shows nothing of 2 then, and another replica of five may still hold it. If A
    /// wrote nothing since, B's answer is enough.
    #[test]
    fn a_refusal_from_before_the_leaders_own_records_rules_nothing_out() {
        let nothing_of_2 = |node| answer(node, 4, &[(1, 0), (4, 5)], 5);
        let of_3 = answer(A, 4, &[(1, 0), (3, 5), (4, 6)], 6);
        let set = recorded(2, 3, &[A, B, C]);
        let changed = CountedSet {
            configured_size: 3,
            recorded: Some(&set),
        };
        for (case, counted, third, own, expected) in [
            (
                "five members, A wrote under 3",
                configured(5),
                established(3, A),
                of_3.clone(),
                vec![for_good(2, Some(B))],
            ),
            (
                "a set that was changed since, A wrote under 3",
                changed,
                established(3, A),
                of_3.clone(),
                vec![for_good(2, Some(B))],
            ),
            (
                "five members, nobody wrote since",
                configured(5),
                refused(3, C),
                nothing_of_2(A),
                vec![],
            ),
            (
                "three members, B's history decides",
                configured(3),
                established(3, A),
                of_3,
                vec![],
            ),
        ] {
            let read = chain(&[A, B, C], &[established(1, A), refused(2, B), third]);
            let histories = [own, nothing_of_2(B), nothing_of_2(C)];
            let found = rivals(A, 4, counted, Some(&read), &histories);
            assert_eq!(found, expected, "{case}");
        }
    }

    /// Safety: metadata was restored from a copy that ends at 1, so it granted 2
    /// a second time, and B passed it over. Another node led under 2, and the
    /// chain does not name it, so nothing that B answers speaks for that node.
    /// What does is B's verdict, which it gives only on an epoch that was new.
    #[test]
    fn an_epoch_without_a_verdict_is_a_rival_for_good() {
        let nothing_of_2 = |node| answer(node, 4, &[(1, 0), (4, 6)], 6);
        let of_2 = answer(A, 4, &[(1, 0), (2, 5), (4, 6)], 6);
        let without_a_history = PromotionRefusal::LineageUnproven;
        for size in [3, 5] {
            for (case, second, own, expected) in [
                ("no verdict", grant(2, B), nothing_of_2(A), Some(B)),
                (
                    "B had no history to ask with",
                    refused_for(2, B, without_a_history),
                    nothing_of_2(A),
                    Some(B),
                ),
                ("B's verdict", refused(2, B), nothing_of_2(A), None),
                (
                    "it is the leader's own, which passed it over",
                    grant(2, A),
                    nothing_of_2(A),
                    Some(A),
                ),
                (
                    "and the leader's log has records of it",
                    grant(2, A),
                    of_2.clone(),
                    None,
                ),
            ] {
                let read = chain(&[A, B, C], &[established(1, A), second, refused(3, C)]);
                let histories = [own, nothing_of_2(B), nothing_of_2(C)];
                let found = rivals(A, 4, configured(size), Some(&read), &histories);
                let expected: Vec<_> = expected
                    .map(|holder| for_good(2, Some(holder)))
                    .into_iter()
                    .collect();
                assert_eq!(found, expected, "{case}, {size} members");
            }
        }
    }

    /// Safety: an epoch granted under an older recorded set may have a record on
    /// a node that is in the set no more, so the stricter rule holds for it.
    #[test]
    fn an_epoch_from_before_the_recorded_set_follows_the_stricter_rule() {
        let nothing_of_2 = |node| answer(node, 4, &[(1, 0), (4, 6)], 6);
        let histories = [A, B, C].map(nothing_of_2);
        let read = chain(
            &[A, B, C],
            &[established(1, A), established(2, B), established(3, C)],
        );
        for (case, set, expected) in [
            (
                "the set was recorded at 2",
                recorded(2, 2, &[A, B, C]),
                vec![for_good(2, Some(B))],
            ),
            (
                "the set was recorded at 1, before 2 was granted; 1 is this leader's own",
                recorded(2, 1, &[A, B, C]),
                vec![],
            ),
            (
                "the first recorded set replaced none",
                recorded(1, 3, &[A, B, C]),
                vec![],
            ),
            (
                "the recorded set has four members, whatever is configured",
                recorded(1, 3, &[A, B, C, D]),
                vec![for_good(3, Some(C))],
            ),
        ] {
            let counted = CountedSet {
                configured_size: 3,
                recorded: Some(&set),
            };
            let found = rivals(A, 4, counted, Some(&read), &histories);
            assert_eq!(found, expected, "{case}");
        }
    }

    /// Liveness (15.2): each record this leader wrote at an epoch it held is in
    /// its own log first, so that epoch hides nothing from it - in a set of any
    /// size, established or not. If its log owns none of them any more, a
    /// later leader may have cut one that others still hold.
    #[test]
    fn a_leader_is_not_its_own_rival_while_its_log_has_its_records() {
        let still_there = answer(A, 4, &[(1, 0), (3, 5), (4, 6)], 6);
        let gone = answer(A, 4, &[(1, 0), (3, 5), (4, 5)], 5);
        let read = chain(
            &[A, B, C],
            &[established(1, A), refused(2, C), established(3, A)],
        );
        let c = answer(C, 4, &[(1, 0), (4, 5)], 5);
        for (case, size, own, expected) in [
            (
                "three members, its record of 3 is there",
                3,
                &still_there,
                vec![],
            ),
            ("three members, it owns none of 3", 3, &gone, vec![]),
            (
                "five members, its record of 3 is there, and 2 is from before it",
                5,
                &still_there,
                vec![for_good(2, Some(C))],
            ),
            (
                "five members, it owns none of 3",
                5,
                &gone,
                vec![for_good(3, Some(A))],
            ),
        ] {
            let found = rivals(
                A,
                4,
                configured(size),
                Some(&read),
                &[own.clone(), c.clone()],
            );
            assert_eq!(found, expected, "{case}");
        }
    }

    /// Safety: the walk does not end at the epoch that owns the last record of
    /// the leader's log. r is of epoch 1; y, of epoch 5, is on A alone; x, of
    /// epoch 2, is on B, which is down. The counted boundary ends at r, so the
    /// rival to r is what matters, and it is older than the owner of the tail.
    #[test]
    fn the_walk_goes_on_below_the_owner_of_the_last_record() {
        let read = chain(
            &[A, C],
            &[
                established(1, A),
                established(2, B),
                refused(3, C),
                refused(4, C),
                established(5, A),
            ],
        );
        let histories = [
            answer(A, 6, &[(1, 0), (5, 6), (6, 7)], 7),
            answer(C, 6, &[(1, 0), (6, 6)], 6),
        ];
        let found = rivals(A, 6, configured(3), Some(&read), &histories);
        assert_eq!(found, vec![ruled_out_later(2, B)]);
    }

    /// The walk goes on past a rival a later answer can rule out: when it is,
    /// the next one still blocks.
    #[test]
    fn every_rival_that_can_be_ruled_out_is_listed() {
        let read = chain(
            &[A, C],
            &[established(1, A), established(2, B), established(3, E)],
        );
        let histories = [
            answer(A, 4, &[(1, 0), (4, 6)], 6),
            answer(C, 4, &[(1, 0), (4, 6)], 6),
        ];
        let found = rivals(A, 4, configured(3), Some(&read), &histories);
        assert_eq!(found, vec![ruled_out_later(3, E), ruled_out_later(2, B)]);
    }

    /// Safety: a holder that lost records cannot say what it wrote. In a set of
    /// three its history shows no record of 2, and in one of five its refusal of 2
    /// would be enough. Neither rules 2 out, now or by a later answer.
    #[test]
    fn a_holder_that_lost_records_rules_nothing_out() {
        let chain = chain(&[A, B, C], &[established(1, A), refused(2, B)]);
        let histories = [
            answer(A, 3, &[(1, 0), (3, 6)], 6),
            answer(B, 3, &[(1, 0), (3, 4)], 4),
        ];
        let behind = Behind {
            node: B,
            holds: 4,
            confirmed: 5,
            epoch: 1,
        };
        for size in [3, 5] {
            let found = rivals(A, 3, configured(size), Some(&chain), &histories);
            assert_eq!(found, vec![], "{size}: the case to compare with");
            let chain = chain.clone().without_the_word_of(&[behind]);
            let found = rivals(A, 3, configured(size), Some(&chain), &histories);
            assert_eq!(found, vec![for_good(2, Some(B))], "{size}");
        }
    }
}
