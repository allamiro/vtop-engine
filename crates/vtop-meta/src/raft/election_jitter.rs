//! A fresh election delay for every campaign of a metadata node.
//!
//! Raft breaks split votes by giving a candidate a newly drawn random election
//! timeout each time it starts an election (section 5.2 of the Raft paper).
//! openraft 0.9.26 draws the timeout ONCE, when the node starts
//! (`EngineConfig::new` calls `Config::new_rand_election_timeout`), and checks
//! it only on its tick, every one and a half heartbeat intervals (90 ms with
//! the default 60 ms heartbeat). With the default range of 300 to 600 ms that
//! leaves four possible periods between two campaigns of one node (360, 450,
//! 540 or 630 ms), so two members share one about a quarter of the time. A
//! partition or a crash of the leader makes every follower lose the leader at
//! the same instant; if two such members also tick closer together than a vote
//! round trip, they campaign together, each votes for itself, neither wins,
//! and every later round repeats exactly. In chaos campaign run 48055993244
//! (scenario 06, run 430) the two survivors of an isolated leader split 58
//! terms in a row over 31 seconds, 546 ms apart each time and within 4 ms of
//! each other, and no leader was elected.
//!
//! This puts the per-campaign draw back without touching openraft's election
//! logic. When the node starts a campaign, openraft's election trigger is
//! switched off for a newly drawn hold and then on again. The hold is never
//! shorter than the longest timeout openraft can have drawn, so when it ends
//! openraft starts the next campaign at its next tick: the delay between two
//! campaigns of one node is a fresh draw each time, and two members that
//! collided once separate on a later round.
//!
//! It can only POSTPONE a campaign openraft would have started; it never starts
//! one, and it does not change how votes are granted, so safety (at most one
//! leader per term) is untouched. It does not delay the first campaign after
//! the leader is lost, and it lets go as soon as the node stops campaigning:
//! it won, or voted for another candidate, or heard from a leader. Timing is
//! tokio's monotonic clock; the wall clock plays no part.

use crate::raft::consensus::OpenraftConsensus;
use crate::raft::node::MetaNodeTimers;
use crate::raft::type_config::NodeId;
use openraft::metrics::RaftServerMetrics;
use openraft::{EmptyNode, ServerState};
use std::sync::{Arc, Weak};
use std::time::Duration;
use tokio::sync::watch;

/// What the jitter does after it looks at the node.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Decision {
    /// Nothing changes.
    Keep,
    /// The node just started its campaign for `term`: switch openraft's
    /// election trigger off for `hold`.
    Hold { term: u64, hold: Duration },
    /// Switch the election trigger back on.
    Release,
}

/// The part of the node's state the jitter decides on.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Seen {
    /// The node is a candidate in a campaign it started itself.
    pub(crate) own_campaign: bool,
    /// The term of the node's current vote.
    pub(crate) term: u64,
}

impl Seen {
    fn of(metrics: &RaftServerMetrics<NodeId, EmptyNode>) -> Self {
        let vote = &metrics.vote;
        Self {
            own_campaign: metrics.state == ServerState::Candidate
                && vote.leader_id().voted_for() == Some(metrics.id)
                && !vote.is_committed(),
            term: vote.leader_id().get_term(),
        }
    }
}

/// The decisions, apart from the clock and openraft, so they can be tested.
pub(crate) struct ElectionJitter {
    /// Shortest hold: the longest timeout openraft can have drawn.
    floor_ms: u64,
    /// Holds are drawn from `floor_ms .. floor_ms + spread_ms`.
    spread_ms: u64,
    /// The highest term this node has been seen campaigning in.
    last_campaign: u64,
    /// The campaign whose hold is in force, if any.
    holding: Option<u64>,
    rng: SplitMix64,
}

impl ElectionJitter {
    /// `seed` must differ between members: two members drawing the same holds
    /// would stay in step exactly as they do without this.
    pub(crate) fn new(timers: &MetaNodeTimers, seed: u64) -> Self {
        Self {
            floor_ms: timers.election_timeout_max_ms,
            spread_ms: timers
                .election_timeout_max_ms
                .saturating_sub(timers.election_timeout_min_ms)
                .max(1),
            last_campaign: 0,
            holding: None,
            rng: SplitMix64(seed),
        }
    }

    /// The node's state changed.
    pub(crate) fn observe(&mut self, seen: Seen) -> Decision {
        if seen.own_campaign {
            if seen.term > self.last_campaign {
                self.last_campaign = seen.term;
                self.holding = Some(seen.term);
                return Decision::Hold {
                    term: seen.term,
                    hold: self.draw(),
                };
            }
            // The same campaign seen again, held or already released.
            return Decision::Keep;
        }
        if self.holding.take().is_some() {
            Decision::Release
        } else {
            Decision::Keep
        }
    }

    /// The hold taken for the campaign in `term` has run out.
    pub(crate) fn expire(&mut self, term: u64) -> Decision {
        if self.holding == Some(term) {
            self.holding = None;
            Decision::Release
        } else {
            Decision::Keep
        }
    }

    fn draw(&mut self) -> Duration {
        Duration::from_millis(self.floor_ms + self.rng.next_u64() % self.spread_ms)
    }
}

/// SplitMix64: small, fast and good enough to tell two members apart. Not for
/// anything an adversary may predict; nothing here is.
struct SplitMix64(u64);

impl SplitMix64 {
    fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }
}

/// Run the jitter for the node behind `consensus` until the node goes away.
///
/// The façade is held WEAKLY, so this task never keeps a node alive that its
/// owner has dropped (a test restarting a node in-process would otherwise
/// keep the old one's Raft core running); it ends when the node is dropped or
/// its Raft core stops. Spawn it only for a node whose openraft config lets it
/// elect, as `start_meta_node`'s does: letting go switches the trigger ON.
/// `seed` must be different on every member; a node takes it from fresh
/// randomness.
pub fn spawn_election_jitter(
    consensus: &Arc<OpenraftConsensus>,
    timers: MetaNodeTimers,
    seed: u64,
) -> tokio::task::JoinHandle<()> {
    let metrics = consensus.raft().server_metrics();
    let jitter = ElectionJitter::new(&timers, seed);
    tokio::spawn(drive(Arc::downgrade(consensus), metrics, jitter))
}

async fn drive(
    consensus: Weak<OpenraftConsensus>,
    mut metrics: watch::Receiver<RaftServerMetrics<NodeId, EmptyNode>>,
    mut jitter: ElectionJitter,
) {
    // The hold in force: when it ends, and the campaign it was taken for.
    let mut hold: Option<(tokio::time::Instant, u64)> = None;
    loop {
        let seen = Seen::of(&metrics.borrow_and_update());
        if !apply(&consensus, jitter.observe(seen), &mut hold) {
            return;
        }
        let current = hold;
        let changed = match current {
            Some((until, term)) => {
                tokio::select! {
                    changed = metrics.changed() => changed,
                    () = tokio::time::sleep_until(until) => {
                        if !apply(&consensus, jitter.expire(term), &mut hold) {
                            return;
                        }
                        Ok(())
                    }
                }
            }
            None => metrics.changed().await,
        };
        if changed.is_err() {
            // The Raft core stopped. Leave elections switched on, in case
            // anything still holds the handle.
            let _ = apply(&consensus, Decision::Release, &mut hold);
            return;
        }
    }
}

/// Carry out `decision`. False once the node is gone.
fn apply(
    consensus: &Weak<OpenraftConsensus>,
    decision: Decision,
    hold: &mut Option<(tokio::time::Instant, u64)>,
) -> bool {
    let enabled = match decision {
        Decision::Keep => return true,
        Decision::Hold {
            term,
            hold: duration,
        } => {
            *hold = Some((tokio::time::Instant::now() + duration, term));
            false
        }
        Decision::Release => {
            *hold = None;
            true
        }
    };
    match consensus.upgrade() {
        Some(consensus) => {
            consensus.raft().runtime_config().elect(enabled);
            true
        }
        None => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn timers() -> MetaNodeTimers {
        MetaNodeTimers::default()
    }

    fn campaign(term: u64) -> Seen {
        Seen {
            own_campaign: true,
            term,
        }
    }

    fn not_campaigning(term: u64) -> Seen {
        Seen {
            own_campaign: false,
            term,
        }
    }

    fn hold_of(decision: Decision) -> Duration {
        match decision {
            Decision::Hold { hold, .. } => hold,
            other => panic!("expected a hold for a new campaign, got {other:?}"),
        }
    }

    /// The hold must outlast every timeout openraft can have drawn, or for a
    /// member that drew a long one it changes nothing and the two members stay
    /// in step.
    #[test]
    fn every_hold_outlasts_any_timeout_openraft_can_have_drawn() {
        let timers = timers();
        let floor = Duration::from_millis(timers.election_timeout_max_ms);
        let ceiling = Duration::from_millis(
            2 * timers.election_timeout_max_ms - timers.election_timeout_min_ms,
        );
        for seed in 0..64u64 {
            let mut jitter = ElectionJitter::new(&timers, seed);
            for term in 2..34u64 {
                let hold = hold_of(jitter.observe(campaign(term)));
                assert!(
                    (floor..ceiling).contains(&hold),
                    "seed {seed} term {term}: hold {hold:?} outside [{floor:?}, {ceiling:?})"
                );
            }
        }
    }

    /// The point of all this: each campaign draws again. openraft alone gives
    /// one value for the life of the process.
    #[test]
    fn every_campaign_draws_a_fresh_hold() {
        let mut jitter = ElectionJitter::new(&timers(), 0x5eed_0430);
        let holds: std::collections::BTreeSet<Duration> = (2..18u64)
            .map(|term| hold_of(jitter.observe(campaign(term))))
            .collect();
        assert!(
            holds.len() >= 8,
            "16 campaigns drew only {} distinct holds: {holds:?}",
            holds.len()
        );
    }

    /// Two members seeded differently do not draw the same sequence, so a
    /// collision in one round is not repeated in the next.
    #[test]
    fn two_members_draw_different_holds() {
        let mut two = ElectionJitter::new(&timers(), 0x5eed ^ 2);
        let mut three = ElectionJitter::new(&timers(), 0x5eed ^ 3);
        let same = (2..34u64)
            .filter(|term| {
                hold_of(two.observe(campaign(*term))) == hold_of(three.observe(campaign(*term)))
            })
            .count();
        assert!(
            same < 4,
            "{same} of 32 rounds drew the same hold on both members"
        );
    }

    /// It holds only a NEW campaign of its own, once, and lets go when the
    /// campaign ends or the hold runs out, whichever comes first.
    #[test]
    fn it_holds_only_its_own_new_campaign_and_lets_go_when_it_ends() {
        let mut jitter = ElectionJitter::new(&timers(), 7);
        // A follower of a live leader: nothing to do.
        assert_eq!(jitter.observe(not_campaigning(1)), Decision::Keep);

        // A campaign starts: one hold, not one per observation.
        assert!(matches!(
            jitter.observe(campaign(2)),
            Decision::Hold { term: 2, .. }
        ));
        assert_eq!(jitter.observe(campaign(2)), Decision::Keep);
        // Its hold runs out: let go, once.
        assert_eq!(jitter.expire(2), Decision::Release);
        assert_eq!(jitter.expire(2), Decision::Keep);
        // Still the same campaign after the release: not held again.
        assert_eq!(jitter.observe(campaign(2)), Decision::Keep);

        // The next campaign is held; a stale expiry for the old one is not a
        // release of the new one.
        assert!(matches!(
            jitter.observe(campaign(3)),
            Decision::Hold { term: 3, .. }
        ));
        assert_eq!(jitter.expire(2), Decision::Keep);
        // The node won, or voted for someone else: let go at once.
        assert_eq!(jitter.observe(not_campaigning(3)), Decision::Release);
        assert_eq!(jitter.observe(not_campaigning(3)), Decision::Keep);
        // The expiry that arrives afterwards changes nothing.
        assert_eq!(jitter.expire(3), Decision::Keep);
    }
}
