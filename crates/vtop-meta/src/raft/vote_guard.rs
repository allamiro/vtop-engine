//! The votes of other nodes, checked before openraft sees them.
//!
//! Every message of another node is checked here against these rules:
//!
//! - a vote for a leader names that leader;
//! - no request names this node, because it does not send to itself, and no
//!   answer names it in a higher vote than the one it asked with;
//! - a candidate is not the leader yet, and only a leader sends entries and
//!   snapshots;
//! - a term has one leader;
//! - a leader has no entry from a later term than its own;
//! - the entries of a message follow each other, and none of its log ids
//!   contradicts what this node has committed;
//! - an answer to entries fits what was sent;
//! - a term may not be higher than elections can bring it (the limit, below).
//!
//! # The limit
//!
//! A term goes up by one for each election, and a node starts far fewer than
//! one per millisecond. So the terms of a group stay far below the number of
//! milliseconds since 1970, and that is the limit.
//!
//! It is the same number on all voters whose clocks agree, and that is why it
//! is not measured from the node's own term. Voters can have different terms,
//! and each would then take over different ones. With one limit for all, what
//! one voter has taken over the others take over too, as soon as their clock is
//! there.
//!
//! A clock that goes back does not lower the limit: it is the higher one of the
//! clock now and the clock at the start with the time since.
//!
//! A group can have terms above the clock. Then the limit is the clock and a
//! whole number of steps of [`STEP`], the smallest number that is enough for the
//! node's own term. The voters of a group have about the same term when they
//! start, so they have the same limit again, whenever each of them was started.
//! While their terms differ, two limits can be one step apart.
//! Near the end of the terms there is no whole step left. There the limit is the
//! node's own term when it started, and one more for each millisecond since.
//!
//! A node that has never voted has no term yet. It joins a group at the term the
//! group has, up to [`LAST_TERM`]. Its limit is measured from that term when the
//! vote is taken, not when somebody asks.
//!
//! The node's own elections are not refused. They go up by one.
//!
//! The vote is a copy of the saved one, because the store can be busy with a
//! snapshot, and a heartbeat must not wait for that. openraft saves a vote
//! before it answers with it, so the saved one is what other nodes know of this
//! node.

use crate::keys::MetaNodeId;
use crate::raft::convert::to_meta_index;
use crate::raft::type_config::NodeId;
use crate::storage::hardstate::{HardState, LAST_TERM};
use crate::storage::log::MetaLogEntry;
use crate::transport::wire::{PeerAppendRequest, PeerAppendResponse, WireLogId};
use crate::transport::PeerRefusal;
use openraft::LogId;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};
use vtop_log::env::Clock;

/// The clock of a node that says less than this, such as one that has not been
/// set yet. At two elections per second it takes 68 years to get here.
const LOWEST_CLOCK: u64 = 1 << 32;

/// The distance of the limits above the clock, in terms: more than a hundred
/// years of milliseconds, so that a group does not leave one by its elections.
const STEP: u64 = 1 << 42;

/// How far above the clock a term counts as one from this clock. A clock can be
/// set back by some hours while the terms stay.
const SLACK: u64 = 24 * 60 * 60 * 1000;

/// The highest vote this node is known to have and the limit for the next one,
/// shared by the peer handler (requests), the network (answers) and the log
/// store (saves).
pub(crate) struct VoteGuard {
    started: Instant,
    clock: Arc<dyn Clock>,
    known: Mutex<Known>,
}

struct Known {
    vote: HardState,
    /// The vote this node saved last. `vote` can be a later one, of another
    /// node, that openraft ignored.
    cast: HardState,
    /// The clock when the node started.
    clock_at_start: u64,
    /// The term the limit is measured from: the saved one when the node
    /// started, or the one it joined a group at.
    from: u64,
    /// When that was, after the start.
    from_at: Duration,
    /// The highest term that was let through here. openraft can save it.
    let_through: u64,
}

/// The time now, as the node has it.
#[derive(Clone, Copy)]
struct Now {
    since_start: Duration,
    clock: u64,
}

/// Whether openraft would take `vote` over in place of `known`. Two votes of
/// one term for different nodes, neither committed, do not outrank each other.
fn outranks(vote: &HardState, known: &HardState) -> bool {
    vote.term > known.term
        || (vote.term == known.term && vote.vote_committed && !known.vote_committed)
}

fn millis(time: Duration) -> u64 {
    u64::try_from(time.as_millis()).unwrap_or(u64::MAX)
}

impl Known {
    fn new(saved: HardState, clock: u64) -> Self {
        Self {
            vote: saved,
            cast: saved,
            clock_at_start: clock.max(LOWEST_CLOCK),
            from: saved.term,
            from_at: Duration::ZERO,
            let_through: 0,
        }
    }

    /// The clock, which does not go back while the node runs.
    fn clock(&self, now: Now) -> u64 {
        self.clock_at_start
            .saturating_add(millis(now.since_start))
            .max(now.clock)
    }

    /// The highest term this node takes over from another one now.
    fn limit(&self, now: Now) -> u64 {
        let clock = self.clock(now);
        let since = now.since_start.saturating_sub(self.from_at);
        let own = self.from.saturating_add(millis(since));
        let steps = own
            .saturating_sub(clock.saturating_add(SLACK))
            .div_ceil(STEP);
        let common = steps
            .checked_mul(STEP)
            .and_then(|above| clock.checked_add(above))
            .filter(|common| *common <= LAST_TERM)
            .unwrap_or(0);
        // One is left for an election of this node.
        common.max(own).min(u64::MAX - 1)
    }

    /// Whether `vote`, which another node sent, can be handed to openraft.
    fn judge(&mut self, vote: &HardState, now: Now) -> Result<(), PeerRefusal> {
        let term = vote.term;
        let limit = if self.vote.term == 0 {
            self.limit(now).max(LAST_TERM)
        } else {
            self.limit(now)
        };
        if term > limit {
            return Err(PeerRefusal::AboveLimit { term, limit });
        }
        if vote.vote_committed {
            let Some(named) = vote.voted_for else {
                return Err(PeerRefusal::LeaderNotNamed { term });
            };
            // One term has one leader. Votes that are not committed may differ:
            // that is a split election.
            if self.vote.term == term && self.vote.vote_committed {
                if let Some(leader) = self.vote.voted_for.filter(|leader| *leader != named) {
                    return Err(PeerRefusal::SecondLeader {
                        term,
                        leader,
                        named,
                    });
                }
            }
        }
        self.let_through = self.let_through.max(term);
        Ok(())
    }

    /// A vote was taken.
    fn taken(&mut self, vote: &HardState, now: Now) {
        let joined = vote.term > self.limit(now) && vote.term <= self.let_through;
        if self.vote.term == 0 || joined {
            self.from = vote.term;
            self.from_at = now.since_start;
        }
        self.vote = *vote;
    }

    /// The vote names a leader, and openraft takes it when it is higher.
    fn leader_taken(&mut self, vote: &HardState, now: Now) {
        if vote.vote_committed && outranks(vote, &self.vote) {
            self.taken(vote, now);
        }
    }

    /// Whether openraft can have this vote from an election of this node, or
    /// from a message that was judged here.
    fn judge_save(&self, vote: &HardState) -> Result<(), PeerRefusal> {
        let limit = self.vote.term.saturating_add(1).max(self.let_through);
        if vote.term > limit {
            return Err(PeerRefusal::AboveLimit {
                term: vote.term,
                limit,
            });
        }
        Ok(())
    }

    fn saved(&mut self, vote: &HardState, now: Now) {
        self.cast = *vote;
        // A leader's vote that was let through since is higher already.
        if !outranks(&self.vote, vote) {
            self.taken(vote, now);
        }
    }
}

fn judge_log_term(vote: &HardState, log_term: Option<u64>) -> Result<(), PeerRefusal> {
    let term = vote.term;
    match log_term.filter(|log_term| *log_term > term) {
        Some(log_term) => Err(PeerRefusal::LogAboveTerm { term, log_term }),
        None => Ok(()),
    }
}

/// The entries in `request` follow its `prev_log_id` one by one, and their terms
/// do not go down, as in every log. openraft checks that in a debug build only.
pub(crate) fn judge_entries(request: &PeerAppendRequest) -> Result<(), PeerRefusal> {
    // The first entry of a log has index 1 here.
    let mut after = request
        .prev_log_id
        .unwrap_or(WireLogId { term: 0, index: 0 });
    for entry in &request.entries {
        if after.index.checked_add(1) != Some(entry.index) || entry.term < after.term {
            return Err(PeerRefusal::EntriesDoNotFollow {
                index: entry.index,
                term: entry.term,
                after_index: after.index,
                after_term: after.term,
            });
        }
        after = WireLogId {
            term: entry.term,
            index: entry.index,
        };
    }
    Ok(())
}

/// `log_ids` come from a leader whose vote is not older than the one this node
/// has, and `committed` is the last entry this node has committed. Such a leader
/// has that entry, and the terms in a log do not go down. So a log id at or
/// before it has no later term, and one at or after it has no earlier term.
///
/// openraft counts on that and does not check it. It takes every log id up to
/// the committed one for one it has, and compares the terms of two log ids
/// first.
///
/// Nothing else is refused here: entries this node has already and a log id
/// before the committed one are ordinary.
pub(crate) fn judge_committed<'a>(
    committed: Option<LogId<NodeId>>,
    log_ids: impl IntoIterator<Item = &'a LogId<NodeId>>,
) -> Result<(), PeerRefusal> {
    let Some(committed) = committed else {
        return Ok(());
    };
    let committed_term = committed.leader_id.term;
    for log_id in log_ids {
        let term = log_id.leader_id.term;
        let too_new = log_id.index <= committed.index && term > committed_term;
        let too_old = log_id.index >= committed.index && term < committed_term;
        if too_new || too_old {
            return Err(PeerRefusal::LogAgainstCommitted {
                index: to_meta_index(log_id.index),
                term,
                committed_index: to_meta_index(committed.index),
                committed_term,
            });
        }
    }
    Ok(())
}

/// Whether `answer` can be one to `asked`. openraft looks at that in a debug
/// build only. A vote in it is judged by [`VoteGuard::judge_answer`] as well.
pub(crate) fn judge_append_answer(
    asked: &PeerAppendRequest,
    answer: &PeerAppendResponse,
) -> Result<(), PeerRefusal> {
    let (fits, why) = match answer {
        PeerAppendResponse::Success => return Ok(()),
        PeerAppendResponse::PartialSuccess(last) => (
            // Not the entry before the sent ones when there are some: then none
            // was taken, and openraft would send them again without a pause.
            last.is_some_and(|last| {
                let sent = |entry: &MetaLogEntry| (entry.term, entry.index);
                asked
                    .entries
                    .iter()
                    .map(sent)
                    .any(|id| id == (last.term, last.index))
                    || (asked.entries.is_empty() && asked.prev_log_id == Some(last))
            }),
            "it names a last entry that was not sent",
        ),
        PeerAppendResponse::Conflict => (
            asked.prev_log_id.is_some(),
            "it says that the entry before the sent ones differs, and there is none before them",
        ),
        PeerAppendResponse::HigherVote(vote) => (
            outranks(vote, &asked.vote),
            "it refuses the vote of this node for a higher one, and names one that is not higher",
        ),
    };
    if fits {
        Ok(())
    } else {
        Err(PeerRefusal::AnswerDoesNotFit(why))
    }
}

/// Entries and snapshots come from an elected leader, and openraft sends them
/// with the vote of that election.
fn judge_elected(vote: &HardState) -> Result<(), PeerRefusal> {
    if !vote.vote_committed {
        return Err(PeerRefusal::LeaderNotElected { term: vote.term });
    }
    Ok(())
}

/// No request comes from the node itself.
fn judge_sender(own: MetaNodeId, vote: &HardState) -> Result<(), PeerRefusal> {
    if vote.voted_for == Some(own) {
        return Err(PeerRefusal::NamesThisNode { term: vote.term });
    }
    Ok(())
}

impl VoteGuard {
    /// `saved` is the vote on disk.
    pub(crate) fn new(saved: HardState, clock: Arc<dyn Clock>) -> Self {
        Self {
            started: Instant::now(),
            known: Mutex::new(Known::new(saved, clock_of(clock.as_ref()))),
            clock,
        }
    }

    fn now(&self) -> Now {
        Now {
            since_start: self.started.elapsed(),
            clock: clock_of(self.clock.as_ref()),
        }
    }

    fn known(&self) -> MutexGuard<'_, Known> {
        // Plain values: a panic elsewhere cannot leave them half written.
        self.known
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Milliseconds since 1970, by the clock the terms are measured against.
    pub(crate) fn clock_millis(&self) -> u64 {
        self.known().clock(self.now())
    }

    /// openraft is about to save `vote`. The last look before the disk.
    /// Everything that was let through here passes, and so do this node's own
    /// elections.
    pub(crate) fn judge_save(&self, vote: &HardState) -> Result<(), PeerRefusal> {
        self.known().judge_save(vote)
    }

    /// openraft saved `vote`.
    pub(crate) fn saved(&self, vote: &HardState) {
        self.known().saved(vote, self.now());
    }

    /// A node asks node `own`, this one, for its vote.
    pub(crate) fn judge_candidate(
        &self,
        own: MetaNodeId,
        vote: &HardState,
    ) -> Result<(), PeerRefusal> {
        judge_sender(own, vote)?;
        if vote.vote_committed {
            return Err(PeerRefusal::CandidateIsLeader { term: vote.term });
        }
        self.known().judge(vote, self.now())
    }

    /// A node sends entries or a part of a snapshot as the leader. `log_term` is
    /// the highest term of the log ids in the message.
    pub(crate) fn judge_leader(
        &self,
        own: MetaNodeId,
        vote: &HardState,
        log_term: Option<u64>,
    ) -> Result<(), PeerRefusal> {
        judge_sender(own, vote)?;
        judge_elected(vote)?;
        judge_log_term(vote, log_term)?;
        self.known().judge(vote, self.now())
    }

    /// The same, for a message that openraft gets next. The vote is remembered
    /// at once, not only when it is saved. So this comes last.
    pub(crate) fn take_leader(
        &self,
        own: MetaNodeId,
        vote: &HardState,
        log_term: Option<u64>,
    ) -> Result<(), PeerRefusal> {
        judge_sender(own, vote)?;
        judge_elected(vote)?;
        judge_log_term(vote, log_term)?;
        let (mut known, now) = (self.known(), self.now());
        known.judge(vote, now)?;
        known.leader_taken(vote, now);
        Ok(())
    }

    /// A node answers node `own`, this one, with the vote it has. This node asked
    /// with the vote `asked`, and the answer can name it, but not in a higher
    /// vote: only this node votes for itself. openraft does not look at that.
    ///
    /// It is not enough to compare with the vote that is remembered here. That
    /// can be a leader's vote from an answer that openraft ignored, and then
    /// openraft has a lower one.
    ///
    /// One such answer is honest: a late one, when this node was elected or has
    /// voted for itself again since it asked. openraft has no use for that one,
    /// so nothing is lost with it. It is told apart by the vote this node saved
    /// last, because a vote is saved before another node hears of it.
    pub(crate) fn judge_answer(
        &self,
        own: MetaNodeId,
        asked: &HardState,
        vote: &HardState,
    ) -> Result<(), PeerRefusal> {
        let (mut known, now) = (self.known(), self.now());
        if outranks(vote, asked) && vote.voted_for == Some(own) {
            let term = vote.term;
            return Err(if outranks(vote, &known.cast) {
                PeerRefusal::NamesThisNode { term }
            } else {
                PeerRefusal::AnswerAboveRequest { term }
            });
        }
        known.judge(vote, now)?;
        known.leader_taken(vote, now);
        Ok(())
    }
}

/// A clock before 1970 counts as one that is not set.
fn clock_of(clock: &dyn Clock) -> u64 {
    u64::try_from(clock.now_millis()).unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::raft::convert::raft_log_id;
    use crate::storage::hardstate::HardStateFile;
    use crate::storage::log::MetaLogPayload;
    use std::path::Path;
    use vtop_log::sim::{SimClock, SimStorage};

    /// December 2026.
    const CLOCK: u64 = 1_798_000_000_000;
    const DAY: u64 = SLACK;
    const OWN: MetaNodeId = MetaNodeId(1);

    /// `since` milliseconds after a start at [`CLOCK`], with a clock that is
    /// right.
    fn at(since: u64) -> Now {
        Now {
            since_start: Duration::from_millis(since),
            clock: CLOCK + since,
        }
    }
    fn start() -> Now {
        at(0)
    }

    fn vote(term: u64, node: u64, vote_committed: bool) -> HardState {
        HardState {
            term,
            voted_for: Some(MetaNodeId(node)),
            vote_committed,
        }
    }

    fn above(term: u64, limit: u64) -> Result<(), PeerRefusal> {
        Err(PeerRefusal::AboveLimit { term, limit })
    }

    fn guard(saved: HardState) -> VoteGuard {
        VoteGuard::new(saved, Arc::new(SimClock::new(CLOCK as i64)))
    }

    /// Bring a voter to the highest term it takes over now.
    fn to_its_limit(known: &mut Known, now: Now) -> u64 {
        let term = known.limit(now);
        let leader = vote(term, 9, true);
        known.judge(&leader, now).unwrap();
        known.leader_taken(&leader, now);
        assert_eq!(known.judge_save(&leader), Ok(()));
        known.saved(&leader, now);
        term
    }

    #[test]
    fn a_term_is_taken_up_to_the_limit_and_the_limit_rises_with_the_time() {
        let mut known = Known::new(vote(9, 1, true), CLOCK);
        for term in [3, 9, 10, CLOCK] {
            assert_eq!(
                known.judge(&vote(term, 2, false), start()),
                Ok(()),
                "{term}"
            );
        }
        let next = vote(CLOCK + 1, 2, false);
        assert_eq!(known.judge(&next, start()), above(CLOCK + 1, CLOCK));
        assert_eq!(known.judge(&next, at(1)), Ok(()));
        for term in [LAST_TERM, u64::MAX] {
            assert!(known.judge(&vote(term, 2, false), at(1)).is_err());
        }
    }

    /// What one voter has taken over, another one takes over too, whatever
    /// terms they had before and in whatever steps they came to it.
    #[test]
    fn the_limit_does_not_move_with_the_terms_that_are_taken_over() {
        let mut one = Known::new(vote(5, 1, true), CLOCK);
        let mut other = Known::new(vote(90_000, 1, true), CLOCK);
        for term in [1 << 20, 1 << 32, 1 << 33, 1 << 40, CLOCK - 1, CLOCK] {
            let leader = vote(term, 2, true);
            one.judge(&leader, start()).unwrap();
            one.leader_taken(&leader, start());
            one.saved(&leader, start());
            assert_eq!(one.limit(start()), CLOCK, "after term {term}");
        }
        let next = vote(CLOCK + 1, 2, true);
        assert_eq!(one.judge(&next, start()), above(CLOCK + 1, CLOCK));
        assert_eq!(other.judge(&vote(CLOCK, 2, true), start()), Ok(()));
    }

    /// The first elections after every voter was brought to the limit.
    #[test]
    fn an_own_election_at_the_limit_is_saved_and_the_others_follow_it() {
        let mut one = Known::new(vote(CLOCK, 9, true), CLOCK);
        let mut other = Known::new(vote(CLOCK, 9, true), CLOCK);
        for (own, since) in [(CLOCK + 1, 0), (CLOCK + 2, 150), (CLOCK + 3, 300)] {
            assert_eq!(one.judge_save(&vote(own, 1, false)), Ok(()));
            one.saved(&vote(own, 1, false), at(since));
        }
        assert_eq!(one.limit(start()), CLOCK, "elections do not move it");
        assert_eq!(other.judge(&vote(CLOCK + 3, 1, false), at(300)), Ok(()));
        assert!(one.judge_save(&vote(CLOCK + 5, 1, false)).is_err());
    }

    /// A clock before 1970 is one that was not set.
    #[test]
    fn a_clock_before_1970_is_no_error() {
        for clock in [-1, i64::MIN] {
            let guard = VoteGuard::new(vote(9, 1, true), Arc::new(SimClock::new(clock)));
            let now = guard.clock_millis();
            assert!((LOWEST_CLOCK..CLOCK).contains(&now), "{clock}: {now}");
        }
    }

    /// The clock can be wrong when the node starts, and be set later.
    #[test]
    fn the_limit_goes_by_the_higher_one_of_two_clocks() {
        let known = Known::new(vote(9, 1, true), 0);
        let now = |since, clock| Now {
            since_start: Duration::from_millis(since),
            clock,
        };
        assert_eq!(known.limit(now(0, 0)), LOWEST_CLOCK);
        assert_eq!(known.limit(now(70, 70)), LOWEST_CLOCK + 70);
        assert_eq!(known.limit(now(80, CLOCK)), CLOCK, "it was set");
        let known = Known::new(vote(9, 1, true), CLOCK);
        assert_eq!(
            known.limit(now(80, CLOCK - DAY)),
            CLOCK + 80,
            "it was set back"
        );
        assert_eq!(
            known.limit(now(80, CLOCK + DAY)),
            CLOCK + DAY,
            "a pause of the host"
        );
    }

    /// Voters of a group above the clock, started months apart, each brought to
    /// its limit: they have the same one, also after restarts.
    #[test]
    fn a_group_above_the_clock_has_one_limit_whenever_its_voters_started() {
        for group in [1 << 43, 1 << 50, 1 << 60, LAST_TERM - 2 * STEP] {
            let mut now = CLOCK + 100 * DAY;
            // The youngest voter has the term the group has now.
            let mut voters: Vec<(u64, Known)> = [0, 30 * DAY, 90 * DAY, 100 * DAY]
                .into_iter()
                .map(|started| {
                    let began = CLOCK + started;
                    (
                        began,
                        Known::new(vote(group + started / DAY, 1, true), began),
                    )
                })
                .collect();
            for round in 0..4 {
                let limits: Vec<u64> = voters
                    .iter_mut()
                    .map(|(began, known)| {
                        let time = Now {
                            since_start: Duration::from_millis(now - *began),
                            clock: now,
                        };
                        to_its_limit(known, time)
                    })
                    .collect();
                assert!(limits[0] > group, "round {round}: {limits:?}");
                assert!(
                    limits.iter().all(|limit| *limit == limits[0]),
                    "round {round}, group {group}: {limits:?}"
                );
                // One voter is started again, a day later.
                now += DAY;
                let saved = voters[round].1.vote;
                voters[round] = (now, Known::new(saved, now));
            }
        }
    }

    /// A clock that is set back by some hours before a restart does not bring
    /// the voter to another step.
    #[test]
    fn a_term_a_little_above_the_clock_is_no_reason_for_a_step() {
        let known = Known::new(vote(CLOCK, 1, true), CLOCK - DAY);
        let now = Now {
            since_start: Duration::from_millis(5),
            clock: CLOCK - DAY + 5,
        };
        assert_eq!(known.limit(now), CLOCK + 5);
    }

    #[test]
    fn a_group_near_the_end_of_the_terms_goes_on() {
        let from = LAST_TERM - 10;
        let mut known = Known::new(vote(from, 1, true), CLOCK);
        assert_eq!(known.limit(at(300)), from + 300);
        assert_eq!(known.judge(&vote(from + 1, 2, false), at(300)), Ok(()));
        let known = Known::new(vote(u64::MAX - 1, 1, true), CLOCK);
        assert_eq!(known.limit(at(300)), u64::MAX - 1);
        assert_eq!(known.judge_save(&vote(u64::MAX, 1, false)), Ok(()));
    }

    #[test]
    fn a_node_that_has_never_voted_joins_a_group_up_to_the_last_term() {
        for term in [1, 1 << 50, LAST_TERM] {
            let mut new = Known::new(HardState::default(), CLOCK);
            let candidate = vote(term, 2, false);
            assert_eq!(new.judge(&candidate, start()), Ok(()));
            // Let through, so it can be saved, even if a leader came first.
            new.judge(&vote(1, 3, true), start()).unwrap();
            new.leader_taken(&vote(1, 3, true), start());
            assert_eq!(new.judge_save(&candidate), Ok(()));
            new.saved(&candidate, start());
            // And it has the limit of the group it joined.
            let group = Known::new(candidate, CLOCK);
            assert_eq!(new.limit(at(7)), group.limit(at(7)), "{term}");
        }
        let mut new = Known::new(HardState::default(), CLOCK);
        let term = LAST_TERM + 1;
        assert_eq!(
            new.judge(&vote(term, 2, false), start()),
            above(term, LAST_TERM)
        );
        assert!(new.judge_save(&vote(term, 2, false)).is_err());
    }

    /// A candidate can ask and not get the vote. Its term is not this node's
    /// then, and the limit stays the one all voters have.
    #[test]
    fn the_limit_of_a_new_node_rises_only_with_a_vote_that_is_taken() {
        const HIGH: u64 = 1 << 50;
        let mut new = Known::new(HardState::default(), CLOCK);
        new.judge(&vote(HIGH, 2, false), start()).unwrap();
        assert_eq!(new.limit(start()), CLOCK);
        new.saved(&vote(1, 3, true), start());
        assert_eq!(new.limit(start()), CLOCK);
        let again = new.judge(&vote(HIGH, 2, false), start());
        assert_eq!(again, above(HIGH, CLOCK));
    }

    /// From the last term a node joins a group at, its own elections are saved,
    /// and the file opens with them.
    #[test]
    fn elections_follow_the_last_term() {
        let sim = SimStorage::new();
        sim.create_dir_all(Path::new("/meta"));
        let env = sim.env(0x7e12);
        let path = Path::new("/meta/meta.hardstate");
        let mut file = HardStateFile::open_in(&env, path).unwrap();
        let mut known = Known::new(*file.state(), CLOCK);
        let mut next = vote(LAST_TERM, 2, false);
        known.judge(&next, start()).unwrap();
        for _ in 0..4 {
            assert_eq!(known.judge_save(&next), Ok(()));
            file.save(next).unwrap();
            known.saved(&next, start());
            next = vote(next.term + 1, 1, false);
        }
        let reopened = HardStateFile::open_in(&env, path).unwrap();
        assert_eq!(reopened.state(), &vote(LAST_TERM + 3, 1, false));
    }

    #[test]
    fn only_a_second_leader_of_the_same_term_is_refused() {
        let leader = vote(5, 1, true);
        assert_eq!(
            Known::new(leader, CLOCK).judge(&vote(5, 2, true), start()),
            Err(PeerRefusal::SecondLeader {
                term: 5,
                leader: MetaNodeId(1),
                named: MetaNodeId(2),
            })
        );
        for (local, other) in [
            (leader, vote(5, 1, true)),
            (leader, vote(5, 2, false)),
            (leader, vote(4, 2, true)),
            (leader, vote(6, 2, true)),
            (vote(5, 1, false), vote(5, 2, true)),
            (vote(5, 1, false), vote(5, 2, false)),
        ] {
            let judged = Known::new(local, CLOCK).judge(&other, start());
            assert_eq!(judged, Ok(()), "{local:?} and {other:?}");
        }
    }

    #[test]
    fn a_leader_is_named_in_every_message() {
        let unnamed = HardState {
            term: 6,
            voted_for: None,
            vote_committed: true,
        };
        let refused = Err(PeerRefusal::LeaderNotNamed { term: 6 });
        let guard = guard(vote(5, 1, true));
        assert_eq!(guard.judge_leader(OWN, &unnamed, None), refused);
        assert_eq!(guard.take_leader(OWN, &unnamed, None), refused);
        let asked = vote(5, OWN.0, false);
        assert_eq!(guard.judge_answer(OWN, &asked, &unnamed), refused);
        // A voter can have a term and no vote in it.
        let no_vote = HardState {
            vote_committed: false,
            ..unnamed
        };
        assert_eq!(guard.judge_answer(OWN, &asked, &no_vote), Ok(()));
    }

    #[test]
    fn a_message_does_not_name_the_node_it_is_sent_to() {
        // This node leads term 5.
        let guard = guard(vote(5, OWN.0, true));
        let refused = |term| Err(PeerRefusal::NamesThisNode { term });
        for term in [5, 6] {
            let own = vote(term, OWN.0, true);
            assert_eq!(guard.judge_leader(OWN, &own, None), refused(term));
            assert_eq!(guard.take_leader(OWN, &own, None), refused(term));
            let asks = vote(term, OWN.0, false);
            assert_eq!(guard.judge_candidate(OWN, &asks), refused(term));
        }
        // A follower answers with the vote it has, and that is this node.
        let asked = vote(5, OWN.0, true);
        assert_eq!(guard.judge_answer(OWN, &asked, &asked), Ok(()));
        let later = [vote(6, OWN.0, false), vote(6, OWN.0, true)];
        for later in &later {
            assert_eq!(guard.judge_answer(OWN, &asked, later), refused(6));
        }
        let other = vote(7, 2, true);
        assert_eq!(guard.judge_answer(OWN, &asked, &other), Ok(()));
        // openraft can have ignored that answer. Then it still leads term 5.
        for later in &later {
            assert_eq!(guard.judge_answer(OWN, &asked, later), refused(6));
        }
    }

    /// An answer can name this node with the vote it asked with, also when it
    /// comes late. With a higher vote that this node has cast since, the answer
    /// is not used, and it is told apart from one that cannot be honest.
    #[test]
    fn an_answer_may_name_this_node_with_the_vote_it_asked_with() {
        let guard = guard(vote(5, 2, true));
        let (asked, elected) = (vote(6, OWN.0, false), vote(6, OWN.0, true));
        let not_used = |term| Err(PeerRefusal::AnswerAboveRequest { term });
        guard.saved(&asked);
        assert_eq!(guard.judge_answer(OWN, &asked, &asked), Ok(()));
        assert_eq!(
            guard.judge_answer(OWN, &asked, &elected),
            Err(PeerRefusal::NamesThisNode { term: 6 })
        );
        guard.saved(&elected);
        assert_eq!(guard.judge_answer(OWN, &asked, &asked), Ok(()));
        assert_eq!(guard.judge_answer(OWN, &asked, &elected), not_used(6));
        assert_eq!(guard.judge_answer(OWN, &elected, &elected), Ok(()));
        guard.saved(&vote(8, OWN.0, false));
        assert_eq!(guard.judge_answer(OWN, &asked, &asked), Ok(()));
        assert_eq!(guard.judge_answer(OWN, &elected, &elected), Ok(()));
        for again in [vote(7, OWN.0, false), vote(8, OWN.0, false)] {
            let refused = not_used(again.term);
            assert_eq!(guard.judge_answer(OWN, &elected, &again), refused);
        }
    }

    fn wire(term: u64, index: u64) -> WireLogId {
        WireLogId { term, index }
    }

    /// Entries of node 1, the leader of term 5.
    fn append(prev: Option<WireLogId>, entries: &[(u64, u64)]) -> PeerAppendRequest {
        PeerAppendRequest {
            vote: vote(5, OWN.0, true),
            prev_log_id: prev,
            entries: entries
                .iter()
                .map(|(term, index)| MetaLogEntry {
                    term: *term,
                    index: *index,
                    payload: MetaLogPayload::Blank,
                })
                .collect(),
            leader_commit: None,
        }
    }

    #[test]
    fn entries_follow_each_other() {
        for request in [
            append(None, &[]),
            append(Some(wire(4, 60)), &[]),
            append(None, &[(0, 1), (1, 2), (1, 3)]),
            append(Some(wire(4, 60)), &[(4, 61), (5, 62)]),
        ] {
            assert_eq!(judge_entries(&request), Ok(()), "{request:?}");
        }
        for (request, (term, index), after) in [
            (append(None, &[(4, 1_000)]), (4, 1_000), wire(0, 0)),
            (append(None, &[(4, 0)]), (4, 0), wire(0, 0)),
            (append(Some(wire(4, 60)), &[(4, 62)]), (4, 62), wire(4, 60)),
            (append(Some(wire(4, 60)), &[(4, 60)]), (4, 60), wire(4, 60)),
            (
                append(Some(wire(4, 60)), &[(4, 61), (4, 63)]),
                (4, 63),
                wire(4, 61),
            ),
            (append(Some(wire(4, 60)), &[(3, 61)]), (3, 61), wire(4, 60)),
            (
                append(Some(wire(4, u64::MAX)), &[(4, 0)]),
                (4, 0),
                wire(4, u64::MAX),
            ),
        ] {
            let refused = Err(PeerRefusal::EntriesDoNotFollow {
                index,
                term,
                after_index: after.index,
                after_term: after.term,
            });
            assert_eq!(judge_entries(&request), refused, "{request:?}");
        }
    }

    #[test]
    fn what_is_committed_does_not_change() {
        let committed = raft_log_id(4, 60);
        for log_id in [
            raft_log_id(4, 60),
            raft_log_id(4, 3),
            raft_log_id(0, 0),
            raft_log_id(3, 59),
            raft_log_id(5, 61),
            raft_log_id(4, 70),
        ] {
            assert_eq!(judge_committed(Some(committed), [&log_id]), Ok(()));
        }
        for (term, index) in [(5, 0), (5, 3), (5, 60), (3, 60), (3, 61), (0, 70)] {
            let log_ids = [raft_log_id(4, 3), raft_log_id(term, index)];
            assert_eq!(judge_committed(None, &log_ids), Ok(()));
            assert_eq!(
                judge_committed(Some(committed), &log_ids),
                Err(PeerRefusal::LogAgainstCommitted {
                    index: index + 1,
                    term,
                    committed_index: 61,
                    committed_term: 4,
                })
            );
        }
    }

    #[test]
    fn an_answer_to_entries_fits_them() {
        let after_four = append(Some(wire(4, 4)), &[(4, 5), (5, 6)]);
        let from_the_start = append(None, &[(4, 1)]);
        let heartbeat = append(Some(wire(4, 4)), &[]);
        let partly = |term, index| PeerAppendResponse::PartialSuccess(Some(wire(term, index)));
        let nothing = PeerAppendResponse::PartialSuccess(None);
        let higher =
            |term, node, elected| PeerAppendResponse::HigherVote(vote(term, node, elected));
        let conflict = PeerAppendResponse::Conflict;
        for (asked, answer) in [
            (&after_four, PeerAppendResponse::Success),
            (&from_the_start, PeerAppendResponse::Success),
            (&heartbeat, partly(4, 4)),
            (&after_four, partly(4, 5)),
            (&after_four, partly(5, 6)),
            (&from_the_start, partly(4, 1)),
            (&after_four, conflict.clone()),
            (&after_four, higher(6, 3, false)),
            (&after_four, higher(6, 3, true)),
        ] {
            assert_eq!(judge_append_answer(asked, &answer), Ok(()), "{answer:?}");
        }
        for (asked, answer) in [
            (&after_four, partly(4, 4)),
            (&heartbeat, partly(4, 3)),
            (&after_four, partly(4, 3)),
            (&after_four, partly(5, 3)),
            (&after_four, partly(5, 5)),
            (&after_four, partly(5, 7)),
            (&after_four, nothing.clone()),
            (&from_the_start, nothing),
            (&from_the_start, conflict),
            (&after_four, higher(5, OWN.0, true)),
            (&after_four, higher(5, 3, false)),
            (&after_four, higher(4, 3, true)),
        ] {
            let judged = judge_append_answer(asked, &answer);
            assert!(
                matches!(judged, Err(PeerRefusal::AnswerDoesNotFit(_))),
                "{answer:?}: {judged:?}"
            );
        }
    }

    #[test]
    fn a_candidate_is_not_a_leader() {
        let guard = guard(vote(5, 1, true));
        assert_eq!(
            guard.judge_candidate(OWN, &vote(6, 2, true)),
            Err(PeerRefusal::CandidateIsLeader { term: 6 })
        );
        assert_eq!(guard.judge_candidate(OWN, &vote(6, 2, false)), Ok(()));
    }

    #[test]
    fn a_leader_is_elected() {
        let guard = guard(vote(5, 1, true));
        for term in [5, 6] {
            let candidate = vote(term, 2, false);
            let refused = Err(PeerRefusal::LeaderNotElected { term });
            assert_eq!(guard.judge_leader(OWN, &candidate, None), refused);
            assert_eq!(guard.take_leader(OWN, &candidate, None), refused);
        }
        assert_eq!(guard.take_leader(OWN, &vote(6, 2, true), None), Ok(()));
    }

    #[test]
    fn a_second_leader_of_a_term_is_refused_before_the_first_one_is_saved() {
        let guard = guard(vote(4, 2, true));
        guard.take_leader(OWN, &vote(5, 2, true), None).unwrap();
        // Nothing was saved yet.
        let refused = Err(PeerRefusal::SecondLeader {
            term: 5,
            leader: MetaNodeId(2),
            named: MetaNodeId(3),
        });
        assert_eq!(guard.take_leader(OWN, &vote(5, 3, true), None), refused);
        let asked = vote(4, OWN.0, false);
        let second = vote(5, 3, true);
        assert_eq!(guard.judge_answer(OWN, &asked, &second), refused);
        guard.take_leader(OWN, &vote(5, 2, true), None).unwrap();
        // The same with a leader that an answer names.
        let third = vote(6, 3, true);
        guard.judge_answer(OWN, &asked, &third).unwrap();
        assert!(guard.take_leader(OWN, &vote(6, 2, true), None).is_err());
        guard.take_leader(OWN, &vote(6, 3, true), None).unwrap();
    }

    /// A message that is only looked at leaves nothing behind.
    #[test]
    fn a_leader_is_remembered_when_its_message_is_taken() {
        let guard = guard(vote(4, 2, true));
        guard.judge_leader(OWN, &vote(5, 2, true), None).unwrap();
        guard.take_leader(OWN, &vote(5, 3, true), None).unwrap();
        assert!(guard.judge_leader(OWN, &vote(5, 2, true), None).is_err());
    }

    #[test]
    fn a_save_that_comes_late_does_not_take_a_newer_leader_back() {
        let guard = guard(vote(4, 1, true));
        guard.take_leader(OWN, &vote(6, 2, true), None).unwrap();
        guard.saved(&vote(5, 1, false));
        assert!(guard.take_leader(OWN, &vote(6, 3, true), None).is_err());
        guard.saved(&vote(6, 2, true));
        guard.saved(&vote(7, 1, false));
        guard.take_leader(OWN, &vote(7, 3, true), None).unwrap();
    }

    #[test]
    fn a_log_id_from_a_later_term_than_the_senders_is_refused() {
        let guard = guard(vote(4, 2, true));
        let refused = Err(PeerRefusal::LogAboveTerm {
            term: 6,
            log_term: 7,
        });
        assert_eq!(guard.judge_leader(OWN, &vote(6, 2, true), Some(7)), refused);
        assert_eq!(guard.take_leader(OWN, &vote(6, 2, true), Some(7)), refused);
        guard.take_leader(OWN, &vote(6, 3, true), Some(6)).unwrap();
    }
}
