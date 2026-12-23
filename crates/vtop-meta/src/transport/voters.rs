//! Which metadata voter a client asks, and when it stops waiting for one
//! (#727).
//!
//! [`super::AdminClient`] remembers the voter that served it last and asks it
//! first. A voter whose Raft core has stopped, that has lost its quorum, or
//! whose process hangs still accepts connections, so "it can be reached" is no
//! reason to stay with it. This module holds the parts of that decision that
//! need no network, so they can be tested without one.
//!
//! # How long it takes to find a voter that works
//!
//! A voter that has not answered within `S` ([`VoterPace::silent_after`],
//! counted from the start of the connection) is no longer waited for alone:
//! the next one is asked beside it, and the first useful answer wins. A voter
//! that refuses, redirects or answers with an error costs one round trip. So
//! `f` voters that hang cost `f * S`, and `S` is at most a fifth of the budget
//! of a lease round (`renew_interval_ms`): two of five that hang leave more
//! than half of the round. A fifth and not a quarter, because one attempt to
//! report a promotion has a quarter: it must not end just as the next voter
//! would be asked. A hung voter that is listed twice, as the configured
//! endpoint, which has no node id, and as a peer, costs `S` once.
//!
//! What that leaves of a lease, counted from the start of the last round that
//! renewed it, in seconds. A rival can see less than the whole lease: twice
//! the clock error metadata tolerates is off
//! ([`crate::lease_skew_bound_ms`]). `LeaseAgentConfig::validate` admits only
//! settings for which the last column is above 0, and it is the same for a
//! client that knows a single voter.
//!
//! | lease / renew / poll | a rival sees | `S` | left, 1 hung | left, 2 hung | left, a round lost and the next one good |
//! |---|---|---|---|---|---|
//! | 15 / 5 / 2 | 13 | 1 | 6.95 | 5.95 | 0.95 |
//! | 6 / 2 / 0.5 | 4.8 | 0.4 | 2.35 | 1.95 | 0.25 |
//! | 1 / 0.3 / 0.05 | 0.8 | 0.06 | 0.39 | 0.33 | 0.1 |
//!
//! A caller whose own budget is below `S` cancels the request first; the time
//! it waited is kept, and once it adds up to `S` the next request starts at
//! another voter.
//!
//! # What is not given up
//!
//! The slow voter: if it answers after all, that answer is taken. A leader
//! that needs longer than `S` for every request, on a slow link, is asked no
//! less than before and stays the first to be asked. It gets each request once,
//! also when it is listed under a second entry without its id. What it costs is
//! that the other voters are asked too, and redirect, for as long as it takes.
//!
//! # A lease request that waited
//!
//! A lease request carries the time it was made, and the leader refuses one
//! that is older than the tolerated clock error, which can be all of `S`. The
//! copy a second voter gets is that old. The client then does not wait for the
//! silent voter: it returns [`super::TransportError::TooLate`], and the caller
//! makes a new request, with its own time and id.
//!
//! # An election that is still open
//!
//! While a voter that has not answered at all is still waited for, those that
//! redirected are asked again after `S` to `1.5 * S`, since one of them may lead
//! by now. Voters that are only being asked again do not count: with nobody
//! else left to answer, at most one more is asked, the one that a redirect named
//! after it had redirected itself, and then the request ends. That interval
//! doubles with each request in a row that was not served, so that in a long
//! outage a request asks each voter once, and that one a second time.

use std::net::SocketAddr;
use std::time::Duration;
use tokio::time::Instant;

/// The longest one voter is waited for at all, connection included. A caller
/// with a budget of its own (every caller in a data node) gives up earlier;
/// this is for one that has none, like `vtopctl`.
pub const ANSWER_DEADLINE: Duration = Duration::from_secs(10);

/// The first pause after requests no voter could serve.
const FIRST_PAUSE: Duration = Duration::from_millis(250);

/// How patient a client is with its voters.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct VoterPace {
    /// How long one voter may take before the next is asked beside it.
    pub silent_after: Duration,
    /// The longest pause after requests that no voter could serve.
    pub longest_pause: Duration,
    /// For how long no voter must have served before there is a pause at all.
    pub pause_only_after: Duration,
}

impl Default for VoterPace {
    fn default() -> Self {
        Self {
            silent_after: Duration::from_secs(1),
            longest_pause: Duration::from_secs(3),
            pause_only_after: Duration::ZERO,
        }
    }
}

impl VoterPace {
    /// For the clients of a data node, whose requests have `renew` in total
    /// and which come back `poll` after a failure.
    ///
    /// While the lease may still be held they come back exactly that often: a
    /// pause on top could cost it. After a whole `lease` without an answer it
    /// is gone, and a pause of up to twice `poll` leaves at most `poll` of it
    /// inside the next request, at random.
    pub fn of_lease(lease: Duration, renew: Duration, poll: Duration) -> Self {
        let longest = Self::default();
        Self {
            silent_after: (renew / 5)
                .min(longest.silent_after)
                .max(Duration::from_millis(1)),
            longest_pause: poll.saturating_mul(2).min(longest.longest_pause),
            pause_only_after: lease,
        }
    }
}

/// Why a client stopped asking a voter. A closed set: it is a metric label.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PassedOver {
    /// No connection, or it broke before an answer.
    Unreachable,
    /// It was reached, or never refused, and did not answer in time.
    NoAnswer,
    /// It answered with an error ([`voter_cannot_serve`]): to a proposal, that
    /// its Raft core stopped or that it leads without a quorum; to a read,
    /// nearly any.
    Error,
    /// It is not the leader. Normal after an election.
    NotLeader,
}

impl PassedOver {
    pub const ALL: [PassedOver; 4] = [
        PassedOver::Unreachable,
        PassedOver::NoAnswer,
        PassedOver::Error,
        PassedOver::NotLeader,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            PassedOver::Unreachable => "unreachable",
            PassedOver::NoAnswer => "no_answer",
            PassedOver::Error => "error",
            PassedOver::NotLeader => "not_leader",
        }
    }
}

/// A client now asks another voter first.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VoterChange {
    pub from: SocketAddr,
    pub to: SocketAddr,
    pub reason: PassedOver,
    /// What the voter it left said, or how long it was silent.
    pub detail: String,
}

/// Called once for each [`VoterChange`].
pub type VoterChangeHook = std::sync::Arc<dyn Fn(&VoterChange) + Send + Sync>;

/// What may be done with a request besides sending it once.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Repeat {
    /// Changes nothing, so any number of voters may be asked.
    Read,
    /// A proposal. The same bytes may go to another voter, because they carry
    /// the same request id: the state machine applies an id once and answers
    /// a repeat with the first result. That covers a proposal whose fate is
    /// unknown, like one a leader took and never answered.
    Proposal,
    /// Bootstrap and membership changes. Raft applies them itself, outside
    /// the request-id table, and adding a learner rightly waits for it to
    /// catch up. They are sent on past a redirect and past a voter that was not
    /// reached, and otherwise once, however long it takes: not past a
    /// connection that broke with the request on it.
    Once,
}

/// Whether a voter's error says that THIS voter cannot serve the request, so
/// another may. The alternative is an answer: every voter would refuse too, or
/// the caller acts on the text.
pub(super) fn voter_cannot_serve(repeat: Repeat, message: &str) -> bool {
    match repeat {
        // A read may be asked anywhere, so everything counts but what the
        // voters agree on: the caller's certificate, and a request this
        // release of the server does not know (which callers look for).
        Repeat::Read => {
            !(message.starts_with("unauthorized: ")
                || message.starts_with("unexpected response kind "))
        }
        Repeat::Proposal => crate::raft::consensus::stopped_or_without_quorum(message),
        Repeat::Once => false,
    }
}

/// The pause after `failed` requests in a row that no voter could serve:
/// doubling from [`FIRST_PAUSE`] to `longest`, and between half of that and
/// all of it, by `random`, so that clients which failed together do not come
/// back together.
fn pause_after(failed: u32, longest: Duration, random: u64) -> Duration {
    let whole = FIRST_PAUSE
        .saturating_mul(1 << failed.saturating_sub(1).min(8))
        .min(longest);
    let half = whole / 2;
    half + part_of(half, random)
}

/// Between nothing and all of `whole`, by `random`.
fn part_of(whole: Duration, random: u64) -> Duration {
    whole.mul_f64((random % 1_001) as f64 / 1_000.0)
}

#[cfg(test)]
thread_local! {
    /// Numbers to use in place of [`random`]'s, for a test that must be able to
    /// run a case again.
    pub(super) static DRAWN: std::cell::RefCell<Option<Box<dyn FnMut() -> u64>>> =
        const { std::cell::RefCell::new(None) };
}

/// No generator is linked in; the low half of a v4 UUID is random.
pub(super) fn random() -> u64 {
    #[cfg(test)]
    if let Some(drawn) = DRAWN.with_borrow_mut(|drawn| drawn.as_mut().map(|next| next())) {
        return drawn;
    }
    uuid::Uuid::new_v4().as_u128() as u64
}

/// What one client remembers about its voters between requests. Voters are
/// indices into the client's candidate list.
pub(super) struct Voters {
    pace: VoterPace,
    /// Who the next request asks first.
    start: usize,
    /// Who served the last request that was served: the configured endpoint
    /// before there was one.
    serving: usize,
    /// Why `serving` was last passed over, until another voter serves.
    passed_over: Option<(PassedOver, String)>,
    /// How long each voter has been waited for since its last answer.
    unanswered: Vec<Duration>,
    /// Requests in a row that every voter answered and none could serve.
    failed: u32,
    /// Requests in a row that were not served, also those the caller gave up.
    unserved: u32,
    /// When a voter last served a request, or the client was made.
    last_served: Instant,
    /// No voter is asked before this.
    not_before: Option<Instant>,
}

impl Voters {
    pub(super) fn new(count: usize, pace: VoterPace, now: Instant) -> Self {
        Self {
            pace,
            start: 0,
            serving: 0,
            passed_over: None,
            unanswered: vec![Duration::ZERO; count],
            failed: 0,
            unserved: 0,
            last_served: now,
            not_before: None,
        }
    }

    pub(super) fn pace(&self) -> VoterPace {
        self.pace
    }

    pub(super) fn set_pace(&mut self, pace: VoterPace) {
        self.pace = pace;
    }

    /// How long to wait before voters that redirected are asked again.
    pub(super) fn ask_again_after(&self, random: u64) -> Duration {
        let whole = self
            .pace
            .silent_after
            .saturating_mul(1 << self.unserved.min(8));
        whole + part_of(whole / 2, random)
    }

    /// A request ended without having been served.
    pub(super) fn went_unserved(&mut self) {
        self.unserved = self.unserved.saturating_add(1);
    }

    /// Where to start and how many requests have failed by now, or how long
    /// to wait first.
    pub(super) fn begin(&self, now: Instant) -> Result<(usize, u32), Duration> {
        match self.not_before {
            Some(at) if at > now => Err(at - now),
            _ => Ok((self.start, self.failed)),
        }
    }

    /// `index` said something, or its connection failed: it is not silent.
    pub(super) fn heard_from(&mut self, index: usize) {
        self.unanswered[index] = Duration::ZERO;
    }

    pub(super) fn pass_over(&mut self, index: usize, reason: PassedOver, detail: String) {
        if index == self.serving {
            self.passed_over = Some((reason, detail));
        }
    }

    /// `index` was asked for `waited` and the request ended before it
    /// answered: the caller's own deadline, or another voter was faster.
    pub(super) fn went_unanswered(&mut self, index: usize, waited: Duration) {
        self.unanswered[index] = self.unanswered[index].saturating_add(waited);
        if self.start != index || self.unanswered[index] < self.pace.silent_after {
            return;
        }
        let silent_for = self.unanswered[index];
        self.pass_over(
            index,
            PassedOver::NoAnswer,
            format!("no answer in {silent_for:.1?}"),
        );
        let count = self.unanswered.len();
        let others = (1..count).map(|offset| (index + offset) % count);
        self.start = others
            .clone()
            .find(|other| self.unanswered[*other] < self.pace.silent_after)
            .or_else(|| others.clone().next())
            .unwrap_or(index);
    }

    /// The caller wants another voter than the one that served last. If that
    /// one is not first any more, because it was silent, the choice stands.
    pub(super) fn prefer_next(&mut self) {
        if self.start == self.serving {
            self.start = (self.start + 1) % self.unanswered.len();
        }
    }

    /// `index` served a request. Returns the voter that served before it and
    /// why it was left, when that is another one. `None` too when nobody saw
    /// it fail: requests that ran side by side were served by two voters.
    pub(super) fn served(
        &mut self,
        index: usize,
        now: Instant,
    ) -> Option<(usize, PassedOver, String)> {
        self.start = index;
        self.unanswered[index] = Duration::ZERO;
        self.failed = 0;
        self.unserved = 0;
        self.last_served = now;
        self.not_before = None;
        let left = std::mem::replace(&mut self.serving, index);
        let why = self.passed_over.take();
        why.filter(|_| left != index)
            .map(|(reason, detail)| (left, reason, detail))
    }

    /// No voter could serve a request that began when `failed` had failed.
    /// Requests that ran side by side count as one.
    pub(super) fn nobody_served(&mut self, failed: u32, now: Instant, random: u64) {
        if self.failed != failed {
            return;
        }
        self.failed = failed.saturating_add(1);
        if now.duration_since(self.last_served) >= self.pace.pause_only_after {
            let pause = pause_after(self.failed, self.pace.longest_pause, random);
            self.not_before = Some(now + pause);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const LONGEST: Duration = Duration::from_secs(3);
    const S: Duration = Duration::from_secs(1);

    fn voters(count: usize, now: Instant) -> Voters {
        Voters::new(count, VoterPace::default(), now)
    }

    /// The pause grows, is bounded, and differs between clients.
    #[test]
    fn the_pause_doubles_to_its_bound_and_is_spread() {
        let bounds: Vec<(u128, u128)> = (1..=6)
            .map(|failed| {
                (
                    pause_after(failed, LONGEST, 0).as_millis(),
                    pause_after(failed, LONGEST, 1_000).as_millis(),
                )
            })
            .collect();
        assert_eq!(
            bounds,
            vec![
                (125, 250),
                (250, 500),
                (500, 1_000),
                (1_000, 2_000),
                (1_500, 3_000),
                (1_500, 3_000)
            ]
        );
        assert_eq!(pause_after(u32::MAX, LONGEST, 1_000), LONGEST);
        for random in [1, 77, u64::MAX] {
            let pause = pause_after(3, LONGEST, random);
            assert!(pause >= Duration::from_millis(500) && pause <= Duration::from_secs(1));
        }
    }

    /// Requests that fail side by side raise the pause once, and a served
    /// request ends it.
    #[test]
    fn parallel_failures_count_once_and_an_answer_ends_the_pause() {
        let now = Instant::now();
        let mut voters = voters(3, now);
        let (_, failed) = voters.begin(now).unwrap();
        for _ in 0..5 {
            voters.nobody_served(failed, now, 1_000);
        }
        assert_eq!(voters.begin(now), Err(Duration::from_millis(250)));
        let later = now + Duration::from_millis(250);
        assert_eq!(voters.begin(later), Ok((0, 1)));
        voters.served(2, now);
        assert_eq!(voters.begin(now), Ok((2, 0)));
    }

    /// A caller with a budget below `S` cancels every request
    /// before the next voter is asked. The waits add up, and an answer in
    /// between starts the count again.
    #[test]
    fn short_waits_on_a_silent_voter_add_up() {
        let short = Duration::from_millis(400);
        let now = Instant::now();
        let mut voters = voters(3, now);
        voters.went_unanswered(0, short);
        voters.went_unanswered(0, short);
        voters.heard_from(0);
        voters.went_unanswered(0, short);
        voters.went_unanswered(0, short);
        assert_eq!(voters.begin(now), Ok((0, 0)), "0.8 s since it answered");
        voters.went_unanswered(0, short);
        assert_eq!(voters.begin(now), Ok((1, 0)));
        let (left, reason, detail) = voters.served(1, now).expect("a change of voter");
        assert_eq!((left, reason), (0, PassedOver::NoAnswer));
        assert_eq!(detail, "no answer in 1.2s");
    }

    /// Two voters that hang one after the other: the third is next, and when
    /// all are silent the client keeps going round.
    #[test]
    fn a_start_skips_every_silent_voter() {
        let now = Instant::now();
        let mut voters = voters(3, now);
        voters.went_unanswered(1, S);
        assert_eq!(voters.begin(now), Ok((0, 0)), "0 was not the silent one");
        voters.went_unanswered(0, S);
        assert_eq!(voters.begin(now), Ok((2, 0)));
        voters.went_unanswered(2, S);
        assert_eq!(voters.begin(now), Ok((0, 0)));
        let mut alone = Voters::new(1, VoterPace::default(), now);
        alone.went_unanswered(0, S);
        assert_eq!(alone.begin(now), Ok((0, 0)));
    }

    /// A caller that asks for the next voter gets it once, whether its answer
    /// was of no use or never came, and no voter is skipped.
    #[test]
    fn a_caller_can_ask_for_the_next_voter() {
        let now = Instant::now();
        let mut voters = Voters::new(3, VoterPace::default(), now);
        voters.prefer_next();
        assert_eq!(voters.begin(now), Ok((1, 0)));
        assert_eq!(voters.served(1, now), None, "nothing is wrong with voter 0");
        voters.went_unanswered(1, S);
        voters.prefer_next();
        assert_eq!(voters.begin(now), Ok((2, 0)), "it was left already");
        voters.served(2, now);
        voters.prefer_next();
        assert_eq!(voters.begin(now), Ok((0, 0)));
    }

    /// One report per change, with the last reason, and none for the voter
    /// that keeps serving.
    #[test]
    fn a_change_is_reported_once() {
        let now = Instant::now();
        let mut voters = voters(3, now);
        assert_eq!(voters.served(0, now), None);
        voters.pass_over(0, PassedOver::NoAnswer, "slow".to_owned());
        assert_eq!(voters.served(0, now), None, "it answered after all");
        voters.pass_over(0, PassedOver::Error, "raft stopped".to_owned());
        voters.pass_over(1, PassedOver::NotLeader, "not the one left".to_owned());
        assert_eq!(
            voters.served(2, now),
            Some((0, PassedOver::Error, "raft stopped".to_owned()))
        );
        assert_eq!(voters.served(2, now), None);
    }

    /// A data node's patience follows its lease settings. Two voters that hang
    /// never take more than half of a round, whatever the settings are.
    #[test]
    fn a_data_nodes_pace_fits_its_lease() {
        let ms = Duration::from_millis;
        for (lease, renew, poll, silent_after, longest_pause) in [
            (15_000, 5_000, 2_000, 1_000, 3_000),
            (6_000, 2_000, 500, 400, 1_000),
            (1_000, 300, 50, 60, 100),
        ] {
            let pace = VoterPace::of_lease(ms(lease), ms(renew), ms(poll));
            assert_eq!(pace.silent_after, ms(silent_after));
            assert_eq!(pace.longest_pause, ms(longest_pause));
            assert_eq!(pace.pause_only_after, ms(lease));
            assert!(pace.silent_after * 2 < ms(renew) / 2);
            assert!(pace.silent_after < ms(renew) / 4, "one promotion report");
        }
    }

    /// While the lease may still be held, a round that failed is followed by
    /// the next one as before: only a longer outage slows a data node down.
    #[test]
    fn there_is_no_pause_while_the_lease_may_be_held() {
        let ms = Duration::from_millis;
        let pace = VoterPace::of_lease(ms(6_000), ms(2_000), ms(500));
        let mut now = Instant::now();
        let mut voters = Voters::new(3, pace, now);
        for round in 0..12 {
            let (_, failed) = voters.begin(now).unwrap_or_else(|wait| {
                panic!("round {round} waits {wait:?}, and the lease is not over")
            });
            voters.nobody_served(failed, now, 1_000);
            now += ms(500);
        }
        let (_, failed) = voters.begin(now).unwrap();
        voters.nobody_served(failed, now, 1_000);
        assert_eq!(voters.begin(now), Err(ms(1_000)), "twice the poll interval");
        assert_eq!(voters.begin(now + ms(500)), Err(ms(500)));
        now += ms(1_000);
        voters.served(1, now);
        voters.nobody_served(0, now, 1_000);
        assert_eq!(voters.begin(now), Ok((1, 1)), "the lease is renewed");
    }

    /// Asking again after a redirect is for an election that is about to end.
    /// The longer nobody serves, the rarer it is.
    #[test]
    fn asking_again_gets_rarer_until_a_voter_serves() {
        let now = Instant::now();
        let mut voters = voters(3, now);
        assert_eq!(voters.ask_again_after(0), S);
        assert_eq!(voters.ask_again_after(1_000), S * 3 / 2);
        voters.went_unserved();
        assert_eq!(voters.ask_again_after(0), S * 2);
        voters.went_unserved();
        voters.went_unserved();
        assert_eq!(voters.ask_again_after(0), S * 8);
        voters.served(0, now);
        assert_eq!(voters.ask_again_after(0), S);
    }
}
